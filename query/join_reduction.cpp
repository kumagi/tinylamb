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
bool IsQ(const Expr& e) { return Is(e, TT::kQueryExp); }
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
bool AllInner(const Stmt& s) {
  return rg::all_of(s.Sources(), [](auto& x) { return IsInner(x.join_type); });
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
bool NonNullLit(const Expr& e) {
  return IsNonParamConstant(e) && !Val(e).IsNull();
}
bool IsImpureOrAgg(const Expr& e) {
  return !DerivedExpressionIsImmutable(e) || rd::ContainsAggregate(e) ||
         AnyExpressionNode(e, [](const Expr& n) {
           return dynamic_cast<const ParameterSlot*>(n.get()) != nullptr;
         });
}
bool IsPlainAgg(const AggregateExpression& a) {
  return !a.NeedsGroupContext() && !a.HasWhereFilter() &&
         !a.HasInnerGroupBy() && a.GetPartialMode() == PartialAggMode::kNone;
}
bool NullOnEmpty(AT t) { return In(t, AT::kSum, AT::kAvg, AT::kMin, AT::kMax); }
bool IsArith(BO op) {
  return In(op, BO::kAdd, BO::kSubtract, BO::kMultiply, BO::kDivide,
            BO::kModulo, BO::kShiftLeft, BO::kShiftRight, BO::kXor);
}
bool IsScalarQ(const QueryExpression& q) {
  return !q.Exists() && !q.Negated() && !q.Test() && !q.ArrayResult() &&
         q.Query();
}
bool IsPlainAggSub(const Stmt& s, bool allow_multi = false) {
  return (allow_multi ? !s.Sources().empty() : s.Sources().size() == 1) &&
         s.WithQueries().empty() && !IsSetOp(s) && !s.Distinct() &&
         !s.HasDistinctOn() && NoGroupOrLimit(s) &&
         s.SelectList().size() == 1 && s.WhereClause();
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
bool CollectAliases(const Stmt& s, bool no_dups, ExprMap* out) {
  for (const auto& it : s.SelectList()) {
    if (!it.name.empty() && it.expression &&
        !out->emplace(it.name, it.expression).second && no_dups) {
      return false;
    }
  }
  return true;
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
StmtPtr MakeSub(Src src, SV fb, const ExprVec& preds, vector<NE> sel,
                ExprVec gb = {}) {
  if (src.alias.empty()) {
    src.alias = Str(fb);
  }
  src.join_type = JT::kCross;
  src.join_condition = nullptr;
  auto s = std::make_shared<Stmt>();
  s->SetSources({std::move(src)});
  s->SetWhereClause(CombineConjuncts(preds));
  if (!gb.empty()) {
    s->SetGroupBy(std::move(gb));
  }
  s->SetSelectList(std::move(sel));
  return s;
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
// Dual check on NULL-padded `q`: `rej` => RejectsNulls; `!rej` => NeverFalse.
bool CheckNullPolarity(const Expr& e, const StrSet& q, bool rej) {
  if (!e) {
    return false;
  }
  const TT t = e->Type();
  if (t == TT::kColumnValue) {
    return QualBy(e, q);
  }
  if (IsConst(e)) {
    return !rej && (Val(e).IsNull() || Val(e).Truthy());
  }
  if (t == TT::kInExp) {
    return rej && IsStrictOnQualifiers(e, q);
  }
  if (t == TT::kBinaryExp) {
    const auto& b = Bin(e);
    const BO op = b.Op();
    if (op == BO::kAnd || op == BO::kOr) {
      bool l = CheckNullPolarity(b.Left(), q, rej);
      return ((op == BO::kAnd) == rej)
                 ? (l || CheckNullPolarity(b.Right(), q, rej))
                 : (l && CheckNullPolarity(b.Right(), q, rej));
    }
    // Null-safe ops are two-valued; arith/bit ops can cancel (`1 - 1 = 0`).
    return (IsArith(op) || IsComparison(op) ||
            In(op, BO::kLike, BO::kNotLike)) &&
           (IsStrictOnQualifiers(b.Left(), q) ||
            IsStrictOnQualifiers(b.Right(), q));
  }
  if (t != TT::kUnaryExp) {
    return false;
  }
  const UO op = Un(e).Op();
  if (op == UO::kNot) {
    return CheckNullPolarity(Un(e).Child(), q, !rej);
  }
  return (In(op, UO::kMinus, UO::kBitwiseNot) ||
          (rej && In(op, UO::kIsNotNull, UO::kIsTrue, UO::kIsFalse))) &&
         IsStrictOnQualifiers(Un(e).Child(), q);
}

bool Qualify(Expr* e, RelSpan rels) {
  if ((e == nullptr) || !*e) {
    return true;
  }
  auto m = TryMapExpression(*e, Always, [&](auto& n, bool*) -> optional<Expr> {
    if (WinOrQ(n)) {
      return nullopt;
    }
    if (n->Type() == TT::kAggregateExp) {
      return !Agg(n).Child() || IsPlainAgg(Agg(n)) ? optional(n) : nullopt;
    }
    if (!IsCol(n)) {
      return n;
    }
    const auto& c = Col(n);
    if (BadName(c.name)) {
      return nullopt;
    }
    if (!c.schema.empty()) {
      return n;
    }
    Str hit;
    for (const Rel& r : rels) {
      if (r.schema().Offset({"", c.name}) < 0) {
        continue;
      }
      if (!hit.empty() && hit != r.name) {
        return nullopt;
      }
      hit = r.name;
    }
    return hit.empty() ? nullopt : optional(ColExp(hit, c.name));
  });
  if (!m) {
    return false;
  }
  *e = std::move(*m);
  return true;
}
Expr SubUnmatchedAggs(const Expr& e) {
  if (!e) {
    return e;
  }
  if (e->Type() == TT::kAggregateExp) {
    return Agg(e).GetType() == AT::kCount
               ? ConstantValueExp(Value(int64_t{0}))
               : ColExp("__unmatched_having__", "val");
  }
  ExprVec ch = ExpressionChildren(e);
  if (ch.empty()) {
    return e;
  }
  for (Expr& c : ch) {
    c = SubUnmatchedAggs(c);
  }
  Expr rb = WithExpressionChildren(e, std::move(ch));
  if (!IsBin(rb)) {
    return rb;
  }
  const auto& b = Bin(rb);
  const BO op = b.Op();
  if (!IsComparison(op) || !IsNonParamConstant(b.Left()) ||
      !IsNonParamConstant(b.Right())) {
    return rb;
  }
  const Value &lv = Val(b.Left()), &rv = Val(b.Right());
  if (lv.IsNull() || rv.IsNull() || lv.type != rv.type ||
      lv.type != VT::kInt64) {
    return rb;
  }
  const bool lu = lv.IsUnsigned(), ru = rv.IsUnsigned();
  int cmp = 0;
  if (lu && ru) {
    const auto l = static_cast<uint64_t>(lv.value.int_value);
    const auto r = static_cast<uint64_t>(rv.value.int_value);
    cmp = l < r ? -1 : (l > r ? 1 : 0);
  } else if (lu) {
    const auto l = static_cast<uint64_t>(lv.value.int_value);
    const int64_t r = rv.value.int_value;
    cmp = r < 0 ? 1
                : (l < static_cast<uint64_t>(r)
                       ? -1
                       : (l > static_cast<uint64_t>(r) ? 1 : 0));
  } else if (ru) {
    const int64_t l = lv.value.int_value;
    const auto r = static_cast<uint64_t>(rv.value.int_value);
    cmp = l < 0 ? -1
                : (static_cast<uint64_t>(l) < r
                       ? -1
                       : (static_cast<uint64_t>(l) > r ? 1 : 0));
  } else {
    const int64_t l = lv.value.int_value, r = rv.value.int_value;
    cmp = l < r ? -1 : (l > r ? 1 : 0);
  }
  return ConstantValueExp(Value(
      cmp == 0
          ? In(op, BO::kEquals, BO::kLessThanEquals, BO::kGreaterThanEquals)
      : cmp < 0
          ? In(op, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals)
          : In(op, BO::kNotEquals, BO::kGreaterThan, BO::kGreaterThanEquals)));
}

// Lean: AvgMinMaxHavingDistinct.lean
// (having_null_rejecting_demotes_left_join_sound,
// having_demote_breaks_count_star_on_coarse_group).
bool HavingRejectsNullsOnPaddedSide(const Stmt& st, const vector<Rel>* rels,
                                    const StrSet& qs) {
  ExprMap als;
  if (!st.Having() || qs.empty() || ContainsQueryExpression(st.Having()) ||
      IsSetOp(st) || st.Qualify() || st.HasDistinctOn() ||
      !CollectAliases(st, true, &als)) {
    return false;
  }
  StrSet act;  // Breaks cycles like `SELECT x AS x`.
  auto sub = [&](auto& self, const Expr& expr) -> Expr {
    return MapExpression(
        expr, [](auto& x) { return !Cplx(x); },
        [&](const Expr& x) -> Expr {
          if (!IsCol(x) || !Col(x).schema.empty()) {
            return x;
          }
          auto it = als.find(Col(x).name);
          if (it == als.end() || !act.insert(Col(x).name).second) {
            return x;
          }
          Expr out = self(self, it->second);
          act.erase(Col(x).name);
          return out;
        });
  };
  auto norm = [&](Expr e, bool al) -> Expr {
    if (al) {
      e = sub(sub, e);
    }
    if (!e || (rels && !rels->empty() && !Qualify(&e, *rels))) {
      return {};
    }
    return e;
  };
  bool saw = false;
  auto inspect = [&](const Expr& e) {
    return WalkPlain(
        e,
        [&](const AggregateExpression& a) {
          saw = true;
          return IsPlainAgg(a) && a.Child() &&
                 (NullOnEmpty(a.GetType()) || a.GetType() == AT::kCount) &&
                 ExpressionCannotThrowForPlanner(a.Child()) &&
                 IsStrictOnQualifiers(a.Child(), qs);
        },
        [&](const CN& c) {
          return !c.schema.empty() && c.name != "*" && !qs.contains(c.schema);
        });
  };
  auto chk = [&](const Expr& raw, bool al) {
    Expr n = norm(raw, al);
    return n && inspect(n);
  };
  Expr nh = norm(st.Having(), true);
  if (!nh || !inspect(nh) || !CheckClauses(st, chk) || !saw) {
    return false;
  }
  const StrSet synth{"__unmatched_having__"};
  return rg::any_of(SplitConjuncts(nh), [&](const Expr& conj) {
    if (ContainsParameterSlot(conj)) {
      return false;
    }
    Expr p = SubUnmatchedAggs(conj);
    return p && (IsNonParamConstant(p) ? (Val(p).IsNull() || !Val(p).Truthy())
                                       : CheckNullPolarity(p, synth, true));
  });
}

bool PullInnerBeforeLeftOne(Stmt* stmt, Txn& ctx, const CteMap& ctes) {
  if ((stmt == nullptr) || stmt->Sources().size() < 3 || IsSetOp(*stmt) ||
      HasStar(*stmt)) {
    return false;
  }
  struct Info {
    Str alias, table;
    StrSet cols;
  };
  auto srcs = stmt->Sources();
  vector<Info> infos;
  for (const Src& s : srcs) {
    if (s.is_lateral || s.unnest || s.sample || s.from_nested_join ||
        (!IsInner(s.join_type) && s.join_type != JT::kLeft)) {
      return false;
    }
    Info inf{.alias = SourceEffectiveName(s), .table = s.table, .cols = {}};
    if (inf.alias.empty()) {
      return false;
    }
    auto ci = s.query ? ctes.end() : ctes.find(s.table);
    const Stmt* sub = s.query            ? s.query.get()
                      : ci != ctes.end() ? ci->second.get()
                                         : nullptr;
    if (sub != nullptr) {
      if (HasStar(*sub)) {
        return false;
      }
      for (const auto& it : sub->SelectList()) {
        Str nm = OutName(it);
        if (nm.empty()) {
          return false;
        }
        inf.cols.insert(Low(nm));
      }
    } else if (auto tbl = ctx.GetTable(s.table); tbl.HasValue()) {
      AddColsLower(tbl.Value()->GetSchema(), &inf.cols);
    } else {
      return false;
    }
    infos.push_back(std::move(inf));
  }
  auto ureads = [](const vector<Str>& cols, const Info& o) {
    return rg::any_of(cols, [&](auto& c) { return o.cols.contains(Low(c)); });
  };
  bool swapped = false;
  for (bool prog = true; prog;) {
    prog = false;
    for (size_t i = 1; i + 1 < srcs.size(); ++i) {
      const Src& cs = srcs[i + 1];
      const Info& b = infos[i];
      if (srcs[i].join_type != JT::kLeft || !IsInner(cs.join_type) ||
          ureads(cs.using_columns, b) ||
          ureads(srcs[i].using_columns, infos[i + 1])) {
        continue;
      }
      if (cs.join_condition &&
          (!DerivedExpressionIsImmutable(cs.join_condition) ||
           rg::any_of(cs.join_condition->TouchedColumns(), [&](const CN& c) {
             return c.name == "*" ||
                    (c.schema.empty() ? b.cols.contains(Low(c.name))
                                      : QualOk(c.schema, b.alias, b.table));
           }))) {
        continue;
      }
      std::swap(srcs[i], srcs[i + 1]);
      std::swap(infos[i], infos[i + 1]);
      swapped = prog = true;
    }
  }
  if (swapped) {
    stmt->SetSources(std::move(srcs));
  }
  return swapped;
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
bool ExtractPureUnionAll(const Stmt& s, vector<StmtPtr>* out) {
  if (!PlainUnionHdr(s)) {
    return false;
  }
  if (!IsSetOp(s)) {
    if (!SimpleSingleSrc(s) || !NoGroupOrLimit(s) || s.WhereClause()) {
      return false;
    }
    const Src& sq = s.Sources()[0];
    vector<StmtPtr> inner;
    if (!sq.query || !IsPlainSlot(sq) || sq.join_condition ||
        !ExtractPureUnionAll(*sq.query, &inner) || inner.empty() ||
        inner[0]->SelectList().size() != s.SelectList().size()) {
      return false;
    }
    for (size_t c = 0; c < s.SelectList().size(); ++c) {
      const auto& oi = s.SelectList()[c];
      Str in_nm = OutName(inner[0]->SelectList()[c]), out_nm = OutName(oi);
      if (in_nm.empty() || out_nm.empty() || !IdEq(out_nm, in_nm) ||
          !IsCol(oi.expression) || !IdEq(Col(oi.expression).name, in_nm) ||
          !QualOk(Col(oi.expression).schema, sq.alias)) {
        return false;
      }
    }
    *out = std::move(inner);
    return true;
  }
  vector<const Stmt*> ptrs;
  if (!CollectUnionAllPtrs(s, SIZE_MAX, false, &ptrs)) {
    return false;
  }
  for (const Stmt* p : ptrs) {
    out->push_back(std::make_shared<Stmt>(*p));
  }
  if (!s.GetSetOperationTree()) {
    (*out)[0]->ClearUnionAll();
  }
  return true;
}
bool CollectDistinctTags(const vector<StmtPtr>& brs, size_t ci, bool chk_param,
                         vector<Value>* out) {
  out->clear();
  for (const auto& br : brs) {
    const Expr& e = br->SelectList()[ci].expression;
    if (!IsConst(e) || (chk_param && ExprUsesPreparedValues(e))) {
      return false;
    }
    const Value& v = Val(e);
    if (v.IsNull() || v.Collation() != 0 ||
        !In(v.type, VT::kVarChar, VT::kInt64, VT::kDate, VT::kTimestamp,
            VT::kDatetime, VT::kTime) ||
        (!out->empty() && v.type != out->front().type) ||
        rg::any_of(*out, [&](const Value& p) { return p == v; })) {
      return false;
    }
    out->push_back(v);
  }
  return true;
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

bool SynthesizeTransitiveOne(Stmt* st, const StrSet& ctes, Txn& ctx) {
  vector<Rel> rels;
  if ((st == nullptr) || st->Sources().size() < 3 || !st->WhereClause() ||
      !AllInner(*st) || !ResolveSources(*st, &ctes, ctx, &rels)) {
    return false;
  }
  ExprVec conjs = SplitConjuncts(st->WhereClause());
  vector<ColRef> nodes;
  vector<size_t> par;
  auto id_of = [&](const ColRef& r) -> size_t {
    if (auto it = rg::find(nodes, r); it != nodes.end()) {
      return static_cast<size_t>(it - nodes.begin());
    }
    par.push_back(nodes.size());
    nodes.push_back(r);
    return nodes.size() - 1;
  };
  auto root = [&](size_t x) {
    while (par[x] != x) {
      x = par[x] = par[par[x]];
    }
    return x;
  };
  auto pack = [](size_t a, size_t b) {
    return (uint64_t{std::min(a, b)} << 32U) | uint64_t{std::max(a, b)};
  };
  std::unordered_set<uint64_t> seen;
  auto ingest = [&](const Expr& c) {
    const auto* b = MatchColEq(c);
    if (!b) {
      return;
    }
    auto lr = ResolveCol(Col(b->Left()), rels);
    auto rr = ResolveCol(Col(b->Right()), rels);
    if (!lr || !rr || lr->rel == rr->rel ||
        !ComparableEq(rels[lr->rel].GetCol(lr->slot),
                      rels[rr->rel].GetCol(rr->slot))) {
      return;
    }
    size_t na = id_of(*lr), nb = id_of(*rr);
    seen.insert(pack(na, nb));
    if (size_t ra = root(na), rb = root(nb); ra != rb) {
      par[rb] = ra;
    }
  };
  for (const Expr& c : conjs) {
    ingest(c);
  }
  for (const Src& s : st->Sources()) {
    for (const Expr& jc : SplitConjuncts(s.join_condition)) {
      ingest(jc);
    }
  }
  if (nodes.size() < 3) {
    return false;
  }
  std::unordered_map<size_t, vector<size_t>> classes;
  for (size_t i = 0; i < nodes.size(); ++i) {
    classes[root(i)].push_back(i);
  }
  bool added = false;
  for (const auto& [_, ms] : classes) {
    if (ms.size() < 3 || ms.size() > 8) {
      continue;
    }
    for (size_t i = 0; i < ms.size(); ++i) {
      for (size_t j = i + 1; j < ms.size(); ++j) {
        ColRef a = nodes[ms[i]], b = nodes[ms[j]];
        if (a.rel == b.rel || !seen.insert(pack(ms[i], ms[j])).second) {
          continue;
        }
        conjs.push_back(BinExp(rels[a.rel].ColExpr(a.slot), BO::kEquals,
                               rels[b.rel].ColExpr(b.slot)));
        added = true;
      }
    }
  }
  if (added) {
    st->SetWhereClause(CombineConjuncts(conjs));
  }
  return added;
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
    if (!IsPlainAggSub(sub) || !SimpleSingleSrc(sub) ||
        !ResolveSources(sub, &ctes, ctx, &inner) || sub.Sources()[0].query)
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

bool DecorrelateSumOne(Stmt* st, const StrSet& ctes, const CteDefMap& cte_defs,
                       Txn& ctx, size_t* seq, StrSet* used) {
  vector<Rel> outer;
  if ((st == nullptr) || st->Sources().empty() || !st->WhereClause() ||
      st->ForUpdate() || HasStar(*st) || !AllInner(*st) ||
      !ResolveSources(
          *st, &ctes, ctx, &outer,
          {.derived = true, .join_cond = false, .cte_defs = &cte_defs})) {
    return false;
  }
  auto new_srcs = st->Sources();
  for (Src& s : new_srcs) {
    if (!s.query && s.alias.empty()) {
      s.alias = s.table;
    }
  }
  auto is_num = [](const Expr& e) {
    return IsConst(e) && !Val(e).IsNull() &&
           In(Val(e).type, VT::kInt64, VT::kDouble);
  };
  auto is_agg = [](const Expr& e) {
    if (!Is(e, TT::kAggregateExp)) {
      return false;
    }
    const auto& a = Agg(e);
    return !a.Distinct() && !a.HasWhereFilter() && !a.NeedsGroupContext() &&
           a.Child() && NullOnEmpty(a.GetType());
  };
  bool ch = RewriteWhere(st, [&](const Expr& conj, ExprVec* out) {
    if (!IsBin(conj) || !IsComparison(Bin(conj).Op())) {
      return false;
    }
    const auto& cmp = Bin(conj);
    auto rm = MatchScaled(cmp.Right(), IsQ, is_num);
    auto lm = MatchScaled(cmp.Left(), IsQ, is_num);
    if (rm.has_value() == lm.has_value()) {
      return false;
    }
    bool rq = rm.has_value();
    const Scaled& qm = rq ? *rm : *lm;
    const Expr& os = rq ? cmp.Left() : cmp.Right();
    const auto& qexp = qm.core->AsQueryExpression();
    if (!IsScalarQ(qexp) || IsImpureOrAgg(os) ||
        !CollectExprRels(os, outer, nullptr)) {
      return false;
    }
    const Stmt& sub = *qexp.Query();
    vector<Rel> inner;
    if (!IsPlainAggSub(sub, /*allow_multi=*/true) || !AllInner(sub) ||
        !ResolveSources(
            sub, &ctes, ctx, &inner,
            {.derived = true, .join_cond = false, .cte_defs = &cte_defs}) ||
        inner.empty()) {
      return false;
    }
    auto am = MatchScaled(sub.SelectList()[0].expression, is_agg, NonNullLit);
    if (!am || IsImpureOrAgg(Agg(am->core).Child())) {
      return false;
    }
    auto qch = RewriteInner(Agg(am->core).Child(), inner, outer, true);
    if (!qch || (*qch)->TouchedColumns().empty()) {
      return false;
    }
    vector<CorrPair> pairs;
    ExprVec preds, gb;
    if (!ClassifyCorrWhere(sub.WhereClause(), inner, outer, false, false,
                           &pairs, &preds) ||
        pairs.empty()) {
      return false;
    }
    Str al;
    do {
      al = "__tinylamb_corr_agg_" + to_string((*seq)++);
    } while (!used->insert(Low(al)).second);
    vector<ColRef> keys;
    vector<NE> sel;
    for (const auto& [ir, is, orf] : pairs) {
      const ColRef key_ref{.rel = ir, .slot = is};
      auto it = rg::find(keys, key_ref);
      Str kn = "__cs_k" + to_string(it - keys.begin());
      if (it == keys.end()) {
        keys.push_back(key_ref);
        gb.push_back(inner[ir].ColExpr(is));
        sel.emplace_back(kn, inner[ir].ColExpr(is));
        preds.push_back(
            UnaryExpressionExp(inner[ir].ColExpr(is), UO::kIsNotNull));
      }
      out->push_back(BinExp(outer[orf.rel].ColExpr(orf.slot), BO::kEquals,
                            ColExp(al, kn)));
    }
    sel.emplace_back("__cs_agg",
                     AggregateExpressionExp(Agg(am->core).GetType(),
                                            std::move(*qch), false));
    auto sub_derived = std::make_shared<Stmt>();
    vector<Src> dsrcs = sub.Sources();
    for (Src& ds : dsrcs) {
      if (!ds.query && ds.alias.empty()) {
        ds.alias = ds.table;
      }
    }
    sub_derived->SetSources(std::move(dsrcs));
    if (!preds.empty()) {
      sub_derived->SetWhereClause(CombineConjuncts(preds));
    }
    sub_derived->SetSelectList(std::move(sel));
    sub_derived->SetGroupBy(std::move(gb));
    new_srcs.emplace_back("", al, std::move(sub_derived));
    Expr ref = qm.Apply(am->Apply(ColExp(al, "__cs_agg")));
    out->push_back(rq ? BinExp(os, cmp.Op(), std::move(ref))
                      : BinExp(std::move(ref), cmp.Op(), os));
    return true;
  });
  if (ch) {
    st->SetSources(std::move(new_srcs));
  }
  return ch;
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
Expr FactorOrTree(const Expr& e, size_t depth = 0) {
  if (!e || depth > 64 || IsImpureOrAgg(e) || !IsBin(e)) {
    return e;
  }
  const BO op = Bin(e).Op();
  if (op != BO::kAnd && op != BO::kOr) {
    return e;
  }
  ExprVec parts = op == BO::kAnd ? SplitConjuncts(e) : rd::SplitDisjuncts(e);
  if (op == BO::kOr && parts.size() < 2) {
    return e;
  }
  bool ch = false;
  for (Expr& p : parts) {
    if (Expr np = FactorOrTree(p, depth + 1); np.get() != p.get()) {
      p = std::move(np);
      ch = true;
    }
  }
  if (op == BO::kAnd) {
    return ch ? CombineConjuncts(parts) : e;
  }
  auto bcs = SplitAll(parts);
  ExprVec hoisted = CommonConjuncts(bcs), rebuilt;
  if (hoisted.empty()) {
    return ch ? rd::CombineDisjuncts(parts) : e;
  }
  if (!StripHoisted(hoisted, &bcs, &rebuilt)) {
    hoisted.push_back(rd::CombineDisjuncts(rebuilt));
  }
  return CombineConjuncts(hoisted);
}

bool RewritePosCountOne(Stmt* st, const StrSet& ctes, Txn& ctx) {
  vector<Rel> outer;
  if ((st == nullptr) || !st->WhereClause() || st->Sources().empty() ||
      IsSetOp(*st) || st->ForUpdate() ||
      !ResolveSources(*st, &ctes, ctx, &outer)) {
    return false;
  }
  auto match_q = [](const Expr& e) -> const QueryExpression* {
    if (!IsBin(e)) {
      return nullptr;
    }
    const auto& b = Bin(e);
    for (int s = 0; s < 2; ++s) {
      const Expr &q = s ? b.Right() : b.Left(), &c = s ? b.Left() : b.Right();
      auto op = s ? FlipComparisonOp(b.Op()) : optional(b.Op());
      if (!IsQ(q) || !op || !IsNonParamConstant(c)) {
        continue;
      }
      const Value& v = Val(c);
      if (v.IsNull() || v.IsUnsigned() || v.type != VT::kInt64) {
        continue;
      }
      int64_t k = v.value.int_value;
      if ((*op == BO::kGreaterThan && k == 0) ||
          (*op == BO::kGreaterThanEquals && k == 1)) {
        return &q->AsQueryExpression();
      }
    }
    return nullptr;
  };
  return RewriteWhere(st, [&](const Expr& conj, ExprVec* out) {
    const auto* qp = match_q(conj);
    if (!qp || !IsScalarQ(*qp)) {
      return false;
    }
    const Stmt& sub = *qp->Query();
    if (!IsPlainAggSub(sub) || sub.ForUpdate()) {
      return false;
    }
    const Expr& sel = sub.SelectList()[0].expression;
    if (!Is(sel, TT::kAggregateExp)) {
      return false;
    }
    const auto& a = Agg(sel);
    vector<Rel> inner;
    if (a.GetType() != AT::kCount || a.Distinct() || a.IgnoreNulls() ||
        !IsPlainAgg(a) || !ResolveSources(sub, &ctes, ctx, &inner) ||
        inner.size() != 1) {
      return false;
    }
    optional<slot_t> cslot;
    const Expr& c = a.Child();
    if (c && !(IsStarColumn(c) && Col(c).schema.empty()) && !NonNullLit(c)) {
      auto res = IsCol(c) ? ResolveScoped(Col(c), inner, outer) : nullopt;
      if (!res || !res->first) {
        return false;
      }
      cslot = res->second.slot;
    }
    vector<CorrPair> eqs;
    ExprVec preds;
    if (!ClassifyCorrWhere(FactorOrTree(sub.WhereClause()), inner, outer, true,
                           true, &eqs, &preds) ||
        eqs.size() != 1 || (cslot && *cslot != eqs[0].in_slot)) {
      return false;
    }
    auto [ir, is, orf] = eqs[0];
    (void)ir;
    preds.push_back(UnaryExpressionExp(inner[0].ColExpr(is), UO::kIsNotNull));
    auto in_sub = MakeSub(sub.Sources()[0], inner[0].name, preds,
                          {{"", inner[0].ColExpr(is)}});
    out->push_back(QueryExpressionExp(
        std::move(in_sub), outer[orf.rel].ColExpr(orf.slot), false, false));
    return true;
  });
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

bool IsNestedJoinGroup(const Src& s) {
  return s.from_nested_join && !s.nested_sources.empty() && !s.query &&
         !s.unnest;
}

// NOLINTNEXTLINE(misc-no-recursion)
void CollectSourceNames(const Src& s, StrSet* out) {
  if (!s.nested_sources.empty()) {
    for (const Src& n : s.nested_sources) {
      CollectSourceNames(n, out);
    }
  } else if (Str n = SourceEffectiveName(s); !n.empty()) {
    out->insert(std::move(n));
  }
}

// Predicates that discard a nested join group's rows when the group sits at
// join kind `jt` (after reduction) under `above`: inner joins keep both the
// enclosing filters and ON, a null-supplying LEFT side only sees its ON, a
// preserved RIGHT side only sees the enclosing filters, FULL sees neither.
ExprVec NestedGroupFilters(JT jt, const ExprVec& above, const Expr& on) {
  ExprVec out;
  if (IsInner(jt) || jt == JT::kRight) {
    out = above;
  }
  if ((IsInner(jt) || jt == JT::kLeft) && on && !ContainsQueryExpression(on)) {
    out.push_back(on);
  }
  return out;
}

// Reduces outer joins inside a parenthesized join group using only filters
// that are known to discard the group's NULL-padded rows, then cascades into
// deeper groups.
bool ReduceNestedJoinList(  // NOLINT(misc-no-recursion)
    vector<Src>* srcs, const ExprVec& above) {
  auto rej = [&](const StrSet& q) {
    return !q.empty() && rg::any_of(above, [&](const Expr& e) {
      return CheckNullPolarity(e, q, true);
    });
  };
  StrSet prefix;
  bool ch = false;
  for (size_t i = 0; i < srcs->size(); ++i) {
    Src& s = (*srcs)[i];
    StrSet right;
    CollectSourceNames(s, &right);
    const bool reducible = (IsNestedJoinGroup(s) ||
                            (!s.query && !s.unnest && !s.from_nested_join)) &&
                           (!IsRF(s.join_type) || s.using_columns.empty());
    if (i > 0 && reducible) {
      const JT jt = ReducedOuterJoinType(
          s.join_type, [&] { return rej(prefix); }, [&] { return rej(right); });
      ch |= jt != s.join_type;
      s.join_type = jt;
    }
    if (IsNestedJoinGroup(s)) {
      ch |= ReduceNestedJoinList(
          &s.nested_sources,
          NestedGroupFilters(i == 0 ? JT::kInner : s.join_type, above,
                             s.join_condition));
    }
    prefix.insert(right.begin(), right.end());
  }
  return ch;
}
}  // namespace

bool ReduceOuterJoins(Stmt* st, Txn* ctx) {
  if ((st == nullptr) || st->Sources().empty()) {
    return false;
  }
  auto usable = [](const Expr& e) { return e && !ContainsQueryExpression(e); };
  bool has_w = usable(st->WhereClause()), has_h = usable(st->Having());
  auto is_outer = [](const Src& s) {
    return (s.join_type == JT::kLeft ||
            (IsRF(s.join_type) && s.using_columns.empty())) &&
           !s.query && !s.unnest &&
           (!s.from_nested_join || IsNestedJoinGroup(s));
  };
  auto has_group = [](const Src& s) { return IsNestedJoinGroup(s); };
  const bool any_group = rg::any_of(st->Sources(), has_group);
  if ((!has_w && !has_h && !any_group) ||
      (!any_group &&
       !rg::any_of(st->Sources() | std::views::drop(1), is_outer))) {
    return false;
  }
  auto srcs = st->Sources();
  vector<Rel> rels;
  bool complete = ctx != nullptr;
  for (size_t i = 0; complete && i < srcs.size(); ++i) {
    const Src& s = srcs[i];
    if (s.table.empty() || s.query || s.unnest || s.from_nested_join) {
      complete = false;
    } else if (auto tbl = ctx->GetTable(s.table); !tbl.HasValue()) {
      LOG(WARN) << "ReduceOuterJoins: GetTable(" << s.table
                << ") failed: " << ToString(tbl.GetStatus()) << " ("
                << tbl.GetStatus().GetMessage() << ")";
      complete = false;
    } else {
      rels.push_back({i, SourceEffectiveName(s), tbl.MoveValue(), {}});
    }
  }
  const auto* rp = complete ? &rels : nullptr;
  Expr qw = st->WhereClause();
  if (has_w && (rp != nullptr)) {
    if (Expr cand = qw; Qualify(&cand, *rp)) {
      qw = std::move(cand);
    }
  }
  auto rej = [&](const StrSet& q) {
    return !q.empty() &&
           ((has_w && CheckNullPolarity(qw, q, true)) ||
            (has_h && HavingRejectsNullsOnPaddedSide(*st, rp, q)));
  };
  const ExprVec where_filters = has_w ? ExprVec{qw} : ExprVec{};
  StrSet prefix;
  CollectSourceNames(srcs[0], &prefix);
  bool ch = false;
  if (IsNestedJoinGroup(srcs[0])) {
    ch |= ReduceNestedJoinList(&srcs[0].nested_sources, where_filters);
  }
  for (size_t i = 1; i < srcs.size(); ++i) {
    Src& s = srcs[i];
    StrSet right;
    CollectSourceNames(s, &right);
    if (is_outer(s)) {
      const JT jt = ReducedOuterJoinType(
          s.join_type, [&] { return rej(prefix); }, [&] { return rej(right); });
      ch |= jt != s.join_type;
      s.join_type = jt;
    }
    if (IsNestedJoinGroup(s)) {
      ch |= ReduceNestedJoinList(
          &s.nested_sources,
          NestedGroupFilters(s.join_type, where_filters, s.join_condition));
    }
    prefix.insert(right.begin(), right.end());
  }
  if (ch) {
    st->SetSources(std::move(srcs));
  }
  return ch;
}

// Lean: AvgMinMaxHavingDistinct.lean
// (unused_left_join_elim_idempotent_aggs_sound).
bool EliminateUnusedOuterJoinsForIdempotentResult(Stmt* select, Txn& ctx) {
  vector<Rel> rels;
  if ((select == nullptr) || select->Sources().size() < 2 || IsSetOp(*select) ||
      select->Qualify() || select->ForUpdate() || select->HasDistinctOn() ||
      !select->GroupingSets().empty() || !select->GroupingSetKeys().empty() ||
      !ResolveSources(*select, nullptr, ctx, &rels, {.no_rf = true})) {
    return false;
  }
  ExprMap aliases;
  if (!CollectAliases(*select, true, &aliases)) {
    return false;
  }
  bool saw_agg = false;
  vector<bool> used(rels.size(), false);
  auto collect = [&](auto& self, const Expr& e) -> bool {
    return WalkPlain(
        e,
        [&](const AggregateExpression& a) {
          AT t = a.GetType();
          saw_agg = true;
          bool ok = !a.NeedsGroupContext() && !a.HasInnerGroupBy() &&
                    (In(t, AT::kMin, AT::kMax, AT::kLogicalAnd, AT::kLogicalOr,
                        AT::kBitAnd, AT::kBitOr) ||
                     (a.Distinct() && a.Child() &&
                      In(t, AT::kCount, AT::kSum, AT::kAvg)));
          return ok && self(self, a.Child()) && self(self, a.WhereFilter());
        },
        [&](const CN& c) {
          auto r = ResolveCol(c, rels, true);
          if (r) {
            used[r->rel] = true;
          }
          return r.has_value();
        });
  };
  auto chk = [&](const Expr& e, bool al) {
    return collect(collect, al ? SubstituteSelectAliases(e, aliases, true) : e);
  };
  if (!CheckClauses(*select, chk) || !chk(select->Having(), true) ||
      !chk(select->WhereClause(), false) ||
      (!saw_agg && (!select->Distinct() || !select->GroupBy().empty() ||
                    select->Having()))) {
    return false;
  }
  auto stype = [](const Expr& e, RelSpan sc) -> optional<VT> {
    if (IsConst(e)) {
      return Val(e).type;
    }
    auto r = IsCol(e) ? ResolveCol(Col(e), sc, true) : nullopt;
    return r ? optional(sc[r->rel].GetCol(r->slot).Type()) : nullopt;
  };
  auto nothrow = [&](auto& self, const Expr& e, RelSpan sc) -> bool {
    if (!e) {
      return false;
    }
    if (ExpressionCannotThrowForPlanner(e)) {
      return true;
    }
    if (IsBin(e)) {
      const auto& b = Bin(e);
      if (!self(self, b.Left(), sc) || !self(self, b.Right(), sc)) {
        return false;
      }
      BO op = b.Op();
      if (In(op, BO::kAnd, BO::kOr, BO::kXor)) {
        return true;
      }
      if (!IsComparison(op) &&
          !In(op, BO::kIsDistinctFrom, BO::kIsNotDistinctFrom)) {
        return false;
      }
      auto lt = stype(b.Left(), sc), rt = stype(b.Right(), sc);
      if (!lt || !rt || *lt == VT::kArray || *rt == VT::kArray) {
        return false;
      }
      return *lt == VT::kNull || *rt == VT::kNull || *lt == *rt ||
             (In(*lt, VT::kInt64, VT::kDouble, VT::kNumeric) &&
              In(*rt, VT::kInt64, VT::kDouble, VT::kNumeric));
    }
    return Is(e, TT::kUnaryExp) &&
           In(Un(e).Op(), UO::kNot, UO::kIsNull, UO::kIsNotNull, UO::kIsTrue,
              UO::kIsFalse, UO::kIsNotTrue, UO::kIsNotFalse) &&
           self(self, Un(e).Child(), sc);
  };
  auto srcs = select->Sources();
  vector<bool> keep(srcs.size(), true);
  bool dropped = false;
  for (size_t idx = srcs.size(); idx-- > 1;) {
    const Src& cand = srcs[idx];
    if (cand.join_type != JT::kLeft || !cand.join_condition || used[idx] ||
        ContainsQueryExpression(cand.join_condition)) {
      continue;
    }
    bool ref_later = false;
    for (size_t j = idx + 1; j < srcs.size() && !ref_later; ++j) {
      const Expr& jc = srcs[j].join_condition;
      if (!keep[j] || !jc) {
        continue;
      }
      std::unordered_set<size_t> jr;
      // TouchedColumns() omits correlated refs inside subqueries (T4157).
      ref_later = ContainsQueryExpression(jc) ||
                  !CollectExprRels(jc, rels, &jr, true) || jr.contains(idx);
    }
    RelSpan prefix(rels.data(), idx + 1);  // <= idx remain kept (downward).
    if (!ref_later && nothrow(nothrow, cand.join_condition, prefix) &&
        CollectExprRels(cand.join_condition, prefix, nullptr, true)) {
      keep[idx] = false;
      dropped = true;
    }
  }
  if (!dropped) {
    return false;
  }
  vector<Src> rem;
  for (size_t i = 0; i < srcs.size(); ++i) {
    if (keep[i]) {
      rem.push_back(std::move(srcs[i]));
    }
  }
  select->SetSources(std::move(rem));
  return true;
}

// Lean: UnionAndJoinRewrites.lean
// (outer_join_intervening_inner_to_antijoin_sound,
// inner_prefix_reorder_and_filter_under_left_joins_sound).
bool PullInnerJoinsBeforeLeftJoins(Stmt* select, Txn& ctx) {
  if (select == nullptr) {
    return false;
  }
  const auto& ctes = select->WithQueries();
  bool ch = false;
  for (const auto& [nm, body] : ctes) {
    if (body && !select->IsRecursiveWith(nm)) {
      ch |= PullInnerBeforeLeftOne(body.get(), ctx, ctes);
    }
  }
  for (const Src& s : select->Sources()) {
    if (s.query && !s.is_lateral) {
      ch |= PullInnerBeforeLeftOne(s.query.get(), ctx, ctes);
    }
  }
  ch |= PullInnerBeforeLeftOne(select, ctx, ctes);
  return ch;
}
bool FactorAndEnvelopeDisjunctiveWhere(Stmt* select, Txn& ctx) {
  return WalkCte(select, {}, true, true, ctx, FactorAndEnvelopeOne);
}
bool SynthesizeTransitiveEquijoins(Stmt* select, Txn& ctx) {
  return WalkCte(select, {}, false, false, ctx, SynthesizeTransitiveOne);
}
bool DecorrelateGroupedSubqueries(Stmt* select, Txn& ctx) {
  size_t seq = 0;
  StrSet used;
  if (select != nullptr) {
    CollectAliasesInUse(*select, &used);
  }
  auto walk_where_subqueries = [&](auto&& self, Stmt* s, const StrSet& c,
                                   const CteDefMap& defs, Txn& tx) -> bool {
    bool ch = false;
    if (s != nullptr && s->WhereClause()) {
      for (const Expr& conj : SplitConjuncts(s->WhereClause())) {
        if (conj && Is(conj, TT::kQueryExp)) {
          const auto& qe = conj->AsQueryExpression();
          if (!qe.Exists() && !qe.Negated() &&
              (qe.Mode() == QuantifierMode::kIn ||
               (qe.Mode() == QuantifierMode::kAny && qe.Op() == BO::kEquals)) &&
              qe.Query()) {
            Stmt* sub = const_cast<Stmt*>(qe.Query().get());
            ch |= self(self, sub, c, defs, tx);
            ch |= DecorrelateSumOne(sub, c, defs, tx, &seq, &used);
          }
        }
      }
    }
    return ch;
  };
  auto walk = [&](auto&& self, Stmt* st, StrSet ctes, CteDefMap defs) -> bool {
    if (st == nullptr) {
      return false;
    }
    const CteDefMap outer_defs = defs;
    for (const auto& [nm, body] : st->WithQueries()) {
      const Str lo = Low(nm);
      ctes.insert(lo);
      if (body && !st->IsRecursiveWith(nm)) {
        defs[lo] = body.get();
      } else {
        defs.erase(lo);
      }
    }
    bool ch = false;
    for (const auto& [nm, body] : st->WithQueries()) {
      if (!body || st->IsRecursiveWith(nm)) {
        continue;
      }
      CteDefMap body_defs = defs;
      const Str lo = Low(nm);
      if (auto it = outer_defs.find(lo); it != outer_defs.end()) {
        body_defs[lo] = it->second;
      } else {
        body_defs.erase(lo);
      }
      ch |= self(self, body.get(), ctes, std::move(body_defs));
    }
    for (const Src& s : st->Sources()) {
      if (!s.is_lateral && s.query) {
        ch |= self(self, s.query.get(), ctes, defs);
      }
    }
    ch |= walk_where_subqueries(walk_where_subqueries, st, ctes, defs, ctx);
    ch |= DecorrelateSumOne(st, ctes, defs, ctx, &seq, &used);
    ch |= LiftCollections(st, ctes, ctx, &seq, &used);
    return ch;
  };
  return walk(walk, select, {}, {});
}
bool RewriteCorrelatedPositiveCountToInSubquery(Stmt* select, Txn& ctx) {
  return WalkCte(select, {}, true, true, ctx, RewritePosCountOne);
}

namespace {
void CollectOrDisjuncts(const Expr& e, ExprVec* out) {
  if (!e) {
    return;
  }
  if (e->Type() == TT::kBinaryExp && e->AsBinaryExpression().Op() == BO::kOr) {
    CollectOrDisjuncts(e->AsBinaryExpression().Left(), out);
    CollectOrDisjuncts(e->AsBinaryExpression().Right(), out);
    return;
  }
  out->push_back(e);
}

bool DecorrelateDisjunctiveExistsOne(Stmt* st, const StrSet& ctes, Txn& ctx,
                                     size_t* seq, StrSet* used) {
  if (st == nullptr || !st->WhereClause() || st->Sources().empty() ||
      st->ForUpdate()) {
    return false;
  }
  // Appending a derived source would leak `__or_exists_k` into bare `SELECT *`.
  if (rg::any_of(st->SelectList(), [](const NE& item) {
        return IsStarColumn(item.expression) &&
               Col(item.expression).schema.empty();
      })) {
    return false;
  }
  const auto is_cte = [&](SV name) {
    return rg::any_of(ctes, [&](const Str& cn) { return IdEq(cn, name); });
  };
  struct BoundRel {
    Str eff_lower;
    Str eff_name;
    std::shared_ptr<Table> table;
  };
  vector<BoundRel> outer_rels;
  StrSet outer_seen;
  bool outer_all_resolved = true;
  for (const Src& s : st->Sources()) {
    if ((s.join_type != JoinType::kCross && s.join_type != JoinType::kInner) ||
        s.from_nested_join || !s.using_columns.empty()) {
      return false;
    }
    // Only the exposed (effective) name is in scope when a source is aliased.
    const Str eff = SourceEffectiveName(s);
    const Str eff_lo = AsciiToLower(eff);
    if (eff_lo.empty() || !outer_seen.insert(eff_lo).second) {
      return false;
    }
    std::shared_ptr<Table> tbl;
    if (!s.table.empty() && !s.query && !s.unnest && !is_cte(s.table)) {
      if (auto t = ctx.GetTable(s.table); t.HasValue() && t.Value()) {
        tbl = t.MoveValue();
      }
    }
    if (tbl == nullptr) {
      outer_all_resolved = false;
    }
    outer_rels.push_back(BoundRel{eff_lo, eff, std::move(tbl)});
  }
  const auto key_compatible = [](const Column& a, const Column& b) {
    if (a.Type() != b.Type() || a.IsUnsigned() != b.IsUnsigned() ||
        a.IsBool() != b.IsBool() || a.IsVector() || b.IsVector() ||
        a.GetCollation() != b.GetCollation()) {
      return false;
    }
    if (a.Type() == VT::kVarChar &&
        static_cast<Collation>(a.GetCollation()) != Collation::kNone) {
      return false;
    }
    return In(a.Type(), VT::kInt64, VT::kDouble, VT::kNumeric, VT::kDate,
              VT::kTimestamp, VT::kDatetime, VT::kTime, VT::kVarChar,
              VT::kBytes);
  };

  ExprVec conjs = SplitConjuncts(st->WhereClause());
  ExprVec new_conjs;
  new_conjs.reserve(conjs.size());
  vector<Src> added_sources;
  bool changed = false;

  for (const Expr& conj : conjs) {
    ExprVec disj;
    CollectOrDisjuncts(conj, &disj);
    if (disj.size() < 2) {
      new_conjs.push_back(conj);
      continue;
    }
    struct BranchInfo {
      const Stmt* sub{nullptr};
      Expr inner_key;
      ExprVec inner_conjs;
    };
    vector<BranchInfo> branches;
    branches.reserve(disj.size());
    optional<ColumnName> shared_outer_col;
    bool all_ok = true;

    for (const Expr& d : disj) {
      if (!d || d->Type() != TT::kQueryExp) {
        all_ok = false;
        break;
      }
      const auto& qe = d->AsQueryExpression();
      if (!qe.Exists() || qe.Negated() || !qe.Query()) {
        all_ok = false;
        break;
      }
      const Stmt& sub = *qe.Query();
      if (!sub.WithQueries().empty() || !sub.UnionAll().empty() ||
          sub.GetSetOperationTree() != nullptr || sub.Having() ||
          sub.Qualify() || sub.IsGroupAll() || sub.IsGroupByAll() ||
          sub.Offset() != 0 || (sub.HasLimit() && sub.Limit() <= 0) ||
          sub.Sources().empty() || !sub.WhereClause() ||
          relational_detail::ContainsQuery(sub.WhereClause()) ||
          rd::StatementContainsVolatileFunction(sub) ||
          (sub.GroupBy().empty() &&
           rg::any_of(sub.SelectList(), [](const NE& item) {
             return item.expression && rd::ContainsAggregate(item.expression);
           }))) {
        all_ok = false;
        break;
      }
      vector<BoundRel> inner_rels;
      StrSet inner_seen;
      ExprVec sub_conjs = SplitConjuncts(sub.WhereClause());
      for (const Src& isrc : sub.Sources()) {
        if (isrc.table.empty() || isrc.query || isrc.unnest || isrc.sample ||
            isrc.is_lateral || isrc.from_nested_join ||
            !isrc.using_columns.empty() || is_cte(isrc.table) ||
            (isrc.join_type != JoinType::kCross &&
             isrc.join_type != JoinType::kInner) ||
            (isrc.join_condition &&
             relational_detail::ContainsQuery(isrc.join_condition))) {
          all_ok = false;
          break;
        }
        // Track only the effective (aliased) name so self-joins like
        // `FROM t WHERE EXISTS (SELECT 1 FROM t AS t2 WHERE t2.k = t.k)` do
        // not mask the outer `t`.
        const Str eff = SourceEffectiveName(isrc);
        const Str eff_lo = AsciiToLower(eff);
        if (eff_lo.empty() || !inner_seen.insert(eff_lo).second) {
          all_ok = false;
          break;
        }
        auto t = ctx.GetTable(isrc.table);
        if (!t.HasValue() || !t.Value()) {
          all_ok = false;
          break;
        }
        inner_rels.push_back(BoundRel{eff_lo, eff, t.MoveValue()});
        if (isrc.join_condition) {
          for (Expr& jc : SplitConjuncts(isrc.join_condition)) {
            sub_conjs.push_back(std::move(jc));
          }
        }
      }
      if (!all_ok) {
        break;
      }
      enum class ColScope : uint8_t { kUnknown, kInner, kOuter };
      struct ResolvedCol {
        ColScope scope{ColScope::kUnknown};
        const Column* def{nullptr};
        ColumnName name{};
      };
      const auto resolve_in =
          [](const vector<BoundRel>& rels, const ColumnName& c,
             bool* matched_qual) -> std::pair<const BoundRel*, const Column*> {
        *matched_qual = false;
        if (!c.schema.empty()) {
          const Str lo = AsciiToLower(c.schema);
          for (const BoundRel& r : rels) {
            if (r.eff_lower != lo) {
              continue;
            }
            *matched_qual = true;
            if (r.table == nullptr) {
              return {nullptr, nullptr};
            }
            const int off = r.table->GetSchema().Offset(ColumnName("", c.name));
            if (off < 0) {
              return {nullptr, nullptr};
            }
            return {&r,
                    &r.table->GetSchema().GetColumn(static_cast<size_t>(off))};
          }
          return {nullptr, nullptr};
        }
        const BoundRel* hit_rel = nullptr;
        const Column* hit_col = nullptr;
        for (const BoundRel& r : rels) {
          if (r.table == nullptr) {
            continue;
          }
          const int off = r.table->GetSchema().Offset(ColumnName("", c.name));
          if (off < 0) {
            continue;
          }
          if (hit_rel != nullptr) {
            *matched_qual = true;  // Ambiguous bare column.
            return {nullptr, nullptr};
          }
          hit_rel = &r;
          hit_col = &r.table->GetSchema().GetColumn(static_cast<size_t>(off));
        }
        return {hit_rel, hit_col};
      };
      const auto resolve_col = [&](const ColumnName& c) -> ResolvedCol {
        if (c.name.empty() || c.name == "*") {
          return {};
        }
        bool in_qual = false;
        if (auto [ir, ic] = resolve_in(inner_rels, c, &in_qual);
            ic != nullptr) {
          return {ColScope::kInner, ic,
                  ColumnName(ir->eff_name, ic->Name().name)};
        }
        if (in_qual) {
          return {};
        }
        if (c.schema.empty() && !outer_all_resolved) {
          return {};
        }
        bool out_qual = false;
        if (auto [or_, oc] = resolve_in(outer_rels, c, &out_qual);
            oc != nullptr) {
          return {ColScope::kOuter, oc,
                  ColumnName(or_->eff_name, oc->Name().name)};
        }
        return {};
      };
      for (const Expr& gk : sub.GroupBy()) {
        if (!gk || rd::ContainsQuery(gk)) {
          all_ok = false;
          break;
        }
        for (const ColumnName& c : gk->TouchedColumns()) {
          if (resolve_col(c).scope != ColScope::kInner) {
            all_ok = false;
            break;
          }
        }
        if (!all_ok) {
          break;
        }
      }
      if (!all_ok) {
        break;
      }

      BranchInfo bi;
      bi.sub = &sub;
      size_t corr_count = 0;
      optional<ColumnName> branch_outer;
      for (const Expr& sc : sub_conjs) {
        bool touches_outer = false;
        for (const ColumnName& c : sc->TouchedColumns()) {
          const ColScope scope = resolve_col(c).scope;
          if (scope == ColScope::kUnknown) {
            all_ok = false;
            break;
          }
          if (scope == ColScope::kOuter) {
            touches_outer = true;
          }
        }
        if (!all_ok) {
          break;
        }
        if (!touches_outer) {
          bi.inner_conjs.push_back(sc);
          continue;
        }
        ++corr_count;
        if (corr_count > 1 || sc->Type() != TT::kBinaryExp) {
          all_ok = false;
          break;
        }
        const auto& bin = sc->AsBinaryExpression();
        if (bin.Op() != BO::kEquals || !bin.Left() || !bin.Right() ||
            bin.Left()->Type() != TT::kColumnValue ||
            bin.Right()->Type() != TT::kColumnValue) {
          all_ok = false;
          break;
        }
        const ResolvedCol lr =
            resolve_col(bin.Left()->AsColumnValue().GetColumnName());
        const ResolvedCol rr =
            resolve_col(bin.Right()->AsColumnValue().GetColumnName());
        const bool l_out = lr.scope == ColScope::kOuter;
        const bool r_out = rr.scope == ColScope::kOuter;
        if (lr.scope == ColScope::kUnknown || rr.scope == ColScope::kUnknown ||
            l_out == r_out || lr.def == nullptr || rr.def == nullptr ||
            !key_compatible(*lr.def, *rr.def)) {
          all_ok = false;
          break;
        }
        branch_outer = l_out ? lr.name : rr.name;
        bi.inner_key = l_out ? bin.Right() : bin.Left();
      }
      if (!all_ok || corr_count != 1 || !branch_outer.has_value() ||
          !bi.inner_key) {
        all_ok = false;
        break;
      }
      if (!shared_outer_col.has_value()) {
        shared_outer_col = branch_outer;
      } else if (!IdentifierEquals(shared_outer_col->schema,
                                   branch_outer->schema) ||
                 !IdentifierEquals(shared_outer_col->name,
                                   branch_outer->name)) {
        all_ok = false;
        break;
      }
      branches.push_back(std::move(bi));
    }
    if (!all_ok || branches.size() < 2 || !shared_outer_col.has_value()) {
      new_conjs.push_back(conj);
      continue;
    }

    Str alias;
    do {
      alias = "__or_exists_" + std::to_string((*seq)++);
    } while (!used->insert(AsciiToLower(alias)).second);
    const Str key_col_name = "__or_exists_k";

    auto make_branch = [&](const BranchInfo& bi) -> StmtPtr {
      auto br = std::make_shared<Stmt>();
      br->SetDistinct(true);
      // All inner join_condition conjuncts were already extracted into
      // `sub_conjs` (with the correlated equality removed); clear them on the
      // cloned sources so no dangling outer reference remains.
      vector<Src> br_srcs = bi.sub->Sources();
      for (Src& bs : br_srcs) {
        bs.join_condition = nullptr;
        bs.join_type = JoinType::kCross;
      }
      br->SetSources(std::move(br_srcs));
      br->SetSelectList({NamedExpression(key_col_name, bi.inner_key)});
      ExprVec w = bi.inner_conjs;
      w.push_back(UnaryExpressionExp(bi.inner_key, UnaryOperation::kIsNotNull));
      br->SetWhereClause(CombineConjuncts(w));
      return br;
    };
    StmtPtr union_stmt = make_branch(branches[0]);
    for (size_t i = 1; i < branches.size(); ++i) {
      union_stmt->AddSetOperation(SetOperationKind::kUnion,
                                  make_branch(branches[i]));
    }
    union_stmt->MarkUnionDistinct();

    Src derived;
    derived.alias = alias;
    derived.query = std::move(union_stmt);
    derived.join_type = JoinType::kCross;
    added_sources.push_back(std::move(derived));
    new_conjs.push_back(
        BinaryExpressionExp(ColumnValueExp(*shared_outer_col), BO::kEquals,
                            ColumnValueExp(ColumnName(alias, key_col_name))));
    changed = true;
  }

  if (!changed) {
    return false;
  }
  vector<Src> srcs = st->Sources();
  for (Src& s : added_sources) {
    srcs.push_back(std::move(s));
  }
  st->SetSources(std::move(srcs));
  st->SetWhereClause(CombineConjuncts(new_conjs));
  return true;
}
}  // namespace

bool DecorrelateDisjunctiveExistsToDerivedJoin(Stmt* select, Txn& ctx) {
  size_t seq = 0;
  StrSet used;
  if (select != nullptr) {
    CollectAliasesInUse(*select, &used);
  }
  return WalkCte(select, {}, false, false, ctx, [&](Stmt* s, auto& c, Txn& tx) {
    return DecorrelateDisjunctiveExistsOne(s, c, tx, &seq, &used);
  });
}

bool RewriteDistributeJoinOverUnionAll(Stmt* st, Txn& ctx) {
  if (st == nullptr) {
    return false;
  }
  bool ch = false;
  for (const Str& wn : st->WithQueryOrder()) {
    if (auto it = st->WithQueries().find(wn); it != st->WithQueries().end()) {
      ch |= RewriteDistributeJoinOverUnionAll(it->second.get(), ctx);
    }
  }
  for (const auto& br : st->UnionAll()) {
    ch |= RewriteDistributeJoinOverUnionAll(br.get(), ctx);
  }
  for (const auto& s : st->Sources()) {
    ch |= RewriteDistributeJoinOverUnionAll(s.query.get(), ctx);
  }
  const auto& srcs = st->Sources();
  const auto& sl = st->SelectList();
  if (srcs.size() < 2 || !NoGroupOrLimit(*st) || !st->OrderBy().empty() ||
      IsSetOp(*st) || st->AsStruct() || st->ForUpdate() || sl.empty() ||
      HasCplx(st->WhereClause())) {
    return ch;
  }
  for (const auto& it : sl) {
    if (!it.expression || HasCplx(it.expression) ||
        IsStarColumn(it.expression)) {
      return ch;
    }
  }
  for (const Src& s : srcs) {
    if (!IsInner(s.join_type) || s.unnest || s.sample ||
        !s.using_columns.empty() || HasCplx(s.join_condition)) {
      return ch;
    }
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
  struct BInfo {
    Str table, alias;
    vector<Str> cols;
    Expr where;
  };
  vector<BInfo> binfos;
  for (const Stmt* br : branches) {
    if (br->Sources().size() != 1 || !NoGroupOrLimit(*br) ||
        !br->WithQueries().empty() || br->Distinct() ||
        !br->OrderBy().empty() || HasCplx(br->WhereClause()) ||
        br->SelectList().size() != umap.size()) {
      return ch;
    }
    const Src& bs = br->Sources()[0];
    if (bs.query || bs.unnest || bs.sample || bs.table.empty()) {
      return ch;
    }
    auto tbl = ctx.GetTable(bs.table);
    if (!tbl.HasValue()) {
      return ch;
    }
    BInfo inf{.table = bs.table,
              .alias = SourceEffectiveName(bs),
              .cols = {},
              .where = br->WhereClause()};
    for (const auto& it : br->SelectList()) {
      if (!IsCol(it.expression)) {
        return ch;
      }
      const auto& cn = Col(it.expression);
      if (BadName(cn.name) || !QualOk(cn.schema, inf.alias, inf.table) ||
          tbl.Value()->GetSchema().Offset({"", cn.name}) < 0) {
        return ch;
      }
      inf.cols.push_back(cn.name);
    }
    binfos.push_back(std::move(inf));
  }
  StrSet other_cols, used;
  for (size_t i = 0; i < srcs.size(); ++i) {
    AddSrcNames(srcs[i], &used);
    if (i == ui) {
      continue;
    }
    if (!srcs[i].query && !srcs[i].table.empty()) {
      if (auto ot = ctx.GetTable(srcs[i].table); ot.HasValue()) {
        AddColsLower(ot.Value()->GetSchema(), &other_cols);
      }
    } else if (srcs[i].query) {
      for (const auto& it : srcs[i].query->SelectList()) {
        if (Str nm = OutName(it); !BadName(nm)) {
          other_cols.insert(Low(nm));
        }
      }
    }
  }
  if (used.contains("__du_union")) {
    return ch;
  }
  for (size_t bi = 0; bi < binfos.size(); ++bi) {
    if (used.contains("__du_b" + to_string(bi))) {
      return ch;
    }
  }
  const Str& u_alias = srcs[ui].alias;
  bool ok = true;
  vector<StmtPtr> built;
  for (size_t bi = 0; bi < binfos.size(); ++bi) {
    const BInfo& inf = binfos[bi];
    const Str ba = "__du_b" + to_string(bi);
    auto rw = [&](const Expr& expr) {
      return MapExpression(expr, Always, [&](const Expr& n) {
        if (!IsCol(n)) {
          return n;
        }
        bool is_u = IdEq(Col(n).schema, u_alias);
        if (!is_u && !Col(n).schema.empty()) {
          return n;
        }
        Str nl = Low(Col(n).name);
        auto it = umap.find(nl);
        if (it == umap.end() || (!is_u && other_cols.contains(nl))) {
          if (is_u || it != umap.end()) {
            ok = false;
          }
          return n;
        }
        return ColExp(ba, inf.cols[it->second]);
      });
    };
    vector<NE> bsel;
    for (size_t si = 0; si < sl.size(); ++si) {
      Str al = OutName(sl[si]);
      bsel.emplace_back(al.empty() ? "__du_c" + to_string(si) : std::move(al),
                        rw(sl[si].expression));
    }
    ExprVec wp;
    if (st->WhereClause()) {
      wp.push_back(rw(st->WhereClause()));
    }
    if (inf.where) {
      wp.push_back(MapExpression(inf.where, Always, [&](const Expr& n) {
        return IsCol(n) && QualOk(Col(n).schema, inf.alias, inf.table)
                   ? ColExp(ba, Col(n).name)
                   : n;
      }));
    }
    auto bsrcs = srcs;
    if (auto& jc = bsrcs[ui].join_condition) {
      wp.push_back(rw(jc));
    }
    bsrcs[ui] = Src(inf.table, ba);
    for (Src& s : bsrcs) {
      if (s.join_condition) {
        s.join_condition = rw(s.join_condition);
      }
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
  vector<NE> osel;
  for (size_t si = 0; si < sl.size(); ++si) {
    const Str& cn = built[0]->SelectList()[si].name;
    osel.emplace_back(sl[si].name.empty() ? cn : sl[si].name,
                      ColExp("__du_union", cn));
  }
  st->SetSelectList(std::move(osel));
  st->SetSources({Src("", "__du_union", std::move(usub))});
  st->SetWhereClause(nullptr);
  return true;
}

bool BypassDisjointUnionGroupBy(Stmt* select) {
  if ((select == nullptr) || !SimpleSingleSrc(*select) ||
      select->GroupBy().empty() || rd::HasWindowFunctions(*select) ||
      StmtUsesPreparedValues(*select)) {
    return false;
  }
  const Src& foo = select->Sources()[0];
  vector<StmtPtr> brs;
  vector<Str> b0;
  StrIdx col_idx;
  if (!foo.query || foo.alias.empty() || !IsPlainSlot(foo) ||
      foo.join_type != JT::kCross || !ExtractPureUnionAll(*foo.query, &brs) ||
      HasStar(*brs[0]) || !BuildOutIdx(*brs[0], false, &col_idx, &b0)) {
    return false;
  }
  for (size_t b = 1; b < brs.size(); ++b) {
    if (brs[b]->SelectList().size() != b0.size() || HasStar(*brs[b])) {
      return false;
    }
  }
  vector<Value> tags;
  if (!rg::any_of(select->GroupBy(), [&](const Expr& gk) {
        if (!IsCol(gk) || !QualOk(Col(gk).schema, foo.alias)) {
          return false;
        }
        auto it = col_idx.find(Low(Col(gk).name));
        return it != col_idx.end() &&
               CollectDistinctTags(brs, it->second, false, &tags);
      })) {
    return false;
  }
  const auto& sl = select->SelectList();
  vector<Str> onames;
  StrSet seen_o;
  for (size_t i = 0; i < sl.size(); ++i) {
    Str nm = InferSelectItemOutputName(sl[i], i);
    if (!seen_o.insert(Low(nm)).second) {
      seen_o.insert(Low(nm += "_" + to_string(i)));
    }
    onames.push_back(std::move(nm));
  }
  vector<Stmt::OrderByTerm> merged_ord;
  for (auto mt : select->OrderBy()) {
    const Expr& te = mt.expression;
    if (!te) {
      return false;
    }
    if (!IsConst(te)) {
      optional<size_t> hit;
      for (size_t i = 0; i < sl.size() && !hit; ++i) {
        const Expr& se = sl[i].expression;
        bool ch = IsCol(te) &&
                  ((Col(te).schema.empty() && IdEq(onames[i], Col(te).name)) ||
                   (IsCol(se) && QualOk(Col(te).schema, foo.alias) &&
                    QualOk(Col(se).schema, foo.alias) &&
                    IdEq(Col(te).name, Col(se).name)));
        if (ch || (se && ExprAstEquals(se, te))) {
          hit = i;
        }
      }
      if (!hit) {
        return false;
      }
      mt.expression = ColExp("", onames[*hit]);
    }
    merged_ord.push_back(std::move(mt));
  }
  bool has_lim = select->HasLimit();
  size_t o_lim = select->Limit(), o_off = select->Offset();
  if (has_lim && o_off > SIZE_MAX - o_lim) {
    return false;
  }
  optional<size_t> b_lim = has_lim ? optional(o_lim + o_off) : nullopt;
  auto clone_named = [](const Stmt& s, const vector<Str>& names) {
    auto c = std::make_shared<Stmt>(s);
    auto sel = c->SelectList();
    for (size_t i = 0; i < names.size(); ++i) {
      sel[i].name = names[i];
    }
    c->SetSelectList(std::move(sel));
    return c;
  };
  vector<StmtPtr> flat;
  for (const auto& br : brs) {
    auto bo = clone_named(*select, onames);
    if (!has_lim) {
      bo->SetOrderBy({});
    }
    bo->SetLimit(b_lim);
    bo->SetOffset(0);
    auto bsrcs = bo->Sources();
    bsrcs[0].query = clone_named(*br, b0);
    bo->SetSources(std::move(bsrcs));
    if (!FlattenGroupedDerivedJoinCore(bo.get())) {
      return false;
    }
    auto gb = bo->GroupBy();
    if (std::erase_if(gb, [](auto& g) { return !g || IsConst(g); }) != 0U &&
        !gb.empty()) {
      bo->SetGroupBy(std::move(gb));
    }
    auto ord = bo->OrderBy();
    if (std::erase_if(ord, [](auto& t) {
          return IsNonParamConstant(t.expression) &&
                 (Val(t.expression).type != VT::kInt64 ||
                  Val(t.expression).IsNull());
        }) != 0U) {
      bo->SetOrderBy(std::move(ord));
    }
    flat.push_back(std::move(bo));
  }
  bool disjoint_ordered_by_head = false;
  if (has_lim && !merged_ord.empty()) {
    const Expr& lead = merged_ord[0].expression;
    optional<size_t> li;
    if (IsConst(lead)) {
      const Value& ov = Val(lead);
      if (!ov.IsNull() && ov.type == VT::kInt64 && ov.value.int_value >= 1 &&
          static_cast<size_t>(ov.value.int_value) <= onames.size()) {
        li = static_cast<size_t>(ov.value.int_value) - 1;
      }
    } else if (IsCol(lead) && Col(lead).schema.empty()) {
      for (size_t i = 0; i < onames.size() && !li; ++i) {
        if (IdEq(onames[i], Col(lead).name)) {
          li = i;
        }
      }
    }
    if (li && CollectDistinctTags(flat, *li, true, &tags)) {
      vector<std::pair<Value, StmtPtr>> kv;
      kv.reserve(flat.size());
      for (size_t i = 0; i < flat.size(); ++i) {
        kv.emplace_back(std::move(tags[i]), std::move(flat[i]));
      }
      bool asc = merged_ord[0].ascending;
      rg::sort(kv, [&](auto& a, auto& b) {
        return asc ? a.first < b.first : b.first < a.first;
      });
      for (size_t i = 0; i < kv.size(); ++i) {
        flat[i] = std::move(kv[i].second);
      }
      disjoint_ordered_by_head = true;
    }
  }
  auto tree = std::make_shared<SetOperationTree>();
  tree->grouped = true;
  tree->disjoint_ordered_by_head = disjoint_ordered_by_head;
  tree->first = flat[0];
  *select = *flat[0];
  select->ClearUnionAll();
  for (size_t b = 1; b < flat.size(); ++b) {
    tree->branches.push_back(flat[b]);
    tree->kinds.push_back(SetOperationKind::kUnionAll);
    select->AddUnionAll(flat[b]);
  }
  select->SetSetOperationTree(std::move(tree));
  select->SetOrderBy(std::move(merged_ord));
  select->SetLimit(has_lim ? optional(o_lim) : nullopt);
  select->SetOffset(o_off);
  return true;
}
}  // namespace tinylamb
