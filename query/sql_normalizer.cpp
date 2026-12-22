/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/sql_normalizer.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/platform/process.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/constraint.hpp"
#include "type/value.hpp"

namespace tinylamb {
using namespace select_rewrite_detail;

namespace select_rewrite_detail {
namespace {
namespace rg = std::ranges;
namespace rd = relational_detail;
using std::make_shared, std::nullopt, std::optional, std::to_string,
    std::vector;
using TT = TypeTag;
using BO = BinaryOperation;
using UO = UnaryOperation;
using VT = ValueType;
using JT = JoinType;
using AT = AggregationType;
using CN = ColumnName;
using NE = NamedExpression;
using Expr = Expression;
using Stmt = SelectStatement;
using Src = SelectSource;
using Txn = TransactionContext;
using Str = std::string;
using SV = std::string_view;
using StrSet = std::unordered_set<Str>;
using ExprMap = std::unordered_map<Str, Expr>;
using ExprVec = vector<Expr>;
using StmtPtr = std::shared_ptr<Stmt>;
using CteMap = std::unordered_map<Str, StmtPtr>;
constexpr auto& IdEq = IdentifierEquals;
constexpr auto& OutName = ExplicitOrColumnOutputName;
constexpr auto& HasStar = SelectListHasStarOrModifiers;
constexpr auto& BinExp = BinaryExpressionExp;
Str Low(SV s) { return AsciiToLower(s); }
bool In(auto v, auto... xs) { return ((v == xs) || ...); }
bool Always(const Expr& /*unused*/) { return true; }
bool IsCol(const Expr& e) { return e && e->Type() == TT::kColumnValue; }
const auto& Col(const Expr& e) { return e->AsColumnValue().GetColumnName(); }
Expr ColExp(SV s, SV n) { return ColumnValueExp(CN(s, n)); }
void AddSrcNames(const Src& s, StrSet* out, bool lower) {
  auto put = [&](const Str& v) {
    if (!v.empty()) {
      out->insert(lower ? Low(v) : v);
    }
  };
  put(s.table);
  put(s.alias);
}
bool IsSetOp(const Stmt& s) {
  return !s.UnionAll().empty() || s.GetSetOperationTree() != nullptr;
}
bool IsInnerOrCross(JT jt) { return jt == JT::kCross || jt == JT::kInner; }
bool IsOuterJoin(JT jt) { return In(jt, JT::kLeft, JT::kRight, JT::kFull); }
bool IsPlainDerivedSlot(const Src& s) {
  return !s.unnest && !s.is_lateral && !s.sample && !s.vector_search &&
         s.using_columns.empty() && !s.from_nested_join;
}
bool IsSimpleBlock(const Stmt& s, bool allow_gb = false,
                   bool allow_having = false, bool allow_limit = false,
                   bool allow_set_op = false) {
  return s.WithQueries().empty() && (allow_gb || s.GroupBy().empty()) &&
         (allow_having || !s.Having()) && !s.Distinct() &&
         s.DistinctOn().empty() && !s.Qualify() &&
         (allow_limit || (!s.HasLimit() && s.Offset() == 0)) &&
         (allow_set_op || !IsSetOp(s)) && !rd::HasWindowFunctions(s);
}
Expr AndExpr(Expr a, Expr b) {
  if (!a) {
    return b;
  }
  if (!b) {
    return a;
  }
  return BinExp(std::move(a), BO::kAnd, std::move(b));
}
bool ContainsStar(const Expr& e) { return AnyExpressionNode(e, IsStarColumn); }
bool IsSafeScalarItem(const Expr& e) {
  return e && !rd::ContainsAggregate(e) && !ContainsQueryExpression(e) &&
         DerivedExpressionIsImmutable(e);
}
bool ExprVecEq(const ExprVec& a, const ExprVec& b) {
  return rg::equal(a, b, ExprAstEquals);
}
bool WinOrderEq(const vector<WindowOrderTerm>& a,
                const vector<WindowOrderTerm>& b) {
  return rg::equal(a, b, [](const auto& x, const auto& y) {
    return x.ascending == y.ascending && x.nulls_first == y.nulls_first &&
           ExprAstEquals(x.expression, y.expression);
  });
}
void ForEachClauseExpr(const Stmt& s, auto&& fn) {
  for (const Src& src : s.Sources()) {
    fn(src.join_condition);
    fn(src.unnest);
  }
  VisitStatementClauses(s, fn);
}
struct MappedClauses {
  vector<NE> sel;
  Expr where, having, qualify;
  ExprVec group, distinct_on;
  vector<Stmt::OrderByTerm> order;
  bool ok{false};
};
template <typename Fn>
MappedClauses MapClauses(const Stmt& s, Fn&& sub, bool with_qualify,
                         bool with_order) {
  auto ns = TryMapNamedExprVector(s.SelectList(), sub);
  auto nw = sub(s.WhereClause());
  auto nh = sub(s.Having());
  auto nq = with_qualify ? sub(s.Qualify()) : optional<Expr>(s.Qualify());
  auto ng = TryMapExprVector(s.GroupBy(), sub);
  auto nd = TryMapExprVector(s.DistinctOn(), sub);
  auto no = with_order ? TryMapOrderByVector(s.OrderBy(), sub)
                       : optional(s.OrderBy());
  if (!ns || !nw || !nh || !nq || !ng || !nd || !no) {
    return {};
  }
  return {std::move(*ns), std::move(*nw), std::move(*nh), std::move(*nq),
          std::move(*ng), std::move(*nd), std::move(*no), true};
}
void ApplyClauses(Stmt* s, MappedClauses m, bool with_qualify,
                  bool with_order) {
  s->SetWhereClause(std::move(m.where));
  s->SetSelectList(std::move(m.sel));
  s->SetGroupBy(std::move(m.group));
  s->SetHaving(std::move(m.having));
  if (with_qualify) {
    s->SetQualify(std::move(m.qualify));
  }
  if (!m.distinct_on.empty()) {
    s->SetDistinctOn(std::move(m.distinct_on));
  }
  if (with_order) {
    s->SetOrderBy(std::move(m.order));
  }
}
bool MatchColConst(const Expr& e, const CN** col, BO* op, const Value** val,
                   bool allow_neq = false) {
  if (!e || e->Type() != TT::kBinaryExp) {
    return false;
  }
  const auto& b = e->AsBinaryExpression();
  if (!b.Left() || !b.Right()) {
    return false;
  }
  BO bop = b.Op();
  const Expr *ce = nullptr, *ve = nullptr;
  if (IsCol(b.Left()) && b.Right()->Type() == TT::kConstantValue) {
    ce = &b.Left();
    ve = &b.Right();
    if (!FlipComparisonOp(bop, allow_neq)) {
      return false;
    }
  } else if (IsCol(b.Right()) && b.Left()->Type() == TT::kConstantValue) {
    auto flipped = FlipComparisonOp(bop, allow_neq);
    if (!flipped) {
      return false;
    }
    bop = *flipped;
    ce = &b.Right();
    ve = &b.Left();
  } else {
    return false;
  }
  *col = &Col(*ce);
  *op = bop;
  *val = &(*ve)->AsConstantValue().GetValue();
  return true;
}
vector<Str> OrderedCteNames(const Stmt& src) {
  vector<Str> names;
  names.reserve(src.WithQueries().size());
  for (const auto& n : src.WithQueryOrder()) {
    if (src.WithQueries().contains(n)) {
      names.push_back(n);
    }
  }
  vector<Str> rest;
  for (const auto& [n, _] : src.WithQueries()) {
    if (rg::find(names, n) == names.end()) {
      rest.push_back(n);
    }
  }
  rg::sort(rest);
  names.insert(names.end(), rest.begin(), rest.end());
  return names;
}
void CopyCte(Stmt* dst, const Stmt& src, const Str& name) {
  const auto it = src.WithQueries().find(name);
  if (it == src.WithQueries().end()) {
    return;
  }
  if (src.IsRecursiveWith(name)) {
    dst->AddRecursiveWithQuery(name, it->second);
  } else {
    dst->AddWithQuery(name, it->second);
  }
  if (const auto* d = src.RecursiveDepthOf(name)) {
    dst->SetRecursiveDepth(name, *d);
  }
}
void SyncSetOpHeadFields(Stmt* dst, const Stmt& head,
                         const vector<const Stmt*>* others = nullptr) {
  dst->SetSources(head.Sources());
  dst->SetWhereClause(head.WhereClause());
  dst->SetSelectList(head.SelectList());
  dst->SetGroupBy(head.GroupBy());
  dst->SetHaving(head.Having());
  dst->SetQualify(head.Qualify());
  dst->SetDistinct(head.Distinct());
  dst->SetForUpdate(false);
  if (dst->WithQueries() != head.WithQueries() ||
      dst->WithQueryOrder() != head.WithQueryOrder()) {
    dst->ClearWithQueries();
    for (const auto& n : OrderedCteNames(head)) {
      CopyCte(dst, head, n);
    }
  }
  if (others == nullptr) {
    return;
  }
  for (const Stmt* leaf : *others) {
    if (leaf == nullptr) {
      continue;
    }
    for (const auto& n : OrderedCteNames(*leaf)) {
      if (!dst->WithQueries().contains(n)) {
        CopyCte(dst, *leaf, n);
      }
    }
  }
}
template <typename LeafFn>
bool VisitSetOpLeavesAndSync(  // NOLINT(misc-no-recursion)
    Stmt* stmt, std::unordered_set<Stmt*>* visited, LeafFn&& leaf_fn) {
  if (!stmt || !visited->insert(stmt).second) {
    return false;
  }
  if (!IsSetOp(*stmt)) {
    return leaf_fn(stmt);
  }
  bool changed = false;
  if (const auto& tree = stmt->GetSetOperationTree()) {
    if (tree->first) {
      changed |= VisitSetOpLeavesAndSync(tree->first.get(), visited, leaf_fn);
    }
    vector<const Stmt*> others;
    others.reserve(tree->branches.size());
    for (const auto& br : tree->branches) {
      changed |= VisitSetOpLeavesAndSync(br.get(), visited, leaf_fn);
      others.push_back(br.get());
    }
    if (changed && !tree->grouped && tree->first && !IsSetOp(*tree->first)) {
      auto bindings = tree->first->WithQueries();
      bool separate = false;
      for (const Stmt* leaf : others) {
        if (!leaf) {
          continue;
        }
        for (const auto& [n, b] : leaf->WithQueries()) {
          auto [at, ins] = bindings.emplace(n, b);
          if (!ins && at->second != b) {
            separate = true;
          }
        }
      }
      if (separate) {
        auto scoped = make_shared<SetOperationTree>(*tree);
        scoped->grouped = true;
        stmt->SetSetOperationTree(std::move(scoped));
      } else {
        SyncSetOpHeadFields(stmt, *tree->first, &others);
      }
    }
  } else {
    Stmt head = *stmt;
    head.ClearUnionAll();
    head.SetOrderBy({});
    head.SetLimit(nullopt);
    head.SetOffset(0);
    if (leaf_fn(&head)) {
      SyncSetOpHeadFields(stmt, head);
      changed = true;
    }
  }
  for (const auto& br : stmt->UnionAll()) {
    changed |= VisitSetOpLeavesAndSync(br.get(), visited, leaf_fn);
  }
  return changed;
}
bool StmtOwnClausesHaveParam(const Stmt& s) {
  bool found = false;
  VisitStatementClauses(
      s, [&](const Expr& e) { found = found || ExprUsesPreparedValues(e); });
  return found;
}
void CountCteRefsImpl(  // NOLINT(misc-no-recursion)
    const Stmt& s, const StrSet& names, std::unordered_map<Str, size_t>* counts,
    bool is_root) {
  if (names.empty()) {
    return;
  }
  StrSet unshadowed;
  const StrSet* active = &names;
  const bool nested = !is_root && !s.WithQueries().empty();
  if (nested) {
    for (const auto& c : names) {
      if (!s.WithQueries().contains(c)) {
        unshadowed.insert(c);
      }
    }
    active = &unshadowed;
  }
  if (!active->empty()) {
    for (const Src& src : s.Sources()) {
      if (!src.table.empty() && active->contains(src.table)) {
        (*counts)[src.table]++;
      }
    }
    ForEachClauseExpr(s, [&](const Expr& e) {
      VisitExpressionQueryNodes(e, [&](const Stmt* q) {
        CountCteRefsImpl(*q, *active, counts, false);
      });
    });
    ForEachDirectChildStatement(s, false, [&](const Stmt& c) {
      CountCteRefsImpl(c, *active, counts, false);
    });
  }
  for (const auto& [entry, body] : s.WithQueries()) {
    if (!body) {
      continue;
    }
    if (nested && !s.IsRecursiveWith(entry) && names.contains(entry)) {
      auto bn = unshadowed;
      bn.insert(entry);
      CountCteRefsImpl(*body, bn, counts, false);
    } else if (!nested || !unshadowed.empty()) {
      CountCteRefsImpl(*body, *active, counts, false);
    }
  }
}
struct CteRefSite {
  Src* source = nullptr;
  bool in_map_body = false;
};
CteRefSite FindSingleCteRef(Stmt* root, const Str& name) {
  CteRefSite res;
  int matches = 0;
  auto visit = [&](auto& self, Stmt* cur, bool in_map, bool is_root) -> void {
    if (!cur) {
      return;
    }
    if (!is_root && cur->WithQueries().contains(name)) {
      if (!cur->IsRecursiveWith(name)) {
        self(self, cur->WithQueries().at(name).get(), true, false);
      }
      return;
    }
    for (auto& src : const_cast<vector<Src>&>(cur->Sources())) {
      if (src.table == name) {
        res = {.source = &src, .in_map_body = in_map};
        ++matches;
      }
      if (src.query) {
        self(self, src.query.get(), in_map, false);
      }
    }
    VisitStatementClauses(*cur, [&](const Expr& e) {
      VisitExpressionQueryNodes(e, [&](const Stmt* q) {
        self(self, const_cast<Stmt*>(q), in_map, false);
      });
    });
    ForEachDirectChildStatement(*cur, false, [&](const Stmt& ch) {
      if (rg::none_of(cur->Sources(),
                      [&](const Src& s) { return s.query.get() == &ch; })) {
        self(self, const_cast<Stmt*>(&ch), in_map, false);
      }
    });
    for (const auto& [_, body] : cur->WithQueries()) {
      self(self, body.get(), true, false);
    }
  };
  visit(visit, root, false, true);
  return matches == 1 ? res : CteRefSite{};
}
optional<vector<NE>> ExpandSingleTableStars(const vector<NE>& list,
                                            const Str& rel, const Str& table,
                                            const Schema& schema,
                                            bool qualify_bare) {
  vector<NE> out;
  for (const auto& item : list) {
    if (!IsStarColumn(item.expression)) {
      out.push_back(item);
      continue;
    }
    const auto& star = Col(item.expression);
    if (!star.schema.empty() && !IdEq(star.schema, rel) &&
        !IdEq(star.schema, table)) {
      return nullopt;
    }
    if (item.star_modifiers) {
      StrSet rx, rr;
      ExpandStarWithModifiers(item, rel, schema, &out, &rx, &rr);
      if (rx.size() != item.star_modifiers->except_columns.size() ||
          rr.size() != item.star_modifiers->replace_items.size()) {
        return nullopt;
      }
      continue;
    }
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      const auto& col = schema.GetColumn(i).Name().name;
      out.emplace_back(col, ColExp(qualify_bare ? rel : Str{}, col));
    }
  }
  return out;
}
struct GroupingRelation {
  Str name;
  const Schema* schema{nullptr};
};
bool ResolveGroupingColumn(const vector<GroupingRelation>& rels, const CN& col,
                           GroupingRelation* out, CN* resolved = nullptr,
                           const Column** col_def = nullptr) {
  if (col.name.empty() || col.name == "*") {
    return false;
  }
  const GroupingRelation* found = nullptr;
  int found_off = -1;
  for (const auto& r : rels) {
    if (!col.schema.empty() && !IdEq(r.name, col.schema)) {
      continue;
    }
    const int off = r.schema->Offset(CN("", col.name));
    if (off < 0) {
      continue;
    }
    if (!col.schema.empty()) {
      found = &r;
      found_off = off;
      break;
    }
    if (found != nullptr) {
      return false;
    }
    found = &r;
    found_off = off;
  }
  if (found == nullptr) {
    return false;
  }
  if (out != nullptr) {
    *out = *found;
  }
  const Column& cd = found->schema->GetColumn(static_cast<size_t>(found_off));
  if (resolved != nullptr) {
    *resolved = CN(found->name, cd.Name().name);
  }
  if (col_def != nullptr) {
    *col_def = &cd;
  }
  return true;
}
bool CollectPlainBaseRelations(const Stmt& s, Txn& ctx, bool inner_only,
                               bool reject_dups,
                               vector<std::shared_ptr<Table>>* holders,
                               vector<GroupingRelation>* rels) {
  StrSet seen;
  for (const auto& src : s.Sources()) {
    if (!IsPlainTableSource(src, inner_only, true, true)) {
      return false;
    }
    auto tbl = ctx.GetTable(src.table);
    if (!tbl.HasValue()) {
      return false;
    }
    Str rn = SourceEffectiveName(src);
    if (reject_dups && !seen.insert(Low(rn)).second) {
      return false;
    }
    holders->push_back(tbl.MoveValue());
    rels->push_back({std::move(rn), &holders->back()->GetSchema()});
  }
  return !rels->empty();
}
ExprMap CollectSelectAliases(const Stmt& s) {
  ExprMap aliases;
  for (const auto& item : s.SelectList()) {
    if (!item.name.empty() && item.expression) {
      aliases.emplace(item.name, item.expression);
    }
  }
  return aliases;
}
bool ExtractGroupKeyNames(const ExprVec& keys, bool require_all_cols,
                          StrSet* out) {
  for (const auto& k : keys) {
    if (!k || (!require_all_cols && ContainsQueryExpression(k))) {
      return false;
    }
    if (IsCol(k)) {
      out->insert(Low(Col(k).name));
    } else if (require_all_cols) {
      return false;
    }
  }
  return true;
}
bool RefsQualifier(const Expr& e, SV alias) {
  return AnyExpressionNode(e, [&](const Expr& n) {
    return IsCol(n) && !Col(n).schema.empty() && IdEq(Col(n).schema, alias);
  });
}
bool FlattenOneDerivedSource(Stmt* outer, size_t index, Txn& ctx);
}  // namespace

bool ContainsQueryExpression(const Expr& e) {
  return AnyExpressionNode(
      e, [](const Expr& n) { return n->Type() == TT::kQueryExp; });
}
bool SelectListHasStarOrModifiers(const Stmt& stmt) {
  return rg::any_of(stmt.SelectList(), [](const NE& i) {
    if (i.star_modifiers || !i.expression || IsStarColumn(i.expression)) {
      return true;
    }
    if (i.expression->Type() == TT::kFunctionCallExp) {
      const auto& fn = i.expression->AsFunctionCallExpression().FuncName();
      return fn == "__value_table_value" || fn == "__proto_new";
    }
    return false;
  });
}
bool ExprAstEquals(const Expr& a, const Expr& b) {  // NOLINT(misc-no-recursion)
  if (a == b) {
    return true;
  }
  if (!a || !b || a->Type() != b->Type()) {
    return false;
  }
  switch (a->Type()) {
    case TT::kColumnValue:
      return IdEq(Col(a).schema, Col(b).schema) &&
             IdEq(Col(a).name, Col(b).name);
    case TT::kConstantValue: {
      if (!IsNonParamConstant(a) || !IsNonParamConstant(b)) {
        return false;
      }
      const auto &ca = a->AsConstantValue(), &cb = b->AsConstantValue();
      const Value &va = ca.GetValue(), &vb = cb.GetValue();
      if (va.type != vb.type) {
        return false;
      }
      if (va.IsNull() || vb.IsNull()) {
        return va.IsNull() && vb.IsNull();
      }
      return va.IsUnsigned() == vb.IsUnsigned() &&
             va.Collation() == vb.Collation() && va == vb;
    }
    case TT::kBinaryExp: {
      const auto &x = a->AsBinaryExpression(), &y = b->AsBinaryExpression();
      return x.Op() == y.Op() && ExprAstEquals(x.Left(), y.Left()) &&
             ExprAstEquals(x.Right(), y.Right());
    }
    case TT::kUnaryExp: {
      const auto &x = a->AsUnaryExpression(), &y = b->AsUnaryExpression();
      return x.Op() == y.Op() && ExprAstEquals(x.Child(), y.Child());
    }
    case TT::kCastExp: {
      const auto &x = a->AsCastExpression(), &y = b->AsCastExpression();
      return x.TargetValueType() == y.TargetValueType() &&
             x.ReturnNullOnError() == y.ReturnNullOnError() &&
             IdEq(x.TargetTypeName(), y.TargetTypeName()) &&
             ExprAstEquals(x.Child(), y.Child());
    }
    case TT::kFunctionCallExp: {
      const auto &x = a->AsFunctionCallExpression(),
                 &y = b->AsFunctionCallExpression();
      return x.FuncId() == y.FuncId() && IdEq(x.FuncName(), y.FuncName()) &&
             ExprVecEq(x.Args(), y.Args());
    }
    case TT::kInExp: {
      const auto &x = a->AsInExpression(), &y = b->AsInExpression();
      return ExprAstEquals(x.child_, y.child_) && ExprVecEq(x.List(), y.List());
    }
    case TT::kCaseExp: {
      const auto &x = a->AsCaseExpression(), &y = b->AsCaseExpression();
      return x.IsFromIf() == y.IsFromIf() &&
             ExprAstEquals(x.else_clause_, y.else_clause_) &&
             rg::equal(x.when_clauses_, y.when_clauses_,
                       [](const auto& l, const auto& r) {
                         return ExprAstEquals(l.first, r.first) &&
                                ExprAstEquals(l.second, r.second);
                       });
    }
    case TT::kArrayExp: {
      const auto &x = a->AsArrayExpression(), &y = b->AsArrayExpression();
      return IdEq(x.ElementSqlType(), y.ElementSqlType()) &&
             ExprVecEq(x.Elements(), y.Elements());
    }
    case TT::kIntervalExp: {
      const auto &x = a->AsIntervalExpression(), &y = b->AsIntervalExpression();
      return x.Amount() == y.Amount() && x.RawAmount() == y.RawAmount() &&
             IdEq(x.Unit(), y.Unit());
    }
    case TT::kLambdaExp: {
      const auto &x = a->AsLambdaExpression(), &y = b->AsLambdaExpression();
      return x.Parameters() == y.Parameters() &&
             ExprAstEquals(x.Body(), y.Body());
    }
    case TT::kAggregateExp: {
      const auto &x = a->AsAggregateExpression(),
                 &y = b->AsAggregateExpression();
      return x.GetType() == y.GetType() && x.Distinct() == y.Distinct() &&
             x.GetNullHandling() == y.GetNullHandling() &&
             x.Having() == y.Having() && x.InnerLimit() == y.InnerLimit() &&
             x.ArrayElementSqlType() == y.ArrayElementSqlType() &&
             x.GetPartialMode() == y.GetPartialMode() &&
             ExprAstEquals(x.Child(), y.Child()) &&
             ExprAstEquals(x.SecondaryArg(), y.SecondaryArg()) &&
             ExprAstEquals(x.WhereFilter(), y.WhereFilter()) &&
             ExprAstEquals(x.HavingCondition(), y.HavingCondition()) &&
             ExprVecEq(x.TrailingArgs(), y.TrailingArgs()) &&
             ExprVecEq(x.InnerGroupBy(), y.InnerGroupBy()) &&
             WinOrderEq(x.InnerOrderBy(), y.InnerOrderBy());
    }
    case TT::kWindowFunctionExp: {
      const auto &x = a->AsWindowFunctionCallExpression(),
                 &y = b->AsWindowFunctionCallExpression();
      return IdEq(x.function, y.function) && x.distinct == y.distinct &&
             x.has_frame == y.has_frame && x.frame_unit == y.frame_unit &&
             x.frame_start.type == y.frame_start.type &&
             x.frame_end.type == y.frame_end.type &&
             x.exclusion == y.exclusion && x.respect_nulls == y.respect_nulls &&
             x.ignore_nulls == y.ignore_nulls &&
             x.inner_limit == y.inner_limit &&
             ExprAstEquals(x.frame_start.offset, y.frame_start.offset) &&
             ExprAstEquals(x.frame_end.offset, y.frame_end.offset) &&
             ExprAstEquals(x.where_filter, y.where_filter) &&
             ExprVecEq(x.args, y.args) &&
             ExprVecEq(x.partition_by, y.partition_by) &&
             WinOrderEq(x.inner_order_by, y.inner_order_by) &&
             WinOrderEq(x.order_by, y.order_by);
    }
    default:
      return false;
  }
}
bool ExprUsesPreparedValues(const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return false;
  }
  if (const auto* s = dynamic_cast<const ParameterSlot*>(e.get());
      (s != nullptr) && s->UsesPreparedValues()) {
    return true;
  }
  if (e->Type() == TT::kQueryExp) {
    const auto& q = e->AsQueryExpression();
    return ExprUsesPreparedValues(q.Test()) ||
           (q.Query() && StmtOwnClausesHaveParam(*q.Query()));
  }
  return rg::any_of(ExpressionChildren(e), ExprUsesPreparedValues);
}
bool StmtUsesPreparedValues(const Stmt& s) {  // NOLINT(misc-no-recursion)
  if (StmtOwnClausesHaveParam(s) || rg::any_of(s.Sources(), [](const Src& src) {
        return ExprUsesPreparedValues(src.join_condition) ||
               ExprUsesPreparedValues(src.unnest);
      })) {
    return true;
  }
  bool found = false;
  ForEachDirectChildStatement(s, true, [&](const Stmt& c) {
    found = found || StmtUsesPreparedValues(c);
  });
  return found;
}
Str ExplicitOrColumnOutputName(const NE& item) {
  if (!item.name.empty()) {
    return item.name;
  }
  if (IsCol(item.expression) && !Col(item.expression).name.empty() &&
      Col(item.expression).name != "*") {
    return Col(item.expression).name;
  }
  return {};
}
Str InferSelectItemOutputName(const NE& item, size_t index) {
  Str n = OutName(item);
  return n.empty() ? "$col_" + to_string(index) : n;
}
void CountCteReferencesInStatement(const Stmt& s, const StrSet& names,
                                   std::unordered_map<Str, size_t>* counts) {
  CountCteRefsImpl(s, names, counts, true);
}
bool StatementQualifiesName(const Stmt& root, const Str& name) {
  bool found = false;
  auto scan = [&](const Expr& e) {
    if (!found && e) {
      found = AnyExpressionNode(e, [&](const Expr& n) {
        return rg::any_of(n->TouchedColumns(), [&](const CN& c) {
          return !c.schema.empty() && c.schema == name;
        });
      });
    }
  };
  auto visit = [&](auto& self, const Stmt& cur) -> void {
    if (found) {
      return;
    }
    ForEachClauseExpr(cur, scan);
    if (!found) {
      ForEachDirectChildStatement(cur, true,
                                  [&](const Stmt& ch) { self(self, ch); });
    }
  };
  visit(visit, root);
  return found;
}
bool DerivedExpressionIsImmutable(const Expr& expr) {
  return !AnyExpressionNode(expr, [](const Expr& e) {
    return In(e->Type(), TT::kQueryExp, TT::kAggregateExp,
              TT::kWindowFunctionExp) ||
           (e->Type() == TT::kFunctionCallExp &&
            GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) !=
                Volatility::kImmutable);
  });
}
Expr SubstituteSelectAliases(const Expr& expr, const ExprMap& aliases,
                             bool stop_at_complex) {
  return MapExpression(
      expr,
      [&](const Expr& e) {
        return !stop_at_complex || !In(e->Type(), TT::kAggregateExp,
                                       TT::kWindowFunctionExp, TT::kQueryExp);
      },
      [&](const Expr& e) -> Expr {
        if (IsCol(e) && Col(e).schema.empty()) {
          if (auto it = aliases.find(Col(e).name); it != aliases.end()) {
            return it->second;
          }
        }
        return e;
      });
}
bool FlattenGroupedDerivedJoinCore(Stmt* outer) {
  const auto& d = outer->Sources()[0];
  const auto& inner = d.query;
  if (!inner || d.alias.empty() || !IsPlainDerivedSlot(d) ||
      d.join_type != JT::kCross || !IsSimpleBlock(*inner) ||
      inner->SelectList().empty() || inner->Sources().empty() ||
      !rg::all_of(inner->Sources(),
                  [](const Src& s) { return IsPlainTableSource(s, true); })) {
    return false;
  }
  ExprMap outputs;
  for (const auto& item : inner->SelectList()) {
    if (item.name.empty() || IsStarColumn(item.expression) ||
        !IsSafeScalarItem(item.expression) ||
        !outputs.try_emplace(Low(item.name), item.expression).second) {
      return false;
    }
  }
  if (inner->WhereClause() &&
      (ContainsQueryExpression(inner->WhereClause()) ||
       !DerivedExpressionIsImmutable(inner->WhereClause()))) {
    return false;
  }
  auto sub = [&](const Expr& expr) -> optional<Expr> {
    return TryMapExpression(
        expr, Always, [&](const Expr& e, bool* stop) -> optional<Expr> {
          if (e->Type() == TT::kQueryExp) {
            return nullopt;
          }
          if (e->Type() == TT::kAggregateExp) {
            const auto& a = e->AsAggregateExpression();
            if (a.GetType() == AT::kCount && !a.Distinct() &&
                !a.NeedsGroupContext() && !a.HasWhereFilter() &&
                a.InnerGroupBy().empty() && a.InnerOrderBy().empty() &&
                IsStarColumn(a.Child()) && Col(a.Child()).schema.empty()) {
              *stop = true;
              return e;
            }
          }
          if (!IsCol(e)) {
            return e;
          }
          const auto& c = Col(e);
          if (c.name == "*" ||
              (!c.schema.empty() && !IdEq(c.schema, d.alias))) {
            return nullopt;
          }
          auto it = outputs.find(Low(c.name));
          return it == outputs.end() ? nullopt : optional<Expr>(it->second);
        });
  };
  auto is_shadow_alias = [&](const Str& name) {
    return rg::any_of(outer->SelectList(), [&](const auto& item) {
      if (item.name.empty() || !IdEq(item.name, name)) {
        return false;
      }
      if (IsCol(item.expression)) {
        const auto& c = Col(item.expression);
        if (IdEq(c.name, name) &&
            (c.schema.empty() || IdEq(c.schema, d.alias))) {
          return false;
        }
      }
      return true;
    });
  };
  auto m = MapClauses(*outer, sub, true, false);
  if (!m.ok) {
    return false;
  }
  auto no = outer->OrderBy();
  for (auto& term : no) {
    if (!term.ordinal_resolved && IsCol(term.expression)) {
      const auto& c = Col(term.expression);
      if (c.schema.empty() && is_shadow_alias(c.name)) {
        continue;
      }
    }
    if (!term.ordinal_resolved && term.expression &&
        rg::any_of(term.expression->TouchedColumns(), [&](const CN& c) {
          return c.schema.empty() && is_shadow_alias(c.name);
        })) {
      return false;
    }
    auto mapped = sub(term.expression);
    if (!mapped) {
      return false;
    }
    term.expression = std::move(*mapped);
  }
  m.where = AndExpr(std::move(m.where), inner->WhereClause());
  outer->SetSources(inner->Sources());
  ApplyClauses(outer, std::move(m), true, false);
  outer->SetOrderBy(std::move(no));
  return true;
}

namespace {
bool FlattenOneDerivedSource(Stmt* outer, size_t index, Txn& ctx) {
  auto sources = outer->Sources();
  if (index >= sources.size()) {
    return false;
  }
  const auto& d = sources[index];
  const auto& inner = d.query;
  if (!inner || d.alias.empty() || !IsPlainDerivedSlot(d) ||
      d.join_type == JT::kFull || !outer->GroupBy().empty() ||
      outer->Having() || rd::HasWindowFunctions(*outer) ||
      rg::any_of(outer->SelectList(),
                 [](const NE& i) {
                   return rd::ContainsAggregate(i.expression) ||
                          ContainsStar(i.expression);
                 }) ||
      rg::any_of(sources, [](const Src& s) { return s.is_lateral; })) {
    return false;
  }
  const bool two = sources.size() == 2;
  if (!two && rg::any_of(sources, [](const Src& s) {
        return IsOuterJoin(s.join_type);
      })) {
    return false;
  }
  bool where_to_on = false;
  if (index > 0) {
    if (d.join_type == JT::kLeft) {
      where_to_on = true;
    } else if (d.join_type != JT::kRight && !IsInnerOrCross(d.join_type)) {
      return false;
    }
  } else if (sources.size() > 1) {
    const JT next = sources[1].join_type;
    if (next == JT::kRight) {
      where_to_on = true;
    } else if (!IsInnerOrCross(next) && next != JT::kLeft) {
      return false;
    }
  }
  if (inner->Sources().size() != 1 || !IsSimpleBlock(*inner) ||
      inner->SelectList().empty() ||
      ContainsQueryExpression(inner->WhereClause()) ||
      rg::any_of(inner->SelectList(), [](const NE& i) {
        return ContainsQueryExpression(i.expression);
      })) {
    return false;
  }
  const auto& base = inner->Sources()[0];
  if (!IsPlainTableSource(base, false, false) ||
      outer->IsRecursiveWith(base.table)) {
    return false;
  }
  auto base_tbl = ctx.GetTable(base.table);
  if (!base_tbl.HasValue()) {
    return false;
  }
  const Schema& base_schema = base_tbl.Value()->GetSchema();
  const Str inner_alias = SourceEffectiveName(base);
  const Str dalias = d.alias;
  auto inner_items = ExpandSingleTableStars(inner->SelectList(), inner_alias,
                                            base.table, base_schema, false);
  if (!inner_items) {
    return false;
  }
  auto rebind_inner = [&](const Expr& expr) {
    return TryMapExpression(
        expr, Always, [&](const Expr& e, bool*) -> optional<Expr> {
          if (!IsCol(e)) {
            return e;
          }
          const auto& c = Col(e);
          if (c.name == "*") {
            return nullopt;
          }
          if (!c.schema.empty()) {
            if (!IdEq(c.schema, inner_alias) && !IdEq(c.schema, base.table)) {
              return nullopt;
            }
          } else if (base_schema.Offset(CN("", c.name)) < 0) {
            return nullopt;
          }
          return ColExp(dalias, c.name);
        });
  };
  StrSet hidden;
  for (size_t i = 0; i < base_schema.ColumnCount(); ++i) {
    hidden.insert(Low(base_schema.GetColumn(i).Name().name));
  }
  auto is_null_preserving = [](auto& self, const Expr& e) -> bool {
    if (!e) {
      return false;
    }
    if (IsCol(e)) {
      return true;
    }
    if (e->Type() == TT::kCastExp) {
      return self(self, e->AsCastExpression().Child());
    }
    if (e->Type() == TT::kUnaryExp) {
      const auto& u = e->AsUnaryExpression();
      return (u.Op() == UO::kMinus || u.Op() == UO::kNot) &&
             self(self, u.Child());
    }
    return false;
  };
  ExprMap outputs;
  for (const auto& item : *inner_items) {
    if (item.name.empty() || !IsSafeScalarItem(item.expression)) {
      return false;
    }
    if (where_to_on &&
        !is_null_preserving(is_null_preserving, item.expression)) {
      return false;
    }
    auto rb = rebind_inner(item.expression);
    const Str low = Low(item.name);
    if (!rb || !outputs.try_emplace(low, std::move(*rb)).second) {
      return false;
    }
    hidden.erase(low);
  }
  auto rb_where = rebind_inner(inner->WhereClause());
  if (!rb_where) {
    return false;
  }
  StrSet sibling_cols;
  for (size_t i = 0; i < sources.size(); ++i) {
    if (i == index) {
      continue;
    }
    const auto& sib = sources[i];
    if (sib.query) {
      for (const auto& it : sib.query->SelectList()) {
        if (!it.name.empty()) {
          sibling_cols.insert(Low(it.name));
        }
      }
    } else if (!sib.table.empty()) {
      if (auto st = ctx.GetTable(sib.table); st.HasValue()) {
        const auto& sc = st.Value()->GetSchema();
        for (size_t c = 0; c < sc.ColumnCount(); ++c) {
          sibling_cols.insert(Low(sc.GetColumn(c).Name().name));
        }
      }
    }
  }
  auto has_hazard = [&](const Expr& e, bool is_qualify) {
    return AnyExpressionNode(e, [&](const Expr& n) {
      if (n->Type() == TT::kQueryExp) {
        return true;
      }
      if (!IsCol(n)) {
        return false;
      }
      const auto& c = Col(n);
      if (c.schema.empty()) {
        if (c.name == "*") {
          return false;
        }
        const Str low = Low(c.name);
        return hidden.contains(low) || (is_qualify && outputs.contains(low));
      }
      if (IdEq(c.schema, dalias)) {
        return is_qualify;
      }
      return !is_qualify && outputs.contains(Low(c.schema));
    });
  };
  bool bad = has_hazard(outer->Qualify(), true);
  ForEachClauseExpr(*outer, [&](const Expr& e) {
    if (!bad && e != outer->Qualify()) {
      bad = has_hazard(e, false);
    }
  });
  if (bad) {
    return false;
  }
  auto sub = [&](const Expr& expr) {
    return TryMapExpression(
        expr, Always, [&](const Expr& e, bool*) -> optional<Expr> {
          if (e->Type() == TT::kQueryExp) {
            return nullopt;
          }
          if (!IsCol(e) || Col(e).name == "*") {
            return e;
          }
          const auto& c = Col(e);
          const Str low = Low(c.name);
          if (!c.schema.empty()) {
            if (!IdEq(c.schema, dalias)) {
              return e;
            }
            auto it = outputs.find(low);
            return it == outputs.end() ? nullopt : optional<Expr>(it->second);
          }
          auto it = outputs.find(low);
          if (it == outputs.end()) {
            return e;
          }
          return sibling_cols.contains(low) ? nullopt
                                            : optional<Expr>(it->second);
        });
  };
  auto is_shadow_alias = [&](const Str& name) {
    return rg::any_of(outer->SelectList(), [&](const auto& item) {
      if (item.name.empty() || !IdEq(item.name, name)) {
        return false;
      }
      if (IsCol(item.expression)) {
        const auto& c = Col(item.expression);
        if (IdEq(c.name, name) &&
            (c.schema.empty() || IdEq(c.schema, dalias))) {
          return false;
        }
      }
      return true;
    });
  };
  auto m = MapClauses(*outer, sub, false, false);
  if (!m.ok) {
    return false;
  }
  auto no = outer->OrderBy();
  for (auto& term : no) {
    if (!term.ordinal_resolved && IsCol(term.expression)) {
      const auto& c = Col(term.expression);
      if (c.schema.empty() && is_shadow_alias(c.name)) {
        continue;
      }
    }
    if (!term.ordinal_resolved && term.expression &&
        rg::any_of(term.expression->TouchedColumns(), [&](const CN& c) {
          return c.schema.empty() && is_shadow_alias(c.name);
        })) {
      return false;
    }
    auto mapped = sub(term.expression);
    if (!mapped) {
      return false;
    }
    term.expression = std::move(*mapped);
  }
  for (auto& s : sources) {
    for (Expr* slot : {&s.join_condition, &s.unnest}) {
      if (*slot) {
        auto mapped = sub(*slot);
        if (!mapped) {
          return false;
        }
        *slot = std::move(*mapped);
      }
    }
  }
  const size_t on_idx =
      index > 0 ? index : (sources.size() > 1 ? size_t{1} : index);
  if (where_to_on) {
    sources[on_idx].join_condition =
        AndExpr(sources[on_idx].join_condition, *rb_where);
  } else {
    m.where = AndExpr(std::move(m.where), *rb_where);
  }
  sources[index].table = base.table;
  sources[index].query = nullptr;
  outer->SetSources(std::move(sources));
  ApplyClauses(outer, std::move(m), false, false);
  outer->SetOrderBy(std::move(no));
  return true;
}
}  // namespace
}  // namespace select_rewrite_detail

void ExpandStarWithModifiers(const NE& item, const Str& relation,
                             const Schema& schema, vector<NE>* out,
                             StrSet* resolved_except,
                             StrSet* resolved_replace) {
  const auto& mods = *item.star_modifiers;
  StrSet base_cols;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    base_cols.insert(Low(schema.GetColumn(i).Name().name));
  }
  const Str low_rel = Low(relation);
  StrSet except;
  for (const auto& entry : mods.except_columns) {
    const Str low = Low(entry);
    const size_t dot = low.find('.');
    if (dot != Str::npos && low.substr(0, dot) != low_rel) {
      continue;
    }
    const Str nm = dot == Str::npos ? low : low.substr(dot + 1);
    if (base_cols.contains(nm)) {
      except.insert(nm);
      resolved_except->insert(low);
    }
  }
  std::unordered_map<Str, const Expr*> replace;
  for (const auto& r : mods.replace_items) {
    const Str low = Low(r.column);
    if (base_cols.contains(low)) {
      replace.emplace(low, &r.expression);
      resolved_replace->insert(low);
    }
  }
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const Str& cn = schema.GetColumn(i).Name().name;
    const Str low = Low(cn);
    if (except.contains(low)) {
      continue;
    }
    if (auto it = replace.find(low); it != replace.end()) {
      out->emplace_back(
          cn, MapExpression(*it->second, Always, [&](const Expr& e) -> Expr {
            if (IsCol(e)) {
              const auto& c = Col(e);
              if (c.name != "*" && c.schema.empty() &&
                  base_cols.contains(Low(c.name))) {
                return ColExp(relation, c.name);
              }
            }
            return e;
          }));
    } else {
      out->emplace_back(CN(relation, cn));
    }
  }
}

bool InlineSingleUseCtes(Stmt* outer) {
  if ((outer == nullptr) || outer->WithQueries().empty()) {
    return false;
  }
  bool changed = false;
  const size_t max_passes = outer->WithQueries().size();
  for (size_t pass = 0; pass < max_passes; ++pass) {
    StrSet names;
    for (const auto& [n, _] : outer->WithQueries()) {
      if (!outer->IsRecursiveWith(n)) {
        names.insert(n);
      }
    }
    if (names.empty()) {
      break;
    }
    std::unordered_map<Str, size_t> counts;
    CountCteReferencesInStatement(*outer, names, &counts);
    bool inlined = false;
    for (const auto& name : names) {
      const auto it = outer->WithQueries().find(name);
      if (it == outer->WithQueries().end() || !it->second ||
          !it->second->WithQueries().empty() || counts[name] != 1) {
        continue;
      }
      std::unordered_map<Str, size_t> self_counts;
      CountCteReferencesInStatement(*it->second, {name}, &self_counts);
      if (self_counts[name] != 0) {
        continue;
      }
      auto site = FindSingleCteRef(outer, name);
      if ((site.source == nullptr) || site.source->query) {
        continue;
      }
      Str alias = site.source->alias.empty() ? name : site.source->alias;
      if (alias != name && StatementQualifiesName(*outer, name)) {
        continue;
      }
      if (site.in_map_body) {
        if (site.source->sample || site.source->is_lateral) {
          continue;
        }
        auto plain_proj = [&](auto& self, const Stmt& p, size_t depth) -> bool {
          if (depth > 16 || p.Sources().size() != 1 || p.IsGroupAll() ||
              p.WhereClause() || !p.OrderBy().empty() ||
              !IsSimpleBlock(p, false, false, false, true) ||
              (p.GetSetOperationTree() && p.GetSetOperationTree()->grouped)) {
            return false;
          }
          const auto& in = p.Sources().front();
          if (!IsPlainDerivedSlot(in) || in.join_condition ||
              (!in.table.empty() && outer->WithQueries().contains(in.table))) {
            return false;
          }
          const Str owner = SourceEffectiveName(in);
          if (!rg::all_of(p.SelectList(), [&](const auto& item) {
                return IsCol(item.expression) &&
                       Col(item.expression).name != "*" &&
                       (Col(item.expression).schema.empty() ||
                        Col(item.expression).schema == owner);
              })) {
            return false;
          }
          if (in.query && !self(self, *in.query, depth + 1)) {
            return false;
          }
          for (size_t b = 0; b < p.UnionAll().size(); ++b) {
            const auto m = p.MatchFor(b);
            if ((b < p.SetOperationKinds().size() &&
                 p.SetOperationKinds()[b] != SetOperationKind::kUnionAll) ||
                m.by_name || m.corresponding || !m.columns.empty() ||
                !self(self, *p.UnionAll()[b], depth + 1)) {
              return false;
            }
          }
          return true;
        };
        if (!plain_proj(plain_proj, *it->second, 0)) {
          continue;
        }
        Str cname;
        StmtPtr repl;
        for (const auto& [entry, cons] : outer->WithQueries()) {
          if (outer->IsRecursiveWith(entry) || !cons->WithQueries().empty()) {
            continue;
          }
          for (size_t i = 0; i < cons->Sources().size(); ++i) {
            if (&cons->Sources()[i] != site.source) {
              continue;
            }
            repl = make_shared<Stmt>(*cons);
            auto srcs = cons->Sources();
            srcs[i].query = it->second;
            srcs[i].alias = alias;
            srcs[i].table.clear();
            repl->SetSources(std::move(srcs));
            cname = entry;
            break;
          }
        }
        if (!repl) {
          continue;
        }
        outer->RemoveWithQuery(cname);
        outer->AddWithQuery(cname, std::move(repl));
      } else {
        const auto& body = *it->second;
        if (body.Sources().size() != 1 || !IsSimpleBlock(body) ||
            !IsPlainTableSource(body.Sources().front(), false, false, true) ||
            rg::any_of(body.SelectList(), [](const auto& item) {
              return rd::ContainsAggregate(item.expression) ||
                     ContainsQueryExpression(item.expression);
            })) {
          continue;
        }
        site.source->query = it->second;
        site.source->table.clear();
        site.source->alias = std::move(alias);
        bool local = true;
        if (body.WhereClause()) {
          StrSet loc;
          for (const auto& s : body.Sources()) {
            AddSrcNames(s, &loc, false);
          }
          local = rg::all_of(
              body.WhereClause()->TouchedColumns(), [&](const CN& c) {
                return c.schema.empty() || loc.contains(c.schema);
              });
        }
        site.source->is_lateral = !local;
      }
      outer->RemoveWithQuery(name);
      changed = inlined = true;
      break;
    }
    if (!inlined) {
      break;
    }
  }
  return changed;
}

bool InlineSingleUseGroupedCtes(Stmt* outer, Txn& context) {
  if ((outer == nullptr) || outer->WithQueries().empty()) {
    return false;
  }
  StrSet names;
  for (const auto& [n, _] : outer->WithQueries()) {
    names.insert(n);
  }
  std::unordered_map<Str, size_t> counts;
  CountCteReferencesInStatement(*outer, names, &counts);
  vector<Str> inlined;
  auto rw = [&](auto& self, Stmt& cons, size_t depth) -> bool {
    if (depth > 16) {
      return false;
    }
    auto srcs = cons.Sources();
    bool ch = false;
    for (auto& src : srcs) {
      if (src.query && src.query->WithQueries().empty() && !src.is_lateral &&
          !src.sample && !src.from_nested_join) {
        auto nested = make_shared<Stmt>(*src.query);
        if (self(self, *nested, depth + 1)) {
          src.query = std::move(nested);
          ch = true;
        }
        continue;
      }
      auto it = outer->WithQueries().find(src.table);
      if (it == outer->WithQueries().end() || counts[src.table] != 1 ||
          outer->IsRecursiveWith(src.table) || src.query ||
          !IsPlainDerivedSlot(src)) {
        continue;
      }
      const auto& body = *it->second;
      bool has_sq = false;
      VisitStatementClauses(body, [&](const Expr& e) {
        has_sq = has_sq || ContainsQueryExpression(e);
      });
      if (body.GroupBy().empty() || body.IsGroupAll() || body.Having() ||
          body.HasLimit() || body.Offset() != 0 || body.Distinct() ||
          body.HasDistinctOn() || body.Qualify() ||
          !body.WithQueries().empty() || IsSetOp(body) || has_sq ||
          rd::StatementContainsVolatileFunction(body) ||
          rg::any_of(body.Sources(), [&](const auto& in) {
            return in.query || !IsPlainDerivedSlot(in) ||
                   names.contains(in.table) ||
                   ContainsQueryExpression(in.join_condition);
          })) {
        continue;
      }
      const Str name = src.table;
      if (!src.alias.empty() && src.alias != name &&
          StatementQualifiesName(*outer, name)) {
        continue;
      }
      auto restricted =
          depth == 0 && !rd::HasWindowFunctions(body)
              ? rd::PushSingleUseCtePredicates(context, *outer, name)
              : nullptr;
      src.query = restricted ? std::move(restricted) : make_shared<Stmt>(body);
      if (src.alias.empty()) {
        src.alias = name;
      }
      src.table.clear();
      inlined.push_back(name);
      ch = true;
    }
    if (ch) {
      cons.SetSources(std::move(srcs));
    }
    return ch;
  };
  if (!rw(rw, *outer, 0)) {
    return false;
  }
  for (const auto& n : inlined) {
    outer->RemoveWithQuery(n);
  }
  return true;
}

namespace {
size_t CountNestedCteRefs(  // NOLINT(misc-no-recursion)
    const Stmt& s, const Str& name, bool own, bool with) {
  size_t cnt = 0;
  for (const auto& src : s.Sources()) {
    if (own && !src.query && !src.unnest && src.table == name) {
      ++cnt;
    }
  }
  ForEachClauseExpr(s, [&](const Expr& e) {
    VisitExpressionQueryNodes(e, [&](const Stmt* q) {
      cnt += CountNestedCteRefs(*q, name, true, true);
    });
  });
  ForEachDirectChildStatement(s, false, [&](const Stmt& ch) {
    cnt += CountNestedCteRefs(ch, name, true, true);
  });
  if (with) {
    for (const auto& [cn, cb] : s.WithQueries()) {
      if (cb && !(cn == name && s.IsRecursiveWith(cn))) {
        cnt += CountNestedCteRefs(*cb, name, true, true);
      }
    }
  }
  return cnt;
}
// Folds closed constant subexpressions (e.g. `2001 + 1`) with the canonical
// expression rewriter's AST-evaluating fold rules. Subtrees that read a
// ParameterSlot, overflow, or otherwise fail to evaluate stay unfolded.
Expr FoldClosedConstants(const Expr& e) {
  static const ExpressionRuleSet kFoldRules = [] {
    ExpressionRuleSet rules;
    for (const auto& rule : ExpressionRuleSet::Default().Rules()) {
      if (rule.Name() == "fold_binary" || rule.Name() == "fold_unary") {
        rules.Add(rule);
      }
    }
    return rules;
  }();
  if (!e) {
    return e;
  }
  auto folded = ExpressionRewriter(kFoldRules).TryRewrite(e);
  return folded.HasValue() && folded.Value() ? folded.MoveValue() : e;
}
struct CteOutMapping {
  Str source_qual;
  Str source_table;
  Str source_col;
};
using CteOutMap = std::unordered_map<Str, CteOutMapping>;

bool CteBodyTakesRestriction(Stmt& body, Txn& ctx, vector<Stmt*>* targets,
                             CteOutMap* outputs, vector<Str>* tables_out) {
  if (body.Sources().empty() || !IsSimpleBlock(body, true)) {
    return false;
  }
  auto add_out = [&](const Str& out_name, CteOutMapping mapping,
                     StrSet* collisions) {
    if (out_name.empty()) {
      return;
    }
    const Str key = Low(out_name);
    if (collisions->contains(key)) {
      return;
    }
    if (outputs->contains(key)) {
      outputs->erase(key);
      collisions->insert(key);
      return;
    }
    outputs->emplace(key, std::move(mapping));
  };
  auto resolve_src_col = [&](const vector<Src>& srcs, const CN& c,
                             Str* out_qual, Str* out_tbl,
                             const Column** out_col) -> bool {
    const Src* owner = nullptr;
    const Column* found_col = nullptr;
    for (const auto& is : srcs) {
      if (is.query || is.table.empty()) {
        return false;
      }
      const Str eff = SourceEffectiveName(is);
      if (!c.schema.empty() && !IdEq(c.schema, eff) &&
          !IdEq(c.schema, is.table)) {
        continue;
      }
      auto t = ctx.GetTable(is.table);
      if (!t.HasValue() || !t.Value()) {
        return false;
      }
      const auto& sc = t.Value()->GetSchema();
      const int off = sc.Offset(CN("", c.name));
      if (off < 0) {
        continue;
      }
      if (owner != nullptr) {
        return false;
      }
      owner = &is;
      found_col = &sc.GetColumn(static_cast<slot_t>(off));
    }
    if (owner == nullptr || found_col == nullptr) {
      return false;
    }
    *out_qual = (srcs.size() > 1) ? SourceEffectiveName(*owner) : c.schema;
    *out_tbl = owner->table;
    *out_col = found_col;
    return true;
  };
  auto matches_group_key = [&](const ExprVec& group_by, const CN& c,
                               const Str& out_name) -> bool {
    for (const auto& g : group_by) {
      if (!IsCol(g)) {
        continue;
      }
      const auto& gc = Col(g);
      if (IdEq(gc.name, c.name) && (gc.schema.empty() || c.schema.empty() ||
                                    IdEq(gc.schema, c.schema))) {
        return true;
      }
      if (gc.schema.empty() && !out_name.empty() && IdEq(gc.name, out_name)) {
        return true;
      }
    }
    return false;
  };

  if (body.Sources().size() == 1 && body.Sources().front().query) {
    const auto& src = body.Sources().front();
    if (!IsPlainDerivedSlot(src) || src.join_condition) {
      return false;
    }
    Stmt& inner = *src.query;
    StrSet collisions;
    auto collect_mapped = [&](const Stmt& s, const Str& qual, auto&& accept) {
      for (const auto& item : s.SelectList()) {
        if (!IsCol(item.expression)) {
          continue;
        }
        const auto& c = Col(item.expression);
        if ((c.schema.empty() || c.schema == qual) && c.name != "*") {
          const Str oname = OutName(item);
          if (auto mapped = accept(c.name, oname)) {
            add_out(oname, std::move(*mapped), &collisions);
          }
        }
      }
    };
    if (!body.GroupBy().empty() && IsSetOp(inner)) {
      const auto& tree = inner.GetSetOperationTree();
      const auto& kinds = tree ? tree->kinds : inner.SetOperationKinds();
      const auto& rest = tree ? tree->branches : inner.UnionAll();
      Stmt* first = tree ? tree->first.get() : &inner;
      if ((first == nullptr) || rest.empty() || kinds.size() != rest.size() ||
          rg::any_of(kinds,
                     [](SetOperationKind k) {
                       return k != SetOperationKind::kUnionAll &&
                              k != SetOperationKind::kUnion;
                     }) ||
          rg::any_of(rest, [](const auto& b) { return !b; })) {
        return false;
      }
      StrSet gkeys;
      if (!ExtractGroupKeyNames(body.GroupBy(), true, &gkeys)) {
        return false;
      }
      vector<Stmt*> branches{first};
      for (const auto& b : rest) {
        branches.push_back(b.get());
      }
      const size_t ncols = first->SelectList().size();
      if (ncols == 0) {
        return false;
      }
      vector<Str> shared_tbls;
      StrSet pass;
      for (size_t bi = 0; bi < branches.size(); ++bi) {
        auto* br = branches[bi];
        if (br->Sources().empty() || br->IsGroupAll() ||
            br->SelectList().size() != ncols ||
            !IsSimpleBlock(*br, false, false, false, true)) {
          return false;
        }
        vector<Str> bt;
        for (size_t si = 0; si < br->Sources().size(); ++si) {
          const auto& is = br->Sources()[si];
          if (!IsPlainTableSource(is)) {
            return false;
          }
          if (si == 0 || IsInnerOrCross(is.join_type)) {
            bt.push_back(is.table);
          } else if (is.join_type != JT::kLeft) {
            return false;
          }
        }
        StrSet bc;
        for (size_t ci = 0; ci < ncols; ++ci) {
          const auto& it = br->SelectList()[ci];
          if (!IsCol(it.expression)) {
            continue;
          }
          const auto& cn = Col(it.expression);
          const Str hn = OutName(first->SelectList()[ci]);
          if (!hn.empty() && cn.schema.empty() && IdEq(cn.name, hn)) {
            bc.insert(hn);
          }
        }
        if (bi == 0) {
          shared_tbls = std::move(bt);
          pass = std::move(bc);
        } else {
          std::erase_if(shared_tbls, [&](const Str& t) {
            return rg::none_of(bt, [&](const Str& u) { return IdEq(u, t); });
          });
          std::erase_if(pass, [&](const Str& c) { return !bc.contains(c); });
        }
      }
      if (shared_tbls.empty() || pass.empty()) {
        return false;
      }
      collect_mapped(
          body, src.alias,
          [&](const Str& n, const Str& /*oname*/) -> optional<CteOutMapping> {
            if (gkeys.contains(Low(n)) && pass.contains(n)) {
              return CteOutMapping{"", "", n};
            }
            return nullopt;
          });
      if (outputs->empty()) {
        return false;
      }
      *targets = std::move(branches);
      *tables_out = std::move(shared_tbls);
      return true;
    }
    if (!body.GroupBy().empty() || inner.Sources().empty() ||
        inner.GroupBy().empty() || !IsSimpleBlock(inner, true)) {
      return false;
    }
    vector<Str> tbls;
    for (const auto& is : inner.Sources()) {
      if (!IsPlainTableSource(is, true)) {
        return false;
      }
      tbls.push_back(is.table);
    }
    std::unordered_map<Str, CteOutMapping> in_out;
    for (const auto& it : inner.SelectList()) {
      if (!IsCol(it.expression)) {
        continue;
      }
      const auto& c = Col(it.expression);
      const Str in_name = OutName(it);
      if (in_name.empty() || c.name == "*") {
        continue;
      }
      Str q, tname;
      const Column* col = nullptr;
      if (resolve_src_col(inner.Sources(), c, &q, &tname, &col) &&
          col->GetCollation() == 0 &&
          matches_group_key(inner.GroupBy(), c, in_name)) {
        in_out.emplace(Low(in_name), CteOutMapping{q, tname, c.name});
      }
    }
    collect_mapped(
        body, src.alias,
        [&](const Str& n, const Str& /*oname*/) -> optional<CteOutMapping> {
          if (auto it = in_out.find(Low(n)); it != in_out.end()) {
            return it->second;
          }
          return nullopt;
        });
    if (outputs->empty()) {
      return false;
    }
    targets->push_back(&inner);
    *tables_out = std::move(tbls);
    return true;
  }

  // Direct single- or multi-table CTE body (inner/cross/LEFT/RIGHT joins).
  vector<Str> tbls;
  tbls.reserve(body.Sources().size());
  for (size_t si = 0; si < body.Sources().size(); ++si) {
    const auto& src = body.Sources()[si];
    if (!IsPlainTableSource(src) || src.table.empty() ||
        src.join_type == JT::kFull) {
      return false;
    }
    if (si == 0 && src.join_condition) {
      return false;
    }
    tbls.push_back(src.table);
  }
  StrSet collisions;
  for (const auto& item : body.SelectList()) {
    if (!IsCol(item.expression)) {
      continue;
    }
    const auto& c = Col(item.expression);
    if (c.name == "*") {
      continue;
    }
    const Str oname = OutName(item);
    if (oname.empty()) {
      continue;
    }
    Str q, tname;
    const Column* col = nullptr;
    if (!resolve_src_col(body.Sources(), c, &q, &tname, &col)) {
      continue;
    }
    if (!body.GroupBy().empty()) {
      if (col->GetCollation() != 0 ||
          !matches_group_key(body.GroupBy(), c, oname)) {
        continue;
      }
    }
    add_out(oname, CteOutMapping{std::move(q), std::move(tname), c.name},
            &collisions);
  }
  if (outputs->empty()) {
    return false;
  }
  targets->push_back(&body);
  *tables_out = std::move(tbls);
  return true;
}
}  // namespace

bool SpecializeDiscriminatedUnionAllCtes(Stmt* outer, Txn* ctx) {
  if ((outer == nullptr) || outer->WithQueries().empty() ||
      !outer->WhereClause()) {
    return false;
  }
  StrSet all_cte_names;
  for (const auto& [n, _] : outer->WithQueries()) {
    all_cte_names.insert(n);
  }
  std::unordered_map<Str, size_t> total_refs;
  CountCteReferencesInStatement(*outer, all_cte_names, &total_refs);
  const auto where_conjuncts = SplitConjuncts(outer->WhereClause());
  if (where_conjuncts.empty()) {
    return false;
  }

  auto extract_col_const_cmp = [&](const Expr& conj, const Str& alias_lower,
                                   bool allow_unqualified, Str* col_lower,
                                   BO* op_out, Value* val_out) -> bool {
    if (!conj || conj->Type() != TT::kBinaryExp ||
        ContainsParameterSlot(conj)) {
      return false;
    }
    const auto& bin = conj->AsBinaryExpression();
    const BO bop = bin.Op();
    if (bop != BO::kEquals && bop != BO::kNotEquals && bop != BO::kLessThan &&
        bop != BO::kLessThanEquals && bop != BO::kGreaterThan &&
        bop != BO::kGreaterThanEquals) {
      return false;
    }
    const Expr lhs = FoldClosedConstants(bin.Left());
    const Expr rhs = FoldClosedConstants(bin.Right());
    auto try_side = [&](const Expr& c_expr, const Expr& v_expr,
                        BO eff_op) -> bool {
      if (!IsCol(c_expr) || !IsNonParamConstant(v_expr)) {
        return false;
      }
      const auto& col = Col(c_expr);
      const Str sc = Low(col.schema);
      if (sc.empty()) {
        if (!allow_unqualified) {
          return false;
        }
      } else if (sc != alias_lower) {
        return false;
      }
      const Value& v = v_expr->AsConstantValue().GetValue();
      if (v.IsNull() || v.IsUnsigned() || v.IsCaseInsensitive() ||
          !In(v.type, VT::kInt64, VT::kVarChar, VT::kDate, VT::kTimestamp,
              VT::kDatetime, VT::kTime)) {
        return false;
      }
      *col_lower = Low(col.name);
      *op_out = eff_op;
      *val_out = v;
      return true;
    };
    if (try_side(lhs, rhs, bop)) {
      return true;
    }
    if (const auto flipped = FlipComparisonOp(bop, /*allow_neq=*/true)) {
      return try_side(rhs, lhs, *flipped);
    }
    return false;
  };

  vector<Str> candidates;
  for (const auto& [n, b] : outer->WithQueries()) {
    if (!outer->IsRecursiveWith(n) && b && !b->UnionAll().empty()) {
      candidates.push_back(n);
    }
  }
  rg::sort(candidates);

  bool changed = false;
  vector<Str> removed_ctes;
  auto srcs = outer->Sources();
  const bool allow_unqualified = (srcs.size() == 1);

  for (const Str& cte_name : candidates) {
    const auto it = outer->WithQueries().find(cte_name);
    if (it == outer->WithQueries().end() || !it->second) {
      continue;
    }
    const Stmt& root = *it->second;
    if (root.UnionAll().empty() || root.UnionDistinct() || root.UnionByName() ||
        !root.WithQueries().empty() || root.HasLimit() || root.Offset() != 0 ||
        root.Distinct() || root.HasDistinctOn() || !root.OrderBy().empty() ||
        root.Qualify() ||
        (root.GetSetOperationTree() && root.GetSetOperationTree()->grouped)) {
      continue;
    }
    bool pure_union_all = true;
    for (size_t b = 0; b < root.UnionAll().size(); ++b) {
      const auto m = root.MatchFor(b);
      if (!root.UnionAll()[b] ||
          (b < root.SetOperationKinds().size() &&
           root.SetOperationKinds()[b] != SetOperationKind::kUnionAll) ||
          m.by_name || m.corresponding || !m.columns.empty()) {
        pure_union_all = false;
        break;
      }
    }
    if (!pure_union_all) {
      continue;
    }

    vector<Stmt> branches;
    branches.reserve(1 + root.UnionAll().size());
    branches.push_back(root);
    branches.front().ClearUnionAll();
    for (const auto& ub : root.UnionAll()) {
      branches.push_back(*ub);
    }

    const size_t ncols = branches.front().SelectList().size();
    if (ncols == 0) {
      continue;
    }
    bool branches_ok = true;
    for (const Stmt& br : branches) {
      if (br.SelectList().size() != ncols || HasStar(br) ||
          !br.WithQueries().empty() || br.HasLimit() || br.Offset() != 0 ||
          br.Distinct() || br.HasDistinctOn() || br.Qualify() ||
          !br.UnionAll().empty() || br.GetSetOperationTree() ||
          rd::StatementContainsVolatileFunction(br)) {
        branches_ok = false;
        break;
      }
      bool has_sq = false;
      VisitStatementClauses(br, [&](const Expr& e) {
        has_sq = has_sq || ContainsQueryExpression(e);
      });
      if (has_sq) {
        branches_ok = false;
        break;
      }
      std::unordered_map<Str, size_t> brefs;
      CountCteReferencesInStatement(br, all_cte_names, &brefs);
      if (rg::any_of(brefs, [](const auto& kv) { return kv.second > 0; })) {
        branches_ok = false;
        break;
      }
    }
    if (!branches_ok) {
      continue;
    }

    // Refuse specialization when UNION ALL widens a column to a supertype
    // (e.g. INT64 + DOUBLE, NULL + INT64, signed + unsigned, or differing
    // collation), because replacing the CTE with a single
    // branch would silently drop the widened output type.
    {
      struct ColTypeSig {
        VT vt{VT::kNull};
        bool is_unsigned{false};
        bool is_bool{false};
        uint8_t collation{0};
        bool known{false};
        bool operator==(const ColTypeSig&) const noexcept = default;
      };
      const auto tag_to_vt = [](TT t) -> optional<VT> {
        switch (t) {
          case TT::kBigInt:
            return VT::kInt64;
          case TT::kDouble:
            return VT::kDouble;
          case TT::kNumeric:
            return VT::kNumeric;
          case TT::kVarChar:
            return VT::kVarChar;
          case TT::kBytes:
            return VT::kBytes;
          case TT::kDate:
            return VT::kDate;
          case TT::kTimestamp:
            return VT::kTimestamp;
          case TT::kDatetime:
            return VT::kDatetime;
          case TT::kTime:
            return VT::kTime;
          case TT::kInterval:
            return VT::kInterval;
          case TT::kArray:
            return VT::kArray;
          default:
            return nullopt;
        }
      };
      const auto infer_sig = [&](const auto& self, const Expr& e,
                                 const Schema* sc) -> ColTypeSig {
        if (!e) {
          return {};
        }
        if (e->Type() == TT::kConstantValue) {
          const Value& v = e->AsConstantValue().GetValue();
          return ColTypeSig{.vt = v.type,
                            .is_unsigned = v.IsUnsigned(),
                            .is_bool = false,
                            .collation = v.Collation(),
                            .known = true};
        }
        if (sc == nullptr) {
          return {};
        }
        if (e->Type() == TT::kColumnValue) {
          const int off = sc->Offset(Col(e));
          if (off < 0) {
            return {};
          }
          const Column& c = sc->GetColumn(static_cast<size_t>(off));
          return ColTypeSig{.vt = c.Type(),
                            .is_unsigned = c.IsUnsigned(),
                            .is_bool = c.IsBool(),
                            .collation = c.GetCollation(),
                            .known = true};
        }
        if (e->Type() == TT::kAggregateExp) {
          const auto& a = e->AsAggregateExpression();
          const AT at = a.GetType();
          if (at == AT::kCount) {
            return ColTypeSig{.vt = VT::kInt64, .known = true};
          }
          if (In(at, AT::kMin, AT::kMax, AT::kAnyValue)) {
            return self(self, a.Child(), sc);
          }
          if (at == AT::kSum) {
            const ColTypeSig cs = self(self, a.Child(), sc);
            if (cs.known && In(cs.vt, VT::kInt64, VT::kDouble, VT::kNumeric)) {
              return ColTypeSig{
                  .vt = cs.vt, .is_unsigned = cs.is_unsigned, .known = true};
            }
            return {};
          }
          if (at == AT::kAvg) {
            const ColTypeSig cs = self(self, a.Child(), sc);
            if (!cs.known) {
              return {};
            }
            return ColTypeSig{
                .vt = cs.vt == VT::kNumeric ? VT::kNumeric : VT::kDouble,
                .known = true};
          }
          if (const auto k = CanonicalAggregateResultKind(at)) {
            return ColTypeSig{.vt = *k, .known = true};
          }
          return {};
        }
        try {
          const Type rt = e->ResultType(*sc);
          const auto vt = tag_to_vt(rt.GetType());
          if (!vt.has_value()) {
            return {};
          }
          // Fail closed if an expression mixes unsigned or collated
          // metadata that ResultType omits.
          if (*vt == VT::kVarChar &&
              CollationOfExpression(e) != Collation::kNone) {
            return {};
          }
          for (const CN& cn : e->TouchedColumns()) {
            const int off = sc->Offset(cn);
            if (off < 0) {
              return {};
            }
            const Column& c = sc->GetColumn(static_cast<size_t>(off));
            if ((*vt == VT::kInt64 && (c.IsUnsigned() || c.IsBool())) ||
                (*vt == VT::kVarChar && c.GetCollation() != 0)) {
              return {};
            }
          }
          return ColTypeSig{.vt = *vt, .known = true};
        } catch (const std::exception&) {
          return {};
        }
      };
      vector<Schema> branch_schemas;
      bool types_ok = true;
      if (ctx != nullptr) {
        branch_schemas.reserve(branches.size());
        for (const Stmt& br : branches) {
          Schema bsc;
          for (const Src& bs : br.Sources()) {
            if (bs.table.empty() || bs.query || bs.unnest ||
                bs.from_nested_join) {
              types_ok = false;
              break;
            }
            const bool shadowed_by_cte =
                rg::any_of(outer->WithQueries(), [&](const auto& kv) {
                  return !IdEq(kv.first, cte_name) && IdEq(kv.first, bs.table);
                });
            if (shadowed_by_cte) {
              types_ok = false;
              break;
            }
            auto t = ctx->GetTable(bs.table);
            if (!t.HasValue() || !t.Value()) {
              types_ok = false;
              break;
            }
            bsc = bsc + rd::QualifySchema(t.Value()->GetSchema(),
                                          SourceEffectiveName(bs));
          }
          if (!types_ok) {
            break;
          }
          branch_schemas.push_back(std::move(bsc));
        }
      }
      for (size_t ci = 0; types_ok && ci < ncols; ++ci) {
        optional<ColTypeSig> expected;
        for (size_t bi = 0; bi < branches.size(); ++bi) {
          const Schema* sc = ctx != nullptr ? &branch_schemas[bi] : nullptr;
          const ColTypeSig sig = infer_sig(
              infer_sig, branches[bi].SelectList()[ci].expression, sc);
          if (!sig.known) {
            if (ctx != nullptr) {
              types_ok = false;
              break;
            }
            continue;
          }
          if (!expected.has_value()) {
            expected = sig;
          } else if (*expected != sig) {
            types_ok = false;
            break;
          }
        }
      }
      if (!types_ok) {
        continue;
      }
    }

    vector<Str> out_names;
    out_names.reserve(ncols);
    std::unordered_map<Str, size_t> name_counts;
    for (const auto& item : branches.front().SelectList()) {
      Str ln = Low(item.name);
      ++name_counts[ln];
      out_names.push_back(std::move(ln));
    }

    std::unordered_map<Str, vector<Value>> disc_cols;
    for (size_t ci = 0; ci < ncols; ++ci) {
      if (out_names[ci].empty() || name_counts[out_names[ci]] != 1) {
        continue;
      }
      vector<Value> vals;
      vals.reserve(branches.size());
      bool all_const = true;
      VT expected_vt = VT::kNull;
      for (const Stmt& br : branches) {
        const Expr& e = br.SelectList()[ci].expression;
        if (!IsNonParamConstant(e)) {
          all_const = false;
          break;
        }
        const Value& v = e->AsConstantValue().GetValue();
        if (v.IsNull() || v.IsUnsigned() || v.IsCaseInsensitive() ||
            (v.type != VT::kVarChar && v.type != VT::kInt64)) {
          all_const = false;
          break;
        }
        if (vals.empty()) {
          expected_vt = v.type;
        } else if (v.type != expected_vt) {
          all_const = false;
          break;
        }
        vals.push_back(v);
      }
      if (all_const) {
        disc_cols.emplace(out_names[ci], std::move(vals));
      }
    }
    if (disc_cols.empty()) {
      continue;
    }

    vector<size_t> site_indices;
    StrSet site_aliases;
    bool sites_ok = true;
    for (size_t i = 0; i < srcs.size(); ++i) {
      const auto& s = srcs[i];
      if (!s.query && !s.unnest && s.table == cte_name) {
        if (!IsPlainDerivedSlot(s) || (i > 0 && !IsInnerOrCross(s.join_type))) {
          sites_ok = false;
          break;
        }
        for (size_t j = i + 1; j < srcs.size(); ++j) {
          if (srcs[j].join_type == JT::kRight ||
              srcs[j].join_type == JT::kFull || srcs[j].from_nested_join) {
            sites_ok = false;
            break;
          }
        }
        if (!sites_ok) {
          break;
        }
        const Str eff = s.alias.empty() ? cte_name : s.alias;
        if (!site_aliases.insert(Low(eff)).second) {
          sites_ok = false;
          break;
        }
        if (!s.alias.empty() && s.alias != cte_name &&
            StatementQualifiesName(*outer, cte_name)) {
          sites_ok = false;
          break;
        }
        site_indices.push_back(i);
      }
    }
    if (!sites_ok || site_indices.empty() ||
        site_indices.size() != total_refs[cte_name]) {
      continue;
    }

    vector<size_t> chosen_branch;
    chosen_branch.reserve(site_indices.size());
    bool all_matched = true;
    for (size_t idx : site_indices) {
      const auto& s = srcs[idx];
      const Str alias_lower = Low(s.alias.empty() ? cte_name : s.alias);
      vector<bool> alive(branches.size(), true);
      for (const Expr& conj : where_conjuncts) {
        Str col_lower;
        BO bop = BO::kEquals;
        Value val;
        if (!extract_col_const_cmp(conj, alias_lower, allow_unqualified,
                                   &col_lower, &bop, &val) ||
            bop != BO::kEquals) {
          continue;
        }
        const auto dit = disc_cols.find(col_lower);
        if (dit == disc_cols.end()) {
          continue;
        }
        if (dit->second.front().type != val.type) {
          // Cross-type comparison may coerce or error; do not prune on it.
          continue;
        }
        for (size_t bi = 0; bi < branches.size(); ++bi) {
          if (!(dit->second[bi] == val)) {
            alive[bi] = false;
          }
        }
      }
      size_t match_count = 0;
      size_t match_idx = 0;
      for (size_t bi = 0; bi < branches.size(); ++bi) {
        if (alive[bi]) {
          ++match_count;
          match_idx = bi;
        }
      }
      if (match_count != 1) {
        all_matched = false;
        break;
      }
      // Renaming branch `match_idx`'s SELECT aliases to branch 0's names must
      // not break a bare alias reference inside that branch's own HAVING.
      if (match_idx != 0 && branches[match_idx].Having()) {
        const auto hcols = branches[match_idx].Having()->TouchedColumns();
        for (size_t ci = 0; ci < ncols && all_matched; ++ci) {
          const Str orig_name = Low(branches[match_idx].SelectList()[ci].name);
          if (orig_name.empty() || orig_name == out_names[ci]) {
            continue;
          }
          if (rg::any_of(hcols, [&](const CN& c) {
                return c.schema.empty() && Low(c.name) == orig_name;
              })) {
            all_matched = false;
          }
        }
        if (!all_matched) {
          break;
        }
      }
      chosen_branch.push_back(match_idx);
    }
    if (!all_matched) {
      continue;
    }

    for (size_t si = 0; si < site_indices.size(); ++si) {
      const size_t idx = site_indices[si];
      const size_t bi = chosen_branch[si];
      const Str eff = srcs[idx].alias.empty() ? cte_name : srcs[idx].alias;
      const Str alias_lower = Low(eff);
      auto spec = make_shared<Stmt>(branches[bi]);
      // UNION ALL output column names always come from branch 0.
      if (bi != 0) {
        auto sl = spec->SelectList();
        for (size_t ci = 0; ci < ncols; ++ci) {
          sl[ci].name = branches.front().SelectList()[ci].name;
        }
        spec->SetSelectList(std::move(sl));
      }
      // Push site-local constant comparisons on GROUP BY key columns into the
      // specialized branch's WHERE clause.
      if (!spec->GroupBy().empty() && !spec->IsGroupByAll() &&
          !spec->IsGroupAll() && !rd::HasWindowFunctions(*spec)) {
        std::unordered_map<Str, Expr> pushable_cols;
        for (size_t ci = 0; ci < ncols; ++ci) {
          if (out_names[ci].empty() || name_counts[out_names[ci]] != 1 ||
              disc_cols.contains(out_names[ci])) {
            continue;
          }
          const Expr& se = spec->SelectList()[ci].expression;
          if (!IsCol(se)) {
            continue;
          }
          const auto& sc = Col(se);
          const bool in_gb = rg::any_of(spec->GroupBy(), [&](const Expr& g) {
            return IsCol(g) && Low(Col(g).name) == Low(sc.name) &&
                   Low(Col(g).schema) == Low(sc.schema);
          });
          if (in_gb) {
            pushable_cols.emplace(out_names[ci], se);
          }
        }
        if (!pushable_cols.empty()) {
          Expr extra_where = spec->WhereClause();
          for (const Expr& conj : where_conjuncts) {
            Str col_lower;
            BO bop = BO::kEquals;
            Value val;
            if (!extract_col_const_cmp(conj, alias_lower, allow_unqualified,
                                       &col_lower, &bop, &val)) {
              continue;
            }
            const auto pit = pushable_cols.find(col_lower);
            if (pit == pushable_cols.end()) {
              continue;
            }
            Expr pushed = BinExp(pit->second, bop, ConstantValueExp(val));
            extra_where = extra_where ? BinExp(std::move(extra_where), BO::kAnd,
                                               std::move(pushed))
                                      : std::move(pushed);
          }
          if (extra_where.get() != spec->WhereClause().get()) {
            spec->SetWhereClause(std::move(extra_where));
          }
        }
      }
      // Prune unreferenced non-throwing SELECT items (e.g. ANY_VALUE(col)
      // produced by FD reduction or unused passthrough columns) from this
      // specialized consumer copy.
      bool outer_has_star = false;
      StrSet outer_used_cols;
      std::function<void(const Stmt&)> collect_stmt_refs;
      auto collect_outer_refs = [&](const Expr& e) {
        if (!e) {
          return;
        }
        for (const CN& cn : e->TouchedColumns()) {
          if (cn.name == "*") {
            if (cn.schema.empty() || Low(cn.schema) == alias_lower) {
              outer_has_star = true;
            }
          } else if (cn.schema.empty() && Low(cn.name) == alias_lower) {
            // Whole-row struct reference to the source alias.
            outer_has_star = true;
          } else if (cn.schema.empty() || Low(cn.schema) == alias_lower) {
            outer_used_cols.insert(Low(cn.name));
          }
        }
        // TouchedColumns() does not descend into correlated subqueries.
        VisitExpressionQueryNodes(e, [&](const Stmt* sub) {
          if (sub != nullptr) {
            collect_stmt_refs(*sub);
          }
        });
      };
      auto collect_source_refs = [&](const auto& self, const SelectSource& os,
                                     bool include_nonlateral_query) -> void {
        collect_outer_refs(os.join_condition);
        collect_outer_refs(os.unnest);
        if (os.query && (include_nonlateral_query || os.is_lateral)) {
          collect_stmt_refs(*os.query);
        }
        for (const SelectSource& ns : os.nested_sources) {
          self(self, ns, include_nonlateral_query);
        }
      };
      std::unordered_set<const Stmt*> visited_stmts;
      collect_stmt_refs = [&](const Stmt& st) {
        if (!visited_stmts.insert(&st).second) {
          return;
        }
        VisitStatementClauses(st, collect_outer_refs);
        for (const SelectSource& os : st.Sources()) {
          collect_source_refs(collect_source_refs, os, true);
        }
        for (const auto& [_, wb] : st.WithQueries()) {
          if (wb) {
            collect_stmt_refs(*wb);
          }
        }
        for (const auto& ub : st.UnionAll()) {
          if (ub) {
            collect_stmt_refs(*ub);
          }
        }
        if (const auto& tree = st.GetSetOperationTree()) {
          if (tree->first) {
            collect_stmt_refs(*tree->first);
          }
          for (const auto& tb : tree->branches) {
            if (tb) {
              collect_stmt_refs(*tb);
            }
          }
        }
      };
      VisitStatementClauses(*outer, collect_outer_refs);
      for (const SelectSource& os : srcs) {
        collect_source_refs(collect_source_refs, os, false);
      }
      // Also preserve SELECT aliases referenced by the specialized branch's
      // own HAVING / GROUP BY / ORDER BY clauses.
      auto collect_spec_local = [&](const Expr& e) {
        if (!e) {
          return;
        }
        for (const CN& cn : e->TouchedColumns()) {
          if (cn.schema.empty() && !cn.name.empty() && cn.name != "*") {
            outer_used_cols.insert(Low(cn.name));
          }
        }
      };
      collect_spec_local(spec->Having());
      for (const Expr& g : spec->GroupBy()) {
        collect_spec_local(g);
      }
      for (const auto& o : spec->OrderBy()) {
        collect_spec_local(o.expression);
      }
      if (!outer_has_star && !spec->SelectList().empty() &&
          spec->SelectList().size() == out_names.size()) {
        auto is_safe_prunable = [](const Expr& e) {
          if (!e) {
            return false;
          }
          if (e->Type() == TT::kColumnValue ||
              e->Type() == TT::kConstantValue) {
            return true;
          }
          if (e->Type() == TT::kAggregateExp) {
            const auto& agg = e->AsAggregateExpression();
            return (agg.GetType() == AggregationType::kAnyValue ||
                    agg.GetType() == AggregationType::kMin ||
                    agg.GetType() == AggregationType::kMax) &&
                   !agg.Distinct() && !agg.NeedsGroupContext() &&
                   !agg.HasWhereFilter() && !agg.HasInnerGroupBy() &&
                   agg.Having() == AggregateHavingModifier::kNone &&
                   !agg.HavingCondition() && agg.InnerOrderBy().empty() &&
                   !agg.InnerLimit() && !agg.SecondaryArg() &&
                   agg.TrailingArgs().empty() && agg.Child() &&
                   agg.Child()->Type() == TT::kColumnValue;
          }
          return false;
        };
        const bool had_global_agg =
            spec->GroupBy().empty() &&
            rg::any_of(spec->SelectList(), [](const NE& it) {
              return it.expression && rd::ContainsAggregate(it.expression);
            });
        vector<NamedExpression> pruned_sel;
        pruned_sel.reserve(spec->SelectList().size());
        for (size_t ci = 0; ci < spec->SelectList().size(); ++ci) {
          const auto& item = spec->SelectList()[ci];
          if (outer_used_cols.contains(out_names[ci]) ||
              !is_safe_prunable(item.expression)) {
            pruned_sel.push_back(item);
          }
        }
        const bool keeps_global_agg =
            !had_global_agg || rg::any_of(pruned_sel, [](const NE& it) {
              return it.expression && rd::ContainsAggregate(it.expression);
            });
        if (!pruned_sel.empty() && keeps_global_agg &&
            pruned_sel.size() < spec->SelectList().size()) {
          spec->SetSelectList(std::move(pruned_sel));
        }
      }
      srcs[idx].query = std::move(spec);
      srcs[idx].alias = eff;
      srcs[idx].table.clear();
    }
    removed_ctes.push_back(cte_name);
    changed = true;
  }

  if (!changed) {
    return false;
  }
  outer->SetSources(std::move(srcs));
  for (const Str& n : removed_ctes) {
    outer->RemoveWithQuery(n);
  }
  return true;
}

size_t PushSharedCteRestrictions(Stmt* outer, Txn& ctx,
                                 size_t* restriction_pushed_out) {
  if (restriction_pushed_out != nullptr) {
    *restriction_pushed_out = 0;
  }
  if ((outer == nullptr) || outer->WithQueries().empty()) {
    return 0;
  }
  vector<Str> entries;
  for (const auto& [n, b] : outer->WithQueries()) {
    if (!outer->IsRecursiveWith(n) && b &&
        (outer->RecursiveDepthOf(n) == nullptr)) {
      entries.push_back(n);
    }
  }
  rg::sort(entries);

  struct CteRefSite {
    const Stmt* owner{nullptr};
    Str alias;
    Expr on_expr;
    bool on_only{false};
    bool in_subquery{false};
  };

  auto collect_all_sites = [&](const Str& name, vector<CteRefSite>* sites_out,
                               bool* ok_out) {
    auto nested_sources_ref_cte = [&](auto& self, const vector<Src>& srcs,
                                      bool* found_direct) -> bool {
      for (const auto& ns : srcs) {
        if (!ns.query && ns.table == name) {
          *found_direct = true;
          return true;
        }
        if (ns.query && CountNestedCteRefs(*ns.query, name, true, true) > 0) {
          return true;
        }
        bool expr_ref = false;
        VisitExpressionQueryNodes(ns.join_condition, [&](const Stmt* q) {
          if (q != nullptr && CountNestedCteRefs(*q, name, true, true) > 0) {
            expr_ref = true;
          }
        });
        VisitExpressionQueryNodes(ns.unnest, [&](const Stmt* q) {
          if (q != nullptr && CountNestedCteRefs(*q, name, true, true) > 0) {
            expr_ref = true;
          }
        });
        if (expr_ref || self(self, ns.nested_sources, found_direct)) {
          return true;
        }
      }
      return false;
    };
    auto visit_stmt = [&](auto& self, const Stmt& st, bool is_root_consumer,
                          bool in_subquery) -> void {
      if (!*ok_out) {
        return;
      }
      if (!is_root_consumer && st.WithQueries().contains(name)) {
        return;
      }
      if (!is_root_consumer) {
        for (const auto& [wn, wb] : st.WithQueries()) {
          (void)wn;
          if (wb) {
            self(self, *wb, false, true);
          }
        }
      }
      if (const auto& tree = st.GetSetOperationTree(); tree && tree->grouped) {
        if (tree->first) {
          self(self, *tree->first, false, in_subquery);
        }
        for (const auto& br : tree->branches) {
          if (br) {
            self(self, *br, false, in_subquery);
          }
        }
        ForEachClauseExpr(st, [&](const Expr& e) {
          if (!*ok_out) {
            return;
          }
          VisitExpressionQueryNodes(e, [&](const Stmt* q) {
            if (q != nullptr) {
              self(self, *q, false, true);
            }
          });
        });
        return;
      }
      const auto& csrcs = st.Sources();
      for (size_t si = 0; si < csrcs.size(); ++si) {
        const auto& s = csrcs[si];
        if (!s.nested_sources.empty()) {
          bool ignored_direct = false;
          if (nested_sources_ref_cte(nested_sources_ref_cte, s.nested_sources,
                                     &ignored_direct)) {
            *ok_out = false;
            return;
          }
        }
        if (s.query) {
          if (s.unnest || s.is_lateral || s.sample || s.from_nested_join) {
            if (CountNestedCteRefs(*s.query, name, true, true) > 0) {
              *ok_out = false;
              return;
            }
          } else {
            self(self, *s.query, false, true);
          }
          continue;
        }
        if (s.table != name) {
          continue;
        }
        if (s.unnest || s.is_lateral || s.sample || s.from_nested_join ||
            !s.using_columns.empty() || s.join_type == JT::kFull) {
          *ok_out = false;
          return;
        }
        bool later_right = false;
        size_t right_idx = 0;
        for (size_t sj = si + 1; sj < csrcs.size(); ++sj) {
          if (csrcs[sj].join_type == JT::kFull || csrcs[sj].from_nested_join) {
            *ok_out = false;
            return;
          }
          if (csrcs[sj].join_type == JT::kRight) {
            if (!later_right) {
              right_idx = sj;
            } else {
              *ok_out = false;
              return;
            }
            later_right = true;
          }
        }
        CteRefSite site;
        site.owner = &st;
        site.alias = s.alias.empty() ? name : s.alias;
        site.in_subquery = in_subquery;
        if (!later_right && (si == 0 || IsInnerOrCross(s.join_type) ||
                             s.join_type == JT::kRight)) {
          site.on_only = false;
        } else if (!later_right && si > 0 && s.join_type == JT::kLeft) {
          site.on_only = true;
          site.on_expr = s.join_condition;
        } else if (later_right && si == 0 && right_idx == 1) {
          site.on_only = true;
          site.on_expr = csrcs[1].join_condition;
        } else {
          *ok_out = false;
          return;
        }
        sites_out->push_back(std::move(site));
      }
      ForEachClauseExpr(st, [&](const Expr& e) {
        if (!*ok_out) {
          return;
        }
        VisitExpressionQueryNodes(e, [&](const Stmt* q) {
          if (q != nullptr) {
            self(self, *q, false, true);
          }
        });
      });
      for (const auto& br : st.UnionAll()) {
        if (br) {
          self(self, *br, false, in_subquery);
        }
      }
    };
    visit_stmt(visit_stmt, *outer, true, false);
    for (const auto& [en, b] : outer->WithQueries()) {
      if (en != name && b) {
        visit_stmt(visit_stmt, *b, true, false);
      }
    }
  };

  auto try_prune_unused_columns = [&](const Str& name, Stmt& body,
                                      const vector<CteRefSite>& sites) -> bool {
    if (!body.WithQueries().empty() || IsSetOp(body) || body.Distinct() ||
        !body.DistinctOn().empty() || HasStar(body) ||
        !body.OrderBy().empty() || body.Qualify() || body.IsGroupByAll() ||
        body.IsGroupAll() || !body.GroupByOrdinals().empty() ||
        body.SelectList().size() <= 1 || body.Sources().empty()) {
      return false;
    }
    vector<Str> out_names;
    out_names.reserve(body.SelectList().size());
    StrSet out_name_set;
    for (const auto& item : body.SelectList()) {
      const Str oname = OutName(item);
      if (oname.empty() || !out_name_set.insert(Low(oname)).second) {
        return false;
      }
      out_names.push_back(Low(oname));
    }
    // Avoid shifting GROUP BY ordinal references.
    for (const auto& g : body.GroupBy()) {
      if (!g || g->Type() == TT::kConstantValue) {
        return false;
      }
    }
    StrSet needed;
    bool abort = false;
    auto mark_expr = [&](const Expr& root, const StrSet& aliases) {
      auto walk = [&](auto& self, const Expr& n) -> void {
        if (abort || !n) {
          return;
        }
        if (n->Type() == TT::kFunctionCallExp) {
          const auto& fn = n->AsFunctionCallExpression().FuncName();
          if (fn == "__value_table_value" || fn == "__proto_new") {
            abort = true;
            return;
          }
        }
        if (IsCol(n)) {
          const auto& c = Col(n);
          if (c.name == "*") {
            if (c.schema.empty() || aliases.contains(Low(c.schema))) {
              abort = true;
              return;
            }
          } else if (!c.schema.empty()) {
            if (aliases.contains(Low(c.schema))) {
              needed.insert(Low(c.name));
            }
          } else if (aliases.contains(Low(c.name))) {
            // Possible whole-row struct reference to the CTE alias.
            abort = true;
            return;
          } else if (out_name_set.contains(Low(c.name))) {
            needed.insert(Low(c.name));
          }
          return;
        }
        const Expr skip_child =
            (n->Type() == TT::kAggregateExp &&
             n->AsAggregateExpression().GetType() == AggregationType::kCount &&
             IsStarColumn(n->AsAggregateExpression().Child()))
                ? n->AsAggregateExpression().Child()
                : Expr{};
        for (const Expr& ch : ExpressionChildren(n)) {
          if (skip_child && ch.get() == skip_child.get()) {
            continue;
          }
          self(self, ch);
          if (abort) {
            return;
          }
        }
      };
      walk(walk, root);
    };
    auto scan_consumer = [&](auto& self, const Stmt& st, bool is_root,
                             const StrSet& parent_aliases) -> void {
      if (abort) {
        return;
      }
      if (!is_root && st.WithQueries().contains(name)) {
        return;
      }
      if (!is_root) {
        for (const auto& [wn, wb] : st.WithQueries()) {
          (void)wn;
          if (wb) {
            self(self, *wb, false, {});
          }
        }
      }
      auto nested_mentions_cte = [&](auto& nself,
                                     const vector<Src>& nsrcs) -> bool {
        for (const auto& ns : nsrcs) {
          if (!ns.query && ns.table == name) {
            return true;
          }
          if (ns.query && CountNestedCteRefs(*ns.query, name, true, true) > 0) {
            return true;
          }
          bool expr_ref = false;
          VisitExpressionQueryNodes(ns.join_condition, [&](const Stmt* q) {
            if (q != nullptr && CountNestedCteRefs(*q, name, true, true) > 0) {
              expr_ref = true;
            }
          });
          VisitExpressionQueryNodes(ns.unnest, [&](const Stmt* q) {
            if (q != nullptr && CountNestedCteRefs(*q, name, true, true) > 0) {
              expr_ref = true;
            }
          });
          if (expr_ref || nself(nself, ns.nested_sources)) {
            return true;
          }
        }
        return false;
      };
      if (const auto& tree = st.GetSetOperationTree(); tree && tree->grouped) {
        if (tree->first) {
          self(self, *tree->first, false, {});
        }
        for (const auto& br : tree->branches) {
          if (br) {
            self(self, *br, false, {});
          }
        }
        ForEachClauseExpr(st, [&](const Expr& e) {
          VisitExpressionQueryNodes(e, [&](const Stmt* q) {
            if (q != nullptr) {
              self(self, *q, false, parent_aliases);
            }
          });
        });
        return;
      }
      StrSet aliases = parent_aliases;
      for (const auto& s : st.Sources()) {
        if (!s.nested_sources.empty() &&
            nested_mentions_cte(nested_mentions_cte, s.nested_sources)) {
          abort = true;
          return;
        }
        if (!s.query && s.table == name) {
          aliases.insert(Low(s.alias.empty() ? name : s.alias));
        }
      }
      if (!aliases.empty()) {
        for (const auto& item : st.SelectList()) {
          if (item.star_modifiers) {
            abort = true;
            return;
          }
          mark_expr(item.expression, aliases);
        }
        ForEachClauseExpr(st, [&](const Expr& e) { mark_expr(e, aliases); });
      }
      ForEachClauseExpr(st, [&](const Expr& e) {
        VisitExpressionQueryNodes(e, [&](const Stmt* q) {
          if (q != nullptr) {
            self(self, *q, false, aliases);
          }
        });
      });
      ForEachDirectChildStatement(st, false, [&](const Stmt& ch) {
        self(self, ch, false, ch.Sources().empty() ? aliases : StrSet{});
      });
    };
    if (sites.size() < 2) {
      return false;
    }
    scan_consumer(scan_consumer, *outer, true, {});
    for (const auto& [en, b] : outer->WithQueries()) {
      if (en != name && b && !abort) {
        scan_consumer(scan_consumer, *b, true, {});
      }
    }
    if (abort) {
      return false;
    }
    // Keep any output alias referenced inside body's GROUP BY / HAVING.
    auto mark_body_refs = [&](const Expr& e) {
      if (!e) {
        return;
      }
      (void)AnyExpressionNode(e, [&](const Expr& n) {
        if (IsCol(n) && Col(n).schema.empty() &&
            out_name_set.contains(Low(Col(n).name))) {
          needed.insert(Low(Col(n).name));
        }
        return false;
      });
    };
    for (const auto& g : body.GroupBy()) {
      mark_body_refs(g);
    }
    mark_body_refs(body.Having());

    vector<NE> pruned;
    pruned.reserve(body.SelectList().size());
    for (size_t i = 0; i < body.SelectList().size(); ++i) {
      const auto& item = body.SelectList()[i];
      if (needed.contains(out_names[i])) {
        pruned.push_back(item);
      } else if (!IsCol(item.expression) &&
                 !IsNonParamConstant(item.expression)) {
        // Keep possibly fallible or volatile items intact.
        pruned.push_back(item);
      }
    }
    if (pruned.empty()) {
      pruned.push_back(NE{OutName(body.SelectList().front()),
                          ConstantValueExp(Value(int64_t{1}))});
    }
    if (pruned.size() >= body.SelectList().size()) {
      return false;
    }
    body.SetSelectList(std::move(pruned));
    return true;
  };

  auto try_push_max_limit = [&](Stmt& body, const CteOutMap& outputs,
                                const vector<CteRefSite>& sites) -> bool {
    auto has_agg = [](const Stmt& st) {
      return st.IsGroupAll() || st.IsGroupByAll() ||
             rg::any_of(st.SelectList(),
                        [](const NE& it) {
                          return rd::ContainsAggregate(it.expression);
                        }) ||
             rg::any_of(st.OrderBy(), [](const auto& t) {
               return rd::ContainsAggregate(t.expression);
             });
    };
    if (!body.WithQueries().empty() || IsSetOp(body) || body.Distinct() ||
        !body.DistinctOn().empty() || !body.GroupBy().empty() ||
        body.Having() || body.Qualify() || rd::HasWindowFunctions(body) ||
        has_agg(body) ||
        (body.HasLimit() && (body.WithTies() || body.Offset() != 0))) {
      return false;
    }
    constexpr size_t kMaxSize = std::numeric_limits<size_t>::max();
    size_t max_needed = 0;
    for (const auto& site : sites) {
      const Stmt& cons = *site.owner;
      if (site.in_subquery || cons.Sources().size() != 1 ||
          cons.WhereClause() || cons.Distinct() || !cons.DistinctOn().empty() ||
          !cons.GroupBy().empty() || cons.Having() || cons.Qualify() ||
          rd::HasWindowFunctions(cons) || has_agg(cons) || IsSetOp(cons) ||
          !cons.HasLimit() || cons.WithTies() ||
          cons.Offset() > kMaxSize - cons.Limit()) {
        return false;
      }
      if (!cons.OrderBy().empty()) {
        if (body.OrderBy().size() != cons.OrderBy().size()) {
          return false;
        }
        for (size_t i = 0; i < cons.OrderBy().size(); ++i) {
          const auto& co = cons.OrderBy()[i];
          const auto& bo = body.OrderBy()[i];
          if (co.ascending != bo.ascending ||
              co.nulls_first != bo.nulls_first || !IsCol(co.expression) ||
              !IsCol(bo.expression)) {
            return false;
          }
          const auto& cc = Col(co.expression);
          if (!cc.schema.empty() && !IdEq(cc.schema, site.alias)) {
            return false;
          }
          if (cc.schema.empty()) {
            // SELECT aliases take precedence over FROM columns in ORDER BY.
            for (const auto& item : cons.SelectList()) {
              if (!IdEq(OutName(item), cc.name)) {
                continue;
              }
              if (!IsCol(item.expression)) {
                return false;
              }
              const auto& ic = Col(item.expression);
              if (!IdEq(ic.name, cc.name) ||
                  (!ic.schema.empty() && !IdEq(ic.schema, site.alias))) {
                return false;
              }
            }
          }
          const auto oit = outputs.find(Low(cc.name));
          if (oit == outputs.end()) {
            return false;
          }
          const auto& bc = Col(bo.expression);
          if (!IdEq(bc.name, oit->second.source_col) ||
              (!bc.schema.empty() && !oit->second.source_qual.empty() &&
               !IdEq(bc.schema, oit->second.source_qual))) {
            return false;
          }
        }
      }
      max_needed = std::max(max_needed, cons.Limit() + cons.Offset());
    }
    if (max_needed == 0 && rg::any_of(body.SelectList(), [](const NE& it) {
          return !IsCol(it.expression) && !IsNonParamConstant(it.expression);
        })) {
      return false;
    }
    if (body.HasLimit() && max_needed >= body.Limit()) {
      return false;
    }
    body.SetLimit(max_needed);
    return true;
  };

  size_t pushed = 0;
  size_t restriction_pushed = 0;
  for (const auto& name : entries) {
    auto& body = *outer->WithQueries().at(name);
    vector<CteRefSite> sites;
    bool ok = true;
    collect_all_sites(name, &sites, &ok);
    if (!ok || sites.size() < 2) {
      continue;
    }
    bool cte_changed = false;
    vector<Stmt*> targets;
    CteOutMap outputs;
    vector<Str> target_tables;
    const bool takes_restriction =
        CteBodyTakesRestriction(body, ctx, &targets, &outputs, &target_tables);
    if (takes_restriction) {
      Expr disj;
      bool pred_ok = true;
      for (const auto& site : sites) {
        const Expr root =
            site.on_only ? site.on_expr : site.owner->WhereClause();
        ExprVec local;
        for (const auto& conj : SplitConjuncts(root)) {
          if (!conj || !ReferencesOnly(conj, {site.alias}) ||
              ContainsQueryExpression(conj) ||
              !DerivedExpressionIsImmutable(conj) ||
              ContainsVolatileCall(conj) || ContainsParameterSlot(conj)) {
            continue;
          }
          bool all_mapped = true;
          Expr rewritten = FoldClosedConstants(MapExpression(
              conj, [](const Expr& e) { return e->Type() != TT::kQueryExp; },
              [&](const Expr& e) -> Expr {
                if (!IsCol(e)) {
                  return e;
                }
                const auto& c = Col(e);
                if (c.schema != site.alias) {
                  all_mapped = false;
                  return e;
                }
                const auto oit = outputs.find(Low(c.name));
                if (oit == outputs.end()) {
                  all_mapped = false;
                  return e;
                }
                return ColExp(oit->second.source_qual, oit->second.source_col);
              }));
          if (!all_mapped) {
            local.clear();
            break;
          }
          local.push_back(std::move(rewritten));
        }
        if (local.empty()) {
          pred_ok = false;
          break;
        }
        Expr r = CombineConjuncts(local);
        disj = disj ? BinExp(disj, BO::kOr, r) : r;
      }
      if (pred_ok && disj) {
        const auto touched = disj->TouchedColumns();
        bool safe_and_selective = false;
        if (!touched.empty()) {
          if (target_tables.size() == 1) {
            const Str& chosen = target_tables.front();
            auto tbl = ctx.GetTable(chosen);
            if (tbl.HasValue() && tbl.Value()) {
              Expr stripped = MapExpression(
                  disj, [](const Expr&) { return true; },
                  [](const Expr& e) -> Expr {
                    return IsCol(e) ? ColExp("", Col(e).name) : e;
                  });
              if (SafeToReduceEvaluationCountWithSchema(
                      stripped, tbl.Value()->GetSchema())) {
                auto stats = ctx.GetStats(chosen);
                if (stats.HasValue() && stats.Value() &&
                    stats.Value()->Rows() > 0) {
                  safe_and_selective =
                      stats.Value()->EstimateSelectivity(
                          tbl.Value()->GetSchema(), stripped) < 1.0;
                } else if (targets.size() > 1) {
                  safe_and_selective = true;
                }
              }
            }
          } else {
            // Multi-table CTE: check whether all touched columns belong to one
            // table, otherwise validate safety against the combined schema.
            Str chosen;
            size_t matches = 0;
            for (const auto& tn : target_tables) {
              auto t = ctx.GetTable(tn);
              if (!t.HasValue() || !t.Value()) {
                matches = 0;
                break;
              }
              const auto& sc = t.Value()->GetSchema();
              const size_t hit = rg::count_if(touched, [&](const CN& c) {
                return sc.Offset(CN("", c.name)) >= 0;
              });
              if (hit == 0) {
                continue;
              }
              if (hit != touched.size()) {
                matches = 2;
                break;
              }
              chosen = tn;
              ++matches;
            }
            if (matches == 1) {
              auto tbl = ctx.GetTable(chosen);
              Expr stripped = MapExpression(
                  disj, [](const Expr&) { return true; },
                  [](const Expr& e) -> Expr {
                    return IsCol(e) ? ColExp("", Col(e).name) : e;
                  });
              if (tbl.HasValue() && tbl.Value() &&
                  SafeToReduceEvaluationCountWithSchema(
                      stripped, tbl.Value()->GetSchema())) {
                auto stats = ctx.GetStats(chosen);
                if (stats.HasValue() && stats.Value() &&
                    stats.Value()->Rows() > 0) {
                  safe_and_selective =
                      stats.Value()->EstimateSelectivity(
                          tbl.Value()->GetSchema(), stripped) < 1.0;
                } else if (targets.size() > 1) {
                  safe_and_selective = true;
                }
              }
            } else if (targets.size() == 1) {
              vector<Column> combined_cols;
              bool schema_ok = true;
              for (const auto& src : targets[0]->Sources()) {
                auto t = ctx.GetTable(src.table);
                if (!t.HasValue() || !t.Value()) {
                  schema_ok = false;
                  break;
                }
                const Str qual = SourceEffectiveName(src);
                const auto& sc = t.Value()->GetSchema();
                for (slot_t ci = 0; ci < sc.ColumnCount(); ++ci) {
                  combined_cols.push_back(sc.GetColumn(ci).Projected(
                      CN(qual, sc.GetColumn(ci).Name().name)));
                }
              }
              if (schema_ok) {
                const Schema combined_sc("", std::move(combined_cols));
                if (SafeToReduceEvaluationCountWithSchema(disj, combined_sc)) {
                  bool all_selective = true;
                  for (const auto& branch_d : rd::SplitDisjuncts(disj)) {
                    const auto bt = branch_d->TouchedColumns();
                    bool branch_sel = false;
                    for (const auto& src : targets[0]->Sources()) {
                      const Str qual = SourceEffectiveName(src);
                      if (bt.empty() || !rg::all_of(bt, [&](const CN& c) {
                            return IdEq(c.schema, qual) ||
                                   IdEq(c.schema, src.table);
                          })) {
                        continue;
                      }
                      auto t = ctx.GetTable(src.table);
                      auto st = ctx.GetStats(src.table);
                      if (!t.HasValue() || !t.Value() || !st.HasValue() ||
                          !st.Value() || st.Value()->Rows() == 0) {
                        continue;
                      }
                      Expr bs = MapExpression(
                          branch_d, [](const Expr&) { return true; },
                          [](const Expr& e) -> Expr {
                            return IsCol(e) ? ColExp("", Col(e).name) : e;
                          });
                      if (st.Value()->EstimateSelectivity(
                              t.Value()->GetSchema(), bs) < 1.0) {
                        branch_sel = true;
                        break;
                      }
                    }
                    if (!branch_sel) {
                      all_selective = false;
                      break;
                    }
                  }
                  safe_and_selective = all_selective;
                }
              }
            }
          }
        }
        if (safe_and_selective) {
          for (auto* t : targets) {
            t->SetWhereClause(AndExpr(t->WhereClause(), disj));
          }
          ++restriction_pushed;
          cte_changed = true;
        }
      }
      if (try_push_max_limit(body, outputs, sites)) {
        cte_changed = true;
      }
    }
    if (try_prune_unused_columns(name, body, sites)) {
      cte_changed = true;
    }
    if (cte_changed) {
      ++pushed;
    }
  }
  if (restriction_pushed_out != nullptr) {
    *restriction_pushed_out = restriction_pushed;
  }
  return pushed;
}

bool MergeCompatibleUnionBranches(Stmt* outer, Txn& ctx) {
  if ((outer == nullptr) || outer->UnionAll().empty() || outer->UnionByName() ||
      (outer->GetSetOperationTree() && outer->GetSetOperationTree()->grouped) ||
      rg::any_of(outer->Matches(), [](const SetOperationMatch& m) {
        return m.corresponding || m.by_name || !m.columns.empty();
      })) {
    return false;
  }
  bool all_all = true, all_distinct = true;
  vector<Stmt*> parts{outer};
  for (size_t i = 0; i < outer->UnionAll().size(); ++i) {
    const auto& br = outer->UnionAll()[i];
    if (!br) {
      return false;
    }
    const auto k = i < outer->SetOperationKinds().size()
                       ? outer->SetOperationKinds()[i]
                       : SetOperationKind::kUnionAll;
    all_all &= (k == SetOperationKind::kUnionAll);
    all_distinct &= (k == SetOperationKind::kUnion);
    parts.push_back(br.get());
  }
  if (!all_all && !all_distinct) {
    return false;
  }
  for (size_t i = 0; i < parts.size(); ++i) {
    const auto& p = *parts[i];
    const bool head = (i == 0);
    if (p.Sources().size() != 1 ||
        !IsSimpleBlock(p, false, false, head, head) ||
        (!head && !p.OrderBy().empty()) ||
        (p.GetSetOperationTree() &&
         (p.GetSetOperationTree()->grouped || !head)) ||
        !IsPlainTableSource(p.Sources().front(), true, false) ||
        !rg::all_of(p.SelectList(), [](const auto& it) {
          return IsSafeScalarItem(it.expression);
        })) {
      return false;
    }
  }
  const auto& hs = parts[0]->Sources().front();
  const auto& hl = parts[0]->SelectList();
  if (hl.empty()) {
    return false;
  }
  auto lists_eq = [](const auto& a, const auto& b, bool no_mods) {
    return rg::equal(a, b, [&](const auto& x, const auto& y) {
      return x.expression && y.expression &&
             (!no_mods || (!x.star_modifiers && !y.star_modifiers)) &&
             ExprAstEquals(x.expression, y.expression);
    });
  };
  for (size_t i = 1; i < parts.size(); ++i) {
    const auto& s = parts[i]->Sources().front();
    if (!IdEq(s.table, hs.table) ||
        !IdEq(SourceEffectiveName(s), SourceEffectiveName(hs)) ||
        !lists_eq(hl, parts[i]->SelectList(), false)) {
      return false;
    }
  }
  if (all_all) {
    auto tbl = ctx.GetTable(hs.table);
    if (!tbl.HasValue()) {
      return false;
    }
    const Schema& schema = tbl.Value()->GetSchema();
    const Str eff = SourceEffectiveName(hs);
    auto col_offset = [&](const CN& cn) -> int {
      if (!cn.schema.empty() && !IdEq(cn.schema, eff) &&
          !IdEq(cn.schema, hs.table)) {
        return -1;
      }
      return schema.Offset(CN("", cn.name));
    };
    auto is_comparable_scalar = [](const Column& col, const Value& v) -> bool {
      if (v.IsNull() || v.type != col.Type() ||
          v.IsUnsigned() != col.IsUnsigned()) {
        return false;
      }
      switch (col.Type()) {
        case VT::kInt64:
        case VT::kDouble:
        case VT::kVarChar:
        case VT::kBytes:
        case VT::kDate:
        case VT::kTimestamp:
        case VT::kDatetime:
        case VT::kTime:
        case VT::kNumeric:
          return true;
        default:
          return false;
      }
    };
    std::unordered_map<size_t, vector<optional<Value>>> by_col;
    for (const auto* p : parts) {
      if (ContainsParameterSlot(p->WhereClause())) {
        return false;
      }
      std::unordered_map<size_t, optional<Value>> cs;
      for (const auto& c : SplitConjuncts(p->WhereClause())) {
        const CN* cn = nullptr;
        BO op{};
        const Value* v = nullptr;
        if (MatchColConst(c, &cn, &op, &v) && op == BO::kEquals) {
          const int off = col_offset(*cn);
          if (off >= 0 && is_comparable_scalar(
                              schema.GetColumn(static_cast<size_t>(off)), *v)) {
            cs.emplace(static_cast<size_t>(off), *v);
          }
        } else if (c && c->Type() == TT::kUnaryExp &&
                   c->AsUnaryExpression().Op() == UO::kIsNull &&
                   IsCol(c->AsUnaryExpression().Child())) {
          const int off = col_offset(Col(c->AsUnaryExpression().Child()));
          if (off >= 0) {
            cs.emplace(static_cast<size_t>(off), nullopt);
          }
        }
      }
      for (const auto& [k, v] : cs) {
        by_col[k].push_back(v);
      }
    }
    const bool disjoint = rg::any_of(by_col, [&](const auto& kv) {
      const size_t off = kv.first;
      const auto& vs = kv.second;
      if (vs.size() != parts.size()) {
        return false;
      }
      const Column& col = schema.GetColumn(off);
      const Collation col_coll = CollationOf(col.GetCollation());
      for (size_t i = 0; i < vs.size(); ++i) {
        for (size_t j = i + 1; j < vs.size(); ++j) {
          if (!vs[i] || !vs[j]) {
            if (vs[i].has_value() == vs[j].has_value()) {
              return false;
            }
          } else {
            const Collation c_i = CollationOf(*vs[i]);
            const Collation c_j = CollationOf(*vs[j]);
            if ((c_i != Collation::kNone && c_i != col_coll) ||
                (c_j != Collation::kNone && c_j != col_coll)) {
              return false;
            }
            if (CompareUnderCollation(*vs[i], *vs[j], col_coll) == 0) {
              return false;
            }
          }
        }
      }
      return true;
    });
    if (!disjoint) {
      return false;
    }
  }
  Expr merged;
  for (auto* p : parts) {
    Expr w =
        p->WhereClause() ? p->WhereClause() : ConstantValueExp(Value(true));
    merged = merged ? BinExp(merged, BO::kOr, w) : w;
  }
  vector<vector<NE>> expanded;
  for (const auto* p : parts) {
    if (rg::none_of(p->SelectList(), [](const auto& it) {
          return IsStarColumn(it.expression);
        })) {
      expanded.push_back(p->SelectList());
      continue;
    }
    auto tbl = ctx.GetTable(p->Sources().front().table);
    if (!tbl.HasValue()) {
      return false;
    }
    auto ex = ExpandSingleTableStars(
        p->SelectList(), SourceEffectiveName(p->Sources().front()),
        p->Sources().front().table, tbl.Value()->GetSchema(), true);
    if (!ex) {
      return false;
    }
    expanded.push_back(std::move(*ex));
  }
  if (expanded[0].empty()) {
    return false;
  }
  for (size_t i = 1; i < expanded.size(); ++i) {
    if (!lists_eq(expanded[0], expanded[i], true)) {
      return false;
    }
  }
  auto ord = outer->OrderBy();
  bool ord_changed = false;
  for (auto& term : ord) {
    if (!term.expression || term.expression->Type() != TT::kConstantValue) {
      continue;
    }
    const Value& v = term.expression->AsConstantValue().GetValue();
    if (v.type != VT::kInt64 || v.IsNull()) {
      continue;
    }
    if (v.value.int_value < 1) {
      return false;
    }
    const auto idx = static_cast<size_t>(v.value.int_value);
    if (idx > expanded[0].size() || !expanded[0][idx - 1].expression ||
        ContainsStar(expanded[0][idx - 1].expression)) {
      return false;
    }
    term.expression = expanded[0][idx - 1].expression;
    ord_changed = true;
  }
  for (size_t i = 0; i < parts.size(); ++i) {
    parts[i]->SetSelectList(std::move(expanded[i]));
  }
  if (ord_changed) {
    outer->SetOrderBy(std::move(ord));
  }
  outer->SetWhereClause(std::move(merged));
  outer->ClearUnionAll();
  outer->SetSetOperationTree(nullptr);
  outer->ClearUnionDistinct();
  if (all_distinct) {
    outer->SetDistinct(true);
  }
  return true;
}

bool DecorrelateSingleTableLaterals(Stmt* outer, Txn& ctx) {
  if ((outer == nullptr) || rg::any_of(outer->SelectList(), [](const auto& i) {
        return ContainsStar(i.expression);
      })) {
    return false;
  }
  bool changed = false;
  for (size_t idx = 0; idx < outer->Sources().size(); ++idx) {
    auto sources = outer->Sources();
    auto site = sources[idx];
    if (!site.query || !site.is_lateral || !site.using_columns.empty() ||
        site.unnest || site.sample || site.from_nested_join ||
        site.alias.empty() ||
        (!IsInnerOrCross(site.join_type) && site.join_type != JT::kLeft)) {
      continue;
    }
    const auto& inner = site.query;
    if (inner->Sources().size() != 1 || !IsSimpleBlock(*inner) ||
        inner->SelectList().empty()) {
      continue;
    }
    const auto& base = inner->Sources()[0];
    if (!IsPlainTableSource(base, false, false) ||
        outer->IsRecursiveWith(base.table)) {
      continue;
    }
    auto tbl = ctx.GetTable(base.table);
    if (!tbl.HasValue()) {
      continue;
    }
    const Schema& bschema = tbl.Value()->GetSchema();
    const Str ialias = SourceEffectiveName(base);
    if (!rg::all_of(inner->SelectList(), [](const auto& i) {
          return !i.name.empty() && IsSafeScalarItem(i.expression) &&
                 !ContainsStar(i.expression);
        })) {
      continue;
    }
    StrSet outer_ids;
    for (size_t j = 0; j < idx; ++j) {
      AddSrcNames(sources[j], &outer_ids, false);
    }
    auto is_in = [&](const CN& c) {
      return c.schema.empty()
                 ? bschema.Offset(CN("", c.name)) >= 0
                 : (IdEq(c.schema, ialias) || IdEq(c.schema, base.table));
    };
    auto is_out = [&](const CN& c) {
      return !c.schema.empty() && rg::any_of(outer_ids, [&](const Str& id) {
        return IdEq(c.schema, id);
      });
    };
    vector<std::pair<Expr, Str>> corrs;
    ExprVec rem;
    bool ok = true;
    for (const auto& conj : SplitConjuncts(inner->WhereClause())) {
      if (!conj) {
        continue;
      }
      if (rg::any_of(conj->TouchedColumns(),
                     [&](const auto& c) { return is_in(c) && is_out(c); })) {
        ok = false;
        break;
      }
      if (conj->Type() == TT::kBinaryExp &&
          conj->AsBinaryExpression().Op() == BO::kEquals &&
          IsCol(conj->AsBinaryExpression().Left()) &&
          IsCol(conj->AsBinaryExpression().Right())) {
        const auto& b = conj->AsBinaryExpression();
        const auto &lc = Col(b.Left()), &rc = Col(b.Right());
        if (is_in(lc) && is_out(rc)) {
          corrs.emplace_back(b.Right(), lc.name);
          continue;
        }
        if (is_in(rc) && is_out(lc)) {
          corrs.emplace_back(b.Left(), rc.name);
          continue;
        }
        if (!is_in(lc) || !is_in(rc)) {
          ok = false;
          break;
        }
        rem.push_back(conj);
        continue;
      }
      if (!DerivedExpressionIsImmutable(conj) ||
          !rg::all_of(conj->TouchedColumns(), is_in)) {
        ok = false;
        break;
      }
      rem.push_back(conj);
    }
    auto touches_outer = [&](const Expr& e) {
      return e && rg::any_of(e->TouchedColumns(), [&](const auto& c) {
               return c.name != "*" && !is_in(c);
             });
    };
    if (!ok || corrs.empty() ||
        rg::any_of(
            inner->SelectList(),
            [&](const auto& i) { return touches_outer(i.expression); }) ||
        rg::any_of(inner->OrderBy(), [&](const auto& t) {
          return touches_outer(t.expression);
        })) {
      continue;
    }
    auto new_inner = make_shared<Stmt>(*inner);
    auto ext = new_inner->SelectList();
    bool appended = false;
    for (const auto& [_, in_name] : corrs) {
      bool proj = false;
      for (const auto& it : ext) {
        if (!IdEq(it.name, in_name)) {
          continue;
        }
        if (!IsCol(it.expression) || !is_in(Col(it.expression)) ||
            !IdEq(Col(it.expression).name, in_name)) {
          ok = false;
          break;
        }
        proj = true;
        break;
      }
      if (!ok) {
        break;
      }
      if (!proj) {
        appended = true;
        ext.emplace_back(in_name, ColExp(ialias, in_name));
      }
    }
    if (!ok) {
      continue;
    }
    new_inner->SetSelectList(std::move(ext));
    new_inner->SetWhereClause(rem.empty() ? Expr{} : CombineConjuncts(rem));
    Expr on;
    for (const auto& [oe, in_name] : corrs) {
      on = AndExpr(std::move(on),
                   BinExp(oe, BO::kEquals, ColExp(site.alias, in_name)));
    }
    const Stmt saved = *outer;
    site.join_condition = AndExpr(site.join_condition, std::move(on));
    site.query = std::move(new_inner);
    site.is_lateral = false;
    if (site.join_type == JT::kCross) {
      site.join_type = JT::kInner;
    }
    sources[idx] = std::move(site);
    outer->SetSources(std::move(sources));
    if (!FlattenOneDerivedSource(outer, idx, ctx) && appended) {
      *outer = saved;
      continue;
    }
    changed = true;
  }
  return changed;
}

namespace {
bool FusableAgg(const AggregateExpression& a) {
  const auto t = a.GetType();
  if (!In(t, AT::kCount, AT::kSum, AT::kAvg, AT::kMin, AT::kMax) ||
      a.Having() != AggregateHavingModifier::kNone || a.HavingCondition() ||
      a.HasWhereFilter() || !a.InnerOrderBy().empty() || a.InnerLimit() ||
      !a.TrailingArgs().empty() || a.SecondaryArg() || a.IgnoreNulls() ||
      a.GetPartialMode() != PartialAggMode::kNone || !a.Child()) {
    return false;
  }
  return IsStarColumn(a.Child()) ? (t == AT::kCount && !a.Distinct())
                                 : (DerivedExpressionIsImmutable(a.Child()) &&
                                    !ContainsQueryExpression(a.Child()));
}
bool HavingLiftSafe(const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return true;
  }
  if (e->Type() == TT::kAggregateExp) {
    return FusableAgg(e->AsAggregateExpression());
  }
  if (ContainsQueryExpression(e) ||
      (e->Type() == TT::kFunctionCallExp &&
       GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) !=
           Volatility::kImmutable)) {
    return false;
  }
  return rg::all_of(ExpressionChildren(e), HavingLiftSafe);
}
bool FusableSiblingBody(const Stmt& q) {
  if (q.Sources().size() != 1 || q.GroupBy().empty() || !q.OrderBy().empty() ||
      !IsSimpleBlock(q, true, true) ||
      !IsPlainTableSource(q.Sources()[0], true) ||
      (q.WhereClause() && (!DerivedExpressionIsImmutable(q.WhereClause()) ||
                           rd::ContainsAggregate(q.WhereClause()))) ||
      !rg::all_of(q.GroupBy(), IsSafeScalarItem) ||
      !HavingLiftSafe(q.Having())) {
    return false;
  }
  return rg::all_of(q.SelectList(), [&](const NE& it) {
    if (it.name.empty() || !it.expression || IsStarColumn(it.expression) ||
        ContainsQueryExpression(it.expression)) {
      return false;
    }
    if (rg::any_of(q.GroupBy(), [&](const Expr& k) {
          return ExprAstEquals(k, it.expression);
        })) {
      return true;
    }
    return it.expression->Type() == TT::kAggregateExp &&
           FusableAgg(it.expression->AsAggregateExpression());
  });
}
struct FuseMember {
  size_t index{0};
  Str alias;
  StmtPtr body;
  std::unordered_map<Str, Str> out_map;
  vector<std::pair<Expr, Str>> agg_map;
};
const Str* FindAgg(const vector<std::pair<Expr, Str>>& m, const Expr& e) {
  for (const auto& [k, v] : m) {
    if (ExprAstEquals(k, e)) {
      return &v;
    }
  }
  return nullptr;
}
optional<Expr> RebindFused(const Expr& expr, const FuseMember& m,
                           const Str& falias, bool bare, bool map_aggs) {
  return TryMapExpression(
      expr, Always, [&](const Expr& e, bool* stop) -> optional<Expr> {
        if (e->Type() == TT::kAggregateExp) {
          *stop = true;
          if (!map_aggs) {
            return e;
          }
          const auto* fn = FindAgg(m.agg_map, e);
          return fn ? optional<Expr>(ColExp(falias, *fn)) : nullopt;
        }
        if (!IsCol(e)) {
          return e;
        }
        const auto& c = Col(e);
        if (c.name == "*") {
          return nullopt;
        }
        if ((!c.schema.empty() && IdEq(c.schema, m.alias)) ||
            (c.schema.empty() && bare)) {
          auto it = m.out_map.find(Low(c.name));
          return it == m.out_map.end()
                     ? nullopt
                     : optional<Expr>(ColExp(falias, it->second));
        }
        return (bare && !c.schema.empty()) ? nullopt : optional<Expr>(e);
      });
}
}  // namespace

size_t FuseSiblingDerivedAggregates(Stmt* outer) {
  if (const char* h = platform::GetEnv("TINYLAMB_FUSE_SIBLING_AGG");
      (h != nullptr) && SV(h) == "0") {
    return 0;
  }
  if ((outer == nullptr) || outer->Sources().size() < 2 || IsSetOp(*outer)) {
    return 0;
  }
  if (rg::any_of(outer->Sources(), [](const Src& s) {
        return s.from_nested_join || !s.using_columns.empty() || s.is_lateral;
      })) {
    return 0;
  }
  std::unordered_map<Str, vector<FuseMember>> cands;
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    const auto& s = outer->Sources()[i];
    if (!s.query || s.alias.empty() || !IsInnerOrCross(s.join_type) ||
        !FusableSiblingBody(*s.query)) {
      continue;
    }
    const auto& b = *s.query;
    Str sig = b.Sources()[0].table + '\x1f' + b.Sources()[0].alias + '\x1f';
    for (const auto& k : b.GroupBy()) {
      const Str t = k->ToString();
      sig += to_string(t.size()) + ':' + t;
    }
    cands[std::move(sig)].push_back({i, s.alias, s.query, {}, {}});
  }
  vector<FuseMember>* grp = nullptr;
  for (auto& [_, ms] : cands) {
    if (ms.size() >= 2 && ((grp == nullptr) || ms[0].index < (*grp)[0].index)) {
      grp = &ms;
    }
  }
  if (grp == nullptr) {
    return 0;
  }
  auto& members = *grp;
  const auto& rep = members.front();
  const size_t last_mem_idx = members.back().index;
  // Refuse intervening outer joins between fused siblings, and any subsequent
  // RIGHT/FULL JOIN that would be turned into an INNER JOIN by lifting
  // member ON/HAVING/witness predicates into the outer WHERE clause.
  for (size_t i = rep.index + 1; i < outer->Sources().size(); ++i) {
    const JT jt = outer->Sources()[i].join_type;
    if (i < last_mem_idx && !IsInnerOrCross(jt)) {
      return 0;
    }
    if (jt == JT::kRight || jt == JT::kFull) {
      return 0;
    }
  }
  const auto& rkeys = rep.body->GroupBy();
  auto projects_key = [](const FuseMember& m, SV out, SV kc) {
    return rg::any_of(m.body->SelectList(), [&](const auto& it) {
      if (!IsCol(it.expression)) {
        return false;
      }
      const auto& ic = Col(it.expression);
      return IdEq(it.name.empty() ? ic.name : it.name, out) &&
             IdEq(ic.name, kc);
    });
  };
  for (size_t a = 0; a < members.size(); ++a) {
    for (size_t b = a + 1; b < members.size(); ++b) {
      if (IdEq(members[a].alias, members[b].alias)) {
        return 0;
      }
    }
    if (a == 0) {
      continue;
    }
    const auto& mem = members[a];
    auto on_c = SplitConjuncts(outer->Sources()[mem.index].join_condition);
    auto wh_c = SplitConjuncts(outer->WhereClause());
    for (const auto& k : mem.body->GroupBy()) {
      if (!IsCol(k)) {
        return 0;
      }
      const auto& kn = Col(k).name;
      auto binds = [&](const Expr& e) {
        if (!e || e->Type() != TT::kBinaryExp ||
            e->AsBinaryExpression().Op() != BO::kEquals) {
          return false;
        }
        const auto& eq = e->AsBinaryExpression();
        if (!IsCol(eq.Left()) || !IsCol(eq.Right())) {
          return false;
        }
        const auto &l = Col(eq.Left()), &r = Col(eq.Right());
        return (IdEq(l.schema, rep.alias) && IdEq(r.schema, mem.alias) &&
                projects_key(rep, l.name, kn) &&
                projects_key(mem, r.name, kn)) ||
               (IdEq(l.schema, mem.alias) && IdEq(r.schema, rep.alias) &&
                projects_key(mem, l.name, kn) && projects_key(rep, r.name, kn));
      };
      if (rg::none_of(on_c, binds) && rg::none_of(wh_c, binds)) {
        return 0;
      }
    }
  }
  Str falias = "__fagg" + to_string(rep.index);
  while (rg::any_of(outer->Sources(), [&](const Src& s) {
    return IdEq(SourceEffectiveName(s), falias);
  })) {
    falias.push_back('_');
  }
  StrSet forbidden;
  for (size_t mi = 0; mi < members.size(); ++mi) {
    auto& m = members[mi];
    size_t slot = 0;
    const auto& mkeys = m.body->GroupBy();
    for (const auto& it : m.body->SelectList()) {
      const Str low = Low(it.name);
      forbidden.insert(low);
      auto kit = rg::find_if(mkeys, [&](const Expr& k) {
        return ExprAstEquals(k, it.expression);
      });
      if (kit != mkeys.end()) {
        m.out_map[low] = "__fk" + to_string(kit - mkeys.begin());
      } else {
        Str fn = "__fa" + to_string(mi) + "_" + to_string(slot++);
        m.agg_map.emplace_back(it.expression, fn);
        m.out_map[low] = std::move(fn);
      }
    }
    auto collect = [&](auto& self, const Expr& e) -> void {
      if (!e) {
        return;
      }
      if (e->Type() == TT::kAggregateExp) {
        if (!FindAgg(m.agg_map, e)) {
          m.agg_map.emplace_back(
              e, "__fa" + to_string(mi) + "_" + to_string(slot++));
        }
        return;
      }
      for (const auto& c : ExpressionChildren(e)) {
        self(self, c);
      }
    };
    collect(collect, m.body->Having());
  }
  auto unsafe = [&](const Expr& e) {
    return AnyExpressionNode(e, [&](const Expr& n) {
      return n->Type() == TT::kQueryExp ||
             (IsCol(n) && Col(n).name != "*" && Col(n).schema.empty() &&
              forbidden.contains(Low(Col(n).name)));
    });
  };
  bool bad = rg::any_of(outer->SelectList(), [](const auto& it) {
    return IsStarColumn(it.expression);
  });
  VisitStatementClauses(*outer, [&](const Expr& e) { bad = bad || unsafe(e); });
  for (const auto& s : outer->Sources()) {
    bad = bad || unsafe(s.join_condition);
  }
  for (const auto& d : outer->DistinctOn()) {
    bad = bad || rg::any_of(members, [&](const FuseMember& m) {
            return RefsQualifier(d, m.alias);
          });
  }
  if (bad) {
    return 0;
  }
  vector<NE> fused_list;
  fused_list.reserve(rkeys.size());
  for (size_t k = 0; k < rkeys.size(); ++k) {
    fused_list.emplace_back("__fk" + to_string(k), rkeys[k]);
  }
  ExprVec appended;
  Expr inner_having;
  for (const auto& m : members) {
    const Expr& mw = m.body->WhereClause();
    for (const auto& [ae, fn] : m.agg_map) {
      if (mw) {
        const auto& a = ae->AsAggregateExpression();
        Expr br = IsStarColumn(a.Child()) ? ConstantValueExp(Value(int64_t{1}))
                                          : a.Child();
        fused_list.emplace_back(
            fn, make_shared<AggregateExpression>(
                    a.GetType(), CaseExpressionExp({{mw, br}}, nullptr),
                    a.Distinct()));
      } else {
        fused_list.emplace_back(fn, ae);
      }
    }
    optional<Str> witness_name;
    if (mw) {
      Str fw = "__fw" + to_string(m.index);
      fused_list.emplace_back(
          fw, AggregateExpressionExp(
                  AT::kCount,
                  CaseExpressionExp({{mw, ConstantValueExp(Value(int64_t{1}))}},
                                    nullptr)));
      auto gt0 = [&](const Str& q) {
        return BinExp(ColExp(q, fw), BO::kGreaterThan,
                      ConstantValueExp(Value(int64_t{0})));
      };
      // Emit the witness guard BEFORE the member's HAVING so groups absent
      // from this filtered member are filtered out first.
      appended.push_back(gt0(falias));
      inner_having = AndExpr(std::move(inner_having), gt0(""));
      witness_name = std::move(fw);
    }
    if (m.body->Having()) {
      auto guard_having = [&](Expr pred, const Str& q) -> Expr {
        if (!witness_name.has_value()) {
          return pred;
        }
        // Wrap in CASE so downstream AND-conjunct reordering can never
        // evaluate e.g. `10 / COUNT(*)` when `__fw == 0`.
        Expr gt0 = BinExp(ColExp(q, *witness_name), BO::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0})));
        return CaseExpressionExp({{std::move(gt0), std::move(pred)}},
                                 ConstantValueExp(Value(false)));
      };
      auto lifted = RebindFused(m.body->Having(), m, falias, true, true);
      if (!lifted) {
        return 0;
      }
      appended.push_back(guard_having(std::move(*lifted), falias));
      if (auto il = RebindFused(m.body->Having(), m, "", true, true)) {
        inner_having =
            AndExpr(std::move(inner_having), guard_having(std::move(*il), ""));
      }
    }
  }
  auto rebind_all = [&](const Expr& e, bool map_aggs) -> optional<Expr> {
    optional<Expr> cur = e;
    for (const auto& m : members) {
      if (!cur || !*cur) {
        break;
      }
      cur = RebindFused(*cur, m, falias, false, map_aggs);
    }
    return cur;
  };
  auto rb = [&](const Expr& e) { return rebind_all(e, false); };
  auto is_mem = [&](size_t i) {
    return rg::any_of(members, [i](const auto& m) { return m.index == i; });
  };
  Expr rep_cond;
  for (const auto& m : members) {
    const auto& jc = outer->Sources()[m.index].join_condition;
    if (!jc) {
      continue;
    }
    auto r = rebind_all(jc, true);
    if (!r) {
      return 0;
    }
    // Only the representative's own ON condition is guaranteed to reference
    // solely sources in scope at `rep.index`; later members' ON conditions may
    // reference intervening tables and belong in the outer WHERE clause.
    if (rep.index != 0 && m.index == rep.index) {
      rep_cond = AndExpr(std::move(rep_cond), std::move(*r));
    } else {
      appended.push_back(std::move(*r));
    }
  }
  ExprVec kept_conds(outer->Sources().size());
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    if (is_mem(i) || !outer->Sources()[i].join_condition) {
      continue;
    }
    auto r = rb(outer->Sources()[i].join_condition);
    if (!r) {
      return 0;
    }
    kept_conds[i] = std::move(*r);
  }
  auto clauses = MapClauses(*outer, rb, true, false);
  if (!clauses.ok) {
    return 0;
  }
  auto ro = outer->OrderBy();
  for (auto& term : ro) {
    if (!term.expression) {
      continue;
    }
    if (rg::any_of(members, [&](const FuseMember& m) {
          return RefsQualifier(term.expression, m.alias);
        })) {
      auto it = rg::find_if(outer->SelectList(), [&](const auto& si) {
        return si.expression && ExprAstEquals(si.expression, term.expression);
      });
      if (it == outer->SelectList().end() || it->name.empty()) {
        return 0;
      }
      term.expression = ColExp("", it->name);
    } else {
      auto r = rb(term.expression);
      if (!r) {
        return 0;
      }
      term.expression = std::move(*r);
    }
  }
  ExprVec unique_wheres;
  bool all_have_where = !members.empty();
  for (const auto& m : members) {
    const Expr& mw = m.body->WhereClause();
    if (!mw) {
      all_have_where = false;
      unique_wheres.clear();
      break;
    }
    if (rg::none_of(unique_wheres,
                    [&](const Expr& w) { return ExprAstEquals(w, mw); })) {
      unique_wheres.push_back(mw);
    }
  }
  Expr fused_where;
  if (all_have_where) {
    for (const Expr& w : unique_wheres) {
      fused_where =
          fused_where ? BinExp(std::move(fused_where), BO::kOr, w) : w;
    }
  }
  // Clone before mutating so shared SelectStatement pointers (e.g. template
  // cache or sibling AST references) are never modified in place.
  auto fused_body = make_shared<Stmt>(*rep.body);
  fused_body->SetSelectList(std::move(fused_list));
  fused_body->SetWhereClause(all_have_where ? std::move(fused_where) : nullptr);
  fused_body->SetHaving(std::move(inner_having));
  vector<Src> sources;
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    const auto& s = outer->Sources()[i];
    if (i == rep.index) {
      sources.emplace_back("", falias, std::move(fused_body), s.join_type,
                           rep_cond);
    } else if (!is_mem(i)) {
      Src kept = s;
      kept.join_condition = kept_conds[i];
      sources.push_back(std::move(kept));
    }
  }
  outer->SetSources(std::move(sources));
  for (auto& c : appended) {
    clauses.where = AndExpr(std::move(clauses.where), std::move(c));
  }
  ApplyClauses(outer, std::move(clauses), true, false);
  outer->SetOrderBy(std::move(ro));
  return 1;
}

bool FlattenDerivedSources(Stmt* outer, Txn& ctx, const LiftedCtes* lifted) {
  if ((outer == nullptr) || (!outer->WithQueries().empty() &&
                             ((lifted == nullptr) || !lifted->fully_covered))) {
    return false;
  }
  bool changed = false;
  for (const auto& s : outer->Sources()) {
    if (s.query && FlattenDerivedSources(s.query.get(), ctx, lifted)) {
      changed = true;
    }
  }
  if (outer->WithTies()) {
    return changed;
  }
  if (outer->Sources().size() == 1 && outer->Sources()[0].query &&
      FlattenGroupedDerivedJoinCore(outer)) {
    return true;
  }
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    if (outer->Sources()[i].query && FlattenOneDerivedSource(outer, i, ctx)) {
      changed = true;
    }
  }
  return changed;
}

namespace {
bool ReduceGroupByFdOne(Stmt* s, Txn& ctx, const CteMap& ctes) {
  if ((s == nullptr) || s->GroupBy().size() < 2 || s->IsGroupAll() ||
      s->HasDistinctOn() || s->WithTies()) {
    return false;
  }
  for (const Src& src : s->Sources()) {
    if (!src.table.empty() && !src.query && !src.unnest &&
        (rg::any_of(
             ctes, [&](const auto& kv) { return IdEq(kv.first, src.table); }) ||
         rg::any_of(s->WithQueries(), [&](const auto& kv) {
           return IdEq(kv.first, src.table);
         }))) {
      return false;
    }
  }
  vector<std::shared_ptr<Table>> holders;
  vector<GroupingRelation> rels;
  if (!CollectPlainBaseRelations(*s, ctx, true, true, &holders, &rels)) {
    return false;
  }
  auto is_pk = [](const Column* cd) {
    return cd != nullptr &&
           cd->GetConstraint().ctype == Constraint::kPrimaryKey;
  };
  vector<std::pair<Str, Str>> keys;
  vector<bool> key_pk;
  StrSet certified;
  for (const auto& k : s->GroupBy()) {
    if (!IsCol(k)) {
      return false;
    }
    CN resolved;
    const Column* cd = nullptr;
    if (!ResolveGroupingColumn(rels, Col(k), nullptr, &resolved, &cd)) {
      return false;
    }
    const bool pk = is_pk(cd);
    if (pk) {
      certified.insert(resolved.schema);
    }
    keys.emplace_back(std::move(resolved.schema), std::move(resolved.name));
    key_pk.push_back(pk);
  }
  if (certified.empty()) {
    return false;
  }
  const auto& orig_ords = s->GroupByOrdinals();
  ExprVec reduced;
  vector<size_t> reduced_ords;
  vector<std::pair<Str, Str>> kept;
  vector<std::pair<Str, Str>> dropped;
  for (size_t i = 0; i < keys.size(); ++i) {
    if (certified.contains(keys[i].first) && !key_pk[i]) {
      dropped.push_back(keys[i]);
      continue;
    }
    kept.push_back(keys[i]);
    reduced.push_back(s->GroupBy()[i]);
    if (!orig_ords.empty()) {
      reduced_ords.push_back(i < orig_ords.size() ? orig_ords[i] : 0);
    }
  }
  if (reduced.empty() || dropped.empty()) {
    return false;
  }
  const auto in_list = [](const vector<std::pair<Str, Str>>& list,
                          const CN& r) {
    return rg::any_of(list, [&](const auto& p) {
      return p.first == r.schema && IdEq(p.second, r.name);
    });
  };
  const auto aliases = CollectSelectAliases(*s);
  auto functional = [&](auto& self, const Expr& e) -> bool {
    if (!e || e->Type() == TT::kAggregateExp) {
      return true;
    }
    if (In(e->Type(), TT::kWindowFunctionExp, TT::kQueryExp)) {
      return false;
    }
    if (IsCol(e)) {
      CN r;
      if (!ResolveGroupingColumn(rels, Col(e), nullptr, &r)) {
        return false;
      }
      // Only accept columns that were in the original GROUP BY so invalid
      // ungrouped columns are still caught by grouped-select validation.
      return in_list(kept, r) || in_list(dropped, r);
    }
    return rg::all_of(ExpressionChildren(e),
                      [&](const Expr& c) { return self(self, c); });
  };
  auto check = [&](const Expr& e) {
    return functional(functional, SubstituteSelectAliases(e, aliases, false));
  };
  if (!rg::all_of(s->SelectList(),
                  [&](const auto& i) {
                    return functional(functional, i.expression);
                  }) ||
      !check(s->Having()) || (s->Qualify() && !check(s->Qualify())) ||
      !rg::all_of(s->OrderBy(),
                  [&](const auto& o) { return check(o.expression); })) {
    return false;
  }
  // Wrap dropped FD-dependent column references (outside aggregates) in
  // ANY_VALUE(col) so downstream single-Memo OptimizeGrouping can bind them
  // instead of falling back to BindGroupedTail.
  auto sel = s->SelectList();
  const auto unique_alias = [&](SV name) {
    return rg::count_if(sel, [&](const NE& it) {
             return !it.name.empty() && IdEq(it.name, name);
           }) == 1;
  };
  auto wrap = [&](const auto& self, const Expr& e, bool preserve_alias,
                  bool schema_first) -> Expr {
    if (!e || e->Type() == TT::kAggregateExp ||
        In(e->Type(), TT::kWindowFunctionExp, TT::kQueryExp)) {
      return e;
    }
    if (IsCol(e)) {
      const CN& c = Col(e);
      if (preserve_alias && !schema_first && c.schema.empty() &&
          unique_alias(c.name)) {
        return e;
      }
      CN r;
      if (ResolveGroupingColumn(rels, c, nullptr, &r) && in_list(dropped, r) &&
          !in_list(kept, r)) {
        return AggregateExpressionExp(AT::kAnyValue, e);
      }
      return e;
    }
    ExprVec ch = ExpressionChildren(e);
    bool changed = false;
    for (Expr& child : ch) {
      Expr next = self(self, child, preserve_alias, schema_first);
      if (next.get() != child.get()) {
        child = std::move(next);
        changed = true;
      }
    }
    return changed ? WithExpressionChildren(e, std::move(ch)) : e;
  };
  for (NE& item : sel) {
    if (!item.expression) {
      continue;
    }
    const bool was_bare_col = IsCol(item.expression);
    const Str col_name = was_bare_col ? Col(item.expression).name : Str{};
    Expr wrapped = wrap(wrap, item.expression, false, false);
    if (wrapped.get() != item.expression.get()) {
      if (item.name.empty() && was_bare_col) {
        item.name = col_name;
      }
      item.expression = std::move(wrapped);
    }
  }
  if (s->Having()) {
    s->SetHaving(wrap(wrap, s->Having(), true, true));
  }
  if (s->Qualify()) {
    s->SetQualify(wrap(wrap, s->Qualify(), true, true));
  }
  if (!s->OrderBy().empty()) {
    auto ord = s->OrderBy();
    for (auto& term : ord) {
      if (!term.expression) {
        continue;
      }
      const bool is_ord = term.ordinal_resolved && term.resolved_ordinal > 0;
      term.expression = wrap(wrap, term.expression, /*preserve_alias=*/!is_ord,
                             /*schema_first=*/false);
    }
    s->SetOrderBy(std::move(ord));
  }
  s->SetSelectList(std::move(sel));
  s->SetGroupBy(std::move(reduced));
  if (!orig_ords.empty()) {
    s->SetGroupByOrdinals(std::move(reduced_ords));
  }
  return true;
}

template <typename LeafFn>
bool WalkScopedLeaves(  // NOLINT(misc-no-recursion)
    Stmt* s, const CteMap& enc, std::unordered_set<Stmt*>* vis,
    LeafFn&& on_leaf) {
  if (s == nullptr) {
    return false;
  }
  bool ch = false;
  CteMap active = enc;
  const bool set_op = IsSetOp(*s);
  for (const auto& [n, b] : s->WithQueries()) {
    if (!s->IsRecursiveWith(n) && b) {
      if (set_op) {
        ch |= WalkScopedLeaves(b.get(), active, vis, on_leaf);
      }
      active[n] = b;
    }
  }
  return VisitSetOpLeavesAndSync(
             s, vis,
             [&](Stmt* leaf) {
               bool lc = false;
               CteMap ctes = active;
               for (const auto& [n, b] : leaf->WithQueries()) {
                 if (!leaf->IsRecursiveWith(n) && b) {
                   lc |= WalkScopedLeaves(b.get(), ctes, vis, on_leaf);
                   ctes[n] = b;
                 }
               }
               for (const auto& src : leaf->Sources()) {
                 if (src.query && !src.is_lateral) {
                   lc |= WalkScopedLeaves(src.query.get(), ctes, vis, on_leaf);
                 }
               }
               return on_leaf(leaf, ctes) || lc;
             }) ||
         ch;
}

template <typename Vec, typename Fn>
bool RewriteExprFieldVec(Vec vec, Fn&& fn, auto setter) {
  bool ch = false;
  for (auto& item : vec) {
    if (item.expression) {
      item.expression = fn(item.expression, &ch);
    }
  }
  if (ch) {
    setter(std::move(vec));
  }
  return ch;
}
}  // namespace

bool ReduceGroupByFunctionalDependencies(Stmt* select, Txn& ctx) {
  std::unordered_set<Stmt*> visited;
  return WalkScopedLeaves(select, {}, &visited,
                          [&](Stmt* leaf, const CteMap& ctes) {
                            return ReduceGroupByFdOne(leaf, ctx, ctes);
                          });
}

bool StripIdempotentDistinctAggregates(Stmt* s) {  // NOLINT(misc-no-recursion)
  if (s == nullptr) {
    return false;
  }
  bool ch = false;
  ForEachDirectChildStatement(*s, true, [&](const Stmt& c) {
    ch |= StripIdempotentDistinctAggregates(const_cast<Stmt*>(&c));
  });
  auto strip = [](const Expr& expr, bool* out_ch) {
    return MapExpression(
        expr,
        [](const Expr& e) {
          return !In(e->Type(), TT::kAggregateExp, TT::kWindowFunctionExp,
                     TT::kQueryExp);
        },
        [&](const Expr& e) -> Expr {
          if (e->Type() != TT::kAggregateExp) {
            return e;
          }
          const auto& a = e->AsAggregateExpression();
          const auto t = a.GetType();
          if (!a.Distinct() || a.NeedsGroupContext() ||
              !In(t, AT::kMin, AT::kMax, AT::kLogicalAnd, AT::kLogicalOr,
                  AT::kBitAnd, AT::kBitOr)) {
            return e;
          }
          auto cp = make_shared<AggregateExpression>(t, a.Child(), false);
          cp->SetNullHandling(a.GetNullHandling());
          if (a.Having() != AggregateHavingModifier::kNone) {
            cp->SetHaving(a.Having(), a.HavingCondition());
          }
          cp->SetInnerOrderBy(a.InnerOrderBy());
          cp->SetInnerLimit(a.InnerLimit());
          cp->SetSecondaryArg(a.SecondaryArg());
          cp->SetTrailingArgs(a.TrailingArgs());
          if (a.HasWhereFilter()) {
            cp->SetWhereFilter(a.WhereFilter());
          }
          cp->SetArrayElementSqlType(a.ArrayElementSqlType());
          cp->SetPartialMode(a.GetPartialMode());
          cp->SetInnerGroupBy(a.InnerGroupBy());
          *out_ch = true;
          return cp;
        });
  };
  ch |= RewriteExprFieldVec(s->SelectList(), strip,
                            [&](auto v) { s->SetSelectList(std::move(v)); });
  if (s->Having()) {
    bool hc = false;
    Expr h = strip(s->Having(), &hc);
    if (hc) {
      s->SetHaving(std::move(h));
      ch = true;
    }
  }
  return RewriteExprFieldVec(s->OrderBy(), strip,
                             [&](auto v) { s->SetOrderBy(std::move(v)); }) ||
         ch;
}

bool PushHavingExtremumBounds(Stmt* s, Txn& ctx) {
  if ((s == nullptr) || !s->Having() || IsSetOp(*s) || s->Qualify() ||
      s->HasDistinctOn() || ContainsQueryExpression(s->Having())) {
    return false;
  }
  for (size_t i = 1; i < s->Sources().size(); ++i) {
    if (In(s->Sources()[i].join_type, JT::kRight, JT::kFull)) {
      return false;
    }
  }
  vector<std::shared_ptr<Table>> holders;
  vector<GroupingRelation> rels;
  if (!CollectPlainBaseRelations(*s, ctx, false, true, &holders, &rels)) {
    return false;
  }
  auto resolve_col = [&](const CN& raw, CN* out, VT* ty = nullptr) {
    const Column* cd = nullptr;
    if (!ResolveGroupingColumn(rels, raw, nullptr, out, &cd)) {
      return false;
    }
    if (ty != nullptr) {
      *ty = cd->Type();
    }
    return true;
  };
  const auto aliases = CollectSelectAliases(*s);
  auto sub = [&](const Expr& e) {
    return SubstituteSelectAliases(e, aliases, true);
  };
  bool ok = true;
  vector<const AggregateExpression*> aggs;
  auto collect = [&](auto& self, const Expr& e) -> void {
    if (!e || !ok) {
      return;
    }
    if (In(e->Type(), TT::kWindowFunctionExp, TT::kQueryExp)) {
      ok = false;
    } else if (e->Type() == TT::kAggregateExp) {
      aggs.push_back(&e->AsAggregateExpression());
    } else {
      for (const auto& c : ExpressionChildren(e)) {
        self(self, c);
      }
    }
  };
  const Expr rh = sub(s->Having());
  for (const auto& it : s->SelectList()) {
    collect(collect, it.expression);
  }
  collect(collect, rh);
  for (const auto& t : s->OrderBy()) {
    collect(collect, sub(t.expression));
  }
  if (!ok || aggs.empty()) {
    return false;
  }
  std::unordered_set<CN> gcols;
  if (!s->IsGroupAll()) {
    for (const auto& gk : s->GroupBy()) {
      Expr rg_expr = sub(gk);
      CN cn;
      if (!IsCol(rg_expr) || !resolve_col(Col(rg_expr), &cn)) {
        return false;
      }
      gcols.insert(std::move(cn));
    }
  }
  auto grouped_ok = [&](auto& self, const Expr& e) -> bool {
    if (!e || e->Type() == TT::kAggregateExp) {
      return true;
    }
    if (IsCol(e)) {
      CN cn;
      return resolve_col(Col(e), &cn) && gcols.contains(cn);
    }
    return rg::all_of(ExpressionChildren(e),
                      [&](const Expr& c) { return self(self, c); });
  };
  if (!grouped_ok(grouped_ok, rh) ||
      !rg::all_of(s->SelectList(),
                  [&](const auto& i) {
                    return grouped_ok(grouped_ok, i.expression);
                  }) ||
      !rg::all_of(s->OrderBy(), [&](const auto& t) {
        return grouped_ok(grouped_ok, sub(t.expression));
      })) {
    return false;
  }
  const auto ext = aggs[0]->GetType();
  if (ext != AT::kMax && ext != AT::kMin) {
    return false;
  }
  CN target;
  VT dom = VT::kNull;
  for (size_t i = 0; i < aggs.size(); ++i) {
    const auto& a = *aggs[i];
    CN cn;
    VT ty = VT::kNull;
    if (a.GetType() != ext || a.NeedsGroupContext() || a.HasWhereFilter() ||
        !a.InnerGroupBy().empty() ||
        a.GetPartialMode() != PartialAggMode::kNone || !IsCol(a.Child()) ||
        !resolve_col(Col(a.Child()), &cn, &ty)) {
      return false;
    }
    if (i == 0) {
      target = std::move(cn);
      dom = ty;
    } else if (cn != target) {
      return false;
    }
  }
  if (!In(dom, VT::kInt64, VT::kDate, VT::kTimestamp, VT::kDatetime, VT::kTime,
          VT::kVarChar)) {
    return false;
  }
  auto existing = SplitConjuncts(s->WhereClause());
  Expr where = s->WhereClause();
  bool pushed = false;
  for (const auto& conj : SplitConjuncts(rh)) {
    if (!conj || conj->Type() != TT::kBinaryExp) {
      continue;
    }
    const auto& b = conj->AsBinaryExpression();
    auto op = b.Op();
    Expr l = b.Left(), r = b.Right();
    if (l && r && l->Type() == TT::kConstantValue &&
        r->Type() == TT::kAggregateExp) {
      op = FlipComparisonOp(op).value_or(op);
      std::swap(l, r);
    }
    if (!l || !r || l->Type() != TT::kAggregateExp ||
        r->Type() != TT::kConstantValue) {
      continue;
    }
    const auto& cv = r->AsConstantValue().GetValue();
    if (cv.IsNull() || cv.type != dom) {
      continue;
    }
    const bool valid =
        (ext == AT::kMax && In(op, BO::kGreaterThan, BO::kGreaterThanEquals)) ||
        (ext == AT::kMin && In(op, BO::kLessThan, BO::kLessThanEquals));
    if (!valid) {
      continue;
    }
    Expr bound = BinExp(ColumnValueExp(target), op, r);
    if (rg::none_of(existing, [&](const Expr& w) {
          return w && ExprAstEquals(w, bound);
        })) {
      existing.push_back(bound);
      where = AndExpr(std::move(where), std::move(bound));
      pushed = true;
    }
  }
  if (pushed) {
    s->SetWhereClause(std::move(where));
  }
  return pushed;
}

bool RecursiveCteLiftable(const Stmt& outer, const Str& name) {
  if (rg::count_if(outer.Sources(),
                   [&](const auto& s) { return s.table == name; }) != 1) {
    return false;
  }
  auto it = outer.WithQueries().find(name);
  if (it == outer.WithQueries().end() || !it->second) {
    return false;
  }
  StrSet names;
  for (const auto& [n, _] : outer.WithQueries()) {
    names.insert(n);
  }
  std::unordered_map<Str, size_t> total, body_refs;
  CountCteReferencesInStatement(outer, names, &total);
  CountCteReferencesInStatement(*it->second, names, &body_refs);
  if (total[name] != 1 + body_refs[name]) {
    return false;
  }
  for (const auto& [r, c] : body_refs) {
    if (r != name && c > 0) {
      return false;
    }
  }
  StrSet outs;
  for (const auto& item : it->second->SelectList()) {
    if (item.name.empty() || !outs.insert(Low(item.name)).second) {
      return false;
    }
  }
  return !outs.empty();
}

bool HoistDuplicateDerivedTablesToCte(Stmt* select) {
  if ((select == nullptr) || IsSetOp(*select)) {
    return false;
  }
  auto hoistable = [](const Src& src) {
    if (!src.query || !IsPlainDerivedSlot(src)) {
      return false;
    }
    const auto& q = *src.query;
    if (!q.WithQueries().empty() || IsSetOp(q) || q.SelectList().empty() ||
        q.Sources().empty() || HasStar(q) || StmtUsesPreparedValues(q) ||
        rd::StatementContainsVolatileFunction(q) ||
        (q.GroupBy().empty() && !q.Having() &&
         !ContainsQueryExpression(q.WhereClause()))) {
      return false;
    }
    StrSet outs, locals;
    for (const auto& it : q.SelectList()) {
      const Str n = OutName(it);
      if (n.empty() || !outs.insert(Low(n)).second) {
        return false;
      }
    }
    for (const auto& s : q.Sources()) {
      if (s.table.empty() || s.query || !IsPlainDerivedSlot(s)) {
        return false;
      }
      AddSrcNames(s, &locals, true);
    }
    auto self_ok = [&](auto& self, const Expr& e) -> bool {
      if (!e) {
        return true;
      }
      if (e->Type() == TT::kQueryExp) {
        const auto& sq = e->AsQueryExpression();
        if ((sq.Test() && !self(self, sq.Test())) || !sq.Query() ||
            !sq.Query()->WithQueries().empty() ||
            sq.Query()->Sources().empty()) {
          return false;
        }
        auto sl = locals;
        for (const auto& ss : sq.Query()->Sources()) {
          if (ss.table.empty() || ss.query || ss.is_lateral) {
            return false;
          }
          AddSrcNames(ss, &sl, true);
        }
        bool ok = true;
        VisitStatementClauses(*sq.Query(), [&](const Expr& se) {
          if (se && ok) {
            ok = rg::all_of(se->TouchedColumns(), [&](const auto& c) {
              return c.schema.empty() || sl.contains(Low(c.schema));
            });
          }
        });
        return ok;
      }
      if (IsCol(e)) {
        return Col(e).schema.empty() || locals.contains(Low(Col(e).schema));
      }
      return rg::all_of(ExpressionChildren(e),
                        [&](const Expr& c) { return self(self, c); });
    };
    bool ok = true;
    VisitStatementClauses(
        q, [&](const Expr& e) { ok = ok && self_ok(self_ok, e); });
    return ok;
  };
  std::unordered_map<Str, vector<Src*>> by_fp;
  vector<Str> order;
  auto collect = [&](auto& self, Stmt* cur, int depth) -> void {
    if (!cur || depth > 3) {
      return;
    }
    for (auto& src : const_cast<vector<Src>&>(cur->Sources())) {
      if (!src.query) {
        continue;
      }
      if (hoistable(src)) {
        Str fp = src.query->Fingerprint();
        auto& b = by_fp[fp];
        if (b.empty()) {
          order.push_back(fp);
        }
        b.push_back(&src);
      }
      if (IsPlainDerivedSlot(src) && src.query->WithQueries().empty() &&
          !IsSetOp(*src.query)) {
        self(self, src.query.get(), depth + 1);
      }
    }
  };
  collect(collect, select, 0);
  bool hoisted = false;
  size_t next_id = 0;
  for (const auto& fp : order) {
    auto& sites = by_fp[fp];
    if (sites.size() < 2) {
      continue;
    }
    Str cn;
    do {
      cn = "__cse_dt_" + to_string(next_id++);
    } while (select->WithQueries().contains(cn));
    select->AddWithQuery(cn, make_shared<Stmt>(*sites[0]->query));
    for (auto* s : sites) {
      s->table = cn;
      s->query.reset();
    }
    hoisted = true;
  }
  return hoisted;
}

namespace {
bool SafeQualifyConjunct(const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return false;
  }
  switch (e->Type()) {
    case TT::kColumnValue:
      return Col(e).name != "*";
    case TT::kConstantValue:
      return IsNonParamConstant(e);
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      return (IsComparison(b.Op()) ||
              In(b.Op(), BO::kLike, BO::kNotLike, BO::kIsDistinctFrom,
                 BO::kIsNotDistinctFrom, BO::kAnd, BO::kOr, BO::kXor)) &&
             SafeQualifyConjunct(b.Left()) && SafeQualifyConjunct(b.Right());
    }
    case TT::kUnaryExp: {
      const auto& u = e->AsUnaryExpression();
      return In(u.Op(), UO::kIsNull, UO::kIsNotNull, UO::kIsTrue,
                UO::kIsNotTrue, UO::kIsFalse, UO::kIsNotFalse, UO::kNot) &&
             SafeQualifyConjunct(u.Child());
    }
    case TT::kInExp:
    case TT::kCaseExp: {
      const auto ch = ExpressionChildren(e);
      return !ch.empty() && rg::all_of(ch, SafeQualifyConjunct);
    }
    case TT::kFunctionCallExp: {
      static constexpr std::array<SV, 6> kOk = {
          "coalesce", "ifnull", "nullif", "greatest", "least", "between"};
      const auto& fn = e->AsFunctionCallExpression();
      return rg::any_of(kOk, [&](SV a) { return IdEq(fn.FuncName(), a); }) &&
             rg::all_of(fn.Args(), SafeQualifyConjunct);
    }
    default:
      return false;
  }
}

bool CanonTwoValuedStmt(  // NOLINT(misc-no-recursion)
    Stmt* s, std::unordered_set<Stmt*>* vis);
Expr CanonTwoValuedExpr(  // NOLINT(misc-no-recursion)
    const Expr& e, std::unordered_set<Stmt*>* vis, bool* ch) {
  if (!e) {
    return e;
  }
  if (e->Type() == TT::kQueryExp) {
    const auto& q = e->AsQueryExpression();
    if (q.Query() && CanonTwoValuedStmt(q.Query().get(), vis)) {
      *ch = true;
    }
    if (q.Test()) {
      bool tc = false;
      Expr nt = CanonTwoValuedExpr(q.Test(), vis, &tc);
      if (tc) {
        *ch = true;
        return WithExpressionChildren(e, {std::move(nt)});
      }
    }
    return e;
  }
  auto children = ExpressionChildren(e);
  bool cc = false;
  for (auto& c : children) {
    if (c) {
      c = CanonTwoValuedExpr(c, vis, &cc);
    }
  }
  Expr rb = cc ? WithExpressionChildren(e, std::move(children)) : e;
  if (cc) {
    *ch = true;
  }
  if (rb->Type() == TT::kUnaryExp && rb->AsUnaryExpression().Op() == UO::kNot) {
    const auto& in = rb->AsUnaryExpression().Child();
    if (in && in->Type() == TT::kUnaryExp) {
      static constexpr std::array<std::pair<UO, UO>, 6> kDuals = {
          {{UO::kIsNull, UO::kIsNotNull},
           {UO::kIsNotNull, UO::kIsNull},
           {UO::kIsTrue, UO::kIsNotTrue},
           {UO::kIsNotTrue, UO::kIsTrue},
           {UO::kIsFalse, UO::kIsNotFalse},
           {UO::kIsNotFalse, UO::kIsFalse}}};
      for (const auto& [from, to] : kDuals) {
        if (in->AsUnaryExpression().Op() == from) {
          *ch = true;
          return UnaryExpressionExp(in->AsUnaryExpression().Child(), to);
        }
      }
    }
  }
  return rb;
}
bool CanonTwoValuedStmt(Stmt* s,  // NOLINT(misc-no-recursion)
                        std::unordered_set<Stmt*>* vis) {
  if (s == nullptr) {
    return false;
  }
  auto rw = [&](const Expr& e, bool* c) {
    return CanonTwoValuedExpr(e, vis, c);
  };
  bool ch = false;
  if (IsSetOp(*s)) {
    for (const auto& [_, b] : s->WithQueries()) {
      if (b) {
        ch |= CanonTwoValuedStmt(b.get(), vis);
      }
    }
    ch |= RewriteExprFieldVec(s->OrderBy(), rw,
                              [&](auto v) { s->SetOrderBy(std::move(v)); });
  }
  return VisitSetOpLeavesAndSync(
             s, vis,
             [&](Stmt* leaf) {
               bool lc = false;
               for (const auto& [_, b] : leaf->WithQueries()) {
                 if (b) {
                   lc |= CanonTwoValuedStmt(b.get(), vis);
                 }
               }
               auto srcs = leaf->Sources();
               bool sc = false;
               for (auto& src : srcs) {
                 if (src.query) {
                   lc |= CanonTwoValuedStmt(src.query.get(), vis);
                 }
                 if (src.join_condition) {
                   src.join_condition = rw(src.join_condition, &sc);
                 }
                 if (src.unnest) {
                   src.unnest = rw(src.unnest, &sc);
                 }
               }
               if (sc) {
                 leaf->SetSources(std::move(srcs));
                 lc = true;
               }
               auto opt = [&](const Expr& cur, auto setter) {
                 if (!cur) {
                   return;
                 }
                 bool c = false;
                 Expr n = rw(cur, &c);
                 if (c) {
                   (leaf->*setter)(std::move(n));
                   lc = true;
                 }
               };
               opt(leaf->WhereClause(), &Stmt::SetWhereClause);
               opt(leaf->Having(), &Stmt::SetHaving);
               opt(leaf->Qualify(), &Stmt::SetQualify);
               lc |= RewriteExprFieldVec(leaf->SelectList(), rw, [&](auto v) {
                 leaf->SetSelectList(std::move(v));
               });
               lc |= RewriteExprFieldVec(leaf->OrderBy(), rw, [&](auto v) {
                 leaf->SetOrderBy(std::move(v));
               });
               auto grp = leaf->GroupBy();
               bool gc = false;
               for (auto& g : grp) {
                 if (g) {
                   g = rw(g, &gc);
                 }
               }
               if (gc) {
                 leaf->SetGroupBy(std::move(grp));
                 lc = true;
               }
               return lc;
             }) ||
         ch;
}
bool CanonAliasGroupByLeaf(Stmt* leaf, const CteMap& ctes, Txn& ctx) {
  if (leaf->GroupBy().empty() || leaf->IsGroupAll() || leaf->HasDistinctOn() ||
      leaf->WithTies() || HasStar(*leaf) || StmtUsesPreparedValues(*leaf) ||
      leaf->Sources().empty()) {
    return false;
  }
  struct Rel {
    Str alias, table;
    std::unordered_multimap<Str, Str> cols;
  };
  vector<Rel> rels;
  for (const auto& src : leaf->Sources()) {
    if (!IsPlainDerivedSlot(src) || src.sample) {
      return false;
    }
    Rel r{.alias = SourceEffectiveName(src), .table = src.table, .cols = {}};
    if (r.alias.empty()) {
      return false;
    }
    const Stmt* q = src.query.get();
    if (q == nullptr) {
      if (auto it = ctes.find(src.table); it != ctes.end()) {
        if (!it->second) {
          return false;
        }
        q = it->second.get();
      }
    }
    if (q != nullptr) {
      if (HasStar(*q)) {
        return false;
      }
      for (const auto& it : q->SelectList()) {
        const Str nm = OutName(it);
        if (nm.empty()) {
          return false;
        }
        r.cols.emplace(Low(nm), nm);
      }
    } else {
      auto tbl = ctx.GetTable(src.table);
      if (!tbl.HasValue()) {
        return false;
      }
      const auto& sc = tbl.Value()->GetSchema();
      for (size_t i = 0; i < sc.ColumnCount(); ++i) {
        const auto& cn = sc.GetColumn(i).Name().name;
        r.cols.emplace(Low(cn), cn);
      }
    }
    rels.push_back(std::move(r));
  }
  auto lookup_col = [&](const CN& c, const Rel** hit_rel = nullptr,
                        Str* exact = nullptr) -> size_t {
    if (c.name.empty() || c.name == "*") {
      return 0;
    }
    const Str low = Low(c.name);
    size_t hits = 0;
    for (const auto& r : rels) {
      if (!c.schema.empty() && !IdEq(c.schema, r.alias) &&
          (r.table.empty() || !IdEq(c.schema, r.table))) {
        continue;
      }
      const size_t n = r.cols.count(low);
      hits += n;
      if (n == 1 && hit_rel != nullptr) {
        *hit_rel = &r;
        *exact = r.cols.find(low)->second;
      }
    }
    return hits;
  };
  auto ng = leaf->GroupBy();
  bool gc = false;
  for (auto& gk : ng) {
    if (!IsCol(gk)) {
      continue;
    }
    const auto& gcol = Col(gk);
    if (!gcol.schema.empty() || gcol.name.empty() || gcol.name == "*") {
      continue;
    }
    const Rel* mr = nullptr;
    Str exact;
    const size_t hits = lookup_col(gcol, &mr, &exact);
    if (hits == 1) {
      if (rg::any_of(leaf->SelectList(), [&](const auto& it) {
            return !it.name.empty() && IdEq(it.name, gcol.name) &&
                   (!IsCol(it.expression) ||
                    !IdEq(Col(it.expression).name, gcol.name));
          })) {
        gk = ColExp(mr->alias, exact);
        gc = true;
      }
    } else if (hits == 0) {
      const NE* ai = nullptr;
      size_t ah = 0;
      for (const auto& it : leaf->SelectList()) {
        if (!it.name.empty() && IdEq(it.name, gcol.name)) {
          ai = &it;
          ++ah;
        }
      }
      if (ah != 1 || !ai->expression ||
          ai->expression->Type() == TT::kConstantValue ||
          !IsSafeScalarItem(ai->expression)) {
        continue;
      }
      const auto touched = ai->expression->TouchedColumns();
      if (touched.empty() || !rg::all_of(touched, [&](const CN& c) {
            return lookup_col(c) == 1;
          })) {
        continue;
      }
      if (leaf->Having() &&
          rg::any_of(leaf->Having()->TouchedColumns(), [&](const CN& hc) {
            return hc.schema.empty() && IdEq(hc.name, gcol.name);
          })) {
        continue;
      }
      gk = ai->expression;
      gc = true;
    }
  }
  if (gc) {
    leaf->SetGroupBy(std::move(ng));
  }
  return gc;
}
}  // namespace

bool PushPartitionOnlyQualifyToWhere(Stmt* s) {  // NOLINT(misc-no-recursion)
  if (s == nullptr) {
    return false;
  }
  if (const char* env = platform::GetEnv("TINYLAMB_DISABLE_QUALIFY_PUSHDOWN");
      (env != nullptr) && env[0] != '\0' && env[0] != '0') {
    return false;
  }
  bool ch = false;
  for (const auto& src : s->Sources()) {
    if (src.query && PushPartitionOnlyQualifyToWhere(src.query.get())) {
      ch = true;
    }
  }
  if (!s->Qualify() || s->HasDistinctOn() || s->ForUpdate() || IsSetOp(*s) ||
      s->IsGroupAll() || s->Having()) {
    return ch;
  }
  const bool grouped = !s->GroupBy().empty();
  vector<const WindowFunctionCallExpression*> wins;
  auto scan = [&](const Expr& e) {
    if (!grouped && rd::ContainsAggregate(e)) {
      return false;
    }
    (void)AnyExpressionNode(e, [&](const Expr& n) {
      if (n->Type() == TT::kWindowFunctionExp) {
        wins.push_back(&n->AsWindowFunctionCallExpression());
      }
      return false;
    });
    return true;
  };
  if (!scan(s->Qualify()) ||
      !rg::all_of(s->SelectList(),
                  [&](const auto& i) { return scan(i.expression); }) ||
      !rg::all_of(s->OrderBy(),
                  [&](const auto& t) { return scan(t.expression); }) ||
      wins.empty()) {
    return ch;
  }
  const size_t nsrc = s->Sources().size();
  auto col_eq = [nsrc](const CN& a, const CN& b) {
    if (!IdEq(a.name, b.name)) {
      return false;
    }
    if (!a.schema.empty() && !b.schema.empty()) {
      return IdEq(a.schema, b.schema);
    }
    return (a.schema.empty() && b.schema.empty()) || nsrc == 1;
  };
  auto intersect = [&](vector<CN>& common, const ExprVec& exprs) {
    std::erase_if(common, [&](const CN& c) {
      return rg::none_of(
          exprs, [&](const Expr& e) { return IsCol(e) && col_eq(c, Col(e)); });
    });
  };
  vector<CN> common;
  for (const auto& p : wins[0]->partition_by) {
    if (IsCol(p)) {
      common.push_back(Col(p));
    }
  }
  for (size_t i = 1; i < wins.size() && !common.empty(); ++i) {
    intersect(common, wins[i]->partition_by);
  }
  if (grouped && !common.empty()) {
    intersect(common, s->GroupBy());
  }
  if (common.empty()) {
    return ch;
  }
  vector<Str> shadowed;
  for (const auto& it : s->SelectList()) {
    if (!it.name.empty() &&
        !(IsCol(it.expression) && IdEq(Col(it.expression).name, it.name))) {
      shadowed.push_back(it.name);
    }
  }
  ExprVec push, rem;
  for (const auto& conj : SplitConjuncts(s->Qualify())) {
    if (!conj) {
      continue;
    }
    bool ok = SafeQualifyConjunct(conj) && !ContainsQueryExpression(conj);
    if (ok) {
      const auto touched = conj->TouchedColumns();
      ok = !touched.empty() && rg::all_of(touched, [&](const CN& c) {
        const bool sh =
            c.schema.empty() &&
            rg::any_of(shadowed, [&](const Str& a) { return IdEq(a, c.name); });
        return !sh && rg::any_of(common,
                                 [&](const auto& pc) { return col_eq(c, pc); });
      });
    }
    (ok ? push : rem).push_back(conj);
  }
  if (push.empty()) {
    return ch;
  }
  s->SetWhereClause(AndExpr(s->WhereClause(), CombineConjuncts(push)));
  s->SetQualify(rem.empty() ? nullptr : CombineConjuncts(rem));
  return true;
}

bool PruneRedundantGroupByKeys(Stmt* s) {  // NOLINT(misc-no-recursion)
  if (s == nullptr) {
    return false;
  }
  bool ch = false;
  for (const auto& [n, b] : s->WithQueries()) {
    if (!s->IsRecursiveWith(n) && b) {
      ch |= PruneRedundantGroupByKeys(b.get());
    }
  }
  for (const auto& src : s->Sources()) {
    if (src.query) {
      ch |= PruneRedundantGroupByKeys(src.query.get());
    }
  }
  for (const auto& br : s->UnionAll()) {
    if (br) {
      ch |= PruneRedundantGroupByKeys(br.get());
    }
  }
  if (s->IsGroupAll() || s->GroupBy().size() < 2 || s->HasDistinctOn() ||
      s->WithTies()) {
    return ch;
  }
  ExprVec reduced, seen;
  for (const auto& k : s->GroupBy()) {
    if (!k) {
      return ch;
    }
    if (k->Type() == TT::kConstantValue) {
      continue;
    }
    if (!ContainsQueryExpression(k) && !ContainsParameterSlot(k) &&
        DerivedExpressionIsImmutable(k)) {
      if (rg::any_of(seen,
                     [&](const Expr& p) { return ExprAstEquals(p, k); })) {
        continue;
      }
      seen.push_back(k);
    }
    reduced.push_back(k);
  }
  if (!reduced.empty() && reduced.size() < s->GroupBy().size()) {
    s->SetGroupBy(std::move(reduced));
    ch = true;
  }
  return ch;
}

bool CanonicalizeTwoValuedNegations(Stmt* select) {
  std::unordered_set<Stmt*> vis;
  return CanonTwoValuedStmt(select, &vis);
}

bool CanonicalizeSelectAliasGroupBy(Stmt* select, Txn& ctx) {
  std::unordered_set<Stmt*> vis;
  return WalkScopedLeaves(select, {}, &vis,
                          [&](Stmt* leaf, const CteMap& ctes) {
                            return CanonAliasGroupByLeaf(leaf, ctes, ctx);
                          });
}
}  // namespace tinylamb
