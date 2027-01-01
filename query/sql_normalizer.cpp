/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/sql_normalizer.hpp"

#include <algorithm>
#include <array>
#include <cmath>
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
  ForEachSource(s.Sources(), [&](const Src& src) {
    fn(src.join_condition);
    fn(src.unnest);
  });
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
    ForEachSource(s.Sources(), [&](const Src& src) {
      if (!src.table.empty() && active->contains(src.table)) {
        (*counts)[src.table]++;
      }
    });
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
    ForEachSource(cur->Sources(), [&](const Src& src) {
      if (src.table == name) {
        res = {.source = const_cast<Src*>(&src), .in_map_body = in_map};
        ++matches;
      }
    });
    VisitStatementClauses(*cur, [&](const Expr& e) {
      VisitExpressionQueryNodes(e, [&](const Stmt* q) {
        self(self, const_cast<Stmt*>(q), in_map, false);
      });
    });
    ForEachDirectChildStatement(*cur, false, [&](const Stmt& ch) {
      self(self, const_cast<Stmt*>(&ch), in_map, false);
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
  bool found = false;
  ForEachClauseExpr(
      s, [&](const Expr& e) { found = found || ExprUsesPreparedValues(e); });
  if (found) {
    return true;
  }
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
bool FlattenGroupedDerivedJoinCore(Stmt* outer, Txn& ctx) {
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
  // The outer WHERE joins the inner WHERE and ON conditions in one tolerant
  // conjunction, where a FALSE or NULL outer conjunct suppresses an inner error
  // that the derived table raises on its own. Refuse unless every inner
  // predicate is proven total under the inner schema.
  if (m.where) {
    vector<Column> icols;
    for (const auto& s : inner->Sources()) {
      auto t = ctx.GetTable(s.table);
      if (!t.HasValue() || !t.Value()) {
        // A partial schema could resolve a bare name to the wrong table.
        icols.clear();
        break;
      }
      const Str qual = SourceEffectiveName(s);
      const auto& tsc = t.Value()->GetSchema();
      for (slot_t c = 0; c < tsc.ColumnCount(); ++c) {
        icols.push_back(
            tsc.GetColumn(c).Projected(CN(qual, tsc.GetColumn(c).Name().name)));
      }
    }
    const Schema isc("", std::move(icols));
    const auto unsafe = [&](const Expr& e) {
      return e && !SafeToReduceEvaluationCountWithSchema(e, isc);
    };
    if (unsafe(inner->WhereClause()) ||
        rg::any_of(inner->Sources(),
                   [&](const Src& s) { return unsafe(s.join_condition); })) {
      return false;
    }
    // Conversely the merged outer WHERE then runs on rows the inner WHERE
    // rejects (AST 3VL still evaluates x in `NULL AND x`), and `AndExpr` wraps
    // both in `kAnd`, which requires BOOL operands even when a standalone
    // WHERE accepts non-BOOL truthiness (e.g. `INT64 flag = 2`).
    if (inner->WhereClause() &&
        unsafe(BinExp(inner->WhereClause(), BO::kAnd, m.where))) {
      return false;
    }
  }
  // Refuse flattening when substituting a derived-table column into a clause
  // that resolves SELECT-list aliases (GROUP BY, HAVING, QUALIFY, DISTINCT ON,
  // ORDER BY) would emit an unqualified inner column captured by a shadowing
  // alias in the flattened SELECT list (e.g. `5 AS a, a AS a_real` with
  // `ORDER BY a_real` -> bare `ORDER BY a`).
  StrSet emitted_shadow_aliases;
  for (const auto& item : m.sel) {
    if (item.name.empty()) {
      continue;
    }
    if (IsCol(item.expression) && Col(item.expression).schema.empty() &&
        IdEq(Col(item.expression).name, item.name)) {
      continue;
    }
    emitted_shadow_aliases.insert(Low(item.name));
  }
  StrSet captured_outputs;
  if (!emitted_shadow_aliases.empty()) {
    for (const auto& [k, v] : outputs) {
      if (AnyExpressionNode(v, [&](const Expr& n) {
            return IsCol(n) && Col(n).schema.empty() && Col(n).name != "*" &&
                   emitted_shadow_aliases.contains(Low(Col(n).name));
          })) {
        captured_outputs.insert(k);
      }
    }
  }
  const auto has_captured_ref = [&](const Expr& expr) {
    if (captured_outputs.empty() || !expr) {
      return false;
    }
    return AnyExpressionNode(expr, [&](const Expr& n) {
      if (!IsCol(n)) {
        return false;
      }
      const auto& c = Col(n);
      if (c.name == "*" || (!c.schema.empty() && !IdEq(c.schema, d.alias))) {
        return false;
      }
      return captured_outputs.contains(Low(c.name));
    });
  };
  if (has_captured_ref(outer->Having()) || has_captured_ref(outer->Qualify()) ||
      rg::any_of(outer->GroupBy(), has_captured_ref) ||
      rg::any_of(outer->DistinctOn(), has_captured_ref)) {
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
    if (has_captured_ref(term.expression)) {
      return false;
    }
    auto mapped = sub(term.expression);
    if (!mapped) {
      return false;
    }
    term.expression = std::move(*mapped);
  }
  // Inner WHERE first, so an outer conjunct never runs on rows it rejects.
  m.where = AndExpr(inner->WhereClause(), std::move(m.where));
  outer->SetSources(inner->Sources());
  ApplyClauses(outer, std::move(m), true, false);
  outer->SetOrderBy(std::move(no));
  return true;
}

namespace {
// The AST visitor wraps a lone `t.*` in __value_table_value; only an explicit
// list of named columns may replace it.
Expr UnwrapStarItem(const Expr& e) {
  if (e && e->Type() == TT::kFunctionCallExp) {
    const auto& call = e->AsFunctionCallExpression();
    if (call.FuncName() == "__value_table_value" && call.Args().size() == 1 &&
        IsStarColumn(call.Args()[0])) {
      return call.Args()[0];
    }
  }
  return e;
}
// Replaces `*` / `alias.*` over a lone derived source by its output columns.
optional<vector<NE>> ExpandDerivedStars(const vector<NE>& list,
                                        const Str& alias,
                                        const vector<NE>& outputs) {
  vector<NE> out;
  for (const auto& item : list) {
    const Expr star = UnwrapStarItem(item.expression);
    if (!IsStarColumn(star)) {
      out.push_back(item);
      continue;
    }
    if (item.star_modifiers ||
        (!Col(star).schema.empty() && !IdEq(Col(star).schema, alias))) {
      return nullopt;
    }
    for (const auto& output : outputs) {
      const Str name = OutName(output);
      if (name.empty()) {
        return nullopt;
      }
      out.emplace_back(name, ColExp(alias, name));
    }
  }
  return out;
}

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
      rg::any_of(
          outer->SelectList(),
          [](const NE& i) { return rd::ContainsAggregate(i.expression); }) ||
      rg::any_of(sources, [](const Src& s) { return s.is_lateral; })) {
    return false;
  }
  const bool outer_star = rg::any_of(outer->SelectList(), [](const NE& i) {
    return ContainsStar(i.expression);
  });
  if (outer_star &&
      (sources.size() != 1 || outer->AsStruct() || inner->AsStruct())) {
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
  if (outer_star) {
    auto items = ExpandDerivedStars(outer->SelectList(), dalias, *inner_items);
    if (!items || rg::any_of(*items, [](const NE& i) {
          return ContainsStar(i.expression);
        })) {
      return false;
    }
    Stmt expanded(*outer);
    expanded.SetSelectList(std::move(*items));
    if (!FlattenOneDerivedSource(&expanded, index, ctx)) {
      return false;
    }
    *outer = std::move(expanded);
    return true;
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
    ForEachSource({sources[i]}, [&](const Src& sib) {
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
    });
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
  if (*rb_where) {
    // Beside an outer WHERE (tolerant AND), inside an outer-join ON (skipped
    // when no pair matches) or above a sibling join (skipped when the join
    // drops the row), the inner WHERE no longer sees every base row, so it
    // must be total.
    vector<Column> jcols;
    for (slot_t c = 0; c < base_schema.ColumnCount(); ++c) {
      jcols.push_back(base_schema.GetColumn(c).Projected(
          CN(dalias, base_schema.GetColumn(c).Name().name)));
    }
    const Schema dsc("", jcols);
    if (!SafeToReduceEvaluationCountWithSchema(*rb_where, dsc) &&
        (where_to_on || m.where || sources.size() > 1)) {
      return false;
    }
    // Conversely, a sibling ON or UNNEST now also runs on rows the inner
    // WHERE rejects (even `NULL AND raising` evaluates its right side), so
    // it must be total as well.
    const auto table_cols = [&](const Src& s, vector<Column>* out) {
      auto st = ctx.GetTable(s.table);
      if (!st.HasValue() || !st.Value()) {
        return false;
      }
      const Str qual = SourceEffectiveName(s);
      const auto& tsc = st.Value()->GetSchema();
      for (slot_t c = 0; c < tsc.ColumnCount(); ++c) {
        out->push_back(
            tsc.GetColumn(c).Projected(CN(qual, tsc.GetColumn(c).Name().name)));
      }
      return true;
    };
    // A derived sibling contributes its named outputs: a plain column of its
    // table sources keeps that column's type, any other output an
    // unresolvable kNull placeholder, so a bare name still sees the ambiguity
    // and a reference to it fails closed.
    const auto derived_cols = [&](const Src& s) {
      const Stmt& q = *s.query;
      if (s.alias.empty() || !IsPlainDerivedSlot(s) || IsSetOp(q) ||
          !q.WithQueries().empty() || SelectListHasStarOrModifiers(q)) {
        return false;
      }
      vector<Column> qcols;
      for (const auto& qs : q.Sources()) {
        if (!IsPlainTableSource(qs, false, true, true) ||
            !table_cols(qs, &qcols)) {
          qcols.clear();
          break;
        }
      }
      for (const auto& item : q.SelectList()) {
        const Str name = OutName(item);
        if (name.empty()) {
          continue;
        }
        Column oc(CN(s.alias, name));
        if (IsCol(item.expression)) {
          const CN& c = Col(item.expression);
          const auto hit = [&](const Column& qc) {
            return IdEq(qc.Name().name, c.name) &&
                   (c.schema.empty() || IdEq(qc.Name().schema, c.schema));
          };
          if (const auto it = rg::find_if(qcols, hit);
              it != qcols.end() && rg::count_if(qcols, hit) == 1) {
            oc = it->Projected(CN(s.alias, name));
          }
        }
        jcols.push_back(std::move(oc));
      }
      return true;
    };
    for (size_t j = 0; j < sources.size(); ++j) {
      if (j == index) {
        continue;
      }
      const auto& s = sources[j];
      const bool known = IsPlainTableSource(s, false, true, true)
                             ? table_cols(s, &jcols)
                             : s.query && derived_cols(s);
      if (!known) {
        // Without every sibling schema a bare name could resolve wrongly.
        jcols.clear();
        break;
      }
    }
    const Schema jsc("", std::move(jcols));
    if (sources.size() > 1 && rg::any_of(sources, [&](const Src& s) {
          return rg::any_of(
              std::array<const Expr*, 2>{&s.join_condition, &s.unnest},
              [&](const Expr* e) {
                return *e && !SafeToReduceEvaluationCountWithSchema(*e, jsc);
              });
        })) {
      return false;
    }
    // Merging `*rb_where` into an outer-join ON or outer WHERE via `AndExpr`
    // both lets an outer WHERE run on rows `*rb_where` rejects (AST 3VL
    // evaluates x in `NULL AND x`) and wraps both operands in `kAnd`, which
    // requires BOOL operands even when a standalone predicate uses truthiness.
    // Inside an outer-join ON `*rb_where` leaves the rows reaching WHERE
    // unchanged, so only `sources[on_idx].join_condition` is checked there.
    const Expr& mate = where_to_on ? sources[on_idx].join_condition : m.where;
    if (mate && !SafeToReduceEvaluationCountWithSchema(
                    BinExp(*rb_where, BO::kAnd, mate), jsc)) {
      return false;
    }
  }
  if (where_to_on) {
    // Inner WHERE first, so the ON never runs on rows it rejects.
    sources[on_idx].join_condition =
        AndExpr(*rb_where, sources[on_idx].join_condition);
  } else {
    m.where = AndExpr(*rb_where, std::move(m.where));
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
  ForEachSource(s.Sources(), [&](const Src& src) {
    if (own && !src.query && !src.unnest && src.table == name) {
      ++cnt;
    }
  });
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
      if (rule.Name() == "fold_constant_op") {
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

bool ResolveCteSourceCol(const vector<Src>& srcs, const CN& c, Txn& ctx,
                         Str* out_qual, Str* out_tbl, const Column** out_col) {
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
}

bool MatchesCteGroupKey(const ExprVec& group_by, const CN& c,
                        const Str& out_name) {
  for (const auto& g : group_by) {
    if (!IsCol(g)) {
      continue;
    }
    const auto& gc = Col(g);
    if (IdEq(gc.name, c.name) &&
        (gc.schema.empty() || c.schema.empty() || IdEq(gc.schema, c.schema))) {
      return true;
    }
    if (gc.schema.empty() && !out_name.empty() && IdEq(gc.name, out_name)) {
      return true;
    }
  }
  return false;
}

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
    return ResolveCteSourceCol(srcs, c, ctx, out_qual, out_tbl, out_col);
  };
  auto matches_group_key = [&](const ExprVec& group_by, const CN& c,
                               const Str& out_name) -> bool {
    return MatchesCteGroupKey(group_by, c, out_name);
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
      // Handled per-branch in PushSharedCteRestrictions via
      // try_push_union_branch_restrictions so non-grouped SetOperationTree
      // heads and branch-qualified column names are rewritten accurately.
      return false;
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

// Exact static scalar type of a set-operation branch expression. `type ==
// kNull` marks an untyped NULL literal, which adopts any branch type.
struct BranchScalarType {
  VT type{VT::kNull};
  bool is_unsigned{false};
  bool is_bool{false};
  bool is_float32{false};
  bool operator==(const BranchScalarType&) const = default;
};
optional<BranchScalarType> BranchColumnType(const Column& col) {
  if (col.IsVector() || col.GetCollation() != 0 ||
      In(col.Type(), VT::kArray, VT::kStruct, VT::kNull)) {
    return nullopt;
  }
  return BranchScalarType{.type = col.Type(),
                          .is_unsigned = col.IsUnsigned(),
                          .is_bool = col.IsBool(),
                          .is_float32 = col.IsFloat32()};
}

optional<BranchScalarType> BranchConstantType(const Value& v) {
  if (v.IsNull()) {
    return BranchScalarType{};
  }
  // Tags 3/4 mark UINT64/BOOL INT64s; any text tag (collation, JSON) fails.
  if (v.IsVector() || In(v.type, VT::kArray, VT::kStruct) ||
      (v.type != VT::kInt64 && v.Collation() != 0)) {
    return nullopt;
  }
  return BranchScalarType{
      .type = v.type,
      .is_unsigned = v.IsUnsigned(),
      .is_bool = v.type == VT::kInt64 && v.Collation() == 4};
}

using BranchTypeLookup =
    std::function<optional<BranchScalarType>(const CN& column)>;

bool IsSignedOrDoubleNumber(const BranchScalarType& t) {
  return (t.type == VT::kInt64 && !t.is_unsigned && !t.is_bool) ||
         (t.type == VT::kDouble && !t.is_float32) || t.type == VT::kNull;
}

bool IsBranchBool(const optional<BranchScalarType>& t) {
  return t && (t->is_bool || t->type == VT::kNull);
}

// The planner's SBComparable over the collation-free, non-JSON scalars that
// BranchScalarType admits; BOOL compares only with BOOL.
bool BranchComparable(const BranchScalarType& a, const BranchScalarType& b) {
  if (a.type == VT::kNull || b.type == VT::kNull) {
    return true;
  }
  if (a.is_bool || b.is_bool) {
    return a.is_bool && b.is_bool;
  }
  const auto num = [](VT t) {
    return In(t, VT::kInt64, VT::kDouble, VT::kNumeric);
  };
  return (num(a.type) && num(b.type)) ||
         (a.type == b.type && !a.is_unsigned && !b.is_unsigned &&
          In(a.type, VT::kVarChar, VT::kDate, VT::kTimestamp, VT::kDatetime,
             VT::kTime, VT::kInterval, VT::kBytes));
}

optional<BranchScalarType> BranchExprType(const Expr& e,
                                          const BranchTypeLookup& lookup,
                                          size_t depth = 0);

// Exact common type of CASE / COALESCE / IFNULL values, ignoring untyped
// NULLs (kNull when all are NULL); nullopt when a value is unknown or two
// values differ, since coercing one to the other may raise.
optional<BranchScalarType> UnifyBranchValues(  // NOLINT(misc-no-recursion)
    const vector<const Expr*>& values, const BranchTypeLookup& lookup,
    size_t depth) {
  BranchScalarType out;
  for (const Expr* v : values) {
    const auto vt = BranchExprType(*v, lookup, depth + 1);
    if (!vt) {
      return nullopt;
    }
    if (vt->type == VT::kNull) {
      continue;
    }
    if (out.type != VT::kNull && out != *vt) {
      return nullopt;
    }
    out = *vt;
  }
  return out;
}

// Static type of columns, literals, INT64/DOUBLE `+ - * /`, boolean operators,
// IN, CASE and COALESCE/IFNULL; nullopt (unknown) for everything else.
optional<BranchScalarType> BranchExprType(  // NOLINT(misc-no-recursion)
    const Expr& e, const BranchTypeLookup& lookup, size_t depth) {
  if (!e || depth > 64) {
    return nullopt;
  }
  switch (e->Type()) {
    case TT::kConstantValue:
      return IsNonParamConstant(e)
                 ? BranchConstantType(e->AsConstantValue().GetValue())
                 : nullopt;
    case TT::kColumnValue:
      return IsStarColumn(e) ? nullopt : lookup(Col(e));
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      const BO op = b.Op();
      if (In(op, BO::kAnd, BO::kOr, BO::kEquals, BO::kNotEquals, BO::kLessThan,
             BO::kLessThanEquals, BO::kGreaterThan, BO::kGreaterThanEquals,
             BO::kIsDistinctFrom, BO::kIsNotDistinctFrom)) {
        return BranchScalarType{.type = VT::kInt64, .is_bool = true};
      }
      if (!In(op, BO::kAdd, BO::kSubtract, BO::kMultiply, BO::kDivide)) {
        return nullopt;
      }
      const auto l = BranchExprType(b.Left(), lookup, depth + 1);
      const auto r = BranchExprType(b.Right(), lookup, depth + 1);
      if (!l || !r || !IsSignedOrDoubleNumber(*l) ||
          !IsSignedOrDoubleNumber(*r) ||
          (l->type == VT::kNull && r->type == VT::kNull)) {
        return nullopt;
      }
      const bool dbl =
          op == BO::kDivide || l->type == VT::kDouble || r->type == VT::kDouble;
      return BranchScalarType{.type = dbl ? VT::kDouble : VT::kInt64};
    }
    case TT::kUnaryExp:
      return In(e->AsUnaryExpression().Op(), UO::kNot, UO::kIsNull,
                UO::kIsNotNull)
                 ? optional<BranchScalarType>(
                       BranchScalarType{.type = VT::kInt64, .is_bool = true})
                 : nullopt;
    case TT::kInExp:
      return BranchScalarType{.type = VT::kInt64, .is_bool = true};
    case TT::kCaseExp: {
      const auto& c = e->AsCaseExpression();
      vector<const Expr*> values;
      for (const auto& wc : c.when_clauses_) {
        values.push_back(&wc.second);
      }
      if (c.else_clause_) {
        values.push_back(&c.else_clause_);
      }
      return UnifyBranchValues(values, lookup, depth);
    }
    case TT::kFunctionCallExp: {
      const auto& fn = e->AsFunctionCallExpression();
      const bool is_ifnull = IdEq(fn.FuncName(), "ifnull");
      if ((!is_ifnull && !IdEq(fn.FuncName(), "coalesce")) ||
          fn.Args().empty() || (is_ifnull && fn.Args().size() != 2)) {
        return nullopt;
      }
      vector<const Expr*> values;
      for (const Expr& arg : fn.Args()) {
        values.push_back(&arg);
      }
      return UnifyBranchValues(values, lookup, depth);
    }
    default:
      return nullopt;
  }
}

// PushSharedCteRestrictions adds the consumers' restriction to a CTE body or
// union branch, so rows (or whole groups) that every consumer would discard
// are never evaluated. That is only sound when evaluating them could not
// raise a hard error or observe a volatile call. Mirrors the RBO hard-throw
// gate (CteExprHasHardThrow): subqueries, parameter slots, volatile calls,
// CAST, unknown or partial functions, unsafe divisors, `+ - *` that
// SafeToReduceEvaluationCount cannot prove total (INT64 and DOUBLE overflow
// raise), SUM (INT64 overflow, infinite DOUBLE total) and aggregates other
// than COUNT, ANY_VALUE, AVG over INT64/DOUBLE and MIN/MAX over a proven
// scalar all fail closed.
bool BranchExprHasHardThrow(  // NOLINT(misc-no-recursion)
    const Expr& e, const Schema& sc, const BranchTypeLookup& lookup,
    size_t depth = 0) {
  if (!e) {
    return false;
  }
  if (depth > 64 || ContainsQueryExpression(e) || ContainsVolatileCall(e) ||
      ContainsParameterSlot(e)) {
    return true;
  }
  if (SafeToReduceEvaluationCountWithSchema(e, sc)) {
    return false;
  }
  const auto rec = [&](const Expr& ch) {
    return BranchExprHasHardThrow(ch, sc, lookup, depth + 1);
  };
  switch (e->Type()) {
    case TT::kConstantValue:
    case TT::kColumnValue:
      return false;
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      const BO op = b.Op();
      if (In(op, BO::kAnd, BO::kOr)) {
        // A non-BOOL operand raises "AND/OR requires BOOL operands".
        return !IsBranchBool(BranchExprType(b.Left(), lookup)) ||
               !IsBranchBool(BranchExprType(b.Right(), lookup)) ||
               rec(b.Left()) || rec(b.Right());
      }
      if (In(op, BO::kEquals, BO::kNotEquals, BO::kLessThan,
             BO::kLessThanEquals, BO::kGreaterThan, BO::kGreaterThanEquals,
             BO::kIsDistinctFrom, BO::kIsNotDistinctFrom)) {
        // Incomparable operands raise a type mismatch.
        const auto lt = BranchExprType(b.Left(), lookup);
        const auto rt = BranchExprType(b.Right(), lookup);
        return !lt || !rt || !BranchComparable(*lt, *rt) || rec(b.Left()) ||
               rec(b.Right());
      }
      if (In(op, BO::kAdd, BO::kSubtract, BO::kMultiply)) {
        // Only reached when SafeToReduceEvaluationCount could not prove the
        // operation total: INT64 overflow and DOUBLE overflow both raise.
        return true;
      }
      if (op == BO::kDivide && IsNonParamConstant(b.Right())) {
        const Value& rv = b.Right()->AsConstantValue().GetValue();
        const bool safe_div =
            (rv.type == VT::kInt64 &&
             (rv.IsUnsigned()
                  ? static_cast<uint64_t>(rv.value.int_value) != 0
                  : (rv.value.int_value != 0 && rv.value.int_value != -1))) ||
            (rv.type == VT::kDouble && std::isfinite(rv.value.double_value) &&
             std::abs(rv.value.double_value) >= 1.0);
        return !safe_div || !BranchExprType(e, lookup) || rec(b.Left());
      }
      return true;
    }
    case TT::kUnaryExp: {
      const auto& u = e->AsUnaryExpression();
      return !In(u.Op(), UO::kNot, UO::kIsNull, UO::kIsNotNull) ||
             (u.Op() == UO::kNot &&
              !IsBranchBool(BranchExprType(u.Child(), lookup))) ||
             rec(u.Child());
    }
    case TT::kAggregateExp: {
      const auto& a = e->AsAggregateExpression();
      const AT t = a.GetType();
      if (!In(t, AT::kCount, AT::kAvg, AT::kMin, AT::kMax, AT::kAnyValue) ||
          a.Having() != AggregateHavingModifier::kNone || a.HavingCondition() ||
          a.HasWhereFilter() || !a.InnerOrderBy().empty() || a.InnerLimit() ||
          !a.TrailingArgs().empty() || a.SecondaryArg() ||
          a.HasInnerGroupBy() || a.GetPartialMode() != PartialAggMode::kNone ||
          !a.Child()) {
        return true;
      }
      if (IsStarColumn(a.Child())) {
        return t != AT::kCount || a.Distinct();
      }
      if (rec(a.Child())) {
        return true;
      }
      if (In(t, AT::kCount, AT::kAnyValue)) {
        return false;
      }
      const auto at = BranchExprType(a.Child(), lookup);
      if (!at || at->type == VT::kNull) {
        return true;
      }
      if (t == AT::kAvg) {
        return !((at->type == VT::kInt64 && !at->is_bool) ||
                 at->type == VT::kDouble);
      }
      return false;
    }
    case TT::kCaseExp: {
      // Non-BOOL conditions and values without one exact common type (e.g.
      // DATE vs STRING coercion) raise.
      const auto& c = e->AsCaseExpression();
      if (!BranchExprType(e, lookup)) {
        return true;
      }
      for (const auto& [cond, val] : c.when_clauses_) {
        if (!IsBranchBool(BranchExprType(cond, lookup)) || rec(cond) ||
            rec(val)) {
          return true;
        }
      }
      return rec(c.else_clause_);
    }
    case TT::kInExp: {
      const auto& in = e->AsInExpression();
      const auto ct = BranchExprType(in.child_, lookup);
      const auto comparable = [&](const Expr& item) {
        const auto it = BranchExprType(item, lookup);
        return it && BranchComparable(*ct, *it);
      };
      return !ct || !rg::all_of(in.List(), comparable) ||
             rg::any_of(ExpressionChildren(e), rec);
    }
    case TT::kFunctionCallExp:
      // COALESCE / IFNULL only, with a valid arity and one exact common type
      // (no supertype error).
      return !BranchExprType(e, lookup) ||
             rg::any_of(e->AsFunctionCallExpression().Args(), rec);
    default:
      return true;
  }
}
}  // namespace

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

  auto is_safe_and_selective = [&](const Expr& disj, const vector<Str>& tbls,
                                   size_t target_count,
                                   const Stmt* single_target) -> bool {
    const auto touched = disj->TouchedColumns();
    if (touched.empty()) {
      return false;
    }
    if (tbls.size() == 1) {
      const Str& chosen = tbls.front();
      auto tbl = ctx.GetTable(chosen);
      if (tbl.HasValue() && tbl.Value()) {
        Expr stripped = MapExpression(
            disj, [](const Expr&) { return true; },
            [](const Expr& e) -> Expr {
              return IsCol(e) ? ColExp("", Col(e).name) : e;
            });
        if (SafeToReduceEvaluationCountWithSchema(stripped,
                                                  tbl.Value()->GetSchema())) {
          auto stats = ctx.GetStats(chosen);
          if (stats.HasValue() && stats.Value() && stats.Value()->Rows() > 0) {
            return stats.Value()->EstimateSelectivity(tbl.Value()->GetSchema(),
                                                      stripped) < 1.0;
          }
          if (target_count > 1) {
            return true;
          }
        }
      }
      return false;
    }
    Str chosen;
    size_t matches = 0;
    for (const auto& tn : tbls) {
      auto t = ctx.GetTable(tn);
      if (!t.HasValue() || !t.Value()) {
        matches = 0;
        break;
      }
      const auto& sc = t.Value()->GetSchema();
      const size_t hit = rg::count_if(
          touched, [&](const CN& c) { return sc.Offset(CN("", c.name)) >= 0; });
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
          SafeToReduceEvaluationCountWithSchema(stripped,
                                                tbl.Value()->GetSchema())) {
        auto stats = ctx.GetStats(chosen);
        if (stats.HasValue() && stats.Value() && stats.Value()->Rows() > 0) {
          return stats.Value()->EstimateSelectivity(tbl.Value()->GetSchema(),
                                                    stripped) < 1.0;
        }
        if (target_count > 1) {
          return true;
        }
      }
      return false;
    }
    if (single_target != nullptr) {
      vector<Column> combined_cols;
      bool schema_ok = true;
      for (const auto& src : single_target->Sources()) {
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
            for (const auto& src : single_target->Sources()) {
              const Str qual = SourceEffectiveName(src);
              if (bt.empty() || !rg::all_of(bt, [&](const CN& c) {
                    return IdEq(c.schema, qual) || IdEq(c.schema, src.table);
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
              if (st.Value()->EstimateSelectivity(t.Value()->GetSchema(), bs) <
                  1.0) {
                branch_sel = true;
                break;
              }
            }
            if (!branch_sel) {
              all_selective = false;
              break;
            }
          }
          return all_selective;
        }
      }
    }
    return false;
  };

  auto build_sources_schema = [&](const vector<Src>& srcs) -> optional<Schema> {
    vector<Column> cols;
    for (const auto& is : srcs) {
      auto t = ctx.GetTable(is.table);
      if (!t.HasValue() || !t.Value()) {
        return nullopt;
      }
      const Str qual = SourceEffectiveName(is);
      const auto& tsc = t.Value()->GetSchema();
      for (slot_t c = 0; c < tsc.ColumnCount(); ++c) {
        cols.push_back(
            tsc.GetColumn(c).Projected(CN(qual, tsc.GetColumn(c).Name().name)));
      }
    }
    return Schema("", std::move(cols));
  };

  auto try_push_union_branch_restrictions =
      [&](Stmt& body, const vector<CteRefSite>& sites,
          const std::unordered_map<Str, Str>* outer_to_inner = nullptr,
          const Stmt* grouped_body = nullptr) -> bool {
    if (!body.WithQueries().empty() || body.UnionByName() ||
        !body.OrderBy().empty() || body.HasLimit() || body.Offset() != 0 ||
        !body.DistinctOn().empty() || body.Qualify() || !IsSetOp(body) ||
        rg::any_of(body.Matches(), [](const SetOperationMatch& m) {
          return m.corresponding || m.by_name || !m.columns.empty();
        })) {
      return false;
    }
    const auto& tree = body.GetSetOperationTree();
    const bool use_tree = tree && tree->grouped;
    if (!use_tree && tree && tree->first && IsSetOp(*tree->first)) {
      return false;
    }
    const auto& kinds = use_tree ? tree->kinds : body.SetOperationKinds();
    const auto& rest = use_tree ? tree->branches : body.UnionAll();
    Stmt* first = use_tree ? tree->first.get() : &body;
    if (first == nullptr || rest.empty() || kinds.size() != rest.size() ||
        rg::any_of(kinds,
                   [](SetOperationKind k) {
                     return k != SetOperationKind::kUnionAll &&
                            k != SetOperationKind::kUnion;
                   }) ||
        rg::any_of(rest, [](const auto& b) { return !b; })) {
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
    vector<vector<Str>> branch_tables(branches.size());
    for (size_t bi = 0; bi < branches.size(); ++bi) {
      Stmt* br = branches[bi];
      const bool allow_self_setop = (!use_tree && bi == 0);
      if (br->Sources().empty() || br->IsGroupAll() || br->IsGroupByAll() ||
          !br->GroupingSets().empty() || !br->GroupingSetKeys().empty() ||
          br->SelectList().size() != ncols || !br->OrderBy().empty() ||
          !IsSimpleBlock(*br, true, false, false, allow_self_setop)) {
        return false;
      }
      if (br->GroupBy().empty() &&
          rg::any_of(br->SelectList(), [](const NE& it) {
            return rd::ContainsAggregate(it.expression);
          })) {
        return false;
      }
      for (size_t si = 0; si < br->Sources().size(); ++si) {
        const auto& is = br->Sources()[si];
        if (!IsPlainTableSource(is) || is.table.empty() ||
            is.join_type == JT::kFull || (si == 0 && is.join_condition)) {
          return false;
        }
        branch_tables[bi].push_back(is.table);
      }
    }
    // The pushed restriction stops evaluating every branch row (and, through
    // `grouped_body`, every group) that all consumers discard, so refuse when
    // evaluating one of them could raise or observe a volatile call.
    vector<BranchTypeLookup> branch_types;
    branch_types.reserve(branches.size());
    vector<Schema> branch_schemas;
    branch_schemas.reserve(branches.size());
    for (const Stmt* br : branches) {
      auto bsc_or = build_sources_schema(br->Sources());
      if (!bsc_or) {
        return false;
      }
      Schema bsc = std::move(*bsc_or);
      BranchTypeLookup lookup =
          [&ctx, br](const CN& c) -> optional<BranchScalarType> {
        Str q, tname;
        const Column* col = nullptr;
        if (!ResolveCteSourceCol(br->Sources(), c, ctx, &q, &tname, &col)) {
          return nullopt;
        }
        return BranchColumnType(*col);
      };
      const auto hard = [&](const Expr& e) {
        return BranchExprHasHardThrow(e, bsc, lookup);
      };
      if (rg::any_of(br->SelectList(),
                     [&](const NE& it) { return hard(it.expression); }) ||
          hard(br->WhereClause()) || rg::any_of(br->GroupBy(), hard) ||
          hard(br->Having()) || hard(br->Qualify()) ||
          rg::any_of(br->Sources(),
                     [&](const Src& s) { return hard(s.join_condition); })) {
        return false;
      }
      branch_types.push_back(std::move(lookup));
      branch_schemas.push_back(std::move(bsc));
    }
    // The set operation unifies every column row by row (CommonSetValueType /
    // CoerceValuesToTypes): STRING parses into DATE/TIMESTAMP/DATETIME/TIME/
    // INTERVAL and any other mixed pair fails, so a pruned row could hide a
    // coercion error in any column, pushed or not. Only one type per column,
    // or widening among INT64/UINT64/NUMERIC/DOUBLE, coerces infallibly.
    const auto set_op_type = [&](const auto& self, const Expr& e,
                                 size_t bi) -> optional<VT> {
      if (const auto bt = BranchExprType(e, branch_types[bi])) {
        return bt->type;
      }
      if (IsCol(e) && !IsStarColumn(e)) {
        Str q, tname;
        const Column* col = nullptr;
        if (!ResolveCteSourceCol(branches[bi]->Sources(), Col(e), ctx, &q,
                                 &tname, &col) ||
            col->Type() == VT::kNull) {
          return nullopt;
        }
        return col->Type();
      }
      if (e && e->Type() == TT::kAggregateExp) {
        const auto& a = e->AsAggregateExpression();
        switch (a.GetType()) {
          case AT::kCount:
            return VT::kInt64;
          case AT::kMin:
          case AT::kMax:
          case AT::kAnyValue:
            return self(self, a.Child(), bi);
          case AT::kAvg: {
            const auto ct = self(self, a.Child(), bi);
            return ct && In(*ct, VT::kInt64, VT::kDouble, VT::kNumeric)
                       ? optional<VT>(VT::kDouble)
                       : nullopt;
          }
          default:
            return nullopt;
        }
      }
      return nullopt;
    };
    for (size_t ci = 0; ci < ncols; ++ci) {
      optional<VT> seen;
      bool same = true;
      bool numeric = true;
      for (size_t bi = 0; bi < branches.size(); ++bi) {
        const auto t = set_op_type(
            set_op_type, branches[bi]->SelectList()[ci].expression, bi);
        if (!t) {
          return false;
        }
        if (*t == VT::kNull) {
          continue;
        }
        same &= !seen || *seen == *t;
        numeric &= In(*t, VT::kInt64, VT::kDouble, VT::kNumeric);
        seen = seen ? seen : t;
      }
      if (!same && !numeric) {
        return false;
      }
    }
    if (grouped_body != nullptr) {
      // Without LIMIT an ORDER BY only sorts, yet it still evaluates its keys
      // (possibly raising or volatile, possibly over output aliases) on every
      // row or group the pushed restriction would prune.
      if (!grouped_body->OrderBy().empty()) {
        return false;
      }
      const Str& dalias = grouped_body->Sources().front().alias;
      std::unordered_map<Str, BranchScalarType> out_types;
      StrSet seen_out, dup_out;
      for (size_t ci = 0; ci < ncols; ++ci) {
        const Str out_key = Low(OutName(first->SelectList()[ci]));
        if (out_key.empty()) {
          continue;
        }
        if (!seen_out.insert(out_key).second) {
          dup_out.insert(out_key);
          continue;
        }
        optional<BranchScalarType> ot;
        bool known = true;
        for (size_t bi = 0; known && bi < branches.size(); ++bi) {
          const auto bt = BranchExprType(
              branches[bi]->SelectList()[ci].expression, branch_types[bi]);
          if (!bt || (bt->type != VT::kNull && ot && *ot != *bt)) {
            known = false;
          } else if (bt->type != VT::kNull) {
            ot = bt;
          }
        }
        if (known && ot) {
          out_types.emplace(out_key, *ot);
        }
      }
      for (const Str& d : dup_out) {
        out_types.erase(d);
      }
      vector<Column> ocols;
      for (size_t ci = 0; ci < ncols; ++ci) {
        const Str out_name = OutName(first->SelectList()[ci]);
        const auto it = out_types.find(Low(out_name));
        if (it == out_types.end() || rg::any_of(ocols, [&](const Column& oc) {
              return IdEq(oc.Name().name, out_name);
            })) {
          continue;
        }
        Column oc(CN(dalias, out_name), it->second.type);
        oc.SetUnsigned(it->second.is_unsigned);
        oc.SetBool(it->second.is_bool);
        ocols.push_back(std::move(oc));
      }
      const Schema osc("", std::move(ocols));
      const BranchTypeLookup olookup =
          [&](const CN& c) -> optional<BranchScalarType> {
        if (!c.schema.empty() && !IdEq(c.schema, dalias)) {
          return nullopt;
        }
        const auto it = out_types.find(Low(c.name));
        return it == out_types.end() ? nullopt
                                     : optional<BranchScalarType>(it->second);
      };
      const auto hard = [&](const Expr& e) {
        return BranchExprHasHardThrow(e, osc, olookup);
      };
      if (rg::any_of(grouped_body->SelectList(),
                     [&](const NE& it) { return hard(it.expression); }) ||
          hard(grouped_body->WhereClause()) ||
          rg::any_of(grouped_body->GroupBy(), hard) ||
          hard(grouped_body->Having()) || hard(grouped_body->Qualify())) {
        return false;
      }
    }
    struct BranchCol {
      bool is_const{false};
      Value const_val{};
      CteOutMapping mapping{};
    };
    vector<std::unordered_map<Str, BranchCol>> branch_outs(branches.size());
    StrSet seen_names;
    for (size_t ci = 0; ci < ncols; ++ci) {
      const Str out_name = OutName(first->SelectList()[ci]);
      if (out_name.empty()) {
        continue;
      }
      const Str key = Low(out_name);
      if (!seen_names.insert(key).second) {
        for (auto& bo : branch_outs) {
          bo.erase(key);
        }
        continue;
      }
      vector<BranchCol> per_branch;
      per_branch.reserve(branches.size());
      bool col_ok = true;
      // A branch filtered before the set operation compares in its own type,
      // while the consumers compare the unified output type (e.g. INT64
      // 2^53 + 1 widened to DOUBLE equals 2^53). Push only when every branch
      // already has one exact type, signedness, BOOL flag and binary text.
      optional<BranchScalarType> unified;
      const auto unify = [&](const optional<BranchScalarType>& t) {
        if (!t) {
          return false;
        }
        if (t->type == VT::kNull) {
          return true;
        }
        if (unified && *unified != *t) {
          return false;
        }
        unified = t;
        return true;
      };
      for (size_t bi = 0; bi < branches.size(); ++bi) {
        const auto& item = branches[bi]->SelectList()[ci];
        if (IsCol(item.expression)) {
          const CN& c = Col(item.expression);
          Str q, tname;
          const Column* col = nullptr;
          if (ResolveCteSourceCol(branches[bi]->Sources(), c, ctx, &q, &tname,
                                  &col) &&
              col->GetCollation() == 0 && unify(BranchColumnType(*col)) &&
              (branches[bi]->GroupBy().empty() ||
               MatchesCteGroupKey(branches[bi]->GroupBy(), c, OutName(item)))) {
            per_branch.push_back(BranchCol{
                .is_const = false,
                .mapping =
                    CteOutMapping{std::move(q), std::move(tname), c.name}});
            continue;
          }
        } else if (IsNonParamConstant(item.expression)) {
          const Value& cv = item.expression->AsConstantValue().GetValue();
          if (unify(BranchConstantType(cv))) {
            per_branch.push_back(BranchCol{.is_const = true, .const_val = cv});
            continue;
          }
        }
        col_ok = false;
        break;
      }
      if (!col_ok || !unified) {
        continue;
      }
      for (size_t bi = 0; bi < branches.size(); ++bi) {
        branch_outs[bi].emplace(key, std::move(per_branch[bi]));
      }
    }
    vector<ExprVec> site_locals;
    site_locals.reserve(sites.size());
    for (const auto& site : sites) {
      const Expr root = site.on_only ? site.on_expr : site.owner->WhereClause();
      ExprVec local;
      for (const auto& conj : SplitConjuncts(root)) {
        if (!conj || !ReferencesOnly(conj, {site.alias}) ||
            ContainsQueryExpression(conj) ||
            !DerivedExpressionIsImmutable(conj) || ContainsVolatileCall(conj) ||
            ContainsParameterSlot(conj)) {
          continue;
        }
        local.push_back(conj);
      }
      if (local.empty()) {
        return false;
      }
      site_locals.push_back(std::move(local));
    }
    bool any_pushed = false;
    for (size_t bi = 0; bi < branches.size(); ++bi) {
      Expr disj;
      StrSet seen_terms;
      bool branch_ok = true;
      for (size_t si = 0; si < sites.size(); ++si) {
        const auto& site = sites[si];
        ExprVec terms;
        bool site_false = false;
        for (const auto& conj : site_locals[si]) {
          bool all_mapped = true;
          Expr rewritten = FoldClosedConstants(MapExpression(
              conj, [](const Expr& e) { return e->Type() != TT::kQueryExp; },
              [&](const Expr& e) -> Expr {
                if (!IsCol(e)) {
                  return e;
                }
                const auto& c = Col(e);
                if (!IdEq(c.schema, site.alias)) {
                  all_mapped = false;
                  return e;
                }
                Str lookup = Low(c.name);
                if (outer_to_inner != nullptr) {
                  const auto mit = outer_to_inner->find(lookup);
                  if (mit == outer_to_inner->end()) {
                    all_mapped = false;
                    return e;
                  }
                  lookup = mit->second;
                }
                const auto oit = branch_outs[bi].find(lookup);
                if (oit == branch_outs[bi].end()) {
                  all_mapped = false;
                  return e;
                }
                if (oit->second.is_const) {
                  return ConstantValueExp(oit->second.const_val);
                }
                return ColExp(oit->second.mapping.source_qual,
                              oit->second.mapping.source_col);
              }));
          if (!all_mapped) {
            continue;
          }
          if (IsNonParamConstant(rewritten)) {
            const Value& v = rewritten->AsConstantValue().GetValue();
            if (v.IsNull() || !v.Truthy()) {
              site_false = true;
              break;
            }
            continue;
          }
          terms.push_back(std::move(rewritten));
        }
        if (site_false) {
          continue;
        }
        if (terms.empty()) {
          branch_ok = false;
          break;
        }
        Expr r = CombineConjuncts(terms);
        if (seen_terms.insert(r->ToString()).second) {
          disj = disj ? BinExp(disj, BO::kOr, r) : r;
        }
      }
      if (!branch_ok || !disj) {
        continue;
      }
      const Expr existing = branches[bi]->WhereClause();
      if ((!existing ||
           SafeToReduceEvaluationCountWithSchema(
               BinExp(existing, BO::kAnd, disj), branch_schemas[bi])) &&
          is_safe_and_selective(disj, branch_tables[bi], branches.size(),
                                branches[bi])) {
        branches[bi]->SetWhereClause(AndExpr(existing, disj));
        if (!use_tree && bi == 0 && tree != nullptr && tree->first != nullptr) {
          tree->first->SetWhereClause(branches[bi]->WhereClause());
        }
        any_pushed = true;
      }
    }
    return any_pushed;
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
                if (!IdEq(c.schema, site.alias)) {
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
      const auto can_and_target = [&](const Stmt* t) {
        const Expr existing = t->WhereClause();
        if (!existing) {
          return true;
        }
        auto tsc = build_sources_schema(t->Sources());
        return tsc.has_value() && SafeToReduceEvaluationCountWithSchema(
                                      BinExp(existing, BO::kAnd, disj), *tsc);
      };
      if (pred_ok && disj && rg::all_of(targets, can_and_target) &&
          is_safe_and_selective(disj, target_tables, targets.size(),
                                targets.size() == 1 ? targets[0] : nullptr)) {
        for (auto* t : targets) {
          t->SetWhereClause(AndExpr(t->WhereClause(), disj));
        }
        ++restriction_pushed;
        cte_changed = true;
      }
      if (try_push_max_limit(body, outputs, sites)) {
        cte_changed = true;
      }
    } else {
      auto try_push_grouped_union_cte = [&]() -> bool {
        if (body.GroupBy().empty() || body.Sources().size() != 1 ||
            !body.Sources().front().query || !IsSimpleBlock(body, true) ||
            body.IsGroupAll() || body.IsGroupByAll() ||
            !body.GroupingSets().empty() || !body.GroupingSetKeys().empty()) {
          return false;
        }
        const auto& src = body.Sources().front();
        if (!IsPlainDerivedSlot(src) || src.join_condition ||
            !IsSetOp(*src.query)) {
          return false;
        }
        StrSet gkeys;
        if (!ExtractGroupKeyNames(body.GroupBy(), true, &gkeys)) {
          return false;
        }
        std::unordered_map<Str, Str> outer_to_inner;
        StrSet seen_names;
        for (const auto& item : body.SelectList()) {
          const Str oname = OutName(item);
          if (oname.empty()) {
            continue;
          }
          const Str okey = Low(oname);
          if (!seen_names.insert(okey).second) {
            outer_to_inner.erase(okey);
            continue;
          }
          if (!IsCol(item.expression)) {
            continue;
          }
          const auto& c = Col(item.expression);
          if ((c.schema.empty() || IdEq(c.schema, src.alias)) &&
              c.name != "*" && gkeys.contains(Low(c.name))) {
            outer_to_inner.emplace(okey, Low(c.name));
          }
        }
        if (outer_to_inner.empty()) {
          return false;
        }
        return try_push_union_branch_restrictions(*src.query, sites,
                                                  &outer_to_inner, &body);
      };
      if ((IsSetOp(body) && try_push_union_branch_restrictions(body, sites)) ||
          try_push_grouped_union_cte()) {
        ++restriction_pushed;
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
      FlattenGroupedDerivedJoinCore(outer, ctx)) {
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
               ForEachSource(leaf->Sources(), [&](const Src& src) {
                 if (src.query && !src.is_lateral) {
                   lc |= WalkScopedLeaves(src.query.get(), ctes, vis, on_leaf);
                 }
               });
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

bool CanonicalizeSelectAliasGroupBy(Stmt* select, Txn& ctx) {
  std::unordered_set<Stmt*> vis;
  return WalkScopedLeaves(select, {}, &vis,
                          [&](Stmt* leaf, const CteMap& ctes) {
                            return CanonAliasGroupByLeaf(leaf, ctes, ctx);
                          });
}
}  // namespace tinylamb
