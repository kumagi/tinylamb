/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/sql_normalizer.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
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
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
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
#include "type/column.hpp"
#include "type/constraint.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
using namespace select_rewrite_detail;

namespace select_rewrite_detail {
namespace {

bool IsSetOp(const SelectStatement& s) {
  return !s.UnionAll().empty() || s.GetSetOperationTree() != nullptr;
}

bool IsInnerOrCross(JoinType jt) {
  return jt == JoinType::kCross || jt == JoinType::kInner;
}

bool IsOuterJoin(JoinType jt) {
  return jt == JoinType::kLeft || jt == JoinType::kRight ||
         jt == JoinType::kFull;
}

bool IsPlainDerivedSlot(const SelectSource& s) {
  return !s.unnest && !s.is_lateral && !s.sample.has_value() &&
         s.using_columns.empty() && !s.from_nested_join;
}

// Common gate for a flat, unwindowed, non-set-op, non-CTE, non-dedup SELECT.
bool IsSimpleBlock(const SelectStatement& s, bool allow_group_by = false,
                   bool allow_having = false, bool allow_limit = false,
                   bool allow_set_op = false) {
  return s.WithQueries().empty() && (allow_group_by || s.GroupBy().empty()) &&
         (allow_having || !s.Having()) && !s.Distinct() &&
         s.DistinctOn().empty() && !s.Qualify() &&
         (allow_limit || (!s.HasLimit() && s.Offset() == 0)) &&
         (allow_set_op || !IsSetOp(s)) &&
         !relational_detail::HasWindowFunctions(s);
}

Expression AndExpr(Expression a, Expression b) {
  if (!a) {
    return b;
  }
  if (!b) {
    return a;
  }
  return BinaryExpressionExp(std::move(a), BinaryOperation::kAnd, std::move(b));
}

bool ContainsStar(const Expression& e) {
  return AnyExpressionNode(e, IsStarColumn);
}

bool IsCol(const Expression& e) {
  return e && e->Type() == TypeTag::kColumnValue;
}

bool IsSafeScalarItem(const Expression& e) {
  return e && !relational_detail::ContainsAggregate(e) &&
         !ContainsQueryExpression(e) && DerivedExpressionIsImmutable(e);
}

bool ExprVecEq(const std::vector<Expression>& a,
               const std::vector<Expression>& b) {
  return std::ranges::equal(a, b, ExprAstEquals);
}

bool WinOrderEq(const std::vector<WindowOrderTerm>& a,
                const std::vector<WindowOrderTerm>& b) {
  return std::ranges::equal(a, b, [](const auto& x, const auto& y) {
    return x.ascending == y.ascending && x.nulls_first == y.nulls_first &&
           ExprAstEquals(x.expression, y.expression);
  });
}

bool MatchColConst(const Expression& e, const ColumnName** col,
                   BinaryOperation* op, const Value** val,
                   bool allow_neq = false) {
  if (!e || e->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const auto& b = e->AsBinaryExpression();
  if (!b.Left() || !b.Right()) {
    return false;
  }
  BinaryOperation bop = b.Op();
  const Expression* ce = nullptr;
  const Expression* ve = nullptr;
  if (IsCol(b.Left()) && b.Right()->Type() == TypeTag::kConstantValue) {
    ce = &b.Left();
    ve = &b.Right();
    if (!FlipComparisonOp(bop, allow_neq)) {
      return false;
    }
  } else if (IsCol(b.Right()) && b.Left()->Type() == TypeTag::kConstantValue) {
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
  *col = &(*ce)->AsColumnValue().GetColumnName();
  *op = bop;
  *val = &(*ve)->AsConstantValue().GetValue();
  return true;
}

std::vector<std::string> OrderedCteNames(const SelectStatement& src) {
  std::vector<std::string> names;
  names.reserve(src.WithQueries().size());
  for (const auto& n : src.WithQueryOrder()) {
    if (src.WithQueries().contains(n)) {
      names.push_back(n);
    }
  }
  std::vector<std::string> rest;
  for (const auto& [n, _] : src.WithQueries()) {
    if (std::ranges::find(names, n) == names.end()) {
      rest.push_back(n);
    }
  }
  std::ranges::sort(rest);
  names.insert(names.end(), rest.begin(), rest.end());
  return names;
}

void CopyCte(SelectStatement* dst, const SelectStatement& src,
             const std::string& name) {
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

void SyncSetOpHeadFields(
    SelectStatement* dst, const SelectStatement& head,
    const std::vector<const SelectStatement*>* others = nullptr) {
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
  for (const SelectStatement* leaf : *others) {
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
    SelectStatement* stmt, std::unordered_set<SelectStatement*>* visited,
    LeafFn&& leaf_fn) {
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
    std::vector<const SelectStatement*> others;
    others.reserve(tree->branches.size());
    for (const auto& br : tree->branches) {
      changed |= VisitSetOpLeavesAndSync(br.get(), visited, leaf_fn);
      others.push_back(br.get());
    }
    if (changed && !tree->grouped && tree->first && !IsSetOp(*tree->first)) {
      auto bindings = tree->first->WithQueries();
      bool separate = false;
      for (const SelectStatement* leaf : others) {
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
        auto scoped = std::make_shared<SetOperationTree>(*tree);
        scoped->grouped = true;
        stmt->SetSetOperationTree(std::move(scoped));
      } else {
        SyncSetOpHeadFields(stmt, *tree->first, &others);
      }
    }
  } else {
    SelectStatement head = *stmt;
    head.ClearUnionAll();
    head.SetOrderBy({});
    head.SetLimit(std::nullopt);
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

bool StmtOwnClausesHaveParam(const SelectStatement& s) {
  bool found = false;
  VisitStatementClauses(
      s, [&](const Expression& e) { found = found || TpcdsExprHasParam(e); });
  return found;
}

void CountCteRefsImpl(  // NOLINT(misc-no-recursion)
    const SelectStatement& s, const std::unordered_set<std::string>& names,
    std::unordered_map<std::string, size_t>* counts, bool is_root) {
  if (names.empty()) {
    return;
  }
  std::unordered_set<std::string> unshadowed;
  const auto* active = &names;
  const bool nested = !is_root && !s.WithQueries().empty();
  if (nested) {
    for (const auto& c : names) {
      if (!s.WithQueries().contains(c)) {
        unshadowed.insert(c);
      }
    }
    active = &unshadowed;
  }
  auto count_expr = [&](const Expression& e) {
    VisitExpressionQueryNodes(e, [&](const SelectStatement* q) {
      CountCteRefsImpl(*q, *active, counts, false);
    });
  };
  if (!active->empty()) {
    for (const auto& src : s.Sources()) {
      if (!src.table.empty() && active->contains(src.table)) {
        (*counts)[src.table]++;
      }
      count_expr(src.join_condition);
      count_expr(src.unnest);
    }
    VisitStatementClauses(s, count_expr);
    ForEachDirectChildStatement(s, false, [&](const SelectStatement& c) {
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
  SelectSource* source = nullptr;
  bool in_map_body = false;
};

CteRefSite FindSingleCteRef(SelectStatement* root, const std::string& name) {
  CteRefSite res;
  int matches = 0;
  auto visit = [&](auto& self, SelectStatement* cur, bool in_map,
                   bool is_root) -> void {
    if (!cur) {
      return;
    }
    if (!is_root && cur->WithQueries().contains(name)) {
      if (!cur->IsRecursiveWith(name)) {
        self(self, cur->WithQueries().at(name).get(), true, false);
      }
      return;
    }
    for (auto& src : const_cast<std::vector<SelectSource>&>(cur->Sources())) {
      if (src.table == name) {
        res = {.source = &src, .in_map_body = in_map};
        ++matches;
      }
      if (src.query) {
        self(self, src.query.get(), in_map, false);
      }
    }
    VisitStatementClauses(*cur, [&](const Expression& e) {
      VisitExpressionQueryNodes(e, [&](const SelectStatement* q) {
        self(self, const_cast<SelectStatement*>(q), in_map, false);
      });
    });
    ForEachDirectChildStatement(*cur, false, [&](const SelectStatement& ch) {
      if (std::ranges::none_of(cur->Sources(), [&](const SelectSource& s) {
            return s.query.get() == &ch;
          })) {
        self(self, const_cast<SelectStatement*>(&ch), in_map, false);
      }
    });
    for (const auto& [_, body] : cur->WithQueries()) {
      self(self, body.get(), true, false);
    }
  };
  visit(visit, root, false, true);
  return matches == 1 ? res : CteRefSite{};
}

std::optional<std::vector<NamedExpression>> ExpandSingleTableStars(
    const std::vector<NamedExpression>& list, const std::string& rel,
    const std::string& table, const Schema& schema, bool qualify_bare) {
  std::vector<NamedExpression> out;
  for (const auto& item : list) {
    if (!IsStarColumn(item.expression)) {
      out.push_back(item);
      continue;
    }
    const auto& star = item.expression->AsColumnValue().GetColumnName();
    if (!star.schema.empty() && !IdentifierEquals(star.schema, rel) &&
        !IdentifierEquals(star.schema, table)) {
      return std::nullopt;
    }
    if (item.star_modifiers) {
      std::unordered_set<std::string> rx, rr;
      ExpandStarWithModifiers(item, rel, schema, &out, &rx, &rr);
      if (rx.size() != item.star_modifiers->except_columns.size() ||
          rr.size() != item.star_modifiers->replace_items.size()) {
        return std::nullopt;
      }
      continue;
    }
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      const auto& col = schema.GetColumn(i).Name().name;
      out.emplace_back(col, ColumnValueExp(qualify_bare ? ColumnName(rel, col)
                                                        : ColumnName(col)));
    }
  }
  return out;
}

struct GroupingRelation {
  std::string name;
  const Schema* schema{nullptr};
};

bool ResolveGroupingColumn(const std::vector<GroupingRelation>& rels,
                           const ColumnName& col, GroupingRelation* out) {
  if (col.name.empty() || col.name == "*") {
    return false;
  }
  const GroupingRelation* found = nullptr;
  for (const auto& r : rels) {
    if (!col.schema.empty() && !IdentifierEquals(r.name, col.schema)) {
      continue;
    }
    if (r.schema->Offset(ColumnName("", col.name)) < 0) {
      continue;
    }
    if (!col.schema.empty()) {
      if (out != nullptr) {
        *out = r;
      }
      return true;
    }
    if (found != nullptr) {
      return false;
    }
    found = &r;
  }
  if (found == nullptr) {
    return false;
  }
  if (out != nullptr) {
    *out = *found;
  }
  return true;
}

bool CollectPlainBaseRelations(const SelectStatement& s,
                               TransactionContext& ctx, bool inner_only,
                               bool reject_dups,
                               std::vector<std::shared_ptr<Table>>* holders,
                               std::vector<GroupingRelation>* rels) {
  std::unordered_set<std::string> seen;
  for (const auto& src : s.Sources()) {
    if (!IsPlainTableSource(src, inner_only, true, /*allow_sample=*/true)) {
      return false;
    }
    auto tbl = ctx.GetTable(src.table);
    if (!tbl.HasValue()) {
      return false;
    }
    std::string rn = SourceEffectiveName(src);
    if (reject_dups && !seen.insert(LoweredStarName(rn)).second) {
      return false;
    }
    holders->push_back(tbl.MoveValue());
    rels->push_back({std::move(rn), &holders->back()->GetSchema()});
  }
  return !rels->empty();
}

std::unordered_map<std::string, Expression> CollectSelectAliases(
    const SelectStatement& s) {
  std::unordered_map<std::string, Expression> aliases;
  for (const auto& item : s.SelectList()) {
    if (!item.name.empty() && item.expression) {
      aliases.emplace(item.name, item.expression);
    }
  }
  return aliases;
}

bool ExtractGroupKeyNames(const std::vector<Expression>& keys,
                          bool require_all_cols,
                          std::unordered_set<std::string>* out) {
  for (const auto& k : keys) {
    if (!k || (!require_all_cols && ContainsQueryExpression(k))) {
      return false;
    }
    if (IsCol(k)) {
      out->insert(LoweredStarName(k->AsColumnValue().GetColumnName().name));
    } else if (require_all_cols) {
      return false;
    }
  }
  return true;
}

bool RefsQualifier(const Expression& e, std::string_view alias) {
  return AnyExpressionNode(e, [&](const Expression& n) {
    if (!IsCol(n)) {
      return false;
    }
    const auto& c = n->AsColumnValue().GetColumnName();
    return !c.schema.empty() && IdentifierEquals(c.schema, alias);
  });
}

bool FlattenOneDerivedSource(SelectStatement* outer, size_t index,
                             TransactionContext& ctx);

}  // namespace

bool ContainsQueryExpression(const Expression& e) {
  return AnyExpressionNode(
      e, [](const Expression& n) { return n->Type() == TypeTag::kQueryExp; });
}

bool SelectListHasStarOrModifiers(const SelectStatement& stmt) {
  return std::ranges::any_of(stmt.SelectList(), [](const NamedExpression& i) {
    if (i.star_modifiers || !i.expression || IsStarColumn(i.expression)) {
      return true;
    }
    if (i.expression->Type() == TypeTag::kFunctionCallExp) {
      const auto& fn = i.expression->AsFunctionCallExpression().FuncName();
      return fn == "__value_table_value" || fn == "__proto_new";
    }
    return false;
  });
}

bool ExprAstEquals(  // NOLINT(misc-no-recursion)
    const Expression& a, const Expression& b) {
  if (a == b) {
    return true;
  }
  if (!a || !b || a->Type() != b->Type()) {
    return false;
  }
  switch (a->Type()) {
    case TypeTag::kColumnValue: {
      const auto& ca = a->AsColumnValue().GetColumnName();
      const auto& cb = b->AsColumnValue().GetColumnName();
      return IdentifierEquals(ca.schema, cb.schema) &&
             IdentifierEquals(ca.name, cb.name);
    }
    case TypeTag::kConstantValue: {
      if (!IsNonParamConstant(a) || !IsNonParamConstant(b)) {
        return false;
      }
      const auto& ca = a->AsConstantValue();
      const auto& cb = b->AsConstantValue();
      const Value& va = ca.GetValue();
      const Value& vb = cb.GetValue();
      if (ca.GetTextDomain() != cb.GetTextDomain() || va.type != vb.type) {
        return false;
      }
      if (va.IsNull() || vb.IsNull()) {
        return va.IsNull() && vb.IsNull();
      }
      return va.IsUnsigned() == vb.IsUnsigned() &&
             va.IsInterval() == vb.IsInterval() &&
             va.Collation() == vb.Collation() && va == vb;
    }
    case TypeTag::kBinaryExp: {
      const auto& ba = a->AsBinaryExpression();
      const auto& bb = b->AsBinaryExpression();
      return ba.Op() == bb.Op() && ExprAstEquals(ba.Left(), bb.Left()) &&
             ExprAstEquals(ba.Right(), bb.Right());
    }
    case TypeTag::kUnaryExp: {
      const auto& ua = a->AsUnaryExpression();
      const auto& ub = b->AsUnaryExpression();
      return ua.Op() == ub.Op() && ExprAstEquals(ua.Child(), ub.Child());
    }
    case TypeTag::kCastExp: {
      const auto& ca = a->AsCastExpression();
      const auto& cb = b->AsCastExpression();
      return ca.TargetValueType() == cb.TargetValueType() &&
             ca.ReturnNullOnError() == cb.ReturnNullOnError() &&
             IdentifierEquals(ca.TargetTypeName(), cb.TargetTypeName()) &&
             ExprAstEquals(ca.Child(), cb.Child());
    }
    case TypeTag::kFunctionCallExp: {
      const auto& fa = a->AsFunctionCallExpression();
      const auto& fb = b->AsFunctionCallExpression();
      return fa.FuncId() == fb.FuncId() &&
             IdentifierEquals(fa.FuncName(), fb.FuncName()) &&
             ExprVecEq(fa.Args(), fb.Args());
    }
    case TypeTag::kInExp: {
      const auto& ia = a->AsInExpression();
      const auto& ib = b->AsInExpression();
      return ExprAstEquals(ia.child_, ib.child_) &&
             ExprVecEq(ia.List(), ib.List());
    }
    case TypeTag::kCaseExp: {
      const auto& ca = a->AsCaseExpression();
      const auto& cb = b->AsCaseExpression();
      return ca.IsFromIf() == cb.IsFromIf() &&
             ExprAstEquals(ca.else_clause_, cb.else_clause_) &&
             std::ranges::equal(ca.when_clauses_, cb.when_clauses_,
                                [](const auto& x, const auto& y) {
                                  return ExprAstEquals(x.first, y.first) &&
                                         ExprAstEquals(x.second, y.second);
                                });
    }
    case TypeTag::kArrayExp: {
      const auto& aa = a->AsArrayExpression();
      const auto& ab = b->AsArrayExpression();
      return IdentifierEquals(aa.ElementSqlType(), ab.ElementSqlType()) &&
             ExprVecEq(aa.Elements(), ab.Elements());
    }
    case TypeTag::kIntervalExp: {
      const auto& ia = a->AsIntervalExpression();
      const auto& ib = b->AsIntervalExpression();
      return ia.Amount() == ib.Amount() && ia.RawAmount() == ib.RawAmount() &&
             IdentifierEquals(ia.Unit(), ib.Unit());
    }
    case TypeTag::kLambdaExp: {
      const auto& la = a->AsLambdaExpression();
      const auto& lb = b->AsLambdaExpression();
      return la.Parameters() == lb.Parameters() &&
             ExprAstEquals(la.Body(), lb.Body());
    }
    case TypeTag::kAggregateExp: {
      const auto& aa = a->AsAggregateExpression();
      const auto& ab = b->AsAggregateExpression();
      return aa.GetType() == ab.GetType() && aa.Distinct() == ab.Distinct() &&
             aa.GetNullHandling() == ab.GetNullHandling() &&
             aa.Having() == ab.Having() && aa.InnerLimit() == ab.InnerLimit() &&
             aa.ArrayElementSqlType() == ab.ArrayElementSqlType() &&
             ExprAstEquals(aa.Child(), ab.Child()) &&
             ExprAstEquals(aa.SecondaryArg(), ab.SecondaryArg()) &&
             ExprAstEquals(aa.WhereFilter(), ab.WhereFilter()) &&
             ExprAstEquals(aa.HavingCondition(), ab.HavingCondition()) &&
             ExprVecEq(aa.TrailingArgs(), ab.TrailingArgs()) &&
             ExprVecEq(aa.InnerGroupBy(), ab.InnerGroupBy()) &&
             WinOrderEq(aa.InnerOrderBy(), ab.InnerOrderBy());
    }
    case TypeTag::kWindowFunctionExp: {
      const auto& wa = a->AsWindowFunctionCallExpression();
      const auto& wb = b->AsWindowFunctionCallExpression();
      return IdentifierEquals(wa.function, wb.function) &&
             wa.distinct == wb.distinct && wa.has_frame == wb.has_frame &&
             wa.frame_unit == wb.frame_unit &&
             wa.frame_start.type == wb.frame_start.type &&
             wa.frame_end.type == wb.frame_end.type &&
             wa.exclusion == wb.exclusion &&
             wa.respect_nulls == wb.respect_nulls &&
             wa.ignore_nulls == wb.ignore_nulls &&
             wa.inner_limit == wb.inner_limit &&
             ExprAstEquals(wa.frame_start.offset, wb.frame_start.offset) &&
             ExprAstEquals(wa.frame_end.offset, wb.frame_end.offset) &&
             ExprAstEquals(wa.where_filter, wb.where_filter) &&
             ExprVecEq(wa.args, wb.args) &&
             ExprVecEq(wa.partition_by, wb.partition_by) &&
             WinOrderEq(wa.inner_order_by, wb.inner_order_by) &&
             WinOrderEq(wa.order_by, wb.order_by);
    }
    default:
      return false;
  }
}

bool TpcdsExprHasParam(const Expression& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return false;
  }
  if (const auto* s = dynamic_cast<const ParameterSlot*>(e.get());
      (s != nullptr) && s->UsesPreparedValues()) {
    return true;
  }
  if (e->Type() == TypeTag::kQueryExp) {
    const auto& q = e->AsQueryExpression();
    return TpcdsExprHasParam(q.Test()) ||
           (q.Query() && StmtOwnClausesHaveParam(*q.Query()));
  }
  return std::ranges::any_of(ExpressionChildren(e), TpcdsExprHasParam);
}

bool TpcdsStmtHasParam(const SelectStatement& s) {  // NOLINT(misc-no-recursion)
  if (StmtOwnClausesHaveParam(s)) {
    return true;
  }
  if (std::ranges::any_of(s.Sources(), [](const SelectSource& src) {
        return TpcdsExprHasParam(src.join_condition) ||
               TpcdsExprHasParam(src.unnest);
      })) {
    return true;
  }
  bool found = false;
  ForEachDirectChildStatement(s, true, [&](const SelectStatement& c) {
    found = found || TpcdsStmtHasParam(c);
  });
  return found;
}

std::string ExplicitOrColumnOutputName(const NamedExpression& item) {
  if (!item.name.empty()) {
    return item.name;
  }
  if (IsCol(item.expression)) {
    const auto& c = item.expression->AsColumnValue().GetColumnName();
    if (!c.name.empty() && c.name != "*") {
      return c.name;
    }
  }
  return {};
}

std::string InferSelectItemOutputName(const NamedExpression& item,
                                      size_t index) {
  std::string n = ExplicitOrColumnOutputName(item);
  return n.empty() ? "$col_" + std::to_string(index) : n;
}

void CountCteReferencesInStatement(
    const SelectStatement& s, const std::unordered_set<std::string>& names,
    std::unordered_map<std::string, size_t>* counts) {
  CountCteRefsImpl(s, names, counts, /*is_root=*/true);
}

bool StatementQualifiesName(const SelectStatement& root,
                            const std::string& name) {
  bool found = false;
  auto scan = [&](const Expression& e) {
    if (found || !e) {
      return;
    }
    found = AnyExpressionNode(e, [&](const Expression& n) {
      return std::ranges::any_of(n->TouchedColumns(), [&](const ColumnName& c) {
        return !c.schema.empty() && c.schema == name;
      });
    });
  };
  auto visit = [&](auto& self, const SelectStatement& cur) -> void {
    if (found) {
      return;
    }
    for (const auto& src : cur.Sources()) {
      scan(src.join_condition);
      scan(src.unnest);
    }
    VisitStatementClauses(cur, scan);
    if (!found) {
      ForEachDirectChildStatement(
          cur, true, [&](const SelectStatement& ch) { self(self, ch); });
    }
  };
  visit(visit, root);
  return found;
}

bool DerivedExpressionIsImmutable(const Expression& expr) {
  return !AnyExpressionNode(expr, [](const Expression& e) {
    const auto t = e->Type();
    if (t == TypeTag::kQueryExp || t == TypeTag::kAggregateExp ||
        t == TypeTag::kWindowFunctionExp) {
      return true;
    }
    return t == TypeTag::kFunctionCallExp &&
           GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) !=
               Volatility::kImmutable;
  });
}

Expression SubstituteSelectAliases(
    const Expression& expr,
    const std::unordered_map<std::string, Expression>& aliases,
    bool stop_at_complex) {
  return MapExpression(
      expr,
      [&](const Expression& e) {
        return !stop_at_complex || (e->Type() != TypeTag::kAggregateExp &&
                                    e->Type() != TypeTag::kWindowFunctionExp &&
                                    e->Type() != TypeTag::kQueryExp);
      },
      [&](const Expression& e) -> Expression {
        if (IsCol(e) && e->AsColumnValue().GetColumnName().schema.empty()) {
          auto it = aliases.find(e->AsColumnValue().GetColumnName().name);
          if (it != aliases.end()) {
            return it->second;
          }
        }
        return e;
      });
}

bool FlattenGroupedDerivedJoinCore(SelectStatement* outer) {
  const auto& d = outer->Sources()[0];
  const auto& inner = d.query;
  if (!inner || d.alias.empty() || !IsPlainDerivedSlot(d) ||
      d.join_type != JoinType::kCross || !IsSimpleBlock(*inner) ||
      inner->SelectList().empty() || inner->Sources().empty() ||
      !std::ranges::all_of(inner->Sources(), [](const SelectSource& s) {
        return IsPlainTableSource(s, /*inner_or_cross_only=*/true);
      })) {
    return false;
  }
  std::unordered_map<std::string, Expression> outputs;
  for (const auto& item : inner->SelectList()) {
    if (item.name.empty() || IsStarColumn(item.expression) ||
        !IsSafeScalarItem(item.expression) ||
        !outputs.try_emplace(LoweredStarName(item.name), item.expression)
             .second) {
      return false;
    }
  }
  if (inner->WhereClause() &&
      (ContainsQueryExpression(inner->WhereClause()) ||
       !DerivedExpressionIsImmutable(inner->WhereClause()))) {
    return false;
  }
  auto sub = [&](const Expression& expr) -> std::optional<Expression> {
    return TryMapExpression(
        expr, [](const Expression&) { return true; },
        [&](const Expression& e, bool* stop) -> std::optional<Expression> {
          if (e->Type() == TypeTag::kQueryExp) {
            return std::nullopt;
          }
          if (e->Type() == TypeTag::kAggregateExp) {
            const auto& a = e->AsAggregateExpression();
            if (a.GetType() == AggregationType::kCount && !a.Distinct() &&
                !a.NeedsGroupContext() && !a.HasWhereFilter() &&
                a.InnerGroupBy().empty() && a.InnerOrderBy().empty() &&
                IsStarColumn(a.Child()) &&
                a.Child()->AsColumnValue().GetColumnName().schema.empty()) {
              *stop = true;
              return e;
            }
          }
          if (!IsCol(e)) {
            return e;
          }
          const auto& c = e->AsColumnValue().GetColumnName();
          if (c.name == "*" ||
              (!c.schema.empty() && !IdentifierEquals(c.schema, d.alias))) {
            return std::nullopt;
          }
          auto it = outputs.find(LoweredStarName(c.name));
          return it == outputs.end() ? std::nullopt
                                     : std::optional<Expression>(it->second);
        });
  };
  auto ns = TryMapNamedExprVector(outer->SelectList(), sub);
  auto nw = sub(outer->WhereClause());
  auto nh = sub(outer->Having());
  auto nq = sub(outer->Qualify());
  auto ng = TryMapExprVector(outer->GroupBy(), sub);
  auto no = TryMapOrderByVector(outer->OrderBy(), sub);
  auto nd = TryMapExprVector(outer->DistinctOn(), sub);
  if (!ns || !nw || !nh || !nq || !ng || !no || !nd) {
    return false;
  }
  outer->SetSources(inner->Sources());
  outer->SetWhereClause(AndExpr(std::move(*nw), inner->WhereClause()));
  outer->SetSelectList(std::move(*ns));
  outer->SetGroupBy(std::move(*ng));
  outer->SetHaving(std::move(*nh));
  outer->SetQualify(std::move(*nq));
  if (!nd->empty()) {
    outer->SetDistinctOn(std::move(*nd));
  }
  outer->SetOrderBy(std::move(*no));
  return true;
}

namespace {

bool FlattenOneDerivedSource(SelectStatement* outer, size_t index,
                             TransactionContext& ctx) {
  auto sources = outer->Sources();
  if (index >= sources.size()) {
    return false;
  }
  const auto& d = sources[index];
  const auto& inner = d.query;
  if (!inner || d.alias.empty() || !IsPlainDerivedSlot(d) ||
      d.join_type == JoinType::kFull || !outer->GroupBy().empty() ||
      outer->Having() || relational_detail::HasWindowFunctions(*outer) ||
      std::ranges::any_of(outer->SelectList(),
                          [](const NamedExpression& i) {
                            return relational_detail::ContainsAggregate(
                                       i.expression) ||
                                   ContainsStar(i.expression);
                          }) ||
      std::ranges::any_of(sources,
                          [](const SelectSource& s) { return s.is_lateral; })) {
    return false;
  }
  const bool two = sources.size() == 2;
  if (!two && std::ranges::any_of(sources, [](const SelectSource& s) {
        return IsOuterJoin(s.join_type);
      })) {
    return false;
  }
  bool where_to_on = false;
  if (index > 0) {
    if (d.join_type == JoinType::kLeft) {
      where_to_on = true;
    } else if (d.join_type != JoinType::kRight &&
               !IsInnerOrCross(d.join_type)) {
      return false;
    }
  } else if (sources.size() > 1) {
    const JoinType next = sources[1].join_type;
    if (next == JoinType::kRight) {
      where_to_on = true;
    } else if (!IsInnerOrCross(next) && next != JoinType::kLeft) {
      return false;
    }
  }
  if (inner->Sources().size() != 1 || !IsSimpleBlock(*inner) ||
      inner->SelectList().empty() ||
      ContainsQueryExpression(inner->WhereClause()) ||
      std::ranges::any_of(inner->SelectList(), [](const NamedExpression& i) {
        return ContainsQueryExpression(i.expression);
      })) {
    return false;
  }
  const auto& base = inner->Sources()[0];
  if (!IsPlainTableSource(base, false, /*allow_join_condition=*/false) ||
      outer->IsRecursiveWith(base.table)) {
    return false;
  }
  auto base_tbl = ctx.GetTable(base.table);
  if (!base_tbl.HasValue()) {
    return false;
  }
  const Schema& base_schema = base_tbl.Value()->GetSchema();
  const std::string inner_alias = SourceEffectiveName(base);
  const std::string dalias = d.alias;
  auto inner_items = ExpandSingleTableStars(inner->SelectList(), inner_alias,
                                            base.table, base_schema, false);
  if (!inner_items) {
    return false;
  }

  auto rebind_inner = [&](const Expression& expr) {
    return TryMapExpression(
        expr, [](const Expression&) { return true; },
        [&](const Expression& e, bool*) -> std::optional<Expression> {
          if (!IsCol(e)) {
            return e;
          }
          const auto& c = e->AsColumnValue().GetColumnName();
          if (c.name == "*") {
            return std::nullopt;
          }
          if (!c.schema.empty()) {
            if (!IdentifierEquals(c.schema, inner_alias) &&
                !IdentifierEquals(c.schema, base.table)) {
              return std::nullopt;
            }
          } else if (base_schema.Offset(ColumnName("", c.name)) < 0) {
            return std::nullopt;
          }
          return ColumnValueExp(ColumnName(dalias, c.name));
        });
  };
  std::unordered_set<std::string> hidden;
  for (size_t i = 0; i < base_schema.ColumnCount(); ++i) {
    hidden.insert(LoweredStarName(base_schema.GetColumn(i).Name().name));
  }
  std::unordered_map<std::string, Expression> outputs;
  for (const auto& item : *inner_items) {
    if (item.name.empty() || !IsSafeScalarItem(item.expression)) {
      return false;
    }
    auto rb = rebind_inner(item.expression);
    const std::string low = LoweredStarName(item.name);
    if (!rb || !outputs.try_emplace(low, std::move(*rb)).second) {
      return false;
    }
    hidden.erase(low);
  }
  auto rb_where = rebind_inner(inner->WhereClause());
  if (!rb_where) {
    return false;
  }

  std::unordered_set<std::string> sibling_cols;
  for (size_t i = 0; i < sources.size(); ++i) {
    if (i == index) {
      continue;
    }
    const auto& sib = sources[i];
    if (sib.query) {
      for (const auto& it : sib.query->SelectList()) {
        if (!it.name.empty()) {
          sibling_cols.insert(LoweredStarName(it.name));
        }
      }
    } else if (!sib.table.empty()) {
      if (auto st = ctx.GetTable(sib.table); st.HasValue()) {
        const auto& sc = st.Value()->GetSchema();
        for (size_t c = 0; c < sc.ColumnCount(); ++c) {
          sibling_cols.insert(LoweredStarName(sc.GetColumn(c).Name().name));
        }
      }
    }
  }
  auto has_hazard = [&](const Expression& e, bool is_qualify) {
    return AnyExpressionNode(e, [&](const Expression& n) {
      if (n->Type() == TypeTag::kQueryExp) {
        return true;
      }
      if (!IsCol(n)) {
        return false;
      }
      const auto& c = n->AsColumnValue().GetColumnName();
      if (c.schema.empty()) {
        if (c.name == "*") {
          return false;
        }
        const std::string low = LoweredStarName(c.name);
        return hidden.contains(low) || (is_qualify && outputs.contains(low));
      }
      if (IdentifierEquals(c.schema, dalias)) {
        return is_qualify;
      }
      return !is_qualify && outputs.contains(LoweredStarName(c.schema));
    });
  };
  bool bad = has_hazard(outer->Qualify(), true);
  VisitStatementClauses(*outer, [&](const Expression& e) {
    if (!bad && e != outer->Qualify()) {
      bad = has_hazard(e, false);
    }
  });
  for (const auto& s : sources) {
    if (bad) {
      break;
    }
    bad = has_hazard(s.join_condition, false) || has_hazard(s.unnest, false);
  }
  if (bad) {
    return false;
  }

  auto sub = [&](const Expression& expr) {
    return TryMapExpression(
        expr, [](const Expression&) { return true; },
        [&](const Expression& e, bool*) -> std::optional<Expression> {
          if (e->Type() == TypeTag::kQueryExp) {
            return std::nullopt;
          }
          if (!IsCol(e)) {
            return e;
          }
          const auto& c = e->AsColumnValue().GetColumnName();
          if (c.name == "*") {
            return e;
          }
          const std::string low = LoweredStarName(c.name);
          if (!c.schema.empty()) {
            if (!IdentifierEquals(c.schema, dalias)) {
              return e;
            }
            auto it = outputs.find(low);
            return it == outputs.end() ? std::nullopt
                                       : std::optional<Expression>(it->second);
          }
          auto it = outputs.find(low);
          if (it == outputs.end()) {
            return e;
          }
          if (sibling_cols.contains(low)) {
            return std::nullopt;
          }
          return it->second;
        });
  };
  auto is_shadow_alias = [&](const std::string& name) {
    return std::ranges::any_of(outer->SelectList(), [&](const auto& item) {
      if (item.name.empty() || !IdentifierEquals(item.name, name)) {
        return false;
      }
      if (IsCol(item.expression)) {
        const auto& c = item.expression->AsColumnValue().GetColumnName();
        if (IdentifierEquals(c.name, name) &&
            (c.schema.empty() || IdentifierEquals(c.schema, dalias))) {
          return false;
        }
      }
      return true;
    });
  };
  auto ns = TryMapNamedExprVector(outer->SelectList(), sub);
  auto nw = sub(outer->WhereClause());
  auto ng = TryMapExprVector(outer->GroupBy(), sub);
  auto nd = TryMapExprVector(outer->DistinctOn(), sub);
  auto nh = sub(outer->Having());
  if (!ns || !nw || !ng || !nd || !nh) {
    return false;
  }
  auto no = outer->OrderBy();
  for (auto& term : no) {
    if (!term.ordinal_resolved && IsCol(term.expression)) {
      const auto& c = term.expression->AsColumnValue().GetColumnName();
      if (c.schema.empty() && is_shadow_alias(c.name)) {
        continue;
      }
    }
    if (!term.ordinal_resolved && term.expression &&
        std::ranges::any_of(
            term.expression->TouchedColumns(), [&](const ColumnName& c) {
              return c.schema.empty() && is_shadow_alias(c.name);
            })) {
      return false;
    }
    auto m = sub(term.expression);
    if (!m) {
      return false;
    }
    term.expression = std::move(*m);
  }
  for (auto& s : sources) {
    for (Expression* slot : {&s.join_condition, &s.unnest}) {
      if (!*slot) {
        continue;
      }
      auto m = sub(*slot);
      if (!m) {
        return false;
      }
      *slot = std::move(*m);
    }
  }
  Expression merged_where = std::move(*nw);
  const size_t on_idx =
      index > 0 ? index : (sources.size() > 1 ? size_t{1} : index);
  if (where_to_on) {
    sources[on_idx].join_condition =
        AndExpr(sources[on_idx].join_condition, *rb_where);
  } else {
    merged_where = AndExpr(std::move(merged_where), *rb_where);
  }
  sources[index].table = base.table;
  sources[index].query = nullptr;
  outer->SetSources(std::move(sources));
  outer->SetWhereClause(std::move(merged_where));
  outer->SetSelectList(std::move(*ns));
  outer->SetOrderBy(std::move(no));
  outer->SetGroupBy(std::move(*ng));
  if (!nd->empty()) {
    outer->SetDistinctOn(std::move(*nd));
  }
  outer->SetHaving(std::move(*nh));
  return true;
}

}  // namespace
}  // namespace select_rewrite_detail

void ExpandStarWithModifiers(
    const NamedExpression& item, const std::string& relation,
    const Schema& schema, std::vector<NamedExpression>* out,
    std::unordered_set<std::string>* resolved_except,
    std::unordered_set<std::string>* resolved_replace) {
  const auto& mods = *item.star_modifiers;
  std::unordered_set<std::string> base_cols;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    base_cols.insert(LoweredStarName(schema.GetColumn(i).Name().name));
  }
  const std::string low_rel = LoweredStarName(relation);
  std::unordered_set<std::string> except;
  for (const auto& entry : mods.except_columns) {
    const std::string low = LoweredStarName(entry);
    const size_t dot = low.find('.');
    if (dot != std::string::npos && low.substr(0, dot) != low_rel) {
      continue;
    }
    const std::string nm = dot == std::string::npos ? low : low.substr(dot + 1);
    if (base_cols.contains(nm)) {
      except.insert(nm);
      resolved_except->insert(low);
    }
  }
  std::unordered_map<std::string, const Expression*> replace;
  for (const auto& r : mods.replace_items) {
    const std::string low = LoweredStarName(r.column);
    if (base_cols.contains(low)) {
      replace.emplace(low, &r.expression);
      resolved_replace->insert(low);
    }
  }
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const std::string& cn = schema.GetColumn(i).Name().name;
    const std::string low = LoweredStarName(cn);
    if (except.contains(low)) {
      continue;
    }
    if (auto it = replace.find(low); it != replace.end()) {
      out->emplace_back(
          cn, MapExpression(
                  *it->second, [](const Expression&) { return true; },
                  [&](const Expression& e) -> Expression {
                    if (IsCol(e)) {
                      const auto& c = e->AsColumnValue().GetColumnName();
                      if (c.name != "*" && c.schema.empty() &&
                          base_cols.contains(LoweredStarName(c.name))) {
                        return ColumnValueExp(ColumnName(relation, c.name));
                      }
                    }
                    return e;
                  }));
    } else {
      out->emplace_back(ColumnName(relation, cn));
    }
  }
}

bool InlineSingleUseCtes(SelectStatement* outer) {
  if ((outer == nullptr) || outer->WithQueries().empty()) {
    return false;
  }
  bool changed = false;
  const size_t max_passes = outer->WithQueries().size();
  for (size_t pass = 0; pass < max_passes; ++pass) {
    std::unordered_set<std::string> names;
    for (const auto& [n, _] : outer->WithQueries()) {
      if (!outer->IsRecursiveWith(n)) {
        names.insert(n);
      }
    }
    if (names.empty()) {
      break;
    }
    std::unordered_map<std::string, size_t> counts;
    CountCteReferencesInStatement(*outer, names, &counts);
    bool inlined = false;
    for (const auto& name : names) {
      const auto it = outer->WithQueries().find(name);
      if (it == outer->WithQueries().end() || !it->second ||
          !it->second->WithQueries().empty() ||
          name.starts_with("__tpcds_pivcte_") || counts[name] != 1) {
        continue;
      }
      std::unordered_map<std::string, size_t> self_counts;
      CountCteReferencesInStatement(*it->second, {name}, &self_counts);
      if (self_counts[name] != 0) {
        continue;
      }
      auto site = FindSingleCteRef(outer, name);
      if ((site.source == nullptr) || site.source->query) {
        continue;
      }
      std::string alias =
          site.source->alias.empty() ? name : site.source->alias;
      if (alias != name && StatementQualifiesName(*outer, name)) {
        continue;
      }
      if (site.in_map_body) {
        if (site.source->sample || site.source->is_lateral) {
          continue;
        }
        auto plain_proj = [&](auto& self, const SelectStatement& p,
                              size_t depth) -> bool {
          if (depth > 16 || p.Sources().size() != 1 || p.IsGroupAll() ||
              p.WhereClause() || !p.OrderBy().empty() ||
              !IsSimpleBlock(p, false, false, false, /*allow_set_op=*/true) ||
              (p.GetSetOperationTree() && p.GetSetOperationTree()->grouped)) {
            return false;
          }
          const auto& in = p.Sources().front();
          if (!IsPlainDerivedSlot(in) || in.join_condition ||
              (!in.table.empty() && outer->WithQueries().contains(in.table))) {
            return false;
          }
          const std::string owner = SourceEffectiveName(in);
          if (!std::ranges::all_of(p.SelectList(), [&](const auto& item) {
                if (!IsCol(item.expression)) {
                  return false;
                }
                const auto& c =
                    item.expression->AsColumnValue().GetColumnName();
                return c.name != "*" && (c.schema.empty() || c.schema == owner);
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
        std::string cname;
        std::shared_ptr<SelectStatement> repl;
        for (const auto& [entry, cons] : outer->WithQueries()) {
          if (outer->IsRecursiveWith(entry) || !cons->WithQueries().empty()) {
            continue;
          }
          for (size_t i = 0; i < cons->Sources().size(); ++i) {
            if (&cons->Sources()[i] != site.source) {
              continue;
            }
            repl = std::make_shared<SelectStatement>(*cons);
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
            std::ranges::any_of(body.SelectList(), [](const auto& item) {
              return relational_detail::ContainsAggregate(item.expression) ||
                     ContainsQueryExpression(item.expression);
            })) {
          continue;
        }
        site.source->query = it->second;
        site.source->table.clear();
        site.source->alias = std::move(alias);
        bool local = true;
        if (body.WhereClause()) {
          std::unordered_set<std::string> loc;
          for (const auto& s : body.Sources()) {
            if (!s.alias.empty()) {
              loc.insert(s.alias);
            }
            if (!s.table.empty()) {
              loc.insert(s.table);
            }
          }
          local = std::ranges::all_of(
              body.WhereClause()->TouchedColumns(), [&](const ColumnName& c) {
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

bool InlineSingleUseGroupedCtes(SelectStatement* outer,
                                TransactionContext& context) {
  if ((outer == nullptr) || outer->WithQueries().empty()) {
    return false;
  }
  std::unordered_set<std::string> names;
  for (const auto& [n, _] : outer->WithQueries()) {
    names.insert(n);
  }
  std::unordered_map<std::string, size_t> counts;
  CountCteReferencesInStatement(*outer, names, &counts);
  std::vector<std::string> inlined;
  auto rw = [&](auto& self, SelectStatement& cons, size_t depth) -> bool {
    if (depth > 16) {
      return false;
    }
    auto srcs = cons.Sources();
    bool ch = false;
    for (auto& src : srcs) {
      if (src.query && src.query->WithQueries().empty() && !src.is_lateral &&
          !src.sample && !src.from_nested_join) {
        auto nested = std::make_shared<SelectStatement>(*src.query);
        if (self(self, *nested, depth + 1)) {
          src.query = std::move(nested);
          ch = true;
        }
        continue;
      }
      auto it = outer->WithQueries().find(src.table);
      if (it == outer->WithQueries().end() || counts[src.table] != 1 ||
          outer->IsRecursiveWith(src.table) || src.query || src.unnest ||
          src.sample || src.is_lateral || src.from_nested_join ||
          src.table.starts_with("__tpcds_pivcte_")) {
        continue;
      }
      const auto& body = *it->second;
      bool has_sq = false;
      VisitStatementClauses(body, [&](const Expression& e) {
        has_sq = has_sq || ContainsQueryExpression(e);
      });
      if (body.GroupBy().empty() || body.IsGroupAll() || body.Having() ||
          body.HasLimit() || body.Offset() != 0 || body.Distinct() ||
          body.HasDistinctOn() || body.Qualify() ||
          !body.WithQueries().empty() || IsSetOp(body) || has_sq ||
          relational_detail::StatementContainsVolatileFunction(body) ||
          std::ranges::any_of(body.Sources(), [&](const auto& in) {
            return in.query || in.unnest || in.sample || in.is_lateral ||
                   in.from_nested_join || names.contains(in.table) ||
                   ContainsQueryExpression(in.join_condition);
          })) {
        continue;
      }
      const std::string name = src.table;
      if (!src.alias.empty() && src.alias != name &&
          StatementQualifiesName(*outer, name)) {
        continue;
      }
      auto restricted =
          depth == 0 && !relational_detail::HasWindowFunctions(body)
              ? relational_detail::PushSingleUseCtePredicates(context, *outer,
                                                              name)
              : nullptr;
      src.query = restricted ? std::move(restricted)
                             : std::make_shared<SelectStatement>(body);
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
    const SelectStatement& s, const std::string& name, bool own, bool with) {
  size_t cnt = 0;
  auto ce = [&](const Expression& e) {
    VisitExpressionQueryNodes(e, [&](const SelectStatement* q) {
      cnt += CountNestedCteRefs(*q, name, true, true);
    });
  };
  for (const auto& src : s.Sources()) {
    if (own && !src.query && !src.unnest && src.table == name) {
      ++cnt;
    }
    ce(src.join_condition);
    ce(src.unnest);
  }
  VisitStatementClauses(s, ce);
  ForEachDirectChildStatement(s, false, [&](const SelectStatement& ch) {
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

Expression FoldSimpleIntArith(
    const Expression& e) {  // NOLINT(misc-no-recursion)
  if (!e || e->Type() != TypeTag::kBinaryExp) {
    return e;
  }
  const auto& b = e->AsBinaryExpression();
  Expression l = FoldSimpleIntArith(b.Left());
  Expression r = FoldSimpleIntArith(b.Right());
  if (l && r && l->Type() == TypeTag::kConstantValue &&
      r->Type() == TypeTag::kConstantValue) {
    const auto& lv = l->AsConstantValue().GetValue();
    const auto& rv = r->AsConstantValue().GetValue();
    int64_t out = 0;
    if (lv.type == ValueType::kInt64 && rv.type == ValueType::kInt64 &&
        ((b.Op() == BinaryOperation::kAdd &&
          !__builtin_add_overflow(lv.value.int_value, rv.value.int_value,
                                  &out)) ||
         (b.Op() == BinaryOperation::kSubtract &&
          !__builtin_sub_overflow(lv.value.int_value, rv.value.int_value,
                                  &out)))) {
      return ConstantValueExp(Value(out));
    }
  }
  return (l.get() != b.Left().get() || r.get() != b.Right().get())
             ? BinaryExpressionExp(std::move(l), b.Op(), std::move(r))
             : e;
}

bool CteBodyTakesRestriction(SelectStatement& body,
                             std::vector<SelectStatement*>* targets,
                             std::unordered_set<std::string>* outputs,
                             std::vector<std::string>* tables_out) {
  if (body.Sources().size() != 1 ||
      !IsSimpleBlock(body, /*allow_group_by=*/true)) {
    return false;
  }
  const auto& src = body.Sources().front();
  if (!IsPlainDerivedSlot(src) || src.join_condition) {
    return false;
  }
  auto collect_passthrough = [&](const SelectStatement& s,
                                 const std::string& qual, auto&& accept) {
    for (const auto& item : s.SelectList()) {
      if (!IsCol(item.expression)) {
        continue;
      }
      const auto& c = item.expression->AsColumnValue().GetColumnName();
      if ((c.schema.empty() || c.schema == qual) && c.name == item.name &&
          accept(c.name)) {
        outputs->insert(item.name);
      }
    }
  };
  if (src.query) {
    SelectStatement& inner = *src.query;
    if (!body.GroupBy().empty() && IsSetOp(inner)) {
      const auto& tree = inner.GetSetOperationTree();
      const auto& kinds = tree ? tree->kinds : inner.SetOperationKinds();
      const auto& rest = tree ? tree->branches : inner.UnionAll();
      SelectStatement* first = tree ? tree->first.get() : &inner;
      if ((first == nullptr) || rest.empty() || kinds.size() != rest.size() ||
          std::ranges::any_of(kinds,
                              [](SetOperationKind k) {
                                return k != SetOperationKind::kUnionAll &&
                                       k != SetOperationKind::kUnion;
                              }) ||
          std::ranges::any_of(rest, [](const auto& b) { return !b; })) {
        return false;
      }
      std::unordered_set<std::string> gkeys;
      if (!ExtractGroupKeyNames(body.GroupBy(), true, &gkeys)) {
        return false;
      }
      std::vector<SelectStatement*> branches{first};
      for (const auto& b : rest) {
        branches.push_back(b.get());
      }
      const size_t ncols = first->SelectList().size();
      if (ncols == 0) {
        return false;
      }
      std::vector<std::string> shared_tbls;
      std::unordered_set<std::string> pass;
      for (size_t bi = 0; bi < branches.size(); ++bi) {
        auto* br = branches[bi];
        if (br->Sources().empty() || br->IsGroupAll() ||
            br->SelectList().size() != ncols ||
            !IsSimpleBlock(*br, false, false, false, /*allow_set_op=*/true)) {
          return false;
        }
        std::vector<std::string> bt;
        for (size_t si = 0; si < br->Sources().size(); ++si) {
          const auto& is = br->Sources()[si];
          if (!IsPlainTableSource(is)) {
            return false;
          }
          if (si == 0 || IsInnerOrCross(is.join_type)) {
            bt.push_back(is.table);
          } else if (is.join_type != JoinType::kLeft) {
            return false;
          }
        }
        std::unordered_set<std::string> bc;
        for (size_t ci = 0; ci < ncols; ++ci) {
          const auto& it = br->SelectList()[ci];
          if (!IsCol(it.expression)) {
            continue;
          }
          const auto& cn = it.expression->AsColumnValue().GetColumnName();
          const std::string hn =
              ExplicitOrColumnOutputName(first->SelectList()[ci]);
          if (!hn.empty() && cn.schema.empty() &&
              IdentifierEquals(cn.name, hn)) {
            bc.insert(hn);
          }
        }
        if (bi == 0) {
          shared_tbls = std::move(bt);
          pass = std::move(bc);
        } else {
          std::erase_if(shared_tbls, [&](const std::string& t) {
            return std::ranges::none_of(bt, [&](const std::string& u) {
              return IdentifierEquals(u, t);
            });
          });
          std::erase_if(pass,
                        [&](const std::string& c) { return !bc.contains(c); });
        }
      }
      if (shared_tbls.empty() || pass.empty()) {
        return false;
      }
      collect_passthrough(body, src.alias, [&](const std::string& n) {
        return gkeys.contains(LoweredStarName(n)) && pass.contains(n);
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
    std::vector<std::string> tbls;
    for (const auto& is : inner.Sources()) {
      if (!IsPlainTableSource(is, true)) {
        return false;
      }
      tbls.push_back(is.table);
    }
    std::unordered_set<std::string> gkeys, in_out;
    if (!ExtractGroupKeyNames(inner.GroupBy(), false, &gkeys) ||
        gkeys.empty()) {
      return false;
    }
    for (const auto& it : inner.SelectList()) {
      if (IsCol(it.expression)) {
        const auto& c = it.expression->AsColumnValue().GetColumnName();
        if (c.name == it.name && gkeys.contains(LoweredStarName(c.name))) {
          in_out.insert(it.name);
        }
      }
    }
    collect_passthrough(body, src.alias, [&](const std::string& n) {
      return in_out.contains(n);
    });
    if (outputs->empty()) {
      return false;
    }
    targets->push_back(&inner);
    *tables_out = std::move(tbls);
    return true;
  }
  if (src.table.empty()) {
    return false;
  }
  std::unordered_set<std::string> gkeys;
  if (!ExtractGroupKeyNames(body.GroupBy(), true, &gkeys)) {
    return false;
  }
  for (const auto& item : body.SelectList()) {
    if (!IsCol(item.expression)) {
      if (!body.GroupBy().empty()) {
        continue;
      }
      return false;
    }
    const auto& c = item.expression->AsColumnValue().GetColumnName();
    if ((!c.schema.empty() && c.schema != src.alias && c.schema != src.table) ||
        c.name != item.name) {
      return false;
    }
    if (gkeys.empty() || gkeys.contains(LoweredStarName(c.name))) {
      outputs->insert(item.name);
    }
  }
  if (outputs->empty()) {
    return false;
  }
  targets->push_back(&body);
  tables_out->push_back(src.table);
  return true;
}

}  // namespace

size_t PushSharedCteRestrictions(SelectStatement* outer,
                                 TransactionContext& ctx) {
  if ((outer == nullptr) || outer->WithQueries().empty()) {
    return 0;
  }
  std::vector<std::string> entries;
  for (const auto& [n, b] : outer->WithQueries()) {
    if (!outer->IsRecursiveWith(n) && b &&
        (outer->RecursiveDepthOf(n) == nullptr)) {
      entries.push_back(n);
    }
  }
  std::ranges::sort(entries);
  size_t pushed = 0;
  for (const auto& name : entries) {
    auto& body = *outer->WithQueries().at(name);
    std::vector<SelectStatement*> targets;
    std::unordered_set<std::string> outputs;
    std::vector<std::string> target_tables;
    if (!CteBodyTakesRestriction(body, &targets, &outputs, &target_tables)) {
      continue;
    }
    std::vector<SelectStatement*> consumers{outer};
    for (const auto& [en, b] : outer->WithQueries()) {
      if (en != name && b) {
        consumers.push_back(b.get());
      }
    }
    std::vector<std::pair<SelectStatement*, std::string>> sites;
    bool ok = true;
    for (auto* cons : consumers) {
      if (CountNestedCteRefs(*cons, name, false, cons != outer) != 0) {
        ok = false;
        break;
      }
      for (const auto& s : cons->Sources()) {
        if (s.table != name) {
          continue;
        }
        if (s.query || s.unnest || s.is_lateral || s.sample ||
            !IsInnerOrCross(s.join_type)) {
          ok = false;
          break;
        }
        sites.emplace_back(cons, s.alias.empty() ? name : s.alias);
      }
    }
    if (!ok || sites.size() < 2) {
      continue;
    }
    Expression disj;
    for (const auto& [cons, alias] : sites) {
      std::vector<Expression> local;
      for (const auto& conj : SplitConjuncts(cons->WhereClause())) {
        if (!conj || !ReferencesOnly(conj, {alias}) ||
            ContainsQueryExpression(conj)) {
          continue;
        }
        Expression stripped = FoldSimpleIntArith(MapExpression(
            conj,
            [](const Expression& e) { return e->Type() != TypeTag::kQueryExp; },
            [&](const Expression& e) -> Expression {
              if (IsCol(e) &&
                  e->AsColumnValue().GetColumnName().schema == alias) {
                return ColumnValueExp(
                    ColumnName("", e->AsColumnValue().GetColumnName().name));
              }
              return e;
            }));
        if (!std::ranges::all_of(
                stripped->TouchedColumns(), [&](const ColumnName& c) {
                  return c.schema.empty() && outputs.contains(c.name);
                })) {
          local.clear();
          break;
        }
        local.push_back(std::move(stripped));
      }
      if (local.empty()) {
        ok = false;
        break;
      }
      Expression r = CombineConjuncts(local);
      disj = disj ? BinaryExpressionExp(disj, BinaryOperation::kOr, r) : r;
    }
    if (!ok) {
      continue;
    }
    std::string chosen = target_tables.front();
    if (target_tables.size() > 1) {
      const auto touched = disj->TouchedColumns();
      if (touched.empty()) {
        continue;
      }
      size_t matches = 0;
      for (const auto& tn : target_tables) {
        auto t = ctx.GetTable(tn);
        if (!t.HasValue()) {
          matches = 0;
          break;
        }
        const auto& sc = t.Value()->GetSchema();
        const size_t hit = std::ranges::count_if(
            touched, [&](const ColumnName& c) { return sc.Offset(c) >= 0; });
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
      if (matches != 1) {
        continue;
      }
    }
    auto tbl = ctx.GetTable(chosen);
    if (!tbl.HasValue()) {
      continue;
    }
    auto stats = ctx.GetStats(chosen);
    if (stats.HasValue() && stats.Value()->Rows() > 0) {
      if (!(stats.Value()->EstimateSelectivity(tbl.Value()->GetSchema(), disj) <
            1.0)) {
        continue;
      }
    } else if (targets.size() <= 1) {
      continue;
    }
    for (auto* t : targets) {
      t->SetWhereClause(AndExpr(t->WhereClause(), disj));
    }
    ++pushed;
  }
  return pushed;
}

bool MergeCompatibleUnionBranches(SelectStatement* outer,
                                  TransactionContext& ctx) {
  if ((outer == nullptr) || outer->UnionAll().empty() || outer->UnionByName() ||
      (outer->GetSetOperationTree() && outer->GetSetOperationTree()->grouped) ||
      std::ranges::any_of(outer->Matches(), [](const SetOperationMatch& m) {
        return m.corresponding || m.by_name || !m.columns.empty();
      })) {
    return false;
  }
  bool all_all = true, all_distinct = true;
  std::vector<SelectStatement*> parts{outer};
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
        !std::ranges::all_of(p.SelectList(), [](const auto& it) {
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
    return std::ranges::equal(a, b, [&](const auto& x, const auto& y) {
      return x.expression && y.expression &&
             (!no_mods || (!x.star_modifiers && !y.star_modifiers)) &&
             ExprAstEquals(x.expression, y.expression);
    });
  };
  for (size_t i = 1; i < parts.size(); ++i) {
    const auto& s = parts[i]->Sources().front();
    if (!IdentifierEquals(s.table, hs.table) ||
        !IdentifierEquals(SourceEffectiveName(s), SourceEffectiveName(hs)) ||
        !lists_eq(hl, parts[i]->SelectList(), false)) {
      return false;
    }
  }
  if (all_all) {
    std::unordered_map<std::string, std::vector<std::optional<Value>>> by_col;
    for (const auto* p : parts) {
      if (ContainsParameterSlot(p->WhereClause())) {
        return false;
      }
      std::unordered_map<std::string, std::optional<Value>> cs;
      for (const auto& c : SplitConjuncts(p->WhereClause())) {
        const ColumnName* cn = nullptr;
        BinaryOperation op{};
        const Value* v = nullptr;
        if (MatchColConst(c, &cn, &op, &v) && op == BinaryOperation::kEquals &&
            !v->IsNull()) {
          cs.emplace(LoweredStarName(cn->name), *v);
        } else if (c && c->Type() == TypeTag::kUnaryExp &&
                   c->AsUnaryExpression().Op() == UnaryOperation::kIsNull &&
                   IsCol(c->AsUnaryExpression().Child())) {
          cs.emplace(LoweredStarName(c->AsUnaryExpression()
                                         .Child()
                                         ->AsColumnValue()
                                         .GetColumnName()
                                         .name),
                     std::nullopt);
        }
      }
      for (const auto& [k, v] : cs) {
        by_col[k].push_back(v);
      }
    }
    const bool disjoint = std::ranges::any_of(by_col, [&](const auto& kv) {
      const auto& vs = kv.second;
      if (vs.size() != parts.size()) {
        return false;
      }
      for (size_t i = 0; i < vs.size(); ++i) {
        for (size_t j = i + 1; j < vs.size(); ++j) {
          if (!vs[i] || !vs[j]) {
            if (vs[i].has_value() == vs[j].has_value()) {
              return false;
            }
          } else if (vs[i]->type != vs[j]->type || *vs[i] == *vs[j]) {
            return false;
          }
        }
      }
      return true;
    });
    if (!disjoint) {
      return false;
    }
  }
  Expression merged;
  for (auto* p : parts) {
    Expression w =
        p->WhereClause() ? p->WhereClause() : ConstantValueExp(Value(true));
    merged = merged ? BinaryExpressionExp(merged, BinaryOperation::kOr, w) : w;
  }
  std::vector<std::vector<NamedExpression>> expanded;
  for (const auto* p : parts) {
    if (!std::ranges::any_of(p->SelectList(), [](const auto& it) {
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
    if (!term.expression ||
        term.expression->Type() != TypeTag::kConstantValue) {
      continue;
    }
    const Value& v = term.expression->AsConstantValue().GetValue();
    if (v.type != ValueType::kInt64 || v.IsNull()) {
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

bool DecorrelateSingleTableLaterals(SelectStatement* outer,
                                    TransactionContext& ctx) {
  if ((outer == nullptr) ||
      std::ranges::any_of(outer->SelectList(), [](const auto& i) {
        return ContainsStar(i.expression);
      })) {
    return false;
  }
  bool changed = false;
  for (size_t idx = 0; idx < outer->Sources().size(); ++idx) {
    auto sources = outer->Sources();
    auto site = sources[idx];
    if (!site.query || !site.is_lateral || site.unnest || site.sample ||
        site.alias.empty() || !site.using_columns.empty() ||
        site.from_nested_join ||
        (!IsInnerOrCross(site.join_type) &&
         site.join_type != JoinType::kLeft)) {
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
    const std::string ialias = SourceEffectiveName(base);
    if (!std::ranges::all_of(inner->SelectList(), [](const auto& i) {
          return !i.name.empty() && IsSafeScalarItem(i.expression) &&
                 !ContainsStar(i.expression);
        })) {
      continue;
    }
    std::vector<std::string> outer_ids;
    for (size_t j = 0; j < idx; ++j) {
      if (!sources[j].alias.empty()) {
        outer_ids.push_back(sources[j].alias);
      }
      if (!sources[j].table.empty()) {
        outer_ids.push_back(sources[j].table);
      }
    }
    auto is_in = [&](const ColumnName& c) {
      return c.schema.empty() ? bschema.Offset(ColumnName("", c.name)) >= 0
                              : (IdentifierEquals(c.schema, ialias) ||
                                 IdentifierEquals(c.schema, base.table));
    };
    auto is_out = [&](const ColumnName& c) {
      return !c.schema.empty() &&
             std::ranges::any_of(outer_ids, [&](const std::string& id) {
               return IdentifierEquals(c.schema, id);
             });
    };
    std::vector<std::pair<Expression, std::string>> corrs;
    std::vector<Expression> rem;
    bool ok = true;
    for (const auto& conj : SplitConjuncts(inner->WhereClause())) {
      if (!conj) {
        continue;
      }
      if (std::ranges::any_of(conj->TouchedColumns(), [&](const auto& c) {
            return is_in(c) && is_out(c);
          })) {
        ok = false;
        break;
      }
      if (conj->Type() == TypeTag::kBinaryExp &&
          conj->AsBinaryExpression().Op() == BinaryOperation::kEquals &&
          IsCol(conj->AsBinaryExpression().Left()) &&
          IsCol(conj->AsBinaryExpression().Right())) {
        const auto& b = conj->AsBinaryExpression();
        const auto& lc = b.Left()->AsColumnValue().GetColumnName();
        const auto& rc = b.Right()->AsColumnValue().GetColumnName();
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
          !std::ranges::all_of(conj->TouchedColumns(), is_in)) {
        ok = false;
        break;
      }
      rem.push_back(conj);
    }
    auto touches_outer = [&](const Expression& e) {
      return e && std::ranges::any_of(e->TouchedColumns(), [&](const auto& c) {
               return c.name != "*" && !is_in(c);
             });
    };
    if (!ok || corrs.empty() ||
        std::ranges::any_of(
            inner->SelectList(),
            [&](const auto& i) { return touches_outer(i.expression); }) ||
        std::ranges::any_of(inner->OrderBy(), [&](const auto& t) {
          return touches_outer(t.expression);
        })) {
      continue;
    }
    auto new_inner = std::make_shared<SelectStatement>(*inner);
    auto ext = new_inner->SelectList();
    bool appended = false;
    for (const auto& [_, in_name] : corrs) {
      bool proj = false;
      for (const auto& it : ext) {
        if (!IdentifierEquals(it.name, in_name)) {
          continue;
        }
        if (!IsCol(it.expression)) {
          ok = false;
          break;
        }
        const auto& pc = it.expression->AsColumnValue().GetColumnName();
        if (!is_in(pc) || !IdentifierEquals(pc.name, in_name)) {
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
        ext.emplace_back(in_name, ColumnValueExp(ColumnName(ialias, in_name)));
      }
    }
    if (!ok) {
      continue;
    }
    new_inner->SetSelectList(std::move(ext));
    new_inner->SetWhereClause(rem.empty() ? Expression{}
                                          : CombineConjuncts(rem));
    Expression on;
    for (const auto& [oe, in_name] : corrs) {
      on = AndExpr(
          std::move(on),
          BinaryExpressionExp(oe, BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName(site.alias, in_name))));
    }
    const SelectStatement saved = *outer;
    site.join_condition = AndExpr(site.join_condition, std::move(on));
    site.query = std::move(new_inner);
    site.is_lateral = false;
    if (site.join_type == JoinType::kCross) {
      site.join_type = JoinType::kInner;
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
  if (t != AggregationType::kCount && t != AggregationType::kSum &&
      t != AggregationType::kAvg && t != AggregationType::kMin &&
      t != AggregationType::kMax) {
    return false;
  }
  if (a.Having() != AggregateHavingModifier::kNone || a.HavingCondition() ||
      a.HasWhereFilter() || !a.InnerOrderBy().empty() || a.InnerLimit() ||
      !a.TrailingArgs().empty() || a.SecondaryArg() || a.IgnoreNulls() ||
      !a.Child()) {
    return false;
  }
  return IsStarColumn(a.Child())
             ? (t == AggregationType::kCount && !a.Distinct())
             : (DerivedExpressionIsImmutable(a.Child()) &&
                !ContainsQueryExpression(a.Child()));
}

bool HavingLiftSafe(const Expression& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return true;
  }
  if (e->Type() == TypeTag::kAggregateExp) {
    return FusableAgg(e->AsAggregateExpression());
  }
  if (ContainsQueryExpression(e) ||
      (e->Type() == TypeTag::kFunctionCallExp &&
       GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) !=
           Volatility::kImmutable)) {
    return false;
  }
  return std::ranges::all_of(ExpressionChildren(e), HavingLiftSafe);
}

bool FusableSiblingBody(const SelectStatement& q) {
  if (q.Sources().size() != 1 || q.GroupBy().empty() || !q.OrderBy().empty() ||
      !IsSimpleBlock(q, true, true) ||
      !IsPlainTableSource(q.Sources()[0], true) ||
      (q.WhereClause() &&
       (!DerivedExpressionIsImmutable(q.WhereClause()) ||
        relational_detail::ContainsAggregate(q.WhereClause()))) ||
      !std::ranges::all_of(q.GroupBy(), IsSafeScalarItem) ||
      !HavingLiftSafe(q.Having())) {
    return false;
  }
  return std::ranges::all_of(q.SelectList(), [&](const NamedExpression& it) {
    if (it.name.empty() || !it.expression || IsStarColumn(it.expression) ||
        ContainsQueryExpression(it.expression)) {
      return false;
    }
    if (std::ranges::any_of(q.GroupBy(), [&](const Expression& k) {
          return ExprAstEquals(k, it.expression);
        })) {
      return true;
    }
    return it.expression->Type() == TypeTag::kAggregateExp &&
           FusableAgg(it.expression->AsAggregateExpression());
  });
}

struct FuseMember {
  size_t index{0};
  std::string alias;
  std::shared_ptr<SelectStatement> body;
  std::unordered_map<std::string, std::string> out_map;
  std::vector<std::pair<Expression, std::string>> agg_map;
};

const std::string* FindAgg(
    const std::vector<std::pair<Expression, std::string>>& m,
    const Expression& e) {
  for (const auto& [k, v] : m) {
    if (ExprAstEquals(k, e)) {
      return &v;
    }
  }
  return nullptr;
}

std::optional<Expression> RebindFused(const Expression& expr,
                                      const FuseMember& m,
                                      const std::string& falias, bool bare,
                                      bool map_aggs) {
  return TryMapExpression(
      expr, [](const Expression&) { return true; },
      [&](const Expression& e, bool* stop) -> std::optional<Expression> {
        if (e->Type() == TypeTag::kAggregateExp) {
          *stop = true;
          if (!map_aggs) {
            return e;
          }
          const auto* fn = FindAgg(m.agg_map, e);
          return fn ? std::optional<Expression>(
                          ColumnValueExp(ColumnName(falias, *fn)))
                    : std::nullopt;
        }
        if (!IsCol(e)) {
          return e;
        }
        const auto& c = e->AsColumnValue().GetColumnName();
        if (c.name == "*") {
          return std::nullopt;
        }
        if ((!c.schema.empty() && IdentifierEquals(c.schema, m.alias)) ||
            (c.schema.empty() && bare)) {
          auto it = m.out_map.find(LoweredStarName(c.name));
          return it == m.out_map.end()
                     ? std::nullopt
                     : std::optional<Expression>(
                           ColumnValueExp(ColumnName(falias, it->second)));
        }
        return (bare && !c.schema.empty()) ? std::nullopt
                                           : std::optional<Expression>(e);
      });
}

}  // namespace

size_t FuseSiblingDerivedAggregates(SelectStatement* outer) {
  if (const char* h = platform::GetEnv("TINYLAMB_FUSE_SIBLING_AGG");
      (h != nullptr) && std::string_view(h) == "0") {
    return 0;
  }
  if ((outer == nullptr) || outer->Sources().size() < 2 || IsSetOp(*outer)) {
    return 0;
  }
  std::unordered_map<std::string, std::vector<FuseMember>> cands;
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    const auto& s = outer->Sources()[i];
    if (!s.query || s.alias.empty() || !IsInnerOrCross(s.join_type) ||
        !FusableSiblingBody(*s.query)) {
      continue;
    }
    const auto& b = *s.query;
    std::string sig =
        b.Sources()[0].table + '\x1f' + b.Sources()[0].alias + '\x1f';
    for (const auto& k : b.GroupBy()) {
      const std::string t = k->ToString();
      sig += std::to_string(t.size()) + ':' + t;
    }
    cands[std::move(sig)].push_back({i, s.alias, s.query, {}, {}});
  }
  std::vector<FuseMember>* grp = nullptr;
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
  const auto& rkeys = rep.body->GroupBy();
  auto projects_key = [](const FuseMember& m, std::string_view out,
                         std::string_view kc) {
    return std::ranges::any_of(m.body->SelectList(), [&](const auto& it) {
      if (!IsCol(it.expression)) {
        return false;
      }
      const auto& ic = it.expression->AsColumnValue().GetColumnName();
      return IdentifierEquals(it.name.empty() ? ic.name : it.name, out) &&
             IdentifierEquals(ic.name, kc);
    });
  };
  for (size_t a = 0; a < members.size(); ++a) {
    for (size_t b = a + 1; b < members.size(); ++b) {
      if (IdentifierEquals(members[a].alias, members[b].alias)) {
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
      const auto& kn = k->AsColumnValue().GetColumnName().name;
      auto binds = [&](const Expression& e) {
        if (!e || e->Type() != TypeTag::kBinaryExp ||
            e->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
          return false;
        }
        const auto& eq = e->AsBinaryExpression();
        if (!IsCol(eq.Left()) || !IsCol(eq.Right())) {
          return false;
        }
        const auto& l = eq.Left()->AsColumnValue().GetColumnName();
        const auto& r = eq.Right()->AsColumnValue().GetColumnName();
        return (IdentifierEquals(l.schema, rep.alias) &&
                IdentifierEquals(r.schema, mem.alias) &&
                projects_key(rep, l.name, kn) &&
                projects_key(mem, r.name, kn)) ||
               (IdentifierEquals(l.schema, mem.alias) &&
                IdentifierEquals(r.schema, rep.alias) &&
                projects_key(mem, l.name, kn) && projects_key(rep, r.name, kn));
      };
      if (!std::ranges::any_of(on_c, binds) &&
          !std::ranges::any_of(wh_c, binds)) {
        return 0;
      }
    }
  }
  const std::string falias = "__fagg" + std::to_string(rep.index);
  std::unordered_set<std::string> forbidden;
  for (size_t mi = 0; mi < members.size(); ++mi) {
    auto& m = members[mi];
    size_t slot = 0;
    const auto& mkeys = m.body->GroupBy();
    for (const auto& it : m.body->SelectList()) {
      const std::string low = LoweredStarName(it.name);
      forbidden.insert(low);
      auto kit = std::ranges::find_if(mkeys, [&](const Expression& k) {
        return ExprAstEquals(k, it.expression);
      });
      if (kit != mkeys.end()) {
        m.out_map[low] = "__fk" + std::to_string(kit - mkeys.begin());
      } else {
        std::string fn =
            "__fa" + std::to_string(mi) + "_" + std::to_string(slot++);
        m.agg_map.emplace_back(it.expression, fn);
        m.out_map[low] = std::move(fn);
      }
    }
    auto collect = [&](auto& self, const Expression& e) -> void {
      if (!e) {
        return;
      }
      if (e->Type() == TypeTag::kAggregateExp) {
        if (!FindAgg(m.agg_map, e)) {
          m.agg_map.emplace_back(
              e, "__fa" + std::to_string(mi) + "_" + std::to_string(slot++));
        }
        return;
      }
      for (const auto& c : ExpressionChildren(e)) {
        self(self, c);
      }
    };
    collect(collect, m.body->Having());
  }
  auto unsafe = [&](const Expression& e) {
    return AnyExpressionNode(e, [&](const Expression& n) {
      if (n->Type() == TypeTag::kQueryExp) {
        return true;
      }
      if (!IsCol(n)) {
        return false;
      }
      const auto& c = n->AsColumnValue().GetColumnName();
      return c.name != "*" && c.schema.empty() &&
             forbidden.contains(LoweredStarName(c.name));
    });
  };
  bool bad = std::ranges::any_of(outer->SelectList(), [](const auto& it) {
    return IsStarColumn(it.expression);
  });
  VisitStatementClauses(*outer,
                        [&](const Expression& e) { bad = bad || unsafe(e); });
  for (const auto& s : outer->Sources()) {
    bad = bad || unsafe(s.join_condition);
  }
  for (const auto& d : outer->DistinctOn()) {
    bad = bad || std::ranges::any_of(members, [&](const FuseMember& m) {
            return RefsQualifier(d, m.alias);
          });
  }
  if (bad) {
    return 0;
  }

  std::vector<NamedExpression> fused_list;
  fused_list.reserve(rkeys.size());
  for (size_t k = 0; k < rkeys.size(); ++k) {
    fused_list.emplace_back("__fk" + std::to_string(k), rkeys[k]);
  }
  std::vector<Expression> appended;
  Expression inner_having;
  for (const auto& m : members) {
    const Expression& mw = m.body->WhereClause();
    for (const auto& [ae, fn] : m.agg_map) {
      if (mw) {
        const auto& a = ae->AsAggregateExpression();
        Expression br = IsStarColumn(a.Child())
                            ? ConstantValueExp(Value(int64_t{1}))
                            : a.Child();
        fused_list.emplace_back(
            fn, std::make_shared<AggregateExpression>(
                    a.GetType(), CaseExpressionExp({{mw, br}}, nullptr),
                    a.Distinct()));
      } else {
        fused_list.emplace_back(fn, ae);
      }
    }
    if (m.body->Having()) {
      auto lifted = RebindFused(m.body->Having(), m, falias, true, true);
      if (!lifted) {
        return 0;
      }
      appended.push_back(std::move(*lifted));
      if (auto il = RebindFused(m.body->Having(), m, "", true, true)) {
        inner_having = AndExpr(std::move(inner_having), std::move(*il));
      }
    }
    if (mw) {
      const std::string fw = "__fw" + std::to_string(m.index);
      fused_list.emplace_back(
          fw, AggregateExpressionExp(
                  AggregationType::kCount,
                  CaseExpressionExp({{mw, ConstantValueExp(Value(int64_t{1}))}},
                                    nullptr)));
      auto gt0 = [&](const std::string& q) {
        return BinaryExpressionExp(ColumnValueExp(ColumnName(q, fw)),
                                   BinaryOperation::kGreaterThan,
                                   ConstantValueExp(Value(int64_t{0})));
      };
      appended.push_back(gt0(falias));
      inner_having = AndExpr(std::move(inner_having), gt0(""));
    }
  }
  auto rebind_all = [&](const Expression& e,
                        bool map_aggs) -> std::optional<Expression> {
    std::optional<Expression> cur = e;
    for (const auto& m : members) {
      if (!cur || !*cur) {
        break;
      }
      cur = RebindFused(*cur, m, falias, false, map_aggs);
    }
    return cur;
  };
  auto rb = [&](const Expression& e) { return rebind_all(e, false); };
  auto is_mem = [&](size_t i) {
    return std::ranges::any_of(members,
                               [i](const auto& m) { return m.index == i; });
  };
  Expression rep_cond;
  for (const auto& m : members) {
    const auto& jc = outer->Sources()[m.index].join_condition;
    if (!jc) {
      continue;
    }
    auto r = rebind_all(jc, true);
    if (!r) {
      return 0;
    }
    if (rep.index == 0) {
      appended.push_back(std::move(*r));
    } else {
      rep_cond = AndExpr(std::move(rep_cond), std::move(*r));
    }
  }
  std::vector<Expression> kept_conds(outer->Sources().size());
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
  auto rw = rb(outer->WhereClause());
  auto rs = TryMapNamedExprVector(outer->SelectList(), rb);
  auto rg = TryMapExprVector(outer->GroupBy(), rb);
  auto rh = rb(outer->Having());
  auto rq = rb(outer->Qualify());
  auto rd = TryMapExprVector(outer->DistinctOn(), rb);
  if (!rw || !rs || !rg || !rh || !rq || !rd) {
    return 0;
  }
  auto ro = outer->OrderBy();
  for (auto& term : ro) {
    if (!term.expression) {
      continue;
    }
    if (std::ranges::any_of(members, [&](const auto& m) {
          return RefsQualifier(term.expression, m.alias);
        })) {
      auto it = std::ranges::find_if(outer->SelectList(), [&](const auto& si) {
        return si.expression && ExprAstEquals(si.expression, term.expression);
      });
      if (it == outer->SelectList().end() || it->name.empty()) {
        return 0;
      }
      term.expression = ColumnValueExp(ColumnName("", it->name));
    } else {
      auto r = rb(term.expression);
      if (!r) {
        return 0;
      }
      term.expression = std::move(*r);
    }
  }
  std::vector<SelectSource> sources;
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    const auto& s = outer->Sources()[i];
    if (i == rep.index) {
      sources.emplace_back("", falias, s.query, s.join_type, rep_cond);
    } else if (!is_mem(i)) {
      SelectSource kept = s;
      kept.join_condition = kept_conds[i];
      sources.push_back(std::move(kept));
    }
  }
  rep.body->SetSelectList(std::move(fused_list));
  rep.body->SetWhereClause(nullptr);
  rep.body->SetHaving(std::move(inner_having));
  outer->SetSources(std::move(sources));
  Expression where = std::move(*rw);
  for (auto& c : appended) {
    where = AndExpr(std::move(where), std::move(c));
  }
  outer->SetWhereClause(std::move(where));
  outer->SetSelectList(std::move(*rs));
  outer->SetGroupBy(std::move(*rg));
  outer->SetHaving(std::move(*rh));
  outer->SetQualify(std::move(*rq));
  if (!rd->empty()) {
    outer->SetDistinctOn(std::move(*rd));
  }
  outer->SetOrderBy(std::move(ro));
  return 1;
}

bool FlattenDerivedSources(SelectStatement* outer, TransactionContext& ctx,
                           const LiftedCtes* lifted) {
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
  const char* h = platform::GetEnv("TINYLAMB_SCALAR_FN_CASCADES");
  if ((h != nullptr) && std::string_view(h) == "1" &&
      outer->Sources().size() == 1 && outer->Sources()[0].query &&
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

bool TryNarrowCteBody(SelectStatement* body, const SelectStatement& outer,
                      const std::vector<std::string>& site_aliases) {
  if ((body == nullptr) || site_aliases.empty() ||
      body->Sources().size() != 1 || body->WithTies() ||
      !IsSimpleBlock(*body) ||
      !IsPlainTableSource(body->Sources().front(), false, false, true) ||
      body->Sources().front().join_type != JoinType::kCross ||
      std::ranges::any_of(body->SelectList(), [](const auto& it) {
        return ContainsStar(it.expression);
      })) {
    return false;
  }
  std::unordered_map<std::string, ColumnName> out_to_base;
  for (const auto& it : body->SelectList()) {
    if (!it.name.empty() && IsCol(it.expression)) {
      out_to_base.emplace(LoweredStarName(it.name),
                          it.expression->AsColumnValue().GetColumnName());
    }
  }
  if (out_to_base.empty()) {
    return false;
  }
  struct ColBounds {
    bool usable{true};
    std::optional<Value> lo, hi, eq;
  };
  struct Site {
    bool dead{false};
    std::unordered_map<std::string, ColBounds> cols;
  };
  std::unordered_map<std::string, size_t> sidx;
  for (size_t i = 0; i < site_aliases.size(); ++i) {
    sidx.emplace(LoweredStarName(site_aliases[i]), i);
  }
  std::vector<Site> sites(site_aliases.size());
  for (const auto& conj : SplitConjuncts(outer.WhereClause())) {
    const ColumnName* cn = nullptr;
    BinaryOperation op{};
    const Value* val = nullptr;
    if (!MatchColConst(conj, &cn, &op, &val) || val->IsNull()) {
      continue;
    }
    auto sit = sidx.find(LoweredStarName(cn->schema));
    if (sit == sidx.end() || sites[sit->second].dead) {
      continue;
    }
    const std::string key = LoweredStarName(cn->name);
    if (!out_to_base.contains(key)) {
      continue;
    }
    auto& b = sites[sit->second].cols[key];
    if (!b.usable) {
      continue;
    }
    if (op == BinaryOperation::kEquals) {
      if (!b.eq) {
        b.eq = *val;
      } else if (b.eq->type != val->type) {
        b = ColBounds{.usable = false,
                      .lo = std::nullopt,
                      .hi = std::nullopt,
                      .eq = std::nullopt};
      } else if (!(*b.eq == *val)) {
        sites[sit->second].dead = true;
        sites[sit->second].cols.clear();
      }
      continue;
    }
    const bool is_lo = op == BinaryOperation::kGreaterThan ||
                       op == BinaryOperation::kGreaterThanEquals;
    auto& slot = is_lo ? b.lo : b.hi;
    if (slot && slot->type != val->type) {
      b = ColBounds{.usable = false,
                    .lo = std::nullopt,
                    .hi = std::nullopt,
                    .eq = std::nullopt};
    } else if (!slot || (is_lo ? (*slot < *val) : (*val < *slot))) {
      slot = *val;
    }
  }
  std::vector<Expression> injected;
  for (const auto& [out, bcol] : out_to_base) {
    bool all_lo = true, all_hi = true, all_eq = true, usable = true,
         live = false;
    std::optional<Value> lo, hi, eq;
    auto merge = [](bool& all, std::optional<Value>& acc,
                    const std::optional<Value>& cur, auto&& pick) {
      if (!cur || (acc && acc->type != cur->type)) {
        all = false;
      } else if (!acc) {
        acc = cur;
      } else {
        pick(*acc, *cur, all);
      }
    };
    for (const auto& s : sites) {
      if (s.dead) {
        continue;
      }
      live = true;
      auto it = s.cols.find(out);
      if (it == s.cols.end() || !it->second.usable) {
        all_lo = all_hi = all_eq = false;
        if (it != s.cols.end()) {
          usable = false;
        }
        continue;
      }
      merge(all_lo, lo, it->second.lo, [](Value& a, const Value& c, bool&) {
        if (c < a) {
          a = c;
        }
      });
      merge(all_hi, hi, it->second.hi, [](Value& a, const Value& c, bool&) {
        if (a < c) {
          a = c;
        }
      });
      merge(all_eq, eq, it->second.eq, [](Value& a, const Value& c, bool& ok) {
        if (!(a == c)) {
          ok = false;
        }
      });
    }
    if (!live || !usable) {
      continue;
    }
    if (all_eq && eq) {
      injected.push_back(BinaryExpressionExp(ColumnValueExp(bcol),
                                             BinaryOperation::kEquals,
                                             ConstantValueExp(*eq)));
      continue;
    }
    if (all_lo && lo) {
      injected.push_back(BinaryExpressionExp(
          ColumnValueExp(bcol), BinaryOperation::kGreaterThanEquals,
          ConstantValueExp(*lo)));
    }
    if (all_hi && hi) {
      injected.push_back(BinaryExpressionExp(ColumnValueExp(bcol),
                                             BinaryOperation::kLessThanEquals,
                                             ConstantValueExp(*hi)));
    }
  }
  if (injected.empty()) {
    return false;
  }
  auto cs = SplitConjuncts(body->WhereClause());
  cs.insert(cs.end(), injected.begin(), injected.end());
  body->SetWhereClause(CombineConjuncts(cs));
  return true;
}

namespace {

bool ReduceGroupByFdOne(SelectStatement* s, TransactionContext& ctx) {
  if ((s == nullptr) || s->GroupBy().size() < 2 || s->IsGroupAll() ||
      s->HasDistinctOn() || s->WithTies()) {
    return false;
  }
  std::vector<std::shared_ptr<Table>> holders;
  std::vector<GroupingRelation> rels;
  if (!CollectPlainBaseRelations(*s, ctx, true, false, &holders, &rels)) {
    return false;
  }
  auto is_pk = [](const GroupingRelation& r, std::string_view n) {
    const int off = r.schema->Offset(ColumnName("", n));
    return off >= 0 && r.schema->GetColumn(static_cast<size_t>(off))
                               .GetConstraint()
                               .ctype == Constraint::kPrimaryKey;
  };
  std::vector<std::pair<GroupingRelation, const ColumnName*>> keys;
  std::unordered_set<std::string> certified;
  for (const auto& k : s->GroupBy()) {
    if (!IsCol(k)) {
      return false;
    }
    const auto* cn = &k->AsColumnValue().GetColumnName();
    GroupingRelation r;
    if (!ResolveGroupingColumn(rels, *cn, &r)) {
      return false;
    }
    if (is_pk(r, cn->name)) {
      certified.insert(r.name);
    }
    keys.emplace_back(std::move(r), cn);
  }
  if (certified.empty()) {
    return false;
  }
  std::vector<Expression> reduced;
  std::vector<std::pair<std::string, std::string>> kept;
  for (size_t i = 0; i < keys.size(); ++i) {
    if (certified.contains(keys[i].first.name) &&
        !is_pk(keys[i].first, keys[i].second->name)) {
      continue;
    }
    kept.emplace_back(keys[i].first.name, keys[i].second->name);
    reduced.push_back(s->GroupBy()[i]);
  }
  if (reduced.empty() || reduced.size() == s->GroupBy().size()) {
    return false;
  }
  const auto aliases = CollectSelectAliases(*s);
  auto functional = [&](auto& self, const Expression& e) -> bool {
    if (!e || e->Type() == TypeTag::kAggregateExp) {
      return true;
    }
    if (e->Type() == TypeTag::kWindowFunctionExp ||
        e->Type() == TypeTag::kQueryExp) {
      return false;
    }
    if (IsCol(e)) {
      const auto& c = e->AsColumnValue().GetColumnName();
      GroupingRelation r;
      if (!ResolveGroupingColumn(rels, c, &r)) {
        return false;
      }
      return certified.contains(r.name) ||
             std::ranges::any_of(kept, [&](const auto& p) {
               return p.first == r.name && IdentifierEquals(p.second, c.name);
             });
    }
    return std::ranges::all_of(ExpressionChildren(e), [&](const Expression& c) {
      return self(self, c);
    });
  };
  auto check = [&](const Expression& e) {
    return functional(functional, SubstituteSelectAliases(e, aliases, false));
  };
  if (!std::ranges::all_of(s->SelectList(),
                           [&](const auto& i) {
                             return functional(functional, i.expression);
                           }) ||
      !check(s->Having()) || (s->Qualify() && !check(s->Qualify())) ||
      !std::ranges::all_of(
          s->OrderBy(), [&](const auto& o) { return check(o.expression); })) {
    return false;
  }
  s->SetGroupBy(std::move(reduced));
  return true;
}

bool ReduceGroupByFdImpl(  // NOLINT(misc-no-recursion)
    SelectStatement* s, TransactionContext& ctx,
    std::unordered_set<SelectStatement*>* visited) {
  if (s == nullptr) {
    return false;
  }
  bool ch = false;
  if (IsSetOp(*s)) {
    for (const auto& [n, b] : s->WithQueries()) {
      if (!s->IsRecursiveWith(n) && b) {
        ch |= ReduceGroupByFdImpl(b.get(), ctx, visited);
      }
    }
  }
  return VisitSetOpLeavesAndSync(
             s, visited,
             [&](SelectStatement* leaf) {
               bool lc = false;
               for (const auto& [n, b] : leaf->WithQueries()) {
                 if (!leaf->IsRecursiveWith(n) && b) {
                   lc |= ReduceGroupByFdImpl(b.get(), ctx, visited);
                 }
               }
               for (const auto& src : leaf->Sources()) {
                 if (src.query && !src.is_lateral) {
                   lc |= ReduceGroupByFdImpl(src.query.get(), ctx, visited);
                 }
               }
               return ReduceGroupByFdOne(leaf, ctx) || lc;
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

bool ReduceGroupByFunctionalDependencies(SelectStatement* select,
                                         TransactionContext& ctx) {
  std::unordered_set<SelectStatement*> visited;
  return ReduceGroupByFdImpl(select, ctx, &visited);
}

bool StripIdempotentDistinctAggregates(  // NOLINT(misc-no-recursion)
    SelectStatement* s) {
  if (s == nullptr) {
    return false;
  }
  bool ch = false;
  ForEachDirectChildStatement(*s, true, [&](const SelectStatement& c) {
    ch |= StripIdempotentDistinctAggregates(const_cast<SelectStatement*>(&c));
  });
  auto strip = [](const Expression& expr, bool* out_ch) {
    return MapExpression(
        expr,
        [](const Expression& e) {
          return e->Type() != TypeTag::kAggregateExp &&
                 e->Type() != TypeTag::kWindowFunctionExp &&
                 e->Type() != TypeTag::kQueryExp;
        },
        [&](const Expression& e) -> Expression {
          if (e->Type() != TypeTag::kAggregateExp) {
            return e;
          }
          const auto& a = e->AsAggregateExpression();
          const auto t = a.GetType();
          const bool idem =
              t == AggregationType::kMin || t == AggregationType::kMax ||
              t == AggregationType::kLogicalAnd ||
              t == AggregationType::kLogicalOr ||
              t == AggregationType::kBitAnd || t == AggregationType::kBitOr;
          if (!a.Distinct() || a.NeedsGroupContext() || !idem) {
            return e;
          }
          auto cp = std::make_shared<AggregateExpression>(t, a.Child(), false);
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
          cp->SetInnerGroupBy(a.InnerGroupBy());
          *out_ch = true;
          return cp;
        });
  };
  ch |= RewriteExprFieldVec(s->SelectList(), strip,
                            [&](auto v) { s->SetSelectList(std::move(v)); });
  if (s->Having()) {
    bool hc = false;
    Expression h = strip(s->Having(), &hc);
    if (hc) {
      s->SetHaving(std::move(h));
      ch = true;
    }
  }
  ch |= RewriteExprFieldVec(s->OrderBy(), strip,
                            [&](auto v) { s->SetOrderBy(std::move(v)); });
  return ch;
}

bool PushHavingExtremumBounds(SelectStatement* s, TransactionContext& ctx) {
  if ((s == nullptr) || !s->Having() || IsSetOp(*s) || s->Qualify() ||
      s->HasDistinctOn() || ContainsQueryExpression(s->Having())) {
    return false;
  }
  for (size_t i = 1; i < s->Sources().size(); ++i) {
    const auto jt = s->Sources()[i].join_type;
    if (jt == JoinType::kRight || jt == JoinType::kFull) {
      return false;
    }
  }
  std::vector<std::shared_ptr<Table>> holders;
  std::vector<GroupingRelation> rels;
  if (!CollectPlainBaseRelations(*s, ctx, false, true, &holders, &rels)) {
    return false;
  }
  auto resolve_col = [&](const ColumnName& raw, ColumnName* out,
                         ValueType* ty = nullptr) {
    GroupingRelation r;
    if (!ResolveGroupingColumn(rels, raw, &r) || !r.schema) {
      return false;
    }
    const int off = r.schema->Offset(ColumnName("", raw.name));
    if (off < 0) {
      return false;
    }
    const auto& cd = r.schema->GetColumn(static_cast<size_t>(off));
    *out = ColumnName(r.name, cd.Name().name);
    if (ty) {
      *ty = cd.Type();
    }
    return true;
  };
  const auto aliases = CollectSelectAliases(*s);
  auto sub = [&](const Expression& e) {
    return SubstituteSelectAliases(e, aliases, true);
  };
  bool ok = true;
  std::vector<const AggregateExpression*> aggs;
  auto collect = [&](auto& self, const Expression& e) -> void {
    if (!e || !ok) {
      return;
    }
    if (e->Type() == TypeTag::kWindowFunctionExp ||
        e->Type() == TypeTag::kQueryExp) {
      ok = false;
    } else if (e->Type() == TypeTag::kAggregateExp) {
      aggs.push_back(&e->AsAggregateExpression());
    } else {
      for (const auto& c : ExpressionChildren(e)) {
        self(self, c);
      }
    }
  };
  const Expression rh = sub(s->Having());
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

  std::unordered_set<ColumnName> gcols;
  if (!s->IsGroupAll()) {
    for (const auto& gk : s->GroupBy()) {
      Expression rg = sub(gk);
      ColumnName cn;
      if (!IsCol(rg) ||
          !resolve_col(rg->AsColumnValue().GetColumnName(), &cn)) {
        return false;
      }
      gcols.insert(std::move(cn));
    }
  }
  auto grouped_ok = [&](auto& self, const Expression& e) -> bool {
    if (!e || e->Type() == TypeTag::kAggregateExp) {
      return true;
    }
    if (IsCol(e)) {
      ColumnName cn;
      return resolve_col(e->AsColumnValue().GetColumnName(), &cn) &&
             gcols.contains(cn);
    }
    return std::ranges::all_of(ExpressionChildren(e), [&](const Expression& c) {
      return self(self, c);
    });
  };
  if (!grouped_ok(grouped_ok, rh) ||
      !std::ranges::all_of(s->SelectList(),
                           [&](const auto& i) {
                             return grouped_ok(grouped_ok, i.expression);
                           }) ||
      !std::ranges::all_of(s->OrderBy(), [&](const auto& t) {
        return grouped_ok(grouped_ok, sub(t.expression));
      })) {
    return false;
  }
  const auto ext = aggs[0]->GetType();
  if (ext != AggregationType::kMax && ext != AggregationType::kMin) {
    return false;
  }
  ColumnName target;
  ValueType dom = ValueType::kNull;
  for (size_t i = 0; i < aggs.size(); ++i) {
    const auto& a = *aggs[i];
    ColumnName cn;
    ValueType ty = ValueType::kNull;
    if (a.GetType() != ext || a.NeedsGroupContext() || a.HasWhereFilter() ||
        !a.InnerGroupBy().empty() || !IsCol(a.Child()) ||
        !resolve_col(a.Child()->AsColumnValue().GetColumnName(), &cn, &ty)) {
      return false;
    }
    if (i == 0) {
      target = std::move(cn);
      dom = ty;
    } else if (cn != target) {
      return false;
    }
  }
  if (dom != ValueType::kInt64 && dom != ValueType::kDate &&
      dom != ValueType::kVarChar) {
    return false;
  }
  auto existing = SplitConjuncts(s->WhereClause());
  Expression where = s->WhereClause();
  bool pushed = false;
  for (const auto& conj : SplitConjuncts(rh)) {
    if (!conj || conj->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& b = conj->AsBinaryExpression();
    auto op = b.Op();
    Expression l = b.Left(), r = b.Right();
    if (l && r && l->Type() == TypeTag::kConstantValue &&
        r->Type() == TypeTag::kAggregateExp) {
      op = FlipComparisonOp(op).value_or(op);
      std::swap(l, r);
    }
    if (!l || !r || l->Type() != TypeTag::kAggregateExp ||
        r->Type() != TypeTag::kConstantValue) {
      continue;
    }
    const auto& cv = r->AsConstantValue().GetValue();
    if (cv.IsNull() || cv.type != dom) {
      continue;
    }
    const bool valid = (ext == AggregationType::kMax &&
                        (op == BinaryOperation::kGreaterThan ||
                         op == BinaryOperation::kGreaterThanEquals)) ||
                       (ext == AggregationType::kMin &&
                        (op == BinaryOperation::kLessThan ||
                         op == BinaryOperation::kLessThanEquals));
    if (!valid) {
      continue;
    }
    Expression bound = BinaryExpressionExp(ColumnValueExp(target), op, r);
    if (std::ranges::none_of(existing, [&](const Expression& w) {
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

bool RecursiveCteLiftable(const SelectStatement& outer,
                          const std::string& name) {
  if (std::ranges::count_if(outer.Sources(), [&](const auto& s) {
        return s.table == name;
      }) != 1) {
    return false;
  }
  auto it = outer.WithQueries().find(name);
  if (it == outer.WithQueries().end() || !it->second) {
    return false;
  }
  std::unordered_set<std::string> names;
  for (const auto& [n, _] : outer.WithQueries()) {
    names.insert(n);
  }
  std::unordered_map<std::string, size_t> total, body_refs;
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
  std::unordered_set<std::string> outs;
  for (const auto& item : it->second->SelectList()) {
    if (item.name.empty() || !outs.insert(LoweredStarName(item.name)).second) {
      return false;
    }
  }
  return !outs.empty();
}

bool HoistDuplicateDerivedTablesToCte(SelectStatement* select) {
  if ((select == nullptr) || IsSetOp(*select)) {
    return false;
  }
  auto hoistable = [](const SelectSource& src) {
    if (!src.query || !IsPlainDerivedSlot(src)) {
      return false;
    }
    const auto& q = *src.query;
    if (!q.WithQueries().empty() || IsSetOp(q) || q.SelectList().empty() ||
        q.Sources().empty() || SelectListHasStarOrModifiers(q) ||
        TpcdsStmtHasParam(q) ||
        relational_detail::StatementContainsVolatileFunction(q) ||
        (q.GroupBy().empty() && !q.Having() &&
         !ContainsQueryExpression(q.WhereClause()))) {
      return false;
    }
    std::unordered_set<std::string> outs, locals;
    for (const auto& it : q.SelectList()) {
      const std::string n = ExplicitOrColumnOutputName(it);
      if (n.empty() || !outs.insert(LoweredStarName(n)).second) {
        return false;
      }
    }
    for (const auto& s : q.Sources()) {
      if (s.table.empty() || s.query || s.is_lateral || s.unnest || s.sample ||
          s.from_nested_join) {
        return false;
      }
      locals.insert(LoweredStarName(s.table));
      if (!s.alias.empty()) {
        locals.insert(LoweredStarName(s.alias));
      }
    }
    auto self_ok = [&](auto& self, const Expression& e) -> bool {
      if (!e) {
        return true;
      }
      if (e->Type() == TypeTag::kQueryExp) {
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
          sl.insert(LoweredStarName(ss.table));
          if (!ss.alias.empty()) {
            sl.insert(LoweredStarName(ss.alias));
          }
        }
        bool ok = true;
        VisitStatementClauses(*sq.Query(), [&](const Expression& se) {
          if (se && ok) {
            ok = std::ranges::all_of(se->TouchedColumns(), [&](const auto& c) {
              return c.schema.empty() || sl.contains(LoweredStarName(c.schema));
            });
          }
        });
        return ok;
      }
      if (IsCol(e)) {
        const auto& c = e->AsColumnValue().GetColumnName();
        return c.schema.empty() || locals.contains(LoweredStarName(c.schema));
      }
      return std::ranges::all_of(
          ExpressionChildren(e),
          [&](const Expression& c) { return self(self, c); });
    };
    bool ok = true;
    VisitStatementClauses(
        q, [&](const Expression& e) { ok = ok && self_ok(self_ok, e); });
    return ok;
  };
  std::unordered_map<std::string, std::vector<SelectSource*>> by_fp;
  std::vector<std::string> order;
  auto collect = [&](auto& self, SelectStatement* cur, int depth) -> void {
    if (!cur || depth > 3) {
      return;
    }
    for (auto& src : const_cast<std::vector<SelectSource>&>(cur->Sources())) {
      if (!src.query) {
        continue;
      }
      if (hoistable(src)) {
        std::string fp = src.query->Fingerprint();
        auto& b = by_fp[fp];
        if (b.empty()) {
          order.push_back(fp);
        }
        b.push_back(&src);
      }
      if (!src.is_lateral && !src.unnest && !src.sample &&
          src.query->WithQueries().empty() && !IsSetOp(*src.query)) {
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
    std::string cn;
    do {
      cn = "__cse_dt_" + std::to_string(next_id++);
    } while (select->WithQueries().contains(cn));
    select->AddWithQuery(cn,
                         std::make_shared<SelectStatement>(*sites[0]->query));
    for (auto* s : sites) {
      s->table = cn;
      s->query.reset();
    }
    hoisted = true;
  }
  return hoisted;
}

namespace {

bool SafeQualifyConjunct(const Expression& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return false;
  }
  switch (e->Type()) {
    case TypeTag::kColumnValue:
      return e->AsColumnValue().GetColumnName().name != "*";
    case TypeTag::kConstantValue:
      return IsNonParamConstant(e);
    case TypeTag::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      using B = BinaryOperation;
      switch (b.Op()) {
        case B::kEquals:
        case B::kNotEquals:
        case B::kLessThan:
        case B::kLessThanEquals:
        case B::kGreaterThan:
        case B::kGreaterThanEquals:
        case B::kLike:
        case B::kNotLike:
        case B::kIsDistinctFrom:
        case B::kIsNotDistinctFrom:
        case B::kAnd:
        case B::kOr:
        case B::kXor:
          return SafeQualifyConjunct(b.Left()) &&
                 SafeQualifyConjunct(b.Right());
        default:
          return false;
      }
    }
    case TypeTag::kUnaryExp: {
      const auto& u = e->AsUnaryExpression();
      using U = UnaryOperation;
      switch (u.Op()) {
        case U::kIsNull:
        case U::kIsNotNull:
        case U::kIsTrue:
        case U::kIsNotTrue:
        case U::kIsFalse:
        case U::kIsNotFalse:
        case U::kNot:
          return SafeQualifyConjunct(u.Child());
        default:
          return false;
      }
    }
    case TypeTag::kInExp:
    case TypeTag::kCaseExp: {
      const auto ch = ExpressionChildren(e);
      return !ch.empty() && std::ranges::all_of(ch, SafeQualifyConjunct);
    }
    case TypeTag::kFunctionCallExp: {
      static constexpr std::array<std::string_view, 6> kOk = {
          "coalesce", "ifnull", "nullif", "greatest", "least", "between"};
      const auto& fn = e->AsFunctionCallExpression();
      return std::ranges::any_of(kOk,
                                 [&](std::string_view a) {
                                   return IdentifierEquals(fn.FuncName(), a);
                                 }) &&
             std::ranges::all_of(fn.Args(), SafeQualifyConjunct);
    }
    default:
      return false;
  }
}

bool CanonTwoValuedStmt(  // NOLINT(misc-no-recursion)
    SelectStatement* s, std::unordered_set<SelectStatement*>* vis);

Expression CanonTwoValuedExpr(  // NOLINT(misc-no-recursion)
    const Expression& e, std::unordered_set<SelectStatement*>* vis, bool* ch) {
  if (!e) {
    return e;
  }
  if (e->Type() == TypeTag::kQueryExp) {
    const auto& q = e->AsQueryExpression();
    if (q.Query() && CanonTwoValuedStmt(q.Query().get(), vis)) {
      *ch = true;
    }
    if (q.Test()) {
      bool tc = false;
      Expression nt = CanonTwoValuedExpr(q.Test(), vis, &tc);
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
  Expression rb = cc ? WithExpressionChildren(e, std::move(children)) : e;
  if (cc) {
    *ch = true;
  }
  if (rb->Type() == TypeTag::kUnaryExp &&
      rb->AsUnaryExpression().Op() == UnaryOperation::kNot) {
    const auto& in = rb->AsUnaryExpression().Child();
    if (in && in->Type() == TypeTag::kUnaryExp) {
      using U = UnaryOperation;
      static constexpr std::array<std::pair<U, U>, 6> kDuals = {
          {{U::kIsNull, U::kIsNotNull},
           {U::kIsNotNull, U::kIsNull},
           {U::kIsTrue, U::kIsNotTrue},
           {U::kIsNotTrue, U::kIsTrue},
           {U::kIsFalse, U::kIsNotFalse},
           {U::kIsNotFalse, U::kIsFalse}}};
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

bool CanonTwoValuedStmt(  // NOLINT(misc-no-recursion)
    SelectStatement* s, std::unordered_set<SelectStatement*>* vis) {
  if (s == nullptr) {
    return false;
  }
  auto rw = [&](const Expression& e, bool* c) {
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
  const bool leaf_ch =
      VisitSetOpLeavesAndSync(s, vis, [&](SelectStatement* leaf) {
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
        auto opt = [&](const Expression& cur, auto setter) {
          if (!cur) {
            return;
          }
          bool c = false;
          Expression n = rw(cur, &c);
          if (c) {
            (leaf->*setter)(std::move(n));
            lc = true;
          }
        };
        opt(leaf->WhereClause(), &SelectStatement::SetWhereClause);
        opt(leaf->Having(), &SelectStatement::SetHaving);
        opt(leaf->Qualify(), &SelectStatement::SetQualify);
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
      });
  return ch || leaf_ch;
}

using CteMap =
    std::unordered_map<std::string, std::shared_ptr<SelectStatement>>;

bool CanonAliasGroupByStmt(  // NOLINT(misc-no-recursion)
    SelectStatement* s, TransactionContext& ctx, const CteMap& enc,
    std::unordered_set<SelectStatement*>* vis) {
  if (s == nullptr) {
    return false;
  }
  bool ch = false;
  CteMap active = enc;
  const bool set_op = IsSetOp(*s);
  for (const auto& [n, b] : s->WithQueries()) {
    if (!s->IsRecursiveWith(n) && b) {
      if (set_op) {
        ch |= CanonAliasGroupByStmt(b.get(), ctx, active, vis);
      }
      active[n] = b;
    }
  }
  const bool leaf_ch =
      VisitSetOpLeavesAndSync(s, vis, [&](SelectStatement* leaf) {
        bool lc = false;
        CteMap ctes = active;
        for (const auto& [n, b] : leaf->WithQueries()) {
          if (!leaf->IsRecursiveWith(n) && b) {
            lc |= CanonAliasGroupByStmt(b.get(), ctx, ctes, vis);
            ctes[n] = b;
          }
        }
        for (const auto& src : leaf->Sources()) {
          if (src.query && !src.is_lateral) {
            lc |= CanonAliasGroupByStmt(src.query.get(), ctx, ctes, vis);
          }
        }
        if (leaf->GroupBy().empty() || leaf->IsGroupAll() ||
            leaf->HasDistinctOn() || leaf->WithTies() ||
            SelectListHasStarOrModifiers(*leaf) || TpcdsStmtHasParam(*leaf) ||
            leaf->Sources().empty()) {
          return lc;
        }
        struct Rel {
          std::string alias, table;
          std::unordered_multimap<std::string, std::string> cols;
        };
        std::vector<Rel> rels;
        for (const auto& src : leaf->Sources()) {
          if (src.unnest || src.is_lateral || src.from_nested_join ||
              !src.using_columns.empty()) {
            return lc;
          }
          Rel r{.alias = SourceEffectiveName(src),
                .table = src.table,
                .cols = {}};
          if (r.alias.empty()) {
            return lc;
          }
          const SelectStatement* q = src.query.get();
          if (!q) {
            if (auto it = ctes.find(src.table); it != ctes.end()) {
              if (!it->second) {
                return lc;
              }
              q = it->second.get();
            }
          }
          if (q) {
            if (SelectListHasStarOrModifiers(*q)) {
              return lc;
            }
            for (const auto& it : q->SelectList()) {
              const std::string nm = ExplicitOrColumnOutputName(it);
              if (nm.empty()) {
                return lc;
              }
              r.cols.emplace(LoweredStarName(nm), nm);
            }
          } else {
            auto tbl = ctx.GetTable(src.table);
            if (!tbl.HasValue()) {
              return lc;
            }
            const auto& sc = tbl.Value()->GetSchema();
            for (size_t i = 0; i < sc.ColumnCount(); ++i) {
              const auto& cn = sc.GetColumn(i).Name().name;
              r.cols.emplace(LoweredStarName(cn), cn);
            }
          }
          rels.push_back(std::move(r));
        }
        auto unique_col = [&](const ColumnName& c) {
          if (c.name.empty() || c.name == "*") {
            return false;
          }
          const std::string low = LoweredStarName(c.name);
          size_t hits = 0;
          for (const auto& r : rels) {
            if (c.schema.empty() || IdentifierEquals(c.schema, r.alias) ||
                (!r.table.empty() && IdentifierEquals(c.schema, r.table))) {
              hits += r.cols.count(low);
            }
          }
          return hits == 1;
        };
        auto ng = leaf->GroupBy();
        bool gc = false;
        for (auto& gk : ng) {
          if (!IsCol(gk)) {
            continue;
          }
          const auto& gcol = gk->AsColumnValue().GetColumnName();
          if (!gcol.schema.empty() || gcol.name.empty() || gcol.name == "*") {
            continue;
          }
          const std::string low = LoweredStarName(gcol.name);
          size_t hits = 0;
          const Rel* mr = nullptr;
          std::string exact;
          for (const auto& r : rels) {
            const size_t n = r.cols.count(low);
            hits += n;
            if (n == 1) {
              mr = &r;
              exact = r.cols.find(low)->second;
            }
          }
          if (hits == 1) {
            if (std::ranges::any_of(leaf->SelectList(), [&](const auto& it) {
                  return !it.name.empty() &&
                         IdentifierEquals(it.name, gcol.name) &&
                         (!IsCol(it.expression) ||
                          !IdentifierEquals(it.expression->AsColumnValue()
                                                .GetColumnName()
                                                .name,
                                            gcol.name));
                })) {
              gk = ColumnValueExp(ColumnName(mr->alias, exact));
              gc = true;
            }
          } else if (hits == 0) {
            const NamedExpression* ai = nullptr;
            size_t ah = 0;
            for (const auto& it : leaf->SelectList()) {
              if (!it.name.empty() && IdentifierEquals(it.name, gcol.name)) {
                ai = &it;
                ++ah;
              }
            }
            if (ah != 1 || !ai->expression ||
                ai->expression->Type() == TypeTag::kConstantValue ||
                !IsSafeScalarItem(ai->expression)) {
              continue;
            }
            const auto touched = ai->expression->TouchedColumns();
            if (touched.empty() || !std::ranges::all_of(touched, unique_col)) {
              continue;
            }
            if (leaf->Having() &&
                std::ranges::any_of(
                    leaf->Having()->TouchedColumns(), [&](const auto& hc) {
                      return hc.schema.empty() &&
                             IdentifierEquals(hc.name, gcol.name);
                    })) {
              continue;
            }
            gk = ai->expression;
            gc = true;
          }
        }
        if (gc) {
          leaf->SetGroupBy(std::move(ng));
          lc = true;
        }
        return lc;
      });
  return ch || leaf_ch;
}

}  // namespace

bool PushPartitionOnlyQualifyToWhere(  // NOLINT(misc-no-recursion)
    SelectStatement* s) {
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
  std::vector<const WindowFunctionCallExpression*> wins;
  auto scan = [&](const Expression& e) {
    if (!grouped && relational_detail::ContainsAggregate(e)) {
      return false;
    }
    (void)AnyExpressionNode(e, [&](const Expression& n) {
      if (n->Type() == TypeTag::kWindowFunctionExp) {
        wins.push_back(&n->AsWindowFunctionCallExpression());
      }
      return false;
    });
    return true;
  };
  if (!scan(s->Qualify()) ||
      !std::ranges::all_of(s->SelectList(),
                           [&](const auto& i) { return scan(i.expression); }) ||
      !std::ranges::all_of(s->OrderBy(),
                           [&](const auto& t) { return scan(t.expression); }) ||
      wins.empty()) {
    return ch;
  }
  const size_t nsrc = s->Sources().size();
  auto col_eq = [nsrc](const ColumnName& a, const ColumnName& b) {
    if (!IdentifierEquals(a.name, b.name)) {
      return false;
    }
    if (!a.schema.empty() && !b.schema.empty()) {
      return IdentifierEquals(a.schema, b.schema);
    }
    return (a.schema.empty() && b.schema.empty()) || nsrc == 1;
  };
  auto intersect = [&](std::vector<ColumnName>& common,
                       const std::vector<Expression>& exprs) {
    std::erase_if(common, [&](const ColumnName& c) {
      return std::ranges::none_of(exprs, [&](const Expression& e) {
        return IsCol(e) && col_eq(c, e->AsColumnValue().GetColumnName());
      });
    });
  };
  std::vector<ColumnName> common;
  for (const auto& p : wins[0]->partition_by) {
    if (IsCol(p)) {
      common.push_back(p->AsColumnValue().GetColumnName());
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

  std::vector<std::string> shadowed;
  for (const auto& it : s->SelectList()) {
    if (!it.name.empty() &&
        !(IsCol(it.expression) &&
          IdentifierEquals(it.expression->AsColumnValue().GetColumnName().name,
                           it.name))) {
      shadowed.push_back(it.name);
    }
  }
  std::vector<Expression> push, rem;
  for (const auto& conj : SplitConjuncts(s->Qualify())) {
    if (!conj) {
      continue;
    }
    bool ok = SafeQualifyConjunct(conj) && !ContainsQueryExpression(conj);
    if (ok) {
      const auto touched = conj->TouchedColumns();
      ok = !touched.empty() &&
           std::ranges::all_of(touched, [&](const ColumnName& c) {
             const bool sh =
                 c.schema.empty() &&
                 std::ranges::any_of(shadowed, [&](const std::string& a) {
                   return IdentifierEquals(a, c.name);
                 });
             return !sh && std::ranges::any_of(common, [&](const auto& pc) {
               return col_eq(c, pc);
             });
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

bool PruneRedundantGroupByKeys(  // NOLINT(misc-no-recursion)
    SelectStatement* s) {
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
  std::vector<Expression> reduced, seen;
  for (const auto& k : s->GroupBy()) {
    if (!k) {
      return ch;
    }
    if (k->Type() == TypeTag::kConstantValue) {
      continue;
    }
    if (!ContainsQueryExpression(k) && !ContainsParameterSlot(k) &&
        DerivedExpressionIsImmutable(k)) {
      if (std::ranges::any_of(
              seen, [&](const Expression& p) { return ExprAstEquals(p, k); })) {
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

bool CanonicalizeTwoValuedNegations(SelectStatement* select) {
  std::unordered_set<SelectStatement*> vis;
  return CanonTwoValuedStmt(select, &vis);
}

bool CanonicalizeSelectAliasGroupBy(SelectStatement* select,
                                    TransactionContext& ctx) {
  std::unordered_set<SelectStatement*> vis;
  return CanonAliasGroupByStmt(select, ctx, {}, &vis);
}

}  // namespace tinylamb
