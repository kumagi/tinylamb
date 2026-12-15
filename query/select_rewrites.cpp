/**
 * Copyright 2026 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */

#include "query/select_rewrites.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/relational.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/query_data.hpp"
#include "query/statement.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

using namespace select_rewrite_detail;

namespace select_rewrite_detail {

template <typename PredFn>
bool AnyExpressionNode(  // NOLINT(misc-no-recursion)
    const Expression& expr, const PredFn& pred, bool descend_query = true) {
  if (!expr) {
    return false;
  }
  if (pred(expr)) {
    return true;
  }
  if (!descend_query && expr->Type() == TypeTag::kQueryExp) {
    return false;
  }
  return std::ranges::any_of(
      ExpressionChildren(expr), [&](const Expression& child) {
        return AnyExpressionNode(child, pred, descend_query);
      });
}

bool ContainsQueryExpression(const Expression& expression) {
  return AnyExpressionNode(expression, [](const Expression& e) {
    return e->Type() == TypeTag::kQueryExp;
  });
}

std::string LoweredStarName(std::string_view text) {
  std::string lowered(text);
  for (char& c : lowered) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  return lowered;
}

bool SelectListHasStarOrModifiers(const SelectStatement& stmt) {
  return std::ranges::any_of(
      stmt.SelectList(), [](const NamedExpression& item) {
        if (item.star_modifiers != nullptr || !item.expression) {
          return true;
        }
        if (item.expression->Type() == TypeTag::kColumnValue &&
            item.expression->AsColumnValue().GetColumnName().name == "*") {
          return true;
        }
        if (item.expression->Type() == TypeTag::kFunctionCallExp) {
          const auto& fn = item.expression->AsFunctionCallExpression();
          if (fn.FuncName() == "__value_table_value" ||
              fn.FuncName() == "__proto_new") {
            return true;
          }
        }
        return false;
      });
}

namespace {
bool ExprVectorsAstEqual(  // NOLINT(misc-no-recursion)
    const std::vector<Expression>& a, const std::vector<Expression>& b) {
  if (a.size() != b.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (!ExprAstEquals(a[i], b[i])) {
      return false;
    }
  }
  return true;
}

bool WindowOrderTermsAstEqual(  // NOLINT(misc-no-recursion)
    const std::vector<WindowOrderTerm>& a,
    const std::vector<WindowOrderTerm>& b) {
  if (a.size() != b.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (a[i].ascending != b[i].ascending ||
        a[i].nulls_first != b[i].nulls_first ||
        !ExprAstEquals(a[i].expression, b[i].expression)) {
      return false;
    }
  }
  return true;
}
}  // namespace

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
      const ColumnName& ca = a->AsColumnValue().GetColumnName();
      const ColumnName& cb = b->AsColumnValue().GetColumnName();
      return IdentifierEquals(ca.schema, cb.schema) &&
             IdentifierEquals(ca.name, cb.name);
    }
    case TypeTag::kConstantValue: {
      if (dynamic_cast<const ParameterSlot*>(a.get()) != nullptr ||
          dynamic_cast<const ParameterSlot*>(b.get()) != nullptr) {
        return false;
      }
      const auto& ca = a->AsConstantValue();
      const auto& cb = b->AsConstantValue();
      const Value& va = ca.GetValue();
      const Value& vb = cb.GetValue();
      if (va.IsNull() || vb.IsNull()) {
        return va.IsNull() && vb.IsNull() && va.type == vb.type &&
               ca.GetTextDomain() == cb.GetTextDomain();
      }
      return ca.GetTextDomain() == cb.GetTextDomain() && va.type == vb.type &&
             va.IsUnsigned() == vb.IsUnsigned() &&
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
             ExprVectorsAstEqual(fa.Args(), fb.Args());
    }
    case TypeTag::kInExp: {
      const auto& ia = a->AsInExpression();
      const auto& ib = b->AsInExpression();
      return ExprAstEquals(ia.child_, ib.child_) &&
             ExprVectorsAstEqual(ia.List(), ib.List());
    }
    case TypeTag::kCaseExp: {
      const auto& ca = a->AsCaseExpression();
      const auto& cb = b->AsCaseExpression();
      if (ca.IsFromIf() != cb.IsFromIf() ||
          ca.when_clauses_.size() != cb.when_clauses_.size() ||
          !ExprAstEquals(ca.else_clause_, cb.else_clause_)) {
        return false;
      }
      for (size_t i = 0; i < ca.when_clauses_.size(); ++i) {
        if (!ExprAstEquals(ca.when_clauses_[i].first,
                           cb.when_clauses_[i].first) ||
            !ExprAstEquals(ca.when_clauses_[i].second,
                           cb.when_clauses_[i].second)) {
          return false;
        }
      }
      return true;
    }
    case TypeTag::kArrayExp: {
      const auto& aa = a->AsArrayExpression();
      const auto& ab = b->AsArrayExpression();
      return IdentifierEquals(aa.ElementSqlType(), ab.ElementSqlType()) &&
             ExprVectorsAstEqual(aa.Elements(), ab.Elements());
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
             ExprVectorsAstEqual(aa.TrailingArgs(), ab.TrailingArgs()) &&
             ExprVectorsAstEqual(aa.InnerGroupBy(), ab.InnerGroupBy()) &&
             WindowOrderTermsAstEqual(aa.InnerOrderBy(), ab.InnerOrderBy());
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
             ExprVectorsAstEqual(wa.args, wb.args) &&
             ExprVectorsAstEqual(wa.partition_by, wb.partition_by) &&
             WindowOrderTermsAstEqual(wa.inner_order_by, wb.inner_order_by) &&
             WindowOrderTermsAstEqual(wa.order_by, wb.order_by);
    }
    default:
      return false;
  }
}

bool TpcdsExprHasParam(const Expression& expr);  // NOLINT(misc-no-recursion)

bool TpcdsStmtHasParam(const SelectStatement& stmt);

std::string ExplicitOrColumnOutputName(const NamedExpression& item);

std::string InferSelectItemOutputName(const NamedExpression& item,
                                      size_t index);

template <typename T>
std::string IntegerToName(T value) {
  std::array<char, 32> buffer{};
  const auto [ptr, ec] =
      std::to_chars(buffer.data(), buffer.data() + buffer.size(), value);
  if (ec == std::errc{}) {
    return std::string(buffer.data(), ptr);
  }
  return std::to_string(value);
}

template <typename Fn>
void VisitStatementClauses(const SelectStatement& stmt, Fn&& visit_fn) {
  visit_fn(stmt.WhereClause());
  for (const NamedExpression& item : stmt.SelectList()) {
    visit_fn(item.expression);
  }
  for (const Expression& expression : stmt.DistinctOn()) {
    visit_fn(expression);
  }
  for (const Expression& expression : stmt.GroupBy()) {
    visit_fn(expression);
  }
  visit_fn(stmt.Having());
  visit_fn(stmt.Qualify());
  for (const auto& term : stmt.OrderBy()) {
    visit_fn(term.expression);
  }
}

namespace {
bool StmtOwnClausesHaveParam(  // NOLINT(misc-no-recursion)
    const SelectStatement& s) {
  bool found = false;
  VisitStatementClauses(
      s, [&](const Expression& e) { found = found || TpcdsExprHasParam(e); });
  return found;
}
}  // namespace

bool TpcdsExprHasParam(const Expression& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return false;
  }
  if (const auto* slot = dynamic_cast<const ParameterSlot*>(expr.get());
      slot != nullptr && slot->UsesPreparedValues()) {
    return true;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    const auto& q = expr->AsQueryExpression();
    return (q.Test() && TpcdsExprHasParam(q.Test())) ||
           (q.Query() != nullptr && StmtOwnClausesHaveParam(*q.Query()));
  }
  return std::ranges::any_of(ExpressionChildren(expr), TpcdsExprHasParam);
}

bool TpcdsStmtHasParam(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt) {
  if (StmtOwnClausesHaveParam(stmt)) {
    return true;
  }
  for (const SelectSource& src : stmt.Sources()) {
    if (TpcdsExprHasParam(src.join_condition) ||
        TpcdsExprHasParam(src.unnest) ||
        (src.query != nullptr && TpcdsStmtHasParam(*src.query))) {
      return true;
    }
  }
  for (const auto& br : stmt.UnionAll()) {
    if (br != nullptr && TpcdsStmtHasParam(*br)) {
      return true;
    }
  }
  if (const auto& tree = stmt.GetSetOperationTree(); tree != nullptr) {
    if (tree->first != nullptr && TpcdsStmtHasParam(*tree->first)) {
      return true;
    }
    for (const auto& br : tree->branches) {
      if (br != nullptr && TpcdsStmtHasParam(*br)) {
        return true;
      }
    }
  }
  return std::ranges::any_of(stmt.WithQueries(), [](const auto& entry) {
    return entry.second != nullptr && TpcdsStmtHasParam(*entry.second);
  });
}

std::string ExplicitOrColumnOutputName(const NamedExpression& item) {
  if (!item.name.empty()) {
    return item.name;
  }
  if (item.expression && item.expression->Type() == TypeTag::kColumnValue) {
    const ColumnName& col = item.expression->AsColumnValue().GetColumnName();
    if (!col.name.empty() && col.name != "*") {
      return col.name;
    }
  }
  return {};
}

std::string InferSelectItemOutputName(const NamedExpression& item,
                                      size_t index) {
  std::string explicit_or_col = ExplicitOrColumnOutputName(item);
  return explicit_or_col.empty() ? "$col_" + std::to_string(index)
                                 : explicit_or_col;
}

namespace {
std::vector<std::string> OrderedCteNames(const SelectStatement& src) {
  std::vector<std::string> names;
  names.reserve(src.WithQueries().size());
  for (const std::string& name : src.WithQueryOrder()) {
    if (src.WithQueries().contains(name)) {
      names.push_back(name);
    }
  }
  std::vector<std::string> rest;
  for (const auto& [name, body] : src.WithQueries()) {
    (void)body;
    if (std::ranges::find(names, name) == names.end()) {
      rest.push_back(name);
    }
  }
  std::ranges::sort(rest);
  names.insert(names.end(), rest.begin(), rest.end());
  return names;
}

void CopyCte(SelectStatement* container, const SelectStatement& src,
             const std::string& name) {
  const auto it = src.WithQueries().find(name);
  if (it == src.WithQueries().end()) {
    return;
  }
  if (src.IsRecursiveWith(name)) {
    container->AddRecursiveWithQuery(name, it->second);
  } else {
    container->AddWithQuery(name, it->second);
  }
  if (const RecursiveDepthSpec* depth = src.RecursiveDepthOf(name)) {
    container->SetRecursiveDepth(name, *depth);
  }
}

void SyncSetOpHeadFields(
    SelectStatement* container, const SelectStatement& head,
    const std::vector<const SelectStatement*>* other_leaves = nullptr) {
  container->SetSources(head.Sources());
  container->SetWhereClause(head.WhereClause());
  container->SetSelectList(head.SelectList());
  container->SetGroupBy(head.GroupBy());
  container->SetHaving(head.Having());
  container->SetQualify(head.Qualify());
  container->SetDistinct(head.Distinct());
  container->SetForUpdate(false);
  if (container->WithQueries() != head.WithQueries() ||
      container->WithQueryOrder() != head.WithQueryOrder()) {
    container->ClearWithQueries();
    for (const std::string& name : OrderedCteNames(head)) {
      CopyCte(container, head, name);
    }
  }
  if (other_leaves != nullptr) {
    for (const SelectStatement* leaf : *other_leaves) {
      if (leaf == nullptr) {
        continue;
      }
      for (const std::string& name : OrderedCteNames(*leaf)) {
        if (!container->WithQueries().contains(name)) {
          CopyCte(container, *leaf, name);
        }
      }
    }
  }
}

template <typename LeafFn>
bool VisitSetOpLeavesAndSync(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, std::unordered_set<SelectStatement*>* visited,
    LeafFn&& leaf_fn) {
  if (stmt == nullptr || !visited->insert(stmt).second) {
    return false;
  }
  if (stmt->UnionAll().empty() && stmt->GetSetOperationTree() == nullptr) {
    return leaf_fn(stmt);
  }
  bool changed = false;
  const auto& tree = stmt->GetSetOperationTree();
  if (tree != nullptr) {
    if (tree->first != nullptr) {
      changed |= VisitSetOpLeavesAndSync(tree->first.get(), visited, leaf_fn);
    }
    std::vector<const SelectStatement*> other_leaves;
    other_leaves.reserve(tree->branches.size());
    for (const auto& br : tree->branches) {
      changed |= VisitSetOpLeavesAndSync(br.get(), visited, leaf_fn);
      other_leaves.push_back(br.get());
    }
    if (changed && !tree->grouped && tree->first != nullptr &&
        tree->first->UnionAll().empty() &&
        tree->first->GetSetOperationTree() == nullptr) {
      auto bindings = tree->first->WithQueries();
      bool separate_scopes = false;
      for (const SelectStatement* leaf : other_leaves) {
        if (leaf == nullptr) {
          continue;
        }
        for (const auto& [name, body] : leaf->WithQueries()) {
          auto [at, inserted] = bindings.emplace(name, body);
          if (!inserted && at->second != body) {
            separate_scopes = true;
          }
        }
      }
      if (separate_scopes) {
        auto scoped = std::make_shared<SetOperationTree>(*tree);
        scoped->grouped = true;
        stmt->SetSetOperationTree(std::move(scoped));
      } else {
        SyncSetOpHeadFields(stmt, *tree->first, &other_leaves);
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
}  // namespace

}  // namespace select_rewrite_detail

// M4 CTE inlining (first slice): replace a singly-referenced non-recursive
// CTE by its defining query at the single reference site. The reference
// becomes an ordinary derived source, so the M5 flattener (run right after)
// can inline single-table bodies further, and outer predicates push through
// the normal rules. Multi-referenced CTEs keep the materialized relational
// path (shared rescan would re-evaluate an inlined body per reference).
//
// Soundness gates (anything else keeps the map entry for the existing
// materialized path):
// - non-recursive, exactly one reference in the whole statement (FROM
//   sources at any depth, expression subqueries, set-op branches, sibling
//   bodies), none of them inside its own body (cyclic shapes keep the
//   existing error path);
// - the defining body carries no nested WITH of its own (nested-map scope
//   is a follow-up);
// - the single site is a FROM source; the inlined source keeps the CTE name
//   as its alias (or the reference alias when the reference already renames
//   it and nothing still qualifies the CTE name).
// Bodies are top-level queries, so they cannot see the consumer's row scope:
// the inlined source is uncorrelated by construction (a stale lateral flag
// is recomputed with the visitor's own locality rule).
namespace select_rewrite_detail {
namespace {
template <typename QueryFn>
void VisitExpressionQueryNodes(  // NOLINT(misc-no-recursion)
    const Expression& expression, QueryFn&& on_query) {
  if (!expression) {
    return;
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    const QueryExpression& query = expression->AsQueryExpression();
    if (query.Query() != nullptr) {
      on_query(query.Query().get());
    }
    VisitExpressionQueryNodes(query.Test(), on_query);
    return;
  }
  for (const Expression& child : ExpressionChildren(expression)) {
    VisitExpressionQueryNodes(child, on_query);
  }
}

void CountCteReferencesInStatementImpl(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement,
    const std::unordered_set<std::string>& names,
    std::unordered_map<std::string, size_t>* counts, bool is_root) {
  if (names.empty()) {
    return;
  }
  std::unordered_set<std::string> unshadowed;
  const std::unordered_set<std::string>* active_names = &names;
  const bool has_nested_with = !is_root && !statement.WithQueries().empty();
  if (has_nested_with) {
    for (const std::string& candidate : names) {
      if (!statement.WithQueries().contains(candidate)) {
        unshadowed.insert(candidate);
      }
    }
    active_names = &unshadowed;
  }
  const auto count_expr = [&](const Expression& expr) {
    VisitExpressionQueryNodes(expr, [&](const SelectStatement* q) {
      CountCteReferencesInStatementImpl(*q, *active_names, counts,
                                        /*is_root=*/false);
    });
  };
  if (!active_names->empty()) {
    for (const SelectSource& source : statement.Sources()) {
      if (!source.table.empty() && active_names->contains(source.table)) {
        (*counts)[source.table]++;
      }
      if (source.query != nullptr) {
        CountCteReferencesInStatementImpl(*source.query, *active_names, counts,
                                          /*is_root=*/false);
      }
      count_expr(source.join_condition);
      count_expr(source.unnest);
    }
    VisitStatementClauses(statement, count_expr);
    for (const auto& branch : statement.UnionAll()) {
      if (branch != nullptr) {
        CountCteReferencesInStatementImpl(*branch, *active_names, counts,
                                          /*is_root=*/false);
      }
    }
    if (const auto& tree = statement.GetSetOperationTree(); tree != nullptr) {
      if (tree->first != nullptr) {
        CountCteReferencesInStatementImpl(*tree->first, *active_names, counts,
                                          /*is_root=*/false);
      }
      for (const auto& branch : tree->branches) {
        if (branch != nullptr) {
          CountCteReferencesInStatementImpl(*branch, *active_names, counts,
                                            /*is_root=*/false);
        }
      }
    }
  }
  for (const auto& [entry, body] : statement.WithQueries()) {
    if (body == nullptr) {
      continue;
    }
    if (has_nested_with) {
      // A non-recursive nested CTE is not visible inside its own definition, so
      // a self-named reference inside its body still resolves to an outer CTE.
      if (!statement.IsRecursiveWith(entry) && names.contains(entry)) {
        std::unordered_set<std::string> body_names = unshadowed;
        body_names.insert(entry);
        CountCteReferencesInStatementImpl(*body, body_names, counts,
                                          /*is_root=*/false);
      } else if (!unshadowed.empty()) {
        CountCteReferencesInStatementImpl(*body, unshadowed, counts,
                                          /*is_root=*/false);
      }
    } else {
      CountCteReferencesInStatementImpl(*body, names, counts,
                                        /*is_root=*/false);
    }
  }
}
}  // namespace

void CountCteReferencesInStatement(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement,
    const std::unordered_set<std::string>& names,
    std::unordered_map<std::string, size_t>* counts) {
  CountCteReferencesInStatementImpl(statement, names, counts, /*is_root=*/true);
}

// Finds the single FROM source naming `name`. Sources inside sibling CTE
// bodies are reported through `in_map_body`: inlining there only churns the
// materialized path (the body stays mapped), so the slice leaves them alone
// and lets chained CTEs resolve inside-out as outer sites open up.
struct CteReferenceSite {
  SelectSource* source = nullptr;
  bool in_map_body = false;
};

namespace {
CteReferenceSite FindSingleCteReference(  // NOLINT(misc-no-recursion)
    SelectStatement* statement, const std::string& name) {
  CteReferenceSite result;
  int matches = 0;
  // Whether the visit is currently inside a map-owned CTE body (as opposed
  // to the main statement tree or an already-inlined derived source).
  const std::function<void(SelectStatement*, bool, bool)> visit =
      [&](SelectStatement* current, bool in_map, bool is_root) {
        if (current == nullptr) {
          return;
        }
        if (!is_root && current->WithQueries().contains(name)) {
          // A nested WITH entry of the same name shadows the outer CTE across
          // this query and its sibling CTEs. Only a non-recursive nested entry
          // can still see the outer CTE inside its own defining body.
          if (!current->IsRecursiveWith(name)) {
            visit(current->WithQueries().at(name).get(), true, false);
          }
          return;
        }
        for (SelectSource& source :
             const_cast<std::vector<SelectSource>&>(current->Sources())) {
          if (source.table == name) {
            result.source = &source;
            result.in_map_body = in_map;
            ++matches;
          }
          if (source.query != nullptr) {
            visit(source.query.get(), in_map, false);
          }
        }
        const auto visit_expression = [&](const Expression& expression) {
          VisitExpressionQueryNodes(expression, [&](const SelectStatement* q) {
            visit(const_cast<SelectStatement*>(q), in_map, false);
          });
        };
        VisitStatementClauses(*current, visit_expression);
        for (const auto& branch : current->UnionAll()) {
          visit(branch.get(), in_map, false);
        }
        if (const auto& tree = current->GetSetOperationTree();
            tree != nullptr) {
          visit(tree->first.get(), in_map, false);
          for (const auto& branch : tree->branches) {
            visit(branch.get(), in_map, false);
          }
        }
        for (const auto& [entry, body] : current->WithQueries()) {
          (void)entry;
          // Bodies owned by a WITH map (at any depth) count as map bodies;
          // the top-level statement itself does not.
          visit(body.get(), true, false);
        }
      };
  visit(statement, false, true);
  if (matches != 1) {
    return CteReferenceSite{};
  }
  return result;
}
}  // namespace

// True when every qualified reference in `expression` outside the lateral
// locality check below is irrelevant: mirrors the visitor's own rule that a
// FROM-subquery whose WHERE touches only its local tables is not lateral.
namespace {
bool DerivedSourceIsLocal(const SelectSource& source) {
  if (source.query == nullptr || !source.query->WhereClause()) {
    return true;
  }
  std::unordered_set<std::string> local;
  local.reserve(source.query->Sources().size() * 2);
  for (const SelectSource& inner : source.query->Sources()) {
    if (!inner.alias.empty()) {
      local.insert(inner.alias);
    }
    if (!inner.table.empty()) {
      local.insert(inner.table);
    }
  }
  return std::ranges::all_of(source.query->WhereClause()->TouchedColumns(),
                             [&local](const ColumnName& column) {
                               return column.schema.empty() ||
                                      local.contains(column.schema);
                             });
}
}  // namespace

// True when any expression in the statement (any depth, including sibling
// CTE bodies and set-op branches) qualifies a column with `name`.
bool StatementQualifiesName(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement, const std::string& name) {
  bool found = false;
  const auto scan_expression = [&](const Expression& expression) {
    std::vector<Expression> stack;
    if (expression) {
      stack.push_back(expression);
    }
    while (!stack.empty() && !found) {
      Expression current = std::move(stack.back());
      stack.pop_back();
      if (!current) {
        continue;
      }
      for (const ColumnName& column : current->TouchedColumns()) {
        if (!column.schema.empty() && column.schema == name) {
          found = true;
          return;
        }
      }
      for (const Expression& child : ExpressionChildren(current)) {
        if (child) {
          stack.push_back(child);
        }
      }
    }
  };
  const std::function<void(const SelectStatement&)> visit =
      [&](const SelectStatement& current) {
        if (found) {
          return;
        }
        for (const SelectSource& source : current.Sources()) {
          scan_expression(source.join_condition);
          scan_expression(source.unnest);
          if (source.query != nullptr) {
            visit(*source.query);
          }
          if (found) {
            return;
          }
        }
        VisitStatementClauses(current, scan_expression);
        for (const auto& branch : current.UnionAll()) {
          if (branch != nullptr) {
            visit(*branch);
          }
        }
        if (const auto& tree = current.GetSetOperationTree(); tree != nullptr) {
          if (tree->first != nullptr) {
            visit(*tree->first);
          }
          for (const auto& branch : tree->branches) {
            if (branch != nullptr) {
              visit(*branch);
            }
          }
        }
        for (const auto& [entry, body] : current.WithQueries()) {
          (void)entry;
          if (body != nullptr) {
            visit(*body);
          }
        }
      };
  visit(statement);
  return found;
}

}  // namespace select_rewrite_detail

bool InlineSingleUseCtes(SelectStatement* outer) {
  if (outer == nullptr || outer->WithQueries().empty()) {
    return false;
  }
  bool changed = false;
  const size_t max_passes = outer->WithQueries().size();
  // One inline per pass; each pass removes a map entry, so the loop ends
  // after at most initial map-size passes (chained CTEs resolve inside-out).
  for (size_t pass = 0; pass < max_passes; ++pass) {
    std::unordered_set<std::string> names;
    names.reserve(outer->WithQueries().size());
    for (const auto& [name, body] : outer->WithQueries()) {
      (void)body;
      if (!outer->IsRecursiveWith(name)) {
        names.insert(name);
      }
    }
    if (names.empty()) {
      break;
    }
    std::unordered_map<std::string, size_t> counts;
    CountCteReferencesInStatement(*outer, names, &counts);
    bool inlined = false;
    for (const std::string& name : names) {
      const auto body_it = outer->WithQueries().find(name);
      if (body_it == outer->WithQueries().end() || body_it->second == nullptr ||
          !body_it->second->WithQueries().empty() ||
          name.starts_with("__tpcds_pivcte_")) {
        continue;
      }
      if (counts[name] != 1) {
        continue;
      }
      // A self reference keeps the existing cyclic-error path.
      std::unordered_map<std::string, size_t> self_counts;
      CountCteReferencesInStatement(*body_it->second, {name}, &self_counts);
      if (self_counts[name] != 0) {
        continue;
      }
      CteReferenceSite site = FindSingleCteReference(outer, name);
      if (site.source == nullptr || site.source->query != nullptr) {
        continue;
      }
      if (site.in_map_body) {
        if (site.source->sample || site.source->is_lateral ||
            (!site.source->alias.empty() && site.source->alias != name &&
             StatementQualifiesName(*outer, name))) {
          continue;
        }
        // A single-use projection/UNION ALL feeding another CTE need not be
        // materialized separately. Clone the consumer before changing its
        // source: parsed trees and WITH bodies can be shared by cached plans.
        const auto plain_projection = [&](const auto& self,
                                          const SelectStatement& part,
                                          size_t depth) -> bool {
          if (depth > 16 || part.Sources().size() != 1 ||
              !part.WithQueries().empty() || !part.GroupBy().empty() ||
              part.IsGroupAll() || part.WhereClause() || part.Having() ||
              part.Qualify() || part.Distinct() || !part.DistinctOn().empty() ||
              part.HasLimit() || part.Offset() != 0 ||
              !part.OrderBy().empty() ||
              (part.GetSetOperationTree() &&
               part.GetSetOperationTree()->grouped)) {
            return false;
          }
          const auto& input = part.Sources().front();
          if (input.unnest || input.sample || input.is_lateral ||
              input.from_nested_join || input.join_condition ||
              !input.using_columns.empty() ||
              (!input.table.empty() &&
               outer->WithQueries().contains(input.table))) {
            return false;
          }
          const std::string owner =
              input.alias.empty() ? input.table : input.alias;
          for (const auto& item : part.SelectList()) {
            if (!item.expression ||
                item.expression->Type() != TypeTag::kColumnValue) {
              return false;
            }
            const auto& column =
                item.expression->AsColumnValue().GetColumnName();
            if (column.name == "*" ||
                (!column.schema.empty() && column.schema != owner)) {
              return false;
            }
          }
          if (input.query && !self(self, *input.query, depth + 1)) {
            return false;
          }
          for (size_t b = 0; b < part.UnionAll().size(); ++b) {
            const auto match = part.MatchFor(b);
            if ((b < part.SetOperationKinds().size() &&
                 part.SetOperationKinds()[b] != SetOperationKind::kUnionAll) ||
                match.by_name || match.corresponding ||
                !match.columns.empty() ||
                !self(self, *part.UnionAll()[b], depth + 1)) {
              return false;
            }
          }
          return true;
        };
        if (!plain_projection(plain_projection, *body_it->second, 0)) {
          continue;
        }
        std::string consumer_name;
        std::shared_ptr<SelectStatement> replacement;
        for (const auto& [entry, consumer] : outer->WithQueries()) {
          if (outer->IsRecursiveWith(entry) ||
              !consumer->WithQueries().empty()) {
            continue;
          }
          for (size_t i = 0; i < consumer->Sources().size(); ++i) {
            if (&consumer->Sources()[i] != site.source) {
              continue;
            }
            replacement = std::make_shared<SelectStatement>(*consumer);
            auto sources = consumer->Sources();
            sources[i].query = body_it->second;
            sources[i].alias =
                sources[i].alias.empty() ? name : sources[i].alias;
            sources[i].table.clear();
            replacement->SetSources(std::move(sources));
            consumer_name = entry;
            break;
          }
        }
        if (!replacement) {
          continue;
        }
        outer->RemoveWithQuery(consumer_name);
        outer->AddWithQuery(consumer_name, std::move(replacement));
        outer->RemoveWithQuery(name);
        changed = true;
        inlined = true;
        break;
      }
      // Slice boundary: inline only single-table row-preserving bodies —
      // exactly what the M5 flattener can consume next. Anything richer
      // (multi-table, grouping, ...) stays mapped for the existing
      // materialized path instead of churning its EXPLAIN shape.
      const SelectStatement& body = *body_it->second;
      if (body.Sources().size() != 1 || !body.GroupBy().empty() ||
          body.Having() || body.Distinct() || !body.DistinctOn().empty() ||
          body.HasLimit() || body.Offset() != 0 || body.Qualify() ||
          !body.UnionAll().empty() || body.GetSetOperationTree() != nullptr ||
          relational_detail::HasWindowFunctions(body)) {
        continue;
      }
      const SelectSource& body_source = body.Sources().front();
      if (body_source.query != nullptr || body_source.unnest ||
          body_source.is_lateral || body_source.table.empty() ||
          !body_source.using_columns.empty() || body_source.from_nested_join ||
          body_source.join_condition) {
        continue;
      }
      bool body_has_aggregate = false;
      for (const NamedExpression& item : body.SelectList()) {
        if (relational_detail::ContainsAggregate(item.expression) ||
            ContainsQueryExpression(item.expression)) {
          body_has_aggregate = true;
          break;
        }
      }
      if (body_has_aggregate) {
        continue;
      }
      // A reference that already renames the CTE keeps its alias, but only
      // when nothing still qualifies the CTE name itself (such references
      // would lose their scope after inlining).
      std::string alias =
          site.source->alias.empty() ? name : site.source->alias;
      if (alias != name && StatementQualifiesName(*outer, name)) {
        continue;
      }
      site.source->query = body_it->second;
      site.source->table.clear();
      site.source->alias = std::move(alias);
      site.source->is_lateral = !DerivedSourceIsLocal(*site.source);
      outer->RemoveWithQuery(name);
      inlined = true;
      changed = true;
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
  if (outer == nullptr || outer->WithQueries().empty()) {
    return false;
  }
  std::unordered_set<std::string> names;
  names.reserve(outer->WithQueries().size());
  for (const auto& [name, body] : outer->WithQueries()) {
    (void)body;
    names.insert(name);
  }
  std::unordered_map<std::string, size_t> counts;
  CountCteReferencesInStatement(*outer, names, &counts);
  std::vector<std::string> inlined;
  inlined.reserve(names.size());
  const auto rewrite_sources = [&](const auto& self, SelectStatement& consumer,
                                   size_t depth) -> bool {
    if (depth > 16) {
      return false;
    }
    auto sources = consumer.Sources();
    bool changed = false;
    for (auto& source : sources) {
      if (source.query && source.query->WithQueries().empty() &&
          !source.is_lateral && !source.sample && !source.from_nested_join) {
        auto nested = std::make_shared<SelectStatement>(*source.query);
        if (self(self, *nested, depth + 1)) {
          source.query = std::move(nested);
          changed = true;
        }
        continue;
      }
      const auto found = outer->WithQueries().find(source.table);
      if (found == outer->WithQueries().end() || counts[source.table] != 1 ||
          outer->IsRecursiveWith(source.table) || source.query ||
          source.unnest || source.sample || source.is_lateral ||
          source.from_nested_join ||
          source.table.starts_with("__tpcds_pivcte_")) {
        continue;
      }
      const auto& body = *found->second;
      if (body.GroupBy().empty() || body.IsGroupAll() || body.Having() ||
          body.HasLimit() || body.Offset() != 0 || body.Distinct() ||
          body.HasDistinctOn() || body.Qualify() ||
          !body.WithQueries().empty() || !body.UnionAll().empty() ||
          body.GetSetOperationTree() ||
          relational_detail::StatementContainsVolatileFunction(body) ||
          ContainsQueryExpression(body.WhereClause()) ||
          std::ranges::any_of(body.GroupBy(), ContainsQueryExpression) ||
          std::ranges::any_of(body.OrderBy(),
                              [](const auto& term) {
                                return ContainsQueryExpression(term.expression);
                              }) ||
          std::ranges::any_of(body.SelectList(),
                              [](const auto& item) {
                                return ContainsQueryExpression(item.expression);
                              }) ||
          std::ranges::any_of(body.Sources(), [&](const auto& inner) {
            return inner.query || inner.unnest || inner.sample ||
                   inner.is_lateral || inner.from_nested_join ||
                   names.contains(inner.table) ||
                   ContainsQueryExpression(inner.join_condition);
          })) {
        continue;
      }
      const std::string name = source.table;
      if (!source.alias.empty() && source.alias != name &&
          StatementQualifiesName(*outer, name)) {
        continue;
      }
      // Compute all restrictions against the complete WITH scope. In
      // particular, LEFT JOIN key constants flow toward the nullable input,
      // never backwards. A window must see the complete partition. Nested
      // consumers also keep their predicates outside this boundary; only the
      // existing top-level grouped-key proof is allowed to restrict the input
      // here.
      auto restricted =
          depth == 0 && !relational_detail::HasWindowFunctions(body)
              ? relational_detail::PushSingleUseCtePredicates(context, *outer,
                                                              name)
              : nullptr;
      source.query = restricted ? std::move(restricted)
                                : std::make_shared<SelectStatement>(body);
      source.alias = source.alias.empty() ? name : source.alias;
      source.table.clear();
      inlined.push_back(name);
      changed = true;
    }
    if (changed) {
      consumer.SetSources(std::move(sources));
    }
    return changed;
  };
  if (!rewrite_sources(rewrite_sources, *outer, 0)) {
    return false;
  }
  for (const auto& name : inlined) {
    outer->RemoveWithQuery(name);
  }
  return true;
}

namespace select_rewrite_detail {

// --- shared-CTE restriction pushdown (M4 cost gate) -------------------------
//
// A CTE with several references cannot take any single consumer's filter: the
// cell is built once and every reference reads it.  Every consumer still only
// needs the rows its own filter keeps, so the *disjunction* of the per-site
// restrictions is exact -- it keeps every row some consumer can emit and drops
// the rest before the cell is built.  (Pushing a conjunction would delete rows
// another consumer needs.)
//
// Gates (anything else keeps the unfiltered materialization):
// - non-recursive entry with at least two reference sites, every one a plain
//   FROM source of this statement or of a sibling CTE body, joined by
//   CROSS/INNER (a null-extended side can turn "removed" rows into padding);
// - no reference anywhere else (derived table, subquery, set-op branch), so
//   every restriction is readable from a WHERE clause;
// - every site has at least one restriction on that site's alias (a site
//   without one makes the disjunction TRUE);
// - the body is `SELECT <plain columns> FROM <one base table>` (no renaming,
//   grouping, DISTINCT, LIMIT/OFFSET, QUALIFY, window, subquery, set-op), so
//   stripping a qualifier still names a body column;
// - the cost estimate says the disjunction actually reduces the row count
//   (`EstimateSelectivity < 1`), so a tautology is not pushed just because it
//   is syntactically present.
namespace {
Expression StripCteQualifier(const Expression& expression,
                             const std::string& qualifier) {
  return MapExpression(
      expression,
      [](const Expression& e) { return e->Type() != TypeTag::kQueryExp; },
      [&](const Expression& e) -> Expression {
        if (e->Type() == TypeTag::kColumnValue) {
          const ColumnName& column = e->AsColumnValue().GetColumnName();
          if (column.schema == qualifier) {
            return ColumnValueExp(ColumnName("", column.name));
          }
        }
        return e;
      });
}
}  // namespace

size_t CountNestedCteReferences(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement, const std::string& name,
    bool count_own_sources, bool walk_with_queries);

void CountNestedCteReferencesInExpression(  // NOLINT(misc-no-recursion)
    const Expression& expression, const std::string& name, size_t* count) {
  VisitExpressionQueryNodes(expression, [&](const SelectStatement* q) {
    *count += CountNestedCteReferences(*q, name, true, true);
  });
}

size_t CountNestedCteReferences(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement, const std::string& name,
    bool count_own_sources, bool walk_with_queries) {
  size_t count = 0;
  for (const SelectSource& source : statement.Sources()) {
    if (count_own_sources && source.query == nullptr && !source.unnest &&
        source.table == name) {
      ++count;
    }
    if (source.query != nullptr) {
      count += CountNestedCteReferences(*source.query, name, true, true);
    }
    CountNestedCteReferencesInExpression(source.join_condition, name, &count);
    CountNestedCteReferencesInExpression(source.unnest, name, &count);
  }
  VisitStatementClauses(statement, [&](const Expression& expr) {
    CountNestedCteReferencesInExpression(expr, name, &count);
  });
  for (const auto& branch : statement.UnionAll()) {
    if (branch != nullptr) {
      count += CountNestedCteReferences(*branch, name, true, true);
    }
  }
  if (const auto& tree = statement.GetSetOperationTree(); tree != nullptr) {
    if (tree->first != nullptr) {
      count += CountNestedCteReferences(*tree->first, name, true, true);
    }
    for (const auto& branch : tree->branches) {
      if (branch != nullptr) {
        count += CountNestedCteReferences(*branch, name, true, true);
      }
    }
  }
  if (walk_with_queries) {
    for (const auto& [cte_name, cte_body] : statement.WithQueries()) {
      if (cte_body != nullptr &&
          !(cte_name == name && statement.IsRecursiveWith(cte_name))) {
        count += CountNestedCteReferences(*cte_body, name, true, true);
      }
    }
  }
  return count;
}

// Collects every reference site of `name`, or returns false when a reference
// exists that the pushdown cannot reason about.  `name`'s own body is not a
// consumer: a self-named source there is not visible to the entry itself (it
// resolves to the enclosing WITH or to a catalog table), so it is somebody
// else's CTE.
namespace {
struct SharedCteSite {
  SelectStatement* consumer{nullptr};
  std::string alias;
};

bool CollectSharedCteSites(SelectStatement* outer, const std::string& name,
                           std::vector<SharedCteSite>* sites) {
  std::vector<SelectStatement*> consumers{outer};
  consumers.reserve(1 + outer->WithQueries().size());
  for (const auto& [entry, body] : outer->WithQueries()) {
    if (entry != name && body != nullptr) {
      consumers.push_back(body.get());
    }
  }
  for (SelectStatement* consumer : consumers) {
    if (CountNestedCteReferences(*consumer, name, /*count_own_sources=*/false,
                                 /*walk_with_queries=*/consumer != outer) !=
        0) {
      return false;
    }
    for (const SelectSource& source : consumer->Sources()) {
      if (source.table != name) {
        continue;
      }
      if (source.query != nullptr || source.unnest || source.is_lateral ||
          source.sample.has_value() ||
          (source.join_type != JoinType::kCross &&
           source.join_type != JoinType::kInner)) {
        return false;
      }
      sites->push_back(
          SharedCteSite{.consumer = consumer,
                        .alias = source.alias.empty() ? name : source.alias});
    }
  }
  return true;
}
}  // namespace

// The pushed predicate is written against the body's own scope, so the body
// has to be a plain projection of one base table whose output names are the
// base column names.
// Folds simple signed-int64 constant addition/subtraction (e.g. `1 + 1` -> `2`)
// inside consumer restrictions so pushed CTE disjunctions match table stats and
// integer zone-map/peek filters.
namespace {
Expression FoldSimpleIntArith(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kBinaryExp) {
    const auto& bin = expr->AsBinaryExpression();
    Expression lhs = FoldSimpleIntArith(bin.Left());
    Expression rhs = FoldSimpleIntArith(bin.Right());
    if (lhs && rhs && lhs->Type() == TypeTag::kConstantValue &&
        rhs->Type() == TypeTag::kConstantValue) {
      const Value& lv = lhs->AsConstantValue().GetValue();
      const Value& rv = rhs->AsConstantValue().GetValue();
      if (lv.type == ValueType::kInt64 && rv.type == ValueType::kInt64) {
        int64_t out = 0;
        if (bin.Op() == BinaryOperation::kAdd &&
            !__builtin_add_overflow(lv.value.int_value, rv.value.int_value,
                                    &out)) {
          return ConstantValueExp(Value(out));
        }
        if (bin.Op() == BinaryOperation::kSubtract &&
            !__builtin_sub_overflow(lv.value.int_value, rv.value.int_value,
                                    &out)) {
          return ConstantValueExp(Value(out));
        }
      }
    }
    if (lhs.get() != bin.Left().get() || rhs.get() != bin.Right().get()) {
      return BinaryExpressionExp(std::move(lhs), bin.Op(), std::move(rhs));
    }
  }
  return expr;
}
}  // namespace

namespace {
bool CteBodyTakesRestriction(SelectStatement& body,
                             std::vector<SelectStatement*>* targets_out,
                             std::unordered_set<std::string>* outputs,
                             std::vector<std::string>* target_tables_out) {
  // GROUP BY bodies are allowed when the pushed predicate names only grouping
  // keys (see the group_keys filter below): the disjunction is a WHERE on the
  // base relation, so aggregate outputs do not exist yet at that point.
  // Also allow:
  //   (1) a projection/filter wrapper over a single inner-join GROUP BY
  //       derived table (TPC-DS Q39 `inv`/`foo`), and
  //   (2) a GROUP BY over a UNION [ALL|DISTINCT] derived table whose branches
  //       each expose the grouping key from an inner-joined base table
  //       (TPC-DS Q75 `all_sales`).
  // Lean proofs:
  //   lean/TinylambOpt/RollupAndJoinFilterRewrites.lean
  //     (shared_cte_disjunct_pushdown_sound)
  //   lean/TinylambOpt/ResearchProofs/QueryRewrites/PivotedAggregatesAndSemijoinFilters.lean
  //     (CteVarianceCoeffSelfJoinPivot_sound)
  //   lean/TinylambOpt/ResearchProofs/SemijoinFiltersAndGroupThresholds.lean
  //     (LeftJoinRightSideKeyFilterPushdown_sound)
  if (body.Sources().size() != 1 || body.Having() || body.Distinct() ||
      !body.DistinctOn().empty() || body.HasLimit() || body.Offset() != 0 ||
      body.Qualify() || !body.UnionAll().empty() ||
      body.GetSetOperationTree() != nullptr || !body.WithQueries().empty() ||
      relational_detail::HasWindowFunctions(body)) {
    return false;
  }
  const SelectSource& source = body.Sources().front();
  if (source.unnest || source.is_lateral || source.sample.has_value() ||
      !source.using_columns.empty() || source.from_nested_join ||
      source.join_condition) {
    return false;
  }
  if (source.query != nullptr) {
    SelectStatement& inner = *source.query;
    // Case (2): GROUP BY over a UNION [ALL|DISTINCT] derived table (Q75).
    if (!body.GroupBy().empty() &&
        (!inner.UnionAll().empty() || inner.GetSetOperationTree() != nullptr)) {
      std::vector<SelectStatement*> branches;
      if (const auto& tree = inner.GetSetOperationTree(); tree != nullptr) {
        if (!tree->first || tree->branches.empty() ||
            tree->kinds.size() != tree->branches.size()) {
          return false;
        }
        for (SetOperationKind k : tree->kinds) {
          if (k != SetOperationKind::kUnionAll &&
              k != SetOperationKind::kUnion) {
            return false;
          }
        }
        branches.reserve(1 + tree->branches.size());
        branches.push_back(tree->first.get());
        for (const auto& br : tree->branches) {
          if (!br) {
            return false;
          }
          branches.push_back(br.get());
        }
      } else {
        if (inner.SetOperationKinds().size() != inner.UnionAll().size()) {
          return false;
        }
        for (SetOperationKind k : inner.SetOperationKinds()) {
          if (k != SetOperationKind::kUnionAll &&
              k != SetOperationKind::kUnion) {
            return false;
          }
        }
        branches.reserve(1 + inner.UnionAll().size());
        branches.push_back(&inner);
        for (const auto& br : inner.UnionAll()) {
          if (!br) {
            return false;
          }
          branches.push_back(br.get());
        }
      }
      std::unordered_set<std::string> body_gkeys;
      for (const Expression& key : body.GroupBy()) {
        if (!key || key->Type() != TypeTag::kColumnValue) {
          return false;
        }
        body_gkeys.insert(
            LoweredStarName(key->AsColumnValue().GetColumnName().name));
      }
      const SelectStatement& head_branch = *branches.front();
      const size_t ncols = head_branch.SelectList().size();
      if (ncols == 0) {
        return false;
      }
      std::vector<std::string> shared_inner_tables;
      std::unordered_set<std::string> branch_passthrough;
      for (size_t bi = 0; bi < branches.size(); ++bi) {
        SelectStatement* br = branches[bi];
        if (br->Sources().empty() || !br->GroupBy().empty() ||
            br->IsGroupAll() || br->Having() || br->Distinct() ||
            !br->DistinctOn().empty() || br->HasLimit() || br->Offset() != 0 ||
            br->Qualify() || !br->WithQueries().empty() ||
            br->SelectList().size() != ncols ||
            relational_detail::HasWindowFunctions(*br)) {
          return false;
        }
        std::vector<std::string> br_inner_tables;
        for (size_t si = 0; si < br->Sources().size(); ++si) {
          const SelectSource& isrc = br->Sources()[si];
          if (isrc.query != nullptr || isrc.unnest || isrc.is_lateral ||
              isrc.table.empty() || isrc.sample.has_value() ||
              !isrc.using_columns.empty() || isrc.from_nested_join) {
            return false;
          }
          if (si == 0 || isrc.join_type == JoinType::kInner ||
              isrc.join_type == JoinType::kCross) {
            br_inner_tables.push_back(isrc.table);
          } else if (isrc.join_type != JoinType::kLeft) {
            return false;
          }
        }
        if (bi == 0) {
          shared_inner_tables = std::move(br_inner_tables);
        } else {
          // Keep only inner-joined base tables present in every branch (e.g.
          // `date_dim`, `item`).
          std::erase_if(shared_inner_tables, [&](const std::string& t) {
            return std::ranges::none_of(
                br_inner_tables, [&](const std::string& u) {
                  return LoweredStarName(u) == LoweredStarName(t);
                });
          });
        }
        std::unordered_set<std::string> br_cols;
        for (size_t ci = 0; ci < ncols; ++ci) {
          const NamedExpression& it = br->SelectList()[ci];
          if (!it.expression ||
              it.expression->Type() != TypeTag::kColumnValue) {
            continue;
          }
          const ColumnName& cn = it.expression->AsColumnValue().GetColumnName();
          const NamedExpression& head_it = head_branch.SelectList()[ci];
          const std::string head_name =
              !head_it.name.empty()
                  ? head_it.name
                  : (head_it.expression &&
                             head_it.expression->Type() == TypeTag::kColumnValue
                         ? head_it.expression->AsColumnValue()
                               .GetColumnName()
                               .name
                         : std::string());
          if (!head_name.empty() && cn.schema.empty() &&
              LoweredStarName(cn.name) == LoweredStarName(head_name)) {
            br_cols.insert(head_name);
          }
        }
        if (bi == 0) {
          branch_passthrough = std::move(br_cols);
        } else {
          std::erase_if(branch_passthrough, [&](const std::string& c) {
            return !br_cols.contains(c);
          });
        }
      }
      if (shared_inner_tables.empty() || branch_passthrough.empty()) {
        return false;
      }
      for (const NamedExpression& item : body.SelectList()) {
        if (!item.expression ||
            item.expression->Type() != TypeTag::kColumnValue) {
          continue;
        }
        const ColumnName& col =
            item.expression->AsColumnValue().GetColumnName();
        if (!col.schema.empty() && col.schema != source.alias) {
          continue;
        }
        if (col.name == item.name &&
            body_gkeys.contains(LoweredStarName(col.name)) &&
            branch_passthrough.contains(col.name)) {
          outputs->insert(item.name);
        }
      }
      if (outputs->empty()) {
        return false;
      }
      *targets_out = std::move(branches);
      *target_tables_out = std::move(shared_inner_tables);
      return true;
    }

    if (!body.GroupBy().empty()) {
      return false;
    }
    if (inner.Sources().empty() || inner.GroupBy().empty() || inner.Having() ||
        inner.Distinct() || !inner.DistinctOn().empty() || inner.HasLimit() ||
        inner.Offset() != 0 || inner.Qualify() || !inner.UnionAll().empty() ||
        inner.GetSetOperationTree() != nullptr ||
        !inner.WithQueries().empty() ||
        relational_detail::HasWindowFunctions(inner)) {
      return false;
    }
    std::vector<std::string> tables;
    tables.reserve(inner.Sources().size());
    for (const SelectSource& isrc : inner.Sources()) {
      if (isrc.query != nullptr || isrc.unnest || isrc.is_lateral ||
          isrc.table.empty() || isrc.sample.has_value() ||
          !isrc.using_columns.empty() || isrc.from_nested_join ||
          (isrc.join_type != JoinType::kInner &&
           isrc.join_type != JoinType::kCross)) {
        return false;
      }
      tables.push_back(isrc.table);
    }
    std::unordered_set<std::string> group_keys;
    for (const Expression& key : inner.GroupBy()) {
      if (!key || ContainsQueryExpression(key)) {
        return false;
      }
      if (key->Type() == TypeTag::kColumnValue) {
        group_keys.insert(
            LoweredStarName(key->AsColumnValue().GetColumnName().name));
      }
    }
    if (group_keys.empty()) {
      return false;
    }
    std::unordered_set<std::string> inner_outputs;
    for (const NamedExpression& item : inner.SelectList()) {
      if (item.expression == nullptr ||
          item.expression->Type() != TypeTag::kColumnValue) {
        continue;
      }
      const ColumnName& col = item.expression->AsColumnValue().GetColumnName();
      if (col.name == item.name &&
          group_keys.contains(LoweredStarName(col.name))) {
        inner_outputs.insert(item.name);
      }
    }
    for (const NamedExpression& item : body.SelectList()) {
      if (item.expression == nullptr ||
          item.expression->Type() != TypeTag::kColumnValue) {
        continue;
      }
      const ColumnName& col = item.expression->AsColumnValue().GetColumnName();
      if (!col.schema.empty() && col.schema != source.alias) {
        continue;
      }
      if (col.name == item.name && inner_outputs.contains(col.name)) {
        outputs->insert(item.name);
      }
    }
    if (outputs->empty()) {
      return false;
    }
    targets_out->push_back(&inner);
    *target_tables_out = std::move(tables);
    return true;
  }
  if (source.table.empty()) {
    return false;
  }
  std::unordered_set<std::string> group_keys;
  if (!body.GroupBy().empty()) {
    for (const Expression& key : body.GroupBy()) {
      if (!key || key->Type() != TypeTag::kColumnValue) {
        return false;
      }
      group_keys.insert(
          LoweredStarName(key->AsColumnValue().GetColumnName().name));
    }
  }
  for (const NamedExpression& item : body.SelectList()) {
    if (item.expression == nullptr ||
        item.expression->Type() != TypeTag::kColumnValue) {
      // An aggregate output cannot be named by a pushed WHERE; skip it rather
      // than rejecting the whole body (other grouping-key outputs may remain).
      if (!body.GroupBy().empty()) {
        continue;
      }
      return false;
    }
    const ColumnName& column = item.expression->AsColumnValue().GetColumnName();
    if (!column.schema.empty() && column.schema != source.alias &&
        column.schema != source.table) {
      return false;
    }
    if (column.name != item.name) {
      return false;
    }
    if (!group_keys.empty() &&
        !group_keys.contains(LoweredStarName(column.name))) {
      continue;
    }
    outputs->insert(item.name);
  }
  if (outputs->empty()) {
    return false;
  }
  targets_out->push_back(&body);
  target_tables_out->push_back(source.table);
  return true;
}
}  // namespace

}  // namespace select_rewrite_detail

// Lean proof: lean/TinylambOpt/RollupAndJoinFilterRewrites.lean
// (shared_cte_disjunct_pushdown_sound, cte_materialize_halves_body_evaluations,
//  cte_volatile_inline_unsound — the body must not be inlined twice when
//  volatile calls are present)
// Lean proof:
// lean/TinylambOpt/ResearchProofs/QueryRewrites/PivotedAggregatesAndSemijoinFilters.lean
// (CteVarianceCoeffSelfJoinPivot_sound)
size_t PushSharedCteRestrictions(SelectStatement* outer,
                                 TransactionContext& ctx) {
  if (outer == nullptr || outer->WithQueries().empty()) {
    return 0;
  }
  std::vector<std::string> entries;
  entries.reserve(outer->WithQueries().size());
  for (const auto& [name, body] : outer->WithQueries()) {
    if (!outer->IsRecursiveWith(name) && body != nullptr &&
        outer->RecursiveDepthOf(name) == nullptr) {
      entries.push_back(name);
    }
  }
  std::ranges::sort(entries);
  size_t pushed = 0;
  for (const std::string& name : entries) {
    SelectStatement& body = *outer->WithQueries().at(name);
    std::vector<SelectStatement*> targets;
    std::unordered_set<std::string> outputs;
    std::vector<std::string> target_tables;
    if (!CteBodyTakesRestriction(body, &targets, &outputs, &target_tables) ||
        targets.empty() || target_tables.empty()) {
      continue;
    }
    std::vector<SharedCteSite> sites;
    if (!CollectSharedCteSites(outer, name, &sites) || sites.size() < 2) {
      continue;
    }
    std::vector<Expression> restrictions;
    restrictions.reserve(sites.size());
    bool every_site_restricts = true;
    for (const SharedCteSite& site : sites) {
      std::vector<Expression> local;
      const auto conjuncts = SplitConjuncts(site.consumer->WhereClause());
      local.reserve(conjuncts.size());
      for (const Expression& conjunct : conjuncts) {
        if (!conjunct || !ReferencesOnly(conjunct, {site.alias})) {
          continue;
        }
        // TouchedColumns / StripCteQualifier cannot see inside a subquery,
        // so a correlated reference to another FROM source would be
        // re-scoped into the CTE body. Leave such conjuncts at the consumer.
        if (ContainsQueryExpression(conjunct)) {
          continue;
        }
        Expression stripped =
            FoldSimpleIntArith(StripCteQualifier(conjunct, site.alias));
        const bool names_outputs = std::ranges::all_of(
            stripped->TouchedColumns(), [&outputs](const ColumnName& column) {
              return column.schema.empty() && outputs.contains(column.name);
            });
        if (!names_outputs) {
          local.clear();
          every_site_restricts = false;
          break;
        }
        local.push_back(std::move(stripped));
      }
      if (local.empty()) {
        every_site_restricts = false;
        break;
      }
      restrictions.push_back(CombineConjuncts(local));
    }
    if (!every_site_restricts) {
      continue;
    }
    Expression disjunction = restrictions.front();
    for (size_t i = 1; i < restrictions.size(); ++i) {
      disjunction = BinaryExpressionExp(disjunction, BinaryOperation::kOr,
                                        restrictions[i]);
    }
    // Cost gate: when statistics are present, only materialize a narrower cell
    // when the estimate says the disjunction drops rows (selectivity < 1.0).
    // Without statistics (no ANALYZE yet), single-target cells stay unfiltered,
    // while multi-target UNION-over-GROUP BY cells still push the disjunction.
    std::string chosen_table;
    if (target_tables.size() == 1) {
      chosen_table = target_tables.front();
    } else {
      const auto touched = disjunction->TouchedColumns();
      if (touched.empty()) {
        continue;
      }
      size_t matching_tables = 0;
      for (const std::string& tname : target_tables) {
        const StatusOr<std::shared_ptr<Table>> t = ctx.GetTable(tname);
        if (!t.HasValue()) {
          matching_tables = 0;
          break;
        }
        const Schema& sch = t.Value()->GetSchema();
        bool has_any = false;
        bool has_all = true;
        for (const ColumnName& col : touched) {
          if (sch.Offset(col) >= 0) {
            has_any = true;
          } else {
            has_all = false;
          }
        }
        if (has_any) {
          if (!has_all) {
            matching_tables = 2;
            break;
          }
          chosen_table = tname;
          ++matching_tables;
        }
      }
      if (matching_tables != 1) {
        continue;
      }
    }
    const StatusOr<std::shared_ptr<Table>> found_table =
        ctx.GetTable(chosen_table);
    const StatusOr<std::shared_ptr<TableStatistics>> found_stats =
        ctx.GetStats(chosen_table);
    if (!found_table.HasValue()) {
      continue;
    }
    if (found_stats.HasValue() && found_stats.Value()->Rows() > 0) {
      const double selectivity = found_stats.Value()->EstimateSelectivity(
          found_table.Value()->GetSchema(), disjunction);
      if (!(selectivity < 1.0)) {
        continue;
      }
    } else if (targets.size() <= 1) {
      continue;
    }
    for (SelectStatement* target : targets) {
      std::vector<Expression> conjuncts;
      conjuncts.reserve(2);
      if (target->WhereClause()) {
        conjuncts.push_back(target->WhereClause());
      }
      conjuncts.push_back(disjunction);
      target->SetWhereClause(CombineConjuncts(conjuncts));
    }
    ++pushed;
  }
  return pushed;
}

// M5 derived-table flattening (first slice): inline a FROM-subquery over a
// single base table when the rewrite provably preserves the row multiset.
// The derived source `s` over `SELECT <outputs> FROM t [WHERE w]` becomes the
// base table under alias `s`, output references `s.name` substitute the
// (immutable) inner expression, and the inner WHERE merges into the outer
// WHERE — or into the ON condition when the flattened source is the
// null-supplying side of an outer join (filtering it after padding would
// drop padded rows instead of merely failing the match).
//
// Soundness gates (anything else keeps the relational path):
// - single plain-table inner source; no CTEs (inner or outer), grouping,
//   aggregates, DISTINCT, LIMIT/OFFSET, QUALIFY, window functions, set-ops,
//   subqueries, or stars the catalog cannot expand;
// - non-correlated: every inner column reference binds inside the inner
//   table (qualified with the inner alias/table, or bare and present there);
// - substituted outputs are immutable per row (a volatile output referenced
//   twice must evaluate once, as in the materialized derived table);
// - no observability shift for outer scopes: qualified `s.name` must name a
//   derived output, and no bare outer reference may collide with a base
//   column hidden by the derived table.
namespace select_rewrite_detail {
bool DerivedExpressionIsImmutable(const Expression& expression) {
  return !AnyExpressionNode(expression, [](const Expression& e) {
    switch (e->Type()) {
      case TypeTag::kQueryExp:
      case TypeTag::kAggregateExp:
      case TypeTag::kWindowFunctionExp:
        return true;
      case TypeTag::kFunctionCallExp:
        return GetFunctionVolatility(
                   e->AsFunctionCallExpression().FuncName()) !=
               Volatility::kImmutable;
      default:
        return false;
    }
  });
}

struct DerivedScope {
  std::string derived_alias;
  std::string inner_alias;
  std::string base_table;
  Schema base_schema;
  // Lowered output name -> rebound inner expression (qualifiers already name
  // the derived alias).
  std::unordered_map<std::string, Expression> outputs;
  // Lowered base column names hidden by the derived table (for the bare-name
  // collision gate).
  std::unordered_set<std::string> hidden_columns;
};

namespace {
std::optional<Expression> RebindInnerExpression(const Expression& expression,
                                                const DerivedScope& scope) {
  return TryMapExpression(
      expression, [](const Expression&) { return true; },
      [&](const Expression& e, bool*) -> std::optional<Expression> {
        if (e->Type() == TypeTag::kColumnValue) {
          const ColumnName& column = e->AsColumnValue().GetColumnName();
          if (column.name == "*") {
            return std::nullopt;
          }
          if (!column.schema.empty()) {
            if (!IdentifierEquals(column.schema, scope.inner_alias) &&
                !IdentifierEquals(column.schema, scope.base_table)) {
              return std::nullopt;
            }
            return ColumnValueExp(ColumnName(scope.derived_alias, column.name));
          }
          if (scope.base_schema.Offset(ColumnName("", column.name)) < 0) {
            return std::nullopt;
          }
          return ColumnValueExp(ColumnName(scope.derived_alias, column.name));
        }
        return e;
      });
}

std::optional<Expression> SubstituteDerivedOutputs(
    const Expression& expression, const DerivedScope& scope,
    const std::unordered_set<std::string>& base_column_names) {
  return TryMapExpression(
      expression, [](const Expression&) { return true; },
      [&](const Expression& e, bool*) -> std::optional<Expression> {
        if (e->Type() == TypeTag::kQueryExp) {
          return std::nullopt;
        }
        if (e->Type() == TypeTag::kColumnValue) {
          const ColumnName& column = e->AsColumnValue().GetColumnName();
          if (column.name == "*") {
            return e;
          }
          if (!column.schema.empty()) {
            if (!IdentifierEquals(column.schema, scope.derived_alias)) {
              return e;
            }
            const auto found = scope.outputs.find(LoweredStarName(column.name));
            if (found == scope.outputs.end()) {
              return std::nullopt;
            }
            return found->second;
          }
          const std::string lowered = LoweredStarName(column.name);
          const auto found = scope.outputs.find(lowered);
          if (found == scope.outputs.end()) {
            return e;
          }
          if (base_column_names.contains(lowered)) {
            return std::nullopt;
          }
          return found->second;
        }
        return e;
      });
}

Expression RebindStarReplaceExpression(
    const Expression& expression, const std::string& relation,
    const std::unordered_set<std::string>& base_column_names) {
  return MapExpression(
      expression, [](const Expression&) { return true; },
      [&](const Expression& e) -> Expression {
        if (e->Type() == TypeTag::kColumnValue) {
          const ColumnName& column = e->AsColumnValue().GetColumnName();
          if (column.name != "*" && column.schema.empty() &&
              base_column_names.contains(LoweredStarName(column.name))) {
            return ColumnValueExp(ColumnName(relation, column.name));
          }
        }
        return e;
      });
}
}  // namespace

// Expands one star select item carrying EXCEPT / REPLACE modifiers over one
// star-target schema, appending the surviving columns in order.  A REPLACE
// target keeps its output position and name but emits the rebound expression.
// Entries that resolve against *this* schema are reported in the resolved
// sets; a bare star over several relations resolves each modifier against
// whichever relation owns the column, and the caller turns names that match
// no relation into a loud error.
}  // namespace select_rewrite_detail

void ExpandStarWithModifiers(
    const NamedExpression& item, const std::string& relation,
    const Schema& schema, std::vector<NamedExpression>* out,
    std::unordered_set<std::string>* resolved_except,
    std::unordered_set<std::string>* resolved_replace) {
  const StarModifiers& modifiers = *item.star_modifiers;
  std::unordered_set<std::string> base_column_names;
  base_column_names.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    base_column_names.insert(LoweredStarName(schema.GetColumn(i).Name().name));
  }
  const std::string lowered_relation = LoweredStarName(relation);
  std::unordered_set<std::string> except;
  except.reserve(modifiers.except_columns.size());
  for (const std::string& entry : modifiers.except_columns) {
    const std::string lowered = LoweredStarName(entry);
    const size_t dot = lowered.find('.');
    std::string name = lowered;
    if (dot != std::string::npos) {
      // A qualified spelling must name this relation to resolve here.
      if (lowered.substr(0, dot) != lowered_relation) {
        continue;
      }
      name = lowered.substr(dot + 1);
    }
    if (!base_column_names.contains(name)) {
      continue;
    }
    except.insert(name);
    resolved_except->insert(lowered);
  }
  std::unordered_map<std::string, const Expression*> replace;
  replace.reserve(modifiers.replace_items.size());
  for (const StarReplaceItem& item_replace : modifiers.replace_items) {
    const std::string lowered = LoweredStarName(item_replace.column);
    if (!base_column_names.contains(lowered)) {
      continue;
    }
    replace.emplace(lowered, &item_replace.expression);
    resolved_replace->insert(lowered);
  }
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const std::string& column_name = schema.GetColumn(i).Name().name;
    const std::string lowered = LoweredStarName(column_name);
    if (except.contains(lowered)) {
      continue;
    }
    const auto replaced = replace.find(lowered);
    if (replaced != replace.end()) {
      out->emplace_back(column_name,
                        RebindStarReplaceExpression(*replaced->second, relation,
                                                    base_column_names));
      continue;
    }
    out->emplace_back(ColumnName(relation, column_name));
  }
}

namespace select_rewrite_detail {

namespace {
bool FlattenOneDerivedSource(SelectStatement* outer, size_t index,
                             TransactionContext& ctx);
}  // namespace
// True when the expression carries a `*` column reference at any depth,
// including the lone-star value-table wrapper (`__value_table_value(*)`,
// which selects the row as a value rather than expanding columns). Star
// expansion over derived tables keeps its dedicated (relational) path in
// this slice.
namespace {
bool ContainsStarReference(const Expression& expression) {
  return AnyExpressionNode(expression, [](const Expression& current) {
    return current->Type() == TypeTag::kColumnValue &&
           current->AsColumnValue().GetColumnName().name == "*";
  });
}

bool UnionProjectionExpressionSafe(const Expression& expression) {
  return expression != nullptr && DerivedExpressionIsImmutable(expression);
}
}  // namespace

namespace {
bool UnionBranchShapeOk(const SelectStatement& part, bool is_head) {
  if (part.Sources().size() != 1 || !part.WithQueries().empty() ||
      !part.GroupBy().empty() || part.Having() || part.Distinct() ||
      !part.DistinctOn().empty() || part.Qualify()) {
    return false;
  }
  // Parenthesized (grouped) set operations change meaning when flattened;
  // the top-level gate already confined this merge to ungrouped trees, and
  // branches must not nest set operations at all.
  const auto& tree = part.GetSetOperationTree();
  if (tree != nullptr && (tree->grouped || !is_head)) {
    return false;
  }
  // The head's own UNION ALL list is what is being merged (not a nested set
  // operation); its ORDER BY / LIMIT / OFFSET are result-level modifiers
  // that stay put. Branches must be bare.
  if (!is_head && (!part.UnionAll().empty() || part.HasLimit() ||
                   part.Offset() != 0 || !part.OrderBy().empty())) {
    return false;
  }
  const SelectSource& source = part.Sources().front();
  if (source.query != nullptr || source.unnest || source.is_lateral ||
      source.sample || source.table.empty() || !source.using_columns.empty() ||
      source.from_nested_join || source.join_condition ||
      (source.join_type != JoinType::kCross &&
       source.join_type != JoinType::kInner)) {
    return false;
  }
  // A window call is evaluated over the whole query block, so merging the
  // branch into one shared scan would recompute it over the union of every
  // branch's rows (wrong frames/ranks). Keep window-bearing branches on the
  // set-operation path.
  if (relational_detail::HasWindowFunctions(part)) {
    return false;
  }
  return std::ranges::all_of(
      part.SelectList(), [](const NamedExpression& item) {
        return item.expression &&
               !relational_detail::ContainsAggregate(item.expression) &&
               UnionProjectionExpressionSafe(item.expression);
      });
}
}  // namespace

// Expands `*` select items of a single-table part over the catalog. False
// when unexpandable (unknown table stays relational).
namespace {
std::optional<std::vector<NamedExpression>>
ComputeExpandedUnionBranchSelectList(const SelectStatement* part,
                                     TransactionContext& ctx) {
  if (part == nullptr || part->Sources().size() != 1) {
    return std::nullopt;
  }
  bool has_star = false;
  for (const NamedExpression& item : part->SelectList()) {
    if (item.expression && item.expression->Type() == TypeTag::kColumnValue &&
        item.expression->AsColumnValue().GetColumnName().name == "*") {
      has_star = true;
      break;
    }
  }
  if (!has_star) {
    return part->SelectList();
  }
  const SelectSource& source = part->Sources().front();
  StatusOr<std::shared_ptr<Table>> found = ctx.GetTable(source.table);
  if (!found.HasValue()) {
    return std::nullopt;
  }
  const std::string relation =
      source.alias.empty() ? source.table : source.alias;
  std::vector<NamedExpression> expanded;
  for (const NamedExpression& item : part->SelectList()) {
    if (item.expression && item.expression->Type() == TypeTag::kColumnValue &&
        item.expression->AsColumnValue().GetColumnName().name == "*") {
      const ColumnName& star = item.expression->AsColumnValue().GetColumnName();
      if (!star.schema.empty() && !IdentifierEquals(star.schema, relation) &&
          !IdentifierEquals(star.schema, source.table)) {
        return std::nullopt;
      }
      if (item.star_modifiers) {
        std::unordered_set<std::string> resolved_except;
        std::unordered_set<std::string> resolved_replace;
        ExpandStarWithModifiers(item, relation, found.Value()->GetSchema(),
                                &expanded, &resolved_except, &resolved_replace);
        if (resolved_except.size() !=
                item.star_modifiers->except_columns.size() ||
            resolved_replace.size() !=
                item.star_modifiers->replace_items.size()) {
          return std::nullopt;
        }
        continue;
      }
      for (size_t i = 0; i < found.Value()->GetSchema().ColumnCount(); ++i) {
        const std::string& col =
            found.Value()->GetSchema().GetColumn(i).Name().name;
        expanded.emplace_back(col, ColumnValueExp(ColumnName(relation, col)));
      }
      continue;
    }
    expanded.push_back(item);
  }
  return expanded;
}
}  // namespace

// Collects single-column equality-to-constant (or IS NULL) conjuncts for the
// disjointness proof: lowered column name -> constant, or nullopt for
// IS NULL (equal only to itself, so two IS NULL branches correctly fail the
// all-different proof while IS NULL vs a constant passes it).
namespace {
void CollectEqualityConsts(
    const Expression& where,
    std::unordered_map<std::string, std::optional<Value>>* out) {
  if (!where || out == nullptr) {
    return;
  }
  for (const Expression& conjunct : SplitConjuncts(where)) {
    if (!conjunct) {
      continue;
    }
    if (conjunct->Type() == TypeTag::kBinaryExp &&
        conjunct->AsBinaryExpression().Op() == BinaryOperation::kEquals) {
      const auto& binary = conjunct->AsBinaryExpression();
      const Expression* column_side = nullptr;
      const Expression* const_side = nullptr;
      if (binary.Left()->Type() == TypeTag::kColumnValue &&
          binary.Right()->Type() == TypeTag::kConstantValue) {
        column_side = &binary.Left();
        const_side = &binary.Right();
      } else if (binary.Right()->Type() == TypeTag::kColumnValue &&
                 binary.Left()->Type() == TypeTag::kConstantValue) {
        column_side = &binary.Right();
        const_side = &binary.Left();
      }
      if (column_side != nullptr && const_side != nullptr) {
        const ColumnName& column =
            (*column_side)->AsColumnValue().GetColumnName();
        const Value& constant = (*const_side)->AsConstantValue().GetValue();
        if (!constant.IsNull()) {
          out->emplace(LoweredStarName(column.name), constant);
        }
      }
      continue;
    }
    if (conjunct->Type() == TypeTag::kUnaryExp &&
        conjunct->AsUnaryExpression().Op() == UnaryOperation::kIsNull &&
        conjunct->AsUnaryExpression().Child()->Type() ==
            TypeTag::kColumnValue) {
      const ColumnName& column = conjunct->AsUnaryExpression()
                                     .Child()
                                     ->AsColumnValue()
                                     .GetColumnName();
      out->emplace(LoweredStarName(column.name), std::nullopt);
    }
  }
}
}  // namespace

namespace {
bool UnionBranchesDisjoint(const std::vector<const SelectStatement*>& parts) {
  // One shared column pinned to pairwise-different same-type constants.
  // Extra conjuncts only narrow further, preserving disjointness.
  std::unordered_map<std::string, std::vector<std::optional<Value>>> by_column;
  for (const SelectStatement* part : parts) {
    // Parameter slots masquerade as constants after slotization: their value
    // comes from the prepared statement's parameters and can change on replay,
    // so a "disjoint" proof from such a literal would silently break UNION ALL
    // when a later binding makes the branches overlap.
    if (ContainsParameterSlot(part->WhereClause())) {
      return false;
    }
    std::unordered_map<std::string, std::optional<Value>> consts;
    CollectEqualityConsts(part->WhereClause(), &consts);
    for (const auto& [column, value] : consts) {
      by_column[column].push_back(value);
    }
  }
  for (const auto& [column, values] : by_column) {
    (void)column;
    if (values.size() != parts.size()) {
      continue;
    }
    bool pairwise_different = true;
    for (size_t i = 0; i < values.size() && pairwise_different; ++i) {
      for (size_t j = i + 1; j < values.size(); ++j) {
        const std::optional<Value>& left = values[i];
        const std::optional<Value>& right = values[j];
        if (!left.has_value() || !right.has_value()) {
          pairwise_different = left.has_value() != right.has_value();
        } else if (left->type != right->type || *left == *right) {
          pairwise_different = false;
        }
        if (!pairwise_different) {
          break;
        }
      }
    }
    if (pairwise_different) {
      return true;
    }
  }
  return false;
}
}  // namespace

}  // namespace select_rewrite_detail

// Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
//   (merge_compatible_union_branches_sound)
bool MergeCompatibleUnionBranches(SelectStatement* outer,
                                  TransactionContext& ctx) {
  if (outer == nullptr || outer->UnionAll().empty()) {
    return false;
  }
  if (outer->GetSetOperationTree() != nullptr &&
      outer->GetSetOperationTree()->grouped) {
    return false;
  }
  if (outer->UnionByName()) {
    return false;
  }
  for (const SetOperationMatch& match : outer->Matches()) {
    if (match.corresponding || match.by_name || !match.columns.empty()) {
      return false;
    }
  }
  bool all_all = true;
  bool all_distinct = true;
  for (size_t i = 0; i < outer->UnionAll().size(); ++i) {
    const SetOperationKind kind = i < outer->SetOperationKinds().size()
                                      ? outer->SetOperationKinds()[i]
                                      : SetOperationKind::kUnionAll;
    all_all = all_all && kind == SetOperationKind::kUnionAll;
    all_distinct = all_distinct && kind == SetOperationKind::kUnion;
  }
  if (!all_all && !all_distinct) {
    return false;
  }
  // Parts: the head (this statement's own clauses; its ORDER BY / LIMIT /
  // OFFSET are result-level and stay put) plus every branch.
  std::vector<SelectStatement*> parts;
  parts.reserve(outer->UnionAll().size() + 1);
  parts.push_back(outer);
  for (const auto& branch : outer->UnionAll()) {
    if (branch == nullptr) {
      return false;
    }
    parts.push_back(branch.get());
  }
  if (!UnionBranchShapeOk(*parts[0], /*is_head=*/true)) {
    return false;
  }
  for (size_t i = 1; i < parts.size(); ++i) {
    if (!UnionBranchShapeOk(*parts[i], /*is_head=*/false)) {
      return false;
    }
  }
  const SelectSource& head_source = parts[0]->Sources().front();
  for (size_t i = 1; i < parts.size(); ++i) {
    const SelectSource& source = parts[i]->Sources().front();
    if (!IdentifierEquals(source.table, head_source.table) ||
        !IdentifierEquals(source.alias.empty() ? source.table : source.alias,
                          head_source.alias.empty() ? head_source.table
                                                    : head_source.alias)) {
      return false;
    }
  }
  const std::vector<NamedExpression>& head_list = parts[0]->SelectList();
  if (head_list.empty()) {
    return false;
  }
  for (size_t i = 1; i < parts.size(); ++i) {
    const std::vector<NamedExpression>& branch_list = parts[i]->SelectList();
    if (branch_list.size() != head_list.size()) {
      return false;
    }
    for (size_t c = 0; c < head_list.size(); ++c) {
      if (!head_list[c].expression || !branch_list[c].expression ||
          !ExprAstEquals(head_list[c].expression, branch_list[c].expression)) {
        return false;
      }
    }
  }
  if (all_all) {
    std::vector<const SelectStatement*> const_parts(parts.begin(), parts.end());
    if (!UnionBranchesDisjoint(const_parts)) {
      return false;
    }
  }
  Expression merged;
  for (SelectStatement* part : parts) {
    Expression branch_where = part->WhereClause()
                                  ? part->WhereClause()
                                  : ConstantValueExp(Value(true));
    merged =
        merged ? BinaryExpressionExp(merged, BinaryOperation::kOr, branch_where)
               : branch_where;
  }
  if (!merged) {
    return false;
  }
  // An integer ORDER BY item is a SELECT-list ordinal. The set-operation
  // path translates it, but this merge collapses to a plain SELECT whose
  // ordinary path would treat the constant as a no-op sort key (silently
  // ignoring the ordering and any LIMIT). Validate the ordinals here, after
  // every other bail-out, but bind them only after star expansion: binding
  // against a literal `*` head item first would leave a `*` sort key in the
  // merged plain SELECT after its select list has been expanded to real
  // columns.
  std::vector<bool> is_ordinal(outer->OrderBy().size(), false);
  for (size_t i = 0; i < outer->OrderBy().size(); ++i) {
    const Expression& term = outer->OrderBy()[i].expression;
    if (!term || term->Type() != TypeTag::kConstantValue) {
      continue;
    }
    const Value& value = term->AsConstantValue().GetValue();
    if (value.type != ValueType::kInt64 || value.IsNull()) {
      continue;
    }
    const int64_t ordinal = value.value.int_value;
    // Do not check the upper bound against head_list: it is the pre-expansion
    // list, so `SELECT t.*` has width 1 even though ORDER BY 2 is valid once
    // the star expands. The post-expansion check below is authoritative for
    // both widening and narrowing (EXCEPT/REPLACE) stars.
    if (ordinal < 1) {
      return false;
    }
    is_ordinal[i] = true;
  }
  // Compute expanded branch select lists and validate ordinals before mutating
  // any branch, so a rejected merge leaves the statement completely untouched.
  std::vector<std::vector<NamedExpression>> expanded_lists;
  expanded_lists.reserve(parts.size());
  for (const SelectStatement* part : parts) {
    std::optional<std::vector<NamedExpression>> expanded =
        ComputeExpandedUnionBranchSelectList(part, ctx);
    if (!expanded.has_value()) {
      return false;
    }
    expanded_lists.push_back(std::move(*expanded));
  }
  // Verify post-expansion projection equivalence across all branches:
  // star modifiers (EXCEPT / REPLACE) live on NamedExpression::star_modifiers
  // and are invisible to the pre-expansion `expression->ToString()` check, so
  // two branches like `SELECT t.* EXCEPT(a)` and `SELECT t.* EXCEPT(b)` (or
  // differing REPLACE expressions / widths) diverge only after expansion.
  const std::vector<NamedExpression>& expanded_head = expanded_lists[0];
  if (expanded_head.empty()) {
    return false;
  }
  for (size_t i = 1; i < expanded_lists.size(); ++i) {
    const std::vector<NamedExpression>& expanded_branch = expanded_lists[i];
    if (expanded_branch.size() != expanded_head.size()) {
      return false;
    }
    for (size_t c = 0; c < expanded_head.size(); ++c) {
      if (!expanded_head[c].expression || !expanded_branch[c].expression ||
          expanded_head[c].star_modifiers ||
          expanded_branch[c].star_modifiers ||
          !ExprAstEquals(expanded_head[c].expression,
                         expanded_branch[c].expression)) {
        return false;
      }
    }
  }
  std::optional<std::vector<SelectStatement::OrderByTerm>> rebound_order;
  if (std::ranges::any_of(is_ordinal, [](bool flag) { return flag; })) {
    std::vector<SelectStatement::OrderByTerm> order_terms;
    order_terms.reserve(outer->OrderBy().size());
    for (size_t i = 0; i < outer->OrderBy().size(); ++i) {
      const SelectStatement::OrderByTerm& term = outer->OrderBy()[i];
      if (!is_ordinal[i]) {
        order_terms.push_back(term);
        continue;
      }
      const Value& value = term.expression->AsConstantValue().GetValue();
      const auto ordinal = static_cast<size_t>(value.value.int_value);
      // Re-read the expanded head list: a star (with optional EXCEPT/REPLACE
      // modifiers) may have changed both the width and the item expressions.
      if (ordinal > expanded_head.size() ||
          !expanded_head[ordinal - 1].expression ||
          ContainsStarReference(expanded_head[ordinal - 1].expression)) {
        return false;
      }
      order_terms.push_back({expanded_head[ordinal - 1].expression,
                             term.ascending, term.nulls_first});
    }
    rebound_order = std::move(order_terms);
  }
  for (size_t i = 0; i < parts.size(); ++i) {
    parts[i]->SetSelectList(std::move(expanded_lists[i]));
  }
  if (rebound_order.has_value()) {
    outer->SetOrderBy(std::move(*rebound_order));
  }
  outer->SetWhereClause(std::move(merged));
  outer->ClearUnionAll();
  // Drop the (now stale) set-operation tree alongside the flat list: any
  // downstream reader, including relational fallbacks, must see the merged
  // single-query shape only.
  outer->SetSetOperationTree(nullptr);
  // P388: the union head flags describe the flattened-away operation too;
  // reset them so `UnionDistinct()`/`UnionByName()` readers (static schema
  // resolution, LIMIT-cap gates, plan-cache fingerprints) see the merged
  // single-query shape only.  The DISTINCT semantics move to SetDistinct.
  outer->ClearUnionDistinct();
  if (all_distinct) {
    outer->SetDistinct(true);
  }
  return true;
}

namespace select_rewrite_detail {
// LATERAL decorrelation, minimal slice: a LATERAL site
// whose subquery is a single plain base table, row-preserving, with all
// outer references confined to column-to-column equality correlations in its
// WHERE, is convertible to a decorrelated join. The correlation conjuncts
// move to the site's ON condition (rebound to the derived alias, extending
// the inner projection with the key columns when they are not outputs),
// the lateral flag clears, and the proven M5 flattener consumes the now
// uncorrelated site when its own gates pass. Per-row lateral evaluation and
// the decorrelated join produce the same row multiset: each outer row pairs
// with exactly the inner rows satisfying the local predicates plus the
// equalities (inner join), or null-pads when none match (LEFT kept as-is).
// Volatile inner expressions would observe different evaluation counts
// across the two shapes, so they block the rewrite.
// Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
//   (lateral_decorrelate_inner_and_left_sound,
//    cpp_lateral_decorrelate_star_phantom_col_bug)
namespace {
bool DecorrelateOneLateralSource(SelectStatement* outer, size_t index,
                                 TransactionContext& ctx) {
  std::vector<SelectSource> sources = outer->Sources();
  if (index >= sources.size()) {
    return false;
  }
  for (const NamedExpression& item : outer->SelectList()) {
    if (ContainsStarReference(item.expression)) {
      return false;
    }
  }
  SelectSource site = sources[index];
  if (site.query == nullptr || !site.is_lateral || site.unnest ||
      site.alias.empty() || !site.using_columns.empty() ||
      site.from_nested_join) {
    return false;
  }
  if (site.join_type != JoinType::kCross &&
      site.join_type != JoinType::kInner && site.join_type != JoinType::kLeft) {
    return false;
  }
  const std::shared_ptr<SelectStatement>& inner = site.query;
  if (inner->Sources().size() != 1 || !inner->WithQueries().empty() ||
      !inner->GroupBy().empty() || inner->Having() || inner->Distinct() ||
      !inner->DistinctOn().empty() || inner->HasLimit() ||
      inner->Offset() != 0 || inner->Qualify() || !inner->UnionAll().empty() ||
      inner->GetSetOperationTree() != nullptr ||
      relational_detail::HasWindowFunctions(*inner) ||
      inner->SelectList().empty()) {
    return false;
  }
  const SelectSource& base = inner->Sources()[0];
  if (base.query != nullptr || base.unnest || base.is_lateral ||
      base.table.empty() || !base.using_columns.empty() ||
      base.from_nested_join || base.join_condition || base.sample ||
      site.sample) {
    return false;
  }
  if (outer->IsRecursiveWith(base.table)) {
    return false;
  }
  StatusOr<std::shared_ptr<Table>> base_table = ctx.GetTable(base.table);
  if (!base_table.HasValue()) {
    return false;
  }
  const Schema& base_schema = base_table.Value()->GetSchema();
  const std::string inner_alias = base.alias.empty() ? base.table : base.alias;
  // Inner SELECT: named, immutable, subquery-free, star-free (a star would
  // hide whether a correlation key is projected).
  for (const NamedExpression& item : inner->SelectList()) {
    if (item.name.empty() || !item.expression ||
        relational_detail::ContainsAggregate(item.expression) ||
        ContainsQueryExpression(item.expression) ||
        !DerivedExpressionIsImmutable(item.expression) ||
        ContainsStarReference(item.expression)) {
      return false;
    }
  }
  // Outer scope identities: preceding sources only (later sources cannot be
  // referenced, and the site itself is the derived alias, not the base).
  std::unordered_set<std::string> outer_identities;
  for (size_t j = 0; j < index; ++j) {
    if (!sources[j].alias.empty()) {
      outer_identities.insert(sources[j].alias);
    }
    if (!sources[j].table.empty()) {
      outer_identities.insert(sources[j].table);
    }
  }
  auto is_inner = [&](const ColumnName& column) {
    if (column.schema.empty()) {
      return base_schema.Offset(ColumnName("", column.name)) >= 0;
    }
    return IdentifierEquals(column.schema, inner_alias) ||
           IdentifierEquals(column.schema, base.table);
  };
  auto is_outer = [&](const ColumnName& column) {
    if (column.schema.empty()) {
      return false;
    }
    return std::ranges::any_of(
        outer_identities, [&](const std::string& identity) {
          return IdentifierEquals(column.schema, identity);
        });
  };
  // A qualifier that names both the LATERAL body's own source and a
  // preceding outer source (FROM t1, LATERAL (... FROM t1 WHERE t1.a =
  // t1.b)) cannot be classified syntactically here; bail out instead of
  // guessing and moving a local predicate into the correlated ON clause.
  for (const Expression& conjunct : SplitConjuncts(inner->WhereClause())) {
    if (conjunct && std::ranges::any_of(conjunct->TouchedColumns(),
                                        [&](const ColumnName& column) {
                                          return is_inner(column) &&
                                                 is_outer(column);
                                        })) {
      return false;
    }
  }
  // Partition the inner WHERE into correlation equalities and the local
  // remainder. Every other outer reference anywhere in the inner statement
  // aborts the rewrite.
  struct Correlation {
    Expression outer_column;
    std::string inner_name;
  };
  std::vector<Correlation> correlations;
  std::vector<Expression> remainder;
  for (const Expression& conjunct : SplitConjuncts(inner->WhereClause())) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp ||
        conjunct->AsBinaryExpression().Op() != BinaryOperation::kEquals ||
        conjunct->AsBinaryExpression().Left()->Type() !=
            TypeTag::kColumnValue ||
        conjunct->AsBinaryExpression().Right()->Type() !=
            TypeTag::kColumnValue) {
      if (conjunct && !DerivedExpressionIsImmutable(conjunct)) {
        return false;
      }
      if (conjunct) {
        for (const ColumnName& column : conjunct->TouchedColumns()) {
          if (!is_inner(column)) {
            return false;
          }
        }
        remainder.push_back(conjunct);
      }
      continue;
    }
    const ColumnName& left =
        conjunct->AsBinaryExpression().Left()->AsColumnValue().GetColumnName();
    const ColumnName& right =
        conjunct->AsBinaryExpression().Right()->AsColumnValue().GetColumnName();
    const ColumnName* inner_col = nullptr;
    const Expression* outer_expr = nullptr;
    if (is_inner(left) && is_outer(right)) {
      inner_col = &left;
      outer_expr = &conjunct->AsBinaryExpression().Right();
    } else if (is_inner(right) && is_outer(left)) {
      inner_col = &right;
      outer_expr = &conjunct->AsBinaryExpression().Left();
    } else {
      // Both sides inner (a local predicate), or unresolvable: the latter
      // may still name the outer scope, so only provably-local stays.
      if (!is_inner(left) || !is_inner(right)) {
        return false;
      }
      remainder.push_back(conjunct);
      continue;
    }
    correlations.push_back(Correlation{.outer_column = *outer_expr,
                                       .inner_name = inner_col->name});
  }
  if (correlations.empty()) {
    return false;
  }
  auto touches_outer = [&](const Expression& expression) {
    if (!expression) {
      return false;
    }
    return std::ranges::any_of(expression->TouchedColumns(),
                               [&](const ColumnName& column) {
                                 return column.name != "*" && !is_inner(column);
                               });
  };
  for (const NamedExpression& item : inner->SelectList()) {
    if (touches_outer(item.expression)) {
      return false;
    }
  }
  for (const auto& term : inner->OrderBy()) {
    if (touches_outer(term.expression)) {
      return false;
    }
  }
  // Extend the inner projection with correlation keys that are not outputs
  // (the ON condition below addresses them through the derived alias).
  // A clashing output name with different meaning aborts the rewrite.
  std::shared_ptr<SelectStatement> new_inner =
      std::make_shared<SelectStatement>(*inner);
  bool appended_hidden_column = false;
  for (const Correlation& correlation : correlations) {
    std::string lowered = correlation.inner_name;
    for (char& c : lowered) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    bool projected = false;
    for (const NamedExpression& item : new_inner->SelectList()) {
      std::string item_lowered = item.name;
      for (char& c : item_lowered) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      }
      if (item_lowered != lowered) {
        continue;
      }
      if (!item.expression ||
          item.expression->Type() != TypeTag::kColumnValue) {
        return false;
      }
      const ColumnName& projected_col =
          item.expression->AsColumnValue().GetColumnName();
      const bool same_base =
          (projected_col.schema.empty() &&
           base_schema.Offset(ColumnName("", projected_col.name)) >= 0 &&
           IdentifierEquals(projected_col.name, correlation.inner_name)) ||
          ((IdentifierEquals(projected_col.schema, inner_alias) ||
            IdentifierEquals(projected_col.schema, base.table)) &&
           IdentifierEquals(projected_col.name, correlation.inner_name));
      if (!same_base) {
        return false;
      }
      projected = true;
      break;
    }
    if (!projected) {
      appended_hidden_column = true;
      std::vector<NamedExpression> extended = new_inner->SelectList();
      extended.emplace_back(
          correlation.inner_name,
          ColumnValueExp(ColumnName(inner_alias, correlation.inner_name)));
      new_inner->SetSelectList(std::move(extended));
    }
  }
  new_inner->SetWhereClause(remainder.empty() ? Expression{}
                                              : CombineConjuncts(remainder));
  // Publish the rewrite on the site: uncorrelated, explicitly joined, with
  // the correlations as the ON condition addressed through the derived
  // alias (the flattener rebinds them when it consumes the site).
  Expression on;
  for (const Correlation& correlation : correlations) {
    Expression term = BinaryExpressionExp(
        correlation.outer_column, BinaryOperation::kEquals,
        ColumnValueExp(ColumnName(site.alias, correlation.inner_name)));
    on = on ? BinaryExpressionExp(on, BinaryOperation::kAnd, term) : term;
  }
  if (site.join_condition) {
    on = BinaryExpressionExp(site.join_condition, BinaryOperation::kAnd, on);
  }
  const SelectStatement saved_outer = *outer;
  site.query = std::move(new_inner);
  site.is_lateral = false;
  if (site.join_type == JoinType::kCross) {
    site.join_type = JoinType::kInner;
  }
  site.join_condition = std::move(on);
  sources[index] = std::move(site);
  outer->SetSources(std::move(sources));
  // The proven M5 flattener consumes the uncorrelated site when its gates
  // pass; if hidden correlation columns had to be appended and the flattener
  // declines (e.g. outer GROUP BY / WINDOW), roll back so the synthetic column
  // never introduces unqualified name ambiguity in the outer scope.
  if (!FlattenOneDerivedSource(outer, index, ctx) && appended_hidden_column) {
    *outer = saved_outer;
    return false;
  }
  return true;
}
}  // namespace

}  // namespace select_rewrite_detail

bool DecorrelateSingleTableLaterals(SelectStatement* outer,
                                    TransactionContext& ctx) {
  if (outer == nullptr) {
    return false;
  }
  bool changed = false;
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    if (outer->Sources()[i].query != nullptr &&
        DecorrelateOneLateralSource(outer, i, ctx)) {
      changed = true;
    }
  }
  return changed;
}

namespace select_rewrite_detail {

// ---------------------------------------------------------------------------
// Sibling derived-aggregate fusion (TPC-H Q21 shape: `multi` + `only_late`
// both aggregate lineitem under GROUP BY l_orderkey).  Two or more derived
// tables over the SAME base table with the SAME GROUP BY key list compute
// one fused aggregation over a single scan instead of one scan + fold +
// join build per sibling:
//
//   FROM t, (SELECT k, a1 FROM t WHERE p1 GROUP BY k HAVING h1) d1,
//           (SELECT k, a2 FROM t WHERE p2 GROUP BY k HAVING h2) d2
//   WHERE ... d1.k = X AND d2.k = X ...
// ==> FROM t, (SELECT k AS __fk0, <p1?a1> AS __fa0_0, <p2?a2> AS __fa1_0,
//              COUNT(CASE WHEN p1 THEN 1 END) AS __fw0) __fagg
//      GROUP BY k
//      WHERE ... __fagg.__fk0 = X ... AND __fw0 > 0 AND h1-over-__fa0_* ...
//
// Correctness contract:
// - CASE wrapping is exact for every membership aggregate (COUNT/SUM/AVG/
//   MIN/MAX incl. DISTINCT): rows failing the member's WHERE contribute
//   NULL, which each of those aggregates skips, so the fused value equals
//   the member's own filtered aggregation.
// - Group membership is NOT carried by the wrapped aggregates (COUNT(x)=0
//   cannot distinguish "no row satisfied p" from "rows existed but x was
//   NULL"), so a member with a WHERE adds an explicit
//   COUNT(CASE WHEN p THEN 1 END) > 0 witness conjunct.
// - Each member's HAVING lifts to an outer conjunct with its aggregate
//   references replaced by fused output columns (aggregates appearing only
//   in HAVING are exposed as fused columns for that purpose).
//
// The rewrite is all-or-nothing per group: every derived piece is built
// before the first mutation, and any obstacle (bare-name ambiguity, star or
// subquery in the outer scope, un-mappable reference, unsupported aggregate
// shape) aborts with the statement untouched.  TINYLAMB_FUSE_SIBLING_AGG=0
// disables.
struct FuseMember {
  size_t index{0};
  std::string alias;  // derived-table alias used by outer references
  std::shared_ptr<SelectStatement> body;
  std::vector<Expression> keys;
  // Lowered outer output name -> fused column name.
  std::unordered_map<std::string, std::string> output_to_fused;
  // Aggregate AST -> fused column name (select-list and HAVING-only).
  std::vector<std::pair<Expression, std::string>> agg_to_fused;
  // Fused column name -> original aggregate expression.
  std::vector<std::pair<std::string, Expression>> aggs;
  Expression where;
  Expression having;
};

namespace {
bool FusableAggregateShape(const AggregateExpression& agg) {
  switch (agg.GetType()) {
    case AggregationType::kCount:
    case AggregationType::kSum:
    case AggregationType::kAvg:
    case AggregationType::kMin:
    case AggregationType::kMax:
      break;
    default:
      return false;
  }
  // A row-level `FILTER (WHERE p)` is a per-aggregate modifier, not the
  // member's WHERE clause. The fusion below would drop it when building the
  // CASE-wrapped aggregate, silently changing SUM(x WHERE p) into SUM(x), so
  // such aggregates must stay unfused (both in SELECT and inside HAVING).
  if (agg.Having() != AggregateHavingModifier::kNone ||
      agg.HavingCondition() != nullptr || agg.HasWhereFilter() ||
      !agg.InnerOrderBy()
           .empty() ||  // ORDER BY changes the old projection shape
      agg.InnerLimit().has_value() ||
      !agg.TrailingArgs().empty() || agg.SecondaryArg() != nullptr ||
      // A CASE-wrapped aggregate sees synthetic NULLs on the false branch,
      // which changes what IGNORE NULLS means for the fused payload.
      agg.IgnoreNulls()) {
    return false;
  }
  const Expression& child = agg.Child();
  if (!child) {
    return false;
  }
  if (child->Type() == TypeTag::kColumnValue &&
      child->AsColumnValue().GetColumnName().name == "*") {
    return agg.GetType() == AggregationType::kCount && !agg.Distinct();
  }
  return DerivedExpressionIsImmutable(child) && !ContainsQueryExpression(child);
}
}  // namespace

// A lifted HAVING may reference aggregates (replaced by fused columns); every
// other part of it must be immutable and free of subqueries.
namespace {
bool HavingLiftIsSafe(
    const Expression& expression) {  // NOLINT(misc-no-recursion)
  if (!expression) {
    return true;
  }
  if (expression->Type() == TypeTag::kAggregateExp) {
    return FusableAggregateShape(expression->AsAggregateExpression());
  }
  if (ContainsQueryExpression(expression)) {
    return false;
  }
  if (expression->Type() == TypeTag::kFunctionCallExp &&
      GetFunctionVolatility(
          expression->AsFunctionCallExpression().FuncName()) !=
          Volatility::kImmutable) {
    return false;
  }
  return std::ranges::all_of(
      ExpressionChildren(expression),
      [](const Expression& child) { return HavingLiftIsSafe(child); });
}
}  // namespace

namespace {
bool FusableSiblingBody(const SelectStatement& query) {
  if (!query.WithQueries().empty() || query.GetSetOperationTree() != nullptr ||
      !query.UnionAll().empty() || query.Distinct() || query.HasDistinctOn() ||
      query.HasLimit() || query.Offset() != 0 || query.Qualify() ||
      !query.OrderBy().empty() ||
      relational_detail::HasWindowFunctions(query) || query.GroupBy().empty() ||
      query.Sources().size() != 1) {
    return false;
  }
  const SelectSource& source = query.Sources()[0];
  // The BODY base alias may be empty (bare `FROM lineitem`): members share
  // the same (table, alias) pair via the fusion signature, so the fused body
  // reuses the representative's source verbatim.  Only the derived table's
  // own alias (checked by the caller) must be non-empty for qualified outer
  // references.
  if (source.query != nullptr || source.unnest != nullptr ||
      source.is_lateral || source.from_nested_join ||
      source.sample.has_value() || !source.using_columns.empty() ||
      source.table.empty() ||
      (source.join_type != JoinType::kCross &&
       source.join_type != JoinType::kInner)) {
    return false;
  }
  if (query.WhereClause() &&
      (!DerivedExpressionIsImmutable(query.WhereClause()) ||
       relational_detail::ContainsAggregate(query.WhereClause()))) {
    return false;
  }
  for (const Expression& key : query.GroupBy()) {
    if (!key || key->Type() == TypeTag::kAggregateExp ||
        relational_detail::ContainsAggregate(key) ||
        ContainsQueryExpression(key) || !DerivedExpressionIsImmutable(key)) {
      return false;
    }
  }
  for (const NamedExpression& item : query.SelectList()) {
    if (item.name.empty() || !item.expression) {
      return false;
    }
    const Expression& expression = item.expression;
    if (expression->Type() == TypeTag::kColumnValue &&
        expression->AsColumnValue().GetColumnName().name == "*") {
      return false;
    }
    if (ContainsQueryExpression(expression)) {
      return false;
    }
    const bool is_key = std::ranges::any_of(
        query.GroupBy(), [&expression](const Expression& key) {
          return ExprAstEquals(key, expression);
        });
    if (is_key) {
      continue;
    }
    if (expression->Type() != TypeTag::kAggregateExp ||
        !FusableAggregateShape(expression->AsAggregateExpression())) {
      return false;
    }
  }
  return query.Having() == nullptr ||
         (!ContainsQueryExpression(query.Having()) &&
          HavingLiftIsSafe(query.Having()));
}
}  // namespace

// True when `expression` contains a bare column whose lowered name is in
// `forbidden`, or a subquery (whose inner scope could reference the member
// aliases in ways column substitution cannot reach).  Star children of
// aggregates (COUNT(*)) are expected here and deliberately ignored; star
// select items are rejected separately.
namespace {
bool OuterReferenceIsUnsafe(const Expression& expression,
                            const std::unordered_set<std::string>& forbidden) {
  return AnyExpressionNode(expression, [&](const Expression& e) {
    if (e->Type() == TypeTag::kQueryExp) {
      return true;
    }
    if (e->Type() == TypeTag::kColumnValue) {
      const ColumnName& column = e->AsColumnValue().GetColumnName();
      return column.name != "*" && column.schema.empty() &&
             forbidden.contains(LoweredStarName(column.name));
    }
    return false;
  });
}
}  // namespace

namespace {
using FusedAggLookup = std::vector<std::pair<Expression, std::string>>;

const std::string* FindFusedAggName(const FusedAggLookup& agg_to_fused,
                                    const Expression& expr) {
  for (const auto& [candidate, name] : agg_to_fused) {
    if (ExprAstEquals(candidate, expr)) {
      return &name;
    }
  }
  return nullptr;
}

std::optional<Expression> RebindToFused(const Expression& expression,
                                        const FuseMember& member,
                                        const std::string& fused_alias,
                                        bool lift_bare_names,
                                        const FusedAggLookup* agg_to_fused) {
  return TryMapExpression(
      expression, [](const Expression&) { return true; },
      [&](const Expression& e, bool* stop) -> std::optional<Expression> {
        if (e->Type() == TypeTag::kAggregateExp) {
          *stop = true;
          if (agg_to_fused == nullptr) {
            return e;
          }
          const std::string* found = FindFusedAggName(*agg_to_fused, e);
          if (found == nullptr) {
            return std::nullopt;
          }
          return ColumnValueExp(ColumnName(fused_alias, *found));
        }
        if (e->Type() == TypeTag::kColumnValue) {
          const ColumnName& column = e->AsColumnValue().GetColumnName();
          if (column.name == "*") {
            return std::nullopt;
          }
          const bool qualified = !column.schema.empty() &&
                                 IdentifierEquals(column.schema, member.alias);
          const bool bare = column.schema.empty() && lift_bare_names;
          if (qualified || bare) {
            const auto found =
                member.output_to_fused.find(LoweredStarName(column.name));
            if (found == member.output_to_fused.end()) {
              return std::nullopt;
            }
            return ColumnValueExp(ColumnName(fused_alias, found->second));
          }
          if (lift_bare_names && !column.schema.empty()) {
            return std::nullopt;
          }
          return e;
        }
        return e;
      });
}
}  // namespace

namespace {
Expression ConditionalAggregate(const Expression& where,
                                const AggregateExpression& agg) {
  const Expression& child = agg.Child();
  Expression branch;
  if (child->Type() == TypeTag::kColumnValue &&
      child->AsColumnValue().GetColumnName().name == "*") {
    branch = ConstantValueExp(Value(static_cast<int64_t>(1)));
  } else {
    branch = child;
  }
  // FusableAggregateShape rejects every per-aggregate modifier that cannot
  // survive the CASE wrap, including IGNORE NULLS: the ELSE NULL rows would
  // change its meaning. Consequently the fused aggregate is always RESPECT
  // NULLS here and carries no modifier other than DISTINCT.
  return std::make_shared<AggregateExpression>(
      agg.GetType(), CaseExpressionExp({{where, branch}}, nullptr),
      agg.Distinct());
}
}  // namespace

}  // namespace select_rewrite_detail

size_t FuseSiblingDerivedAggregates(SelectStatement* outer) {
  const bool fusion_disabled = [] {
    const char* hatch =
        ::tinylamb::platform::GetEnv("TINYLAMB_FUSE_SIBLING_AGG");
    return hatch != nullptr && std::string_view(hatch) == "0";
  }();
  if (outer == nullptr || fusion_disabled || outer->Sources().size() < 2 ||
      outer->GetSetOperationTree() != nullptr || !outer->UnionAll().empty()) {
    return 0;
  }
  // Collect candidate members keyed by (table, alias, GROUP BY signature).
  std::unordered_map<std::string, std::vector<FuseMember>> candidates;
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    const SelectSource& source = outer->Sources()[i];
    if (source.query == nullptr || source.alias.empty() ||
        (source.join_type != JoinType::kCross &&
         source.join_type != JoinType::kInner) ||
        !FusableSiblingBody(*source.query)) {
      continue;
    }
    const SelectStatement& body = *source.query;
    std::string signature = body.Sources()[0].table;
    signature.reserve(body.GroupBy().size());
    signature.push_back('\x1f');
    signature += body.Sources()[0].alias;
    signature.push_back('\x1f');
    // Length-prefix keys: an unescaped 0x1f inside a quoted identifier or
    // string literal can otherwise shift the boundaries and make distinct
    // GROUP BY key sets collide (silent wrong aggregation).
    for (const Expression& key : body.GroupBy()) {
      const std::string text = key->ToString();
      signature += std::to_string(text.size());
      signature.push_back(':');
      signature += text;
    }
    FuseMember member;
    member.index = i;
    member.alias = source.alias;
    member.body = source.query;
    member.keys = body.GroupBy();
    member.where = body.WhereClause();
    member.having = body.Having();
    candidates[std::move(signature)].push_back(std::move(member));
  }
  // Deterministic pick: the qualifying group whose representative (first
  // member) sits at the lowest source index.
  std::vector<FuseMember>* group = nullptr;
  for (auto& [signature, members] : candidates) {
    if (members.size() < 2) {
      continue;
    }
    if (group == nullptr || members.front().index < group->front().index) {
      group = &members;
    }
  }
  if (group == nullptr) {
    return 0;
  }
  std::vector<FuseMember>& members = *group;
  // Distinct aliases are a precondition for unambiguous outer references.
  for (size_t a = 0; a < members.size(); ++a) {
    for (size_t b = a + 1; b < members.size(); ++b) {
      if (IdentifierEquals(members[a].alias, members[b].alias)) {
        return 0;
      }
    }
  }
  // Fusion collapses all members into one row per GROUP BY key. That is only
  // equivalent to the original cross/inner join when every member is tied to
  // the representative by an equality on its GROUP BY keys (either in an ON
  // clause or in the outer WHERE). Without that proof an unconditional CROSS
  // JOIN (kCross passes the shape gate above) would lose the cross-product
  // multiplicity, and an equality on non-key columns (`ON a.n = b.total`)
  // would compare different rows after rebinding.
  auto key_column_name = [](const Expression& key) -> std::string {
    if (key && key->Type() == TypeTag::kColumnValue) {
      return key->AsColumnValue().GetColumnName().name;
    }
    return {};
  };
  auto member_projects_key_as = [](const FuseMember& mem,
                                   std::string_view out_name,
                                   std::string_view key_col) -> bool {
    // NOLINTNEXTLINE(readability-use-anyofallof) explicit loop is clearer here
    for (const NamedExpression& item : mem.body->SelectList()) {
      if (!item.expression ||
          item.expression->Type() != TypeTag::kColumnValue) {
        continue;
      }
      const ColumnName& ic = item.expression->AsColumnValue().GetColumnName();
      const std::string_view published = item.name.empty()
                                             ? std::string_view(ic.name)
                                             : std::string_view(item.name);
      if (IdentifierEquals(published, out_name) &&
          IdentifierEquals(ic.name, key_col)) {
        return true;
      }
    }
    return false;
  };
  const FuseMember& representative = members.front();
  auto binds_keys = [&](const FuseMember& member) -> bool {
    const Expression& condition = outer->Sources()[member.index].join_condition;
    const Expression& where = outer->WhereClause();
    for (const Expression& key : member.keys) {
      const std::string kn = key_column_name(key);
      if (kn.empty()) {
        return false;  // computed key: cannot prove a column equality
      }
      const auto binds_one = [&](const Expression& expr) -> bool {
        if (!expr || expr->Type() != TypeTag::kBinaryExp ||
            expr->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
          return false;
        }
        const auto& eq = expr->AsBinaryExpression();
        if (eq.Left()->Type() != TypeTag::kColumnValue ||
            eq.Right()->Type() != TypeTag::kColumnValue) {
          return false;
        }
        const ColumnName& lhs = eq.Left()->AsColumnValue().GetColumnName();
        const ColumnName& rhs = eq.Right()->AsColumnValue().GetColumnName();
        const bool rep_lhs = IdentifierEquals(lhs.schema, representative.alias);
        const bool rep_rhs = IdentifierEquals(rhs.schema, representative.alias);
        const bool mem_lhs = IdentifierEquals(lhs.schema, member.alias);
        const bool mem_rhs = IdentifierEquals(rhs.schema, member.alias);
        return (rep_lhs && mem_rhs &&
                member_projects_key_as(representative, lhs.name, kn) &&
                member_projects_key_as(member, rhs.name, kn)) ||
               (mem_lhs && rep_rhs &&
                member_projects_key_as(member, lhs.name, kn) &&
                member_projects_key_as(representative, rhs.name, kn));
      };
      const auto scan_and = [&](const auto& self,
                                const Expression& expr) -> bool {
        if (!expr) {
          return false;
        }
        if (binds_one(expr)) {
          return true;
        }
        if (expr->Type() == TypeTag::kBinaryExp &&
            expr->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
          return self(self, expr->AsBinaryExpression().Left()) ||
                 self(self, expr->AsBinaryExpression().Right());
        }
        return false;
      };
      if (!scan_and(scan_and, condition) && !scan_and(scan_and, where)) {
        return false;
      }
    }
    return true;
  };
  for (const FuseMember& member : members) {
    if (member.index == representative.index) {
      continue;
    }
    if (!binds_keys(member)) {
      return 0;  // no key-equality proof: keep the original join semantics
    }
  }
  const std::string fused_alias =
      "__fagg" + std::to_string(representative.index);

  // Per-member maps; fused aggregate columns are "__fa<i>_<k>" in select
  // order, then HAVING-only aggregates; witness columns are "__fw<i>".
  for (size_t m = 0; m < members.size(); ++m) {
    const SelectStatement& body = *members[m].body;
    size_t agg_slot = 0;
    for (const NamedExpression& item : body.SelectList()) {
      std::string lowered = LoweredStarName(item.name);
      const bool is_key =
          std::ranges::any_of(members[m].keys, [&item](const Expression& key) {
            return ExprAstEquals(key, item.expression);
          });
      if (is_key) {
        for (size_t k = 0; k < members[m].keys.size(); ++k) {
          if (ExprAstEquals(members[m].keys[k], item.expression)) {
            members[m].output_to_fused[lowered] = "__fk" + std::to_string(k);
            break;
          }
        }
        continue;
      }
      const std::string fused_name =
          "__fa" + std::to_string(m) + "_" + std::to_string(agg_slot++);
      members[m].agg_to_fused.emplace_back(item.expression, fused_name);
      members[m].output_to_fused[lowered] = fused_name;
      members[m].aggs.emplace_back(fused_name, item.expression);
    }
    // HAVING-only aggregates (e.g. Q21's HAVING COUNT(DISTINCT l_suppkey)).
    const std::function<std::optional<bool>(const Expression&)> collect =
        [&](const Expression& expression) -> std::optional<bool> {
      if (!expression) {
        return true;
      }
      if (expression->Type() == TypeTag::kAggregateExp) {
        if (FindFusedAggName(members[m].agg_to_fused, expression) == nullptr) {
          const std::string fused_name =
              "__fa" + std::to_string(m) + "_" + std::to_string(agg_slot++);
          members[m].agg_to_fused.emplace_back(expression, fused_name);
          members[m].aggs.emplace_back(fused_name, expression);
        }
        return true;
      }
      for (const Expression& child : ExpressionChildren(expression)) {
        if (!collect(child).has_value()) {
          return std::nullopt;
        }
      }
      return true;
    };
    if (members[m].having != nullptr &&
        !collect(members[m].having).has_value()) {
      return 0;
    }
  }

  // Bare-name / star / subquery hazards anywhere in the outer scope.
  std::unordered_set<std::string> forbidden;
  for (const FuseMember& member : members) {
    for (const auto& [name, fused] : member.output_to_fused) {
      forbidden.insert(name);
    }
  }
  const auto unsafe_here = [&](const Expression& expression) {
    return OuterReferenceIsUnsafe(expression, forbidden);
  };
  if (unsafe_here(outer->WhereClause()) || unsafe_here(outer->Having()) ||
      unsafe_here(outer->Qualify())) {
    return 0;
  }
  for (const NamedExpression& item : outer->SelectList()) {
    if (item.expression != nullptr &&
        item.expression->Type() == TypeTag::kColumnValue &&
        item.expression->AsColumnValue().GetColumnName().name == "*") {
      // SELECT * / rel.* expands from the FROM schema; the fusion renames
      // the member outputs, so expansion must not observe the pre-fusion
      // shape.
      return 0;
    }
    if (unsafe_here(item.expression)) {
      return 0;
    }
  }
  for (const Expression& key : outer->GroupBy()) {
    if (unsafe_here(key)) {
      return 0;
    }
  }
  for (const Expression& term : outer->DistinctOn()) {
    if (unsafe_here(term)) {
      return 0;
    }
    // DISTINCT ON keys resolve near the projection boundary; a fused member
    // reference has no output column to bind to.  Keep those statements
    // unfused rather than guessing the evaluation scope.
    const bool references_member =
        std::ranges::any_of(members, [&term](const FuseMember& member) {
          bool found = false;
          const auto walk = [&](const auto& self,
                                const Expression& expression) {
            if (!expression || found) {
              return;
            }
            if (expression->Type() == TypeTag::kColumnValue) {
              const ColumnName& column =
                  expression->AsColumnValue().GetColumnName();
              if (!column.schema.empty() &&
                  IdentifierEquals(column.schema, member.alias)) {
                found = true;
              }
              return;
            }
            for (const Expression& child : ExpressionChildren(expression)) {
              self(self, child);
            }
          };
          walk(walk, term);
          return found;
        });
    if (references_member) {
      return 0;
    }
  }
  for (const SelectStatement::OrderByTerm& term : outer->OrderBy()) {
    if (unsafe_here(term.expression)) {
      return 0;
    }
  }
  for (const SelectSource& source : outer->Sources()) {
    if (unsafe_here(source.join_condition)) {
      return 0;
    }
  }

  // Build every derived piece before the first mutation.
  std::vector<NamedExpression> fused_list;
  fused_list.reserve(representative.keys.size());
  for (size_t k = 0; k < representative.keys.size(); ++k) {
    fused_list.emplace_back("__fk" + std::to_string(k), representative.keys[k]);
  }
  for (const FuseMember& member : members) {
    for (const auto& [fused_name, agg_expression] : member.aggs) {
      Expression fused_expression =
          member.where != nullptr
              ? ConditionalAggregate(member.where,
                                     agg_expression->AsAggregateExpression())
              : agg_expression;
      fused_list.emplace_back(fused_name, fused_expression);
    }
    if (member.where != nullptr) {
      fused_list.emplace_back(
          "__fw" + IntegerToName(member.index),
          AggregateExpressionExp(
              AggregationType::kCount,
              CaseExpressionExp(
                  {{member.where, ConstantValueExp(Value(int64_t(1)))}},
                  nullptr)));
    }
  }
  std::vector<Expression> appended;
  appended.reserve(members.size());
  Expression inner_having;
  auto append_inner_having = [&](Expression conjunct) {
    if (!conjunct) {
      return;
    }
    inner_having =
        inner_having
            ? BinaryExpressionExp(inner_having, BinaryOperation::kAnd, conjunct)
            : std::move(conjunct);
  };
  for (const FuseMember& member : members) {
    if (member.having != nullptr) {
      std::optional<Expression> lifted = RebindToFused(
          member.having, member, fused_alias, true, &member.agg_to_fused);
      if (!lifted.has_value()) {
        return 0;
      }
      appended.push_back(std::move(*lifted));
      std::optional<Expression> inner_lifted =
          RebindToFused(member.having, member, "", true, &member.agg_to_fused);
      if (inner_lifted.has_value()) {
        append_inner_having(std::move(*inner_lifted));
      }
    }
    if (member.where != nullptr) {
      const std::string fw_name = "__fw" + IntegerToName(member.index);
      appended.push_back(BinaryExpressionExp(
          ColumnValueExp(ColumnName(fused_alias, fw_name)),
          BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t(0)))));
      append_inner_having(BinaryExpressionExp(
          ColumnValueExp(ColumnName("", fw_name)),
          BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t(0)))));
    }
  }
  // Members that disappear from FROM keep their join predicates. Each
  // member's ON clause sits in the outer scope and may reference any member
  // in the group (e.g. `ON d1.a = d2.a`), so rebind through every member.
  // When the representative is the leading FROM source (index 0,
  // JoinType::kCross), `Sources()[0].join_condition` is never evaluated by
  // execution routes, so lifted join predicates must be appended to the outer
  // WHERE clause instead.
  Expression rep_condition;
  std::vector<Expression> rebound_member_joins;
  rebound_member_joins.reserve(members.size());
  for (const FuseMember& member : members) {
    const Expression& condition = outer->Sources()[member.index].join_condition;
    if (!condition) {
      continue;
    }
    std::optional<Expression> current = condition;
    for (const FuseMember& m : members) {
      current = RebindToFused(*current, m, fused_alias, false, &m.agg_to_fused);
      if (!current.has_value()) {
        return 0;
      }
    }
    rebound_member_joins.push_back(std::move(*current));
  }
  if (!rebound_member_joins.empty()) {
    if (representative.index == 0) {
      for (Expression& jc : rebound_member_joins) {
        appended.push_back(std::move(jc));
      }
    } else {
      rep_condition = rebound_member_joins.front();
      for (size_t i = 1; i < rebound_member_joins.size(); ++i) {
        rep_condition = BinaryExpressionExp(
            rep_condition, BinaryOperation::kAnd, rebound_member_joins[i]);
      }
    }
  }
  // Kept (non-member) sources may reference member aliases in their own
  // join conditions; rebind through every member (conditions naming no
  // member alias pass through unchanged).
  std::vector<Expression> kept_conditions(outer->Sources().size());
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    if (std::ranges::any_of(members, [i](const FuseMember& member) {
          return member.index == i;
        })) {
      continue;
    }
    const Expression& condition = outer->Sources()[i].join_condition;
    if (!condition) {
      continue;
    }
    std::optional<Expression> current = condition;
    for (const FuseMember& member : members) {
      current = RebindToFused(*current, member, fused_alias, false, nullptr);
      if (!current.has_value()) {
        return 0;
      }
    }
    kept_conditions[i] = std::move(*current);
  }
  // Same treatment for every remaining outer expression.
  const auto rebind_outer =
      [&](const Expression& expression) -> std::optional<Expression> {
    if (!expression) {
      return expression;
    }
    std::optional<Expression> current = expression;
    for (const FuseMember& member : members) {
      current = RebindToFused(*current, member, fused_alias, false, nullptr);
      if (!current.has_value()) {
        return std::nullopt;
      }
    }
    return current;
  };
  std::optional<Expression> rebound_where = rebind_outer(outer->WhereClause());
  if (!rebound_where.has_value()) {
    return 0;
  }
  std::vector<Expression> rebound_select;
  rebound_select.reserve(outer->SelectList().size());
  for (const NamedExpression& item : outer->SelectList()) {
    std::optional<Expression> rebound = rebind_outer(item.expression);
    if (!rebound.has_value()) {
      return 0;
    }
    rebound_select.push_back(std::move(*rebound));
  }
  std::vector<Expression> rebound_group;
  rebound_group.reserve(outer->GroupBy().size());
  for (const Expression& key : outer->GroupBy()) {
    std::optional<Expression> rebound = rebind_outer(key);
    if (!rebound.has_value()) {
      return 0;
    }
    rebound_group.push_back(std::move(*rebound));
  }
  std::optional<Expression> rebound_having = rebind_outer(outer->Having());
  if (!rebound_having.has_value()) {
    return 0;
  }
  std::optional<Expression> rebound_qualify = rebind_outer(outer->Qualify());
  if (!rebound_qualify.has_value()) {
    return 0;
  }
  std::vector<Expression> rebound_distinct_on;
  rebound_distinct_on.reserve(outer->DistinctOn().size());
  for (const Expression& term : outer->DistinctOn()) {
    std::optional<Expression> rebound = rebind_outer(term);
    if (!rebound.has_value()) {
      return 0;
    }
    rebound_distinct_on.push_back(std::move(*rebound));
  }
  std::vector<SelectStatement::OrderByTerm> rebound_order;
  rebound_order.reserve(outer->OrderBy().size());
  for (const SelectStatement::OrderByTerm& term : outer->OrderBy()) {
    SelectStatement::OrderByTerm copied = term;
    if (term.expression != nullptr) {
      // ApplyOrderBy evaluates keys against the POST-projection output
      // schema, so a fused member reference must name an output column:
      // rewrite `d1.k` to the outer select item that spells the same
      // expression (its output name). A member reference with no matching
      // select item could not be resolved after projection before the fusion
      // either; refuse instead of guessing.
      const bool references_member =
          std::ranges::any_of(members, [&term](const FuseMember& member) {
            return !IdentifierEquals(member.alias, "") && [&] {
              bool found = false;
              const auto walk = [&](const auto& self,
                                    const Expression& expression) -> void {
                if (!expression || found) {
                  return;
                }
                if (expression->Type() == TypeTag::kColumnValue) {
                  const ColumnName& column =
                      expression->AsColumnValue().GetColumnName();
                  if (!column.schema.empty() &&
                      IdentifierEquals(column.schema, member.alias)) {
                    found = true;
                  }
                  return;
                }
                for (const Expression& child : ExpressionChildren(expression)) {
                  self(self, child);
                }
              };
              walk(walk, term.expression);
              return found;
            }();
          });
      if (references_member) {
        const NamedExpression* match = nullptr;
        for (const NamedExpression& item : outer->SelectList()) {
          if (item.expression != nullptr &&
              ExprAstEquals(item.expression, term.expression)) {
            match = &item;
            break;
          }
        }
        if (match == nullptr || match->name.empty()) {
          return 0;
        }
        copied.expression = ColumnValueExp(ColumnName("", match->name));
      } else {
        std::optional<Expression> rebound = rebind_outer(term.expression);
        if (!rebound.has_value()) {
          return 0;
        }
        copied.expression = std::move(*rebound);
      }
    }
    rebound_order.push_back(std::move(copied));
  }

  // Commit: sources first (drops the non-representative member queries),
  // then the fused body, then the outer expressions.
  std::vector<SelectSource> sources;
  sources.reserve(outer->Sources().size() - members.size() + 1);
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    const SelectSource& source = outer->Sources()[i];
    if (i == representative.index) {
      sources.emplace_back("", fused_alias, source.query, source.join_type,
                           rep_condition);
      continue;
    }
    if (std::ranges::any_of(members, [i](const FuseMember& member) {
          return member.index == i;
        })) {
      continue;
    }
    SelectSource kept = source;
    kept.join_condition = kept_conditions[i];
    sources.push_back(std::move(kept));
  }

  representative.body->SetSelectList(std::move(fused_list));
  representative.body->SetWhereClause(nullptr);
  representative.body->SetHaving(std::move(inner_having));
  outer->SetSources(std::move(sources));

  Expression where = *rebound_where;
  for (Expression& conjunct : appended) {
    where = where ? BinaryExpressionExp(where, BinaryOperation::kAnd, conjunct)
                  : conjunct;
  }
  outer->SetWhereClause(where);
  std::vector<NamedExpression> select_list;
  select_list.reserve(outer->SelectList().size());
  for (size_t i = 0; i < outer->SelectList().size(); ++i) {
    select_list.emplace_back(outer->SelectList()[i].name,
                             std::move(rebound_select[i]));
  }
  outer->SetSelectList(std::move(select_list));
  outer->SetGroupBy(std::move(rebound_group));
  outer->SetHaving(*rebound_having);
  outer->SetQualify(*rebound_qualify);
  if (!rebound_distinct_on.empty()) {
    outer->SetDistinctOn(std::move(rebound_distinct_on));
  }
  outer->SetOrderBy(std::move(rebound_order));
  return 1;
}

bool FlattenDerivedSources(SelectStatement* outer, TransactionContext& ctx,
                           const LiftedCtes* lifted) {
  // A covered layer (LiftedCtes::fully_covered) leaves only vestigial map
  // entries, which no longer block flattening. Call adjacency guarantees
  // this: nothing mutates the map between lifting and this call.
  if (outer == nullptr || (!outer->WithQueries().empty() &&
                           (lifted == nullptr || !lifted->fully_covered))) {
    return false;
  }
  bool changed = false;
  // Depth-first: an inner derived table flattens before its consumer, so a
  // nested derived source is already a base table when the outer level runs.
  for (const SelectSource& source : outer->Sources()) {
    if (source.query != nullptr &&
        FlattenDerivedSources(source.query.get(), ctx, lifted)) {
      changed = true;
    }
  }
  // WITH TIES compares the ORDER BY keys again on projected rows. Expanding
  // a derived column there can introduce input columns absent from those rows.
  if (outer->WithTies()) {
    return changed;
  }
  // M5+ slice: a lone derived table over a plain inner-join core (TPC-H
  // Q9's profit subquery) flattens even under GROUP BY, whose output
  // references substitute to the inner expressions verbatim.  It fires only
  // under TINYLAMB_SCALAR_FN_CASCADES, the "grouped scalar functions through
  // the Cascades bridge" hatch: the flattening exists to expose the join
  // core to the bridge, and un-gated it measurably slows the default
  // relational route (Q9 SF1 paired runs: ~2.46s derived vs ~2.93s
  // flattened -- the derived path materializes the filtered core once and
  // the grouped finish reads the small relation).
  const char* hatch =
      ::tinylamb::platform::GetEnv("TINYLAMB_SCALAR_FN_CASCADES");
  const bool scalar_functions_cascades =
      hatch != nullptr && std::string_view(hatch) == "1";
  if (scalar_functions_cascades && outer->Sources().size() == 1 &&
      outer->Sources()[0].query != nullptr &&
      FlattenGroupedDerivedJoinCore(outer)) {
    return true;
  }
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    if (outer->Sources()[i].query != nullptr &&
        FlattenOneDerivedSource(outer, i, ctx)) {
      changed = true;
    }
  }
  return changed;
}

namespace select_rewrite_detail {

// Flattens `SELECT ... FROM (SELECT ... FROM t1 JOIN t2 ... WHERE ...) d
// [GROUP BY ...]` when the outer statement has exactly that one source: the
// inner join core is spliced into the outer FROM verbatim, the inner WHERE
// merges into the outer WHERE (inner joins only), and every outer reference
// to a derived output substitutes the inner item's expression.  Inner
// expressions keep their own qualifiers/bare names, which stay valid because
// the whole inner scope moves with them.
//
// Kept deliberately narrow: rejects outer joins, lateral/unnest/using/nested
// sources, aggregates/set-ops/limit/offset/distinct/window/CTE inside the
// derived table, volatile or subquery-bearing select items, star items, and
// any outer reference a plain substitution cannot name.
bool FlattenGroupedDerivedJoinCore(SelectStatement* outer) {
  const SelectSource& derived = outer->Sources()[0];
  const std::shared_ptr<SelectStatement>& inner = derived.query;
  if (inner == nullptr || derived.alias.empty() || derived.is_lateral ||
      derived.unnest || !derived.using_columns.empty() ||
      derived.from_nested_join || derived.sample ||
      derived.join_type != JoinType::kCross) {
    return false;
  }
  // Row-preserving inner only: no grouping, dedup, truncation or hidden
  // scopes.  A window/set-op/aggregate inside would change row counts, and a
  // CTE inside brings its own materialization lifetime.
  if (!inner->WithQueries().empty() || !inner->GroupBy().empty() ||
      inner->Having() || inner->Distinct() || !inner->DistinctOn().empty() ||
      inner->HasLimit() || inner->Offset() != 0 || inner->Qualify() ||
      !inner->UnionAll().empty() || inner->GetSetOperationTree() != nullptr ||
      relational_detail::HasWindowFunctions(*inner) ||
      inner->SelectList().empty() || inner->Sources().empty()) {
    return false;
  }
  // Plain inner-join core of base tables only.
  for (const SelectSource& source : inner->Sources()) {
    if (source.query != nullptr || source.unnest || source.is_lateral ||
        !source.using_columns.empty() || source.from_nested_join ||
        source.sample || source.table.empty()) {
      return false;
    }
    if (source.join_type != JoinType::kCross &&
        source.join_type != JoinType::kInner) {
      return false;
    }
  }
  // Each output must be a named, immutable, subquery-free expression; the
  // map stores it verbatim (the inner scope survives the splice).
  std::unordered_map<std::string, Expression> outputs;
  for (const NamedExpression& item : inner->SelectList()) {
    if (item.name.empty() || !item.expression ||
        (item.expression->Type() == TypeTag::kColumnValue &&
         item.expression->AsColumnValue().GetColumnName().name == "*")) {
      return false;
    }
    if (relational_detail::ContainsAggregate(item.expression) ||
        ContainsQueryExpression(item.expression) ||
        !DerivedExpressionIsImmutable(item.expression)) {
      return false;
    }
    std::string lowered = item.name;
    for (char& c : lowered) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    if (!outputs.try_emplace(std::move(lowered), item.expression).second) {
      return false;
    }
  }
  if (inner->WhereClause() &&
      (ContainsQueryExpression(inner->WhereClause()) ||
       !DerivedExpressionIsImmutable(inner->WhereClause()))) {
    return false;
  }
  // Substitute derived-output references across the outer statement.  The
  // outer has no other source, so any bare name that is not a derived output
  // (and not an ordinal constant) resolved nowhere before and must resolve
  // nowhere after: reject instead of letting it bind to a spliced base
  // column.
  const std::function<std::optional<Expression>(const Expression&)> substitute =
      [&](const Expression& expression) -> std::optional<Expression> {
    if (!expression) {
      return expression;
    }
    // A query expression is opaque to ExpressionChildren (only its Test()
    // leg is exposed): a `d.col` reference inside the subquery would
    // survive substitution and silently rebind to a spliced base column.
    if (expression->Type() == TypeTag::kQueryExp) {
      return std::nullopt;
    }
    if (expression->Type() == TypeTag::kAggregateExp) {
      const auto& agg = expression->AsAggregateExpression();
      if (agg.GetType() == AggregationType::kCount && !agg.Distinct() &&
          !agg.NeedsGroupContext() && !agg.HasWhereFilter() &&
          agg.InnerGroupBy().empty() && agg.InnerOrderBy().empty() &&
          agg.Child() && agg.Child()->Type() == TypeTag::kColumnValue &&
          agg.Child()->AsColumnValue().GetColumnName().schema.empty() &&
          agg.Child()->AsColumnValue().GetColumnName().name == "*") {
        return expression;
      }
    }
    if (expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& column = expression->AsColumnValue().GetColumnName();
      if (column.name == "*") {
        return std::nullopt;
      }
      if (!column.schema.empty()) {
        if (!IdentifierEquals(column.schema, derived.alias)) {
          return std::nullopt;
        }
        std::string lowered = column.name;
        for (char& c : lowered) {
          c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        }
        const auto found = outputs.find(lowered);
        if (found == outputs.end()) {
          return std::nullopt;
        }
        return found->second;
      }
      std::string lowered = column.name;
      for (char& c : lowered) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      }
      const auto found = outputs.find(lowered);
      if (found == outputs.end()) {
        return std::nullopt;
      }
      return found->second;
    }
    std::vector<Expression> children = ExpressionChildren(expression);
    std::vector<Expression> substituted;
    substituted.reserve(children.size());
    for (const Expression& child : children) {
      std::optional<Expression> mapped = substitute(child);
      if (!mapped.has_value()) {
        return std::nullopt;
      }
      substituted.push_back(std::move(*mapped));
    }
    return WithExpressionChildren(expression, std::move(substituted));
  };
  std::vector<NamedExpression> new_select;
  new_select.reserve(outer->SelectList().size());
  for (const NamedExpression& item : outer->SelectList()) {
    std::optional<Expression> mapped = substitute(item.expression);
    if (!mapped.has_value()) {
      return false;
    }
    new_select.emplace_back(item.name, std::move(*mapped));
  }
  std::optional<Expression> new_where = substitute(outer->WhereClause());
  std::optional<Expression> new_having = substitute(outer->Having());
  std::optional<Expression> new_qualify = substitute(outer->Qualify());
  if (!new_where.has_value() || !new_having.has_value() ||
      !new_qualify.has_value()) {
    return false;
  }
  std::vector<Expression> new_group;
  new_group.reserve(outer->GroupBy().size());
  for (const Expression& expression : outer->GroupBy()) {
    std::optional<Expression> mapped = substitute(expression);
    if (!mapped.has_value()) {
      return false;
    }
    new_group.push_back(std::move(*mapped));
  }
  std::vector<SelectStatement::OrderByTerm> new_order = outer->OrderBy();
  for (SelectStatement::OrderByTerm& term : new_order) {
    std::optional<Expression> mapped = substitute(term.expression);
    if (!mapped.has_value()) {
      return false;
    }
    term.expression = std::move(*mapped);
  }
  // DISTINCT ON resolves in the projection scope too: a reference to the
  // derived output must be substituted before the derived source is spliced
  // away, or it would bind to an unrelated base column (or nowhere).
  std::vector<Expression> new_distinct_on;
  new_distinct_on.reserve(outer->DistinctOn().size());
  for (const Expression& key : outer->DistinctOn()) {
    std::optional<Expression> mapped = substitute(key);
    if (!mapped.has_value()) {
      return false;
    }
    new_distinct_on.push_back(std::move(*mapped));
  }
  // Publish the inner join core as the outer FROM and merge the WHERE.
  Expression merged_where = std::move(*new_where);
  if (inner->WhereClause()) {
    merged_where =
        merged_where ? BinaryExpressionExp(merged_where, BinaryOperation::kAnd,
                                           inner->WhereClause())
                     : inner->WhereClause();
  }
  outer->SetSources(inner->Sources());
  outer->SetWhereClause(std::move(merged_where));
  outer->SetSelectList(std::move(new_select));
  outer->SetGroupBy(std::move(new_group));
  outer->SetHaving(std::move(*new_having));
  outer->SetQualify(std::move(*new_qualify));
  if (!new_distinct_on.empty()) {
    outer->SetDistinctOn(std::move(new_distinct_on));
  }
  outer->SetOrderBy(std::move(new_order));
  return true;
}

namespace {
bool FlattenOneDerivedSource(SelectStatement* outer, size_t index,
                             TransactionContext& ctx) {
  std::vector<SelectSource> sources = outer->Sources();
  if (index >= sources.size()) {
    return false;
  }
  const SelectSource& derived = sources[index];
  const auto& inner = derived.query;
  if (inner == nullptr || derived.alias.empty() || derived.is_lateral ||
      derived.unnest || !derived.using_columns.empty() ||
      derived.from_nested_join || derived.join_type == JoinType::kFull) {
    return false;
  }
  // Grouped constructs route to the grouped bridge / relational finish paths
  // whose scope contracts assume unflattened shapes (in particular, the
  // single-source grouped path cannot resolve qualified references). Window
  // evaluation likewise owns its pre-computed scope. Keep those queries on
  // the existing path in this slice.
  if (!outer->GroupBy().empty() || outer->Having() ||
      relational_detail::HasWindowFunctions(*outer) ||
      std::ranges::any_of(outer->SelectList(), [](const NamedExpression& item) {
        return relational_detail::ContainsAggregate(item.expression);
      })) {
    return false;
  }
  // Stars (including the lone-star value-table wrapper) keep the dedicated
  // expansion paths: expanding them here would diverge from the row-value
  // semantics the visitor marked.
  for (const NamedExpression& item : outer->SelectList()) {
    if (ContainsStarReference(item.expression)) {
      return false;
    }
  }
  // The immediate join decides where the inner WHERE may go: into the outer
  // WHERE everywhere except the null-supplying side of an outer join, where
  // it must ride the ON condition (see the header comment). Chains beyond
  // two relations only qualify when every join is inner.
  const bool two_sources = outer->Sources().size() == 2;
  if (!two_sources &&
      std::ranges::any_of(outer->Sources(), [](const SelectSource& source) {
        return source.join_type == JoinType::kLeft ||
               source.join_type == JoinType::kRight ||
               source.join_type == JoinType::kFull;
      })) {
    return false;
  }
  bool inner_where_to_on = false;
  if (index > 0) {
    if (derived.join_type == JoinType::kLeft) {
      if (!two_sources) {
        return false;
      }
      inner_where_to_on = true;
    } else if (derived.join_type == JoinType::kRight) {
      if (!two_sources) {
        return false;
      }
      inner_where_to_on = false;
    } else if (derived.join_type != JoinType::kCross &&
               derived.join_type != JoinType::kInner) {
      return false;
    }
  } else if (outer->Sources().size() > 1) {
    const JoinType next = outer->Sources()[1].join_type;
    if (next == JoinType::kRight) {
      if (!two_sources) {
        return false;
      }
      inner_where_to_on = true;
    } else if (next != JoinType::kCross && next != JoinType::kInner &&
               next != JoinType::kLeft) {
      return false;
    }
    if (!two_sources &&
        std::ranges::any_of(outer->Sources(), [](const SelectSource& source) {
          return source.join_type == JoinType::kLeft ||
                 source.join_type == JoinType::kRight ||
                 source.join_type == JoinType::kFull;
        })) {
      return false;
    }
  }
  // Inner shape: one plain base table, row-preserving, uncorrelated.
  if (inner->Sources().size() != 1 || !inner->WithQueries().empty() ||
      !inner->GroupBy().empty() || inner->Having() || inner->Distinct() ||
      !inner->DistinctOn().empty() || inner->HasLimit() ||
      inner->Offset() != 0 || inner->Qualify() || !inner->UnionAll().empty() ||
      inner->GetSetOperationTree() != nullptr ||
      relational_detail::HasWindowFunctions(*inner) ||
      inner->SelectList().empty()) {
    return false;
  }
  // A subquery inside the inner WHERE / select list carries its own scope.
  // Rebinding it here (RebindInnerExpression on the WHERE below) would
  // silently re-point a correlated reference at an outer table of the same
  // name. Keep such queries unflattened, matching the sister path's gate.
  if (ContainsQueryExpression(inner->WhereClause()) ||
      std::ranges::any_of(inner->SelectList(), [](const NamedExpression& item) {
        return ContainsQueryExpression(item.expression);
      })) {
    return false;
  }
  // A lateral sibling's inner query is another nested scope that can
  // reference the derived alias (`d.col`, or a bare name resolving
  // outward): SubstituteDerivedOutputs never descends into it, so the
  // reference would silently rebind to a base column after flattening.
  // (derived.is_lateral itself is rejected by the shape gate above.)
  if (std::ranges::any_of(sources, [](const SelectSource& source) {
        return source.is_lateral;
      })) {
    return false;
  }
  const SelectSource& base = inner->Sources()[0];
  // The flattened source keeps neither sampling clause in the right place:
  // an inner TABLESAMPLE would be dropped outright, and an outer one would
  // move below the inner WHERE (RESERVOIR n would cap the wrong rows).
  if (derived.sample || base.sample) {
    return false;
  }
  if (base.query != nullptr || base.unnest || base.is_lateral ||
      base.table.empty() || !base.using_columns.empty() ||
      base.from_nested_join || base.join_condition) {
    return false;
  }
  if (outer->IsRecursiveWith(base.table)) {
    return false;
  }
  StatusOr<std::shared_ptr<Table>> base_table = ctx.GetTable(base.table);
  if (!base_table.HasValue()) {
    return false;
  }
  const Schema& base_schema = base_table.Value()->GetSchema();
  const std::string inner_alias = base.alias.empty() ? base.table : base.alias;
  const std::string derived_alias = derived.alias;

  // Expand an inner `*` over the base schema; anything else unexpandable
  // keeps the relational path.
  std::vector<NamedExpression> inner_items;
  for (const NamedExpression& item : inner->SelectList()) {
    if (item.expression && item.expression->Type() == TypeTag::kColumnValue &&
        item.expression->AsColumnValue().GetColumnName().name == "*") {
      const ColumnName& star = item.expression->AsColumnValue().GetColumnName();
      if (!star.schema.empty() && !IdentifierEquals(star.schema, inner_alias) &&
          !IdentifierEquals(star.schema, base.table)) {
        return false;
      }
      if (item.star_modifiers) {
        std::unordered_set<std::string> resolved_except;
        std::unordered_set<std::string> resolved_replace;
        ExpandStarWithModifiers(item, inner_alias, base_schema, &inner_items,
                                &resolved_except, &resolved_replace);
        if (resolved_except.size() !=
                item.star_modifiers->except_columns.size() ||
            resolved_replace.size() !=
                item.star_modifiers->replace_items.size()) {
          return false;
        }
        continue;
      }
      for (size_t i = 0; i < base_schema.ColumnCount(); ++i) {
        const std::string& col = base_schema.GetColumn(i).Name().name;
        inner_items.emplace_back(col, ColumnValueExp(ColumnName(col)));
      }
      continue;
    }
    inner_items.push_back(item);
  }
  DerivedScope scope;
  scope.derived_alias = derived_alias;
  scope.inner_alias = inner_alias;
  scope.base_table = base.table;
  scope.base_schema = base_schema;
  for (size_t i = 0; i < base_schema.ColumnCount(); ++i) {
    std::string lowered = base_schema.GetColumn(i).Name().name;
    for (char& c : lowered) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    scope.hidden_columns.insert(std::move(lowered));
  }
  for (const NamedExpression& item : inner_items) {
    if (item.name.empty() || !item.expression ||
        relational_detail::ContainsAggregate(item.expression) ||
        ContainsQueryExpression(item.expression) ||
        !DerivedExpressionIsImmutable(item.expression)) {
      return false;
    }
    std::optional<Expression> rebound =
        RebindInnerExpression(item.expression, scope);
    if (!rebound.has_value()) {
      return false;
    }
    std::string lowered = item.name;
    for (char& c : lowered) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    if (!scope.outputs.try_emplace(lowered, std::move(*rebound)).second) {
      return false;
    }
    scope.hidden_columns.erase(lowered);
  }
  std::optional<Expression> rebound_where =
      RebindInnerExpression(inner->WhereClause(), scope);
  if (!rebound_where.has_value()) {
    return false;
  }
  // Base column names visible in the outer scope (other sources plus the
  // flattened base itself): a bare outer reference colliding with one never
  // substitutes a derived output.
  std::unordered_set<std::string> base_column_names;
  base_column_names.reserve(sources.size());
  for (size_t i = 0; i < sources.size(); ++i) {
    if (i == index) {
      continue;
    }
    const SelectSource& sibling = sources[i];
    if (sibling.query != nullptr) {
      for (const NamedExpression& item : sibling.query->SelectList()) {
        if (item.name.empty()) {
          continue;
        }
        std::string lowered = item.name;
        for (char& c : lowered) {
          c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        }
        base_column_names.insert(std::move(lowered));
      }
      continue;
    }
    if (sibling.table.empty()) {
      continue;
    }
    StatusOr<std::shared_ptr<Table>> sibling_table =
        ctx.GetTable(sibling.table);
    if (!sibling_table.HasValue()) {
      continue;
    }
    for (size_t c = 0; c < sibling_table.Value()->GetSchema().ColumnCount();
         ++c) {
      std::string lowered =
          sibling_table.Value()->GetSchema().GetColumn(c).Name().name;
      for (char& ch : lowered) {
        ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
      }
      base_column_names.insert(std::move(lowered));
    }
  }
  // No bare outer reference may name a base column hidden by the derived
  // table: it errored (or bound elsewhere) before flattening and must not
  // silently start resolving to the base table.
  const auto outer_bare_names = [&](const Expression& expression) {
    std::unordered_set<std::string> names;
    if (!expression) {
      return names;
    }
    std::vector<Expression> stack{expression};
    while (!stack.empty()) {
      Expression current = std::move(stack.back());
      stack.pop_back();
      if (!current) {
        continue;
      }
      if (current->Type() == TypeTag::kColumnValue) {
        const ColumnName& column = current->AsColumnValue().GetColumnName();
        if (column.schema.empty() && column.name != "*") {
          std::string lowered = column.name;
          for (char& c : lowered) {
            c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
          }
          names.insert(std::move(lowered));
        }
        continue;
      }
      for (const Expression& child : ExpressionChildren(current)) {
        if (child) {
          stack.push_back(child);
        }
      }
    }
    return names;
  };
  std::vector<Expression> outer_exprs;
  if (outer->WhereClause()) {
    outer_exprs.push_back(outer->WhereClause());
  }
  for (const NamedExpression& item : outer->SelectList()) {
    if (item.expression) {
      outer_exprs.push_back(item.expression);
    }
  }
  for (const auto& term : outer->OrderBy()) {
    if (term.expression) {
      outer_exprs.push_back(term.expression);
    }
  }
  for (const Expression& expression : outer->GroupBy()) {
    outer_exprs.push_back(expression);
  }
  for (const Expression& expression : outer->DistinctOn()) {
    if (expression) {
      outer_exprs.push_back(expression);
    }
  }
  if (outer->Having()) {
    outer_exprs.push_back(outer->Having());
  }
  for (const SelectSource& source : sources) {
    if (source.join_condition) {
      outer_exprs.push_back(source.join_condition);
    }
    // An UNNEST argument is an outer-scope expression too: e.g.
    // `UNNEST(d.items)` must be scanned for removed-alias references, or
    // flattening silently rebinds `d.items` to a base-table column.
    if (source.unnest) {
      outer_exprs.push_back(source.unnest);
    }
  }
  for (const Expression& expression : outer_exprs) {
    // A kQueryExp is opaque to ExpressionChildren (only its Test() leg is
    // exposed), so neither the scans below nor SubstituteDerivedOutputs can
    // see a `d.col` reference inside a scalar/EXISTS/IN subquery:
    // flattening would drop the `d` alias and silently rebind that
    // reference to a base column. Keep such queries unflattened, matching
    // the inner-side subquery gate above.
    if (ContainsQueryExpression(expression)) {
      return false;
    }
    for (const std::string& name : outer_bare_names(expression)) {
      if (scope.hidden_columns.contains(name)) {
        return false;
      }
    }
    // A derived output used as a qualifier (`pb.field` where `pb` is an
    // output, not a relation) addresses the row value through the derived
    // scope; substituting the alias away would orphan it. The derived alias
    // itself is fine (handled by substitution below).
    std::vector<Expression> stack;
    if (expression) {
      stack.push_back(expression);
    }
    while (!stack.empty()) {
      Expression current = std::move(stack.back());
      stack.pop_back();
      if (!current) {
        continue;
      }
      if (current->Type() == TypeTag::kColumnValue) {
        const ColumnName& column = current->AsColumnValue().GetColumnName();
        if (!column.schema.empty() &&
            !IdentifierEquals(column.schema, derived_alias)) {
          std::string lowered = column.schema;
          for (char& c : lowered) {
            c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
          }
          if (scope.outputs.contains(lowered)) {
            return false;
          }
        }
        continue;
      }
      for (const Expression& child : ExpressionChildren(current)) {
        if (child) {
          stack.push_back(child);
        }
      }
    }
  }
  if (outer->Qualify()) {
    // Same kQueryExp opacity as the outer_exprs gate above: QUALIFY is
    // scanned but never substituted, so a subquery hiding a `d.col`
    // reference would survive flattening and silently rebind.
    if (ContainsQueryExpression(outer->Qualify())) {
      return false;
    }
    for (const std::string& name : outer_bare_names(outer->Qualify())) {
      if (scope.hidden_columns.contains(name) || scope.outputs.contains(name)) {
        return false;
      }
    }
    for (const ColumnName& column : outer->Qualify()->TouchedColumns()) {
      if (!column.schema.empty() &&
          IdentifierEquals(column.schema, derived_alias)) {
        return false;
      }
    }
  }
  // Substitute derived references across the outer statement. (Stars were
  // rejected above and need no handling here.)
  std::vector<NamedExpression> new_select;
  for (const NamedExpression& item : outer->SelectList()) {
    std::optional<Expression> mapped =
        SubstituteDerivedOutputs(item.expression, scope, base_column_names);
    if (!mapped.has_value()) {
      return false;
    }
    new_select.emplace_back(item.name, std::move(*mapped));
  }
  const auto substitute_field = [&](const Expression& expression) {
    return SubstituteDerivedOutputs(expression, scope, base_column_names);
  };
  std::optional<Expression> new_where = substitute_field(outer->WhereClause());
  const auto is_outer_select_alias = [&](const std::string& name) {
    return std::ranges::any_of(
        outer->SelectList(), [&](const NamedExpression& item) {
          if (item.name.empty() || !IdentifierEquals(item.name, name)) {
            return false;
          }
          // A pass-through projection of the same column (e.g. SELECT id ...
          // ORDER BY id) is not a shadowing alias; let it substitute to the
          // qualified base column so ORDER BY still matches the projection
          // without synthesizing a redundant $order0 column.
          if (item.expression &&
              item.expression->Type() == TypeTag::kColumnValue) {
            const ColumnName& col =
                item.expression->AsColumnValue().GetColumnName();
            if (IdentifierEquals(col.name, name) &&
                (col.schema.empty() ||
                 IdentifierEquals(col.schema, derived_alias))) {
              return false;
            }
          }
          return true;
        });
  };
  std::vector<SelectStatement::OrderByTerm> new_order = outer->OrderBy();
  for (auto& term : new_order) {
    const bool bare_alias_ref =
        !term.ordinal_resolved && term.expression &&
        term.expression->Type() == TypeTag::kColumnValue &&
        term.expression->AsColumnValue().GetColumnName().schema.empty() &&
        is_outer_select_alias(
            term.expression->AsColumnValue().GetColumnName().name);
    if (bare_alias_ref) {
      continue;
    }
    if (!term.ordinal_resolved && term.expression) {
      for (const ColumnName& col : term.expression->TouchedColumns()) {
        if (col.schema.empty() && is_outer_select_alias(col.name)) {
          return false;
        }
      }
    }
    std::optional<Expression> mapped = substitute_field(term.expression);
    if (!mapped.has_value()) {
      return false;
    }
    term.expression = std::move(*mapped);
  }
  std::vector<Expression> new_group;
  for (const Expression& expression : outer->GroupBy()) {
    std::optional<Expression> mapped = substitute_field(expression);
    if (!mapped.has_value()) {
      return false;
    }
    new_group.push_back(std::move(*mapped));
  }
  std::vector<Expression> new_distinct_on;
  new_distinct_on.reserve(outer->DistinctOn().size());
  for (const Expression& expression : outer->DistinctOn()) {
    std::optional<Expression> mapped = substitute_field(expression);
    if (!mapped.has_value()) {
      return false;
    }
    new_distinct_on.push_back(std::move(*mapped));
  }
  std::optional<Expression> new_having = substitute_field(outer->Having());
  if (!new_where.has_value() || !new_having.has_value()) {
    return false;
  }
  // Merge the inner WHERE into the outer WHERE — or into the ON condition
  // when the flattened source is null-supplying for its immediate outer
  // join (a post-padding residual would drop padded rows outright).
  Expression merged_where = std::move(*new_where);
  // The join carrying the ON lives on the later source of each pair. When
  // the derived table is the right operand (index > 0) that is its own slot;
  // when it is the left operand of `d RIGHT JOIN next`, the ON sits on the
  // next source.  Every source's ON must be rebound through the derived
  // scope first: the derived alias disappears after flattening, so an
  // unrebound `d.col` would silently bind to the base table or fail.
  const size_t on_index =
      index > 0 ? index : (sources.size() > 1 ? size_t{1} : index);
  for (auto& source : sources) {
    if (source.join_condition) {
      std::optional<Expression> mapped =
          substitute_field(source.join_condition);
      if (!mapped.has_value()) {
        return false;
      }
      source.join_condition = std::move(*mapped);
    }
    if (source.unnest) {
      std::optional<Expression> mapped = substitute_field(source.unnest);
      if (!mapped.has_value()) {
        return false;
      }
      source.unnest = std::move(*mapped);
    }
  }
  if (inner_where_to_on) {
    Expression on = sources[on_index].join_condition;
    if (*rebound_where) {
      on = on ? BinaryExpressionExp(on, BinaryOperation::kAnd, *rebound_where)
              : *rebound_where;
    }
    sources[on_index].join_condition = std::move(on);
  } else if (*rebound_where) {
    merged_where =
        merged_where ? BinaryExpressionExp(merged_where, BinaryOperation::kAnd,
                                           *rebound_where)
                     : *rebound_where;
  }
  // Publish the base table under the derived alias and drop the subquery.
  sources[index].table = base.table;
  sources[index].query = nullptr;
  outer->SetSources(std::move(sources));
  outer->SetWhereClause(std::move(merged_where));
  outer->SetSelectList(std::move(new_select));
  outer->SetOrderBy(std::move(new_order));
  outer->SetGroupBy(std::move(new_group));
  if (!new_distinct_on.empty()) {
    outer->SetDistinctOn(std::move(new_distinct_on));
  }
  outer->SetHaving(std::move(*new_having));
  return true;
}
}  // namespace

}  // namespace select_rewrite_detail

bool TryNarrowCteBody(SelectStatement* body, const SelectStatement& outer,
                      const std::vector<std::string>& site_aliases) {
  if (body == nullptr || site_aliases.empty() || body->Sources().size() != 1) {
    return false;
  }
  const SelectSource& base = body->Sources().front();
  if (base.table.empty() || base.query != nullptr || base.unnest ||
      base.is_lateral || base.from_nested_join || !base.using_columns.empty() ||
      base.join_condition || base.join_type != JoinType::kCross) {
    return false;
  }
  // Row-preserving bodies only (same shape the M5 flattener consumes, plus
  // no post-window/row-count operators whose input the filter would change).
  if (!body->GroupBy().empty() || body->Having() || body->Distinct() ||
      body->HasDistinctOn() || body->HasLimit() || body->Offset() != 0 ||
      !body->UnionAll().empty() || body->GetSetOperationTree() != nullptr ||
      body->Qualify() || body->WithTies() ||
      relational_detail::HasWindowFunctions(*body) ||
      !body->WithQueries().empty()) {
    return false;
  }
  for (const NamedExpression& item : body->SelectList()) {
    if (ContainsStarReference(item.expression)) {
      return false;
    }
  }
  std::unordered_map<std::string, ColumnName> output_to_base;
  for (const NamedExpression& item : body->SelectList()) {
    if (item.name.empty() || !item.expression ||
        item.expression->Type() != TypeTag::kColumnValue) {
      continue;
    }
    output_to_base.emplace(LoweredStarName(item.name),
                           item.expression->AsColumnValue().GetColumnName());
  }
  if (output_to_base.empty()) {
    return false;
  }
  struct SiteBounds {
    bool dead{false};
    struct ColumnBounds {
      bool usable{true};
      bool has_lower{false};
      bool has_upper{false};
      bool has_eq{false};
      Value lower_value;
      Value upper_value;
      Value eq_value;
      bool lower_inclusive{true};
      bool upper_inclusive{true};
    };
    std::unordered_map<std::string, ColumnBounds> columns;
  };
  std::unordered_map<std::string, size_t> site_index;
  for (size_t i = 0; i < site_aliases.size(); ++i) {
    site_index.emplace(LoweredStarName(site_aliases[i]), i);
  }
  std::vector<SiteBounds> sites(site_aliases.size());
  for (const Expression& conjunct : SplitConjuncts(outer.WhereClause())) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& binary = conjunct->AsBinaryExpression();
    BinaryOperation normalized_op = binary.Op();
    const Expression* column_side = nullptr;
    const Expression* const_side = nullptr;
    if (binary.Left()->Type() == TypeTag::kColumnValue &&
        binary.Right()->Type() == TypeTag::kConstantValue) {
      column_side = &binary.Left();
      const_side = &binary.Right();
    } else if (binary.Left()->Type() == TypeTag::kConstantValue &&
               binary.Right()->Type() == TypeTag::kColumnValue) {
      column_side = &binary.Right();
      const_side = &binary.Left();
      switch (binary.Op()) {
        case BinaryOperation::kEquals:
          normalized_op = BinaryOperation::kEquals;
          break;
        case BinaryOperation::kLessThan:
          normalized_op = BinaryOperation::kGreaterThan;
          break;
        case BinaryOperation::kLessThanEquals:
          normalized_op = BinaryOperation::kGreaterThanEquals;
          break;
        case BinaryOperation::kGreaterThan:
          normalized_op = BinaryOperation::kLessThan;
          break;
        case BinaryOperation::kGreaterThanEquals:
          normalized_op = BinaryOperation::kLessThanEquals;
          break;
        default:
          continue;
      }
    } else {
      continue;
    }
    if (normalized_op != BinaryOperation::kEquals &&
        normalized_op != BinaryOperation::kLessThan &&
        normalized_op != BinaryOperation::kLessThanEquals &&
        normalized_op != BinaryOperation::kGreaterThan &&
        normalized_op != BinaryOperation::kGreaterThanEquals) {
      continue;
    }
    const Value& constant = (*const_side)->AsConstantValue().GetValue();
    if (constant.IsNull()) {
      continue;
    }
    const ColumnName& outer_col =
        (*column_side)->AsColumnValue().GetColumnName();
    const auto site_it = site_index.find(LoweredStarName(outer_col.schema));
    if (site_it == site_index.end()) {
      continue;
    }
    SiteBounds& site = sites[site_it->second];
    if (site.dead) {
      continue;
    }
    const std::string key = LoweredStarName(outer_col.name);
    if (!output_to_base.contains(key)) {
      continue;
    }
    SiteBounds::ColumnBounds& bounds = site.columns[key];
    if (!bounds.usable) {
      continue;
    }
    if (normalized_op == BinaryOperation::kEquals) {
      if (bounds.has_eq) {
        if (bounds.eq_value.type != constant.type) {
          // Mixed-type equalities may still agree under numeric coercion;
          // the column simply becomes unrepresentable for this site (the
          // column is then skipped globally, never mis-narrowed).
          bounds.usable = false;
          bounds.has_lower = bounds.has_upper = bounds.has_eq = false;
          continue;
        }
        if (!(bounds.eq_value == constant)) {
          // Contradictory equalities: this site needs nothing.
          site.dead = true;
          site.columns.clear();
          continue;
        }
      } else {
        bounds.has_eq = true;
        bounds.eq_value = constant;
      }
      continue;
    }
    // Range bound: mixed-type comparisons on one column are skipped.
    bool* has = nullptr;
    Value* stored = nullptr;
    bool* inclusive = nullptr;
    const bool is_lower = normalized_op == BinaryOperation::kGreaterThan ||
                          normalized_op == BinaryOperation::kGreaterThanEquals;
    if (is_lower) {
      has = &bounds.has_lower;
      stored = &bounds.lower_value;
      inclusive = &bounds.lower_inclusive;
    } else {
      has = &bounds.has_upper;
      stored = &bounds.upper_value;
      inclusive = &bounds.upper_inclusive;
    }
    if (*has && stored->type != constant.type) {
      bounds.usable = false;
      bounds.has_lower = bounds.has_upper = bounds.has_eq = false;
      continue;
    }
    const bool edge_inclusive =
        normalized_op == BinaryOperation::kGreaterThanEquals ||
        normalized_op == BinaryOperation::kLessThanEquals;
    if (!*has) {
      *has = true;
      *stored = constant;
      *inclusive = edge_inclusive;
    } else if (is_lower) {
      if (constant.type == stored->type && *stored < constant) {
        *stored = constant;
        *inclusive = edge_inclusive;
      } else if (!(constant.type == stored->type) || constant == *stored) {
        *inclusive = *inclusive && edge_inclusive;
      }
    } else {
      if (constant.type == stored->type && constant < *stored) {
        *stored = constant;
        *inclusive = edge_inclusive;
      } else if (!(constant.type == stored->type) || constant == *stored) {
        *inclusive = *inclusive && edge_inclusive;
      }
    }
  }
  // Combine across live sites: the minimum lower bound, the maximum upper
  // bound, and a unanimous equality. The inclusive edge is always sound for
  // the weakening (a strict site bound implies its inclusive form).
  std::vector<Expression> injected;
  for (const auto& [output, base_column] : output_to_base) {
    bool all_lower = true;
    bool all_upper = true;
    bool all_eq = true;
    bool all_usable = true;
    bool any_live = false;
    Value lower_value;
    Value upper_value;
    Value eq_value;
    bool lower_set = false;
    bool upper_set = false;
    bool eq_set = false;
    for (const SiteBounds& site : sites) {
      if (site.dead) {
        continue;
      }
      any_live = true;
      const auto found = site.columns.find(output);
      if (found == site.columns.end() || !found->second.usable) {
        all_lower = all_upper = all_eq = false;
        if (found != site.columns.end()) {
          all_usable = false;
        }
        continue;
      }
      const SiteBounds::ColumnBounds& bounds = found->second;
      if (bounds.has_lower) {
        if (!lower_set) {
          lower_value = bounds.lower_value;
          lower_set = true;
        } else if (lower_value.type != bounds.lower_value.type) {
          all_lower = false;
        } else if (bounds.lower_value < lower_value) {
          lower_value = bounds.lower_value;
        }
      } else {
        all_lower = false;
      }
      if (bounds.has_upper) {
        if (!upper_set) {
          upper_value = bounds.upper_value;
          upper_set = true;
        } else if (upper_value.type != bounds.upper_value.type) {
          all_upper = false;
        } else if (upper_value < bounds.upper_value) {
          // The weakest (largest) upper bound is the only sound shared
          // bound: each site's row only needs to satisfy its OWN filter,
          // so a row the widest site admits must survive the injected
          // predicate even when a narrower site would reject it.
          upper_value = bounds.upper_value;
        }
      } else {
        all_upper = false;
      }
      if (bounds.has_eq) {
        if (!eq_set) {
          eq_value = bounds.eq_value;
          eq_set = true;
        } else if (eq_value.type != bounds.eq_value.type ||
                   !(eq_value == bounds.eq_value)) {
          all_eq = false;
        }
      } else {
        all_eq = false;
      }
    }
    if (!any_live || !all_usable) {
      continue;
    }
    if (all_eq && eq_set) {
      injected.push_back(BinaryExpressionExp(ColumnValueExp(base_column),
                                             BinaryOperation::kEquals,
                                             ConstantValueExp(eq_value)));
      continue;
    }
    if (all_lower && lower_set) {
      injected.push_back(BinaryExpressionExp(
          ColumnValueExp(base_column), BinaryOperation::kGreaterThanEquals,
          ConstantValueExp(lower_value)));
    }
    if (all_upper && upper_set) {
      injected.push_back(BinaryExpressionExp(ColumnValueExp(base_column),
                                             BinaryOperation::kLessThanEquals,
                                             ConstantValueExp(upper_value)));
    }
  }
  if (injected.empty()) {
    return false;
  }
  std::vector<Expression> body_conjuncts = SplitConjuncts(body->WhereClause());
  body_conjuncts.insert(body_conjuncts.end(), injected.begin(), injected.end());
  body->SetWhereClause(CombineConjuncts(body_conjuncts));
  return true;
}

namespace select_rewrite_detail {

struct GroupingRelation {
  std::string name;
  const Schema* schema{nullptr};
};

bool ResolveGroupingColumn(const std::vector<GroupingRelation>& relations,
                           const ColumnName& column,
                           GroupingRelation* relation) {
  if (column.name.empty() || column.name == "*") {
    return false;
  }
  if (!column.schema.empty()) {
    return std::ranges::any_of(
        relations, [&](const GroupingRelation& candidate) {
          if (!IdentifierEquals(candidate.name, column.schema) ||
              candidate.schema->Offset(ColumnName("", column.name)) < 0) {
            return false;
          }
          if (relation != nullptr) {
            *relation = candidate;
          }
          return true;
        });
  }
  GroupingRelation* found = nullptr;
  for (const GroupingRelation& candidate : relations) {
    if (candidate.schema->Offset(ColumnName("", column.name)) < 0) {
      continue;
    }
    if (found != nullptr) {
      return false;
    }
    found = const_cast<GroupingRelation*>(&candidate);
  }
  if (found == nullptr) {
    return false;
  }
  if (relation != nullptr) {
    *relation = *found;
  }
  return true;
}

bool ColumnIsPrimaryKey(const GroupingRelation& relation,
                        std::string_view name) {
  const int offset = relation.schema->Offset(ColumnName("", name));
  return offset >= 0 && relation.schema->GetColumn(static_cast<size_t>(offset))
                                .GetConstraint()
                                .ctype == Constraint::kPrimaryKey;
}

}  // namespace select_rewrite_detail

namespace select_rewrite_detail {
namespace {
Expression SubstituteSelectAliases(
    const Expression& expression,
    const std::unordered_map<std::string, Expression>& aliases,
    bool stop_at_complex) {
  return MapExpression(
      expression,
      [&](const Expression& e) {
        return !stop_at_complex || (e->Type() != TypeTag::kAggregateExp &&
                                    e->Type() != TypeTag::kWindowFunctionExp &&
                                    e->Type() != TypeTag::kQueryExp);
      },
      [&](const Expression& e) -> Expression {
        if (e->Type() == TypeTag::kColumnValue) {
          const ColumnName& column = e->AsColumnValue().GetColumnName();
          if (column.schema.empty()) {
            const auto found = aliases.find(column.name);
            if (found != aliases.end()) {
              return found->second;
            }
          }
        }
        return e;
      });
}

std::unordered_map<std::string, Expression> CollectSelectAliases(
    const SelectStatement& select) {
  std::unordered_map<std::string, Expression> aliases;
  for (const NamedExpression& item : select.SelectList()) {
    if (!item.name.empty() && item.expression) {
      aliases.emplace(item.name, item.expression);
    }
  }
  return aliases;
}
bool CollectPlainBaseGroupingRelations(
    const SelectStatement& select, TransactionContext& ctx,
    bool inner_or_cross_only, bool reject_duplicate_names,
    bool reject_sampled_or_outer_right_full,
    std::vector<std::shared_ptr<Table>>* table_holders,
    std::vector<GroupingRelation>* relations) {
  table_holders->reserve(select.Sources().size());
  relations->reserve(select.Sources().size());
  std::unordered_set<std::string> seen_names;
  for (size_t i = 0; i < select.Sources().size(); ++i) {
    const SelectSource& source = select.Sources()[i];
    if (source.table.empty() || source.query != nullptr || source.unnest ||
        source.is_lateral || source.from_nested_join ||
        !source.using_columns.empty() ||
        (inner_or_cross_only && source.join_type != JoinType::kCross &&
         source.join_type != JoinType::kInner) ||
        (reject_sampled_or_outer_right_full &&
         (source.sample.has_value() ||
          (i > 0 && (source.join_type == JoinType::kRight ||
                     source.join_type == JoinType::kFull))))) {
      return false;
    }
    StatusOr<std::shared_ptr<Table>> table = ctx.GetTable(source.table);
    if (!table.HasValue()) {
      return false;
    }
    std::string rel_name = source.alias.empty() ? source.table : source.alias;
    if (reject_duplicate_names &&
        !seen_names.insert(LoweredStarName(rel_name)).second) {
      return false;
    }
    table_holders->push_back(table.MoveValue());
    relations->push_back({.name = std::move(rel_name),
                          .schema = &table_holders->back()->GetSchema()});
  }
  return true;
}
}  // namespace
}  // namespace select_rewrite_detail

namespace {
bool ReduceGroupByFunctionalDependenciesOne(SelectStatement* select,
                                            TransactionContext& ctx) {
  if (select == nullptr || select->GroupBy().size() < 2 ||
      select->IsGroupAll() || select->HasDistinctOn() || select->WithTies()) {
    return false;
  }
  std::vector<std::shared_ptr<Table>> table_holders;
  std::vector<GroupingRelation> relations;
  if (!CollectPlainBaseGroupingRelations(
          *select, ctx, /*inner_or_cross_only=*/true,
          /*reject_duplicate_names=*/false,
          /*reject_sampled_or_outer_right_full=*/false, &table_holders,
          &relations) ||
      relations.empty()) {
    return false;
  }

  std::vector<GroupingRelation> key_relations;
  std::vector<const ColumnName*> key_columns;
  key_relations.reserve(select->GroupBy().size());
  key_columns.reserve(select->GroupBy().size());
  for (const Expression& key : select->GroupBy()) {
    if (!key || key->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName* column = &key->AsColumnValue().GetColumnName();
    GroupingRelation relation;
    if (!ResolveGroupingColumn(relations, *column, &relation)) {
      return false;
    }
    key_relations.push_back(std::move(relation));
    key_columns.push_back(column);
  }

  std::unordered_set<std::string> certified;
  for (size_t i = 0; i < key_relations.size(); ++i) {
    if (ColumnIsPrimaryKey(key_relations[i], key_columns[i]->name)) {
      certified.insert(key_relations[i].name);
    }
  }
  if (certified.empty()) {
    return false;
  }

  std::vector<Expression> reduced;
  reduced.reserve(select->GroupBy().size());
  std::vector<std::pair<std::string, std::string>> retained_keys;
  retained_keys.reserve(select->GroupBy().size());
  for (size_t i = 0; i < key_relations.size(); ++i) {
    const bool drop =
        certified.contains(key_relations[i].name) &&
        !ColumnIsPrimaryKey(key_relations[i], key_columns[i]->name);
    if (drop) {
      continue;
    }
    retained_keys.emplace_back(key_relations[i].name, key_columns[i]->name);
    reduced.push_back(select->GroupBy()[i]);
  }
  if (reduced.size() == select->GroupBy().size() || reduced.empty()) {
    return false;
  }

  const auto aliases = CollectSelectAliases(*select);
  const auto substitute_aliases = [&](const Expression& expression) {
    return SubstituteSelectAliases(expression, aliases,
                                   /*stop_at_complex=*/false);
  };
  const std::function<bool(const Expression&)> columns_are_functional =
      [&](const Expression& expression) -> bool {
    if (!expression) {
      return true;
    }
    if (expression->Type() == TypeTag::kAggregateExp) {
      return true;
    }
    if (expression->Type() == TypeTag::kWindowFunctionExp ||
        expression->Type() == TypeTag::kQueryExp) {
      return false;
    }
    if (expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& column = expression->AsColumnValue().GetColumnName();
      GroupingRelation relation;
      if (!ResolveGroupingColumn(relations, column, &relation)) {
        return false;
      }
      if (certified.contains(relation.name)) {
        return true;
      }
      return std::ranges::any_of(retained_keys, [&](const auto& retained) {
        return retained.first == relation.name &&
               IdentifierEquals(retained.second, column.name);
      });
    }
    return std::ranges::all_of(
        ExpressionChildren(expression),
        [&](const Expression& child) { return columns_are_functional(child); });
  };
  for (const NamedExpression& item : select->SelectList()) {
    if (!columns_are_functional(item.expression)) {
      return false;
    }
  }
  if (!columns_are_functional(substitute_aliases(select->Having()))) {
    return false;
  }
  if (select->Qualify() &&
      !columns_are_functional(substitute_aliases(select->Qualify()))) {
    return false;
  }
  for (const auto& order : select->OrderBy()) {
    if (!columns_are_functional(substitute_aliases(order.expression))) {
      return false;
    }
  }

  select->SetGroupBy(std::move(reduced));
  return true;
}

bool ReduceGroupByFdImpl(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, TransactionContext& ctx,
    std::unordered_set<SelectStatement*>* visited) {
  if (stmt == nullptr) {
    return false;
  }
  bool changed = false;
  const bool is_set_op =
      !stmt->UnionAll().empty() || stmt->GetSetOperationTree() != nullptr;
  if (is_set_op) {
    for (const auto& [name, body] : stmt->WithQueries()) {
      if (!stmt->IsRecursiveWith(name) && body != nullptr) {
        changed |= ReduceGroupByFdImpl(body.get(), ctx, visited);
      }
    }
  }
  changed |= VisitSetOpLeavesAndSync(stmt, visited, [&](SelectStatement* leaf) {
    bool leaf_changed = false;
    for (const auto& [name, body] : leaf->WithQueries()) {
      if (!leaf->IsRecursiveWith(name) && body != nullptr) {
        leaf_changed |= ReduceGroupByFdImpl(body.get(), ctx, visited);
      }
    }
    for (const SelectSource& src : leaf->Sources()) {
      if (src.query != nullptr && !src.is_lateral) {
        leaf_changed |= ReduceGroupByFdImpl(src.query.get(), ctx, visited);
      }
    }
    leaf_changed |= ReduceGroupByFunctionalDependenciesOne(leaf, ctx);
    return leaf_changed;
  });
  return changed;
}
}  // namespace

bool ReduceGroupByFunctionalDependencies(SelectStatement* select,
                                         TransactionContext& ctx) {
  std::unordered_set<SelectStatement*> visited;
  return ReduceGroupByFdImpl(select, ctx, &visited);
}

namespace select_rewrite_detail {

namespace {
constexpr bool IsIdempotentDistinctAggType(AggregationType type) noexcept {
  switch (type) {
    case AggregationType::kMin:
    case AggregationType::kMax:
    case AggregationType::kLogicalAnd:
    case AggregationType::kLogicalOr:
    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
      return true;
    default:
      return false;
  }
}
}  // namespace

namespace {
std::shared_ptr<AggregateExpression> CloneAggregateWithDistinct(
    const AggregateExpression& source, bool distinct) {
  auto copy = std::make_shared<AggregateExpression>(source.GetType(),
                                                    source.Child(), distinct);
  copy->SetNullHandling(source.GetNullHandling());
  if (source.Having() != AggregateHavingModifier::kNone) {
    copy->SetHaving(source.Having(), source.HavingCondition());
  }
  copy->SetInnerOrderBy(source.InnerOrderBy());
  copy->SetInnerLimit(source.InnerLimit());
  copy->SetSecondaryArg(source.SecondaryArg());
  copy->SetTrailingArgs(source.TrailingArgs());
  if (source.HasWhereFilter()) {
    copy->SetWhereFilter(source.WhereFilter());
  }
  copy->SetArrayElementSqlType(source.ArrayElementSqlType());
  copy->SetInnerGroupBy(source.InnerGroupBy());
  return copy;
}
}  // namespace

namespace {
Expression StripIdempotentDistinctExpr(const Expression& expr, bool* changed) {
  return MapExpression(
      expr,
      [](const Expression& e) {
        return e->Type() != TypeTag::kAggregateExp &&
               e->Type() != TypeTag::kWindowFunctionExp &&
               e->Type() != TypeTag::kQueryExp;
      },
      [&](const Expression& e) -> Expression {
        if (e->Type() == TypeTag::kAggregateExp) {
          const auto& agg = e->AsAggregateExpression();
          if (agg.Distinct() && !agg.NeedsGroupContext() &&
              IsIdempotentDistinctAggType(agg.GetType())) {
            *changed = true;
            return CloneAggregateWithDistinct(agg, /*distinct=*/false);
          }
        }
        return e;
      });
}
}  // namespace

}  // namespace select_rewrite_detail

// Lean proof: lean/TinylambOpt/AvgMinMaxHavingDistinct.lean
//   (min_max_distinct_elim_sound)
bool StripIdempotentDistinctAggregates(SelectStatement* select) {
  if (select == nullptr) {
    return false;
  }
  bool any_changed = false;
  for (const auto& [name, body] : select->WithQueries()) {
    (void)name;
    if (body != nullptr && StripIdempotentDistinctAggregates(body.get())) {
      any_changed = true;
    }
  }
  for (SelectSource& src :
       const_cast<std::vector<SelectSource>&>(select->Sources())) {
    if (src.query != nullptr &&
        StripIdempotentDistinctAggregates(src.query.get())) {
      any_changed = true;
    }
  }
  for (const auto& branch : select->UnionAll()) {
    if (branch != nullptr && StripIdempotentDistinctAggregates(branch.get())) {
      any_changed = true;
    }
  }
  if (const auto& tree = select->GetSetOperationTree(); tree != nullptr) {
    if (tree->first != nullptr &&
        StripIdempotentDistinctAggregates(tree->first.get())) {
      any_changed = true;
    }
    for (const auto& branch : tree->branches) {
      if (branch != nullptr &&
          StripIdempotentDistinctAggregates(branch.get())) {
        any_changed = true;
      }
    }
  }

  bool select_changed = false;
  std::vector<NamedExpression> items = select->SelectList();
  for (NamedExpression& item : items) {
    item.expression =
        StripIdempotentDistinctExpr(item.expression, &select_changed);
  }
  if (select_changed) {
    select->SetSelectList(std::move(items));
    any_changed = true;
  }
  if (select->Having()) {
    bool having_changed = false;
    Expression h =
        StripIdempotentDistinctExpr(select->Having(), &having_changed);
    if (having_changed) {
      select->SetHaving(std::move(h));
      any_changed = true;
    }
  }
  if (!select->OrderBy().empty()) {
    bool order_changed = false;
    std::vector<SelectStatement::OrderByTerm> terms = select->OrderBy();
    for (auto& term : terms) {
      term.expression =
          StripIdempotentDistinctExpr(term.expression, &order_changed);
    }
    if (order_changed) {
      select->SetOrderBy(std::move(terms));
      any_changed = true;
    }
  }
  return any_changed;
}

// Lean proof: lean/TinylambOpt/AvgMinMaxHavingDistinct.lean
//   (having_max_gt_pushdown_to_where_sound,
//    having_min_lt_pushdown_to_where_sound,
//    having_min_gt_pushed_to_where_bug, having_max_gt_breaks_sibling_avg_bug)
bool PushHavingExtremumBounds(SelectStatement* select,
                              TransactionContext& ctx) {
  if (select == nullptr || !select->Having() || !select->UnionAll().empty() ||
      select->GetSetOperationTree() != nullptr || select->Qualify() ||
      select->HasDistinctOn() || ContainsQueryExpression(select->Having())) {
    return false;
  }
  std::vector<std::shared_ptr<Table>> table_holders;
  std::vector<GroupingRelation> relations;
  if (!CollectPlainBaseGroupingRelations(
          *select, ctx, /*inner_or_cross_only=*/false,
          /*reject_duplicate_names=*/true,
          /*reject_sampled_or_outer_right_full=*/false, &table_holders,
          &relations) ||
      relations.empty()) {
    return false;
  }

  const auto aliases = CollectSelectAliases(*select);
  const auto substitute_aliases = [&](const Expression& expr) {
    return SubstituteSelectAliases(expr, aliases, /*stop_at_complex=*/true);
  };

  bool ok = true;
  std::vector<const AggregateExpression*> aggs;
  const std::function<void(const Expression&)> collect_aggs =
      [&](const Expression& expr) {
        if (!expr || !ok) {
          return;
        }
        if (expr->Type() == TypeTag::kWindowFunctionExp ||
            expr->Type() == TypeTag::kQueryExp) {
          ok = false;
          return;
        }
        if (expr->Type() == TypeTag::kAggregateExp) {
          aggs.push_back(&expr->AsAggregateExpression());
          return;
        }
        for (const Expression& child : ExpressionChildren(expr)) {
          collect_aggs(child);
        }
      };

  for (const NamedExpression& item : select->SelectList()) {
    collect_aggs(item.expression);
  }
  const Expression resolved_having = substitute_aliases(select->Having());
  collect_aggs(resolved_having);
  for (const auto& term : select->OrderBy()) {
    collect_aggs(substitute_aliases(term.expression));
  }
  if (!ok || aggs.empty()) {
    return false;
  }

  // Reject queries that read ungrouped representative-row columns outside
  // aggregates, since dropping non-extremum rows could alter which arbitrary
  // row represents the group.
  std::unordered_set<ColumnName> grouped_cols;
  grouped_cols.reserve(select->GroupBy().size());
  if (!select->IsGroupAll()) {
    for (const Expression& gk : select->GroupBy()) {
      const Expression resolved_gk = substitute_aliases(gk);
      if (!resolved_gk || resolved_gk->Type() != TypeTag::kColumnValue) {
        return false;
      }
      const ColumnName& raw = resolved_gk->AsColumnValue().GetColumnName();
      GroupingRelation rel;
      if (!ResolveGroupingColumn(relations, raw, &rel) ||
          rel.schema == nullptr) {
        return false;
      }
      const int off = rel.schema->Offset(ColumnName("", raw.name));
      if (off < 0) {
        return false;
      }
      grouped_cols.emplace(
          rel.name,
          rel.schema->GetColumn(static_cast<size_t>(off)).Name().name);
    }
  }
  const std::function<bool(const Expression&)> bare_cols_grouped =
      [&](const Expression& expr) -> bool {
    if (!expr || expr->Type() == TypeTag::kAggregateExp) {
      return true;
    }
    if (expr->Type() == TypeTag::kColumnValue) {
      const ColumnName& raw = expr->AsColumnValue().GetColumnName();
      GroupingRelation rel;
      if (!ResolveGroupingColumn(relations, raw, &rel) ||
          rel.schema == nullptr) {
        return false;
      }
      const int off = rel.schema->Offset(ColumnName("", raw.name));
      if (off < 0) {
        return false;
      }
      return grouped_cols.contains(ColumnName(
          rel.name,
          rel.schema->GetColumn(static_cast<size_t>(off)).Name().name));
    }
    return std::ranges::all_of(ExpressionChildren(expr), bare_cols_grouped);
  };
  for (const NamedExpression& item : select->SelectList()) {
    if (!bare_cols_grouped(item.expression)) {
      return false;
    }
  }
  if (!bare_cols_grouped(resolved_having)) {
    return false;
  }
  for (const auto& term : select->OrderBy()) {
    if (!bare_cols_grouped(substitute_aliases(term.expression))) {
      return false;
    }
  }

  const AggregationType ext_type = aggs.front()->GetType();
  if (ext_type != AggregationType::kMax && ext_type != AggregationType::kMin) {
    return false;
  }
  auto resolve_agg_col = [&](const AggregateExpression& agg,
                             ColumnName* canonical_out,
                             ValueType* type_out) -> bool {
    if (agg.GetType() != ext_type || agg.NeedsGroupContext() ||
        agg.HasWhereFilter() || !agg.InnerGroupBy().empty() || !agg.Child() ||
        agg.Child()->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName& raw_col = agg.Child()->AsColumnValue().GetColumnName();
    GroupingRelation rel;
    if (!ResolveGroupingColumn(relations, raw_col, &rel) ||
        rel.schema == nullptr) {
      return false;
    }
    const int off = rel.schema->Offset(ColumnName("", raw_col.name));
    if (off < 0) {
      return false;
    }
    const Column& col_def = rel.schema->GetColumn(static_cast<size_t>(off));
    if (canonical_out != nullptr) {
      *canonical_out = ColumnName(rel.name, col_def.Name().name);
    }
    if (type_out != nullptr) {
      *type_out = col_def.Type();
    }
    return true;
  };

  ColumnName target_col;
  ValueType target_domain = ValueType::kNull;
  if (!resolve_agg_col(*aggs.front(), &target_col, &target_domain)) {
    return false;
  }
  // Strictly non-DOUBLE reflexive domain: GoogleSQL DOUBLE MIN/MAX propagates
  // NaN across the entire group, making WHERE pre-filtering unsound on DOUBLE.
  if (target_domain != ValueType::kInt64 && target_domain != ValueType::kDate &&
      target_domain != ValueType::kVarChar) {
    return false;
  }
  for (size_t i = 1; i < aggs.size(); ++i) {
    ColumnName cand_col;
    if (!resolve_agg_col(*aggs[i], &cand_col, nullptr) ||
        cand_col != target_col) {
      return false;
    }
  }

  // If target_col belongs to the preserved side of a LEFT JOIN, pushing into
  // WHERE preserves the group's extremum. kRight/kFull joins are refused
  // outright: a padded-side target column can change the group's extremum when
  // unmatched rows are filtered, so the rewrite is not applied to those join
  // types.
  for (size_t i = 1; i < select->Sources().size(); ++i) {
    const JoinType jt = select->Sources()[i].join_type;
    if (jt == JoinType::kRight || jt == JoinType::kFull) {
      return false;
    }
  }

  std::vector<Expression> existing_where =
      SplitConjuncts(select->WhereClause());

  std::vector<Expression> new_bounds;
  for (const Expression& conj : SplitConjuncts(resolved_having)) {
    if (!conj || conj->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& bin = conj->AsBinaryExpression();
    BinaryOperation op = bin.Op();
    Expression lhs = bin.Left();
    Expression rhs = bin.Right();
    if (lhs && rhs && lhs->Type() == TypeTag::kConstantValue &&
        rhs->Type() == TypeTag::kAggregateExp) {
      switch (op) {
        case BinaryOperation::kLessThan:
          op = BinaryOperation::kGreaterThan;
          std::swap(lhs, rhs);
          break;
        case BinaryOperation::kLessThanEquals:
          op = BinaryOperation::kGreaterThanEquals;
          std::swap(lhs, rhs);
          break;
        case BinaryOperation::kGreaterThan:
          op = BinaryOperation::kLessThan;
          std::swap(lhs, rhs);
          break;
        case BinaryOperation::kGreaterThanEquals:
          op = BinaryOperation::kLessThanEquals;
          std::swap(lhs, rhs);
          break;
        default:
          break;
      }
    }
    if (!lhs || !rhs || lhs->Type() != TypeTag::kAggregateExp ||
        rhs->Type() != TypeTag::kConstantValue) {
      continue;
    }
    const Value& cval = rhs->AsConstantValue().GetValue();
    if (cval.IsNull() || cval.type != target_domain) {
      continue;
    }
    if ((ext_type == AggregationType::kMax &&
         (op == BinaryOperation::kGreaterThan ||
          op == BinaryOperation::kGreaterThanEquals)) ||
        (ext_type == AggregationType::kMin &&
         (op == BinaryOperation::kLessThan ||
          op == BinaryOperation::kLessThanEquals))) {
      const Expression bound =
          BinaryExpressionExp(ColumnValueExp(target_col), op, rhs);
      if (bound &&
          std::ranges::none_of(existing_where, [&](const Expression& w) {
            return w && ExprAstEquals(w, bound);
          })) {
        existing_where.push_back(bound);
        new_bounds.push_back(bound);
      }
    }
  }
  if (new_bounds.empty()) {
    return false;
  }

  Expression updated_where = select->WhereClause();
  for (Expression& bound : new_bounds) {
    updated_where = updated_where ? BinaryExpressionExp(
                                        std::move(updated_where),
                                        BinaryOperation::kAnd, std::move(bound))
                                  : std::move(bound);
  }
  select->SetWhereClause(std::move(updated_where));
  return true;
}

bool RecursiveCteLiftable(const SelectStatement& outer,
                          const std::string& name) {
  int top_sites = 0;
  for (const SelectSource& source : outer.Sources()) {
    if (source.table == name) {
      ++top_sites;
    }
  }
  if (top_sites != 1) {
    return false;
  }
  const auto body_it = outer.WithQueries().find(name);
  if (body_it == outer.WithQueries().end() || body_it->second == nullptr) {
    return false;
  }
  const SelectStatement& body = *body_it->second;
  std::unordered_set<std::string> names;
  for (const auto& [entry, entry_body] : outer.WithQueries()) {
    (void)entry_body;
    names.insert(entry);
  }
  std::unordered_map<std::string, size_t> total_refs;
  CountCteReferencesInStatement(outer, names, &total_refs);
  std::unordered_map<std::string, size_t> body_refs;
  CountCteReferencesInStatement(body, names, &body_refs);
  size_t self_refs = 0;
  if (const auto self_it = body_refs.find(name); self_it != body_refs.end()) {
    self_refs = self_it->second;
  }
  const auto total_it = total_refs.find(name);
  const size_t total = total_it == total_refs.end() ? 0 : total_it->second;
  if (top_sites != 1 || total != 1 + self_refs) {
    return false;
  }
  for (const auto& [ref, count] : body_refs) {
    if (ref != name && count > 0) {
      return false;
    }
  }
  std::unordered_set<std::string> output_names;
  for (const NamedExpression& item : body.SelectList()) {
    if (item.name.empty() ||
        !output_names.insert(LoweredStarName(item.name)).second) {
      return false;
    }
  }
  return !output_names.empty();
}

namespace {

bool DerivedQueryIsHoistable(const SelectSource& src) {
  if (src.query == nullptr || src.is_lateral || src.unnest ||
      src.sample.has_value() || !src.using_columns.empty() ||
      src.from_nested_join) {
    return false;
  }
  const SelectStatement& q = *src.query;
  if (!q.WithQueries().empty() || !q.UnionAll().empty() ||
      q.GetSetOperationTree() != nullptr ||
      relational_detail::StatementContainsVolatileFunction(q) ||
      TpcdsStmtHasParam(q) || SelectListHasStarOrModifiers(q) ||
      q.SelectList().empty() || q.Sources().empty()) {
    return false;
  }
  const bool expensive = !q.GroupBy().empty() || q.Having() != nullptr ||
                         ContainsQueryExpression(q.WhereClause()) ||
                         ContainsQueryExpression(q.Having());
  if (!expensive) {
    return false;
  }
  // Require unique non-empty output names (allow bare ColumnValue passthroughs
  // as well as explicit AS aliases so Q65 grouped subqueries qualify too).
  std::unordered_set<std::string> seen_out;
  for (const NamedExpression& item : q.SelectList()) {
    const std::string out_nm = ExplicitOrColumnOutputName(item);
    if (out_nm.empty() || !seen_out.insert(LoweredStarName(out_nm)).second) {
      return false;
    }
  }
  std::unordered_set<std::string> local_aliases;
  for (const SelectSource& s : q.Sources()) {
    if (s.table.empty() || s.query != nullptr || s.is_lateral || s.unnest ||
        s.sample || s.from_nested_join) {
      return false;
    }
    local_aliases.insert(LoweredStarName(s.table));
    if (!s.alias.empty()) {
      local_aliases.insert(LoweredStarName(s.alias));
    }
  }
  bool self_contained = true;
  auto expr_self_contained = [&](auto& self, const Expression& e) -> bool {
    if (!e) {
      return true;
    }
    if (e->Type() == TypeTag::kQueryExp) {
      const auto& sq = e->AsQueryExpression();
      if (sq.Test() && !self(self, sq.Test())) {
        return false;
      }
      if (sq.Query() == nullptr || !sq.Query()->WithQueries().empty() ||
          sq.Query()->Sources().empty()) {
        return false;
      }
      std::unordered_set<std::string> sq_local = local_aliases;
      for (const SelectSource& ss : sq.Query()->Sources()) {
        if (ss.table.empty() || ss.query != nullptr || ss.is_lateral) {
          return false;
        }
        sq_local.insert(LoweredStarName(ss.table));
        if (!ss.alias.empty()) {
          sq_local.insert(LoweredStarName(ss.alias));
        }
      }
      bool sq_ok = true;
      VisitStatementClauses(*sq.Query(), [&](const Expression& se) {
        if (se && sq_ok) {
          sq_ok = std::ranges::all_of(
              se->TouchedColumns(), [&](const ColumnName& cn) {
                return cn.schema.empty() ||
                       sq_local.contains(LoweredStarName(cn.schema));
              });
        }
      });
      return sq_ok;
    }
    if (e->Type() == TypeTag::kColumnValue) {
      const ColumnName& cn = e->AsColumnValue().GetColumnName();
      return cn.schema.empty() ||
             local_aliases.contains(LoweredStarName(cn.schema));
    }
    return std::ranges::all_of(ExpressionChildren(e), [&](const Expression& c) {
      return self(self, c);
    });
  };
  VisitStatementClauses(q, [&](const Expression& e) {
    if (self_contained && !expr_self_contained(expr_self_contained, e)) {
      self_contained = false;
    }
  });
  return self_contained;
}

void CollectWindowFunctionCalls(  // NOLINT(misc-no-recursion)
    const Expression& expr,
    std::vector<const WindowFunctionCallExpression*>* out) {
  if (!expr) {
    return;
  }
  if (expr->Type() == TypeTag::kWindowFunctionExp) {
    out->push_back(&expr->AsWindowFunctionCallExpression());
  }
  for (const Expression& child : ExpressionChildren(expr)) {
    CollectWindowFunctionCalls(child, out);
  }
}

bool QualifyPartitionColumnMatches(const ColumnName& a, const ColumnName& b,
                                   size_t source_count) {
  if (!IdentifierEquals(a.name, b.name)) {
    return false;
  }
  if (!a.schema.empty() && !b.schema.empty()) {
    return IdentifierEquals(a.schema, b.schema);
  }
  if (a.schema.empty() && b.schema.empty()) {
    return true;
  }
  return source_count == 1;
}

bool IsSafeQualifyPushdownConjunct(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return false;
  }
  switch (expr->Type()) {
    case TypeTag::kColumnValue:
      return expr->AsColumnValue().GetColumnName().name != "*";
    case TypeTag::kConstantValue:
      return dynamic_cast<const ParameterSlot*>(expr.get()) == nullptr;
    case TypeTag::kBinaryExp: {
      const auto& bin = expr->AsBinaryExpression();
      switch (bin.Op()) {
        case BinaryOperation::kEquals:
        case BinaryOperation::kNotEquals:
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
        case BinaryOperation::kLike:
        case BinaryOperation::kNotLike:
        case BinaryOperation::kIsDistinctFrom:
        case BinaryOperation::kIsNotDistinctFrom:
        case BinaryOperation::kAnd:
        case BinaryOperation::kOr:
        case BinaryOperation::kXor:
          return IsSafeQualifyPushdownConjunct(bin.Left()) &&
                 IsSafeQualifyPushdownConjunct(bin.Right());
        default:
          return false;
      }
    }
    case TypeTag::kUnaryExp: {
      const auto& unary = expr->AsUnaryExpression();
      switch (unary.Op()) {
        case UnaryOperation::kIsNull:
        case UnaryOperation::kIsNotNull:
        case UnaryOperation::kIsTrue:
        case UnaryOperation::kIsNotTrue:
        case UnaryOperation::kIsFalse:
        case UnaryOperation::kIsNotFalse:
        case UnaryOperation::kNot:
          return IsSafeQualifyPushdownConjunct(unary.Child());
        default:
          return false;
      }
    }
    case TypeTag::kInExp:
    case TypeTag::kCaseExp: {
      const auto children = ExpressionChildren(expr);
      return !children.empty() &&
             std::ranges::all_of(children, IsSafeQualifyPushdownConjunct);
    }
    case TypeTag::kFunctionCallExp: {
      static constexpr std::array<std::string_view, 6> kAllowed = {
          "coalesce", "ifnull", "nullif", "greatest", "least", "between"};
      const auto& fn = expr->AsFunctionCallExpression();
      if (std::ranges::none_of(kAllowed, [&](std::string_view allowed) {
            return IdentifierEquals(fn.FuncName(), allowed);
          })) {
        return false;
      }
      return std::ranges::all_of(fn.Args(), IsSafeQualifyPushdownConjunct);
    }
    default:
      return false;
  }
}

bool ExprContainsWindowLocal(const Expression& expr) {
  return AnyExpressionNode(
      expr,
      [](const Expression& e) {
        return e->Type() == TypeTag::kWindowFunctionExp;
      },
      /*descend_query=*/false);
}

bool CanonicalizeTwoValuedStmtImpl(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, std::unordered_set<SelectStatement*>* visited);

Expression CanonicalizeTwoValuedExprImpl(  // NOLINT(misc-no-recursion)
    const Expression& expr, std::unordered_set<SelectStatement*>* visited,
    bool* changed) {
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    const auto& q = expr->AsQueryExpression();
    if (q.Query() != nullptr &&
        CanonicalizeTwoValuedStmtImpl(q.Query().get(), visited)) {
      *changed = true;
    }
    if (q.Test()) {
      bool test_changed = false;
      Expression new_test =
          CanonicalizeTwoValuedExprImpl(q.Test(), visited, &test_changed);
      if (test_changed) {
        *changed = true;
        return WithExpressionChildren(expr, {std::move(new_test)});
      }
    }
    return expr;
  }
  std::vector<Expression> children = ExpressionChildren(expr);
  bool child_changed = false;
  for (Expression& c : children) {
    if (c) {
      c = CanonicalizeTwoValuedExprImpl(c, visited, &child_changed);
    }
  }
  Expression rebuilt =
      child_changed ? WithExpressionChildren(expr, std::move(children)) : expr;
  if (child_changed) {
    *changed = true;
  }
  if (rebuilt->Type() == TypeTag::kUnaryExp &&
      rebuilt->AsUnaryExpression().Op() == UnaryOperation::kNot) {
    const Expression& inner = rebuilt->AsUnaryExpression().Child();
    if (inner && inner->Type() == TypeTag::kUnaryExp) {
      std::optional<UnaryOperation> dual;
      switch (inner->AsUnaryExpression().Op()) {
        case UnaryOperation::kIsNull:
          dual = UnaryOperation::kIsNotNull;
          break;
        case UnaryOperation::kIsNotNull:
          dual = UnaryOperation::kIsNull;
          break;
        case UnaryOperation::kIsTrue:
          dual = UnaryOperation::kIsNotTrue;
          break;
        case UnaryOperation::kIsNotTrue:
          dual = UnaryOperation::kIsTrue;
          break;
        case UnaryOperation::kIsFalse:
          dual = UnaryOperation::kIsNotFalse;
          break;
        case UnaryOperation::kIsNotFalse:
          dual = UnaryOperation::kIsFalse;
          break;
        default:
          break;
      }
      if (dual.has_value()) {
        *changed = true;
        return UnaryExpressionExp(inner->AsUnaryExpression().Child(), *dual);
      }
    }
  }
  return rebuilt;
}

bool CanonicalizeTwoValuedLeaf(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, std::unordered_set<SelectStatement*>* visited) {
  bool changed = false;
  for (const auto& [name, body] : stmt->WithQueries()) {
    (void)name;
    if (body != nullptr) {
      changed |= CanonicalizeTwoValuedStmtImpl(body.get(), visited);
    }
  }
  auto rw = [&](const Expression& e, bool* ch) {
    return CanonicalizeTwoValuedExprImpl(e, visited, ch);
  };
  std::vector<SelectSource> sources = stmt->Sources();
  bool src_changed = false;
  for (SelectSource& src : sources) {
    if (src.query != nullptr) {
      changed |= CanonicalizeTwoValuedStmtImpl(src.query.get(), visited);
    }
    if (src.join_condition) {
      src.join_condition = rw(src.join_condition, &src_changed);
    }
    if (src.unnest) {
      src.unnest = rw(src.unnest, &src_changed);
    }
  }
  if (src_changed) {
    stmt->SetSources(std::move(sources));
    changed = true;
  }
  auto opt_rw = [&](const Expression& cur, auto setter) {
    if (!cur) {
      return;
    }
    bool local = false;
    Expression next = rw(cur, &local);
    if (local) {
      (stmt->*setter)(std::move(next));
      changed = true;
    }
  };
  opt_rw(stmt->WhereClause(), &SelectStatement::SetWhereClause);
  opt_rw(stmt->Having(), &SelectStatement::SetHaving);
  opt_rw(stmt->Qualify(), &SelectStatement::SetQualify);
  if (!stmt->SelectList().empty()) {
    std::vector<NamedExpression> sel = stmt->SelectList();
    bool s_changed = false;
    for (NamedExpression& item : sel) {
      if (item.expression) {
        item.expression = rw(item.expression, &s_changed);
      }
    }
    if (s_changed) {
      stmt->SetSelectList(std::move(sel));
      changed = true;
    }
  }
  if (!stmt->GroupBy().empty()) {
    std::vector<Expression> grp = stmt->GroupBy();
    bool g_changed = false;
    for (Expression& g : grp) {
      if (g) {
        g = rw(g, &g_changed);
      }
    }
    if (g_changed) {
      stmt->SetGroupBy(std::move(grp));
      changed = true;
    }
  }
  if (!stmt->OrderBy().empty()) {
    std::vector<SelectStatement::OrderByTerm> ord = stmt->OrderBy();
    bool o_changed = false;
    for (auto& term : ord) {
      if (term.expression) {
        term.expression = rw(term.expression, &o_changed);
      }
    }
    if (o_changed) {
      stmt->SetOrderBy(std::move(ord));
      changed = true;
    }
  }
  return changed;
}

bool CanonicalizeTwoValuedStmtImpl(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, std::unordered_set<SelectStatement*>* visited) {
  if (stmt == nullptr) {
    return false;
  }
  bool changed = false;
  if (!stmt->UnionAll().empty() || stmt->GetSetOperationTree() != nullptr) {
    for (const auto& [name, body] : stmt->WithQueries()) {
      (void)name;
      if (body != nullptr) {
        changed |= CanonicalizeTwoValuedStmtImpl(body.get(), visited);
      }
    }
    if (!stmt->OrderBy().empty()) {
      std::vector<SelectStatement::OrderByTerm> ord = stmt->OrderBy();
      bool o_changed = false;
      for (auto& term : ord) {
        if (term.expression) {
          term.expression = CanonicalizeTwoValuedExprImpl(term.expression,
                                                          visited, &o_changed);
        }
      }
      if (o_changed) {
        stmt->SetOrderBy(std::move(ord));
        changed = true;
      }
    }
  }
  changed |= VisitSetOpLeavesAndSync(stmt, visited, [&](SelectStatement* leaf) {
    return CanonicalizeTwoValuedLeaf(leaf, visited);
  });
  return changed;
}

bool CanonicalizeAliasGroupByStmtImpl(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, TransactionContext& ctx,
    const std::unordered_map<std::string, std::shared_ptr<SelectStatement>>&
        enclosing_ctes,
    std::unordered_set<SelectStatement*>* visited);

bool CanonicalizeAliasGroupByLeaf(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, TransactionContext& ctx,
    const std::unordered_map<std::string, std::shared_ptr<SelectStatement>>&
        enclosing_ctes,
    std::unordered_set<SelectStatement*>* visited) {
  bool changed = false;
  std::unordered_map<std::string, std::shared_ptr<SelectStatement>>
      active_ctes = enclosing_ctes;
  for (const auto& [name, body] : stmt->WithQueries()) {
    if (!stmt->IsRecursiveWith(name) && body != nullptr) {
      changed |= CanonicalizeAliasGroupByStmtImpl(body.get(), ctx, active_ctes,
                                                  visited);
      active_ctes[name] = body;
    }
  }
  for (const SelectSource& src : stmt->Sources()) {
    if (src.query != nullptr && !src.is_lateral) {
      changed |= CanonicalizeAliasGroupByStmtImpl(src.query.get(), ctx,
                                                  active_ctes, visited);
    }
  }
  if (stmt->GroupBy().empty() || stmt->IsGroupAll() || stmt->HasDistinctOn() ||
      stmt->WithTies() || SelectListHasStarOrModifiers(*stmt) ||
      TpcdsStmtHasParam(*stmt) || stmt->Sources().empty()) {
    return changed;
  }

  struct RelCols {
    std::string alias;
    std::string table;
    std::unordered_multimap<std::string, std::string> lowered_to_exact;
  };
  std::vector<RelCols> rels;
  rels.reserve(stmt->Sources().size());
  for (const SelectSource& src : stmt->Sources()) {
    if (src.unnest || src.is_lateral || src.from_nested_join ||
        !src.using_columns.empty()) {
      return changed;
    }
    RelCols rc;
    rc.table = src.table;
    rc.alias = src.alias.empty() ? src.table : src.alias;
    if (rc.alias.empty()) {
      return changed;
    }
    if (src.query != nullptr) {
      if (SelectListHasStarOrModifiers(*src.query)) {
        return changed;
      }
      for (const NamedExpression& item : src.query->SelectList()) {
        const std::string out_nm = ExplicitOrColumnOutputName(item);
        if (out_nm.empty()) {
          return changed;
        }
        rc.lowered_to_exact.emplace(LoweredStarName(out_nm), out_nm);
      }
    } else if (const auto cte_it = active_ctes.find(src.table);
               cte_it != active_ctes.end()) {
      if (cte_it->second == nullptr ||
          SelectListHasStarOrModifiers(*cte_it->second)) {
        return changed;
      }
      for (const NamedExpression& item : cte_it->second->SelectList()) {
        const std::string out_nm = ExplicitOrColumnOutputName(item);
        if (out_nm.empty()) {
          return changed;
        }
        rc.lowered_to_exact.emplace(LoweredStarName(out_nm), out_nm);
      }
    } else {
      StatusOr<std::shared_ptr<Table>> tbl = ctx.GetTable(src.table);
      if (!tbl.HasValue()) {
        return changed;
      }
      const Schema& schema = tbl.Value()->GetSchema();
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        const std::string& cn = schema.GetColumn(i).Name().name;
        rc.lowered_to_exact.emplace(LoweredStarName(cn), cn);
      }
    }
    rels.push_back(std::move(rc));
  }

  auto col_resolves_uniquely = [&](const ColumnName& col) -> bool {
    if (col.name.empty() || col.name == "*") {
      return false;
    }
    const std::string low = LoweredStarName(col.name);
    size_t hits = 0;
    for (const RelCols& rc : rels) {
      if (!col.schema.empty()) {
        if (IdentifierEquals(col.schema, rc.alias) ||
            (!rc.table.empty() && IdentifierEquals(col.schema, rc.table))) {
          hits += rc.lowered_to_exact.count(low);
        }
      } else {
        hits += rc.lowered_to_exact.count(low);
      }
    }
    return hits == 1;
  };

  std::vector<Expression> new_group = stmt->GroupBy();
  bool local_changed = false;
  for (Expression& gk : new_group) {
    if (!gk || gk->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const ColumnName& gcol = gk->AsColumnValue().GetColumnName();
    if (!gcol.schema.empty() || gcol.name.empty() || gcol.name == "*") {
      continue;
    }
    const std::string low = LoweredStarName(gcol.name);
    size_t src_hits = 0;
    const RelCols* matched_rel = nullptr;
    std::string exact_col;
    for (const RelCols& rc : rels) {
      const size_t n = rc.lowered_to_exact.count(low);
      if (n == 0) {
        continue;
      }
      src_hits += n;
      if (n == 1) {
        matched_rel = &rc;
        exact_col = rc.lowered_to_exact.find(low)->second;
      }
    }
    if (src_hits == 1) {
      bool shadowed_by_diff_expr = false;
      for (const NamedExpression& item : stmt->SelectList()) {
        if (!item.name.empty() && IdentifierEquals(item.name, gcol.name) &&
            (!item.expression ||
             item.expression->Type() != TypeTag::kColumnValue ||
             !IdentifierEquals(
                 item.expression->AsColumnValue().GetColumnName().name,
                 gcol.name))) {
          shadowed_by_diff_expr = true;
          break;
        }
      }
      if (shadowed_by_diff_expr) {
        gk = ColumnValueExp(ColumnName(matched_rel->alias, exact_col));
        local_changed = true;
      }
      continue;
    }
    if (src_hits == 0) {
      const NamedExpression* alias_item = nullptr;
      size_t alias_hits = 0;
      for (const NamedExpression& item : stmt->SelectList()) {
        if (!item.name.empty() && IdentifierEquals(item.name, gcol.name)) {
          alias_item = &item;
          ++alias_hits;
        }
      }
      if (alias_hits != 1 || alias_item->expression == nullptr ||
          alias_item->expression->Type() == TypeTag::kConstantValue ||
          ContainsQueryExpression(alias_item->expression) ||
          relational_detail::ContainsAggregate(alias_item->expression) ||
          ExprContainsWindowLocal(alias_item->expression) ||
          !DerivedExpressionIsImmutable(alias_item->expression)) {
        continue;
      }
      const auto touched = alias_item->expression->TouchedColumns();
      if (touched.empty() ||
          !std::ranges::all_of(touched, col_resolves_uniquely)) {
        continue;
      }
      if (stmt->Having()) {
        const auto having_cols = stmt->Having()->TouchedColumns();
        const bool having_uses_alias =
            std::ranges::any_of(having_cols, [&](const ColumnName& hc) {
              return hc.schema.empty() && IdentifierEquals(hc.name, gcol.name);
            });
        if (having_uses_alias) {
          continue;
        }
      }
      gk = alias_item->expression;
      local_changed = true;
    }
  }
  if (local_changed) {
    stmt->SetGroupBy(std::move(new_group));
    changed = true;
  }
  return changed;
}

bool CanonicalizeAliasGroupByStmtImpl(  // NOLINT(misc-no-recursion)
    SelectStatement* stmt, TransactionContext& ctx,
    const std::unordered_map<std::string, std::shared_ptr<SelectStatement>>&
        enclosing_ctes,
    std::unordered_set<SelectStatement*>* visited) {
  if (stmt == nullptr) {
    return false;
  }
  bool changed = false;
  std::unordered_map<std::string, std::shared_ptr<SelectStatement>>
      active_ctes = enclosing_ctes;
  const bool is_set_op =
      !stmt->UnionAll().empty() || stmt->GetSetOperationTree() != nullptr;
  for (const auto& [name, body] : stmt->WithQueries()) {
    if (!stmt->IsRecursiveWith(name) && body != nullptr) {
      if (is_set_op) {
        changed |= CanonicalizeAliasGroupByStmtImpl(body.get(), ctx,
                                                    active_ctes, visited);
      }
      active_ctes[name] = body;
    }
  }
  changed |= VisitSetOpLeavesAndSync(stmt, visited, [&](SelectStatement* leaf) {
    return CanonicalizeAliasGroupByLeaf(leaf, ctx, active_ctes, visited);
  });
  return changed;
}

}  // namespace

bool HoistDuplicateDerivedTablesToCte(SelectStatement* select) {
  if (select == nullptr || !select->UnionAll().empty() ||
      select->GetSetOperationTree() != nullptr) {
    return false;
  }
  std::unordered_map<std::string, std::vector<SelectSource*>> by_fp;
  std::vector<std::string> fp_order;
  auto collect = [&](auto& self, SelectStatement* cur, int depth) -> void {
    if (cur == nullptr || depth > 3) {
      return;
    }
    for (SelectSource& src :
         const_cast<std::vector<SelectSource>&>(cur->Sources())) {
      if (src.query == nullptr) {
        continue;
      }
      if (DerivedQueryIsHoistable(src)) {
        std::string fp = src.query->Fingerprint();
        auto& bucket = by_fp[fp];
        if (bucket.empty()) {
          fp_order.push_back(fp);
        }
        bucket.push_back(&src);
      }
      if (!src.is_lateral && !src.unnest && !src.sample &&
          src.query->WithQueries().empty() && src.query->UnionAll().empty() &&
          src.query->GetSetOperationTree() == nullptr) {
        self(self, src.query.get(), depth + 1);
      }
    }
  };
  collect(collect, select, 0);

  bool hoisted = false;
  size_t next_id = 0;
  for (const std::string& fp : fp_order) {
    auto& sites = by_fp[fp];
    if (sites.size() < 2) {
      continue;
    }
    std::string cte_name;
    do {
      cte_name = "__cse_dt_" + std::to_string(next_id++);
    } while (select->WithQueries().contains(cte_name));
    auto body = std::make_shared<SelectStatement>(*sites[0]->query);
    select->AddWithQuery(cte_name, std::move(body));
    for (SelectSource* site : sites) {
      site->table = cte_name;
      site->query.reset();
    }
    hoisted = true;
  }
  return hoisted;
}

bool PushPartitionOnlyQualifyToWhere(  // NOLINT(misc-no-recursion)
    SelectStatement* select) {
  if (select == nullptr) {
    return false;
  }
  const char* disable_env =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_QUALIFY_PUSHDOWN");
  if (disable_env != nullptr && disable_env[0] != '\0' &&
      disable_env[0] != '0') {
    return false;
  }

  bool changed = false;
  for (const SelectSource& source : select->Sources()) {
    if (source.query != nullptr &&
        PushPartitionOnlyQualifyToWhere(source.query.get())) {
      changed = true;
    }
  }
  if (!select->Qualify() || select->HasDistinctOn() || select->ForUpdate() ||
      !select->UnionAll().empty() || select->GetSetOperationTree() != nullptr ||
      select->IsGroupAll() || select->Having() != nullptr) {
    return changed;
  }

  const bool is_grouped = !select->GroupBy().empty();
  std::vector<const WindowFunctionCallExpression*> windows;
  for (const NamedExpression& item : select->SelectList()) {
    CollectWindowFunctionCalls(item.expression, &windows);
    if (!is_grouped && relational_detail::ContainsAggregate(item.expression)) {
      return changed;
    }
  }
  CollectWindowFunctionCalls(select->Qualify(), &windows);
  if (!is_grouped && relational_detail::ContainsAggregate(select->Qualify())) {
    return changed;
  }
  for (const auto& term : select->OrderBy()) {
    CollectWindowFunctionCalls(term.expression, &windows);
    if (!is_grouped && relational_detail::ContainsAggregate(term.expression)) {
      return changed;
    }
  }
  if (windows.empty()) {
    return changed;
  }

  const size_t source_count = select->Sources().size();
  std::vector<ColumnName> common_partitions;
  for (const Expression& part_expr : windows.front()->partition_by) {
    if (part_expr && part_expr->Type() == TypeTag::kColumnValue) {
      common_partitions.push_back(part_expr->AsColumnValue().GetColumnName());
    }
  }
  if (common_partitions.empty()) {
    return changed;
  }
  for (size_t wi = 1; wi < windows.size(); ++wi) {
    std::vector<ColumnName> win_cols;
    for (const Expression& part_expr : windows[wi]->partition_by) {
      if (part_expr && part_expr->Type() == TypeTag::kColumnValue) {
        win_cols.push_back(part_expr->AsColumnValue().GetColumnName());
      }
    }
    std::erase_if(common_partitions, [&](const ColumnName& cand) {
      return std::ranges::none_of(win_cols, [&](const ColumnName& wc) {
        return QualifyPartitionColumnMatches(cand, wc, source_count);
      });
    });
    if (common_partitions.empty()) {
      return changed;
    }
  }
  if (is_grouped) {
    std::vector<ColumnName> group_cols;
    for (const Expression& g : select->GroupBy()) {
      if (g && g->Type() == TypeTag::kColumnValue) {
        group_cols.push_back(g->AsColumnValue().GetColumnName());
      }
    }
    std::erase_if(common_partitions, [&](const ColumnName& cand) {
      return std::ranges::none_of(group_cols, [&](const ColumnName& gc) {
        return QualifyPartitionColumnMatches(cand, gc, source_count);
      });
    });
    if (common_partitions.empty()) {
      return changed;
    }
  }

  std::vector<std::string> shadowed_aliases;
  for (const NamedExpression& item : select->SelectList()) {
    if (item.name.empty()) {
      continue;
    }
    const bool same_named_column =
        item.expression && item.expression->Type() == TypeTag::kColumnValue &&
        IdentifierEquals(item.expression->AsColumnValue().GetColumnName().name,
                         item.name);
    if (!same_named_column) {
      shadowed_aliases.push_back(item.name);
    }
  }

  const std::vector<Expression> qualify_conjuncts =
      SplitConjuncts(select->Qualify());
  std::vector<Expression> pushable;
  std::vector<Expression> remaining;
  pushable.reserve(qualify_conjuncts.size());
  remaining.reserve(qualify_conjuncts.size());
  for (const Expression& conjunct : qualify_conjuncts) {
    if (!conjunct) {
      continue;
    }
    bool can_push = IsSafeQualifyPushdownConjunct(conjunct) &&
                    !ContainsQueryExpression(conjunct);
    std::unordered_set<ColumnName> touched;
    if (can_push) {
      touched = conjunct->TouchedColumns();
      can_push = !touched.empty();
    }
    if (can_push) {
      for (const ColumnName& col : touched) {
        const bool shadowed = std::ranges::any_of(
            shadowed_aliases, [&](const std::string& alias) {
              return col.schema.empty() && IdentifierEquals(alias, col.name);
            });
        const bool in_common = std::ranges::any_of(
            common_partitions, [&](const ColumnName& part_col) {
              return QualifyPartitionColumnMatches(col, part_col, source_count);
            });
        if (shadowed || !in_common) {
          can_push = false;
          break;
        }
      }
    }
    (can_push ? pushable : remaining).push_back(conjunct);
  }
  if (pushable.empty()) {
    return changed;
  }

  Expression pushed = CombineConjuncts(pushable);
  select->SetWhereClause(select->WhereClause() != nullptr
                             ? BinaryExpressionExp(select->WhereClause(),
                                                   BinaryOperation::kAnd,
                                                   std::move(pushed))
                             : std::move(pushed));
  select->SetQualify(remaining.empty() ? nullptr : CombineConjuncts(remaining));
  return true;
}

bool PruneRedundantGroupByKeys(  // NOLINT(misc-no-recursion)
    SelectStatement* select) {
  if (select == nullptr) {
    return false;
  }
  bool changed = false;
  for (const auto& [name, body] : select->WithQueries()) {
    if (!select->IsRecursiveWith(name) && body != nullptr) {
      changed |= PruneRedundantGroupByKeys(body.get());
    }
  }
  for (const SelectSource& src : select->Sources()) {
    if (src.query != nullptr) {
      changed |= PruneRedundantGroupByKeys(src.query.get());
    }
  }
  for (const auto& branch : select->UnionAll()) {
    if (branch != nullptr) {
      changed |= PruneRedundantGroupByKeys(branch.get());
    }
  }
  if (select->IsGroupAll() || select->GroupBy().size() < 2 ||
      select->HasDistinctOn() || select->WithTies()) {
    return changed;
  }

  std::vector<Expression> reduced;
  reduced.reserve(select->GroupBy().size());
  std::vector<Expression> seen_deterministic;
  for (const Expression& key : select->GroupBy()) {
    if (!key) {
      return changed;
    }
    if (key->Type() == TypeTag::kConstantValue) {
      continue;
    }
    if (!ContainsQueryExpression(key) && !ContainsParameterSlot(key) &&
        DerivedExpressionIsImmutable(key)) {
      if (std::ranges::any_of(seen_deterministic, [&](const Expression& prev) {
            return ExprAstEquals(prev, key);
          })) {
        continue;
      }
      seen_deterministic.push_back(key);
    }
    reduced.push_back(key);
  }
  if (!reduced.empty() && reduced.size() < select->GroupBy().size()) {
    select->SetGroupBy(std::move(reduced));
    changed = true;
  }
  return changed;
}

bool CanonicalizeTwoValuedNegations(SelectStatement* select) {
  std::unordered_set<SelectStatement*> visited;
  return CanonicalizeTwoValuedStmtImpl(select, &visited);
}

bool CanonicalizeSelectAliasGroupBy(SelectStatement* select,
                                    TransactionContext& ctx) {
  std::unordered_set<SelectStatement*> visited;
  return CanonicalizeAliasGroupByStmtImpl(select, ctx, {}, &visited);
}

}  // namespace tinylamb
