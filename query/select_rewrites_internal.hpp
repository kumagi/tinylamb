/**
 * Copyright 2026 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */

#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <ranges>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "common/string_util.hpp"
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
#include "expression/parameter_slot.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "query/select_rewrites.hpp"

namespace tinylamb {
class Table;
}  // namespace tinylamb

namespace tinylamb::select_rewrite_detail {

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

bool ContainsQueryExpression(const Expression& expression);

void CountCteReferencesInStatement(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement,
    const std::unordered_set<std::string>& names,
    std::unordered_map<std::string, size_t>* counts);

bool StatementQualifiesName(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement, const std::string& name);

void CountNestedCteReferencesInExpression(  // NOLINT(misc-no-recursion)
    const Expression& expression, const std::string& name, size_t* count);

size_t CountNestedCteReferences(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement, const std::string& name,
    bool count_own_sources, bool walk_with_queries);

struct SharedCteSite {
  SelectStatement* consumer{nullptr};
  std::string alias;
};

bool DerivedExpressionIsImmutable(  // NOLINT(misc-no-recursion)
    const Expression& expression);

std::string LoweredStarName(std::string_view text);

bool FlattenGroupedDerivedJoinCore(SelectStatement* outer);

struct GroupingRelation {
  std::string name;
  const Schema* schema{nullptr};
};

bool ResolveGroupingColumn(const std::vector<GroupingRelation>& relations,
                           const ColumnName& column,
                           GroupingRelation* relation);

bool ColumnIsPrimaryKey(const GroupingRelation& relation,
                        std::string_view name);

inline constexpr size_t kMaxRuntimeUniqueRows = 1U << 19;

struct RuntimeUniqueColInfo {
  bool unique_non_null{false};
  int64_t min_int{0};
  int64_t max_int{-1};
  size_t row_count{0};
};

RuntimeUniqueColInfo InspectRuntimeUniqueNonNullColumn(
    TransactionContext& ctx, const std::string& table_name,
    std::string_view col_name);

bool IsCleanImmutableTableSnapshot(const Table& table, TransactionContext& ctx);

bool IsColumnCertifiedUniqueNotNull(const Table& table, slot_t col_idx,
                                    TransactionContext& ctx,
                                    bool verify_dense_key = false);

inline bool ExprAstEquals(  // NOLINT(misc-no-recursion)
    const Expression& a, const Expression& b);

inline bool ExprVectorsAstEqual(  // NOLINT(misc-no-recursion)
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

inline bool WindowOrderTermsAstEqual(  // NOLINT(misc-no-recursion)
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

inline bool ExprAstEquals(  // NOLINT(misc-no-recursion)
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

bool TpcdsExprHasParam(const Expression& expr);

bool TpcdsStmtHasParam(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt);

bool IsSafeDisjointTagValue(const Value& val) noexcept;

std::optional<Value> TpcdsEvalClosedConstant(const Expression& expr);

bool SelectListHasStarOrModifiers(const SelectStatement& stmt);

std::string ExplicitOrColumnOutputName(const NamedExpression& item);

std::string InferSelectItemOutputName(const NamedExpression& item,
                                      size_t index);

bool ExtractPureUnionAllBranches(  // NOLINT(misc-no-recursion)
    const SelectStatement& union_stmt,
    std::vector<std::shared_ptr<SelectStatement>>* out_branches);

void SyncSetOpHeadFields(
    SelectStatement* container, const SelectStatement& head,
    const std::vector<const SelectStatement*>* other_leaves = nullptr);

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
      // Flattening promotes branch-local WITH declarations into a common
      // scope. Preserve distinct lexical bindings by executing the original
      // operands separately when two branches declare the same name.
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

bool ValidateGroupedCteTarget(
    SelectStatement* grouped_stmt,
    std::unordered_map<std::string, ColumnName>* out_to_group_col);

}  // namespace tinylamb::select_rewrite_detail
