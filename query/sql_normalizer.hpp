/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_SQL_NORMALIZER_HPP
#define TINYLAMB_SQL_NORMALIZER_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/statement.hpp"
#include "plan/plan.hpp"
#include "plan/query_data.hpp"
#include "query/join_reduction.hpp"
#include "type/schema.hpp"

namespace tinylamb {

struct StatementFeatures {
  enum : uint32_t {
    kHasWith = 1U << 0,
    kHasUnion = 1U << 1,
    kHasDerivedSource = 1U << 2,
    kHasSubquery = 1U << 3,
    kHasMultiSource = 1U << 4,
    kHasOuterJoin = 1U << 5,
    kHasGroupBy = 1U << 6,
    kHasHaving = 1U << 7,
    kHasQualify = 1U << 8,
    kHasWindow = 1U << 9,
    kHasDistinct = 1U << 10,
    kHasNot = 1U << 11,
    kHasOr = 1U << 12,
  };
};

uint32_t ComputeStatementFeatures(const SelectStatement& select);
bool InlineSingleUseCtes(SelectStatement* outer);
bool InlineSingleUseGroupedCtes(SelectStatement* outer,
                                TransactionContext& context);
bool SpecializeDiscriminatedUnionAllCtes(SelectStatement* outer,
                                         TransactionContext* ctx = nullptr);
size_t PushSharedCteRestrictions(SelectStatement* outer,
                                 TransactionContext& ctx,
                                 size_t* restriction_pushed_out = nullptr);
void ExpandStarWithModifiers(const NamedExpression& item,
                             const std::string& relation, const Schema& schema,
                             std::vector<NamedExpression>* out,
                             std::unordered_set<std::string>* resolved_except,
                             std::unordered_set<std::string>* resolved_replace);
bool MergeCompatibleUnionBranches(SelectStatement* outer,
                                  TransactionContext& ctx);
bool DecorrelateSingleTableLaterals(SelectStatement* outer,
                                    TransactionContext& ctx);
size_t FuseSiblingDerivedAggregates(SelectStatement* outer);
bool FlattenDerivedSources(SelectStatement* outer, TransactionContext& ctx,
                           const LiftedCtes* lifted = nullptr);
bool ReduceGroupByFunctionalDependencies(SelectStatement* select,
                                         TransactionContext& ctx);
bool StripIdempotentDistinctAggregates(SelectStatement* select);
bool PushHavingExtremumBounds(SelectStatement* select, TransactionContext& ctx);
bool PushPartitionOnlyQualifyToWhere(SelectStatement* select);
bool PruneRedundantGroupByKeys(SelectStatement* select);
bool CanonicalizeTwoValuedNegations(SelectStatement* select);
bool CanonicalizeSelectAliasGroupBy(SelectStatement* select,
                                    TransactionContext& ctx);
bool RecursiveCteLiftable(const SelectStatement& outer,
                          const std::string& name);
bool HoistDuplicateDerivedTablesToCte(SelectStatement* select);
Status ExpandStoredGroupingSets(
    SelectStatement* root, TransactionContext* ctx = nullptr,
    const std::unordered_map<std::string, Plan>* inherited_ctes = nullptr);

namespace select_rewrite_detail {

bool ExprAstEquals(const Expression& a, const Expression& b);
bool SelectListHasStarOrModifiers(const SelectStatement& stmt);
bool FlattenGroupedDerivedJoinCore(SelectStatement* outer);
bool ExprUsesPreparedValues(const Expression& expr);
bool StmtUsesPreparedValues(const SelectStatement& stmt);
std::string ExplicitOrColumnOutputName(const NamedExpression& item);
std::string InferSelectItemOutputName(const NamedExpression& item,
                                      size_t index);
void CountCteReferencesInStatement(
    const SelectStatement& statement,
    const std::unordered_set<std::string>& names,
    std::unordered_map<std::string, size_t>* counts);
bool StatementQualifiesName(const SelectStatement& root,
                            const std::string& name);
bool DerivedExpressionIsImmutable(const Expression& expression);
bool ContainsQueryExpression(const Expression& expression);
Expression SubstituteSelectAliases(
    const Expression& expression,
    const std::unordered_map<std::string, Expression>& aliases,
    bool stop_at_complex);

inline bool IsStarColumn(const Expression& expr) {
  return expr && expr->Type() == TypeTag::kColumnValue &&
         expr->AsColumnValue().GetColumnName().name == "*";
}

inline bool IsNonParamConstant(const Expression& expr) {
  return expr && expr->Type() == TypeTag::kConstantValue &&
         dynamic_cast<const ParameterSlot*>(expr.get()) == nullptr;
}

inline std::string SourceEffectiveName(const SelectSource& src) {
  return src.alias.empty() ? src.table : src.alias;
}

inline bool IsPlainTableSource(const SelectSource& src,
                               bool inner_or_cross_only = false,
                               bool allow_join_condition = true,
                               bool allow_sample = false) {
  return !src.table.empty() && !src.query && !src.unnest && !src.is_lateral &&
         !src.from_nested_join && src.using_columns.empty() &&
         !src.vector_search.has_value() &&
         (allow_sample || !src.sample.has_value()) &&
         (allow_join_condition || !src.join_condition) &&
         (!inner_or_cross_only || src.join_type == JoinType::kCross ||
          src.join_type == JoinType::kInner);
}

inline std::optional<BinaryOperation> FlipComparisonOp(
    BinaryOperation op, bool allow_not_equals = true) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
      return BinaryOperation::kEquals;
    case BinaryOperation::kNotEquals:
      return allow_not_equals ? std::optional<BinaryOperation>(op)
                              : std::nullopt;
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThan;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThanEquals;
    default:
      return std::nullopt;
  }
}

template <typename DescendFn, typename TransformFn>
Expression MapExpression(  // NOLINT(misc-no-recursion)
    const Expression& expr, DescendFn&& descend, TransformFn&& fn) {
  if (!expr) {
    return expr;
  }
  Expression self = fn(expr);
  if (self.get() != expr.get() || !descend(self)) {
    return self;
  }
  auto children = ExpressionChildren(self);
  bool changed = false;
  for (Expression& child : children) {
    Expression next = MapExpression(child, descend, fn);
    if (next.get() != child.get()) {
      changed = true;
      child = std::move(next);
    }
  }
  return changed ? WithExpressionChildren(self, std::move(children)) : self;
}

template <typename DescendFn, typename TransformFn>
std::optional<Expression> TryMapExpression(  // NOLINT(misc-no-recursion)
    const Expression& expr, DescendFn&& descend, TransformFn&& fn) {
  if (!expr) {
    return expr;
  }
  bool stop = false;
  auto self = fn(expr, &stop);
  if (!self || stop || self->get() != expr.get() || !descend(*self)) {
    return self;
  }
  auto children = ExpressionChildren(*self);
  if (children.empty()) {
    return self;
  }
  bool changed = false;
  for (Expression& child : children) {
    auto next = TryMapExpression(child, descend, fn);
    if (!next) {
      return std::nullopt;
    }
    if (next->get() != child.get()) {
      changed = true;
      child = std::move(*next);
    }
  }
  return changed ? WithExpressionChildren(*self, std::move(children)) : *self;
}

template <typename Pred>
bool AnyExpressionNode(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Pred& pred, bool descend_query = true) {
  if (!expr) {
    return false;
  }
  if (pred(expr)) {
    return true;
  }
  if (!descend_query && expr->Type() == TypeTag::kQueryExp) {
    return false;
  }
  return std::ranges::any_of(ExpressionChildren(expr),
                             [&](const Expression& c) {
                               return AnyExpressionNode(c, pred, descend_query);
                             });
}

template <typename QueryFn>
void VisitExpressionQueryNodes(  // NOLINT(misc-no-recursion)
    const Expression& expr, QueryFn&& on_query) {
  if (!expr) {
    return;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    const auto& q = expr->AsQueryExpression();
    if (q.Query()) {
      on_query(q.Query().get());
    }
    VisitExpressionQueryNodes(q.Test(), on_query);
    return;
  }
  for (const Expression& c : ExpressionChildren(expr)) {
    VisitExpressionQueryNodes(c, on_query);
  }
}

template <typename ExprFn>
void VisitStatementClauses(const SelectStatement& s, ExprFn&& fn) {
  fn(s.WhereClause());
  for (const NamedExpression& i : s.SelectList()) {
    fn(i.expression);
  }
  for (const Expression& e : s.DistinctOn()) {
    fn(e);
  }
  for (const Expression& e : s.GroupBy()) {
    fn(e);
  }
  fn(s.Having());
  fn(s.Qualify());
  for (const auto& t : s.OrderBy()) {
    fn(t.expression);
  }
}

template <typename StmtFn>
void ForEachDirectChildStatement(const SelectStatement& s, bool include_with,
                                 StmtFn&& fn) {
  auto visit_sources = [&](auto& self,
                           const std::vector<SelectSource>& srcs) -> void {
    for (const SelectSource& src : srcs) {
      if (src.query) {
        fn(*src.query);
      }
      if (!src.nested_sources.empty()) {
        self(self, src.nested_sources);
      }
    }
  };
  visit_sources(visit_sources, s.Sources());
  for (const auto& br : s.UnionAll()) {
    if (br) {
      fn(*br);
    }
  }
  if (const auto& t = s.GetSetOperationTree()) {
    if (t->first) {
      fn(*t->first);
    }
    for (const auto& br : t->branches) {
      if (br) {
        fn(*br);
      }
    }
  }
  if (include_with) {
    for (const auto& [name, body] : s.WithQueries()) {
      (void)name;
      if (body) {
        fn(*body);
      }
    }
  }
}

template <typename Fn>
std::optional<std::vector<Expression>> TryMapExprVector(
    const std::vector<Expression>& items, Fn&& fn) {
  std::vector<Expression> out;
  out.reserve(items.size());
  for (const Expression& item : items) {
    auto mapped = fn(item);
    if (!mapped) {
      return std::nullopt;
    }
    out.push_back(std::move(*mapped));
  }
  return out;
}

template <typename Fn>
std::optional<std::vector<NamedExpression>> TryMapNamedExprVector(
    const std::vector<NamedExpression>& items, Fn&& fn) {
  std::vector<NamedExpression> out;
  out.reserve(items.size());
  for (const NamedExpression& item : items) {
    auto mapped = fn(item.expression);
    if (!mapped) {
      return std::nullopt;
    }
    NamedExpression copy = item;
    copy.expression = std::move(*mapped);
    out.push_back(std::move(copy));
  }
  return out;
}

template <typename Fn>
std::optional<std::vector<SelectStatement::OrderByTerm>> TryMapOrderByVector(
    const std::vector<SelectStatement::OrderByTerm>& items, Fn&& fn) {
  std::vector<SelectStatement::OrderByTerm> out;
  out.reserve(items.size());
  for (const auto& term : items) {
    auto mapped = fn(term.expression);
    if (!mapped) {
      return std::nullopt;
    }
    auto copy = term;
    copy.expression = std::move(*mapped);
    out.push_back(std::move(copy));
  }
  return out;
}

}  // namespace select_rewrite_detail
}  // namespace tinylamb

#endif  // TINYLAMB_SQL_NORMALIZER_HPP
