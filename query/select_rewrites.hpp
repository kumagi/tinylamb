/**
 * Copyright 2026 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */

#ifndef TINYLAMB_SELECT_REWRITES_HPP
#define TINYLAMB_SELECT_REWRITES_HPP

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
#include "query/join_reduction.hpp"
#include "query/query_data.hpp"
#include "query/statement.hpp"
#include "type/schema.hpp"

namespace tinylamb {

// Recursive syntactic feature flags used to gate statement rewrite passes in
// SqlEngine so irrelevant rewrites skip AST walks on simple queries.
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

// M4 CTE inlining: replaces singly-referenced non-recursive CTEs with their
// defining query at the reference site when sound.
bool InlineSingleUseCtes(SelectStatement* outer);

// Inline single-use grouped bodies after pushing safe consumer restrictions,
// so their owned results flow directly into the join without a shared copy.
bool InlineSingleUseGroupedCtes(SelectStatement* outer,
                                TransactionContext& context);

// Shared-CTE restriction pushdown: pushes the disjunction of all consumer
// restrictions into a multi-referenced CTE body when selective.
size_t PushSharedCteRestrictions(SelectStatement* outer,
                                 TransactionContext& ctx);

// Expands one star select item carrying EXCEPT / REPLACE modifiers over one
// target schema.
void ExpandStarWithModifiers(const NamedExpression& item,
                             const std::string& relation, const Schema& schema,
                             std::vector<NamedExpression>* out,
                             std::unordered_set<std::string>* resolved_except,
                             std::unordered_set<std::string>* resolved_replace);

// M-union: merges compatible UNION ALL / UNION DISTINCT branches over one
// shared table into a single OR-filtered scan.
bool MergeCompatibleUnionBranches(SelectStatement* outer,
                                  TransactionContext& ctx);

// LATERAL decorrelation: converts single-table equality-correlated LATERAL
// sources into decorrelated joins.
bool DecorrelateSingleTableLaterals(SelectStatement* outer,
                                    TransactionContext& ctx);

// Sibling derived-aggregate fusion (e.g. TPC-H Q21): fuses sibling derived
// tables over the same base table and GROUP BY keys into a single aggregation.
size_t FuseSiblingDerivedAggregates(SelectStatement* outer);

// M5 derived-table flattening: inlines single-table (or grouped inner-join
// core) FROM-subqueries into the outer query when row-multiset preserving.
bool FlattenDerivedSources(SelectStatement* outer, TransactionContext& ctx,
                           const LiftedCtes* lifted = nullptr);

// CTE predicate pushdown: narrows a CTE body with the sound weakening of
// outer WHERE bounds across all reference sites.
bool TryNarrowCteBody(SelectStatement* body, const SelectStatement& outer,
                      const std::vector<std::string>& site_aliases);

// Functional-dependency GROUP BY reduction: drops non-PK grouping columns
// when the relation's primary key is already in the GROUP BY list.
bool ReduceGroupByFunctionalDependencies(SelectStatement* select,
                                         TransactionContext& ctx);

// Strips redundant DISTINCT on idempotent aggregates (MIN, MAX, LOGICAL_AND,
// LOGICAL_OR, BIT_AND, BIT_OR) without group-context modifiers (Lean 3-1).
bool StripIdempotentDistinctAggregates(SelectStatement* select);

// Pushes HAVING MAX(col) > c / >= c and MIN(col) < c / <= c bounds into WHERE
// when that single extremum is the only aggregate in the query and `col` has a
// non-DOUBLE reflexive domain, keeping HAVING intact (Lean Theorems 4-2/4-2').
bool PushHavingExtremumBounds(SelectStatement* select, TransactionContext& ctx);

// Pushes partition-only QUALIFY conjuncts below window computation into WHERE
// when all window functions share the referenced partition columns (and GROUP
// BY keys if grouped). Lean proof:
// lean/TinylambOpt/ProposedProofs/QualifyPushdown.lean (sound)
bool PushPartitionOnlyQualifyToWhere(SelectStatement* select);

// Drops redundant constant and duplicate deterministic GROUP BY keys whenever
// at least one non-constant grouping key remains (e.g. ClickBench Q35
// `GROUP BY 1, URL` -> `GROUP BY URL`; Lean: GroupKeyAndDictionaryRewrites.lean
// group_by_functional_expr_reduction_sound).
bool PruneRedundantGroupByKeys(SelectStatement* select);

// Folds `NOT (x IS [NOT] NULL/TRUE/FALSE)` into its exact 3VL dual unary
// predicate (Lean: PredicateAndRelationalLowering.lean
// two_valued_predicate_not_involution_sound, sqlIsNull_never_tNull).
bool CanonicalizeTwoValuedNegations(SelectStatement* select);

// Canonicalizes unqualified GROUP BY items that either resolve to a single
// base relation while shadowed by a SELECT alias, or reference an unshadowed
// deterministic SELECT alias (Lean: PredicateAndRelationalLowering.lean
// select_alias_group_by_canonicalization_sound).
bool CanonicalizeSelectAliasGroupBy(SelectStatement* select,
                                    TransactionContext& ctx);

// Returns true when a recursive CTE can be lifted to an opaque memo leaf.
bool RecursiveCteLiftable(const SelectStatement& outer,
                          const std::string& name);

// Hoists duplicate uncorrelated derived-table subqueries into a shared CTE so
// MaterializeCtes evaluates the subquery once.
bool HoistDuplicateDerivedTablesToCte(SelectStatement* select);

namespace select_rewrite_detail {

bool ExprAstEquals(  // NOLINT(misc-no-recursion)
    const Expression& a, const Expression& b);

std::string LoweredStarName(std::string_view text);

bool SelectListHasStarOrModifiers(const SelectStatement& stmt);

bool FlattenGroupedDerivedJoinCore(SelectStatement* outer);

bool TpcdsExprHasParam(  // NOLINT(misc-no-recursion)
    const Expression& expr);

bool TpcdsStmtHasParam(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt);

std::string ExplicitOrColumnOutputName(const NamedExpression& item);

std::string InferSelectItemOutputName(const NamedExpression& item,
                                      size_t index);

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
  std::vector<Expression> children = ExpressionChildren(self);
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

template <typename TransformFn>
Expression MapExpressionBottomUp(  // NOLINT(misc-no-recursion)
    const Expression& expr, TransformFn&& fn) {
  if (!expr) {
    return expr;
  }
  std::vector<Expression> children = ExpressionChildren(expr);
  bool changed = false;
  for (Expression& child : children) {
    Expression next = MapExpressionBottomUp(child, fn);
    if (next.get() != child.get()) {
      changed = true;
      child = std::move(next);
    }
  }
  Expression rebuilt =
      changed ? WithExpressionChildren(expr, std::move(children)) : expr;
  return fn(rebuilt);
}

template <typename DescendFn, typename TransformFn>
std::optional<Expression> TryMapExpression(  // NOLINT(misc-no-recursion)
    const Expression& expr, DescendFn&& descend, TransformFn&& fn) {
  if (!expr) {
    return expr;
  }
  bool stop = false;
  std::optional<Expression> self = fn(expr, &stop);
  if (!self.has_value() || stop || self->get() != expr.get() ||
      !descend(*self)) {
    return self;
  }
  std::vector<Expression> children = ExpressionChildren(*self);
  if (children.empty()) {
    return self;
  }
  bool changed = false;
  for (Expression& child : children) {
    std::optional<Expression> next = TryMapExpression(child, descend, fn);
    if (!next.has_value()) {
      return std::nullopt;
    }
    if (next->get() != child.get()) {
      changed = true;
      child = std::move(*next);
    }
  }
  return changed ? WithExpressionChildren(*self, std::move(children)) : *self;
}

void CountCteReferencesInStatement(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement,
    const std::unordered_set<std::string>& names,
    std::unordered_map<std::string, size_t>* counts);

bool StatementQualifiesName(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement, const std::string& name);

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
  if (src.table.empty() || src.query != nullptr || src.unnest != nullptr ||
      src.is_lateral || src.from_nested_join || !src.using_columns.empty()) {
    return false;
  }
  if (!allow_sample && src.sample.has_value()) {
    return false;
  }
  if (!allow_join_condition && src.join_condition != nullptr) {
    return false;
  }
  if (inner_or_cross_only && src.join_type != JoinType::kCross &&
      src.join_type != JoinType::kInner) {
    return false;
  }
  return true;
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

template <typename Pred>
bool AnyExpressionNode(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Pred& pred, bool descend_query = true) {
  if (!expression) {
    return false;
  }
  if (pred(expression)) {
    return true;
  }
  if (!descend_query && expression->Type() == TypeTag::kQueryExp) {
    return false;
  }
  return std::ranges::any_of(
      ExpressionChildren(expression), [&](const Expression& child) {
        return AnyExpressionNode(child, pred, descend_query);
      });
}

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

template <typename ExprFn>
void VisitStatementClauses(const SelectStatement& statement, ExprFn&& fn) {
  fn(statement.WhereClause());
  for (const NamedExpression& item : statement.SelectList()) {
    fn(item.expression);
  }
  for (const Expression& expr : statement.DistinctOn()) {
    fn(expr);
  }
  for (const Expression& expr : statement.GroupBy()) {
    fn(expr);
  }
  fn(statement.Having());
  fn(statement.Qualify());
  for (const SelectStatement::OrderByTerm& term : statement.OrderBy()) {
    fn(term.expression);
  }
}

template <typename StmtFn>
void ForEachDirectChildStatement(const SelectStatement& statement,
                                 bool include_with, StmtFn&& fn) {
  for (const SelectSource& src : statement.Sources()) {
    if (src.query != nullptr) {
      fn(*src.query);
    }
  }
  for (const auto& br : statement.UnionAll()) {
    if (br != nullptr) {
      fn(*br);
    }
  }
  if (const auto& tree = statement.GetSetOperationTree(); tree != nullptr) {
    if (tree->first != nullptr) {
      fn(*tree->first);
    }
    for (const auto& br : tree->branches) {
      if (br != nullptr) {
        fn(*br);
      }
    }
  }
  if (include_with) {
    for (const auto& [name, body] : statement.WithQueries()) {
      (void)name;
      if (body != nullptr) {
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
    std::optional<Expression> mapped = fn(item);
    if (!mapped.has_value()) {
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
    std::optional<Expression> mapped = fn(item.expression);
    if (!mapped.has_value()) {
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
  for (const SelectStatement::OrderByTerm& term : items) {
    std::optional<Expression> mapped = fn(term.expression);
    if (!mapped.has_value()) {
      return std::nullopt;
    }
    SelectStatement::OrderByTerm copy = term;
    copy.expression = std::move(*mapped);
    out.push_back(std::move(copy));
  }
  return out;
}

}  // namespace select_rewrite_detail

}  // namespace tinylamb

#endif  // TINYLAMB_SELECT_REWRITES_HPP
