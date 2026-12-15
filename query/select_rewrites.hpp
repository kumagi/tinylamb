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

#include "database/transaction_context.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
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

}  // namespace select_rewrite_detail

}  // namespace tinylamb

#endif  // TINYLAMB_SELECT_REWRITES_HPP
