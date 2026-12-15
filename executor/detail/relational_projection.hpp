/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_PROJECTION_HPP
#define TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_PROJECTION_HPP

#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/subquery_runtime.hpp"

namespace tinylamb::relational_detail {

struct AggregateInput;

void RefineProjectionTypes(const Relation& output,
                           std::vector<Column>& columns);
bool IsKeyOnlyHavingConjunct(const Expression& conjunct,
                             const SelectStatement& resolved);
Expression InlineHavingAliases(const SelectStatement& statement,
                               const Schema& schema);
Expression ReplaceSubExpressions(
    const Expression& expression,
    const std::function<std::optional<Expression>(const Expression&)>& replace);
Expression BindSelectListAggregates(const SelectStatement& stmt,
                                    const Expression& expr);
Status BuildAggregateInput(const AggregateExpression& agg, const Scope& scope,
                           const Value* prebound_child,
                           TransactionContext& context, const CteMap& ctes,
                           bool include_extra_and_all_secondary,
                           AggregateInput* out);
struct SortConfig {
  std::vector<SortKeyOrder> specs;
  bool bounded{false};
  size_t topn_capacity{0};
  bool top1_with_ties{false};
};
SortConfig BuildSortConfig(const SelectStatement& stmt);
Status EmitSortedToRelation(ExternalKeyedSorter& sorter,
                            const SelectStatement& stmt, size_t topn_capacity,
                            bool with_ties, ExecutionRuntime* rt,
                            Relation* output);
bool StatementIsAggregated(const SelectStatement& statement);
Status ValidateGroupedColumns(const SelectStatement& stmt,
                              const Expression& having_expr,
                              const std::vector<Expression>& resolved_order,
                              const Schema& schema);
StatusOr<Relation> ExecuteWindowOverAggregate(
    TransactionContext& context, const SelectStatement& statement,
    Relation input, const Scope* outer, const CteMap& ctes, bool apply_where,
    bool build_grouped_input = false);

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_PROJECTION_HPP
