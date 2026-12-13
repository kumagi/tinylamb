/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_MODULAR_AGG_JOINS_HPP
#define TINYLAMB_EXECUTOR_DETAIL_MODULAR_AGG_JOINS_HPP

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/relation.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb::relational_detail {

// Audited unit-cost coefficients for modular LEFT JOIN multiplicity aggregation
// and equi-partitioned monotone threshold probing (overfit.md §6.1, §8.4#6).
struct ModularAggJoinCostParams {
  static constexpr size_t kParameterCount = 6;

  double scan_row_cost{1.0};
  double hash_build_row_cost{1.25};
  double hash_probe_row_cost{1.10};
  double sort_row_log_factor{0.55};
  double binary_search_log_factor{0.75};
  double agg_update_row_cost{0.90};
};

struct ModularJoinSourceDesc {
  std::shared_ptr<Table> table;
  std::shared_ptr<TableStatistics> stats;
  std::string qualifier;
  Schema qualified_schema;
  bool is_left_join{false};
  Expression join_condition;
};

struct ModularAggJoinQuery {
  std::vector<ModularJoinSourceDesc> sources;
  Expression where_clause;
  std::vector<Expression> group_by;
  bool is_group_all{false};
  std::vector<NamedExpression> select_list;
};

struct ModularAggJoinEvaluation {
  bool applicable{false};
  bool profitable{false};
  bool uses_left_multiplicity{false};
  bool uses_threshold_probe{false};
  double specialized_work{0.0};
  double general_work{0.0};
  std::string rule_name;
  std::string reason;
};

[[nodiscard]] const ModularAggJoinCostParams&
DefaultModularAggJoinCostParams() noexcept;

// Non-destructive shape + semantics + work-cost evaluation (overfit.md §4.1).
// Never scans tables, mutates runtime state, or allocates execution tables.
[[nodiscard]] ModularAggJoinEvaluation InspectModularAggJoin(
    const ModularAggJoinQuery& query,
    const ModularAggJoinCostParams& params = DefaultModularAggJoinCostParams());

// Evaluates candidate eligibility and cost against general join+aggregation,
// records both candidates and rejection/selection outcome in PlanDecisionTrace,
// and executes only when sound, budget-feasible, and strictly cheaper than the
// general path.
[[nodiscard]] StatusOr<std::optional<Relation>>
EvaluateAndExecuteModularAggJoin(
    TransactionContext& context, const ModularAggJoinQuery& query,
    const ModularAggJoinCostParams& params = DefaultModularAggJoinCostParams());

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_MODULAR_AGG_JOINS_HPP
