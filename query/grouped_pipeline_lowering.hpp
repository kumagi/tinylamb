/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_QUERY_GROUPED_PIPELINE_LOWERING_HPP
#define TINYLAMB_QUERY_GROUPED_PIPELINE_LOWERING_HPP

#include <functional>
#include <optional>
#include <string>

#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/expression.hpp"
#include "expression/statement.hpp"
#include "plan/plan.hpp"

namespace tinylamb {

// Lowers a grouped/aggregated SELECT over `core_plan` into an OOC
// PipelineGraph; returns nullopt for shapes requiring GroupByPlan/Relational.
[[nodiscard]] StatusOr<std::optional<PipelineGraph>>
TryLowerGroupedStatementToPipeline(
    const SelectStatement& select, const Plan& core_plan,
    TransactionContext& ctx,
    std::function<std::string()> explain_text_producer = {},
    const std::function<Expression(const Expression&)>& resolve_alias = {},
    bool capture_explain = false);

// Lowers a `PlanKind::kGroupBy` node onto `graph`/`out`; returns false without
// mutating either on bailout.
[[nodiscard]] StatusOr<bool> TryLowerGroupedPlanNode(
    const Plan& plan, TransactionContext& ctx,
    const CustomPlanLowerer& custom_hook, PipelineGraph* graph,
    LoweredStream* out);

[[nodiscard]] CustomPlanLowerer MakeGroupedPlanLowerer(
    CustomPlanLowerer fallback = {});

}  // namespace tinylamb

#endif  // TINYLAMB_QUERY_GROUPED_PIPELINE_LOWERING_HPP
