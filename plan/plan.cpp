/** Copyright 2024 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "plan/plan.hpp"

#include <algorithm>
#include <cstddef>
#include <ostream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "expression/function_call_expression.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {

void PlanBase::Explain(std::ostream& o, int indent) const {
  const PlanExplainInfo& info = ExplainInfo();
  if (info.rule_name.empty() && info.physical_operator.empty() &&
      info.required_properties.empty() && info.provided_properties.empty() &&
      info.applied_rules.empty() && info.fallback_reason.empty()) {
    Dump(o, indent);
    return;
  }
  std::ostringstream rendered;
  Dump(rendered, indent);
  std::string plan = rendered.str();
  while (!plan.empty() && plan.back() == '\n') {
    plan.pop_back();
  }
  o << plan;
  const std::string pad(static_cast<size_t>(std::max(indent, 0)), ' ');
  o << "\n"
    << pad << "Rule: " << info.rule_name << "\n"
    << pad << "Physical operator: " << info.physical_operator << "\n"
    << pad << "Required properties: " << info.required_properties << "\n"
    << pad << "Provided properties: " << info.provided_properties;
  if (!info.applied_rules.empty()) {
    o << "\n" << pad << "Applied rules: " << info.applied_rules;
  }
  if (info.rule_name != "relational_ir") {
    o << "\n" << pad << "Estimated rows: rows~" << EmitRowCount();
  }
  if (info.local_cost.has_value() || info.cumulative_cost.has_value()) {
    o << "\n" << pad << "Cost:";
    if (info.local_cost.has_value()) {
      o << " local=" << *info.local_cost;
    }
    if (info.cumulative_cost.has_value()) {
      o << " cumulative=" << *info.cumulative_cost;
    }
  }
  if (info.memo_groups.has_value() || info.consumed_steps.has_value()) {
    o << "\n" << pad << "Search:";
    if (info.memo_groups.has_value()) {
      o << " groups=" << *info.memo_groups;
    }
    if (info.pruned_branches.has_value()) {
      o << " pruned=" << *info.pruned_branches;
    }
    if (info.consumed_steps.has_value()) {
      o << " steps=" << *info.consumed_steps;
    }
    if (info.step_budget.has_value()) {
      o << "/" << *info.step_budget;
    }
    if (info.query_complexity_score.has_value()) {
      o << " complexity=" << *info.query_complexity_score;
    }
    if (!info.truncation_reason.empty()) {
      o << " truncated=" << info.truncation_reason;
    }
  }
  if (!info.fallback_reason.empty()) {
    o << "\n" << pad << "Optimizer fallback: " << info.fallback_reason;
  }
}

std::ostream& operator<<(std::ostream& o, const PlanBase& p) {
  p.Dump(o, 0);
  return o;
}

namespace plan_detail {

TableStatistics MakeSchemaStats(const Schema& schema, size_t rows) {
  std::vector<ColumnStats> cols;
  cols.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    cols.emplace_back(schema.GetColumn(i).Type());
  }
  TableStatistics stats(schema);
  stats.Assign(rows, std::move(cols));
  return stats;
}

const ExpressionBase* UnwrapCollateKey(const Expression& expr) {
  if (expr && expr->Type() == TypeTag::kFunctionCallExp) {
    const auto& fn = expr->AsFunctionCallExpression();
    if (fn.FuncName() == "collate" && !fn.Args().empty() && fn.Args()[0]) {
      return fn.Args()[0].get();
    }
  }
  return expr.get();
}

}  // namespace plan_detail

}  // namespace tinylamb
