/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
#include "sort_distinct_plan.hpp"

#include <cstddef>
#include <ostream>
#include <string>

#include "common/constants.hpp"
#include "plan/distinct_plan.hpp"

namespace tinylamb {

SortDistinctPlan::SortDistinctPlan(Plan child, bool order_proven_by_planner)
    : child_(std::move(child)),
      stats_(EstimateDistinctPlanStats(child_)),
      order_proven_by_planner_(order_proven_by_planner) {}

void SortDistinctPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(indent > 0 ? static_cast<size_t>(indent) : size_t{0})
         << "SortDistinct\n";
  DumpChild(output, *child_, indent + 2);
}

std::string SortDistinctPlan::ToString() const { return "SortDistinct"; }

}  // namespace tinylamb
