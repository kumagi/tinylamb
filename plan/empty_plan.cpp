/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
#include "empty_plan.hpp"

#include <cstddef>
#include <ostream>
#include <string>
#include <utility>

#include "common/constants.hpp"
#include "plan/plan.hpp"

namespace tinylamb {

namespace {
Plan RequireChild(Plan child) {
  CHECK_MSG(child != nullptr, "EmptyPlan requires a non-null child");
  return child;
}
}  // namespace

EmptyPlan::EmptyPlan(Plan child)
    : child_(RequireChild(std::move(child))), stats_(child_->GetSchema()) {}

EmptyPlan::EmptyPlan(Schema schema)
    : schema_(std::move(schema)), stats_(schema_) {}

// EmitExecutor lives in the relational factory
// (executor/relational_factory.cpp).

void EmptyPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(static_cast<size_t>(indent))
    << "EmptyResult (estimated rows: 0)\n";
}

std::string EmptyPlan::ToString() const { return "EmptyResult"; }

}  // namespace tinylamb
