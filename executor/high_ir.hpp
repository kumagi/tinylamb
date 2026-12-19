/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_HIGH_IR_HPP
#define TINYLAMB_EXECUTOR_HIGH_IR_HPP

#include <functional>
#include <vector>

#include "executor/detail/high_program.hpp"
#include "plan/plan.hpp"

namespace tinylamb {

// The binder expands a front-end operation into unary instructions before
// liveness analysis. No binder or optimizer object is needed by the backend.
using HighBinder = std::function<HighProgram::Tail(const Plan&)>;
// Import the producer now, keeping only a typed input and its facts for the
// parent optimizer. All inputs share the parent's final SSA and use analysis.
[[nodiscard]] Plan BindHighInput(const Plan& producer, HighProgram::Tail tail,
                                 const HighBinder& binder = {});
[[nodiscard]] HighScan ImportScan(const PlanBase& plan);
[[nodiscard]] HighProgram ImportHigh(
    const Plan& root, HighProgram::Tail tail = {},
    const HighBinder& binder = {},
    LambBinding binding = LambBinding::kReusable);
}  // namespace tinylamb
#endif
