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
// Bind a frontend source as an instruction, before attaching plan parents.
[[nodiscard]] Plan BindHighLeaf(HighProgram::Node leaf);
// Compose frontend instructions with a producer before assigning SSA IDs.
[[nodiscard]] Plan BindHighTail(Plan input, HighProgram::Tail tail);
[[nodiscard]] HighScan ImportScan(const PlanBase& plan);
[[nodiscard]] HighProgram ImportHigh(const Plan& root,
                                     HighProgram::Tail tail = {},
                                     const HighBinder& binder = {});
}  // namespace tinylamb
#endif
