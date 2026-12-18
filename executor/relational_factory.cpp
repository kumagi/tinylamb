/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <memory>

#include "executor/pipeline_lowering.hpp"
#include "plan/plan.hpp"

namespace tinylamb {
Executor PlanBase::EmitExecutor(TransactionContext& ctx) const {
  // The importer copies the node and its operands before returning.
  const Plan alias(std::shared_ptr<PlanBase>{}, const_cast<PlanBase*>(this));
  PipelineLoweringOptions options;
  options.capture_explain = true;
  auto result = PipelineLowering::LowerToExecutor(alias, ctx, options);
  if (!result.HasValue()) return HighLowering::Failed(result.GetStatus());
  return result.MoveValue();
}
}  // namespace tinylamb
