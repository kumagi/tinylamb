/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_RELATIONAL_REVENUE_RUNS_HPP
#define TINYLAMB_EXECUTOR_RELATIONAL_REVENUE_RUNS_HPP

namespace tinylamb {
struct PipelineGraph;
class TransactionContext;
class SelectStatement;
namespace relational_detail {
void PlanPartitionedRevenueTopN(TransactionContext& context,
                                const SelectStatement& statement,
                                PipelineGraph& graph);
}  // namespace relational_detail
}  // namespace tinylamb
#endif
