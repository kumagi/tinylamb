/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_RPT_TRANSFER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_RPT_TRANSFER_HPP

#include <cstddef>
#include <memory>
#include <optional>
#include <vector>

#include "common/constants.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/rpt_transfer_graph.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/expression.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
class SelectStatement;
class TransactionContext;
}  // namespace tinylamb

namespace tinylamb::relational_detail {

struct RelationalRptFilter {
  slot_t full_col{0};
  ValueType type{ValueType::kInt64};
  std::shared_ptr<const RuntimeFilterGroup> group;
  RptTransferDirection direction{RptTransferDirection::kForward};
};

struct RelationalRptTransferResult {
  // Per-source (indexed by statement.Sources()) runtime filters constructed by
  // RPT Forward (bottom-up) and Backward (top-down) passes.
  std::vector<std::vector<RelationalRptFilter>> filters_per_source;
  // Base-table relations scanned during RPT that can be moved directly into
  // BuildInput's `relations[i]` (with `loaded[i] = true`), eliminating double
  // scans. Entries are std::nullopt when not reusable.
  std::vector<std::optional<Relation>> reused_relations;
  // True when a sound RPT transfer scan produced 0 surviving keys, which
  // annihilates the entire inner-join component.
  bool empty_short_circuit{false};
  size_t forward_edges_executed{0};
  size_t backward_edges_executed{0};
};

// Builds a selectivity-ordered ScanRuntimeFilter binding from candidate RPT
// filters matching `proj`, skipping empty and dynamically bypassed filters.
ScanRuntimeFilter BuildScanBindingFromRptFilters(
    const std::vector<RelationalRptFilter>& filters,
    const std::vector<slot_t>& proj);

// Executes Robust Predicate Transfer (Forward + Backward) over the inner-join
// graph of `statement` before `BuildInput` materializes base tables.
// Respects `TINYLAMB_DISABLE_RPT` and `TINYLAMB_DISABLE_RPT_BACKWARD`.
StatusOr<RelationalRptTransferResult> RunRelationalRptTransfer(
    TransactionContext& context, const SelectStatement& statement,
    const Scope* outer, const CteMap& ctes,
    const std::vector<Relation>& relations,
    const std::vector<bool>& base_sources,
    const std::vector<bool>& deferred_derived, const std::vector<bool>& loaded,
    const std::vector<size_t>& estimated_rows,
    const std::vector<std::vector<slot_t>>& projections,
    const std::vector<bool>& can_reuse_source, bool allow_columnar_reuse,
    const std::vector<std::vector<Expression>>& local_predicates,
    const std::vector<PredicateInfo>& predicates,
    bool has_grouped_join_fusion = false);

}  // namespace tinylamb::relational_detail
#endif  // TINYLAMB_EXECUTOR_DETAIL_RELATIONAL_RPT_TRANSFER_HPP
