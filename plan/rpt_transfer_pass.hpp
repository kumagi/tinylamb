/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_RPT_TRANSFER_PASS_HPP
#define TINYLAMB_PLAN_RPT_TRANSFER_PASS_HPP

#include <cstddef>
#include <cstdint>
#include <vector>

#include "common/constants.hpp"
#include "executor/detail/rpt_transfer_graph.hpp"
#include "plan/plan.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

class ProductPlan;

// One directed predicate transfer edge (Forward or Backward) produced by the
// post-Cascades Robust Predicate Transfer (RPT) pass.
//
// Soundness contract: `src_subtree` and `dst_leaf` belong to the same INNER /
// SEMI equi-join component on non-null-safe equality keys `src_key_slots ==
// dst_key_slots`. Any row in `dst_leaf` whose key is absent from `src_subtree`
// cannot survive the join component, so a sound runtime filter built from
// `src_subtree` may safely prune `dst_leaf` before join probing or building.
struct RptTransferEdge {
  // Pure streaming scan (+ optional SelectionPlan / RelationRenamePlan) subtree
  // that produces the filter keys.
  Plan src_subtree;
  const PlanBase* src_leaf{nullptr};
  std::vector<slot_t> src_key_slots;
  const PlanBase* dst_leaf{nullptr};
  std::vector<slot_t> dst_key_slots;
  std::vector<ValueType> key_types;
  // Optional existing hash join whose build side matches `src_subtree` (when
  // non-null, PipelineLowering may piggyback on that join's build sink instead
  // of scanning `src_subtree` separately). Always nullptr for Backward edges.
  const ProductPlan* producer_join{nullptr};
  bool producer_builds_left{false};
  size_t src_est_rows{0};
  size_t dst_est_rows{0};
  uint32_t hop_depth{1};
  RptTransferDirection direction{RptTransferDirection::kForward};
};

struct RptTransferPlan {
  // Edges ordered per component as [Forward bottom-up..., Backward top-down...]
  // so multi-hop snowflake chains and Backward passes execute in strict
  // topological order.
  std::vector<RptTransferEdge> edges;
  size_t components_analyzed{0};
  size_t edges_pruned_unselective{0};
  size_t forward_edges{0};
  size_t backward_edges{0};

  [[nodiscard]] bool empty() const noexcept { return edges.empty(); }
};

struct RptTransferOptions {
  // Cap estimated rows for a standalone (non-piggyback) Forward pre-scan so
  // RPT never pays a large double scan before Row-ID bitmask caching.
  size_t max_standalone_src_rows{262144};
  // Minimum estimated dst/src row ratio required for an unselective source to
  // trigger a standalone Forward pre-scan.
  size_t min_reduction_ratio{2};
  // Upper bound on emitted edges (Forward + Backward) per join component.
  size_t max_edges_per_component{16};
  // Enable Phase 2 Backward pass (top-down from LargestRoot to dimensions).
  bool enable_backward{true};
  // Cap estimated rows of a Backward transfer source scan.
  size_t max_backward_src_rows{262144};
  // Minimum estimated rows of a Backward transfer destination table so tiny
  // dimension tables do not incur an unnecessary backward transfer scan.
  size_t min_backward_dst_rows{1024};
};

// Post-Cascades physical pass: extracts maximal acyclic INNER/SEMI join
// components from `root`, selects a single LargestRoot per component, and
// emits bottom-up Forward edges followed by optional top-down Backward edges.
[[nodiscard]] RptTransferPlan ExtractRptForwardPlan(
    const Plan& root, const RptTransferOptions& options = {});

}  // namespace tinylamb
#endif  // TINYLAMB_PLAN_RPT_TRANSFER_PASS_HPP
