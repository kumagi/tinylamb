/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_RPT_TRANSFER_GRAPH_HPP
#define TINYLAMB_EXECUTOR_DETAIL_RPT_TRANSFER_GRAPH_HPP

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"

namespace tinylamb {

// Single source of truth for the upper byte cap of a single RPT / runtime
// Bloom filter, shared by the planner's FPR/saturation gate and runtime filter
// builders (further bounded at runtime by the operator's live budget).
inline constexpr size_t kMaxRptBloomBytes = size_t{4} << 20;

// Minimum byte size of a runtime Bloom filter (one 64-byte split block).
inline constexpr size_t kMinRptBloomBytes = 64;

// Returns the largest power of two in [kMinRptBloomBytes, kMaxRptBloomBytes]
// not exceeding `budget_bytes`, or 0 when `budget_bytes` cannot hold one block.
// Unbounded callers must pass `kMaxRptBloomBytes` explicitly rather than 0.
[[nodiscard]] constexpr size_t ClampRptBloomBudgetBytes(
    size_t budget_bytes) noexcept {
  const size_t cap = std::min(kMaxRptBloomBytes, budget_bytes);
  return cap >= kMinRptBloomBytes ? std::bit_floor(cap) : 0;
}

enum class RptTransferDirection : uint8_t {
  kForward = 0,
  kBackward = 1,
  kCycle = 2,
};

struct RptGraphNode {
  size_t est_rows{0};
  bool has_selective_pred{false};
  bool eligible_src{true};
  bool eligible_dst{true};
  size_t est_ndv{0};  // 0 = unknown (falls back to est_rows)
};

struct RptGraphEdge {
  size_t u{0};
  size_t v{0};
  std::vector<slot_t> u_slots;
  std::vector<slot_t> v_slots;
  std::vector<ValueType> key_types;
  // Optional metadata for physical-plan piggybacking (PipelineLowering).
  bool can_piggyback_u_to_v{false};
  bool can_piggyback_v_to_u{false};
  bool covered_by_existing_df_u_to_v{false};
  bool covered_by_existing_df_v_to_u{false};
  // Directional transfer permissions (e.g. LEFT OUTER allows u->v only).
  bool allow_u_to_v{true};
  bool allow_v_to_u{true};
  // Optional key-column NDV estimates (0 = unknown; falls back to node NDV).
  size_t u_est_ndv{0};
  size_t v_est_ndv{0};
  // Optional half-open DFS leaf-index range [begin, end) of the single build
  // subtree that produces this join's existing native dynamic filter (empty
  // when begin >= end). Applies only to the direction whose source leaf lies
  // inside [begin, end), letting the solver skip redundant standalone
  // transfers when a bushy build side's native DF already incorporates all
  // transitive forward-pruning descendants of the source leaf.
  size_t df_build_begin{0};
  size_t df_build_end{0};
};

struct RptSolvedEdge {
  size_t src_node{0};
  size_t dst_node{0};
  size_t graph_edge_idx{0};
  bool u_is_src{true};
  std::vector<slot_t> src_key_slots;
  std::vector<slot_t> dst_key_slots;
  std::vector<ValueType> key_types;
  bool piggyback{false};
  size_t src_est_rows{0};
  size_t dst_est_rows{0};
  uint32_t hop_depth{1};
  RptTransferDirection direction{RptTransferDirection::kForward};
  bool full_reducer{false};
};

struct RptGraphSolveOptions {
  // Optional legacy upper cap for standalone Forward source rows (0 = disabled;
  // standalone gating uses cost/NDV + `bloom_budget_bytes`).
  size_t max_standalone_src_rows{0};
  // Minimum estimated dst/src row ratio required for an unselective source to
  // trigger a Forward pre-scan when NDV is unavailable.
  size_t min_reduction_ratio{2};
  // Upper bound on emitted edges (Forward + Backward + Cycle) per join
  // component (planning-time guard).
  size_t max_edges_per_component{16};
  // Enable Backward pass (top-down from component root to child nodes).
  bool enable_backward{true};
  // Optional legacy upper cap for Backward source rows (0 = disabled;
  // standalone gating uses cost/NDV + `bloom_budget_bytes`).
  size_t max_backward_src_rows{0};
  // Minimum estimated rows of a Backward transfer destination node.
  size_t min_backward_dst_rows{1024};
  // Filter memory budget in bytes for rejecting standalone transfers whose
  // split-block Bloom filter would saturate (FPR > `max_bloom_fpr`).
  // 0 disables the budget saturation gate.
  size_t bloom_budget_bytes{kMaxRptBloomBytes};
  // Maximum estimated Bloom FPR before suppressing a standalone transfer.
  double max_bloom_fpr{0.5};
  // Cost multiplier comparing standalone source scan rows against expected
  // destination rows eliminated when both source and destination NDVs are
  // known.
  double standalone_scan_cost_factor{1.0};
  // Enable cycle-closing 2nd pass over unvisited non-tree edges after MST
  // Forward and Backward passes.
  bool enable_cycle_pass{true};
  // Minimum expected fractional reduction (1 - pass_rate) for a cycle-closing
  // edge when both NDVs are known.
  double min_cycle_reduction{0.25};
  // Minimum dst/src row ratio for a cycle-closing edge when NDV is unknown.
  size_t min_cycle_reduction_ratio{2};
  // Enable exact 2-pass Yannakakis+ full reducer on acyclic multi-hop
  // components when cost-selected over standard RPT+ / unreduced binary joins.
  bool enable_full_reducer{true};
};

struct RptGraphSolveResult {
  // Ordered per component as [Forward bottom-up..., Backward top-down...,
  // Cycle-closing 2nd pass...] for topological execution.
  std::vector<RptSolvedEdge> edges;
  size_t edges_pruned_unselective{0};
  size_t forward_edges{0};
  size_t backward_edges{0};
  size_t cycle_edges{0};
  size_t full_reducer_components{0};
};

// Pure graph-level Robust Predicate Transfer (RPT) solver shared by
// PipelineLowering.
[[nodiscard]] RptGraphSolveResult SolveRptTransferGraph(
    const std::vector<RptGraphNode>& nodes,
    const std::vector<RptGraphEdge>& edges,
    const RptGraphSolveOptions& options = {});

}  // namespace tinylamb
#endif  // TINYLAMB_EXECUTOR_DETAIL_RPT_TRANSFER_GRAPH_HPP
