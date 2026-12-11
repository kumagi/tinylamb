/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_RPT_TRANSFER_GRAPH_HPP
#define TINYLAMB_EXECUTOR_DETAIL_RPT_TRANSFER_GRAPH_HPP

#include <cstddef>
#include <cstdint>
#include <vector>

#include "common/constants.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

enum class RptTransferDirection : uint8_t {
  kForward = 0,
  kBackward = 1,
};

struct RptGraphNode {
  size_t est_rows{0};
  bool has_selective_pred{false};
  bool eligible_src{true};
  bool eligible_dst{true};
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
};

struct RptGraphSolveOptions {
  // Cap estimated rows for a standalone (non-piggyback) Forward pre-scan.
  size_t max_standalone_src_rows{262144};
  // Minimum estimated dst/src row ratio required for an unselective source to
  // trigger a Forward pre-scan.
  size_t min_reduction_ratio{2};
  // Upper bound on emitted edges (Forward + Backward) per join component.
  size_t max_edges_per_component{16};
  // Enable Backward pass (top-down from LargestRoot to child nodes).
  bool enable_backward{true};
  // Cap estimated rows of a Backward transfer source scan.
  size_t max_backward_src_rows{262144};
  // Minimum estimated rows of a Backward transfer destination node.
  size_t min_backward_dst_rows{1024};
};

struct RptGraphSolveResult {
  size_t root_node{0};
  // Ordered [Forward bottom-up..., Backward top-down...] for topological
  // execution.
  std::vector<RptSolvedEdge> edges;
  size_t edges_pruned_unselective{0};
  size_t forward_edges{0};
  size_t backward_edges{0};
};

// Pure graph-level Robust Predicate Transfer (RPT) solver shared by both
// PipelineLowering (physical Plan trees) and RelationalExecutor (BuildInput).
//
// Selects LargestRoot, builds a deterministic BFS spanning tree (breaking any
// cycles safely), emits bottom-up Forward edges, optionally emits top-down
// Backward edges with No-Echo filtering, and promotes Forward inputs of any
// Backward source to standalone execution.
[[nodiscard]] RptGraphSolveResult SolveRptTransferGraph(
    const std::vector<RptGraphNode>& nodes,
    const std::vector<RptGraphEdge>& edges,
    const RptGraphSolveOptions& options = {});

}  // namespace tinylamb
#endif  // TINYLAMB_EXECUTOR_DETAIL_RPT_TRANSFER_GRAPH_HPP
