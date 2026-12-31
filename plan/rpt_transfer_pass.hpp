/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_RPT_TRANSFER_PASS_HPP
#define TINYLAMB_PLAN_RPT_TRANSFER_PASS_HPP

#include <cstddef>
#include <cstdint>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"
#include "executor/detail/rpt_transfer_graph.hpp"

namespace tinylamb {

class Column;
class HighProgram;

struct RptTransferEdge {
  // Instruction index in the same verified program. All other identities
  // refer to runtime resources, never optimizer objects.
  size_t src_subtree{};
  uint64_t src_leaf{};
  std::vector<slot_t> src_key_slots;
  uint64_t dst_leaf{};
  std::vector<slot_t> dst_key_slots;
  std::vector<ValueType> key_types;
  // Nonzero when piggybacking on a hash join's build sink (forward or
  // backward).
  uint64_t producer_join{};
  bool producer_builds_left{false};
  size_t src_est_rows{0};
  size_t dst_est_rows{0};
  uint32_t hop_depth{1};
  RptTransferDirection direction{RptTransferDirection::kForward};
  bool full_reducer{false};
};

struct RptTransferPlan {
  std::vector<RptTransferEdge> edges;
  size_t components_analyzed{0};
  size_t edges_pruned_unselective{0};
  size_t forward_edges{0};
  size_t backward_edges{0};
  size_t cycle_edges{0};
  size_t full_reducer_components{0};

  [[nodiscard]] bool empty() const noexcept { return edges.empty(); }
};

struct RptTransferOptions {
  // Optional legacy upper caps (0 = disabled; gated by cost/NDV + budget).
  size_t max_standalone_src_rows{0};
  size_t min_reduction_ratio{2};
  size_t max_edges_per_component{16};
  bool enable_backward{true};
  size_t max_backward_src_rows{0};
  size_t min_backward_dst_rows{1024};
  size_t bloom_budget_bytes{kMaxRptBloomBytes};
  double max_bloom_fpr{0.5};
  double standalone_scan_cost_factor{1.0};
  bool enable_cycle_pass{true};
  double min_cycle_reduction{0.25};
  size_t min_cycle_reduction_ratio{2};
  // Extended key types verified safe for `OocTransferFilterBuildSink` (DOUBLE
  // with -0.0/+0.0 folding and NaN exclusion, BYTES, und:ci VARCHAR,
  // TIMESTAMP, DATETIME, INTERVAL; NUMERIC, UINT64, JSON, VECTOR excluded) are
  // enabled by default.
  bool allow_extended_key_types{true};
  bool enable_full_reducer{true};
};

// Returns true iff `col` is verified safe for RPT key transfer (signed INT64,
// DATE, TIME, DOUBLE with -0.0/+0.0 folding and NaN exclusion, BYTES, plain
// VARCHAR incl. und:ci, TIMESTAMP, DATETIME, INTERVAL; excludes NUMERIC,
// UINT64, JSON, and VECTOR).
[[nodiscard]] bool IsTransferableKeyType(const Column& col) noexcept;

// Returns true iff the native HashJoin DF piggyback sink supports `col`
// directly (signed INT64, DATE, TIME, binary VARCHAR).
[[nodiscard]] bool SupportsTransferKeyType(const Column& col) noexcept;

[[nodiscard]] RptTransferPlan ExtractRptForwardPlan(
    const HighProgram& program, const RptTransferOptions& options = {});

}  // namespace tinylamb
#endif  // TINYLAMB_PLAN_RPT_TRANSFER_PASS_HPP
