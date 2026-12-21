/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_SEARCH_CTE_DAG_HPP
#define TINYLAMB_PLAN_SEARCH_CTE_DAG_HPP

#include <algorithm>
#include <cstddef>
#include <string>
#include <vector>

namespace tinylamb::cascades {

inline constexpr size_t kMaxMemoLeavesForInline = 63;

struct CteCostProfile {
  std::string name;
  size_t ref_count{0};
  bool is_recursive{false};
  bool is_volatile{false};
  double base_compute_cost{0.0};
  double output_rows{0.0};
  double avg_row_bytes{64.0};
  // Estimated filter selectivities pushed into each reference if inlined.
  std::vector<double> per_ref_pushdown_sel{};
  // Total Memo leaf count if this CTE is inlined across all references; 0
  // skips the Wave E RelBitSet guard (wave_d_design.md §4.2 item 11).
  size_t inlined_total_leaves{0};
};

struct CteDecision {
  bool materialize{false};
  double inline_cost{0.0};
  double materialize_cost{0.0};
};

// Cost-based decision for CTE inlining vs shared materialization (Phase 5D).
// Accounts for:
//   - Mandatory materialization for recursive, volatile, or >63-leaf CTEs.
//   - Single-reference non-recursive CTEs always inline (zero duplication).
//   - Multi-reference CTEs compare `compute + write + K * read` against
//     `sum_i(compute * pushdown_benefit(sel_i))`.
[[nodiscard]] inline CteDecision DecideCteMaterialization(
    const CteCostProfile& cte) noexcept {
  CteDecision d;
  if (cte.is_recursive || cte.is_volatile ||
      cte.inlined_total_leaves > kMaxMemoLeavesForInline) {
    d.materialize = true;
    return d;
  }
  if (cte.ref_count <= 1) {
    d.materialize = false;
    d.inline_cost = cte.base_compute_cost;
    return d;
  }
  const double width_factor = std::max(1.0, cte.avg_row_bytes / 64.0);
  const double write_cost = cte.output_rows * 0.5 * width_factor;
  const double read_cost = cte.output_rows * 0.25 * width_factor;
  d.materialize_cost = cte.base_compute_cost + write_cost +
                       static_cast<double>(cte.ref_count) * read_cost;

  double inline_total = 0.0;
  for (size_t i = 0; i < cte.ref_count; ++i) {
    const double sel = i < cte.per_ref_pushdown_sel.size()
                           ? std::clamp(cte.per_ref_pushdown_sel[i], 0.01, 1.0)
                           : 1.0;
    // Pushing a selective predicate reduces downstream work proportionally,
    // with a 0.15 floor for base scan/index lookup overhead.
    const double factor = std::max(0.15, sel);
    inline_total += cte.base_compute_cost * factor;
  }
  d.inline_cost = inline_total;
  d.materialize = d.materialize_cost < d.inline_cost;
  return d;
}

}  // namespace tinylamb::cascades

#endif  // TINYLAMB_PLAN_SEARCH_CTE_DAG_HPP
