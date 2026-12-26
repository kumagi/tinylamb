/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_COST_MODEL_HPP
#define TINYLAMB_EXECUTOR_DETAIL_COST_MODEL_HPP

#include <algorithm>
#include <cmath>
#include <cstddef>

namespace tinylamb::cost_model {

// Canonical two-component cost shared between plan/ (Cascades) and
// executor/ (LambIR), aligned with docs/ir/75-distributed.md time-equivalent
// units so local and distributed exchange costs compare on one scale.
struct PlanCost {
  double startup{0.0};
  double total{0.0};
  double cpu{0.0};
  double seq_io{0.0};
  double rand_io{0.0};
  double mem_bw{0.0};
  double spill_io{0.0};

  [[nodiscard]] bool IsFinite() const noexcept {
    return std::isfinite(startup) && std::isfinite(total);
  }

  [[nodiscard]] double ScoreForLimit(double fraction) const noexcept {
    const double f = std::clamp(fraction, 0.0, 1.0);
    return startup + f * std::max(0.0, total - startup);
  }

  // Adds two independent costs component-wise (including `startup`). Do NOT use
  // operator+= to stack a blocking operator on top of a child; use
  // CombineBlocking() / CombinePipelined() instead.
  PlanCost& operator+=(const PlanCost& rhs) noexcept {
    startup += rhs.startup;
    total += rhs.total;
    cpu += rhs.cpu;
    seq_io += rhs.seq_io;
    rand_io += rhs.rand_io;
    mem_bw += rhs.mem_bw;
    spill_io += rhs.spill_io;
    return *this;
  }

  [[nodiscard]] friend PlanCost operator+(PlanCost lhs,
                                          const PlanCost& rhs) noexcept {
    lhs += rhs;
    return lhs;
  }
};

// Combines a streaming/pipelined operator (Filter, Project, Limit, IndexScan,
// MergeJoin) with its child: the first output row waits only for child startup
// plus local startup. Preserves non-finite totals (e.g. NaN) instead of
// clamping them away.
[[nodiscard]] inline PlanCost CombinePipelined(const PlanCost& child,
                                               const PlanCost& local) noexcept {
  PlanCost out = child + local;
  if (std::isfinite(out.total) && std::isfinite(out.startup) &&
      out.total < out.startup) {
    out.total = out.startup;
  }
  return out;
}

// Combines a unary blocking operator (Sort, HashAgg, Window, Distinct) with its
// child: no output row can be emitted until `build_child` completes and
// `build_local` finishes materializing/sorting/aggregating it.
[[nodiscard]] inline PlanCost CombineBlocking(
    const PlanCost& build_child, const PlanCost& build_local) noexcept {
  PlanCost out = build_child + build_local;
  out.startup = build_child.total + build_local.total;
  out.total = out.startup;
  return out;
}

// Combines a binary build-then-probe blocking operator (e.g. HashJoin): the
// first output row waits for the full build side (`build_child.total +
// build_local.total`) plus probe startup (`probe_child.startup +
// probe_local.startup`), while remaining probe work streams.
[[nodiscard]] inline PlanCost CombineBlocking(
    const PlanCost& build_child, const PlanCost& build_local,
    const PlanCost& probe_child, const PlanCost& probe_local = {}) noexcept {
  PlanCost out = build_child + build_local + probe_child + probe_local;
  out.startup = build_child.total + build_local.total + probe_child.startup +
                probe_local.startup;
  const double raw_total = build_child.total + build_local.total +
                           probe_child.total + probe_local.total;
  out.total = (std::isfinite(raw_total) && std::isfinite(out.startup) &&
               raw_total < out.startup)
                  ? out.startup
                  : raw_total;
  return out;
}

// Single-unit calibrated baseline weights (1.0 == 1 sequential row L1-scan
// unit, aligned with docs/ir/75-distributed.md time-equivalent units).
// Per-row factors (seq_row_scan, tlcs_column_decode, random_heap_fetch,
// hash_build_row, hash_probe_row, sort_compare, expr_eval_unit) and per-byte
// factors (spill_byte_factor) all convert their respective work counts
// directly into this same sequential-row-scan unit so CPU, I/O, memory, and
// spill components add without implicit rescaling.
struct Weights {
  double seq_row_scan{1.0};
  double tlcs_column_decode{0.35};
  double random_heap_fetch{4.0};
  double hash_build_row{1.5};
  double hash_probe_row{1.0};
  double sort_compare{0.25};
  // Calibrated for Zstd-compressed sequential spill chunk streams (~2x
  // compression over uncompressed row bytes).
  double spill_byte_factor{0.04};
  double expr_eval_unit{0.05};
  double limit_pass_through{0.01};
};

inline constexpr Weights kDefaultWeights{};

// Parallel speedup factor with bounded Amdahl serial overhead (no hardcoded
// 0.75 cap).
[[nodiscard]] inline double ParallelSpeedup(size_t dop,
                                            double parallel_fraction = 0.92) {
  if (dop <= 1) {
    return 1.0;
  }
  const double f = std::clamp(parallel_fraction, 0.0, 1.0);
  return 1.0 / ((1.0 - f) + (f / static_cast<double>(dop)));
}

// Hellerstein-Stonebraker rank for NoThrow predicate ordering:
// lower rank executes earlier.
[[nodiscard]] inline double PredicateRank(double eval_cost,
                                          double selectivity) noexcept {
  const double rej = std::max(1e-6, 1.0 - std::clamp(selectivity, 0.0, 1.0));
  return std::max(0.0, eval_cost) / rej;
}

}  // namespace tinylamb::cost_model

#endif  // TINYLAMB_EXECUTOR_DETAIL_COST_MODEL_HPP
