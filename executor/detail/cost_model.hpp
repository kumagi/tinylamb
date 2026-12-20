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
  double net_io{0.0};

  [[nodiscard]] bool IsFinite() const noexcept {
    return std::isfinite(startup) && std::isfinite(total);
  }

  [[nodiscard]] double ScoreForLimit(double fraction) const noexcept {
    const double f = std::clamp(fraction, 0.0, 1.0);
    return startup + f * std::max(0.0, total - startup);
  }

  PlanCost& operator+=(const PlanCost& rhs) noexcept {
    startup += rhs.startup;
    total += rhs.total;
    cpu += rhs.cpu;
    seq_io += rhs.seq_io;
    rand_io += rhs.rand_io;
    mem_bw += rhs.mem_bw;
    spill_io += rhs.spill_io;
    net_io += rhs.net_io;
    return *this;
  }

  [[nodiscard]] friend PlanCost operator+(PlanCost lhs,
                                          const PlanCost& rhs) noexcept {
    lhs += rhs;
    return lhs;
  }
};

// Calibrated baseline weights (1.0 == 1 sequential row scan unit).
struct Weights {
  double seq_row_scan{1.0};
  double tlcs_column_decode{0.35};
  double random_heap_fetch{4.0};
  double hash_build_row{1.5};
  double hash_probe_row{1.0};
  double sort_compare{0.25};
  double spill_byte_factor{0.08};
  double network_byte_factor{0.15};
  double expr_eval_unit{0.05};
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
