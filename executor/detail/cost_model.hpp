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

// Minimum per-row width (bytes) for hash-join memory, width-scaling, and spill
// estimates, matching `plan_detail::EstimatePlanRowBytes`'s default 64-byte
// floor and `kSortEstimatedRowBytes`.
inline constexpr double kMinHashJoinRowBytes = 64.0;

// Canonical per-row width scaling factor shared across Cascades, L1a, and L1b.
[[nodiscard]] inline double WidthScale(double row_bytes) noexcept {
  if (!(row_bytes > 128.0) || !std::isfinite(row_bytes)) {
    return 1.0;
  }
  return std::sqrt(row_bytes / 128.0);
}

// Returns true when a hash-join build side should run in partitioned hybrid
// mode under `mem_budget_bytes` (0 = unbounded) and `always_spill`, matching
// Cascades `ShouldUseHybridHashJoinForPlan` (build_bytes > mem_budget_bytes,
// with no ad-hoc 3/4 factor).
[[nodiscard]] inline bool ShouldUseHybridHashJoin(
    double build_rows, double build_row_bytes, double mem_budget_bytes,
    bool always_spill = false) noexcept {
  if (!(build_rows > 0.0)) {
    return false;
  }
  if (always_spill || !std::isfinite(build_rows)) {
    return true;
  }
  if (!(mem_budget_bytes > 0.0) || !std::isfinite(mem_budget_bytes)) {
    return false;
  }
  if (!std::isfinite(build_row_bytes)) {
    return !std::isnan(build_row_bytes);
  }
  const double rb = std::max(kMinHashJoinRowBytes, build_row_bytes);
  const double build_bytes = build_rows * rb;
  return !std::isfinite(build_bytes) || build_bytes > mem_budget_bytes;
}

// Estimates local hash-join build + probe + spill cost in canonical
// sequential-row-scan units using plain numeric inputs so `plan/`,
// `executor/detail/` (L1a), and `executor/` (L1b) share one formula without
// upward layering edges. Matches Cascades `JoinAlternatives` and DPhyp
// (`kDefaultWeights`, `WidthScale`, `ParallelSpeedup(dop, 0.88)` above 1024
// rows, explicit 1x per-stream build + proportional probe spill I/O, and
// `0.05 * build_rows` hybrid partitioning overhead).
[[nodiscard]] inline PlanCost EstimateHashJoinCost(
    double build_rows, double probe_rows, double build_row_bytes,
    double probe_row_bytes, double mem_budget_bytes, bool always_spill = false,
    size_t dop = 1, const Weights& weights = kDefaultWeights) noexcept {
  constexpr double kOverflowPenalty = 1e18;
  if (std::isnan(build_rows) || std::isnan(probe_rows) ||
      std::isnan(build_row_bytes) || std::isnan(probe_row_bytes)) {
    return {};
  }
  if ((build_rows > 0.0 && !std::isfinite(build_rows)) ||
      (probe_rows > 0.0 && !std::isfinite(probe_rows)) ||
      (build_rows > 0.0 && !std::isfinite(build_row_bytes)) ||
      (probe_rows > 0.0 && !std::isfinite(probe_row_bytes))) {
    return PlanCost{.startup = kOverflowPenalty,
                    .total = kOverflowPenalty,
                    .spill_io = kOverflowPenalty};
  }
  const double br = std::max(0.0, build_rows);
  const double pr = std::max(0.0, probe_rows);
  const double brb =
      std::max(kMinHashJoinRowBytes,
               std::isfinite(build_row_bytes) ? build_row_bytes : 0.0);
  const double prb =
      std::max(kMinHashJoinRowBytes,
               std::isfinite(probe_row_bytes) ? probe_row_bytes : 0.0);
  const double b_scale = WidthScale(brb);
  const double p_scale = WidthScale(prb);
  const double dfac = (dop > 1 && (br + pr) >= 1024.0)
                          ? (1.0 / ParallelSpeedup(dop, 0.88))
                          : 1.0;
  const double build_cpu = br * weights.hash_build_row * dfac;
  const double probe_cpu = pr * weights.hash_probe_row * dfac;
  const double build_bw = br * weights.hash_build_row * (b_scale - 1.0) * dfac;
  const double probe_bw = pr * weights.hash_probe_row * (p_scale - 1.0) * dfac;

  const bool hybrid =
      ShouldUseHybridHashJoin(br, brb, mem_budget_bytes, always_spill);
  double hybrid_overhead = 0.0;
  double spill_io = 0.0;
  if (hybrid) {
    hybrid_overhead = br * 0.05;
    const double spill_factor = (std::isfinite(weights.spill_byte_factor) &&
                                 weights.spill_byte_factor > 0.0)
                                    ? weights.spill_byte_factor
                                    : 0.0;
    const double build_bytes = br * brb;
    const bool finite_budget =
        std::isfinite(mem_budget_bytes) && mem_budget_bytes > 0.0;
    if (!std::isfinite(build_bytes)) {
      spill_io = kOverflowPenalty;
    } else if (spill_factor > 0.0) {
      double passes = 0.0;
      if (finite_budget && build_bytes > mem_budget_bytes) {
        const double fan = std::clamp(mem_budget_bytes / 65536.0, 2.0, 32.0);
        passes = std::log(build_bytes / mem_budget_bytes) / std::log(fan);
      }
      // Under always_spill, every build and probe partition is forced out to
      // disk (continuous at build_bytes == mem_budget_bytes); otherwise only
      // the overflowing fraction spills, matching EstimateHashJoinSpillCost.
      const double spilled_bytes =
          always_spill ? build_bytes
                       : std::max(0.0, build_bytes - mem_budget_bytes);
      const double spill_frac =
          always_spill ? 1.0
                       : std::clamp(spilled_bytes / build_bytes, 0.0, 1.0);
      const double raw_spill = (spilled_bytes + (pr * prb * spill_frac)) *
                               (1.0 + passes) * spill_factor;
      spill_io = std::isfinite(raw_spill) ? raw_spill : kOverflowPenalty;
    }
  }

  const double cpu = build_cpu + probe_cpu + hybrid_overhead;
  const double mem_bw = build_bw + probe_bw;
  const double startup = build_cpu + build_bw + hybrid_overhead + spill_io;
  const double total = cpu + mem_bw + spill_io;
  if (!std::isfinite(total) || !std::isfinite(startup)) {
    return PlanCost{.startup = kOverflowPenalty,
                    .total = kOverflowPenalty,
                    .spill_io = kOverflowPenalty};
  }
  return PlanCost{.startup = startup,
                  .total = total,
                  .cpu = cpu,
                  .mem_bw = mem_bw,
                  .spill_io = spill_io};
}

}  // namespace tinylamb::cost_model

#endif  // TINYLAMB_EXECUTOR_DETAIL_COST_MODEL_HPP
