/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_STATS_LP_BOUND_HPP
#define TINYLAMB_TABLE_STATS_LP_BOUND_HPP

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <optional>
#include <span>
#include <vector>

namespace tinylamb::stats {

// Degree-sequence norms for one join key of one relation.
// Only norms with `exact_upper == true` may be used as sound upper bounds
// (Phase 2A/6C invariant).
struct JoinKeyNorms {
  double l1{0.0};    // |R| (non-null count)
  double l2{0.0};    // ||deg||_2
  double linf{0.0};  // max_v deg(v)
  bool exact_upper{false};
};

// Multi-way LpBound upper bound for an equi-join chain / star on a shared key
// or binary join:
//   Binary join: min(|L|*linf(R), |R|*linf(L), ||deg_L||_2 * ||deg_R||_2)
//   K-way shared key: min_{i} (|R_i| * prod_{j!=i} linf(R_j)), also bounded by
//   Cauchy-Schwarz pairs when K == 2.
// Returns std::nullopt if any participating relation lacks exact_upper norms.
[[nodiscard]] inline std::optional<double> ComputeExactLpUpperBound(
    std::span<const JoinKeyNorms> rels) noexcept {
  if (rels.empty()) {
    return std::nullopt;
  }
  for (const auto& r : rels) {
    if (!r.exact_upper || !std::isfinite(r.l1) || r.l1 < 0.0) {
      return std::nullopt;
    }
    if (r.l1 == 0.0) {
      return 0.0;
    }
  }
  if (rels.size() == 1) {
    return rels[0].l1;
  }
  double best = std::numeric_limits<double>::infinity();
  // L1 * prod(Linf) bounds (exact Holder inequality with p=1, q=inf).
  for (size_t pivot = 0; pivot < rels.size(); ++pivot) {
    double bound = rels[pivot].l1;
    bool valid = true;
    for (size_t j = 0; j < rels.size(); ++j) {
      if (j == pivot) continue;
      if (!std::isfinite(rels[j].linf) || rels[j].linf <= 0.0) {
        valid = false;
        break;
      }
      bound *= rels[j].linf;
    }
    if (valid && std::isfinite(bound)) {
      best = std::min(best, bound);
    }
  }
  // L2 Cauchy-Schwarz bound for 2 relations (and pairwise lift with Linf for
  // K >= 2).
  if (rels.size() == 2 && std::isfinite(rels[0].l2) &&
      std::isfinite(rels[1].l2) && rels[0].l2 > 0.0 && rels[1].l2 > 0.0) {
    const double cs = rels[0].l2 * rels[1].l2;
    if (std::isfinite(cs)) {
      best = std::min(best, cs);
    }
  }
  return std::isfinite(best) ? std::optional<double>(best) : std::nullopt;
}

// Deterministic FactorJoin (Phase 6C): factorized single-table distribution
// multiplied by join-key degree bins (no ML/SPN, 100% deterministic).
struct FactorJoinBin {
  double key_ndv{1.0};
  double left_mass{0.0};
  double right_mass{0.0};
};

[[nodiscard]] inline double EstimateFactorJoin(
    std::span<const FactorJoinBin> bins) noexcept {
  double total = 0.0;
  for (const auto& b : bins) {
    if (b.left_mass <= 0.0 || b.right_mass <= 0.0) continue;
    total += (b.left_mass * b.right_mass) / std::max(1.0, b.key_ndv);
  }
  return total;
}

}  // namespace tinylamb::stats

#endif  // TINYLAMB_TABLE_STATS_LP_BOUND_HPP
