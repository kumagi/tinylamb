/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_STATS_EXTENDED_STATS_HPP
#define TINYLAMB_TABLE_STATS_EXTENDED_STATS_HPP

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace tinylamb::stats {

// Multi-column extended statistics (Phase 6A):
// captures functional dependency strength P(b | a) in [0, 1] and joint NDV
// across a column set (e.g. from CREATE STATISTICS or auto-detected join keys).
struct FunctionalDependencyStat {
  std::vector<size_t> determinant_cols;
  size_t dependent_col{0};
  double degree{0.0};  // 1.0 == exact FD, 0.0 == independent
};

struct ExtendedStats {
  std::string name;
  std::vector<size_t> columns;
  uint64_t joint_ndv{0};
  std::vector<FunctionalDependencyStat> dependencies;

  // Combines individual column selectivities s_a, s_b under functional
  // dependency degree d in [0, 1]:
  //   P(A ∧ B) = s_a * (d + (1 - d) * s_b)
  // At d = 1.0 (exact FD a -> b), P(A ∧ B) = s_a (no double counting).
  // At d = 0.0 (independent), P(A ∧ B) = s_a * s_b.
  [[nodiscard]] static double CombineWithDependency(double sel_det,
                                                    double sel_dep,
                                                    double degree) noexcept {
    const double a = std::clamp(sel_det, 0.0, 1.0);
    const double b = std::clamp(sel_dep, 0.0, 1.0);
    const double d = std::clamp(degree, 0.0, 1.0);
    return std::clamp(a * (d + (1.0 - d) * b), 0.0, std::min(a, b));
  }

  // CS2 (Correlated Sampling) Horvitz-Thompson join estimator:
  // Given a sample of size `sample_rows` drawn with probability `p_sample`,
  // and `sample_matches` observed matches on the sampled keys, returns the
  // unbiased Horvitz-Thompson estimate clamped to [0, max_rows].
  [[nodiscard]] static double EstimateCs2JoinMatches(double sample_matches,
                                                     double p_left,
                                                     double p_right,
                                                     double max_rows) noexcept {
    if (sample_matches <= 0.0 || p_left <= 0.0 || p_right <= 0.0) {
      return 0.0;
    }
    // Under correlated key hashing (same hash threshold p = min(p_left,
    // p_right)), a matching key pair survives both samples with probability p.
    const double p_joint =
        std::min(std::clamp(p_left, 1e-9, 1.0), std::clamp(p_right, 1e-9, 1.0));
    return std::clamp(sample_matches / p_joint, 0.0, std::max(0.0, max_rows));
  }
};

}  // namespace tinylamb::stats

#endif  // TINYLAMB_TABLE_STATS_EXTENDED_STATS_HPP
