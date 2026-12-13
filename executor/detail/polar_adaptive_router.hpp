/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace tinylamb {

// PVLDB 2024 "POLAR: Adaptive and Non-invasive Join Order Selection via Plans
// of Least Resistance" (Justen et al.).
//
// Regret-bounded adaptive batch multiplexer for multi-predicate conjunctive
// (`AND`) evaluation. Each candidate predicate ordering is modeled as an arm
// in a discounted Lower Confidence Bound (cost-minimizing UCB1) bandit:
//   - Cold-start explores every candidate arm once.
//   - Steady-state selects the arm minimizing
//       LCB(a) = mean_cost(a) - c * scale * sqrt(ln(T) / eff_pulls(a))
//     with exponential discounting (`gamma = 0.985`) so the router adapts
//     rapidly to mid-stream selectivity shifts (concept drift).
//   - For `m >= 4` predicates, maintains an extra dynamic "plan of least
//     resistance" arm ordered by ascending `cost_i / max(1e-4, 1 - sel_i)`.
class PolarAdaptiveRouter {
 public:
  static constexpr size_t kMaxPredicates = 16;
  static constexpr double kDiscountGamma = 0.985;
  static constexpr double kExplorationCoeff = 0.5;

  explicit PolarAdaptiveRouter(size_t num_predicates);

  // Selects the candidate arm index to use for the next batch (~15 ns).
  [[nodiscard]] size_t SelectArm() noexcept;

  // Returns the predicate index permutation for `arm_idx`.
  [[nodiscard]] const std::vector<size_t>& ArmOrder(
      size_t arm_idx) const noexcept {
    return arms_[arm_idx];
  }

  // Feeds back the observed batch cost (e.g. elapsed nanoseconds or work units)
  // for `arm_idx` over `input_rows` rows.
  void RecordFeedback(size_t arm_idx, size_t input_rows,
                      double batch_cost) noexcept;

  // Optional per-predicate observation used to refresh the dynamic "plan of
  // least resistance" arm when `num_predicates >= 4`.
  void RecordPredicateObservation(size_t pred_idx, size_t in_rows,
                                  size_t out_rows, double cost) noexcept;

  [[nodiscard]] size_t NumPredicates() const noexcept {
    return num_predicates_;
  }
  [[nodiscard]] size_t NumArms() const noexcept { return arms_.size(); }
  [[nodiscard]] size_t BestArm() const noexcept;
  [[nodiscard]] uint64_t TotalBatches() const noexcept {
    return total_batches_;
  }
  [[nodiscard]] uint64_t ArmPulls(size_t arm_idx) const noexcept {
    return arm_stats_[arm_idx].raw_pulls;
  }

 private:
  struct ArmStat {
    uint64_t raw_pulls{0};
    double eff_pulls{0.0};
    double eff_cost_sum{0.0};
    double mean_cost{0.0};
  };

  struct PredStat {
    double ema_cost{1.0};
    double ema_sel{0.5};
    bool initialized{false};
  };

  void RefreshLeastResistanceArm() noexcept;

  size_t num_predicates_{0};
  std::vector<std::vector<size_t>> arms_;
  std::vector<ArmStat> arm_stats_;
  std::vector<PredStat> pred_stats_;
  bool has_dynamic_arm_{false};
  uint64_t total_batches_{0};
  double total_eff_pulls_{0.0};
};

// Default OFF (opt-in): returns true only when `TINYLAMB_ENABLE_POLAR_ROUTER`
// is set to a truthy value and `TINYLAMB_DISABLE_POLAR_ROUTER` is not truthy.
bool PolarRouterEnabled() noexcept;

// Process-wide observability counters for E2E activation tests.
uint64_t PolarRouterActivationsForTest() noexcept;
void RecordPolarRouterActivation() noexcept;
void ResetPolarRouterActivationsForTest() noexcept;

}  // namespace tinylamb
