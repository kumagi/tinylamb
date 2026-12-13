/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/polar_adaptive_router.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <limits>
#include <numeric>
#include <string_view>

#include "common/platform/process.hpp"

namespace tinylamb {

namespace {
std::atomic<uint64_t> g_polar_router_activations{0};

bool EnvTruthy(const char* name) noexcept {
  const char* env = ::tinylamb::platform::GetEnv(name);
  if (env == nullptr || env[0] == '\0') {
    return false;
  }
  const std::string_view sv(env);
  return sv != "0" && sv != "false" && sv != "FALSE" && sv != "off" &&
         sv != "OFF";
}
}  // namespace

bool PolarRouterEnabled() noexcept {
  if (EnvTruthy("TINYLAMB_DISABLE_POLAR_ROUTER")) {
    return false;
  }
  return EnvTruthy("TINYLAMB_ENABLE_POLAR_ROUTER");
}

uint64_t PolarRouterActivationsForTest() noexcept {
  return g_polar_router_activations.load(std::memory_order_relaxed);
}

void RecordPolarRouterActivation() noexcept {
  g_polar_router_activations.fetch_add(1, std::memory_order_relaxed);
}

void ResetPolarRouterActivationsForTest() noexcept {
  g_polar_router_activations.store(0, std::memory_order_relaxed);
}

PolarAdaptiveRouter::PolarAdaptiveRouter(size_t num_predicates)
    : num_predicates_(std::min(num_predicates, kMaxPredicates)) {
  if (num_predicates_ <= 1) {
    arms_.push_back(num_predicates_ == 1 ? std::vector<size_t>{0}
                                         : std::vector<size_t>{});
    arm_stats_.resize(1);
    pred_stats_.resize(num_predicates_);
    return;
  }

  std::vector<size_t> base(num_predicates_);
  std::iota(base.begin(), base.end(), size_t{0});

  if (num_predicates_ <= 3) {
    // Enumerate all permutations (2 for m=2, 6 for m=3).
    do {
      arms_.push_back(base);
    } while (std::next_permutation(base.begin(), base.end()));
  } else {
    // m cyclic-lead permutations (every predicate gets a chance to lead) +
    // 1 dynamically updated "plan of least resistance" arm.
    for (size_t lead = 0; lead < num_predicates_; ++lead) {
      std::vector<size_t> perm;
      perm.reserve(num_predicates_);
      perm.push_back(lead);
      for (size_t i = 0; i < num_predicates_; ++i) {
        if (i != lead) {
          perm.push_back(i);
        }
      }
      arms_.push_back(std::move(perm));
    }
    arms_.push_back(base);
    has_dynamic_arm_ = true;
  }

  arm_stats_.resize(arms_.size());
  pred_stats_.resize(num_predicates_);
}

size_t PolarAdaptiveRouter::SelectArm() noexcept {
  const size_t n_arms = arms_.size();
  if (n_arms <= 1) {
    return 0;
  }
  // Cold-start exploration: evaluate every arm once before applying LCB.
  for (size_t a = 0; a < n_arms; ++a) {
    if (arm_stats_[a].raw_pulls == 0) {
      return a;
    }
  }

  double min_mean = std::numeric_limits<double>::infinity();
  double max_mean = 0.0;
  for (size_t a = 0; a < n_arms; ++a) {
    const double m = arm_stats_[a].mean_cost;
    min_mean = std::min(m, min_mean);
    max_mean = std::max(m, max_mean);
  }
  const double scale = std::max({1e-3, max_mean - min_mean, min_mean * 0.1});
  const double log_t = std::log(std::max(2.0, total_eff_pulls_));

  size_t best_arm = 0;
  double best_lcb = std::numeric_limits<double>::infinity();
  for (size_t a = 0; a < n_arms; ++a) {
    const double eff_n = std::max(1e-6, arm_stats_[a].eff_pulls);
    const double bonus = kExplorationCoeff * scale * std::sqrt(log_t / eff_n);
    const double lcb = arm_stats_[a].mean_cost - bonus;
    if (lcb < best_lcb) {
      best_lcb = lcb;
      best_arm = a;
    }
  }
  return best_arm;
}

void PolarAdaptiveRouter::RecordFeedback(size_t arm_idx, size_t input_rows,
                                         double batch_cost) noexcept {
  if (arm_idx >= arm_stats_.size()) {
    return;
  }
  const double denom = static_cast<double>(std::max<size_t>(1, input_rows));
  const double cost_per_row = std::max(0.0, batch_cost) / denom;

  // Discounted UCB update: decay all arms slightly so mid-stream selectivity
  // shifts (concept drift) evict stale cost history smoothly.
  double new_total_eff = 0.0;
  for (size_t a = 0; a < arm_stats_.size(); ++a) {
    ArmStat& st = arm_stats_[a];
    if (st.raw_pulls > 0) {
      st.eff_pulls *= kDiscountGamma;
      st.eff_cost_sum *= kDiscountGamma;
    }
    if (a == arm_idx) {
      ++st.raw_pulls;
      st.eff_pulls += 1.0;
      st.eff_cost_sum += cost_per_row;
    }
    if (st.eff_pulls > 0.0) {
      st.mean_cost = st.eff_cost_sum / st.eff_pulls;
      new_total_eff += st.eff_pulls;
    }
  }
  ++total_batches_;
  total_eff_pulls_ = new_total_eff;
}

void PolarAdaptiveRouter::RecordPredicateObservation(size_t pred_idx,
                                                     size_t in_rows,
                                                     size_t out_rows,
                                                     double cost) noexcept {
  if (pred_idx >= pred_stats_.size() || in_rows == 0) {
    return;
  }
  const auto denom = static_cast<double>(in_rows);
  const double c = std::max(0.0, cost) / denom;
  const double s = std::clamp(static_cast<double>(out_rows) / denom, 0.0, 1.0);
  PredStat& ps = pred_stats_[pred_idx];
  if (!ps.initialized) {
    ps.ema_cost = c;
    ps.ema_sel = s;
    ps.initialized = true;
  } else {
    constexpr double kAlpha = 0.2;
    ps.ema_cost = ((1.0 - kAlpha) * ps.ema_cost) + (kAlpha * c);
    ps.ema_sel = ((1.0 - kAlpha) * ps.ema_sel) + (kAlpha * s);
  }
  if (has_dynamic_arm_) {
    RefreshLeastResistanceArm();
  }
}

void PolarAdaptiveRouter::RefreshLeastResistanceArm() noexcept {
  if (!has_dynamic_arm_ || arms_.empty()) {
    return;
  }
  auto& dyn = arms_.back();
  std::sort(dyn.begin(), dyn.end(), [this](size_t a, size_t b) {
    const double ra =
        pred_stats_[a].ema_cost / std::max(1e-4, 1.0 - pred_stats_[a].ema_sel);
    const double rb =
        pred_stats_[b].ema_cost / std::max(1e-4, 1.0 - pred_stats_[b].ema_sel);
    return ra != rb ? ra < rb : a < b;
  });
}

size_t PolarAdaptiveRouter::BestArm() const noexcept {
  size_t best = 0;
  double best_mean = std::numeric_limits<double>::infinity();
  for (size_t a = 0; a < arm_stats_.size(); ++a) {
    if (arm_stats_[a].raw_pulls > 0 && arm_stats_[a].mean_cost < best_mean) {
      best_mean = arm_stats_[a].mean_cost;
      best = a;
    }
  }
  return best;
}

}  // namespace tinylamb
