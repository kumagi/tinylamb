/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "executor/detail/ooc/join_memory_planner.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <numeric>
#include <vector>

#include "common/platform/process.hpp"

namespace tinylamb {

bool JoinMemoryPlannerEnabled() noexcept {
  return !platform::EnvTruthy("TINYLAMB_DISABLE_JOIN_MEMORY_PLANNER") &&
         platform::EnvTruthy("TINYLAMB_ENABLE_JOIN_MEMORY_PLANNER");
}

JoinMemoryAllocation AssignConcurrentJoinMemory(
    const std::vector<JoinMemoryDemand>& demands, size_t total_budget_bytes) {
  JoinMemoryAllocation result;
  const size_t n = demands.size();
  result.assigned_bytes.assign(n, 0);
  if (n == 0) {
    return result;
  }

  size_t used = 0;
  for (size_t i = 0; i < n; ++i) {
    const size_t floor_b =
        std::min(demands[i].min_bytes, demands[i].build_bytes);
    result.assigned_bytes[i] = floor_b;
    used = (floor_b > std::numeric_limits<size_t>::max() - used)
               ? std::numeric_limits<size_t>::max()
               : (used + floor_b);
  }
  size_t remaining =
      total_budget_bytes > used ? (total_budget_bytes - used) : 0;

  auto ratio = [&](size_t idx) {
    const auto& d = demands[idx];
    return d.build_bytes == 0
               ? 0.0
               : static_cast<double>(std::max<size_t>(d.probe_weight, 1)) /
                     static_cast<double>(d.build_bytes);
  };
  std::vector<size_t> order(n);
  std::iota(order.begin(), order.end(), 0);
  std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    const double ra = ratio(a);
    const double rb = ratio(b);
    return ra != rb ? (ra > rb)
                    : (demands[a].build_bytes < demands[b].build_bytes);
  });

  for (size_t idx : order) {
    if (remaining == 0) {
      break;
    }
    const size_t give = std::min(
        demands[idx].build_bytes - result.assigned_bytes[idx], remaining);
    result.assigned_bytes[idx] += give;
    remaining -= give;
  }

  if (remaining > 0) {
    double total_weight = 0.0;
    for (const auto& d : demands) {
      total_weight += static_cast<double>(std::max<size_t>(1, d.build_bytes));
    }
    const size_t surplus = remaining;
    size_t distributed = 0;
    for (size_t i = 0; i < n; ++i) {
      size_t share = surplus - distributed;
      if (i + 1 < n) {
        const double w =
            static_cast<double>(std::max<size_t>(1, demands[i].build_bytes));
        share = std::min(static_cast<size_t>(static_cast<double>(surplus) *
                                             (w / total_weight)),
                         share);
      }
      result.assigned_bytes[i] += share;
      distributed += share;
    }
  }

  double log_sum = 0.0;
  double spill_total = 0.0;
  for (size_t i = 0; i < n; ++i) {
    const double frac =
        demands[i].build_bytes == 0
            ? 1.0
            : std::clamp(static_cast<double>(result.assigned_bytes[i]) /
                             static_cast<double>(demands[i].build_bytes),
                         1e-6, 1.0);
    log_sum += std::log(frac);
    spill_total += static_cast<double>(demands[i].probe_weight) * (1.0 - frac);
  }
  result.pipeline_throughput_score = std::exp(log_sum / static_cast<double>(n));
  result.expected_probe_spill = spill_total;
  return result;
}

}  // namespace tinylamb
