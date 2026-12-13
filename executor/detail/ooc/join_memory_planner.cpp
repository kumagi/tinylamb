/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "executor/detail/ooc/join_memory_planner.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <numeric>
#include <string_view>
#include <vector>

#include "common/platform/process.hpp"

namespace tinylamb {

namespace {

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

bool JoinMemoryPlannerEnabled() noexcept {
  if (EnvTruthy("TINYLAMB_DISABLE_JOIN_MEMORY_PLANNER")) {
    return false;
  }
  return EnvTruthy("TINYLAMB_ENABLE_JOIN_MEMORY_PLANNER");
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
    if (floor_b > std::numeric_limits<size_t>::max() - used) {
      used = std::numeric_limits<size_t>::max();
    } else {
      used += floor_b;
    }
  }

  size_t remaining =
      (total_budget_bytes > used) ? (total_budget_bytes - used) : 0;

  std::vector<size_t> order(n);
  std::iota(order.begin(), order.end(), 0);
  std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    const double ra = demands[a].build_bytes == 0
                          ? 0.0
                          : static_cast<double>(
                                std::max<size_t>(demands[a].probe_weight, 1)) /
                                static_cast<double>(demands[a].build_bytes);
    const double rb = demands[b].build_bytes == 0
                          ? 0.0
                          : static_cast<double>(
                                std::max<size_t>(demands[b].probe_weight, 1)) /
                                static_cast<double>(demands[b].build_bytes);
    if (ra != rb) {
      return ra > rb;
    }
    return demands[a].build_bytes < demands[b].build_bytes;
  });

  for (size_t idx : order) {
    if (remaining == 0) {
      break;
    }
    const size_t need = demands[idx].build_bytes - result.assigned_bytes[idx];
    const size_t give = std::min(need, remaining);
    result.assigned_bytes[idx] += give;
    remaining -= give;
  }

  // Never discard surplus budget: if all static estimates fit and RAM remains,
  // distribute the surplus proportionally across all joins so an underestimated
  // build side does not suffer an artificial early spill (PAPER-10 / OOC-02).
  if (remaining > 0) {
    double total_weight = 0.0;
    for (size_t i = 0; i < n; ++i) {
      total_weight +=
          static_cast<double>(std::max<size_t>(1, demands[i].build_bytes));
    }
    const size_t surplus = remaining;
    size_t distributed = 0;
    for (size_t i = 0; i < n; ++i) {
      size_t share = 0;
      if (i + 1 == n) {
        share = surplus - distributed;
      } else {
        const double weight =
            static_cast<double>(std::max<size_t>(1, demands[i].build_bytes));
        const double raw =
            static_cast<double>(surplus) * (weight / total_weight);
        share = std::min(static_cast<size_t>(raw), surplus - distributed);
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
