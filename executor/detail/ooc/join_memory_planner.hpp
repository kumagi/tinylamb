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

#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_JOIN_MEMORY_PLANNER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_JOIN_MEMORY_PLANNER_HPP

#include <cstddef>
#include <vector>

namespace tinylamb {

// Saving Private Hash Join (Kuiper, Groß, Boncz, Mühleisen — PVLDB 2025).
//
// Dynamic memory assignment across N concurrent hash joins sharing a pipeline
// memory budget L. Under contention (sum(build_bytes) > L), prioritizes joins
// with higher probe_weight / build_bytes so smaller build sides stay resident
// with zero probe spill. When total_budget_bytes exceeds total demand, surplus
// memory is distributed proportionally across all joins rather than discarded
// so an underestimated build side is never forced into premature spilling.

struct JoinMemoryDemand {
  // Estimated materialized build size (including hash-table overhead) in bytes.
  size_t build_bytes{0};
  // Minimum working memory required (at least 1 radix partition) in bytes.
  size_t min_bytes{0};
  // Estimated probe-side volume (bytes or rows) flowing into this join.
  size_t probe_weight{1};
};

struct JoinMemoryAllocation {
  std::vector<size_t> assigned_bytes;
  // Geometric-mean in-memory hit fraction across all joins in (0, 1].
  double pipeline_throughput_score{1.0};
  // Estimated total probe volume spilled across all joins.
  double expected_probe_spill{0.0};
};

// Default OFF (opt-in): returns true only when
// `TINYLAMB_ENABLE_JOIN_MEMORY_PLANNER` is set to a truthy value and
// `TINYLAMB_DISABLE_JOIN_MEMORY_PLANNER` is not truthy.
[[nodiscard]] bool JoinMemoryPlannerEnabled() noexcept;

// Computes dynamic memory assignments A_1..A_N given total pipeline budget L.
// Guarantees sum(A_i) <= total_budget_bytes (unless sum(min_bytes) > budget,
// in which case each join receives min(min_bytes, build_bytes)). Any surplus
// remaining after satisfying all static build_bytes estimates is distributed
// proportionally across all joins.
[[nodiscard]] JoinMemoryAllocation AssignConcurrentJoinMemory(
    const std::vector<JoinMemoryDemand>& demands, size_t total_budget_bytes);

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_JOIN_MEMORY_PLANNER_HPP
