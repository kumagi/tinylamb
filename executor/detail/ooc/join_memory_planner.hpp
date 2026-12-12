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
#include <cstdint>
#include <vector>

namespace tinylamb {

// Saving Private Hash Join (Kuiper, Groß, Boncz, Mühleisen — PVLDB 2025).
//
// Dynamic memory assignment for concurrent hash joins in a pipeline plus
// adaptive multi-partition external hash join execution:
// - Exploits the window between Build-Side Materialization and Hash Table
//   Creation to observe exact build sizes S_i and assign shared memory L
//   across N concurrent joins, maximizing pipeline throughput and avoiding
//   FCFS / equal-split performance cliffs.
// - Packs as many radix partitions as fit into each join's assigned memory A_i
//   during Initial Probe so in-memory partitions stream with zero probe spill,
//   spilling only out-of-memory partitions for batched re-probing.

struct JoinMemoryDemand {
  // Exact materialized build size (including hash-table overhead) in bytes.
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

// Computes dynamic memory assignments A_1..A_N given total pipeline budget L.
// Guarantees sum(A_i) <= total_budget_bytes (unless sum(min_bytes) > budget,
// in which case each join receives min_bytes) and A_i <= build_bytes.
[[nodiscard]] JoinMemoryAllocation AssignConcurrentJoinMemory(
    const std::vector<JoinMemoryDemand>& demands, size_t total_budget_bytes);

// Adaptive multi-partition external hash join operating under a strict
// per-join memory budget `memory_budget_bytes`.
class AdaptiveExternalHashJoin {
 public:
  struct Stats {
    size_t num_partitions{0};
    size_t initial_in_mem_partitions{0};
    size_t reprobe_batches{0};
    size_t probe_rows_spilled{0};
    size_t build_rows_spilled{0};
    uint64_t matched_pairs{0};
    int64_t payload_sum{0};
  };

  struct PairRow {
    uint64_t key{0};
    int64_t payload{0};
  };

  // Executes an inner equi-join between `build_rows` and `probe_rows` under
  // `memory_budget_bytes`. When `adaptive_packing == true` (Saving Private
  // Hash Join), packs as many radix partitions as fit into RAM for Initial
  // Probe and batches remaining partitions; when `false` (naive GRACE),
  // spills all partitions first and processes one partition at a time.
  [[nodiscard]] static Stats Execute(const std::vector<PairRow>& build_rows,
                                     const std::vector<PairRow>& probe_rows,
                                     size_t memory_budget_bytes,
                                     size_t num_partitions = 32,
                                     bool adaptive_packing = true);
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_JOIN_MEMORY_PLANNER_HPP
