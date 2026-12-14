/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_HASH_JOIN_MODE_HPP
#define TINYLAMB_HASH_JOIN_MODE_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>

#include "common/memory_budget.hpp"
#include "executor/query_memory.hpp"

namespace tinylamb {

// Physical hash-join strategy chosen by the planner (or forced in tests).
// kInMemory: build a full in-memory HT (may still reactively spill under
//            QueryMemoryBudget pressure).
// kHybrid:   keep one resident partition in memory; spill the rest and join
//            spilled partitions afterwards (DeWitt-style Hybrid Hash Join).
enum class HashJoinMode : uint8_t {
  kInMemory = 0,
  kHybrid = 1,
};

// EXPLAIN operator names come from HashJoin::Dump (executor/hash_join.cpp),
// which renders "HybridHashJoin" for kHybrid and "PartitionedHashJoin" /
// "PartitionedHashJoin (pipelined, ...)" for the remaining branches. There is
// deliberately no shared name helper here: keeping one would risk drifting
// from the golden EXPLAIN output.

// Rough per-row footprint used by the planner when TableStatistics lack width.
inline constexpr size_t kHashJoinRowBytesEstimate = 128;

// Deterministic soft per-operator cap derived purely from static configuration
// (Limit() / OpMemoryOverrideBytes()) so plan choice does not vary with
// transient concurrent execution memory usage.
[[nodiscard]] inline size_t EffectiveHybridJoinSoftBudgetBytes() noexcept {
  const QueryMemoryBudget& budget = QueryMemoryBudget::Global();
  size_t cap = budget.Unlimited() ? 0 : (budget.Limit() / 5) * 4;
  const size_t op_override =
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes();
  if (op_override > 0) {
    cap = (cap == 0) ? op_override : std::min(cap, op_override);
  }
  return cap;
}

// Prefer hybrid when the estimated build-side footprint exceeds the
// deterministic soft query-memory cap (or always-spill fault injection is
// enabled).
[[nodiscard]] inline bool PreferHybridHashJoin(size_t estimated_build_bytes) {
  if (ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    return estimated_build_bytes > 0;
  }
  const size_t soft_cap = EffectiveHybridJoinSoftBudgetBytes();
  return soft_cap > 0 && estimated_build_bytes > soft_cap;
}

// Partition count so a typical resident partition fits in ~half the soft
// budget (clamped), computed deterministically from Limit() / overrides.
[[nodiscard]] inline size_t HybridPartitionCount(size_t estimated_build_bytes) {
  constexpr size_t kMin = 8;
  constexpr size_t kMax = 256;
  constexpr size_t kDefault = 32;
  const size_t soft = EffectiveHybridJoinSoftBudgetBytes();
  if (soft == 0 || estimated_build_bytes == 0) {
    return kDefault;
  }
  const size_t target = std::max(soft / 2, size_t{1} << 20);
  const size_t needed =
      (estimated_build_bytes / target) +
      static_cast<size_t>(estimated_build_bytes % target != 0);
  return std::clamp(std::max(needed, kMin), kMin, kMax);
}

}  // namespace tinylamb

#endif  // TINYLAMB_HASH_JOIN_MODE_HPP
