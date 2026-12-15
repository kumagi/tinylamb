/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_HASH_JOIN_MODE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_HASH_JOIN_MODE_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>

#include "common/memory_budget.hpp"
#include "executor/detail/query_memory.hpp"

namespace tinylamb {

// Physical hash-join strategy: kInMemory (may reactively spill) or kHybrid
// (DeWitt-style partitioned hybrid hash join).
enum class HashJoinMode : uint8_t {
  kInMemory = 0,
  kHybrid = 1,
};

inline constexpr size_t kHashJoinRowBytesEstimate = 128;

// Deterministic soft per-operator cap derived from static config.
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

// Prefer hybrid when build bytes exceed soft cap or always-spill is enabled.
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

#endif  // TINYLAMB_EXECUTOR_DETAIL_HASH_JOIN_MODE_HPP
