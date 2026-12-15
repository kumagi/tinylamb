/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_PARALLEL_THRESHOLDS_HPP
#define TINYLAMB_PLAN_PARALLEL_THRESHOLDS_HPP

#include <cstddef>

namespace tinylamb {

inline constexpr size_t kParallelScanMinRows = 8192;
inline constexpr size_t kParallelAggregationMinRows = 32768;
inline constexpr size_t kParallelHashJoinMinRows = 8192;
inline constexpr size_t kParallelMergeJoinMinRows = 8192;
inline constexpr size_t kParallelIndexScanMinRows = 8192;

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_PARALLEL_THRESHOLDS_HPP
