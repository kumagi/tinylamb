/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_PARALLEL_WORK_HPP
#define TINYLAMB_COMMON_PARALLEL_WORK_HPP

#include <cstddef>
#include <functional>
#include <string_view>

#include "common/status_or.hpp"

namespace tinylamb {

namespace parallel_work_detail {
// Parses Linux cgroup v2 `cpu.max` content (`"<quota> <period>"`, or
// `"max <period>"` when unlimited). Returns `ceil(quota / period)` (>= 1) when
// a finite quota is configured, or 0 when unlimited or unparsable.
[[nodiscard]] size_t ParseCgroupV2CpuMax(std::string_view text) noexcept;

// Parses Linux cgroup v1 `cpu.cfs_quota_us` and `cpu.cfs_period_us` contents.
// Returns `ceil(quota / period)` (>= 1) when both are positive finite values,
// or 0 when unlimited (`-1`) or unparsable.
[[nodiscard]] size_t ParseCgroupV1CpuQuota(
    std::string_view quota_text, std::string_view period_text) noexcept;
}  // namespace parallel_work_detail

// Bound a team by available work, the query's admission budget, cgroup CPU
// quota, and the caller's allowed CPU set. The shared helper pool additionally
// caps its worker count (default 256, configurable via TINYLAMB_MAX_THREADS) so
// concurrent queries cannot each spawn an unbounded number of threads.
[[nodiscard]] size_t ParallelWorkerCount(size_t tasks);

// Execute each index in [0, count) once and wait for every callback. Index 0
// uses the caller, which then participates by claiming/stealing remaining
// indices from its own batch while helpers execute concurrently via lock-free
// morsel dispatch and per-worker work-stealing queues. Callbacks may run in any
// order, so deterministic operators keep their own indexed shards. Nested teams
// run serially to avoid waiting for helpers occupied by their parents. Every
// helper inherits the coordinator's CPU affinity, OOC query scope, admission
// budget, and statement deadline. Exceptions are translated to Status only
// after all callbacks have finished.
Status RunParallelTasks(size_t count, const std::function<void(size_t)>& task);
}  // namespace tinylamb
#endif
