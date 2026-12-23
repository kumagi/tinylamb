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

// Bounded capacity of the background task ring buffer shared by callers such as
// M12 async JIT tier-up.
inline constexpr size_t kMaxPendingBackgroundTasks = 64;

// Submit a detached, best-effort background task to a small lazily-started
// worker pool (1..2 threads, separate from the RunParallelTasks barrier pool so
// background compiles never starve active query teams or deadlock inside nested
// parallel tasks). Returns false without invoking `task` when `task` is empty,
// the pool is shutting down, `TINYLAMB_MAX_THREADS <= 1`, the caller's CPU
// quota/affinity allows <= 1 CPU, the bounded queue
// (`kMaxPendingBackgroundTasks`) is full, or worker creation fails. Does NOT
// inherit stack-scoped caller query state (OocQueryScope, statement
// deadline/cancel flag); callers must capture all shared lifetimes by
// value/shared_ptr. Exceptions thrown by `task` are caught and swallowed.
[[nodiscard]] bool TrySubmitBackgroundTask(std::function<void()> task) noexcept;

// Block until all currently queued and in-flight background tasks finish (and
// their captured functors are destroyed). No-op if the pool was never started.
void DrainBackgroundTasksForTest() noexcept;

// Thread-local RAII test hook forcing TrySubmitBackgroundTask() to return
// false on the current thread (simulates queue saturation without affecting
// other threads or process state).
class ScopedRejectBackgroundTasksForTest {
 public:
  ScopedRejectBackgroundTasksForTest() noexcept;
  ScopedRejectBackgroundTasksForTest(
      const ScopedRejectBackgroundTasksForTest&) = delete;
  ScopedRejectBackgroundTasksForTest& operator=(
      const ScopedRejectBackgroundTasksForTest&) = delete;
  ScopedRejectBackgroundTasksForTest(ScopedRejectBackgroundTasksForTest&&) =
      delete;
  ScopedRejectBackgroundTasksForTest& operator=(
      ScopedRejectBackgroundTasksForTest&&) = delete;
  ~ScopedRejectBackgroundTasksForTest() noexcept;

 private:
  bool prev_;
};

// Permanently stop the background pool, dropping unstarted queued tasks and
// joining all active workers before returning. Safe to call repeatedly or when
// the pool was never started; intended for process shutdown (`atexit`).
void StopBackgroundTasksForShutdown() noexcept;
}  // namespace tinylamb
#endif
