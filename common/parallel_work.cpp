/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/parallel_work.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <condition_variable>
#include <deque>
#include <exception>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

#include "common/exception_status.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/cpu_affinity.hpp"
#include "common/query_parallelism.hpp"

namespace tinylamb {
namespace {
thread_local bool running_parallel_task = false;

class TaskScope {
 public:
  TaskScope() : previous_(std::exchange(running_parallel_task, true)) {}
  TaskScope(const TaskScope&) = delete;
  TaskScope& operator=(const TaskScope&) = delete;
  TaskScope(TaskScope&&) = delete;
  TaskScope& operator=(TaskScope&&) = delete;
  ~TaskScope() { running_parallel_task = previous_; }

 private:
  bool previous_;
};

Status Invoke(const std::function<void(size_t)>& task, size_t index) {
  try {
    TaskScope scope;
    task(index);
    return Status::kSuccess;
  } catch (...) {
    // Canonical exception->Status conversion (ADR 0012): bad_alloc reports
    // kMemoryLimitExceeded instead of collapsing into kRuntimeError, and
    // invalid_argument/out_of_range/length_error keep their own codes.
    return StatusFromCurrentException("parallel task failed");
  }
}

struct TaskBatch {
  TaskBatch(const std::function<void(size_t)>& task_fn, size_t task_count)
      : task(task_fn),
        count(task_count),
        remaining(task_count > 1 ? task_count - 1 : 0) {
    assert(task_count >= 2);
  }

  const std::function<void(size_t)>& task;
  size_t count;
  size_t next{1};  // guarded by the pool mutex
  std::atomic<size_t> remaining;
  QueryParallelismBudget budget{query_parallelism_budget};
  OocQueryScope* ooc_scope{OocQueryScope::CurrentScope()};
  // One sched_getaffinity snapshot per submission (P67): helper threads
  // inherit the submitter's affinity; the per-batch check in Work() is the
  // fixed-size memcmp contract from common/platform/cpu_affinity.hpp.
  std::optional<platform::CpuSet> affinity{platform::CpuSet::CurrentThread()};
  std::mutex mutex{};
  std::condition_variable done{};
  Status error{Status::kSuccess};
  bool completed{false};  // guarded by `mutex`
};

class ParallelPool {
 public:
  ParallelPool() = default;
  ParallelPool(const ParallelPool&) = delete;
  ParallelPool& operator=(const ParallelPool&) = delete;
  ParallelPool(ParallelPool&&) = delete;
  ParallelPool& operator=(ParallelPool&&) = delete;
  ~ParallelPool() {
    std::vector<std::jthread> threads;
    {
      std::scoped_lock lock(mutex_);
      stopping_ = true;
      threads.swap(threads_);
    }
    ready_.notify_all();
    threads.clear();
  }

  bool Submit(TaskBatch* batch) {
    if (batch->count < 2) {
      return false;
    }
    size_t helpers = 0;
    bool wake_all = false;
    {
      std::scoped_lock lock(mutex_);
      if (stopping_) {
        return false;
      }
      // Cap the shared pool so many concurrent queries cannot each spawn an
      // unbounded number of threads, while still scaling across 16C/32T+ CPUs.
      constexpr size_t kMaxPoolWorkers = 64;
      helpers =
          std::min<size_t>({batch->count - 1, kMaxPoolWorkers,
                            std::max(1U, std::thread::hardware_concurrency())});
      // Grow the pool before publishing the batch. A worker that has already
      // claimed an index must never observe a Submit() failure: the caller
      // would take the serial path and destroy the stack-allocated TaskBatch
      // while that worker was still using it (use-after-free).
      try {
        while (threads_.size() < helpers) {
          threads_.emplace_back([this] { Work(); });
        }
        batches_.push_back(batch);
      } catch (...) {
        // No batch was published, so no worker can reference `batch` here.
        // Threads created so far stay idle in the shared pool; joining one
        // while holding this mutex would deadlock.
        return false;
      }
      wake_all = (helpers >= threads_.size());
    }
    if (wake_all) {
      ready_.notify_all();
    } else {
      for (size_t index = 0; index < helpers; ++index) {
        ready_.notify_one();
      }
    }
    return true;
  }

 private:
  void Work() {
    std::optional<platform::CpuSet> current_affinity;
    for (;;) {
      TaskBatch* batch = nullptr;
      size_t index = 0;
      {
        std::unique_lock lock(mutex_);
        ready_.wait(lock, [&] { return stopping_ || !batches_.empty(); });
        if (batches_.empty()) {
          return;
        }
        batch = batches_.front();
        index = batch->next++;
        if (batch->next == batch->count) {
          batches_.pop_front();
        }
      }
      Status error{Status::kSuccess};
      if (batch->affinity && batch->affinity != current_affinity) {
        if (batch->affinity->ApplyToCurrentThread()) {
          current_affinity = batch->affinity;
        } else {
          error = SafeStatusError(StatusCode::kRuntimeError,
                                  "cannot apply parallel task CPU affinity");
        }
      }
      // Affinity is a scheduling constraint, not permission to skip work.
      // Run every submitted index even when applying it failed, while still
      // reporting the affinity failure to the coordinator.
      const auto budget = batch->budget;
      ScopedQueryParallelismBudget scope(budget.outstanding, budget.cpu_slots,
                                         budget.snapshot_reads);
      InheritedOocQueryScope ooc_scope(batch->ooc_scope);
      const Status task_error = Invoke(batch->task, index);
      if (error.ok()) {
        error = task_error;
      }
      if (!error.ok()) {
        std::scoped_lock lock(batch->mutex);
        if (batch->error.ok()) {
          batch->error = error;
        }
      }
      // Only the final helper takes `batch->mutex` to publish `completed` and
      // notify: non-final helpers finish lock-free, and the coordinator waits
      // on `completed` under `batch->mutex` so `batch` cannot be destroyed
      // before this final unlock completes.
      if (batch->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        std::scoped_lock lock(batch->mutex);
        batch->completed = true;
        batch->done.notify_one();
      }
    }
  }

  std::mutex mutex_;
  std::condition_variable ready_;
  std::deque<TaskBatch*> batches_;
  std::vector<std::jthread> threads_;
  bool stopping_{false};
};
}  // namespace

size_t ParallelWorkerCount(size_t tasks) {
  size_t available = std::max(1U, std::thread::hardware_concurrency());
  if (const auto cpus = platform::CpuSet::CurrentThread();
      cpus && cpus->Count() > 0) {
    available = std::min(available, static_cast<size_t>(cpus->Count()));
  }
  return std::min(std::max<size_t>(1, tasks),
                  QueryParallelWorkerLimit(available));
}

Status RunParallelTasks(size_t count, const std::function<void(size_t)>& task) {
  if (count > 1 && !running_parallel_task) {
    TaskBatch batch(task, count);
    static ParallelPool pool;
    if (pool.Submit(&batch)) {
      const Status caller_error = Invoke(task, 0);
      std::unique_lock lock(batch.mutex);
      batch.done.wait(lock, [&] { return batch.completed; });
      return caller_error.ok() ? batch.error : caller_error;
    }
  }
  Status error{Status::kSuccess};
  for (size_t index = 0; index < count; ++index) {
    const Status status = Invoke(task, index);
    if (error.ok() && !status.ok()) {
      error = status;
    }
  }
  return error;
}
}  // namespace tinylamb
