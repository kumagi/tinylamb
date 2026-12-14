/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/parallel_work.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bitset>
#include <cassert>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifdef __linux__
#include <fcntl.h>
#include <unistd.h>
#endif

#include "common/exception_status.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/cpu_affinity.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/statement_deadline.hpp"

namespace tinylamb {

namespace parallel_work_detail {
namespace {

std::string_view TrimFirstLine(std::string_view text) noexcept {
  if (const size_t nl = text.find('\n'); nl != std::string_view::npos) {
    text = text.substr(0, nl);
  }
  while (!text.empty() && (text.front() == ' ' || text.front() == '\t' ||
                           text.front() == '\r')) {
    text.remove_prefix(1);
  }
  while (!text.empty() &&
         (text.back() == ' ' || text.back() == '\t' || text.back() == '\r')) {
    text.remove_suffix(1);
  }
  return text;
}

size_t CeilQuotaToCpus(uint64_t quota, uint64_t period) noexcept {
  if (quota == 0 || period == 0) {
    return 0;
  }
  const uint64_t whole = quota / period;
  const uint64_t rem = quota % period;
  const uint64_t cpus =
      (rem != 0 && whole < std::numeric_limits<uint64_t>::max()) ? whole + 1
                                                                 : whole;
  if (cpus == 0) {
    return 1;
  }
  return static_cast<size_t>(
      std::min<uint64_t>(cpus, std::numeric_limits<size_t>::max()));
}

}  // namespace

size_t ParseCgroupV2CpuMax(std::string_view text) noexcept {
  const std::string_view line = TrimFirstLine(text);
  if (line.empty()) {
    return 0;
  }
  size_t sep = 0;
  while (sep < line.size() && line[sep] != ' ' && line[sep] != '\t') {
    ++sep;
  }
  const std::string_view quota_sv = line.substr(0, sep);
  if (quota_sv.empty() || quota_sv == "max") {
    return 0;
  }
  size_t period_start = sep;
  while (period_start < line.size() &&
         (line[period_start] == ' ' || line[period_start] == '\t')) {
    ++period_start;
  }
  const std::string_view period_sv = line.substr(period_start);
  if (period_sv.empty()) {
    return 0;
  }
  uint64_t quota = 0;
  const auto q_res = std::from_chars(quota_sv.data(),
                                     quota_sv.data() + quota_sv.size(), quota);
  if (q_res.ec != std::errc{} ||
      q_res.ptr != quota_sv.data() + quota_sv.size() || quota == 0) {
    return 0;
  }
  uint64_t period = 0;
  const auto p_res = std::from_chars(
      period_sv.data(), period_sv.data() + period_sv.size(), period);
  if (p_res.ec != std::errc{} ||
      p_res.ptr != period_sv.data() + period_sv.size() || period == 0) {
    return 0;
  }
  return CeilQuotaToCpus(quota, period);
}

size_t ParseCgroupV1CpuQuota(std::string_view quota_text,
                             std::string_view period_text) noexcept {
  const std::string_view quota_sv = TrimFirstLine(quota_text);
  const std::string_view period_sv = TrimFirstLine(period_text);
  if (quota_sv.empty() || period_sv.empty()) {
    return 0;
  }
  int64_t quota = 0;
  const auto q_res = std::from_chars(quota_sv.data(),
                                     quota_sv.data() + quota_sv.size(), quota);
  if (q_res.ec != std::errc{} ||
      q_res.ptr != quota_sv.data() + quota_sv.size() || quota <= 0) {
    return 0;
  }
  int64_t period = 0;
  const auto p_res = std::from_chars(
      period_sv.data(), period_sv.data() + period_sv.size(), period);
  if (p_res.ec != std::errc{} ||
      p_res.ptr != period_sv.data() + period_sv.size() || period <= 0) {
    return 0;
  }
  return CeilQuotaToCpus(static_cast<uint64_t>(quota),
                         static_cast<uint64_t>(period));
}

}  // namespace parallel_work_detail

namespace {
constexpr size_t kDefaultMaxPoolWorkers = 256;
constexpr size_t kHardMaxPoolWorkers = 1024;
constexpr size_t kAdaptiveSpinIters = 512;

inline void CpuRelax() noexcept {
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || \
    defined(_M_IX86)
  __builtin_ia32_pause();
#elif defined(__aarch64__) || defined(_M_ARM64)
  __asm__ __volatile__("yield" ::: "memory");
#else
  std::this_thread::yield();
#endif
}

#ifdef __linux__
bool ReadSmallStackFile(const char* path, std::array<char, 64>& buf,
                        size_t& out_len) noexcept {
  const int fd = ::open(path, O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return false;
  }
  ssize_t n = 0;
  do {
    n = ::read(fd, buf.data(), buf.size() - 1);
  } while (n < 0 && errno == EINTR);
  ::close(fd);
  if (n <= 0) {
    return false;
  }
  out_len = static_cast<size_t>(n);
  buf[out_len] = '\0';
  return true;
}
#endif

// Returns the Linux cgroup v2 / v1 CPU quota cap (ceil(quota / period)), or 0
// when unlimited/unavailable. Cached with a 5-second TTL using stack-buffered
// open/read + std::from_chars to keep ParallelWorkerCount off cgroupfs.
size_t CgroupCpuQuotaLimit() noexcept {
#ifdef __linux__
  constexpr int64_t kCgroupCpuTtlNs = 5'000'000'000LL;
  alignas(64) static std::atomic<size_t> cached_cpus{0};
  static std::atomic<int64_t> cached_at_ns{0};
  static std::atomic<bool> has_cached{false};

  const int64_t now_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count();
  if (has_cached.load(std::memory_order_acquire)) {
    const int64_t last_ns = cached_at_ns.load(std::memory_order_relaxed);
    if (now_ns >= last_ns && now_ns - last_ns < kCgroupCpuTtlNs) {
      return cached_cpus.load(std::memory_order_relaxed);
    }
  }

  size_t limit = 0;
  std::array<char, 64> v2_buf{};
  size_t v2_len = 0;
  if (ReadSmallStackFile("/sys/fs/cgroup/cpu.max", v2_buf, v2_len)) {
    limit = parallel_work_detail::ParseCgroupV2CpuMax(
        std::string_view(v2_buf.data(), v2_len));
  }

  std::array<char, 64> v1_quota_buf{};
  std::array<char, 64> v1_period_buf{};
  size_t v1_quota_len = 0;
  size_t v1_period_len = 0;
  if (ReadSmallStackFile("/sys/fs/cgroup/cpu/cpu.cfs_quota_us", v1_quota_buf,
                         v1_quota_len) &&
      ReadSmallStackFile("/sys/fs/cgroup/cpu/cpu.cfs_period_us", v1_period_buf,
                         v1_period_len)) {
    const size_t v1 = parallel_work_detail::ParseCgroupV1CpuQuota(
        std::string_view(v1_quota_buf.data(), v1_quota_len),
        std::string_view(v1_period_buf.data(), v1_period_len));
    if (v1 > 0 && (limit == 0 || v1 < limit)) {
      limit = v1;
    }
  }

  cached_cpus.store(limit, std::memory_order_relaxed);
  cached_at_ns.store(now_ns, std::memory_order_relaxed);
  has_cached.store(true, std::memory_order_release);
  return limit;
#else
  return 0;
#endif
}

size_t ConfiguredMaxThreads() noexcept {
  thread_local uint64_t cached_gen = 0;
  thread_local size_t cached_val = kDefaultMaxPoolWorkers;
  const uint64_t gen = platform::EnvGeneration();
  if (cached_gen != gen) [[unlikely]] {
    size_t val = kDefaultMaxPoolWorkers;
    if (const char* raw = platform::GetEnv("TINYLAMB_MAX_THREADS");
        raw != nullptr && raw[0] != '\0') {
      std::string_view sv(raw);
      while (!sv.empty() && (sv.front() == ' ' || sv.front() == '\t')) {
        sv.remove_prefix(1);
      }
      while (!sv.empty() && (sv.back() == ' ' || sv.back() == '\t')) {
        sv.remove_suffix(1);
      }
      size_t parsed = 0;
      const auto res =
          std::from_chars(sv.data(), sv.data() + sv.size(), parsed);
      if (res.ec == std::errc{} && res.ptr == sv.data() + sv.size() &&
          parsed > 0) {
        val = std::min<size_t>(parsed, kHardMaxPoolWorkers);
      }
    }
    cached_val = val;
    cached_gen = gen;
  }
  return cached_val;
}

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
  static constexpr size_t kInlineWorkerSlots = 64;

  TaskBatch(const std::function<void(size_t)>& task_fn, size_t task_count)
      : task(task_fn), count(task_count) {
    assert(task_count >= 2);
  }

  const std::function<void(size_t)>& task;
  size_t count;
  QueryParallelismBudget budget{query_parallelism_budget};
  OocQueryScope* ooc_scope{OocQueryScope::CurrentScope()};
  int64_t statement_deadline_ns{ThreadStatementDeadlineNs()};
  const std::atomic<bool>* statement_cancel_flag{ThreadStatementCancelFlag()};
  // One sched_getaffinity snapshot per submission (P67): helper threads
  // inherit the submitter's affinity; the per-batch check in Work() is the
  // fixed-size memcmp contract from common/platform/cpu_affinity.hpp.
  std::optional<platform::CpuSet> affinity{platform::CpuSet::CurrentThread()};

  // Lock-free morsel cursor on its own cache line (index 0 runs on the caller;
  // caller and helpers both claim remaining indices in [1, count) lock-free).
  alignas(64) std::atomic<size_t> next{1};
  // Number of helper tokens published for this batch that have not yet been
  // retired (either finished by a helper or reclaimed from an unclaimed worker
  // queue by the coordinator).
  alignas(64) std::atomic<size_t> pending_helpers{0};

  // Worker indices that received a token for this batch so the coordinator can
  // reclaim unclaimed tokens if pool workers are occupied on other batches.
  std::array<uint16_t, kInlineWorkerSlots> inline_workers{};
  std::vector<uint16_t> overflow_workers{};
  size_t pushed_worker_count{0};
  size_t unpushed_tokens{0};

  alignas(64) std::mutex mutex{};
  std::condition_variable done{};
  Status error{Status::kSuccess};
  bool completed{false};  // guarded by `mutex`

  void RecordPushedWorker(uint16_t worker_idx) noexcept {
    if (pushed_worker_count < kInlineWorkerSlots) {
      inline_workers[pushed_worker_count] = worker_idx;
    } else {
      overflow_workers[pushed_worker_count - kInlineWorkerSlots] = worker_idx;
    }
    ++pushed_worker_count;
  }

  [[nodiscard]] uint16_t PushedWorkerAt(size_t i) const noexcept {
    if (i < kInlineWorkerSlots) {
      return inline_workers[i];
    }
    return overflow_workers[i - kInlineWorkerSlots];
  }
};

// Power-of-two circular work-stealing deque per worker: owner pops LIFO for
// cache locality; thieves steal FIFO (oldest batch first); coordinators may
// reclaim unclaimed tokens for a completed batch.
struct WorkerDeque {
  static constexpr size_t kInitialCapacity = 32;

  WorkerDeque() : ring(kInitialCapacity, nullptr) {}

  void PushBack(TaskBatch* batch) {
    if (size == ring.size()) {
      Grow();
    }
    ring[(head + size) & (ring.size() - 1)] = batch;
    ++size;
  }

  TaskBatch* PopBack() noexcept {
    if (size == 0) {
      return nullptr;
    }
    --size;
    const size_t idx = (head + size) & (ring.size() - 1);
    TaskBatch* batch = ring[idx];
    ring[idx] = nullptr;
    return batch;
  }

  TaskBatch* StealFront() noexcept {
    if (size == 0) {
      return nullptr;
    }
    TaskBatch* batch = ring[head];
    ring[head] = nullptr;
    head = (head + 1) & (ring.size() - 1);
    --size;
    return batch;
  }

  bool EraseOne(const TaskBatch* target) noexcept {
    const size_t mask = ring.size() - 1;
    for (size_t i = 0; i < size; ++i) {
      const size_t idx = (head + i) & mask;
      if (ring[idx] == target) {
        for (size_t j = i; j + 1 < size; ++j) {
          ring[(head + j) & mask] = ring[(head + j + 1) & mask];
        }
        ring[(head + size - 1) & mask] = nullptr;
        --size;
        return true;
      }
    }
    return false;
  }

  [[nodiscard]] bool Empty() const noexcept { return size == 0; }

  void Grow() {
    const size_t old_cap = ring.size();
    const size_t new_cap = old_cap * 2;
    std::vector<TaskBatch*> next(new_cap, nullptr);
    const size_t mask = old_cap - 1;
    for (size_t i = 0; i < size; ++i) {
      next[i] = ring[(head + i) & mask];
    }
    ring.swap(next);
    head = 0;
  }

  std::vector<TaskBatch*> ring;
  size_t head{0};
  size_t size{0};
};

class TaskScheduler {
 public:
  TaskScheduler() = default;
  TaskScheduler(const TaskScheduler&) = delete;
  TaskScheduler& operator=(const TaskScheduler&) = delete;
  TaskScheduler(TaskScheduler&&) = delete;
  TaskScheduler& operator=(TaskScheduler&&) = delete;

  ~TaskScheduler() {
    size_t count = 0;
    {
      std::scoped_lock lk(pool_mu_);
      stopping_.store(true, std::memory_order_release);
      count = worker_count_.load(std::memory_order_acquire);
    }
    for (size_t i = 0; i < count; ++i) {
      Worker& w = *workers_[i];
      {
        std::scoped_lock lk(w.mu);
      }
      w.cv.notify_one();
    }
    for (size_t i = 0; i < count; ++i) {
      if (workers_[i]->thread.joinable()) {
        workers_[i]->thread.join();
      }
    }
  }

  bool Submit(TaskBatch* batch) {
    const size_t max_threads = ConfiguredMaxThreads();
    if (batch->count < 2 || max_threads <= 1 ||
        stopping_.load(std::memory_order_acquire)) {
      return false;
    }
    size_t cpu_cap = std::max(1U, std::thread::hardware_concurrency());
    if (const size_t cgroup_cpus = CgroupCpuQuotaLimit(); cgroup_cpus > 0) {
      cpu_cap = std::min(cpu_cap, cgroup_cpus);
    }
    if (batch->affinity && batch->affinity->Count() > 0) {
      cpu_cap =
          std::min(cpu_cap, static_cast<size_t>(batch->affinity->Count()));
    }
    const size_t max_helpers = max_threads - 1;
    const size_t helpers =
        std::min<size_t>({batch->count - 1, max_helpers, cpu_cap});
    if (helpers == 0) {
      return false;
    }

    // Grow the pool BEFORE publishing any token so a thread-creation failure
    // cleanly falls back to the serial path without leaving dangling pointers.
    if (!EnsureWorkers(helpers)) {
      return false;
    }
    if (helpers > TaskBatch::kInlineWorkerSlots) {
      try {
        batch->overflow_workers.resize(helpers - TaskBatch::kInlineWorkerSlots);
      } catch (...) {
        return false;
      }
    }

    const size_t total = worker_count_.load(std::memory_order_acquire);
    assert(total >= helpers);

    // Select `helpers` distinct target workers. When no other batch is in
    // flight, keep the lowest-indexed workers (`0..helpers-1`) warm so small
    // batches avoid waking cold threads across the full pool (reducing wakeup
    // latency, cross-thread frees, and TLB shootdowns). When batches run
    // concurrently, advance `dispatch_cursor_` by `helpers` and prefer idle,
    // unqueued workers so concurrent queries spread cleanly across threads.
    const bool solo =
        in_flight_batches_.fetch_add(1, std::memory_order_acq_rel) == 0;
    std::array<uint16_t, kHardMaxPoolWorkers> targets{};
    size_t selected = 0;
    if (solo) {
      for (size_t i = 0; i < helpers; ++i) {
        targets[selected++] = static_cast<uint16_t>(i);
      }
    } else {
      const size_t start =
          (dispatch_cursor_.fetch_add(helpers, std::memory_order_relaxed) +
           helpers) %
          total;
      if (helpers == total) {
        for (size_t i = 0; i < total; ++i) {
          targets[selected++] = static_cast<uint16_t>((start + i) % total);
        }
      } else {
        std::bitset<kHardMaxPoolWorkers> chosen;
        for (size_t i = 0; i < total && selected < helpers; ++i) {
          const size_t idx = (start + i) % total;
          if (!workers_[idx]->busy.load(std::memory_order_relaxed) &&
              workers_[idx]->queued_hint.load(std::memory_order_relaxed) == 0) {
            chosen.set(idx);
            targets[selected++] = static_cast<uint16_t>(idx);
          }
        }
        for (size_t i = 0; i < total && selected < helpers; ++i) {
          const size_t idx = (start + i) % total;
          if (!chosen.test(idx)) {
            chosen.set(idx);
            targets[selected++] = static_cast<uint16_t>(idx);
          }
        }
      }
    }

    batch->pending_helpers.store(helpers, std::memory_order_relaxed);
    size_t pushed = 0;
    try {
      for (size_t i = 0; i < helpers; ++i) {
        const uint16_t worker_idx = targets[i];
        Worker& w = *workers_[worker_idx];
        bool should_notify = false;
        {
          std::scoped_lock lk(w.mu);
          w.deque.PushBack(batch);
          w.queued_hint.store(w.deque.size, std::memory_order_relaxed);
          global_queued_tokens_.fetch_add(1, std::memory_order_relaxed);
          should_notify = w.sleeping;
        }
        batch->RecordPushedWorker(worker_idx);
        ++pushed;
        if (should_notify) {
          w.cv.notify_one();
        }
      }
    } catch (...) {
      if (pushed == 0) {
        FinishBatch();
        return false;
      }
      // At least one token was already published to a worker, so we MUST stay
      // on the coordinated completion path; unpushed tokens are retired
      // alongside reclaimed tokens by the coordinator.
      batch->unpushed_tokens = helpers - pushed;
    }
    return true;
  }

  void FinishBatch() noexcept {
    in_flight_batches_.fetch_sub(1, std::memory_order_acq_rel);
  }

  // Reclaims any tokens for `batch` that are still sitting unpopped in their
  // target worker deques. Safe to call after the coordinator has exhausted
  // `batch->next >= batch->count`, preventing head-of-line blocking when all
  // pool workers are occupied by other batches.
  size_t ReclaimUnclaimed(const TaskBatch* batch) noexcept {
    size_t reclaimed = 0;
    const size_t pushed = batch->pushed_worker_count;
    for (size_t i = 0; i < pushed; ++i) {
      Worker& w = *workers_[batch->PushedWorkerAt(i)];
      if (w.queued_hint.load(std::memory_order_relaxed) == 0) {
        continue;
      }
      std::scoped_lock lk(w.mu);
      if (w.deque.EraseOne(batch)) {
        w.queued_hint.store(w.deque.size, std::memory_order_relaxed);
        global_queued_tokens_.fetch_sub(1, std::memory_order_relaxed);
        ++reclaimed;
      }
    }
    return reclaimed;
  }

 private:
  struct alignas(64) Worker {
    alignas(64) std::mutex mu;
    std::condition_variable cv;
    WorkerDeque deque;
    bool sleeping{false};  // guarded by `mu`

    alignas(64) std::atomic<bool> busy{false};
    alignas(64) std::atomic<size_t> queued_hint{0};
    std::jthread thread;
  };

  bool EnsureWorkers(size_t target) noexcept {
    if (worker_count_.load(std::memory_order_acquire) >= target) {
      return !stopping_.load(std::memory_order_acquire);
    }
    std::scoped_lock lk(pool_mu_);
    if (stopping_.load(std::memory_order_acquire)) {
      return false;
    }
    size_t cur = worker_count_.load(std::memory_order_relaxed);
    try {
      while (cur < target) {
        auto worker = std::make_unique<Worker>();
        Worker* raw = worker.get();
        workers_[cur] = std::move(worker);
        try {
          raw->thread = std::jthread([this, cur] { Work(cur); });
        } catch (...) {
          workers_[cur].reset();
          throw;
        }
        ++cur;
        worker_count_.store(cur, std::memory_order_release);
      }
    } catch (...) {
      // Workers already started stay idle in the shared pool; joining while
      // holding `pool_mu_` would deadlock.
      return false;
    }
    return true;
  }

  TaskBatch* TryPopOwn(Worker& self) noexcept {
    if (self.queued_hint.load(std::memory_order_relaxed) == 0) {
      return nullptr;
    }
    std::scoped_lock lk(self.mu);
    TaskBatch* batch = self.deque.PopBack();
    if (batch != nullptr) {
      self.queued_hint.store(self.deque.size, std::memory_order_relaxed);
      global_queued_tokens_.fetch_sub(1, std::memory_order_relaxed);
    }
    return batch;
  }

  TaskBatch* TrySteal(size_t self_idx, size_t total,
                      size_t& steal_cursor) noexcept {
    if (total <= 1 ||
        global_queued_tokens_.load(std::memory_order_relaxed) == 0) {
      return nullptr;
    }
    const size_t offset = (++steal_cursor) % total;
    for (size_t step = 0; step < total; ++step) {
      const size_t victim_idx = (offset + step) % total;
      if (victim_idx == self_idx) {
        continue;
      }
      Worker& victim = *workers_[victim_idx];
      if (victim.queued_hint.load(std::memory_order_relaxed) == 0) {
        continue;
      }
      std::unique_lock lk(victim.mu, std::try_to_lock);
      if (!lk.owns_lock()) {
        continue;
      }
      TaskBatch* batch = victim.deque.StealFront();
      if (batch != nullptr) {
        victim.queued_hint.store(victim.deque.size, std::memory_order_relaxed);
        global_queued_tokens_.fetch_sub(1, std::memory_order_relaxed);
        return batch;
      }
    }
    return nullptr;
  }

  void ExecuteBatch(TaskBatch* batch,
                    std::optional<platform::CpuSet>& current_affinity) {
    size_t index = batch->next.fetch_add(1, std::memory_order_relaxed);
    if (index < batch->count) {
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
      // Run every claimed index even when applying it failed, while still
      // reporting the affinity failure to the coordinator.
      const auto budget = batch->budget;
      ScopedQueryParallelismBudget budget_scope(
          budget.outstanding, budget.cpu_slots, budget.snapshot_reads);
      InheritedOocQueryScope ooc_scope(batch->ooc_scope);
      ScopedStatementDeadline deadline_scope(batch->statement_deadline_ns,
                                             batch->statement_cancel_flag);
      do {
        const Status task_error = Invoke(batch->task, index);
        if (error.ok() && !task_error.ok()) {
          error = task_error;
        }
        index = batch->next.fetch_add(1, std::memory_order_relaxed);
      } while (index < batch->count);

      if (!error.ok()) {
        std::scoped_lock lock(batch->mutex);
        if (batch->error.ok()) {
          batch->error = error;
        }
      }
    }

    // Only the final retiring holder takes `batch->mutex` to publish
    // `completed` and notify: non-final helpers finish lock-free, and the
    // coordinator waits on `completed` under `batch->mutex` whenever it did
    // not itself retire the final token via ReclaimUnclaimed().
    if (batch->pending_helpers.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      std::scoped_lock lock(batch->mutex);
      batch->completed = true;
      batch->done.notify_one();
    }
  }

  void Work(size_t self_idx) {
    Worker& self = *workers_[self_idx];
    std::optional<platform::CpuSet> current_affinity;
    size_t steal_cursor = self_idx;

    for (;;) {
      TaskBatch* batch = TryPopOwn(self);
      if (batch == nullptr) {
        const size_t total = worker_count_.load(std::memory_order_acquire);
        batch = TrySteal(self_idx, total, steal_cursor);
      }
      if (batch == nullptr) {
        // Brief adaptive spin to stay warm across back-to-back pipeline
        // batches without paying futex wakeup latency on every submission.
        for (size_t spin = 0; spin < kAdaptiveSpinIters; ++spin) {
          if (stopping_.load(std::memory_order_acquire)) {
            break;
          }
          if (self.queued_hint.load(std::memory_order_relaxed) > 0) {
            batch = TryPopOwn(self);
            if (batch != nullptr) {
              break;
            }
          }
          if (global_queued_tokens_.load(std::memory_order_relaxed) > 0) {
            const size_t total = worker_count_.load(std::memory_order_acquire);
            batch = TrySteal(self_idx, total, steal_cursor);
            if (batch != nullptr) {
              break;
            }
          }
          CpuRelax();
        }
      }
      if (batch == nullptr) {
        std::unique_lock lk(self.mu);
        if (self.deque.Empty()) {
          if (stopping_.load(std::memory_order_acquire)) {
            return;
          }
          self.sleeping = true;
          self.cv.wait(lk, [&] {
            return !self.deque.Empty() ||
                   stopping_.load(std::memory_order_acquire);
          });
          self.sleeping = false;
        }
        batch = self.deque.PopBack();
        if (batch != nullptr) {
          self.queued_hint.store(self.deque.size, std::memory_order_relaxed);
          global_queued_tokens_.fetch_sub(1, std::memory_order_relaxed);
        } else if (stopping_.load(std::memory_order_acquire)) {
          return;
        } else {
          continue;
        }
      }

      self.busy.store(true, std::memory_order_relaxed);
      ExecuteBatch(batch, current_affinity);
      self.busy.store(false, std::memory_order_relaxed);
    }
  }

  alignas(64) std::mutex pool_mu_;
  std::array<std::unique_ptr<Worker>, kHardMaxPoolWorkers> workers_{};
  alignas(64) std::atomic<size_t> worker_count_{0};
  alignas(64) std::atomic<size_t> dispatch_cursor_{0};
  alignas(64) std::atomic<size_t> in_flight_batches_{0};
  alignas(64) std::atomic<size_t> global_queued_tokens_{0};
  alignas(64) std::atomic<bool> stopping_{false};
};

}  // namespace

size_t ParallelWorkerCount(size_t tasks) {
  const size_t max_threads = ConfiguredMaxThreads();
  size_t available = std::min<size_t>(
      max_threads, std::max(1U, std::thread::hardware_concurrency()));
  if (const size_t cgroup_cpus = CgroupCpuQuotaLimit(); cgroup_cpus > 0) {
    available = std::min(available, cgroup_cpus);
  }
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
    static TaskScheduler scheduler;
    if (scheduler.Submit(&batch)) {
      class BatchGuard {
       public:
        explicit BatchGuard(TaskScheduler& scheduler) noexcept
            : scheduler_(scheduler) {}
        BatchGuard(const BatchGuard&) = delete;
        BatchGuard& operator=(const BatchGuard&) = delete;
        BatchGuard(BatchGuard&&) = delete;
        BatchGuard& operator=(BatchGuard&&) = delete;
        ~BatchGuard() noexcept { scheduler_.FinishBatch(); }

       private:
        TaskScheduler& scheduler_;
      } batch_guard(scheduler);
      Status caller_error = Invoke(task, 0);
      // Caller work-helping: after finishing index 0, actively claim and
      // execute remaining morsels from our own batch instead of sitting idle.
      for (;;) {
        const size_t idx = batch.next.fetch_add(1, std::memory_order_relaxed);
        if (idx >= batch.count) {
          break;
        }
        const Status st = Invoke(task, idx);
        if (caller_error.ok() && !st.ok()) {
          caller_error = st;
        }
      }
      const size_t reclaimed =
          scheduler.ReclaimUnclaimed(&batch) + batch.unpushed_tokens;
      bool all_retired_by_caller = false;
      if (reclaimed > 0) {
        all_retired_by_caller =
            (batch.pending_helpers.fetch_sub(
                 reclaimed, std::memory_order_acq_rel) == reclaimed);
      }
      if (!all_retired_by_caller) {
        std::unique_lock lock(batch.mutex);
        batch.done.wait(lock, [&] { return batch.completed; });
      }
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
