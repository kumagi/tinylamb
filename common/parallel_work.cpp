/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/parallel_work.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <bitset>
#include <cassert>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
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
#include "common/string_util.hpp"
#include "common/unwind_guard.hpp"

namespace tinylamb {
namespace parallel_work_detail {
namespace {

template <typename T>
bool ParsePositiveInt(std::string_view sv, T& out) noexcept {
  if (sv.empty()) {
    return false;
  }
  const auto res = std::from_chars(sv.data(), sv.data() + sv.size(), out);
  return res.ec == std::errc{} && res.ptr == sv.data() + sv.size() && out > 0;
}

size_t CeilQuotaToCpus(uint64_t quota, uint64_t period) noexcept {
  if (quota == 0 || period == 0) {
    return 0;
  }
  const uint64_t whole = quota / period;
  const uint64_t cpus =
      whole + (quota % period != 0 && whole < UINT64_MAX ? 1ULL : 0ULL);
  return std::max<size_t>(1, static_cast<size_t>(std::min<uint64_t>(
                                 cpus, std::numeric_limits<size_t>::max())));
}

}  // namespace

size_t ParseCgroupV2CpuMax(std::string_view text) noexcept {
  const auto line = TrimAsciiWhitespace(text.substr(0, text.find('\n')));
  const size_t sep = std::min(line.size(), line.find_first_of(" \t"));
  const auto quota_sv = line.substr(0, sep);
  uint64_t quota = 0;
  uint64_t period = 0;
  return quota_sv != "max" && ParsePositiveInt(quota_sv, quota) &&
                 ParsePositiveInt(TrimAsciiWhitespace(line.substr(sep)), period)
             ? CeilQuotaToCpus(quota, period)
             : 0;
}

size_t ParseCgroupV1CpuQuota(std::string_view quota_text,
                             std::string_view period_text) noexcept {
  int64_t quota = 0;
  int64_t period = 0;
  return ParsePositiveInt(
             TrimAsciiWhitespace(quota_text.substr(0, quota_text.find('\n'))),
             quota) &&
                 ParsePositiveInt(TrimAsciiWhitespace(period_text.substr(
                                      0, period_text.find('\n'))),
                                  period)
             ? CeilQuotaToCpus(static_cast<uint64_t>(quota),
                               static_cast<uint64_t>(period))
             : 0;
}

}  // namespace parallel_work_detail

namespace {
inline constexpr auto kAcq = std::memory_order_acquire;
inline constexpr auto kRel = std::memory_order_release;
inline constexpr auto kAcqRel = std::memory_order_acq_rel;
inline constexpr auto kSeqCst = std::memory_order_seq_cst;
inline constexpr auto kRlx = std::memory_order_relaxed;

constexpr size_t kDefaultMaxPoolWorkers = 256;
constexpr size_t kHardMaxPoolWorkers = 1024;
constexpr size_t kWorkersPerParkGroup = 8;
constexpr size_t kMaxParkGroups =
    (kHardMaxPoolWorkers + kWorkersPerParkGroup - 1) / kWorkersPerParkGroup;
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
  if (has_cached.load(kAcq) && now_ns >= cached_at_ns.load(kRlx) &&
      now_ns - cached_at_ns.load(kRlx) < kCgroupCpuTtlNs) {
    return cached_cpus.load(kRlx);
  }

  size_t limit = 0;
  std::array<char, 64> v2_buf{}, v1_q{}, v1_p{};
  size_t v2_len = 0, v1_ql = 0, v1_pl = 0;
  if (ReadSmallStackFile("/sys/fs/cgroup/cpu.max", v2_buf, v2_len)) {
    limit = parallel_work_detail::ParseCgroupV2CpuMax({v2_buf.data(), v2_len});
  }
  if (ReadSmallStackFile("/sys/fs/cgroup/cpu/cpu.cfs_quota_us", v1_q, v1_ql) &&
      ReadSmallStackFile("/sys/fs/cgroup/cpu/cpu.cfs_period_us", v1_p, v1_pl)) {
    const size_t v1 = parallel_work_detail::ParseCgroupV1CpuQuota(
        {v1_q.data(), v1_ql}, {v1_p.data(), v1_pl});
    if (v1 > 0 && (limit == 0 || v1 < limit)) {
      limit = v1;
    }
  }
  cached_cpus.store(limit, kRlx);
  cached_at_ns.store(now_ns, kRlx);
  has_cached.store(true, kRel);
  return limit;
#else
  return 0;
#endif
}

size_t EffectiveCpuCap(const std::optional<platform::CpuSet>& cpus) noexcept {
  size_t cap = std::max(1U, std::thread::hardware_concurrency());
  if (const size_t cg = CgroupCpuQuotaLimit(); cg > 0) {
    cap = std::min(cap, cg);
  }
  if (cpus && cpus->Count() > 0) {
    cap = std::min(cap, static_cast<size_t>(cpus->Count()));
  }
  return cap;
}

size_t ConfiguredMaxThreads() noexcept {
  thread_local uint64_t cached_gen = 0;
  thread_local size_t cached_val = kDefaultMaxPoolWorkers;
  if (const uint64_t gen = platform::EnvGeneration(); cached_gen != gen)
      [[unlikely]] {
    size_t val = kDefaultMaxPoolWorkers;
    if (const char* raw = platform::GetEnv("TINYLAMB_MAX_THREADS");
        raw != nullptr && raw[0] != '\0') {
      if (size_t parsed = 0; parallel_work_detail::ParsePositiveInt(
              TrimAsciiWhitespace(raw), parsed)) {
        val = std::min<size_t>(parsed, kHardMaxPoolWorkers);
      }
    }
    cached_val = val;
    cached_gen = gen;
  }
  return cached_val;
}

thread_local bool running_parallel_task = false;

void InvokeInto(const std::function<void(size_t)>& task, size_t index,
                Status& err) {
  Status st = Status::kSuccess;
  try {
    const bool prev = std::exchange(running_parallel_task, true);
    UnwindGuard reset([prev] { running_parallel_task = prev; });
    task(index);
  } catch (...) {
    st = StatusFromCurrentException("parallel task failed");
  }
  if (err.ok() && !st.ok()) {
    err = st;
  }
}

struct TaskBatch {  // NOLINT(clang-analyzer-optin.performance.Padding)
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
  std::atomic<uint64_t>* statement_async_tier_submits{
      ThreadStatementAsyncTierSubmits()};
  std::optional<platform::CpuSet> affinity{platform::CpuSet::CurrentThread()};

  alignas(64) std::atomic<size_t> next{1};
  alignas(64) std::atomic<size_t> pending_helpers{0};

  std::array<uint16_t, kInlineWorkerSlots> inline_workers{};
  std::vector<uint16_t> overflow_workers{};
  size_t pushed_worker_count{0};
  size_t unpushed_tokens{0};

  alignas(64) std::mutex mutex{};
  std::condition_variable done{};
  Status error{Status::kSuccess};
  bool completed{false};

  void RecordPushedWorker(uint16_t worker_idx) noexcept {
    if (pushed_worker_count < kInlineWorkerSlots) {
      inline_workers[pushed_worker_count] = worker_idx;
    } else {
      overflow_workers[pushed_worker_count - kInlineWorkerSlots] = worker_idx;
    }
    ++pushed_worker_count;
  }
  [[nodiscard]] uint16_t PushedWorkerAt(size_t i) const noexcept {
    return i < kInlineWorkerSlots ? inline_workers[i]
                                  : overflow_workers[i - kInlineWorkerSlots];
  }
};

void RunMorsels(TaskBatch& batch, size_t first_index, Status& err) {
  size_t idx = first_index;
  do {
    InvokeInto(batch.task, idx, err);
    idx = batch.next.fetch_add(1, kRlx);
  } while (idx < batch.count);
}

struct WorkerDeque {
  static constexpr size_t kInitialCapacity = 32;
  WorkerDeque() : ring(kInitialCapacity, nullptr) {}

  void PushBack(TaskBatch* batch) {
    if (size == ring.size()) {
      std::vector<TaskBatch*> next(ring.size() * 2, nullptr);
      const size_t mask = ring.size() - 1;
      for (size_t i = 0; i < size; ++i) {
        next[i] = ring[(head + i) & mask];
      }
      ring.swap(next);
      head = 0;
    }
    ring[(head + size++) & (ring.size() - 1)] = batch;
  }

  TaskBatch* Pop(bool from_front) noexcept {
    if (size == 0) {
      return nullptr;
    }
    --size;
    const size_t mask = ring.size() - 1;
    const size_t idx = from_front ? head : ((head + size) & mask);
    if (from_front) {
      head = (head + 1) & mask;
    }
    return std::exchange(ring[idx], nullptr);
  }

  bool EraseOne(const TaskBatch* target) noexcept {
    const size_t mask = ring.size() - 1;
    for (size_t i = 0; i < size; ++i) {
      if (ring[(head + i) & mask] == target) {
        for (size_t j = i; j + 1 < size; ++j) {
          ring[(head + j) & mask] = ring[(head + j + 1) & mask];
        }
        ring[(head + --size) & mask] = nullptr;
        return true;
      }
    }
    return false;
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
      stopping_.store(true, kRel);
      count = worker_count_.load(kAcq);
    }
    const size_t groups =
        (count + kWorkersPerParkGroup - 1) / kWorkersPerParkGroup;
    for (size_t g = 0; g < groups; ++g) {
      {
        std::scoped_lock lk(park_groups_[g].mu);
      }
      park_groups_[g].cv.notify_all();
    }
    for (size_t i = 0; i < count; ++i) {
      if (workers_[i]->thread.joinable()) {
        workers_[i]->thread.join();
      }
    }
  }

  bool Submit(TaskBatch* batch) {
    const size_t max_threads = ConfiguredMaxThreads();
    if (batch->count < 2 || max_threads <= 1 || stopping_.load(kAcq)) {
      return false;
    }
    const auto helpers = std::min<size_t>(
        {batch->count - 1, max_threads - 1, EffectiveCpuCap(batch->affinity)});
    if (helpers == 0 || !EnsureWorkers(helpers)) {
      return false;
    }
    if (helpers > TaskBatch::kInlineWorkerSlots) {
      try {
        batch->overflow_workers.resize(helpers - TaskBatch::kInlineWorkerSlots);
      } catch (...) {
        return false;
      }
    }

    const size_t total = worker_count_.load(kAcq);
    assert(total >= helpers);
    const bool solo = in_flight_batches_.fetch_add(1, kAcqRel) == 0;
    std::array<uint16_t, kHardMaxPoolWorkers> targets{};
    size_t selected = 0;
    if (solo) {
      for (size_t i = 0; i < helpers; ++i) {
        targets[selected++] = static_cast<uint16_t>(i);
      }
    } else {
      const size_t start =
          (dispatch_cursor_.fetch_add(helpers, kRlx) + helpers) % total;
      std::bitset<kHardMaxPoolWorkers> chosen;
      for (int pass = 0; pass < 2 && selected < helpers; ++pass) {
        for (size_t i = 0; i < total && selected < helpers; ++i) {
          const size_t idx = (start + i) % total;
          if (!chosen.test(idx) &&
              (pass == 1 || (!workers_[idx]->busy.load(kRlx) &&
                             workers_[idx]->inbox.load(kRlx) == nullptr &&
                             workers_[idx]->queued_hint.load(kRlx) == 0))) {
            chosen.set(idx);
            targets[selected++] = static_cast<uint16_t>(idx);
          }
        }
      }
    }

    batch->pending_helpers.store(helpers, kRlx);
    global_queued_tokens_.fetch_add(helpers, kRlx);
    std::array<uint64_t, (kMaxParkGroups + 63) / 64> wake_groups{};
    bool any_wake = false;
    auto mark_wake = [&](uint16_t worker_idx) noexcept {
      const size_t group = worker_idx / kWorkersPerParkGroup;
      wake_groups[group / 64] |= uint64_t{1} << (group % 64);
      any_wake = true;
    };
    size_t pushed = 0;
    try {
      for (size_t i = 0; i < helpers; ++i) {
        const uint16_t worker_idx = targets[i];
        Worker& w = *workers_[worker_idx];
        TaskBatch* expected = nullptr;
        if (!w.inbox.compare_exchange_strong(expected, batch, kSeqCst, kRlx)) {
          std::scoped_lock lk(w.mu);
          w.deque.PushBack(batch);
          w.queued_hint.store(w.deque.size, kSeqCst);
        }
        // Dekker pair with Work(): inbox CAS / queued_hint store (seq_cst)
        // happens before reading sleeping (seq_cst); Work() stores sleeping
        // (seq_cst) before checking inbox and queued_hint (seq_cst) under
        // ParkGroup::mu, so a sleeping helper cannot miss a wakeup.
        if (w.sleeping.load(kSeqCst)) {
          mark_wake(worker_idx);
        }
        batch->RecordPushedWorker(worker_idx);
        ++pushed;
      }
    } catch (...) {
      global_queued_tokens_.fetch_sub(helpers - pushed, kRlx);
      if (pushed == 0) {
        FinishBatch();
        return false;
      }
      batch->unpushed_tokens = helpers - pushed;
    }
    if (any_wake) {
      for (size_t wi = 0; wi < wake_groups.size(); ++wi) {
        uint64_t bits = wake_groups[wi];
        while (bits != 0) {
          const size_t bit = static_cast<size_t>(std::countr_zero(bits));
          bits &= bits - 1;
          ParkGroup& pg = park_groups_[wi * 64 + bit];
          {
            std::scoped_lock lk(pg.mu);
          }
          pg.cv.notify_all();
        }
      }
    }
    return true;
  }

  void FinishBatch() noexcept { in_flight_batches_.fetch_sub(1, kAcqRel); }

  size_t ReclaimUnclaimed(TaskBatch* batch) noexcept {
    size_t reclaimed = 0;
    for (size_t i = 0; i < batch->pushed_worker_count; ++i) {
      Worker& w = *workers_[batch->PushedWorkerAt(i)];
      TaskBatch* expected = batch;
      if (w.inbox.load(kRlx) == expected &&
          w.inbox.compare_exchange_strong(expected, nullptr, kAcqRel, kRlx)) {
        ++reclaimed;
        continue;
      }
      if (w.queued_hint.load(kRlx) == 0) {
        continue;
      }
      std::scoped_lock lk(w.mu);
      if (w.deque.EraseOne(batch)) {
        w.queued_hint.store(w.deque.size, kSeqCst);
        ++reclaimed;
      }
    }
    if (reclaimed > 0) {
      global_queued_tokens_.fetch_sub(reclaimed, kRlx);
    }
    return reclaimed;
  }

 private:
  // Batches sleeping-worker notifications across kWorkersPerParkGroup helpers.
  // Acquired strictly in disjoint scopes from pool_mu_, Worker::mu, and
  // TaskBatch::mutex.
  struct alignas(64)
      ParkGroup {  // NOLINT(clang-analyzer-optin.performance.Padding)
    std::mutex mu;
    std::condition_variable cv;
  };

  struct alignas(64)
      Worker {  // NOLINT(clang-analyzer-optin.performance.Padding)
    alignas(64) std::atomic<TaskBatch*> inbox{nullptr};
    std::atomic<bool> sleeping{false};
    alignas(64) std::atomic<bool> busy{false};
    alignas(64) std::atomic<size_t> queued_hint{0};
    alignas(64) std::mutex mu;
    WorkerDeque deque;
    std::jthread thread;
  };

  TaskBatch* PopWorkerLocked(Worker& w, bool from_front) noexcept {
    TaskBatch* batch = w.deque.Pop(from_front);
    if (batch != nullptr) {
      w.queued_hint.store(w.deque.size, kSeqCst);
      global_queued_tokens_.fetch_sub(1, kRlx);
    }
    return batch;
  }

  TaskBatch* TryPopSelf(Worker& w) noexcept {
    if (w.inbox.load(kRlx) != nullptr) {
      if (TaskBatch* b = w.inbox.exchange(nullptr, kAcqRel)) {
        global_queued_tokens_.fetch_sub(1, kRlx);
        return b;
      }
    }
    if (w.queued_hint.load(kRlx) != 0) {
      std::scoped_lock lk(w.mu);
      return PopWorkerLocked(w, false);
    }
    return nullptr;
  }

  bool EnsureWorkers(size_t target) noexcept {
    if (worker_count_.load(kAcq) >= target) {
      return !stopping_.load(kAcq);
    }
    std::scoped_lock lk(pool_mu_);
    if (stopping_.load(kAcq)) {
      return false;
    }
    size_t cur = worker_count_.load(kRlx);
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
        worker_count_.store(++cur, kRel);
      }
    } catch (...) {
      return false;
    }
    return true;
  }

  TaskBatch* TrySteal(size_t self_idx, size_t total,
                      size_t& steal_cursor) noexcept {
    if (total <= 1 || global_queued_tokens_.load(kRlx) == 0) {
      return nullptr;
    }
    const size_t offset = (++steal_cursor) % total;
    for (size_t step = 0; step < total; ++step) {
      const size_t victim_idx = (offset + step) % total;
      if (victim_idx == self_idx) {
        continue;
      }
      Worker& victim = *workers_[victim_idx];
      if (victim.inbox.load(kRlx) != nullptr) {
        if (TaskBatch* b = victim.inbox.exchange(nullptr, kAcqRel)) {
          global_queued_tokens_.fetch_sub(1, kRlx);
          return b;
        }
      }
      if (victim.queued_hint.load(kRlx) == 0) {
        continue;
      }
      std::unique_lock lk(victim.mu, std::try_to_lock);
      if (lk.owns_lock()) {
        if (TaskBatch* b = PopWorkerLocked(victim, true)) {
          return b;
        }
      }
    }
    return nullptr;
  }

  static void ExecuteBatch(TaskBatch* batch,
                           std::optional<platform::CpuSet>& current_affinity) {
    if (const size_t idx = batch->next.fetch_add(1, kRlx); idx < batch->count) {
      Status error{Status::kSuccess};
      if (batch->affinity && batch->affinity != current_affinity) {
        if (batch->affinity->ApplyToCurrentThread()) {
          current_affinity = batch->affinity;
        } else {
          error = SafeStatusError(StatusCode::kRuntimeError,
                                  "cannot apply parallel task CPU affinity");
        }
      }
      const auto budget = batch->budget;
      ScopedQueryParallelismBudget budget_scope(
          budget.outstanding, budget.cpu_slots, budget.snapshot_reads);
      InheritedOocQueryScope ooc_scope(batch->ooc_scope);
      ScopedStatementDeadline deadline_scope(batch->statement_deadline_ns,
                                             batch->statement_cancel_flag);
      ScopedStatementAsyncTierSubmits submits_scope(
          batch->statement_async_tier_submits);
      RunMorsels(*batch, idx, error);
      if (!error.ok()) {
        std::scoped_lock lock(batch->mutex);
        if (batch->error.ok()) {
          batch->error = error;
        }
      }
    }
    if (batch->pending_helpers.fetch_sub(1, kAcqRel) == 1) {
      std::scoped_lock lock(batch->mutex);
      batch->completed = true;
      batch->done.notify_one();
    }
  }

  void Work(size_t self_idx) {
    Worker& self = *workers_[self_idx];
    std::optional<platform::CpuSet> current_affinity;
    size_t steal_cursor = self_idx;
    ParkGroup& park_group = park_groups_[self_idx / kWorkersPerParkGroup];
    auto poll_work = [&]() -> TaskBatch* {
      if (TaskBatch* b = TryPopSelf(self)) {
        return b;
      }
      return TrySteal(self_idx, worker_count_.load(kAcq), steal_cursor);
    };

    for (;;) {
      TaskBatch* batch = poll_work();
      for (size_t spin = 0; batch == nullptr && spin < kAdaptiveSpinIters &&
                            !stopping_.load(kAcq);
           ++spin) {
        CpuRelax();
        batch = poll_work();
      }
      if (batch == nullptr) {
        std::unique_lock lk(park_group.mu);
        self.sleeping.store(true, kSeqCst);
        park_group.cv.wait(lk, [&] {
          return self.inbox.load(kSeqCst) != nullptr ||
                 self.queued_hint.load(kSeqCst) != 0 || stopping_.load(kAcq);
        });
        self.sleeping.store(false, kRlx);
        lk.unlock();
        batch = TryPopSelf(self);
        if (batch == nullptr) {
          if (stopping_.load(kAcq)) {
            return;
          }
          continue;
        }
      }
      self.busy.store(true, kRlx);
      ExecuteBatch(batch, current_affinity);
      self.busy.store(false, kRlx);
    }
  }

  alignas(64) std::mutex pool_mu_;
  std::array<ParkGroup, kMaxParkGroups> park_groups_{};
  std::array<std::unique_ptr<Worker>, kHardMaxPoolWorkers> workers_{};
  alignas(64) std::atomic<size_t> worker_count_{0};
  alignas(64) std::atomic<size_t> dispatch_cursor_{0};
  alignas(64) std::atomic<size_t> in_flight_batches_{0};
  alignas(64) std::atomic<size_t> global_queued_tokens_{0};
  alignas(64) std::atomic<bool> stopping_{false};
};

class BackgroundTaskPool {
 public:
  static constexpr size_t kMaxWorkers = 8;

  BackgroundTaskPool() {
    // Ensure ProcessMemoryBudget::Global() is constructed before this pool so
    // LIFO static teardown always stops and joins background workers first.
    (void)ProcessMemoryBudget::Global();
  }
  BackgroundTaskPool(const BackgroundTaskPool&) = delete;
  BackgroundTaskPool& operator=(const BackgroundTaskPool&) = delete;
  BackgroundTaskPool(BackgroundTaskPool&&) = delete;
  BackgroundTaskPool& operator=(BackgroundTaskPool&&) = delete;
  ~BackgroundTaskPool() { Stop(); }

  bool TrySubmit(std::function<void()> fn) noexcept {
    if (!fn || stopping_.load(kAcq)) {
      return false;
    }
    const size_t max_threads = ConfiguredMaxThreads();
    if (max_threads <= 1) {
      return false;
    }
    std::optional<platform::CpuSet> affinity;
    try {
      affinity = platform::CpuSet::CurrentThread();
    } catch (...) {
      affinity.reset();
    }
    const size_t cpu_cap = EffectiveCpuCap(affinity);
    if (cpu_cap <= 1) {
      return false;
    }
    const size_t usable = std::min(max_threads, cpu_cap);
    const size_t cap = std::min(kMaxWorkers, usable - 1U);
    const size_t floor = std::min<size_t>(size_t{2}, cap);
    const size_t target = std::clamp<size_t>(usable / 4U, floor, cap);

    std::unique_lock lk(mu_);
    if (stopping_.load(kAcq) || count_ >= kMaxPendingBackgroundTasks) {
      return false;
    }
    const bool limit_raised = target > active_limit_;
    active_limit_ = target;
    while (worker_count_ < target && worker_count_ <= count_ + in_flight_) {
      try {
        workers_[worker_count_] = std::jthread([this] { Work(); });
        ++worker_count_;
      } catch (...) {
        if (worker_count_ == 0) {
          return false;
        }
        break;
      }
    }
    const size_t slot = (head_ + count_) % kMaxPendingBackgroundTasks;
    ring_[slot] = Item{std::move(fn), std::move(affinity)};
    ++count_;
    lk.unlock();
    if (limit_raised) {
      cv_.notify_all();
    } else {
      cv_.notify_one();
    }
    return true;
  }

  void Drain() noexcept {
    std::unique_lock lk(mu_);
    drained_cv_.wait(lk, [&] {
      return (count_ == 0 && in_flight_ == 0) ||
             (stopping_.load(kAcq) && in_flight_ == 0);
    });
  }

  void Stop() noexcept {
    std::array<Item, kMaxPendingBackgroundTasks> dropped{};
    size_t dropped_count = 0;
    std::array<std::jthread, kMaxWorkers> to_join{};
    size_t join_count = 0;
    {
      std::unique_lock lk(mu_);
      if (stopping_.exchange(true, kAcqRel)) {
        stopped_cv_.wait(lk, [&] { return joined_; });
        return;
      }
      for (size_t i = 0; i < count_; ++i) {
        const size_t slot = (head_ + i) % kMaxPendingBackgroundTasks;
        dropped[dropped_count++] = std::move(ring_[slot]);
        ring_[slot] = {};
      }
      count_ = 0;
      head_ = 0;
      join_count = worker_count_;
      for (size_t i = 0; i < join_count; ++i) {
        to_join[i] = std::move(workers_[i]);
      }
      worker_count_ = 0;
    }
    cv_.notify_all();
    const auto self_id = std::this_thread::get_id();
    for (size_t i = 0; i < join_count; ++i) {
      if (!to_join[i].joinable()) {
        continue;
      }
      if (to_join[i].get_id() != self_id) {
        to_join[i].join();
      } else {
        to_join[i].detach();
      }
    }
    for (size_t i = 0; i < dropped_count; ++i) {
      try {
        dropped[i] = {};
      } catch (...) {
      }
    }
    {
      std::scoped_lock lk(mu_);
      joined_ = true;
    }
    drained_cv_.notify_all();
    stopped_cv_.notify_all();
  }

 private:
  struct Item {
    std::function<void()> fn;
    std::optional<platform::CpuSet> affinity;
  };

  void Work() noexcept {
    std::optional<platform::CpuSet> current_affinity;
    for (;;) {
      Item item;
      {
        std::unique_lock lk(mu_);
        cv_.wait(lk, [&] {
          return stopping_.load(kAcq) ||
                 (count_ > 0 && in_flight_ < active_limit_);
        });
        if (stopping_.load(kAcq)) {
          return;
        }
        item = std::move(ring_[head_]);
        ring_[head_] = {};
        head_ = (head_ + 1U) % kMaxPendingBackgroundTasks;
        --count_;
        ++in_flight_;
      }
      if (item.affinity && item.affinity != current_affinity) {
        if (item.affinity->ApplyToCurrentThread()) {
          current_affinity = item.affinity;
        }
      }
      try {
        item.fn();
      } catch (...) {
      }
      try {
        item = {};
      } catch (...) {
      }
      std::scoped_lock lk(mu_);
      if (--in_flight_ == 0 && count_ == 0) {
        drained_cv_.notify_all();
      } else if (count_ > 0 && in_flight_ < active_limit_ &&
                 !stopping_.load(kAcq)) {
        cv_.notify_one();
      }
    }
  }

  std::mutex mu_;
  std::condition_variable cv_;
  std::condition_variable drained_cv_;
  std::condition_variable stopped_cv_;
  std::array<Item, kMaxPendingBackgroundTasks> ring_{};
  size_t head_{0};
  size_t count_{0};
  size_t in_flight_{0};
  std::array<std::jthread, kMaxWorkers> workers_{};
  size_t worker_count_{0};
  size_t active_limit_{1};
  std::atomic<bool> stopping_{false};
  bool joined_{false};
};

std::mutex g_bg_pool_init_mu;
std::atomic<BackgroundTaskPool*> g_bg_pool{nullptr};
std::atomic<bool> g_bg_pool_stopped{false};

BackgroundTaskPool* TryGetOrCreateBackgroundPool() noexcept {
  if (g_bg_pool_stopped.load(kAcq)) {
    return nullptr;
  }
  if (BackgroundTaskPool* existing = g_bg_pool.load(kAcq)) {
    return existing;
  }
  std::scoped_lock lk(g_bg_pool_init_mu);
  if (g_bg_pool_stopped.load(kAcq)) {
    return nullptr;
  }
  try {
    static BackgroundTaskPool pool;
    g_bg_pool.store(&pool, kRel);
    return &pool;
  } catch (...) {
    return nullptr;
  }
}

}  // namespace

size_t ParallelWorkerCount(size_t tasks) {
  const auto cpus = platform::CpuSet::CurrentThread();
  const size_t avail = std::min(ConfiguredMaxThreads(), EffectiveCpuCap(cpus));
  return std::min(std::max<size_t>(1, tasks), QueryParallelWorkerLimit(avail));
}

Status RunParallelTasks(size_t count, const std::function<void(size_t)>& task) {
  if (count > 1 && !running_parallel_task) {
    TaskBatch batch(task, count);
    static TaskScheduler scheduler;
    if (scheduler.Submit(&batch)) {
      UnwindGuard finish_guard([&] { scheduler.FinishBatch(); });
      Status caller_error = Status::kSuccess;
      RunMorsels(batch, 0, caller_error);
      const size_t reclaimed =
          scheduler.ReclaimUnclaimed(&batch) + batch.unpushed_tokens;
      if (reclaimed == 0 ||
          batch.pending_helpers.fetch_sub(reclaimed, kAcqRel) != reclaimed) {
        std::unique_lock lock(batch.mutex);
        if (!batch.completed) {
          // Helpers return to the pool immediately. Only the coordinator
          // blocks at this barrier. Exclude dispatch, work and token reclaim.
          const auto start = std::chrono::steady_clock::now();
          batch.done.wait(lock, [&] { return batch.completed; });
          lock.unlock();
          const auto elapsed = std::chrono::steady_clock::now() - start;
          OocQueryScope::RecordBarrierWaitNs(
              std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed)
                  .count());
        }
      }
      return caller_error.ok() ? batch.error : caller_error;
    }
  }
  Status error{Status::kSuccess};
  for (size_t index = 0; index < count; ++index) {
    InvokeInto(task, index, error);
  }
  return error;
}

namespace {
thread_local bool reject_bg_tasks_for_test = false;
}  // namespace

ScopedRejectBackgroundTasksForTest::
    ScopedRejectBackgroundTasksForTest() noexcept
    : prev_(std::exchange(reject_bg_tasks_for_test, true)) {}

ScopedRejectBackgroundTasksForTest::
    ~ScopedRejectBackgroundTasksForTest() noexcept {
  reject_bg_tasks_for_test = prev_;
}

bool TrySubmitBackgroundTask(std::function<void()> task) noexcept {
  if (!task || reject_bg_tasks_for_test || g_bg_pool_stopped.load(kAcq)) {
    return false;
  }
  if (ConfiguredMaxThreads() <= 1) {
    return false;
  }
  BackgroundTaskPool* pool = TryGetOrCreateBackgroundPool();
  return pool != nullptr && pool->TrySubmit(std::move(task));
}

void DrainBackgroundTasksForTest() noexcept {
  if (BackgroundTaskPool* pool = g_bg_pool.load(kAcq)) {
    pool->Drain();
  }
}

void StopBackgroundTasksForShutdown() noexcept {
  BackgroundTaskPool* pool = nullptr;
  {
    std::scoped_lock lk(g_bg_pool_init_mu);
    g_bg_pool_stopped.store(true, kRel);
    pool = g_bg_pool.load(kAcq);
  }
  if (pool != nullptr) {
    pool->Stop();
  }
}

namespace {
struct MainThreadBackgroundPoolShutdown {
  ~MainThreadBackgroundPoolShutdown() noexcept {
    StopBackgroundTasksForShutdown();
  }
};
// Construct the TLS guard once on the main thread during dynamic startup so,
// per C++ [basic.start.term]/2, it runs before any static-duration /
// __cxa_atexit destructor (including libLLVM function-local statics registered
// lazily during background compilation). No-op when the pool was never started.
const bool g_main_thread_bg_shutdown_armed = []() noexcept {
  static thread_local MainThreadBackgroundPoolShutdown guard;
  (void)&guard;
  return true;
}();
}  // namespace

}  // namespace tinylamb
