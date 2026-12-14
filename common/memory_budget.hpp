/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_COMMON_MEMORY_BUDGET_HPP
#define TINYLAMB_COMMON_MEMORY_BUDGET_HPP

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <string_view>
#include <vector>

#include "common/constants.hpp"

namespace tinylamb {

enum class MemoryPoolKind : uint8_t {
  kStorage = 0,
  kColumnar = 1,
  kQuery = 2,
  kTx = 3,
};

[[nodiscard]] constexpr std::string_view MemoryPoolName(
    MemoryPoolKind pool) noexcept {
  switch (pool) {
    case MemoryPoolKind::kStorage:
      return "storage";
    case MemoryPoolKind::kColumnar:
      return "columnar";
    case MemoryPoolKind::kQuery:
      return "query";
    case MemoryPoolKind::kTx:
      return "tx";
  }
  return "unknown";
}

// Reclaim order mandated by ADR 0003: columnar caches -> clean buffer pages
// -> reclaimable query operators. Hooks must use try_lock and never block.
enum class ReclaimStage : uint8_t {
  kColumnar = 0,
  kCleanStorage = 1,
  kSpillableQuery = 2,
};

// Optional monotonically increasing access stamp; lower values reclaim first
// within the same stage. The registry reads it without calling cache code.
using ReclaimRecency = std::shared_ptr<std::atomic<uint64_t>>;

using ReclaimCallback = std::function<size_t(size_t target_bytes)>;
using ReleaseNotifyCallback = std::function<void()>;

struct OocTelemetrySnapshot {
  size_t op_peak_bytes{0};
  uint64_t spill_bytes{0};
  uint64_t spill_ops{0};
  uint32_t max_partition_depth{0};
  uint64_t skew_fallbacks{0};
  uint64_t reclaim_calls{0};
  uint64_t reclaim_bytes{0};
};

// Thread-safe per-query OOC telemetry collector. Scoped queries attach an
// instance via OocQueryScope so EXPLAIN ANALYZE reports exact per-query OOC
// counters even when other queries run concurrently.
struct OocQueryMetrics {
  alignas(64) std::atomic<size_t> op_peak_bytes{0};
  alignas(64) std::atomic<uint64_t> spill_bytes{0};
  std::atomic<uint64_t> spill_ops{0};
  alignas(64) std::atomic<uint32_t> max_partition_depth{0};
  std::atomic<uint64_t> skew_fallbacks{0};
  alignas(64) std::atomic<uint64_t> reclaim_calls{0};
  std::atomic<uint64_t> reclaim_bytes{0};

  void RecordOperatorPeakBytes(size_t bytes) noexcept;
  void RecordSpillBytes(size_t bytes) noexcept;
  void RecordPartitionDepth(uint32_t depth) noexcept;
  void RecordSkewFallback() noexcept;
  void RecordReclaim(size_t bytes) noexcept;
  [[nodiscard]] OocTelemetrySnapshot Snapshot() const noexcept;
};

class OocQueryScope {
 public:
  explicit OocQueryScope(OocQueryMetrics* metrics) noexcept;
  OocQueryScope(const OocQueryScope&) = delete;
  OocQueryScope& operator=(const OocQueryScope&) = delete;
  OocQueryScope(OocQueryScope&&) = delete;
  OocQueryScope& operator=(OocQueryScope&&) = delete;
  ~OocQueryScope();

  [[nodiscard]] static OocQueryMetrics* Current() noexcept;
  [[nodiscard]] static OocQueryScope* CurrentScope() noexcept;
  [[nodiscard]] OocQueryMetrics* Metrics() const noexcept { return metrics_; }
  [[nodiscard]] OocQueryScope* PrevScope() const noexcept {
    return prev_scope_;
  }

 private:
  OocQueryMetrics* metrics_{nullptr};
  OocQueryScope* prev_scope_{nullptr};
};

// Temporarily installs a submitting thread's OocQueryScope chain onto a worker
// thread whose execution is strictly bounded within the submitter's stack
// frame (e.g. RunParallelTasks). Any nested OocQueryScope pushed on the worker
// chains onto the inherited head and restores it on exit.
class InheritedOocQueryScope {
 public:
  explicit InheritedOocQueryScope(OocQueryScope* parent_head) noexcept;
  InheritedOocQueryScope(const InheritedOocQueryScope&) = delete;
  InheritedOocQueryScope& operator=(const InheritedOocQueryScope&) = delete;
  InheritedOocQueryScope(InheritedOocQueryScope&&) = delete;
  InheritedOocQueryScope& operator=(InheritedOocQueryScope&&) = delete;
  ~InheritedOocQueryScope();

 private:
  OocQueryScope* prev_scope_{nullptr};
};

// Coordinates process-wide tracked RAM across buffer pool storage, columnar
// caches, and query execution operators under a single hard/soft cap
// (configurable via TINYLAMB_MEMORY_LIMIT_BYTES, default 16 GiB).
class ProcessMemoryBudget {
 public:
  static constexpr size_t kDefaultLimitBytes = size_t{16} << 30;  // 16 GiB
  static ProcessMemoryBudget& Global();

  [[nodiscard]] bool Unlimited() const noexcept {
    return limit_.load(std::memory_order_acquire) == 0;
  }
  [[nodiscard]] size_t Limit() const noexcept {
    return limit_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t SoftLimit() const noexcept {
    const size_t l = limit_.load(std::memory_order_acquire);
    return ComputeSoftLimit(l);
  }
  [[nodiscard]] size_t RssWarnLimit() const noexcept {
    // T1383: single source of truth for the ADR 0003 "RSS 警戒" threshold
    // (0.875 * limit). Available()/CanReserve()/TryReserveNoFault() (when
    // respect_soft_limit=true) and UnderMemoryPressure() all read it instead
    // of re-deriving the formula.
    const size_t l = limit_.load(std::memory_order_acquire);
    return l == 0 ? static_cast<size_t>(-1)
                  : l - l / 8;  // NOLINT(readability-math-missing-parentheses)
  }
  [[nodiscard]] size_t RssHardLimit() const noexcept {
    // Single source of truth for the hard RSS reserve cap (0.9375 * limit)
    // used when respect_soft_limit=false in TryReserveNoFault().
    const size_t l = limit_.load(std::memory_order_acquire);
    return l == 0 ? static_cast<size_t>(-1)
                  : l - l / 16;  // NOLINT(readability-math-missing-parentheses)
  }

  [[nodiscard]] size_t StorageUsed() const noexcept {
    return storage_used_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t ColumnarUsed() const noexcept {
    return columnar_used_.load(std::memory_order_acquire);
  }
  // Cumulative kColumnar bytes released on the calling thread through
  // Global(). Used by columnar reclaim hooks so concurrent releases on other
  // threads cannot spoof reclaim progress.
  [[nodiscard]] static size_t ThreadColumnarReleasedBytes() noexcept;
  [[nodiscard]] size_t QueryUsed() const noexcept {
    return query_used_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t TxUsed() const noexcept {
    return tx_used_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t TotalUsed() const noexcept {
    return total_used_.load(std::memory_order_acquire);
  }

  [[nodiscard]] size_t StoragePeak() const noexcept {
    return storage_peak_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t ColumnarPeak() const noexcept {
    return columnar_peak_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t QueryPeak() const noexcept {
    return query_peak_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t TxPeak() const noexcept {
    return tx_peak_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t TotalPeak() const noexcept {
    return total_peak_.load(std::memory_order_acquire);
  }
  [[nodiscard]] uint64_t PeakRssBytes() const noexcept {
    return peak_rss_bytes_.load(std::memory_order_acquire);
  }
  [[nodiscard]] uint64_t PeakUnaccountedRssBytes() const noexcept {
    return peak_unaccounted_rss_bytes_.load(std::memory_order_acquire);
  }
  [[nodiscard]] uint64_t CurrentUnaccountedRssBytes() const noexcept;
  void ResetPeaks() noexcept;

  // Global OOC telemetry helpers (also forwards to OocQueryScope::Current()).
  void RecordOperatorPeakBytes(size_t bytes) noexcept;
  void RecordSpillBytes(size_t bytes) noexcept;
  void RecordPartitionDepth(uint32_t depth) noexcept;
  void RecordSkewFallback() noexcept;
  void RecordReclaim(size_t bytes) noexcept;
  [[nodiscard]] OocTelemetrySnapshot TelemetrySnapshot() const noexcept;

  // Returns the configured target byte limit / guaranteed floor for a pool.
  [[nodiscard]] size_t StoragePoolLimit() const noexcept;
  [[nodiscard]] size_t ColumnarPoolLimit() const noexcept;
  [[nodiscard]] size_t PoolFloorBytes(MemoryPoolKind pool) const noexcept;
  // Registers fixed outbound socket-buffer reserve (`max_connections *
  // per_connection_buffer_bytes`) into the D1 `kTx` floor (ooca-v2.md §5.6).
  // Returns false on overflow, leaving existing reservations intact. Callers
  // must pair each successful `TryAddServerBufferFloorBytes(n)` with exactly
  // one `SubServerBufferFloorBytes(n)` (or use `ScopedServerBufferFloor`).
  [[nodiscard]] bool TryAddServerBufferFloorBytes(size_t bytes) noexcept {
    size_t cur = server_tx_floor_.load(std::memory_order_acquire);
    while (bytes <= std::numeric_limits<size_t>::max() - cur) {
      if (server_tx_floor_.compare_exchange_weak(cur, cur + bytes,
                                                 std::memory_order_release,
                                                 std::memory_order_acquire)) {
        return true;
      }
    }
    return false;
  }
  void SubServerBufferFloorBytes(size_t bytes) noexcept {
    if (bytes == 0) {
      return;
    }
    size_t cur = server_tx_floor_.load(std::memory_order_acquire);
    while (!server_tx_floor_.compare_exchange_weak(
        cur, cur >= bytes ? cur - bytes : 0, std::memory_order_release,
        std::memory_order_acquire)) {
    }
  }
  // RAII guard pairing TryAddServerBufferFloorBytes / SubServerBufferFloorBytes
  // so a rejected add never triggers a mismatched subtract on scope exit.
  class ScopedServerBufferFloor {
   public:
    ScopedServerBufferFloor() noexcept = default;
    ScopedServerBufferFloor(ProcessMemoryBudget& budget, size_t bytes) noexcept
        : budget_(&budget),
          reserved_(budget.TryAddServerBufferFloorBytes(bytes) ? bytes : 0),
          acquired_(reserved_ == bytes) {}
    ScopedServerBufferFloor(const ScopedServerBufferFloor&) = delete;
    ScopedServerBufferFloor& operator=(const ScopedServerBufferFloor&) = delete;
    ScopedServerBufferFloor(ScopedServerBufferFloor&& other) noexcept
        : budget_(other.budget_),
          reserved_(other.reserved_),
          acquired_(other.acquired_) {
      other.budget_ = nullptr;
      other.reserved_ = 0;
      other.acquired_ = false;
    }
    ScopedServerBufferFloor& operator=(
        ScopedServerBufferFloor&& other) noexcept {
      if (this != &other) {
        Release();
        budget_ = other.budget_;
        reserved_ = other.reserved_;
        acquired_ = other.acquired_;
        other.budget_ = nullptr;
        other.reserved_ = 0;
        other.acquired_ = false;
      }
      return *this;
    }
    ~ScopedServerBufferFloor() { Release(); }
    [[nodiscard]] bool ok() const noexcept { return acquired_; }
    [[nodiscard]] size_t bytes() const noexcept { return reserved_; }
    void Release() noexcept {
      if (budget_ != nullptr && reserved_ > 0) {
        budget_->SubServerBufferFloorBytes(reserved_);
      }
      budget_ = nullptr;
      reserved_ = 0;
      acquired_ = false;
    }

   private:
    ProcessMemoryBudget* budget_{nullptr};
    size_t reserved_{0};
    bool acquired_{false};
  };
  [[nodiscard]] size_t ServerBufferFloorBytes() const noexcept {
    return server_tx_floor_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t EffectivePoolMaxBytes(
      MemoryPoolKind pool) const noexcept;
  [[nodiscard]] size_t EmergencyUsed() const noexcept {
    return emergency_used_.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t EmergencyLimit() const noexcept {
    return emergency_limit_.load(std::memory_order_acquire);
  }

  // Approximate available headroom considering both tracked usage and sampled
  // OS RSS against Limit().
  // Estimated headroom from accounting and the most recent RSS sample.
  // Before sampling, RSS headroom uses the warning cap. Reservation paths
  // enforce the budget and may refresh the RSS sample.
  [[nodiscard]] size_t Available() const noexcept;

  // True if `bytes` could be admitted into `pool` under the soft cap and the
  // most recent cached OS RSS sample (pure read; does not refresh /proc —
  // reservation paths and UnderMemoryPressure() refresh the sample).
  [[nodiscard]] bool CanReserve(MemoryPoolKind pool,
                                size_t bytes) const noexcept;
  [[nodiscard]] bool CanReserve(size_t bytes) const noexcept {
    return CanReserve(MemoryPoolKind::kQuery, bytes);
  }

  // Atomically reserves `bytes` against both total process headroom (up to
  // hard Limit() for query spills / soft limit depending on
  // `respect_soft_limit`) and the pool counter. Returns false without modifying
  // counters when full.
  [[nodiscard]] bool TryReserve(MemoryPoolKind pool, size_t bytes,
                                bool respect_soft_limit = true) noexcept;
  // Accounting-only reservation: does NOT consume a fault-injection countdown.
  // Use for memory charges whose failure is absorbed by ReserveEmergency (so
  // injecting there would fire the probe with no observable effect).
  [[nodiscard]] bool TryReserveNoFault(MemoryPoolKind pool, size_t bytes,
                                       bool respect_soft_limit = true) noexcept;
  [[nodiscard]] bool TryReserve(size_t bytes) noexcept {
    return TryReserve(MemoryPoolKind::kQuery, bytes,
                      /*respect_soft_limit=*/true);
  }

  // Attempts TryReserve; if denied due to pressure, runs non-blocking reclaim
  // hooks in ADR 0003 order (kColumnar -> kCleanStorage -> kSpillableQuery)
  // and retries. Populate `status_out` with StatusCode::kMemoryLimitExceeded
  // (including requested bytes, limit, and pool name) on final rejection.
  [[nodiscard]] bool TryReserveWithReclaim(MemoryPoolKind pool, size_t bytes,
                                           Status* status_out = nullptr);

  // Small must-succeed emergency reserve (metadata, error paths, recovery).
  // T1835: enforces EmergencyLimit() CENTRALLY on the aggregate ledger —
  // returns false (without touching any counter) once the running
  // emergency_used_ total plus `bytes` would exceed the limit. Callers must
  // only pair a later ReleaseEmergency with a reserve that returned true;
  // a rejected reserve means the bytes are real but untracked, which beats
  // pretending the design cap applies only to whichever two callers
  // pre-checked their single request against EmergencyLimit().
  bool ReserveEmergency(MemoryPoolKind pool, size_t bytes) noexcept;
  void ReleaseEmergency(MemoryPoolKind pool, size_t bytes) noexcept;

  // Non-blocking reclaim hook registration (ADR 0003). Hooks must not wait on
  // contended mutexes/latches (use try_lock).
  uint64_t RegisterReclaimHook(ReclaimStage stage, ReclaimCallback cb,
                               ReclaimRecency recency = {});
  void UnregisterReclaimHook(uint64_t hook_id);

  // Parsed pool budget configuration computed from environment variables.
  // Exposed so unit tests can verify limit/floor invariants directly.
  struct PoolBudgetConfig {
    size_t limit{0};
    size_t storage_limit{0};
    size_t columnar_limit{0};
    size_t storage_floor{0};
    size_t columnar_floor{0};
    size_t query_floor{0};
    size_t tx_floor{0};
    size_t emergency_limit{0};
  };
  [[nodiscard]] static PoolBudgetConfig ComputeConfigFromEnv() noexcept;

  // Release listener registration (used by QueryMemoryCoordinator wakeup).
  // Callbacks run synchronously on the thread that releases budgeted memory.
  // UnregisterReleaseListener removes the entry from future invocations but
  // does NOT wait for a callback already in flight on another thread, so a
  // callback must not capture the registrant's `this`; capture a weak_ptr or
  // otherwise keep the callback valid independent of the owner's lifetime
  // (see QueryMemoryCoordinator's weak_signal capture in query_grant.cpp).
  // When `only_when_waiters_active` is true, Release() skips invoking this
  // listener entirely while ActiveReleaseWaiters() == 0.
  uint64_t RegisterReleaseListener(ReleaseNotifyCallback cb,
                                   bool only_when_waiters_active = false);
  void UnregisterReleaseListener(uint64_t listener_id);

  // Tracks threads actively waiting in QueryMemoryCoordinator::AcquireGrant so
  // ProcessMemoryBudget::Release() skips release-listener dispatch on the
  // common no-waiter path without risking lost wakeups.
  void BeginReleaseWait() noexcept {
    active_waiters_.fetch_add(1, std::memory_order_seq_cst);
    std::atomic_thread_fence(std::memory_order_seq_cst);
  }
  void EndReleaseWait() noexcept {
    active_waiters_.fetch_sub(1, std::memory_order_release);
  }
  [[nodiscard]] uint32_t ActiveReleaseWaiters() const noexcept {
    return active_waiters_.load(std::memory_order_acquire);
  }
  class ScopedReleaseWait {
   public:
    explicit ScopedReleaseWait(ProcessMemoryBudget* budget) noexcept
        : budget_(budget) {
      if (budget_ != nullptr) {
        budget_->BeginReleaseWait();
      }
    }
    ScopedReleaseWait(const ScopedReleaseWait&) = delete;
    ScopedReleaseWait& operator=(const ScopedReleaseWait&) = delete;
    ScopedReleaseWait(ScopedReleaseWait&&) = delete;
    ScopedReleaseWait& operator=(ScopedReleaseWait&&) = delete;
    ~ScopedReleaseWait() {
      if (budget_ != nullptr) {
        budget_->EndReleaseWait();
      }
    }

   private:
    ProcessMemoryBudget* budget_{nullptr};
  };

  void ReserveForced(MemoryPoolKind pool, size_t bytes) noexcept;
  void Release(MemoryPoolKind pool, size_t bytes) noexcept;

  // Overrides per-pool minimum floors for tests (ADR 0003).
  void SetPoolFloorsForTest(size_t storage_floor, size_t columnar_floor,
                            size_t query_floor, size_t tx_floor) noexcept;

  // Tracked reservations signal pressure at SoftLimit() (approximately 80%).
  // Sampled RSS, when enabled, signals pressure at RssWarnLimit() (87.5%).
  [[nodiscard]] bool UnderMemoryPressure() const noexcept;

  // Refreshes and returns sampled process RSS in bytes (throttled across high
  // call frequency unless `force_refresh` is true).
  [[nodiscard]] uint64_t SampledRssBytes(
      bool force_refresh = false) const noexcept;

  // T1965: pure-read view of the last SampledRssBytes() value. Unlike the
  // sampler this neither advances the sample tick, reads /proc, nor moves
  // peak telemetry, so const getters (Available()/CanReserve()) can consult
  // RSS pressure without the observation itself changing what a later
  // observation sees. Returns 0 (no pressure signal) while RSS checking is
  // disabled or nothing has been sampled yet; the enforcement paths
  // (TryReserve*/UnderMemoryPressure) keep refreshing the sample.
  [[nodiscard]] uint64_t CachedRssBytes() const noexcept {
    if (!check_rss_pressure_.load(std::memory_order_acquire)) {
      return 0;
    }
    return last_rss_bytes_.load(std::memory_order_acquire);
  }

  // Overrides limits and zeroes pool usage counters for unit tests. If
  // `limit_bytes` == 0, process-level limits are disabled.
  void ResetForTest(size_t limit_bytes, size_t storage_limit_bytes = 0,
                    size_t columnar_limit_bytes = 0,
                    bool check_rss_pressure = false) noexcept;
  void ApplyConfigForTest(const PoolBudgetConfig& cfg,
                          bool check_rss_pressure = false) noexcept;

  // Default directory for large temporary spill files when TINYLAMB_TEMP is
  // unset. Callers creating disk-backed DBs can register their DB directory so
  // large spills stay on the same filesystem instead of overflowing /tmp tmpfs.
  static void SetDefaultTempDirectory(const std::filesystem::path& dir);
  static std::filesystem::path ResolveTempDirectory();

  // P0 test / fault-injection knobs (env-initialized, programmatically
  // overridable in unit tests without restarting the process).
  [[nodiscard]] size_t OpMemoryOverrideBytes() const noexcept {
    return op_memory_override_bytes_.load(std::memory_order_acquire);
  }
  [[nodiscard]] bool AlwaysSpillEnabled() const noexcept {
    return always_spill_enabled_.load(std::memory_order_acquire);
  }
  static constexpr size_t kMalformedTempLimitFallbackBytes = size_t{1} << 30;

  // Parses TINYLAMB_TEMP_LIMIT_BYTES: unset/empty or explicit "0" means
  // unlimited (0), valid unsigned integers set that cap, and malformed values
  // log a warning and fall back to a finite conservative cap rather than
  // silently disabling the limit.
  [[nodiscard]] static size_t ParseTempLimitBytes(const char* raw) noexcept;

  [[nodiscard]] size_t TempLimitBytes() const noexcept {
    return temp_limit_bytes_.load(std::memory_order_acquire);
  }
  // Process-wide aggregate temporary spill disk usage across all SpillStore
  // instances participating in the global temp limit (ADR 0005 / ADR 0007).
  [[nodiscard]] size_t TempBytesUsed() const noexcept {
    return temp_bytes_used_.load(std::memory_order_acquire);
  }
  [[nodiscard]] bool TryReserveTempBytes(size_t bytes,
                                         size_t limit_bytes) noexcept;
  void ReleaseTempBytes(size_t bytes) noexcept;
  [[nodiscard]] bool ConsumeInjectedMemoryFailure() noexcept;
  [[nodiscard]] bool ConsumeInjectedSpillIoFailure() noexcept;

  void SetTestOpMemoryBytes(size_t bytes) noexcept {
    op_memory_override_bytes_.store(bytes, std::memory_order_release);
  }
  void SetTestAlwaysSpill(bool enabled) noexcept {
    always_spill_enabled_.store(enabled, std::memory_order_release);
  }
  void SetTestTempLimitBytes(size_t bytes) noexcept {
    temp_limit_bytes_.store(bytes, std::memory_order_release);
  }
  // Overrides the storage / columnar pool caps without touching the usage
  // counters (unlike ResetForTest), so a fuzzer can shrink or grow the
  // buffer pool while databases are open and keep the cap across a
  // crash-reopen (recovery then runs under the same cap).  `0` restores the
  // proportional default (`limit / 4` / `limit / 2`, or `4 GiB` / `8 GiB`
  // when unlimited).
  void SetStoragePoolLimitForTest(size_t bytes) noexcept;
  void SetColumnarPoolLimitForTest(size_t bytes) noexcept;
  // If `countdown` > 0, the `countdown`-th reservation / spill I/O call
  // fails once (countdown == 0 disables injection).
  void SetTestMemoryFailCountdown(uint64_t countdown) noexcept {
    inject_memory_fail_countdown_.store(countdown, std::memory_order_release);
  }
  void SetTestSpillIoFailCountdown(uint64_t countdown) noexcept {
    inject_spill_io_fail_countdown_.store(countdown, std::memory_order_release);
  }
  void ResetTestKnobs() noexcept;

 private:
  static constexpr size_t ComputeSoftLimit(size_t limit) noexcept {
    return limit == 0 ? static_cast<size_t>(-1) : (limit / 5) * 4;
  }

  ProcessMemoryBudget();

  static void UpdatePeak(std::atomic<size_t>& peak, size_t val) noexcept;
  void RecordRssObservation(uint64_t rss_bytes) const noexcept;
  std::atomic<size_t>& PoolCounter(MemoryPoolKind pool) noexcept;
  const std::atomic<size_t>& PoolCounter(MemoryPoolKind pool) const noexcept;
  std::atomic<size_t>& PoolPeakCounter(MemoryPoolKind pool) noexcept;
  [[nodiscard]] size_t PoolLimitFor(MemoryPoolKind pool) const noexcept;
  [[nodiscard]] size_t ProtectedFloorForOthers(
      MemoryPoolKind pool) const noexcept;
  size_t InvokeReclaimStageUnlocked(ReclaimStage stage,
                                    size_t target_bytes) noexcept;
  size_t InvokeReclaimStage(ReclaimStage stage, size_t target_bytes) noexcept;
  size_t InvokeReclaimHooks(size_t target_bytes) noexcept;
  void NotifyReleaseListeners();
  // Rebuild the lock-free listener snapshot; caller must hold hooks_mu_.
  void PublishReleaseListenerView();

  struct ReclaimHookEntry {
    uint64_t id{0};
    ReclaimStage stage{ReclaimStage::kColumnar};
    ReclaimCallback cb;
    ReclaimRecency recency;
  };
  struct ReleaseListenerEntry {
    uint64_t id{0};
    ReleaseNotifyCallback cb;
    bool only_when_waiters_active{false};
  };

  // Read-mostly configuration atomics grouped away from hot write counters to
  // eliminate cross-core false sharing.
  alignas(64) std::atomic<size_t> limit_{kDefaultLimitBytes};
  std::atomic<size_t> storage_limit_{size_t{4} << 30};
  std::atomic<size_t> columnar_limit_{0};
  std::atomic<size_t> storage_floor_{0};
  std::atomic<size_t> columnar_floor_{0};
  std::atomic<size_t> query_floor_{0};
  std::atomic<size_t> tx_floor_{0};
  std::atomic<size_t> server_tx_floor_{0};
  // T1845: one-shot advisory so PoolFloorBytes' kTx clamp is never silent,
  // yet never spams the query hot path.
  mutable std::atomic<bool> tx_floor_clamp_warned_{false};
  std::atomic<size_t> emergency_limit_{size_t{64} << 20};
  std::atomic<bool> check_rss_pressure_{true};
  std::atomic<size_t> op_memory_override_bytes_{0};
  std::atomic<bool> always_spill_enabled_{false};
  std::atomic<size_t> temp_limit_bytes_{0};
  std::atomic<uint64_t> inject_memory_fail_countdown_{0};
  std::atomic<uint64_t> inject_spill_io_fail_countdown_{0};

  // Hot mutable pool usage and peak counters separated onto distinct 64-byte
  // cache lines so parallel operators updating different pools do not bounce
  // cache lines across cores.
  alignas(64) std::atomic<size_t> storage_used_{0};
  alignas(64) std::atomic<size_t> columnar_used_{0};
  alignas(64) std::atomic<size_t> query_used_{0};
  alignas(64) std::atomic<size_t> tx_used_{0};
  alignas(64) std::atomic<size_t> total_used_{0};
  alignas(64) std::atomic<size_t> emergency_used_{0};
  alignas(64) std::atomic<size_t> temp_bytes_used_{0};
  alignas(64) std::atomic<size_t> storage_peak_{0};
  alignas(64) std::atomic<size_t> columnar_peak_{0};
  alignas(64) std::atomic<size_t> query_peak_{0};
  alignas(64) std::atomic<size_t> tx_peak_{0};
  alignas(64) std::atomic<size_t> total_peak_{0};

  // Isolated RSS sampling state so fast paths stay read-only unless a thread's
  // local tick or 2 ms interval triggers a single-flight refresh.
  alignas(64) mutable std::atomic<uint64_t> rss_sample_epoch_{0};
  alignas(64) mutable std::atomic<uint64_t> last_rss_bytes_{0};
  alignas(64) mutable std::atomic<int64_t> last_rss_ns_{0};
  alignas(64) mutable std::atomic<bool> rss_sampling_{false};
  mutable std::atomic<uint64_t> peak_rss_bytes_{0};
  mutable std::atomic<uint64_t> peak_unaccounted_rss_bytes_{0};

  alignas(64) mutable std::mutex hooks_mu_;
  uint64_t next_hook_id_{1};
  std::vector<ReclaimHookEntry> reclaim_hooks_;
  std::vector<ReleaseListenerEntry> release_listeners_;
  // Copy-on-write snapshot of the (filtered, non-null) release listeners so
  // Release() stays off hooks_mu_: active_waiters_ and
  // unconditional_release_listener_count_ short-circuit the common no-waiter
  // path before loading release_view_. Published only under hooks_mu_.
  alignas(64) std::atomic<uint32_t> active_waiters_{0};
  alignas(64) std::atomic<uint64_t> unconditional_release_listener_count_{0};
  std::atomic<uint64_t> release_listener_count_{0};
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
  std::atomic<std::shared_ptr<const std::vector<ReleaseListenerEntry>>>
      release_view_;
#else
  std::shared_ptr<const std::vector<ReleaseListenerEntry>> release_view_;
#endif

  alignas(64) OocQueryMetrics telemetry_{};
};

class ScopedReclaimHook {
 public:
  ScopedReclaimHook() = default;
  ScopedReclaimHook(ReclaimStage stage, ReclaimCallback cb,
                    ReclaimRecency recency = {});
  ScopedReclaimHook(const ScopedReclaimHook&) = delete;
  ScopedReclaimHook& operator=(const ScopedReclaimHook&) = delete;
  ScopedReclaimHook(ScopedReclaimHook&& other) noexcept : id_(other.id_) {
    other.id_ = 0;
  }
  ScopedReclaimHook& operator=(ScopedReclaimHook&& other) noexcept {
    if (this != &other) {
      // Reset() only unregisters the hook *this* currently owns. `other`'s
      // registration stays live in the budget while its id moves here, so
      // there is no unregister/re-register window in which a reclaim Publish
      // could miss the columnar-cache hook.
      Reset();
      id_ = other.id_;
      other.id_ = 0;
    }
    return *this;
  }
  ~ScopedReclaimHook() { Reset(); }

  void Reset();

 private:
  uint64_t id_{0};
};

class ProcessMemoryCharge {
 public:
  explicit ProcessMemoryCharge(MemoryPoolKind pool = MemoryPoolKind::kQuery,
                               size_t bytes = 0, bool forced = false) noexcept;
  ProcessMemoryCharge(const ProcessMemoryCharge&) = delete;
  ProcessMemoryCharge& operator=(const ProcessMemoryCharge&) = delete;
  ProcessMemoryCharge(ProcessMemoryCharge&& other) noexcept
      : pool_(other.pool_), bytes_(other.bytes_), valid_(other.valid_) {
    other.bytes_ = 0;
    other.valid_ = false;
  }
  ProcessMemoryCharge& operator=(ProcessMemoryCharge&& other) noexcept;
  ~ProcessMemoryCharge() { ReleaseAll(); }

  [[nodiscard]] bool TryAdd(size_t bytes,
                            bool respect_soft_limit = true) noexcept;
  [[nodiscard]] bool TryAddWithReclaim(size_t bytes);
  void AddForced(size_t bytes) noexcept;
  void Release(size_t bytes) noexcept;
  // Returns void by design: releasing accounting is unconditional and has no
  // failure to report — there is no Status to check or drop here.
  void ReleaseAll() noexcept;
  size_t TransferTo(ProcessMemoryCharge& dst, size_t bytes) noexcept {
    if (this == &dst || pool_ != dst.pool_) {
      return 0;
    }
    const size_t xfer = std::min(
        {bytes, bytes_, std::numeric_limits<size_t>::max() - dst.bytes_});
    bytes_ -= xfer;
    dst.bytes_ += xfer;
    return xfer;
  }
  [[nodiscard]] size_t Bytes() const noexcept { return bytes_; }
  // True when the most recent reservation through this handle succeeded
  // (ctor, TryAdd, TryAddWithReclaim, AddForced, including the 0-byte forms).
  // A failed reservation leaves the charge not holding those bytes and flips
  // this flag (T1838); a later successful reservation flips it back so a
  // recovered charge reports Ok(). Ok() is therefore NOT an accumulator of
  // every past failure — a retry is expected to clear a transient one.
  [[nodiscard]] bool Ok() const noexcept { return valid_; }

 private:
  MemoryPoolKind pool_;
  size_t bytes_{0};
  bool valid_{true};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_MEMORY_BUDGET_HPP
