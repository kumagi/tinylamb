/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_COMMON_MEMORY_BUDGET_HPP
#define TINYLAMB_COMMON_MEMORY_BUDGET_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <iosfwd>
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
  constexpr std::array<std::string_view, 4> kNames = {"storage", "columnar",
                                                      "query", "tx"};
  const auto idx = static_cast<size_t>(pool);
  return idx < kNames.size() ? kNames[idx] : "unknown";
}

// Priority within a pool. Only kColumnar distinguishes them: kHigh (JIT code
// and metadata) may use the reserve held back from kNormal (table caches).
// kHigh on any other pool behaves exactly like kNormal.
enum class MemoryReservePriority : uint8_t {
  kNormal = 0,
  kHigh = 1,
};

// Reclaim order (ADR 0003); hooks must use try_lock and never block.
// Table caches go first and compiled code last among caches, so a kNormal
// kColumnar reservation never reaches kCodegen or kSpillableQuery.
enum class ReclaimStage : uint8_t {
  kColumnar = 0,
  kQueryMetadataCache = 1,
  kCleanStorage = 2,
  kCodegen = 3,
  kSpillableQuery = 4,
};

using ReclaimRecency = std::shared_ptr<std::atomic<uint64_t>>;
using ReclaimCallback = std::function<size_t(size_t target_bytes)>;
using ReleaseNotifyCallback = std::function<void()>;

struct OocTelemetrySnapshot {
  uint64_t selection_compactions{0};
  uint64_t compacted_rows{0};
  uint64_t compacted_bytes{0};
  uint64_t copied_bytes{0};
  uint64_t materialized_bytes{0};
  uint64_t decoded_bytes{0};
  uint64_t tlcs_requested_bytes{0};
  uint64_t tlcs_pread_bytes{0};
  uint64_t tlcs_pread_calls{0};
  uint64_t tlcs_mapped_bytes{0};
  uint64_t row_conversions{0};
  uint64_t grant_denials{0};
  uint64_t max_denied_bytes{0};
  uint64_t serial_work_ns{0};
  uint64_t barrier_wait_ns{0};
  // Nonempty, sealed spill partitions. Each Grace side and each level is
  // a separate observation. Segments from peer builders form one partition.
  uint64_t partition_count{0};
  uint64_t partition_bytes{0};
  uint64_t min_partition_bytes{0};
  uint64_t max_partition_bytes{0};
  uint64_t spill_repartition_bytes{0};
  size_t op_peak_bytes{0};
  uint64_t spill_bytes{0};
  uint64_t spill_ops{0};
  // Successful SpillStore reads, counted once per nonempty Read even
  // across multiple runs. Times sum synchronous PreadAll/PwriteAll work
  // across workers and include page-cache hits, not just device waits.
  uint64_t spill_read_bytes{0};
  uint64_t spill_read_ops{0};
  uint64_t spill_read_ns{0};
  uint64_t spill_write_ns{0};
  uint32_t max_partition_depth{0};
  uint64_t skew_fallbacks{0};
  uint64_t reclaim_calls{0};
  uint64_t reclaim_bytes{0};

  void ExplainPressure(std::ostream& out) const;
};

struct OocQueryMetrics {
  std::atomic<uint64_t> selection_compactions{0};
  std::atomic<uint64_t> compacted_rows{0};
  std::atomic<uint64_t> compacted_bytes{0};
  std::atomic<uint64_t> copied_bytes{0};
  std::atomic<uint64_t> materialized_bytes{0};
  std::atomic<uint64_t> decoded_bytes{0};
  std::atomic<uint64_t> tlcs_requested_bytes{0};
  std::atomic<uint64_t> tlcs_pread_bytes{0};
  std::atomic<uint64_t> tlcs_pread_calls{0};
  std::atomic<uint64_t> tlcs_mapped_bytes{0};
  std::atomic<uint64_t> row_conversions{0};
  std::atomic<uint64_t> grant_denials{0};
  std::atomic<uint64_t> max_denied_bytes{0};
  std::atomic<uint64_t> serial_work_ns{0};
  std::atomic<uint64_t> barrier_wait_ns{0};
  std::atomic<uint64_t> partition_count{0};
  std::atomic<uint64_t> partition_bytes{0};
  std::atomic<uint64_t> min_partition_bytes{0};
  std::atomic<uint64_t> max_partition_bytes{0};
  std::atomic<uint64_t> spill_repartition_bytes{0};
  alignas(64) std::atomic<size_t> op_peak_bytes{0};
  alignas(64) std::atomic<uint64_t> spill_bytes{0};
  std::atomic<uint64_t> spill_ops{0};
  std::atomic<uint64_t> spill_read_bytes{0};
  std::atomic<uint64_t> spill_read_ops{0};
  std::atomic<uint64_t> spill_read_ns{0};
  std::atomic<uint64_t> spill_write_ns{0};
  alignas(64) std::atomic<uint32_t> max_partition_depth{0};
  std::atomic<uint64_t> skew_fallbacks{0};
  alignas(64) std::atomic<uint64_t> reclaim_calls{0};
  std::atomic<uint64_t> reclaim_bytes{0};

  void RecordOperatorPeakBytes(size_t bytes) noexcept;
  void RecordSpillBytes(size_t bytes, uint64_t write_ns = 0) noexcept;
  void RecordSpillRead(size_t bytes, uint64_t read_ns) noexcept;
  void RecordPartitionDepth(uint32_t depth) noexcept;
  void RecordSkewFallback() noexcept;
  void RecordReclaim(size_t bytes) noexcept;
  [[nodiscard]] OocTelemetrySnapshot Snapshot() const noexcept;
};

class QueryMemoryGrant;

class OocQueryScope {
 public:
  explicit OocQueryScope(OocQueryMetrics* metrics,
                         QueryMemoryGrant* grant = nullptr) noexcept;
  // The granting execution context outlives this scope and its worker team.
  [[nodiscard]] QueryMemoryGrant* Grant() const noexcept { return grant_; }
  OocQueryScope(const OocQueryScope&) = delete;
  OocQueryScope& operator=(const OocQueryScope&) = delete;
  OocQueryScope(OocQueryScope&&) = delete;
  OocQueryScope& operator=(OocQueryScope&&) = delete;
  ~OocQueryScope();

  // One update per compacted batch, including enclosing query frames.
  static void RecordCompaction(size_t rows, size_t bytes) noexcept;
  // Materialization is the subset of copies that resolves a row map.
  static void RecordCopy(size_t bytes, bool materialized) noexcept;
  static void RecordDecode(size_t bytes) noexcept;
  // Logical bytes consumed from TLCS and bytes returned by one pread.
  // Prefetch transfers without consuming. Slab and mmap views consume
  // without a transfer. Neither measures physical device traffic.
  static void RecordTlcsRead(size_t requested, size_t transferred,
                             bool mapped) noexcept;
  // One failed TryConsume attempt, even if a smaller retry succeeds.
  static void RecordGrantDenial(size_t bytes) noexcept;
  // Records columnar-to-Row conversions (e.g. DataChunk::RowAt).
  static void RecordRowConversion(size_t rows = 1) noexcept;
  // Records time spent in defined serial Combine/Finalize/index-build sections.
  static void RecordSerialWorkNs(uint64_t ns) noexcept;
  // Records per-worker synchronization / barrier wait time (summed across
  // workers, distinct from wall-clock duration).
  static void RecordBarrierWaitNs(uint64_t ns) noexcept;
  // Record encoded bytes only after finishing the logical partition.
  static void RecordSpillPartition(uint64_t bytes,
                                   bool repartition = false) noexcept;

  [[nodiscard]] static OocQueryMetrics* Current() noexcept;
  [[nodiscard]] static OocQueryScope* CurrentScope() noexcept;
  [[nodiscard]] OocQueryMetrics* Metrics() const noexcept { return metrics_; }
  [[nodiscard]] OocQueryScope* PrevScope() const noexcept {
    return prev_scope_;
  }

 private:
  QueryMemoryGrant* grant_;
  OocQueryMetrics* metrics_{nullptr};
  OocQueryScope* prev_scope_{nullptr};
};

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

// Coordinates process-wide tracked RAM across buffer pool, columnar caches,
// and query execution operators.
class ProcessMemoryBudget {  // NOLINT(clang-analyzer-optin.performance.Padding)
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
    return ComputeSoftLimit(Limit());
  }
  [[nodiscard]] size_t RssWarnLimit() const noexcept {
    return MarginLimit(Limit(), 3);
  }
  [[nodiscard]] size_t RssHardLimit() const noexcept {
    return MarginLimit(Limit(), 4);
  }

  [[nodiscard]] size_t StorageUsed() const noexcept {
    return PoolUsed(MemoryPoolKind::kStorage);
  }
  [[nodiscard]] size_t ColumnarUsed() const noexcept {
    return PoolUsed(MemoryPoolKind::kColumnar);
  }
  [[nodiscard]] static size_t ThreadColumnarReleasedBytes() noexcept;
  [[nodiscard]] size_t QueryUsed() const noexcept {
    return PoolUsed(MemoryPoolKind::kQuery);
  }
  [[nodiscard]] size_t TxUsed() const noexcept {
    return PoolUsed(MemoryPoolKind::kTx);
  }
  [[nodiscard]] size_t TotalUsed() const noexcept {
    return total_used_.load(std::memory_order_acquire);
  }

  [[nodiscard]] size_t StoragePeak() const noexcept {
    return PoolPeak(MemoryPoolKind::kStorage);
  }
  [[nodiscard]] size_t ColumnarPeak() const noexcept {
    return PoolPeak(MemoryPoolKind::kColumnar);
  }
  [[nodiscard]] size_t QueryPeak() const noexcept {
    return PoolPeak(MemoryPoolKind::kQuery);
  }
  [[nodiscard]] size_t TxPeak() const noexcept {
    return PoolPeak(MemoryPoolKind::kTx);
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

  void RecordOperatorPeakBytes(size_t bytes) noexcept;
  void RecordSpillBytes(size_t bytes, uint64_t write_ns = 0) noexcept;
  void RecordSpillRead(size_t bytes, uint64_t read_ns) noexcept;
  void RecordPartitionDepth(uint32_t depth) noexcept;
  void RecordSkewFallback() noexcept;
  void RecordReclaim(size_t bytes) noexcept;
  [[nodiscard]] OocTelemetrySnapshot TelemetrySnapshot() const noexcept;

  [[nodiscard]] size_t StoragePoolLimit() const noexcept {
    return pool_cap_[0].load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t ColumnarPoolLimit() const noexcept {
    return pool_cap_[1].load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t PoolFloorBytes(MemoryPoolKind pool) const noexcept;
  [[nodiscard]] bool TryAddServerBufferFloorBytes(size_t bytes) noexcept;
  void SubServerBufferFloorBytes(size_t bytes) noexcept;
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
  [[nodiscard]] size_t Available() const noexcept;
  [[nodiscard]] bool CanReserve(
      MemoryPoolKind pool, size_t bytes,
      MemoryReservePriority priority =
          MemoryReservePriority::kNormal) const noexcept;
  [[nodiscard]] bool CanReserve(size_t bytes) const noexcept {
    return CanReserve(MemoryPoolKind::kQuery, bytes);
  }
  [[nodiscard]] bool IsQueryRequestTight(size_t bytes) const noexcept;
  [[nodiscard]] bool TryReserve(
      MemoryPoolKind pool, size_t bytes, bool respect_soft_limit = true,
      MemoryReservePriority priority = MemoryReservePriority::kNormal) noexcept;
  // Never runs fault injection or reclaim hooks. A soft-limit reservation
  // within the caller's own unused floor (kHigh kColumnar: within the unused
  // kHigh reserve) is not held back by the kStorage/kTx floors lent to
  // query grants (see TryReserveGrantBytes).
  [[nodiscard]] bool TryReserveNoFault(
      MemoryPoolKind pool, size_t bytes, bool respect_soft_limit = true,
      MemoryReservePriority priority = MemoryReservePriority::kNormal) noexcept;
  [[nodiscard]] bool TryReserve(size_t bytes) noexcept {
    return TryReserve(MemoryPoolKind::kQuery, bytes, true);
  }
  [[nodiscard]] bool TryReserveWithReclaim(
      MemoryPoolKind pool, size_t bytes, Status* status_out = nullptr,
      MemoryReservePriority priority = MemoryReservePriority::kNormal);
  [[nodiscard]] bool TryReserveWithReclaim(MemoryPoolKind pool, size_t bytes,
                                           MemoryReservePriority priority,
                                           Status* status_out = nullptr) {
    return TryReserveWithReclaim(pool, bytes, status_out, priority);
  }
  // TryReserveNoFault(pool, bytes, true, priority), then, on failure and
  // outside a reclaim hook, the ReclaimStage::kColumnar table caches alone
  // (never kQueryMetadataCache, kCleanStorage, kCodegen or kSpillableQuery),
  // sized like TryReserveWithReclaim (live tracked and RSS deficits). Does not
  // consume injected faults. A cap deficit of a pool other than kColumnar
  // fails at once: evicting table caches cannot raise it. Safe for callers
  // holding query-grant locks, since kColumnar hooks only try_lock.
  [[nodiscard]] bool TryReserveReclaimingColumnar(
      MemoryPoolKind pool, size_t bytes,
      MemoryReservePriority priority = MemoryReservePriority::kNormal) noexcept;
  // The largest soft-limit reservation of `pool` that CanReserve() accepts
  // right now (cached RSS sample): pool cap, soft limit less the unused
  // floors of the other pools and the held-back kHigh reserve, RSS warn line.
  [[nodiscard]] size_t ReserveHeadroom(
      MemoryPoolKind pool, MemoryReservePriority priority =
                               MemoryReservePriority::kNormal) const noexcept;
  // Tracked kNormal kColumnar bytes that kColumnar reclaim hooks declare
  // they could free: the sum of their `used_bytes` hints (see
  // RegisterReclaimHook), clamped to ColumnarUsed() -
  // ColumnarHighPriorityUsed(). A hook without a hint, and any pinned
  // allocation outside a hooked cache, counts 0, so this is a lower bound and 0
  // when no kColumnar hook carries a hint. Untracked resident pages (mmap) are
  // never counted.
  [[nodiscard]] size_t ReclaimableColumnarBytesEstimate() const noexcept;
  // The kColumnar bytes held back from kNormal reservations (and from other
  // pools' soft-limit headroom) for kHigh ones, clamped to the pool cap.
  [[nodiscard]] size_t ColumnarHighPriorityReserve() const noexcept {
    const size_t reserve =
        columnar_high_prio_reserve_.load(std::memory_order_acquire);
    const size_t cap = pool_cap_[1].load(std::memory_order_acquire);
    return cap > 0 ? std::min(reserve, cap) : reserve;
  }
  // kHigh kColumnar bytes; a subset of ColumnarUsed() and TotalUsed().
  [[nodiscard]] size_t ColumnarHighPriorityUsed() const noexcept {
    return columnar_high_prio_used_.load(std::memory_order_acquire);
  }
  // Monotonic; advances whenever kColumnar bytes are released or a kColumnar,
  // kQueryMetadataCache or kCodegen stage reclaims, so a consumer that failed
  // a kColumnar reservation can tell when retrying may succeed.
  [[nodiscard]] uint64_t ColumnarReleaseEpoch() const noexcept {
    return columnar_reclaim_or_release_epoch_.load(std::memory_order_acquire);
  }
  bool ReserveEmergency(MemoryPoolKind pool, size_t bytes) noexcept;
  void ReleaseEmergency(MemoryPoolKind pool, size_t bytes) noexcept;

  enum class ReclaimPhase : uint8_t {
    kTrimUnused = 0,
    kRequestSpill = 1,
  };
  struct ReclaimCallContext {
    uint64_t epoch{0};
    ReclaimPhase phase{ReclaimPhase::kRequestSpill};
    bool from_pressure{false};
    bool from_waiter{false};
    // Process RSS (not only tracked usage) is over RssWarnLimit(): hooks
    // should also return untracked resident pages (e.g. MADV_DONTNEED).
    bool from_rss_pressure{false};
    // kTrimUnused for a kStorage/kTx floor (or the kHigh reserve) lent to
    // grants: grants may trim idle credit down to 0 instead of 64 KiB.
    bool revoke_lent_floor{false};
    size_t request_bytes{0};
  };
  [[nodiscard]] static ReclaimCallContext CurrentReclaimContext() noexcept;

  // `used_bytes` optionally publishes the bytes the hook holds: it weights
  // kSpillableQuery Phase 1 shares and, for kColumnar hooks, feeds
  // ReclaimableColumnarBytesEstimate().
  uint64_t RegisterReclaimHook(
      ReclaimStage stage, ReclaimCallback cb, ReclaimRecency recency = {},
      std::shared_ptr<const std::atomic<size_t>> used_bytes = {});
  void UnregisterReclaimHook(uint64_t hook_id);

  struct PoolBudgetConfig {
    size_t limit{0};
    size_t storage_limit{0};
    size_t columnar_limit{0};
    size_t storage_floor{0};
    size_t columnar_floor{0};
    size_t query_floor{0};
    size_t tx_floor{0};
    size_t emergency_limit{0};
    size_t columnar_high_prio_reserve{0};
  };
  [[nodiscard]] static PoolBudgetConfig ComputeConfigFromEnv() noexcept;

  uint64_t RegisterReleaseListener(ReleaseNotifyCallback cb,
                                   bool only_when_waiters_active = false);
  void UnregisterReleaseListener(uint64_t listener_id);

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

  void ReserveForced(
      MemoryPoolKind pool, size_t bytes,
      MemoryReservePriority priority = MemoryReservePriority::kNormal) noexcept;
  void Release(
      MemoryPoolKind pool, size_t bytes,
      MemoryReservePriority priority = MemoryReservePriority::kNormal) noexcept;
  void SetPoolFloorsForTest(size_t storage_floor, size_t columnar_floor,
                            size_t query_floor, size_t tx_floor) noexcept;
  void SetColumnarHighPriorityReserveForTest(size_t bytes) noexcept;
  [[nodiscard]] bool IsColumnarHighPriorityReserveExplicitForTest()
      const noexcept {
    return columnar_high_prio_reserve_explicit_.load(std::memory_order_acquire);
  }
  void ResetColumnarHighPriorityReserveToAutoForTest() noexcept;
  [[nodiscard]] bool UnderMemoryPressure() const noexcept;
  [[nodiscard]] uint64_t SampledRssBytes(
      bool force_refresh = false) const noexcept;
  // Query-end heap trim gate. A query whose grant reached
  // kHeapTrimMinQueryBytes can leave freed buffers the allocator keeps
  // resident. They are returned only when process RSS has used 3/4 of the
  // RSS warning line (`rss_warn_limit`, 0 = no limit) and anonymous RSS
  // exceeds tracked bytes by HeapTrimSlackBytes(limit): small queries and
  // processes far from RSS pressure never pay for a trim and the re-faults
  // after it.
  static constexpr size_t kHeapTrimMinQueryBytes = size_t{16} << 20;
  [[nodiscard]] static size_t HeapTrimSlackBytes(size_t limit) noexcept;
  [[nodiscard]] static bool ShouldTrimHeapAfterQuery(
      size_t query_bytes, uint64_t rss, uint64_t anon_rss, size_t tracked,
      size_t limit, size_t rss_warn_limit) noexcept;
  // Applies ShouldTrimHeapAfterQuery to the current anonymous RSS and, when
  // it holds, calls the rate-limited platform::ReleaseFreeHeapToOs(). Call
  // with no budget, grant, or TLCS lock held. Returns true when it trimmed.
  bool MaybeTrimHeapAfterQuery(size_t query_bytes) noexcept;
  [[nodiscard]] uint64_t CachedRssBytes() const noexcept {
    return check_rss_pressure_.load(std::memory_order_acquire)
               ? last_rss_bytes_.load(std::memory_order_acquire)
               : 0;
  }
  void ResetForTest(size_t limit_bytes, size_t storage_limit_bytes = 0,
                    size_t columnar_limit_bytes = 0,
                    bool check_rss_pressure = false) noexcept;
  template <class T>
  void ResetForTest(size_t, size_t, size_t, T) = delete;
  void ApplyConfigForTest(const PoolBudgetConfig& cfg,
                          bool check_rss_pressure = false) noexcept;

  static void SetDefaultTempDirectory(const std::filesystem::path& dir);
  static std::filesystem::path ResolveTempDirectory();

  [[nodiscard]] size_t OpMemoryOverrideBytes() const noexcept {
    return op_memory_override_bytes_.load(std::memory_order_acquire);
  }
  [[nodiscard]] bool AlwaysSpillEnabled() const noexcept {
    return always_spill_enabled_.load(std::memory_order_acquire);
  }
  static constexpr size_t kMalformedTempLimitFallbackBytes = size_t{1} << 30;
  [[nodiscard]] static size_t ParseTempLimitBytes(const char* raw) noexcept;
  [[nodiscard]] size_t TempLimitBytes() const noexcept {
    return temp_limit_bytes_.load(std::memory_order_acquire);
  }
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
  void SetStoragePoolLimitForTest(size_t bytes) noexcept;
  void SetColumnarPoolLimitForTest(size_t bytes) noexcept;
  void SetTestMemoryFailCountdown(uint64_t countdown) noexcept {
    inject_memory_fail_countdown_.store(countdown, std::memory_order_release);
  }
  void SetTestSpillIoFailCountdown(uint64_t countdown) noexcept {
    inject_spill_io_fail_countdown_.store(countdown, std::memory_order_release);
  }
  void ResetTestKnobs() noexcept;

 private:
  struct alignas(64) AlignedAtomicSize {
    std::atomic<size_t> val{0};
  };
  static constexpr size_t PoolIdx(MemoryPoolKind pool) noexcept {
    return static_cast<size_t>(pool);
  }
  static constexpr size_t ComputeSoftLimit(size_t limit) noexcept {
    return limit == 0 ? static_cast<size_t>(-1) : (limit / 5) * 4;
  }
  static constexpr size_t MarginLimit(size_t limit, size_t shift) noexcept {
    return limit == 0 ? static_cast<size_t>(-1) : limit - (limit >> shift);
  }

  ProcessMemoryBudget();

  [[nodiscard]] size_t PoolUsed(MemoryPoolKind pool) const noexcept {
    return pool_used_[PoolIdx(pool)].val.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t PoolPeak(MemoryPoolKind pool) const noexcept {
    return pool_peak_[PoolIdx(pool)].val.load(std::memory_order_acquire);
  }
  [[nodiscard]] size_t PoolLimitFor(MemoryPoolKind pool) const noexcept {
    return PoolIdx(pool) < pool_cap_.size()
               ? pool_cap_[PoolIdx(pool)].load(std::memory_order_acquire)
               : 0;
  }
  static constexpr bool IsHighColumnar(
      MemoryPoolKind pool, MemoryReservePriority priority) noexcept {
    return pool == MemoryPoolKind::kColumnar &&
           priority == MemoryReservePriority::kHigh;
  }
  [[nodiscard]] size_t UnusedColumnarHighReserve() const noexcept;
  // The reserve a reservation must leave untouched: the unused kHigh reserve
  // for kNormal kColumnar requests, 0 otherwise.
  [[nodiscard]] size_t HeldBackHighReserve(
      MemoryPoolKind pool, MemoryReservePriority priority) const noexcept {
    return pool == MemoryPoolKind::kColumnar && !IsHighColumnar(pool, priority)
               ? UnusedColumnarHighReserve()
               : 0;
  }
  void AddPoolBytesAndTrackPeak(MemoryPoolKind pool, size_t bytes,
                                size_t next_total) noexcept;
  // Adds kColumnar bytes to the kHigh or kNormal usage subset.
  void PublishColumnarPriorityUsage(MemoryPoolKind pool,
                                    MemoryReservePriority priority,
                                    size_t bytes) noexcept;
  void SetPoolCapForTest(size_t idx, size_t bytes) noexcept;
  [[nodiscard]] size_t AutoHighPriorityReserve(
      size_t storage_cap, size_t columnar_cap) const noexcept;
  void RecordRssObservation(uint64_t rss_bytes) const noexcept;
  enum class FloorLend : uint8_t {
    kNone = 0,         // Protect all other pools' unused floors (and kHigh).
    kOltp = 1,         // Omit kStorage and kTx (for QueryMemoryGrant credit).
    kAllLendable = 2,  // Omit kStorage, kQuery, and kTx (reclaimable kNormal
                       // kColumnar caches and reservations within their own
                       // unused share). Never omits kColumnar floor or kHigh.
  };
  enum class SpillReclaimMode : uint8_t {
    kBoth = 0,       // Phase 0 (kTrimUnused), then Phase 1 (kRequestSpill).
    kTrimOnly = 1,   // Phase 0 (kTrimUnused) only (RevokeLentFloor).
    kSpillOnly = 2,  // Phase 1 (kRequestSpill) only (pure RSS pressure).
  };
  // True when a kNormal kColumnar request may borrow unused kStorage, kQuery,
  // and kTx floor headroom because at least one kColumnar reclaim hook is
  // registered to return it on demand.
  [[nodiscard]] bool CanColumnarBorrowFloors(
      MemoryPoolKind pool, MemoryReservePriority priority) const noexcept {
    return pool == MemoryPoolKind::kColumnar &&
           priority == MemoryReservePriority::kNormal &&
           columnar_reclaim_hook_count_.load(std::memory_order_acquire) > 0;
  }
  [[nodiscard]] size_t SumOtherPoolFloors(
      MemoryPoolKind pool, bool only_unused,
      FloorLend lend = FloorLend::kNone) const noexcept;
  [[nodiscard]] size_t RssHeadroom(bool respect_soft) const noexcept;
  [[nodiscard]] size_t ReserveHeadroomImpl(MemoryPoolKind pool,
                                           MemoryReservePriority priority,
                                           FloorLend lend) const noexcept;
  // TryReserveNoFault; lend as above. A soft-limit reservation against an own
  // share (its pool floor, or the kHigh reserve for kHigh kColumnar) registers
  // in share_claims_; within the unused share it skips lendable floors, beyond
  // it it holds back the other in-flight claims. Reclaimable kNormal kColumnar
  // requests borrow unused kStorage/kQuery/kTx floors directly.
  [[nodiscard]] bool ReserveNoFaultImpl(MemoryPoolKind pool, size_t bytes,
                                        bool respect_soft_limit,
                                        MemoryReservePriority priority,
                                        FloorLend lend) noexcept;
  // extra_prot: further bytes to leave free below the soft limit.
  [[nodiscard]] bool ReserveNoFaultBody(MemoryPoolKind pool, size_t bytes,
                                        bool respect_soft_limit,
                                        MemoryReservePriority priority,
                                        FloorLend lend,
                                        size_t extra_prot = 0) noexcept;
  static constexpr size_t kHighShareSlot = 4;
  [[nodiscard]] static size_t OwnShareSlot(
      MemoryPoolKind pool, MemoryReservePriority priority) noexcept;
  // Unused own share less in-flight claims on it.
  [[nodiscard]] size_t OwnShareUnused(
      MemoryPoolKind pool, MemoryReservePriority priority) const noexcept;
  // The part of `floor` (less `claimed`) that a reservation of `pool` may
  // take as its own: for kNormal kColumnar, only above the unused kHigh
  // reserve.
  [[nodiscard]] size_t UnusedFloorShare(MemoryPoolKind pool, size_t floor,
                                        size_t claimed) const noexcept;
  // Adds `claim` to share_claims_[slot]; false on overflow.
  [[nodiscard]] bool RegisterShareClaim(size_t slot, size_t claim,
                                        size_t* prior) noexcept;
  [[nodiscard]] bool WithinOwnShare(MemoryPoolKind pool,
                                    MemoryReservePriority priority,
                                    size_t bytes) const noexcept;
  // Run by TryReserveWithReclaim before any stage (never by TryReserve*):
  // a failed soft-limit kStorage/kTx reservation within its own floor, or
  // kHigh kColumnar within the unused kHigh reserve, not blocked by RSS,
  // trims unused QueryMemoryGrant credit down to 0 (kSpillableQuery Phase 0
  // only, revoke_lent_floor) by the deficit and retries once. Never spills
  // or evicts.
  [[nodiscard]] bool RevokeLentFloor(MemoryPoolKind pool, size_t bytes,
                                     bool respect_soft_limit,
                                     MemoryReservePriority priority) noexcept;
  [[nodiscard]] bool TryReserveWithReclaimImpl(MemoryPoolKind pool,
                                               size_t bytes, Status* status_out,
                                               MemoryReservePriority priority,
                                               FloorLend lend);
  // Body of TryReserveWithReclaim (without fault injection or status) and of
  // TryReserveReclaimingColumnar (columnar_only: the kColumnar stage alone).
  [[nodiscard]] bool ReserveReclaiming(MemoryPoolKind pool, size_t bytes,
                                       MemoryReservePriority priority,
                                       bool columnar_only,
                                       FloorLend lend) noexcept;
  // spill_mode selects which kSpillableQuery phase(s) execute.
  size_t InvokeReclaimStageUnlocked(
      ReclaimStage stage, size_t target_bytes, bool* hooks_ran = nullptr,
      SpillReclaimMode spill_mode = SpillReclaimMode::kBoth) noexcept;
  size_t InvokeReclaimStage(
      ReclaimStage stage, size_t target_bytes, bool* hooks_ran = nullptr,
      SpillReclaimMode spill_mode = SpillReclaimMode::kBoth) noexcept;

  // QueryMemoryGrant credit only (friends): kQuery reservations that may
  // borrow the unused kStorage and kTx floors. The lent floor is revocable
  // through TryReserveWithReclaim: unused grant credit first
  // (RevokeLentFloor), then spill requests (kSpillableQuery) for used credit.
  // TryReserve/TryReserveNoFault of kStorage/kTx within their floor fail
  // while lent credit is in use (cooperative, like any kSpillableQuery). The
  // kColumnar floor and the unused kHigh reserve are never lent.
  // reclaim_columnar: as TryReserveReclaimingColumnar, else as
  // TryReserveNoFault.
  friend class QueryMemoryGrant;
  friend class QueryMemoryCoordinator;
  [[nodiscard]] bool TryReserveGrantBytes(size_t bytes,
                                          bool reclaim_columnar) noexcept;
  [[nodiscard]] bool TryReserveGrantBytesWithReclaim(size_t bytes,
                                                     Status* status_out);
  // The query pool ceiling for grants: EffectivePoolMaxBytes(kQuery) plus the
  // lendable kStorage and kTx floors.
  [[nodiscard]] size_t GrantPoolMaxBytes() const noexcept;
  [[nodiscard]] size_t GrantReserveHeadroom() const noexcept;
  void NotifyReleaseListeners();
  void PublishReleaseListenerView();
  void PublishReclaimHookView();
  void UpdateColumnarReclaimHookCountLocked() noexcept;
  struct ReclaimHookEntry;
  void StoreReclaimView(
      std::shared_ptr<const std::vector<ReclaimHookEntry>> ptr) noexcept;

  struct ReclaimHookEntry {
    uint64_t id{0};
    ReclaimStage stage{ReclaimStage::kColumnar};
    ReclaimCallback cb;
    ReclaimRecency recency;
    std::shared_ptr<const std::atomic<size_t>> used_bytes;
  };
  struct ReleaseListenerEntry {
    uint64_t id{0};
    ReleaseNotifyCallback cb;
    bool only_when_waiters_active{false};
  };

  alignas(64) std::atomic<size_t> limit_{kDefaultLimitBytes};
  std::array<std::atomic<size_t>, 2> pool_cap_{
      {std::atomic<size_t>{size_t{4} << 30}, std::atomic<size_t>{0}}};
  std::array<std::atomic<size_t>, 4> pool_floor_{};
  std::atomic<size_t> server_tx_floor_{0};
  mutable std::atomic<bool> tx_floor_clamp_warned_{false};
  std::atomic<size_t> emergency_limit_{size_t{64} << 20};
  std::atomic<bool> check_rss_pressure_{true};
  std::atomic<size_t> op_memory_override_bytes_{0};
  std::atomic<bool> always_spill_enabled_{false};
  std::atomic<size_t> temp_limit_bytes_{0};
  std::atomic<uint64_t> inject_memory_fail_countdown_{0};
  std::atomic<uint64_t> inject_spill_io_fail_countdown_{0};
  std::atomic<size_t> columnar_high_prio_reserve_{0};
  // False while the reserve is derived from the limit, caps and floors.
  std::atomic<bool> columnar_high_prio_reserve_explicit_{false};

  std::array<AlignedAtomicSize, 4> pool_used_{};
  // In-flight reservations per pool floor, plus the kHigh reserve.
  std::array<AlignedAtomicSize, 5> share_claims_{};
  alignas(64) std::atomic<size_t> columnar_high_prio_used_{0};
  // kNormal kColumnar bytes (ColumnarUsed() less the kHigh ones), for the
  // race-free kNormal floor share (UnusedFloorShare).
  alignas(64) std::atomic<size_t> columnar_normal_used_{0};
  alignas(64) std::atomic<uint64_t> columnar_reclaim_or_release_epoch_{1};
  alignas(64) std::atomic<size_t> total_used_{0};
  alignas(64) std::atomic<size_t> emergency_used_{0};
  alignas(64) std::atomic<size_t> temp_bytes_used_{0};
  std::array<AlignedAtomicSize, 4> pool_peak_{};
  alignas(64) std::atomic<size_t> total_peak_{0};

  alignas(64) mutable std::atomic<uint64_t> rss_sample_epoch_{0};
  alignas(64) mutable std::atomic<uint64_t> last_rss_bytes_{0};
  alignas(64) mutable std::atomic<int64_t> last_rss_ns_{0};
  alignas(64) mutable std::atomic<bool> rss_sampling_{false};
  mutable std::atomic<uint64_t> peak_rss_bytes_{0};
  mutable std::atomic<uint64_t> peak_unaccounted_rss_bytes_{0};

  alignas(64) mutable std::mutex hooks_mu_;
  uint64_t next_hook_id_{1};
  std::atomic<uint64_t> reclaim_epoch_{0};
  std::vector<ReclaimHookEntry> reclaim_hooks_;
  std::vector<ReleaseListenerEntry> release_listeners_;
  alignas(64) std::atomic<uint32_t> active_waiters_{0};
  alignas(64) std::atomic<uint64_t> unconditional_release_listener_count_{0};
  std::atomic<uint64_t> release_listener_count_{0};
  using ReclaimViewPtr = std::shared_ptr<const std::vector<ReclaimHookEntry>>;
  using ReleaseViewPtr =
      std::shared_ptr<const std::vector<ReleaseListenerEntry>>;
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
  std::atomic<ReclaimViewPtr> reclaim_view_;
  std::atomic<ReleaseViewPtr> release_view_;
#else
  ReclaimViewPtr reclaim_view_;
  ReleaseViewPtr release_view_;
#endif
  std::atomic<bool> reclaim_view_dirty_{false};
  // Number of registered non-empty ReclaimStage::kColumnar hooks; gates
  // revocable floor borrowing for kNormal kColumnar reservations.
  std::atomic<size_t> columnar_reclaim_hook_count_{0};

  alignas(64) OocQueryMetrics telemetry_{};
};

class ScopedReclaimHook {
 public:
  ScopedReclaimHook() = default;
  ScopedReclaimHook(ReclaimStage stage, ReclaimCallback cb,
                    ReclaimRecency recency = {},
                    std::shared_ptr<const std::atomic<size_t>> used_bytes = {});
  ScopedReclaimHook(const ScopedReclaimHook&) = delete;
  ScopedReclaimHook& operator=(const ScopedReclaimHook&) = delete;
  ScopedReclaimHook(ScopedReclaimHook&& other) noexcept : id_(other.id_) {
    other.id_ = 0;
  }
  ScopedReclaimHook& operator=(ScopedReclaimHook&& other) noexcept;
  ~ScopedReclaimHook() { Reset(); }

  void Reset();

 private:
  uint64_t id_{0};
};

class ProcessMemoryCharge {
 public:
  explicit ProcessMemoryCharge(
      MemoryPoolKind pool = MemoryPoolKind::kQuery, size_t bytes = 0,
      bool forced = false,
      MemoryReservePriority priority = MemoryReservePriority::kNormal) noexcept;
  ProcessMemoryCharge(const ProcessMemoryCharge&) = delete;
  ProcessMemoryCharge& operator=(const ProcessMemoryCharge&) = delete;
  ProcessMemoryCharge(ProcessMemoryCharge&& other) noexcept
      : pool_(other.pool_),
        priority_(other.priority_),
        bytes_(other.bytes_),
        valid_(other.valid_) {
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
  void ReleaseAll() noexcept;
  // Moves accounting only between charges of the same pool and priority.
  size_t TransferTo(ProcessMemoryCharge& dst, size_t bytes) noexcept;
  [[nodiscard]] size_t Bytes() const noexcept { return bytes_; }
  [[nodiscard]] MemoryReservePriority Priority() const noexcept {
    return priority_;
  }
  [[nodiscard]] bool Ok() const noexcept { return valid_; }

 private:
  [[nodiscard]] bool RecordAttempt(size_t bytes, bool ok) noexcept;
  MemoryPoolKind pool_;
  MemoryReservePriority priority_;
  size_t bytes_{0};
  bool valid_{true};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_MEMORY_BUDGET_HPP
