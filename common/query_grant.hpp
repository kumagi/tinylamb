/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_QUERY_GRANT_HPP
#define TINYLAMB_COMMON_QUERY_GRANT_HPP

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <utility>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

// Query-level memory grant G_q from ProcessMemoryBudget pool kQuery (ADR 0004).
class QueryMemoryGrant {
 public:
  // Lifetime anchor shared with LocalBatchCache/ActiveConsumerGuard so late
  // releases never dereference a destroyed or moved-from grant.
  struct LifetimeAnchor {
    mutable std::shared_mutex mu;
    bool alive{true};
  };

  class ActiveConsumerGuard {
   public:
    ActiveConsumerGuard() = default;
    explicit ActiveConsumerGuard(QueryMemoryGrant* grant);
    ActiveConsumerGuard(const ActiveConsumerGuard&) = delete;
    ActiveConsumerGuard& operator=(const ActiveConsumerGuard&) = delete;
    ActiveConsumerGuard(ActiveConsumerGuard&& other) noexcept
        : grant_(std::exchange(other.grant_, nullptr)),
          alive_(std::move(other.alive_)),
          resident_bytes_(std::exchange(other.resident_bytes_, 0)),
          resident_(std::exchange(other.resident_, false)) {}
    ActiveConsumerGuard& operator=(ActiveConsumerGuard&& other) noexcept {
      if (this != &other) {
        Reset();
        grant_ = std::exchange(other.grant_, nullptr);
        alive_ = std::move(other.alive_);
        resident_bytes_ = std::exchange(other.resident_bytes_, 0);
        resident_ = std::exchange(other.resident_, false);
      }
      return *this;
    }
    ~ActiveConsumerGuard() { Reset(); }

    void Reset();
    // The consumer finished building fixed-size state of `bytes` (e.g. a
    // resident hash table): it stays an active consumer but stops sharing
    // OperatorBudgetBytes() with the growing ones, which instead lose its
    // bytes. Calling it again only updates the bytes. No-op once the grant is
    // gone or for a default-constructed guard.
    void MarkResident(size_t bytes);
    // Updates the fixed bytes of a resident consumer; no-op otherwise.
    void UpdateResidentBytes(size_t bytes);
    [[nodiscard]] bool IsResident() const noexcept { return resident_; }

   private:
    QueryMemoryGrant* grant_{nullptr};
    std::weak_ptr<const LifetimeAnchor> alive_;
    size_t resident_bytes_{0};
    bool resident_{false};
  };

  // Worker-local chunk cache to avoid per-row atomic grant traffic.
  class LocalBatchCache {
   public:
    static constexpr size_t kDefaultRefillBytes = size_t{256} << 10;

    explicit LocalBatchCache(QueryMemoryGrant* grant = nullptr,
                             size_t refill_bytes = kDefaultRefillBytes);
    LocalBatchCache(const LocalBatchCache&) = delete;
    LocalBatchCache& operator=(const LocalBatchCache&) = delete;
    LocalBatchCache(LocalBatchCache&& other) noexcept;
    LocalBatchCache& operator=(LocalBatchCache&& other) noexcept;
    ~LocalBatchCache() { ReleaseAll(); }

    [[nodiscard]] bool Reserve(size_t bytes);
    void Release(size_t bytes);
    void FlushUnusedCache();
    void ReleaseAll();
    // Takes over `other`'s held bytes without grant traffic (its unused cache
    // goes back to the grant). Both caches must draw on the same grant.
    void Absorb(LocalBatchCache&& other) noexcept;
    [[nodiscard]] size_t CachedBytes() const noexcept { return cached_bytes_; }
    [[nodiscard]] size_t HeldBytes() const noexcept { return held_bytes_; }

   private:
    QueryMemoryGrant* grant_{nullptr};
    std::weak_ptr<const LifetimeAnchor> alive_;
    size_t refill_bytes_{kDefaultRefillBytes};
    size_t cached_bytes_{0};
    size_t held_bytes_{0};
  };

  QueryMemoryGrant() noexcept = default;
  QueryMemoryGrant(const QueryMemoryGrant&) = delete;
  QueryMemoryGrant& operator=(const QueryMemoryGrant&) = delete;
  QueryMemoryGrant(QueryMemoryGrant&& other) noexcept;
  QueryMemoryGrant& operator=(QueryMemoryGrant&& other) noexcept;
  ~QueryMemoryGrant() {
    InvalidateAliveToken();
    ReleaseGrant();
  }

  [[nodiscard]] bool Unlimited() const noexcept {
    return GrantedBytes() == 0 && !limited_;
  }
  [[nodiscard]] size_t GrantedBytes() const noexcept;
  [[nodiscard]] size_t UsedBytes() const noexcept;
  [[nodiscard]] uint64_t WaitNs() const noexcept { return wait_ns_; }
  [[nodiscard]] size_t ActiveConsumerCount() const noexcept {
    return active_consumers_.load(std::memory_order_acquire);
  }
  // Active consumers not marked resident (a racy snapshot).
  [[nodiscard]] size_t GrowingConsumerCount() const noexcept;
  [[nodiscard]] size_t FixedResidentBytes() const noexcept {
    return fixed_resident_bytes_.load(std::memory_order_acquire);
  }

  // A limited grant: (granted - fixed resident bytes) split across the
  // growing consumers, at least 1 byte. Unlimited: the query pool ceiling.
  [[nodiscard]] size_t OperatorBudgetBytes(size_t b_min = 0) const noexcept;
  [[nodiscard]] static size_t ComputeEffectiveDop(size_t requested_dop,
                                                  size_t b_op_bytes,
                                                  size_t b_min_bytes) noexcept;

  [[nodiscard]] bool TryConsume(size_t bytes) noexcept;
  // Grows the grant by `bytes` from idle kQuery headroom, evicting only
  // ReclaimStage::kColumnar table caches when needed (never kCodegen or
  // kSpillableQuery, so callers may hold grant and sink locks). Fails when a
  // spill is requested or past the growth ceiling: the query pool ceiling
  // while this is its coordinator's only grant, no grant waits and
  // TINYLAMB_QUERY_MEMORY_BYTES is unset, else the acquire-time max grant.
  // Growth ceiling for TryGrow() and L12 pre-wiring: the query pool ceiling
  // while this is its coordinator's only grant, no grant waits and
  // TINYLAMB_QUERY_MEMORY_BYTES is unset, else the acquire-time max grant.
  [[nodiscard]] size_t GrowCeilingBytes() const noexcept;
  [[nodiscard]] bool TryGrow(size_t bytes) noexcept;
  [[nodiscard]] bool IsBudgetUnderPressure() const noexcept;
  [[nodiscard]] bool AllowAutoGrow() const noexcept { return allow_auto_grow_; }
  void EnableAutoGrow(bool enabled) noexcept { allow_auto_grow_ = enabled; }
  void ReleaseConsumed(size_t bytes) noexcept;
  void ReleaseGrant() noexcept;

  [[nodiscard]] bool SpillRequested() const noexcept;
  size_t ReleaseUnusedGrantForReclaim(size_t min_retain_bytes = size_t{64}
                                                                << 10) noexcept;

  [[nodiscard]] ActiveConsumerGuard TrackActiveConsumer() {
    return ActiveConsumerGuard(this);
  }
  [[nodiscard]] std::weak_ptr<const LifetimeAnchor> LifetimeToken()
      const noexcept {
    token_issued_.store(true, std::memory_order_release);
    return alive_token_;
  }

 private:
  friend class QueryMemoryCoordinator;
  struct ReclaimState;

  QueryMemoryGrant(ProcessMemoryBudget* budget, size_t granted_bytes,
                   bool limited, uint64_t wait_ns,
                   size_t max_grant_bytes = 0) noexcept;

  static std::shared_ptr<LifetimeAnchor> MakeFreshAliveToken() noexcept;
  void MoveFrom(QueryMemoryGrant& other) noexcept;
  void InvalidateAliveToken() noexcept;
  void ResetSpillRequestedIfSubsided() const noexcept;
  void RecordPeak(size_t used) noexcept;

  std::shared_ptr<LifetimeAnchor> alive_token_{MakeFreshAliveToken()};
  mutable std::atomic<bool> token_issued_{false};
  ProcessMemoryBudget* budget_{nullptr};
  std::atomic<size_t> granted_bytes_{0};
  std::atomic<size_t> used_bytes_{0};
  std::atomic<size_t> reported_peak_bytes_{0};
  std::atomic<size_t> active_consumers_{0};
  std::atomic<size_t> resident_consumers_{0};
  std::atomic<size_t> fixed_resident_bytes_{0};
  std::shared_ptr<ReclaimState> reclaim_state_;
  // The coordinator's live grant count, shared so a grant outliving its
  // coordinator still decrements it; non-null while this grant is counted.
  std::shared_ptr<std::atomic<size_t>> active_grants_;
  bool elastic_solo_{false};
  uint64_t reclaim_hook_id_{0};
  bool limited_{false};
  bool allow_auto_grow_{false};
  uint64_t wait_ns_{0};
  size_t max_grant_bytes_{0};
};

// Coordinates query memory grant admission (G_q) across concurrent queries.
class QueryMemoryCoordinator {
 public:
  // Fallback max grant when the underlying kQuery pool is unbounded; bounded
  // pools default to EffectivePoolMaxBytes(kQuery) / 2 unless overridden by
  // TINYLAMB_QUERY_MEMORY_BYTES.
  static constexpr size_t kDefaultMaxGrantBytes = size_t{8} << 30;  // 8 GiB
  static constexpr uint64_t kDefaultWaitTimeoutMs = 30000;

  struct ReleaseSignal {
    std::mutex mu;
    std::condition_variable cv;
    std::atomic<uint64_t> epoch{0};
  };

  static QueryMemoryCoordinator& Global();

  explicit QueryMemoryCoordinator(
      ProcessMemoryBudget* budget = &ProcessMemoryBudget::Global());
  QueryMemoryCoordinator(const QueryMemoryCoordinator&) = delete;
  QueryMemoryCoordinator& operator=(const QueryMemoryCoordinator&) = delete;
  QueryMemoryCoordinator(QueryMemoryCoordinator&&) = delete;
  QueryMemoryCoordinator& operator=(QueryMemoryCoordinator&&) = delete;
  ~QueryMemoryCoordinator();

  [[nodiscard]] size_t MaxGrantFromEnv() const noexcept;
  [[nodiscard]] static uint64_t WaitTimeoutMsFromEnv() noexcept;

  // Before shrinking below half the request, AcquireGrant tries the full
  // request without reclaim, then accepts free headroom >= max(floor,
  // capped_max / 2) without evicting kColumnar. Only when headroom is below
  // that threshold does it evict kColumnar table caches, take any remaining
  // headroom >= floor whole, halve, and finally run the full reclaim
  // (TryReserveWithReclaim) once per round.
  [[nodiscard]] StatusOr<QueryMemoryGrant> AcquireGrant(
      size_t preferred_bytes, size_t min_bytes = 0,
      std::optional<uint64_t> wait_timeout_ms = std::nullopt);

  // Live grants acquired from this coordinator and not yet released. A
  // runtime value: plans and the plan cache must use MaxGrantFromEnv().
  [[nodiscard]] size_t ActiveGrantCount() const noexcept {
    return active_grants_->load(std::memory_order_acquire);
  }

  void NotifyReleased();

 private:
  ProcessMemoryBudget* budget_;
  std::shared_ptr<ReleaseSignal> signal_{std::make_shared<ReleaseSignal>()};
  std::shared_ptr<std::atomic<size_t>> active_grants_{
      std::make_shared<std::atomic<size_t>>(0)};
  uint64_t release_listener_id_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_QUERY_GRANT_HPP
