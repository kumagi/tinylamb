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
          alive_(std::move(other.alive_)) {}
    ActiveConsumerGuard& operator=(ActiveConsumerGuard&& other) noexcept {
      if (this != &other) {
        Reset();
        grant_ = std::exchange(other.grant_, nullptr);
        alive_ = std::move(other.alive_);
      }
      return *this;
    }
    ~ActiveConsumerGuard() { Reset(); }

    void Reset();

   private:
    QueryMemoryGrant* grant_{nullptr};
    std::weak_ptr<const LifetimeAnchor> alive_;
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

  [[nodiscard]] size_t OperatorBudgetBytes(size_t b_min = 0) const noexcept;
  [[nodiscard]] static size_t ComputeEffectiveDop(size_t requested_dop,
                                                  size_t b_op_bytes,
                                                  size_t b_min_bytes) noexcept;

  [[nodiscard]] bool TryConsume(size_t bytes) noexcept;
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
  std::shared_ptr<ReclaimState> reclaim_state_;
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

  [[nodiscard]] StatusOr<QueryMemoryGrant> AcquireGrant(
      size_t preferred_bytes, size_t min_bytes = 0,
      std::optional<uint64_t> wait_timeout_ms = std::nullopt);

  void NotifyReleased();

 private:
  ProcessMemoryBudget* budget_;
  std::shared_ptr<ReleaseSignal> signal_{std::make_shared<ReleaseSignal>()};
  uint64_t release_listener_id_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_QUERY_GRANT_HPP
