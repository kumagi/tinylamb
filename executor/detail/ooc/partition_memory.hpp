/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_PARTITION_MEMORY_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_PARTITION_MEMORY_HPP

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <limits>
#include <utility>

namespace tinylamb::ooc {

// Resident state shared by an operator's partitions. This estimates pressure
// for spill decisions. The grant still authorizes each allocation. The owner
// outlives its partitions and installs a new limit only between executions.
class PartitionBudget {
 public:
  void SetLimit(size_t limit) noexcept { limit_ = limit; }
  [[nodiscard]] size_t Limit() const noexcept { return limit_; }
  [[nodiscard]] size_t Resident() const noexcept {
    return resident_.load(std::memory_order_relaxed);
  }

 private:
  friend class PartitionAccount;
  std::atomic<size_t> resident_{0};
  size_t limit_{0};
};

// Single-writer partition lifecycle. A spilled partition remains readable
// until a complete replacement (hash index or aggregate table) is published.
// A failed load retains the checkpoint and drops only speculative storage.
class PartitionState {
 public:
  enum class Phase { kResident, kPartitioned, kReloading };
  explicit PartitionState(Phase phase = Phase::kResident) : phase_(phase) {}
  [[nodiscard]] bool Partitioned() const noexcept {
    return phase_ == Phase::kPartitioned;
  }
  [[nodiscard]] bool Reloading() const noexcept {
    return phase_ == Phase::kReloading;
  }
  void PublishResident() noexcept { phase_ = Phase::kResident; }
  void PublishSpill() noexcept { phase_ = Phase::kPartitioned; }

  template <typename Cleanup>
  class Reload {
   public:
    Reload(PartitionState& state, Cleanup cleanup)
        : state_(state), cleanup_(std::move(cleanup)) {
      state_.phase_ = Phase::kReloading;
    }
    Reload(const Reload&) = delete;
    Reload& operator=(const Reload&) = delete;
    ~Reload() { Rollback(); }
    void Rollback() noexcept {
      if (state_.Reloading()) {
        cleanup_();
        state_.PublishSpill();
      }
    }
    void Commit() noexcept { state_.PublishResident(); }

   private:
    PartitionState& state_;
    Cleanup cleanup_;
  };

 private:
  Phase phase_;
};

// One writer per partition. Transfer the published contribution with the
// partition, or remove it when state leaves the pool (spill, merge or abort).
class PartitionAccount : public PartitionState {
 public:
  PartitionAccount() = default;
  PartitionAccount(const PartitionAccount&) = delete;
  PartitionAccount& operator=(const PartitionAccount&) = delete;
  PartitionAccount(PartitionAccount&& other) noexcept {
    *this = std::move(other);
  }
  PartitionAccount& operator=(PartitionAccount&& other) noexcept {
    if (this != &other) {
      Detach();
      PartitionState::operator=(other);
      other.PublishResident();
      pool_ = std::exchange(other.pool_, nullptr);
      published_ = std::exchange(other.published_, 0);
    }
    return *this;
  }
  ~PartitionAccount() { Detach(); }
  void Attach(PartitionBudget& pool) noexcept {
    Detach();
    PublishResident();
    pool_ = &pool;
  }
  void Detach() noexcept {
    Publish(0);
    pool_ = nullptr;
  }
  [[nodiscard]] bool Shared() const noexcept { return pool_ != nullptr; }
  [[nodiscard]] size_t Limit() const noexcept {
    return pool_ ? pool_->Limit() : 0;
  }
  [[nodiscard]] size_t OtherBytes() const noexcept {
    const size_t total = pool_ ? pool_->Resident() : 0;
    return total - std::min(total, published_);
  }
  [[nodiscard]] size_t TotalWith(size_t local) const noexcept {
    return local +
           std::min(OtherBytes(), std::numeric_limits<size_t>::max() - local);
  }
  void Publish(size_t bytes) noexcept {
    if (!pool_ || bytes == published_) return;
    if (bytes > published_)
      pool_->resident_.fetch_add(bytes - published_, std::memory_order_relaxed);
    else
      pool_->resident_.fetch_sub(published_ - bytes, std::memory_order_relaxed);
    published_ = bytes;
  }
  void Observe(size_t bytes) noexcept {
    constexpr size_t step = 64U << 10;
    if (std::max(bytes, published_) - std::min(bytes, published_) >= step)
      Publish(bytes);
  }

 private:
  PartitionBudget* pool_{nullptr};
  size_t published_{0};
};

}  // namespace tinylamb::ooc
#endif
