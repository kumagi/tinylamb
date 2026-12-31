/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/query_grant.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <limits>
#include <string>
#include <utility>

#include "common/log_message.hpp"
#include "common/platform/process.hpp"

namespace tinylamb {
namespace {

inline constexpr auto kAcq = std::memory_order_acquire;
inline constexpr auto kRel = std::memory_order_release;
inline constexpr auto kAcqRel = std::memory_order_acq_rel;
inline constexpr auto kRlx = std::memory_order_relaxed;
inline constexpr auto kSeq = std::memory_order_seq_cst;

size_t AddSaturatingAtomic(std::atomic<size_t>& target, size_t delta,
                           std::memory_order ok = kAcqRel) noexcept {
  size_t cur = target.load(kAcq);
  while (true) {
    const size_t next = delta > std::numeric_limits<size_t>::max() - cur
                            ? std::numeric_limits<size_t>::max()
                            : cur + delta;
    if (target.compare_exchange_weak(cur, next, ok, kRlx)) {
      return next;
    }
  }
}

void SubSaturatingAtomic(std::atomic<size_t>& target, size_t delta) noexcept {
  if (delta == 0) {
    return;
  }
  size_t cur = target.load(kAcq);
  while (cur != 0) {
    const size_t next = cur > delta ? cur - delta : 0;
    if (target.compare_exchange_weak(cur, next, kAcqRel, kAcq)) {
      break;
    }
  }
}

template <typename Fn>
auto WithLiveAnchor(
    const std::weak_ptr<const QueryMemoryGrant::LifetimeAnchor>& alive,
    Fn&& fn) {
  if (const auto live = alive.lock()) {
    std::shared_lock<std::shared_mutex> lk(live->mu);
    if (live->alive) {
      return fn();
    }
  }
  if constexpr (!std::is_void_v<decltype(fn())>) {
    return false;
  }
}

void ReleaseIfAlive(
    QueryMemoryGrant* grant,
    const std::weak_ptr<const QueryMemoryGrant::LifetimeAnchor>& alive,
    size_t bytes) noexcept {
  if (bytes > 0 && grant != nullptr) {
    WithLiveAnchor(alive, [&] { grant->ReleaseConsumed(bytes); });
  }
}

void SignalRelease(QueryMemoryCoordinator::ReleaseSignal& sig) {
  sig.epoch.fetch_add(1, kAcqRel);
  {
    std::scoped_lock lk(sig.mu);
  }
  sig.cv.notify_all();
}

}  // namespace

std::shared_ptr<QueryMemoryGrant::LifetimeAnchor>
QueryMemoryGrant::MakeFreshAliveToken() noexcept {
  try {
    return std::make_shared<LifetimeAnchor>();
  } catch (...) {
    return {};
  }
}

void QueryMemoryGrant::InvalidateAliveToken() noexcept {
  const bool issued = token_issued_.exchange(false, kAcqRel);
  if (alive_token_ == nullptr) {
    return;
  }
  if (issued) {
    try {
      std::unique_lock<std::shared_mutex> lk(alive_token_->mu);
      alive_token_->alive = false;
    } catch (...) {
      alive_token_->alive = false;
    }
  } else {
    alive_token_->alive = false;
  }
  alive_token_.reset();
}

struct QueryMemoryGrant::ReclaimState {
  mutable std::shared_mutex mu;
  bool live{true};
  ProcessMemoryBudget* budget{nullptr};
  std::atomic<size_t> granted_bytes{0};
  std::atomic<size_t> used_bytes{0};
  // Bit 0 marks pending pressure (lock-free fast check). meta_mu is a narrow
  // leaf mutex serializing (epoch_and_flags, reclaim_target_bytes) on the slow
  // reclaim/clear path so concurrent epochs never overwrite newer targets (B3).
  std::atomic<uint64_t> spill_state{0};
  std::mutex meta_mu;
  uint64_t epoch_and_flags{0};
  size_t reclaim_target_bytes{0};
  size_t reclaim_request_bytes{0};

  void BumpPendingBitLocked() noexcept {
    spill_state.store((spill_state.load(kRlx) | 1ULL) + 2ULL, kRel);
  }

  // Level-based per-epoch target (MB-2): newer epochs replace stale targets
  // instead of summing them across repeated probes.
  void Request(uint64_t epoch, size_t bytes, bool from_pressure,
               bool from_waiter, size_t request_bytes = 0) noexcept {
    if (bytes == 0) {
      return;
    }
    const uint64_t flags =
        (from_pressure ? 1ULL : 0ULL) | (from_waiter ? 2ULL : 0ULL);
    std::scoped_lock lk(meta_mu);
    if (epoch == 0) {
      reclaim_target_bytes = std::max(reclaim_target_bytes, bytes);
      reclaim_request_bytes = std::max(reclaim_request_bytes, request_bytes);
      BumpPendingBitLocked();
      return;
    }
    const uint64_t cur_ep = epoch_and_flags >> 2;
    if (epoch < cur_ep) {
      return;
    }
    if (epoch == cur_ep) {
      reclaim_target_bytes = std::max(reclaim_target_bytes, bytes);
      reclaim_request_bytes = std::max(reclaim_request_bytes, request_bytes);
      epoch_and_flags |= flags;
    } else {
      epoch_and_flags = (epoch << 2) | flags;
      reclaim_target_bytes = bytes;
      reclaim_request_bytes = request_bytes;
    }
    BumpPendingBitLocked();
  }

  void Republish(uint64_t seen_epoch, size_t bytes) noexcept {
    if (bytes == 0) {
      return;
    }
    std::scoped_lock lk(meta_mu);
    if ((epoch_and_flags >> 2) != seen_epoch) {
      return;
    }
    reclaim_target_bytes = std::max(reclaim_target_bytes, bytes);
    BumpPendingBitLocked();
  }

  size_t TrimUnused(size_t max_bytes, size_t min_retain_bytes,
                    bool record_telemetry) noexcept {
    if (max_bytes == 0 || budget == nullptr) {
      return 0;
    }
    size_t granted = granted_bytes.load(kAcq);
    while (true) {
      const size_t floor = std::max(used_bytes.load(kAcq), min_retain_bytes);
      if (granted <= floor) {
        return 0;
      }
      const size_t give_back = std::min(granted - floor, max_bytes);
      const size_t next_granted = granted - give_back;
      if (granted_bytes.compare_exchange_weak(granted, next_granted, kAcqRel,
                                              kAcq)) {
        // Dekker fence paired with TryConsume.
        std::atomic_thread_fence(kSeq);
        const size_t used_after = used_bytes.load(kAcq);
        size_t released = give_back;
        if (used_after > next_granted) {
          const size_t overshoot =
              std::min(give_back, used_after - next_granted);
          granted_bytes.fetch_add(overshoot, kAcqRel);
          released = give_back - overshoot;
        }
        if (released > 0) {
          budget->Release(MemoryPoolKind::kQuery, released);
          if (record_telemetry) {
            budget->RecordReclaim(released);
          }
        }
        return released;
      }
    }
  }
};

size_t QueryMemoryGrant::GrantedBytes() const noexcept {
  return reclaim_state_ != nullptr ? reclaim_state_->granted_bytes.load(kAcq)
                                   : granted_bytes_.load(kAcq);
}

size_t QueryMemoryGrant::UsedBytes() const noexcept {
  return reclaim_state_ != nullptr ? reclaim_state_->used_bytes.load(kAcq)
                                   : used_bytes_.load(kAcq);
}

void QueryMemoryGrant::ResetSpillRequestedIfSubsided() const noexcept {
  if (reclaim_state_ == nullptr) {
    return;
  }
  const uint64_t initial_state = reclaim_state_->spill_state.load(kAcq);
  if ((initial_state & 1ULL) == 0) {
    return;
  }
  const bool under_pressure =
      budget_ != nullptr && budget_->UnderMemoryPressure();
  const bool waiters =
      budget_ != nullptr && budget_->ActiveReleaseWaiters() > 0;
  std::scoped_lock lk(reclaim_state_->meta_mu);
  const uint64_t state = reclaim_state_->spill_state.load(kRlx);
  // Bail if a concurrent Request/clear changed spill_state while we sampled.
  if (state != initial_state || (state & 1ULL) == 0) {
    return;
  }
  const uint64_t ef = reclaim_state_->epoch_and_flags;
  const bool from_pressure = (ef & 1ULL) != 0;
  const bool from_waiter = (ef & 2ULL) != 0;
  const bool flagless_subsided =
      !from_pressure && !from_waiter &&
      reclaim_state_->reclaim_request_bytes > 0 && budget_ != nullptr &&
      !budget_->IsQueryRequestTight(reclaim_state_->reclaim_request_bytes);
  const bool drop_target =
      !under_pressure && (from_pressure || (from_waiter && !waiters) ||
                          (!waiters && flagless_subsided));
  if (!drop_target &&
      (reclaim_state_->reclaim_target_bytes != 0 || under_pressure)) {
    return;
  }
  if (drop_target) {
    reclaim_state_->reclaim_target_bytes = 0;
    reclaim_state_->reclaim_request_bytes = 0;
  }
  reclaim_state_->spill_state.store(state & ~1ULL, kRel);
}

QueryMemoryGrant::ActiveConsumerGuard::ActiveConsumerGuard(
    QueryMemoryGrant* grant)
    : grant_(grant),
      alive_(grant != nullptr ? grant->LifetimeToken()
                              : std::weak_ptr<const LifetimeAnchor>{}) {
  if (grant_ != nullptr) {
    grant_->active_consumers_.fetch_add(1, kAcqRel);
  }
}

void QueryMemoryGrant::ActiveConsumerGuard::Reset() {
  if (grant_ == nullptr) {
    return;
  }
  WithLiveAnchor(alive_, [&] {
    if (resident_) {
      // Count before bytes (the reverse of MarkResident), both before the
      // active count: a racing OperatorBudgetBytes() errs on the small side.
      SubSaturatingAtomic(grant_->resident_consumers_, 1);
      SubSaturatingAtomic(grant_->fixed_resident_bytes_, resident_bytes_);
    }
    SubSaturatingAtomic(grant_->active_consumers_, 1);
  });
  grant_ = nullptr;
  alive_.reset();
  resident_bytes_ = 0;
  resident_ = false;
}

void QueryMemoryGrant::ActiveConsumerGuard::MarkResident(size_t bytes) {
  if (grant_ == nullptr) {
    return;
  }
  if (resident_) {
    UpdateResidentBytes(bytes);
    return;
  }
  WithLiveAnchor(alive_, [&] {
    // Bytes before the count: a racing OperatorBudgetBytes() then sees the
    // smaller (conservative) budget, never a growing share it cannot use.
    AddSaturatingAtomic(grant_->fixed_resident_bytes_, bytes);
    grant_->resident_consumers_.fetch_add(1, kAcqRel);
    resident_bytes_ = bytes;
    resident_ = true;
  });
}

void QueryMemoryGrant::ActiveConsumerGuard::UpdateResidentBytes(size_t bytes) {
  if (grant_ == nullptr || !resident_) {
    return;
  }
  WithLiveAnchor(alive_, [&] {
    if (bytes > resident_bytes_) {
      AddSaturatingAtomic(grant_->fixed_resident_bytes_,
                          bytes - resident_bytes_);
    } else {
      SubSaturatingAtomic(grant_->fixed_resident_bytes_,
                          resident_bytes_ - bytes);
    }
    resident_bytes_ = bytes;
  });
}

size_t QueryMemoryGrant::GrowingConsumerCount() const noexcept {
  const size_t resident = resident_consumers_.load(kAcq);
  const size_t active = active_consumers_.load(kAcq);
  return active > resident ? active - resident : 0;
}

QueryMemoryGrant::LocalBatchCache::LocalBatchCache(QueryMemoryGrant* grant,
                                                   size_t refill_bytes)
    : grant_(grant),
      alive_(grant != nullptr ? grant->LifetimeToken()
                              : std::weak_ptr<const LifetimeAnchor>{}),
      refill_bytes_(refill_bytes) {
  if (grant_ != nullptr) {
    const size_t granted = grant_->GrantedBytes();
    if (granted > 0 && granted < std::numeric_limits<size_t>::max()) {
      refill_bytes_ = std::min(refill_bytes_,
                               std::max<size_t>(size_t{4} << 10, granted / 16));
    }
  }
}

QueryMemoryGrant::LocalBatchCache::LocalBatchCache(
    LocalBatchCache&& other) noexcept {
  *this = std::move(other);
}

QueryMemoryGrant::LocalBatchCache& QueryMemoryGrant::LocalBatchCache::operator=(
    LocalBatchCache&& other) noexcept {
  if (this != &other) {
    ReleaseAll();
    grant_ = std::exchange(other.grant_, nullptr);
    alive_ = std::move(other.alive_);
    refill_bytes_ = other.refill_bytes_;
    cached_bytes_ = std::exchange(other.cached_bytes_, 0);
    held_bytes_ = std::exchange(other.held_bytes_, 0);
  }
  return *this;
}

bool QueryMemoryGrant::LocalBatchCache::Reserve(size_t bytes) {
  if (bytes == 0) {
    return true;
  }
  constexpr size_t kMaxBytes = std::numeric_limits<size_t>::max();
  if (bytes > kMaxBytes - held_bytes_) {
    return false;
  }
  if (cached_bytes_ >= bytes) {
    cached_bytes_ -= bytes;
    held_bytes_ += bytes;
    return true;
  }
  if (grant_ == nullptr) {
    cached_bytes_ = 0;
    held_bytes_ += bytes;
    return true;
  }
  return WithLiveAnchor(alive_, [&] {
    const size_t deficit = bytes - cached_bytes_;
    const size_t avail = kMaxBytes - held_bytes_ - cached_bytes_;
    const size_t chunk = std::max(deficit, std::min(refill_bytes_, avail));
    if (grant_->TryConsume(chunk)) {
      cached_bytes_ = chunk - deficit;
    } else if (chunk != deficit && grant_->TryConsume(deficit)) {
      cached_bytes_ = 0;
    } else if (grant_->AllowAutoGrow() &&
               !(grant_->budget_ != nullptr
                     ? grant_->budget_->AlwaysSpillEnabled()
                     : ProcessMemoryBudget::Global().AlwaysSpillEnabled()) &&
               (grant_->budget_ != nullptr
                    ? grant_->budget_->OpMemoryOverrideBytes()
                    : ProcessMemoryBudget::Global().OpMemoryOverrideBytes()) ==
                   0) {
      // MB-3: on real grant exhaustion against an idle pool, grow the grant
      // dynamically before returning false / forcing a spill.
      const size_t cur = grant_->GrantedBytes();
      const size_t max_grant = grant_->GrowCeilingBytes();
      size_t grow = std::max(deficit, std::min<size_t>(cur, size_t{64} << 20));
      if (max_grant > cur && grow > max_grant - cur) {
        grow = max_grant - cur;
      }
      const bool grew = (grow > 0 && grant_->TryGrow(grow)) ||
                        (grow > deficit && grant_->TryGrow(deficit));
      if (!grew) {
        return false;
      }
      if (grant_->TryConsume(chunk)) {
        cached_bytes_ = chunk - deficit;
      } else if (chunk != deficit && grant_->TryConsume(deficit)) {
        cached_bytes_ = 0;
      } else {
        return false;
      }
    } else {
      return false;
    }
    held_bytes_ += bytes;
    return true;
  });
}

void QueryMemoryGrant::LocalBatchCache::Release(size_t bytes) {
  const size_t n = std::min(bytes, held_bytes_);
  if (n == 0) {
    return;
  }
  held_bytes_ -= n;
  cached_bytes_ += n;
  const size_t threshold =
      refill_bytes_ > std::numeric_limits<size_t>::max() / 2
          ? std::numeric_limits<size_t>::max()
          : refill_bytes_ * 2;
  if (cached_bytes_ > threshold) {
    const size_t excess = cached_bytes_ - refill_bytes_;
    cached_bytes_ -= excess;
    ReleaseIfAlive(grant_, alive_, excess);
  }
}

void QueryMemoryGrant::LocalBatchCache::FlushUnusedCache() {
  ReleaseIfAlive(grant_, alive_, std::exchange(cached_bytes_, 0));
}

void QueryMemoryGrant::LocalBatchCache::ReleaseAll() {
  ReleaseIfAlive(
      grant_, alive_,
      std::exchange(held_bytes_, 0) + std::exchange(cached_bytes_, 0));
}

void QueryMemoryGrant::LocalBatchCache::Absorb(
    LocalBatchCache&& other) noexcept {
  if (this == &other) {
    return;
  }
  other.FlushUnusedCache();
  assert(grant_ == other.grant_);
  if (grant_ != other.grant_ ||
      other.held_bytes_ >
          std::numeric_limits<size_t>::max() - held_bytes_ - cached_bytes_) {
    other.ReleaseAll();
    return;
  }
  held_bytes_ += std::exchange(other.held_bytes_, 0);
}

QueryMemoryGrant::QueryMemoryGrant(ProcessMemoryBudget* budget,
                                   size_t granted_bytes, bool limited,
                                   uint64_t wait_ns,
                                   size_t max_grant_bytes) noexcept
    : budget_(budget),
      granted_bytes_(granted_bytes),
      limited_(limited),
      wait_ns_(wait_ns),
      max_grant_bytes_(max_grant_bytes) {
  if (budget_ == nullptr || !limited_ || granted_bytes == 0) {
    return;
  }
  try {
    reclaim_state_ = std::make_shared<ReclaimState>();
    reclaim_state_->budget = budget_;
    reclaim_state_->granted_bytes.store(granted_bytes, kRel);
    granted_bytes_.store(0, kRel);
    std::weak_ptr<ReclaimState> weak_state = reclaim_state_;
    std::shared_ptr<const std::atomic<size_t>> used_hint(
        reclaim_state_, &reclaim_state_->used_bytes);
    reclaim_hook_id_ = budget_->RegisterReclaimHook(
        ReclaimStage::kSpillableQuery,
        [weak_state](size_t target_bytes) -> size_t {
          auto st = weak_state.lock();
          if (!st) {
            return 0;
          }
          std::shared_lock<std::shared_mutex> lk(st->mu, std::try_to_lock);
          if (!lk.owns_lock() || !st->live || st->budget == nullptr) {
            return 0;
          }
          const auto rctx = ProcessMemoryBudget::CurrentReclaimContext();
          if (rctx.phase == ProcessMemoryBudget::ReclaimPhase::kTrimUnused) {
            // A lent OLTP floor is revoked down to 0: idle 64 KiB stubs of
            // many grants must not keep it (Phase 1 skips unused grants).
            return st->TrimUnused(target_bytes,
                                  rctx.revoke_lent_floor ? 0 : size_t{64} << 10,
                                  /*record_telemetry=*/false);
          }
          st->Request(rctx.epoch, target_bytes, rctx.from_pressure,
                      rctx.from_waiter, rctx.request_bytes);
          return 0;
        },
        {}, std::move(used_hint));
  } catch (...) {
    reclaim_state_.reset();
    granted_bytes_.store(granted_bytes, kRel);
    reclaim_hook_id_ = 0;
  }
}

void QueryMemoryGrant::MoveFrom(QueryMemoryGrant& other) noexcept {
  if (!other.token_issued_.load(kAcq) && other.alive_token_ != nullptr) {
    alive_token_ = std::move(other.alive_token_);
  } else {
    other.InvalidateAliveToken();
    alive_token_ = MakeFreshAliveToken();
  }
  budget_ = std::exchange(other.budget_, nullptr);
  granted_bytes_.store(other.granted_bytes_.exchange(0, kAcqRel), kRel);
  used_bytes_.store(other.used_bytes_.exchange(0, kAcqRel), kRel);
  reported_peak_bytes_.store(other.reported_peak_bytes_.exchange(0, kRlx),
                             kRlx);
  active_consumers_.store(other.active_consumers_.exchange(0, kAcqRel), kRel);
  resident_consumers_.store(other.resident_consumers_.exchange(0, kAcqRel),
                            kRel);
  fixed_resident_bytes_.store(other.fixed_resident_bytes_.exchange(0, kAcqRel),
                              kRel);
  reclaim_state_ = std::move(other.reclaim_state_);
  active_grants_ = std::move(other.active_grants_);
  elastic_solo_ = std::exchange(other.elastic_solo_, false);
  reclaim_hook_id_ = std::exchange(other.reclaim_hook_id_, 0);
  limited_ = std::exchange(other.limited_, false);
  allow_auto_grow_ = std::exchange(other.allow_auto_grow_, false);
  wait_ns_ = std::exchange(other.wait_ns_, 0);
  max_grant_bytes_ = std::exchange(other.max_grant_bytes_, 0);
}

QueryMemoryGrant::QueryMemoryGrant(QueryMemoryGrant&& other) noexcept
    : alive_token_(nullptr) {
  CHECK_MSG(other.active_consumers_.load(kAcq) == 0,
            "moving a QueryMemoryGrant with active consumers is unsafe");
  MoveFrom(other);
}

QueryMemoryGrant& QueryMemoryGrant::operator=(
    QueryMemoryGrant&& other) noexcept {
  if (this != &other) {
    CHECK_MSG(
        active_consumers_.load(kAcq) == 0,
        "assigning to a QueryMemoryGrant with active consumers is unsafe");
    CHECK_MSG(other.active_consumers_.load(kAcq) == 0,
              "moving a QueryMemoryGrant with active consumers is unsafe");
    InvalidateAliveToken();
    ReleaseGrant();
    MoveFrom(other);
  }
  return *this;
}

size_t QueryMemoryGrant::OperatorBudgetBytes(size_t b_min) const noexcept {
  if (const size_t ov = ProcessMemoryBudget::Global().OpMemoryOverrideBytes();
      ov != 0) {
    return std::max(b_min, ov);
  }
  const size_t grant = GrantedBytes();
  if (grant != 0) {
    // Resident consumers keep their fixed bytes; only growing ones share the
    // rest. Never 0, which callers read as "no budget". The counts load
    // before the bytes (MarkResident publishes them in the other order).
    const size_t growing = std::max<size_t>(1, GrowingConsumerCount());
    const size_t fixed = fixed_resident_bytes_.load(kAcq);
    return std::max<size_t>(1, (grant > fixed ? grant - fixed : 0) / growing);
  }
  if (limited_) {
    return std::max<size_t>(1, b_min);
  }
  size_t ceil = QueryMemoryCoordinator::Global().MaxGrantFromEnv();
  if (ceil == 0) {
    const ProcessMemoryBudget& pb =
        budget_ != nullptr ? *budget_ : ProcessMemoryBudget::Global();
    ceil = pb.Unlimited() ? QueryMemoryCoordinator::kDefaultMaxGrantBytes
                          : pb.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  }
  return std::max(b_min, ceil);
}

size_t QueryMemoryGrant::ComputeEffectiveDop(size_t requested_dop,
                                             size_t b_op_bytes,
                                             size_t b_min_bytes) noexcept {
  const size_t dop = std::max<size_t>(1, requested_dop);
  if (b_min_bytes == 0 || b_op_bytes == 0) {
    return dop;
  }
  return std::min(dop, std::max<size_t>(1, b_op_bytes / b_min_bytes));
}

void QueryMemoryGrant::RecordPeak(size_t used) noexcept {
  size_t peak = reported_peak_bytes_.load(kRlx);
  while (used > peak &&
         !reported_peak_bytes_.compare_exchange_weak(peak, used, kRlx, kRlx)) {
  }
  if (used > peak) {
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(used);
  }
}

bool QueryMemoryGrant::TryConsume(size_t bytes) noexcept {
  if (bytes == 0) {
    return true;
  }
  auto denied = [bytes] {
    OocQueryScope::RecordGrantDenial(bytes);
    return false;
  };
  if (ProcessMemoryBudget::Global().ConsumeInjectedMemoryFailure()) {
    return denied();
  }
  if (!limited_) {
    RecordPeak(AddSaturatingAtomic(used_bytes_, bytes, kAcqRel));
    return true;
  }
  std::atomic<size_t>& granted_ref = reclaim_state_ != nullptr
                                         ? reclaim_state_->granted_bytes
                                         : granted_bytes_;
  std::atomic<size_t>& used_ref =
      reclaim_state_ != nullptr ? reclaim_state_->used_bytes : used_bytes_;
  size_t cur = used_ref.load(kAcq);
  while (true) {
    const size_t limit = granted_ref.load(kAcq);
    if (cur > limit || bytes > limit - cur) {
      return denied();
    }
    const size_t next = cur + bytes;
    if (used_ref.compare_exchange_weak(cur, next, kAcqRel, kAcq)) {
      // Dekker fence paired with TrimUnused.
      std::atomic_thread_fence(kSeq);
      if (next <= granted_ref.load(kAcq)) {
        RecordPeak(next);
        return true;
      }
      ReleaseConsumed(bytes);
      return denied();
    }
  }
}

void QueryMemoryGrant::ReleaseConsumed(size_t bytes) noexcept {
  SubSaturatingAtomic(
      reclaim_state_ != nullptr ? reclaim_state_->used_bytes : used_bytes_,
      bytes);
}

bool QueryMemoryGrant::IsBudgetUnderPressure() const noexcept {
  return budget_ != nullptr && budget_->UnderMemoryPressure();
}

size_t QueryMemoryGrant::GrowCeilingBytes() const noexcept {
  const size_t pool_max = (budget_ == nullptr || budget_->Unlimited())
                              ? std::numeric_limits<size_t>::max()
                              : budget_->GrantPoolMaxBytes();
  // Elastic solo cap: the only grant of its coordinator, with nobody
  // waiting, may use the whole query pool. A second query lowers it back to
  // the acquire-time max grant (and full reclaim trims unused credit, MB-1).
  const bool solo = elastic_solo_ && active_grants_ != nullptr &&
                    active_grants_->load(kAcq) <= 1 && budget_ != nullptr &&
                    budget_->ActiveReleaseWaiters() == 0;
  return (solo || max_grant_bytes_ == 0) ? pool_max
                                         : std::min(max_grant_bytes_, pool_max);
}

bool QueryMemoryGrant::TryGrow(size_t bytes) noexcept {
  if (!limited_ || budget_ == nullptr || reclaim_state_ == nullptr ||
      bytes == 0 || SpillRequested() ||
      budget_->ConsumeInjectedMemoryFailure()) {
    return false;
  }
  const size_t max_grant = GrowCeilingBytes();
  const size_t cur_granted = reclaim_state_->granted_bytes.load(kAcq);
  if (cur_granted > max_grant || bytes > max_grant - cur_granted) {
    return false;
  }
  // Idle headroom first; then table caches only (MB-3): never kCodegen or
  // kSpillableQuery, so growing one query cannot spill another.
  if (!budget_->TryReserveGrantBytes(bytes, /*reclaim_columnar=*/true)) {
    return false;
  }
  std::shared_lock<std::shared_mutex> lk(reclaim_state_->mu);
  if (!reclaim_state_->live) {
    lk.unlock();
    budget_->Release(MemoryPoolKind::kQuery, bytes);
    return false;
  }
  size_t cur = reclaim_state_->granted_bytes.load(kAcq);
  while (true) {
    if (cur > max_grant || bytes > max_grant - cur) {
      lk.unlock();
      budget_->Release(MemoryPoolKind::kQuery, bytes);
      return false;
    }
    if (reclaim_state_->granted_bytes.compare_exchange_weak(cur, cur + bytes,
                                                            kAcqRel, kAcq)) {
      return true;
    }
  }
}

bool QueryMemoryGrant::SpillRequested() const noexcept {
  if (reclaim_state_ == nullptr) {
    return false;
  }
  ResetSpillRequestedIfSubsided();
  return (reclaim_state_->spill_state.load(kAcq) & 1ULL) != 0;
}

size_t QueryMemoryGrant::ReleaseUnusedGrantForReclaim(
    size_t min_retain_bytes) noexcept {
  if (!limited_ || budget_ == nullptr || reclaim_state_ == nullptr ||
      (reclaim_state_->spill_state.load(kAcq) & 1ULL) == 0) {
    return 0;
  }
  const size_t init_granted = reclaim_state_->granted_bytes.load(kAcq);
  const size_t init_floor =
      std::max(reclaim_state_->used_bytes.load(kAcq), min_retain_bytes);
  if (init_granted <= init_floor) {
    return 0;
  }
  uint64_t seen_epoch = 0;
  size_t target = 0;
  {
    std::scoped_lock lk(reclaim_state_->meta_mu);
    if ((reclaim_state_->spill_state.load(kRlx) & 1ULL) == 0 ||
        reclaim_state_->reclaim_target_bytes == 0) {
      target = 0;
    } else {
      seen_epoch = reclaim_state_->epoch_and_flags >> 2;
      target = std::min(reclaim_state_->reclaim_target_bytes,
                        init_granted - init_floor);
      reclaim_state_->reclaim_target_bytes -= target;
    }
  }
  if (target == 0) {
    ResetSpillRequestedIfSubsided();
    return 0;
  }
  const size_t released = reclaim_state_->TrimUnused(target, min_retain_bytes,
                                                     /*record_telemetry=*/true);
  if (target > released) {
    // Another worker can clear the bit while our claim is in flight.
    // Republish any remainder if this epoch is still active.
    reclaim_state_->Republish(seen_epoch, target - released);
  }
  ResetSpillRequestedIfSubsided();
  return released;
}

void QueryMemoryGrant::ReleaseGrant() noexcept {
  if (auto count = std::exchange(active_grants_, nullptr); count != nullptr) {
    SubSaturatingAtomic(*count, 1);
  }
  if (budget_ != nullptr && reclaim_hook_id_ != 0) {
    budget_->UnregisterReclaimHook(std::exchange(reclaim_hook_id_, 0));
  }
  size_t granted = 0;
  if (reclaim_state_ != nullptr) {
    {
      std::unique_lock<std::shared_mutex> lk(reclaim_state_->mu);
      reclaim_state_->live = false;
      granted = reclaim_state_->granted_bytes.exchange(0, kAcqRel);
      reclaim_state_->used_bytes.store(0, kRel);
      reclaim_state_->budget = nullptr;
    }
    reclaim_state_.reset();
  } else {
    granted = granted_bytes_.exchange(0, kAcqRel);
    used_bytes_.store(0, kRel);
  }
  if (budget_ != nullptr && granted > 0) {
    budget_->Release(MemoryPoolKind::kQuery, granted);
    // No lock is held here; the gate skips small grants without sampling.
    (void)budget_->MaybeTrimHeapAfterQuery(granted);
  }
  budget_ = nullptr;
}

QueryMemoryCoordinator& QueryMemoryCoordinator::Global() {
  static QueryMemoryCoordinator instance(&ProcessMemoryBudget::Global());
  return instance;
}

QueryMemoryCoordinator::QueryMemoryCoordinator(ProcessMemoryBudget* budget)
    : budget_(budget) {
  if (budget_ != nullptr) {
    std::weak_ptr<ReleaseSignal> weak_sig = signal_;
    release_listener_id_ = budget_->RegisterReleaseListener(
        [weak_sig] {
          if (const auto sig = weak_sig.lock()) {
            SignalRelease(*sig);
          }
        },
        true);
  }
}

QueryMemoryCoordinator::~QueryMemoryCoordinator() {
  if (budget_ != nullptr && release_listener_id_ != 0) {
    budget_->UnregisterReleaseListener(release_listener_id_);
  }
}

size_t QueryMemoryCoordinator::MaxGrantFromEnv() const noexcept {
  const size_t proc_max =
      budget_ != nullptr
          ? budget_->EffectivePoolMaxBytes(MemoryPoolKind::kQuery)
          : kDefaultMaxGrantBytes;
  const bool bounded_pool =
      budget_ != nullptr &&
      (!budget_->Unlimited() || proc_max < std::numeric_limits<size_t>::max());
  const size_t default_max =
      bounded_pool ? (proc_max > 0 ? std::max<size_t>(1, proc_max / 2) : 0)
                   : kDefaultMaxGrantBytes;
  const size_t req =
      platform::ReadEnvUnsignedSize("TINYLAMB_QUERY_MEMORY_BYTES", default_max);
  return (req > 0 && bounded_pool) ? std::min(req, proc_max) : req;
}

uint64_t QueryMemoryCoordinator::WaitTimeoutMsFromEnv() noexcept {
  const uint64_t raw = platform::ReadEnvUnsignedSize(
      "TINYLAMB_GRANT_WAIT_TIMEOUT_MS", kDefaultWaitTimeoutMs);
  return std::min<uint64_t>(
      raw, static_cast<uint64_t>(std::numeric_limits<int64_t>::max()));
}

void QueryMemoryCoordinator::NotifyReleased() { SignalRelease(*signal_); }

StatusOr<QueryMemoryGrant> QueryMemoryCoordinator::AcquireGrant(
    size_t preferred_bytes, size_t min_bytes,
    std::optional<uint64_t> wait_timeout_ms) {
  if (preferred_bytes == 0 && min_bytes == 0) {
    return QueryMemoryGrant(budget_, 0, false, 0);
  }
  const size_t target_max = std::max(preferred_bytes, min_bytes);
  const size_t pool_ceiling = budget_ != nullptr
                                  ? budget_->GrantPoolMaxBytes()
                                  : std::numeric_limits<size_t>::max();
  if (budget_ != nullptr && !budget_->Unlimited()) {
    if (min_bytes > pool_ceiling) {
      return StatusError(
          StatusCode::kMemoryLimitExceeded,
          "query minimum memory grant " + std::to_string(min_bytes) +
              " bytes exceeds query pool max " + std::to_string(pool_ceiling) +
              " bytes (pool='query')");
    }
    if (pool_ceiling == 0) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "query memory pool max is zero bytes");
    }
  }

  const auto start = std::chrono::steady_clock::now();
  const uint64_t timeout = wait_timeout_ms.value_or(WaitTimeoutMsFromEnv());
  auto elapsed_ns = [&] {
    return static_cast<uint64_t>(std::max<int64_t>(
        0, std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now() - start)
               .count()));
  };
  auto timeout_err = [&] {
    return StatusError(
        StatusCode::kMemoryLimitExceeded,
        "timed out after " + std::to_string(elapsed_ns() / 1'000'000) +
            "ms waiting for memory grant of at least " +
            std::to_string(min_bytes > 0 ? min_bytes : target_max) +
            " bytes from pool 'query' (pool_max=" +
            std::to_string(pool_ceiling) + ", soft_limit=" +
            std::to_string(budget_ != nullptr ? budget_->SoftLimit() : 0) +
            ")");
  };
  const size_t max_env = MaxGrantFromEnv();
  const size_t max_grant =
      (max_env > 0 && budget_ != nullptr && !budget_->Unlimited())
          ? std::min(max_env, pool_ceiling)
          : (max_env > 0 ? max_env : pool_ceiling);
  const size_t capped_max = (budget_ == nullptr || budget_->Unlimited())
                                ? target_max
                                : std::min(target_max, pool_ceiling);
  const size_t preferred_floor = std::max(min_bytes, capped_max / 4);
  const uint64_t preferred_wait_ms =
      timeout == 0 ? 0 : std::min<uint64_t>(timeout / 2, 50);
  // An explicit TINYLAMB_QUERY_MEMORY_BYTES is a hard per-query cap; only the
  // derived default (half the pool) is elastic for a solo query.
  const char* const max_env_raw =
      platform::GetEnv("TINYLAMB_QUERY_MEMORY_BYTES");
  const bool elastic_solo = max_env_raw == nullptr || max_env_raw[0] == '\0';
  auto make_grant = [&](size_t granted_bytes) {
    QueryMemoryGrant grant(budget_, granted_bytes, true, elapsed_ns(),
                           max_grant);
    active_grants_->fetch_add(1, kAcqRel);
    grant.active_grants_ = active_grants_;
    grant.elastic_solo_ = elastic_solo;
    return grant;
  };

  auto try_once = [&](size_t floor_bytes, size_t* granted_out,
                      Status* err_out) -> bool {
    if (budget_ == nullptr) {
      *granted_out = target_max;
      return true;
    }
    if (budget_->ConsumeInjectedMemoryFailure()) {
      return false;
    }
    // Step 1: take the full request from idle headroom without evicting any
    // table cache.
    if (budget_->TryReserveGrantBytes(capped_max,
                                      /*reclaim_columnar=*/false)) {
      *granted_out = capped_max;
      return true;
    }
    const size_t probe_floor = std::min(capped_max, floor_bytes);
    // Step 2: if at least half of the request (and floor) is already free,
    // settle for that headroom instead of evicting warm kColumnar caches.
    const size_t no_reclaim_floor = std::max(probe_floor, capped_max / 2);
    {
      const size_t room = std::min(capped_max, budget_->GrantReserveHeadroom());
      if (room >= std::max<size_t>(1, no_reclaim_floor) &&
          budget_->TryReserveGrantBytes(room, /*reclaim_columnar=*/false)) {
        *granted_out = room;
        return true;
      }
    }
    // Step 3: free headroom is genuinely starved (< no_reclaim_floor); evict
    // table caches before settling for less than the request, since they are
    // the cheapest memory to give up and never spill another query.
    if (budget_->TryReserveGrantBytes(capped_max,
                                      /*reclaim_columnar=*/true)) {
      *granted_out = capped_max;
      return true;
    }
    auto probe_no_reclaim = [&]() -> bool {
      // Take a partial headroom (e.g. what kColumnar reclaim freed) whole
      // before halving, which could discard up to half of it.
      const size_t room = std::min(capped_max, budget_->GrantReserveHeadroom());
      if (room < capped_max && room >= std::max<size_t>(1, probe_floor) &&
          budget_->TryReserveGrantBytes(room, /*reclaim_columnar=*/false)) {
        *granted_out = room;
        return true;
      }
      // capped_max itself was just refused; start at its half.
      for (size_t probe = capped_max > std::max<size_t>(probe_floor, 1)
                              ? std::max(probe_floor, capped_max / 2)
                              : capped_max;
           ; probe = std::max(probe_floor, probe / 2)) {
        if (budget_->TryReserveGrantBytes(probe, /*reclaim_columnar=*/false)) {
          *granted_out = probe;
          return true;
        }
        if (probe <= probe_floor || probe <= 1) {
          return false;
        }
      }
    };
    if (probe_no_reclaim()) {
      return true;
    }
    // Single reclaim attempt per round (MB-2) instead of one per halving probe.
    if (budget_->TryReserveGrantBytesWithReclaim(capped_max, err_out)) {
      *granted_out = capped_max;
      return true;
    }
    return probe_no_reclaim();
  };

  size_t granted = 0;
  Status last_err;
  if (try_once(preferred_floor, &granted, &last_err)) {
    return make_grant(granted);
  }
  if (timeout == 0) {
    if (preferred_floor > min_bytes &&
        try_once(min_bytes, &granted, &last_err)) {
      return make_grant(granted);
    }
    return timeout_err();
  }

  ProcessMemoryBudget::ScopedReleaseWait wait_guard(budget_);
  const auto sig = signal_;
  while (true) {
    const uint64_t seen = sig->epoch.load(kAcq);
    const uint64_t elapsed_ms = elapsed_ns() / 1'000'000;
    const size_t floor_now =
        elapsed_ms < preferred_wait_ms ? preferred_floor : min_bytes;
    if (try_once(floor_now, &granted, &last_err)) {
      return make_grant(granted);
    }
    if (elapsed_ms >= timeout) {
      return timeout_err();
    }
    const uint64_t next_deadline_ms =
        elapsed_ms < preferred_wait_ms ? preferred_wait_ms : timeout;
    std::unique_lock<std::mutex> lk(sig->mu);
    sig->cv.wait_for(lk,
                     std::chrono::milliseconds(
                         std::min<uint64_t>(next_deadline_ms - elapsed_ms, 10)),
                     [&] { return sig->epoch.load(kAcq) != seen; });
  }
}

}  // namespace tinylamb
