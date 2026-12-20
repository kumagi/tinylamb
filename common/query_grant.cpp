/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/query_grant.hpp"

#include <algorithm>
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
  // Bit 0 marks pending pressure. The other bits distinguish successive
  // requests from a concurrent attempt to clear the previous request.
  std::atomic<uint64_t> spill_state{0};
  std::atomic<size_t> reclaim_target_bytes{0};

  void Request(size_t bytes) noexcept {
    if (bytes) AddSaturatingAtomic(reclaim_target_bytes, bytes);
    uint64_t cur = spill_state.load(kRlx);
    while (!spill_state.compare_exchange_weak(cur, (cur | 1ULL) + 2ULL, kAcqRel,
                                              kRlx)) {
    }
  }
};

void QueryMemoryGrant::ResetSpillRequestedIfSubsided() const noexcept {
  if (reclaim_state_ == nullptr) {
    return;
  }
  uint64_t state = reclaim_state_->spill_state.load(kAcq);
  if ((state & 1ULL) == 0 ||
      reclaim_state_->reclaim_target_bytes.load(kAcq) != 0 ||
      (budget_ != nullptr && budget_->UnderMemoryPressure())) {
    return;
  }
  (void)reclaim_state_->spill_state.compare_exchange_strong(
      state, state & ~1ULL, kRel, kRlx);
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
  WithLiveAnchor(alive_,
                 [&] { SubSaturatingAtomic(grant_->active_consumers_, 1); });
  grant_ = nullptr;
  alive_.reset();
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

QueryMemoryGrant::QueryMemoryGrant(ProcessMemoryBudget* budget,
                                   size_t granted_bytes, bool limited,
                                   uint64_t wait_ns) noexcept
    : budget_(budget),
      granted_bytes_(granted_bytes),
      limited_(limited),
      wait_ns_(wait_ns) {
  if (budget_ == nullptr || !limited_ || granted_bytes == 0) {
    return;
  }
  try {
    reclaim_state_ = std::make_shared<ReclaimState>();
    std::weak_ptr<ReclaimState> weak_state = reclaim_state_;
    reclaim_hook_id_ = budget_->RegisterReclaimHook(
        ReclaimStage::kSpillableQuery,
        [weak_state](size_t target_bytes) -> size_t {
          if (auto st = weak_state.lock()) st->Request(target_bytes);
          return 0;
        });
  } catch (...) {
    reclaim_state_.reset();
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
  reclaim_state_ = std::move(other.reclaim_state_);
  reclaim_hook_id_ = std::exchange(other.reclaim_hook_id_, 0);
  limited_ = std::exchange(other.limited_, false);
  wait_ns_ = std::exchange(other.wait_ns_, 0);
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
  const size_t grant = granted_bytes_.load(kAcq);
  if (grant != 0) {
    return grant / std::max<size_t>(1, active_consumers_.load(kAcq));
  }
  if (limited_) {
    return b_min;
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
  size_t cur = used_bytes_.load(kAcq);
  while (true) {
    const size_t limit = granted_bytes_.load(kAcq);
    if (cur > limit || bytes > limit - cur) {
      return denied();
    }
    const size_t next = cur + bytes;
    if (used_bytes_.compare_exchange_weak(cur, next, kAcqRel, kAcq)) {
      // Dekker fence paired with ReleaseUnusedGrantForReclaim.
      std::atomic_thread_fence(kSeq);
      if (next <= granted_bytes_.load(kAcq)) {
        RecordPeak(next);
        return true;
      }
      ReleaseConsumed(bytes);
      return denied();
    }
  }
}

void QueryMemoryGrant::ReleaseConsumed(size_t bytes) noexcept {
  SubSaturatingAtomic(used_bytes_, bytes);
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
  size_t target = reclaim_state_->reclaim_target_bytes.load(kAcq);
  if (target == 0) {
    ResetSpillRequestedIfSubsided();
    return 0;
  }
  const size_t init_granted = granted_bytes_.load(kAcq);
  const size_t init_floor = std::max(used_bytes_.load(kAcq), min_retain_bytes);
  if (init_granted <= init_floor) {
    return 0;
  }
  const size_t want = std::min(init_granted - init_floor, target);
  while (true) {
    if (target == 0) {
      return 0;
    }
    const size_t claim = std::min(target, want);
    if (reclaim_state_->reclaim_target_bytes.compare_exchange_weak(
            target, target - claim, kAcqRel, kAcq)) {
      target = claim;
      break;
    }
  }
  size_t granted = granted_bytes_.load(kAcq);
  while (true) {
    const size_t floor = std::max(used_bytes_.load(kAcq), min_retain_bytes);
    if (granted <= floor) {
      // Another worker can clear the bit while our claim is in flight.
      // Republish any remainder with its own epoch, just like a new request.
      reclaim_state_->Request(target);
      return 0;
    }
    const size_t give_back = std::min(granted - floor, target);
    const size_t next_granted = granted - give_back;
    if (granted_bytes_.compare_exchange_weak(granted, next_granted, kAcqRel,
                                             kAcq)) {
      std::atomic_thread_fence(kSeq);
      const size_t used_after = used_bytes_.load(kAcq);
      size_t released = give_back;
      if (used_after > next_granted) {
        const size_t overshoot = std::min(give_back, used_after - next_granted);
        granted_bytes_.fetch_add(overshoot, kAcqRel);
        released = give_back - overshoot;
      }
      if (target > released) {
        reclaim_state_->Request(target - released);
      }
      if (released > 0) {
        budget_->Release(MemoryPoolKind::kQuery, released);
        budget_->RecordReclaim(released);
      }
      ResetSpillRequestedIfSubsided();
      return released;
    }
  }
}

void QueryMemoryGrant::ReleaseGrant() noexcept {
  if (budget_ != nullptr && reclaim_hook_id_ != 0) {
    budget_->UnregisterReclaimHook(std::exchange(reclaim_hook_id_, 0));
  }
  reclaim_state_.reset();
  const size_t granted = granted_bytes_.exchange(0, kAcqRel);
  used_bytes_.store(0, kRel);
  if (budget_ != nullptr && granted > 0) {
    budget_->Release(MemoryPoolKind::kQuery, granted);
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
  const size_t req = platform::ReadEnvUnsignedSize(
      "TINYLAMB_QUERY_MEMORY_BYTES", std::min(kDefaultMaxGrantBytes, proc_max));
  return (req > 0 && budget_ != nullptr && !budget_->Unlimited())
             ? std::min(req, proc_max)
             : req;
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
  const size_t pool_ceiling =
      budget_ != nullptr
          ? budget_->EffectivePoolMaxBytes(MemoryPoolKind::kQuery)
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
  auto try_once = [&](size_t* granted_out, Status* err_out) -> bool {
    if (budget_ == nullptr) {
      *granted_out = target_max;
      return true;
    }
    const size_t capped_max =
        budget_->Unlimited() ? target_max : std::min(target_max, pool_ceiling);
    for (size_t probe = capped_max;; probe = std::max(min_bytes, probe / 2)) {
      if (budget_->TryReserveWithReclaim(MemoryPoolKind::kQuery, probe,
                                         err_out)) {
        *granted_out = probe;
        return true;
      }
      if (probe <= min_bytes || probe <= 1) {
        return false;
      }
    }
  };

  size_t granted = 0;
  Status last_err;
  if (try_once(&granted, &last_err)) {
    return QueryMemoryGrant(budget_, granted, true, elapsed_ns());
  }
  if (timeout == 0) {
    return timeout_err();
  }

  ProcessMemoryBudget::ScopedReleaseWait wait_guard(budget_);
  const auto sig = signal_;
  while (true) {
    const uint64_t seen = sig->epoch.load(kAcq);
    if (try_once(&granted, &last_err)) {
      return QueryMemoryGrant(budget_, granted, true, elapsed_ns());
    }
    const uint64_t elapsed_ms = elapsed_ns() / 1'000'000;
    if (elapsed_ms >= timeout) {
      return timeout_err();
    }
    std::unique_lock<std::mutex> lk(sig->mu);
    sig->cv.wait_for(
        lk,
        std::chrono::milliseconds(std::min<uint64_t>(timeout - elapsed_ms, 10)),
        [&] { return sig->epoch.load(kAcq) != seen; });
  }
}

}  // namespace tinylamb
