/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/query_grant.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <limits>
#include <string>
#include <utility>

#include "common/log_message.hpp"
#include "common/platform/process.hpp"

namespace tinylamb {
namespace {

size_t ReadGrantEnvU64(const char* name, size_t fallback) noexcept {
  const char* raw = ::tinylamb::platform::GetEnv(name);
  if (raw == nullptr || raw[0] == '\0') {
    return fallback;
  }
  const char* first = raw;
  while (*first == ' ' || *first == '\t' || *first == '\n' || *first == '\r' ||
         *first == '\f' || *first == '\v') {
    ++first;
  }
  if (*first == '-' || *first == '+') {
    return fallback;
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long long parsed = std::strtoull(raw, &end, 10);
  if (errno != 0 || end == raw || *end != '\0' ||
      !std::in_range<size_t>(parsed)) {
    return fallback;
  }
  return static_cast<size_t>(parsed);
}

void AddReclaimTarget(std::atomic<size_t>& target, size_t delta) noexcept {
  if (delta == 0) {
    return;
  }
  size_t cur = target.load(std::memory_order_relaxed);
  while (true) {
    const size_t next = delta > std::numeric_limits<size_t>::max() - cur
                            ? std::numeric_limits<size_t>::max()
                            : cur + delta;
    if (target.compare_exchange_weak(cur, next, std::memory_order_acq_rel,
                                     std::memory_order_relaxed)) {
      break;
    }
  }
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
  const bool issued = token_issued_.exchange(false, std::memory_order_acq_rel);
  if (alive_token_ != nullptr) {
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
}

void QueryMemoryGrant::ResetSpillRequestedIfSubsided() const noexcept {
  if (reclaim_state_ == nullptr) {
    return;
  }
  uint64_t state = reclaim_state_->spill_state.load(std::memory_order_acquire);
  if ((state & 1ULL) == 0) {
    return;
  }
  if (reclaim_state_->reclaim_target_bytes.load(std::memory_order_acquire) !=
      0) {
    return;
  }
  if (budget_ != nullptr && budget_->UnderMemoryPressure()) {
    return;
  }
  // Clear only if no new reclaim hook invocation bumped the epoch since the
  // zero target check above.
  (void)reclaim_state_->spill_state.compare_exchange_strong(
      state, state & ~1ULL, std::memory_order_release,
      std::memory_order_relaxed);
}

QueryMemoryGrant::ActiveConsumerGuard::ActiveConsumerGuard(
    QueryMemoryGrant* grant)
    : grant_(grant),
      alive_(grant != nullptr ? grant->LifetimeToken()
                              : std::weak_ptr<const LifetimeAnchor>{}) {
  if (grant_ != nullptr) {
    grant_->active_consumers_.fetch_add(1, std::memory_order_acq_rel);
  }
}

void QueryMemoryGrant::ActiveConsumerGuard::Reset() {
  if (grant_ != nullptr) {
    if (const auto live = alive_.lock()) {
      std::shared_lock<std::shared_mutex> lk(live->mu);
      if (live->alive) {
        size_t cur = grant_->active_consumers_.load(std::memory_order_acquire);
        while (cur > 0 && !grant_->active_consumers_.compare_exchange_weak(
                              cur, cur - 1, std::memory_order_acq_rel,
                              std::memory_order_acquire)) {
        }
      }
    }
    grant_ = nullptr;
    alive_.reset();
  }
}

QueryMemoryGrant::LocalBatchCache::LocalBatchCache(QueryMemoryGrant* grant,
                                                   size_t refill_bytes)
    : grant_(grant),
      alive_(grant != nullptr ? grant->LifetimeToken()
                              : std::weak_ptr<const LifetimeAnchor>{}),
      refill_bytes_(refill_bytes) {
  // Prevent a single worker/operator's local prefetch chunk from swallowing an
  // entire small query grant (e.g. 256 KiB) and starving sibling operators or
  // parallel workers sharing the same QueryMemoryGrant.
  if (grant_ != nullptr) {
    const size_t granted = grant_->GrantedBytes();
    if (granted > 0 && granted < std::numeric_limits<size_t>::max()) {
      const size_t cap = std::max<size_t>(size_t{4} << 10, granted / 16);
      refill_bytes_ = std::min(refill_bytes_, cap);
    }
  }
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
  const auto live = alive_.lock();
  if (!live) {
    return false;
  }
  std::shared_lock<std::shared_mutex> lk(live->mu);
  if (!live->alive) {
    return false;
  }
  const size_t deficit = bytes - cached_bytes_;
  const size_t available = kMaxBytes - held_bytes_ - cached_bytes_;
  const size_t chunk = std::max(deficit, std::min(refill_bytes_, available));
  if (grant_->TryConsume(chunk)) {
    cached_bytes_ = chunk - deficit;
    held_bytes_ += bytes;
    return true;
  }
  if (chunk != deficit && grant_->TryConsume(deficit)) {
    cached_bytes_ = 0;
    held_bytes_ += bytes;
    return true;
  }
  return false;
}

void QueryMemoryGrant::LocalBatchCache::Release(size_t bytes) {
  const size_t n = std::min(bytes, held_bytes_);
  if (n == 0) {
    return;
  }
  held_bytes_ -= n;
  cached_bytes_ += n;
  // Saturating doubling: a huge refill_bytes_ would wrap in size_t and make
  // the threshold spuriously small, corrupting the released-byte accounting.
  const size_t threshold =
      refill_bytes_ > std::numeric_limits<size_t>::max() / 2
          ? std::numeric_limits<size_t>::max()
          : refill_bytes_ * 2;
  if (cached_bytes_ > threshold && grant_ != nullptr) {
    const size_t excess = cached_bytes_ - refill_bytes_;
    cached_bytes_ -= excess;
    if (const auto live = alive_.lock()) {
      std::shared_lock<std::shared_mutex> lk(live->mu);
      if (live->alive) {
        grant_->ReleaseConsumed(excess);
      }
    }
  }
}

void QueryMemoryGrant::LocalBatchCache::FlushUnusedCache() {
  const size_t cached = cached_bytes_;
  cached_bytes_ = 0;
  if (cached > 0 && grant_ != nullptr) {
    if (const auto live = alive_.lock()) {
      std::shared_lock<std::shared_mutex> lk(live->mu);
      if (live->alive) {
        grant_->ReleaseConsumed(cached);
      }
    }
  }
}

void QueryMemoryGrant::LocalBatchCache::ReleaseAll() {
  const size_t total = held_bytes_ + cached_bytes_;
  held_bytes_ = 0;
  cached_bytes_ = 0;
  if (total > 0 && grant_ != nullptr) {
    if (const auto live = alive_.lock()) {
      std::shared_lock<std::shared_mutex> lk(live->mu);
      if (live->alive) {
        grant_->ReleaseConsumed(total);
      }
    }
  }
}

QueryMemoryGrant::QueryMemoryGrant(ProcessMemoryBudget* budget,
                                   size_t granted_bytes, bool limited,
                                   uint64_t wait_ns) noexcept
    : budget_(budget),
      granted_bytes_(granted_bytes),
      limited_(limited),
      wait_ns_(wait_ns) {
  if (budget_ != nullptr && limited_ && granted_bytes > 0) {
    try {
      reclaim_state_ = std::make_shared<ReclaimState>();
      std::weak_ptr<ReclaimState> weak_state = reclaim_state_;
      reclaim_hook_id_ = budget_->RegisterReclaimHook(
          ReclaimStage::kSpillableQuery,
          [weak_state](size_t target_bytes) -> size_t {
            if (auto state = weak_state.lock()) {
              AddReclaimTarget(state->reclaim_target_bytes, target_bytes);
              uint64_t cur = state->spill_state.load(std::memory_order_relaxed);
              while (!state->spill_state.compare_exchange_weak(
                  cur, (cur | 1ULL) + 2ULL, std::memory_order_acq_rel,
                  std::memory_order_relaxed)) {
              }
            }
            return 0;
          });
    } catch (...) {
      reclaim_state_.reset();
      reclaim_hook_id_ = 0;
    }
  }
}

QueryMemoryGrant::QueryMemoryGrant(QueryMemoryGrant&& other) noexcept
    : alive_token_(nullptr),
      budget_(other.budget_),
      granted_bytes_(other.granted_bytes_.load(std::memory_order_acquire)),
      used_bytes_(other.used_bytes_.load(std::memory_order_acquire)),
      reported_peak_bytes_(
          other.reported_peak_bytes_.exchange(0, std::memory_order_relaxed)),
      active_consumers_(
          other.active_consumers_.load(std::memory_order_acquire)),
      reclaim_state_(std::move(other.reclaim_state_)),
      reclaim_hook_id_(other.reclaim_hook_id_),
      limited_(other.limited_),
      wait_ns_(other.wait_ns_) {
  // ActiveConsumerGuard holds a raw pointer to the grant whose counter it
  // increments. Copying the atomics cannot make (used_bytes_,
  // active_consumers_) a consistent snapshot if a guard updates them
  // concurrently: the guard would keep adjusting the moved-from object.
  // Moving a grant with live consumers is therefore forbidden.
  CHECK_MSG(other.active_consumers_.load(std::memory_order_acquire) == 0,
            "moving a QueryMemoryGrant with active consumers is unsafe");
  // Never transfer an observed alive_token_ to a different object address:
  // LocalBatchCache / LifetimeToken() holders retain a raw pointer to `other`
  // and must see expiration once `other` is moved-from or destroyed.
  if (!other.token_issued_.load(std::memory_order_acquire) &&
      other.alive_token_ != nullptr) {
    alive_token_ = std::move(other.alive_token_);
  } else {
    other.InvalidateAliveToken();
    alive_token_ = MakeFreshAliveToken();
  }
  other.budget_ = nullptr;
  other.granted_bytes_.store(0, std::memory_order_release);
  other.used_bytes_.store(0, std::memory_order_release);
  other.active_consumers_.store(0, std::memory_order_release);
  other.reclaim_hook_id_ = 0;
  other.limited_ = false;
  other.wait_ns_ = 0;
}

QueryMemoryGrant& QueryMemoryGrant::operator=(
    QueryMemoryGrant&& other) noexcept {
  if (this != &other) {
    // Both sides must be free of ActiveConsumerGuards: guards on `other`
    // would keep updating the moved-from counters, and guards on `this`
    // would keep updating counters we are about to overwrite.
    CHECK_MSG(
        active_consumers_.load(std::memory_order_acquire) == 0,
        "assigning to a QueryMemoryGrant with active consumers is unsafe");
    CHECK_MSG(other.active_consumers_.load(std::memory_order_acquire) == 0,
              "moving a QueryMemoryGrant with active consumers is unsafe");
    InvalidateAliveToken();
    ReleaseGrant();
    if (!other.token_issued_.load(std::memory_order_acquire) &&
        other.alive_token_ != nullptr) {
      alive_token_ = std::move(other.alive_token_);
    } else {
      other.InvalidateAliveToken();
      if (alive_token_ == nullptr) {
        alive_token_ = MakeFreshAliveToken();
      }
    }
    budget_ = other.budget_;
    granted_bytes_.store(other.granted_bytes_.load(std::memory_order_acquire),
                         std::memory_order_release);
    used_bytes_.store(other.used_bytes_.load(std::memory_order_acquire),
                      std::memory_order_release);
    active_consumers_.store(
        other.active_consumers_.load(std::memory_order_acquire),
        std::memory_order_release);
    reported_peak_bytes_.store(
        other.reported_peak_bytes_.exchange(0, std::memory_order_relaxed),
        std::memory_order_relaxed);
    reclaim_state_ = std::move(other.reclaim_state_);
    reclaim_hook_id_ = other.reclaim_hook_id_;
    limited_ = other.limited_;
    wait_ns_ = other.wait_ns_;
    other.budget_ = nullptr;
    other.granted_bytes_.store(0, std::memory_order_release);
    other.used_bytes_.store(0, std::memory_order_release);
    other.active_consumers_.store(0, std::memory_order_release);
    other.reclaim_hook_id_ = 0;
    other.limited_ = false;
    other.wait_ns_ = 0;
  }
  return *this;
}

size_t QueryMemoryGrant::OperatorBudgetBytes(size_t b_min) const noexcept {
  const size_t override_bytes =
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes();
  if (override_bytes != 0) {
    return b_min == 0 ? override_bytes : std::max(b_min, override_bytes);
  }
  const size_t grant = granted_bytes_.load(std::memory_order_acquire);
  if (grant == 0) {
    if (limited_) {
      return b_min;
    }
    size_t ceiling = QueryMemoryCoordinator::Global().MaxGrantFromEnv();
    if (ceiling == 0) {
      // TINYLAMB_QUERY_MEMORY_BYTES=0 means "unlimited per-query env cap", not
      // a 0-byte operator cap. Fall back to the query pool's effective ceiling
      // (or kDefaultMaxGrantBytes when the process budget is also unlimited).
      const ProcessMemoryBudget& pb =
          budget_ != nullptr ? *budget_ : ProcessMemoryBudget::Global();
      ceiling = pb.Unlimited()
                    ? QueryMemoryCoordinator::kDefaultMaxGrantBytes
                    : pb.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
    }
    return b_min == 0 ? ceiling : std::max(b_min, ceiling);
  }
  const size_t active =
      std::max<size_t>(1, active_consumers_.load(std::memory_order_acquire));
  // Hand out only the fair share: applying the b_min floor here can make
  // active * b_min exceed the whole grant, so operators see a larger budget
  // than the query actually has and delay spilling. If the share is below
  // b_min the query is simply over-subscribed; TryConsume still enforces the
  // hard grant ceiling.
  return grant / active;
}

size_t QueryMemoryGrant::ComputeEffectiveDop(size_t requested_dop,
                                             size_t b_op_bytes,
                                             size_t b_min_bytes) noexcept {
  const size_t dop = std::max<size_t>(1, requested_dop);
  if (b_min_bytes == 0 || b_op_bytes == 0) {
    return dop;
  }
  const size_t max_workers = std::max<size_t>(1, b_op_bytes / b_min_bytes);
  return std::min(dop, max_workers);
}

void QueryMemoryGrant::RecordPeak(size_t used) noexcept {
  // RecordOperatorPeakBytes is itself a global atomic max over one cache line
  // (plus a thread-local scope-chain walk). Only publish when this grant saw
  // a genuinely new peak; repeated small consumes below the old peak need no
  // cross-thread traffic at all.
  size_t peak = reported_peak_bytes_.load(std::memory_order_relaxed);
  while (used > peak && !reported_peak_bytes_.compare_exchange_weak(
                            peak, used, std::memory_order_relaxed,
                            std::memory_order_relaxed)) {
  }
  if (used > peak) {
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(used);
  }
}

bool QueryMemoryGrant::TryConsume(size_t bytes) noexcept {
  if (bytes == 0) {
    return true;
  }
  if (ProcessMemoryBudget::Global().ConsumeInjectedMemoryFailure()) {
    return false;
  }
  if (!limited_) {
    // Unlimited grants still track usage for peak telemetry and fair-share
    // accounting; saturate instead of wrapping around SIZE_MAX.
    size_t prev = used_bytes_.load(std::memory_order_acquire);
    while (true) {
      const size_t next = bytes > std::numeric_limits<size_t>::max() - prev
                              ? std::numeric_limits<size_t>::max()
                              : prev + bytes;
      if (used_bytes_.compare_exchange_weak(prev, next,
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
        RecordPeak(next);
        return true;
      }
    }
  }
  size_t cur = used_bytes_.load(std::memory_order_acquire);
  while (true) {
    const size_t limit = granted_bytes_.load(std::memory_order_acquire);
    if (cur > limit || bytes > limit - cur) {
      return false;
    }
    const size_t next = cur + bytes;
    if (used_bytes_.compare_exchange_weak(cur, next, std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
      // Dekker fence paired with ReleaseUnusedGrantForReclaim so a concurrent
      // grant shrink cannot push granted_bytes_ below an accepted reservation.
      std::atomic_thread_fence(std::memory_order_seq_cst);
      const size_t limit_after = granted_bytes_.load(std::memory_order_acquire);
      if (next <= limit_after) {
        RecordPeak(next);
        return true;
      }
      ReleaseConsumed(bytes);
      return false;
    }
  }
}

void QueryMemoryGrant::ReleaseConsumed(size_t bytes) noexcept {
  if (bytes == 0) {
    return;
  }
  size_t cur = used_bytes_.load(std::memory_order_acquire);
  while (cur != 0) {
    const size_t next = cur > bytes ? cur - bytes : 0;
    if (used_bytes_.compare_exchange_weak(cur, next, std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
      break;
    }
  }
}

bool QueryMemoryGrant::SpillRequested() const noexcept {
  if (reclaim_state_ == nullptr) {
    return false;
  }
  ResetSpillRequestedIfSubsided();
  return (reclaim_state_->spill_state.load(std::memory_order_acquire) & 1ULL) !=
         0;
}

size_t QueryMemoryGrant::ReleaseUnusedGrantForReclaim(
    size_t min_retain_bytes) noexcept {
  if (!limited_ || budget_ == nullptr || reclaim_state_ == nullptr ||
      (reclaim_state_->spill_state.load(std::memory_order_acquire) & 1ULL) ==
          0) {
    return 0;
  }
  size_t target =
      reclaim_state_->reclaim_target_bytes.load(std::memory_order_acquire);
  if (target == 0) {
    ResetSpillRequestedIfSubsided();
    return 0;
  }
  // Check headroom before claiming reclaim_target_bytes so a full grant keeps
  // the pending target intact until spilling frees bytes below granted_bytes_.
  const size_t initial_granted = granted_bytes_.load(std::memory_order_acquire);
  const size_t initial_used = used_bytes_.load(std::memory_order_acquire);
  const size_t initial_floor = std::max(initial_used, min_retain_bytes);
  if (initial_granted <= initial_floor) {
    return 0;
  }
  const size_t want = std::min(initial_granted - initial_floor, target);
  size_t cur_target = target;
  while (true) {
    if (cur_target == 0) {
      return 0;
    }
    const size_t claim = std::min(cur_target, want);
    if (reclaim_state_->reclaim_target_bytes.compare_exchange_weak(
            cur_target, cur_target - claim, std::memory_order_acq_rel,
            std::memory_order_acquire)) {
      target = claim;
      break;
    }
  }
  size_t granted = granted_bytes_.load(std::memory_order_acquire);
  while (true) {
    const size_t used = used_bytes_.load(std::memory_order_acquire);
    const size_t floor = std::max(used, min_retain_bytes);
    if (granted <= floor) {
      AddReclaimTarget(reclaim_state_->reclaim_target_bytes, target);
      return 0;
    }
    const size_t give_back = std::min(granted - floor, target);
    const size_t next_granted = granted - give_back;
    if (granted_bytes_.compare_exchange_weak(granted, next_granted,
                                             std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
      // Dekker fence paired with TryConsume: restore any overshoot caused by a
      // concurrent reservation that passed its pre-check against `granted`.
      std::atomic_thread_fence(std::memory_order_seq_cst);
      const size_t used_after = used_bytes_.load(std::memory_order_acquire);
      size_t released = give_back;
      if (used_after > next_granted) {
        const size_t overshoot = std::min(give_back, used_after - next_granted);
        granted_bytes_.fetch_add(overshoot, std::memory_order_acq_rel);
        released = give_back - overshoot;
      }
      AddReclaimTarget(reclaim_state_->reclaim_target_bytes, target - released);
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
    budget_->UnregisterReclaimHook(reclaim_hook_id_);
    reclaim_hook_id_ = 0;
  }
  reclaim_state_.reset();
  const size_t granted = granted_bytes_.exchange(0, std::memory_order_acq_rel);
  used_bytes_.store(0, std::memory_order_release);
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
    std::weak_ptr<ReleaseSignal> weak_signal = signal_;
    release_listener_id_ = budget_->RegisterReleaseListener(
        [weak_signal] {
          if (const auto sig = weak_signal.lock()) {
            sig->epoch.fetch_add(1, std::memory_order_acq_rel);
            {
              std::scoped_lock lk(sig->mu);
            }
            sig->cv.notify_all();
          }
        },
        /*only_when_waiters_active=*/true);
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
  const size_t fallback = std::min(kDefaultMaxGrantBytes, proc_max);
  const size_t requested =
      ReadGrantEnvU64("TINYLAMB_QUERY_MEMORY_BYTES", fallback);
  if (requested == 0) {
    return 0;
  }
  return budget_ != nullptr && !budget_->Unlimited()
             ? std::min(requested, proc_max)
             : requested;
}

uint64_t QueryMemoryCoordinator::WaitTimeoutMsFromEnv() noexcept {
  const uint64_t raw =
      ReadGrantEnvU64("TINYLAMB_GRANT_WAIT_TIMEOUT_MS", kDefaultWaitTimeoutMs);
  // 0 is a valid setting meaning "do not wait": AcquireGrant then fails on
  // its first poll instead of turning an intentional no-wait configuration
  // into a 30 second timeout. ReadGrantEnvU64 already treats 0 as a parsed
  // value (only unset/negative/garbage fall back to the default), so keep
  // it here as well.
  // Keep the configured timeout within the signed millisecond range used
  // by callers displaying this setting.
  return std::min<uint64_t>(
      raw, static_cast<uint64_t>(std::numeric_limits<int64_t>::max()));
}

void QueryMemoryCoordinator::NotifyReleased() {
  // Bump epoch and synchronize with sig->mu so a waiter between try_once() and
  // cv.wait_for() cannot miss this notification, while notifying outside mu
  // avoids immediately re-blocking woken waiters on the mutex.
  signal_->epoch.fetch_add(1, std::memory_order_acq_rel);
  {
    std::scoped_lock lk(signal_->mu);
  }
  signal_->cv.notify_all();
}

StatusOr<QueryMemoryGrant> QueryMemoryCoordinator::AcquireGrant(
    size_t preferred_bytes, size_t min_bytes,
    std::optional<uint64_t> wait_timeout_ms) {
  if (preferred_bytes == 0 && min_bytes == 0) {
    return QueryMemoryGrant(budget_, /*granted_bytes=*/0, /*limited=*/false, 0);
  }
  const size_t target_max = std::max(preferred_bytes, min_bytes);
  const size_t pool_ceiling =
      budget_ != nullptr
          ? budget_->EffectivePoolMaxBytes(MemoryPoolKind::kQuery)
          : std::numeric_limits<size_t>::max();
  if (budget_ != nullptr && !budget_->Unlimited() && min_bytes > pool_ceiling) {
    return StatusError(
        StatusCode::kMemoryLimitExceeded,
        "query minimum memory grant " + std::to_string(min_bytes) +
            " bytes exceeds query pool max " + std::to_string(pool_ceiling) +
            " bytes (pool='query')");
  }
  if (budget_ != nullptr && !budget_->Unlimited() && pool_ceiling == 0) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "query memory pool max is zero bytes");
  }

  const auto start = std::chrono::steady_clock::now();
  const uint64_t timeout = wait_timeout_ms.value_or(WaitTimeoutMsFromEnv());

  auto try_once = [&](size_t* granted_out, Status* err_out) -> bool {
    if (budget_ == nullptr) {
      *granted_out = target_max;
      return true;
    }
    const size_t capped_max =
        budget_->Unlimited() ? target_max : std::min(target_max, pool_ceiling);
    // First attempt full preferred size (with cross-pool reclaim).
    if (budget_->TryReserveWithReclaim(MemoryPoolKind::kQuery, capped_max,
                                       err_out)) {
      *granted_out = capped_max;
      return true;
    }
    // If bounded below `capped_max`, try elastic shrink down to `min_bytes`.
    // Start no lower than min_bytes: if min_bytes > capped_max/2 a plain
    // halving would skip the entire [min_bytes, capped_max) window.
    size_t probe = std::max(capped_max / 2, min_bytes);
    while (probe >= std::max<size_t>(1, min_bytes)) {
      if (budget_->TryReserveWithReclaim(MemoryPoolKind::kQuery, probe,
                                         err_out)) {
        *granted_out = probe;
        return true;
      }
      if (probe == min_bytes || probe <= 1) {
        break;
      }
      probe = std::max(min_bytes, probe / 2);
    }
    return false;
  };

  size_t granted = 0;
  Status last_err;
  if (try_once(&granted, &last_err)) {
    const auto waited = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - start)
                            .count();
    return QueryMemoryGrant(
        budget_, granted, /*limited=*/true,
        static_cast<uint64_t>(std::max<int64_t>(0, waited)));
  }

  if (timeout == 0) {
    const auto waited = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - start)
                            .count();
    return StatusError(
        StatusCode::kMemoryLimitExceeded,
        "timed out after " +
            std::to_string(std::max<int64_t>(0, waited) / 1'000'000) +
            "ms waiting for memory grant of at least " +
            std::to_string(min_bytes > 0 ? min_bytes : target_max) +
            " bytes from pool 'query' (pool_max=" +
            std::to_string(pool_ceiling) + ", soft_limit=" +
            std::to_string(budget_ != nullptr ? budget_->SoftLimit() : 0) +
            ")");
  }

  // Register as an active waiter BEFORE re-checking try_once() so any
  // concurrent Release() either happened before our wait registration (making
  // freed bytes visible to try_once()) or sees ActiveReleaseWaiters() > 0 and
  // bumps sig->epoch + notifies sig->cv (eliminating lost wakeups).
  ProcessMemoryBudget::ScopedReleaseWait wait_guard(budget_);
  const auto sig = signal_;  // keep the wake-up target alive across the wait
  while (true) {
    const uint64_t seen_epoch = sig->epoch.load(std::memory_order_acquire);
    if (try_once(&granted, &last_err)) {
      const auto waited = std::chrono::duration_cast<std::chrono::nanoseconds>(
                              std::chrono::steady_clock::now() - start)
                              .count();
      return QueryMemoryGrant(
          budget_, granted, /*limited=*/true,
          static_cast<uint64_t>(std::max<int64_t>(0, waited)));
    }
    const auto now = std::chrono::steady_clock::now();
    const auto elapsed_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(now - start)
            .count());
    if (elapsed_ms >= timeout) {
      break;
    }
    const auto slice =
        std::chrono::milliseconds(std::min<uint64_t>(timeout - elapsed_ms, 10));
    std::unique_lock<std::mutex> lk(sig->mu);
    sig->cv.wait_for(lk, slice, [&] {
      return sig->epoch.load(std::memory_order_acquire) != seen_epoch;
    });
  }

  const auto waited = std::chrono::duration_cast<std::chrono::nanoseconds>(
                          std::chrono::steady_clock::now() - start)
                          .count();
  return StatusError(
      StatusCode::kMemoryLimitExceeded,
      "timed out after " +
          std::to_string(std::max<int64_t>(0, waited) / 1'000'000) +
          "ms waiting for memory grant of at least " +
          std::to_string(min_bytes > 0 ? min_bytes : target_max) +
          " bytes from pool 'query' (pool_max=" + std::to_string(pool_ceiling) +
          ", soft_limit=" +
          std::to_string(budget_ != nullptr ? budget_->SoftLimit() : 0) + ")");
}

}  // namespace tinylamb
