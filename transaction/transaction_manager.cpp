/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "transaction/transaction_manager.hpp"

#include <bitset>
#include <cstdio>
#include <cstring>
#include <exception>
#include <new>
#include <ranges>
#include <unordered_set>

#include "common/container_util.hpp"
#include "common/crc32c.hpp"
#include "common/exception_status.hpp"
#include "common/platform/process.hpp"
#include "common/spill/spill_store.hpp"
#include "common/unwind_guard.hpp"
#include "page/page_manager.hpp"
#include "recovery/logger.hpp"
#include "recovery/recovery_manager.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {

namespace detail {
size_t CapByTxPool(size_t cap, size_t floor, size_t divisor) noexcept {
  const size_t pool =
      ProcessMemoryBudget::Global().EffectivePoolMaxBytes(MemoryPoolKind::kTx);
  return pool > 0 ? std::min(cap, std::max(floor, pool / divisor)) : cap;
}
}  // namespace detail

namespace {
using Clock = std::chrono::steady_clock;
using Ms = std::chrono::milliseconds;
using Ns = std::chrono::nanoseconds;
constexpr auto kRlx = std::memory_order_relaxed;
constexpr auto kAcq = std::memory_order_acquire;
constexpr auto kRel = std::memory_order_release;
constexpr auto kAcqRel = std::memory_order_acq_rel;
constexpr uint64_t kMaxU64 = std::numeric_limits<uint64_t>::max();
constexpr auto kWriteIntentPollInterval = Ms(10);
constexpr auto kHolderAbortGiveupDelay = Ms(250);

uint64_t ElapsedNsSince(Clock::time_point start) noexcept {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<Ns>(Clock::now() - start).count());
}

int64_t NowMs() noexcept {
  return std::chrono::duration_cast<Ms>(Clock::now().time_since_epoch())
      .count();
}

Status DrainTimeoutError() {
  return StatusError(StatusCode::kConflicts,
                     "index-undo reservation drain timed out");
}

void WakeCv(std::mutex& mu, std::condition_variable& cv) noexcept {
  {
    std::scoped_lock lk(mu);
  }
  cv.notify_all();
}

void StopWorker(std::atomic<bool>& stop, std::mutex& mu,
                std::condition_variable& cv, auto& worker) noexcept {
  stop.store(true, kRel);
  WakeCv(mu, cv);
  if (worker.joinable()) {
    worker.join();
  }
}

template <typename T>
T AtomicSatSub(std::atomic<T>& dst, T delta,
               std::memory_order ok = kRlx) noexcept {
  T cur = dst.load(ok == kRlx ? kRlx : kAcq);
  while (cur > 0) {
    const T sub = std::min(cur, delta);
    if (dst.compare_exchange_weak(cur, cur - sub, ok, kRlx)) {
      return sub;
    }
  }
  return 0;
}

template <typename T, typename Cmp = std::less<>>
void SortUnique(std::vector<T>& v, Cmp cmp = {}) {
  std::sort(v.begin(), v.end(), cmp);
  v.erase(std::unique(v.begin(), v.end()), v.end());
}

template <typename Fn>
void RunNoexceptOp(const char* op, txn_id_t txn_id, const char* context,
                   Fn&& fn) noexcept {
  try {
    fn();
  } catch (const std::exception& e) {
    (void)std::fprintf(stderr, "tinylamb: %s failed during %s (txn %llu): %s\n",
                       op, context, static_cast<unsigned long long>(txn_id),
                       e.what());
  } catch (...) {
    (void)std::fprintf(stderr,
                       "tinylamb: %s failed during %s (txn %llu): unknown\n",
                       op, context, static_cast<unsigned long long>(txn_id));
  }
}

bool RateLimitWindowElapsed(std::atomic<int64_t>& last_ms,
                            int64_t interval_ms) noexcept {
  const int64_t now_ms = NowMs();
  int64_t prev = last_ms.load(kRlx);
  return (prev == 0 || now_ms - prev >= interval_ms) &&
         last_ms.compare_exchange_strong(prev, now_ms == 0 ? 1 : now_ms, kRlx);
}

bool ProgressResetDisabledFromEnv() {
  thread_local uint64_t gen = 0;
  thread_local bool val = false;
  if (const uint64_t g = platform::EnvGeneration(); gen != g) [[unlikely]] {
    val = platform::EnvTruthy("TINYLAMB_INTENT_NO_PROGRESS_RESET");
    gen = g;
  }
  return val;
}

void ClampDeadlineToStatement(const Transaction& txn,
                              Clock::time_point* deadline) noexcept {
  if (const int64_t sd = txn.StatementDeadlineNs(); sd != 0) {
    *deadline = std::min(*deadline, Clock::time_point(Ns(sd)));
  }
}

void LogWalScanError(const char* ctx, RecoveryManager::WalScanStep step,
                     lsn_t lsn, txn_id_t owner, lsn_t end_lsn = 0) {
  LOG(ERROR) << ctx
             << (step == RecoveryManager::WalScanStep::kCorrupt
                     ? " hit corrupt WAL record"
                     : " failed")
             << " at LSN " << lsn
             << (end_lsn != 0 ? " (end=" + std::to_string(end_lsn) + ")" : "")
             << " for txn " << owner;
}

auto MakeWaiterGuard(auto& s) noexcept {
  s.waiter_count.fetch_add(1, std::memory_order_seq_cst);
  return UnwindGuard([&s] { s.waiter_count.fetch_sub(1, kRel); });
}

thread_local std::vector<std::pair<const std::shared_mutex*, uint32_t>>
    tls_held_index_read_gates;

uint32_t* FindTlsGateCount(const std::shared_mutex* m) {
  for (auto& e : tls_held_index_read_gates) {
    if (e.first == m) {
      return &e.second;
    }
  }
  return nullptr;
}

void DecrementTlsGateCount(const std::shared_mutex* m) noexcept {
  if (m != nullptr) {
    if (uint32_t* c = FindTlsGateCount(m); c != nullptr && *c > 0) {
      --(*c);
    }
  }
}

template <size_t N, typename ShardsArray>
struct ShardNotifyBatcher {
  explicit ShardNotifyBatcher(ShardsArray& s) noexcept : shards(s) {}
  void MarkOnly(size_t idx) noexcept {
    if (shards[idx].waiter_count.load(kRlx) != 0) {
      pending.set(idx);
      any = true;
    }
  }
  void MaybeFlushBatch() {
    if (any && ++rows_since_notify >= 256) [[unlikely]] {
      Flush();
    }
  }
  void Flush() {
    if (!any) {
      return;
    }
    for (size_t i = 0; i < N; ++i) {
      if (pending.test(i)) {
        shards[i].write_intent_released.notify_all();
      }
    }
    pending.reset();
    any = false;
    rows_since_notify = 0;
  }
  ShardsArray& shards;
  std::bitset<N> pending;
  bool any{false};
  size_t rows_since_notify{0};
};

template <typename SegHandle, typename Fn>
bool ReadSpilledLsns(const std::shared_ptr<SpillStore>& store,
                     std::unique_ptr<SpillSegmentWriter>& writer,
                     size_t buf_bytes, Fn&& on_span, const bool* wal_failed) {
  auto seg_or = writer->Finish(false);
  if (!seg_or.HasValue()) {
    writer->Abort();  // NOLINT(bugprone-unused-return-value)
    return false;
  }
  if (seg_or.Value() == kInvalidSpillSegmentId) {
    return true;
  }
  if (store == nullptr) {
    return false;
  }
  const SegHandle guard(store, seg_or.Value());
  SpillSegmentReader reader(store.get(), seg_or.Value(),
                            std::clamp<size_t>(buf_bytes, 512, 16384));
  if (!reader.Open().ok() || reader.TotalSize() % sizeof(lsn_t) != 0) {
    return false;
  }
  std::array<lsn_t, 512> chunk{};
  while (!reader.Eof()) {
    auto bytes_or = reader.ReadUpTo(chunk.data(), sizeof(chunk));
    if (!bytes_or.HasValue()) {
      return false;
    }
    const size_t n = bytes_or.Value() / sizeof(lsn_t);
    if (n == 0 || !on_span(std::span<const lsn_t>(chunk.data(), n))) {
      break;
    }
    if (*wal_failed) {
      return true;
    }
  }
  return true;
}
}  // namespace

class TransactionManager::IntentWaiterSlotGuard {
 public:
  IntentWaiterSlotGuard(const TransactionManager* tm, bool acquire) noexcept
      : tm_(tm) {
    if (!acquire || tm_ == nullptr) {
      return;
    }
    const size_t limit = tm_->max_concurrent_intent_waiters_.load(kAcq);
    if (limit == 0) {
      acquired_ = true;
      return;
    }
    size_t cur = tm_->active_intent_waiters_.load(kRlx);
    while (cur < limit) {
      if (tm_->active_intent_waiters_.compare_exchange_weak(cur, cur + 1,
                                                            kAcqRel, kRlx)) {
        acquired_ = counted_ = true;
        return;
      }
    }
  }
  IntentWaiterSlotGuard(const IntentWaiterSlotGuard&) = delete;
  IntentWaiterSlotGuard& operator=(const IntentWaiterSlotGuard&) = delete;
  IntentWaiterSlotGuard(IntentWaiterSlotGuard&&) = delete;
  IntentWaiterSlotGuard& operator=(IntentWaiterSlotGuard&&) = delete;
  ~IntentWaiterSlotGuard() {
    if (counted_) {
      tm_->active_intent_waiters_.fetch_sub(1, kRel);
    }
  }
  [[nodiscard]] bool Acquired() const noexcept { return acquired_; }

 private:
  const TransactionManager* tm_{nullptr};
  bool acquired_{false}, counted_{false};
};

template <typename Fn>
void TransactionManager::WithVersionShard(VersionShard& shard, Fn&& fn) {
  SegVec deferred_drops;
  bool notify = false;
  {
    std::scoped_lock lock(shard.mutex);
    if constexpr (std::is_void_v<
                      std::invoke_result_t<Fn&, VersionShard&, SegVec&>>) {
      fn(shard, deferred_drops);
    } else {
      notify = fn(shard, deferred_drops) && shard.waiter_count.load(kRlx) > 0;
    }
  }
  // TXN-06: release spilled segments outside shard.mutex.
  deferred_drops.clear();
  if (notify) {
    shard.write_intent_released.notify_all();
  }
}

template <typename Fn>
void TransactionManager::ForEachVersionShard(Fn&& fn, size_t begin,
                                             size_t count) {
  for (size_t i = 0; i < count; ++i) {
    WithVersionShard(version_shards_[(begin + i) % kVersionShardCount], fn);
  }
}

TransactionManager::VersionMapIter TransactionManager::EraseChainLocked(
    VersionShard& shard, VersionMapIter it, SegVec* drops) {
  ReleaseChainLocked(&it->second, drops);
  const RowPosition rp = it->first;
  auto next = shard.versions.erase(it);
  ForgetVersionChain(rp);
  return next;
}

TransactionManager::TransactionManager(PageManager* pm, Logger* l,
                                       RecoveryManager* r)
    : page_manager_(pm), logger_(l), recovery_(r) {
  write_intent_wait_limit_ms_.store(WriteIntentWaitLimitMsFromEnv(), kRel);
  WireDurabilityWaiter();
  StartGcWorker();
}

void TransactionManager::StopDeadlockDetectorLocked() noexcept {
  StopWorker(deadlock_detector_stop_, deadlock_detector_mu_,
             deadlock_detector_cv_, deadlock_detector_);
}

bool TransactionManager::IsSimultaneousWaitCycle(
    const std::vector<WaitEdgeWindow>& windows) noexcept {
  if (windows.empty()) {
    return false;
  }
  uint64_t lo = windows[0].start, hi = windows[0].end;
  for (size_t i = 1; i < windows.size(); ++i) {
    lo = std::max(lo, windows[i].start);
    hi = std::min(hi, windows[i].end);
  }
  return lo <= hi;
}

void TransactionManager::CorruptIndexReservationOwnerSummaryForTest(
    page_id_t pid, txn_id_t owner, bool erase_entry) {
  auto& shard = index_reservations_[IndexReservationShardIndex(pid)];
  std::scoped_lock lock(shard.mutex);
  const auto it = shard.owner_pages.find(owner);
  if (it == shard.owner_pages.end()) {
    return;
  }
  const size_t removed = it->second;
  if (erase_entry) {
    shard.owner_pages.erase(it);
  } else {
    it->second = 0;
  }
  if (removed > 0) {
    index_reservation_owner_entries_.fetch_sub(removed, kAcqRel);
  }
}

std::ostream& operator<<(std::ostream& o, const TransactionManager& tm) {
  std::scoped_lock lk(tm.transaction_table_lock);
  return o << "TransactionManager(next_txn_id=" << tm.next_txn_id_.load()
           << ", active=" << tm.active_transactions_.size() << ")";
}

void TransactionManager::WireDurabilityWaiter() {
  if (page_manager_ != nullptr && logger_ != nullptr) {
    page_manager_->SetDurableWaiter(
        [this](lsn_t lsn) { return WaitForWalDurable(lsn); });
  }
}

int64_t TransactionManager::WriteIntentWaitLimitMsFromEnv() {
  constexpr int64_t kDefault = 5'000;
  const auto v = platform::ParseUnsignedSizeEnv(
      platform::GetEnv("TINYLAMB_WRITE_INTENT_WAIT_MS"));
  return v && *v > 0 &&
                 *v <= static_cast<size_t>(std::numeric_limits<int64_t>::max())
             ? static_cast<int64_t>(*v)
             : kDefault;
}

TransactionManager::~TransactionManager() {
  StopWorker(gc_stop_, gc_mutex_, gc_cv_, gc_worker_);
  StopDeadlockDetectorLocked();
  if (page_manager_ != nullptr) {
    page_manager_->SetDurableWaiter({});
  }
  std::vector<std::vector<std::shared_ptr<TransactionFinishHook>>> hooks;
  {
    std::scoped_lock lk(transaction_table_lock);
    for (auto& [id, txn] : active_transactions_) {
      if (txn != nullptr) {
        txn->tm_ = nullptr;
        std::scoped_lock hlk(txn->finish_hooks_mu_);
        txn->finish_hooks_finalized_.store(true, kRel);
        if (!txn->finish_hooks_.empty()) {
          hooks.push_back(std::move(txn->finish_hooks_));
          txn->finish_hooks_.clear();
        }
      }
    }
  }
  hooks.clear();
  ResetActiveVersionSegmentIfIdle();
  for (VersionShard& shard : version_shards_) {
    decltype(shard.versions) dead;
    {
      std::scoped_lock lock(shard.mutex);
      for (auto& [rp, chain] : shard.versions) {
        ReleaseChainLocked(&chain, nullptr);
      }
      dead.swap(shard.versions);
    }
    dead.clear();
  }
  if (const size_t rem = version_payload_kTx_charged_.exchange(0, kRlx);
      rem > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kTx, rem);
  }
}

void TransactionManager::StartGcWorker() {
  try {
    gc_worker_ = std::thread([this] { GcWorkerLoop(); });
  } catch (...) {
    gc_stop_.store(true, kRel);
    LOG(ERROR) << "failed to start GC worker: "
               << StatusFromCurrentException("unknown");
  }
  std::scoped_lock lock(deadlock_detector_mutex_);
  if (GetDeadlockPolicy() == DeadlockPolicy::kDeadlockDetect &&
      !deadlock_detector_.joinable()) {
    try {
      deadlock_detector_ = std::thread([this] { DeadlockDetectorLoop(); });
    } catch (...) {
      LOG(ERROR) << "failed to start deadlock detector: "
                 << StatusFromCurrentException("unknown");
      deadlock_policy_.store(static_cast<uint8_t>(DeadlockPolicy::kWoundWait),
                             kRel);
    }
  }
}

void TransactionManager::AddWaitForEdge(txn_id_t waiter, txn_id_t holder,
                                        RowPosition row) {
  {
    std::scoped_lock lk(wait_for_mu_);
    const uint64_t gen = wait_for_generation_.fetch_add(1, kRel) + 1;
    const WaitForEdge edge{.row = row, .holder = holder, .since_gen = gen};
    try {
      const auto [it, ins] = wait_for_edges_.try_emplace(waiter, edge);
      if (ins) {
        wait_for_edge_count_.fetch_add(1, kRlx);
      } else {
        it->second = edge;
      }
    } catch (const std::bad_alloc&) {
      return;
    }
  }
  WakeCv(deadlock_detector_mu_, deadlock_detector_cv_);
}

void TransactionManager::RemoveWaitForEdge(txn_id_t waiter) {
  std::scoped_lock lk(wait_for_mu_);
  if (wait_for_edges_.erase(waiter) != 0) {
    wait_for_edge_count_.fetch_sub(1, kRlx);
    wait_for_generation_.fetch_add(1, kRel);
  }
}

void TransactionManager::RemoveWaitForEdgesOf(txn_id_t holder) {
  if (wait_for_edge_count_.load(kRlx) == 0) {
    return;
  }
  std::scoped_lock lk(wait_for_mu_);
  size_t removed = 0;
  for (auto it = wait_for_edges_.begin(); it != wait_for_edges_.end();) {
    if (it->second.holder == holder || it->first == holder) {
      it = wait_for_edges_.erase(it);
      ++removed;
    } else {
      ++it;
    }
  }
  if (removed > 0) {
    wait_for_edge_count_.fetch_sub(static_cast<int64_t>(removed), kRlx);
    wait_for_generation_.fetch_add(1, kRel);
  }
}

void TransactionManager::DeadlockDetectorLoop() {
  uint64_t analyzed_gen = 0;
  struct EdgeSnap {
    txn_id_t holder{0};
    WaitEdgeWindow win{};
  };
  std::unordered_map<txn_id_t, EdgeSnap> graph;
  std::unordered_map<txn_id_t, uint8_t> state;  // 1=active path, 2=done
  std::unordered_set<txn_id_t> wounded;
  std::vector<txn_id_t> path;
  std::vector<WaitEdgeWindow> wins;
  auto has_work = [&] {
    return wait_for_edge_count_.load(kRlx) > 0 &&
           wait_for_generation_.load(kAcq) != analyzed_gen;
  };
  while (!deadlock_detector_stop_.load(kAcq)) {
    {
      std::unique_lock<std::mutex> lk(deadlock_detector_mu_);
      deadlock_detector_cv_.wait_for(lk, Ms(25), [&] {
        return deadlock_detector_stop_.load(kAcq) || has_work();
      });
    }
    if (deadlock_detector_stop_.load(kAcq)) {
      break;
    }
    if (GetDeadlockPolicy() != DeadlockPolicy::kDeadlockDetect || !has_work()) {
      continue;
    }
    const uint64_t next_gen = wait_for_generation_.load(kAcq);
    try {
      graph.clear();
      {
        std::scoped_lock g(wait_for_mu_);
        const uint64_t snap_gen = wait_for_generation_.load(kAcq);
        graph.reserve(wait_for_edges_.size());
        for (const auto& [w, e] : wait_for_edges_) {
          graph.emplace(
              w, EdgeSnap{.holder = e.holder,
                          .win = {.start = e.since_gen, .end = snap_gen}});
        }
      }
      state.clear();
      state.reserve(graph.size());
      wounded.clear();
      for (const auto& [start, _] : graph) {
        if (state.contains(start)) {
          continue;
        }
        path.clear();
        txn_id_t cur = start;
        bool cycle = false;
        for (size_t hop = 0; hop <= graph.size(); ++hop) {
          const auto [sit, ins] = state.emplace(cur, uint8_t{1});
          if (!ins) {
            if (sit->second == 1) {
              if (auto dup = std::ranges::find(path, cur); dup != path.end()) {
                for (const txn_id_t n : path) {
                  state[n] = 2;
                }
                path.erase(path.begin(), dup);
                cycle = true;
              }
            }
            break;
          }
          path.push_back(cur);
          const auto it = graph.find(cur);
          if (it == graph.end()) {
            break;
          }
          cur = it->second.holder;
        }
        if (!cycle) {
          for (const txn_id_t n : path) {
            state[n] = 2;
          }
          continue;
        }
        wins.clear();
        for (const txn_id_t m : path) {
          if (const auto it = graph.find(m); it != graph.end()) {
            wins.push_back(it->second.win);
          }
        }
        if (IsSimultaneousWaitCycle(wins)) {
          const txn_id_t victim = *std::ranges::max_element(path);
          if (wounded.insert(victim).second) {
            // Release transaction_table_lock before waking shards/table tail.
            std::ignore = WoundActiveTxnAndNotifyShards(victim, true);
          }
        }
      }
      analyzed_gen = next_gen;
    } catch (...) {
      LOG(WARN) << "DeadlockDetectorLoop failed: "
                << StatusFromCurrentException("unknown");
      std::this_thread::sleep_for(Ms(10));
    }
  }
}

void TransactionManager::GcWorkerLoop() {
  bool retained = false, has_fence = false;
  mvcc::GcSweepWakeupFence last_fence;
  while (!gc_stop_.load(kAcq)) {
    {
      std::unique_lock<std::mutex> lk(gc_mutex_);
      gc_cv_.wait_for(lk, Ms(100), [&] {
        return gc_stop_.load(kAcq) ||
               commits_since_gc_.load(kRlx) >= kGcCommitThreshold;
      });
    }
    if (gc_stop_.load(kAcq)) {
      break;
    }
    const uint64_t new_commits = commits_since_gc_.exchange(0, kRlx);
    if (new_commits == 0 && !retained) {
      continue;
    }
    // Lean proof:
    // lean/TinylambOpt/ResearchProofs/EngineDecisions/Goal_MVCC_GcWakeup.lean
    // (sound): when no new commits landed since the last full sweep (with no
    // pending writers), skip scanning all 256 shards if neither the oldest
    // active snapshot nor the WAL durability frontier crossed the wakeup fence.
    if (new_commits == 0 && has_fence) {
      const SnapshotHorizon h = CaptureSnapshotHorizon();
      if (!last_fence.MayReleaseAt(h.gc_horizon, h.durable_lsn)) {
        continue;
      }
    }
    mvcc::GcSweepWakeupFence next_fence;
    bool next_valid = false;
    try {
      GarbageCollectVersions(&next_fence, &next_valid);
      last_fence = next_fence;
      has_fence = next_valid;
    } catch (...) {
      LOG(WARN) << "GcWorkerLoop failed: "
                << StatusFromCurrentException("unknown");
      has_fence = false;
      retained = true;
      continue;
    }
    retained = std::ranges::any_of(page_chain_counts_, [](const auto& s) {
      return s.value.load(kRlx) != 0;
    });
  }
}

Transaction TransactionManager::Begin(bool read_only) {
  const txn_id_t id = next_txn_id_.fetch_add(1);
  if (id == 0) {
    fail_stop_.store(true, kRel);
    LOG(FATAL) << "Transaction id space exhausted: refusing to wrap around";
  }
  Transaction txn(id, this, read_only);
  {
    std::scoped_lock lk(transaction_table_lock);
    txn.snapshot_ts_ = stable_timestamp_.load(kAcq);
    txn.DebugSetTid(static_cast<int64_t>(
        std::hash<std::thread::id>{}(std::this_thread::get_id())));
    active_transactions_.emplace(id, &txn);
    active_snapshots_.emplace(id, txn.snapshot_ts_);
  }
  return txn;
}

Status TransactionManager::RunAbortUndo(Transaction& txn, const char* ctx,
                                        bool fail_stop_on_err,
                                        bool fail_stop_on_throw) noexcept {
  try {
    const Status st = ApplyTransactionAbortRecords(txn);
    if (!st.ok()) {
      LOG(ERROR) << ctx << " undo failed (txn " << txn.ID() << "): " << st;
      if (fail_stop_on_err) {
        fail_stop_.store(true, kRel);
      }
    }
    return st;
  } catch (...) {
    const Status st = StatusFromCurrentException("abort undo threw");
    LOG(ERROR) << ctx << " undo threw (txn " << txn.ID() << "): " << st;
    if (fail_stop_on_throw) {
      fail_stop_.store(true, kRel);
    }
    return st;
  }
}

Status TransactionManager::AppendTerminatorLogLocked(Transaction& txn,
                                                     LogRecord&& lr,
                                                     lsn_t* start_out,
                                                     lsn_t* end_out) {
  txn.serialization_scratch_.clear();
  lr.SerializeTo(txn.serialization_scratch_);
  ASSIGN_OR_RETURN(lsn_t, start, logger_->AddLog(txn.serialization_scratch_));
  txn.prev_lsn_ = start;
  const lsn_t end =
      start + static_cast<lsn_t>(txn.serialization_scratch_.size());
  if (start_out != nullptr) {
    *start_out = start;
  }
  if (end_out != nullptr) {
    *end_out = end;
  }
  return Status::kSuccess;
}

void TransactionManager::FinishTxnFailureNoexcept(
    Transaction& txn, TransactionStatus status, const char* context,
    bool release_edges, bool abort_ool, bool set_fail_stop) noexcept {
  if (set_fail_stop) {
    fail_stop_.store(true, kRel);
  }
  txn.SetStatus(status);
  if (release_edges) {
    RunNoexceptOp("RemoveWaitForEdgesOf", txn.ID(), context,
                  [&] { RemoveWaitForEdgesOf(txn.ID()); });
  }
  RunNoexceptOp("AbortVersions", txn.ID(), context,
                [&] { AbortVersions(txn); });
  if (abort_ool && page_manager_ != nullptr) {
    RunNoexceptOp("AbortOutOfLineValues", txn.ID(), context,
                  [&] { page_manager_->AbortOutOfLineValues(txn.ID()); });
  }
  RunNoexceptOp("ForgetTransaction", txn.ID(), context,
                [&] { ForgetTransaction(txn); });
}

Status TransactionManager::PreCommit(Transaction& txn,
                                     lsn_t* external_durability_target) {
  if (external_durability_target != nullptr) {
    *external_durability_target = 0;
  }
  const UnwindGuard finish_hooks([&] { txn.FinalizeFinishHooks(); });
  if (txn.IsFinished()) {
    return Status::kRuntimeError;
  }
  if (txn.IsWounded()) {
    const Status st = Abort(txn);
    return st.ok() ? Status::kConflicts : st;
  }
  if (fail_stop_.load(kAcq)) {
    return detail::FailStoppedError();
  }
  std::unique_lock<std::shared_mutex> ddl_guard;
  std::shared_lock<std::shared_mutex> dml_guard;
  if (!txn.layout_generation_checks_.empty() ||
      !txn.live_incarnation_checks_.empty()) {
    ddl_guard = std::unique_lock<std::shared_mutex>(layout_commit_mu_);
  } else if (!txn.mutated_incarnations_.empty()) {
    dml_guard = std::shared_lock<std::shared_mutex>(layout_commit_mu_);
  }
  auto release_layout = [&] {
    if (ddl_guard.owns_lock()) {
      ddl_guard.unlock();
    }
    if (dml_guard.owns_lock()) {
      dml_guard.unlock();
    }
  };
  auto layout_stale = [&] {
    return std::ranges::any_of(
        txn.layout_generation_checks_, [](const auto& c) {
          return c.incarnation != nullptr &&
                 c.incarnation->LayoutGeneration() != c.expected_generation;
        });
  };
  auto abort_layout = [&](const char* msg) {
    release_layout();
    const Status st = Abort(txn);
    return st.ok() ? StatusError(StatusCode::kConflicts, msg) : st;
  };
  if (layout_stale()) {
    return abort_layout(
        "table was modified before CREATE INDEX committed; retry");
  }
  if (std::ranges::any_of(txn.live_incarnation_checks_, [&](const auto& inc) {
        return inc != nullptr && !inc->IsLiveOrDroppedBy(txn.ID());
      })) {
    return abort_layout("table was dropped before DDL committed");
  }
  if (!txn.IsReadOnly()) {
    RemoveWaitForEdgesOf(txn.ID());
  }
  const bool needs_commit =
      !txn.IsReadOnly() && (txn.HasLogRecord() || !txn.write_set_.empty() ||
                            !txn.mutated_index_roots_.empty() ||
                            !txn.recycled_page_allocations_.empty());
  lsn_t own_end = 0;
  if (needs_commit) {
    lsn_t commit_start = 0;
    bool layout_conflict = false;
    Status append_st = Status::kSuccess;
    {
      std::scoped_lock cg(txn.chain_mu_);
      if (layout_stale()) {
        layout_conflict = true;
      } else if (logger_ == nullptr) {
        append_st =
            StatusError(StatusCode::kIOError, "no WAL configured for commit");
        txn.SetStatus(TransactionStatus::kAborted);
      } else {
        append_st = AppendTerminatorLogLocked(
            txn, LogRecord(txn.prev_lsn_, txn.txn_id_, LogType::kCommit),
            &commit_start, &own_end);
        if (append_st.ok()) {
          txn.prev_end_lsn_ = own_end;
          txn.SetStatus(TransactionStatus::kCommitted);
        } else {
          if (page_manager_ != nullptr) {
            fail_stop_.store(true, kRel);
          }
          txn.SetStatus(TransactionStatus::kAborted);
        }
      }
    }
    if (layout_conflict) {
      return abort_layout(
          "table was modified before CREATE INDEX committed; retry");
    }
    if (!append_st.ok()) {
      release_layout();
      txn.MarkAbortStarted();
      RemoveWaitForEdgesOf(txn.ID());
      std::ignore =
          RunAbortUndo(txn, "commit-failure", true, page_manager_ != nullptr);
      FinishTxnFailureNoexcept(txn, TransactionStatus::kAborted,
                               "precommit-append-failure", false, true, false);
      return append_st;
    }
    try {
      for (page_id_t pid : txn.recycled_page_allocations_) {
        CommitRecycledPageAllocation(txn, pid);
      }
      txn.recycled_page_allocations_.clear();
      NotePublishedCommitLsn(own_end);
      if (page_manager_ != nullptr) {
        page_manager_->CommitOutOfLineValues(txn.ID());
      }
      Status pub = ApplyTransactionCommitRecords(txn, commit_start, own_end);
      if (pub.ok()) {
        pub = CommitVersions(txn, own_end);
      }
      if (!pub.ok()) {
        LOG(ERROR) << "PreCommit failed mid-publication (txn " << txn.ID()
                   << "): " << pub;
        release_layout();
        FinishTxnFailureNoexcept(txn, TransactionStatus::kCommitted,
                                 "precommit-publish-failure", true, false,
                                 true);
        return pub;
      }
      txn.BumpMutatedTableLayoutGenerations();
      release_layout();
      ReleaseIndexUndoReservations(txn);
    } catch (...) {
      const Status err =
          StatusFromCurrentException("PreCommit failed mid-publication");
      LOG(ERROR) << "PreCommit failed mid-publication (txn " << txn.ID()
                 << "): " << err;
      FinishTxnFailureNoexcept(txn, TransactionStatus::kCommitted,
                               "precommit-exception", true, true, true);
      return err;
    }
  } else {
    if (txn.IsCatalogDirty()) {
      const uint64_t ts = AllocatePendingCommit();
      PublishCommit(ts);
      NotifyCatalogCommitted(ts);
    }
    txn.SetStatus(TransactionStatus::kCommitted);
    release_layout();
  }
  const UnwindGuard clear_phase([&] { txn.DebugSetPhase(nullptr); });
  const lsn_t sync_own =
      (needs_commit && synchronous_commit_.load()) ? own_end : 0;
  const lsn_t dep = txn.DurabilityDependence();
  if (external_durability_target != nullptr) {
    *external_durability_target = std::max(sync_own, dep);
    ForgetTransaction(txn);
    return Status::kSuccess;
  }
  Status durable = Status::kSuccess;
  if (sync_own != 0) {
    txn.DebugSetPhase("commit-durable-wait");
    const bool measure = metrics_enabled_.load(kRlx);
    const auto t0 = measure ? Clock::now() : Clock::time_point{};
    durable = WaitForWalDurable(sync_own);
    if (measure) {
      wal_wait_count_.fetch_add(1, kRlx);
      wal_wait_ns_.fetch_add(ElapsedNsSince(t0), kRlx);
    }
  }
  if (durable.ok() && dep != 0) {
    txn.DebugSetPhase(needs_commit ? "dependency-durable-wait"
                                   : "ro-dependency-durable-wait");
    durable = WaitForWalDurable(dep);
  }
  if (!durable.ok()) {
    RemoveWaitForEdgesOf(txn.ID());
    if (!needs_commit && !txn.IsCatalogDirty()) {
      txn.SetStatus(TransactionStatus::kAborted);
    }
  }
  ForgetTransaction(txn);
  return durable;
}

Status TransactionManager::Abort(Transaction& txn) {
  const UnwindGuard finish_hooks([&] { txn.FinalizeFinishHooks(); });
  if (txn.IsFinished()) {
    return Status::kSuccess;
  }
  const bool has_pm = page_manager_ != nullptr;
  if (fail_stop_.load(kAcq)) {
    txn.MarkAbortStarted();
    RemoveWaitForEdgesOf(txn.ID());
    if (!txn.IsReadOnly()) {
      std::ignore = RunAbortUndo(txn, "fail-stop", false, false);
    }
    FinishTxnFailureNoexcept(txn, TransactionStatus::kAborted,
                             "abort-fail-stop", false, true, false);
    return detail::FailStoppedError();
  }
  if (txn.IsReadOnly()) {
    txn.SetStatus(TransactionStatus::kAborted);
    RemoveWaitForEdgesOf(txn.ID());
    ForgetTransaction(txn);
    return Status::kSuccess;
  }
  txn.MarkAbortStarted();
  if (recovery_ == nullptr) {
    Status err = RunAbortUndo(txn, "abort-no-recovery", has_pm, has_pm);
    FinishTxnFailureNoexcept(txn, TransactionStatus::kAborted,
                             "abort-no-recovery", true, true, false);
    if (!err.ok()) {
      return err;
    }
    if (txn.HasLogRecord()) {
      if (has_pm) {
        fail_stop_.store(true, kRel);
      }
      return Status::kRuntimeError;
    }
    return Status::kSuccess;
  }
  RemoveWaitForEdgesOf(txn.ID());
  const UnwindGuard clear_phase([&] { txn.DebugSetPhase(nullptr); });
  Status st = Status::kSuccess;
  try {
    txn.DebugSetPhase("abort-undo-walk");
    st = ApplyTransactionAbortRecords(txn);
    if (!st.ok() && has_pm) {
      fail_stop_.store(true, kRel);
    }
    AbortVersions(txn);
    if (has_pm) {
      page_manager_->AbortOutOfLineValues(txn.ID());
    }
    if (st.ok() && txn.HasLogRecord() && logger_ != nullptr) {
      std::scoped_lock cg(txn.chain_mu_);
      st = AppendTerminatorLogLocked(
          txn, LogRecord::AbortLogRecord(txn.prev_lsn_, txn.txn_id_));
      if (!st.ok() && has_pm) {
        fail_stop_.store(true, kRel);
      }
    }
    txn.SetStatus(TransactionStatus::kAborted);
  } catch (...) {
    const Status err = StatusFromCurrentException("abort failed");
    LOG(ERROR) << "Abort threw mid-undo (txn " << txn.ID() << "): " << err;
    FinishTxnFailureNoexcept(txn, TransactionStatus::kAborted,
                             "abort-exception", false, true, has_pm);
    return err;
  }
  ForgetTransaction(txn);
  return st;
}

TransactionManager::VersionChain& TransactionManager::GetOrCreateVersionChain(
    VersionShard& shard, const RowPosition& rp) {
  auto [it, inserted] = shard.versions.try_emplace(rp);
  if (inserted) {
    const size_t idx = PageChainShardIndex(rp.page_id);
    UnwindGuard undo([&] { shard.versions.erase(it); });
    {
      auto& pcs = page_chain_shards_[idx];
      std::scoped_lock lock(pcs.mutex);
      ++pcs.counts[rp.page_id];
    }
    undo.Disarm();
    page_chain_counts_[idx].value.fetch_add(1, kRel);
  }
  return it->second;
}

void TransactionManager::ForgetVersionChain(const RowPosition& rp) {
  const size_t idx = PageChainShardIndex(rp.page_id);
  page_chain_counts_[idx].value.fetch_sub(1, kRel);
  auto& pcs = page_chain_shards_[idx];
  std::scoped_lock lock(pcs.mutex);
  if (const auto it = pcs.counts.find(rp.page_id);
      it != pcs.counts.end() && --it->second == 0) {
    pcs.counts.erase(it);
  }
}

void TransactionManager::ClearTxnStagedWalState(Transaction& txn) noexcept {
  txn.staged_records_.clear();
  txn.staged_charge_.ReleaseAll();
  txn.staged_bytes_ = 0;
  txn.wal_reread_mode_ = false;
  txn.pending_wal_state_.reset();
}

bool TransactionManager::WoundActiveTxnAndNotifyShards(txn_id_t target,
                                                       bool notify_table_tail) {
  bool wounded = false;
  {
    std::scoped_lock lk(transaction_table_lock);
    if (auto it = active_transactions_.find(target);
        it != active_transactions_.end() && it->second != nullptr) {
      it->second->Wound();
      wounded = true;
    }
  }
  if (wounded) {
    for (VersionShard& s : version_shards_) {
      if (s.waiter_count.load(kAcq) > 0) {
        s.write_intent_released.notify_all();
      }
    }
    if (notify_table_tail && page_manager_ != nullptr) {
      page_manager_->NotifyTableTailWaiters();
    }
  }
  return wounded;
}

const TransactionManager::PendingVersion* TransactionManager::PendingLocked(
    const VersionShard& shard, const RowPosition& rp) {
  const auto it = shard.versions.find(rp);
  if (it == shard.versions.end()) {
    return nullptr;
  }
  const auto& p = it->second.pending;
  return p.has_value() ? &*p : nullptr;
}

const TransactionManager::CommittedVersion*
TransactionManager::FindVisibleVersion(const VersionChain& chain,
                                       uint64_t ts) noexcept {
  for (const auto& v : std::ranges::reverse_view(chain.committed)) {
    if (v.begin_ts <= ts && ts < v.end_ts) {
      return &v;
    }
  }
  return nullptr;
}

Status TransactionManager::CheckIntentEntry(Transaction& txn) const {
  if (fail_stop_.load(kAcq)) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kFailStopped);
    return detail::FailStoppedError();
  }
  if (txn.IsFinished()) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
    return Status::kConflicts;
  }
  if (txn.IsWounded()) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kWounded);
    return Status::kConflicts;
  }
  return Status::kSuccess;
}

Status TransactionManager::WaitForIntentReleaseLocked(
    std::unique_lock<std::mutex>& lock, VersionShard& shard, Transaction& txn,
    const RowPosition& rp, const char* debug_phase, DeadlockPolicy policy,
    bool check_wait_for_cycle, bool track_wait_for_edge,
    bool measure_conflicts) {
  auto holder_id = [&]() -> txn_id_t {
    const auto* p = PendingLocked(shard, rp);
    return p != nullptr ? p->owner : 0;
  };
  auto available = [&] {
    if (txn.IsWounded()) {
      return true;
    }
    const txn_id_t owner = holder_id();
    return owner == 0 || owner == txn.ID();
  };
  auto eval_holder = [&](txn_id_t holder) -> Status {
    if (holder == 0 || holder == txn.ID()) {
      return Status::kSuccess;
    }
    const DeadlockPolicy active =
        check_wait_for_cycle ? GetDeadlockPolicy() : policy;
    if (active == DeadlockPolicy::kNoWait ||
        (active == DeadlockPolicy::kWaitDie && txn.ID() > holder)) {
      return Status::kConflicts;
    }
    if (active == DeadlockPolicy::kWoundWait && txn.ID() < holder) {
      std::ignore = WoundActiveTxnAndNotifyShards(holder, false);
    }
    if (check_wait_for_cycle) {
      std::scoped_lock gl(wait_for_mu_);
      txn_id_t cur = holder;
      for (size_t hops = 0; hops <= wait_for_edges_.size() && cur != 0;
           ++hops) {
        if (cur == txn.ID()) {
          return Status::kConflicts;
        }
        const auto edge = wait_for_edges_.find(cur);
        cur = edge == wait_for_edges_.end() ? 0 : edge->second.holder;
      }
    }
    if (track_wait_for_edge) {
      AddWaitForEdge(txn.ID(), holder, rp);
    }
    return Status::kSuccess;
  };
  const UnwindGuard clear_phase([&] { txn.DebugSetPhase(nullptr); });
  auto fail = [&](Transaction::IntentWaitFailure f, Status st, bool count) {
    if (track_wait_for_edge) {
      RemoveWaitForEdge(txn.ID());
    }
    if (count && measure_conflicts) {
      write_intent_conflicts_.fetch_add(1, kRlx);
    }
    txn.RecordIntentWaitFailure(f);
    return st;
  };
  txn_id_t observed = holder_id();
  if (const Status st = eval_holder(observed); !st.ok()) {
    return fail(Transaction::IntentWaitFailure::kConflict, st, true);
  }
  const auto entry_begin = Clock::now();
  auto deadline = entry_begin + GetWriteIntentWaitLimit();
  ClampDeadlineToStatement(txn, &deadline);
  const bool no_reset = ProgressResetDisabledFromEnv();
  txn.DebugSetPhase(debug_phase);
  if (!available()) {
    const auto guard = MakeWaiterGuard(shard);
    while (!available()) {
      const txn_id_t cur = holder_id();
      if (cur != observed) {
        observed = cur;
        if (const Status st = eval_holder(cur); !st.ok()) {
          return fail(Transaction::IntentWaitFailure::kConflict, st, true);
        }
        if (!no_reset) {
          deadline = Clock::now() + GetWriteIntentWaitLimit();
          ClampDeadlineToStatement(txn, &deadline);
        }
      }
      if (const int64_t abort_ns = AbortStartedNs(cur);
          abort_ns != 0 && Clock::now() - Clock::time_point(Ns(abort_ns)) >=
                               kHolderAbortGiveupDelay) {
        write_intent_holder_abort_giveups_.fetch_add(1, kRlx);
        return fail(Transaction::IntentWaitFailure::kHolderAborting,
                    Status::kConflicts, true);
      }
      if (Clock::now() >= deadline) {
        if (const Status st = txn.CheckStatementTimeout(); !st.ok()) {
          return fail(Transaction::IntentWaitFailure::kTimeout, st, false);
        }
        if (!ExtendIntentDeadlineForDurabilityBarrier(entry_begin, &deadline)) {
          RecordIntentWaitTimeout(txn, rp);
          return fail(Transaction::IntentWaitFailure::kTimeout,
                      Status::kConflicts, true);
        }
      }
      ClampDeadlineToStatement(txn, &deadline);
      shard.write_intent_released.wait_for(lock, kWriteIntentPollInterval);
    }
  }
  if (txn.IsWounded()) {
    return fail(Transaction::IntentWaitFailure::kWounded, Status::kConflicts,
                false);
  }
  if (track_wait_for_edge) {
    RemoveWaitForEdge(txn.ID());
  }
  return Status::kSuccess;
}

bool TransactionManager::FinishAcquireWriteIntentLocked(
    std::unique_lock<std::mutex>& lock, VersionShard& shard, Transaction& txn,
    const RowPosition& rp, std::optional<std::string_view> before) {
  bool installed = false;
  bool result = true;
  try {
    VersionChain& chain = GetOrCreateVersionChain(shard, rp);
    if (chain.pending && chain.pending->owner != txn.ID()) {
      result = false;
    } else {
      if (before && chain.committed.empty()) {
        installed = InstallBaseVersionLocked(&chain, std::string(*before));
      }
      if (!chain.pending) {
        chain.pending =
            PendingVersion{.owner = txn.ID(),
                           .owner_thread = std::this_thread::get_id(),
                           .payload = {},
                           .staged = false};
      }
    }
  } catch (const std::bad_alloc&) {
    if (auto it = shard.versions.find(rp); it != shard.versions.end() &&
                                           !it->second.pending &&
                                           it->second.committed.empty()) {
      shard.versions.erase(it);
      ForgetVersionChain(rp);
    }
    txn.RecordWriteSetFailure(StatusError(StatusCode::kMemoryLimitExceeded,
                                          "out of memory acquiring intent"));
    return false;
  }
  if (installed && ShouldSpillVersions()) {
    lock.unlock();
    MaybeSpillColdVersionPayloads();
  }
  return result;
}

bool TransactionManager::AcquireWriteIntent(
    Transaction& txn, const RowPosition& rp, bool wait,
    std::optional<std::string_view> before) {
  if (!CheckIntentEntry(txn).ok()) {
    return false;
  }
  VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  const bool measure = metrics_enabled_.load(kRlx);
  const auto t0 = measure ? Clock::now() : Clock::time_point{};
  const DeadlockPolicy policy = GetDeadlockPolicy();
  std::unique_lock lock(shard.mutex);
  if (measure) {
    write_intent_attempts_.fetch_add(1, kRlx);
    write_intent_mutex_wait_ns_.fetch_add(ElapsedNsSince(t0), kRlx);
  }
  if (txn.IsWounded()) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kWounded);
    return false;
  }
  auto avail_self = [&] {
    const auto* p = PendingLocked(shard, rp);
    return p == nullptr || p->owner == txn.ID();
  };
  auto conflict = [&](Transaction::IntentWaitFailure f) {
    if (measure) {
      write_intent_conflicts_.fetch_add(1, kRlx);
    }
    txn.RecordIntentWaitFailure(f);
    return false;
  };
  const bool free_now = avail_self();
  if (!wait || policy == DeadlockPolicy::kNoWait) {
    return free_now
               ? FinishAcquireWriteIntentLocked(lock, shard, txn, rp, before)
               : conflict(Transaction::IntentWaitFailure::kConflict);
  }
  IntentWaiterSlotGuard slot(this, !free_now);
  if (!free_now && !slot.Acquired()) {
    return conflict(Transaction::IntentWaitFailure::kConflict);
  }
  if (policy == DeadlockPolicy::kLegacy) {
    auto avail = [&] { return avail_self() || txn.IsWounded(); };
    if (!avail()) {
      auto check_to = [&] {
        if (const Status st = txn.CheckStatementTimeout(); !st.ok()) {
          txn.RecordWriteSetFailure(st);
          return true;
        }
        return false;
      };
      if (check_to()) {
        return conflict(Transaction::IntentWaitFailure::kTimeout);
      }
      const auto guard = MakeWaiterGuard(shard);
      if (!shard.write_intent_released.wait_for(lock, Ms(5), avail)) {
        std::ignore = check_to();
        return conflict(Transaction::IntentWaitFailure::kTimeout);
      }
    }
    if (txn.IsWounded()) {
      txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kWounded);
      return false;
    }
  } else {
    const Status st = WaitForIntentReleaseLocked(
        lock, shard, txn, rp, "intent-wait", policy, false,
        policy == DeadlockPolicy::kDeadlockDetect, measure);
    if (!st.ok()) {
      if (st != Status::kConflicts) {
        txn.RecordWriteSetFailure(st);
      }
      return false;
    }
  }
  return FinishAcquireWriteIntentLocked(lock, shard, txn, rp, before);
}

txn_id_t TransactionManager::PendingOwner(const RowPosition& rp) const {
  const VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  std::scoped_lock lock(shard.mutex);
  const auto* p = PendingLocked(shard, rp);
  return p != nullptr ? p->owner : 0;
}

bool TransactionManager::HasForeignWriteIntent(const Transaction& txn,
                                               const RowPosition& rp) const {
  const txn_id_t owner = PendingOwner(rp);
  return owner != 0 && owner != txn.ID();
}

Status TransactionManager::WaitForRowWriteIntent(Transaction& txn,
                                                 const RowPosition& rp) {
  txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kNone);
  RETURN_IF_FAIL(CheckIntentEntry(txn));
  const DeadlockPolicy policy = GetDeadlockPolicy();
  if (policy == DeadlockPolicy::kNoWait) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
    return Status::kConflicts;
  }
  VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  std::unique_lock lock(shard.mutex);
  const auto* pending = PendingLocked(shard, rp);
  if (pending == nullptr || pending->owner == txn.ID()) {
    return Status::kSuccess;
  }
  IntentWaiterSlotGuard slot(this, true);
  if (!slot.Acquired()) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
    return Status::kConflicts;
  }
  if (pending->owner_thread == std::this_thread::get_id()) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
    return Status::kDuplicates;
  }
  return WaitForIntentReleaseLocked(lock, shard, txn, rp, "unique-intent-wait",
                                    policy, true, true, false);
}

Status TransactionManager::WaitForWalDurable(lsn_t lsn) {
  if (logger_ == nullptr) {
    return Status::kSuccess;
  }
  DurabilityBarrierGuard guard(*this);
  return logger_->WaitForDurable(lsn);
}

bool TransactionManager::ExtendIntentDeadlineForDurabilityBarrier(
    const Clock::time_point wait_begin, Clock::time_point* deadline) const {
  const bool barrier = durability_barrier_waits_.load(kAcq) > 0;
  const lsn_t buf = logger_ == nullptr ? 0 : logger_->BufferedLSN();
  const lsn_t dur = logger_ == nullptr ? 0 : logger_->DurableLSN();
  if (!barrier && (buf <= dur || buf - dur <= (lsn_t{1} << 20))) {
    return false;
  }
  const auto now = Clock::now();
  const auto elapsed = std::chrono::duration_cast<Ms>(now - wait_begin);
  if (elapsed >= kDurabilityIntentWaitFloor) {
    return false;
  }
  *deadline = now + std::min(GetWriteIntentWaitLimit(),
                             kDurabilityIntentWaitFloor - elapsed);
  return true;
}

std::string TransactionManager::FormatActiveTxnState(txn_id_t id,
                                                     bool prefix_status,
                                                     bool include_tid) const {
  std::scoped_lock lk(transaction_table_lock);
  const auto it = active_transactions_.find(id);
  if (it == active_transactions_.end()) {
    return " NOT-IN-REGISTRY";
  }
  if (it->second == nullptr) {
    return {};
  }
  std::string out = prefix_status ? " status=" : " ";
  out += it->second->IsAbortStarted() ? "aborting"
         : it->second->IsFinished()   ? "finished"
                                      : "running";
  if (const char* p = it->second->debug_phase_.load(kRlx)) {
    out += std::string(" phase=") + p;
  }
  if (include_tid) {
    out += " tid=" + std::to_string(it->second->debug_tid_.load(kRlx));
  }
  return out;
}

void TransactionManager::RecordIntentWaitTimeout(const Transaction& txn,
                                                 const RowPosition& rp) {
  const uint64_t timeouts = write_intent_wait_timeouts_.fetch_add(1, kRlx) + 1;
  if (!RateLimitWindowElapsed(last_intent_timeout_warn_ms_,
                              kIntentTimeoutWarnInterval.count())) {
    return;
  }
  std::string info = "no-pending";
  const auto& shard = version_shards_[VersionShardIndex(rp)];
  if (const auto* p = PendingLocked(shard, rp)) {
    info = "holder=" + std::to_string(p->owner) +
           FormatActiveTxnState(p->owner, true, true);
  }
  {
    std::scoped_lock gl(wait_for_mu_);
    info += " waits-for{";
    for (const auto& [w, e] : wait_for_edges_) {
      info += std::to_string(w) + "->" + std::to_string(e.holder) + " ";
    }
    info += "}";
  }
  LOG(WARN) << "write-intent wait timed out after "
            << GetWriteIntentWaitLimit().count() << " ms: txn " << txn.ID()
            << " row {" << rp.page_id << "," << rp.slot
            << "} total=" << timeouts << " " << info << " "
            << DebugDumpAllIndexReservations(txn.ID());
}

bool TransactionManager::SnapshotSeesRow(const Transaction& txn,
                                         const RowPosition& rp) const {
  const VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  std::scoped_lock lock(shard.mutex);
  const auto it = shard.versions.find(rp);
  if (it == shard.versions.end()) {
    return false;
  }
  const VersionChain& chain = it->second;
  if (chain.pending && chain.pending->owner == txn.ID() &&
      chain.pending->staged) {
    return false;
  }
  const auto* v = FindVisibleVersion(chain, txn.SnapshotTimestamp());
  return v != nullptr && v->payload.has_value;
}

bool TransactionManager::DropPendingVersion(Transaction& txn,
                                            const RowPosition& rp,
                                            bool require_staged) {
  bool dropped = false;
  WithVersionShard(version_shards_[VersionShardIndex(rp)],
                   [&](VersionShard& shard, SegVec& drops) {
                     const auto it = shard.versions.find(rp);
                     if (it == shard.versions.end()) {
                       dropped = true;
                       return false;
                     }
                     VersionChain& chain = it->second;
                     if (!chain.pending || chain.pending->owner != txn.ID() ||
                         chain.pending->staged != require_staged) {
                       return false;
                     }
                     ReleaseAndCollectPayload(&chain.pending->payload, &drops);
                     chain.pending.reset();
                     dropped = true;
                     if (chain.committed.empty()) {
                       shard.versions.erase(it);
                       ForgetVersionChain(rp);
                     }
                     return true;
                   });
  if (dropped) {
    txn.write_set_.erase(rp);
  }
  return dropped;
}

std::string TransactionManager::DebugDumpVersionChains(page_id_t pid) const {
  std::string out;
  for (const VersionShard& shard : version_shards_) {
    std::scoped_lock lock(shard.mutex);
    for (const auto& [rp, chain] : shard.versions) {
      if (rp.page_id != pid) {
        continue;
      }
      out += "    chain {" + std::to_string(rp.page_id) + "," +
             std::to_string(rp.slot) + "} committed=[";
      for (const CommittedVersion& v : chain.committed) {
        const std::string desc =
            !v.payload.has_value ? "null"
            : v.payload.spilled
                ? ("spilled:" + std::to_string(v.payload.spill.length) + "B")
                : ("row:" + std::to_string(v.payload.inline_data.size()) + "B");
        out += "{" + std::to_string(v.begin_ts) + "," +
               std::to_string(v.end_ts) + "," + desc + "}";
      }
      out += "]";
      if (chain.pending) {
        out += " pending=txn" + std::to_string(chain.pending->owner) +
               (chain.pending->staged ? "/staged" : "/unstaged") +
               (!chain.pending->payload.has_value
                    ? "/null"
                    : (chain.pending->payload.spilled ? "/spilled" : "/row"));
      }
      out += "\n";
    }
  }
  return out;
}

uint64_t TransactionManager::TotalPageChains() const noexcept {
  uint64_t total = 0;
  for (const auto& slot : page_chain_counts_) {
    total += static_cast<uint64_t>(slot.value.load(kRlx));
  }
  return total;
}

TransactionManager::SnapshotHorizon TransactionManager::CaptureSnapshotHorizon()
    const {
  SnapshotHorizon h;
  std::scoped_lock lk(transaction_table_lock);
  h.active_count = active_transactions_.size();
  const uint64_t stable = stable_timestamp_.load(kAcq);
  for (const auto& [id, snap] : active_snapshots_) {
    if (!h.oldest_snapshot || snap < *h.oldest_snapshot) {
      h.oldest_snapshot = snap;
      h.oldest_txn = id;
    }
  }
  h.gc_horizon =
      h.oldest_snapshot ? std::min(*h.oldest_snapshot, stable) : stable;
  if (logger_ != nullptr) {
    h.durable_lsn = logger_->DurableLSN();
  }
  return h;
}

TransactionRuntimeStats TransactionManager::RuntimeStats() const {
  const SnapshotHorizon h = CaptureSnapshotHorizon();
  const Logger::SyncStats sync =
      logger_ == nullptr ? Logger::SyncStats{} : logger_->GetSyncStats();
  size_t reserved_pages = 0;
  for (const auto& shard : index_reservations_) {
    std::scoped_lock lock(shard.mutex);
    reserved_pages += shard.bytes.size();
  }
  auto ld = [](const auto& a) { return a.load(kRlx); };
  return {
      .wal_sync_count = sync.count,
      .wal_sync_ns = sync.nanoseconds,
      .wal_buffered_bytes = logger_ == nullptr ? 0 : logger_->BufferedLSN(),
      .wal_durable_bytes = logger_ == nullptr ? 0 : logger_->DurableLSN(),
      .wal_wait_count = ld(wal_wait_count_),
      .wal_wait_ns = ld(wal_wait_ns_),
      .write_intent_attempts = ld(write_intent_attempts_),
      .write_intent_conflicts = ld(write_intent_conflicts_),
      .write_intent_wait_timeouts = ld(write_intent_wait_timeouts_),
      .write_intent_holder_abort_giveups =
          ld(write_intent_holder_abort_giveups_),
      .write_intent_mutex_wait_ns = ld(write_intent_mutex_wait_ns_),
      .commit_shard_mutex_wait_ns = ld(commit_shard_mutex_wait_ns_),
      .active_transactions = h.active_count,
      .version_chains = TotalPageChains(),
      .oldest_snapshot_ts = h.oldest_snapshot.value_or(0),
      .current_commit_ts = ld(commit_timestamp_),
      .index_undo_reserved_pages = reserved_pages,
      .index_gate_contended_acquires = ld(index_gate_contended_acquires_),
      .index_gate_wait_ns = ld(index_gate_wait_ns_),
      .index_gate_long_waits = ld(index_gate_long_waits_),
      .table_tail_wait_count =
          page_manager_ == nullptr ? 0 : page_manager_->TailWaitCount(),
      .table_tail_wait_ns =
          page_manager_ == nullptr ? 0 : page_manager_->TailWaitNs(),
      .index_only_visible_serves = ld(index_only_visible_serves_),
      .index_scan_prefetch_pages = ld(index_scan_prefetch_pages_),
      .wal_reread_activations = ld(wal_reread_activations_),
      .wal_reread_bytes = ld(wal_reread_bytes_),
      .write_set_spills = ld(write_set_spills_),
      .write_set_spilled_bytes = ld(write_set_spilled_bytes_),
      .version_spills = ld(version_spills_),
      .version_spill_bytes = ld(version_spill_bytes_),
      .version_payload_resident_bytes = ld(version_payload_resident_bytes_),
  };
}

StatusOr<std::optional<std::string>> TransactionManager::ReadVersionImpl(
    const Transaction& txn, const RowPosition& rp,
    std::optional<std::string_view> physical, bool resolve_head,
    bool latest_only) const {
  if (fail_stop_.load(kAcq)) {
    return detail::FailStoppedError();
  }
  if (txn.IsReadOnly() && physical && VersionShardIdle(rp)) {
    return std::optional<std::string>();
  }
  SpilledPayloadRef spill_ref;
  {
    const VersionShard& shard = version_shards_[VersionShardIndex(rp)];
    std::scoped_lock lock(shard.mutex);
    const auto it = shard.versions.find(rp);
    if (it == shard.versions.end()) {
      return physical ? StatusOr<std::optional<std::string>>(std::nullopt)
                      : Status::kNotExists;
    }
    const VersionChain& chain = it->second;
    const VersionPayload* sel = nullptr;
    if (chain.pending && chain.pending->owner == txn.ID() &&
        chain.pending->staged) {
      sel = &chain.pending->payload;
    } else if (chain.committed.empty()) {
      return physical ? StatusOr<std::optional<std::string>>(std::nullopt)
                      : Status::kNotExists;
    } else if (const CommittedVersion* v =
                   (latest_only || (resolve_head && chain.pending &&
                                    chain.pending->owner == txn.ID()))
                       ? &chain.committed.back()
                       : FindVisibleVersion(chain, txn.SnapshotTimestamp())) {
      if (v->commit_lsn != 0) {
        txn.RecordDurabilityDependence(v->commit_lsn);
      }
      sel = &v->payload;
    } else {
      return Status::kNotExists;
    }
    if (!sel->has_value) {
      return Status::kNotExists;
    }
    if (!sel->spilled) {
      try {
        return std::optional<std::string>(sel->inline_data);
      } catch (const std::bad_alloc&) {
        return Status::kMemoryLimitExceeded;
      }
    }
    spill_ref = sel->spill;
  }
  return ReadSpilledVersionPayload(spill_ref);
}

bool TransactionManager::HasVersionChain(const RowPosition& rp) const {
  if (VersionShardIdle(rp)) {
    return false;
  }
  const VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  std::scoped_lock lock(shard.mutex);
  return shard.versions.contains(rp);
}

bool TransactionManager::HasPageVersionChains(page_id_t pid) const {
  if (fail_stop_.load(kAcq)) {
    return true;
  }
  const size_t idx = PageChainShardIndex(pid);
  if (page_chain_counts_[idx].value.load(kAcq) == 0) {
    return false;
  }
  const PageChainShard& shard = page_chain_shards_[idx];
  std::scoped_lock lock(shard.mutex);
  return shard.counts.contains(pid);
}

void TransactionManager::VisitLiveVersionImages(
    const std::function<void(std::string_view)>& visitor) const {
  if (!visitor) {
    return;
  }
  std::vector<std::string> imgs;
  std::vector<SpilledPayloadRef> refs;
  auto collect = [&](const VersionPayload& p) {
    if (!p.has_value) {
      return;
    }
    if (!p.spilled) {
      if (!p.inline_data.empty()) {
        imgs.push_back(p.inline_data);
      }
    } else if (p.spill.segment != nullptr && p.spill.length > 0) {
      refs.push_back(p.spill);
    }
  };
  for (const VersionShard& shard : version_shards_) {
    imgs.clear();
    refs.clear();
    {
      std::scoped_lock lock(shard.mutex);
      for (const auto& [rp, chain] : shard.versions) {
        for (const auto& v : chain.committed) {
          collect(v.payload);
        }
        if (chain.pending && chain.pending->staged) {
          collect(chain.pending->payload);
        }
      }
    }
    for (const std::string& img : imgs) {
      visitor(img);
    }
    for (const SpilledPayloadRef& ref : refs) {
      if (auto loaded = ReadSpilledVersionPayload(ref); loaded.HasValue()) {
        const auto& img = loaded.Value();
        if (img.has_value() && !img->empty()) {
          visitor(*img);
        }
      } else {
        LOG(WARN) << "VisitLiveVersionImages failed: "
                  << loaded.GetStatus().GetMessage();
      }
    }
  }
}

void TransactionManager::InvalidateAllActiveVersionReadCaches() const {
  std::scoped_lock lk(transaction_table_lock);
  for (const auto& [id, active] : active_transactions_) {
    if (active != nullptr) {
      active->InvalidateVersionReadCache();
    }
  }
}

void TransactionManager::PurgePageVersions(page_id_t pid, txn_id_t keep_owner) {
  ForEachVersionShard([&](VersionShard& shard, SegVec& drops) {
    bool erased = false;
    for (auto it = shard.versions.begin(); it != shard.versions.end();) {
      if (it->first.page_id != pid) {
        ++it;
        continue;
      }
      VersionChain& chain = it->second;
      if (keep_owner != 0 && chain.pending &&
          chain.pending->owner == keep_owner) {
        for (auto& v : chain.committed) {
          ReleaseAndCollectPayload(&v.payload, &drops);
        }
        chain.committed.clear();
        ++it;
      } else {
        it = EraseChainLocked(shard, it, &drops);
        erased = true;
      }
    }
    return erased;
  });
  InvalidateAllActiveVersionReadCaches();
}

void TransactionManager::InvalidatePageVersions(page_id_t pid,
                                                Transaction* reclaimer) {
  PurgePageVersions(pid, 0);
  if (reclaimer != nullptr) {
    reclaimer->write_set_.erase_if(
        [pid](const RowPosition& rp) { return rp.page_id == pid; });
  }
}

void TransactionManager::CommitRecycledPageAllocation(Transaction& txn,
                                                      page_id_t pid) {
  PurgePageVersions(pid, txn.ID());
}

bool TransactionManager::IsActive(txn_id_t id) const {
  std::scoped_lock lk(transaction_table_lock);
  return active_transactions_.contains(id);
}

bool TransactionManager::HasOtherCatalogDirtyTransactions(txn_id_t self) const {
  std::scoped_lock lk(transaction_table_lock);
  return std::ranges::any_of(active_transactions_, [self](const auto& e) {
    return e.first != self && e.second != nullptr && e.second->IsCatalogDirty();
  });
}

bool TransactionManager::IsRunningUncommitted(txn_id_t id) const {
  if (id == 0) {
    return false;
  }
  std::scoped_lock lk(transaction_table_lock);
  const auto it = active_transactions_.find(id);
  return it != active_transactions_.end() && it->second != nullptr &&
         it->second->status_.load(kAcq) != TransactionStatus::kCommitted;
}

int64_t TransactionManager::AbortStartedNs(txn_id_t id) const {
  if (id == 0) {
    return 0;
  }
  std::scoped_lock lk(transaction_table_lock);
  const auto it = active_transactions_.find(id);
  return (it != active_transactions_.end() && it->second != nullptr)
             ? it->second->AbortStartedNs()
             : 0;
}

Status TransactionManager::RegisterVersionWrite(
    Transaction& txn, const RowPosition& rp,
    std::optional<std::string_view> before,
    std::optional<std::string_view> after) {
  std::optional<std::string> before_copy, after_copy;
  try {
    if (before) {
      before_copy.emplace(*before);
    }
    if (after) {
      after_copy.emplace(*after);
    }
  } catch (...) {
    return StatusFromCurrentException(
        "failed to allocate MVCC version payload");
  }
  bool should_spill = false;
  SegPtr displaced;
  {
    VersionShard& shard = version_shards_[VersionShardIndex(rp)];
    std::scoped_lock lock(shard.mutex);
    VersionChain* chain = nullptr;
    try {
      chain = &GetOrCreateVersionChain(shard, rp);
      if (chain->committed.empty()) {
        InstallBaseVersionLocked(chain, std::move(before_copy));
      }
    } catch (...) {
      return StatusFromCurrentException(
          "failed to allocate MVCC version chain");
    }
    if (!chain->pending || chain->pending->owner != txn.ID()) {
      const char* msg = !chain->pending
                            ? "RegisterVersionWrite without reserved intent"
                            : "RegisterVersionWrite intent owner mismatch";
      LOG(ERROR) << msg;
      fail_stop_.store(true, kRel);
      return SafeStatusError(StatusCode::kCorrupt, msg);
    }
    AssignInlinePayload(&chain->pending->payload, std::move(after_copy),
                        &displaced);
    chain->pending->staged = true;
    should_spill = ShouldSpillVersions();
  }
  if (should_spill) {
    MaybeSpillColdVersionPayloads();
  }
  return Status::kSuccess;
}

void TransactionManager::MarkPendingIndexMutation(page_id_t index_root) {
  index_mutation_shards_[IndexMutationShardIndex(index_root)].pending.fetch_add(
      1, kRel);
  pending_index_mutation_count_.fetch_add(1, kRel);
}

std::vector<TransactionManager::PendingIndexKeys>::iterator
TransactionManager::FindPendingIndexKeys(IndexKeyHistory& history,
                                         txn_id_t owner, page_id_t root) {
  return std::ranges::find_if(history.pending, [&](const PendingIndexKeys& p) {
    return p.owner == owner && p.root == root;
  });
}

void TransactionManager::TrackIndexKeyMutation(txn_id_t owner,
                                               page_id_t index_root,
                                               std::string_view key) {
  if (!index_key_tracking_complete_.load(kAcq)) {
    return;
  }
  auto& history = index_key_history_[IndexMutationShardIndex(index_root)];
  if (!history.precise) {
    return;
  }
  try {
    constexpr size_t kMaxOwners = 128, kMaxKeys = 512, kMaxBytes = 64ULL << 10;
    auto it = FindPendingIndexKeys(history, owner, index_root);
    if (it != history.pending.end() &&
        std::ranges::find(it->keys, key) != it->keys.end()) {
      return;
    }
    if (key.empty() || key.size() > kMaxBytes - history.pending_bytes ||
        history.pending_keys >= kMaxKeys ||
        (it == history.pending.end() && history.pending.size() >= kMaxOwners)) {
      history.Disable(ForgetThroughTsForDisable());
      return;
    }
    if (it == history.pending.end()) {
      history.pending.push_back({owner, index_root, {}});
      it = std::prev(history.pending.end());
    }
    it->keys.emplace_back(key);
    history.pending_bytes += key.size();
    ++history.pending_keys;
  } catch (const std::bad_alloc&) {
    history.Disable(ForgetThroughTsForDisable());
  }
}

void TransactionManager::FinishIndexKeyChanges(
    txn_id_t owner, page_id_t index_root, std::optional<uint64_t> commit_ts) {
  auto& history = index_key_history_[IndexMutationShardIndex(index_root)];
  if (!history.precise) {
    return;
  }
  try {
    auto it = FindPendingIndexKeys(history, owner, index_root);
    if (it == history.pending.end()) {
      history.Disable(ForgetThroughTsForDisable());
      return;
    }
    constexpr size_t kMaxKeys = 512, kMaxBytes = 64ULL << 10;
    for (std::string& key : it->keys) {
      history.pending_bytes -= key.size();
      --history.pending_keys;
      if (commit_ts) {
        history.history_bytes += key.size();
        history.committed.push_back({index_root, *commit_ts, std::move(key)});
        while (history.committed.size() > kMaxKeys ||
               history.history_bytes > kMaxBytes) {
          const auto& old = history.committed.front();
          history.forgotten_through_ts =
              std::max(history.forgotten_through_ts, old.commit_ts);
          history.history_bytes -= old.key.size();
          history.committed.pop_front();
        }
      }
    }
    history.pending.erase(it);
  } catch (const std::bad_alloc&) {
    history.Disable(ForgetThroughTsForDisable());
  }
}

std::optional<std::vector<std::string>>
TransactionManager::IndexKeyChangesSinceSnapshot(
    const Transaction& txn, page_id_t index_root,
    const IndexReadGuard& guard) const {
  const size_t shard = IndexMutationShardIndex(index_root);
  const auto& history = index_key_history_[shard];
  if (!guard.HoldsLock() ||
      guard.tracked_mutex_ != &index_gates_[shard].value ||
      !index_key_tracking_complete_.load(kAcq) || !history.precise ||
      txn.SnapshotTimestamp() < history.forgotten_through_ts ||
      index_mutation_shards_[shard].pending.load(kAcq) !=
          history.pending.size()) {
    return std::nullopt;
  }
  try {
    std::vector<std::string> keys;
    keys.reserve(history.pending.size());
    for (const auto& p : history.pending) {
      if (p.root == index_root) {
        keys.insert(keys.end(), p.keys.begin(), p.keys.end());
      }
    }
    for (const auto& c : history.committed) {
      if (c.root == index_root && txn.SnapshotTimestamp() < c.commit_ts) {
        keys.push_back(c.key);
      }
    }
    return keys;
  } catch (const std::bad_alloc&) {
    return std::nullopt;
  }
}

void TransactionManager::ResolveIndexMutations(
    Transaction& txn, std::optional<uint64_t> commit_ts) {
  for (const page_id_t root : txn.mutated_index_roots_) {
    const size_t shard = IndexMutationShardIndex(root);
    std::unique_lock<std::shared_mutex> lock(index_gates_[shard].value);
    FinishIndexKeyChanges(txn.ID(), root, commit_ts);
    if (commit_ts) {
      detail::AtomicFetchMax(index_mutation_shards_[shard].max_ts, *commit_ts,
                             kRel);
    }
    if (AtomicSatSub(index_mutation_shards_[shard].pending, uint64_t{1},
                     kAcqRel) != 0) {
      pending_index_mutation_count_.fetch_sub(1, kAcqRel);
    }
  }
  txn.mutated_index_roots_.clear();
}

bool TransactionManager::IndexKeysMayBeStale(const Transaction& txn) const {
  return pending_index_mutation_count_.load(kAcq) != 0 ||
         txn.SnapshotTimestamp() < max_committed_begin_ts_.load(kAcq);
}

bool TransactionManager::IndexKeysMayBeStale(const Transaction& txn,
                                             page_id_t index_root) const {
  const auto& s = index_mutation_shards_[IndexMutationShardIndex(index_root)];
  return s.pending.load(kAcq) != 0 ||
         txn.SnapshotTimestamp() < s.max_ts.load(kAcq);
}

TransactionManager::IndexReadGuard::IndexReadGuard(std::shared_mutex& mutex)
    : tracked_mutex_(&mutex) {
  if (uint32_t* count = FindTlsGateCount(&mutex);
      count != nullptr && *count > 0) {
    ++(*count);
    borrowed_ = true;
    return;
  }
  const bool holds_higher =
      std::ranges::any_of(tls_held_index_read_gates, [&](const auto& e) {
        return e.second > 0 && std::less<>()(&mutex, e.first);
      });
  if (holds_higher) {
    lock_ = std::shared_lock<std::shared_mutex>(mutex, std::try_to_lock);
    if (!lock_.owns_lock()) {
      tracked_mutex_ = nullptr;
      return;
    }
  } else {
    lock_ = std::shared_lock<std::shared_mutex>(mutex);
  }
  if (uint32_t* count = FindTlsGateCount(&mutex)) {
    *count = 1;
  } else {
    tls_held_index_read_gates.emplace_back(&mutex, 1U);
  }
}

TransactionManager::IndexReadGuard&
TransactionManager::IndexReadGuard::operator=(IndexReadGuard&& other) noexcept {
  if (this != &other) {
    auto* const old_mutex = tracked_mutex_;
    const bool keep_own = other.borrowed_ && lock_.owns_lock() &&
                          other.tracked_mutex_ != nullptr &&
                          other.tracked_mutex_ == old_mutex;
    DecrementTlsGateCount(old_mutex);
    if (keep_own) {
      borrowed_ = other.borrowed_ = false;
      tracked_mutex_ = old_mutex;
      other.tracked_mutex_ = nullptr;
    } else {
      if (lock_.owns_lock()) {
        lock_.unlock();
      }
      lock_ = std::move(other.lock_);
      tracked_mutex_ = std::exchange(other.tracked_mutex_, nullptr);
      borrowed_ = std::exchange(other.borrowed_, false);
    }
  }
  return *this;
}

TransactionManager::IndexReadGuard::~IndexReadGuard() {
  DecrementTlsGateCount(tracked_mutex_);
}

std::unique_lock<std::shared_mutex> TransactionManager::AcquireIndexWriteGuard(
    page_id_t index_root) const {
  auto& gate = index_gates_[IndexMutationShardIndex(index_root)].value;
  const auto t0 = Clock::now();
  std::unique_lock<std::shared_mutex> lock(gate);
  if (const uint64_t ns = ElapsedNsSince(t0); ns > 1'000'000) {
    index_gate_contended_acquires_.fetch_add(1, kRlx);
    index_gate_wait_ns_.fetch_add(ns, kRlx);
    if (ns > 1'000'000'000) {
      index_gate_long_waits_.fetch_add(1, kRlx);
    }
  }
  return lock;
}

std::vector<std::unique_lock<std::shared_mutex>>
TransactionManager::AcquireIndexWriteGuards(
    const std::vector<page_id_t>& index_roots) const {
  std::vector<size_t> shards;
  shards.reserve(index_roots.size());
  for (const page_id_t root : index_roots) {
    shards.push_back(IndexMutationShardIndex(root));
  }
  SortUnique(shards);
  std::vector<std::unique_lock<std::shared_mutex>> locks;
  locks.reserve(shards.size());
  for (const size_t shard : shards) {
    locks.emplace_back(index_gates_[shard].value);
  }
  return locks;
}

uint64_t TransactionManager::AllocatePendingCommit() {
  std::scoped_lock lk(pending_commits_mutex_);
  const uint64_t ts = commit_timestamp_.fetch_add(1) + 1;
  unpublished_commits_.insert(ts);
  return ts;
}

void TransactionManager::SetCatalogCommitCallback(CatalogCommitCallback cb) {
  auto holder =
      cb ? std::make_shared<const CatalogCommitCallback>(std::move(cb))
         : nullptr;
  {
    std::scoped_lock lk(catalog_commit_cb_mu_);
    catalog_commit_cb_.swap(holder);
  }
}

void TransactionManager::NotifyCatalogCommitted(uint64_t commit_ts) noexcept {
  std::shared_ptr<const CatalogCommitCallback> cb;
  {
    std::scoped_lock lk(catalog_commit_cb_mu_);
    cb = catalog_commit_cb_;
  }
  if (cb && *cb) {
    try {
      (*cb)(commit_ts);
    } catch (...) {
      LOG(WARN) << "catalog commit callback threw (ts=" << commit_ts
                << "): " << StatusFromCurrentException("unknown");
    }
  }
}

void TransactionManager::PublishCommit(uint64_t ts) {
  uint64_t next_stable = ts;
  {
    std::scoped_lock lk(pending_commits_mutex_);
    unpublished_commits_.erase(ts);
    next_stable = unpublished_commits_.empty()
                      ? commit_timestamp_.load(kRlx)
                      : *unpublished_commits_.begin() - 1;
  }
  detail::AtomicFetchMax(stable_timestamp_, next_stable, kRel);
}

void TransactionManager::RollbackCommitVersions(uint64_t commit_ts,
                                                lsn_t commit_lsn) {
  ForEachVersionShard([&](VersionShard& shard, SegVec& drops) {
    for (auto mit = shard.versions.begin(); mit != shard.versions.end();) {
      auto& chain = mit->second;
      bool changed = false;
      for (auto it = chain.committed.begin(); it != chain.committed.end();) {
        if (it->begin_ts == commit_ts && it->commit_lsn == commit_lsn) {
          ReleaseAndCollectPayload(&it->payload, &drops);
          it = chain.committed.erase(it);
          changed = true;
        } else {
          ++it;
        }
      }
      if (changed) {
        if (auto pred = std::ranges::find(chain.committed, commit_ts,
                                          &CommittedVersion::end_ts);
            pred != chain.committed.end()) {
          pred->end_ts = kMaxU64;
        }
        if (chain.committed.empty() && !chain.pending) {
          mit = EraseChainLocked(shard, mit, &drops);
          continue;
        }
      }
      ++mit;
    }
  });
}

Status TransactionManager::CommitVersions(Transaction& txn, lsn_t commit_lsn) {
  const uint64_t commit_ts = AllocatePendingCommit();
  const size_t total = txn.write_set_.size();
  size_t next = 0;
  ShardNotifyBatcher<kVersionShardCount, decltype(version_shards_)> batcher(
      version_shards_);
  Status iter_st = Status::kSuccess;
  try {
    iter_st = txn.write_set_.ForEach([&](const RowPosition& rp) -> Status {
      bool retried = false;
      while (true) {
        try {
          const size_t idx = VersionShardIndex(rp);
          const bool measure = metrics_enabled_.load(kRlx);
          const auto t0 = measure ? Clock::now() : Clock::time_point{};
          WithVersionShard(version_shards_[idx], [&](VersionShard& shard,
                                                     SegVec& drops) {
            if (measure) {
              commit_shard_mutex_wait_ns_.fetch_add(ElapsedNsSince(t0), kRlx);
            }
            const auto it = shard.versions.find(rp);
            if (it == shard.versions.end() || !it->second.pending ||
                it->second.pending->owner != txn.ID()) {
              return;
            }
            VersionChain& chain = it->second;
            if (!chain.pending->staged) {
              ReleaseAndCollectPayload(&chain.pending->payload, &drops);
            } else {
              ReserveGeometric(chain.committed, 1);
              if (!chain.committed.empty()) {
                chain.committed.back().end_ts = commit_ts;
              }
              chain.committed.push_back({commit_ts, kMaxU64,
                                         std::move(chain.pending->payload),
                                         commit_lsn});
            }
            chain.pending.reset();
            batcher.MarkOnly(idx);
          });
          ++next;
          batcher.MaybeFlushBatch();
          return Status::kSuccess;
        } catch (const std::bad_alloc&) {
          if (retried) {
            return Status::kMemoryLimitExceeded;
          }
          retried = true;
          LOG(ERROR) << "commit publication hit bad_alloc at " << next << "/"
                     << total << ", retrying";
        }
      }
    });
  } catch (...) {
    iter_st =
        StatusFromCurrentException("CommitVersions write-set iteration failed");
  }
  batcher.Flush();
  if (!iter_st.ok()) {
    RollbackCommitVersions(commit_ts, commit_lsn);
    PublishCommit(commit_ts);
    return iter_st;
  }
  detail::AtomicFetchMax(max_committed_begin_ts_, commit_ts, kRel);
  ResolveIndexMutations(txn, commit_ts);
  if (txn.IsCatalogDirty()) {
    NotifyCatalogCommitted(commit_ts);
  }
  PublishCommit(commit_ts);
  txn.write_set_.clear();
  if (ShouldSpillVersions()) {
    MaybeSpillColdVersionPayloads();
  }
  return Status::kSuccess;
}

void TransactionManager::AbortVersions(Transaction& txn) {
  auto drop_owned = [&](VersionChain& chain, SegVec& drops) {
    if (chain.pending && chain.pending->owner == txn.ID()) {
      ReleaseAndCollectPayload(&chain.pending->payload, &drops);
      chain.pending.reset();
      return true;
    }
    return false;
  };
  ShardNotifyBatcher<kVersionShardCount, decltype(version_shards_)> batcher(
      version_shards_);
  const Status st = txn.write_set_.ForEach([&](const RowPosition& rp) {
    const size_t idx = VersionShardIndex(rp);
    WithVersionShard(
        version_shards_[idx], [&](VersionShard& shard, SegVec& drops) {
          if (const auto it = shard.versions.find(rp);
              it != shard.versions.end() && drop_owned(it->second, drops)) {
            batcher.MarkOnly(idx);
          }
        });
    batcher.MaybeFlushBatch();
    return Status::kSuccess;
  });
  batcher.Flush();
  if (!st.ok()) {
    LOG(ERROR) << "AbortVersions spill read failed (txn " << txn.ID()
               << "): " << st << "; sweeping shards";
    ForEachVersionShard([&](VersionShard& shard, SegVec& drops) {
      bool released = false;
      for (auto& [rp, chain] : shard.versions) {
        released = drop_owned(chain, drops) || released;
      }
      return released;
    });
  }
  ResolveIndexMutations(txn, std::nullopt);
  txn.write_set_.clear();
}

std::shared_ptr<SpillStore>
TransactionManager::GetOrCreateWriteSetSpillStore() {
  std::scoped_lock lk(write_set_spill_mu_);
  if (write_set_spill_store_ == nullptr) {
    write_set_spill_store_ = std::make_shared<SpillStore>();
  }
  return write_set_spill_store_;
}

TransactionManager::SpilledVersionSegment::SpilledVersionSegment(
    std::shared_ptr<SpillStore> s, uint64_t id)
    : store(std::move(s)), segment_id(id) {
  static_assert(std::is_same_v<SpillSegmentId, uint64_t>);
}

TransactionManager::SpilledVersionSegment::~SpilledVersionSegment() {
  if (store != nullptr && segment_id != kInvalidSpillSegmentId) {
    store->DropSegment(segment_id);
  }
}

void TransactionManager::AddVersionPayloadBytes(size_t bytes) noexcept {
  if (bytes == 0) {
    return;
  }
  version_payload_resident_bytes_.fetch_add(bytes, kRlx);
  if (ProcessMemoryBudget::Global().TryReserve(MemoryPoolKind::kTx, bytes,
                                               false)) {
    version_payload_kTx_charged_.fetch_add(bytes, kRlx);
  }
}

void TransactionManager::ReleaseVersionPayloadBytes(size_t bytes) noexcept {
  if (bytes == 0) {
    return;
  }
  std::ignore = AtomicSatSub(version_payload_resident_bytes_,
                             static_cast<uint64_t>(bytes));
  if (const size_t rel = AtomicSatSub(version_payload_kTx_charged_, bytes);
      rel > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kTx, rel);
  }
}

void TransactionManager::ReleaseAndCollectPayload(VersionPayload* payload,
                                                  SegVec* drops) noexcept {
  ReleaseVersionPayloadBytes(payload->InlineBytes());
  if (payload->spill.segment == nullptr || drops == nullptr) {
    return;
  }
  try {
    drops->push_back(std::move(payload->spill.segment));
  } catch (const std::bad_alloc&) {
    (void)std::fprintf(stderr,
                       "tinylamb: OOM deferring SpilledVersionSegment drop\n");
    payload->spill.segment.reset();
  }
}

void TransactionManager::ReleaseChainLocked(VersionChain* chain,
                                            SegVec* drops) noexcept {
  if (chain->pending) {
    ReleaseAndCollectPayload(&chain->pending->payload, drops);
  }
  for (CommittedVersion& v : chain->committed) {
    ReleaseAndCollectPayload(&v.payload, drops);
  }
}

void TransactionManager::AssignInlinePayload(VersionPayload* dst,
                                             std::optional<std::string> value,
                                             SegPtr* displaced_seg) noexcept {
  ReleaseVersionPayloadBytes(dst->InlineBytes());
  dst->spilled = false;
  if (displaced_seg != nullptr) {
    *displaced_seg = std::move(dst->spill.segment);
  }
  dst->spill = {};
  dst->seq = next_version_payload_seq_.fetch_add(1, kRlx);
  if (!value) {
    dst->has_value = false;
    std::string().swap(dst->inline_data);
    return;
  }
  dst->has_value = true;
  dst->inline_data = std::move(*value);
  AddVersionPayloadBytes(dst->inline_data.size());
}

bool TransactionManager::InstallBaseVersionLocked(
    VersionChain* chain, std::optional<std::string> before) {
  if (!chain->committed.empty()) {
    return false;
  }
  CommittedVersion base;
  base.begin_ts = 0;
  base.end_ts = kMaxU64;
  AssignInlinePayload(&base.payload, std::move(before));
  UnwindGuard undo([&] { AssignInlinePayload(&base.payload, std::nullopt); });
  chain->committed.push_back(std::move(base));
  undo.Disarm();
  return true;
}

StatusOr<std::optional<std::string>>
TransactionManager::ReadSpilledVersionPayload(const SpilledPayloadRef& ref) {
  if (ref.segment == nullptr || ref.segment->store == nullptr) {
    return StatusError(StatusCode::kCorrupt,
                       "missing spill store for spilled MVCC version");
  }
  if (ref.length > (64U << 20)) {
    return StatusError(StatusCode::kCorrupt,
                       "spilled MVCC version length out of range");
  }
  std::string out(ref.length, '\0');
  RETURN_IF_FAIL(ref.segment->store->Read(ref.segment->segment_id, ref.offset,
                                          out.data(), ref.length));
  if (Crc32cOf(out.data(), out.size()) != ref.crc32) {
    return StatusError(StatusCode::kCorrupt,
                       "CRC mismatch reading spilled MVCC version");
  }
  return std::optional<std::string>(std::move(out));
}

void TransactionManager::ResetActiveVersionSegmentIfIdle() noexcept {
  std::shared_ptr<SpilledVersionSegment> dropped;
  {
    std::scoped_lock lk(version_spill_mu_);
    dropped = std::move(active_version_segment_);
    active_version_segment_bytes_ = 0;
  }
  dropped.reset();
}

void TransactionManager::MaybeSpillColdVersionPayloads() noexcept {
  if (!ShouldSpillVersions() ||
      version_spill_running_.exchange(true, kAcqRel)) {
    return;
  }
  const UnwindGuard reset([&] { version_spill_running_.store(false, kRel); });
  try {
    SpillColdVersionPayloadsLockedSweep();
  } catch (...) {
    LOG(WARN) << "MaybeSpillColdVersionPayloads skipped: "
              << StatusFromCurrentException("unknown");
  }
}

void TransactionManager::SpillColdVersionPayloadsLockedSweep() {
  const size_t target = (EffectiveVersionSpillThresholdBytes() * 3) / 4;
  constexpr size_t kMaxItems = 64, kMaxBytes = 256ULL << 10;
  struct Cand {
    RowPosition rp;
    bool is_pending{false};
    uint64_t begin_ts{0};
    txn_id_t owner{0};
    uint64_t seq{0};
    std::string data;
  };
  struct Written {
    Cand meta;
    SpilledPayloadRef ref;
  };
  std::vector<Cand> batch;
  batch.reserve(kMaxItems);
  for (int pass = 0; pass < 2; ++pass) {
    if (version_payload_resident_bytes_.load(kRlx) <= target) {
      break;
    }
    const size_t start =
        version_spill_shard_cursor_.fetch_add(17, kRlx) % kVersionShardCount;
    for (size_t i = 0; i < kVersionShardCount; ++i) {
      if (version_payload_resident_bytes_.load(kRlx) <= target) {
        return;
      }
      VersionShard& shard = version_shards_[(start + i) % kVersionShardCount];
      batch.clear();
      size_t bytes = 0;
      auto push = [&](bool pend, uint64_t bts, txn_id_t owner,
                      const VersionPayload& p, const RowPosition& rp) {
        if (batch.size() >= kMaxItems || bytes >= kMaxBytes) {
          return false;
        }
        if (p.has_value && !p.spilled && !p.inline_data.empty()) {
          bytes += p.inline_data.size();
          batch.push_back({rp, pend, bts, owner, p.seq, p.inline_data});
        }
        return batch.size() < kMaxItems && bytes < kMaxBytes;
      };
      {
        std::scoped_lock lock(shard.mutex);
        for (const auto& [rp, chain] : shard.versions) {
          if (pass == 0) {
            for (size_t k = 0; k + 1 < chain.committed.size(); ++k) {
              if (!push(false, chain.committed[k].begin_ts, 0,
                        chain.committed[k].payload, rp)) {
                break;
              }
            }
          } else {
            if (!chain.committed.empty()) {
              push(false, chain.committed.back().begin_ts, 0,
                   chain.committed.back().payload, rp);
            }
            if (chain.pending && chain.pending->staged) {
              push(true, 0, chain.pending->owner, chain.pending->payload, rp);
            }
          }
          if (batch.size() >= kMaxItems || bytes >= kMaxBytes) {
            break;
          }
        }
      }
      if (batch.empty()) {
        continue;
      }
      std::vector<Written> written;
      written.reserve(batch.size());
      Status io_st = Status::kSuccess;
      {
        std::scoped_lock slk(version_spill_mu_);
        if (version_spill_store_ == nullptr) {
          version_spill_store_ = std::make_shared<SpillStore>();
        }
        for (Cand& c : batch) {
          if (active_version_segment_ == nullptr ||
              (active_version_segment_bytes_ > 0 &&
               active_version_segment_bytes_ + c.data.size() >
                   kVersionSpillSegmentBytes)) {
            auto seg_or = version_spill_store_->AllocateSegment();
            if (!seg_or.GetStatus().ok()) {
              io_st = seg_or.GetStatus();
              break;
            }
            UnwindGuard drop(
                [&] { version_spill_store_->DropSegment(seg_or.Value()); });
            active_version_segment_ = std::make_shared<SpilledVersionSegment>(
                version_spill_store_, seg_or.Value());
            drop.Disarm();
            active_version_segment_bytes_ = 0;
          }
          const uint64_t off = active_version_segment_bytes_;
          io_st = active_version_segment_->store->Append(
              active_version_segment_->segment_id, c.data.data(),
              c.data.size());
          if (!io_st.ok()) {
            break;
          }
          const auto len = static_cast<uint32_t>(c.data.size());
          const uint32_t crc = Crc32cOf(c.data.data(), c.data.size());
          active_version_segment_bytes_ += len;
          std::string().swap(c.data);
          written.push_back(
              {std::move(c),
               SpilledPayloadRef{.segment = active_version_segment_,
                                 .offset = off,
                                 .length = len,
                                 .crc32 = crc}});
        }
      }
      if (!written.empty()) {
        uint64_t cnt = 0, sbytes = 0;
        {
          std::scoped_lock lock(shard.mutex);
          for (const Written& w : written) {
            auto it = shard.versions.find(w.meta.rp);
            if (it == shard.versions.end()) {
              continue;
            }
            VersionChain& chain = it->second;
            VersionPayload* p = nullptr;
            if (w.meta.is_pending) {
              if (chain.pending && chain.pending->staged &&
                  chain.pending->owner == w.meta.owner) {
                p = &chain.pending->payload;
              }
            } else if (auto vit =
                           std::ranges::find(chain.committed, w.meta.begin_ts,
                                             &CommittedVersion::begin_ts);
                       vit != chain.committed.end()) {
              p = &vit->payload;
            }
            if (p == nullptr || !p->has_value || p->spilled ||
                p->seq != w.meta.seq) {
              continue;
            }
            ReleaseVersionPayloadBytes(p->inline_data.size());
            std::string().swap(p->inline_data);
            p->spilled = true;
            p->spill = w.ref;
            ++cnt;
            sbytes += w.ref.length;
          }
        }
        if (cnt > 0) {
          version_spills_.fetch_add(cnt, kRlx);
          version_spill_bytes_.fetch_add(sbytes, kRlx);
        }
      }
      if (!io_st.ok()) {
        if (RateLimitWindowElapsed(last_version_spill_warn_ms_, 60'000)) {
          LOG(WARN) << "MVCC version payload spill failed: " << io_st;
        }
        return;
      }
    }
  }
}

bool TransactionManager::HoldsWriteIntent(const Transaction& txn,
                                          const RowPosition& rp) const {
  const txn_id_t owner = PendingOwner(rp);
  return owner != 0 && owner == txn.ID();
}

bool TransactionManager::ReadWalRecordAt(lsn_t lsn, LogRecord* dst,
                                         size_t* bytes_read_out) const {
  auto set_bytes = [&](size_t n) {
    if (bytes_read_out != nullptr) {
      *bytes_read_out = n;
    }
    return true;
  };
  try {
    if (logger_ != nullptr) {
      std::array<char, 8> hdr{};
      if (logger_->TryCopyBuffered(lsn, hdr.data(), hdr.size())) {
        uint16_t magic = 0, version = 0;
        uint32_t total_len = 0;
        std::memcpy(&magic, hdr.data(), 2);
        std::memcpy(&version, hdr.data() + 2, 2);
        std::memcpy(&total_len, hdr.data() + 4, 4);
        if (magic == LogRecord::kLogRecordMagic &&
            version == LogRecord::kCurrentVersion && total_len >= 30 &&
            total_len <= Logger::kMaxRecordSize) {
          std::string buf(total_len, '\0');
          if (logger_->TryCopyBuffered(lsn, buf.data(), total_len) &&
              dst->Deserialize(buf.data(), total_len) == total_len) {
            return set_bytes(total_len);
          }
        }
      }
    }
    if (recovery_ != nullptr && recovery_->ReadLog(lsn, dst)) {
      return set_bytes(dst->Size());
    }
  } catch (const std::exception&) {
    return false;
  }
  return false;
}

template <typename Visitor>
bool TransactionManager::ReplayWalLsnsImpl(std::span<const lsn_t> lsns,
                                           lsn_t end_lsn, uint64_t txn_id,
                                           const char* ctx,
                                           Visitor&& on_record) const {
  if (lsns.empty()) {
    return true;
  }
  if (recovery_ != nullptr) {
    lsn_t failed = lsns.front();
    const auto step = recovery_->ReadWalRecordsAtLsns(
        lsns, end_lsn,
        [&](lsn_t rec_lsn, LogRecord& rec, size_t n) {
          RecordWalRereadBytes(n);
          return on_record(rec_lsn, rec, n);
        },
        &failed, logger_);
    if (step != RecoveryManager::WalScanStep::kRecord) {
      LogWalScanError(ctx, step, failed, txn_id);
      return false;
    }
    return true;
  }
  LogRecord rec;
  for (const lsn_t lsn : lsns) {
    size_t n = 0;
    if (!ReadWalRecordAt(lsn, &rec, &n)) {
      return false;
    }
    RecordWalRereadBytes(n);
    if (!on_record(lsn, rec, n)) {
      break;
    }
  }
  return true;
}

template <typename Visitor>
TransactionManager::BackwardWalkResult TransactionManager::WalkWalBackwardImpl(
    lsn_t cur, lsn_t first, uint64_t txn_id, const char* ctx,
    Visitor&& on_record) const {
  BackwardWalkResult res{.failed_lsn = cur};
  auto step = [&](lsn_t rec_lsn, LogRecord& rec,
                  size_t n) -> std::optional<lsn_t> {
    RecordWalRereadBytes(n);
    if (!on_record(rec_lsn, rec)) {
      return std::nullopt;
    }
    if (rec_lsn == first) {
      res.finished = true;
      return std::nullopt;
    }
    if (rec.prev_lsn >= rec_lsn || rec.prev_lsn < first) {
      LOG(ERROR) << ctx << " corrupt prev_lsn " << rec.prev_lsn << " at LSN "
                 << rec_lsn << " (first=" << first << ") txn " << txn_id;
      res.bad_prev = res.finished = true;
      return std::nullopt;
    }
    res.failed_lsn = rec.prev_lsn;
    return rec.prev_lsn;
  };
  if (recovery_ != nullptr) {
    recovery_->WalkWalRecordsBackward(cur, step, logger_);
  } else {
    LogRecord rec;
    while (cur >= first) {
      size_t n = 0;
      if (!ReadWalRecordAt(cur, &rec, &n)) {
        break;
      }
      const auto next = step(cur, rec, n);
      if (!next) {
        break;
      }
      cur = *next;
    }
  }
  return res;
}

Status TransactionManager::ApplyTransactionAbortRecords(Transaction& txn) {
  const UnwindGuard clear_state([&] { ClearTxnStagedWalState(txn); });
  if (page_manager_ == nullptr) {
    return Status::kSuccess;
  }
  if (!txn.IsWalRereadMode()) {
    return txn.staged_records_.empty() ? Status::kSuccess
                                       : page_manager_->ApplyTransactionAbort(
                                             txn.ID(), txn.staged_records_);
  }
  page_manager_->BeginTransactionAbort(txn.ID());
  const UnwindGuard finish_abort(
      [&] { page_manager_->FinishTransactionAbort(txn.ID()); });
  const lsn_t cur = txn.PrevLSN(), first = txn.FirstLSN();
  Status first_err = Status::kSuccess;
  if (txn.HasLogRecord() && cur >= first) {
    std::exception_ptr exc;
    const BackwardWalkResult walk = WalkWalBackwardImpl(
        cur, first, txn.ID(), "WAL re-read abort",
        [&](lsn_t, LogRecord& rec) -> bool {
          if (rec.owner == txn.ID() && rec.type != LogType::kBegin &&
              rec.type != LogType::kCommit && rec.type != LogType::kAbort &&
              rec.type != LogType::kBeginCheckpoint &&
              rec.type != LogType::kEndCheckpoint) {
            try {
              const Status s =
                  page_manager_->ApplyTransactionAbortRecord(txn.ID(), rec);
              if (!s.ok() && first_err.ok()) {
                first_err = s;
              }
            } catch (...) {
              exc = std::current_exception();
              return false;
            }
          }
          return true;
        });
    if (exc != nullptr) {
      std::rethrow_exception(exc);
    }
    if (walk.bad_prev || !walk.finished) {
      if (!walk.finished) {
        LOG(ERROR) << "WAL re-read abort failed at LSN " << walk.failed_lsn
                   << " txn " << txn.ID();
      }
      fail_stop_.store(true, kRel);
      if (first_err.ok()) {
        first_err = StatusError(
            StatusCode::kCorrupt,
            walk.bad_prev ? "WAL re-read abort encountered corrupt prev_lsn"
                          : "WAL re-read abort failed reading record");
      }
    }
  }
  return first_err;
}

bool TransactionManager::WalkWalRecordsForward(
    txn_id_t owner, lsn_t first_lsn, lsn_t end_lsn,
    const std::function<void(lsn_t, LogRecord&)>& on_record,
    const char* caller_name) const {
  try {
    if (first_lsn >= end_lsn) {
      return true;
    }
    if (recovery_ != nullptr) {
      lsn_t failed = first_lsn;
      const auto step = recovery_->WalkWalRecordsForward(
          first_lsn, end_lsn,
          [&](lsn_t rec_lsn, LogRecord& rec, size_t n) {
            RecordWalRereadBytes(n);
            if (rec.owner == owner) {
              on_record(rec_lsn, rec);
            }
          },
          &failed, logger_);
      if (step == RecoveryManager::WalScanStep::kRecord) {
        return true;
      }
      LogWalScanError(caller_name, step, failed, owner, end_lsn);
      return false;
    }
    LogRecord rec;
    for (lsn_t cur = first_lsn; cur < end_lsn;) {
      size_t n = 0;
      if (!ReadWalRecordAt(cur, &rec, &n) || n == 0) {
        return false;
      }
      RecordWalRereadBytes(n);
      if (rec.owner == owner) {
        on_record(cur, rec);
      }
      if (n > std::numeric_limits<lsn_t>::max() - cur) {
        return false;
      }
      cur += static_cast<lsn_t>(n);
    }
    return true;
  } catch (const std::exception&) {
    return false;
  }
}

Status TransactionManager::ApplyTransactionCommitRecords(Transaction& txn,
                                                         lsn_t commit_start,
                                                         lsn_t commit_end) {
  if (page_manager_ == nullptr) {
    ClearTxnStagedWalState(txn);
    return Status::kSuccess;
  }
  if (!txn.IsWalRereadMode()) {
    if (!txn.staged_records_.empty()) {
      RETURN_IF_FAIL(page_manager_->ApplyTransactionCommit(
          txn.ID(), commit_end, txn.staged_records_));
    }
    ClearTxnStagedWalState(txn);
    return Status::kSuccess;
  }
  page_manager_->BeginTransactionCommit(txn.ID());
  PageManager::TransactionCommitState state;
  Status applied = Status::kSuccess, scan_st = Status::kSuccess;
  if (txn.HasLogRecord()) {
    auto* pws = txn.pending_wal_state_.get();
    lsn_t resume = txn.FirstLSN();
    bool fallback = (pws == nullptr || pws->degraded || recovery_ == nullptr);
    bool wal_failed = false;
    auto apply = [&](lsn_t rec_lsn, LogRecord& rec, size_t n) -> bool {
      if (n > 0 && n <= std::numeric_limits<lsn_t>::max() - rec_lsn) {
        resume = std::max(resume, rec_lsn + static_cast<lsn_t>(n));
      }
      if (rec.owner == txn.ID() && Transaction::IsWalPayloadType(rec.type) &&
          applied.ok()) {
        rec.record_lsn = rec_lsn;
        applied = page_manager_->ApplyTransactionCommitRecord(
            txn.ID(), commit_end, rec, &state);
      }
      return applied.ok();
    };
    auto replay = [&](std::span<const lsn_t> lsns) -> bool {
      if (lsns.empty() || !applied.ok() || wal_failed) {
        return applied.ok() && !wal_failed;
      }
      if (!ReplayWalLsnsImpl(lsns, commit_start, txn.ID(),
                             "WAL re-read commit scan", apply)) {
        scan_st =
            StatusError(StatusCode::kIOError, "WAL re-read commit scan failed");
        wal_failed = true;
        return false;
      }
      return applied.ok();
    };
    if (!fallback && pws->own_lsns_writer != nullptr &&
        !ReadSpilledLsns<Transaction::SpilledSegmentHandle>(
            txn.write_set_spill_store_, pws->own_lsns_writer,
            pws->spill_writer_buf_bytes, replay, &wal_failed)) {
      fallback = true;
    }
    if (!fallback && !wal_failed && applied.ok()) {
      replay(pws->own_lsns_inline);
    }
    if (fallback && !wal_failed && applied.ok() && scan_st.ok() &&
        !WalkWalRecordsForward(
            txn.ID(), resume, commit_start,
            [&](lsn_t rec_lsn, LogRecord& rec) { apply(rec_lsn, rec, 0); },
            "WAL re-read commit scan")) {
      scan_st =
          StatusError(StatusCode::kIOError, "WAL re-read commit scan failed");
    }
  }
  page_manager_->FinishTransactionCommit(txn.ID(), state);
  ClearTxnStagedWalState(txn);
  return scan_st.ok() ? applied : scan_st;
}

bool Transaction::CollectMultiHashRunLsns(const SpilledLsmRun& run,
                                          std::span<const uint64_t> hashes,
                                          std::vector<PendingLsmSlot>* read_buf,
                                          std::vector<lsn_t>* out) {
  if (run.segment == nullptr || run.segment->store == nullptr ||
      run.entry_count == 0 || hashes.empty() || run.block_max_hashes.empty() ||
      hashes.back() < run.min_hash || hashes.front() > run.max_hash) {
    return true;
  }
  const auto& bmax = run.block_max_hashes;
  std::vector<std::pair<size_t, size_t>> spans;
  auto bit = bmax.begin();
  for (const uint64_t qh : hashes) {
    if (qh < run.min_hash) {
      continue;
    }
    if (qh > run.max_hash) {
      break;
    }
    bit = std::lower_bound(bit, bmax.end(), qh);
    if (bit == bmax.end()) {
      break;
    }
    const size_t bf = static_cast<size_t>(bit - bmax.begin());
    const size_t bl =
        std::min(static_cast<size_t>(std::upper_bound(bit, bmax.end(), qh) -
                                     bmax.begin()),
                 bmax.size() - 1);
    if (!spans.empty() && bf <= spans.back().second) {
      spans.back().second = std::max(spans.back().second, bl + 1);
    } else {
      spans.emplace_back(bf, bl + 1);
    }
  }
  size_t q = 0;
  for (const auto& [sb, se] : spans) {
    for (size_t b = sb; b < se && q < hashes.size(); b += 16) {
      const size_t s0 = b * kPendingLsmBlockSlots;
      const size_t cnt = std::min(std::min(se, b + 16) * kPendingLsmBlockSlots,
                                  run.entry_count) -
                         s0;
      read_buf->resize(cnt);
      if (!run.segment->store
               ->Read(run.segment->segment_id,
                      static_cast<uint64_t>(s0) * sizeof(PendingLsmSlot),
                      read_buf->data(), cnt * sizeof(PendingLsmSlot))
               .ok()) {
        return false;
      }
      size_t s = 0;
      if (hashes.size() == 1) {
        s = static_cast<size_t>(
            std::lower_bound(read_buf->begin(), read_buf->end(), hashes[0],
                             [](const PendingLsmSlot& sl, uint64_t h) {
                               return sl.hash64 < h;
                             }) -
            read_buf->begin());
      }
      while (s < cnt && q < hashes.size()) {
        const uint64_t sh = (*read_buf)[s].hash64;
        if (sh < hashes[q]) {
          ++s;
        } else if (hashes[q] < sh) {
          ++q;
        } else {
          out->push_back((*read_buf)[s++].rec_lsn);
        }
      }
    }
  }
  return true;
}

TransactionManager::LsmCandidates
TransactionManager::CollectPendingLsmCandidateLsns(
    const Transaction& txn, std::span<const uint64_t> sorted_hashes,
    bool descending) {
  LsmCandidates out;
  bool use_index = false;
  std::vector<Transaction::SpilledLsmRun> runs;
  {
    std::scoped_lock guard(txn.chain_mu_);
    out.cur = txn.PrevLSN();
    out.first = txn.FirstLSN();
    out.end = txn.PrevRecordEndLSN();
    out.has_log = txn.HasLogRecord();
    const auto* pws = txn.pending_wal_state_.get();
    if (out.has_log && (!descending || out.cur >= out.first) &&
        pws != nullptr && !pws->degraded) {
      use_index = true;
      for (const auto& slot : pws->lsm_inline) {
        const bool hit =
            sorted_hashes.size() == 1
                ? slot.hash64 == sorted_hashes[0]
                : std::binary_search(sorted_hashes.begin(), sorted_hashes.end(),
                                     slot.hash64);
        if (hit) {
          out.lsns.push_back(slot.rec_lsn);
        }
      }
      for (const auto& run : pws->lsm_runs) {
        if (sorted_hashes.back() >= run.min_hash &&
            sorted_hashes.front() <= run.max_hash) {
          runs.push_back(run);
        }
      }
    }
  }
  if (!use_index) {
    return out;
  }
  std::vector<Transaction::PendingLsmSlot> read_buf;
  for (const auto& run : runs) {
    if (!Transaction::CollectMultiHashRunLsns(run, sorted_hashes, &read_buf,
                                              &out.lsns)) {
      out.lsns.clear();
      return out;
    }
  }
  if (descending) {
    SortUnique(out.lsns, std::greater<>{});
  } else {
    SortUnique(out.lsns);
  }
  out.indexed = true;
  return out;
}

bool TransactionManager::FindPendingLsmWriteViaWal(const Transaction& txn,
                                                   page_id_t root,
                                                   std::string_view key,
                                                   std::string* value,
                                                   bool* deleted) const {
  const uint64_t h = Transaction::HashPendingLsmKey(root, key);
  const LsmCandidates c = CollectPendingLsmCandidateLsns(txn, {&h, 1}, true);
  if (!c.has_log || c.cur < c.first) {
    return false;
  }
  bool found = false;
  auto match = [&](const LogRecord& rec) {
    if (rec.owner == txn.ID() &&
        Transaction::MatchPendingLsmWrite(rec, root, key, value, deleted)) {
      found = true;
    }
    return found;
  };
  if (c.indexed) {
    return ReplayWalLsnsImpl(
               c.lsns, c.end, txn.ID(), "WAL re-read pending-LSM lookup",
               [&](lsn_t, LogRecord& rec, size_t) { return !match(rec); }) &&
           found;
  }
  std::ignore = WalkWalBackwardImpl(
      c.cur, c.first, txn.ID(), "WAL re-read pending-LSM scan",
      [&](lsn_t, LogRecord& rec) { return !match(rec); });
  return found;
}

Status TransactionManager::ForEachPendingLsmWritesBatchViaWal(
    const Transaction& txn, page_id_t root,
    std::span<const std::string_view> keys,
    const std::function<void(size_t, const LogRecord&)>& fn) const {
  if (keys.empty() || !fn) {
    return Status::kSuccess;
  }
  Transaction::PendingLsmKeyMatcher matcher(keys);
  std::vector<uint64_t> hashes;
  hashes.reserve(keys.size());
  for (const std::string_view k : keys) {
    hashes.push_back(Transaction::HashPendingLsmKey(root, k));
  }
  SortUnique(hashes);
  const LsmCandidates c = CollectPendingLsmCandidateLsns(txn, hashes, false);
  if (!c.has_log) {
    return Status::kSuccess;
  }
  auto dispatch = [&](lsn_t rec_lsn, LogRecord& rec) {
    if (rec.owner == txn.ID()) {
      rec.record_lsn = rec_lsn;
      matcher.DispatchRecord(root, rec, fn);
    }
  };
  const bool ok =
      c.indexed ? ReplayWalLsnsImpl(c.lsns, c.end, txn.ID(),
                                    "WAL re-read pending LSM scan",
                                    [&](lsn_t l, LogRecord& r, size_t) {
                                      dispatch(l, r);
                                      return true;
                                    })
                : WalkWalRecordsForward(txn.ID(), c.first, c.end, dispatch,
                                        "WAL re-read pending LSM scan");
  return ok ? Status::kSuccess
            : StatusError(StatusCode::kIOError,
                          "WAL re-read pending LSM scan failed for txn " +
                              std::to_string(txn.ID()));
}

void TransactionManager::MoveActiveTransaction(Transaction* from,
                                               Transaction* to) {
  std::scoped_lock lk(transaction_table_lock);
  if (auto it = active_transactions_.find(from->txn_id_);
      it != active_transactions_.end() && it->second == from) {
    it->second = to;
    if (from->IsWounded()) {
      to->Wound();
    }
  }
}

int TransactionManager::ReservationBisectMode() {
  static thread_local uint64_t gen = 0;
  static thread_local int mode = 0;
  if (const uint64_t g = platform::EnvGeneration(); gen != g) [[unlikely]] {
    const auto v = platform::ParseUnsignedSizeEnv(
        platform::GetEnv("TINYLAMB_DISABLE_INDEX_RESERVATION"));
    mode = v && *v <= static_cast<size_t>(std::numeric_limits<int>::max())
               ? static_cast<int>(*v)
               : 0;
    gen = g;
  }
  return mode;
}

Status TransactionManager::ReserveIndexUndoBytes(Transaction& txn,
                                                 page_id_t pid, size_t bytes) {
  const int mode = ReservationBisectMode();
  if (mode == 1) {
    return Status::kSuccess;
  }
  bool recorded = false;
  try {
    if (mode != 3) {
      txn.index_undo_reservations_.emplace_back(pid, bytes);
      recorded = true;
    }
    if (mode != 2) {
      auto& shard = index_reservations_[IndexReservationShardIndex(pid)];
      std::scoped_lock lock(shard.mutex);
      auto [pit, pins] = shard.bytes.try_emplace(pid);
      UnwindGuard undo_page([&] {
        if (pins && pit->second.empty()) {
          shard.bytes.erase(pit);
        }
      });
      auto [oit, oins] = pit->second.try_emplace(txn.ID(), 0);
      if (oins) {
        UnwindGuard undo_owner([&] { pit->second.erase(oit); });
        ++shard.owner_pages[txn.ID()];
        undo_owner.Disarm();
        index_reservation_owner_entries_.fetch_add(1, kAcqRel);
      }
      oit->second += bytes;
      undo_page.Disarm();
    }
    return Status::kSuccess;
  } catch (const std::bad_alloc&) {
    if (recorded) {
      txn.index_undo_reservations_.pop_back();
    }
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "cannot record index undo reservation");
  }
}

size_t TransactionManager::SumForeignIndexBytesLocked(
    const IndexReservationShard& shard, page_id_t pid, txn_id_t self) {
  const auto it = shard.bytes.find(pid);
  if (it == shard.bytes.end()) {
    return 0;
  }
  size_t total = 0;
  for (const auto& [owner, bytes] : it->second) {
    if (owner != self) {
      total += static_cast<size_t>(bytes);
    }
  }
  return total;
}

size_t TransactionManager::IndexUndoReservedBytes(page_id_t pid,
                                                  txn_id_t self) const {
  if (const int b = ReservationBisectMode(); b != 0 && b != 5) {
    return 0;
  }
  const auto& shard = index_reservations_[IndexReservationShardIndex(pid)];
  std::scoped_lock lock(shard.mutex);
  return SumForeignIndexBytesLocked(shard, pid, self);
}

Status TransactionManager::WaitForIndexReservationDrain(page_id_t pid,
                                                        txn_id_t self,
                                                        Ms limit) const {
  if (GetDeadlockPolicy() == DeadlockPolicy::kNoWait) {
    limit = Ms(0);
  }
  const auto& shard = index_reservations_[IndexReservationShardIndex(pid)];
  const auto deadline = Clock::now() + limit;
  std::unique_lock lock(shard.mutex);
  auto drained = [&] {
    return SumForeignIndexBytesLocked(shard, pid, self) == 0;
  };
  if (drained()) {
    return Status::kSuccess;
  }
  IntentWaiterSlotGuard slot(this, limit.count() > 0);
  if (limit.count() > 0 && !slot.Acquired()) {
    return DrainTimeoutError();
  }
  return shard.released.wait_until(lock, deadline, drained)
             ? Status::kSuccess
             : DrainTimeoutError();
}

bool TransactionManager::HasForeignIndexReservations(txn_id_t self) const {
  if (index_reservation_owner_entries_.load(kAcq) == 0) {
    return false;
  }
  return std::ranges::any_of(index_reservations_, [self](const auto& shard) {
    std::scoped_lock lock(shard.mutex);
    return shard.owner_pages.size() > 1 ||
           (!shard.owner_pages.empty() && !shard.owner_pages.contains(self));
  });
}

Status TransactionManager::WaitForAllIndexReservationsDrain(
    txn_id_t self, Ms limit, const Transaction* watcher) const {
  if (GetDeadlockPolicy() == DeadlockPolicy::kNoWait) {
    limit = Ms(0);
  }
  if (ReservationBisectMode() == 5) {
    return HasForeignIndexReservations(self)
               ? StatusError(StatusCode::kConflicts,
                             "index-undo reservation drain disabled by bisect "
                             "mode 5")
               : Status::kSuccess;
  }
  if (!HasForeignIndexReservations(self)) {
    return Status::kSuccess;
  }
  IntentWaiterSlotGuard slot(this, limit.count() > 0);
  if (limit.count() > 0 && !slot.Acquired()) {
    return DrainTimeoutError();
  }
  const auto start = Clock::now();
  const auto deadline = start + limit;
  std::unique_lock drain_lock(reservation_drain_mu_);
  bool diagnosed = false, need_check = true;
  uint64_t last_epoch = 0;
  while (true) {
    if (const uint64_t ep = reservation_release_epoch_.load(kAcq);
        need_check || ep != last_epoch) {
      last_epoch = ep;
      need_check = false;
      if (!HasForeignIndexReservations(self)) {
        return Status::kSuccess;
      }
    }
    const auto now = Clock::now();
    if (now >= deadline) {
      return DrainTimeoutError();
    }
    if (!diagnosed && now - start > Ms(200)) {
      diagnosed = true;
      LOG(WARN) << "index-undo drain slow: waiter txn " << self << " sees "
                << DebugDumpAllIndexReservations(self);
    }
    if (watcher != nullptr) {
      watcher->DebugSetPhase("reservation-drain");
    }
    reservation_drain_cv_.wait_until(drain_lock,
                                     std::min(deadline, now + Ms(25)));
    if (watcher != nullptr) {
      watcher->DebugSetPhase(nullptr);
      if (watcher->IsWounded()) {
        return StatusError(StatusCode::kConflicts,
                           "transaction wounded during reservation drain");
      }
    }
  }
}

std::string TransactionManager::DebugDumpIndexReservations(
    page_id_t pid) const {
  const auto& shard = index_reservations_[IndexReservationShardIndex(pid)];
  std::scoped_lock lock(shard.mutex);
  const auto it = shard.bytes.find(pid);
  if (it == shard.bytes.end()) {
    return {};
  }
  std::string out;
  for (const auto& [owner, bytes] : it->second) {
    out += " txn" + std::to_string(owner) + ":" + std::to_string(bytes);
  }
  return out;
}

std::string TransactionManager::DebugDumpAllIndexReservations(
    txn_id_t except) const {
  std::string out;
  size_t count = 0;
  for (const auto& shard : index_reservations_) {
    std::scoped_lock lock(shard.mutex);
    for (const auto& [pid, owners] : shard.bytes) {
      for (const auto& [owner, bytes] : owners) {
        if (owner == except) {
          continue;
        }
        if (out.empty()) {
          out = "foreign reservations:";
        }
        ++count;
        out += " {page " + std::to_string(pid) + " txn " +
               std::to_string(owner) + " " + std::to_string(bytes) + "B" +
               FormatActiveTxnState(owner, false, false) + "}";
      }
    }
  }
  return out.empty() ? "(no foreign reservations)"
                     : out + " entries=" + std::to_string(count);
}

void TransactionManager::ReleaseIndexUndoReservations(Transaction& txn) {
  if (txn.index_undo_reservations_.empty()) {
    return;
  }
  bool released_owner = false;
  for (const auto& [pid, bytes] : txn.index_undo_reservations_) {
    auto& shard = index_reservations_[IndexReservationShardIndex(pid)];
    std::scoped_lock lock(shard.mutex);
    const auto pit = shard.bytes.find(pid);
    if (pit == shard.bytes.end()) {
      continue;
    }
    const auto oit = pit->second.find(txn.ID());
    if (oit == pit->second.end()) {
      continue;
    }
    if (oit->second > bytes) {
      oit->second -= bytes;
    } else {
      pit->second.erase(oit);
      const auto sum = shard.owner_pages.find(txn.ID());
      if (sum == shard.owner_pages.end() || sum->second == 0) {
        LOG(ERROR) << "missing index-undo owner summary on release";
        if (sum != shard.owner_pages.end()) {
          shard.owner_pages.erase(sum);
        }
      } else {
        if (--sum->second == 0) {
          shard.owner_pages.erase(sum);
        }
        index_reservation_owner_entries_.fetch_sub(1, kAcqRel);
        released_owner = true;
      }
      if (pit->second.empty()) {
        shard.bytes.erase(pit);
      }
    }
    shard.released.notify_all();
  }
  if (released_owner) {
    reservation_release_epoch_.fetch_add(1, kRel);
  }
  WakeCv(reservation_drain_mu_, reservation_drain_cv_);
  txn.index_undo_reservations_.clear();
}

void TransactionManager::ForgetTransaction(Transaction& txn) noexcept {
  ReleaseIndexUndoReservations(txn);
  {
    std::scoped_lock lk(transaction_table_lock);
    active_transactions_.erase(txn.txn_id_);
    active_snapshots_.erase(txn.txn_id_);
  }
  if (page_manager_ != nullptr) {
    const auto st = txn.status_.load(kAcq);
    page_manager_->ResolveTableTailReservations(
        txn.txn_id_,
        st == TransactionStatus::kCommitted
            ? TableTailResolution::kPublish
            : (fail_stop_.load(kAcq) ? TableTailResolution::kPoison
                                     : TableTailResolution::kDiscard));
  }
  if (!txn.IsReadOnly() &&
      commits_since_gc_.fetch_add(1, kRlx) + 1 == kGcCommitThreshold) {
    WakeCv(gc_mutex_, gc_cv_);
  }
}

void TransactionManager::GarbageCollectVersions(
    mvcc::GcSweepWakeupFence* out_fence, bool* out_fence_valid,
    bool force_full_scan) {
  if (out_fence_valid != nullptr) {
    *out_fence_valid = false;
  }
  const SnapshotHorizon h = CaptureSnapshotHorizon();
  const uint64_t total_chains = TotalPageChains();
  const size_t width =
      (force_full_scan || total_chains <= kGcFullScanChainLimit)
          ? kVersionShardCount
          : std::max(kVersionShardCount / kGcPassDivisor, size_t{1});
  const bool record_fence =
      (width == kVersionShardCount) && out_fence != nullptr;
  const size_t begin = gc_cursor_.fetch_add(width, kRlx) % kVersionShardCount;
  bool saw_pending = false;
  ForEachVersionShard(
      [&](VersionShard& shard, SegVec& drops) {
        for (auto it = shard.versions.begin(); it != shard.versions.end();) {
          VersionChain& chain = it->second;
          const bool durable =
              chain.committed.empty() ||
              chain.committed.back().commit_lsn == 0 ||
              chain.committed.back().commit_lsn <= h.durable_lsn;
          if (!chain.pending && durable &&
              (chain.committed.empty() ||
               chain.committed.back().begin_ts <= h.gc_horizon)) {
            it = EraseChainLocked(shard, it, &drops);
            continue;
          }
          size_t drop = 0;
          while (chain.committed.size() - drop > 1 &&
                 chain.committed[drop + 1].begin_ts <= h.gc_horizon) {
            ReleaseAndCollectPayload(&chain.committed[drop++].payload, &drops);
          }
          if (drop > 0) {
            chain.committed.erase(
                chain.committed.begin(),
                chain.committed.begin() + static_cast<std::ptrdiff_t>(drop));
          }
          if (!chain.pending && chain.committed.empty()) {
            it = EraseChainLocked(shard, it, &drops);
            continue;
          }
          if (record_fence) {
            if (chain.pending) {
              saw_pending = true;
            } else if (!chain.committed.empty()) {
              const auto& last = chain.committed.back();
              out_fence->ObserveEndpoints(
                  chain.committed.size() >= 2
                      ? std::optional<uint64_t>(chain.committed[1].begin_ts)
                      : std::nullopt,
                  mvcc::GcVersionStamp{.ts = last.begin_ts,
                                       .lsn = last.commit_lsn},
                  false);
            }
          }
          ++it;
        }
      },
      begin, width);
  if (record_fence && out_fence_valid != nullptr && !saw_pending) {
    *out_fence_valid = true;
  }
  const uint64_t remaining = TotalPageChains();
  if (remaining == 0) {
    ResetActiveVersionSegmentIfIdle();
  } else if (ShouldSpillVersions()) {
    MaybeSpillColdVersionPayloads();
  }
  MaybeWarnGcPin(h.oldest_snapshot, h.oldest_txn, remaining);
}

void TransactionManager::MaybeWarnGcPin(
    const std::optional<uint64_t>& oldest_snapshot,
    txn_id_t oldest_snapshot_txn, uint64_t total_chains) {
  if (!oldest_snapshot || total_chains <= gc_pin_warn_chain_limit_.load(kRlx)) {
    return;
  }
  const uint64_t commit_ts = commit_timestamp_.load(kRlx);
  if (*oldest_snapshot > commit_ts ||
      commit_ts - *oldest_snapshot < gc_pin_warn_age_commits_.load(kRlx) ||
      !RateLimitWindowElapsed(last_gc_pin_warn_ms_,
                              kGcPinWarnInterval.count())) {
    return;
  }
  gc_pin_warn_count_.fetch_add(1, kRlx);
  LOG(WARN) << "MVCC version GC is pinned: " << total_chains
            << " chains retained for snapshot ts " << *oldest_snapshot
            << " (txn " << oldest_snapshot_txn << ", "
            << (commit_ts - *oldest_snapshot) << " commits behind)";
}

StatusOr<lsn_t> TransactionManager::CompensateUpdateLog(txn_id_t txn_id,
                                                        page_id_t pid,
                                                        slot_t slot,
                                                        std::string_view redo,
                                                        lsn_t undo_next_lsn) {
  const LogRecord lr = LogRecord::CompensateUpdatingLogRecord(
      undo_next_lsn, txn_id, pid, slot, redo);
  ASSIGN_OR_RETURN(lsn_t, start, AddLog(lr));
  return start + lr.Size();
}

StatusOr<lsn_t> TransactionManager::AddLog(const LogRecord& lr) {
  if (fail_stop_.load(kAcq)) {
    return detail::FailStoppedError();
  }
  if (logger_ == nullptr) {
    return StatusError(StatusCode::kIOError, "no WAL configured");
  }
  static thread_local std::string serialized;
  serialized.clear();
  try {
    lr.SerializeTo(&serialized);
  } catch (const std::bad_alloc&) {
    std::string().swap(serialized);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory serializing WAL record");
  }
  StatusOr<lsn_t> res = logger_->AddLog(serialized);
  if (serialized.capacity() > (256U << 10)) {
    std::string().swap(serialized);
  }
  return res;
}

uint64_t TransactionManager::CommittedLSN() const {
  return logger_ != nullptr ? logger_->CommittedLSN() : 0;
}

}  // namespace tinylamb
