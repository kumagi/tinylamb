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

#include <algorithm>
#include <array>
#include <atomic>
#include <bitset>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <limits>
#include <mutex>
#include <new>
#include <optional>
#include <ranges>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/crc32c.hpp"
#include "common/exception_status.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "page/page_manager.hpp"
#include "page/row_page.hpp"
#include "recovery/log_record.hpp"
#include "recovery/logger.hpp"
#include "recovery/recovery_manager.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {

namespace {
class TransactionFinishGuard {
 public:
  TransactionFinishGuard(const TransactionFinishGuard&) = delete;
  TransactionFinishGuard& operator=(const TransactionFinishGuard&) = delete;
  TransactionFinishGuard(TransactionFinishGuard&&) = delete;
  TransactionFinishGuard& operator=(TransactionFinishGuard&&) = delete;
  explicit TransactionFinishGuard(Transaction& transaction)
      : transaction_(transaction) {}
  ~TransactionFinishGuard() { transaction_.FinalizeFinishHooks(); }

 private:
  Transaction& transaction_;
};

// Backstop poll for write-intent waits.  The cross-shard wound broadcasts
// (Wound-Wait and the deadlock detector) notify without the target shard's
// mutex -- acquiring every shard mutex there would need a global shard-lock
// order the code does not have -- so a waiter between its predicate check
// and its block can miss one notification.  Bounding the wait turns that
// from a permanent stall into a one-interval delay; a delivered notify
// still wakes the waiter immediately.
constexpr auto kWriteIntentPollInterval = std::chrono::milliseconds(10);

// A waiter only abandons an aborting holder after this long. Real aborts
// finish far below it (durability wait + undo walk of a handful of rows),
// so a waiter whose holder unwinds cleanly still receives the row it was
// waiting for; an abort that is STILL in flight after the delay is stuck
// -- typically on the page latch this very waiter holds (RowPage ops run
// exclusively latched) -- and only the waiter can break that cycle. The
// 5 s write-intent wait limit stays as the final backstop for cycles with
// no aborting participant at all.
constexpr auto kHolderAbortGiveupDelay = std::chrono::milliseconds(250);

bool ProgressResetDisabledFromEnv() {
  thread_local uint64_t cached_gen = 0;
  thread_local bool cached_val = false;
  const uint64_t gen = ::tinylamb::platform::EnvGeneration();
  if (cached_gen != gen) [[unlikely]] {
    cached_val =
        ::tinylamb::platform::EnvTruthy("TINYLAMB_INTENT_NO_PROGRESS_RESET");
    cached_gen = gen;
  }
  return cached_val;
}

template <typename Shard>
class ShardWaiterGuard {
 public:
  explicit ShardWaiterGuard(Shard& shard) noexcept : shard_(shard) {
    shard_.waiter_count.fetch_add(1, std::memory_order_seq_cst);
  }
  ShardWaiterGuard(const ShardWaiterGuard&) = delete;
  ShardWaiterGuard& operator=(const ShardWaiterGuard&) = delete;
  ShardWaiterGuard(ShardWaiterGuard&&) = delete;
  ShardWaiterGuard& operator=(ShardWaiterGuard&&) = delete;
  ~ShardWaiterGuard() {
    shard_.waiter_count.fetch_sub(1, std::memory_order_release);
  }

 private:
  Shard& shard_;
};
}  // namespace

void TransactionManager::WireDurabilityWaiter() {
  // The page manager's WAL-before-data gates (EvictBatch,
  // WriteFuzzyCheckpoint) need a way to observe WAL durability via
  // WaitForWalDurable so DurabilityBarrierGuard counts write-back waits too.
  if (page_manager_ != nullptr && logger_ != nullptr) {
    page_manager_->SetDurableWaiter(
        [this](lsn_t lsn) { return WaitForWalDurable(lsn); });
  }
}

int64_t TransactionManager::WriteIntentWaitLimitMsFromEnv() {
  constexpr int64_t kDefaultMs = 5'000;
  const char* env =
      ::tinylamb::platform::GetEnv("TINYLAMB_WRITE_INTENT_WAIT_MS");
  if (env == nullptr || env[0] == '\0') {
    return kDefaultMs;
  }
  char* end = nullptr;
  errno = 0;
  const long long parsed = std::strtoll(env, &end, 10);
  if (errno != 0 || end == env || *end != '\0' || parsed <= 0) {
    return kDefaultMs;
  }
  return static_cast<int64_t>(parsed);
}

TransactionManager::~TransactionManager() {
  gc_stop_.store(true, std::memory_order_release);
  {
    std::scoped_lock wake(gc_mutex_);
  }
  gc_cv_.notify_all();
  if (gc_worker_.joinable()) {
    gc_worker_.join();
  }
  // Stop the deadlock detector if it was ever started. The scoped lock
  // serializes the wake against the detector's predicate check: without it a
  // notify could land between the check and the block, leaving the detector
  // asleep past shutdown.
  deadlock_detector_stop_.store(true, std::memory_order_release);
  {
    std::scoped_lock wake(deadlock_detector_mu_);
  }
  deadlock_detector_cv_.notify_all();
  if (deadlock_detector_.joinable()) {
    deadlock_detector_.join();
  }
  // WireDurabilityWaiter() stored a lambda that captures logger_ as a raw
  // pointer inside PageManager. That lambda must not outlive this manager:
  // an embedded/test owner may destroy the Logger before the PageManager,
  // leaving the stored waiter dangling. Clear it here so any later
  // checkpoint fails closed (WaitForDurableLSN) instead of dereferencing a
  // freed Logger. Background workers that could call it are already joined.
  if (page_manager_ != nullptr) {
    page_manager_->SetDurableWaiter({});
  }
  // Registered transactions may outlive this manager (a stack Transaction
  // held across a fixture reset, an aborted query unwound after database
  // teardown begins).  Null their manager pointers and discard their finish
  // hooks (which may hold raw pointers to the tearing-down Database/Logger)
  // so the destructor of each such Transaction is a no-op instead of
  // dereferencing freed memory; every still-live Transaction unregisters
  // itself, so this map only holds live objects here.
  std::vector<std::vector<std::shared_ptr<TransactionFinishHook>>>
      dropped_hooks;
  {
    std::scoped_lock lk(transaction_table_lock);
    for (auto& [id, txn] : active_transactions_) {
      if (txn != nullptr) {
        txn->transaction_manager_ = nullptr;
        std::scoped_lock hook_lk(txn->finish_hooks_mu_);
        txn->finish_hooks_finalized_.store(true, std::memory_order_release);
        if (!txn->finish_hooks_.empty()) {
          dropped_hooks.push_back(std::move(txn->finish_hooks_));
          txn->finish_hooks_.clear();
        }
      }
    }
  }
  dropped_hooks.clear();
  std::shared_ptr<SpilledVersionSegment> dropped_active_seg;
  {
    std::scoped_lock spill_lk(version_spill_mu_);
    dropped_active_seg = std::move(active_version_segment_);
    active_version_segment_bytes_ = 0;
  }
  dropped_active_seg.reset();
  for (VersionShard& shard : version_shards_) {
    decltype(shard.versions) dead_versions;
    {
      std::scoped_lock lock(shard.mutex);
      for (const auto& [rp, chain] : shard.versions) {
        ReleaseChainPayloadBytes(chain);
      }
      dead_versions.swap(shard.versions);
    }
    dead_versions.clear();
  }
  const size_t remaining_ktx =
      version_payload_kTx_charged_.exchange(0, std::memory_order_relaxed);
  if (remaining_ktx > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kTx, remaining_ktx);
  }
}

void TransactionManager::StartGcWorker() {
  try {
    gc_worker_ = std::thread([this] { GcWorkerLoop(); });
  } catch (const std::exception& error) {
    gc_stop_.store(true, std::memory_order_release);
    LOG(ERROR) << "failed to start transaction GC worker: " << error.what();
  } catch (...) {
    gc_stop_.store(true, std::memory_order_release);
    LOG(ERROR) << "failed to start transaction GC worker";
  }
  // The default policy is kDeadlockDetect, whose waiters rely on the
  // background detector to break cycles; without this eager start a manager
  // that is never re-configured would wait with detection semantics but no
  // detector -- every deadlock would ride the 5 s write-intent escape hatch.
  // On a spawn failure the policy falls back to kWoundWait, which resolves
  // most cycles without any background thread.
  std::scoped_lock lock(deadlock_detector_mutex_);
  if (GetDeadlockPolicy() == DeadlockPolicy::kDeadlockDetect &&
      !deadlock_detector_.joinable()) {
    try {
      deadlock_detector_ = std::thread([this] { DeadlockDetectorLoop(); });
    } catch (const std::exception& error) {
      LOG(ERROR) << "failed to start deadlock detector: " << error.what();
      deadlock_policy_.store(static_cast<uint8_t>(DeadlockPolicy::kWoundWait),
                             std::memory_order_release);
    } catch (...) {
      LOG(ERROR) << "failed to start deadlock detector";
      deadlock_policy_.store(static_cast<uint8_t>(DeadlockPolicy::kWoundWait),
                             std::memory_order_release);
    }
  }
}

void TransactionManager::AddWaitForEdge(txn_id_t waiter, txn_id_t holder,
                                        RowPosition row) {
  {
    std::scoped_lock lk(wait_for_mu_);
    // Any edge change (insert or overwrite) may complete a cycle the last
    // analysis pass has not seen. Stamp the edge with its creation generation
    // so CycleInstant can certify simultaneous wait-cycle existence.
    const uint64_t next_gen =
        wait_for_generation_.fetch_add(1, std::memory_order_release) + 1;
    try {
      const auto [it, inserted] = wait_for_edges_.try_emplace(
          waiter,
          WaitForEdge{.row = row, .holder = holder, .since_gen = next_gen});
      // A waiter may move to a different row/holder while already in the graph.
      // Refresh the fields in place rather than constructing a second edge.
      it->second.row = row;
      it->second.holder = holder;
      it->second.since_gen = next_gen;
      if (inserted) {
        wait_for_edge_count_.fetch_add(1, std::memory_order_relaxed);
      }
    } catch (const std::bad_alloc&) {
      // Wait-for tracking is best-effort under memory pressure: never let
      // bad_alloc escape bool/Status/void wait APIs while holding a shard
      // mutex. Statement timeout and the write-intent escape hatch still bound
      // waits if an edge could not be recorded.
      return;
    }
  }
  // Notify with the cv mutex held so the wake cannot slip between the
  // detector's predicate check and its block (the edge map itself is guarded
  // by wait_for_mu_; the atomic count keeps the predicate race-free).
  std::scoped_lock cv_lock(deadlock_detector_mu_);
  deadlock_detector_cv_.notify_all();
}

void TransactionManager::RemoveWaitForEdge(txn_id_t waiter) {
  std::scoped_lock lk(wait_for_mu_);
  if (wait_for_edges_.erase(waiter) != 0) {
    wait_for_edge_count_.fetch_sub(1, std::memory_order_relaxed);
    wait_for_generation_.fetch_add(1, std::memory_order_release);
  }
}

void TransactionManager::RemoveWaitForEdgesOf(txn_id_t holder) {
  // Fast path: no waiter anywhere means no edge can mention |holder|.  This
  // runs on EVERY PreCommit/Abort, so the uncontended case must not pay the
  // graph-mutex acquisition. The relaxed read is deliberate: a stale nonzero
  // only costs one unnecessary lock acquisition, and a stale zero can at
  // worst leave an advisory edge to an already-finished holder until the
  // next detector pass (which re-checks the registry before wounding).
  if (wait_for_edge_count_.load(std::memory_order_relaxed) == 0) {
    return;
  }
  // Two ways a holder can disappear from the wait-for graph: it was the
  // waiter of someone else (clean up on grant), or it was the holder of
  // someone else's edge (clean up here when the holder commits/aborts).
  std::scoped_lock lk(wait_for_mu_);
  bool removed = false;
  for (auto it = wait_for_edges_.begin(); it != wait_for_edges_.end();) {
    if (it->second.holder == holder || it->first == holder) {
      it = wait_for_edges_.erase(it);
      wait_for_edge_count_.fetch_sub(1, std::memory_order_relaxed);
      removed = true;
    } else {
      ++it;
    }
  }
  if (removed) {
    wait_for_generation_.fetch_add(1, std::memory_order_release);
  }
}

void TransactionManager::DeadlockDetectorLoop() {
  // Edge-free sleep: the detector blocks until AddWaitForEdge's
  // mutex-serialized notification or shutdown wakes it. The atomic edge
  // count keeps the predicate free of wait_for_mu_, and the notification is
  // serialized under deadlock_detector_mu_, so the wake cannot slip between
  // the predicate check and the block. An idle database therefore pays
  // nothing for the detector; detection latency is the notify path itself.
  //
  // The wait predicate is "edges exist AND the graph changed since the last
  // pass", not just "edges exist": under sustained contention waiters are
  // almost always present, so a count-only predicate re-ran the O(V+E)
  // analysis back to back and the event-driven detector degenerated into a
  // busy spin (4.7% of a TPC-C profile). Graph mutations bump
  // wait_for_generation_, so a cycle formed after the last pass always
  // differs and wakes the pass immediately; a grant/timeout removing edges
  // with no new wait forming costs one timed wake per tick at most.
  //
  // The timed wait is only a backstop for generation bumps that carry no
  // notification (RemoveWaitForEdge on a grant) -- every cycle-forming edge
  // insert notifies under the cv mutex and wakes this loop at once. The
  // backstop therefore bounds nothing that matters for detection latency;
  // 25 ms instead of 2 ms keeps a database with a legitimately blocked
  // waiter (contended hot row) from waking this thread 500 times a second
  // to re-derive "still no cycle".
  constexpr auto kDetectorBackstop = std::chrono::milliseconds(25);
  uint64_t analyzed_generation = 0;
  // Reused across passes: the wait-for snapshot and the walk scratch. The
  // detector thread is their only user, so clear() (which keeps the bucket
  // arrays) keeps every pass allocation-free in steady state.
  struct WaitSnapshotEdge {
    txn_id_t holder{0};
    WaitEdgeWindow window{};
  };
  std::unordered_map<txn_id_t, WaitSnapshotEdge> waits_for;
  // Per-pass node visitation state for the O(V) functional-graph walk:
  // 1 = on the current walk path, 2 = fully explored.
  std::unordered_map<txn_id_t, uint8_t> node_state;
  std::unordered_set<txn_id_t> already_wounded;
  std::vector<txn_id_t> path;
  std::vector<WaitEdgeWindow> cycle_windows;
  while (!deadlock_detector_stop_.load(std::memory_order_acquire)) {
    {
      std::unique_lock<std::mutex> lk(deadlock_detector_mu_);
      deadlock_detector_cv_.wait_for(lk, kDetectorBackstop, [&] {
        return deadlock_detector_stop_.load(std::memory_order_acquire) ||
               (wait_for_edge_count_.load(std::memory_order_relaxed) > 0 &&
                wait_for_generation_.load(std::memory_order_acquire) !=
                    analyzed_generation);
      });
    }
    if (deadlock_detector_stop_.load(std::memory_order_acquire)) {
      break;
    }
    if (GetDeadlockPolicy() != DeadlockPolicy::kDeadlockDetect) {
      continue;
    }
    if (wait_for_edge_count_.load(std::memory_order_relaxed) == 0 ||
        wait_for_generation_.load(std::memory_order_acquire) ==
            analyzed_generation) {
      continue;
    }
    const uint64_t next_generation =
        wait_for_generation_.load(std::memory_order_acquire);
    try {
      // Snapshot the current forward wait-for map (waiter -> holder) under the
      // mutex, then analyze without it. Each waiter has out-degree <= 1
      // (functional graph), so tracking per-pass visitation state makes the
      // cycle walk below O(V + E) = O(V) with each node visited at most once.
      waits_for.clear();
      {
        std::scoped_lock g(wait_for_mu_);
        const uint64_t snap_gen =
            wait_for_generation_.load(std::memory_order_acquire);
        waits_for.reserve(wait_for_edges_.size());
        for (const auto& [w, e] : wait_for_edges_) {
          waits_for.emplace(
              w, WaitSnapshotEdge{.holder = e.holder,
                                  .window = WaitEdgeWindow{.start = e.since_gen,
                                                           .end = snap_gen}});
        }
      }
      if (waits_for.empty()) {
        analyzed_generation = next_generation;
        continue;
      }
      // For every unvisited waiter, walk the forward chain (waiter -> holder ->
      // ...). Hitting a node on the current path (state == 1) identifies the
      // unique cycle reachable from this component; hitting an already-finished
      // node (state == 2) means its outgoing chain was already analyzed. Wound
      // the maximum-id (youngest) participant of each simultaneous cycle.
      node_state.clear();
      node_state.reserve(waits_for.size());
      already_wounded.clear();
      const size_t max_hops = waits_for.size() + 1;
      for (const auto& [start, _] : waits_for) {
        if (node_state.contains(start)) {
          continue;
        }
        path.clear();
        txn_id_t cur = start;
        bool found_cycle = false;
        for (size_t safety = 0; safety < max_hops; ++safety) {
          const auto [state_it, inserted] = node_state.emplace(cur, uint8_t{1});
          if (!inserted) {
            if (state_it->second == 1) {
              // Found a cycle on the current path. Mark all walked nodes
              // finished, then truncate path to the cycle members only.
              for (const txn_id_t n : path) {
                node_state[n] = 2;
              }
              auto dup = std::find(path.begin(), path.end(), cur);
              if (dup != path.end()) {
                path.erase(path.begin(), dup);
                found_cycle = true;
              }
            }
            break;
          }
          path.push_back(cur);
          // cur is waiting for someone; follow the forward edge (waiter ->
          // holder).
          const auto it = waits_for.find(cur);
          if (it == waits_for.end()) {
            break;  // cur is not waiting; no follow-on.
          }
          cur = it->second.holder;
        }
        if (!found_cycle) {
          for (const txn_id_t n : path) {
            node_state[n] = 2;
          }
          continue;
        }
        cycle_windows.clear();
        cycle_windows.reserve(path.size());
        for (const txn_id_t member : path) {
          const auto wit = waits_for.find(member);
          if (wit != waits_for.end()) {
            cycle_windows.push_back(wit->second.window);
          }
        }
        if (!IsSimultaneousWaitCycle(cycle_windows)) {
          continue;
        }
        txn_id_t victim = *std::max_element(path.begin(), path.end());
        if (already_wounded.insert(victim).second) {
          bool wounded = false;
          {
            std::scoped_lock registry_lock(transaction_table_lock);
            auto found = active_transactions_.find(victim);
            if (found != active_transactions_.end() &&
                found->second != nullptr) {
              found->second->Wound();
              wounded = true;
            }
          }
          // Release transaction_table_lock (layer 6) before waking shard
          // waiters and table-tail waiters (layer 4,
          // page_manager_->NotifyTableTailWaiters) to preserve
          // docs/lock_order.md (TXN-05). Only wake shards with active waiters.
          if (wounded) {
            for (VersionShard& shard : version_shards_) {
              if (shard.waiter_count.load(std::memory_order_acquire) > 0) {
                shard.write_intent_released.notify_all();
              }
            }
            if (page_manager_ != nullptr) {
              page_manager_->NotifyTableTailWaiters();
            }
          }
        }
      }
      analyzed_generation = next_generation;
    } catch (const std::exception& ex) {
      LOG(WARN) << "DeadlockDetectorLoop: analysis pass failed: " << ex.what();
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    } catch (...) {
      LOG(WARN) << "DeadlockDetectorLoop: analysis pass failed with unknown "
                   "exception";
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  }
}

void TransactionManager::GcWorkerLoop() {
  bool retained_versions = false;
  mvcc::GcSweepWakeupFence last_fence;
  bool has_fence = false;
  while (!gc_stop_.load(std::memory_order_acquire)) {
    std::unique_lock<std::mutex> lk(gc_mutex_);
    // Hybrid idle strategy. ForgetTransaction notifies (under this mutex)
    // once the commit threshold is reached, so a busy database is served
    // event-driven; the 100 ms timed wait backs that up for the quiet case
    // where one or two commits land and no threshold notify ever fires --
    // the historical 10 ms poll drained any nonzero counter every tick, and
    // a purely event-driven wait would leave a single commit's chains
    // uncollected for its whole lifetime. The predicate re-reads the
    // counter after every pass, so commits that accumulated while a pass
    // ran are picked up without another notification. Below-threshold
    // bursts wait for the timed wake instead of making every completed
    // transaction trigger another full shard sweep.
    gc_cv_.wait_for(lk, std::chrono::milliseconds(100), [&] {
      return gc_stop_.load(std::memory_order_acquire) ||
             commits_since_gc_.load(std::memory_order_relaxed) >=
                 kGcCommitThreshold;
    });
    if (gc_stop_.load(std::memory_order_acquire)) {
      break;
    }
    lk.unlock();
    // A rotating pass may leave entire shards untouched. A snapshot or the
    // durability frontier can also advance without another writable commit.
    // Retry retained chains on the timed wake, rather than parking them
    // forever once a write burst gives way to read-only traffic. Retention is
    // deliberately absent from the wait predicate: pinned chains must not
    // turn this into a busy loop.
    const uint64_t new_commits =
        commits_since_gc_.exchange(0, std::memory_order_relaxed);
    if (new_commits == 0 && !retained_versions) {
      continue;
    }
    // Lean proof:
    // lean/TinylambOpt/ResearchProofs/EngineDecisions/Goal_MVCC_GcWakeup.lean
    // (sound): when no new commits landed since the last full sweep (with no
    // pending writers), skip scanning all 256 shards if neither the oldest
    // active snapshot nor the WAL durability frontier crossed the wakeup fence.
    if (new_commits == 0 && has_fence) {
      uint64_t current_snap = 0;
      lsn_t current_durable = std::numeric_limits<lsn_t>::max();
      {
        std::scoped_lock lock(transaction_table_lock);
        current_snap = stable_timestamp_.load(std::memory_order_acquire);
        for (const auto& [id, snapshot] : active_snapshots_) {
          (void)id;
          current_snap = std::min(current_snap, snapshot);
        }
        if (logger_ != nullptr) {
          current_durable = logger_->DurableLSN();
        }
      }
      if (!last_fence.MayReleaseAt(current_snap, current_durable)) {
        continue;
      }
    }
    mvcc::GcSweepWakeupFence next_fence;
    bool next_fence_valid = false;
    try {
      GarbageCollectVersions(&next_fence, &next_fence_valid);
      last_fence = next_fence;
      has_fence = next_fence_valid;
    } catch (const std::exception& ex) {
      LOG(WARN) << "GcWorkerLoop: GarbageCollectVersions failed: " << ex.what();
      has_fence = false;
      retained_versions = true;
      continue;
    } catch (...) {
      LOG(WARN) << "GcWorkerLoop: GarbageCollectVersions failed with unknown "
                   "exception";
      has_fence = false;
      retained_versions = true;
      continue;
    }
    retained_versions =
        std::ranges::any_of(page_chain_counts_, [](const auto& slot) {
          return slot.value.load(std::memory_order_relaxed) != 0;
        });
  }
}

Transaction TransactionManager::Begin(bool read_only) {
  txn_id_t new_txn_id = next_txn_id_.fetch_add(1);
  if (new_txn_id == 0) {
    // The counter wrapped after 2^64 begins. emplace() below would fail on the
    // stale active_transactions_/active_snapshots_ entries still carrying this
    // id, silently pinning an ancient snapshot in GC forever. SeedNextId only
    // moves the counter forward, so recovery cannot rescue a live process past
    // this point: fail stop (abort the process) rather than reuse ids —
    // Begin() has no Status channel, so "closed" here means process death.
    fail_stop_.store(true, std::memory_order_release);
    LOG(FATAL) << "Transaction id space exhausted: refusing to wrap around";
  }
  Transaction new_txn(new_txn_id, this, read_only);
  // No kBegin record: the undo walk follows prev_lsn_ chains rooted at each
  // write, and recovery classifies losers as "transactions whose newest LSN
  // has no matching kCommit". A per-transaction BEGIN record cost one WAL
  // append per transaction and carried no information the chains lack.
  {
    std::scoped_lock lk(transaction_table_lock);
    // The snapshot must be taken under the registry lock so a concurrent
    // GarbageCollectVersions (which computes the oldest active snapshot
    // under the same lock) can never trim versions this snapshot still
    // needs.  Reading stable_timestamp_ keeps Begin off the shard locks and
    // off the commit publication path entirely.
    new_txn.snapshot_ts_ = stable_timestamp_.load(std::memory_order_acquire);
    new_txn.DebugSetTid(static_cast<int64_t>(
        std::hash<std::thread::id>{}(std::this_thread::get_id())));
    active_transactions_.emplace(new_txn_id, &new_txn);
    active_snapshots_.emplace(new_txn_id, new_txn.snapshot_ts_);
  }
  // new_txn was just constructed above, so it cannot be finished; no runtime
  // check (or NDEBUG-sensitive assert) is needed here.
  // If the return move-constructs instead of eliding into the caller,
  // Transaction's move operations repoint active_transactions_ at the new
  // address; the registration never outlives this local.
  return new_txn;
}

Status TransactionManager::PreCommit(Transaction& txn,
                                     lsn_t* external_durability_target) {
  if (external_durability_target != nullptr) {
    *external_durability_target = 0;
  }
  TransactionFinishGuard finish_guard(txn);
  if (txn.IsFinished()) {
    return Status::kRuntimeError;
  }
  if (txn.IsWounded()) {
    const Status abort_status = Abort(txn);
    return abort_status == Status::kSuccess ? Status::kConflicts : abort_status;
  }
  if (fail_stop_.load(std::memory_order_acquire)) {
    return StatusError(StatusCode::kIOError,
                       "transaction manager is fail-stopped");
  }
  std::unique_lock<std::shared_mutex> ddl_layout_guard;
  std::shared_lock<std::shared_mutex> dml_layout_guard;
  if (!txn.layout_generation_checks_.empty() ||
      !txn.live_incarnation_checks_.empty()) {
    ddl_layout_guard = std::unique_lock<std::shared_mutex>(layout_commit_mu_);
  } else if (!txn.mutated_incarnations_.empty()) {
    dml_layout_guard = std::shared_lock<std::shared_mutex>(layout_commit_mu_);
  }
  auto release_layout_guards = [&]() {
    if (ddl_layout_guard.owns_lock()) {
      ddl_layout_guard.unlock();
    }
    if (dml_layout_guard.owns_lock()) {
      dml_layout_guard.unlock();
    }
  };
  auto layout_generation_stale = [&]() {
    return std::ranges::any_of(txn.layout_generation_checks_,
                               [](const auto& check) {
                                 return check.incarnation != nullptr &&
                                        check.incarnation->LayoutGeneration() !=
                                            check.expected_generation;
                               });
  };
  if (layout_generation_stale()) {
    release_layout_guards();
    const Status abort_status = Abort(txn);
    return abort_status == Status::kSuccess
               ? StatusError(StatusCode::kConflicts,
                             "table was modified before CREATE INDEX "
                             "committed; retry")
               : abort_status;
  }
  const bool incarnation_dropped =
      std::ranges::any_of(txn.live_incarnation_checks_, [&](const auto& inc) {
        return inc != nullptr && !inc->IsLiveOrDroppedBy(txn.ID());
      });
  if (incarnation_dropped) {
    release_layout_guards();
    const Status abort_status = Abort(txn);
    return abort_status == Status::kSuccess
               ? StatusError(StatusCode::kConflicts,
                             "table was dropped before DDL committed")
               : abort_status;
  }
  // txn.IsFinished() is already reported as kRuntimeError above; no second
  // (NDEBUG-sensitive) assertion is needed on this path.
  // Drop every wait-for edge in which this transaction is the holder or waiter:
  // the pending intent is about to be released and any later waiter must not
  // see a stale reference. We do this before the WAL barrier so the detector
  // cannot try to wound us mid-commit.
  if (!txn.IsReadOnly()) {
    RemoveWaitForEdgesOf(txn.ID());
  }
  // D4 (docs/design.md): the commit record's AddLog completes BEFORE the
  // versions become visible ("never publish a version whose AddLog has not
  // completed"); releasing write intents may then happen without waiting for
  // fsync, while the user-visible result is gated by the durability barrier
  // at the end of this function (own commit LSN and every dependency LSN).
  // A write-capable context can still finish without changing anything
  // (WITH/EXPLAIN on the server's conservative execution path, for example).
  // WAL-before-data makes no log + no staged write/index/allocation work a
  // sufficient no-op proof. Version-only test/embedded writes still need a
  // commit record, even if they have not appended a data record themselves.
  const bool needs_commit_record =
      !txn.IsReadOnly() && (txn.HasLogRecord() || !txn.write_set_.empty() ||
                            !txn.mutated_index_roots_.empty() ||
                            !txn.recycled_page_allocations_.empty());
  if (needs_commit_record) {
    LogRecord commit_log(txn.prev_lsn_, txn.txn_id_, LogType::kCommit);
    lsn_t commit_start = 0;
    lsn_t commit_end = 0;
    bool append_failed = true;
    bool layout_conflict = false;
    Status append_status = Status::kSuccess;
    {
      // The commit record append, the prev_lsn update, and the kCommitted
      // status flip move together under the transaction's OWN chain mutex.
      // The checkpoint's active-transaction snapshot takes the same mutex
      // per transaction, so it can never observe status==kRunning with a
      // prev_lsn whose commit record sits BELOW the checkpoint's begin LSN
      // -- a stale "running" entry like that made restart recovery classify
      // a durably committed transaction as a loser and silently roll it
      // back. (The commit record below begin_lsn is invisible to the
      // recovery scan, which starts at the checkpoint.) A per-transaction
      // mutex replaces the former manager-wide chain_publish_mu_, which
      // serialized every WAL append of every transaction on one lock.
      std::scoped_lock chain_guard(txn.chain_mu_);
      // Re-verify layout generations immediately before appending COMMIT so a
      // concurrent DML that started mutating the table after PreCommit entry
      // is still rejected before this DDL becomes durable.
      if (layout_generation_stale()) {
        layout_conflict = true;
      } else if (logger_ == nullptr) {
        append_status =
            StatusError(StatusCode::kIOError, "no WAL configured for commit");
        txn.SetStatus(TransactionStatus::kAborted);
      } else {
        txn.serialization_scratch_.clear();
        commit_log.SerializeTo(txn.serialization_scratch_);
        StatusOr<lsn_t> appended = logger_->AddLog(txn.serialization_scratch_);
        if (appended.HasValue()) {
          commit_start = appended.MoveValue();
          txn.prev_lsn_ = commit_start;
          // Record this transaction's own COMMIT end, without including bytes
          // a concurrent producer may append before a BufferedLSN() lookup.
          // AddLog writes the serialized payload verbatim at the returned LSN
          // (after any segment pre-roll), and the payload already contains its
          // framing/CRC, so start + payload size is the exact record end. Only
          // a future logger that adds its own envelope would need this changed.
          commit_end = commit_start +
                       static_cast<lsn_t>(txn.serialization_scratch_.size());
          txn.prev_end_lsn_ = commit_end;
          txn.SetStatus(TransactionStatus::kCommitted);
          append_failed = false;
        } else {
          // A dead logger cannot take compensation logs, so full rollback is
          // impossible.  The status flips to kAborted INSIDE the chain mutex
          // so the checkpoint snapshot cannot see a running transaction whose
          // commit record will never exist.  Registry/intent cleanup follows
          // outside the mutex: ForgetTransaction takes the transaction-table
          // lock, and the checkpoint nests chain locks below that same lock
          // (table lock -> chain mutex), so the reverse order here would
          // deadlock against a concurrent snapshot.
          if (page_manager_ != nullptr) {
            fail_stop_.store(true, std::memory_order_release);
          }
          append_status = appended.GetStatus();
          txn.SetStatus(TransactionStatus::kAborted);
        }
      }
    }
    if (layout_conflict) {
      release_layout_guards();
      const Status abort_status = Abort(txn);
      return abort_status == Status::kSuccess
                 ? StatusError(StatusCode::kConflicts,
                               "table was modified before CREATE INDEX "
                               "committed; retry")
                 : abort_status;
    }
    if (append_failed) {
      release_layout_guards();
      // Announce unwind and remove wait-for edges BEFORE physical undo,
      // mirroring Abort() so waiters holding page latches needed by undo
      // wake up immediately instead of riding the escape-hatch timeout.
      txn.MarkAbortStarted();
      RemoveWaitForEdgesOf(txn.ID());
      // Same exception discipline as Abort(): the undo replay can throw
      // (e.g. std::bad_alloc while restoring an image), and PreCommit's
      // callers only understand a Status. Finish the cleanup regardless.
      try {
        const Status undo_status = ApplyTransactionAbortRecords(txn);
        if (!undo_status.ok()) {
          LOG(ERROR) << "commit-failure undo failed for transaction "
                     << txn.ID() << ": " << undo_status;
          fail_stop_.store(true, std::memory_order_release);
        }
      } catch (const std::exception& error) {
        LOG(ERROR) << "commit-failure undo threw for transaction " << txn.ID()
                   << ": " << error.what();
        if (page_manager_ != nullptr) {
          fail_stop_.store(true, std::memory_order_release);
        }
      }
      AbortVersionsNoexcept(txn, "precommit-append-failure");
      AbortOutOfLineValuesNoexcept(txn.ID(), "precommit-append-failure");
      ForgetTransactionNoexcept(txn, "precommit-append-failure");
      return append_status;
    }
    try {
      for (page_id_t pid : txn.recycled_page_allocations_) {
        CommitRecycledPageAllocation(txn, pid);
      }
      txn.recycled_page_allocations_.clear();
      NotePublishedCommitLsn(commit_end);
      // Promote pending out-of-line values BEFORE row versions become visible
      // to other transactions so every newly visible reference is resolvable.
      if (page_manager_ != nullptr) {
        page_manager_->CommitOutOfLineValues(txn.ID());
      }
      const Status applied =
          ApplyTransactionCommitRecords(txn, commit_start, commit_end);
      Status published = applied == Status::kSuccess
                             ? CommitVersions(txn, commit_end)
                             : applied;
      if (published != Status::kSuccess) {
        // Publication could not finish (memory exhaustion).  The versions
        // may already be visible, so the commit stays kCommitted -- but the
        // engine must stop and SAY WHY.
        LOG(ERROR) << "PreCommit failed mid-publication for transaction "
                   << txn.ID() << ": " << published;
        fail_stop_.store(true, std::memory_order_release);
        txn.SetStatus(TransactionStatus::kCommitted);
        release_layout_guards();
        RemoveWaitForEdgesOf(txn.ID());
        AbortVersionsNoexcept(txn, "precommit-publish-failure");
        ForgetTransactionNoexcept(txn, "precommit-publish-failure");
        // P2995: propagate the cause (CommitVersions' kNoSpace included);
        // flattening to kRuntimeError here stripped the reason from the
        // Status -> SQLSTATE mapping the server performs upstream.
        return published;
      }
      txn.BumpMutatedTableLayoutGenerations();
      release_layout_guards();
      // The index-undo reservations protected this transaction's right to
      // ABORT; past CommitVersions the commit is irrevocable, no physical
      // undo will ever run, and a restart's loser-undo is single-threaded
      // against recovered state (no concurrent admissions to coordinate
      // with). Release them NOW instead of at ForgetTransaction: the
      // durability wait below can stretch under checkpoint fsyncs, and
      // every waiter parked in a reservation drain during that window held
      // row intents of its own (the tail of the TPC-C escape-hatch
      // cascades was exactly this: drain waits riding other transactions'
      // commit fsyncs).
      ReleaseIndexUndoReservations(txn);
    } catch (const std::exception& error) {
      // A throw here means the publication/retry machinery could not finish
      // (typically memory exhaustion). The versions may already be visible,
      // so the commit stays kCommitted -- but the engine must stop and SAY
      // WHY: a silent fail-stop left a soak run without a single diagnostic
      // line to work from.
      LOG(ERROR) << "PreCommit failed mid-publication for transaction "
                 << txn.ID() << ": " << error.what();
      fail_stop_.store(true, std::memory_order_release);
      txn.SetStatus(TransactionStatus::kCommitted);
      RemoveWaitForEdgesOfNoexcept(txn.ID(), "precommit-std-exception");
      AbortVersionsNoexcept(txn, "precommit-std-exception");
      AbortOutOfLineValuesNoexcept(txn.ID(), "precommit-std-exception");
      ForgetTransactionNoexcept(txn, "precommit-std-exception");
      // P2995: keep the causal code (bad_alloc -> kNoSpace) instead of
      // flattening to kRuntimeError.
      return StatusFromCurrentException("PreCommit failed mid-publication");
    } catch (...) {
      LOG(ERROR) << "PreCommit failed mid-publication for transaction "
                 << txn.ID() << " with an unknown exception";
      fail_stop_.store(true, std::memory_order_release);
      txn.SetStatus(TransactionStatus::kCommitted);
      RemoveWaitForEdgesOfNoexcept(txn.ID(), "precommit-unknown-exception");
      AbortVersionsNoexcept(txn, "precommit-unknown-exception");
      AbortOutOfLineValuesNoexcept(txn.ID(), "precommit-unknown-exception");
      ForgetTransactionNoexcept(txn, "precommit-unknown-exception");
      return StatusError(StatusCode::kRuntimeError,
                         "PreCommit failed mid-publication");
    }
    if (external_durability_target != nullptr) {
      // Both barriers participate explicitly; never assume the own commit
      // follows every dependency. Publication is already irrevocable, so
      // the finished transaction needs no registry slot during this wait.
      *external_durability_target =
          std::max(synchronous_commit_.load() ? commit_end : lsn_t{0},
                   txn.DurabilityDependence());
      txn.DebugSetPhase(nullptr);
      ForgetTransaction(txn);
      return Status::kSuccess;
    }
    Status durable = Status::kSuccess;
    txn.DebugSetPhase("commit-durable-wait");
    if (synchronous_commit_) {
      const bool measure = metrics_enabled_.load(std::memory_order_relaxed);
      const auto wait_start = measure ? std::chrono::steady_clock::now()
                                      : std::chrono::steady_clock::time_point{};
      durable = WaitForWalDurable(commit_end);
      if (measure) {
        wal_wait_count_.fetch_add(1, std::memory_order_relaxed);
        wal_wait_ns_.fetch_add(
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - wait_start)
                    .count()),
            std::memory_order_relaxed);
      }
    }
    if (durable == Status::kSuccess) {
      txn.DebugSetPhase("dependency-durable-wait");
      // D4 barrier: the result this transaction produced depends on every
      // commit it observed, not only its own.  synchronous_commit may skip
      // the own-commit wait, but it never disables this dependency wait, and
      // a read-only transaction is subject to the same barrier.
      const lsn_t dependence = txn.DurabilityDependence();
      if (dependence != 0) {
        durable = WaitForWalDurable(dependence);
      }
    }
    txn.DebugSetPhase(nullptr);
    if (durable != Status::kSuccess) {
      // The versions are already published (CommitVersions above) and other
      // transactions may have read them and recorded D4 dependencies, so the
      // commit cannot be retracted: a failed fsync must not retroactively
      // un-commit visible data.  Keep kCommitted, release the registry slot,
      // and report the durability failure so the caller knows the commit may
      // not survive a crash.  Only the pre-publish AddLog-failure path above
      // may report aborted.
      RemoveWaitForEdgesOf(txn.ID());
      ForgetTransaction(txn);
      return durable;
    }
    ForgetTransaction(txn);
    return Status::kSuccess;
  }
  if (txn.IsCatalogDirty()) {
    const uint64_t commit_ts = AllocatePendingCommit();
    PublishCommit(commit_ts);
    NotifyCatalogCommitted(commit_ts);
  }
  txn.SetStatus(TransactionStatus::kCommitted);
  release_layout_guards();
  // D4 also applies to a write-capable context with no persistent work.
  // A transaction that read a
  // version published from a not-yet-durable commit must wait for that
  // commit LSN before its result is returned -- never skipped just because
  // there is no own commit record to flush.
  const lsn_t dependence = txn.DurabilityDependence();
  if (external_durability_target != nullptr) {
    *external_durability_target = dependence;
    txn.DebugSetPhase(nullptr);
    ForgetTransaction(txn);
    return Status::kSuccess;
  }
  if (dependence != 0) {
    txn.DebugSetPhase("ro-dependency-durable-wait");
    const Status durable = WaitForWalDurable(dependence);
    if (durable != Status::kSuccess) {
      // Release the registry slot and snapshot entry before returning so they
      // cannot outlive this stack-allocated transaction. If catalog state was
      // already published above (PublishCommit + NotifyCatalogCommitted), keep
      // kCommitted mirroring the commit-record branch: a published commit
      // cannot be retroactively retracted on a durability-wait failure.
      RemoveWaitForEdgesOf(txn.ID());
      if (!txn.IsCatalogDirty()) {
        txn.SetStatus(TransactionStatus::kAborted);
      }
      ForgetTransaction(txn);
      txn.DebugSetPhase(nullptr);
      return durable;
    }
  }
  txn.DebugSetPhase(nullptr);
  ForgetTransaction(txn);
  return Status::kSuccess;
}

Status TransactionManager::Abort(Transaction& txn) {
  TransactionFinishGuard finish_guard(txn);
  // Guard double-finish: calling Abort() after a successful PreCommit must
  // not roll back already-published committed writes (the undo walk would
  // silently revert data other transactions may already have read).
  if (txn.IsFinished()) {
    return Status::kSuccess;
  }
  if (fail_stop_.load(std::memory_order_acquire)) {
    // Waiters parked on this transaction's intent must see the abort even
    // on the fail-stop path, or they sleep until the multi-second escape
    // hatch while holding a page latch this undo walk needs.
    txn.MarkAbortStarted();
    RemoveWaitForEdgesOf(txn.ID());
    if (!txn.IsReadOnly()) {
      try {
        const Status undo_status = ApplyTransactionAbortRecords(txn);
        if (!undo_status.ok()) {
          LOG(ERROR) << "fail-stop undo failed for transaction " << txn.ID()
                     << ": " << undo_status;
        }
      } catch (const std::exception& error) {
        LOG(ERROR) << "ApplyTransactionAbortRecords threw in fail-stop for "
                      "transaction "
                   << txn.ID() << ": " << error.what();
      } catch (...) {
        LOG(ERROR) << "ApplyTransactionAbortRecords threw in fail-stop for "
                      "transaction "
                   << txn.ID();
      }
    }
    AbortVersionsNoexcept(txn, "abort-fail-stop");
    AbortOutOfLineValuesNoexcept(txn.ID(), "abort-fail-stop");
    txn.SetStatus(TransactionStatus::kAborted);
    ForgetTransactionNoexcept(txn, "abort-fail-stop");
    return StatusError(StatusCode::kIOError,
                       "transaction manager is fail-stopped");
  }
  if (txn.IsReadOnly()) {
    txn.SetStatus(TransactionStatus::kAborted);
    RemoveWaitForEdgesOf(txn.ID());
    ForgetTransaction(txn);
    return Status::kSuccess;
  }
  // Announce the unwind BEFORE anything else: a waiter parked on this
  // transaction's write intent re-checks IsAborting on every poll tick and
  // gives up immediately instead of riding the multi-second wait limit.
  // This is what breaks the latch cycle -- the waiter typically holds a
  // page latch this undo walk needs (RowPage ops run exclusively latched),
  // so only the waiter can move first. Armed on every write path (fail-stop
  // included) so the flag never depends on which early return applies.
  txn.MarkAbortStarted();
  if (recovery_ == nullptr) {
    // Undo can allocate (version arena / staged records); keep exceptions
    // inside this Status boundary and still finish registry cleanup, just
    // like the recovery_ != nullptr branch below.
    Status undo_error = Status::kSuccess;
    try {
      undo_error = ApplyTransactionAbortRecords(txn);
      if (undo_error != Status::kSuccess && page_manager_ != nullptr) {
        fail_stop_.store(true, std::memory_order_release);
      }
    } catch (...) {
      undo_error = StatusError(StatusCode::kRuntimeError,
                               "abort undo threw without recovery");
      if (page_manager_ != nullptr) {
        fail_stop_.store(true, std::memory_order_release);
      }
    }
    RemoveWaitForEdgesOf(txn.ID());
    AbortVersionsNoexcept(txn, "abort-no-recovery");
    AbortOutOfLineValuesNoexcept(txn.ID(), "abort-no-recovery");
    txn.SetStatus(TransactionStatus::kAborted);
    ForgetTransactionNoexcept(txn, "abort-no-recovery");
    if (undo_error != Status::kSuccess) {
      return undo_error;
    }
    if (txn.HasLogRecord()) {
      if (page_manager_ != nullptr) {
        fail_stop_.store(true, std::memory_order_release);
      }
      return Status::kRuntimeError;
    }
    return Status::kSuccess;
  }
  RemoveWaitForEdgesOf(txn.ID());
  Status undo_status = Status::kSuccess;
  try {
    txn.DebugSetPhase("abort-undo-walk");
    undo_status = ApplyTransactionAbortRecords(txn);
    if (undo_status != Status::kSuccess && page_manager_ != nullptr) {
      fail_stop_.store(true, std::memory_order_release);
    }
    AbortVersions(txn);
    if (page_manager_ != nullptr) {
      page_manager_->AbortOutOfLineValues(txn.ID());
    }
    if (undo_status == Status::kSuccess && txn.HasLogRecord() &&
        logger_ != nullptr) {
      LogRecord abort_log =
          LogRecord::AbortLogRecord(txn.prev_lsn_, txn.txn_id_);
      std::scoped_lock chain_guard(txn.chain_mu_);
      txn.serialization_scratch_.clear();
      abort_log.SerializeTo(txn.serialization_scratch_);
      StatusOr<lsn_t> appended = logger_->AddLog(txn.serialization_scratch_);
      if (appended.HasValue()) {
        txn.prev_lsn_ = appended.MoveValue();
        txn.SetStatus(TransactionStatus::kAborted);
      } else {
        if (undo_status == Status::kSuccess) {
          undo_status = appended.GetStatus();
        }
        if (page_manager_ != nullptr && recovery_ != nullptr) {
          fail_stop_.store(true, std::memory_order_release);
        }
        txn.SetStatus(TransactionStatus::kAborted);
      }
    } else {
      txn.SetStatus(TransactionStatus::kAborted);
    }
  } catch (const std::exception& error) {
    LOG(ERROR) << "Abort threw mid-undo for transaction " << txn.ID() << ": "
               << error.what();
    if (page_manager_ != nullptr && recovery_ != nullptr) {
      fail_stop_.store(true, std::memory_order_release);
    }
    AbortVersionsNoexcept(txn, "abort-std-exception");
    AbortOutOfLineValuesNoexcept(txn.ID(), "abort-std-exception");
    txn.SetStatus(TransactionStatus::kAborted);
    undo_status = StatusError(StatusCode::kRuntimeError,
                              std::string("abort failed: ") + error.what());
  } catch (...) {
    // Non-std exceptions must still leave the registry in a consistent
    // state (PreCommit has the same catch-all).
    LOG(ERROR) << "Abort threw unknown exception mid-undo for transaction "
               << txn.ID();
    if (page_manager_ != nullptr && recovery_ != nullptr) {
      fail_stop_.store(true, std::memory_order_release);
    }
    AbortVersionsNoexcept(txn, "abort-unknown-exception");
    AbortOutOfLineValuesNoexcept(txn.ID(), "abort-unknown-exception");
    txn.SetStatus(TransactionStatus::kAborted);
    undo_status = StatusError(StatusCode::kRuntimeError, "abort failed");
  }
  txn.DebugSetPhase(nullptr);
  ForgetTransaction(txn);
  return undo_status;
}

TransactionManager::VersionChain& TransactionManager::GetOrCreateVersionChain(
    VersionShard& shard, const RowPosition& rp) {
  auto [it, inserted] = shard.versions.try_emplace(rp);
  if (inserted) {
    try {
      PageChainCreated(rp.page_id);
    } catch (...) {
      shard.versions.erase(it);
      throw;
    }
    page_chain_counts_[PageChainShardIndex(rp.page_id)].value.fetch_add(
        1, std::memory_order_release);
  }
  return it->second;
}

void TransactionManager::ForgetVersionChain(const RowPosition& rp) {
  page_chain_counts_[PageChainShardIndex(rp.page_id)].value.fetch_sub(
      1, std::memory_order_release);
  PageChainForgotten(rp.page_id);
}

void TransactionManager::PageChainCreated(page_id_t pid) {
  PageChainShard& shard = page_chain_shards_[PageChainShardIndex(pid)];
  std::scoped_lock lock(shard.mutex);
  ++shard.counts[pid];
}

void TransactionManager::PageChainForgotten(page_id_t pid) {
  PageChainShard& shard = page_chain_shards_[PageChainShardIndex(pid)];
  std::scoped_lock lock(shard.mutex);
  const auto found = shard.counts.find(pid);
  if (found == shard.counts.end()) {
    return;
  }
  if (--found->second == 0) {
    shard.counts.erase(found);
  }
}

bool TransactionManager::AcquireWriteIntent(
    Transaction& txn, const RowPosition& rp, bool wait,
    std::optional<std::string_view> before) {
  if (fail_stop_.load(std::memory_order_acquire)) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kFailStopped);
    return false;
  }
  // A completed transaction must never install a fresh permanent intent: its
  // PreCommit/Abort short-circuit on IsFinished(), so nothing would ever
  // release the chain and the row would stay blocked forever. assert() in
  // Transaction::AddWriteSet vanishes under NDEBUG, so enforce it here, on the
  // single path every write-intent entry point funnels through.
  if (txn.IsFinished()) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
    return false;
  }
  VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  const bool measure = metrics_enabled_.load(std::memory_order_relaxed);
  const auto wait_start = measure ? std::chrono::steady_clock::now()
                                  : std::chrono::steady_clock::time_point{};
  const DeadlockPolicy policy = GetDeadlockPolicy();
  std::unique_lock lock(shard.mutex);
  if (measure) {
    write_intent_attempts_.fetch_add(1, std::memory_order_relaxed);
    write_intent_mutex_wait_ns_.fetch_add(
        static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - wait_start)
                .count()),
        std::memory_order_relaxed);
  }
  // An already-wounded transaction never makes progress: a deadlock detector
  // (or a Wound-Wait preemption) has marked it for abort. Return false so
  // AddWriteSet fails and the executor unwinds the transaction. Doing this
  // before touching the chain is essential: holding the intent while
  // wounded would block an arbitrary later commit.
  if (txn.IsWounded()) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kWounded);
    return false;
  }
  // Try-lock path: caller (TryAddWriteSet) does not want to wait, regardless
  // of the policy, or the kNoWait policy forbids every wait. Handle it before
  // touching clocks or env flags with a single shard map probe.
  if (!wait || policy == DeadlockPolicy::kNoWait) {
    const auto found = shard.versions.find(rp);
    if (found == shard.versions.end() || !found->second.pending ||
        found->second.pending->owner == txn.ID()) {
      try {
        VersionChain& chain = found != shard.versions.end()
                                  ? found->second
                                  : GetOrCreateVersionChain(shard, rp);
        if (chain.pending) {
          return chain.pending->owner == txn.ID();
        }
        const bool installed_before =
            chain.committed.empty() && before.has_value()
                ? InstallBaseBeforeImageLocked(&chain, before)
                : false;
        chain.pending =
            PendingVersion{.owner = txn.ID(),
                           .owner_thread = std::this_thread::get_id(),
                           .payload = {},
                           .staged = false};
        const bool should_spill =
            installed_before &&
            version_payload_resident_bytes_.load(std::memory_order_relaxed) >
                EffectiveVersionSpillThresholdBytes();
        if (should_spill) {
          lock.unlock();
          try {
            MaybeSpillColdVersionPayloads();
          } catch (const std::bad_alloc&) {  // NOLINT(bugprone-empty-catch)
            // Best-effort spill after intent acquisition; never enter the outer
            // catch block without holding shard.mutex.
          }
        }
        return true;
      } catch (const std::bad_alloc&) {
        if (auto cleanup = shard.versions.find(rp);
            cleanup != shard.versions.end() && !cleanup->second.pending &&
            cleanup->second.committed.empty()) {
          shard.versions.erase(cleanup);
          ForgetVersionChain(rp);
        }
        txn.RecordWriteSetFailure(
            StatusError(StatusCode::kMemoryLimitExceeded,
                        "out of memory acquiring write intent"));
        return false;
      }
    }
    if (measure) {
      write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
    }
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
    return false;
  }
  auto available_for_self = [&] {
    const auto found = shard.versions.find(rp);
    return found == shard.versions.end() || !found->second.pending ||
           found->second.pending->owner == txn.ID();
  };
  auto holder_id = [&]() -> txn_id_t {
    const auto found = shard.versions.find(rp);
    if (found == shard.versions.end() || !found->second.pending) {
      return 0;
    }
    return found->second.pending->owner;
  };
  // Wait-clock state for the loops below, with PROGRESS RESET. A contended
  // hot row legitimately queues several waiters (TPC-C delivery: every
  // transaction in a district deletes the SAME oldest new_order row), and a
  // queued waiter must not hit the escape hatch just because its queue is
  // deep: every HANDOVER of the intent -- the holder we entered on commits or
  // aborts and someone else takes over -- is progress, so both the
  // escape-hatch deadline and the holder-abort grace restart from the
  // handover. A single holder that never moves still trips the hatch exactly
  // as before, which is the latch-cycle protection the limit exists for.
  const auto entry_wait_begin = std::chrono::steady_clock::now();
  auto wait_begin = entry_wait_begin;
  auto intent_wait_deadline = wait_begin + GetWriteIntentWaitLimit();
  // Honor a shorter statement deadline so a timed-out statement does not
  // block for the full write-intent wait limit.
  if (const int64_t sd = txn.StatementDeadlineNs(); sd != 0) {
    const auto stmt_tp =
        std::chrono::steady_clock::time_point(std::chrono::nanoseconds(sd));
    if (stmt_tp < intent_wait_deadline) {
      intent_wait_deadline = stmt_tp;
    }
  }
  txn_id_t observed_holder = holder_id();
  // The holder has been unwinding for kHolderAbortGiveupDelay without
  // finishing: a live abort releases its intents in far less time, so this
  // abort is stuck -- typically on the page latch THIS waiter holds -- and
  // waiting longer only rides the multi-second escape hatch. Anchor the grace
  // window to the holder's actual abort-start timestamp (not wait_begin) so a
  // waiter that already waited >250ms for a live holder does not abandon it the
  // instant it begins a clean abort.
  auto holder_abort_stuck = [&] {
    const int64_t abort_ns = AbortStartedNs(holder_id());
    if (abort_ns == 0) {
      return false;
    }
    const auto abort_tp = std::chrono::steady_clock::time_point(
        std::chrono::nanoseconds(abort_ns));
    return std::chrono::steady_clock::now() - abort_tp >=
           kHolderAbortGiveupDelay;
  };
  // A handover happened since we last looked: restart both clocks.
  // TINYLAMB_INTENT_NO_PROGRESS_RESET=1 restores the entry-time deadline
  // (diagnostic A/B: the escape hatch then counts wall clock from the first
  // wait, aborting deep-but-moving queues).
  const bool progress_reset_disabled = ProgressResetDisabledFromEnv();
  auto check_holder_progress = [&]() -> bool {
    const txn_id_t current = holder_id();
    if (current != observed_holder) {
      observed_holder = current;
      if (policy == DeadlockPolicy::kDeadlockDetect && current != 0 &&
          current != txn.ID()) {
        AddWaitForEdge(txn.ID(), current, rp);
      }
      if (!progress_reset_disabled) {
        wait_begin = std::chrono::steady_clock::now();
        intent_wait_deadline = wait_begin + GetWriteIntentWaitLimit();
        if (const int64_t sd = txn.StatementDeadlineNs(); sd != 0) {
          const auto stmt_tp = std::chrono::steady_clock::time_point(
              std::chrono::nanoseconds(sd));
          if (stmt_tp < intent_wait_deadline) {
            intent_wait_deadline = stmt_tp;
          }
        }
      }
      return true;
    }
    return false;
  };
  // Wait path: apply the configured deadlock policy.
  // Only claim a bounded waiter slot when the intent is actually contended;
  // if all waiter slots are occupied, fail fast to keep server worker pools
  // from starving intent holders' COMMIT/ROLLBACK tasks.
  IntentWaiterSlotGuard waiter_slot(this, !available_for_self());
  if (!available_for_self() && !waiter_slot.Acquired()) {
    if (measure) {
      write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
    }
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
    return false;
  }
  switch (policy) {
    case DeadlockPolicy::kLegacy: {
      // Pre-policy behavior: wait up to 5ms, then give up. Used for
      // benchmarks that do not want victim selection to influence results.
      auto available = [&] {
        const auto found = shard.versions.find(rp);
        return found == shard.versions.end() || !found->second.pending ||
               found->second.pending->owner == txn.ID() || txn.IsWounded();
      };
      if (!available()) {
        if (const Status st = txn.CheckStatementTimeout();
            st != Status::kSuccess) {
          if (measure) {
            write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
          }
          txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kTimeout);
          txn.RecordWriteSetFailure(st);
          return false;
        }
        ShardWaiterGuard waiter_guard(shard);
        if (!shard.write_intent_released.wait_for(
                lock, std::chrono::milliseconds(5), available)) {
          if (measure) {
            write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
          }
          txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kTimeout);
          if (const Status st2 = txn.CheckStatementTimeout();
              st2 != Status::kSuccess) {
            txn.RecordWriteSetFailure(st2);
          }
          return false;
        }
      }
      if (txn.IsWounded()) {
        txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kWounded);
        return false;
      }
      break;
    }
    case DeadlockPolicy::kWaitDie: {
      // If we (the waiter) are younger than the holder, wait-die says we
      // must die.  We never wound a younger holder; we just refuse to wait
      // and let the caller abort us. This bounds wait-queue length to a
      // single older waiter per row and is deadlock-free by construction.
      const txn_id_t current_holder = holder_id();
      if (current_holder != 0 && current_holder != txn.ID() &&
          txn.ID() > current_holder) {
        if (measure) {
          write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
        }
        txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
        return false;
      }
      auto available = [&] {
        if (txn.IsWounded()) {
          return true;
        }
        const auto found = shard.versions.find(rp);
        if (found == shard.versions.end() || !found->second.pending) {
          return true;
        }
        if (found->second.pending->owner == txn.ID()) {
          return true;
        }
        return false;  // Only let the wait continue while the holder is older
                       // (already checked) or gone. Re-check on each wake.
      };
      // Bounded wait: see kWriteIntentPollInterval for why a plain,
      // unbounded wait() could sleep through a cross-shard wound forever.
      txn.DebugSetPhase("intent-wait");
      if (!available()) {
        ShardWaiterGuard waiter_guard(shard);
        while (!available()) {
          if (check_holder_progress() && observed_holder != 0 &&
              observed_holder != txn.ID() && txn.ID() > observed_holder) {
            // A handover installed an older holder while we waited: re-evaluate
            // Wait-Die so a younger waiter never waits on an older holder.
            if (measure) {
              write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
            }
            txn.RecordIntentWaitFailure(
                Transaction::IntentWaitFailure::kConflict);
            txn.DebugSetPhase(nullptr);
            return false;
          }
          // The holder started aborting: its undo walk may need the page
          // latch THIS waiter holds, and its write is about to roll back, so
          // waiting is pointless and possibly a latch cycle. Give up at once.
          // Re-derive the owner: after a release the wait would continue only
          // against a NEW older holder, whose abort we must also catch.
          if (holder_abort_stuck()) {
            RecordHolderAbortGiveup();
            if (measure) {
              write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
            }
            txn.RecordIntentWaitFailure(
                Transaction::IntentWaitFailure::kHolderAborting);
            txn.DebugSetPhase(nullptr);
            return false;
          }
          const auto now = std::chrono::steady_clock::now();
          if (now >= intent_wait_deadline) {
            if (const Status st = txn.CheckStatementTimeout();
                st != Status::kSuccess) {
              txn.RecordWriteSetFailure(st);
              txn.RecordIntentWaitFailure(
                  Transaction::IntentWaitFailure::kTimeout);
              txn.DebugSetPhase(nullptr);
              return false;
            }
            if (!ExtendIntentDeadlineForDurabilityBarrier(
                    entry_wait_begin, &intent_wait_deadline)) {
              // Latch-cycle escape hatch: the holder may be a transaction whose
              // abort walk needs the page latch THIS waiter holds (page ops run
              // exclusively latched). Giving up unwinds us, releases the latch,
              // and lets the holder's AbortVersions make progress.
              RecordIntentWaitTimeout(txn, rp);
              if (measure) {
                write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
              }
              txn.RecordIntentWaitFailure(
                  Transaction::IntentWaitFailure::kTimeout);
              return false;
            }
          }
          if (const int64_t sd = txn.StatementDeadlineNs(); sd != 0) {
            const auto stmt_tp = std::chrono::steady_clock::time_point(
                std::chrono::nanoseconds(sd));
            if (stmt_tp < intent_wait_deadline) {
              intent_wait_deadline = stmt_tp;
            }
          }
          shard.write_intent_released.wait_for(lock, kWriteIntentPollInterval);
        }
      }
      if (txn.IsWounded()) {
        txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kWounded);
        txn.DebugSetPhase(nullptr);
        return false;
      }
      break;
    }
    case DeadlockPolicy::kWoundWait: {
      // Older arriving transaction preempts a younger holder. We mark the
      // younger holder as wounded; the holder's next AcquireWriteIntent will
      // observe the wound and the executor will unwind. This is the classic
      // preemptive scheme and is well-suited to short TPC-C critical
      // sections where the wounded transaction has barely started.
      auto wound_holder = [&](txn_id_t target_holder) {
        if (target_holder == 0 || target_holder == txn.ID() ||
            txn.ID() >= target_holder) {
          return;
        }
        // Find the holder's Transaction* and wound it. The active registry
        // is the only place that holds the live pointer.
        bool wounded = false;
        {
          std::scoped_lock registry_lock(transaction_table_lock);
          auto found = active_transactions_.find(target_holder);
          if (found != active_transactions_.end() && found->second != nullptr) {
            found->second->Wound();
            wounded = true;
          }
        }
        // Nudge active shard waiters after releasing transaction_table_lock.
        if (wounded) {
          for (VersionShard& other : version_shards_) {
            if (other.waiter_count.load(std::memory_order_acquire) > 0) {
              other.write_intent_released.notify_all();
            }
          }
        }
      };
      wound_holder(holder_id());
      auto available = [&] {
        if (txn.IsWounded()) {
          return true;
        }
        const auto found = shard.versions.find(rp);
        if (found == shard.versions.end() || !found->second.pending) {
          return true;
        }
        if (found->second.pending->owner == txn.ID()) {
          return true;
        }
        return false;
      };
      // Bounded wait: see kWriteIntentPollInterval for why a plain,
      // unbounded wait() could sleep through a cross-shard wound forever.
      txn.DebugSetPhase("intent-wait");
      if (!available()) {
        ShardWaiterGuard waiter_guard(shard);
        while (!available()) {
          if (check_holder_progress()) {
            // A handover installed a new holder while we waited: if the new
            // holder is younger than us, wound it too so Wound-Wait stays
            // deadlock-free across handovers.
            wound_holder(observed_holder);
          }
          // Holder aborting: see the kWaitDie branch. The holder id can move
          // while we wait only after the intent is released (which makes
          // available() true), so checking the entry holder is sufficient.
          if (holder_abort_stuck()) {
            RecordHolderAbortGiveup();
            if (measure) {
              write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
            }
            txn.RecordIntentWaitFailure(
                Transaction::IntentWaitFailure::kHolderAborting);
            txn.DebugSetPhase(nullptr);
            return false;
          }
          const auto now = std::chrono::steady_clock::now();
          if (now >= intent_wait_deadline) {
            if (const Status st = txn.CheckStatementTimeout();
                st != Status::kSuccess) {
              txn.RecordWriteSetFailure(st);
              txn.RecordIntentWaitFailure(
                  Transaction::IntentWaitFailure::kTimeout);
              txn.DebugSetPhase(nullptr);
              return false;
            }
            if (!ExtendIntentDeadlineForDurabilityBarrier(
                    entry_wait_begin, &intent_wait_deadline)) {
              // Latch-cycle escape hatch: see the kWaitDie branch.
              RecordIntentWaitTimeout(txn, rp);
              if (measure) {
                write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
              }
              txn.RecordIntentWaitFailure(
                  Transaction::IntentWaitFailure::kTimeout);
              return false;
            }
          }
          if (const int64_t sd = txn.StatementDeadlineNs(); sd != 0) {
            const auto stmt_tp = std::chrono::steady_clock::time_point(
                std::chrono::nanoseconds(sd));
            if (stmt_tp < intent_wait_deadline) {
              intent_wait_deadline = stmt_tp;
            }
          }
          shard.write_intent_released.wait_for(lock, kWriteIntentPollInterval);
        }
      }
      if (txn.IsWounded()) {
        txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kWounded);
        txn.DebugSetPhase(nullptr);
        return false;
      }
      break;
    }
    case DeadlockPolicy::kDeadlockDetect: {
      // Bounded, detector-assisted waiting.  Register a wait-for edge so the
      // background detector can break any cycle it finds. The detector
      // either wounds this transaction (Wound()) or removes the edge when
      // the holder moves on.
      const txn_id_t current_holder = holder_id();
      if (current_holder != 0 && current_holder != txn.ID()) {
        // AddWaitForEdge wakes the detector under the cv mutex; a new edge
        // may have created a cycle.
        AddWaitForEdge(txn.ID(), current_holder, rp);
      }
      auto available = [&] {
        if (txn.IsWounded()) {
          return true;
        }
        const auto found = shard.versions.find(rp);
        if (found == shard.versions.end() || !found->second.pending) {
          return true;
        }
        if (found->second.pending->owner == txn.ID()) {
          return true;
        }
        return false;
      };
      // Bounded wait: see kWriteIntentPollInterval for why a plain,
      // unbounded wait() could sleep through a cross-shard wound forever.
      txn.DebugSetPhase("intent-wait");
      if (!available()) {
        ShardWaiterGuard waiter_guard(shard);
        while (!available()) {
          check_holder_progress();
          // Holder aborting: see the kWaitDie branch. Re-derive the owner so
          // a chain whose intent moved to another pending writer (only after
          // a release we would have observed) still resolves promptly. The
          // wait-for edge registered at entry must go with us: a stale edge
          // would let the detector build cycles out of dead waits.
          if (holder_abort_stuck()) {
            RemoveWaitForEdge(txn.ID());
            RecordHolderAbortGiveup();
            if (measure) {
              write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
            }
            txn.RecordIntentWaitFailure(
                Transaction::IntentWaitFailure::kHolderAborting);
            txn.DebugSetPhase(nullptr);
            return false;
          }
          const auto now = std::chrono::steady_clock::now();
          if (now >= intent_wait_deadline) {
            if (const Status st = txn.CheckStatementTimeout();
                st != Status::kSuccess) {
              RemoveWaitForEdge(txn.ID());
              txn.RecordWriteSetFailure(st);
              txn.RecordIntentWaitFailure(
                  Transaction::IntentWaitFailure::kTimeout);
              txn.DebugSetPhase(nullptr);
              return false;
            }
            if (!ExtendIntentDeadlineForDurabilityBarrier(
                    entry_wait_begin, &intent_wait_deadline)) {
              // Latch-cycle escape hatch: see the kWaitDie branch. The wait-for
              // edge is moot once we give up.
              RemoveWaitForEdge(txn.ID());
              RecordIntentWaitTimeout(txn, rp);
              if (measure) {
                write_intent_conflicts_.fetch_add(1, std::memory_order_relaxed);
              }
              txn.RecordIntentWaitFailure(
                  Transaction::IntentWaitFailure::kTimeout);
              return false;
            }
          }
          if (const int64_t sd = txn.StatementDeadlineNs(); sd != 0) {
            const auto stmt_tp = std::chrono::steady_clock::time_point(
                std::chrono::nanoseconds(sd));
            if (stmt_tp < intent_wait_deadline) {
              intent_wait_deadline = stmt_tp;
            }
          }
          shard.write_intent_released.wait_for(lock, kWriteIntentPollInterval);
        }
      }
      // Whether we got the lock or were wounded, our wait-for edge is moot.
      RemoveWaitForEdge(txn.ID());
      if (txn.IsWounded()) {
        txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kWounded);
        txn.DebugSetPhase(nullptr);
        return false;
      }
      break;
    }
    case DeadlockPolicy::kNoWait:
      // Unreachable: kNoWait takes the try-lock path above.
      break;
  }
  txn.DebugSetPhase(nullptr);
  try {
    VersionChain& chain = GetOrCreateVersionChain(shard, rp);
    if (chain.pending) {
      const bool ours = chain.pending->owner == txn.ID();
      // The write set may have pre-reserved this intent without a
      // before-image (TryAddWriteSet); the actual update now supplies one.
      // Install it so concurrent snapshots keep reading the pre-update value
      // instead of falling back to the (soon overwritten) heap image.
      const bool installed_before =
          (ours && before && chain.committed.empty())
              ? InstallBaseBeforeImageLocked(&chain, before)
              : false;
      const bool should_spill =
          installed_before &&
          version_payload_resident_bytes_.load(std::memory_order_relaxed) >
              EffectiveVersionSpillThresholdBytes();
      if (should_spill) {
        lock.unlock();
        try {
          MaybeSpillColdVersionPayloads();
        } catch (const std::bad_alloc&) {  // NOLINT(bugprone-empty-catch)
          // Best-effort spill after intent acquisition; never enter the outer
          // catch block without holding shard.mutex.
        }
      }
      return ours;
    }
    // Strict write locking: a conflicting writer waits, then evaluates against
    // the latest physical row after reserving its own unstaged intent. This is
    // the TPC-C isolation behavior (T2 waits and completes), not SI's
    // first-updater-wins abort.
    const bool installed_before =
        before && chain.committed.empty()
            ? InstallBaseBeforeImageLocked(&chain, before)
            : false;
    chain.pending = PendingVersion{.owner = txn.ID(),
                                   .owner_thread = std::this_thread::get_id(),
                                   .payload = {},
                                   .staged = false};
    const bool should_spill =
        installed_before &&
        version_payload_resident_bytes_.load(std::memory_order_relaxed) >
            EffectiveVersionSpillThresholdBytes();
    if (should_spill) {
      lock.unlock();
      try {
        MaybeSpillColdVersionPayloads();
      } catch (const std::bad_alloc&) {  // NOLINT(bugprone-empty-catch)
        // Best-effort spill after intent acquisition; never enter the outer
        // catch block without holding shard.mutex.
      }
    }
    return true;
  } catch (const std::bad_alloc&) {
    if (auto found = shard.versions.find(rp); found != shard.versions.end() &&
                                              !found->second.pending &&
                                              found->second.committed.empty()) {
      shard.versions.erase(found);
      ForgetVersionChain(rp);
    }
    txn.RecordWriteSetFailure(
        StatusError(StatusCode::kMemoryLimitExceeded,
                    "out of memory acquiring write intent"));
    return false;
  }
}

bool TransactionManager::HasForeignWriteIntent(const Transaction& txn,
                                               const RowPosition& rp) const {
  // This is a correctness check before a unique-index conflict is accepted.
  // Do not use page_chain_counts_ as a negative fast path here: a chain is
  // inserted into the authoritative map immediately before its count is
  // incremented, so a concurrent reader could observe the new pending intent
  // in neither the map nor the count and incorrectly accept the conflict.
  const VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  std::scoped_lock lock(shard.mutex);
  const auto found = shard.versions.find(rp);
  if (found == shard.versions.end()) {
    return false;
  }
  const auto& pending = found->second.pending;
  if (!pending.has_value()) {
    return false;
  }
  return pending->owner != txn.ID();
}

Status TransactionManager::WaitForRowWriteIntent(Transaction& txn,
                                                 const RowPosition& rp) {
  txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kNone);
  if (fail_stop_.load(std::memory_order_acquire)) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kFailStopped);
    return StatusError(StatusCode::kIOError,
                       "transaction manager is fail-stopped");
  }
  if (txn.IsFinished()) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
    return Status::kConflicts;
  }
  if (txn.IsWounded()) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kWounded);
    return Status::kConflicts;
  }
  if (GetDeadlockPolicy() == DeadlockPolicy::kNoWait) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
    return Status::kConflicts;
  }
  VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  std::unique_lock lock(shard.mutex);
  auto holder_id = [&]() -> txn_id_t {
    const auto found = shard.versions.find(rp);
    if (found == shard.versions.end() || !found->second.pending) {
      return 0;
    }
    return found->second.pending->owner;
  };
  const txn_id_t initial_holder = holder_id();
  if (initial_holder == 0 || initial_holder == txn.ID()) {
    return Status::kSuccess;
  }
  IntentWaiterSlotGuard waiter_slot(this, true);
  if (!waiter_slot.Acquired()) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
    return Status::kConflicts;
  }
  {
    const auto found = shard.versions.find(rp);
    if (found != shard.versions.end() && found->second.pending &&
        found->second.pending->owner_thread == std::this_thread::get_id()) {
      txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
      return Status::kDuplicates;
    }
  }
  auto wound_holder = [&](txn_id_t target_holder) {
    if (target_holder == 0 || target_holder == txn.ID() ||
        txn.ID() >= target_holder) {
      return;
    }
    bool wounded = false;
    {
      std::scoped_lock registry_lock(transaction_table_lock);
      auto found = active_transactions_.find(target_holder);
      if (found != active_transactions_.end() && found->second != nullptr) {
        found->second->Wound();
        wounded = true;
      }
    }
    if (wounded) {
      for (VersionShard& other : version_shards_) {
        if (other.waiter_count.load(std::memory_order_acquire) > 0) {
          other.write_intent_released.notify_all();
        }
      }
    }
  };
  auto evaluate_holder_policy_and_cycle = [&](txn_id_t holder) -> Status {
    if (holder == 0 || holder == txn.ID()) {
      return Status::kSuccess;
    }
    const DeadlockPolicy policy = GetDeadlockPolicy();
    if (policy == DeadlockPolicy::kNoWait) {
      return Status::kConflicts;
    }
    if (policy == DeadlockPolicy::kWaitDie && txn.ID() > holder) {
      return Status::kConflicts;
    }
    if (policy == DeadlockPolicy::kWoundWait && txn.ID() < holder) {
      wound_holder(holder);
    }
    std::scoped_lock graph_lock(wait_for_mu_);
    txn_id_t cursor = holder;
    for (size_t hops = 0; hops <= wait_for_edges_.size() && cursor != 0;
         ++hops) {
      if (cursor == txn.ID()) {
        return Status::kConflicts;
      }
      const auto edge = wait_for_edges_.find(cursor);
      cursor = edge == wait_for_edges_.end() ? 0 : edge->second.holder;
    }
    return Status::kSuccess;
  };
  if (const Status st = evaluate_holder_policy_and_cycle(initial_holder);
      st != Status::kSuccess) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kConflict);
    return st;
  }
  AddWaitForEdge(txn.ID(), initial_holder, rp);
  const auto entry_wait_begin = std::chrono::steady_clock::now();
  auto wait_begin = entry_wait_begin;
  auto intent_wait_deadline = wait_begin + GetWriteIntentWaitLimit();
  if (const int64_t sd = txn.StatementDeadlineNs(); sd != 0) {
    const auto stmt_tp =
        std::chrono::steady_clock::time_point(std::chrono::nanoseconds(sd));
    if (stmt_tp < intent_wait_deadline) {
      intent_wait_deadline = stmt_tp;
    }
  }
  txn_id_t observed_holder = initial_holder;
  auto available = [&] {
    if (txn.IsWounded()) {
      return true;
    }
    const auto found = shard.versions.find(rp);
    if (found == shard.versions.end() || !found->second.pending) {
      return true;
    }
    return found->second.pending->owner == txn.ID();
  };
  const bool progress_reset_disabled = ProgressResetDisabledFromEnv();
  txn.DebugSetPhase("unique-intent-wait");
  if (!available()) {
    ShardWaiterGuard waiter_guard(shard);
    while (!available()) {
      const txn_id_t current = holder_id();
      if (current != observed_holder) {
        observed_holder = current;
        if (current != 0 && current != txn.ID()) {
          if (const Status st = evaluate_holder_policy_and_cycle(current);
              st != Status::kSuccess) {
            RemoveWaitForEdge(txn.ID());
            txn.RecordIntentWaitFailure(
                Transaction::IntentWaitFailure::kConflict);
            txn.DebugSetPhase(nullptr);
            return st;
          }
          AddWaitForEdge(txn.ID(), current, rp);
        }
        if (!progress_reset_disabled) {
          wait_begin = std::chrono::steady_clock::now();
          intent_wait_deadline = wait_begin + GetWriteIntentWaitLimit();
          if (const int64_t sd = txn.StatementDeadlineNs(); sd != 0) {
            const auto stmt_tp = std::chrono::steady_clock::time_point(
                std::chrono::nanoseconds(sd));
            if (stmt_tp < intent_wait_deadline) {
              intent_wait_deadline = stmt_tp;
            }
          }
        }
      }
      // Same latch-cycle escape as the AcquireWriteIntent loops: if the
      // holder has been aborting for the grace delay (measured from when the
      // holder actually started aborting), it is stuck on a latch this waiter
      // holds. Give up now instead of riding the 5s/60s hatch.
      if (const int64_t abort_ns = AbortStartedNs(holder_id()); abort_ns != 0) {
        const auto abort_tp = std::chrono::steady_clock::time_point(
            std::chrono::nanoseconds(abort_ns));
        if (std::chrono::steady_clock::now() - abort_tp >=
            kHolderAbortGiveupDelay) {
          RecordHolderAbortGiveup();
          RemoveWaitForEdge(txn.ID());
          txn.RecordIntentWaitFailure(
              Transaction::IntentWaitFailure::kHolderAborting);
          txn.DebugSetPhase(nullptr);
          return Status::kConflicts;
        }
      }
      const auto now = std::chrono::steady_clock::now();
      if (now >= intent_wait_deadline) {
        if (const Status st = txn.CheckStatementTimeout();
            st != Status::kSuccess) {
          RemoveWaitForEdge(txn.ID());
          txn.DebugSetPhase(nullptr);
          txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kTimeout);
          return st;
        }
        if (!ExtendIntentDeadlineForDurabilityBarrier(entry_wait_begin,
                                                      &intent_wait_deadline)) {
          RemoveWaitForEdge(txn.ID());
          txn.DebugSetPhase(nullptr);
          RecordIntentWaitTimeout(txn, rp);
          txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kTimeout);
          return Status::kConflicts;
        }
      }
      if (const int64_t sd = txn.StatementDeadlineNs(); sd != 0) {
        const auto stmt_tp =
            std::chrono::steady_clock::time_point(std::chrono::nanoseconds(sd));
        if (stmt_tp < intent_wait_deadline) {
          intent_wait_deadline = stmt_tp;
        }
      }
      shard.write_intent_released.wait_for(lock, kWriteIntentPollInterval);
    }
  }
  RemoveWaitForEdge(txn.ID());
  txn.DebugSetPhase(nullptr);
  if (txn.IsWounded()) {
    txn.RecordIntentWaitFailure(Transaction::IntentWaitFailure::kWounded);
    return Status::kConflicts;
  }
  return Status::kSuccess;
}

Status TransactionManager::WaitForWalDurable(lsn_t lsn) {
  if (logger_ == nullptr) {
    return Status::kSuccess;
  }
  DurabilityBarrierGuard guard(*this);
  return logger_->WaitForDurable(lsn);
}

bool TransactionManager::ExtendIntentDeadlineForDurabilityBarrier(
    const std::chrono::steady_clock::time_point wait_begin,
    std::chrono::steady_clock::time_point* deadline) const {
  const bool barrier_in_flight =
      durability_barrier_waits_.load(std::memory_order_acquire) > 0;
  const lsn_t buffered = logger_ == nullptr ? 0 : logger_->BufferedLSN();
  const lsn_t durable = logger_ == nullptr ? 0 : logger_->DurableLSN();
  // A group-commit backlog means producers are outrunning fsyncs: holders
  // between statements stall on their next WAL append or page write-back
  // for as long as the pipeline needs to drain.  One-eighth of the ring
  // buffer is deep enough that only real pressure (not a quiet database)
  // trips it.
  const bool backlog =
      buffered > durable && buffered - durable > (lsn_t{1} << 20);
  if (!barrier_in_flight && !backlog) {
    return false;
  }
  const auto now = std::chrono::steady_clock::now();
  const auto elapsed =
      std::chrono::duration_cast<std::chrono::milliseconds>(now - wait_begin);
  if (elapsed >= kDurabilityIntentWaitFloor) {
    return false;
  }
  const auto extension =
      std::min(GetWriteIntentWaitLimit(), kDurabilityIntentWaitFloor - elapsed);
  *deadline = now + extension;
  return true;
}

void TransactionManager::RecordHolderAbortGiveup() {
  write_intent_holder_abort_giveups_.fetch_add(1, std::memory_order_relaxed);
}

// The escape hatch fired: this waiter held a page latch a blocked holder
// needed for its abort, so only giving up could break the cycle. Every
// occurrence is a multi-second stall, so the gauge matters and the row
// identity is worth a rate-limited log line.
void TransactionManager::RecordIntentWaitTimeout(const Transaction& txn,
                                                 const RowPosition& rp) {
  const uint64_t timeouts =
      write_intent_wait_timeouts_.fetch_add(1, std::memory_order_relaxed) + 1;
  const int64_t now_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count();
  int64_t last = last_intent_timeout_warn_ms_.load(std::memory_order_relaxed);
  if ((last != 0 && now_ms - last < kIntentTimeoutWarnInterval.count()) ||
      !last_intent_timeout_warn_ms_.compare_exchange_strong(
          last, now_ms, std::memory_order_relaxed)) {
    return;
  }
  // Only collect the holder and wait graph for timeouts we will log.
  // Caller holds the row's shard mutex: read the pending owner without
  // re-locking (std::mutex is not recursive; re-locking here deadlocked a
  // benchmark worker inside the very wait loop this hook reports).
  std::string holder_state = "no-pending";
  {
    VersionShard& shard = version_shards_[VersionShardIndex(rp)];
    const auto found = shard.versions.find(rp);
    if (found != shard.versions.end()) {
      std::optional<PendingVersion>& pending = found->second.pending;
      if (pending.has_value()) {
        const txn_id_t holder = pending->owner;
        holder_state = "holder=" + std::to_string(holder);
        std::scoped_lock registry_lock(transaction_table_lock);
        const auto active = active_transactions_.find(holder);
        if (active == active_transactions_.end()) {
          holder_state += " NOT-IN-REGISTRY";
        } else if (active->second != nullptr) {
          holder_state += std::string(" status=") +
                          (active->second->IsAbortStarted() ? "aborting"
                           : active->second->IsFinished()   ? "finished"
                                                            : "running");
          if (const char* phase = active->second->debug_phase_.load(
                  std::memory_order_relaxed)) {
            holder_state += std::string(" phase=") + phase;
          }
          holder_state +=
              " tid=" + std::to_string(active->second->debug_tid_.load(
                            std::memory_order_relaxed));
        }
      }
    }
  }
  {
    std::scoped_lock graph_lock(wait_for_mu_);
    holder_state += " waits-for{";
    for (const auto& [waiter, edge] : wait_for_edges_) {
      holder_state +=
          std::to_string(waiter) + "->" + std::to_string(edge.holder) + " ";
    }
    holder_state += "}";
  }
  holder_state += " " + DebugDumpAllIndexReservations(txn.ID());
  LOG(WARN) << "write-intent wait timed out after "
            << GetWriteIntentWaitLimit().count() << " ms: txn " << txn.ID()
            << " gave up on row {" << rp.page_id << "," << rp.slot
            << "} (the holder could not make progress; usually a page-latch "
               "cycle only an abort can break). total timeouts: "
            << timeouts << " " << holder_state;
}

bool TransactionManager::SnapshotSeesRow(const Transaction& txn,
                                         const RowPosition& rp) const {
  VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  std::scoped_lock lock(shard.mutex);
  const auto found = shard.versions.find(rp);
  if (found == shard.versions.end()) {
    return false;
  }
  const VersionChain& chain = found->second;
  // An own staged write already supersedes whatever the snapshot would
  // see at this position (e.g. a delete staged by this transaction makes
  // reusing the slot an in-place replace, not a masked version).  An
  // unstaged pending is the intent RowPage::Insert just reserved while
  // probing the hole; it must not suppress the committed-history check.
  if (chain.pending && chain.pending->owner == txn.ID() &&
      chain.pending->staged) {
    return false;
  }
  for (const auto& version : std::ranges::reverse_view(chain.committed)) {
    if (version.begin_ts <= txn.SnapshotTimestamp() &&
        txn.SnapshotTimestamp() < version.end_ts) {
      return version.payload.has_value;
    }
  }
  return false;
}

bool TransactionManager::ReleaseWriteIntent(Transaction& txn,
                                            const RowPosition& rp) {
  VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  bool notify_waiters = false;
  std::shared_ptr<const SpilledVersionSegment> dropped_segment;
  {
    std::scoped_lock lock(shard.mutex);
    const auto found = shard.versions.find(rp);
    if (found != shard.versions.end()) {
      VersionChain& chain = found->second;
      if (!chain.pending || chain.pending->owner != txn.ID() ||
          chain.pending->staged) {
        return false;
      }
      ReleaseVersionPayloadBytes(chain.pending->payload.InlineBytes());
      dropped_segment = std::move(chain.pending->payload.spilled_segment);
      chain.pending.reset();
      notify_waiters = shard.waiter_count.load(std::memory_order_relaxed) > 0;
      if (chain.committed.empty()) {
        shard.versions.erase(found);
        ForgetVersionChain(rp);
      }
    }
  }
  dropped_segment.reset();
  if (notify_waiters) {
    shard.write_intent_released.notify_all();
  }
  txn.write_set_.erase(rp);
  return true;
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
        std::string desc = "null";
        if (v.payload.has_value) {
          desc =
              v.payload.spilled
                  ? ("spilled:" + std::to_string(v.payload.spill_length) + "B")
                  : ("row:" + std::to_string(v.payload.inline_data.size()) +
                     "B");
        }
        out += "{" + std::to_string(v.begin_ts) + "," +
               std::to_string(v.end_ts) + "," + desc + "}";
      }
      out += "]";
      if (chain.pending) {
        const char* pdesc =
            !chain.pending->payload.has_value
                ? "/null"
                : (chain.pending->payload.spilled ? "/spilled" : "/row");
        out += " pending=txn" + std::to_string(chain.pending->owner) +
               (chain.pending->staged ? "/staged" : "/unstaged") + pdesc;
      }
      out += "\n";
    }
  }
  return out;
}

TransactionRuntimeStats TransactionManager::RuntimeStats() const {
  uint64_t chains = 0;
  for (const auto& slot : page_chain_counts_) {
    chains += static_cast<uint64_t>(slot.value.load(std::memory_order_relaxed));
  }
  size_t active = 0;
  uint64_t oldest_snapshot = 0;
  bool has_snapshot = false;
  {
    std::scoped_lock lk(transaction_table_lock);
    active = active_transactions_.size();
    for (const auto& [id, snapshot] : active_snapshots_) {
      if (!has_snapshot || snapshot < oldest_snapshot) {
        oldest_snapshot = snapshot;
        has_snapshot = true;
      }
    }
  }
  // A TransactionManager can run without a logger (e.g. WAL-less setups or
  // partially initialized instances), so metric reads must not dereference a
  // null logger_. Report zero WAL stats in that case. This is intentionally
  // different from WireDurabilityWaiter, which requires a logger: metrics are
  // observational and must stay callable, while the durability path fails
  // closed. Operators distinguish "no WAL configured" from "WAL stalled" by
  // the manager's construction config, not by these zero gauges alone.
  const Logger::SyncStats sync =
      logger_ == nullptr ? Logger::SyncStats{.count = 0, .nanoseconds = 0}
                         : logger_->GetSyncStats();
  const lsn_t buffered_lsn = logger_ == nullptr ? 0 : logger_->BufferedLSN();
  const lsn_t durable_lsn = logger_ == nullptr ? 0 : logger_->DurableLSN();
  return {
      .wal_sync_count = sync.count,
      .wal_sync_ns = sync.nanoseconds,
      .wal_buffered_bytes = buffered_lsn,
      .wal_durable_bytes = durable_lsn,
      .wal_wait_count = wal_wait_count_.load(std::memory_order_relaxed),
      .wal_wait_ns = wal_wait_ns_.load(std::memory_order_relaxed),
      .write_intent_attempts =
          write_intent_attempts_.load(std::memory_order_relaxed),
      .write_intent_conflicts =
          write_intent_conflicts_.load(std::memory_order_relaxed),
      .write_intent_wait_timeouts =
          write_intent_wait_timeouts_.load(std::memory_order_relaxed),
      .write_intent_holder_abort_giveups =
          write_intent_holder_abort_giveups_.load(std::memory_order_relaxed),
      .write_intent_mutex_wait_ns =
          write_intent_mutex_wait_ns_.load(std::memory_order_relaxed),
      .commit_shard_mutex_wait_ns =
          commit_shard_mutex_wait_ns_.load(std::memory_order_relaxed),
      .active_transactions = static_cast<uint64_t>(active),
      .version_chains = chains,
      .oldest_snapshot_ts = oldest_snapshot,
      .current_commit_ts = commit_timestamp_.load(std::memory_order_relaxed),
      .index_undo_reserved_pages = [&] {
        size_t pages = 0;
        for (const IndexReservationShard& shard : index_reservations_) {
          std::scoped_lock lock(shard.mutex);
          pages += shard.bytes.size();
        }
        return pages;
      }(),
      .index_gate_contended_acquires =
          index_gate_contended_acquires_.load(std::memory_order_relaxed),
      .index_gate_wait_ns = index_gate_wait_ns_.load(std::memory_order_relaxed),
      .index_gate_long_waits =
          index_gate_long_waits_.load(std::memory_order_relaxed),
      .table_tail_wait_count =
          page_manager_ == nullptr ? 0 : page_manager_->TailWaitCount(),
      .table_tail_wait_ns =
          page_manager_ == nullptr ? 0 : page_manager_->TailWaitNs(),
      .index_only_visible_serves =
          index_only_visible_serves_.load(std::memory_order_relaxed),
      .index_scan_prefetch_pages =
          index_scan_prefetch_pages_.load(std::memory_order_relaxed),
      .wal_reread_activations =
          wal_reread_activations_.load(std::memory_order_relaxed),
      .wal_reread_bytes = wal_reread_bytes_.load(std::memory_order_relaxed),
      .write_set_spills = write_set_spills_.load(std::memory_order_relaxed),
      .write_set_spilled_bytes =
          write_set_spilled_bytes_.load(std::memory_order_relaxed),
      .version_spills = version_spills_.load(std::memory_order_relaxed),
      .version_spill_bytes =
          version_spill_bytes_.load(std::memory_order_relaxed),
      .version_payload_resident_bytes =
          version_payload_resident_bytes_.load(std::memory_order_relaxed),
  };
}

StatusOr<std::optional<std::string>> TransactionManager::ReadVersion(
    const Transaction& txn, const RowPosition& rp,
    std::optional<std::string_view> physical, bool resolve_head) const {
  if (fail_stop_.load(std::memory_order_acquire)) {
    return StatusError(StatusCode::kIOError,
                       "transaction manager is fail-stopped");
  }
  // Read-only transactions may serve the pinned physical image when their
  // page shard is chain-free. Read-write transactions always inspect the
  // authoritative row chain so a concurrent worker cannot miss the owner's
  // just-published pending version during the map/count update window.
  if (txn.IsReadOnly() && physical &&
      page_chain_counts_[PageChainShardIndex(rp.page_id)].value.load(
          std::memory_order_acquire) == 0) {
    return std::optional<std::string>();
  }
  struct SpilledReadRequest {
    bool active{false};
    std::shared_ptr<const SpilledVersionSegment> segment;
    uint64_t offset{0};
    uint32_t length{0};
    uint32_t crc32{0};
  };
  auto resolve_payload = [](const VersionPayload& payload,
                            std::unique_lock<std::mutex>* lock,
                            SpilledReadRequest* spilled_req)
      -> StatusOr<std::optional<std::string>> {
    if (!payload.has_value) {
      return Status::kNotExists;
    }
    if (!payload.spilled) {
      try {
        return std::optional<std::string>(payload.inline_data);
      } catch (const std::bad_alloc&) {
        return Status::kMemoryLimitExceeded;
      }
    }
    spilled_req->active = true;
    spilled_req->segment = payload.spilled_segment;
    spilled_req->offset = payload.spill_offset;
    spilled_req->length = payload.spill_length;
    spilled_req->crc32 = payload.spill_crc32;
    lock->unlock();
    return std::optional<std::string>();
  };

  SpilledReadRequest spilled_req;
  {
    VersionShard& shard = version_shards_[VersionShardIndex(rp)];
    std::unique_lock<std::mutex> lock(shard.mutex);
    const auto found = shard.versions.find(rp);
    if (found == shard.versions.end()) {
      if (!physical) {
        return Status::kNotExists;
      }
      // nullopt = the latched page image is the authoritative version; the
      // caller may serve a view of it instead of copying the row body per
      // read (a full scan of chain-bearing pages otherwise pays one string
      // allocation + copy per row for a value equal to the image it holds).
      return std::optional<std::string>();
    }
    const VersionChain& chain = found->second;
    if (chain.pending && chain.pending->owner == txn.ID() &&
        chain.pending->staged) {
      auto res = resolve_payload(chain.pending->payload, &lock, &spilled_req);
      if (!spilled_req.active) {
        return res;
      }
    } else if (chain.committed.empty()) {
      // An empty committed list means the chain carries no snapshot-relevant
      // version: fall back to the authoritative physical heap image.
      if (!physical) {
        return Status::kNotExists;
      }
      return std::optional<std::string>();
    } else if (resolve_head && chain.pending &&
               chain.pending->owner == txn.ID()) {
      const CommittedVersion& latest = chain.committed.back();
      // D4 (docs/design.md): a writer reading a predecessor's committed
      // result depends on that commit's durability.
      if (latest.commit_lsn != 0) {
        txn.RecordDurabilityDependence(latest.commit_lsn);
      }
      auto res = resolve_payload(latest.payload, &lock, &spilled_req);
      if (!spilled_req.active) {
        return res;
      }
    } else {
      bool matched = false;
      StatusOr<std::optional<std::string>> matched_res = Status::kNotExists;
      for (const auto& version : std::ranges::reverse_view(chain.committed)) {
        if (version.begin_ts <= txn.SnapshotTimestamp() &&
            txn.SnapshotTimestamp() < version.end_ts) {
          if (version.commit_lsn != 0) {
            txn.RecordDurabilityDependence(version.commit_lsn);
          }
          matched_res = resolve_payload(version.payload, &lock, &spilled_req);
          matched = true;
          break;
        }
      }
      if (!matched) {
        return Status::kNotExists;
      }
      if (!spilled_req.active) {
        return matched_res;
      }
    }
  }
  return ReadSpilledVersionPayload(spilled_req.segment, spilled_req.offset,
                                   spilled_req.length, spilled_req.crc32);
}

StatusOr<std::optional<std::string>> TransactionManager::ReadLatestVersion(
    const Transaction& txn, const RowPosition& rp,
    std::optional<std::string_view> physical) const {
  if (fail_stop_.load(std::memory_order_acquire)) {
    return StatusError(StatusCode::kIOError,
                       "transaction manager is fail-stopped");
  }
  if (txn.IsReadOnly() && physical &&
      page_chain_counts_[PageChainShardIndex(rp.page_id)].value.load(
          std::memory_order_acquire) == 0) {
    return std::optional<std::string>();
  }
  std::shared_ptr<const SpilledVersionSegment> spilled_seg;
  uint64_t spill_offset = 0;
  uint32_t spill_length = 0;
  uint32_t spill_crc32 = 0;
  {
    VersionShard& shard = version_shards_[VersionShardIndex(rp)];
    std::unique_lock<std::mutex> lock(shard.mutex);
    const auto found = shard.versions.find(rp);
    if (found == shard.versions.end()) {
      if (!physical) {
        return Status::kNotExists;
      }
      return std::optional<std::string>();
    }
    const VersionChain& chain = found->second;
    const VersionPayload* selected = nullptr;
    if (chain.pending && chain.pending->owner == txn.ID() &&
        chain.pending->staged) {
      selected = &chain.pending->payload;
    } else if (!chain.committed.empty()) {
      const CommittedVersion& latest = chain.committed.back();
      if (latest.commit_lsn != 0) {
        txn.RecordDurabilityDependence(latest.commit_lsn);
      }
      selected = &latest.payload;
    } else {
      if (!physical) {
        return Status::kNotExists;
      }
      return std::optional<std::string>();
    }
    if (!selected->has_value) {
      return Status::kNotExists;
    }
    if (!selected->spilled) {
      try {
        return std::optional<std::string>(selected->inline_data);
      } catch (const std::bad_alloc&) {
        return Status::kMemoryLimitExceeded;
      }
    }
    spilled_seg = selected->spilled_segment;
    spill_offset = selected->spill_offset;
    spill_length = selected->spill_length;
    spill_crc32 = selected->spill_crc32;
  }
  return ReadSpilledVersionPayload(spilled_seg, spill_offset, spill_length,
                                   spill_crc32);
}

bool TransactionManager::HasVersionChain(const RowPosition& rp) const {
  // Read fast path: page_chain_counts_ is maintained at every chain
  // create/erase under the same shard mutex, so a zero count proves this row
  // has no version chain without the shard mutex + map probe. Read-mostly
  // scans pay one acquire load; a nonzero count (or a count racing a
  // concurrent create/erase) falls back to the authoritative shard map.
  // Deliberately NO per-page-map shortcut here: rows of a chain-bearing
  // page would pay an extra mutex acquisition per read on top of the
  // authoritative probe below. The per-page answer is asked once per page
  // by the scan's PhysicalReadEligible (HasPageVersionChains), which is
  // where the exact map pays off.
  if (page_chain_counts_[PageChainShardIndex(rp.page_id)].value.load(
          std::memory_order_acquire) == 0) {
    return false;
  }
  const VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  std::scoped_lock lock(shard.mutex);
  return shard.versions.contains(rp);
}

bool TransactionManager::HasPageVersionChains(page_id_t pid) const {
  if (fail_stop_.load(std::memory_order_acquire)) {
    // When fail-stopped, physical pages may contain un-undone dirty bytes;
    // disable read-only physical fast paths so readers stay on MVCC paths.
    return true;
  }
  const size_t chain_shard_index = PageChainShardIndex(pid);
  if (page_chain_counts_[chain_shard_index].value.load(
          std::memory_order_acquire) == 0) {
    return false;
  }
  const PageChainShard& shard = page_chain_shards_[chain_shard_index];
  // The atomic read above is not a lock. This leaf shard mutex is taken alone
  // (docs/lock_order.md 6a); no table/shard lock is nested here.
  std::scoped_lock lock(shard.mutex);
  return shard.counts.contains(pid);
}

void TransactionManager::VisitLiveVersionImages(
    const std::function<void(std::string_view)>& visitor) const {
  if (!visitor) {
    return;
  }
  struct SpilledPayloadRef {
    std::shared_ptr<const SpilledVersionSegment> segment;
    uint64_t offset{0};
    uint32_t length{0};
    uint32_t crc32{0};
  };
  std::vector<std::string> inline_images;
  std::vector<SpilledPayloadRef> spilled_refs;
  auto collect_payload = [&](const VersionPayload& payload) {
    if (!payload.has_value) {
      return;
    }
    if (!payload.spilled) {
      if (!payload.inline_data.empty()) {
        inline_images.push_back(payload.inline_data);
      }
      return;
    }
    if (payload.spilled_segment != nullptr && payload.spill_length > 0) {
      spilled_refs.push_back({payload.spilled_segment, payload.spill_offset,
                              payload.spill_length, payload.spill_crc32});
    }
  };
  for (const VersionShard& shard : version_shards_) {
    inline_images.clear();
    spilled_refs.clear();
    {
      std::scoped_lock lock(shard.mutex);
      for (const auto& [rp, chain] : shard.versions) {
        (void)rp;
        for (const CommittedVersion& version : chain.committed) {
          collect_payload(version.payload);
        }
        if (chain.pending && chain.pending->staged) {
          collect_payload(chain.pending->payload);
        }
      }
    }
    for (const std::string& img : inline_images) {
      visitor(img);
    }
    for (const SpilledPayloadRef& ref : spilled_refs) {
      StatusOr<std::optional<std::string>> loaded = ReadSpilledVersionPayload(
          ref.segment, ref.offset, ref.length, ref.crc32);
      if (loaded.HasValue()) {
        const auto& image = loaded.Value();
        if (image.has_value() && !image->empty()) {
          visitor(*image);
        }
      } else {
        LOG(WARN) << "VisitLiveVersionImages: failed to read spilled version "
                     "payload: "
                  << loaded.GetStatus().GetMessage();
      }
    }
  }
}

void TransactionManager::InvalidatePageVersions(page_id_t pid,
                                                Transaction* reclaimer) {
  for (VersionShard& shard : version_shards_) {
    bool notify_waiters = false;
    std::vector<std::shared_ptr<const SpilledVersionSegment>> deferred_drops;
    {
      std::scoped_lock lock(shard.mutex);
      bool erased = false;
      for (auto it = shard.versions.begin(); it != shard.versions.end();) {
        if (it->first.page_id == pid) {
          ReleaseChainPayloadBytes(it->second);
          CollectChainSpilledSegments(&it->second, &deferred_drops);
          const RowPosition erased_rp = it->first;
          it = shard.versions.erase(it);
          ForgetVersionChain(erased_rp);
          erased = true;
        } else {
          ++it;
        }
      }
      // A waiter parked on a recycled page's write intent must re-evaluate:
      // its chain is gone, so acquisition now succeeds.
      notify_waiters =
          erased && shard.waiter_count.load(std::memory_order_relaxed) > 0;
    }
    deferred_drops.clear();
    if (notify_waiters) {
      shard.write_intent_released.notify_all();
    }
  }
  // Each version shard's mutex is released at the end of its loop iteration;
  // only the registry lock is held here. No nested acquisition, so no ABBA
  // inversion with the table-lock -> chain_mu_ path (docs/lock_order.md 6/8).
  {
    std::scoped_lock registry_lock(transaction_table_lock);
    for (const auto& [id, txn] : active_transactions_) {
      if (txn != nullptr) {
        txn->InvalidateVersionReadCache();
      }
    }
  }
  if (reclaimer != nullptr) {
    // The reclaimer may hold write intents acquired against the dead
    // incarnation (e.g. INSERT ... DROP ... CREATE in one transaction).
    // Erasing the chains above removed the reservations these entries
    // describe; leaving them in the write set would let a later write on
    // the new incarnation skip AcquireWriteIntent and reach
    // RegisterVersionWrite with no pending intent.
    reclaimer->write_set_.erase_if(
        [pid](const RowPosition& rp) { return rp.page_id == pid; });
  }
}

void TransactionManager::CommitRecycledPageAllocation(Transaction& txn,
                                                      page_id_t pid) {
  for (VersionShard& shard : version_shards_) {
    bool notify_waiters = false;
    std::vector<std::shared_ptr<const SpilledVersionSegment>> deferred_drops;
    {
      std::scoped_lock lock(shard.mutex);
      bool erased = false;
      for (auto it = shard.versions.begin(); it != shard.versions.end();) {
        if (it->first.page_id != pid) {
          ++it;
          continue;
        }
        if (it->second.pending && it->second.pending->owner == txn.ID()) {
          for (CommittedVersion& v : it->second.committed) {
            ReleaseVersionPayloadBytes(v.payload.InlineBytes());
            CollectVersionSpilledSegment(&v.payload, &deferred_drops);
          }
          it->second.committed.clear();
          ++it;
          continue;
        }
        ReleaseChainPayloadBytes(it->second);
        CollectChainSpilledSegments(&it->second, &deferred_drops);
        const RowPosition erased_rp = it->first;
        it = shard.versions.erase(it);
        ForgetVersionChain(erased_rp);
        erased = true;
      }
      notify_waiters =
          erased && shard.waiter_count.load(std::memory_order_relaxed) > 0;
    }
    deferred_drops.clear();
    if (notify_waiters) {
      shard.write_intent_released.notify_all();
    }
  }
  // Shard locks above are per-iteration and already released; taking the
  // registry lock afterwards is sequential, not nested, so the two locks
  // cannot form an acquisition cycle (docs/lock_order.md 6/8).
  std::scoped_lock registry_lock(transaction_table_lock);
  for (const auto& [id, active] : active_transactions_) {
    if (active != nullptr) {
      active->InvalidateVersionReadCache();
    }
  }
}

bool TransactionManager::IsActive(txn_id_t id) const {
  // Registry-only query: this is the sole lock acquired here, so the nearby
  // shard locks in other functions cannot form an ABBA pair with it.
  std::scoped_lock lk(transaction_table_lock);
  return active_transactions_.contains(id);
}

bool TransactionManager::HasOtherCatalogDirtyTransactions(txn_id_t self) const {
  std::scoped_lock lk(transaction_table_lock);
  return std::ranges::any_of(active_transactions_, [self](const auto& entry) {
    const auto& [id, txn] = entry;
    return id != self && txn != nullptr && txn->IsCatalogDirty();
  });
}

bool TransactionManager::IsRunningUncommitted(txn_id_t id) const {
  if (id == 0) {
    return false;
  }
  std::scoped_lock lk(transaction_table_lock);
  const auto found = active_transactions_.find(id);
  return found != active_transactions_.end() && found->second != nullptr &&
         found->second->status_.load(std::memory_order_acquire) !=
             TransactionStatus::kCommitted;
}

bool TransactionManager::IsAborting(txn_id_t id) const {
  return AbortStartedNs(id) != 0;
}

int64_t TransactionManager::AbortStartedNs(txn_id_t id) const {
  if (id == 0) {
    return 0;
  }
  // The registry lookup under the table lock pins the find: a transaction
  // cannot finish (and be erased) between the find and the timestamp read, so
  // dereferencing the pointer here is safe without any other coordination.
  std::scoped_lock lk(transaction_table_lock);
  const auto found = active_transactions_.find(id);
  return found != active_transactions_.end() && found->second != nullptr
             ? found->second->AbortStartedNs()
             : 0;
}

Status TransactionManager::RegisterVersionWrite(
    Transaction& txn, const RowPosition& rp,
    std::optional<std::string_view> before,
    std::optional<std::string_view> after) {
  std::optional<std::string> before_copy;
  std::optional<std::string> after_copy;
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
  std::shared_ptr<const SpilledVersionSegment> displaced_segment;
  {
    VersionShard& shard = version_shards_[VersionShardIndex(rp)];
    std::scoped_lock lock(shard.mutex);
    VersionChain* chain_ptr = nullptr;
    try {
      chain_ptr = &GetOrCreateVersionChain(shard, rp);
    } catch (...) {
      return StatusFromCurrentException(
          "failed to allocate MVCC version chain");
    }
    VersionChain& chain = *chain_ptr;
    if (chain.committed.empty()) {
      CommittedVersion base;
      base.begin_ts = 0;
      base.end_ts = std::numeric_limits<uint64_t>::max();
      AssignInlinePayload(&base.payload, std::move(before_copy));
      try {
        chain.committed.push_back(std::move(base));
      } catch (...) {
        AssignInlinePayload(&base.payload, std::nullopt);
        return StatusFromCurrentException(
            "failed to append MVCC base committed version");
      }
    }
    // AddWriteSet reserves the pending slot before the physical image changes.
    // Reaching this function without that reservation is an invariant breach.
    if (!chain.pending.has_value()) {
      LOG(ERROR) << "RegisterVersionWrite without reserved write intent";
      // Fail closed instead of relying on an assert() that disappears in
      // NDEBUG builds: continuing without the reservation would let a later
      // publication skip AcquireWriteIntent.
      fail_stop_.store(true, std::memory_order_release);
      return SafeStatusError(
          StatusCode::kCorrupt,
          "RegisterVersionWrite without reserved write intent");
    }
    if (chain.pending->owner != txn.ID()) {
      LOG(ERROR) << "RegisterVersionWrite intent owner mismatch";
      fail_stop_.store(true, std::memory_order_release);
      return SafeStatusError(StatusCode::kCorrupt,
                             "RegisterVersionWrite intent owner mismatch");
    }
    AssignInlinePayload(&chain.pending->payload, std::move(after_copy),
                        &displaced_segment);
    chain.pending->staged = true;
    should_spill =
        version_payload_resident_bytes_.load(std::memory_order_relaxed) >
        EffectiveVersionSpillThresholdBytes();
  }
  if (should_spill) {
    MaybeSpillColdVersionPayloads();
  }
  return Status::kSuccess;
}

void TransactionManager::MarkPendingIndexMutation(page_id_t index_root) {
  const size_t shard = IndexMutationShardIndex(index_root);
  index_mutation_shards_[shard].pending.fetch_add(1, std::memory_order_release);
  pending_index_mutation_count_.fetch_add(1, std::memory_order_release);
}

void TransactionManager::TrackIndexKeyMutation(txn_id_t owner,
                                               page_id_t index_root,
                                               std::string_view key) {
  if (!index_key_tracking_complete_.load(std::memory_order_acquire)) {
    return;
  }
  IndexKeyHistory& history =
      index_key_history_[IndexMutationShardIndex(index_root)];
  if (!history.precise) {
    return;
  }
  try {
    constexpr size_t kMaxPendingOwners = 128;
    constexpr size_t kMaxPendingKeys = 512;
    constexpr size_t kMaxPendingBytes = size_t{64} * 1024;
    auto pending =
        std::find_if(history.pending.begin(), history.pending.end(),
                     [&](const PendingIndexKeys& p) {
                       return p.owner == owner && p.root == index_root;
                     });
    if (pending != history.pending.end() &&
        std::find(pending->keys.begin(), pending->keys.end(), key) !=
            pending->keys.end()) {
      return;
    }
    if (key.empty() || key.size() > kMaxPendingBytes - history.pending_bytes ||
        history.pending_keys >= kMaxPendingKeys ||
        (pending == history.pending.end() &&
         history.pending.size() >= kMaxPendingOwners)) {
      history.Disable(ForgetThroughTsForDisable());
      return;
    }
    if (pending == history.pending.end()) {
      history.pending.push_back({owner, index_root, {}});
      pending = std::prev(history.pending.end());
    }
    pending->keys.emplace_back(key);
    history.pending_bytes += key.size();
    ++history.pending_keys;
  } catch (const std::bad_alloc&) {
    history.Disable(ForgetThroughTsForDisable());
  }
}

void TransactionManager::FinishIndexKeyChanges(
    txn_id_t owner, page_id_t index_root, std::optional<uint64_t> commit_ts) {
  IndexKeyHistory& history =
      index_key_history_[IndexMutationShardIndex(index_root)];
  if (!history.precise) {
    return;
  }
  try {
    auto pending =
        std::find_if(history.pending.begin(), history.pending.end(),
                     [&](const PendingIndexKeys& p) {
                       return p.owner == owner && p.root == index_root;
                     });
    if (pending == history.pending.end()) {
      // Unknown-key callers already revoke manager-wide precision. A missing
      // registration from any other path must also remain conservative.
      history.Disable(ForgetThroughTsForDisable());
      return;
    }
    constexpr size_t kMaxHistoryKeys = 512;
    constexpr size_t kMaxHistoryBytes = size_t{64} * 1024;
    for (std::string& key : pending->keys) {
      history.pending_bytes -= key.size();
      --history.pending_keys;
      if (commit_ts) {
        history.history_bytes += key.size();
        history.committed.push_back({index_root, *commit_ts, std::move(key)});
        while (history.committed.size() > kMaxHistoryKeys ||
               history.history_bytes > kMaxHistoryBytes) {
          const auto& old = history.committed.front();
          history.forgotten_through_ts =
              std::max(history.forgotten_through_ts, old.commit_ts);
          history.history_bytes -= old.key.size();
          history.committed.pop_front();
        }
      }
    }
    history.pending.erase(pending);
  } catch (const std::bad_alloc&) {
    // Version publication may already have released write intents. Optional
    // precision must never turn that irreversible commit into a failure.
    history.Disable(ForgetThroughTsForDisable());
  }
}

std::optional<std::vector<std::string>>
TransactionManager::IndexKeyChangesSinceSnapshot(
    const Transaction& txn, page_id_t index_root,
    const IndexReadGuard& guard) const {
  const size_t shard = IndexMutationShardIndex(index_root);
  if (!guard.HoldsLock() ||
      guard.tracked_mutex_ != &index_gates_[shard].value ||
      !index_key_tracking_complete_.load(std::memory_order_acquire)) {
    return std::nullopt;
  }
  const IndexKeyHistory& history = index_key_history_[shard];
  if (!history.precise ||
      txn.SnapshotTimestamp() < history.forgotten_through_ts ||
      index_mutation_shards_[shard].pending.load(std::memory_order_acquire) !=
          history.pending.size()) {
    return std::nullopt;
  }
  try {
    std::vector<std::string> keys;
    keys.reserve(history.pending.size());
    for (const auto& pending : history.pending) {
      if (pending.root == index_root) {
        keys.insert(keys.end(), pending.keys.begin(), pending.keys.end());
      }
    }
    for (const auto& committed : history.committed) {
      if (committed.root == index_root &&
          txn.SnapshotTimestamp() < committed.commit_ts) {
        keys.push_back(committed.key);
      }
    }
    return keys;
  } catch (const std::bad_alloc&) {
    return std::nullopt;
  }
}

void TransactionManager::ReleasePendingIndexMutation(size_t shard) {
  std::atomic<uint64_t>& pending = index_mutation_shards_[shard].pending;
  uint64_t current = pending.load(std::memory_order_acquire);
  while (current != 0 && !pending.compare_exchange_weak(
                             current, current - 1, std::memory_order_acq_rel,
                             std::memory_order_acquire)) {
  }
  if (current != 0) {
    pending_index_mutation_count_.fetch_sub(1, std::memory_order_acq_rel);
  }
}

void TransactionManager::CommitIndexMutations(Transaction& txn,
                                              uint64_t commit_ts) {
  for (const page_id_t root : txn.mutated_index_roots_) {
    const size_t shard = IndexMutationShardIndex(root);
    std::unique_lock<std::shared_mutex> lock(index_gates_[shard].value);
    FinishIndexKeyChanges(txn.ID(), root, commit_ts);
    std::atomic<uint64_t>& latest = index_mutation_shards_[shard].max_ts;
    uint64_t observed = latest.load(std::memory_order_relaxed);
    while (observed < commit_ts &&
           !latest.compare_exchange_weak(observed, commit_ts,
                                         std::memory_order_release,
                                         std::memory_order_relaxed)) {
    }
    ReleasePendingIndexMutation(shard);
  }
  txn.mutated_index_roots_.clear();
}

void TransactionManager::ClearPendingIndexMutations(Transaction& txn) {
  for (const page_id_t root : txn.mutated_index_roots_) {
    const size_t shard = IndexMutationShardIndex(root);
    std::unique_lock<std::shared_mutex> lock(index_gates_[shard].value);
    FinishIndexKeyChanges(txn.ID(), root, std::nullopt);
    ReleasePendingIndexMutation(shard);
  }
  txn.mutated_index_roots_.clear();
}

bool TransactionManager::IndexKeysMayBeStale(const Transaction& txn) const {
  return pending_index_mutation_count_.load(std::memory_order_acquire) != 0 ||
         txn.SnapshotTimestamp() <
             max_committed_begin_ts_.load(std::memory_order_acquire);
}

bool TransactionManager::IndexKeysMayBeStale(const Transaction& txn,
                                             page_id_t index_root) const {
  const size_t shard = IndexMutationShardIndex(index_root);
  return index_mutation_shards_[shard].pending.load(
             std::memory_order_acquire) != 0 ||
         txn.SnapshotTimestamp() < index_mutation_shards_[shard].max_ts.load(
                                       std::memory_order_acquire);
}

bool TransactionManager::RequiresHistoricalRead(const Transaction& txn) const {
  return IndexKeysMayBeStale(txn);
}

namespace {
thread_local std::vector<std::pair<const std::shared_mutex*, uint32_t>>
    tls_held_index_read_gates;

uint32_t* FindTlsGateCount(const std::shared_mutex* m) {
  for (auto& entry : tls_held_index_read_gates) {
    if (entry.first == m) {
      return &entry.second;
    }
  }
  return nullptr;
}
}  // namespace

TransactionManager::IndexReadGuard::IndexReadGuard(std::shared_mutex& mutex)
    : tracked_mutex_(&mutex) {
  if (uint32_t* count = FindTlsGateCount(&mutex);
      count != nullptr && *count > 0) {
    ++(*count);
    borrowed_ = true;
    return;
  }
  // Enforce canonical mutex-address order across nested IndexReadGuards
  // (e.g. nested ProductPlan/LookupJoin executors): blocking shared_lock is
  // only taken when no higher-address index gate is already held on this
  // thread; out-of-order acquisitions use try_to_lock to prevent both TSan
  // lock-order inversions and writer-queued deadlocks.
  bool holds_higher = false;
  for (const auto& entry : tls_held_index_read_gates) {
    if (entry.second > 0 && std::less<>()(&mutex, entry.first)) {
      holds_higher = true;
      break;
    }
  }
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

TransactionManager::IndexReadGuard::IndexReadGuard(
    IndexReadGuard&& other) noexcept
    : lock_(std::move(other.lock_)),
      tracked_mutex_(std::exchange(other.tracked_mutex_, nullptr)),
      borrowed_(std::exchange(other.borrowed_, false)) {}

TransactionManager::IndexReadGuard&
TransactionManager::IndexReadGuard::operator=(IndexReadGuard&& other) noexcept {
  if (this != &other) {
    std::shared_mutex* const old_mutex = tracked_mutex_;
    // A borrowed `other` on the same mutex relies on THIS guard's owned
    // shared_lock. Adopting it must keep the lock and stay the owner;
    // otherwise the TLS count still says "held" while no shared_lock
    // remains and later guards skip acquisition entirely.
    const bool keep_own_lock = other.borrowed_ && lock_.owns_lock() &&
                               other.tracked_mutex_ != nullptr &&
                               other.tracked_mutex_ == old_mutex;
    if (old_mutex != nullptr) {
      if (uint32_t* count = FindTlsGateCount(old_mutex);
          count != nullptr && *count > 0) {
        --(*count);
      }
    }
    if (keep_own_lock) {
      borrowed_ = false;
      other.borrowed_ = false;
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
  if (tracked_mutex_ != nullptr) {
    if (uint32_t* count = FindTlsGateCount(tracked_mutex_);
        count != nullptr && *count > 0) {
      --(*count);
    }
  }
}

TransactionManager::IndexReadGuard TransactionManager::AcquireIndexReadGuard(
    page_id_t index_root) const {
  return IndexReadGuard(
      index_gates_[IndexMutationShardIndex(index_root)].value);
}

std::unique_lock<std::shared_mutex> TransactionManager::AcquireIndexWriteGuard(
    page_id_t index_root) const {
  auto& gate = index_gates_[IndexMutationShardIndex(index_root)].value;
  // Sampled contention accounting: the uncontended RMW majority must not pay
  // for atomics, so only acquisitions that block >1ms record anything.
  const auto wait_started = std::chrono::steady_clock::now();
  std::unique_lock<std::shared_mutex> lock(gate);
  const auto waited = std::chrono::steady_clock::now() - wait_started;
  const auto wait_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(waited).count();
  if (wait_ns > 1'000'000) {
    index_gate_contended_acquires_.fetch_add(1, std::memory_order_relaxed);
    index_gate_wait_ns_.fetch_add(static_cast<uint64_t>(wait_ns),
                                  std::memory_order_relaxed);
    if (wait_ns > 1'000'000'000) {
      index_gate_long_waits_.fetch_add(1, std::memory_order_relaxed);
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
  std::ranges::sort(shards);
  shards.erase(std::unique(shards.begin(), shards.end()), shards.end());
  std::vector<std::unique_lock<std::shared_mutex>> locks;
  locks.reserve(shards.size());
  for (const size_t shard : shards) {
    locks.emplace_back(index_gates_[shard].value);
  }
  return locks;
}

uint64_t TransactionManager::AllocatePendingCommit() {
  // Allocation and registration share pending_commits_mutex_: a timestamp
  // must be in unpublished_commits_ before any other thread can observe it
  // through commit_timestamp_, otherwise PublishCommit's empty-set branch
  // could advance stable_timestamp_ past an in-flight commit and a new
  // snapshot would later see that commit despite starting before it.
  std::scoped_lock lk(pending_commits_mutex_);
  const uint64_t ts = commit_timestamp_.fetch_add(1) + 1;
  unpublished_commits_.insert(ts);
  return ts;
}

void TransactionManager::SetCatalogCommitCallback(
    CatalogCommitCallback callback) {
  std::shared_ptr<const CatalogCommitCallback> holder;
  if (callback) {
    holder = std::make_shared<const CatalogCommitCallback>(std::move(callback));
  }
  {
    std::scoped_lock lk(catalog_commit_cb_mu_);
    catalog_commit_cb_.swap(holder);
  }
}

void TransactionManager::NotifyCatalogCommitted(uint64_t commit_ts) noexcept {
  std::shared_ptr<const CatalogCommitCallback> callback;
  {
    std::scoped_lock lk(catalog_commit_cb_mu_);
    callback = catalog_commit_cb_;
  }
  if (callback && *callback) {
    try {
      (*callback)(commit_ts);
    } catch (const std::exception& error) {
      LOG(WARN) << "catalog commit callback threw for commit_ts " << commit_ts
                << ": " << error.what();
    } catch (...) {
      LOG(WARN) << "catalog commit callback threw unknown exception for "
                   "commit_ts "
                << commit_ts;
    }
  }
}

void TransactionManager::PublishCommit(uint64_t ts) {
  uint64_t next_stable = ts;
  {
    std::scoped_lock lk(pending_commits_mutex_);
    unpublished_commits_.erase(ts);
    // Only advance to the smallest still-unpublished timestamp - 1: a
    // snapshot at or below it is guaranteed to see every version with
    // begin_ts <= it, because those publications completed before this
    // store (release) and Begin() reads stable_timestamp_ with acquire.
    next_stable = unpublished_commits_.empty()
                      ? commit_timestamp_.load(std::memory_order_relaxed)
                      : *unpublished_commits_.begin() - 1;
  }
  // Monotonic max, not a read-then-store: publishers run concurrently, and a
  // thread holding a smaller next_stable that paused after its load must not
  // overwrite a larger value another publisher already installed. A regressing
  // stable timestamp hands a fresh snapshot an older view than an already
  // acknowledged commit, which the GC may have collected in the meantime.
  uint64_t current = stable_timestamp_.load(std::memory_order_relaxed);
  while (current < next_stable) {
    if (stable_timestamp_.compare_exchange_weak(current, next_stable,
                                                std::memory_order_release,
                                                std::memory_order_relaxed)) {
      break;
    }
  }
}

Status TransactionManager::CommitVersions(Transaction& txn, lsn_t commit_lsn) {
  // Publish row versions one write-set entry at a time under that entry's
  // shard lock alone. Readers only ever inspect ONE chain under ONE shard
  // lock, so per-chain atomicity is all the protocol needs; the commit
  // becomes VISIBLE atomically later, when PublishCommit advances
  // stable_timestamp_ past commit_ts -- until then no snapshot can match a
  // version stamped begin_ts == commit_ts. (The previous draft held every
  // touched shard lock simultaneously: a manager-wide lock convoy on the
  // commit path, buying atomicity the timestamp protocol already provides.)
  // A bad_alloc inside one entry's publication leaves that entry unfinished
  // -- the pending intent is still ours -- and the loop retries the
  // unfinished suffix; earlier entries are done and never revisited. If the
  // suffix cannot be published we still release commit_ts below: the caller
  // fail-stops the engine and recovery replays the durable COMMIT record, so
  // leaving the timestamp registered as unpublished would only pin
  // stable_timestamp_ at commit_ts-1 for the process lifetime -- and because
  // Begin still serves snapshots under fail-stop, pin active_snapshots_/GC
  // forever.
  const uint64_t commit_ts = AllocatePendingCommit();
  const size_t entry_count = txn.write_set_.size();
  size_t next = 0;
  std::bitset<kVersionShardCount> shards_to_notify;
  bool any_to_notify = false;
  size_t rows_since_notify = 0;
  auto flush_notifications = [&] {
    if (!any_to_notify) {
      return;
    }
    for (size_t i = 0; i < kVersionShardCount; ++i) {
      if (shards_to_notify.test(i)) {
        version_shards_[i].write_intent_released.notify_all();
      }
    }
    shards_to_notify.reset();
    any_to_notify = false;
    rows_since_notify = 0;
  };
  Status iter_status = Status::kSuccess;
  try {
    iter_status = txn.write_set_.ForEach([&](const RowPosition& rp) -> Status {
      bool retried_bad_alloc = false;
      while (true) {
        try {
          const size_t shard_idx = VersionShardIndex(rp);
          VersionShard& shard = version_shards_[shard_idx];
          const bool measure = metrics_enabled_.load(std::memory_order_relaxed);
          const auto wait_start = measure
                                      ? std::chrono::steady_clock::now()
                                      : std::chrono::steady_clock::time_point{};
          std::shared_ptr<const SpilledVersionSegment> dropped_segment;
          {
            std::scoped_lock lock(shard.mutex);
            if (measure) {
              commit_shard_mutex_wait_ns_.fetch_add(
                  static_cast<uint64_t>(
                      std::chrono::duration_cast<std::chrono::nanoseconds>(
                          std::chrono::steady_clock::now() - wait_start)
                          .count()),
                  std::memory_order_relaxed);
            }
            const auto found = shard.versions.find(rp);
            if (found == shard.versions.end()) {
              ++next;
              return Status::kSuccess;
            }
            VersionChain& chain = found->second;
            if (!chain.pending || chain.pending->owner != txn.ID()) {
              ++next;
              return Status::kSuccess;
            }
            if (!chain.pending->staged) {
              ReleaseVersionPayloadBytes(chain.pending->payload.InlineBytes());
              dropped_segment =
                  std::move(chain.pending->payload.spilled_segment);
              chain.pending.reset();
              if (shard.waiter_count.load(std::memory_order_relaxed) > 0)
                  [[unlikely]] {
                shards_to_notify.set(shard_idx);
                any_to_notify = true;
              }
              ++next;
              break;
            }
            // Pre-reserve geometrically before moving `pending->payload` so a
            // bad_alloc retry leaves pending intact while preserving O(1)
            // amortized growth across repeated updates to hot rows (TXN-01).
            ReserveGeometric(chain.committed, 1);
            if (!chain.committed.empty()) {
              chain.committed.back().end_ts = commit_ts;
            }
            CommittedVersion committed;
            committed.begin_ts = commit_ts;
            committed.end_ts = std::numeric_limits<uint64_t>::max();
            committed.payload = std::move(chain.pending->payload);
            committed.commit_lsn = commit_lsn;
            chain.committed.push_back(std::move(committed));
            chain.pending.reset();
            if (shard.waiter_count.load(std::memory_order_relaxed) > 0)
                [[unlikely]] {
              shards_to_notify.set(shard_idx);
              any_to_notify = true;
            }
            ++next;
            break;
          }
        } catch (const std::bad_alloc&) {
          if (retried_bad_alloc) {
            return Status::kMemoryLimitExceeded;
          }
          retried_bad_alloc = true;
          LOG(ERROR) << "commit publication hit bad_alloc at entry " << next
                     << " of " << entry_count << ", retrying";
        }
      }
      if (any_to_notify && ++rows_since_notify >= 256) [[unlikely]] {
        flush_notifications();
      }
      return Status::kSuccess;
    });
  } catch (...) {
    // Any exception thrown by ForEach itself (e.g. SpillSegmentReader
    // construction on a spilled write set) must still run the undo sweep and
    // PublishCommit below so commit_ts is never leaked in
    // unpublished_commits_.
    iter_status =
        StatusFromCurrentException("CommitVersions write-set iteration failed");
  }
  flush_notifications();
  if (iter_status != Status::kSuccess) {
    // Undo the entries this commit already appended before failing. Publishing
    // commit_ts lets later snapshots use timestamps at or after commit_ts, so
    // any committed version left behind with begin_ts == commit_ts would become
    // visible even though the commit was never acknowledged (Begin still serves
    // snapshots under fail-stop).
    // commit_ts comes from AllocatePendingCommit's monotonic counter and is
    // unique per transaction, so matching begin_ts == commit_ts can only
    // select this transaction's own versions; the extra commit_lsn check is
    // defensive and cannot erase another txn's committed version even if two
    // commits were to share an LSN. Each shard is locked while sweeping, so
    // no concurrent publication can interleave with the undo.
    for (VersionShard& shard : version_shards_) {
      std::vector<std::shared_ptr<const SpilledVersionSegment>> deferred_drops;
      {
        std::scoped_lock lock(shard.mutex);
        for (auto map_it = shard.versions.begin();
             map_it != shard.versions.end();) {
          const RowPosition rp = map_it->first;
          auto& chain = map_it->second;
          bool changed = false;
          for (auto it = chain.committed.begin();
               it != chain.committed.end();) {
            if (it->begin_ts == commit_ts && it->commit_lsn == commit_lsn) {
              ReleaseVersionPayloadBytes(it->payload.InlineBytes());
              CollectVersionSpilledSegment(&it->payload, &deferred_drops);
              it = chain.committed.erase(it);
              changed = true;
            } else {
              ++it;
            }
          }
          if (changed && !chain.committed.empty()) {
            // Restore the predecessor's visibility (CommitVersions closed it
            // at commit_ts before appending our version). Do not assume it is
            // still `back()`: the per-entry locks are released as each row is
            // published, so a later transaction may have appended a newer
            // version to this chain before the undo sweep acquired the shard.
            // commit_ts is unique per transaction, so an end_ts equal to it
            // identifies exactly the predecessor we closed.
            auto predecessor = std::ranges::find_if(
                chain.committed,
                [commit_ts](const auto& v) { return v.end_ts == commit_ts; });
            if (predecessor != chain.committed.end()) {
              predecessor->end_ts = std::numeric_limits<uint64_t>::max();
            }
          }
          if (changed && chain.committed.empty() && !chain.pending) {
            map_it = shard.versions.erase(map_it);
            ForgetVersionChain(rp);
          } else {
            ++map_it;
          }
        }
      }
      deferred_drops.clear();
    }
    // Release the timestamp reserved by AllocatePendingCommit. Calling
    // PublishCommit is intentional: erasing the entry from
    // unpublished_commits_ without advancing the watermark would pin
    // stable_timestamp_ at commit_ts-1 (fail-stop means no later commit
    // arrives to advance it), holding active_snapshots_/GC forever. Advancing
    // the published watermark to commit_ts is safe here because every version
    // stamped commit_ts was erased above and no index key was published, so
    // no snapshot at or after commit_ts can observe this unacknowledged
    // commit. Recovery re-applies the durable WAL COMMIT record to rebuild it.
    PublishCommit(commit_ts);
    // CommitIndexMutations is deliberately not called on this path: the row
    // versions above were erased, so publishing index keys for them would
    // expose keys no snapshot can resolve. The caller fail-stops and runs
    // AbortVersions, whose ClearPendingIndexMutations resolves every pending
    // index mutation as discarded; recovery re-applies the durable kCommit to
    // rebuild both row versions and index keys.
    // NOLINTNEXTLINE(performance-no-automatic-move) move not beneficial for
    // this type
    return iter_status;
  }
  uint64_t observed_commit_ts =
      max_committed_begin_ts_.load(std::memory_order_relaxed);
  while (observed_commit_ts < commit_ts &&
         !max_committed_begin_ts_.compare_exchange_weak(
             observed_commit_ts, commit_ts, std::memory_order_release,
             std::memory_order_relaxed)) {
  }
  CommitIndexMutations(txn, commit_ts);
  if (txn.IsCatalogDirty()) {
    NotifyCatalogCommitted(commit_ts);
  }
  // From here on every snapshot >= commit_ts observes this publication.
  PublishCommit(commit_ts);
  txn.write_set_.clear();
  if (version_payload_resident_bytes_.load(std::memory_order_relaxed) >
      EffectiveVersionSpillThresholdBytes()) {
    MaybeSpillColdVersionPayloads();
  }
  return Status::kSuccess;
}

void TransactionManager::AbortVersions(Transaction& txn) {
  // Release this txn's pending intent on a chain, if it still owns one.
  // Returns true when an intent was actually dropped so the caller can wake
  // waiters. Spilled segments are moved into `deferred_drops` so the last
  // SpilledVersionSegment destructor (and DropSegment I/O) never executes
  // while shard.mutex is held (TXN-06).
  const auto release_owned_pending =
      [&](VersionChain& chain,
          std::vector<std::shared_ptr<const SpilledVersionSegment>>*
              deferred_drops) {
        if (chain.pending && chain.pending->owner == txn.ID()) {
          ReleaseVersionPayloadBytes(chain.pending->payload.InlineBytes());
          CollectVersionSpilledSegment(&chain.pending->payload, deferred_drops);
          chain.pending.reset();
          return true;
        }
        return false;
      };
  std::bitset<kVersionShardCount> shards_to_notify;
  bool any_to_notify = false;
  size_t rows_since_notify = 0;
  auto flush_notifications = [&] {
    if (!any_to_notify) {
      return;
    }
    for (size_t i = 0; i < kVersionShardCount; ++i) {
      if (shards_to_notify.test(i)) {
        version_shards_[i].write_intent_released.notify_all();
      }
    }
    shards_to_notify.reset();
    any_to_notify = false;
    rows_since_notify = 0;
  };
  const Status st = txn.write_set_.ForEach([&](const RowPosition& rp)
                                               -> Status {
    const size_t shard_idx = VersionShardIndex(rp);
    VersionShard& shard = version_shards_[shard_idx];
    std::vector<std::shared_ptr<const SpilledVersionSegment>> deferred_drops;
    {
      std::scoped_lock lock(shard.mutex);
      const auto found = shard.versions.find(rp);
      if (found != shard.versions.end() &&
          release_owned_pending(found->second, &deferred_drops) &&
          shard.waiter_count.load(std::memory_order_relaxed) > 0) {
        shards_to_notify.set(shard_idx);
        any_to_notify = true;
      }
    }
    deferred_drops.clear();
    if (any_to_notify && ++rows_since_notify >= 256) [[unlikely]] {
      flush_notifications();
    }
    return Status::kSuccess;
  });
  flush_notifications();
  if (st != Status::kSuccess) {
    LOG(ERROR) << "AbortVersions failed streaming spilled write set for txn "
               << txn.ID() << ": " << st
               << "; sweeping version shards to release orphaned intents";
    // ForEach stops early on the first spill read error (leaving its spill
    // segment intact for callers that retry, though AbortVersions clears
    // write_set_ below), so entries past the failure point were not visited.
    // Clearing the write set here without releasing those intents would pin
    // them to this now-finishing txn forever: GC only reclaims chains with no
    // pending, and every later AcquireWriteIntent on those rows would wait on
    // a dead owner (riding the escape hatch each time). Abort must always free
    // its intents, so sweep every shard and drop any pending still owned by
    // this txn. One leaf shard mutex at a time, the same lock footprint the GC
    // sweep already uses. Exactly one shard mutex is held at a time and no
    // other lock is nested inside it, so the sweep cannot deadlock against
    // commit publication (docs/lock_order.md 6).
    for (VersionShard& shard : version_shards_) {
      bool notify_waiters = false;
      std::vector<std::shared_ptr<const SpilledVersionSegment>> deferred_drops;
      {
        std::scoped_lock lock(shard.mutex);
        bool released = false;
        for (auto& entry : shard.versions) {
          if (release_owned_pending(entry.second, &deferred_drops)) {
            released = true;
          }
        }
        notify_waiters =
            released && shard.waiter_count.load(std::memory_order_relaxed) > 0;
      }
      deferred_drops.clear();
      if (notify_waiters) {
        shard.write_intent_released.notify_all();
      }
    }
  }
  ClearPendingIndexMutations(txn);
  txn.write_set_.clear();
}

size_t TransactionManager::EffectiveWalRereadThresholdBytes() const noexcept {
  size_t cap = wal_reread_threshold_bytes_.load(std::memory_order_acquire);
  const size_t pool_max =
      ProcessMemoryBudget::Global().EffectivePoolMaxBytes(MemoryPoolKind::kTx);
  if (pool_max > 0) {
    cap = std::min(cap, std::max<size_t>(size_t{4} << 10, pool_max / 4));
  }
  return cap;
}

size_t TransactionManager::EffectiveWriteSetSpillThresholdEntries()
    const noexcept {
  size_t cap =
      write_set_spill_threshold_entries_.load(std::memory_order_acquire);
  const size_t pool_max =
      ProcessMemoryBudget::Global().EffectivePoolMaxBytes(MemoryPoolKind::kTx);
  if (pool_max > 0) {
    const size_t by_bytes = std::max<size_t>(16, (pool_max / 8) / 40);
    cap = std::min(cap, by_bytes);
  }
  return cap;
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

size_t TransactionManager::EffectiveVersionSpillThresholdBytes()
    const noexcept {
  size_t cap = version_spill_threshold_bytes_.load(std::memory_order_acquire);
  const size_t pool_max =
      ProcessMemoryBudget::Global().EffectivePoolMaxBytes(MemoryPoolKind::kTx);
  if (pool_max > 0) {
    cap = std::min(cap, std::max<size_t>(size_t{4} << 10, pool_max / 4));
  }
  return cap;
}

void TransactionManager::AddVersionPayloadBytes(size_t bytes) noexcept {
  if (bytes == 0) {
    return;
  }
  version_payload_resident_bytes_.fetch_add(bytes, std::memory_order_relaxed);
  if (ProcessMemoryBudget::Global().TryReserve(MemoryPoolKind::kTx, bytes,
                                               /*respect_soft_limit=*/false)) {
    version_payload_kTx_charged_.fetch_add(bytes, std::memory_order_relaxed);
  }
}

void TransactionManager::ReleaseVersionPayloadBytes(size_t bytes) noexcept {
  if (bytes == 0) {
    return;
  }
  uint64_t prev =
      version_payload_resident_bytes_.load(std::memory_order_relaxed);
  while (prev > 0) {
    const uint64_t next = prev > bytes ? prev - bytes : 0;
    if (version_payload_resident_bytes_.compare_exchange_weak(
            prev, next, std::memory_order_relaxed)) {
      break;
    }
  }
  size_t charged = version_payload_kTx_charged_.load(std::memory_order_relaxed);
  while (charged > 0) {
    const size_t rel = std::min(charged, bytes);
    if (version_payload_kTx_charged_.compare_exchange_weak(
            charged, charged - rel, std::memory_order_relaxed)) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kTx, rel);
      break;
    }
  }
}

void TransactionManager::AssignInlinePayload(
    VersionPayload* dst, std::optional<std::string> value,
    std::shared_ptr<const SpilledVersionSegment>* displaced_seg) noexcept {
  ReleaseVersionPayloadBytes(dst->InlineBytes());
  dst->spilled = false;
  if (displaced_seg != nullptr) {
    *displaced_seg = std::move(dst->spilled_segment);
  } else {
    dst->spilled_segment.reset();
  }
  dst->spill_offset = 0;
  dst->spill_length = 0;
  dst->spill_crc32 = 0;
  dst->seq = next_version_payload_seq_.fetch_add(1, std::memory_order_relaxed);
  if (!value) {
    dst->has_value = false;
    std::string().swap(dst->inline_data);
    return;
  }
  dst->has_value = true;
  dst->inline_data = std::move(*value);
  AddVersionPayloadBytes(dst->inline_data.size());
}

void TransactionManager::CollectVersionSpilledSegment(
    VersionPayload* payload,
    std::vector<std::shared_ptr<const SpilledVersionSegment>>* out) noexcept {
  if (payload == nullptr || payload->spilled_segment == nullptr ||
      out == nullptr) {
    return;
  }
  try {
    out->push_back(std::move(payload->spilled_segment));
  } catch (const std::bad_alloc&) {
    std::fprintf(stderr,
                 "tinylamb: OOM deferring SpilledVersionSegment drop\n");
    payload->spilled_segment.reset();
  }
}

void TransactionManager::CollectChainSpilledSegments(
    VersionChain* chain,
    std::vector<std::shared_ptr<const SpilledVersionSegment>>* out) noexcept {
  if (chain == nullptr) {
    return;
  }
  if (chain->pending) {
    CollectVersionSpilledSegment(&chain->pending->payload, out);
  }
  for (CommittedVersion& v : chain->committed) {
    CollectVersionSpilledSegment(&v.payload, out);
  }
}

void TransactionManager::RemoveWaitForEdgesOfNoexcept(
    txn_id_t txn_id, const char* context) noexcept {
  try {
    RemoveWaitForEdgesOf(txn_id);
  } catch (const std::exception& error) {
    std::fprintf(
        stderr,
        "tinylamb: RemoveWaitForEdgesOf failed during %s for txn %llu: %s\n",
        context, static_cast<unsigned long long>(txn_id), error.what());
  } catch (...) {
    std::fprintf(
        stderr,
        "tinylamb: RemoveWaitForEdgesOf failed during %s for txn %llu: "
        "unknown exception\n",
        context, static_cast<unsigned long long>(txn_id));
  }
}

void TransactionManager::AbortVersionsNoexcept(Transaction& txn,
                                               const char* context) noexcept {
  try {
    AbortVersions(txn);
  } catch (const std::exception& error) {
    std::fprintf(
        stderr, "tinylamb: AbortVersions failed during %s for txn %llu: %s\n",
        context, static_cast<unsigned long long>(txn.ID()), error.what());
  } catch (...) {
    std::fprintf(stderr,
                 "tinylamb: AbortVersions failed during %s for txn %llu: "
                 "unknown exception\n",
                 context, static_cast<unsigned long long>(txn.ID()));
  }
}

void TransactionManager::AbortOutOfLineValuesNoexcept(
    txn_id_t txn_id, const char* context) noexcept {
  if (page_manager_ == nullptr) {
    return;
  }
  try {
    page_manager_->AbortOutOfLineValues(txn_id);
  } catch (const std::exception& error) {
    std::fprintf(
        stderr,
        "tinylamb: AbortOutOfLineValues failed during %s for txn %llu: %s\n",
        context, static_cast<unsigned long long>(txn_id), error.what());
  } catch (...) {
    std::fprintf(
        stderr,
        "tinylamb: AbortOutOfLineValues failed during %s for txn %llu: "
        "unknown exception\n",
        context, static_cast<unsigned long long>(txn_id));
  }
}

void TransactionManager::ForgetTransactionNoexcept(
    Transaction& txn, const char* context) noexcept {
  try {
    ForgetTransaction(txn);
  } catch (const std::exception& error) {
    std::fprintf(
        stderr,
        "tinylamb: ForgetTransaction failed during %s for txn %llu: %s\n",
        context, static_cast<unsigned long long>(txn.ID()), error.what());
  } catch (...) {
    std::fprintf(stderr,
                 "tinylamb: ForgetTransaction failed during %s for txn %llu: "
                 "unknown exception\n",
                 context, static_cast<unsigned long long>(txn.ID()));
  }
}

void TransactionManager::AssignInlinePayloadView(
    VersionPayload* dst, std::optional<std::string_view> value) {
  std::optional<std::string> copy =
      value ? std::optional<std::string>(std::string(*value)) : std::nullopt;
  AssignInlinePayload(dst, std::move(copy));
}

bool TransactionManager::InstallBaseBeforeImageLocked(
    VersionChain* chain, std::optional<std::string_view> before) {
  if (!before || !chain->committed.empty()) {
    return false;
  }
  CommittedVersion base;
  base.begin_ts = 0;
  base.end_ts = std::numeric_limits<uint64_t>::max();
  AssignInlinePayloadView(&base.payload, before);
  try {
    chain->committed.push_back(std::move(base));
  } catch (...) {
    AssignInlinePayload(&base.payload, std::nullopt);
    throw;
  }
  return true;
}

StatusOr<std::optional<std::string>>
TransactionManager::ReadSpilledVersionPayload(
    const std::shared_ptr<const SpilledVersionSegment>& segment,
    uint64_t offset, uint32_t length, uint32_t crc32) {
  if (segment == nullptr || segment->store == nullptr) {
    return StatusError(StatusCode::kCorrupt,
                       "missing spill store for spilled MVCC version");
  }
  // `length` is untrusted spill metadata. Bound it before allocating so a
  // corrupt length cannot trigger a huge reserve / bad_alloc at this Status
  // boundary before CRC validation.
  constexpr uint32_t kMaxSpilledPayloadBytes = 64U << 20;
  if (length > kMaxSpilledPayloadBytes) {
    return StatusError(StatusCode::kCorrupt,
                       "spilled MVCC version length out of range");
  }
  std::string out(length, '\0');
  const Status read_st =
      segment->store->Read(segment->segment_id, offset, out.data(), length);
  if (read_st != Status::kSuccess) {
    return read_st;
  }
  if (Crc32cOf(out.data(), out.size()) != crc32) {
    return StatusError(StatusCode::kCorrupt,
                       "CRC mismatch reading spilled MVCC version");
  }
  return std::optional<std::string>(std::move(out));
}

void TransactionManager::ReleaseChainPayloadBytes(
    const VersionChain& chain) noexcept {
  if (chain.pending) {
    ReleaseVersionPayloadBytes(chain.pending->payload.InlineBytes());
  }
  for (const CommittedVersion& v : chain.committed) {
    ReleaseVersionPayloadBytes(v.payload.InlineBytes());
  }
}

void TransactionManager::ResetActiveVersionSegmentIfIdle() noexcept {
  std::shared_ptr<SpilledVersionSegment> dropped_seg;
  {
    std::scoped_lock lk(version_spill_mu_);
    dropped_seg = std::move(active_version_segment_);
    active_version_segment_bytes_ = 0;
  }
  dropped_seg.reset();
}

void TransactionManager::MaybeSpillColdVersionPayloads() noexcept {
  if (version_payload_resident_bytes_.load(std::memory_order_relaxed) <=
      EffectiveVersionSpillThresholdBytes()) {
    return;
  }
  if (version_spill_running_.exchange(true, std::memory_order_acq_rel)) {
    return;
  }
  struct Guard {
    explicit Guard(std::atomic<bool>& flag_in) : flag(flag_in) {}
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;
    Guard(Guard&&) = delete;
    Guard& operator=(Guard&&) = delete;
    ~Guard() { flag.store(false, std::memory_order_release); }
    std::atomic<bool>& flag;
  } guard{version_spill_running_};
  try {
    SpillColdVersionPayloadsLockedSweep();
  } catch (const std::exception& ex) {
    // Best-effort memory relief: inline payloads remain intact in the version
    // chains, so a spill allocation/I/O exception must never terminate the GC
    // thread, fail-stop an already-published commit, or escape a Status
    // boundary.
    LOG(WARN) << "MaybeSpillColdVersionPayloads skipped after exception: "
              << ex.what();
  } catch (...) {
    LOG(WARN) << "MaybeSpillColdVersionPayloads skipped after unknown "
                 "exception";
  }
}

void TransactionManager::SpillColdVersionPayloadsLockedSweep() {
  const size_t threshold = EffectiveVersionSpillThresholdBytes();
  const size_t target_bytes = (threshold * 3) / 4;
  constexpr size_t kMaxBatchItems = 64;
  constexpr size_t kMaxBatchBytes = 256ULL << 10;

  struct SpillCandidate {
    RowPosition rp;
    bool is_pending{false};
    uint64_t begin_ts{0};
    txn_id_t pending_owner{0};
    uint64_t seq{0};
    std::string data;
  };
  struct WrittenSpill {
    SpillCandidate meta;
    std::shared_ptr<const SpilledVersionSegment> segment;
    uint64_t offset{0};
    uint32_t length{0};
    uint32_t crc32{0};
  };

  std::vector<SpillCandidate> batch;
  batch.reserve(kMaxBatchItems);
  for (int pass = 0; pass < 2; ++pass) {
    if (version_payload_resident_bytes_.load(std::memory_order_relaxed) <=
        target_bytes) {
      break;
    }
    // Advance by a stride coprime to kVersionShardCount so repeated early-exit
    // sweeps rotate their starting shard across the entire ring.
    constexpr size_t kVersionSpillShardStep = 17;
    const size_t start_shard =
        version_spill_shard_cursor_.fetch_add(kVersionSpillShardStep,
                                              std::memory_order_relaxed) %
        kVersionShardCount;
    for (size_t i = 0; i < kVersionShardCount; ++i) {
      if (version_payload_resident_bytes_.load(std::memory_order_relaxed) <=
          target_bytes) {
        return;
      }
      VersionShard& shard =
          version_shards_[(start_shard + i) % kVersionShardCount];
      batch.clear();
      size_t batch_bytes = 0;
      {
        std::scoped_lock lock(shard.mutex);
        for (const auto& [rp, chain] : shard.versions) {
          if (pass == 0) {
            // Tier 1: spill historical committed versions superseded by newer
            // commits first; preserve the head committed version if possible.
            for (size_t idx = 0; idx + 1 < chain.committed.size(); ++idx) {
              const CommittedVersion& v = chain.committed[idx];
              if (!v.payload.has_value || v.payload.spilled ||
                  v.payload.inline_data.empty()) {
                continue;
              }
              batch_bytes += v.payload.inline_data.size();
              batch.push_back(SpillCandidate{
                  .rp = rp,
                  .is_pending = false,
                  .begin_ts = v.begin_ts,
                  .pending_owner = 0,
                  .seq = v.payload.seq,
                  .data = v.payload.inline_data,
              });
              if (batch.size() >= kMaxBatchItems ||
                  batch_bytes >= kMaxBatchBytes) {
                break;
              }
            }
          } else {
            // Tier 2: still over target -- spill latest committed versions and
            // staged pending versions.
            if (!chain.committed.empty()) {
              const CommittedVersion& v = chain.committed.back();
              if (v.payload.has_value && !v.payload.spilled &&
                  !v.payload.inline_data.empty()) {
                batch_bytes += v.payload.inline_data.size();
                batch.push_back(SpillCandidate{
                    .rp = rp,
                    .is_pending = false,
                    .begin_ts = v.begin_ts,
                    .pending_owner = 0,
                    .seq = v.payload.seq,
                    .data = v.payload.inline_data,
                });
              }
            }
            if (chain.pending && chain.pending->staged &&
                chain.pending->payload.has_value &&
                !chain.pending->payload.spilled &&
                !chain.pending->payload.inline_data.empty() &&
                batch.size() < kMaxBatchItems && batch_bytes < kMaxBatchBytes) {
              batch_bytes += chain.pending->payload.inline_data.size();
              batch.push_back(SpillCandidate{
                  .rp = rp,
                  .is_pending = true,
                  .begin_ts = 0,
                  .pending_owner = chain.pending->owner,
                  .seq = chain.pending->payload.seq,
                  .data = chain.pending->payload.inline_data,
              });
            }
          }
          if (batch.size() >= kMaxBatchItems || batch_bytes >= kMaxBatchBytes) {
            break;
          }
        }
      }
      if (batch.empty()) {
        continue;
      }

      std::vector<WrittenSpill> written;
      written.reserve(batch.size());
      Status io_status = Status::kSuccess;
      {
        std::scoped_lock spill_lk(version_spill_mu_);
        if (version_spill_store_ == nullptr) {
          version_spill_store_ = std::make_shared<SpillStore>();
        }
        for (SpillCandidate& cand : batch) {
          if (active_version_segment_ == nullptr ||
              (active_version_segment_bytes_ > 0 &&
               active_version_segment_bytes_ + cand.data.size() >
                   kVersionSpillSegmentBytes)) {
            auto seg_or = version_spill_store_->AllocateSegment();
            if (seg_or.GetStatus() != Status::kSuccess) {
              io_status = seg_or.GetStatus();
              break;
            }
            try {
              active_version_segment_ = std::make_shared<SpilledVersionSegment>(
                  version_spill_store_, seg_or.Value());
            } catch (...) {
              version_spill_store_->DropSegment(seg_or.Value());
              throw;
            }
            active_version_segment_bytes_ = 0;
          }
          const uint64_t offset = active_version_segment_bytes_;
          const Status st = active_version_segment_->store->Append(
              active_version_segment_->segment_id, cand.data.data(),
              cand.data.size());
          if (st != Status::kSuccess) {
            io_status = st;
            break;
          }
          const auto len = static_cast<uint32_t>(cand.data.size());
          const uint32_t crc = Crc32cOf(cand.data.data(), cand.data.size());
          active_version_segment_bytes_ += len;
          std::string().swap(cand.data);
          written.push_back(WrittenSpill{
              .meta = std::move(cand),
              .segment = active_version_segment_,
              .offset = offset,
              .length = len,
              .crc32 = crc,
          });
        }
      }

      if (!written.empty()) {
        uint64_t newly_spilled = 0;
        uint64_t newly_spilled_bytes = 0;
        {
          std::scoped_lock lock(shard.mutex);
          for (const WrittenSpill& w : written) {
            auto chain_it = shard.versions.find(w.meta.rp);
            if (chain_it == shard.versions.end()) {
              continue;
            }
            VersionChain& chain = chain_it->second;
            VersionPayload* target = nullptr;
            if (w.meta.is_pending) {
              if (chain.pending && chain.pending->staged &&
                  chain.pending->owner == w.meta.pending_owner) {
                target = &chain.pending->payload;
              }
            } else {
              for (CommittedVersion& v : chain.committed) {
                if (v.begin_ts == w.meta.begin_ts) {
                  target = &v.payload;
                  break;
                }
              }
            }
            if (target == nullptr || !target->has_value || target->spilled ||
                target->seq != w.meta.seq) {
              continue;
            }
            const size_t freed = target->inline_data.size();
            std::string().swap(target->inline_data);
            target->spilled = true;
            target->spilled_segment = w.segment;
            target->spill_offset = w.offset;
            target->spill_length = w.length;
            target->spill_crc32 = w.crc32;
            ReleaseVersionPayloadBytes(freed);
            ++newly_spilled;
            newly_spilled_bytes += w.length;
          }
        }
        if (newly_spilled > 0) {
          version_spills_.fetch_add(newly_spilled, std::memory_order_relaxed);
          version_spill_bytes_.fetch_add(newly_spilled_bytes,
                                         std::memory_order_relaxed);
        }
      }

      if (io_status != Status::kSuccess) {
        const int64_t now_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now().time_since_epoch())
                .count();
        int64_t prev_ms =
            last_version_spill_warn_ms_.load(std::memory_order_relaxed);
        if (now_ms - prev_ms >= 60'000 &&
            last_version_spill_warn_ms_.compare_exchange_weak(prev_ms,
                                                              now_ms)) {
          LOG(WARN) << "MVCC version payload spill hit error (keeping payload "
                       "resident): "
                    << io_status;
        }
        return;
      }
    }
  }
}

bool TransactionManager::HoldsWriteIntent(const Transaction& txn,
                                          const RowPosition& rp) const {
  // Do not use page_chain_counts_ as a negative fast path (same reason as
  // HasForeignWriteIntent): a chain is inserted into shard.versions before
  // page_chain_counts_ is incremented, so checking the count first could miss
  // an own pending intent and let a spilled write-set accumulate duplicates.
  const VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  std::scoped_lock lock(shard.mutex);
  const auto found = shard.versions.find(rp);
  return found != shard.versions.end() && found->second.pending &&
         found->second.pending->owner == txn.ID();
}

bool TransactionManager::ReadWalRecordAt(lsn_t lsn, LogRecord* dst,
                                         size_t* bytes_read_out) const {
  try {
    if (logger_ != nullptr) {
      std::array<char, 8> hdr{};
      if (logger_->TryCopyBuffered(lsn, hdr.data(), hdr.size())) {
        uint16_t magic = 0;
        uint16_t version = 0;
        uint32_t total_len = 0;
        std::memcpy(&magic, hdr.data(), sizeof(magic));
        std::memcpy(&version, hdr.data() + 2, sizeof(version));
        std::memcpy(&total_len, hdr.data() + 4, sizeof(total_len));
        if (magic == LogRecord::kLogRecordMagic &&
            version == LogRecord::kCurrentVersion && total_len >= 30 &&
            total_len <= Logger::kMaxRecordSize) {
          std::string buf(total_len, '\0');
          if (logger_->TryCopyBuffered(lsn, buf.data(), total_len) &&
              dst->Deserialize(buf.data(), total_len) == total_len) {
            if (bytes_read_out != nullptr) {
              *bytes_read_out = total_len;
            }
            return true;
          }
        }
      }
    }
    if (recovery_ != nullptr && recovery_->ReadLog(lsn, dst)) {
      if (bytes_read_out != nullptr) {
        *bytes_read_out = dst->Size();
      }
      return true;
    }
  } catch (const std::bad_alloc&) {
    return false;
  } catch (const std::exception&) {
    return false;
  }
  return false;
}

Status TransactionManager::ApplyTransactionAbortRecords(Transaction& txn) {
  if (page_manager_ == nullptr) {
    txn.staged_records_.clear();
    txn.staged_charge_.ReleaseAll();
    txn.staged_bytes_ = 0;
    txn.wal_reread_mode_ = false;
    txn.pending_wal_state_.reset();
    return Status::kSuccess;
  }
  if (!txn.IsWalRereadMode()) {
    Status undo_status = Status::kSuccess;
    if (!txn.staged_records_.empty()) {
      undo_status =
          page_manager_->ApplyTransactionAbort(txn.ID(), txn.staged_records_);
    }
    txn.staged_records_.clear();
    txn.staged_charge_.ReleaseAll();
    txn.staged_bytes_ = 0;
    return undo_status;
  }
  page_manager_->BeginTransactionAbort(txn.ID());
  lsn_t cur = txn.PrevLSN();
  const lsn_t first = txn.FirstLSN();
  Status first_err = Status::kSuccess;
  if (txn.HasLogRecord() && cur >= first) {
    bool walk_finished = false;
    lsn_t failed_lsn = cur;
    std::exception_ptr callback_exception;
    auto process_record = [&](lsn_t rec_lsn, LogRecord& record,
                              size_t bytes_read) -> std::optional<lsn_t> {
      RecordWalRereadBytes(bytes_read);
      if (record.owner == txn.ID() && record.type != LogType::kBegin &&
          record.type != LogType::kCommit && record.type != LogType::kAbort &&
          record.type != LogType::kBeginCheckpoint &&
          record.type != LogType::kEndCheckpoint) {
        try {
          const Status s =
              page_manager_->ApplyTransactionAbortRecord(txn.ID(), record);
          if (s != Status::kSuccess && first_err == Status::kSuccess) {
            first_err = s;
          }
        } catch (...) {
          // WalkWalRecordsBackward catches and swallows exceptions, so capture
          // and rethrow after completing abort cleanup below.
          callback_exception = std::current_exception();
          return std::nullopt;
        }
      }
      // LSN 0 is a valid first record. The transaction's explicit first LSN,
      // not a zero predecessor, identifies the end of its chain.
      if (rec_lsn == first) {
        walk_finished = true;
        return std::nullopt;
      }
      if (record.prev_lsn >= rec_lsn || record.prev_lsn < first) {
        LOG(ERROR) << "WAL re-read abort encountered corrupt prev_lsn "
                   << record.prev_lsn << " at LSN " << rec_lsn
                   << " (first=" << first << ") for txn " << txn.ID();
        fail_stop_.store(true, std::memory_order_release);
        if (first_err == Status::kSuccess) {
          first_err =
              StatusError(StatusCode::kCorrupt,
                          "WAL re-read abort encountered corrupt prev_lsn");
        }
        walk_finished = true;
        return std::nullopt;
      }
      failed_lsn = record.prev_lsn;
      return record.prev_lsn;
    };
    if (recovery_ != nullptr) {
      recovery_->WalkWalRecordsBackward(cur, process_record, logger_);
    } else {
      LogRecord record;
      while (cur >= first) {
        size_t bytes_read = 0;
        if (!ReadWalRecordAt(cur, &record, &bytes_read)) {
          break;
        }
        const std::optional<lsn_t> next =
            process_record(cur, record, bytes_read);
        if (!next.has_value()) {
          break;
        }
        cur = *next;
      }
    }
    if (callback_exception != nullptr) {
      page_manager_->FinishTransactionAbort(txn.ID());
      txn.staged_records_.clear();
      txn.staged_charge_.ReleaseAll();
      txn.staged_bytes_ = 0;
      txn.wal_reread_mode_ = false;
      txn.pending_wal_state_.reset();
      std::rethrow_exception(callback_exception);
    }
    if (!walk_finished) {
      LOG(ERROR) << "WAL re-read abort failed reading record at LSN "
                 << failed_lsn << " for txn " << txn.ID();
      fail_stop_.store(true, std::memory_order_release);
      if (first_err == Status::kSuccess) {
        first_err = StatusError(StatusCode::kCorrupt,
                                "WAL re-read abort failed reading record");
      }
    }
  }
  page_manager_->FinishTransactionAbort(txn.ID());
  txn.staged_records_.clear();
  txn.staged_charge_.ReleaseAll();
  txn.staged_bytes_ = 0;
  txn.wal_reread_mode_ = false;
  txn.pending_wal_state_.reset();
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
      lsn_t failed_lsn = first_lsn;
      const auto step = recovery_->WalkWalRecordsForward(
          first_lsn, end_lsn,
          [&](lsn_t rec_lsn, LogRecord& record, size_t bytes_read) {
            RecordWalRereadBytes(bytes_read);
            if (record.owner == owner) {
              on_record(rec_lsn, record);
            }
          },
          &failed_lsn, logger_);
      if (step == RecoveryManager::WalScanStep::kRecord) {
        return true;
      }
      // T4225: name corruption explicitly so operators can locate and retire
      // the damaged segment instead of guessing from a generic walk failure.
      LOG(ERROR) << caller_name
                 << (step == RecoveryManager::WalScanStep::kCorrupt
                         ? " hit corrupt WAL record"
                         : " failed")
                 << " at LSN " << failed_lsn << " (end=" << end_lsn
                 << ") for txn " << owner;
      return false;
    }
    lsn_t cur = first_lsn;
    LogRecord record;
    while (cur < end_lsn) {
      size_t bytes_read = 0;
      if (!ReadWalRecordAt(cur, &record, &bytes_read) || bytes_read == 0) {
        return false;
      }
      RecordWalRereadBytes(bytes_read);
      if (record.owner == owner) {
        on_record(cur, record);
      }
      if (bytes_read > std::numeric_limits<lsn_t>::max() - cur) {
        return false;
      }
      cur += static_cast<lsn_t>(bytes_read);
    }
    return true;
  } catch (const std::bad_alloc&) {
    return false;
  } catch (const std::exception&) {
    return false;
  }
}

Status TransactionManager::ApplyTransactionCommitRecords(Transaction& txn,
                                                         lsn_t commit_start,
                                                         lsn_t commit_end) {
  if (page_manager_ == nullptr) {
    txn.staged_records_.clear();
    txn.staged_charge_.ReleaseAll();
    txn.staged_bytes_ = 0;
    txn.wal_reread_mode_ = false;
    txn.pending_wal_state_.reset();
    return Status::kSuccess;
  }
  if (!txn.IsWalRereadMode()) {
    if (!txn.staged_records_.empty()) {
      RETURN_IF_FAIL(page_manager_->ApplyTransactionCommit(
          txn.ID(), commit_end, txn.staged_records_));
    }
    txn.staged_records_.clear();
    txn.staged_charge_.ReleaseAll();
    txn.staged_bytes_ = 0;
    return Status::kSuccess;
  }
  page_manager_->BeginTransactionCommit(txn.ID());
  PageManager::TransactionCommitState state;
  Status applied = Status::kSuccess;
  Status scan_status = Status::kSuccess;
  if (txn.HasLogRecord()) {
    Transaction::PendingWalState* pws = txn.pending_wal_state_.get();
    lsn_t resume_from = txn.FirstLSN();
    bool need_full_walk_fallback =
        (pws == nullptr || pws->degraded || recovery_ == nullptr);
    bool wal_failed = false;

    auto apply_commit_record = [&](lsn_t rec_lsn, LogRecord& record,
                                   size_t bytes_read) -> bool {
      RecordWalRereadBytes(bytes_read);
      if (bytes_read > 0 &&
          bytes_read <= std::numeric_limits<lsn_t>::max() - rec_lsn) {
        resume_from =
            std::max(resume_from, rec_lsn + static_cast<lsn_t>(bytes_read));
      }
      if (record.owner == txn.ID() &&
          Transaction::IsWalPayloadType(record.type)) {
        record.record_lsn = rec_lsn;
        if (applied == Status::kSuccess) {
          applied = page_manager_->ApplyTransactionCommitRecord(
              txn.ID(), commit_end, record, &state);
        }
      }
      return applied == Status::kSuccess;
    };

    auto replay_lsn_span = [&](std::span<const lsn_t> lsns) -> bool {
      if (lsns.empty() || applied != Status::kSuccess || wal_failed) {
        return true;
      }
      lsn_t failed_lsn = lsns.front();
      const auto step = recovery_->ReadWalRecordsAtLsns(
          lsns, commit_start, apply_commit_record, &failed_lsn, logger_);
      if (step != RecoveryManager::WalScanStep::kRecord) {
        LOG(ERROR) << "WAL re-read commit scan"
                   << (step == RecoveryManager::WalScanStep::kCorrupt
                           ? " hit corrupt WAL record"
                           : " failed")
                   << " at LSN " << failed_lsn << " (end=" << commit_start
                   << ") for txn " << txn.ID();
        scan_status =
            StatusError(StatusCode::kIOError, "WAL re-read commit scan failed");
        wal_failed = true;
        return false;
      }
      return true;
    };

    if (!need_full_walk_fallback) {
      if (pws->own_lsns_writer != nullptr) {
        StatusOr<SpillSegmentId> seg_or =
            pws->own_lsns_writer->Finish(/*keep_empty=*/false);
        if (!seg_or.HasValue()) {
          pws->own_lsns_writer->Abort();
          need_full_walk_fallback = true;
        } else {
          const SpillSegmentId seg_id = seg_or.Value();
          if (seg_id != kInvalidSpillSegmentId) {
            const std::shared_ptr<SpillStore> store =
                txn.write_set_spill_store_;
            if (store == nullptr) {
              need_full_walk_fallback = true;
            } else {
              const Transaction::SpilledSegmentHandle seg_guard(store, seg_id);
              const size_t reader_buf =
                  std::clamp<size_t>(pws->spill_writer_buf_bytes, 512, 16384);
              SpillSegmentReader reader(store.get(), seg_id, reader_buf);
              if (reader.Open() != Status::kSuccess ||
                  reader.TotalSize() % sizeof(lsn_t) != 0) {
                need_full_walk_fallback = true;
              } else {
                std::array<lsn_t, 512> chunk{};
                while (!reader.Eof() && applied == Status::kSuccess &&
                       !wal_failed) {
                  StatusOr<size_t> bytes_or =
                      reader.ReadUpTo(chunk.data(), sizeof(chunk));
                  if (!bytes_or.HasValue()) {
                    need_full_walk_fallback = true;
                    break;
                  }
                  const size_t count = bytes_or.Value() / sizeof(lsn_t);
                  if (count == 0) {
                    break;
                  }
                  if (!replay_lsn_span(
                          std::span<const lsn_t>(chunk.data(), count))) {
                    break;
                  }
                }
              }
            }
          }
        }
      }
      if (!need_full_walk_fallback && !wal_failed &&
          applied == Status::kSuccess && !pws->own_lsns_inline.empty()) {
        replay_lsn_span(pws->own_lsns_inline);
      }
    }

    if (need_full_walk_fallback && !wal_failed && applied == Status::kSuccess &&
        scan_status == Status::kSuccess &&
        !WalkWalRecordsForward(
            txn.ID(), resume_from, commit_start,
            [&](lsn_t rec_lsn, LogRecord& record) {
              if (Transaction::IsWalPayloadType(record.type)) {
                record.record_lsn = rec_lsn;
                if (applied == Status::kSuccess) {
                  applied = page_manager_->ApplyTransactionCommitRecord(
                      txn.ID(), commit_end, record, &state);
                }
              }
            },
            "WAL re-read commit scan")) {
      scan_status =
          StatusError(StatusCode::kIOError, "WAL re-read commit scan failed");
    }
  }
  // BeginTransactionCommit must always be paired with FinishTransactionCommit,
  // including on a corrupt/short WAL scan or a failed apply: otherwise pending
  // destroyed pages never return to free_ids_ and the applied-op count never
  // reaches the compaction callback (the abort path above finishes even after
  // a read failure). Finish only reconciles state for records that were
  // actually applied; WAL recycling is governed by the checkpoint's durable
  // replay watermark, not by this call, and the caller fail-stops on error.
  page_manager_->FinishTransactionCommit(txn.ID(), state);
  // Clear staged state on BOTH success and failure: an embedded/test owner
  // that does not stop on a scan/apply error would otherwise leak the staged
  // memory charge and leave wal_reread_mode_ set for the next operation.
  const Status result = scan_status != Status::kSuccess ? scan_status : applied;
  txn.staged_records_.clear();
  txn.staged_charge_.ReleaseAll();
  txn.staged_bytes_ = 0;
  txn.wal_reread_mode_ = false;
  txn.pending_wal_state_.reset();
  return result;
}

bool Transaction::CollectSingleHashRunLsns(const SpilledLsmRun& run,
                                           uint64_t target_hash,
                                           std::vector<lsn_t>* out) {
  if (run.segment == nullptr || run.segment->store == nullptr ||
      run.entry_count == 0 || target_hash < run.min_hash ||
      target_hash > run.max_hash || run.block_max_hashes.empty()) {
    return true;
  }
  const auto first_it = std::lower_bound(
      run.block_max_hashes.begin(), run.block_max_hashes.end(), target_hash);
  if (first_it == run.block_max_hashes.end()) {
    return true;
  }
  const auto last_it =
      std::upper_bound(first_it, run.block_max_hashes.end(), target_hash);
  const size_t b_first =
      static_cast<size_t>(first_it - run.block_max_hashes.begin());
  const size_t b_last =
      std::min(static_cast<size_t>(last_it - run.block_max_hashes.begin()),
               run.block_max_hashes.size() - 1);
  std::array<PendingLsmSlot, kPendingLsmBlockSlots> block_buf{};
  for (size_t b = b_first; b <= b_last; ++b) {
    const size_t slot_start = b * kPendingLsmBlockSlots;
    const size_t slot_count =
        std::min(kPendingLsmBlockSlots, run.entry_count - slot_start);
    const uint64_t byte_off =
        static_cast<uint64_t>(slot_start) * sizeof(PendingLsmSlot);
    if (run.segment->store->Read(
            run.segment->segment_id, byte_off, block_buf.data(),
            slot_count * sizeof(PendingLsmSlot)) != Status::kSuccess) {
      return false;
    }
    const auto begin_it = block_buf.begin();
    const auto end_it =
        block_buf.begin() + static_cast<std::ptrdiff_t>(slot_count);
    auto lo = std::lower_bound(
        begin_it, end_it, target_hash,
        [](const PendingLsmSlot& slot, uint64_t h) { return slot.hash64 < h; });
    for (; lo != end_it && lo->hash64 == target_hash; ++lo) {
      out->push_back(lo->rec_lsn);
    }
  }
  return true;
}

bool Transaction::CollectMultiHashRunLsns(
    const SpilledLsmRun& run, std::span<const uint64_t> sorted_unique_hashes,
    std::vector<PendingLsmSlot>* read_buf, std::vector<lsn_t>* out) {
  if (run.segment == nullptr || run.segment->store == nullptr ||
      run.entry_count == 0 || sorted_unique_hashes.empty() ||
      run.block_max_hashes.empty()) {
    return true;
  }
  if (sorted_unique_hashes.back() < run.min_hash ||
      sorted_unique_hashes.front() > run.max_hash) {
    return true;
  }
  struct BlockSpan {
    size_t b_begin;
    size_t b_end;
  };
  std::vector<BlockSpan> spans;
  const size_t num_blocks = run.block_max_hashes.size();
  auto block_it = run.block_max_hashes.begin();
  for (const uint64_t qh : sorted_unique_hashes) {
    if (qh < run.min_hash) {
      continue;
    }
    if (qh > run.max_hash) {
      break;
    }
    block_it = std::lower_bound(block_it, run.block_max_hashes.end(), qh);
    if (block_it == run.block_max_hashes.end()) {
      break;
    }
    const auto upper_it =
        std::upper_bound(block_it, run.block_max_hashes.end(), qh);
    const size_t bf =
        static_cast<size_t>(block_it - run.block_max_hashes.begin());
    const size_t bl =
        std::min(static_cast<size_t>(upper_it - run.block_max_hashes.begin()),
                 num_blocks - 1);
    if (!spans.empty() && bf <= spans.back().b_end) {
      spans.back().b_end = std::max(spans.back().b_end, bl + 1);
    } else {
      spans.push_back(BlockSpan{.b_begin = bf, .b_end = bl + 1});
    }
  }
  constexpr size_t kMaxCoalesceBlocks = 16;
  size_t q_pos = 0;
  for (const BlockSpan& span : spans) {
    for (size_t b = span.b_begin;
         b < span.b_end && q_pos < sorted_unique_hashes.size();
         b += kMaxCoalesceBlocks) {
      const size_t b_stop = std::min(span.b_end, b + kMaxCoalesceBlocks);
      const size_t slot_start = b * kPendingLsmBlockSlots;
      const size_t slot_end =
          std::min(b_stop * kPendingLsmBlockSlots, run.entry_count);
      const size_t slot_count = slot_end - slot_start;
      read_buf->resize(slot_count);
      const uint64_t byte_off =
          static_cast<uint64_t>(slot_start) * sizeof(PendingLsmSlot);
      if (run.segment->store->Read(
              run.segment->segment_id, byte_off, read_buf->data(),
              slot_count * sizeof(PendingLsmSlot)) != Status::kSuccess) {
        return false;
      }
      size_t s_pos = 0;
      while (s_pos < slot_count && q_pos < sorted_unique_hashes.size()) {
        const uint64_t sh = (*read_buf)[s_pos].hash64;
        const uint64_t qh = sorted_unique_hashes[q_pos];
        if (sh < qh) {
          ++s_pos;
        } else if (qh < sh) {
          ++q_pos;
        } else {
          out->push_back((*read_buf)[s_pos].rec_lsn);
          ++s_pos;
        }
      }
    }
  }
  return true;
}

bool TransactionManager::FindPendingLsmWriteViaWal(const Transaction& txn,
                                                   page_id_t root,
                                                   std::string_view key,
                                                   std::string* value,
                                                   bool* deleted) const {
  lsn_t cur = 0;
  lsn_t first = 0;
  lsn_t end_lsn = 0;
  bool has_log = false;
  bool use_index = false;
  const uint64_t target_hash = Transaction::HashPendingLsmKey(root, key);
  std::vector<lsn_t> candidate_lsns;
  std::vector<Transaction::SpilledLsmRun> matching_runs;
  {
    std::scoped_lock guard(txn.chain_mu_);
    cur = txn.PrevLSN();
    first = txn.FirstLSN();
    end_lsn = txn.PrevRecordEndLSN();
    has_log = txn.HasLogRecord();
    if (has_log && cur >= first) {
      const Transaction::PendingWalState* pws = txn.pending_wal_state_.get();
      if (pws != nullptr && !pws->degraded) {
        use_index = true;
        for (const Transaction::PendingLsmSlot& slot : pws->lsm_inline) {
          if (slot.hash64 == target_hash) {
            candidate_lsns.push_back(slot.rec_lsn);
          }
        }
        for (const Transaction::SpilledLsmRun& run : pws->lsm_runs) {
          if (target_hash >= run.min_hash && target_hash <= run.max_hash) {
            matching_runs.push_back(run);
          }
        }
      }
    }
  }
  if (!has_log || cur < first) {
    return false;
  }
  if (use_index) {
    for (const Transaction::SpilledLsmRun& run : matching_runs) {
      if (!Transaction::CollectSingleHashRunLsns(run, target_hash,
                                                 &candidate_lsns)) {
        use_index = false;
        candidate_lsns.clear();
        break;
      }
    }
    matching_runs.clear();
  }
  if (use_index) {
    if (candidate_lsns.empty()) {
      return false;
    }
    std::sort(candidate_lsns.begin(), candidate_lsns.end(), std::greater<>{});
    candidate_lsns.erase(
        std::unique(candidate_lsns.begin(), candidate_lsns.end()),
        candidate_lsns.end());

    auto check_match = [&](const LogRecord& record) -> bool {
      if (record.owner == txn.ID() && record.pid == root && record.key == key &&
          (record.type == LogType::kLsmPut ||
           record.type == LogType::kLsmDelete)) {
        *deleted = record.type == LogType::kLsmDelete;
        *value = *deleted ? std::string() : record.redo_data;
        return true;
      }
      if (record.owner == txn.ID() && record.pid == root &&
          record.LsmBatchContainsKey(key)) {
        *deleted = false;
        value->clear();
        return true;
      }
      return false;
    };

    if (recovery_ != nullptr) {
      for (const lsn_t cand_lsn : candidate_lsns) {
        bool matched = false;
        lsn_t failed_lsn = cand_lsn;
        const auto step = recovery_->ReadWalRecordsAtLsns(
            std::span<const lsn_t>(&cand_lsn, 1), end_lsn,
            [&](lsn_t /*rec_lsn*/, LogRecord& record, size_t bytes_read) {
              RecordWalRereadBytes(bytes_read);
              matched = check_match(record);
              return !matched;
            },
            &failed_lsn, logger_);
        if (step != RecoveryManager::WalScanStep::kRecord) {
          LOG(WARN) << "WAL re-read pending-LSM lookup failed at LSN "
                    << failed_lsn << " for txn " << txn.ID();
          return false;
        }
        if (matched) {
          return true;
        }
      }
      return false;
    }
    LogRecord record;
    for (const lsn_t cand_lsn : candidate_lsns) {
      size_t bytes_read = 0;
      if (!ReadWalRecordAt(cand_lsn, &record, &bytes_read)) {
        return false;
      }
      RecordWalRereadBytes(bytes_read);
      if (check_match(record)) {
        return true;
      }
    }
    return false;
  }

  if (recovery_ != nullptr) {
    bool found = false;
    recovery_->WalkWalRecordsBackward(
        cur,
        [&](lsn_t rec_lsn, LogRecord& record,
            size_t bytes_read) -> std::optional<lsn_t> {
          RecordWalRereadBytes(bytes_read);
          if (record.owner == txn.ID() && record.pid == root &&
              record.key == key &&
              (record.type == LogType::kLsmPut ||
               record.type == LogType::kLsmDelete)) {
            *deleted = record.type == LogType::kLsmDelete;
            *value = *deleted ? std::string() : record.redo_data;
            found = true;
            return std::nullopt;
          }
          if (record.owner == txn.ID() && record.pid == root &&
              record.LsmBatchContainsKey(key)) {
            *deleted = false;
            value->clear();
            found = true;
            return std::nullopt;
          }
          // LSN 0 is a valid first record. The transaction's explicit first
          // LSN, not a zero predecessor, identifies the end of its chain.
          if (rec_lsn == first) {
            return std::nullopt;
          }
          if (record.prev_lsn >= rec_lsn || record.prev_lsn < first) {
            LOG(WARN) << "WAL re-read pending-LSM scan stopped on corrupt "
                         "prev_lsn "
                      << record.prev_lsn << " at LSN " << rec_lsn
                      << " (first=" << first << ") for txn " << txn.ID();
            return std::nullopt;
          }
          return record.prev_lsn;
        },
        logger_);
    return found;
  }
  LogRecord record;
  while (cur >= first) {
    size_t bytes_read = 0;
    if (!ReadWalRecordAt(cur, &record, &bytes_read)) {
      return false;
    }
    RecordWalRereadBytes(bytes_read);
    if (record.owner == txn.ID() && record.pid == root && record.key == key &&
        (record.type == LogType::kLsmPut ||
         record.type == LogType::kLsmDelete)) {
      *deleted = record.type == LogType::kLsmDelete;
      *value = *deleted ? std::string() : record.redo_data;
      return true;
    }
    if (record.owner == txn.ID() && record.pid == root &&
        record.LsmBatchContainsKey(key)) {
      *deleted = false;
      value->clear();
      return true;
    }
    // LSN 0 is a valid first record. The transaction's explicit first LSN,
    // not a zero predecessor, identifies the end of its chain.
    if (cur == first) {
      break;
    }
    if (record.prev_lsn >= cur || record.prev_lsn < first) {
      LOG(WARN) << "WAL re-read pending-LSM scan stopped on corrupt prev_lsn "
                << record.prev_lsn << " at LSN " << cur << " (first=" << first
                << ") for txn " << txn.ID();
      break;
    }
    cur = record.prev_lsn;
  }
  return false;
}

Status TransactionManager::ForEachPendingLsmWriteViaWal(
    const Transaction& txn, page_id_t root, std::string_view key,
    const std::function<void(const LogRecord&)>& fn) const {
  const std::array<std::string_view, 1> keys{key};
  return ForEachPendingLsmWritesBatchViaWal(
      txn, root, keys,
      [&](size_t /*idx*/, const LogRecord& record) { fn(record); });
}

Status TransactionManager::ForEachPendingLsmWritesBatchViaWal(
    const Transaction& txn, page_id_t root,
    std::span<const std::string_view> keys,
    const std::function<void(size_t, const LogRecord&)>& fn) const {
  if (keys.empty() || !fn) {
    return Status::kSuccess;
  }
  Transaction::PendingLsmKeyMatcher matcher(keys);
  std::vector<uint64_t> sorted_hashes;
  sorted_hashes.reserve(keys.size());
  for (const std::string_view k : keys) {
    sorted_hashes.push_back(Transaction::HashPendingLsmKey(root, k));
  }
  std::sort(sorted_hashes.begin(), sorted_hashes.end());
  sorted_hashes.erase(std::unique(sorted_hashes.begin(), sorted_hashes.end()),
                      sorted_hashes.end());

  lsn_t cur = 0;
  lsn_t end_lsn = 0;
  bool has_log = false;
  bool use_index = false;
  std::vector<lsn_t> candidate_lsns;
  std::vector<Transaction::SpilledLsmRun> matching_runs;
  {
    std::scoped_lock guard(txn.chain_mu_);
    cur = txn.FirstLSN();
    end_lsn = txn.PrevRecordEndLSN();
    has_log = txn.HasLogRecord();
    if (has_log) {
      const Transaction::PendingWalState* pws = txn.pending_wal_state_.get();
      if (pws != nullptr && !pws->degraded) {
        use_index = true;
        if (sorted_hashes.size() == 1) {
          const uint64_t only_h = sorted_hashes[0];
          for (const Transaction::PendingLsmSlot& slot : pws->lsm_inline) {
            if (slot.hash64 == only_h) {
              candidate_lsns.push_back(slot.rec_lsn);
            }
          }
        } else {
          for (const Transaction::PendingLsmSlot& slot : pws->lsm_inline) {
            if (std::binary_search(sorted_hashes.begin(), sorted_hashes.end(),
                                   slot.hash64)) {
              candidate_lsns.push_back(slot.rec_lsn);
            }
          }
        }
        const uint64_t min_qh = sorted_hashes.front();
        const uint64_t max_qh = sorted_hashes.back();
        for (const Transaction::SpilledLsmRun& run : pws->lsm_runs) {
          if (max_qh >= run.min_hash && min_qh <= run.max_hash) {
            matching_runs.push_back(run);
          }
        }
      }
    }
  }
  if (!has_log) {
    return Status::kSuccess;
  }
  if (use_index && !matching_runs.empty()) {
    std::vector<Transaction::PendingLsmSlot> read_buf;
    for (const Transaction::SpilledLsmRun& run : matching_runs) {
      if (!Transaction::CollectMultiHashRunLsns(run, sorted_hashes, &read_buf,
                                                &candidate_lsns)) {
        use_index = false;
        candidate_lsns.clear();
        break;
      }
    }
    matching_runs.clear();
  }
  if (use_index) {
    if (candidate_lsns.empty()) {
      return Status::kSuccess;
    }
    std::sort(candidate_lsns.begin(), candidate_lsns.end());
    candidate_lsns.erase(
        std::unique(candidate_lsns.begin(), candidate_lsns.end()),
        candidate_lsns.end());
    if (recovery_ != nullptr) {
      lsn_t failed_lsn = candidate_lsns.front();
      const auto step = recovery_->ReadWalRecordsAtLsns(
          candidate_lsns, end_lsn,
          [&](lsn_t rec_lsn, LogRecord& record, size_t bytes_read) {
            RecordWalRereadBytes(bytes_read);
            if (record.owner == txn.ID()) {
              record.record_lsn = rec_lsn;
              matcher.DispatchRecord(root, record, fn);
            }
            return true;
          },
          &failed_lsn, logger_);
      if (step != RecoveryManager::WalScanStep::kRecord) {
        return StatusError(StatusCode::kIOError,
                           "WAL re-read pending LSM scan failed for txn " +
                               std::to_string(txn.ID()));
      }
      return Status::kSuccess;
    }
    LogRecord record;
    for (const lsn_t lsn : candidate_lsns) {
      size_t bytes_read = 0;
      if (!ReadWalRecordAt(lsn, &record, &bytes_read)) {
        return StatusError(StatusCode::kIOError,
                           "WAL re-read pending LSM scan failed for txn " +
                               std::to_string(txn.ID()));
      }
      RecordWalRereadBytes(bytes_read);
      if (record.owner == txn.ID()) {
        record.record_lsn = lsn;
        matcher.DispatchRecord(root, record, fn);
      }
    }
    return Status::kSuccess;
  }

  const bool walked = WalkWalRecordsForward(
      txn.ID(), cur, end_lsn,
      [&](lsn_t rec_lsn, LogRecord& record) {
        record.record_lsn = rec_lsn;
        matcher.DispatchRecord(root, record, fn);
      },
      "WAL re-read pending LSM scan");
  if (!walked) {
    return StatusError(StatusCode::kIOError,
                       "WAL re-read pending LSM scan failed for txn " +
                           std::to_string(txn.ID()));
  }
  return Status::kSuccess;
}

void TransactionManager::MoveActiveTransaction(Transaction* from,
                                               Transaction* to) {
  // Registry-only update: no shard/chain mutex is acquired here, so there is
  // no second lock to form an acquisition cycle with (docs/lock_order.md 8).
  std::scoped_lock lk(transaction_table_lock);
  if (active_transactions_.empty()) {
    return;
  }
  auto it = active_transactions_.find(from->txn_id_);
  if (it != active_transactions_.end() && it->second == from) {
    it->second = to;
    if (from->IsWounded()) {
      to->Wound();
    }
  }
}

int TransactionManager::ReservationBisectMode() {
  // Diagnostic bisect for the reservation machinery (env
  // TINYLAMB_DISABLE_INDEX_RESERVATION): 0=on, 1=off, 2=no shared map,
  // 3=no per-transaction vector, 4=registration on but admission discount
  // off, 5=discount on but the tree-level drain retry off.
  // Cached per thread against platform::EnvGeneration() so hot paths avoid
  // ProcessEnvironmentMutex()/strtol while reacting immediately to runtime
  // SetEnv/UnsetEnv calls in diagnostic tests.
  thread_local uint64_t cached_gen = 0;
  thread_local int cached_mode = 0;
  const uint64_t gen = ::tinylamb::platform::EnvGeneration();
  if (cached_gen != gen) [[unlikely]] {
    int mode = 0;
    if (const char* env =
            ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_INDEX_RESERVATION");
        env != nullptr) {
      char* parsed_end = nullptr;
      errno = 0;
      const long parsed = std::strtol(env, &parsed_end, 10);
      if (errno == 0 && parsed_end != env && *parsed_end == '\0' &&
          parsed >= 0 && parsed <= std::numeric_limits<int>::max()) {
        mode = static_cast<int>(parsed);
      }
    }
    cached_mode = mode;
    cached_gen = gen;
  }
  return cached_mode;
}

Status TransactionManager::ReserveIndexUndoBytes(Transaction& txn,
                                                 page_id_t pid, size_t bytes) {
  const int mode = ReservationBisectMode();
  if (mode == 1) {
    return Status::kSuccess;
  }
  // Record the claim on the transaction first: ForgetTransaction walks this
  // list to release exactly what this transaction reserved, and clearing it
  // there makes a repeated finish a no-op. Growing the vector can throw; the
  // Status return keeps allocation failure inside this boundary instead of
  // unwinding through a caller that may hold a page latch.
  bool recorded_local = false;
  if (mode != 3) {
    try {
      txn.index_undo_reservations_.emplace_back(pid, bytes);
      recorded_local = true;
    } catch (const std::bad_alloc&) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "cannot record index undo reservation");
    }
  }
  if (mode != 2) {
    try {
      IndexReservationShard& shard =
          index_reservations_[IndexReservationShardIndex(pid)];
      std::scoped_lock lock(shard.mutex);
      auto [page_it, page_inserted] = shard.bytes.try_emplace(pid);
      try {
        auto [owner, inserted] = page_it->second.try_emplace(txn.ID(), 0);
        if (inserted) {
          try {
            ++shard.owner_pages[txn.ID()];
          } catch (...) {
            page_it->second.erase(owner);
            throw;
          }
          index_reservation_owner_entries_.fetch_add(1,
                                                     std::memory_order_acq_rel);
        }
        owner->second += bytes;
      } catch (...) {
        if (page_inserted && page_it->second.empty()) {
          shard.bytes.erase(page_it);
        }
        throw;
      }
    } catch (const std::bad_alloc&) {
      if (recorded_local) {
        txn.index_undo_reservations_.pop_back();
      }
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "cannot record index undo reservation");
    }
  }
  return Status::kSuccess;
}

size_t TransactionManager::IndexUndoReservedBytes(page_id_t pid,
                                                  txn_id_t self) const {
  const int bisect = ReservationBisectMode();
  if (bisect != 0 && bisect != 5) {
    return 0;
  }
  const IndexReservationShard& shard =
      index_reservations_[IndexReservationShardIndex(pid)];
  std::scoped_lock lock(shard.mutex);
  const auto found = shard.bytes.find(pid);
  if (found == shard.bytes.end()) {
    return 0;
  }
  size_t total = 0;
  for (const auto& [owner, bytes] : found->second) {
    if (owner != self) {
      total += static_cast<size_t>(bytes);
    }
  }
  return total;
}

Status TransactionManager::WaitForIndexReservationDrain(
    page_id_t pid, txn_id_t self, std::chrono::milliseconds limit) const {
  if (GetDeadlockPolicy() == DeadlockPolicy::kNoWait) {
    limit = std::chrono::milliseconds(0);
  }
  const IndexReservationShard& shard =
      index_reservations_[IndexReservationShardIndex(pid)];
  const auto deadline = std::chrono::steady_clock::now() + limit;
  // |foreign| assumes shard.mutex is already held (the query method re-locks,
  // which a non-recursive mutex forbids). Only this one shard mutex is held
  // while waiting on its cv; no transaction-table lock is nested here, so
  // the wait cannot contribute to an ABBA cycle (docs/lock_order.md 6).
  const auto foreign = [&]() -> size_t {
    const auto found = shard.bytes.find(pid);
    if (found == shard.bytes.end()) {
      return 0;
    }
    size_t total = 0;
    for (const auto& [owner, bytes] : found->second) {
      if (owner != self) {
        total += static_cast<size_t>(bytes);
      }
    }
    return total;
  };
  std::unique_lock lock(shard.mutex);
  if (foreign() == 0) {
    return Status::kSuccess;
  }
  IntentWaiterSlotGuard waiter_slot(this, limit.count() > 0);
  if (limit.count() > 0 && !waiter_slot.Acquired()) {
    return StatusError(StatusCode::kConflicts,
                       "index-undo reservation drain timed out");
  }
  while (foreign() != 0) {
    if (shard.released.wait_until(lock, deadline) == std::cv_status::timeout) {
      return foreign() == 0
                 ? Status::kSuccess
                 : StatusError(StatusCode::kConflicts,
                               "index-undo reservation drain timed out");
    }
  }
  return Status::kSuccess;
}

bool TransactionManager::HasForeignIndexReservations(txn_id_t self) const {
  // Fast path: drained reservations need no shard locks at all. This is the
  // common re-evaluation outcome for drain waiters (every 25 ms slice plus
  // the deadline check), and previously cost 64 mutex acquisitions.
  if (index_reservation_owner_entries_.load(std::memory_order_acquire) == 0) {
    return false;
  }
  for (const IndexReservationShard& shard : index_reservations_) {
    std::scoped_lock lock(shard.mutex);
    if (shard.owner_pages.size() > 1 ||
        (!shard.owner_pages.empty() && !shard.owner_pages.contains(self))) {
      return true;
    }
  }
  return false;
}

Status TransactionManager::WaitForAllIndexReservationsDrain(
    txn_id_t self, std::chrono::milliseconds limit) const {
  return WaitForAllIndexReservationsDrain(self, limit, nullptr);
}

Status TransactionManager::WaitForAllIndexReservationsDrain(
    txn_id_t self, std::chrono::milliseconds limit,
    const Transaction* watcher) const {
  // A single-threaded session executor cannot drive reservation owners while
  // parked here. Match write-intent admission's no-wait policy: callers may
  // still attempt an operation that fits, but a required drain must conflict
  // immediately. Undo-byte admission itself remains unchanged.
  if (GetDeadlockPolicy() == DeadlockPolicy::kNoWait) {
    limit = std::chrono::milliseconds(0);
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
  IntentWaiterSlotGuard waiter_slot(this, limit.count() > 0);
  if (limit.count() > 0 && !waiter_slot.Acquired()) {
    return StatusError(StatusCode::kConflicts,
                       "index-undo reservation drain timed out");
  }
  const auto deadline = std::chrono::steady_clock::now() + limit;
  std::unique_lock drain_lock(reservation_drain_mu_);
  const auto wait_started = std::chrono::steady_clock::now();
  bool diagnosed = false;
  uint64_t last_checked_epoch = 0;
  bool need_check = true;
  // Single predicate evaluation per iteration: the loop head re-checks the
  // drain state when a release has occurred since the last scan, so a release
  // that lands right on the deadline still succeeds while unchanged 25 ms
  // timer slices avoid re-locking all 64 shards.
  while (true) {
    const uint64_t release_epoch =
        reservation_release_epoch_.load(std::memory_order_acquire);
    if (need_check || release_epoch != last_checked_epoch) {
      last_checked_epoch = release_epoch;
      need_check = false;
      if (!HasForeignIndexReservations(self)) {
        return Status::kSuccess;
      }
    }
    if (std::chrono::steady_clock::now() >= deadline) {
      // Deadline with the foreign reservations still held: give up and let
      // the caller surface its honest kNoSpace.
      return StatusError(StatusCode::kConflicts,
                         "index-undo reservation drain timed out");
    }
    // Diagnostic (round 9): a drain that outlives 200 ms is a stall
    // precursor -- every waiter parked here holds its own row intents, so
    // its queue multiplies the damage. Name the foreign owners once per
    // wait so the postmortem can chain holder -> reservation owner. The
    // sliced wait below is what makes this reachable at all: a plain
    // wait_until(deadline) that is never notified only re-evaluates at the
    // deadline, so a multi-second stall produced no diagnostic line.
    if (!diagnosed && std::chrono::steady_clock::now() - wait_started >
                          std::chrono::milliseconds(200)) {
      diagnosed = true;
      LOG(WARN) << "index-undo drain slow: waiter txn " << self << " sees "
                << DebugDumpAllIndexReservations(self);
    }
    if (watcher != nullptr) {
      watcher->DebugSetPhase("reservation-drain");
    }
    // Sliced wait: a wounded transaction must abandon the drain promptly
    // (its abort releases every reservation it holds, which is frequently
    // the event everyone else is waiting for), and the slice re-arms the
    // stall diagnostic even when no release notification ever arrives.
    const auto wake_by = std::min(deadline, std::chrono::steady_clock::now() +
                                                std::chrono::milliseconds(25));
    reservation_drain_cv_.wait_until(drain_lock, wake_by);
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
  const IndexReservationShard& shard =
      index_reservations_[IndexReservationShardIndex(pid)];
  std::scoped_lock lock(shard.mutex);
  const auto found = shard.bytes.find(pid);
  if (found == shard.bytes.end()) {
    // T2110: the sister DebugDumpVersionChains renders "no state for this
    // page" as an empty string (and its test pins that); "(none)" split one
    // debug convention across two dumps.  Empty means empty everywhere.
    return {};
  }
  std::string out;
  for (const auto& [owner, bytes] : found->second) {
    out += " txn" + std::to_string(owner) + ":" + std::to_string(bytes);
  }
  return out;
}

std::string TransactionManager::DebugDumpAllIndexReservations(
    txn_id_t except) const {
  std::string out;
  size_t foreign_entries = 0;
  for (const IndexReservationShard& shard : index_reservations_) {
    std::scoped_lock lock(shard.mutex);
    for (const auto& [pid, owners] : shard.bytes) {
      for (const auto& [owner, bytes] : owners) {
        if (owner == except) {
          continue;
        }
        if (out.empty()) {
          out = "foreign reservations:";
        }
        ++foreign_entries;
        out += " {page " + std::to_string(pid) + " txn " +
               std::to_string(owner) + " " + std::to_string(bytes) + "B";
        {
          // Reservation shard mutex -> transaction table lock is the allowed
          // direction for diagnostics (docs/lock_order.md 6 / "Timeout
          // diagnostics"); the reverse order is never taken anywhere.
          std::scoped_lock registry_lock(transaction_table_lock);
          const auto active = active_transactions_.find(owner);
          if (active == active_transactions_.end()) {
            out += " NOT-IN-REGISTRY";
          } else if (active->second != nullptr) {
            out += std::string(active->second->IsAbortStarted() ? " aborting"
                               : active->second->IsFinished()   ? " finished"
                                                                : " running");
            if (const char* phase = active->second->debug_phase_.load(
                    std::memory_order_relaxed)) {
              out += std::string(" phase=") + phase;
            }
          }
        }
        out += "}";
      }
    }
  }
  return out.empty() ? "(no foreign reservations)"
                     : out + " entries=" + std::to_string(foreign_entries);
}

void TransactionManager::ReleaseIndexUndoReservations(Transaction& txn) {
  if (txn.index_undo_reservations_.empty()) {
    return;
  }
  bool released_owner_entry = false;
  for (const auto& [pid, bytes] : txn.index_undo_reservations_) {
    IndexReservationShard& shard =
        index_reservations_[IndexReservationShardIndex(pid)];
    std::scoped_lock lock(shard.mutex);
    const auto page = shard.bytes.find(pid);
    if (page == shard.bytes.end()) {
      continue;
    }
    const auto owner = page->second.find(txn.ID());
    if (owner == page->second.end()) {
      continue;
    }
    if (owner->second > bytes) {
      owner->second -= bytes;
    } else {
      page->second.erase(owner);
      const auto summary = shard.owner_pages.find(txn.ID());
      if (summary == shard.owner_pages.end() || summary->second == 0) {
        // assert() disappears in NDEBUG builds; silently dereferencing end()
        // or underflowing the counter would corrupt the accounting. Do not
        // decrement the global owner-entry counter or bump the release epoch
        // when no accounted summary entry exists, or size_t underflows to
        // SIZE_MAX and permanently disables the == 0 fast path.
        LOG(ERROR) << "missing index-undo owner summary on release";
        if (summary != shard.owner_pages.end()) {
          shard.owner_pages.erase(summary);
        }
      } else {
        if (--summary->second == 0) {
          shard.owner_pages.erase(summary);
        }
        index_reservation_owner_entries_.fetch_sub(1,
                                                   std::memory_order_acq_rel);
        released_owner_entry = true;
      }
      if (page->second.empty()) {
        shard.bytes.erase(page);
      }
    }
    shard.released.notify_all();
  }
  if (released_owner_entry) {
    reservation_release_epoch_.fetch_add(1, std::memory_order_release);
  }
  {
    std::scoped_lock drain_lock(reservation_drain_mu_);
  }
  reservation_drain_cv_.notify_all();
  // Clearing here makes the release idempotent: ForgetTransaction can run
  // twice for one transaction (finish path, then destructor), and a second
  // full release would under-count other mutators of the same page.
  txn.index_undo_reservations_.clear();
}

void TransactionManager::ForgetTransaction(Transaction& txn) noexcept {
  ReleaseIndexUndoReservations(txn);
  // The registry lock here and the gc_mutex_ wake below are separate scoped
  // sections -- they are never held at the same time, so their order in this
  // function cannot form a cycle (docs/lock_order.md 6/8).
  {
    std::scoped_lock lk(transaction_table_lock);
    if (!active_transactions_.empty()) {
      active_transactions_.erase(txn.txn_id_);
    }
    active_snapshots_.erase(txn.txn_id_);
  }
  if (page_manager_ != nullptr) {
    const TransactionStatus status =
        txn.status_.load(std::memory_order_acquire);
    const TableTailResolution resolution =
        status == TransactionStatus::kCommitted
            ? TableTailResolution::kPublish
            : (fail_stop_.load(std::memory_order_acquire)
                   ? TableTailResolution::kPoison
                   : TableTailResolution::kDiscard);
    page_manager_->ResolveTableTailReservations(txn.txn_id_, resolution);
  }
  // GC no longer runs on the commit critical path: the background worker
  // picks the work up (threshold-driven) within a few milliseconds.
  if (!txn.IsReadOnly()) {
    const uint64_t pending =
        commits_since_gc_.fetch_add(1, std::memory_order_relaxed) + 1;
    if (pending == kGcCommitThreshold) {
      // Wake the (notify-driven) GC worker promptly at the threshold. The
      // mutex is released before notify_all, so no lock is held across the
      // wakeup and there is no nested acquisition here.
      {
        std::scoped_lock wake(gc_mutex_);
      }
      gc_cv_.notify_all();
    }
  }
}

void TransactionManager::GarbageCollectVersions(
    mvcc::GcSweepWakeupFence* out_fence, bool* out_fence_valid,
    bool force_full_scan) {
  if (out_fence_valid != nullptr) {
    *out_fence_valid = false;
  }
  std::optional<uint64_t> oldest_snapshot;
  txn_id_t oldest_snapshot_txn = 0;
  uint64_t gc_horizon = 0;
  lsn_t durable_lsn = std::numeric_limits<lsn_t>::max();
  // Snapshot the active-snapshot floor, the stable commit frontier, and the
  // WAL durability frontier atomically under transaction_table_lock before
  // acquiring any shard mutex (keeping docs/lock_order.md rule 6). Any reader
  // calling Begin() after this lock is released observes
  // snapshot_ts >= stable_ts >= gc_horizon, so versions committed after
  // gc_horizon cannot be reclaimed out from under a newly started reader.
  {
    std::scoped_lock lock(transaction_table_lock);
    const uint64_t stable_ts =
        stable_timestamp_.load(std::memory_order_acquire);
    for (const auto& [id, snapshot] : active_snapshots_) {
      if (!oldest_snapshot || snapshot < *oldest_snapshot) {
        oldest_snapshot = snapshot;
        oldest_snapshot_txn = id;
      }
    }
    gc_horizon =
        oldest_snapshot ? std::min(*oldest_snapshot, stable_ts) : stable_ts;
    if (logger_ != nullptr) {
      durable_lsn = logger_->DurableLSN();
    }
  }

  bool saw_pending_chain = false;
  auto collect_shard = [&](VersionShard& shard, bool record_fence) {
    std::vector<std::shared_ptr<const SpilledVersionSegment>> deferred_drops;
    {
      std::scoped_lock lock(shard.mutex);
      for (auto chain_iter = shard.versions.begin();
           chain_iter != shard.versions.end();) {
        VersionChain& chain = chain_iter->second;
        const bool latest_commit_durable =
            chain.committed.empty() || chain.committed.back().commit_lsn == 0 ||
            chain.committed.back().commit_lsn <= durable_lsn;
        // The heap page is the authoritative latest image. Once no active or
        // future snapshot can need an older image (every snapshot is >=
        // gc_horizon), retaining the latest committed value here is both
        // redundant and disastrous for OLTP: GC would scan every row ever
        // loaded on every pass. A deleted row needs no tombstone for future
        // snapshots either -- its physical slot/index entry is gone.
        if (!chain.pending && latest_commit_durable &&
            (chain.committed.empty() ||
             chain.committed.back().begin_ts <= gc_horizon)) {
          ReleaseChainPayloadBytes(chain);
          CollectChainSpilledSegments(&chain, &deferred_drops);
          const RowPosition erased_rp = chain_iter->first;
          chain_iter = shard.versions.erase(chain_iter);
          ForgetVersionChain(erased_rp);
          continue;
        }
        {
          size_t drop_count = 0;
          while (chain.committed.size() - drop_count > 1 &&
                 chain.committed[drop_count + 1].begin_ts <= gc_horizon) {
            ReleaseVersionPayloadBytes(
                chain.committed[drop_count].payload.InlineBytes());
            CollectVersionSpilledSegment(&chain.committed[drop_count].payload,
                                         &deferred_drops);
            ++drop_count;
          }
          if (drop_count > 0) {
            chain.committed.erase(chain.committed.begin(),
                                  chain.committed.begin() +
                                      static_cast<std::ptrdiff_t>(drop_count));
          }
        }
        if (!chain.pending && chain.committed.empty()) {
          CollectChainSpilledSegments(&chain, &deferred_drops);
          const RowPosition erased_rp = chain_iter->first;
          chain_iter = shard.versions.erase(chain_iter);
          ForgetVersionChain(erased_rp);
          continue;
        }
        if (record_fence) {
          if (chain.pending) {
            saw_pending_chain = true;
          } else if (!chain.committed.empty()) {
            const std::optional<uint64_t> second_ts =
                chain.committed.size() >= 2
                    ? std::optional<uint64_t>(chain.committed[1].begin_ts)
                    : std::nullopt;
            const CommittedVersion& last = chain.committed.back();
            out_fence->ObserveEndpoints(
                second_ts,
                mvcc::GcVersionStamp{.ts = last.begin_ts,
                                     .lsn = last.commit_lsn},
                /*pending=*/false);
          }
        }
        ++chain_iter;
      }
    }
    deferred_drops.clear();
  };

  // Adaptive pass width: a small version space is swept in one full pass
  // (prompt reclamation at the scale tests and light OLTP run at), while a
  // large one is swept in rotating shard windows -- a full scan of millions
  // of chains every kGcCommitThreshold commits would grow the GC worker's
  // shard-lock interference with commit/read hot paths linearly with
  // database size, forever. The cursor advances by exactly the window size,
  // so consecutive passes tile the shard array without gaps.
  uint64_t total_chains = 0;
  for (const auto& slot : page_chain_counts_) {
    total_chains +=
        static_cast<uint64_t>(slot.value.load(std::memory_order_relaxed));
  }
  const size_t shards_this_pass =
      (force_full_scan || total_chains <= kGcFullScanChainLimit)
          ? kVersionShardCount
          : std::max(kVersionShardCount / kGcPassDivisor, size_t{1});
  const bool full_scan = (shards_this_pass == kVersionShardCount);
  const bool record_fence = full_scan && out_fence != nullptr;
  const size_t begin_shard =
      gc_cursor_.fetch_add(shards_this_pass, std::memory_order_relaxed) %
      kVersionShardCount;
  for (size_t i = 0; i < shards_this_pass; ++i) {
    collect_shard(version_shards_[(begin_shard + i) % kVersionShardCount],
                  record_fence);
  }
  if (record_fence && out_fence_valid != nullptr && !saw_pending_chain) {
    *out_fence_valid = true;
  }
  uint64_t remaining_chains = 0;
  for (const auto& slot : page_chain_counts_) {
    remaining_chains +=
        static_cast<uint64_t>(slot.value.load(std::memory_order_relaxed));
  }
  if (remaining_chains == 0) {
    ResetActiveVersionSegmentIfIdle();
  } else if (version_payload_resident_bytes_.load(std::memory_order_relaxed) >
             EffectiveVersionSpillThresholdBytes()) {
    MaybeSpillColdVersionPayloads();
  }
  MaybeWarnGcPin(oldest_snapshot, oldest_snapshot_txn, remaining_chains);
}

// Rate-limited warning for the one MVCC condition that can silently consume
// memory for months on a long-lived process: a transaction (or a leaked
// snapshot) whose snapshot_ts stays far below the commit frontier pins every
// version newer than it, so chains grow without bound no matter how many GC
// passes run. One warning per interval names the transaction so an operator
// can find and finish it.
void TransactionManager::MaybeWarnGcPin(
    const std::optional<uint64_t>& oldest_snapshot,
    txn_id_t oldest_snapshot_txn, uint64_t total_chains) {
  const uint64_t chain_limit =
      gc_pin_warn_chain_limit_.load(std::memory_order_relaxed);
  if (!oldest_snapshot || total_chains <= chain_limit) {
    return;
  }
  const uint64_t commit_ts = commit_timestamp_.load(std::memory_order_relaxed);
  // A snapshot timestamp ahead of the commit frontier (embedded timestamp
  // seeding, restart edge cases) must not wrap the unsigned subtraction
  // into a nonsense "commits behind" age.
  if (*oldest_snapshot > commit_ts) {
    return;
  }
  const uint64_t age = commit_ts - *oldest_snapshot;
  if (age < gc_pin_warn_age_commits_.load(std::memory_order_relaxed)) {
    return;
  }
  const int64_t now_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count();
  int64_t last = last_gc_pin_warn_ms_.load(std::memory_order_relaxed);
  if ((last != 0 && now_ms - last < kGcPinWarnInterval.count()) ||
      !last_gc_pin_warn_ms_.compare_exchange_weak(
          last, now_ms == 0 ? 1 : now_ms, std::memory_order_relaxed)) {
    return;
  }
  gc_pin_warn_count_.fetch_add(1, std::memory_order_relaxed);
  LOG(WARN) << "MVCC version GC is pinned: " << total_chains
            << " chains retained for snapshot ts " << *oldest_snapshot
            << " (transaction " << oldest_snapshot_txn << ", " << age
            << " commits behind the frontier). A long-running or leaked "
               "transaction keeps every intermediate version alive; finish "
               "or roll it back to release the backlog.";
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
  if (fail_stop_.load(std::memory_order_acquire)) {
    return StatusError(StatusCode::kIOError,
                       "transaction manager is fail-stopped");
  }
  if (logger_ == nullptr) {
    return StatusError(StatusCode::kIOError, "no WAL configured");
  }
  // Reuse a per-thread scratch buffer instead of LogRecord::Serialize(): the
  // WAL append is a hot path and Logger::AddLog copies the payload under its
  // enqueue latch before returning, so a view of this buffer never escapes.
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
