/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/query_grant.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"

namespace tinylamb {

TEST(QueryGrantTest, PoolFloorsProtectGuaranteedMinimums) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions):
                       // scope-owned cleanup.
    ProcessMemoryBudget& budget;
    ~ResetGuard() { budget.ResetForTest(0); }
  } reset_guard{b};
  b.ResetForTest(/*limit_bytes=*/1000, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  // M_t = 800. Floors: storage 200 (25%), query 200 (25%), tx 40 (5%).
  b.SetPoolFloorsForTest(200, 0, 200, 40);

  // Storage cannot consume more than M_t - (query_floor + tx_floor) = 560.
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kStorage, 561));
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, 560));

  // Query and Tx floors remain guaranteed!
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 200));
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kTx, 40));
  EXPECT_EQ(b.TotalUsed(), 800U);

  b.Release(MemoryPoolKind::kStorage, 560);
  b.Release(MemoryPoolKind::kQuery, 200);
  b.Release(MemoryPoolKind::kTx, 40);
  b.ResetForTest(0);
}

TEST(QueryGrantTest, ReclaimHooksExecuteInOrderOnPressure) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  // ASSERT below must not strand the 800 bytes reserved on the global budget:
  // a later test would then start with an unexpectedly depleted allowance.
  struct
      ResetBudgetOnExit {  // NOLINT(cppcoreguidelines-special-member-functions):
                           // scope-owned cleanup.
    ProcessMemoryBudget& budget;
    ~ResetBudgetOnExit() { budget.ResetForTest(0); }
  } reset{b};
  b.ResetForTest(/*limit_bytes=*/1000, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 400));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, 400));

  std::vector<ReclaimStage> order;
  ScopedReclaimHook col_hook(ReclaimStage::kColumnar, [&](size_t need) {
    order.push_back(ReclaimStage::kColumnar);
    const size_t freed = std::min<size_t>(400, need);
    b.Release(MemoryPoolKind::kColumnar, freed);
    return freed;
  });
  ScopedReclaimHook st_hook(ReclaimStage::kCleanStorage, [&](size_t need) {
    order.push_back(ReclaimStage::kCleanStorage);
    const size_t freed = std::min<size_t>(400, need);
    b.Release(MemoryPoolKind::kStorage, freed);
    return freed;
  });

  // Need 600 bytes -> reclaims 400 from columnar first, then 200 from storage.
  Status st;
  EXPECT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, 600, &st));
  ASSERT_EQ(order.size(), 2U);
  EXPECT_EQ(order[0], ReclaimStage::kColumnar);
  EXPECT_EQ(order[1], ReclaimStage::kCleanStorage);

  // Insufficient even after exhausting everything -> kMemoryLimitExceeded.
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, 900, &st));
  EXPECT_EQ(st.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_NE(st.GetMessage().find("query"), std::string::npos);

  col_hook.Reset();
  st_hook.Reset();
  b.Release(MemoryPoolKind::kStorage, b.StorageUsed());
  b.Release(MemoryPoolKind::kQuery, b.QueryUsed());
  b.ResetForTest(0);
}

TEST(QueryGrantTest, CoordinatorAdmitsWaitsWakesAndTimesOut) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/1000, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  QueryMemoryCoordinator coord(&b);

  // Zero-preferred point query never blocks.
  auto point = coord.AcquireGrant(0);
  ASSERT_TRUE(point.HasValue());
  EXPECT_EQ(point.Value().GrantedBytes(), 0U);

  // Hold 600 bytes out of 800 soft cap.
  auto g1 = coord.AcquireGrant(600, 600, /*wait_timeout_ms=*/50);
  ASSERT_TRUE(g1.HasValue());
  EXPECT_EQ(g1.Value().GrantedBytes(), 600U);

  // Requesting 500 min when only 200 free must time out with
  // kMemoryLimitExceeded.
  auto g_timeout = coord.AcquireGrant(500, 500, /*wait_timeout_ms=*/30);
  EXPECT_FALSE(g_timeout.HasValue());
  EXPECT_EQ(g_timeout.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);

  // Releasing g1 asynchronously unblocks g2 waiting for 500 bytes.
  std::thread releaser([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    g1.Value().ReleaseGrant();
  });
  // Bounded wait: uint64_t::max would hang past the 60s ctest limit if the
  // releaser thread never runs; 30s is ample headroom over the 15ms release.
  auto g2 = coord.AcquireGrant(500, 500, /*wait_timeout_ms=*/30000);
  releaser.join();
  ASSERT_TRUE(g2.HasValue());
  EXPECT_EQ(g2.Value().GrantedBytes(), 500U);

  g2.Value().ReleaseGrant();
  b.ResetForTest(0);
}

// P1842 (stress/TSan pin): ~QueryMemoryCoordinator must stay safe against
// an in-flight release listener holding the stale registration copy. The
// listener now captures a weak_ptr to a heap-owned condition_variable, so a
// late notify locks nothing instead of touching the freed object. With the
// old raw [this] capture TSan builds report the race/UAF on this loop; plain
// builds exercise it as a never-crash guard.
TEST(QueryGrantTest, CoordinatorDestroyedWhileReleaseListenersFire) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/1U << 20, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  std::atomic<bool> stop{false};
  std::thread churn([&] {
    // Come and go repeatedly while registered on the shared budget: each
    // death unregisters, but a concurrent release may already hold a copy of
    // the previous listener view.
    while (!stop.load(std::memory_order_relaxed)) {
      QueryMemoryCoordinator coord(&b);
      (void)coord.AcquireGrant(0);
    }
  });
  const ScopeExit cleanup([&] {
    stop.store(true, std::memory_order_relaxed);
    churn.join();
    b.ResetForTest(0);
  });
  // Coordinator listeners run only while an active waiter is registered.
  ProcessMemoryBudget::ScopedReleaseWait waiter(&b);
  for (int i = 0; i < 20000; ++i) {
    // Exercise concurrent writers as well as notifications on old views.
    QueryMemoryCoordinator keeper(&b);
    auto grant = keeper.AcquireGrant(1024, 1024, /*wait_timeout_ms=*/5000);
    ASSERT_TRUE(grant.HasValue()) << "iteration " << i;
    grant.Value().ReleaseGrant();  // runs NotifyReleaseListeners()
  }
}

TEST(QueryGrantTest, LocalBatchCacheKeepsReservationsRepresentable) {
  QueryMemoryGrant grant;
  QueryMemoryGrant::LocalBatchCache cache(&grant);
  constexpr size_t max_bytes = std::numeric_limits<size_t>::max();
  ASSERT_TRUE(cache.Reserve(max_bytes - 1));
  cache.Release(1);
  ASSERT_TRUE(cache.Reserve(1));
  EXPECT_FALSE(cache.Reserve(2));
  EXPECT_EQ(cache.HeldBytes(), max_bytes - 1);
  cache.ReleaseAll();
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(QueryGrantTest, LocalBatchCacheAbsorbMovesHeldBytesWithoutGrantTraffic) {
  QueryMemoryGrant grant;
  QueryMemoryGrant::LocalBatchCache dst(&grant, 4096);
  QueryMemoryGrant::LocalBatchCache src(&grant, 4096);
  ASSERT_TRUE(dst.Reserve(1000));
  ASSERT_TRUE(src.Reserve(3000));
  const size_t used_before = grant.UsedBytes();
  const size_t src_cached = src.CachedBytes();

  dst.Absorb(std::move(src));

  EXPECT_EQ(dst.HeldBytes(), 4000U);
  EXPECT_EQ(src.HeldBytes(), 0U);  // NOLINT(bugprone-use-after-move)
  EXPECT_EQ(src.CachedBytes(), 0U);
  EXPECT_EQ(grant.UsedBytes(), used_before - src_cached);
  dst.ReleaseAll();
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(QueryGrantTest, DynamicSharingLocalBatchCacheAndEffectiveDop) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/10000000, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  QueryMemoryCoordinator coord(&b);
  auto g_or = coord.AcquireGrant(size_t{4} << 20, size_t{1} << 20, 50);
  ASSERT_TRUE(g_or.HasValue());
  QueryMemoryGrant grant = g_or.MoveValue();

  {
    auto c1 = grant.TrackActiveConsumer();
    auto c2 = grant.TrackActiveConsumer();
    EXPECT_EQ(grant.ActiveConsumerCount(), 2U);
    EXPECT_EQ(grant.OperatorBudgetBytes(size_t{256} << 10), size_t{2} << 20);
  }
  EXPECT_EQ(grant.ActiveConsumerCount(), 0U);
  EXPECT_EQ(grant.OperatorBudgetBytes(size_t{256} << 10), size_t{4} << 20);

  // Local batch cache caches refills and returns unused excess.
  {
    QueryMemoryGrant::LocalBatchCache cache(&grant, size_t{64} << 10);
    EXPECT_TRUE(cache.Reserve(1024));
    EXPECT_EQ(grant.UsedBytes(), size_t{64} << 10);
    EXPECT_EQ(cache.HeldBytes(), 1024U);
    cache.Release(1024);
  }
  EXPECT_EQ(grant.UsedBytes(), 0U);

  // DOP scales down cleanly when B_op / W < B_min.
  EXPECT_EQ(QueryMemoryGrant::ComputeEffectiveDop(32, size_t{1} << 20,
                                                  size_t{256} << 10),
            4U);
  EXPECT_EQ(QueryMemoryGrant::ComputeEffectiveDop(8, size_t{64} << 10,
                                                  size_t{256} << 10),
            1U);

  grant.ReleaseGrant();
  b.ResetForTest(0);
}

TEST(QueryGrantTest, ConstructorsAreNoexceptAndIssueValidToken) {
  static_assert(std::is_nothrow_default_constructible_v<QueryMemoryGrant>);
  static_assert(std::is_nothrow_move_constructible_v<QueryMemoryGrant>);
  static_assert(std::is_nothrow_move_assignable_v<QueryMemoryGrant>);

  QueryMemoryGrant empty;

  EXPECT_TRUE(empty.Unlimited());
  EXPECT_FALSE(empty.LifetimeToken().expired());
}

TEST(QueryGrantTest, SpillableQueryReclaimHookSignalsAndReturnsUnusedGrant) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(size_t{4} << 20);
  QueryMemoryCoordinator coord(&b);

  auto g1_or = coord.AcquireGrant(size_t{2} << 20, size_t{512} << 10, 50);
  ASSERT_TRUE(g1_or.HasValue());
  QueryMemoryGrant g1 = g1_or.MoveValue();
  ASSERT_GT(g1.GrantedBytes(), size_t{256} << 10);
  EXPECT_FALSE(g1.SpillRequested());

  // Requesting more than the remaining query pool triggers synchronous MB-1
  // trim of idle grant credit down to the 64 KiB retain floor.
  Status oom;
  EXPECT_FALSE(b.TryReserveWithReclaim(
      MemoryPoolKind::kQuery, b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery),
      &oom));
  EXPECT_EQ(g1.GrantedBytes(), size_t{64} << 10);
  EXPECT_FALSE(g1.SpillRequested());

  // Foreground non-query reservation succeeds synchronously from reclaimed
  // idle query grant credit without waiting for the query to poll.
  EXPECT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kTx, size_t{2} << 20));
  b.Release(MemoryPoolKind::kTx, size_t{2} << 20);

  g1.ReleaseGrant();
  b.ResetForTest(0);
}

TEST(QueryGrantTest, ActiveWaitersStayZeroOnFastPathAndWakeUnderContention) {
  auto& b = ProcessMemoryBudget::Global();
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ProcessMemoryBudget& budget;
    ~ResetGuard() { budget.ResetForTest(0); }
  } reset_guard{b};
  b.ResetForTest(/*limit_bytes=*/1000, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  QueryMemoryCoordinator coord(&b);

  auto fast = coord.AcquireGrant(600, 600, /*wait_timeout_ms=*/50);
  ASSERT_TRUE(fast.HasValue());
  EXPECT_EQ(b.ActiveReleaseWaiters(), 0U);

  auto zero_timeout = coord.AcquireGrant(500, 500, /*wait_timeout_ms=*/0);
  EXPECT_FALSE(zero_timeout.HasValue());
  EXPECT_EQ(b.ActiveReleaseWaiters(), 0U);

  std::atomic<bool> acquired{false};
  std::thread waiter([&] {
    auto g = coord.AcquireGrant(500, 500, /*wait_timeout_ms=*/5000);
    if (g.HasValue()) {
      acquired.store(true, std::memory_order_release);
      g.Value().ReleaseGrant();
    }
  });
  for (int i = 0; i < 200 && b.ActiveReleaseWaiters() == 0U; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  fast.Value().ReleaseGrant();
  waiter.join();

  EXPECT_TRUE(acquired.load(std::memory_order_acquire));
  EXPECT_EQ(b.ActiveReleaseWaiters(), 0U);
}

TEST(QueryGrantTest,
     ReclaimPreservesTargetWhenGrantIsFullAndEnforcesZeroLimit) {
  auto& b = ProcessMemoryBudget::Global();
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ProcessMemoryBudget& budget;
    ~ResetGuard() { budget.ResetForTest(0); }
  } reset_guard{b};
  b.ResetForTest(/*limit_bytes=*/size_t{4} << 20, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  QueryMemoryCoordinator coord(&b);
  auto g_or = coord.AcquireGrant(size_t{1} << 20, size_t{1} << 20, 50);
  ASSERT_TRUE(g_or.HasValue());
  QueryMemoryGrant grant = g_or.MoveValue();
  const size_t full = grant.GrantedBytes();
  const size_t first_release = full / 2;
  const size_t second_release = full - first_release;
  OocQueryMetrics query, stage;
  OocQueryScope outer(&query);
  ASSERT_TRUE(grant.TryConsume(full - 1));
  {
    OocQueryScope inner(&stage);
    QueryMemoryGrant::LocalBatchCache cache(&grant, 4096);
    ASSERT_TRUE(cache.Reserve(1));
    EXPECT_EQ(grant.UsedBytes(), full);
  }
  EXPECT_EQ(stage.Snapshot().grant_denials, 1U);
  EXPECT_EQ(stage.Snapshot().max_denied_bytes, 4096U);
  ASSERT_TRUE(grant.TryConsume(1));
  Status oom;
  EXPECT_FALSE(b.TryReserveWithReclaim(
      MemoryPoolKind::kQuery, b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery),
      &oom));
  ASSERT_TRUE(grant.SpillRequested());

  EXPECT_EQ(grant.ReleaseUnusedGrantForReclaim(0), 0U);
  EXPECT_EQ(grant.GrantedBytes(), full);

  grant.ReleaseConsumed(first_release);
  EXPECT_EQ(grant.ReleaseUnusedGrantForReclaim(0), first_release);
  EXPECT_EQ(grant.GrantedBytes(), second_release);

  grant.ReleaseConsumed(second_release);
  EXPECT_EQ(grant.ReleaseUnusedGrantForReclaim(0), second_release);
  EXPECT_EQ(grant.GrantedBytes(), 0U);
  EXPECT_FALSE(grant.Unlimited());
  EXPECT_FALSE(grant.TryConsume(1));
  // A limited grant trimmed to 0 never reports 0 ("no budget").
  EXPECT_EQ(grant.OperatorBudgetBytes(), 1U);
  EXPECT_EQ(grant.OperatorBudgetBytes(4096), 4096U);

  grant.ReleaseGrant();
  EXPECT_FALSE(grant.TryConsume(8192));
  EXPECT_EQ(query.Snapshot().grant_denials, 3U);
  EXPECT_EQ(query.Snapshot().max_denied_bytes, 8192U);
  EXPECT_EQ(stage.Snapshot().grant_denials, 1U);
}

TEST(QueryGrantTest, ConcurrentTryConsumeAndReclaimNeverExceedGrant) {
  auto& b = ProcessMemoryBudget::Global();
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ProcessMemoryBudget& budget;
    ~ResetGuard() { budget.ResetForTest(0); }
  } reset_guard{b};
  b.ResetForTest(/*limit_bytes=*/size_t{4} << 20, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  QueryMemoryCoordinator coord(&b);
  constexpr size_t kChunk = size_t{64} << 10;

  for (int iter = 0; iter < 64; ++iter) {
    auto g_or = coord.AcquireGrant(size_t{1} << 20, size_t{1} << 20, 50);
    ASSERT_TRUE(g_or.HasValue());
    QueryMemoryGrant grant = g_or.MoveValue();
    // Hold half the grant resident so Phase 0 trims only unused credit and
    // Phase 1 keeps a pending spill target across the racing consumers.
    constexpr size_t kInitialHeld = size_t{512} << 10;
    ASSERT_TRUE(grant.TryConsume(kInitialHeld));
    Status oom;
    EXPECT_FALSE(b.TryReserveWithReclaim(
        MemoryPoolKind::kQuery, b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery),
        &oom));
    std::atomic<size_t> held{kInitialHeld};
    std::atomic<bool> start{false};

    std::thread c1([&] {
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (int i = 0; i < 8; ++i) {
        (void)grant.SpillRequested();
        if (grant.TryConsume(kChunk)) {
          held.fetch_add(kChunk, std::memory_order_relaxed);
        }
      }
    });
    std::thread c2([&] {
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (int i = 0; i < 8; ++i) {
        (void)grant.SpillRequested();
        if (grant.TryConsume(kChunk)) {
          held.fetch_add(kChunk, std::memory_order_relaxed);
        }
      }
    });
    std::thread reclaimer([&] {
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (int i = 0; i < 8; ++i) {
        (void)grant.ReleaseUnusedGrantForReclaim(0);
      }
    });
    start.store(true, std::memory_order_release);
    c1.join();
    c2.join();
    reclaimer.join();

    EXPECT_EQ(grant.UsedBytes(), held.load(std::memory_order_relaxed));
    EXPECT_LE(grant.UsedBytes(), grant.GrantedBytes());
    EXPECT_EQ(b.QueryUsed(), grant.GrantedBytes());

    grant.ReleaseConsumed(held.load(std::memory_order_relaxed));
    // The requested amount covers the full grant. A competing poll must
    // not lose credit that could not be returned while a consumer held it.
    const size_t remaining = grant.GrantedBytes();
    if (remaining) EXPECT_TRUE(grant.SpillRequested());
    EXPECT_EQ(grant.ReleaseUnusedGrantForReclaim(0), remaining);
    EXPECT_EQ(grant.GrantedBytes(), 0U);
    grant.ReleaseGrant();
    EXPECT_EQ(b.QueryUsed(), 0U);
  }
}

TEST(QueryGrantTest,
     SpillRequestedResetsAfterReclaimSatisfiedAndPressureSubsides) {
  auto& b = ProcessMemoryBudget::Global();
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ProcessMemoryBudget& budget;
    ~ResetGuard() { budget.ResetForTest(0); }
  } reset_guard{b};
  b.ResetForTest(/*limit_bytes=*/size_t{4} << 20, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  QueryMemoryCoordinator coord(&b);

  auto g1_or = coord.AcquireGrant(size_t{2} << 20, size_t{2} << 20, 50);
  ASSERT_TRUE(g1_or.HasValue());
  QueryMemoryGrant g1 = g1_or.MoveValue();
  // Hold all of g1 (and g2) resident so MB-1 leaves total_used at SoftLimit
  // and Phase 1 sets a real pressure-backed spill target on g1.
  constexpr size_t kHeld = size_t{2} << 20;
  ASSERT_TRUE(g1.TryConsume(kHeld));

  // Push total_used past SoftLimit (3.2 MiB) so UnderMemoryPressure() is true
  // and a small reservation fails cleanly with a reclaim target on g1.
  const size_t g2_bytes = b.SoftLimit() - (size_t{2} << 20);
  auto g2_or = coord.AcquireGrant(g2_bytes, g2_bytes, 50);
  ASSERT_TRUE(g2_or.HasValue());
  QueryMemoryGrant g2 = g2_or.MoveValue();
  ASSERT_TRUE(g2.TryConsume(g2_bytes));
  ASSERT_TRUE(b.UnderMemoryPressure());

  Status oom;
  EXPECT_FALSE(
      b.TryReserveWithReclaim(MemoryPoolKind::kQuery, size_t{2} << 20, &oom));
  EXPECT_TRUE(g1.SpillRequested());

  g2.ReleaseConsumed(g2_bytes);
  g2.ReleaseGrant();
  EXPECT_FALSE(b.UnderMemoryPressure());
  // MB-2: once pressure subsides, leftover target is dropped and flag clears.
  EXPECT_FALSE(g1.SpillRequested());

  g1.ReleaseConsumed(kHeld);
  g1.ReleaseGrant();
}

TEST(QueryGrantTest,
     LifetimeAnchorSynchronizesDestructionWithConcurrentBatchCache) {
  auto& b = ProcessMemoryBudget::Global();
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ProcessMemoryBudget& budget;
    ~ResetGuard() { budget.ResetForTest(0); }
  } reset_guard{b};
  b.ResetForTest(/*limit_bytes=*/size_t{4} << 20, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  QueryMemoryCoordinator coord(&b);

  for (int iter = 0; iter < 64; ++iter) {
    auto g_or = coord.AcquireGrant(size_t{1} << 20, size_t{512} << 10, 50);
    ASSERT_TRUE(g_or.HasValue());
    auto grant = std::make_unique<QueryMemoryGrant>(g_or.MoveValue());
    QueryMemoryGrant::LocalBatchCache cache(grant.get(), size_t{4} << 10);
    ASSERT_TRUE(cache.Reserve(size_t{4} << 10));
    std::atomic<bool> start{false};

    std::thread releaser([&] {
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      cache.ReleaseAll();
    });
    std::thread destroyer([&] {
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      grant.reset();
    });
    start.store(true, std::memory_order_release);
    releaser.join();
    destroyer.join();
  }
}

TEST(QueryGrantTest, ReclaimSplitsTargetProportionallyAndIsLevelBased) {
  auto& b = ProcessMemoryBudget::Global();
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ProcessMemoryBudget& budget;
    ~ResetGuard() { budget.ResetForTest(0); }
  } reset_guard{b};
  // Soft limit is 9.6 MiB; with 8 MiB held, UnderMemoryPressure() is false so
  // both grants keep their level targets until ReleaseUnusedGrantForReclaim.
  b.ResetForTest(/*limit_bytes=*/size_t{12} << 20, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  QueryMemoryCoordinator coord(&b);

  auto g1_or = coord.AcquireGrant(size_t{2} << 20, size_t{2} << 20, 50);
  auto g2_or = coord.AcquireGrant(size_t{6} << 20, size_t{6} << 20, 50);
  ASSERT_TRUE(g1_or.HasValue());
  ASSERT_TRUE(g2_or.HasValue());
  QueryMemoryGrant g1 = g1_or.MoveValue();
  QueryMemoryGrant g2 = g2_or.MoveValue();
  ASSERT_TRUE(g1.TryConsume(size_t{2} << 20));
  ASSERT_TRUE(g2.TryConsume(size_t{6} << 20));

  // Repeated 4 MiB requests replace the per-epoch level instead of summing to
  // 16 MiB, and split 4 MiB across 2:6 -> 1 MiB (g1) and 3 MiB (g2).
  Status oom;
  for (int i = 0; i < 4; ++i) {
    EXPECT_FALSE(
        b.TryReserveWithReclaim(MemoryPoolKind::kQuery, size_t{4} << 20, &oom));
  }
  ASSERT_TRUE(g1.SpillRequested());
  ASSERT_TRUE(g2.SpillRequested());

  g1.ReleaseConsumed(size_t{2} << 20);
  g2.ReleaseConsumed(size_t{6} << 20);
  EXPECT_EQ(g1.ReleaseUnusedGrantForReclaim(0), size_t{1} << 20);
  EXPECT_EQ(g2.ReleaseUnusedGrantForReclaim(0), size_t{3} << 20);
  EXPECT_EQ(g1.GrantedBytes(), size_t{1} << 20);
  EXPECT_EQ(g2.GrantedBytes(), size_t{3} << 20);
  g1.ReleaseGrant();
  g2.ReleaseGrant();
}

TEST(QueryGrantTest, TryGrowExtendsGrantFromIdleHeadroomWithoutReclaim) {
  auto& b = ProcessMemoryBudget::Global();
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ProcessMemoryBudget& budget;
    ~ResetGuard() { budget.ResetForTest(0); }
  } reset_guard{b};
  b.ResetForTest(/*limit_bytes=*/size_t{8} << 20, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  QueryMemoryCoordinator coord(&b);
  std::atomic<uint64_t> reclaim_hits{0};
  const ScopedReclaimHook hook(ReclaimStage::kColumnar, [&](size_t) -> size_t {
    reclaim_hits.fetch_add(1, std::memory_order_relaxed);
    return 0;
  });

  auto g_or = coord.AcquireGrant(size_t{1} << 20, size_t{256} << 10, 50);
  ASSERT_TRUE(g_or.HasValue());
  QueryMemoryGrant grant = g_or.MoveValue();
  ASSERT_EQ(grant.GrantedBytes(), size_t{1} << 20);

  EXPECT_TRUE(grant.TryGrow(size_t{1} << 20));
  EXPECT_EQ(grant.GrantedBytes(), size_t{2} << 20);
  EXPECT_EQ(b.QueryUsed(), size_t{2} << 20);
  EXPECT_EQ(reclaim_hits.load(), 0U);

  // Exceeding the growth ceiling (the whole query pool while solo) fails
  // before any reclaim.
  EXPECT_FALSE(grant.TryGrow(size_t{8} << 20));
  EXPECT_EQ(reclaim_hits.load(), 0U);
  ASSERT_TRUE(grant.TryConsume(size_t{2} << 20));

  // Wait-for-preferred-quarter: hold 6 MiB (4 MiB resident on filler);
  // AcquireGrant(4 MiB, 64 KiB, 200) must wait ~15ms and get >= 1 MiB instead
  // of immediately settling for ~0.4 MiB.
  auto filler_or = coord.AcquireGrant(size_t{4} << 20, size_t{4} << 20, 50);
  ASSERT_TRUE(filler_or.HasValue());
  QueryMemoryGrant filler = filler_or.MoveValue();
  ASSERT_TRUE(filler.TryConsume(size_t{4} << 20));
  // Within the ceiling but past idle headroom: only the kColumnar stage runs.
  EXPECT_FALSE(grant.TryGrow(size_t{1} << 20));
  EXPECT_GE(reclaim_hits.load(), 1U);
  std::thread releaser([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    filler.ReleaseConsumed(size_t{4} << 20);
    filler.ReleaseGrant();
  });
  auto waited_or = coord.AcquireGrant(size_t{4} << 20, size_t{64} << 10,
                                      /*wait_timeout_ms=*/200);
  releaser.join();
  ASSERT_TRUE(waited_or.HasValue());
  EXPECT_GE(waited_or.Value().GrantedBytes(), size_t{1} << 20);
  waited_or.Value().ReleaseGrant();
  grant.ReleaseConsumed(size_t{2} << 20);
  grant.ReleaseGrant();
}

TEST(QueryGrantTest, MaxGrantDefaultsToHalfQueryPoolAndAllowsEnvOverride) {
  auto& b = ProcessMemoryBudget::Global();
  const char* const orig = platform::GetEnv("TINYLAMB_QUERY_MEMORY_BYTES");
  const std::optional<std::string> saved =
      orig != nullptr ? std::optional<std::string>(orig) : std::nullopt;
  const ScopeExit restore([&] {
    if (saved.has_value()) {
      (void)platform::SetEnv("TINYLAMB_QUERY_MEMORY_BYTES", saved->c_str(), 1);
    } else {
      (void)platform::UnsetEnv("TINYLAMB_QUERY_MEMORY_BYTES");
    }
    b.ResetForTest(0);
  });

  b.ResetForTest(/*limit_bytes=*/size_t{8} << 20, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  QueryMemoryCoordinator coord(&b);
  const size_t pool_max = b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  ASSERT_EQ(platform::UnsetEnv("TINYLAMB_QUERY_MEMORY_BYTES"), 0);

  EXPECT_EQ(coord.MaxGrantFromEnv(), pool_max / 2);

  ASSERT_EQ(platform::SetEnv("TINYLAMB_QUERY_MEMORY_BYTES",
                             std::to_string(pool_max).c_str(), 1),
            0);
  EXPECT_EQ(coord.MaxGrantFromEnv(), pool_max);

  ASSERT_EQ(platform::SetEnv("TINYLAMB_QUERY_MEMORY_BYTES",
                             std::to_string(pool_max * 2).c_str(), 1),
            0);
  EXPECT_EQ(coord.MaxGrantFromEnv(), pool_max);

  ASSERT_EQ(platform::SetEnv("TINYLAMB_QUERY_MEMORY_BYTES", "0", 1), 0);
  EXPECT_EQ(coord.MaxGrantFromEnv(), 0U);

  b.ResetForTest(0);
  ASSERT_EQ(platform::UnsetEnv("TINYLAMB_QUERY_MEMORY_BYTES"), 0);
  EXPECT_EQ(coord.MaxGrantFromEnv(),
            QueryMemoryCoordinator::kDefaultMaxGrantBytes);
}

TEST(QueryGrantTest,
     ColumnarCapDoesNotTriggerSpillableQueryAndFlaglessTargetClears) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{8} << 20, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/size_t{256} << 10,
                 /*check_rss_pressure=*/false);
  const ScopeExit restore([&] { b.ResetForTest(0); });
  QueryMemoryCoordinator coord(&b);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(size_t{1} << 20, size_t{1} << 20));
  ASSERT_TRUE(grant.TryConsume(size_t{512} << 10));

  // Exhausting kColumnar pool cap must not trip kSpillableQuery trim/request.
  Status fail_st;
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar,
                                       size_t{512} << 10, &fail_st));
  EXPECT_FALSE(grant.SpillRequested());
  EXPECT_EQ(grant.GrantedBytes(), size_t{1} << 20);

  // Hold the full grant resident so Phase 0 cannot trim unused credit from it
  // when exhausting the kQuery pool cap below SoftLimit.
  ASSERT_TRUE(grant.TryConsume(size_t{512} << 10));
  const size_t qmax = b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  const size_t filler_bytes =
      qmax > (size_t{1280} << 10) ? qmax - (size_t{1280} << 10) : 0;
  ASSERT_GT(filler_bytes, 0U);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, filler,
                        coord.AcquireGrant(filler_bytes, filler_bytes, 0));
  ASSERT_TRUE(filler.TryConsume(filler_bytes));
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery,
                                       size_t{512} << 10, &fail_st));
  EXPECT_TRUE(grant.SpillRequested());
  filler.ReleaseConsumed(filler_bytes);
  filler.ReleaseGrant();
  // SpillRequested() invokes ResetSpillRequestedIfSubsided() internally.
  EXPECT_FALSE(grant.SpillRequested());

  grant.ReleaseConsumed(size_t{1} << 20);
  grant.ReleaseGrant();
}

TEST(QueryGrantTest, UnaccountedColumnarReclaimStillAdvancesToQueryStage) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{4} << 20, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  const ScopeExit restore([&] { b.ResetForTest(0); });
  QueryMemoryCoordinator coord(&b);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(size_t{2} << 20, size_t{2} << 20));
  ASSERT_TRUE(grant.TryConsume(size_t{2} << 20));
  const ScopedReclaimHook fake_col(ReclaimStage::kColumnar,
                                   [](size_t need) { return need; });

  Status fail_st;
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, size_t{2} << 20,
                                       &fail_st));

  EXPECT_TRUE(grant.SpillRequested());

  grant.ReleaseConsumed(size_t{2} << 20);
  grant.ReleaseGrant();
}

TEST(QueryGrantTest,
     ColumnarDropBelowSoftLimitDoesNotClearStillTightSpillRequest) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{4} << 20, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  const ScopeExit restore([&] { b.ResetForTest(0); });
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 4096));
  QueryMemoryCoordinator coord(&b);
  const size_t query_bytes = b.SoftLimit() - 4096;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(query_bytes, query_bytes, 50));
  ASSERT_TRUE(grant.TryConsume(query_bytes));
  const ScopedReclaimHook col_hook(ReclaimStage::kColumnar, [&](size_t) {
    b.Release(MemoryPoolKind::kColumnar, 4096);
    return size_t{4096};
  });

  Status fail_st;
  EXPECT_FALSE(
      b.TryReserveWithReclaim(MemoryPoolKind::kQuery, 512U << 10, &fail_st));

  EXPECT_TRUE(grant.SpillRequested());

  grant.ReleaseConsumed(query_bytes);
  grant.ReleaseGrant();
}

namespace {

// Counts the reclaim stages that growing a grant must never reach.
class ForbiddenStageCounter {
 public:
  ForbiddenStageCounter() {
    for (ReclaimStage stage :
         {ReclaimStage::kQueryMetadataCache, ReclaimStage::kCleanStorage,
          ReclaimStage::kCodegen, ReclaimStage::kSpillableQuery}) {
      hooks_.emplace_back(stage, [this](size_t) {
        hits_.fetch_add(1, std::memory_order_relaxed);
        return size_t{0};
      });
    }
  }
  ForbiddenStageCounter(const ForbiddenStageCounter&) = delete;
  ForbiddenStageCounter& operator=(const ForbiddenStageCounter&) = delete;
  ForbiddenStageCounter(ForbiddenStageCounter&&) = delete;
  ForbiddenStageCounter& operator=(ForbiddenStageCounter&&) = delete;
  ~ForbiddenStageCounter() = default;

  [[nodiscard]] int Hits() const {
    return hits_.load(std::memory_order_relaxed);
  }

 private:
  std::atomic<int> hits_{0};
  std::vector<ScopedReclaimHook> hooks_;
};

// Pins TINYLAMB_QUERY_MEMORY_BYTES (nullptr unsets it) and restores both the
// variable and the uncapped global budget on scope exit.
class ScopedQueryMemoryEnv {
 public:
  explicit ScopedQueryMemoryEnv(const char* value)
      : saved_(platform::GetEnvString("TINYLAMB_QUERY_MEMORY_BYTES")) {
    Set(value);
  }
  ScopedQueryMemoryEnv(const ScopedQueryMemoryEnv&) = delete;
  ScopedQueryMemoryEnv& operator=(const ScopedQueryMemoryEnv&) = delete;
  ScopedQueryMemoryEnv(ScopedQueryMemoryEnv&&) = delete;
  ScopedQueryMemoryEnv& operator=(ScopedQueryMemoryEnv&&) = delete;
  ~ScopedQueryMemoryEnv() {
    Set(saved_.has_value() ? saved_->c_str() : nullptr);
    ProcessMemoryBudget::Global().ResetForTest(0);
  }

  static void Set(const char* value) {
    if (value != nullptr) {
      (void)platform::SetEnv("TINYLAMB_QUERY_MEMORY_BYTES", value, 1);
    } else {
      (void)platform::UnsetEnv("TINYLAMB_QUERY_MEMORY_BYTES");
    }
  }

 private:
  std::optional<std::string> saved_;
};

constexpr size_t kMiB = size_t{1} << 20;

}  // namespace

TEST(QueryGrantTest, AcquireGrantEvictsTableCachesBeforeShrinking) {
  const ScopedQueryMemoryEnv env(nullptr);
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/8 * kMiB, 0, 0, false);
  QueryMemoryCoordinator coord(&b);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 5 * kMiB));
  size_t evict_limit = std::numeric_limits<size_t>::max();
  const ScopedReclaimHook cache(ReclaimStage::kColumnar, [&](size_t need) {
    const size_t freed = std::min({need, evict_limit, b.ColumnarUsed()});
    b.Release(MemoryPoolKind::kColumnar, freed);
    return freed;
  });
  const ForbiddenStageCounter forbidden;

  // Only ~1.4 MiB is idle: halving alone would settle for 1 MiB.
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, full,
                        coord.AcquireGrant(4 * kMiB, 64 << 10, 0));

  EXPECT_EQ(full.GrantedBytes(), 4 * kMiB);
  EXPECT_EQ(forbidden.Hits(), 0);
  EXPECT_LT(b.ColumnarUsed(), 5 * kMiB);
  full.ReleaseGrant();
  ASSERT_TRUE(
      b.TryReserve(MemoryPoolKind::kColumnar, 5 * kMiB - b.ColumnarUsed()));
  // A cache that frees only part of the deficit: the grant takes all the
  // headroom left instead of halving it away.
  evict_limit = kMiB;

  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, partial,
                        coord.AcquireGrant(4 * kMiB, 64 << 10, 0));

  EXPECT_EQ(b.ColumnarUsed(), 4 * kMiB);
  EXPECT_EQ(partial.GrantedBytes(), b.SoftLimit() - 4 * kMiB);
  EXPECT_GT(partial.GrantedBytes(), 2 * kMiB);
  EXPECT_EQ(forbidden.Hits(), 0);
  partial.ReleaseGrant();
}

TEST(QueryGrantTest,
     AcquireGrantPreservesColumnarCacheWhenHalfHeadroomAvailable) {
  const ScopedQueryMemoryEnv env(nullptr);
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/8 * kMiB, 0, 0, false);  // soft = 6.4 MiB
  QueryMemoryCoordinator coord(&b);
  std::atomic<int> columnar_hits{0};
  const ScopedReclaimHook cache(ReclaimStage::kColumnar, [&](size_t need) {
    columnar_hits.fetch_add(1, std::memory_order_relaxed);
    const size_t freed = std::min(need, b.ColumnarUsed());
    b.Release(MemoryPoolKind::kColumnar, freed);
    return freed;
  });
  const ForbiddenStageCounter forbidden;

  // 4 MiB in kColumnar leaves 2.4 MiB idle (>= 4 MiB / 2): take 2.4 MiB with
  // zero kColumnar eviction.
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 4 * kMiB));
  const size_t expected_room = b.SoftLimit() - 4 * kMiB;
  ASSERT_GE(expected_room, 2 * kMiB);
  ASSERT_LT(expected_room, 4 * kMiB);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, kept,
                        coord.AcquireGrant(4 * kMiB, 64 << 10, 0));

  EXPECT_EQ(kept.GrantedBytes(), expected_room);
  EXPECT_EQ(b.ColumnarUsed(), 4 * kMiB);
  EXPECT_EQ(columnar_hits.load(), 0);
  EXPECT_EQ(forbidden.Hits(), 0);
  kept.ReleaseGrant();

  // 4.5 MiB in kColumnar leaves 1.9 MiB idle (< 4 MiB / 2): reclaim kColumnar
  // to obtain the full 4 MiB without hitting kCodegen or kSpillableQuery.
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, kMiB / 2));
  ASSERT_LT(b.SoftLimit() - b.ColumnarUsed(), 2 * kMiB);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, reclaimed,
                        coord.AcquireGrant(4 * kMiB, 64 << 10, 0));

  EXPECT_EQ(reclaimed.GrantedBytes(), 4 * kMiB);
  EXPECT_GE(columnar_hits.load(), 1);
  EXPECT_LT(b.ColumnarUsed(), 4 * kMiB + kMiB / 2);
  EXPECT_EQ(forbidden.Hits(), 0);
  reclaimed.ReleaseGrant();
}

TEST(QueryGrantTest, TryGrowEvictsTableCachesUnderSoftPressureOnly) {
  const ScopedQueryMemoryEnv env(nullptr);
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/8 * kMiB, 0, 0, false);
  b.SetColumnarHighPriorityReserveForTest(512 << 10);
  QueryMemoryCoordinator coord(&b);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(kMiB, kMiB, 0));
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, other,
                        coord.AcquireGrant(kMiB, kMiB, 0));
  ASSERT_TRUE(other.TryConsume(512 << 10));
  // Table caches fill tracked usage up to the soft limit.
  b.ReserveForced(MemoryPoolKind::kColumnar, b.SoftLimit() - b.TotalUsed());
  ASSERT_TRUE(b.UnderMemoryPressure());
  const ScopedReclaimHook cache(ReclaimStage::kColumnar, [&](size_t need) {
    const size_t freed =
        std::min(need, b.ColumnarUsed() - b.ColumnarHighPriorityUsed());
    b.Release(MemoryPoolKind::kColumnar, freed);
    return freed;
  });
  const ForbiddenStageCounter forbidden;

  EXPECT_TRUE(grant.TryGrow(kMiB));

  EXPECT_EQ(grant.GrantedBytes(), 2 * kMiB);
  EXPECT_EQ(forbidden.Hits(), 0);
  // The other query keeps its idle credit and is not asked to spill, and
  // the unused kHigh (JIT) reserve is still there.
  EXPECT_EQ(other.GrantedBytes(), kMiB);
  EXPECT_FALSE(other.SpillRequested());
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 512 << 10, true,
                           MemoryReservePriority::kHigh));
  b.Release(MemoryPoolKind::kColumnar, 512 << 10, MemoryReservePriority::kHigh);
  other.ReleaseConsumed(512 << 10);
}

TEST(QueryGrantTest, TryGrowEvictsTableCachesUnderRssPressure) {
  const ScopedQueryMemoryEnv env(nullptr);
  auto& b = ProcessMemoryBudget::Global();
  (void)platform::ReleaseFreeHeapToOs();
  const uint64_t rss0 = platform::CurrentProcessRssBytes();
  if (rss0 < 16 * kMiB) {
    GTEST_SKIP() << "RSS reporting unavailable: " << rss0;
  }
  // RssWarnLimit() sits ~64 MiB above the current RSS.
  const size_t limit = ((static_cast<size_t>(rss0) + 64 * kMiB) / 7 + 1) * 8;
  b.ResetForTest(limit, 0, 0, /*check_rss_pressure=*/true);
  QueryMemoryCoordinator coord(&b);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(kMiB, kMiB, 0));
  std::vector<char> ballast(128 * kMiB, 1);
  if (platform::CurrentProcessRssBytes() <= b.RssWarnLimit() + kMiB) {
    GTEST_SKIP() << "RSS did not cross the warn line";
  }
  (void)b.SampledRssBytes(/*force_refresh=*/true);
  bool saw_rss_pressure = false;
  const ScopedReclaimHook cache(ReclaimStage::kColumnar, [&](size_t) {
    saw_rss_pressure =
        ProcessMemoryBudget::CurrentReclaimContext().from_rss_pressure;
    ballast.clear();
    ballast.shrink_to_fit();  // untracked resident pages; 0 tracked bytes
    return size_t{0};
  });
  const ForbiddenStageCounter forbidden;

  const bool grew = grant.TryGrow(kMiB);

  EXPECT_TRUE(saw_rss_pressure);
  EXPECT_EQ(forbidden.Hits(), 0);
  if (!grew) {
    GTEST_SKIP() << "Allocator kept the freed ballast resident";
  }
  EXPECT_EQ(grant.GrantedBytes(), 2 * kMiB);
}

TEST(QueryGrantTest, ResidentConsumersStopSharingOperatorBudget) {
  const ScopedQueryMemoryEnv env(nullptr);
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/64 * kMiB, 0, 0, false);
  QueryMemoryCoordinator coord(&b);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(8 * kMiB, 8 * kMiB, 0));
  constexpr size_t kTiny = 10 << 10;
  std::vector<QueryMemoryGrant::ActiveConsumerGuard> resident;
  for (int i = 0; i < 7; ++i) {
    auto guard = grant.TrackActiveConsumer();
    guard.MarkResident(kTiny);
    resident.push_back(std::move(guard));
  }
  auto growing = grant.TrackActiveConsumer();

  // Seven built dimension tables no longer divide the growing build's share.
  EXPECT_EQ(grant.ActiveConsumerCount(), 8U);
  EXPECT_EQ(grant.GrowingConsumerCount(), 1U);
  EXPECT_EQ(grant.FixedResidentBytes(), 7 * kTiny);
  EXPECT_EQ(grant.OperatorBudgetBytes(), 8 * kMiB - 7 * kTiny);
  EXPECT_TRUE(resident[0].IsResident());
  EXPECT_FALSE(growing.IsResident());

  resident[0].MarkResident(kMiB);
  resident[1].UpdateResidentBytes(0);
  growing.UpdateResidentBytes(5 * kMiB);  // not resident: no-op
  const size_t fixed = 5 * kTiny + kMiB;
  EXPECT_EQ(grant.FixedResidentBytes(), fixed);
  EXPECT_EQ(grant.ActiveConsumerCount(), 8U);
  EXPECT_EQ(grant.GrowingConsumerCount(), 1U);
  QueryMemoryGrant::ActiveConsumerGuard moved(std::move(resident[0]));
  EXPECT_FALSE(resident[0].IsResident());  // NOLINT(bugprone-use-after-move)
  EXPECT_TRUE(moved.IsResident());
  EXPECT_EQ(grant.ActiveConsumerCount(), 8U);
  EXPECT_EQ(grant.FixedResidentBytes(), fixed);
  // Assigning over the growing guard releases it: only resident ones remain.
  growing = std::move(moved);
  EXPECT_EQ(grant.ActiveConsumerCount(), 7U);
  EXPECT_EQ(grant.GrowingConsumerCount(), 0U);
  EXPECT_EQ(grant.FixedResidentBytes(), fixed);
  EXPECT_EQ(grant.OperatorBudgetBytes(), 8 * kMiB - fixed);
  growing.UpdateResidentBytes(16 * kMiB);
  EXPECT_EQ(grant.OperatorBudgetBytes(), 1U);  // never 0 ("no budget")
  growing.Reset();
  resident.clear();
  EXPECT_EQ(grant.ActiveConsumerCount(), 0U);
  EXPECT_EQ(grant.GrowingConsumerCount(), 0U);
  EXPECT_EQ(grant.FixedResidentBytes(), 0U);
  EXPECT_EQ(grant.OperatorBudgetBytes(), 8 * kMiB);

  // A guard outliving its grant turns every update into a no-op.
  auto heap = std::make_unique<QueryMemoryGrant>(std::move(grant));
  auto late = heap->TrackActiveConsumer();
  late.MarkResident(kTiny);
  EXPECT_EQ(heap->FixedResidentBytes(), kTiny);
  heap.reset();
  late.UpdateResidentBytes(2 * kTiny);
  late.MarkResident(3 * kTiny);
  late.Reset();
  EXPECT_FALSE(late.IsResident());
}

TEST(QueryGrantTest, SoloQueryExceedsHalfCapAndSecondQueryTrimsUnused) {
  const ScopedQueryMemoryEnv env(nullptr);
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/8 * kMiB, 0, 0, false);
  QueryMemoryCoordinator coord(&b);
  const size_t pool_max = b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  const size_t half = coord.MaxGrantFromEnv();
  ASSERT_EQ(half, pool_max / 2);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, q1,
                        coord.AcquireGrant(kMiB, kMiB, 0));
  EXPECT_EQ(coord.ActiveGrantCount(), 1U);

  // Solo: grows past the per-query half cap, up to the query pool.
  ASSERT_TRUE(q1.TryGrow(4 * kMiB));
  EXPECT_GT(q1.GrantedBytes(), half);
  EXPECT_EQ(coord.MaxGrantFromEnv(), half);  // plan-facing cap unchanged
  ASSERT_TRUE(q1.TryConsume(kMiB));
  // A second query needs more than the idle pool: MB-1 trims q1's unused
  // credit synchronously, with no wait and no spill request.
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, q2,
                        coord.AcquireGrant(4 * kMiB, 4 * kMiB, 1000));

  EXPECT_EQ(q2.GrantedBytes(), 4 * kMiB);
  EXPECT_EQ(coord.ActiveGrantCount(), 2U);
  EXPECT_GE(q1.GrantedBytes(), kMiB);
  EXPECT_LE(q1.GrantedBytes(), pool_max - 4 * kMiB);
  EXPECT_FALSE(q1.SpillRequested());
  // No longer solo: growth is back under the half cap.
  EXPECT_FALSE(q1.TryGrow(half));
  q2.ReleaseGrant();
  EXPECT_EQ(coord.ActiveGrantCount(), 1U);
  EXPECT_TRUE(q1.TryGrow(half));
  EXPECT_GT(q1.GrantedBytes(), half);
  q1.ReleaseConsumed(kMiB);
  q1.ReleaseGrant();
  EXPECT_EQ(coord.ActiveGrantCount(), 0U);

  // An explicit TINYLAMB_QUERY_MEMORY_BYTES stays a hard per-query cap.
  ScopedQueryMemoryEnv::Set(std::to_string(half).c_str());
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, capped,
                        coord.AcquireGrant(kMiB, kMiB, 0));
  EXPECT_FALSE(capped.TryGrow(half));
  EXPECT_TRUE(capped.TryGrow(half - kMiB));
  capped.ReleaseGrant();
}

TEST(QueryGrantTest, GrantOutlivingCoordinatorReleasesSharedCountOnce) {
  const ScopedQueryMemoryEnv env(nullptr);
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/8 * kMiB, 0, 0, false);
  auto coord = std::make_unique<QueryMemoryCoordinator>(&b);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord->AcquireGrant(kMiB, kMiB, 0));
  QueryMemoryGrant moved = std::move(grant);
  EXPECT_EQ(coord->ActiveGrantCount(), 1U);
  {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, scoped,
                          coord->AcquireGrant(kMiB, kMiB, 0));
    EXPECT_EQ(coord->ActiveGrantCount(), 2U);
  }
  grant.ReleaseGrant();  // NOLINT(bugprone-use-after-move): moved-from
  EXPECT_EQ(coord->ActiveGrantCount(), 1U);

  coord.reset();

  EXPECT_TRUE(moved.TryGrow(64 << 10));
  moved.ReleaseGrant();
  moved.ReleaseGrant();
  EXPECT_EQ(b.QueryUsed(), 0U);
}

TEST(QueryGrantTest, GrantsBorrowUnusedOltpFloorsAndGiveThemBack) {
  const ScopedQueryMemoryEnv env(nullptr);
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/10 * kMiB, 0, 0, false);  // soft 8 MiB
  b.SetPoolFloorsForTest(2 * kMiB, 0, 2 * kMiB, kMiB / 2);
  b.SetColumnarHighPriorityReserveForTest(kMiB / 2);
  const size_t pool_max = b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  ASSERT_EQ(pool_max, 5 * kMiB);
  // Callers other than grants never borrow a floor.
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kQuery, pool_max + 1));
  EXPECT_FALSE(
      b.TryReserveReclaimingColumnar(MemoryPoolKind::kQuery, pool_max + 1));
  QueryMemoryCoordinator coord(&b);
  std::atomic<int> cache_hits{0};
  auto count = [&](size_t) {
    cache_hits.fetch_add(1, std::memory_order_relaxed);
    return size_t{0};
  };
  const ScopedReclaimHook columnar(ReclaimStage::kColumnar, count);
  const ScopedReclaimHook metadata(ReclaimStage::kQueryMetadataCache, count);
  const ScopedReclaimHook codegen(ReclaimStage::kCodegen, count);
  constexpr auto kHigh = MemoryReservePriority::kHigh;

  // The unused storage and tx floors are lent; the kHigh reserve is not.
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(15 * kMiB / 2, 15 * kMiB / 2, 0));

  EXPECT_EQ(grant.GrantedBytes(), 15 * kMiB / 2);
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kQuery, 1));
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1));
  // JIT code claims its whole reserve at once: lent floors do not count.
  ASSERT_TRUE(
      b.TryReserveNoFault(MemoryPoolKind::kColumnar, kMiB / 2, true, kHigh));
  b.Release(MemoryPoolKind::kColumnar, kMiB / 2, kHigh);
  EXPECT_EQ(grant.GrantedBytes(), 15 * kMiB / 2);
  // A plain storage reservation never runs a reclaim hook (lock order).
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kStorage, kMiB));
  EXPECT_EQ(grant.GrantedBytes(), 15 * kMiB / 2);
  // Reclaim takes the floor back from idle credit first (MB-1 trim): exactly
  // the deficit, without charging the unused tx floor, no spill request and
  // no cache or code eviction.
  EXPECT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kStorage, kMiB));
  EXPECT_EQ(grant.GrantedBytes(), 13 * kMiB / 2);
  EXPECT_FALSE(grant.SpillRequested());
  EXPECT_EQ(cache_hits.load(), 0);
  // With the lent credit in use (nothing trimmable), kHigh still gets its
  // reserve: no trim, no kCodegen, no spill request.
  ASSERT_TRUE(grant.TryConsume(13 * kMiB / 2));
  ASSERT_TRUE(
      b.TryReserveNoFault(MemoryPoolKind::kColumnar, kMiB / 2, true, kHigh));
  b.Release(MemoryPoolKind::kColumnar, kMiB / 2, kHigh);
  ASSERT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, kMiB / 2,
                                      kHigh, nullptr));
  b.Release(MemoryPoolKind::kColumnar, kMiB / 2, kHigh);
  EXPECT_EQ(grant.GrantedBytes(), 13 * kMiB / 2);
  EXPECT_FALSE(grant.SpillRequested());
  EXPECT_EQ(cache_hits.load(), 0);
  // Storage within its floor fails plainly; reclaim asks the query to spill,
  // and once it does the floor is back.
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kStorage, kMiB));
  Status st;
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kStorage, kMiB, &st));
  EXPECT_TRUE(grant.SpillRequested());
  grant.ReleaseConsumed(13 * kMiB / 2);
  EXPECT_EQ(grant.ReleaseUnusedGrantForReclaim(0), kMiB);
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, kMiB));
  b.Release(MemoryPoolKind::kStorage, 2 * kMiB);
  grant.ReleaseGrant();
}

TEST(QueryGrantTest, FloorRevocationTrimsIdleGrantsToZeroWithoutSpill) {
  const ScopedQueryMemoryEnv env(nullptr);
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/kMiB, 0, 0, false);
  b.SetPoolFloorsForTest(128 << 10, 0, 0, 64 << 10);
  QueryMemoryCoordinator coord(&b);
  std::atomic<int> cache_hits{0};
  const ScopedReclaimHook columnar(ReclaimStage::kColumnar, [&](size_t) {
    cache_hits.fetch_add(1, std::memory_order_relaxed);
    return size_t{0};
  });
  // Idle 64 KiB grants (the normal MB-1 retain size) fill the lent floors.
  std::vector<QueryMemoryGrant> idle;
  while (b.TotalUsed() + (64 << 10) <= b.SoftLimit()) {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, g,
                          coord.AcquireGrant(64 << 10, 64 << 10, 0));
    idle.push_back(std::move(g));
  }
  ASSERT_GE(idle.size(), 2U);
  const size_t before = b.QueryUsed();
  // More than one idle grant's worth: some grant must go below 64 KiB.
  const size_t need = b.TotalUsed() + (128 << 10) - b.SoftLimit();
  ASSERT_GT(need, size_t{64} << 10);
  ASSERT_FALSE(b.TryReserve(MemoryPoolKind::kStorage, 128 << 10));

  EXPECT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kStorage, 128 << 10));

  EXPECT_EQ(cache_hits.load(), 0);
  EXPECT_EQ(b.QueryUsed(), before - need);
  EXPECT_EQ(b.TotalUsed(), b.SoftLimit());
  EXPECT_EQ(idle.front().GrantedBytes(), 0U);
  for (const QueryMemoryGrant& g : idle) {
    EXPECT_FALSE(g.SpillRequested());
  }
  EXPECT_EQ(idle.front().OperatorBudgetBytes(), 1U);
  b.Release(MemoryPoolKind::kStorage, 128 << 10);
}

TEST(QueryGrantTest, FloorRevocationSkipsGrantsWhenRssBlocks) {
  const ScopedQueryMemoryEnv env(nullptr);
  auto& b = ProcessMemoryBudget::Global();
  (void)platform::ReleaseFreeHeapToOs();
  const uint64_t rss0 = platform::CurrentProcessRssBytes();
  if (rss0 < 16 * kMiB) {
    GTEST_SKIP() << "RSS reporting unavailable: " << rss0;
  }
  // RssWarnLimit() sits ~64 MiB above the current RSS.
  const size_t limit = ((static_cast<size_t>(rss0) + 64 * kMiB) / 7 + 1) * 8;
  b.ResetForTest(limit, 0, 0, /*check_rss_pressure=*/true);
  b.SetPoolFloorsForTest(8 * kMiB, 0, 0, 0);
  QueryMemoryCoordinator coord(&b);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(64 << 10, 64 << 10, 0));
  b.ReserveForced(MemoryPoolKind::kQuery, b.SoftLimit() - b.TotalUsed());
  std::vector<char> ballast(128 * kMiB, 1);
  if (platform::CurrentProcessRssBytes() <= b.RssWarnLimit() + kMiB) {
    b.Release(MemoryPoolKind::kQuery, b.QueryUsed() - (64 << 10));
    GTEST_SKIP() << "RSS did not cross the warn line";
  }
  (void)b.SampledRssBytes(/*force_refresh=*/true);

  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kStorage, kMiB));

  // Without the RSS gate the floor revocation would trim it to 0; the
  // regular MB-1 trim keeps its 64 KiB.
  EXPECT_EQ(grant.GrantedBytes(), size_t{64} << 10);
  volatile char keep = ballast[kMiB];
  EXPECT_EQ(keep, 1);
  b.Release(MemoryPoolKind::kQuery, b.QueryUsed() - (64 << 10));
}

}  // namespace tinylamb
