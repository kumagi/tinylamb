/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/query_grant.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <limits>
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

  // Exceeding remaining soft-limit headroom fails without triggering reclaim.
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

}  // namespace tinylamb
