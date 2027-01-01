/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "common/memory_budget.hpp"

#include <array>
#include <atomic>
#include <filesystem>
#include <functional>
#include <limits>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#if defined(__linux__) && defined(__GLIBC__)
#include <malloc.h>
#define TINYLAMB_MEMORY_TEST_CAN_MALLOPT 1
#endif

#include "common/incarnation.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/spill/spill_store.hpp"
#include "gtest/gtest.h"

namespace tinylamb {

namespace {

// A release-listener callback captures local counters by reference. If an
// ASSERT/exception/GTEST_SKIP ends the test early, an explicit unregister at
// the bottom is skipped and the global budget keeps a dangling reference.
class
    ScopedReleaseListener {  // NOLINT(cppcoreguidelines-special-member-functions):
                             // scope-owned cleanup.

 public:
  ScopedReleaseListener(ProcessMemoryBudget& budget, uint64_t id)
      : budget_(budget), id_(id) {}
  ~ScopedReleaseListener() { budget_.UnregisterReleaseListener(id_); }

 private:
  ProcessMemoryBudget& budget_;
  uint64_t id_;
};

}  // namespace

TEST(MemoryBudgetTest, ServerBufferFloorRejectsOverflowAndCanBeReleased) {
  auto& budget = ProcessMemoryBudget::Global();
  struct
      ResetBudgetOnExit {  // NOLINT(cppcoreguidelines-special-member-functions):
                           // scope-owned cleanup.
    ProcessMemoryBudget& budget;
    ~ResetBudgetOnExit() { budget.ResetForTest(0); }
  } reset{budget};
  budget.ResetForTest(0);
  constexpr size_t kLarge = std::numeric_limits<size_t>::max() - 4;
  ASSERT_TRUE(budget.TryAddServerBufferFloorBytes(kLarge));
  EXPECT_FALSE(budget.TryAddServerBufferFloorBytes(10));
  EXPECT_EQ(budget.ServerBufferFloorBytes(), kLarge);
  budget.SubServerBufferFloorBytes(kLarge);
  ASSERT_TRUE(budget.TryAddServerBufferFloorBytes(10));
  EXPECT_EQ(budget.PoolFloorBytes(MemoryPoolKind::kTx), 10U);
  budget.SubServerBufferFloorBytes(10);
  EXPECT_EQ(budget.ServerBufferFloorBytes(), 0U);
}

// A failing ASSERT inside a budget test must not leave the process-global
// soft limit pinned to a test value; restore the uncapped default on scope
// exit (same contract as the explicit ResetForTest(0) at each test's end).
class
    ScopedBudgetUncapped {  // NOLINT(cppcoreguidelines-special-member-functions):
                            // scope-owned cleanup.

 public:
  ~ScopedBudgetUncapped() { ProcessMemoryBudget::Global().ResetForTest(0); }
};

TEST(MemoryBudgetTest,
     UncappedColumnarBudgetRetainsLargeProjectionAndOtherFloors) {
  ScopedBudgetUncapped budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  for (const size_t limit : {size_t{1} << 30, size_t{16} << 30}) {
    budget.ResetForTest(limit, limit / 4, 0, false);
    budget.SetColumnarPoolLimitForTest(0);
    const size_t soft = budget.SoftLimit();
    const size_t storage_floor = soft / 4;
    const size_t query_floor = soft / 4;
    const size_t tx_floor = soft / 20;
    budget.SetPoolFloorsForTest(storage_floor, 0, query_floor, tx_floor);
    {
      // Account a projection, without allocating a multi-GiB test buffer.
      // The former M/8 cap rejected this although the other pools' floors
      // and the process-wide soft limit leave room for it.
      ProcessMemoryCharge columns(MemoryPoolKind::kColumnar);
      const size_t projection = (limit / 16) * 3;
      EXPECT_TRUE(columns.TryAdd(projection));
      ProcessMemoryCharge query(MemoryPoolKind::kQuery);
      ProcessMemoryCharge storage(MemoryPoolKind::kStorage);
      ProcessMemoryCharge tx(MemoryPoolKind::kTx);
      EXPECT_TRUE(query.TryAdd(query_floor));
      EXPECT_TRUE(storage.TryAdd(storage_floor));
      EXPECT_TRUE(tx.TryAdd(tx_floor));
      const size_t cap =
          budget.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar);
      ASSERT_GE(cap, columns.Bytes());
      EXPECT_TRUE(columns.TryAdd(cap - columns.Bytes()));
      EXPECT_FALSE(columns.TryAdd(1));
      EXPECT_LE(budget.TotalUsed(), soft);
    }
    EXPECT_EQ(budget.TotalUsed(), 0U);
  }
  budget.ResetForTest(0);
}

TEST(MemoryBudgetTest, ColumnarReclaimEvictsLeastRecentlyUsedUnpinnedStore) {
  ScopedBudgetUncapped budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(0, 0, 300, false);
  {
    TableIncarnation oldest;
    TableIncarnation recently_used;
    TableIncarnation newest;
    auto store = [] {
      return std::make_shared<ProcessMemoryCharge>(MemoryPoolKind::kColumnar,
                                                   100);
    };
    oldest.SetLSTableStoreRaw(store());
    recently_used.SetProjectedLSTableStoreRaw(store());
    newest.SetLSTableStoreRaw(store());
    ASSERT_EQ(budget.ColumnarUsed(), 300U);
    // Hold the oldest cache entry through pressure: it cannot release bytes.
    auto pinned = oldest.GetLSTableStoreRaw();
    // Read a projected cache entry too; recency must apply to both forms.
    ASSERT_NE(recently_used.GetProjectedLSTableStoreRaw(), nullptr);
    ASSERT_TRUE(budget.TryReserveWithReclaim(MemoryPoolKind::kColumnar, 100));
    EXPECT_EQ(newest.GetLSTableStoreRaw(), nullptr);
    EXPECT_NE(recently_used.GetProjectedLSTableStoreRaw(), nullptr);
    EXPECT_EQ(oldest.GetLSTableStoreRaw(), pinned);
    budget.Release(MemoryPoolKind::kColumnar, 100);
    // Fill the freed slot and make the pinned entry oldest again.
    newest.SetLSTableStoreRaw(store());
    ASSERT_NE(recently_used.GetProjectedLSTableStoreRaw(), nullptr);
    ASSERT_TRUE(budget.TryReserveWithReclaim(MemoryPoolKind::kColumnar, 100));
    EXPECT_EQ(oldest.GetLSTableStoreRaw(), pinned);
    EXPECT_EQ(newest.GetLSTableStoreRaw(), nullptr);
    budget.Release(MemoryPoolKind::kColumnar, 100);
    pinned.reset();
  }
  EXPECT_EQ(budget.ColumnarUsed(), 0U);
  budget.ResetForTest(0);
}

TEST(MemoryBudgetTest, AtomicPoolReservationsRespectLimitsAndRelease) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/1000, /*storage_limit_bytes=*/400,
                 /*columnar_limit_bytes=*/200, /*check_rss_pressure=*/false);
  EXPECT_EQ(b.Limit(), 1000U);
  EXPECT_EQ(b.SoftLimit(), 800U);

  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, 400));
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kStorage, 1));
  EXPECT_EQ(b.StorageUsed(), 400U);
  EXPECT_EQ(b.TotalUsed(), 400U);

  // Soft limit is 800 total, 400 already used -> query can reserve at most 400.
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kQuery, 401));
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 400));
  EXPECT_EQ(b.TotalUsed(), 800U);

  b.Release(MemoryPoolKind::kStorage, 150);
  EXPECT_EQ(b.StorageUsed(), 250U);
  EXPECT_EQ(b.TotalUsed(), 650U);
  b.ResetForTest(0);
}

TEST(MemoryBudgetTest, ConcurrentTryReserveNeverExceedsSoftCap) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/1000, 0, 0, /*check_rss_pressure=*/false);
  std::atomic<size_t> successes{0};
  std::vector<std::jthread> workers;
  workers.reserve(16);
  for (int i = 0; i < 16; ++i) {
    workers.emplace_back([&] {
      for (int iter = 0; iter < 100; ++iter) {
        if (b.TryReserve(MemoryPoolKind::kQuery, 10)) {
          successes.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }
  workers.clear();
  EXPECT_EQ(successes.load() * 10, b.QueryUsed());
  EXPECT_LE(b.TotalUsed(), 800U);
  EXPECT_EQ(b.TotalUsed(), 800U);
  b.ResetForTest(0);
}

TEST(MemoryBudgetTest, ProcessRssReportingReturnsPositiveOnLinux) {
  // T4264: /proc may be unreadable (sandbox/container) and non-Linux
  // platforms legitimately report 0; skip like RssGatedReclaim... does
  // instead of turning an environment gap into a red test.
  const uint64_t rss = platform::CurrentProcessRssBytes();
  if (rss == 0) {
    GTEST_SKIP() << "RSS reporting unavailable on this platform";
  }
  EXPECT_GT(rss, 0U);
  EXPECT_GT(platform::PeakProcessRssBytes(), 0U);
}

TEST(MemoryBudgetTest, QueryEndHeapTrimGateSkipsSmallQueriesAndLowExcess) {
  constexpr size_t kMiB = size_t{1} << 20;
  constexpr size_t kGiB = size_t{1} << 30;
  constexpr size_t kLimit = 4 * kGiB;
  constexpr size_t kWarn = kLimit - (kLimit >> 3);
  constexpr uint64_t kNearWarn = kWarn - (64 * kMiB);
  const size_t slack = ProcessMemoryBudget::HeapTrimSlackBytes(kLimit);
  const auto gate = [&](size_t query, uint64_t rss, uint64_t anon,
                        size_t tracked) {
    return ProcessMemoryBudget::ShouldTrimHeapAfterQuery(
        query, rss, anon, tracked, kLimit, kWarn);
  };

  const bool tiny = gate(ProcessMemoryBudget::kHeapTrimMinQueryBytes - 1,
                         kNearWarn, kNearWarn, 0);
  const bool low_excess = gate(64 * kMiB, kNearWarn, kGiB + slack, kGiB);
  const bool under_tracked = gate(64 * kMiB, kNearWarn, 100 * kMiB, kGiB);
  const bool far_from_rss_line =
      gate(64 * kMiB, (kWarn / 4 * 3) - 1, kGiB + slack + 1, kGiB);
  const bool trims = gate(ProcessMemoryBudget::kHeapTrimMinQueryBytes,
                          kWarn / 4 * 3, kGiB + slack + 1, kGiB);

  EXPECT_EQ(slack, 256 * kMiB);
  EXPECT_EQ(ProcessMemoryBudget::HeapTrimSlackBytes(16 * kGiB), kGiB);
  EXPECT_EQ(ProcessMemoryBudget::HeapTrimSlackBytes(kGiB), 256 * kMiB);
  EXPECT_EQ(ProcessMemoryBudget::HeapTrimSlackBytes(0), kGiB);
  EXPECT_FALSE(tiny);
  EXPECT_FALSE(low_excess);
  EXPECT_FALSE(under_tracked);
  EXPECT_FALSE(far_from_rss_line);
  EXPECT_TRUE(trims);
  EXPECT_FALSE(ProcessMemoryBudget::Global().MaybeTrimHeapAfterQuery(
      ProcessMemoryBudget::kHeapTrimMinQueryBytes - 1));
}

TEST(MemoryBudgetTest, QueryEndHeapTrimReturnsRetainedHeapAfterLargeQuery) {
#ifndef TINYLAMB_MEMORY_TEST_CAN_MALLOPT
  GTEST_SKIP() << "malloc_trim is glibc-only";
#else
  if (platform::CurrentProcessAnonRssBytes() == 0 ||
      platform::CurrentProcessRssBytes() == 0) {
    GTEST_SKIP() << "no RSS sampling on this platform";
  }
  // Keep freed chunks in the heap (no mmap, no automatic top trim) so only
  // an explicit trim can return them. mallopt() reports success, not the old
  // value, so the guard restores the process tuning of database/database.cpp.
  struct MalloptGuard {
    MalloptGuard() {
      (void)mallopt(M_MMAP_THRESHOLD,
                    1 << 30);  // NOLINT(concurrency-mt-unsafe)
      (void)mallopt(M_TRIM_THRESHOLD,
                    1 << 30);  // NOLINT(concurrency-mt-unsafe)
    }
    MalloptGuard(const MalloptGuard&) = delete;
    MalloptGuard& operator=(const MalloptGuard&) = delete;
    MalloptGuard(MalloptGuard&&) = delete;
    MalloptGuard& operator=(MalloptGuard&&) = delete;
    ~MalloptGuard() {
      (void)mallopt(M_MMAP_THRESHOLD,
                    512 << 20);  // NOLINT(concurrency-mt-unsafe)
      (void)mallopt(M_TRIM_THRESHOLD,
                    512 << 20);  // NOLINT(concurrency-mt-unsafe)
    }
  } guard;
  constexpr size_t kChunk = size_t{512} << 20;
  std::vector<char> retained(kChunk);
  for (size_t i = 0; i < kChunk; i += 4096) {
    retained[i] = 3;
  }
  retained.clear();
  retained.shrink_to_fit();
  const uint64_t anon_retained = platform::CurrentProcessAnonRssBytes();
  // limit = 4/3 RSS puts RSS between 3/4 of the RSS warning line (7/8 of the
  // limit) and the line itself: trim-eligible, yet grants are still admitted.
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  const uint64_t rss = platform::CurrentProcessRssBytes();
  b.ResetForTest(static_cast<size_t>(rss / 3 * 4), 0, 0,
                 /*check_rss_pressure=*/true);
  std::this_thread::sleep_for(std::chrono::milliseconds(25));
  if (!ProcessMemoryBudget::ShouldTrimHeapAfterQuery(
          size_t{64} << 20, b.SampledRssBytes(/*force_refresh=*/true),
          anon_retained, b.TotalUsed(), b.Limit(), b.RssWarnLimit())) {
    b.ResetForTest(0);
    GTEST_SKIP() << "allocator returned the pages on free; nothing to trim";
  }
  QueryMemoryCoordinator coordinator(&b);
  auto small_grant = coordinator.AcquireGrant(size_t{1} << 20);
  auto large_grant = coordinator.AcquireGrant(size_t{32} << 20);
  ASSERT_TRUE(small_grant.HasValue());
  ASSERT_TRUE(large_grant.HasValue());

  small_grant.Value().ReleaseGrant();
  const uint64_t anon_after_small = platform::CurrentProcessAnonRssBytes();
  large_grant.Value().ReleaseGrant();
  const uint64_t anon_after_large = platform::CurrentProcessAnonRssBytes();

  b.ResetForTest(0);
  EXPECT_GT(anon_after_small + (size_t{256} << 20), anon_retained);
  EXPECT_LT(anon_after_large + (size_t{256} << 20), anon_retained);
#endif
}

TEST(MemoryBudgetTest, TempDirectoryRespectsRegisteredDefaultWhenEnvUnset) {
  if (::tinylamb::platform::GetEnv("TINYLAMB_TEMP") != nullptr) {
    GTEST_SKIP() << "TINYLAMB_TEMP explicitly set in caller environment";
  }
  // Unique per-process/per-run path: a fixed name in the shared temp dir is
  // not parallel-safe and a stale directory must never be removed.
  static std::atomic<uint64_t> unique_counter{0};
  const auto tmp =
      std::filesystem::temp_directory_path() /
      ("tl_budget_tmp_test_" + std::to_string(platform::GetPid()) + "_" +
       std::to_string(unique_counter.fetch_add(1, std::memory_order_relaxed)));
  // The default temp directory is process-global: restore it (and clean up
  // the path) on every exit path so a fatal assertion or exception cannot
  // leak the override into later tests. The guard type is non-copyable by
  // design.
  struct
      DefaultTempDirReset {  // NOLINT(cppcoreguidelines-special-member-functions)
    ~DefaultTempDirReset() {
      ProcessMemoryBudget::SetDefaultTempDirectory({});
      std::error_code ec;
      std::filesystem::remove_all(path, ec);
    }
    std::filesystem::path path;
  } reset{tmp};
  ProcessMemoryBudget::SetDefaultTempDirectory(tmp);
  EXPECT_EQ(ProcessMemoryBudget::ResolveTempDirectory(), tmp);
}

TEST(MemoryBudgetTest, TracksPerPoolPeaksAndTxPool) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/2000, /*storage_limit_bytes=*/1000,
                 /*columnar_limit_bytes=*/500, /*check_rss_pressure=*/false);
  b.ResetPeaks();

  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, 300));
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 200));
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 250));
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kTx, 150));
  EXPECT_EQ(b.TxUsed(), 150U);
  EXPECT_EQ(b.TotalUsed(), 900U);

  b.Release(MemoryPoolKind::kTx, 100);
  b.Release(MemoryPoolKind::kQuery, 200);
  EXPECT_EQ(b.TxPeak(), 150U);
  EXPECT_EQ(b.QueryPeak(), 250U);
  EXPECT_EQ(b.StoragePeak(), 300U);
  EXPECT_EQ(b.ColumnarPeak(), 200U);
  EXPECT_EQ(b.TotalPeak(), 900U);
  // RSS bookkeeping must stay meaningful: the process is resident (a 0
  // reading means sampling silently broke) and "unaccounted" RSS is
  // rss - tracked clamped at zero, so it can never exceed the host's
  // physical memory (an underflow would produce a huge value here).
  EXPECT_GT(platform::CurrentProcessRssBytes(), 0U);
  EXPECT_LE(b.CurrentUnaccountedRssBytes(), platform::PhysicalMemoryBytes());
  b.ResetForTest(0);
}

TEST(MemoryBudgetTest, FaultInjectionAndQueryTelemetryScope) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/4096, 0, 0, /*check_rss_pressure=*/false);
  b.ResetTestKnobs();

  b.SetTestMemoryFailCountdown(2);
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 64));
  EXPECT_FALSE(
      b.TryReserve(MemoryPoolKind::kQuery, 64));  // countdown == 1 -> fail
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 64));  // recovered

  b.SetTestSpillIoFailCountdown(1);
  EXPECT_TRUE(b.ConsumeInjectedSpillIoFailure());
  EXPECT_FALSE(b.ConsumeInjectedSpillIoFailure());

  b.SetTestOpMemoryBytes(size_t{1} << 20);
  b.SetTestAlwaysSpill(true);
  b.SetTestTempLimitBytes(size_t{64} << 20);
  EXPECT_EQ(b.OpMemoryOverrideBytes(), size_t{1} << 20);
  EXPECT_TRUE(b.AlwaysSpillEnabled());
  EXPECT_EQ(b.TempLimitBytes(), size_t{64} << 20);

  OocQueryMetrics qm;
  {
    OocQueryScope scope(&qm);
    b.RecordOperatorPeakBytes(4096);
    b.RecordSpillBytes(8192);
    b.RecordPartitionDepth(3);
    b.RecordSkewFallback();
    b.RecordReclaim(1024);
  }
  const OocTelemetrySnapshot snap = qm.Snapshot();
  EXPECT_EQ(snap.op_peak_bytes, 4096U);
  EXPECT_EQ(snap.spill_bytes, 8192U);
  EXPECT_EQ(snap.spill_ops, 1U);
  EXPECT_EQ(snap.max_partition_depth, 3U);
  EXPECT_EQ(snap.skew_fallbacks, 1U);
  EXPECT_EQ(snap.reclaim_calls, 1U);
  EXPECT_EQ(snap.reclaim_bytes, 1024U);

  // Per-query metrics must keep receiving updates even after the global
  // telemetry peak is already higher (the per-row hot path skips the global
  // CAS unless a new global peak is reached).
  OocQueryMetrics qm1;
  OocQueryMetrics qm2;
  b.RecordOperatorPeakBytes(1 << 20);
  {
    OocQueryScope s1(&qm1);
    b.RecordOperatorPeakBytes(4096);
  }
  {
    OocQueryScope s2(&qm2);
    b.RecordOperatorPeakBytes(8192);
  }
  EXPECT_EQ(qm1.Snapshot().op_peak_bytes, 4096U);
  EXPECT_EQ(qm2.Snapshot().op_peak_bytes, 8192U);
  EXPECT_GE(b.TelemetrySnapshot().op_peak_bytes, size_t{1} << 20);

  b.ResetTestKnobs();
  b.ResetForTest(0);
}

TEST(MemoryBudgetTest, SpillIoSumsWorkersWithoutCountingRepeatedScopes) {
  auto& budget = ProcessMemoryBudget::Global();
  OocQueryMetrics query, build, probe;
  const auto before = budget.TelemetrySnapshot();

  {
    OocQueryScope outer(&query);
    {
      OocQueryScope stage(&build);
      ASSERT_TRUE(RunParallelTasks(4, [&](size_t) {
                    OocQueryScope worker(&query);
                    budget.RecordSpillBytes(64, 17);
                  }).ok());
    }
    {
      OocQueryScope stage(&probe);
      budget.RecordSpillRead(32, 19);
      budget.RecordSpillRead(96, 23);
    }
  }

  const auto writes = build.Snapshot();
  EXPECT_EQ(writes.spill_ops, 4U);
  EXPECT_EQ(writes.spill_bytes, 256U);
  EXPECT_EQ(writes.spill_write_ns, 68U);
  EXPECT_EQ(writes.spill_read_ops, 0U);
  const auto reads = probe.Snapshot();
  EXPECT_EQ(reads.spill_ops, 0U);
  EXPECT_EQ(reads.spill_read_ops, 2U);
  EXPECT_EQ(reads.spill_read_bytes, 128U);
  EXPECT_EQ(reads.spill_read_ns, 42U);
  const auto total = query.Snapshot();
  EXPECT_EQ(total.spill_ops, writes.spill_ops);
  EXPECT_EQ(total.spill_bytes, writes.spill_bytes);
  EXPECT_EQ(total.spill_write_ns, writes.spill_write_ns);
  EXPECT_EQ(total.spill_read_ops, reads.spill_read_ops);
  EXPECT_EQ(total.spill_read_bytes, reads.spill_read_bytes);
  EXPECT_EQ(total.spill_read_ns, reads.spill_read_ns);
  const auto after = budget.TelemetrySnapshot();
  EXPECT_EQ(after.spill_write_ns - before.spill_write_ns, total.spill_write_ns);
  EXPECT_EQ(after.spill_read_ns - before.spill_read_ns, total.spill_read_ns);
}

TEST(MemoryBudgetTest, PartitionSizesMergeAcrossWorkersAndNestedScopes) {
  OocQueryMetrics query, build, probe;
  constexpr uint64_t base = uint64_t{1} << 32;

  {
    OocQueryScope outer(&query);
    {
      OocQueryScope stage(&build);
      ASSERT_TRUE(RunParallelTasks(4, [&](size_t i) {
                    OocQueryScope worker(&query);
                    OocQueryScope::RecordSpillPartition(base + i);
                  }).ok());
    }
    {
      OocQueryScope stage(&probe);
      OocQueryScope::RecordSpillPartition(0);
      OocQueryScope::RecordSpillPartition(32, true);
    }
  }

  const auto root = build.Snapshot();
  EXPECT_EQ(root.partition_count, 4U);
  EXPECT_EQ(root.partition_bytes, 4 * base + 6);
  EXPECT_EQ(root.max_partition_bytes, base + 3);
  EXPECT_EQ(root.min_partition_bytes, base);
  EXPECT_EQ(root.spill_repartition_bytes, 0U);
  const auto child = probe.Snapshot();
  EXPECT_EQ(child.partition_count, 1U);
  EXPECT_EQ(child.partition_bytes, 32U);
  EXPECT_EQ(child.min_partition_bytes, 32U);
  const auto total = query.Snapshot();
  EXPECT_EQ(total.partition_count, 5U);
  EXPECT_EQ(total.partition_bytes, 4 * base + 38);
  EXPECT_EQ(total.max_partition_bytes, base + 3);
  EXPECT_EQ(total.min_partition_bytes, 32U);
  EXPECT_EQ(total.spill_repartition_bytes, 32U);
}

TEST(MemoryBudgetTest, TlcsReadCountsTransfersAndViewsInTheirOwnStage) {
  OocQueryMetrics query, scan, mapped;
  OocQueryScope::RecordTlcsRead(7, 7, false);

  {
    OocQueryScope outer(&query);
    {
      OocQueryScope stage(&scan);
      OocQueryScope::RecordTlcsRead(0, 4096, false);
      const auto prefetched = scan.Snapshot();
      EXPECT_EQ(prefetched.tlcs_requested_bytes, 0U);
      EXPECT_EQ(prefetched.tlcs_pread_calls, 1U);
      EXPECT_EQ(prefetched.tlcs_pread_bytes, 4096U);
      ASSERT_TRUE(RunParallelTasks(4, [&](size_t) {
                    OocQueryScope worker(&query);
                    OocQueryScope::RecordTlcsRead(256, 0, false);
                  }).ok());
      OocQueryScope::RecordTlcsRead(100, 63, false);
      OocQueryScope::RecordTlcsRead(0, 0, false);
    }
    {
      OocQueryScope stage(&mapped);
      OocQueryScope::RecordTlcsRead(512, 0, true);
    }
  }
  OocQueryScope::RecordTlcsRead(10, 0, true);

  const auto read = scan.Snapshot();
  EXPECT_EQ(read.tlcs_requested_bytes, 1124U);
  EXPECT_EQ(read.tlcs_pread_bytes, 4159U);
  EXPECT_EQ(read.tlcs_pread_calls, 2U);
  EXPECT_EQ(read.tlcs_mapped_bytes, 0U);
  const auto view = mapped.Snapshot();
  EXPECT_EQ(view.tlcs_requested_bytes, 512U);
  EXPECT_EQ(view.tlcs_mapped_bytes, 512U);
  EXPECT_EQ(view.tlcs_pread_bytes, 0U);
  EXPECT_EQ(view.tlcs_pread_calls, 0U);
  const auto all = query.Snapshot();
  EXPECT_EQ(all.tlcs_requested_bytes, 1636U);
  EXPECT_EQ(all.tlcs_pread_bytes, 4159U);
  EXPECT_EQ(all.tlcs_pread_calls, 2U);
  EXPECT_EQ(all.tlcs_mapped_bytes, 512U);
}

TEST(MemoryBudgetTest, OverReleaseClampsToPoolWithoutCorruptingTotalUsed) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/4096, /*storage_limit_bytes=*/0,
                 /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, 1000));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 200));
  EXPECT_EQ(b.TotalUsed(), 1200U);

  // Releasing more than kQuery currently holds must clamp to kQuery's 200 and
  // leave kStorage's 1000 intact in TotalUsed().
  b.Release(MemoryPoolKind::kQuery, 900);
  EXPECT_EQ(b.QueryUsed(), 0U);
  EXPECT_EQ(b.StorageUsed(), 1000U);
  EXPECT_EQ(b.TotalUsed(), 1000U);

  b.Release(MemoryPoolKind::kQuery, 100);
  EXPECT_EQ(b.TotalUsed(), 1000U);

  b.ResetForTest(0);
}

// #982: the RSS gate counts heap the allocator retains after free().  A
// TryReserveWithReclaim that is refused only by that gate must purge the
// retained heap (ReleaseFreeHeapToOs) and re-sample before giving up, or the
// freed-but-resident pages starve every later grant forever (TPC-H system
// allocator: Q9 degradation, then all later queries time out).
TEST(MemoryBudgetTest, RssGatedReclaimPurgesRetainedHeapBeforeRefusing) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  const uint64_t base = platform::CurrentProcessRssBytes();
  if (base == 0) {
    GTEST_SKIP() << "no process RSS sampling on this platform";
  }
#ifdef TINYLAMB_MEMORY_TEST_CAN_MALLOPT
  // These process-wide allocator knobs are changed by this single-threaded
  // test before it allocates the reclaim workload.
  const int saved_mmap =
      mallopt(M_MMAP_THRESHOLD, 1 << 30);  // NOLINT(concurrency-mt-unsafe)
  const int saved_trim =
      mallopt(M_TRIM_THRESHOLD, 1 << 30);  // NOLINT(concurrency-mt-unsafe)
#endif
  struct MalloptRestoreGuard {
#ifdef TINYLAMB_MEMORY_TEST_CAN_MALLOPT
    int saved_mmap;
    int saved_trim;
    MalloptRestoreGuard(int mmap_val, int trim_val)
        : saved_mmap(mmap_val), saved_trim(trim_val) {}
    MalloptRestoreGuard(const MalloptRestoreGuard&) = delete;
    MalloptRestoreGuard& operator=(const MalloptRestoreGuard&) = delete;
    MalloptRestoreGuard(MalloptRestoreGuard&&) = delete;
    MalloptRestoreGuard& operator=(MalloptRestoreGuard&&) = delete;
    ~MalloptRestoreGuard() {
      mallopt(M_MMAP_THRESHOLD, saved_mmap);  // NOLINT(concurrency-mt-unsafe)
      mallopt(M_TRIM_THRESHOLD, saved_trim);  // NOLINT(concurrency-mt-unsafe)
    }
#endif
  };
#ifdef TINYLAMB_MEMORY_TEST_CAN_MALLOPT
  MalloptRestoreGuard mallopt_guard(saved_mmap, saved_trim);
#else
  MalloptRestoreGuard mallopt_guard{};
  (void)mallopt_guard;
#endif
  constexpr size_t kChunk = size_t{384} << 20;
  std::vector<char> retained(kChunk);
  for (size_t i = 0; i < kChunk; i += 4096) {
    retained[i] = 2;
  }
  retained.clear();
  retained.shrink_to_fit();
  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  const uint64_t rss_retained = platform::CurrentProcessRssBytes();
  if (rss_retained < base + (size_t{256} << 20)) {
    GTEST_SKIP() << "allocator returned the pages on free; nothing to purge";
  }
  // Place the RSS cap strictly between the retained-heap reading and the
  // (approximately base) reading a successful purge produces.
  const uint64_t gate = (rss_retained + base) / 2;
  if (gate >
      (static_cast<uint64_t>(std::numeric_limits<size_t>::max()) - 8) * 7 / 8) {
    GTEST_SKIP() << "RSS gate cannot be represented by size_t";
  }
  b.ResetForTest(static_cast<size_t>((gate * 8 / 7) + 8), 0, 0,
                 /*check_rss_pressure=*/true);
  // ResetForTest clears the RSS sample. CanReserve reads only the cached
  // value, so sample the retained heap before checking the gate.
  (void)b.SampledRssBytes(/*force_refresh=*/true);
  const bool refused_before =
      !b.CanReserve(MemoryPoolKind::kQuery, size_t{64} << 10);
  std::this_thread::sleep_for(std::chrono::milliseconds(25));
  Status status;
  const bool reclaimed = b.TryReserveWithReclaim(MemoryPoolKind::kQuery,
                                                 size_t{64} << 10, &status);
  if (reclaimed) {
    b.Release(MemoryPoolKind::kQuery, size_t{64} << 10);
    // The gate was closed moments ago (refused_before), so the reservation
    // could only pass if the reclaim path actually purged the retained heap
    // and the forced re-sample landed below the gate.  A grant admitted on a
    // stale/low RSS sample without the purge would leave RSS at the
    // retained level, which sits >128 MiB above the gate; allow half that
    // as noise margin.
    const uint64_t rss_after = platform::CurrentProcessRssBytes();
    EXPECT_LT(rss_after, gate + (size_t{64} << 20))
        << "TryReserveWithReclaim succeeded without lowering RSS below the "
           "gate: the retained-heap purge never ran (#982)";
  }
  b.ResetForTest(0);
  if (!refused_before) {
    GTEST_SKIP() << "RSS gate never closed (noise in RSS readings)";
  }
  if (!reclaimed) {
    // Diagnostic: if a purge could have opened the gate but the reclaim path
    // did not run one, this is the #982 starvation itself, not environment
    // noise.  Only a purge that fails to lower RSS at all is an
    // unsupported-allocator situation.
    std::this_thread::sleep_for(std::chrono::milliseconds(25));
    const bool manual_purge_ran = platform::ReleaseFreeHeapToOs();
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    const uint64_t rss_after_manual_purge = platform::CurrentProcessRssBytes();
    if (manual_purge_ran && rss_after_manual_purge < gate) {
      GTEST_FAIL() << "TryReserveWithReclaim refused a grant that a heap purge "
                      "would have admitted (#982 retained-heap starvation): "
                   << status.GetMessage();
    }
    GTEST_SKIP() << "purge left RSS above the cap on this allocator: "
                 << status.GetMessage();
  }
}

// #1054: Release() is the OOC free hot path; the notification must not take
// hooks_mu_ or allocate, and a lost try_lock must not silently drop a wake-up
// (a dropped notification costs every grant waiter a full poll slice).
TEST(MemoryBudgetTest, ReleaseNotifiesEveryListenerWithoutDrops) {
  ProcessMemoryBudget& b = ProcessMemoryBudget::Global();
  b.ResetForTest(0);
  std::atomic<uint64_t> hits1{0};
  std::atomic<uint64_t> hits2{0};
  std::atomic<uint64_t> hits3{0};
  const uint64_t id1 = b.RegisterReleaseListener(
      [&] { hits1.fetch_add(1, std::memory_order_relaxed); });
  const ScopedReleaseListener guard1(b, id1);
  const uint64_t id2 = b.RegisterReleaseListener(
      [&] { hits2.fetch_add(1, std::memory_order_relaxed); });
  const ScopedReleaseListener guard2(b, id2);
  constexpr int kThreads = 8;
  constexpr int kReleases = 500;
  std::vector<std::thread> workers;
  workers.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    workers.emplace_back([&] {
      for (int i = 0; i < kReleases; ++i) {
        b.Release(MemoryPoolKind::kQuery, 1);
      }
    });
  }
  for (std::thread& w : workers) {
    w.join();
  }
  EXPECT_EQ(hits1.load(), static_cast<uint64_t>(kThreads * kReleases));
  EXPECT_EQ(hits2.load(), static_cast<uint64_t>(kThreads * kReleases));

  b.UnregisterReleaseListener(id2);
  b.Release(MemoryPoolKind::kQuery, 1);
  EXPECT_EQ(hits1.load(), static_cast<uint64_t>(kThreads * kReleases) + 1);
  EXPECT_EQ(hits2.load(), static_cast<uint64_t>(kThreads * kReleases));

  // A throwing listener must not suppress the listeners registered after it.
  const uint64_t id_throw = b.RegisterReleaseListener([] { throw 1; });
  const ScopedReleaseListener guard_throw(b, id_throw);
  const uint64_t id3 = b.RegisterReleaseListener(
      [&] { hits3.fetch_add(1, std::memory_order_relaxed); });
  const ScopedReleaseListener guard3(b, id3);
  b.Release(MemoryPoolKind::kQuery, 1);
  EXPECT_EQ(hits3.load(), 1U);

  b.UnregisterReleaseListener(id1);
  b.UnregisterReleaseListener(id_throw);
  b.UnregisterReleaseListener(id3);
  b.Release(MemoryPoolKind::kQuery, 1);
  EXPECT_EQ(hits1.load(), static_cast<uint64_t>(kThreads * kReleases) + 2);
  EXPECT_EQ(hits3.load(), 1U);
  b.ResetForTest(0);
}

// T1838: Ok() tracks EVERY failed reservation (ctor, TryAdd,
// TryAddWithReclaim), so a RAII charge can be health-checked after the fact
// instead of only at construction.
TEST(MemoryBudgetTest, ChargeOkTracksReservationFailures) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/1 << 20, 0, 0, /*check_rss_pressure=*/false);
  {
    ProcessMemoryCharge good(MemoryPoolKind::kQuery, 512);
    EXPECT_TRUE(good.Ok());
    EXPECT_TRUE(good.TryAdd(512));
    EXPECT_TRUE(good.Ok());
    EXPECT_FALSE(good.TryAdd(size_t{1} << 40));
    EXPECT_FALSE(good.Ok());
    EXPECT_FALSE(good.TryAddWithReclaim(size_t{1} << 40));
    EXPECT_FALSE(good.Ok());
    EXPECT_EQ(good.Bytes(), 1024U);
    ProcessMemoryCharge failed_ctor(MemoryPoolKind::kQuery, size_t{1} << 40);
    EXPECT_FALSE(failed_ctor.Ok());
    EXPECT_EQ(failed_ctor.Bytes(), 0U);
  }
  b.ResetForTest(0);
}

// T1836/T1383: RssWarnLimit is the single ADR 0003 87.5% line and
// UnderMemoryPressure reads it (plus the 80% usage soft limit) — not the
// 80% SoftLimit for RSS.
TEST(MemoryBudgetTest, RssWarnLimitFormulaAndPressure) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/8000, 0, 0, /*check_rss_pressure=*/false);
  EXPECT_EQ(b.RssWarnLimit(), 7000U);  // 0.875 * limit
  EXPECT_EQ(b.SoftLimit(), 6400U);
  EXPECT_FALSE(b.UnderMemoryPressure());  // no usage, RSS not sampled
  {
    ProcessMemoryCharge charge(MemoryPoolKind::kQuery);
    // Forced past the soft line (respect_soft_limit=false bypasses it).
    ASSERT_TRUE(charge.TryAdd(6500, /*respect_soft_limit=*/false));
    EXPECT_TRUE(b.UnderMemoryPressure());
  }
  EXPECT_FALSE(b.UnderMemoryPressure());
  b.ResetForTest(/*limit_bytes=*/8000, 0, 0, /*check_rss_pressure=*/true);
  // Any live process RSS clears the 7000-byte cap: pressure must report the
  // RssWarnLimit path (87.5%), matching what CanReserve enforces.
  EXPECT_TRUE(b.UnderMemoryPressure());
  b.ResetForTest(0);
}

// T1383/T1836: the 80% soft line between SoftLimit and RssWarnLimit is
// reserved-approval headroom, not "pressure" — UnderMemoryPressure must keep
// reporting false there (the old RSS/usage confusion used SoftLimit for the
// RSS side; usage above soft is still pressure, so exercise a limit whose
// soft line sits below live test-binary RSS usage assumptions by disabling
// the RSS check and driving usage stepwise).
TEST(MemoryBudgetTest, UnderMemoryPressureTracksSoftLineNotWarnLine) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/100000000, 0, 0,
                 /*check_rss_pressure=*/false);
  ProcessMemoryCharge charge(MemoryPoolKind::kQuery);
  ASSERT_TRUE(charge.TryAdd(70000000));  // below the 80M soft line
  EXPECT_FALSE(b.UnderMemoryPressure());
  EXPECT_TRUE(b.CanReserve(MemoryPoolKind::kStorage, 1));  // below soft
  ASSERT_TRUE(charge.TryAdd(15000000, /*respect_soft_limit=*/false));  // 85M
  EXPECT_TRUE(b.UnderMemoryPressure());  // >= soft 80M
  charge.Release(15000000);
  EXPECT_FALSE(b.UnderMemoryPressure());
  b.ResetForTest(0);
}

// T1836 discriminator: put live RSS strictly between the 80% SoftLimit and
// the 87.5% RssWarnLimit. The old RSS-vs-SoftLimit comparison reports
// pressure there; the RssWarnLimit-based check does not.
TEST(MemoryBudgetTest, UnderMemoryPressureUsesRssWarnLine) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/0, 0, 0, /*check_rss_pressure=*/false);
  // Pin RSS with a 64 MiB touched buffer so live RSS is large and stable
  // against the ±4.4% band margins (small test binaries sit near page-cache
  // noise otherwise and the guard below would just skip).
  std::vector<char> anchor(size_t{64} << 20, 1);
  const uint64_t rss0 = platform::CurrentProcessRssBytes();
  if (rss0 < (size_t{16} << 20)) {
    GTEST_SKIP() << "RSS reporting unavailable: " << rss0;
  }
  // soft = 0.8 * (rss/0.8375) = 0.955*rss < rss < 1.045*rss = warn.
  const auto limit = static_cast<size_t>(
      rss0 * 10000ULL / 8375ULL);  // NOLINT(modernize-use-auto)
  b.ResetForTest(/*limit_bytes=*/limit, 0, 0,
                 /*check_rss_pressure=*/true);
  const uint64_t rss_now = platform::CurrentProcessRssBytes();
  if (rss_now >= b.SoftLimit() && rss_now < b.RssWarnLimit()) {
    EXPECT_FALSE(b.UnderMemoryPressure())
        << "rss=" << rss_now << " soft=" << b.SoftLimit()
        << " warn=" << b.RssWarnLimit();
  }
  b.ResetForTest(0);
}

// T1835: ReserveEmergency enforces EmergencyLimit() centrally on the
// aggregate ledger — grants up to the cap, rejects beyond it without
// touching any counter, and re-grants after releases.
TEST(MemoryBudgetTest, EmergencyReserveHonorsAggregateLimit) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{256} << 20, 0, 0,
                 /*check_rss_pressure=*/false);
  const size_t cap = b.EmergencyLimit();  // min(64 MiB, limit / 20)
  ASSERT_GT(cap, size_t{0});
  EXPECT_TRUE(b.ReserveEmergency(MemoryPoolKind::kStorage, cap / 2));
  EXPECT_EQ(b.EmergencyUsed(), cap / 2);
  // Beyond the aggregate cap: rejected, and NOTHING moved (baseline added
  // unconditionally and let the ledger grow past the design limit).
  EXPECT_FALSE(b.ReserveEmergency(MemoryPoolKind::kStorage, cap));
  EXPECT_EQ(b.EmergencyUsed(), cap / 2);
  EXPECT_TRUE(b.ReserveEmergency(
      MemoryPoolKind::kStorage,
      cap - cap / 2));  // NOLINT(readability-math-missing-parentheses)
  EXPECT_EQ(b.EmergencyUsed(), cap);
  b.ReleaseEmergency(MemoryPoolKind::kStorage, cap);
  EXPECT_EQ(b.EmergencyUsed(),
            0u);  // NOLINT(readability-uppercase-literal-suffix)
  EXPECT_TRUE(b.ReserveEmergency(MemoryPoolKind::kTx, 1));  // room again
  b.ReleaseEmergency(MemoryPoolKind::kTx, 1);
  b.ResetForTest(0);
}

// A failed CAS in ReleaseEmergency used to leave `released` at the failed
// iteration's value.  When another thread drained the ledger to zero first,
// the loop exited and handed back bytes this thread never removed, silently
// eating an unrelated pool reservation.  Racing several releasers against a
// small emergency charge makes the stale-credit path fire reliably.
TEST(MemoryBudgetTest, ReleaseEmergencyDoesNotOverCreditOnCasFailure) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{256} << 20, 0, 0,
                 /*check_rss_pressure=*/false);
  constexpr size_t kBase = size_t{1} << 20;
  ASSERT_TRUE(b.TryReserveNoFault(MemoryPoolKind::kQuery, kBase));
  constexpr int kThreads = 8;
  for (int round = 0; round < 40; ++round) {
    ASSERT_TRUE(b.ReserveEmergency(MemoryPoolKind::kQuery, kThreads));
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int i = 0; i < kThreads; ++i) {
      workers.emplace_back(
          [&b] { b.ReleaseEmergency(MemoryPoolKind::kQuery, 1); });
    }
    for (auto& worker : workers) {
      worker.join();
    }
    ASSERT_EQ(b.EmergencyUsed(), 0U);
    ASSERT_EQ(b.QueryUsed(), kBase)
        << "round " << round << ": unrelated pool charge was consumed";
  }
  b.ResetForTest(0);
}

// T1965: the const getters Available()/CanReserve() are pure observers —
// asking them must not advance the RSS sample tick, read /proc, or move
// peak telemetry (the sampler itself keeps doing all three).
TEST(MemoryBudgetTest, ConstBudgetGettersDoNotAdvanceRssSampling) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{1} << 30, 0, 0,
                 /*check_rss_pressure=*/true);
  // ResetForTest zeroes both the cached sample and peak RSS, so any Peak
  // movement here proves the getters drove the sampler themselves.
  for (int i = 0; i < 300; ++i) {
    (void)b.Available();
    (void)b.CanReserve(MemoryPoolKind::kQuery, 1);
  }
  EXPECT_EQ(b.PeakRssBytes(),
            0u);  // NOLINT(readability-uppercase-literal-suffix)
  EXPECT_GT(b.SampledRssBytes(/*force_refresh=*/true),
            0u);  // NOLINT(readability-uppercase-literal-suffix)
  EXPECT_GT(b.PeakRssBytes(),
            0u);  // NOLINT(readability-uppercase-literal-suffix)
  // The pure getters then read that cached sample without re-sampling.
  const uint64_t peak_before = b.PeakRssBytes();
  (void)b.Available();
  (void)b.CanReserve(MemoryPoolKind::kQuery, 1);
  EXPECT_EQ(b.PeakRssBytes(), peak_before);
  b.ResetForTest(0);
}

TEST(MemoryBudgetTest, ThreadColumnarReleasedBytesTracksOnlyCallingThread) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(size_t{1} << 20);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 4096));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 2048));
  const size_t before = ProcessMemoryBudget::ThreadColumnarReleasedBytes();

  std::thread other([&b] { b.Release(MemoryPoolKind::kColumnar, 4096); });
  other.join();
  const size_t after_other = ProcessMemoryBudget::ThreadColumnarReleasedBytes();
  b.Release(MemoryPoolKind::kColumnar, 2048);
  const size_t after_self = ProcessMemoryBudget::ThreadColumnarReleasedBytes();

  EXPECT_EQ(after_other - before, 0U);
  EXPECT_EQ(after_self - before, 2048U);
  b.ResetForTest(0);
}

TEST(MemoryBudgetTest, SpillStoreGlobalTempLimitIsAggregateAcrossInstances) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(0);
  b.SetTestTempLimitBytes(2 * SpillStore::kBlockSize);

  const std::string one_block(SpillStore::kBlockSize, 'z');
  {
    SpillStore store_a;
    SpillStore store_b;
    auto seg_a = store_a.AllocateSegment();
    auto seg_b = store_b.AllocateSegment();
    ASSERT_TRUE(seg_a.HasValue());
    ASSERT_TRUE(seg_b.HasValue());

    ASSERT_EQ(store_a.Append(seg_a.Value(), one_block.data(), one_block.size()),
              Status::kSuccess);
    ASSERT_EQ(store_b.Append(seg_b.Value(), one_block.data(), one_block.size()),
              Status::kSuccess);
    EXPECT_EQ(b.TempBytesUsed(), 2 * SpillStore::kBlockSize);

    // Aggregate cap is reached across both independent stores.
    EXPECT_EQ(store_a.Append(seg_a.Value(), one_block.data(), one_block.size())
                  .GetCode(),
              StatusCode::kNoSpace);
    EXPECT_EQ(store_b.Append(seg_b.Value(), one_block.data(), one_block.size())
                  .GetCode(),
              StatusCode::kNoSpace);

    // Dropping store_a's segment frees global temp space for store_b.
    store_a.DropSegment(seg_a.Value());
    EXPECT_EQ(b.TempBytesUsed(), SpillStore::kBlockSize);
    EXPECT_EQ(store_b.Append(seg_b.Value(), one_block.data(), one_block.size()),
              Status::kSuccess);
    EXPECT_EQ(b.TempBytesUsed(), 2 * SpillStore::kBlockSize);
  }

  EXPECT_EQ(b.TempBytesUsed(), 0U);
  b.ResetTestKnobs();
}

TEST(MemoryBudgetTest, ParseTempLimitBytesFallsBackToFiniteCapOnMalformed) {
  EXPECT_EQ(ProcessMemoryBudget::ParseTempLimitBytes(nullptr), 0U);
  EXPECT_EQ(ProcessMemoryBudget::ParseTempLimitBytes(""), 0U);
  EXPECT_EQ(ProcessMemoryBudget::ParseTempLimitBytes("0"), 0U);
  EXPECT_EQ(ProcessMemoryBudget::ParseTempLimitBytes("4096"), 4096U);

  const size_t fallback = ProcessMemoryBudget::kMalformedTempLimitFallbackBytes;
  EXPECT_GT(fallback, 0U);
  EXPECT_EQ(ProcessMemoryBudget::ParseTempLimitBytes("1GB"), fallback);
  EXPECT_EQ(ProcessMemoryBudget::ParseTempLimitBytes("-5"), fallback);
  EXPECT_EQ(ProcessMemoryBudget::ParseTempLimitBytes("+100"), fallback);
  EXPECT_EQ(ProcessMemoryBudget::ParseTempLimitBytes("abc"), fallback);
  EXPECT_EQ(ProcessMemoryBudget::ParseTempLimitBytes(
                "99999999999999999999999999999999"),
            fallback);
}

TEST(MemoryBudgetTest, ExplicitLargeLimitScalesPoolsAndEliminatesDeadMemory) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  const auto saved_limit =
      platform::GetEnvString("TINYLAMB_MEMORY_LIMIT_BYTES");
  const auto saved_bp = platform::GetEnvString("TINYLAMB_BUFFER_POOL_BYTES");
  const auto saved_col =
      platform::GetEnvString("TINYLAMB_COLUMNAR_CACHE_BYTES");
  struct RestoreEnv {  // NOLINT(cppcoreguidelines-special-member-functions)
    std::optional<std::string> limit;
    std::optional<std::string> bp;
    std::optional<std::string> col;
    ~RestoreEnv() {
      auto restore = [](const char* name,
                        const std::optional<std::string>& val) {
        if (val.has_value()) {
          (void)platform::SetEnv(name, val->c_str(), 1);
        } else {
          (void)platform::UnsetEnv(name);
        }
      };
      restore("TINYLAMB_MEMORY_LIMIT_BYTES", limit);
      restore("TINYLAMB_BUFFER_POOL_BYTES", bp);
      restore("TINYLAMB_COLUMNAR_CACHE_BYTES", col);
    }
  } restore_env{.limit = saved_limit, .bp = saved_bp, .col = saved_col};

  constexpr size_t kLimit64GiB = size_t{64} << 30;
  ASSERT_EQ(platform::SetEnv("TINYLAMB_MEMORY_LIMIT_BYTES",
                             std::to_string(kLimit64GiB).c_str(), 1),
            0);
  ASSERT_EQ(platform::UnsetEnv("TINYLAMB_BUFFER_POOL_BYTES"), 0);
  ASSERT_EQ(platform::UnsetEnv("TINYLAMB_COLUMNAR_CACHE_BYTES"), 0);

  const auto cfg = ProcessMemoryBudget::ComputeConfigFromEnv();
  EXPECT_EQ(cfg.limit, kLimit64GiB);
  EXPECT_EQ(cfg.storage_limit, kLimit64GiB / 4);
  EXPECT_EQ(cfg.columnar_limit, kLimit64GiB / 2);
  EXPECT_LE(cfg.storage_floor, cfg.storage_limit);
  EXPECT_LE(cfg.columnar_floor, cfg.columnar_limit);

  b.ApplyConfigForTest(cfg, /*check_rss_pressure=*/false);
  const size_t soft = b.SoftLimit();
  // Only kHigh kColumnar reservations (JIT) may use the reserve.
  const size_t jit_reserve = cfg.columnar_high_prio_reserve;
  EXPECT_EQ(jit_reserve, size_t{64} << 20);
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), jit_reserve);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, cfg.storage_limit));
  const size_t q_room = soft - cfg.storage_limit - cfg.tx_floor - jit_reserve;
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, q_room));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kTx, cfg.tx_floor));
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kQuery, 1));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, jit_reserve, true,
                           MemoryReservePriority::kHigh));
  EXPECT_EQ(b.TotalUsed(), soft);
  b.Release(MemoryPoolKind::kStorage, cfg.storage_limit);
  b.Release(MemoryPoolKind::kQuery, q_room);
  b.Release(MemoryPoolKind::kTx, cfg.tx_floor);
  b.Release(MemoryPoolKind::kColumnar, jit_reserve,
            MemoryReservePriority::kHigh);
  EXPECT_EQ(b.ColumnarHighPriorityUsed(), 0U);

  constexpr size_t kSmallStorage = size_t{2} << 30;
  ASSERT_EQ(platform::SetEnv("TINYLAMB_BUFFER_POOL_BYTES",
                             std::to_string(kSmallStorage).c_str(), 1),
            0);
  const auto clamped_cfg = ProcessMemoryBudget::ComputeConfigFromEnv();
  EXPECT_EQ(clamped_cfg.storage_limit, kSmallStorage);
  EXPECT_LE(clamped_cfg.storage_floor, kSmallStorage);

  b.ApplyConfigForTest(clamped_cfg, /*check_rss_pressure=*/false);
  EXPECT_LE(b.PoolFloorBytes(MemoryPoolKind::kStorage), kSmallStorage);
  const size_t query_max = b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  EXPECT_EQ(query_max, soft - clamped_cfg.storage_floor - clamped_cfg.tx_floor -
                           clamped_cfg.columnar_high_prio_reserve);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, kSmallStorage));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery,
                           soft - kSmallStorage - clamped_cfg.tx_floor -
                               clamped_cfg.columnar_high_prio_reserve));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kTx, clamped_cfg.tx_floor));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar,
                           clamped_cfg.columnar_high_prio_reserve, true,
                           MemoryReservePriority::kHigh));
  EXPECT_EQ(b.TotalUsed(), soft);

  b.SetStoragePoolLimitForTest(0);
  b.SetColumnarPoolLimitForTest(0);
  EXPECT_EQ(b.StoragePoolLimit(), kLimit64GiB / 4);
  EXPECT_EQ(b.ColumnarPoolLimit(), kLimit64GiB / 2);
}

TEST(MemoryBudgetTest, WaiterGatedReleaseListenerSkipsWhenNoWaitersActive) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(0);
  std::atomic<uint64_t> gated_hits{0};
  std::atomic<uint64_t> always_hits{0};
  const uint64_t gated_id = b.RegisterReleaseListener(
      [&] { gated_hits.fetch_add(1, std::memory_order_relaxed); },
      /*only_when_waiters_active=*/true);
  const ScopedReleaseListener gated_guard(b, gated_id);

  EXPECT_EQ(b.ActiveReleaseWaiters(), 0U);
  for (int i = 0; i < 64; ++i) {
    b.Release(MemoryPoolKind::kQuery, 1);
  }
  EXPECT_EQ(gated_hits.load(), 0U);

  const uint64_t always_id = b.RegisterReleaseListener(
      [&] { always_hits.fetch_add(1, std::memory_order_relaxed); },
      /*only_when_waiters_active=*/false);
  const ScopedReleaseListener always_guard(b, always_id);
  b.Release(MemoryPoolKind::kQuery, 1);
  EXPECT_EQ(always_hits.load(), 1U);
  EXPECT_EQ(gated_hits.load(), 0U);

  {
    ProcessMemoryBudget::ScopedReleaseWait wait_guard(&b);
    EXPECT_EQ(b.ActiveReleaseWaiters(), 1U);
    b.Release(MemoryPoolKind::kQuery, 1);
  }

  EXPECT_EQ(b.ActiveReleaseWaiters(), 0U);
  EXPECT_EQ(always_hits.load(), 2U);
  EXPECT_EQ(gated_hits.load(), 1U);
}

TEST(MemoryBudgetTest, DefaultAndAutoLimitsRespectPhysicalMemoryBounds) {
  const auto saved = platform::GetEnvString("TINYLAMB_MEMORY_LIMIT_BYTES");
  struct RestoreEnv {  // NOLINT(cppcoreguidelines-special-member-functions)
    std::optional<std::string> limit;
    ~RestoreEnv() {
      if (limit.has_value()) {
        (void)platform::SetEnv("TINYLAMB_MEMORY_LIMIT_BYTES", limit->c_str(),
                               1);
      } else {
        (void)platform::UnsetEnv("TINYLAMB_MEMORY_LIMIT_BYTES");
      }
    }
  } restore{.limit = saved};

  const uint64_t phys = platform::PhysicalMemoryBytes();
  ASSERT_EQ(platform::UnsetEnv("TINYLAMB_MEMORY_LIMIT_BYTES"), 0);
  const auto def_cfg = ProcessMemoryBudget::ComputeConfigFromEnv();
  if (phys > 0) {
    const size_t half =
        std::max<size_t>(size_t{1} << 30, static_cast<size_t>(phys / 2));
    EXPECT_EQ(def_cfg.limit,
              std::min<size_t>(ProcessMemoryBudget::kDefaultLimitBytes, half));
  } else {
    EXPECT_EQ(def_cfg.limit, ProcessMemoryBudget::kDefaultLimitBytes);
  }

  ASSERT_EQ(platform::SetEnv("TINYLAMB_MEMORY_LIMIT_BYTES", "auto", 1), 0);
  const auto auto_cfg = ProcessMemoryBudget::ComputeConfigFromEnv();
  if (phys > 0) {
    EXPECT_EQ(auto_cfg.limit,
              std::max<size_t>(size_t{1} << 30, static_cast<size_t>(phys / 2)));
  } else {
    EXPECT_EQ(auto_cfg.limit, ProcessMemoryBudget::kDefaultLimitBytes);
  }
}

TEST(MemoryBudgetTest, ReclaimHookSnapshotDoesNotSkipUnderChurn) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{1} << 20);
  std::atomic<uint64_t> persistent_hits{0};
  const ScopedReclaimHook persistent(
      ReclaimStage::kColumnar, [&](size_t) -> size_t {
        persistent_hits.fetch_add(1, std::memory_order_relaxed);
        return 0;
      });
  std::atomic<bool> stop{false};
  std::thread churn([&] {
    while (!stop.load(std::memory_order_acquire)) {
      const uint64_t id = b.RegisterReclaimHook(
          ReclaimStage::kColumnar, [](size_t) { return size_t{0}; });
      b.UnregisterReclaimHook(id);
    }
  });

  constexpr uint64_t kIters = 128;
  for (uint64_t i = 0; i < kIters; ++i) {
    Status st;
    EXPECT_FALSE(
        b.TryReserveWithReclaim(MemoryPoolKind::kQuery, size_t{2} << 20, &st));
  }
  stop.store(true, std::memory_order_release);
  churn.join();

  EXPECT_EQ(persistent_hits.load(std::memory_order_relaxed), kIters);
}

namespace {

constexpr MemoryReservePriority kHigh = MemoryReservePriority::kHigh;
constexpr MemoryReservePriority kNormal = MemoryReservePriority::kNormal;

using Stages = std::vector<ReclaimStage>;

// One hook per ReclaimStage recording the order TryReserveWithReclaim visits
// them (the two kSpillableQuery phases count once). The reclaimer decides
// what each hook frees and reports.
class StageRecorder {
 public:
  using Reclaimer = std::function<size_t(ReclaimStage, size_t)>;

  StageRecorder() {
    for (ReclaimStage stage :
         {ReclaimStage::kColumnar, ReclaimStage::kQueryMetadataCache,
          ReclaimStage::kCleanStorage, ReclaimStage::kCodegen,
          ReclaimStage::kSpillableQuery}) {
      hooks_.emplace_back(stage, [this, stage](size_t target) -> size_t {
        if (order.empty() || order.back() != stage) {
          order.push_back(stage);
        }
        return reclaimer ? reclaimer(stage, target) : 0;
      });
    }
  }
  StageRecorder(const StageRecorder&) = delete;
  StageRecorder& operator=(const StageRecorder&) = delete;
  StageRecorder(StageRecorder&&) = delete;
  StageRecorder& operator=(StageRecorder&&) = delete;
  ~StageRecorder() = default;

  Stages order;
  Reclaimer reclaimer;

 private:
  std::vector<ScopedReclaimHook> hooks_;
};

const Stages kTableCacheStages = {ReclaimStage::kColumnar,
                                  ReclaimStage::kQueryMetadataCache,
                                  ReclaimStage::kCleanStorage};
const Stages kAllReclaimStages = {
    ReclaimStage::kColumnar, ReclaimStage::kQueryMetadataCache,
    ReclaimStage::kCleanStorage, ReclaimStage::kCodegen,
    ReclaimStage::kSpillableQuery};

}  // namespace

TEST(MemoryBudgetTest, HighPriorityReserveHoldsBackColumnarCapFromNormal) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{1} << 20, 0,
                 /*columnar_limit_bytes=*/1000, false);
  b.SetColumnarHighPriorityReserveForTest(5000);
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), 1000U);
  b.SetColumnarHighPriorityReserveForTest(200);

  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 800));

  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1));
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1, false));
  EXPECT_FALSE(b.CanReserve(MemoryPoolKind::kColumnar, 1));
  EXPECT_TRUE(b.CanReserve(MemoryPoolKind::kColumnar, 200, kHigh));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 200, true, kHigh));
  EXPECT_EQ(b.ColumnarHighPriorityUsed(), 200U);
  EXPECT_EQ(b.ColumnarUsed(), 1000U);
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1, true, kHigh));
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1, false, kHigh));
  b.Release(MemoryPoolKind::kColumnar, 200, kHigh);
  EXPECT_EQ(b.ColumnarHighPriorityUsed(), 0U);
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1));
  // kHigh may grow past its reserve up to the pool cap.
  b.Release(MemoryPoolKind::kColumnar, 800);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 1000, true, kHigh));
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1));
  b.Release(MemoryPoolKind::kColumnar, 1000, kHigh);
  // kHigh on another pool is plain kNormal accounting.
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 10, true, kHigh));
  EXPECT_EQ(b.ColumnarHighPriorityUsed(), 0U);
  b.Release(MemoryPoolKind::kQuery, 10, kHigh);
  // A reserve covering the whole pool leaves nothing to kNormal.
  b.SetColumnarHighPriorityReserveForTest(1000);
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1));
  EXPECT_FALSE(b.CanReserve(MemoryPoolKind::kColumnar, 1));

  EXPECT_EQ(b.ColumnarUsed(), 0U);
  EXPECT_EQ(b.ColumnarHighPriorityUsed(), 0U);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, OtherPoolsCannotConsumeUnusedHighPriorityReserve) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/1000, 0, 0, false);  // soft limit 800
  b.SetColumnarHighPriorityReserveForTest(100);

  EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery), 700U);
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kQuery, 701));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 700));

  for (MemoryPoolKind pool : {MemoryPoolKind::kStorage, MemoryPoolKind::kQuery,
                              MemoryPoolKind::kTx, MemoryPoolKind::kColumnar}) {
    EXPECT_FALSE(b.TryReserve(pool, 1)) << MemoryPoolName(pool);
    EXPECT_FALSE(b.CanReserve(pool, 1)) << MemoryPoolName(pool);
  }
  EXPECT_TRUE(b.IsQueryRequestTight(1));
  ASSERT_TRUE(
      b.TryReserve(MemoryPoolKind::kTx, 1, /*respect_soft_limit=*/false));
  b.Release(MemoryPoolKind::kTx, 1);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 100, true, kHigh));
  EXPECT_EQ(b.TotalUsed(), 800U);
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1, true, kHigh));
  // A consumed reserve no longer holds back the other pools.
  b.Release(MemoryPoolKind::kQuery, 700);
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 700));
  b.Release(MemoryPoolKind::kQuery, 700);
  b.Release(MemoryPoolKind::kColumnar, 100, kHigh);
  // The columnar floor and the reserve overlap: the larger one protects.
  b.SetPoolFloorsForTest(0, 50, 0, 0);
  EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery), 700U);
  b.SetPoolFloorsForTest(0, 150, 0, 0);
  EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery), 650U);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 650));
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kQuery, 1));
  // kNormal columnar fills its floor only up to the unused reserve.
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 51));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 50));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 100, true, kHigh));

  EXPECT_EQ(b.TotalUsed(), 800U);
  b.Release(MemoryPoolKind::kColumnar, 100, kHigh);
  b.Release(MemoryPoolKind::kColumnar, 50);
  b.Release(MemoryPoolKind::kQuery, 650);
  EXPECT_EQ(b.ColumnarHighPriorityUsed(), 0U);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, HighPriorityChargeTracksReserveThroughMoves) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{1} << 20, 0,
                 /*columnar_limit_bytes=*/4096, false);
  b.SetColumnarHighPriorityReserveForTest(1024);
  {
    ProcessMemoryCharge jit(MemoryPoolKind::kColumnar, 512, false, kHigh);

    EXPECT_TRUE(jit.Ok());
    EXPECT_EQ(jit.Priority(), kHigh);
    EXPECT_EQ(b.ColumnarHighPriorityUsed(), 512U);
    EXPECT_TRUE(jit.TryAdd(256));
    EXPECT_EQ(b.ColumnarHighPriorityUsed(), 768U);
    EXPECT_TRUE(jit.TryAddWithReclaim(256));
    EXPECT_EQ(b.ColumnarHighPriorityUsed(), 1024U);
    jit.AddForced(16);
    EXPECT_EQ(b.ColumnarHighPriorityUsed(), 1040U);

    ProcessMemoryCharge moved(std::move(jit));
    EXPECT_EQ(jit.Bytes(), 0U);  // NOLINT(bugprone-use-after-move)
    EXPECT_EQ(moved.Bytes(), 1040U);
    EXPECT_EQ(moved.Priority(), kHigh);
    moved.Release(40);
    EXPECT_EQ(b.ColumnarHighPriorityUsed(), 1000U);
    EXPECT_EQ(b.ColumnarUsed(), 1000U);

    ProcessMemoryCharge table(MemoryPoolKind::kColumnar, 100);
    ASSERT_TRUE(table.Ok());
    EXPECT_EQ(b.ColumnarUsed(), 1100U);
    EXPECT_EQ(b.ColumnarHighPriorityUsed(), 1000U);
    ProcessMemoryCharge normal_dst(MemoryPoolKind::kColumnar);
    EXPECT_EQ(moved.TransferTo(normal_dst, 10), 0U);

    table = std::move(moved);
    EXPECT_EQ(table.Priority(), kHigh);
    EXPECT_EQ(b.ColumnarUsed(), 1000U);
    EXPECT_EQ(b.ColumnarHighPriorityUsed(), 1000U);
    table.ReleaseAll();
    EXPECT_EQ(b.ColumnarHighPriorityUsed(), 0U);
    EXPECT_EQ(b.ColumnarUsed(), 0U);
  }

  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, NormalColumnarReclaimNeverEvictsCodegenOrSpills) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  StageRecorder rec;
  b.ResetForTest(/*limit_bytes=*/0, 0, /*columnar_limit_bytes=*/1000, false);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 1000));

  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, 1));

  EXPECT_EQ(rec.order, (Stages{ReclaimStage::kColumnar,
                               ReclaimStage::kQueryMetadataCache}));
  b.Release(MemoryPoolKind::kColumnar, 1000);
  // Soft-limit deficit: clean storage too, but still no code or spills.
  b.ResetForTest(/*limit_bytes=*/1000, 0, 0, false);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 800));
  rec.order.clear();
  Status st;
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, 1, &st));
  EXPECT_EQ(st.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(rec.order, kTableCacheStages);
  b.Release(MemoryPoolKind::kQuery, 800);
  // Blocked only by the unused kHigh reserve: evicting a table cache helps.
  b.ResetForTest(/*limit_bytes=*/0, 0, /*columnar_limit_bytes=*/1000, false);
  b.SetColumnarHighPriorityReserveForTest(200);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 800));
  rec.order.clear();
  rec.reclaimer = [&](ReclaimStage stage, size_t need) -> size_t {
    if (stage != ReclaimStage::kColumnar) {
      return 0;
    }
    b.Release(MemoryPoolKind::kColumnar, need);
    return need;
  };
  EXPECT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, 1));
  EXPECT_EQ(rec.order, Stages{ReclaimStage::kColumnar});
  EXPECT_EQ(b.ColumnarUsed(), 800U);
  b.Release(MemoryPoolKind::kColumnar, 800);
}

TEST(MemoryBudgetTest, HighColumnarReclaimTouchesCodegenOnlyAfterCaches) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  StageRecorder rec;
  b.ResetForTest(/*limit_bytes=*/0, 0, /*columnar_limit_bytes=*/1000, false);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 1000));

  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, 1, kHigh));

  EXPECT_EQ(rec.order,
            (Stages{ReclaimStage::kColumnar, ReclaimStage::kQueryMetadataCache,
                    ReclaimStage::kCodegen}));
  // A metadata cache that frees enough spares the compiled code.
  for (ReclaimStage freeing :
       {ReclaimStage::kQueryMetadataCache, ReclaimStage::kCodegen}) {
    rec.order.clear();
    rec.reclaimer = [&](ReclaimStage stage, size_t need) -> size_t {
      if (stage != freeing) {
        return 0;
      }
      b.Release(MemoryPoolKind::kColumnar, need);
      return need;
    };
    ASSERT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, 1, kHigh));
    EXPECT_EQ(rec.order.back(), freeing);
    EXPECT_EQ(rec.order.size(),
              freeing == ReclaimStage::kCodegen ? size_t{3} : size_t{2});
    b.Release(MemoryPoolKind::kColumnar, 1, kHigh);
    ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 1));
  }
  rec.reclaimer = nullptr;
  b.Release(MemoryPoolKind::kColumnar, 1000);
  // Soft-limit deficit: every stage, spilling queries last.
  b.ResetForTest(/*limit_bytes=*/1000, 0, 0, false);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 800));
  rec.order.clear();
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, 1, kHigh));
  EXPECT_EQ(rec.order, kAllReclaimStages);
  EXPECT_EQ(b.ColumnarHighPriorityUsed(), 0U);
  b.Release(MemoryPoolKind::kQuery, 800);
}

TEST(MemoryBudgetTest, OtherPoolReclaimDrainsCachesBeforeCodegenAndSpill) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  StageRecorder rec;
  b.ResetForTest(/*limit_bytes=*/1000, 0, 0, false);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 400));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 400));

  for (MemoryPoolKind pool : {MemoryPoolKind::kQuery, MemoryPoolKind::kStorage,
                              MemoryPoolKind::kTx}) {
    rec.order.clear();
    EXPECT_FALSE(b.TryReserveWithReclaim(pool, 100));
    EXPECT_EQ(rec.order, kAllReclaimStages) << MemoryPoolName(pool);
  }
  // Compiled code that frees enough spares the running queries.
  rec.order.clear();
  rec.reclaimer = [&](ReclaimStage stage, size_t need) -> size_t {
    if (stage != ReclaimStage::kCodegen) {
      return 0;
    }
    b.Release(MemoryPoolKind::kColumnar, need);
    return need;
  };
  ASSERT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, 100));
  EXPECT_EQ(rec.order,
            (Stages{ReclaimStage::kColumnar, ReclaimStage::kQueryMetadataCache,
                    ReclaimStage::kCleanStorage, ReclaimStage::kCodegen}));
  rec.reclaimer = nullptr;
  // A storage pool-cap deficit reclaims clean pages only.
  b.ResetForTest(/*limit_bytes=*/0, /*storage_limit_bytes=*/1000, 0, false);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, 1000));
  rec.order.clear();
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kStorage, 1));
  EXPECT_EQ(rec.order, Stages{ReclaimStage::kCleanStorage});
  b.Release(MemoryPoolKind::kStorage, 1000);
}

TEST(MemoryBudgetTest, PureRssOvershootTargetsOvershootAndResamplesRss) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  (void)platform::ReleaseFreeHeapToOs();
  const uint64_t rss0 = platform::CurrentProcessRssBytes();
  if (rss0 < (size_t{16} << 20)) {
    GTEST_SKIP() << "RSS reporting unavailable: " << rss0;
  }
  // RssWarnLimit() (7/8 of the limit) sits far below live RSS while tracked
  // usage stays 0, so only the RSS gate refuses.
  b.ResetForTest(static_cast<size_t>(rss0 / 2), 0, 0,
                 /*check_rss_pressure=*/true);
  constexpr size_t kBytes = 4096;
  constexpr size_t kBallast = size_t{64} << 20;
  StageRecorder rec;
  std::vector<char> ballast;
  bool saw_rss_pressure = false;
  bool record_ballast = true;
  size_t columnar_target = 0;
  uint64_t rss_at_columnar = 0;
  uint64_t rss_at_metadata = 0;
  std::vector<ProcessMemoryBudget::ReclaimPhase> spill_phases;
  rec.reclaimer = [&](ReclaimStage stage, size_t target) -> size_t {
    if (stage == ReclaimStage::kColumnar && record_ballast) {
      saw_rss_pressure =
          ProcessMemoryBudget::CurrentReclaimContext().from_rss_pressure;
      columnar_target = target;
      rss_at_columnar = b.CachedRssBytes();
      // Resident pages appear while the hook reports 0 tracked bytes.
      ballast.assign(kBallast, 1);
    } else if (stage == ReclaimStage::kQueryMetadataCache && record_ballast) {
      rss_at_metadata = b.CachedRssBytes();
    } else if (stage == ReclaimStage::kSpillableQuery) {
      spill_phases.push_back(
          ProcessMemoryBudget::CurrentReclaimContext().phase);
    }
    return 0;
  };
  const uint64_t epoch = b.ColumnarReleaseEpoch();

  Status st;
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, kBytes, &st));

  EXPECT_TRUE(saw_rss_pressure);
  ASSERT_GT(rss_at_columnar, b.RssWarnLimit());
  EXPECT_GE(columnar_target, rss_at_columnar - b.RssWarnLimit() + kBytes);
  EXPECT_GE(rss_at_metadata, rss_at_columnar + kBallast / 2)
      << "RSS was not re-sampled after the kColumnar stage";
  EXPECT_EQ(b.ColumnarReleaseEpoch(), epoch);
  // Pure RSS pressure skips Phase 0 (kTrimUnused) and runs Phase 1
  // (kRequestSpill) only, for both kQuery and kHigh kColumnar requests.
  const std::vector<ProcessMemoryBudget::ReclaimPhase> kSpillOnly = {
      ProcessMemoryBudget::ReclaimPhase::kRequestSpill};
  EXPECT_EQ(rec.order, kAllReclaimStages);
  EXPECT_EQ(spill_phases, kSpillOnly);
  EXPECT_FALSE(ProcessMemoryBudget::CurrentReclaimContext().from_rss_pressure);
  record_ballast = false;
  ballast.clear();
  ballast.shrink_to_fit();
  rec.order.clear();
  spill_phases.clear();
  EXPECT_FALSE(
      b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, kBytes, kHigh));
  EXPECT_EQ(rec.order, kAllReclaimStages);
  EXPECT_EQ(spill_phases, kSpillOnly);
  rec.reclaimer = nullptr;
  rec.order.clear();
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, kBytes));
  EXPECT_EQ(rec.order, kTableCacheStages);
  // Soft-limit overshoot still spills for kHigh kColumnar requests even when
  // RSS pressure checking is enabled.
  b.ResetForTest(static_cast<size_t>(rss0 * 4), 0, 0,
                 /*check_rss_pressure=*/true);
  ASSERT_LT(rss0 + kBytes, b.RssWarnLimit());
  b.ReserveForced(MemoryPoolKind::kQuery, b.SoftLimit());
  rec.order.clear();
  EXPECT_FALSE(
      b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, kBytes, kHigh));
  EXPECT_EQ(rec.order, kAllReclaimStages);
  b.Release(MemoryPoolKind::kQuery, b.SoftLimit());
}

TEST(MemoryBudgetTest, RssDeficitSeparatesTrackedTargetAndClearsPressure) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  (void)platform::ReleaseFreeHeapToOs();
  const uint64_t rss0 = platform::CurrentProcessRssBytes();
  if (rss0 < (size_t{16} << 20)) {
    GTEST_SKIP() << "RSS reporting unavailable: " << rss0;
  }

  // Exact rss_deficit when r < rss_warn < r + bytes is bytes - (rss_warn - r),
  // strictly smaller than bytes.
  constexpr size_t kGap = size_t{16} << 20;
  constexpr size_t kRequest = size_t{32} << 20;
  const size_t limit_above_rss =
      ((static_cast<size_t>(rss0) + kGap) / 7U + 1U) * 8U;
  b.ResetForTest(limit_above_rss, 0, 0, /*check_rss_pressure=*/true);
  ASSERT_GT(b.RssWarnLimit(), rss0);
  ASSERT_LT(b.RssWarnLimit(), rss0 + kRequest);
  ASSERT_LT(kRequest, b.SoftLimit());
  {
    size_t col_target = 0;
    uint64_t rss_at_col = 0;
    const ScopedReclaimHook hook(ReclaimStage::kColumnar, [&](size_t target) {
      col_target = target;
      rss_at_col = b.CachedRssBytes();
      return size_t{0};
    });
    EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, kRequest));
    ASSERT_LT(rss_at_col, b.RssWarnLimit());
    ASSERT_GT(rss_at_col + kRequest, b.RssWarnLimit());
    EXPECT_LT(col_target, kRequest - (kGap / 2));
    EXPECT_GT(col_target, kGap / 2);
  }

  // Compound soft_exceeded && from_rss: when kColumnar clears untracked RSS
  // (returning 0 tracked bytes), downstream stages see only the remaining
  // tracked deficit and from_rss_pressure == false.
  constexpr size_t kDropBytes = size_t{128} << 20;
  std::vector<char> drop_buf(kDropBytes, 1);
  const uint64_t rss_high = platform::CurrentProcessRssBytes();
  if (rss_high < rss0 + (kDropBytes / 2)) {
    GTEST_SKIP() << "RSS did not rise enough: base=" << rss0
                 << " high=" << rss_high;
  }
  const size_t tight_limit = static_cast<size_t>(rss_high);
  b.ResetForTest(tight_limit, 0, 0, /*check_rss_pressure=*/true);
  ASSERT_GT(rss_high, b.RssWarnLimit());
  constexpr size_t kSmallReq = 4096;
  const size_t soft = b.SoftLimit();
  ASSERT_GT(soft, kSmallReq);
  b.ReserveForced(MemoryPoolKind::kQuery, soft - 1024);
  {
    StageRecorder rec;
    bool col_from_rss = false;
    bool meta_from_rss = true;
    size_t col_target = 0;
    size_t meta_target = 0;
    uint64_t rss_at_col = 0;
    uint64_t rss_at_meta = 0;
    rec.reclaimer = [&](ReclaimStage stage, size_t target) -> size_t {
      const auto ctx = ProcessMemoryBudget::CurrentReclaimContext();
      if (stage == ReclaimStage::kColumnar) {
        col_from_rss = ctx.from_rss_pressure;
        col_target = target;
        rss_at_col = b.CachedRssBytes();
        drop_buf.clear();
        drop_buf.shrink_to_fit();
      } else if (stage == ReclaimStage::kQueryMetadataCache) {
        meta_from_rss = ctx.from_rss_pressure;
        meta_target = target;
        rss_at_meta = b.CachedRssBytes();
      }
      return 0;
    };
    EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, kSmallReq));
    b.Release(MemoryPoolKind::kQuery, soft - 1024);
    EXPECT_TRUE(col_from_rss);
    EXPECT_GE(col_target, rss_at_col - b.RssWarnLimit() + kSmallReq);
    if (rss_at_meta >= b.RssWarnLimit() - kSmallReq) {
      GTEST_SKIP() << "Allocator kept freed buffer resident: at_col="
                   << rss_at_col << " at_meta=" << rss_at_meta
                   << " warn=" << b.RssWarnLimit();
    }
    EXPECT_FALSE(meta_from_rss);
    EXPECT_EQ(meta_target, kSmallReq);
  }

  // Partial RSS drop: when kColumnar drops part of the untracked RSS
  // (returning 0 tracked bytes), downstream stages receive only the live
  // remaining RSS deficit instead of the stale initial overshoot.
  constexpr size_t kHalfBytes = size_t{64} << 20;
  std::vector<char> half_a(kHalfBytes, 1);
  std::vector<char> half_b(kHalfBytes, 1);
  volatile char keep_a = half_a[kHalfBytes / 2];
  volatile char keep_b = half_b[kHalfBytes / 2];
  EXPECT_EQ(keep_a, 1);
  EXPECT_EQ(keep_b, 1);
  const uint64_t rss_two = platform::CurrentProcessRssBytes();
  if (rss_two < rss0 + kHalfBytes + (kHalfBytes / 2)) {
    GTEST_SKIP() << "RSS did not rise enough for partial drop: base=" << rss0
                 << " two=" << rss_two;
  }
  const size_t partial_warn = static_cast<size_t>(rss_two - (size_t{96} << 20));
  const size_t partial_limit = (partial_warn / 7U) * 8U;
  b.ResetForTest(partial_limit, 0, 0, /*check_rss_pressure=*/true);
  ASSERT_GT(rss_two, b.RssWarnLimit());
  {
    StageRecorder rec;
    bool col_from_rss = false;
    bool meta_from_rss = false;
    size_t col_target = 0;
    size_t meta_target = 0;
    uint64_t rss_at_col = 0;
    uint64_t rss_at_meta = 0;
    rec.reclaimer = [&](ReclaimStage stage, size_t target) -> size_t {
      const auto ctx = ProcessMemoryBudget::CurrentReclaimContext();
      if (stage == ReclaimStage::kColumnar) {
        col_from_rss = ctx.from_rss_pressure;
        col_target = target;
        rss_at_col = b.CachedRssBytes();
        half_a.clear();
        half_a.shrink_to_fit();
      } else if (stage == ReclaimStage::kQueryMetadataCache) {
        meta_from_rss = ctx.from_rss_pressure;
        meta_target = target;
        rss_at_meta = b.CachedRssBytes();
      }
      return 0;
    };
    EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, kSmallReq));
    volatile char still_live = half_b[kHalfBytes / 2];
    EXPECT_EQ(still_live, 1);
    EXPECT_TRUE(col_from_rss);
    if (rss_at_meta >= rss_at_col || rss_at_meta <= b.RssWarnLimit()) {
      GTEST_SKIP() << "Partial RSS drop did not land inside overshoot band: "
                   << "at_col=" << rss_at_col << " at_meta=" << rss_at_meta
                   << " warn=" << b.RssWarnLimit();
    }
    EXPECT_TRUE(meta_from_rss);
    EXPECT_LT(meta_target, col_target);
    EXPECT_EQ(meta_target,
              static_cast<size_t>(rss_at_meta) - b.RssWarnLimit() + kSmallReq);
  }
}

TEST(MemoryBudgetTest, ColumnarRssPressureEpochBumpsOnlyWhenRssDrops) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  (void)platform::ReleaseFreeHeapToOs();
  const uint64_t rss_base = platform::CurrentProcessRssBytes();
  if (rss_base < (size_t{16} << 20)) {
    GTEST_SKIP() << "RSS reporting unavailable: " << rss_base;
  }

  // Un-reclaimable RSS pressure: a no-op kColumnar hook returning 0 must not
  // advance ColumnarReleaseEpoch().
  b.ResetForTest(static_cast<size_t>(rss_base / 2), 0, 0,
                 /*check_rss_pressure=*/true);
  bool saw_noop_rss_pressure = false;
  const uint64_t noop_epoch = b.ColumnarReleaseEpoch();
  {
    const ScopedReclaimHook noop_hook(ReclaimStage::kColumnar, [&](size_t) {
      saw_noop_rss_pressure =
          ProcessMemoryBudget::CurrentReclaimContext().from_rss_pressure;
      return size_t{0};
    });
    Status st;
    EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, 4096, &st));
  }
  EXPECT_TRUE(saw_noop_rss_pressure);
  EXPECT_EQ(b.ColumnarReleaseEpoch(), noop_epoch);

  // Reclaimable untracked RSS: a kColumnar hook returning 0 that drops RSS
  // must advance ColumnarReleaseEpoch().
  constexpr size_t kDropBytes = size_t{128} << 20;
  std::vector<char> drop_buf(kDropBytes, 1);
  const uint64_t rss_high = platform::CurrentProcessRssBytes();
  if (rss_high < rss_base + (kDropBytes / 2)) {
    GTEST_SKIP() << "RSS did not rise enough to verify drop: base=" << rss_base
                 << " high=" << rss_high;
  }
  b.ResetForTest(static_cast<size_t>(rss_base / 2), 0, 0,
                 /*check_rss_pressure=*/true);
  bool saw_drop_rss_pressure = false;
  uint64_t rss_before = 0;
  uint64_t rss_after = 0;
  const uint64_t drop_epoch = b.ColumnarReleaseEpoch();
  {
    StageRecorder rec;
    rec.reclaimer = [&](ReclaimStage stage, size_t) -> size_t {
      if (stage == ReclaimStage::kColumnar) {
        saw_drop_rss_pressure =
            ProcessMemoryBudget::CurrentReclaimContext().from_rss_pressure;
        rss_before = b.CachedRssBytes();
        drop_buf.clear();
        drop_buf.shrink_to_fit();
      } else if (stage == ReclaimStage::kQueryMetadataCache) {
        rss_after = b.CachedRssBytes();
      }
      return 0;
    };
    Status st;
    EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, 4096, &st));
  }

  EXPECT_TRUE(saw_drop_rss_pressure);
  if (rss_after >= rss_before) {
    GTEST_SKIP() << "Allocator kept freed buffer resident: before="
                 << rss_before << " after=" << rss_after;
  }
  EXPECT_GT(b.ColumnarReleaseEpoch(), drop_epoch);
}

TEST(MemoryBudgetTest, ColumnarReleaseEpochAdvancesOnColumnarReleaseOnly) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/1000, 0, 0, false);
  uint64_t epoch = b.ColumnarReleaseEpoch();
  EXPECT_GT(epoch, 0U);

  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 100));
  EXPECT_EQ(b.ColumnarReleaseEpoch(), epoch);
  b.Release(MemoryPoolKind::kColumnar, 40);
  EXPECT_GT(b.ColumnarReleaseEpoch(), epoch);
  epoch = b.ColumnarReleaseEpoch();
  b.Release(MemoryPoolKind::kColumnar, 60, kHigh);
  EXPECT_GT(b.ColumnarReleaseEpoch(), epoch);
  epoch = b.ColumnarReleaseEpoch();
  b.Release(MemoryPoolKind::kColumnar, 10);  // nothing left to release
  b.Release(MemoryPoolKind::kQuery, 10);
  EXPECT_EQ(b.ColumnarReleaseEpoch(), epoch);
  // Reclaim reports count for cache stages but not for clean storage.
  StageRecorder rec;
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 800));
  rec.reclaimer = [](ReclaimStage stage, size_t) -> size_t {
    return stage == ReclaimStage::kCleanStorage ? 8 : 0;
  };
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, 1));
  EXPECT_EQ(b.ColumnarReleaseEpoch(), epoch);
  rec.reclaimer = [](ReclaimStage stage, size_t) -> size_t {
    return stage == ReclaimStage::kCodegen ? 8 : 0;
  };
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, 1));
  EXPECT_GT(b.ColumnarReleaseEpoch(), epoch);
  epoch = b.ColumnarReleaseEpoch();
  b.ResetForTest(0);
  EXPECT_GE(b.ColumnarReleaseEpoch(), epoch);
}

TEST(MemoryBudgetTest, ConfigSizesHighPriorityReserveFromLimits) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  static constexpr std::array<const char*, 6> kEnvs = {
      "TINYLAMB_MEMORY_LIMIT_BYTES", "TINYLAMB_COLUMNAR_CACHE_BYTES",
      "TINYLAMB_STORAGE_FLOOR_PCT",  "TINYLAMB_COLUMNAR_FLOOR_PCT",
      "TINYLAMB_QUERY_FLOOR_PCT",    "TINYLAMB_TX_FLOOR_PCT"};
  struct RestoreEnv {  // NOLINT(cppcoreguidelines-special-member-functions)
    std::array<std::optional<std::string>, kEnvs.size()> saved;
    ~RestoreEnv() {
      for (size_t i = 0; i < kEnvs.size(); ++i) {
        if (saved[i].has_value()) {
          (void)platform::SetEnv(kEnvs[i], saved[i]->c_str(), 1);
        } else {
          (void)platform::UnsetEnv(kEnvs[i]);
        }
      }
    }
  } restore_env;
  for (size_t i = 0; i < kEnvs.size(); ++i) {
    restore_env.saved[i] = platform::GetEnvString(kEnvs[i]);
    if (i > 0) {
      ASSERT_EQ(platform::UnsetEnv(kEnvs[i]), 0);
    }
  }
  auto config_for = [](size_t limit, const char* columnar) {
    EXPECT_EQ(platform::SetEnv("TINYLAMB_MEMORY_LIMIT_BYTES",
                               std::to_string(limit).c_str(), 1),
              0);
    if (columnar == nullptr) {
      EXPECT_EQ(platform::UnsetEnv("TINYLAMB_COLUMNAR_CACHE_BYTES"), 0);
    } else {
      EXPECT_EQ(platform::SetEnv("TINYLAMB_COLUMNAR_CACHE_BYTES", columnar, 1),
                0);
    }
    return ProcessMemoryBudget::ComputeConfigFromEnv();
  };

  const auto cfg_1g = config_for(size_t{1} << 30, nullptr);
  const auto cfg_16g = config_for(size_t{16} << 30, nullptr);
  const auto cfg_small_cache = config_for(size_t{16} << 30, "8388608");
  const auto cfg_unlimited = config_for(0, nullptr);
  // Floors of the other pools covering 99% of the soft limit cap the reserve.
  ASSERT_EQ(platform::SetEnv("TINYLAMB_STORAGE_FLOOR_PCT", "25", 1), 0);
  ASSERT_EQ(platform::SetEnv("TINYLAMB_QUERY_FLOOR_PCT", "70", 1), 0);
  ASSERT_EQ(platform::SetEnv("TINYLAMB_TX_FLOOR_PCT", "4", 1), 0);
  const auto cfg_floors = config_for(size_t{1} << 30, nullptr);

  EXPECT_EQ(cfg_1g.columnar_high_prio_reserve,
            ((size_t{1} << 30) / 5 * 4) / 32);
  EXPECT_GT(cfg_1g.columnar_high_prio_reserve, size_t{25} << 20);
  EXPECT_LT(cfg_1g.columnar_high_prio_reserve, size_t{26} << 20);
  EXPECT_EQ(cfg_16g.columnar_high_prio_reserve, size_t{64} << 20);
  EXPECT_EQ(cfg_small_cache.columnar_high_prio_reserve, 0U);
  EXPECT_EQ(cfg_unlimited.columnar_high_prio_reserve, 0U);
  const size_t soft_1g = (size_t{1} << 30) / 5 * 4;
  EXPECT_EQ(cfg_floors.columnar_high_prio_reserve,
            soft_1g - cfg_floors.storage_floor - cfg_floors.query_floor -
                cfg_floors.tx_floor);
  EXPECT_GT(cfg_floors.columnar_high_prio_reserve, 0U);
  EXPECT_LT(cfg_floors.columnar_high_prio_reserve, size_t{9} << 20);
  b.ApplyConfigForTest(cfg_floors, /*check_rss_pressure=*/false);
  EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery),
            soft_1g - cfg_floors.storage_floor - cfg_floors.tx_floor -
                cfg_floors.columnar_high_prio_reserve);
  EXPECT_GE(b.EffectivePoolMaxBytes(MemoryPoolKind::kQuery),
            cfg_floors.query_floor);
}

// A derived reserve follows test pool caps like the startup budget: a small
// cap must not hand the whole pool to kHigh, and restoring the cap restores
// the reserve. Explicit and ResetForTest reserves stay put.
TEST(MemoryBudgetTest, DerivedHighPriorityReserveFollowsTestPoolCap) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  ProcessMemoryBudget::PoolBudgetConfig cfg{
      .limit = size_t{16} << 30,
      .storage_limit = size_t{4} << 30,
      .columnar_limit = size_t{8} << 30,
      .emergency_limit = size_t{64} << 20,
      .columnar_high_prio_reserve = size_t{64} << 20,
  };
  b.ApplyConfigForTest(cfg, /*check_rss_pressure=*/false);
  constexpr size_t kSmallCap = size_t{132} << 10;

  b.SetColumnarPoolLimitForTest(kSmallCap);

  EXPECT_EQ(b.ColumnarHighPriorityReserve(), 0U);
  ASSERT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, kSmallCap));
  b.Release(MemoryPoolKind::kColumnar, kSmallCap);
  b.SetColumnarPoolLimitForTest(size_t{32} << 20);
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), size_t{8} << 20);
  b.SetColumnarPoolLimitForTest(cfg.columnar_limit);
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), size_t{64} << 20);
  b.SetColumnarPoolLimitForTest(kSmallCap);
  b.SetColumnarPoolLimitForTest(0);  // default cap: M / 2
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), size_t{64} << 20);
  b.SetColumnarHighPriorityReserveForTest(size_t{1} << 20);
  b.SetColumnarPoolLimitForTest(size_t{32} << 20);
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), size_t{1} << 20);
  // A config whose reserve is not the derived one stays explicit.
  cfg.columnar_high_prio_reserve = size_t{2} << 20;
  b.ApplyConfigForTest(cfg, /*check_rss_pressure=*/false);
  b.SetColumnarPoolLimitForTest(size_t{4} << 30);
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), size_t{2} << 20);
  b.ResetForTest(size_t{16} << 30, 0, size_t{8} << 30, false);
  b.SetColumnarPoolLimitForTest(size_t{4} << 30);
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), 0U);
}

TEST(MemoryBudgetTest,
     ExplicitHighPriorityReserveClampsOnPoolShrinkAndResetsToAuto) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(size_t{16} << 30, size_t{4} << 30, size_t{8} << 30, false);
  EXPECT_TRUE(b.IsColumnarHighPriorityReserveExplicitForTest());

  b.SetColumnarHighPriorityReserveForTest(size_t{64} << 20);
  EXPECT_TRUE(b.IsColumnarHighPriorityReserveExplicitForTest());
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), size_t{64} << 20);

  b.SetColumnarPoolLimitForTest(size_t{32} << 20);
  EXPECT_TRUE(b.IsColumnarHighPriorityReserveExplicitForTest());
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), size_t{32} << 20);

  b.SetColumnarPoolLimitForTest(size_t{8} << 30);
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), size_t{32} << 20);

  b.ResetColumnarHighPriorityReserveToAutoForTest();
  EXPECT_FALSE(b.IsColumnarHighPriorityReserveExplicitForTest());
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), size_t{64} << 20);

  b.SetColumnarPoolLimitForTest(size_t{32} << 20);
  EXPECT_EQ(b.ColumnarHighPriorityReserve(), size_t{8} << 20);
}

TEST(MemoryBudgetTest, ConcurrentNormalAndHighColumnarReservationsBalance) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{1} << 20, 0,
                 /*columnar_limit_bytes=*/size_t{64} << 10, false);
  b.SetColumnarHighPriorityReserveForTest(size_t{16} << 10);
  constexpr int kThreads = 8;
  constexpr int kIters = 4000;
  std::atomic<size_t> normal_ok{0};
  std::atomic<size_t> high_ok{0};
  std::vector<std::thread> workers;
  workers.reserve(kThreads);

  for (int t = 0; t < kThreads; ++t) {
    workers.emplace_back([&, t] {
      const MemoryReservePriority prio = (t % 2) != 0 ? kHigh : kNormal;
      std::atomic<size_t>& ok = (t % 2) != 0 ? high_ok : normal_ok;
      for (int i = 0; i < kIters; ++i) {
        const size_t bytes = 512 + (static_cast<size_t>(i % 4) * 2048);
        if (i % 16 == 0) {
          ProcessMemoryCharge charge(MemoryPoolKind::kColumnar, 0, false, prio);
          if (charge.TryAddWithReclaim(bytes)) {
            ok.fetch_add(1, std::memory_order_relaxed);
          }
        } else if (b.TryReserve(MemoryPoolKind::kColumnar, bytes, true, prio)) {
          ok.fetch_add(1, std::memory_order_relaxed);
          b.Release(MemoryPoolKind::kColumnar, bytes, prio);
        }
      }
    });
  }
  for (std::thread& w : workers) {
    w.join();
  }

  EXPECT_GT(normal_ok.load(), 0U);
  EXPECT_GT(high_ok.load(), 0U);
  EXPECT_EQ(b.ColumnarHighPriorityUsed(), 0U);
  EXPECT_EQ(b.ColumnarUsed(), 0U);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, ColumnarOnlyReclaimFreesTableCachesForQueryAlone) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  StageRecorder rec;
  b.ResetForTest(/*limit_bytes=*/1000, 0, 0, false);  // soft limit 800
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 400));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 300));

  EXPECT_TRUE(b.TryReserveReclaimingColumnar(MemoryPoolKind::kQuery, 100));
  EXPECT_TRUE(rec.order.empty());
  EXPECT_FALSE(b.TryReserveReclaimingColumnar(MemoryPoolKind::kQuery, 100));
  EXPECT_EQ(rec.order, Stages{ReclaimStage::kColumnar});
  rec.order.clear();
  size_t columnar_target = 0;
  rec.reclaimer = [&](ReclaimStage stage, size_t need) -> size_t {
    if (stage != ReclaimStage::kColumnar) {
      return 0;
    }
    columnar_target = need;
    b.Release(MemoryPoolKind::kColumnar, need);
    return need;
  };
  const uint64_t epoch = b.ColumnarReleaseEpoch();
  EXPECT_TRUE(b.TryReserveReclaimingColumnar(MemoryPoolKind::kQuery, 250));

  EXPECT_EQ(rec.order, Stages{ReclaimStage::kColumnar});
  EXPECT_EQ(columnar_target, 250U);
  EXPECT_EQ(b.ColumnarUsed(), 150U);
  EXPECT_EQ(b.QueryUsed(), 650U);
  EXPECT_GT(b.ColumnarReleaseEpoch(), epoch);
  rec.reclaimer = nullptr;
  b.Release(MemoryPoolKind::kColumnar, 150);
  b.Release(MemoryPoolKind::kQuery, 650);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, ColumnarOnlyReclaimSkipsForeignCapsAndCachesBeyond) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  StageRecorder rec;
  b.ResetForTest(/*limit_bytes=*/0, /*storage_limit_bytes=*/1000,
                 /*columnar_limit_bytes=*/1000, false);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, 1000));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 1000));

  // Evicting table caches cannot raise the storage cap.
  EXPECT_FALSE(b.TryReserveReclaimingColumnar(MemoryPoolKind::kStorage, 1));
  EXPECT_TRUE(rec.order.empty());
  // A columnar cap deficit stops after kColumnar: no metadata cache, and
  // kHigh never reaches kCodegen.
  for (MemoryReservePriority prio : {kNormal, kHigh}) {
    rec.order.clear();
    EXPECT_FALSE(
        b.TryReserveReclaimingColumnar(MemoryPoolKind::kColumnar, 1, prio));
    EXPECT_EQ(rec.order, Stages{ReclaimStage::kColumnar});
  }
  // Soft-limit deficit of kTx: kColumnar only, never clean storage, code or
  // spills, even when nothing frees.
  b.Release(MemoryPoolKind::kStorage, 1000);
  b.Release(MemoryPoolKind::kColumnar, 1000);
  b.ResetForTest(/*limit_bytes=*/1000, 0, 0, false);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 800));
  rec.order.clear();
  EXPECT_FALSE(b.TryReserveReclaimingColumnar(MemoryPoolKind::kTx, 1));
  EXPECT_EQ(rec.order, Stages{ReclaimStage::kColumnar});
  b.Release(MemoryPoolKind::kQuery, 800);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, ColumnarOnlyReclaimKeepsHighReserveAndSkipsInHook) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/1000, 0, 0, false);  // soft limit 800
  b.SetColumnarHighPriorityReserveForTest(100);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 300));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 400));
  int hook_calls = 0;
  bool nested_ok = true;
  size_t columnar_target = 0;
  const ScopedReclaimHook hook(ReclaimStage::kColumnar, [&](size_t need) {
    ++hook_calls;
    columnar_target = need;
    nested_ok =
        b.TryReserveReclaimingColumnar(MemoryPoolKind::kQuery, size_t{1});
    const size_t freed = std::min<size_t>(need, b.ColumnarUsed());
    b.Release(MemoryPoolKind::kColumnar, freed);
    return freed;
  });

  // 300 more query bytes fit only after evicting all 300 cached bytes: the
  // unused 100-byte kHigh reserve stays protected.
  EXPECT_TRUE(b.TryReserveReclaimingColumnar(MemoryPoolKind::kQuery, 300));

  EXPECT_EQ(hook_calls, 1);
  EXPECT_FALSE(nested_ok);
  EXPECT_EQ(columnar_target, 300U);
  EXPECT_EQ(b.ColumnarUsed(), 0U);
  EXPECT_EQ(b.QueryUsed(), 700U);
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kQuery, 1));
  EXPECT_FALSE(b.TryReserveReclaimingColumnar(MemoryPoolKind::kQuery, 1));
  EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 100, true, kHigh));
  b.Release(MemoryPoolKind::kColumnar, 100, kHigh);
  b.Release(MemoryPoolKind::kQuery, 700);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, ColumnarOnlyReclaimTargetsLiveRssOvershoot) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  (void)platform::ReleaseFreeHeapToOs();
  const uint64_t rss0 = platform::CurrentProcessRssBytes();
  if (rss0 < (size_t{16} << 20)) {
    GTEST_SKIP() << "RSS reporting unavailable: " << rss0;
  }
  // Tracked usage stays 0; only the RSS warn line (7/8 of rss0 / 2) refuses.
  b.ResetForTest(static_cast<size_t>(rss0 / 2), 0, 0,
                 /*check_rss_pressure=*/true);
  constexpr size_t kBytes = 4096;
  StageRecorder rec;
  bool saw_rss_pressure = false;
  size_t columnar_target = 0;
  uint64_t rss_at_columnar = 0;
  rec.reclaimer = [&](ReclaimStage stage, size_t target) -> size_t {
    if (stage == ReclaimStage::kColumnar) {
      saw_rss_pressure =
          ProcessMemoryBudget::CurrentReclaimContext().from_rss_pressure;
      columnar_target = target;
      rss_at_columnar = b.CachedRssBytes();
    }
    return 0;
  };

  EXPECT_FALSE(b.TryReserveReclaimingColumnar(MemoryPoolKind::kQuery, kBytes));

  EXPECT_EQ(rec.order, Stages{ReclaimStage::kColumnar});
  EXPECT_TRUE(saw_rss_pressure);
  ASSERT_GT(rss_at_columnar, b.RssWarnLimit());
  EXPECT_GE(columnar_target, rss_at_columnar - b.RssWarnLimit() + kBytes);
  EXPECT_FALSE(ProcessMemoryBudget::CurrentReclaimContext().from_rss_pressure);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, ReclaimableColumnarEstimateSumsHookHintsOnly) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/0, 0, 0, false);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 500));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 100, true, kHigh));
  EXPECT_EQ(b.ReclaimableColumnarBytesEstimate(), 0U);
  const ScopedReclaimHook unhinted(ReclaimStage::kColumnar,
                                   [](size_t) { return size_t{0}; });
  EXPECT_EQ(b.ReclaimableColumnarBytesEstimate(), 0U);
  auto cache_hint = std::make_shared<std::atomic<size_t>>(300);
  auto storage_hint = std::make_shared<std::atomic<size_t>>(1000);

  const ScopedReclaimHook cache(
      ReclaimStage::kColumnar, [](size_t) { return size_t{0}; }, {},
      cache_hint);
  const ScopedReclaimHook storage(
      ReclaimStage::kCleanStorage, [](size_t) { return size_t{0}; }, {},
      storage_hint);

  // 200 pinned kNormal bytes outside the hooked cache and the 100 kHigh
  // bytes are not reclaimable by kColumnar hooks.
  EXPECT_EQ(b.ReclaimableColumnarBytesEstimate(), 300U);
  cache_hint->store(900);
  EXPECT_EQ(b.ReclaimableColumnarBytesEstimate(), 500U);
  b.Release(MemoryPoolKind::kColumnar, 500);
  EXPECT_EQ(b.ReclaimableColumnarBytesEstimate(), 0U);
  b.Release(MemoryPoolKind::kColumnar, 100, kHigh);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, ReserveHeadroomMatchesSoftLimitReservations) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/1000, 0, /*columnar_limit_bytes=*/400,
                 false);  // soft limit 800
  b.SetPoolFloorsForTest(200, 0, 0, 0);
  b.SetColumnarHighPriorityReserveForTest(50);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 100));

  const size_t query_room = b.ReserveHeadroom(MemoryPoolKind::kQuery);
  const size_t normal_room = b.ReserveHeadroom(MemoryPoolKind::kColumnar);
  const size_t high_room = b.ReserveHeadroom(MemoryPoolKind::kColumnar, kHigh);

  EXPECT_EQ(query_room, 450U);   // 800 - 100 used - 200 floor - 50 reserve
  EXPECT_EQ(normal_room, 350U);  // pool cap 400 less the kHigh reserve
  EXPECT_EQ(high_room, 400U);
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kQuery, query_room + 1));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, query_room));
  EXPECT_EQ(b.ReserveHeadroom(MemoryPoolKind::kQuery), 0U);
  b.Release(MemoryPoolKind::kQuery, query_room + 100);
  b.ResetForTest(0);
  EXPECT_EQ(b.ReserveHeadroom(MemoryPoolKind::kQuery),
            std::numeric_limits<size_t>::max());
}

TEST(MemoryBudgetTest, FloorReclaimTrimsUnusedQueryCreditBeforeAnyCache) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/1000, 0, 0, false);  // soft limit 800
  b.SetPoolFloorsForTest(200, 0, 0, 50);
  b.SetColumnarHighPriorityReserveForTest(64);
  b.ReserveForced(MemoryPoolKind::kQuery, 736);  // grant credit, 36 idle
  StageRecorder rec;
  size_t idle = 36;
  std::vector<ProcessMemoryBudget::ReclaimPhase> phases;
  bool revoking = false;
  rec.reclaimer = [&](ReclaimStage stage, size_t need) -> size_t {
    if (stage != ReclaimStage::kSpillableQuery) {
      return 0;
    }
    const auto ctx = ProcessMemoryBudget::CurrentReclaimContext();
    phases.push_back(ctx.phase);
    revoking = ctx.revoke_lent_floor;
    if (ctx.phase != ProcessMemoryBudget::ReclaimPhase::kTrimUnused) {
      return 0;
    }
    const size_t freed = std::min(need, idle);
    idle -= freed;
    b.Release(MemoryPoolKind::kQuery, freed);
    return freed;
  };

  // TryReserve never runs a reclaim hook, even within the floor.
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kStorage, 10));
  EXPECT_TRUE(rec.order.empty());
  EXPECT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kStorage, 10));

  // Only the trim phase ran, for exactly the 10-byte deficit: the unused tx
  // floor is not charged a second time against the storage floor.
  EXPECT_EQ(rec.order, Stages{ReclaimStage::kSpillableQuery});
  EXPECT_EQ(phases, std::vector<ProcessMemoryBudget::ReclaimPhase>{
                        ProcessMemoryBudget::ReclaimPhase::kTrimUnused});
  EXPECT_TRUE(revoking);
  EXPECT_EQ(b.QueryUsed(), 726U);
  EXPECT_FALSE(ProcessMemoryBudget::CurrentReclaimContext().revoke_lent_floor);
  // Past its floor the regular stages run, caches first.
  rec.order.clear();
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kStorage, 200));
  ASSERT_FALSE(rec.order.empty());
  EXPECT_EQ(rec.order.front(), ReclaimStage::kColumnar);
  rec.reclaimer = nullptr;
  b.Release(MemoryPoolKind::kStorage, 10);
  b.Release(MemoryPoolKind::kQuery, b.QueryUsed());
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, HighReserveClaimIgnoresLentFloorsButNotUnlentOnes) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/10000, 0, 0, false);  // soft limit 8000
  b.SetPoolFloorsForTest(2000, 0, 0, 500);
  b.SetColumnarHighPriorityReserveForTest(400);
  // Used credit covers the soft limit but the kHigh reserve: the OLTP floors
  // are lent and nothing is trimmable.
  b.ReserveForced(MemoryPoolKind::kQuery, 7600);
  StageRecorder rec;

  EXPECT_TRUE(b.TryReserveNoFault(MemoryPoolKind::kColumnar, 400, true, kHigh));
  EXPECT_FALSE(b.CanReserve(MemoryPoolKind::kColumnar, 1, kHigh));
  b.Release(MemoryPoolKind::kColumnar, 400, kHigh);
  EXPECT_TRUE(b.CanReserve(MemoryPoolKind::kColumnar, 400, kHigh));
  EXPECT_EQ(b.ReserveHeadroom(MemoryPoolKind::kColumnar, kHigh), 400U);
  EXPECT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, 400, kHigh));
  EXPECT_TRUE(rec.order.empty());
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1, true, kHigh));
  b.Release(MemoryPoolKind::kColumnar, 400, kHigh);
  b.Release(MemoryPoolKind::kQuery, 7600);
  // Unlent floors still bind kHigh past its reserve: of 2900 free bytes the
  // storage and tx floors keep 2500, so 400 + 1 must fail.
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 5100));
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 401, true, kHigh));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 300, true, kHigh));
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 300, true, kHigh));
  b.Release(MemoryPoolKind::kColumnar, 300, kHigh);
  b.Release(MemoryPoolKind::kQuery, 5100);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, ConcurrentHighReserveClaimsCannotTakeUnlentFloors) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/10000, 0, 0, false);  // soft limit 8000
  b.SetPoolFloorsForTest(2000, 0, 0, 0);
  b.SetColumnarHighPriorityReserveForTest(400);
  // 2400 free: the storage floor plus the kHigh reserve.
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 5600));
  constexpr int kIters = 500;
  int both = 0;

  for (int i = 0; i < kIters; ++i) {
    std::atomic<int> ready{0};
    std::atomic<int> ok{0};
    auto claim = [&] {
      ready.fetch_add(1, std::memory_order_acq_rel);
      while (ready.load(std::memory_order_acquire) < 2) {
      }
      if (b.TryReserve(MemoryPoolKind::kColumnar, 300, true, kHigh)) {
        ok.fetch_add(1, std::memory_order_relaxed);
      }
    };
    std::thread t1(claim);
    std::thread t2(claim);
    t1.join();
    t2.join();
    both += ok.load() == 2 ? 1 : 0;
    EXPECT_EQ(ok.load(), 1);
    EXPECT_GE(b.SoftLimit() - b.TotalUsed(), 2000U);
    b.Release(MemoryPoolKind::kColumnar, static_cast<size_t>(ok.load()) * 300,
              kHigh);
  }

  EXPECT_EQ(both, 0);
  b.Release(MemoryPoolKind::kQuery, 5600);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, ColumnarFloorShareExcludesUnusedHighReserve) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  for (const auto& [col_floor, query] : {std::pair<size_t, size_t>{350, 450},
                                         std::pair<size_t, size_t>{100, 700}}) {
    b.ResetForTest(/*limit_bytes=*/1250, 0, 0, false);  // soft limit 1000
    b.SetPoolFloorsForTest(200, col_floor, 0, 0);
    b.SetColumnarHighPriorityReserveForTest(100);
    ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, query));
    // kNormal owns only the columnar floor above the unused kHigh reserve,
    // whether or not kHigh bytes already use the reserve.
    const size_t normal_share = col_floor - 100;
    ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 100, true, kHigh));
    EXPECT_EQ(b.ReserveHeadroom(MemoryPoolKind::kColumnar), normal_share)
        << col_floor;
    b.Release(MemoryPoolKind::kColumnar, 100, kHigh);

    EXPECT_EQ(b.ReserveHeadroom(MemoryPoolKind::kColumnar), normal_share)
        << col_floor;
    EXPECT_FALSE(b.CanReserve(MemoryPoolKind::kColumnar, normal_share + 1));
    EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, normal_share + 1));
    if (normal_share > 0) {
      ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, normal_share));
    }
    // The storage floor and the kHigh reserve are both still whole.
    EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, 200)) << col_floor;
    EXPECT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, 100, true, kHigh))
        << col_floor;
    EXPECT_EQ(b.TotalUsed(), b.SoftLimit());
  }
}

TEST(MemoryBudgetTest, ConcurrentHighAndNormalColumnarShareTheColumnarFloor) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  struct Case {
    size_t high_reserve;
    size_t high_bytes;
    size_t normal_bytes;
    bool normal_fits;
  };
  // Either request alone fits (but for the oversized kNormal one); together
  // they would eat the storage floor. kHigh within its reserve must never
  // let kNormal past the floor above the reserve.
  for (const Case& c : {Case{100, 150, 250, true}, Case{0, 350, 200, true},
                        Case{100, 100, 300, false}}) {
    b.ResetForTest(/*limit_bytes=*/1250, 0, 0, false);  // soft limit 1000
    b.SetPoolFloorsForTest(200, 350, 0, 0);
    b.SetColumnarHighPriorityReserveForTest(c.high_reserve);
    ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, 450));
    int both = 0;
    int none = 0;
    int normal_wins = 0;

    for (int i = 0; i < 500; ++i) {
      std::atomic<int> ready{0};
      bool high_ok = false;
      bool normal_ok = false;
      auto run = [&](bool high) {
        ready.fetch_add(1, std::memory_order_acq_rel);
        while (ready.load(std::memory_order_acquire) < 2) {
        }
        if (high) {
          high_ok = b.TryReserve(MemoryPoolKind::kColumnar, c.high_bytes, true,
                                 kHigh);
        } else {
          normal_ok = b.TryReserve(MemoryPoolKind::kColumnar, c.normal_bytes);
        }
      };
      std::thread t1(run, true);
      std::thread t2(run, false);
      t1.join();
      t2.join();
      both += (high_ok && normal_ok) ? 1 : 0;
      none += (!high_ok && !normal_ok) ? 1 : 0;
      normal_wins += normal_ok ? 1 : 0;
      EXPECT_GE(b.SoftLimit() - b.TotalUsed(), 200U) << c.high_reserve;
      if (high_ok) {
        b.Release(MemoryPoolKind::kColumnar, c.high_bytes, kHigh);
      }
      if (normal_ok) {
        b.Release(MemoryPoolKind::kColumnar, c.normal_bytes);
      }
    }

    EXPECT_EQ(both, 0) << c.high_reserve;
    EXPECT_EQ(none, 0) << c.high_reserve;
    if (!c.normal_fits) {
      EXPECT_EQ(normal_wins, 0);
    }
    EXPECT_EQ(b.TotalUsed(), 450U);
  }
}

TEST(MemoryBudgetTest, ImpossibleRequestsNeverBlockOwnShareClaims) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/1250, 0, 0, false);  // soft limit 1000
  b.SetPoolFloorsForTest(200, 0, 0, 150);
  b.SetColumnarHighPriorityReserveForTest(100);
  // Lent credit: storage fits only as a claim within its own floor.
  b.ReserveForced(MemoryPoolKind::kQuery, 800);
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  for (size_t huge : {kMax, kMax - 299, b.SoftLimit() + 1}) {
    EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kStorage, huge));
    EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, huge, true, kHigh));
  }
  std::atomic<bool> stop{false};
  std::thread hammer([&] {
    while (!stop.load(std::memory_order_acquire)) {
      (void)b.TryReserve(MemoryPoolKind::kStorage, kMax - 299);
      (void)b.TryReserve(MemoryPoolKind::kStorage, b.SoftLimit() + 1);
      (void)b.TryReserve(MemoryPoolKind::kColumnar, kMax, true, kHigh);
    }
  });
  int failures = 0;

  for (int i = 0; i < 2000; ++i) {
    if (b.TryReserve(MemoryPoolKind::kStorage, 100)) {
      b.Release(MemoryPoolKind::kStorage, 100);
    } else {
      ++failures;
    }
    if (b.TryReserve(MemoryPoolKind::kColumnar, 100, true, kHigh)) {
      b.Release(MemoryPoolKind::kColumnar, 100, kHigh);
    } else {
      ++failures;
    }
  }
  stop.store(true, std::memory_order_release);
  hammer.join();

  EXPECT_EQ(failures, 0);
  EXPECT_EQ(b.TotalUsed(), 800U);
  b.Release(MemoryPoolKind::kQuery, 800);
}

TEST(MemoryBudgetTest, ColumnarBorrowsUnusedFloorsWhenReclaimHookRegistered) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  constexpr size_t kLimit = size_t{24} << 30;
  constexpr size_t kMiB = size_t{1} << 20;
  constexpr size_t kHighReserve = 64 * kMiB;
  b.ResetForTest(kLimit, kLimit / 4, kLimit, /*check_rss_pressure=*/false);
  const size_t soft = b.SoftLimit();
  const size_t storage_floor = soft / 4;
  const size_t query_floor = soft / 4;
  const size_t tx_floor = soft / 20;
  const size_t static_max = soft - storage_floor - query_floor - tx_floor;
  b.SetPoolFloorsForTest(storage_floor, 0, query_floor, tx_floor);
  b.SetColumnarHighPriorityReserveForTest(kHighReserve);

  // Without a kColumnar reclaim hook, other pools' floors stay unborrowed.
  EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar), static_max);
  EXPECT_FALSE(b.CanReserve(MemoryPoolKind::kColumnar, static_max + 1));
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, static_max + 1));

  {
    const ScopedReclaimHook hook(ReclaimStage::kColumnar,
                                 [](size_t) { return size_t{0}; });

    // With idle pools and a reclaim hook, kColumnar scales up to SoftLimit()
    // (still clamped by ColumnarPoolLimit() and holding back kHigh reserve).
    EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar), soft);
    EXPECT_EQ(b.ReserveHeadroom(MemoryPoolKind::kColumnar),
              soft - kHighReserve);
    b.SetColumnarPoolLimitForTest(kLimit / 2);
    EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar), kLimit / 2);
    b.SetColumnarPoolLimitForTest(kLimit);

    ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, soft - kHighReserve));
    EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1));
    EXPECT_FALSE(b.CanReserve(MemoryPoolKind::kColumnar, 1));
    ASSERT_TRUE(
        b.TryReserve(MemoryPoolKind::kColumnar, kHighReserve, true, kHigh));
    EXPECT_EQ(b.TotalUsed(), soft);
    EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kColumnar, 1, true, kHigh));
    b.Release(MemoryPoolKind::kColumnar, kHighReserve, kHigh);
    b.Release(MemoryPoolKind::kColumnar, soft - kHighReserve);

    // kHigh reservations never borrow unused floors past their own reserve.
    ASSERT_TRUE(
        b.TryReserve(MemoryPoolKind::kColumnar, static_max - kHighReserve));
    EXPECT_FALSE(
        b.TryReserve(MemoryPoolKind::kColumnar, kHighReserve + 1, true, kHigh));
    b.Release(MemoryPoolKind::kColumnar, static_max - kHighReserve);
  }

  EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar), static_max);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest,
     GrowingPoolsReclaimBorrowedColumnarFloorsWithoutExceedingSoftLimit) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/10000, 0, 0, /*check_rss_pressure=*/false);
  constexpr size_t kSoft = 8000;
  constexpr size_t kStorageFloor = 2000;
  constexpr size_t kQueryFloor = 2000;
  constexpr size_t kTxFloor = 400;
  constexpr size_t kHighReserve = 400;
  ASSERT_EQ(b.SoftLimit(), kSoft);
  b.SetPoolFloorsForTest(kStorageFloor, 0, kQueryFloor, kTxFloor);
  b.SetColumnarHighPriorityReserveForTest(kHighReserve);
  std::atomic<size_t> evictable{0};
  std::atomic<size_t> last_col_target{0};
  std::atomic<int> clean_storage_calls{0};
  const ScopedReclaimHook col_hook(ReclaimStage::kColumnar, [&](size_t target) {
    last_col_target.store(target, std::memory_order_relaxed);
    size_t cur = evictable.load(std::memory_order_acquire);
    while (cur > 0) {
      const size_t drop = std::min(cur, target);
      if (evictable.compare_exchange_weak(cur, cur - drop,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
        b.Release(MemoryPoolKind::kColumnar, drop);
        return drop;
      }
    }
    return size_t{0};
  });
  const ScopedReclaimHook st_hook(ReclaimStage::kCleanStorage, [&](size_t) {
    clean_storage_calls.fetch_add(1, std::memory_order_relaxed);
    return size_t{0};
  });

  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kColumnar, kSoft - kHighReserve));
  evictable.store(kSoft - kHighReserve, std::memory_order_release);

  // Plain TryReserve stays non-reclaiming; TryReserveWithReclaim evicts only
  // the caller's own floor deficit without double-charging other idle floors.
  EXPECT_FALSE(b.TryReserve(MemoryPoolKind::kStorage, kStorageFloor));
  ASSERT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kStorage, kStorageFloor));
  EXPECT_EQ(last_col_target.load(), kStorageFloor);
  EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar),
            kSoft - kStorageFloor);
  EXPECT_LE(b.TotalUsed(), kSoft);

  ASSERT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, kQueryFloor));
  EXPECT_EQ(last_col_target.load(), kQueryFloor);
  EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar),
            kSoft - kStorageFloor - kQueryFloor);
  EXPECT_LE(b.TotalUsed(), kSoft);

  ASSERT_TRUE(b.TryReserveWithReclaim(MemoryPoolKind::kTx, kTxFloor));
  EXPECT_EQ(last_col_target.load(), kTxFloor);
  EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar),
            kSoft - kStorageFloor - kQueryFloor - kTxFloor);
  EXPECT_EQ(b.TotalUsed(), kSoft - kHighReserve);

  // kNormal kColumnar must not evict kStorage below its floor to grow.
  const size_t pinned_col = evictable.exchange(0, std::memory_order_acq_rel);
  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kColumnar, 100));
  EXPECT_EQ(clean_storage_calls.load(), 0);
  b.Release(MemoryPoolKind::kColumnar, pinned_col);
  b.Release(MemoryPoolKind::kTx, kTxFloor);

  // A query burst above its floor does not pull EffectivePoolMaxBytes below
  // the floor-subtracted ceiling, while ReserveHeadroom still honors SoftLimit.
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, kQueryFloor));
  EXPECT_EQ(b.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar),
            kSoft - kStorageFloor - kQueryFloor);
  EXPECT_EQ(b.ReserveHeadroom(MemoryPoolKind::kColumnar),
            kSoft - kStorageFloor - (2 * kQueryFloor) - kHighReserve);
  b.Release(MemoryPoolKind::kQuery, 2 * kQueryFloor);
  b.Release(MemoryPoolKind::kStorage, kStorageFloor);

  // Concurrent borrowing and floor reclamation never exceed SoftLimit().
  std::atomic<bool> stop{false};
  std::thread cache_writer([&] {
    while (!stop.load(std::memory_order_acquire)) {
      if (b.TryReserve(MemoryPoolKind::kColumnar, 250)) {
        evictable.fetch_add(250, std::memory_order_acq_rel);
      }
      EXPECT_LE(b.TotalUsed(), kSoft);
    }
  });
  for (int i = 0; i < 400; ++i) {
    const MemoryPoolKind pool =
        (i % 2) == 0 ? MemoryPoolKind::kStorage : MemoryPoolKind::kQuery;
    if (b.TryReserveWithReclaim(pool, 500)) {
      EXPECT_LE(b.TotalUsed(), kSoft);
      b.Release(pool, 500);
    }
  }
  stop.store(true, std::memory_order_release);
  cache_writer.join();
  const size_t rem = evictable.exchange(0, std::memory_order_acq_rel);
  b.Release(MemoryPoolKind::kColumnar, rem);
  EXPECT_EQ(b.TotalUsed(), 0U);
}

TEST(MemoryBudgetTest, PureRssReclaimRunsSpillPhaseOnlyAndSparesIdleGrants) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  (void)platform::ReleaseFreeHeapToOs();
  const uint64_t rss0 = platform::CurrentProcessRssBytes();
  constexpr size_t kMiB = size_t{1} << 20;
  if (rss0 < 16 * kMiB) {
    GTEST_SKIP() << "RSS reporting unavailable: " << rss0;
  }
  const size_t limit = ((static_cast<size_t>(rss0) + 64 * kMiB) / 7U + 1U) * 8U;
  b.ResetForTest(limit, 0, 0, /*check_rss_pressure=*/true);
  QueryMemoryCoordinator coord(&b);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, idle_grant,
                        coord.AcquireGrant(2 * kMiB, 2 * kMiB, 0));
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, active_grant,
                        coord.AcquireGrant(2 * kMiB, 2 * kMiB, 0));
  ASSERT_TRUE(active_grant.TryConsume(kMiB));
  std::vector<char> ballast(128 * kMiB, 1);
  if (platform::CurrentProcessRssBytes() <= b.RssWarnLimit() + kMiB) {
    active_grant.ReleaseConsumed(kMiB);
    GTEST_SKIP() << "RSS did not cross the warn line";
  }
  (void)b.SampledRssBytes(/*force_refresh=*/true);
  ASSERT_LT(b.TotalUsed() + 4096U, b.SoftLimit());

  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, 4096U));

  EXPECT_EQ(idle_grant.GrantedBytes(), 2 * kMiB);
  EXPECT_FALSE(idle_grant.SpillRequested());
  EXPECT_EQ(active_grant.GrantedBytes(), 2 * kMiB);
  EXPECT_TRUE(active_grant.SpillRequested());
  volatile char keep = ballast[kMiB];
  EXPECT_EQ(keep, 1);
  active_grant.ReleaseConsumed(kMiB);
  active_grant.ReleaseGrant();
  idle_grant.ReleaseGrant();
}

TEST(MemoryBudgetTest, PureRssCrossingWarnLineKeepsRequestTightAndSpillSet) {
  ScopedBudgetUncapped budget_guard;
  auto& b = ProcessMemoryBudget::Global();
  (void)platform::ReleaseFreeHeapToOs();
  const uint64_t rss0 = platform::CurrentProcessRssBytes();
  constexpr size_t kMiB = size_t{1} << 20;
  if (rss0 < 16 * kMiB) {
    GTEST_SKIP() << "RSS reporting unavailable: " << rss0;
  }
  const size_t gap = std::clamp<size_t>(rss0 / 8U, 2 * kMiB, 16 * kMiB);
  const size_t request = gap * 2U;
  const size_t limit = ((static_cast<size_t>(rss0) + gap) / 7U + 1U) * 8U;
  b.ResetForTest(limit, 0, 0, /*check_rss_pressure=*/true);
  QueryMemoryCoordinator coord(&b);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, idle_grant,
                        coord.AcquireGrant(kMiB, kMiB, 0));
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, active_grant,
                        coord.AcquireGrant(kMiB, kMiB, 0));
  ASSERT_TRUE(active_grant.TryConsume(kMiB / 2U));
  const uint64_t rss_now = b.SampledRssBytes(/*force_refresh=*/true);
  if (rss_now >= b.RssWarnLimit() || rss_now + request <= b.RssWarnLimit() ||
      b.TotalUsed() + request >= b.SoftLimit()) {
    active_grant.ReleaseConsumed(kMiB / 2U);
    active_grant.ReleaseGrant();
    idle_grant.ReleaseGrant();
    GTEST_SKIP() << "RSS did not land inside warn-line crossing band: rss="
                 << rss_now << " warn=" << b.RssWarnLimit()
                 << " soft=" << b.SoftLimit() << " req=" << request;
  }
  const size_t rss_headroom = b.RssWarnLimit() - static_cast<size_t>(rss_now);
  const size_t rss_deficit = request - rss_headroom;
  EXPECT_LT(rss_deficit, request);
  EXPECT_FALSE(b.UnderMemoryPressure());
  EXPECT_TRUE(b.IsQueryRequestTight(request));
  EXPECT_FALSE(b.IsQueryRequestTight(rss_headroom));
  EXPECT_TRUE(b.IsQueryRequestTight(rss_headroom + 1U));
  size_t observed_request_bytes = 0;
  std::vector<ProcessMemoryBudget::ReclaimPhase> observed_phases;
  const ScopedReclaimHook spy(ReclaimStage::kSpillableQuery, [&](size_t) {
    const auto ctx = ProcessMemoryBudget::CurrentReclaimContext();
    observed_phases.push_back(ctx.phase);
    observed_request_bytes = ctx.request_bytes;
    return size_t{0};
  });

  EXPECT_FALSE(b.TryReserveWithReclaim(MemoryPoolKind::kQuery, request));

  EXPECT_EQ(observed_phases,
            std::vector<ProcessMemoryBudget::ReclaimPhase>{
                ProcessMemoryBudget::ReclaimPhase::kRequestSpill});
  EXPECT_EQ(observed_request_bytes, request);
  EXPECT_EQ(idle_grant.GrantedBytes(), kMiB);
  EXPECT_FALSE(idle_grant.SpillRequested());
  EXPECT_EQ(active_grant.GrantedBytes(), kMiB);
  EXPECT_TRUE(active_grant.SpillRequested());
  EXPECT_TRUE(active_grant.SpillRequested());

  active_grant.ReleaseConsumed(kMiB / 2U);
  active_grant.ReleaseGrant();
  idle_grant.ReleaseGrant();
}

}  // namespace tinylamb
