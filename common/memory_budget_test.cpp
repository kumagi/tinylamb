/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "common/memory_budget.hpp"

#include <atomic>
#include <filesystem>
#include <limits>
#include <thread>
#include <vector>

#if defined(__linux__) && defined(__GLIBC__)
#include <malloc.h>
#define TINYLAMB_MEMORY_TEST_CAN_MALLOPT 1
#endif

#include "common/incarnation.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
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
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, cfg.storage_limit));
  const size_t q_room = soft - cfg.storage_limit - cfg.tx_floor;
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery, q_room));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kTx, cfg.tx_floor));
  EXPECT_EQ(b.TotalUsed(), soft);
  b.Release(MemoryPoolKind::kStorage, cfg.storage_limit);
  b.Release(MemoryPoolKind::kQuery, q_room);
  b.Release(MemoryPoolKind::kTx, cfg.tx_floor);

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
  EXPECT_EQ(query_max, soft - clamped_cfg.storage_floor - clamped_cfg.tx_floor);
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kStorage, kSmallStorage));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kQuery,
                           soft - kSmallStorage - clamped_cfg.tx_floor));
  ASSERT_TRUE(b.TryReserve(MemoryPoolKind::kTx, clamped_cfg.tx_floor));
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

}  // namespace tinylamb
