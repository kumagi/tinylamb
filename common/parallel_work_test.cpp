/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/parallel_work.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <semaphore>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/cpu_affinity.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/statement_deadline.hpp"
#include "gtest/gtest.h"

namespace tinylamb {
TEST(ParallelWorkTest, TeamSizeRespectsWorkAndConcurrentAdmission) {
  EXPECT_EQ(ParallelWorkerCount(0), 1U);
  EXPECT_EQ(ParallelWorkerCount(1), 1U);
  std::atomic<size_t> active{3};
  ScopedQueryParallelismBudget budget(&active, 7);
  EXPECT_GE(ParallelWorkerCount(1000), 1U);
  EXPECT_LE(ParallelWorkerCount(1000), 2U);
  active.store(8);
  EXPECT_EQ(ParallelWorkerCount(1000), 1U);
}

TEST(ParallelWorkTest, JoinWaitReachesEnclosingQueryOnce) {
  if (ParallelWorkerCount(2) < 2) GTEST_SKIP();
  OocQueryMetrics parent, child;
  OocQueryScope outer(&parent);
  const auto caller = std::this_thread::get_id();

  ASSERT_TRUE(RunParallelTasks(1, [](size_t) {}).ok());
  EXPECT_EQ(parent.Snapshot().barrier_wait_ns, 0U);
  {
    OocQueryScope inner(&child);
    for (int attempt = 0; attempt < 8 && !child.Snapshot().barrier_wait_ns;
         ++attempt) {
      ASSERT_TRUE(RunParallelTasks(2, [&](size_t) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(
                        std::this_thread::get_id() == caller ? 1 : 5));
                  }).ok());
    }
  }

  EXPECT_GT(child.Snapshot().barrier_wait_ns, 0U);
  EXPECT_EQ(parent.Snapshot().barrier_wait_ns,
            child.Snapshot().barrier_wait_ns);
}

TEST(ParallelWorkTest, ReusesHelpersAndExecutesEveryIndex) {
  // Index 0 always runs on the caller; helpers are drawn from a bounded shared
  // pool. Which helper draws which index is unspecified, so per-index thread
  // IDs must not be compared across submissions. Reuse is pinned instead by
  // the number of distinct threads observed over many submissions: a pool
  // that spawned new helpers each time would blow past its 64-worker cap.
  // The caller can drain every trivial task before a woken worker runs.
  // Give a helper the first nonzero index once. A broken pool must still
  // return to the assertions instead of blocking the test indefinitely.
  std::binary_semaphore helper_started(0);
  std::array<std::thread::id, 129> ids{};
  std::unordered_set<std::thread::id> seen;
  for (int repeat = 0; repeat < 32; ++repeat) {
    ids = {};
    ASSERT_TRUE(RunParallelTasks(ids.size(), [&](size_t i) {
                  ids[i] = std::this_thread::get_id();
                  if (repeat == 0) {
                    if (i == 1) helper_started.release();
                    if (i == 0)
                      (void)helper_started.try_acquire_for(
                          std::chrono::seconds(2));
                  }
                }).ok());
    seen.insert(ids.begin(), ids.end());
  }
  const size_t max_expected_threads =
      std::min<size_t>(256U,
                       std::max(1U, std::thread::hardware_concurrency())) +
      1U;
  EXPECT_GE(seen.size(), 2U);
  EXPECT_LE(seen.size(), max_expected_threads);

  std::array<std::atomic<int>, 65> counts{};
  ASSERT_TRUE(
      RunParallelTasks(counts.size(), [&](size_t i) { ++counts[i]; }).ok());
  for (const auto& count : counts) {
    EXPECT_EQ(count.load(), 1);
  }
}

TEST(ParallelWorkTest, NestedAndConcurrentTeamsCompleteWithoutLosingTasks) {
  std::atomic<size_t> calls{0};
  std::vector<std::jthread> coordinators;
  coordinators.reserve(4);
  for (size_t caller = 0; caller < 4; ++caller) {
    coordinators.emplace_back([&] {
      for (int repeat = 0; repeat < 8; ++repeat) {
        EXPECT_TRUE(RunParallelTasks(4, [&](size_t) {
                      EXPECT_TRUE(
                          RunParallelTasks(3, [&](size_t) { ++calls; }).ok());
                    }).ok());
      }
    });
  }
  coordinators.clear();
  EXPECT_EQ(calls.load(), 4U * 8U * 4U * 3U);
}

TEST(ParallelWorkTest, ExceptionsWaitForAllTasksAndDoNotPoisonHelpers) {
  std::array<std::atomic<int>, 8> calls{};
  const Status status = RunParallelTasks(calls.size(), [&](size_t i) {
    ++calls[i];
    if (i == 2) {
      throw std::runtime_error("task error");
    }
  });
  EXPECT_FALSE(status.ok());
  for (const auto& count : calls) {
    EXPECT_EQ(count.load(), 1);
  }
  EXPECT_TRUE(RunParallelTasks(2, [&](size_t i) { ++calls[i]; }).ok());
  EXPECT_EQ(calls[0].load(), 2);
  EXPECT_EQ(calls[1].load(), 2);
  EXPECT_TRUE(
      RunParallelTasks(0, [](size_t) { FAIL() << "empty team ran"; }).ok());
  EXPECT_FALSE(RunParallelTasks(1, [](size_t) {
                 throw std::runtime_error("caller");
               }).ok());
}

TEST(ParallelWorkTest, HelpersInheritEachCoordinatorsBudgetAndAffinity) {
  std::atomic<size_t> active{2};
  {
    ScopedQueryParallelismBudget budget(&active, 6);
    const auto affinity = platform::CpuSet::CurrentThread();
    ASSERT_TRUE(RunParallelTasks(3, [&](size_t) {
                  EXPECT_EQ(QueryParallelWorkerLimit(100), 3U);
                  EXPECT_EQ(platform::CpuSet::CurrentThread(), affinity);
                }).ok());
  }
  EXPECT_TRUE(RunParallelTasks(3, [](size_t) {
                EXPECT_EQ(QueryParallelWorkerLimit(100), 100U);
              }).ok());
}
TEST(ParallelWorkTest, ReusedHelpersFollowChangedCpuAffinity) {
  const auto original = platform::CpuSet::CurrentThread();
  if (!original || original->Count() < 2) {
    GTEST_SKIP() << "requires at least two selectable CPUs";
  }
  ASSERT_TRUE(RunParallelTasks(2, [](size_t) {}).ok());
  struct
      RestoreAffinity {  // NOLINT(cppcoreguidelines-special-member-functions)
    platform::CpuSet cpus;
    ~RestoreAffinity() { static_cast<void>(cpus.ApplyToCurrentThread()); }
  } restore{*original};
  const auto single = platform::CpuSet::Single(original->First());
  ASSERT_TRUE(single.ApplyToCurrentThread());
  if (platform::CpuSet::CurrentThread() != single) {
    GTEST_SKIP() << "runtime did not apply the requested single-CPU affinity";
  }
  EXPECT_EQ(ParallelWorkerCount(1000), 1U);
  ASSERT_TRUE(RunParallelTasks(2, [&](size_t) {
                EXPECT_EQ(platform::CpuSet::CurrentThread(), single);
              }).ok());
  ASSERT_TRUE(original->ApplyToCurrentThread());
  EXPECT_TRUE(RunParallelTasks(2, [&](size_t) {
                EXPECT_EQ(platform::CpuSet::CurrentThread(), original);
              }).ok());
}

TEST(ParallelWorkTest, ConcurrentSubmissionsCompleteCleanly) {
  constexpr size_t kThreads = 4;
  constexpr size_t kTasksPerThread = 16;
  std::atomic<size_t> total{0};
  std::vector<std::thread> submitters;
  submitters.reserve(kThreads);

  for (size_t t = 0; t < kThreads; ++t) {
    submitters.emplace_back([&]() {
      const Status st = RunParallelTasks(kTasksPerThread, [&](size_t) {
        total.fetch_add(1, std::memory_order_relaxed);
      });
      EXPECT_TRUE(st.ok());
    });
  }
  for (auto& th : submitters) {
    th.join();
  }

  EXPECT_EQ(total.load(std::memory_order_relaxed), kThreads * kTasksPerThread);
}

TEST(ParallelWorkTest, MaxThreadsEnvClampsWorkerCountAndPoolHelpers) {
  const auto saved = platform::GetEnvString("TINYLAMB_MAX_THREADS");
  struct RestoreEnv {  // NOLINT(cppcoreguidelines-special-member-functions)
    std::optional<std::string> prev;
    ~RestoreEnv() {
      if (prev.has_value()) {
        (void)platform::SetEnv("TINYLAMB_MAX_THREADS", prev->c_str(), 1);
      } else {
        (void)platform::UnsetEnv("TINYLAMB_MAX_THREADS");
      }
    }
  } restore{saved};

  ASSERT_EQ(platform::SetEnv("TINYLAMB_MAX_THREADS", "1", 1), 0);
  EXPECT_EQ(ParallelWorkerCount(64), 1U);
  const std::thread::id main_tid = std::this_thread::get_id();
  std::atomic<size_t> ran{0};
  ASSERT_TRUE(RunParallelTasks(8, [&](size_t) {
                EXPECT_EQ(std::this_thread::get_id(), main_tid);
                ran.fetch_add(1, std::memory_order_relaxed);
              }).ok());
  EXPECT_EQ(ran.load(), 8U);

  ASSERT_EQ(platform::SetEnv("TINYLAMB_MAX_THREADS", "2", 1), 0);
  EXPECT_LE(ParallelWorkerCount(64), 2U);
  const auto cpus = platform::CpuSet::CurrentThread();
  if (std::thread::hardware_concurrency() >= 2 &&
      (!cpus || cpus->Count() >= 2)) {
    EXPECT_EQ(ParallelWorkerCount(64), 2U);
  }
  std::atomic<size_t> ran_two{0};
  ASSERT_TRUE(RunParallelTasks(16, [&](size_t) {
                ran_two.fetch_add(1, std::memory_order_relaxed);
              }).ok());
  EXPECT_EQ(ran_two.load(), 16U);

  ASSERT_EQ(platform::SetEnv("TINYLAMB_MAX_THREADS", "invalid", 1), 0);
  EXPECT_GE(ParallelWorkerCount(64), 1U);
  EXPECT_LE(ParallelWorkerCount(64), 256U);
}

TEST(ParallelWorkTest, CallerParticipatesInRemainingTasksWhenHelpersAreBusy) {
  constexpr size_t kTasks = 256;
  const std::thread::id caller_tid = std::this_thread::get_id();
  std::array<std::atomic<int>, kTasks> executed{};
  std::atomic<size_t> caller_count{0};
  const auto safety_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);

  const Status st = RunParallelTasks(kTasks, [&](size_t idx) {
    executed[idx].fetch_add(1, std::memory_order_relaxed);
    if (std::this_thread::get_id() == caller_tid) {
      caller_count.fetch_add(1, std::memory_order_release);
    } else {
      // Hold helpers until the caller proves it participates beyond index 0.
      while (caller_count.load(std::memory_order_acquire) < 16 &&
             std::chrono::steady_clock::now() < safety_deadline) {
        std::this_thread::yield();
      }
    }
  });

  ASSERT_TRUE(st.ok());
  EXPECT_GE(caller_count.load(std::memory_order_acquire), 16U);
  for (const auto& c : executed) {
    EXPECT_EQ(c.load(std::memory_order_relaxed), 1);
  }
}

TEST(ParallelWorkTest,
     ConcurrentBatchCompletesViaWorkHelpingWhileHelpersBlocked) {
  std::atomic<bool> release_blockers{false};
  std::atomic<size_t> blockers_entered{0};
  const auto safety_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);

  std::jthread blocker([&] {
    const std::thread::id blocker_tid = std::this_thread::get_id();
    const Status st = RunParallelTasks(8, [&](size_t) {
      if (std::this_thread::get_id() != blocker_tid) {
        blockers_entered.fetch_add(1, std::memory_order_release);
        while (!release_blockers.load(std::memory_order_acquire) &&
               std::chrono::steady_clock::now() < safety_deadline) {
          std::this_thread::yield();
        }
      }
    });
    EXPECT_TRUE(st.ok());
  });

  constexpr size_t kSecondaryTasks = 64;
  std::array<std::atomic<int>, kSecondaryTasks> secondary_counts{};
  const Status secondary_st =
      RunParallelTasks(kSecondaryTasks, [&](size_t idx) {
        secondary_counts[idx].fetch_add(1, std::memory_order_relaxed);
      });
  release_blockers.store(true, std::memory_order_release);
  blocker.join();

  ASSERT_TRUE(secondary_st.ok());
  for (const auto& c : secondary_counts) {
    EXPECT_EQ(c.load(std::memory_order_relaxed), 1);
  }
}

TEST(ParallelWorkTest, HelpersInheritStatementDeadlineAndRestoreAfterBatch) {
  ASSERT_EQ(ThreadStatementDeadlineNs(), 0);
  constexpr int64_t kOuterDeadline = 9'000'000'000LL;
  constexpr int64_t kInnerTighter = 5'000'000'000LL;
  constexpr int64_t kInnerLooser = 12'000'000'000LL;

  {
    ScopedStatementDeadline outer(kOuterDeadline);
    EXPECT_EQ(ThreadStatementDeadlineNs(), kOuterDeadline);
    {
      ScopedStatementDeadline looser(kInnerLooser);
      EXPECT_EQ(ThreadStatementDeadlineNs(), kOuterDeadline);
      ScopedStatementDeadline zero_keeps_outer(0);
      EXPECT_EQ(ThreadStatementDeadlineNs(), kOuterDeadline);
      ScopedStatementDeadline tighter(kInnerTighter);
      EXPECT_EQ(ThreadStatementDeadlineNs(), kInnerTighter);

      std::atomic<size_t> matched{0};
      const Status st = RunParallelTasks(32, [&](size_t) {
        EXPECT_EQ(ThreadStatementDeadlineNs(), kInnerTighter);
        matched.fetch_add(1, std::memory_order_relaxed);
      });
      ASSERT_TRUE(st.ok());
      EXPECT_EQ(matched.load(std::memory_order_relaxed), 32U);
    }
    EXPECT_EQ(ThreadStatementDeadlineNs(), kOuterDeadline);
  }

  EXPECT_EQ(ThreadStatementDeadlineNs(), 0);
  const Status after_st = RunParallelTasks(
      32, [](size_t) { EXPECT_EQ(ThreadStatementDeadlineNs(), 0); });
  ASSERT_TRUE(after_st.ok());
}

TEST(ParallelWorkTest, HelpersInheritAsyncTierSubmitsCounterAndRestore) {
  ASSERT_EQ(ThreadStatementAsyncTierSubmits(), nullptr);
  std::atomic<uint64_t> outer_count{0};
  std::atomic<uint64_t> inner_count{0};

  {
    ScopedStatementAsyncTierSubmits outer(&outer_count);
    EXPECT_EQ(ThreadStatementAsyncTierSubmits(), &outer_count);
    {
      ScopedStatementAsyncTierSubmits keep_outer(nullptr);
      EXPECT_EQ(ThreadStatementAsyncTierSubmits(), &outer_count);
      ScopedStatementAsyncTierSubmits inner(&inner_count);
      EXPECT_EQ(ThreadStatementAsyncTierSubmits(), &inner_count);

      const Status st = RunParallelTasks(32, [&](size_t) {
        auto* c = ThreadStatementAsyncTierSubmits();
        EXPECT_EQ(c, &inner_count);
        if (c != nullptr) c->fetch_add(1, std::memory_order_relaxed);
      });
      ASSERT_TRUE(st.ok());
      EXPECT_EQ(inner_count.load(std::memory_order_relaxed), 32U);
      EXPECT_EQ(outer_count.load(std::memory_order_relaxed), 0U);
    }
    EXPECT_EQ(ThreadStatementAsyncTierSubmits(), &outer_count);
  }

  EXPECT_EQ(ThreadStatementAsyncTierSubmits(), nullptr);
  const Status after_st = RunParallelTasks(32, [](size_t) {
    EXPECT_EQ(ThreadStatementAsyncTierSubmits(), nullptr);
  });
  ASSERT_TRUE(after_st.ok());
}

TEST(ParallelWorkTest, CgroupCpuQuotaParserHandlesV2AndV1EdgeCases) {
  using parallel_work_detail::ParseCgroupV1CpuQuota;
  using parallel_work_detail::ParseCgroupV2CpuMax;

  EXPECT_EQ(ParseCgroupV2CpuMax("max 100000\n"), 0U);
  EXPECT_EQ(ParseCgroupV2CpuMax("max 100000"), 0U);
  EXPECT_EQ(ParseCgroupV2CpuMax("200000 100000\n"), 2U);
  EXPECT_EQ(ParseCgroupV2CpuMax("150000 100000\n"), 2U);
  EXPECT_EQ(ParseCgroupV2CpuMax("50000 100000\n"), 1U);
  EXPECT_EQ(ParseCgroupV2CpuMax("   400000\t100000 \r\n"), 4U);
  EXPECT_EQ(ParseCgroupV2CpuMax("0 100000\n"), 0U);
  EXPECT_EQ(ParseCgroupV2CpuMax("100000 0\n"), 0U);
  EXPECT_EQ(ParseCgroupV2CpuMax("-1 100000\n"), 0U);
  EXPECT_EQ(ParseCgroupV2CpuMax("100000\n"), 0U);
  EXPECT_EQ(ParseCgroupV2CpuMax("100000 100000 trailing\n"), 0U);
  EXPECT_EQ(ParseCgroupV2CpuMax(""), 0U);
  EXPECT_EQ(ParseCgroupV2CpuMax("18446744073709551615 1000000000000000000\n"),
            19U);

  EXPECT_EQ(ParseCgroupV1CpuQuota("-1\n", "100000\n"), 0U);
  EXPECT_EQ(ParseCgroupV1CpuQuota("0\n", "100000\n"), 0U);
  EXPECT_EQ(ParseCgroupV1CpuQuota("100000\n", "0\n"), 0U);
  EXPECT_EQ(ParseCgroupV1CpuQuota("100000\n", "-100\n"), 0U);
  EXPECT_EQ(ParseCgroupV1CpuQuota("200000\n", "100000\n"), 2U);
  EXPECT_EQ(ParseCgroupV1CpuQuota("250000\n", "100000\n"), 3U);
  EXPECT_EQ(ParseCgroupV1CpuQuota("1\n", "100000\n"), 1U);
  EXPECT_EQ(ParseCgroupV1CpuQuota("  350000 \r\n", "\t100000\n"), 4U);
  EXPECT_EQ(ParseCgroupV1CpuQuota("abc", "100000"), 0U);
  EXPECT_EQ(ParseCgroupV1CpuQuota("100000", ""), 0U);
}

TEST(ParallelWorkTest, SoloSmallBatchesReuseWarmestWorkersAfterPoolGrowth) {
  const size_t available = ParallelWorkerCount(64);
  if (available < 4) {
    GTEST_SKIP() << "requires at least 4 parallel workers";
  }

  constexpr size_t kSmallTeam = 3;
  constexpr int kWarmup = 16;
  constexpr int kMeasured = 64;
  ASSERT_TRUE(RunParallelTasks(available + 1, [](size_t) {}).ok());
  std::this_thread::sleep_for(std::chrono::milliseconds(20));

  const std::thread::id caller_tid = std::this_thread::get_id();
  std::unordered_set<std::thread::id> seen_helpers;
  for (int iter = 0; iter < kWarmup + kMeasured; ++iter) {
    std::array<std::thread::id, kSmallTeam> tids{};
    std::array<std::atomic<int>, kSmallTeam> counts{};
    std::atomic<size_t> entered{0};
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(5);

    const Status st = RunParallelTasks(kSmallTeam, [&](size_t idx) {
      counts[idx].fetch_add(1, std::memory_order_relaxed);
      tids[idx] = std::this_thread::get_id();
      entered.fetch_add(1, std::memory_order_release);
      while (entered.load(std::memory_order_acquire) < kSmallTeam &&
             std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
      }
    });

    ASSERT_TRUE(st.ok());
    for (const auto& c : counts) {
      EXPECT_EQ(c.load(std::memory_order_relaxed), 1);
    }
    if (iter >= kWarmup) {
      for (const auto& tid : tids) {
        if (tid != caller_tid) {
          seen_helpers.insert(tid);
        }
      }
    }
  }

  EXPECT_GE(seen_helpers.size(), 1U);
  EXPECT_LE(seen_helpers.size(), kSmallTeam - 1U);
}

TEST(ParallelWorkTest, ConcurrentBatchesSpreadAcrossDistinctHelpers) {
  const size_t available = ParallelWorkerCount(64);
  if (available < 4) {
    GTEST_SKIP() << "requires at least 4 parallel workers";
  }

  ASSERT_TRUE(RunParallelTasks(available + 1, [](size_t) {}).ok());

  constexpr size_t kSmallTeam = 3;
  constexpr size_t kHelpers = kSmallTeam - 1;
  const auto safety_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(2);
  std::atomic<bool> release_blocker{false};
  std::atomic<size_t> blocker_slot{0};
  std::atomic<size_t> blocker_entered{0};
  std::array<std::thread::id, kHelpers> blocker_helpers{};
  Status blocker_status = Status::kSuccess;

  std::jthread blocker([&] {
    const std::thread::id blocker_tid = std::this_thread::get_id();
    blocker_status = RunParallelTasks(kSmallTeam, [&](size_t) {
      if (std::this_thread::get_id() != blocker_tid) {
        const size_t slot =
            blocker_slot.fetch_add(1, std::memory_order_relaxed);
        if (slot < kHelpers) {
          blocker_helpers[slot] = std::this_thread::get_id();
        }
        blocker_entered.fetch_add(1, std::memory_order_release);
      }
      while (!release_blocker.load(std::memory_order_acquire) &&
             std::chrono::steady_clock::now() < safety_deadline) {
        std::this_thread::yield();
      }
    });
  });

  while (blocker_entered.load(std::memory_order_acquire) < kHelpers &&
         std::chrono::steady_clock::now() < safety_deadline) {
    std::this_thread::yield();
  }

  const std::thread::id main_tid = std::this_thread::get_id();
  std::atomic<size_t> secondary_slot{0};
  std::atomic<size_t> secondary_entered{0};
  std::array<std::thread::id, kHelpers> secondary_helpers{};
  const Status secondary_status = RunParallelTasks(kSmallTeam, [&](size_t) {
    if (std::this_thread::get_id() != main_tid) {
      const size_t slot =
          secondary_slot.fetch_add(1, std::memory_order_relaxed);
      if (slot < kHelpers) {
        secondary_helpers[slot] = std::this_thread::get_id();
      }
      secondary_entered.fetch_add(1, std::memory_order_release);
    }
    while (secondary_entered.load(std::memory_order_acquire) < kHelpers &&
           std::chrono::steady_clock::now() < safety_deadline) {
      std::this_thread::yield();
    }
  });

  release_blocker.store(true, std::memory_order_release);
  blocker.join();

  ASSERT_TRUE(blocker_status.ok());
  ASSERT_TRUE(secondary_status.ok());
  ASSERT_EQ(blocker_entered.load(std::memory_order_acquire), kHelpers);
  ASSERT_EQ(secondary_entered.load(std::memory_order_acquire), kHelpers);

  std::unordered_set<std::thread::id> distinct;
  distinct.insert(blocker_helpers.begin(), blocker_helpers.end());
  distinct.insert(secondary_helpers.begin(), secondary_helpers.end());
  EXPECT_EQ(distinct.size(), 2U * kHelpers);
}

TEST(ParallelWorkTest, BackgroundTaskExecutesSwallowsErrorsAndDrains) {
  if (ParallelWorkerCount(2) < 2) GTEST_SKIP();
  const auto caller = std::this_thread::get_id();
  std::atomic<bool> ran{false};
  std::atomic<bool> ran_on_other{false};
  std::atomic<int> after_throw{0};

  const bool empty_ok = TrySubmitBackgroundTask({});
  const bool first_ok = TrySubmitBackgroundTask([&] {
    ran_on_other.store(std::this_thread::get_id() != caller,
                       std::memory_order_release);
    ran.store(true, std::memory_order_release);
  });
  const bool throw_ok = TrySubmitBackgroundTask(
      [] { throw std::runtime_error("ignored background failure"); });
  const bool follow_ok = TrySubmitBackgroundTask(
      [&] { after_throw.fetch_add(1, std::memory_order_release); });
  DrainBackgroundTasksForTest();

  EXPECT_FALSE(empty_ok);
  EXPECT_TRUE(first_ok);
  EXPECT_TRUE(throw_ok);
  EXPECT_TRUE(follow_ok);
  EXPECT_TRUE(ran.load(std::memory_order_acquire));
  EXPECT_TRUE(ran_on_other.load(std::memory_order_acquire));
  EXPECT_EQ(after_throw.load(std::memory_order_acquire), 1);
}

TEST(ParallelWorkTest, BackgroundTaskRespectsQueueBoundAndMaxThreadsOne) {
  if (ParallelWorkerCount(2) < 2) GTEST_SKIP();
  DrainBackgroundTasksForTest();
  const auto saved = platform::GetEnvString("TINYLAMB_MAX_THREADS");
  struct EnvGuard {
    std::optional<std::string> prev;
    ~EnvGuard() {
      if (prev) {
        (void)platform::SetEnv("TINYLAMB_MAX_THREADS", prev->c_str(), 1);
      } else {
        (void)platform::UnsetEnv("TINYLAMB_MAX_THREADS");
      }
    }
  } env_guard{saved};

  const int set_one_rc = platform::SetEnv("TINYLAMB_MAX_THREADS", "1", 1);
  const bool blocked_at_one = TrySubmitBackgroundTask([] {});
  const int set_two_rc = platform::SetEnv("TINYLAMB_MAX_THREADS", "2", 1);
  std::atomic<size_t> executed{0};
  const auto safety_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  std::atomic<bool> release_flag{false};
  std::atomic<size_t> blockers_running{0};
  size_t accepted = 0;
  size_t rejected = 0;
  for (size_t i = 0; i < 2; ++i) {
    if (TrySubmitBackgroundTask([&] {
          blockers_running.fetch_add(1, std::memory_order_release);
          while (!release_flag.load(std::memory_order_acquire) &&
                 std::chrono::steady_clock::now() < safety_deadline) {
            std::this_thread::yield();
          }
          executed.fetch_add(1, std::memory_order_release);
        })) {
      ++accepted;
    }
  }
  while (blockers_running.load(std::memory_order_acquire) == 0 &&
         std::chrono::steady_clock::now() < safety_deadline) {
    std::this_thread::yield();
  }
  for (size_t i = 0; i < kMaxPendingBackgroundTasks + 8U; ++i) {
    if (TrySubmitBackgroundTask(
            [&] { executed.fetch_add(1, std::memory_order_release); })) {
      ++accepted;
    } else {
      ++rejected;
    }
  }
  release_flag.store(true, std::memory_order_release);
  DrainBackgroundTasksForTest();

  EXPECT_EQ(set_one_rc, 0);
  EXPECT_EQ(set_two_rc, 0);
  EXPECT_FALSE(blocked_at_one);
  EXPECT_GT(rejected, 0U);
  EXPECT_LE(accepted, kMaxPendingBackgroundTasks + 2U);
  EXPECT_EQ(executed.load(std::memory_order_acquire), accepted);
}

TEST(ParallelWorkTest, ScopedRejectBackgroundTasksRejectsOnlyWithinScope) {
  if (ParallelWorkerCount(2) <= 1) {
    GTEST_SKIP();
  }
  std::atomic<size_t> executed{0};
  bool rejected_in_scope = false;
  bool accepted_after_scope = false;

  {
    const ScopedRejectBackgroundTasksForTest reject;
    rejected_in_scope = !TrySubmitBackgroundTask(
        [&] { executed.fetch_add(1, std::memory_order_release); });
  }
  accepted_after_scope = TrySubmitBackgroundTask(
      [&] { executed.fetch_add(1, std::memory_order_release); });
  DrainBackgroundTasksForTest();

  EXPECT_TRUE(rejected_in_scope);
  EXPECT_TRUE(accepted_after_scope);
  EXPECT_EQ(executed.load(std::memory_order_acquire), 1U);
}

TEST(ParallelWorkTest, LockFreeSubmitAndBatchedParkGroupsStressNoLostWakeups) {
  const std::array<size_t, 5> sizes{2, 8, 10, 17, 32};
  std::atomic<size_t> total_cold{0};
  for (int round = 0; round < 4; ++round) {
    for (const size_t n : sizes) {
      std::vector<std::atomic<int>> seen(n);
      for (auto& c : seen) c.store(0, std::memory_order_relaxed);

      const Status st = RunParallelTasks(n, [&](size_t idx) {
        seen[idx].fetch_add(1, std::memory_order_relaxed);
      });

      ASSERT_TRUE(st.ok()) << st;
      for (const auto& c : seen) {
        EXPECT_EQ(c.load(std::memory_order_relaxed), 1);
      }
      total_cold.fetch_add(n, std::memory_order_relaxed);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }

  constexpr size_t kCoordinators = 6;
  constexpr size_t kIters = 32;
  constexpr size_t kTasks = 24;
  std::atomic<size_t> total_concurrent{0};
  std::atomic<size_t> failures{0};
  std::vector<std::jthread> threads;
  threads.reserve(kCoordinators);
  for (size_t t = 0; t < kCoordinators; ++t) {
    threads.emplace_back([&] {
      for (size_t iter = 0; iter < kIters; ++iter) {
        std::array<std::atomic<int>, kTasks> seen{};
        const Status st = RunParallelTasks(kTasks, [&](size_t idx) {
          seen[idx].fetch_add(1, std::memory_order_relaxed);
        });
        if (!st.ok()) {
          failures.fetch_add(1, std::memory_order_relaxed);
          continue;
        }
        for (const auto& c : seen) {
          if (c.load(std::memory_order_relaxed) != 1) {
            failures.fetch_add(1, std::memory_order_relaxed);
          }
        }
        total_concurrent.fetch_add(kTasks, std::memory_order_relaxed);
      }
    });
  }
  threads.clear();

  EXPECT_EQ(total_cold.load(std::memory_order_relaxed), 4U * 69U);
  EXPECT_EQ(failures.load(std::memory_order_relaxed), 0U);
  EXPECT_EQ(total_concurrent.load(std::memory_order_relaxed),
            kCoordinators * kIters * kTasks);
}

}  // namespace tinylamb
