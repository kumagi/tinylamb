/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/parallel_work.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <stdexcept>
#include <thread>
#include <unordered_set>
#include <vector>

#include "common/platform/cpu_affinity.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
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

TEST(ParallelWorkTest, ReusesHelpersAndExecutesEveryIndex) {
  // Index 0 always runs on the caller; helpers are drawn from a bounded shared
  // pool. Which helper draws which index is unspecified, so per-index thread
  // IDs must not be compared across submissions. Reuse is pinned instead by
  // the number of distinct threads observed over many submissions: a pool
  // that spawned new helpers each time would blow past its 64-worker cap.
  std::array<std::thread::id, 129> ids{};
  std::unordered_set<std::thread::id> seen;
  for (int repeat = 0; repeat < 32; ++repeat) {
    ids = {};
    ASSERT_TRUE(RunParallelTasks(ids.size(), [&](size_t i) {
                  ids[i] = std::this_thread::get_id();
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

}  // namespace tinylamb
