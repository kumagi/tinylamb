/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/parallel_work.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <thread>
#include <unordered_set>
#include <vector>

#include "common/platform/cpu_affinity.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/scratch_arena.hpp"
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

TEST(ParallelWorkTest, ScratchArenaAndBufferReuseAndShrinkAtHighWaterMark) {
  constexpr size_t kHwm = size_t{64} << 10;
  ScratchArena arena(kHwm);

  auto first = arena.AllocateBytes(16ULL * 1024ULL);
  auto typed = arena.AllocateZeroed<uint64_t>(512);
  ASSERT_EQ(first.size(), 16ULL * 1024ULL);
  ASSERT_EQ(typed.size(), 512U);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(typed.data()) % alignof(uint64_t), 0U);
  for (uint64_t v : typed) {
    EXPECT_EQ(v, 0U);
  }
  first[0] = 0x5A;
  typed[511] = 0xDEADBEEFULL;
  const uint8_t* primary_ptr = first.data();
  const size_t warm_cap = arena.PrimaryCapacityBytes();
  EXPECT_GT(warm_cap, 0U);
  EXPECT_LE(warm_cap, kHwm);

  // Reset retains warm primary slab <= HWM and reuses memory without realloc.
  arena.Reset();
  EXPECT_EQ(arena.UsedBytes(), 0U);
  EXPECT_EQ(arena.OverflowSlabCount(), 0U);
  EXPECT_EQ(arena.PrimaryCapacityBytes(), warm_cap);
  auto reused = arena.AllocateBytes(16ULL * 1024ULL);
  EXPECT_EQ(reused.data(), primary_ptr);

  // Over-HWM spike uses overflow slabs while preserving earlier pointers, then
  // shrinks back to <= HWM on ScopedReset exit.
  {
    ScratchArena::ScopedReset guard(arena);
    reused[0] = 0x33;
    auto spike = arena.Allocate<uint64_t>(32ULL * 1024ULL);  // 256 KiB > 64 KiB
    ASSERT_EQ(spike.size(), 32ULL * 1024ULL);
    spike[0] = 42;
    EXPECT_EQ(reused[0], 0x33);
    EXPECT_GE(arena.OverflowSlabCount(), 1U);
    EXPECT_GT(arena.CapacityBytes(), kHwm);
  }
  EXPECT_EQ(arena.UsedBytes(), 0U);
  EXPECT_EQ(arena.OverflowSlabCount(), 0U);
  EXPECT_LE(arena.CapacityBytes(), kHwm);

  // Release drops all slabs including primary.
  arena.Release();
  EXPECT_EQ(arena.CapacityBytes(), 0U);

  // ScratchBuffer retains within HWM and frees spikes on Reset().
  ScratchBuffer buf(kHwm);
  auto small_slice = buf.AcquireBytes(16ULL * 1024ULL);
  ASSERT_EQ(small_slice.size(), 16ULL * 1024ULL);
  const size_t small_cap = buf.Capacity();
  buf.Reset();
  EXPECT_EQ(buf.Size(), 0U);
  EXPECT_EQ(buf.Capacity(), small_cap);

  auto big_typed = buf.AcquireTyped<uint64_t>(16ULL * 1024ULL);  // 128 KiB
  ASSERT_EQ(big_typed.size(), 16ULL * 1024ULL);
  EXPECT_GT(buf.Capacity(), kHwm);
  buf.Reset();
  EXPECT_EQ(buf.Size(), 0U);
  EXPECT_EQ(buf.Capacity(), 0U);
  EXPECT_THROW((void)arena.AllocateRaw(16, 3), std::invalid_argument);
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

}  // namespace tinylamb
