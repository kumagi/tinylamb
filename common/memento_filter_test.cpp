/**
 * Copyright 2026 KUMAZAKI Hiroki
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

#include "common/memento_filter.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <random>
#include <vector>

#include "common/runtime_filter.hpp"
#include "common/test_util.hpp"

namespace tinylamb {
namespace {

TEST(MementoFilterTest, ZeroFalseNegativesDynamicGrowthAndSignedExtremes) {
  // Start with a tiny expected capacity to force dynamic multi-level growth.
  MementoFilter mf(/*expected_keys=*/32, /*memento_bits=*/10);
  std::vector<int64_t> keys;
  keys.push_back(std::numeric_limits<int64_t>::min());
  keys.push_back(std::numeric_limits<int64_t>::min() + 7);
  keys.push_back(-1000000);
  keys.push_back(-1);
  keys.push_back(0);
  keys.push_back(1);
  keys.push_back(std::numeric_limits<int64_t>::max() - 5);
  keys.push_back(std::numeric_limits<int64_t>::max());

  // Clustered keys with wide empty gaps.
  for (int64_t cluster = 0; cluster < 40; ++cluster) {
    const int64_t base = cluster * 100000LL;
    for (int64_t j = 0; j < 20; ++j) {
      keys.push_back(base + (j * 13));
    }
  }
  for (const int64_t k : keys) {
    mf.Insert(k);
  }
  EXPECT_GT(mf.LevelCount(), 1U);

  // Zero false negatives on every inserted point and enclosing range.
  for (const int64_t k : keys) {
    EXPECT_TRUE(mf.MayContainPoint(k)) << "key=" << k;
    EXPECT_TRUE(mf.MayContainRange(k, k)) << "key=" << k;
    if (k > std::numeric_limits<int64_t>::min() + 100) {
      EXPECT_TRUE(mf.MayContainRange(k - 100, k)) << "key=" << k;
    }
    if (k < std::numeric_limits<int64_t>::max() - 100) {
      EXPECT_TRUE(mf.MayContainRange(k, k + 100)) << "key=" << k;
    }
  }

  // Empty gap queries between clusters should have near-zero FPR.
  size_t empty_queries = 0;
  size_t false_positives = 0;
  for (int64_t cluster = 0; cluster < 39; ++cluster) {
    const int64_t gap_start = (cluster * 100000LL) + 10000LL;
    for (int64_t off = 0; off < 80000LL; off += 1000LL) {
      ++empty_queries;
      if (mf.MayContainRange(gap_start + off, gap_start + off + 500LL)) {
        ++false_positives;
      }
    }
  }
  const double fpr =
      static_cast<double>(false_positives) / static_cast<double>(empty_queries);
  EXPECT_LT(fpr, 0.01) << "fpr=" << fpr;
}

TEST(MementoFilterTest, MicrobenchmarkRangeQueriesVsSortedBinarySearch) {
  // 200K sparse keys across [0, 2e9] (typical wide join-key domain).
  constexpr size_t kNumKeys = 200000;
  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(20250615ULL);
  std::vector<int64_t> keys;
  keys.reserve(kNumKeys);
  for (size_t i = 0; i < kNumKeys; ++i) {
    // 1000 sparse clusters of 200 keys each, separated by 2M-wide gaps.
    const auto cluster = static_cast<int64_t>(i / 200);
    keys.push_back((cluster * 2000000LL) + static_cast<int64_t>(rng() % 20000));
  }
  std::sort(keys.begin(), keys.end());
  keys.erase(std::unique(keys.begin(), keys.end()), keys.end());

  auto mf = MementoFilter::BuildFromKeys(keys, /*memento_bits=*/12);

  // 200K empty range queries (width 2048, e.g., TLCS block ZoneMap probes).
  constexpr size_t kQueries = 200000;
  std::vector<std::pair<int64_t, int64_t>> queries;
  queries.reserve(kQueries);
  for (size_t q = 0; q < kQueries; ++q) {
    const auto cluster = static_cast<int64_t>(rng() % 999);
    const int64_t lo = (cluster * 2000000LL) + 100000LL +
                       static_cast<int64_t>(rng() % 1700000);
    queries.emplace_back(lo, lo + 2048LL);
  }

  size_t bs_hits = 0;
  auto t0 = std::chrono::steady_clock::now();
  for (const auto& [lo, hi] : queries) {
    auto it = std::lower_bound(keys.begin(), keys.end(), lo);
    if (it != keys.end() && *it <= hi) {
      ++bs_hits;
    }
  }
  auto t1 = std::chrono::steady_clock::now();

  size_t mf_hits = 0;
  for (const auto& [lo, hi] : queries) {
    if (mf->MayContainRange(lo, hi)) {
      ++mf_hits;
    }
  }
  auto t2 = std::chrono::steady_clock::now();

  const double bs_ns =
      std::chrono::duration<double, std::nano>(t1 - t0).count() / kQueries;
  const double mf_ns =
      std::chrono::duration<double, std::nano>(t2 - t1).count() / kQueries;
  const double fpr =
      static_cast<double>(mf_hits - bs_hits) / static_cast<double>(kQueries);
  std::printf(
      "[MementoFilterBench] 200K keys, 200K range queries (w=2048): "
      "lower_bound=%.1f ns -> Memento=%.1f ns (%.2fx faster, FPR=%.4f%%, "
      "mem=%.2f MB vs %.2f MB)\n",
      bs_ns, mf_ns, bs_ns / mf_ns, fpr * 100.0,
      static_cast<double>(mf->MemoryBytes()) / (1024.0 * 1024.0),
      static_cast<double>(keys.size() * sizeof(int64_t)) / (1024.0 * 1024.0));

  EXPECT_EQ(bs_hits, 0U);
  EXPECT_LT(fpr, 0.01);
  EXPECT_LT(mf_ns, bs_ns);
}

TEST(MementoFilterTest, RuntimeFilterGroupRangePruningEndToEnd) {
  // Build a wide sparse RuntimeFilterGroup (>4096 distinct keys, span > 1e9)
  // where neither ExactSet nor dense_bits_ is constructed.
  RuntimeFilterBuilder builder;
  std::vector<int64_t> build_keys;
  for (int64_t c = 0; c < 100; ++c) {
    const int64_t base = c * 10000000LL;
    for (int64_t j = 0; j < 60; ++j) {
      const int64_t k = base + (j * 10);
      build_keys.push_back(k);
      builder.Observe(k);
    }
  }
  ASSERT_GT(build_keys.size(), RuntimeFilterBuilder::kMaxExactKeys);

  ScopedEnvVar memento("TINYLAMB_DISABLE_MEMENTO_FILTER", nullptr);
  auto group_on = builder.Build();
  ASSERT_NE(group_on, nullptr);
  EXPECT_TRUE(group_on->HasMementoRangeFilter());

  // Zero false negatives on all build keys.
  for (const int64_t k : build_keys) {
    EXPECT_FALSE(group_on->Reject(k));
    EXPECT_FALSE(group_on->RejectRange(k - 5, k + 5));
  }

  // Interior empty ranges inside [lo, hi] must be pruned by MementoFilter.
  size_t pruned_on = 0;
  for (int64_t c = 0; c < 99; ++c) {
    const int64_t gap_lo = (c * 10000000LL) + 5000000LL;
    if (group_on->RejectRange(gap_lo, gap_lo + 4000LL)) {
      ++pruned_on;
    }
  }
  EXPECT_GT(pruned_on, 95U);

  // With TINYLAMB_DISABLE_MEMENTO_FILTER=1, interior ranges cannot be pruned.
  memento.Set("1");
  auto group_off = builder.Build();
  ASSERT_NE(group_off, nullptr);
  EXPECT_FALSE(group_off->HasMementoRangeFilter());
  size_t pruned_off = 0;
  for (int64_t c = 0; c < 99; ++c) {
    const int64_t gap_lo = (c * 10000000LL) + 5000000LL;
    if (group_off->RejectRange(gap_lo, gap_lo + 4000LL)) {
      ++pruned_off;
    }
  }
  EXPECT_EQ(pruned_off, 0U);
}

}  // namespace
}  // namespace tinylamb
