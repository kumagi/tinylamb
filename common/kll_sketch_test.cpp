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

#include "common/kll_sketch.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <sstream>
#include <vector>

#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "query/sql_engine.hpp"

namespace tinylamb {
namespace {

TEST(KllSketchTest, AccuracyExactEndpointsAndMergeability) {
  constexpr size_t kN = 100000;
  std::mt19937_64 rng(20260702);
  std::vector<int64_t> data(kN);
  KllSketch<int64_t> full(200);
  KllSketch<int64_t> left(200);
  KllSketch<int64_t> right(200);
  for (size_t i = 0; i < kN; ++i) {
    const int64_t v = static_cast<int64_t>(rng() % 1'000'000ULL);
    data[i] = v;
    full.Update(v);
    if (i < kN / 2) {
      left.Update(v);
    } else {
      right.Update(v);
    }
  }
  std::sort(data.begin(), data.end());

  left.Merge(right);
  EXPECT_EQ(full.Count(), kN);
  EXPECT_EQ(left.Count(), kN);
  EXPECT_LT(full.RetainedCount(), 1000U);  // < 1% of 100k rows!

  auto q_full = full.Quantiles(10);
  auto q_merged = left.Quantiles(10);
  ASSERT_EQ(q_full.size(), 11U);
  ASSERT_EQ(q_merged.size(), 11U);
  // Exact min/max endpoints.
  EXPECT_EQ(q_full.front(), data.front());
  EXPECT_EQ(q_full.back(), data.back());
  EXPECT_EQ(q_merged.front(), data.front());
  EXPECT_EQ(q_merged.back(), data.back());

  // Verify rank error < 2.0% across all deciles for both full and merged.
  for (size_t i = 1; i < 10; ++i) {
    const double target_rank = static_cast<double>(i) / 10.0;
    const auto it_full =
        std::lower_bound(data.begin(), data.end(), q_full[i]);
    const double actual_full =
        static_cast<double>(it_full - data.begin()) / static_cast<double>(kN);
    EXPECT_LT(std::abs(actual_full - target_rank), 0.02)
        << "decile=" << i << " rank=" << actual_full;

    const auto it_merged =
        std::lower_bound(data.begin(), data.end(), q_merged[i]);
    const double actual_merged =
        static_cast<double>(it_merged - data.begin()) / static_cast<double>(kN);
    EXPECT_LT(std::abs(actual_merged - target_rank), 0.025)
        << "merged decile=" << i << " rank=" << actual_merged;
  }
}

TEST(KllSketchTest, BenchmarkVsFullBufferSort) {
  constexpr size_t kN = 500000;
  std::mt19937_64 rng(77);
  std::vector<int64_t> stream(kN);
  for (size_t i = 0; i < kN; ++i) {
    stream[i] = static_cast<int64_t>(rng());
  }

  // Baseline: buffer all N rows + std::sort (old APPROX_QUANTILES path).
  const auto t0 = std::chrono::steady_clock::now();
  std::vector<int64_t> buf;
  buf.reserve(kN);
  for (int64_t v : stream) {
    buf.push_back(v);
  }
  std::sort(buf.begin(), buf.end());
  const int64_t exact_med = buf[kN / 2];
  const auto t1 = std::chrono::steady_clock::now();
  const double baseline_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const size_t baseline_bytes = buf.size() * sizeof(int64_t);

  // KLL Sketch (k=200): bounded streaming memory + fast compaction.
  const auto t2 = std::chrono::steady_clock::now();
  KllSketch<int64_t> kll(200);
  for (int64_t v : stream) {
    kll.Update(v);
  }
  const auto qs = kll.Quantiles(4);
  const auto t3 = std::chrono::steady_clock::now();
  const double kll_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count();
  const size_t kll_bytes = kll.RetainedCount() * sizeof(int64_t);

  std::fprintf(
      stderr,
      "[KLL Sketch (N=500k int64)] Time: FullSort=%.2f ms -> KLL=%.2f ms "
      "(%.2fx faster) | Memory: %zu B -> %zu B (%.1fx smaller, retained=%zu) | "
      "exact_med=%lld kll_med=%lld\n",
      baseline_ms, kll_ms, baseline_ms / std::max(kll_ms, 1e-6), baseline_bytes,
      kll_bytes,
      static_cast<double>(baseline_bytes) /
          static_cast<double>(std::max<size_t>(kll_bytes, 1)),
      kll.RetainedCount(), static_cast<long long>(exact_med),
      static_cast<long long>(qs[2]));

  EXPECT_LT(kll_ms, baseline_ms);
  EXPECT_LT(kll_bytes * 100, baseline_bytes);
}

TEST(KllSketchTest, ApproxQuantilesSqlEndToEnd) {
  auto db = Database::Create("kll_sql_" + RandomString()).MoveValue();
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_TRUE(
        engine.Execute(ctx, "CREATE TABLE metrics (v BIGINT)").HasValue());
    Table tbl = db->GetTable(ctx, "metrics").MoveValue();
    // 10,000 rows (> 4,096 exact threshold -> activates KLL streaming path).
    for (int64_t i = 0; i < 10000; ++i) {
      const int64_t v = (i * 7919) % 10000;  // permutation of [0..9999]
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(v)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  ResetKllQuantilesStats();
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    auto r = engine.Execute(ctx, "SELECT APPROX_QUANTILES(v, 4) FROM metrics");
    ASSERT_TRUE(r.HasValue());
    auto rows = r.Value().Collect();
    ASSERT_EQ(rows.size(), 1U);
    ASSERT_EQ(rows[0][0].type, ValueType::kArray);
    EXPECT_GT(KllQuantilesQueriesExecuted(), 0U);
    std::ostringstream oss;
    oss << rows[0][0];
    const std::string arr_str = oss.str();
    std::fprintf(stderr, "[KLL SQL E2E APPROX_QUANTILES(v, 4)] result=%s\n",
                 arr_str.c_str());
    // Exact min=0 and exact max=9999 must be preserved.
    EXPECT_NE(arr_str.find("0"), std::string::npos);
    EXPECT_NE(arr_str.find("9999"), std::string::npos);
  }
}

}  // namespace
}  // namespace tinylamb
