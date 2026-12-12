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

#include "common/ultraloglog.hpp"

#include <gtest/gtest.h>

#include <bit>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {
namespace {

// Classic HyperLogLog baseline at identical byte budget (m = 1024 1-byte
// registers) for head-to-head accuracy comparison.
class BaselineHyperLogLog {
 public:
  explicit BaselineHyperLogLog(uint8_t p = 10) : p_(p), regs_(size_t{1} << p, 0) {}

  void AddHash(uint64_t h) noexcept {
    const uint32_t idx = static_cast<uint32_t>(h >> (64U - p_));
    const uint64_t w = (h << p_) | (uint64_t{1} << (p_ - 1U));
    const uint8_t rho = static_cast<uint8_t>(std::countl_zero(w) + 1U);
    if (rho > regs_[idx]) {
      regs_[idx] = rho;
    }
  }

  double Estimate() const noexcept {
    const double m = static_cast<double>(regs_.size());
    const double alpha = 0.7213 / (1.0 + 1.079 / m);
    double inv_sum = 0.0;
    size_t zeros = 0;
    for (uint8_t r : regs_) {
      inv_sum += std::ldexp(1.0, -static_cast<int>(r));
      if (r == 0) {
        ++zeros;
      }
    }
    double est = alpha * m * m / inv_sum;
    if (est <= 2.5 * m && zeros > 0) {
      est = m * std::log(m / static_cast<double>(zeros));
    }
    return est;
  }

 private:
  uint8_t p_;
  std::vector<uint8_t> regs_;
};

uint64_t Mix64(uint64_t x) noexcept {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

TEST(UltraLogLogTest, AccuracyAcrossScaleAndMergeInvariance) {
  UltraLogLog empty(10);
  EXPECT_DOUBLE_EQ(empty.Estimate(), 0.0);

  // Test cardinalities from 10 to 200,000.
  for (uint64_t n : {10ULL, 100ULL, 1000ULL, 10000ULL, 100000ULL}) {
    UltraLogLog ull(10);
    for (uint64_t i = 0; i < n; ++i) {
      ull.AddU64(i * 1000003ULL + 17ULL);
    }
    const double est = ull.Estimate();
    const double rel_err = std::abs(est - static_cast<double>(n)) /
                           static_cast<double>(n);
    EXPECT_LT(rel_err, 0.08) << "n=" << n << " est=" << est;
  }

  // Merge invariance: Merge(A, B) == single sketch over A U B.
  UltraLogLog a(10);
  UltraLogLog b(10);
  UltraLogLog combined(10);
  for (uint64_t i = 0; i < 15000; ++i) {
    a.AddU64(i);
    combined.AddU64(i);
  }
  for (uint64_t i = 10000; i < 25000; ++i) {
    b.AddU64(i);
    combined.AddU64(i);
  }
  ASSERT_TRUE(a.Merge(b));
  EXPECT_NEAR(a.Estimate(), combined.Estimate(), 1e-6);
}

TEST(UltraLogLogTest, RmseAndThroughputBenchmarkVsHyperLogLog) {
  // Compare RMSE across 80 independent trials at identical 1 KiB (p=10) budget.
  constexpr size_t kTrials = 80;
  constexpr uint64_t kCardinality = 50000;

  double ull_sq_err = 0.0;
  double hll_sq_err = 0.0;
  for (size_t t = 0; t < kTrials; ++t) {
    UltraLogLog ull(10);
    BaselineHyperLogLog hll(10);
    const uint64_t seed = (t + 1) * 0x517cc1b727220a95ULL;
    for (uint64_t i = 0; i < kCardinality; ++i) {
      const uint64_t h = Mix64(seed ^ i);
      ull.AddHash(h);
      hll.AddHash(h);
    }
    const double e_ull = (ull.Estimate() - static_cast<double>(kCardinality)) /
                         static_cast<double>(kCardinality);
    const double e_hll = (hll.Estimate() - static_cast<double>(kCardinality)) /
                         static_cast<double>(kCardinality);
    ull_sq_err += e_ull * e_ull;
    hll_sq_err += e_hll * e_hll;
  }

  const double ull_rmse = std::sqrt(ull_sq_err / static_cast<double>(kTrials));
  const double hll_rmse = std::sqrt(hll_sq_err / static_cast<double>(kTrials));

  // Throughput benchmark: 2M updates.
  UltraLogLog ull_bench(10);
  const auto t0 = std::chrono::steady_clock::now();
  for (uint64_t i = 0; i < 2000000; ++i) {
    ull_bench.AddU64(i);
  }
  const double est = ull_bench.Estimate();
  const auto t1 = std::chrono::steady_clock::now();
  const double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();

  std::fprintf(
      stderr,
      "[UltraLogLog vs HLL (1 KiB, N=50k, 80 trials)] HLL RMSE=%.2f%% -> "
      "UltraLogLog RMSE=%.2f%% (%.1f%% error reduction) | 2M updates=%.2f ms "
      "(%.1f Mops/s, est=%.0f)\n",
      hll_rmse * 100.0, ull_rmse * 100.0,
      100.0 * (1.0 - ull_rmse / std::max(hll_rmse, 1e-9)), ms,
      2000.0 / std::max(ms, 1e-6), est);

  // UltraLogLog beats HLL at identical 1 KiB memory!
  EXPECT_LT(ull_rmse, hll_rmse * 0.90);
}

TEST(UltraLogLogTest, TableStatisticsEndToEndNdvAccuracyVsGoodTuring) {
  auto db = Database::Create("ull_stats_" + RandomString()).MoveValue();
  constexpr int64_t kRows = 20000;
  constexpr int64_t kTrueNdv = 10000;  // 2x average multiplicity -> hard for
                                       // 4096-row Good-Turing sample!
  {
    TransactionContext ctx = db->BeginContext();
    Schema schema("orders", {Column("id", ValueType::kInt64),
                             Column("cust_key", ValueType::kInt64)});
    ASSERT_TRUE(db->CreateTable(ctx, schema).HasValue());
    Table tbl = db->GetTable(ctx, "orders").MoveValue();
    for (int64_t i = 0; i < kRows; ++i) {
      // Skewed + medium-cardinality distribution with exact NDV = 10,000.
      const int64_t cust = i % kTrueNdv;
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i), Value(cust)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  // 1. Measure baseline Good-Turing NDV with UltraLogLog disabled.
  ::setenv("TINYLAMB_DISABLE_ULTRALOGLOG_NDV", "1", 1);
  size_t gt_ndv = 0;
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    Table tbl = db->GetTable(ctx, "orders").MoveValue();
    TableStatistics stats(tbl.GetSchema());
    ASSERT_EQ(stats.Update(ctx.txn_, tbl), Status::kSuccess);
    gt_ndv = stats.Column(1).Distinct();
  }
  ::unsetenv("TINYLAMB_DISABLE_ULTRALOGLOG_NDV");

  // 2. Measure UltraLogLog full-stream NDV (default enabled).
  UltraLogLog::ResetNdvStats();
  size_t ull_ndv = 0;
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    Table tbl = db->GetTable(ctx, "orders").MoveValue();
    TableStatistics stats(tbl.GetSchema());
    ASSERT_EQ(stats.Update(ctx.txn_, tbl), Status::kSuccess);
    ull_ndv = stats.Column(1).Distinct();
  }

  const double gt_err =
      std::abs(static_cast<double>(gt_ndv) - static_cast<double>(kTrueNdv)) /
      static_cast<double>(kTrueNdv);
  const double ull_err =
      std::abs(static_cast<double>(ull_ndv) - static_cast<double>(kTrueNdv)) /
      static_cast<double>(kTrueNdv);

  std::fprintf(
      stderr,
      "[UltraLogLog TableStatistics E2E (true NDV=%lld)] Good-Turing=%zu "
      "(err=%.2f%%) -> UltraLogLog=%zu (err=%.2f%%, calls=%llu)\n",
      static_cast<long long>(kTrueNdv), gt_ndv, gt_err * 100.0, ull_ndv,
      ull_err * 100.0,
      static_cast<unsigned long long>(UltraLogLog::NdvEstimatesComputed()));

  EXPECT_GT(UltraLogLog::NdvEstimatesComputed(), 0U);
  EXPECT_LT(ull_err, 0.08);
  EXPECT_LT(ull_err, gt_err);
}

}  // namespace
}  // namespace tinylamb
