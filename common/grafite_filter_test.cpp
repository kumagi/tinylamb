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

#include "common/grafite_filter.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <random>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"

namespace tinylamb {
namespace {

TEST(GrafiteFilterTest, ZeroFalseNegativesSignedExtremesAndRanges) {
  std::vector<int64_t> keys = {
      std::numeric_limits<int64_t>::min(),
      std::numeric_limits<int64_t>::min() + 1,
      -1'000'000'000'000LL,
      -42,
      -1,
      0,
      1,
      42,
      1'000'000'000'000LL,
      std::numeric_limits<int64_t>::max() - 1,
      std::numeric_limits<int64_t>::max(),
  };
  for (int64_t i = 0; i < 4096; ++i) {
    keys.push_back(i * 10'000LL);
  }
  const auto f = GrafiteFilter::Build(keys, GrafiteFilter::kDefaultExtraBits);
  ASSERT_NE(f, nullptr);
  EXPECT_FALSE(f->Empty());

  // Point queries: zero false negatives.
  for (const int64_t k : keys) {
    EXPECT_TRUE(f->MayContain(k)) << "False negative on key " << k;
  }

  // Range queries covering each key: zero false negatives.
  for (const int64_t k : keys) {
    const int64_t lo =
        (k > std::numeric_limits<int64_t>::min() + 50) ? (k - 50) : k;
    const int64_t hi =
        (k < std::numeric_limits<int64_t>::max() - 50) ? (k + 50) : k;
    EXPECT_TRUE(f->MayContainRange(lo, hi))
        << "False negative on range [" << lo << ", " << hi << "]";
  }

  // Inverted range always returns false.
  EXPECT_FALSE(f->MayContainRange(100, 50));

  // Empty filter always returns false.
  const auto empty = GrafiteFilter::Build({});
  EXPECT_TRUE(empty->Empty());
  EXPECT_FALSE(empty->MayContain(0));
  EXPECT_FALSE(empty->MayContainRange(-10, 10));
}

TEST(GrafiteFilterTest, AdversarialCorrelatedRangeBenchmark) {
  // Sparse sorted block: 32,768 keys spaced by 100,000 (spanning 3.27e9).
  // ZoneMap [min, max] has 100% FPR on every interior gap query.
  constexpr size_t kNumKeys = 32'768;
  constexpr int64_t kStride = 100'000;
  std::vector<int64_t> keys;
  keys.reserve(kNumKeys);
  for (size_t i = 0; i < kNumKeys; ++i) {
    keys.push_back(static_cast<int64_t>(i) * kStride);
  }

  const auto t_build0 = std::chrono::steady_clock::now();
  const auto filter =
      GrafiteFilter::Build(keys, GrafiteFilter::kDefaultExtraBits, 0xCAFEBABE);
  const auto t_build1 = std::chrono::steady_clock::now();
  const double build_ms =
      std::chrono::duration<double, std::milli>(t_build1 - t_build0).count();

  const double bpk =
      (static_cast<double>(filter->SizeBytes()) * 8.0) / kNumKeys;
  EXPECT_LT(bpk, 12.0) << "Expected ~10-11 bits/key for b=8";

  // 100,000 adversarial correlated empty range queries [k + offset, k + offset
  // + 15] clustered immediately adjacent to existing keys (strictly inside
  // [min, max]).
  constexpr size_t kNumQueries = 100'000;
  std::mt19937_64 rng(20240501);
  std::vector<std::pair<int64_t, int64_t>> queries;
  queries.reserve(kNumQueries);
  for (size_t q = 0; q < kNumQueries; ++q) {
    const int64_t base = keys[rng() % (kNumKeys - 1)];
    const int64_t lo = base + 1 + static_cast<int64_t>(rng() % 500);
    const int64_t hi = lo + 15;  // range width R = 16
    queries.emplace_back(lo, hi);
  }

  // Baseline: ZoneMap [min, max].
  const int64_t zm_min = keys.front();
  const int64_t zm_max = keys.back();
  size_t zm_fp = 0;
  for (const auto& [lo, hi] : queries) {
    if (hi >= zm_min && lo <= zm_max) {
      ++zm_fp;
    }
  }

  // Grafite range queries.
  size_t grafite_fp = 0;
  const auto t_q0 = std::chrono::steady_clock::now();
  for (const auto& [lo, hi] : queries) {
    if (filter->MayContainRange(lo, hi)) {
      ++grafite_fp;
    }
  }
  const auto t_q1 = std::chrono::steady_clock::now();
  const double query_ms =
      std::chrono::duration<double, std::milli>(t_q1 - t_q0).count();

  const double zm_fpr = static_cast<double>(zm_fp) / kNumQueries;
  const double grafite_fpr = static_cast<double>(grafite_fp) / kNumQueries;
  // Theoretical worst-case upper bound for R=16, b=8 is ~16/256 = 6.25%.
  EXPECT_DOUBLE_EQ(zm_fpr, 1.0);
  EXPECT_LT(grafite_fpr, 0.08);

  std::printf(
      "[BENCH][Grafite] N=%zu keys, b=%u, size=%zu B (%.2f bits/key), "
      "build=%.2f ms | 100k adversarial correlated range queries (R=16): "
      "ZoneMap FPR=%.2f%% vs Grafite FPR=%.2f%% (%.1fx lower), "
      "query=%.2f ms (%.1f ns/query)\n",
      kNumKeys, static_cast<unsigned>(GrafiteFilter::kDefaultExtraBits),
      filter->SizeBytes(), bpk, build_ms, zm_fpr * 100.0, grafite_fpr * 100.0,
      zm_fpr / std::max(grafite_fpr, 1e-9), query_ms,
      (query_ms * 1e6) / kNumQueries);
}

TEST(GrafiteFilterTest, SqlTlcsEndToEndPruningAndParity) {
  // Force paged TLCS mode so queries route through SelectCandidateBlocks +
  // DecodeBlockColumnsWithOptions on TlcsFile.
  ::setenv("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0", 1);
  ::unsetenv("TINYLAMB_DISABLE_GRAFITE_FILTER");

  auto db = Database::Create("grafite_e2e_" + RandomString()).MoveValue();
  SqlEngine engine(*db);

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_TRUE(
        engine.Execute(ctx, "CREATE TABLE sparse_events (k BIGINT, v BIGINT)")
            .HasValue());
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  // Insert 5,000 rows with sparse keys spaced by 1,000 (spanning [0,
  // 4,999,000]) so ZoneMap [min, max] covers every interior gap, while Grafite
  // prunes them.
  {
    TransactionContext ctx = db->BeginContext();
    Table tbl = db->GetTable(ctx, "sparse_events").MoveValue();
    for (int64_t i = 0; i < 5000; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i * 1000LL), Value(i)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  GrafiteFilter::ResetStats();

  // Compact table to TLCS (refreshing composite statistics may already scan
  // TLCS blocks and populate the Grafite cache before the warmup query).
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "sparse_events"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto run_count = [&](const std::string& sql) -> int64_t {
    TransactionContext ctx = db->BeginReadOnlyContext();
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql;
    if (!res.HasValue()) {
      return -1;
    }
    auto rows = res.Value().Collect();
    EXPECT_EQ(rows.size(), 1U);
    return rows.empty() ? -1 : rows[0][0].value.int_value;
  };

  // Warmup scan triggers DecodeBlockColumnsWithOptions -> lazily builds
  // Grafite filter for the sparse `k` column if not built during compaction.
  EXPECT_EQ(
      run_count(
          "SELECT COUNT(*) FROM sparse_events WHERE k BETWEEN 0 AND 10000"),
      11);
  EXPECT_GT(GrafiteFilter::FiltersBuilt(), 0U);

  // Run 20 interior-gap range queries + 5 matching range queries with Grafite
  // ON.
  std::vector<int64_t> counts_on;
  for (int64_t g = 0; g < 20; ++g) {
    const int64_t lo = (g * 50'000LL) + 100;
    const int64_t hi = lo + 20;
    counts_on.push_back(run_count(
        "SELECT COUNT(*) FROM sparse_events WHERE k >= " + std::to_string(lo) +
        " AND k <= " + std::to_string(hi)));
  }
  for (int64_t g = 0; g < 5; ++g) {
    const int64_t lo = g * 100'000LL;
    const int64_t hi = lo + 5'000LL;
    counts_on.push_back(run_count(
        "SELECT COUNT(*) FROM sparse_events WHERE k >= " + std::to_string(lo) +
        " AND k <= " + std::to_string(hi)));
  }
  const uint64_t pruned = GrafiteFilter::BlocksPruned();
  EXPECT_GT(pruned, 0U) << "Expected Grafite to prune interior-gap blocks";

  // Parity check with TINYLAMB_DISABLE_GRAFITE_FILTER=1.
  ::setenv("TINYLAMB_DISABLE_GRAFITE_FILTER", "1", 1);
  EXPECT_FALSE(GrafiteFilter::Enabled());
  std::vector<int64_t> counts_off;
  for (int64_t g = 0; g < 20; ++g) {
    const int64_t lo = (g * 50'000LL) + 100;
    const int64_t hi = lo + 20;
    counts_off.push_back(run_count(
        "SELECT COUNT(*) FROM sparse_events WHERE k >= " + std::to_string(lo) +
        " AND k <= " + std::to_string(hi)));
  }
  for (int64_t g = 0; g < 5; ++g) {
    const int64_t lo = g * 100'000LL;
    const int64_t hi = lo + 5'000LL;
    counts_off.push_back(run_count(
        "SELECT COUNT(*) FROM sparse_events WHERE k >= " + std::to_string(lo) +
        " AND k <= " + std::to_string(hi)));
  }
  EXPECT_EQ(counts_on, counts_off);

  std::printf(
      "[E2E][Grafite] filters_built=%llu, blocks_pruned=%llu, parity=EXACT\n",
      static_cast<unsigned long long>(GrafiteFilter::FiltersBuilt()),
      static_cast<unsigned long long>(pruned));

  ::unsetenv("TINYLAMB_DISABLE_GRAFITE_FILTER");
  ::unsetenv("TINYLAMB_TLCS_MMAP_LIMIT_BYTES");
}

}  // namespace
}  // namespace tinylamb
