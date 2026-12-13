/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/zippy_topk_agg.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <random>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb::relational_detail::partitioned_detail {
namespace {

TEST(ZippyTopKAggTest, ExactSkewedCountAndSumWithTies) {
  ZippyTopKAggregator zippy_cnt;
  ZippyTopKAggregator zippy_sum;
  std::unordered_map<int64_t, int64_t> ref_cnt;
  std::unordered_map<int64_t, int64_t> ref_sum;

  for (int64_t k = 0; k < 20; ++k) {
    const int64_t reps = 500 + (k < 5 ? 5 : k);
    for (int64_t r = 0; r < reps; ++r) {
      zippy_cnt.AddCount(k);
      zippy_sum.AddSum(k, 10 + k);
      ++ref_cnt[k];
      ref_sum[k] += (10 + k);
    }
  }
  for (int64_t k = 10000; k < 60000; ++k) {
    zippy_cnt.AddCount(k);
    zippy_sum.AddSum(k, 3);
    ++ref_cnt[k];
    ref_sum[k] += 3;
  }

  ASSERT_TRUE(zippy_cnt.IsFrozen());
  ASSERT_TRUE(zippy_sum.IsFrozen());

  std::vector<ZippyTopKAggregator::Entry> out_cnt;
  ASSERT_TRUE(zippy_cnt.TryExtractExactTopK(10, &out_cnt));
  ASSERT_GE(out_cnt.size(), 10U);

  std::vector<std::pair<int64_t, int64_t>> expected_cnt(ref_cnt.begin(),
                                                        ref_cnt.end());
  std::sort(expected_cnt.begin(), expected_cnt.end(),
            [](const auto& a, const auto& b) {
              return a.second != b.second ? a.second > b.second
                                          : a.first < b.first;
            });
  for (size_t i = 0; i < 10; ++i) {
    EXPECT_EQ(out_cnt[i].key, expected_cnt[i].first);
    EXPECT_EQ(out_cnt[i].agg, expected_cnt[i].second);
  }

  std::vector<ZippyTopKAggregator::Entry> out_sum;
  ASSERT_TRUE(zippy_sum.TryExtractExactTopK(10, &out_sum));
  ASSERT_GE(out_sum.size(), 10U);
  std::vector<std::pair<int64_t, int64_t>> expected_sum(ref_sum.begin(),
                                                        ref_sum.end());
  std::sort(expected_sum.begin(), expected_sum.end(),
            [](const auto& a, const auto& b) {
              return a.second != b.second ? a.second > b.second
                                          : a.first < b.first;
            });
  for (size_t i = 0; i < 10; ++i) {
    EXPECT_EQ(out_sum[i].key, expected_sum[i].first);
    EXPECT_EQ(out_sum[i].agg, expected_sum[i].second);
  }
}

TEST(ZippyTopKAggTest, UniformHighCardinalityAndNegativeValuesFallbackCleanly) {
  ZippyTopKAggregator uniform;
  for (int64_t k = 0; k < 200000; ++k) {
    uniform.AddCount(k);
  }
  std::vector<ZippyTopKAggregator::Entry> out;
  EXPECT_FALSE(uniform.TryExtractExactTopK(10, &out));

  ZippyTopKAggregator neg;
  neg.AddSum(1, 100);
  neg.AddSum(2, -5);
  EXPECT_TRUE(neg.IsInvalid());
  EXPECT_FALSE(neg.TryExtractExactTopK(5, &out));
}

TEST(ZippyTopKAggTest, MicrobenchmarkSkewed1MRowsVsFullHashAgg) {
  constexpr size_t kRows = 1'000'000;
  constexpr size_t kTopK = 10;
  std::vector<int64_t> keys(kRows);
  std::vector<int64_t> vals(kRows);
  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(20240401);
  for (size_t i = 0; i < kRows; ++i) {
    const uint64_t r = rng() % 1000;
    if (r < 450) {
      keys[i] = static_cast<int64_t>(r % 32);
      vals[i] = static_cast<int64_t>(10 + (r % 50));
    } else {
      keys[i] = static_cast<int64_t>(10000 + (rng() % 500000));
      vals[i] = static_cast<int64_t>(1 + (rng() % 5));
    }
  }

  auto t0 = std::chrono::steady_clock::now();
  std::unordered_map<int64_t, int64_t> full_map;
  full_map.reserve(1 << 19);
  for (size_t i = 0; i < kRows; ++i) {
    full_map[keys[i]] += vals[i];
  }
  std::vector<std::pair<int64_t, int64_t>> full_vec(full_map.begin(),
                                                    full_map.end());
  std::partial_sort(full_vec.begin(), full_vec.begin() + kTopK, full_vec.end(),
                    [](const auto& a, const auto& b) {
                      return a.second != b.second ? a.second > b.second
                                                  : a.first < b.first;
                    });
  auto t1 = std::chrono::steady_clock::now();

  auto t2 = std::chrono::steady_clock::now();
  ZippyTopKAggregator zippy;
  zippy.AddSumBatch(keys.data(), vals.data(), kRows);
  std::vector<ZippyTopKAggregator::Entry> zout;
  const bool certified = zippy.TryExtractExactTopK(kTopK, &zout);
  auto t3 = std::chrono::steady_clock::now();

  ASSERT_TRUE(certified);
  ASSERT_GE(zout.size(), kTopK);
  for (size_t i = 0; i < kTopK; ++i) {
    EXPECT_EQ(zout[i].key, full_vec[i].first);
    EXPECT_EQ(zout[i].agg, full_vec[i].second);
  }

  const double base_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double zippy_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count();
  const double speedup = base_ms / std::max(zippy_ms, 1e-6);
  std::printf(
      "[ZippyTopKBench] 1M skewed SUM(int64) (500K distinct, K=%zu): "
      "full_hash=%.2f ms -> Zippy=%.2f ms (%.2fx faster, max_cold=%lld)\n",
      kTopK, base_ms, zippy_ms, speedup,
      static_cast<long long>(zippy.MaxColdUpper()));
  EXPECT_GT(speedup, 2.0);
}

TEST(ZippyTopKAggTest, EndToEndSqlTlcsParityAndActivation) {
  const std::string db_name = "zippy_topk_e2e_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();

  Schema schema(
      "events",
      {Column("k", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("v", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  {
    auto ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, schema).HasValue());
    Table tbl = db->GetTable(ctx, "events").MoveValue();
    // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
    std::mt19937_64 rng(777);
    for (int i = 0; i < 40000; ++i) {
      int64_t k = 0;
      int64_t v = 0;
      if (i % 2 == 0) {
        k = (i % 15) * 1000003LL;
        v = 100 + ((i % 15) * 10);
      } else {
        k = 1'000'000'000LL + (static_cast<int64_t>(i) * 100003LL);
        v = 1 + static_cast<int64_t>(rng() % 5);
      }
      Row row({Value(k), Value(v)});
      ASSERT_TRUE(tbl.Insert(ctx.txn_, row).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    auto ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "events"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto run_sql = [&](const std::string& query,
                     bool force_relational) -> std::vector<Row> {
    auto ctx = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    engine.SetForceRelationalFallback(force_relational);
    auto prepared = engine.Prepare(ctx, query);
    if (!prepared.HasValue()) {
      ADD_FAILURE() << "Prepare failed: " << engine.LastError()
                    << "\nSQL: " << query;
      return {};
    }
    std::vector<Row> rows;
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      rows.push_back(std::move(row));
      row = Row();
    }
    EXPECT_EQ(prepared.Value()->GetStatus(), Status::kSuccess);
    return rows;
  };

  const std::string q_sum =
      "SELECT k, SUM(v) AS s FROM events GROUP BY k ORDER BY s DESC, k ASC "
      "LIMIT 10";
  const std::string q_cnt =
      "SELECT k, COUNT(*) AS c FROM events GROUP BY k ORDER BY c DESC, k ASC "
      "LIMIT 10";

  ScopedEnvVar disable_zippy("TINYLAMB_DISABLE_ZIPPY_TOPK", nullptr);
  ScopedEnvVar enable_zippy("TINYLAMB_ENABLE_ZIPPY_TOPK", nullptr);

  ResetZippyTopKActivationsForTest();
  const auto sum_default_off = run_sql(q_sum, /*force_relational=*/true);
  const auto cnt_default_off = run_sql(q_cnt, /*force_relational=*/true);
  EXPECT_EQ(ZippyTopKActivationsForTest(), 0U);

  enable_zippy.Set("1");
  ResetZippyTopKActivationsForTest();
  const auto sum_zippy = run_sql(q_sum, /*force_relational=*/true);
  const auto cnt_zippy = run_sql(q_cnt, /*force_relational=*/true);
  EXPECT_GE(ZippyTopKActivationsForTest(), 2U);

  disable_zippy.Set("1");
  ResetZippyTopKActivationsForTest();
  const auto sum_base = run_sql(q_sum, /*force_relational=*/true);
  const auto cnt_base = run_sql(q_cnt, /*force_relational=*/true);
  EXPECT_EQ(ZippyTopKActivationsForTest(), 0U);

  disable_zippy.Set(nullptr);
  enable_zippy.Set(nullptr);
  const auto sum_default = run_sql(q_sum, /*force_relational=*/false);
  const auto cnt_default = run_sql(q_cnt, /*force_relational=*/false);

  ASSERT_EQ(sum_zippy.size(), 10U);
  EXPECT_EQ(sum_zippy, sum_default_off);
  EXPECT_EQ(sum_zippy, sum_base);
  EXPECT_EQ(sum_zippy, sum_default);
  ASSERT_EQ(cnt_zippy.size(), 10U);
  EXPECT_EQ(cnt_zippy, cnt_default_off);
  EXPECT_EQ(cnt_zippy, cnt_base);
  EXPECT_EQ(cnt_zippy, cnt_default);

  db->DeleteAll();
}

TEST(ZippyTopKAggTest, ColdZeroSumAndNullValCollisionsNeverDropGroups) {
  auto pair_of = [](int64_t key) -> size_t {
    uint64_t x = static_cast<uint64_t>(key) * 0x9e3779b97f4a7c15ULL;
    x ^= (x >> 32U);
    return static_cast<size_t>(x) & ZippyTopKAggregator::kHotPairMask;
  };
  std::unordered_map<size_t, std::vector<int64_t>> by_pair;
  std::vector<int64_t> colliding;
  for (int64_t k = 1; k < 100000; ++k) {
    auto& bucket = by_pair[pair_of(k)];
    bucket.push_back(k);
    if (bucket.size() == 3) {
      colliding = bucket;
      break;
    }
  }
  ASSERT_EQ(colliding.size(), 3U);
  const int64_t k_small = colliding[0];
  const int64_t k_mid = colliding[1];
  const int64_t k_large = colliding[2];

  // (a) (k_mid, NULL), (k_large, NULL) occupy the 2-way pair; (k_small, 0)
  // goes cold with max_cold == 0. Top-1 must not return (k_mid, NULL).
  ZippyTopKAggregator null_vs_zero;
  null_vs_zero.AddNullValKey(k_mid);
  null_vs_zero.AddNullValKey(k_large);
  null_vs_zero.AddSum(k_small, 0);
  std::vector<ZippyTopKAggregator::Entry> out;
  EXPECT_FALSE(null_vs_zero.TryExtractExactTopK(1, &out));

  // (b) (k_mid, 0), (k_large, 0) occupy the 2-way pair; (k_small, 0) goes cold
  // with max_cold == 0 and would win ORDER BY SUM DESC, k ASC tie-break.
  ZippyTopKAggregator tie_zero;
  tie_zero.AddSum(k_mid, 0);
  tie_zero.AddSum(k_large, 0);
  tie_zero.AddSum(k_small, 0);
  EXPECT_FALSE(tie_zero.TryExtractExactTopK(1, &out));
  EXPECT_FALSE(tie_zero.TryExtractExactTopK(10, &out));

  // (c) Three NULL-valued keys colliding in the same 2-way pair: the third
  // key must set cold_used_ so LIMIT 10 falls back instead of dropping it.
  ZippyTopKAggregator all_nulls;
  all_nulls.AddNullValKey(k_mid);
  all_nulls.AddNullValKey(k_large);
  all_nulls.AddNullValKey(k_small);
  EXPECT_FALSE(all_nulls.TryExtractExactTopK(10, &out));

  // (d) Frozen hot table + AddNullValKey must also fall back when tau == 0.
  ZippyTopKAggregator frozen_null;
  int64_t next_key = 1;
  while (!frozen_null.IsFrozen()) {
    frozen_null.AddSum(next_key++, 0);
  }
  frozen_null.AddNullValKey(next_key + 100000);
  EXPECT_FALSE(frozen_null.TryExtractExactTopK(10, &out));

  // (e) When top-k hot groups strictly exceed max_cold == 0, certification
  // still succeeds and returns the exact top-k positive groups.
  ZippyTopKAggregator certified_above_zero;
  certified_above_zero.AddNullValKey(k_mid);
  certified_above_zero.AddNullValKey(k_large);
  certified_above_zero.AddSum(k_small, 0);
  int64_t pos_a = k_large + 1;
  while (pair_of(pos_a) == pair_of(k_small)) {
    ++pos_a;
  }
  int64_t pos_b = pos_a + 1;
  while (pair_of(pos_b) == pair_of(k_small) ||
         pair_of(pos_b) == pair_of(pos_a)) {
    ++pos_b;
  }
  certified_above_zero.AddSum(pos_a, 100);
  certified_above_zero.AddSum(pos_b, 50);
  ASSERT_TRUE(certified_above_zero.TryExtractExactTopK(2, &out));
  ASSERT_EQ(out.size(), 2U);
  EXPECT_EQ(out[0].key, pos_a);
  EXPECT_EQ(out[0].agg, 100);
  EXPECT_EQ(out[1].key, pos_b);
  EXPECT_EQ(out[1].agg, 50);
}

TEST(ZippyTopKAggTest, EndToEndSqlZeroSumAndNullColdKeyParity) {
  auto pair_of = [](int64_t key) -> size_t {
    uint64_t x = static_cast<uint64_t>(key) * 0x9e3779b97f4a7c15ULL;
    x ^= (x >> 32U);
    return static_cast<size_t>(x) & ZippyTopKAggregator::kHotPairMask;
  };
  std::unordered_map<size_t, std::vector<int64_t>> by_pair;
  std::vector<int64_t> colliding;
  for (int64_t k = 1; k < 100000; ++k) {
    auto& bucket = by_pair[pair_of(k)];
    bucket.push_back(k);
    if (bucket.size() == 3) {
      colliding = bucket;
      break;
    }
  }
  ASSERT_EQ(colliding.size(), 3U);

  const std::string db_name = "zippy_zero_null_" + RandomString();
  auto db = Database::Create(db_name).MoveValue();
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  {
    auto ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, schema).HasValue());
    Table tbl = db->GetTable(ctx, "t").MoveValue();
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row({Value(colliding[1]), Value()})).HasValue());
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row({Value(colliding[2]), Value()})).HasValue());
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row({Value(colliding[0]), Value(int64_t{0})}))
            .HasValue());
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    auto ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "t"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto run_sql = [&](const std::string& query) -> std::vector<Row> {
    auto ctx = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    engine.SetForceRelationalFallback(true);
    auto prepared = engine.Prepare(ctx, query);
    EXPECT_TRUE(prepared.HasValue()) << engine.LastError();
    if (!prepared.HasValue()) {
      return {};
    }
    std::vector<Row> rows;
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      rows.push_back(std::move(row));
      row = Row();
    }
    EXPECT_EQ(prepared.Value()->GetStatus(), Status::kSuccess);
    return rows;
  };

  const std::string sql =
      "SELECT k, SUM(v) AS s FROM t GROUP BY k ORDER BY s DESC NULLS LAST, "
      "k ASC LIMIT 1";

  ScopedEnvVar enable_zippy("TINYLAMB_ENABLE_ZIPPY_TOPK", "1");
  const auto zippy_rows = run_sql(sql);
  enable_zippy.Set(nullptr);
  const auto base_rows = run_sql(sql);

  ASSERT_EQ(zippy_rows.size(), 1U);
  EXPECT_EQ(zippy_rows, base_rows);
  EXPECT_EQ(zippy_rows[0], Row({Value(colliding[0]), Value(int64_t{0})}));

  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb::relational_detail::partitioned_detail
