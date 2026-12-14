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

#include "executor/detail/factorized_ftree.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/analytics_factorized_join.hpp"
#include "query/sql_engine.hpp"

namespace tinylamb {
namespace {

FactorizedThreeWayAggResult RunFlatThreeWayJoinAgg(
    const std::vector<uint64_t>& a_keys, const std::vector<int64_t>& a_vals,
    const std::vector<uint64_t>& b_k1, const std::vector<uint64_t>& b_k2,
    const std::vector<int64_t>& b_vals, const std::vector<uint64_t>& c_keys,
    const std::vector<int64_t>& c_vals) {
  std::unordered_map<uint64_t, std::vector<int64_t>> map_a;
  for (size_t i = 0; i < a_keys.size(); ++i) {
    map_a[a_keys[i]].push_back(a_vals[i]);
  }
  std::unordered_map<uint64_t, std::vector<int64_t>> map_c;
  for (size_t i = 0; i < c_keys.size(); ++i) {
    map_c[c_keys[i]].push_back(c_vals[i]);
  }

  FactorizedThreeWayAggResult res;
  for (size_t i = 0; i < b_k1.size(); ++i) {
    const auto ita = map_a.find(b_k1[i]);
    if (ita == map_a.end()) {
      continue;
    }
    const auto itc = map_c.find(b_k2[i]);
    if (itc == map_c.end()) {
      continue;
    }
    const int64_t bv = b_vals[i];
    for (const int64_t av : ita->second) {
      for (const int64_t cv : itc->second) {
        ++res.count;
        res.sum_a += av;
        res.sum_b += bv;
        res.sum_c += cv;
        res.sum_a_mul_c += av * cv;
        res.min_a_plus_c = std::min(res.min_a_plus_c, av + cv);
        res.max_a_plus_c = std::max(res.max_a_plus_c, av + cv);
      }
    }
  }
  return res;
}

TEST(FactorizedFTreeTest, ExactParityWithFlatThreeWayJoin) {
  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(20260902ULL);
  constexpr size_t kA = 2000;
  constexpr size_t kB = 800;
  constexpr size_t kC = 2000;
  constexpr uint64_t kDom = 100;

  std::vector<uint64_t> a_keys(kA), b_k1(kB), b_k2(kB), c_keys(kC);
  std::vector<int64_t> a_vals(kA), b_vals(kB), c_vals(kC);
  for (size_t i = 0; i < kA; ++i) {
    a_keys[i] = rng() % kDom;
    a_vals[i] = static_cast<int64_t>(rng() % 201) - 100;
  }
  for (size_t i = 0; i < kB; ++i) {
    b_k1[i] = rng() % (kDom + 15);  // include unmatched keys
    b_k2[i] = rng() % (kDom + 15);
    b_vals[i] = static_cast<int64_t>(rng() % 51) - 25;
  }
  for (size_t i = 0; i < kC; ++i) {
    c_keys[i] = rng() % kDom;
    c_vals[i] = static_cast<int64_t>(rng() % 201) - 100;
  }

  const auto flat = RunFlatThreeWayJoinAgg(a_keys, a_vals, b_k1, b_k2, b_vals,
                                           c_keys, c_vals);

  FactorizedThreeWayTree ftree;
  ftree.Build(a_keys.data(), a_vals.data(), kA, b_k1.data(), b_k2.data(),
              b_vals.data(), kB, c_keys.data(), c_vals.data(), kC);
  const auto fact = ftree.Aggregate();

  EXPECT_EQ(fact.count, flat.count);
  EXPECT_EQ(fact.sum_a, flat.sum_a);
  EXPECT_EQ(fact.sum_b, flat.sum_b);
  EXPECT_EQ(fact.sum_c, flat.sum_c);
  EXPECT_EQ(fact.sum_a_mul_c, flat.sum_a_mul_c);
  EXPECT_EQ(fact.min_a_plus_c, flat.min_a_plus_c);
  EXPECT_EQ(fact.max_a_plus_c, flat.max_a_plus_c);
  EXPECT_EQ(ftree.RepresentedFlatTuples(), flat.count);
}

TEST(FactorizedFTreeTest, MicrobenchmarkThreeWayJoinFlatVsFactorized) {
  // PVLDB'26 FactDB setup: A(50k, 1k keys) ⋈ B(10k) ⋈ C(50k, 1k keys)
  // Flat join expands ~25,000,000 intermediate tuples; f-tree keeps only
  // 10,000 product nodes + 2,000 branch slices.
  constexpr size_t kA = 50000;
  constexpr size_t kB = 10000;
  constexpr size_t kC = 50000;
  constexpr uint64_t kDom = 1000;

  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(20261111ULL);
  std::vector<uint64_t> a_keys(kA), b_k1(kB), b_k2(kB), c_keys(kC);
  std::vector<int64_t> a_vals(kA), b_vals(kB), c_vals(kC);
  for (size_t i = 0; i < kA; ++i) {
    a_keys[i] = rng() % kDom;
    a_vals[i] = static_cast<int64_t>(rng() % 101) - 50;
  }
  for (size_t i = 0; i < kB; ++i) {
    b_k1[i] = rng() % kDom;
    b_k2[i] = rng() % kDom;
    b_vals[i] = static_cast<int64_t>(rng() % 21) - 10;
  }
  for (size_t i = 0; i < kC; ++i) {
    c_keys[i] = rng() % kDom;
    c_vals[i] = static_cast<int64_t>(rng() % 101) - 50;
  }

  auto t0 = std::chrono::steady_clock::now();
  const auto flat = RunFlatThreeWayJoinAgg(a_keys, a_vals, b_k1, b_k2, b_vals,
                                           c_keys, c_vals);
  auto t1 = std::chrono::steady_clock::now();

  FactorizedThreeWayTree ftree;
  ftree.Build(a_keys.data(), a_vals.data(), kA, b_k1.data(), b_k2.data(),
              b_vals.data(), kB, c_keys.data(), c_vals.data(), kC);
  const auto fact = ftree.Aggregate();
  auto t2 = std::chrono::steady_clock::now();

  ASSERT_EQ(fact.count, flat.count);
  ASSERT_EQ(fact.sum_a, flat.sum_a);
  ASSERT_EQ(fact.sum_b, flat.sum_b);
  ASSERT_EQ(fact.sum_c, flat.sum_c);
  ASSERT_EQ(fact.sum_a_mul_c, flat.sum_a_mul_c);
  ASSERT_EQ(fact.min_a_plus_c, flat.min_a_plus_c);
  ASSERT_EQ(fact.max_a_plus_c, flat.max_a_plus_c);

  const double flat_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double fact_ms =
      std::chrono::duration<double, std::milli>(t2 - t1).count();
  std::printf(
      "[FactorizedFTreeBench] 3-way M:N:K join (flat_tuples=%llu, "
      "ftree_nodes=%zu): flat=%.2f ms -> f-tree=%.2f ms (%.2fx)\n",
      static_cast<unsigned long long>(flat.count), ftree.ProductNodeCount(),
      flat_ms, fact_ms, flat_ms / fact_ms);
}

TEST(FactorizedFTreeTest, SqlThreeWayMNKCrossBranchAggParityAndActivation) {
  auto db = Database::Create("ftree_sql_" + RandomString()).MoveValue();
  SqlEngine engine(*db);
  auto exec_dml = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginContext();
    auto res = engine.Execute(ctx, sql);
    ASSERT_TRUE(res.HasValue()) << sql << " -> " << engine.LastError();
    res.Value().Drain();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess) << sql;
  };
  auto run_query = [&](const std::string& sql) -> std::vector<Row> {
    // OPT-01 routes GROUP BY queries through Cascades by default; force the
    // relational route so FactorizedFTree activation is directly tested.
    engine.SetForceRelationalFallback(true);
    TransactionContext ctx = db->BeginReadOnlyContext();
    auto res = engine.Execute(ctx, sql);
    if (!res.HasValue()) {
      ADD_FAILURE() << "Execute failed: " << engine.LastError()
                    << " SQL: " << sql;
      return {};
    }
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };

  exec_dml("CREATE TABLE fa (k1 INT64, va INT64)");
  exec_dml("CREATE TABLE fb (k1 INT64, k2 INT64, vb INT64)");
  exec_dml("CREATE TABLE fb_disjoint (k1 INT64, k2 INT64, vb INT64)");
  exec_dml("CREATE TABLE fc (k2 INT64, vc INT64)");
  {
    TransactionContext ctx = db->BeginContext();
    Table ta = db->GetTable(ctx, "fa").MoveValue();
    Table tb = db->GetTable(ctx, "fb").MoveValue();
    Table tbd = db->GetTable(ctx, "fb_disjoint").MoveValue();
    Table tc = db->GetTable(ctx, "fc").MoveValue();
    for (int64_t i = 0; i < 80; ++i) {
      Value k = (i % 17 == 0) ? Value() : Value(i % 12);
      ASSERT_TRUE(
          ta.Insert(ctx.txn_, Row({k, Value((i % 25) - 10)})).HasValue());
      ASSERT_TRUE(
          tc.Insert(ctx.txn_, Row({k, Value((i % 31) - 15)})).HasValue());
    }
    for (int64_t i = 0; i < 40; ++i) {
      Value k1 = (i % 13 == 0) ? Value() : Value(i % 14);
      Value k2 = (i % 19 == 0) ? Value() : Value((i * 3) % 14);
      ASSERT_TRUE(
          tb.Insert(ctx.txn_, Row({k1, k2, Value((i % 19) - 9)})).HasValue());
    }
    ASSERT_TRUE(tbd.Insert(ctx.txn_, Row({Value(int64_t{99}), Value(int64_t{1}),
                                          Value(int64_t{5})}))
                    .HasValue());
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  exec_dml("ANALYZE TABLE fa");
  exec_dml("ANALYZE TABLE fb");
  exec_dml("ANALYZE TABLE fb_disjoint");
  exec_dml("ANALYZE TABLE fc");

  const std::vector<std::string> queries = {
      "SELECT COUNT(*), SUM(fa.va), SUM(fb.vb), SUM(fc.vc), "
      "SUM(fa.va * fc.vc), MIN(fa.va + fc.vc), MAX(fa.va + fc.vc) "
      "FROM fa JOIN fb ON fa.k1 = fb.k1 JOIN fc ON fb.k2 = fc.k2",
      "SELECT COUNT(*), SUM(fa.va * fc.vc), MIN(fa.va + fc.vc), "
      "MAX(fa.va + fc.vc) "
      "FROM fa JOIN fb_disjoint ON fa.k1 = fb_disjoint.k1 "
      "JOIN fc ON fb_disjoint.k2 = fc.k2",
  };

  for (size_t qi = 0; qi < queries.size(); ++qi) {
    const auto& sql = queries[qi];
    ScopedEnvVar ftree("TINYLAMB_DISABLE_FACTORIZED_FTREE", nullptr);
    relational_detail::ResetFactorizedFTreeHitsForTest();
    const auto ftree_rows = run_query(sql);
    const uint64_t hits_enabled =
        relational_detail::FactorizedFTreeHitsForTest();

    ftree.Set("0");
    relational_detail::ResetFactorizedFTreeHitsForTest();
    const auto ftree_zero_rows = run_query(sql);
    const uint64_t hits_zero = relational_detail::FactorizedFTreeHitsForTest();
    if (qi == 0) {
      EXPECT_GT(hits_zero, 0U) << sql;
    }

    ftree.Set("1");
    relational_detail::ResetFactorizedFTreeHitsForTest();
    const auto flat_rows = run_query(sql);
    const uint64_t hits_disabled =
        relational_detail::FactorizedFTreeHitsForTest();

    if (qi == 0) {
      EXPECT_GT(hits_enabled, 0U) << sql;
    }
    EXPECT_EQ(hits_disabled, 0U) << sql;
    ASSERT_EQ(ftree_rows.size(), flat_rows.size()) << sql;
    ASSERT_EQ(ftree_zero_rows.size(), flat_rows.size()) << sql;
    for (size_t i = 0; i < ftree_rows.size(); ++i) {
      EXPECT_EQ(ftree_rows[i].ToString(), flat_rows[i].ToString()) << sql;
      EXPECT_EQ(ftree_zero_rows[i].ToString(), flat_rows[i].ToString()) << sql;
    }
  }
}

TEST(FactorizedFTreeTest, TryBuildRespectsMemoryBudget) {
  auto& budget = ProcessMemoryBudget::Global();
  struct BudgetGuard {
    ProcessMemoryBudget& b;
    ~BudgetGuard() { b.SetTestMemoryFailCountdown(0); }
  } guard{budget};

  std::vector<uint64_t> a_keys(512, 1);
  std::vector<int64_t> a_vals(512, 2);
  std::vector<uint64_t> b_k1(512, 1);
  std::vector<uint64_t> b_k2(512, 1);
  std::vector<int64_t> b_vals(512, 3);
  std::vector<uint64_t> c_keys(512, 1);
  std::vector<int64_t> c_vals(512, 4);

  FactorizedThreeWayTree ftree;
  budget.SetTestMemoryFailCountdown(1);
  EXPECT_FALSE(ftree.TryBuild(
      a_keys.data(), a_vals.data(), a_keys.size(), b_k1.data(), b_k2.data(),
      b_vals.data(), b_k1.size(), c_keys.data(), c_vals.data(), c_keys.size()));
  EXPECT_EQ(ftree.ProductNodeCount(), 0U);

  budget.SetTestMemoryFailCountdown(5);
  EXPECT_FALSE(ftree.TryBuild(
      a_keys.data(), a_vals.data(), a_keys.size(), b_k1.data(), b_k2.data(),
      b_vals.data(), b_k1.size(), c_keys.data(), c_vals.data(), c_keys.size()));
  EXPECT_EQ(ftree.ProductNodeCount(), 0U);
}

}  // namespace
}  // namespace tinylamb
