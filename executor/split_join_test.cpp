/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/split_join.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/query_memory.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"

namespace tinylamb {
namespace {

class SplitJoinTest : public ::testing::Test {
 protected:
  void SetUp() override {
    db_path_ = "split_join_test-" + RandomString(12);
    db_ = Database::Create(db_path_).MoveValue();
    engine_ = std::make_unique<SqlEngine>(*db_);
  }

  void TearDown() override {
    engine_.reset();
    if (db_) {
      db_->DeleteAll();
    }
    db_.reset();
  }

  void Exec(const std::string& sql) {
    TransactionContext ctx = db_->BeginContext();
    auto res = engine_->Execute(ctx, sql);
    ASSERT_TRUE(res.HasValue())
        << sql << " failed: " << res.GetStatus() << " " << engine_->LastError();
    (void)res.Value().Drain();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  std::vector<Row> QueryRows(const std::string& sql) {
    TransactionContext ctx = db_->BeginContext();
    auto res = engine_->Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue())
        << sql << " failed: " << res.GetStatus() << " " << engine_->LastError();
    if (!res.HasValue()) {
      EXPECT_EQ(ctx.Abort(), Status::kSuccess);
      return {};
    }
    std::vector<Row> rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess);
    EXPECT_EQ(ctx.PreCommit(), Status::kSuccess);
    return rows;
  }

  std::string db_path_;
  std::unique_ptr<Database> db_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(SplitJoinTest, CyclicTriangleSkewedHubParityAndZeroBlowup) {
  Exec("CREATE TABLE r (a BIGINT, b BIGINT, payload BIGINT)");
  Exec("CREATE TABLE s (b BIGINT, c BIGINT, label VARCHAR)");
  Exec("CREATE TABLE t (c BIGINT, a BIGINT, weight DOUBLE)");

  // Classic AGM worst-case triangle skew:
  // - Heavy hub b = 0 in R (120 rows: a = 1..120) and S (120 rows: c = 1..120)
  //   creates 14,400 pairwise R ⋈ S intermediates, while only 3 close in T!
  // - Heavy-Heavy hub (a=0, b=0, c=1001) has 20 rows on each of a=0, b=0,
  //   c=1001 across R, S, T so regardless of driver orientation deg > Delta.
  // - Light keys (a = 500..519, b = 500..519, c = 500..519) exercise Light-S
  //   and Light-T branches.
  // - NULL keys must be ignored.
  {
    std::string r_vals = "INSERT INTO r VALUES (0, 0, 999)";
    for (int i = 1; i <= 19; ++i) {
      r_vals += ", (0, 0, " + std::to_string(1000 + i) + ")";
    }
    for (int i = 1; i <= 120; ++i) {
      r_vals +=
          ", (" + std::to_string(i) + ", 0, " + std::to_string(i * 10) + ")";
    }
    for (int i = 500; i < 520; ++i) {
      r_vals += ", (" + std::to_string(i) + ", " + std::to_string(i) + ", " +
                std::to_string(i) + ")";
    }
    r_vals += ", (NULL, 0, 1), (1, NULL, 2)";
    Exec(r_vals);
  }
  {
    std::string s_vals = "INSERT INTO s VALUES (0, 1001, 'hh_0')";
    for (int i = 1; i <= 19; ++i) {
      s_vals += ", (0, 1001, 'hh_" + std::to_string(i) + "')";
    }
    for (int i = 1; i <= 120; ++i) {
      s_vals +=
          ", (0, " + std::to_string(i) + ", 'hub_" + std::to_string(i) + "')";
    }
    for (int i = 500; i < 520; ++i) {
      s_vals += ", (" + std::to_string(i) + ", " + std::to_string(i) +
                ", 'light_" + std::to_string(i) + "')";
    }
    s_vals += ", (NULL, 1, 'null_b'), (0, NULL, 'null_c')";
    Exec(s_vals);
  }
  {
    std::string t_vals =
        "INSERT INTO t VALUES (1, 1, 1.5), (50, 50, 2.5), "
        "(120, 120, 3.5)";
    for (int i = 1; i <= 20; ++i) {
      t_vals += ", (1001, 0, 0.25)";
    }
    for (int i = 500; i < 520; ++i) {
      t_vals += ", (" + std::to_string(i) + ", " + std::to_string(i) + ", 7.0)";
    }
    t_vals += ", (NULL, 0, 0.0), (1, NULL, 0.0)";
    Exec(t_vals);
  }

  const std::string sql =
      "SELECT r.a, s.b, t.c, r.payload, s.label, t.weight "
      "FROM r "
      "JOIN s ON r.b = s.b "
      "JOIN t ON s.c = t.c AND t.a = r.a "
      "ORDER BY r.a, s.b, t.c, r.payload, s.label";

  {
    const ScopedEnvVar unset_enable("TINYLAMB_ENABLE_SPLIT_JOIN", nullptr);
    const ScopedEnvVar unset_disable("TINYLAMB_DISABLE_SPLIT_JOIN", nullptr);
    relational_detail::ResetLastSplitJoinStats();
    const auto default_rows = QueryRows(sql);
    EXPECT_EQ(relational_detail::LastSplitJoinStats().triangles_executed, 0U);
    EXPECT_EQ(default_rows.size(), 8023U);
  }

  std::vector<Row> split_rows;
  relational_detail::SplitJoinStats stats;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    relational_detail::ResetLastSplitJoinStats();
    split_rows = QueryRows(sql);
    stats = relational_detail::LastSplitJoinStats();
  }
  EXPECT_EQ(stats.triangles_executed, 1U);
  EXPECT_EQ(stats.peak_intermediate_rows, 0U);
  EXPECT_GT(stats.light_s_probes + stats.light_t_probes, 0U);
  EXPECT_GT(stats.heavy_heavy_probes, 0U);
  EXPECT_GT(stats.heavy_cache_hits, 0U);

  std::vector<Row> baseline_rows;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    const ScopedEnvVar disable("TINYLAMB_DISABLE_SPLIT_JOIN", "1");
    baseline_rows = QueryRows(sql);
  }

  ASSERT_EQ(split_rows.size(), baseline_rows.size());
  EXPECT_EQ(split_rows.size(),
            8023U);  // 20*20*20 (0,0,1001) + 3 hub + 20 light
  for (size_t i = 0; i < split_rows.size(); ++i) {
    EXPECT_EQ(split_rows[i], baseline_rows[i]) << "Mismatch at row " << i;
  }
}

TEST_F(SplitJoinTest, CyclicTriangleWithResidualAndEmptyClosure) {
  Exec("CREATE TABLE r (a BIGINT, b BIGINT, v BIGINT)");
  Exec("CREATE TABLE s (b BIGINT, c BIGINT, v BIGINT)");
  Exec("CREATE TABLE t (c BIGINT, a BIGINT, v BIGINT)");

  Exec("INSERT INTO r VALUES (1, 10, 5), (1, 10, 15), (2, 20, 30)");
  Exec("INSERT INTO s VALUES (10, 100, 7), (10, 100, 20), (20, 200, 1)");
  Exec("INSERT INTO t VALUES (100, 1, 2), (200, 2, 100)");

  const std::string sql =
      "SELECT r.a, s.c, r.v + s.v + t.v AS total "
      "FROM r JOIN s ON r.b = s.b "
      "JOIN t ON s.c = t.c AND t.a = r.a "
      "WHERE r.v + s.v > 20 "
      "ORDER BY r.a, s.c, total";

  std::vector<Row> split_rows;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    relational_detail::ResetLastSplitJoinStats();
    split_rows = QueryRows(sql);
  }
  EXPECT_EQ(relational_detail::LastSplitJoinStats().triangles_executed, 1U);

  std::vector<Row> baseline_rows;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    const ScopedEnvVar disable("TINYLAMB_DISABLE_SPLIT_JOIN", "1");
    baseline_rows = QueryRows(sql);
  }
  ASSERT_EQ(split_rows.size(), baseline_rows.size());
  for (size_t i = 0; i < split_rows.size(); ++i) {
    EXPECT_EQ(split_rows[i], baseline_rows[i]);
  }

  // Empty closure: R ⋈ S has matches, but T has no closing edges.
  Exec("DELETE FROM t");
  Exec("INSERT INTO t VALUES (999, 999, 0)");
  const auto empty_rows = QueryRows(sql);
  EXPECT_TRUE(empty_rows.empty());
}

TEST_F(SplitJoinTest, FourWayLollipopJoinFoldsTriangle) {
  Exec("CREATE TABLE r (a BIGINT, b BIGINT)");
  Exec("CREATE TABLE s (b BIGINT, c BIGINT)");
  Exec("CREATE TABLE t (c BIGINT, a BIGINT)");
  Exec("CREATE TABLE u (a BIGINT, tag VARCHAR)");

  Exec("INSERT INTO r VALUES (1, 2), (2, 3), (3, 4)");
  Exec("INSERT INTO s VALUES (2, 10), (3, 20), (4, 30)");
  Exec("INSERT INTO t VALUES (10, 1), (20, 2), (99, 3)");
  Exec("INSERT INTO u VALUES (1, 'one'), (2, 'two'), (2, 'two_b'), (3, 'tri')");

  const std::string sql =
      "SELECT r.a, s.b, t.c, u.tag "
      "FROM r JOIN s ON r.b = s.b "
      "JOIN t ON s.c = t.c AND t.a = r.a "
      "JOIN u ON u.a = r.a "
      "ORDER BY r.a, s.b, t.c, u.tag";

  std::vector<Row> split_rows;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    relational_detail::ResetLastSplitJoinStats();
    split_rows = QueryRows(sql);
  }
  EXPECT_EQ(relational_detail::LastSplitJoinStats().triangles_executed, 1U);

  std::vector<Row> baseline_rows;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    const ScopedEnvVar disable("TINYLAMB_DISABLE_SPLIT_JOIN", "1");
    baseline_rows = QueryRows(sql);
  }
  ASSERT_EQ(split_rows.size(), baseline_rows.size());
  EXPECT_EQ(split_rows.size(), 3U);  // (1,'one'), (2,'two'), (2,'two_b')
  for (size_t i = 0; i < split_rows.size(); ++i) {
    EXPECT_EQ(split_rows[i], baseline_rows[i]);
  }
}

TEST_F(SplitJoinTest, SkewedManyToManyBinaryJoinCsrParity) {
  Exec("CREATE TABLE build_t (k BIGINT, bv BIGINT)");
  Exec("CREATE TABLE probe_t (k BIGINT, pv BIGINT)");

  // 100 duplicate rows on hot key k=42 + 100 unique keys on build_t.
  {
    std::string bsql = "INSERT INTO build_t VALUES (NULL, -1)";
    for (int i = 0; i < 100; ++i) {
      bsql += ", (42, " + std::to_string(i) + ")";
    }
    for (int i = 1000; i < 1100; ++i) {
      bsql += ", (" + std::to_string(i) + ", " + std::to_string(i) + ")";
    }
    Exec(bsql);
  }
  // 400 probe rows hitting hot key k=42 + 100 hitting unique keys -> 40,100
  // matches.
  {
    std::string psql = "INSERT INTO probe_t VALUES (NULL, -1)";
    for (int i = 0; i < 400; ++i) {
      psql += ", (42, " + std::to_string(i) + ")";
    }
    for (int i = 1000; i < 1100; ++i) {
      psql += ", (" + std::to_string(i) + ", " + std::to_string(i) + ")";
    }
    Exec(psql);
  }

  const std::string sql =
      "SELECT COUNT(*), SUM(build_t.bv), SUM(probe_t.pv) "
      "FROM probe_t JOIN build_t ON probe_t.k = build_t.k";

  std::vector<Row> split_rows;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    split_rows = QueryRows(sql);
  }
  std::vector<Row> baseline_rows;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    const ScopedEnvVar disable("TINYLAMB_DISABLE_SPLIT_JOIN", "1");
    baseline_rows = QueryRows(sql);
  }
  ASSERT_EQ(split_rows.size(), 1U);
  ASSERT_EQ(baseline_rows.size(), 1U);
  EXPECT_EQ(split_rows[0], baseline_rows[0]);
  EXPECT_EQ(split_rows[0][0].value.int_value, 40100);
}

TEST_F(SplitJoinTest, TriangleMicrobenchmark) {
  // 500x500 hub skew -> 250,000 pairwise R ⋈ S intermediates vs 5 real
  // triangles.
  Exec("CREATE TABLE br (a BIGINT, b BIGINT)");
  Exec("CREATE TABLE bs (b BIGINT, c BIGINT)");
  Exec("CREATE TABLE bt (c BIGINT, a BIGINT)");

  {
    std::string r_sql = "INSERT INTO br VALUES (0, 0)";
    std::string s_sql = "INSERT INTO bs VALUES (0, 0)";
    for (int i = 1; i <= 500; ++i) {
      r_sql += ", (" + std::to_string(i) + ", 0)";
      s_sql += ", (0, " + std::to_string(i) + ")";
    }
    Exec(r_sql);
    Exec(s_sql);
    Exec(
        "INSERT INTO bt VALUES (1, 1), (100, 100), (250, 250), (400, 400), "
        "(500, 500)");
  }

  const std::string sql =
      "SELECT br.a, bs.b, bt.c "
      "FROM br JOIN bs ON br.b = bs.b "
      "JOIN bt ON bs.c = bt.c AND bt.a = br.a "
      "ORDER BY br.a";

  // Warmup both paths once to exclude one-time planner/cache initialization.
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    (void)QueryRows(sql);
  }
  {
    const ScopedEnvVar disable("TINYLAMB_DISABLE_SPLIT_JOIN", "1");
    (void)QueryRows(sql);
  }

  std::vector<Row> split_rows;
  std::chrono::steady_clock::time_point t0;
  std::chrono::steady_clock::time_point t1;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    t0 = std::chrono::steady_clock::now();
    split_rows = QueryRows(sql);
    t1 = std::chrono::steady_clock::now();
  }

  std::vector<Row> base_rows;
  std::chrono::steady_clock::time_point t2;
  std::chrono::steady_clock::time_point t3;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    const ScopedEnvVar disable("TINYLAMB_DISABLE_SPLIT_JOIN", "1");
    t2 = std::chrono::steady_clock::now();
    base_rows = QueryRows(sql);
    t3 = std::chrono::steady_clock::now();
  }

  const double split_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double base_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count();
  std::cout << "[SplitJoin Microbench 500x500 hub triangle] SplitJoin="
            << split_ms << "ms vs Pairwise=" << base_ms << "ms ("
            << (base_ms / std::max(0.001, split_ms)) << "x speedup)\n";

  ASSERT_EQ(split_rows.size(), base_rows.size());
  EXPECT_EQ(split_rows.size(), 5U);
  for (size_t i = 0; i < split_rows.size(); ++i) {
    EXPECT_EQ(split_rows[i], base_rows[i]);
  }
}

TEST_F(SplitJoinTest, PerSplitChainJoinSymmetricSkewParityAndMicrobench) {
  // VLDB'26 Per-Split Query Plans adversarial 3-way chain R(a) ⋈ S(a,b) ⋈ T(b):
  // - Heavy left hub a=0 in R (400 rows) joined with 400 dead-end S rows
  //   creates 160,000 wasted (R ⋈ S) intermediates under any left-first plan.
  // - Heavy right hub b=0 in T (400 rows) joined with 400 dead-end S rows
  //   creates 160,000 wasted (S ⋈ T) intermediates under any right-first plan.
  // - Per-Split Query Plans partitions S into opposite-order splits and drops
  //   dead hubs before expansion.
  Exec("CREATE TABLE cr (a BIGINT, rv BIGINT)");
  Exec("CREATE TABLE cs (a BIGINT, b BIGINT, sv BIGINT)");
  Exec("CREATE TABLE ct (b BIGINT, tv BIGINT)");

  {
    std::string r_sql = "INSERT INTO cr VALUES (NULL, -1)";
    for (int i = 0; i < 400; ++i) {
      r_sql += ", (0, " + std::to_string(i) + ")";
    }
    for (int i = 100; i < 150; ++i) {
      r_sql += ", (" + std::to_string(i) + ", " + std::to_string(i) + ")";
    }
    Exec(r_sql);
  }
  {
    std::string t_sql = "INSERT INTO ct VALUES (NULL, -1)";
    for (int i = 0; i < 400; ++i) {
      t_sql += ", (0, " + std::to_string(i) + ")";
    }
    for (int i = 100; i < 150; ++i) {
      t_sql += ", (" + std::to_string(i) + ", " + std::to_string(i) + ")";
    }
    Exec(t_sql);
  }
  {
    std::string s_sql = "INSERT INTO cs VALUES (NULL, 0, -1), (0, NULL, -1)";
    // 400 dead-end left-hub rows + 1 live left-hub row (a=0, b=100)
    for (int i = 0; i < 400; ++i) {
      s_sql += ", (0, " + std::to_string(5000 + i) + ", 1)";
    }
    s_sql += ", (0, 100, 7)";
    // 400 dead-end right-hub rows + 1 live right-hub row (a=100, b=0)
    for (int i = 0; i < 400; ++i) {
      s_sql += ", (" + std::to_string(6000 + i) + ", 0, 2)";
    }
    s_sql += ", (100, 0, 9)";
    // 50 light 1:1 rows
    for (int i = 100; i < 150; ++i) {
      s_sql += ", (" + std::to_string(i) + ", " + std::to_string(i) + ", 3)";
    }
    Exec(s_sql);
  }

  const std::string sql =
      "SELECT cr.a, cs.b, cr.rv, cs.sv, ct.tv "
      "FROM cr JOIN cs ON cr.a = cs.a "
      "JOIN ct ON cs.b = ct.b "
      "ORDER BY cr.a, cs.b, cr.rv, ct.tv";

  // Default must be OFF (opt-in via TINYLAMB_ENABLE_PER_SPLIT_PLAN=1) so
  // 3-way chain joins do not bypass the default OOC pipeline path.
  {
    const ScopedEnvVar unset_sj_enable("TINYLAMB_ENABLE_SPLIT_JOIN", nullptr);
    const ScopedEnvVar unset_sj_disable("TINYLAMB_DISABLE_SPLIT_JOIN", nullptr);
    const ScopedEnvVar unset_enable("TINYLAMB_ENABLE_PER_SPLIT_PLAN", nullptr);
    const ScopedEnvVar unset_disable("TINYLAMB_DISABLE_PER_SPLIT_PLAN",
                                     nullptr);
    relational_detail::ResetLastSplitJoinStats();
    const auto default_rows = QueryRows(sql);
    EXPECT_EQ(relational_detail::LastSplitJoinStats().chain_joins_executed, 0U);
    EXPECT_EQ(default_rows.size(), 850U);
  }

  // Warmup both paths once.
  {
    const ScopedEnvVar enable_sj("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    const ScopedEnvVar enable("TINYLAMB_ENABLE_PER_SPLIT_PLAN", "1");
    (void)QueryRows(sql);
  }
  {
    const ScopedEnvVar enable_sj("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    const ScopedEnvVar disable("TINYLAMB_DISABLE_PER_SPLIT_PLAN", "1");
    (void)QueryRows(sql);
  }

  std::vector<Row> per_split_rows;
  relational_detail::SplitJoinStats stats;
  std::chrono::steady_clock::time_point t0;
  std::chrono::steady_clock::time_point t1;
  {
    const ScopedEnvVar enable_sj("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    const ScopedEnvVar enable("TINYLAMB_ENABLE_PER_SPLIT_PLAN", "1");
    relational_detail::ResetLastSplitJoinStats();
    t0 = std::chrono::steady_clock::now();
    per_split_rows = QueryRows(sql);
    t1 = std::chrono::steady_clock::now();
    stats = relational_detail::LastSplitJoinStats();
  }

  EXPECT_EQ(stats.chain_joins_executed, 1U);
  EXPECT_EQ(stats.per_split_plans_executed, 2U);
  EXPECT_GT(stats.split_plan_left_first_rows, 0U);
  EXPECT_GT(stats.split_plan_right_first_rows, 0U);

  std::vector<Row> mono_rows;
  std::chrono::steady_clock::time_point t2;
  std::chrono::steady_clock::time_point t3;
  {
    const ScopedEnvVar enable_sj("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    const ScopedEnvVar enable("TINYLAMB_ENABLE_PER_SPLIT_PLAN", "1");
    const ScopedEnvVar disable("TINYLAMB_DISABLE_PER_SPLIT_PLAN", "1");
    t2 = std::chrono::steady_clock::now();
    mono_rows = QueryRows(sql);
    t3 = std::chrono::steady_clock::now();
  }

  const double per_split_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double mono_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count();
  std::cout << "[Per-Split Chain Microbench 400x400 symmetric skew] PerSplit="
            << per_split_ms << "ms vs Monolithic=" << mono_ms << "ms ("
            << (mono_ms / std::max(0.001, per_split_ms)) << "x speedup)\n";

  ASSERT_EQ(per_split_rows.size(), mono_rows.size());
  // 400 (a=0,b=100) + 400 (a=100,b=0) + 50 light = 850 rows
  EXPECT_EQ(per_split_rows.size(), 850U);
  for (size_t i = 0; i < per_split_rows.size(); ++i) {
    EXPECT_EQ(per_split_rows[i], mono_rows[i]) << "Mismatch at row " << i;
  }
}

TEST_F(SplitJoinTest,
       CyclicTriangleDoesNotMisjoinSignedNegativeWithUnsignedMax) {
  Exec("CREATE TABLE rs (a BIGINT, b BIGINT)");
  Exec("CREATE TABLE ss (b UINT64, c BIGINT)");
  Exec("CREATE TABLE ts (c BIGINT, a BIGINT)");

  // INT64(-1) and UINT64(18446744073709551615) share bit pattern 0xFFFF...FFFF
  // and must NEVER match on rs.b = ss.b; positive 42 must match cleanly.
  Exec("INSERT INTO rs VALUES (1, -1), (2, 42)");
  Exec(
      "INSERT INTO ss VALUES (CAST(18446744073709551615 AS UINT64), 10), "
      "(CAST(42 AS UINT64), 20)");
  Exec("INSERT INTO ts VALUES (10, 1), (20, 2)");

  const std::string sql =
      "SELECT rs.a, ts.c "
      "FROM rs JOIN ss ON rs.b = ss.b "
      "JOIN ts ON ss.c = ts.c AND ts.a = rs.a "
      "ORDER BY rs.a";

  std::vector<Row> split_rows;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    relational_detail::ResetLastSplitJoinStats();
    split_rows = QueryRows(sql);
  }
  EXPECT_EQ(relational_detail::LastSplitJoinStats().triangles_executed, 0U);

  std::vector<Row> baseline_rows;
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    const ScopedEnvVar disable("TINYLAMB_DISABLE_SPLIT_JOIN", "1");
    baseline_rows = QueryRows(sql);
  }

  ASSERT_EQ(split_rows.size(), 1U);
  EXPECT_EQ(split_rows, baseline_rows);
  EXPECT_EQ(split_rows[0], Row({Value(int64_t{2}), Value(int64_t{20})}));
}

TEST_F(SplitJoinTest,
       CyclicTriangleAndCorrelatedExistsReleaseQueryMemoryUnderTightBudget) {
  Exec("CREATE TABLE r (a BIGINT, b BIGINT)");
  Exec("CREATE TABLE s (b BIGINT, c BIGINT)");
  Exec("CREATE TABLE t (c BIGINT, a BIGINT)");
  {
    std::string r_sql = "INSERT INTO r VALUES (0, 0)";
    std::string s_sql = "INSERT INTO s VALUES (0, 0)";
    std::string t_sql = "INSERT INTO t VALUES (0, 0)";
    for (int i = 1; i < 64; ++i) {
      r_sql += ", (" + std::to_string(i) + ", " + std::to_string(i) + ")";
      s_sql += ", (" + std::to_string(i) + ", " + std::to_string(i) + ")";
      t_sql += ", (" + std::to_string(i) + ", " + std::to_string(i) + ")";
    }
    Exec(r_sql);
    Exec(s_sql);
    Exec(t_sql);
  }

  QueryMemoryBudget& budget = QueryMemoryBudget::Global();
  const size_t prev_limit = budget.Limit();
  const size_t baseline_used = budget.Used();
  struct RestoreBudget {
    QueryMemoryBudget& b;
    size_t limit;
    ~RestoreBudget() { b.ResetForTest(limit); }
  } restore{.b = budget, .limit = prev_limit};
  budget.ResetForTest(size_t{2} << 10, /*isolate_from_process=*/true);

  const std::string tri_sql =
      "SELECT r.a FROM r JOIN s ON r.b = s.b "
      "JOIN t ON s.c = t.c AND t.a = r.a ORDER BY r.a";
  {
    const ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", "1");
    TransactionContext ctx = db_->BeginContext();
    auto res = engine_->Execute(ctx, tri_sql);
    if (res.HasValue()) {
      (void)res.Value().Collect();
      const Status st = res.Value().GetStatus();
      EXPECT_TRUE(st == Status::kSuccess ||
                  st.GetCode() == StatusCode::kMemoryLimitExceeded)
          << st;
    }
    EXPECT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(budget.Used(), baseline_used);

  budget.ResetForTest(size_t{256} << 10, /*isolate_from_process=*/true);
  const auto exists_rows = QueryRows(
      "SELECT COUNT(*) FROM r "
      "WHERE EXISTS (SELECT 1 FROM s WHERE s.b = r.b AND s.c >= 0)");

  ASSERT_EQ(exists_rows.size(), 1U);
  EXPECT_EQ(exists_rows[0][0], Value(int64_t{64}));
  EXPECT_EQ(budget.Used(), baseline_used);
}

TEST_F(SplitJoinTest, OptInEnvGateDefaultsOffAndHonorsDisable) {
  ScopedEnvVar enable("TINYLAMB_ENABLE_SPLIT_JOIN", nullptr);
  ScopedEnvVar disable("TINYLAMB_DISABLE_SPLIT_JOIN", nullptr);

  EXPECT_FALSE(relational_detail::IsSplitJoinEnabled());

  for (const char* truthy : {"1", "true", "on"}) {
    enable.Set(truthy);
    EXPECT_TRUE(relational_detail::IsSplitJoinEnabled()) << truthy;
  }
  for (const char* falsy : {"", "0", "false", "FALSE", "off", "OFF"}) {
    enable.Set(falsy);
    EXPECT_FALSE(relational_detail::IsSplitJoinEnabled()) << falsy;
  }
  enable.Set("1");
  disable.Set("1");
  EXPECT_FALSE(relational_detail::IsSplitJoinEnabled());
  disable.Set("0");
  EXPECT_TRUE(relational_detail::IsSplitJoinEnabled());
  disable.Set("false");
  EXPECT_TRUE(relational_detail::IsSplitJoinEnabled());
}

}  // namespace
}  // namespace tinylamb
