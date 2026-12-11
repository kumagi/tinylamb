/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// BTW 2025: "Improving Unnesting of Complex Queries" (Thomas Neumann)
// Tests and microbenchmark for generalized correlated subquery unnesting:
// - Correlated aggregates / scalars with non-equality residual outer predicates
// - Correlated subqueries referencing outer columns in SELECT/HAVING
// - Correlated subqueries over uncorrelated derived tables / UNION ALL

#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::vector<Row> RunSql(Database& db, TransactionContext& ctx,
                        const std::string& sql) {
  SqlEngine engine(db);
  StatusOr<QueryResult> result = engine.Execute(ctx, sql);
  if (!result.HasValue()) {
    throw std::runtime_error(engine.LastError());
  }
  std::vector<Row> rows;
  QueryResult drained = result.MoveValue();
  Row row;
  while (drained.Next(&row)) {
    rows.push_back(row);
    row = Row();
  }
  if (drained.GetStatus() != Status::kSuccess) {
    throw std::runtime_error(drained.GetStatus().GetMessage());
  }
  return rows;
}

struct ScopedUnnestToggle {
  explicit ScopedUnnestToggle(bool disable) {
    if (disable) {
      setenv("TINYLAMB_DISABLE_GENERALIZED_UNNEST", "1", 1);
    } else {
      unsetenv("TINYLAMB_DISABLE_GENERALIZED_UNNEST");
    }
  }
  ~ScopedUnnestToggle() { unsetenv("TINYLAMB_DISABLE_GENERALIZED_UNNEST"); }
};

class GeneralizedUnnestTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "GoogleSQL frontend unavailable";
    }
    db_ = Database::Create("generalized_unnest_test-" + RandomString())
              .MoveValue();
    ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  }
  void TearDown() override {
    ctx_.reset();
    if (db_ != nullptr) {
      db_->DeleteAll();
    }
    db_.reset();
  }
  std::unique_ptr<Database> db_;
  std::unique_ptr<TransactionContext> ctx_;
};

TEST_F(GeneralizedUnnestTest, ParityResidualPredicatesNullsAndDerivedUnion) {
  RunSql(*db_, *ctx_,
         "CREATE TABLE outer_t(id INT64, grp INT64, thresh INT64, bonus INT64)");
  RunSql(*db_, *ctx_, "CREATE TABLE inner_a(grp INT64, val INT64)");
  RunSql(*db_, *ctx_, "CREATE TABLE inner_b(grp INT64, val INT64)");

  RunSql(*db_, *ctx_,
         "INSERT INTO outer_t VALUES "
         "(1, 10, 5, 100), (2, 10, 50, 200), (3, 20, 0, 300), "
         "(4, 30, 10, 400), (5, NULL, 5, 500), (6, 10, NULL, 600)");
  RunSql(*db_, *ctx_,
         "INSERT INTO inner_a VALUES "
         "(10, 3), (10, 10), (10, 20), (20, 5), (20, NULL), (NULL, 99)");
  RunSql(*db_, *ctx_, "INSERT INTO inner_b VALUES (10, 25), (30, 15)");

  const std::vector<std::string> queries = {
      // 1. Correlated COUNT(*) and SUM with non-equality residual outer predicate
      "SELECT o.id, "
      "(SELECT COUNT(*) FROM inner_a i WHERE i.grp = o.grp AND i.val > o.thresh), "
      "(SELECT SUM(i.val) FROM inner_a i WHERE i.grp = o.grp AND i.val > o.thresh) "
      "FROM outer_t o ORDER BY o.id",

      // 2. Correlated aggregate referencing outer column in SELECT + HAVING
      "SELECT o.id, "
      "(SELECT MAX(i.val) + o.bonus FROM inner_a i WHERE i.grp = o.grp "
      " HAVING COUNT(*) >= 1) "
      "FROM outer_t o ORDER BY o.id",

      // 3. Correlated subquery over uncorrelated derived UNION ALL table
      "SELECT o.id, "
      "(SELECT SUM(d.val) FROM (SELECT grp, val FROM inner_a UNION ALL "
      "                         SELECT grp, val FROM inner_b) d "
      " WHERE d.grp = o.grp AND d.val > o.thresh) "
      "FROM outer_t o ORDER BY o.id",
  };

  for (const std::string& sql : queries) {
    SCOPED_TRACE(sql);
    std::vector<Row> baseline;
    std::vector<Row> unnested;
    {
      ScopedUnnestToggle off(/*disable=*/true);
      baseline = RunSql(*db_, *ctx_, sql);
    }
    {
      ScopedUnnestToggle on(/*disable=*/false);
      unnested = RunSql(*db_, *ctx_, sql);
    }
    EXPECT_EQ(unnested, baseline);
  }
}

TEST_F(GeneralizedUnnestTest, MicrobenchmarkResidualAggregateAndDerived) {
  RunSql(*db_, *ctx_,
         "CREATE TABLE bench_outer(id INT64, k INT64, thresh INT64)");
  RunSql(*db_, *ctx_, "CREATE TABLE bench_inner(k INT64, val INT64)");

  // 400 outer rows x 4,000 inner rows (10 inner rows per key).
  // Baseline O(|Outer| * |Inner|) scans 1.6M rows; generalized unnesting
  // indexes inner once (4k rows) and probes 10-row buckets (4k rows total).
  {
    std::string sql = "INSERT INTO bench_outer VALUES ";
    for (int i = 0; i < 400; ++i) {
      if (i > 0) sql += ',';
      sql += '(' + std::to_string(i) + ',' + std::to_string(i % 200) + ',' +
             std::to_string((i % 10) * 10) + ')';
    }
    RunSql(*db_, *ctx_, sql);
  }
  for (int batch = 0; batch < 8; ++batch) {
    std::string sql = "INSERT INTO bench_inner VALUES ";
    for (int j = 0; j < 500; ++j) {
      const int idx = batch * 500 + j;
      if (j > 0) sql += ',';
      sql += '(' + std::to_string(idx % 200) + ',' +
             std::to_string((idx * 17) % 100) + ')';
    }
    RunSql(*db_, *ctx_, sql);
  }

  const std::string q_residual =
      "SELECT SUM(cnt) FROM ("
      "  SELECT (SELECT COUNT(*) FROM bench_inner i "
      "          WHERE i.k = o.k AND i.val > o.thresh) AS cnt "
      "  FROM bench_outer o"
      ")";

  const std::string q_derived =
      "SELECT SUM(s) FROM ("
      "  SELECT (SELECT SUM(d.val) FROM "
      "            (SELECT k, val FROM bench_inner WHERE val >= 20) d "
      "          WHERE d.k = o.k) AS s "
      "  FROM bench_outer o"
      ")";

  auto bench = [&](const char* label, const std::string& sql) {
    std::vector<Row> base_rows;
    std::vector<Row> opt_rows;
    double base_ms = 0.0;
    double opt_ms = 0.0;
    {
      ScopedUnnestToggle off(/*disable=*/true);
      const auto t0 = std::chrono::steady_clock::now();
      base_rows = RunSql(*db_, *ctx_, sql);
      const auto t1 = std::chrono::steady_clock::now();
      base_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    }
    {
      ScopedUnnestToggle on(/*disable=*/false);
      const auto t0 = std::chrono::steady_clock::now();
      opt_rows = RunSql(*db_, *ctx_, sql);
      const auto t1 = std::chrono::steady_clock::now();
      opt_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    }
    ASSERT_EQ(opt_rows, base_rows);
    std::cout << "[BENCH GeneralizedUnnest " << label
              << "] baseline=" << base_ms << " ms, unnested=" << opt_ms
              << " ms, speedup=" << (base_ms / opt_ms) << "x\n";
    EXPECT_LT(opt_ms, base_ms);
  };

  bench("ResidualAgg", q_residual);
  bench("DerivedTable", q_derived);
}

}  // namespace
}  // namespace tinylamb
