/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <cstdlib>
#include <future>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/named_expression.hpp"
#include "expression/statement.hpp"
#include "plan/cascades.hpp"
#include "plan/full_scan_plan.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/grouped_pipeline_lowering.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

class EnvVarGuard {
 public:
  EnvVarGuard(const char* name, const char* value) : name_(name) {
    const char* prev = ::tinylamb::platform::GetEnv(name);
    if (prev != nullptr) {
      had_prev_ = true;
      prev_ = prev;
    }
    if (value != nullptr) {
      ::tinylamb::platform::SetEnv(name_, value, 1);
    } else {
      ::tinylamb::platform::UnsetEnv(name_);
    }
  }
  EnvVarGuard(const EnvVarGuard&) = delete;
  EnvVarGuard& operator=(const EnvVarGuard&) = delete;
  EnvVarGuard(EnvVarGuard&&) = delete;
  EnvVarGuard& operator=(EnvVarGuard&&) = delete;
  ~EnvVarGuard() {
    if (had_prev_) {
      ::tinylamb::platform::SetEnv(name_, prev_.c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv(name_);
    }
  }

 private:
  const char* name_;
  bool had_prev_{false};
  std::string prev_;
};

struct OocKnobsResetGuard {
  OocKnobsResetGuard() = default;
  OocKnobsResetGuard(const OocKnobsResetGuard&) = delete;
  OocKnobsResetGuard& operator=(const OocKnobsResetGuard&) = delete;
  OocKnobsResetGuard(OocKnobsResetGuard&&) = delete;
  OocKnobsResetGuard& operator=(OocKnobsResetGuard&&) = delete;
  ~OocKnobsResetGuard() {
    ProcessMemoryBudget::Global().ResetTestKnobs();
    ProcessMemoryBudget::Global().ResetForTest(0);
  }
};

std::string SerializeRow(const Row& row) {
  std::ostringstream oss;
  for (size_t i = 0; i < row.Count(); ++i) {
    if (i > 0) {
      oss << '|';
    }
    const Value& v = row[i];
    if (v.IsNull()) {
      oss << "NULL";
    } else if (v.type == ValueType::kVarChar) {
      oss << std::string_view(v.value.varchar_value.data(),
                              v.value.varchar_value.size());
    } else {
      oss << v.AsString();
    }
  }
  return oss.str();
}

std::vector<std::string> SortedLines(const std::vector<Row>& rows) {
  std::vector<std::string> lines;
  lines.reserve(rows.size());
  for (const Row& r : rows) {
    lines.push_back(SerializeRow(r));
  }
  std::sort(lines.begin(), lines.end());
  return lines;
}

class PipelineP3aSqlTest : public ::testing::Test {
 public:
  void ExecDdlOrInsert(std::string_view sql) { (void)MustRun(sql); }

 protected:
  void SetUp() override {
    auto created = Database::Create("pipe_p3a_sql-" + RandomString());
    ASSERT_TRUE(created.HasValue()) << created.GetStatus();
    db_ = created.MoveValue();
    engine_ = std::make_unique<SqlEngine>(*db_);
  }

  StatusOr<std::vector<Row>> Run(std::string_view sql) {
    auto ctx = db_->BeginContext();
    ASSIGN_OR_RETURN(QueryResult, res, engine_->Execute(ctx, sql));
    std::vector<Row> rows = res.Collect();
    RETURN_IF_FAIL(res.GetStatus());
    RETURN_IF_FAIL(ctx.PreCommit());
    return rows;
  }

  std::vector<Row> MustRun(std::string_view sql) {
    auto res = Run(sql);
    EXPECT_TRUE(res.HasValue()) << sql << " failed: " << res.GetStatus() << " ("
                                << engine_->LastError() << ")";
    return res.HasValue() ? res.MoveValue() : std::vector<Row>{};
  }

  std::string ExplainText(std::string_view sql) {
    std::vector<Row> rows = MustRun(sql);
    std::string joined;
    for (size_t i = 0; i < rows.size(); ++i) {
      if (i > 0) {
        joined.push_back('\n');
      }
      joined += SerializeRow(rows[i]);
    }
    return joined;
  }

  std::shared_ptr<Database> db_;
  std::unique_ptr<SqlEngine> engine_;
};

void PopulateJoinAggDataset(PipelineP3aSqlTest* t, size_t fact_rows,
                            size_t dim_rows) {
  t->ExecDdlOrInsert(
      "CREATE TABLE dim (d_id INT64 PRIMARY KEY, region INT64, d_pad "
      "VARCHAR);");
  t->ExecDdlOrInsert(
      "CREATE TABLE fact (f_id INT64 PRIMARY KEY, f_key INT64, amount "
      "INT64, f_pad VARCHAR);");

  const std::string pad(120, 'P');
  {
    std::string sql = "INSERT INTO dim VALUES ";
    for (size_t i = 0; i < dim_rows; ++i) {
      if (i > 0) {
        sql += ',';
      }
      sql += "(" + std::to_string(i + 1) + "," + std::to_string((i % 7) + 1) +
             ",'" + pad + "')";
    }
    t->ExecDdlOrInsert(sql);
  }
  constexpr size_t kChunk = 500;
  for (size_t start = 0; start < fact_rows; start += kChunk) {
    const size_t end = std::min(fact_rows, start + kChunk);
    std::string sql = "INSERT INTO fact VALUES ";
    for (size_t i = start; i < end; ++i) {
      if (i > start) {
        sql += ',';
      }
      // Heavy skew: 50% join key = 1, rest distributed across dim_rows and a
      // few unmatched keys (`dim_rows + 5`).
      const size_t fk = (i % 2 == 0) ? 1 : ((i % (dim_rows + 3)) + 1);
      const size_t amt = (i % 31) + 1;
      sql += "(" + std::to_string(i + 1) + "," + std::to_string(fk) + "," +
             std::to_string(amt) + ",'" + pad + "')";
    }
    t->ExecDdlOrInsert(sql);
  }
}

TEST_F(PipelineP3aSqlTest, GroupedMinMaxPoisonsNanLikeCanonical) {
  // GoogleSQL: any NaN in the group makes MIN/MAX NaN. The typed partitioned
  // aggregate used to keep only the stored extreme, so MAX silently returned
  // a finite value for a group containing NaN.
  ExecDdlOrInsert("CREATE TABLE g_nan (g INT64, f FLOAT64);");
  ExecDdlOrInsert(
      "INSERT INTO g_nan VALUES "
      "(1, 1.5), (1, CAST('NaN' AS FLOAT64)), (1, -2.5), "
      "(2, 3.0), (2, 4.0)");
  const auto rows =
      MustRun("SELECT g, MIN(f), MAX(f) FROM g_nan GROUP BY g ORDER BY g");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  ASSERT_TRUE(std::isnan(rows[0][1].value.double_value)) << rows[0][1];
  ASSERT_TRUE(std::isnan(rows[0][2].value.double_value)) << rows[0][2];
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows[1][1], Value(3.0));
  EXPECT_EQ(rows[1][2], Value(4.0));
}

TEST_F(PipelineP3aSqlTest, GroupedDistinctOrderByMatchesRelationalLane) {
  // DISTINCT + ORDER BY on the grouped OOC lane picked a different survivor
  // representative for groups sharing the visible prefix than the relational
  // lane's first-occurrence fold (the hidden order payload of the survivor
  // decides the final sort position), inverting the row order between lanes.
  // The combination now delegates to the relational path.
  ExecDdlOrInsert("CREATE TABLE gd (k INT64, v INT64);");
  ExecDdlOrInsert(
      "INSERT INTO gd VALUES (2, 30), (2, 10), (1, 5), (1, 20), (3, 7)");
  const auto rows =
      MustRun("SELECT DISTINCT k FROM gd GROUP BY k, v ORDER BY SUM(v) DESC");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{2}));
  EXPECT_EQ(rows[1][0], Value(int64_t{1}));
  EXPECT_EQ(rows[2][0], Value(int64_t{3}));
}

TEST_F(PipelineP3aSqlTest, G3AndG4ParityUnderSpillAndNormalVsLegacy) {
  OocKnobsResetGuard reset_knobs;
  PopulateJoinAggDataset(this, /*fact_rows=*/2500, /*dim_rows=*/400);

  const std::vector<std::string> order_sensitive_queries = {
      // Join + GroupBy + Having + OrderBy + Limit (Top-N)
      "SELECT d.region, COUNT(*) AS cnt, SUM(f.amount) AS total_amt "
      "FROM fact f JOIN dim d ON f.f_key = d.d_id "
      "GROUP BY d.region HAVING COUNT(*) >= 10 "
      "ORDER BY total_amt DESC, d.region ASC LIMIT 5;",
      // Single-table ORDER BY + OFFSET + LIMIT
      "SELECT f_id, f_key, amount FROM fact WHERE amount >= 5 "
      "ORDER BY f_key ASC, amount DESC, f_id ASC LIMIT 40 OFFSET 25;",
      // Single-table GROUP BY + HAVING + ORDER BY
      "SELECT f_key, COUNT(*) AS c, MIN(amount) AS mn, MAX(amount) AS mx, "
      "SUM(amount) AS sm FROM fact GROUP BY f_key HAVING SUM(amount) > 20 "
      "ORDER BY sm DESC, f_key ASC LIMIT 20;",
      // Scalar aggregate
      "SELECT COUNT(*), SUM(amount), MIN(f_key), MAX(f_id) FROM fact;",
      // COUNT(DISTINCT) with heavy skew + ORDER BY
      "SELECT f_key, COUNT(DISTINCT amount) AS ucnt FROM fact "
      "GROUP BY f_key ORDER BY f_key ASC LIMIT 15;",
  };

  const std::vector<std::string> unordered_queries = {
      // Inner join with skewed key
      "SELECT f.f_id, d.d_id, f.amount FROM fact f JOIN dim d "
      "ON f.f_key = d.d_id WHERE f.f_id <= 300;",
      // Left outer join preserving unmatched fact keys
      "SELECT f.f_id, d.d_id FROM fact f LEFT JOIN dim d ON f.f_key = d.d_id "
      "WHERE f.f_id > 2100;",
      // Right outer join preserving unmatched dim keys
      "SELECT f.f_id, d.d_id FROM fact f RIGHT JOIN dim d ON f.f_key = d.d_id "
      "WHERE d.d_id > 350 OR d.d_id = 2;",
      // Full outer join
      "SELECT f.f_id, d.d_id FROM fact f FULL OUTER JOIN dim d "
      "ON f.f_key = d.d_id WHERE f.f_key IS NULL OR d.d_id >= 390;",
      // DISTINCT over high-duplicate column
      "SELECT DISTINCT f_key, amount FROM fact;",
  };

  auto capture_all = [&](const char* mode_env, size_t op_budget,
                         bool always_spill) {
    EnvVarGuard mode_guard("TINYLAMB_EXEC_ENGINE", mode_env);
    ProcessMemoryBudget::Global().SetTestOpMemoryBytes(op_budget);
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(always_spill);

    std::pair<std::vector<std::vector<std::string>>,
              std::vector<std::vector<std::string>>>
        out;
    for (const std::string& q : order_sensitive_queries) {
      std::vector<std::string> lines;
      for (const Row& r : MustRun(q)) {
        lines.push_back(SerializeRow(r));
      }
      out.first.push_back(std::move(lines));
    }
    for (const std::string& q : unordered_queries) {
      out.second.push_back(SortedLines(MustRun(q)));
    }
    return out;
  };

  // Baseline: legacy execution engine.
  const auto legacy_res = capture_all("legacy", 0, false);
  // Pipeline default (normal memory budget).
  const auto pipe_normal = capture_all("pipeline", 0, false);
  // G4: Pipeline under strict AlwaysSpill.
  const auto pipe_always_spill = capture_all("pipeline", 64ULL << 10, true);
  // G3: results must match legacy under both a 64 KiB always-spill budget and
  // both match.
  const auto pipe_1mib = capture_all("pipeline", 1ULL << 20, false);

  for (size_t i = 0; i < order_sensitive_queries.size(); ++i) {
    EXPECT_EQ(pipe_normal.first[i], legacy_res.first[i])
        << "ordered normal mismatch on: " << order_sensitive_queries[i];
    EXPECT_EQ(pipe_always_spill.first[i], legacy_res.first[i])
        << "ordered AlwaysSpill mismatch on: " << order_sensitive_queries[i];
    EXPECT_EQ(pipe_1mib.first[i], legacy_res.first[i])
        << "ordered 1MiB mismatch on: " << order_sensitive_queries[i];
  }
  for (size_t i = 0; i < unordered_queries.size(); ++i) {
    EXPECT_EQ(pipe_normal.second[i], legacy_res.second[i])
        << "unordered normal mismatch on: " << unordered_queries[i];
    EXPECT_EQ(pipe_always_spill.second[i], legacy_res.second[i])
        << "unordered AlwaysSpill mismatch on: " << unordered_queries[i];
    EXPECT_EQ(pipe_1mib.second[i], legacy_res.second[i])
        << "unordered 1MiB mismatch on: " << unordered_queries[i];
  }
}

TEST_F(PipelineP3aSqlTest, ExplainAnalyzeShowsPipelineMetricsAndZeroLegacy) {
  OocKnobsResetGuard reset_knobs;
  PopulateJoinAggDataset(this, /*fact_rows=*/1500, /*dim_rows=*/200);
  EnvVarGuard mode_guard("TINYLAMB_EXEC_ENGINE", "pipeline");
  ProcessMemoryBudget::Global().SetTestOpMemoryBytes(32ULL << 10);

  const std::string explain_pipe = ExplainText(
      "EXPLAIN PIPELINE "
      "SELECT d.region, COUNT(*), SUM(f.amount) AS s "
      "FROM fact f JOIN dim d ON f.f_key = d.d_id "
      "GROUP BY d.region ORDER BY s DESC;");
  EXPECT_NE(explain_pipe.find("Stage 0"), std::string::npos) << explain_pipe;
  EXPECT_NE(explain_pipe.find("Pipeline:"), std::string::npos) << explain_pipe;

  const std::string analyze = ExplainText(
      "EXPLAIN ANALYZE "
      "SELECT d.region, COUNT(*), SUM(f.amount) AS s "
      "FROM fact f JOIN dim d ON f.f_key = d.d_id "
      "GROUP BY d.region ORDER BY s DESC;");
  EXPECT_NE(analyze.find("Pipeline:"), std::string::npos) << analyze;
  EXPECT_NE(analyze.find("legacy_source_ms=0"), std::string::npos) << analyze;
  EXPECT_NE(analyze.find("Memory:"), std::string::npos) << analyze;
  EXPECT_NE(analyze.find("OOC:"), std::string::npos) << analyze;
  // With OOC lowering active, the join+group+sort query lowers directly to the
  // multi-stage GroupAgg/Sort pipeline (zero LegacySource fallback) and spills
  // cleanly under the 32 KiB op budget.
  EXPECT_NE(analyze.find("op=reduce"), std::string::npos) << analyze;
  EXPECT_NE(analyze.find("spill_bytes="), std::string::npos) << analyze;
}

TEST_F(PipelineP3aSqlTest, G5TempLimitFaultAndMemoryCoordinatorSharing) {
  OocKnobsResetGuard reset_knobs;
  PopulateJoinAggDataset(this, /*fact_rows=*/1200, /*dim_rows=*/100);
  EnvVarGuard mode_guard("TINYLAMB_EXEC_ENGINE", "pipeline");
  ProcessMemoryBudget::Global().SetTestOpMemoryBytes(16ULL << 10);
  ProcessMemoryBudget::Global().SetTestTempLimitBytes(64ULL << 10);

  // Forced spill over 64 KiB temp limit must cleanly fail with kNoSpace!
  const auto res =
      Run("SELECT f_id, f_pad FROM fact ORDER BY f_key DESC, f_id ASC;");
  ASSERT_FALSE(res.HasValue());
  EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kNoSpace);

  // Clearing the temp limit lets a subsequent query succeed; spill/grant
  // leak-freedom of the failed query is not asserted by this check.
  ProcessMemoryBudget::Global().SetTestTempLimitBytes(0);
  const auto ok =
      Run("SELECT COUNT(*) FROM fact f JOIN dim d ON f.f_key = d.d_id;");
  ASSERT_TRUE(ok.HasValue()) << ok.GetStatus();
  EXPECT_EQ(ok.Value().size(), 1U);
  EXPECT_GT(ok.Value()[0][0].AsInt64(), 1000);

  // Verify G5 QueryMemoryCoordinator elastic admission & kMemoryLimitExceeded
  // on exhaustion cleanly propagates through SQL execution.
  ProcessMemoryBudget& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(/*limit_bytes=*/2ULL << 20, /*storage_limit_bytes=*/0,
                      /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  const size_t qmax = budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  ASSERT_GT(qmax, 64ULL << 10);
  // Fill the query pool with in-use credit so less than the 64 KiB blocking
  // minimum remains; MB-1 synchronously reclaims unconsumed grant credit.
  std::vector<QueryMemoryGrant> held_grants;
  while (true) {
    const size_t avail = budget.Available();
    const size_t chunk = std::min<size_t>(avail, qmax / 2);
    if (chunk < (16ULL << 10)) {
      break;
    }
    auto g = QueryMemoryCoordinator::Global().AcquireGrant(
        chunk, 16ULL << 10, /*wait_timeout_ms=*/0);
    if (!g.HasValue()) {
      break;
    }
    ASSERT_TRUE(g.Value().TryConsume(g.Value().GrantedBytes()));
    held_grants.push_back(std::move(g.Value()));
  }
  ASSERT_FALSE(held_grants.empty());
  // Exhausted query pool must fail end-to-end SQL with kMemoryLimitExceeded
  // (mapped to PG SQLSTATE 53200).
  EnvVarGuard wait_guard("TINYLAMB_GRANT_WAIT_TIMEOUT_MS", "10");
  const auto oom_sql =
      Run("SELECT f_id FROM fact ORDER BY f_key DESC, f_id ASC;");
  ASSERT_FALSE(oom_sql.HasValue());
  EXPECT_EQ(oom_sql.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  // Verify DOP scaling responds to tight operator budget.
  EXPECT_EQ(QueryMemoryGrant::ComputeEffectiveDop(8, 1ULL << 20, 512ULL << 10),
            2U);
  for (auto& g : held_grants) {
    g.ReleaseConsumed(g.UsedBytes());
  }
  held_grants.clear();
  const auto ok_after =
      Run("SELECT f_id FROM fact ORDER BY f_key DESC, f_id ASC LIMIT 3;");
  ASSERT_TRUE(ok_after.HasValue()) << ok_after.GetStatus();
  EXPECT_EQ(ok_after.Value().size(), 3U);
}

TEST_F(PipelineP3aSqlTest, G7ConcurrentSpillingSqlQueriesStayIsolated) {
  OocKnobsResetGuard reset_knobs;
  PopulateJoinAggDataset(this, /*fact_rows=*/1500, /*dim_rows=*/150);
  EnvVarGuard mode_guard("TINYLAMB_EXEC_ENGINE", "pipeline");
  ProcessMemoryBudget::Global().SetTestOpMemoryBytes(32ULL << 10);

  const std::string sql =
      "SELECT d.region, COUNT(*) AS cnt, SUM(f.amount) AS total_amt "
      "FROM fact f JOIN dim d ON f.f_key = d.d_id "
      "GROUP BY d.region ORDER BY total_amt DESC, d.region ASC;";
  const std::vector<Row> expected = MustRun(sql);
  ASSERT_FALSE(expected.empty());

  constexpr int kThreads = 4;
  std::vector<std::future<StatusOr<std::vector<Row>>>> futures;
  futures.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    futures.push_back(
        std::async(std::launch::async, [&]() -> StatusOr<std::vector<Row>> {
          SqlEngine local_engine(*db_);
          auto ctx = db_->BeginContext();
          ASSIGN_OR_RETURN(QueryResult, res, local_engine.Execute(ctx, sql));
          std::vector<Row> rows = res.Collect();
          RETURN_IF_FAIL(res.GetStatus());
          RETURN_IF_FAIL(ctx.PreCommit());
          return rows;
        }));
  }

  for (auto& fut : futures) {
    auto r = fut.get();
    ASSERT_TRUE(r.HasValue()) << r.GetStatus();
    EXPECT_EQ(SortedLines(r.Value()), SortedLines(expected));
  }
}

// sql_oracle_fuzzer under TINYLAMB_ALWAYS_SPILL: the optimizer serves
// `SELECT DISTINCT a ... ORDER BY a` with a HashDistinct over an ordered
// IndexOnlyScan and no Sort, trusting the distinct to keep its input order.
// The spilled distinct partitioned by hash and returned [-2];[NULL];[0]...
TEST_F(PipelineP3aSqlTest, SpilledDistinctKeepsTheOrderTheOptimizerRelies) {
  ExecDdlOrInsert(
      "CREATE TABLE t (u INT64, a INT64, flag BOOL, s VARCHAR(8));");
  ExecDdlOrInsert(
      "INSERT INTO t VALUES (0, 3, NULL, ''), (1, NULL, FALSE, ''), "
      "(2, 2, FALSE, ''), (3, 3, TRUE, 'a'), (4, 1, NULL, ''), "
      "(5, 0, NULL, ''), (6, -2, FALSE, 'a');");
  ExecDdlOrInsert("CREATE INDEX t_af ON t (a, flag);");
  const std::string sql = "SELECT DISTINCT a FROM t ORDER BY a;";
  const auto run = [&]() {
    std::vector<std::string> lines;
    for (const Row& r : MustRun(sql)) {
      lines.push_back(SerializeRow(r));
    }
    return lines;
  };
  const std::vector<std::string> normal = run();
  ASSERT_EQ(normal.size(), 6U);
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  const std::vector<std::string> spilled = run();
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(false);
  EXPECT_EQ(spilled, normal);
}

TEST_F(PipelineP3aSqlTest, ArrayOfStructWithNullFieldsMatchesResidentAndSpill) {
  OocKnobsResetGuard reset_knobs;
  ExecDdlOrInsert(
      "CREATE TABLE t_as (id INT64, a ARRAY<STRUCT<x INT64, y INT64>>);");
  ExecDdlOrInsert(
      "INSERT INTO t_as VALUES "
      "(1, [STRUCT(1 AS x, 2 AS y)]), "
      "(2, [STRUCT(CAST(NULL AS INT64) AS x, 2 AS y)]), "
      "(3, [STRUCT(CAST(NULL AS INT64) AS x, CAST(NULL AS INT64) AS y)]), "
      "(4, ARRAY<STRUCT<x INT64, y INT64>>[]);");
  ExecDdlOrInsert(
      "CREATE TABLE t_nan (id INT64, a ARRAY<STRUCT<f FLOAT64, x INT64>>);");
  ExecDdlOrInsert(
      "INSERT INTO t_nan VALUES "
      "(1, [STRUCT(CAST('NaN' AS FLOAT64) AS f, CAST(NULL AS INT64) AS x)]);");
  ExecDdlOrInsert(
      "CREATE TABLE t_nest "
      "(id INT64, a ARRAY<STRUCT<x INT64, s STRUCT<k INT64>>>);");
  ExecDdlOrInsert(
      "INSERT INTO t_nest VALUES "
      "(1, [STRUCT(CAST(NULL AS INT64) AS x, "
      "STRUCT(CAST(NULL AS INT64) AS k) AS s)]);");
  ExecDdlOrInsert(
      "CREATE TABLE t_col "
      "(id INT64, a ARRAY<STRUCT<x INT64, c STRING COLLATE 'und:ci'>>);");
  ExecDdlOrInsert(
      "INSERT INTO t_col VALUES "
      "(1, [STRUCT(CAST(NULL AS INT64) AS x, 'a' AS c)]);");

  const auto expect_err = [&](std::string_view sql) {
    TransactionContext ctx = db_->BeginReadOnlyContext();
    SqlEngine engine(*db_);
    auto res = engine.Execute(ctx, sql);
    if (res.HasValue()) {
      (void)res.Value().Collect();
      EXPECT_NE(res.Value().GetStatus(), Status::kSuccess) << sql;
    }
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  };

  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill ? "spill" : "resident");
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(spill);
    for (const std::string_view lit :
         {"[STRUCT(CAST(NULL AS INT64) AS x, 2 AS y)]", "[STRUCT(NULL, 2)]"}) {
      SCOPED_TRACE(std::string(lit));
      const std::string l(lit);

      const auto pred = MustRun(
          "SELECT id, a = " + l + ", a != " + l + ", a IS NOT DISTINCT FROM " +
          l + ", a IS DISTINCT FROM " + l + " FROM t_as ORDER BY id;");
      ASSERT_EQ(pred.size(), 4U);
      EXPECT_TRUE(pred[0][1].IsNull());
      EXPECT_TRUE(pred[0][2].IsNull());
      EXPECT_EQ(pred[0][3], Value(int64_t{0}));
      EXPECT_EQ(pred[0][4], Value(int64_t{1}));
      EXPECT_TRUE(pred[1][1].IsNull());
      EXPECT_TRUE(pred[1][2].IsNull());
      EXPECT_EQ(pred[1][3], Value(int64_t{1}));
      EXPECT_EQ(pred[1][4], Value(int64_t{0}));
      EXPECT_TRUE(pred[2][1].IsNull());
      EXPECT_TRUE(pred[2][2].IsNull());
      EXPECT_EQ(pred[2][3], Value(int64_t{0}));
      EXPECT_EQ(pred[2][4], Value(int64_t{1}));
      EXPECT_EQ(pred[3][1], Value(int64_t{0}));
      EXPECT_EQ(pred[3][2], Value(int64_t{1}));
      EXPECT_EQ(pred[3][3], Value(int64_t{0}));
      EXPECT_EQ(pred[3][4], Value(int64_t{1}));

      EXPECT_EQ(MustRun("SELECT COUNT(*) FROM (SELECT a FROM t_as "
                        "UNION DISTINCT SELECT " +
                        l + " AS a);")[0][0],
                Value(int64_t{4}));
      EXPECT_EQ(MustRun("SELECT COUNT(*) FROM (SELECT DISTINCT a FROM "
                        "(SELECT a FROM t_as UNION ALL SELECT " +
                        l + " AS a));")[0][0],
                Value(int64_t{4}));
      const auto grp = MustRun(
          "SELECT COUNT(*) AS c FROM (SELECT a FROM t_as UNION ALL SELECT " +
          l + " AS a) GROUP BY a ORDER BY c;");
      ASSERT_EQ(grp.size(), 4U);
      EXPECT_EQ(grp[0][0], Value(int64_t{1}));
      EXPECT_EQ(grp[1][0], Value(int64_t{1}));
      EXPECT_EQ(grp[2][0], Value(int64_t{1}));
      EXPECT_EQ(grp[3][0], Value(int64_t{2}));

      const auto j1 = MustRun("SELECT t_as.id FROM t_as JOIN (SELECT " + l +
                              " AS a) r ON t_as.a IS NOT DISTINCT FROM r.a;");
      ASSERT_EQ(j1.size(), 1U);
      EXPECT_EQ(j1[0][0], Value(int64_t{2}));
      const auto j2 = MustRun("SELECT t_as.id FROM (SELECT " + l +
                              " AS a) r JOIN t_as "
                              "ON r.a IS NOT DISTINCT FROM t_as.a;");
      ASSERT_EQ(j2.size(), 1U);
      EXPECT_EQ(j2[0][0], Value(int64_t{2}));
    }

    EXPECT_EQ(MustRun("SELECT COUNT(*) FROM (SELECT a FROM t_as UNION DISTINCT "
                      "SELECT ARRAY<STRUCT<p INT64, q INT64>>[] AS a);")[0][0],
              Value(int64_t{4}));
    EXPECT_EQ(
        MustRun("SELECT a = [STRUCT(CAST('NaN' AS FLOAT64), NULL)], "
                "a IS NOT DISTINCT FROM [STRUCT(CAST('NaN' AS FLOAT64), NULL)] "
                "FROM t_nan;")[0][0],
        Value(int64_t{0}));
    EXPECT_EQ(
        MustRun("SELECT a IS NOT DISTINCT FROM "
                "[STRUCT(CAST('NaN' AS FLOAT64), NULL)] FROM t_nan;")[0][0],
        Value(int64_t{1}));
    EXPECT_EQ(
        MustRun("SELECT COUNT(*) FROM (SELECT a FROM t_nan UNION DISTINCT "
                "SELECT [STRUCT(CAST('NaN' AS FLOAT64), NULL)] AS a);")[0][0],
        Value(int64_t{1}));
    EXPECT_EQ(MustRun("SELECT t_nest.id FROM t_nest JOIN "
                      "(SELECT [STRUCT(NULL, STRUCT(NULL))] AS a) r "
                      "ON t_nest.a IS NOT DISTINCT FROM r.a;")[0][0],
              Value(int64_t{1}));
    EXPECT_EQ(
        MustRun("SELECT [[STRUCT(1, 2)], [STRUCT(NULL, 2)]] "
                "IS NOT DISTINCT FROM "
                "[[STRUCT(1, 2)], [STRUCT(CAST(NULL AS INT64), 2)]];")[0][0],
        Value(int64_t{1}));
    EXPECT_EQ(MustRun("SELECT ARRAY<ARRAY<STRUCT<x INT64, y INT64>>>"
                      "[[STRUCT(NULL, 2)]] IS NOT DISTINCT FROM "
                      "[[STRUCT(NULL, 2)]];")[0][0],
              Value(int64_t{1}));
    EXPECT_EQ(
        MustRun("SELECT a IS NOT DISTINCT FROM "
                "[STRUCT(NULL, COLLATE('A', 'und:ci'))] FROM t_col;")[0][0],
        Value(int64_t{1}));
    expect_err(
        "SELECT a IS NOT DISTINCT FROM "
        "[STRUCT(NULL, COLLATE('A', 'binary'))] FROM t_col;");
    expect_err(
        "SELECT a = [STRUCT(CAST(NULL AS INT64))] FROM t_as "
        "WHERE id = 2;");
    expect_err(
        "SELECT a IS NOT DISTINCT FROM [STRUCT('bad', 2)] FROM t_as "
        "WHERE id = 1;");
  }
}

TEST_F(PipelineP3aSqlTest, DefaultGroupedQueryUsesOocPipelineWithoutLegacy) {
  OocKnobsResetGuard reset_knobs;
  EnvVarGuard exec_guard("TINYLAMB_EXEC_ENGINE", nullptr);
  EnvVarGuard disable_guard("TINYLAMB_DISABLE_GROUPED_PIPELINE", nullptr);
  EnvVarGuard enable_guard("TINYLAMB_ENABLE_GROUPED_PIPELINE", "1");
  PopulateJoinAggDataset(this, /*fact_rows=*/1200, /*dim_rows=*/100);
  const std::vector<std::string> queries = {
      "SELECT f_key, COUNT(*) AS c, SUM(amount) AS sm "
      "FROM fact GROUP BY f_key HAVING SUM(amount) > 20 "
      "ORDER BY sm DESC, f_key ASC LIMIT 15;",
      "SELECT f_key, MIN(amount) AS mn, MAX(amount) AS mx, SUM(amount) AS sm "
      "FROM fact GROUP BY f_key ORDER BY f_key ASC;",
  };
  const auto capture_lines = [&](const std::string& q) {
    std::vector<std::string> lines;
    for (const Row& r : MustRun(q)) {
      lines.push_back(SerializeRow(r));
    }
    return lines;
  };

  for (const std::string& q : queries) {
    const std::string explain_pipe = ExplainText("EXPLAIN PIPELINE " + q);
    const std::string analyze = ExplainText("EXPLAIN ANALYZE " + q);
    const std::vector<std::string> pipe_rows = capture_lines(q);
    std::vector<std::string> legacy_rows;
    {
      EnvVarGuard legacy_guard("TINYLAMB_EXEC_ENGINE", "legacy");
      legacy_rows = capture_lines(q);
    }
    std::vector<std::string> disabled_rows;
    {
      EnvVarGuard disabled_guard("TINYLAMB_DISABLE_GROUPED_PIPELINE", "1");
      disabled_rows = capture_lines(q);
    }

    EXPECT_NE(explain_pipe.find("op=reduce"), std::string::npos)
        << q << "\n"
        << explain_pipe;
    EXPECT_EQ(explain_pipe.find("LegacySource"), std::string::npos)
        << q << "\n"
        << explain_pipe;
    EXPECT_NE(analyze.find("op=reduce"), std::string::npos) << q << "\n"
                                                            << analyze;
    EXPECT_NE(analyze.find("legacy_source_ms=0"), std::string::npos)
        << q << "\n"
        << analyze;
    EXPECT_NE(analyze.find("spill_bytes=0B"), std::string::npos) << q << "\n"
                                                                 << analyze;
    EXPECT_EQ(pipe_rows, legacy_rows) << q;
    EXPECT_EQ(pipe_rows, disabled_rows) << q;
  }

  const std::string explain_topn = ExplainText("EXPLAIN " + queries[0]);
  EXPECT_NE(explain_topn.find("op=reduce"), std::string::npos) << explain_topn;
  EXPECT_NE(explain_topn.find("TopN"), std::string::npos) << explain_topn;
}

TEST_F(PipelineP3aSqlTest,
       SingleTableGroupByPreservesFastPathAndSpillsUnderTightBudget) {
  OocKnobsResetGuard reset_knobs;
  EnvVarGuard exec_guard("TINYLAMB_EXEC_ENGINE", nullptr);
  EnvVarGuard disable_guard("TINYLAMB_DISABLE_GROUPED_PIPELINE", nullptr);
  EnvVarGuard enable_guard("TINYLAMB_ENABLE_GROUPED_PIPELINE", nullptr);
  PopulateJoinAggDataset(this, /*fact_rows=*/2000, /*dim_rows=*/200);
  const std::vector<std::string> queries = {
      "SELECT f_key, COUNT(*) AS n FROM fact GROUP BY f_key ORDER BY n DESC, "
      "f_key ASC;",
      "SELECT f_key, SUM(amount) AS sm FROM fact GROUP BY f_key "
      "ORDER BY f_key ASC;",
  };
  const auto capture_lines = [&](const std::string& q) {
    std::vector<std::string> lines;
    for (const Row& r : MustRun(q)) {
      lines.push_back(SerializeRow(r));
    }
    return lines;
  };

  for (const std::string& q : queries) {
    const std::string default_analyze = ExplainText("EXPLAIN ANALYZE " + q);
    const std::vector<std::string> default_rows = capture_lines(q);

    std::string tight_analyze;
    std::vector<std::string> tight_rows;
    {
      ProcessMemoryBudget::Global().SetTestOpMemoryBytes(64ULL << 10);
      tight_analyze = ExplainText("EXPLAIN ANALYZE " + q);
      tight_rows = capture_lines(q);
      ProcessMemoryBudget::Global().SetTestOpMemoryBytes(0);
    }

    EXPECT_NE(default_analyze.find("op=reduce"), std::string::npos)
        << q << "\n"
        << default_analyze;
    EXPECT_NE(default_analyze.find("legacy_source_ms=0"), std::string::npos)
        << q << "\n"
        << default_analyze;
    EXPECT_NE(tight_analyze.find("op=reduce"), std::string::npos)
        << q << "\n"
        << tight_analyze;
    EXPECT_NE(tight_analyze.find("legacy_source_ms=0"), std::string::npos)
        << q << "\n"
        << tight_analyze;
    EXPECT_EQ(default_rows, tight_rows) << q;
  }
}

TEST_F(PipelineP3aSqlTest,
       DerivedGroupedSubqueryAndScalarAggExecuteWithoutLegacySource) {
  OocKnobsResetGuard reset_knobs;
  EnvVarGuard exec_guard("TINYLAMB_EXEC_ENGINE", nullptr);
  EnvVarGuard disable_guard("TINYLAMB_DISABLE_GROUPED_PIPELINE", nullptr);
  EnvVarGuard enable_guard("TINYLAMB_ENABLE_GROUPED_PIPELINE", nullptr);
  PopulateJoinAggDataset(this, /*fact_rows=*/2000, /*dim_rows=*/200);

  const std::string scalar_q =
      "SELECT COUNT(*) AS c, SUM(amount) AS s FROM fact WHERE amount >= 100;";
  const std::string derived_grp_q =
      "SELECT COUNT(*) AS n_groups, SUM(s1) AS total_s1, MAX(c) AS max_c "
      "FROM (SELECT f_key, COUNT(*) AS c, SUM(amount) AS s1 "
      "FROM fact GROUP BY f_key) g;";

  for (const std::string& q : {scalar_q, derived_grp_q}) {
    const std::string analyze = ExplainText("EXPLAIN ANALYZE " + q);
    EXPECT_NE(analyze.find("Aggregate"), std::string::npos) << q << "\n"
                                                            << analyze;
    EXPECT_NE(analyze.find("legacy_source_ms=0"), std::string::npos)
        << q << "\n"
        << analyze;

    const std::vector<Row> pipe_rows = MustRun(q);
    const std::vector<Row> rel_rows = MustRun(q);
    ASSERT_EQ(pipe_rows.size(), rel_rows.size()) << q;
    for (size_t i = 0; i < pipe_rows.size(); ++i) {
      EXPECT_EQ(SerializeRow(pipe_rows[i]), SerializeRow(rel_rows[i])) << q;
    }
  }
}

TEST_F(PipelineP3aSqlTest, DerivedWindowTopKExecutesWithoutLegacySource) {
  OocKnobsResetGuard reset_knobs;
  EnvVarGuard exec_guard("TINYLAMB_EXEC_ENGINE", nullptr);
  PopulateJoinAggDataset(this, /*fact_rows=*/2000, /*dim_rows=*/200);

  const std::string q =
      "SELECT f_id, f_key, amount, rn FROM ("
      "  SELECT f_id, f_key, amount, "
      "         ROW_NUMBER() OVER (PARTITION BY f_key "
      "                            ORDER BY amount DESC, f_id ASC) AS rn "
      "  FROM fact WHERE amount >= 50"
      ") w WHERE rn <= 3 ORDER BY f_key ASC, rn ASC;";
  const std::string analyze = ExplainText("EXPLAIN ANALYZE " + q);
  EXPECT_NE(analyze.find("legacy_source_ms=0"), std::string::npos) << analyze;

  const std::vector<Row> pipe_rows = MustRun(q);
  const std::vector<Row> rel_rows = MustRun(q);
  ASSERT_EQ(pipe_rows.size(), rel_rows.size());
  for (size_t i = 0; i < pipe_rows.size(); ++i) {
    EXPECT_EQ(SerializeRow(pipe_rows[i]), SerializeRow(rel_rows[i]));
  }
}

TEST_F(PipelineP3aSqlTest, PipelineLoweringScalesDopAndClampsUnderAlwaysSpill) {
  OocKnobsResetGuard reset_knobs;
  EnvVarGuard no_analyze_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  PopulateJoinAggDataset(this, /*fact_rows=*/34000, /*dim_rows=*/200);
  ASSERT_TRUE(Run("ANALYZE TABLE fact;").HasValue());
  ASSERT_TRUE(Run("ANALYZE TABLE dim;").HasValue());
  EnvVarGuard mode_guard("TINYLAMB_EXEC_ENGINE", "pipeline");
  EnvVarGuard grouped_guard("TINYLAMB_ENABLE_GROUPED_PIPELINE", "1");
  const auto parse_dop = [](const std::string& explain) -> size_t {
    const size_t pos = explain.find("dop=");
    if (pos == std::string::npos) {
      return 0;
    }
    return static_cast<size_t>(
        std::strtoull(explain.c_str() + pos + 4, nullptr, 10));
  };
  const std::string sort_query =
      "SELECT f_id, amount FROM fact ORDER BY amount DESC, f_id ASC;";
  const std::string grouped_query =
      "SELECT f_key, COUNT(*), SUM(amount) AS s "
      "FROM fact GROUP BY f_key ORDER BY f_key ASC;";

  const std::string sort_normal = ExplainText("EXPLAIN ANALYZE " + sort_query);
  const std::string grouped_normal =
      ExplainText("EXPLAIN ANALYZE " + grouped_query);
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  const std::string sort_spill = ExplainText("EXPLAIN ANALYZE " + sort_query);
  const std::string grouped_spill =
      ExplainText("EXPLAIN ANALYZE " + grouped_query);
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(false);

  if (ParallelWorkerCount(8) > 1) {
    EXPECT_GT(parse_dop(sort_normal), 1U) << sort_normal;
    EXPECT_GT(parse_dop(grouped_normal), 1U) << grouped_normal;
  } else {
    EXPECT_EQ(parse_dop(sort_normal), 1U) << sort_normal;
    EXPECT_EQ(parse_dop(grouped_normal), 1U) << grouped_normal;
  }
  EXPECT_EQ(parse_dop(sort_spill), 1U) << sort_spill;
  EXPECT_EQ(parse_dop(grouped_spill), 1U) << grouped_spill;
}

TEST(GroupedLoweringScalarGrantTest, MatchesBoundedScalarAggregate) {
  auto db_or = Database::Create("grouped_scalar_grant_" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  std::unique_ptr<Database> db = db_or.MoveValue();
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble),
            Column("s", ValueType::kVarChar)});
  {
    auto w = db->BeginContext();
    ASSERT_EQ(db->CreateTable(w, schema).GetStatus(), Status::kSuccess);
    ASSERT_EQ(w.PreCommit(), Status::kSuccess);
  }
  auto ro = db->BeginReadOnlyContext();
  auto tbl_or = db->GetTable(ro, "t");
  ASSERT_TRUE(tbl_or.HasValue()) << tbl_or.GetStatus();
  const TableStatistics ts = TableStatistics(schema).ScaleToRows(17000);
  const Plan scan = std::make_shared<FullScanPlan>(tbl_or.Value(), ts);

  auto lower_one = [&](Expression agg_expr, bool grouped,
                       std::optional<HighQuery>* retained) {
    std::vector<NamedExpression> items;
    if (grouped) {
      items.emplace_back("k", ColumnValueExp("t.k"));
    }
    items.emplace_back("a", std::move(agg_expr));
    SelectStatement select(std::move(items), {"t"}, Expression{});
    if (grouped) {
      select.SetGroupBy({ColumnValueExp("t.k")});
    }
    return TryLowerGroupedStatementToPipeline(select, scan, ro, {}, {}, false,
                                              {}, retained);
  };

  struct Case {
    const char* name;
    Expression expr;
    bool grouped{false};
  };
  const std::vector<Case> bounded = {
      {"sum",
       AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.v"))},
      {"count_star",
       AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"))},
      {"min",
       AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("t.v"))},
      {"any_value", AggregateExpressionExp(AggregationType::kAnyValue,
                                           ColumnValueExp("t.k"))},
  };
  for (const Case& tc : bounded) {
    SCOPED_TRACE(tc.name);
    std::optional<HighQuery> retained;

    auto res = lower_one(tc.expr, tc.grouped, &retained);

    ASSERT_TRUE(res.HasValue()) << res.GetStatus();
    ASSERT_TRUE(res.Value().has_value());
    const PipelineGraph& graph = *res.Value();
    ASSERT_EQ(graph.stages.size(), 2U);
    EXPECT_EQ(graph.estimated_grant_bytes, 0U);
    EXPECT_EQ(graph.min_grant_bytes, 0U);
    ASSERT_TRUE(retained.has_value());
    EXPECT_TRUE(retained->memory.scalar_stream);
    PipelineGraph replay;
    replay.SetAutoDop(retained->memory);
    ASSERT_EQ(PipelineLowering::LowerHigh(*retained, ro, &replay),
              Status::kSuccess);
    EXPECT_EQ(replay.estimated_grant_bytes, 0U);
    EXPECT_EQ(replay.min_grant_bytes, 0U);
  }

  auto inner_gb = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp("t.v"), false);
  inner_gb->SetInnerGroupBy({ColumnValueExp("t.k")});
  const std::vector<Case> unbounded = {
      {"array_agg", AggregateExpressionExp(AggregationType::kArrayAgg,
                                           ColumnValueExp("t.v"))},
      {"string_agg_1arg", AggregateExpressionExp(AggregationType::kStringAgg,
                                                 ColumnValueExp("t.s"))},
      {"mode",
       AggregateExpressionExp(AggregationType::kMode, ColumnValueExp("t.k"))},
      {"approx_count_distinct",
       AggregateExpressionExp(AggregationType::kApproxCountDistinct,
                              ColumnValueExp("t.k"))},
      {"hll_init", AggregateExpressionExp(AggregationType::kHllInit,
                                          ColumnValueExp("t.k"))},
      {"count_distinct",
       std::make_shared<AggregateExpression>(AggregationType::kCount,
                                             ColumnValueExp("t.v"), true)},
      {"inner_group_by", inner_gb},
      {"grouped_sum",
       AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.v")),
       true},
  };
  for (const Case& tc : unbounded) {
    SCOPED_TRACE(tc.name);
    std::optional<HighQuery> retained;

    auto res = lower_one(tc.expr, tc.grouped, &retained);

    ASSERT_TRUE(res.HasValue()) << res.GetStatus();
    ASSERT_TRUE(res.Value().has_value());
    const PipelineGraph& graph = *res.Value();
    EXPECT_GT(graph.estimated_grant_bytes, 0U);
    EXPECT_GT(graph.min_grant_bytes, 0U);
    if (retained.has_value()) {
      EXPECT_FALSE(retained->memory.scalar_stream);
      PipelineGraph replay;
      replay.SetAutoDop(retained->memory);
      ASSERT_EQ(PipelineLowering::LowerHigh(*retained, ro, &replay),
                Status::kSuccess);
      EXPECT_GT(replay.estimated_grant_bytes, 0U);
      EXPECT_GT(replay.min_grant_bytes, 0U);
    }
  }
  ASSERT_EQ(ro.Abort(), Status::kSuccess);
}

TEST(SetOpTemporalCoercionSqlTest, CoercesStringArmsAndRejectsInvalid) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_setop_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto run = [&](std::string_view sql) -> StatusOr<std::vector<Row>> {
    ASSIGN_OR_RETURN(QueryResult, res, engine.Execute(ctx, sql));
    std::vector<Row> rows = res.Collect();
    if (!res.GetStatus().ok()) {
      return res.GetStatus();
    }
    return rows;
  };

  const auto ts =
      run("(SELECT '2026-01-02 03:04:05+00' AS v "
          "UNION DISTINCT SELECT TIMESTAMP '2026-01-02T03:04:05Z') "
          "UNION ALL SELECT '2026-01-03 00:00:00+00' ORDER BY v");
  const auto dt =
      run("SELECT DATETIME '2026-01-02 03:04:05' AS v "
          "UNION DISTINCT SELECT '2026-01-02T03:04:05'");
  const auto tm =
      run("SELECT '03:04:05' AS v UNION DISTINCT SELECT TIME '03:04:05.000'");
  const auto iv =
      run("SELECT INTERVAL 2 DAY AS v UNION DISTINCT SELECT '0-0 2 0:0:0'");
  const auto bad_text = run(
      "SELECT TIMESTAMP '2026-01-02 03:04:05+00' UNION ALL SELECT 'not-a-ts'");
  const auto bad_json =
      run("SELECT TIMESTAMP '2026-01-02 03:04:05+00' "
          "UNION ALL SELECT JSON '\"2026-01-02 03:04:05+00\"'");

  ASSERT_TRUE(ts.HasValue()) << ts.GetStatus();
  EXPECT_EQ(ts.Value(),
            (std::vector<Row>{Row({Value::Timestamp(*ParseTimestampText(
                                  "2026-01-02 03:04:05+00"))}),
                              Row({Value::Timestamp(*ParseTimestampText(
                                  "2026-01-03 00:00:00+00"))})}));
  ASSERT_TRUE(dt.HasValue()) << dt.GetStatus();
  EXPECT_EQ(dt.Value(), (std::vector<Row>{Row({Value::Datetime(
                            *ParseDatetimeText("2026-01-02 03:04:05"))})}));
  ASSERT_TRUE(tm.HasValue()) << tm.GetStatus();
  EXPECT_EQ(tm.Value(),
            (std::vector<Row>{
                Row({Value::TimeFromNanos(*ParseTimeText("03:04:05"))})}));
  ASSERT_TRUE(iv.HasValue()) << iv.GetStatus();
  EXPECT_EQ(iv.Value(),
            (std::vector<Row>{Row({Value::Interval(IntervalValue{0, 2, 0})})}));
  EXPECT_FALSE(bad_text.HasValue());
  EXPECT_FALSE(bad_json.HasValue());
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST_F(PipelineP3aSqlTest, MinMaxIndexScanOrdersNativeIntervalsFieldWise) {
  ExecDdlOrInsert("CREATE TABLE ivt (iv INTERVAL NOT NULL, k INT64);");
  ExecDdlOrInsert("CREATE INDEX ivt_iv ON ivt (iv);");
  // Field-wise order puts 40 DAY below 1 MONTH; a 30-day normalization would
  // invert both MIN and MAX.
  ExecDdlOrInsert(
      "INSERT INTO ivt VALUES (INTERVAL 40 DAY, 1), (INTERVAL 1 MONTH, 2);");

  const std::vector<Row> min_idx = MustRun("SELECT MIN(iv) FROM ivt");
  const std::vector<Row> max_idx = MustRun("SELECT MAX(iv) FROM ivt");
  // A WHERE filter keeps the ordinary aggregate path as the oracle.
  const std::vector<Row> min_agg =
      MustRun("SELECT MIN(iv) FROM ivt WHERE k > 0");
  const std::vector<Row> max_agg =
      MustRun("SELECT MAX(iv) FROM ivt WHERE k > 0");
  const std::string min_plan = ExplainText("EXPLAIN SELECT MIN(iv) FROM ivt");
  const std::string max_plan = ExplainText("EXPLAIN SELECT MAX(iv) FROM ivt");

  ASSERT_EQ(min_idx.size(), 1U);
  ASSERT_EQ(max_idx.size(), 1U);
  EXPECT_NE(min_plan.find("op=minmaxindex"), std::string::npos) << min_plan;
  EXPECT_NE(max_plan.find("op=minmaxindex"), std::string::npos) << max_plan;
  EXPECT_EQ(min_idx, min_agg);
  EXPECT_EQ(max_idx, max_agg);
  EXPECT_EQ(min_idx[0][0], Value::Interval(IntervalValue{0, 40, 0}));
  EXPECT_EQ(max_idx[0][0], Value::Interval(IntervalValue{1, 0, 0}));
}

TEST(RecursiveCteTemporalCoercionSqlTest, CoercesStringTermToTemporalAnchor) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_rcte_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto run = [&](std::string_view sql) -> StatusOr<std::vector<Row>> {
    ASSIGN_OR_RETURN(QueryResult, res, engine.Execute(ctx, sql));
    std::vector<Row> rows = res.Collect();
    if (!res.GetStatus().ok()) {
      return res.GetStatus();
    }
    return rows;
  };

  const auto ts = run(
      "WITH RECURSIVE r AS (SELECT TIMESTAMP '2026-01-01 00:00:00+00' AS ts, "
      "0 AS n UNION ALL SELECT '2026-01-02 00:00:00+00', n + 1 FROM r "
      "WHERE n < 1) SELECT ts FROM r ORDER BY ts");
  const auto iv =
      run("WITH RECURSIVE r AS (SELECT INTERVAL 1 DAY AS v, 0 AS n UNION ALL "
          "SELECT '0-0 2 0:0:0', n + 1 FROM r WHERE n < 1) "
          "SELECT v FROM r ORDER BY n");
  const auto bad = run(
      "WITH RECURSIVE r AS (SELECT TIMESTAMP '2026-01-01 00:00:00+00' AS ts, "
      "0 AS n UNION ALL SELECT 'not-a-ts', n + 1 FROM r WHERE n < 1) "
      "SELECT ts FROM r");

  ASSERT_TRUE(ts.HasValue()) << ts.GetStatus();
  EXPECT_EQ(ts.Value(),
            (std::vector<Row>{Row({Value::Timestamp(*ParseTimestampText(
                                  "2026-01-01 00:00:00+00"))}),
                              Row({Value::Timestamp(*ParseTimestampText(
                                  "2026-01-02 00:00:00+00"))})}));
  ASSERT_TRUE(iv.HasValue()) << iv.GetStatus();
  EXPECT_EQ(iv.Value(),
            (std::vector<Row>{Row({Value::Interval(IntervalValue{0, 1, 0})}),
                              Row({Value::Interval(IntervalValue{0, 2, 0})})}));
  EXPECT_FALSE(bad.HasValue());
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(PipelineRuntimeFactsSqlTest,
     ExplainAnalyzeReportsIntermediateNodeRowsTextAndJson) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_obs_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto exec_all = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    if (!res.HasValue()) return {};
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  exec_all("CREATE TABLE obs_f (id INT64, d1 INT64, d2 INT64)");
  exec_all("CREATE TABLE obs_d1 (id INT64, v INT64)");
  exec_all("CREATE TABLE obs_d2 (id INT64, tag INT64)");
  exec_all(
      "INSERT INTO obs_d1 VALUES (0,0),(1,10),(2,20),(3,30),(4,40),"
      "(5,50),(6,60),(7,70),(8,80),(9,90)");
  exec_all("INSERT INTO obs_d2 VALUES (0,1),(1,1),(2,0),(3,0),(4,0),(5,0)");
  std::string f_vals = "INSERT INTO obs_f VALUES ";
  for (int i = 0; i < 20; ++i) {
    if (i > 0) f_vals.push_back(',');
    f_vals += "(" + std::to_string(i) + "," + std::to_string(i % 10) + "," +
              std::to_string(i % 6) + ")";
  }
  exec_all(f_vals);
  exec_all("ANALYZE obs_f");
  exec_all("ANALYZE obs_d1");
  exec_all("ANALYZE obs_d2");

  const auto text_rows = exec_all(
      "EXPLAIN ANALYZE SELECT obs_f.id, obs_d1.v "
      "FROM obs_f JOIN obs_d1 ON obs_f.d1 = obs_d1.id "
      "JOIN obs_d2 ON obs_f.d2 = obs_d2.id WHERE obs_d2.tag = 1");
  const auto json_rows = exec_all(
      "EXPLAIN (ANALYZE, FORMAT JSON) SELECT obs_f.id, obs_d1.v "
      "FROM obs_f JOIN obs_d1 ON obs_f.d1 = obs_d1.id "
      "JOIN obs_d2 ON obs_f.d2 = obs_d2.id WHERE obs_d2.tag = 1");

  std::string text;
  for (const Row& r : text_rows) {
    text.append(r[0].AsStringView());
    text.push_back('\n');
  }
  ASSERT_NE(text.find("Plan nodes:"), std::string::npos) << text;
  EXPECT_NE(text.find("actual_rows=2 "), std::string::npos) << text;
  EXPECT_NE(text.find("actual_rows=10 "), std::string::npos) << text;
  EXPECT_NE(text.find("actual_rows=8 "), std::string::npos) << text;
  EXPECT_NE(text.find("FullScan est_rows=6 actual_rows=n/a q_error=n/a"),
            std::string::npos)
      << text;
  ASSERT_EQ(json_rows.size(), 1U);
  const std::string_view js = json_rows[0][0].AsStringView();
  EXPECT_NE(js.find("\"resource_id\":"), std::string_view::npos) << js;
  EXPECT_NE(js.find("\"actual_rows\":2"), std::string_view::npos) << js;
  EXPECT_NE(js.find("\"actual_rows\":10"), std::string_view::npos) << js;
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(PipelineRuntimeFactsSqlTest,
     CeFeedbackRecordsCompleteBuildNotPartialRfPrunedOrExplain) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_cefb_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto exec_all = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    if (!res.HasValue()) return {};
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  exec_all("CREATE TABLE fb_f (id INT64 NOT NULL, d INT64 NOT NULL)");
  exec_all("CREATE TABLE fb_d (id INT64 NOT NULL, tag INT64 NOT NULL)");
  std::string d_vals = "INSERT INTO fb_d VALUES ";
  for (int i = 0; i < 40; ++i) {
    if (i > 0) d_vals.push_back(',');
    d_vals +=
        "(" + std::to_string(i) + "," + std::to_string(i < 5 ? 1 : 0) + ")";
  }
  exec_all(d_vals);
  std::string f_vals = "INSERT INTO fb_f VALUES ";
  for (int i = 0; i < 200; ++i) {
    if (i > 0) f_vals.push_back(',');
    f_vals += "(" + std::to_string(i) + "," + std::to_string(i % 40) + ")";
  }
  exec_all(f_vals);
  exec_all("ANALYZE fb_f");
  exec_all("ANALYZE fb_d");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  engine.CeFeedback().Clear();
  ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tf, ctx.GetTable("fb_f"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, td, ctx.GetTable("fb_d"));
  const std::vector<feedback::RelationInstance> d_inst{
      {.alias = "fb_d",
       .physical_table = "fb_d",
       .layout_generation = td->LayoutGeneration()}};
  const std::vector<feedback::RelationInstance> f_inst{
      {.alias = "fb_f",
       .physical_table = "fb_f",
       .layout_generation = tf->LayoutGeneration()}};
  const std::vector<Expression> d_preds{
      BinaryExpressionExp(ColumnValueExp("fb_d.tag"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})))};
  const auto d_key_opt = feedback::BuildCanonicalFeedbackKey(
      static_cast<uint8_t>(cascades::LogicalOperator::kScan), d_inst, d_preds);
  const auto f_key_opt = feedback::BuildCanonicalFeedbackKey(
      static_cast<uint8_t>(cascades::LogicalOperator::kScan), f_inst, {});
  ASSERT_TRUE(d_key_opt.has_value());
  ASSERT_TRUE(f_key_opt.has_value());
  const feedback::FeedbackKey d_key = *d_key_opt;
  const feedback::FeedbackKey f_key = *f_key_opt;

  const auto explain_full_rows = exec_all(
      "EXPLAIN ANALYZE SELECT fb_f.id, fb_d.tag FROM fb_f "
      "JOIN fb_d ON fb_f.d = fb_d.id WHERE fb_d.tag = 1");
  const size_t size_after_explain = engine.CeFeedback().Size();
  const auto explain_rows = exec_all(
      "EXPLAIN ANALYZE SELECT fb_f.id FROM fb_f JOIN fb_d ON fb_f.d = fb_d.id "
      "WHERE fb_d.tag = 1 LIMIT 1");
  const auto lim_rows = exec_all(
      "SELECT fb_f.id FROM fb_f JOIN fb_d ON fb_f.d = fb_d.id "
      "WHERE fb_d.tag = 1 LIMIT 1");
  const size_t size_after_limit = engine.CeFeedback().Size();
  {
    ASSIGN_OR_ASSERT_FAIL(
        Executor, partial_exec,
        engine.Prepare(ctx,
                       "SELECT fb_f.d FROM fb_f JOIN fb_d ON fb_f.d = fb_d.id "
                       "WHERE fb_d.tag = 1"));
    DataChunk one;
    EXPECT_EQ(partial_exec->NextBatch(&one, 1), 1U);
  }
  const size_t size_after_partial = engine.CeFeedback().Size();
  const auto full_rows = exec_all(
      "SELECT fb_f.id FROM fb_f JOIN fb_d ON fb_f.d = fb_d.id "
      "WHERE fb_d.tag = 1");
  const auto d_obs_full = engine.CeFeedback().Peek(d_key);
  const auto f_obs_full = engine.CeFeedback().Peek(f_key);

  std::string explain_text;
  for (const Row& r : explain_rows) {
    explain_text.append(r[0].AsStringView());
    explain_text.push_back('\n');
  }
  EXPECT_FALSE(explain_full_rows.empty());
  EXPECT_NE(explain_text.find("Limit est_rows=1"), std::string::npos)
      << explain_text;
  EXPECT_NE(explain_text.find("actual_rows=1 q_error=1.00"), std::string::npos)
      << explain_text;
  EXPECT_NE(explain_text.find("actual_rows=1 q_error=n/a"), std::string::npos)
      << explain_text;
  EXPECT_EQ(size_after_explain, 0U);
  EXPECT_EQ(lim_rows.size(), 1U);
  EXPECT_EQ(size_after_limit, 0U);
  EXPECT_EQ(size_after_partial, 0U);
  EXPECT_EQ(full_rows.size(), 25U);
  ASSERT_TRUE(d_obs_full.has_value());
  EXPECT_DOUBLE_EQ(d_obs_full->observed_rows, 5.0);
  EXPECT_FALSE(f_obs_full.has_value());
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
}

// ec_a JOIN ec_b ON ec_a.x = ec_b.y JOIN ec_c ON ec_b.y = ec_c.z WHERE <res>:
// Stage 1b closes the equality class with the EC-derived ec_a.x = ec_c.z, so
// {ec_a, ec_c} can join first. Its CE feedback must never be recorded under
// the subset key that omits that edge (or under the bare cross key).
struct EcFeedbackRun {
  std::string explain_text;
  bool ran{false};
  bool ac_subset_recorded{false};
  bool ac_cross_recorded{false};
  std::optional<double> ac_closed_rows;  // key {res, ec_a.x = ec_c.z}
  size_t remaining_after_b{0};
  size_t expected_surviving{0};
  std::string subset_est_before;
  std::string subset_est_after;
};

EcFeedbackRun RunEcDerivedFeedbackQuery(std::string_view residual_sql,
                                        const Expression& residual) {
  EcFeedbackRun out;
  auto db_or = Database::Create("p3a_ecfb_" + RandomString());
  EXPECT_TRUE(db_or.HasValue());
  if (!db_or.HasValue()) return out;
  std::unique_ptr<Database> db = db_or.MoveValue();
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto exec_all = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    if (!res.HasValue()) return {};
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  exec_all("CREATE TABLE ec_a (x INT64 NOT NULL, p INT64 NOT NULL)");
  exec_all("CREATE TABLE ec_b (y INT64 NOT NULL)");
  exec_all("CREATE TABLE ec_c (z INT64 NOT NULL, q INT64 NOT NULL)");
  std::string a_vals = "INSERT INTO ec_a VALUES ";
  std::string c_vals = "INSERT INTO ec_c VALUES ";
  for (int i = 0; i < 20; ++i) {
    if (i > 0) {
      a_vals.push_back(',');
      c_vals.push_back(',');
    }
    a_vals += "(" + std::to_string(i % 4) + "," + std::to_string(i) + ")";
    c_vals += "(" + std::to_string(i % 4) + "," + std::to_string(i) + ")";
  }
  std::string b_vals = "INSERT INTO ec_b VALUES ";
  for (int i = 0; i < 500; ++i) {
    if (i > 0) b_vals.push_back(',');
    b_vals += "(" + std::to_string(i % 4) + ")";
  }
  exec_all(a_vals);
  exec_all(b_vals);
  exec_all(c_vals);
  exec_all("ANALYZE ec_a");
  exec_all("ANALYZE ec_b");
  exec_all("ANALYZE ec_c");
  EXPECT_EQ(ctx.PreCommit(), Status::kSuccess);
  engine.CeFeedback().Clear();
  ctx = db->BeginContext();

  const auto extract_est = [](const std::vector<Row>& rows) -> std::string {
    for (const Row& r : rows) {
      const std::string_view line = r[0].AsStringView();
      if (line.starts_with("Estimated rows:")) {
        return std::string(line);
      }
    }
    return {};
  };
  const std::string where(residual_sql);
  const std::string subset_sql =
      "EXPLAIN SELECT ec_a.p FROM ec_a, ec_c WHERE " + where;
  const std::string join_sql =
      "SELECT ec_a.p, ec_c.q FROM ec_a JOIN ec_b ON ec_a.x = ec_b.y "
      "JOIN ec_c ON ec_b.y = ec_c.z WHERE " +
      where;
  out.subset_est_before = extract_est(exec_all(subset_sql));
  const auto explain_rows = exec_all("EXPLAIN " + join_sql);
  out.ran = !exec_all(join_sql).empty();
  out.subset_est_after = extract_est(exec_all(subset_sql));
  for (const Row& r : explain_rows) {
    out.explain_text.append(r[0].AsStringView());
    out.explain_text.push_back('\n');
  }

  auto ta = ctx.GetTable("ec_a");
  auto tc = ctx.GetTable("ec_c");
  EXPECT_TRUE(ta.HasValue() && tc.HasValue());
  if (!ta.HasValue() || !tc.HasValue()) return out;
  const feedback::RelationInstance a_rel{
      .alias = "ec_a",
      .physical_table = "ec_a",
      .layout_generation = ta.Value()->LayoutGeneration()};
  const feedback::RelationInstance c_rel{
      .alias = "ec_c",
      .physical_table = "ec_c",
      .layout_generation = tc.Value()->LayoutGeneration()};
  const auto key = [](cascades::LogicalOperator op,
                      const std::vector<feedback::RelationInstance>& rels,
                      const std::vector<Expression>& preds) {
    const auto k = feedback::BuildCanonicalFeedbackKey(static_cast<uint8_t>(op),
                                                       rels, preds);
    EXPECT_TRUE(k.has_value());
    return k.value_or(feedback::FeedbackKey{});
  };
  const Expression eq_xz =
      BinaryExpressionExp(ColumnValueExp("ec_a.x"), BinaryOperation::kEquals,
                          ColumnValueExp("ec_c.z"));
  const auto a_key = key(cascades::LogicalOperator::kScan, {a_rel}, {});
  const auto c_key = key(cascades::LogicalOperator::kScan, {c_rel}, {});
  const auto ac_subset_key =
      key(cascades::LogicalOperator::kJoin, {a_rel, c_rel}, {residual});
  const auto ac_cross_key =
      key(cascades::LogicalOperator::kJoin, {a_rel, c_rel}, {});
  const auto ac_closed_key =
      key(cascades::LogicalOperator::kJoin, {a_rel, c_rel}, {residual, eq_xz});
  out.ac_subset_recorded = engine.CeFeedback().Peek(ac_subset_key).has_value();
  out.ac_cross_recorded = engine.CeFeedback().Peek(ac_cross_key).has_value();
  // Drop entries referencing ec_b (including the 3-table root); only the
  // unfiltered base scans and the exact closed {ec_a, ec_c} key may survive.
  (void)engine.CeFeedback().InvalidateTable("ec_b");
  const auto a_obs = engine.CeFeedback().Peek(a_key);
  const auto c_obs = engine.CeFeedback().Peek(c_key);
  const auto ac_closed_obs = engine.CeFeedback().Peek(ac_closed_key);
  if (ac_closed_obs.has_value()) {
    out.ac_closed_rows = ac_closed_obs->observed_rows;
  }
  out.expected_surviving = (a_obs.has_value() ? 1U : 0U) +
                           (c_obs.has_value() ? 1U : 0U) +
                           (ac_closed_obs.has_value() ? 1U : 0U);
  out.remaining_after_b = engine.CeFeedback().Size();
  if (a_obs.has_value()) {
    EXPECT_DOUBLE_EQ(a_obs->observed_rows, 20.0);
  }
  if (c_obs.has_value()) {
    EXPECT_DOUBLE_EQ(c_obs->observed_rows, 20.0);
  }
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  return out;
}

// Indentation of the first "Plan nodes:" line containing `needle`, or npos.
size_t PlanNodeDepth(const std::string& explain, std::string_view needle) {
  const size_t nodes = explain.find("Plan nodes:");
  if (nodes == std::string::npos) return std::string::npos;
  std::istringstream lines(explain.substr(nodes));
  for (std::string line; std::getline(lines, line);) {
    if (line.find(needle) != std::string::npos) {
      return line.find_first_not_of(' ');
    }
  }
  return std::string::npos;
}

TEST(PipelineRuntimeFactsSqlTest,
     CeFeedbackDoesNotRecordEcDerivedJoinUnderSubsetKey) {
  // `p + q > 3` may overflow, so it stays on the cut that completes
  // {ec_a, ec_b, ec_c} and never runs on ec_a x ec_c pairs ec_b would
  // reject. ec_a still joins ec_c first through the EC-derived edge; that
  // node applies only ec_a.x = ec_c.z, which matches no WHERE-derived key
  // over {ec_a, ec_c} (all of them include the residual), so nothing is
  // recorded for it.
  const Expression residual = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("ec_a.p"), BinaryOperation::kAdd,
                          ColumnValueExp("ec_c.q")),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{3})));

  const EcFeedbackRun run =
      RunEcDerivedFeedbackQuery("ec_a.p + ec_c.q > 3", residual);

  size_t ac_depth = PlanNodeDepth(run.explain_text, "[ec_a.x=ec_c.z]");
  if (ac_depth == std::string::npos) {
    ac_depth = PlanNodeDepth(run.explain_text, "[ec_c.z=ec_a.x]");
  }
  const size_t residual_depth =
      PlanNodeDepth(run.explain_text, "Selection est_rows=");
  ASSERT_NE(ac_depth, std::string::npos) << run.explain_text;
  ASSERT_NE(residual_depth, std::string::npos) << run.explain_text;
  EXPECT_LT(residual_depth, ac_depth) << run.explain_text;
  EXPECT_TRUE(run.ran);
  EXPECT_FALSE(run.ac_subset_recorded);
  EXPECT_FALSE(run.ac_cross_recorded);
  EXPECT_FALSE(run.ac_closed_rows.has_value());
  EXPECT_EQ(run.remaining_after_b, run.expected_surviving);
  EXPECT_FALSE(run.subset_est_before.empty());
  EXPECT_EQ(run.subset_est_after, run.subset_est_before);
}

TEST(PipelineRuntimeFactsSqlTest,
     CeFeedbackRecordsEcDerivedJoinUnderClosedKey) {
  // A pure residual may run on the {ec_a, ec_c} join, which then applies
  // exactly {p <> q, ec_a.x = ec_c.z}: recorded under that closed key only
  // (100 x = z pairs minus the 20 with p = q).
  const Expression residual =
      BinaryExpressionExp(ColumnValueExp("ec_a.p"), BinaryOperation::kNotEquals,
                          ColumnValueExp("ec_c.q"));

  const EcFeedbackRun run =
      RunEcDerivedFeedbackQuery("ec_a.p <> ec_c.q", residual);

  EXPECT_TRUE(run.explain_text.find("ec_a.x=ec_c.z") != std::string::npos ||
              run.explain_text.find("ec_c.z=ec_a.x") != std::string::npos)
      << run.explain_text;
  EXPECT_TRUE(run.ran);
  EXPECT_FALSE(run.ac_subset_recorded);
  EXPECT_FALSE(run.ac_cross_recorded);
  ASSERT_TRUE(run.ac_closed_rows.has_value());
  EXPECT_DOUBLE_EQ(*run.ac_closed_rows, 80.0);
  EXPECT_EQ(run.remaining_after_b, run.expected_surviving);
  EXPECT_FALSE(run.subset_est_before.empty());
  EXPECT_EQ(run.subset_est_after, run.subset_est_before);
}

TEST(PipelineRuntimeFactsSqlTest,
     CeFeedbackRecordsVerifiedBoundedIndexScanAndRejectsEcDerived) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_ixfb_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto exec_all = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    if (!res.HasValue()) return {};
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  exec_all("CREATE TABLE ix_a (x INT64 NOT NULL, p INT64 NOT NULL)");
  exec_all("CREATE TABLE ix_b (y INT64 NOT NULL, q INT64 NOT NULL)");
  exec_all(
      "INSERT INTO ix_a SELECT n, n FROM UNNEST(GENERATE_ARRAY(0, 499)) AS n");
  exec_all(
      "INSERT INTO ix_b SELECT MOD(n, 500), n FROM "
      "UNNEST(GENERATE_ARRAY(0, 499)) AS n");
  exec_all("CREATE INDEX ix_a_x ON ix_a (x)");
  exec_all("ANALYZE ix_a");
  exec_all("ANALYZE ix_b");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  engine.CeFeedback().Clear();
  ctx = db->BeginContext();

  // Direct predicate on indexed ix_a.x: seek bounds are implied solely by
  // ScanPredicate(), so standalone ix_a feedback IS safely recorded.
  const auto explain_rows = exec_all(
      "EXPLAIN SELECT ix_a.p FROM ix_a JOIN ix_b ON ix_a.x = ix_b.y "
      "WHERE ix_a.x = 7 AND ix_a.p > 0");
  const auto run_rows = exec_all(
      "SELECT ix_a.p FROM ix_a JOIN ix_b ON ix_a.x = ix_b.y "
      "WHERE ix_a.x = 7 AND ix_a.p > 0");
  (void)engine.CeFeedback().InvalidateTable("ix_b");
  const size_t remaining_ix_a = engine.CeFeedback().Size();

  std::string explain_text;
  for (const Row& r : explain_rows) {
    explain_text.append(r[0].AsStringView());
    explain_text.push_back('\n');
  }
  EXPECT_NE(explain_text.find("IndexScan"), std::string::npos) << explain_text;
  EXPECT_EQ(run_rows.size(), 1U);
  EXPECT_EQ(remaining_ix_a, 1U);

  // Ranged IndexScan (BETWEEN) also records safely.
  engine.CeFeedback().Clear();
  const auto range_rows = exec_all(
      "SELECT ix_a.p FROM ix_a JOIN ix_b ON ix_a.x = ix_b.y "
      "WHERE ix_a.x BETWEEN 5 AND 10");
  (void)engine.CeFeedback().InvalidateTable("ix_b");
  EXPECT_EQ(range_rows.size(), 6U);
  EXPECT_EQ(engine.CeFeedback().Size(), 1U);

  // EC-derived seek bound on ix_a (ix_a.x = 7 inferred from ix_b.y = 7 via
  // ix_a.x = ix_b.y) must NOT record under standalone ix_a (`ix_a.p > 0`).
  engine.CeFeedback().Clear();
  const auto ec_rows = exec_all(
      "SELECT ix_a.p FROM ix_a JOIN ix_b ON ix_a.x = ix_b.y "
      "WHERE ix_b.y = 7 AND ix_a.p > 0");
  (void)engine.CeFeedback().InvalidateTable("ix_b");
  EXPECT_EQ(ec_rows.size(), 1U);
  EXPECT_EQ(engine.CeFeedback().Size(), 0U);
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(PipelineRuntimeFactsSqlTest,
     CeFeedbackTemplateGeneralizesCorrelatedPredicatesToUnseenLiterals) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_tmpl_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto exec_all = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    if (!res.HasValue()) return {};
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  exec_all("CREATE TABLE corr_t (id INT64 NOT NULL, a INT64 NOT NULL)");
  exec_all("CREATE TABLE corr_u (id INT64 NOT NULL, b INT64 NOT NULL)");
  // Cross-table correlated predicates: every row with corr_t.a = k joins with
  // the exact same id in corr_u having corr_u.b = k. Single-table stats and
  // reservoir samples cannot observe this cross-table correlation, so cold
  // join estimation predicts 40 * 40 / 2000 = 0.8 (~1 row) while actual is 40.
  exec_all(
      "INSERT INTO corr_t SELECT n, MOD(n, 50) "
      "FROM UNNEST(GENERATE_ARRAY(0, 1999)) AS n");
  exec_all(
      "INSERT INTO corr_u SELECT n, MOD(n, 50) "
      "FROM UNNEST(GENERATE_ARRAY(0, 1999)) AS n");
  exec_all("ANALYZE corr_t");
  exec_all("ANALYZE corr_u");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  engine.CeFeedback().Clear();
  ctx = db->BeginContext();

  const auto explain_root_est = [&](std::string_view sql) -> double {
    const auto rows = exec_all(sql);
    std::string text;
    for (const Row& r : rows) {
      text.append(r[0].AsStringView());
      text.push_back('\n');
    }
    const size_t pos = text.find("est_rows=");
    if (pos == std::string::npos) return -1.0;
    return std::stod(text.substr(pos + 9));
  };
  const double cold_est_11 = explain_root_est(
      "EXPLAIN SELECT corr_t.id FROM corr_t "
      "JOIN corr_u ON corr_t.id = corr_u.id "
      "WHERE corr_t.a = 11 AND corr_u.b = 11");
  const auto rows_10 = exec_all(
      "SELECT corr_t.id FROM corr_t JOIN corr_u ON corr_t.id = corr_u.id "
      "WHERE corr_t.a = 10 AND corr_u.b = 10");
  const uint64_t tmpl_hits_before = engine.CeFeedback().TemplateHitCount();
  const double warm_est_11 = explain_root_est(
      "EXPLAIN SELECT corr_t.id FROM corr_t "
      "JOIN corr_u ON corr_t.id = corr_u.id "
      "WHERE corr_t.a = 11 AND corr_u.b = 11");

  EXPECT_EQ(rows_10.size(), 40U);
  EXPECT_GE(engine.CeFeedback().TemplateSize(), 1U);
  EXPECT_GT(engine.CeFeedback().TemplateHitCount(), tmpl_hits_before);
  EXPECT_GT(cold_est_11, 0.0);
  EXPECT_GT(warm_est_11, cold_est_11 * 2.0)
      << "cold=" << cold_est_11 << " warm=" << warm_est_11;
  // Shared catalog stats must remain unchanged.
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("corr_t"));
  EXPECT_EQ(stats->Rows(), 2000U);
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(PipelineRuntimeFactsSqlTest,
     CeFeedbackTemplateNoSelfDecayAcrossRepeatedReplays) {
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();
  const ScopeExit cleanup([] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    CurrentPspTemplates().Clear();
  });

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_nodecay_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto exec_all = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    if (!res.HasValue()) return {};
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  exec_all("CREATE TABLE nd_t (id INT64 NOT NULL, a INT64 NOT NULL)");
  exec_all("CREATE TABLE nd_u (id INT64 NOT NULL, b INT64 NOT NULL)");
  exec_all(
      "INSERT INTO nd_t SELECT n, MOD(n, 50) "
      "FROM UNNEST(GENERATE_ARRAY(0, 1999)) AS n");
  exec_all(
      "INSERT INTO nd_u SELECT n, MOD(n, 50) "
      "FROM UNNEST(GENERATE_ARRAY(0, 1999)) AS n");
  exec_all("ANALYZE nd_t");
  exec_all("ANALYZE nd_u");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  engine.CeFeedback().Clear();
  ctx = db->BeginContext();

  const auto explain_root_est = [&](std::string_view sql) -> double {
    const auto rows = exec_all(sql);
    std::string text;
    for (const Row& r : rows) {
      text.append(r[0].AsStringView());
      text.push_back('\n');
    }
    const size_t pos = text.find("est_rows=");
    if (pos == std::string::npos) return -1.0;
    return std::stod(text.substr(pos + 9));
  };
  const double cold_est_11 = explain_root_est(
      "EXPLAIN SELECT nd_t.id FROM nd_t JOIN nd_u ON nd_t.id = nd_u.id "
      "WHERE nd_t.a = 11 AND nd_u.b = 11");
  ASSERT_GT(cold_est_11, 0.0);

  // First execution of (a=10, b=10) records exact and template observations
  // against raw_estimated_rows (~cold_est_11), yielding ~sqrt(R) shrinkage.
  ASSERT_EQ(exec_all("SELECT nd_t.id FROM nd_t JOIN nd_u ON nd_t.id = nd_u.id "
                     "WHERE nd_t.a = 10 AND nd_u.b = 10")
                .size(),
            40U);
  const double warm_est_after_1 = explain_root_est(
      "EXPLAIN SELECT nd_t.id FROM nd_t JOIN nd_u ON nd_t.id = nd_u.id "
      "WHERE nd_t.a = 11 AND nd_u.b = 11");
  ASSERT_GT(warm_est_after_1, cold_est_11 * 2.0);

  // Re-executing the exact same query 5 more times MUST NOT decay the template
  // estimate; because ratios are computed against pre-feedback
  // PlanBase::RawEstimatedRows(), shrinkage grows past sqrt(R) toward actual.
  for (int i = 0; i < 5; ++i) {
    ASSERT_EQ(
        exec_all("SELECT nd_t.id FROM nd_t JOIN nd_u ON nd_t.id = nd_u.id "
                 "WHERE nd_t.a = 10 AND nd_u.b = 10")
            .size(),
        40U);
  }
  const double warm_est_after_6 = explain_root_est(
      "EXPLAIN SELECT nd_t.id FROM nd_t JOIN nd_u ON nd_t.id = nd_u.id "
      "WHERE nd_t.a = 11 AND nd_u.b = 11");
  EXPECT_GT(warm_est_after_6, warm_est_after_1)
      << "cold=" << cold_est_11 << " after_1=" << warm_est_after_1
      << " after_6=" << warm_est_after_6;

  // Running distinct sibling literals further converges past sqrt(R).
  for (int k : {12, 13, 14}) {
    const std::string q =
        "SELECT nd_t.id FROM nd_t JOIN nd_u ON nd_t.id = nd_u.id "
        "WHERE nd_t.a = " +
        std::to_string(k) + " AND nd_u.b = " + std::to_string(k);
    ASSERT_EQ(exec_all(q).size(), 40U);
  }
  const double warm_est_after_9 = explain_root_est(
      "EXPLAIN SELECT nd_t.id FROM nd_t JOIN nd_u ON nd_t.id = nd_u.id "
      "WHERE nd_t.a = 11 AND nd_u.b = 11");
  EXPECT_GE(warm_est_after_9, warm_est_after_6)
      << "after_6=" << warm_est_after_6 << " after_9=" << warm_est_after_9;
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(PipelineRuntimeFactsSqlTest,
     CeFeedbackAnalyticalAggregateRecordsJoinAndImprovesSiblingLiteral) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_aggfb_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto exec_all = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    if (!res.HasValue()) return {};
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  exec_all("CREATE TABLE agg_t (id INT64 NOT NULL, a INT64 NOT NULL)");
  exec_all("CREATE TABLE agg_u (id INT64 NOT NULL, b INT64 NOT NULL)");
  exec_all(
      "INSERT INTO agg_t SELECT n, MOD(n, 50) "
      "FROM UNNEST(GENERATE_ARRAY(0, 1999)) AS n");
  exec_all(
      "INSERT INTO agg_u SELECT n, MOD(n, 50) "
      "FROM UNNEST(GENERATE_ARRAY(0, 1999)) AS n");
  exec_all("ANALYZE agg_t");
  exec_all("ANALYZE agg_u");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  engine.CeFeedback().Clear();
  ctx = db->BeginContext();

  const auto explain_join_est = [&](std::string_view sql) -> double {
    const auto rows = exec_all(sql);
    for (const Row& r : rows) {
      const std::string_view line = r[0].AsStringView();
      if (line.find("Join") != std::string_view::npos) {
        const size_t pos = line.find("est_rows=");
        if (pos != std::string_view::npos) {
          return std::stod(std::string(line.substr(pos + 9)));
        }
      }
    }
    return -1.0;
  };

  const double cold_join_est = explain_join_est(
      "EXPLAIN SELECT COUNT(*) FROM agg_t "
      "JOIN agg_u ON agg_t.id = agg_u.id "
      "WHERE agg_t.a = 11 AND agg_u.b = 11");
  ASSERT_GT(cold_join_est, 0.0);

  // Analytical COUNT(*) over join must record intermediate join CE feedback.
  const auto cnt_rows = exec_all(
      "SELECT COUNT(*) FROM agg_t JOIN agg_u ON agg_t.id = agg_u.id "
      "WHERE agg_t.a = 10 AND agg_u.b = 10");
  ASSERT_EQ(cnt_rows.size(), 1U);
  EXPECT_EQ(cnt_rows[0][0], Value(int64_t{40}));
  EXPECT_GE(engine.CeFeedback().Size(), 1U);
  EXPECT_GE(engine.CeFeedback().TemplateSize(), 1U);

  const uint64_t tmpl_hits_before = engine.CeFeedback().TemplateHitCount();
  const double warm_join_est = explain_join_est(
      "EXPLAIN SELECT COUNT(*) FROM agg_t "
      "JOIN agg_u ON agg_t.id = agg_u.id "
      "WHERE agg_t.a = 11 AND agg_u.b = 11");
  EXPECT_GT(engine.CeFeedback().TemplateHitCount(), tmpl_hits_before);
  EXPECT_GT(warm_join_est, cold_join_est * 2.0)
      << "cold=" << cold_join_est << " warm=" << warm_join_est;

  // Analytical GROUP BY ... ORDER BY ... LIMIT above blocking aggregation must
  // also record clean intermediate join observations.
  engine.CeFeedback().Clear();
  const auto grp_rows = exec_all(
      "SELECT agg_t.a, COUNT(*) FROM agg_t JOIN agg_u ON agg_t.id = agg_u.id "
      "WHERE agg_t.a = 12 AND agg_u.b = 12 "
      "GROUP BY agg_t.a ORDER BY COUNT(*) DESC LIMIT 5");
  ASSERT_EQ(grp_rows.size(), 1U);
  EXPECT_EQ(grp_rows[0][1], Value(int64_t{40}));
  EXPECT_GE(engine.CeFeedback().Size(), 1U);
  EXPECT_GE(engine.CeFeedback().TemplateSize(), 1U);
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(PipelineRuntimeFactsSqlTest,
     CeFeedbackPspReplayDifferentLiteralDoesNotCorruptTemplate) {
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();
  const ScopeExit cleanup([] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    CurrentPspTemplates().Clear();
  });

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_pspfb_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto exec_all = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    if (!res.HasValue()) return {};
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  exec_all("CREATE TABLE psp_skew (k INT64 NOT NULL, v INT64 NOT NULL)");
  // k = 1 has 15 rows (1.5%), k = 2 has 95 rows (9.5%) -> both fall in the same
  // PSP selectivity bucket [1%, 10%] so k = 2 replays k = 1's cached plan while
  // having a 6.3x different row count.
  exec_all(
      "INSERT INTO psp_skew SELECT 1, n "
      "FROM UNNEST(GENERATE_ARRAY(0, 14)) AS n");
  exec_all(
      "INSERT INTO psp_skew SELECT 2, n "
      "FROM UNNEST(GENERATE_ARRAY(0, 94)) AS n");
  exec_all(
      "INSERT INTO psp_skew SELECT 3 + MOD(n, 45), n "
      "FROM UNNEST(GENERATE_ARRAY(0, 889)) AS n");
  exec_all("ANALYZE psp_skew");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  ctx = db->BeginReadOnlyContext();
  // Fill parameterized compiled plan cache with literal k = 1 (est ~ 15).
  const auto r1 = exec_all("SELECT v FROM psp_skew WHERE k = 1");
  ASSERT_EQ(r1.size(), 15U);
  engine.CeFeedback().Clear();
  const uint64_t replays_before = PlanCacheStats().replays.load();

  // Cross-parameter PSP replay with k = 2 (95 rows != est(1) ~ 15):
  // exact observation for k = 2 is recorded under k = 2's own key (preserving
  // PSP hysteresis without overwriting k = 1), while template feedback MUST
  // NOT be polluted by 95 / est(1).
  const auto r2 = exec_all("SELECT v FROM psp_skew WHERE k = 2");
  ASSERT_EQ(r2.size(), 95U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_before + 1);
  EXPECT_EQ(engine.CeFeedback().TemplateSize(), 0U);
  EXPECT_EQ(engine.CeFeedback().Size(), 1U);

  // Exact-parameter replay with k = 1 (same literal as compiled plan):
  // k = 1 was NOT overwritten by r2 so no spurious PSP eviction occurs, and
  // raw_estimated_rows matches k = 1 so template recording is permitted.
  const auto r1_again = exec_all("SELECT v FROM psp_skew WHERE k = 1");
  ASSERT_EQ(r1_again.size(), 15U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_before + 2);
  EXPECT_EQ(engine.CeFeedback().TemplateSize(), 1U);
  EXPECT_EQ(engine.CeFeedback().Size(), 2U);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

TEST(PipelineRuntimeFactsSqlTest,
     FreeJoinColtCompositeKeyTriangleExecutesWithExactParity) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_fjcolt_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto exec_all = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    if (!res.HasValue()) return {};
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  exec_all(
      "CREATE TABLE fj_r (a1 INT64, a2 INT64, b1 INT64, b2 INT64, w INT64)");
  exec_all(
      "CREATE TABLE fj_s (b1 INT64, b2 INT64, c1 INT64, c2 INT64, w INT64)");
  exec_all(
      "CREATE TABLE fj_t (c1 INT64, c2 INT64, a1 INT64, a2 INT64, w INT64)");
  // Heavy skew star around (0, 0) plus duplicates and NULLs to verify exact
  // COLT multi-variable trie execution (NULL-rejecting, duplicate-preserving).
  std::string ins_r = "INSERT INTO fj_r VALUES ";
  std::string ins_s = "INSERT INTO fj_s VALUES ";
  std::string ins_t = "INSERT INTO fj_t VALUES ";
  for (int i = 0; i < 60; ++i) {
    if (i > 0) {
      ins_r += ',';
      ins_s += ',';
      ins_t += ',';
    }
    const int v = i + 10;
    ins_r += "(0, 0, " + std::to_string(v) + ", " + std::to_string(v * 10) +
             ", " + std::to_string(i) + ")";
    ins_s += "(" + std::to_string(v) + ", " + std::to_string(v * 10) +
             ", 0, 0, " + std::to_string(i) + ")";
    ins_t += "(0, 0, " + std::to_string(v) + ", " + std::to_string(v * 10) +
             ", " + std::to_string(i) + ")";
  }
  // Real triangles with duplicates + NULL rows that must not match.
  ins_r += ",(1, 10, 2, 20, 100),(1, 10, 2, 20, 101),(NULL, 10, 2, 20, 102)";
  ins_s += ",(2, 20, 3, 30, 200),(2, 20, 3, 30, 201),(2, NULL, 3, 30, 202)";
  ins_t += ",(3, 30, 1, 10, 300),(3, 30, 1, 10, 301),(3, 30, 1, NULL, 302)";
  exec_all(ins_r);
  exec_all(ins_s);
  exec_all(ins_t);
  exec_all("ANALYZE fj_r");
  exec_all("ANALYZE fj_s");
  exec_all("ANALYZE fj_t");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  ctx = db->BeginReadOnlyContext();

  const std::string sql =
      "SELECT fj_r.w, fj_s.w, fj_t.w "
      "FROM fj_r "
      "JOIN fj_s ON fj_r.b1 = fj_s.b1 AND fj_r.b2 = fj_s.b2 "
      "JOIN fj_t ON fj_s.c1 = fj_t.c1 AND fj_s.c2 = fj_t.c2 "
      "AND fj_t.a1 = fj_r.a1 AND fj_t.a2 = fj_r.a2 "
      "ORDER BY fj_r.w, fj_s.w, fj_t.w";
  const auto explain_rows = exec_all("EXPLAIN " + sql);
  std::string explain_text;
  for (const Row& r : explain_rows) {
    explain_text.append(r[0].AsStringView());
    explain_text.push_back('\n');
  }
  const auto rows = exec_all(sql);

  // Only the 2x2x2=8 duplicate triangles on (1,10)-(2,20)-(3,30) match; none
  // of the skewed star spokes or NULL rows form a closed triangle.
  if (explain_text.find("FreeJoin(") != std::string::npos) {
    EXPECT_NE(explain_text.find("vars=6, levels=3"), std::string::npos)
        << explain_text;
  }
  ASSERT_EQ(rows.size(), 8U);
  EXPECT_EQ(rows.front()[0], Value(int64_t{100}));
  EXPECT_EQ(rows.front()[1], Value(int64_t{200}));
  EXPECT_EQ(rows.front()[2], Value(int64_t{300}));
  EXPECT_EQ(rows.back()[0], Value(int64_t{101}));
  EXPECT_EQ(rows.back()[1], Value(int64_t{201}));
  EXPECT_EQ(rows.back()[2], Value(int64_t{301}));
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(
    PipelineRuntimeFactsSqlTest,
    RptExtendedKeyTypesDefaultOnPreservesDoubleNanNegZeroCiBytesTemporalAndNumeric) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_rptext_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto exec_all = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    if (!res.HasValue()) return {};
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  exec_all(
      "CREATE TABLE re_f (id INT64, d FLOAT64, b BYTES, "
      "ci STRING COLLATE 'und:ci', ts TIMESTAMP, dt DATETIME, "
      "iv INTERVAL, num NUMERIC)");
  exec_all(
      "CREATE TABLE re_d (id INT64, tag INT64, d FLOAT64, b BYTES, "
      "ci STRING COLLATE 'und:ci', ts TIMESTAMP, dt DATETIME, "
      "iv INTERVAL, num NUMERIC)");
  // Insert selective dim rows covering -0.0/+0.0 folding, NaN exclusion,
  // NULL exclusion, case-insensitive string folding, BYTES, temporal types,
  // and NUMERIC (excluded from RPT, still exact via HashJoin).
  exec_all(
      "INSERT INTO re_d VALUES "
      "(1, 1, -0.0, b'ab', 'Alpha', TIMESTAMP '2026-01-01 00:00:00+00', "
      " DATETIME '2026-01-01 12:00:00', INTERVAL 1 DAY, NUMERIC '1.50'),"
      "(2, 1, CAST('NaN' AS FLOAT64), b'cd', 'Beta', "
      " TIMESTAMP '2026-01-02 00:00:00+00', DATETIME '2026-01-02 12:00:00', "
      " INTERVAL 2 DAY, NUMERIC '2.50'),"
      "(3, 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL),"
      "(4, 0, 99.5, b'zz', 'Other', TIMESTAMP '2026-01-03 00:00:00+00', "
      " DATETIME '2026-01-03 12:00:00', INTERVAL 3 DAY, NUMERIC '3.50')");
  exec_all(
      "INSERT INTO re_f VALUES "
      "(10, 0.0, b'ab', 'ALPHA', TIMESTAMP '2026-01-01 00:00:00+00', "
      " DATETIME '2026-01-01 12:00:00', INTERVAL 1 DAY, NUMERIC '1.5'),"
      "(11, CAST('NaN' AS FLOAT64), b'cd', 'beta', "
      " TIMESTAMP '2026-01-02 00:00:00+00', DATETIME '2026-01-02 12:00:00', "
      " INTERVAL 2 DAY, NUMERIC '2.50'),"
      "(12, NULL, NULL, NULL, NULL, NULL, NULL, NULL)");
  exec_all(
      "INSERT INTO re_f SELECT n + 100, CAST(n AS FLOAT64) + 10.0, b'xx', "
      "'noise', TIMESTAMP '2026-05-01 00:00:00+00', "
      "DATETIME '2026-05-01 00:00:00', INTERVAL 9 DAY, NUMERIC '9.0' "
      "FROM UNNEST(GENERATE_ARRAY(1, 300)) AS n");
  exec_all("ANALYZE re_f");
  exec_all("ANALYZE re_d");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  ctx = db->BeginReadOnlyContext();

  // DOUBLE (-0.0 matches +0.0; NaN != NaN; NULL != NULL).
  const auto r_dbl = exec_all(
      "SELECT re_f.id FROM re_f JOIN re_d ON re_f.d = re_d.d "
      "WHERE re_d.tag = 1");
  ASSERT_EQ(r_dbl.size(), 1U);
  EXPECT_EQ(r_dbl[0][0], Value(int64_t{10}));

  // BYTES + und:ci VARCHAR + TIMESTAMP + DATETIME + INTERVAL composite join.
  const auto r_ext = exec_all(
      "SELECT re_f.id FROM re_f JOIN re_d "
      "ON re_f.b = re_d.b AND re_f.ci = re_d.ci AND re_f.ts = re_d.ts "
      "AND re_f.dt = re_d.dt AND re_f.iv = re_d.iv "
      "WHERE re_d.tag = 1 ORDER BY re_f.id");
  ASSERT_EQ(r_ext.size(), 2U);
  EXPECT_EQ(r_ext[0][0], Value(int64_t{10}));
  EXPECT_EQ(r_ext[1][0], Value(int64_t{11}));

  // NUMERIC (1.5 == 1.50) stays excluded from RPT and preserves exact parity.
  const auto r_num = exec_all(
      "SELECT re_f.id FROM re_f JOIN re_d ON re_f.num = re_d.num "
      "WHERE re_d.tag = 1 ORDER BY re_f.id");
  ASSERT_EQ(r_num.size(), 2U);
  EXPECT_EQ(r_num[0][0], Value(int64_t{10}));
  EXPECT_EQ(r_num[1][0], Value(int64_t{11}));
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(PipelineRuntimeFactsSqlTest,
     L1bWaveBoundaryReoptTriggersOnStaleStatsSqlAndMatchesExactReference) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_l1b_" + RandomString()));
  SqlEngine engine(*db);
  auto ctx = db->BeginContext();
  const auto exec_all = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    if (!res.HasValue()) return {};
    auto rows = res.Value().Collect();
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  exec_all("CREATE TABLE l1b_a (k INT64, pad INT64)");
  exec_all("CREATE TABLE l1b_b (k INT64, val INT64)");
  // Freeze stale stats on l1b_a at 2 rows, analyze l1b_b at 120 rows, then
  // grow l1b_a to 602 distinct keys so Wave-1 GROUP BY diverges >100x.
  exec_all("INSERT INTO l1b_a VALUES (1, 10), (2, 20)");
  exec_all("ANALYZE l1b_a");
  exec_all(
      "INSERT INTO l1b_b SELECT n, n * 7 "
      "FROM UNNEST(GENERATE_ARRAY(1, 120)) AS n");
  exec_all("ANALYZE l1b_b");
  exec_all(
      "INSERT INTO l1b_a SELECT n + 2, n "
      "FROM UNNEST(GENERATE_ARRAY(1, 600)) AS n");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  ctx = db->BeginReadOnlyContext();
  const std::string sql =
      "SELECT sub.k, l1b_b.val "
      "FROM (SELECT k, COUNT(*) AS c FROM l1b_a GROUP BY k) AS sub "
      "INNER JOIN l1b_b ON sub.k = l1b_b.k "
      "ORDER BY sub.k";

  const uint64_t before_trig = PipelineLowering::L1bStats().triggered;
  const auto explain_rows = exec_all("EXPLAIN ANALYZE " + sql);
  std::string explain_text;
  for (const Row& r : explain_rows) {
    explain_text += r[0].AsString();
    explain_text += '\n';
  }
  EXPECT_NE(explain_text.find("L1bWaveReopt("), std::string::npos)
      << explain_text;
  EXPECT_NE(explain_text.find("triggered=true"), std::string::npos)
      << explain_text;
  EXPECT_NE(explain_text.find("actual=602"), std::string::npos) << explain_text;
  EXPECT_GT(PipelineLowering::L1bStats().triggered, before_trig);

  const auto rows = exec_all(sql);
  ASSERT_EQ(rows.size(), 120U);
  for (size_t i = 0; i < 120U; ++i) {
    const int64_t k = static_cast<int64_t>(i + 1);
    EXPECT_EQ(rows[i][0], Value(k));
    EXPECT_EQ(rows[i][1], Value(k * 7));
  }
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
}

}  // namespace
}  // namespace tinylamb

// Blocking stages drive every sink with a single worker, so the reported DOP
// must be 1 even when the grant would permit more.
TEST(PipelineContextDopTest, ReportsTheWorkerCountActuallyUsed) {
  tinylamb::PipelineContext ctx(nullptr, tinylamb::QueryMemoryGrant(), 4);
  const tinylamb::PipelineExecutionMetrics m = ctx.Snapshot();
  EXPECT_EQ(m.effective_dop, 1U);
  EXPECT_EQ(m.permitted_dop, 4U);
}
