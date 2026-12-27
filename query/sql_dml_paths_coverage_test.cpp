/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// SQL coverage for DML execution paths (executor/insert.cpp and the
// UPDATE/DELETE paths): multi-row inserts, PK re-insert semantics, expression
// assignments, filtered updates/deletes, DML followed by reads in one
// transaction, and catalog errors.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {
std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  StatusOr<QueryResult> result = engine->Execute(*ctx, sql);
  if (!result.HasValue()) {
    if (engine->LastError().empty()) {
      result = engine->Execute(*ctx, sql);
    }
    if (!result.HasValue()) {
      throw std::runtime_error(engine->LastError());
    }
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
}  // namespace

class SqlDmlPathsCoverageTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ =
        Database::Create("sql_dml_paths_test-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  std::vector<Row> Query(const std::string& sql) {
    // One engine wrapper per statement mirrors production call patterns and
    // keeps cases independent of prepared-plan cache state left by earlier
    // statements in this fixture.
    SqlEngine engine(*database_);
    return RunSql(&engine, context_.get(), sql);
  }
  void ExpectRows(const std::string& sql, const std::vector<Row>& expected) {
    SCOPED_TRACE(sql);
    const auto rows = Query(sql);
    ASSERT_EQ(rows.size(), expected.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      EXPECT_EQ(rows[i], expected[i]);
    }
  }
  void ExpectError(const std::string& sql) {
    SCOPED_TRACE(sql);
    EXPECT_THROW({ Query(sql); }, std::exception);
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(SqlDmlPathsCoverageTest, InsertVariantsAndImmediateReads) {
  Query("CREATE TABLE t (k INT64, v STRING(MAX))");
  Query("INSERT INTO t VALUES (1, 'one')");
  Query("INSERT INTO t VALUES (2, 'two'), (3, 'three')");
  // Explicit column list, in schema order.
  Query("INSERT INTO t (k, v) VALUES (4, 'four')");
  // Reads see the same transaction's writes.
  ExpectRows("SELECT k FROM t ORDER BY k", {Row({Value(1)}), Row({Value(2)}),
                                            Row({Value(3)}), Row({Value(4)})});
  ExpectError("INSERT INTO missing_table VALUES (1)");
}

TEST_F(SqlDmlPathsCoverageTest, PrimaryKeyReinsertSemantics) {
  // A table-level single-column PRIMARY KEY (k) is enforced exactly like the
  // column-level `k INT64 PRIMARY KEY` spelling: re-inserting the key fails.
  Query("CREATE TABLE t (k INT64 NOT NULL, v STRING(MAX), PRIMARY KEY (k))");
  Query("INSERT INTO t VALUES (1, 'first')");
  ExpectError("INSERT INTO t VALUES (1, 'second')");
  ExpectRows("SELECT k, v FROM t ORDER BY v",
             {Row({Value(1), Value(std::string("first"))})});
}

TEST_F(SqlDmlPathsCoverageTest, UpdateWithPredicatesAndExpressions) {
  Query("CREATE TABLE t (k INT64, v STRING(MAX))");
  Query("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')");
  Query("UPDATE t SET v = 'z' WHERE k >= 2");
  ExpectRows("SELECT k, v FROM t ORDER BY k",
             {Row({Value(1), Value(std::string("a"))}),
              Row({Value(2), Value(std::string("z"))}),
              Row({Value(3), Value(std::string("z"))})});
  // SET with an expression referencing the row's own columns.
  Query("UPDATE t SET k = k * 10 WHERE k = 1");
  ExpectRows("SELECT k FROM t ORDER BY k",
             {Row({Value(2)}), Row({Value(3)}), Row({Value(10)})});
  // A predicate matching nothing changes nothing.
  Query("UPDATE t SET v = 'nope' WHERE k > 1000");
  ExpectRows("SELECT COUNT(*) FROM t WHERE v = 'nope'", {Row({Value(0)})});
}

TEST_F(SqlDmlPathsCoverageTest, DeletePredicatesAndRemainingRows) {
  Query("CREATE TABLE t (k INT64, v STRING(MAX))");
  Query("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')");
  Query("DELETE FROM t WHERE k <= 2");
  ExpectRows("SELECT k FROM t ORDER BY k", {Row({Value(3)}), Row({Value(4)})});
  // Deleting a predicate that matches nothing leaves the table intact.
  Query("DELETE FROM t WHERE k > 1000");
  ExpectRows("SELECT COUNT(*) FROM t", {Row({Value(2)})});
  Query("DELETE FROM t");
  ExpectRows("SELECT COUNT(*) FROM t", {Row({Value(0)})});
}

TEST_F(SqlDmlPathsCoverageTest, DmlOnSecondTableKeepsScansIndependent) {
  Query("CREATE TABLE a (k INT64)");
  Query("CREATE TABLE b (k INT64)");
  Query("INSERT INTO a VALUES (1), (2)");
  Query("INSERT INTO b VALUES (3)");
  Query("UPDATE b SET k = (SELECT MAX(k) FROM a)");
  ExpectRows("SELECT k FROM b", {Row({Value(2)})});
  Query("DELETE FROM a WHERE k = (SELECT MIN(k) FROM a)");
  ExpectRows("SELECT k FROM a ORDER BY k", {Row({Value(2)})});
}

// A duplicate SET target names a real column: the per-column loop adopts the
// first entry and leaves the second unconsumed, so the residual check used to
// answer "target not found: a" for a column that exists (and on a single-column
// table it fell into the proto path and blamed the TEXT payload). Both are
// second-order lies about a duplicate assignment.
TEST_F(SqlDmlPathsCoverageTest, DuplicateSetTargetReportsDuplicateNotMissing) {
  Query("CREATE TABLE m (a INT64, b INT64)");
  Query("INSERT INTO m VALUES (1, 2)");
  const auto message_of = [this](const std::string& sql) {
    try {
      Query(sql);
      return std::string("<no error>");
    } catch (const std::runtime_error& error) {
      return std::string(error.what());
    }
  };
  const std::string twice = message_of("UPDATE m SET a = 5, a = 6");
  EXPECT_NE(twice.find("appears more than once"), std::string::npos) << twice;
  EXPECT_EQ(twice.find("not found"), std::string::npos) << twice;
  // A case-variant spelling of the same column is the same duplicate.
  const std::string twice_case = message_of("UPDATE m SET a = 5, A = 6");
  EXPECT_NE(twice_case.find("appears more than once"), std::string::npos)
      << twice_case;
  // Single-column (proto) table: the duplicate must not be re-labelled as a
  // malformed TEXT payload.
  Query("CREATE TABLE s1 (k INT64)");
  Query("INSERT INTO s1 VALUES (1)");
  const std::string twice_single = message_of("UPDATE s1 SET k = 5, k = 6");
  EXPECT_NE(twice_single.find("appears more than once"), std::string::npos)
      << twice_single;
  EXPECT_EQ(twice_single.find("malformed proto"), std::string::npos)
      << twice_single;
  // A genuinely unknown target is still a missing-column diagnostic.
  const std::string missing = message_of("UPDATE m SET zz = 5");
  EXPECT_NE(missing.find("target not found"), std::string::npos) << missing;
  // Nothing was modified by the rejected statements.
  ExpectRows("SELECT a, b FROM m", {Row({Value(1), Value(2)})});
}

// A STRUCT-shaped text INSERT into a multi-column table expands member-wise,
// and its string members must decode the full JSON escape set. The local
// decoder handled only \n \t \r and dropped the backslash of anything else, so
// "caf\u00e9" was silently stored as the literal text "cafu00e9".
TEST_F(SqlDmlPathsCoverageTest, StructTextInsertDecodesJsonEscapes) {
  Query("CREATE TABLE j2 (a STRING(MAX), b INT64)");
  // The SQL literal's doubled backslash reaches the decoder as one backslash.
  Query(R"(INSERT INTO j2 VALUES ('{"caf\\u00e9", 2}'))");
  ExpectRows("SELECT a, b FROM j2",
             {Row({Value(std::string("caf\xC3\xA9")), Value(2)})});
  // The short escapes, including the \b / \f forms that were missing.
  // (Two columns, like j2: a one-column table takes the quoted text as an
  // ordinary STRING literal, never as a struct row.)
  Query("CREATE TABLE j3 (s STRING(MAX), n INT64)");
  Query(R"(INSERT INTO j3 VALUES ('{"a\\tb\\fc", 1}'))");
  ExpectRows("SELECT s FROM j3 WHERE n = 1",
             {Row({Value(std::string("a\tb\fc"))})});
  // A surrogate pair decodes to its astral code point (U+1F600).
  Query(R"(INSERT INTO j3 VALUES ('{"\\ud83d\\ude00", 2}'))");
  ExpectRows("SELECT s FROM j3 WHERE n = 2",
             {Row({Value(std::string("\xF0\x9F\x98\x80"))})});
}

TEST_F(SqlDmlPathsCoverageTest, NestedArrayInsertSelectSeesOuterRowScope) {
  Query("CREATE TABLE na (k INT64, arr ARRAY<INT64>)");
  Query("INSERT INTO na VALUES (1, [10]), (2, [20])");

  Query(
      "UPDATE na SET (INSERT arr SELECT x + k FROM UNNEST([100]) AS x) "
      "WHERE k = 1");

  ExpectRows("SELECT x FROM na, UNNEST(na.arr) AS x WHERE na.k = 1 ORDER BY x",
             {Row({Value(10)}), Row({Value(101)})});
  ExpectRows("SELECT x FROM na, UNNEST(na.arr) AS x WHERE na.k = 2 ORDER BY x",
             {Row({Value(20)})});
}

TEST_F(SqlDmlPathsCoverageTest,
       InsertInvalidDateLiteralReturnsInvalidArgument) {
  Query("CREATE TABLE dt (k INT64, d DATE)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  SqlEngine engine(*database_);

  {
    auto ctx = database_->BeginContext();
    StatusOr<QueryResult> res =
        engine.Execute(ctx, "INSERT INTO dt VALUES (1, 'not-a-date')");
    EXPECT_FALSE(res.HasValue());
    EXPECT_EQ(res.GetStatus(), Status::kInvalidArgument);
    EXPECT_NE(engine.LastError().find('d'), std::string::npos)
        << engine.LastError();
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }

  {
    auto ctx = database_->BeginContext();
    StatusOr<QueryResult> valid =
        engine.Execute(ctx, "INSERT INTO dt VALUES (1, '2026-01-15')");
    ASSERT_TRUE(valid.HasValue()) << engine.LastError();
    QueryResult drained = valid.MoveValue();
    drained.Drain();
    ASSERT_EQ(drained.GetStatus(), Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  {
    auto ctx = database_->BeginContext();
    StatusOr<QueryResult> cached_invalid =
        engine.Execute(ctx, "INSERT INTO dt VALUES (2, '2026-13-45')");
    EXPECT_FALSE(cached_invalid.HasValue());
    EXPECT_EQ(cached_invalid.GetStatus(), Status::kInvalidArgument);
    EXPECT_NE(engine.LastError().find('d'), std::string::npos)
        << engine.LastError();
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  ExpectRows("SELECT k, d FROM dt",
             {Row({Value(1), Value::Date("2026-01-15")})});
}

TEST_F(SqlDmlPathsCoverageTest, AnalyzeRunsUnderQueryMemoryGrantAndCleansUp) {
  Query("CREATE TABLE an_t (id INT64, v INT64, s STRING)");
  Query(
      "INSERT INTO an_t SELECT n, MOD(n, 17), "
      "CONCAT('payload_', CAST(n AS STRING)) "
      "FROM UNNEST(GENERATE_ARRAY(1, 200)) AS n");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_.reset();

  ScopedEnvVar no_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  ScopedEnvVar no_wait("TINYLAMB_GRANT_WAIT_TIMEOUT_MS", "0");
  ProcessMemoryBudget& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore_budget([&] { budget.ResetForTest(0); });
  budget.ResetForTest(/*limit_bytes=*/32ULL << 20, /*storage_limit_bytes=*/0,
                      /*columnar_limit_bytes=*/0, /*check_rss_pressure=*/false);
  const size_t qmax = budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  ASSERT_GT(qmax, size_t{64} << 10);
  const size_t used_before = budget.QueryUsed();

  {
    auto ctx = database_->BeginContext();
    SqlEngine engine(*database_);
    const auto rows = RunSql(&engine, &ctx, "ANALYZE an_t");
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0], Row({Value("ANALYZE"), Value("an_t"), Value(200)}));
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(budget.QueryUsed(), used_before);
  EXPECT_EQ(OocQueryScope::CurrentScope(), nullptr);

  {
    auto ctx = database_->BeginContext();
    SqlEngine engine(*database_);
    const auto missing = engine.Execute(ctx, "ANALYZE no_such_table");
    EXPECT_FALSE(missing.HasValue());
    EXPECT_EQ(missing.GetStatus().GetCode(), StatusCode::kNotExists);
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }
  EXPECT_EQ(budget.QueryUsed(), used_before);
  EXPECT_EQ(OocQueryScope::CurrentScope(), nullptr);

  {
    std::vector<QueryMemoryGrant> held;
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
      held.push_back(g.MoveValue());
    }
    ASSERT_FALSE(held.empty());
    const size_t used_full = budget.QueryUsed();

    auto ctx = database_->BeginContext();
    SqlEngine engine(*database_);
    const auto oom = engine.Execute(ctx, "ANALYZE an_t");
    EXPECT_FALSE(oom.HasValue());
    EXPECT_EQ(oom.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
    EXPECT_EQ(budget.QueryUsed(), used_full);
    EXPECT_EQ(OocQueryScope::CurrentScope(), nullptr);
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);

    for (auto& g : held) {
      g.ReleaseConsumed(g.UsedBytes());
    }
  }
  EXPECT_EQ(budget.QueryUsed(), used_before);

  {
    auto tight_or =
        QueryMemoryCoordinator::Global().AcquireGrant(4096, 4096, 0);
    ASSERT_TRUE(tight_or.HasValue()) << tight_or.GetStatus();
    QueryMemoryGrant tight = tight_or.MoveValue();
    OocQueryMetrics metrics;
    OocQueryScope outer(&metrics, &tight);

    auto ctx = database_->BeginContext();
    SqlEngine engine(*database_);
    const auto oom = engine.Execute(ctx, "ANALYZE an_t");
    EXPECT_FALSE(oom.HasValue());
    EXPECT_EQ(oom.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
    EXPECT_EQ(tight.UsedBytes(), 0U);
    EXPECT_EQ(OocQueryScope::CurrentScope(), &outer);
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }
  EXPECT_EQ(budget.QueryUsed(), used_before);
  EXPECT_EQ(OocQueryScope::CurrentScope(), nullptr);
}

// Every row must match the case-folded value it was assigned.
TEST_F(SqlDmlPathsCoverageTest, StructFieldUpdateKeepsDeclaredCollation) {
  Query(
      "CREATE TABLE ci_s (id INT64 PRIMARY KEY, "
      "s STRUCT<c STRING COLLATE 'und:ci'>)");
  Query(
      "INSERT INTO ci_s VALUES (1, STRUCT('b' AS c)), (2, STRUCT('a' AS c)), "
      "(3, STRUCT('C' AS c))");

  Query("UPDATE ci_s SET s.c = 'B' WHERE id = 2");

  ExpectRows("SELECT COUNT(*) FROM (SELECT DISTINCT s FROM ci_s)",
             {Row({Value(2)})});
  ExpectRows("SELECT COUNT(*) FROM ci_s a JOIN ci_s b ON a.s = b.s",
             {Row({Value(5)})});
  Query("UPDATE ci_s SET s.c = 'D' WHERE id = 1");
  // Byte order would put 'D' before 'c'.
  Query("UPDATE ci_s SET s.c = 'c' WHERE id = 3");
  ExpectRows("SELECT id FROM ci_s ORDER BY s",
             {Row({Value(2)}), Row({Value(3)}), Row({Value(1)})});
  // The field is typed: INSERT rejects this value too.
  ExpectError("UPDATE ci_s SET s.c = 5 WHERE id = 1");
}

TEST_F(SqlDmlPathsCoverageTest, NestedArrayDmlKeepsDeclaredCollation) {
  Query(
      "CREATE TABLE ci_a (id INT64 PRIMARY KEY, "
      "a ARRAY<STRING COLLATE 'und:ci'>)");
  Query("INSERT INTO ci_a VALUES (1, ['b']), (2, ['a']), (3, ['c'])");

  Query("UPDATE ci_a SET (UPDATE a SET a = 'B' WHERE a = 'A') WHERE id = 2");
  Query(
      "UPDATE ci_a SET (INSERT a VALUES ('X')), (DELETE a WHERE a = 'x') "
      "WHERE id = 1");
  Query(
      "UPDATE ci_a SET (DELETE a WHERE TRUE), (INSERT a VALUES ('D')) "
      "WHERE id = 3");

  ExpectRows("SELECT COUNT(*) FROM (SELECT DISTINCT a FROM ci_a)",
             {Row({Value(2)})});
  ExpectRows("SELECT COUNT(*) FROM ci_a x JOIN ci_a y ON x.a = y.a",
             {Row({Value(5)})});
  Query("UPDATE ci_a SET (UPDATE a SET a = 'c' WHERE TRUE) WHERE id = 1");
  ExpectRows("SELECT id FROM ci_a ORDER BY a",
             {Row({Value(2)}), Row({Value(1)}), Row({Value(3)})});
}

TEST_F(SqlDmlPathsCoverageTest, NestedDmlAcceptsSubqueryInWhere) {
  Query("CREATE TABLE na (k INT64, arr ARRAY<INT64>)");
  Query("CREATE TABLE s (k INT64, z INT64)");
  Query("INSERT INTO na VALUES (1, [10]), (2, [20])");
  Query("INSERT INTO s VALUES (1, 1)");

  Query(
      "UPDATE na SET (INSERT arr VALUES (7)) "
      "WHERE EXISTS (SELECT 1 FROM s WHERE s.k = na.k AND 1 / s.z > 0)");

  ExpectRows("SELECT k, ARRAY_LENGTH(arr) FROM na ORDER BY k",
             {Row({Value(1), Value(2)}), Row({Value(2), Value(1)})});
}

// The collector and the statistics codec must agree on the order of nested
// values: 'a' < 'B' and 'b' = 'B' under und:ci, but not byte-wise.
TEST_F(SqlDmlPathsCoverageTest, AnalyzeOrdersNestedCollatedValues) {
  const std::string name = "sql_dml_nested_stats-" + RandomString();
  auto db = Database::Create(name).MoveValue();
  const std::vector<std::pair<std::string, std::string>> tables = {
      {"arr_ci", "ARRAY<STRING COLLATE 'und:ci'>"},
      {"arr_plain", "ARRAY<STRING>"},
      {"st_ci", "STRUCT<c STRING COLLATE 'und:ci'>"},
      {"st_plain", "STRUCT<c STRING>"},
  };
  const auto run = [&](const std::string& sql) {
    SCOPED_TRACE(sql);
    auto ctx = db->BeginContext();
    SqlEngine engine(*db);
    const auto rows = RunSql(&engine, &ctx, sql);
    EXPECT_EQ(ctx.PreCommit(), Status::kSuccess);
    return rows;
  };
  for (const auto& [table, type] : tables) {
    run("CREATE TABLE " + table + " (id INT64, v " + type + ")");
    int id = 0;
    for (const char* text : {"b", "B", "c", "a", "D", "A"}) {
      const std::string literal = "'" + std::string(text) + "'";
      run("INSERT INTO " + table + " VALUES (" + std::to_string(++id) + ", " +
          (type.starts_with("ARRAY") ? "[" + literal + "]"
                                     : "STRUCT(" + literal + " AS c)") +
          ")");
    }

    const auto analyzed = run("ANALYZE " + table);

    ASSERT_EQ(analyzed.size(), 1U);
    EXPECT_EQ(analyzed[0],
              Row({Value("ANALYZE"), Value(std::string(table)), Value(6)}));
  }

  // The persisted form passes the same validation after a restart.
  db.reset();
  db = Database::Create(name).MoveValue();
  for (const auto& [table, type] : tables) {
    const size_t distinct = table.ends_with("_ci") ? 4 : 6;
    auto ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                          ctx.GetStats(table));
    EXPECT_EQ(stats->Rows(), 6U) << table;
    EXPECT_EQ(stats->Column(1).Distinct(), distinct) << table;
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
    const auto pairs = run("SELECT COUNT(*) FROM " + table + " x JOIN " +
                           table + " y ON x.v = y.v");
    ASSERT_EQ(pairs.size(), 1U);
    EXPECT_EQ(pairs[0], Row({Value(distinct == 4 ? 10 : 6)}));
  }
  db->DeleteAll();
}

TEST_F(SqlDmlPathsCoverageTest, CtasDeclaresNestedCollations) {
  Query("CREATE TABLE src (id INT64, v STRING COLLATE 'und:ci')");
  Query("INSERT INTO src VALUES (1, 'a'), (2, 'B')");

  Query("CREATE TABLE c_arr AS SELECT id, [v] AS a FROM src");
  Query(
      "CREATE TABLE c_struct AS SELECT id, STRUCT(v AS c, id AS i) AS s "
      "FROM src");
  Query("CREATE TABLE c_deep AS SELECT id, [STRUCT(v AS c)] AS a FROM src");
  Query("CREATE TABLE c_text AS SELECT id, IF(id > 0, v, NULL) AS t FROM src");

  // Statistics order values by the declared type; 'a' < 'B' only under und:ci.
  for (const char* table : {"c_arr", "c_struct", "c_deep", "c_text"}) {
    ExpectRows(std::string("ANALYZE ") + table,
               {Row({Value("ANALYZE"), Value(table), Value(2)})});
  }
  // Later writes conform to the derived type.
  Query("INSERT INTO c_arr VALUES (3, ['b'])");
  Query("INSERT INTO c_struct VALUES (3, STRUCT('b' AS c, 2 AS i))");
  Query("INSERT INTO c_deep VALUES (3, [STRUCT('b' AS c)])");
  Query("INSERT INTO c_text VALUES (3, 'b')");
  for (const auto& [table, col] :
       std::vector<std::pair<std::string, std::string>>{{"c_arr", "a"},
                                                        {"c_struct", "s"},
                                                        {"c_deep", "a"},
                                                        {"c_text", "t"}}) {
    ExpectRows(
        "SELECT COUNT(*) FROM (SELECT DISTINCT " + col + " FROM " + table + ")",
        {Row({Value(2)})});
    ExpectRows("SELECT COUNT(*) FROM " + table + " x JOIN " + table +
                   " y ON x." + col + " = y." + col,
               {Row({Value(5)})});
  }
}

TEST_F(SqlDmlPathsCoverageTest, CtasLeavesMixedNestedCollationsUndeclared) {
  const std::string ci = "COLLATE('a', 'und:ci')";

  Query("CREATE TABLE m_arr AS SELECT 1 AS id, [" + ci +
        "] AS a UNION ALL SELECT 2, ['A'] UNION ALL SELECT 3, ['B']");
  Query("CREATE TABLE m_struct AS SELECT 1 AS id, STRUCT(" + ci +
        " AS c) AS s UNION ALL SELECT 2, STRUCT('A' AS c) "
        "UNION ALL SELECT 3, STRUCT('B' AS c)");

  for (const char* table : {"m_arr", "m_struct"}) {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, stored,
                          context_->GetTable(table));
    EXPECT_FALSE(stored->GetSchema().GetColumn(1).HasNestedType()) << table;
    ExpectRows(std::string("ANALYZE ") + table,
               {Row({Value("ANALYZE"), Value(table), Value(3)})});
  }
  // All rows compare alike, by bytes.
  ExpectRows("SELECT COUNT(*) FROM m_arr x JOIN m_arr y ON x.a = y.a",
             {Row({Value(3)})});
  ExpectRows("SELECT COUNT(*) FROM m_struct x JOIN m_struct y ON x.s = y.s",
             {Row({Value(3)})});
  ExpectRows("SELECT COUNT(*) FROM (SELECT DISTINCT a FROM m_arr)",
             {Row({Value(3)})});
}

TEST_F(SqlDmlPathsCoverageTest,
       CtasAndMvStripNestedCollationsOnUndeclaredColumns) {
  Query(
      "CREATE TABLE ctas1 AS "
      "SELECT STRUCT(COLLATE('a', 'und:ci') AS c, CAST(NULL AS INT64) AS n) "
      "AS s");
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, stored,
                          context_->GetTable("ctas1"));
    EXPECT_FALSE(stored->GetSchema().GetColumn(0).HasNestedType());
  }
  // Stripped tag means binary equality ('a' != 'A').
  ExpectRows("SELECT s.c = 'A' FROM ctas1", {Row({Value(0)})});
  ExpectRows("SELECT s.c = 'a' FROM ctas1", {Row({Value(1)})});
  Query("INSERT INTO ctas1 VALUES (STRUCT('A', 1))");
  const auto ordered = Query("SELECT s FROM ctas1 ORDER BY s");
  ASSERT_EQ(ordered.size(), 2U);
  ExpectRows("ANALYZE ctas1",
             {Row({Value("ANALYZE"), Value("ctas1"), Value(2)})});

  Query(
      "CREATE TABLE ctas_arr_null AS SELECT 1 AS id, [CAST(NULL AS STRING)] AS "
      "a");
  Query("INSERT INTO ctas_arr_null VALUES (2, ['A'])");
  ExpectRows("SELECT id FROM ctas_arr_null ORDER BY a",
             {Row({Value(1)}), Row({Value(2)})});
  ExpectRows("ANALYZE ctas_arr_null",
             {Row({Value("ANALYZE"), Value("ctas_arr_null"), Value(2)})});

  Query("CREATE TABLE ctas_arr_empty AS SELECT 1 AS id, ARRAY<STRING>[] AS a");
  Query("INSERT INTO ctas_arr_empty VALUES (2, ['A'])");
  ExpectRows("SELECT id FROM ctas_arr_empty ORDER BY a",
             {Row({Value(1)}), Row({Value(2)})});
  ExpectRows("ANALYZE ctas_arr_empty",
             {Row({Value("ANALYZE"), Value("ctas_arr_empty"), Value(2)})});

  Query(
      "CREATE MATERIALIZED VIEW mv_null_field AS "
      "SELECT 1 AS id, "
      "STRUCT(COLLATE('a', 'und:ci') AS c, CAST(NULL AS INT64) AS n) AS s");
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, stored,
                          context_->GetTable("mv_null_field"));
    EXPECT_FALSE(stored->GetSchema().GetColumn(1).HasNestedType());
  }
  ExpectRows("SELECT s.c = 'A' FROM mv_null_field", {Row({Value(0)})});
  ExpectRows("SELECT s.c = 'a' FROM mv_null_field", {Row({Value(1)})});
  ExpectRows("SELECT id FROM mv_null_field ORDER BY s", {Row({Value(1)})});
  ExpectRows("ANALYZE mv_null_field",
             {Row({Value("ANALYZE"), Value("mv_null_field"), Value(1)})});
}

TEST_F(SqlDmlPathsCoverageTest, MaterializedViewRefreshToleratesRowCollation) {
  Query("CREATE TABLE src (id INT64, v STRING COLLATE 'und:ci')");
  Query(
      "CREATE MATERIALIZED VIEW mv AS "
      "SELECT id, IF(id > 0, v, NULL) AS t FROM src");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  // The first fill had no rows to observe a collation on, the next one does,
  // and the last one has none again.
  for (const char* change :
       {"INSERT INTO src VALUES (1, 'a')", "DELETE FROM src WHERE TRUE"}) {
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    Query(change);
    Query("REFRESH MATERIALIZED VIEW mv");
    ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  }

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  ExpectRows("SELECT COUNT(*) FROM mv", {Row({Value(0)})});
}

TEST_F(SqlDmlPathsCoverageTest,
       MaterializedViewRefreshRejectsNestedSchemaAndCollationChanges) {
  auto refresh_status = [&](const std::string& mv) {
    SqlEngine engine(*database_);
    auto res = engine.Execute(*context_, "REFRESH MATERIALIZED VIEW " + mv);
    if (!res.HasValue()) {
      return res.GetStatus().GetCode();
    }
    QueryResult drained = res.MoveValue();
    Row row;
    while (drained.Next(&row)) {
      row = Row();
    }
    return drained.GetStatus().GetCode();
  };

  // Undeclared ARRAY on empty MV -> ARRAY<STRING COLLATE 'und:ci'> fails
  // closed so InsertInto never silently strips the nested collation.
  Query("CREATE TABLE src_empty (id INT64, v STRING COLLATE 'und:ci')");
  Query(
      "CREATE MATERIALIZED VIEW mv_empty_arr AS SELECT id, [v] AS a FROM "
      "src_empty");
  Query("INSERT INTO src_empty VALUES (1, 'a')");
  EXPECT_EQ(refresh_status("mv_empty_arr"), StatusCode::kConflicts);

  // STRUCT<c STRING COLLATE 'und:ci'> -> mixed and -> binary.
  Query("CREATE TABLE src (id INT64, ci BOOL, v STRING)");
  Query("INSERT INTO src VALUES (1, true, 'a')");
  Query(
      "CREATE MATERIALIZED VIEW mv1 AS "
      "SELECT id, "
      "IF(ci, STRUCT(COLLATE(v, 'und:ci') AS c), STRUCT(v AS c)) AS s "
      "FROM src");
  Query("INSERT INTO src VALUES (2, false, 'B')");
  EXPECT_EQ(refresh_status("mv1"), StatusCode::kConflicts);
  ExpectRows("SELECT id, s = STRUCT('b' AS c) FROM mv1 ORDER BY id",
             {Row({Value(1), Value(0)})});
  Query("DELETE FROM src WHERE id = 1");
  EXPECT_EQ(refresh_status("mv1"), StatusCode::kConflicts);

  // ARRAY<STRING COLLATE 'und:ci'> -> mixed and -> binary.
  Query("CREATE TABLE src_arr (id INT64, ci BOOL, v STRING)");
  Query("INSERT INTO src_arr VALUES (1, true, 'a')");
  Query(
      "CREATE MATERIALIZED VIEW mv_arr AS "
      "SELECT id, IF(ci, [COLLATE(v, 'und:ci')], [v]) AS a FROM src_arr");
  Query("INSERT INTO src_arr VALUES (2, false, 'B')");
  EXPECT_EQ(refresh_status("mv_arr"), StatusCode::kConflicts);
  Query("DELETE FROM src_arr WHERE id = 1");
  EXPECT_EQ(refresh_status("mv_arr"), StatusCode::kConflicts);
  // Empty refresh carries no contradicting rows and succeeds.
  Query("DELETE FROM src_arr WHERE TRUE");
  EXPECT_EQ(refresh_status("mv_arr"), StatusCode::kSuccess);

  // ARRAY<STRING> (binary) -> ARRAY<STRING COLLATE 'und:ci'>.
  Query("CREATE TABLE src_arr_bin (id INT64, ci BOOL, v STRING)");
  Query("INSERT INTO src_arr_bin VALUES (1, false, 'a')");
  Query(
      "CREATE MATERIALIZED VIEW mv_arr_bin AS "
      "SELECT id, IF(ci, [COLLATE(v, 'und:ci')], [v]) AS a FROM src_arr_bin");
  Query("DELETE FROM src_arr_bin WHERE id = 1");
  Query("INSERT INTO src_arr_bin VALUES (2, true, 'B')");
  EXPECT_EQ(refresh_status("mv_arr_bin"), StatusCode::kConflicts);

  // STRUCT field addition and field type change.
  Query("CREATE TABLE st_src (id INT64, s STRUCT<a INT64>)");
  Query("INSERT INTO st_src VALUES (1, STRUCT(10))");
  Query("CREATE MATERIALIZED VIEW mv_st AS SELECT id, s FROM st_src");
  Query("DROP TABLE st_src");
  Query("CREATE TABLE st_src (id INT64, s STRUCT<a INT64, b INT64>)");
  Query("INSERT INTO st_src VALUES (1, STRUCT(10, 20))");
  EXPECT_EQ(refresh_status("mv_st"), StatusCode::kConflicts);
  Query("DROP TABLE st_src");
  Query("CREATE TABLE st_src (id INT64, s STRUCT<a STRING>)");
  Query("INSERT INTO st_src VALUES (1, STRUCT('x'))");
  EXPECT_EQ(refresh_status("mv_st"), StatusCode::kConflicts);
}

TEST_F(SqlDmlPathsCoverageTest,
       MaterializedViewTracksSelfShadowingCteAndNestedJoinDeps) {
  auto has_dep = [](const Database::MaterializedViewMeta& meta,
                    const std::string& name) {
    return std::ranges::any_of(
        meta.base_deps, [&](const Database::MaterializedViewBaseDep& dep) {
          return dep.table_name == name;
        });
  };
  auto commit_and_begin = [&] {
    ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  };

  Query("CREATE TABLE dim (d_sk INT64, m INT64)");
  Query("INSERT INTO dim VALUES (1, 100)");
  Query("CREATE TABLE other_tbl (d_sk INT64, m INT64)");
  Query("INSERT INTO other_tbl VALUES (7, 700)");
  Query(
      "CREATE MATERIALIZED VIEW mv_shadow AS "
      "WITH dim AS (SELECT d_sk, m FROM dim) SELECT d_sk, m FROM dim");
  Query(
      "CREATE MATERIALIZED VIEW mv_outer_shadow AS "
      "WITH dim AS (SELECT d_sk, m FROM other_tbl) "
      "SELECT * FROM ("
      "  WITH dim AS (SELECT d_sk, m FROM dim) SELECT d_sk, m FROM dim"
      ")");
  commit_and_begin();

  Database::MaterializedViewMeta shadow_meta;
  ASSIGN_OR_ASSERT_FAIL(
      bool, shadow_fresh,
      database_->IsMaterializedViewFresh(*context_, "mv_shadow", &shadow_meta));
  EXPECT_TRUE(shadow_fresh);
  EXPECT_TRUE(has_dep(shadow_meta, "dim"));

  Database::MaterializedViewMeta outer_meta;
  ASSIGN_OR_ASSERT_FAIL(bool, outer_fresh,
                        database_->IsMaterializedViewFresh(
                            *context_, "mv_outer_shadow", &outer_meta));
  EXPECT_TRUE(outer_fresh);
  EXPECT_TRUE(has_dep(outer_meta, "other_tbl"));
  EXPECT_FALSE(has_dep(outer_meta, "dim"));

  for (const char* dml : {"INSERT INTO dim VALUES (2, 200)",
                          "UPDATE dim SET m = 300 WHERE d_sk = 2",
                          "DELETE FROM dim WHERE d_sk = 2"}) {
    SCOPED_TRACE(dml);
    Query(dml);
    commit_and_begin();
    ASSIGN_OR_ASSERT_FAIL(
        bool, fresh_after_dml,
        database_->IsMaterializedViewFresh(*context_, "mv_shadow"));
    EXPECT_FALSE(fresh_after_dml);
    Query("REFRESH MATERIALIZED VIEW mv_shadow");
    commit_and_begin();
    ASSIGN_OR_ASSERT_FAIL(
        bool, fresh_after_refresh,
        database_->IsMaterializedViewFresh(*context_, "mv_shadow"));
    EXPECT_TRUE(fresh_after_refresh);
  }

  Query("CREATE TABLE t1 (k INT64, a INT64)");
  Query("CREATE TABLE t2 (k INT64, b INT64)");
  Query("CREATE TABLE t3 (k INT64, c INT64)");
  Query("INSERT INTO t1 VALUES (1, 10)");
  Query("INSERT INTO t2 VALUES (1, 20)");
  Query("INSERT INTO t3 VALUES (1, 30)");
  Query(
      "CREATE MATERIALIZED VIEW mv_nested AS "
      "SELECT t1.k, t1.a, t2.b, t3.c "
      "FROM (t1 JOIN t2 ON t1.k = t2.k) JOIN t3 ON t2.k = t3.k");
  commit_and_begin();

  Database::MaterializedViewMeta nested_meta;
  ASSIGN_OR_ASSERT_FAIL(
      bool, nested_fresh,
      database_->IsMaterializedViewFresh(*context_, "mv_nested", &nested_meta));
  EXPECT_TRUE(nested_fresh);
  EXPECT_TRUE(has_dep(nested_meta, "t1"));
  EXPECT_TRUE(has_dep(nested_meta, "t2"));
  EXPECT_TRUE(has_dep(nested_meta, "t3"));

  for (const char* dml :
       {"INSERT INTO t1 VALUES (2, 11)", "UPDATE t2 SET b = 22 WHERE k = 1",
        "DELETE FROM t3 WHERE k = 1"}) {
    SCOPED_TRACE(dml);
    Query(dml);
    commit_and_begin();
    ASSIGN_OR_ASSERT_FAIL(
        bool, fresh_after_dml,
        database_->IsMaterializedViewFresh(*context_, "mv_nested"));
    EXPECT_FALSE(fresh_after_dml);
    Query("REFRESH MATERIALIZED VIEW mv_nested");
    commit_and_begin();
    ASSIGN_OR_ASSERT_FAIL(
        bool, fresh_after_refresh,
        database_->IsMaterializedViewFresh(*context_, "mv_nested"));
    EXPECT_TRUE(fresh_after_refresh);
  }
}

// Subqueries the optimizer cannot turn into a join run row by row instead of
// failing with "query expression requires relational evaluation".
TEST_F(SqlDmlPathsCoverageTest, UndecorrelatedWhereSubqueriesExecute) {
  const std::vector<std::string> predicates = {
      "EXISTS (SELECT 1 FROM s WHERE s.k = t.k AND 1 / s.z > 0)",
      "t.k IN (SELECT s.k FROM s WHERE 1 / s.z > 0)",
      "t.k IN (SELECT s.k FROM s GROUP BY s.k)",
      "t.k IN (SELECT DISTINCT ON (s.k) s.k FROM s ORDER BY s.k)",
      "t.k IN (SELECT s.k FROM s JOIN t t2 USING (k))",
      "EXISTS (SELECT ROW_NUMBER() OVER () FROM s WHERE s.k = t.k)",
      "EXISTS (SELECT s.k FROM s WHERE s.k = t.k GROUP BY s.k "
      "HAVING COUNT(*) > 0)",
      // Decorrelates; the outcome must be the same.
      "EXISTS (SELECT 1 FROM s WHERE s.k = t.k AND s.z > 0)",
      "t.k IN (SELECT s.k FROM s WHERE z > 0)",
  };
  Query("CREATE TABLE t (k INT64, v INT64)");
  Query("CREATE TABLE s (k INT64, z INT64)");
  Query("INSERT INTO s VALUES (1, 1)");
  for (const std::string& predicate : predicates) {
    SCOPED_TRACE(predicate);
    Query("DELETE FROM t WHERE TRUE");
    Query("INSERT INTO t VALUES (1, 10), (2, 20)");

    Query("UPDATE t SET v = 99 WHERE " + predicate);
    ExpectRows("SELECT k, v FROM t ORDER BY k",
               {Row({Value(1), Value(99)}), Row({Value(2), Value(20)})});
    Query("DELETE FROM t WHERE " + predicate);
    ExpectRows("SELECT k, v FROM t ORDER BY k", {Row({Value(2), Value(20)})});
  }
  // An ungrouped aggregate yields a row even without input.
  Query("DELETE FROM t WHERE EXISTS (SELECT MAX(s.k) FROM s WHERE s.k = t.k)");
  ExpectRows("SELECT COUNT(*) FROM t", {Row({Value(0)})});
}

TEST_F(SqlDmlPathsCoverageTest, WhereSubqueryStillRaisesOnReachedRows) {
  Query("CREATE TABLE t (k INT64, v INT64)");
  Query("CREATE TABLE s (k INT64, z INT64)");
  Query("INSERT INTO t VALUES (1, 10), (2, 20)");
  Query("INSERT INTO s VALUES (1, 1), (3, 0)");
  const std::string exists =
      "EXISTS (SELECT 1 FROM s WHERE s.k = t.k AND 1 / s.z > 0)";
  const auto error_of = [&](const std::string& sql) -> std::string {
    try {
      Query(sql);
    } catch (const std::exception& e) {
      return e.what();
    }
    return "";
  };

  // No row of `t` reaches the zero divisor through EXISTS; IN evaluates every
  // row of its uncorrelated body, exactly as SELECT does.
  Query("UPDATE t SET v = 99 WHERE " + exists);
  ExpectRows("SELECT v FROM t ORDER BY k",
             {Row({Value(99)}), Row({Value(20)})});
  const std::string in = "t.k IN (SELECT s.k FROM s WHERE 1 / s.z > 0)";
  for (const std::string& sql :
       {"SELECT k FROM t WHERE " + in, "UPDATE t SET v = 0 WHERE " + in,
        "DELETE FROM t WHERE " + in}) {
    EXPECT_NE(error_of(sql).find("division by zero"), std::string::npos) << sql;
  }

  Query("INSERT INTO t VALUES (3, 30)");
  for (const std::string& sql : {"UPDATE t SET v = 0 WHERE " + exists,
                                 "DELETE FROM t WHERE " + exists}) {
    EXPECT_NE(error_of(sql).find("division by zero"), std::string::npos) << sql;
  }
}

namespace {

// Renders integer rows as "1,NULL;2,5" so expectations stay readable.
std::string Flat(const std::vector<Row>& rows) {
  std::string out;
  for (const Row& row : rows) {
    out += out.empty() ? "" : ";";
    for (size_t i = 0; i < row.values_.size(); ++i) {
      const Value& v = row.values_[i];
      out += i == 0 ? "" : ",";
      out += v.IsNull() ? "NULL" : std::to_string(v.value.int_value);
    }
  }
  return out;
}

struct SqlCase {
  std::string sql;
  std::string expected;
};

}  // namespace

class IntegerRowsTest : public SqlDmlPathsCoverageTest {
 protected:
  void ExpectAll(const std::vector<SqlCase>& cases) {
    for (const SqlCase& c : cases) {
      SCOPED_TRACE(c.sql);
      std::string actual;
      EXPECT_NO_THROW(actual = Flat(Query(c.sql)));
      EXPECT_EQ(actual, c.expected);
    }
  }
  std::string ErrorOf(const std::string& sql) {
    try {
      Query(sql);
    } catch (const std::exception& e) {
      return e.what();
    }
    return "";
  }
};

class ParenthesizedJoinScopeTest : public IntegerRowsTest {
 protected:
  void SetUp() override {
    SqlDmlPathsCoverageTest::SetUp();
    if (IsSkipped()) {
      return;
    }
    for (const std::string& sql : {
             "CREATE TABLE t (id INT64, v INT64)",
             "INSERT INTO t VALUES (1, 10), (2, 20)",
             "CREATE TABLE a (id INT64)",
             "INSERT INTO a VALUES (1), (3)",
             "CREATE TABLE a2 (id INT64, x INT64)",
             "INSERT INTO a2 VALUES (1, 10), (2, 11)",
             "CREATE TABLE b2 (id INT64, y INT64)",
             "INSERT INTO b2 VALUES (1, 20), (2, 21)",
             "CREATE TABLE c2 (id INT64, z INT64)",
             "INSERT INTO c2 VALUES (1, 30), (1, 31)",
         }) {
      Query(sql);
    }
  }
};

TEST_F(ParenthesizedJoinScopeTest, CteReferencesInsideParenthesesCount) {
  const std::vector<SqlCase> cases = {
      {"WITH c AS (SELECT id, v FROM t) SELECT a.id, c1.v, c2.v FROM c AS c1 "
       "JOIN (a JOIN c AS c2 ON a.id = c2.id) ON c1.id = a.id",
       "1,10,10"},
      {"WITH c AS (SELECT id, v FROM t) SELECT a.id, c2.v FROM a2 "
       "JOIN (a JOIN c AS c2 ON a.id = c2.id) ON a2.id = a.id",
       "1,10"},
      {"WITH c AS (SELECT id, SUM(v) AS v FROM t GROUP BY id) "
       "SELECT a.id, c1.v, c2.v FROM c AS c1 "
       "JOIN (a JOIN c AS c2 ON a.id = c2.id) ON c1.id = a.id",
       "1,10,10"},
      {"WITH c AS (SELECT id, v FROM t) SELECT a.id FROM a JOIN (a2 JOIN b2 "
       "ON a2.id = b2.id AND a2.id IN (SELECT id FROM c)) ON a.id = a2.id "
       "JOIN c ON c.id = a.id",
       "1"},
      // Declaration order does not matter once the dependency is seen.
      {"WITH p AS (SELECT a.id FROM a JOIN (t JOIN q ON t.id = q.id) "
       "ON a.id = t.id), q AS (SELECT 1 AS id) SELECT * FROM p",
       "1"},
  };

  ExpectAll(cases);
  // A base table of the CTE's name must stay shadowed.
  Query("CREATE TABLE c (id INT64, v INT64)");
  Query("INSERT INTO c VALUES (1, 999), (3, 777)");
  ExpectAll(cases);

  EXPECT_NE(ErrorOf("WITH p AS (SELECT a.id FROM a JOIN (t JOIN q "
                    "ON t.id = q.id) ON a.id = t.id), "
                    "q AS (SELECT id FROM p) SELECT * FROM p")
                .find("cyclic CTE reference among p, q"),
            std::string::npos);
}

TEST_F(ParenthesizedJoinScopeTest, StarAndGroupByReachNestedRelations) {
  const std::string from =
      " FROM a2 JOIN (b2 JOIN c2 ON b2.id = c2.id) ON a2.id = b2.id ";
  ExpectAll({
      {"SELECT b2.*" + from, "1,20;1,20"},
      {"SELECT a2.*, COUNT(*)" + from + "GROUP BY a2.id, a2.x", "1,10,2"},
      {"SELECT c2.*, COUNT(*)" + from + "GROUP BY c2.id, c2.z ORDER BY 2",
       "1,30,1;1,31,1"},
      {"SELECT *, a2.x + 1" + from + "ORDER BY z",
       "1,10,1,20,1,30,11;1,10,1,20,1,31,11"},
      {"SELECT *, COUNT(*)" + from +
           "GROUP BY a2.id, a2.x, b2.id, b2.y, c2.id, c2.z ORDER BY 6",
       "1,10,1,20,1,30,1;1,10,1,20,1,31,1"},
      {"SELECT b2.* EXCEPT (id), COUNT(*)" + from + "GROUP BY b2.y", "20,2"},
  });
  // A nested relation's columns obey the grouping rule like any other.
  EXPECT_NE(ErrorOf("SELECT a2.x, c2.z, COUNT(*)" + from + "GROUP BY a2.x")
                .find("neither grouped nor aggregated"),
            std::string::npos);
  EXPECT_NE(ErrorOf("SELECT zz.*" + from).find("unknown relation"),
            std::string::npos);
}

TEST_F(ParenthesizedJoinScopeTest, SubqueryCorrelatesFromNestedOnCondition) {
  ExpectAll({
      {"SELECT a.id, (SELECT MAX(a2.id) FROM a2 JOIN (b2 JOIN c2 "
       "ON b2.id = c2.id AND c2.z > a.id) ON a2.id = b2.id AND b2.y > a.id "
       "WHERE a2.x > 0) AS m FROM a ORDER BY 1",
       "1,1;3,1"},
  });
}

class UnnestJoinRoutingTest : public IntegerRowsTest {
 protected:
  void SetUp() override {
    SqlDmlPathsCoverageTest::SetUp();
    if (IsSkipped()) {
      return;
    }
    Query("CREATE TABLE f (id INT64)");
    Query("INSERT INTO f VALUES (1), (2), (3)");
    Query("CREATE TABLE b (id INT64, arr ARRAY<INT64>)");
    Query("INSERT INTO b VALUES (1, [10, 20]), (2, [5]), (4, [])");
  }
};

TEST_F(UnnestJoinRoutingTest, OuterJoinsKeepTheirPlaceAroundUnnest) {
  ExpectAll({
      {"WITH c AS (SELECT 1 AS id, [10, 20] AS arr) SELECT f.id, x FROM f "
       "LEFT JOIN c AS a ON f.id = a.id, UNNEST(a.arr) AS x ORDER BY x",
       "1,10;1,20"},
      {"WITH c AS (SELECT 1 AS id, [10, 20] AS arr) SELECT f.id, x FROM f "
       "LEFT JOIN c AS a ON f.id = a.id LEFT JOIN UNNEST(a.arr) AS x "
       "ORDER BY 1, 2",
       "1,10;1,20;2,NULL;3,NULL"},
      {"SELECT b.id, x FROM f RIGHT JOIN b ON f.id = b.id "
       "LEFT JOIN UNNEST(b.arr) AS x ORDER BY 1, 2",
       "1,10;1,20;2,5;4,NULL"},
      {"SELECT b.id, x, f.id FROM b CROSS JOIN UNNEST(b.arr) x "
       "FULL JOIN f ON f.id * 10 = x ORDER BY 1, 2, 3",
       "NULL,NULL,3;1,10,1;1,20,2;2,5,NULL"},
      // The ON condition picks elements before NULL extension.
      {"SELECT f.id, x FROM f LEFT JOIN b ON f.id = b.id "
       "LEFT JOIN UNNEST(b.arr) AS x ON x > 5 ORDER BY 1, 2",
       "1,10;1,20;2,NULL;3,NULL"},
      {"SELECT f.id, b.id, x FROM f "
       "LEFT JOIN (b JOIN UNNEST(b.arr) x ON x > 5) ON f.id = b.id "
       "ORDER BY 1, 2, 3",
       "1,1,10;1,1,20;2,NULL,NULL;3,NULL,NULL"},
      {"SELECT f.id, x FROM f LEFT JOIN b ON f.id = b.id "
       "LEFT JOIN UNNEST(CAST([] AS ARRAY<INT64>)) x ORDER BY 1",
       "1,NULL;2,NULL;3,NULL"},
      {"SELECT f.id, COUNT(x) FROM f LEFT JOIN b ON f.id = b.id "
       "LEFT JOIN UNNEST(b.arr) x GROUP BY f.id ORDER BY 1",
       "1,2;2,1;3,0"},
      {"SELECT f.id, x FROM f LEFT JOIN b TABLESAMPLE BERNOULLI (100 PERCENT) "
       "ON f.id = b.id, UNNEST(b.arr) x ORDER BY x",
       "2,5;1,10;1,20"},
  });
}

TEST_F(UnnestJoinRoutingTest, JoinedLateralAndRecursiveSourcesAreRouted) {
  const std::string r =
      "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r "
      "WHERE n < 3) ";
  ExpectAll({
      {"SELECT f.id, x, l.y FROM f JOIN (b JOIN UNNEST(b.arr) x) "
       "ON f.id = b.id, LATERAL (SELECT f.id + x AS y) l ORDER BY x",
       "2,5,7;1,10,11;1,20,21"},
      {"SELECT f.id, l.y FROM f INNER JOIN b ON f.id = b.id, "
       "LATERAL (SELECT f.id + b.id AS y) AS l ORDER BY 1",
       "1,2;2,4"},
      {"WITH c AS (SELECT id FROM b) SELECT f.id, l.n FROM f "
       "JOIN b ON f.id = b.id, "
       "LATERAL (SELECT COUNT(*) AS n FROM c WHERE c.id >= f.id) l ORDER BY 1",
       "1,3;2,2"},
      {"SELECT x, l.y FROM f JOIN b ON f.id = b.id, UNNEST(b.arr) x, "
       "LATERAL (SELECT x * f.id AS y) l ORDER BY x",
       "5,10;10,10;20,20"},
      {r + "SELECT r.n, x FROM r JOIN b ON r.n = b.id, UNNEST(b.arr) AS x "
           "ORDER BY 1, 2",
       "1,10;1,20;2,5"},
      {r + "SELECT r.n, x FROM r LEFT JOIN b ON r.n = b.id "
           "LEFT JOIN UNNEST(b.arr) AS x ORDER BY 1, 2",
       "1,10;1,20;2,5;3,NULL"},
  });
}

TEST_F(UnnestJoinRoutingTest, UsingJoinsMergeColumnsBesideUnnest) {
  ExpectAll({
      {"SELECT id, x FROM f JOIN b USING (id), UNNEST(b.arr) x ORDER BY 1, 2",
       "1,10;1,20;2,5"},
      {"SELECT * EXCEPT (arr) FROM f JOIN b ON f.id = b.id, UNNEST(b.arr) x "
       "ORDER BY x",
       "2,2,5;1,1,10;1,1,20"},
      {"SELECT id, x FROM f FULL JOIN b USING (id), UNNEST([id, id + 1]) x "
       "ORDER BY 1, 2",
       "1,1;1,2;2,2;2,3;3,3;3,4;4,4;4,5"},
      {"SELECT id, l.y FROM f JOIN b USING (id), "
       "LATERAL (SELECT id * 7 AS y) l ORDER BY 1",
       "1,7;2,14"},
  });
}

TEST_F(UnnestJoinRoutingTest, StarExpandsOnlyItsOwnRelation) {
  ExpectAll({
      {"SELECT f.*, x + 1 AS y FROM f, UNNEST([f.id * 10]) x ORDER BY x",
       "1,11;2,21;3,31"},
      {"SELECT * EXCEPT (id) FROM f, UNNEST([f.id * 10]) x ORDER BY x",
       "10;20;30"},
      {"SELECT f.id * 2, * FROM f, UNNEST([f.id * 10]) x ORDER BY x",
       "2,1,10;4,2,20;6,3,30"},
  });
}

TEST_F(UnnestJoinRoutingTest, WindowClausesKeepSourceQualifiers) {
  ExpectAll({
      {"WITH c AS (SELECT id, arr FROM b) SELECT c.id, x, "
       "ROW_NUMBER() OVER (ORDER BY x) AS rn FROM c, UNNEST(c.arr) x "
       "ORDER BY x",
       "2,5,1;1,10,2;1,20,3"},
      // The CTE shadows the table it reads.
      {"WITH b AS (SELECT id + 100 AS id, arr FROM b) SELECT b.id, x, "
       "ROW_NUMBER() OVER (ORDER BY x) AS rn FROM b, UNNEST(b.arr) x "
       "ORDER BY rn",
       "102,5,1;101,10,2;101,20,3"},
      {"SELECT b.id, x, ROW_NUMBER() OVER (ORDER BY x) AS rn "
       "FROM b, UNNEST(b.arr) x ORDER BY b.id, x",
       "1,10,2;1,20,3;2,5,1"},
      // Both relations expose `id`.
      {"SELECT f.id, b.id, x, "
       "ROW_NUMBER() OVER (PARTITION BY f.id ORDER BY b.id, x) AS rn "
       "FROM f, b, UNNEST(b.arr) x WHERE f.id < 3 "
       "QUALIFY rn >= 2 ORDER BY f.id, b.id, x",
       "1,1,20,2;1,2,5,3;2,1,20,2;2,2,5,3"},
      {"SELECT * EXCEPT (arr), ROW_NUMBER() OVER (ORDER BY f.id, x) AS rn "
       "FROM f JOIN b ON f.id = b.id, UNNEST(b.arr) x ORDER BY rn",
       "1,1,10,1;1,1,20,2;2,2,5,3"},
      // An alias that swaps two columns must not capture a qualified one.
      {"SELECT b.id AS x, x AS id, ROW_NUMBER() OVER (ORDER BY x) AS rn "
       "FROM b, UNNEST(b.arr) x ORDER BY b.id, rn",
       "1,10,2;1,20,3;2,5,1"},
      {"SELECT b.id, x FROM b, UNNEST(b.arr) x "
       "QUALIFY ROW_NUMBER() OVER (PARTITION BY b.id ORDER BY x DESC) = 1 "
       "ORDER BY b.id",
       "1,20;2,5"},
      {"WITH c AS (SELECT id, arr FROM b) SELECT DISTINCT ON (c.id) c.id, x "
       "FROM c, UNNEST(c.arr) x ORDER BY c.id, x DESC",
       "1,20;2,5"},
      {"SELECT DISTINCT ON (f.id, b.id) f.id, b.id, x FROM f, b, "
       "UNNEST(b.arr) x WHERE f.id = 1 ORDER BY f.id, b.id, x",
       "1,1,10;1,2,5"},
      {"SELECT b.id, (SELECT MAX(f.id) FROM f WHERE f.id <= b.id) AS m, "
       "RANK() OVER (ORDER BY b.id) AS r FROM b, UNNEST(b.arr) x "
       "ORDER BY b.id",
       "1,1,1;1,1,1;2,2,3"},
      {"SELECT b.id, SUM(x), RANK() OVER (ORDER BY SUM(x)) FROM b, "
       "UNNEST(b.arr) x GROUP BY b.id ORDER BY b.id",
       "1,30,2;2,5,1"},
      // Unaliased UNNESTs share one name nobody can refer to.
      {"SELECT f.id, ROW_NUMBER() OVER (ORDER BY f.id) AS rn "
       "FROM f, UNNEST([7]), UNNEST([8]) ORDER BY rn",
       "1,1;2,2;3,3"},
      {"SELECT t.id, t.rn FROM (SELECT b.id, ROW_NUMBER() OVER (ORDER BY x) "
       "AS rn FROM b, UNNEST(b.arr) x) t WHERE t.rn > 1 ORDER BY t.rn",
       "1,2;1,3"},
  });
  EXPECT_NE(ErrorOf("SELECT id, ROW_NUMBER() OVER (ORDER BY x) "
                    "FROM f, b, UNNEST(b.arr) x")
                .find("ambiguous column id"),
            std::string::npos);
  SqlEngine engine(*database_);
  RunSql(&engine, context_.get(),
         "SELECT b.id, x + 1, ROW_NUMBER() OVER (ORDER BY x) AS rn "
         "FROM b, UNNEST(b.arr) x");
  const std::vector<std::string> windowed = engine.ResultColumnNames();
  RunSql(&engine, context_.get(),
         "SELECT b.id, x + 1, 1 AS rn FROM b, UNNEST(b.arr) x");
  EXPECT_EQ(windowed, engine.ResultColumnNames());
}

TEST_F(UnnestJoinRoutingTest, UnsupportedShapesNameTheReason) {
  for (const std::string& sql :
       {"SELECT f.id FROM f JOIN (UNNEST([f.id]) u JOIN b ON b.id = u) "
        "ON f.id = u",
        "SELECT f.id FROM f LEFT JOIN b ON f.id = b.nosuch, UNNEST(b.arr) x",
        "SELECT f.id, nosuch FROM f LEFT JOIN b ON f.id = b.id, "
        "UNNEST(b.arr) x"}) {
    const std::string error = ErrorOf(sql);
    EXPECT_FALSE(error.empty()) << sql;
    EXPECT_EQ(error.find("table  not found"), std::string::npos) << sql;
  }
}

class UnnestStructFieldTest : public UnnestJoinRoutingTest {
 protected:
  void SetUp() override {
    UnnestJoinRoutingTest::SetUp();
    if (IsSkipped()) {
      return;
    }
    Query("CREATE TABLE s (id INT64, arr ARRAY<STRUCT<k INT64, v INT64>>)");
    Query(
        "INSERT INTO s VALUES "
        "(1, [STRUCT(10 AS k, 100 AS v), STRUCT(20 AS k, 200 AS v)]), "
        "(2, [STRUCT(5 AS k, 50 AS v)])");
  }
};

TEST_F(UnnestStructFieldTest, ConditionsReadElementFields) {
  ExpectAll({
      {"SELECT s.id, u.k, u.v FROM s LEFT JOIN UNNEST(s.arr) AS u "
       "ON u.k > 15 ORDER BY s.id, u.k",
       "1,20,200;2,NULL,NULL"},
      {"SELECT s.id, u.k, u.v FROM s JOIN UNNEST(s.arr) AS u ON u.k > 15 "
       "ORDER BY s.id, u.k",
       "1,20,200"},
      {"SELECT s.id, u.k, u.v FROM s, UNNEST(s.arr) AS u WHERE u.k > 15",
       "1,20,200"},
      {"SELECT s.id, o FROM s JOIN UNNEST(s.arr) AS u WITH OFFSET o "
       "ON u.k > 5 AND u.o = 0",
       "1,0"},
      {"SELECT u.k, f.id FROM s JOIN UNNEST(s.arr) AS u ON u.v > 60 "
       "LEFT JOIN f ON f.id * 10 = u.k AND f.id < 2 ORDER BY 1",
       "10,1;20,NULL"},
      {"SELECT s.id, SUM(u.v) FROM s, UNNEST(s.arr) AS u WHERE u.k <> 10 "
       "GROUP BY s.id ORDER BY 1",
       "1,200;2,50"},
      {"SELECT u.k, ROW_NUMBER() OVER (ORDER BY u.k DESC) FROM s, "
       "UNNEST(s.arr) AS u WHERE u.v > 50 ORDER BY 1",
       "10,2;20,1"},
      // The subquery's own `u` hides the element.
      {"SELECT u.k FROM s, UNNEST(s.arr) AS u WHERE u.k > 5 AND EXISTS "
       "(SELECT 1 FROM f AS u WHERE u.id = 3) ORDER BY 1",
       "10;20"},
  });
  EXPECT_NE(ErrorOf("SELECT s.id FROM s, UNNEST(s.arr) AS u WHERE u.nosuch > 1")
                .find("nosuch"),
            std::string::npos);
}

TEST_F(UnnestStructFieldTest, QualifiedStarExpandsOneRelation) {
  ExpectAll({
      {"SELECT b.* EXCEPT (arr) FROM b, UNNEST(b.arr) AS x ORDER BY 1",
       "1;1;2"},
      {"SELECT f.* FROM f, UNNEST([7, 8]) AS x WHERE f.id = x - 6 ORDER BY 1",
       "1;2"},
      {"SELECT x.* FROM b, UNNEST(b.arr) AS x ORDER BY 1", "5;10;20"},
      {"SELECT x.* FROM b, UNNEST(b.arr) AS x WITH OFFSET o ORDER BY 1",
       "5,0;10,0;20,1"},
      {"SELECT f.*, COUNT(*) FROM f, UNNEST([7, 8]) AS x GROUP BY f.id "
       "ORDER BY 1",
       "1,2;2,2;3,2"},
      {"SELECT f.* FROM f, UNNEST([7]) AS x "
       "QUALIFY ROW_NUMBER() OVER (ORDER BY f.id DESC) = 1",
       "3"},
  });
}

TEST_F(UnnestStructFieldTest, StarExpandsStructElementsIntoFields) {
  ExpectAll({
      {"SELECT x.* FROM UNNEST([STRUCT(1 AS a, 2 AS b)]) AS x", "1,2"},
      {"SELECT * FROM UNNEST([STRUCT(1 AS a, 2 AS b)]) AS x", "1,2"},
      {"SELECT x.* FROM UNNEST([STRUCT(1 AS a, 2 AS b)]) AS x WITH OFFSET o",
       "1,2,0"},
      {"SELECT x.* EXCEPT (a) FROM UNNEST([STRUCT(1 AS a, 2 AS b)]) AS x", "2"},
      // Joined as a relation of its own.
      {"SELECT * FROM f LEFT JOIN UNNEST([STRUCT(1 AS a, 2 AS b)]) AS x "
       "ON x.a = f.id ORDER BY id",
       "1,1,2;2,NULL,NULL;3,NULL,NULL"},
      {"SELECT x.*, f.id FROM f RIGHT JOIN UNNEST([STRUCT(1 AS a, 2 AS b)]) "
       "AS x WITH OFFSET o ON x.a = f.id",
       "1,2,0,1"},
      {"SELECT * EXCEPT (arr) FROM f JOIN b USING (id), "
       "UNNEST([STRUCT(8 AS k, 9 AS w)]) AS x ORDER BY id",
       "1,8,9;2,8,9"},
      {"SELECT x.a, x.b FROM f JOIN UNNEST([STRUCT(1 AS id, 2 AS b, 3 AS a)]) "
       "AS x USING (id)",
       "3,2"},
      {"SELECT u.* FROM s, UNNEST(s.arr) AS u ORDER BY 1",
       "5,50;10,100;20,200"},
      {"SELECT * EXCEPT (arr) FROM s, UNNEST(s.arr) AS u WITH OFFSET o "
       "ORDER BY k",
       "2,5,50,0;1,10,100,0;1,20,200,1"},
      {"SELECT * EXCEPT (arr) FROM f JOIN s USING (id), UNNEST(s.arr) "
       "ORDER BY k",
       "2,5,50;1,10,100;1,20,200"},
      {"SELECT * EXCEPT (arr) FROM f JOIN s USING (id), UNNEST(s.arr) AS u "
       "QUALIFY RANK() OVER (ORDER BY k) = 1",
       "2,5,50"},
      {"SELECT * EXCEPT (arr) FROM s, UNNEST(s.arr) ORDER BY 2",
       "2,5,50;1,10,100;1,20,200"},
      {"SELECT u.* REPLACE (u.k + 1 AS k) FROM s, UNNEST(s.arr) AS u "
       "ORDER BY 1",
       "6,50;11,100;21,200"},
  });
}

TEST_F(UnnestStructFieldTest, AliasAndOffsetCollideWithStructFields) {
  Query("CREATE TABLE t3 (id INT64, items ARRAY<STRUCT<k INT64, v INT64>>)");
  Query(
      "INSERT INTO t3 VALUES "
      "(1, [STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]), "
      "(2, []), "
      "(3, NULL)");

  ExpectAll({
      // Pattern 1: LEFT JOIN ... ON with alias matching a struct field.
      {"SELECT t3.id, k.k, k.v FROM t3 LEFT JOIN UNNEST(t3.items) AS k "
       "ON k.v > 0 WHERE t3.id = 1 ORDER BY k.k",
       "1,7,8;1,9,10"},
      {"SELECT t3.id, k.k, k.v FROM t3 LEFT JOIN UNNEST(t3.items) AS k "
       "ON k.k > 7 ORDER BY t3.id, k.k",
       "1,9,10;2,NULL,NULL;3,NULL,NULL"},
      {"SELECT t3.id, k.k, k.v FROM t3 LEFT JOIN UNNEST(t3.items) AS k "
       "ON k.v > 99 WHERE t3.id = 1",
       "1,NULL,NULL"},
      // Pattern 2: LEFT JOIN ... ON with WITH OFFSET matching a struct field.
      {"SELECT t3.id, u.k, u.v, v FROM t3 LEFT JOIN UNNEST(t3.items) AS u "
       "WITH OFFSET AS v ON v = 0 WHERE t3.id = 1",
       "1,7,8,0"},
      {"SELECT t3.id, u.k, u.v, v FROM t3 LEFT JOIN UNNEST(t3.items) AS u "
       "WITH OFFSET AS v ON u.v = 10 WHERE t3.id = 1",
       "1,9,10,1"},
      {"SELECT t3.id, u.k, u.v, v FROM t3 LEFT JOIN UNNEST(t3.items) AS u "
       "WITH OFFSET AS v ON v = 99 WHERE t3.id = 1",
       "1,NULL,NULL,NULL"},
      // Both alias and WITH OFFSET collide simultaneously (and case-folded).
      {"SELECT t3.id, k.k, k.v, v FROM t3 LEFT JOIN UNNEST(t3.items) AS K "
       "WITH OFFSET AS V ON k.k = 9 AND v = 1 WHERE t3.id = 1",
       "1,9,10,1"},
      // Pattern 3: comma join and INNER JOIN with alias/offset collisions.
      {"SELECT t3.id, k.k, k.v FROM t3, UNNEST(t3.items) AS k ORDER BY k.k",
       "1,7,8;1,9,10"},
      {"SELECT t3.id, u.k, u.v, v FROM t3, UNNEST(t3.items) AS u "
       "WITH OFFSET AS v ORDER BY 4",
       "1,7,8,0;1,9,10,1"},
      {"SELECT t3.id, u.k, v FROM t3, UNNEST(t3.items) AS u "
       "WITH OFFSET AS v ORDER BY v",
       "1,7,0;1,9,1"},
      {"SELECT t3.id, k.k, k.v, v FROM t3, UNNEST(t3.items) AS k "
       "WITH OFFSET AS v WHERE k.k = 7 AND v = 0",
       "1,7,8,0"},
      {"SELECT t3.id, SUM(k.k), SUM(k.v) FROM t3, UNNEST(t3.items) AS k "
       "GROUP BY t3.id",
       "1,16,18"},
      {"SELECT t3.id, SUM(u.v), SUM(v) FROM t3, UNNEST(t3.items) AS u "
       "WITH OFFSET AS v GROUP BY t3.id",
       "1,18,1"},
      {"SELECT t3.id, k.k, ROW_NUMBER() OVER (ORDER BY k.k DESC) AS rn "
       "FROM t3, UNNEST(t3.items) AS k ORDER BY rn",
       "1,9,1;1,7,2"},
      {"SELECT t3.id, u.v, v, ROW_NUMBER() OVER (ORDER BY v DESC) AS rn "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v ORDER BY rn",
       "1,10,1,1;1,8,0,2"},
      // Pattern 4: constant array (standalone and joined/lifted).
      {"SELECT k.k, k.v FROM UNNEST([STRUCT(7 AS k, 8 AS v), "
       "STRUCT(9 AS k, 10 AS v)]) AS k ORDER BY k.k",
       "7,8;9,10"},
      {"SELECT u.k, u.v, v FROM UNNEST([STRUCT(7 AS k, 8 AS v), "
       "STRUCT(9 AS k, 10 AS v)]) AS u WITH OFFSET AS v ORDER BY 3",
       "7,8,0;9,10,1"},
      {"SELECT k.k, k.v, v FROM UNNEST([STRUCT(7 AS k, 8 AS v)]) AS k "
       "WITH OFFSET AS v",
       "7,8,0"},
      {"SELECT t3.id, k.k, k.v FROM t3 LEFT JOIN "
       "UNNEST([STRUCT(7 AS k, 8 AS v)]) AS k ON k.v > 0 "
       "WHERE t3.id = 1",
       "1,7,8"},
      {"SELECT t3.id, u.k, u.v, v FROM t3 LEFT JOIN "
       "UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) AS u "
       "WITH OFFSET AS v ON v = 0 WHERE t3.id = 1",
       "1,7,8,0"},
      {"SELECT t3.id, u.k, u.v, v FROM t3 LEFT JOIN "
       "UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) AS u "
       "WITH OFFSET AS v ON u.v = 10 WHERE t3.id = 1",
       "1,9,10,1"},
      // Pattern 5: SELECT * and SELECT k.* / u.* and EXCEPT/REPLACE.
      {"SELECT * FROM UNNEST([STRUCT(7 AS k, 8 AS v)]) AS k", "7,8"},
      {"SELECT k.* FROM UNNEST([STRUCT(7 AS k, 8 AS v)]) AS k", "7,8"},
      {"SELECT * FROM UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u WITH OFFSET AS v",
       "7,8,0"},
      {"SELECT * EXCEPT (v) FROM UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u "
       "WITH OFFSET AS v",
       "7"},
      {"SELECT * REPLACE (99 AS v) FROM UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u "
       "WITH OFFSET AS v",
       "7,99,99"},
      {"SELECT * EXCEPT (items) FROM t3, UNNEST(t3.items) AS k ORDER BY k",
       "1,7,8;1,9,10"},
      {"SELECT t3.id, k.* FROM t3, UNNEST(t3.items) AS k ORDER BY k.k",
       "1,7,8;1,9,10"},
      {"SELECT t3.id, k.* FROM t3 LEFT JOIN UNNEST(t3.items) AS k ON k.v > 0 "
       "WHERE t3.id = 1 ORDER BY k.k",
       "1,7,8;1,9,10"},
      {"SELECT * EXCEPT (items) FROM t3, UNNEST(t3.items) AS u "
       "WITH OFFSET AS v ORDER BY v",
       "1,7,8,0;1,9,10,1"},
      {"SELECT t3.id, k.* FROM t3, UNNEST(t3.items) AS k WITH OFFSET AS v "
       "ORDER BY v",
       "1,7,8,0;1,9,10,1"},
      {"SELECT * EXCEPT (items) FROM t3 LEFT JOIN "
       "UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u WITH OFFSET AS v ON v = 0 "
       "WHERE t3.id = 1",
       "1,7,8,0"},
      {"SELECT k.* REPLACE (k.k + 1 AS k) FROM t3, UNNEST(t3.items) AS k "
       "ORDER BY 1",
       "8,8;10,10"},
      {"SELECT * EXCEPT (items) FROM f JOIN t3 USING (id), UNNEST(t3.items) "
       "AS u WITH OFFSET AS v ORDER BY v",
       "1,7,8,0;1,9,10,1"},
  });

  // Output column names never leak internal $elem / $offset slot suffixes.
  SqlEngine engine(*database_);
  for (const auto& [sql, expected_names] :
       std::vector<std::pair<std::string, std::vector<std::string>>>{
           {"SELECT * FROM UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u "
            "WITH OFFSET AS v",
            {"k", "v", "v"}},
           {"SELECT * EXCEPT (items) FROM t3, UNNEST(t3.items) AS u "
            "WITH OFFSET AS v ORDER BY v",
            {"id", "k", "v", "v"}},
       }) {
    RunSql(&engine, context_.get(), sql);
    EXPECT_EQ(engine.ResultColumnNames(), expected_names) << sql;
  }

  // A bare name shared with another FROM relation remains ambiguous even when
  // the UNNEST element or offset slot is isolated internally.
  Query(
      "CREATE TABLE t3_dup (k INT64, v INT64, "
      "items ARRAY<STRUCT<k INT64, v INT64>>)");
  Query("INSERT INTO t3_dup VALUES (1, 2, [STRUCT(7 AS k, 8 AS v)])");
  for (const std::string& sql : {
           "SELECT k FROM t3_dup, UNNEST(t3_dup.items) AS k",
           "SELECT v FROM t3_dup, UNNEST(t3_dup.items) AS u WITH OFFSET AS v",
           "SELECT v FROM t3_dup LEFT JOIN "
           "UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u WITH OFFSET AS v ON v = 0",
       }) {
    const auto res = engine.Execute(*context_, sql);
    ASSERT_FALSE(res.HasValue()) << sql;
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kAmbiguousQuery)
        << sql << ": " << res.GetStatus().GetMessage();
  }
}

TEST_F(UnnestStructFieldTest,
       CollidingUnnestInCorrelatedSubqueriesAndLeftJoinOnTrue) {
  Query("CREATE TABLE t3 (id INT64, items ARRAY<STRUCT<k INT64, v INT64>>)");
  Query(
      "INSERT INTO t3 VALUES "
      "(1, [STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]), "
      "(2, []), "
      "(3, NULL)");

  ExpectAll({
      // Correlated scalar subqueries (offset and alias collisions).
      {"SELECT id, (SELECT SUM(u.v * v) FROM UNNEST(t3.items) AS u "
       "WITH OFFSET AS v) FROM t3 ORDER BY id",
       "1,10;2,NULL;3,NULL"},
      {"SELECT id, (SELECT SUM(k.k) FROM UNNEST(t3.items) AS k) "
       "FROM t3 ORDER BY id",
       "1,16;2,NULL;3,NULL"},
      {"SELECT id, (SELECT SUM(k.k * v) FROM UNNEST(t3.items) AS k "
       "WITH OFFSET AS v) FROM t3 WHERE id = 1",
       "1,9"},
      {"SELECT id, (SELECT u.v FROM UNNEST(t3.items) AS u WITH OFFSET AS v "
       "WHERE v = 1) FROM t3 WHERE id = 1",
       "1,10"},
      // Correlated EXISTS / NOT EXISTS / IN / NOT IN / 2-level nesting.
      {"SELECT id FROM t3 WHERE EXISTS "
       "(SELECT 1 FROM UNNEST(t3.items) AS k WITH OFFSET AS v "
       "WHERE k.v = 10 AND v = 1)",
       "1"},
      {"SELECT id FROM t3 WHERE NOT EXISTS "
       "(SELECT 1 FROM UNNEST(t3.items) AS k WITH OFFSET AS v "
       "WHERE k.v = 1 AND v = 1) ORDER BY id",
       "1;2;3"},
      {"SELECT id FROM t3 WHERE NOT EXISTS "
       "(SELECT 1 FROM UNNEST(t3.items) AS k WITH OFFSET AS v "
       "WHERE k.v = 10 AND v = 1) ORDER BY id",
       "2;3"},
      {"SELECT id FROM t3 WHERE 10 IN "
       "(SELECT u.v FROM UNNEST(t3.items) AS u WITH OFFSET AS v)",
       "1"},
      {"SELECT id FROM t3 WHERE 1 IN "
       "(SELECT v FROM UNNEST(t3.items) AS u WITH OFFSET AS v)",
       "1"},
      {"SELECT id FROM t3 WHERE 1 NOT IN "
       "(SELECT u.v FROM UNNEST(t3.items) AS u WITH OFFSET AS v) ORDER BY id",
       "1;2;3"},
      {"SELECT id FROM t3 WHERE EXISTS "
       "(SELECT 1 FROM t3 AS t4 WHERE EXISTS "
       "(SELECT 1 FROM UNNEST(t3.items) AS k WITH OFFSET AS v "
       "WHERE k.v = 10 AND v = 1))",
       "1"},
      {"SELECT id FROM t3 WHERE EXISTS "
       "(SELECT 1 FROM f LEFT JOIN UNNEST(t3.items) AS u WITH OFFSET AS v "
       "ON u.v = 10 AND v = 1 WHERE f.id = 1 AND v = 1)",
       "1"},
      // LATERAL derived source over correlated UNNEST.
      {"SELECT t3.id, l.s FROM t3, "
       "LATERAL (SELECT SUM(u.v * v) AS s FROM UNNEST(t3.items) AS u "
       "WITH OFFSET AS v) AS l WHERE t3.id = 1",
       "1,10"},
      // Correlated ARRAY(SELECT ...) (ordered and unordered).
      {"SELECT id, ARRAY(SELECT u.v * 10 + v FROM UNNEST(t3.items) AS u "
       "WITH OFFSET AS v ORDER BY v)[OFFSET(0)], "
       "ARRAY(SELECT u.v * 10 + v FROM UNNEST(t3.items) AS u "
       "WITH OFFSET AS v ORDER BY v)[OFFSET(1)] FROM t3 WHERE id = 1",
       "1,80,101"},
      {"SELECT id, ARRAY_LENGTH(ARRAY(SELECT u.v + v FROM UNNEST(t3.items) "
       "AS u WITH OFFSET AS v WHERE u.v = 10 AND v = 1)) FROM t3 WHERE id = 1",
       "1,1"},
      // LEFT JOIN UNNEST ... ON <outer-only / TRUE / FALSE> (rewritten to
      // CASE).
      {"SELECT t3.id, u.* FROM t3 LEFT JOIN UNNEST(t3.items) AS u "
       "WITH OFFSET AS v ON TRUE ORDER BY t3.id, 4",
       "1,7,8,0;1,9,10,1;2,NULL,NULL,NULL;3,NULL,NULL,NULL"},
      {"SELECT t3.id, u.* FROM t3 LEFT JOIN UNNEST(t3.items) AS u "
       "WITH OFFSET AS o ON TRUE ORDER BY t3.id, o",
       "1,7,8,0;1,9,10,1;2,NULL,NULL,NULL;3,NULL,NULL,NULL"},
      {"SELECT t3.id, k.* FROM t3 LEFT JOIN UNNEST(t3.items) AS k "
       "ON TRUE ORDER BY t3.id, k.k",
       "1,7,8;1,9,10;2,NULL,NULL;3,NULL,NULL"},
      {"SELECT t3.id, u.* FROM t3 LEFT JOIN UNNEST(t3.items) AS u "
       "WITH OFFSET AS v ON t3.id = 1 ORDER BY t3.id, 4",
       "1,7,8,0;1,9,10,1;2,NULL,NULL,NULL;3,NULL,NULL,NULL"},
      {"SELECT t3.id, u.* FROM t3 LEFT JOIN UNNEST(t3.items) AS u "
       "WITH OFFSET AS v ON FALSE ORDER BY t3.id",
       "1,NULL,NULL,NULL;2,NULL,NULL,NULL;3,NULL,NULL,NULL"},
  });

  SqlEngine engine(*database_);
  RunSql(&engine, context_.get(),
         "SELECT t3.id, u.* FROM t3 LEFT JOIN UNNEST(t3.items) AS u "
         "WITH OFFSET AS v ON TRUE WHERE t3.id = 1 ORDER BY 4");
  EXPECT_EQ(engine.ResultColumnNames(),
            (std::vector<std::string>{"id", "k", "v", "v"}));
}

TEST_F(UnnestStructFieldTest,
       DynamicAndConditionalArrayStructExpressionsIsolateSlots) {
  Query("CREATE TABLE t3 (id INT64, items ARRAY<STRUCT<k INT64, v INT64>>)");
  Query(
      "INSERT INTO t3 VALUES "
      "(1, [STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]), "
      "(2, []), "
      "(3, NULL)");
  Query(
      "CREATE TABLE tn (id INT64, "
      "s STRUCT<items ARRAY<STRUCT<k INT64, v INT64>>>)");
  Query(
      "INSERT INTO tn VALUES "
      "(1, STRUCT([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)] "
      "AS items))");
  Query(
      "CREATE TABLE td (id INT64, "
      "a STRUCT<b STRUCT<items ARRAY<STRUCT<k INT64, v INT64>>>>)");
  Query(
      "INSERT INTO td VALUES "
      "(1, STRUCT(STRUCT([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)] "
      "AS items) AS b))");
  Query("CREATE TABLE raw (id INT64, k INT64, v INT64)");
  Query("INSERT INTO raw VALUES (1, 7, 8), (1, 9, 10)");

  ExpectAll({
      // Conditionals (IF / CASE ELSE [] / COALESCE / IFNULL) preserve fields.
      {"SELECT t3.id, u.k, u.v AS uv, v "
       "FROM t3, UNNEST(IF(t3.id = 1, t3.items, NULL)) AS u WITH OFFSET AS v "
       "ORDER BY v",
       "1,7,8,0;1,9,10,1"},
      {"SELECT t3.id, u.k, u.v AS uv, v "
       "FROM t3, UNNEST(CASE WHEN t3.id = 1 THEN t3.items ELSE [] END) AS u "
       "WITH OFFSET AS v ORDER BY v",
       "1,7,8,0;1,9,10,1"},
      {"SELECT t3.id, u.k, u.v AS uv, v "
       "FROM t3, UNNEST(COALESCE(IF(t3.id = 1, t3.items, NULL), [])) AS u "
       "WITH OFFSET AS v ORDER BY v",
       "1,7,8,0;1,9,10,1"},
      {"SELECT t3.id, u.k, u.v AS uv, v "
       "FROM t3, UNNEST(IFNULL(t3.items, [])) AS u WITH OFFSET AS v ORDER BY v",
       "1,7,8,0;1,9,10,1"},
      {"SELECT t3.id, k.k, k.v "
       "FROM t3, UNNEST(IF(t3.id = 1, t3.items, NULL)) AS k ORDER BY k.k",
       "1,7,8;1,9,10"},
      {"SELECT t3.id, k.k, k.v AS kv, v "
       "FROM t3 LEFT JOIN UNNEST(IF(t3.id = 1, t3.items, NULL)) AS k "
       "WITH OFFSET AS v ON k.v > 0 ORDER BY t3.id, v NULLS LAST",
       "1,7,8,0;1,9,10,1;2,NULL,NULL,NULL;3,NULL,NULL,NULL"},
      // Dot-separated struct field paths (qualified, bare, and nested).
      {"SELECT tn.id, u.k, u.v AS uv, v "
       "FROM tn, UNNEST(tn.s.items) AS u WITH OFFSET AS v ORDER BY v",
       "1,7,8,0;1,9,10,1"},
      {"SELECT tn.id, u.k, u.v AS uv, v "
       "FROM tn, UNNEST(s.items) AS u WITH OFFSET AS v ORDER BY v",
       "1,7,8,0;1,9,10,1"},
      {"SELECT * EXCEPT (s) FROM tn, UNNEST(tn.s.items) AS u WITH OFFSET AS v "
       "ORDER BY 4",
       "1,7,8,0;1,9,10,1"},
      {"SELECT td.id, k.k, k.v AS kv, v "
       "FROM td, UNNEST(td.a.b.items) AS k WITH OFFSET AS v ORDER BY v",
       "1,7,8,0;1,9,10,1"},
      {"SELECT td.id, k.k, k.v AS kv, v "
       "FROM td, UNNEST(a.b.items) AS k WITH OFFSET AS v ORDER BY v",
       "1,7,8,0;1,9,10,1"},
      // CTE ARRAY_AGG(STRUCT(...)), scalar subquery, and ARRAY(SELECT STRUCT).
      {"WITH c AS (SELECT id, ARRAY_AGG(STRUCT(k AS k, v AS v)) AS items "
       "FROM raw GROUP BY id) "
       "SELECT c.id, k.k, k.v AS kv, v FROM c, UNNEST(c.items) AS k "
       "WITH OFFSET AS v ORDER BY v",
       "1,7,8,0;1,9,10,1"},
      {"WITH c AS (SELECT id, ARRAY_AGG(STRUCT(k AS k, v AS v)) AS items "
       "FROM raw GROUP BY id) "
       "SELECT c.id, k.* FROM c, UNNEST(c.items) AS k WITH OFFSET AS v "
       "ORDER BY 4",
       "1,7,8,0;1,9,10,1"},
      {"SELECT u.k, u.v, v "
       "FROM UNNEST((SELECT items FROM t3 WHERE id = 1)) AS u WITH OFFSET AS v "
       "ORDER BY 3",
       "7,8,0;9,10,1"},
      {"SELECT k.k, k.v, v "
       "FROM UNNEST(ARRAY(SELECT STRUCT(k AS k, v AS v) FROM raw ORDER BY k)) "
       "AS k WITH OFFSET AS v ORDER BY 3",
       "7,8,0;9,10,1"},
      // Opaque expression without static struct fields still isolates slots.
      {"SELECT k.k, k.v, v "
       "FROM UNNEST(ARRAY_REVERSE([STRUCT(7 AS k, 8 AS v), "
       "STRUCT(9 AS k, 10 AS v)])) AS k WITH OFFSET AS v ORDER BY 3",
       "9,10,0;7,8,1"},
      // Correlated subquery with CASE ... ELSE [].
      {"SELECT id, (SELECT SUM(u.v * (v + 1)) "
       "FROM UNNEST(CASE WHEN t3.id = 1 THEN t3.items ELSE [] END) AS u "
       "WITH OFFSET AS v) FROM t3 ORDER BY id",
       "1,28;2,NULL;3,NULL"},
      // Scalar UNNEST keeps bare alias and offset behavior intact.
      {"SELECT k, v FROM UNNEST([10, 20]) AS k WITH OFFSET AS v ORDER BY v",
       "10,0;20,1"},
  });

  const auto opaque_rows = Query(
      "SELECT TO_JSON_STRING(k), v, k.k, k.v "
      "FROM UNNEST(ARRAY_REVERSE([STRUCT(7 AS k, 8 AS v)])) AS k "
      "WITH OFFSET AS v");
  ASSERT_EQ(opaque_rows.size(), 1U);
  EXPECT_EQ(opaque_rows[0][0].value.varchar_value, R"({"k":7,"v":8})");
  EXPECT_EQ(opaque_rows[0][1].AsInt64(), 0);
  EXPECT_EQ(opaque_rows[0][2].AsInt64(), 7);
  EXPECT_EQ(opaque_rows[0][3].AsInt64(), 8);

  Query(
      "CREATE VIEW v_agg AS SELECT id, "
      "ARRAY_AGG(STRUCT(k AS k, v AS v)) AS items FROM raw GROUP BY id");
  ExpectAll({
      {"SELECT v_agg.id, k.* FROM v_agg, UNNEST(v_agg.items) AS k "
       "WITH OFFSET AS v ORDER BY 4",
       "1,7,8,0;1,9,10,1"},
  });

  SqlEngine engine(*database_);
  RunSql(&engine, context_.get(),
         "SELECT * FROM UNNEST(ARRAY_REVERSE([STRUCT(7 AS k, 8 AS v)])) AS k "
         "WITH OFFSET AS v");
  EXPECT_EQ(engine.ResultColumnNames(),
            (std::vector<std::string>{"k", "v", "v"}));
  RunSql(&engine, context_.get(),
         "SELECT * FROM UNNEST(IF(TRUE, [STRUCT(7 AS k, 8 AS v)], "
         "[STRUCT(9 AS x)])) AS k WITH OFFSET AS v");
  EXPECT_EQ(engine.ResultColumnNames(), (std::vector<std::string>{"k", "v"}));
  RunSql(&engine, context_.get(),
         "SELECT v_agg.id, k.* FROM v_agg, UNNEST(v_agg.items) AS k "
         "WITH OFFSET AS v ORDER BY 4");
  EXPECT_EQ(engine.ResultColumnNames(),
            (std::vector<std::string>{"id", "k", "v", "v"}));
}

TEST_F(UnnestStructFieldTest,
       CorrelatedSubqueriesAndLateralResolveOuterCollidingUnnest) {
  Query("CREATE TABLE t3 (id INT64, items ARRAY<STRUCT<k INT64, v INT64>>)");
  Query(
      "INSERT INTO t3 VALUES "
      "(1, [STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]), "
      "(2, []), "
      "(3, NULL)");
  Query("CREATE TABLE ref01 (x INT64)");
  Query("INSERT INTO ref01 VALUES (0), (1)");
  Query("CREATE TABLE ref_v (v INT64, k INT64)");
  Query("INSERT INTO ref_v VALUES (99, 88)");

  ExpectAll({
      // Constant UNNEST (standalone and lifted LEFT/RIGHT) + subqueries.
      {"SELECT (SELECT u.v) AS uv, (SELECT v) AS off "
       "FROM UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) AS u "
       "WITH OFFSET AS v ORDER BY 2",
       "8,0;10,1"},
      {"SELECT u.k, v "
       "FROM UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) AS u "
       "WITH OFFSET AS v "
       "WHERE EXISTS (SELECT 1 FROM ref01 WHERE ref01.x = v) ORDER BY v",
       "7,0;9,1"},
      {"SELECT u.k, v "
       "FROM UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) AS u "
       "WITH OFFSET AS v "
       "WHERE NOT EXISTS (SELECT 1 FROM ref01 WHERE ref01.x = u.v) ORDER BY v",
       "7,0;9,1"},
      {"SELECT u.k, v "
       "FROM UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) AS u "
       "WITH OFFSET AS v WHERE v IN (SELECT x FROM ref01) ORDER BY v",
       "7,0;9,1"},
      {"SELECT l.o "
       "FROM UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) AS u "
       "WITH OFFSET AS v, LATERAL (SELECT v AS o) AS l ORDER BY l.o",
       "0;1"},
      {"SELECT t3.id, (SELECT v) AS o FROM t3 "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) "
       "AS u WITH OFFSET AS v ON v >= 0 WHERE t3.id = 1 ORDER BY o",
       "1,0;1,1"},
      {"SELECT t.id, (SELECT v) AS o FROM (SELECT 1 AS id) t "
       "RIGHT JOIN UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) "
       "AS u WITH OFFSET AS v ON v = 0 ORDER BY o",
       "1,0;NULL,1"},
      {"SELECT t.id, l.o FROM (SELECT 1 AS id) t "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) "
       "AS u WITH OFFSET AS v ON v >= 0, LATERAL (SELECT v AS o) AS l "
       "ORDER BY l.o",
       "1,0;1,1"},
      // Table-column UNNEST + scalar, EXISTS, LEFT ON EXISTS, LATERAL, nested.
      {"SELECT t3.id, (SELECT v) AS o "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v ORDER BY o",
       "1,0;1,1"},
      {"SELECT t3.id, u.k, v "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v "
       "WHERE EXISTS (SELECT 1 FROM ref01 WHERE ref01.x = v) ORDER BY v",
       "1,7,0;1,9,1"},
      {"SELECT t3.id, u.k, v FROM t3 "
       "LEFT JOIN UNNEST(t3.items) AS u WITH OFFSET AS v "
       "ON EXISTS (SELECT 1 FROM ref01 WHERE ref01.x = v AND ref01.x = 1) "
       "ORDER BY t3.id",
       "1,9,1;2,NULL,NULL;3,NULL,NULL"},
      {"SELECT t3.id, l.uv, l.o "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v, "
       "LATERAL (SELECT u.v AS uv, v AS o) AS l ORDER BY l.o",
       "1,8,0;1,10,1"},
      {"SELECT t3.id, x "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v, "
       "UNNEST([u.v, v]) AS x ORDER BY x",
       "1,0;1,1;1,8;1,10"},
      {"SELECT (SELECT (SELECT v)) AS vv, (SELECT (SELECT k.k)) AS kk "
       "FROM t3, UNNEST(t3.items) AS k WITH OFFSET AS v ORDER BY 1",
       "0,7;1,9"},
      {"SELECT ARRAY(SELECT v)[OFFSET(0)] AS a, "
       "ARRAY(SELECT k.k)[OFFSET(0)] AS b "
       "FROM t3, UNNEST(t3.items) AS k WITH OFFSET AS v ORDER BY 1",
       "0,7;1,9"},
      {"SELECT v, SUM(u.k) AS s "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v GROUP BY v "
       "HAVING EXISTS (SELECT 1 FROM ref01 WHERE ref01.x = v) "
       "ORDER BY (SELECT v) DESC",
       "1,9;0,7"},
      {"SELECT v, (SELECT v) AS sv, ROW_NUMBER() OVER (ORDER BY v DESC) AS rn "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v ORDER BY rn",
       "1,1,1;0,0,2"},
      // Inner shadowing prevents rewriting inner references.
      {"SELECT (SELECT v FROM (SELECT 99 AS v) s) AS sv, v "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v ORDER BY v",
       "99,0;99,1"},
      {"SELECT (SELECT v FROM ref_v) AS sv, (SELECT k FROM ref_v) AS sk, v "
       "FROM t3, UNNEST(t3.items) AS k WITH OFFSET AS v ORDER BY v",
       "99,88,0;99,88,1"},
      {"SELECT (SELECT k.v FROM (SELECT 42 AS v) k) AS sv, k.v AS kv "
       "FROM t3, UNNEST(t3.items) AS k ORDER BY kv",
       "42,8;42,10"},
      {"SELECT (SELECT v FROM UNNEST([100]) AS w WITH OFFSET AS v) AS sv, v "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v WHERE v = 1",
       "0,1"},
      {"SELECT (SELECT v FROM (SELECT * FROM ref_v) d) AS sv, v "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v WHERE v = 1",
       "99,1"},
      {"SELECT (SELECT v FROM (SELECT * EXCEPT (v) FROM ref_v) d) AS sv, v "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v WHERE v = 1",
       "1,1"},
      {"SELECT t3.id, k.k, v FROM t3 "
       "LEFT JOIN UNNEST(t3.items) AS k WITH OFFSET AS v "
       "ON EXISTS (SELECT 1 FROM ref01 WHERE ref01.x = v AND k.k = 9 "
       "AND t3.id = 1) ORDER BY t3.id",
       "1,9,1;2,NULL,NULL;3,NULL,NULL"},
  });

  const auto const_elem = Query(
      "SELECT TO_JSON_STRING((SELECT k)) AS elem "
      "FROM UNNEST([STRUCT(7 AS k, 8 AS v)]) AS k");
  ASSERT_EQ(const_elem.size(), 1U);
  EXPECT_EQ(const_elem[0][0].value.varchar_value, R"({"k":7,"v":8})");

  const auto tbl_elem = Query(
      "SELECT t3.id, (SELECT k.k) AS kk, TO_JSON_STRING((SELECT k)) AS ke, "
      "(SELECT v) AS vo FROM t3, UNNEST(t3.items) AS k WITH OFFSET AS v "
      "ORDER BY 4");
  ASSERT_EQ(tbl_elem.size(), 2U);
  EXPECT_EQ(tbl_elem[0][1].AsInt64(), 7);
  EXPECT_EQ(tbl_elem[0][2].value.varchar_value, R"({"k":7,"v":8})");
  EXPECT_EQ(tbl_elem[0][3].AsInt64(), 0);
  EXPECT_EQ(tbl_elem[1][1].AsInt64(), 9);
  EXPECT_EQ(tbl_elem[1][2].value.varchar_value, R"({"k":9,"v":10})");
  EXPECT_EQ(tbl_elem[1][3].AsInt64(), 1);
}

TEST_F(UnnestStructFieldTest,
       GroupingSetsAndAllClausesPreserveCollidingUnnestSlots) {
  Query("CREATE TABLE t3 (id INT64, items ARRAY<STRUCT<k INT64, v INT64>>)");
  Query(
      "INSERT INTO t3 VALUES "
      "(1, [STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)])");

  ExpectAll({
      // Table-column ROLLUP / CUBE / GROUPING SETS.
      {"SELECT v, SUM(u.k) FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v "
       "GROUP BY ROLLUP(v) ORDER BY v NULLS LAST",
       "0,7;1,9;NULL,16"},
      {"SELECT k.k, SUM(k.v) FROM t3, UNNEST(t3.items) AS k "
       "GROUP BY ROLLUP(k.k) ORDER BY k.k NULLS LAST",
       "7,8;9,10;NULL,18"},
      {"SELECT v, u.k, COUNT(*) "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v "
       "GROUP BY CUBE(v, u.k) ORDER BY v NULLS LAST, u.k NULLS LAST",
       "0,7,1;0,NULL,1;1,9,1;1,NULL,1;NULL,7,1;NULL,9,1;NULL,NULL,2"},
      {"SELECT v, SUM(u.k) FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v "
       "GROUP BY GROUPING SETS ((v), ()) HAVING v IS NULL OR v = 1 "
       "ORDER BY v NULLS LAST",
       "1,9;NULL,16"},
      // Lifted constant UNNEST with identical u.v=8 and distinct offsets 0, 1.
      {"SELECT v, SUM(u.k) FROM (SELECT 1 AS id) AS t "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 8 AS v)]) "
       "AS u WITH OFFSET AS v ON v >= 0 GROUP BY v ORDER BY v",
       "0,7;1,9"},
      {"SELECT v, SUM(u.k) FROM (SELECT 1 AS id) AS t "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 8 AS v)]) "
       "AS u WITH OFFSET AS v ON v >= 0 GROUP BY v HAVING v = 0",
       "0,7"},
      {"SELECT v, SUM(u.k) FROM (SELECT 1 AS id) AS t "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 8 AS v)]) "
       "AS u WITH OFFSET AS v ON v >= 0 GROUP BY ROLLUP(v) "
       "ORDER BY v NULLS LAST",
       "0,7;1,9;NULL,16"},
      {"SELECT v, SUM(u.k) FROM (SELECT 1 AS id) AS t "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 8 AS v)]) "
       "AS u WITH OFFSET AS v ON v >= 0 GROUP BY CUBE(v) ORDER BY v NULLS LAST",
       "0,7;1,9;NULL,16"},
      // QUALIFY / DISTINCT ON / WINDOW / UNION ALL over colliding slots.
      {"SELECT v, u.v AS uv FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v "
       "QUALIFY ROW_NUMBER() OVER (PARTITION BY v ORDER BY u.k) = 1 AND v = 1",
       "1,10"},
      {"SELECT DISTINCT ON (v) v, u.k "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v ORDER BY v, u.k",
       "0,7;1,9"},
      {"SELECT v, u.v AS uv FROM (SELECT 1 AS id) t "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 10 AS v), STRUCT(9 AS k, 8 AS v)]) "
       "AS u WITH OFFSET AS v ON v >= 0 QUALIFY v = 1",
       "1,8"},
      {"SELECT DISTINCT ON (v) v, u.k FROM (SELECT 1 AS id) t "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 10 AS v), STRUCT(9 AS k, 8 AS v)]) "
       "AS u WITH OFFSET AS v ON v >= 0 ORDER BY v",
       "0,7;1,9"},
      {"SELECT k.k FROM t3, UNNEST(t3.items) AS k "
       "UNION ALL SELECT NULL ORDER BY 1 NULLS LAST",
       "7;9;NULL"},
      // Explicit non-identity SELECT alias still wins in ORDER BY.
      {"SELECT u.v AS v FROM (SELECT 1 AS id) t "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 100 AS v), STRUCT(9 AS k, 1 AS v)]) "
       "AS u WITH OFFSET AS v ON v >= 0 ORDER BY v",
       "1;100"},
  });
}

TEST_F(UnnestStructFieldTest,
       StarReplaceAndOuterJoinCaseWrappedConstantUnnestPreserveSlots) {
  Query("CREATE TABLE t3 (id INT64, items ARRAY<STRUCT<k INT64, v INT64>>)");
  Query(
      "INSERT INTO t3 VALUES "
      "(1, [STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]), "
      "(2, []), "
      "(3, NULL)");
  Query(
      "CREATE TABLE t_dup (id INT64, v INT64, "
      "items ARRAY<STRUCT<k INT64, v INT64>>)");
  Query("INSERT INTO t_dup VALUES (1, 55, [STRUCT(7 AS k, 8 AS v)])");

  ExpectAll({
      // * REPLACE and rel.* REPLACE bind bare colliding offset/element slots.
      {"SELECT * EXCEPT (items) REPLACE(v + 100 AS k) "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v ORDER BY t3.id, 4",
       "1,100,8,0;1,101,10,1"},
      {"SELECT u.* REPLACE(v + 100 AS k) "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v ORDER BY 3",
       "100,8,0;101,10,1"},
      {"SELECT * EXCEPT (items, v) REPLACE(v + 100 AS k) "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v ORDER BY 2",
       "1,100;1,101"},
      {"SELECT * REPLACE(v + 100 AS k) "
       "FROM UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) AS u "
       "WITH OFFSET AS v ORDER BY 3",
       "100,8,0;101,10,1"},
      {"SELECT * EXCEPT (items) REPLACE((SELECT v) + 100 AS k) "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v ORDER BY 4",
       "1,100,8,0;1,101,10,1"},
      {"SELECT * REPLACE(v + 100 AS k) FROM (SELECT 1 AS id) AS t "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) "
       "AS u WITH OFFSET AS v ON v >= 0 ORDER BY 4",
       "1,100,8,0;1,101,10,1"},
      // LEFT/RIGHT/FULL JOIN over constant ARRAY<STRUCT> with ON TRUE/FALSE/id.
      {"SELECT * EXCEPT (items) REPLACE(v + 100 AS id) FROM t3 "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) "
       "AS u WITH OFFSET AS v ON TRUE WHERE t3.id = 1 ORDER BY 4",
       "100,7,8,0;101,9,10,1"},
      {"SELECT t3.id, u.* FROM t3 "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u WITH OFFSET AS v "
       "ON TRUE ORDER BY t3.id",
       "1,7,8,0;2,7,8,0;3,7,8,0"},
      {"SELECT * EXCEPT (items) REPLACE(v + 100 AS id) FROM t3 "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u WITH OFFSET AS v "
       "ON FALSE WHERE t3.id = 1",
       "NULL,NULL,NULL,NULL"},
      {"SELECT * EXCEPT (items) REPLACE(v + 100 AS id) FROM t3 "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u WITH OFFSET AS v "
       "ON t3.id = 1 ORDER BY t3.id",
       "100,7,8,0;NULL,NULL,NULL,NULL;NULL,NULL,NULL,NULL"},
      {"SELECT * EXCEPT (items) REPLACE(v + 100 AS k) FROM t3 "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v)]) AS k WITH OFFSET AS v "
       "ON TRUE WHERE t3.id = 1",
       "1,100,8,0"},
      {"SELECT t.id, u.* REPLACE(v + 100 AS k) FROM (SELECT 1 AS id) t "
       "RIGHT JOIN UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) "
       "AS u WITH OFFSET AS v ON v = 0 ORDER BY 4",
       "1,100,8,0;NULL,101,10,1"},
      {"SELECT * REPLACE(v + 100 AS k) FROM (SELECT 99 AS id) t "
       "FULL JOIN UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u WITH OFFSET AS v "
       "ON t.id = u.k ORDER BY 1 NULLS LAST",
       "99,NULL,NULL,NULL;NULL,100,8,0"},
      {"SELECT * FROM (SELECT 1 + 1) d "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u WITH OFFSET AS v "
       "ON v >= 0",
       "2,7,8,0"},
      {"SELECT u1.k, v1, u2.v2, v2 "
       "FROM UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u1 WITH OFFSET AS v1, "
       "UNNEST([STRUCT(1 AS k, 2 AS v2)]) AS u2 WITH OFFSET AS v2",
       "7,0,2,0"},
  });

  SqlEngine engine(*database_);
  for (const auto& [sql, expected_names] :
       std::vector<std::pair<std::string, std::vector<std::string>>>{
           {"SELECT * EXCEPT (items) REPLACE(v + 100 AS id) FROM t3 "
            "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u WITH OFFSET AS v "
            "ON TRUE WHERE t3.id = 1",
            {"id", "k", "v", "v"}},
           {"SELECT * REPLACE(v + 100 AS k) FROM (SELECT 1 AS id) AS t "
            "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u WITH OFFSET AS v "
            "ON v >= 0",
            {"id", "k", "v", "v"}},
           {"SELECT t3.id, u.* REPLACE(v + 100 AS k) "
            "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v ORDER BY 4",
            {"id", "k", "v", "v"}},
           {"SELECT * FROM (SELECT 1 + 1) d "
            "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v)]) AS u WITH OFFSET AS v "
            "ON v >= 0",
            {"$col0", "k", "v", "v"}},
       }) {
    RunSql(&engine, context_.get(), sql);
    EXPECT_EQ(engine.ResultColumnNames(), expected_names) << sql;
  }

  const auto rep_k = Query(
      "SELECT * EXCEPT (items) REPLACE(TO_JSON_STRING(k) AS v) "
      "FROM t3, UNNEST(t3.items) AS k ORDER BY k.k");
  ASSERT_EQ(rep_k.size(), 2U);
  EXPECT_EQ(rep_k[0][1].AsInt64(), 7);
  EXPECT_EQ(rep_k[0][2].value.varchar_value, R"({"k":7,"v":8})");
  EXPECT_EQ(rep_k[1][1].AsInt64(), 9);
  EXPECT_EQ(rep_k[1][2].value.varchar_value, R"({"k":9,"v":10})");

  const auto amb =
      engine.Execute(*context_,
                     "SELECT * REPLACE(v + 100 AS k) "
                     "FROM t_dup, UNNEST(t_dup.items) AS u WITH OFFSET AS v");
  ASSERT_FALSE(amb.HasValue());
  EXPECT_EQ(amb.GetStatus().GetCode(), StatusCode::kAmbiguousQuery);

  ProcessMemoryBudget& budget = ProcessMemoryBudget::Global();
  const bool prev_spill = budget.AlwaysSpillEnabled();
  budget.SetTestAlwaysSpill(true);
  const ScopeExit restore_spill([&] { budget.SetTestAlwaysSpill(prev_spill); });

  ExpectAll({
      {"SELECT v, SUM(u.k) FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v "
       "GROUP BY ROLLUP(v) ORDER BY v NULLS LAST",
       "0,7;1,9;NULL,16"},
      {"SELECT * EXCEPT (items) REPLACE(v + 100 AS id) FROM t3 "
       "LEFT JOIN UNNEST([STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]) "
       "AS u WITH OFFSET AS v ON TRUE WHERE t3.id = 1 ORDER BY 4",
       "100,7,8,0;101,9,10,1"},
      {"SELECT (SELECT v) AS off, (SELECT k.k) AS kk "
       "FROM t3, UNNEST(t3.items) AS k WITH OFFSET AS v ORDER BY 1",
       "0,7;1,9"},
  });
}

TEST_F(UnnestStructFieldTest,
       DynamicFieldExpressionsPreserveTypingAcrossRollupAndSetOps) {
  Query("CREATE TABLE t3 (id INT64, items ARRAY<STRUCT<k INT64, v INT64>>)");
  Query(
      "INSERT INTO t3 VALUES "
      "(1, [STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)]), "
      "(2, []), "
      "(3, NULL)");
  Query(
      "CREATE TABLE t_nested (id INT64, "
      "items ARRAY<STRUCT<sub STRUCT<k INT64>>>)");
  Query(
      "INSERT INTO t_nested VALUES "
      "(1, [STRUCT(STRUCT(3 AS k) AS sub), STRUCT(STRUCT(4 AS k) AS sub)])");

  ExpectAll({
      // Arithmetic / builtin expressions over UNNEST struct fields in ROLLUP.
      {"SELECT o, SUM(u.k * 2) FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS o "
       "GROUP BY ROLLUP(o) ORDER BY 1 NULLS LAST",
       "0,14;1,18;NULL,32"},
      {"SELECT u.k, SUM(u.k * 2) FROM t3, UNNEST(t3.items) AS u "
       "GROUP BY ROLLUP(u.k) ORDER BY 1 NULLS LAST",
       "7,14;9,18;NULL,32"},
      {"SELECT o, SUM(u.k + u.v) FROM t3, UNNEST(t3.items) AS u "
       "WITH OFFSET AS o GROUP BY ROLLUP(o) ORDER BY 1 NULLS LAST",
       "0,15;1,19;NULL,34"},
      {"SELECT o, SUM(u.k - u.v) FROM t3, UNNEST(t3.items) AS u "
       "WITH OFFSET AS o GROUP BY ROLLUP(o) ORDER BY 1 NULLS LAST",
       "0,-1;1,-1;NULL,-2"},
      {"SELECT o, SUM(ABS(u.k)), SUM(GREATEST(u.k, 1)), SUM(LEAST(u.k, u.v)), "
       "SUM(MOD(u.k, 3)) FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS o "
       "GROUP BY ROLLUP(o) ORDER BY 1 NULLS LAST",
       "0,7,7,7,1;1,9,9,9,0;NULL,16,16,16,1"},
      {"SELECT o, u.k * 2, COUNT(*) FROM t3, UNNEST(t3.items) AS u "
       "WITH OFFSET AS o GROUP BY ROLLUP(o, u.k * 2) "
       "ORDER BY 1 NULLS LAST, 2 NULLS LAST",
       "0,14,1;0,NULL,1;1,18,1;1,NULL,1;NULL,NULL,2"},
      {"SELECT u.k + u.v, COUNT(*) FROM t3, UNNEST(t3.items) AS u "
       "GROUP BY ROLLUP(u.k + u.v) ORDER BY 1 NULLS LAST",
       "15,1;19,1;NULL,2"},
      {"SELECT i, o, SUM(a.k + b.v) "
       "FROM t3, UNNEST(t3.items) AS a WITH OFFSET AS i, "
       "UNNEST(t3.items) AS b WITH OFFSET AS o "
       "GROUP BY ROLLUP(i, o) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
       "0,0,15;0,1,17;0,NULL,32;1,0,17;1,1,19;1,NULL,36;NULL,NULL,68"},
      // Colliding offset, CUBE, GROUPING SETS, MIN/MAX, HAVING, opaque array.
      {"SELECT v, MIN(u.k * 2), MAX(u.k * 2) "
       "FROM t3, UNNEST(t3.items) AS u WITH OFFSET AS v "
       "GROUP BY CUBE(v) HAVING SUM(u.k * 2) > 15 ORDER BY 1 NULLS LAST",
       "1,18,18;NULL,14,18"},
      {"SELECT v, SUM(k.k * 2) FROM t3, UNNEST(ARRAY_REVERSE(t3.items)) AS k "
       "WITH OFFSET AS v GROUP BY GROUPING SETS ((v), ()) "
       "ORDER BY 1 NULLS LAST",
       "0,18;1,14;NULL,32"},
      // Dotted nested struct field path in UNNEST (including ROLLUP &
      // colliding alias/offset).
      {"SELECT o, SUM(u.sub.k * 2) FROM t_nested, UNNEST(t_nested.items) AS u "
       "WITH OFFSET AS o GROUP BY ROLLUP(o) ORDER BY 1 NULLS LAST",
       "0,6;1,8;NULL,14"},
      {"SELECT sub.sub.k, off FROM t_nested, UNNEST(t_nested.items) AS sub "
       "WITH OFFSET AS off ORDER BY off",
       "3,0;4,1"},
      {"SELECT u.sub.k, sub FROM t_nested, UNNEST(t_nested.items) AS u "
       "WITH OFFSET AS sub ORDER BY sub",
       "3,0;4,1"},
      // Unnamed UNNEST of statically unknown element expressions keeps the
      // element slot under `SELECT *` (with and without `WITH OFFSET`).
      {"SELECT * FROM UNNEST(ARRAY(SELECT 1))", "1"},
      {"SELECT (SELECT * FROM UNNEST(ARRAY(SELECT t FROM UNNEST([1]) t)))",
       "1"},
      {"SELECT * FROM UNNEST(ARRAY_REVERSE([1, 2]))", "2;1"},
      {"SELECT * FROM UNNEST([(STRUCT(1 AS x).x)])", "1"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT STRUCT(1 AS x, 2 AS y)))", "1,2"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT 1)) WITH OFFSET", "1,0"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT 1)) WITH OFFSET AS o", "1,0"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT 1)) WITH OFFSET AS `unnest`", "1,0"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT 1)) AS `unnest`", "1"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT 1)) AS `unnest` "
       "WITH OFFSET AS `unnest`",
       "1,0"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT 1)) WITH OFFSET AS `offset`", "1,0"},
      {"SELECT * EXCEPT (o) FROM UNNEST(ARRAY(SELECT 1)) WITH OFFSET AS o",
       "1"},
      {"SELECT * REPLACE (o + 5 AS o) FROM UNNEST(ARRAY(SELECT 1)) "
       "WITH OFFSET AS o",
       "1,5"},
      {"SELECT id FROM t3 WHERE id = 1 GROUP BY id "
       "HAVING (SELECT * FROM UNNEST(ARRAY(SELECT id))) = 1",
       "1"},
      // Non-UNNEST struct field arithmetic in ROLLUP and set operations.
      {"SELECT s.k, SUM(s.k * 2) FROM (SELECT STRUCT(7 AS k) AS s) "
       "GROUP BY ROLLUP(s.k) ORDER BY 1 NULLS LAST",
       "7,14;NULL,14"},
      {"SELECT k.k * 2 FROM t3, UNNEST(t3.items) AS k "
       "UNION ALL SELECT 99 ORDER BY 1",
       "14;18;99"},
      {"SELECT k.k * 2 FROM t3, UNNEST(t3.items) AS k "
       "UNION DISTINCT SELECT u.k * 2 FROM t3, UNNEST(t3.items) AS u "
       "ORDER BY 1",
       "14;18"},
      {"WITH c AS (SELECT u.k * 2 AS x FROM t3, UNNEST(t3.items) AS u) "
       "SELECT x FROM c UNION ALL SELECT 99 ORDER BY 1",
       "14;18;99"},
      {"SELECT * FROM (SELECT u.k * 2 AS x, u.v - 1 AS y "
       "FROM t3, UNNEST(t3.items) AS u) UNION ALL SELECT 99, 100 ORDER BY 1",
       "14,7;18,9;99,100"},
  });

  SqlEngine engine(*database_);
  for (const auto& [sql, expected_names] :
       std::vector<std::pair<std::string, std::vector<std::string>>>{
           {"SELECT * FROM UNNEST(ARRAY(SELECT 1))", {"unnest"}},
           {"SELECT * FROM UNNEST(ARRAY(SELECT 1)) WITH OFFSET AS o",
            {"unnest", "o"}},
           {"SELECT * FROM UNNEST(ARRAY(SELECT 1)) WITH OFFSET AS `unnest`",
            {"unnest", "unnest"}},
       }) {
    RunSql(&engine, context_.get(), sql);
    EXPECT_EQ(engine.ResultColumnNames(), expected_names) << sql;
  }

  for (const std::string& bad : {
           "SELECT u.k FROM t3, UNNEST(t3.items) AS u UNION ALL SELECT 'x'",
           "SELECT 'x' UNION ALL SELECT u.k FROM t3, UNNEST(t3.items) AS u",
           "SELECT u.k * 2 FROM t3, UNNEST(t3.items) AS u UNION ALL SELECT 'x'",
       }) {
    auto res = engine.Execute(*context_, bad);
    Status st = res.GetStatus();
    if (res.HasValue()) {
      (void)res.Value().Collect();
      st = res.Value().GetStatus();
    }
    EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument)
        << bad << ": " << st.GetMessage();
    EXPECT_NE(st.GetMessage().find("incompatible types"), std::string::npos)
        << bad << ": " << st.GetMessage();
  }

  for (const std::string& bad : {
           "SELECT STRUCT(7 AS k).k UNION ALL SELECT 'x'",
           "SELECT 'x' UNION ALL SELECT STRUCT(7 AS k).k",
           "SELECT IF(TRUE, STRUCT('a' AS x).x, 'b') UNION ALL "
           "SELECT IF(TRUE, STRUCT('a' AS c), STRUCT('b' AS c))",
           "SELECT IF(TRUE, STRUCT('a' AS c), STRUCT('b' AS c)) UNION ALL "
           "SELECT IF(TRUE, STRUCT('a' AS x).x, 'b')",
       }) {
    auto res = engine.Execute(*context_, bad);
    Status st = res.GetStatus();
    if (res.HasValue()) {
      (void)res.Value().Collect();
      st = res.Value().GetStatus();
    }
    EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument)
        << bad << ": " << st.GetMessage();
    EXPECT_NE(st.GetMessage().find("set operation value cannot be coerced"),
              std::string::npos)
        << bad << ": " << st.GetMessage();
  }
}

TEST_F(UnnestStructFieldTest,
       NestedStructDottedPathsPreserveCollidingVisibleColumns) {
  Query(
      "CREATE TABLE tn2 (id INT64, "
      "items ARRAY<STRUCT<sub STRUCT<k INT64, v STRING>, id INT64>>)");
  Query(
      "INSERT INTO tn2 VALUES "
      "(1, [STRUCT(STRUCT(20 AS k, 'b' AS v) AS sub, 100 AS id), "
      "     STRUCT(STRUCT(10 AS k, 'a' AS v) AS sub, 200 AS id)]), "
      "(2, [STRUCT(CAST(NULL AS STRUCT<k INT64, v STRING>) AS sub, "
      "     300 AS id)])");
  Query(
      "CREATE TABLE tn3 (id INT64, "
      "items ARRAY<STRUCT<a STRUCT<b STRUCT<c INT64>>, id INT64>>)");
  Query(
      "INSERT INTO tn3 VALUES "
      "(1, [STRUCT(STRUCT(STRUCT(42 AS c) AS b) AS a, 10 AS id), "
      "     STRUCT(STRUCT(STRUCT(7 AS c) AS b) AS a, 20 AS id)])");

  ExpectAll({
      // Hidden ORDER BY with colliding alias `AS k` and `WITH OFFSET AS k/v`.
      {"SELECT u.sub.k, tn2.id AS k FROM tn2, UNNEST(tn2.items) AS u "
       "ORDER BY u.id",
       "20,1;10,1;NULL,2"},
      {"SELECT u.sub.k, k FROM tn2, UNNEST(tn2.items) AS u WITH OFFSET AS k "
       "ORDER BY tn2.id, k",
       "20,0;10,1;NULL,0"},
      // DISTINCT and LIMIT over hidden ORDER BY.
      {"SELECT DISTINCT u.sub.k, tn2.id AS k FROM tn2, UNNEST(tn2.items) AS u "
       "ORDER BY u.id",
       "20,1;10,1;NULL,2"},
      {"SELECT u.sub.k, tn2.id AS k FROM tn2, UNNEST(tn2.items) AS u "
       "ORDER BY u.id LIMIT 2",
       "20,1;10,1"},
      // Derived tables keep both colliding columns and expose trailing name.
      {"SELECT * FROM (SELECT u.sub.k, tn2.id AS k FROM tn2, "
       "UNNEST(tn2.items) AS u ORDER BY u.id) q",
       "20,1;10,1;NULL,2"},
      {"SELECT k FROM (SELECT u.sub.k FROM tn2, UNNEST(tn2.items) AS u) q "
       "ORDER BY k NULLS LAST",
       "10;20;NULL"},
      // Duplicate dotted field projection with hidden ORDER BY.
      {"SELECT u.sub.k, u.sub.k FROM tn2, UNNEST(tn2.items) AS u "
       "ORDER BY u.id",
       "20,20;10,10;NULL,NULL"},
      // GROUP BY dotted path and derived table over grouped dotted path.
      {"SELECT u.sub.k, tn2.id AS k, COUNT(*) FROM tn2, UNNEST(tn2.items) AS u "
       "GROUP BY u.sub.k, tn2.id ORDER BY 1 NULLS LAST",
       "10,1,1;20,1,1;NULL,2,1"},
      {"SELECT k, cnt FROM (SELECT u.sub.k, COUNT(*) AS cnt FROM tn2, "
       "UNNEST(tn2.items) AS u GROUP BY u.sub.k) q ORDER BY k NULLS LAST",
       "10,1;20,1;NULL,1"},
      // 3-level nested path u.a.b.c with colliding alias and offset.
      {"SELECT u.a.b.c, tn3.id AS c FROM tn3, UNNEST(tn3.items) AS u "
       "ORDER BY u.id",
       "42,1;7,1"},
      {"SELECT u.a.b.c, c FROM tn3, UNNEST(tn3.items) AS u WITH OFFSET AS c "
       "ORDER BY tn3.id, c",
       "42,0;7,1"},
      // Explicit dotted alias colliding with unqualified column in hidden sort.
      {"SELECT tn2.id AS `sub.k`, tn2.id + 10 AS k FROM tn2, "
       "UNNEST(tn2.items) AS u ORDER BY u.id",
       "1,11;1,11;2,12"},
      {"SELECT * FROM (SELECT tn2.id AS `sub.k`, tn2.id + 10 AS k FROM tn2, "
       "UNNEST(tn2.items) AS u ORDER BY u.id) q",
       "1,11;1,11;2,12"},
  });

  // String field + colliding WITH OFFSET AS v.
  const std::vector<Row> v_rows = Query(
      "SELECT u.sub.k, u.sub.v, v FROM tn2, UNNEST(tn2.items) AS u "
      "WITH OFFSET AS v ORDER BY tn2.id, v");
  ASSERT_EQ(v_rows.size(), 3U);
  EXPECT_EQ(v_rows[0][0], Value(20));
  EXPECT_EQ(v_rows[0][1], Value("b"));
  EXPECT_EQ(v_rows[0][2], Value(0));
  EXPECT_EQ(v_rows[1][0], Value(10));
  EXPECT_EQ(v_rows[1][1], Value("a"));
  EXPECT_EQ(v_rows[1][2], Value(1));
  EXPECT_TRUE(v_rows[2][0].IsNull());
  EXPECT_TRUE(v_rows[2][1].IsNull());
  EXPECT_EQ(v_rows[2][2], Value(0));
}

TEST_F(UnnestStructFieldTest, DeclaredFieldTypingSetOpWideningAndEmptyCtasMv) {
  Query(
      "CREATE TABLE t_typed (id INT64, "
      "items ARRAY<STRUCT<k INT64, v INT64, d FLOAT64, n NUMERIC, s STRING>>)");
  Query(
      "INSERT INTO t_typed VALUES "
      "(1, [STRUCT(7 AS k, 3 AS v, 1.5 AS d, NUMERIC '2.50' AS n, 'foo' AS s),"
      "     STRUCT(9 AS k, 5 AS v, 2.5 AS d, NUMERIC '3.50' AS n, 'bar' AS "
      "s)])");
  Query(
      "CREATE TABLE t_empty (id INT64, "
      "items ARRAY<STRUCT<k INT64, d FLOAT64, n NUMERIC, s STRING>>)");
  Query(
      "CREATE TABLE t_null_rows (id INT64, "
      "items ARRAY<STRUCT<k INT64, d FLOAT64, s STRING>>)");
  Query(
      "INSERT INTO t_null_rows VALUES "
      "(1, [STRUCT(CAST(NULL AS INT64) AS k, CAST(NULL AS FLOAT64) AS d, "
      "     CAST(NULL AS STRING) AS s)])");

  auto check_doubles = [&](const std::string& sql,
                           const std::vector<double>& expected) {
    SCOPED_TRACE(sql);
    const std::vector<Row> rows = Query(sql);
    ASSERT_EQ(rows.size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
      ASSERT_EQ(rows[i][0].type, ValueType::kDouble)
          << "row " << i << " got " << rows[i][0];
      EXPECT_DOUBLE_EQ(rows[i][0].value.double_value, expected[i]);
    }
  };

  for (const bool force_spill : {false, true}) {
    const ScopedEnvVar spill_env("TINYLAMB_ALWAYS_SPILL",
                                 force_spill ? "1" : nullptr);
    SCOPED_TRACE(force_spill ? "spill=on" : "spill=off");

    // C9-P0-2: AVG(u.k), u.k / 2, u.d, u.n, SUM(u.d), u.k UNION ALL u.d,
    // LAG(u.d), CTEs, ROLLUP, and genuinely dynamic unknown-shape widening.
    check_doubles(
        "SELECT AVG(u.k) AS x FROM t_typed, UNNEST(t_typed.items) AS u "
        "UNION ALL SELECT 99 ORDER BY 1",
        {8.0, 99.0});
    check_doubles(
        "SELECT 99 AS x UNION ALL "
        "SELECT AVG(u.k) FROM t_typed, UNNEST(t_typed.items) AS u ORDER BY 1",
        {8.0, 99.0});
    check_doubles(
        "SELECT u.k / 2 AS x FROM t_typed, UNNEST(t_typed.items) AS u "
        "UNION ALL SELECT 99 ORDER BY 1",
        {3.5, 4.5, 99.0});
    check_doubles(
        "SELECT u.d AS x FROM t_typed, UNNEST(t_typed.items) AS u "
        "UNION ALL SELECT 99 ORDER BY 1",
        {1.5, 2.5, 99.0});
    check_doubles(
        "SELECT 99 AS x UNION ALL "
        "SELECT u.d FROM t_typed, UNNEST(t_typed.items) AS u ORDER BY 1",
        {1.5, 2.5, 99.0});
    check_doubles(
        "SELECT SUM(u.d) AS x FROM t_typed, UNNEST(t_typed.items) AS u "
        "UNION ALL SELECT 99 ORDER BY 1",
        {4.0, 99.0});
    check_doubles(
        "SELECT u.k AS x FROM t_typed, UNNEST(t_typed.items) AS u "
        "UNION ALL SELECT u.d FROM t_typed, UNNEST(t_typed.items) AS u "
        "ORDER BY 1",
        {1.5, 2.5, 7.0, 9.0});
    check_doubles(
        "SELECT LAG(u.d, 1, 0.5) OVER (ORDER BY u.k) AS x "
        "FROM t_typed, UNNEST(t_typed.items) AS u "
        "UNION ALL SELECT 99 ORDER BY 1",
        {0.5, 1.5, 99.0});
    check_doubles(
        "WITH c AS (SELECT u.d AS x FROM t_typed, UNNEST(t_typed.items) AS u) "
        "SELECT 99 AS x UNION ALL SELECT x FROM c ORDER BY 1",
        {1.5, 2.5, 99.0});
    check_doubles(
        "SELECT SUM(x) FROM ("
        "SELECT 99 AS x UNION ALL "
        "SELECT u.d FROM t_typed, UNNEST(t_typed.items) AS u)",
        {103.0});

    // Dynamic unknown-shape numeric widening (both orders + wrapped SUM/GROUP
    // BY/ORDER BY).
    check_doubles(
        "SELECT 99 AS x UNION ALL SELECT STRUCT(1.5 AS d).d ORDER BY 1",
        {1.5, 99.0});
    check_doubles(
        "SELECT STRUCT(1.5 AS d).d AS x UNION ALL SELECT 99 ORDER BY 1",
        {1.5, 99.0});
    check_doubles(
        "SELECT STRUCT(7 AS k).k AS x UNION ALL SELECT STRUCT(1.5 AS d).d "
        "ORDER BY 1",
        {1.5, 7.0});
    check_doubles(
        "SELECT SUM(x) FROM ("
        "SELECT 99 AS x UNION ALL SELECT STRUCT(1.5 AS d).d)",
        {100.5});
    const std::vector<Row> grp_rows = Query(
        "SELECT x, COUNT(*) FROM ("
        "SELECT 99 AS x UNION ALL SELECT STRUCT(99.0 AS d).d) "
        "GROUP BY x");
    ASSERT_EQ(grp_rows.size(), 1U);
    EXPECT_EQ(grp_rows[0][0].type, ValueType::kDouble);
    EXPECT_DOUBLE_EQ(grp_rows[0][0].value.double_value, 99.0);
    EXPECT_EQ(grp_rows[0][1], Value(2));

    // NUMERIC widening (both declared and unknown-shape) and AVG(NUMERIC).
    for (const std::string& num_sql : {
             "SELECT u.n AS x FROM t_typed, UNNEST(t_typed.items) AS u "
             "UNION ALL SELECT 99 ORDER BY 1",
             "SELECT 99 AS x UNION ALL "
             "SELECT u.n FROM t_typed, UNNEST(t_typed.items) AS u ORDER BY 1",
             "SELECT AVG(u.n) AS x FROM t_typed, UNNEST(t_typed.items) AS u "
             "UNION ALL SELECT 99 ORDER BY 1",
             "SELECT 99 AS x UNION ALL SELECT STRUCT(NUMERIC '2.50' AS n).n "
             "ORDER BY 1",
         }) {
      SCOPED_TRACE(num_sql);
      const std::vector<Row> nr = Query(num_sql);
      ASSERT_GE(nr.size(), 2U);
      for (const Row& r : nr) {
        EXPECT_EQ(r[0].type, ValueType::kNumeric) << r[0];
      }
    }

    // ROLLUP over declared DOUBLE/NUMERIC fields.
    const std::vector<Row> rollup_rows = Query(
        "SELECT o, SUM(u.d) FROM t_typed, UNNEST(t_typed.items) AS u "
        "WITH OFFSET AS o GROUP BY ROLLUP(o) ORDER BY 1 NULLS LAST");
    ASSERT_EQ(rollup_rows.size(), 3U);
    EXPECT_DOUBLE_EQ(rollup_rows[0][1].value.double_value, 1.5);
    EXPECT_DOUBLE_EQ(rollup_rows[1][1].value.double_value, 2.5);
    EXPECT_DOUBLE_EQ(rollup_rows[2][1].value.double_value, 4.0);
  }

  // Multi-tile (> 1024 rows) unknown-shape numeric widening + CTAS + spill.
  {
    const ScopedEnvVar spill_env("TINYLAMB_ALWAYS_SPILL", "1");
    Query(
        "CREATE TABLE dst_wide_dyn AS "
        "SELECT x FROM UNNEST(GENERATE_ARRAY(1, 1200)) AS x "
        "UNION ALL SELECT STRUCT(0.5 AS d).d");
    const std::vector<Row> agg =
        Query("SELECT COUNT(*), SUM(x) FROM dst_wide_dyn");
    ASSERT_EQ(agg.size(), 1U);
    EXPECT_EQ(agg[0][0], Value(1201));
    EXPECT_EQ(agg[0][1].type, ValueType::kDouble);
    EXPECT_DOUBLE_EQ(agg[0][1].value.double_value, 720600.5);
    Query("INSERT INTO dst_wide_dyn VALUES (2.25)");
    EXPECT_EQ(Query("SELECT COUNT(*) FROM dst_wide_dyn")[0][0], Value(1202));
  }

  // C9-P1-1: empty CTAS, LIMIT 0 CTAS, all-NULL CTAS, and empty MV + REFRESH
  // preserve declared static field types instead of falling back to STRING.
  Query(
      "CREATE TABLE dst_em AS "
      "SELECT u.k AS k, u.k * 2 AS k2, u.d AS d, u.n AS n "
      "FROM t_empty, UNNEST(t_empty.items) AS u");
  Query("INSERT INTO dst_em VALUES (1, 2, 1.5, NUMERIC '3.25')");
  const std::vector<Row> em_rows = Query("SELECT k, k2, d, n FROM dst_em");
  ASSERT_EQ(em_rows.size(), 1U);
  EXPECT_EQ(em_rows[0][0], Value(1));
  EXPECT_EQ(em_rows[0][1], Value(2));
  EXPECT_DOUBLE_EQ(em_rows[0][2].value.double_value, 1.5);
  EXPECT_EQ(em_rows[0][3].type, ValueType::kNumeric);

  Query(
      "CREATE TABLE dst_l0 AS "
      "SELECT u.k AS k, u.k / 2 AS half_k "
      "FROM t_typed, UNNEST(t_typed.items) AS u LIMIT 0");
  Query("INSERT INTO dst_l0 VALUES (10, 5.5)");
  const std::vector<Row> l0_rows = Query("SELECT k, half_k FROM dst_l0");
  ASSERT_EQ(l0_rows.size(), 1U);
  EXPECT_EQ(l0_rows[0][0], Value(10));
  EXPECT_DOUBLE_EQ(l0_rows[0][1].value.double_value, 5.5);

  Query(
      "CREATE TABLE dst_all_null AS "
      "SELECT u.k AS k, u.d AS d "
      "FROM t_null_rows, UNNEST(t_null_rows.items) AS u");
  Query("INSERT INTO dst_all_null VALUES (42, 3.25)");
  EXPECT_EQ(Query("SELECT COUNT(*) FROM dst_all_null")[0][0], Value(2));

  Query(
      "CREATE MATERIALIZED VIEW mv_em AS "
      "SELECT u.k * 2 AS k2, u.d AS d, u.s AS s "
      "FROM t_empty, UNNEST(t_empty.items) AS u");
  Query(
      "INSERT INTO t_empty VALUES "
      "(1, [STRUCT(5 AS k, 1.25 AS d, NUMERIC '9.5' AS n, 'ok' AS s)])");
  Query("REFRESH MATERIALIZED VIEW mv_em");
  const std::vector<Row> mv_rows = Query("SELECT k2, d, s FROM mv_em");
  ASSERT_EQ(mv_rows.size(), 1U);
  EXPECT_EQ(mv_rows[0][0], Value(10));
  EXPECT_DOUBLE_EQ(mv_rows[0][1].value.double_value, 1.25);
  EXPECT_EQ(mv_rows[0][2], Value("ok"));

  // C9-P2-1: UPPER/LOWER/SUBSTR over declared STRING fields and guaranteed-
  // STRING builtins over unknown-shape fields fail statically against INT64
  // even when the UNNEST input table is empty, while UPPER over BYTES stays
  // compatible with BYTES.
  Query(
      "CREATE TABLE t_empty2 (id INT64, "
      "items ARRAY<STRUCT<k INT64, s STRING>>)");
  Query(
      "CREATE TABLE t_empty_bytes (id INT64, "
      "items ARRAY<STRUCT<b BYTES>>)");
  {
    SqlEngine engine(*database_);
    for (const std::string& bad : {
             "SELECT UPPER(u.s) FROM t_empty2, UNNEST(t_empty2.items) AS u "
             "UNION ALL SELECT 99",
             "SELECT 99 UNION ALL "
             "SELECT LOWER(u.s) FROM t_empty2, UNNEST(t_empty2.items) AS u",
             "SELECT INITCAP(u.s) FROM t_empty2, "
             "UNNEST(IF(TRUE, [STRUCT('a' AS s)], [STRUCT(1 AS x)])) AS u "
             "UNION ALL SELECT 99",
             "SELECT FORMAT('%s', STRUCT('a' AS s).s) UNION ALL SELECT 99",
             "SELECT TO_JSON_STRING(STRUCT('a' AS s).s) UNION ALL SELECT 99",
         }) {
      SCOPED_TRACE(bad);
      auto res = engine.Execute(*context_, bad);
      Status st = res.GetStatus();
      if (res.HasValue()) {
        (void)res.Value().Collect();
        st = res.Value().GetStatus();
      }
      EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument)
          << bad << ": " << st.GetMessage();
      EXPECT_NE(st.GetMessage().find("incompatible types"), std::string::npos)
          << bad << ": " << st.GetMessage();
    }
    const std::vector<Row> bytes_rows = Query(
        "SELECT UPPER(u.b) FROM t_empty_bytes, UNNEST(t_empty_bytes.items) AS "
        "u UNION ALL SELECT b'ab'");
    ASSERT_EQ(bytes_rows.size(), 1U);
    EXPECT_EQ(bytes_rows[0][0].type, ValueType::kBytes);
  }
}

TEST_F(UnnestStructFieldTest,
       UnnamedArraySelectAsStructAndUnknownShapeStructUnnest) {
  Query("CREATE TABLE t3 (id INT64, items ARRAY<STRUCT<k INT64, v INT64>>)");
  Query(
      "INSERT INTO t3 VALUES "
      "(1, [STRUCT(7 AS k, 8 AS v), STRUCT(9 AS k, 10 AS v)])");
  Query("CREATE TABLE t_src (a INT64, b INT64)");
  Query("INSERT INTO t_src VALUES (1, 10), (2, 20)");

  ExpectAll({
      // ARRAY(SELECT AS STRUCT ...): 1-col, multi-col, WITH OFFSET, WHERE,
      // UNION ALL.
      {"SELECT * FROM UNNEST(ARRAY(SELECT AS STRUCT 7 AS k, 8 AS v))", "7,8"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT AS STRUCT 7 AS k))", "7"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT AS STRUCT 7 AS k, 8 AS v)) "
       "WITH OFFSET AS o",
       "7,8,0"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT AS STRUCT a AS k, b AS v "
       "FROM t_src WHERE a > 1))",
       "2,20"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT AS STRUCT 7 AS k, 8 AS v "
       "UNION ALL SELECT AS STRUCT 9 AS k, 10 AS v)) ORDER BY 1",
       "7,8;9,10"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT AS STRUCT 7 AS k, 8 AS v "
       "UNION ALL SELECT 9, 10)) ORDER BY 1",
       "7,8;9,10"},
      // Bare declared struct fields in SELECT / WHERE / correlated UNNEST /
      // REPLACE (matching constant UNNEST([STRUCT(...)]) value-table scope).
      {"SELECT k, v FROM UNNEST(ARRAY(SELECT AS STRUCT 7 AS k, 8 AS v))",
       "7,8"},
      {"SELECT * FROM UNNEST(ARRAY(SELECT AS STRUCT a AS k, b AS v "
       "FROM t_src)) WHERE k > 1",
       "2,20"},
      {"SELECT t_src.a, k, v FROM t_src, "
       "UNNEST(ARRAY(SELECT AS STRUCT t_src.a AS k, t_src.b AS v)) "
       "ORDER BY t_src.a",
       "1,1,10;2,2,20"},
      {"SELECT k, v FROM t3, UNNEST(t3.items) ORDER BY k", "7,8;9,10"},
      {"SELECT k, v FROM UNNEST(ARRAY_REVERSE([STRUCT(7 AS k, 8 AS v)]))",
       "7,8"},
      {"SELECT * REPLACE (k + 1 AS k) FROM "
       "UNNEST(ARRAY(SELECT AS STRUCT 7 AS k, 8 AS v))",
       "8,8"},
      // Multi-UNNEST range-variable precedence: unique WITH OFFSET / alias
      // beats implicit value-table struct fields in either FROM order (incl.
      // ROLLUP and correlated subqueries).
      {"SELECT a.k, b.v, i, v FROM t3, "
       "UNNEST(t3.items) AS a WITH OFFSET AS i, "
       "UNNEST(t3.items) AS b WITH OFFSET AS v ORDER BY 3, 4",
       "7,8,0,0;7,10,0,1;9,8,1,0;9,10,1,1"},
      {"SELECT b.v, a.k, v, i FROM t3, "
       "UNNEST(t3.items) AS b WITH OFFSET AS v, "
       "UNNEST(t3.items) AS a WITH OFFSET AS i ORDER BY 4, 3",
       "8,7,0,0;10,7,1,0;8,9,0,1;10,9,1,1"},
      {"SELECT i, v, COUNT(*) FROM t3, "
       "UNNEST(t3.items) AS a WITH OFFSET AS i, "
       "UNNEST(t3.items) AS b WITH OFFSET AS v "
       "GROUP BY ROLLUP(i, v) ORDER BY i NULLS LAST, v NULLS LAST",
       "0,0,1;0,1,1;0,NULL,2;1,0,1;1,1,1;1,NULL,2;NULL,NULL,4"},
      {"SELECT (SELECT i * 10 + v) FROM t3, "
       "UNNEST(t3.items) AS a WITH OFFSET AS i, "
       "UNNEST(t3.items) AS b WITH OFFSET AS v ORDER BY 1",
       "0;1;10;11"},
      {"SELECT a.k, v FROM UNNEST([STRUCT(7 AS k, 8 AS v)]) AS a, "
       "UNNEST([10, 20]) AS b WITH OFFSET AS v ORDER BY v",
       "7,0;7,1"},
      // ARRAY_REVERSE / ARRAY_SLICE over struct arrays (unnamed & with `unnest`
      // qualifier).
      {"SELECT * FROM UNNEST(ARRAY_REVERSE([STRUCT(7 AS k, 8 AS v)]))", "7,8"},
      {"SELECT t3.id, `unnest`.k, `unnest`.v FROM t3, "
       "UNNEST(ARRAY_REVERSE(t3.items))",
       "1,9,10;1,7,8"},
      {"SELECT t3.id, u.k, u.v FROM t3, UNNEST(ARRAY_SLICE(t3.items, 1, 1)) "
       "AS u",
       "1,7,8"},
      {"SELECT t3.id, u.k, u.v FROM t3, UNNEST(ARRAY_SLICE(t3.items, 2, 2)) "
       "AS u",
       "1,9,10"},
      // Scalar unnamed UNNESTs remain intact.
      {"SELECT * FROM UNNEST(ARRAY(SELECT 1))", "1"},
      {"SELECT * FROM UNNEST(ARRAY_REVERSE([10, 20]))", "20;10"},
      // Genuinely unknown-shape unnamed struct UNNEST (mismatched IF branches):
      // `unnest`.k / `unnest`.v read the struct element, never NULL!
      {"SELECT `unnest`.k, `unnest`.v FROM UNNEST(IF(TRUE, "
       "[STRUCT(7 AS k, 8 AS v)], [STRUCT(9 AS x)]))",
       "7,8"},
      {"SELECT `unnest`.k, o FROM UNNEST(IF(TRUE, "
       "[STRUCT(7 AS k, 8 AS v), STRUCT(11 AS k, 12 AS v)], "
       "[STRUCT(9 AS x)])) WITH OFFSET AS o ORDER BY o",
       "7,0;11,1"},
  });

  // SELECT * over ARRAY_SLICE(t3.items, 1, 1) expands struct fields [k, v].
  const std::vector<Row> slice_star =
      Query("SELECT * FROM t3, UNNEST(ARRAY_SLICE(t3.items, 1, 1))");
  ASSERT_EQ(slice_star.size(), 1U);
  ASSERT_EQ(slice_star[0].Count(), 4U);
  EXPECT_EQ(slice_star[0][0], Value(1));
  EXPECT_EQ(slice_star[0][2], Value(7));
  EXPECT_EQ(slice_star[0][3], Value(8));

  // Unnamed fields in ARRAY(SELECT AS STRUCT 7, 8) and genuinely unknown-shape
  // SELECT * return the actual STRUCT element, never NULL.
  const std::vector<Row> unnamed_as_struct =
      Query("SELECT * FROM UNNEST(ARRAY(SELECT AS STRUCT 7, 8))");
  ASSERT_EQ(unnamed_as_struct.size(), 1U);
  ASSERT_EQ(unnamed_as_struct[0][0].type, ValueType::kStruct);
  ASSERT_EQ(unnamed_as_struct[0][0].StructFields().size(), 2U);
  EXPECT_EQ(unnamed_as_struct[0][0].StructFields()[0].second, Value(7));
  EXPECT_EQ(unnamed_as_struct[0][0].StructFields()[1].second, Value(8));

  const std::vector<Row> unknown_star = Query(
      "SELECT * FROM UNNEST(IF(TRUE, [STRUCT(7 AS k, 8 AS v)], "
      "[STRUCT(9 AS x)])) WITH OFFSET AS o");
  ASSERT_EQ(unknown_star.size(), 1U);
  ASSERT_EQ(unknown_star[0][0].type, ValueType::kStruct);
  EXPECT_EQ(unknown_star[0][0].StructFields()[0].second, Value(7));
  EXPECT_EQ(unknown_star[0][0].StructFields()[1].second, Value(8));
  EXPECT_EQ(unknown_star[0][1], Value(0));

  // Regular column vs implicit field, implicit field vs implicit field,
  // regular column vs range variable, and range variable vs range variable
  // stay ambiguous.
  Query(
      "CREATE TABLE tk (k INT64, v INT64, "
      "items ARRAY<STRUCT<k INT64, v INT64>>)");
  Query("INSERT INTO tk VALUES (1, 2, [STRUCT(7 AS k, 8 AS v)])");
  SqlEngine engine(*database_);
  for (const std::string& ambig : {
           "SELECT k FROM tk, UNNEST(tk.items) AS u",
           "SELECT k FROM t3, UNNEST(t3.items) AS a, UNNEST(t3.items) AS b",
           "SELECT v FROM tk, UNNEST(tk.items) AS a WITH OFFSET AS i, "
           "UNNEST(tk.items) AS b WITH OFFSET AS v",
           "SELECT v FROM t3, UNNEST(t3.items) AS a WITH OFFSET AS v, "
           "UNNEST(t3.items) AS b WITH OFFSET AS v",
       }) {
    const auto res = engine.Execute(*context_, ambig);
    ASSERT_FALSE(res.HasValue()) << ambig;
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kAmbiguousQuery)
        << ambig << ": " << res.GetStatus().GetMessage();
  }
}

TEST_F(UnnestStructFieldTest,
       ScalarConstantUnnestSelfCollidingOffsetPreservesOffsetAndNames) {
  ExpectAll({
      {"SELECT * FROM UNNEST([10, 20]) AS u WITH OFFSET AS u", "10,0;20,1"},
      {"SELECT * FROM UNNEST([10, 20]) AS u WITH OFFSET AS U", "10,0;20,1"},
      {"SELECT * FROM UNNEST([10, 20]) AS u WITH OFFSET AS `u$offset`",
       "10,0;20,1"},
      {"SELECT * FROM UNNEST([10, 20]) AS `u$offset` WITH OFFSET AS `u$offset`",
       "10,0;20,1"},
      {"SELECT * FROM UNNEST([10, 20]) WITH OFFSET AS `unnest`", "10,0;20,1"},
      {"SELECT * FROM (SELECT * FROM UNNEST([10, 20]) AS u WITH OFFSET AS u) q",
       "10,0;20,1"},
  });

  SqlEngine engine(*database_);
  for (const auto& [sql, expected_names] :
       std::vector<std::pair<std::string, std::vector<std::string>>>{
           {"SELECT * FROM UNNEST([10, 20]) AS u WITH OFFSET AS u", {"u", "u"}},
           {"SELECT * FROM UNNEST([10, 20]) AS u WITH OFFSET AS U", {"u", "U"}},
           {"SELECT * FROM UNNEST([10, 20]) AS u WITH OFFSET AS `u$offset`",
            {"u", "u$offset"}},
           {"SELECT * FROM UNNEST([10, 20]) AS `u$offset` WITH OFFSET AS "
            "`u$offset`",
            {"u$offset", "u$offset"}},
           {"SELECT * FROM UNNEST([10, 20]) WITH OFFSET AS `unnest`",
            {"unnest", "unnest"}},
       }) {
    RunSql(&engine, context_.get(), sql);
    EXPECT_EQ(engine.ResultColumnNames(), expected_names) << sql;
  }
}

TEST_F(ParenthesizedJoinScopeTest, UsingRejectsColumnsEitherSideLacks) {
  ExpectAll({
      {"SELECT * FROM a JOIN t USING (id)", "1,10"},
      {"SELECT * FROM a LEFT JOIN t USING (id) ORDER BY id", "1,10;3,NULL"},
      {"SELECT id, v, y FROM t JOIN (a2 JOIN b2 USING (id)) USING (id) "
       "ORDER BY id",
       "1,10,20;2,20,21"},
      {"SELECT id, z FROM a2 JOIN b2 USING (id) JOIN c2 USING (id) ORDER BY z",
       "1,30;1,31"},
      {"WITH c AS (SELECT id FROM t) SELECT id FROM a JOIN c USING (id)", "1"},
      {"SELECT id FROM a JOIN UNNEST([1, 2]) AS id USING (id)", "1"},
  });
  Query("CREATE TABLE d (other INT64)");
  Query("INSERT INTO d VALUES (10), (20)");
  for (const std::string& sql : {
           "SELECT * FROM a JOIN d USING (id)",
           "SELECT * FROM a LEFT JOIN d USING (id)",
           "SELECT * FROM d FULL JOIN a USING (id)",
           "SELECT * FROM a, a2 JOIN d USING (id)",
           "SELECT * FROM a JOIN (d JOIN b2 USING (id)) ON a.id = b2.id",
           "SELECT * FROM a2 JOIN (d CROSS JOIN c2) USING (x)",
           "WITH c AS (SELECT other FROM d) SELECT * FROM a JOIN c USING (id)",
           "SELECT * FROM a JOIN (SELECT 1 AS k) q USING (id)",
           "SELECT * FROM a, UNNEST([1]) AS u JOIN d USING (id)",
           "SELECT COUNT(*) FROM a JOIN d USING (id)",
       }) {
    EXPECT_NE(ErrorOf(sql).find("in USING clause not found"), std::string::npos)
        << sql << ": " << ErrorOf(sql);
  }
  for (const std::string& sql : {
           "SELECT * FROM (SELECT * FROM a JOIN d USING (id)) q",
           "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM a2 JOIN d USING (id))",
       }) {
    EXPECT_FALSE(ErrorOf(sql).empty()) << sql;
  }
}

TEST_F(UnnestStructFieldTest, BareNamesOfTwoRelationsAreAmbiguous) {
  Query("CREATE TABLE tx (x INT64)");
  Query("INSERT INTO tx VALUES (1)");

  ExpectAll({
      {"SELECT tx.x FROM tx, UNNEST([7]) AS x", "1"},
      {"SELECT x.x FROM tx, UNNEST([7]) AS x", "7"},
      {"SELECT x, y FROM tx, UNNEST([7]) AS y", "1,7"},
      {"SELECT tx.x + 1 AS y FROM tx, UNNEST([7]) AS x ORDER BY y", "2"},
      // ORDER BY and GROUP BY may name the one output column instead.
      {"SELECT tx.x FROM tx, UNNEST([7]) AS x ORDER BY x", "1"},
      {"SELECT x.x AS x, COUNT(*) FROM tx, UNNEST([7]) AS x GROUP BY x", "7,1"},
      // UNNEST reads only the relations before it.
      {"SELECT y FROM f, UNNEST([id]) AS y, b WHERE b.id = 4 ORDER BY 1",
       "1;2;3"},
      // USING leaves one column of the name.
      {"SELECT id, x FROM f JOIN b USING (id), UNNEST(b.arr) AS x "
       "WHERE id > 1 ORDER BY id",
       "2,5"},
      {"SELECT id, COUNT(*) FROM f JOIN b USING (id), UNNEST(b.arr) AS x "
       "GROUP BY id ORDER BY id",
       "1,2;2,1"},
      {"SELECT id, x FROM f JOIN b USING (id) JOIN tx ON id = tx.x, "
       "UNNEST(b.arr) AS y JOIN UNNEST([7]) AS z ON id < z ORDER BY y",
       "1,1;1,1"},
  });
  for (const std::string& sql : {
           "SELECT x FROM tx, UNNEST([7]) AS x",
           "SELECT x + 1 AS y FROM tx, UNNEST([7]) AS x",
           "SELECT 1 FROM tx, UNNEST([7]) AS x WHERE x > 0",
           "SELECT 1 FROM tx JOIN UNNEST([7]) AS x ON x > 0",
           "SELECT 1 FROM tx LEFT JOIN UNNEST([7]) AS x ON x > 0",
           "SELECT MAX(x) FROM tx, UNNEST([7]) AS x",
           "SELECT COUNT(*) FROM tx, UNNEST([7]) AS x GROUP BY x",
           "SELECT 1 AS one FROM tx, UNNEST([7]) AS x ORDER BY x",
           "SELECT * FROM tx, UNNEST([7]) AS x ORDER BY x",
           "SELECT x FROM f JOIN b ON f.id = b.id, UNNEST([id]) AS x",
           "SELECT ROW_NUMBER() OVER () FROM tx, UNNEST([7]) AS x WHERE x > 0",
           "SELECT id FROM f JOIN b USING (id), s, UNNEST(b.arr) AS x",
       }) {
    EXPECT_NE(ErrorOf(sql).find("ambiguous"), std::string::npos)
        << sql << ": " << ErrorOf(sql);
  }
}

TEST_F(UnnestJoinRoutingTest, HiddenSortColumnsKeepRepeatedOutputNames) {
  const std::string u =
      "(SELECT 1 AS n, 5 AS m, 9 AS i UNION ALL SELECT 2, 6, 8) AS s ";
  ExpectAll({
      {"SELECT s.n AS q, s.m AS q FROM " + u + "ORDER BY s.i", "2,6;1,5"},
      {"SELECT s.n, s.m AS n FROM " + u + "ORDER BY i", "2,6;1,5"},
      {"SELECT s.n, s.m AS n FROM " + u + "ORDER BY s.m DESC", "2,6;1,5"},
      {"SELECT s.n AS q, s.m AS q FROM " + u + "ORDER BY s.i LIMIT 1", "2,6"},
      {"SELECT DISTINCT s.n AS q, s.m AS q FROM " + u + "ORDER BY 1",
       "1,5;2,6"},
      {"SELECT id AS q, x AS q FROM b, UNNEST(b.arr) AS x ORDER BY -x",
       "1,20;1,10;2,5"},
      {"SELECT id AS q, x AS q FROM b, UNNEST(b.arr) AS x ORDER BY -x LIMIT 1",
       "1,20"},
      {"SELECT id AS q, x AS q, COUNT(*) FROM b, UNNEST(b.arr) AS x "
       "GROUP BY id, x ORDER BY -x",
       "1,20,1;1,10,1;2,5,1"},
      {"SELECT id AS q, x AS q, RANK() OVER (ORDER BY id) FROM b, "
       "UNNEST(b.arr) AS x ORDER BY -x",
       "1,20,1;1,10,1;2,5,3"},
  });
  SqlEngine engine(*database_);
  RunSql(&engine, context_.get(),
         "SELECT s.n AS q, s.m AS q FROM " + u + "ORDER BY s.i");
  EXPECT_EQ(engine.ResultColumnNames(), (std::vector<std::string>{"q", "q"}));
}

class RepeatedColumnTest : public IntegerRowsTest {
 protected:
  void SetUp() override {
    SqlDmlPathsCoverageTest::SetUp();
    if (IsSkipped()) {
      return;
    }
    Query("CREATE TABLE a (id INT64, v INT64, arr ARRAY<INT64>)");
    Query("INSERT INTO a VALUES (1, 10, [5, 6])");
    Query("CREATE TABLE b (id INT64, v INT64)");
    Query("INSERT INTO b VALUES (1, 20)");
  }
};

TEST_F(RepeatedColumnTest, StarKeepsEveryColumnOfDerivedTables) {
  ExpectAll({
      {"SELECT * FROM (SELECT 1 AS x, 2 AS x)", "1,2"},
      {"SELECT s.* FROM (SELECT 1 AS x, 2 AS X, 3 AS x) AS s", "1,2,3"},
      {"SELECT *, 9 FROM (SELECT 1 AS x, 2 AS x, 3 AS `x$2`)", "1,2,3,9"},
      {"SELECT DISTINCT * FROM (SELECT 1 AS x, 2 AS x)", "1,2"},
      {"SELECT * FROM (SELECT 1 AS x, 2 AS x) ORDER BY 2 LIMIT 1", "1,2"},
      {"SELECT * FROM (SELECT * FROM (SELECT 1 AS x, 2 AS x))", "1,2"},
      {"SELECT * FROM (SELECT 1 AS x, 2 AS x UNION ALL SELECT 3, 4) "
       "ORDER BY 1",
       "1,2;3,4"},
      {"SELECT * FROM ((SELECT 1 AS x, 2 AS x LIMIT 1) UNION ALL SELECT 3, 4) "
       "ORDER BY 1",
       "1,2;3,4"},
      {"SELECT * FROM (SELECT a.id, a.v, b.id, b.v FROM a JOIN b "
       "ON a.id = b.id)",
       "1,10,1,20"},
      {"SELECT * FROM (SELECT * EXCEPT (arr) FROM a JOIN b ON a.id = b.id)",
       "1,10,1,20"},
      {"SELECT * FROM (SELECT a.* EXCEPT (arr), b.* FROM a, b)", "1,10,1,20"},
      {"SELECT * FROM (SELECT b.*, c.* FROM a JOIN b USING (id) "
       "JOIN (SELECT 1 AS id, 30 AS v) AS c USING (id))",
       "1,20,1,30"},
      {"SELECT * FROM (SELECT * FROM b JOIN (SELECT 1 AS id, 30 AS v) AS c "
       "USING (id))",
       "1,20,30"},
      {"SELECT * FROM (SELECT v, COUNT(*) AS v FROM b GROUP BY v)", "20,1"},
      {"SELECT * FROM (SELECT 1 AS x, 2 AS x), (SELECT 3 AS x)", "1,2,3"},
      {"SELECT q.* FROM b JOIN (SELECT 1 AS x, 2 AS x, 1 AS id) AS q "
       "ON q.id = b.id",
       "1,2,1"},
      {"SELECT * FROM (SELECT 1 AS x, 2 AS x), UNNEST([5, 6]) AS u ORDER BY u",
       "1,2,5;1,2,6"},
      {"SELECT * FROM (SELECT a.id, b.id, x FROM a, b, UNNEST(a.arr) AS x) "
       "ORDER BY x",
       "1,1,5;1,1,6"},
      {"SELECT * FROM (SELECT a.v, b.v FROM a, b, UNNEST(a.arr) AS x) "
       "ORDER BY 1",
       "10,20;10,20"},
      {"SELECT b.id, l.* FROM b, LATERAL (SELECT b.id AS x, b.v AS x) AS l",
       "1,1,20"},
      {"SELECT *, ROW_NUMBER() OVER (ORDER BY y) FROM "
       "(SELECT 1 AS x, 2 AS x, 3 AS y)",
       "1,2,3,1"},
  });
}

TEST_F(RepeatedColumnTest, StarModifiersApplyToEveryColumnOfTheName) {
  ExpectAll({
      {"SELECT * EXCEPT (x) FROM (SELECT 1 AS x, 2 AS x, 3 AS y)", "3"},
      {"SELECT * EXCEPT (y) FROM (SELECT 1 AS x, 2 AS x, 3 AS y)", "1,2"},
      {"SELECT * REPLACE (7 AS x) FROM (SELECT 1 AS x, 2 AS x, 3 AS y)",
       "7,7,3"},
      {"SELECT * REPLACE (y + 1 AS y) FROM (SELECT 1 AS x, 2 AS x, 3 AS y)",
       "1,2,4"},
      {"SELECT s.* EXCEPT (y) FROM (SELECT 1 AS x, 2 AS x, 3 AS y) AS s, b",
       "1,2"},
  });
  EXPECT_NE(ErrorOf("SELECT * EXCEPT (z) FROM (SELECT 1 AS x, 2 AS x)")
                .find("star modifier"),
            std::string::npos);
}

TEST_F(RepeatedColumnTest, ClauseSubqueriesKeepRewrittenStarExpansions) {
  ExpectAll({
      {"WITH c AS (SELECT 1 AS x, 2 AS x, 3 AS y) "
       "SELECT * REPLACE ((SELECT * EXCEPT (x) FROM c) AS v) FROM b",
       "1,3"},
      {"WITH c AS (SELECT 1 AS x, 2 AS x, 3 AS y) "
       "SELECT * REPLACE ((SELECT * EXCEPT (x) FROM c) + 10 AS v) FROM b",
       "1,13"},
      {"SELECT * REPLACE ((SELECT * EXCEPT (x) FROM "
       "(SELECT 1 AS x, 2 AS x, 3 AS y)) AS v) FROM b",
       "1,3"},
      {"WITH c AS (SELECT 1 AS x, 2 AS x, 3 AS y) "
       "SELECT COUNT(*) FROM (SELECT 1 AS k) "
       "GROUP BY ROLLUP ((SELECT * EXCEPT (x) FROM c) + 1)",
       "1;1"},
      {"SELECT COUNT(*) FROM b GROUP BY ROLLUP ((SELECT * EXCEPT (x) FROM "
       "(SELECT 1 AS x, 2 AS x, 3 AS y)) + 1)",
       "1;1"},
      {"WITH c AS (SELECT 1 AS x, 2 AS x, 3 AS y) "
       "(SELECT 1 AS k UNION ALL SELECT 2 AS k) "
       "ORDER BY (SELECT * EXCEPT (x) FROM c) + k",
       "1;2"},
      {"WITH c AS (SELECT 1 AS x, 2 AS x, 3 AS y) "
       "SELECT (SELECT 1 AS x FROM (SELECT 9 AS y) UNION ALL SELECT 2 "
       "ORDER BY x LIMIT 1) FROM c",
       "1"},
  });
}

TEST_F(RepeatedColumnTest, StarKeepsEveryColumnOfCtesAndViews) {
  Query("CREATE VIEW w AS SELECT a.v, b.v FROM a JOIN b ON a.id = b.id");
  ExpectAll({
      {"WITH c AS (SELECT 1 AS x, 2 AS x) SELECT * FROM c", "1,2"},
      {"WITH c AS (SELECT 1 AS x, 2 AS x) SELECT c.*, e.* FROM c, c AS e",
       "1,2,1,2"},
      {"WITH c AS (SELECT 1 AS x, 2 AS x), e AS (SELECT * FROM c) "
       "SELECT * FROM e UNION ALL SELECT * FROM c",
       "1,2;1,2"},
      {"WITH c AS (SELECT 1 AS x, 2 AS x) "
       "SELECT * FROM b, UNNEST([7]) AS u, c",
       "1,20,7,1,2"},
      {"WITH RECURSIVE r AS (SELECT 1 AS x, 2 AS x UNION ALL "
       "SELECT 3, 4 FROM r WHERE FALSE) SELECT * FROM r",
       "1,2"},
      {"WITH RECURSIVE r AS (SELECT 1 AS n, 5 AS n, 1 AS i UNION ALL "
       "SELECT 2, 6, i + 1 FROM r WHERE i < 2) SELECT * FROM r ORDER BY i",
       "1,5,1;2,6,2"},
      {"SELECT * FROM w", "10,20"},
      {"SELECT (SELECT MAX(z) FROM (SELECT * FROM "
       "(SELECT 1 AS x, 2 AS x, b.v AS z))) FROM b",
       "20"},
  });
}

TEST_F(RepeatedColumnTest, NamingARepeatedColumnIsAmbiguous) {
  ExpectAll({
      // Other columns of the relation, and other relations, stay reachable.
      {"SELECT s.y FROM (SELECT 1 AS x, 2 AS x, 3 AS y) AS s WHERE y = 3", "3"},
      {"SELECT y AS x FROM (SELECT 1 AS x, 2 AS x, 3 AS y) ORDER BY x", "3"},
      {"SELECT (SELECT x FROM (SELECT 7 AS x)) FROM (SELECT 1 AS x, 2 AS x)",
       "7"},
      {"SELECT (SELECT s.x FROM (SELECT 7 AS x) AS s) "
       "FROM (SELECT 1 AS x, 2 AS x) AS s",
       "7"},
  });
  for (const std::string& sql : {
           "SELECT x FROM (SELECT 1 AS x, 2 AS x)",
           "SELECT s.x FROM (SELECT 1 AS x, 2 AS x) AS s",
           "SELECT 1 FROM (SELECT 1 AS x, 2 AS x) AS s WHERE s.x = 1",
           "SELECT 1 FROM b JOIN (SELECT 1 AS x, 2 AS x) AS s ON s.x = b.id",
           "SELECT *, s.x FROM (SELECT 1 AS x, 2 AS x) AS s",
           "SELECT * FROM (SELECT 1 AS x, 2 AS x) ORDER BY x",
           "WITH c AS (SELECT 1 AS x, 2 AS x) SELECT c.x FROM c",
           "SELECT (SELECT s.x) FROM (SELECT 1 AS x, 2 AS x) AS s",
           "SELECT id FROM (SELECT a.id, b.id FROM a, b)",
           "SELECT * FROM (SELECT * FROM b JOIN b AS c ON b.id = c.id "
           "ORDER BY id LIMIT 1)",
       }) {
    EXPECT_NE(ErrorOf(sql).find("ambiguous"), std::string::npos)
        << sql << ": " << ErrorOf(sql);
  }
}

TEST_F(RepeatedColumnTest, UsingRejectsDuplicateKeyInsideSingleRelation) {
  ExpectAll({
      {"SELECT * FROM (SELECT 1 AS id, 2 AS x, 3 AS x) AS d "
       "JOIN (SELECT 1 AS id, 4 AS z) AS e USING (id)",
       "1,2,3,4"},
      {"SELECT * FROM (SELECT 1 AS id, 4 AS z) AS e "
       "JOIN (SELECT 1 AS id, 2 AS x, 3 AS x) AS d USING (id)",
       "1,4,2,3"},
      {"SELECT * FROM (SELECT 1 AS x, 2 AS x) AS d "
       "CROSS JOIN ((SELECT 1 AS x, 4 AS z) AS e "
       "JOIN (SELECT 1 AS x, 5 AS w) AS f USING (x))",
       "1,2,1,4,5"},
  });
  SqlEngine engine(*database_);
  for (const std::string& sql : {
           "SELECT * FROM (SELECT 1 AS x, 2 AS x, 3 AS y) AS d "
           "JOIN (SELECT 1 AS x, 4 AS z) AS e USING (x)",
           "SELECT * FROM (SELECT 1 AS x, 4 AS z) AS e "
           "JOIN (SELECT 1 AS x, 2 AS x, 3 AS y) AS d USING (x)",
           "SELECT e.z FROM (SELECT 1 AS x, 2 AS x, 3 AS y) AS d "
           "JOIN (SELECT 1 AS x, 4 AS z) AS e USING (x)",
           "SELECT e.z FROM (SELECT 1 AS x, 4 AS z) AS e "
           "JOIN (SELECT 1 AS x, 2 AS x, 3 AS y) AS d USING (x)",
           "SELECT e.z FROM (SELECT 1 AS x, 2 AS x, 1 + 1) AS d "
           "JOIN (SELECT 1 AS x, 4 AS z) AS e USING (x)",
           "SELECT * FROM (SELECT 1 AS x, 2 AS X) AS d "
           "JOIN (SELECT 1 AS x, 4 AS z) AS e USING (x)",
           "WITH d AS (SELECT 1 AS x, 2 AS x, 3 AS y) "
           "SELECT * FROM d JOIN (SELECT 1 AS x, 4 AS z) AS e USING (x)",
           "WITH d AS (SELECT 1 AS x, 2 AS x, 3 AS y) "
           "SELECT e.z FROM d JOIN (SELECT 1 AS x, 4 AS z) AS e USING (x)",
           "SELECT * FROM (SELECT 1 AS x) AS e "
           "JOIN ((SELECT 1 AS x, 2 AS x) AS d CROSS JOIN (SELECT 3 AS w) AS "
           "f) "
           "USING (x)",
       }) {
    const auto res = engine.Execute(*context_, sql);
    ASSERT_FALSE(res.HasValue()) << sql;
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kAmbiguousQuery)
        << sql << ": " << res.GetStatus().GetMessage();
  }
}

TEST_F(RepeatedColumnTest, ResultColumnsKeepTheWrittenNames) {
  using Names = std::vector<std::string>;
  SqlEngine engine(*database_);
  for (const auto& [sql, names] : std::vector<std::pair<std::string, Names>>{
           {"SELECT * FROM (SELECT 1 AS x, 2 AS x)", {"x", "x"}},
           {"SELECT * EXCEPT (y) FROM (SELECT 1 AS x, 2 AS x, 3 AS y)",
            {"x", "x"}},
           {"SELECT * FROM (SELECT * FROM (SELECT 1 AS x, 2 AS x)), "
            "UNNEST([1]) AS u",
            {"x", "x", "u"}},
           {"WITH c AS (SELECT b.*, b.v + 1 AS v FROM b) SELECT *, 1 AS k "
            "FROM c, b",
            {"id", "v", "v", "id", "v", "k"}},
       }) {
    RunSql(&engine, context_.get(), sql);
    EXPECT_EQ(engine.ResultColumnNames(), names) << sql;
  }
}

TEST_F(ParenthesizedJoinScopeTest, StarOverUsingDropsOnlyMergedColumns) {
  ExpectAll({
      {"SELECT * EXCEPT (x) FROM a2 JOIN b2 USING (id) ORDER BY id",
       "1,20;2,21"},
      {"SELECT * EXCEPT (id) FROM a2 JOIN b2 USING (id) ORDER BY x",
       "10,20;11,21"},
      {"SELECT * REPLACE (id + y AS y) FROM a2 JOIN b2 USING (id) ORDER BY id",
       "1,10,21;2,11,23"},
      {"SELECT * FROM (SELECT * EXCEPT (x) FROM a2 JOIN (SELECT id, y, id + y "
       "AS y FROM b2) AS q USING (id)) ORDER BY id",
       "1,20,21;2,21,23"},
      // `c2.id` takes no part in the merge.
      {"SELECT * FROM a2 JOIN b2 USING (id), c2 ORDER BY 1, z",
       "1,10,20,1,30;1,10,20,1,31;2,11,21,1,30;2,11,21,1,31"},
      {"SELECT * FROM a CROSS JOIN (a2 JOIN b2 USING (id)) ORDER BY 1, 2",
       "1,1,10,20;1,2,11,21;3,1,10,20;3,2,11,21"},
      {"SELECT * FROM a2 JOIN b2 USING (id) JOIN c2 USING (id) ORDER BY z",
       "1,10,20,30;1,10,20,31"},
      {"SELECT * FROM a RIGHT JOIN a2 USING (id) ORDER BY id", "1,10;2,11"},
      {"SELECT * FROM a FULL JOIN a2 USING (id) ORDER BY id",
       "1,10;2,11;3,NULL"},
      {"SELECT * FROM a2 JOIN b2 USING (id), UNNEST([7]) AS u, c2 "
       "WHERE a2.id = 2 ORDER BY z",
       "2,11,21,7,1,30;2,11,21,7,1,31"},
      {"SELECT * FROM (SELECT * FROM a2 JOIN b2 USING (id), c2) "
       "WHERE x = 11 ORDER BY z",
       "2,11,21,1,30;2,11,21,1,31"},
  });
}

}  // namespace tinylamb
