/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/googlesql_frontend.hpp"

#include <gtest/gtest.h>
#include <poll.h>

#include "common/platform/os.hpp"
#include "common/platform/process.hpp"
// NOLINTNEXTLINE(modernize-deprecated-headers) POSIX sigaction/SIGALRM
#include <signal.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/unwind_guard.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {

TEST(GoogleSqlFrontendTest, AuditDistinctOnInjectionFailsClosed) {
  const std::string keys =
      "Select [0-8]\n  SelectList [7-8]\n    SelectColumn\n      "
      "IntLiteral(1)\n";
  for (const std::string main : {"QueryStatement\n", "Select [0-10]"}) {
    std::string ast = main;
    EXPECT_FALSE(frontend_detail::InjectDistinctOnKeys(ast, keys));
    EXPECT_EQ(ast, main);
  }
  const std::string main = "Select [0-10]\n  SelectList\n    SelectColumn\n";
  for (const std::string malformed_keys :
       {"", "Select [0-8]\n", "SelectList", "SelectList\n"}) {
    std::string ast = main;
    EXPECT_FALSE(frontend_detail::InjectDistinctOnKeys(ast, malformed_keys));
    EXPECT_EQ(ast, main);
  }
  std::string ast = main;
  ASSERT_TRUE(frontend_detail::InjectDistinctOnKeys(ast, keys));
  EXPECT_NE(ast.find("DistinctOn\n    SelectColumn"), std::string::npos);
  auto parsed =
      GoogleSqlFrontend::Parse("SELECT DISTINCT ON (a) a, b FROM t ORDER BY a");
  ASSERT_TRUE(parsed.ok) << parsed.error;
  EXPECT_NE(parsed.ast.find("DistinctOn"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ReturnsParserAst) {
  GoogleSqlParseResult result = GoogleSqlFrontend::Parse(
      "select c_id from customer where c_w_id=1 order by c_id limit 1");
  ASSERT_TRUE(result.ok) << result.error;
  EXPECT_NE(result.ast.find("QueryStatement"), std::string::npos);
  EXPECT_NE(result.ast.find("OrderBy"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, RejectsInvalidSqlWhenAvailable) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  GoogleSqlParseResult result = GoogleSqlFrontend::Parse("SELECT 1 + ;");
  EXPECT_FALSE(result.ok);
  EXPECT_FALSE(result.error.empty());
  EXPECT_FALSE(result.retryable);
}

TEST(GoogleSqlFrontendTest, NegativeCacheSkipsOversizedKeys) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL parser unavailable";
  }
  std::string sql = "/*";
  sql.append(4U << 20, 'x');
  sql += "*/ SELECT 1 + ;";
  for (int attempt = 0; attempt < 2; ++attempt) {
    const auto result = GoogleSqlFrontend::Parse(sql);
    EXPECT_FALSE(result.ok);
    EXPECT_TRUE(result.error.starts_with("ERROR:"))
        << result.error.substr(0, 160);
  }
}

TEST(GoogleSqlFrontendTest, NegativeCacheKeepsSyntaxVerdicts) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL parser unavailable";
  }
  const std::string sql = "SELECT 637351 + ;";
  const auto first = GoogleSqlFrontend::Parse(sql);
  ASSERT_FALSE(first.ok);
  ASSERT_NE(first.error.find("Syntax error:"), std::string::npos);
  const auto cached = GoogleSqlFrontend::Parse(sql);
  EXPECT_FALSE(cached.ok);
  EXPECT_EQ(cached.error, "GoogleSQL parse failed (recently cached)");
}

TEST(GoogleSqlFrontendTest, DistinctCacheMissesCanParseOnOneShard) {
  using namespace std::chrono_literals;
  const auto dir =
      std::filesystem::absolute("parser_concurrency_" + RandomString());
  ASSERT_TRUE(std::filesystem::create_directory(dir));
  const UnwindGuard remove_files([&] {
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  });
  const auto stub = dir / "parse";
  const auto started = dir / "started";
  const auto release = dir / "release";
  {
    std::ofstream script(stub);
    script << "#!/bin/sh\nread -r line\n"
              "if [ \"$line\" = 'SELECT /* slow */ 1;' ]; then\n"
              "  : > \"${0%/*}/started\"\n"
              "  while [ ! -f \"${0%/*}/release\" ]; do sleep 0.01; done\n"
              "fi\nprintf 'QueryStatement\\n'\n";
    ASSERT_TRUE(script.good());
  }
  std::filesystem::permissions(stub, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);
  const char* old_bin = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
  const std::optional<std::string> previous_bin =
      (old_bin != nullptr) ? std::optional<std::string>(old_bin) : std::nullopt;
  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", stub.c_str(), 1),
      0);
  const UnwindGuard restore_bin([&] {
    if (previous_bin) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN",
                                   previous_bin->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN");
    }
  });
  const char* old_socket =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const std::optional<std::string> previous_socket =
      (old_socket != nullptr) ? std::optional<std::string>(old_socket)
                              : std::nullopt;
  const UnwindGuard restore_socket([&] {
    if (previous_socket) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                   previous_socket->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
    }
  });
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);
  constexpr size_t shards = 16;
  const std::string slow_sql = "SELECT /* slow */ 1;\n";
  const auto shard = [](std::string_view sql) {
    return std::hash<std::string_view>{}(sql) % shards;
  };
  std::string fast_sql;
  for (int i = 0; i < 1024; ++i) {
    fast_sql = "SELECT /* fast */ " + std::to_string(i) + ";\n";
    if (shard(fast_sql) == shard(slow_sql)) {
      break;
    }
  }
  ASSERT_EQ(shard(fast_sql), shard(slow_sql));
  auto slow = std::async(std::launch::async,
                         [&] { return GoogleSqlFrontend::Parse(slow_sql); });
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  while (!std::filesystem::exists(started) &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(10ms);
  }
  EXPECT_TRUE(std::filesystem::exists(started));
  auto fast = std::async(std::launch::async,
                         [&] { return GoogleSqlFrontend::Parse(fast_sql); });
  EXPECT_EQ(fast.wait_for(1s), std::future_status::ready);
  std::ofstream(release).close();
  EXPECT_TRUE(fast.get().ok);
  EXPECT_TRUE(slow.get().ok);
}

TEST(GoogleSqlFrontendTest, ParsesAndCachesCommonStatementKinds) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::vector<std::string> statements = {
      "CREATE TABLE t (a INT64, b STRING);",
      "INSERT INTO t VALUES (1, 'x'), (2, 'y');",
      "UPDATE t SET b = 'z' WHERE a = 1;",
      "DELETE FROM t WHERE a = 2;",
      "SELECT a, b FROM t WHERE a IN (1, 2) ORDER BY b LIMIT 5;",
      "DROP TABLE t;"};
  for (const std::string& sql : statements) {
    GoogleSqlParseResult first = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(first.ok) << sql << "\n" << first.error;
    EXPECT_NE(first.ast.find("Statement"), std::string::npos) << sql;
    // A second parse must be served from the parse cache.
    GoogleSqlParseResult cached = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(cached.ok) << sql << "\n" << cached.error;
    EXPECT_EQ(cached.ast, first.ast);
  }
}

TEST(GoogleSqlFrontendTest, CacheEvictsSomeStatementPastLimit) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
#ifdef TINYLAMB_OS_POSIX
  const auto dir = std::filesystem::temp_directory_path() /
                   ("tinylamb_fe_cache_evict_" + RandomString(12));
  ASSERT_TRUE(std::filesystem::create_directories(dir));
  const auto stub = dir / "echo_ast";
  {
    std::ofstream script(stub);
    script << "#!/bin/sh\ncat >/dev/null\n"
              "printf 'QueryStatement\\n  Query\\n    Select\\n      "
              "SelectList\\n        SelectColumn\\n'\n";
    ASSERT_TRUE(script.good());
  }
  std::filesystem::permissions(stub, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);
  const char* old_bin = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
  const std::optional<std::string> prev_bin =
      old_bin != nullptr ? std::optional<std::string>(old_bin) : std::nullopt;
  const char* old_sock =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const std::optional<std::string> prev_sock =
      old_sock != nullptr ? std::optional<std::string>(old_sock) : std::nullopt;
  const UnwindGuard cleanup([&] {
    GoogleSqlFrontend::ClearParseCacheForTest();
    if (prev_bin) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", prev_bin->c_str(),
                                   1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN");
    }
    if (prev_sock) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                   prev_sock->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
    }
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  });
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);
  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", stub.c_str(), 1),
      0);
  GoogleSqlFrontend::ClearParseCacheForTest();
#endif
  // The parse cache holds kMaxCachedStatements (1024) entries; feed it well
  // beyond that and assert the cache actually evicted instead of growing
  // without bound.
  const size_t before = GoogleSqlFrontend::CachedStatementCountForTest();
  constexpr int kStatements = 1030;
  for (int i = 0; i < kStatements; ++i) {
    GoogleSqlParseResult result =
        GoogleSqlFrontend::Parse("SELECT " + std::to_string(i) + ";");
    ASSERT_TRUE(result.ok) << result.error;
  }
  const size_t after = GoogleSqlFrontend::CachedStatementCountForTest();
  EXPECT_LT(after - before, static_cast<size_t>(kStatements))
      << "parse cache did not evict (before=" << before << ", after=" << after
      << ")";
  // A brand-new statement must still parse after all the churn.
  GoogleSqlParseResult fresh = GoogleSqlFrontend::Parse("SELECT 123456;");
  ASSERT_TRUE(fresh.ok) << fresh.error;
  EXPECT_NE(fresh.ast.find("Select"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, RejectsMalformedStatements) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::vector<std::string> invalid = {
      "SELECT FROM WHERE;", "CREATE TABLE (;", "INSERT INTO VALUES;",
      "SELECT * FROM t WHERE ;"};
  for (const std::string& sql : invalid) {
    GoogleSqlParseResult result = GoogleSqlFrontend::Parse(sql);
    EXPECT_FALSE(result.ok) << sql;
    EXPECT_FALSE(result.error.empty()) << sql;
  }
}

TEST(GoogleSqlFrontendTest, ParsesJoinQueries) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult result = GoogleSqlFrontend::Parse(
      "SELECT a.name, b.name FROM emp a JOIN dept b "
      "ON a.dept_id = b.id WHERE b.id = 1;");
  ASSERT_TRUE(result.ok) << result.error;
  EXPECT_NE(result.ast.find("Join"), std::string::npos);
  EXPECT_NE(result.ast.find("OnClause"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesLeftOuterJoin) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult result = GoogleSqlFrontend::Parse(
      "SELECT a.id FROM t1 a LEFT JOIN t2 b USING (id);");
  ASSERT_TRUE(result.ok) << result.error;
  EXPECT_NE(result.ast.find("Join(LEFT)"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesSubqueries) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult scalar =
      GoogleSqlFrontend::Parse("SELECT (SELECT max(x) FROM s) FROM t;");
  ASSERT_TRUE(scalar.ok) << scalar.error;
  EXPECT_NE(scalar.ast.find("ExpressionSubquery"), std::string::npos);

  const GoogleSqlParseResult derived =
      GoogleSqlFrontend::Parse("SELECT * FROM (SELECT 1 AS x) AS sub;");
  ASSERT_TRUE(derived.ok) << derived.error;
  EXPECT_NE(derived.ast.find("TableSubquery"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesGroupByHavingOrderLimitOffset) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult result = GoogleSqlFrontend::Parse(
      "SELECT a FROM t GROUP BY a HAVING COUNT(*) > 1 ORDER BY a DESC LIMIT 5 "
      "OFFSET 2;");
  ASSERT_TRUE(result.ok) << result.error;
  EXPECT_NE(result.ast.find("GroupBy"), std::string::npos);
  EXPECT_NE(result.ast.find("Having"), std::string::npos);
  EXPECT_NE(result.ast.find("OrderBy"), std::string::npos);
  EXPECT_NE(result.ast.find("LimitOffset"), std::string::npos);
  EXPECT_NE(result.ast.find("Offset"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesInsertVariants) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult multi = GoogleSqlFrontend::Parse(
      R"(INSERT INTO t (a, b) VALUES (1, "x"), (2, "y");)");
  ASSERT_TRUE(multi.ok) << multi.error;
  EXPECT_NE(multi.ast.find("InsertStatement"), std::string::npos);
  EXPECT_NE(multi.ast.find("ColumnList"), std::string::npos);

  const GoogleSqlParseResult from_select =
      GoogleSqlFrontend::Parse("INSERT INTO t (a) SELECT b FROM s;");
  ASSERT_TRUE(from_select.ok) << from_select.error;
  EXPECT_NE(from_select.ast.find("InsertStatement"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesCreateTableWithConstraints) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult result = GoogleSqlFrontend::Parse(
      "CREATE TABLE t (a INT64 NOT NULL, b STRING(10) NOT NULL, PRIMARY "
      "KEY(a));");
  ASSERT_TRUE(result.ok) << result.error;
  EXPECT_NE(result.ast.find("CreateTableStatement"), std::string::npos);
  EXPECT_NE(result.ast.find("PrimaryKey"), std::string::npos);
  EXPECT_NE(result.ast.find("NotNullColumnAttribute"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesFunctionCallsAndLiterals) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult result = GoogleSqlFrontend::Parse(
      "SELECT COUNT(*), CAST(a AS STRING), 2.5, "
      "\"s\", true, false, NULL, 1 = 1 FROM t;");
  ASSERT_TRUE(result.ok) << result.error;
  EXPECT_NE(result.ast.find("FunctionCall"), std::string::npos);
  EXPECT_NE(result.ast.find("CastExpression"), std::string::npos);
  EXPECT_NE(result.ast.find("FloatLiteral"), std::string::npos);
  EXPECT_NE(result.ast.find("StringLiteral"), std::string::npos);
  EXPECT_NE(result.ast.find("BooleanLiteral"), std::string::npos);
  EXPECT_NE(result.ast.find("NullLiteral"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesWithClauseAndDistinct) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult with_clause =
      GoogleSqlFrontend::Parse("WITH w AS (SELECT 1 AS x) SELECT * FROM w;");
  ASSERT_TRUE(with_clause.ok) << with_clause.error;
  EXPECT_NE(with_clause.ast.find("WithClause"), std::string::npos);

  const GoogleSqlParseResult distinct =
      GoogleSqlFrontend::Parse("SELECT DISTINCT a FROM t;");
  ASSERT_TRUE(distinct.ok) << distinct.error;
  EXPECT_NE(distinct.ast.find("Select(distinct=true)"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesUpdateDeleteDropAndTransactionStatements) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::vector<std::string> statements = {
      "UPDATE t SET b = \"z\", a = 2 WHERE a = 1;",
      "DELETE FROM t WHERE a = 2;",
      "DROP TABLE t;",
      "BEGIN;",
      "COMMIT;",
      "ROLLBACK;"};
  for (const std::string& sql : statements) {
    GoogleSqlParseResult result = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(result.ok) << sql << "\n" << result.error;
    EXPECT_NE(result.ast.find("Statement"), std::string::npos) << sql;
  }
}

TEST(GoogleSqlFrontendTest, RejectsAdditionalMalformedStatements) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::vector<std::string> invalid = {"SELECT * FROM t WHERE;",
                                            "SELECT * FROM;",
                                            "INSERT INTO t VALUES;",
                                            "SELECT $1;",
                                            "CREATE TABLE t a;",
                                            "SELECT a FROM t1 JOIN t2 ON;",
                                            "SELECT (1;"};
  for (const std::string& sql : invalid) {
    GoogleSqlParseResult result = GoogleSqlFrontend::Parse(sql);
    EXPECT_FALSE(result.ok) << sql;
    EXPECT_FALSE(result.error.empty()) << sql;
  }
}

TEST(GoogleSqlFrontendTest, CachesDistinctStatementTextsSeparately) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  // Two statements that differ only in whitespace/case are distinct cache
  // keys but produce the same AST, so both must remain independently
  // parseable and must not collide in the cache.
  const GoogleSqlParseResult upper = GoogleSqlFrontend::Parse("SELECT 1;");
  const GoogleSqlParseResult lower = GoogleSqlFrontend::Parse("select 1 ;");
  ASSERT_TRUE(upper.ok) << upper.error;
  ASSERT_TRUE(lower.ok) << lower.error;
  EXPECT_EQ(upper.ast, lower.ast);
}

TEST(GoogleSqlFrontendTest, ParsesSetOperations) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::vector<std::string> statements = {
      "SELECT a FROM t UNION ALL SELECT b FROM s;",
      "SELECT a FROM t INTERSECT DISTINCT SELECT b FROM s;",
      "SELECT a FROM t EXCEPT DISTINCT SELECT b FROM s;"};
  for (const std::string& sql : statements) {
    GoogleSqlParseResult result = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(result.ok) << sql << "\n" << result.error;
    EXPECT_NE(result.ast.find("SetOperation("), std::string::npos) << sql;
  }
  const GoogleSqlParseResult union_all =
      GoogleSqlFrontend::Parse("SELECT a FROM t UNION ALL SELECT b FROM s;");
  ASSERT_TRUE(union_all.ok) << union_all.error;
  EXPECT_NE(union_all.ast.find("SetOperation(UNION ALL)"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesCaseExpressions) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult simple = GoogleSqlFrontend::Parse(
      "SELECT CASE WHEN a > 1 THEN 'x' ELSE 'y' END FROM t;");
  ASSERT_TRUE(simple.ok) << simple.error;
  EXPECT_NE(simple.ast.find("CaseNoValueExpression"), std::string::npos);
  EXPECT_NE(simple.ast.find("StringLiteralComponent('x')"), std::string::npos);

  const GoogleSqlParseResult searched = GoogleSqlFrontend::Parse(
      "SELECT CASE a WHEN 1 THEN 'one' WHEN 2 THEN 'two' END FROM t;");
  ASSERT_TRUE(searched.ok) << searched.error;
  EXPECT_NE(searched.ast.find("CaseValueExpression"), std::string::npos);
  EXPECT_NE(searched.ast.find("IntLiteral(1)"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesRangeAndPatternPredicates) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult between =
      GoogleSqlFrontend::Parse("SELECT a FROM t WHERE a BETWEEN 1 AND 5;");
  ASSERT_TRUE(between.ok) << between.error;
  EXPECT_NE(between.ast.find("BetweenExpression(BETWEEN)"), std::string::npos);

  const GoogleSqlParseResult like =
      GoogleSqlFrontend::Parse("SELECT a FROM t WHERE b LIKE 'a%';");
  ASSERT_TRUE(like.ok) << like.error;
  EXPECT_NE(like.ast.find("BinaryExpression(LIKE)"), std::string::npos);

  const GoogleSqlParseResult is_null =
      GoogleSqlFrontend::Parse("SELECT a FROM t WHERE a IS NULL;");
  ASSERT_TRUE(is_null.ok) << is_null.error;
  EXPECT_NE(is_null.ast.find("BinaryExpression(IS)"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesWindowFunctions) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult result = GoogleSqlFrontend::Parse(
      "SELECT SUM(a) OVER (PARTITION BY b ORDER BY c ROWS BETWEEN UNBOUNDED "
      "PRECEDING AND CURRENT ROW) AS s FROM t;");
  ASSERT_TRUE(result.ok) << result.error;
  EXPECT_NE(result.ast.find("AnalyticFunctionCall"), std::string::npos);
  EXPECT_NE(result.ast.find("WindowSpecification"), std::string::npos);
  EXPECT_NE(result.ast.find("PartitionBy"), std::string::npos);
  EXPECT_NE(result.ast.find("OrderBy"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesExistsAndCorrelatedSubqueries) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const GoogleSqlParseResult exists = GoogleSqlFrontend::Parse(
      "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM s);");
  ASSERT_TRUE(exists.ok) << exists.error;
  EXPECT_NE(exists.ast.find("ExpressionSubquery(modifier=EXISTS)"),
            std::string::npos);

  const GoogleSqlParseResult nested =
      GoogleSqlFrontend::Parse("SELECT a FROM t WHERE a IN (SELECT b FROM s);");
  ASSERT_TRUE(nested.ok) << nested.error;
  EXPECT_NE(nested.ast.find("InExpression"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, ParsesDdlAndOtherStatementKinds) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::vector<std::string> statements = {
      "TRUNCATE TABLE t;",
      "SHOW TABLES;",
      "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE;",
      "CREATE INDEX i ON t (a);",
      "ALTER TABLE t ADD COLUMN x INT64;",
      "START TRANSACTION;"};
  for (const std::string& sql : statements) {
    GoogleSqlParseResult result = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(result.ok) << sql << "\n" << result.error;
    EXPECT_NE(result.ast.find("Statement"), std::string::npos) << sql;
  }
  EXPECT_NE(GoogleSqlFrontend::Parse("TRUNCATE TABLE t;")
                .ast.find("TruncateStatement"),
            std::string::npos);
  EXPECT_NE(GoogleSqlFrontend::Parse("SHOW TABLES;").ast.find("ShowStatement"),
            std::string::npos);
  EXPECT_NE(GoogleSqlFrontend::Parse(
                "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE;")
                .ast.find("MergeStatement"),
            std::string::npos);
}

TEST(GoogleSqlFrontendTest, RejectsUnsupportedStatementKinds) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  // The pinned GoogleSQL parser does not accept these statement kinds; each
  // must surface as a parse failure with a non-empty error payload.
  const std::vector<std::string> unsupported = {
      "GRANT SELECT ON t TO u;", "COPY t FROM 'f.csv';", "VACUUM;",
      "CLUSTER t USING idx;"};
  for (const std::string& sql : unsupported) {
    GoogleSqlParseResult result = GoogleSqlFrontend::Parse(sql);
    EXPECT_FALSE(result.ok) << sql;
    EXPECT_FALSE(result.error.empty()) << sql;
  }
}

TEST(GoogleSqlFrontendTest, EmptyInputReportsSuccessWithoutAst) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  // Quirk of the subprocess protocol: an empty input makes the parser exit 0
  // with no output, which the frontend reports as a successful (but empty)
  // parse. A lone semicolon, by contrast, is a syntax error.
  const GoogleSqlParseResult empty = GoogleSqlFrontend::Parse("");
  EXPECT_TRUE(empty.ok) << empty.error;
  EXPECT_TRUE(empty.ast.empty());
  EXPECT_TRUE(empty.error.empty());

  const GoogleSqlParseResult semicolon = GoogleSqlFrontend::Parse(";");
  EXPECT_FALSE(semicolon.ok);
  EXPECT_FALSE(semicolon.error.empty());
}

TEST(GoogleSqlFrontendTest, PipeCreationFailureReportsError) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  // Shrink the fd table so pipe() inside Parse() fails with EMFILE.
  struct rlimit original = {};
  ASSERT_EQ(getrlimit(RLIMIT_NOFILE, &original), 0);
  struct rlimit tight = original;
  tight.rlim_cur = 16;
  ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &tight), 0);

  std::vector<int> fds;
  while (true) {
    const int fd = dup(0);
    if (fd < 0) {
      break;
    }
    fds.push_back(fd);
  }

  const GoogleSqlParseResult result =
      GoogleSqlFrontend::Parse("SELECT 271828;");
  EXPECT_FALSE(result.ok);
  EXPECT_TRUE(result.retryable);
  EXPECT_NE(result.error.find("cannot create GoogleSQL pipe"),
            std::string::npos);

  for (const int fd : fds) {
    close(fd);
  }
  ASSERT_EQ(setrlimit(RLIMIT_NOFILE, &original), 0);
}

TEST(GoogleSqlFrontendTest, ForkFailureReportsError) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  if (geteuid() == 0) {
    // Linux exempts root (CAP_SYS_RESOURCE) from RLIMIT_NPROC.
    GTEST_SKIP() << "RLIMIT_NPROC does not constrain root";
  }
  // Cap the process count so the parser subprocess cannot be forked. The
  // cap is applied in a throwaway child: macOS refuses to raise
  // RLIMIT_NPROC back (EPERM), which would poison the rest of this binary.
  EXPECT_EXIT(
      {
        struct rlimit tight = {};
        if (getrlimit(RLIMIT_NPROC, &tight) != 0) std::_Exit(2);
        tight.rlim_cur = 1;
        if (setrlimit(RLIMIT_NPROC, &tight) != 0) std::_Exit(3);
        const GoogleSqlParseResult result =
            GoogleSqlFrontend::Parse("SELECT 1618033;");
        const bool reported =
            !result.ok && result.retryable &&
            result.error.find("cannot start GoogleSQL") != std::string::npos;
        std::_Exit(reported ? 0 : 1);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST(GoogleSqlFrontendTest, NonZeroParserExitIsReportedAsFailure) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  // A NUL byte is rejected by the pinned parser with a hard error (exit 1),
  // which the frontend must surface as a failed parse rather than ok.
  std::string sql = "SELECT ";
  sql.push_back('\0');
  sql += " FROM t;";
  const GoogleSqlParseResult result = GoogleSqlFrontend::Parse(sql);
  EXPECT_FALSE(result.ok);
  EXPECT_FALSE(result.error.empty());
}

TEST(GoogleSqlFrontendTest, SignalInterruptedSubprocessIoRetries) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  // The 2 MB input parses far slower under sanitizer builds on a loaded
  // machine; this test targets EINTR retry, not the parse-round-trip budget,
  // so lift the production timeout for the process under test. Keep the
  // ceiling well under the 60-second ctest timeout: if SIGALRM fires before
  // Parse() enters its blocking I/O the alarm is disarmed by alarm(0), and a
  // 300-second budget would let a hung parse blow the test timeout.
  struct
      RestoreParseTimeoutEnv {  // NOLINT(cppcoreguidelines-special-member-functions):
                                // scope-owned cleanup.
    std::optional<std::string> previous;
    ~RestoreParseTimeoutEnv() {
      if (previous.has_value()) {
        (void)::tinylamb::platform::SetEnv("TINYLAMB_PARSE_TIMEOUT_SEC",
                                           previous->c_str(), 1);
      } else {
        (void)::tinylamb::platform::UnsetEnv("TINYLAMB_PARSE_TIMEOUT_SEC");
      }
    }
  };
  const char* previous =
      ::tinylamb::platform::GetEnv("TINYLAMB_PARSE_TIMEOUT_SEC");
  const RestoreParseTimeoutEnv restore_parse_timeout_env{
      previous == nullptr ? std::nullopt
                          : std::optional<std::string>(previous)};
  (void)::tinylamb::platform::SetEnv("TINYLAMB_PARSE_TIMEOUT_SEC", "30",
                                     1);  // NOLINT(clang-diagnostic-error)
  // Arm a SIGALRM while Parse() is blocked reading a slow-to-parse query.
  // Without SA_RESTART the blocking read/write returns EINTR and must retry.
  struct sigaction saved = {};
  struct sigaction handler = {};
  static volatile sig_atomic_t signal_count = 0;
  signal_count = 0;
  handler.sa_handler = [](int) { signal_count = signal_count + 1; };
  ASSERT_EQ(sigaction(SIGALRM, &handler, &saved), 0);

  std::string big = "SELECT ";
  big.reserve(2'000'000);
  for (int i = 0; i < 1'000'000; ++i) {
    big += "1+";
  }
  big += "1;";

  alarm(1);
  const GoogleSqlParseResult result = GoogleSqlFrontend::Parse(big);
  alarm(0);
  ASSERT_EQ(sigaction(SIGALRM, &saved, nullptr), 0);
  EXPECT_GT(signal_count, 0)
      << "the test passed without delivering SIGALRM during Parse()";
  ASSERT_TRUE(result.ok) << result.error;
  EXPECT_NE(result.ast.find("QueryStatement"), std::string::npos);
}

// T1811: a child that exits 0 and prints nothing was reported as a
// successful parse, so any silent exit-0 binary (broken install, wrong
// --mode, stub) turned every statement into an "ok, empty AST" no-op.
// Only whitespace input legitimately parses to nothing.
TEST(GoogleSqlFrontendTest, SilentZygoteIsNotAcceptedAsParse) {
  const std::string path = (std::filesystem::temp_directory_path() /
                            ("tlcs-zygote-" + RandomString()))
                               .string();
  const int server = socket(AF_UNIX, SOCK_STREAM, 0);
  ASSERT_GE(server, 0);
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  std::strncpy(address.sun_path, path.c_str(), sizeof(address.sun_path) - 1);
  ASSERT_EQ(
      bind(server, reinterpret_cast<sockaddr*>(&address), sizeof(address)), 0);
  ASSERT_EQ(listen(server, 1), 0);
  std::thread worker([&] {
    const int client = accept(server, nullptr, nullptr);
    if (client < 0) {
      return;
    }
    char byte = 0;
    iovec io{.iov_base = &byte, .iov_len = 1};
    alignas(cmsghdr) std::array<char, CMSG_SPACE(2 * sizeof(int))> control{};
    msghdr message{};
    message.msg_iov = &io;
    message.msg_iovlen = 1;
    message.msg_control = control.data();
    message.msg_controllen = control.size();
    if (recvmsg(client, &message, 0) > 0) {
      auto* control_message = CMSG_FIRSTHDR(&message);
      if (control_message != nullptr) {
        std::array<int, 2> fds{};
        std::memcpy(fds.data(), CMSG_DATA(control_message), sizeof(fds));
        close(fds[1]);
        std::array<char, 256> buffer{};
        while (read(fds[0], buffer.data(), buffer.size()) > 0) {
        }
        close(fds[0]);
        const char status = 0;
        const ssize_t written = write(client, &status, 1);
        (void)written;
      }
    }
    close(client);
  });
  const char* old =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const std::optional<std::string> previous =
      (old != nullptr) ? std::optional<std::string>(old) : std::nullopt;
  UnwindGuard cleanup([&] {
    if (previous) {
      (void)::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                         previous->c_str(), 1);
    } else {
      (void)::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
    }
    (void)shutdown(server, SHUT_RDWR);
    close(server);
    if (worker.joinable()) {
      worker.join();
    }
    unlink(path.c_str());
  });
  ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                         path.c_str(), 1),
            0);
  const auto parsed = GoogleSqlFrontend::Parse("SELECT 1054610546");
  worker.join();
  close(server);
  unlink(path.c_str());
  if (previous) {
    (void)::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                       previous->c_str(), 1);
  } else {
    (void)::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  }
  cleanup.Disarm();
  EXPECT_FALSE(parsed.ok);
  EXPECT_NE(parsed.error.find("without output"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, RetriesZygoteAfterMissingExitStatus) {
  const std::string path = (std::filesystem::temp_directory_path() /
                            ("tlcs-zygote-" + RandomString()))
                               .string();
  const int server = socket(AF_UNIX, SOCK_STREAM, 0);
  ASSERT_GE(server, 0);
  sockaddr_un address{};
  address.sun_family = AF_UNIX;
  std::strncpy(address.sun_path, path.c_str(), sizeof(address.sun_path) - 1);
  ASSERT_EQ(
      bind(server, reinterpret_cast<sockaddr*>(&address), sizeof(address)), 0);
  ASSERT_EQ(listen(server, 1), 0);

  constexpr std::string_view kZygoteAst = "QueryStatement from zygote\n";
  std::jthread worker([&] {
    // First request drops its exit status. Return a recognizable AST on the
    // next request to distinguish zygote recovery from the spawn fallback.
    for (const bool reply : {false, true}) {
      pollfd ready{.fd = server, .events = POLLIN, .revents = 0};
      if (poll(&ready, 1, 8000) != 1) {
        return;
      }
      const int client = accept(server, nullptr, nullptr);
      if (client < 0) {
        return;
      }
      char byte = 0;
      iovec io{.iov_base = &byte, .iov_len = 1};
      alignas(cmsghdr) std::array<char, CMSG_SPACE(2 * sizeof(int))> control{};
      msghdr message{};
      message.msg_iov = &io;
      message.msg_iovlen = 1;
      message.msg_control = control.data();
      message.msg_controllen = control.size();
      if (recvmsg(client, &message, 0) > 0) {
        if (const auto* header = CMSG_FIRSTHDR(&message); header != nullptr) {
          std::array<int, 2> fds{};
          std::memcpy(fds.data(), CMSG_DATA(header), sizeof(fds));
          std::array<char, 128> input{};
          while (read(fds[0], input.data(), input.size()) > 0) {
          }
          close(fds[0]);
          if (reply) {
            EXPECT_EQ(write(fds[1], kZygoteAst.data(), kZygoteAst.size()),
                      static_cast<ssize_t>(kZygoteAst.size()));
          }
          close(fds[1]);
          if (reply) {
            const char success = 0;
            EXPECT_EQ(write(client, &success, 1), 1);
          }
        }
      }
      close(client);
    }
  });

  const char* old =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const std::optional<std::string> previous =
      (old != nullptr) ? std::optional<std::string>(old) : std::nullopt;
  ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK", path.c_str(),
                               1);
  const auto first = GoogleSqlFrontend::Parse("SELECT 122650001");
  const auto cooldown = GoogleSqlFrontend::Parse("SELECT 122650002");
  int attempt = 122650003;
  auto recovered =
      GoogleSqlFrontend::Parse("SELECT " + std::to_string(attempt));
  const auto recovery_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(8);
  while (recovered.ast != kZygoteAst &&
         std::chrono::steady_clock::now() < recovery_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    // Each probe must reach the parser, including during the retry cooldown.
    recovered = GoogleSqlFrontend::Parse("SELECT " + std::to_string(++attempt));
  }
  if (previous) {
    ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                 previous->c_str(), 1);
  } else {
    ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  }
  worker.join();
  close(server);
  unlink(path.c_str());

  EXPECT_TRUE(first.ok) << first.error;
  EXPECT_TRUE(cooldown.ok) << cooldown.error;
  EXPECT_NE(cooldown.ast, kZygoteAst);
  EXPECT_TRUE(recovered.ok) << recovered.error;
  EXPECT_EQ(recovered.ast, kZygoteAst);
}

TEST(GoogleSqlFrontendTest, SilentExitZeroBinaryIsNotAcceptedAsParse) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const char* previous = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
  const std::optional<std::string> restore =
      previous == nullptr ? std::nullopt : std::optional<std::string>(previous);
  const char* const true_bin =
      std::filesystem::exists("/bin/true") ? "/bin/true" : "/usr/bin/true";
  ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", true_bin, 1),
            0);
  const UnwindGuard restore_bin([&] {
    if (restore) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", restore->c_str(),
                                   1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN");
    }
  });
  // Unique literal: the parse cache is keyed by text, and other tests in
  // this binary may already have cached ordinary statements.
  const GoogleSqlParseResult silent =
      GoogleSqlFrontend::Parse("SELECT 18111811");
  EXPECT_FALSE(silent.ok);
  EXPECT_NE(silent.error.find("without output"), std::string::npos)
      << silent.error;
  // The documented empty-input success (see EmptyInputReportsSuccessWithoutAst)
  // survives: whitespace-only input may legitimately parse to nothing.
  const GoogleSqlParseResult blank = GoogleSqlFrontend::Parse("   \n");
  EXPECT_TRUE(blank.ok) << blank.error;
  EXPECT_TRUE(blank.ast.empty());
}

TEST(GoogleSqlFrontendTest, JsonTableReportsNotImplemented) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string sql =
      "SELECT * FROM JSON_TABLE('{\"a\":[1,2]}', '$.a', "
      "COLUMNS(x INT64 PATH '$'))";

  const GoogleSqlParseResult result = GoogleSqlFrontend::Parse(sql);

  EXPECT_FALSE(result.ok);
  EXPECT_TRUE(result.not_implemented);
  EXPECT_NE(result.error.find("JSON_TABLE"), std::string::npos) << result.error;
  EXPECT_NE(result.error.find("not implemented"), std::string::npos)
      << result.error;
}

TEST(GoogleSqlFrontendTest, JsonTableInsideStringOrCommentIsIgnored) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string sql =
      "SELECT 'JSON_TABLE(x)' AS s /* JSON_TABLE(y) */ -- JSON_TABLE(z)\n";

  const GoogleSqlParseResult result = GoogleSqlFrontend::Parse(sql);

  EXPECT_TRUE(result.ok) << result.error;
  EXPECT_FALSE(result.not_implemented);
}

#ifdef TINYLAMB_OS_POSIX
TEST(GoogleSqlFrontendTest, ParseCacheSeparatesDifferentParserBinaries) {
  const std::filesystem::path dir =
      std::filesystem::temp_directory_path() /
      ("tinylamb_frontend_cache_bin_" + std::to_string(getpid()));
  std::filesystem::create_directories(dir);
  const UnwindGuard cleanup_dir([&] {
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  });

  const auto stub_a = dir / "parse_a";
  const auto stub_b = dir / "parse_b";
  {
    std::ofstream a(stub_a);
    a << "#!/bin/sh\ncat >/dev/null\nprintf 'QueryStatement_A\\n'\n";
    ASSERT_TRUE(a.good());
    std::ofstream b(stub_b);
    b << "#!/bin/sh\ncat >/dev/null\nprintf 'QueryStatement_B\\n'\n";
    ASSERT_TRUE(b.good());
  }
  std::filesystem::permissions(stub_a, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);
  std::filesystem::permissions(stub_b, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);

  const char* old_bin = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
  const std::optional<std::string> previous_bin =
      old_bin != nullptr ? std::optional<std::string>(old_bin) : std::nullopt;
  const char* old_sock =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const std::optional<std::string> previous_sock =
      old_sock != nullptr ? std::optional<std::string>(old_sock) : std::nullopt;
  const UnwindGuard restore_env([&] {
    if (previous_bin) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN",
                                   previous_bin->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN");
    }
    if (previous_sock) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                   previous_sock->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
    }
  });
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);

  const std::string sql = "SELECT 538538";
  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", stub_a.c_str(), 1),
      0);
  const GoogleSqlParseResult res_a = GoogleSqlFrontend::Parse(sql);
  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", stub_b.c_str(), 1),
      0);
  const GoogleSqlParseResult res_b = GoogleSqlFrontend::Parse(sql);

  ASSERT_TRUE(res_a.ok) << res_a.error;
  ASSERT_TRUE(res_b.ok) << res_b.error;
  EXPECT_EQ(res_a.ast, "QueryStatement_A\n");
  EXPECT_EQ(res_b.ast, "QueryStatement_B\n");
}

TEST(GoogleSqlFrontendTest, ParseCacheSkipsOversizedAstOutput) {
  const std::filesystem::path dir =
      std::filesystem::temp_directory_path() /
      ("tinylamb_frontend_cache_bytes_" + std::to_string(getpid()));
  std::filesystem::create_directories(dir);
  const UnwindGuard cleanup_dir([&] {
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  });

  const auto counter = dir / "count";
  const auto stub = dir / "parse_big";
  {
    std::ofstream script(stub);
    script << "#!/bin/sh\ncat >/dev/null\n"
              "printf 'x' >> \""
           << counter.string()
           << "\"\n"
              "printf 'QueryStatement\\n'\n"
              "dd if=/dev/zero bs=1048576 count=5 2>/dev/null | tr '\\0' 'a'\n"
              "printf '\\n'\n";
    ASSERT_TRUE(script.good());
  }
  std::filesystem::permissions(stub, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);

  const char* old_bin = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
  const std::optional<std::string> previous_bin =
      old_bin != nullptr ? std::optional<std::string>(old_bin) : std::nullopt;
  const char* old_sock =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const std::optional<std::string> previous_sock =
      old_sock != nullptr ? std::optional<std::string>(old_sock) : std::nullopt;
  const UnwindGuard restore_env([&] {
    if (previous_bin) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN",
                                   previous_bin->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN");
    }
    if (previous_sock) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                   previous_sock->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
    }
  });
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);
  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", stub.c_str(), 1),
      0);

  const std::string sql = "SELECT 537537";
  const GoogleSqlParseResult first = GoogleSqlFrontend::Parse(sql);
  const GoogleSqlParseResult second = GoogleSqlFrontend::Parse(sql);

  ASSERT_TRUE(first.ok) << first.error;
  ASSERT_TRUE(second.ok) << second.error;
  EXPECT_GT(first.ast.size(), 4ULL << 20);
  std::ifstream in(counter);
  std::string marks;
  std::getline(in, marks);
  EXPECT_EQ(marks.size(), 2U);
}

TEST(GoogleSqlFrontendTest,
     RejectsDiagnosticOnlyExitZeroAndNegativeCachesBareSyntaxError) {
  const auto dir = std::filesystem::temp_directory_path() /
                   ("tinylamb_fe_diag_" + RandomString(12));
  std::filesystem::create_directories(dir);
  const UnwindGuard cleanup([&] {
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  });

  const auto diag_stub = dir / "warn_only";
  {
    std::ofstream script(diag_stub);
    script << "#!/bin/sh\ncat >/dev/null\nprintf 'WARNING: hi\\n'\nexit 0\n";
    ASSERT_TRUE(script.good());
  }
  std::filesystem::permissions(diag_stub, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);

  const auto counter = dir / "lex_count";
  const auto lex_stub = dir / "bare_syntax_err";
  {
    std::ofstream script(lex_stub);
    script << "#!/bin/sh\ncat >/dev/null\n"
              "printf 'x' >> \""
           << counter.string()
           << "\"\n"
              "printf 'Syntax error: Unclosed string literal\\n'\n"
              "exit 1\n";
    ASSERT_TRUE(script.good());
  }
  std::filesystem::permissions(lex_stub, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);

  const char* old_bin = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
  const std::optional<std::string> previous_bin =
      old_bin != nullptr ? std::optional<std::string>(old_bin) : std::nullopt;
  const char* old_sock =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const std::optional<std::string> previous_sock =
      old_sock != nullptr ? std::optional<std::string>(old_sock) : std::nullopt;
  const UnwindGuard restore_env([&] {
    if (previous_bin) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN",
                                   previous_bin->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN");
    }
    if (previous_sock) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                   previous_sock->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
    }
  });
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);

  ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN",
                                         diag_stub.c_str(), 1),
            0);
  const GoogleSqlParseResult warn_res =
      GoogleSqlFrontend::Parse("SELECT 39483");

  EXPECT_FALSE(warn_res.ok);

  ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN",
                                         lex_stub.c_str(), 1),
            0);
  const std::string bad_sql = "SELECT 'unclosed_39482";
  const GoogleSqlParseResult first = GoogleSqlFrontend::Parse(bad_sql);
  const GoogleSqlParseResult second = GoogleSqlFrontend::Parse(bad_sql);

  EXPECT_FALSE(first.ok);
  EXPECT_FALSE(second.ok);
  std::ifstream in(counter);
  std::string marks;
  std::getline(in, marks);
  EXPECT_EQ(marks.size(), 1U);
}
#endif

TEST(GoogleSqlFrontendTest, IlikeCompoundOperandsAndWhitespacePostfix) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL executable unavailable";
  }

  const std::vector<std::string> queries = {
      "SELECT * FROM t WHERE arr[1] ILIKE 'x%'",
      "SELECT * FROM t WHERE CASE WHEN c THEN a ELSE b END ILIKE 'x%'",
      "SELECT * FROM t WHERE a || b ILIKE 'x%'",
      "SELECT * FROM t WHERE x ILIKE CASE WHEN c THEN 'a%' ELSE 'b%' END",
      "SELECT * FROM t WHERE t . col ILIKE 'x%'",
      "SELECT * FROM t WHERE x ILIKE arr [1]",
  };

  for (const std::string& sql : queries) {
    const GoogleSqlParseResult res = GoogleSqlFrontend::Parse(sql);
    EXPECT_TRUE(res.ok) << "SQL failed: " << sql << "\nError: " << res.error;
  }
}

TEST(GoogleSqlFrontendTest, NormalizeAtTimeZoneHandlesMoreThan64Occurrences) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL executable unavailable";
  }

  std::string sql = "SELECT ";
  for (int i = 0; i < 70; ++i) {
    if (i > 0) {
      sql += ", ";
    }
    sql += "TIMESTAMP '2024-01-01 00:00:00+00' AT TIME ZONE 'UTC'";
  }

  const GoogleSqlParseResult res = GoogleSqlFrontend::Parse(sql);

  EXPECT_TRUE(res.ok) << res.error;
}

TEST(GoogleSqlFrontendTest, NormalizeCreateTableEngineWithLeadingComment) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL executable unavailable";
  }

  const std::vector<std::string> ddls = {
      "CREATE TABLE t_39481a (x INT64) USING /*c*/ lstable",
      "CREATE TABLE t_39481b (x INT64) ENGINE = /*c*/ 'innodb'",
      "CREATE TABLE t_39481c (x INT64) WITH (engine = /*c*/ 'innodb')",
  };

  for (const std::string& ddl : ddls) {
    const GoogleSqlParseResult res = GoogleSqlFrontend::Parse(ddl);
    EXPECT_TRUE(res.ok) << "DDL failed: " << ddl << "\nError: " << res.error;
  }
}

TEST(GoogleSqlFrontendTest, ZeroCopyCacheHitJsonTablePrecheckAndBinIsolation) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL executable unavailable";
  }

  const std::string literal_sql = "SELECT 'JSON_TABLE(x)' AS s, 10203040 AS n;";
  const GoogleSqlParseResult first = GoogleSqlFrontend::Parse(literal_sql);
  const GoogleSqlParseResult second = GoogleSqlFrontend::Parse(literal_sql);
  const GoogleSqlParseResult rejected = GoogleSqlFrontend::Parse(
      "SELECT * FROM Json_Table(doc, '$' COLUMNS (a INT64 PATH '$.a'))");

  ASSERT_TRUE(first.ok) << first.error;
  ASSERT_TRUE(second.ok) << second.error;
  EXPECT_EQ(second.ast, first.ast);
  EXPECT_EQ(second.source_sql, first.source_sql);
  EXPECT_FALSE(rejected.ok);
  EXPECT_TRUE(rejected.not_implemented);

#ifdef TINYLAMB_OS_POSIX
  const auto dir =
      std::filesystem::absolute("parser_zero_copy_" + RandomString());
  ASSERT_TRUE(std::filesystem::create_directory(dir));
  const UnwindGuard remove_files([&] {
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  });
  const auto stub_a = dir / "stub_a";
  const auto stub_b = dir / "stub_b";
  const auto count_a = dir / "count_a";
  const auto count_b = dir / "count_b";
  for (const auto& [stub, counter, tag] :
       std::vector<std::tuple<std::filesystem::path, std::filesystem::path,
                              std::string>>{
           {stub_a, count_a, "QueryStatement [a]\n"},
           {stub_b, count_b, "QueryStatement [b]\n"}}) {
    std::ofstream script(stub);
    script << "#!/bin/sh\nprintf x >> \"" << counter.string() << "\"\nprintf '"
           << tag << "'\n";
    ASSERT_TRUE(script.good());
    std::filesystem::permissions(stub, std::filesystem::perms::owner_exec,
                                 std::filesystem::perm_options::add);
  }
  const char* old_bin = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
  const std::optional<std::string> prev_bin =
      old_bin != nullptr ? std::optional<std::string>(old_bin) : std::nullopt;
  const char* old_sock =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const std::optional<std::string> prev_sock =
      old_sock != nullptr ? std::optional<std::string>(old_sock) : std::nullopt;
  const UnwindGuard restore_env([&] {
    if (prev_bin) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", prev_bin->c_str(),
                                   1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN");
    }
    if (prev_sock) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                   prev_sock->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
    }
  });
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);

  const std::string probe_sql = "SELECT /* sql02_" + RandomString() + " */ 1;";
  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", stub_a.c_str(), 1),
      0);
  const auto res_a1 = GoogleSqlFrontend::Parse(probe_sql);
  const auto res_a2 = GoogleSqlFrontend::Parse(probe_sql);
  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", stub_b.c_str(), 1),
      0);
  const auto res_b1 = GoogleSqlFrontend::Parse(probe_sql);

  ASSERT_TRUE(res_a1.ok) << res_a1.error;
  ASSERT_TRUE(res_a2.ok) << res_a2.error;
  ASSERT_TRUE(res_b1.ok) << res_b1.error;
  EXPECT_EQ(res_a1.ast, "QueryStatement [a]\n");
  EXPECT_EQ(res_a2.ast, res_a1.ast);
  EXPECT_EQ(res_b1.ast, "QueryStatement [b]\n");
  std::string marks_a;
  std::getline(std::ifstream(count_a), marks_a);
  std::string marks_b;
  std::getline(std::ifstream(count_b), marks_b);
  EXPECT_EQ(marks_a.size(), 1U);
  EXPECT_EQ(marks_b.size(), 1U);
#endif
}

#ifdef TINYLAMB_OS_POSIX
TEST(GoogleSqlFrontendTest, PosixSpawnStubAndStatementDeadlineCancellation) {
  const auto dir = std::filesystem::temp_directory_path() /
                   ("tinylamb_fe_deadline_" + RandomString(12));
  ASSERT_TRUE(std::filesystem::create_directories(dir));
  const UnwindGuard cleanup_dir([&] {
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  });
  const auto fast_stub = dir / "fast_stub";
  const auto slow_stub = dir / "slow_stub";
  {
    std::ofstream fast(fast_stub);
    fast
        << "#!/bin/sh\ncat >/dev/null\nprintf 'QueryStatement [spawn_ok]\\n'\n";
    ASSERT_TRUE(fast.good());
    std::ofstream slow(slow_stub);
    slow << "#!/bin/sh\ncat >/dev/null\nsleep 3\nprintf 'QueryStatement\\n'\n";
    ASSERT_TRUE(slow.good());
  }
  std::filesystem::permissions(fast_stub, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);
  std::filesystem::permissions(slow_stub, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);
  const char* old_bin = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
  const std::optional<std::string> prev_bin =
      old_bin != nullptr ? std::optional<std::string>(old_bin) : std::nullopt;
  const char* old_sock =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const std::optional<std::string> prev_sock =
      old_sock != nullptr ? std::optional<std::string>(old_sock) : std::nullopt;
  const UnwindGuard restore_env([&] {
    if (prev_bin) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", prev_bin->c_str(),
                                   1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN");
    }
    if (prev_sock) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                   prev_sock->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
    }
  });
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);

  ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN",
                                         fast_stub.c_str(), 1),
            0);
  const auto fast_res = GoogleSqlFrontend::Parse("SELECT /* spawn_fast_" +
                                                 RandomString(8) + " */ 1;");
  ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN",
                                         slow_stub.c_str(), 1),
            0);
  const auto start = std::chrono::steady_clock::now();
  const int64_t deadline_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          (start + std::chrono::milliseconds(150)).time_since_epoch())
          .count();
  GoogleSqlParseResult timed_out;
  {
    const Transaction::ScopedThreadStatementDeadline scope(deadline_ns);
    timed_out = GoogleSqlFrontend::Parse("SELECT /* spawn_slow_" +
                                         RandomString(8) + " */ 1;");
  }
  const auto elapsed = std::chrono::steady_clock::now() - start;

  ASSERT_TRUE(fast_res.ok) << fast_res.error;
  EXPECT_EQ(fast_res.ast, "QueryStatement [spawn_ok]\n");
  EXPECT_FALSE(timed_out.ok);
  EXPECT_FALSE(timed_out.retryable);
  EXPECT_NE(timed_out.error.find("statement timeout"), std::string::npos)
      << timed_out.error;
  EXPECT_LT(elapsed, std::chrono::milliseconds(1500));
}

TEST(GoogleSqlFrontendTest, AutoZygoteTempDirSurvivesPredictablePathCollision) {
  const std::string legacy_dir = "/tmp/tinylamb-gsql-" +
                                 std::to_string(::getuid()) + "-" +
                                 std::to_string(::getpid()) + "-0";
  const bool created_legacy = (::mkdir(legacy_dir.c_str(), 0700) == 0);
  std::string dir1;
  std::string dir2;
  const UnwindGuard cleanup([&] {
    if (!dir1.empty()) {
      ::rmdir(dir1.c_str());
    }
    if (!dir2.empty()) {
      ::rmdir(dir2.c_str());
    }
    if (created_legacy) {
      ::rmdir(legacy_dir.c_str());
    }
  });

  dir1 = frontend_detail::CreateAutoZygoteTempDir();
  dir2 = frontend_detail::CreateAutoZygoteTempDir();
  struct stat st{};
  const int stat_rc = dir1.empty() ? -1 : ::stat(dir1.c_str(), &st);
  GoogleSqlParseResult parsed;
  if (GoogleSqlFrontend::Available()) {
    parsed = GoogleSqlFrontend::Parse("SELECT /* zygote_mkdtemp_" +
                                      RandomString(8) + " */ 1;");
  }

  ASSERT_FALSE(dir1.empty());
  ASSERT_FALSE(dir2.empty());
  EXPECT_NE(dir1, legacy_dir);
  EXPECT_NE(dir1, dir2);
  EXPECT_EQ(stat_rc, 0);
  EXPECT_EQ(st.st_mode & 0777U, 0700U);
  if (GoogleSqlFrontend::Available()) {
    EXPECT_TRUE(parsed.ok) << parsed.error;
  }
}

TEST(GoogleSqlFrontendTest,
     ParseCacheBudgetAndColumnarReclaimFreesTrackedBytes) {
  const auto dir = std::filesystem::temp_directory_path() /
                   ("tinylamb_fe_reclaim_" + RandomString(12));
  ASSERT_TRUE(std::filesystem::create_directories(dir));
  const auto stub = dir / "ast_32k";
  {
    std::ofstream script(stub);
    script << "#!/bin/sh\ncat >/dev/null\n"
              "printf 'QueryStatement\\n'\n"
              "dd if=/dev/zero bs=32768 count=1 2>/dev/null | tr '\\0' 'a'\n"
              "printf '\\n'\n";
    ASSERT_TRUE(script.good());
  }
  std::filesystem::permissions(stub, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);
  const char* old_bin = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
  const std::optional<std::string> prev_bin =
      old_bin != nullptr ? std::optional<std::string>(old_bin) : std::nullopt;
  const char* old_sock =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const std::optional<std::string> prev_sock =
      old_sock != nullptr ? std::optional<std::string>(old_sock) : std::nullopt;
  auto& budget = ProcessMemoryBudget::Global();
  const size_t saved_columnar_limit = budget.ColumnarPoolLimit();
  const UnwindGuard cleanup([&] {
    GoogleSqlFrontend::ClearParseCacheForTest();
    budget.SetColumnarPoolLimitForTest(saved_columnar_limit);
    if (prev_bin) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", prev_bin->c_str(),
                                   1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN");
    }
    if (prev_sock) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                   prev_sock->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
    }
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  });
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);
  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", stub.c_str(), 1),
      0);
  GoogleSqlFrontend::ClearParseCacheForTest();
  const size_t baseline_columnar = budget.ColumnarUsed();

  const std::string tag = RandomString(8);
  for (int i = 0; i < 8; ++i) {
    const auto res = GoogleSqlFrontend::Parse("SELECT /* reclaim_" + tag + "_" +
                                              std::to_string(i) + " */ 1;");
    ASSERT_TRUE(res.ok) << res.error;
  }
  const size_t cached_after_fill = GoogleSqlFrontend::CachedBytesForTest();
  const size_t columnar_after_fill = budget.ColumnarUsed();
  budget.SetColumnarPoolLimitForTest(baseline_columnar + cached_after_fill +
                                     (size_t{32} << 10));
  const bool reclaimed_ok = budget.TryReserveWithReclaim(
      MemoryPoolKind::kColumnar, cached_after_fill);
  if (reclaimed_ok) {
    budget.Release(MemoryPoolKind::kColumnar, cached_after_fill);
  }
  const size_t cached_after_reclaim = GoogleSqlFrontend::CachedBytesForTest();
  GoogleSqlFrontend::ClearParseCacheForTest();
  const size_t cached_after_clear = GoogleSqlFrontend::CachedBytesForTest();
  const size_t columnar_after_clear = budget.ColumnarUsed();
  budget.SetColumnarPoolLimitForTest(baseline_columnar + 16U);
  const auto uncached =
      GoogleSqlFrontend::Parse("SELECT /* tight_" + tag + " */ 1;");
  const size_t cached_under_tight = GoogleSqlFrontend::CachedBytesForTest();
  const size_t columnar_under_tight = budget.ColumnarUsed();

  EXPECT_GT(cached_after_fill, size_t{128} << 10);
  EXPECT_EQ(columnar_after_fill, baseline_columnar + cached_after_fill);
  EXPECT_TRUE(reclaimed_ok);
  EXPECT_LT(cached_after_reclaim, cached_after_fill);
  EXPECT_EQ(cached_after_clear, 0U);
  EXPECT_EQ(columnar_after_clear, baseline_columnar);
  EXPECT_TRUE(uncached.ok) << uncached.error;
  EXPECT_EQ(cached_under_tight, 0U);
  EXPECT_EQ(columnar_under_tight, baseline_columnar);
}

TEST(GoogleSqlFrontendTest, DistinctOnDepthCapRejectsExcessiveNesting) {
  const auto dir = std::filesystem::temp_directory_path() /
                   ("tinylamb_fe_distinct_depth_" + RandomString(12));
  ASSERT_TRUE(std::filesystem::create_directories(dir));
  const auto stub = dir / "echo_ast";
  {
    std::ofstream script(stub);
    script << "#!/bin/sh\ncat >/dev/null\n"
              "printf 'Select [0-10]\\n  SelectList\\n    SelectColumn\\n'\n";
    ASSERT_TRUE(script.good());
  }
  std::filesystem::permissions(stub, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);
  const char* old_bin = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
  const std::optional<std::string> prev_bin =
      old_bin != nullptr ? std::optional<std::string>(old_bin) : std::nullopt;
  const char* old_sock =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const std::optional<std::string> prev_sock =
      old_sock != nullptr ? std::optional<std::string>(old_sock) : std::nullopt;
  const UnwindGuard cleanup([&] {
    if (prev_bin) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", prev_bin->c_str(),
                                   1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN");
    }
    if (prev_sock) {
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                   prev_sock->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
    }
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  });
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);
  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", stub.c_str(), 1),
      0);
  std::string sql = "SELECT 1";
  for (int i = 0; i < 36; ++i) {
    std::string next = "SELECT DISTINCT ON (a) a FROM (";
    next += sql;
    next += ") AS t";
    next += std::to_string(i);
    sql = std::move(next);
  }

  const GoogleSqlParseResult result = GoogleSqlFrontend::Parse(sql);

  EXPECT_FALSE(result.ok);
  EXPECT_FALSE(result.retryable);
  EXPECT_NE(result.error.find("DISTINCT ON"), std::string::npos)
      << result.error;
}

TEST(GoogleSqlFrontendTest, AutoZygotePoolParallelIsolationAndReap) {
  using namespace std::chrono_literals;
  if (!std::filesystem::exists("/usr/bin/python3")) {
    GTEST_SKIP() << "/usr/bin/python3 unavailable";
  }

  auto save_env = [](const char* name) -> std::optional<std::string> {
    const char* v = ::tinylamb::platform::GetEnv(name);
    return v != nullptr ? std::optional<std::string>(v) : std::nullopt;
  };
  auto restore_env_var = [](const char* name,
                            const std::optional<std::string>& val) {
    if (val) {
      (void)::tinylamb::platform::SetEnv(name, val->c_str(), 1);
    } else {
      (void)::tinylamb::platform::UnsetEnv(name);
    }
  };

  const auto prev_bin = save_env("TINYLAMB_GOOGLESQL_BIN");
  const auto prev_sock = save_env("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const auto prev_disable = save_env("TINYLAMB_DISABLE_AUTO_ZYGOTE");
  const auto prev_max_threads = save_env("TINYLAMB_MAX_THREADS");
  const auto dir = std::filesystem::temp_directory_path() /
                   ("tinylamb_fe_zpool_" + RandomString(12));
  ASSERT_TRUE(std::filesystem::create_directories(dir));
  const auto stall_started = dir / "stall_started";
  const auto stall_release = dir / "stall_release";
  const auto fake_zygote = dir / "fake_zygote.py";

  std::future<GoogleSqlParseResult> stall_fut;
  const UnwindGuard cleanup([&] {
    std::ofstream(stall_release).close();
    if (stall_fut.valid()) {
      (void)stall_fut.get();
    }
    GoogleSqlFrontend::SetAutoZygoteExecutableForTest({});
    GoogleSqlFrontend::ClearParseCacheForTest();
    restore_env_var("TINYLAMB_GOOGLESQL_BIN", prev_bin);
    restore_env_var("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK", prev_sock);
    restore_env_var("TINYLAMB_DISABLE_AUTO_ZYGOTE", prev_disable);
    restore_env_var("TINYLAMB_MAX_THREADS", prev_max_threads);
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  });

  ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_MAX_THREADS", "1", 1), 0);
  EXPECT_EQ(GoogleSqlFrontend::AutoZygotePoolLimitForTest(), 1U);
  restore_env_var("TINYLAMB_MAX_THREADS", prev_max_threads);
  const size_t pool_limit = GoogleSqlFrontend::AutoZygotePoolLimitForTest();
  if (pool_limit < 2U) {
    GTEST_SKIP() << "need >= 2 worker slots to test concurrent zygote pool";
  }
  EXPECT_LE(pool_limit, 16U);

  {
    std::ofstream py(fake_zygote);
    py << "#!/usr/bin/python3\n"
          "import array, os, signal, socket, sys, time\n"
          "sock_path = None\n"
          "for a in sys.argv[1:]:\n"
          "  if a.startswith('--zygote_sock='):\n"
          "    sock_path = a.split('=', 1)[1]\n"
          "if not sock_path:\n"
          "  sys.exit(1)\n"
          "signal.signal(signal.SIGPIPE, signal.SIG_IGN)\n"
          "def on_term(signum, frame):\n"
          "  raise SystemExit(0)\n"
          "signal.signal(signal.SIGTERM, on_term)\n"
          "srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n"
          "try:\n"
          "  srv.bind(sock_path)\n"
          "  srv.listen(16)\n"
          "  pid = os.getpid()\n"
          "  while True:\n"
          "    conn, _ = srv.accept()\n"
          "    try:\n"
          "      fds = array.array('i')\n"
          "      cmsg_len = socket.CMSG_SPACE(2 * fds.itemsize)\n"
          "      data, ancdata, _, _ = conn.recvmsg(1, cmsg_len)\n"
          "      for cmsg_level, cmsg_type, cmsg_data in ancdata:\n"
          "        if (cmsg_level == socket.SOL_SOCKET and\n"
          "            cmsg_type == socket.SCM_RIGHTS):\n"
          "          fds.frombytes(cmsg_data[:len(cmsg_data) -\n"
          "                                  (len(cmsg_data) % "
          "fds.itemsize)])\n"
          "      if len(fds) < 2:\n"
          "        for fd in fds:\n"
          "          os.close(fd)\n"
          "        continue\n"
          "      in_fd, out_fd = fds[0], fds[1]\n"
          "      for fd in fds[2:]:\n"
          "        os.close(fd)\n"
          "      chunks = []\n"
          "      while True:\n"
          "        b = os.read(in_fd, 4096)\n"
          "        if not b:\n"
          "          break\n"
          "        chunks.append(b)\n"
          "      os.close(in_fd)\n"
          "      sql = b''.join(chunks).decode('utf-8', 'replace')\n"
          "      if '/* drop ' in sql:\n"
          "        os.close(out_fd)\n"
          "        continue\n"
          "      if '/* stall ' in sql:\n"
          "        open('"
       << stall_started.string()
       << "', 'w').close()\n"
          "        dl = time.monotonic() + 5.0\n"
          "        while (not os.path.exists('"
       << stall_release.string()
       << "') and\n"
          "               time.monotonic() < dl):\n"
          "          time.sleep(0.01)\n"
          "      os.write(out_fd, f'QueryStatement [pid={pid}]\\n'.encode())\n"
          "      os.close(out_fd)\n"
          "      conn.sendall(b'\\x00')\n"
          "    finally:\n"
          "      conn.close()\n"
          "except SystemExit:\n"
          "  pass\n"
          "finally:\n"
          "  srv.close()\n"
          "  try:\n"
          "    os.unlink(sock_path)\n"
          "  except OSError:\n"
          "    pass\n"
          "  try:\n"
          "    os.rmdir(os.path.dirname(sock_path))\n"
          "  except OSError:\n"
          "    pass\n";
    ASSERT_TRUE(py.good());
  }
  std::filesystem::permissions(fake_zygote, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN"), 0);
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_DISABLE_AUTO_ZYGOTE"), 0);
  GoogleSqlFrontend::SetAutoZygoteExecutableForTest(fake_zygote.string());

  auto extract_pid = [](const std::string& ast) -> int64_t {
    const size_t p = ast.find("[pid=");
    if (p == std::string::npos) {
      return -1;
    }
    const size_t e = ast.find(']', p + 5);
    return e == std::string::npos ? -1
                                  : std::stoll(ast.substr(p + 5, e - p - 5));
  };

  const std::string tag = RandomString(8);
  stall_fut = std::async(std::launch::async, [&] {
    return GoogleSqlFrontend::Parse("SELECT /* stall " + tag + " */ 1;");
  });
  const auto wait_dl = std::chrono::steady_clock::now() + 5s;
  while (!std::filesystem::exists(stall_started) &&
         std::chrono::steady_clock::now() < wait_dl) {
    std::this_thread::sleep_for(10ms);
  }
  ASSERT_TRUE(std::filesystem::exists(stall_started));

  auto fast_fut = std::async(std::launch::async, [&] {
    return GoogleSqlFrontend::Parse("SELECT /* fast " + tag + " */ 1;");
  });
  ASSERT_EQ(fast_fut.wait_for(5s), std::future_status::ready);
  const GoogleSqlParseResult fast_res = fast_fut.get();
  std::ofstream(stall_release).close();
  const GoogleSqlParseResult stall_res = stall_fut.get();

  ASSERT_TRUE(fast_res.ok) << fast_res.error;
  ASSERT_TRUE(stall_res.ok) << stall_res.error;
  const int64_t fast_pid = extract_pid(fast_res.ast);
  const int64_t stall_pid = extract_pid(stall_res.ast);
  EXPECT_GT(fast_pid, 0);
  EXPECT_GT(stall_pid, 0);
  EXPECT_NE(fast_pid, stall_pid);
  EXPECT_EQ(GoogleSqlFrontend::AutoZygoteLivePidsForTest().size(), 2U);

  (void)GoogleSqlFrontend::Parse("SELECT /* drop " + tag + " */ 1;");
  const GoogleSqlParseResult after_res =
      GoogleSqlFrontend::Parse("SELECT /* after " + tag + " */ 1;");
  ASSERT_TRUE(after_res.ok) << after_res.error;
  const int64_t after_pid = extract_pid(after_res.ast);
  EXPECT_TRUE(after_pid == fast_pid || after_pid == stall_pid) << after_res.ast;
  const int64_t dropped_pid = after_pid == fast_pid ? stall_pid : fast_pid;
  EXPECT_NE(::kill(static_cast<pid_t>(dropped_pid), 0), 0);
  const auto remaining = GoogleSqlFrontend::AutoZygoteLivePidsForTest();
  ASSERT_EQ(remaining.size(), 1U);
  EXPECT_EQ(remaining[0], after_pid);

  const size_t reaped = GoogleSqlFrontend::ReapIdleAutoZygotesForTest(0);
  EXPECT_EQ(reaped, 1U);
  EXPECT_TRUE(GoogleSqlFrontend::AutoZygoteLivePidsForTest().empty());
  EXPECT_NE(::kill(static_cast<pid_t>(after_pid), 0), 0);
}

TEST(GoogleSqlFrontendTest,
     SharedSqlMaskingPreservesLiteralsCommentsAndRewrites) {
  auto save_env = [](const char* name) -> std::optional<std::string> {
    const char* v = ::tinylamb::platform::GetEnv(name);
    return v != nullptr ? std::optional<std::string>(v) : std::nullopt;
  };
  const auto prev_bin = save_env("TINYLAMB_GOOGLESQL_BIN");
  const auto prev_sock = save_env("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const auto dir = std::filesystem::temp_directory_path() /
                   ("tinylamb_fe_mask_" + RandomString(12));
  ASSERT_TRUE(std::filesystem::create_directories(dir));
  const auto stub = dir / "stub.sh";
  {
    std::ofstream sh(stub);
    sh << "#!/bin/sh\n"
          "sql=$(cat)\n"
          "if printf '%s' \"$sql\" | grep -Eiq "
          "'between[[:space:]]+symmetric|escape[[:space:]]|unique'; then\n"
          "  printf 'ERROR: Syntax error: unsupported ISO spelling\\n'\n"
          "  exit 1\n"
          "fi\n"
          "if printf '%s' \"$sql\" | grep -Eiq 'create[[:space:]]+table'; "
          "then\n"
          "  printf 'CreateTableStatement [0-10]\\n  TableElementList [0-10]\\n"
          "    ColumnDefinition [0-5]\\n'\n"
          "  exit 0\n"
          "fi\n"
          "printf 'QueryStatement [0-10]\\n'\n";
    ASSERT_TRUE(sh.good());
  }
  std::filesystem::permissions(stub, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);
  const UnwindGuard cleanup([&] {
    GoogleSqlFrontend::ClearParseCacheForTest();
    if (prev_bin) {
      (void)::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN",
                                         prev_bin->c_str(), 1);
    } else {
      (void)::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN");
    }
    if (prev_sock) {
      (void)::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK",
                                         prev_sock->c_str(), 1);
    } else {
      (void)::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
    }
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  });
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);
  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_GOOGLESQL_BIN", stub.c_str(), 1),
      0);

  const std::string tag = RandomString(8);
  const std::vector<std::string> unchanged = {
      "SELECT /* " + tag + " */ a, b FROM t WHERE id = 1",
      "SELECT 'GROUP BY DISTINCT a ILIKE b AT TIME ZONE c FETCH FIRST 1 ROW "
      "ONLY EXCLUDE CURRENT ROW JSON_TABLE(x)' AS s_" +
          tag,
      "SELECT \"ILIKE\" AS d_" + tag + ", `ilike` AS bt, 'it\\'s ILIKE x' AS e",
      "SELECT '''ILIKE AT TIME ZONE''' AS tq, r'''ILIKE\\''' AS rq_" + tag,
      "SELECT $tag$ILIKE FETCH FIRST 1 ROW ONLY JSON_TABLE(x)$tag$ AS dq_" +
          tag,
      "SELECT '日本語 ILIKE café' -- ILIKE " + tag +
          "\n# AT TIME ZONE\n"
          "/* FETCH FIRST 1 ROW ONLY */ FROM t",
      "CREATE TABLE t_" + tag + " (id INT64) OPTIONS (description = 'x')",
  };
  for (const std::string& sql : unchanged) {
    const GoogleSqlParseResult r = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(r.ok) << "SQL: " << sql << "\nErr: " << r.error;
    EXPECT_EQ(r.source_sql, sql);
  }

  const auto gbd = GoogleSqlFrontend::Parse("SELECT a FROM t_" + tag +
                                            " GROUP BY DISTINCT a");
  const auto gbd_all = GoogleSqlFrontend::Parse("SELECT a FROM t_" + tag +
                                                " GROUP BY DISTINCT ALL");
  const auto eng = GoogleSqlFrontend::Parse("CREATE TABLE t_eng_" + tag +
                                            " (x INT64) ENGINE = lstable");
  const auto combined = GoogleSqlFrontend::Parse(
      "SELECT 'ILIKE' AS s, TIMESTAMP '2024-01-01 00:00:00+00' AT TIME ZONE "
      "'UTC' AS ts FROM t_" +
      tag +
      " WHERE x ILIKE '%a%' /* FETCH FIRST */ GROUP BY DISTINCT s "
      "FETCH FIRST 3 ROWS ONLY");
  const auto jt = GoogleSqlFrontend::Parse("SELECT * FROM JSON_TABLE(doc_" +
                                           tag + ", '$')");
  const auto sym = GoogleSqlFrontend::Parse(
      "SELECT 1 FROM t_" + tag + " WHERE x BETWEEN SYMMETRIC 10 AND 2");
  const auto esc = GoogleSqlFrontend::Parse("SELECT 1 FROM t_" + tag +
                                            " WHERE x LIKE 'a!%' ESCAPE '!'");
  const auto uniq =
      GoogleSqlFrontend::Parse("CREATE TABLE t_u_" + tag + " (a INT64 UNIQUE)");

  ASSERT_TRUE(gbd.ok) << gbd.error;
  EXPECT_NE(gbd.source_sql.find("GROUP BY a"), std::string::npos);
  ASSERT_TRUE(gbd_all.ok) << gbd_all.error;
  EXPECT_NE(gbd_all.source_sql.find("GROUP BY ALL"), std::string::npos);
  ASSERT_TRUE(eng.ok) << eng.error;
  EXPECT_NE(eng.source_sql.find("OPTIONS (engine = 'lstable')"),
            std::string::npos);
  ASSERT_TRUE(combined.ok) << combined.error;
  EXPECT_NE(combined.source_sql.find("'ILIKE'"), std::string::npos);
  EXPECT_NE(combined.source_sql.find("EXTRACT(DATETIME FROM ("),
            std::string::npos);
  EXPECT_NE(combined.source_sql.find("LIKE LOWER("), std::string::npos);
  EXPECT_NE(combined.source_sql.find("GROUP BY s"), std::string::npos);
  EXPECT_NE(combined.source_sql.find("LIMIT 3"), std::string::npos);
  EXPECT_FALSE(jt.ok);
  EXPECT_TRUE(jt.not_implemented);
  ASSERT_TRUE(sym.ok) << sym.error;
  EXPECT_NE(sym.source_sql.find("BETWEEN"), std::string::npos);
  EXPECT_EQ(sym.source_sql.find("SYMMETRIC"), std::string::npos);
  ASSERT_TRUE(esc.ok) << esc.error;
  EXPECT_NE(esc.source_sql.find("__like_escape("), std::string::npos);
  ASSERT_TRUE(uniq.ok) << uniq.error;
  EXPECT_NE(uniq.ast.find("UniqueConstraint"), std::string::npos);
}

TEST(GoogleSqlFrontendTest, AutoZygoteCleanExitZeroVsMidRequestEofCooldown) {
  using namespace std::chrono_literals;
  if (!std::filesystem::exists("/usr/bin/python3")) {
    GTEST_SKIP() << "/usr/bin/python3 unavailable";
  }

  auto save_env = [](const char* name) -> std::optional<std::string> {
    const char* v = ::tinylamb::platform::GetEnv(name);
    return v != nullptr ? std::optional<std::string>(v) : std::nullopt;
  };
  auto restore_env_var = [](const char* name,
                            const std::optional<std::string>& val) {
    if (val) {
      (void)::tinylamb::platform::SetEnv(name, val->c_str(), 1);
    } else {
      (void)::tinylamb::platform::UnsetEnv(name);
    }
  };
  const auto prev_bin = save_env("TINYLAMB_GOOGLESQL_BIN");
  const auto prev_sock = save_env("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  const auto prev_disable = save_env("TINYLAMB_DISABLE_AUTO_ZYGOTE");
  const auto prev_max_threads = save_env("TINYLAMB_MAX_THREADS");
  const auto dir = std::filesystem::temp_directory_path() /
                   ("tinylamb_fe_zterm_" + RandomString(12));
  ASSERT_TRUE(std::filesystem::create_directories(dir));
  const auto term_exited = dir / "term_exited";
  const auto fake_zygote = dir / "fake_zygote_term.py";
  const UnwindGuard cleanup([&] {
    GoogleSqlFrontend::SetAutoZygoteExecutableForTest({});
    GoogleSqlFrontend::ClearParseCacheForTest();
    restore_env_var("TINYLAMB_GOOGLESQL_BIN", prev_bin);
    restore_env_var("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK", prev_sock);
    restore_env_var("TINYLAMB_DISABLE_AUTO_ZYGOTE", prev_disable);
    restore_env_var("TINYLAMB_MAX_THREADS", prev_max_threads);
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  });
  {
    std::ofstream py(fake_zygote);
    py << "#!/usr/bin/python3\n"
          "import array, os, signal, socket, sys\n"
          "sock_path = None\n"
          "for a in sys.argv[1:]:\n"
          "  if a.startswith('--zygote_sock='):\n"
          "    sock_path = a.split('=', 1)[1]\n"
          "if not sock_path:\n"
          "  sys.exit(1)\n"
          "signal.signal(signal.SIGPIPE, signal.SIG_IGN)\n"
          "stop = False\n"
          "def on_term(signum, frame):\n"
          "  global stop\n"
          "  stop = True\n"
          "signal.signal(signal.SIGTERM, on_term)\n"
          "srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n"
          "srv.settimeout(0.05)\n"
          "eof_exit = False\n"
          "try:\n"
          "  srv.bind(sock_path)\n"
          "  srv.listen(16)\n"
          "  pid = os.getpid()\n"
          "  while not stop:\n"
          "    try:\n"
          "      conn, _ = srv.accept()\n"
          "    except socket.timeout:\n"
          "      continue\n"
          "    try:\n"
          "      fds = array.array('i')\n"
          "      cmsg_len = socket.CMSG_SPACE(2 * fds.itemsize)\n"
          "      _, ancdata, _, _ = conn.recvmsg(1, cmsg_len)\n"
          "      for cmsg_level, cmsg_type, cmsg_data in ancdata:\n"
          "        if (cmsg_level == socket.SOL_SOCKET and\n"
          "            cmsg_type == socket.SCM_RIGHTS):\n"
          "          fds.frombytes(cmsg_data[:len(cmsg_data) -\n"
          "                                  (len(cmsg_data) % "
          "fds.itemsize)])\n"
          "      if len(fds) < 2:\n"
          "        for fd in fds:\n"
          "          os.close(fd)\n"
          "        continue\n"
          "      in_fd, out_fd = fds[0], fds[1]\n"
          "      for fd in fds[2:]:\n"
          "        os.close(fd)\n"
          "      chunks = []\n"
          "      while True:\n"
          "        b = os.read(in_fd, 4096)\n"
          "        if not b:\n"
          "          break\n"
          "        chunks.append(b)\n"
          "      os.close(in_fd)\n"
          "      sql = b''.join(chunks).decode('utf-8', 'replace')\n"
          "      if '/* eof_exit0 ' in sql:\n"
          "        os.close(out_fd)\n"
          "        eof_exit = True\n"
          "        stop = True\n"
          "        continue\n"
          "      os.write(out_fd, f'QueryStatement [pid={pid}]\\n'.encode())\n"
          "      os.close(out_fd)\n"
          "      conn.sendall(b'\\x00')\n"
          "    finally:\n"
          "      conn.close()\n"
          "finally:\n"
          "  srv.close()\n"
          "  try:\n"
          "    os.unlink(sock_path)\n"
          "  except OSError:\n"
          "    pass\n"
          "  try:\n"
          "    os.rmdir(os.path.dirname(sock_path))\n"
          "  except OSError:\n"
          "    pass\n"
          "  if not eof_exit:\n"
          "    with open('"
       << term_exited.string()
       << "', 'w'):\n"
          "      pass\n"
          "    os._exit(0)\n";
    ASSERT_TRUE(py.good());
  }
  std::filesystem::permissions(fake_zygote, std::filesystem::perms::owner_exec,
                               std::filesystem::perm_options::add);
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_BIN"), 0);
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK"),
            0);
  ASSERT_EQ(::tinylamb::platform::UnsetEnv("TINYLAMB_DISABLE_AUTO_ZYGOTE"), 0);
  ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_MAX_THREADS", "1", 1), 0);
  GoogleSqlFrontend::SetAutoZygoteExecutableForTest(fake_zygote.string());

  auto extract_pid = [](const std::string& ast) -> int64_t {
    const size_t p = ast.find("[pid=");
    if (p == std::string::npos) {
      return -1;
    }
    const size_t e = ast.find(']', p + 5);
    return e == std::string::npos ? -1
                                  : std::stoll(ast.substr(p + 5, e - p - 5));
  };
  const std::string tag = RandomString(8);

  const GoogleSqlParseResult first =
      GoogleSqlFrontend::Parse("SELECT /* first " + tag + " */ 1;");
  ASSERT_TRUE(first.ok) << first.error;
  const int64_t pid1 = extract_pid(first.ast);
  ASSERT_GT(pid1, 0);
  ASSERT_EQ(::kill(static_cast<pid_t>(pid1), SIGTERM), 0);
  const bool has_proc_stat = std::filesystem::exists("/proc/self/stat");
  const auto pid1_stat_path = "/proc/" + std::to_string(pid1) + "/stat";
  auto pid1_exited = [&]() {
    if (::kill(static_cast<pid_t>(pid1), 0) != 0) {
      return true;
    }
    if (!has_proc_stat) {
      return std::filesystem::exists(term_exited);
    }
    std::ifstream stat_file(pid1_stat_path);
    std::string line;
    if (!std::getline(stat_file, line)) {
      return ::kill(static_cast<pid_t>(pid1), 0) != 0;
    }
    const size_t rp = line.rfind(')');
    return rp != std::string::npos && rp + 2 < line.size() &&
           line[rp + 2] == 'Z';
  };
  const auto exit_dl = std::chrono::steady_clock::now() + 2s;
  while (!pid1_exited() && std::chrono::steady_clock::now() < exit_dl) {
    std::this_thread::sleep_for(10ms);
  }
  ASSERT_TRUE(pid1_exited());
  const GoogleSqlParseResult respawned =
      GoogleSqlFrontend::Parse("SELECT /* respawn " + tag + " */ 1;");

  ASSERT_TRUE(respawned.ok) << respawned.error;
  const int64_t pid2 = extract_pid(respawned.ast);
  EXPECT_GT(pid2, 0);
  EXPECT_NE(pid2, pid1);
  EXPECT_NE(::kill(static_cast<pid_t>(pid1), 0), 0);
  EXPECT_EQ(GoogleSqlFrontend::AutoZygoteLivePidsForTest(),
            (std::vector<int64_t>{pid2}));

  const GoogleSqlParseResult eof_res =
      GoogleSqlFrontend::Parse("SELECT /* eof_exit0 " + tag + " */ 1;");
  const auto live_after_eof = GoogleSqlFrontend::AutoZygoteLivePidsForTest();
  const GoogleSqlParseResult cooldown_res =
      GoogleSqlFrontend::Parse("SELECT /* cooldown " + tag + " */ 1;");

  EXPECT_EQ(extract_pid(eof_res.ast), -1) << eof_res.ast;
  EXPECT_NE(::kill(static_cast<pid_t>(pid2), 0), 0);
  EXPECT_TRUE(live_after_eof.empty());
  EXPECT_EQ(extract_pid(cooldown_res.ast), -1) << cooldown_res.ast;
  EXPECT_TRUE(GoogleSqlFrontend::AutoZygoteLivePidsForTest().empty());
}
#endif

}  // namespace tinylamb
