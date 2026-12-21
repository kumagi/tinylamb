/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// ARRAY and STRUCT columns record the types of their parts in the catalog:
// writes are checked and coerced against them, the types survive a reopen,
// and CREATE TABLE AS copies them from the columns it selects.

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

// The rows as display strings, or the error message.
std::vector<std::string> RunSql(SqlEngine* engine, TransactionContext* ctx,
                                const std::string& sql) {
  StatusOr<Executor> prepared = engine->Prepare(*ctx, sql);
  if (!prepared.HasValue()) {
    return {"error: " + engine->LastError()};
  }
  std::vector<std::string> rows;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    std::string line;
    for (size_t i = 0; i < row.values_.size(); ++i) {
      line += (i == 0 ? "" : " | ") + row[i].AsString();
    }
    rows.push_back(std::move(line));
    row = Row();
  }
  if (prepared.Value()->GetStatus() != Status::kSuccess) {
    return {"error: " + prepared.Value()->GetStatus().GetMessage()};
  }
  return rows;
}

bool Fails(const std::vector<std::string>& rows) {
  return rows.size() == 1 && rows[0].starts_with("error: ");
}

}  // namespace

class NestedColumnTypeTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    name_ = "nested-col-" + RandomString();
    database_ = Database::Create(name_).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    ASSERT_FALSE(
        Fails(Sql("CREATE TABLE t (id INT64, a ARRAY<INT64>, d ARRAY<DOUBLE>, "
                  "p STRUCT<x INT64, y STRING(2)>, "
                  "ps ARRAY<STRUCT<k INT32, v ARRAY<DATE>>>)")));
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }
  std::vector<std::string> Sql(const std::string& sql) {
    return RunSql(engine_.get(), context_.get(), sql);
  }
  void Reopen() {
    ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
    engine_.reset();
    context_.reset();
    database_.reset();
    database_ = Database::Create(name_).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
  }

  std::string name_;
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(NestedColumnTypeTest, InsertCoercesPartsToTheDeclaredTypes) {
  ASSERT_FALSE(
      Fails(Sql("INSERT INTO t VALUES (1, [], [1, NULL], (5, 'ab'), "
                "[STRUCT(7 AS q, ['2020-01-02'] AS r)])")));

  EXPECT_EQ(
      Sql("SELECT a, d, p, ps FROM t"),
      std::vector<std::string>{"ARRAY<INT64>[] | ARRAY<FLOAT64>[1, NULL] | "
                               "{\"x\":5,\"y\":\"ab\"} | "
                               "ARRAY<STRUCT<INT32, ARRAY<DATE>>>"
                               "[{\"k\":7,\"v\":ARRAY<DATE>[2020-01-02]}]"});
}

TEST_F(NestedColumnTypeTest, InsertRejectsPartsOfAnotherType) {
  EXPECT_TRUE(Fails(Sql("INSERT INTO t (id, a) VALUES (1, ['x'])")));
  EXPECT_TRUE(Fails(Sql("INSERT INTO t (id, d) VALUES (1, ['x'])")));
  EXPECT_TRUE(Fails(Sql("INSERT INTO t (id, p) VALUES (1, ('a', 'b'))")));
  EXPECT_TRUE(Fails(Sql("INSERT INTO t (id, p) VALUES (1, (1, 'abc'))")));
  EXPECT_TRUE(Fails(Sql("INSERT INTO t (id, p) VALUES (1, STRUCT(1 AS x))")));
  EXPECT_TRUE(
      Fails(Sql("INSERT INTO t (id, ps) VALUES (1, "
                "[STRUCT(3000000000 AS k, [] AS v)])")));
  EXPECT_TRUE(Fails(Sql("INSERT INTO t (id, a) SELECT 1, [1.5]")));
  EXPECT_EQ(Sql("SELECT COUNT(*) FROM t"), std::vector<std::string>{"0"});
}

TEST_F(NestedColumnTypeTest, UpdateAndMergeCheckPartsToo) {
  ASSERT_FALSE(Fails(Sql("INSERT INTO t (id, a) VALUES (1, [1])")));

  EXPECT_TRUE(Fails(Sql("UPDATE t SET a = ['x'] WHERE id = 1")));
  EXPECT_TRUE(Fails(Sql("UPDATE t SET p = ('a', 'b') WHERE id = 1")));
  EXPECT_TRUE(
      Fails(Sql("MERGE t USING (SELECT 1 AS id) s ON t.id = s.id "
                "WHEN MATCHED THEN UPDATE SET a = ['m']")));
  EXPECT_TRUE(
      Fails(Sql("MERGE t USING (SELECT 2 AS id) s ON t.id = s.id "
                "WHEN NOT MATCHED THEN INSERT (id, a) VALUES (2, "
                "['m'])")));
  EXPECT_FALSE(Fails(Sql("UPDATE t SET a = [2], p = (3, 'z') WHERE id = 1")));
  EXPECT_EQ(
      Sql("SELECT id, a, p FROM t"),
      std::vector<std::string>{"1 | ARRAY<INT64>[2] | {\"x\":3,\"y\":\"z\"}"});
}

TEST_F(NestedColumnTypeTest, TypesSurviveAReopen) {
  ASSERT_FALSE(Fails(Sql("INSERT INTO t (id, a) VALUES (1, [1])")));

  Reopen();

  EXPECT_TRUE(Fails(Sql("INSERT INTO t (id, a) VALUES (2, ['x'])")));
  EXPECT_FALSE(Fails(Sql("INSERT INTO t (id, d) VALUES (3, [4])")));
  EXPECT_EQ(Sql("SELECT id, a, d FROM t ORDER BY id"),
            (std::vector<std::string>{"1 | ARRAY<INT64>[1] | NULL",
                                      "3 | NULL | ARRAY<FLOAT64>[4]"}));
}

TEST_F(NestedColumnTypeTest, CreateTableAsCopiesTheTypesOfSelectedColumns) {
  ASSERT_FALSE(Fails(Sql("INSERT INTO t (id, a) VALUES (1, [1])")));
  ASSERT_FALSE(Fails(Sql("CREATE TABLE c AS SELECT id, a, p FROM t")));

  EXPECT_TRUE(Fails(Sql("INSERT INTO c (id, a) VALUES (2, ['x'])")));
  EXPECT_FALSE(Fails(Sql("INSERT INTO c (id, p) VALUES (2, (1, 'q'))")));
  EXPECT_EQ(Sql("SELECT p FROM c WHERE id = 2"),
            std::vector<std::string>{"{\"x\":1,\"y\":\"q\"}"});
}

TEST_F(NestedColumnTypeTest, CivilCastsSurviveAliasesAndReopen) {
  ASSERT_FALSE(Fails(Sql("CREATE TABLE raw_civil (d STRING, t STRING)")));
  ASSERT_FALSE(
      Fails(Sql("INSERT INTO raw_civil VALUES "
                "('2025-04-03 12:34:56', 'invalid')")));
  ASSERT_FALSE(
      Fails(Sql("CREATE TABLE civil AS SELECT CAST(d AS DATETIME) AS dt, "
                "SAFE_CAST(t AS TIME) AS tm, d AS txt FROM raw_civil")));
  ASSERT_FALSE(
      Fails(Sql("CREATE TABLE empty_civil AS SELECT dt AS x, tm AS y, txt AS z "
                "FROM civil WHERE FALSE")));
  ASSERT_FALSE(
      Fails(Sql("CREATE TABLE constants AS SELECT CAST('2025-04-03 12:34:56' "
                "AS DATETIME) AS dt, "
                "SAFE_CAST('invalid' AS TIME) AS tm, 'plain' AS txt")));

  Reopen();

  for (const auto* name : {"civil", "empty_civil", "constants"}) {
    SCOPED_TRACE(name);
    auto table = context_->GetTable(name);
    ASSERT_TRUE(table.HasValue());
    const auto& schema = table.Value()->GetSchema();
    ASSERT_EQ(schema.ColumnCount(), 3U);
    EXPECT_EQ(schema.GetColumn(0).Type(), ValueType::kDatetime);
    EXPECT_EQ(schema.GetColumn(1).Type(), ValueType::kTime);
    EXPECT_EQ(schema.GetColumn(2).Type(), ValueType::kVarChar);
    EXPECT_EQ(schema.GetColumn(0).RuntimeSqlTypeName(), "DATETIME");
    EXPECT_EQ(schema.GetColumn(1).RuntimeSqlTypeName(), "TIME");
    EXPECT_EQ(schema.GetColumn(2).RuntimeSqlTypeName(), "STRING");
    EXPECT_EQ(schema.GetColumn(0).CastTargetTypeName(), "DATETIME");
    EXPECT_EQ(schema.GetColumn(1).CastTargetTypeName(), "TIME");
  }
  EXPECT_EQ(Sql("SELECT dt, tm FROM civil"),
            std::vector<std::string>{"2025-04-03 12:34:56 | NULL"});
  EXPECT_TRUE(Sql("SELECT x, y FROM empty_civil").empty());
}

TEST_F(NestedColumnTypeTest, TemporalLiteralsKeepTheirDeclaredDomains) {
  ASSERT_FALSE(
      Fails(Sql("CREATE TABLE clock_values AS SELECT "
                "DATETIME '2024-06-30 23:59:60' AS dt, TIME '01:02:03' AS tm, "
                "TIMESTAMP '2024-06-30 12:00:00+02:00' AS ts, "
                "'01:02:03' AS txt")));

  Reopen();

  auto table = context_->GetTable("clock_values");
  ASSERT_TRUE(table.HasValue());
  const auto& schema = table.Value()->GetSchema();
  ASSERT_EQ(schema.ColumnCount(), 4U);
  EXPECT_EQ(schema.GetColumn(0).Type(), ValueType::kDatetime);
  EXPECT_EQ(schema.GetColumn(1).Type(), ValueType::kTime);
  EXPECT_EQ(schema.GetColumn(2).Type(), ValueType::kTimestamp);
  EXPECT_EQ(schema.GetColumn(3).Type(), ValueType::kVarChar);
  EXPECT_EQ(schema.GetColumn(0).RuntimeSqlTypeName(), "DATETIME");
  EXPECT_EQ(schema.GetColumn(1).RuntimeSqlTypeName(), "TIME");
  EXPECT_EQ(schema.GetColumn(2).RuntimeSqlTypeName(), "TIMESTAMP");
  EXPECT_EQ(schema.GetColumn(3).RuntimeSqlTypeName(), "STRING");
  EXPECT_EQ(
      Sql("SELECT dt, tm, ts, txt FROM clock_values"),
      std::vector<std::string>{
          R"(2024-07-01 00:00:00 | 01:02:03 | 2024-06-30 10:00:00+00 | "01:02:03")"});
}

TEST_F(NestedColumnTypeTest, EmptyAliasesKeepNestedFieldsAfterReopen) {
  ASSERT_FALSE(Fails(
      Sql("CREATE TABLE projected AS SELECT p AS point, ps AS points FROM t")));

  Reopen();

  EXPECT_TRUE(Fails(Sql("INSERT INTO projected(point) VALUES ((1,'long'))")));
  EXPECT_TRUE(
      Fails(Sql("INSERT INTO projected(points) VALUES ([STRUCT(3000000000 AS "
                "k, [] AS v)])")));
  EXPECT_FALSE(Fails(Sql("INSERT INTO projected(point) VALUES ((1,'ok'))")));
  EXPECT_EQ(Sql("SELECT point FROM projected"),
            std::vector<std::string>{R"({"x":1,"y":"ok"})"});
}

TEST_F(NestedColumnTypeTest, CorrelatedCollectionsKeepDeclaredElementTypes) {
  ASSERT_FALSE(Fails(Sql("INSERT INTO t(id,p) VALUES(1,(7,'ab')),(2,NULL)")));
  ASSERT_FALSE(Fails(Sql("CREATE TABLE flags(id INT64, b BOOL)")));
  ASSERT_FALSE(Fails(Sql("INSERT INTO flags VALUES (1,TRUE)")));

  Reopen();
  const auto rows = Sql(
      "SELECT f.id, ARRAY(SELECT c.p FROM t c WHERE c.id=f.id AND c.id=1), "
      "ARRAY(SELECT b FROM flags g WHERE g.id=f.id) FROM t f ORDER BY f.id");

  EXPECT_EQ(
      rows,
      (std::vector<std::string>{
          R"(1 | ARRAY<STRUCT<INT64, STRING>>[{"x":7,"y":"ab"}] | ARRAY<BOOL>[1])",
          "2 | ARRAY<STRUCT<INT64, STRING>>[] | ARRAY<BOOL>[]"}));
}

TEST_F(NestedColumnTypeTest, RejectsTypesItCannotRecord) {
  EXPECT_TRUE(Fails(Sql("CREATE TABLE bad1 (a ARRAY<ARRAY<INT64>>)")));
  EXPECT_TRUE(Fails(Sql("CREATE TABLE bad2 (a ARRAY<VECTOR(3)>)")));
  EXPECT_TRUE(Fails(Sql("CREATE TABLE bad3 (a ARRAY<NOPE>)")));
}

TEST_F(NestedColumnTypeTest, CreateTableAsRecordsArrayTypesOfValues) {
  ASSERT_FALSE(Fails(
      Sql("CREATE TABLE v AS SELECT 1 AS k, [1, 2] AS a, "
          "[STRUCT(1 AS q, 'x' AS r)] AS s, ARRAY<STRING>[] AS e UNION ALL "
          "SELECT 2, [], [], ['z']")));

  EXPECT_TRUE(Fails(Sql("INSERT INTO v (k, a) VALUES (3, ['x'])")));
  EXPECT_TRUE(Fails(Sql("INSERT INTO v (k, e) VALUES (3, [1])")));
  EXPECT_FALSE(Fails(Sql("INSERT INTO v (k, s) VALUES (3, [(5, 'y')])")));
  EXPECT_EQ(Sql("SELECT a, s[OFFSET(0)] FROM v WHERE k = 3"),
            std::vector<std::string>{"NULL | {\"q\":5,\"r\":\"y\"}"});
}

}  // namespace tinylamb
