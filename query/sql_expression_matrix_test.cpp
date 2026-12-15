/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Operator x operand-type matrix, arrays, structs, JSON, casts, and date-bucket
// sweep over the relational expression evaluator
// (executor/detail/expression_eval.cpp).
// Compatibility limitation: BOOL currently shares INT64's runtime domain.
// Mixed BOOL/numeric comparisons below characterize tinylamb, not GoogleSQL
// conformance. GoogleSQL rejects those comparisons; strict rejection requires
// preserving declared BOOL types through binding, storage and expression tiers.
// CAST(INT64 AS BOOL), unlike implicit comparison coercion, is intentional.

#include <gtest/gtest.h>

#include <cctype>
#include <memory>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "expression/statement.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  StatusOr<Executor> prepared = engine->Prepare(*ctx, sql);
  if (!prepared.HasValue()) {
    if (engine->LastError().empty()) {
      prepared = engine->Prepare(*ctx, sql);
    }
    if (!prepared.HasValue()) {
      throw std::runtime_error(engine->LastError());
    }
  }
  std::vector<Row> rows;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(row);
    row = Row();
  }
  const Status st = prepared.Value()->GetStatus();
  if (st != Status::kSuccess) {
    throw std::runtime_error(st.GetMessage());
  }
  return rows;
}

std::string Repr(const Value& value) {
  std::ostringstream os;
  os << value;
  return os.str();
}

}  // namespace

class SqlExpressionMatrixTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ = Database::Create("sql_expression_matrix_test-" + RandomString())
                    .MoveValue();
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
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

// Pinned results: one row, first column equals the recorded repr.
TEST_F(SqlExpressionMatrixTest, PinnedScalarTable) {
  struct Case {
    const char* sql;
    const char* expected;
  };
  const std::vector<Case> cases = {
      {"SELECT 1 + 1", "2"},
      {"SELECT 1 + 1.5", "2.5"},
      {"SELECT 1.5 + 1", "2.5"},
      {"SELECT 1.5 + 1.5", "3"},
      {"SELECT 'a' + 'a'", R"sql("aa")sql"},
      {"SELECT 1 - 1", "0"},
      {"SELECT 1 - 1.5", "-0.5"},
      {"SELECT 1.5 - 1", "0.5"},
      {"SELECT 1.5 - 1.5", "0"},
      {"SELECT 1.5 - true", "0.5"},
      {"SELECT true - 1.5", "-0.5"},
      {"SELECT true - true", "0"},
      {"SELECT 1 * 1", "1"},
      {"SELECT 1 * 1.5", "1.5"},
      {"SELECT 1.5 * 1", "1.5"},
      {"SELECT 1.5 * 1.5", "2.25"},
      {"SELECT 1.5 * true", "1.5"},
      {"SELECT true * 1.5", "1.5"},
      {"SELECT true * true", "1"},
      {"SELECT 1 / 1", "1"},
      {"SELECT 1 / 1.5", "0.6666666666666666"},
      {"SELECT 1.5 / 1", "1.5"},
      {"SELECT 1.5 / 1.5", "1"},
      {"SELECT 1.5 / true", "1.5"},
      {"SELECT true / 1.5", "0.6666666666666666"},
      {"SELECT true / true", "1"},
      {"SELECT 1 = 1", "1"},
      {"SELECT 1 = 1.5", "0"},
      {"SELECT 1 = true", "1"},
      {"SELECT 1 = NULL", "NULL"},
      {"SELECT 1.5 = 1", "0"},
      {"SELECT 1.5 = 1.5", "1"},
      {"SELECT 1.5 = true", "0"},
      {"SELECT 1.5 = NULL", "NULL"},
      {"SELECT 'a' = 'a'", "1"},
      {"SELECT 'a' = NULL", "NULL"},
      {"SELECT true = 1", "1"},
      {"SELECT true = 1.5", "0"},
      {"SELECT true = true", "1"},
      {"SELECT true = NULL", "NULL"},
      {"SELECT NULL = 1", "NULL"},
      {"SELECT NULL = 1.5", "NULL"},
      {"SELECT NULL = 'a'", "NULL"},
      {"SELECT NULL = true", "NULL"},
      {"SELECT NULL = NULL", "NULL"},
      {"SELECT NULL = DATE '2026-01-02'", "NULL"},
      {"SELECT DATE '2026-01-02' = NULL", "NULL"},
      {"SELECT DATE '2026-01-02' = DATE '2026-01-02'", "1"},
      {"SELECT 1 != 1", "0"},
      {"SELECT 1 != 1.5", "1"},
      {"SELECT 1 != true", "0"},
      {"SELECT 1 != NULL", "NULL"},
      {"SELECT 1.5 != 1", "1"},
      {"SELECT 1.5 != 1.5", "0"},
      {"SELECT 1.5 != true", "1"},
      {"SELECT 1.5 != NULL", "NULL"},
      {"SELECT 'a' != 'a'", "0"},
      {"SELECT 'a' != NULL", "NULL"},
      {"SELECT true != 1", "0"},
      {"SELECT true != 1.5", "1"},
      {"SELECT true != true", "0"},
      {"SELECT true != NULL", "NULL"},
      {"SELECT NULL != 1", "NULL"},
      {"SELECT NULL != 1.5", "NULL"},
      {"SELECT NULL != 'a'", "NULL"},
      {"SELECT NULL != true", "NULL"},
      {"SELECT NULL != NULL", "NULL"},
      {"SELECT NULL != DATE '2026-01-02'", "NULL"},
      {"SELECT DATE '2026-01-02' != NULL", "NULL"},
      {"SELECT DATE '2026-01-02' != DATE '2026-01-02'", "0"},
      {"SELECT 1 <> 1", "0"},
      {"SELECT 1 <> 1.5", "1"},
      {"SELECT 1 <> true", "0"},
      {"SELECT 1 <> NULL", "NULL"},
      {"SELECT 1.5 <> 1", "1"},
      {"SELECT 1.5 <> 1.5", "0"},
      {"SELECT 1.5 <> true", "1"},
      {"SELECT 1.5 <> NULL", "NULL"},
      {"SELECT 'a' <> 'a'", "0"},
      {"SELECT 'a' <> NULL", "NULL"},
      {"SELECT true <> 1", "0"},
      {"SELECT true <> 1.5", "1"},
      {"SELECT true <> true", "0"},
      {"SELECT true <> NULL", "NULL"},
      {"SELECT NULL <> 1", "NULL"},
      {"SELECT NULL <> 1.5", "NULL"},
      {"SELECT NULL <> 'a'", "NULL"},
      {"SELECT NULL <> true", "NULL"},
      {"SELECT NULL <> NULL", "NULL"},
      {"SELECT NULL <> DATE '2026-01-02'", "NULL"},
      {"SELECT DATE '2026-01-02' <> NULL", "NULL"},
      {"SELECT DATE '2026-01-02' <> DATE '2026-01-02'", "0"},
      {"SELECT 1 < 1", "0"},
      {"SELECT 1 < 1.5", "1"},
      {"SELECT 1 < true", "0"},
      {"SELECT 1 < NULL", "NULL"},
      {"SELECT 1.5 < 1", "0"},
      {"SELECT 1.5 < 1.5", "0"},
      {"SELECT 1.5 < true", "0"},
      {"SELECT 1.5 < NULL", "NULL"},
      {"SELECT 'a' < 'a'", "0"},
      {"SELECT 'a' < NULL", "NULL"},
      {"SELECT true < 1", "0"},
      {"SELECT true < 1.5", "1"},
      {"SELECT true < true", "0"},
      {"SELECT true < NULL", "NULL"},
      {"SELECT NULL < 1", "NULL"},
      {"SELECT NULL < 1.5", "NULL"},
      {"SELECT NULL < 'a'", "NULL"},
      {"SELECT NULL < true", "NULL"},
      {"SELECT NULL < NULL", "NULL"},
      {"SELECT NULL < DATE '2026-01-02'", "NULL"},
      {"SELECT DATE '2026-01-02' < NULL", "NULL"},
      {"SELECT DATE '2026-01-02' < DATE '2026-01-02'", "0"},
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.sql);
    const auto rows = RunSql(engine_.get(), context_.get(), c.sql);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(Repr(rows[0][0]), c.expected);
  }
}

TEST_F(SqlExpressionMatrixTest, PinnedScalarTableOrderedAndStringConcat) {
  struct Case {
    const char* sql;
    const char* expected;
  };
  const std::vector<Case> cases = {
      {"SELECT 1 <= 1", "1"},
      {"SELECT 1 <= 1.5", "1"},
      {"SELECT 1 <= true", "1"},
      {"SELECT 1 <= NULL", "NULL"},
      {"SELECT 1.5 <= 1", "0"},
      {"SELECT 1.5 <= 1.5", "1"},
      {"SELECT 1.5 <= true", "0"},
      {"SELECT 1.5 <= NULL", "NULL"},
      {"SELECT 'a' <= 'a'", "1"},
      {"SELECT 'a' <= NULL", "NULL"},
      {"SELECT true <= 1", "1"},
      {"SELECT true <= 1.5", "1"},
      {"SELECT true <= true", "1"},
      {"SELECT true <= NULL", "NULL"},
      {"SELECT NULL <= 1", "NULL"},
      {"SELECT NULL <= 1.5", "NULL"},
      {"SELECT NULL <= 'a'", "NULL"},
      {"SELECT NULL <= true", "NULL"},
      {"SELECT NULL <= NULL", "NULL"},
      {"SELECT NULL <= DATE '2026-01-02'", "NULL"},
      {"SELECT DATE '2026-01-02' <= NULL", "NULL"},
      {"SELECT DATE '2026-01-02' <= DATE '2026-01-02'", "1"},
      {"SELECT 1 > 1", "0"},
      {"SELECT 1 > 1.5", "0"},
      {"SELECT 1 > true", "0"},
      {"SELECT 1 > NULL", "NULL"},
      {"SELECT 1.5 > 1", "1"},
      {"SELECT 1.5 > 1.5", "0"},
      {"SELECT 1.5 > true", "1"},
      {"SELECT 1.5 > NULL", "NULL"},
      {"SELECT 'a' > 'a'", "0"},
      {"SELECT 'a' > NULL", "NULL"},
      {"SELECT true > 1", "0"},
      {"SELECT true > 1.5", "0"},
      {"SELECT true > true", "0"},
      {"SELECT true > NULL", "NULL"},
      {"SELECT NULL > 1", "NULL"},
      {"SELECT NULL > 1.5", "NULL"},
      {"SELECT NULL > 'a'", "NULL"},
      {"SELECT NULL > true", "NULL"},
      {"SELECT NULL > NULL", "NULL"},
      {"SELECT NULL > DATE '2026-01-02'", "NULL"},
      {"SELECT DATE '2026-01-02' > NULL", "NULL"},
      {"SELECT DATE '2026-01-02' > DATE '2026-01-02'", "0"},
      {"SELECT 1 >= 1", "1"},
      {"SELECT 1 >= 1.5", "0"},
      {"SELECT 1 >= true", "1"},
      {"SELECT 1 >= NULL", "NULL"},
      {"SELECT 1.5 >= 1", "1"},
      {"SELECT 1.5 >= 1.5", "1"},
      {"SELECT 1.5 >= true", "1"},
      {"SELECT 1.5 >= NULL", "NULL"},
      {"SELECT 'a' >= 'a'", "1"},
      {"SELECT 'a' >= NULL", "NULL"},
      {"SELECT true >= 1", "1"},
      {"SELECT true >= 1.5", "0"},
      {"SELECT true >= true", "1"},
      {"SELECT true >= NULL", "NULL"},
      {"SELECT NULL >= 1", "NULL"},
      {"SELECT NULL >= 1.5", "NULL"},
      {"SELECT NULL >= 'a'", "NULL"},
      {"SELECT NULL >= true", "NULL"},
      {"SELECT NULL >= NULL", "NULL"},
      {"SELECT NULL >= DATE '2026-01-02'", "NULL"},
      {"SELECT DATE '2026-01-02' >= NULL", "NULL"},
      {"SELECT DATE '2026-01-02' >= DATE '2026-01-02'", "1"},
      {"SELECT 1 || 1", R"sql("11")sql"},
      {"SELECT 1 || 1.5", R"sql("11.5")sql"},
      {"SELECT 1 || 'a'", R"sql("1a")sql"},
      {"SELECT 1 || true", R"sql("1true")sql"},
      {"SELECT 1 || NULL", "NULL"},
      {"SELECT 1 || DATE '2026-01-02'", R"sql("12026-01-02")sql"},
      {"SELECT 1.5 || 1", R"sql("1.51")sql"},
      {"SELECT 1.5 || 1.5", R"sql("1.51.5")sql"},
      {"SELECT 1.5 || 'a'", R"sql("1.5a")sql"},
      {"SELECT 1.5 || true", R"sql("1.5true")sql"},
      {"SELECT 1.5 || NULL", "NULL"},
      {"SELECT 1.5 || DATE '2026-01-02'", R"sql("1.52026-01-02")sql"},
      {"SELECT 'a' || 1", R"sql("a1")sql"},
      {"SELECT 'a' || 1.5", R"sql("a1.5")sql"},
      {"SELECT 'a' || 'a'", R"sql("aa")sql"},
      {"SELECT 'a' || true", R"sql("atrue")sql"},
      {"SELECT 'a' || NULL", "NULL"},
      {"SELECT 'a' || DATE '2026-01-02'", R"sql("a2026-01-02")sql"},
      {"SELECT true || 1", R"sql("true1")sql"},
      {"SELECT true || 1.5", R"sql("true1.5")sql"},
      {"SELECT true || 'a'", R"sql("truea")sql"},
      {"SELECT true || true", R"sql("truetrue")sql"},
      {"SELECT true || NULL", "NULL"},
      {"SELECT true || DATE '2026-01-02'", R"sql("true2026-01-02")sql"},
      {"SELECT NULL || 1", "NULL"},
      {"SELECT NULL || 1.5", "NULL"},
      {"SELECT NULL || 'a'", "NULL"},
      {"SELECT NULL || true", "NULL"},
      {"SELECT NULL || NULL", "NULL"},
      {"SELECT NULL || DATE '2026-01-02'", "NULL"},
      {"SELECT DATE '2026-01-02' || 1", R"sql("2026-01-021")sql"},
      {"SELECT DATE '2026-01-02' || 1.5", R"sql("2026-01-021.5")sql"},
      {"SELECT DATE '2026-01-02' || 'a'", R"sql("2026-01-02a")sql"},
      {"SELECT DATE '2026-01-02' || true", R"sql("2026-01-02true")sql"},
      {"SELECT DATE '2026-01-02' || NULL", "NULL"},
      {"SELECT DATE '2026-01-02' || DATE '2026-01-02'",
       R"sql("2026-01-022026-01-02")sql"},
      {"SELECT true AND NULL", "NULL"},
      {"SELECT false AND NULL", "0"},
      {"SELECT NULL AND NULL", "NULL"},
      {"SELECT true OR NULL", "1"},
      {"SELECT false OR NULL", "NULL"},
      {"SELECT 1 IN (1, 2, 3)", "1"},
      {"SELECT 4 IN (1, 2, 3)", "0"},
      {"SELECT NULL IN (1, 2)", "NULL"},
      {"SELECT 1 IN (1, NULL)", "1"},
      {"SELECT 'a' IN ('a', 'b')", "1"},
      {"SELECT 1 NOT IN (2, 3)", "1"},
      {"SELECT 5 BETWEEN 1 AND 10", "1"},
      {"SELECT 0 BETWEEN 1 AND 10", "0"},
      {"SELECT NULL BETWEEN 1 AND 10", "NULL"},
      {"SELECT 5 NOT BETWEEN 1 AND 10", "0"},
      {"SELECT 'abc' LIKE 'a%'", "1"},
      {"SELECT 'abc' NOT LIKE 'a%'", "0"},
      {"SELECT 'abc' LIKE NULL", "NULL"},
      {"SELECT NULL LIKE 'a%'", "NULL"},
      {"SELECT 'a%c' LIKE 'a%%c'", "1"},
      {"SELECT 'abc' LIKE 'A%'", "0"},
      {"SELECT CASE WHEN true THEN 1 ELSE 2 END", "1"},
      {"SELECT CASE WHEN false THEN 1 END", "NULL"},
      {"SELECT CASE WHEN NULL THEN 1 ELSE 2 END", "2"},
      {"SELECT CASE 2 WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END",
       R"sql("b")sql"},
      {"SELECT CASE 9 WHEN 1 THEN 'a' END", "NULL"},
      {"SELECT IF(true, 1, 2)", "1"},
      {"SELECT IF(false, 1, 2)", "2"},
      {"SELECT IF(NULL, 1, 2)", "2"},
      {"SELECT IFNULL(NULL, 2.5)", "2.5"},
      {"SELECT IFNULL(7, 2.5)", "7"},
      {"SELECT COALESCE(NULL, NULL)", "NULL"},
      {"SELECT COALESCE(NULL, 'x', 'y')", R"sql("x")sql"},
      {"SELECT NULLIF(NULL, 1)", "NULL"},
      {"SELECT NULLIF(1, NULL)", "1"},
      {"SELECT CASE WHEN 1 < 2 THEN DATE '2026-01-01' ELSE DATE '2026-01-02' "
       "END",
       "2026-01-01"},
      {"SELECT [1, 2, 3][OFFSET(1)]", "2"},
      {"SELECT [1, 2, 3][ORDINAL(2)]", "2"},
      {"SELECT [1, 2, 3][SAFE_OFFSET(5)]", "NULL"},
      {"SELECT [1, 2, 3][SAFE_ORDINAL(0)]", "NULL"},
      // P458: subscripting a Materialize-heavy base call (JSON_VALUE_ARRAY)
      // in SELECT used to fall through to the AST evaluator and die with
      // "Function calls are not yet executable: array_element_offset".
      {"SELECT JSON_VALUE_ARRAY('[null, 2]', '$')[OFFSET(0)]", "NULL"},
      {"SELECT JSON_VALUE_ARRAY('[null, 2]', '$')[ORDINAL(2)]", R"sql("2")sql"},
      {"SELECT ARRAY_LENGTH([])", "0"},
      {"SELECT ARRAY_LENGTH([1, NULL, 3])", "3"},
      {"SELECT ARRAY_REVERSE([])", "ARRAY<INT64>[]"},
      {"SELECT ARRAY_REVERSE([NULL, 1])", "ARRAY<INT64>[1, NULL]"},
      {"SELECT [1, 2] = [1, 2]", "1"},
      {"SELECT [1] = [2]", "0"},
      {"SELECT ['a'] = ['a']", "1"},
      {"SELECT ARRAY_CONCAT([1, 2], [3])", "ARRAY<INT64>[1, 2, 3]"},
      {"SELECT ARRAY_FIRST([7, 8])", "7"},
      {"SELECT SPLIT_SUBSTR('a,b,c', ',', 2, 1)", R"sql("b")sql"},
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.sql);
    const auto rows = RunSql(engine_.get(), context_.get(), c.sql);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(Repr(rows[0][0]), c.expected);
  }
}

TEST_F(SqlExpressionMatrixTest, PinnedScalarTableStructJsonCastsAndTemporal) {
  struct Case {
    const char* sql;
    const char* expected;
  };
  const std::vector<Case> cases = {
      // Field access keeps the field's type (INT64), not its JSON text.
      {"SELECT STRUCT(1 AS a, 'x' AS b).a", "1"},
      {"SELECT STRUCT(1 AS a, 'x' AS b).b", R"sql("x")sql"},
      {"SELECT (STRUCT(1 AS a, 2 AS b)).b", "2"},
      // STRUCT is a typed ValueType::kStruct; Repr formats it via AsString().
      {"SELECT STRUCT<INT64>(1)", R"({"f1":1})"},
      {R"(SELECT JSON_EXTRACT('{"a": [1, 2.5, null, "s"]}', '$.a[0]'))",
       R"sql("1")sql"},
      {R"(SELECT JSON_EXTRACT('{"a": [1, 2.5, null, "s"]}', '$.a[1]'))",
       R"sql("2.5")sql"},
      {R"(SELECT JSON_EXTRACT('{"a": [1, 2.5, null, "s"]}', '$.a[2]'))",
       "NULL"},
      {R"(SELECT JSON_EXTRACT('{"a": [1, 2.5, null, "s"]}', '$.a[3]'))",
       R"("\"s\"")"},
      {R"(SELECT JSON_EXTRACT('{"a": {"b": {"c": 1}}}', '$.a.b.c'))",
       R"sql("1")sql"},
      {R"sql(SELECT JSON_EXTRACT('{"a": true}', '$.a'))sql", R"sql("true")sql"},
      {R"sql(SELECT JSON_EXTRACT('{"a": 1.5}', '$.a'))sql", R"sql("1.5")sql"},
      // SQL string decoding removes this single backslash before JSON parsing;
      // the resulting JSON is malformed. Raw SQL strings preserve the escape.
      {R"(SELECT JSON_EXTRACT('{"a": "quote\" inside"}', '$.a'))", "NULL"},
      {R"(SELECT JSON_EXTRACT('"top"', '$'))", R"("\"top\"")"},
      {"SELECT JSON_EXTRACT('123', '$')", R"sql("123")sql"},
      {"SELECT JSON_EXTRACT('null', '$')", "NULL"},
      {R"sql(SELECT JSON_QUERY('{"a": [1]}', '$.a'))sql", R"sql("[1]")sql"},
      {R"sql(SELECT JSON_QUERY_ARRAY('{"a": [1, 2]}', '$.a'))sql",
       R"sql(ARRAY<STRING>["1", "2"])sql"},
      {R"sql(SELECT JSON_VALUE('{"a": null}', '$.a'))sql", "NULL"},
      {R"sql(SELECT JSON_VALUE_ARRAY('["x"]', '$'))sql",
       R"sql(ARRAY<STRING>["x"])sql"},
      {"SELECT JSON_EXTRACT_ARRAY('[[1,2],[3]]', '$')",
       R"sql(ARRAY<STRING>["[1,2]", "[3]"])sql"},
      {"SELECT JSON_EXTRACT_SCALAR('[1, 2]', '$[1]')", R"sql("2")sql"},
      // Quoted bracket and dot forms select the same object member.
      {R"(SELECT JSON_EXTRACT('{"a b": 1}', '$["a b"]'))", R"sql("1")sql"},
      {R"(SELECT JSON_EXTRACT('{"a b": 1}', '$."a b"'))", R"sql("1")sql"},
      {"SELECT JSON_EXTRACT('{\"\xe6\x97\xa5\": 1}', '$.\xe6\x97\xa5')",
       R"sql("1")sql"},  // NOLINT(modernize-raw-string-literal)
      {"SELECT CAST(1 AS INT64)", "1"},
      {"SELECT SAFE_CAST(1 AS INT64)", "1"},
      {"SELECT CAST(1.5 AS INT64)", "2"},
      {"SELECT SAFE_CAST(1.5 AS INT64)", "2"},
      {"SELECT CAST(true AS INT64)", "1"},
      {"SELECT SAFE_CAST(true AS INT64)", "1"},
      {"SELECT CAST('1' AS INT64)", "1"},
      {"SELECT SAFE_CAST('1' AS INT64)", "1"},
      {"SELECT SAFE_CAST('2026-01-02' AS INT64)", "NULL"},
      {"SELECT CAST(NULL AS INT64)", "NULL"},
      {"SELECT SAFE_CAST(NULL AS INT64)", "NULL"},
      {"SELECT SAFE_CAST('x' AS INT64)", "NULL"},
      {"SELECT CAST(1 AS FLOAT64)", "1"},
      {"SELECT SAFE_CAST(1 AS FLOAT64)", "1"},
      {"SELECT CAST(1.5 AS FLOAT64)", "1.5"},
      {"SELECT SAFE_CAST(1.5 AS FLOAT64)", "1.5"},
      {"SELECT CAST(true AS FLOAT64)", "1"},
      {"SELECT SAFE_CAST(true AS FLOAT64)", "1"},
      {"SELECT CAST('1' AS FLOAT64)", "1"},
      {"SELECT SAFE_CAST('1' AS FLOAT64)", "1"},
      {"SELECT SAFE_CAST('2026-01-02' AS FLOAT64)", "NULL"},
      {"SELECT CAST(NULL AS FLOAT64)", "NULL"},
      {"SELECT SAFE_CAST(NULL AS FLOAT64)", "NULL"},
      {"SELECT SAFE_CAST('x' AS FLOAT64)", "NULL"},
      {"SELECT CAST(1 AS BOOL)", "1"},
      {"SELECT SAFE_CAST(1 AS BOOL)", "1"},
      {"SELECT CAST(1.5 AS BOOL)", "1"},
      {"SELECT SAFE_CAST(1.5 AS BOOL)", "1"},
      {"SELECT CAST(true AS BOOL)", "1"},
      {"SELECT SAFE_CAST(true AS BOOL)", "1"},
      {"SELECT CAST('1' AS BOOL)", "1"},
      {"SELECT SAFE_CAST('1' AS BOOL)", "1"},
      {"SELECT SAFE_CAST('2026-01-02' AS BOOL)", "NULL"},
      {"SELECT CAST(NULL AS BOOL)", "NULL"},
      {"SELECT SAFE_CAST(NULL AS BOOL)", "NULL"},
      {"SELECT SAFE_CAST('x' AS BOOL)", "NULL"},
      {"SELECT CAST(1 AS STRING)", R"sql("1")sql"},
      {"SELECT SAFE_CAST(1 AS STRING)", R"sql("1")sql"},
      {"SELECT CAST(1.5 AS STRING)", R"sql("1.5")sql"},
      {"SELECT SAFE_CAST(1.5 AS STRING)", R"sql("1.5")sql"},
      {"SELECT CAST(true AS STRING)", R"sql("true")sql"},
      {"SELECT SAFE_CAST(true AS STRING)", R"sql("true")sql"},
      {"SELECT CAST('1' AS STRING)", R"sql("1")sql"},
      {"SELECT SAFE_CAST('1' AS STRING)", R"sql("1")sql"},
      {"SELECT CAST('2026-01-02' AS STRING)", R"sql("2026-01-02")sql"},
      {"SELECT SAFE_CAST('2026-01-02' AS STRING)", R"sql("2026-01-02")sql"},
      {"SELECT CAST(NULL AS STRING)", "NULL"},
      {"SELECT SAFE_CAST(NULL AS STRING)", "NULL"},
      {"SELECT CAST('x' AS STRING)", R"sql("x")sql"},
      {"SELECT SAFE_CAST('x' AS STRING)", R"sql("x")sql"},
      {"SELECT SAFE_CAST(1 AS BYTES)", "NULL"},
      {"SELECT SAFE_CAST(1.5 AS BYTES)", "NULL"},
      {"SELECT SAFE_CAST(true AS BYTES)", "NULL"},
      {"SELECT CAST('1' AS BYTES)", R"sql(b"1")sql"},
      {"SELECT SAFE_CAST('1' AS BYTES)", R"sql(b"1")sql"},
      {"SELECT CAST('2026-01-02' AS BYTES)", R"sql(b"2026-01-02")sql"},
      {"SELECT SAFE_CAST('2026-01-02' AS BYTES)", R"sql(b"2026-01-02")sql"},
      {"SELECT CAST(NULL AS BYTES)", "NULL"},
      {"SELECT SAFE_CAST(NULL AS BYTES)", "NULL"},
      {"SELECT CAST('x' AS BYTES)", R"sql(b"x")sql"},
      {"SELECT SAFE_CAST('x' AS BYTES)", R"sql(b"x")sql"},
      {"SELECT CAST(1 AS DATE)", "1970-01-02"},
      {"SELECT SAFE_CAST(1 AS DATE)", "1970-01-02"},
      {"SELECT SAFE_CAST(1.5 AS DATE)", "NULL"},
      {"SELECT CAST(true AS DATE)", "1970-01-02"},
      {"SELECT SAFE_CAST(true AS DATE)", "1970-01-02"},
      {"SELECT SAFE_CAST('1' AS DATE)", "NULL"},
      {"SELECT CAST('2026-01-02' AS DATE)", "2026-01-02"},
      {"SELECT SAFE_CAST('2026-01-02' AS DATE)", "2026-01-02"},
      {"SELECT CAST(NULL AS DATE)", "NULL"},
      {"SELECT SAFE_CAST(NULL AS DATE)", "NULL"},
      {"SELECT SAFE_CAST('x' AS DATE)", "NULL"},
      {"SELECT CAST('01' AS INT64)", "1"},
      {"SELECT CAST(3.99 AS INT64)", "4"},
      {"SELECT CAST(-3.99 AS INT64)", "-4"},
      {"SELECT CAST(DATE '2026-01-02' AS STRING)", R"sql("2026-01-02")sql"},
      {"SELECT CAST(DATE '2026-01-02' AS INT64)", "20455"},
      {"SELECT CAST('abc' AS BYTES)", R"sql(b"abc")sql"},
      {"SELECT CAST(b'abc' AS STRING)", R"sql("abc")sql"},
      {"SELECT SAFE_CAST('not-a-date' AS DATE)", "NULL"},
      {"SELECT CAST(TIMESTAMP '2026-01-02 03:04:05+00' AS STRING)",
       R"sql("2026-01-02 03:04:05+00")sql"},
      {"SELECT CAST(DATETIME '2026-01-02T03:04:05' AS STRING)",
       R"sql("2026-01-02T03:04:05")sql"},
      {"SELECT DATE_TRUNC(DATE '2026-05-04', WEEK(MONDAY))", "2026-05-04"},
      {"SELECT DATE_TRUNC(DATE '2026-05-04', WEEK(SUNDAY))", "2026-05-03"},
      {"SELECT DATE_TRUNC(DATE '2026-05-04', WEEK(FRIDAY))", "2026-05-01"},
      {"SELECT DATE_BUCKET(DATE '2026-05-04', INTERVAL 1 MONTH)", "2026-05-01"},
      {"SELECT DATE_BUCKET(DATE '2026-05-04', INTERVAL 2 WEEK)", "2026-04-26"},
      {"SELECT DATE_BUCKET(DATE '2026-05-04', INTERVAL 7 DAY)", "2026-05-03"},
      {"SELECT DATE_BUCKET(DATE '2026-05-04', INTERVAL 1 YEAR)", "2026-01-01"},
      {"SELECT DATE_BUCKET(DATE '2026-05-04', INTERVAL 1 QUARTER)",
       "2026-04-01"},
      {"SELECT DATETIME_TRUNC(DATETIME '2026-05-04T03:04:05', SECOND)",
       R"sql("2026-05-04 03:04:05")sql"},
      {"SELECT DATETIME_TRUNC(DATETIME '2026-05-04T03:04:05', MILLISECOND)",
       R"sql("2026-05-04 03:04:05")sql"},
      {"SELECT DATETIME_TRUNC(DATETIME '2026-05-04T03:04:05', MICROSECOND)",
       R"sql("2026-05-04 03:04:05")sql"},
      {"SELECT TIMESTAMP_TRUNC(TIMESTAMP '2026-05-04 03:04:05+00', MINUTE)",
       R"sql("2026-05-04 03:04:00+00")sql"},
      {"SELECT TIMESTAMP_TRUNC(TIMESTAMP '2026-05-04 03:04:05+00', DAY)",
       R"sql("2026-05-04 00:00:00+00")sql"},
      {"SELECT TIMESTAMP_TRUNC(TIMESTAMP '2026-05-04 03:04:05+00', SECOND)",
       R"sql("2026-05-04 03:04:05+00")sql"},
      {"SELECT TIMESTAMP(TIMESTAMP '2026-01-02 03:04:05+00', '+05:30')",
       R"sql("2026-01-02 03:04:05+00")sql"},
      {"SELECT TIMESTAMP(TIMESTAMP '2026-01-02 03:04:05+00', '-08')",
       R"sql("2026-01-02 03:04:05+00")sql"},
      {"SELECT TIMESTAMP(TIMESTAMP '2026-01-02 03:04:05+00', 'UTC')",
       R"sql("2026-01-02 03:04:05+00")sql"},
      {"SELECT TIMESTAMP(DATETIME '2026-01-02T03:04:05', '+05:30')",
       R"sql("2026-01-01 21:34:05+00")sql"},
      {"SELECT TIMESTAMP('2026-01-02 03:04:05', '+09:00')",
       R"sql("2026-01-01 18:04:05+00")sql"},
      {"SELECT EXTRACT(HOUR FROM DATETIME '2026-01-02T03:04:05' AT TIME ZONE "
       "'UTC')",
       "3"},
      {"SELECT DATETIME(TIMESTAMP '2026-01-02 03:04:05+00', 'UTC')",
       R"sql("2026-01-02 03:04:05")sql"},
      {"SELECT LAST_DAY(DATE '2026-05-05', MONTH)", "2026-05-31"},
      {"SELECT LAST_DAY(DATE '2026-02-05', ISOYEAR)", "2027-01-03"},
      // The 4th TIME() argument is nanoseconds.
      {"SELECT TIME(3, 4, 5, 123456)", R"sql("03:04:05.000123456")sql"},
      {"SELECT REGEXP_CONTAINS(NULL, 'a')", "NULL"},
      {"SELECT REGEXP_EXTRACT('abc', 'b')", R"sql("b")sql"},
      {"SELECT REGEXP_REPLACE(NULL, 'a', 'b')", "NULL"},
      {"SELECT REGEXP_EXTRACT('abc123def', '[0-9]+', 1)", R"sql("123")sql"},
      {"SELECT REGEXP_INSTR('abc', 'b', 1, 1, 1)", "3"},
      {"SELECT INITCAP('\xc2\xa1hola mundo')",  // NOLINT(modernize-raw-string-literal)
       "\"\xc2\xa1Hola Mundo\""},  // NOLINT(modernize-raw-string-literal)
      {"SELECT CONCAT('x', 1, 2.5, true, NULL)", "NULL"},
      {"SELECT 'a' < 'b'", "1"},
      {"SELECT 'B' < 'a'", "1"},
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.sql);
    const auto rows = RunSql(engine_.get(), context_.get(), c.sql);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(Repr(rows[0][0]), c.expected);
  }
  // A field the STRUCT does not have is an error (GoogleSQL: "Field name z
  // does not exist"), not a silent NULL.
  EXPECT_THROW(RunSql(engine_.get(), context_.get(), "SELECT STRUCT(1 AS a).z"),
               std::exception);
}

// Literal NULL arithmetic/NOT rejection follows the pinned GoogleSQL corpus
// (arithmetic_functions.test: arithmetic_functions_3; logical_functions.test:
// logical_not_null). Typed NULLs still propagate at runtime; see SQL audit
// tests. Pinned failures: the statement must raise through the SQL boundary.
TEST_F(SqlExpressionMatrixTest, ErrorTable) {
  const std::vector<std::string> cases = {
      "SELECT TIMESTAMP(TIMESTAMP '2026-01-02 03:04:05+00', '0530')",
      "SELECT 1 + 'a'",
      "SELECT 1 + NULL",

      "SELECT 1.5 + 'a'",
      "SELECT 1.5 + NULL",
      "SELECT 1.5 + DATE '2026-01-02'",
      "SELECT 'a' + 1",
      "SELECT 'a' + 1.5",
      "SELECT 'a' + true",
      "SELECT 'a' + NULL",
      "SELECT 'a' + DATE '2026-01-02'",
      "SELECT true + 'a'",
      "SELECT true + NULL",

      "SELECT NULL + 1",
      "SELECT NULL + 1.5",
      "SELECT NULL + 'a'",
      "SELECT NULL + true",
      "SELECT NULL + NULL",
      "SELECT NULL + DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' + 1.5",
      "SELECT DATE '2026-01-02' + 'a'",
      "SELECT DATE '2026-01-02' + NULL",
      "SELECT DATE '2026-01-02' + DATE '2026-01-02'",
      "SELECT 1 - 'a'",
      "SELECT 1 - NULL",
      "SELECT 1 - DATE '2026-01-02'",
      "SELECT 1.5 - 'a'",
      "SELECT 1.5 - NULL",
      "SELECT 1.5 - DATE '2026-01-02'",
      "SELECT 'a' - 1",
      "SELECT 'a' - 1.5",
      "SELECT 'a' - 'a'",
      "SELECT 'a' - true",
      "SELECT 'a' - NULL",
      "SELECT 'a' - DATE '2026-01-02'",
      "SELECT true - 'a'",
      "SELECT true - NULL",
      "SELECT true - DATE '2026-01-02'",
      "SELECT NULL - 1",
      "SELECT NULL - 1.5",
      "SELECT NULL - 'a'",
      "SELECT NULL - true",
      "SELECT NULL - NULL",
      "SELECT NULL - DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' - 1.5",
      "SELECT DATE '2026-01-02' - 'a'",
      "SELECT DATE '2026-01-02' - NULL",
      "SELECT 1 * 'a'",
      "SELECT 1 * NULL",
      "SELECT 1 * DATE '2026-01-02'",
      "SELECT 1.5 * 'a'",
      "SELECT 1.5 * NULL",
      "SELECT 1.5 * DATE '2026-01-02'",
      "SELECT 'a' * 1",
      "SELECT 'a' * 1.5",
      "SELECT 'a' * 'a'",
      "SELECT 'a' * true",
      "SELECT 'a' * NULL",
      "SELECT 'a' * DATE '2026-01-02'",
      "SELECT true * 'a'",
      "SELECT true * NULL",
      "SELECT true * DATE '2026-01-02'",
      "SELECT NULL * 1",
      "SELECT NULL * 1.5",
      "SELECT NULL * 'a'",
      "SELECT NULL * true",
      "SELECT NULL * NULL",
      "SELECT NULL * DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' * 1",
      "SELECT DATE '2026-01-02' * 1.5",
      "SELECT DATE '2026-01-02' * 'a'",
      "SELECT DATE '2026-01-02' * true",
      "SELECT DATE '2026-01-02' * NULL",
      "SELECT DATE '2026-01-02' * DATE '2026-01-02'",
      "SELECT 1 / 'a'",
      "SELECT 1 / NULL",
      "SELECT 1 / DATE '2026-01-02'",
      "SELECT 1.5 / 'a'",
      "SELECT 1.5 / NULL",
      "SELECT 1.5 / DATE '2026-01-02'",
      "SELECT 'a' / 1",
      "SELECT 'a' / 1.5",
      "SELECT 'a' / 'a'",
      "SELECT 'a' / true",
      "SELECT 'a' / NULL",
      "SELECT 'a' / DATE '2026-01-02'",
      "SELECT true / 'a'",
      "SELECT true / NULL",
      "SELECT true / DATE '2026-01-02'",
      "SELECT NULL / 1",
      "SELECT NULL / 1.5",
      "SELECT NULL / 'a'",
      "SELECT NULL / true",
      "SELECT NULL / NULL",
      "SELECT NULL / DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' / 1",
      "SELECT DATE '2026-01-02' / 1.5",
      "SELECT DATE '2026-01-02' / 'a'",
      "SELECT DATE '2026-01-02' / true",
      "SELECT DATE '2026-01-02' / NULL",
      "SELECT DATE '2026-01-02' / DATE '2026-01-02'",
      "SELECT 1 % 1",
      "SELECT 1 % 1.5",
      "SELECT 1 % 'a'",
      "SELECT 1 % true",
      "SELECT 1 % NULL",
      "SELECT 1 % DATE '2026-01-02'",
      "SELECT 1.5 % 1",
      "SELECT 1.5 % 1.5",
      "SELECT 1.5 % 'a'",
      "SELECT 1.5 % true",
      "SELECT 1.5 % NULL",
      "SELECT 1.5 % DATE '2026-01-02'",
      "SELECT 'a' % 1",
      "SELECT 'a' % 1.5",
      "SELECT 'a' % 'a'",
      "SELECT 'a' % true",
      "SELECT 'a' % NULL",
      "SELECT 'a' % DATE '2026-01-02'",
      "SELECT true % 1",
      "SELECT true % 1.5",
      "SELECT true % 'a'",
      "SELECT true % true",
      "SELECT true % NULL",
      "SELECT true % DATE '2026-01-02'",
      "SELECT NULL % 1",
      "SELECT NULL % 1.5",
      "SELECT NULL % 'a'",
      "SELECT NULL % true",
      "SELECT NULL % NULL",
      "SELECT NULL % DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' % 1",
      "SELECT DATE '2026-01-02' % 1.5",
      "SELECT DATE '2026-01-02' % 'a'",
      "SELECT DATE '2026-01-02' % true",
      "SELECT DATE '2026-01-02' % NULL",
      "SELECT DATE '2026-01-02' % DATE '2026-01-02'",
      "SELECT 1 = 'a'",
      "SELECT 1 = DATE '2026-01-02'",
      "SELECT 1.5 = 'a'",
      "SELECT 1.5 = DATE '2026-01-02'",
      "SELECT 'a' = 1",
      "SELECT 'a' = 1.5",
      "SELECT 'a' = true",
      "SELECT 'a' = DATE '2026-01-02'",
      "SELECT true = 'a'",
      "SELECT true = DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' = 1",
      "SELECT DATE '2026-01-02' = 1.5",
      "SELECT DATE '2026-01-02' = 'a'",
      "SELECT DATE '2026-01-02' = true",
      "SELECT 1 != 'a'",
      "SELECT 1 != DATE '2026-01-02'",
      "SELECT 1.5 != 'a'",
      "SELECT 1.5 != DATE '2026-01-02'",
      "SELECT 'a' != 1",
      "SELECT 'a' != 1.5",
      "SELECT 'a' != true",
      "SELECT 'a' != DATE '2026-01-02'",
      "SELECT true != 'a'",
      "SELECT true != DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' != 1",
      "SELECT DATE '2026-01-02' != 1.5",
      "SELECT DATE '2026-01-02' != 'a'",
      "SELECT DATE '2026-01-02' != true",
      "SELECT 1 <> 'a'",
      "SELECT 1 <> DATE '2026-01-02'",
      "SELECT 1.5 <> 'a'",
      "SELECT 1.5 <> DATE '2026-01-02'",
      "SELECT 'a' <> 1",
      "SELECT 'a' <> 1.5",
      "SELECT 'a' <> true",
      "SELECT 'a' <> DATE '2026-01-02'",
      "SELECT true <> 'a'",
      "SELECT true <> DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' <> 1",
      "SELECT DATE '2026-01-02' <> 1.5",
      "SELECT DATE '2026-01-02' <> 'a'",
      "SELECT DATE '2026-01-02' <> true",
      "SELECT 1 < 'a'",
      "SELECT 1 < DATE '2026-01-02'",
      "SELECT 1.5 < 'a'",
      "SELECT 1.5 < DATE '2026-01-02'",
      "SELECT 'a' < 1",
      "SELECT 'a' < 1.5",
      "SELECT 'a' < true",
      "SELECT 'a' < DATE '2026-01-02'",
      "SELECT true < 'a'",
      "SELECT true < DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' < 1",
      "SELECT DATE '2026-01-02' < 1.5",
      "SELECT DATE '2026-01-02' < 'a'",
      "SELECT DATE '2026-01-02' < true",
      "SELECT 1 <= 'a'",
      "SELECT 1 <= DATE '2026-01-02'",
      "SELECT 1.5 <= 'a'",
      "SELECT 1.5 <= DATE '2026-01-02'",
      "SELECT 'a' <= 1",
      "SELECT 'a' <= 1.5",
      "SELECT 'a' <= true",
      "SELECT 'a' <= DATE '2026-01-02'",
      "SELECT true <= 'a'",
      "SELECT true <= DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' <= 1",
      "SELECT DATE '2026-01-02' <= 1.5",
      "SELECT DATE '2026-01-02' <= 'a'",
      "SELECT DATE '2026-01-02' <= true",
      "SELECT 1 > 'a'",
      "SELECT 1 > DATE '2026-01-02'",
      "SELECT 1.5 > 'a'",
      "SELECT 1.5 > DATE '2026-01-02'",
      "SELECT 'a' > 1",
      "SELECT 'a' > 1.5",
      "SELECT 'a' > true",
      "SELECT 'a' > DATE '2026-01-02'",
      "SELECT true > 'a'",
      "SELECT true > DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' > 1",
      "SELECT DATE '2026-01-02' > 1.5",
      "SELECT DATE '2026-01-02' > 'a'",
      "SELECT DATE '2026-01-02' > true",
      "SELECT 1 >= 'a'",
      "SELECT 1 >= DATE '2026-01-02'",
      "SELECT 1.5 >= 'a'",
      "SELECT 1.5 >= DATE '2026-01-02'",
      "SELECT 'a' >= 1",
      "SELECT 'a' >= 1.5",
      "SELECT 'a' >= true",
      "SELECT 'a' >= DATE '2026-01-02'",
      "SELECT true >= 'a'",
      "SELECT true >= DATE '2026-01-02'",
      "SELECT DATE '2026-01-02' >= 1",
      "SELECT DATE '2026-01-02' >= 1.5",
      "SELECT DATE '2026-01-02' >= 'a'",
      "SELECT DATE '2026-01-02' >= true",
      "SELECT NOT NULL",
      "SELECT [1, 2, 3][1]",
      "SELECT [1, 2, 3][3]",
      "SELECT [1, 2, 3][0]",
      "SELECT [1, 2, 3][4]",
      "SELECT [1, 2, 3][-1]",
      "SELECT [1, 2, 3][OFFSET(3)]",
      "SELECT [1, 2, 3][1:2]",
      "SELECT [1, 2, 3][1:]",
      "SELECT [1, 2, 3][:2]",
      "SELECT [1, 2, 3][:-1]",
      "SELECT [1, 2, 3][-2:]",
      "SELECT [1, 2, 3][5:8]",
      "SELECT [][1]",
      "SELECT ARRAY([1, 2])",
      "SELECT CAST('2026-01-02' AS INT64)",
      "SELECT CAST('x' AS INT64)",
      "SELECT CAST('2026-01-02' AS FLOAT64)",
      "SELECT CAST('x' AS FLOAT64)",
      "SELECT CAST('2026-01-02' AS BOOL)",
      "SELECT CAST('x' AS BOOL)",
      "SELECT CAST(1 AS BYTES)",
      "SELECT CAST(1.5 AS BYTES)",
      "SELECT CAST(true AS BYTES)",
      "SELECT CAST(1.5 AS DATE)",
      "SELECT CAST('1' AS DATE)",
      "SELECT CAST('x' AS DATE)",
      "SELECT TIME_TRUNC(TIME 03:04:05, HOUR)",
  };
  for (const auto& sql : cases) {
    SCOPED_TRACE(sql);
    EXPECT_THROW(
        { RunSql(engine_.get(), context_.get(), sql); }, std::exception);
  }
}

// Mixed BOOL/numeric arithmetic smoke-sweep: each form is exercised for
// "does not raise", but neither result values nor types are pinned. It does
// not claim GoogleSQL conformance or freeze the coercion as a SQL contract.
TEST_F(SqlExpressionMatrixTest, DeviationSweep) {
  const std::vector<std::string> cases = {
      "SELECT 1 + true",   "SELECT 1.5 + true",  "SELECT true + 1",
      "SELECT true + 1.5", "SELECT true + true", "SELECT 1 - true",
      "SELECT true - 1",   "SELECT 1 * true",    "SELECT true * 1",
      "SELECT 1 / true",   "SELECT true / 1",
  };
  for (const auto& sql : cases) {
    SCOPED_TRACE(sql);
    EXPECT_NO_THROW({ RunSql(engine_.get(), context_.get(), sql); });
  }
}

TEST_F(SqlExpressionMatrixTest, StructVolatileFieldIsDrawnPerRow) {
  // STRUCT() fields that evaluate at visit time must not fold a volatile draw:
  // doing so freezes one RAND() value for every row (and every replay).
  RunSql(engine_.get(), context_.get(), "CREATE TABLE volatile_rows(k INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO volatile_rows VALUES (1), (2), (3), (4), (5), (6);");
  const std::string sql =
      "SELECT STRUCT(RAND() AS r).r AS b FROM volatile_rows;";

  // Deterministically verify at AST-visit level that RAND() was not folded
  // into a single constant literal.
  const GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  ASSERT_TRUE(visited.HasValue());
  const auto* select =
      dynamic_cast<const SelectStatement*>(visited.Value().get());
  ASSERT_NE(select, nullptr);
  ASSERT_EQ(select->SelectList().size(), 1U);
  ASSERT_NE(select->SelectList()[0].expression, nullptr);
  EXPECT_NE(select->SelectList()[0].expression->Type(),
            TypeTag::kConstantValue);
  std::string expr_lower = select->SelectList()[0].expression->ToString();
  for (char& ch : expr_lower) {
    ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
  }
  EXPECT_NE(expr_lower.find("rand("), std::string::npos) << expr_lower;

  std::set<double> distinct_draws;
  for (int run = 0; run < 2; ++run) {
    const auto rows = RunSql(engine_.get(), context_.get(), sql);
    ASSERT_EQ(rows.size(), 6U);
    for (const auto& row : rows) {
      EXPECT_TRUE(row[0].type == ValueType::kDouble);
      distinct_draws.insert(row[0].value.double_value);
    }
  }
  EXPECT_GT(distinct_draws.size(), 1U);
}

}  // namespace tinylamb
