/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <exception>
#include <latch>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/executor_base.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_template.hpp"
#include "table/table.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {
// Executes one statement and returns the materialized rows.  A prepare or
// execution failure surfaces as a runtime_error carrying the diagnostic.
std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  StatusOr<Executor> prepared = engine->Prepare(*ctx, sql);
  if (!prepared.HasValue()) {
    throw std::runtime_error(engine->LastError());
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
}  // namespace

class SqlUdfTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ = Database::Create("sql_udf_test-" + RandomString()).MoveValue();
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

TEST_F(SqlUdfTest, NullaryScalarFunction) {
  EXPECT_NO_THROW(RunSql(engine_.get(), context_.get(),
                         "CREATE TEMP FUNCTION UdfThousand() AS ( 1000 )"));
  const auto rows =
      RunSql(engine_.get(), context_.get(), "SELECT UdfThousand() + 1");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1001}));
}

TEST_F(SqlUdfTest, DatePartNamedUdfTakesPrecedenceOverAlias) {
  const auto builtin =
      RunSql(engine_.get(), context_.get(), "SELECT DAY(DATE '2026-01-05')");
  ASSERT_EQ(builtin.size(), 1U);
  EXPECT_EQ(builtin[0][0], Value(int64_t{5}));
  EXPECT_NO_THROW(RunSql(engine_.get(), context_.get(),
                         "CREATE TEMP FUNCTION day(x INT64) AS (x + 1)"));
  const auto udf = RunSql(engine_.get(), context_.get(), "SELECT day(1)");
  ASSERT_EQ(udf.size(), 1U);
  EXPECT_EQ(udf[0][0], Value(int64_t{2}));
  EXPECT_THROW(RunSql(engine_.get(), context_.get(), "SELECT day(1, 2)"),
               std::runtime_error);
}

TEST_F(SqlUdfTest, TypedParameterAndArgumentsEvaluatedOncePerRow) {
  EXPECT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TEMP FUNCTION UdfDoubleX(v INT64) AS ( v * 2 )"));
  // Column arguments rebind per row.
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT UdfDoubleX(a) FROM UNNEST([1, 2, 3]) AS a");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{2}));
  EXPECT_EQ(rows[2][0], Value(int64_t{6}));
}

TEST_F(SqlUdfTest, DefaultParameterValueUsedWhenOmitted) {
  EXPECT_NO_THROW(RunSql(
      engine_.get(), context_.get(),
      "CREATE TEMP FUNCTION UdfWithDefault(x INT64 DEFAULT 7) AS ( x + 1 )"));
  const auto omitted =
      RunSql(engine_.get(), context_.get(), "SELECT UdfWithDefault()");
  ASSERT_EQ(omitted.size(), 1U);
  EXPECT_EQ(omitted[0][0], Value(int64_t{8}));
  const auto supplied =
      RunSql(engine_.get(), context_.get(), "SELECT UdfWithDefault(10)");
  ASSERT_EQ(supplied.size(), 1U);
  EXPECT_EQ(supplied[0][0], Value(int64_t{11}));
}

TEST_F(SqlUdfTest, WrongArityIsRejected) {
  EXPECT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TEMP FUNCTION UdfUnaryOnly(a INT64) AS ( a )"));
  bool threw = false;
  try {
    RunSql(engine_.get(), context_.get(), "SELECT UdfUnaryOnly()");
  } catch (const std::exception&) {
    threw = true;
  }
  EXPECT_TRUE(threw);
}

TEST_F(SqlUdfTest, ScalarCallingScalarFunction) {
  EXPECT_NO_THROW(RunSql(engine_.get(), context_.get(),
                         "CREATE TEMP FUNCTION UdfBase() AS ( 5 )"));
  EXPECT_NO_THROW(RunSql(
      engine_.get(), context_.get(),
      "CREATE TEMP FUNCTION UdfTimesBase(v INT64) AS ( v * UdfBase() )"));
  const auto rows =
      RunSql(engine_.get(), context_.get(), "SELECT UdfTimesBase(4)");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{20}));
}

TEST_F(SqlUdfTest, CorrelatedSubqueryBodySeesParameter) {
  EXPECT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TEMP FUNCTION UdfIdentityCorrelated(v STRING) AS "
             "( (SELECT v) )"));
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT UdfIdentityCorrelated('z') UNION ALL SELECT "
                           "UdfIdentityCorrelated('y')");
  ASSERT_EQ(rows.size(), 2U);
  std::vector<Value> seen;
  seen.reserve(rows.size());
  for (const Row& row : rows) {
    seen.push_back(row[0]);
  }
  std::sort(seen.begin(), seen.end());
  EXPECT_EQ(seen, (std::vector<Value>{Value("y"), Value("z")}));
}

TEST_F(SqlUdfTest, TemplatedParameterAcceptsAnyType) {
  EXPECT_NO_THROW(RunSql(engine_.get(), context_.get(),
                         "CREATE TEMP FUNCTION UdfIsNullT(v ANY TYPE) AS "
                         "( v IS NULL )"));
  const auto null_case =
      RunSql(engine_.get(), context_.get(), "SELECT UdfIsNullT(NULL)");
  ASSERT_EQ(null_case.size(), 1U);
  EXPECT_EQ(null_case[0][0], Value(int64_t{1}));
  const auto non_null =
      RunSql(engine_.get(), context_.get(), "SELECT UdfIsNullT(3)");
  ASSERT_EQ(non_null.size(), 1U);
  EXPECT_EQ(non_null[0][0], Value(int64_t{0}));
}

TEST_F(SqlUdfTest, AggregateFunctionSplicesIntoQuery) {
  EXPECT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TEMP AGGREGATE FUNCTION UdaSumPlusOne(v INT64) AS "
             "( SUM(v) + 1 )"));
  const auto rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT UdaSumPlusOne(a) FROM UNNEST([1, 2, 3]) AS a");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{7}));
}

TEST_F(SqlUdfTest, AggregateFunctionRespectsGrouping) {
  EXPECT_NO_THROW(RunSql(engine_.get(), context_.get(),
                         "CREATE TEMP AGGREGATE FUNCTION UdaCountAll() AS "
                         "( COUNT(*) )"));
  const auto rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT k, UdaCountAll() FROM "
      "(SELECT 1 AS k UNION ALL SELECT 1 UNION ALL SELECT 2) GROUP BY k");
  ASSERT_EQ(rows.size(), 2U);
  // The aggregate must respect the GROUP BY key: k=1 has two rows, k=2 one.
  std::vector<std::pair<int64_t, int64_t>> observed;
  observed.reserve(rows.size());
  for (const Row& row : rows) {
    observed.emplace_back(row[0].value.int_value, row[1].value.int_value);
  }
  std::sort(observed.begin(), observed.end());
  EXPECT_EQ(observed,
            (std::vector<std::pair<int64_t, int64_t>>{{1, 2}, {2, 1}}));
}

TEST_F(SqlUdfTest, RecursiveDefinitionFailsInsteadOfHanging) {
  EXPECT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TEMP FUNCTION UdfLoop(x INT64) AS ( UdfLoop(x) )"));
  bool threw = false;
  try {
    RunSql(engine_.get(), context_.get(), "SELECT UdfLoop(1)");
  } catch (const std::exception&) {
    threw = true;
  }
  EXPECT_TRUE(threw);
}

TEST_F(SqlUdfTest, CreateTableFunctionStatementPrepares) {
  EXPECT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TABLE FUNCTION UdfTvf(x INT64) RETURNS TABLE<a "
             "INT64> AS ( SELECT x AS a )"));
  // The TVF must actually be registered and callable.
  const auto rows =
      RunSql(engine_.get(), context_.get(), "SELECT * FROM UdfTvf(7)");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{7}));
}

TEST_F(SqlUdfTest, TempViewResolvesThroughFromClause) {
  EXPECT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TEMP VIEW UdfTestView AS SELECT 41 AS answer"));
  const auto rows =
      RunSql(engine_.get(), context_.get(), "SELECT * FROM UdfTestView");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{41}));
}

TEST_F(SqlUdfTest, TempViewJoinKeepsJoinTypeAndCondition) {
  // The view expansion once dropped join_type/join_condition, degrading
  // `t JOIN v ON ...` to an unconditional CROSS JOIN.
  EXPECT_NO_THROW(RunSql(engine_.get(), context_.get(),
                         "CREATE TEMP VIEW UdfJoinView AS "
                         "SELECT 1 AS a UNION ALL SELECT 2 AS a"));
  const auto inner = RunSql(engine_.get(), context_.get(),
                            "SELECT t.a, v.a FROM (SELECT 1 AS a) AS t "
                            "JOIN UdfJoinView AS v ON t.a = v.a");
  ASSERT_EQ(inner.size(), 1U);
  EXPECT_EQ(inner[0][0], Value(int64_t{1}));
  EXPECT_EQ(inner[0][1], Value(int64_t{1}));

  // LEFT JOIN must keep producing NULLs for unmatched left rows rather than
  // collapsing to a cross product.
  const auto left = RunSql(engine_.get(), context_.get(),
                           "SELECT t.a, v.a FROM (SELECT 1 AS a UNION ALL "
                           "SELECT 9 AS a) AS t "
                           "LEFT JOIN UdfJoinView AS v ON t.a = v.a "
                           "ORDER BY t.a");
  ASSERT_EQ(left.size(), 2U);
  EXPECT_EQ(left[0][0], Value(int64_t{1}));
  EXPECT_EQ(left[0][1], Value(int64_t{1}));
  EXPECT_EQ(left[1][0], Value(int64_t{9}));
  EXPECT_TRUE(left[1][1].IsNull());
}

TEST_F(SqlUdfTest, TempViewBodyExpandsUdfCalls) {
  EXPECT_NO_THROW(RunSql(engine_.get(), context_.get(),
                         "CREATE TEMP FUNCTION UdfTwo() AS ( 2 )"));
  EXPECT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TEMP VIEW UdfTwoView AS SELECT UdfTwo() + 40 AS n"));
  const auto rows =
      RunSql(engine_.get(), context_.get(), "SELECT * FROM UdfTwoView");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{42}));
}

TEST_F(SqlUdfTest, RedefinitionReplacesPreviousBody) {
  EXPECT_NO_THROW(RunSql(engine_.get(), context_.get(),
                         "CREATE TEMP FUNCTION UdfVersioned() AS ( 1 )"));
  const auto first =
      RunSql(engine_.get(), context_.get(), "SELECT UdfVersioned()");
  ASSERT_EQ(first.size(), 1U);
  EXPECT_EQ(first[0][0], Value(int64_t{1}));
  EXPECT_NO_THROW(RunSql(engine_.get(), context_.get(),
                         "CREATE TEMP FUNCTION UdfVersioned() AS ( 2 )"));
  const auto second =
      RunSql(engine_.get(), context_.get(), "SELECT UdfVersioned()");
  ASSERT_EQ(second.size(), 1U);
  EXPECT_EQ(second[0][0], Value(int64_t{2}));
}

TEST_F(SqlUdfTest, StructConstructorInsideFunctionBindsParameter) {
  EXPECT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TEMP FUNCTION UdfPair(a ANY STRING) AS ( (a, a) )"));
  const auto rows =
      RunSql(engine_.get(), context_.get(), "SELECT UdfPair(\"A\")");
  ASSERT_EQ(rows.size(), 1U);
  ASSERT_EQ(rows[0][0].type, ValueType::kStruct);
  const std::string text = rows[0][0].AsString();
  EXPECT_NE(text.find("\"f1\":\"A\""), std::string::npos);
  EXPECT_NE(text.find("\"f2\":\"A\""), std::string::npos);
}

TEST_F(SqlUdfTest, UndefinedFunctionStillFails) {
  bool threw = false;
  try {
    RunSql(engine_.get(), context_.get(), "SELECT UdfNeverDefined()");
  } catch (const std::exception&) {
    threw = true;
  }
  EXPECT_TRUE(threw);
}

// ---------------------------------------------------------------------------
// Window functions through the SQL surface: ranking, offsets, frames, and
// the aggregate-over-frame family.
// ---------------------------------------------------------------------------

class WindowSqlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ = Database::Create("window_sql-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE w (g INT64, k INT64, v INT64, s VARCHAR(10));");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO w VALUES (1, 1, 10, 'a'), (1, 1, 20, 'b'), "
           "(1, 2, 30, 'c'), (1, 4, 40, 'd'), (2, 5, 50, 'e');");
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

TEST_F(WindowSqlTest, RankingFamilyMatchesPeerGroups) {
  const auto rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT ROW_NUMBER() OVER (PARTITION BY g ORDER BY k), "
             "RANK() OVER (PARTITION BY g ORDER BY k), "
             "DENSE_RANK() OVER (PARTITION BY g ORDER BY k), "
             "PERCENT_RANK() OVER (PARTITION BY g ORDER BY k), "
             "CUME_DIST() OVER (PARTITION BY g ORDER BY k) "
             "FROM w ORDER BY g, k, v;");
  ASSERT_EQ(rows.size(), 5U);
  // g=1 has a peer group on k=1: ranks 1,1,3,4; dense 1,1,2,3.
  EXPECT_EQ(rows[0],
            (Row({Value(1), Value(1), Value(1), Value(0.0), Value(0.5)})));
  EXPECT_EQ(rows[1],
            (Row({Value(2), Value(1), Value(1), Value(0.0), Value(0.5)})));
  EXPECT_EQ(rows[2][2], Value(2));
  EXPECT_DOUBLE_EQ(rows[2][3].value.double_value, 2.0 / 3.0);
  EXPECT_DOUBLE_EQ(rows[2][4].value.double_value, 0.75);
  EXPECT_EQ(rows[3],
            (Row({Value(4), Value(4), Value(3), Value(1.0), Value(1.0)})));
  // Single-row partition: percent_rank denominator collapses to 1.
  EXPECT_EQ(rows[4],
            (Row({Value(1), Value(1), Value(1), Value(0.0), Value(1.0)})));
}

// Regression for the hashed partition grouping: the rows of one group must be
// collected wherever they sit in the input. 400 rows over 50 groups, laid out
// so no group's rows are contiguous, and every row of a group must see the
// whole group (a grouping that keyed on adjacency, or that let a hash
// collision merge two groups, would report a short frame here).
TEST_F(WindowSqlTest, InterleavedPartitionsKeepTheirOwnFrames) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE wide (g INT64, v INT64);");
  std::string insert = "INSERT INTO wide VALUES ";
  insert.reserve(400);
  for (int i = 0; i < 400; ++i) {
    if (i != 0) {
      insert += ", ";
    }
    insert += "(" + std::to_string(i % 50) + ", " + std::to_string(i) + ")";
  }
  insert += ";";
  RunSql(engine_.get(), context_.get(), insert);

  const auto rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT g, COUNT(*) OVER (PARTITION BY g), SUM(v) OVER (PARTITION BY g), "
      "ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) FROM wide "
      "ORDER BY g, v;");
  ASSERT_EQ(rows.size(), 400U);
  // ORDER BY g, v: row i is the (i%8)-th member of group i/8, and group g
  // holds v = g + 50*j for j in [0, 8), so sum = 8g + 50*(0+..+7).
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto g = static_cast<int64_t>(i / 8);
    const auto member = static_cast<int64_t>(i % 8);
    EXPECT_EQ(rows[i][0], Value(g)) << "row " << i;
    EXPECT_EQ(rows[i][1], Value(int64_t{8})) << "row " << i;
    EXPECT_EQ(rows[i][2], Value((8 * g) + 1400)) << "row " << i;
    EXPECT_EQ(rows[i][3], Value(member + 1)) << "row " << i;
  }
}

// A PARTITION BY key follows SQL equality, not value identity.  Every NULL
// forms one partition even though NULL = NULL is unknown, and every NaN forms
// one peer group.  The hash has to canonicalize both the same way the equality
// does, or the table would split a group that belongs together.
TEST_F(WindowSqlTest, NullAndNanPartitionKeysEachFormOneGroup) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE wn (g INT64, f FLOAT64, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO wn VALUES (NULL, 1.5, 1), (NULL, CAST('NaN' AS FLOAT64), "
         "2), (7, 1.5, 4), (NULL, CAST('NaN' AS FLOAT64), 8);");
  const auto rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT COUNT(*) OVER (PARTITION BY g), SUM(v) OVER (PARTITION BY g), "
      "COUNT(*) OVER (PARTITION BY f), SUM(v) OVER (PARTITION BY f) "
      "FROM wn ORDER BY v;");
  ASSERT_EQ(rows.size(), 4U);
  // v order is 1, 2, 4, 8. Three rows share the NULL g partition (v sum 11)
  // and the single g=7 row is alone; the NaN f partition is {v=2, v=8}.
  EXPECT_EQ(rows[0], (Row({Value(3), Value(11), Value(2), Value(5)})));
  EXPECT_EQ(rows[1], (Row({Value(3), Value(11), Value(2), Value(10)})));
  EXPECT_EQ(rows[2], (Row({Value(1), Value(4), Value(2), Value(5)})));
  EXPECT_EQ(rows[3], (Row({Value(3), Value(11), Value(2), Value(10)})));
}

// Regression: the window accumulator's DOUBLE path returned the bare total
// for AVG (TPC-DS q89 exposed it), so AVG(v) OVER (...) answered SUM(v).
TEST_F(WindowSqlTest, AvgOverPartitionDividesByCount) {
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT g, v, AVG(v) OVER (PARTITION BY g) "
                           "FROM w ORDER BY g, k, v;");
  ASSERT_EQ(rows.size(), 5U);
  EXPECT_EQ(rows[0], (Row({Value(1), Value(10), Value(25.0)})));
  EXPECT_EQ(rows[4], (Row({Value(2), Value(50), Value(50.0)})));
}

// Regression: the frame SUM/AVG arms treated UINT64 cells as raw signed
// int64, so SUM(u) OVER () wrapped UINT64_MAX to -1 while SUM(u) over the
// same rows answered 18446744073709551615 with the UINT64 tag. The frame
// arms must mirror AggregateAccumulator: exact Int128 accumulation bounded
// to the uint64 range, a UINT64-tagged result, and tag-respecting AVG casts.
TEST_F(WindowSqlTest, UnsignedSumOverFrameMatchesGroupedSum) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE wmax (v UINT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO wmax VALUES (18446744073709551615);");
  const Value umax = Value(int64_t{-1}).WithUnsigned();
  const auto win_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT SUM(v) OVER (), AVG(v) OVER () FROM wmax;");
  ASSERT_EQ(win_rows.size(), 1U);
  EXPECT_EQ(win_rows[0][0], umax);
  EXPECT_DOUBLE_EQ(win_rows[0][1].value.double_value,
                   static_cast<double>(18446744073709551615ULL));
  const auto agg_rows =
      RunSql(engine_.get(), context_.get(), "SELECT SUM(v) FROM wmax;");
  ASSERT_EQ(agg_rows.size(), 1U);
  EXPECT_EQ(agg_rows[0][0], umax);

  // In-range sliding frames stay exact and keep the UINT64 tag; AVG casts
  // each cell through its unsigned magnitude.
  RunSql(engine_.get(), context_.get(), "CREATE TABLE wu (v UINT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO wu VALUES (1), (2), (3);");
  const auto rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT "
      "ROW), AVG(v) OVER (ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT "
      "ROW) FROM wu ORDER BY v;");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}).WithUnsigned());
  EXPECT_EQ(rows[1][0], Value(int64_t{3}).WithUnsigned());
  EXPECT_EQ(rows[2][0], Value(int64_t{5}).WithUnsigned());
  EXPECT_DOUBLE_EQ(rows[0][1].value.double_value, 1.0);
  EXPECT_DOUBLE_EQ(rows[1][1].value.double_value, 1.5);
  EXPECT_DOUBLE_EQ(rows[2][1].value.double_value, 2.5);

  // 18446744073709551615 + 2 leaves the uint64 range: the frame arm raises
  // the same error the grouped SUM raises.
  RunSql(engine_.get(), context_.get(), "INSERT INTO wmax VALUES (2);");
  EXPECT_THROW(
      RunSql(engine_.get(), context_.get(), "SELECT SUM(v) OVER () FROM wmax;"),
      std::runtime_error);
  EXPECT_THROW(
      RunSql(engine_.get(), context_.get(), "SELECT SUM(v) FROM wmax;"),
      std::runtime_error);
}

TEST_F(WindowSqlTest, AggregateOfAggregateOverPartition) {
  // Window over the grouped rows: avg(sum(v)) per g partition, with k left
  // out of the select list but present in GROUP BY.
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT g, SUM(v) sv, "
                           "AVG(SUM(v)) OVER (PARTITION BY g) a, "
                           "MAX(SUM(v)) OVER (PARTITION BY g) mx "
                           "FROM w GROUP BY g, k ORDER BY g, sv;");
  ASSERT_EQ(rows.size(), 4U);
  // g=1 groups: {30, 30, 40}; g=2: {50}.
  EXPECT_EQ(rows[0],
            (Row({Value(1), Value(30), Value(100.0 / 3.0), Value(40)})));
  EXPECT_EQ(rows[1],
            (Row({Value(1), Value(30), Value(100.0 / 3.0), Value(40)})));
  EXPECT_EQ(rows[2],
            (Row({Value(1), Value(40), Value(100.0 / 3.0), Value(40)})));
  EXPECT_EQ(rows[3], (Row({Value(2), Value(50), Value(50.0), Value(50)})));
}

TEST_F(WindowSqlTest, DistinctSeesComputedWindowValue) {
  // Window-over-aggregate runs the grouped pass with NULL placeholders where
  // the window columns will go. DISTINCT must wait for pass 3: two groups
  // share (g=1, SUM=30) and differ only in ROW_NUMBER, so a premature dedup
  // would drop one of them.
  const auto rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT DISTINCT g, SUM(v) sv, ROW_NUMBER() OVER (ORDER BY g, k) rn "
      "FROM w GROUP BY g, k ORDER BY rn;");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0], (Row({Value(1), Value(30), Value(1)})));
  EXPECT_EQ(rows[1], (Row({Value(1), Value(30), Value(2)})));
  EXPECT_EQ(rows[2], (Row({Value(1), Value(40), Value(3)})));
  EXPECT_EQ(rows[3], (Row({Value(2), Value(50), Value(4)})));
}

TEST_F(WindowSqlTest, MixedAggregateAndWindowItem) {
  // sum(v) * 100 / sum(sum(v)) OVER () — the select item mixes a plain
  // aggregate with a window over aggregates.
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT g, SUM(v) * 100.0 / SUM(SUM(v)) OVER () pct "
                           "FROM w GROUP BY g ORDER BY g;");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_DOUBLE_EQ(rows[0][1].value.double_value, 10000.0 / 150.0);
  EXPECT_DOUBLE_EQ(rows[1][1].value.double_value, 5000.0 / 150.0);
}

TEST_F(WindowSqlTest, WindowOverAggregateOrderByAliasExpression) {
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT g, k, SUM(v) sv, "
                           "AVG(SUM(v)) OVER (PARTITION BY g) a "
                           "FROM w GROUP BY g, k "
                           "ORDER BY sv - a, g, k;");
  ASSERT_EQ(rows.size(), 4U);
  // g=1 partition average is 100/3; sv-a values: -3.33, -3.33 (g=1),
  // 0 (g=2's 50-50), 6.67 (g=1's 40-33.33).
  EXPECT_EQ(rows[0][0], Value(1));
  EXPECT_EQ(rows[1][0], Value(1));
  EXPECT_EQ(rows[2][0], Value(2));
  EXPECT_EQ(rows[2][2], Value(50));
  EXPECT_EQ(rows[3][0], Value(1));
  EXPECT_EQ(rows[3][2], Value(40));
}

TEST_F(WindowSqlTest, NtileLagLeadAcrossPartitions) {
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT NTILE(3) OVER (PARTITION BY g ORDER BY k), "
                           "LAG(v) OVER (PARTITION BY g ORDER BY k), "
                           "LAG(v, 2, 0) OVER (PARTITION BY g ORDER BY k), "
                           "LEAD(v) OVER (PARTITION BY g ORDER BY k) "
                           "FROM w ORDER BY g, k, v;");
  ASSERT_EQ(rows.size(), 5U);
  // 4 rows into 3 buckets -> sizes 2, 1, 1.
  EXPECT_EQ(rows[0], (Row({Value(1), Value(), Value(0), Value(20)})));
  EXPECT_EQ(rows[1], (Row({Value(1), Value(10), Value(0), Value(30)})));
  EXPECT_EQ(rows[2], (Row({Value(2), Value(20), Value(10), Value(40)})));
  EXPECT_EQ(rows[3], (Row({Value(3), Value(30), Value(20), Value()})));
  EXPECT_EQ(rows[4], (Row({Value(1), Value(), Value(0), Value()})));
}

TEST_F(WindowSqlTest, RowOffsetFrameSlidesAcrossPeers) {
  const auto rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (PARTITION BY g ORDER BY k ROWS BETWEEN 1 PRECEDING "
      "AND 1 FOLLOWING), "
      "AVG(v) OVER (PARTITION BY g ORDER BY k ROWS BETWEEN 1 PRECEDING "
      "AND 1 FOLLOWING), "
      "MIN(v) OVER (PARTITION BY g ORDER BY k ROWS BETWEEN 1 PRECEDING "
      "AND 1 FOLLOWING), "
      "MAX(v) OVER (PARTITION BY g ORDER BY k ROWS BETWEEN 1 PRECEDING "
      "AND 1 FOLLOWING), "
      "COUNT(v) OVER (PARTITION BY g ORDER BY k ROWS BETWEEN 1 PRECEDING "
      "AND 1 FOLLOWING) "
      "FROM w ORDER BY g, k, v;");
  ASSERT_EQ(rows.size(), 5U);
  EXPECT_EQ(rows[0],
            (Row({Value(30), Value(15.0), Value(10), Value(20), Value(2)})));
  EXPECT_EQ(rows[1],
            (Row({Value(60), Value(20.0), Value(10), Value(30), Value(3)})));
  EXPECT_EQ(rows[2],
            (Row({Value(90), Value(30.0), Value(20), Value(40), Value(3)})));
  EXPECT_EQ(rows[3],
            (Row({Value(70), Value(35.0), Value(30), Value(40), Value(2)})));
  EXPECT_EQ(rows[4],
            (Row({Value(50), Value(50.0), Value(50), Value(50), Value(1)})));
}

TEST_F(WindowSqlTest, RangePeersAndOffsetFollowing) {
  // Default RANGE frame includes the current row's peers.
  const auto cum = RunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (PARTITION BY g ORDER BY k) FROM w ORDER BY g, k, "
      "v;");
  ASSERT_EQ(cum.size(), 5U);
  EXPECT_EQ(cum[0], Row({Value(30)}));  // peers k=1 share the frame
  EXPECT_EQ(cum[1], Row({Value(30)}));
  EXPECT_EQ(cum[2], Row({Value(60)}));
  EXPECT_EQ(cum[3], Row({Value(100)}));

  const auto following = RunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (PARTITION BY g ORDER BY k RANGE BETWEEN CURRENT "
      "ROW AND 1 FOLLOWING) FROM w WHERE g = 1 ORDER BY k, v;");
  ASSERT_EQ(following.size(), 4U);
  // RANGE bounds are peer-aware on both sides: the k=1 peers share the
  // frame k in [1, 2], and the end bound reaches key + 1 (k=4 is out).
  EXPECT_EQ(following[0], Row({Value(60)}));
  EXPECT_EQ(following[1], Row({Value(60)}));
  EXPECT_EQ(following[2], Row({Value(30)}));
  EXPECT_EQ(following[3], Row({Value(40)}));
}

TEST_F(WindowSqlTest, AggregateOverflowSurfacesAsStatusNotException) {
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO w VALUES (3, 1, 9223372036854775807, 'x'), "
         "(3, 2, 1, 'x');");
  // An overflowing SUM fails the drain with a Status on the executor
  // channel: it must not throw through QueryResult::Next (fuzzer-found:
  // the accumulator's EXC-SHIM wrapper escaped the engine as a C++
  // exception).
  {
    StatusOr<QueryResult> result =
        engine_->Execute(*context_, "SELECT SUM(v) FROM w GROUP BY g;");
    ASSERT_TRUE(result.HasValue());
    EXPECT_EQ(result.Value().Drain(), 0U);
    EXPECT_NE(result.Value().GetStatus(), Status::kSuccess);
  }
  // The same overflow through a window frame takes the same path.
  {
    StatusOr<QueryResult> result = engine_->Execute(
        *context_, "SELECT SUM(v) OVER (PARTITION BY g) FROM w WHERE g = 3;");
    ASSERT_TRUE(result.HasValue());
    EXPECT_EQ(result.Value().Drain(), 0U);
    EXPECT_NE(result.Value().GetStatus(), Status::kSuccess);
  }
}

TEST_F(WindowSqlTest, CountFamilyOverPartition) {
  const auto rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT COUNT(*) OVER (PARTITION BY g), COUNT(v) OVER (PARTITION BY g), "
      "COUNT(DISTINCT v) OVER (PARTITION BY g), "
      "COUNTIF(v > 15) OVER (PARTITION BY g), "
      "APPROX_COUNT_DISTINCT(v) OVER (PARTITION BY g) "
      "FROM w ORDER BY g, k, v;");
  ASSERT_EQ(rows.size(), 5U);
  EXPECT_EQ(rows[0], (Row({Value(4), Value(4), Value(4), Value(3), Value(4)})));
  EXPECT_EQ(rows[4], (Row({Value(1), Value(1), Value(1), Value(1), Value(1)})));
}

TEST_F(WindowSqlTest, BitwiseLogicalAndStringAggOverFrame) {
  const auto bits = RunSql(
      engine_.get(), context_.get(),
      "SELECT BIT_AND(v) OVER (PARTITION BY g), BIT_OR(v) OVER (PARTITION "
      "BY g), BIT_XOR(v) OVER (PARTITION BY g), "
      "LOGICAL_AND(v > 0) OVER (PARTITION BY g), "
      "LOGICAL_OR(v > 35) OVER (PARTITION BY g) "
      "FROM w ORDER BY g, k, v;");
  ASSERT_EQ(bits.size(), 5U);
  EXPECT_EQ(bits[0],
            (Row({Value(0), Value(62), Value(40), Value(true), Value(true)})));
  EXPECT_EQ(bits[4],
            (Row({Value(50), Value(50), Value(50), Value(true), Value(true)})));

  const auto strings = RunSql(
      engine_.get(), context_.get(),
      "SELECT STRING_AGG(s, ',') OVER (PARTITION BY g ORDER BY k, v RANGE "
      "BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w WHERE g = 1 "
      "ORDER BY k, v;");
  ASSERT_EQ(strings.size(), 4U);
  EXPECT_EQ(strings[0], Row({Value("a")}));
  EXPECT_EQ(strings[1], Row({Value("a,b")}));
  EXPECT_EQ(strings[2], Row({Value("a,b,c")}));
  EXPECT_EQ(strings[3], Row({Value("a,b,c,d")}));
}

TEST_F(WindowSqlTest, VarianceCovarianceAndPercentilesOverFrame) {
  const auto rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT VAR_POP(v) OVER (ORDER BY k, v), "
      "VAR_SAMP(v) OVER (ORDER BY k, v RANGE BETWEEN UNBOUNDED PRECEDING "
      "AND CURRENT ROW), "
      "COVAR_POP(v, v) OVER (ORDER BY k, v RANGE BETWEEN UNBOUNDED PRECEDING "
      "AND CURRENT ROW) "
      "FROM w ORDER BY k, v;");
  ASSERT_EQ(rows.size(), 5U);
  EXPECT_DOUBLE_EQ(rows[0][0].value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(rows[1][0].value.double_value, 25.0);  // {10, 20}
  EXPECT_DOUBLE_EQ(rows[2][0].value.double_value, 200.0 / 3.0);
  EXPECT_DOUBLE_EQ(rows[3][0].value.double_value, 125.0);
  EXPECT_DOUBLE_EQ(rows[4][0].value.double_value, 200.0);  // {10..50}
  // COVAR_POP(x, x) equals VAR_POP(x).
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_DOUBLE_EQ(rows[i][0].value.double_value,
                     rows[i][2].value.double_value)
        << i;
  }
  // VAR_SAMP is undefined for a single-row frame.
  EXPECT_TRUE(rows[0][1].IsNull());
  EXPECT_DOUBLE_EQ(rows[1][1].value.double_value, 50.0);

  const auto percentiles =
      RunSql(engine_.get(), context_.get(),
             "SELECT PERCENTILE_CONT(v, 0.5) OVER (PARTITION BY g), "
             "PERCENTILE_DISC(v, 0.5) OVER (PARTITION BY g) "
             "FROM w WHERE g = 1 ORDER BY k, v;");
  ASSERT_EQ(percentiles.size(), 4U);
  // Interpolated median of {10, 20, 30, 40} is 25; GoogleSQL PERCENTILE_DISC
  // picks the first value with cume_dist >= 0.5 (index ceil(0.5 * 4) - 1 = 1)
  // -> 20.
  EXPECT_DOUBLE_EQ(percentiles[0][0].value.double_value, 25.0);
  EXPECT_EQ(percentiles[0][1], Value(20));
}

TEST_F(WindowSqlTest, AnyValueNthValueEmptyWindowAndQualify) {
  const auto rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT ANY_VALUE(v) OVER (PARTITION BY g), "
             "NTH_VALUE(v, 2) OVER (PARTITION BY g ORDER BY k, v) "
             "FROM w ORDER BY g, k, v;");
  ASSERT_EQ(rows.size(), 5U);
  // NTH_VALUE(2) needs a two-row frame; the default frame grows per row.
  EXPECT_TRUE(rows[0][1].IsNull());
  EXPECT_EQ(rows[1][1], Value(20));
  EXPECT_EQ(rows[2][1], Value(20));
  EXPECT_EQ(rows[3][1], Value(20));
  EXPECT_TRUE(rows[4][1].IsNull());
  const bool any_ok = (rows[0][0] == Value(10) || rows[0][0] == Value(20) ||
                       rows[0][0] == Value(30) || rows[0][0] == Value(40)) &&
                      rows[4][0] == Value(50);
  EXPECT_TRUE(any_ok);

  // Windows over a filtered-empty relation produce no rows.
  EXPECT_TRUE(RunSql(engine_.get(), context_.get(),
                     "SELECT SUM(v) OVER (ORDER BY k) FROM w WHERE k > 100")
                  .empty());

  // QUALIFY filters on a window aggregate after evaluation.
  const auto qualified =
      RunSql(engine_.get(), context_.get(),
             "SELECT g FROM w QUALIFY COUNT(*) OVER (PARTITION BY g) >= 4 "
             "ORDER BY g, k, v;");
  ASSERT_EQ(qualified.size(), 4U);
  for (const Row& row : qualified) {
    EXPECT_EQ(row[0], Value(1));
  }
}

// ---------------------------------------------------------------------------
// window_eval internals the GoogleSQL surface cannot spell: GROUPS frames,
// every EXCLUDE mode, and the frame-error diagnostics.  These drive
// relational_detail::ApplyWindows with hand-built statements.
// ---------------------------------------------------------------------------

// Bug 64: `AGG(x HAVING MIN c)` was mis-parsed as `HAVING MAX` (the pinned
// parser leaves HavingModifier.detail empty), the scalar executor never
// populated AggregateInput.condition, and the typed/JIT/parallel fast paths
// silently dropped the modifier.
class AggregateHavingTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ =
        Database::Create("aggregate_having_test-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE t (g INT64, v INT64, s STRING)");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO t VALUES (1, 10, 'a'), (1, 30, 'c'), (1, 20, 'b'),"
           " (2, 5, 'x'), (2, 7, 'y')");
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

TEST_F(AggregateHavingTest, MinModifierGatesToMinRowsGrouped) {
  const auto rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT g, ANY_VALUE(s HAVING MIN v) FROM t GROUP BY g ORDER BY g");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][1], Value("a"));
  EXPECT_EQ(rows[1][1], Value("x"));
}

TEST_F(AggregateHavingTest, MinModifierGatesToMinRowsScalar) {
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT ANY_VALUE(s HAVING MIN v) FROM t");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value("x"));
}

TEST_F(AggregateHavingTest, MaxModifierGatesToMaxRowsScalar) {
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT ANY_VALUE(s HAVING MAX v) FROM t");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value("c"));
}

TEST_F(AggregateHavingTest, SumWithHavingModifierAppliesGate) {
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT SUM(v HAVING MIN v), SUM(v HAVING MAX v)"
                           " FROM t");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{5}));
  EXPECT_EQ(rows[0][1], Value(int64_t{30}));
}

TEST(SelectStatementFingerprintTest, IncludesModifiersAndTracksMutation) {
  SelectStatement first({NamedExpression("x")}, {"t"}, nullptr);
  const std::string original = first.Fingerprint();
  SelectStatement limited = first;
  limited.SetLimit(1);
  EXPECT_NE(limited.Fingerprint(), original);

  SelectStatement grouped = first;
  grouped.SetGroupBy({ColumnValueExp("x")});
  EXPECT_NE(grouped.Fingerprint(), original);

  first.SetWhereClause(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))));
  EXPECT_NE(first.Fingerprint(), original);
  const auto stable_fingerprint = first.Fingerprint();
  EXPECT_EQ(first.Fingerprint(), stable_fingerprint);
}

TEST(SelectStatementFingerprintTest, AuditSharedChildMutationRecomputesParent) {
  auto child = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("x")},
      std::vector<std::string>{"t"}, nullptr);
  SelectStatement parent({NamedExpression("v", QueryExpressionExp(child))}, {},
                         nullptr);
  const std::string before = parent.Fingerprint();
  child->SetLimit(1);
  EXPECT_NE(parent.Fingerprint(), before);
}

TEST(SelectStatementFingerprintTest, IncludesAggregateFilter) {
  const auto plain =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"));
  auto filtered = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                        ColumnValueExp("x"));
  filtered->SetWhereFilter(ConstantValueExp(Value(true)));
  SelectStatement first({NamedExpression("v", plain)}, {"t"}, nullptr);
  SelectStatement second(
      {NamedExpression("v",
                       std::static_pointer_cast<ExpressionBase>(filtered))},
      {"t"}, nullptr);
  EXPECT_NE(first.Fingerprint(), second.Fingerprint());
}

// T226: the set-operation route descends into PrepareStatement per branch;
// pgwire pairs RowDescription name×type from engine members, so the last
// branch must not leak its column types into the outer statement (rows and
// names come from the FIRST branch).
TEST_F(AggregateHavingTest, SetOperationKeepsFirstBranchColumnTypes) {
  StatusOr<QueryResult> result = engine_->Execute(
      *context_,
      "SELECT CAST(g AS FLOAT64) AS g FROM t UNION ALL SELECT g FROM t");
  ASSERT_TRUE(result.HasValue()) << engine_->LastError();
  const auto& types = result.Value().ColumnTypes();
  ASSERT_EQ(types.size(), 1U);
  EXPECT_EQ(types[0], ValueType::kDouble);
  result.Value().ForEach([](const Row&) {});
  EXPECT_EQ(result.Value().GetStatus(), Status::kSuccess);
}

// SetOperationExecutor coerces every branch to the column's common type, so
// the declared type must follow the folded rows rather than the first
// branch. Otherwise a first INT64 branch would make RowDescription claim int8
// for the DOUBLE rows the executor actually returns.
TEST_F(AggregateHavingTest, SetOperationDeclaresCommonTypeNotFirstBranch) {
  StatusOr<QueryResult> result =
      engine_->Execute(*context_,
                       "SELECT CAST(g AS INT64) AS x FROM t UNION DISTINCT "
                       "SELECT CAST(v AS FLOAT64) AS x FROM t");
  ASSERT_TRUE(result.HasValue()) << engine_->LastError();
  const auto& types = result.Value().ColumnTypes();
  ASSERT_EQ(types.size(), 1U);
  EXPECT_EQ(types[0], ValueType::kDouble);
  result.Value().ForEach([](const Row&) {});
  EXPECT_EQ(result.Value().GetStatus(), Status::kSuccess);
}

TEST_F(AggregateHavingTest, SetOperationWidensColumnDomainMetadata) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE setop_dom(f32 FLOAT32, f64 FLOAT64, b BOOL, "
         "i32 INT32, i64 INT64, u32 UINT32)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO setop_dom VALUES (1.5, 2.5, TRUE, 1, 5000000000, 7)");
  const auto query_col = [&](const std::string& sql, size_t idx = 0) -> Column {
    StatusOr<QueryResult> res = engine_->Execute(*context_, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << engine_->LastError();
    if (!res.HasValue()) {
      return {};
    }
    const auto cols = res.Value().Columns();
    res.Value().ForEach([](const Row&) {});
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    EXPECT_LT(idx, cols.size()) << sql;
    return idx < cols.size() ? cols[idx] : Column{};
  };

  struct IntCase {
    const char* sql;
    uint8_t bits;
    bool is_unsigned;
    bool is_bool;
  };
  const IntCase int_cases[] = {
      {"SELECT CAST(1 AS INT32) AS x UNION ALL SELECT CAST(2 AS INT64) AS x",
       64, false, false},
      {"SELECT CAST(1 AS INT64) AS x UNION ALL SELECT CAST(2 AS INT32) AS x",
       64, false, false},
      {"SELECT CAST(1 AS INT8) AS x UNION ALL SELECT CAST(2 AS INT32) AS x", 32,
       false, false},
      {"SELECT CAST(1 AS INT32) AS x UNION ALL SELECT CAST(2 AS INT32) AS x",
       32, false, false},
      {"SELECT CAST(1 AS INT32) AS x UNION ALL SELECT NULL AS x", 32, false,
       false},
      {"SELECT i32 AS x FROM setop_dom UNION DISTINCT "
       "SELECT i64 AS x FROM setop_dom",
       64, false, false},
      {"SELECT CAST(1 AS UINT8) AS x UNION ALL SELECT CAST(2 AS UINT32) AS x",
       32, true, false},
      {"SELECT CAST(1 AS UINT32) AS x UNION ALL SELECT CAST(2 AS UINT64) AS x",
       64, true, false},
      {"SELECT CAST(1 AS UINT32) AS x UNION ALL SELECT NULL AS x", 32, true,
       false},
      {"SELECT CAST(1 AS INT8) AS x UNION ALL SELECT CAST(2 AS UINT8) AS x", 16,
       false, false},
      {"SELECT CAST(1 AS INT32) AS x UNION ALL SELECT CAST(2 AS UINT8) AS x",
       32, false, false},
      {"SELECT CAST(1 AS INT32) AS x UNION ALL SELECT CAST(2 AS UINT32) AS x",
       64, false, false},
      {"SELECT CAST(1 AS UINT32) AS x UNION ALL SELECT CAST(-2 AS INT64) AS x",
       64, false, false},
      {"SELECT CAST(1 AS INT64) AS x UNION ALL SELECT CAST(2 AS UINT64) AS x",
       64, false, false},
      {"SELECT b AS x FROM setop_dom UNION ALL SELECT CAST(FALSE AS BOOL) AS x",
       64, false, true},
      {"SELECT b AS x FROM setop_dom UNION ALL SELECT NULL AS x", 64, false,
       true},
      {"SELECT CAST(TRUE AS BOOL) AS x UNION ALL SELECT CAST(1 AS INT64) AS x",
       64, false, false},
      {"SELECT CAST(10 AS INT32) AS x UNION ALL SELECT 20 AS x", 32, false,
       false},
      {"SELECT 20 AS x UNION ALL SELECT CAST(10 AS INT32) AS x", 32, false,
       false},
      {"SELECT CAST(10 AS INT32) AS x UNION ALL SELECT -2147483648 AS x", 32,
       false, false},
      {"SELECT CAST(10 AS INT32) AS x UNION ALL SELECT -2147483649 AS x", 64,
       false, false},
      {"SELECT CAST(10 AS INT32) AS x UNION ALL SELECT 5000000000 AS x", 64,
       false, false},
      {"SELECT CAST(10 AS INT8) AS x UNION ALL SELECT 200 AS x", 64, false,
       false},
      {"SELECT CAST(10 AS UINT32) AS x UNION ALL SELECT 20 AS x", 32, true,
       false},
      {"SELECT CAST(10 AS UINT32) AS x UNION ALL SELECT -2 AS x", 64, false,
       false},
      {"SELECT CAST(10 AS UINT32) AS x UNION ALL SELECT 5000000000 AS x", 64,
       false, false},
      {"SELECT CAST(10 AS UINT32) AS x UNION ALL SELECT 5000000000 AS x "
       "UNION ALL SELECT 18446744073709551615 AS x",
       64, true, false},
      {"SELECT CAST(10 AS UINT32) AS x UNION ALL "
       "SELECT 18446744073709551615 AS x UNION ALL SELECT 5000000000 AS x",
       64, true, false},
      {"SELECT CAST(10 AS UINT64) AS x UNION ALL SELECT 20 AS x", 64, true,
       false},
      {"SELECT 1 AS x UNION ALL SELECT 2 AS x", 64, false, false},
  };
  for (const IntCase& tc : int_cases) {
    const Column col = query_col(tc.sql);
    EXPECT_EQ(col.Type(), ValueType::kInt64) << tc.sql;
    EXPECT_EQ(col.IntegerBits(), tc.bits) << tc.sql;
    EXPECT_EQ(col.IsUnsigned(), tc.is_unsigned) << tc.sql;
    EXPECT_EQ(col.IsBool(), tc.is_bool) << tc.sql;
  }

  const Column by_name_a = query_col(
      "SELECT CAST(1 AS INT32) AS a, CAST(2 AS UINT8) AS b "
      "UNION ALL BY NAME "
      "SELECT CAST(3 AS UINT32) AS b, CAST(4 AS INT64) AS a",
      0);
  const Column by_name_b = query_col(
      "SELECT CAST(1 AS INT32) AS a, CAST(2 AS UINT8) AS b "
      "UNION ALL BY NAME "
      "SELECT CAST(3 AS UINT32) AS b, CAST(4 AS INT64) AS a",
      1);
  EXPECT_EQ(by_name_a.IntegerBits(), 64);
  EXPECT_FALSE(by_name_a.IsUnsigned());
  EXPECT_EQ(by_name_b.IntegerBits(), 32);
  EXPECT_TRUE(by_name_b.IsUnsigned());

  const Column num_big = query_col(
      "SELECT CAST(1 AS NUMERIC) AS x UNION ALL "
      "SELECT CAST(2 AS BIGNUMERIC) AS x");
  const Column big_num = query_col(
      "SELECT CAST(1 AS BIGNUMERIC) AS x UNION ALL "
      "SELECT CAST(2 AS NUMERIC) AS x");
  const Column num_num = query_col(
      "SELECT CAST(1 AS NUMERIC) AS x UNION ALL "
      "SELECT CAST(2 AS NUMERIC) AS x");
  EXPECT_EQ(num_big.GetDeclaredNumericKind(), DeclaredNumericKind::kBigNumeric);
  EXPECT_EQ(big_num.GetDeclaredNumericKind(), DeclaredNumericKind::kBigNumeric);
  EXPECT_EQ(num_num.GetDeclaredNumericKind(), DeclaredNumericKind::kNumeric);

  const Column f32_f32 = query_col(
      "SELECT f32 AS x FROM setop_dom UNION ALL "
      "SELECT f32 AS x FROM setop_dom");
  const Column f32_null =
      query_col("SELECT f32 AS x FROM setop_dom UNION ALL SELECT NULL AS x");
  const Column f32_f64 = query_col(
      "SELECT f32 AS x FROM setop_dom UNION ALL "
      "SELECT f64 AS x FROM setop_dom");
  const Column f32_i64 = query_col(
      "SELECT f32 AS x FROM setop_dom UNION ALL "
      "SELECT i64 AS x FROM setop_dom");
  EXPECT_TRUE(f32_f32.IsFloat32());
  EXPECT_TRUE(f32_null.IsFloat32());
  EXPECT_FALSE(f32_f64.IsFloat32());
  EXPECT_EQ(f32_f64.GetDeclaredNumericKind(), DeclaredNumericKind::kNone);
  EXPECT_FALSE(f32_i64.IsFloat32());

  // Reversed NULL-first, NUMERIC/BIGNUMERIC precision/scale, collation,
  // typed-NULL widening, and BY NAME domain preservation.
  const Column null_i32 =
      query_col("SELECT NULL AS x UNION ALL SELECT CAST(1 AS INT32) AS x");
  EXPECT_EQ(null_i32.IntegerBits(), 32);
  EXPECT_FALSE(null_i32.IsUnsigned());
  EXPECT_FALSE(null_i32.IsBool());

  const Column null_u32 =
      query_col("SELECT NULL AS x UNION ALL SELECT CAST(1 AS UINT32) AS x");
  EXPECT_EQ(null_u32.IntegerBits(), 32);
  EXPECT_TRUE(null_u32.IsUnsigned());

  const Column null_bool =
      query_col("SELECT NULL AS x UNION ALL SELECT b AS x FROM setop_dom");
  EXPECT_TRUE(null_bool.IsBool());

  const Column null_f32 =
      query_col("SELECT NULL AS x UNION ALL SELECT f32 AS x FROM setop_dom");
  EXPECT_TRUE(null_f32.IsFloat32());

  const Column typed_null_i32_f32 = query_col(
      "SELECT CAST(NULL AS INT32) AS x UNION ALL "
      "SELECT f32 AS x FROM setop_dom");
  EXPECT_EQ(typed_null_i32_f32.Type(), ValueType::kDouble);
  EXPECT_FALSE(typed_null_i32_f32.IsFloat32());

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE setop_dom_extra(n10 NUMERIC(10, 2), "
         "bn BIGNUMERIC(50, 4), s10 STRING(10), arr ARRAY<INT64>)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO setop_dom_extra VALUES "
         "(NUMERIC '1.25', BIGNUMERIC '2.5', 'hi', [1, 2])");

  const Column num_null = query_col(
      "SELECT n10 AS x FROM setop_dom_extra UNION ALL SELECT NULL AS x");
  const Column null_num = query_col(
      "SELECT NULL AS x UNION ALL SELECT n10 AS x FROM setop_dom_extra");
  EXPECT_EQ(num_null.GetDeclaredNumericKind(), DeclaredNumericKind::kNumeric);
  EXPECT_EQ(num_null.NumericPrecision(), 10);
  EXPECT_EQ(num_null.NumericScale(), 2);
  EXPECT_EQ(null_num.GetDeclaredNumericKind(), DeclaredNumericKind::kNumeric);
  EXPECT_EQ(null_num.NumericPrecision(), 10);
  EXPECT_EQ(null_num.NumericScale(), 2);

  const Column big_null = query_col(
      "SELECT bn AS x FROM setop_dom_extra UNION ALL SELECT NULL AS x");
  const Column null_big = query_col(
      "SELECT NULL AS x UNION ALL SELECT bn AS x FROM setop_dom_extra");
  EXPECT_EQ(big_null.GetDeclaredNumericKind(),
            DeclaredNumericKind::kBigNumeric);
  EXPECT_EQ(big_null.NumericPrecision(), 50);
  EXPECT_EQ(big_null.NumericScale(), 4);
  EXPECT_EQ(null_big.GetDeclaredNumericKind(),
            DeclaredNumericKind::kBigNumeric);
  EXPECT_EQ(null_big.NumericPrecision(), 50);
  EXPECT_EQ(null_big.NumericScale(), 4);

  const Column s10_null = query_col(
      "SELECT s10 AS x FROM setop_dom_extra UNION ALL SELECT NULL AS x");
  const Column null_s10 = query_col(
      "SELECT NULL AS x UNION ALL SELECT s10 AS x FROM setop_dom_extra");
  EXPECT_EQ(s10_null.MaxLength(), 10U);
  EXPECT_EQ(null_s10.MaxLength(), 10U);

  const Column arr_null = query_col(
      "SELECT arr AS x FROM setop_dom_extra UNION ALL SELECT NULL AS x");
  const Column null_arr = query_col(
      "SELECT NULL AS x UNION ALL SELECT arr AS x FROM setop_dom_extra");
  EXPECT_TRUE(arr_null.HasNestedType());
  EXPECT_TRUE(null_arr.HasNestedType());

  const Column ci_null = query_col(
      "SELECT COLLATE('a', 'und:ci') AS x UNION ALL SELECT NULL AS x");
  const Column null_ci = query_col(
      "SELECT NULL AS x UNION ALL SELECT COLLATE('a', 'und:ci') AS x");
  EXPECT_NE(ci_null.GetCollation(), 0);
  EXPECT_EQ(ci_null.GetCollation(), null_ci.GetCollation());

  const Column bn_null_a = query_col(
      "SELECT NULL AS a, f32 AS b FROM setop_dom "
      "UNION ALL BY NAME "
      "SELECT NULL AS b, CAST(1 AS UINT32) AS a",
      0);
  const Column bn_null_b = query_col(
      "SELECT NULL AS a, f32 AS b FROM setop_dom "
      "UNION ALL BY NAME "
      "SELECT NULL AS b, CAST(1 AS UINT32) AS a",
      1);
  EXPECT_EQ(bn_null_a.IntegerBits(), 32);
  EXPECT_TRUE(bn_null_a.IsUnsigned());
  EXPECT_TRUE(bn_null_b.IsFloat32());
}

TEST_F(AggregateHavingTest, SetOperationCtasPreservesWidenedDomain) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE setop_f(f32 FLOAT32, f64 FLOAT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO setop_f VALUES (1.5, 1e100)");

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ctas_u AS "
         "SELECT CAST(1 AS INT32) AS x UNION ALL SELECT 5000000000 AS x");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ctas_s AS "
         "SELECT CAST(1 AS UINT32) AS x UNION ALL "
         "SELECT CAST(-2 AS INT64) AS x");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ctas_s_pos AS "
         "SELECT CAST(1 AS UINT32) AS x UNION ALL "
         "SELECT CAST(2 AS INT64) AS x");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ctas_uh AS "
         "SELECT CAST(18446744073709551615 AS UINT64) AS x UNION ALL "
         "SELECT CAST(1 AS INT64) AS x");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ctas_i32_lit AS "
         "SELECT CAST(10 AS INT32) AS x UNION ALL SELECT 20 AS x");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ctas_u32_lit AS "
         "SELECT CAST(10 AS UINT32) AS x UNION ALL SELECT 20 AS x");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ctas_f AS "
         "SELECT f32 AS x FROM setop_f UNION ALL SELECT f64 AS x FROM setop_f");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ctas_bn AS "
         "SELECT CAST(1 AS NUMERIC) AS x UNION ALL "
         "SELECT CAST(2 AS BIGNUMERIC) AS x");

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tu,
                        context_->GetTable("ctas_u"));
  EXPECT_EQ(tu->GetSchema().GetColumn(0).IntegerBits(), 64);
  EXPECT_FALSE(tu->GetSchema().GetColumn(0).IsUnsigned());
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), "SELECT x FROM ctas_u ORDER BY x"),
      (std::vector<Row>{Row({Value(int64_t{1})}),
                        Row({Value(int64_t{5000000000})})}));

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ts,
                        context_->GetTable("ctas_s"));
  EXPECT_EQ(ts->GetSchema().GetColumn(0).IntegerBits(), 64);
  EXPECT_FALSE(ts->GetSchema().GetColumn(0).IsUnsigned());
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), "SELECT x FROM ctas_s ORDER BY x"),
      (std::vector<Row>{Row({Value(int64_t{-2})}), Row({Value(int64_t{1})})}));

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tsp,
                        context_->GetTable("ctas_s_pos"));
  EXPECT_FALSE(tsp->GetSchema().GetColumn(0).IsUnsigned());

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tuh,
                        context_->GetTable("ctas_uh"));
  EXPECT_TRUE(tuh->GetSchema().GetColumn(0).IsUnsigned());

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ti32,
                        context_->GetTable("ctas_i32_lit"));
  EXPECT_EQ(ti32->GetSchema().GetColumn(0).IntegerBits(), 32);
  EXPECT_FALSE(ti32->GetSchema().GetColumn(0).IsUnsigned());
  EXPECT_THROW(
      RunSql(engine_.get(), context_.get(),
             "INSERT INTO ctas_i32_lit VALUES (CAST(1 AS INT64) << 60)"),
      std::runtime_error);

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tu32,
                        context_->GetTable("ctas_u32_lit"));
  EXPECT_EQ(tu32->GetSchema().GetColumn(0).IntegerBits(), 32);
  EXPECT_TRUE(tu32->GetSchema().GetColumn(0).IsUnsigned());
  EXPECT_THROW(
      RunSql(engine_.get(), context_.get(),
             "INSERT INTO ctas_u32_lit VALUES (CAST(1 AS UINT64) << 60)"),
      std::runtime_error);

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tf,
                        context_->GetTable("ctas_f"));
  EXPECT_FALSE(tf->GetSchema().GetColumn(0).IsFloat32());

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbn,
                        context_->GetTable("ctas_bn"));
  EXPECT_EQ(tbn->GetSchema().GetColumn(0).GetDeclaredNumericKind(),
            DeclaredNumericKind::kBigNumeric);
}

TEST_F(AggregateHavingTest, SetOperationWidensCommonTypeForTypedNullCast) {
  const auto check = [&](const std::string& sql, ValueType expected_type,
                         std::optional<DeclaredNumericKind> expected_nk =
                             std::nullopt) {
    StatusOr<QueryResult> res = engine_->Execute(*context_, sql);
    ASSERT_TRUE(res.HasValue()) << sql << ": " << engine_->LastError();
    const auto types = res.Value().ColumnTypes();
    const auto cols = res.Value().Columns();
    ASSERT_EQ(types.size(), 1U) << sql;
    EXPECT_EQ(types[0], expected_type) << sql;
    if (expected_nk.has_value()) {
      ASSERT_EQ(cols.size(), 1U) << sql;
      EXPECT_EQ(cols[0].GetDeclaredNumericKind(), *expected_nk) << sql;
    }
    size_t non_null = 0;
    size_t nulls = 0;
    res.Value().ForEach([&](const Row& r) {
      ASSERT_EQ(r.Count(), 1U) << sql;
      if (r[0].IsNull()) {
        ++nulls;
      } else {
        ++non_null;
        EXPECT_EQ(r[0].type, expected_type) << sql;
      }
    });
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    EXPECT_EQ(non_null, 1U) << sql;
    EXPECT_EQ(nulls, 1U) << sql;
  };

  check("SELECT 1 AS x UNION ALL SELECT CAST(NULL AS NUMERIC) AS x",
        ValueType::kNumeric, DeclaredNumericKind::kNumeric);
  check("SELECT CAST(NULL AS NUMERIC) AS x UNION ALL SELECT 1 AS x",
        ValueType::kNumeric, DeclaredNumericKind::kNumeric);
  check("SELECT 1 AS x UNION DISTINCT SELECT CAST(NULL AS NUMERIC) AS x",
        ValueType::kNumeric, DeclaredNumericKind::kNumeric);
  check("SELECT 1 AS x UNION ALL SELECT CAST(NULL AS BIGNUMERIC) AS x",
        ValueType::kNumeric, DeclaredNumericKind::kBigNumeric);
  check("SELECT 1 AS x UNION ALL SELECT CAST(NULL AS FLOAT64) AS x",
        ValueType::kDouble);
  check("SELECT 1.5 AS x UNION ALL SELECT CAST(NULL AS NUMERIC) AS x",
        ValueType::kDouble);
  check(
      "SELECT x FROM (SELECT 1 AS x UNION ALL "
      "SELECT CAST(NULL AS NUMERIC) AS x) sub",
      ValueType::kNumeric);
  check("SELECT '2020-01-01' AS x UNION ALL SELECT CAST(NULL AS DATE) AS x",
        ValueType::kDate);

  StatusOr<QueryResult> i32_null_i64 = engine_->Execute(
      *context_,
      "SELECT CAST(1 AS INT32) AS x UNION ALL SELECT CAST(NULL AS INT64) AS x");
  ASSERT_TRUE(i32_null_i64.HasValue()) << engine_->LastError();
  ASSERT_EQ(i32_null_i64.Value().Columns().size(), 1U);
  EXPECT_EQ(i32_null_i64.Value().Columns()[0].IntegerBits(), 64);
  i32_null_i64.Value().ForEach([](const Row&) {});
  EXPECT_EQ(i32_null_i64.Value().GetStatus(), Status::kSuccess);

  StatusOr<QueryResult> i32_null_i32 = engine_->Execute(
      *context_,
      "SELECT CAST(1 AS INT32) AS x UNION ALL SELECT CAST(NULL AS INT32) AS x");
  ASSERT_TRUE(i32_null_i32.HasValue()) << engine_->LastError();
  ASSERT_EQ(i32_null_i32.Value().Columns().size(), 1U);
  EXPECT_EQ(i32_null_i32.Value().Columns()[0].IntegerBits(), 32);
  i32_null_i32.Value().ForEach([](const Row&) {});
  EXPECT_EQ(i32_null_i32.Value().GetStatus(), Status::kSuccess);

  StatusOr<QueryResult> by_name =
      engine_->Execute(*context_,
                       "SELECT 1 AS a, 'hi' AS b UNION ALL BY NAME "
                       "SELECT 'yo' AS b, CAST(NULL AS NUMERIC) AS a");
  ASSERT_TRUE(by_name.HasValue()) << engine_->LastError();
  ASSERT_EQ(by_name.Value().ColumnTypes().size(), 2U);
  EXPECT_EQ(by_name.Value().ColumnTypes()[0], ValueType::kNumeric);
  EXPECT_EQ(by_name.Value().ColumnTypes()[1], ValueType::kVarChar);
  by_name.Value().ForEach([](const Row& r) {
    if (!r[0].IsNull()) {
      EXPECT_EQ(r[0].type, ValueType::kNumeric);
    }
  });
  EXPECT_EQ(by_name.Value().GetStatus(), Status::kSuccess);

  StatusOr<QueryResult> unknown_enum = engine_->Execute(
      *context_,
      "SELECT 'ENUM_A' AS x UNION ALL SELECT CAST(NULL AS TestEnum) AS x");
  ASSERT_TRUE(unknown_enum.HasValue()) << engine_->LastError();
  ASSERT_EQ(unknown_enum.Value().ColumnTypes().size(), 1U);
  EXPECT_EQ(unknown_enum.Value().ColumnTypes()[0], ValueType::kVarChar);
  unknown_enum.Value().ForEach([](const Row&) {});
  EXPECT_EQ(unknown_enum.Value().GetStatus(), Status::kSuccess);
}

TEST_F(AggregateHavingTest, StatementTimeoutAbortsLongQueryAndAllowsFollowup) {
  context_->txn_.SetStatementTimeout(std::chrono::milliseconds(20));
  StatusOr<Executor> exec =
      engine_->Prepare(*context_,
                       "SELECT COUNT(*) FROM GENERATE_SERIES(1, 50000) a "
                       "CROSS JOIN GENERATE_SERIES(1, 500) b");
  if (exec.HasValue()) {
    Row row;
    while (exec.Value()->Next(&row, nullptr)) {
    }
    EXPECT_EQ(exec.Value()->GetStatus().GetCode(), StatusCode::kQueryCanceled);
    EXPECT_NE(exec.Value()->GetStatus().GetMessage().find("timeout"),
              std::string::npos);
  } else {
    // Under scheduling load the deadline can expire inside Prepare itself,
    // so the prepare-level outcome is either the budget error or the
    // cancellation -- both prove the timeout fired before results.
    const StatusCode code = exec.GetStatus().GetCode();
    EXPECT_TRUE(code == StatusCode::kRuntimeError ||
                code == StatusCode::kQueryCanceled)
        << ToString(exec.GetStatus());
  }

  // Subsequent statement with a generous timeout succeeds cleanly.
  context_->txn_.SetStatementTimeout(std::chrono::milliseconds(5000));
  const auto rows =
      RunSql(engine_.get(), context_.get(), "SELECT COUNT(*) FROM t");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{5}));
}

TEST_F(AggregateHavingTest, MergeResolvesBothTableAliases) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE merge_target(k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE merge_source(k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO merge_target VALUES (1, 10)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO merge_source VALUES (1, 100), (2, 200)");
  const auto merged = RunSql(
      engine_.get(), context_.get(),
      "MERGE INTO merge_target AS t USING merge_source AS s ON t.k = s.k "
      "WHEN MATCHED AND t.v = 10 THEN UPDATE SET v = s.v + t.v "
      "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)");
  EXPECT_EQ(merged, (std::vector<Row>{Row({Value("Merge Rows"), Value(2)})}));
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT k, v FROM merge_target ORDER BY k");
  EXPECT_EQ(rows, (std::vector<Row>{Row({Value(1), Value(110)}),
                                    Row({Value(2), Value(200)})}));
}

TEST_F(AggregateHavingTest, TimedOutEagerMergeCannotBeCommitted) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE timeout_target(k INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE timeout_source(k INT64)");
  RunSql(
      engine_.get(), context_.get(),
      "INSERT INTO timeout_source SELECT value FROM GENERATE_SERIES(1, 65536)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  bool canceled_after_write = false;
  for (int timeout_ms : {1, 2, 4, 8, 16, 32, 64, 128, 256, 512}) {
    auto timed = database_->BeginContext();
    timed.txn_.SetStatementTimeout(std::chrono::milliseconds(timeout_ms));
    const auto prepared = engine_->Prepare(
        timed,
        "MERGE INTO timeout_target USING timeout_source "
        "ON timeout_target.k = timeout_source.k "
        "WHEN NOT MATCHED THEN INSERT (k) VALUES (timeout_source.k)");
    ASSERT_EQ(prepared.GetStatus().GetCode(), StatusCode::kQueryCanceled)
        << engine_->LastError();
    if (timed.txn_.WriteEpoch() == 0) {
      // Parsing or planning consumed the deadline. No eager write to undo.
      ASSERT_FALSE(timed.txn_.IsFailed());
      ASSERT_EQ(timed.PreCommit(), Status::kSuccess);
      continue;
    }
    EXPECT_TRUE(timed.txn_.IsFailed());
    EXPECT_NE(timed.PreCommit(), Status::kSuccess);
    canceled_after_write = true;
    break;
  }
  ASSERT_TRUE(canceled_after_write);

  auto reader = database_->BeginReadOnlyContext();
  EXPECT_EQ(
      RunSql(engine_.get(), &reader, "SELECT COUNT(*) FROM timeout_target"),
      (std::vector<Row>{Row({Value(0)})}));
}

// P440: EXPLAIN [ANALYZE] returns from Prepare without the
// FinishPrepareWithTimeout wrapper, and the ANALYZE drain loop ran the whole
// statement with no deadline checks.  With an expired statement timeout the
// drain must abort (kQueryCanceled) instead of running to completion.
TEST_F(AggregateHavingTest, ExplainAnalyzeHonorsStatementTimeout) {
  context_->txn_.SetStatementTimeout(std::chrono::milliseconds(1));
  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  StatusOr<Executor> exec =
      engine_->Prepare(*context_,
                       "EXPLAIN ANALYZE SELECT COUNT(*) FROM "
                       "GENERATE_SERIES(1, 200000)");
  if (exec.HasValue()) {
    Row row;
    while (exec.Value()->Next(&row, nullptr)) {
    }
    EXPECT_EQ(exec.Value()->GetStatus().GetCode(), StatusCode::kQueryCanceled);
    EXPECT_NE(exec.Value()->GetStatus().GetMessage().find("timeout"),
              std::string::npos);
  } else {
    EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kQueryCanceled);
  }
  context_->txn_.SetStatementTimeout(std::chrono::milliseconds(0));
}

TEST_F(SqlUdfTest, QualifiedStarOverDerivedSource) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE xy (a INT64, b INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO xy VALUES (7, 9)");
  // A lone `t.*` over a derived source is wrapped in __value_table_value by
  // the AST visitor; the relational path must unwrap and expand it.
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT t.* FROM (SELECT a, b FROM xy) t");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{7}));
  EXPECT_EQ(rows[0][1], Value(int64_t{9}));
  // With a WHERE that prunes to one column the old path silently returned a
  // wrong single-column result instead of failing.
  const auto filtered =
      RunSql(engine_.get(), context_.get(),
             "SELECT t.* FROM (SELECT a, b FROM xy) t WHERE t.a > 0");
  ASSERT_EQ(filtered.size(), 1U);
  EXPECT_EQ(filtered[0][0], Value(int64_t{7}));
  EXPECT_EQ(filtered[0][1], Value(int64_t{9}));
}

TEST_F(SqlUdfTest, PersistentCreateViewDoesNotClobberTempView) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TEMP VIEW v_shadow AS SELECT 1 AS a");
  RunSql(engine_.get(), context_.get(),
         "CREATE VIEW v_shadow AS SELECT 2 AS a");

  const auto during =
      RunSql(engine_.get(), context_.get(), "SELECT a FROM v_shadow");
  ASSERT_EQ(during.size(), 1U);
  EXPECT_EQ(during[0][0], Value(int64_t{1}));

  RunSql(engine_.get(), context_.get(), "DROP VIEW v_shadow");
  const auto after_drop_temp =
      RunSql(engine_.get(), context_.get(), "SELECT a FROM v_shadow");
  ASSERT_EQ(after_drop_temp.size(), 1U);
  EXPECT_EQ(after_drop_temp[0][0], Value(int64_t{2}));
}

TEST_F(SqlUdfTest, HashCommentBeforeExplainAndAnalyze) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE hc_t (id INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO hc_t VALUES (1)");

  const auto explained =
      RunSql(engine_.get(), context_.get(), "# note\nEXPLAIN SELECT 1");
  EXPECT_FALSE(explained.empty());

  const auto analyzed =
      RunSql(engine_.get(), context_.get(), "# note\nANALYZE hc_t # trailing");
  EXPECT_FALSE(analyzed.empty());
}

TEST_F(SqlUdfTest, NestedWithShadowingNotInlinedAsOuterCte) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE cte_s (x INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO cte_s VALUES (1), (2)");

  const auto rows =
      RunSql(engine_.get(), context_.get(),
             "WITH c AS (SELECT x FROM cte_s) "
             "SELECT * FROM (WITH c AS (SELECT 10 AS x) SELECT * FROM c) d");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{10}));
}

TEST_F(SqlUdfTest, DmlWhereNonFoldableSubqueryUsesRelationalEval) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dml_sq (id INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO dml_sq VALUES (1, 0), (2, 0)");

  RunSql(
      engine_.get(), context_.get(),
      "UPDATE dml_sq SET v = 4 "
      "WHERE EXISTS (SELECT 1 FROM (SELECT 2 AS x) q WHERE q.x = dml_sq.id)");
  const auto after_update = RunSql(engine_.get(), context_.get(),
                                   "SELECT id, v FROM dml_sq ORDER BY id");
  ASSERT_EQ(after_update.size(), 2U);
  EXPECT_EQ(after_update[0][1], Value(int64_t{0}));
  EXPECT_EQ(after_update[1][1], Value(int64_t{4}));

  RunSql(
      engine_.get(), context_.get(),
      "DELETE FROM dml_sq "
      "WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS x) q WHERE q.x = dml_sq.id)");
  const auto after_delete = RunSql(engine_.get(), context_.get(),
                                   "SELECT id, v FROM dml_sq ORDER BY id");
  ASSERT_EQ(after_delete.size(), 1U);
  EXPECT_EQ(after_delete[0][0], Value(int64_t{2}));
}

TEST_F(SqlUdfTest, ParenthesizedExplainOptionsAndEmptyPipeline) {
  const auto analyzed =
      RunSql(engine_.get(), context_.get(), "EXPLAIN (ANALYZE) SELECT 1");
  EXPECT_FALSE(analyzed.empty());

  const auto parenthesized_query =
      RunSql(engine_.get(), context_.get(), "EXPLAIN (SELECT 1)");
  EXPECT_FALSE(parenthesized_query.empty());

  const auto unsupported =
      engine_->Execute(*context_, "EXPLAIN (FORMAT XML) SELECT 1");
  EXPECT_FALSE(unsupported.HasValue());
  EXPECT_NE(engine_->LastError().find("FORMAT"), std::string::npos);

  RunSql(engine_.get(), context_.get(), "CREATE TABLE expl_nonpipe (x INT64)");
  const auto empty_pipeline =
      RunSql(engine_.get(), context_.get(),
             "EXPLAIN PIPELINE SELECT x FROM expl_nonpipe LIMIT 0");
  bool saw_marker = false;
  for (const Row& row : empty_pipeline) {
    if (row.Size() > 0 && row[0].type == ValueType::kVarChar &&
        row[0].value.varchar_value.find("Stage 0") != std::string::npos) {
      saw_marker = true;
    }
  }
  EXPECT_TRUE(saw_marker);
}

TEST_F(SqlUdfTest, SafeAggregateAndHavingCommentAndUdfArrayDefault) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE agg_t (g INT64, s VARCHAR, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO agg_t VALUES (1, 'a', 10), (1, 'b', 5), (1, 'c', 7)");

  const auto safe_rows = RunSql(engine_.get(), context_.get(),
                                "SELECT SAFE.COUNT(v), SAFE.SUM(v) FROM agg_t");
  ASSERT_EQ(safe_rows.size(), 1U);
  EXPECT_EQ(safe_rows[0][0], Value(int64_t{3}));
  EXPECT_EQ(safe_rows[0][1], Value(int64_t{22}));

  const auto having_block =
      RunSql(engine_.get(), context_.get(),
             "SELECT ANY_VALUE(s HAVING /*c*/ MIN v) FROM agg_t");
  ASSERT_EQ(having_block.size(), 1U);
  EXPECT_EQ(having_block[0][0], Value(std::string("b")));

  const auto having_line =
      RunSql(engine_.get(), context_.get(),
             "SELECT ANY_VALUE(s HAVING --c\n MIN v) FROM agg_t");
  ASSERT_EQ(having_line.size(), 1U);
  EXPECT_EQ(having_line[0][0], Value(std::string("b")));

  RunSql(engine_.get(), context_.get(),
         "CREATE TEMP FUNCTION arr_def(x ARRAY<INT64> DEFAULT [7]) "
         "AS (x[OFFSET(0)])");
  const auto udf_rows =
      RunSql(engine_.get(), context_.get(), "SELECT arr_def()");
  ASSERT_EQ(udf_rows.size(), 1U);
  EXPECT_EQ(udf_rows[0][0], Value(int64_t{7}));
}

TEST_F(SqlUdfTest, UnionByNameAndGroupByAllStarAndFullUnpivot) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE ub_t (a INT64, b INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE ub_u (a INT64, b INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO ub_t VALUES (1, 2)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO ub_u VALUES (3, 4)");

  const auto by_name = RunSql(engine_.get(), context_.get(),
                              "SELECT a, b FROM ub_t "
                              "UNION ALL BY NAME "
                              "SELECT b, a FROM ub_u ORDER BY a");
  ASSERT_EQ(by_name.size(), 2U);
  EXPECT_EQ(by_name[0][0], Value(int64_t{1}));
  EXPECT_EQ(by_name[0][1], Value(int64_t{2}));
  EXPECT_EQ(by_name[1][0], Value(int64_t{3}));
  EXPECT_EQ(by_name[1][1], Value(int64_t{4}));

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE gb_star (a INT64, b INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO gb_star VALUES (1, 10), (1, 20), (2, 10)");

  const auto gb_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT *, COUNT(*) AS c FROM gb_star GROUP BY ALL ORDER BY a, b");
  ASSERT_EQ(gb_rows.size(), 3U);
  EXPECT_EQ(gb_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(gb_rows[0][1], Value(int64_t{10}));
  EXPECT_EQ(gb_rows[0][2], Value(int64_t{1}));
  EXPECT_EQ(gb_rows[1][1], Value(int64_t{20}));
  EXPECT_EQ(gb_rows[2][0], Value(int64_t{2}));

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE up_all (a INT64, b INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO up_all VALUES (1, NULL)");

  const auto up_rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT k, v FROM up_all UNPIVOT INCLUDE NULLS (v FOR k IN (a, b)) "
      "ORDER BY k");
  ASSERT_EQ(up_rows.size(), 2U);
  EXPECT_EQ(up_rows[0][0], Value(std::string("a")));
  EXPECT_EQ(up_rows[0][1], Value(int64_t{1}));
  EXPECT_EQ(up_rows[1][0], Value(std::string("b")));
  EXPECT_TRUE(up_rows[1][1].IsNull());
}

TEST_F(SqlUdfTest, ArrayStructEqualityAndNestedFieldNamesAndCast) {
  const auto eq_rows = RunSql(engine_.get(), context_.get(),
                              "SELECT ARRAY<STRUCT<x INT64>>[STRUCT(5 AS x)] = "
                              "ARRAY<STRUCT<y INT64>>[STRUCT(5 AS y)]");
  ASSERT_EQ(eq_rows.size(), 1U);
  EXPECT_EQ(eq_rows[0][0], Value(int64_t{1}));

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE arr_struct_t (id INT64, a ARRAY<STRUCT<x INT64>>)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO arr_struct_t VALUES "
         "(1, ARRAY<STRUCT<x INT64>>[STRUCT(5 AS x)]), "
         "(2, ARRAY<STRUCT<y INT64>>[STRUCT(5 AS y)])");

  const auto where_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT COUNT(*) FROM arr_struct_t WHERE a = [STRUCT(5 AS r)]");
  ASSERT_EQ(where_rows.size(), 1U);
  EXPECT_EQ(where_rows[0][0], Value(int64_t{2}));

  const auto group_rows = RunSql(engine_.get(), context_.get(),
                                 "SELECT COUNT(DISTINCT a) FROM arr_struct_t");
  ASSERT_EQ(group_rows.size(), 1U);
  EXPECT_EQ(group_rows[0][0], Value(int64_t{1}));

  const auto cast_struct =
      RunSql(engine_.get(), context_.get(),
             "SELECT CAST(STRUCT('x') AS STRUCT<arr STRING>).arr");
  ASSERT_EQ(cast_struct.size(), 1U);
  EXPECT_EQ(cast_struct[0][0], Value("x"));

  const auto nested_ctor = RunSql(engine_.get(), context_.get(),
                                  "SELECT ARRAY<STRUCT<a STRUCT<b "
                                  "INT64>>>[STRUCT(STRUCT(2))][OFFSET(0)].a.b");
  ASSERT_EQ(nested_ctor.size(), 1U);
  EXPECT_EQ(nested_ctor[0][0], Value(int64_t{2}));
}

TEST_F(SqlUdfTest, JsonStrictConvertersPathAndCastFormat) {
  const auto json_nulls =
      RunSql(engine_.get(), context_.get(),
             R"(SELECT JSON_EXTRACT('{"a":null}', '$.a') IS NULL, )"
             R"(JSON_QUERY('null', '$') IS NULL, )"
             R"(JSON_VALUE_ARRAY('[null,2]', '$')[OFFSET(0)] IS NULL, )"
             R"(JSON_EXTRACT('{"a":1}', '$.a.'), )"
             R"(JSON_EXTRACT('[1,2]', '$[-1]') IS NULL)");
  ASSERT_EQ(json_nulls.size(), 1U);
  EXPECT_EQ(json_nulls[0][0], Value(int64_t{1}));
  EXPECT_EQ(json_nulls[0][1], Value(int64_t{1}));
  EXPECT_EQ(json_nulls[0][2], Value(int64_t{1}));
  EXPECT_EQ(json_nulls[0][3], Value("1"));
  EXPECT_EQ(json_nulls[0][4], Value(int64_t{1}));

  auto expect_runtime_error = [&](const std::string& sql) {
    EXPECT_THROW((void)RunSql(engine_.get(), context_.get(), sql),
                 std::runtime_error)
        << sql;
  };
  expect_runtime_error(R"(SELECT JSON_EXTRACT('{"a":1}', '$.a['))");
  expect_runtime_error(R"(SELECT JSON_EXTRACT('{"a":1}', ''))");
  expect_runtime_error(R"(SELECT JSON_EXTRACT('{"a":1}', '$[*]'))");
  expect_runtime_error(R"(SELECT JSON_EXTRACT('{"a":1}', 'lax $.a'))");

  const auto strict_conv =
      RunSql(engine_.get(), context_.get(),
             "SELECT INT64(JSON '1'), FLOAT64(JSON '1.5'), BOOL(JSON 'true'), "
             "SAFE.INT64(JSON '1.9') IS NULL");
  ASSERT_EQ(strict_conv.size(), 1U);
  EXPECT_EQ(strict_conv[0][0], Value(int64_t{1}));
  EXPECT_DOUBLE_EQ(strict_conv[0][1].value.double_value, 1.5);
  EXPECT_EQ(strict_conv[0][2], Value(int64_t{1}));
  EXPECT_EQ(strict_conv[0][3], Value(int64_t{1}));

  expect_runtime_error("SELECT INT64(JSON '1.9')");

  const auto cast_fmt =
      RunSql(engine_.get(), context_.get(),
             R"(SELECT CAST(b'Hello' AS STRING FORMAT 'BASE64'), )"
             R"(CAST(b'\x00\x01\xef\xff' AS STRING FORMAT 'HEX'), )"
             R"(CAST('0001efff' AS BYTES FORMAT 'HEX'), )"
             R"(SAFE_CAST('zzzz' AS BYTES FORMAT 'HEX') IS NULL)");
  ASSERT_EQ(cast_fmt.size(), 1U);
  EXPECT_EQ(cast_fmt[0][0], Value("SGVsbG8="));
  EXPECT_EQ(cast_fmt[0][1], Value("0001efff"));
  EXPECT_EQ(cast_fmt[0][2], Value::Bytes(std::string("\x00\x01\xef\xff", 4)));
  EXPECT_EQ(cast_fmt[0][3], Value(int64_t{1}));

  EXPECT_FALSE(
      engine_
          ->Execute(*context_,
                    "SELECT CAST('06/02/2020 17:00:53' AS TIMESTAMP FORMAT "
                    "'MM/DD/YYYY HH24:MI:SS' AT TIME ZONE 'UTC')")
          .HasValue());
}

TEST_F(SqlUdfTest,
       OnConflictConcurrentInitialInsertDoUpdateNoDuplicatesOrLostUpdates) {
  ASSERT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TABLE oc_race_upd (k INT64 PRIMARY KEY, v INT64)"));
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  constexpr int kThreads = 8;
  constexpr int kKeys = 5;
  constexpr int kItersPerKey = 8;
  std::atomic<int> duplicate_errors{0};
  std::atomic<int> other_errors{0};
  std::atomic<int> total_committed{0};

  for (int key = 1; key <= kKeys; ++key) {
    std::latch start_gate(kThreads);
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    const std::string sql = "INSERT INTO oc_race_upd VALUES (" +
                            std::to_string(key) +
                            ", 1) ON CONFLICT (k) DO UPDATE SET v = v + 1";
    for (int t = 0; t < kThreads; ++t) {
      workers.emplace_back([&]() {
        SqlEngine worker_engine(*database_);
        start_gate.arrive_and_wait();
        for (int iter = 0; iter < kItersPerKey; ++iter) {
          TransactionContext txn = database_->BeginContext();
          StatusOr<QueryResult> res = worker_engine.Execute(txn, sql);
          if (!res.HasValue()) {
            if (res.GetStatus().GetCode() == StatusCode::kDuplicates) {
              duplicate_errors.fetch_add(1, std::memory_order_relaxed);
            } else {
              other_errors.fetch_add(1, std::memory_order_relaxed);
            }
            EXPECT_EQ(txn.Abort(), Status::kSuccess);
            continue;
          }
          (void)res.Value().Drain();
          const Status exec_st = res.Value().GetStatus();
          if (exec_st != Status::kSuccess) {
            if (exec_st.GetCode() == StatusCode::kDuplicates) {
              duplicate_errors.fetch_add(1, std::memory_order_relaxed);
            } else {
              other_errors.fetch_add(1, std::memory_order_relaxed);
            }
            EXPECT_EQ(txn.Abort(), Status::kSuccess);
            continue;
          }
          const Status commit_st = txn.PreCommit();
          if (commit_st != Status::kSuccess) {
            other_errors.fetch_add(1, std::memory_order_relaxed);
            EXPECT_EQ(txn.Abort(), Status::kSuccess);
            continue;
          }
          total_committed.fetch_add(1, std::memory_order_relaxed);
        }
      });
    }
    for (std::thread& worker : workers) {
      worker.join();
    }
  }

  EXPECT_EQ(duplicate_errors.load(), 0);
  EXPECT_EQ(other_errors.load(), 0);
  EXPECT_EQ(total_committed.load(), kThreads * kKeys * kItersPerKey);

  TransactionContext verify_ctx = database_->BeginContext();
  const auto rows = RunSql(engine_.get(), &verify_ctx,
                           "SELECT k, v FROM oc_race_upd ORDER BY k");
  ASSERT_EQ(rows.size(), static_cast<size_t>(kKeys));
  for (int i = 0; i < kKeys; ++i) {
    EXPECT_EQ(rows[i][0], Value(int64_t{i + 1}));
    EXPECT_EQ(rows[i][1], Value(int64_t{kThreads} * kItersPerKey));
  }
}

TEST_F(SqlUdfTest, OnConflictConcurrentInitialInsertDoNothingNoDuplicates) {
  ASSERT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TABLE oc_race_ign (k INT64 PRIMARY KEY, v INT64)"));
  ASSERT_NO_THROW(
      RunSql(engine_.get(), context_.get(),
             "CREATE TABLE oc_race_nontarget (k INT64 PRIMARY KEY, u INT64, "
             "v INT64)"));
  ASSERT_NO_THROW(RunSql(engine_.get(), context_.get(),
                         "CREATE UNIQUE INDEX idx_oc_nontarget_u ON "
                         "oc_race_nontarget (u)"));
  ASSERT_NO_THROW(RunSql(engine_.get(), context_.get(),
                         "INSERT INTO oc_race_nontarget VALUES (1, 100, 1)"));
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  constexpr int kThreads = 8;
  constexpr int kKeys = 10;
  std::atomic<int> duplicate_errors{0};
  std::atomic<int> other_errors{0};
  std::vector<int64_t> inserted_per_key(kKeys, 0);

  for (int key = 1; key <= kKeys; ++key) {
    std::latch start_gate(kThreads);
    std::atomic<int64_t> key_inserted{0};
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    const bool explicit_target = (key % 2 == 1);
    for (int t = 0; t < kThreads; ++t) {
      workers.emplace_back([&, t]() {
        SqlEngine worker_engine(*database_);
        const std::string sql =
            "INSERT INTO oc_race_ign VALUES (" + std::to_string(key) + ", " +
            std::to_string(t) +
            (explicit_target ? ") ON CONFLICT (k) DO NOTHING"
                             : ") ON CONFLICT DO NOTHING");
        start_gate.arrive_and_wait();
        TransactionContext txn = database_->BeginContext();
        StatusOr<QueryResult> res = worker_engine.Execute(txn, sql);
        if (!res.HasValue()) {
          if (res.GetStatus().GetCode() == StatusCode::kDuplicates) {
            duplicate_errors.fetch_add(1, std::memory_order_relaxed);
          } else {
            other_errors.fetch_add(1, std::memory_order_relaxed);
          }
          EXPECT_EQ(txn.Abort(), Status::kSuccess);
          return;
        }
        const int64_t affected = res.Value().AffectedRows();
        const Status exec_st = res.Value().GetStatus();
        if (exec_st != Status::kSuccess) {
          if (exec_st.GetCode() == StatusCode::kDuplicates) {
            duplicate_errors.fetch_add(1, std::memory_order_relaxed);
          } else {
            other_errors.fetch_add(1, std::memory_order_relaxed);
          }
          EXPECT_EQ(txn.Abort(), Status::kSuccess);
          return;
        }
        const Status commit_st = txn.PreCommit();
        if (commit_st != Status::kSuccess) {
          other_errors.fetch_add(1, std::memory_order_relaxed);
          EXPECT_EQ(txn.Abort(), Status::kSuccess);
          return;
        }
        key_inserted.fetch_add(affected, std::memory_order_relaxed);
      });
    }
    for (std::thread& worker : workers) {
      worker.join();
    }
    inserted_per_key[key - 1] = key_inserted.load();
  }

  EXPECT_EQ(duplicate_errors.load(), 0);
  EXPECT_EQ(other_errors.load(), 0);
  for (int i = 0; i < kKeys; ++i) {
    EXPECT_EQ(inserted_per_key[i], 1) << "key=" << (i + 1);
  }

  TransactionContext verify_ctx = database_->BeginContext();
  const auto rows =
      RunSql(engine_.get(), &verify_ctx, "SELECT COUNT(*) FROM oc_race_ign");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{kKeys}));

  // A conflict on a non-target UNIQUE constraint must still surface
  // kDuplicates rather than being swallowed by ON CONFLICT (k).
  TransactionContext nontarget_ctx = database_->BeginContext();
  StatusOr<QueryResult> nontarget_res =
      engine_->Execute(nontarget_ctx,
                       "INSERT INTO oc_race_nontarget VALUES (2, 100, 2) "
                       "ON CONFLICT (k) DO UPDATE SET v = v + 1");
  ASSERT_TRUE(nontarget_res.HasValue());
  (void)nontarget_res.Value().Drain();
  EXPECT_EQ(nontarget_res.Value().GetStatus().GetCode(),
            StatusCode::kDuplicates);
  EXPECT_EQ(nontarget_ctx.Abort(), Status::kSuccess);
}

TEST_F(SqlUdfTest, ExplainGroupedPipelineReportsRealStagesAndRoute) {
  struct ScopedExecEngineReset {
    std::optional<std::string> prev;
    ScopedExecEngineReset() {
      const char* cur = ::tinylamb::platform::GetEnv("TINYLAMB_EXEC_ENGINE");
      if (cur != nullptr) {
        prev = std::string(cur);
      }
      ::tinylamb::platform::UnsetEnv("TINYLAMB_EXEC_ENGINE");
    }
    ScopedExecEngineReset(const ScopedExecEngineReset&) = delete;
    ScopedExecEngineReset& operator=(const ScopedExecEngineReset&) = delete;
    ScopedExecEngineReset(ScopedExecEngineReset&&) = delete;
    ScopedExecEngineReset& operator=(ScopedExecEngineReset&&) = delete;
    ~ScopedExecEngineReset() {
      if (prev.has_value()) {
        ::tinylamb::platform::SetEnv("TINYLAMB_EXEC_ENGINE", prev->c_str(), 1);
      } else {
        ::tinylamb::platform::UnsetEnv("TINYLAMB_EXEC_ENGINE");
      }
    }
  } exec_engine_guard;

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE expl_pipe_o (k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE expl_pipe_d (k INT64, tag STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO expl_pipe_o VALUES (1, 10), (1, 20), (2, 5)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO expl_pipe_d VALUES (1, 'a'), (2, 'b')");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginReadOnlyContext();
  const auto explain_text = [&](const std::string& sql) {
    const auto rows = RunSql(engine_.get(), &ro, sql);
    std::string out;
    for (const Row& row : rows) {
      if (!out.empty()) {
        out.push_back('\n');
      }
      out.append(row[0].AsStringView());
    }
    return out;
  };
  const auto count_lines_with_prefix = [](const std::string& text,
                                          std::string_view prefix) {
    size_t count = 0;
    size_t pos = 0;
    while (pos < text.size()) {
      const size_t end = text.find('\n', pos);
      const std::string_view line =
          end == std::string::npos
              ? std::string_view(text).substr(pos)
              : std::string_view(text).substr(pos, end - pos);
      if (line.starts_with(prefix)) {
        ++count;
      }
      if (end == std::string::npos) {
        break;
      }
      pos = end + 1;
    }
    return count;
  };
  const std::string grouped_sql =
      "SELECT d.tag, SUM(o.v) AS total "
      "FROM expl_pipe_o o JOIN expl_pipe_d d ON o.k = d.k "
      "GROUP BY d.tag HAVING SUM(o.v) > 0 ORDER BY total DESC LIMIT 1";

  const std::string explain_grouped = explain_text("EXPLAIN " + grouped_sql);
  const std::string analyze_grouped =
      explain_text("EXPLAIN ANALYZE " + grouped_sql);
  const std::string pipeline_grouped =
      explain_text("EXPLAIN PIPELINE " + grouped_sql);
  const std::string explain_join_pipe = explain_text(
      "EXPLAIN SELECT o.k, o.v FROM expl_pipe_o o JOIN expl_pipe_d d "
      "ON o.k = d.k ORDER BY o.v DESC LIMIT 1");
  const std::string explain_setop_pipe = explain_text(
      "EXPLAIN SELECT k FROM expl_pipe_o UNION ALL SELECT k FROM expl_pipe_d "
      "ORDER BY k LIMIT 2");
  const std::string explain_unnest_pipe =
      explain_text("EXPLAIN SELECT x FROM UNNEST([1, 2, 3]) AS x WHERE x > 1");

  EXPECT_NE(explain_grouped.find("op=reduce"), std::string::npos)
      << explain_grouped;
  EXPECT_NE(explain_grouped.find("HashAggregate"), std::string::npos)
      << explain_grouped;
  EXPECT_NE(explain_grouped.find("TopN"), std::string::npos) << explain_grouped;
  EXPECT_EQ(explain_grouped.find(
                "Relational Physical Plan (heuristic estimate; not selected)"),
            std::string::npos)
      << explain_grouped;
  EXPECT_EQ(explain_grouped.find("(heuristic estimate; selected route)"),
            std::string::npos)
      << explain_grouped;
  EXPECT_NE(analyze_grouped.find("op=reduce"), std::string::npos)
      << analyze_grouped;
  EXPECT_NE(analyze_grouped.find("HashAggregate"), std::string::npos)
      << analyze_grouped;
  EXPECT_NE(analyze_grouped.find("legacy_source_ms=0"), std::string::npos)
      << analyze_grouped;
  EXPECT_EQ(analyze_grouped.find("(heuristic estimate; selected route)"),
            std::string::npos)
      << analyze_grouped;
  EXPECT_EQ(count_lines_with_prefix(analyze_grouped, "Pipeline: "), 1U)
      << analyze_grouped;
  EXPECT_NE(pipeline_grouped.find("Stage 0"), std::string::npos)
      << pipeline_grouped;
  EXPECT_NE(pipeline_grouped.find("op=reduce"), std::string::npos)
      << pipeline_grouped;
  EXPECT_NE(pipeline_grouped.find("Pipeline:"), std::string::npos)
      << pipeline_grouped;
  EXPECT_NE(explain_join_pipe.find("TopN (limit=1"), std::string::npos)
      << explain_join_pipe;
  EXPECT_NE(explain_setop_pipe.find("TopN (limit=2"), std::string::npos)
      << explain_setop_pipe;
  EXPECT_NE(explain_setop_pipe.find("SetOperation"), std::string::npos)
      << explain_setop_pipe;
  EXPECT_FALSE(explain_unnest_pipe.empty());
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(SqlUdfTest,
       StructuralRewritesClearCandidateWithoutPoisoningVolatileCache) {
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession cache_scope(&session);

  RunSql(engine_.get(), context_.get(), "CREATE TABLE rw_a (k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE rw_b (k INT64, w INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE rw_c (cid INT64, u INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO rw_a VALUES (1, 10), (2, 20)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO rw_b VALUES (1, 100), (2, 200)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO rw_c VALUES (7, 100), (8, 200)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginReadOnlyContext();
  const std::string pullup_sql_1 =
      "SELECT a.k, a.v, b.w, c.u "
      "FROM rw_a a LEFT JOIN rw_b b ON a.k = b.k AND b.w = 100 "
      "JOIN rw_c c ON c.u = 100 ORDER BY a.k";
  const std::string pullup_sql_2 =
      "SELECT a.k, a.v, b.w, c.u "
      "FROM rw_a a LEFT JOIN rw_b b ON a.k = b.k AND b.w = 200 "
      "JOIN rw_c c ON c.u = 100 ORDER BY a.k";
  const std::string sum_union_sql =
      "SELECT SUM(s) FROM ("
      "  SELECT SUM(v) AS s FROM rw_a WHERE k = 1 "
      "  UNION ALL "
      "  SELECT SUM(v) AS s FROM rw_a WHERE k = 1"
      ") sub";
  const SqlTemplate pullup_tpl = ExtractSqlTemplate(pullup_sql_1);
  const SqlTemplate sum_union_tpl = ExtractSqlTemplate(sum_union_sql);

  const auto pullup_rows_1 = RunSql(engine_.get(), &ro, pullup_sql_1);
  const auto pullup_rows_2 = RunSql(engine_.get(), &ro, pullup_sql_2);
  const auto sum_union_rows = RunSql(engine_.get(), &ro, sum_union_sql);

  EXPECT_EQ(pullup_rows_1,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10}),
                                   Value(int64_t{100}), Value(int64_t{100})}),
                              Row({Value(int64_t{2}), Value(int64_t{20}),
                                   Value(), Value(int64_t{100})})}));
  EXPECT_EQ(
      pullup_rows_2,
      (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10}), Value(),
                             Value(int64_t{100})}),
                        Row({Value(int64_t{2}), Value(int64_t{20}),
                             Value(int64_t{200}), Value(int64_t{100})})}));
  EXPECT_EQ(sum_union_rows, (std::vector<Row>{Row({Value(int64_t{20})})}));
  EXPECT_FALSE(IsVolatileSpecializedPlan(pullup_tpl.fingerprint));
  EXPECT_FALSE(IsVolatileSpecializedPlan(sum_union_tpl.fingerprint));
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(SqlUdfTest, StandardSqlTypesAndPredicates) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE std_types ("
         "a SMALLINT, "
         "b DOUBLE PRECISION, "
         "c FLOAT(2), "
         "d FLOAT(40), "
         "e DEC(6, 2), "
         "f DEC, "
         "g CHARACTER(8), "
         "h CHARACTER VARYING(16), "
         "i CHAR VARYING(16), "
         "j TIMESTAMP WITHOUT TIME ZONE, "
         "k TIMESTAMP WITH TIME ZONE, "
         "l TIME WITHOUT TIME ZONE, "
         "m TIME WITH TIME ZONE)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO std_types VALUES ("
         "10, 1.5, 2.5, 3.5, 12.34, 5, 'a%b', 'foo', "
         "'bar', DATETIME '2016-03-26 01:02:03', "
         "TIMESTAMP '2016-03-26 01:02:03+00', "
         "TIME '01:02:03', TIME '01:02:03')");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO std_types VALUES ("
         "20, 2.5, 3.5, 4.5, 23.45, 6, 'axxb', 'oo', "
         "'baz', DATETIME '2016-03-26 01:02:03', "
         "TIMESTAMP '2016-03-26 01:02:03+00', "
         "TIME '01:02:03', TIME '01:02:03')");

  const auto cast_dt = RunSql(
      engine_.get(), context_.get(),
      "SELECT CAST('2016-03-26 01:02:03' AS TIMESTAMP WITHOUT TIME ZONE), "
      "CAST(CAST('2016-03-26 01:02:03' AS TIMESTAMP WITHOUT TIME ZONE) AS "
      "DATE), "
      "CAST(CAST('2016-03-26 01:02:03' AS TIMESTAMP WITHOUT TIME ZONE) AS "
      "VARCHAR), "
      "CAST(42 AS SMALLINT), CAST(12.5 AS DEC(5, 1)), CAST('hi' AS "
      "CHARACTER(4))");
  const auto agg_all = RunSql(
      engine_.get(), context_.get(),
      "SELECT AVG(ALL a), COUNT(ALL a), SUM(ALL a), MIN(ALL a), MAX(ALL a) "
      "FROM std_types");
  const auto between_sym =
      RunSql(engine_.get(), context_.get(),
             "SELECT a FROM std_types WHERE a BETWEEN SYMMETRIC 15 AND 5");
  const auto not_between_sym =
      RunSql(engine_.get(), context_.get(),
             "SELECT a FROM std_types WHERE a NOT BETWEEN SYMMETRIC 15 AND 5");
  const auto between_asym =
      RunSql(engine_.get(), context_.get(),
             "SELECT a FROM std_types WHERE a BETWEEN ASYMMETRIC 5 AND 15");
  const auto like_esc =
      RunSql(engine_.get(), context_.get(),
             "SELECT g FROM std_types WHERE g LIKE 'a!%b' ESCAPE '!'");
  const auto not_like_esc =
      RunSql(engine_.get(), context_.get(),
             "SELECT g FROM std_types WHERE g NOT LIKE 'a!%b' ESCAPE '!'");
  const auto cur_tm = RunSql(engine_.get(), context_.get(),
                             "SELECT CURRENT_TIME(0), CURRENT_TIMESTAMP(0)");

  ASSERT_EQ(cast_dt.size(), 1U);
  EXPECT_EQ(cast_dt[0][0].type, ValueType::kDatetime);
  EXPECT_EQ(cast_dt[0][1].type, ValueType::kDate);
  EXPECT_EQ(cast_dt[0][2], Value("2016-03-26 01:02:03"));
  EXPECT_EQ(cast_dt[0][3], Value(int64_t{42}));
  EXPECT_EQ(cast_dt[0][5], Value("hi"));
  EXPECT_EQ(
      agg_all,
      (std::vector<Row>{Row({Value(15.0), Value(int64_t{2}), Value(int64_t{30}),
                             Value(int64_t{10}), Value(int64_t{20})})}));
  EXPECT_EQ(between_sym, (std::vector<Row>{Row({Value(int64_t{10})})}));
  EXPECT_EQ(not_between_sym, (std::vector<Row>{Row({Value(int64_t{20})})}));
  EXPECT_EQ(between_asym, (std::vector<Row>{Row({Value(int64_t{10})})}));
  EXPECT_EQ(like_esc, (std::vector<Row>{Row({Value("a%b")})}));
  EXPECT_EQ(not_like_esc, (std::vector<Row>{Row({Value("axxb")})}));
  ASSERT_EQ(cur_tm.size(), 1U);
  EXPECT_EQ(cur_tm[0][0].type, ValueType::kTime);
  EXPECT_EQ(cur_tm[0][1].type, ValueType::kTimestamp);
}

TEST_F(SqlUdfTest, StandardDdlConstraintsAndAlterTableAddColumn) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ddl_parent ("
         "a INT CONSTRAINT c_nn NOT NULL, "
         "b INT NOT NULL, "
         "CONSTRAINT c_uab UNIQUE (a, b))");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ddl_child ("
         "c INT NOT NULL, "
         "d INT NOT NULL, "
         "CONSTRAINT c_fk FOREIGN KEY (c, d) REFERENCES ddl_parent (b, a) "
         "ON DELETE NO ACTION ON UPDATE NO ACTION)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ddl_inline ("
         "id INT CONSTRAINT c_pk PRIMARY KEY, "
         "u INT CONSTRAINT c_u UNIQUE, "
         "v INT CONSTRAINT c_ck CHECK (v > 0))");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ddl_comp_pk ("
         "x INT NOT NULL, y INT NOT NULL, "
         "CONSTRAINT c_cpk PRIMARY KEY (x, y))");
  RunSql(engine_.get(), context_.get(), "INSERT INTO ddl_parent VALUES (1, 2)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO ddl_child VALUES (2, 1)");
  RunSql(
      engine_.get(), context_.get(),
      "INSERT INTO ddl_inline VALUES (1, 10, 5), (2, NULL, 6), (3, NULL, 7)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ddl_comp_pk VALUES (1, 1)");

  EXPECT_THROW(RunSql(engine_.get(), context_.get(),
                      "INSERT INTO ddl_parent VALUES (1, 2)"),
               std::runtime_error);
  EXPECT_THROW(RunSql(engine_.get(), context_.get(),
                      "INSERT INTO ddl_child VALUES (9, 9)"),
               std::runtime_error);
  EXPECT_THROW(RunSql(engine_.get(), context_.get(),
                      "INSERT INTO ddl_inline VALUES (4, 10, 5)"),
               std::runtime_error);
  EXPECT_THROW(RunSql(engine_.get(), context_.get(),
                      "INSERT INTO ddl_inline VALUES (5, 20, 0)"),
               std::runtime_error);
  EXPECT_THROW(RunSql(engine_.get(), context_.get(),
                      "INSERT INTO ddl_comp_pk VALUES (1, 1)"),
               std::runtime_error);

  RunSql(engine_.get(), context_.get(), "CREATE TABLE alter_t (a INT)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO alter_t VALUES (1), (2)");
  RunSql(engine_.get(), context_.get(), "ALTER TABLE alter_t ADD b INT");
  RunSql(engine_.get(), context_.get(),
         "ALTER TABLE alter_t ADD COLUMN c INT DEFAULT 7");
  RunSql(engine_.get(), context_.get(),
         "ALTER TABLE alter_t ADD COLUMN IF NOT EXISTS c INT");

  EXPECT_THROW(RunSql(engine_.get(), context_.get(),
                      "ALTER TABLE alter_t ADD COLUMN d INT NOT NULL"),
               std::runtime_error);
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT a, b, c FROM alter_t ORDER BY a");

  EXPECT_EQ(rows, (std::vector<Row>{
                      Row({Value(int64_t{1}), Value(), Value(int64_t{7})}),
                      Row({Value(int64_t{2}), Value(), Value(int64_t{7})})}));
}

}  // namespace tinylamb
