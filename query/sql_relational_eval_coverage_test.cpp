/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Coverage tests for scalar functions implemented only in the relational AST
// evaluator (executor/detail/expression_eval.cpp TryEvaluateFunction): the
// EXTRACT part family, date_trunc, date_bucket, DATE(), array_first, and the
// safe_* overflow family.  Expectations were pinned against the engine.

#include <gtest/gtest.h>

#include <cstdint>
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

class SqlRelationalEvalCoverageTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ =
        Database::Create("sql_relational_eval_coverage_test-" + RandomString())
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
  void ExpectScalar(const std::string& sql, const Value& expected) {
    SCOPED_TRACE(sql);
    const auto rows = RunSql(engine_.get(), context_.get(), sql);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], expected);
  }
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(SqlRelationalEvalCoverageTest, ExtractPartFamily) {
  ExpectScalar("SELECT extract_week(DATE '2026-01-01')", Value(int64_t{0}));
  ExpectScalar("SELECT extract_dayofweek(DATE '2026-09-18')",
               Value(int64_t{6}));
  ExpectScalar("SELECT extract_dayofyear(DATE '2026-09-18')",
               Value(int64_t{261}));
  ExpectScalar("SELECT extract_isoyear(DATE '2026-01-01')",
               Value(int64_t{2026}));
  ExpectScalar("SELECT extract_hour(TIMESTAMP '2026-09-18 05:06:07+00')",
               Value(int64_t{5}));
  ExpectScalar("SELECT extract_minute(TIMESTAMP '2026-09-18 05:06:07+00')",
               Value(int64_t{6}));
  ExpectScalar("SELECT extract_second(TIMESTAMP '2026-09-18 05:06:07+00')",
               Value(int64_t{7}));
  ExpectScalar(
      "SELECT extract_millisecond(TIMESTAMP '2026-09-18 05:06:07.123456+00')",
      Value(int64_t{123}));
  ExpectScalar(
      "SELECT extract_microsecond(TIMESTAMP '2026-09-18 05:06:07.123456+00')",
      Value(int64_t{123456}));
  ExpectScalar(
      "SELECT extract_nanosecond(TIMESTAMP '2026-09-18 05:06:07.123456789+00')",
      Value(int64_t{123456789}));
  // WEEKDAY: Monday = 1 ... Sunday = 7 (distinct from DAYOFWEEK's
  // Sunday = 1 ... Saturday = 7). 2026-01-01 is a Thursday.
  ExpectScalar("SELECT extract_weekday(DATE '2026-01-01')", Value(int64_t{4}));
  ExpectScalar("SELECT extract_weekday(DATE '2026-01-04')", Value(int64_t{7}));
  ExpectScalar("SELECT extract_weekday(DATE '2026-01-05')", Value(int64_t{1}));
  ExpectScalar("SELECT EXTRACT(WEEKDAY FROM DATE '2026-01-01')",
               Value(int64_t{4}));
}

TEST_F(SqlRelationalEvalCoverageTest, DatePartPlainFunctionAliases) {
  // The plain-function spellings lower to the extract_* family.
  ExpectScalar("SELECT DAY(DATE '2026-01-01')", Value(int64_t{1}));
  ExpectScalar("SELECT MONTH(DATE '2026-01-01')", Value(int64_t{1}));
  ExpectScalar("SELECT YEAR(DATE '2026-01-01')", Value(int64_t{2026}));
  ExpectScalar("SELECT QUARTER(DATE '2026-09-18')", Value(int64_t{3}));
  ExpectScalar("SELECT DAYOFWEEK(DATE '2026-01-01')", Value(int64_t{5}));
  ExpectScalar("SELECT DAYOFYEAR(DATE '2026-09-18')", Value(int64_t{261}));
  ExpectScalar("SELECT WEEKDAY(DATE '2026-01-01')", Value(int64_t{4}));
  ExpectScalar("SELECT WEEK(DATE '2026-01-01')", Value(int64_t{0}));
  ExpectScalar("SELECT ISOWEEK(DATE '2026-01-01')", Value(int64_t{1}));
  ExpectScalar("SELECT ISOYEAR(DATE '2026-01-01')", Value(int64_t{2026}));
  // GROUP BY over the aliased spelling shares the extract path: Sunday (7)
  // is selected by the HAVING filter below.
  ExpectScalar(
      "SELECT COUNT(*) FROM (SELECT WEEKDAY(d), COUNT(*) FROM (SELECT"
      " DATE '2026-01-04' d UNION ALL SELECT DATE '2026-01-05')"
      " GROUP BY WEEKDAY(d) HAVING WEEKDAY(d) = 7)",
      Value(int64_t{1}));
}

TEST_F(SqlRelationalEvalCoverageTest, DateTruncAndDateBucket) {
  ExpectScalar("SELECT date_trunc(DATE '2026-09-18', 'MONTH')",
               Value::Date("2026-09-01"));
  ExpectScalar("SELECT date_trunc(DATE '2026-09-18', 'YEAR')",
               Value::Date("2026-01-01"));
  ExpectScalar("SELECT date_bucket(DATE '2026-09-18', INTERVAL '1' MONTH)",
               Value::Date("2026-09-01"));
  ExpectScalar("SELECT date_bucket(DATE '2026-01-15', INTERVAL '1' MONTH)",
               Value::Date("2026-01-01"));
}

TEST_F(SqlRelationalEvalCoverageTest, DateAndArrayFirstHelpers) {
  ExpectScalar("SELECT DATE('2026-01-02')", Value::Date("2026-01-02"));
  ExpectScalar("SELECT array_first([4, 5, 6])", Value(int64_t{4}));
  ExpectScalar("SELECT array_first([DATE '2026-03-04'])",
               Value::Date("2026-03-04"));
  EXPECT_THROW(RunSql(engine_.get(), context_.get(), "SELECT array_first([])"),
               std::runtime_error);
}

TEST_F(SqlRelationalEvalCoverageTest, SafeMultiplyOverflow) {
  ExpectScalar("SELECT safe_multiply(3, 4)", Value(int64_t{12}));
  ExpectScalar("SELECT safe_multiply(9223372036854775807, 2) IS NULL",
               Value(true));
  ExpectScalar("SELECT safe_multiply(-3, 4)", Value(int64_t{-12}));
}

TEST_F(SqlRelationalEvalCoverageTest, LikeThroughRelationalContext) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE lk (s STRING)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO lk (s) VALUES ('abc'), ('xbc')");
  const char* kSetOp =
      "SELECT s FROM (SELECT s FROM lk UNION ALL SELECT s FROM lk) z WHERE ";
  // LIKE patterns evaluated over a set operation route through the
  // relational fallback evaluator.
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), std::string(kSetOp) + "s LIKE 'a%'")
          .size(),
      2U);
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), std::string(kSetOp) + "s LIKE 'x%'")
          .size(),
      2U);
  EXPECT_EQ(RunSql(engine_.get(), context_.get(),
                   std::string(kSetOp) + "s LIKE '_bc'")
                .size(),
            4U);
  EXPECT_EQ(RunSql(engine_.get(), context_.get(),
                   std::string(kSetOp) + "s LIKE 'a__'")
                .size(),
            2U);
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), std::string(kSetOp) + "s LIKE '%'")
          .size(),
      4U);
}

TEST_F(SqlRelationalEvalCoverageTest,
       ExpressionEquiJoinKeyLiftingPlansHashJoinAndPreservesOverflowSemantics) {
  RunSql(
      engine_.get(), context_.get(),
      "CREATE TABLE ej_l (id INT64, grp INT64, k INT64, s STRING, d DOUBLE)");
  RunSql(
      engine_.get(), context_.get(),
      "CREATE TABLE ej_r (id INT64, grp INT64, k INT64, s STRING, d DOUBLE)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ej_empty (id INT64, grp INT64, k INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ej_l VALUES "
         "(1, 10, 100, 'Alpha', 1.5), "
         "(2, 10, 200, 'Beta', 2.5), "
         "(3, 20, NULL, 'Gamma', NULL)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ej_r VALUES "
         "(11, 10, 152, 'ALPHA', 0.5), "
         "(12, 10, 253, 'beta', 1.5), "
         "(13, 20, NULL, 'other', NULL)");

  auto explain_str = [&](const std::string& sql) {
    const auto rows = RunSql(engine_.get(), context_.get(), "EXPLAIN " + sql);
    std::string out;
    for (const Row& r : rows) {
      if (r.Count() > 0 && !r[0].IsNull()) {
        out += r[0].AsStringView();
        out += '\n';
      }
    }
    return out;
  };

  // 1. Non-throwing expression equi-join: LOWER(l.s) = LOWER(r.s) -> HashJoin
  // on non-trivial table cardinality (3-row tables legitimately pick BNL).
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ej_sl (id INT64, s STRING)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ej_sr (id INT64, s STRING)");
  {
    std::string il = "INSERT INTO ej_sl VALUES ";
    std::string ir = "INSERT INTO ej_sr VALUES ";
    for (int i = 0; i < 40; ++i) {
      if (i > 0) {
        il += ',';
        ir += ',';
      }
      il += "(" + std::to_string(i) + ",'Key_" + std::to_string(i) + "')";
      ir += "(" + std::to_string(i + 100) + ",'KEY_" + std::to_string(i) + "')";
    }
    RunSql(engine_.get(), context_.get(), il);
    RunSql(engine_.get(), context_.get(), ir);
  }
  ASSERT_EQ(database_->RefreshStatistics(*context_, "ej_sl"), Status::kSuccess);
  ASSERT_EQ(database_->RefreshStatistics(*context_, "ej_sr"), Status::kSuccess);
  const std::string q_lower =
      "SELECT l.id, r.id FROM ej_sl l JOIN ej_sr r ON LOWER(l.s) = LOWER(r.s) "
      "ORDER BY l.id, r.id";
  const std::string exp_lower = explain_str(q_lower);
  EXPECT_NE(exp_lower.find("HashJoin"), std::string::npos) << exp_lower;
  EXPECT_EQ(exp_lower.find("CrossJoin"), std::string::npos) << exp_lower;
  EXPECT_EQ(exp_lower.find("BatchNestedLoopJoin"), std::string::npos)
      << exp_lower;
  EXPECT_EQ(RunSql(engine_.get(), context_.get(), q_lower).size(), 40U);

  // 2. Single-key affine arithmetic join: l.k = r.k - 52 -> HashJoin (no
  // Cross).
  const std::string q_affine =
      "SELECT l.id, r.id FROM ej_l l JOIN ej_r r ON l.k = r.k - 52 "
      "ORDER BY l.id, r.id";
  const std::string exp_affine = explain_str(q_affine);
  EXPECT_NE(exp_affine.find("HashJoin"), std::string::npos) << exp_affine;
  EXPECT_EQ(exp_affine.find("CrossJoin"), std::string::npos) << exp_affine;
  EXPECT_EQ(RunSql(engine_.get(), context_.get(), q_affine),
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{11})})}));

  // 3. Composite key (grp + affine) + DOUBLE arithmetic + LEFT/SEMI/ANTI joins.
  const std::string q_comp =
      "SELECT l.id, r.id FROM ej_l l JOIN ej_r r "
      "ON l.grp = r.grp AND l.k = r.k - 53 ORDER BY l.id, r.id";
  EXPECT_EQ(RunSql(engine_.get(), context_.get(), q_comp),
            (std::vector<Row>{Row({Value(int64_t{2}), Value(int64_t{12})})}));

  const std::string q_dbl =
      "SELECT l.id, r.id FROM ej_l l JOIN ej_r r ON l.d = r.d + 1.0 "
      "ORDER BY l.id, r.id";
  EXPECT_EQ(RunSql(engine_.get(), context_.get(), q_dbl),
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{11})}),
                              Row({Value(int64_t{2}), Value(int64_t{12})})}));

  const std::string q_left =
      "SELECT l.id, r.id FROM ej_l l LEFT JOIN ej_r r ON l.k = r.k - 52 "
      "ORDER BY l.id";
  EXPECT_EQ(RunSql(engine_.get(), context_.get(), q_left),
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{11})}),
                              Row({Value(int64_t{2}), Value()}),
                              Row({Value(int64_t{3}), Value()})}));

  const std::string q_exists =
      "SELECT l.id FROM ej_l l WHERE EXISTS "
      "(SELECT 1 FROM ej_r r WHERE l.k = r.k - 52) ORDER BY l.id";
  EXPECT_EQ(RunSql(engine_.get(), context_.get(), q_exists),
            (std::vector<Row>{Row({Value(int64_t{1})})}));

  // 4. Strict SQL overflow semantics on INT64_MIN - 52:
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ej_ovf (id INT64, grp INT64, k INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ej_ovf VALUES (99, 999, -9223372036854775808)");

  // 4a. Empty opposite side -> 0 pairs evaluated -> NO error!
  EXPECT_TRUE(RunSql(engine_.get(), context_.get(),
                     "SELECT e.id, o.id FROM ej_empty e JOIN ej_ovf o "
                     "ON e.k = o.k - 52")
                  .empty());
  EXPECT_TRUE(RunSql(engine_.get(), context_.get(),
                     "SELECT o.id, e.id FROM ej_ovf o JOIN ej_empty e "
                     "ON o.k - 52 = e.k")
                  .empty());

  // 4b. Non-empty opposite side, single key -> MUST throw overflow!
  EXPECT_THROW((void)RunSql(engine_.get(), context_.get(),
                            "SELECT l.id, o.id FROM ej_l l JOIN ej_ovf o "
                            "ON l.k = o.k - 52"),
               std::runtime_error);
  EXPECT_THROW((void)RunSql(engine_.get(), context_.get(),
                            "SELECT o.id, l.id FROM ej_ovf o JOIN ej_l l "
                            "ON o.k - 52 = l.k"),
               std::runtime_error);

  // 4c. Composite key with non-matching grp (999 vs 10/20) -> NO error!
  EXPECT_TRUE(RunSql(engine_.get(), context_.get(),
                     "SELECT l.id, o.id FROM ej_l l JOIN ej_ovf o "
                     "ON l.grp = o.grp AND l.k = o.k - 52")
                  .empty());
  EXPECT_TRUE(RunSql(engine_.get(), context_.get(),
                     "SELECT o.id, l.id FROM ej_ovf o JOIN ej_l l "
                     "ON o.grp = l.grp AND o.k - 52 = l.k")
                  .empty());

  // 4d. Composite key with MATCHING grp (10 == 10) -> MUST throw overflow!
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ej_ovf VALUES (100, 10, -9223372036854775808)");
  EXPECT_THROW((void)RunSql(engine_.get(), context_.get(),
                            "SELECT l.id, o.id FROM ej_l l JOIN ej_ovf o "
                            "ON l.grp = o.grp AND l.k = o.k - 52"),
               std::runtime_error);
  EXPECT_THROW((void)RunSql(engine_.get(), context_.get(),
                            "SELECT o.id, l.id FROM ej_ovf o JOIN ej_l l "
                            "ON o.grp = l.grp AND o.k - 52 = l.k"),
               std::runtime_error);

  // 5. Derived UINT64 expression (IF(id < 0, NULL, id)) preserves unsigned
  // schema metadata so mixed INT64 = UINT64 - 1 is never rewritten to signed
  // SAFE_SUBTRACT (regression for GoogleSQL compliance join_queries.test).
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ej_u64 AS "
         "SELECT CAST(9223372036854775807 AS INT64) AS primary_key, "
         "       CAST(9223372036854775808 AS UINT64) AS id "
         "UNION ALL SELECT 0, 9223372036854775807 "
         "UNION ALL SELECT -1, 0");
  auto u64_rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT T1.primary_key, T2.id FROM ej_u64 AS T1 "
      "FULL OUTER JOIN (SELECT IF(id < 0, NULL, id) AS id FROM ej_u64) AS T2 "
      "ON T1.primary_key = T2.id - 1 "
      "ORDER BY T1.primary_key NULLS LAST, T2.id NULLS LAST");
  ASSERT_EQ(u64_rows.size(), 4U);
  EXPECT_EQ(u64_rows[0][0].value.int_value, -1);
  EXPECT_EQ(u64_rows[0][1].value.int_value, 0);
  EXPECT_TRUE(u64_rows[0][1].IsUnsigned());
  EXPECT_EQ(u64_rows[1][0].value.int_value, 0);
  EXPECT_TRUE(u64_rows[1][1].IsNull());
  EXPECT_EQ(u64_rows[2][0].value.int_value, 9223372036854775807LL);
  EXPECT_EQ(static_cast<uint64_t>(u64_rows[2][1].value.int_value),
            9223372036854775808ULL);
  EXPECT_TRUE(u64_rows[3][0].IsNull());
  EXPECT_EQ(u64_rows[3][1].value.int_value, 9223372036854775807LL);
}

}  // namespace tinylamb
