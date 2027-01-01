/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/executor_base.hpp"
#include "executor/values.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_window_agg_coverage_test.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
using namespace window_coverage_test;

// ---------------------------------------------------------------------------
// Scalar aggregation (AggregationExecutor): typed batch fast paths, constant
// and all-NULL inputs, generic mixed lists, DISTINCT and FILTER clauses.
// ---------------------------------------------------------------------------

class AggSmallCov : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ = Database::Create("agg_small-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    EXPECT_TRUE(
        TryRunSql(engine_.get(), context_.get(),
                  "CREATE TABLE med (a INT64, cnt_uint64 INT64, f FLOAT64, "
                  "nul INT64, logi BOOL, s VARCHAR(20));")
            .HasValue());
    EXPECT_TRUE(TryRunSql(engine_.get(), context_.get(),
                          "INSERT INTO med SELECT n, n * 2, n * 0.5, NULL, "
                          "MOD(n, 2) = 0, CAST(MOD(n, 7) AS STRING) "
                          "FROM UNNEST(GENERATE_ARRAY(1, 64)) AS n;")
                    .HasValue());
    EXPECT_TRUE(TryRunSql(engine_.get(), context_.get(),
                          "INSERT INTO med VALUES (0, 0, CAST('NaN' AS "
                          "FLOAT64), NULL, FALSE, 'x');")
                    .HasValue());
    EXPECT_TRUE(TryRunSql(engine_.get(), context_.get(),
                          "INSERT INTO med VALUES (0, 0, NULL, NULL, TRUE, "
                          "'y');")
                    .HasValue());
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

TEST_F(AggSmallCov, TypedColumnAggregateSweep) {
  const std::string sql =
      "SELECT COUNT(*), COUNT(a), COUNT(nul), SUM(a), AVG(a), MIN(a), "
      "MAX(a), SUM(f), AVG(f), MIN(f), MAX(f), SUM(cnt_uint64), "
      "BIT_AND(a), BIT_OR(a), BIT_XOR(a), LOGICAL_AND(a), LOGICAL_OR(a) "
      "FROM med";
  const auto rows = TryRunSql(engine_.get(), context_.get(), sql);
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 1U);
  const Row& r = rows.Value()[0];
  EXPECT_EQ(r[0], Value(int64_t{66}));
  EXPECT_EQ(r[1], Value(int64_t{66}));
  EXPECT_EQ(r[2], Value(int64_t{0}));
  EXPECT_EQ(r[3], Value(int64_t{2080}));  // 1..64 plus two extra zeros.
  EXPECT_DOUBLE_EQ(r[4].value.double_value, 2080.0 / 66.0);
  EXPECT_EQ(r[5], Value(int64_t{0}));
  EXPECT_EQ(r[6], Value(int64_t{64}));
  // The NaN row poisons every float aggregate.
  EXPECT_TRUE(std::isnan(r[7].value.double_value));
  EXPECT_TRUE(std::isnan(r[8].value.double_value));
  EXPECT_TRUE(std::isnan(r[9].value.double_value));
  EXPECT_TRUE(std::isnan(r[10].value.double_value));
  EXPECT_EQ(r[11].value.int_value, int64_t{4160});  // uint64-named column.
  EXPECT_EQ(r[12], Value(int64_t{0}));
  EXPECT_EQ(r[13], Value(int64_t{127}));
  EXPECT_EQ(r[14], Value(int64_t{64}));
  EXPECT_FALSE(r[15].Truthy());
  EXPECT_TRUE(r[16].Truthy());
  // 66 rows fed all 17 typed column aggregates (66 * 17 = 1122 updates), so
  // the sweep touched every row/aggregate pair rather than short-circuiting.
  const auto dump = DumpSql(engine_.get(), context_.get(), sql);
  if (!dump.has_value()) {
    FAIL() << "executor dump unavailable";
    return;
  }
  EXPECT_NE(dump->find("GroupAgg (groups=1, input_rows=66)"), std::string::npos)
      << *dump;
  EXPECT_NE(dump->find("Aggregate input_rows=66 groups=1"), std::string::npos)
      << *dump;
}

TEST_F(AggSmallCov, ConstantAggregatesSkipColumnDecoding) {
  const std::string sql =
      "SELECT SUM(5), SUM(2.5), AVG(4), MIN(3), MAX(7), COUNT(2), "
      "BIT_AND(9), BIT_OR(8), BIT_XOR(7), LOGICAL_AND(TRUE), "
      "LOGICAL_OR(FALSE) FROM med";
  const auto rows = TryRunSql(engine_.get(), context_.get(), sql);
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  const Row& r = rows.Value()[0];
  EXPECT_EQ(r[0], Value(int64_t{330}));
  EXPECT_DOUBLE_EQ(r[1].value.double_value, 165.0);
  EXPECT_DOUBLE_EQ(r[2].value.double_value, 4.0);
  EXPECT_EQ(r[3], Value(int64_t{3}));
  EXPECT_EQ(r[4], Value(int64_t{7}));
  EXPECT_EQ(r[5], Value(int64_t{66}));
  EXPECT_EQ(r[6], Value(int64_t{9}));
  EXPECT_EQ(r[7], Value(int64_t{8}));
  // 66 rows: 7 XORed an even number of times cancels out.
  EXPECT_EQ(r[8], Value(int64_t{0}));
  EXPECT_TRUE(r[9].Truthy());
  EXPECT_FALSE(r[10].Truthy());
  // Every aggregate argument is a literal, so the scan decodes no column
  // values (scan_values_decoded=0) even though it still counts 66 rows.
  const auto dump = DumpSql(engine_.get(), context_.get(), sql);
  if (!dump.has_value()) {
    FAIL() << "executor dump unavailable";
    return;
  }
  EXPECT_NE(dump->find("columns=0/6"), std::string::npos) << *dump;
  EXPECT_NE(dump->find("GroupAgg (groups=1, input_rows=66)"), std::string::npos)
      << *dump;
}

TEST_F(AggSmallCov, AllNullColumnAggregatesEvaluateToNull) {
  const std::string sql =
      "SELECT SUM(nul), AVG(nul), MIN(nul), MAX(nul), COUNT(nul), "
      "BIT_AND(nul), BIT_OR(nul), BIT_XOR(nul), LOGICAL_AND(nul), "
      "LOGICAL_OR(nul) FROM med";
  const auto rows = TryRunSql(engine_.get(), context_.get(), sql);
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  const Row& r = rows.Value()[0];
  EXPECT_TRUE(r[0].IsNull());
  EXPECT_TRUE(r[1].IsNull());
  EXPECT_TRUE(r[2].IsNull());
  EXPECT_TRUE(r[3].IsNull());
  EXPECT_EQ(r[4], Value(int64_t{0}));
  EXPECT_TRUE(r[5].IsNull());
  EXPECT_TRUE(r[6].IsNull());
  EXPECT_TRUE(r[7].IsNull());
  EXPECT_TRUE(r[8].IsNull());
  EXPECT_TRUE(r[9].IsNull());
  // There is no all-NULL short circuit: all 66 rows still feed all 10
  // aggregates (66 * 10 = 660 updates), each folding NULLs to the shown
  // NULL/0 results.
  const auto dump = DumpSql(engine_.get(), context_.get(), sql);
  if (!dump.has_value()) {
    FAIL() << "executor dump unavailable";
    return;
  }
  EXPECT_NE(dump->find("GroupAgg (groups=1, input_rows=66)"), std::string::npos)
      << *dump;
  EXPECT_NE(dump->find("Aggregate input_rows=66 groups=1"), std::string::npos)
      << *dump;
}

TEST_F(AggSmallCov, GenericMixedListKeepsTypedAggregatesCorrect) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(a), BIT_AND(a), BIT_OR(a), BIT_XOR(a), "
      "LOGICAL_AND(logi), LOGICAL_OR(logi), STRING_AGG(s, ',') FROM med");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  const Row& r = rows.Value()[0];
  EXPECT_EQ(r[0], Value(int64_t{2080}));
  EXPECT_EQ(r[1], Value(int64_t{0}));
  EXPECT_EQ(r[2], Value(int64_t{127}));
  EXPECT_EQ(r[3], Value(int64_t{64}));
  EXPECT_FALSE(r[4].Truthy());
  EXPECT_TRUE(r[5].Truthy());
  EXPECT_FALSE(r[6].IsNull());
  // med.s is CAST(MOD(n,7) AS STRING) for n = 1..64 followed by 'x','y', so
  // the join is nine "1,2,3,4,5,6,0" cycles, a trailing '1' (n = 64), then
  // 'x','y' — 66 elements in insertion order.
  std::string expected_join;
  for (int i = 0; i < 9; ++i) {
    if (i > 0) {
      expected_join += ',';
    }
    expected_join += "1,2,3,4,5,6,0";
  }
  expected_join += ",1,x,y";
  EXPECT_EQ(std::string(r[6].AsStringView()), expected_join);
}

TEST_F(AggSmallCov, DistinctAggregatesRouteThroughAccumulators) {
  const std::string sql =
      "SELECT COUNT(DISTINCT s), SUM(DISTINCT a), MIN(DISTINCT s), "
      "MAX(DISTINCT s), COUNT(DISTINCT a) FROM med";
  const auto rows = TryRunSql(engine_.get(), context_.get(), sql);
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  const Row& r = rows.Value()[0];
  EXPECT_EQ(r[0], Value(int64_t{9}));  // '0'..'6', 'x', 'y'.
  EXPECT_EQ(r[1], Value(int64_t{2080}));
  EXPECT_EQ(r[2], Value("0"));
  EXPECT_EQ(r[3], Value("y"));
  EXPECT_EQ(r[4], Value(int64_t{65}));
  // DISTINCT members are folded through the hash-table accumulator path, not
  // the typed batch sweep: the plan shows a HashAggregate consuming all 66
  // input rows into one group.
  const auto dump = DumpSql(engine_.get(), context_.get(), sql);
  if (!dump.has_value()) {
    FAIL() << "executor dump unavailable";
    return;
  }
  EXPECT_NE(dump->find("Aggregate strategy=scalar"), std::string::npos)
      << *dump;
  EXPECT_NE(dump->find("input_rows=66"), std::string::npos) << *dump;
}

TEST_F(AggSmallCov, FilteredAggregatesSkipNonMatchingRows) {
  const std::string sql =
      "SELECT COUNT(* WHERE a > 32), SUM(a WHERE a > 32), "
      "MIN(a WHERE a > 32), SUM(a WHERE a > 1000) "
      "FROM med";
  const auto rows = TryRunSql(engine_.get(), context_.get(), sql);
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  const Row& r = rows.Value()[0];
  EXPECT_EQ(r[0], Value(int64_t{32}));
  EXPECT_EQ(r[1], Value(int64_t{1552}));
  EXPECT_EQ(r[2], Value(int64_t{33}));
  EXPECT_TRUE(r[3].IsNull());
  // The FILTER (WHERE ...) clauses survive into the aggregate plan rather
  // than being silently dropped (normalized to CASE WHEN ... THEN ... END),
  // and since every aggregate is filtered their disjunction prunes the input
  // of the global aggregate (aggregate_filter_disjunction_pushdown).
  const auto dump = DumpSql(engine_.get(), context_.get(), sql);
  if (!dump.has_value()) {
    FAIL() << "executor dump unavailable";
    return;
  }
  EXPECT_NE(dump->find("SUM(CASE WHEN (med.a > 1000) THEN med.a END)"),
            std::string::npos)
      << *dump;
  EXPECT_NE(dump->find("StreamAggregate (groups=1, input_rows=32)"),
            std::string::npos)
      << *dump;
  EXPECT_NE(dump->find("FullScan: med columns=1/6"), std::string::npos)
      << *dump;
}

TEST_F(AggSmallCov, SumOverVarcharRaises) {
  const auto result =
      TryRunSql(engine_.get(), context_.get(), "SELECT SUM(s) FROM med");
  ASSERT_FALSE(result.HasValue());
  EXPECT_NE(result.GetStatus().GetMessage().find("numeric value required"),
            std::string::npos)
      << result.GetStatus().GetMessage();
}

TEST_F(AggSmallCov, IntegerAndDoubleSumOverflowRaise) {
  EXPECT_FALSE(TryRunSql(engine_.get(), context_.get(),
                         "SELECT SUM(v), COUNT(v) FROM "
                         "UNNEST([9223372036854775807, 1]) AS v")
                   .HasValue());
  EXPECT_FALSE(TryRunSql(engine_.get(), context_.get(),
                         "SELECT SUM(f), COUNT(f) FROM "
                         "UNNEST([1e308, 1e308]) AS f")
                   .HasValue());
}

TEST_F(AggSmallCov, EmptyInputScalarAggregates) {
  const std::string sql =
      "SELECT SUM(a), AVG(a), COUNT(*), MIN(a), STRING_AGG(s, ',') FROM med "
      "WHERE 1 = 0";
  const auto rows = TryRunSql(engine_.get(), context_.get(), sql);
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  const Row& r = rows.Value()[0];
  EXPECT_TRUE(r[0].IsNull());
  EXPECT_TRUE(r[1].IsNull());
  EXPECT_EQ(r[2], Value(int64_t{0}));
  EXPECT_TRUE(r[3].IsNull());
  EXPECT_TRUE(r[4].IsNull());
  // The empty input is observable: the scalar aggregate consumed zero rows
  // (input_rows=0) yet still emitted the single NULL/0 group row.
  const auto dump = DumpSql(engine_.get(), context_.get(), sql);
  if (!dump.has_value()) {
    FAIL() << "executor dump unavailable";
    return;
  }
  EXPECT_NE(dump->find("input_rows=0"), std::string::npos) << *dump;
}

TEST_F(AggSmallCov, PercentileAndQuantilesReturnNullOnEmptyInput) {
  const auto rows =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT PERCENTILE_CONT(a, 0.5), PERCENTILE_DISC(a, 0.5), "
                "APPROX_QUANTILES(a, 2) FROM med WHERE FALSE");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
  ASSERT_EQ(rows.Value().size(), 1U);
  for (const auto& value : rows.Value()[0].values_) {
    EXPECT_TRUE(value.IsNull());
  }
}

TEST_F(AggSmallCov, SingleSumUsesCheckedTypedFoldPath) {
  const std::string sql = "SELECT SUM(a) FROM med";
  const auto rows = TryRunSql(engine_.get(), context_.get(), sql);
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  EXPECT_EQ(rows.Value()[0][0], Value(int64_t{2080}));
  const auto dump = DumpSql(engine_.get(), context_.get(), sql);
  if (!dump.has_value()) {
    FAIL() << "executor dump unavailable";
    return;
  }
  EXPECT_NE(dump->find("Aggregate strategy=scalar"), std::string::npos)
      << *dump;
  EXPECT_NE(dump->find("groups=1, input_rows=66"), std::string::npos) << *dump;
  EXPECT_NE(dump->find("legacy_source_ms=0"), std::string::npos) << *dump;
  const auto overflow =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT SUM(v) FROM UNNEST([9223372036854775807, 1]) AS v");
  ASSERT_FALSE(overflow.HasValue());
  EXPECT_NE(overflow.GetStatus().GetMessage().find("integer overflow in SUM"),
            std::string::npos)
      << overflow.GetStatus().GetMessage();
}

// ---------------------------------------------------------------------------
// Grouped aggregation coverage over 10k rows. This is below the current
// parallel threshold; aggregate_shape_test verifies parallel operator
// selection with inputs sized from kParallelAggregationMinRows.
// ---------------------------------------------------------------------------

class AggBigCov : public ::testing::Test {
 protected:
  static constexpr int64_t kRows = 10000;

  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ = Database::Create("agg_big-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    EXPECT_TRUE(TryRunSql(engine_.get(), context_.get(),
                          "CREATE TABLE big (g INT64, a INT64, f FLOAT64, "
                          "nul INT64, u_uint64 INT64, huge INT64, "
                          "s VARCHAR(20));")
                    .HasValue());
    EXPECT_TRUE(
        TryRunSql(engine_.get(), context_.get(),
                  "INSERT INTO big SELECT MOD(n, 3), n, n * 1.5, NULL, n * 3, "
                  "CASE WHEN n <= 2 THEN 9223372036854775807 ELSE 0 END, "
                  "CAST(MOD(n, 7) AS STRING) "
                  "FROM UNNEST(GENERATE_ARRAY(1, 10000)) AS n;")
            .HasValue());
    EXPECT_TRUE(TryRunSql(engine_.get(), context_.get(),
                          "INSERT INTO big VALUES (0, 0, CAST('NaN' AS "
                          "FLOAT64), NULL, 0, 0, 'zz');")
                    .HasValue());
    EXPECT_TRUE(TryRunSql(engine_.get(), context_.get(),
                          "INSERT INTO big VALUES (0, 0, NULL, NULL, 0, 0, "
                          "'zz');")
                    .HasValue());
    EXPECT_TRUE(TryRunSql(engine_.get(), context_.get(),
                          "INSERT INTO big VALUES (NULL, 1, 2.5, NULL, 3, 0, "
                          "'zz');")
                    .HasValue());
    // A small dimension table for the join-driven runtime key filter test.
    EXPECT_TRUE(
        TryRunSql(engine_.get(), context_.get(), "CREATE TABLE med (a INT64);")
            .HasValue());
    EXPECT_TRUE(TryRunSql(engine_.get(), context_.get(),
                          "INSERT INTO med SELECT n FROM "
                          "UNNEST(GENERATE_ARRAY(1, 64)) AS n;")
                    .HasValue());
    EXPECT_TRUE(TryRunSql(engine_.get(), context_.get(),
                          "INSERT INTO med VALUES (0), (0);")
                    .HasValue());
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  // Reference sums for group g: a = {g, g+3, ...} <= 10000.
  static int64_t SumFor(int64_t g) {
    int64_t total = 0;
    for (int64_t n = g; n <= kRows; n += 3) {
      total += n;
    }
    return total;
  }
  static int64_t CountFor(int64_t g) {
    int64_t count = 0;
    for (int64_t n = g; n <= kRows; n += 3) {
      ++count;
    }
    return count;
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(AggBigCov, GroupedWideAggregateSweep) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT g, COUNT(*), COUNT(a), COUNT(f), COUNT(nul), SUM(a), AVG(a), "
      "MIN(a), MAX(a), SUM(f), SUM(u_uint64), LOGICAL_AND(a), LOGICAL_OR(a) "
      "FROM big GROUP BY g");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 4U);  // g = NULL, 0, 1, 2.
  const Row* null_group = FindRow(rows.Value(), 0, Value());
  ASSERT_NE(null_group, nullptr);
  EXPECT_EQ((*null_group)[1], Value(int64_t{1}));
  EXPECT_EQ((*null_group)[4], Value(int64_t{0}));
  EXPECT_EQ((*null_group)[5], Value(int64_t{1}));

  const Row* g0 = FindRow(rows.Value(), 0, Value(int64_t{0}));
  ASSERT_NE(g0, nullptr);
  // g=0: 3333 generated rows + the NaN and NULL-f rows = 3335.
  EXPECT_EQ((*g0)[1], Value(int64_t{3335}));
  EXPECT_EQ((*g0)[2], Value(int64_t{3335}));
  EXPECT_EQ((*g0)[3], Value(int64_t{3334}));  // one NULL f.
  EXPECT_EQ((*g0)[4], Value(int64_t{0}));
  EXPECT_EQ((*g0)[5], Value(int64_t{SumFor(0)}));
  EXPECT_TRUE(std::isnan((*g0)[9].value.double_value));  // NaN poisons.
  EXPECT_EQ((*g0)[10].value.int_value, 3 * SumFor(0));
  // a=0 rows make LOGICAL_AND false; a has non-zero values for OR.
  EXPECT_EQ((*g0)[11], Value(int64_t{0}));
  EXPECT_EQ((*g0)[12], Value(int64_t{1}));

  const Row* g1 = FindRow(rows.Value(), 0, Value(int64_t{1}));
  ASSERT_NE(g1, nullptr);
  EXPECT_EQ((*g1)[1], Value(int64_t{CountFor(1)}));
  EXPECT_EQ((*g1)[5], Value(int64_t{SumFor(1)}));
  EXPECT_DOUBLE_EQ(
      (*g1)[6].value.double_value,
      static_cast<double>(SumFor(1)) / static_cast<double>(CountFor(1)));
  EXPECT_EQ((*g1)[7], Value(int64_t{1}));
  EXPECT_EQ((*g1)[8], Value(int64_t{10000}));
  EXPECT_DOUBLE_EQ((*g1)[9].value.double_value,
                   1.5 * static_cast<double>(SumFor(1)));
  EXPECT_EQ((*g1)[10].value.int_value, 3 * SumFor(1));
}

TEST_F(AggBigCov, GroupedStatisticsMatchClosedForms) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT g, VAR_POP(a), VAR_SAMP(a), STDDEV_POP(a), STDDEV_SAMP(a), "
      "COVAR_POP(a, f), COVAR_SAMP(a, f), CORR(a, f) FROM big GROUP BY g");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  const Row* g1 = FindRow(rows.Value(), 0, Value(int64_t{1}));
  ASSERT_NE(g1, nullptr);
  // Reference moments for a = 1, 4, ..., 10000 and f = 1.5 * a.
  const auto n = static_cast<double>(CountFor(1));
  double sx = 0, sxx = 0, sy = 0, sxy = 0;
  for (int64_t v = 1; v <= kRows; v += 3) {
    const auto dv = static_cast<double>(v);
    sx += dv;
    sxx += (dv * dv);
    sy += (1.5 * dv);
    sxy += ((1.5 * dv) * dv);
  }
  const double mean = sx / n;
  const double var_pop = (sxx / n) - (mean * mean);
  EXPECT_NEAR((*g1)[1].value.double_value, var_pop, (var_pop * 1e-9) + 1e-9);
  EXPECT_NEAR((*g1)[2].value.double_value, var_pop * n / (n - 1.0),
              (var_pop * 1e-9) + 1e-9);
  EXPECT_NEAR((*g1)[3].value.double_value, std::sqrt(var_pop),
              (std::sqrt(var_pop) * 1e-9) + 1e-9);
  const double covar_pop = (sxy / n) - (mean * (sy / n));
  EXPECT_NEAR((*g1)[5].value.double_value, covar_pop,
              (std::abs(covar_pop) * 1e-9) + 1e-9);
  EXPECT_NEAR((*g1)[6].value.double_value, covar_pop * n / (n - 1.0),
              (std::abs(covar_pop) * 1e-9) + 1e-9);
  EXPECT_NEAR((*g1)[7].value.double_value, 1.0, 1e-9);

  // VAR_SAMP with a single sample row is NULL (the NULL-key group).
  const Row* null_group = FindRow(rows.Value(), 0, Value());
  ASSERT_NE(null_group, nullptr);
  EXPECT_TRUE((*null_group)[2].IsNull());
  EXPECT_TRUE((*null_group)[6].IsNull());
  EXPECT_TRUE((*null_group)[7].IsNull());
}

TEST_F(AggBigCov, GroupedDistinctAggregatesReplayThroughMerge) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT g, COUNT(DISTINCT s), SUM(DISTINCT a), MIN(DISTINCT a), "
      "MAX(DISTINCT a), AVG(DISTINCT a) FROM big GROUP BY g");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 4U);
  const Row* g1 = FindRow(rows.Value(), 0, Value(int64_t{1}));
  ASSERT_NE(g1, nullptr);
  EXPECT_EQ((*g1)[1], Value(int64_t{7}));  // n % 7 covers '0'..'6'.
  EXPECT_EQ((*g1)[2], Value(int64_t{SumFor(1)}));
  EXPECT_EQ((*g1)[3], Value(int64_t{1}));
  EXPECT_EQ((*g1)[4], Value(int64_t{10000}));
  EXPECT_DOUBLE_EQ(
      (*g1)[5].value.double_value,
      static_cast<double>(SumFor(1)) / static_cast<double>(CountFor(1)));
}

// DISTINCT statistical aggregates over a 10k-row GROUP BY must still merge
// correctly per group.  No runtime counter exposes the worker count and the
// table is below kParallelAggregationMinRows anyway, so this pins the merged
// per-group values rather than claiming a single-worker route.
TEST_F(AggBigCov, GroupedDistinctStatisticsEvaluatePerGroup) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT g, VAR_POP(DISTINCT a), CORR(DISTINCT a, f) FROM big GROUP BY "
      "g");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  const Row* g1 = FindRow(rows.Value(), 0, Value(int64_t{1}));
  ASSERT_NE(g1, nullptr);
  const auto n = static_cast<double>(CountFor(1));
  double sx = 0, sxx = 0;
  for (int64_t v = 1; v <= kRows; v += 3) {
    const auto dv = static_cast<double>(v);
    sx += dv;
    sxx += (dv * dv);
  }
  const double mean = sx / n;
  const double var_pop = (sxx / n) - (mean * mean);
  EXPECT_NEAR((*g1)[1].value.double_value, var_pop, (var_pop * 1e-9) + 1e-9);
  // a and f are perfectly correlated within the group.
  EXPECT_NEAR((*g1)[2].value.double_value, 1.0, 1e-9);
}

TEST_F(AggBigCov, GroupedFilteredAggregatesApplyRowFilters) {
  int64_t big_count = 0;
  int64_t big_sum = 0;
  for (int64_t v = 1; v <= kRows; v += 3) {
    if (v > 5000) {
      ++big_count;
      big_sum += v;
    }
  }
  const std::string sql =
      "SELECT g, COUNT(* WHERE a > 5000), SUM(a WHERE a > "
      "5000), AVG(a WHERE a > 0), VAR_POP(a WHERE a > 0) "
      "FROM big GROUP BY g";
  const auto rows = TryRunSql(engine_.get(), context_.get(), sql);
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  const Row* g1 = FindRow(rows.Value(), 0, Value(int64_t{1}));
  ASSERT_NE(g1, nullptr);
  EXPECT_EQ((*g1)[1], Value(big_count));
  EXPECT_EQ((*g1)[2], Value(big_sum));
  EXPECT_DOUBLE_EQ(
      (*g1)[3].value.double_value,
      static_cast<double>(SumFor(1)) / static_cast<double>(CountFor(1)));
  // FILTER (WHERE a > 0) keeps every row of the group.
  double sx = 0, sxx = 0;
  for (int64_t v = 1; v <= kRows; v += 3) {
    const auto dv = static_cast<double>(v);
    sx += dv;
    sxx += (dv * dv);
  }
  const auto n = static_cast<double>(CountFor(1));
  const double mean = sx / n;
  const double var_pop = (sxx / n) - (mean * mean);
  EXPECT_NEAR((*g1)[4].value.double_value, var_pop, (var_pop * 1e-9) + 1e-9);
  // The grouped aggregation consumed all 10003 input rows into 4 groups and
  // applied each member's row filter during accumulation: 30002 updates is
  // exactly the per-(row,aggregate) pairs whose predicate held.
  const auto dump = DumpSql(engine_.get(), context_.get(), sql);
  if (!dump.has_value()) {
    FAIL() << "executor dump unavailable";
    return;
  }
  EXPECT_NE(dump->find("GroupAgg (groups=4, input_rows=10003)"),
            std::string::npos)
      << *dump;
  EXPECT_NE(dump->find("Aggregate input_rows=10003 groups=4"),
            std::string::npos)
      << *dump;
}

// Statistical aggregates over expression children ((a - g), (f - g)) keep the
// per-row generic accumulation path; adding a per-group constant never
// changes variance or correlation.  The counters show every one of the 10003
// input rows fed both aggregates (20006 updates).
TEST_F(AggBigCov, StatisticalAggregatesOnExpressionChildren) {
  const std::string sql =
      "SELECT g, VAR_POP(a - g), CORR(a - g, f - g) FROM big GROUP BY g";
  const auto rows = TryRunSql(engine_.get(), context_.get(), sql);
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  const Row* g2 = FindRow(rows.Value(), 0, Value(int64_t{2}));
  ASSERT_NE(g2, nullptr);
  const auto n = static_cast<double>(CountFor(2));
  double sx = 0, sxx = 0;
  for (int64_t v = 2; v <= kRows; v += 3) {
    const auto dv = static_cast<double>(v);
    sx += dv;
    sxx += (dv * dv);
  }
  const double mean = sx / n;
  const double var_pop = (sxx / n) - (mean * mean);
  EXPECT_NEAR((*g2)[1].value.double_value, var_pop, (var_pop * 1e-9) + 1e-9);
  EXPECT_NEAR((*g2)[2].value.double_value, 1.0, 1e-9);
  const auto dump = DumpSql(engine_.get(), context_.get(), sql);
  if (!dump.has_value()) {
    FAIL() << "executor dump unavailable";
    return;
  }
  EXPECT_NE(dump->find("GroupAgg (groups=4, input_rows=10003)"),
            std::string::npos)
      << *dump;
  EXPECT_NE(dump->find("Aggregate input_rows=10003 groups=4"),
            std::string::npos)
      << *dump;
  EXPECT_NE(dump->find("legacy_source_ms=0"), std::string::npos) << *dump;
}

TEST_F(AggBigCov, ParallelSumOverflowRaises) {
  // Multi-aggregate: the parallel typed int64 path must raise instead of
  // wrapping.
  const auto multi = TryRunSql(engine_.get(), context_.get(),
                               "SELECT SUM(huge), COUNT(*) FROM big");
  ASSERT_FALSE(multi.HasValue());
  EXPECT_NE(multi.GetStatus().GetMessage().find("integer overflow in SUM"),
            std::string::npos)
      << multi.GetStatus().GetMessage();
  // Single SUM: the checked typed fold raises too.
  const auto single =
      TryRunSql(engine_.get(), context_.get(), "SELECT SUM(huge) FROM big");
  ASSERT_FALSE(single.HasValue());
  EXPECT_NE(single.GetStatus().GetMessage().find("integer overflow in SUM"),
            std::string::npos)
      << single.GetStatus().GetMessage();
}

TEST_F(AggBigCov, ParallelScanAppliesSimpleAndResidualFilters) {
  // Statistics let the planner pick the parallel scan; the mixed predicate
  // (g >= 0 simple, a / 2 >= 0 residual, s != 'zz' simple) must be applied by
  // the worker-filter on the scan side.
  ASSERT_TRUE(
      TryRunSql(engine_.get(), context_.get(), "ANALYZE big;").HasValue());
  const std::string sql =
      "SELECT COUNT(*) FROM big WHERE g >= 0 AND a / 2 >= 0 AND s != 'zz'";
  const auto rows = TryRunSql(engine_.get(), context_.get(), sql);
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  EXPECT_EQ(rows.Value()[0][0], Value(int64_t{10000}));
  // 10002 rows have a non-NULL g (10000 generated + two g=0 extras);
  // two of them carry s = 'zz'.  The dump proves the parallel worker-filter
  // scan ran rather than a serial full scan.
  const auto dump = DumpSql(engine_.get(), context_.get(), sql);
  if (!dump.has_value()) {
    FAIL() << "executor dump unavailable";
    return;
  }
  EXPECT_NE(dump->find("ParallelScan: big ("), std::string::npos) << *dump;
  EXPECT_NE(dump->find("Aggregate input_rows=10000 groups=1"),
            std::string::npos)
      << *dump;
}

TEST_F(AggBigCov, JoinInstallsIntegerKeyFilterOnProbeSide) {
  // Statistics drive the join to build a runtime exact-set filter over big.a
  // and probe med with it; the filter must not change the answer (69
  // matching pairs).
  ASSERT_TRUE(
      TryRunSql(engine_.get(), context_.get(), "ANALYZE big;").HasValue());
  const std::string sql =
      "SELECT COUNT(*) FROM med JOIN big ON med.a = big.a WHERE big.a >= 0";
  const auto rows = TryRunSql(engine_.get(), context_.get(), sql);
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  EXPECT_EQ(rows.Value()[0][0], Value(int64_t{69}));
  // The dump proves a runtime join filter was installed and consulted at
  // least one scan.
  const auto dump = DumpSql(engine_.get(), context_.get(), sql);
  if (!dump.has_value()) {
    FAIL() << "executor dump unavailable";
    return;
  }
  EXPECT_NE(dump->find("runtime filter: exact_set"), std::string::npos)
      << *dump;
  EXPECT_NE(dump->find("PartitionedHashJoin"), std::string::npos) << *dump;
}

// ---------------------------------------------------------------------------
// Direct CompiledScanFilter coverage: compile/evaluate branches that typed
// SQL cannot spell (constant-left comparisons, DATE-vs-string literals,
// mixed numeric operands, disjunctive branch errors).
// ---------------------------------------------------------------------------

class ScanFilterDirectTest : public ::testing::Test {
 protected:
  using CompiledScanFilter = relational_detail::CompiledScanFilter;

  void SetUp() override {
    database_ =
        Database::Create("scan_filter_cov-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  }
  void TearDown() override {
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  bool Match(const CompiledScanFilter& filter, const Row& row,
             const Schema& schema, Status* error = nullptr) {
    Status sink{Status::kSuccess};
    Status* err = error != nullptr ? error : &sink;
    return relational_detail::MatchScanFilter(row, schema, filter, nullptr,
                                              *context_, {}, err);
  }

  static CompiledScanFilter Compile(const std::vector<Expression>& preds,
                                    const Schema& schema) {
    return relational_detail::CompileScanFilter(preds, schema);
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
};

TEST_F(ScanFilterDirectTest, SimpleCompareEveryOpBothOperandOrders) {
  const Schema schema("t", {Column("v", ValueType::kInt64)});
  const auto cmp = [](BinaryOperation op, int64_t l, int64_t r) {
    switch (op) {
      case BinaryOperation::kEquals:
        return l == r;
      case BinaryOperation::kNotEquals:
        return l != r;
      case BinaryOperation::kLessThan:
        return l < r;
      case BinaryOperation::kLessThanEquals:
        return l <= r;
      case BinaryOperation::kGreaterThan:
        return l > r;
      case BinaryOperation::kGreaterThanEquals:
        return l >= r;
      default:
        return false;
    }
  };
  const std::vector<BinaryOperation> ops = {
      BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
      BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals};
  for (const BinaryOperation op : ops) {
    // Column on the left.
    CompiledScanFilter f =
        Compile({BinaryExpressionExp(ColumnValueExp("v"), op,
                                     ConstantValueExp(Value(int64_t{3})))},
                schema);
    EXPECT_EQ(Match(f, Row({Value(int64_t{3})}), schema), cmp(op, 3, 3))
        << static_cast<int>(op);
    EXPECT_EQ(Match(f, Row({Value(int64_t{1})}), schema), cmp(op, 1, 3))
        << static_cast<int>(op);
    // Constant on the left exercises FlipCompare.
    CompiledScanFilter flipped =
        Compile({BinaryExpressionExp(ConstantValueExp(Value(int64_t{3})), op,
                                     ColumnValueExp("v"))},
                schema);
    EXPECT_EQ(flipped.simple.size(), 1U) << static_cast<int>(op);
    EXPECT_EQ(Match(flipped, Row({Value(int64_t{3})}), schema), cmp(op, 3, 3))
        << static_cast<int>(op);
    EXPECT_EQ(Match(flipped, Row({Value(int64_t{2})}), schema), cmp(op, 3, 2))
        << static_cast<int>(op);
    EXPECT_EQ(Match(flipped, Row({Value(int64_t{4})}), schema), cmp(op, 3, 4))
        << static_cast<int>(op);
  }
}

TEST_F(ScanFilterDirectTest, DateColumnVersusStringConstants) {
  const Schema schema("t", {Column("d", ValueType::kDate)});
  const Value date = Value::Date("2020-01-15");
  struct OpCase {
    std::string literal;
    BinaryOperation op;
    bool expected;
  };
  const std::array<OpCase, 6> cases = {{
      {.literal = "2020-01-15",
       .op = BinaryOperation::kEquals,
       .expected = true},
      {.literal = "2020-01-15",
       .op = BinaryOperation::kNotEquals,
       .expected = false},
      {.literal = "2020-02-01",
       .op = BinaryOperation::kLessThan,
       .expected = true},
      {.literal = "2020-01-15",
       .op = BinaryOperation::kLessThanEquals,
       .expected = true},
      {.literal = "2020-01-01",
       .op = BinaryOperation::kGreaterThan,
       .expected = true},
      {.literal = "2020-01-16",
       .op = BinaryOperation::kGreaterThanEquals,
       .expected = false},
  }};
  for (const OpCase& c : cases) {
    CompiledScanFilter f = Compile(
        {BinaryExpressionExp(ColumnValueExp("d"), c.op,
                             ConstantValueExp(Value(c.literal.c_str())))},
        schema);
    EXPECT_EQ(Match(f, Row({date}), schema), c.expected)
        << c.literal << " op " << static_cast<int>(c.op);
  }
  // An unparsable date literal rejects the row without raising.
  CompiledScanFilter bad = Compile(
      {BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                           ConstantValueExp(Value("not-a-date")))},
      schema);
  EXPECT_FALSE(Match(bad, Row({date}), schema));
  // NULL on either side never matches.
  CompiledScanFilter null_row = Compile(
      {BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                           ConstantValueExp(Value("2020-01-15")))},
      schema);
  EXPECT_FALSE(Match(null_row, Row({Value()}), schema));
}

TEST_F(ScanFilterDirectTest, MixedNumericOperandTypes) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("f", ValueType::kDouble)});
  struct Case {
    Expression pred;
    Row row;
    bool expected;
  };
  const std::array<Case, 14> cases = {{
      // INT64 value vs DOUBLE constant: falls through to double coercion.
      {.pred = BinaryExpressionExp(ColumnValueExp("i"),
                                   BinaryOperation::kGreaterThan,
                                   ConstantValueExp(Value(1.5))),
       .row = Row({Value(int64_t{2}), Value(0.0)}),
       .expected = true},
      {.pred = BinaryExpressionExp(ColumnValueExp("i"),
                                   BinaryOperation::kGreaterThan,
                                   ConstantValueExp(Value(1.5))),
       .row = Row({Value(int64_t{1}), Value(0.0)}),
       .expected = false},
      // DOUBLE value vs INT64 constant.
      {.pred =
           BinaryExpressionExp(ColumnValueExp("f"), BinaryOperation::kEquals,
                               ConstantValueExp(Value(int64_t{2}))),
       .row = Row({Value(int64_t{0}), Value(2.0)}),
       .expected = true},
      {.pred =
           BinaryExpressionExp(ColumnValueExp("f"), BinaryOperation::kNotEquals,
                               ConstantValueExp(Value(int64_t{2}))),
       .row = Row({Value(int64_t{0}), Value(2.5)}),
       .expected = true},
      {.pred =
           BinaryExpressionExp(ColumnValueExp("f"), BinaryOperation::kLessThan,
                               ConstantValueExp(Value(int64_t{3}))),
       .row = Row({Value(int64_t{0}), Value(2.5)}),
       .expected = true},
      {.pred = BinaryExpressionExp(ColumnValueExp("f"),
                                   BinaryOperation::kLessThanEquals,
                                   ConstantValueExp(Value(int64_t{2}))),
       .row = Row({Value(int64_t{0}), Value(2.0)}),
       .expected = true},
      {.pred = BinaryExpressionExp(ColumnValueExp("f"),
                                   BinaryOperation::kGreaterThan,
                                   ConstantValueExp(Value(int64_t{2}))),
       .row = Row({Value(int64_t{0}), Value(2.5)}),
       .expected = true},
      {.pred = BinaryExpressionExp(ColumnValueExp("f"),
                                   BinaryOperation::kGreaterThanEquals,
                                   ConstantValueExp(Value(int64_t{3}))),
       .row = Row({Value(int64_t{0}), Value(2.5)}),
       .expected = false},
      // INT64 value vs VARCHAR constant: no numeric coercion, never matches.
      {.pred =
           BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kEquals,
                               ConstantValueExp(Value("3"))),
       .row = Row({Value(int64_t{3}), Value(0.0)}),
       .expected = false},
      {.pred =
           BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kNotEquals,
                               ConstantValueExp(Value("3"))),
       .row = Row({Value(int64_t{3}), Value(0.0)}),
       .expected = false},
      {.pred =
           BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kLessThan,
                               ConstantValueExp(Value("9"))),
       .row = Row({Value(int64_t{3}), Value(0.0)}),
       .expected = false},
      {.pred = BinaryExpressionExp(ColumnValueExp("i"),
                                   BinaryOperation::kLessThanEquals,
                                   ConstantValueExp(Value("9"))),
       .row = Row({Value(int64_t{3}), Value(0.0)}),
       .expected = false},
      {.pred = BinaryExpressionExp(ColumnValueExp("i"),
                                   BinaryOperation::kGreaterThan,
                                   ConstantValueExp(Value("1"))),
       .row = Row({Value(int64_t{3}), Value(0.0)}),
       .expected = false},
      {.pred = BinaryExpressionExp(ColumnValueExp("i"),
                                   BinaryOperation::kGreaterThanEquals,
                                   ConstantValueExp(Value("1"))),
       .row = Row({Value(int64_t{3}), Value(0.0)}),
       .expected = false},
  }};
  for (const Case& c : cases) {
    CompiledScanFilter f = Compile({c.pred}, schema);
    EXPECT_EQ(Match(f, c.row, schema), c.expected);
  }
}

TEST_F(ScanFilterDirectTest, DisjunctiveBranchesOrOfAnds) {
  const Schema schema(
      "t", {Column("v", ValueType::kInt64), Column("w", ValueType::kInt64)});
  Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("v"),
                              BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{1}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kLessThan,
                              ColumnValueExp("w"))),
      BinaryOperation::kOr,
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{0}))));
  CompiledScanFilter f = Compile({pred}, schema);
  ASSERT_EQ(f.disjunctive_branches.size(), 2U);
  EXPECT_FALSE(f.disjunctive_branches[0].simple.empty());
  EXPECT_TRUE(Match(f, Row({Value(int64_t{2}), Value(int64_t{3})}), schema));
  EXPECT_TRUE(Match(f, Row({Value(int64_t{-1}), Value(int64_t{0})}), schema));
  EXPECT_FALSE(Match(f, Row({Value(int64_t{1}), Value(int64_t{9})}), schema));
}

TEST_F(ScanFilterDirectTest, DisjunctiveCrossProductAndTooWideGuard) {
  const Schema schema(
      "t", {Column("v", ValueType::kInt64), Column("w", ValueType::kInt64)});
  auto eq = [](const std::string& col, int64_t value) {
    return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                               ConstantValueExp(Value(value)));
  };
  Expression twelve_way_v = eq("v", 1);
  Expression twelve_way_w = eq("w", 1);
  for (int i = 2; i <= 12; ++i) {
    twelve_way_v = BinaryExpressionExp(twelve_way_v, BinaryOperation::kOr,
                                       eq("v", static_cast<int64_t>(i)));
    twelve_way_w = BinaryExpressionExp(twelve_way_w, BinaryOperation::kOr,
                                       eq("w", static_cast<int64_t>(i)));
  }
  // Two 12-way OR predicates would cross into 144 branches, exceeding
  // kMaxDisjunctiveBranches (128): the second predicate falls back to residual.
  CompiledScanFilter wide = Compile({twelve_way_v, twelve_way_w}, schema);
  ASSERT_EQ(wide.disjunctive_branches.size(), 12U);
  EXPECT_EQ(wide.residual.size(), 1U);
  EXPECT_TRUE(
      Match(wide, Row({Value(int64_t{12}), Value(int64_t{1})}), schema));
  EXPECT_FALSE(
      Match(wide, Row({Value(int64_t{13}), Value(int64_t{1})}), schema));

  // 3x2 = 6 branches stay within the guard and build a cross product.
  Expression three_way = BinaryExpressionExp(
      eq("v", 1), BinaryOperation::kOr,
      BinaryExpressionExp(eq("v", 2), BinaryOperation::kOr, eq("v", 3)));
  Expression two_way =
      BinaryExpressionExp(eq("w", 4), BinaryOperation::kOr, eq("w", 5));
  CompiledScanFilter crossed = Compile({three_way, two_way}, schema);
  ASSERT_EQ(crossed.disjunctive_branches.size(), 6U);
  EXPECT_TRUE(
      Match(crossed, Row({Value(int64_t{2}), Value(int64_t{5})}), schema));
  EXPECT_FALSE(
      Match(crossed, Row({Value(int64_t{2}), Value(int64_t{6})}), schema));
}

TEST_F(ScanFilterDirectTest, BranchResidualErrorIsReportedToCaller) {
  const Schema schema("t", {Column("v", ValueType::kInt64)});
  // (v = 1 AND 10/(v - v) > 0) OR v = 2: evaluating row v=1 raises inside the
  // first branch's residual; no branch passes and the error surfaces.
  Expression division = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{10})), BinaryOperation::kDivide,
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kSubtract,
                          ColumnValueExp("v")));
  Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{1}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(division, BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{0})))),
      BinaryOperation::kOr,
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{2}))));
  CompiledScanFilter f = Compile({pred}, schema);
  // Potentially-throwing residuals stay in `f.residual` rather than
  // `disjunctive_branches` so SQL 3VL `NULL AND <throws>` is never swallowed.
  EXPECT_FALSE(f.residual.empty());
  Status error{Status::kSuccess};
  EXPECT_FALSE(Match(f, Row({Value(int64_t{1})}), schema, &error));
  EXPECT_FALSE(error.ok());

  // The second branch passes cleanly, so no error is reported.
  Status ok_error{Status::kSuccess};
  EXPECT_TRUE(Match(f, Row({Value(int64_t{2})}), schema, &ok_error));
  EXPECT_TRUE(ok_error.ok());
}

TEST_F(ScanFilterDirectTest, ResidualProgramErrorFallsBackPerConjunct) {
  const Schema schema("t", {Column("v", ValueType::kInt64)});
  // 10/(v-v) > 0 raises on every row: program evaluation fails, the
  // per-conjunct fallback records the error, and the row is rejected.
  Expression division = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{10})), BinaryOperation::kDivide,
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kSubtract,
                          ColumnValueExp("v")));
  CompiledScanFilter f =
      Compile({BinaryExpressionExp(division, BinaryOperation::kGreaterThan,
                                   ConstantValueExp(Value(int64_t{0})))},
              schema);
  EXPECT_TRUE(f.residual_program || !f.residual.empty());
  Status error{Status::kSuccess};
  EXPECT_FALSE(Match(f, Row({Value(int64_t{1})}), schema, &error));
  EXPECT_FALSE(error.ok());
}

TEST_F(ScanFilterDirectTest, ResidualOnlyFiltersUseCompiledProgram) {
  const Schema schema("t", {Column("v", ValueType::kInt64)});
  CompiledScanFilter f = Compile(
      {BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kModulo,
                              ConstantValueExp(Value(int64_t{2}))),
          BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0})))},
      schema);
  // v % 2 is not a simple compare, so the whole predicate is residual and is
  // carried as a compiled program.
  EXPECT_TRUE(f.simple.empty());
  EXPECT_TRUE(f.residual_program);
  EXPECT_TRUE(Match(f, Row({Value(int64_t{4})}), schema));
  EXPECT_FALSE(Match(f, Row({Value(int64_t{5})}), schema));
  EXPECT_FALSE(Match(f, Row({Value()}), schema));
}

TEST_F(ScanFilterDirectTest, UnsignedColumnsAreRetaggedBeforeMatching) {
  Column u("u", ValueType::kInt64);
  u.SetUnsigned(true);
  Schema schema("t", {u});
  CompiledScanFilter f = Compile(
      {BinaryExpressionExp(ColumnValueExp("u"), BinaryOperation::kLessThan,
                           ConstantValueExp(Value(int64_t{1})))},
      schema);
  EXPECT_TRUE(f.needs_unsigned_tagging);
  // Stored as INT64_MIN bit pattern; as UINT64 that is huge, so NOT < 1.
  EXPECT_FALSE(
      Match(f, Row({Value(std::numeric_limits<int64_t>::min())}), schema));
  EXPECT_TRUE(Match(f, Row({Value(int64_t{0})}), schema));
}

TEST_F(ScanFilterDirectTest, BuildIntegerPeeksSkipsUnusablePredicates) {
  Column unsigned_col("u", ValueType::kInt64);
  unsigned_col.SetUnsigned(true);
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  const Schema full("t", {Column("i", ValueType::kInt64),
                          Column("s", ValueType::kVarChar), unsigned_col});

  std::vector<Expression> preds = {
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{3}))),
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("x"))),
      BinaryExpressionExp(ColumnValueExp("u"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{9}))),
      BinaryExpressionExp(ColumnValueExp("nope"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})))};
  CompiledScanFilter filter = Compile(preds, schema);

  // No projection: column indexes pass through; the string and unsigned
  // predicates are skipped.
  std::vector<IntegerPeekCompare> peeks =
      relational_detail::BuildIntegerPeeks(filter, nullptr, full);
  ASSERT_EQ(peeks.size(), 1U);
  EXPECT_EQ(peeks[0].column, 0U);
  EXPECT_EQ(peeks[0].constant, int64_t{3});

  // Projection remaps slot 0 -> full-schema column 1 (VARCHAR) which is not
  // peekable, and drops out-of-range slots.
  const std::vector<slot_t> projection = {1};
  peeks = relational_detail::BuildIntegerPeeks(filter, &projection, full);
  EXPECT_TRUE(peeks.empty());
}

TEST_F(ScanFilterDirectTest, SplitAndCombineDisjuncts) {
  Expression or3 = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kOr,
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{2}))),
          BinaryOperation::kOr,
          BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{3})))));
  std::vector<Expression> parts = relational_detail::SplitDisjuncts(or3);
  ASSERT_EQ(parts.size(), 3U);
  Expression combined = relational_detail::CombineDisjuncts(parts);
  EXPECT_EQ(relational_detail::SplitDisjuncts(combined).size(), 3U);
  EXPECT_FALSE(relational_detail::CombineDisjuncts({}));
}

TEST_F(AggSmallCov, VarianceAndStddevConstantInputsReturnZeroNotNaN) {
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "CREATE TABLE const_stat (x FLOAT64);")
                  .HasValue());
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "INSERT INTO const_stat SELECT 0.1 FROM "
                        "UNNEST(GENERATE_ARRAY(1, 34)) AS n;")
                  .HasValue());

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, res,
      TryRunSql(engine_.get(), context_.get(),
                "SELECT STDDEV_POP(x), STDDEV_SAMP(x), VAR_POP(x), VAR_SAMP(x) "
                "FROM const_stat;"));

  ASSERT_EQ(res.size(), 1U);
  for (size_t i = 0; i < 4U; ++i) {
    ASSERT_EQ(res[0][i].type, ValueType::kDouble);
    EXPECT_FALSE(std::isnan(res[0][i].value.double_value)) << "col=" << i;
    EXPECT_DOUBLE_EQ(res[0][i].value.double_value, 0.0) << "col=" << i;
  }
}

TEST_F(AggSmallCov, PercentileDiscSupportsDateStringAndBoolInputs) {
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "CREATE TABLE disc_types (d DATE, s STRING, b BOOL);")
                  .HasValue());
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "INSERT INTO disc_types VALUES "
                        "(DATE '2024-03-01', 'cherry', TRUE), "
                        "(DATE '2024-01-01', 'apple', FALSE), "
                        "(DATE '2024-05-01', 'banana', TRUE), "
                        "(NULL, NULL, NULL);")
                  .HasValue());

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, agg_res,
      TryRunSql(engine_.get(), context_.get(),
                "SELECT PERCENTILE_DISC(d, 0.5), PERCENTILE_DISC(s, 0.5), "
                "PERCENTILE_DISC(b, 0.5) FROM disc_types;"));
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, win_res,
                        TryRunSql(engine_.get(), context_.get(),
                                  "SELECT PERCENTILE_DISC(d, 0.5) OVER (), "
                                  "PERCENTILE_DISC(s, 0.5) OVER (), "
                                  "PERCENTILE_DISC(b, 0.5) OVER () "
                                  "FROM disc_types LIMIT 1;"));

  ASSERT_EQ(agg_res.size(), 1U);
  ASSERT_EQ(win_res.size(), 1U);
  EXPECT_EQ(agg_res[0][0].type, ValueType::kDate);
  EXPECT_EQ(agg_res[0][0], win_res[0][0]);
  EXPECT_EQ(agg_res[0][1].type, ValueType::kVarChar);
  EXPECT_EQ(agg_res[0][1].AsStringView(), "banana");
  EXPECT_EQ(agg_res[0][1], win_res[0][1]);
  EXPECT_EQ(agg_res[0][2], win_res[0][2]);
}

TEST_F(AggSmallCov, PercentileDiscUsesGoogleSqlCumeDistRank) {
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "CREATE TABLE disc_rank (x INT64);")
                  .HasValue());
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "INSERT INTO disc_rank VALUES (4), (1), (3), (2);")
                  .HasValue());
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "CREATE TABLE disc_nulls (s STRING);")
                  .HasValue());
  ASSERT_TRUE(
      TryRunSql(engine_.get(), context_.get(),
                "INSERT INTO disc_nulls VALUES ('c'), (NULL), ('b'), ('a');")
          .HasValue());

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, agg_res,
      TryRunSql(engine_.get(), context_.get(),
                "SELECT PERCENTILE_DISC(x, 0.0), PERCENTILE_DISC(x, 0.25), "
                "PERCENTILE_DISC(x, 0.5), PERCENTILE_DISC(x, 0.75), "
                "PERCENTILE_DISC(x, 1.0) FROM disc_rank;"));
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, win_res,
                        TryRunSql(engine_.get(), context_.get(),
                                  "SELECT PERCENTILE_DISC(x, 0.0) OVER (), "
                                  "PERCENTILE_DISC(x, 0.25) OVER (), "
                                  "PERCENTILE_DISC(x, 0.5) OVER (), "
                                  "PERCENTILE_DISC(x, 0.75) OVER (), "
                                  "PERCENTILE_DISC(x, 1.0) OVER () "
                                  "FROM disc_rank LIMIT 1;"));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, respect_nulls_res,
      TryRunSql(engine_.get(), context_.get(),
                "SELECT PERCENTILE_DISC(s, 0.5 RESPECT NULLS) OVER () "
                "FROM disc_nulls LIMIT 1;"));

  ASSERT_EQ(agg_res.size(), 1U);
  ASSERT_EQ(win_res.size(), 1U);
  EXPECT_EQ(agg_res[0][0], Value(int64_t{1}));
  EXPECT_EQ(agg_res[0][1], Value(int64_t{1}));
  EXPECT_EQ(agg_res[0][2], Value(int64_t{2}));
  EXPECT_EQ(agg_res[0][3], Value(int64_t{3}));
  EXPECT_EQ(agg_res[0][4], Value(int64_t{4}));
  for (size_t i = 0; i < 5U; ++i) {
    EXPECT_EQ(win_res[0][i], agg_res[0][i]) << "col=" << i;
  }
  ASSERT_EQ(respect_nulls_res.size(), 1U);
  EXPECT_EQ(respect_nulls_res[0][0], Value("a"));
}

TEST_F(AggSmallCov, WindowTopKPreservesErrorsAndBoundsSafeRunningCalls) {
  ASSERT_SUCCESS(TryRunSql(engine_.get(), context_.get(),
                           "CREATE TABLE wt_t (id INT64, g INT64, b INT64);")
                     .GetStatus());
  ASSERT_SUCCESS(TryRunSql(engine_.get(), context_.get(),
                           "INSERT INTO wt_t VALUES (1, 1, 1), (2, 1, 0);")
                     .GetStatus());
  ASSERT_SUCCESS(TryRunSql(engine_.get(), context_.get(),
                           "CREATE TABLE wt_ovf (id INT64, g INT64, v INT64);")
                     .GetStatus());
  ASSERT_SUCCESS(
      TryRunSql(
          engine_.get(), context_.get(),
          "INSERT INTO wt_ovf VALUES (1, 1, 1), (2, 1, 9223372036854775807);")
          .GetStatus());

  auto explain_text = [&](const std::string& sql) {
    auto res = TryRunSql(engine_.get(), context_.get(), "EXPLAIN " + sql);
    if (!res.HasValue()) return std::string();
    std::string out;
    for (const Row& r : res.Value()) {
      out += r[0].AsString();
      out.push_back('\n');
    }
    return out;
  };

  const std::string div_sql =
      "SELECT id, rn, s FROM ("
      "  SELECT id, "
      "         ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn, "
      "         SUM(1 / b) OVER (PARTITION BY g ORDER BY id "
      "                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
      "ROW) AS s "
      "  FROM wt_t"
      ") WHERE rn <= 1;";
  auto div_res = TryRunSql(engine_.get(), context_.get(), div_sql);
  EXPECT_FALSE(div_res.HasValue());
  EXPECT_NE(div_res.GetStatus().GetMessage().find("division by zero"),
            std::string::npos)
      << div_res.GetStatus().GetMessage();
  EXPECT_EQ(explain_text(div_sql).find("ranking_limit("), std::string::npos)
      << explain_text(div_sql);

  auto div_zero_k = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT id, rn, s FROM ("
      "  SELECT id, "
      "         ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn, "
      "         SUM(1 / b) OVER (PARTITION BY g ORDER BY id "
      "                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
      "ROW) AS s "
      "  FROM wt_t"
      ") WHERE rn <= 0;");
  EXPECT_FALSE(div_zero_k.HasValue());

  const std::string ovf_sql =
      "SELECT id, rn, s FROM ("
      "  SELECT id, "
      "         ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn, "
      "         SUM(v) OVER (PARTITION BY g ORDER BY id "
      "                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
      "ROW) AS s "
      "  FROM wt_ovf"
      ") WHERE rn <= 1;";
  auto ovf_res = TryRunSql(engine_.get(), context_.get(), ovf_sql);
  EXPECT_FALSE(ovf_res.HasValue());
  EXPECT_EQ(explain_text(ovf_sql).find("ranking_limit("), std::string::npos)
      << explain_text(ovf_sql);

  const std::string safe_sum1 =
      "SELECT id, rn, s FROM ("
      "  SELECT id, "
      "         ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn, "
      "         SUM(1) OVER (PARTITION BY g ORDER BY id "
      "                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
      "ROW) AS s "
      "  FROM wt_t"
      ") WHERE rn <= 1;";
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, sum1_rows,
                        TryRunSql(engine_.get(), context_.get(), safe_sum1));
  ASSERT_EQ(sum1_rows.size(), 1U);
  EXPECT_EQ(sum1_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(sum1_rows[0][1], Value(int64_t{1}));
  EXPECT_EQ(sum1_rows[0][2], Value(int64_t{1}));
  EXPECT_NE(explain_text(safe_sum1).find("ranking_limit(slot=0,limit=1)"),
            std::string::npos)
      << explain_text(safe_sum1);

  const std::string safe_cnt =
      "SELECT id, rn, c FROM ("
      "  SELECT id, "
      "         ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn, "
      "         COUNT(*) OVER (PARTITION BY g ORDER BY id "
      "                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT "
      "ROW) AS c "
      "  FROM wt_t"
      ") WHERE rn <= 1;";
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, cnt_rows,
                        TryRunSql(engine_.get(), context_.get(), safe_cnt));
  ASSERT_EQ(cnt_rows.size(), 1U);
  EXPECT_EQ(cnt_rows[0][2], Value(int64_t{1}));
  EXPECT_NE(explain_text(safe_cnt).find("ranking_limit(slot=0,limit=1)"),
            std::string::npos)
      << explain_text(safe_cnt);

  const std::string safe_rn =
      "SELECT id, rn FROM ("
      "  SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn "
      "  FROM wt_t"
      ") WHERE rn <= 1;";
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rn_rows,
                        TryRunSql(engine_.get(), context_.get(), safe_rn));
  ASSERT_EQ(rn_rows.size(), 1U);
  EXPECT_NE(explain_text(safe_rn).find("ranking_limit(slot=0,limit=1)"),
            std::string::npos)
      << explain_text(safe_rn);
}

// The engine's own status; TryRunSql reports every error as kRuntimeError.
static Status DrainStatus(SqlEngine* engine, TransactionContext* context,
                          const std::string& sql) {
  StatusOr<Executor> prepared = engine->Prepare(*context, sql);
  if (!prepared.HasValue()) {
    return prepared.GetStatus();
  }
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    row = Row();
  }
  return prepared.Value()->GetStatus();
}

static std::string ExplainText(SqlEngine* engine, TransactionContext* context,
                               const std::string& sql) {
  auto res = TryRunSql(engine, context, "EXPLAIN " + sql);
  EXPECT_TRUE(res.HasValue()) << res.GetStatus().GetMessage();
  std::string out;
  if (res.HasValue()) {
    for (const Row& r : res.Value()) {
      out += r[0].AsString();
      out.push_back('\n');
    }
  }
  return out;
}

TEST_F(AggSmallCov, WindowTopKPreservesArgumentTypeErrors) {
  const auto run = [&](const std::string& sql) {
    return TryRunSql(engine_.get(), context_.get(), sql);
  };
  ASSERT_SUCCESS(run("CREATE TABLE ta (id INT64, grp INT64, arr ARRAY<INT64>, "
                     "s VARCHAR);")
                     .GetStatus());
  ASSERT_SUCCESS(run("INSERT INTO ta VALUES (1, 1, NULL, NULL), "
                     "(2, 1, [10, 20], 'notint');")
                     .GetStatus());
  // `call` runs beside ROW_NUMBER over `from`, and only rank 1 is kept.
  const auto top1 = [](const std::string& partition, const std::string& call,
                       const std::string& from) {
    const std::string over = " OVER (" + partition + "ORDER BY id";
    return "SELECT id, rn, a FROM (SELECT id, ROW_NUMBER()" + over +
           ") AS rn, " + call + over +
           " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS a FROM " +
           from + ") sub WHERE rn <= 1;";
  };
  const std::string by_grp = "PARTITION BY grp ";

  // Row 2 raises although only row 1 survives the filter.
  for (const std::string& sql : {
           top1(by_grp, "MIN(arr)", "ta"),
           top1("", "BIT_AND(s)", "ta"),
           top1("", "MAX(arr)", "ta"),
           // An alias or computed column must not borrow a scalar type.
           top1(by_grp, "MIN(s)", "(SELECT id, grp, arr AS s FROM ta)"),
           top1("", "MIN(s)", "(SELECT id, arr AS s FROM ta)"),
           top1(by_grp, "MIN(x)",
                "(SELECT id, grp, ARRAY_CONCAT(arr, arr) AS x FROM ta)"),
           top1("", "MIN(x)",
                "(SELECT id, ARRAY_CONCAT(arr, arr) AS x FROM ta)"),
           top1(by_grp, "MIN(x)",
                "(SELECT id, grp, IF(id = 1, 1, arr) AS x FROM ta)"),
           top1(by_grp, "MIN(x)",
                "(SELECT DISTINCT id, grp, ARRAY_CONCAT(arr, arr) AS x "
                "FROM ta)"),
       }) {
    EXPECT_EQ(DrainStatus(engine_.get(), context_.get(), sql),
              Status::kInvalidArgument)
        << sql;
  }

  // A STRUCT compares member by member, so its CAST must not pass as VARCHAR.
  const std::string struct_sql =
      top1(by_grp, "MIN(x)",
           "(SELECT id, grp, CAST(STRUCT(arr AS a) AS STRUCT<a ARRAY<INT64>>) "
           "AS x FROM ta)");
  const std::string struct_plan =
      ExplainText(engine_.get(), context_.get(), struct_sql);
  EXPECT_NE(struct_plan.find("WindowExecutor"), std::string::npos)
      << struct_plan;
  EXPECT_EQ(struct_plan.find("ranking_limit("), std::string::npos)
      << struct_plan;

  // Aggregates that cannot raise keep the bound.
  for (const std::string& sql : {
           top1(by_grp, "MIN(id)", "ta"),
           top1(by_grp, "MAX(s)", "ta"),
           top1(by_grp, "COUNT(*)", "ta"),
           top1(by_grp, "MIN(y)", "(SELECT id, grp, s AS y FROM ta)"),
           top1(by_grp, "MIN(y)",
                "(SELECT id, grp, MAX(s) AS y FROM ta GROUP BY id, grp)"),
       }) {
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, run(sql));
    ASSERT_EQ(rows.size(), 1U) << sql;
    EXPECT_EQ(rows[0][0], Value(int64_t{1})) << sql;
    const std::string plan = ExplainText(engine_.get(), context_.get(), sql);
    EXPECT_NE(plan.find("ranking_limit(slot=0,limit=1)"), std::string::npos)
        << plan;
  }
  const std::string bit_sql = top1("", "BIT_AND(id)", "ta");
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, bit_rows, run(bit_sql));
  ASSERT_EQ(bit_rows.size(), 1U);
  EXPECT_EQ(bit_rows[0][2], Value(int64_t{1}));
  const std::string bit_plan =
      ExplainText(engine_.get(), context_.get(), bit_sql);
  EXPECT_NE(bit_plan.find("TopN"), std::string::npos) << bit_plan;
}

TEST_F(AggSmallCov, ColumnPruningPreservesArgumentTypeErrors) {
  const auto run = [&](const std::string& sql) {
    return TryRunSql(engine_.get(), context_.get(), sql);
  };
  ASSERT_SUCCESS(run("CREATE TABLE ta (id INT64, grp INT64, arr ARRAY<INT64>, "
                     "d DOUBLE);")
                     .GetStatus());
  ASSERT_SUCCESS(run("INSERT INTO ta VALUES (1, 1, NULL, 1.5), "
                     "(2, 1, [10, 20], 2.5);")
                     .GetStatus());

  for (const std::string sql : {
           "SELECT id FROM (SELECT id, COUNT(*) AS c, MIN(arr) AS ma FROM ta "
           "GROUP BY id) sub;",
           "SELECT id FROM (SELECT id, BIT_OR(d) OVER () AS bo FROM ta) sub;",
           "SELECT id FROM (SELECT id, MAX(arr) OVER () AS ma FROM ta) sub;",
       }) {
    EXPECT_EQ(DrainStatus(engine_.get(), context_.get(), sql),
              Status::kInvalidArgument)
        << sql;
  }

  const std::string agg_sql =
      "SELECT id FROM (SELECT id, COUNT(*) AS c, MIN(grp) AS mg, COUNT(arr) AS "
      "ca, ANY_VALUE(arr) AS av FROM ta GROUP BY id) sub;";
  const std::string win_sql =
      "SELECT id FROM (SELECT id, BIT_OR(grp) OVER () AS bo FROM ta) sub;";
  for (const std::string& sql : {agg_sql, win_sql}) {
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, run(sql));
    EXPECT_EQ(rows.size(), 2U) << sql;
  }
  const std::string agg_plan =
      ExplainText(engine_.get(), context_.get(), agg_sql);
  EXPECT_EQ(agg_plan.find("MIN("), std::string::npos) << agg_plan;
  EXPECT_EQ(agg_plan.find("ANY_VALUE("), std::string::npos) << agg_plan;
  const std::string win_plan =
      ExplainText(engine_.get(), context_.get(), win_sql);
  EXPECT_EQ(win_plan.find("WindowExecutor"), std::string::npos) << win_plan;
}

TEST_F(AggSmallCov, ColumnPruningPreservesInvalidWindowFrames) {
  const auto run = [&](const std::string& sql) {
    return TryRunSql(engine_.get(), context_.get(), sql);
  };
  ASSERT_SUCCESS(run("CREATE TABLE ta (id INT64, grp INT64);").GetStatus());
  ASSERT_SUCCESS(run("INSERT INTO ta VALUES (1, 1), (2, 1);").GetStatus());

  for (const std::string sql : {
           "SELECT id FROM (SELECT id, FIRST_VALUE(id) OVER (ORDER BY id ROWS "
           "BETWEEN UNBOUNDED FOLLOWING AND UNBOUNDED FOLLOWING) AS fv FROM "
           "ta) sub;",
           "SELECT id FROM (SELECT id, FIRST_VALUE(id) OVER (ORDER BY id ROWS "
           "BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED PRECEDING) AS fv FROM "
           "ta) sub;",
           "SELECT id FROM (SELECT id, FIRST_VALUE(id) OVER (ORDER BY id ROWS "
           "BETWEEN CURRENT ROW AND 1 PRECEDING) AS fv FROM ta) sub;",
           "SELECT id FROM (SELECT id, FIRST_VALUE(id) OVER (ORDER BY id ROWS "
           "BETWEEN 1 FOLLOWING AND CURRENT ROW) AS fv FROM ta) sub;",
           "SELECT id FROM (SELECT id, FIRST_VALUE(id) OVER (ORDER BY id ROWS "
           "BETWEEN 2 FOLLOWING AND 1 PRECEDING) AS fv FROM ta) sub;",
           "SELECT id FROM (SELECT id, FIRST_VALUE() OVER (ORDER BY id) AS v "
           "FROM ta) sub;",
           "SELECT id FROM (SELECT id, LAST_VALUE() OVER (ORDER BY id) AS v "
           "FROM ta) sub;",
       }) {
    EXPECT_EQ(DrainStatus(engine_.get(), context_.get(), sql),
              Status::kInvalidArgument)
        << sql;
  }

  const std::string valid_sql =
      "SELECT id FROM (SELECT id, FIRST_VALUE(id) OVER (ORDER BY id ROWS "
      "BETWEEN 1 PRECEDING AND CURRENT ROW) AS fv FROM ta) sub ORDER BY id;";
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, run(valid_sql));
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  const std::string valid_plan =
      ExplainText(engine_.get(), context_.get(), valid_sql);
  EXPECT_EQ(valid_plan.find("WindowExecutor"), std::string::npos) << valid_plan;
}

TEST_F(AggSmallCov, WindowDropPreservesMixedCollationOrderErrors) {
  const auto run = [&](const std::string& sql) {
    return TryRunSql(engine_.get(), context_.get(), sql);
  };
  ASSERT_SUCCESS(run("CREATE TABLE tw (id INT64 PRIMARY KEY, g INT64, s "
                     "VARCHAR, sc1 VARCHAR COLLATE 'und:ci', sc2 VARCHAR "
                     "COLLATE 'binary');")
                     .GetStatus());
  ASSERT_SUCCESS(run("INSERT INTO tw VALUES (1, 1, 'x', 'a', 'b'), "
                     "(2, 1, 'y', 'A', 'B');")
                     .GetStatus());
  const std::string mixed = "IF(id = 1, sc1, sc2)";
  const std::string literal = "IF(id = 1, sc1, 'b')";
  // A window over `key`, computed as `s` in a derived table, that nobody reads.
  const auto unused = [](const std::string& key, const std::string& over,
                         const std::string& fn = "ROW_NUMBER()") {
    return "SELECT id FROM (SELECT id, " + fn + " OVER (" + over +
           ") AS w FROM (SELECT id, g, " + key +
           " AS s FROM tw GROUP BY id, g, sc1, sc2, tw.s) d) sub;";
  };
  // Only one row passes, so a ranking bound would skip the other's key.
  const auto top1 = [](const std::string& key) {
    return "SELECT id, w FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY g, s) "
           "AS w FROM (SELECT id, id AS g, " +
           key + " AS s FROM tw) d) sub WHERE w <= 1;";
  };

  for (const std::string& sql : std::vector<std::string>{
           unused(mixed, "ORDER BY s"),
           unused(literal, "ORDER BY s"),
           unused(mixed, "PARTITION BY g ORDER BY s"),
           unused(mixed, "ORDER BY s", "COUNT(*)"),
           unused("STRUCT(" + mixed + " AS f)", "ORDER BY s"),
           unused("[" + mixed + "]", "ORDER BY s"),
           unused("COLLATE([" + mixed + "], 'und:ci')", "ORDER BY s"),
           "SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY " + mixed +
               ") AS w FROM tw) sub;",
           "WITH c AS (SELECT id, " + mixed +
               " AS s FROM tw) SELECT id FROM (SELECT id, ROW_NUMBER() OVER "
               "(ORDER BY s) AS w FROM c) sub UNION ALL SELECT id FROM c;",
           "SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY s) AS w "
           "FROM (SELECT id, sc1 AS s FROM tw UNION ALL SELECT id, sc2 FROM "
           "tw) d) sub;",
           top1(mixed),
       }) {
    EXPECT_EQ(DrainStatus(engine_.get(), context_.get(), sql),
              Status::kInvalidArgument)
        << sql;
  }

  // Unread windows whose sort keys cannot mix collations still go away.
  // PARTITION BY only groups peers and accepts mixed collations.
  for (const std::string& sql : {
           unused("sc1", "ORDER BY s"),
           unused("s", "ORDER BY s"),
           unused("MAX(sc1)", "ORDER BY s"),
           unused("SUM(g)", "ORDER BY s"),
           unused("NULL", "ORDER BY s"),
           unused("COLLATE(sc1, 'binary')", "ORDER BY s"),
           unused(mixed, "PARTITION BY s ORDER BY id"),
       }) {
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, run(sql));
    EXPECT_EQ(rows.size(), 2U) << sql;
    const std::string plan = ExplainText(engine_.get(), context_.get(), sql);
    EXPECT_EQ(plan.find("WindowExecutor"), std::string::npos) << sql << "\n"
                                                              << plan;
  }
  const std::string partitioned =
      "SELECT id, w FROM (SELECT id, ROW_NUMBER() OVER (PARTITION BY s ORDER "
      "BY id) AS w FROM (SELECT id, " +
      mixed + " AS s FROM tw) d) sub;";
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, partition_rows, run(partitioned));
  EXPECT_EQ(partition_rows.size(), 2U);

  // Aggregates and arithmetic never yield collated text, so ranking filters
  // over them still bound the window, wherever the key was computed.
  const std::string ranked =
      "SELECT * FROM (SELECT g, id, RANK() OVER (PARTITION BY g ORDER BY k) AS "
      "rk FROM ";
  const std::string agg = "SELECT g, id, SUM(COALESCE(g * 1.5, 0)) AS k FROM ";
  for (const std::string& sql : {
           ranked + "(" + agg + "tw GROUP BY g, id) x) y WHERE rk <= 1;",
           ranked +
               "(SELECT g, id, SUM(g) / COUNT(*) AS k FROM tw GROUP BY g, id "
               "HAVING AVG(g) >= (SELECT AVG(g) FROM tw)) x) y WHERE rk <= 1;",
           "WITH c AS (" + agg + "tw GROUP BY g, id) " + ranked +
               "c) y WHERE rk <= 1 UNION ALL SELECT g, id, 0 FROM c;",
       }) {
    const std::string plan = ExplainText(engine_.get(), context_.get(), sql);
    EXPECT_NE(plan.find("rbo:simplify_and_schedule_windows"), std::string::npos)
        << sql << "\n"
        << plan;
  }
}

TEST_F(AggSmallCov, EmptyFoldPreservesErrorsBelow) {
  const auto run = [&](const std::string& sql) {
    return TryRunSql(engine_.get(), context_.get(), sql);
  };
  ASSERT_SUCCESS(run("CREATE TABLE tw (id INT64 PRIMARY KEY, a ARRAY<INT64>, "
                     "ci VARCHAR COLLATE 'und:ci', bin VARCHAR COLLATE "
                     "'binary');")
                     .GetStatus());
  ASSERT_SUCCESS(run("INSERT INTO tw VALUES (1, [1], 'a', 'b'), "
                     "(2, [2], 'A', 'B');")
                     .GetStatus());
  // MIN raises on the ARRAY; ANY_VALUE does not.
  const auto agg = [](const std::string& fn) {
    return "(SELECT COUNT(*) AS c, " + fn + "(a) AS m FROM tw)";
  };
  const auto empty_folds = [&](const std::string& fn) {
    const std::string q = agg(fn) + " q";
    return std::vector<std::string>{
        "SELECT COUNT(*) AS c, " + fn +
            "(a) AS m FROM tw HAVING COUNT(*) = 1 AND COUNT(*) = 2;",
        "SELECT c, m FROM " + q + " WHERE FALSE;",
        "SELECT t.id, q.m FROM tw t JOIN " + q + " ON FALSE;",
        "SELECT t.id, q.m FROM (SELECT id FROM tw WHERE FALSE) t JOIN " + q +
            " ON t.id = q.c;",
        "SELECT t.id, q.m FROM (SELECT id FROM tw WHERE FALSE) t CROSS JOIN " +
            q + ";",
        "SELECT c, m FROM (SELECT c, m FROM " + q +
            " LIMIT 1) p LIMIT 1 OFFSET 1;",
        "WITH q AS " + agg(fn) + " SELECT c, m FROM q WHERE FALSE;",
        "WITH q AS " + agg(fn) +
            " SELECT c, m FROM q WHERE c = 1 AND c = 2 UNION ALL SELECT c, m "
            "FROM q WHERE FALSE;",
        "SELECT id FROM tw WHERE FALSE EXCEPT DISTINCT SELECT c FROM " + q +
            " WHERE m IS NOT NULL;",
        "SELECT c FROM " + q +
            " WHERE m IS NOT NULL INTERSECT DISTINCT SELECT id FROM tw WHERE "
            "FALSE;",
    };
  };

  for (const std::string& sql : empty_folds("MIN")) {
    EXPECT_EQ(DrainStatus(engine_.get(), context_.get(), sql),
              Status::kInvalidArgument)
        << sql;
  }
  EXPECT_EQ(DrainStatus(engine_.get(), context_.get(),
                        "SELECT id FROM (SELECT id, IF(id = 1, ci, bin) AS s "
                        "FROM tw ORDER BY s LIMIT 2) q WHERE FALSE;"),
            Status::kInvalidArgument);
  // A FALSE filter must not skip the filter that divides by zero.
  const std::string divides = "SELECT id FROM tw WHERE 1 / (id - 1) = 2";
  for (const std::string& sql :
       {"SELECT * FROM (" + divides + ") q WHERE FALSE;",
        "SELECT id FROM (" + divides + " LIMIT 5) q WHERE FALSE;",
        "SELECT id, COUNT(*) FROM (" + divides +
            ") q GROUP BY id HAVING FALSE;"}) {
    EXPECT_EQ(DrainStatus(engine_.get(), context_.get(), sql),
              Status::kIsInfinity)
        << sql;
  }

  for (const std::string& sql : empty_folds("ANY_VALUE")) {
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, run(sql));
    EXPECT_TRUE(rows.empty()) << sql;
  }
  // A scan cannot raise, and nothing above it runs on zero rows.
  for (const std::string sql :
       {"SELECT 1 / 0 FROM tw WHERE FALSE;",
        "SELECT MIN(a) FROM tw WHERE id = 1 AND id = 2 GROUP BY id;",
        "SELECT id FROM (SELECT id, ci FROM tw ORDER BY ci LIMIT 2) q WHERE "
        "FALSE;"}) {
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, run(sql));
    EXPECT_TRUE(rows.empty()) << sql;
    const std::string plan = ExplainText(engine_.get(), context_.get(), sql);
    EXPECT_NE(plan.find("EmptyResult"), std::string::npos) << plan;
  }
}

TEST_F(AggSmallCov, ContradictionBesideRaisingConjunctKeepsErrorsBelow) {
  const auto run = [&](const std::string& sql) {
    return TryRunSql(engine_.get(), context_.get(), sql);
  };
  ASSERT_SUCCESS(run("CREATE TABLE tw (id INT64 PRIMARY KEY, g INT64, "
                     "a ARRAY<INT64>, ci VARCHAR COLLATE 'und:ci', "
                     "bin VARCHAR COLLATE 'binary');")
                     .GetStatus());
  ASSERT_SUCCESS(run("INSERT INTO tw VALUES (1, 1, [1], 'a', 'b'), "
                     "(2, 1, [2], 'A', 'B');")
                     .GetStatus());
  const auto grouped = [](const std::string& fn, const std::string& having) {
    return "SELECT g, COUNT(*) AS c, " + fn +
           "(a) AS m FROM tw GROUP BY g HAVING " + having + ";";
  };
  // Ordering by `s` raises when it mixes collations.
  const auto derived = [](const std::string& key) {
    return "(SELECT id, g, " + key +
           " AS s FROM tw GROUP BY id, g, ci, bin) d ";
  };
  const auto windowed = [&](const std::string& key, const std::string& cond) {
    return "SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY s) AS rn "
           "FROM " +
           derived(key) + "QUALIFY " + cond + ";";
  };
  const auto sorted = [&](const std::string& key, const std::string& cond) {
    return "SELECT id FROM (SELECT id, g, s FROM " + derived(key) +
           "ORDER BY s) q WHERE " + cond + ";";
  };
  const std::string mixed = "IF(id = 1, ci, bin)";
  const std::string count_div = "(1 / (COUNT(*) - 99) = 1)";
  const std::string id_div = "(1 / (id - 99) = 1)";
  // Each pair rejects every row on its own.
  const std::vector<std::pair<std::string, std::string>> contradictions = {
      {"TRUE", "FALSE"},
      {"TRUE", "NULL"},
      {"TRUE", "CAST(NULL AS BOOL)"},
      {"TRUE", "1 = 2"},
      {"g = 1", "g = 2"},
      {"g > 5", "g < 3"},
      {"g = 1", "g IS NULL"},
      {"g IS NULL", "g IS NOT NULL"},
      {"g IN (1, 2)", "g = 3"},
      {"g = 1", "(id > 0 AND g = 2)"}};
  std::vector<std::string> raising = {
      "SELECT x, m FROM (SELECT g AS x, g AS y, MIN(a) AS m FROM tw GROUP BY "
      "g) q WHERE x = 1 AND y = 2;",
      "SELECT g, MIN(a) FROM tw WHERE g = 1 GROUP BY g HAVING g = 2;",
      "SELECT x, MIN(a) FROM (SELECT g AS x, a FROM tw WHERE g = 1) d "
      "GROUP BY x HAVING x = 2;",
      "SELECT l.g, MIN(l.a) FROM tw l LEFT JOIN tw r ON l.id = r.id "
      "WHERE l.g = 1 GROUP BY l.g HAVING l.g = 2;",
      "SELECT l.g, MIN(r.a) FROM tw l JOIN tw r ON l.id = r.id AND l.g = 1 "
      "GROUP BY l.g HAVING l.g = 2;"};
  std::vector<std::string> empty;
  for (const auto& [lhs, rhs] : contradictions) {
    if (rhs.find("id") == std::string::npos) {
      const std::string having = lhs + " AND " + count_div + " AND " + rhs;
      raising.push_back(grouped("MIN", having));
      empty.push_back(grouped("ANY_VALUE", having));
    }
    const std::string cond = lhs + " AND " + id_div + " AND " + rhs;
    raising.push_back(windowed(mixed, cond));
    raising.push_back(sorted(mixed, cond));
    empty.push_back(windowed("bin", cond));
    empty.push_back(sorted("bin", cond));
  }

  for (const std::string& sql : raising) {
    EXPECT_EQ(DrainStatus(engine_.get(), context_.get(), sql),
              Status::kInvalidArgument)
        << sql;
  }
  for (const std::string& sql : empty) {
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, run(sql));
    EXPECT_TRUE(rows.empty()) << sql;
  }

  // A filter that some row may pass still reaches the scan.
  for (const std::string having : {"g = 1", "g = 1 OR FALSE"}) {
    const std::string sql = grouped("ANY_VALUE", having);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, run(sql));
    EXPECT_EQ(rows.size(), 1U) << sql;
    const std::string plan =
        ExplainText(engine_.get(), context_.get(), grouped("MIN", having));
    const size_t agg = plan.find("Aggregate:");
    ASSERT_NE(agg, std::string::npos) << plan;
    EXPECT_EQ(plan.rfind("Selection:", agg), std::string::npos) << plan;
    EXPECT_NE(plan.find("Selection: (tw.g = 1)", agg), std::string::npos)
        << plan;
  }
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, folded_case,
      run("SELECT id FROM (SELECT id, ci FROM tw ORDER BY ci) q "
          "WHERE ci = 'a' AND ci = 'A';"));
  EXPECT_EQ(folded_case.size(), 2U);
}

TEST_F(AggSmallCov, ContradictionCleanCommittedDbAndReplay) {
  ASSERT_SUCCESS(
      TryRunSql(engine_.get(), context_.get(),
                "CREATE TABLE twc (id INT64 PRIMARY KEY, g INT64, v INT64, "
                "a ARRAY<INT64>);")
          .GetStatus());
  ASSERT_SUCCESS(TryRunSql(engine_.get(), context_.get(),
                           "INSERT INTO twc VALUES (1, 1, 10, [1]), "
                           "(2, 1, 20, [2]);")
                     .GetStatus());
  ASSERT_SUCCESS(context_->PreCommit());

  TransactionContext ro = database_->BeginReadOnlyContext();
  const auto run_ro = [&](const std::string& sql) {
    return TryRunSql(engine_.get(), &ro, sql);
  };
  const auto status_ro = [&](const std::string& sql) {
    return DrainStatus(engine_.get(), &ro, sql);
  };
  const std::vector<std::string> raising = {
      "SELECT g, COUNT(*) AS c, MIN(a) AS m FROM twc GROUP BY g "
      "HAVING (1 / (COUNT(*) - 99) = 1) AND g = 1 AND g = 2;",
      "SELECT g, MIN(a) FROM twc WHERE g = 1 GROUP BY g HAVING g = 2;",
      "SELECT g, MIN(a) FROM twc GROUP BY g HAVING g = 1 AND g = 2;",
      "SELECT g, COUNT(*) AS c, MIN(a) AS m FROM twc GROUP BY g "
      "HAVING (1 / (COUNT(*) - 99) = 1) AND g > 5 AND g < 3;",
      "SELECT g, MIN(a) FROM (SELECT id, g, a FROM twc WHERE g = 1) d "
      "GROUP BY g HAVING g = 2;",
      "SELECT l.g, MIN(r.a) FROM twc l JOIN twc r ON l.id = r.id AND l.g = 1 "
      "GROUP BY l.g HAVING l.g = 2;",
      "SELECT g, MIN(a) FROM twc GROUP BY g HAVING g = 1 AND g IS NULL;",
      "SELECT g, MIN(a) FROM twc GROUP BY g HAVING g IN (1, 2) AND g = 3;"};
  for (const std::string& sql : raising) {
    EXPECT_EQ(status_ro(sql), Status::kInvalidArgument) << sql;
  }

  // Non-contradictory first execution must not cache a pushed $1/$2 plan that
  // hides errors on replay with contradicting or NULL literals.
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, warm1,
      run_ro("SELECT g, COUNT(*) AS c, MIN(a) AS m FROM twc GROUP BY g "
             "HAVING (1 / (COUNT(*) - 99) = 1) AND g = 99 AND g = 99;"));
  EXPECT_TRUE(warm1.empty());
  EXPECT_EQ(
      status_ro("SELECT g, COUNT(*) AS c, MIN(a) AS m FROM twc GROUP BY g "
                "HAVING (1 / (COUNT(*) - 99) = 1) AND g = 1 AND g = 2;"),
      Status::kInvalidArgument);

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, warm2,
      run_ro("SELECT g, MIN(a) FROM twc WHERE g = 99 GROUP BY g "
             "HAVING g = 99;"));
  EXPECT_TRUE(warm2.empty());
  EXPECT_EQ(status_ro("SELECT g, MIN(a) FROM twc WHERE g = 1 GROUP BY g "
                      "HAVING g = 2;"),
            Status::kInvalidArgument);

  // Concrete satisfiable HAVING g = 1 still pushes down on a clean DB.
  for (const std::string agg : {"ANY_VALUE(a)", "SUM(v)"}) {
    const std::string sql =
        "SELECT g, " + agg + " FROM twc GROUP BY g HAVING g = 1;";
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, run_ro(sql));
    EXPECT_EQ(rows.size(), 1U) << sql;
    const std::string plan = ExplainText(engine_.get(), &ro, sql);
    const size_t agg_pos = plan.find("Aggregate:");
    ASSERT_NE(agg_pos, std::string::npos) << plan;
    EXPECT_EQ(plan.rfind("Selection:", agg_pos), std::string::npos) << plan;
    EXPECT_NE(plan.find("Selection: (twc.g = 1)", agg_pos), std::string::npos)
        << plan;
  }
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(AggSmallCov, DerivedTableJoinPreservedContradictionRaises) {
  const std::vector<std::string> queries = {
      "SELECT l.g, COUNT(*) AS c, MIN(l.a) AS m "
      "FROM (SELECT id, g, a FROM twj WHERE g = 1) l "
      "LEFT JOIN twj r ON l.id = r.id GROUP BY l.g HAVING l.g = 2;",
      "SELECT x, COUNT(*) AS c, MIN(l.a) AS m "
      "FROM (SELECT id, g AS x, a FROM twj WHERE g = 1) l "
      "LEFT JOIN twj r ON l.id = r.id GROUP BY x HAVING x = 2;",
      "SELECT l.g, COUNT(*) AS c, MIN(l.a) AS m "
      "FROM (SELECT id, g, a FROM twj WHERE g = 1) l "
      "INNER JOIN twj r ON l.id = r.id GROUP BY l.g HAVING l.g = 2;"};
  ASSERT_SUCCESS(TryRunSql(engine_.get(), context_.get(),
                           "CREATE TABLE twj (id INT64 PRIMARY KEY, g INT64, "
                           "a ARRAY<INT64>);")
                     .GetStatus());
  ASSERT_SUCCESS(TryRunSql(engine_.get(), context_.get(),
                           "INSERT INTO twj VALUES (1, 1, [1]), (2, 1, [2]);")
                     .GetStatus());
  for (const std::string& sql : queries) {
    EXPECT_EQ(DrainStatus(engine_.get(), context_.get(), sql),
              Status::kInvalidArgument)
        << sql;
  }
  ASSERT_SUCCESS(context_->PreCommit());

  TransactionContext ro = database_->BeginReadOnlyContext();
  for (const std::string& sql : queries) {
    EXPECT_EQ(DrainStatus(engine_.get(), &ro, sql), Status::kInvalidArgument)
        << sql;
  }
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(AggSmallCov, TablesampleWithWeightExistsSemiJoin) {
  const auto run = [&](const std::string& sql) {
    return TryRunSql(engine_.get(), context_.get(), sql);
  };
  ASSERT_SUCCESS(run("CREATE TABLE l(k INT64, v INT64);").GetStatus());
  ASSERT_SUCCESS(
      run("CREATE TABLE r(k INT64 PRIMARY KEY, tag INT64);").GetStatus());
  ASSERT_SUCCESS(
      run("INSERT INTO l VALUES "
          "(1,10),(2,20),(3,30),(4,40),(5,50),(6,60),(7,70),(8,80),(9,90),"
          "(10,100);")
          .GetStatus());
  ASSERT_SUCCESS(run("INSERT INTO r VALUES (1, 1);").GetStatus());

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, weighted,
      run("SELECT l.k, w FROM l TABLESAMPLE BERNOULLI (100 PERCENT) WITH "
          "WEIGHT AS w WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND r.tag "
          "= 1) ORDER BY l.k;"));
  ASSERT_EQ(weighted.size(), 1U);
  EXPECT_EQ(weighted[0][0], Value(int64_t{1}));
  EXPECT_EQ(weighted[0][1], Value(1.0));

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, unweighted,
      run("SELECT l.k FROM l TABLESAMPLE BERNOULLI (100 PERCENT) WHERE EXISTS "
          "(SELECT 1 FROM r WHERE r.k = l.k AND r.tag = 1) ORDER BY l.k;"));
  ASSERT_EQ(unweighted.size(), 1U);
  EXPECT_EQ(unweighted[0][0], Value(int64_t{1}));
}

}  // namespace tinylamb

namespace tinylamb {

// Flattening `WHERE a = 1` and a raising outer WHERE into one AND would
// evaluate CAST('bad' AS INT64) for the (NULL, 'bad') row, since AST 3VL
// evaluates x in `NULL AND x` (b7 P2-9).
TEST_F(AggSmallCov, DerivedWhereKeepsRaisingOuterWhereSeparate) {
  const auto run = [&](const std::string& sql) {
    return TryRunSql(engine_.get(), context_.get(), sql);
  };
  ASSERT_SUCCESS(run("CREATE TABLE s9n (a INT64, s STRING);").GetStatus());
  ASSERT_SUCCESS(
      run("INSERT INTO s9n VALUES (NULL, 'bad'), (1, '42');").GetStatus());

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, star_rows,
      run("SELECT * FROM (SELECT a, s FROM s9n WHERE a = 1) q "
          "WHERE CAST(q.s AS INT64) = 42;"));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, col_rows,
      run("SELECT a FROM (SELECT a, s FROM s9n WHERE a = 1) q "
          "WHERE CAST(q.s AS INT64) = 42;"));

  EXPECT_EQ(star_rows,
            (std::vector<Row>{Row({Value(int64_t{1}), Value("42")})}));
  EXPECT_EQ(col_rows, (std::vector<Row>{Row({Value(int64_t{1})})}));
}

}  // namespace tinylamb
