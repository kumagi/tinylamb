/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <limits>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/parallel_work.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "index/index_schema.hpp"
#include "plan/cascades.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/optimizer.hpp"
#include "plan/parallel_thresholds.hpp"
#include "plan/query_data.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "type/column.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {
// Executes one statement and returns the materialized rows.  A prepare or
// execution failure surfaces as a runtime_error carrying the diagnostic.
std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  // One retry for empty diagnostics: a failed Prepare with no LastError is
  // the external parse child being transiently unavailable under load, not
  // a legitimate SQL error (real errors always carry a message).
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

// Prepares (and drains) an EXPLAIN statement, returning the plan text.  Used
// to confirm that a query shape reached the intended physical operator.
std::string ExplainSql(SqlEngine* engine, TransactionContext* ctx,
                       const std::string& sql) {
  StatusOr<Executor> prepared = engine->Prepare(*ctx, "EXPLAIN " + sql);
  if (!prepared.HasValue()) {
    throw std::runtime_error(engine->LastError());
  }
  std::string plan;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    if (!plan.empty()) {
      plan += '\n';
    }
    plan += row[0].AsString();
  }
  const Status st = prepared.Value()->GetStatus();
  if (st != Status::kSuccess) {
    throw std::runtime_error(st.GetMessage());
  }
  return plan;
}
}  // namespace

// Rich optimizer fixture: several tables with varied shapes (primary keys,
// single- and multi-column indexes, an unindexed table, a UNIQUE dimension)
// so SQL queries exercise implementation rules, memo exploration and costing
// branches.  Mirrors plan/optimizer_test.cpp conventions.
class CascadesRulesCoverageTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "GoogleSql frontend unavailable";
    }
    prefix_ = "cascades_rules_coverage-" + RandomString();
    database_ = Database::Create(prefix_).MoveValue();
    engine_ = std::make_unique<SqlEngine>(*database_);
    BuildSchema();
    // Begin the query transaction only after the fixture commits, so its
    // MVCC snapshot sees the loaded rows.
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  }

  void BuildSchema() {
    TransactionContext ctx = database_->BeginContext();
    {
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          database_->CreateTable(
              ctx, Schema("Sc1", {Column("c1", ValueType::kInt64,
                                         Constraint(Constraint::kPrimaryKey)),
                                  Column("c2", ValueType::kVarChar),
                                  Column("c3", ValueType::kDouble)})));
      for (int i = 0; i < 100; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_,
                       Row({Value(i), Value("c2-" + std::to_string(i % 7)),
                            Value(i + 9.9)}))
                .GetStatus());
      }
      ASSERT_SUCCESS(
          database_->CreateIndex(ctx, "Sc1", IndexSchema("Sc1PK", {0})));
      ASSERT_SUCCESS(
          database_->CreateIndex(ctx, "Sc1", IndexSchema("KeyIdx", {1, 2})));
    }
    {
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          database_->CreateTable(
              ctx, Schema("Sc2", {Column("d1", ValueType::kInt64,
                                         Constraint(Constraint::kPrimaryKey)),
                                  Column("d2", ValueType::kDouble),
                                  Column("d3", ValueType::kVarChar),
                                  Column("d4", ValueType::kInt64)})));
      for (int i = 0; i < 200; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(i + 0.2),
                                      Value("d3-" + std::to_string(i % 10)),
                                      Value(i % 4)}))
                .GetStatus());
      }
      ASSERT_SUCCESS(
          database_->CreateIndex(ctx, "Sc2", IndexSchema("Sc2PK", {0})));
      ASSERT_SUCCESS(database_->CreateIndex(
          ctx, "Sc2",
          IndexSchema("NameIdx", {2, 3}, {0, 1}, IndexMode::kNonUnique)));
    }
    {
      // No primary key / no index: full-scan-only relation.
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          database_->CreateTable(
              ctx, Schema("Sc3", {Column("e1", ValueType::kInt64),
                                  Column("e2", ValueType::kDouble)})));
      for (int i = 20; i > 0; --i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(i + 53.4)})).GetStatus());
      }
    }
    {
      // Single-column non-unique index for skip-scan / bitmap shapes.
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          database_->CreateTable(
              ctx, Schema("Sc4", {Column("f1", ValueType::kInt64),
                                  Column("f2", ValueType::kVarChar)})));
      for (int i = 0; i < 100; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(std::to_string(i % 4))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(database_->CreateIndex(
          ctx, "Sc4", IndexSchema("Sc4_IDX", {1}, {}, IndexMode::kNonUnique)));
    }
    {
      // UNIQUE (non-PK) dimension for join-elimination / semi-join rewrites.
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          database_->CreateTable(
              ctx, Schema("Dim", {Column("k", ValueType::kInt64,
                                         Constraint(Constraint::kUnique)),
                                  Column("v", ValueType::kVarChar)})));
      for (int i = 0; i < 10; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_,
                       Row({Value(i), Value("dim" + std::to_string(i))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(
          database_->CreateIndex(ctx, "Dim", IndexSchema("DimK", {0})));
    }
    {
      // Fact table referencing Dim keys, including values outside Dim and a
      // NULL (unmatched rows for outer/anti join shapes).
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          database_->CreateTable(
              ctx, Schema("Fact", {Column("fk", ValueType::kInt64),
                                   Column("payload", ValueType::kInt64)})));
      for (int i = 0; i < 12; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i % 13), Value(i)})).GetStatus());
      }
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());

    auto stat_tx = database_->BeginContext();
    for (const char* name : {"Sc1", "Sc2", "Sc3", "Sc4", "Dim", "Fact"}) {
      ASSERT_SUCCESS(database_->RefreshStatistics(stat_tx, name));
    }
    ASSERT_SUCCESS(stat_tx.PreCommit());
  }

  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  std::vector<Row> Run(const std::string& sql) {
    return RunSql(engine_.get(), context_.get(), sql);
  }
  std::string Explain(const std::string& sql) {
    return ExplainSql(engine_.get(), context_.get(), sql);
  }

  std::string prefix_;
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(CascadesRulesCoverageTest, GroupedSqlSelectsHashAndStreamAlternatives) {
  const std::string hash_sql =
      "SELECT d4 AS g, COUNT(*) AS n, SUM(d1) AS total FROM Sc2 GROUP BY d4";
  const std::string hash_explain = Explain(hash_sql);
  EXPECT_NE(hash_explain.find("Aggregate strategy=hash"), std::string::npos)
      << hash_explain;
  const auto rows = Run(hash_sql);
  ASSERT_EQ(rows.size(), 4U);
  for (const Row& row : rows) {
    EXPECT_EQ(row[1], Value(50));
    EXPECT_EQ(row[2], Value(4900 + (50 * row[0].value.int_value)));
  }

  // Request the index order so a streaming aggregate can also satisfy
  // ORDER BY. Without the ordering requirement a hash plan is valid.
  const std::string stream_sql =
      "SELECT f2 AS k, COUNT(*) AS n FROM Sc4 GROUP BY f2 ORDER BY f2";
  EXPECT_NE(Explain(stream_sql).find("StreamAggregate"), std::string::npos)
      << Explain(stream_sql);
  const auto unique_rows = Run(stream_sql);
  ASSERT_EQ(unique_rows.size(), 4U);
  for (const Row& row : unique_rows) {
    EXPECT_EQ(row[1], Value(25));
  }
}

TEST_F(CascadesRulesCoverageTest, IntegerAvgKeepsWideNumeratorAcrossDistinct) {
  Run("CREATE TABLE avg_inputs (g INT64, x INT64)");
  Run("INSERT INTO avg_inputs VALUES "
      "(1, 9007199254740993), (1, -9007199254740992), (1, 0), (1, 0), "
      "(1, NULL), (2, 9223372036854775807), (2, 9223372036854775807), "
      "(3, NULL)");

  const auto paired =
      Run("SELECT g, SUM(x), AVG(x) FROM avg_inputs WHERE g != 2 "
          "GROUP BY g ORDER BY g");
  const auto grouped =
      Run("SELECT g, AVG(x), AVG(CAST(x AS FLOAT64)) "
          "FROM avg_inputs GROUP BY g ORDER BY g");
  const auto distinct =
      Run("SELECT g, AVG(DISTINCT x) "
          "FROM avg_inputs GROUP BY g ORDER BY g");
  const auto mixed =
      Run("SELECT g, AVG(x), COUNT(DISTINCT x) "
          "FROM avg_inputs GROUP BY g ORDER BY g");

  // The low bit survives cancellation only if rounding follows accumulation.
  // Group 2 needs a numerator wider than an ordinary INT64 SUM result.
  EXPECT_EQ(paired, (std::vector<Row>{Row({Value(1), Value(1), Value(0.25)}),
                                      Row({Value(3), Value(), Value()})}));
  EXPECT_EQ(grouped,
            (std::vector<Row>{Row({Value(1), Value(0.25), Value(0.0)}),
                              Row({Value(2), Value(0x1p63), Value(0x1p63)}),
                              Row({Value(3), Value(), Value()})}));
  EXPECT_EQ(distinct, (std::vector<Row>{Row({Value(1), Value(1.0 / 3.0)}),
                                        Row({Value(2), Value(0x1p63)}),
                                        Row({Value(3), Value()})}));
  EXPECT_EQ(mixed, (std::vector<Row>{Row({Value(1), Value(0.25), Value(3)}),
                                     Row({Value(2), Value(0x1p63), Value(1)}),
                                     Row({Value(3), Value(), Value(0)})}));
}

TEST_F(CascadesRulesCoverageTest, OrderedDistinctSelectsSortDistinct) {
  const std::string sql = "SELECT DISTINCT e1, e2 FROM Sc3 ORDER BY e1, e2";
  const std::string plan = Explain(sql);
  EXPECT_NE(plan.find("SortDistinct"), std::string::npos) << plan;
  EXPECT_EQ(Run(sql).size(), 20U);
}

TEST_F(CascadesRulesCoverageTest, DistinctUsesProjectedKeysAndStatistics) {
  const std::string unique =
      "SELECT DISTINCT c1 AS k FROM Sc1 WHERE c1 < 4 ORDER BY k";
  EXPECT_EQ(Explain(unique).find("Distinct"), std::string::npos)
      << Explain(unique);
  EXPECT_EQ(Run(unique), (std::vector<Row>{Row({Value(0)}), Row({Value(1)}),
                                           Row({Value(2)}), Row({Value(3)})}));
  const std::string non_unique = "SELECT DISTINCT c2 FROM Sc1";
  EXPECT_EQ(Run(non_unique).size(), 7U);
  // f2 is base column 1 but column 0 in the covering scan's statistics.
  const std::string skip = "SELECT DISTINCT f2 FROM Sc4 ORDER BY f2";
  EXPECT_NE(Explain(skip).find("SkipScanDistinct"), std::string::npos)
      << Explain(skip);
  EXPECT_EQ(Run(skip).size(), 4U);
}

TEST_F(CascadesRulesCoverageTest, RichGroupedSqlKeepsTypedNullArray) {
  Run("CREATE TABLE audit_group_nulls (g INT64, v INT64)");
  Run("INSERT INTO audit_group_nulls VALUES (1, NULL), (1, NULL)");
  const auto rows =
      Run("SELECT g, ARRAY_AGG(v) FROM audit_group_nulls GROUP BY g");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][1].ArrayElementSqlType(), "INT64");
  ASSERT_EQ(rows[0][1].ArrayElements().size(), 2U);
  EXPECT_TRUE(rows[0][1].ArrayElements()[0].IsNull());
}

TEST_F(CascadesRulesCoverageTest, GroupedSqlKeepsUnselectedGroupingKeys) {
  // Distinct pairs must survive even when the final projection repeats d4.
  const auto rows = Run("SELECT d4 FROM Sc2 GROUP BY d4, d1");
  EXPECT_EQ(rows.size(), 200U);
}

// ---------------------------------------------------------------------------
// Join enumeration, associativity, commutativity
// ---------------------------------------------------------------------------

TEST_F(CascadesRulesCoverageTest, TwoTableEquiJoinPlansAndExecutes) {
  const auto rows =
      Run("SELECT sc1.c1, sc2.d4 FROM sc1 JOIN sc2 "
          "ON sc1.c1 = sc2.d1 WHERE sc1.c1 < 10");
  EXPECT_EQ(rows.size(), 10U);
}

TEST_F(CascadesRulesCoverageTest, ThreeTableChainJoin) {
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1 JOIN sc2 ON sc1.c1 = sc2.d1 "
          "JOIN dim ON sc2.d4 = dim.k WHERE sc1.c1 < 8");
  EXPECT_EQ(rows.size(), 8U);
}

TEST_F(CascadesRulesCoverageTest, FourTableJoinEnumeratesOrders) {
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1, sc2, dim, fact "
          "WHERE sc1.c1 = sc2.d1 AND sc2.d4 = dim.k AND dim.k = fact.fk "
          "AND sc1.c1 < 4");
  EXPECT_EQ(rows.size(), 4U);
}

TEST_F(CascadesRulesCoverageTest, FiveTableJoinPlans) {
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1 JOIN sc2 ON sc1.c1 = sc2.d1 "
          "JOIN dim ON sc2.d4 = dim.k JOIN fact ON dim.k = fact.fk "
          "JOIN sc3 ON fact.payload = sc3.e1 LIMIT 3");
  EXPECT_LE(rows.size(), 3U);
}

TEST_F(CascadesRulesCoverageTest, CommaJoinWithEqualityBecomesInnerJoin) {
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1, sc2 "
          "WHERE sc1.c1 = sc2.d1 AND sc1.c1 < 5");
  EXPECT_EQ(rows.size(), 5U);
}

TEST_F(CascadesRulesCoverageTest, CommaJoinWithInequalityStaysCartesian) {
  // Non-equi comma join: batch nested loop / product paths, no hash join.
  const auto rows =
      Run("SELECT sc1.c1, sc3.e1 FROM sc1, sc3 "
          "WHERE sc1.c1 < sc3.e1 AND sc1.c1 < 3");
  EXPECT_FALSE(rows.empty());
}

TEST_F(CascadesRulesCoverageTest, AliasedSelfJoin) {
  const auto rows =
      Run("SELECT a.c1 FROM sc1 a JOIN sc1 b ON a.c1 = b.c1 "
          "WHERE a.c1 < 5 AND b.c3 > 10.0");
  // c1=0 carries c3=9.9, which fails b.c3 > 10.
  EXPECT_EQ(rows.size(), 4U);
}

TEST_F(CascadesRulesCoverageTest, SelfJoinEliminationOnUniqueKey) {
  // dim.k is UNIQUE: the self join is the identity and may be eliminated.
  const auto rows = Run("SELECT a.k FROM dim a JOIN dim b ON a.k = b.k");
  EXPECT_EQ(rows.size(), 10U);
}

TEST_F(CascadesRulesCoverageTest, RightJoinNormalizesToLeft) {
  const auto rows =
      Run("SELECT sc1.c1, sc3.e1 FROM sc1 RIGHT JOIN sc3 "
          "ON sc1.c1 = sc3.e1 WHERE sc3.e1 <= 5");
  EXPECT_EQ(rows.size(), 5U);
}

TEST_F(CascadesRulesCoverageTest, FullOuterJoinPlans) {
  const auto rows =
      Run("SELECT sc1.c1, fact.fk FROM sc1 FULL JOIN fact "
          "ON sc1.c1 = fact.fk WHERE sc1.c1 < 3 OR fact.fk > 11");
  EXPECT_GE(rows.size(), 2U);
}

TEST_F(CascadesRulesCoverageTest, LeftJoinNonEquiUsesNestedLoop) {
  const auto rows =
      Run("SELECT sc1.c1, sc3.e1 FROM sc1 LEFT JOIN sc3 "
          "ON sc1.c1 < sc3.e1 WHERE sc1.c1 < 2");
  EXPECT_GE(rows.size(), 2U);
}

TEST_F(CascadesRulesCoverageTest, LeftJoinTruePredicatePadsAllRows) {
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1 LEFT JOIN sc3 ON 1 = 1 "
          "WHERE sc1.c1 < 2");
  EXPECT_GT(rows.size(), 2U);
}

TEST_F(CascadesRulesCoverageTest, LeftJoinFalsePredicateKeepsLeftRows) {
  const auto rows =
      Run("SELECT sc1.c1, sc3.e1 FROM sc1 LEFT JOIN sc3 ON 1 = 2 "
          "WHERE sc1.c1 < 3");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][1], Value());
}

TEST_F(CascadesRulesCoverageTest, LeftJoinFilterOnLeftSidePushesBelow) {
  // WHERE on the preserved side of a LEFT join pushes into the scan.
  const auto rows =
      Run("SELECT sc1.c1, fact.fk FROM sc1 LEFT JOIN fact "
          "ON sc1.c1 = fact.fk WHERE sc1.c1 > 95");
  EXPECT_EQ(rows.size(), 4U);
}

TEST_F(CascadesRulesCoverageTest, LeftJoinFilterOnRightSideStaysAbove) {
  // WHERE on the null-supplying side must NOT push below the join.
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1 LEFT JOIN fact "
          "ON sc1.c1 = fact.fk WHERE fact.payload > 5");
  EXPECT_EQ(rows.size(), 6U);
}

TEST_F(CascadesRulesCoverageTest, OuterJoinSliceEliminatesUnusedUniqueRight) {
  // Only Dim's unique key is referenced; Dim is dropped from the plan.
  const auto rows =
      Run("SELECT fact.fk, dim.k FROM fact LEFT JOIN dim ON fact.fk = dim.k "
          "WHERE fact.fk < 3");
  EXPECT_EQ(rows.size(), 3U);
}

TEST_F(CascadesRulesCoverageTest, SemiJoinViaInSubquery) {
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1 WHERE sc1.c1 IN "
          "(SELECT fact.fk FROM fact) AND sc1.c1 < 12");
  EXPECT_EQ(rows.size(), 12U);
}

TEST_F(CascadesRulesCoverageTest, AntiJoinViaNotInSubquery) {
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1 WHERE sc1.c1 NOT IN "
          "(SELECT fact.fk FROM fact) AND sc1.c1 < 20");
  EXPECT_EQ(rows.size(), 8U);
}

TEST_F(CascadesRulesCoverageTest, SemiJoinViaExists) {
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1 WHERE EXISTS "
          "(SELECT 1 FROM fact WHERE fact.fk = sc1.c1) "
          "AND sc1.c1 < 12");
  EXPECT_EQ(rows.size(), 12U);
}

TEST_F(CascadesRulesCoverageTest, AntiJoinViaNotExists) {
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1 WHERE NOT EXISTS "
          "(SELECT 1 FROM fact WHERE fact.fk = sc1.c1) "
          "AND sc1.c1 < 20");
  EXPECT_EQ(rows.size(), 8U);
}

TEST_F(CascadesRulesCoverageTest, SemiJoinPushesThroughInnerJoin) {
  // The semi join's leftover conjuncts move across the inner join edge.
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1 JOIN sc2 ON sc1.c1 = sc2.d1 WHERE sc1.c1 IN "
          "(SELECT fact.fk FROM fact) AND sc1.c1 < 6");
  EXPECT_EQ(rows.size(), 6U);
}

TEST_F(CascadesRulesCoverageTest, InLiteralListUsesPointLookup) {
  const auto rows = Run("SELECT sc1.c1 FROM sc1 WHERE sc1.c1 IN (1, 3, 5)");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
}

TEST_F(CascadesRulesCoverageTest, InLiteralListWithNullAndCrossType) {
  // A NULL IN item is never satisfiable and must not reach the point-union
  // sort (Value ordering throws on NULL/cross-typed pairs): the list still
  // probes {1, 3} and the residual predicate keeps three-valued semantics.
  const auto null_rows =
      Run("SELECT sc1.c1 FROM sc1 WHERE sc1.c1 IN (1, 3, NULL) "
          "ORDER BY sc1.c1");
  ASSERT_EQ(null_rows.size(), 2U);
  EXPECT_EQ(null_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(null_rows[1][0], Value(int64_t{3}));
  // A cross-typed numeric constant must keep full-scan semantics: 2.0
  // compares equal to INT64 2, which a DOUBLE-encoded seek key would miss.
  const auto double_rows =
      Run("SELECT sc1.c1 FROM sc1 WHERE sc1.c1 IN (1, 3.0) "
          "ORDER BY sc1.c1");
  ASSERT_EQ(double_rows.size(), 2U);
  EXPECT_EQ(double_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(double_rows[1][0], Value(int64_t{3}));
  // The same holds for range bounds: `c1 = 2.0` and `0.5 < c1 < 2.5` must
  // find INT64 rows even though DOUBLE bounds cannot drive the index.
  const auto eq_rows = Run("SELECT sc1.c1 FROM sc1 WHERE sc1.c1 = 2.0");
  ASSERT_EQ(eq_rows.size(), 1U);
  EXPECT_EQ(eq_rows[0][0], Value(int64_t{2}));
  const auto band_rows =
      Run("SELECT sc1.c1 FROM sc1 WHERE sc1.c1 > 0.5 AND sc1.c1 < 2.5 "
          "ORDER BY sc1.c1");
  ASSERT_EQ(band_rows.size(), 2U);
  EXPECT_EQ(band_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(band_rows[1][0], Value(int64_t{2}));
}

TEST_F(CascadesRulesCoverageTest, MultiDisjunctOrPreservesResults) {
  const auto rows =
      Run("SELECT sc1.c1 FROM sc1 WHERE sc1.c1 = 1 OR sc1.c1 = 3 OR "
          "sc1.c1 = 5 ORDER BY sc1.c1");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(1));
  EXPECT_EQ(rows[1][0], Value(3));
  EXPECT_EQ(rows[2][0], Value(5));
}

TEST_F(CascadesRulesCoverageTest, ExplainSemiJoinMentionsJoinOperator) {
  const std::string plan = Explain(
      "SELECT sc1.c1 FROM sc1 WHERE EXISTS "
      "(SELECT 1 FROM fact WHERE fact.fk = sc1.c1)");
  ASSERT_FALSE(plan.empty());
  // The test promises a semi-join shows up in EXPLAIN; a non-empty plan alone
  // would pass even if the optimizer picked an unrelated physical operator.
  EXPECT_TRUE(plan.find("Join") != std::string::npos ||
              plan.find("join") != std::string::npos)
      << plan;
}

// ---------------------------------------------------------------------------
// Aggregation family
// ---------------------------------------------------------------------------

TEST_F(CascadesRulesCoverageTest, CountStarUsesNormalAggregation) {
  const auto rows = Run("SELECT COUNT(*) FROM sc1");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{100}));
}

TEST_F(CascadesRulesCoverageTest, CountNonNullColumnRewritesToCountStar) {
  const std::string sql = "SELECT COUNT(c1) FROM sc1";
  const std::string plan = Explain(sql);
  EXPECT_NE(plan.find("COUNT(*)"), std::string::npos) << plan;
  const auto rows = Run(sql);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{100}));
  // Statistics showing no observed NULLs are not a NOT NULL proof.
  const std::string nullable_plan = Explain("SELECT COUNT(d4) FROM sc2");
  EXPECT_EQ(nullable_plan.find("COUNT(*)"), std::string::npos) << nullable_plan;
}

TEST_F(CascadesRulesCoverageTest, AggregateOverOrPreservesPredicateEvaluation) {
  const std::string sql =
      "SELECT COUNT(*), SUM(c1) FROM sc1 WHERE c1 < 3 OR c3 > 106";
  const std::string plan = Explain(sql);
  // Splitting OR into independently evaluated UNION branches needs a
  // non-throwing proof; retaining the original predicate is valid.
  EXPECT_NE(plan.find(" OR "), std::string::npos) << plan;
  const auto rows = Run(sql);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(6));
  EXPECT_EQ(rows[0][1], Value(297));
}

TEST_F(CascadesRulesCoverageTest, GroupByWithHavingOnGroupingKey) {
  const auto rows =
      Run("SELECT d4, COUNT(*) FROM sc2 GROUP BY d4 "
          "HAVING d4 >= 2 ORDER BY d4");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value(int64_t{2}));
}

TEST_F(CascadesRulesCoverageTest, GroupByWithResidualHaving) {
  const auto rows =
      Run("SELECT d4, COUNT(*) AS n FROM sc2 GROUP BY d4 "
          "HAVING COUNT(*) > 10 ORDER BY d4");
  EXPECT_EQ(rows.size(), 4U);
}

TEST_F(CascadesRulesCoverageTest, ScalarAggregatesReturnExactlyOneRow) {
  // A keyless aggregate is a max-1-row node: it emits one row even when its
  // input is empty.  The logical-property half of the contract is pinned by
  // CascadesTest.LogicalPropertiesAggregationAndLimitOne.
  const auto rows =
      Run("SELECT SUM(c3), MIN(c1), MAX(c1), COUNT(*) FROM sc1 WHERE c1 < 10");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][3], Value(int64_t{10}));

  const auto empty =
      Run("SELECT SUM(c3), MIN(c1), MAX(c1), COUNT(*) FROM sc1 WHERE c1 < 0");
  ASSERT_EQ(empty.size(), 1U);
  EXPECT_EQ(empty[0][3], Value(int64_t{0}));
}

TEST_F(CascadesRulesCoverageTest, AggregateOverJoinWithUniqueSide) {
  // sc1.c1 is unique: aggregation may be pushed below the join.
  const auto rows =
      Run("SELECT sc1.c2, SUM(sc2.d2) FROM sc1 JOIN sc2 ON sc1.c1 = sc2.d1 "
          "GROUP BY sc1.c2 ORDER BY sc1.c2 LIMIT 4");
  EXPECT_EQ(rows.size(), 4U);
}

TEST_F(CascadesRulesCoverageTest, DistinctOverJoinWithUniqueKey) {
  const auto rows =
      Run("SELECT DISTINCT sc1.c1 FROM sc1 JOIN fact "
          "ON sc1.c1 = fact.fk WHERE sc1.c1 < 5");
  EXPECT_EQ(rows.size(), 5U);
}

TEST_F(CascadesRulesCoverageTest, DistinctSingleIndexedColumnSkipScan) {
  const auto rows = Run("SELECT DISTINCT f2 FROM sc4 ORDER BY f2");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][0], Value("0"));
}

TEST_F(CascadesRulesCoverageTest, FilterBelowDistinctRewrite) {
  const auto rows = Run("SELECT DISTINCT f2 FROM sc4 WHERE f1 < 10");
  EXPECT_EQ(rows.size(), 4U);
}

TEST_F(CascadesRulesCoverageTest, AggregateJoinTransposeShape) {
  // 1:N join from unique side aggregated after the join.
  const auto rows =
      Run("SELECT dim.k, COUNT(sc1.c1) FROM dim JOIN sc1 ON dim.k = sc1.c1 "
          "GROUP BY dim.k ORDER BY dim.k LIMIT 3");
  EXPECT_EQ(rows.size(), 3U);
}

// ---------------------------------------------------------------------------
// LIMIT / ORDER BY / TopN
// ---------------------------------------------------------------------------

TEST_F(CascadesRulesCoverageTest, UnorderedLimitCapsScan) {
  const auto rows = Run("SELECT c1 FROM sc1 LIMIT 5");
  EXPECT_EQ(rows.size(), 5U);
}

TEST_F(CascadesRulesCoverageTest, OrderedLimitUsesTopN) {
  const auto rows = Run("SELECT e1 FROM sc3 ORDER BY e1 LIMIT 4");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
}

TEST_F(CascadesRulesCoverageTest, OrderedLimitDescending) {
  const auto rows = Run("SELECT e1 FROM sc3 ORDER BY e1 DESC LIMIT 3");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{20}));
}

TEST_F(CascadesRulesCoverageTest, LimitWithOffsetOverIndexOrder) {
  const auto rows = Run("SELECT c1 FROM sc1 ORDER BY c1 LIMIT 5 OFFSET 90");
  ASSERT_EQ(rows.size(), 5U);
  EXPECT_EQ(rows[0][0], Value(int64_t{90}));
}

TEST_F(CascadesRulesCoverageTest, LimitOverUnionAllCapsBranches) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE c1 < 50 UNION ALL "
          "SELECT d1 FROM sc2 WHERE d1 < 50 ORDER BY 1 LIMIT 7");
  ASSERT_EQ(rows.size(), 7U);
  EXPECT_EQ(rows[0][0], Value(int64_t{0}));
}

TEST_F(CascadesRulesCoverageTest, NestedSortsCollapse) {
  const auto rows =
      Run("SELECT c1 FROM (SELECT c1, c2 FROM sc1 ORDER BY c1) t "
          "ORDER BY c1 LIMIT 4");
  ASSERT_EQ(rows.size(), 4U);
}

TEST_F(CascadesRulesCoverageTest, OrderByRedundantDuplicateKey) {
  const auto rows = Run("SELECT c1 FROM sc1 ORDER BY c1, c1 LIMIT 3");
  ASSERT_EQ(rows.size(), 3U);
}

// ---------------------------------------------------------------------------
// Set operations
// ---------------------------------------------------------------------------

TEST_F(CascadesRulesCoverageTest, UnionDistinctRemovesDuplicates) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE c1 < 5 "
          "UNION DISTINCT SELECT d1 FROM sc2 WHERE d1 < 5");
  EXPECT_EQ(rows.size(), 5U);
}

TEST_F(CascadesRulesCoverageTest, UnionAllKeepsDuplicates) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE c1 < 3 "
          "UNION ALL SELECT d1 FROM sc2 WHERE d1 < 3");
  EXPECT_EQ(rows.size(), 6U);
}

TEST_F(CascadesRulesCoverageTest, IntersectPlans) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE c1 < 6 "
          "INTERSECT DISTINCT SELECT d1 FROM sc2 WHERE d1 > 2");
  EXPECT_EQ(rows.size(), 3U);
}

TEST_F(CascadesRulesCoverageTest, ExceptPlans) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE c1 < 6 "
          "EXCEPT DISTINCT SELECT d1 FROM sc2 WHERE d1 > 2");
  EXPECT_EQ(rows.size(), 3U);
}

TEST_F(CascadesRulesCoverageTest, IntersectAllPlans) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE c1 < 4 INTERSECT ALL "
          "SELECT c1 FROM sc1 WHERE c1 > 1");
  EXPECT_EQ(rows.size(), 2U);
}

TEST_F(CascadesRulesCoverageTest, ExceptAllPlans) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE c1 < 4 "
          "EXCEPT ALL SELECT c1 FROM sc1 WHERE c1 > 1");
  EXPECT_EQ(rows.size(), 2U);
}

TEST_F(CascadesRulesCoverageTest, FilterPushedIntoEveryUnionBranch) {
  const auto rows =
      Run("SELECT u.c1 FROM (SELECT c1 FROM sc1 UNION DISTINCT SELECT d1 "
          "FROM sc2) u WHERE u.c1 < 2 ORDER BY 1");
  EXPECT_EQ(rows.size(), 2U);
}

TEST_F(CascadesRulesCoverageTest, ProjectionPushedThroughUnion) {
  const auto rows =
      Run("SELECT c1 + 100 AS x FROM (SELECT c1 FROM sc1 "
          "WHERE c1 < 2 UNION DISTINCT SELECT d1 FROM sc2 WHERE d1 < 2) t "
          "ORDER BY x");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value(int64_t{100}));
}

TEST_F(CascadesRulesCoverageTest, ExceptWithNullSafeComparison) {
  // EXCEPT must treat NULL rows as equal (IS NOT DISTINCT FROM lowering).
  const auto cancelled =
      Run("SELECT CASE WHEN payload < 2 THEN NULL ELSE fk END AS fk FROM fact "
          "WHERE payload < 5 EXCEPT DISTINCT "
          "SELECT CASE WHEN payload < 2 THEN NULL ELSE fk END AS fk FROM fact "
          "WHERE payload < 3 ORDER BY fk");
  ASSERT_EQ(cancelled.size(), 2U);
  EXPECT_EQ(cancelled[0][0], Value(int64_t{3}));
  EXPECT_EQ(cancelled[1][0], Value(int64_t{4}));

  const auto retained =
      Run("SELECT CASE WHEN payload = 0 THEN NULL ELSE fk END AS fk FROM fact "
          "WHERE payload < 3 EXCEPT DISTINCT "
          "SELECT fk FROM fact WHERE payload < 3");
  ASSERT_EQ(retained.size(), 1U);
  EXPECT_TRUE(retained[0][0].IsNull());
}

// ---------------------------------------------------------------------------
// Window functions
// ---------------------------------------------------------------------------

TEST_F(CascadesRulesCoverageTest, WindowRankPlans) {
  const auto rows =
      Run("SELECT c1, RANK() OVER (ORDER BY c3) FROM sc1 "
          "WHERE c1 < 5");
  EXPECT_EQ(rows.size(), 5U);
}

TEST_F(CascadesRulesCoverageTest, WindowPartitionSharesSort) {
  const auto rows =
      Run("SELECT c1, SUM(c3) OVER (PARTITION BY c2 ORDER BY c1 "
          "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s "
          "FROM sc1 WHERE c1 < 8");
  EXPECT_EQ(rows.size(), 8U);
}

TEST_F(CascadesRulesCoverageTest, RowNumberFilterBecomesTopN) {
  const auto rows =
      Run("SELECT c1 FROM (SELECT c1, ROW_NUMBER() OVER (ORDER BY c1) AS rn "
          "FROM sc1) t WHERE rn <= 5");
  ASSERT_EQ(rows.size(), 5U);
  EXPECT_EQ(rows[4][0], Value(int64_t{4}));
}

TEST_F(CascadesRulesCoverageTest, TwoWindowsShareOneSort) {
  const auto rows =
      Run("SELECT c1, RANK() OVER (ORDER BY c3) AS r, "
          "ROW_NUMBER() OVER (ORDER BY c3) AS n FROM sc1 WHERE c1 < 6");
  EXPECT_EQ(rows.size(), 6U);
}

// ---------------------------------------------------------------------------
// Correlated subqueries / apply family
// ---------------------------------------------------------------------------

TEST_F(CascadesRulesCoverageTest, CorrelatedAggregateSubquery) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE c1 < 5 AND c3 > "
          "(SELECT AVG(e2) FROM sc3 WHERE sc3.e1 = sc1.c1) - 1000.0");
  // sc3 has no e1=0, so c1=0's correlated AVG is NULL and drops out.
  EXPECT_EQ(rows.size(), 4U);
}

TEST_F(CascadesRulesCoverageTest, CorrelatedCountSubquery) {
  const auto rows =
      Run("SELECT c1, (SELECT COUNT(*) FROM fact WHERE fact.fk = sc1.c1) AS n "
          "FROM sc1 WHERE c1 < 6 ORDER BY c1");
  ASSERT_EQ(rows.size(), 6U);
  EXPECT_EQ(rows[0][1], Value(int64_t{1}));
}

TEST_F(CascadesRulesCoverageTest, ComplexCorrelationStaysApply) {
  // The correlation uses an expression, not a plain column equality.
  const auto rows = Run(
      "SELECT c1 FROM sc1 WHERE c1 < 3 AND c3 > "
      "(SELECT MAX(e2) FROM sc3 WHERE sc3.e1 * 2 = sc1.c1 + 100) - 100000.0");
  // e1 <= 20 can never satisfy e1*2 = c1+100, so every row sees NULL.
  EXPECT_EQ(rows.size(), 0U);
}

TEST_F(CascadesRulesCoverageTest, UncorrelatedScalarSubqueryMax1Row) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE c1 < 3 AND c3 > (SELECT AVG(e2) FROM sc3) "
          "- 10000.0");
  EXPECT_EQ(rows.size(), 3U);
}

TEST_F(CascadesRulesCoverageTest, ExistsWithResidualInnerPredicate) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE EXISTS (SELECT 1 FROM sc2 WHERE sc2.d1 = "
          "sc1.c1 AND sc2.d4 = 3) AND sc1.c1 < 20");
  EXPECT_EQ(rows.size(), 5U);
}

// ---------------------------------------------------------------------------
// CTEs, derived tables, values
// ---------------------------------------------------------------------------

TEST_F(CascadesRulesCoverageTest, NonRecursiveCteInlines) {
  const auto rows =
      Run("WITH t AS (SELECT c1 FROM sc1 WHERE c1 < 10) "
          "SELECT c1 FROM t WHERE c1 > 7");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[1][0], Value(int64_t{9}));
}

TEST_F(CascadesRulesCoverageTest, RecursiveCtePlans) {
  const auto rows =
      Run("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r "
          "WHERE n < 6) SELECT SUM(n) FROM r");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{21}));
}

TEST_F(CascadesRulesCoverageTest, DerivedTableWithFilterAndProjection) {
  const auto rows =
      Run("SELECT t.c1 FROM (SELECT c1, c3 FROM sc1 WHERE c3 > 50.0) t "
          "WHERE t.c1 < 3");
  EXPECT_EQ(rows.size(), 0U);
}

TEST_F(CascadesRulesCoverageTest, NestedDerivedProjectionsMerge) {
  const auto rows =
      Run("SELECT b.c1 FROM (SELECT a.c1 FROM (SELECT c1, c2 FROM sc1) a) b "
          "WHERE b.c1 < 4");
  EXPECT_EQ(rows.size(), 4U);
}

TEST_F(CascadesRulesCoverageTest, ValuesLeafPlans) {
  const auto rows =
      Run("SELECT v.x FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL "
          "SELECT 3) v WHERE v.x < 3");
  EXPECT_EQ(rows.size(), 2U);
}

// ---------------------------------------------------------------------------
// Index access paths / scan filters
// ---------------------------------------------------------------------------

TEST_F(CascadesRulesCoverageTest, EqualityUsesPrimaryKeyIndex) {
  const auto rows = Run("SELECT c2 FROM sc1 WHERE c1 = 42");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value("c2-0"));
}

TEST_F(CascadesRulesCoverageTest, RangePredicateUsesIndexBounds) {
  const auto rows = Run("SELECT c1 FROM sc1 WHERE c1 > 95 AND c1 < 98");
  EXPECT_EQ(rows.size(), 2U);
}

TEST_F(CascadesRulesCoverageTest, LikePrefixUsesIndexRange) {
  const auto rows = Run("SELECT d1 FROM sc2 WHERE d3 LIKE 'd3-1%' AND d1 < 30");
  EXPECT_EQ(rows.size(), 3U);
}

TEST_F(CascadesRulesCoverageTest, CompositeIndexEqualityPrefix) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE c2 = 'c2-3' AND c3 > 60.0 AND c3 < 62.0");
  EXPECT_EQ(rows.size(), 1U);
}

TEST_F(CascadesRulesCoverageTest, DisjunctionOverIndexedColumnUsesBitmap) {
  const auto rows =
      Run("SELECT f1 FROM sc4 WHERE f2 = '1' OR f2 = '2' ORDER BY f1 LIMIT 6");
  EXPECT_EQ(rows.size(), 6U);
}

TEST_F(CascadesRulesCoverageTest, NullPredicateOnUnindexedColumn) {
  const auto rows = Run("SELECT e1 FROM sc3 WHERE e1 IS NULL");
  EXPECT_EQ(rows.size(), 0U);
}

TEST_F(CascadesRulesCoverageTest, IsNotNotNullPredicateCombinedWithRange) {
  const auto rows =
      Run("SELECT e1 FROM sc3 WHERE e1 IS NOT NULL AND e1 > 15 ORDER BY e1");
  EXPECT_EQ(rows.size(), 5U);
}

TEST_F(CascadesRulesCoverageTest, ContradictoryConjunctsProduceEmptyPlan) {
  const auto rows = Run("SELECT c1 FROM sc1 WHERE c1 < 3 AND c1 > 7");
  EXPECT_EQ(rows.size(), 0U);
}

TEST_F(CascadesRulesCoverageTest, TransitiveEqualityInferredAcrossJoin) {
  // sc1.c1 = sc2.d1 AND sc1.c1 < 2 infers sc2.d1 < 2 for the right scan.
  const auto rows = Run(
      "SELECT sc2.d3 FROM sc1 JOIN sc2 ON sc1.c1 = sc2.d1 WHERE sc1.c1 < 2");
  EXPECT_EQ(rows.size(), 2U);
}

TEST_F(CascadesRulesCoverageTest, OrDisjunctionStaysResidual) {
  const auto rows =
      Run("SELECT c1 FROM sc1 WHERE c1 = 1 OR c1 = 97 OR c2 = 'c2-5'");
  EXPECT_GE(rows.size(), 2U);
}

TEST_F(CascadesRulesCoverageTest, CaseExpressionInProjection) {
  const auto rows =
      Run("SELECT CASE WHEN c1 < 5 THEN 'low' ELSE 'high' END FROM sc1 "
          "WHERE c1 < 2");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value("low"));
}

TEST_F(CascadesRulesCoverageTest, CastInPredicateStaysResidual) {
  const auto rows = Run("SELECT c1 FROM sc1 WHERE CAST(c1 AS DOUBLE) < 2.5");
  EXPECT_EQ(rows.size(), 3U);
}

TEST_F(CascadesRulesCoverageTest,
       Uint64EquiJoinUsesHashAndIndexPlansWithoutWraparound) {
  auto u64_val = [](uint64_t v) {
    return Value(std::bit_cast<int64_t>(v)).WithUnsigned();
  };
  constexpr auto kI64Max =
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
  constexpr uint64_t kHighBit = uint64_t{1} << 63;
  constexpr uint64_t kU64Max = std::numeric_limits<uint64_t>::max();
  context_.reset();
  {
    TransactionContext ctx = database_->BeginContext();
    Column uk_col("uk", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
    uk_col.SetUnsigned(true);
    ASSIGN_OR_ASSERT_FAIL(
        Table, ubuild,
        database_->CreateTable(
            ctx,
            Schema("UBuild", {uk_col, Column("tag", ValueType::kVarChar)})));
    for (uint64_t i = 0; i < 96; ++i) {
      ASSERT_SUCCESS(
          ubuild
              .Insert(ctx.txn_,
                      Row({u64_val(i), Value("ub-" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(
        ubuild.Insert(ctx.txn_, Row({u64_val(kI64Max), Value("i64max")}))
            .GetStatus());
    ASSERT_SUCCESS(
        ubuild.Insert(ctx.txn_, Row({u64_val(kHighBit), Value("hibits")}))
            .GetStatus());
    ASSERT_SUCCESS(
        ubuild.Insert(ctx.txn_, Row({u64_val(kU64Max - 1), Value("umax_m1")}))
            .GetStatus());
    ASSERT_SUCCESS(
        ubuild.Insert(ctx.txn_, Row({u64_val(kU64Max), Value("u64max")}))
            .GetStatus());
    ASSERT_SUCCESS(
        database_->CreateIndex(ctx, "UBuild", IndexSchema("UBuildPK", {0})));

    Column pk_col("pk", ValueType::kInt64);
    pk_col.SetUnsigned(true);
    ASSIGN_OR_ASSERT_FAIL(
        Table, uprobe,
        database_->CreateTable(
            ctx,
            Schema("UProbe", {pk_col, Column("lbl", ValueType::kVarChar)})));
    ASSERT_SUCCESS(
        uprobe.Insert(ctx.txn_, Row({u64_val(5), Value("p5")})).GetStatus());
    ASSERT_SUCCESS(
        uprobe.Insert(ctx.txn_, Row({u64_val(kI64Max), Value("pi64max")}))
            .GetStatus());
    ASSERT_SUCCESS(
        uprobe.Insert(ctx.txn_, Row({u64_val(kHighBit), Value("phibits")}))
            .GetStatus());
    ASSERT_SUCCESS(
        uprobe.Insert(ctx.txn_, Row({u64_val(kU64Max), Value("pu64max")}))
            .GetStatus());
    ASSERT_SUCCESS(
        uprobe
            .Insert(ctx.txn_, Row({u64_val(kU64Max - 10), Value("punmatched")}))
            .GetStatus());
    ASSERT_SUCCESS(
        uprobe.Insert(ctx.txn_, Row({Value(), Value("pnull")})).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  TransactionContext stat_tx = database_->BeginContext();
  ASSERT_SUCCESS(database_->RefreshStatistics(stat_tx, "UBuild"));
  ASSERT_SUCCESS(database_->RefreshStatistics(stat_tx, "UProbe"));
  ASSERT_SUCCESS(stat_tx.PreCommit());
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  const std::string inner_sql =
      "SELECT UProbe.lbl, UBuild.tag FROM UProbe JOIN UBuild "
      "ON UProbe.pk = UBuild.uk ORDER BY UProbe.pk";
  const std::string inner_plan = Explain(inner_sql);
  const auto inner_rows = Run(inner_sql);
  const auto left_rows =
      Run("SELECT UProbe.lbl, UBuild.tag FROM UProbe LEFT JOIN UBuild "
          "ON UProbe.pk = UBuild.uk ORDER BY UProbe.lbl");
  const auto anti_rows = Run(
      "SELECT UProbe.lbl FROM UProbe WHERE NOT EXISTS "
      "(SELECT 1 FROM UBuild WHERE UBuild.uk = UProbe.pk) ORDER BY UProbe.lbl");
  const auto not_in_rows = Run(
      "SELECT UProbe.lbl FROM UProbe WHERE UProbe.pk IS NOT NULL AND "
      "UProbe.pk NOT IN (SELECT UBuild.uk FROM UBuild) ORDER BY UProbe.lbl");
  const auto band_fallback_rows =
      Run("SELECT COUNT(*) FROM UProbe JOIN UBuild ON UBuild.uk > UProbe.pk "
          "WHERE UProbe.lbl = 'p5'");

  EXPECT_NE(inner_plan.find("Join"), std::string::npos) << inner_plan;
  EXPECT_EQ(inner_plan.find("NestedLoop"), std::string::npos) << inner_plan;
  EXPECT_EQ(inner_plan.find("CrossJoin"), std::string::npos) << inner_plan;
  ASSERT_EQ(inner_rows.size(), 4U);
  EXPECT_EQ(inner_rows[0][0], Value("p5"));
  EXPECT_EQ(inner_rows[0][1], Value("ub-5"));
  EXPECT_EQ(inner_rows[1][0], Value("pi64max"));
  EXPECT_EQ(inner_rows[1][1], Value("i64max"));
  EXPECT_EQ(inner_rows[2][0], Value("phibits"));
  EXPECT_EQ(inner_rows[2][1], Value("hibits"));
  EXPECT_EQ(inner_rows[3][0], Value("pu64max"));
  EXPECT_EQ(inner_rows[3][1], Value("u64max"));

  ASSERT_EQ(left_rows.size(), 6U);
  EXPECT_EQ(left_rows[0][0], Value("p5"));
  EXPECT_EQ(left_rows[0][1], Value("ub-5"));
  EXPECT_EQ(left_rows[1][0], Value("phibits"));
  EXPECT_EQ(left_rows[1][1], Value("hibits"));
  EXPECT_EQ(left_rows[2][0], Value("pi64max"));
  EXPECT_EQ(left_rows[2][1], Value("i64max"));
  EXPECT_EQ(left_rows[3][0], Value("pnull"));
  EXPECT_TRUE(left_rows[3][1].IsNull());
  EXPECT_EQ(left_rows[4][0], Value("pu64max"));
  EXPECT_EQ(left_rows[4][1], Value("u64max"));
  EXPECT_EQ(left_rows[5][0], Value("punmatched"));
  EXPECT_TRUE(left_rows[5][1].IsNull());

  ASSERT_EQ(anti_rows.size(), 2U);
  EXPECT_EQ(anti_rows[0][0], Value("pnull"));
  EXPECT_EQ(anti_rows[1][0], Value("punmatched"));

  ASSERT_EQ(not_in_rows.size(), 1U);
  EXPECT_EQ(not_in_rows[0][0], Value("punmatched"));

  ASSERT_EQ(band_fallback_rows.size(), 1U);
  EXPECT_EQ(band_fallback_rows[0][0], Value(int64_t{94}));
}

TEST_F(CascadesRulesCoverageTest,
       MixedSignedAndUnsignedEquiJoinPreservesExactSqlSemantics) {
  auto u64_val = [](uint64_t v) {
    return Value(std::bit_cast<int64_t>(v)).WithUnsigned();
  };
  constexpr auto kI64Max =
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
  constexpr uint64_t kHighBit = uint64_t{1} << 63;
  constexpr uint64_t kU64Max = std::numeric_limits<uint64_t>::max();
  context_.reset();
  {
    TransactionContext ctx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, srel,
        database_->CreateTable(
            ctx, Schema("SRel", {Column("sk", ValueType::kInt64,
                                        Constraint(Constraint::kPrimaryKey)),
                                 Column("slbl", ValueType::kVarChar)})));
    ASSERT_SUCCESS(
        srel.Insert(ctx.txn_, Row({Value(std::numeric_limits<int64_t>::min()),
                                   Value("i64min")}))
            .GetStatus());
    ASSERT_SUCCESS(
        srel.Insert(ctx.txn_, Row({Value(int64_t{-1}), Value("neg1")}))
            .GetStatus());
    ASSERT_SUCCESS(srel.Insert(ctx.txn_, Row({Value(int64_t{0}), Value("s0")}))
                       .GetStatus());
    ASSERT_SUCCESS(srel.Insert(ctx.txn_, Row({Value(int64_t{5}), Value("s5")}))
                       .GetStatus());
    ASSERT_SUCCESS(
        srel.Insert(ctx.txn_, Row({Value(std::numeric_limits<int64_t>::max()),
                                   Value("i64max")}))
            .GetStatus());
    for (int64_t i = 10; i < 30; ++i) {
      ASSERT_SUCCESS(
          srel.Insert(ctx.txn_,
                      Row({Value(i), Value("s-" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(
        database_->CreateIndex(ctx, "SRel", IndexSchema("SRelPK", {0})));

    Column uk_col("uk", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
    uk_col.SetUnsigned(true);
    ASSIGN_OR_ASSERT_FAIL(
        Table, urel,
        database_->CreateTable(
            ctx,
            Schema("URel", {uk_col, Column("ulbl", ValueType::kVarChar)})));
    ASSERT_SUCCESS(
        urel.Insert(ctx.txn_, Row({u64_val(0), Value("u0")})).GetStatus());
    ASSERT_SUCCESS(
        urel.Insert(ctx.txn_, Row({u64_val(5), Value("u5")})).GetStatus());
    ASSERT_SUCCESS(
        urel.Insert(ctx.txn_, Row({u64_val(kI64Max), Value("ui64max")}))
            .GetStatus());
    ASSERT_SUCCESS(
        urel.Insert(ctx.txn_, Row({u64_val(kHighBit), Value("u2p63")}))
            .GetStatus());
    ASSERT_SUCCESS(urel.Insert(ctx.txn_, Row({u64_val(kU64Max), Value("umax")}))
                       .GetStatus());
    for (uint64_t i = 30; i < 50; ++i) {
      ASSERT_SUCCESS(
          urel.Insert(ctx.txn_,
                      Row({u64_val(i), Value("u-" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(
        database_->CreateIndex(ctx, "URel", IndexSchema("URelPK", {0})));

    Column pk_col("uk", ValueType::kInt64);
    pk_col.SetUnsigned(true);
    ASSIGN_OR_ASSERT_FAIL(
        Table, unull,
        database_->CreateTable(
            ctx, Schema("UNullProbe",
                        {pk_col, Column("ulbl", ValueType::kVarChar)})));
    ASSERT_SUCCESS(
        unull.Insert(ctx.txn_, Row({u64_val(0), Value("p0")})).GetStatus());
    ASSERT_SUCCESS(
        unull.Insert(ctx.txn_, Row({u64_val(kHighBit), Value("p2p63")}))
            .GetStatus());
    ASSERT_SUCCESS(
        unull.Insert(ctx.txn_, Row({u64_val(kU64Max), Value("pmax")}))
            .GetStatus());
    ASSERT_SUCCESS(
        unull.Insert(ctx.txn_, Row({Value(), Value("pnull")})).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  TransactionContext stat_tx = database_->BeginContext();
  ASSERT_SUCCESS(database_->RefreshStatistics(stat_tx, "SRel"));
  ASSERT_SUCCESS(database_->RefreshStatistics(stat_tx, "URel"));
  ASSERT_SUCCESS(database_->RefreshStatistics(stat_tx, "UNullProbe"));
  ASSERT_SUCCESS(stat_tx.PreCommit());
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  const std::string s_join_u_sql =
      "SELECT SRel.slbl, URel.ulbl FROM SRel JOIN URel "
      "ON SRel.sk = URel.uk ORDER BY SRel.sk";
  const std::string s_join_u_plan = Explain(s_join_u_sql);
  const auto s_join_u_rows = Run(s_join_u_sql);
  const auto u_join_s_rows =
      Run("SELECT URel.ulbl, SRel.slbl FROM URel JOIN SRel "
          "ON URel.uk = SRel.sk ORDER BY URel.uk");
  const auto left_rows =
      Run("SELECT UNullProbe.ulbl, SRel.slbl FROM UNullProbe LEFT JOIN SRel "
          "ON UNullProbe.uk = SRel.sk ORDER BY UNullProbe.ulbl");
  const auto anti_rows =
      Run("SELECT SRel.slbl FROM SRel WHERE SRel.sk < 0 AND NOT EXISTS "
          "(SELECT 1 FROM URel WHERE URel.uk = SRel.sk) ORDER BY SRel.sk");

  EXPECT_NE(s_join_u_plan.find("NestedLoop"), std::string::npos)
      << s_join_u_plan;
  ASSERT_EQ(s_join_u_rows.size(), 3U);
  EXPECT_EQ(s_join_u_rows[0][0], Value("s0"));
  EXPECT_EQ(s_join_u_rows[0][1], Value("u0"));
  EXPECT_EQ(s_join_u_rows[1][0], Value("s5"));
  EXPECT_EQ(s_join_u_rows[1][1], Value("u5"));
  EXPECT_EQ(s_join_u_rows[2][0], Value("i64max"));
  EXPECT_EQ(s_join_u_rows[2][1], Value("ui64max"));

  ASSERT_EQ(u_join_s_rows.size(), 3U);
  EXPECT_EQ(u_join_s_rows[0][0], Value("u0"));
  EXPECT_EQ(u_join_s_rows[0][1], Value("s0"));
  EXPECT_EQ(u_join_s_rows[1][0], Value("u5"));
  EXPECT_EQ(u_join_s_rows[1][1], Value("s5"));
  EXPECT_EQ(u_join_s_rows[2][0], Value("ui64max"));
  EXPECT_EQ(u_join_s_rows[2][1], Value("i64max"));

  ASSERT_EQ(left_rows.size(), 4U);
  EXPECT_EQ(left_rows[0][0], Value("p0"));
  EXPECT_EQ(left_rows[0][1], Value("s0"));
  EXPECT_EQ(left_rows[1][0], Value("p2p63"));
  EXPECT_TRUE(left_rows[1][1].IsNull());
  EXPECT_EQ(left_rows[2][0], Value("pmax"));
  EXPECT_TRUE(left_rows[2][1].IsNull());
  EXPECT_EQ(left_rows[3][0], Value("pnull"));
  EXPECT_TRUE(left_rows[3][1].IsNull());

  ASSERT_EQ(anti_rows.size(), 2U);
  EXPECT_EQ(anti_rows[0][0], Value("i64min"));
  EXPECT_EQ(anti_rows[1][0], Value("neg1"));
}

namespace {

double EvaluateFullScanRuleCost(const cascades::Memo& memo,
                                cascades::GroupId group,
                                const cascades::RuleContext& context,
                                const cascades::PhysicalProperties& props) {
  for (const cascades::ImplementationRule& rule :
       DefaultImplementationRules().Rules()) {
    if (rule.Name() == "scan") {
      const std::vector<cascades::PlanAlternative> alternatives = rule.Apply(
          memo, group, memo.Get(group).expressions.front(), {}, props, context);
      for (const auto& alt : alternatives) {
        const PlanBase* cur = alt.plan.get();
        while (cur != nullptr && cur->PlanChildren().size() == 1 &&
               cur->NodeKind() != PlanKind::kFullScan) {
          cur = cur->PlanChildren().front();
        }
        if (cur != nullptr && cur->NodeKind() == PlanKind::kFullScan) {
          return alt.local_cost;
        }
      }
      return std::numeric_limits<double>::quiet_NaN();
    }
  }
  return std::numeric_limits<double>::quiet_NaN();
}

std::vector<Row> ExecutePlan(const Plan& plan, TransactionContext& ctx) {
  Executor exec = plan->EmitExecutor(ctx);
  std::vector<Row> rows;
  Row row;
  while (exec->Next(&row, nullptr)) {
    rows.push_back(std::move(row));
    row = Row();
  }
  return rows;
}

}  // namespace

TEST_F(CascadesRulesCoverageTest,
       FullScanCostRespondsToProjectedWidthAndPreservesSelectiveIndexChoice) {
  ASSERT_SUCCESS(context_->PreCommit());
  {
    TransactionContext wtx = database_->BeginContext();
    Schema wide_schema(
        "WideScan",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("pad1", ValueType::kInt64), Column("pad2", ValueType::kInt64),
         Column("pad3", ValueType::kInt64), Column("pad4", ValueType::kInt64),
         Column("pad5", ValueType::kInt64), Column("pad6", ValueType::kInt64),
         Column("pad7", ValueType::kInt64), Column("pad8", ValueType::kInt64),
         Column("wide_txt", ValueType::kVarChar)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, database_->CreateTable(wtx, wide_schema));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(wtx.txn_, Row({Value(i), Value(i + 1), Value(i + 2),
                                    Value(i + 3), Value(i + 4), Value(i + 5),
                                    Value(i + 6), Value(i + 7), Value(i + 8),
                                    Value("payload-" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(database_->CreateIndex(wtx, "WideScan",
                                          IndexSchema("WideScanPK", {0})));
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  {
    TransactionContext stx = database_->BeginContext();
    ASSERT_SUCCESS(database_->RefreshStatistics(stx, "WideScan"));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, database_->GetTable(*context_, "WideScan"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, stats,
                        database_->GetStatistics(*context_, "WideScan"));

  cascades::Memo memo;
  ASSIGN_OR_ASSERT_FAIL(cascades::GroupId, root, memo.TryBuild({"WideScan"}));
  cascades::RuleContext rule_ctx;
  rule_ctx.transaction = context_.get();
  rule_ctx.tables["WideScan"] = std::make_shared<Table>(tbl);
  rule_ctx.statistics["WideScan"] = std::make_shared<TableStatistics>(stats);
  cascades::PhysicalProperties props;

  rule_ctx.scan_projections["WideScan"] = {
      NamedExpression(ColumnName("WideScan", "id"))};
  const double narrow_cost =
      EvaluateFullScanRuleCost(memo, root, rule_ctx, props);
  std::vector<NamedExpression> all_cols;
  all_cols.reserve(tbl.GetSchema().ColumnCount());
  for (size_t i = 0; i < tbl.GetSchema().ColumnCount(); ++i) {
    all_cols.emplace_back(tbl.GetSchema().GetColumn(i).Name());
  }
  rule_ctx.scan_projections["WideScan"] = std::move(all_cols);
  const double wide_cost =
      EvaluateFullScanRuleCost(memo, root, rule_ctx, props);

  const std::string point_plan =
      Explain("SELECT id FROM WideScan WHERE id = 42");
  const std::string narrow_range_plan =
      Explain("SELECT id FROM WideScan WHERE id >= 10 AND id < 20");

  EXPECT_LT(narrow_cost, wide_cost);
  EXPECT_NE(point_plan.find("Index"), std::string::npos) << point_plan;
  EXPECT_EQ(point_plan.find("FullScan"), std::string::npos) << point_plan;
  EXPECT_NE(narrow_range_plan.find("Index"), std::string::npos)
      << narrow_range_plan;
  EXPECT_EQ(narrow_range_plan.find("FullScan"), std::string::npos)
      << narrow_range_plan;
}

TEST_F(CascadesRulesCoverageTest, FullScanCostRespondsToTlcsAndParallelDop) {
  ASSERT_SUCCESS(context_->PreCommit());
  {
    TransactionContext wtx = database_->BeginContext();
    Schema s(
        "TlcsDopT",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("val", ValueType::kInt64), Column("tag", ValueType::kVarChar)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, database_->CreateTable(wtx, s));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(tbl.Insert(wtx.txn_, Row({Value(i), Value(i * 3),
                                               Value("t" + std::to_string(i))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(
        database_->CreateIndex(wtx, "TlcsDopT", IndexSchema("TlcsDopPK", {0})));
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  {
    TransactionContext stx = database_->BeginContext();
    ASSERT_SUCCESS(database_->RefreshStatistics(stx, "TlcsDopT"));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  ASSIGN_OR_ASSERT_FAIL(Table, row_tbl,
                        database_->GetTable(*context_, "TlcsDopT"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, row_stats,
                        database_->GetStatistics(*context_, "TlcsDopT"));

  cascades::Memo row_memo;
  ASSIGN_OR_ASSERT_FAIL(cascades::GroupId, row_root,
                        row_memo.TryBuild({"TlcsDopT"}));
  cascades::RuleContext rule_ctx;
  rule_ctx.transaction = context_.get();
  rule_ctx.tables["TlcsDopT"] = std::make_shared<Table>(row_tbl);
  rule_ctx.statistics["TlcsDopT"] =
      std::make_shared<TableStatistics>(row_stats);
  cascades::PhysicalProperties props;
  const double pre_tlcs_cost =
      EvaluateFullScanRuleCost(row_memo, row_root, rule_ctx, props);

  ASSERT_SUCCESS(context_->PreCommit());
  {
    TransactionContext compact_tx = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(compact_tx, "TlcsDopT"));
    ASSERT_SUCCESS(compact_tx.PreCommit());
  }
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  ASSIGN_OR_ASSERT_FAIL(Table, tlcs_tbl,
                        database_->GetTable(*context_, "TlcsDopT"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, tlcs_stats,
                        database_->GetStatistics(*context_, "TlcsDopT"));
  ASSERT_NE(tlcs_tbl.GetBackingTlcsStore(), nullptr);

  rule_ctx.transaction = context_.get();
  rule_ctx.tables["TlcsDopT"] = std::make_shared<Table>(tlcs_tbl);
  rule_ctx.statistics["TlcsDopT"] =
      std::make_shared<TableStatistics>(tlcs_stats);
  const double tlcs_cost =
      EvaluateFullScanRuleCost(row_memo, row_root, rule_ctx, props);

  cascades::Memo pruned_memo;
  const Expression out_of_range = BinaryExpressionExp(
      ColumnValueExp(ColumnName("TlcsDopT", "id")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{99999})));
  ASSIGN_OR_ASSERT_FAIL(
      cascades::GroupId, pruned_root,
      pruned_memo.TryBuild(
          {"TlcsDopT"}, {cascades::ConjunctInfo{out_of_range, {"TlcsDopT"}}}));
  const double zone_pruned_cost =
      EvaluateFullScanRuleCost(pruned_memo, pruned_root, rule_ctx, props);

  const std::string tlcs_point_plan =
      Explain("SELECT id, val FROM TlcsDopT WHERE id = 5");

  EXPECT_LT(tlcs_cost, pre_tlcs_cost);
  EXPECT_LT(zone_pruned_cost, tlcs_cost);
  EXPECT_NE(tlcs_point_plan.find("Index"), std::string::npos)
      << tlcs_point_plan;
  EXPECT_EQ(tlcs_point_plan.find("FullScan"), std::string::npos)
      << tlcs_point_plan;

  auto large_stats = std::make_shared<TableStatistics>(row_stats);
  std::vector<ColumnStats> cols;
  cols.reserve(row_stats.Columns());
  for (size_t c = 0; c < row_stats.Columns(); ++c) {
    cols.push_back(row_stats.Column(c));
  }
  large_stats->Assign(std::max<size_t>(kParallelScanMinRows * 8, 65536), cols,
                      row_stats.LayoutGeneration());
  rule_ctx.tables["TlcsDopT"] = std::make_shared<Table>(row_tbl);
  rule_ctx.statistics["TlcsDopT"] = large_stats;
  double dop1_cost = 0.0;
  {
    const ScopedEnvVar max_threads("TINYLAMB_MAX_THREADS", "1");
    dop1_cost = EvaluateFullScanRuleCost(row_memo, row_root, rule_ctx, props);
  }
  double dop4_cost = 0.0;
  size_t observed_dop4 = 1;
  {
    const ScopedEnvVar max_threads("TINYLAMB_MAX_THREADS", "4");
    observed_dop4 = ParallelWorkerCount(4);
    dop4_cost = EvaluateFullScanRuleCost(row_memo, row_root, rule_ctx, props);
  }

  if (observed_dop4 >= 2U) {
    EXPECT_LT(dop4_cost, dop1_cost);
  } else {
    EXPECT_LE(dop4_cost, dop1_cost);
  }
}

TEST_F(CascadesRulesCoverageTest,
       TableSamplePreservesSafeRulesAndBlocksUnsafeRewrites) {
  QueryData join_query;
  join_query.from_ = {"Sc3", "Sc1"};
  TableSampleSpec sample_spec;
  sample_spec.method = TableSampleMethod::kSystem;
  sample_spec.unit = TableSampleUnit::kPercent;
  sample_spec.size = ConstantValueExp(Value(100));
  join_query.samples_.emplace("Sc3", std::move(sample_spec));
  join_query.where_ = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("Sc3", "e1")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("Sc1", "c1"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("Sc1", "c1")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(5))));
  join_query.select_ = {NamedExpression(ColumnName("Sc3", "e1")),
                        NamedExpression(ColumnName("Sc1", "c1"))};
  ASSERT_SUCCESS(join_query.Rewrite(*context_));
  ASSIGN_OR_ASSERT_FAIL(
      Plan, sampled_join_plan,
      Optimizer::Optimize(join_query, *context_, OptimizerOptions::Default()));
  std::ostringstream join_dump;
  sampled_join_plan->Dump(join_dump, 0);
  const auto sampled_join_rows = ExecutePlan(sampled_join_plan, *context_);

  EXPECT_FALSE(sampled_join_plan->ExplainInfo().applied_rules.empty());
  EXPECT_NE(join_dump.str().find("Index"), std::string::npos)
      << join_dump.str();
  EXPECT_NE(join_dump.str().find("Sample"), std::string::npos)
      << join_dump.str();
  ASSERT_EQ(sampled_join_rows.size(), 1U);
  EXPECT_EQ(sampled_join_rows[0][0], Value(int64_t{5}));
  EXPECT_EQ(sampled_join_rows[0][1], Value(int64_t{5}));

  const auto commuted_limit_rows =
      Run("SELECT Sc1.c1 FROM Sc1 TABLESAMPLE BERNOULLI (100 PERCENT) JOIN Sc2 "
          "ON Sc1.c1 = Sc2.d1 ORDER BY Sc1.c1 LIMIT 5");
  const auto zero_self_join_rows =
      Run("SELECT a.c1 FROM Sc1 a TABLESAMPLE BERNOULLI (0 PERCENT) "
          "JOIN Sc1 b ON a.c1 = b.c1");
  const auto zero_or_rows =
      Run("SELECT c1 FROM Sc1 TABLESAMPLE BERNOULLI (0 PERCENT) "
          "WHERE c1 = 1 OR c1 = 2");
  const std::string zero_or_plan = Explain(
      "SELECT c1 FROM Sc1 TABLESAMPLE BERNOULLI (0 PERCENT) "
      "WHERE c1 = 1 OR c1 = 2");
  const auto zero_full_outer_rows =
      Run("SELECT Sc1.c1, Sc3.e1 FROM Sc1 TABLESAMPLE BERNOULLI (0 PERCENT) "
          "FULL OUTER JOIN Sc3 ON Sc1.c1 = Sc3.e1");
  const auto zero_filtered_rows =
      Run("SELECT c1 FROM Sc1 TABLESAMPLE BERNOULLI (0 PERCENT) WHERE c1 = 1");

  ASSERT_EQ(commuted_limit_rows.size(), 5U);
  for (int64_t i = 0; i < 5; ++i) {
    EXPECT_EQ(commuted_limit_rows[static_cast<size_t>(i)][0], Value(i));
  }
  EXPECT_TRUE(zero_self_join_rows.empty());
  EXPECT_TRUE(zero_or_rows.empty());
  EXPECT_EQ(zero_or_plan.find("Union"), std::string::npos) << zero_or_plan;
  EXPECT_EQ(zero_full_outer_rows.size(), 20U);
  EXPECT_TRUE(zero_filtered_rows.empty());
}

TEST_F(CascadesRulesCoverageTest,
       DecorrelatedSubqueryPreservesOrderHandlesDuplicateKeysAndBudget) {
  auto make_exists_sc3 = [](Expression extra_pred) {
    Expression sub_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("Sc3", "e1")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("Sc1", "c1")));
    if (extra_pred) {
      sub_pred = BinaryExpressionExp(std::move(sub_pred), BinaryOperation::kAnd,
                                     std::move(extra_pred));
    }
    auto sub = std::make_shared<SelectStatement>(
        std::vector<NamedExpression>{
            NamedExpression("1", ConstantValueExp(Value(int64_t{1})))},
        std::vector<std::string>{"Sc3"}, std::move(sub_pred));
    return QueryExpressionExp(std::move(sub), nullptr, true, false);
  };

  QueryData ordered_query;
  ordered_query.from_ = {"Sc1"};
  ordered_query.select_ = {NamedExpression(ColumnName("Sc1", "c1"))};
  ordered_query.where_ = make_exists_sc3(nullptr);
  ordered_query.order_expressions_ = {ColumnValueExp(ColumnName("Sc1", "c1"))};
  ordered_query.order_ascending_ = {false};
  ASSERT_SUCCESS(ordered_query.Rewrite(*context_));
  ASSIGN_OR_ASSERT_FAIL(Plan, ordered_plan,
                        Optimizer::Optimize(ordered_query, *context_,
                                            OptimizerOptions::Default()));
  const auto ordered_rows = ExecutePlan(ordered_plan, *context_);

  EXPECT_TRUE(ordered_plan->IsOrderedBy(ordered_query.order_expressions_,
                                        ordered_query.order_ascending_));
  ASSERT_EQ(ordered_rows.size(), 20U);
  for (size_t i = 0; i < ordered_rows.size(); ++i) {
    EXPECT_EQ(ordered_rows[i][0], Value(static_cast<int64_t>(20 - i)));
  }

  QueryData hidden_order_query;
  hidden_order_query.from_ = {"Sc1"};
  hidden_order_query.select_ = {NamedExpression(ColumnName("Sc1", "c2"))};
  hidden_order_query.where_ = make_exists_sc3(nullptr);
  hidden_order_query.order_expressions_ = {
      ColumnValueExp(ColumnName("Sc1", "c1"))};
  hidden_order_query.order_ascending_ = {true};
  ASSERT_SUCCESS(hidden_order_query.Rewrite(*context_));
  ASSIGN_OR_ASSERT_FAIL(Plan, hidden_order_plan,
                        Optimizer::Optimize(hidden_order_query, *context_,
                                            OptimizerOptions::Default()));
  const auto hidden_order_rows = ExecutePlan(hidden_order_plan, *context_);

  ASSERT_EQ(hidden_order_rows.size(), 20U);
  for (size_t i = 0; i < hidden_order_rows.size(); ++i) {
    EXPECT_EQ(hidden_order_rows[i][0],
              Value("c2-" + std::to_string((i + 1) % 7)));
  }

  QueryData dup_key_query;
  dup_key_query.from_ = {"Sc1"};
  dup_key_query.select_ = {NamedExpression(ColumnName("Sc1", "c1"))};
  dup_key_query.where_ = make_exists_sc3(BinaryExpressionExp(
      ColumnValueExp(ColumnName("Sc3", "e1")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("Sc1", "c1"))));
  ASSERT_SUCCESS(dup_key_query.Rewrite(*context_));
  ASSIGN_OR_ASSERT_FAIL(Plan, dup_key_plan,
                        Optimizer::Optimize(dup_key_query, *context_,
                                            OptimizerOptions::Default()));
  const auto dup_key_rows = ExecutePlan(dup_key_plan, *context_);

  EXPECT_EQ(dup_key_rows.size(), 20U);

  auto sub_sc2 = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          NamedExpression("1", ConstantValueExp(Value(int64_t{1})))},
      std::vector<std::string>{"Sc2"},
      BinaryExpressionExp(ColumnValueExp(ColumnName("Sc2", "d1")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("Sc1", "c1"))));
  QueryData multi_query;
  multi_query.from_ = {"Sc1"};
  multi_query.select_ = {NamedExpression(ColumnName("Sc1", "c1"))};
  multi_query.where_ = BinaryExpressionExp(
      QueryExpressionExp(std::move(sub_sc2), nullptr, true, false),
      BinaryOperation::kAnd, make_exists_sc3(nullptr));
  multi_query.order_expressions_ = {ColumnValueExp(ColumnName("Sc1", "c1"))};
  multi_query.order_ascending_ = {false};
  OptimizerOptions tight_budget = OptimizerOptions::Default();
  tight_budget.operator_memory_budget_bytes = 64;
  ASSERT_SUCCESS(multi_query.Rewrite(*context_));
  ASSIGN_OR_ASSERT_FAIL(
      Plan, multi_plan,
      Optimizer::Optimize(multi_query, *context_, tight_budget));
  std::ostringstream multi_dump;
  multi_plan->Dump(multi_dump, 0);
  const auto multi_rows = ExecutePlan(multi_plan, *context_);
  const std::string dump_str = multi_dump.str();
  const size_t sc3_join_pos = dump_str.find("$sub_1.e1");

  EXPECT_NE(dump_str.find("ExternalMergeSort"), std::string::npos) << dump_str;
  EXPECT_NE(dump_str.find("Product: Semi Join left:{Sc1.c1} right:{Sc2.d1} "
                          "probe:{Sc2.d1}"),
            std::string::npos)
      << dump_str;
  EXPECT_NE(dump_str.find("Index: Sc2|Sc2.d1"), std::string::npos) << dump_str;
  EXPECT_EQ(dump_str.find("ExternalMergeSort: [$sub_0.d1 ASC]"),
            std::string::npos)
      << dump_str;
  EXPECT_NE(dump_str.find("Rename: Sc3 AS $sub_1"), std::string::npos)
      << dump_str;
  EXPECT_TRUE(multi_plan->IsOrderedBy(multi_query.order_expressions_,
                                      multi_query.order_ascending_));
  ASSERT_NE(sc3_join_pos, std::string::npos) << dump_str;
  ASSERT_EQ(multi_rows.size(), 20U);
  for (size_t i = 0; i < multi_rows.size(); ++i) {
    EXPECT_EQ(multi_rows[i][0], Value(static_cast<int64_t>(20 - i)));
  }
}

TEST_F(CascadesRulesCoverageTest,
       TwoLevelCorrelatedExistsPreservesGrandparentScope) {
  (void)Run("CREATE TABLE q47_d2 (id INT64, region INT64, gp_tag INT64)");
  (void)Run("CREATE TABLE q47_d (id INT64, cat INT64)");
  (void)Run("CREATE TABLE q47_f (d_id INT64, d2_id INT64, v INT64)");
  (void)Run("INSERT INTO q47_d2 VALUES (1, 10, 1), (2, 10, 2), (3, 20, 3)");
  (void)Run("INSERT INTO q47_d VALUES (100, 10), (200, 20)");
  (void)Run(
      "INSERT INTO q47_f VALUES (100, 1, 999), (100, 2, 500), (200, 3, 980)");

  const std::vector<Row> rows =
      Run("SELECT d2.id FROM q47_d2 d2 WHERE EXISTS ("
          "SELECT 1 FROM q47_d d WHERE d.cat = d2.region AND EXISTS ("
          "SELECT 1 FROM q47_f f WHERE f.d_id = d.id AND f.d2_id = d2.id "
          "AND f.v > 950)) ORDER BY d2.id");
  const std::vector<Row> negated =
      Run("SELECT d2.id FROM q47_d2 d2 WHERE EXISTS ("
          "SELECT 1 FROM q47_d d WHERE d.cat = d2.region AND NOT EXISTS ("
          "SELECT 1 FROM q47_f f WHERE f.d_id = d.id AND f.d2_id = d2.id "
          "AND f.v > 950)) ORDER BY d2.id");
  const std::vector<Row> unqualified_gp =
      Run("SELECT d2.id FROM q47_d2 d2 WHERE EXISTS ("
          "SELECT 1 FROM q47_d d WHERE d.cat = d2.region AND EXISTS ("
          "SELECT 1 FROM q47_f f WHERE f.d_id = d.id AND f.d2_id = gp_tag "
          "AND f.v > 950)) ORDER BY d2.id");
  const std::vector<Row> chained_one_level =
      Run("SELECT d2.id FROM q47_d2 d2 WHERE EXISTS ("
          "SELECT 1 FROM q47_d d WHERE d.cat = d2.region AND EXISTS ("
          "SELECT 1 FROM q47_f f WHERE f.d_id = d.id AND f.v > 990)) "
          "ORDER BY d2.id");

  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[1][0], Value(int64_t{3}));
  ASSERT_EQ(negated.size(), 1U);
  EXPECT_EQ(negated[0][0], Value(int64_t{2}));
  ASSERT_EQ(unqualified_gp.size(), 2U);
  EXPECT_EQ(unqualified_gp[0][0], Value(int64_t{1}));
  EXPECT_EQ(unqualified_gp[1][0], Value(int64_t{3}));
  ASSERT_EQ(chained_one_level.size(), 2U);
  EXPECT_EQ(chained_one_level[0][0], Value(int64_t{1}));
  EXPECT_EQ(chained_one_level[1][0], Value(int64_t{2}));
}

TEST_F(CascadesRulesCoverageTest,
       TryDecorrelateRejectsVectorSearchSampleAndGroupingSets) {
  (void)Run("CREATE TABLE dec_o (id INT64, region INT64)");
  (void)Run("CREATE TABLE dec_m (id INT64, cat INT64)");
  (void)Run("CREATE TABLE dec_i (m_id INT64, v INT64)");
  const auto one = [] {
    return std::vector<NamedExpression>{
        NamedExpression("1", ConstantValueExp(Value(int64_t{1})))};
  };
  const auto optimize_dump = [&](Expression where_expr) {
    QueryData q;
    q.from_ = {"dec_o"};
    q.select_ = {NamedExpression(ColumnName("dec_o", "id"))};
    q.where_ = std::move(where_expr);
    EXPECT_EQ(q.Rewrite(*context_), Status::kSuccess);
    StatusOr<Plan> p =
        Optimizer::Optimize(q, *context_, OptimizerOptions::Default());
    EXPECT_TRUE(p.HasValue());
    if (!p.HasValue()) {
      return std::string{};
    }
    std::ostringstream oss;
    p.Value()->Dump(oss, 0);
    return oss.str();
  };
  const auto make_mid = [&](Expression extra_pred) {
    Expression pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("dec_m", "cat")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("dec_o", "region")));
    if (extra_pred) {
      pred = BinaryExpressionExp(std::move(pred), BinaryOperation::kAnd,
                                 std::move(extra_pred));
    }
    return std::make_shared<SelectStatement>(
        one(), std::vector<std::string>{"dec_m"}, std::move(pred));
  };
  const auto make_inner = [&]() {
    Expression pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("dec_i", "m_id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("dec_m", "id")));
    return std::make_shared<SelectStatement>(
        one(), std::vector<std::string>{"dec_i"}, std::move(pred));
  };
  const auto wrap_exists = [](std::shared_ptr<SelectStatement> s) {
    return QueryExpressionExp(std::move(s), nullptr, true, false);
  };
  const auto make_vs = [](const std::string& tbl) {
    SelectSource src(tbl, "");
    src.vector_search =
        VectorSearchSpec{.table = tbl,
                         .column = "id",
                         .query = ColumnValueExp(ColumnName("dec_o", "id")),
                         .top_k = ConstantValueExp(Value(int64_t{1})),
                         .ef_search = nullptr,
                         .index_name = ""};
    return src;
  };

  // Baseline: 1-level-chained nested EXISTS without grandparent refs
  // decorrelates into a Semi Join.
  const std::string baseline_dump =
      optimize_dump(wrap_exists(make_mid(wrap_exists(make_inner()))));
  EXPECT_NE(baseline_dump.find("Semi Join"), std::string::npos)
      << baseline_dump;

  // Direct EXISTS with vector_search or GroupingSetKeys must not decorrelate.
  {
    auto mid = make_mid(nullptr);
    mid->SetSources({make_vs("dec_m")});
    const std::string dump = optimize_dump(wrap_exists(std::move(mid)));
    EXPECT_EQ(dump.find("Semi Join"), std::string::npos) << dump;
  }
  {
    auto mid = make_mid(nullptr);
    mid->SetGroupingSets({ColumnValueExp(ColumnName("dec_o", "id"))}, {{0}});
    const std::string dump = optimize_dump(wrap_exists(std::move(mid)));
    EXPECT_EQ(dump.find("Semi Join"), std::string::npos) << dump;
  }

  // Nested EXISTS with vector_search, sample, or GroupingSetKeys must not be
  // detached onto a Semi Join RHS.
  {
    auto inner = make_inner();
    inner->SetSources({make_vs("dec_i")});
    const std::string dump =
        optimize_dump(wrap_exists(make_mid(wrap_exists(std::move(inner)))));
    EXPECT_EQ(dump.find("Semi Join"), std::string::npos) << dump;
  }
  {
    auto inner = make_inner();
    SelectSource src("dec_i", "");
    TableSampleSpec smp;
    smp.size = ColumnValueExp(ColumnName("dec_o", "id"));
    src.sample = std::move(smp);
    inner->SetSources({std::move(src)});
    const std::string dump =
        optimize_dump(wrap_exists(make_mid(wrap_exists(std::move(inner)))));
    EXPECT_EQ(dump.find("Semi Join"), std::string::npos) << dump;
  }
  {
    auto inner = make_inner();
    inner->SetGroupingSets({ColumnValueExp(ColumnName("dec_o", "id"))}, {{0}});
    const std::string dump =
        optimize_dump(wrap_exists(make_mid(wrap_exists(std::move(inner)))));
    EXPECT_EQ(dump.find("Semi Join"), std::string::npos) << dump;
  }
}

TEST_F(CascadesRulesCoverageTest,
       OptimizerPrefersFreshTlcsStatsOverStaleCatalogGeneration) {
  ASSERT_SUCCESS(context_->PreCommit());
  const Schema s("TlcsStaleT", {Column("id", ValueType::kInt64,
                                       Constraint(Constraint::kPrimaryKey)),
                                Column("val", ValueType::kInt64)});
  {
    TransactionContext wtx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, database_->CreateTable(wtx, s));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(wtx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
    }
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  {
    TransactionContext stx = database_->BeginContext();
    ASSERT_SUCCESS(database_->RefreshStatistics(stx, "TlcsStaleT"));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  {
    TransactionContext ctx = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(ctx, "TlcsStaleT"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                        context_->GetTable("TlcsStaleT"));
  ASSERT_NE(tbl->LayoutGeneration(), 0U);
  ASSERT_NE(tbl->GetBackingTlcsStore(), nullptr);
  ASSERT_FALSE(tbl->GetBackingTlcsStore()->SerializedColumnStats().empty());
  auto stale = std::make_shared<TableStatistics>(s);
  stale->Assign(5,
                {ColumnStats::FromRawParts(ValueType::kInt64, 5, 0, 5, {}, {},
                                           {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kInt64, 5, 0, 5, {}, {},
                                           {}, {}, 0.0)},
                tbl->LayoutGeneration() + 999U, /*is_measured=*/true);
  context_->stats_["tlcsstalet"] = std::move(stale);
  QueryData q{
      {"TlcsStaleT"},
      nullptr,
      {NamedExpression("id", ColumnValueExp(ColumnName("TlcsStaleT", "id"))),
       NamedExpression("val",
                       ColumnValueExp(ColumnName("TlcsStaleT", "val")))}};
  ASSERT_SUCCESS(q.Rewrite(*context_));

  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(q, *context_));

  EXPECT_EQ(plan->GetStats().Rows(), 200U);
}

TEST_F(CascadesRulesCoverageTest,
       InListToSemiJoinDoesNotBlockJoinEnumerationOnThreeTableJoin) {
  (void)Run("CREATE TABLE in_j1 (id INT64, v INT64)");
  (void)Run("CREATE TABLE in_j2 (id INT64, j1_id INT64)");
  (void)Run("CREATE TABLE in_j3 (id INT64, j2_id INT64)");
  std::string v1, v2;
  for (int i = 1; i <= 30; ++i) {
    if (i > 1) {
      v1 += ", ";
      v2 += ", ";
    }
    v1 += "(" + std::to_string(i) + ", " + std::to_string(i * 10) + ")";
    v2 += "(" + std::to_string(i) + ", " + std::to_string(i) + ")";
  }
  (void)Run("INSERT INTO in_j1 VALUES " + v1);
  (void)Run("INSERT INTO in_j2 VALUES " + v2);
  (void)Run("INSERT INTO in_j3 VALUES " + v2);
  (void)Run("ANALYZE in_j1");
  (void)Run("ANALYZE in_j2");
  (void)Run("ANALYZE in_j3");

  const std::string sql =
      "SELECT s1.id FROM in_j1 s1 "
      "JOIN in_j2 s2 ON s1.id = s2.j1_id "
      "JOIN in_j3 s3 ON s2.id = s3.j2_id "
      "WHERE s1.id IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20) "
      "ORDER BY s1.id";
  const std::string plan = Explain(sql);
  const std::vector<Row> rows = Run(sql);

  EXPECT_NE(plan.find("in_list_to_semi_join"), std::string::npos) << plan;
  EXPECT_NE(plan.find("join_enumeration"), std::string::npos) << plan;
  ASSERT_EQ(rows.size(), 20U);
  EXPECT_EQ(rows.front()[0], Value(int64_t{1}));
  EXPECT_EQ(rows.back()[0], Value(int64_t{20}));
}

TEST_F(CascadesRulesCoverageTest, UniqueSemiToInnerPreservesLeftOnlySchema) {
  (void)Run("CREATE TABLE usi_l (id INT64, v INT64)");
  (void)Run("CREATE TABLE usi_r (id INT64 PRIMARY KEY, extra INT64)");
  (void)Run("INSERT INTO usi_l VALUES (1, 10), (2, 20), (1, 11), (3, 30)");
  (void)Run("INSERT INTO usi_r VALUES (1, 100), (3, 300)");
  (void)Run("ANALYZE usi_l");
  (void)Run("ANALYZE usi_r");

  const std::string sql =
      "SELECT t1.* FROM usi_l t1 WHERE EXISTS ("
      "SELECT 1 FROM usi_r t2 WHERE t1.id = t2.id) ORDER BY t1.id, t1.v";
  const std::string plan = Explain(sql);
  const std::vector<Row> rows = Run(sql);

  EXPECT_NE(plan.find("unique_semi_to_inner"), std::string::npos) << plan;
  ASSERT_EQ(rows.size(), 3U);
  for (const Row& r : rows) {
    ASSERT_EQ(r.values_.size(), 2U);
  }
  EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value(int64_t{10})}));
  EXPECT_EQ(rows[1], Row({Value(int64_t{1}), Value(int64_t{11})}));
  EXPECT_EQ(rows[2], Row({Value(int64_t{3}), Value(int64_t{30})}));
}

TEST_F(CascadesRulesCoverageTest,
       NestedExistsWithUnsafeStarReplaceOrWhereStaysCorrelated) {
  (void)Run("CREATE TABLE ne_o (id INT64, region INT64)");
  (void)Run("CREATE TABLE ne_m (id INT64, cat INT64)");
  (void)Run("CREATE TABLE ne_i (m_id INT64, x INT64)");
  const auto one = [] {
    return std::vector<NamedExpression>{
        NamedExpression("1", ConstantValueExp(Value(int64_t{1})))};
  };
  const auto optimize_dump = [&](Expression where_expr) {
    QueryData q;
    q.from_ = {"ne_o"};
    q.select_ = {NamedExpression(ColumnName("ne_o", "id"))};
    q.where_ = std::move(where_expr);
    EXPECT_EQ(q.Rewrite(*context_), Status::kSuccess);
    StatusOr<Plan> p =
        Optimizer::Optimize(q, *context_, OptimizerOptions::Default());
    EXPECT_TRUE(p.HasValue());
    if (!p.HasValue()) {
      return std::string{};
    }
    std::ostringstream oss;
    p.Value()->Dump(oss, 0);
    return oss.str();
  };
  const auto make_mid = [&](Expression nested_exists) {
    Expression pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("ne_m", "cat")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("ne_o", "region")));
    pred = BinaryExpressionExp(std::move(pred), BinaryOperation::kAnd,
                               std::move(nested_exists));
    return std::make_shared<SelectStatement>(
        one(), std::vector<std::string>{"ne_m"}, std::move(pred));
  };
  const auto make_inner = [&]() {
    Expression pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("ne_i", "m_id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("ne_m", "id")));
    return std::make_shared<SelectStatement>(
        one(), std::vector<std::string>{"ne_i"}, std::move(pred));
  };
  const auto wrap_exists = [](std::shared_ptr<SelectStatement> s) {
    return QueryExpressionExp(std::move(s), nullptr, true, false);
  };
  const Expression div_expr = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{10})), BinaryOperation::kDivide,
      ColumnValueExp(ColumnName("ne_i", "x")));

  const std::string baseline_dump =
      optimize_dump(wrap_exists(make_mid(wrap_exists(make_inner()))));

  EXPECT_NE(baseline_dump.find("Semi Join"), std::string::npos)
      << baseline_dump;

  {
    auto mods = std::make_shared<StarModifiers>();
    mods->replace_items.push_back(StarReplaceItem{"x", div_expr});
    NamedExpression star(ColumnName("*"));
    star.star_modifiers = std::move(mods);
    auto inner = std::make_shared<SelectStatement>(
        std::vector<NamedExpression>{std::move(star)},
        std::vector<std::string>{"ne_i"}, make_inner()->WhereClause());

    const std::string dump =
        optimize_dump(wrap_exists(make_mid(wrap_exists(std::move(inner)))));

    EXPECT_EQ(dump.find("Semi Join"), std::string::npos) << dump;
  }
  {
    auto inner = std::make_shared<SelectStatement>(
        std::vector<NamedExpression>{NamedExpression("d", div_expr)},
        std::vector<std::string>{"ne_i"}, make_inner()->WhereClause());

    const std::string dump =
        optimize_dump(wrap_exists(make_mid(wrap_exists(std::move(inner)))));

    EXPECT_EQ(dump.find("Semi Join"), std::string::npos) << dump;
  }
  {
    auto inner = make_inner();
    inner->SetWhereClause(BinaryExpressionExp(
        inner->WhereClause(), BinaryOperation::kAnd,
        BinaryExpressionExp(div_expr, BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0})))));

    const std::string dump =
        optimize_dump(wrap_exists(make_mid(wrap_exists(std::move(inner)))));

    EXPECT_EQ(dump.find("Semi Join"), std::string::npos) << dump;
  }
  {
    auto inner = make_inner();
    inner->SetForUpdate(true);

    const std::string dump =
        optimize_dump(wrap_exists(make_mid(wrap_exists(std::move(inner)))));

    EXPECT_EQ(dump.find("Semi Join"), std::string::npos) << dump;
  }
  {
    auto arr_qe =
        std::make_shared<QueryExpression>(make_inner(), nullptr, true, false);
    arr_qe->SetArrayResult(true);

    const std::string dump =
        optimize_dump(wrap_exists(make_mid(std::move(arr_qe))));

    EXPECT_EQ(dump.find("Semi Join"), std::string::npos) << dump;
  }
}

TEST_F(CascadesRulesCoverageTest,
       OrToUnionFiresOnSingleTableScanAndPreservesBagSemantics) {
  (void)Run("CREATE TABLE otu_t (id INT64, a INT64, b INT64, c INT64)");
  (void)Run("CREATE INDEX idx_otu_a ON otu_t (a)");
  (void)Run("CREATE INDEX idx_otu_b ON otu_t (b)");
  std::string bulk = "INSERT INTO otu_t VALUES ";
  for (int64_t i = 0; i < 200; ++i) {
    if (i > 0) {
      bulk += ", ";
    }
    bulk += "(" + std::to_string(i + 100) + ", " + std::to_string(i + 10) +
            ", " + std::to_string(i + 20) + ", 3)";
  }
  (void)Run(bulk);
  (void)Run(
      "INSERT INTO otu_t VALUES "
      "(1, 1, 99, 3), "
      "(2, 99, 2, 3), "
      "(3, 1, 2, 3), "
      "(4, NULL, 2, 3), "
      "(5, 1, NULL, 3), "
      "(6, NULL, NULL, 3), "
      "(7, 1, 2, 9)");
  (void)Run("ANALYZE otu_t");

  const std::string sql1 =
      "SELECT id FROM otu_t WHERE a = 1 OR b = 2 ORDER BY id";
  const std::string plan1 = Explain(sql1);
  const std::vector<Row> rows1 = Run(sql1);

  EXPECT_NE(plan1.find("or_to_union"), std::string::npos) << plan1;
  ASSERT_EQ(rows1.size(), 6U);
  EXPECT_EQ(rows1[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows1[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows1[2][0], Value(int64_t{3}));
  EXPECT_EQ(rows1[3][0], Value(int64_t{4}));
  EXPECT_EQ(rows1[4][0], Value(int64_t{5}));
  EXPECT_EQ(rows1[5][0], Value(int64_t{7}));

  const std::string sql2 =
      "SELECT id FROM otu_t WHERE c = 3 AND (a = 1 OR b = 2) ORDER BY id";
  const std::string plan2 = Explain(sql2);
  const std::vector<Row> rows2 = Run(sql2);

  EXPECT_NE(plan2.find("or_to_union"), std::string::npos) << plan2;
  ASSERT_EQ(rows2.size(), 5U);
  EXPECT_EQ(rows2[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows2[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows2[2][0], Value(int64_t{3}));
  EXPECT_EQ(rows2[3][0], Value(int64_t{4}));
  EXPECT_EQ(rows2[4][0], Value(int64_t{5}));
}

TEST_F(CascadesRulesCoverageTest,
       OrToUnionSkipsUnindexedAndPartiallyIndexedTableScans) {
  (void)Run("CREATE TABLE otu_unidx (id INT64, a INT64, b INT64)");
  (void)Run("CREATE TABLE otu_part (id INT64, a INT64, b INT64)");
  (void)Run("CREATE INDEX idx_otu_part_a ON otu_part (a)");
  (void)Run("CREATE TABLE otu_comp (id INT64, k INT64, a INT64, b INT64)");
  (void)Run("CREATE INDEX idx_otu_comp_ka ON otu_comp (k, a)");
  (void)Run("CREATE INDEX idx_otu_comp_b ON otu_comp (b)");
  (void)Run(
      "INSERT INTO otu_unidx VALUES "
      "(1, 1, 99), (2, 99, 2), (3, 1, 2), (4, 9, 9), (5, NULL, 2)");
  (void)Run(
      "INSERT INTO otu_part VALUES "
      "(1, 1, 99), (2, 99, 2), (3, 1, 2), (4, 9, 9), (5, NULL, 2)");
  (void)Run(
      "INSERT INTO otu_comp VALUES "
      "(1, 7, 1, 99), (2, 7, 99, 2), (3, 7, 1, 2), (4, 8, 1, 2), (5, 7, 9, 9)");
  (void)Run("ANALYZE otu_unidx");
  (void)Run("ANALYZE otu_part");
  (void)Run("ANALYZE otu_comp");

  const std::string unidx_sql =
      "SELECT id FROM otu_unidx WHERE a = 1 OR b = 2 ORDER BY id";
  const std::string unidx_plan = Explain(unidx_sql);
  const std::vector<Row> unidx_rows = Run(unidx_sql);

  const std::string part_sql =
      "SELECT id FROM otu_part WHERE a = 1 OR b = 2 ORDER BY id";
  const std::string part_plan = Explain(part_sql);
  const std::vector<Row> part_rows = Run(part_sql);

  const std::string comp_sql =
      "SELECT id FROM otu_comp WHERE k = 7 AND (a = 1 OR b = 2) ORDER BY id";
  const std::string comp_plan = Explain(comp_sql);
  const std::vector<Row> comp_rows = Run(comp_sql);

  EXPECT_EQ(unidx_plan.find("or_to_union"), std::string::npos) << unidx_plan;
  ASSERT_EQ(unidx_rows.size(), 4U);
  EXPECT_EQ(unidx_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(unidx_rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(unidx_rows[2][0], Value(int64_t{3}));
  EXPECT_EQ(unidx_rows[3][0], Value(int64_t{5}));

  EXPECT_EQ(part_plan.find("or_to_union"), std::string::npos) << part_plan;
  ASSERT_EQ(part_rows.size(), 4U);
  EXPECT_EQ(part_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(part_rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(part_rows[2][0], Value(int64_t{3}));
  EXPECT_EQ(part_rows[3][0], Value(int64_t{5}));

  EXPECT_NE(comp_plan.find("or_to_union"), std::string::npos) << comp_plan;
  ASSERT_EQ(comp_rows.size(), 3U);
  EXPECT_EQ(comp_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(comp_rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(comp_rows[2][0], Value(int64_t{3}));
}

TEST_F(CascadesRulesCoverageTest,
       UniqueSemiToInnerFiresOnDifferentColumnNamesAndKeepsSelfJoinSound) {
  (void)Run("CREATE TABLE usi_orders (id INT64, customer_id INT64, val INT64)");
  (void)Run("CREATE TABLE usi_customers (id INT64 PRIMARY KEY, region INT64)");
  (void)Run(
      "INSERT INTO usi_orders VALUES "
      "(1, 10, 100), (2, 10, 101), (3, 20, 200), (4, 99, 999), "
      "(5, NULL, 500)");
  (void)Run("INSERT INTO usi_customers VALUES (10, 1), (20, 2), (30, 1)");
  (void)Run("ANALYZE usi_orders");
  (void)Run("ANALYZE usi_customers");

  const std::string sql =
      "SELECT o.id, o.val FROM usi_orders o WHERE EXISTS ("
      "SELECT 1 FROM usi_customers c WHERE o.customer_id = c.id) "
      "ORDER BY o.id";
  const std::string plan = Explain(sql);
  const std::vector<Row> rows = Run(sql);

  EXPECT_NE(plan.find("unique_semi_to_inner"), std::string::npos) << plan;
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value(int64_t{100})}));
  EXPECT_EQ(rows[1], Row({Value(int64_t{2}), Value(int64_t{101})}));
  EXPECT_EQ(rows[2], Row({Value(int64_t{3}), Value(int64_t{200})}));

  // Self-join on different columns (`t1.id = t2.parent_id`) must NOT be
  // eliminated by self_join_elimination.
  (void)Run("CREATE TABLE usi_tree (id INT64 PRIMARY KEY, parent_id INT64)");
  (void)Run("INSERT INTO usi_tree VALUES (1, NULL), (2, 1), (3, 1), (4, 2)");
  (void)Run("ANALYZE usi_tree");

  const std::vector<Row> tree_rows =
      Run("SELECT t1.id FROM usi_tree t1 JOIN usi_tree t2 "
          "ON t1.id = t2.parent_id ORDER BY t1.id");
  ASSERT_EQ(tree_rows.size(), 3U);
  EXPECT_EQ(tree_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(tree_rows[1][0], Value(int64_t{1}));
  EXPECT_EQ(tree_rows[2][0], Value(int64_t{2}));
}

}  // namespace tinylamb
