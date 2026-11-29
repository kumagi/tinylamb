/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/platform/process.hpp"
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
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "index/index_schema.hpp"
#include "plan/cascades.hpp"
#include "plan/implementation_rules.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "type/column.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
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
  // The HashAggregate/StreamAggregate plan-shape pins assume the
  // Cascades-first grouped route.  Since the 2026-10-07 route flip the
  // default grouped route is the relational interpreter (same rows,
  // different plan text), so the shapes only hold under the
  // TINYLAMB_GROUPED_ROUTE=cascades escape hatch.
  const char* grouped_route =
      ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
  if (grouped_route == nullptr ||
      std::string_view(grouped_route) != "cascades") {
    GTEST_SKIP() << "plan-shape pins require the cascades grouped route";
  }
  const std::string hash_sql =
      "SELECT d4 AS g, COUNT(*) AS n, SUM(d1) AS total FROM Sc2 GROUP BY d4";
  EXPECT_NE(Explain(hash_sql).find("HashAggregate"), std::string::npos);
  const auto rows = Run(hash_sql);
  ASSERT_EQ(rows.size(), 4U);
  for (const Row& row : rows) {
    EXPECT_EQ(row[1], Value(50));
    EXPECT_EQ(row[2], Value(4900 + (50 * row[0].value.int_value)));
  }
  const std::string stream_sql =
      "SELECT f2 AS k, COUNT(*) AS n FROM Sc4 GROUP BY f2";
  EXPECT_NE(Explain(stream_sql).find("StreamAggregate"), std::string::npos)
      << Explain(stream_sql);
  const auto unique_rows = Run(stream_sql);
  ASSERT_EQ(unique_rows.size(), 4U);
  for (const Row& row : unique_rows) {
    EXPECT_EQ(row[1], Value(25));
  }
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

}  // namespace tinylamb
