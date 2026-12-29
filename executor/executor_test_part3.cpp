/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <cstdlib>

#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "executor/executor_test.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/query_expression.hpp"
#include "expression/statement.hpp"
#include "plan/projection_plan.hpp"

namespace tinylamb {
TEST_F(ExecutorTest, RelationalCorrelatedExistsKeepsSpilledRows) {
  // Regression guard: under a finite query-memory budget the correlated index
  // must be built from the full source relation including spilled rows, so
  // EXISTS probes still find the 49 qualifying keys (151..199).
  CreateWideTable(*rs_, "WideExists", 200);
  ScopedQueryMemory memory(65536);
  const auto rows = RelationalRun(
      *rs_,
      "SELECT o.key FROM WideExists AS o WHERE EXISTS (SELECT 1 FROM "
      "WideExists WHERE o.key = key AND key > 150);");
  EXPECT_EQ(rows.size(), 49U);
}

TEST_F(ExecutorTest, RelationalInSubqueryKeepsSpilledRows) {
  // Regression guard: the uncorrelated IN-subquery membership cache must be
  // built from spilled rows as well; every outer key passes the IN test.
  CreateWideTable(*rs_, "WideIn", 200);
  ScopedQueryMemory memory(65536);
  const auto rows = RelationalRun(
      *rs_, "SELECT key FROM WideIn WHERE key IN (SELECT key FROM WideIn);");
  EXPECT_EQ(rows.size(), 200U);
}

TEST_F(ExecutorTest,
       StageScalarSubqueriesRespectCallSitesAndExecutionLifetime) {
  CreateWideTable(*rs_, "Measures", 2048);
  CreateWideTable(*rs_, "Bounds", 4);
  const std::string sql =
      "SELECT key, COUNT(*) FROM Measures GROUP BY key "
      "HAVING key > (SELECT MAX(key) FROM Bounds) "
      "AND key < (SELECT SUM(key) FROM Bounds) ORDER BY key";

  const auto before = RelationalRun(*rs_, sql);
  RelationalRun(*rs_, "INSERT INTO Bounds VALUES (4, 'new')");
  const auto after = RelationalRun(*rs_, sql);

  ASSERT_EQ(before.size(), 2U);
  EXPECT_EQ(before.front()[0], Value(int64_t{4}));
  EXPECT_EQ(before.back()[0], Value(int64_t{5}));
  ASSERT_EQ(after.size(), 5U);
  EXPECT_EQ(after.front()[0], Value(int64_t{5}));
  EXPECT_EQ(after.back()[0], Value(int64_t{9}));
}

TEST_F(ExecutorTest, MembershipIndexOutlivesLargeCandidateVector) {
  CreateWideTable(*rs_, "DomainKeys", 130);
  CreateWideTable(*rs_, "Probes", 8);
  const std::string sql =
      "SELECT p.key, p.key IN (SELECT a.key * 2 FROM DomainKeys a "
      "CROSS JOIN DomainKeys b) FROM Probes p ORDER BY p.key;";

  const auto rows = RelationalRun(*rs_, sql);
  const auto plan = RelationalExplain(*rs_, sql, /*analyze=*/true);

  ASSERT_EQ(rows.size(), 8U);
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(rows[i][1], Value(i % 2 == 0));
  }
  EXPECT_NE(plan.find("rbo:apply_decorrelate"), std::string::npos) << plan;
  EXPECT_NE(plan.find("PartitionedHashJoin"), std::string::npos) << plan;
  EXPECT_NE(plan.find("legacy_source_ms=0"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Pipeline:"), std::string::npos) << plan;
}

TEST_F(ExecutorTest, CachedMembershipKeepsUnknownAndNegation) {
  CreateWideTable(*rs_, "ProbeInput", 12);
  const std::string query =
      "WITH candidates AS (SELECT CASE WHEN key = 5 THEN NULL ELSE key END "
      "AS k FROM ProbeInput WHERE key <= 5) "
      "SELECT key, key IN (SELECT k FROM candidates), "
      "key NOT IN (SELECT k FROM candidates), "
      "key NOT IN (SELECT k FROM candidates WHERE k IS NOT NULL) "
      "FROM ProbeInput ORDER BY key;";

  const auto rows = RelationalRun(*rs_, query);
  const auto plan = RelationalExplain(*rs_, query, /*analyze=*/true);

  ASSERT_EQ(rows.size(), 12U);
  EXPECT_NE(plan.find("rbo:apply_decorrelate"), std::string::npos) << plan;
  EXPECT_NE(plan.find("SharedCteScan"), std::string::npos) << plan;
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(rows[i][1], i < 5 ? Value(true) : Value());
    EXPECT_EQ(rows[i][2], i < 5 ? Value(false) : Value());
    EXPECT_EQ(rows[i][3], Value(i >= 5));
  }
}

TEST_F(ExecutorTest, RelationalNotInSubqueryNullBuildKeyFiltersEverything) {
  // Regression guard: an uncorrelated NOT IN whose subquery emits a NULL key
  // turns every miss into UNKNOWN, so no outer row survives.  The NULL flag
  // is recorded once while the membership hash is built; per-probe NULL
  // ambiguity must never rescan the build relation (Q22-sized builds make a
  // per-row rescan quadratic).
  {
    TransactionContext ctx = rs_->BeginContext();
    Schema schema{"NullBuild", {Column("key", ValueType::kInt64)}};
    StatusOr<Table> created = rs_->CreateTable(ctx, schema);
    ASSERT_SUCCESS(created.GetStatus());
    ASSERT_SUCCESS(created.Value()
                       .Insert(ctx.txn_, Row(std::vector{Value(int64_t{1})}))
                       .GetStatus());
    ASSERT_SUCCESS(created.Value()
                       .Insert(ctx.txn_, Row(std::vector{Value()}))
                       .GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  CreateWideTable(*rs_, "WideNotInNull", 3);
  ScopedQueryMemory memory(65536);
  const auto rows = RelationalRun(
      *rs_,
      "SELECT key FROM WideNotInNull WHERE key NOT IN (SELECT key FROM "
      "NullBuild);");
  EXPECT_TRUE(rows.empty());
  // The NULL-free build keeps the complement: only non-members survive.
  const auto clean = RelationalRun(
      *rs_,
      "SELECT key FROM WideNotInNull WHERE key NOT IN (SELECT key FROM "
      "WideNotInNull WHERE key > 1);");
  ASSERT_EQ(clean.size(), 2U);
}

TEST_F(ExecutorTest, RelationalInSubqueryMixedDomainAndDecisiveHashMiss) {
  // Two invariants of the uncorrelated IN/NOT IN membership path:
  // 1. A hash miss over a NULL-free same-domain build is decisive; the
  //    canonical rescan must not run (a per-miss rescan is quadratic over
  //    Q22-sized builds).
  // 2. A mixed numeric domain (INT64 probe over a DOUBLE build and the
  //    reverse) must not answer from the type-strict hash: `=` promotion
  //    decides, so `1 IN (SELECT 1.0)` is TRUE.
  {
    TransactionContext ctx = rs_->BeginContext();
    Schema schema{"MixedDom", {Column("val", ValueType::kDouble)}};
    StatusOr<Table> created = rs_->CreateTable(ctx, schema);
    ASSERT_SUCCESS(created.GetStatus());
    for (const double v : {1.0, 2.0}) {
      ASSERT_SUCCESS(created.Value()
                         .Insert(ctx.txn_, Row(std::vector{Value(v)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  CreateWideTable(*rs_, "WideMixedIn", 3);
  ScopedQueryMemory memory(65536);
  // INT64 probe over a DOUBLE build: promotion decides both directions.
  const auto int_over_double = RelationalRun(
      *rs_,
      "SELECT key FROM WideMixedIn WHERE key IN (SELECT val FROM MixedDom);");
  ASSERT_EQ(int_over_double.size(), 2U);
  const auto int_not_in_double = RelationalRun(
      *rs_,
      "SELECT key FROM WideMixedIn WHERE key NOT IN (SELECT val FROM "
      "MixedDom);");
  ASSERT_EQ(int_not_in_double.size(), 1U);
  // DOUBLE probe over an INT64 build.
  const auto double_over_int = RelationalRun(
      *rs_,
      "SELECT val FROM MixedDom WHERE val IN (SELECT key FROM WideMixedIn);");
  ASSERT_EQ(double_over_int.size(), 2U);
  // Same-domain miss over a NULL-free build stays decisive TRUE for NOT IN.
  const auto same_domain = RelationalRun(
      *rs_,
      "SELECT val FROM MixedDom WHERE val NOT IN (SELECT val FROM MixedDom "
      "WHERE val > 1.5);");
  ASSERT_EQ(same_domain.size(), 1U);
}

TEST_F(ExecutorTest, RelationalWindowFunctionKeepsSpilledRows) {
  // PRODUCTION BUG (fixed): ApplyWindows collected only input.rows, so a
  // memory-budget spill silently dropped every spilled input row and the
  // window query returned a fraction of (or zero) rows.
  CreateWideTable(*rs_, "WideWin", 200);
  ScopedQueryMemory memory(65536);
  const auto rows =
      RelationalRun(*rs_,
                    "SELECT key, SUM(key) OVER (ORDER BY key ROWS BETWEEN "
                    "UNBOUNDED PRECEDING AND CURRENT ROW) FROM WideWin;");
  ASSERT_EQ(rows.size(), 200U);
  EXPECT_FALSE(rows[199][1].IsNull());
}

TEST_F(ExecutorTest, RelationalGroupBySpillKeepsNullKeys) {
  // PRODUCTION BUG (fixed): the partitioned aggregation spilled rows via
  // EncodeMemcomparableFormat, which throws on NULL group keys; the same
  // query grouped NULLs normally while resident.  The partitioner now uses
  // the same '\0' tag as the parallel hash join.
  CreateWideTable(*rs_, "WideNullGroup", 200);
  ScopedQueryMemory memory(65536);
  const auto rows = RelationalRun(
      *rs_,
      "SELECT name, COUNT(*) FROM (SELECT CAST(NULL AS STRING) AS name, "
      "key FROM WideNullGroup) GROUP BY name;");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_TRUE(rows[0][0].IsNull());
  EXPECT_EQ(rows[0][1], Value(int64_t{200}));
}

TEST_F(ExecutorTest, SharedCteColumnsShadowOuterValuesInSubqueryCache) {
  CreateWideTable(*rs_, "CteInput", 32);
  const std::string prefix =
      "WITH totals AS (SELECT key AS k, SUM(key) AS v FROM CteInput GROUP BY "
      "key) ";
  const std::string query = prefix +
                            "SELECT k FROM totals o WHERE v = (SELECT MAX(v) "
                            "FROM totals) ORDER BY k;";

  const auto rows = RelationalRun(*rs_, query);
  const auto plan = RelationalExplain(*rs_, query, /*analyze=*/true);
  const auto correlated = RelationalRun(
      *rs_, prefix +
                "SELECT o.k, (SELECT MAX(v) FROM totals i WHERE i.k < o.k) "
                "FROM totals o ORDER BY o.k;");

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows.front()[0], Value(int64_t{31}));
  EXPECT_NE(plan.find("SharedCteScan"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("call=%"), std::string::npos) << plan;
  ASSERT_EQ(correlated.size(), 32U);
  EXPECT_TRUE(correlated.front()[1].IsNull());
  for (size_t i = 1; i < correlated.size(); ++i) {
    EXPECT_EQ(correlated[i][1], Value(static_cast<int64_t>(i - 1)));
  }
}

TEST_F(ExecutorTest, RelationalCorrelatedExistsCrossJoinSpillsUnderBudget) {
  // Decorrelation lowers the correlated EXISTS under a finite query budget to
  // SemiHashJoin + LeftHashJoin + HashAggregate while preserving all 40000
  // cross-join rows.
  CreateWideTable(*rs_, "WideCrossExists", 200);
  ScopedQueryMemory memory(65536);
  const std::string sql =
      "SELECT o.key FROM WideCrossExists AS o CROSS JOIN WideCrossExists "
      "AS b WHERE EXISTS (SELECT COUNT(*) FROM WideCrossExists WHERE "
      "o.key = key HAVING COUNT(*) > 0);";
  const auto rows = RelationalRun(*rs_, sql);
  const std::string plan = RelationalExplain(*rs_, sql, /*analyze=*/true);

  EXPECT_EQ(rows.size(), 40000U);
  EXPECT_NE(plan.find("rbo:apply_decorrelate"), std::string::npos) << plan;
  EXPECT_NE(plan.find("SemiHashJoin"), std::string::npos) << plan;
  EXPECT_NE(plan.find("legacy_source_ms=0"), std::string::npos) << plan;
  EXPECT_NE(plan.find("spill_bytes="), std::string::npos) << plan;
  EXPECT_NE(plan.find("Pipeline:"), std::string::npos) << plan;
}

TEST_F(ExecutorTest, RelationalAggregateSumEmptyAndDouble) {
  // SUM over an empty (all-filtered) input yields NULL, not 0.
  const auto empty =
      RelationalRun(*rs_, "SELECT SUM(score) FROM SampleTable WHERE key = 99;");
  ASSERT_EQ(empty.size(), 1U);
  EXPECT_TRUE(empty[0][0].IsNull());

  // SUM over a DOUBLE column returns a double; over INT64 an integer.
  const auto doubles =
      RelationalRun(*rs_, "SELECT SUM(score) FROM SampleTable;");
  ASSERT_EQ(doubles.size(), 1U);
  EXPECT_NEAR(doubles[0][0].value.double_value, 22.44, 1e-9);

  const auto ints = RelationalRun(*rs_, "SELECT SUM(key) FROM SampleTable;");
  ASSERT_EQ(ints.size(), 1U);
  EXPECT_EQ(ints[0][0], Value(6));
}

TEST_F(ExecutorTest, RelationalExplainResultOnlyAndDerivedAlias) {
  const std::string result_only =
      RelationalExplain(*rs_, "SELECT INTERVAL 3 DAY;");

  EXPECT_NE(result_only.find("ValuesExecutor"), std::string::npos)
      << result_only;
  EXPECT_NE(result_only.find("Estimated rows: rows~1"), std::string::npos)
      << result_only;

  // LIMIT keeps the derived table from being flattened into its base scan.
  const std::string aliased = RelationalExplain(
      *rs_, "SELECT * FROM (SELECT * FROM SampleTable LIMIT 4) AS d;");

  // The 1-ref derived table `d` is flattened (no pass-through Rename or
  // SubqueryScan); derived-alias column references still resolve and the
  // result keeps the derived table's visible column names.
  EXPECT_EQ(aliased.find("SubqueryScan"), std::string::npos) << aliased;
  EXPECT_NE(aliased.find("AS key"), std::string::npos) << aliased;
  EXPECT_NE(aliased.find("AS score"), std::string::npos) << aliased;
  EXPECT_EQ(RelationalRun(*rs_,
                          "SELECT d.key, d.score FROM (SELECT * FROM "
                          "SampleTable) AS d WHERE d.key >= 0;")
                .size(),
            4U);
  EXPECT_EQ(
      RelationalRun(*rs_, "SELECT * FROM (SELECT * FROM SampleTable) AS d;")
          .size(),
      4U);
}

TEST_F(ExecutorTest, RelationalExplainWithClauseCteScan) {
  // After retiring legacy CTE pre-inlining, both references to the 2-use
  // table-backed CTE read a single producer via SharedCteScan.
  constexpr const char* kSql =
      "WITH w AS (SELECT key AS x FROM SampleTable) SELECT * FROM w AS a JOIN "
      "w AS b ON a.x = b.x ORDER BY a.x;";
  const auto rows = RelationalRun(*rs_, kSql);
  const std::string plan = RelationalExplain(*rs_, kSql);

  ASSERT_EQ(rows.size(), 4U);
  for (int64_t i = 0; i < 4; ++i) {
    EXPECT_EQ(rows[static_cast<size_t>(i)][0], Value(i));
    EXPECT_EQ(rows[static_cast<size_t>(i)][1], Value(i));
  }
  EXPECT_EQ(plan.find("CteOrMissingScan"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("ValuesExecutor"), std::string::npos) << plan;
  EXPECT_NE(plan.find("PartitionedHashJoin"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Rename: a"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Rename: b"), std::string::npos) << plan;
  const auto first_scan = plan.find("SharedCteScan");
  ASSERT_NE(first_scan, std::string::npos) << plan;
  const auto second_scan = plan.find("SharedCteScan", first_scan + 1);
  ASSERT_NE(second_scan, std::string::npos) << plan;
  EXPECT_EQ(plan.find("SharedCteScan", second_scan + 1), std::string::npos)
      << plan;
}

TEST_F(ExecutorTest, RelationalExplainNestedLoopUnknownRows) {
  constexpr const char* kSql =
      "SELECT * FROM (SELECT * FROM SampleTable) AS a JOIN SampleTable AS b "
      "ON a.key > b.key;";

  const std::string plan = RelationalExplain(*rs_, kSql);
  const std::string analyze = RelationalExplain(*rs_, kSql, /*analyze=*/true);
  const auto rows = RelationalRun(*rs_, kSql);

  // Unmeasured single-page SampleTable now receives a 1-row footprint hint, so
  // BatchNestedLoopJoin (1x1) beats BandJoin (which sorts both inputs).
  EXPECT_NE(plan.find("BatchNestedLoopJoin(block_size=1024, kind=0)"),
            std::string::npos)
      << plan;
  EXPECT_NE(plan.find("Rename: a"), std::string::npos) << plan;
  EXPECT_NE(analyze.find("legacy_source_ms=0"), std::string::npos) << analyze;
  EXPECT_EQ(rows.size(), 6U);
}

TEST_F(ExecutorTest, RelationalExplainMemoryLimitBranches) {
  const std::string sql =
      "SELECT * FROM SampleTable AS a JOIN SampleTable AS b ON a.key = b.key "
      "WHERE EXISTS (SELECT 1 FROM SampleTable);";
  const std::string plan = RelationalExplain(*rs_, sql);
  EXPECT_NE(plan.find("PartitionedHashJoin"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Planning Time:"), std::string::npos) << plan;
}

TEST_F(ExecutorTest, RelationalExplainSortLimitAnnotations) {
  // T2665: the Sort line must render the full ordering contract (key,
  // direction, NULLS placement), not just a count.  T2659: LIMIT ... WITH
  // TIES has to be distinguishable from a plain LIMIT.  T2658: the TopN
  // annotation must reflect the real work set (heap capacity
  // offset+limit; WITH TIES takes the full-sort route and no heap).
  // EXISTS keeps the query on the relational renderer.
  const std::string ties = RelationalExplain(
      *rs_,
      "SELECT name FROM SampleTable AS a WHERE EXISTS (SELECT 1 FROM "
      "SampleTable) ORDER BY name DESC NULLS LAST LIMIT 2 WITH TIES;");
  // Reverse Idx2 already supplies name DESC NULLS LAST, so TopN WITH TIES
  // elides the redundant BufferedSort.
  EXPECT_NE(ties.find("TopN (limit=2, offset=0, with ties)"), std::string::npos)
      << ties;
  EXPECT_NE(ties.find("IndexScan: Idx2"), std::string::npos) << ties;
  EXPECT_NE(ties.find("reverse"), std::string::npos) << ties;
  const std::string paged = RelationalExplain(
      *rs_,
      "SELECT name FROM SampleTable AS a WHERE EXISTS (SELECT 1 FROM "
      "SampleTable) ORDER BY key ASC NULLS LAST LIMIT 10 OFFSET 95;");
  EXPECT_NE(paged.find("TopN (limit=10, offset=95)"), std::string::npos)
      << paged;
}

TEST_F(ExecutorTest, RelationalInSubqueryMissingTableThrows) {
  ExpectMessageContains(RelationalThrow(*rs_,
                                        "SELECT key FROM SampleTable WHERE "
                                        "key IN (SELECT key FROM "
                                        "missing_table);"),
                        "table missing_table not found");
}

TEST_F(ExecutorTest, RelationalDateSubAndDateColumnArithmetic) {
  const auto sub =
      RelationalRun(*rs_, "SELECT DATE_SUB('2026-03-01', INTERVAL 2 DAY);");
  ASSERT_EQ(sub.size(), 1U);
  EXPECT_EQ(sub[0][0], Value("2026-02-27"));

  RelationalRun(*rs_, "CREATE TABLE RelDateArith (d DATE, v INT64);");
  RelationalRun(*rs_,
                "INSERT INTO RelDateArith VALUES (DATE '2026-01-01', 1);");
  const auto add = RelationalRun(
      *rs_, "SELECT DATE_ADD(d, INTERVAL 1 MONTH) FROM RelDateArith;");
  ASSERT_EQ(add.size(), 1U);
  EXPECT_EQ(add[0][0].AsString(), "2026-02-01");
}

TEST_F(ExecutorTest, RelationalWithClauseMaterializesCte) {
  // WITH queries are evaluated once and shared by copy (Relation::operator=)
  // every time a source references them.
  const auto single = RelationalRun(
      *rs_, "WITH w AS (SELECT key FROM SampleTable) SELECT * FROM w;");
  ASSERT_EQ(single.size(), 4U);

  const auto joined = RelationalRun(
      *rs_,
      "WITH w AS (SELECT key FROM SampleTable) SELECT a.key FROM w AS a "
      "JOIN w AS b ON a.key = b.key;");
  ASSERT_EQ(joined.size(), 4U);
}

TEST_F(ExecutorTest, RelationalStringKeyHybridHashJoinSpillsUnderBudget) {
  // A join on the VARCHAR column takes the string-key hybrid hash join path
  // (no integer fast path), spilling both build and probe sides.
  CreateWideTable(*rs_, "WideStrJoin", 400);
  ScopedQueryMemory memory(65536);
  // EXISTS marker: keeps this on the relational engine (see
  // RelationalHybridHashJoinSpillsUnderBudget).
  const auto rows = RelationalRun(
      *rs_,
      "SELECT a.key FROM WideStrJoin AS a JOIN WideStrJoin AS b ON "
      "a.name = b.name WHERE EXISTS (SELECT 1 FROM WideStrJoin);");
  ASSERT_EQ(rows.size(), 400U);
  const std::string plan = RelationalExplain(
      *rs_,
      "SELECT a.key FROM WideStrJoin AS a JOIN WideStrJoin AS b ON "
      "a.name = b.name WHERE EXISTS (SELECT 1 FROM WideStrJoin);",
      /*analyze=*/true);
  EXPECT_NE(plan.find("PartitionedHashJoin"), std::string::npos) << plan;
  EXPECT_NE(plan.find("OOC:"), std::string::npos) << plan;
  EXPECT_GE(StatsValue(plan, "spill_bytes="), 0) << plan;
}

TEST_F(ExecutorTest, RelationalStringKeyHybridLeftJoinSpillsUnderBudget) {
  // String-key LEFT JOIN: no right row matches b.key = 999, so the hybrid join
  // emits null-extended rows from both the resident and replayed partitions.
  // The EXISTS marker forces the relational engine (M6 routes plain LEFT
  // joins to the cost-based optimizer); it is semantically neutral.
  CreateWideTable(*rs_, "WideStrLeft", 400);
  ScopedQueryMemory memory(65536);
  const auto rows = RelationalRun(
      *rs_,
      "SELECT a.key FROM WideStrLeft AS a LEFT JOIN WideStrLeft AS b ON "
      "a.name = b.name AND b.key = 999 WHERE EXISTS (SELECT 1 FROM "
      "WideStrLeft);");
  ASSERT_EQ(rows.size(), 400U);
  const std::string plan = RelationalExplain(
      *rs_,
      "SELECT a.key FROM WideStrLeft AS a LEFT JOIN WideStrLeft AS b ON "
      "a.name = b.name AND b.key = 999 WHERE EXISTS (SELECT 1 FROM "
      "WideStrLeft);",
      /*analyze=*/true);
  EXPECT_NE(plan.find("LeftHashJoin"), std::string::npos) << plan;
  EXPECT_NE(plan.find("OOC:"), std::string::npos) << plan;
  EXPECT_GE(StatsValue(plan, "spill_bytes="), 0) << plan;
}

TEST_F(ExecutorTest, RelationalLikeWildcardBacktracking) {
  // '%' and '_' wildcards that require backtracking through the Like matcher
  // (relational.cpp Like), plus a mid-pattern '%' that is not a trailing match.
  const auto back = RelationalRun(
      *rs_, "SELECT key FROM SampleTable WHERE name LIKE 'h%o' ORDER BY key;");
  ASSERT_EQ(back.size(), 1U);
  EXPECT_EQ(back[0][0], Value(0));

  const auto suffix = RelationalRun(
      *rs_, "SELECT key FROM SampleTable WHERE name LIKE '%lo' ORDER BY key;");
  ASSERT_EQ(suffix.size(), 1U);
  EXPECT_EQ(suffix[0][0], Value(0));

  const auto single = RelationalRun(
      *rs_,
      "SELECT key FROM SampleTable WHERE name LIKE 'h_llo' ORDER BY key;");
  ASSERT_EQ(single.size(), 1U);
  EXPECT_EQ(single[0][0], Value(0));
}

TEST_F(ExecutorTest, RelationalNumericAndVarcharBinaryOperators) {
  // GROUP BY forces the relational evaluator (a plain SELECT would use the
  // plan-based executor and never touch relational.cpp's Binary()).
  const auto numeric = RelationalRun(
      *rs_,
      "SELECT key + 1, key - 1, key * 2, key / 2 FROM SampleTable GROUP "
      "BY key;");
  ASSERT_EQ(numeric.size(), 4U);
  std::unordered_set<int64_t> seen;
  seen.reserve(numeric.size());
  for (const Row& row : numeric) {
    seen.insert(row[0].value.int_value - 1);  // undo "key + 1"
    EXPECT_EQ(row[0].value.int_value, row[1].value.int_value + 2);
    EXPECT_EQ(row[2].value.int_value, (row[0].value.int_value - 1) * 2);
  }
  EXPECT_EQ(seen, std::unordered_set<int64_t>({0, 1, 2, 3}));

  // Double multiply inside a relational WHERE clause.
  const auto double_where = RelationalRun(
      *rs_, "SELECT key FROM SampleTable WHERE score * 2 > 4 GROUP BY key;");
  ASSERT_EQ(double_where.size(), 3U);

  // Non-numeric (VARCHAR) comparison operators in a relational filter.
  const auto below = RelationalRun(
      *rs_, "SELECT key FROM SampleTable WHERE name < 'm' GROUP BY key;");
  EXPECT_EQ(below.size(), 2U);
  const auto above_or_equal = RelationalRun(
      *rs_, "SELECT key FROM SampleTable WHERE name >= 'a' GROUP BY key;");
  EXPECT_EQ(above_or_equal.size(), 4U);
  const auto not_equals = RelationalRun(
      *rs_, "SELECT key FROM SampleTable WHERE name != 'hello' GROUP BY key;");
  EXPECT_EQ(not_equals.size(), 3U);
}

// ===== Sort executor spill-to-disk coverage =====
// Explicit NULLS LAST must place NULLs after VARCHAR/DOUBLE keys: the null
// sentinel byte must not collide with the memcomparable type tags.
// Same contract for DOUBLE keys: the old '\x02' null sentinel sorted before
// the '\x03' double type tag, flipping NULLS LAST into NULLS FIRST.
TEST_F(ExecutorTest, ProjectionCseEliminatesRepeatedBinaryExpression) {
  // CSE (Common Subexpression Elimination) should detect and factor out
  // repeated binary expressions (e.g. a.x + a.y used twice).
  std::vector<Row> rows;
  rows.reserve(100);
  for (int64_t i = 0; i < 100; ++i) {
    rows.emplace_back(std::vector<Value>{Value(i), Value(i * 10)});
  }
  const Schema schema(
      "cse", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto src = std::make_shared<ConstantExecutor>(std::move(rows));
  // Expression: x + y (appears twice)
  auto sum_expr = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kAdd, ColumnValueExp("y"));
  // Projection: [x + y, x + y]
  std::vector<NamedExpression> projections = {NamedExpression("s1", sum_expr),
                                              NamedExpression("s2", sum_expr)};
  Projection proj(std::move(projections), schema, std::move(src));

  // Verify CSE was detected
  EXPECT_GT(proj.CseUseCounts().size(), 0U);

  // Verify results
  Row got;
  size_t count = 0;
  while (proj.Next(&got, nullptr)) {
    EXPECT_EQ(got[0], got[1]);
    EXPECT_EQ(got[0], Value(static_cast<int64_t>(count * 11)));
    ++count;
  }
  EXPECT_EQ(count, 100U);
}

TEST_F(ExecutorTest, ProjectionCseHandlesSingleOccurrenceExpression) {
  // Expressions that appear only once should NOT be CSE'd.
  std::vector<Row> rows;
  rows.reserve(10);
  for (int64_t i = 0; i < 10; ++i) {
    rows.emplace_back(std::vector<Value>{Value(i)});
  }
  const Schema schema("no_cse", {Column("v", ValueType::kInt64)});
  auto src = std::make_shared<ConstantExecutor>(std::move(rows));
  // Projection: [v + 1, v + 2] - no shared subexpression
  std::vector<NamedExpression> projections = {
      NamedExpression(
          "a", BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kAdd,
                                   ConstantValueExp(Value(int64_t{1})))),
      NamedExpression(
          "b", BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kAdd,
                                   ConstantValueExp(Value(int64_t{2}))))};
  Projection proj(std::move(projections), schema, std::move(src));

  // No CSE should be detected
  EXPECT_EQ(proj.CseUseCounts().size(), 0U);

  // Results should still be correct
  Row got;
  size_t count = 0;
  while (proj.Next(&got, nullptr)) {
    EXPECT_EQ(got[0], Value(static_cast<int64_t>(count + 1)));
    EXPECT_EQ(got[1], Value(static_cast<int64_t>(count + 2)));
    ++count;
  }
  EXPECT_EQ(count, 10U);
}

TEST_F(ExecutorTest, PipelineLoweringKeyedMarkThreeValuedCorrelatedAndSpill) {
  const Schema lsc(
      "l", {Column("c", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("c", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto left = std::make_shared<ValuesPlan>(
      lsc, std::vector<Row>{
               Row({Value(int64_t{1}), Value(int64_t{10})}),
               Row({Value(int64_t{1}), Value(int64_t{99})}),
               Row({Value(int64_t{2}), Value(int64_t{99})}),
               Row({Value(int64_t{3}), Value(int64_t{10})}),
               Row({Value(int64_t{1}), Value()}),
               Row({Value(int64_t{2}), Value()}),
               Row({Value(int64_t{3}), Value()}),
           });
  auto right = std::make_shared<ValuesPlan>(
      rsc, std::vector<Row>{
               Row({Value(int64_t{1}), Value(int64_t{10})}),
               Row({Value(int64_t{1}), Value()}),
               Row({Value(int64_t{2}), Value(int64_t{20})}),
           });
  auto prod = std::make_shared<ProductPlan>(
      left, std::vector<ColumnName>{ColumnName("l", "c")}, right,
      std::vector<ColumnName>{ColumnName("r", "c")}, HashJoinMode::kInMemory,
      JoinKind::kMark);
  prod->SetMarkMetadata(ColumnName("l", "in_flag"), true);
  prod->SetJoinNotes({true},
                     BinaryExpressionExp(ColumnValueExp(ColumnName("l", "x")),
                                         BinaryOperation::kEquals,
                                         ColumnValueExp(ColumnName("r", "y"))));

  for (const bool force_spill : {false, true}) {
    SCOPED_TRACE(force_spill);
    TransactionContext ctx = rs_->BeginContext();
    auto& mb = ProcessMemoryBudget::Global();
    mb.SetTestAlwaysSpill(force_spill);
    auto exec_or = PipelineLowering::LowerToExecutor(prod, ctx);
    if (!exec_or.HasValue()) {
      mb.SetTestAlwaysSpill(false);
      FAIL() << ToString(exec_or.GetStatus());
    }
    std::ostringstream explain;
    exec_or.Value()->Dump(explain, 0);
    EXPECT_NE(explain.str().find("HashJoin"), std::string::npos)
        << explain.str();

    const auto rows = Drain(*exec_or.Value());
    mb.SetTestAlwaysSpill(false);
    ASSERT_EQ(rows.size(), 7U);
    std::vector<std::tuple<int64_t, int64_t, int64_t>> got;
    for (const Row& r : rows) {
      got.emplace_back(r[0].value.int_value,
                       r[1].IsNull() ? -1 : r[1].value.int_value,
                       r[2].IsNull() ? -1 : r[2].value.int_value);
    }
    std::ranges::sort(got);
    EXPECT_EQ(got, (std::vector<std::tuple<int64_t, int64_t, int64_t>>{
                       {1, -1, -1},
                       {1, 10, 1},
                       {1, 99, -1},
                       {2, -1, -1},
                       {2, 99, 0},
                       {3, -1, 0},
                       {3, 10, 0},
                   }));
    ASSERT_SUCCESS(ctx.Abort());
  }
}

TEST_F(ExecutorTest, PipelineLoweringKeyedMarkSinglePlainAndEmptyBuild) {
  const Schema lsc("l", {Column("x", ValueType::kInt64)});
  const Schema rsc("r", {Column("y", ValueType::kInt64)});
  auto left = std::make_shared<ValuesPlan>(
      lsc, std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                            Row({Value()})});
  auto right_empty = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  auto prod_empty = std::make_shared<ProductPlan>(
      left, std::vector<ColumnName>{ColumnName("l", "x")}, right_empty,
      std::vector<ColumnName>{ColumnName("r", "y")}, HashJoinMode::kInMemory,
      JoinKind::kMark);
  prod_empty->SetMarkMetadata(ColumnName("l", "in_flag"), true);

  TransactionContext ctx = rs_->BeginContext();
  auto exec_empty = PipelineLowering::LowerToExecutor(prod_empty, ctx);
  ASSERT_SUCCESS(exec_empty.GetStatus());
  const auto empty_rows = Drain(*exec_empty.Value());
  ASSERT_EQ(empty_rows.size(), 3U);
  for (const Row& r : empty_rows) {
    ASSERT_FALSE(r[1].IsNull());
    EXPECT_EQ(r[1], Value(int64_t{0}));
  }

  auto right_null = std::make_shared<ValuesPlan>(
      rsc, std::vector<Row>{Row({Value(int64_t{1})}), Row({Value()})});
  auto prod_null = std::make_shared<ProductPlan>(
      left, std::vector<ColumnName>{ColumnName("l", "x")}, right_null,
      std::vector<ColumnName>{ColumnName("r", "y")}, HashJoinMode::kInMemory,
      JoinKind::kMark);
  prod_null->SetMarkMetadata(ColumnName("l", "in_flag"), true);
  auto exec_null = PipelineLowering::LowerToExecutor(prod_null, ctx);
  ASSERT_SUCCESS(exec_null.GetStatus());
  const auto null_rows = Drain(*exec_null.Value());
  ASSERT_EQ(null_rows.size(), 3U);
  std::vector<std::pair<int64_t, int64_t>> got;
  for (const Row& r : null_rows) {
    got.emplace_back(r[0].IsNull() ? -1 : r[0].value.int_value,
                     r[1].IsNull() ? -1 : r[1].value.int_value);
  }
  std::ranges::sort(got);
  EXPECT_EQ(got, (std::vector<std::pair<int64_t, int64_t>>{
                     {-1, -1}, {1, 1}, {2, -1}}));
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ExecutorTest, PipelineLoweringKeyedSingleJoinZeroOneAndTwoMatches) {
  const Schema lsc("l", {Column("k", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto left_ok = std::make_shared<ValuesPlan>(
      lsc, std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                            Row({Value()})});
  auto right = std::make_shared<ValuesPlan>(
      rsc, std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                            Row({Value(int64_t{3}), Value(int64_t{30})}),
                            Row({Value(int64_t{3}), Value(int64_t{31})})});
  auto prod_ok = std::make_shared<ProductPlan>(
      left_ok, std::vector<ColumnName>{ColumnName("l", "k")}, right,
      std::vector<ColumnName>{ColumnName("r", "k")}, HashJoinMode::kInMemory,
      JoinKind::kSingle);

  TransactionContext ctx = rs_->BeginContext();
  auto exec_ok = PipelineLowering::LowerToExecutor(prod_ok, ctx);
  ASSERT_SUCCESS(exec_ok.GetStatus());
  std::ostringstream explain;
  exec_ok.Value()->Dump(explain, 0);
  EXPECT_NE(explain.str().find("HashJoin"), std::string::npos) << explain.str();
  const auto rows = Drain(*exec_ok.Value());
  ASSERT_EQ(rows.size(), 3U);
  std::vector<std::tuple<int64_t, int64_t, int64_t>> got;
  for (const Row& r : rows) {
    got.emplace_back(r[0].IsNull() ? -1 : r[0].value.int_value,
                     r[1].IsNull() ? -1 : r[1].value.int_value,
                     r[2].IsNull() ? -1 : r[2].value.int_value);
  }
  std::ranges::sort(got);
  EXPECT_EQ(got, (std::vector<std::tuple<int64_t, int64_t, int64_t>>{
                     {-1, -1, -1}, {1, 1, 10}, {2, -1, -1}}));

  auto left_dup = std::make_shared<ValuesPlan>(
      lsc, std::vector<Row>{Row({Value(int64_t{3})})});
  auto prod_dup = std::make_shared<ProductPlan>(
      left_dup, std::vector<ColumnName>{ColumnName("l", "k")}, right,
      std::vector<ColumnName>{ColumnName("r", "k")}, HashJoinMode::kInMemory,
      JoinKind::kSingle);
  auto exec_dup = PipelineLowering::LowerToExecutor(prod_dup, ctx);
  ASSERT_SUCCESS(exec_dup.GetStatus());
  Row sink;
  while (exec_dup.Value()->Next(&sink, nullptr)) {
  }
  EXPECT_NE(exec_dup.Value()->GetStatus(), Status::kSuccess);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ExecutorTest, PipelineLoweringEmptyKeyNullAwareAntiUsesLazyCross) {
  const Schema lsc("l", {Column("x", ValueType::kInt64)});
  const Schema rsc("r", {Column("y", ValueType::kInt64)});
  auto left = std::make_shared<ValuesPlan>(
      lsc, std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                            Row({Value()})});
  auto right_empty = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  auto right_vals = std::make_shared<ValuesPlan>(
      rsc,
      std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{3})})});
  auto right_null = std::make_shared<ValuesPlan>(
      rsc, std::vector<Row>{Row({Value(int64_t{1})}), Row({Value()})});
  const Expression pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "x")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("r", "y")));

  auto run = [&](const Plan& rplan) {
    auto prod = std::make_shared<ProductPlan>(
        left, std::vector<ColumnName>{}, rplan, std::vector<ColumnName>{},
        HashJoinMode::kInMemory, JoinKind::kNullAwareAnti);
    prod->SetJoinNotes({}, pred);
    TransactionContext ctx = rs_->BeginContext();
    auto exec_or = PipelineLowering::LowerToExecutor(prod, ctx);
    EXPECT_EQ(exec_or.GetStatus(), Status::kSuccess);
    const auto rows =
        exec_or.HasValue() ? Drain(*exec_or.Value()) : std::vector<Row>{};
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
    return rows;
  };

  EXPECT_EQ(run(right_empty).size(), 3U);
  const auto kept = run(right_vals);
  ASSERT_EQ(kept.size(), 1U);
  EXPECT_EQ(kept[0][0], Value(int64_t{2}));
  EXPECT_TRUE(run(right_null).empty());
}

TEST_F(ExecutorTest, PipelineLoweringMixedMarkNullAwareFallsBackToLazyCross) {
  const Schema lsc(
      "l", {Column("c", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("c", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto left = std::make_shared<ValuesPlan>(
      lsc, std::vector<Row>{
               Row({Value(int64_t{1}), Value(int64_t{10})}),
               Row({Value(int64_t{1}), Value(int64_t{99})}),
               Row({Value(int64_t{2}), Value(int64_t{99})}),
           });
  auto right = std::make_shared<ValuesPlan>(
      rsc, std::vector<Row>{
               Row({Value(int64_t{1}), Value(int64_t{10})}),
               Row({Value(int64_t{1}), Value()}),
               Row({Value(int64_t{2}), Value(int64_t{20})}),
           });
  auto prod = std::make_shared<ProductPlan>(
      left, std::vector<ColumnName>{ColumnName("l", "c"), ColumnName("l", "x")},
      right,
      std::vector<ColumnName>{ColumnName("r", "c"), ColumnName("r", "y")},
      HashJoinMode::kInMemory, JoinKind::kMark);
  prod->SetMarkMetadata(ColumnName("l", "in_flag"), true);
  prod->SetJoinNotes({true, false}, nullptr);

  TransactionContext ctx = rs_->BeginContext();
  auto exec_or = PipelineLowering::LowerToExecutor(prod, ctx);
  ASSERT_SUCCESS(exec_or.GetStatus());
  const auto rows = Drain(*exec_or.Value());
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][2], Value(int64_t{1}));
  EXPECT_TRUE(rows[1][2].IsNull());
  EXPECT_EQ(rows[2][2], Value(int64_t{0}));
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ExecutorTest, PipelineLoweringPopulatesCallResultShape) {
  auto make_stmt = []() {
    return std::make_shared<SelectStatement>(
        std::vector<NamedExpression>{
            NamedExpression("one", ConstantValueExp(Value(int64_t{1})))},
        std::vector<std::string>{}, Expression{});
  };
  const auto exists_stmt = make_stmt();
  const auto scalar_stmt = make_stmt();
  const auto in_stmt = make_stmt();
  const auto array_stmt = make_stmt();
  const auto conflict_stmt = make_stmt();

  auto array_qe = std::make_shared<QueryExpression>(
      array_stmt, Expression{}, /*exists=*/false, /*negated=*/false);
  array_qe->SetArrayResult(true);

  const Schema base_sc("base", {Column("x", ValueType::kInt64)});
  auto src = std::make_shared<ValuesPlan>(
      base_sc, std::vector<Row>{Row({Value(int64_t{1})})});
  auto proj = std::make_shared<ProjectionPlan>(
      src,
      std::vector<NamedExpression>{
          NamedExpression(
              "ex", QueryExpressionExp(exists_stmt, nullptr, true, false)),
          NamedExpression(
              "sc", QueryExpressionExp(scalar_stmt, nullptr, false, false)),
          NamedExpression("in_",
                          QueryExpressionExp(in_stmt, ColumnValueExp("base.x"),
                                             false, false)),
          NamedExpression("arr", array_qe),
          NamedExpression(
              "c1", QueryExpressionExp(conflict_stmt, nullptr, true, false)),
          NamedExpression(
              "c2", QueryExpressionExp(conflict_stmt, nullptr, false, false)),
      });

  const auto sub_plan = std::make_shared<ValuesPlan>(
      Schema("sub", {Column("one", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(int64_t{1})})});
  TransactionContext ctx = rs_->BeginContext();
  PipelineLoweringOptions opts;
  opts.subquery_executor.bind =
      [&](TransactionContext& t, const SelectStatement&, const HighRegion&,
          const Schema&,
          HighRegionScope&) -> StatusOr<std::shared_ptr<HighProgram>> {
    HighQuery bound = PipelineLowering::Bind(sub_plan, t);
    return std::make_shared<HighProgram>(std::move(bound.program));
  };

  auto graph_or = PipelineLowering::Lower(proj, ctx, opts);
  ASSERT_SUCCESS(graph_or.GetStatus());
  const auto& calls = graph_or.Value().subquery_executor.calls;
  ASSERT_NE(calls, nullptr);
  ASSERT_NE(calls->Find(*exists_stmt), nullptr);
  ASSERT_NE(calls->Find(*scalar_stmt), nullptr);
  ASSERT_NE(calls->Find(*in_stmt), nullptr);
  ASSERT_NE(calls->Find(*array_stmt), nullptr);
  ASSERT_NE(calls->Find(*conflict_stmt), nullptr);
  EXPECT_EQ(calls->Find(*exists_stmt)->binding->result_shape,
            PipelineCall::ResultShape::kExists);
  EXPECT_EQ(calls->Find(*scalar_stmt)->binding->result_shape,
            PipelineCall::ResultShape::kSingle);
  EXPECT_EQ(calls->Find(*in_stmt)->binding->result_shape,
            PipelineCall::ResultShape::kAll);
  EXPECT_EQ(calls->Find(*array_stmt)->binding->result_shape,
            PipelineCall::ResultShape::kAll);
  EXPECT_EQ(calls->Find(*conflict_stmt)->binding->result_shape,
            PipelineCall::ResultShape::kAll);
  ASSERT_SUCCESS(ctx.Abort());
}

}  // namespace tinylamb
