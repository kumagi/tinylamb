/**
 * Copyright 2026 KUMAZAKI Hiroki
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

#include <algorithm>
#include <cstddef>
#include <limits>

#include "common/memory_budget.hpp"
#include "common/test_util.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/relational_regression_test.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {
namespace {
TEST_F(RelationalRegressionTest, LeadingParenthesizedJoinKeepsItsFirstSource) {
  const auto rows = RelationalRun(*rs_, R"sql(
    SELECT s.k FROM (SmallKeys s JOIN KeyTable k ON s.k=k.k)
    JOIN SmallKeys t ON t.k=k.k ORDER BY s.k
  )sql",
                                  true);

  EXPECT_EQ(rows, (std::vector<Row>{Row({Value(1)}), Row({Value(2)}),
                                    Row({Value(3)}), Row({Value(4)})}));
}

TEST_F(RelationalRegressionTest, UnionPushdownSkipsDifferentProjectionWidths) {
  const auto rows = RelationalRun(*rs_, R"sql(
    SELECT d.k, d.v FROM (SELECT k,v FROM AggTable UNION ALL SELECT * FROM AggTable) d WHERE d.k=1
  )sql",
                                  true);

  EXPECT_EQ(rows, std::vector<Row>(40, Row({Value(1), Value(1)})));
}

TEST_F(RelationalRegressionTest,
       FoldedHavingUnionDoesNotReuseSiblingKeyFilters) {
  const auto rows = RelationalRun(*rs_, R"sql(
    WITH cutoff AS (SELECT 0 AS n)
    SELECT k, SUM(n) AS total FROM (
      SELECT a.k, COUNT(*) AS n
      FROM AggTable a, KeyTable d, SmallKeys i
      WHERE a.k = d.k AND a.k = i.k AND d.k < 3
      GROUP BY a.k HAVING COUNT(*) > (SELECT n FROM cutoff)
      UNION ALL
      SELECT a.k, COUNT(*) AS n
      FROM AggTable a, KeyTable d, SmallKeys i
      WHERE a.k = d.k AND a.k = i.k AND d.k >= 3
      GROUP BY a.k HAVING COUNT(*) > (SELECT n FROM cutoff)
      UNION ALL
      SELECT a.k, COUNT(*) AS n
      FROM AggTable a, KeyTable d, SmallKeys i
      WHERE a.k = d.k AND a.k = i.k
      GROUP BY a.k HAVING COUNT(*) > (SELECT n FROM cutoff)
    ) u GROUP BY ROLLUP(k) ORDER BY k NULLS LAST
  )sql");
  ASSERT_EQ(rows.size(), 5);
  for (int64_t k = 1; k <= 4; ++k) {
    EXPECT_EQ(rows[static_cast<size_t>(k - 1)], Row({Value(k), Value(40)}));
  }
  EXPECT_EQ(rows[4], Row({Value(), Value(160)}));
}

TEST_F(RelationalRegressionTest, CorrelatedDisjunctKeysKeepResidualAndNulls) {
  RelationalRun(*rs_, "CREATE TABLE OrKeys (k INT64, v INT64)");
  RelationalRun(*rs_,
                "INSERT INTO OrKeys VALUES (1,1),(1,2),(1,9),(2,2),(NULL,1)");
  const std::string sql =
      "SELECT d.k, (SELECT COUNT(*) FROM OrKeys a WHERE "
      "(a.k=d.k AND a.v=1) OR (d.k=a.k AND a.v=2)) AS n "
      "FROM (SELECT 1 AS k UNION ALL SELECT 2 UNION ALL SELECT NULL "
      "UNION ALL SELECT 3) d ORDER BY d.k NULLS LAST";
  EXPECT_EQ(
      RelationalRun(*rs_, sql),
      std::vector<Row>({Row({Value(1), Value(2)}), Row({Value(2), Value(1)}),
                        Row({Value(3), Value(0)}), Row({Value(), Value(0)})}));
  const auto profile = ExplainAnalyze(*rs_, sql);
  // FROM-less UNION ALL now lowers via kDummyScan so the correlated scalar
  // subquery decorrelates cleanly into the pipeline without SCALAR_SUBQUERY.
  EXPECT_EQ(profile.find("SCALAR_SUBQUERY(...)"), std::string::npos) << profile;
  EXPECT_NE(profile.find("Pipeline:"), std::string::npos) << profile;
  EXPECT_EQ(RelationalRun(
                *rs_,
                "SELECT (SELECT COUNT(*) FROM OrKeys a WHERE "
                "(a.k=d.k AND a.v=1) OR a.v=2) FROM SmallKeys d ORDER BY d.k"),
            std::vector<Row>({Row({Value(3)}), Row({Value(2)}), Row({Value(2)}),
                              Row({Value(2)})}));
}

TEST_F(RelationalRegressionTest, CorrelatedStringDisjunctUsesIndexedAggregate) {
  RelationalRun(*rs_, "CREATE TABLE OrStrings (k STRING, v INT64)");
  RelationalRun(
      *rs_,
      "INSERT INTO OrStrings VALUES ('a',1),('a',2),('a',9),('A',2),(NULL,1)");
  const std::string sql =
      "SELECT d.k,(SELECT COUNT(*) FROM OrStrings a WHERE "
      "(a.k=d.k AND a.v=1) OR (a.k=d.k AND a.v=2)) FROM "
      "(SELECT 'a' AS k UNION ALL SELECT 'A' UNION ALL SELECT 'missing' "
      "UNION ALL SELECT NULL) d ORDER BY d.k NULLS LAST";
  EXPECT_EQ(RelationalRun(*rs_, sql),
            std::vector<Row>(
                {Row({Value("A"), Value(1)}), Row({Value("a"), Value(2)}),
                 Row({Value("missing"), Value(0)}), Row({Value(), Value(0)})}));
  const auto profile = ExplainAnalyze(*rs_, sql, /*force_relational=*/true);
  // FROM-less UNION ALL now lowers via kDummyScan so the correlated scalar
  // subquery decorrelates cleanly into the pipeline without SCALAR_SUBQUERY.
  EXPECT_EQ(profile.find("SCALAR_SUBQUERY(...)"), std::string::npos) << profile;
  EXPECT_NE(profile.find("Pipeline:"), std::string::npos) << profile;
}

TEST_F(RelationalRegressionTest,
       CorrelatedAliasRetainsResidualColumnsBeyondSharedProjection) {
  RelationalRun(*rs_, "CREATE TABLE AliasExists (k INT64, v INT64)");
  RelationalRun(*rs_,
                "INSERT INTO AliasExists VALUES "
                "(1,1),(1,2),(1,NULL),(2,4),(2,4),(3,NULL),(NULL,9)");
  // Both outer a (referenced by a.v <> b.v) and inner b need {k, v}, so the
  // cache key includes both columns (14 values decoded for 7 rows) and reuses
  // that full projection rather than discarding v.
  const std::string sql =
      "SELECT k FROM AliasExists a WHERE EXISTS "
      "(SELECT * FROM AliasExists b WHERE a.k=b.k AND a.v<>b.v) ORDER BY k";
  EXPECT_EQ(RelationalRun(*rs_, sql),
            std::vector<Row>({Row({Value(1)}), Row({Value(1)})}));
  const auto profile = ExplainAnalyze(*rs_, sql, /*force_relational=*/true);
  EXPECT_NE(profile.find("SemiHashJoin residual: a.v != b.v"),
            std::string::npos)
      << profile;
  EXPECT_NE(profile.find("Rename: AliasExists AS b"), std::string::npos)
      << profile;
  EXPECT_NE(profile.find("rbo:apply_decorrelate"), std::string::npos)
      << profile;
  EXPECT_NE(profile.find("legacy_source_ms=0"), std::string::npos) << profile;
  EXPECT_NE(profile.find("Stage 0 (HashBuild): FullScan: AliasExists"),
            std::string::npos)
      << profile;
  EXPECT_NE(profile.find("Actual Rows: 2"), std::string::npos) << profile;

  // When outer a only needs k while inner b needs v, Cascades decorrelates to
  // SemiHashJoin and projects only a.k on the outer branch while filtering b.v
  // on the inner branch.
  const std::string asymmetric_sql =
      "SELECT k FROM AliasExists a WHERE EXISTS "
      "(SELECT * FROM AliasExists b WHERE a.k=b.k AND b.v<>1) ORDER BY k";
  EXPECT_EQ(RelationalRun(*rs_, asymmetric_sql),
            std::vector<Row>({Row({Value(1)}), Row({Value(1)}), Row({Value(1)}),
                              Row({Value(2)}), Row({Value(2)})}));
  const auto asymmetric_profile = ExplainAnalyze(*rs_, asymmetric_sql);
  EXPECT_NE(asymmetric_profile.find("SemiHashJoin"), std::string::npos)
      << asymmetric_profile;
}

TEST_F(RelationalRegressionTest, DerivedStarKeepsBaseScanProjectionNarrow) {
  RelationalRun(*rs_,
                "CREATE TABLE NarrowScan (k INT64, v INT64, spare STRING)");
  RelationalRun(*rs_, "INSERT INTO NarrowScan VALUES (1,3,'a'),(2,5,'b')");
  const std::string sql =
      "SELECT * FROM (SELECT COUNT(v) AS n FROM NarrowScan WHERE k = 1) a, "
      "(SELECT SUM(v) AS total FROM NarrowScan WHERE k = 2) b";
  EXPECT_EQ(RelationalRun(*rs_, sql),
            std::vector<Row>({Row({Value(1), Value(5)})}));
  const std::string profile =
      ExplainAnalyze(*rs_, sql, /*force_relational=*/true);
  // Both scans decode only k and v (2 of 3 columns) and leave spare unread.
  EXPECT_NE(profile.find("FullScan: NarrowScan columns=2/3"), std::string::npos)
      << profile;
  EXPECT_NE(profile.find("Pipeline:"), std::string::npos) << profile;
}

TEST_F(RelationalRegressionTest, CorrelatedExistsStarPrunesUnusedJoinPayload) {
  RelationalRun(*rs_,
                "CREATE TABLE WideExists(k INT64, flag INT64, payload STRING)");
  RelationalRun(*rs_,
                "INSERT INTO WideExists VALUES "
                "(1,2,'a'),(1,NULL,'b'),(2,3,'c'),(3,1,'d')");
  const std::string sql = R"sql(
    SELECT d.k FROM SmallKeys d WHERE EXISTS (
      SELECT * FROM WideExists f,KeyTable b
      WHERE f.k=d.k AND f.flag=b.k AND b.k>=2) ORDER BY d.k
  )sql";
  EXPECT_EQ(RelationalRun(*rs_, sql),
            std::vector<Row>({Row({Value(1)}), Row({Value(2)})}));
  const auto profile = ExplainAnalyze(*rs_, sql, /*force_relational=*/true);
  EXPECT_NE(profile.find("SemiHashJoin"), std::string::npos) << profile;
  EXPECT_NE(profile.find("FullScan: WideExists columns=2/3"), std::string::npos)
      << profile;
  // A row-valued dependency in the residual must still keep its payload.
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT d.k FROM SmallKeys d WHERE EXISTS (
      SELECT * FROM WideExists f,KeyTable b WHERE f.k=d.k AND f.flag=b.k
      AND f.payload='c') ORDER BY d.k
  )sql"),
            std::vector<Row>({Row({Value(2)})}));
}

TEST_F(RelationalRegressionTest, SingleUseCteFiltersCrossLeftJoinTowardBuild) {
  const std::string sql = R"sql(
    WITH a AS (SELECT k AS ak, SUM(v) AS av FROM AggTable GROUP BY k),
         b AS (SELECT k AS bk, SUM(v) AS bv FROM AggTable GROUP BY k),
         c AS (SELECT k AS ck, SUM(v) AS cv FROM AggTable WHERE k <> 2 GROUP BY k)
    SELECT ak, av, bv, cv FROM a LEFT JOIN b ON ak=bk LEFT JOIN c ON bk=ck
    WHERE ak=2
  )sql";
  EXPECT_EQ(RelationalRun(*rs_, sql),
            std::vector<Row>({Row({Value(2), Value(20), Value(20), Value()})}));
  const auto profile = ExplainAnalyze(*rs_, sql, /*force_relational=*/true);

  EXPECT_NE(profile.find("Aggregate"), std::string::npos) << profile;
  EXPECT_NE(profile.find("legacy_source_ms=0"), std::string::npos) << profile;
  // `a` and `b` have identical bodies, so implicit CSE shares one aggregate
  // (computed once). `ak = 2` crosses the LEFT JOIN toward the build side, so
  // the shared producer is filtered to `k = 2`: it reads only the 20 matching
  // rows of AggTable's 200.
  EXPECT_NE(profile.find("SharedCteScan"), std::string::npos) << profile;
  EXPECT_NE(profile.find("SharedCteMaterialize"), std::string::npos) << profile;
  EXPECT_NE(profile.find("Stage 1 (SharedCteMaterialize)"), std::string::npos)
      << profile;
  EXPECT_NE(profile.find("stage_io[1]{ rows=20 }"), std::string::npos)
      << profile;
  // A nullable-side ON condition must not restrict the preserved input.
  EXPECT_EQ(
      RelationalRun(*rs_, R"sql(
    WITH a AS (SELECT k AS ak, SUM(v) AS av FROM AggTable GROUP BY k),
         b AS (SELECT k AS bk FROM AggTable WHERE k=1 GROUP BY k)
    SELECT ak, bk FROM a LEFT JOIN b ON ak=bk WHERE ak>=1 AND ak<=2 ORDER BY ak
  )sql"),
      std::vector<Row>({Row({Value(1), Value(1)}), Row({Value(2), Value()})}));
}

TEST_F(RelationalRegressionTest,
       StringColumnFiltersCompareTimestampShapedTextByByteOrder) {
  auto context = rs_->BeginContext();
  using namespace relational_detail;
  Relation source;
  source.schema = Schema("f", {Column("a", ValueType::kVarChar),
                               Column("b", ValueType::kVarChar)});
  const std::vector<Row> rows{
      Row({Value("2021-01-01 00:00:00.0+00:00"),
           Value("2021-01-01T00:00:00Z")}),
      Row({Value("2021-01-01T01:00:00+02:00"), Value("2021-01-01T00:00:00Z")}),
      Row({Value("plain"), Value("plain")}), Row({Value("plain"), Value()})};
  source.rows = rows;

  for (const BinaryOperation op :
       {BinaryOperation::kEquals, BinaryOperation::kLessThan}) {
    const auto filter = CompileScanFilter(
        {BinaryExpressionExp(ColumnValueExp(ColumnName("a")), op,
                             ColumnValueExp(ColumnName("b")))},
        source.schema);
    ASSERT_EQ(filter.simple.size(), 1U);
    ASSERT_TRUE(filter.simple[0].column_payload);
    // VARCHAR compares strictly in byte order (' ' < 'T' in rows[0],
    // '1' > '0' in rows[1]); instant semantics live on native kTimestamp.
    const std::vector<Row> expected = op == BinaryOperation::kEquals
                                          ? std::vector<Row>{rows[2]}
                                          : std::vector<Row>{rows[0]};
    std::vector<Row> matched;
    for (const Row& row : rows) {
      if (MatchScanFilter(row, source.schema, filter, nullptr, context, {})) {
        matched.push_back(row);
      }
    }
    EXPECT_EQ(matched, expected);
  }
}

TEST_F(RelationalRegressionTest, WithTiesStreamsSpilledPeerGroup) {
  auto& budget = QueryMemoryBudget::Global();
  struct RestoreBudget {  // NOLINT(cppcoreguidelines-special-member-functions):
                          // scope-owned cleanup.
    size_t limit;
    ~RestoreBudget() { QueryMemoryBudget::Global().ResetForTest(limit); }
  } restore{budget.Limit()};
  budget.ResetForTest(static_cast<size_t>(64 * 1024));

  relational_detail::Relation input;
  input.schema = Schema("sorted", {Column("k", ValueType::kInt64),
                                   Column("id", ValueType::kInt64),
                                   Column("payload", ValueType::kVarChar)});
  input.EnsureSpill();
  for (int64_t id = 0; id < 2048; ++id) {
    const int64_t key = id == 0 ? 0 : id < 514 ? 1 : 2;
    input.AddRow(Row({Value(key), Value(id), Value(std::string(256, 'x'))}));
  }
  ASSERT_SUCCESS(input.FinishSpill());
  ASSERT_TRUE(input.HasSpill());
  size_t visited = 0;
  ASSERT_SUCCESS(input.ForEachRowBounded(
      input.TotalRows(), [&](const Row&) { return ++visited < 3; }));
  EXPECT_EQ(visited, 3U);

  SelectStatement stmt;
  stmt.SetOrderBy({{ConstantValueExp(Value(1)), true, std::nullopt}});
  stmt.SetOffset(2);
  stmt.SetLimit(3);
  stmt.SetWithTies(true);
  auto result = relational_detail::LimitedRows(stmt, std::move(input));
  ASSERT_TRUE(result.HasValue());
  EXPECT_TRUE(result.Value().HasSpill());
  int64_t expected_id = 2;
  ASSERT_SUCCESS(result.Value().ForEachRow([&](const Row& row) {
    EXPECT_EQ(row[0], Value(1));
    EXPECT_EQ(row[1], Value(expected_id++));
  }));
  EXPECT_EQ(expected_id, 514);

  // The direct LimitedRows call above pre-spills the input Relation, so it
  // never runs the ExternalKeyedSorter that the SQL route constructs with
  // top1_with_ties=true. Cover that path too: a low budget makes the sorter
  // spill while it adds rows, and every peer of the top row must survive.
  RelationalRun(*rs_,
                "CREATE TABLE TieSpill (k INT64, id INT64, payload STRING)");
  {
    auto ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("TieSpill"));
    for (int64_t id = 0; id < 1024; ++id) {
      ASSERT_SUCCESS(table
                         ->Insert(ctx.txn_, Row({Value(1), Value(id),
                                                 Value(std::string(256, 'x'))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const auto tied = RelationalRun(
      *rs_, "SELECT k, id FROM TieSpill ORDER BY k LIMIT 1 WITH TIES",
      /*force_relational=*/true);
  ASSERT_EQ(tied.size(), 1024U);
}

TEST_F(RelationalRegressionTest, BoundedTraversalEarlyExitLeavesTailWritable) {
  auto& budget = QueryMemoryBudget::Global();
  struct RestoreBudget {  // NOLINT(cppcoreguidelines-special-member-functions):
                          // scope-owned cleanup.
    size_t limit;
    ~RestoreBudget() { QueryMemoryBudget::Global().ResetForTest(limit); }
  } restore{budget.Limit()};
  budget.ResetForTest(static_cast<size_t>(64 * 1024));

  relational_detail::Relation input;
  input.schema = Schema("s", {Column("k", ValueType::kInt64),
                              Column("payload", ValueType::kVarChar)});
  for (int64_t i = 0; i < 64; ++i) {
    input.AddRow(Row({Value(i), Value(std::string(256, 'x'))}));
  }
  // Move the resident rows into a finished spill and leave a fresh open tail.
  input.EnsureSpill();
  ASSERT_TRUE(input.HasSpill());
  ASSERT_SUCCESS(input.GetStatus());
  const size_t before = input.TotalRows();

  // The first spill alone fills max_rows, so the tail is never read. A bounded
  // traversal must not finalize it on the way out.
  size_t visited = 0;
  ASSERT_SUCCESS(input.ForEachRowBounded(3, [&](const Row&) { ++visited; }));
  EXPECT_EQ(visited, 3U);

  // A later append still goes into the open tail instead of latching
  // "Append after FinishWriting".
  input.AddRow(Row({Value(999), Value(std::string(256, 'y'))}));
  EXPECT_SUCCESS(input.GetStatus());
  EXPECT_EQ(input.TotalRows(), before + 1);
  // A correct row count alone cannot tell an appended tail row from a row
  // written into a fresh generation (or from a reordered/overwritten one).
  std::vector<int64_t> keys;
  keys.reserve(before + 1);
  ASSERT_SUCCESS(input.ForEachRow(
      [&](const Row& row) { keys.push_back(row[0].value.int_value); }));
  ASSERT_EQ(keys.size(), before + 1);
  for (size_t i = 0; i < before; ++i) {
    EXPECT_EQ(keys[i], static_cast<int64_t>(i));
  }
  EXPECT_EQ(keys.back(), 999);
}

TEST_F(RelationalRegressionTest, SingleUseCteResolvesQualifiedGroupingKeys) {
  const std::string sql = R"sql(
    WITH a AS (SELECT x.k AS ak,SUM(x.v) AS av FROM AggTable x GROUP BY k),
         b AS (SELECT y.k AS bk,SUM(y.v) AS bv FROM AggTable y GROUP BY k)
    SELECT ak,av,bv FROM a LEFT JOIN b ON ak=bk WHERE ak=2
  )sql";
  EXPECT_EQ(RelationalRun(*rs_, sql),
            std::vector<Row>({Row({Value(2), Value(20), Value(20)})}));
  const auto profile = ExplainAnalyze(*rs_, sql, /*force_relational=*/true);

  EXPECT_NE(profile.find("Aggregate"), std::string::npos) << profile;
  EXPECT_NE(profile.find("legacy_source_ms=0"), std::string::npos) << profile;
  // `a` and `b` share one implicit-CSE aggregate whose producer is filtered to
  // `k = 2` (20 of AggTable's 200 rows), resolving the qualified grouping keys
  // `x.k` / `y.k` through the shared consumers.
  EXPECT_NE(profile.find("SharedCteScan"), std::string::npos) << profile;
  EXPECT_NE(profile.find("stage_io[0]{ rows=20 }"), std::string::npos)
      << profile;
}

TEST_F(RelationalRegressionTest, CtePushdownPreservesSharedUsesAndBoundaries) {
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    WITH a AS (SELECT k AS ak, SUM(v) AS av FROM AggTable GROUP BY k)
    SELECT x.ak,y.ak FROM a x, a y WHERE x.ak=2 AND y.ak=3
  )sql"),
            std::vector<Row>({Row({Value(2), Value(3)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    WITH a AS (SELECT k AS ak FROM AggTable ORDER BY k LIMIT 1)
    SELECT ak FROM a WHERE ak=2
  )sql"),
            std::vector<Row>());
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    WITH a AS (SELECT k AS ak, SUM(v) AS av FROM AggTable GROUP BY k),
         b AS (SELECT SUM(av) AS total FROM a)
    SELECT ak,total FROM a,b WHERE ak=2
  )sql"),
            std::vector<Row>({Row({Value(2), Value(200)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    WITH a AS (SELECT k AS ak, ROW_NUMBER() OVER (ORDER BY k) AS n FROM SmallKeys)
    SELECT n FROM a WHERE ak=3
  )sql"),
            std::vector<Row>({Row({Value(3)})}));
}

TEST_F(RelationalRegressionTest, UnionJoinBoundsPreserveDuplicatesAndNulls) {
  RelationalRun(*rs_, "CREATE TABLE UnionDim (dk INT64, flag INT64)");
  RelationalRun(*rs_, "INSERT INTO UnionDim VALUES (2,1),(2,1),(NULL,1),(3,0)");
  RelationalRun(*rs_, "ANALYZE UnionDim");
  const std::string prefix = R"sql(
    SELECT SUM(u.v) FROM (
      SELECT k AS key, v FROM AggTable
      UNION ALL SELECT k AS other, 10 AS value FROM KeyTable
    ) u, UnionDim d WHERE u.key=d.dk AND d.flag=
  )sql";
  EXPECT_EQ(RelationalRun(*rs_, prefix + "1"),
            std::vector<Row>({Row({Value(60)})}));
  EXPECT_EQ(RelationalRun(*rs_, prefix + "99"),
            std::vector<Row>({Row({Value()})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT COUNT(*) FROM (
      SELECT k AS key, v FROM AggTable
      UNION ALL SELECT k AS other, 10 AS value FROM KeyTable
    ) u LEFT JOIN UnionDim d ON u.key=d.dk AND d.flag=1 WHERE u.key=9
  )sql"),
            std::vector<Row>({Row({Value(21)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT SUM(u.v) FROM (
      (SELECT k AS key,v FROM AggTable ORDER BY k LIMIT 1)
      UNION ALL SELECT k AS other,10 AS value FROM KeyTable
    ) u, UnionDim d WHERE u.key=d.dk AND d.flag=1
  )sql"),
            std::vector<Row>({Row({Value(20)})}));
  const std::string union_body =
      "(SELECT k AS key,v FROM AggTable UNION ALL "
      "SELECT k AS other,10 AS value FROM KeyTable) named";
  for (const auto& [modifier, expected] :
       std::vector<std::pair<std::string, Value>>{
           {"", Value(60)},
           {" WHERE key>5", Value()},
           {" ORDER BY key LIMIT 1", Value()}}) {
    std::string query = "SELECT SUM(u.v) FROM (SELECT key,v FROM ";
    query += union_body;
    query += modifier;
    query += ") u,UnionDim d WHERE u.key=d.dk AND d.flag=1";
    EXPECT_EQ(RelationalRun(*rs_, query), std::vector<Row>({Row({expected})}));
  }
  EXPECT_EQ(
      RelationalRun(*rs_, "SELECT SUM(u.v) FROM (SELECT DISTINCT key,v FROM " +
                              union_body +
                              ") u,UnionDim d WHERE u.key=d.dk AND d.flag=1"),
      std::vector<Row>({Row({Value(22)})}));
}

TEST_F(RelationalRegressionTest, RollupUnionNormalizesAllComputedNumericTerms) {
  RelationalRun(*rs_, "CREATE TABLE RollupNumeric (a INT64,b INT64,v DOUBLE)");
  RelationalRun(
      *rs_, "INSERT INTO RollupNumeric VALUES (1,1,NULL),(2,1,1.5),(2,2,2.5)");
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT a,b,SUM(COALESCE(v,0)) AS n FROM RollupNumeric
    GROUP BY ROLLUP(a,b) ORDER BY a NULLS LAST,b NULLS LAST
  )sql"),
            std::vector<Row>({Row({Value(1), Value(1), Value(0.0)}),
                              Row({Value(1), Value(), Value(0.0)}),
                              Row({Value(2), Value(1), Value(1.5)}),
                              Row({Value(2), Value(2), Value(2.5)}),
                              Row({Value(2), Value(), Value(4.0)}),
                              Row({Value(), Value(), Value(4.0)})}));
}

TEST_F(RelationalRegressionTest, SharedGroupedCteKeepsEveryConsumerDomain) {
  const std::string sql = R"sql(
    WITH c AS (
      SELECT k AS key, SUM(v) AS n FROM AggTable GROUP BY k
      UNION ALL SELECT k AS other, SUM(v) AS n FROM AggTable GROUP BY k
    )
    SELECT SUM(a.n+b.n) FROM c a, c b WHERE a.key=1 AND b.key=1+1
  )sql";
  EXPECT_EQ(RelationalRun(*rs_, sql), std::vector<Row>({Row({Value(160)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    WITH c AS (SELECT k AS key, SUM(v) AS n FROM AggTable GROUP BY k)
    SELECT SUM(a.n+b.n) FROM c a, c b WHERE a.key=1
  )sql"),
            std::vector<Row>({Row({Value(400)})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    WITH c AS (SELECT k AS key, SUM(v) AS n FROM AggTable GROUP BY k LIMIT 2)
    SELECT COUNT(*) FROM c a, c b WHERE a.key=9 AND b.key=8
  )sql"),
            std::vector<Row>({Row({Value(0)})}));
}

TEST_F(RelationalRegressionTest, SharedGroupedJoinDomainsKeepCompleteGroups) {
  RelationalRun(*rs_,
                "CREATE TABLE DomainDay (day INT64, week INT64, year INT64)");
  RelationalRun(*rs_, "CREATE TABLE DomainFact (day INT64, v INT64)");
  RelationalRun(*rs_,
                "INSERT INTO DomainDay VALUES (1,10,2000),(2,10,2001),"
                "(3,20,2002),(4,30,2003),(5,NULL,2001)");
  RelationalRun(*rs_,
                "INSERT INTO DomainFact VALUES (1,10),(2,20),(3,40),(4,80)");
  RelationalRun(*rs_, "ANALYZE DomainDay");
  const std::string prefix = R"sql(
    WITH c AS (
      SELECT d.week, SUM(f.v) AS total FROM DomainFact f, DomainDay d
      WHERE f.day=d.day GROUP BY d.week
    )
  )sql";
  // Week 10 spans two years. A consumer's year is not a legal filter on
  // the aggregate input: all of the requested week's rows must survive.
  EXPECT_EQ(RelationalRun(*rs_, prefix + R"sql(
    SELECT SUM(a.total+b.total)
    FROM (SELECT c.total FROM c, DomainDay d
          WHERE c.week=d.week AND d.year=2001) a,
         (SELECT c.total FROM c, DomainDay d
          WHERE c.week=d.week AND d.year=2002) b
  )sql"),
            std::vector<Row>({Row({Value(70)})}));
  // An unrestricted site needs every group, including week 30.
  EXPECT_EQ(RelationalRun(*rs_, prefix + R"sql(
    SELECT SUM(a.total+b.total)
    FROM (SELECT c.total FROM c, DomainDay d
          WHERE c.week=d.week AND d.year=2001) a, c b
  )sql"),
            std::vector<Row>({Row({Value(240)})}));
  EXPECT_EQ(RelationalRun(*rs_, prefix + R"sql(
    SELECT COUNT(*)
    FROM (SELECT c.total FROM c, DomainDay d
          WHERE c.week=d.week AND d.year=1990) a,
         (SELECT c.total FROM c, DomainDay d
          WHERE c.week=d.week AND d.year=1991) b
  )sql"),
            std::vector<Row>({Row({Value(0)})}));
  EXPECT_EQ(RelationalRun(*rs_, prefix + R"sql(
    SELECT COUNT(*) FROM c a LEFT JOIN c b ON a.week=b.week
    LEFT JOIN DomainDay d ON a.week=d.week AND d.year=2001
  )sql"),
            std::vector<Row>({Row({Value(3)})}));
}

TEST_F(RelationalRegressionTest, FusedDoubleArithmeticKeepsNullsAndErrors) {
  RelationalRun(*rs_,
                "CREATE TABLE DoubleFact "
                "(k INT64, a DOUBLE, b DOUBLE, c DOUBLE, d DOUBLE)");
  RelationalRun(*rs_,
                "INSERT INTO DoubleFact VALUES "
                "(1, 10.0, 2.0, 3.0, 4.0), "
                "(1, NULL, 2.0, 3.0, 4.0), (2, 20.0, 4.0, 5.0, 6.0)");
  const auto rows =
      RelationalRun(*rs_,
                    "SELECT t.k, SUM((f.a - f.b - f.c + f.d) / 2) "
                    "FROM KeyTable t LEFT JOIN DoubleFact f ON t.k = f.k "
                    "GROUP BY t.k ORDER BY t.k");
  ASSERT_EQ(rows.size(), 10U);
  for (size_t i = 0; i < rows.size(); ++i) {
    if (i == 1 || i == 2) {
      EXPECT_EQ(rows[i][1], Value(i == 1 ? 4.5 : 8.5));
    } else {
      EXPECT_TRUE(rows[i][1].IsNull());
    }
  }
  // A NULL on the left cannot suppress an error in a separately evaluated
  // right subtree. The grouped kernel must retain the AST's evaluation order.
  RelationalRun(*rs_, "INSERT INTO DoubleFact VALUES (3, NULL, 1.0, 0.0, 1.0)");
  auto context = rs_->BeginContext();
  SqlEngine engine(*rs_);
  auto prepared = engine.Prepare(
      context,
      "SELECT t.k, SUM(f.a + (f.b / f.c)) "
      "FROM KeyTable t JOIN DoubleFact f ON t.k = f.k GROUP BY t.k");
  ASSERT_TRUE(prepared.HasValue());
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
  }
  EXPECT_EQ(prepared.Value()->GetStatus(), Status::kIsInfinity);
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

TEST_F(RelationalRegressionTest,
       FusedSingletonCrossJoinKeepsAggregateSemantics) {
  const std::string sql = R"sql(
    SELECT a.k,SUM(a.v),MAX(c.m) FROM AggTable a,
        (SELECT MAX(k) AS m FROM SmallKeys) c
    GROUP BY a.k HAVING SUM(a.v)>MAX(c.m) ORDER BY a.k
  )sql";
  const auto rows = RelationalRun(*rs_, sql, /*force_relational=*/true);
  ASSERT_EQ(rows.size(), 10U);
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(rows[i], Row({Value(i), Value(20), Value(4)}));
  }
  EXPECT_EQ(
      RelationalRun(*rs_, R"sql(
    SELECT c.m,COUNT(*),SUM(a.v),MAX(c.m) FROM AggTable a,
        (SELECT MAX(k) AS m FROM SmallKeys WHERE k=99) c GROUP BY c.m
  )sql"),
      std::vector<Row>({Row({Value(), Value(200), Value(200), Value()})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT COUNT(*),SUM(a.v),MAX(c.m) FROM AggTable a,
        (SELECT MAX(k) AS m FROM SmallKeys) c WHERE a.k=99
  )sql"),
            std::vector<Row>({Row({Value(0), Value(), Value()})}));
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT COUNT(*),SUM(a.v) FROM AggTable a,
        (SELECT k AS m FROM SmallKeys WHERE k=99) c
  )sql"),
            std::vector<Row>({Row({Value(0), Value()})}));
  // Two build rows multiply every input row and must not enter the singleton
  // path, even if their values happen to be equal.
  EXPECT_EQ(RelationalRun(*rs_, R"sql(
    SELECT a.k,COUNT(*),SUM(a.v) FROM AggTable a,
        (SELECT 1 AS m UNION ALL SELECT 1) c GROUP BY a.k ORDER BY a.k LIMIT 1
  )sql"),
            std::vector<Row>({Row({Value(0), Value(40), Value(40)})}));
}

TEST_F(RelationalRegressionTest, InnerOnEdgesReorderBeforePreservedOuterJoins) {
  RelationalRun(*rs_, "CREATE TABLE ReorderFact (k INT64, day INT64)");
  RelationalRun(*rs_,
                "CREATE TABLE ReorderStock (k INT64, day INT64, v INT64)");
  RelationalRun(*rs_, "CREATE TABLE ReorderDay (day INT64, week INT64)");
  RelationalRun(*rs_, "CREATE TABLE ReorderExtra (k INT64)");
  RelationalRun(*rs_,
                "INSERT INTO ReorderFact VALUES (1, 10), (2, 10), (3, 20)");
  RelationalRun(*rs_,
                "INSERT INTO ReorderStock VALUES "
                "(1, 11, 5), (1, 11, 6), (1, 20, 99), (2, 11, 7), (3, 20, 8)");
  RelationalRun(*rs_,
                "INSERT INTO ReorderDay VALUES (10, 1), (11, 1), (20, 2)");
  RelationalRun(*rs_, "INSERT INTO ReorderExtra VALUES (1), (1), (9)");
  const std::string prefix =
      "FROM ReorderFact f JOIN ReorderStock s ON f.k = s.k "
      "JOIN ReorderDay a ON f.day = a.day "
      "JOIN ReorderDay b ON s.day = b.day ";
  const auto rows = RelationalRun(
      *rs_, "SELECT f.k, SUM(s.v), COUNT(e.k) " + prefix +
                "LEFT JOIN ReorderExtra e ON f.k = e.k "
                "WHERE a.week = b.week GROUP BY f.k ORDER BY f.k");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0], Row({Value(1), Value(22), Value(4)}));
  EXPECT_EQ(rows[1], Row({Value(2), Value(7), Value(0)}));
  EXPECT_EQ(rows[2], Row({Value(3), Value(8), Value(0)}));
  const auto right = RelationalRun(
      *rs_,
      "SELECT e.k, COUNT(f.k) " + prefix +
          "RIGHT JOIN ReorderExtra e ON f.k = e.k "
          "WHERE a.week = b.week OR f.k IS NULL GROUP BY e.k ORDER BY e.k");
  ASSERT_EQ(right.size(), 2U);
  EXPECT_EQ(right[0], Row({Value(1), Value(4)}));
  EXPECT_EQ(right[1], Row({Value(9), Value(0)}));
}

TEST_F(RelationalRegressionTest, GroupedWindowFusesJoinBeforeWindowEvaluation) {
  RelationalRun(*rs_, "CREATE TABLE WindowKeys (k INT64)");
  RelationalRun(*rs_, "INSERT INTO WindowKeys VALUES (1), (2), (40)");
  const std::string sql =
      "SELECT a.k, SUM(SUM(b.v)) OVER (ORDER BY a.k "
      "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running, "
      "MAX(COUNT(b.v)) OVER () AS largest "
      "FROM WindowKeys a LEFT JOIN AggTable b ON a.k = b.k "
      "GROUP BY a.k QUALIFY running >= 40 ORDER BY a.k";
  const auto rows = RelationalRun(*rs_, sql);
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0], Row({Value(2), Value(40), Value(20)}));
  EXPECT_EQ(rows[1], Row({Value(40), Value(40), Value(20)}));
  const auto reused = RelationalRun(
      *rs_,
      "SELECT a.k, SUM(b.v) AS subtotal, SUM(SUM(b.v)) OVER "
      "(ORDER BY a.k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) "
      "AS running FROM WindowKeys a LEFT JOIN AggTable b ON a.k = b.k "
      "GROUP BY a.k ORDER BY a.k");
  ASSERT_EQ(reused.size(), 3U);
  EXPECT_EQ(reused[0], Row({Value(1), Value(20), Value(20)}));
  EXPECT_EQ(reused[1], Row({Value(2), Value(20), Value(40)}));
  EXPECT_EQ(reused[2], Row({Value(40), Value(), Value(40)}));
}

TEST_F(RelationalRegressionTest, GroupedWindowsReuseTemporaryInputColumns) {
  RelationalRun(*rs_, "CREATE TABLE WindowReuse (k INT64, p STRING, v INT64)");
  RelationalRun(*rs_,
                "INSERT INTO WindowReuse VALUES "
                "(1,'a',3),(1,'a',4),(2,'a',NULL),(3,'b',5)");
  const std::string grouped =
      "SELECT SUM(SUM(v)) OVER (PARTITION BY p ORDER BY k) AS running, "
      "k, MAX(COUNT(v)) OVER (PARTITION BY p) AS largest "
      "FROM WindowReuse GROUP BY k,p";
  const std::vector<Row> expected = {Row({Value(7), Value(1), Value(2)}),
                                     Row({Value(7), Value(2), Value(2)}),
                                     Row({Value(5), Value(3), Value(1)})};
  EXPECT_EQ(RelationalRun(*rs_, "SELECT * FROM (" + grouped + ") q ORDER BY k"),
            expected);
  EXPECT_EQ(RelationalRun(*rs_, grouped + " ORDER BY k"), expected);
  // Every projected item can be a window, and multiple windows can consume
  // the same hidden aggregate before its cell is reused.
  EXPECT_EQ(RelationalRun(*rs_,
                          "SELECT * FROM (SELECT SUM(SUM(v)) OVER () AS s, "
                          "MAX(SUM(v)) OVER () AS m FROM WindowReuse "
                          "GROUP BY k,p) q"),
            std::vector<Row>(3, Row({Value(12), Value(7)})));
  EXPECT_EQ(RelationalRun(*rs_,
                          "SELECT * FROM (SELECT k, SUM(v) AS subtotal, "
                          "SUM(SUM(v)) OVER () AS total FROM WindowReuse "
                          "GROUP BY k) q ORDER BY k"),
            std::vector<Row>({Row({Value(1), Value(7), Value(12)}),
                              Row({Value(2), Value(), Value(12)}),
                              Row({Value(3), Value(5), Value(12)})}));
}

TEST_F(RelationalRegressionTest, FusedConstantOutputsKeepNullsAndTopN) {
  RelationalRun(*rs_, "CREATE TABLE ConstantKeys (k INT64)");
  RelationalRun(*rs_, "INSERT INTO ConstantKeys VALUES (1),(40)");
  const std::string from =
      " FROM ConstantKeys k LEFT JOIN AggTable a ON k.k=a.k ";
  const std::string sql =
      "SELECT k.k,'channel' AS tag,NULL AS empty,42 AS fixed,"
      "SUM(a.v),COUNT(a.v)" +
      from + "GROUP BY k.k ORDER BY tag,k.k LIMIT 2";
  EXPECT_EQ(RelationalRun(*rs_, sql),
            std::vector<Row>({Row({Value(1), Value("channel"), Value(),
                                   Value(42), Value(20), Value(20)}),
                              Row({Value(40), Value("channel"), Value(),
                                   Value(42), Value(), Value(0)})}));
  EXPECT_EQ(RelationalRun(*rs_, "SELECT 'count' AS tag,k.k,COUNT(a.v)" + from +
                                    "GROUP BY k.k ORDER BY tag,k.k LIMIT 1"),
            std::vector<Row>({Row({Value("count"), Value(1), Value(20)})}));
  EXPECT_EQ(
      RelationalRun(
          *rs_,
          "SELECT 'empty',NULL,SUM(a.v),COUNT(*) "
          "FROM ConstantKeys k JOIN AggTable a ON k.k=a.k WHERE k.k=40"),
      std::vector<Row>({Row({Value("empty"), Value(), Value(), Value(0)})}));
}

TEST_F(RelationalRegressionTest, FullJoinNullAggregatesKeepMultiplicity) {
  RelationalRun(*rs_, "CREATE TABLE NullLeft (k INT64,v INT64)");
  RelationalRun(*rs_, "CREATE TABLE NullRight (k INT64,v INT64)");
  RelationalRun(*rs_,
                "INSERT INTO NullLeft VALUES (1,10),(1,NULL),(2,20),(NULL,30)");
  RelationalRun(
      *rs_, "INSERT INTO NullRight VALUES (1,100),(1,NULL),(3,200),(NULL,300)");
  const std::string select =
      "SELECT SUM(CASE WHEN l.k IS NOT NULL AND r.k IS NULL THEN 1 ELSE 0 END),"
      "SUM(CASE WHEN l.k IS NULL AND r.k IS NOT NULL THEN 1 ELSE 0 END),"
      "SUM(CASE WHEN l.k IS NOT NULL AND r.k IS NOT NULL THEN 1 ELSE 0 END),"
      "COUNT(*),SUM(CASE WHEN l.v IS NULL THEN 1 ELSE 0 END),"
      "SUM(CASE WHEN l.k IS NULL THEN 10 END),"
      "COUNT(CASE WHEN l.k IS NOT NULL THEN NULL ELSE 1 END) ";
  const std::string from = "FROM NullLeft l FULL JOIN NullRight r ON l.k=r.k";
  EXPECT_EQ(RelationalRun(*rs_, select + from),
            std::vector<Row>({Row({Value(1), Value(1), Value(4), Value(8),
                                   Value(4), Value(30), Value(3)})}));
  // A rejected ON pair leaves BOTH input rows eligible for null extension.
  EXPECT_EQ(RelationalRun(*rs_, select + from + " AND l.v>r.v"),
            std::vector<Row>({Row({Value(3), Value(3), Value(0), Value(8),
                                   Value(5), Value(50), Value(5)})}));
  EXPECT_EQ(
      RelationalRun(
          *rs_, select + "FROM (SELECT * FROM NullLeft WHERE k<0) l FULL JOIN "
                         "(SELECT * FROM NullRight WHERE k<0) r ON l.k=r.k"),
      std::vector<Row>({Row(
          {Value(), Value(), Value(), Value(0), Value(), Value(), Value(0)})}));
  EXPECT_EQ(
      RelationalRun(*rs_, select + "FROM (SELECT * FROM NullLeft WHERE k<0) l "
                                   "FULL JOIN NullRight r ON l.k=r.k"),
      std::vector<Row>({Row({Value(0), Value(3), Value(0), Value(4), Value(4),
                             Value(40), Value(4)})}));
  auto context = rs_->BeginContext();
  SqlEngine engine(*rs_);
  auto overflow = engine.Execute(
      context,
      "SELECT SUM(CASE WHEN l.k IS NULL THEN 9223372036854775807 ELSE 0 END) " +
          from);
  if (overflow.HasValue()) {
    overflow.Value().Drain();
    EXPECT_EQ(overflow.Value().GetStatus(), Status::kIsInfinity);
  } else {
    EXPECT_EQ(overflow.GetStatus(), Status::kIsInfinity);
  }
  EXPECT_EQ(tinylamb::Status::kSuccess, context.Abort());
}

TEST_F(RelationalRegressionTest, WithTiesDoesNotRebindAliasOrResolvedOrdinal) {
  RelationalRun(*rs_, "CREATE TABLE TieAliasN (v INT64, m INT64)");
  RelationalRun(*rs_,
                "INSERT INTO TieAliasN VALUES (1, 0), (2, 1), (3, 0), (10, 1)");

  for (bool force_rel : {true, false}) {
    auto rows = RelationalRun(*rs_,
                              "SELECT m + 1 AS k, v * 100 AS m FROM TieAliasN "
                              "ORDER BY k LIMIT 1 WITH TIES",
                              force_rel);
    std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
      return a[1].AsInt64() < b[1].AsInt64();
    });
    EXPECT_EQ(rows, std::vector<Row>({Row({Value(1), Value(100)}),
                                      Row({Value(1), Value(300)})}))
        << "force_rel=" << force_rel;

    auto ord_rows = RelationalRun(
        *rs_,
        "SELECT m + 1 AS k, v FROM TieAliasN ORDER BY 1 LIMIT 2 WITH TIES",
        force_rel);
    std::sort(ord_rows.begin(), ord_rows.end(), [](const Row& a, const Row& b) {
      return a[1].AsInt64() < b[1].AsInt64();
    });
    EXPECT_EQ(ord_rows, std::vector<Row>({Row({Value(1), Value(1)}),
                                          Row({Value(1), Value(3)})}))
        << "force_rel=" << force_rel;
  }
}

TEST_F(RelationalRegressionTest,
       DistinctOnPreProjectionHonorsShadowedOrderByAlias) {
  RelationalRun(*rs_,
                "CREATE TABLE DistinctAliasDt (k STRING, name STRING, "
                "adj INT64)");
  RelationalRun(*rs_,
                "INSERT INTO DistinctAliasDt VALUES "
                "('x', 'a', 1), ('x', 'b', 100), ('y', 'c', 2), "
                "('y', 'd', 50)");

  for (bool force_rel : {true, false}) {
    const auto rows = RelationalRun(
        *rs_,
        "SELECT DISTINCT ON (k) k, name, -adj AS adj FROM DistinctAliasDt "
        "ORDER BY k, adj",
        force_rel);
    EXPECT_EQ(rows,
              std::vector<Row>({Row({Value("x"), Value("b"), Value(-100)}),
                                Row({Value("y"), Value("d"), Value(-50)})}))
        << "force_rel=" << force_rel;

    const auto omitted_key_rows = RelationalRun(
        *rs_,
        "SELECT DISTINCT ON (k) name, -adj AS adj FROM DistinctAliasDt "
        "ORDER BY k, adj",
        force_rel);
    EXPECT_EQ(omitted_key_rows,
              std::vector<Row>({Row({Value("b"), Value(-100)}),
                                Row({Value("d"), Value(-50)})}))
        << "force_rel=" << force_rel;
  }
}

TEST_F(RelationalRegressionTest,
       PredicateTransferSupportsDateAndBinaryVarcharKeys) {
  {
    auto context = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, fact,
        rs_->CreateTable(context, Schema("TransferDateStrFact",
                                         {Column("d", ValueType::kInt64),
                                          Column("dt", ValueType::kDate),
                                          Column("tag", ValueType::kVarChar),
                                          Column("v", ValueType::kInt64)})));
    for (int64_t k = 0; k < 2048; ++k) {
      const Value dt = Value::DateFromDays(19000 + (k % 512));
      const Value tag("k" + std::to_string(k));
      for (int n = 0; n < 3; ++n) {
        ASSERT_SUCCESS(
            fact.Insert(context.txn_, Row({Value(1), dt, tag, Value(1)}))
                .GetStatus());
      }
    }
    ASSERT_SUCCESS(
        fact.Insert(context.txn_, Row({Value(1), Value::DateFromDays(19007),
                                       Value("K7"), Value(100)}))
            .GetStatus());
    ASSERT_SUCCESS(fact.Insert(context.txn_,
                               Row({Value(1), Value(), Value("k7"), Value(50)}))
                       .GetStatus());
    ASSERT_SUCCESS(context.PreCommit());
  }
  RelationalRun(*rs_, "CREATE TABLE TransferDateStrDim(d INT64)");
  RelationalRun(*rs_, "INSERT INTO TransferDateStrDim VALUES(1)");
  RelationalRun(
      *rs_,
      "CREATE TABLE TransferDateStrB(dt DATE,tag STRING,g INT64,v INT64)");
  RelationalRun(
      *rs_,
      "CREATE TABLE TransferDateStrC(dt DATE,tag STRING,g INT64,v INT64)");
  {
    auto context = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_b,
                          context.GetTable("TransferDateStrB"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_c,
                          context.GetTable("TransferDateStrC"));
    ASSERT_SUCCESS(
        tbl_b
            ->Insert(context.txn_, Row({Value::DateFromDays(19007), Value("k7"),
                                        Value(1), Value(-3)}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl_b
            ->Insert(context.txn_, Row({Value::DateFromDays(19007), Value("k7"),
                                        Value(2), Value(4)}))
            .GetStatus());
    ASSERT_SUCCESS(tbl_b
                       ->Insert(context.txn_, Row({Value(), Value("k7"),
                                                   Value(3), Value(100)}))
                       .GetStatus());
    for (int64_t k = 10000; k < 12048; ++k) {
      ASSERT_SUCCESS(tbl_b
                         ->Insert(context.txn_,
                                  Row({Value::DateFromDays(20000 + (k % 512)),
                                       Value("k" + std::to_string(k)), Value(1),
                                       Value(1)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(
        tbl_c
            ->Insert(context.txn_, Row({Value::DateFromDays(19007), Value("k7"),
                                        Value(1), Value(5)}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl_c
            ->Insert(context.txn_, Row({Value::DateFromDays(19017),
                                        Value("k17"), Value(1), Value(2)}))
            .GetStatus());
    ASSERT_SUCCESS(context.PreCommit());
  }

  const std::string prefix =
      "WITH a AS (SELECT f.dt,f.tag,SUM(f.v) AS v FROM TransferDateStrFact f "
      "JOIN TransferDateStrDim d ON f.d=d.d GROUP BY f.dt,f.tag),"
      "b AS (SELECT f.dt,f.tag,f.g,SUM(f.v) AS v FROM TransferDateStrB f "
      "JOIN TransferDateStrDim d ON d.d=1 GROUP BY f.dt,f.tag,f.g),"
      "c AS (SELECT f.dt,f.tag,f.g,SUM(f.v) AS v FROM TransferDateStrC f "
      "JOIN TransferDateStrDim d ON d.d=1 GROUP BY f.dt,f.tag,f.g) ";
  const std::string tail =
      "SELECT a.dt,a.tag,a.v,b.v,c.v FROM a LEFT JOIN b ON a.dt=b.dt AND "
      "a.tag=b.tag LEFT JOIN c ON c.tag=a.tag AND c.dt=a.dt ";
  const std::string sql =
      prefix + tail +
      "WHERE COALESCE(b.v,0)>0 OR COALESCE(c.v,0)>0 ORDER BY a.tag,b.v";
  const std::vector<Row> expected{Row({Value::DateFromDays(19017), Value("k17"),
                                       Value(3), Value(), Value(2)}),
                                  Row({Value::DateFromDays(19007), Value("k7"),
                                       Value(3), Value(-3), Value(5)}),
                                  Row({Value::DateFromDays(19007), Value("k7"),
                                       Value(3), Value(4), Value(5)})};
  EXPECT_EQ(RelationalRun(*rs_, sql, /*force_relational=*/true), expected);

  // Without a null-rejecting WHERE, unmatched LEFT rows (including 'K7' and
  // NULL dt) must be preserved and transfer must not prune the scan.
  EXPECT_EQ(
      RelationalRun(*rs_, prefix + tail, /*force_relational=*/true).size(),
      2051U);
}

}  // namespace
}  // namespace tinylamb
