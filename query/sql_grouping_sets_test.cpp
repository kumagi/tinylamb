/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// GROUPING SETS / ROLLUP / CUBE surface: the AST visitor expands the
// constructors into a UNION ALL of plain GROUP BY branches, NULL-pads
// inactive keys, folds GROUPING() to per-branch constants and keeps the
// statement-level ORDER BY / LIMIT on the wrapper. Expectations pinned
// against GoogleSQL semantics.

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <sstream>
#include <stdexcept>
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
  // A transient parser failure happens before the statement executes.
  StatusOr<QueryResult> result = engine->Execute(*ctx, sql);
  if (!result.HasValue()) {
    if (engine->LastErrorIsTransientParseFailure()) {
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
  const Status st = drained.GetStatus();
  if (st != Status::kSuccess) {
    throw std::runtime_error(st.GetMessage());
  }
  return rows;
}
}  // namespace

class SqlGroupingSetsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ = Database::Create("sql_grouping_sets_test-" + RandomString())
                    .MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    // a: {1, 1, 2, NULL}; b: {p1, p2, q1, n1}; x: {10, 20, 30, 40}.
    Run("CREATE TABLE g (a INT64, b STRING, x INT64)");
    Run("INSERT INTO g (a, b, x) VALUES (1, 'p1', 10), (1, 'p2', 20), "
        "(2, 'q1', 30), (NULL, 'n1', 40)");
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
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

// ROLLUP(a) over the base data: (a)-groups plus the grand total with the key
// NULL-padded.
TEST_F(SqlGroupingSetsTest, RollupSingleKeyProducesSubtotalAndGrandTotal) {
  const auto rows =
      Run("SELECT a, SUM(x) AS s FROM g GROUP BY ROLLUP(a) "
          "ORDER BY a NULLS LAST");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(int64_t{30}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows[1][1], Value(int64_t{30}));
  EXPECT_TRUE(rows[2][0].IsNull());
  EXPECT_EQ(rows[2][1], Value(int64_t{40}));
  EXPECT_TRUE(rows[3][0].IsNull());
  EXPECT_EQ(rows[3][1], Value(int64_t{100}));
}

// An immutable INT64-valued expression as the aggregate child must take the
// exact-partial ROLLUP path too (TPC-DS Q67 uses COALESCE(a*b, 0)), not just a
// bare column reference.
// Lean proof: lean/TinylambOpt/Optimizer/RollupAndJoinFilterRewrites.lean
//   (rollup_two_level_state_combine_sound,
//   rollup_three_level_state_combine_sound)
TEST_F(SqlGroupingSetsTest, RollupWithExpressionAggregateChildKeepsTotals) {
  const auto rows =
      Run("SELECT a, SUM(COALESCE(x * 2, 0)) AS s FROM g "
          "GROUP BY ROLLUP(a) ORDER BY a NULLS LAST");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][1], Value(int64_t{60}));   // a = 1
  EXPECT_EQ(rows[1][1], Value(int64_t{60}));   // a = 2
  EXPECT_EQ(rows[2][1], Value(int64_t{80}));   // a = NULL
  EXPECT_EQ(rows[3][1], Value(int64_t{200}));  // grand total
}

// ROLLUP(a, b) hierarchy: (a,b), (a) subtotals and the () grand total.
TEST_F(SqlGroupingSetsTest, RollupTwoKeysProducesHierarchy) {
  const auto rows =
      Run("SELECT a, b, SUM(x) AS s, GROUPING(a) AS ga, GROUPING(b) AS gb "
          "FROM g GROUP BY ROLLUP(a, b) "
          "ORDER BY ga, gb, a NULLS LAST, b NULLS LAST");
  ASSERT_EQ(rows.size(), 8U);
  // Set (a, b): four pair rows, ga=gb=0; a NULLS LAST puts NULL a last.
  EXPECT_EQ(rows[0][3], Value(int64_t{0}));
  EXPECT_EQ(rows[3][3], Value(int64_t{0}));
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(std::string("p1")));
  EXPECT_EQ(rows[0][2], Value(int64_t{10}));
  EXPECT_EQ(rows[1][1], Value(std::string("p2")));
  EXPECT_EQ(rows[1][2], Value(int64_t{20}));
  EXPECT_EQ(rows[2][1], Value(std::string("q1")));
  EXPECT_EQ(rows[2][2], Value(int64_t{30}));
  EXPECT_TRUE(rows[3][0].IsNull());
  EXPECT_EQ(rows[3][1], Value(std::string("n1")));
  EXPECT_EQ(rows[3][2], Value(int64_t{40}));
  // Set (a): subtotals with b NULL-padded (gb=1, ga=0).
  EXPECT_EQ(rows[4][3], Value(int64_t{0}));
  EXPECT_EQ(rows[4][4], Value(int64_t{1}));
  EXPECT_TRUE(rows[4][1].IsNull());
  EXPECT_EQ(rows[4][2], Value(int64_t{30}));
  EXPECT_TRUE(rows[5][1].IsNull());
  EXPECT_EQ(rows[5][2], Value(int64_t{30}));
  EXPECT_TRUE(rows[6][1].IsNull());
  EXPECT_EQ(rows[6][2], Value(int64_t{40}));
  // Set (): grand total with both keys NULL (ga=gb=1).
  EXPECT_EQ(rows[7][3], Value(int64_t{1}));
  EXPECT_EQ(rows[7][4], Value(int64_t{1}));
  EXPECT_TRUE(rows[7][0].IsNull());
  EXPECT_TRUE(rows[7][1].IsNull());
  EXPECT_EQ(rows[7][2], Value(int64_t{100}));
}

// GROUPING() folds to 0/1 constants per branch: 0 when the argument is an
// active key, 1 when it is NULL-padded.
TEST_F(SqlGroupingSetsTest, GroupingFunctionFoldsPerBranch) {
  const auto rows =
      Run("SELECT a, GROUPING(a) AS ga FROM g GROUP BY "
          "ROLLUP(a) ORDER BY ga, a NULLS LAST");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][1], Value(int64_t{0}));
  EXPECT_EQ(rows[1][1], Value(int64_t{0}));
  EXPECT_EQ(rows[2][1], Value(int64_t{0}));
  EXPECT_EQ(rows[3][1], Value(int64_t{1}));
  EXPECT_TRUE(rows[3][0].IsNull());
}

// Multi-argument GROUPING shares GROUPING_ID's GoogleSQL bit-vector order:
// the leftmost argument is the most significant bit, so
// GROUPING(a, b) == 2*GROUPING(a) + GROUPING(b).
TEST_F(SqlGroupingSetsTest, GroupingMultiArgBuildsBitmask) {
  const auto rows =
      Run("SELECT a, b, GROUPING(a, b) AS gid FROM g "
          "GROUP BY GROUPING SETS ((a, b), (a), (b), ()) ORDER BY gid");
  ASSERT_EQ(rows.size(), 12U);
  // Set (a, b) => gid 0 (four pair rows).
  for (size_t i = 0; i < 4; ++i) {
    EXPECT_EQ(rows[i][2], Value(int64_t{0}));
  }
  // Set (a): b not grouped => gid 1.
  for (size_t i = 4; i < 7; ++i) {
    EXPECT_EQ(rows[i][2], Value(int64_t{1}));
    EXPECT_TRUE(rows[i][1].IsNull());
  }
  // Set (b): a not grouped => gid 2.
  for (size_t i = 7; i < 11; ++i) {
    EXPECT_EQ(rows[i][2], Value(int64_t{2}));
    EXPECT_TRUE(rows[i][0].IsNull());
  }
  // Set (): gid 3; it sorts last under gid ordering.
  EXPECT_EQ(rows[11][2], Value(int64_t{3}));
}

// GROUPING_ID folds with the same GoogleSQL bit order as multi-argument
// GROUPING: GROUPING_ID(a, b) == 2*GROUPING(a) + GROUPING(b).
TEST_F(SqlGroupingSetsTest, GroupingIdBuildsBitVector) {
  const auto rows =
      Run("SELECT a, b, GROUPING_ID(a, b) AS gid FROM g "
          "GROUP BY GROUPING SETS ((a, b), (a), (b), ()) ORDER BY gid");
  ASSERT_EQ(rows.size(), 12U);
  for (size_t i = 0; i < 4; ++i) {
    EXPECT_EQ(rows[i][2], Value(int64_t{0}));
  }
  for (size_t i = 4; i < 7; ++i) {
    EXPECT_EQ(rows[i][2], Value(int64_t{1}));
    EXPECT_TRUE(rows[i][1].IsNull());
  }
  for (size_t i = 7; i < 11; ++i) {
    EXPECT_EQ(rows[i][2], Value(int64_t{2}));
    EXPECT_TRUE(rows[i][0].IsNull());
  }
  EXPECT_EQ(rows[11][2], Value(int64_t{3}));
}

TEST_F(SqlGroupingSetsTest, GroupingIdPreservesTheHighBitOf64Arguments) {
  std::string sql = "SELECT GROUPING_ID(a";
  for (size_t i = 1; i < 64; ++i) {
    sql += ", b";
  }
  sql += ") AS gid FROM g GROUP BY GROUPING SETS ((a, b), (b)) ORDER BY gid";
  const auto rows = Run(sql);
  ASSERT_EQ(rows.size(), 8U);
  for (size_t i = 0; i < 4; ++i) {
    EXPECT_EQ(rows[i][0], Value(0));
  }
  for (size_t i = 4; i < rows.size(); ++i) {
    EXPECT_TRUE(rows[i][0].IsUnsigned());
    EXPECT_EQ(static_cast<uint64_t>(rows[i][0].value.int_value),
              uint64_t{1} << 63);
  }
}

// CUBE(a, b) enumerates all subsets: (a,b), (a), (b), ().
TEST_F(SqlGroupingSetsTest, CubeEnumeratesAllSubsets) {
  const auto rows =
      Run("SELECT COUNT(*) FROM ("
          "  SELECT a, b, COUNT(*) AS c FROM g GROUP BY CUBE(a, b)"
          ")");
  ASSERT_EQ(rows.size(), 1U);
  // 4 pair rows + 3 a-groups + 4 b-groups + 1 grand total.
  EXPECT_EQ(rows[0][0], Value(int64_t{12}));
}

// The empty grouping set aggregates even empty input into one row.
TEST_F(SqlGroupingSetsTest, EmptyGroupingSetYieldsGrandTotalRow) {
  Run("CREATE TABLE empty_g (a INT64, x INT64)");
  const auto rows =
      Run("SELECT COUNT(*) AS c, SUM(x) AS s FROM empty_g "
          "GROUP BY GROUPING SETS (())");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{0}));
  EXPECT_TRUE(rows[0][1].IsNull());
}

// A single-set GROUPING SETS is a plain GROUP BY; no union needed.
TEST_F(SqlGroupingSetsTest, SingleGroupingSetBehavesAsPlainGroupBy) {
  const auto rows =
      Run("SELECT a, COUNT(*) AS c FROM g GROUP BY GROUPING "
          "SETS ((a)) ORDER BY a NULLS LAST");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(int64_t{2}));
  EXPECT_EQ(rows[1][1], Value(int64_t{1}));
}

// Mixed plain items join every constructor set: GROUP BY a, ROLLUP(b) is
// GROUPING SETS ((a, b), (a)) -- no () grand total.
TEST_F(SqlGroupingSetsTest, PlainKeysIntersectEveryRollupSet) {
  const auto rows =
      Run("SELECT a, b, COUNT(*) AS c FROM g GROUP BY a, ROLLUP(b) "
          "ORDER BY a NULLS LAST, b NULLS LAST");
  ASSERT_EQ(rows.size(), 7U);
  // (a, b) rows first (b NULLS LAST within each a), then the (a) subtotals.
  EXPECT_EQ(rows[0][1], Value(std::string("p1")));
  EXPECT_EQ(rows[0][2], Value(int64_t{1}));
  EXPECT_TRUE(rows[2][1].IsNull());
  EXPECT_EQ(rows[2][2], Value(int64_t{2}));
  EXPECT_TRUE(rows[4][1].IsNull());
  EXPECT_EQ(rows[4][2], Value(int64_t{1}));
  EXPECT_TRUE(rows[6][1].IsNull());
  EXPECT_EQ(rows[6][2], Value(int64_t{1}));
}

// WHERE applies inside every branch before grouping.
TEST_F(SqlGroupingSetsTest, WhereFiltersEveryBranch) {
  const auto rows =
      Run("SELECT a, SUM(x) AS s FROM g WHERE x >= 20 "
          "GROUP BY ROLLUP(a) ORDER BY a NULLS LAST");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(int64_t{20}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows[1][1], Value(int64_t{30}));
  EXPECT_TRUE(rows[2][0].IsNull());
  EXPECT_EQ(rows[2][1], Value(int64_t{40}));
  EXPECT_TRUE(rows[3][0].IsNull());
  EXPECT_EQ(rows[3][1], Value(int64_t{90}));
}

// HAVING sees the branch's GROUPING() constants and aggregates.
TEST_F(SqlGroupingSetsTest, HavingUsesGroupingConstants) {
  const auto rows =
      Run("SELECT a, SUM(x) AS s FROM g GROUP BY ROLLUP(a) "
          "HAVING GROUPING(a) = 0 OR SUM(x) >= 70 "
          "ORDER BY a NULLS LAST");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_TRUE(rows[2][0].IsNull());
  EXPECT_TRUE(rows[3][0].IsNull());
  EXPECT_EQ(rows[3][1], Value(int64_t{100}));
}

// A ROLLUP nested inside GROUPING SETS unions its hierarchy into the list:
// GROUPING SETS ((a), ROLLUP(b)) == GROUPING SETS ((a), (b), ()).
TEST_F(SqlGroupingSetsTest, GroupingSetListUnionsNestedRollup) {
  const auto rows =
      Run("SELECT a, b, COUNT(*) AS c, GROUPING(a) AS ga, GROUPING(b) AS gb "
          "FROM g GROUP BY GROUPING SETS ((a), ROLLUP(b)) "
          "ORDER BY a NULLS LAST, b NULLS LAST, ga, gb");
  // Branch (a): 3 a-groups; branch (b): 4 b-groups; branch (): grand total.
  ASSERT_EQ(rows.size(), 8U);
  // The (a) branches keep a and NULL-pad b (ga=0, gb=1).
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_TRUE(rows[0][1].IsNull());
  EXPECT_EQ(rows[0][3], Value(int64_t{0}));
  EXPECT_EQ(rows[0][4], Value(int64_t{1}));
  EXPECT_EQ(rows[0][2], Value(int64_t{2}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows[1][2], Value(int64_t{1}));
  // The (b) branches NULL-pad a and keep b (ga=1, gb=0).
  EXPECT_TRUE(rows[2][0].IsNull());
  EXPECT_EQ(rows[2][1], Value(std::string("n1")));
  EXPECT_EQ(rows[2][3], Value(int64_t{1}));
  EXPECT_EQ(rows[2][4], Value(int64_t{0}));
  EXPECT_EQ(rows[2][2], Value(int64_t{1}));
  EXPECT_EQ(rows[5][1], Value(std::string("q1")));
  // The (a)-branch row whose key is NULL sorts with a NULLS LAST but keeps
  // ga=0; the () branch NULL-pads both keys (ga=1, gb=1) over all 4 rows.
  EXPECT_TRUE(rows[6][0].IsNull());
  EXPECT_TRUE(rows[6][1].IsNull());
  EXPECT_EQ(rows[6][3], Value(int64_t{0}));
  EXPECT_EQ(rows[6][2], Value(int64_t{1}));
  EXPECT_TRUE(rows[7][0].IsNull());
  EXPECT_TRUE(rows[7][1].IsNull());
  EXPECT_EQ(rows[7][3], Value(int64_t{1}));
  EXPECT_EQ(rows[7][4], Value(int64_t{1}));
  EXPECT_EQ(rows[7][2], Value(int64_t{4}));
}

// Same union semantics for CUBE inside the list; a ROLLUP-only list keeps
// the hierarchy.
TEST_F(SqlGroupingSetsTest, GroupingSetListUnionsNestedCubeAndList) {
  const auto rows =
      Run("SELECT COUNT(*) AS c FROM ("
          "  SELECT a, b FROM g GROUP BY GROUPING SETS ((a), CUBE(b)))");
  // Branch (a): 3 rows; CUBE(b): 4 b-groups + the () grand-total row.
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{8}));

  const auto rollup_only =
      Run("SELECT b, COUNT(*) AS c FROM g GROUP BY GROUPING SETS (ROLLUP(b)) "
          "ORDER BY b NULLS LAST");
  ASSERT_EQ(rollup_only.size(), 5U);
  EXPECT_EQ(rollup_only[0][1], Value(int64_t{1}));
  EXPECT_TRUE(rollup_only[4][0].IsNull());
  EXPECT_EQ(rollup_only[4][1], Value(int64_t{4}));
}

// GROUP BY may reference select aliases inside the constructors; the
// aliased entry NULL-pads in branches where the alias key is inactive.
TEST_F(SqlGroupingSetsTest, AliasKeyRollupNullPadsAliasedEntry) {
  const auto rows =
      Run("SELECT a AS k, COUNT(*) AS c FROM g GROUP BY "
          "ROLLUP(k) ORDER BY k NULLS LAST");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(int64_t{2}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows[1][1], Value(int64_t{1}));
  EXPECT_TRUE(rows[2][0].IsNull());
  EXPECT_EQ(rows[2][1], Value(int64_t{1}));
  EXPECT_TRUE(rows[3][0].IsNull());
  EXPECT_EQ(rows[3][1], Value(int64_t{4}));
}

// Expression keys participate like column keys.
TEST_F(SqlGroupingSetsTest, ExpressionKeyRollup) {
  const auto rows =
      Run("SELECT a + 1 AS k, COUNT(*) AS c FROM g GROUP BY "
          "ROLLUP(a + 1) ORDER BY k NULLS LAST");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][0], Value(int64_t{2}));
  EXPECT_EQ(rows[0][1], Value(int64_t{2}));
  EXPECT_EQ(rows[1][0], Value(int64_t{3}));
  EXPECT_EQ(rows[1][1], Value(int64_t{1}));
  EXPECT_TRUE(rows[2][0].IsNull());
  EXPECT_EQ(rows[2][1], Value(int64_t{1}));
  EXPECT_TRUE(rows[3][0].IsNull());
  EXPECT_EQ(rows[3][1], Value(int64_t{4}));
}

// The wrapper keeps ORDER BY / LIMIT semantics over the concatenated rows.
TEST_F(SqlGroupingSetsTest, WrapperLimitAppliesAfterUnion) {
  const auto rows =
      Run("SELECT a, b, COUNT(*) AS c FROM g GROUP BY ROLLUP(a, "
          "b) ORDER BY a NULLS LAST, b NULLS LAST LIMIT 3");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(std::string("p1")));
}

// JOIN sources and DISTINCT aggregates run per branch with full grouping
// semantics.
TEST_F(SqlGroupingSetsTest, JoinAndDistinctAggregateWithRollup) {
  const auto rows =
      Run("SELECT g1.a, COUNT(DISTINCT g1.b) AS c FROM g g1 "
          "JOIN g g2 ON g1.a = g2.a GROUP BY ROLLUP(g1.a) "
          "ORDER BY g1.a NULLS LAST");
  ASSERT_EQ(rows.size(), 3U);
  // a=1 joins 2x2 with two distinct b; a=2 joins 1x1; NULL keys never match.
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(int64_t{2}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows[1][1], Value(int64_t{1}));
  EXPECT_TRUE(rows[2][0].IsNull());
  EXPECT_EQ(rows[2][1], Value(int64_t{3}));
}

// Ordinal GROUP BY items resolve inside the constructors too.
TEST_F(SqlGroupingSetsTest, OrdinalKeysInsideRollup) {
  const auto rows =
      Run("SELECT a, COUNT(*) AS c FROM g GROUP BY ROLLUP(1) "
          "ORDER BY a NULLS LAST");
  // Ordinal 1 resolves to `a`: the (a) groups plus the () grand total.
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(int64_t{2}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows[1][1], Value(int64_t{1}));
  EXPECT_TRUE(rows[2][0].IsNull());
  EXPECT_EQ(rows[2][1], Value(int64_t{1}));
  EXPECT_TRUE(rows[3][0].IsNull());
  EXPECT_EQ(rows[3][1], Value(int64_t{4}));
}

// Window calls see the composite of every grouping set: ranks run across the
// NULL-padded inactive-key rows instead of restarting per branch.
TEST_F(SqlGroupingSetsTest, WindowOverRollupRanksComposite) {
  // a: {1, 1, 2, NULL}.  ROLLUP(a) emits groups {1}, {2}, {NULL} plus the ()
  // grand total, so the window input is {1, 2, NULL, NULL} with NULLS FIRST
  // ranking: both NULL rows take ranks 1-2, then 1 -> 3 and 2 -> 4.  Branch
  // -local ranking would have given 1 -> 2 instead of 3.
  const auto rows =
      Run("SELECT a, RANK() OVER (ORDER BY a) AS rk FROM g "
          "GROUP BY ROLLUP(a)");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(int64_t{3}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows[1][1], Value(int64_t{4}));
  EXPECT_TRUE(rows[2][0].IsNull());
  EXPECT_TRUE(rows[3][0].IsNull());
  // The two NULL rows (inactive-key group and grand total) are peers at
  // rank 1; the tie is what pushes the {1} group to rank 3.
  EXPECT_EQ(rows[2][1], Value(int64_t{1}));
  EXPECT_EQ(rows[3][1], Value(int64_t{1}));
}

// TPC-DS Q18 orders by GROUPING values absent from the visible output.
TEST_F(SqlGroupingSetsTest, HiddenGroupingOrderKeepsVisibleWidth) {
  const auto rows =
      Run("SELECT a, SUM(x) AS s FROM g GROUP BY ROLLUP(a) "
          "ORDER BY GROUPING(a), a NULLS FIRST LIMIT 4");
  ASSERT_EQ(rows.size(), 4);
  for (const auto& row : rows) {
    ASSERT_EQ(row.values_.size(), 2);
  }
  EXPECT_TRUE(rows[0][0].IsNull());
  EXPECT_EQ(rows[0][1], Value(int64_t{40}));
  EXPECT_EQ(rows[1][0], Value(int64_t{1}));
  EXPECT_EQ(rows[2][0], Value(int64_t{2}));
  EXPECT_TRUE(rows[3][0].IsNull());
  EXPECT_EQ(rows[3][1], Value(int64_t{100}));
}

// Q70/Q86 combine windows with an unprojected CASE over GROUPING.
TEST_F(SqlGroupingSetsTest, WindowAndHiddenGroupingOrder) {
  const auto rows =
      Run("SELECT a, SUM(x) AS s, RANK() OVER (ORDER BY SUM(x) DESC) AS r "
          "FROM g GROUP BY ROLLUP(a) "
          "ORDER BY GROUPING(a) DESC, CASE WHEN GROUPING(a) = 0 THEN a END "
          "NULLS LAST, r");
  ASSERT_EQ(rows.size(), 4);
  for (const auto& row : rows) {
    ASSERT_EQ(row.values_.size(), 3);
  }
  EXPECT_EQ(rows[0][1], Value(int64_t{100}));
  EXPECT_EQ(rows[0][2], Value(int64_t{1}));
  EXPECT_EQ(rows[1][0], Value(int64_t{1}));
  EXPECT_EQ(rows[2][0], Value(int64_t{2}));
  EXPECT_TRUE(rows[3][0].IsNull());
  EXPECT_EQ(rows[3][2], Value(int64_t{2}));
}

// Shapes the expansion refuses, each with a dedicated diagnostic.
TEST_F(SqlGroupingSetsTest, UnsupportedShapesRejectWithDiagnostics) {
  EXPECT_THROW(Run("SELECT DISTINCT a, COUNT(*) AS c FROM g GROUP BY "
                   "ROLLUP(a)"),
               std::runtime_error);
  // GROUPING without a set constructor never folds; the evaluator rejects
  // the unknown function instead of guessing a semantics.
  EXPECT_THROW(Run("SELECT GROUPING(a) FROM g GROUP BY a"), std::runtime_error);
  // GROUPING arguments must be grouping keys.
  EXPECT_THROW(Run("SELECT a, GROUPING(b) AS gb FROM g GROUP BY ROLLUP(a)"),
               std::runtime_error);
  // A selected base column must belong to the union of the grouping sets;
  // otherwise the engine must reject the query instead of returning an
  // arbitrary source-row value.
  EXPECT_THROW(Run("SELECT a, COUNT(*) FROM g GROUP BY GROUPING SETS (())"),
               std::runtime_error);
}

TEST_F(SqlGroupingSetsTest, RollupSharesFilteredJoinAcrossBranches) {
  Run("CREATE TABLE weights (k INT64, w INT64)");
  Run("INSERT INTO weights VALUES (1, 2), (1, 3), (2, 4)");
  const std::string sql =
      "SELECT a, GROUPING(a) AS bit, SUM(x * w) AS total "
      "FROM g JOIN weights ON a = k WHERE x > 10 "
      "GROUP BY ROLLUP(a) HAVING SUM(w) >= 4 ORDER BY a NULLS LAST";

  const auto rows = Run(sql);

  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0],
            Row({Value(int64_t{1}), Value(int64_t{0}), Value(int64_t{100})}));
  EXPECT_EQ(rows[1],
            Row({Value(int64_t{2}), Value(int64_t{0}), Value(int64_t{120})}));
  EXPECT_TRUE(rows[2][0].IsNull());
  EXPECT_EQ(rows[2][1], Value(int64_t{1}));
  EXPECT_EQ(rows[2][2], Value(int64_t{220}));
  std::string plan;
  for (const auto& row : Run("EXPLAIN ANALYZE " + sql)) {
    plan += row[0].AsString();
  }
  const auto pos = plan.find("(SharedCteMaterialize)");
  ASSERT_NE(pos, std::string::npos) << plan;
  EXPECT_EQ(plan.find("(SharedCteMaterialize)", pos + 1), std::string::npos)
      << plan;
}

// The UNION ALL branches of a grouping-set expansion must not carry their own
// WITH copies: each branch used to re-execute every CTE body once per
// grouping set (TPC-DS q5-class queries paid N× the CTE scan).
TEST_F(SqlGroupingSetsTest, CteBodyExecutesOncePerGroupingSetExpansion) {
  const auto rows =
      Run("WITH c AS (SELECT a, x FROM g UNION ALL SELECT NULL, x FROM g "
          "WHERE x > 100) "
          "SELECT a, SUM(x) AS s FROM c GROUP BY ROLLUP(a) "
          "ORDER BY a NULLS LAST");
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(int64_t{30}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows[1][1], Value(int64_t{30}));
  EXPECT_TRUE(rows[2][0].IsNull());
  EXPECT_TRUE(rows[3][0].IsNull());
  // Rows: the {1} group covers (1,p1)+(1,p2), the {2} group covers (2,q1),
  // and the two NULL rows are the (a) NULL key group and the grand total.

  SqlEngine engine(*database_);
  StatusOr<Executor> prepared = engine.Prepare(
      *context_,
      "EXPLAIN ANALYZE "
      "WITH c AS (SELECT a, x FROM g UNION ALL SELECT NULL, x FROM g "
      "WHERE x > 100) "
      "SELECT a, SUM(x) AS s FROM c GROUP BY ROLLUP(a) ORDER BY a NULLS LAST");
  ASSERT_TRUE(prepared.HasValue()) << engine.LastError();
  std::string dumped;
  Row result;
  while (prepared.Value()->Next(&result, nullptr)) {
    if (!result.values_.empty() && result[0].type == ValueType::kVarChar) {
      dumped += result[0].AsString();
      dumped.push_back('\n');
    }
  }
  EXPECT_EQ(prepared.Value()->GetStatus(), Status::kSuccess);
  // The CTE body must materialize once via SharedCteMaterialize and be shared
  // across every ROLLUP branch rather than re-executed per branch.
  size_t materialize_count = 0;
  for (size_t pos = 0;
       (pos = dumped.find("(SharedCteMaterialize)", pos)) != std::string::npos;
       pos += std::string_view("(SharedCteMaterialize)").size()) {
    ++materialize_count;
  }
  EXPECT_EQ(materialize_count, 1U) << dumped;
  EXPECT_NE(dumped.find("legacy_source_ms=0"), std::string::npos) << dumped;
}

TEST_F(SqlGroupingSetsTest,
       RollupAndCubeDecomposableLatticeMaterializesLevelsOnce) {
  const std::string rollup_sql =
      "SELECT a, b, COUNT(*) AS c, MIN(x) AS lo, MAX(x) AS hi, "
      "GROUPING(a, b) AS gid FROM g GROUP BY ROLLUP(a, b) "
      "ORDER BY gid, a NULLS LAST, b NULLS LAST";
  const auto rows = Run(rollup_sql);
  ASSERT_EQ(rows.size(), 8U);
  // Grand total row: gid=3, c=4, lo=10, hi=40.
  EXPECT_TRUE(rows[7][0].IsNull());
  EXPECT_TRUE(rows[7][1].IsNull());
  EXPECT_EQ(rows[7][2], Value(int64_t{4}));
  EXPECT_EQ(rows[7][3], Value(int64_t{10}));
  EXPECT_EQ(rows[7][4], Value(int64_t{40}));
  EXPECT_EQ(rows[7][5], Value(int64_t{3}));

  std::string explain;
  for (const auto& row : Run("EXPLAIN ANALYZE " + rollup_sql)) {
    explain += row[0].AsString();
    explain.push_back('\n');
  }
  EXPECT_NE(explain.find("(SharedCteMaterialize)"), std::string::npos)
      << explain;

  // Empty table: grand total () returns 1 row (COUNT=0, MIN/MAX=NULL);
  // non-empty sets return 0 rows.
  Run("CREATE TABLE g_empty (a INT64, b STRING, x INT64)");
  const auto empty_rows =
      Run("SELECT a, b, COUNT(*) AS c, MIN(x) AS lo, MAX(x) AS hi, "
          "GROUPING(a, b) AS gid FROM g_empty GROUP BY ROLLUP(a, b)");
  ASSERT_EQ(empty_rows.size(), 1U);
  EXPECT_TRUE(empty_rows[0][0].IsNull());
  EXPECT_TRUE(empty_rows[0][1].IsNull());
  EXPECT_EQ(empty_rows[0][2], Value(int64_t{0}));
  EXPECT_TRUE(empty_rows[0][3].IsNull());
  EXPECT_TRUE(empty_rows[0][4].IsNull());
  EXPECT_EQ(empty_rows[0][5], Value(int64_t{3}));

  // Duplicate grouping sets keep exact multiplicity.
  const auto dup_rows = Run(
      "SELECT a, COUNT(*) AS c FROM g GROUP BY GROUPING SETS ((a), (a), ()) "
      "ORDER BY a NULLS LAST");
  ASSERT_EQ(dup_rows.size(), 7U);

  // HAVING applies per output branch only; rejected (a, b) groups still
  // contribute to (a) and ().
  const auto hav_rows =
      Run("SELECT a, b, COUNT(*) AS c, GROUPING(a, b) AS gid FROM g "
          "GROUP BY ROLLUP(a, b) HAVING COUNT(*) >= 2 "
          "ORDER BY gid, a NULLS LAST, b NULLS LAST");
  ASSERT_EQ(hav_rows.size(), 2U);
  EXPECT_EQ(hav_rows[0], Row({Value(int64_t{1}), Value(), Value(int64_t{2}),
                              Value(int64_t{1})}));
  EXPECT_EQ(hav_rows[1],
            Row({Value(), Value(), Value(int64_t{4}), Value(int64_t{3})}));

  // CUBE(a, b) lattice shares (a, b) and one intermediate level.
  const auto cube_rows =
      Run("SELECT a, b, COUNT(*) AS c, GROUPING(a, b) AS gid FROM g "
          "GROUP BY CUBE(a, b) ORDER BY gid, a NULLS LAST, b NULLS LAST");
  ASSERT_EQ(cube_rows.size(), 12U);
  EXPECT_EQ(cube_rows[11][2], Value(int64_t{4}));
  EXPECT_EQ(cube_rows[11][3], Value(int64_t{3}));

  // Template binding preserves grouping_sets metadata across literal changes.
  const auto r1 =
      Run("SELECT a, COUNT(*) AS c FROM g WHERE x > 10 GROUP BY ROLLUP(a) "
          "ORDER BY a NULLS LAST");
  const auto r2 =
      Run("SELECT a, COUNT(*) AS c FROM g WHERE x > 25 GROUP BY ROLLUP(a) "
          "ORDER BY a NULLS LAST");
  ASSERT_EQ(r1.size(), 4U);
  EXPECT_EQ(r1[3][1], Value(int64_t{3}));
  ASSERT_EQ(r2.size(), 3U);
  EXPECT_EQ(r2[2][1], Value(int64_t{2}));
}

TEST_F(SqlGroupingSetsTest, GroupingSetsWithSetOperationsPreservePrecedence) {
  const auto inter =
      Run("SELECT a FROM g GROUP BY GROUPING SETS ((a), ()) "
          "INTERSECT DISTINCT SELECT 1");
  ASSERT_EQ(inter.size(), 1U);
  EXPECT_EQ(inter[0][0], Value(int64_t{1}));

  const auto inter_rhs =
      Run("SELECT 1 INTERSECT DISTINCT "
          "SELECT a FROM g GROUP BY GROUPING SETS ((a), ())");
  ASSERT_EQ(inter_rhs.size(), 1U);
  EXPECT_EQ(inter_rhs[0][0], Value(int64_t{1}));

  const auto exc =
      Run("SELECT a FROM g GROUP BY GROUPING SETS ((a), ()) "
          "EXCEPT DISTINCT SELECT 1 ORDER BY a NULLS LAST");
  ASSERT_EQ(exc.size(), 2U);
  EXPECT_EQ(exc[0][0], Value(int64_t{2}));
  EXPECT_TRUE(exc[1][0].IsNull());

  const auto uni =
      Run("SELECT a FROM g GROUP BY GROUPING SETS ((a), ()) "
          "UNION DISTINCT SELECT 3 ORDER BY a NULLS LAST");
  ASSERT_EQ(uni.size(), 4U);
  EXPECT_EQ(uni[0][0], Value(int64_t{1}));
  EXPECT_EQ(uni[1][0], Value(int64_t{2}));
  EXPECT_EQ(uni[2][0], Value(int64_t{3}));
  EXPECT_TRUE(uni[3][0].IsNull());
}

}  // namespace tinylamb
