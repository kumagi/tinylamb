/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// GROUPING SETS / ROLLUP / CUBE surface: the AST visitor expands the
// constructors into a UNION ALL of plain GROUP BY branches, NULL-pads
// inactive keys, folds GROUPING() to per-branch constants and keeps the
// statement-level ORDER BY / LIMIT on the wrapper. Expectations pinned
// against GoogleSQL semantics.

#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/statement.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_normalizer.hpp"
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

TEST_F(SqlGroupingSetsTest,
       RollupSumAvgLatticeSharesMultiTableJoinAndChainsCombine) {
  Run("CREATE TABLE lat_dim (dk INT64, w INT64)");
  Run("INSERT INTO lat_dim VALUES (1, 2), (2, 3)");
  Run("CREATE TABLE lat_fact (a INT64, b INT64, c INT64, dk INT64, v INT64)");
  Run("INSERT INTO lat_fact VALUES "
      "(1, 10, 100, 1, 10), (1, 10, 100, 2, 20), "
      "(1, 10, 200, 1, 5), (1, 20, 300, 1, 15), "
      "(2, 10, 100, 2, 30)");
  const auto count_substr = [](std::string_view hay, std::string_view needle) {
    size_t n = 0;
    for (size_t pos = hay.find(needle); pos != std::string_view::npos;
         pos = hay.find(needle, pos + needle.size())) {
      ++n;
    }
    return n;
  };
  const std::string sql =
      "SELECT a, b, c, GROUPING(a, b, c) AS gid, "
      "SUM(f.v * d.w) AS ws, AVG(f.v) AS av, COUNT(*) AS cnt, MIN(f.v) AS mn "
      "FROM lat_fact f JOIN lat_dim d ON f.dk = d.dk "
      "GROUP BY ROLLUP(a, b, c) "
      "ORDER BY gid, a NULLS LAST, b NULLS LAST, c NULLS LAST";

  std::string explain;
  for (const auto& row : Run("EXPLAIN " + sql)) {
    explain += row[0].AsString();
    explain.push_back('\n');
  }
  std::string analyze;
  for (const auto& row : Run("EXPLAIN ANALYZE " + sql)) {
    analyze += row[0].AsString();
    analyze.push_back('\n');
  }
  const auto rows = Run(sql);
  const auto hav_rows =
      Run("SELECT a, b, c, GROUPING(a, b, c) AS gid, SUM(f.v) AS sv "
          "FROM lat_fact f JOIN lat_dim d ON f.dk = d.dk "
          "GROUP BY ROLLUP(a, b, c) HAVING SUM(f.v) >= 20 "
          "ORDER BY gid, a NULLS LAST, b NULLS LAST, c NULLS LAST");

  const auto parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok);
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  auto stmt_or = GoogleSqlAstVisitor::Visit(*ast.Value());
  ASSERT_TRUE(stmt_or.HasValue()) << stmt_or.GetStatus().GetMessage();
  auto stmt = stmt_or.MoveValue();
  auto* sel = dynamic_cast<SelectStatement*>(stmt.get());
  ASSERT_NE(sel, nullptr);
  ASSERT_EQ(ExpandStoredGroupingSets(sel, context_.get()), Status::kSuccess);
  const auto cte_agg_mode = [&](const std::string& name) {
    const auto it = sel->WithQueries().find(name);
    if (it == sel->WithQueries().end() || !it->second) {
      ADD_FAILURE() << "missing lattice CTE " << name;
      return PartialAggMode::kNone;
    }
    for (const auto& item : it->second->SelectList()) {
      if (item.name == "__gagg_0" && item.expression &&
          item.expression->Type() == TypeTag::kAggregateExp) {
        return item.expression->AsAggregateExpression().GetPartialMode();
      }
    }
    return PartialAggMode::kNone;
  };

  EXPECT_EQ(cte_agg_mode("__tinylamb_gset_lat_0"), PartialAggMode::kPartial);
  EXPECT_EQ(cte_agg_mode("__tinylamb_gset_lat_1"), PartialAggMode::kCombine);
  EXPECT_EQ(cte_agg_mode("__tinylamb_gset_lat_2"), PartialAggMode::kCombine);
  EXPECT_NE(explain.find("SharedCteScan"), std::string::npos) << explain;
  EXPECT_NE(explain.find("__tinylamb_gset_lat_0"), std::string::npos)
      << explain;
  EXPECT_NE(explain.find("__tinylamb_gset_lat_1"), std::string::npos)
      << explain;
  EXPECT_NE(explain.find("__tinylamb_gset_lat_2"), std::string::npos)
      << explain;
  EXPECT_NE(explain.find("FINAL"), std::string::npos) << explain;
  EXPECT_EQ(count_substr(explain, "op=scan "), 2U) << explain;
  EXPECT_EQ(count_substr(explain, "op=join "), 1U) << explain;
  // 3 materialized lattice CTEs (a,b,c), (a,b), (a) + 1 grand total () reduce.
  // The materialized branches scan finalized CTE outputs directly without
  // redundant FINAL re-aggregation.
  EXPECT_EQ(count_substr(explain, "op=reduce "), 4U) << explain;
  EXPECT_EQ(count_substr(analyze, "(SharedCteMaterialize)"), 3U) << analyze;
  // 4 (a,b,c) + 3 (a,b) + 2 (a) + 1 () = 10 rows.
  ASSERT_EQ(rows.size(), 10U);
  EXPECT_EQ(rows[0][4], Value(int64_t{80}));
  EXPECT_DOUBLE_EQ(rows[0][5].value.double_value, 15.0);
  EXPECT_EQ(rows[0][6], Value(int64_t{2}));
  EXPECT_EQ(rows[0][7], Value(int64_t{10}));
  // (1, 10, NULL): (10*2 + 20*3 + 5*2) = 90, avg(10, 20, 5) = 35/3.
  EXPECT_EQ(rows[4][3], Value(int64_t{1}));
  EXPECT_EQ(rows[4][4], Value(int64_t{90}));
  EXPECT_DOUBLE_EQ(rows[4][5].value.double_value, 35.0 / 3.0);
  EXPECT_EQ(rows[4][6], Value(int64_t{3}));
  EXPECT_EQ(rows[4][7], Value(int64_t{5}));
  // (1, NULL, NULL): 90 + 15*2 = 120, avg(10, 20, 5, 15) = 12.5.
  EXPECT_EQ(rows[7][3], Value(int64_t{3}));
  EXPECT_EQ(rows[7][4], Value(int64_t{120}));
  EXPECT_DOUBLE_EQ(rows[7][5].value.double_value, 12.5);
  EXPECT_EQ(rows[7][6], Value(int64_t{4}));
  // Grand total (): 120 + 30*3 = 210, avg(10, 20, 5, 15, 30) = 16.0.
  EXPECT_EQ(rows[9][3], Value(int64_t{7}));
  EXPECT_EQ(rows[9][4], Value(int64_t{210}));
  EXPECT_DOUBLE_EQ(rows[9][5].value.double_value, 16.0);
  EXPECT_EQ(rows[9][6], Value(int64_t{5}));
  EXPECT_EQ(rows[9][7], Value(int64_t{5}));
  // HAVING filters out (1,10,200)=5, (1,20,300)=15, and (1,20)=15, while they
  // still contribute to (1,10)=35, (1)=50, and ()=80.
  ASSERT_EQ(hav_rows.size(), 7U);
  EXPECT_EQ(hav_rows[2][3], Value(int64_t{1}));
  EXPECT_EQ(hav_rows[2][4], Value(int64_t{35}));
  EXPECT_EQ(hav_rows[4][3], Value(int64_t{3}));
  EXPECT_EQ(hav_rows[4][4], Value(int64_t{50}));
  EXPECT_EQ(hav_rows[6][3], Value(int64_t{7}));
  EXPECT_EQ(hav_rows[6][4], Value(int64_t{80}));
}

TEST_F(SqlGroupingSetsTest, RollupSumAvgLatticeOneKeyCubeAndDuplicateSets) {
  const std::string one_key_sql =
      "SELECT a, GROUPING(a) AS ga, SUM(x) AS s, AVG(x) AS av "
      "FROM g GROUP BY ROLLUP(a) ORDER BY ga, a NULLS LAST";
  const std::string coal_sql =
      "SELECT a, b, GROUPING(a, b) AS gid, SUM(COALESCE(x * 2, 0)) AS s "
      "FROM g GROUP BY ROLLUP(a, b) ORDER BY gid, a NULLS LAST, b NULLS LAST";

  std::string one_explain;
  for (const auto& row : Run("EXPLAIN " + one_key_sql)) {
    one_explain += row[0].AsString();
    one_explain.push_back('\n');
  }
  std::string coal_analyze;
  for (const auto& row : Run("EXPLAIN ANALYZE " + coal_sql)) {
    coal_analyze += row[0].AsString();
    coal_analyze.push_back('\n');
  }
  const auto one_rows = Run(one_key_sql);
  const auto coal_rows = Run(coal_sql);
  const auto cube_rows = Run(
      "SELECT a, b, GROUPING(a, b) AS gid, SUM(x) AS s, AVG(x) AS av "
      "FROM g GROUP BY CUBE(a, b) ORDER BY gid, a NULLS LAST, b NULLS LAST");
  const auto dup_rows =
      Run("SELECT a, b, GROUPING(a, b) AS gid, SUM(x) AS s, AVG(x) AS av "
          "FROM g GROUP BY GROUPING SETS ((a, b), (a), (a), (), ()) "
          "ORDER BY gid, a NULLS LAST, b NULLS LAST");

  EXPECT_NE(one_explain.find("SharedCteScan"), std::string::npos)
      << one_explain;
  ASSERT_EQ(one_rows.size(), 4U);
  EXPECT_EQ(one_rows[0][2], Value(int64_t{30}));
  EXPECT_DOUBLE_EQ(one_rows[0][3].value.double_value, 15.0);
  EXPECT_EQ(one_rows[3][2], Value(int64_t{100}));
  EXPECT_DOUBLE_EQ(one_rows[3][3].value.double_value, 25.0);
  EXPECT_NE(coal_analyze.find("(SharedCteMaterialize)"), std::string::npos)
      << coal_analyze;
  ASSERT_EQ(coal_rows.size(), 8U);
  EXPECT_EQ(coal_rows[7][3], Value(int64_t{200}));
  ASSERT_EQ(cube_rows.size(), 12U);
  EXPECT_EQ(cube_rows[11][2], Value(int64_t{3}));
  EXPECT_EQ(cube_rows[11][3], Value(int64_t{100}));
  EXPECT_DOUBLE_EQ(cube_rows[11][4].value.double_value, 25.0);
  ASSERT_EQ(dup_rows.size(), 12U);
  EXPECT_EQ(dup_rows[10][3], Value(int64_t{100}));
  EXPECT_EQ(dup_rows[11][3], Value(int64_t{100}));
  EXPECT_DOUBLE_EQ(dup_rows[10][4].value.double_value, 25.0);
  EXPECT_DOUBLE_EQ(dup_rows[11][4].value.double_value, 25.0);
}

TEST_F(SqlGroupingSetsTest, RollupSumAvgLatticeInt64Uint64Float64EdgeCases) {
  Run("CREATE TABLE i_ovf (a INT64, b INT64, v INT64)");
  Run("INSERT INTO i_ovf VALUES (1, 1, 9223372036854775807), (2, 1, 1)");
  Run("CREATE TABLE i_cancel (a INT64, b INT64, v INT64)");
  Run("INSERT INTO i_cancel VALUES "
      "(1, 1, 9223372036854775807), (2, 1, -9223372036854775807)");
  Run("CREATE TABLE u_t (a INT64, b INT64, v UINT64)");
  Run("INSERT INTO u_t VALUES "
      "(1, 1, CAST(9223372036854775808 AS UINT64)), "
      "(2, 1, CAST(5 AS UINT64))");
  Run("CREATE TABLE u_ovf (a INT64, b INT64, v UINT64)");
  Run("INSERT INTO u_ovf VALUES "
      "(1, 1, CAST(18446744073709551615 AS UINT64)), "
      "(2, 1, CAST(1 AS UINT64))");
  Run("CREATE TABLE f_exact (a INT64, b INT64, v FLOAT64)");
  Run("INSERT INTO f_exact VALUES (1, 1, 1e16), (1, 2, 1.0), (2, 1, -1e16)");
  Run("CREATE TABLE f_nz (a INT64, b INT64, v FLOAT64)");
  Run("INSERT INTO f_nz VALUES (1, 1, -0.0), (2, 1, -0.0)");
  Run("CREATE TABLE f_nan (a INT64, b INT64, v FLOAT64)");
  Run("INSERT INTO f_nan VALUES (1, 1, 1.0), (2, 1, CAST('NaN' AS FLOAT64))");
  Run("CREATE TABLE f_inf (a INT64, b INT64, v FLOAT64)");
  Run("INSERT INTO f_inf VALUES "
      "(1, 1, CAST('inf' AS FLOAT64)), (2, 1, CAST('-inf' AS FLOAT64))");

  const auto i_avg =
      Run("SELECT GROUPING(a, b) AS gid, AVG(v) AS av FROM i_ovf "
          "GROUP BY ROLLUP(a, b) ORDER BY gid");
  const auto i_can = Run(
      "SELECT GROUPING(a, b) AS gid, SUM(v) AS s, AVG(v) AS av FROM i_cancel "
      "GROUP BY ROLLUP(a, b) ORDER BY gid");
  const auto u_rows =
      Run("SELECT GROUPING(a, b) AS gid, SUM(v) AS s FROM u_t "
          "GROUP BY ROLLUP(a, b) ORDER BY gid");
  const auto f_ex =
      Run("SELECT GROUPING(a, b) AS gid, SUM(v) AS s FROM f_exact "
          "GROUP BY ROLLUP(a, b) ORDER BY gid");
  const auto f_nz_plain = Run("SELECT SUM(v) FROM f_nz");
  const auto f_nz_roll =
      Run("SELECT GROUPING(a, b) AS gid, SUM(v) AS s FROM f_nz "
          "GROUP BY ROLLUP(a, b) ORDER BY gid");
  const auto f_nan_roll =
      Run("SELECT GROUPING(a, b) AS gid, SUM(v) AS s, AVG(v) AS av FROM f_nan "
          "GROUP BY ROLLUP(a, b) ORDER BY gid");
  const auto f_inf_roll =
      Run("SELECT a, GROUPING(a, b) AS gid, SUM(v) AS s FROM f_inf "
          "GROUP BY ROLLUP(a, b) ORDER BY gid, a NULLS LAST");

  EXPECT_THROW(Run("SELECT a, b, SUM(v) FROM i_ovf GROUP BY ROLLUP(a, b)"),
               std::runtime_error);
  EXPECT_THROW(Run("SELECT a, b, SUM(v) FROM u_ovf GROUP BY ROLLUP(a, b)"),
               std::runtime_error);
  ASSERT_EQ(i_avg.size(), 5U);
  EXPECT_DOUBLE_EQ(i_avg.back()[1].value.double_value, std::ldexp(1.0, 62));
  ASSERT_EQ(i_can.size(), 5U);
  EXPECT_EQ(i_can.back()[1], Value(int64_t{0}));
  EXPECT_DOUBLE_EQ(i_can.back()[2].value.double_value, 0.0);
  ASSERT_EQ(u_rows.size(), 5U);
  EXPECT_TRUE(u_rows.back()[1].IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(u_rows.back()[1].value.int_value),
            UINT64_C(9223372036854775813));
  ASSERT_EQ(f_ex.size(), 6U);
  EXPECT_DOUBLE_EQ(f_ex.back()[1].value.double_value, 1.0);
  ASSERT_EQ(f_nz_plain.size(), 1U);
  ASSERT_EQ(f_nz_roll.size(), 5U);
  EXPECT_EQ(f_nz_roll.back()[1].value.double_value, 0.0);
  EXPECT_EQ(std::signbit(f_nz_roll.back()[1].value.double_value),
            std::signbit(f_nz_plain[0][0].value.double_value));
  ASSERT_EQ(f_nan_roll.size(), 5U);
  EXPECT_TRUE(std::isnan(f_nan_roll.back()[1].value.double_value));
  EXPECT_TRUE(std::isnan(f_nan_roll.back()[2].value.double_value));
  ASSERT_EQ(f_inf_roll.size(), 5U);
  EXPECT_TRUE(std::isinf(f_inf_roll[2][2].value.double_value) &&
              f_inf_roll[2][2].value.double_value > 0.0);
  EXPECT_TRUE(std::isinf(f_inf_roll[3][2].value.double_value) &&
              f_inf_roll[3][2].value.double_value < 0.0);
  EXPECT_TRUE(std::isnan(f_inf_roll.back()[2].value.double_value));
}

TEST_F(SqlGroupingSetsTest,
       RollupSumAvgLatticeFilterEmptyNullShadowAndIntervalFallback) {
  Run("CREATE TABLE flt_t (a INT64, b INT64, v INT64)");
  Run("INSERT INTO flt_t VALUES (1, 1, 5), (1, 2, 20), (2, 1, 30)");
  Run("CREATE TABLE emp_t (a INT64, b INT64, v INT64)");
  Run("CREATE TABLE nul_t (a INT64, b INT64, v FLOAT64)");
  Run("INSERT INTO nul_t VALUES (1, 1, NULL), (2, 1, NULL)");
  Run("CREATE TABLE sh_t (a INT64, v INT64)");
  Run("INSERT INTO sh_t VALUES (1, 100)");
  Run("CREATE TABLE iv_t (a INT64, iv INTERVAL)");
  Run("INSERT INTO iv_t VALUES (1, INTERVAL 1 DAY), (2, INTERVAL 2 DAY)");

  const auto flt_rows =
      Run("SELECT a, b, GROUPING(a, b) AS gid, "
          "SUM(v WHERE v > 10) AS s, AVG(v WHERE v > 10) AS av "
          "FROM flt_t GROUP BY ROLLUP(a, b) "
          "ORDER BY gid, a NULLS LAST, b NULLS LAST");
  const auto emp_rows =
      Run("SELECT a, b, SUM(v) AS s, AVG(v) AS av, COUNT(*) AS c "
          "FROM emp_t GROUP BY ROLLUP(a, b)");
  const auto nul_rows =
      Run("SELECT GROUPING(a, b) AS gid, SUM(v) AS s, AVG(v) AS av, "
          "COUNT(v) AS cv, COUNT(*) AS cs "
          "FROM nul_t GROUP BY ROLLUP(a, b) ORDER BY gid");
  const auto sh_rows =
      Run("WITH sh_t AS (SELECT 1 AS a, 1.5 AS v UNION ALL SELECT 2 AS a, 2.5 "
          "AS v) "
          "SELECT a, SUM(v) AS s FROM sh_t GROUP BY ROLLUP(a) "
          "ORDER BY a NULLS LAST");
  const auto mix_coal_plain =
      Run("SELECT SUM(COALESCE(CAST(v AS FLOAT64), 0)) FROM nul_t");
  const auto mix_coal =
      Run("SELECT GROUPING(a, b) AS gid, "
          "SUM(COALESCE(CAST(v AS FLOAT64), 0)) AS s "
          "FROM nul_t GROUP BY ROLLUP(a, b) ORDER BY gid");
  const auto u32_sub_plain =
      Run("SELECT SUM(CAST(1 AS UINT32) - CAST(2 AS UINT32)) FROM flt_t");
  const auto u32_sub_roll =
      Run("SELECT GROUPING(a, b) AS gid, "
          "SUM(CAST(1 AS UINT32) - CAST(2 AS UINT32)) AS s "
          "FROM flt_t GROUP BY ROLLUP(a, b) ORDER BY gid");
  const auto u32_add_plain =
      Run("SELECT SUM(CAST(1 AS UINT32) + CAST(2 AS UINT32)) FROM flt_t");
  const auto u32_add_roll =
      Run("SELECT GROUPING(a, b) AS gid, "
          "SUM(CAST(1 AS UINT32) + CAST(2 AS UINT32)) AS s "
          "FROM flt_t GROUP BY ROLLUP(a, b) ORDER BY gid");
  const auto u32_coal_plain =
      Run("SELECT SUM(COALESCE(CAST(v AS UINT32), CAST(0 AS UINT32))) "
          "FROM flt_t");
  const auto u32_coal_roll =
      Run("SELECT GROUPING(a, b) AS gid, "
          "SUM(COALESCE(CAST(v AS UINT32), CAST(0 AS UINT32))) AS s "
          "FROM flt_t GROUP BY ROLLUP(a, b) ORDER BY gid");
  Run("CREATE TABLE u32_t (a INT64, b INT64, v UINT32)");
  Run("INSERT INTO u32_t VALUES (1, 1, 1), (2, 1, 2)");
  const auto u32_col_plain = Run("SELECT SUM(v) FROM u32_t");
  const auto u32_col_roll =
      Run("SELECT GROUPING(a, b) AS gid, SUM(v) AS s "
          "FROM u32_t GROUP BY ROLLUP(a, b) ORDER BY gid");
  const auto dist_rows =
      Run("SELECT GROUPING(a, b) AS gid, SUM(DISTINCT v) AS s "
          "FROM flt_t GROUP BY ROLLUP(a, b) ORDER BY gid");

  ASSERT_EQ(flt_rows.size(), 6U);
  EXPECT_TRUE(flt_rows[0][3].IsNull());
  EXPECT_TRUE(flt_rows[0][4].IsNull());
  EXPECT_EQ(flt_rows[3][3], Value(int64_t{20}));
  EXPECT_DOUBLE_EQ(flt_rows[3][4].value.double_value, 20.0);
  EXPECT_EQ(flt_rows[5][3], Value(int64_t{50}));
  EXPECT_DOUBLE_EQ(flt_rows[5][4].value.double_value, 25.0);
  ASSERT_EQ(emp_rows.size(), 1U);
  EXPECT_TRUE(emp_rows[0][2].IsNull());
  EXPECT_TRUE(emp_rows[0][3].IsNull());
  EXPECT_EQ(emp_rows[0][4], Value(int64_t{0}));
  ASSERT_EQ(nul_rows.size(), 5U);
  for (const Row& r : nul_rows) {
    EXPECT_TRUE(r[1].IsNull());
    EXPECT_TRUE(r[2].IsNull());
    EXPECT_EQ(r[3], Value(int64_t{0}));
  }
  EXPECT_EQ(nul_rows.back()[4], Value(int64_t{2}));
  ASSERT_EQ(sh_rows.size(), 3U);
  EXPECT_EQ(sh_rows[2][1].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(sh_rows[0][1].value.double_value, 1.5);
  EXPECT_DOUBLE_EQ(sh_rows[1][1].value.double_value, 2.5);
  EXPECT_DOUBLE_EQ(sh_rows[2][1].value.double_value, 4.0);
  ASSERT_EQ(mix_coal_plain.size(), 1U);
  ASSERT_EQ(mix_coal.size(), 5U);
  EXPECT_EQ(mix_coal.back()[1].type, ValueType::kDouble);
  EXPECT_EQ(mix_coal.back()[1].type, mix_coal_plain[0][0].type);
  EXPECT_DOUBLE_EQ(mix_coal.back()[1].value.double_value, 0.0);
  ASSERT_EQ(u32_sub_plain.size(), 1U);
  ASSERT_EQ(u32_sub_roll.size(), 6U);
  EXPECT_EQ(u32_sub_roll.back()[1].type, u32_sub_plain[0][0].type);
  EXPECT_EQ(u32_sub_roll.back()[1].IsUnsigned(),
            u32_sub_plain[0][0].IsUnsigned());
  EXPECT_EQ(u32_sub_roll.back()[1], u32_sub_plain[0][0]);
  EXPECT_EQ(u32_sub_roll.back()[1], Value(int64_t{-3}));
  ASSERT_EQ(u32_add_plain.size(), 1U);
  ASSERT_EQ(u32_add_roll.size(), 6U);
  EXPECT_EQ(u32_add_roll.back()[1].type, u32_add_plain[0][0].type);
  EXPECT_EQ(u32_add_roll.back()[1].IsUnsigned(),
            u32_add_plain[0][0].IsUnsigned());
  EXPECT_EQ(u32_add_roll.back()[1], u32_add_plain[0][0]);
  EXPECT_EQ(u32_add_roll.back()[1], Value(int64_t{9}));
  ASSERT_EQ(u32_coal_plain.size(), 1U);
  ASSERT_EQ(u32_coal_roll.size(), 6U);
  EXPECT_EQ(u32_coal_roll.back()[1].type, u32_coal_plain[0][0].type);
  EXPECT_EQ(u32_coal_roll.back()[1].IsUnsigned(),
            u32_coal_plain[0][0].IsUnsigned());
  EXPECT_EQ(u32_coal_roll.back()[1], u32_coal_plain[0][0]);
  ASSERT_EQ(u32_col_plain.size(), 1U);
  ASSERT_EQ(u32_col_roll.size(), 5U);
  EXPECT_EQ(u32_col_roll.back()[1].type, u32_col_plain[0][0].type);
  EXPECT_EQ(u32_col_roll.back()[1].IsUnsigned(),
            u32_col_plain[0][0].IsUnsigned());
  EXPECT_EQ(u32_col_roll.back()[1], u32_col_plain[0][0]);
  ASSERT_EQ(dist_rows.size(), 6U);
  EXPECT_EQ(dist_rows.back()[1], Value(int64_t{55}));
  // INTERVAL is unsupported by SUM; ROLLUP must fail closed identically to
  // plain SUM rather than mis-typing it as a partial numeric aggregate.
  EXPECT_THROW(Run("SELECT SUM(iv) FROM iv_t"), std::runtime_error);
  EXPECT_THROW(Run("SELECT a, SUM(iv) AS s FROM iv_t GROUP BY ROLLUP(a)"),
               std::runtime_error);
}

TEST_F(SqlGroupingSetsTest,
       RollupSumAvgLatticeNumericExactAndDeferredOverflow) {
  Run("CREATE TABLE num_t (a INT64, b INT64, c INT64, n NUMERIC, q INT64)");
  Run("INSERT INTO num_t VALUES "
      "(1, 1, 1, NUMERIC '1.25', 2), "
      "(1, 1, 2, NUMERIC '2.500', 3), "
      "(1, 2, 1, NUMERIC '0.25', 4), "
      "(2, 1, 1, NUMERIC '4.0', 1), "
      "(2, 1, 2, NULL, 5)");
  Run("CREATE TABLE num_emp (a INT64, b INT64, n NUMERIC)");
  Run("CREATE TABLE num_big (a INT64, b INT64, n NUMERIC)");
  Run("INSERT INTO num_big VALUES "
      "(1, 1, NUMERIC '90000000000000000000000000000.000000001'), "
      "(1, 2, NUMERIC '90000000000000000000000000000.000000001'), "
      "(1, 3, NUMERIC '-90000000000000000000000000000.000000001'), "
      "(1, 4, NUMERIC '-90000000000000000000000000000.000000001'), "
      "(2, 1, NUMERIC '5.25')");
  Run("CREATE TABLE num_ovf (a INT64, b INT64, n NUMERIC)");
  Run("INSERT INTO num_ovf VALUES "
      "(1, 1, NUMERIC '90000000000000000000000000000.000000001'), "
      "(2, 1, NUMERIC '90000000000000000000000000000.000000001')");
  const std::string sql =
      "SELECT a, b, c, GROUPING(a, b, c) AS gid, "
      "SUM(n) AS s, AVG(n) AS av, SUM(n * q) AS ws, SUM(-n) AS ns "
      "FROM num_t GROUP BY ROLLUP(a, b, c) "
      "ORDER BY gid, a NULLS LAST, b NULLS LAST, c NULLS LAST";

  std::string explain;
  for (const auto& row : Run("EXPLAIN " + sql)) {
    explain += row[0].AsString();
    explain.push_back('\n');
  }
  const auto rows = Run(sql);
  const auto plain =
      Run("SELECT SUM(n), AVG(n), SUM(n * q), SUM(-n) FROM num_t");
  const auto emp =
      Run("SELECT SUM(n), AVG(n) FROM num_emp GROUP BY ROLLUP(a, b)");
  const auto count_substr = [](std::string_view hay, std::string_view needle) {
    size_t n = 0;
    for (size_t pos = hay.find(needle); pos != std::string_view::npos;
         pos = hay.find(needle, pos + needle.size())) {
      ++n;
    }
    return n;
  };
  const auto big =
      Run("SELECT a, GROUPING(a, b) AS gid, SUM(n) AS s "
          "FROM num_big GROUP BY ROLLUP(a, b) ORDER BY gid, a NULLS LAST");

  EXPECT_NE(explain.find("SharedCteScan"), std::string::npos) << explain;
  EXPECT_NE(explain.find("__tinylamb_gset_lat_0"), std::string::npos)
      << explain;
  EXPECT_NE(explain.find("__tinylamb_gset_lat_1"), std::string::npos)
      << explain;
  EXPECT_NE(explain.find("__tinylamb_gset_lat_2"), std::string::npos)
      << explain;
  EXPECT_NE(explain.find("FINAL"), std::string::npos) << explain;
  EXPECT_EQ(count_substr(explain, "op=scan "), 1U) << explain;
  EXPECT_EQ(count_substr(explain, "op=reduce "), 4U) << explain;
  // 5 (a,b,c) + 3 (a,b) + 2 (a) + 1 () = 11 rows.
  ASSERT_EQ(rows.size(), 11U);
  ASSERT_EQ(plain.size(), 1U);
  EXPECT_EQ(rows.back()[4].type, ValueType::kNumeric);
  EXPECT_EQ(rows.back()[5].type, ValueType::kNumeric);
  EXPECT_EQ(rows.back()[6].type, ValueType::kNumeric);
  EXPECT_EQ(rows.back()[7].type, ValueType::kNumeric);
  EXPECT_EQ(rows.back()[4], plain[0][0]);
  EXPECT_EQ(rows.back()[5], plain[0][1]);
  EXPECT_EQ(rows.back()[6], plain[0][2]);
  EXPECT_EQ(rows.back()[7], plain[0][3]);
  // (1, 1, NULL): 1.25 + 2.500 = 3.75, avg = 1.875.
  EXPECT_EQ(rows[5][4].AsNumeric().ToString(), "3.75");
  EXPECT_EQ(rows[5][5].AsNumeric().ToString(), "1.875");
  // (2, 1, 2) is NULL-only.
  EXPECT_TRUE(rows[4][4].IsNull());
  EXPECT_TRUE(rows[4][5].IsNull());
  ASSERT_EQ(emp.size(), 1U);
  EXPECT_TRUE(emp[0][0].IsNull());
  EXPECT_TRUE(emp[0][1].IsNull());
  // 5 (a,b) + 2 (a) + 1 () = 8 rows; intermediate > 10^38 cancels cleanly
  // via PartialAggMode's deferred-overflow 384-bit NUMERIC accumulator.
  ASSERT_EQ(big.size(), 8U);
  EXPECT_EQ(big[5][2].type, ValueType::kNumeric);
  EXPECT_EQ(big[5][2].AsNumeric().ToString(), "0");
  EXPECT_EQ(big.back()[2].type, ValueType::kNumeric);
  EXPECT_EQ(big.back()[2].AsNumeric().ToString(), "5.25");
  EXPECT_THROW(Run("SELECT a, b, SUM(n) FROM num_ovf GROUP BY ROLLUP(a, b)"),
               std::runtime_error);
}

TEST_F(SqlGroupingSetsTest,
       RollupLatticeEliminatesRedundantBaseFinalAggregation) {
  Run("CREATE TABLE rl_t (k INT64, dim_id INT64, v INT64, d DOUBLE)");
  Run("INSERT INTO rl_t VALUES "
      "(1, 10, 100, 1e16), "
      "(1, 10, 50, 1.0), "
      "(1, 10, NULL, -1e16), "
      "(1, 20, NULL, NULL), "
      "(1, NULL, 7, 2.5), "
      "(NULL, 10, 3, -0.0)");
  Run("CREATE TABLE rl_empty (k INT64, dim_id INT64, v INT64, d DOUBLE)");
  Run("CREATE TABLE rl_ovf (k INT64, dim_id INT64, v INT64)");
  Run("INSERT INTO rl_ovf VALUES "
      "(1, 1, 9223372036854775807), "
      "(1, 1, 1), "
      "(1, 2, -9223372036854775807), "
      "(1, 2, -1)");

  const std::string sql =
      "SELECT k, dim_id, GROUPING(k, dim_id) AS gid, "
      "SUM(v) AS sv, AVG(v) AS av, SUM(d) AS sd, COUNT(*) AS cnt "
      "FROM rl_t GROUP BY ROLLUP(k, dim_id) "
      "ORDER BY gid, k NULLS LAST, dim_id NULLS LAST";
  const auto count_substr = [](std::string_view hay, std::string_view needle) {
    size_t n = 0;
    for (size_t pos = hay.find(needle); pos != std::string_view::npos;
         pos = hay.find(needle, pos + needle.size())) {
      ++n;
    }
    return n;
  };

  const auto parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok);
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  auto stmt_or = GoogleSqlAstVisitor::Visit(*ast.Value());
  ASSERT_TRUE(stmt_or.HasValue()) << stmt_or.GetStatus().GetMessage();
  auto stmt = stmt_or.MoveValue();
  auto* sel = dynamic_cast<SelectStatement*>(stmt.get());
  ASSERT_NE(sel, nullptr);
  ASSERT_EQ(ExpandStoredGroupingSets(sel, context_.get()), Status::kSuccess);

  std::string explain;
  for (const auto& row : Run("EXPLAIN " + sql)) {
    explain += row[0].AsString();
    explain.push_back('\n');
  }
  const auto rows = Run(sql);
  const auto emp =
      Run("SELECT k, dim_id, GROUPING(k, dim_id) AS gid, "
          "SUM(v) AS sv, AVG(v) AS av, SUM(d) AS sd, COUNT(*) AS cnt "
          "FROM rl_empty GROUP BY ROLLUP(k, dim_id)");
  const auto hav_sum =
      Run("SELECT k, dim_id, GROUPING(k, dim_id) AS gid, SUM(v) AS sv "
          "FROM rl_t GROUP BY ROLLUP(k, dim_id) HAVING SUM(v) >= 150 "
          "ORDER BY gid, k NULLS LAST, dim_id NULLS LAST");
  const auto hav_grp =
      Run("SELECT k, dim_id, GROUPING(k, dim_id) AS gid, SUM(v) AS sv "
          "FROM rl_ovf GROUP BY ROLLUP(k, dim_id) HAVING GROUPING(dim_id) = 1 "
          "ORDER BY gid, k NULLS LAST");

  // Finest branch (k, dim_id) and intermediate branch (k) scan their
  // materialized CTEs directly with no GROUP BY; only the grand-total ()
  // branch re-aggregates.
  EXPECT_TRUE(sel->GroupBy().empty());
  ASSERT_EQ(sel->UnionAll().size(), 2U);
  EXPECT_TRUE(sel->UnionAll()[0]->GroupBy().empty());
  EXPECT_TRUE(sel->UnionAll()[1]->IsGroupAll());
  // 2 materialized CTEs (lat_0, lat_1) + 1 grand-total () = 3 reduces total.
  EXPECT_EQ(count_substr(explain, "op=reduce "), 3U) << explain;

  // 4 (k, dim_id) + 2 (k) + 1 () = 7 rows.
  ASSERT_EQ(rows.size(), 7U);
  // (1, 10): sv=150, av=75.0, ExactF64Sum(1e16 + 1.0 - 1e16) == 1.0, cnt=3.
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1], Value(int64_t{10}));
  EXPECT_EQ(rows[0][2], Value(int64_t{0}));
  EXPECT_EQ(rows[0][3], Value(int64_t{150}));
  EXPECT_DOUBLE_EQ(rows[0][4].value.double_value, 75.0);
  EXPECT_DOUBLE_EQ(rows[0][5].value.double_value, 1.0);
  EXPECT_EQ(rows[0][6], Value(int64_t{3}));
  // (1, 20): all-NULL values preserve NULL for SUM/AVG and cnt=1.
  EXPECT_EQ(rows[1][0], Value(int64_t{1}));
  EXPECT_EQ(rows[1][1], Value(int64_t{20}));
  EXPECT_TRUE(rows[1][3].IsNull());
  EXPECT_TRUE(rows[1][4].IsNull());
  EXPECT_TRUE(rows[1][5].IsNull());
  EXPECT_EQ(rows[1][6], Value(int64_t{1}));
  // (1, NULL) base group (gid=0): sv=7, av=7.0, sd=2.5, cnt=1.
  EXPECT_EQ(rows[2][0], Value(int64_t{1}));
  EXPECT_TRUE(rows[2][1].IsNull());
  EXPECT_EQ(rows[2][2], Value(int64_t{0}));
  EXPECT_EQ(rows[2][3], Value(int64_t{7}));
  EXPECT_DOUBLE_EQ(rows[2][5].value.double_value, 2.5);
  // (NULL, 10) base group (gid=0): sv=3, cnt=1.
  EXPECT_TRUE(rows[3][0].IsNull());
  EXPECT_EQ(rows[3][1], Value(int64_t{10}));
  EXPECT_EQ(rows[3][2], Value(int64_t{0}));
  EXPECT_EQ(rows[3][3], Value(int64_t{3}));
  // (1, NULL) subtotal (gid=1): sv=157, av=157/3, sd=3.5, cnt=5.
  EXPECT_EQ(rows[4][0], Value(int64_t{1}));
  EXPECT_TRUE(rows[4][1].IsNull());
  EXPECT_EQ(rows[4][2], Value(int64_t{1}));
  EXPECT_EQ(rows[4][3], Value(int64_t{157}));
  EXPECT_DOUBLE_EQ(rows[4][4].value.double_value, 157.0 / 3.0);
  EXPECT_DOUBLE_EQ(rows[4][5].value.double_value, 3.5);
  EXPECT_EQ(rows[4][6], Value(int64_t{5}));
  // Grand total () (gid=3): sv=160, av=40.0, sd=3.5, cnt=6.
  EXPECT_TRUE(rows[6][0].IsNull());
  EXPECT_TRUE(rows[6][1].IsNull());
  EXPECT_EQ(rows[6][2], Value(int64_t{3}));
  EXPECT_EQ(rows[6][3], Value(int64_t{160}));
  EXPECT_DOUBLE_EQ(rows[6][4].value.double_value, 40.0);
  EXPECT_DOUBLE_EQ(rows[6][5].value.double_value, 3.5);
  EXPECT_EQ(rows[6][6], Value(int64_t{6}));

  // Empty table must emit exactly one grand-total row with gid=3.
  ASSERT_EQ(emp.size(), 1U);
  EXPECT_TRUE(emp[0][0].IsNull());
  EXPECT_TRUE(emp[0][1].IsNull());
  EXPECT_EQ(emp[0][2], Value(int64_t{3}));
  EXPECT_TRUE(emp[0][3].IsNull());
  EXPECT_TRUE(emp[0][4].IsNull());
  EXPECT_TRUE(emp[0][5].IsNull());
  EXPECT_EQ(emp[0][6], Value(int64_t{0}));

  // HAVING SUM(v) >= 150 filters direct-scan branches via WHERE:
  // (1, 10)=150, (1, NULL)=157, (NULL, NULL)=160.
  ASSERT_EQ(hav_sum.size(), 3U);
  EXPECT_EQ(hav_sum[0][2], Value(int64_t{0}));
  EXPECT_EQ(hav_sum[0][3], Value(int64_t{150}));
  EXPECT_EQ(hav_sum[1][2], Value(int64_t{1}));
  EXPECT_EQ(hav_sum[1][3], Value(int64_t{157}));
  EXPECT_EQ(hav_sum[2][2], Value(int64_t{3}));
  EXPECT_EQ(hav_sum[2][3], Value(int64_t{160}));

  // HAVING GROUPING(dim_id) = 1 prunes the overflowing base (1, 1) branch
  // before finalization; the rolled-up (1) and () totals cancel cleanly to 0.
  ASSERT_EQ(hav_grp.size(), 2U);
  EXPECT_EQ(hav_grp[0][0], Value(int64_t{1}));
  EXPECT_EQ(hav_grp[0][2], Value(int64_t{1}));
  EXPECT_EQ(hav_grp[0][3], Value(int64_t{0}));
  EXPECT_TRUE(hav_grp[1][0].IsNull());
  EXPECT_EQ(hav_grp[1][2], Value(int64_t{3}));
  EXPECT_EQ(hav_grp[1][3], Value(int64_t{0}));
}

TEST_F(SqlGroupingSetsTest, RollupGroupingGuardsGrandTotalFinalization) {
  Run("CREATE TABLE overflow_total (k INT64, v INT64)");
  Run("INSERT INTO overflow_total VALUES "
      "(1, 9223372036854775807), (2, 1), (3, 5)");
  const std::string sql =
      "SELECT k, SUM(v) FROM overflow_total GROUP BY ROLLUP(k) "
      "HAVING GROUPING(k) = ";

  const auto rows = Run(sql + "0 ORDER BY k");
  const auto with_sum = Run(sql + "0 AND SUM(v) > 0 ORDER BY k");
  const auto with_count = Run(sql + "0 AND COUNT(*) > 0 ORDER BY k");
  const auto null_guard =
      Run("SELECT k, SUM(v) FROM overflow_total GROUP BY ROLLUP(k) "
          "HAVING IF(GROUPING(k) = 1, NULL, TRUE) ORDER BY k");

  const std::vector<Row> expected = {Row({Value(1), Value(INT64_MAX)}),
                                     Row({Value(2), Value(1)}),
                                     Row({Value(3), Value(5)})};
  EXPECT_EQ(rows, expected);
  EXPECT_EQ(with_sum, expected);
  EXPECT_EQ(with_count, expected);
  EXPECT_EQ(null_guard, expected);

  auto result = engine_->Execute(*context_, sql + "1 ORDER BY k");
  ASSERT_TRUE(result.HasValue()) << engine_->LastError();
  result.Value().Drain();
  EXPECT_EQ(result.Value().GetStatus(), Status::kIsInfinity);
}

TEST_F(SqlGroupingSetsTest, NonFullKeyGroupingSetsUseVirtualSupersetLattice) {
  Run("CREATE TABLE gset3 (a INT64, b INT64, c INT64, x INT64)");
  Run("INSERT INTO gset3 VALUES "
      "(1, 10, 100, 5), (1, 10, 200, 15), (1, NULL, 100, 20), "
      "(2, 10, NULL, 30), (NULL, 20, 100, 40), (1, 10, 100, NULL)");

  const std::string q =
      "SELECT a, b, c, COUNT(*) AS cnt, COUNT(x) AS cx, SUM(x) AS sx, "
      "AVG(x) AS ax, GROUPING(a, b, c) AS gmask "
      "FROM gset3 "
      "GROUP BY GROUPING SETS ((a, b), (b, c), (a, c)) "
      "ORDER BY gmask, a NULLS LAST, b NULLS LAST, c NULLS LAST";

  const std::string ref =
      "SELECT a, b, NULL AS c, COUNT(*) AS cnt, COUNT(x) AS cx, SUM(x) AS sx, "
      "AVG(x) AS ax, 1 AS gmask FROM gset3 GROUP BY a, b "
      "UNION ALL "
      "SELECT NULL AS a, b, c, COUNT(*) AS cnt, COUNT(x) AS cx, SUM(x) AS sx, "
      "AVG(x) AS ax, 4 AS gmask FROM gset3 GROUP BY b, c "
      "UNION ALL "
      "SELECT a, NULL AS b, c, COUNT(*) AS cnt, COUNT(x) AS cx, SUM(x) AS sx, "
      "AVG(x) AS ax, 2 AS gmask FROM gset3 GROUP BY a, c "
      "ORDER BY gmask, a NULLS LAST, b NULLS LAST, c NULLS LAST";

  auto explain_rows = Run("EXPLAIN " + q);
  std::ostringstream plan_oss;
  for (const Row& r : explain_rows) {
    plan_oss << r[0].value.varchar_value << "\n";
  }
  const std::string plan = plan_oss.str();
  EXPECT_NE(plan.find("__tinylamb_gset_lat_0"), std::string::npos) << plan;
  size_t scan_op_count = 0;
  size_t shared_cte_count = 0;
  std::istringstream plan_iss(plan);
  std::string line;
  while (std::getline(plan_iss, line)) {
    if (line.find("op=scan") != std::string::npos) {
      ++scan_op_count;
    }
    if (line.find("SharedCteScan") != std::string::npos) {
      ++shared_cte_count;
    }
  }
  EXPECT_EQ(scan_op_count, 1U) << plan;
  EXPECT_EQ(shared_cte_count, 3U) << plan;

  const auto got = Run(q);
  const auto want = Run(ref);
  ASSERT_EQ(got.size(), want.size());
  for (size_t i = 0; i < got.size(); ++i) {
    for (size_t c = 0; c < want[i].Count(); ++c) {
      if (want[i][c].IsNull()) {
        EXPECT_TRUE(got[i][c].IsNull()) << "row=" << i << " col=" << c;
      } else if (want[i][c].type == ValueType::kDouble) {
        ASSERT_EQ(got[i][c].type, ValueType::kDouble);
        EXPECT_NEAR(got[i][c].value.double_value, want[i][c].value.double_value,
                    1e-9);
      } else {
        EXPECT_EQ(got[i][c], want[i][c]) << "row=" << i << " col=" << c;
      }
    }
  }

  // Empty table must return 0 rows for non-empty grouping sets.
  Run("CREATE TABLE gset3_empty (a INT64, b INT64, c INT64, x INT64)");
  const auto empty_got =
      Run("SELECT a, b, c, COUNT(*) AS cnt, SUM(x) AS sx, AVG(x) AS ax, "
          "GROUPING(a, b, c) AS gmask FROM gset3_empty "
          "GROUP BY GROUPING SETS ((a, b), (b, c), (a, c))");
  EXPECT_TRUE(empty_got.empty());

  // With grand total () included, empty table returns one NULL-padded row.
  const auto empty_with_grand =
      Run("SELECT a, b, c, COUNT(*) AS cnt, SUM(x) AS sx, AVG(x) AS ax, "
          "GROUPING(a, b, c) AS gmask FROM gset3_empty "
          "GROUP BY GROUPING SETS ((a, b), (b, c), (a, c), ())");
  ASSERT_EQ(empty_with_grand.size(), 1U);
  EXPECT_TRUE(empty_with_grand[0][0].IsNull());
  EXPECT_TRUE(empty_with_grand[0][1].IsNull());
  EXPECT_TRUE(empty_with_grand[0][2].IsNull());
  EXPECT_EQ(empty_with_grand[0][3], Value(int64_t{0}));
  EXPECT_TRUE(empty_with_grand[0][4].IsNull());
  EXPECT_TRUE(empty_with_grand[0][5].IsNull());
  EXPECT_EQ(empty_with_grand[0][6], Value(int64_t{7}));
}

TEST_F(SqlGroupingSetsTest,
       RollupSumAvgLatticeWideningCoalesceAndIfnullParity) {
  Run("CREATE TABLE cw_t (a INT64, b INT64, d DOUBLE, q INT64, n NUMERIC, "
      "u UINT64, i INT64)");
  Run("INSERT INTO cw_t VALUES "
      "(1, 1, 2.5, 2, NUMERIC '1.25', CAST(9223372036854775808 AS UINT64), 3), "
      "(1, 1, NULL, 4, NULL, NULL, 5), "
      "(1, 2, NULL, 3, NULL, NULL, 7), "
      "(2, 1, -0.0, 1, NUMERIC '2.75', CAST(4 AS UINT64), 1), "
      "(2, 2, CAST('NaN' AS FLOAT64), 1, NULL, NULL, 2)");
  Run("CREATE TABLE cw_ovf (a INT64, b INT64, d DOUBLE, v INT64)");
  Run("INSERT INTO cw_ovf VALUES "
      "(1, 1, 1.5, 9223372036854775807), "
      "(1, 1, 2.5, 1), "
      "(1, 2, 3.0, -9223372036854775807), "
      "(1, 2, 4.0, -1)");

  const auto explain_str = [&](const std::string& sql) {
    std::string out;
    for (const Row& row : Run("EXPLAIN " + sql)) {
      out += row[0].AsString();
      out.push_back('\n');
    }
    return out;
  };
  const auto expect_uses_lattice = [&](const std::string& sql, bool expected) {
    const std::string plan = explain_str(sql);
    EXPECT_EQ(plan.find("__tinylamb_gset_lat_") != std::string::npos, expected)
        << sql << "\n"
        << plan;
  };

  // Q67 shape: DOUBLE * INT64 coalesced with INT64 literal 0.
  const std::string q67_sql =
      "SELECT a, b, GROUPING(a, b) AS gid, "
      "SUM(COALESCE(d * q, 0)) AS sd, AVG(COALESCE(d * q, 0)) AS ad, "
      "SUM(IFNULL(d, 0)) AS si "
      "FROM cw_t WHERE a = 1 GROUP BY ROLLUP(a, b) "
      "ORDER BY gid, a NULLS LAST, b NULLS LAST";
  expect_uses_lattice(q67_sql, true);
  const auto q67_rows = Run(q67_sql);
  ASSERT_EQ(q67_rows.size(), 4U);
  // (1, 1): 5.0 + 0.0 = 5.0, avg = 2.5, ifnull sum = 2.5.
  EXPECT_EQ(q67_rows[0][3].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(q67_rows[0][3].value.double_value, 5.0);
  EXPECT_EQ(q67_rows[0][4].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(q67_rows[0][4].value.double_value, 2.5);
  EXPECT_EQ(q67_rows[0][5].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(q67_rows[0][5].value.double_value, 2.5);
  // (1, 2): all-NULL d must still emit FLOAT64 0.0, not INT64 0.
  EXPECT_EQ(q67_rows[1][3].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(q67_rows[1][3].value.double_value, 0.0);
  EXPECT_EQ(q67_rows[1][4].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(q67_rows[1][4].value.double_value, 0.0);
  EXPECT_EQ(q67_rows[1][5].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(q67_rows[1][5].value.double_value, 0.0);
  // Grand total (): 5.0 / 3.
  EXPECT_EQ(q67_rows[3][3].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(q67_rows[3][3].value.double_value, 5.0);
  EXPECT_EQ(q67_rows[3][4].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(q67_rows[3][4].value.double_value, 5.0 / 3.0);

  // DOUBLE + non-zero INT64 column, typed CAST(NULL AS FLOAT64), nested
  // COALESCE, and binary arithmetic over widening COALESCE.
  const std::string dbl_col_sql =
      "SELECT a, b, GROUPING(a, b) AS gid, "
      "SUM(COALESCE(d, i)) AS sdi, "
      "SUM(COALESCE(CAST(NULL AS FLOAT64), 0)) AS snz, "
      "SUM(COALESCE(COALESCE(d, 0), 1) * 2) AS snest "
      "FROM cw_t WHERE a = 1 GROUP BY ROLLUP(a, b) "
      "ORDER BY gid, a NULLS LAST, b NULLS LAST";
  expect_uses_lattice(dbl_col_sql, true);
  const auto dbl_col_rows = Run(dbl_col_sql);
  ASSERT_EQ(dbl_col_rows.size(), 4U);
  // (1, 1): 2.5 + 5 = 7.5; (1, 2): all-NULL d -> 7.0 (DOUBLE).
  EXPECT_EQ(dbl_col_rows[0][3].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(dbl_col_rows[0][3].value.double_value, 7.5);
  EXPECT_EQ(dbl_col_rows[1][3].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(dbl_col_rows[1][3].value.double_value, 7.0);
  EXPECT_EQ(dbl_col_rows[1][4].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(dbl_col_rows[1][4].value.double_value, 0.0);
  EXPECT_EQ(dbl_col_rows[3][3].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(dbl_col_rows[3][3].value.double_value, 14.5);
  EXPECT_EQ(dbl_col_rows[3][5].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(dbl_col_rows[3][5].value.double_value, 5.0);

  // NaN and -0.0 preservation through widening COALESCE.
  const std::string nan_nz_plain_sql =
      "SELECT SUM(COALESCE(d, 0)), AVG(COALESCE(d, 0)) "
      "FROM cw_t WHERE a = 2 AND b = 1";
  const std::string nan_nz_sql =
      "SELECT a, b, GROUPING(a, b) AS gid, "
      "SUM(COALESCE(d, 0)) AS sd, AVG(COALESCE(d, 0)) AS ad "
      "FROM cw_t WHERE a = 2 GROUP BY ROLLUP(a, b) "
      "ORDER BY gid, a NULLS LAST, b NULLS LAST";
  expect_uses_lattice(nan_nz_sql, true);
  const auto nan_nz_plain = Run(nan_nz_plain_sql);
  const auto nan_nz_rows = Run(nan_nz_sql);
  ASSERT_EQ(nan_nz_plain.size(), 1U);
  ASSERT_EQ(nan_nz_rows.size(), 4U);
  EXPECT_EQ(nan_nz_rows[0][3].type, ValueType::kDouble);
  EXPECT_EQ(nan_nz_rows[0][3].value.double_value, 0.0);
  EXPECT_EQ(std::signbit(nan_nz_rows[0][3].value.double_value),
            std::signbit(nan_nz_plain[0][0].value.double_value));
  EXPECT_TRUE(std::isnan(nan_nz_rows[1][3].value.double_value));
  EXPECT_TRUE(std::isnan(nan_nz_rows[1][4].value.double_value));
  EXPECT_TRUE(std::isnan(nan_nz_rows[3][3].value.double_value));
  EXPECT_TRUE(std::isnan(nan_nz_rows[3][4].value.double_value));

  // Short-circuit preserved: overflowing fallback is never evaluated when the
  // first DOUBLE argument is non-NULL.
  const std::string sc_sql =
      "SELECT a, b, GROUPING(a, b) AS gid, "
      "SUM(COALESCE(d, 9223372036854775807 + 1)) AS s "
      "FROM cw_t WHERE a = 2 GROUP BY ROLLUP(a, b) ORDER BY gid, b NULLS LAST";
  expect_uses_lattice(sc_sql, true);
  const auto sc_rows = Run(sc_sql);
  ASSERT_EQ(sc_rows.size(), 4U);
  EXPECT_EQ(sc_rows[0][3].type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(sc_rows[3][3].value.double_value));

  // NUMERIC + INT64 (including all-NULL first arg and typed NULL).
  const std::string num_int_sql =
      "SELECT a, b, GROUPING(a, b) AS gid, "
      "SUM(COALESCE(n, 0)) AS sn, AVG(COALESCE(n, 0)) AS an, "
      "SUM(IFNULL(n, i)) AS sni, "
      "SUM(COALESCE(CAST(NULL AS NUMERIC), 0)) AS snz "
      "FROM cw_t WHERE a = 1 GROUP BY ROLLUP(a, b) "
      "ORDER BY gid, a NULLS LAST, b NULLS LAST";
  expect_uses_lattice(num_int_sql, true);
  const auto num_int_rows = Run(num_int_sql);
  ASSERT_EQ(num_int_rows.size(), 4U);
  // (1, 1): 1.25 + 0 = 1.25, avg = 0.625, ifnull(n, i) = 1.25 + 5 = 6.25.
  EXPECT_EQ(num_int_rows[0][3].type, ValueType::kNumeric);
  EXPECT_EQ(num_int_rows[0][3].AsNumeric().ToString(), "1.25");
  EXPECT_EQ(num_int_rows[0][4].type, ValueType::kNumeric);
  EXPECT_EQ(num_int_rows[0][4].AsNumeric().ToString(), "0.625");
  EXPECT_EQ(num_int_rows[0][5].type, ValueType::kNumeric);
  EXPECT_EQ(num_int_rows[0][5].AsNumeric().ToString(), "6.25");
  // (1, 2): all-NULL n must still emit NUMERIC 0, not INT64 0.
  EXPECT_EQ(num_int_rows[1][3].type, ValueType::kNumeric);
  EXPECT_EQ(num_int_rows[1][3].AsNumeric().ToString(), "0");
  EXPECT_EQ(num_int_rows[1][4].type, ValueType::kNumeric);
  EXPECT_EQ(num_int_rows[1][4].AsNumeric().ToString(), "0");
  EXPECT_EQ(num_int_rows[1][5].type, ValueType::kNumeric);
  EXPECT_EQ(num_int_rows[1][5].AsNumeric().ToString(), "7");
  EXPECT_EQ(num_int_rows[1][6].type, ValueType::kNumeric);
  EXPECT_EQ(num_int_rows[1][6].AsNumeric().ToString(), "0");
  EXPECT_EQ(num_int_rows[3][5].type, ValueType::kNumeric);
  EXPECT_EQ(num_int_rows[3][5].AsNumeric().ToString(), "13.25");

  // NUMERIC + FLOAT64 (and 3-arg NUMERIC + FLOAT64 + INT64).
  const std::string num_dbl_sql =
      "SELECT a, b, GROUPING(a, b) AS gid, "
      "SUM(COALESCE(n, d)) AS snd, AVG(COALESCE(n, d)) AS andv, "
      "SUM(COALESCE(n, d, 0)) AS s3 "
      "FROM cw_t WHERE a = 1 GROUP BY ROLLUP(a, b) "
      "ORDER BY gid, a NULLS LAST, b NULLS LAST";
  expect_uses_lattice(num_dbl_sql, true);
  const auto num_dbl_rows = Run(num_dbl_sql);
  ASSERT_EQ(num_dbl_rows.size(), 4U);
  EXPECT_EQ(num_dbl_rows[0][3].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(num_dbl_rows[0][3].value.double_value, 1.25);
  EXPECT_TRUE(num_dbl_rows[1][3].IsNull());
  EXPECT_EQ(num_dbl_rows[1][5].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(num_dbl_rows[1][5].value.double_value, 0.0);
  EXPECT_EQ(num_dbl_rows[3][4].type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(num_dbl_rows[3][4].value.double_value, 1.25);

  // UINT64 + FLOAT64 widens to FLOAT64 preserving large unsigned magnitude.
  const std::string u_dbl_plain_sql =
      "SELECT SUM(COALESCE(u, d)) FROM cw_t WHERE a = 1";
  const std::string u_dbl_sql =
      "SELECT a, b, GROUPING(a, b) AS gid, SUM(COALESCE(u, d)) AS sud "
      "FROM cw_t WHERE a = 1 GROUP BY ROLLUP(a, b) ORDER BY gid, b NULLS LAST";
  expect_uses_lattice(u_dbl_sql, true);
  const auto u_dbl_plain = Run(u_dbl_plain_sql);
  const auto u_dbl_rows = Run(u_dbl_sql);
  ASSERT_EQ(u_dbl_plain.size(), 1U);
  ASSERT_EQ(u_dbl_rows.size(), 4U);
  EXPECT_EQ(u_dbl_rows[0][3].type, ValueType::kDouble);
  EXPECT_EQ(u_dbl_rows[0][3].type, u_dbl_plain[0][0].type);
  EXPECT_DOUBLE_EQ(u_dbl_rows[0][3].value.double_value,
                   u_dbl_plain[0][0].value.double_value);
  EXPECT_DOUBLE_EQ(u_dbl_rows[0][3].value.double_value, std::ldexp(1.0, 63));

  // ROLLUP with HAVING over widening COALESCE and HAVING GROUPING(...) pruning
  // an overflowing partial state before finalization.
  const std::string hav_sum_sql =
      "SELECT a, b, GROUPING(a, b) AS gid, SUM(COALESCE(d * q, 0)) AS sd "
      "FROM cw_t WHERE a = 1 GROUP BY ROLLUP(a, b) "
      "HAVING SUM(COALESCE(d * q, 0)) >= 5.0 "
      "ORDER BY gid, a NULLS LAST, b NULLS LAST";
  expect_uses_lattice(hav_sum_sql, true);
  const auto hav_sum_rows = Run(hav_sum_sql);
  ASSERT_EQ(hav_sum_rows.size(), 3U);
  EXPECT_EQ(hav_sum_rows[0][2], Value(int64_t{0}));
  EXPECT_DOUBLE_EQ(hav_sum_rows[0][3].value.double_value, 5.0);
  EXPECT_EQ(hav_sum_rows[2][2], Value(int64_t{3}));
  EXPECT_DOUBLE_EQ(hav_sum_rows[2][3].value.double_value, 5.0);

  const std::string hav_grp_sql =
      "SELECT a, b, GROUPING(a, b) AS gid, SUM(COALESCE(d, 0)) AS sd, "
      "SUM(v) AS sv FROM cw_ovf GROUP BY ROLLUP(a, b) "
      "HAVING GROUPING(b) = 1 ORDER BY gid, a NULLS LAST";
  expect_uses_lattice(hav_grp_sql, true);
  const auto hav_grp_rows = Run(hav_grp_sql);
  ASSERT_EQ(hav_grp_rows.size(), 2U);
  EXPECT_DOUBLE_EQ(hav_grp_rows[0][3].value.double_value, 11.0);
  EXPECT_EQ(hav_grp_rows[0][4], Value(int64_t{0}));
  EXPECT_DOUBLE_EQ(hav_grp_rows[1][3].value.double_value, 11.0);
  EXPECT_EQ(hav_grp_rows[1][4], Value(int64_t{0}));

  // Fail closed on mixed UINT64 + INT64, UINT64 + NUMERIC, and all-NULL args.
  expect_uses_lattice(
      "SELECT a, b, SUM(COALESCE(u, i)) FROM cw_t GROUP BY ROLLUP(a, b)",
      false);
  expect_uses_lattice(
      "SELECT a, b, SUM(COALESCE(u, n)) FROM cw_t GROUP BY ROLLUP(a, b)",
      false);
  expect_uses_lattice(
      "SELECT a, b, SUM(COALESCE(NULL, NULL)) FROM cw_t GROUP BY ROLLUP(a, b)",
      false);
}

TEST_F(SqlGroupingSetsTest,
       RollupWithWindowsAndQualifiedOrderByUsesLatticeSingleScan) {
  Run("CREATE TABLE opt20_f (a INT64, b STRING, v INT64, dk INT64)");
  Run("INSERT INTO opt20_f VALUES "
      "(1, 'x', 10, 1), (1, 'x', 20, 2), (1, 'y', 5, 1), "
      "(2, 'x', 30, 1), (NULL, 'x', 40, 2), (1, NULL, 7, 1)");
  Run("CREATE TABLE opt20_d (dk INT64, tag STRING)");
  Run("INSERT INTO opt20_d VALUES (1, 'd1'), (2, 'd2')");

  const auto explain_str = [&](const std::string& sql) {
    std::string out;
    for (const Row& row : Run("EXPLAIN " + sql)) {
      out += row[0].AsString();
      out.push_back('\n');
    }
    return out;
  };
  const auto count_substr = [](std::string_view hay, std::string_view needle) {
    size_t n = 0;
    for (size_t pos = hay.find(needle); pos != std::string_view::npos;
         pos = hay.find(needle, pos + needle.size())) {
      ++n;
    }
    return n;
  };
  const auto assert_rows_eq = [](const std::vector<Row>& got,
                                 const std::vector<Row>& want,
                                 const std::string& label) {
    ASSERT_EQ(got.size(), want.size()) << label;
    for (size_t i = 0; i < want.size(); ++i) {
      ASSERT_EQ(got[i].Count(), want[i].Count()) << label << " row=" << i;
      for (size_t c = 0; c < want[i].Count(); ++c) {
        if (want[i][c].IsNull()) {
          EXPECT_TRUE(got[i][c].IsNull())
              << label << " row=" << i << " col=" << c;
        } else {
          EXPECT_EQ(got[i][c], want[i][c])
              << label << " row=" << i << " col=" << c;
        }
      }
    }
  };

  // TPC-DS Q36/Q86 shape: ROLLUP + RANK() OVER (PARTITION BY GROUPING(...),
  // CASE WHEN GROUPING(...) = 0 THEN a END ORDER BY SUM(v) DESC).
  const std::string win_sql =
      "SELECT p.a, p.b, SUM(p.v) AS sv, "
      "GROUPING(p.a) + GROUPING(p.b) AS loch, "
      "RANK() OVER ("
      "  PARTITION BY GROUPING(p.a) + GROUPING(p.b), "
      "               CASE WHEN GROUPING(p.b) = 0 THEN p.a END "
      "  ORDER BY SUM(p.v) DESC) AS rk "
      "FROM opt20_f p JOIN opt20_d d ON p.dk = d.dk "
      "GROUP BY ROLLUP(p.a, p.b) "
      "ORDER BY loch DESC, CASE WHEN loch = 0 THEN p.a END NULLS LAST, rk, "
      "p.a NULLS LAST, p.b NULLS LAST";
  const std::string win_ref =
      "SELECT a, b, sv, loch, "
      "RANK() OVER ("
      "  PARTITION BY loch, CASE WHEN gb = 0 THEN a END "
      "  ORDER BY sv DESC) AS rk "
      "FROM ("
      "  SELECT p.a, p.b, SUM(p.v) AS sv, 0 AS loch, 0 AS gb "
      "  FROM opt20_f p JOIN opt20_d d ON p.dk = d.dk GROUP BY p.a, p.b "
      "  UNION ALL "
      "  SELECT p.a, NULL AS b, SUM(p.v) AS sv, 1 AS loch, 1 AS gb "
      "  FROM opt20_f p JOIN opt20_d d ON p.dk = d.dk GROUP BY p.a "
      "  UNION ALL "
      "  SELECT NULL AS a, NULL AS b, SUM(p.v) AS sv, 2 AS loch, 1 AS gb "
      "  FROM opt20_f p JOIN opt20_d d ON p.dk = d.dk"
      ") u "
      "ORDER BY loch DESC, CASE WHEN loch = 0 THEN a END NULLS LAST, rk, "
      "a NULLS LAST, b NULLS LAST";
  const std::string win_plan = explain_str(win_sql);
  EXPECT_NE(win_plan.find("__tinylamb_gset_lat_0"), std::string::npos)
      << win_plan;
  EXPECT_EQ(count_substr(win_plan, "op=scan "), 2U) << win_plan;
  EXPECT_EQ(count_substr(win_plan, "op=join "), 1U) << win_plan;
  assert_rows_eq(Run(win_sql), Run(win_ref), "win_sql");

  // Window frame over grouped output with SUM(SUM(v)) OVER (...).
  const std::string frame_sql =
      "SELECT a, GROUPING(a) AS ga, SUM(v) AS sv, "
      "SUM(SUM(v)) OVER (PARTITION BY GROUPING(a) ORDER BY a NULLS LAST "
      "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running "
      "FROM opt20_f GROUP BY ROLLUP(a) ORDER BY ga, a NULLS LAST";
  EXPECT_NE(explain_str(frame_sql).find("__tinylamb_gset_lat_0"),
            std::string::npos);
  const auto frame_rows = Run(frame_sql);
  ASSERT_EQ(frame_rows.size(), 4U);
  EXPECT_EQ(frame_rows[0][3], Value(int64_t{42}));
  EXPECT_EQ(frame_rows[1][3], Value(int64_t{72}));
  EXPECT_EQ(frame_rows[2][3], Value(int64_t{112}));
  EXPECT_EQ(frame_rows[3][3], Value(int64_t{112}));

  // Window-only SELECT list without window inputs emits a typed dummy column.
  const std::string win_only_sql =
      "SELECT COUNT(*) OVER () AS total_groups FROM opt20_f GROUP BY ROLLUP(a)";
  EXPECT_NE(explain_str(win_only_sql).find("__tinylamb_gset_lat_0"),
            std::string::npos);
  const auto win_only_rows = Run(win_only_sql);
  ASSERT_EQ(win_only_rows.size(), 4U);
  for (const Row& r : win_only_rows) {
    EXPECT_EQ(r[0], Value(int64_t{4}));
  }

  // TPC-DS Q70 shape: non-volatile IN subquery in WHERE uses lattice once
  // instead of cloning the subquery and fact scan per ROLLUP level.
  const std::string q70_sql =
      "SELECT p.a, p.b, SUM(p.v) AS sv, "
      "GROUPING(p.a) + GROUPING(p.b) AS loch, "
      "RANK() OVER (PARTITION BY GROUPING(p.a) + GROUPING(p.b) "
      "ORDER BY SUM(p.v) DESC) AS rk "
      "FROM opt20_f p "
      "WHERE p.dk IN (SELECT dk FROM opt20_d WHERE tag = 'd1') "
      "GROUP BY ROLLUP(p.a, p.b) "
      "ORDER BY loch DESC, rk, p.a NULLS LAST, p.b NULLS LAST";
  const std::string q70_plan = explain_str(q70_sql);
  EXPECT_NE(q70_plan.find("__tinylamb_gset_lat_0"), std::string::npos)
      << q70_plan;
  EXPECT_EQ(count_substr(q70_plan, "op=scan "), 2U) << q70_plan;
  const auto q70_rows = Run(q70_sql);
  ASSERT_EQ(q70_rows.size(), 7U);
  EXPECT_EQ(q70_rows[0][2], Value(int64_t{52}));
  EXPECT_EQ(q70_rows[0][4], Value(int64_t{1}));

  // Table-qualified ORDER BY p.col (direct rewrite, no wrapper) and CUBE.
  const std::string qual_sql =
      "SELECT p.a, p.b, SUM(p.v) AS sv FROM opt20_f p "
      "GROUP BY ROLLUP(p.a, p.b) ORDER BY p.a NULLS LAST, p.b NULLS LAST";
  const std::string unqual_ref =
      "SELECT a, b, SUM(v) AS sv FROM opt20_f "
      "GROUP BY ROLLUP(a, b) ORDER BY a NULLS LAST, b NULLS LAST";
  const std::string qual_plan = explain_str(qual_sql);
  EXPECT_NE(qual_plan.find("__tinylamb_gset_lat_0"), std::string::npos)
      << qual_plan;
  EXPECT_EQ(count_substr(qual_plan, "op=scan "), 1U) << qual_plan;
  assert_rows_eq(Run(qual_sql), Run(unqual_ref), "qual_sql");

  // Qualified ORDER BY with alias renaming preserves qualifier vs alias.
  const std::string alias_qual_sql =
      "SELECT p.a AS sv, SUM(p.v) AS a FROM opt20_f p "
      "GROUP BY ROLLUP(p.a) ORDER BY p.a NULLS LAST";
  EXPECT_NE(explain_str(alias_qual_sql).find("__tinylamb_gset_lat_0"),
            std::string::npos);
  const auto alias_qual_rows = Run(alias_qual_sql);
  ASSERT_EQ(alias_qual_rows.size(), 4U);
  EXPECT_EQ(alias_qual_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(alias_qual_rows[0][1], Value(int64_t{42}));
  EXPECT_EQ(alias_qual_rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(alias_qual_rows[1][1], Value(int64_t{30}));

  // Compound ORDER BY mixing bare column and aggregate, unprojected aggregate,
  // and hidden GROUPING() all use the lattice and keep visible width intact.
  const std::string expr_ord_sql =
      "SELECT a, SUM(v) AS sv FROM opt20_f GROUP BY ROLLUP(a) "
      "ORDER BY GROUPING(a) ASC, COALESCE(a, 0) + SUM(v) DESC";
  EXPECT_NE(explain_str(expr_ord_sql).find("__tinylamb_gset_lat_0"),
            std::string::npos);
  const auto expr_ord_rows = Run(expr_ord_sql);
  ASSERT_EQ(expr_ord_rows.size(), 4U);
  for (const Row& r : expr_ord_rows) {
    ASSERT_EQ(r.Count(), 2U);
  }
  EXPECT_EQ(expr_ord_rows[0][0], Value(int64_t{1}));
  EXPECT_TRUE(expr_ord_rows[3][0].IsNull());
  EXPECT_EQ(expr_ord_rows[3][1], Value(int64_t{112}));

  // Compound ORDER BY without GROUPING() (exercises wrapper rebind fallback to
  // the un-rebound inner expression when mixing a bare column and aggregate).
  const std::string mixed_ord_sql =
      "SELECT a, SUM(v) AS sv FROM opt20_f GROUP BY ROLLUP(a) "
      "ORDER BY COALESCE(a, 0) + SUM(v) DESC";
  EXPECT_NE(explain_str(mixed_ord_sql).find("__tinylamb_gset_lat_0"),
            std::string::npos);
  const auto mixed_ord_rows = Run(mixed_ord_sql);
  ASSERT_EQ(mixed_ord_rows.size(), 4U);
  EXPECT_TRUE(mixed_ord_rows[0][0].IsNull());
  EXPECT_EQ(mixed_ord_rows[0][1], Value(int64_t{112}));
  EXPECT_EQ(mixed_ord_rows[1][0], Value(int64_t{1}));
  EXPECT_EQ(mixed_ord_rows[2][1], Value(int64_t{40}));
  EXPECT_EQ(mixed_ord_rows[3][0], Value(int64_t{2}));

  // Duplicate output names disambiguated by qualified ORDER BY.
  const std::string dup_name_sql =
      "SELECT p.a, q.a, COUNT(*) AS c FROM opt20_f p JOIN opt20_f q "
      "ON p.dk = q.dk WHERE p.a IS NOT NULL AND q.a IS NOT NULL "
      "GROUP BY ROLLUP(p.a, q.a) ORDER BY p.a NULLS LAST, q.a NULLS LAST";
  const std::string dup_name_plan = explain_str(dup_name_sql);
  EXPECT_NE(dup_name_plan.find("__tinylamb_gset_lat_0"), std::string::npos)
      << dup_name_plan;
  EXPECT_EQ(count_substr(dup_name_plan, "op=scan "), 2U) << dup_name_plan;
  ASSERT_EQ(Run(dup_name_sql).size(), 7U);

  // WITH TIES with ROLLUP uses the lattice and preserves tied rows.
  const std::string ties_sql =
      "SELECT a, COUNT(*) AS c FROM opt20_f GROUP BY ROLLUP(a) "
      "ORDER BY c ASC FETCH FIRST 1 ROWS WITH TIES";
  EXPECT_NE(explain_str(ties_sql).find("__tinylamb_gset_lat_0"),
            std::string::npos);
  const auto ties_rows = Run(ties_sql);
  ASSERT_EQ(ties_rows.size(), 2U);
  EXPECT_EQ(ties_rows[0][1], Value(int64_t{1}));
  EXPECT_EQ(ties_rows[1][1], Value(int64_t{1}));

  // Ordinal ORDER BY targeting a window column over ROLLUP.
  const std::string ord_win_sql =
      "SELECT a, SUM(v) AS sv, RANK() OVER (ORDER BY SUM(v) DESC) AS rk "
      "FROM opt20_f GROUP BY ROLLUP(a) ORDER BY 3, 1 NULLS LAST";
  EXPECT_NE(explain_str(ord_win_sql).find("__tinylamb_gset_lat_0"),
            std::string::npos);
  const auto ord_win_rows = Run(ord_win_sql);
  ASSERT_EQ(ord_win_rows.size(), 4U);
  EXPECT_EQ(ord_win_rows[0][1], Value(int64_t{112}));
  EXPECT_EQ(ord_win_rows[0][2], Value(int64_t{1}));
  EXPECT_EQ(ord_win_rows[1][0], Value(int64_t{1}));
  EXPECT_EQ(ord_win_rows[1][2], Value(int64_t{2}));

  // Template cache replay with changing literals over windowed ROLLUP.
  const auto tpl1 =
      Run("SELECT a, SUM(v) AS sv, RANK() OVER (ORDER BY SUM(v) DESC) AS rk "
          "FROM opt20_f WHERE v >= 10 GROUP BY ROLLUP(a) ORDER BY rk, a NULLS "
          "LAST");
  const auto tpl2 =
      Run("SELECT a, SUM(v) AS sv, RANK() OVER (ORDER BY SUM(v) DESC) AS rk "
          "FROM opt20_f WHERE v >= 30 GROUP BY ROLLUP(a) ORDER BY rk, a NULLS "
          "LAST");
  ASSERT_EQ(tpl1.size(), 4U);
  EXPECT_EQ(tpl1[0][1], Value(int64_t{100}));
  ASSERT_EQ(tpl2.size(), 3U);
  EXPECT_EQ(tpl2[0][1], Value(int64_t{70}));

  // Deferred overflow with HAVING GROUPING(...) and window over ROLLUP.
  Run("CREATE TABLE opt20_ovf (k INT64, v INT64)");
  Run("INSERT INTO opt20_ovf VALUES "
      "(1, 9223372036854775807), (2, 1), (3, 5)");
  const auto ovf_rows = Run(
      "SELECT k, SUM(v) AS sv, RANK() OVER (ORDER BY SUM(v) ASC) AS rk "
      "FROM opt20_ovf GROUP BY ROLLUP(k) HAVING GROUPING(k) = 0 ORDER BY k");
  ASSERT_EQ(ovf_rows.size(), 3U);
  EXPECT_EQ(ovf_rows[0][2], Value(int64_t{3}));
  EXPECT_EQ(ovf_rows[1][2], Value(int64_t{1}));
  EXPECT_EQ(ovf_rows[2][2], Value(int64_t{2}));

  // Volatile WHERE subquery, window input, or inner-materialized ORDER BY must
  // fail closed off the lattice. (Pure `ORDER BY RAND()` stays on the outer
  // wrapper above the lattice, so it still evaluates once per grouped row.)
  EXPECT_EQ(explain_str("SELECT a, COUNT(*) AS c FROM opt20_f "
                        "WHERE v > (SELECT CAST(RAND() * 0 AS INT64)) "
                        "GROUP BY ROLLUP(a) ORDER BY a NULLS LAST")
                .find("__tinylamb_gset_lat_"),
            std::string::npos);
  EXPECT_EQ(explain_str("SELECT a, SUM(v) AS s FROM opt20_f "
                        "GROUP BY ROLLUP(a) ORDER BY SUM(v) + RAND()")
                .find("__tinylamb_gset_lat_"),
            std::string::npos);
  EXPECT_EQ(explain_str("SELECT a, ROW_NUMBER() OVER (ORDER BY RAND()) "
                        "FROM opt20_f GROUP BY ROLLUP(a)")
                .find("__tinylamb_gset_lat_"),
            std::string::npos);
  EXPECT_EQ(Run("SELECT a, COUNT(*) AS c FROM opt20_f GROUP BY ROLLUP(a) "
                "ORDER BY RAND()")
                .size(),
            4U);

  // Alias-key ROLLUP with window keeps alias semantics via fallback (including
  // referencing the alias in the window ORDER BY).
  const auto alias_key_win = Run(
      "SELECT a AS k, COUNT(*) AS c, RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
      "FROM opt20_f GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  ASSERT_EQ(alias_key_win.size(), 4U);
  EXPECT_EQ(alias_key_win[0][0], Value(int64_t{1}));
  EXPECT_EQ(alias_key_win[0][1], Value(int64_t{4}));
  EXPECT_EQ(alias_key_win[0][2], Value(int64_t{2}));
  const auto alias_key_win_ord = Run(
      "SELECT a AS k, COUNT(*) AS c, RANK() OVER (ORDER BY k NULLS LAST) AS r "
      "FROM opt20_f GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  ASSERT_EQ(alias_key_win_ord.size(), 4U);
  EXPECT_EQ(alias_key_win_ord[0][0], Value(int64_t{1}));
  EXPECT_EQ(alias_key_win_ord[0][2], Value(int64_t{1}));
  EXPECT_EQ(alias_key_win_ord[1][0], Value(int64_t{2}));
  EXPECT_EQ(alias_key_win_ord[1][2], Value(int64_t{2}));

  // Direct window function in ORDER BY remains rejected.
  EXPECT_THROW(Run("SELECT a, COUNT(*) AS c FROM opt20_f GROUP BY ROLLUP(a) "
                   "ORDER BY ROW_NUMBER() OVER ()"),
               std::runtime_error);
}

TEST_F(SqlGroupingSetsTest,
       RollupWithWindowsRespectsFromPrecedenceOverShadowedSelectAlias) {
  Run("CREATE TABLE sh_alias (a INT64, v INT64)");
  Run("INSERT INTO sh_alias VALUES (1, 10), (3, 20)");

  // GROUP BY resolves FROM column `a` before SELECT alias `MOD(a, 2) AS a`,
  // keeping (1, 10) and (3, 20) as distinct groups in both non-windowed and
  // windowed ROLLUP (and single-set GROUPING SETS).
  const auto plain =
      Run("SELECT MOD(a, 2) AS a, SUM(v) AS s FROM sh_alias "
          "GROUP BY ROLLUP(a) ORDER BY s");
  const auto windowed =
      Run("SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM sh_alias GROUP BY ROLLUP(a) ORDER BY s");
  const auto windowed_distinct =
      Run("SELECT MOD(a, 2) AS a, COUNT(DISTINCT v) AS c, "
          "RANK() OVER (ORDER BY COUNT(DISTINCT v) DESC) AS r "
          "FROM sh_alias GROUP BY ROLLUP(a) ORDER BY c, r");
  const auto windowed_single =
      Run("SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM sh_alias GROUP BY GROUPING SETS ((a)) ORDER BY s");
  const auto windowed_ord_base =
      Run("SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY a) AS r "
          "FROM sh_alias GROUP BY ROLLUP(a) ORDER BY s");
  const auto windowed_derived =
      Run("SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM (SELECT a, v FROM sh_alias) d GROUP BY ROLLUP(a) ORDER BY s");
  const auto windowed_cte =
      Run("WITH c AS (SELECT a, v FROM sh_alias) "
          "SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM c GROUP BY ROLLUP(a) ORDER BY s");
  const auto windowed_self_cte =
      Run("WITH sh_alias AS (SELECT * FROM sh_alias) "
          "SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM sh_alias GROUP BY ROLLUP(a) ORDER BY s");
  const auto windowed_having =
      Run("SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM sh_alias GROUP BY ROLLUP(a) HAVING a = 1");
  const auto windowed_coalesce =
      Run("SELECT COALESCE(a, 99) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM sh_alias GROUP BY ROLLUP(a) ORDER BY s");
  const auto windowed_unnest_off =
      Run("SELECT MOD(off, 2) AS off, COUNT(*) AS c, "
          "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
          "FROM UNNEST([1, 3, 5]) AS u WITH OFFSET AS off "
          "GROUP BY ROLLUP(off) ORDER BY c, off NULLS LAST");

  ASSERT_EQ(plain.size(), 3U);
  EXPECT_EQ(plain[0], Row({Value(int64_t{1}), Value(int64_t{10})}));
  EXPECT_EQ(plain[1], Row({Value(int64_t{1}), Value(int64_t{20})}));
  EXPECT_TRUE(plain[2][0].IsNull());
  EXPECT_EQ(plain[2][1], Value(int64_t{30}));

  const auto expect_shadowed_win = [](const std::vector<Row>& rows) {
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_EQ(rows[0],
              Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{3})}));
    EXPECT_EQ(rows[1],
              Row({Value(int64_t{1}), Value(int64_t{20}), Value(int64_t{2})}));
    EXPECT_TRUE(rows[2][0].IsNull());
    EXPECT_EQ(rows[2][1], Value(int64_t{30}));
    EXPECT_EQ(rows[2][2], Value(int64_t{1}));
  };
  expect_shadowed_win(windowed);
  expect_shadowed_win(windowed_derived);
  expect_shadowed_win(windowed_cte);
  expect_shadowed_win(windowed_self_cte);

  ASSERT_EQ(windowed_having.size(), 1U);
  EXPECT_EQ(windowed_having[0],
            Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{1})}));

  ASSERT_EQ(windowed_coalesce.size(), 3U);
  EXPECT_EQ(windowed_coalesce[0],
            Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{3})}));
  EXPECT_EQ(windowed_coalesce[1],
            Row({Value(int64_t{3}), Value(int64_t{20}), Value(int64_t{2})}));
  EXPECT_EQ(windowed_coalesce[2],
            Row({Value(int64_t{99}), Value(int64_t{30}), Value(int64_t{1})}));

  ASSERT_EQ(windowed_distinct.size(), 3U);
  EXPECT_EQ(windowed_distinct[0],
            Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_EQ(windowed_distinct[1],
            Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_TRUE(windowed_distinct[2][0].IsNull());
  EXPECT_EQ(windowed_distinct[2][1], Value(int64_t{2}));
  EXPECT_EQ(windowed_distinct[2][2], Value(int64_t{1}));

  ASSERT_EQ(windowed_single.size(), 2U);
  EXPECT_EQ(windowed_single[0],
            Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{2})}));
  EXPECT_EQ(windowed_single[1],
            Row({Value(int64_t{1}), Value(int64_t{20}), Value(int64_t{1})}));

  // Window ORDER BY `a` resolves base `sh_alias.a` (NULL -> 1, 1 -> 2, 3 -> 3).
  ASSERT_EQ(windowed_ord_base.size(), 3U);
  EXPECT_EQ(windowed_ord_base[0],
            Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{2})}));
  EXPECT_EQ(windowed_ord_base[1],
            Row({Value(int64_t{1}), Value(int64_t{20}), Value(int64_t{3})}));
  EXPECT_TRUE(windowed_ord_base[2][0].IsNull());
  EXPECT_EQ(windowed_ord_base[2][1], Value(int64_t{30}));
  EXPECT_EQ(windowed_ord_base[2][2], Value(int64_t{1}));

  ASSERT_EQ(windowed_unnest_off.size(), 4U);
  EXPECT_EQ(windowed_unnest_off[3][1], Value(int64_t{3}));
  EXPECT_EQ(windowed_unnest_off[3][2], Value(int64_t{1}));

  // Non-shadowed SELECT alias `k` (absent from FROM) still groups by the alias
  // expression in both windowed and non-windowed ROLLUP / single-set queries.
  const auto alias_plain =
      Run("SELECT MOD(a, 2) AS k, SUM(v) AS s FROM sh_alias "
          "GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  const auto alias_win =
      Run("SELECT MOD(a, 2) AS k, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM sh_alias GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  const auto alias_win_single =
      Run("SELECT MOD(a, 2) AS k, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM sh_alias GROUP BY GROUPING SETS ((k))");

  ASSERT_EQ(alias_plain.size(), 2U);
  EXPECT_EQ(alias_plain[0], Row({Value(int64_t{1}), Value(int64_t{30})}));
  EXPECT_TRUE(alias_plain[1][0].IsNull());
  EXPECT_EQ(alias_plain[1][1], Value(int64_t{30}));

  ASSERT_EQ(alias_win.size(), 2U);
  EXPECT_EQ(alias_win[0],
            Row({Value(int64_t{1}), Value(int64_t{30}), Value(int64_t{1})}));
  EXPECT_TRUE(alias_win[1][0].IsNull());
  EXPECT_EQ(alias_win[1][1], Value(int64_t{30}));
  EXPECT_EQ(alias_win[1][2], Value(int64_t{1}));

  ASSERT_EQ(alias_win_single.size(), 1U);
  EXPECT_EQ(alias_win_single[0],
            Row({Value(int64_t{1}), Value(int64_t{30}), Value(int64_t{1})}));

  // Later sibling CTE shadowing base table `sh_alias` must NOT hide base-table
  // columns from earlier CTEs (neither inside the earlier CTE nor via outer
  // `SELECT *` expansion or derived-table local WITH scopes).
  const auto fwd_cte_inner =
      Run("WITH c1 AS ("
          "  SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "  RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "  FROM sh_alias GROUP BY ROLLUP(a)), "
          "sh_alias AS (SELECT 100 AS z) "
          "SELECT a, s, r FROM c1 ORDER BY s");
  const auto fwd_cte_star =
      Run("WITH c1 AS (SELECT * FROM sh_alias), "
          "sh_alias AS (SELECT 100 AS z) "
          "SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM c1 GROUP BY ROLLUP(a) ORDER BY s");
  const auto fwd_cte_derived =
      Run("SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM (WITH c1 AS (SELECT * FROM sh_alias), "
          "      sh_alias AS (SELECT 100 AS z) SELECT * FROM c1) d "
          "GROUP BY ROLLUP(a) ORDER BY s");
  const auto outer_cte_vs_inner_with =
      Run("WITH outer_c AS (SELECT * FROM sh_alias) "
          "SELECT a, s, r FROM ("
          "  WITH sh_alias AS (SELECT 100 AS z) "
          "  SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "  RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "  FROM outer_c GROUP BY ROLLUP(a)) d ORDER BY s");
  expect_shadowed_win(fwd_cte_inner);
  expect_shadowed_win(fwd_cte_star);
  expect_shadowed_win(fwd_cte_derived);
  expect_shadowed_win(outer_cte_vs_inner_with);

  // Qualified star `t.*` resolves FROM columns completely for both shadowed
  // FROM columns and non-shadowed windowed SELECT aliases.
  const auto qual_star_shadowed =
      Run("SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM (SELECT t.* FROM sh_alias t) d GROUP BY ROLLUP(a) ORDER BY s");
  const auto qual_star_coalesce =
      Run("SELECT COALESCE(a, 99) AS a, SUM(v) AS s "
          "FROM (SELECT t.* FROM sh_alias t) d GROUP BY ROLLUP(a) ORDER BY s");
  const auto qual_star_alias =
      Run("SELECT MOD(a, 2) AS k, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM (SELECT t.* FROM sh_alias t) d "
          "GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  expect_shadowed_win(qual_star_shadowed);
  ASSERT_EQ(qual_star_coalesce.size(), 3U);
  EXPECT_EQ(qual_star_coalesce[0],
            Row({Value(int64_t{1}), Value(int64_t{10})}));
  EXPECT_EQ(qual_star_coalesce[1],
            Row({Value(int64_t{3}), Value(int64_t{20})}));
  EXPECT_EQ(qual_star_coalesce[2],
            Row({Value(int64_t{99}), Value(int64_t{30})}));
  ASSERT_EQ(qual_star_alias.size(), 2U);
  EXPECT_EQ(qual_star_alias[0],
            Row({Value(int64_t{1}), Value(int64_t{30}), Value(int64_t{1})}));
  EXPECT_TRUE(qual_star_alias[1][0].IsNull());
  EXPECT_EQ(qual_star_alias[1][1], Value(int64_t{30}));
  EXPECT_EQ(qual_star_alias[1][2], Value(int64_t{1}));

  // Repeated constant keys defer to ExpandStoredGroupingSets with full FROM
  // resolution for both shadowed COALESCE and windowed non-shadowed aliases.
  const auto rep_const_coalesce =
      Run("SELECT COALESCE(a, 99) AS a, SUM(v) AS s FROM sh_alias "
          "GROUP BY GROUPING SETS ((a, 'x'), ('x', 'x')) ORDER BY s");
  const auto rep_const_alias =
      Run("SELECT MOD(a, 2) AS k, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r FROM sh_alias "
          "GROUP BY GROUPING SETS ((k, 'x'), (k, 'x')) ORDER BY s");
  ASSERT_EQ(rep_const_coalesce.size(), 3U);
  EXPECT_EQ(rep_const_coalesce[0],
            Row({Value(int64_t{1}), Value(int64_t{10})}));
  EXPECT_EQ(rep_const_coalesce[1],
            Row({Value(int64_t{3}), Value(int64_t{20})}));
  EXPECT_EQ(rep_const_coalesce[2],
            Row({Value(int64_t{99}), Value(int64_t{30})}));
  ASSERT_EQ(rep_const_alias.size(), 2U);
  EXPECT_EQ(rep_const_alias[0],
            Row({Value(int64_t{1}), Value(int64_t{30}), Value(int64_t{1})}));
  EXPECT_EQ(rep_const_alias[1],
            Row({Value(int64_t{1}), Value(int64_t{30}), Value(int64_t{1})}));

  // Scalar UNNEST and literal STRUCT UNNEST preserve completeness so both
  // shadowed fields and non-shadowed windowed SELECT aliases work accurately.
  const auto unnest_scalar_alias = Run(
      "SELECT MOD(u, 2) AS k, COUNT(*) AS c, "
      "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
      "FROM UNNEST([1, 3, 5]) AS u GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  const auto unnest_struct_shadowed =
      Run("SELECT MOD(x, 2) AS x, COUNT(*) AS c, "
          "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
          "FROM UNNEST([STRUCT(1 AS x, 2 AS y), STRUCT(3 AS x, 4 AS y)]) "
          "GROUP BY ROLLUP(x) ORDER BY c, r");
  const auto unnest_struct_alias =
      Run("SELECT MOD(x, 2) AS k, COUNT(*) AS c, "
          "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
          "FROM UNNEST([STRUCT(1 AS x, 2 AS y), STRUCT(3 AS x, 4 AS y)]) "
          "GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  ASSERT_EQ(unnest_scalar_alias.size(), 2U);
  EXPECT_EQ(unnest_scalar_alias[0],
            Row({Value(int64_t{1}), Value(int64_t{3}), Value(int64_t{1})}));
  EXPECT_TRUE(unnest_scalar_alias[1][0].IsNull());
  EXPECT_EQ(unnest_scalar_alias[1][1], Value(int64_t{3}));
  EXPECT_EQ(unnest_scalar_alias[1][2], Value(int64_t{1}));
  ASSERT_EQ(unnest_struct_shadowed.size(), 3U);
  EXPECT_EQ(unnest_struct_shadowed[0],
            Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_EQ(unnest_struct_shadowed[1],
            Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_TRUE(unnest_struct_shadowed[2][0].IsNull());
  EXPECT_EQ(unnest_struct_shadowed[2][1], Value(int64_t{2}));
  EXPECT_EQ(unnest_struct_shadowed[2][2], Value(int64_t{1}));
  ASSERT_EQ(unnest_struct_alias.size(), 2U);
  EXPECT_EQ(unnest_struct_alias[0],
            Row({Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{1})}));
  EXPECT_TRUE(unnest_struct_alias[1][0].IsNull());
  EXPECT_EQ(unnest_struct_alias[1][1], Value(int64_t{2}));
  EXPECT_EQ(unnest_struct_alias[1][2], Value(int64_t{1}));
}

TEST_F(SqlGroupingSetsTest,
       GroupingSetsStarModifiersUnnestAndNestedJoinEdgeCases) {
  Run("CREATE TABLE gs_mod (a INT64, v INT64, z INT64)");
  Run("INSERT INTO gs_mod VALUES (1, 10, 100), (3, 20, 200)");
  Run("CREATE TABLE gs_arr (id INT64, arr ARRAY<INT64>)");
  Run("INSERT INTO gs_arr VALUES (1, ARRAY<INT64>[1, 3])");
  Run("CREATE TABLE gs_pair (id INT64, w INT64)");
  Run("INSERT INTO gs_pair VALUES (1, 10), (3, 20)");
  Run("CREATE TABLE gs_j1 (k INT64)");
  Run("CREATE TABLE gs_j2 (k INT64)");
  Run("INSERT INTO gs_j1 VALUES (1)");
  Run("INSERT INTO gs_j2 VALUES (1)");

  auto parse_select = [](const std::string& sql) -> std::unique_ptr<Statement> {
    const auto parsed = GoogleSqlFrontend::Parse(sql);
    EXPECT_TRUE(parsed.ok) << sql;
    if (!parsed.ok) {
      return nullptr;
    }
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    EXPECT_TRUE(ast.HasValue()) << sql;
    if (!ast.HasValue()) {
      return nullptr;
    }
    auto stmt_or = GoogleSqlAstVisitor::Visit(*ast.Value());
    EXPECT_TRUE(stmt_or.HasValue()) << stmt_or.GetStatus().GetMessage();
    return stmt_or.HasValue() ? stmt_or.MoveValue() : nullptr;
  };

  // SELECT * EXCEPT / REPLACE preserve completeness and remove EXCEPTed names.
  const auto except_alias =
      Run("SELECT 1 AS k, COUNT(*) AS c "
          "FROM (SELECT * EXCEPT (z) FROM gs_mod) sub "
          "GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  const auto except_dropped_col =
      Run("SELECT 1 AS z, COUNT(*) AS c "
          "FROM (SELECT * EXCEPT (z) FROM gs_mod) sub "
          "GROUP BY ROLLUP(z) ORDER BY z NULLS LAST");
  const auto replace_alias =
      Run("SELECT 1 AS k, COUNT(*) AS c "
          "FROM (SELECT * REPLACE (a + 10 AS a) FROM gs_mod) sub "
          "GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  const auto replace_shadowed =
      Run("SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM (SELECT * REPLACE (a + 10 AS a) FROM gs_mod) sub "
          "GROUP BY ROLLUP(a) ORDER BY s");
  ASSERT_EQ(except_alias.size(), 2U);
  EXPECT_EQ(except_alias[0], Row({Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_TRUE(except_alias[1][0].IsNull());
  EXPECT_EQ(except_alias[1][1], Value(int64_t{2}));
  ASSERT_EQ(except_dropped_col.size(), 2U);
  EXPECT_EQ(except_dropped_col[0], Row({Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_TRUE(except_dropped_col[1][0].IsNull());
  EXPECT_EQ(except_dropped_col[1][1], Value(int64_t{2}));
  ASSERT_EQ(replace_alias.size(), 2U);
  EXPECT_EQ(replace_alias[0], Row({Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_TRUE(replace_alias[1][0].IsNull());
  EXPECT_EQ(replace_alias[1][1], Value(int64_t{2}));
  ASSERT_EQ(replace_shadowed.size(), 3U);
  EXPECT_EQ(replace_shadowed[0],
            Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{3})}));
  EXPECT_EQ(replace_shadowed[1],
            Row({Value(int64_t{1}), Value(int64_t{20}), Value(int64_t{2})}));
  EXPECT_TRUE(replace_shadowed[2][0].IsNull());
  EXPECT_EQ(replace_shadowed[2][1], Value(int64_t{30}));
  EXPECT_EQ(replace_shadowed[2][2], Value(int64_t{1}));

  // Schema-backed scalar ARRAY<INT64> column UNNEST preserves completeness.
  const auto arr_col_alias =
      Run("SELECT 1 AS k, COUNT(*) AS c FROM gs_arr, UNNEST(gs_arr.arr) AS u "
          "GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  const auto arr_col_win =
      Run("SELECT MOD(u, 2) AS k, COUNT(*) AS c, "
          "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
          "FROM gs_arr, UNNEST(gs_arr.arr) AS u "
          "GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  ASSERT_EQ(arr_col_alias.size(), 2U);
  EXPECT_EQ(arr_col_alias[0], Row({Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_TRUE(arr_col_alias[1][0].IsNull());
  EXPECT_EQ(arr_col_alias[1][1], Value(int64_t{2}));
  ASSERT_EQ(arr_col_win.size(), 2U);
  EXPECT_EQ(arr_col_win[0],
            Row({Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{1})}));
  EXPECT_TRUE(arr_col_win[1][0].IsNull());
  EXPECT_EQ(arr_col_win[1][1], Value(int64_t{2}));
  EXPECT_EQ(arr_col_win[1][2], Value(int64_t{1}));

  // Truly opaque FROM source (UNION ALL BY NAME) fails closed cleanly when an
  // unqualified grouping key matches a non-identity SELECT alias.
  for (const std::string& opaque_sql : {
           std::string("SELECT 1 AS k, COUNT(*) AS c "
                       "FROM (SELECT a, v FROM gs_mod UNION ALL BY NAME "
                       "      SELECT v, a FROM gs_mod) d GROUP BY ROLLUP(k)"),
           std::string("SELECT 1 AS k, COUNT(*) AS c, "
                       "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
                       "FROM (SELECT a, v FROM gs_mod UNION ALL BY NAME "
                       "      SELECT v, a FROM gs_mod) d GROUP BY ROLLUP(k)"),
       }) {
    try {
      (void)Run(opaque_sql);
      FAIL() << "expected fail-closed error for: " << opaque_sql;
    } catch (const std::runtime_error& e) {
      EXPECT_NE(std::string(e.what()).find("cannot disambiguate"),
                std::string::npos)
          << e.what();
    }
  }

  // STRUCT UNNEST range-variable alias `u` is omitted from unqualified
  // `SELECT *` (matching UnnestStarSchema), so outer `AS u` is a pure alias.
  const auto struct_star_win =
      Run("SELECT a + 1 AS u, COUNT(*) AS cnt, "
          "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
          "FROM (SELECT * FROM gs_pair, "
          "      UNNEST([STRUCT(gs_pair.id AS a, gs_pair.w AS b)]) AS u) sub "
          "GROUP BY ROLLUP(u) ORDER BY u NULLS LAST");
  const auto struct_star_const =
      Run("SELECT 1 AS u, COUNT(*) AS cnt "
          "FROM (SELECT * FROM gs_pair, "
          "      UNNEST([STRUCT(gs_pair.id AS a, gs_pair.w AS b)]) AS u) sub "
          "GROUP BY ROLLUP(u) ORDER BY u NULLS LAST");
  ASSERT_EQ(struct_star_win.size(), 3U);
  EXPECT_EQ(struct_star_win[0],
            Row({Value(int64_t{2}), Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_EQ(struct_star_win[1],
            Row({Value(int64_t{4}), Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_TRUE(struct_star_win[2][0].IsNull());
  EXPECT_EQ(struct_star_win[2][1], Value(int64_t{2}));
  EXPECT_EQ(struct_star_win[2][2], Value(int64_t{1}));
  ASSERT_EQ(struct_star_const.size(), 2U);
  EXPECT_EQ(struct_star_const[0], Row({Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_TRUE(struct_star_const[1][0].IsNull());
  EXPECT_EQ(struct_star_const[1][1], Value(int64_t{2}));
  {
    auto raw = parse_select(
        "SELECT 1 AS u, COUNT(*) AS c "
        "FROM (SELECT * FROM UNNEST([STRUCT(1 AS a, 2 AS b)]) AS u) sub "
        "GROUP BY ROLLUP(u)");
    auto* sel = dynamic_cast<SelectStatement*>(raw.get());
    ASSERT_NE(sel, nullptr);
    ASSERT_EQ(ExpandStoredGroupingSets(sel, context_.get()), Status::kSuccess);
    ASSERT_EQ(sel->UnionAll().size(), 1U);
    ASSERT_FALSE(sel->UnionAll()[0]->SelectList().empty());
    const Expression& grand_u = sel->UnionAll()[0]->SelectList()[0].expression;
    ASSERT_NE(grand_u, nullptr);
    EXPECT_EQ(grand_u->Type(), TypeTag::kConstantValue);
    EXPECT_TRUE(grand_u->AsConstantValue().GetValue().IsNull());
  }

  // ARRAY<STRUCT<x INT64>>[NULL] retains struct field `x` rather than treating
  // NULL as a scalar element, keeping COALESCE(x, 99) -> 99 on the rollup row.
  const auto null_struct_arr =
      Run("SELECT COALESCE(CAST(x AS INT64), 99) AS x, COUNT(*) AS c "
          "FROM UNNEST(ARRAY<STRUCT<x INT64>>[CAST(NULL AS STRUCT<x INT64>)]) "
          "GROUP BY ROLLUP(x)");
  ASSERT_EQ(null_struct_arr.size(), 2U);
  EXPECT_EQ(null_struct_arr[0], Row({Value(int64_t{99}), Value(int64_t{1})}));
  EXPECT_EQ(null_struct_arr[1], Row({Value(int64_t{99}), Value(int64_t{1})}));
  {
    auto raw = parse_select(
        "SELECT COALESCE(x, 99) AS x, COUNT(*) AS c "
        "FROM UNNEST(ARRAY<STRUCT<x INT64>>[NULL]) GROUP BY ROLLUP(x)");
    auto* sel = dynamic_cast<SelectStatement*>(raw.get());
    ASSERT_NE(sel, nullptr);
    ASSERT_EQ(ExpandStoredGroupingSets(sel, context_.get()), Status::kSuccess);
    ASSERT_EQ(sel->UnionAll().size(), 1U);
    ASSERT_FALSE(sel->UnionAll()[0]->SelectList().empty());
    const Expression& grand_x = sel->UnionAll()[0]->SelectList()[0].expression;
    ASSERT_NE(grand_x, nullptr);
    EXPECT_NE(grand_x->Type(), TypeTag::kConstantValue);
  }

  // Parenthesized right-hand join with deferred single-set windowed grouping
  // set expands inside `src.nested_sources` during ExpandStoredGroupingSets.
  const std::string nested_join_sql =
      "SELECT sub.a, sub.s, sub.r FROM gs_j1 JOIN ("
      "  gs_j2 JOIN ("
      "    SELECT MOD(a, 2) AS a, SUM(v) AS s, "
      "    RANK() OVER (ORDER BY SUM(v) DESC) AS r "
      "    FROM gs_mod GROUP BY GROUPING SETS ((a))"
      "  ) sub ON gs_j2.k = sub.a"
      ") ON gs_j1.k = gs_j2.k ORDER BY sub.s";
  {
    auto raw = parse_select(nested_join_sql);
    auto* sel = dynamic_cast<SelectStatement*>(raw.get());
    ASSERT_NE(sel, nullptr);
    ASSERT_EQ(sel->Sources().size(), 2U);
    ASSERT_EQ(sel->Sources()[1].nested_sources.size(), 2U);
    const auto& sub_q = sel->Sources()[1].nested_sources[1].query;
    ASSERT_NE(sub_q, nullptr);
    EXPECT_FALSE(sub_q->GroupingSets().empty());
    ASSERT_EQ(ExpandStoredGroupingSets(sel, context_.get()), Status::kSuccess);
    EXPECT_TRUE(sub_q->GroupingSets().empty());
  }
  const auto nested_join_rows = Run(nested_join_sql);
  ASSERT_EQ(nested_join_rows.size(), 2U);
  EXPECT_EQ(nested_join_rows[0],
            Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{2})}));
  EXPECT_EQ(nested_join_rows[1],
            Row({Value(int64_t{1}), Value(int64_t{20}), Value(int64_t{1})}));

  // Unnamed-field ARRAY<STRUCT<INT64, STRING>>[STRUCT(1, 'a')] falls through
  // to element fields (f1, f2), keeping COALESCE(f1, 99) -> 99 on grand total.
  const auto anon_struct_shadowed =
      Run("SELECT COALESCE(f1, 99) AS f1, COUNT(*) AS c "
          "FROM UNNEST(ARRAY<STRUCT<INT64, STRING>>[STRUCT(1, 'a')]) "
          "GROUP BY ROLLUP(f1) ORDER BY f1");
  const auto anon_struct_alias =
      Run("SELECT 1 AS k, COUNT(*) AS c "
          "FROM UNNEST(ARRAY<STRUCT<INT64, STRING>>[STRUCT(1, 'a')]) "
          "GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  ASSERT_EQ(anon_struct_shadowed.size(), 2U);
  EXPECT_EQ(anon_struct_shadowed[0],
            Row({Value(int64_t{1}), Value(int64_t{1})}));
  EXPECT_EQ(anon_struct_shadowed[1],
            Row({Value(int64_t{99}), Value(int64_t{1})}));
  ASSERT_EQ(anon_struct_alias.size(), 2U);
  EXPECT_EQ(anon_struct_alias[0], Row({Value(int64_t{1}), Value(int64_t{1})}));
  EXPECT_TRUE(anon_struct_alias[1][0].IsNull());
  EXPECT_EQ(anon_struct_alias[1][1], Value(int64_t{1}));

  // Unnamed STRUCT UNNEST does not bind bare `unnest` in FROM scope, so
  // `1 AS \`unnest\`` is a pure SELECT alias (both plain and windowed).
  const auto unnamed_struct_plain =
      Run("SELECT 1 AS `unnest`, COUNT(*) AS c "
          "FROM UNNEST([STRUCT(1 AS a, 2 AS b)]) "
          "GROUP BY ROLLUP(`unnest`) ORDER BY `unnest` NULLS LAST");
  const auto unnamed_struct_win =
      Run("SELECT 1 AS `unnest`, COUNT(*) AS c, "
          "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
          "FROM UNNEST([STRUCT(1 AS a, 2 AS b)]) "
          "GROUP BY ROLLUP(`unnest`) ORDER BY `unnest` NULLS LAST");
  ASSERT_EQ(unnamed_struct_plain.size(), 2U);
  EXPECT_EQ(unnamed_struct_plain[0],
            Row({Value(int64_t{1}), Value(int64_t{1})}));
  EXPECT_TRUE(unnamed_struct_plain[1][0].IsNull());
  EXPECT_EQ(unnamed_struct_plain[1][1], Value(int64_t{1}));
  ASSERT_EQ(unnamed_struct_win.size(), 2U);
  EXPECT_EQ(unnamed_struct_win[0],
            Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{1})}));
  EXPECT_TRUE(unnamed_struct_win[1][0].IsNull());
  EXPECT_EQ(unnamed_struct_win[1][1], Value(int64_t{1}));
  EXPECT_EQ(unnamed_struct_win[1][2], Value(int64_t{1}));

  // Qualified EXCEPT (t1.a) on unqualified `SELECT *` erases `a` from
  // guaranteed FROM names and marks `complete = false`, failing closed cleanly.
  {
    auto raw = parse_select(
        "SELECT 1 AS a, COUNT(*) AS c "
        "FROM (SELECT * EXCEPT (a) FROM gs_mod t1, gs_j1 t2) sub "
        "GROUP BY ROLLUP(a)");
    auto* sel = dynamic_cast<SelectStatement*>(raw.get());
    ASSERT_NE(sel, nullptr);
    ASSERT_EQ(sel->Sources().size(), 1U);
    ASSERT_NE(sel->Sources()[0].query, nullptr);
    auto sub_list = sel->Sources()[0].query->SelectList();
    ASSERT_EQ(sub_list.size(), 1U);
    auto mods = std::make_shared<StarModifiers>();
    mods->except_columns = {"t1.a"};
    sub_list[0].star_modifiers = std::move(mods);
    sel->Sources()[0].query->SetSelectList(std::move(sub_list));
    const Status st = ExpandStoredGroupingSets(sel, context_.get());
    EXPECT_NE(st, Status::kSuccess);
    EXPECT_NE(st.GetMessage().find("cannot disambiguate"), std::string::npos)
        << st.GetMessage();
  }

  // ExpandStoredGroupingSets descends into kLambdaExp bodies.
  {
    auto inner_raw = parse_select(
        "SELECT MOD(a, 2) AS a, SUM(v) AS s, "
        "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
        "FROM gs_mod GROUP BY GROUPING SETS ((a))");
    auto inner_sel = std::shared_ptr<SelectStatement>(
        dynamic_cast<SelectStatement*>(inner_raw.release()));
    ASSERT_NE(inner_sel, nullptr);
    ASSERT_FALSE(inner_sel->GroupingSets().empty());
    SelectStatement outer;
    outer.SetSelectList(
        {NamedExpression("lam", std::make_shared<LambdaExpression>(
                                    std::vector<std::string>{"e"},
                                    QueryExpressionExp(inner_sel)))});
    ASSERT_EQ(ExpandStoredGroupingSets(&outer, context_.get()),
              Status::kSuccess);
    EXPECT_TRUE(inner_sel->GroupingSets().empty());
  }
}

TEST_F(SqlGroupingSetsTest, GroupingSetsRoundFourAuditEdgeCases) {
  Run("CREATE TABLE gs_r4 (a INT64, v INT64, z INT64)");
  Run("INSERT INTO gs_r4 VALUES (1, 10, 100), (3, 20, 200)");

  auto parse_select = [](const std::string& sql) -> std::unique_ptr<Statement> {
    const auto parsed = GoogleSqlFrontend::Parse(sql);
    EXPECT_TRUE(parsed.ok) << sql;
    if (!parsed.ok) {
      return nullptr;
    }
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    EXPECT_TRUE(ast.HasValue()) << sql;
    if (!ast.HasValue()) {
      return nullptr;
    }
    auto stmt_or = GoogleSqlAstVisitor::Visit(*ast.Value());
    EXPECT_TRUE(stmt_or.HasValue()) << stmt_or.GetStatus().GetMessage();
    return stmt_or.HasValue() ? stmt_or.MoveValue() : nullptr;
  };

  // R3-P1-9: Qualified `u.*` over STRUCT and scalar UNNEST matches
  // UnnestStarSchema (keeps offset_alias for STRUCT and elem+offset for
  // scalar).
  const auto qual_struct_off =
      Run("SELECT MOD(off, 2) AS off, COUNT(*) AS c, "
          "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
          "FROM (SELECT u.* FROM UNNEST([STRUCT(1 AS a, 2 AS b), "
          "      STRUCT(3 AS a, 4 AS b)]) AS u WITH OFFSET AS off) sub "
          "GROUP BY ROLLUP(off) ORDER BY c, off NULLS LAST");
  const auto qual_scalar_shadow =
      Run("SELECT MOD(u, 2) AS u, COUNT(*) AS c, "
          "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
          "FROM (SELECT u.* FROM UNNEST([1, 3]) AS u WITH OFFSET AS off) sub "
          "GROUP BY ROLLUP(u) ORDER BY c, r");
  const auto qual_scalar_alias =
      Run("SELECT MOD(u, 2) AS k, COUNT(*) AS c, "
          "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
          "FROM (SELECT u.* FROM UNNEST([1, 3]) AS u WITH OFFSET AS off) sub "
          "GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  ASSERT_EQ(qual_struct_off.size(), 3U);
  EXPECT_EQ(qual_struct_off[0],
            Row({Value(int64_t{0}), Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_EQ(qual_struct_off[1],
            Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_TRUE(qual_struct_off[2][0].IsNull());
  EXPECT_EQ(qual_struct_off[2][1], Value(int64_t{2}));
  EXPECT_EQ(qual_struct_off[2][2], Value(int64_t{1}));
  ASSERT_EQ(qual_scalar_shadow.size(), 3U);
  EXPECT_EQ(qual_scalar_shadow[0],
            Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_EQ(qual_scalar_shadow[1],
            Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_TRUE(qual_scalar_shadow[2][0].IsNull());
  EXPECT_EQ(qual_scalar_shadow[2][1], Value(int64_t{2}));
  EXPECT_EQ(qual_scalar_shadow[2][2], Value(int64_t{1}));
  ASSERT_EQ(qual_scalar_alias.size(), 2U);
  EXPECT_EQ(qual_scalar_alias[0],
            Row({Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{1})}));
  EXPECT_TRUE(qual_scalar_alias[1][0].IsNull());
  EXPECT_EQ(qual_scalar_alias[1][1], Value(int64_t{2}));
  EXPECT_EQ(qual_scalar_alias[1][2], Value(int64_t{1}));

  // R3-P1-10: Braced JSON-like strings and CAST(... AS STRING) inside UNNEST
  // fail closed instead of assuming scalar, while strict scalar CAST succeeds.
  for (const std::string& braced_sql : {
           std::string("SELECT 1 AS k, COUNT(*) AS c "
                       "FROM UNNEST(['{\"a\":1}']) GROUP BY ROLLUP(k)"),
           std::string("SELECT 1 AS k, COUNT(*) AS c "
                       "FROM UNNEST([CAST('{\"a\":1}' AS STRING)]) "
                       "GROUP BY ROLLUP(k)"),
           std::string("SELECT 1 AS k, COUNT(*) AS c "
                       "FROM UNNEST([CAST(NULL AS INT64), STRUCT(1 AS x)]) "
                       "GROUP BY ROLLUP(k)"),
       }) {
    try {
      (void)Run(braced_sql);
      FAIL() << "expected fail-closed error for: " << braced_sql;
    } catch (const std::runtime_error& e) {
      EXPECT_NE(std::string(e.what()).find("cannot disambiguate"),
                std::string::npos)
          << e.what();
    }
  }
  const auto strict_scalar_cast =
      Run("SELECT 1 AS k, COUNT(*) AS c "
          "FROM UNNEST([CAST(1 AS INT64), CAST(3 AS INT64)]) AS u "
          "GROUP BY ROLLUP(k) ORDER BY k NULLS LAST");
  ASSERT_EQ(strict_scalar_cast.size(), 2U);
  EXPECT_EQ(strict_scalar_cast[0], Row({Value(int64_t{1}), Value(int64_t{2})}));
  EXPECT_TRUE(strict_scalar_cast[1][0].IsNull());
  EXPECT_EQ(strict_scalar_cast[1][1], Value(int64_t{2}));

  // R3-P1-11: REPLACE does not re-insert EXCEPTed or non-existent columns on a
  // complete star, so an outer alias with the EXCEPTed name stays a pure alias.
  {
    auto raw = parse_select(
        "SELECT 1 AS z, COUNT(*) AS c "
        "FROM (SELECT * EXCEPT (z) FROM gs_r4) sub GROUP BY ROLLUP(z)");
    auto* sel = dynamic_cast<SelectStatement*>(raw.get());
    ASSERT_NE(sel, nullptr);
    auto sub_list = sel->Sources()[0].query->SelectList();
    ASSERT_EQ(sub_list.size(), 1U);
    auto mods = std::make_shared<StarModifiers>();
    mods->except_columns = {"z"};
    mods->replace_items = {StarReplaceItem{
        .column = "z", .expression = ConstantValueExp(Value(1))}};
    sub_list[0].star_modifiers = std::move(mods);
    sel->Sources()[0].query->SetSelectList(std::move(sub_list));
    ASSERT_EQ(ExpandStoredGroupingSets(sel, context_.get()), Status::kSuccess);
    ASSERT_EQ(sel->UnionAll().size(), 1U);
    const Expression& grand_z = sel->UnionAll()[0]->SelectList()[0].expression;
    ASSERT_NE(grand_z, nullptr);
    EXPECT_EQ(grand_z->Type(), TypeTag::kConstantValue);
    EXPECT_TRUE(grand_z->AsConstantValue().GetValue().IsNull());
  }

  // R3-P1-12: TABLESAMPLE WITH WEIGHT exposes `weight` (and explicit alias) in
  // FROM scope and `SELECT *`.
  const auto sample_default_weight =
      Run("SELECT COALESCE(weight, 99.0) AS weight, COUNT(*) AS c "
          "FROM gs_r4 TABLESAMPLE BERNOULLI (100 PERCENT) WITH WEIGHT "
          "GROUP BY ROLLUP(weight) ORDER BY weight");
  const auto sample_aliased_weight =
      Run("SELECT COALESCE(w, 99.0) AS w, COUNT(*) AS c "
          "FROM (SELECT * FROM gs_r4 TABLESAMPLE BERNOULLI (100 PERCENT) "
          "      WITH WEIGHT AS w) sub GROUP BY ROLLUP(w) ORDER BY w");
  ASSERT_EQ(sample_default_weight.size(), 2U);
  EXPECT_EQ(sample_default_weight[0],
            Row({Value(double{1.0}), Value(int64_t{2})}));
  EXPECT_EQ(sample_default_weight[1],
            Row({Value(double{99.0}), Value(int64_t{2})}));
  ASSERT_EQ(sample_aliased_weight.size(), 2U);
  EXPECT_EQ(sample_aliased_weight[0],
            Row({Value(double{1.0}), Value(int64_t{2})}));
  EXPECT_EQ(sample_aliased_weight[1],
            Row({Value(double{99.0}), Value(int64_t{2})}));

  // R3-P2-2: Balanced STRUCT<...> fallback parses parameterized DECIMAL(5,1)
  // and JSON fields on NULL-only typed struct arrays.
  for (const std::string& struct_sql : {
           std::string("SELECT COALESCE(b, 99) AS b, COUNT(*) AS c "
                       "FROM UNNEST(ARRAY<STRUCT<a DECIMAL(5, 1), b INT64>>"
                       "[NULL]) GROUP BY ROLLUP(b)"),
           std::string("SELECT COALESCE(b, 99) AS b, COUNT(*) AS c "
                       "FROM UNNEST(ARRAY<STRUCT<a JSON, b INT64>>[NULL]) "
                       "GROUP BY ROLLUP(b)"),
       }) {
    auto raw = parse_select(struct_sql);
    auto* sel = dynamic_cast<SelectStatement*>(raw.get());
    ASSERT_NE(sel, nullptr);
    ASSERT_EQ(ExpandStoredGroupingSets(sel, context_.get()), Status::kSuccess);
    ASSERT_EQ(sel->UnionAll().size(), 1U);
    const Expression& grand_b = sel->UnionAll()[0]->SelectList()[0].expression;
    ASSERT_NE(grand_b, nullptr);
    EXPECT_NE(grand_b->Type(), TypeTag::kConstantValue) << struct_sql;
  }

  // R3-P2-3: Single-set windowed qualified identity `t.a AS a` over an opaque
  // FROM source (`UNION ALL BY NAME`) executes without false-positive
  // rejection.
  const auto opaque_qual_id =
      Run("SELECT t.a AS a, COUNT(*) AS c, "
          "RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
          "FROM (SELECT a, v FROM gs_r4 UNION ALL BY NAME "
          "      SELECT v, a FROM gs_r4) t "
          "GROUP BY GROUPING SETS ((a)) ORDER BY a");
  ASSERT_EQ(opaque_qual_id.size(), 2U);
  EXPECT_EQ(opaque_qual_id[0],
            Row({Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{1})}));
  EXPECT_EQ(opaque_qual_id[1],
            Row({Value(int64_t{3}), Value(int64_t{2}), Value(int64_t{1})}));

  // R3-P2-4: ExpandStoredGroupingSets visits deferred grouping-set subqueries
  // inside TableSampleSpec (size, repeatable_seed, partition_by).
  {
    auto make_deferred = [&]() -> std::shared_ptr<SelectStatement> {
      auto raw = parse_select(
          "SELECT MOD(a, 2) AS a, SUM(v) AS s, "
          "RANK() OVER (ORDER BY SUM(v) DESC) AS r "
          "FROM gs_r4 GROUP BY GROUPING SETS ((a))");
      return std::shared_ptr<SelectStatement>(
          dynamic_cast<SelectStatement*>(raw.release()));
    };
    auto s_size = make_deferred();
    auto s_seed = make_deferred();
    auto s_part = make_deferred();
    ASSERT_NE(s_size, nullptr);
    ASSERT_NE(s_seed, nullptr);
    ASSERT_NE(s_part, nullptr);
    ASSERT_FALSE(s_size->GroupingSets().empty());
    ASSERT_FALSE(s_seed->GroupingSets().empty());
    ASSERT_FALSE(s_part->GroupingSets().empty());
    SelectStatement outer;
    SelectSource src("gs_r4", "gs_r4");
    TableSampleSpec spec;
    spec.size = QueryExpressionExp(s_size);
    spec.repeatable_seed = QueryExpressionExp(s_seed);
    spec.partition_by.push_back(QueryExpressionExp(s_part));
    src.sample = std::move(spec);
    outer.SetSources({std::move(src)});
    outer.SetSelectList({NamedExpression("a", ColumnValueExp("a"))});
    ASSERT_EQ(ExpandStoredGroupingSets(&outer, context_.get()),
              Status::kSuccess);
    EXPECT_TRUE(s_size->GroupingSets().empty());
    EXPECT_TRUE(s_seed->GroupingSets().empty());
    EXPECT_TRUE(s_part->GroupingSets().empty());
  }
}

}  // namespace tinylamb
