/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Live SQL regressions for the SargSet-based Stage 1b RBO reasoning:
// inequality bound transfer across inner joins (`tree_equivalence_propagate`)
// and SargSet predicate pull-up redundancy / contradiction
// (`simplify_selections_and_joins`).

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "plan/cascades.hpp"
#include "plan/normalize/logical_tree.hpp"
#include "plan/normalize/rbo_passes.hpp"
#include "query/sql_engine.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

class SargSql {
 public:
  SargSql() {
    auto db = Database::Create("rbo_sarg_propagation_test-" + RandomString());
    EXPECT_TRUE(db.HasValue());
    if (db.HasValue()) {
      db_ = db.MoveValue();
    }
  }

  void Exec(const std::string& sql) {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    StatusOr<QueryResult> r = engine.Execute(ctx, sql);
    ASSERT_TRUE(r.HasValue()) << sql << " -> " << r.GetStatus().GetMessage();
    r.Value().ForEach([](const Row&) {});
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess) << sql;
  }

  std::vector<Row> Query(const std::string& sql) {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    std::vector<Row> rows;
    StatusOr<QueryResult> r = engine.Execute(ctx, sql);
    EXPECT_TRUE(r.HasValue()) << sql << " -> " << r.GetStatus().GetMessage();
    if (r.HasValue()) {
      r.Value().ForEach([&](const Row& row) { rows.push_back(row); });
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
    return rows;
  }

  int64_t Count(const std::string& sql) {
    const std::vector<Row> rows = Query(sql);
    if (rows.size() != 1 || rows[0].values_.empty()) {
      ADD_FAILURE() << sql;
      return -1;
    }
    return rows[0].values_[0].value.int_value;
  }

  StatusOr<std::vector<Row>> TryQuery(const std::string& sql) {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    StatusOr<QueryResult> r = engine.Execute(ctx, sql);
    if (!r.HasValue()) {
      const Status st = r.GetStatus();
      (void)ctx.txn_.Abort();
      return st;
    }
    std::vector<Row> rows;
    r.Value().ForEach([&](const Row& row) { rows.push_back(row); });
    const Status st = r.Value().GetStatus();
    (void)ctx.txn_.Abort();
    if (st != Status::kSuccess) {
      return st;
    }
    return rows;
  }

  std::string Explain(const std::string& sql) {
    std::string text;
    for (const Row& row : Query("EXPLAIN " + sql)) {
      for (const Value& v : row.values_) {
        text += v.AsString();
        text += "\n";
      }
    }
    return text;
  }

 private:
  std::unique_ptr<Database> db_;
};

// Values 0..11 plus NULL for every table.
std::vector<std::optional<int64_t>> Domain() {
  std::vector<std::optional<int64_t>> out;
  for (int64_t v = 0; v <= 11; ++v) {
    out.emplace_back(v);
  }
  out.emplace_back(std::nullopt);
  return out;
}

void FillTable(SargSql& sql, const std::string& name, const std::string& type) {
  sql.Exec("CREATE TABLE " + name + " (pk INT64 NOT NULL PRIMARY KEY, id " +
           type + ");");
  std::string insert = "INSERT INTO " + name + " VALUES ";
  int64_t pk = 0;
  for (const auto& v : Domain()) {
    insert += (pk == 0 ? "(" : ", (") + std::to_string(pk) + ", " +
              (v ? std::to_string(*v) : std::string("NULL")) + ")";
    ++pk;
  }
  sql.Exec(insert + ";");
}

int64_t Brute(auto pred) {
  int64_t n = 0;
  for (const auto& a : Domain()) {
    for (const auto& b : Domain()) {
      n += (a && b && pred(*a, *b)) ? 1 : 0;
    }
  }
  return n;
}

TEST(RboSargPropagationTest, InequalityBoundsCrossInnerJoin) {
  SargSql sql;
  FillTable(sql, "a", "INT64");
  FillTable(sql, "b", "INT64");
  const std::string q1 =
      "SELECT COUNT(*) FROM a JOIN b ON a.id < b.id WHERE b.id <= 5";
  const std::string q2 =
      "SELECT COUNT(*) FROM a JOIN b ON a.id <= b.id WHERE a.id > 7";
  const std::string q3 =
      "SELECT COUNT(*) FROM a JOIN b ON b.id > a.id WHERE b.id IN (3, 6)";
  const std::string q4 =
      "SELECT COUNT(*) FROM a JOIN b ON a.id < b.id WHERE b.id <= 5 AND "
      "a.id >= 5";
  // Derived-table boundary: an unflattened derived table stays an opaque
  // kDerivedPlan leaf (not a unique scan slot), so only results are pinned.
  const std::string q5 =
      "SELECT COUNT(*) FROM a JOIN (SELECT id FROM b WHERE id <= 5) d ON "
      "a.id < d.id";

  const int64_t c1 = sql.Count(q1);
  const int64_t c2 = sql.Count(q2);
  const int64_t c3 = sql.Count(q3);
  const int64_t c4 = sql.Count(q4);
  const int64_t c5 = sql.Count(q5);
  const std::string p1 = sql.Explain(q1);
  const std::string p2 = sql.Explain(q2);

  EXPECT_EQ(c1, Brute([](int64_t x, int64_t y) { return x < y && y <= 5; }));
  EXPECT_EQ(c2, Brute([](int64_t x, int64_t y) { return x <= y && x > 7; }));
  EXPECT_EQ(c3, Brute([](int64_t x, int64_t y) {
              return y > x && (y == 3 || y == 6);
            }));
  EXPECT_EQ(c4, 0);
  EXPECT_EQ(c5, Brute([](int64_t x, int64_t y) { return x < y && y <= 5; }));
  EXPECT_NE(p1.find("a.id < 5"), std::string::npos) << p1;
  EXPECT_NE(p2.find("b.id > 7"), std::string::npos) << p2;
}

TEST(RboSargPropagationTest, InequalityBoundsFailClosed) {
  SargSql sql;
  FillTable(sql, "a", "INT64");
  FillTable(sql, "b", "INT64");
  FillTable(sql, "d", "DOUBLE");
  // LEFT JOIN: the null-supplying side must keep all its rows.
  const std::string left =
      "SELECT COUNT(*) FROM a LEFT JOIN b ON a.id < b.id AND b.id <= 5";
  // DOUBLE is not an exact SargDomain (NaN / -0.0).
  const std::string dbl =
      "SELECT COUNT(*) FROM d JOIN b ON d.id < b.id WHERE b.id <= 5";

  const int64_t c_left = sql.Count(left);
  const int64_t c_dbl = sql.Count(dbl);
  const std::string p_left = sql.Explain(left);
  const std::string p_dbl = sql.Explain(dbl);

  int64_t want_left = 0;
  for (const auto& x : Domain()) {
    int64_t matches = 0;
    for (const auto& y : Domain()) {
      matches += (x && y && *x < *y && *y <= 5) ? 1 : 0;
    }
    want_left += matches == 0 ? 1 : matches;
  }
  EXPECT_EQ(c_left, want_left);
  EXPECT_EQ(c_dbl, Brute([](int64_t x, int64_t y) { return x < y && y <= 5; }));
  EXPECT_EQ(p_left.find("a.id < 5"), std::string::npos) << p_left;
  EXPECT_EQ(p_dbl.find("d.id < 5"), std::string::npos) << p_dbl;
}

TEST(RboSargPropagationTest, PullUpSargContainmentAndContradiction) {
  SargSql sql;
  FillTable(sql, "a", "INT64");
  FillTable(sql, "b", "INT64");
  const std::string grouped =
      "SELECT COUNT(*) FROM (SELECT id, COUNT(*) AS c FROM a WHERE id >= 2 "
      "AND id <= 6 GROUP BY id) g WHERE id >= 1";
  const std::string uni =
      "SELECT COUNT(*) FROM (SELECT id FROM a WHERE id < 3 UNION ALL SELECT "
      "id FROM b WHERE id > 8) u WHERE id <> 5";
  const std::string uni_false =
      "SELECT COUNT(*) FROM (SELECT id FROM a WHERE id < 3 UNION ALL SELECT "
      "id FROM b WHERE id > 8) u WHERE id IN (5, 6)";
  const std::string proj_false =
      "SELECT COUNT(*) FROM (SELECT id FROM a WHERE id < 5) s WHERE id > 7";
  // One unconstrained branch: nothing is guaranteed for the union output.
  const std::string uni_open =
      "SELECT COUNT(*) FROM (SELECT id FROM a WHERE id < 3 UNION ALL SELECT "
      "id FROM b) u WHERE id <> 5";

  const int64_t c_grouped = sql.Count(grouped);
  const int64_t c_uni = sql.Count(uni);
  const int64_t c_uni_false = sql.Count(uni_false);
  const int64_t c_proj_false = sql.Count(proj_false);
  const int64_t c_uni_open = sql.Count(uni_open);
  const std::string p_grouped = sql.Explain(grouped);
  const std::string p_uni = sql.Explain(uni);
  const std::string p_uni_false = sql.Explain(uni_false);
  const std::string p_uni_open = sql.Explain(uni_open);

  int64_t want_uni = 0;
  int64_t want_open = 0;
  for (const auto& v : Domain()) {
    want_uni += (v && *v < 3) ? 1 : 0;
    want_uni += (v && *v > 8) ? 1 : 0;
    want_open += (v && *v < 3) ? 1 : 0;
    want_open += (v && *v != 5) ? 1 : 0;
  }
  EXPECT_EQ(c_grouped, 5);
  EXPECT_EQ(c_uni, want_uni);
  EXPECT_EQ(c_uni_false, 0);
  EXPECT_EQ(c_proj_false, 0);
  EXPECT_EQ(c_uni_open, want_open);
  EXPECT_EQ(p_grouped.find(">= 1"), std::string::npos) << p_grouped;
  EXPECT_EQ(p_uni.find("!= 5"), std::string::npos) << p_uni;
  EXPECT_NE(p_uni_false.find("EmptyResult"), std::string::npos) << p_uni_false;
  EXPECT_NE(p_uni_open.find("!= 5"), std::string::npos) << p_uni_open;
}

TEST(RboSargPropagationTest, PullUpFailsClosedOnCaseInsensitiveCollation) {
  SargSql sql;
  sql.Exec(
      "CREATE TABLE c (pk INT64 NOT NULL PRIMARY KEY, s STRING COLLATE "
      "'und:ci');");
  sql.Exec("INSERT INTO c VALUES (0, 'abc'), (1, 'ABC'), (2, 'x'), (3, NULL);");
  const std::string grouped =
      "SELECT COUNT(*) FROM (SELECT s, COUNT(*) AS n FROM c WHERE s = 'abc' "
      "GROUP BY s) g WHERE s = 'ABC'";
  const std::string uni =
      "SELECT COUNT(*) FROM (SELECT s FROM c WHERE s = 'abc' UNION ALL SELECT "
      "s FROM c WHERE s = 'x') u WHERE s IN ('ABC', 'X')";

  const int64_t c_grouped = sql.Count(grouped);
  const int64_t c_uni = sql.Count(uni);

  EXPECT_EQ(c_grouped, 1);
  EXPECT_EQ(c_uni, 3);
}

TEST(RboSargPropagationTest, HavingFilterPushdownPreservesLeftToRightErrors) {
  SargSql sql;
  sql.Exec("CREATE TABLE ht (k INT64, x INT64);");
  sql.Exec("INSERT INTO ht VALUES (0, -5), (1, 10);");

  // Preceding potentially-throwing conjunct `(1 / k > 0)` blocks
  // `aggregate_filter_disjunction_pushdown` (note: runtime `WHERE`/`HAVING`
  // uses `EvaluateConjunctsTolerant` per docs/ir/70-pipeline-ir-v0.1.md §8.17,
  // so verify the optimizer does NOT push `ht.x > 0` below HashAggregate).
  const std::string unsafe_prefix_sql =
      "SELECT k, COUNT(*) FILTER (WHERE x > 0) FROM ht GROUP BY k "
      "HAVING (1 / k > 0) AND COUNT(*) FILTER (WHERE x > 0) > 0";
  const std::string unsafe_plan = sql.Explain(unsafe_prefix_sql);
  EXPECT_EQ(unsafe_plan.find("Selection: (ht.x > 0)"), std::string::npos)
      << unsafe_plan;
  EXPECT_EQ(unsafe_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << unsafe_plan;

  // Empty-group NULL (`SUM > 0`) followed by potentially-throwing conjunct must
  // also block pushdown.
  const std::string null_then_throw =
      "SELECT k, SUM(x) FILTER (WHERE x > 0) FROM ht GROUP BY k "
      "HAVING SUM(x) FILTER (WHERE x > 0) > 0 AND (1 / k > 0)";
  const std::string null_plan = sql.Explain(null_then_throw);
  EXPECT_EQ(null_plan.find("Selection: (ht.x > 0)"), std::string::npos)
      << null_plan;
  EXPECT_EQ(null_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << null_plan;

  // Reversed order (strict FALSE on empty group comes first) still pushes down.
  const std::string reversed_sql =
      "SELECT k, COUNT(*) FILTER (WHERE x > 0) FROM ht GROUP BY k "
      "HAVING COUNT(*) FILTER (WHERE x > 0) > 0 AND (1 / k > 0)";
  const auto rev_rows = sql.Query(reversed_sql);
  const std::string rev_plan = sql.Explain(reversed_sql);
  ASSERT_EQ(rev_rows.size(), 1U);
  EXPECT_EQ(rev_rows[0].values_[0], Value(int64_t{1}));
  EXPECT_EQ(rev_rows[0].values_[1], Value(int64_t{1}));
  EXPECT_NE(rev_plan.find("Selection: (ht.x > 0)"), std::string::npos)
      << rev_plan;
  EXPECT_NE(rev_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << rev_plan;

  // Safe preceding conjunct (`k > 0`) still allows pushdown.
  const std::string safe_prefix_sql =
      "SELECT k, COUNT(*) FILTER (WHERE x > 0) FROM ht GROUP BY k "
      "HAVING k > 0 AND COUNT(*) FILTER (WHERE x > 0) > 0";
  const std::string safe_plan = sql.Explain(safe_prefix_sql);
  EXPECT_NE(safe_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << safe_plan;
}

TEST(RboSargPropagationTest, PullUpContradictionPreservesInnerSubtreeErrors) {
  SargSql sql;
  sql.Exec("CREATE TABLE pt (id INT64 PRIMARY KEY, a INT64);");
  sql.Exec("INSERT INTO pt VALUES (1, 6), (2, 7);");

  const std::string lim_sql =
      "SELECT * FROM (SELECT id, a FROM pt WHERE a > 5 AND 1 / (a - 6) > 0 "
      "LIMIT 10) s WHERE s.a < 2";
  EXPECT_FALSE(sql.TryQuery(lim_sql).HasValue()) << sql.Explain(lim_sql);

  const std::string grp_sql =
      "SELECT * FROM (SELECT a, COUNT(1 / (a - 6)) AS c FROM pt WHERE a > 5 "
      "GROUP BY a LIMIT 10) s WHERE s.a < 2";
  EXPECT_FALSE(sql.TryQuery(grp_sql).HasValue()) << sql.Explain(grp_sql);

  const std::string win_sql =
      "SELECT * FROM (SELECT a, SUM(1 / (a - 6)) OVER () AS w FROM pt "
      "WHERE a > 5) s WHERE s.a < 2";
  EXPECT_FALSE(sql.TryQuery(win_sql).HasValue()) << sql.Explain(win_sql);

  const std::string safe_sql =
      "SELECT * FROM (SELECT id, a FROM pt WHERE a > 5 LIMIT 10) s "
      "WHERE s.a < 2";
  EXPECT_TRUE(sql.Query(safe_sql).empty());
  EXPECT_NE(sql.Explain(safe_sql).find("EmptyResult"), std::string::npos)
      << sql.Explain(safe_sql);
}

TEST(RboSargPropagationTest, OneSidedExprEquiJoinPromotionAndOverflowSafety) {
  SargSql sql;
  sql.Exec(
      "CREATE TABLE ej_a (id INT64 PRIMARY KEY, s STRING, w INT64, "
      "w32 INT32);");
  sql.Exec(
      "CREATE TABLE ej_b (id INT64 PRIMARY KEY, s STRING, w INT64, "
      "w32 INT32);");
  sql.Exec("INSERT INTO ej_a VALUES (1, 'foo', 100, 100), (2, 'bar', 0, 0);");
  sql.Exec(
      "INSERT INTO ej_b VALUES (10, 'FOO', 152, 152), (11, 'baz', NULL, 52);");

  // Safe string expression: promoted to hash equi-join key, and SELECT * hides
  // the synthetic `$ejk_` column.
  const std::string lower_sql =
      "SELECT * FROM ej_a a JOIN ej_b b ON a.s = LOWER(b.s)";
  const std::string lower_plan = sql.Explain(lower_sql);
  const auto lower_rows = sql.Query(lower_sql);
  EXPECT_NE(lower_plan.find("$ejk_"), std::string::npos) << lower_plan;
  ASSERT_EQ(lower_rows.size(), 1U);
  EXPECT_EQ(lower_rows[0].values_.size(), 8U);
  EXPECT_EQ(lower_rows[0].values_[0], Value(int64_t{1}));

  // SAFE_SUBTRACT: promoted and returns NULL on INT64_MIN without throwing.
  const std::string safe_sub_sql =
      "SELECT a.id, b.id FROM ej_a a JOIN ej_b b "
      "ON a.w = SAFE_SUBTRACT(b.w, 52)";
  const std::string safe_sub_plan = sql.Explain(safe_sub_sql);
  const auto safe_sub_rows = sql.Query(safe_sub_sql);
  EXPECT_NE(safe_sub_plan.find("$ejk_"), std::string::npos) << safe_sub_plan;
  ASSERT_EQ(safe_sub_rows.size(), 1U);
  EXPECT_EQ(safe_sub_rows[0].values_[0], Value(int64_t{1}));
  EXPECT_EQ(safe_sub_rows[0].values_[1], Value(int64_t{10}));

  // INT32 subtraction cannot overflow INT64 -> promoted.
  const std::string i32_sql =
      "SELECT a.id, b.id FROM ej_a a JOIN ej_b b ON a.w = b.w32 - 52 "
      "ORDER BY a.id";
  const std::string i32_plan = sql.Explain(i32_sql);
  const auto i32_rows = sql.Query(i32_sql);
  EXPECT_NE(i32_plan.find("$ejk_"), std::string::npos) << i32_plan;
  ASSERT_EQ(i32_rows.size(), 2U);

  // Bounded INT64 subtraction (via WHERE b.w >= 0) -> promoted.
  const std::string bounded_sql =
      "SELECT a.id, b.id FROM ej_a a JOIN ej_b b "
      "ON a.w = b.w - 52 WHERE b.w >= 0";
  const std::string bounded_plan = sql.Explain(bounded_sql);
  const auto bounded_rows = sql.Query(bounded_sql);
  EXPECT_NE(bounded_plan.find("$ejk_"), std::string::npos) << bounded_plan;
  ASSERT_EQ(bounded_rows.size(), 1U);

  // Unbounded INT64 subtraction with INT64_MIN must NOT be pre-projected:
  // when no row matches the first equi-key, it must NOT throw; when a row
  // matches, it MUST still throw integer overflow.
  sql.Exec("CREATE TABLE ej_ov_a (k INT64, w INT64);");
  sql.Exec("CREATE TABLE ej_ov_b (k INT64, w INT64);");
  sql.Exec("INSERT INTO ej_ov_a VALUES (1, 100);");
  sql.Exec("INSERT INTO ej_ov_b VALUES (2, -9223372036854775808);");
  const std::string ov_sql =
      "SELECT a.k FROM ej_ov_a a JOIN ej_ov_b b "
      "ON a.k = b.k AND a.w = b.w - 52";
  EXPECT_EQ(sql.Explain(ov_sql).find("$ejk_"), std::string::npos)
      << sql.Explain(ov_sql);
  EXPECT_TRUE(sql.Query(ov_sql).empty());

  sql.Exec("INSERT INTO ej_ov_a VALUES (2, 100);");
  EXPECT_FALSE(sql.TryQuery(ov_sql).HasValue());

  // ROW_NUMBER() >= 1 proves `rn - 1` cannot underflow INT64 -> promoted.
  const std::string rn_sql =
      "SELECT x.id, y.id FROM "
      "(SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM ej_a) x "
      "JOIN "
      "(SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM ej_b) y "
      "ON x.rn = y.rn - 1";
  const std::string rn_plan = sql.Explain(rn_sql);
  const auto rn_rows = sql.Query(rn_sql);
  EXPECT_NE(rn_plan.find("$ejk_"), std::string::npos) << rn_plan;
  ASSERT_EQ(rn_rows.size(), 1U);
  EXPECT_EQ(rn_rows[0].values_[0], Value(int64_t{1}));
  EXPECT_EQ(rn_rows[0].values_[1], Value(int64_t{11}));

  // Multi-ref CTE self-join (TPC-DS q47/q57 shape) also inherits ROW_NUMBER()
  // lower bound across kCteAnchor/kCteProducer.
  const std::string cte_rn_sql =
      "WITH v AS (SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM ej_a) "
      "SELECT x.id, y.id FROM v x JOIN v y ON x.rn = y.rn - 1";
  const std::string cte_rn_plan = sql.Explain(cte_rn_sql);
  const auto cte_rn_rows = sql.Query(cte_rn_sql);
  EXPECT_NE(cte_rn_plan.find("$ejk_"), std::string::npos) << cte_rn_plan;
  ASSERT_EQ(cte_rn_rows.size(), 1U);
  EXPECT_EQ(cte_rn_rows[0].values_[0], Value(int64_t{1}));
  EXPECT_EQ(cte_rn_rows[0].values_[1], Value(int64_t{2}));

  // Volatile and division-by-zero expressions are NEVER promoted.
  const std::string vol_sql =
      "SELECT a.id FROM ej_a a JOIN ej_b b ON a.w = b.w + CAST(RAND() AS "
      "INT64)";
  EXPECT_EQ(sql.Explain(vol_sql).find("$ejk_"), std::string::npos);
  const std::string div_sql =
      "SELECT a.id FROM ej_a a JOIN ej_b b ON a.w = 100 / b.w";
  EXPECT_EQ(sql.Explain(div_sql).find("$ejk_"), std::string::npos);
}

TEST(RboSargPropagationTest, WindowRankingLimitSlotPropagatesForMixedRanking) {
  SargSql sql;
  sql.Exec("CREATE TABLE win_t (id INT64 PRIMARY KEY, k INT64, v INT64);");
  sql.Exec(
      "INSERT INTO win_t VALUES "
      "(1, 1, -1), (2, 1, 10), (3, 1, 10), (4, 1, 20), (5, 1, 30), "
      "(6, 1, 40), (7, 1, 50), (8, 2, 10), (9, 2, 10), (10, 2, 10), "
      "(11, 2, 10), (12, 2, 10), (13, 2, 10);");

  const std::string rn_sql =
      "SELECT k, v, rn, rk FROM ("
      "  SELECT k, v,"
      "         ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn,"
      "         RANK() OVER (PARTITION BY k ORDER BY v) AS rk"
      "  FROM win_t"
      ") s WHERE rn <= 5 AND v > 0 ORDER BY k, rn;";
  const std::string rn_plan = sql.Explain(rn_sql);
  EXPECT_NE(rn_plan.find("ranking_limit(slot=0,limit=5)"), std::string::npos)
      << rn_plan;
  const auto rn_rows = sql.Query(rn_sql);
  ASSERT_EQ(rn_rows.size(), 9U);
  EXPECT_EQ(rn_rows[0].values_[0], Value(int64_t{1}));
  EXPECT_EQ(rn_rows[0].values_[2], Value(int64_t{2}));
  EXPECT_EQ(rn_rows[0].values_[3], Value(int64_t{2}));

  // Filtering on the second ranking call (`rk`, slot 1) preserves ties via
  // RANK.
  const std::string rk_sql =
      "SELECT k, v, rn, rk FROM ("
      "  SELECT k, v,"
      "         ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn,"
      "         RANK() OVER (PARTITION BY k ORDER BY v) AS rk"
      "  FROM win_t"
      ") s WHERE rk <= 1 AND v > 0 ORDER BY k, rn;";
  const std::string rk_plan = sql.Explain(rk_sql);
  EXPECT_NE(rk_plan.find("ranking_limit(slot=1,limit=1)"), std::string::npos)
      << rk_plan;
  const auto rk_rows = sql.Query(rk_sql);
  EXPECT_EQ(rk_rows.size(), 6U);
}

TEST(RboSargPropagationTest, GroupedCteRankMinusOnePromotesToEquiJoinKey) {
  SargSql sql;
  sql.Exec("CREATE TABLE sales_rn (k INT64, m INT64, v INT64);");
  sql.Exec(
      "INSERT INTO sales_rn VALUES (1, 1, 10), (1, 1, 5), (1, 2, 20), "
      "(1, 3, 30), (2, 1, 7), (2, 2, 9);");

  const std::string q_sql =
      "WITH v1 AS ("
      "  SELECT k, m, SUM(v) AS s, "
      "         RANK() OVER (PARTITION BY k ORDER BY m) AS rn "
      "  FROM sales_rn GROUP BY k, m"
      ") "
      "SELECT a.k, a.s, b.s FROM v1 a JOIN v1 b "
      "ON a.k = b.k AND a.rn = b.rn - 1 "
      "ORDER BY a.k, a.s";
  const std::string plan = sql.Explain(q_sql);
  const auto rows = sql.Query(q_sql);
  EXPECT_NE(plan.find("$ejk_"), std::string::npos) << plan;
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0].values_[0], Value(int64_t{1}));
  EXPECT_EQ(rows[0].values_[1], Value(int64_t{15}));
  EXPECT_EQ(rows[0].values_[2], Value(int64_t{20}));
  EXPECT_EQ(rows[1].values_[0], Value(int64_t{1}));
  EXPECT_EQ(rows[1].values_[1], Value(int64_t{20}));
  EXPECT_EQ(rows[1].values_[2], Value(int64_t{30}));
  EXPECT_EQ(rows[2].values_[0], Value(int64_t{2}));
  EXPECT_EQ(rows[2].values_[1], Value(int64_t{7}));
  EXPECT_EQ(rows[2].values_[2], Value(int64_t{9}));

  // Materialized/derived CTE path (q47/q57 shape: outer v2 CTE + ordinal ORDER
  // BY + LIMIT) also preserves RANK() >= 1 through LO::kDerivedPlan.
  const std::string q_mat =
      "WITH v1 AS ("
      "  SELECT k, m, SUM(v) AS s, "
      "         RANK() OVER (PARTITION BY k ORDER BY m) AS rn "
      "  FROM sales_rn GROUP BY k, m"
      "), v2 AS ("
      "  SELECT a.k, a.s AS sa, b.s AS sb FROM v1 a, v1 b "
      "  WHERE a.k = b.k AND a.rn = b.rn - 1"
      ") "
      "SELECT * FROM v2 ORDER BY sb - sa, 1 LIMIT 10";
  const std::string plan_mat = sql.Explain(q_mat);
  EXPECT_NE(plan_mat.find("$ejk_"), std::string::npos) << plan_mat;
  EXPECT_EQ(sql.Query(q_mat).size(), 3U);
}

TEST(RboSargPropagationTest,
     SwappedCteConsumerMapsBoundsPositionallyInEquiJoinPromotion) {
  auto contains_ejk = [](auto&& self, const normalize::LogicalNode* n) -> bool {
    if (!n) return false;
    for (const auto& ne : n->expr.target_list) {
      if (ne.name.starts_with("$ejk_")) return true;
    }
    for (const auto& k : n->kids) {
      if (self(self, k.get())) return true;
    }
    return false;
  };
  auto run_join = [&](const std::string& cte_col,
                      bool arity_mismatch = false) -> bool {
    cascades::Memo memo;
    Schema t_sc("t", {Column(ColumnName("t", "k"), ValueType::kInt64),
                      Column(ColumnName("t", "x"), ValueType::kInt64),
                      Column(ColumnName("t", "y"), ValueType::kInt64)});
    Schema a_sc("a", {Column(ColumnName("a", "k"), ValueType::kInt64),
                      Column(ColumnName("a", "v"), ValueType::kInt64)});
    Schema cte_sc =
        arity_mismatch
            ? Schema("c", {Column(ColumnName("c", "k"), ValueType::kInt64),
                           Column(ColumnName("c", "x"), ValueType::kInt64)})
            : Schema("c", {Column(ColumnName("c", "k"), ValueType::kInt64),
                           Column(ColumnName("c", "y"), ValueType::kInt64),
                           Column(ColumnName("c", "x"), ValueType::kInt64)});
    memo.SetTableSchemas({{"t", t_sc}, {"a", a_sc}, {"c", cte_sc}});

    auto scan_t = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = "t"},
        {}, {"t"});
    scan_t->scan_filter =
        BinaryExpressionExp(ColumnValueExp(ColumnName("t", "x")),
                            BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(int64_t{0})));
    auto prod = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kCteProducer,
            .cte_name = "cte",
            .cte_id = 1},
        std::move(scan_t), "prod");
    auto cons = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kCteConsumer,
            .output_schema = cte_sc,
            .cte_name = "cte",
            .cte_id = 1},
        {}, {"c"});
    auto scan_a = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = "a"},
        {}, {"a"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(std::move(scan_a));
    jkids.push_back(std::move(cons));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("a", "v")), BinaryOperation::kEquals,
                BinaryExpressionExp(ColumnValueExp(ColumnName("c", cte_col)),
                                    BinaryOperation::kSubtract,
                                    ConstantValueExp(Value(int64_t{1})))),
            .join_type = 0},
        std::move(jkids), {"a", "c"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(join));
    auto anchor = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kCteAnchor,
            .cte_name = "cte",
            .cte_id = 1},
        std::move(akids), {"a", "c"});

    normalize::LogicalTree tree;
    tree.root = std::move(anchor);
    tree.context_memo = &memo;
    normalize::RboOptions opts;
    for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
      if (name != "simplify_projections") {
        opts.disabled_passes.insert(name);
      }
    }
    auto st = normalize::NormalizeLogicalTree(tree, opts);
    EXPECT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    return contains_ejk(contains_ejk, tree.root.get());
  };

  // c.x sits at position 2 (producer t.y, unbounded) -> MUST NOT promote.
  EXPECT_FALSE(run_join("x"));
  // c.y sits at position 1 (producer t.x >= 0, bounded) -> MAY promote.
  EXPECT_TRUE(run_join("y"));
  // Arity mismatch between consumer output_schema and producer -> fail-closed.
  EXPECT_FALSE(run_join("x", /*arity_mismatch=*/true));
}

TEST(RboSargPropagationTest, SubtreeSafeToDropChecksSetOpBranchDomains) {
  auto make_scan = [](const char* rel, const Schema& sc) {
    return normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan,
            .table = rel,
            .output_schema = sc},
        {}, {rel});
  };
  auto check_setop = [&](cascades::LogicalOperator op, const Schema& s1,
                         const Schema& s2, const Schema& out_sc = {}) {
    cascades::Memo memo;
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(make_scan("t1", s1));
    kids.push_back(make_scan("t2", s2));
    auto node = normalize::MakeLogicalNode(
        cascades::LogicalExpression{.operation = op, .output_schema = out_sc},
        std::move(kids), {"t1", "t2"});
    return normalize::LogicalSubtreeSafeToDrop(memo, *node);
  };

  Schema i64_sc("s", {Column("c", ValueType::kInt64)});
  Column u64_col("c", ValueType::kInt64);
  u64_col.SetUnsigned(true);
  Schema u64_sc("s", {u64_col});
  Schema date_sc("s", {Column("c", ValueType::kDate)});
  Schema str_sc("s", {Column("c", ValueType::kVarChar)});
  Schema two_sc(
      "s", {Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  Schema empty_sc;

  for (const auto op :
       {cascades::LogicalOperator::kUnion, cascades::LogicalOperator::kUnionAll,
        cascades::LogicalOperator::kIntersect,
        cascades::LogicalOperator::kIntersectAll,
        cascades::LogicalOperator::kExcept,
        cascades::LogicalOperator::kExceptAll}) {
    EXPECT_TRUE(check_setop(op, i64_sc, i64_sc));
    EXPECT_TRUE(check_setop(op, i64_sc, i64_sc, i64_sc));
    EXPECT_FALSE(check_setop(op, i64_sc, u64_sc));
    EXPECT_FALSE(check_setop(op, date_sc, str_sc));
    EXPECT_FALSE(check_setop(op, i64_sc, two_sc));
    EXPECT_FALSE(check_setop(op, i64_sc, empty_sc));
    EXPECT_FALSE(check_setop(op, i64_sc, i64_sc, date_sc));
  }
}

TEST(RboSargPropagationTest,
     EquiJoinPromotionRejectsUnsignedBoolCastAndNestedCollate) {
  auto contains_ejk = [](auto&& self, const normalize::LogicalNode* n) -> bool {
    if (!n) return false;
    for (const auto& ne : n->expr.target_list) {
      if (ne.name.starts_with("$ejk_")) return true;
    }
    for (const auto& k : n->kids) {
      if (self(self, k.get())) return true;
    }
    return false;
  };
  auto run_expr = [&](const std::string& acol, ValueType atype,
                      const Expression& rhs_expr) -> bool {
    cascades::Memo memo;
    Schema a_sc("a", {Column(ColumnName("a", acol), atype)});
    Schema b_sc("b", {Column(ColumnName("b", "s"), ValueType::kVarChar),
                      Column(ColumnName("b", "w"), ValueType::kInt64)});
    memo.SetTableSchemas({{"a", a_sc}, {"b", b_sc}});
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = "a"},
        {}, {"a"}));
    jkids.push_back(normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kScan, .table = "b"},
        {}, {"b"}));
    auto join = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kJoin,
            .predicate =
                BinaryExpressionExp(ColumnValueExp(ColumnName("a", acol)),
                                    BinaryOperation::kEquals, rhs_expr),
            .join_type = 0},
        std::move(jkids), {"a", "b"});
    normalize::LogicalTree tree;
    tree.root = std::move(join);
    tree.context_memo = &memo;
    normalize::RboOptions opts;
    for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
      if (name != "simplify_projections") {
        opts.disabled_passes.insert(name);
      }
    }
    auto st = normalize::NormalizeLogicalTree(tree, opts);
    EXPECT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    return contains_ejk(contains_ejk, tree.root.get());
  };

  // Unfolded nested COLLATE inside NULLIF / COALESCE / LOWER -> rejected.
  const Expression collate_lit = FunctionCallExp(
      "collate", {ConstantValueExp(Value(std::string("foo"))),
                  ConstantValueExp(Value(std::string("und:ci")))});
  EXPECT_FALSE(run_expr(
      "s", ValueType::kVarChar,
      FunctionCallExp("nullif",
                      {collate_lit, ColumnValueExp(ColumnName("b", "s"))})));
  EXPECT_FALSE(run_expr(
      "s", ValueType::kVarChar,
      FunctionCallExp("coalesce",
                      {ColumnValueExp(ColumnName("b", "s")), collate_lit})));
  EXPECT_FALSE(run_expr("s", ValueType::kVarChar,
                        FunctionCallExp("lower", {collate_lit})));

  // Unfolded CAST to UINT64 / BOOL inside COALESCE -> rejected.
  const Expression cast_u64(std::make_shared<CastExpression>(
      ConstantValueExp(Value(int64_t{1})), "UINT64"));
  const Expression cast_bool(std::make_shared<CastExpression>(
      ConstantValueExp(Value(int64_t{1})), "BOOL"));
  EXPECT_FALSE(run_expr(
      "w", ValueType::kInt64,
      FunctionCallExp("coalesce",
                      {ColumnValueExp(ColumnName("b", "w")), cast_u64})));
  EXPECT_FALSE(run_expr(
      "w", ValueType::kInt64,
      FunctionCallExp("coalesce",
                      {ColumnValueExp(ColumnName("b", "w")), cast_bool})));
  // Boolean-returning expression inside COALESCE -> rejected.
  EXPECT_FALSE(run_expr(
      "w", ValueType::kInt64,
      FunctionCallExp("coalesce", {ColumnValueExp(ColumnName("b", "w")),
                                   BinaryExpressionExp(
                                       ColumnValueExp(ColumnName("b", "w")),
                                       BinaryOperation::kGreaterThan,
                                       ConstantValueExp(Value(int64_t{0})))})));
  // Plain signed COALESCE / LOWER without COLLATE still promotes.
  EXPECT_TRUE(run_expr(
      "s", ValueType::kVarChar,
      FunctionCallExp("lower", {ColumnValueExp(ColumnName("b", "s"))})));
  EXPECT_TRUE(run_expr(
      "w", ValueType::kInt64,
      FunctionCallExp("coalesce", {ColumnValueExp(ColumnName("b", "w")),
                                   ConstantValueExp(Value(int64_t{0}))})));
}

}  // namespace
}  // namespace tinylamb
