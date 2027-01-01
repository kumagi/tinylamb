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

#include "common/join_kind.hpp"
#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades.hpp"
#include "plan/empty_plan.hpp"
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

  Schema t_sc("t", {Column(ColumnName("t", "id"), ValueType::kInt64)});
  auto check_agg_drop = [&](AggregationType agg_type, Expression child,
                            NullHandling null_handling = NullHandling::kDefault,
                            bool distinct = false) {
    cascades::Memo memo;
    memo.SetTableSchemas({{"t", t_sc}});
    auto agg_expr =
        std::make_shared<AggregateExpression>(agg_type, child, distinct);
    agg_expr->SetNullHandling(null_handling);
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(make_scan("t", t_sc));
    auto node = normalize::MakeLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kAggregation,
            .target_list = {NamedExpression("a", Expression(agg_expr))}},
        std::move(kids), {"t"});
    return normalize::LogicalSubtreeSafeToDrop(memo, *node);
  };
  const Expression id_col = ColumnValueExp(ColumnName("t", "id"));
  EXPECT_TRUE(check_agg_drop(AggregationType::kCount, Expression{}));
  EXPECT_TRUE(check_agg_drop(AggregationType::kAnyValue, id_col));
  EXPECT_FALSE(check_agg_drop(AggregationType::kAnyValue, Expression{}));
  EXPECT_FALSE(check_agg_drop(AggregationType::kMin, Expression{}));
  EXPECT_FALSE(check_agg_drop(AggregationType::kMax, Expression{}));
  EXPECT_FALSE(check_agg_drop(AggregationType::kAnyValue, id_col,
                              NullHandling::kIgnore));
  EXPECT_FALSE(
      check_agg_drop(AggregationType::kCount, id_col, NullHandling::kRespect));
  // The same rules as for dropping one unread target.
  EXPECT_TRUE(check_agg_drop(AggregationType::kCount, id_col,
                             NullHandling::kDefault, /*distinct=*/true));
  EXPECT_FALSE(check_agg_drop(AggregationType::kCount, Expression{},
                              NullHandling::kDefault, /*distinct=*/true));

  // Sorting raises on a key that mixes collations.
  Column ci_col(ColumnName("t", "ci"), ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sort_sc(
      "t", {ci_col, Column(ColumnName("t", "bin"), ValueType::kVarChar),
            Column(ColumnName("t", "arr"), ValueType::kArray)});
  const auto check_sort_drop = [&](const Expression& key) {
    cascades::Memo memo;
    memo.SetTableSchemas({{"t", sort_sc}});
    auto node = normalize::MakeUnaryLogicalNode(
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kSort,
            .target_list = {NamedExpression("", key)}},
        make_scan("t", sort_sc));
    return normalize::LogicalSubtreeSafeToDrop(memo, *node);
  };
  const Expression ci = ColumnValueExp(ColumnName("t", "ci"));
  EXPECT_TRUE(check_sort_drop(ci));
  EXPECT_FALSE(check_sort_drop(ColumnValueExp(ColumnName("t", "arr"))));
  EXPECT_FALSE(check_sort_drop(FunctionCallExp(
      "coalesce", {ci, ColumnValueExp(ColumnName("t", "bin"))})));
  EXPECT_FALSE(check_sort_drop(Expression{}));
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

TEST(RboSargPropagationTest,
     Stage1bReSimplifiesDerivedPredicatesAndTerminates) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using UO = UnaryOperation;

  auto make_scan = [](const char* rel, Expression filter = nullptr) {
    auto n = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = rel}, {}, {rel});
    n->scan_filter = std::move(filter);
    return n;
  };
  auto total_rewrites = [](const std::vector<normalize::PassStats>& stats) {
    size_t sum = 0;
    for (const auto& ps : stats) {
      sum += ps.rewrites;
    }
    return sum;
  };
  auto max_iters = [](const std::vector<normalize::PassStats>& stats) {
    size_t mx = 0;
    for (const auto& ps : stats) {
      mx = std::max(mx, ps.iterations);
    }
    return mx;
  };

  Column a_id(ColumnName("a", "id"), ValueType::kInt64,
              Constraint(Constraint::kNotNull));
  Column a_x(ColumnName("a", "x"), ValueType::kInt64);
  Column b_id(ColumnName("b", "id"), ValueType::kInt64,
              Constraint(Constraint::kNotNull));
  Column b_v(ColumnName("b", "v"), ValueType::kInt64);
  cascades::Memo memo;
  memo.SetTableSchemas(
      {{"a", Schema("a", {a_id, a_x})}, {"b", Schema("b", {b_id, b_v})}});

  // 1. Unchanged tree runs exactly 1 round with 0 rewrites (dirty bit stays
  //    false so expression simplification is skipped).
  {
    normalize::LogicalTree unchanged{
        .root = make_scan(
            "a", BinaryExpressionExp(ColumnValueExp(ColumnName("a", "x")),
                                     BO::kEquals,
                                     ConstantValueExp(Value(int64_t{7})))),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(unchanged);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(total_rewrites(st.Value()), 0U);
    EXPECT_EQ(max_iters(st.Value()), 1U);
  }

  // 2. tree_equivalence_propagate + sarg_simplify collapses redundant bounds.
  {
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(make_scan(
        "a", BinaryExpressionExp(ColumnValueExp(ColumnName("a", "id")),
                                 BO::kGreaterThan,
                                 ConstantValueExp(Value(int64_t{10})))));
    kids.push_back(make_scan(
        "b", BinaryExpressionExp(ColumnValueExp(ColumnName("b", "id")),
                                 BO::kGreaterThan,
                                 ConstantValueExp(Value(int64_t{5})))));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kJoin,
               .predicate = BinaryExpressionExp(
                   ColumnValueExp(ColumnName("a", "id")), BO::kEquals,
                   ColumnValueExp(ColumnName("b", "id"))),
               .join_type = 0},
            std::move(kids), {"a", "b"}),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_LT(max_iters(st.Value()), 8U);
    ASSERT_TRUE(tree.root->kids[1]->scan_filter != nullptr);
    const std::string bf = tree.root->kids[1]->scan_filter->ToString();
    EXPECT_NE(bf.find("10"), std::string::npos) << bf;
    EXPECT_EQ(bf.find("5"), std::string::npos) << bf;

    auto st2 = normalize::NormalizeLogicalTree(tree);
    ASSERT_TRUE(st2.HasValue());
    EXPECT_EQ(total_rewrites(st2.Value()), 0U);
  }

  // 3. merge_selections / push_filter + arith_inverse_sargable rewrites
  //    `a.x + 1 = 10` (synthesized after merging selections) -> `a.x = 9`.
  {
    auto inner_sel = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               BinaryExpressionExp(ColumnValueExp(ColumnName("a", "x")),
                                   BO::kAdd,
                                   ConstantValueExp(Value(int64_t{1}))),
               BO::kEquals, ConstantValueExp(Value(int64_t{10})))},
        make_scan("a"));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection,
               .predicate = BinaryExpressionExp(
                   ColumnValueExp(ColumnName("a", "id")), BO::kGreaterThan,
                   ConstantValueExp(Value(int64_t{0})))},
            std::move(inner_sel)),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_LT(max_iters(st.Value()), 8U);
    ASSERT_TRUE(tree.root->scan_filter != nullptr);
    const std::string af = tree.root->scan_filter->ToString();
    EXPECT_NE(af.find("IN"), std::string::npos) << af;
    EXPECT_NE(af.find("9"), std::string::npos) << af;
  }

  // 4. tree_equivalence_propagate + prune_in_with_compare narrows IN list.
  {
    Expression in_expr(std::make_shared<InExpression>(
        ColumnValueExp(ColumnName("a", "id")),
        std::vector<Expression>{ConstantValueExp(Value(int64_t{1})),
                                ConstantValueExp(Value(int64_t{5})),
                                ConstantValueExp(Value(int64_t{12}))}));
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(make_scan("a", in_expr));
    kids.push_back(make_scan(
        "b", BinaryExpressionExp(ColumnValueExp(ColumnName("b", "id")),
                                 BO::kGreaterThan,
                                 ConstantValueExp(Value(int64_t{10})))));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kJoin,
               .predicate = BinaryExpressionExp(
                   ColumnValueExp(ColumnName("a", "id")), BO::kEquals,
                   ColumnValueExp(ColumnName("b", "id"))),
               .join_type = 0},
            std::move(kids), {"a", "b"}),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_LT(max_iters(st.Value()), 8U);
    ASSERT_TRUE(tree.root->kids[0]->scan_filter != nullptr);
    const std::string af = tree.root->kids[0]->scan_filter->ToString();
    EXPECT_NE(af.find("12"), std::string::npos) << af;
    EXPECT_EQ(af.find("5"), std::string::npos) << af;
  }

  // 5. outer_join_reduce_tree flips trust_not_null from false -> true, allowing
  //    NOT NULL `b.id IS NOT NULL` to fold away and `IS NOT DISTINCT FROM` to
  //    become `=`.
  {
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(make_scan("a"));
    kids.push_back(make_scan("b"));
    auto lj = normalize::MakeLogicalNode(
        LE{.operation = LO::kOuterJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("a", "id")), BO::kIsNotDistinctFrom,
               ColumnValueExp(ColumnName("b", "id"))),
           .join_type = 0},
        std::move(kids), {"a", "b"});
    auto pred = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("b", "v")),
                            BO::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0}))),
        BO::kAnd,
        UnaryExpressionExp(ColumnValueExp(ColumnName("b", "id")),
                           UO::kIsNotNull));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection, .predicate = pred}, std::move(lj)),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(tree.root->expr.operation, LO::kJoin);
    ASSERT_TRUE(tree.root->expr.predicate.has_value());
    const std::string jp = (*tree.root->expr.predicate)->ToString();
    EXPECT_EQ(jp.find("IS NOT DISTINCT"), std::string::npos) << jp;
    if (tree.root->kids[1]->scan_filter != nullptr) {
      EXPECT_EQ(tree.root->kids[1]->scan_filter->ToString().find("IS NOT NULL"),
                std::string::npos)
          << tree.root->kids[1]->scan_filter->ToString();
    }
  }

  // 6. Live SQL E2E parity for outer-join reduction + derived range bounds.
  SargSql sql;
  sql.Exec("CREATE TABLE s1b_a (id INT64 NOT NULL, v INT64);");
  sql.Exec("CREATE TABLE s1b_b (id INT64 NOT NULL, v INT64);");
  sql.Exec("INSERT INTO s1b_a VALUES (1, 10), (5, 20), (12, 30), (15, 40);");
  sql.Exec("INSERT INTO s1b_b VALUES (1, 1), (12, 2), (15, NULL);");
  EXPECT_EQ(sql.Count("SELECT COUNT(*) FROM s1b_a a LEFT JOIN s1b_b b "
                      "ON a.id IS NOT DISTINCT FROM b.id "
                      "WHERE b.v > 0 AND b.id IS NOT NULL "
                      "AND a.id IN (1, 5, 12) AND b.id > 10"),
            1);
  // Keep LEFT JOIN NULL rows intact when filter does NOT reject NULLs.
  EXPECT_EQ(sql.Count("SELECT COUNT(*) FROM s1b_a a LEFT JOIN s1b_b b "
                      "ON a.id = b.id WHERE b.id IS NULL"),
            1);
}

TEST(RboSargPropagationTest,
     Stage1bSkipsShadowedOrOutOfScopeUnqualifiedColumns) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using UO = UnaryOperation;
  using AT = AggregationType;

  Column t_x(ColumnName("t", "x"), ValueType::kInt64,
             Constraint(Constraint::kNotNull));
  Column t_y(ColumnName("t", "y"), ValueType::kInt64);
  Column t_d(ColumnName("t", "d"), ValueType::kDouble);
  Column o_u(ColumnName("other", "u"), ValueType::kInt64,
             Constraint(Constraint::kNotNull));
  cascades::Memo memo;
  memo.SetTableSchemas(
      {{"t", Schema("t", {t_x, t_y, t_d})}, {"other", Schema("other", {o_u})}});

  normalize::RboOptions simp_only;
  for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
    if (name != "simplify_selections_and_joins") {
      simp_only.disabled_passes.insert(name);
    }
  }

  // Wrap scan in Selection(TRUE) so round 0 mutates the tree (dirty = true)
  // and forces SimplifyDirtyTreeExpressions to run in round 1.
  auto dirty_scan = [](const char* rel) {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = rel}, {}, {rel});
    return normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = ConstantValueExp(Value(true))},
        std::move(scan));
  };

  // 1. Selection(x IS NOT NULL) over Projection(t.y AS x) must NOT fold.
  {
    auto proj = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("x", ColumnValueExp(ColumnName("t", "y")))}},
        dirty_scan("t"));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection,
               .predicate = UnaryExpressionExp(
                   ColumnValueExp(ColumnName("", "x")), UO::kIsNotNull)},
            std::move(proj)),
        .context_memo = &memo};

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, simp_only).HasValue());

    ASSERT_EQ(tree.root->expr.operation, LO::kSelection);
    ASSERT_TRUE(tree.root->expr.predicate.has_value());
    EXPECT_NE((*tree.root->expr.predicate)->ToString().find("IS NOT NULL"),
              std::string::npos);
  }

  // 2. Selection(NOT (x < 5)) over Projection(t.d AS x) must NOT rewrite to
  //    x >= 5 (which breaks NaN semantics).
  {
    auto proj = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("x", ColumnValueExp(ColumnName("t", "d")))}},
        dirty_scan("t"));
    Expression not_lt = UnaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("", "x")), BO::kLessThan,
                            ConstantValueExp(Value(int64_t{5}))),
        UO::kNot);
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection, .predicate = not_lt},
            std::move(proj)),
        .context_memo = &memo};

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, simp_only).HasValue());

    ASSERT_EQ(tree.root->expr.operation, LO::kSelection);
    ASSERT_TRUE(tree.root->expr.predicate.has_value());
    EXPECT_NE((*tree.root->expr.predicate)->ToString().find("NOT"),
              std::string::npos);
  }

  // 3. Selection(x IS NOT NULL) over Aggregation(MIN(t.x) AS x) must NOT fold.
  {
    auto agg = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "x", AggregateExpressionExp(
                        AT::kMin, ColumnValueExp(ColumnName("t", "x"))))}},
        dirty_scan("t"));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection,
               .predicate = UnaryExpressionExp(
                   ColumnValueExp(ColumnName("", "x")), UO::kIsNotNull)},
            std::move(agg)),
        .context_memo = &memo};

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, simp_only).HasValue());

    ASSERT_EQ(tree.root->expr.operation, LO::kSelection);
    ASSERT_TRUE(tree.root->expr.predicate.has_value());
    EXPECT_NE((*tree.root->expr.predicate)->ToString().find("IS NOT NULL"),
              std::string::npos);
  }

  // 4. Unqualified column belonging only to an unrelated table in search_sc
  //    (not in node->relations) must NOT fold.
  {
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection,
               .predicate = UnaryExpressionExp(
                   ColumnValueExp(ColumnName("", "u")), UO::kIsNotNull)},
            dirty_scan("t")),
        .context_memo = &memo};

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, simp_only).HasValue());

    ASSERT_EQ(tree.root->expr.operation, LO::kSelection);
    ASSERT_TRUE(tree.root->expr.predicate.has_value());
    EXPECT_NE((*tree.root->expr.predicate)->ToString().find("IS NOT NULL"),
              std::string::npos);
  }

  // 5. Rejecting a shared Expr pointer on a shadowed site must NOT poison
  //    seen_ptrs for a non-shadowed site with the same Expr pointer.
  {
    Expression shared_x_nn =
        UnaryExpressionExp(ColumnValueExp(ColumnName("", "x")), UO::kIsNotNull);
    auto shadowed = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = shared_x_nn},
        normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {
                   NamedExpression("x", ColumnValueExp(ColumnName("t", "y")))}},
            dirty_scan("t")));
    auto unshadowed = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = shared_x_nn},
        dirty_scan("t"));
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(std::move(shadowed));
    kids.push_back(std::move(unshadowed));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(LE{.operation = LO::kUnionAll},
                                           std::move(kids), {"t"}),
        .context_memo = &memo};

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, simp_only).HasValue());

    EXPECT_EQ(tree.root->kids[0]->expr.operation, LO::kSelection);
    EXPECT_EQ(tree.root->kids[1]->expr.operation, LO::kScan);
  }

  // 6. Ambiguous unqualified column across two tables in search_sc must NOT
  //    first-match rewrite against an unrelated table's type.
  {
    Column o_x(ColumnName("other", "x"), ValueType::kDouble);
    cascades::Memo ambig_memo;
    ambig_memo.SetTableSchemas(
        {{"t", Schema("t", {t_x})}, {"other", Schema("other", {o_x})}});
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection,
               .predicate = UnaryExpressionExp(
                   ColumnValueExp(ColumnName("", "x")), UO::kIsNotNull)},
            dirty_scan("t")),
        .context_memo = &ambig_memo};

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, simp_only).HasValue());

    EXPECT_EQ(tree.root->expr.operation, LO::kSelection);
  }

  // 7. Live SQL E2E check: shadowed NOT NULL column preserves NULLs and NaN.
  SargSql sql;
  sql.Exec("CREATE TABLE sh_t (x INT64 NOT NULL, y INT64, d DOUBLE);");
  sql.Exec(
      "INSERT INTO sh_t VALUES (1, NULL, 1.0), "
      "(2, 10, CAST('NaN' AS DOUBLE));");
  EXPECT_EQ(sql.Count("SELECT COUNT(*) FROM (SELECT y AS x FROM sh_t) "
                      "WHERE x IS NOT NULL"),
            1);
  EXPECT_EQ(sql.Count("SELECT COUNT(*) FROM (SELECT d AS x FROM sh_t) "
                      "WHERE NOT (x < 5)"),
            1);
}

TEST(RboSargPropagationTest, Stage1bRearmsOneShotRboFlagsWhenInputChanges) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using AT = AggregationType;

  auto total_rewrites = [](const std::vector<normalize::PassStats>& stats) {
    size_t sum = 0;
    for (const auto& ps : stats) {
      sum += ps.rewrites;
    }
    return sum;
  };

  Schema tsc("t", {Column(ColumnName("t", "a"), ValueType::kInt64),
                   Column(ColumnName("t", "b"), ValueType::kInt64),
                   Column(ColumnName("t", "c"), ValueType::kInt64)});
  Schema cte_sc("cte", {Column(ColumnName("", "a"), ValueType::kInt64),
                        Column(ColumnName("", "b"), ValueType::kInt64),
                        Column(ColumnName("", "c"), ValueType::kInt64)});
  Schema c1_sc("c1", {Column(ColumnName("c1", "a"), ValueType::kInt64),
                      Column(ColumnName("c1", "b"), ValueType::kInt64),
                      Column(ColumnName("c1", "c"), ValueType::kInt64)});
  Schema c2_sc("c2", {Column(ColumnName("c2", "a"), ValueType::kInt64),
                      Column(ColumnName("c2", "b"), ValueType::kInt64),
                      Column(ColumnName("c2", "c"), ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas(
      {{"t", tsc}, {"cte", cte_sc}, {"c1", c1_sc}, {"c2", c2_sc}});
  plan_ir::CteMeta cmeta;
  cmeta.name = "cte";
  cmeta.output_schema = cte_sc;
  const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(cmeta));

  // 1. kRboCteDisjPushed re-arms when a consumer scan_filter changes, and stops
  //    when unchanged; kRboCteColPruned re-prunes when references shrink.
  {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    auto proj = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("", ColumnValueExp(ColumnName("t", "a"))),
               NamedExpression("", ColumnValueExp(ColumnName("t", "b"))),
               NamedExpression("", ColumnValueExp(ColumnName("t", "c")))},
           .output_schema = cte_sc},
        std::move(scan));
    auto prod =
        normalize::MakeUnaryLogicalNode(LE{.operation = LO::kCteProducer,
                                           .output_schema = cte_sc,
                                           .cte_name = "cte",
                                           .cte_id = cid},
                                        std::move(proj));
    auto make_cons = [&](const char* alias, const Schema& sc, Expression filt) {
      auto cn = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                              .table = alias,
                                              .output_schema = sc,
                                              .cte_name = "cte",
                                              .cte_id = cid},
                                           {}, {alias});
      cn->scan_filter = std::move(filt);
      return cn;
    };
    auto c1 = make_cons(
        "c1", c1_sc,
        BinaryExpressionExp(ColumnValueExp(ColumnName("c1", "a")), BO::kEquals,
                            ConstantValueExp(Value(int64_t{1}))));
    auto c2 = make_cons(
        "c2", c2_sc,
        BinaryExpressionExp(ColumnValueExp(ColumnName("c2", "a")), BO::kEquals,
                            ConstantValueExp(Value(int64_t{2}))));
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(std::move(c1));
    jkids.push_back(std::move(c2));
    auto join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c1", "a")), BO::kEquals,
               ColumnValueExp(ColumnName("c2", "a"))),
           .join_type = 0},
        std::move(jkids), {"c1", "c2"});
    auto out_proj = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("a", ColumnValueExp(ColumnName("c1", "a"))),
               NamedExpression("b", ColumnValueExp(ColumnName("c1", "b")))}},
        std::move(join));
    std::vector<std::unique_ptr<normalize::LogicalNode>> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(out_proj));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kCteAnchor, .cte_name = "cte", .cte_id = cid},
            std::move(akids), {"c1", "c2"}),
        .context_memo = &memo};
    normalize::RboOptions opts;
    for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
      if (name != "simplify_setops_unnest_cte") {
        opts.disabled_passes.insert(name);
      }
    }

    auto st1 = normalize::NormalizeLogicalTree(tree, opts);
    ASSERT_TRUE(st1.HasValue()) << st1.GetStatus().GetMessage();
    EXPECT_NE(tree.root->rbo_flags & normalize::kRboCteDisjPushed, 0U);
    EXPECT_NE(tree.root->rbo_flags & normalize::kRboCteColPruned, 0U);
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.target_list.size(), 2U);

    // Repeating with unchanged consumer filters does not re-push.
    auto st2 = normalize::NormalizeLogicalTree(tree, opts);
    ASSERT_TRUE(st2.HasValue());
    EXPECT_EQ(total_rewrites(st2.Value()), 0U);

    // Dropping `c1.b` re-prunes `b` while keeping `kRboCteColPruned` set, and
    // strengthening c1's filter re-arms kRboCteDisjPushed.
    tree.root->kids[1]->expr.target_list.pop_back();
    normalize::LogicalNode* c1_node =
        tree.root->kids[1]->kids[0]->kids[0].get();
    c1_node->scan_filter = BinaryExpressionExp(
        c1_node->scan_filter, BO::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("c1", "a")),
                            BO::kLessThan,
                            ConstantValueExp(Value(int64_t{5}))));
    auto st3 = normalize::NormalizeLogicalTree(tree, opts);
    ASSERT_TRUE(st3.HasValue()) << st3.GetStatus().GetMessage();
    EXPECT_GE(total_rewrites(st3.Value()), 2U);
    EXPECT_NE(tree.root->rbo_flags & normalize::kRboCteColPruned, 0U);
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.target_list.size(), 1U);

    // Repeating again is a fixed point.
    auto st4 = normalize::NormalizeLogicalTree(tree, opts);
    ASSERT_TRUE(st4.HasValue());
    EXPECT_EQ(total_rewrites(st4.Value()), 0U);
  }

  // 2. kRboHavingExtremumPushed re-arms when HAVING gains a stricter bound.
  {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    auto agg = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {
               NamedExpression("a", ColumnValueExp(ColumnName("t", "a"))),
               NamedExpression(
                   "mx", AggregateExpressionExp(
                             AT::kMax, ColumnValueExp(ColumnName("t", "b"))))},
           .grouping_sets = {ColumnValueExp(ColumnName("t", "a"))}},
        std::move(scan));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection,
               .predicate = BinaryExpressionExp(
                   ColumnValueExp(ColumnName("", "mx")), BO::kGreaterThan,
                   ConstantValueExp(Value(int64_t{5})))},
            std::move(agg)),
        .context_memo = &memo};

    auto st1 = normalize::NormalizeLogicalTree(tree);
    ASSERT_TRUE(st1.HasValue()) << st1.GetStatus().GetMessage();
    EXPECT_NE(
        tree.root->kids[0]->rbo_flags & normalize::kRboHavingExtremumPushed,
        0U);
    auto st2 = normalize::NormalizeLogicalTree(tree);
    ASSERT_TRUE(st2.HasValue());
    EXPECT_EQ(total_rewrites(st2.Value()), 0U);

    tree.root->expr.predicate = BinaryExpressionExp(
        *tree.root->expr.predicate, BO::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("", "mx")),
                            BO::kGreaterThan,
                            ConstantValueExp(Value(int64_t{10}))));
    auto st3 = normalize::NormalizeLogicalTree(tree);
    ASSERT_TRUE(st3.HasValue()) << st3.GetStatus().GetMessage();
    EXPECT_GT(total_rewrites(st3.Value()), 0U);
    // Find scan and verify `10` reached it.
    const normalize::LogicalNode* cur = tree.root->kids[0]->kids[0].get();
    while (cur != nullptr && cur->expr.operation != LO::kScan &&
           !cur->kids.empty()) {
      cur = cur->kids[0].get();
    }
    ASSERT_NE(cur, nullptr);
    ASSERT_TRUE(cur->scan_filter != nullptr);
    EXPECT_NE(cur->scan_filter->ToString().find("10"), std::string::npos)
        << cur->scan_filter->ToString();
  }

  // 3. kRboLeftJoinLimitPushed tightens pushed Limit when outer Limit shrinks.
  {
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t1"}));
    kids.push_back(normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t2"}));
    auto lj = normalize::MakeLogicalNode(
        LE{.operation = LO::kOuterJoin, .join_type = 0}, std::move(kids),
        {"t1", "t2"});
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kLimit, .limit_count = size_t{10}},
            std::move(lj)),
        .context_memo = &memo};

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree).HasValue());
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.operation, LO::kLimit);
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.limit_count,
              std::optional<size_t>{10});

    tree.root->expr.limit_count = size_t{3};
    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree).HasValue());
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.limit_count,
              std::optional<size_t>{3});
    EXPECT_NE(tree.root->kids[0]->kids[0]->kids[0]->expr.operation, LO::kLimit);
  }

  // 4. kRboUnionLimitPushed tightens branch Limits when outer Limit shrinks.
  {
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"u1"}));
    kids.push_back(normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"u2"}));
    auto ua = normalize::MakeLogicalNode(LE{.operation = LO::kUnionAll},
                                         std::move(kids), {"u1", "u2"});
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kLimit, .limit_count = size_t{10}},
            std::move(ua)),
        .context_memo = &memo};

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree).HasValue());
    ASSERT_EQ(tree.root->kids[0]->kids[0]->expr.operation, LO::kLimit);
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.limit_count,
              std::optional<size_t>{10});
    EXPECT_EQ(tree.root->kids[0]->kids[1]->expr.limit_count,
              std::optional<size_t>{10});

    tree.root->expr.limit_count = size_t{4};
    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree).HasValue());
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.limit_count,
              std::optional<size_t>{4});
    EXPECT_EQ(tree.root->kids[0]->kids[1]->expr.limit_count,
              std::optional<size_t>{4});
  }
}

TEST(RboSargPropagationTest, FalseFilterStaysAboveFilterThatMayRaise) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  cascades::Memo memo;
  memo.SetTableSchemas(
      {{"t", Schema("t", {Column(ColumnName("t", "a"), ValueType::kInt64)})}});
  const Expression a = ColumnValueExp(ColumnName("t", "a"));
  const Expression one = ConstantValueExp(Value(int64_t{1}));
  const Expression divides = BinaryExpressionExp(
      BinaryExpressionExp(one, BO::kDivide, a), BO::kEquals, one);
  const Expression positive = BinaryExpressionExp(a, BO::kGreaterThan, one);
  const auto select = [](std::unique_ptr<normalize::LogicalNode> input,
                         const Expression& predicate) {
    return normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = predicate},
        std::move(input));
  };
  // Operators from the root down after filtering `inner` rows by FALSE.
  const auto shape = [&](const Expression& inner, bool in_scan, bool project) {
    auto node = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    if (in_scan) {
      node->scan_filter = inner;
    } else {
      node = select(std::move(node), inner);
    }
    if (project) {
      node = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection,
             .target_list = {NamedExpression("a", a)}},
          std::move(node));
    }
    normalize::LogicalTree tree{
        .root = select(std::move(node), ConstantValueExp(Value(false))),
        .context_memo = &memo};
    EXPECT_TRUE(normalize::NormalizeLogicalTree(tree).HasValue());
    std::vector<LO> ops;
    for (const auto* n = tree.root.get(); n != nullptr;
         n = n->kids.empty() ? nullptr : n->kids[0].get()) {
      ops.push_back(n->expr.operation);
    }
    return ops;
  };

  for (const bool in_scan : {false, true}) {
    EXPECT_EQ(shape(divides, in_scan, false),
              (std::vector<LO>{LO::kSelection, LO::kScan}));
    EXPECT_EQ(shape(divides, in_scan, true),
              (std::vector<LO>{LO::kSelection, LO::kProjection, LO::kScan}));
    EXPECT_EQ(shape(positive, in_scan, false).front(), LO::kEmpty);
  }
}

TEST(RboSargPropagationTest, UnreadWindowDropRequiresNonNullChildren) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  cascades::Memo memo;
  memo.SetTableSchemas(
      {{"t", Schema("t", {Column(ColumnName("t", "a"), ValueType::kInt64)})}});
  const Expression a = ColumnValueExp(ColumnName("t", "a"));
  normalize::RboOptions prune_only;
  for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
    if (name != "simplify_projections") {
      prune_only.disabled_passes.insert(name);
    }
  }
  const auto dropped = [&](std::vector<Expression> args, Expression part,
                           Expression order) {
    auto call = std::make_shared<WindowFunctionCallExpression>();
    call->function = "LEAD";
    call->args = std::move(args);
    call->partition_by = {std::move(part)};
    call->order_by = {WindowOrderTerm{.expression = std::move(order)}};
    auto win = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kWindow,
           .target_list = {NamedExpression("w", Expression(std::move(call)))}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "t"}, {},
                                   {"t"}));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {NamedExpression("a", a)}},
            std::move(win)),
        .context_memo = &memo};
    EXPECT_TRUE(normalize::NormalizeLogicalTree(tree, prune_only).HasValue());
    return tree.root->kids[0]->expr.operation == LO::kScan;
  };
  const Expression one = ConstantValueExp(Value(int64_t{1}));

  EXPECT_TRUE(dropped({a, one, a}, a, a));
  EXPECT_FALSE(dropped({nullptr}, a, a));
  EXPECT_FALSE(dropped({a, one, nullptr}, a, a));
  EXPECT_FALSE(dropped({a}, nullptr, a));
  EXPECT_FALSE(dropped({a}, a, nullptr));
}

TEST(RboSargPropagationTest, LogicalWindowTopKThroughSimpleProjection) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;

  auto make_rn = [](bool partitioned) {
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = "ROW_NUMBER";
    if (partitioned) {
      wf->partition_by.push_back(ColumnValueExp(ColumnName("t", "g")));
    }
    wf->order_by.push_back(WindowOrderTerm{
        .expression = ColumnValueExp(ColumnName("t", "a")), .ascending = true});
    return Expression(std::move(wf));
  };
  Schema tsc("t", {Column(ColumnName("t", "g"), ValueType::kInt64),
                   Column(ColumnName("t", "a"), ValueType::kInt64),
                   Column(ColumnName("t", "b"), ValueType::kInt64),
                   Column(ColumnName("t", "rn"), ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"t", tsc}});

  normalize::RboOptions win_only;
  for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
    if (name != "simplify_and_schedule_windows") {
      win_only.disabled_passes.insert(name);
    }
  }

  auto build_tree = [&](std::vector<NamedExpression> proj_targets,
                        bool partitioned, ColumnName pred_col,
                        Schema proj_out_sc = {}) {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    auto win = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kWindow,
           .target_list = {NamedExpression("$win0", make_rn(partitioned))}},
        std::move(scan));
    auto proj = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = std::move(proj_targets),
           .output_schema = std::move(proj_out_sc)},
        std::move(win));
    auto sel = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(std::move(pred_col)), BO::kLessThanEquals,
               ConstantValueExp(Value(int64_t{5})))},
        std::move(proj));
    return normalize::LogicalTree{.root = std::move(sel),
                                  .context_memo = &memo};
  };

  // 1. Simple alias projection over unpartitioned ROW_NUMBER attaches
  //    ranking_limit=5 and pushes TopN(5) below kWindow.
  {
    auto tree = build_tree(
        {NamedExpression("a", ColumnValueExp(ColumnName("t", "a"))),
         NamedExpression("rn", ColumnValueExp(ColumnName("", "$win0")))},
        /*partitioned=*/false, ColumnName("", "rn"));

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, win_only).HasValue());

    const auto& win = *tree.root->kids[0]->kids[0];
    EXPECT_EQ(win.expr.ranking_limit, std::optional<size_t>{5});
    EXPECT_EQ(win.expr.ranking_limit_slot, std::optional<size_t>{0});
    EXPECT_EQ(win.kids[0]->expr.operation, LO::kTopN);
    EXPECT_EQ(win.kids[0]->expr.limit_count, std::optional<size_t>{5});
  }

  // 2. Partitioned ROW_NUMBER with qualified derived-table output_schema and
  //    safe constant attaches ranking_limit=5 without pushing TopN.
  {
    Schema sub_sc("sub", {Column(ColumnName("sub", "g"), ValueType::kInt64),
                          Column(ColumnName("sub", "one"), ValueType::kInt64),
                          Column(ColumnName("sub", "rn"), ValueType::kInt64)});
    auto tree = build_tree(
        {NamedExpression("g", ColumnValueExp(ColumnName("t", "g"))),
         NamedExpression("one", ConstantValueExp(Value(int64_t{1}))),
         NamedExpression("rn", ColumnValueExp(ColumnName("", "$win0")))},
        /*partitioned=*/true, ColumnName("sub", "rn"), sub_sc);

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, win_only).HasValue());

    const auto& win = *tree.root->kids[0]->kids[0];
    EXPECT_EQ(win.expr.ranking_limit, std::optional<size_t>{5});
    EXPECT_EQ(win.expr.ranking_limit_slot, std::optional<size_t>{0});
    EXPECT_EQ(win.kids[0]->expr.operation, LO::kScan);
  }

  // 3. Throwing projection (1 / t.b) MUST NOT attach ranking_limit or TopN.
  {
    auto tree = build_tree(
        {NamedExpression(
             "bad", BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                        BO::kDivide,
                                        ColumnValueExp(ColumnName("t", "b")))),
         NamedExpression("rn", ColumnValueExp(ColumnName("", "$win0")))},
        /*partitioned=*/false, ColumnName("", "rn"));

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, win_only).HasValue());

    const auto& win = *tree.root->kids[0]->kids[0];
    EXPECT_FALSE(win.expr.ranking_limit.has_value());
    EXPECT_EQ(win.kids[0]->expr.operation, LO::kScan);
  }

  // 4. Volatile projection (RAND()) MUST NOT attach ranking_limit.
  {
    auto tree = build_tree(
        {NamedExpression("rnd", FunctionCallExp("RAND", {})),
         NamedExpression("rn", ColumnValueExp(ColumnName("", "$win0")))},
        /*partitioned=*/false, ColumnName("", "rn"));

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, win_only).HasValue());

    EXPECT_FALSE(tree.root->kids[0]->kids[0]->expr.ranking_limit.has_value());
  }

  // 5. Transformed ranking column ($win0 + 1 AS rn) MUST NOT attach.
  {
    auto tree = build_tree(
        {NamedExpression(
            "rn", BinaryExpressionExp(ColumnValueExp(ColumnName("", "$win0")),
                                      BO::kAdd,
                                      ConstantValueExp(Value(int64_t{1}))))},
        /*partitioned=*/false, ColumnName("", "rn"));

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, win_only).HasValue());

    EXPECT_FALSE(tree.root->kids[0]->kids[0]->expr.ranking_limit.has_value());
  }

  // 6. Shadowed base column (t.rn AS rn) and duplicate output name MUST NOT.
  {
    auto shadowed = build_tree(
        {NamedExpression("rn", ColumnValueExp(ColumnName("t", "rn"))),
         NamedExpression("rn2", ColumnValueExp(ColumnName("", "$win0")))},
        /*partitioned=*/false, ColumnName("", "rn"));
    ASSERT_TRUE(normalize::NormalizeLogicalTree(shadowed, win_only).HasValue());
    EXPECT_FALSE(
        shadowed.root->kids[0]->kids[0]->expr.ranking_limit.has_value());

    auto dup = build_tree(
        {NamedExpression("rn", ColumnValueExp(ColumnName("t", "rn"))),
         NamedExpression("rn", ColumnValueExp(ColumnName("", "$win0")))},
        /*partitioned=*/false, ColumnName("", "rn"));
    ASSERT_TRUE(normalize::NormalizeLogicalTree(dup, win_only).HasValue());
    EXPECT_FALSE(dup.root->kids[0]->kids[0]->expr.ranking_limit.has_value());
  }

  // 7. Live SQL E2E check: derived-table ROW_NUMBER() <= 2 returns exact rows
  //    and throwing projection on a pruned row still errors.
  SargSql sql;
  sql.Exec("CREATE TABLE wt_t (id INT64, g INT64, b INT64);");
  sql.Exec(
      "INSERT INTO wt_t VALUES (1, 1, 1), (2, 1, 1), (3, 1, 0), "
      "(4, 2, 1);");
  EXPECT_EQ(sql.Count("SELECT COUNT(*) FROM "
                      "(SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn "
                      " FROM wt_t) WHERE rn <= 2"),
            2);
  EXPECT_EQ(sql.Count("SELECT COUNT(*) FROM "
                      "(SELECT id, g, "
                      " ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn "
                      " FROM wt_t) sub WHERE sub.rn <= 1"),
            2);
  auto err = sql.TryQuery(
      "SELECT id, bad FROM "
      "(SELECT id, 1 / b AS bad, "
      " ROW_NUMBER() OVER (ORDER BY id) AS rn "
      " FROM wt_t) WHERE rn <= 1");
  EXPECT_FALSE(err.HasValue());
}

TEST(RboSargPropagationTest, Stage1bPredRulesSkipsDnfExpansionAndFactoring) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;

  const auto col = [](const char* c) {
    return ColumnValueExp(ColumnName("t", c));
  };
  const auto lit = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto eq = [&](const char* c, int64_t v) {
    return BinaryExpressionExp(col(c), BO::kEquals, lit(v));
  };
  const auto land = [](Expression l, Expression r) {
    return BinaryExpressionExp(std::move(l), BO::kAnd, std::move(r));
  };
  const auto lor = [](Expression l, Expression r) {
    return BinaryExpressionExp(std::move(l), BO::kOr, std::move(r));
  };

  Schema tsc("t", {Column(ColumnName("t", "a"), ValueType::kInt64),
                   Column(ColumnName("t", "b"), ValueType::kInt64),
                   Column(ColumnName("t", "c"), ValueType::kInt64),
                   Column(ColumnName("t", "d"), ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"t", tsc}});

  normalize::RboOptions simp_only;
  for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
    if (name != "simplify_selections_and_joins") {
      simp_only.disabled_passes.insert(name);
    }
  }

  auto run = [&](Expression pred) {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    auto dirty = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = ConstantValueExp(Value(true))},
        std::move(scan));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection, .predicate = std::move(pred)},
            std::move(dirty)),
        .context_memo = &memo};
    EXPECT_TRUE(normalize::NormalizeLogicalTree(tree, simp_only).HasValue());
    EXPECT_EQ(tree.root->expr.operation, LO::kSelection);
    EXPECT_TRUE(tree.root->expr.predicate.has_value());
    return *tree.root->expr.predicate;
  };

  // 1. distribute_or_over_and_budgeted stays disabled: `(a=1 AND b=2) OR c=3`
  //    remains an OR (not distributed into CNF).
  const Expression dist_out =
      run(lor(land(eq("a", 1), eq("b", 2)), eq("c", 3)));
  EXPECT_EQ(dist_out->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(dist_out->AsBinaryExpression().Op(), BO::kOr)
      << dist_out->ToString();

  // 2. factor_or_common_and stays disabled: partial common factor `a=1` in a
  //    3-arm DNF stays unfactored rather than breaking flat DNF pushdown.
  const Expression dnf3 =
      lor(lor(land(eq("a", 1), eq("b", 10)), land(eq("a", 1), eq("c", 20))),
          land(eq("d", 3), eq("b", 30)));
  const Expression fact_out = run(dnf3);
  EXPECT_EQ(fact_out->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(fact_out->AsBinaryExpression().Op(), BO::kOr)
      << fact_out->ToString();
  EXPECT_EQ(fact_out->ToString(), dnf3->ToString());

  // 3. or_scalar_in_envelope stays disabled: `(a=1 AND b=2) OR (a=3 AND c=4)`
  //    does not acquire a wrapped `a IN (1, 3)` conjunct.
  const Expression env_in =
      lor(land(eq("a", 1), eq("b", 2)), land(eq("a", 3), eq("c", 4)));
  const Expression env_out = run(env_in);
  EXPECT_EQ(env_out->ToString().find("IN"), std::string::npos)
      << env_out->ToString();
  EXPECT_EQ(env_out->AsBinaryExpression().Op(), BO::kOr) << env_out->ToString();

  // 4. Idempotent SARG simplification and constant folding still execute.
  const Expression sarg_out = run(
      land(BinaryExpressionExp(col("a"), BO::kGreaterThan, lit(0)),
           BinaryExpressionExp(col("a"), BO::kGreaterThan,
                               BinaryExpressionExp(lit(2), BO::kAdd, lit(3)))));
  EXPECT_NE(sarg_out->ToString().find("5"), std::string::npos)
      << sarg_out->ToString();
  EXPECT_EQ(sarg_out->ToString().find("0"), std::string::npos)
      << sarg_out->ToString();
  EXPECT_EQ(sarg_out->ToString().find('+'), std::string::npos)
      << sarg_out->ToString();
}

TEST(RboSargPropagationTest, LogicalWindowTopKChecksWindowTargetSafeToDrop) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;

  Schema tsc("t", {Column(ColumnName("t", "id"), ValueType::kInt64),
                   Column(ColumnName("t", "g"), ValueType::kInt64),
                   Column(ColumnName("t", "b"), ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"t", tsc}});

  normalize::RboOptions win_only;
  for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
    if (name != "simplify_and_schedule_windows") {
      win_only.disabled_passes.insert(name);
    }
  }

  const auto make_rn = [&](Expression part_expr, Expression ord_expr) {
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = "ROW_NUMBER";
    if (part_expr) {
      wf->partition_by.push_back(std::move(part_expr));
    }
    wf->order_by.push_back(
        WindowOrderTerm{.expression = std::move(ord_expr), .ascending = true});
    return wf;
  };
  const auto make_rows_agg =
      [&](const std::string& fn, std::vector<Expression> args,
          WindowFrameExclusion excl = WindowFrameExclusion::kNone) {
        auto wf = make_rn(ColumnValueExp(ColumnName("t", "g")),
                          ColumnValueExp(ColumnName("t", "id")));
        wf->function = fn;
        wf->args = std::move(args);
        wf->has_frame = true;
        wf->frame_unit = WindowFrameUnit::kRows;
        wf->frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
        wf->frame_end.type = WindowFrameBoundType::kCurrentRow;
        wf->exclusion = excl;
        return Expression(std::move(wf));
      };
  const auto div_one_b = []() {
    return BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                               ColumnValueExp(ColumnName("t", "b")));
  };
  const auto run_win = [&](std::vector<NamedExpression> targets,
                           int64_t bound) {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    auto win = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kWindow, .target_list = std::move(targets)},
        std::move(scan));
    auto sel = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("", "$win0")), BO::kLessThanEquals,
               ConstantValueExp(Value(bound)))},
        std::move(win));
    normalize::LogicalTree tree{.root = std::move(sel), .context_memo = &memo};
    EXPECT_TRUE(normalize::NormalizeLogicalTree(tree, win_only).HasValue());
    return tree.root->kids[0]->expr.ranking_limit;
  };

  const Expression safe_rn = make_rn(ColumnValueExp(ColumnName("t", "g")),
                                     ColumnValueExp(ColumnName("t", "id")));

  EXPECT_FALSE(run_win({{"$win0", safe_rn},
                        {"$win1", make_rows_agg("SUM", {div_one_b()})}},
                       1)
                   .has_value());
  EXPECT_FALSE(
      run_win({{"$win0", safe_rn},
               {"$win1",
                make_rows_agg("SUM", {ColumnValueExp(ColumnName("t", "b"))})}},
              1)
          .has_value());
  EXPECT_FALSE(
      run_win({{"$win0", safe_rn},
               {"$win1",
                make_rows_agg("SUM", {ConstantValueExp(Value(int64_t{10}))})}},
              1)
          .has_value());
  EXPECT_FALSE(
      run_win({{"$win0", safe_rn},
               {"$win1",
                make_rows_agg("AVG", {ColumnValueExp(ColumnName("t", "b"))})}},
              1)
          .has_value());
  EXPECT_FALSE(run_win({{"$win0", safe_rn},
                        {"$win1", make_rows_agg("COUNT", {div_one_b()})}},
                       1)
                   .has_value());
  EXPECT_FALSE(run_win({{"$win0", safe_rn},
                        {"$win1", make_rows_agg(
                                      "COUNT", {FunctionCallExp("RAND", {})})}},
                       1)
                   .has_value());
  EXPECT_FALSE(run_win({{"$win0", safe_rn},
                        {"$win1", make_rows_agg("COUNT", {ColumnValueExp("*")},
                                                WindowFrameExclusion::kTies)}},
                       1)
                   .has_value());
  EXPECT_FALSE(run_win({{"$win0", make_rn(ColumnValueExp(ColumnName("t", "g")),
                                          div_one_b())}},
                       0)
                   .has_value());
  EXPECT_FALSE(
      run_win({{"$win0",
                make_rn(div_one_b(), ColumnValueExp(ColumnName("t", "id")))}},
              1)
          .has_value());

  EXPECT_EQ(
      run_win({{"$win0", safe_rn},
               {"$win1",
                make_rows_agg("SUM", {ConstantValueExp(Value(int64_t{1}))})}},
              1),
      std::optional<size_t>{1});
  EXPECT_EQ(run_win({{"$win0", safe_rn},
                     {"$win1", make_rows_agg("COUNT", {ColumnValueExp("*")})}},
                    1),
            std::optional<size_t>{1});
  EXPECT_EQ(run_win({{"$win0", safe_rn}}, 0), std::optional<size_t>{0});

  const auto make_framed_fv = [&](WindowFrameUnit unit, WindowFrameBound start,
                                  WindowFrameBound end,
                                  bool with_order_by = true) {
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = "FIRST_VALUE";
    wf->args.push_back(ColumnValueExp(ColumnName("t", "id")));
    wf->partition_by.push_back(ColumnValueExp(ColumnName("t", "g")));
    if (with_order_by) {
      wf->order_by.push_back(
          WindowOrderTerm{.expression = ColumnValueExp(ColumnName("t", "id")),
                          .ascending = true});
    }
    wf->has_frame = true;
    wf->frame_unit = unit;
    wf->frame_start = std::move(start);
    wf->frame_end = std::move(end);
    return Expression(std::move(wf));
  };
  const auto one = []() { return ConstantValueExp(Value(int64_t{1})); };
  const auto two = []() { return ConstantValueExp(Value(int64_t{2})); };
  using WFBT = WindowFrameBoundType;
  using WFU = WindowFrameUnit;

  for (const Expression& bad_frame : {
           make_framed_fv(WFU::kRows, {WFBT::kUnboundedFollowing, {}},
                          {WFBT::kUnboundedFollowing, {}}),
           make_framed_fv(WFU::kRows, {WFBT::kUnboundedPreceding, {}},
                          {WFBT::kUnboundedPreceding, {}}),
           make_framed_fv(WFU::kRows, {WFBT::kCurrentRow, {}},
                          {WFBT::kOffsetPreceding, one()}),
           make_framed_fv(WFU::kRows, {WFBT::kOffsetFollowing, one()},
                          {WFBT::kCurrentRow, {}}),
           make_framed_fv(WFU::kRows, {WFBT::kOffsetFollowing, two()},
                          {WFBT::kOffsetPreceding, one()}),
           make_framed_fv(WFU::kGroups, {WFBT::kCurrentRow, {}},
                          {WFBT::kCurrentRow, {}}, /*with_order_by=*/false),
           make_framed_fv(WFU::kRows, {WFBT::kOffsetPreceding, {}},
                          {WFBT::kCurrentRow, {}}),
           make_framed_fv(WFU::kRows, {WFBT::kCurrentRow, {}},
                          {WFBT::kOffsetFollowing, {}}),
       }) {
    EXPECT_FALSE(
        run_win({{"$win0", safe_rn}, {"$win1", bad_frame}}, 1).has_value());
  }
  EXPECT_EQ(run_win({{"$win0", safe_rn},
                     {"$win1", make_framed_fv(WFU::kRows,
                                              {WFBT::kOffsetPreceding, one()},
                                              {WFBT::kCurrentRow, {}})}},
                    1),
            std::optional<size_t>{1});

  const auto make_nav = [&](const std::string& fn,
                            std::vector<Expression> args) {
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = fn;
    wf->args = std::move(args);
    wf->partition_by.push_back(ColumnValueExp(ColumnName("t", "g")));
    wf->order_by.push_back(
        WindowOrderTerm{.expression = ColumnValueExp(ColumnName("t", "id")),
                        .ascending = true});
    wf->has_frame = true;
    wf->frame_unit = WFU::kRows;
    wf->frame_start = {WFBT::kUnboundedPreceding, {}};
    wf->frame_end = {WFBT::kCurrentRow, {}};
    return Expression(std::move(wf));
  };
  const Expression id_col = ColumnValueExp(ColumnName("t", "id"));
  for (const Expression& bad_nav : {
           make_nav("FIRST_VALUE", {}),
           make_nav("LAST_VALUE", {}),
           make_nav("FIRST_VALUE", {Expression{}}),
           make_nav("LAST_VALUE", {Expression{}}),
           make_nav("FIRST_VALUE", {id_col, id_col}),
           make_nav("LAST_VALUE", {id_col, id_col}),
       }) {
    EXPECT_FALSE(
        run_win({{"$win0", safe_rn}, {"$win1", bad_nav}}, 1).has_value());
  }
  EXPECT_EQ(run_win({{"$win0", safe_rn},
                     {"$win1", make_nav("FIRST_VALUE", {id_col})}},
                    1),
            std::optional<size_t>{1});
  EXPECT_EQ(
      run_win({{"$win0", safe_rn}, {"$win1", make_nav("LAST_VALUE", {id_col})}},
              1),
      std::optional<size_t>{1});
}

TEST(RboSargPropagationTest, Stage1bUsesValueContextForThreeValuedJoins) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;

  Schema lsc("l", {Column(ColumnName("l", "x"), ValueType::kInt64)});
  Schema rsc("r", {Column(ColumnName("r", "y"), ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"l", lsc}, {"r", rsc}});

  normalize::RboOptions simp_only;
  for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
    if (name != "simplify_selections_and_joins") {
      simp_only.disabled_passes.insert(name);
    }
  }

  const auto dirty_scan = [](const char* rel) {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = rel}, {}, {rel});
    return normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = ConstantValueExp(Value(true))},
        std::move(scan));
  };
  const auto make_join = [&](LO op, JoinKind jk, bool mark_na,
                             Expression pred) {
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(dirty_scan("l"));
    kids.push_back(dirty_scan("r"));
    LE le{.operation = op,
          .predicate = std::move(pred),
          .join_type = static_cast<uint8_t>(jk),
          .mark_null_aware = mark_na};
    if (jk == JoinKind::kMark) {
      le.mark_column = ColumnName("", "__mk");
    }
    return normalize::MakeLogicalNode(std::move(le), std::move(kids),
                                      {"l", "r"});
  };

  // Include nullable `l.x = r.y` so `NullAwareAntiPredAlwaysTwoValued` keeps
  // `kNullAwareAnti` three-valued instead of reducing it to 2VL `kAnti`.
  const auto nullable_and = [](Expression rhs) {
    return BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "x")), BO::kEquals,
                            ColumnValueExp(ColumnName("r", "y"))),
        BO::kAnd, std::move(rhs));
  };
  const auto indf_pred = [&]() {
    return nullable_and(BinaryExpressionExp(
        ColumnValueExp(ColumnName("l", "x")), BO::kIsNotDistinctFrom,
        ConstantValueExp(Value(int64_t{1}))));
  };
  const auto coalesce_pred = [&]() {
    return nullable_and(BinaryExpressionExp(
        FunctionCallExp("COALESCE", {ColumnValueExp(ColumnName("l", "x")),
                                     ConstantValueExp(Value(int64_t{1}))}),
        BO::kEquals, ConstantValueExp(Value(int64_t{2}))));
  };
  const auto self_eq_pred = [&]() {
    return nullable_and(
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "x")), BO::kEquals,
                            ColumnValueExp(ColumnName("l", "x"))));
  };

  // 1. Null-aware anti and 3VL mark joins preserve 3VL FALSE vs UNKNOWN.
  for (const bool is_mark : {false, true}) {
    const LO op = is_mark ? LO::kJoin : LO::kAntiJoin;
    const JoinKind jk = is_mark ? JoinKind::kMark : JoinKind::kNullAwareAnti;

    normalize::LogicalTree t_indf{
        .root = make_join(op, jk, is_mark, indf_pred()), .context_memo = &memo};
    ASSERT_TRUE(normalize::NormalizeLogicalTree(t_indf, simp_only).HasValue());
    EXPECT_EQ(t_indf.root->expr.join_type, static_cast<uint8_t>(jk));
    EXPECT_NE(
        (*t_indf.root->expr.predicate)->ToString().find("IS NOT DISTINCT"),
        std::string::npos)
        << (*t_indf.root->expr.predicate)->ToString();

    normalize::LogicalTree t_coal{
        .root = make_join(op, jk, is_mark, coalesce_pred()),
        .context_memo = &memo};
    ASSERT_TRUE(normalize::NormalizeLogicalTree(t_coal, simp_only).HasValue());
    EXPECT_EQ(t_coal.root->expr.join_type, static_cast<uint8_t>(jk));
    EXPECT_NE((*t_coal.root->expr.predicate)->ToString().find("coalesce"),
              std::string::npos)
        << (*t_coal.root->expr.predicate)->ToString();

    normalize::LogicalTree t_eq{
        .root = make_join(op, jk, is_mark, self_eq_pred()),
        .context_memo = &memo};
    ASSERT_TRUE(normalize::NormalizeLogicalTree(t_eq, simp_only).HasValue());
    EXPECT_EQ(t_eq.root->expr.join_type, static_cast<uint8_t>(jk));
    EXPECT_EQ((*t_eq.root->expr.predicate)->ToString().find("IS NOT NULL"),
              std::string::npos)
        << (*t_eq.root->expr.predicate)->ToString();
  }

  // 2. Non-3VL anti and non-null-aware mark joins still get predicate-context
  //    simplification (`x IS NOT DISTINCT FROM 1 -> x = 1`).
  for (const bool is_mark : {false, true}) {
    const LO op = is_mark ? LO::kJoin : LO::kAntiJoin;
    const JoinKind jk = is_mark ? JoinKind::kMark : JoinKind::kAnti;
    normalize::LogicalTree t_2vl{.root = make_join(op, jk, false, indf_pred()),
                                 .context_memo = &memo};
    ASSERT_TRUE(normalize::NormalizeLogicalTree(t_2vl, simp_only).HasValue());
    EXPECT_EQ((*t_2vl.root->expr.predicate)->ToString().find("IS NOT DISTINCT"),
              std::string::npos)
        << (*t_2vl.root->expr.predicate)->ToString();
  }

  // 3. Shared Expr pointer between 2VL and 3VL joins does not collide in
  //    RboRoundState seen_ptrs / seen_pred_keys in either traversal order.
  for (const bool three_val_first : {false, true}) {
    const Expression shared = indf_pred();
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    auto inner = make_join(LO::kJoin, JoinKind::kInner, false, shared);
    auto naa =
        make_join(LO::kAntiJoin, JoinKind::kNullAwareAnti, false, shared);
    if (three_val_first) {
      kids.push_back(std::move(naa));
      kids.push_back(std::move(inner));
    } else {
      kids.push_back(std::move(inner));
      kids.push_back(std::move(naa));
    }
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(LE{.operation = LO::kUnionAll},
                                           std::move(kids), {"l", "r"}),
        .context_memo = &memo};
    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, simp_only).HasValue());
    const auto& inner_node = *tree.root->kids[three_val_first ? 1 : 0];
    const auto& naa_node = *tree.root->kids[three_val_first ? 0 : 1];
    EXPECT_EQ((*inner_node.expr.predicate)->ToString().find("IS NOT DISTINCT"),
              std::string::npos)
        << (*inner_node.expr.predicate)->ToString();
    EXPECT_NE((*naa_node.expr.predicate)->ToString().find("IS NOT DISTINCT"),
              std::string::npos)
        << (*naa_node.expr.predicate)->ToString();
  }
}

TEST(RboSargPropagationTest, MergeLimitsAndWindowsPreserveRboInputFingerprint) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;

  Schema tsc("t", {Column(ColumnName("t", "a"), ValueType::kInt64),
                   Column(ColumnName("t", "b"), ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"t", tsc}});

  const auto total_rewrites = [](const std::vector<normalize::PassStats>& st) {
    size_t sum = 0;
    for (const auto& ps : st) {
      sum += ps.rewrites;
    }
    return sum;
  };

  // 1. Limit(3) -> Limit(10) -> UnionAll tightens pushed branch limits to 3.
  {
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"u1"}));
    kids.push_back(normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"u2"}));
    auto ua = normalize::MakeLogicalNode(LE{.operation = LO::kUnionAll},
                                         std::move(kids), {"u1", "u2"});
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kLimit, .limit_count = size_t{10}},
            std::move(ua)),
        .context_memo = &memo};

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree).HasValue());
    ASSERT_EQ(tree.root->kids[0]->kids[0]->expr.limit_count,
              std::optional<size_t>{10});
    ASSERT_EQ(tree.root->kids[0]->kids[1]->expr.limit_count,
              std::optional<size_t>{10});

    tree.root = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kLimit, .limit_count = size_t{3}},
        std::move(tree.root));
    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree).HasValue());

    EXPECT_EQ(tree.root->expr.operation, LO::kLimit);
    EXPECT_EQ(tree.root->expr.limit_count, std::optional<size_t>{3});
    EXPECT_NE(tree.root->rbo_flags & normalize::kRboUnionLimitPushed, 0U);
    EXPECT_EQ(tree.root->rbo_input_fingerprint, 3U);
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.limit_count,
              std::optional<size_t>{3});
    EXPECT_EQ(tree.root->kids[0]->kids[1]->expr.limit_count,
              std::optional<size_t>{3});

    // Looser outer limit stays at 3 and stabilizes without oscillating.
    tree.root = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kLimit, .limit_count = size_t{15}},
        std::move(tree.root));
    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree).HasValue());
    EXPECT_EQ(tree.root->expr.limit_count, std::optional<size_t>{3});
    EXPECT_EQ(tree.root->rbo_input_fingerprint, 3U);
    ASSIGN_OR_ASSERT_FAIL(std::vector<normalize::PassStats>, st2,
                          normalize::NormalizeLogicalTree(tree));
    EXPECT_EQ(total_rewrites(st2), 0U);
  }

  // 2. Limit(3) -> Limit(10) -> LeftJoin tightens pushed left limit to 3.
  {
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t1"}));
    kids.push_back(normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t2"}));
    auto lj = normalize::MakeLogicalNode(
        LE{.operation = LO::kOuterJoin, .join_type = 0}, std::move(kids),
        {"t1", "t2"});
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kLimit, .limit_count = size_t{10}},
            std::move(lj)),
        .context_memo = &memo};

    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree).HasValue());
    ASSERT_EQ(tree.root->kids[0]->kids[0]->expr.limit_count,
              std::optional<size_t>{10});

    tree.root = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kLimit, .limit_count = size_t{3}},
        std::move(tree.root));
    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree).HasValue());

    EXPECT_EQ(tree.root->expr.limit_count, std::optional<size_t>{3});
    EXPECT_NE(tree.root->rbo_flags & normalize::kRboLeftJoinLimitPushed, 0U);
    EXPECT_EQ(tree.root->rbo_input_fingerprint, 3U);
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.limit_count,
              std::optional<size_t>{3});
  }

  // 3. merge_adjacent_windows preserves kRboWindowPrefixPushed's fingerprint
  //    so subsequent tightening (`Selection(rn <= 3)`) still shrinks TopN(10).
  {
    auto rn_wf = std::make_shared<WindowFunctionCallExpression>();
    rn_wf->function = "ROW_NUMBER";
    rn_wf->order_by.push_back(WindowOrderTerm{
        .expression = ColumnValueExp(ColumnName("t", "a")), .ascending = true});
    auto cnt_wf = std::make_shared<WindowFunctionCallExpression>();
    cnt_wf->function = "COUNT";
    cnt_wf->args = {ColumnValueExp("*")};
    cnt_wf->order_by.push_back(WindowOrderTerm{
        .expression = ColumnValueExp(ColumnName("t", "a")), .ascending = true});
    cnt_wf->has_frame = true;
    cnt_wf->frame_unit = WindowFrameUnit::kRows;
    cnt_wf->frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
    cnt_wf->frame_end.type = WindowFrameBoundType::kCurrentRow;

    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    auto topn = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kTopN,
           .target_list = {
               NamedExpression("", ColumnValueExp(ColumnName("t", "a")))},
           .sort_ascending = {true},
           .sort_nulls_first = {std::nullopt},
           .limit_count = size_t{10},
           .limit_offset = 0},
        std::move(scan), "window-topk-push:");
    auto w_inner = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kWindow,
           .target_list = {NamedExpression("$win0", rn_wf)}},
        std::move(topn), "window-prefix-window:");
    w_inner->rbo_flags |= normalize::kRboWindowPrefixPushed;
    w_inner->rbo_input_fingerprint = 10U;
    auto w_outer = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kWindow,
           .target_list = {NamedExpression("$win1", cnt_wf)}},
        std::move(w_inner));
    normalize::LogicalTree tree{.root = std::move(w_outer),
                                .context_memo = &memo};

    normalize::RboOptions win_only;
    for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
      if (name != "simplify_and_schedule_windows") {
        win_only.disabled_passes.insert(name);
      }
    }
    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, win_only).HasValue());

    ASSERT_EQ(tree.root->expr.operation, LO::kWindow);
    EXPECT_EQ(tree.root->expr.target_list.size(), 2U);
    EXPECT_NE(tree.root->rbo_flags & normalize::kRboWindowPrefixPushed, 0U);
    EXPECT_EQ(tree.root->rbo_input_fingerprint, 10U);

    tree.root = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("", "$win0")), BO::kLessThanEquals,
               ConstantValueExp(Value(int64_t{3})))},
        std::move(tree.root));
    ASSERT_TRUE(normalize::NormalizeLogicalTree(tree, win_only).HasValue());

    const auto& merged_win = *tree.root->kids[0];
    EXPECT_EQ(merged_win.expr.ranking_limit, std::optional<size_t>{3});
    EXPECT_EQ(merged_win.rbo_input_fingerprint, 3U);
    EXPECT_EQ(merged_win.kids[0]->expr.operation, LO::kTopN);
    EXPECT_EQ(merged_win.kids[0]->expr.limit_count, std::optional<size_t>{3});
  }
}

normalize::RboOptions SimplifyProjectionsOnlyOptions() {
  normalize::RboOptions opts;
  for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
    if (name != "simplify_projections") {
      opts.disabled_passes.insert(name);
    }
  }
  return opts;
}

size_t TotalRboRewrites(const std::vector<normalize::PassStats>& stats) {
  size_t sum = 0;
  for (const auto& ps : stats) {
    sum += ps.rewrites;
  }
  return sum;
}

TEST(RboSargPropagationTest, TopDownColumnPruningNestedProjectionAndEffects) {
  using LE = cascades::LogicalExpression;
  using LO = cascades::LogicalOperator;
  using BO = BinaryOperation;

  const Schema tsc(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"t", tsc}});
  const normalize::RboOptions proj_only = SimplifyProjectionsOnlyOptions();

  // Nested projections separated by kSort (with output_schema) and kSelection.
  {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    auto p_inner = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("a", ColumnValueExp(ColumnName("t", "a"))),
               NamedExpression("b", ColumnValueExp(ColumnName("t", "b"))),
               NamedExpression("c", ColumnValueExp(ColumnName("t", "c"))),
               NamedExpression("d", ColumnValueExp(ColumnName("t", "d")))},
           .output_schema = tsc},
        std::move(scan));
    auto sel = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate =
               BinaryExpressionExp(ColumnValueExp("c"), BO::kGreaterThan,
                                   ConstantValueExp(Value(int64_t{0})))},
        std::move(p_inner));
    auto p_mid = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("a", ColumnValueExp("a")),
                           NamedExpression("b", ColumnValueExp("b")),
                           NamedExpression("d", ColumnValueExp("d"))},
           .output_schema = Schema("m", {Column("a", ValueType::kInt64),
                                         Column("b", ValueType::kInt64),
                                         Column("d", ValueType::kInt64)})},
        std::move(sel));
    auto srt = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSort,
           .target_list = {NamedExpression("", ColumnValueExp("b"))},
           .sort_ascending = {true},
           .sort_nulls_first = {std::nullopt},
           .output_schema = Schema("m", {Column("a", ValueType::kInt64),
                                         Column("b", ValueType::kInt64),
                                         Column("d", ValueType::kInt64)})},
        std::move(p_mid));
    auto p_root = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("a", ColumnValueExp("a"))}},
        std::move(srt));
    normalize::LogicalTree tree{.root = std::move(p_root),
                                .context_memo = &memo};

    auto st1 = normalize::NormalizeLogicalTree(tree, proj_only);
    auto st2 = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st1.HasValue()) << st1.GetStatus().GetMessage();
    ASSERT_TRUE(st2.HasValue()) << st2.GetStatus().GetMessage();
    EXPECT_GT(TotalRboRewrites(st1.Value()), 0U);
    EXPECT_EQ(TotalRboRewrites(st2.Value()), 0U);
    const auto& out_srt = *tree.root->kids[0];
    const auto& out_mid = *out_srt.kids[0];
    const auto& out_in = *out_mid.kids[0]->kids[0];
    EXPECT_EQ(out_srt.expr.output_schema.ColumnCount(), 2U);
    ASSERT_EQ(out_mid.expr.target_list.size(), 2U);
    EXPECT_EQ(out_mid.expr.output_schema.ColumnCount(), 2U);
    EXPECT_EQ(out_mid.expr.target_list[0].name, "a");
    EXPECT_EQ(out_mid.expr.target_list[1].name, "b");
    ASSERT_EQ(out_in.expr.target_list.size(), 3U);
    EXPECT_EQ(out_in.expr.output_schema.ColumnCount(), 3U);
    EXPECT_EQ(out_in.expr.target_list[0].name, "a");
    EXPECT_EQ(out_in.expr.target_list[1].name, "b");
    EXPECT_EQ(out_in.expr.target_list[2].name, "c");
  }

  // Throwing (1/0), volatile (RAND()), parameter slot, and wildcard `*` stay.
  {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    const Expression boom =
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                            ConstantValueExp(Value(int64_t{0})));
    const Expression rnd = FunctionCallExp("RAND", {});
    const Expression param =
        std::make_shared<ParameterSlot>(size_t{0}, Value(int64_t{7}));
    auto p_in = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("a", ColumnValueExp(ColumnName("t", "a"))),
               NamedExpression("boom", boom), NamedExpression("r", rnd),
               NamedExpression("p", param),
               NamedExpression("drop_me",
                               ColumnValueExp(ColumnName("t", "b")))}},
        std::move(scan));
    auto srt = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSort,
           .target_list = {NamedExpression("", ColumnValueExp("a"))},
           .sort_ascending = {true},
           .sort_nulls_first = {std::nullopt}},
        std::move(p_in));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {NamedExpression("a", ColumnValueExp("a"))}},
            std::move(srt)),
        .context_memo = &memo};

    auto st1 = normalize::NormalizeLogicalTree(tree, proj_only);
    auto st2 = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st1.HasValue()) << st1.GetStatus().GetMessage();
    ASSERT_TRUE(st2.HasValue()) << st2.GetStatus().GetMessage();
    EXPECT_EQ(TotalRboRewrites(st2.Value()), 0U);
    const auto& kept = tree.root->kids[0]->kids[0]->expr.target_list;
    ASSERT_EQ(kept.size(), 4U);
    EXPECT_EQ(kept[0].name, "a");
    EXPECT_EQ(kept[1].name, "boom");
    EXPECT_EQ(kept[2].name, "r");
    EXPECT_EQ(kept[3].name, "p");
  }

  // Wildcard `*` target in inner projection fails closed (keeps all targets).
  {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    auto p_in = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("", ColumnValueExp(ColumnName("", "*"))),
               NamedExpression("b", ColumnValueExp(ColumnName("t", "b")))}},
        std::move(scan));
    auto srt = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSort,
           .target_list = {NamedExpression("", ColumnValueExp("a"))},
           .sort_ascending = {true},
           .sort_nulls_first = {std::nullopt}},
        std::move(p_in));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {NamedExpression("a", ColumnValueExp("a"))}},
            std::move(srt)),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.target_list.size(), 2U);
  }
}

TEST(RboSargPropagationTest, TopDownColumnPruningWindowAndAggregation) {
  using LE = cascades::LogicalExpression;
  using LO = cascades::LogicalOperator;
  using BO = BinaryOperation;
  using AT = AggregationType;

  const Schema tsc(
      "t", {Column("g", ValueType::kInt64), Column("a", ValueType::kInt64),
            Column("b", ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"t", tsc}});
  const normalize::RboOptions proj_only = SimplifyProjectionsOnlyOptions();

  auto make_wf = [](std::string fn, std::vector<Expression> args,
                    bool with_order) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = std::move(fn);
    w->args = std::move(args);
    if (with_order) {
      w->order_by.push_back(
          WindowOrderTerm{.expression = ColumnValueExp(ColumnName("t", "a")),
                          .ascending = true});
    }
    return Expression(std::move(w));
  };

  // Window: drop safe unused COUNT(*), keep used rn (remapping
  // ranking_limit_slot 1 -> 0), keep SUM(t.b) and NTILE(0).
  {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    auto win = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kWindow,
           .target_list = {
               NamedExpression("cnt",
                               make_wf("COUNT", {ColumnValueExp("*")}, false)),
               NamedExpression("rn", make_wf("ROW_NUMBER", {}, true)),
               NamedExpression("s",
                               make_wf("SUM", {ColumnValueExp("t.b")}, false)),
               NamedExpression(
                   "bad",
                   make_wf("NTILE", {ConstantValueExp(Value(int64_t{0}))},
                           false))},
           .ranking_limit = size_t{5},
           .ranking_limit_slot = size_t{1}},
        std::move(scan));
    win->rbo_flags = normalize::kRboWindowPrefixPushed;
    win->rbo_input_fingerprint = 5U;
    auto sel = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("t", "a")), BO::kGreaterThan,
               ConstantValueExp(Value(int64_t{0})))},
        std::move(win));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {
                   NamedExpression("a", ColumnValueExp(ColumnName("t", "a"))),
                   NamedExpression("rn", ColumnValueExp("rn"))}},
            std::move(sel)),
        .context_memo = &memo};

    auto st1 = normalize::NormalizeLogicalTree(tree, proj_only);
    auto st2 = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st1.HasValue()) << st1.GetStatus().GetMessage();
    ASSERT_TRUE(st2.HasValue()) << st2.GetStatus().GetMessage();
    EXPECT_EQ(TotalRboRewrites(st2.Value()), 0U);
    const auto& out_w = *tree.root->kids[0]->kids[0];
    ASSERT_EQ(out_w.expr.operation, LO::kWindow);
    ASSERT_EQ(out_w.expr.target_list.size(), 3U);
    EXPECT_EQ(out_w.expr.target_list[0].name, "rn");
    EXPECT_EQ(out_w.expr.target_list[1].name, "s");
    EXPECT_EQ(out_w.expr.target_list[2].name, "bad");
    EXPECT_EQ(out_w.expr.ranking_limit, std::optional<size_t>{5});
    EXPECT_EQ(out_w.expr.ranking_limit_slot, std::optional<size_t>{0});
    EXPECT_EQ(out_w.rbo_flags, normalize::kRboWindowPrefixPushed);
    EXPECT_EQ(out_w.rbo_input_fingerprint, 5U);
  }

  // Fully unused safe window (behind kSelection, no ranking_limit) is removed.
  {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    auto win = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kWindow,
           .target_list = {
               NamedExpression("rn", make_wf("ROW_NUMBER", {}, true))}},
        std::move(scan));
    auto sel = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("t", "a")), BO::kGreaterThan,
               ConstantValueExp(Value(int64_t{0})))},
        std::move(win));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {
                   NamedExpression("a", ColumnValueExp(ColumnName("t", "a")))}},
            std::move(sel)),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.operation, LO::kScan);
  }

  // Aggregation: drop safe unused MAX(t.b), keep used COUNT(*), HAVING-used
  // MIN(t.a), throwing MIN(1/0), and SUM(t.b); keep output_schema in sync.
  {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    const Expression div0 =
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                            ConstantValueExp(Value(int64_t{0})));
    const Schema agg_sc(
        "ag",
        {Column("g", ValueType::kInt64), Column("c1", ValueType::kInt64),
         Column("mb", ValueType::kInt64), Column("ha", ValueType::kInt64),
         Column("bad", ValueType::kInt64), Column("sb", ValueType::kInt64)});
    auto agg = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .predicate =
               BinaryExpressionExp(ColumnValueExp("ha"), BO::kGreaterThan,
                                   ConstantValueExp(Value(int64_t{0}))),
           .target_list = {
               NamedExpression(
                   "c1", AggregateExpressionExp(AT::kCount, ColumnValueExp("*"),
                                                false)),
               NamedExpression(
                   "mb", AggregateExpressionExp(AT::kMax, ColumnValueExp("t.b"),
                                                false)),
               NamedExpression(
                   "ha", AggregateExpressionExp(AT::kMin, ColumnValueExp("t.a"),
                                                false)),
               NamedExpression("bad",
                               AggregateExpressionExp(AT::kMin, div0, false)),
               NamedExpression(
                   "sb", AggregateExpressionExp(AT::kSum, ColumnValueExp("t.b"),
                                                false))},
           .output_schema = agg_sc,
           .grouping_sets = {ColumnValueExp(ColumnName("t", "g"))}},
        std::move(scan));
    agg->rbo_flags = normalize::kRboHavingExtremumPushed;
    agg->rbo_input_fingerprint = 42U;
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {NamedExpression("g", ColumnValueExp("g")),
                               NamedExpression("c1", ColumnValueExp("c1"))}},
            std::move(agg)),
        .context_memo = &memo};

    auto st1 = normalize::NormalizeLogicalTree(tree, proj_only);
    auto st2 = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st1.HasValue()) << st1.GetStatus().GetMessage();
    ASSERT_TRUE(st2.HasValue()) << st2.GetStatus().GetMessage();
    EXPECT_EQ(TotalRboRewrites(st2.Value()), 0U);
    const auto& out_a = *tree.root->kids[0];
    ASSERT_EQ(out_a.expr.target_list.size(), 4U);
    EXPECT_EQ(out_a.expr.target_list[0].name, "c1");
    EXPECT_EQ(out_a.expr.target_list[1].name, "ha");
    EXPECT_EQ(out_a.expr.target_list[2].name, "bad");
    EXPECT_EQ(out_a.expr.target_list[3].name, "sb");
    ASSERT_EQ(out_a.expr.output_schema.ColumnCount(), 5U);
    EXPECT_EQ(out_a.expr.output_schema.GetColumn(0).Name().name, "g");
    EXPECT_EQ(out_a.expr.output_schema.GetColumn(1).Name().name, "c1");
    EXPECT_EQ(out_a.expr.output_schema.GetColumn(2).Name().name, "ha");
    EXPECT_EQ(out_a.rbo_flags, normalize::kRboHavingExtremumPushed);
    EXPECT_EQ(out_a.rbo_input_fingerprint, 42U);
  }

  // Aggregation retains at least 1 aggregate target when only group key is used
  // so ImplAggregation still lowers via AggregationPlan.
  {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t"}, {}, {"t"});
    auto agg = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {
               NamedExpression(
                   "c1", AggregateExpressionExp(AT::kCount,
                                                ColumnValueExp("t.a"), false)),
               NamedExpression(
                   "mb", AggregateExpressionExp(AT::kMax, ColumnValueExp("t.b"),
                                                false))},
           .grouping_sets = {ColumnValueExp(ColumnName("t", "g"))}},
        std::move(scan));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {NamedExpression("g", ColumnValueExp("g"))}},
            std::move(agg)),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    ASSERT_EQ(tree.root->kids[0]->expr.target_list.size(), 1U);
    EXPECT_EQ(tree.root->kids[0]->expr.target_list[0].name, "c1");
  }
}

TEST(RboSargPropagationTest, TopDownColumnPruningSetOpsAndDistinct) {
  using LE = cascades::LogicalExpression;
  using LO = cascades::LogicalOperator;
  using BO = BinaryOperation;

  const Schema s1(
      "t1", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
             Column("c", ValueType::kInt64)});
  const Schema s2(
      "t2", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
             Column("z", ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"t1", s1}, {"t2", s2}});
  const normalize::RboOptions proj_only = SimplifyProjectionsOnlyOptions();

  auto make_setop_tree = [&](LO op, bool second_branch_throws_col1,
                             bool second_branch_sorts_col1) {
    auto b0 = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("a", ColumnValueExp(ColumnName("t1", "a"))),
               NamedExpression("b", ColumnValueExp(ColumnName("t1", "b"))),
               NamedExpression("c", ColumnValueExp(ColumnName("t1", "c")))},
           .output_schema = s1},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "t1"},
                                   {}, {"t1"}));
    Expression b1_col1 =
        second_branch_throws_col1
            ? BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                  BO::kDivide,
                                  ConstantValueExp(Value(int64_t{0})))
            : ColumnValueExp(ColumnName("t2", "y"));
    auto b1_proj = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("x", ColumnValueExp(ColumnName("t2", "x"))),
               NamedExpression("y", std::move(b1_col1)),
               NamedExpression("z", ColumnValueExp(ColumnName("t2", "z")))},
           .output_schema = s2},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "t2"},
                                   {}, {"t2"}));
    std::unique_ptr<normalize::LogicalNode> b1 = std::move(b1_proj);
    if (second_branch_sorts_col1) {
      b1 = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kSort,
             .target_list = {NamedExpression("", ColumnValueExp("y"))},
             .sort_ascending = {true},
             .sort_nulls_first = {std::nullopt}},
          std::move(b1));
    }
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(std::move(b0));
    kids.push_back(std::move(b1));
    auto u =
        normalize::MakeLogicalNode(LE{.operation = op, .output_schema = s1},
                                   std::move(kids), {"t1", "t2"});
    auto srt = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSort,
           .target_list = {NamedExpression("", ColumnValueExp("a"))},
           .sort_ascending = {true},
           .sort_nulls_first = {std::nullopt}},
        std::move(u));
    return normalize::LogicalTree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {NamedExpression("a", ColumnValueExp("a"))}},
            std::move(srt)),
        .context_memo = &memo};
  };

  // UNION ALL drops positions 1 and 2 across both differently named branches.
  {
    auto tree = make_setop_tree(LO::kUnionAll, false, false);

    auto st1 = normalize::NormalizeLogicalTree(tree, proj_only);
    auto st2 = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st1.HasValue()) << st1.GetStatus().GetMessage();
    ASSERT_TRUE(st2.HasValue()) << st2.GetStatus().GetMessage();
    EXPECT_EQ(TotalRboRewrites(st2.Value()), 0U);
    const auto& u = *tree.root->kids[0]->kids[0];
    EXPECT_EQ(u.expr.output_schema.ColumnCount(), 1U);
    ASSERT_EQ(u.kids[0]->expr.target_list.size(), 1U);
    ASSERT_EQ(u.kids[1]->expr.target_list.size(), 1U);
    EXPECT_EQ(u.kids[0]->expr.target_list[0].name, "a");
    EXPECT_EQ(u.kids[1]->expr.target_list[0].name, "x");
  }

  // UNION ALL keeps position 1 in BOTH branches when branch 1 throws on col 1.
  {
    auto tree = make_setop_tree(LO::kUnionAll, true, false);

    auto st = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    const auto& u = *tree.root->kids[0]->kids[0];
    EXPECT_EQ(u.expr.output_schema.ColumnCount(), 2U);
    EXPECT_EQ(u.kids[0]->expr.target_list.size(), 2U);
    EXPECT_EQ(u.kids[1]->expr.target_list.size(), 2U);
  }

  // UNION ALL keeps position 1 in BOTH branches when branch 1 sorts by col 1.
  {
    auto tree = make_setop_tree(LO::kUnionAll, false, true);

    auto st = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    const auto& u = *tree.root->kids[0]->kids[0];
    EXPECT_EQ(u.expr.output_schema.ColumnCount(), 2U);
    EXPECT_EQ(u.kids[0]->expr.target_list.size(), 2U);
    EXPECT_EQ(u.kids[1]->kids[0]->expr.target_list.size(), 2U);
  }

  // Distinct and bag set-ops never drop columns from any branch.
  for (const LO op : {LO::kUnion, LO::kIntersect, LO::kIntersectAll,
                      LO::kExcept, LO::kExceptAll}) {
    auto tree = make_setop_tree(op, false, false);

    auto st = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    const auto& u = *tree.root->kids[0]->kids[0];
    EXPECT_EQ(u.kids[0]->expr.target_list.size(), 3U);
    EXPECT_EQ(u.kids[1]->expr.target_list.size(), 3U);
  }

  // kDistinct depends on all child columns.
  {
    auto p_in = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("a", ColumnValueExp(ColumnName("t1", "a"))),
               NamedExpression("b", ColumnValueExp(ColumnName("t1", "b")))}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "t1"},
                                   {}, {"t1"}));
    auto dist = normalize::MakeUnaryLogicalNode(LE{.operation = LO::kDistinct},
                                                std::move(p_in));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {NamedExpression("a", ColumnValueExp("a"))}},
            std::move(dist)),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.target_list.size(), 2U);
  }
}

TEST(RboSargPropagationTest,
     TopDownColumnPruningJoinsApplyUnnestCountStarAmbiguousAndCte) {
  using LE = cascades::LogicalExpression;
  using LO = cascades::LogicalOperator;
  using BO = BinaryOperation;

  const Schema s1(
      "t1", {Column("a", ValueType::kInt64), Column("k", ValueType::kInt64),
             Column("g", ValueType::kInt64), Column("u", ValueType::kInt64),
             Column("arr", ValueType::kArray)});
  const Schema s2(
      "t2", {Column("a", ValueType::kInt64), Column("k", ValueType::kInt64),
             Column("v", ValueType::kInt64)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"t1", s1}, {"t2", s2}});
  const normalize::RboOptions proj_only = SimplifyProjectionsOnlyOptions();

  // kSemiJoin routes join key only (not bare outer `a`) to right side.
  {
    auto lp = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("", ColumnValueExp(ColumnName("t1", "a"))),
               NamedExpression("", ColumnValueExp(ColumnName("t1", "k"))),
               NamedExpression("", ColumnValueExp(ColumnName("t1", "u")))}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "t1"},
                                   {}, {"t1"}));
    auto rp = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("", ColumnValueExp(ColumnName("t2", "a"))),
               NamedExpression("", ColumnValueExp(ColumnName("t2", "k"))),
               NamedExpression("", ColumnValueExp(ColumnName("t2", "v")))}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "t2"},
                                   {}, {"t2"}));
    std::vector<std::unique_ptr<normalize::LogicalNode>> jk;
    jk.push_back(std::move(lp));
    jk.push_back(std::move(rp));
    auto sj = normalize::MakeLogicalNode(
        LE{.operation = LO::kSemiJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("t1", "k")), BO::kEquals,
               ColumnValueExp(ColumnName("t2", "k")))},
        std::move(jk), {"t1", "t2"});
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {NamedExpression("a", ColumnValueExp("a"))}},
            std::move(sj)),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.target_list.size(), 2U);
    EXPECT_EQ(tree.root->kids[0]->kids[1]->expr.target_list.size(), 1U);
  }

  // 2-child kApply with empty correlated_columns retains inner-referenced t1.k
  // and demand_guard-referenced t1.g while dropping t1.u.
  {
    auto lp = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("", ColumnValueExp(ColumnName("t1", "a"))),
               NamedExpression("", ColumnValueExp(ColumnName("t1", "k"))),
               NamedExpression("", ColumnValueExp(ColumnName("t1", "g"))),
               NamedExpression("", ColumnValueExp(ColumnName("t1", "u")))}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "t1"},
                                   {}, {"t1"}));
    auto inner = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("t2", "k")), BO::kEquals,
               ColumnValueExp(ColumnName("t1", "k")))},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "t2"},
                                   {}, {"t2"}));
    std::vector<std::unique_ptr<normalize::LogicalNode>> ak;
    ak.push_back(std::move(lp));
    ak.push_back(std::move(inner));
    auto ap = normalize::MakeLogicalNode(
        LE{.operation = LO::kApply,
           .table = "sub",
           .join_type = static_cast<uint8_t>(JoinKind::kLeftOuter),
           .demand_guard = BinaryExpressionExp(
               ColumnValueExp(ColumnName("t1", "g")), BO::kGreaterThan,
               ConstantValueExp(Value(int64_t{0})))},
        std::move(ak), {"t1", "t2"});
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {NamedExpression(
                   "a", ColumnValueExp(ColumnName("t1", "a")))}},
            std::move(ap)),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.target_list.size(), 3U);
  }

  // kUnnest retains array expression column `t1.arr` and outer `t1.a`.
  {
    auto p_in = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("", ColumnValueExp(ColumnName("t1", "a"))),
               NamedExpression("", ColumnValueExp(ColumnName("t1", "arr"))),
               NamedExpression("", ColumnValueExp(ColumnName("t1", "u")))}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "t1"},
                                   {}, {"t1"}));
    auto un = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kUnnest,
           .predicate = ColumnValueExp(ColumnName("t1", "arr")),
           .unnest_alias = "elem"},
        std::move(p_in));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {
                   NamedExpression("a", ColumnValueExp(ColumnName("t1", "a"))),
                   NamedExpression("elem", ColumnValueExp("elem"))}},
            std::move(un)),
        .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.target_list.size(), 2U);
  }

  // COUNT(*) keeps at least 1 target column (never drops all targets).
  {
    auto p_in = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("a", ColumnValueExp(ColumnName("t1", "a"))),
               NamedExpression("k", ColumnValueExp(ColumnName("t1", "k"))),
               NamedExpression("u", ColumnValueExp(ColumnName("t1", "u")))}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "t1"},
                                   {}, {"t1"}));
    auto agg = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression(
               "cnt", AggregateExpressionExp(AggregationType::kCount,
                                             ColumnValueExp("*"), false))}},
        std::move(p_in));
    normalize::LogicalTree tree{.root = std::move(agg), .context_memo = &memo};

    auto st = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(tree.root->kids[0]->expr.target_list.size(), 1U);
  }

  // Ambiguous bare name fails closed; unambiguous qualified name and
  // case-insensitive match prune cleanly.
  {
    auto make_dup_tree = [&](const ColumnName& req_col) {
      std::vector<std::unique_ptr<normalize::LogicalNode>> jk;
      jk.push_back(normalize::MakeLogicalNode(
          LE{.operation = LO::kScan, .table = "t1"}, {}, {"t1"}));
      jk.push_back(normalize::MakeLogicalNode(
          LE{.operation = LO::kScan, .table = "t2"}, {}, {"t2"}));
      auto join = normalize::MakeLogicalNode(LE{.operation = LO::kCrossJoin},
                                             std::move(jk), {"t1", "t2"});
      auto p_in = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection,
             .target_list = {
                 NamedExpression("", ColumnValueExp(ColumnName("t1", "a"))),
                 NamedExpression("", ColumnValueExp(ColumnName("t2", "a"))),
                 NamedExpression("", ColumnValueExp(ColumnName("t1", "u")))}},
          std::move(join));
      auto srt = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kSort,
             .target_list = {NamedExpression("", ColumnValueExp(req_col))},
             .sort_ascending = {true},
             .sort_nulls_first = {std::nullopt}},
          std::move(p_in));
      return normalize::LogicalTree{.root = normalize::MakeUnaryLogicalNode(
                                        LE{.operation = LO::kProjection,
                                           .target_list = {NamedExpression(
                                               "r", ColumnValueExp(req_col))}},
                                        std::move(srt)),
                                    .context_memo = &memo};
    };

    auto amb = make_dup_tree(ColumnName("", "a"));
    auto qual = make_dup_tree(ColumnName("T1", "A"));

    ASSERT_TRUE(normalize::NormalizeLogicalTree(amb, proj_only).HasValue());
    ASSERT_TRUE(normalize::NormalizeLogicalTree(qual, proj_only).HasValue());

    EXPECT_EQ(amb.root->kids[0]->kids[0]->expr.target_list.size(), 3U);
    ASSERT_EQ(qual.root->kids[0]->kids[0]->expr.target_list.size(), 1U);
    EXPECT_EQ(
        qual.root->kids[0]->kids[0]->expr.target_list[0].expression->ToString(),
        "t1.a");
  }

  // Multi-ref CTE with sorted producer keeps ORDER BY key and union of
  // consumer demands, drops unused column, updates schemas, sets flag, and
  // preserves rbo_input_fingerprint.
  {
    const Schema cte_sc(
        "c", {Column("a", ValueType::kInt64), Column("k", ValueType::kInt64),
              Column("u", ValueType::kInt64)});
    cascades::Memo cm;
    cm.SetTableSchemas({{"t1", s1}});
    const plan_ir::CteId cid = cm.MutableCtes().Register(
        plan_ir::CteMeta{.name = "c", .output_schema = cte_sc});
    auto p_body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("a", ColumnValueExp(ColumnName("t1", "a"))),
               NamedExpression("k", ColumnValueExp(ColumnName("t1", "k"))),
               NamedExpression("u", ColumnValueExp(ColumnName("t1", "u")))}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "t1"},
                                   {}, {"t1"}));
    auto srt = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSort,
           .target_list = {NamedExpression("", ColumnValueExp("k"))},
           .sort_ascending = {true},
           .sort_nulls_first = {std::nullopt},
           .output_schema = cte_sc},
        std::move(p_body));
    auto prod =
        normalize::MakeUnaryLogicalNode(LE{.operation = LO::kCteProducer,
                                           .output_schema = cte_sc,
                                           .cte_name = "c",
                                           .cte_id = cid},
                                        std::move(srt));
    auto c1 = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                            .table = "c1",
                                            .output_schema = cte_sc,
                                            .cte_name = "c",
                                            .cte_id = cid},
                                         {}, {"c1"});
    auto c2 = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                            .table = "c2",
                                            .output_schema = cte_sc,
                                            .cte_name = "c",
                                            .cte_id = cid},
                                         {}, {"c2"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> jk;
    jk.push_back(std::move(c1));
    jk.push_back(std::move(c2));
    auto join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c1", "a")), BO::kEquals,
               ColumnValueExp(ColumnName("c2", "a")))},
        std::move(jk), {"c1", "c2"});
    auto top = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("a", ColumnValueExp(ColumnName("c1", "a")))}},
        std::move(join));
    std::vector<std::unique_ptr<normalize::LogicalNode>> ak;
    ak.push_back(std::move(prod));
    ak.push_back(std::move(top));
    auto anc = normalize::MakeLogicalNode(
        LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
        std::move(ak), {"c1", "c2"});
    anc->rbo_flags = normalize::kRboCteDisjPushed;
    anc->rbo_input_fingerprint = 99U;
    normalize::LogicalTree tree{.root = std::move(anc), .context_memo = &cm};

    auto st1 = normalize::NormalizeLogicalTree(tree, proj_only);
    auto st2 = normalize::NormalizeLogicalTree(tree, proj_only);

    ASSERT_TRUE(st1.HasValue()) << st1.GetStatus().GetMessage();
    ASSERT_TRUE(st2.HasValue()) << st2.GetStatus().GetMessage();
    EXPECT_EQ(TotalRboRewrites(st2.Value()), 0U);
    EXPECT_NE(tree.root->rbo_flags & normalize::kRboCteColPruned, 0U);
    EXPECT_NE(tree.root->rbo_flags & normalize::kRboCteDisjPushed, 0U);
    EXPECT_EQ(tree.root->rbo_input_fingerprint, 99U);
    EXPECT_EQ(tree.root->kids[0]->expr.output_schema.ColumnCount(), 2U);
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.output_schema.ColumnCount(),
              2U);
    EXPECT_EQ(tree.root->kids[0]->kids[0]->kids[0]->expr.target_list.size(),
              2U);
    EXPECT_EQ(
        tree.root->kids[1]->kids[0]->kids[0]->expr.output_schema.ColumnCount(),
        2U);
    EXPECT_EQ(
        tree.root->kids[1]->kids[0]->kids[1]->expr.output_schema.ColumnCount(),
        2U);
  }
}

Schema MixedDomainSchema() {
  return Schema("t", {Column(ColumnName("t", "id"), ValueType::kInt64),
                      Column(ColumnName("t", "arr"), ValueType::kArray),
                      Column(ColumnName("t", "st"), ValueType::kStruct),
                      Column(ColumnName("t", "s"), ValueType::kVarChar),
                      Column(ColumnName("t", "d"), ValueType::kDouble)});
}

Expression MixedDomainCol(const char* name) {
  return ColumnValueExp(ColumnName("t", name));
}

std::unique_ptr<normalize::LogicalNode> MixedDomainScan() {
  return normalize::MakeLogicalNode(
      cascades::LogicalExpression{.operation = cascades::LogicalOperator::kScan,
                                  .table = "t"},
      {}, {"t"});
}

// A ranking call, or a running ROWS aggregate when `args` is not empty.
Expression OrderedWindowCall(const std::string& fn,
                             std::vector<Expression> args, Expression order) {
  auto wf = std::make_shared<WindowFunctionCallExpression>();
  wf->function = fn;
  wf->order_by.push_back(
      WindowOrderTerm{.expression = std::move(order), .ascending = true});
  if (!args.empty()) {
    wf->has_frame = true;
    wf->frame_unit = WindowFrameUnit::kRows;
    wf->frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
    wf->frame_end.type = WindowFrameBoundType::kCurrentRow;
  }
  wf->args = std::move(args);
  return Expression(std::move(wf));
}

TEST(RboSargPropagationTest, WindowTopKNeedsProvenArgumentDomain) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;

  cascades::Memo memo;
  memo.SetTableSchemas({{"t", MixedDomainSchema()}});

  // `rn <= 1` may cut rows below `fn(arg)` only if it cannot raise on them.
  normalize::RboOptions win_only;
  for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
    if (name != "simplify_and_schedule_windows") {
      win_only.disabled_passes.insert(name);
    }
  }
  const auto bounded = [&](const std::string& fn, Expression arg,
                           std::vector<NamedExpression> projected = {}) {
    auto input = MixedDomainScan();
    const Expression order =
        projected.empty() ? MixedDomainCol("id") : ColumnValueExp("id");
    if (!projected.empty()) {
      input = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection, .target_list = std::move(projected)},
          std::move(input));
    }
    auto win = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kWindow,
           .target_list = {
               NamedExpression("$win0",
                               OrderedWindowCall("ROW_NUMBER", {}, order)),
               NamedExpression(
                   "$win1", OrderedWindowCall(fn, {std::move(arg)}, order))}},
        std::move(input));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection,
               .predicate = BinaryExpressionExp(
                   ColumnValueExp(ColumnName("", "$win0")), BO::kLessThanEquals,
                   ConstantValueExp(Value(int64_t{1})))},
            std::move(win)),
        .context_memo = &memo};
    EXPECT_TRUE(normalize::NormalizeLogicalTree(tree, win_only).HasValue());
    const auto& out = *tree.root->kids[0];
    const bool limited = out.expr.ranking_limit.has_value();
    EXPECT_EQ(out.kids[0]->expr.operation == LO::kTopN, limited);
    return limited;
  };

  EXPECT_FALSE(bounded("MIN", MixedDomainCol("arr")));
  EXPECT_FALSE(bounded("MAX", MixedDomainCol("st")));
  EXPECT_FALSE(bounded("BIT_AND", MixedDomainCol("s")));
  EXPECT_FALSE(bounded("BIT_OR", MixedDomainCol("d")));
  EXPECT_FALSE(bounded("MIN", ColumnValueExp(ColumnName("u", "id"))));
  EXPECT_TRUE(bounded("MIN", MixedDomainCol("id")));
  EXPECT_TRUE(bounded("MAX", MixedDomainCol("s")));
  EXPECT_TRUE(bounded("BIT_XOR", MixedDomainCol("id")));
  // The projected alias decides, not a stored column of the same name.
  EXPECT_FALSE(bounded("MIN", ColumnValueExp("s"),
                       {NamedExpression("id", MixedDomainCol("id")),
                        NamedExpression("s", MixedDomainCol("arr"))}));
  EXPECT_TRUE(bounded("MIN", ColumnValueExp("arr"),
                      {NamedExpression("id", MixedDomainCol("id")),
                       NamedExpression("arr", MixedDomainCol("s"))}));
  EXPECT_FALSE(bounded(
      "MIN", ColumnValueExp("x"),
      {NamedExpression("id", MixedDomainCol("id")),
       NamedExpression(
           "x", FunctionCallExp("ARRAY_CONCAT", {MixedDomainCol("arr"),
                                                 MixedDomainCol("arr")}))}));
  // CastExpression reports VARCHAR for STRUCT targets and INT64 for unknown
  // ones, so its static type is no proof either.
  for (const char* target : {"STRUCT<a ARRAY<INT64>>", "SomeEnum"}) {
    for (const std::string fn : {"MIN", "BIT_AND"}) {
      const Expression cast = CastExpressionExp(MixedDomainCol("s"), target,
                                                /*return_null_on_error=*/true);
      EXPECT_FALSE(bounded(fn, cast)) << fn << " " << target;
      EXPECT_FALSE(bounded(fn, ColumnValueExp("x"),
                           {NamedExpression("id", MixedDomainCol("id")),
                            NamedExpression("x", cast)}))
          << fn << " " << target;
    }
  }
  EXPECT_FALSE(bounded("MIN", ColumnValueExp("x"),
                       {NamedExpression("id", MixedDomainCol("id")),
                        NamedExpression("x", MixedDomainCol("id")),
                        NamedExpression("x", MixedDomainCol("arr"))}));
}

// A consumer reads its producer by position, and only a projection states the
// positions: an aggregation lists its keys before its targets.
TEST(RboSargPropagationTest, WindowOverCteProvesKeysByProducerPosition) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  const auto dropped = [](cascades::LogicalExpression body,
                          std::vector<Column> consumer) {
    cascades::Memo memo;
    memo.SetTableSchemas({{"t", MixedDomainSchema()}});
    const auto cid = memo.MutableCtes().Register(plan_ir::CteMeta{
        .name = "c", .output_schema = Schema("c", std::move(consumer))});
    auto win = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kWindow,
           .target_list = {NamedExpression(
               "w", OrderedWindowCall("MIN", {ColumnValueExp("x")},
                                      ConstantValueExp(Value(int64_t{1}))))}},
        normalize::MakeLogicalNode(
            LE{.operation = LO::kCteConsumer, .cte_name = "c", .cte_id = cid},
            {}, {"c"}));
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        normalize::MakeUnaryLogicalNode(std::move(body), MixedDomainScan())));
    kids.push_back(normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("y", ColumnValueExp("y"))}},
        std::move(win)));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
            std::move(kids), {"c"}),
        .context_memo = &memo};
    normalize::RboOptions win_only;
    for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
      if (name != "simplify_and_schedule_windows") {
        win_only.disabled_passes.insert(name);
      }
    }
    EXPECT_TRUE(normalize::NormalizeLogicalTree(tree, win_only).HasValue());
    return tree.root->kids[1]->kids[0]->expr.operation != LO::kWindow;
  };
  const LE project{.operation = LO::kProjection,
                   .target_list = {NamedExpression("p", MixedDomainCol("arr")),
                                   NamedExpression("q", MixedDomainCol("id"))}};
  const Column arr("x", ValueType::kArray);
  const Column num("x", ValueType::kInt64);
  const Column other("y", ValueType::kInt64);

  EXPECT_TRUE(dropped(project, {other, num}));
  EXPECT_FALSE(dropped(project, {arr, other}));
  EXPECT_FALSE(dropped(project, {num, num}));
  EXPECT_FALSE(dropped(project, {other, other, num}));
  EXPECT_FALSE(
      dropped(LE{.operation = LO::kAggregation,
                 .target_list = {NamedExpression(
                     "n", Expression(std::make_shared<AggregateExpression>(
                              AggregationType::kCount, Expression{})))},
                 .grouping_sets = {MixedDomainCol("arr")}},
              {arr, other}));
}

TEST(RboSargPropagationTest, ColumnPruningNeedsProvenArgumentDomain) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using AT = AggregationType;

  cascades::Memo memo;
  memo.SetTableSchemas({{"t", MixedDomainSchema()}});

  // Unused outputs are pruned only when evaluating them cannot raise.
  const normalize::RboOptions proj_only = SimplifyProjectionsOnlyOptions();
  const auto kept = [&](LE node, const std::string& used) {
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {NamedExpression("o", ColumnValueExp(used))}},
            normalize::MakeUnaryLogicalNode(std::move(node),
                                            MixedDomainScan())),
        .context_memo = &memo};
    EXPECT_TRUE(normalize::NormalizeLogicalTree(tree, proj_only).HasValue());
    std::vector<std::string> names;
    for (const auto& t : tree.root->kids[0]->expr.target_list) {
      names.push_back(t.name);
    }
    return names;
  };
  const auto agg = [](AT type, Expression arg) {
    return AggregateExpressionExp(type, std::move(arg), false);
  };

  EXPECT_EQ(
      kept(LE{.operation = LO::kAggregation,
              .target_list = {
                  NamedExpression("c", agg(AT::kCount, ColumnValueExp("*"))),
                  NamedExpression("a", agg(AT::kMin, MixedDomainCol("arr"))),
                  NamedExpression("b", agg(AT::kMax, MixedDomainCol("st"))),
                  NamedExpression("n", agg(AT::kCount, MixedDomainCol("arr"))),
                  NamedExpression("v",
                                  agg(AT::kAnyValue, MixedDomainCol("arr"))),
                  NamedExpression("i", agg(AT::kMin, MixedDomainCol("id")))},
              .grouping_sets = {MixedDomainCol("id")}},
           "c"),
      (std::vector<std::string>{"c", "a", "b"}));
  EXPECT_EQ(
      kept(
          LE{.operation = LO::kWindow,
             .target_list = {
                 NamedExpression("rn", OrderedWindowCall("ROW_NUMBER", {},
                                                         MixedDomainCol("id"))),
                 NamedExpression(
                     "d", OrderedWindowCall("BIT_OR", {MixedDomainCol("d")},
                                            MixedDomainCol("id"))),
                 NamedExpression(
                     "a", OrderedWindowCall("MIN", {MixedDomainCol("arr")},
                                            MixedDomainCol("id"))),
                 NamedExpression(
                     "i", OrderedWindowCall("BIT_OR", {MixedDomainCol("id")},
                                            MixedDomainCol("id"))),
                 NamedExpression("m",
                                 OrderedWindowCall("MAX", {MixedDomainCol("d")},
                                                   MixedDomainCol("id")))}},
          "rn"),
      (std::vector<std::string>{"rn", "d", "a"}));
}

TEST(RboSargPropagationTest, ContradictionStaysAboveInputThatMayRaise) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  cascades::Memo memo;
  Column ci_col(ColumnName("t", "ci"), ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column b_col(ColumnName("t", "b"), ValueType::kInt64);
  b_col.SetBool(true);
  memo.SetTableSchemas(
      {{"t",
        Schema("t",
               {Column(ColumnName("t", "g"), ValueType::kInt64),
                Column(ColumnName("t", "d"), ValueType::kDouble), b_col,
                Column(ColumnName("t", "arr"), ValueType::kArray), ci_col})}});
  const auto num = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto text = [](const char* v) { return ConstantValueExp(Value(v)); };
  const auto both = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kAnd, std::move(b));
  };
  const auto cmp = [](Expression a, BO op, Expression b) {
    return BinaryExpressionExp(std::move(a), op, std::move(b));
  };
  const Expression g = MixedDomainCol("g");
  const Expression d = MixedDomainCol("d");
  const Expression b = MixedDomainCol("b");
  const Expression ci = MixedDomainCol("ci");
  const Expression g1 = cmp(g, BO::kEquals, num(1));
  const Expression g2 = cmp(g, BO::kEquals, num(2));
  const Expression divides =
      cmp(cmp(num(1), BO::kDivide, g), BO::kEquals, num(1));
  const auto real = [](double v) { return ConstantValueExp(Value(v)); };
  const Expression falsity = ConstantValueExp(Value(false));
  // Whether `filter` sinks below `op`, which reads `t` under `below`.
  const auto sinks = [&](LE op, const Expression& filter,
                         const Expression& below = nullptr) {
    const LO kind = op.operation;
    auto scan = MixedDomainScan();
    scan->scan_filter = below;
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection, .predicate = filter},
            normalize::MakeUnaryLogicalNode(std::move(op), std::move(scan))),
        .context_memo = &memo};
    const auto stats = normalize::NormalizeLogicalTree(tree);
    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    const normalize::LogicalNode* n = tree.root.get();
    while (n->expr.operation != kind && !n->kids.empty()) {
      n = n->kids[0].get();
    }
    EXPECT_EQ(n->expr.operation, kind);
    const normalize::LogicalNode& input = *n->kids.at(0);
    return input.expr.operation != LO::kScan || input.scan_filter != below;
  };
  const LE min_array{
      .operation = LO::kAggregation,
      .target_list = {NamedExpression("x", g), NamedExpression("d", d),
                      NamedExpression("b", b),
                      NamedExpression("m", AggregateExpressionExp(
                                               AggregationType::kMin,
                                               MixedDomainCol("arr"), false))},
      .grouping_sets = {g, d, b}};
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = "ROW_NUMBER";
  call->partition_by = {g, d, b};
  call->order_by = {
      WindowOrderTerm{.expression = MixedDomainCol("arr"), .ascending = true}};
  const LE window{.operation = LO::kWindow,
                  .target_list = {NamedExpression("rn", Expression(call))},
                  .partition_by = {g, d, b}};
  const LE sort{.operation = LO::kSort,
                .target_list = {NamedExpression("", MixedDomainCol("arr"))},
                .sort_ascending = {true}};
  const std::vector<Expression> rejecting = {
      both(divides, falsity),
      both(divides, ConstantValueExp(Value())),
      both(divides, cmp(num(1), BO::kEquals, num(2))),
      both(g1, g2),
      both(both(g1, divides), g2),
      both(both(cmp(g, BO::kGreaterThan, num(5)), divides),
           cmp(g, BO::kLessThan, num(3))),
      both(both(g1, divides), UnaryExpressionExp(g, UnaryOperation::kIsNull)),
      both(both(UnaryExpressionExp(g, UnaryOperation::kIsNull), divides),
           UnaryExpressionExp(g, UnaryOperation::kIsNotNull)),
      both(both(InExpressionExp(g, {num(1), num(2)}), divides),
           cmp(g, BO::kEquals, num(3))),
      both(both(cmp(d, BO::kEquals, real(1.5)), divides),
           cmp(d, BO::kEquals, real(2.5))),
      both(both(b, divides), UnaryExpressionExp(b, UnaryOperation::kNot)),
      both(both(UnaryExpressionExp(g, UnaryOperation::kIsNull), divides),
           cmp(g, BO::kGreaterThan, num(5))),
      both(both(cmp(d, BO::kGreaterThan, real(5)), divides),
           cmp(d, BO::kLessThan, real(3))),
      both(g1, both(divides, both(cmp(d, BO::kGreaterThan, real(0)), g2)))};

  for (const LE& op : {min_array, window, sort}) {
    for (const Expression& filter : rejecting) {
      EXPECT_FALSE(sinks(op, filter)) << filter->ToString();
    }
    // The filter below already excludes what the one above keeps.
    EXPECT_FALSE(sinks(op, g2, g1));
    EXPECT_TRUE(sinks(op, g1));
    EXPECT_TRUE(sinks(op, both(g1, divides)));
    EXPECT_TRUE(sinks(op, cmp(g1, BO::kOr, falsity)));
  }
  EXPECT_FALSE(sinks(
      min_array,
      both(both(cmp(ColumnValueExp("x"), BO::kEquals, num(1)), divides), g2)));
  EXPECT_FALSE(sinks(sort, both(cmp(ci, BO::kEquals, text("a")),
                                cmp(ci, BO::kEquals, text("b")))));
  EXPECT_TRUE(sinks(sort, both(cmp(ci, BO::kEquals, text("a")),
                               cmp(ci, BO::kEquals, text("A")))));

  auto params = std::make_shared<const PreparedValues>(
      std::vector<Value>{Value(int64_t{1}), Value(int64_t{2})});
  const Expression p1 =
      std::make_shared<ParameterSlot>(0, ValueType::kInt64, params);
  const Expression p2 =
      std::make_shared<ParameterSlot>(1, ValueType::kInt64, params);
  for (const LE& op : {min_array, window, sort}) {
    EXPECT_FALSE(sinks(op, cmp(g, BO::kEquals, p1)));
    EXPECT_FALSE(
        sinks(op, both(cmp(g, BO::kEquals, p1), cmp(g, BO::kEquals, p2))));
    EXPECT_FALSE(sinks(op, g2, cmp(g, BO::kEquals, p1)));
  }
}

TEST(RboSargPropagationTest, CtePredicatePullupBlocksContradictionPushdown) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  cascades::Memo memo;
  const Schema base_schema(
      "tw", {Column(ColumnName("tw", "id"), ValueType::kInt64),
             Column(ColumnName("tw", "g"), ValueType::kInt64),
             Column(ColumnName("tw", "arr"), ValueType::kArray)});
  memo.SetTableSchemas({{"tw", base_schema}, {"r", base_schema}});
  plan_ir::CteMeta meta;
  meta.name = "$sub_0_l";
  const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));
  const auto num = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto eq = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kEquals, std::move(b));
  };
  const auto make_body = [&] {
    auto scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "tw"}, {}, {"tw"});
    scan->scan_filter = eq(ColumnValueExp(ColumnName("tw", "g")), num(1));
    return normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("id", ColumnValueExp(ColumnName("tw", "id"))),
               NamedExpression("g", ColumnValueExp(ColumnName("tw", "g"))),
               NamedExpression("arr",
                               ColumnValueExp(ColumnName("tw", "arr")))}},
        std::move(scan));
  };
  const auto run_case = [&](bool inlined, bool anchor_above_sel = false) {
    using NodePtr = std::unique_ptr<normalize::LogicalNode>;
    NodePtr right = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "tw"}, {}, {"r"});
    NodePtr left;
    if (inlined) {
      left = normalize::MakeUnaryLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = "l",
                                                .cte_name = "$sub_0_l",
                                                .cte_id = cid},
                                             make_body());
      left->relations = {"l"};
    } else {
      left = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                           .table = "l",
                                           .cte_name = "$sub_0_l",
                                           .cte_id = cid},
                                        {}, {"l"});
    }
    std::vector<NodePtr> join_kids;
    join_kids.push_back(std::move(left));
    join_kids.push_back(std::move(right));
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kOuterJoin,
           .predicate = eq(ColumnValueExp(ColumnName("l", "id")),
                           ColumnValueExp(ColumnName("r", "id"))),
           .join_type = 0},
        std::move(join_kids), {"l", "r"});
    NodePtr scope = std::move(join);
    auto wrap_anchor = [&](NodePtr inner) {
      NodePtr prod =
          normalize::MakeUnaryLogicalNode(LE{.operation = LO::kCteProducer,
                                             .cte_name = "$sub_0_l",
                                             .cte_id = cid},
                                          make_body());
      std::vector<NodePtr> anchor_kids;
      anchor_kids.push_back(std::move(prod));
      anchor_kids.push_back(std::move(inner));
      return normalize::MakeLogicalNode(LE{.operation = LO::kCteAnchor,
                                           .cte_name = "$sub_0_l",
                                           .cte_id = cid},
                                        std::move(anchor_kids), {"l", "r"});
    };
    if (!inlined && !anchor_above_sel) {
      scope = wrap_anchor(std::move(scope));
    }
    auto agg = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {
               NamedExpression("g", ColumnValueExp(ColumnName("l", "g"))),
               NamedExpression(
                   "m", AggregateExpressionExp(
                            AggregationType::kMin,
                            ColumnValueExp(ColumnName("l", "arr")), false))},
           .grouping_sets = {ColumnValueExp(ColumnName("l", "g"))}},
        std::move(scope));
    NodePtr root = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = eq(ColumnValueExp(ColumnName("l", "g")), num(2))},
        std::move(agg));
    if (!inlined && anchor_above_sel) {
      root = wrap_anchor(std::move(root));
    }
    normalize::LogicalTree tree{.root = std::move(root), .context_memo = &memo};
    const auto stats = normalize::NormalizeLogicalTree(tree);
    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    const normalize::LogicalNode* check = tree.root.get();
    if (check->expr.operation == LO::kCteAnchor && check->kids.size() == 2) {
      check = check->kids[1].get();
    }
    return check->expr.operation == LO::kSelection;
  };

  EXPECT_TRUE(run_case(/*inlined=*/false));
  EXPECT_TRUE(run_case(/*inlined=*/false, /*anchor_above_sel=*/true));
  EXPECT_TRUE(run_case(/*inlined=*/true));
}

TEST(RboSargPropagationTest, RefreshAncestorRelationsThroughCteBoundariesSql) {
  auto run_all = [](bool reopen_after_load) {
    const std::string dbname = "rbo_cte_anchor_elim_test-" + RandomString();
    std::unique_ptr<Database> db = Database::Create(dbname).MoveValue();
    auto exec = [&](const std::string& sql) {
      TransactionContext ctx = db->BeginContext();
      SqlEngine engine(*db);
      StatusOr<QueryResult> r = engine.Execute(ctx, sql);
      ASSERT_TRUE(r.HasValue()) << sql << " -> " << r.GetStatus().GetMessage();
      r.Value().ForEach([](const Row&) {});
      ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
      ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess) << sql;
    };
    auto query = [&](const std::string& sql) {
      TransactionContext ctx = db->BeginContext();
      SqlEngine engine(*db);
      std::vector<Row> rows;
      StatusOr<QueryResult> r = engine.Execute(ctx, sql);
      EXPECT_TRUE(r.HasValue()) << sql << " -> " << r.GetStatus().GetMessage();
      if (r.HasValue()) {
        r.Value().ForEach([&](const Row& row) { rows.push_back(row); });
        EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
      }
      EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
      return rows;
    };
    auto explain = [&](const std::string& sql) {
      std::string text;
      for (const Row& row : query("EXPLAIN " + sql)) {
        for (const Value& v : row.values_) {
          text += v.AsString();
          text += "\n";
        }
      }
      return text;
    };
    auto expect_10_300 = [&](const std::string& sql, bool expect_elim,
                             const std::string& drop_table = "d") {
      const std::vector<Row> rows = query(sql);
      ASSERT_EQ(rows.size(), 1U) << sql;
      ASSERT_EQ(rows[0].values_.size(), 2U) << sql;
      EXPECT_EQ(rows[0].values_[0].value.int_value, 10) << sql;
      EXPECT_EQ(rows[0].values_[1].value.int_value, 300) << sql;
      const std::string plan = explain(sql);
      const bool scans_drop =
          plan.find("Scan " + drop_table) != std::string::npos ||
          plan.find("Scan(" + drop_table) != std::string::npos ||
          plan.find("table=" + drop_table) != std::string::npos;
      if (expect_elim) {
        EXPECT_FALSE(scans_drop) << sql << "\n" << plan;
        EXPECT_EQ(plan.find("Join"), std::string::npos) << sql << "\n" << plan;
      } else {
        EXPECT_NE(plan.find("Join"), std::string::npos) << sql << "\n" << plan;
      }
    };

    exec("CREATE TABLE tw (id INT64 PRIMARY KEY, g INT64, v INT64);");
    exec("CREATE TABLE d (id INT64 PRIMARY KEY, z INT64);");
    exec("CREATE TABLE d_dup (id INT64, z INT64);");
    exec(
        "CREATE TABLE fk_child (cid INT64 PRIMARY KEY, "
        "did INT64 NOT NULL REFERENCES d(id), v INT64);");
    exec("INSERT INTO tw VALUES (1, 10, 100), (2, 10, 200);");
    exec("INSERT INTO d VALUES (1, 999);");
    exec("INSERT INTO d_dup VALUES (1, 11), (1, 22), (2, 33);");
    exec("INSERT INTO fk_child VALUES (1, 1, 100), (2, 1, 200);");

    if (reopen_after_load) {
      ASSERT_TRUE(db->WriteCheckpoint().HasValue());
      db.reset();
      db = Database::Create(dbname).MoveValue();
    }

    // Round 7 R7-P1-1 repro queries.
    expect_10_300(
        "SELECT l.g, SUM(l.v) AS s "
        "FROM (SELECT id, g, v FROM tw) l "
        "LEFT JOIN d r ON l.id = r.id GROUP BY l.g",
        /*expect_elim=*/true);
    expect_10_300(
        "WITH c AS (SELECT id, g, v FROM tw) "
        "SELECT c.g, SUM(c.v) FROM c "
        "LEFT JOIN d r ON c.id = r.id GROUP BY c.g",
        /*expect_elim=*/true);
    expect_10_300(
        "SELECT r.g, SUM(r.v) AS s "
        "FROM d l RIGHT JOIN (SELECT id, g, v FROM tw) r "
        "ON l.id = r.id GROUP BY r.g",
        /*expect_elim=*/true);

    // Nested 2-level CTEs with unused LEFT JOIN + GROUP BY.
    expect_10_300(
        "WITH c1 AS (SELECT id, g, v FROM tw), "
        "c2 AS (SELECT id, g, v FROM c1) "
        "SELECT c2.g, SUM(c2.v) AS s FROM c2 "
        "LEFT JOIN d r ON c2.id = r.id GROUP BY c2.g",
        /*expect_elim=*/true);

    // Unused LEFT JOIN inside a CTE producer.
    expect_10_300(
        "WITH c AS (SELECT l.g, SUM(l.v) AS s "
        "FROM tw l LEFT JOIN d r ON l.id = r.id GROUP BY l.g) "
        "SELECT c.g, c.s FROM c",
        /*expect_elim=*/true);

    // Multi-ref CTE + unused LEFT JOIN + GROUP BY.
    {
      const std::string sql =
          "WITH c AS (SELECT id, g, v FROM tw) "
          "SELECT a.g, SUM(a.v) AS s FROM c a "
          "LEFT JOIN d r ON a.id = r.id GROUP BY a.g "
          "UNION ALL "
          "SELECT b.g, SUM(b.v) AS s FROM c b "
          "LEFT JOIN d r2 ON b.id = r2.id GROUP BY b.g";
      const std::vector<Row> rows = query(sql);
      ASSERT_EQ(rows.size(), 2U) << sql;
      for (const Row& row : rows) {
        ASSERT_EQ(row.values_.size(), 2U) << sql;
        EXPECT_EQ(row.values_[0].value.int_value, 10) << sql;
        EXPECT_EQ(row.values_[1].value.int_value, 300) << sql;
      }
      const std::string plan = explain(sql);
      EXPECT_EQ(plan.find("Join"), std::string::npos) << sql << "\n" << plan;
    }

    // Non-PK LEFT JOIN with MIN/MAX under CTE scope.
    {
      const std::string sql =
          "WITH c AS (SELECT id, g, v FROM tw) "
          "SELECT c.g, MIN(c.v), MAX(c.v) FROM c "
          "LEFT JOIN d_dup r ON c.id = r.id GROUP BY c.g";
      const std::vector<Row> rows = query(sql);
      ASSERT_EQ(rows.size(), 1U) << sql;
      ASSERT_EQ(rows[0].values_.size(), 3U) << sql;
      EXPECT_EQ(rows[0].values_[0].value.int_value, 10);
      EXPECT_EQ(rows[0].values_[1].value.int_value, 100);
      EXPECT_EQ(rows[0].values_[2].value.int_value, 200);
      const std::string plan = explain(sql);
      EXPECT_EQ(plan.find("Join"), std::string::npos) << sql << "\n" << plan;
    }

    // Same alias `r` inside CTE producer vs outer eliminated LEFT JOIN d r.
    expect_10_300(
        "WITH c AS (SELECT r.id, r.g, r.v FROM tw r) "
        "SELECT c.g, SUM(c.v) FROM c "
        "LEFT JOIN d r ON c.id = r.id GROUP BY c.g",
        /*expect_elim=*/true);

    // Negative case: referenced r.z must preserve the join and return 999.
    {
      const std::string sql =
          "WITH c AS (SELECT id, g, v FROM tw) "
          "SELECT c.g, SUM(c.v), MAX(r.z) FROM c "
          "LEFT JOIN d r ON c.id = r.id GROUP BY c.g";
      const std::vector<Row> rows = query(sql);
      ASSERT_EQ(rows.size(), 1U) << sql;
      ASSERT_EQ(rows[0].values_.size(), 3U) << sql;
      EXPECT_EQ(rows[0].values_[0].value.int_value, 10);
      EXPECT_EQ(rows[0].values_[1].value.int_value, 300);
      EXPECT_EQ(rows[0].values_[2].value.int_value, 999);
      const std::string plan = explain(sql);
      EXPECT_NE(plan.find("Join"), std::string::npos) << sql << "\n" << plan;
    }

    // PK-FK INNER JOIN, self-join, FK semi-join, and FK anti-join under CTE.
    {
      const std::string fk_inner =
          "WITH c AS (SELECT cid, did, v FROM fk_child) "
          "SELECT c.cid, c.v FROM c JOIN d r ON c.did = r.id ORDER BY c.cid";
      const std::vector<Row> fk_rows = query(fk_inner);
      ASSERT_EQ(fk_rows.size(), 2U) << fk_inner;
      EXPECT_EQ(fk_rows[0].values_[0].value.int_value, 1);
      EXPECT_EQ(fk_rows[0].values_[1].value.int_value, 100);
      EXPECT_EQ(fk_rows[1].values_[0].value.int_value, 2);
      EXPECT_EQ(fk_rows[1].values_[1].value.int_value, 200);

      const std::string self_join =
          "WITH c AS (SELECT id, g, v FROM tw) "
          "SELECT a.g, SUM(a.v) FROM "
          "(SELECT a1.id, a1.g, a1.v FROM tw a1 JOIN tw b1 ON a1.id = b1.id) a "
          "JOIN c ON a.id = c.id GROUP BY a.g";
      const std::vector<Row> sj_rows = query(self_join);
      ASSERT_EQ(sj_rows.size(), 1U) << self_join;
      EXPECT_EQ(sj_rows[0].values_[0].value.int_value, 10);
      EXPECT_EQ(sj_rows[0].values_[1].value.int_value, 300);

      const std::string fk_semi =
          "WITH c AS (SELECT cid, did, v FROM fk_child) "
          "SELECT c.cid, c.v FROM c "
          "WHERE EXISTS (SELECT 1 FROM d r WHERE r.id = c.did) "
          "ORDER BY c.cid";
      const std::vector<Row> semi_rows = query(fk_semi);
      ASSERT_EQ(semi_rows.size(), 2U) << fk_semi;
      EXPECT_EQ(semi_rows[0].values_[0].value.int_value, 1);
      EXPECT_EQ(semi_rows[1].values_[0].value.int_value, 2);

      const std::string fk_anti =
          "WITH c AS (SELECT cid, did, v FROM fk_child) "
          "SELECT c.cid, c.v FROM c "
          "WHERE NOT EXISTS (SELECT 1 FROM d r WHERE r.id = c.did)";
      EXPECT_TRUE(query(fk_anti).empty()) << fk_anti;
    }
  };

  run_all(/*reopen_after_load=*/false);
  run_all(/*reopen_after_load=*/true);
}

TEST(RboSargPropagationTest,
     RefreshAncestorRelationsPreservesInlinedCteConsumerAndBoundsProducer) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;

  const auto eq = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kEquals, std::move(b));
  };
  const auto make_memo = [&]() {
    cascades::Memo memo;
    const Schema tw("tw", {Column(ColumnName("tw", "id"), ValueType::kInt64),
                           Column(ColumnName("tw", "g"), ValueType::kInt64),
                           Column(ColumnName("tw", "v"), ValueType::kInt64)});
    const Schema d("d", {Column(ColumnName("d", "id"), ValueType::kInt64),
                         Column(ColumnName("d", "z"), ValueType::kInt64)});
    memo.SetTableSchemas(
        {{"tw", tw}, {"tw2", tw}, {"d", d}, {"r", d}, {"c1", tw}});
    memo.SetTableUniqueKeys({{"tw", {{"id"}}},
                             {"tw2", {{"id"}}},
                             {"d", {{"id"}}},
                             {"r", {{"id"}}},
                             {"c1", {{"id"}}}});
    return memo;
  };
  const auto make_outer_agg = [&](const std::string& l_rel,
                                  const std::string& r_rel, NodePtr left,
                                  NodePtr right) {
    std::vector<NodePtr> kids;
    kids.push_back(std::move(left));
    kids.push_back(std::move(right));
    NodePtr oj = normalize::MakeLogicalNode(
        LE{.operation = LO::kOuterJoin,
           .predicate = eq(ColumnValueExp(ColumnName(l_rel, "id")),
                           ColumnValueExp(ColumnName(r_rel, "id"))),
           .join_type = 0},
        std::move(kids), {l_rel, r_rel});
    return normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {
               NamedExpression("g", ColumnValueExp(ColumnName(l_rel, "g"))),
               NamedExpression(
                   "s", AggregateExpressionExp(
                            AggregationType::kSum,
                            ColumnValueExp(ColumnName(l_rel, "v")), false))},
           .grouping_sets = {ColumnValueExp(ColumnName(l_rel, "g"))}},
        std::move(oj));
  };

  // Case A: 1-child inlined kCteConsumer over eliminated kOuterJoin retains its
  // consumer alias ("l") instead of being overwritten by child relations.
  {
    cascades::Memo memo = make_memo();
    plan_ir::CteMeta meta;
    meta.name = "c";
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));
    NodePtr inner = make_outer_agg(
        "tw", "r",
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "tw"},
                                   {}, {"tw"}),
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "r"}, {},
                                   {"r"}));
    NodePtr cons =
        normalize::MakeUnaryLogicalNode(LE{.operation = LO::kCteConsumer,
                                           .table = "l",
                                           .cte_name = "c",
                                           .cte_id = cid},
                                        std::move(inner));
    cons->relations = {"l"};
    normalize::LogicalTree tree{.root = std::move(cons), .context_memo = &memo};

    const auto stats = normalize::NormalizeLogicalTree(tree);

    ASSERT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    ASSERT_EQ(tree.root->expr.operation, LO::kCteConsumer);
    EXPECT_EQ(tree.root->relations, (std::vector<std::string>{"l"}));
    ASSERT_EQ(tree.root->kids.size(), 1U);
    EXPECT_EQ(tree.root->kids[0]->expr.operation, LO::kAggregation);
    EXPECT_EQ(tree.root->kids[0]->relations, (std::vector<std::string>{"tw"}));
    EXPECT_EQ(tree.root->kids[0]->kids[0]->expr.operation, LO::kScan);
  }

  // Case B: 1-child inlined kCteConsumer directly over kAntiJoin(tw, kEmpty)
  // retains its consumer alias when the empty-RHS anti-join folds away.
  {
    cascades::Memo memo = make_memo();
    plan_ir::CteMeta meta;
    meta.name = "c";
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));
    std::vector<NodePtr> anti_kids;
    anti_kids.push_back(normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "tw"}, {}, {"tw"}));
    anti_kids.push_back(normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kEmpty},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "r"}, {},
                                   {"r"})));
    NodePtr anti = normalize::MakeLogicalNode(
        LE{.operation = LO::kAntiJoin,
           .predicate = eq(ColumnValueExp(ColumnName("tw", "id")),
                           ColumnValueExp(ColumnName("r", "id"))),
           .join_type = 0},
        std::move(anti_kids), {"tw", "r"});
    NodePtr cons =
        normalize::MakeUnaryLogicalNode(LE{.operation = LO::kCteConsumer,
                                           .table = "l",
                                           .cte_name = "c",
                                           .cte_id = cid},
                                        std::move(anti));
    cons->relations = {"l"};
    normalize::LogicalTree tree{.root = std::move(cons), .context_memo = &memo};

    const auto stats = normalize::NormalizeLogicalTree(tree);

    ASSERT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    ASSERT_EQ(tree.root->expr.operation, LO::kCteConsumer);
    EXPECT_EQ(tree.root->relations, (std::vector<std::string>{"l"}));
  }

  // Case C: producer-side join elimination shrinks kCteProducer without
  // overwriting enclosing kCteAnchor relations.
  {
    cascades::Memo memo = make_memo();
    plan_ir::CteMeta meta;
    meta.name = "c";
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));
    NodePtr prod_body = make_outer_agg(
        "tw", "r",
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "tw"},
                                   {}, {"tw"}),
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "r"}, {},
                                   {"r"}));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(prod_body));
    std::vector<NodePtr> u_kids;
    u_kids.push_back(
        normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                      .table = "c1",
                                      .cte_name = "c",
                                      .cte_id = cid},
                                   {}, {"c1"}));
    u_kids.push_back(
        normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                      .table = "tw2",
                                      .cte_name = "c",
                                      .cte_id = cid},
                                   {}, {"tw2"}));
    NodePtr body = normalize::MakeLogicalNode(LE{.operation = LO::kUnionAll},
                                              std::move(u_kids), {"c1", "tw2"});
    std::vector<NodePtr> anchor_kids;
    anchor_kids.push_back(std::move(prod));
    anchor_kids.push_back(std::move(body));
    NodePtr anchor = normalize::MakeLogicalNode(
        LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
        std::move(anchor_kids), {"c1", "tw2"});
    normalize::LogicalTree tree{.root = std::move(anchor),
                                .context_memo = &memo};

    const auto stats = normalize::NormalizeLogicalTree(tree);

    ASSERT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    ASSERT_EQ(tree.root->expr.operation, LO::kCteAnchor);
    EXPECT_EQ(tree.root->relations, (std::vector<std::string>{"c1", "tw2"}));
    EXPECT_EQ(tree.root->kids[0]->relations, (std::vector<std::string>{"tw"}));
    EXPECT_EQ(tree.root->kids[0]->kids[0]->kids[0]->expr.operation, LO::kScan);
  }

  // Case D & E: nested 2-level kCteAnchor inside kJoin refreshes both anchors
  // and the enclosing join when the consumer scope drops `r`.
  {
    cascades::Memo memo = make_memo();
    plan_ir::CteMeta m1;
    m1.name = "c_outer";
    const plan_ir::CteId id1 = memo.MutableCtes().Register(std::move(m1));
    plan_ir::CteMeta m2;
    m2.name = "c_inner";
    const plan_ir::CteId id2 = memo.MutableCtes().Register(std::move(m2));
    auto make_prod = [&](const std::string& name, plan_ir::CteId cid) {
      return normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kCteProducer, .cte_name = name, .cte_id = cid},
          normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "tw"},
                                     {}, {"tw"}));
    };
    auto make_leaf_cons = [&](const std::string& alias, const std::string& name,
                              plan_ir::CteId cid) {
      return normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                           .table = alias,
                                           .cte_name = name,
                                           .cte_id = cid},
                                        {}, {alias});
    };
    NodePtr agg = make_outer_agg(
        "c1", "r", make_leaf_cons("c1", "c_outer", id1),
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "r"}, {},
                                   {"r"}));
    std::vector<NodePtr> inner_kids;
    inner_kids.push_back(make_prod("c_inner", id2));
    inner_kids.push_back(std::move(agg));
    NodePtr inner_anchor = normalize::MakeLogicalNode(
        LE{.operation = LO::kCteAnchor, .cte_name = "c_inner", .cte_id = id2},
        std::move(inner_kids), {"c1", "r"});
    std::vector<NodePtr> outer_kids;
    outer_kids.push_back(make_prod("c_outer", id1));
    outer_kids.push_back(std::move(inner_anchor));
    NodePtr outer_anchor = normalize::MakeLogicalNode(
        LE{.operation = LO::kCteAnchor, .cte_name = "c_outer", .cte_id = id1},
        std::move(outer_kids), {"c1", "r"});
    std::vector<NodePtr> join_kids;
    join_kids.push_back(std::move(outer_anchor));
    join_kids.push_back(normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "tw2"}, {}, {"tw2"}));
    NodePtr top_join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = eq(ColumnValueExp(ColumnName("c1", "g")),
                           ColumnValueExp(ColumnName("tw2", "g"))),
           .join_type = 0},
        std::move(join_kids), {"c1", "r", "tw2"});
    normalize::LogicalTree tree{.root = std::move(top_join),
                                .context_memo = &memo};

    normalize::RboOptions opts;
    opts.disabled_passes = {"simplify_setops_unnest_cte"};
    const auto stats = normalize::NormalizeLogicalTree(tree, opts);

    ASSERT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    EXPECT_EQ(tree.root->relations, (std::vector<std::string>{"c1", "tw2"}));
    ASSERT_EQ(tree.root->kids[0]->expr.operation, LO::kCteAnchor);
    EXPECT_EQ(tree.root->kids[0]->relations, (std::vector<std::string>{"c1"}));
    ASSERT_EQ(tree.root->kids[0]->kids[1]->expr.operation, LO::kCteAnchor);
    EXPECT_EQ(tree.root->kids[0]->kids[1]->relations,
              (std::vector<std::string>{"c1"}));
  }
}

TEST(RboSargPropagationTest, CteDisjPushHonorsHardThrowGateAndGroupKeys) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;

  const auto run_case = [](Expression agg_or_proj_expr, bool is_agg,
                           bool is_volatile) {
    cascades::Memo memo;
    const Schema p_sc("p", {Column(ColumnName("p", "k"), ValueType::kInt64),
                            Column(ColumnName("p", "v"), ValueType::kInt64),
                            Column(ColumnName("p", "s"), ValueType::kVarChar),
                            Column(ColumnName("p", "d"), ValueType::kDouble),
                            Column(ColumnName("p", "dt"), ValueType::kDate),
                            Column(ColumnName("p", "n"), ValueType::kNumeric),
                            Column(ColumnName("p", "arr"), ValueType::kArray)});
    const Schema c_sc("c",
                      {Column(ColumnName("", "k"), ValueType::kInt64),
                       Column(ColumnName("", "total"), ValueType::kInt64)});
    memo.SetTableSchemas({{"p", p_sc}, {"c1", c_sc}, {"c2", c_sc}});
    plan_ir::CteMeta meta;
    meta.name = "c";
    meta.is_volatile = is_volatile;
    meta.may_throw_must_preserve = true;
    meta.output_schema = c_sc;
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));

    NodePtr scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "p"}, {}, {"p"});
    NodePtr prod_body;
    if (is_agg) {
      NodePtr agg = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kAggregation,
             .target_list = {
                 NamedExpression("k", ColumnValueExp(ColumnName("p", "k"))),
                 NamedExpression("__gw_agg_0", std::move(agg_or_proj_expr))},
             .grouping_sets = {ColumnValueExp(ColumnName("p", "k"))}},
          std::move(scan));
      prod_body = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection,
             .target_list = {
                 NamedExpression("k", ColumnValueExp(ColumnName("p", "k"))),
                 NamedExpression(
                     "total", ColumnValueExp(ColumnName("", "__gw_agg_0")))}},
          std::move(agg));
    } else {
      prod_body = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection,
             .target_list = {
                 NamedExpression("k", ColumnValueExp(ColumnName("p", "k"))),
                 NamedExpression("total", std::move(agg_or_proj_expr))}},
          std::move(scan));
    }
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(prod_body));
    NodePtr c1 = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                               .table = "c1",
                                               .cte_name = "c",
                                               .cte_id = cid},
                                            {}, {"c1"});
    c1->scan_filter = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("c1", "k")), BO::kEquals,
                            ConstantValueExp(Value(int64_t{1999}))),
        BO::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("c1", "total")),
                            BO::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0}))));
    NodePtr c2 = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                               .table = "c2",
                                               .cte_name = "c",
                                               .cte_id = cid},
                                            {}, {"c2"});
    c2->scan_filter =
        BinaryExpressionExp(ColumnValueExp(ColumnName("c2", "k")), BO::kEquals,
                            ConstantValueExp(Value(int64_t{2000})));
    std::vector<NodePtr> jkids;
    jkids.push_back(std::move(c1));
    jkids.push_back(std::move(c2));
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c1", "total")), BO::kLessThan,
               ColumnValueExp(ColumnName("c2", "total"))),
           .join_type = 0},
        std::move(jkids), {"c1", "c2"});
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(join));
    NodePtr anchor = normalize::MakeLogicalNode(
        LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
        std::move(akids), {"c1", "c2"});
    normalize::LogicalTree tree{.root = std::move(anchor),
                                .context_memo = &memo};

    const auto stats = normalize::NormalizeLogicalTree(tree);
    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    const normalize::LogicalNode* cur = tree.root->kids[0]->kids[0].get();
    while (cur != nullptr && cur->expr.operation != LO::kScan &&
           !cur->kids.empty()) {
      cur = cur->kids[0].get();
    }
    const bool pushed =
        (tree.root->rbo_flags & normalize::kRboCteDisjPushed) != 0;
    const bool scan_filtered = cur != nullptr && cur->scan_filter != nullptr;
    const std::string scan_text =
        scan_filtered ? cur->scan_filter->ToString() : std::string{};
    const bool consumers_kept =
        tree.root->kids[1]->kids[0]->scan_filter != nullptr &&
        tree.root->kids[1]->kids[1]->scan_filter != nullptr;
    return std::tuple{pushed, scan_filtered, scan_text, consumers_kept};
  };

  const auto col = [](const char* name) {
    return ColumnValueExp(ColumnName("p", name));
  };
  const auto agg = [&](AggregationType t, const char* name) {
    return AggregateExpressionExp(t, col(name));
  };
  const auto [avg_pushed, avg_filtered, avg_text, avg_kept] =
      run_case(agg(AggregationType::kAvg, "v"),
               /*is_agg=*/true, /*is_volatile=*/false);
  const auto [max_pushed, max_filtered, max_text, max_kept] =
      run_case(agg(AggregationType::kMax, "d"),
               /*is_agg=*/true, /*is_volatile=*/false);
  const auto [dsum_pushed, dsum_filtered, dsum_text, dsum_kept] =
      run_case(agg(AggregationType::kSum, "d"),
               /*is_agg=*/true, /*is_volatile=*/false);
  const auto [isum_pushed, isum_filtered, isum_text, isum_kept] =
      run_case(agg(AggregationType::kSum, "v"),
               /*is_agg=*/true, /*is_volatile=*/false);
  const auto [nsum_pushed, nsum_filtered, nsum_text, nsum_kept] =
      run_case(agg(AggregationType::kSum, "n"),
               /*is_agg=*/true, /*is_volatile=*/false);
  const auto [amax_pushed, amax_filtered, amax_text, amax_kept] =
      run_case(agg(AggregationType::kMax, "arr"),
               /*is_agg=*/true, /*is_volatile=*/false);
  const auto [small_pushed, small_filtered, small_text, small_kept] = run_case(
      BinaryExpressionExp(col("d"), BO::kDivide, ConstantValueExp(Value(0.5))),
      /*is_agg=*/false, /*is_volatile=*/false);
  const auto [date_pushed, date_filtered, date_text, date_kept] =
      run_case(BinaryExpressionExp(col("dt"), BO::kAdd,
                                   ConstantValueExp(Value(int64_t{1}))),
               /*is_agg=*/false, /*is_volatile=*/false);
  const auto [iadd_pushed, iadd_filtered, iadd_text, iadd_kept] = run_case(
      BinaryExpressionExp(col("v"), BO::kAdd, col("k")), /*is_agg=*/false,
      /*is_volatile=*/false);
  const auto [dmul_pushed, dmul_filtered, dmul_text, dmul_kept] =
      run_case(BinaryExpressionExp(col("d"), BO::kMultiply,
                                   ConstantValueExp(Value(10.0))),
               /*is_agg=*/false, /*is_volatile=*/false);
  const auto [div_pushed, div_filtered, div_text, div_kept] = run_case(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{100})), BO::kDivide,
                          ColumnValueExp(ColumnName("p", "v"))),
      /*is_agg=*/false, /*is_volatile=*/false);
  const auto [neg1_pushed, neg1_filtered, neg1_text, neg1_kept] = run_case(
      BinaryExpressionExp(ColumnValueExp(ColumnName("p", "v")), BO::kDivide,
                          ConstantValueExp(Value(int64_t{-1}))),
      /*is_agg=*/false, /*is_volatile=*/false);
  const auto [cast_pushed, cast_filtered, cast_text, cast_kept] =
      run_case(CastExpressionExp(ColumnValueExp(ColumnName("p", "s")), "INT64"),
               /*is_agg=*/false, /*is_volatile=*/false);
  const auto [vol_pushed, vol_filtered, vol_text, vol_kept] =
      run_case(AggregateExpressionExp(AggregationType::kSum,
                                      ColumnValueExp(ColumnName("p", "v"))),
               /*is_agg=*/true, /*is_volatile=*/true);

  EXPECT_TRUE(avg_pushed);
  EXPECT_TRUE(avg_filtered);
  EXPECT_NE(avg_text.find("1999"), std::string::npos) << avg_text;
  EXPECT_NE(avg_text.find("2000"), std::string::npos) << avg_text;
  EXPECT_EQ(avg_text.find("total"), std::string::npos) << avg_text;
  EXPECT_TRUE(avg_kept);
  EXPECT_TRUE(max_pushed);
  EXPECT_TRUE(max_filtered);
  // SUM (INT64 overflow or an infinite DOUBLE total), INT64 + and DOUBLE *
  // overflow, NUMERIC, DATE arithmetic, MAX over ARRAY, and a DOUBLE divisor
  // below 1 (1e308 / 0.5) can all raise, so the pruned group or row must stay
  // evaluated.
  for (const bool pushed :
       {dsum_pushed, isum_pushed, nsum_pushed, amax_pushed, small_pushed,
        date_pushed, iadd_pushed, dmul_pushed}) {
    EXPECT_FALSE(pushed);
  }
  for (const bool filtered :
       {dsum_filtered, isum_filtered, nsum_filtered, amax_filtered,
        small_filtered, date_filtered, iadd_filtered, dmul_filtered}) {
    EXPECT_FALSE(filtered);
  }
  EXPECT_FALSE(div_pushed);
  EXPECT_FALSE(div_filtered);
  EXPECT_FALSE(neg1_pushed);
  EXPECT_FALSE(neg1_filtered);
  EXPECT_FALSE(cast_pushed);
  EXPECT_FALSE(cast_filtered);
  EXPECT_FALSE(vol_pushed);
  EXPECT_FALSE(vol_filtered);
}

// The snapshot overflow proof (RboOptions::snapshot_column_bounds) admits SUM
// and INT64/DOUBLE arithmetic into a may-throw CTE's Step 4 pushdown only when
// interval bounds prove every value and group total stays in range, and
// reports the reliance; strict-safe aggregates never report it.
TEST(RboSargPropagationTest, CteDisjPushSnapshotOverflowProof) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using AT = AggregationType;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;
  struct Bounds {
    uint64_t rows{1000};
    int64_t v_lo{1};
    int64_t v_hi{20};
    double d_lo{0.0};
    double d_hi{10000.0};
    bool known{true};
  };
  struct Outcome {
    bool pushed{false};
    int notes{0};
  };

  const auto run_case = [](Expression expr, bool is_agg, Bounds b) {
    cascades::Memo memo;
    const Schema p_sc("p", {Column(ColumnName("p", "k"), ValueType::kInt64),
                            Column(ColumnName("p", "v"), ValueType::kInt64),
                            Column(ColumnName("p", "d"), ValueType::kDouble),
                            Column(ColumnName("p", "dt"), ValueType::kDate),
                            Column(ColumnName("p", "n"), ValueType::kNumeric)});
    const Schema c_sc("c",
                      {Column(ColumnName("", "k"), ValueType::kInt64),
                       Column(ColumnName("", "total"), ValueType::kDouble)});
    memo.SetTableSchemas({{"p", p_sc}, {"c1", c_sc}, {"c2", c_sc}});
    plan_ir::CteMeta meta;
    meta.name = "c";
    meta.may_throw_must_preserve = true;
    meta.output_schema = c_sc;
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));

    NodePtr body = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "p"}, {}, {"p"});
    NamedExpression total("total", std::move(expr));
    if (is_agg) {
      body = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kAggregation,
             .target_list = {
                 NamedExpression("k", ColumnValueExp(ColumnName("p", "k"))),
                 NamedExpression("__gw_agg_0", total.expression)},
             .grouping_sets = {ColumnValueExp(ColumnName("p", "k"))}},
          std::move(body));
      total = NamedExpression("total",
                              ColumnValueExp(ColumnName("", "__gw_agg_0")));
    }
    body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("k", ColumnValueExp(ColumnName("p", "k"))),
               std::move(total)}},
        std::move(body));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(body));
    std::vector<NodePtr> jkids;
    for (const auto& [alias, year] :
         {std::pair{"c1", int64_t{1999}}, std::pair{"c2", int64_t{2000}}}) {
      NodePtr c = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = alias,
                                                .cte_name = "c",
                                                .cte_id = cid},
                                             {}, {alias});
      c->scan_filter =
          BinaryExpressionExp(ColumnValueExp(ColumnName(alias, "k")),
                              BO::kEquals, ConstantValueExp(Value(year)));
      jkids.push_back(std::move(c));
    }
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c1", "total")), BO::kLessThan,
               ColumnValueExp(ColumnName("c2", "total"))),
           .join_type = 0},
        std::move(jkids), {"c1", "c2"});
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(join));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
            std::move(akids), {"c1", "c2"}),
        .context_memo = &memo};
    Outcome out;
    normalize::RboOptions opts;
    opts.snapshot_column_bounds = [b](const std::string& rel,
                                      const std::string& column)
        -> std::optional<normalize::SnapshotColumnBounds> {
      if (!b.known || rel != "p") {
        return std::nullopt;
      }
      normalize::SnapshotColumnBounds sb{.rows = b.rows};
      if (column == "v" || column == "k") {
        sb.type = ValueType::kInt64;
        sb.int_lo = b.v_lo;
        sb.int_hi = b.v_hi;
      } else if (column == "d") {
        sb.type = ValueType::kDouble;
        sb.dbl_lo = b.d_lo;
        sb.dbl_hi = b.d_hi;
      } else if (!column.empty()) {
        return std::nullopt;
      }
      return sb;
    };
    opts.note_snapshot_proof = [&out]() { ++out.notes; };

    const auto stats = normalize::NormalizeLogicalTree(tree, opts);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    out.pushed = (tree.root->rbo_flags & normalize::kRboCteDisjPushed) != 0;
    return out;
  };
  const auto col = [](const char* name) {
    return ColumnValueExp(ColumnName("p", name));
  };
  const auto lit = [](auto v) { return ConstantValueExp(Value(v)); };
  const auto sum = [](Expression e) {
    return AggregateExpressionExp(AT::kSum, std::move(e));
  };
  // q4's year_total shape: SUM(((a - b - c) + d) / 2) over DOUBLE columns.
  const auto q4_expr = [&]() {
    return BinaryExpressionExp(
        BinaryExpressionExp(
            BinaryExpressionExp(
                BinaryExpressionExp(col("d"), BO::kSubtract, col("d")),
                BO::kSubtract, col("d")),
            BO::kAdd, col("d")),
        BO::kDivide, lit(int64_t{2}));
  };
  const Bounds ok{};
  Bounds huge_d = ok;
  huge_d.d_hi = 1e300;
  Bounds huge_v = ok;
  huge_v.v_hi = std::numeric_limits<int64_t>::max() / 2;
  Bounds min_v = ok;
  min_v.v_lo = std::numeric_limits<int64_t>::min();
  Bounds many_rows = ok;
  many_rows.rows = normalize::kMaxProofRowBound + 1;
  Bounds unknown = ok;
  unknown.known = false;

  const Outcome dsum = run_case(sum(q4_expr()), true, ok);
  const Outcome isum = run_case(sum(col("v")), true, ok);
  const Outcome dmul = run_case(
      BinaryExpressionExp(col("d"), BO::kMultiply, lit(10.0)), false, ok);
  const Outcome small_div =
      run_case(BinaryExpressionExp(col("d"), BO::kDivide, lit(0.5)), false, ok);
  const Outcome neg =
      run_case(UnaryExpressionExp(col("v"), UnaryOperation::kMinus), false, ok);
  const Outcome max =
      run_case(AggregateExpressionExp(AT::kMax, col("d")), true, ok);
  const Outcome avg =
      run_case(AggregateExpressionExp(AT::kAvg, col("v")), true, ok);
  const Outcome dsum_huge = run_case(sum(q4_expr()), true, huge_d);
  const Outcome dmul_huge = run_case(
      BinaryExpressionExp(col("d"), BO::kMultiply, lit(1e10)), false, huge_d);
  const Outcome isum_huge = run_case(sum(col("v")), true, huge_v);
  const Outcome neg_min = run_case(
      UnaryExpressionExp(col("v"), UnaryOperation::kMinus), false, min_v);
  const Outcome dsum_rows = run_case(sum(col("d")), true, many_rows);
  const Outcome dsum_unknown = run_case(sum(col("d")), true, unknown);
  const Outcome date_add = run_case(
      BinaryExpressionExp(col("dt"), BO::kAdd, lit(int64_t{1})), false, ok);
  const Outcome nsum = run_case(sum(col("n")), true, ok);
  const Outcome var_div =
      run_case(BinaryExpressionExp(col("d"), BO::kDivide, col("v")), false, ok);

  for (const Outcome& o : {dsum, isum, dmul, small_div, neg}) {
    EXPECT_TRUE(o.pushed);
    EXPECT_GT(o.notes, 0);
  }
  for (const Outcome& o : {max, avg}) {
    EXPECT_TRUE(o.pushed);
    EXPECT_EQ(o.notes, 0);
  }
  for (const Outcome& o : {dsum_huge, dmul_huge, isum_huge, neg_min, dsum_rows,
                           dsum_unknown, date_add, nsum, var_div}) {
    EXPECT_FALSE(o.pushed);
    EXPECT_EQ(o.notes, 0);
  }
}

TEST(RboSargPropagationTest, TotalAggregatesClearCteMayThrowBarrier) {
  SargSql sql;
  sql.Exec("CREATE TABLE ta (k INT64, v INT64, u UINT64, flag BOOL);");
  sql.Exec(
      "INSERT INTO ta VALUES (1, 6, 6, true), (1, 3, 3, false), "
      "(2, 0, 0, true), (3, 1, 1, true);");
  sql.Exec("ANALYZE ta;");

  const auto run_union = [&](const std::string& agg_expr) {
    const std::string q = "WITH c AS (SELECT k, " + agg_expr +
                          " AS x FROM ta GROUP BY k) "
                          "SELECT x FROM c WHERE k = 1 UNION ALL "
                          "SELECT x FROM c WHERE k = 3 ORDER BY x";
    return std::pair{sql.Explain(q), sql.Query(q)};
  };
  const auto [avg_i_plan, avg_i_rows] = run_union("AVG(v)");
  const auto [avg_u_plan, avg_u_rows] = run_union("AVG(u)");
  const auto [bit_plan, bit_rows] = run_union("BIT_AND(v)");
  const auto [log_plan, log_rows] = run_union("LOGICAL_AND(flag)");
  const auto [cntif_plan, cntif_rows] = run_union("COUNTIF(flag)");
  const auto [sum_plan, sum_rows] = run_union("SUM(v)");

  // AVG(INT64) and AVG(UINT64) are total and enter OptimizeLogical, so Step 3.5
  // collapses the disjoint UNION ALL even beneath ORDER BY and inlines the
  // single surviving CTE consumer.
  for (const std::string* p : {&avg_i_plan, &avg_u_plan}) {
    EXPECT_EQ(p->find("SharedCteScan"), std::string::npos) << *p;
    EXPECT_EQ(p->find("UnionAll"), std::string::npos) << *p;
    EXPECT_EQ(p->find("MergeAppend"), std::string::npos) << *p;
    EXPECT_EQ(p->find("SetOperation"), std::string::npos) << *p;
  }
  // SUM(INT64) can overflow, keeping may_throw_must_preserve set and blocking
  // Step 3.5 collapse.
  EXPECT_NE(sum_plan.find("SharedCteScan"), std::string::npos) << sum_plan;
  // BIT_AND, LOGICAL_AND, and COUNTIF are outside Optimizer::SupportsGrouping
  // (COUNT/SUM/MIN/MAX/AVG/ANY_VALUE), so they bypass LowerSelectToLogicalNode
  // onto the pre-planned SetOperation fallback while returning exact results.
  for (const std::string* p : {&bit_plan, &log_plan, &cntif_plan}) {
    EXPECT_NE(p->find("DerivedInput"), std::string::npos) << *p;
  }
  ASSERT_EQ(avg_i_rows.size(), 2U);
  EXPECT_DOUBLE_EQ(avg_i_rows[0].values_[0].value.double_value, 1.0);
  EXPECT_DOUBLE_EQ(avg_i_rows[1].values_[0].value.double_value, 4.5);
  ASSERT_EQ(avg_u_rows.size(), 2U);
  EXPECT_DOUBLE_EQ(avg_u_rows[0].values_[0].value.double_value, 1.0);
  EXPECT_DOUBLE_EQ(avg_u_rows[1].values_[0].value.double_value, 4.5);
  ASSERT_EQ(bit_rows.size(), 2U);
  EXPECT_EQ(bit_rows[0].values_[0].value.int_value, 1);
  EXPECT_EQ(bit_rows[1].values_[0].value.int_value, 2);
  ASSERT_EQ(log_rows.size(), 2U);
  EXPECT_EQ(log_rows[0].values_[0].value.int_value, 0);
  EXPECT_EQ(log_rows[1].values_[0].value.int_value, 1);
  ASSERT_EQ(cntif_rows.size(), 2U);
  EXPECT_EQ(cntif_rows[0].values_[0].value.int_value, 1);
  EXPECT_EQ(cntif_rows[1].values_[0].value.int_value, 1);
  ASSERT_EQ(sum_rows.size(), 2U);
  EXPECT_EQ(sum_rows[0].values_[0].value.int_value, 1);
  EXPECT_EQ(sum_rows[1].values_[0].value.int_value, 9);
}

TEST(RboSargPropagationTest, EquiFilterPropagatesAcrossOuterAndInnerGroupBy) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;

  const auto eq = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kEquals, std::move(b));
  };
  const auto run_cte_join = [&](LO join_op, uint8_t join_type,
                                bool filter_on_left, AggregationType agg_type,
                                bool cte_may_throw, bool run_cte_pass,
                                bool group_by_state, bool mismatch_collation,
                                bool throwing_dst_sel, bool throwing_dst_proj) {
    cascades::Memo memo;
    Column c2_state(ColumnName("c2", "state"), ValueType::kVarChar);
    if (mismatch_collation) {
      c2_state.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    }
    const Schema p_sc("p",
                      {Column(ColumnName("p", "state"), ValueType::kVarChar),
                       Column(ColumnName("p", "amt"), ValueType::kInt64),
                       Column(ColumnName("p", "x"), ValueType::kInt64)});
    const Schema c1_sc("c1",
                       {Column(ColumnName("c1", "state"), ValueType::kVarChar),
                        Column(ColumnName("c1", "amt"), ValueType::kInt64),
                        Column(ColumnName("c1", "x"), ValueType::kInt64)});
    const Schema c2_sc(
        "c2", {c2_state, Column(ColumnName("c2", "amt"), ValueType::kInt64),
               Column(ColumnName("c2", "x"), ValueType::kInt64)});
    memo.SetTableSchemas({{"p", p_sc}, {"c1", c1_sc}, {"c2", c2_sc}});
    plan_ir::CteMeta meta;
    meta.name = "ctr";
    meta.may_throw_must_preserve = cte_may_throw;
    meta.output_schema = c1_sc;
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));

    NodePtr prod_scan = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "p"}, {}, {"p"});
    NodePtr prod_proj = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("state",
                               ColumnValueExp(ColumnName("p", "state"))),
               NamedExpression("amt", ColumnValueExp(ColumnName("p", "amt"))),
               NamedExpression("x", ColumnValueExp(ColumnName("p", "x")))}},
        std::move(prod_scan));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "ctr", .cte_id = cid},
        std::move(prod_proj));

    NodePtr c1 = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                               .table = "c1",
                                               .cte_name = "ctr",
                                               .cte_id = cid},
                                            {}, {"c1"});
    NodePtr c2 = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                               .table = "c2",
                                               .cte_name = "ctr",
                                               .cte_id = cid},
                                            {}, {"c2"});
    if (filter_on_left) {
      c1->scan_filter = eq(ColumnValueExp(ColumnName("c1", "state")),
                           ConstantValueExp(Value("IN")));
    } else {
      c2->scan_filter = eq(ColumnValueExp(ColumnName("c2", "state")),
                           ConstantValueExp(Value("IN")));
    }

    NodePtr rhs = std::move(c2);
    if (throwing_dst_sel) {
      rhs = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kSelection,
             .predicate =
                 eq(BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                        BO::kDivide,
                                        ColumnValueExp(ColumnName("c2", "x"))),
                    ConstantValueExp(Value(int64_t{1})))},
          std::move(rhs));
    }
    if (throwing_dst_proj) {
      rhs = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection,
             .target_list = {
                 NamedExpression("state",
                                 ColumnValueExp(ColumnName("c2", "state"))),
                 NamedExpression(
                     "amt",
                     BinaryExpressionExp(
                         ConstantValueExp(Value(int64_t{1})), BO::kDivide,
                         ColumnValueExp(ColumnName("c2", "x"))))}},
          std::move(rhs));
    }
    std::vector<Expression> gsets;
    if (group_by_state) {
      gsets.push_back(ColumnValueExp(ColumnName("c2", "state")));
    }
    NodePtr agg = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {
               NamedExpression("state",
                               ColumnValueExp(ColumnName("c2", "state"))),
               NamedExpression("m", AggregateExpressionExp(
                                        agg_type, ColumnValueExp(ColumnName(
                                                      "c2", "amt"))))},
           .grouping_sets = std::move(gsets)},
        std::move(rhs));
    std::vector<NodePtr> jkids;
    jkids.push_back(std::move(c1));
    jkids.push_back(std::move(agg));
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = join_op,
           .predicate = eq(ColumnValueExp(ColumnName("c1", "state")),
                           ColumnValueExp(ColumnName("c2", "state"))),
           .join_type = join_type},
        std::move(jkids), {"c1", "c2"});
    NodePtr scope = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("state",
                               ColumnValueExp(ColumnName("c1", "state"))),
               NamedExpression("m", ColumnValueExp(ColumnName("", "m")))}},
        std::move(join));
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(scope));
    NodePtr anchor = normalize::MakeLogicalNode(
        LE{.operation = LO::kCteAnchor, .cte_name = "ctr", .cte_id = cid},
        std::move(akids), {"c1", "c2"});
    normalize::LogicalTree tree{.root = std::move(anchor),
                                .context_memo = &memo};

    normalize::RboOptions opts;
    if (!run_cte_pass) {
      opts.disabled_passes = {"simplify_setops_unnest_cte"};
    }
    const auto stats = normalize::NormalizeLogicalTree(tree, opts);
    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    const auto find_leaf =
        [](auto&& self, const normalize::LogicalNode* n,
           const std::string& rel) -> const normalize::LogicalNode* {
      if (n == nullptr) {
        return nullptr;
      }
      if ((n->expr.operation == LO::kScan ||
           (n->expr.operation == LO::kCteConsumer && n->kids.empty())) &&
          n->relations.size() == 1 && n->relations[0] == rel) {
        return n;
      }
      for (const auto& k : n->kids) {
        if (const auto* hit = self(self, k.get(), rel)) {
          return hit;
        }
      }
      return nullptr;
    };
    const auto has_in = [](const normalize::LogicalNode* leaf) {
      return leaf != nullptr && leaf->scan_filter != nullptr &&
             leaf->scan_filter->ToString().find("IN") != std::string::npos;
    };
    const auto* c1_leaf = find_leaf(find_leaf, tree.root->kids[1].get(), "c1");
    const auto* c2_leaf = find_leaf(find_leaf, tree.root->kids[1].get(), "c2");
    const auto* p_leaf = find_leaf(find_leaf, tree.root->kids[0].get(), "p");
    return std::tuple{has_in(c1_leaf), has_in(c2_leaf), has_in(p_leaf)};
  };

  // LEFT JOIN preserved -> nullable pushes through GROUP BY (and into CTE).
  const auto [lo_c1, lo_c2, lo_p] = run_cte_join(
      LO::kOuterJoin, 0, true, AggregationType::kAvg, /*cte_may_throw=*/false,
      /*run_cte_pass=*/false, true, false, false, false);
  const auto [l_c1, l_c2, l_p] = run_cte_join(
      LO::kOuterJoin, 0, true, AggregationType::kAvg, /*cte_may_throw=*/false,
      /*run_cte_pass=*/true, true, false, false, false);
  // SUM(INT64) can overflow in a group the LEFT JOIN leaves unmatched, so the
  // filter must not reach c2 (nor, through Step 4, the producer).
  const auto [ls_c1, ls_c2, ls_p] = run_cte_join(
      LO::kOuterJoin, 0, true, AggregationType::kSum, /*cte_may_throw=*/true,
      /*run_cte_pass=*/true, true, false, false, false);
  // RIGHT JOIN nullable(left) -> preserved(right) MUST NOT propagate, whereas
  // preserved(right) -> nullable(left) does not fire when filter is on left.
  const auto [r_no_c1, r_no_c2, r_no_p] =
      run_cte_join(LO::kOuterJoin, 1, true, AggregationType::kAvg, false, false,
                   true, false, false, false);
  // LEFT JOIN nullable(right) -> preserved(left) MUST NOT propagate.
  const auto [l_rev_c1, l_rev_c2, l_rev_p] =
      run_cte_join(LO::kOuterJoin, 0, false, AggregationType::kAvg, false,
                   false, true, false, false, false);
  // FULL OUTER MUST NOT propagate either way.
  const auto [f_c1, f_c2, f_p] =
      run_cte_join(LO::kOuterJoin, 2, true, AggregationType::kAvg, false, false,
                   true, false, false, false);
  // INNER JOIN propagates across GROUP BY (AVG never raises) but not across
  // SUM(INT64), whose pruned unmatched groups could overflow.
  const auto [i_c1, i_c2, i_p] =
      run_cte_join(LO::kJoin, 0, true, AggregationType::kAvg, false, true, true,
                   false, false, false);
  const auto [is_c1, is_c2, is_p] =
      run_cte_join(LO::kJoin, 0, true, AggregationType::kSum, true, true, true,
                   false, false, false);
  // Keyless aggregate (non-grouping key) refuses propagation.
  const auto [ng_c1, ng_c2, ng_p] =
      run_cte_join(LO::kOuterJoin, 0, true, AggregationType::kAvg, false, false,
                   false, false, false, false);
  // Mismatched collation refuses propagation.
  const auto [col_c1, col_c2, col_p] =
      run_cte_join(LO::kOuterJoin, 0, true, AggregationType::kAvg, false, false,
                   true, true, false, false);
  // Throwing dst Selection or Projection refuses propagation.
  const auto [ts_c1, ts_c2, ts_p] =
      run_cte_join(LO::kOuterJoin, 0, true, AggregationType::kAvg, false, false,
                   true, false, true, false);
  const auto [tp_c1, tp_c2, tp_p] =
      run_cte_join(LO::kOuterJoin, 0, true, AggregationType::kAvg, false, false,
                   true, false, false, true);

  EXPECT_TRUE(lo_c2);
  EXPECT_TRUE(l_p);
  EXPECT_FALSE(ls_c2);
  EXPECT_FALSE(ls_p);
  EXPECT_FALSE(is_c2);
  EXPECT_FALSE(is_p);
  EXPECT_FALSE(r_no_c2);
  EXPECT_FALSE(l_rev_c1);
  EXPECT_FALSE(f_c2);
  EXPECT_TRUE(i_p);
  EXPECT_FALSE(ng_c2);
  EXPECT_FALSE(col_c2);
  EXPECT_FALSE(ts_c2);
  EXPECT_FALSE(tp_c2);

  SargSql sql;
  sql.Exec("CREATE TABLE o18 (id INT64, st VARCHAR, amt INT64);");
  sql.Exec(
      "INSERT INTO o18 VALUES (1, 'IN', 100), (2, 'IN', 20), (3, 'TX', 50);");
  sql.Exec("CREATE TABLE o18_l (id INT64, st VARCHAR);");
  sql.Exec("INSERT INTO o18_l VALUES (1, 'IN'), (2, 'CA'), (3, 'IN');");
  sql.Exec("ANALYZE o18;");
  sql.Exec("ANALYZE o18_l;");

  const std::vector<Row> rows = sql.Query(
      "SELECT l.id, r.cnt FROM o18_l l LEFT JOIN "
      "(SELECT st, COUNT(*) AS cnt FROM o18 GROUP BY st) r ON l.st = r.st "
      "WHERE l.st = 'IN' ORDER BY l.id");
  const std::vector<Row> unmatched = sql.Query(
      "SELECT l.id, r.cnt FROM o18_l l LEFT JOIN "
      "(SELECT st, COUNT(*) AS cnt FROM o18 GROUP BY st) r ON l.st = r.st "
      "WHERE l.st = 'CA'");

  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0].values_[0].value.int_value, 1);
  EXPECT_EQ(rows[0].values_[1].value.int_value, 2);
  EXPECT_EQ(rows[1].values_[0].value.int_value, 3);
  EXPECT_EQ(rows[1].values_[1].value.int_value, 2);
  ASSERT_EQ(unmatched.size(), 1U);
  EXPECT_EQ(unmatched[0].values_[0].value.int_value, 2);
  EXPECT_TRUE(unmatched[0].values_[1].IsNull());
}

TEST(RboSargPropagationTest,
     SharedUnionAllCteBranchesShareExpensiveAndInlineCheap) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;

  const auto eq = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kEquals, std::move(b));
  };
  const auto land = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kAnd, std::move(b));
  };
  const auto col = [](const std::string& r, const std::string& c) {
    return ColumnValueExp(ColumnName(r, c));
  };

  struct RunResult {
    size_t anchor_count{0};
    size_t union_count{0};
    size_t leaf_consumers{0};
    size_t inlined_consumers{0};
    std::vector<plan_ir::CteId> consumer_cids;
    std::vector<std::string> consumer_filters;
    std::vector<size_t> anchor_proj_cols;
    std::vector<size_t> anchor_schema_cols;
    std::vector<std::string> anchor_scan_filters;
    std::vector<bool> anchor_pruned;
    plan_ir::CteId orig_cid{plan_ir::kInvalidCteId};
  };
  // A may-throw CTE branch shares only when its aggregate is total (AVG);
  // SUM can overflow and must keep the full UNION ALL.
  AggregationType throwing_cte_agg = AggregationType::kAvg;
  const auto run_case = [&](double rows_per_scan, bool with_agg,
                            bool two_per_branch, bool may_throw,
                            bool with_hard_throw, bool omit_second_branch,
                            bool identical_residuals) -> RunResult {
    cascades::Memo memo;
    const Schema s1_sc("s1",
                       {Column(ColumnName("s1", "k"), ValueType::kInt64),
                        Column(ColumnName("s1", "yr"), ValueType::kInt64),
                        Column(ColumnName("s1", "v"), ValueType::kInt64)});
    const Schema s2_sc("s2",
                       {Column(ColumnName("s2", "k"), ValueType::kInt64),
                        Column(ColumnName("s2", "yr"), ValueType::kInt64),
                        Column(ColumnName("s2", "v"), ValueType::kInt64)});
    const Schema c_sc("ut",
                      {Column(ColumnName("", "k"), ValueType::kInt64),
                       Column(ColumnName("", "yr"), ValueType::kInt64),
                       Column(ColumnName("", "tag"), ValueType::kVarChar),
                       Column(ColumnName("", "total"), ValueType::kInt64)});
    memo.SetTableSchemas({{"s1", s1_sc},
                          {"s2", s2_sc},
                          {"s_99", c_sc},
                          {"s_00", c_sc},
                          {"w_99", c_sc},
                          {"w_00", c_sc}});
    memo.SetUnfilteredRelationRows(
        {{"s1", rows_per_scan}, {"s2", rows_per_scan}});
    plan_ir::CteMeta meta;
    meta.name = "year_total";
    meta.may_throw_must_preserve = may_throw;
    meta.output_schema = c_sc;
    const plan_ir::CteId orig_cid =
        memo.MutableCtes().Register(std::move(meta));

    const auto make_branch = [&](const std::string& rel, const char* tag,
                                 bool hard_throw) {
      NodePtr scan = normalize::MakeLogicalNode(
          LE{.operation = LO::kScan, .table = rel}, {}, {rel});
      if (!with_agg) {
        return normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kProjection,
               .target_list = {
                   NamedExpression("k", col(rel, "k")),
                   NamedExpression("yr", col(rel, "yr")),
                   NamedExpression("tag", ConstantValueExp(Value(tag))),
                   NamedExpression("total", col(rel, "v"))}},
            std::move(scan));
      }
      Expression val_expr =
          hard_throw ? BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                           BO::kDivide, col(rel, "v"))
                     : col(rel, "v");
      NodePtr agg = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kAggregation,
             .target_list = {
                 NamedExpression("k", col(rel, "k")),
                 NamedExpression("yr", col(rel, "yr")),
                 NamedExpression(
                     "__gw_agg_0",
                     AggregateExpressionExp(
                         may_throw ? throwing_cte_agg : AggregationType::kCount,
                         std::move(val_expr)))},
             .grouping_sets = {col(rel, "k"), col(rel, "yr")}},
          std::move(scan));
      return normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection,
             .target_list = {
                 NamedExpression("k", col(rel, "k")),
                 NamedExpression("yr", col(rel, "yr")),
                 NamedExpression("tag", ConstantValueExp(Value(tag))),
                 NamedExpression("total", col("", "__gw_agg_0"))}},
          std::move(agg));
    };
    std::vector<NodePtr> ukids;
    ukids.push_back(make_branch("s1", "s", with_hard_throw));
    ukids.push_back(make_branch("s2", "w", false));
    NodePtr ua = normalize::MakeLogicalNode(LE{.operation = LO::kUnionAll},
                                            std::move(ukids), {"s1", "s2"});
    NodePtr prod =
        normalize::MakeUnaryLogicalNode(LE{.operation = LO::kCteProducer,
                                           .cte_name = "year_total",
                                           .cte_id = orig_cid},
                                        std::move(ua));

    const auto make_cons = [&](const std::string& alias, const char* tag,
                               int64_t yr, bool pos_total) {
      NodePtr c = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = alias,
                                                .cte_name = "year_total",
                                                .cte_id = orig_cid},
                                             {}, {alias});
      Expression f = land(eq(col(alias, "tag"), ConstantValueExp(Value(tag))),
                          eq(col(alias, "yr"), ConstantValueExp(Value(yr))));
      if (pos_total) {
        f = land(std::move(f),
                 BinaryExpressionExp(col(alias, "total"), BO::kGreaterThan,
                                     ConstantValueExp(Value(int64_t{0}))));
      }
      c->scan_filter = std::move(f);
      return c;
    };
    std::vector<NodePtr> cnodes;
    std::vector<std::string> aliases;
    cnodes.push_back(make_cons("s_99", "s", 1999, !identical_residuals));
    aliases.push_back("s_99");
    if (two_per_branch) {
      cnodes.push_back(
          make_cons("s_00", "s", identical_residuals ? 1999 : 2000, false));
      aliases.push_back("s_00");
    }
    if (!omit_second_branch) {
      cnodes.push_back(make_cons("w_99", "w", 1999, !identical_residuals));
      aliases.push_back("w_99");
      if (two_per_branch) {
        cnodes.push_back(
            make_cons("w_00", "w", identical_residuals ? 1999 : 2000, false));
        aliases.push_back("w_00");
      }
    }
    NodePtr cur = std::move(cnodes[0]);
    std::vector<std::string> cur_rels{aliases[0]};
    for (size_t i = 1; i < cnodes.size(); ++i) {
      cur_rels.push_back(aliases[i]);
      std::sort(cur_rels.begin(), cur_rels.end());
      std::vector<NodePtr> jkids;
      jkids.push_back(std::move(cur));
      jkids.push_back(std::move(cnodes[i]));
      cur = normalize::MakeLogicalNode(
          LE{.operation = LO::kJoin,
             .predicate = eq(col(aliases[0], "k"), col(aliases[i], "k")),
             .join_type = 0},
          std::move(jkids), cur_rels);
    }
    std::vector<NamedExpression> out_tl;
    out_tl.emplace_back("k", col(aliases[0], "k"));
    for (const std::string& a : aliases) {
      out_tl.emplace_back(a + "_tot", col(a, "total"));
    }
    NodePtr scope = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection, .target_list = std::move(out_tl)},
        std::move(cur));
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(scope));
    NodePtr anchor = normalize::MakeLogicalNode(LE{.operation = LO::kCteAnchor,
                                                   .cte_name = "year_total",
                                                   .cte_id = orig_cid},
                                                std::move(akids), cur_rels);
    normalize::LogicalTree tree{.root = std::move(anchor),
                                .context_memo = &memo};

    normalize::RboOptions opts;
    opts.cte_registry = &memo.MutableCtes();
    const auto stats = normalize::NormalizeLogicalTree(tree, opts);
    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);

    RunResult out;
    out.orig_cid = orig_cid;
    const auto walk = [&](auto&& self,
                          const normalize::LogicalNode* n) -> void {
      if (n == nullptr) {
        return;
      }
      if (n->expr.operation == LO::kCteAnchor) {
        ++out.anchor_count;
        out.anchor_pruned.push_back(
            (n->rbo_flags & normalize::kRboCteColPruned) != 0);
        const normalize::LogicalNode* p =
            (!n->kids.empty() && n->kids[0] && !n->kids[0]->kids.empty())
                ? n->kids[0]->kids[0].get()
                : nullptr;
        while (p != nullptr && p->expr.operation == LO::kSelection &&
               !p->kids.empty()) {
          p = p->kids[0].get();
        }
        out.anchor_proj_cols.push_back(p != nullptr ? p->expr.target_list.size()
                                                    : 0U);
        out.anchor_schema_cols.push_back(
            p != nullptr ? p->expr.output_schema.ColumnCount() : 0U);
        const normalize::LogicalNode* s = p;
        while (s != nullptr && s->expr.operation != LO::kScan &&
               !s->kids.empty()) {
          s = s->kids[0].get();
        }
        out.anchor_scan_filters.push_back((s != nullptr && s->scan_filter)
                                              ? s->scan_filter->ToString()
                                              : std::string{});
      } else if (n->expr.operation == LO::kUnionAll) {
        ++out.union_count;
      } else if (n->expr.operation == LO::kCteConsumer) {
        if (n->kids.empty()) {
          ++out.leaf_consumers;
          out.consumer_cids.push_back(n->expr.cte_id);
          out.consumer_filters.push_back(
              n->scan_filter ? n->scan_filter->ToString() : std::string{});
        } else {
          ++out.inlined_consumers;
        }
      }
      for (const auto& k : n->kids) {
        self(self, k.get());
      }
    };
    walk(walk, tree.root.get());
    return out;
  };

  const RunResult shared_sum =
      run_case(5000.0, true, true, true, false, false, false);
  const RunResult shared_cnt =
      run_case(5000.0, true, true, false, false, false, false);
  const RunResult shared_eq =
      run_case(5000.0, true, true, true, false, false, true);
  const RunResult tiny = run_case(50.0, true, true, true, false, false, false);
  const RunResult scan_only =
      run_case(5000.0, false, true, true, false, false, false);
  const RunResult single_cons =
      run_case(5000.0, true, false, true, false, false, false);
  const RunResult hard_throw =
      run_case(5000.0, true, true, true, true, false, false);
  const RunResult uncovered =
      run_case(5000.0, true, true, true, false, true, false);
  throwing_cte_agg = AggregationType::kSum;
  const RunResult sum_agg =
      run_case(5000.0, true, true, true, false, false, false);

  for (const RunResult* r : {&shared_sum, &shared_cnt}) {
    ASSERT_EQ(r->anchor_count, 2U);
    EXPECT_EQ(r->union_count, 0U);
    EXPECT_EQ(r->leaf_consumers, 4U);
    EXPECT_EQ(r->inlined_consumers, 0U);
    ASSERT_EQ(r->consumer_cids.size(), 4U);
    EXPECT_EQ(r->consumer_cids[0], r->consumer_cids[1]);
    EXPECT_EQ(r->consumer_cids[2], r->consumer_cids[3]);
    EXPECT_NE(r->consumer_cids[0], r->consumer_cids[2]);
    EXPECT_NE(r->consumer_cids[0], r->orig_cid);
    EXPECT_NE(r->consumer_cids[2], r->orig_cid);
    for (const std::string& cf : r->consumer_filters) {
      EXPECT_FALSE(cf.empty());
      EXPECT_EQ(cf.find("tag"), std::string::npos) << cf;
    }
    for (size_t i = 0; i < 2; ++i) {
      EXPECT_EQ(r->anchor_proj_cols[i], 3U);
      EXPECT_EQ(r->anchor_schema_cols[i], 3U);
      EXPECT_TRUE(r->anchor_pruned[i]);
      EXPECT_NE(r->anchor_scan_filters[i].find("1999"), std::string::npos)
          << r->anchor_scan_filters[i];
      EXPECT_NE(r->anchor_scan_filters[i].find("2000"), std::string::npos)
          << r->anchor_scan_filters[i];
      EXPECT_EQ(r->anchor_scan_filters[i].find("total"), std::string::npos)
          << r->anchor_scan_filters[i];
    }
  }
  ASSERT_EQ(shared_eq.anchor_count, 2U);
  for (const std::string& cf : shared_eq.consumer_filters) {
    EXPECT_TRUE(cf.empty()) << cf;
  }
  for (size_t i = 0; i < 2; ++i) {
    EXPECT_NE(shared_eq.anchor_scan_filters[i].find("1999"), std::string::npos)
        << shared_eq.anchor_scan_filters[i];
  }
  EXPECT_EQ(tiny.anchor_count, 0U);
  EXPECT_EQ(tiny.inlined_consumers, 4U);
  EXPECT_EQ(scan_only.anchor_count, 0U);
  EXPECT_EQ(scan_only.inlined_consumers, 4U);
  EXPECT_EQ(single_cons.anchor_count, 0U);
  EXPECT_EQ(single_cons.inlined_consumers, 2U);
  EXPECT_EQ(hard_throw.anchor_count, 1U);
  EXPECT_EQ(hard_throw.union_count, 1U);
  EXPECT_EQ(uncovered.anchor_count, 1U);
  EXPECT_EQ(uncovered.union_count, 1U);
  EXPECT_EQ(sum_agg.anchor_count, 1U);
  EXPECT_EQ(sum_agg.union_count, 1U);
}

TEST(RboSargPropagationTest, CteAndGroupByAuditRegressions) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;

  const auto eq = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kEquals, std::move(b));
  };
  const auto col = [](const std::string& r, const std::string& c) {
    return ColumnValueExp(ColumnName(r, c));
  };
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto find_scan =
      [](auto&& self, const normalize::LogicalNode* n,
         const std::string& rel) -> const normalize::LogicalNode* {
    if (n == nullptr) {
      return nullptr;
    }
    if (n->expr.operation == LO::kScan && n->relations.size() == 1 &&
        n->relations[0] == rel) {
      return n;
    }
    for (const auto& k : n->kids) {
      if (const auto* hit = self(self, k.get(), rel)) {
        return hit;
      }
    }
    return nullptr;
  };
  const auto make_memo = []() {
    cascades::Memo m;
    const Schema l_sc("l", {Column(ColumnName("l", "k"), ValueType::kInt64)});
    const Schema r_sc("r",
                      {Column(ColumnName("r", "k"), ValueType::kInt64),
                       Column(ColumnName("r", "v"), ValueType::kInt64),
                       Column(ColumnName("r", "num"), ValueType::kNumeric)});
    const Schema a_sc("a", {Column(ColumnName("a", "k"), ValueType::kInt64),
                            Column(ColumnName("a", "id"), ValueType::kInt64),
                            Column(ColumnName("a", "z"), ValueType::kInt64)});
    const Schema b_sc("b", {Column(ColumnName("b", "id"), ValueType::kInt64),
                            Column(ColumnName("b", "z"), ValueType::kInt64)});
    const Schema p_sc("p", {Column(ColumnName("p", "k"), ValueType::kInt64),
                            Column(ColumnName("p", "z"), ValueType::kInt64)});
    const Schema c_sc("c", {Column(ColumnName("", "x"), ValueType::kInt64),
                            Column(ColumnName("", "z"), ValueType::kInt64)});
    m.SetTableSchemas({{"l", l_sc},
                       {"r", r_sc},
                       {"a", a_sc},
                       {"b", b_sc},
                       {"p", p_sc},
                       {"c1", c_sc},
                       {"c2", c_sc}});
    return m;
  };

  // P1 #1 & P2 #3: PropagateEquiFilterIntoSubtree across kAggregation rejects
  // aggregate alias shadowing, duplicate output aliases, unknown columns,
  // non-column SUM/AVG args, and NUMERIC SUM/AVG args.
  const auto run_agg_left_join = [&](std::vector<NamedExpression> agg_tl,
                                     Expression rhs_join_col,
                                     std::string out_keep_col) -> bool {
    cascades::Memo memo = make_memo();
    NodePtr l = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "l"}, {}, {"l"});
    l->scan_filter = eq(col("l", "k"), i64(5));
    NodePtr r = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "r"}, {}, {"r"});
    NodePtr agg =
        normalize::MakeUnaryLogicalNode(LE{.operation = LO::kAggregation,
                                           .target_list = std::move(agg_tl),
                                           .grouping_sets = {col("r", "k")}},
                                        std::move(r));
    std::vector<NodePtr> jkids;
    jkids.push_back(std::move(l));
    jkids.push_back(std::move(agg));
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kOuterJoin,
           .predicate = eq(col("l", "k"), std::move(rhs_join_col)),
           .join_type = 0},
        std::move(jkids), {"l", "r"});
    NodePtr root = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("lk", col("l", "k")),
                           NamedExpression("out", col("", out_keep_col))}},
        std::move(join));
    normalize::LogicalTree tree{.root = std::move(root), .context_memo = &memo};
    const auto st = normalize::NormalizeLogicalTree(tree);
    EXPECT_TRUE(st.HasValue()) << normalize::VerifyLogicalTree(tree);
    const auto* r_leaf = find_scan(find_scan, tree.root.get(), "r");
    return r_leaf != nullptr && r_leaf->scan_filter != nullptr &&
           r_leaf->scan_filter->ToString().find('5') != std::string::npos;
  };
  const Expression cnt_star = AggregateExpressionExp(
      AggregationType::kCount, ColumnValueExp(ColumnName("", "*")));

  EXPECT_TRUE(run_agg_left_join({NamedExpression("k", col("r", "k"))},
                                col("", "k"), "k"));
  EXPECT_FALSE(run_agg_left_join(
      {NamedExpression("g", col("r", "k")), NamedExpression("k", cnt_star)},
      col("", "k"), "k"));
  EXPECT_FALSE(run_agg_left_join({NamedExpression("k", col("r", "k")),
                                  NamedExpression("k", col("r", "k"))},
                                 col("", "k"), "k"));
  EXPECT_FALSE(run_agg_left_join(
      {NamedExpression("k", col("r", "k")),
       NamedExpression("s", AggregateExpressionExp(AggregationType::kSum,
                                                   col("r", "missing")))},
      col("r", "k"), "s"));
  EXPECT_FALSE(run_agg_left_join(
      {NamedExpression("k", col("r", "k")),
       NamedExpression("s", AggregateExpressionExp(
                                AggregationType::kSum,
                                BinaryExpressionExp(col("r", "v"), BO::kAdd,
                                                    col("r", "v"))))},
      col("r", "k"), "s"));
  EXPECT_FALSE(run_agg_left_join(
      {NamedExpression("k", col("r", "k")),
       NamedExpression("s", AggregateExpressionExp(AggregationType::kSum,
                                                   col("r", "num")))},
      col("r", "k"), "s"));

  // P1 #2: SplitProjAggGroupKeyConjuncts rejects case-mismatched and qualified
  // references to an aggregate output shadowing a grouping key (note exact
  // qualified `p.k` is intentionally exposed as the grouping key by
  // TryPushFilterOnce, so we test `K`, `k`, `agg.k`, and `p.K`).
  for (const ColumnName& ref_col :
       {ColumnName("", "K"), ColumnName("", "k"), ColumnName("agg", "k"),
        ColumnName("p", "K")}) {
    cascades::Memo memo = make_memo();
    plan_ir::CteMeta meta;
    meta.name = "c";
    meta.output_schema = memo.GetTableSchemas().at("c1");
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));
    NodePtr p = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "p"}, {}, {"p"});
    NodePtr agg = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression("k", cnt_star),
                           NamedExpression("z", col("p", "z"))},
           .grouping_sets = {col("p", "k"), col("p", "z")}},
        std::move(p));
    NodePtr proj = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("x", ColumnValueExp(ref_col)),
                           NamedExpression("z", col("p", "z"))}},
        std::move(agg));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(proj));
    NodePtr c1 = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                               .table = "c1",
                                               .cte_name = "c",
                                               .cte_id = cid},
                                            {}, {"c1"});
    c1->scan_filter = eq(col("c1", "x"), i64(5));
    NodePtr c2 = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                               .table = "c2",
                                               .cte_name = "c",
                                               .cte_id = cid},
                                            {}, {"c2"});
    c2->scan_filter = eq(col("c2", "x"), i64(6));
    std::vector<NodePtr> jkids;
    jkids.push_back(std::move(c1));
    jkids.push_back(std::move(c2));
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = eq(col("c1", "z"), col("c2", "z")),
           .join_type = 0},
        std::move(jkids), {"c1", "c2"});
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(join));
    NodePtr anchor = normalize::MakeLogicalNode(
        LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
        std::move(akids), {"c1", "c2"});
    normalize::LogicalTree tree{.root = std::move(anchor),
                                .context_memo = &memo};

    const auto st = normalize::NormalizeLogicalTree(tree);

    ASSERT_TRUE(st.HasValue()) << normalize::VerifyLogicalTree(tree);
    const auto* p_leaf = find_scan(find_scan, tree.root->kids[0].get(), "p");
    ASSERT_NE(p_leaf, nullptr);
    EXPECT_EQ(p_leaf->scan_filter, nullptr) << ref_col.ToString();
  }

  // P2 #4: guarded slot lookup blocks propagation past unsafe join predicate,
  // unsafe sibling scan filter, or unsafe sort key, while permitting safe join.
  const auto run_nested_rhs = [&](int mode) -> bool {
    cascades::Memo memo = make_memo();
    NodePtr l = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "l"}, {}, {"l"});
    l->scan_filter = eq(col("l", "k"), i64(5));
    NodePtr a = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "a"}, {}, {"a"});
    NodePtr rhs;
    std::vector<std::string> jrels;
    if (mode == 2) {
      rhs = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kSort,
             .target_list = {NamedExpression(
                 "s", BinaryExpressionExp(i64(1), BO::kDivide, col("a", "z")))},
             .sort_ascending = {true}},
          std::move(a));
      jrels = {"a", "l"};
    } else if (mode == 4) {
      rhs = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kDistinct,
             .target_list = {NamedExpression("z", col("a", "z"))}},
          std::move(a));
      jrels = {"a", "l"};
    } else {
      NodePtr left_in = std::move(a);
      if (mode == 5) {
        left_in = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kDistinct,
               .target_list = {NamedExpression("z", col("a", "z"))}},
            std::move(left_in));
      }
      NodePtr b = normalize::MakeLogicalNode(
          LE{.operation = LO::kScan, .table = "b"}, {}, {"b"});
      Expression jpred = eq(col("a", "id"), col("b", "id"));
      if (mode == 0) {
        jpred = BinaryExpressionExp(
            std::move(jpred), BO::kAnd,
            eq(BinaryExpressionExp(i64(1), BO::kDivide, col("b", "z")),
               i64(1)));
      } else if (mode == 1) {
        b->scan_filter =
            eq(BinaryExpressionExp(i64(1), BO::kDivide, col("b", "z")), i64(1));
      }
      std::vector<NodePtr> rkids;
      rkids.push_back(std::move(left_in));
      rkids.push_back(std::move(b));
      rhs = normalize::MakeLogicalNode(LE{.operation = LO::kJoin,
                                          .predicate = std::move(jpred),
                                          .join_type = 0},
                                       std::move(rkids), {"a", "b"});
      jrels = {"a", "b", "l"};
    }
    std::vector<NodePtr> jkids;
    jkids.push_back(std::move(l));
    jkids.push_back(std::move(rhs));
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kOuterJoin,
           .predicate = eq(col("l", "k"), col("a", "k")),
           .join_type = 0},
        std::move(jkids), std::move(jrels));
    normalize::LogicalTree tree{.root = std::move(join), .context_memo = &memo};
    const auto st = normalize::NormalizeLogicalTree(tree);
    EXPECT_TRUE(st.HasValue()) << normalize::VerifyLogicalTree(tree);
    const auto* a_leaf = find_scan(find_scan, tree.root.get(), "a");
    return a_leaf != nullptr && a_leaf->scan_filter != nullptr &&
           a_leaf->scan_filter->ToString().find('5') != std::string::npos;
  };

  EXPECT_FALSE(run_nested_rhs(0));  // throwing join predicate on RHS
  EXPECT_FALSE(run_nested_rhs(1));  // throwing sibling scan_filter on b
  EXPECT_FALSE(run_nested_rhs(2));  // throwing sort key above a
  EXPECT_TRUE(run_nested_rhs(3));   // safe inner join on RHS
  EXPECT_FALSE(run_nested_rhs(4));  // DISTINCT ON directly above a
  EXPECT_FALSE(run_nested_rhs(5));  // DISTINCT ON inside RHS join
}

TEST(RboSargPropagationTest, RedundantFilterEliminatedAboveUnionDistinct) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;

  const auto run = [](int64_t branch1_val) {
    cascades::Memo memo;
    const Schema t1_sc("t1",
                       {Column(ColumnName("t1", "x"), ValueType::kInt64)});
    const Schema t2_sc("t2",
                       {Column(ColumnName("t2", "x"), ValueType::kInt64)});
    memo.SetTableSchemas({{"t1", t1_sc}, {"t2", t2_sc}});
    NodePtr s1 = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t1"}, {}, {"t1"});
    s1->scan_filter =
        BinaryExpressionExp(ColumnValueExp(ColumnName("t1", "x")), BO::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    NodePtr s2 = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "t2"}, {}, {"t2"});
    s2->scan_filter =
        BinaryExpressionExp(ColumnValueExp(ColumnName("t2", "x")), BO::kEquals,
                            ConstantValueExp(Value(branch1_val)));
    std::vector<NodePtr> kids;
    kids.push_back(std::move(s1));
    kids.push_back(std::move(s2));
    NodePtr u = normalize::MakeLogicalNode(LE{.operation = LO::kUnion},
                                           std::move(kids), {"t1", "t2"});
    const Expression x_col = ColumnValueExp(ColumnName("", "x"));
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(x_col, BO::kEquals,
                            ConstantValueExp(Value(int64_t{1}))),
        BO::kOr,
        BinaryExpressionExp(x_col, BO::kEquals,
                            ConstantValueExp(Value(int64_t{2}))));
    normalize::LogicalTree tree{
        .root = normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kSelection, .predicate = pred}, std::move(u)),
        .context_memo = &memo};

    normalize::RboOptions simp_only;
    for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
      if (name != "simplify_selections_and_joins") {
        simp_only.disabled_passes.insert(name);
      }
    }
    const auto st = normalize::NormalizeLogicalTree(tree, simp_only);
    EXPECT_TRUE(st.HasValue()) << normalize::VerifyLogicalTree(tree);
    return tree.root->expr.operation;
  };

  EXPECT_EQ(run(2), LO::kUnion);
  EXPECT_EQ(run(3), LO::kSelection);
}

TEST(RboSargPropagationTest, DisjointGroupKeyAggBranchSharingFollowsCostGate) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;

  const auto eq = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kEquals, std::move(b));
  };
  const auto cmp = [](Expression a, BO op, Expression b) {
    return BinaryExpressionExp(std::move(a), op, std::move(b));
  };
  const auto land = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kAnd, std::move(b));
  };
  const auto col = [](const std::string& r, const std::string& c) {
    return ColumnValueExp(ColumnName(r, c));
  };
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };

  enum class PredMode { kDisjointEq, kOverlapping, kIdentical, kThreeTwoSame };
  struct CaseResult {
    size_t anchors{0};
    size_t leaf_consumers{0};
    size_t inlined_consumers{0};
  };
  const auto run_case = [&](double scan_rows, double k_ndv, bool wide_strings,
                            bool group_by_yr_only, PredMode mode) {
    cascades::Memo memo;
    const ValueType k_type =
        wide_strings ? ValueType::kVarChar : ValueType::kInt64;
    const auto make_src_schema = [&](const std::string& rel) {
      std::vector<Column> cols{Column(ColumnName(rel, "k"), k_type),
                               Column(ColumnName(rel, "yr"), ValueType::kInt64),
                               Column(ColumnName(rel, "v"), ValueType::kInt64)};
      if (wide_strings) {
        cols.emplace_back(ColumnName(rel, "fn"), ValueType::kVarChar);
        cols.emplace_back(ColumnName(rel, "ln"), ValueType::kVarChar);
      }
      return Schema(rel, std::move(cols));
    };
    std::vector<Column> cte_cols{
        Column(ColumnName("", "k"), k_type),
        Column(ColumnName("", "yr"), ValueType::kInt64),
        Column(ColumnName("", "tag"), ValueType::kVarChar),
        Column(ColumnName("", "total"), ValueType::kInt64)};
    if (wide_strings) {
      cte_cols.emplace_back(ColumnName("", "fn"), ValueType::kVarChar);
      cte_cols.emplace_back(ColumnName("", "ln"), ValueType::kVarChar);
    }
    const Schema c_sc("ut", std::move(cte_cols));
    memo.SetTableSchemas({{"s1", make_src_schema("s1")},
                          {"s2", make_src_schema("s2")},
                          {"s_a", c_sc},
                          {"s_b", c_sc},
                          {"s_c", c_sc},
                          {"w_a", c_sc},
                          {"w_b", c_sc},
                          {"w_c", c_sc}});
    memo.SetUnfilteredRelationRows({{"s1", scan_rows}, {"s2", scan_rows}});
    memo.SetColumnNdvs({{"s1.k", k_ndv}, {"s2.k", k_ndv}});
    plan_ir::CteMeta meta;
    meta.name = "yt";
    meta.output_schema = c_sc;
    const plan_ir::CteId orig_cid =
        memo.MutableCtes().Register(std::move(meta));

    const auto make_branch = [&](const std::string& rel, const char* tag) {
      NodePtr scan = normalize::MakeLogicalNode(
          LE{.operation = LO::kScan, .table = rel}, {}, {rel});
      std::vector<Expression> gkeys{col(rel, "yr")};
      std::vector<NamedExpression> agg_tl{
          NamedExpression("yr", col(rel, "yr")),
          NamedExpression("__agg0", AggregateExpressionExp(
                                        AggregationType::kSum, col(rel, "v")))};
      std::vector<NamedExpression> proj_tl{
          NamedExpression("k",
                          group_by_yr_only ? col(rel, "yr") : col(rel, "k")),
          NamedExpression("yr", col(rel, "yr")),
          NamedExpression("tag", ConstantValueExp(Value(tag))),
          NamedExpression("total", col("", "__agg0"))};
      if (!group_by_yr_only) {
        gkeys.push_back(col(rel, "k"));
        agg_tl.insert(agg_tl.begin(), NamedExpression("k", col(rel, "k")));
        if (wide_strings) {
          gkeys.push_back(col(rel, "fn"));
          gkeys.push_back(col(rel, "ln"));
          agg_tl.emplace_back("fn", col(rel, "fn"));
          agg_tl.emplace_back("ln", col(rel, "ln"));
          proj_tl.emplace_back("fn", col(rel, "fn"));
          proj_tl.emplace_back("ln", col(rel, "ln"));
        }
      }
      NodePtr agg =
          normalize::MakeUnaryLogicalNode(LE{.operation = LO::kAggregation,
                                             .target_list = std::move(agg_tl),
                                             .grouping_sets = std::move(gkeys)},
                                          std::move(scan));
      return normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection, .target_list = std::move(proj_tl)},
          std::move(agg));
    };
    std::vector<NodePtr> ukids;
    ukids.push_back(make_branch("s1", "s"));
    ukids.push_back(make_branch("s2", "w"));
    NodePtr ua = normalize::MakeLogicalNode(LE{.operation = LO::kUnionAll},
                                            std::move(ukids), {"s1", "s2"});
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "yt", .cte_id = orig_cid},
        std::move(ua));
    const auto make_cons = [&](const std::string& alias, const char* tag,
                               Expression yr_pred, bool pos_total) {
      NodePtr c = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = alias,
                                                .cte_name = "yt",
                                                .cte_id = orig_cid},
                                             {}, {alias});
      Expression f =
          land(eq(col(alias, "tag"), ConstantValueExp(Value(tag))), yr_pred);
      if (pos_total) {
        f = land(std::move(f),
                 cmp(col(alias, "total"), BO::kGreaterThan, i64(0)));
      }
      c->scan_filter = std::move(f);
      return c;
    };
    std::vector<NodePtr> cnodes;
    std::vector<std::string> aliases;
    const auto add_branch_consumers = [&](const std::string& pfx,
                                          const char* tag) {
      const std::string a = pfx + "_a";
      const std::string b = pfx + "_b";
      if (mode == PredMode::kDisjointEq || mode == PredMode::kThreeTwoSame) {
        cnodes.push_back(make_cons(a, tag, eq(col(a, "yr"), i64(1999)), true));
        cnodes.push_back(make_cons(b, tag, eq(col(b, "yr"), i64(2000)), false));
      } else if (mode == PredMode::kOverlapping) {
        cnodes.push_back(make_cons(
            a, tag, cmp(col(a, "yr"), BO::kGreaterThanEquals, i64(1999)),
            true));
        cnodes.push_back(make_cons(
            b, tag, cmp(col(b, "yr"), BO::kLessThanEquals, i64(2000)), false));
      } else {
        cnodes.push_back(make_cons(a, tag, eq(col(a, "yr"), i64(1999)), true));
        cnodes.push_back(make_cons(b, tag, eq(col(b, "yr"), i64(1999)), false));
      }
      aliases.push_back(a);
      aliases.push_back(b);
      if (mode == PredMode::kThreeTwoSame) {
        const std::string c = pfx + "_c";
        cnodes.push_back(make_cons(c, tag, eq(col(c, "yr"), i64(1999)), false));
        aliases.push_back(c);
      }
    };
    add_branch_consumers("s", "s");
    add_branch_consumers("w", "w");
    NodePtr cur = std::move(cnodes[0]);
    std::vector<std::string> cur_rels{aliases[0]};
    for (size_t i = 1; i < cnodes.size(); ++i) {
      cur_rels.push_back(aliases[i]);
      std::sort(cur_rels.begin(), cur_rels.end());
      std::vector<NodePtr> jkids;
      jkids.push_back(std::move(cur));
      jkids.push_back(std::move(cnodes[i]));
      const char* join_col = group_by_yr_only ? "total" : "k";
      cur = normalize::MakeLogicalNode(
          LE{.operation = LO::kJoin,
             .predicate =
                 eq(col(aliases[0], join_col), col(aliases[i], join_col)),
             .join_type = 0},
          std::move(jkids), cur_rels);
    }
    std::vector<NamedExpression> out_tl{
        NamedExpression("k", col(aliases[0], "k"))};
    for (const std::string& a : aliases) {
      out_tl.emplace_back(a + "_tot", col(a, "total"));
    }
    if (wide_strings && !group_by_yr_only) {
      out_tl.emplace_back("fn", col(aliases[1], "fn"));
      out_tl.emplace_back("ln", col(aliases[1], "ln"));
    }
    NodePtr scope = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection, .target_list = std::move(out_tl)},
        std::move(cur));
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(scope));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(LE{.operation = LO::kCteAnchor,
                                              .cte_name = "yt",
                                              .cte_id = orig_cid},
                                           std::move(akids), cur_rels),
        .context_memo = &memo};

    normalize::RboOptions opts;
    opts.cte_registry = &memo.MutableCtes();
    const auto st = normalize::NormalizeLogicalTree(tree, opts);
    EXPECT_TRUE(st.HasValue()) << normalize::VerifyLogicalTree(tree);

    CaseResult out;
    const auto walk = [&](auto&& self,
                          const normalize::LogicalNode* n) -> void {
      if (n == nullptr) {
        return;
      }
      if (n->expr.operation == LO::kCteAnchor) {
        ++out.anchors;
      } else if (n->expr.operation == LO::kCteConsumer) {
        if (n->kids.empty()) {
          ++out.leaf_consumers;
        } else {
          ++out.inlined_consumers;
        }
      }
      for (const auto& k : n->kids) {
        self(self, k.get());
      }
    };
    walk(walk, tree.root.get());
    return out;
  };

  const CaseResult wide_high_ndv =
      run_case(29.0e6, 500000.0, true, false, PredMode::kDisjointEq);
  const CaseResult narrow_high_ndv =
      run_case(1.0e6, 200000.0, false, false, PredMode::kDisjointEq);
  const CaseResult low_ndv_high_red =
      run_case(16.0e6, 1000.0, false, false, PredMode::kDisjointEq);
  const CaseResult yr_only =
      run_case(1.0e6, 500000.0, false, true, PredMode::kDisjointEq);
  const CaseResult overlapping =
      run_case(29.0e6, 500000.0, true, false, PredMode::kOverlapping);
  const CaseResult identical_gk =
      run_case(29.0e6, 500000.0, true, false, PredMode::kIdentical);
  const CaseResult three_two_same =
      run_case(29.0e6, 500000.0, true, false, PredMode::kThreeTwoSame);

  EXPECT_EQ(wide_high_ndv.anchors, 0U);
  EXPECT_EQ(wide_high_ndv.inlined_consumers, 4U);
  EXPECT_EQ(narrow_high_ndv.anchors, 0U);
  EXPECT_EQ(narrow_high_ndv.inlined_consumers, 4U);
  EXPECT_EQ(low_ndv_high_red.anchors, 2U);
  EXPECT_EQ(low_ndv_high_red.leaf_consumers, 4U);
  EXPECT_EQ(yr_only.anchors, 2U);
  EXPECT_EQ(yr_only.leaf_consumers, 4U);
  EXPECT_EQ(overlapping.anchors, 2U);
  EXPECT_EQ(overlapping.leaf_consumers, 4U);
  EXPECT_EQ(identical_gk.anchors, 2U);
  EXPECT_EQ(identical_gk.leaf_consumers, 4U);
  EXPECT_EQ(three_two_same.anchors, 2U);
  EXPECT_EQ(three_two_same.leaf_consumers, 6U);
}

TEST(RboSargPropagationTest, CteUnionAllCollapseKeepsCollatedAndCoercedRows) {
  SargSql sql;
  sql.Exec("CREATE TABLE ci_t (s STRING COLLATE 'und:ci', v INT64);");
  sql.Exec("INSERT INTO ci_t VALUES ('a', 10), ('A', 20);");
  sql.Exec("CREATE TABLE dt (d DOUBLE, v INT64);");
  sql.Exec("INSERT INTO dt VALUES (9007199254740992.0, 10);");
  sql.Exec("ANALYZE ci_t;");
  sql.Exec("ANALYZE dt;");
  const std::string ci_q =
      "WITH c AS (SELECT s, AVG(v) AS avg_v FROM ci_t GROUP BY s) "
      "SELECT avg_v FROM c WHERE s = 'a' UNION ALL "
      "SELECT avg_v FROM c WHERE s = 'A' ORDER BY avg_v";
  const std::string dt_q =
      "WITH c AS (SELECT d, AVG(v) AS avg_v FROM dt GROUP BY d) "
      "SELECT avg_v FROM c WHERE d = 9007199254740992 UNION ALL "
      "SELECT avg_v FROM c WHERE d = 9007199254740993 ORDER BY avg_v";

  const int64_t ci_expected =
      sql.Count(
          "SELECT COUNT(*) FROM (SELECT s FROM ci_t GROUP BY s) g "
          "WHERE s = 'a'") +
      sql.Count(
          "SELECT COUNT(*) FROM (SELECT s FROM ci_t GROUP BY s) g "
          "WHERE s = 'A'");
  const int64_t dt_expected =
      sql.Count("SELECT COUNT(*) FROM dt WHERE d = 9007199254740992") +
      sql.Count("SELECT COUNT(*) FROM dt WHERE d = 9007199254740993");
  const std::vector<Row> ci_rows = sql.Query(ci_q);
  const std::vector<Row> dt_rows = sql.Query(dt_q);

  // und:ci folds 'a' and 'A' into one group that both branches select.
  EXPECT_EQ(ci_expected, 2);
  ASSERT_EQ(static_cast<int64_t>(ci_rows.size()), ci_expected);
  for (const Row& r : ci_rows) {
    EXPECT_DOUBLE_EQ(r.values_[0].value.double_value, 15.0);
  }
  // Each branch keeps exactly the rows the runtime DOUBLE = INT64 comparison
  // selects, so the collapse never merges literals that coerce to one value.
  ASSERT_EQ(static_cast<int64_t>(dt_rows.size()), dt_expected);
  for (const Row& r : dt_rows) {
    EXPECT_DOUBLE_EQ(r.values_[0].value.double_value, 10.0);
  }
}

TEST(RboSargPropagationTest, EquiFilterPropagationChecksCrossedDemandGuards) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;
  const auto col = [](const char* r, const char* c) {
    return ColumnValueExp(ColumnName(r, c));
  };
  const auto run = [&](bool unsafe_guard) {
    cascades::Memo memo;
    memo.SetTableSchemas(
        {{"l", Schema("l", {Column(ColumnName("l", "k"), ValueType::kInt64)})},
         {"r",
          Schema("r", {Column(ColumnName("r", "k"), ValueType::kInt64),
                       Column(ColumnName("r", "x"), ValueType::kInt64)})}});
    NodePtr l = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "l"}, {}, {"l"});
    l->scan_filter = BinaryExpressionExp(
        col("l", "k"), BO::kEquals, ConstantValueExp(Value(int64_t{4242})));
    NodePtr r = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "r"}, {}, {"r"});
    // Rows of `r` reach the guard only while it is demanded; `1 / r.x` may
    // divide by zero on a row the propagated filter would drop.
    const Expression guard =
        unsafe_guard
            ? BinaryExpressionExp(
                  BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                      BO::kDivide, col("r", "x")),
                  BO::kGreaterThan, ConstantValueExp(Value(int64_t{0})))
            : BinaryExpressionExp(col("r", "x"), BO::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{0})));
    NodePtr distinct = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kDistinct, .demand_guard = guard}, std::move(r));
    NodePtr agg = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression("k", col("r", "k"))},
           .grouping_sets = {col("r", "k")}},
        std::move(distinct));
    std::vector<NodePtr> jkids;
    jkids.push_back(std::move(l));
    jkids.push_back(std::move(agg));
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate =
               BinaryExpressionExp(col("l", "k"), BO::kEquals, col("r", "k")),
           .join_type = 0},
        std::move(jkids), {"l", "r"});
    normalize::LogicalTree tree{.root = std::move(join), .context_memo = &memo};

    const auto stats = normalize::NormalizeLogicalTree(tree);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    const normalize::LogicalNode* n =
        tree.root->kids.size() == 2 ? tree.root->kids[1].get() : nullptr;
    while (n != nullptr && n->expr.operation != LO::kScan && !n->kids.empty()) {
      n = n->kids[0].get();
    }
    return n != nullptr && n->scan_filter != nullptr &&
           n->scan_filter->ToString().find("4242") != std::string::npos;
  };

  const bool safe_pushed = run(/*unsafe_guard=*/false);
  const bool unsafe_pushed = run(/*unsafe_guard=*/true);

  EXPECT_TRUE(safe_pushed);
  EXPECT_FALSE(unsafe_pushed);
}

}  // namespace
}  // namespace tinylamb

namespace tinylamb {
namespace {

TEST(RboSargPropagationTest, EquiFilterPropagationChecksCrossedGroupingKeys) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;
  const auto col = [](const char* r, const char* c) {
    return ColumnValueExp(ColumnName(r, c));
  };
  const auto run = [&](bool unsafe_key) {
    cascades::Memo memo;
    memo.SetTableSchemas(
        {{"l", Schema("l", {Column(ColumnName("l", "k"), ValueType::kInt64)})},
         {"r",
          Schema("r", {Column(ColumnName("r", "k"), ValueType::kInt64),
                       Column(ColumnName("r", "x"), ValueType::kInt64)})}});
    NodePtr l = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "l"}, {}, {"l"});
    l->scan_filter = BinaryExpressionExp(
        col("l", "k"), BO::kEquals, ConstantValueExp(Value(int64_t{4242})));
    NodePtr r = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "r"}, {}, {"r"});
    // Every input row evaluates the grouping keys; `1 / r.x` may divide by
    // zero on a row the propagated filter would drop (GROUP BY r.k, 1 / r.v).
    const Expression second_key =
        unsafe_key ? BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                         BO::kDivide, col("r", "x"))
                   : col("r", "x");
    NodePtr agg = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {NamedExpression("k", col("r", "k"))},
           .grouping_sets = {col("r", "k"), second_key}},
        std::move(r));
    std::vector<NodePtr> jkids;
    jkids.push_back(std::move(l));
    jkids.push_back(std::move(agg));
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate =
               BinaryExpressionExp(col("l", "k"), BO::kEquals, col("r", "k")),
           .join_type = 0},
        std::move(jkids), {"l", "r"});
    normalize::LogicalTree tree{.root = std::move(join), .context_memo = &memo};

    const auto stats = normalize::NormalizeLogicalTree(tree);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    const normalize::LogicalNode* n =
        tree.root->kids.size() == 2 ? tree.root->kids[1].get() : nullptr;
    while (n != nullptr && n->expr.operation != LO::kScan && !n->kids.empty()) {
      n = n->kids[0].get();
    }
    return n != nullptr && n->scan_filter != nullptr &&
           n->scan_filter->ToString().find("4242") != std::string::npos;
  };

  const bool safe_pushed = run(/*unsafe_key=*/false);
  const bool unsafe_pushed = run(/*unsafe_key=*/true);

  EXPECT_TRUE(safe_pushed);
  EXPECT_FALSE(unsafe_pushed);
}

}  // namespace
}  // namespace tinylamb

namespace tinylamb {
namespace {

// A may-throw CTE body whose comparison, boolean operator, IN, or CASE mixes
// operand types raises at runtime ("type mismatch", a collation conflict, "AND
// requires BOOL operands", a CASE result coercion), so Step 4 must keep every
// group evaluated; same-typed operands stay pushable.
TEST(RboSargPropagationTest, CteDisjPushChecksOperandTypesInHardThrowGate) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using AT = AggregationType;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;
  const auto run_case = [](Expression expr, bool is_agg) {
    cascades::Memo memo;
    Column ci_col(ColumnName("p", "ci"), ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    Column bin_col(ColumnName("p", "bin"), ValueType::kVarChar);
    bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
    Column flag_col(ColumnName("p", "flag"), ValueType::kInt64);
    flag_col.SetBool(true);
    const Schema p_sc("p", {Column(ColumnName("p", "k"), ValueType::kInt64),
                            Column(ColumnName("p", "i"), ValueType::kInt64),
                            Column(ColumnName("p", "v"), ValueType::kInt64),
                            Column(ColumnName("p", "s"), ValueType::kVarChar),
                            Column(ColumnName("p", "d"), ValueType::kDate),
                            ci_col, bin_col, flag_col});
    const Schema c_sc("c",
                      {Column(ColumnName("", "k"), ValueType::kInt64),
                       Column(ColumnName("", "total"), ValueType::kInt64)});
    memo.SetTableSchemas({{"p", p_sc}, {"c1", c_sc}, {"c2", c_sc}});
    plan_ir::CteMeta meta;
    meta.name = "c";
    meta.may_throw_must_preserve = true;
    meta.output_schema = c_sc;
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));

    NodePtr body = normalize::MakeLogicalNode(
        LE{.operation = LO::kScan, .table = "p"}, {}, {"p"});
    NamedExpression total("total", std::move(expr));
    if (is_agg) {
      body = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kAggregation,
             .target_list = {
                 NamedExpression("k", ColumnValueExp(ColumnName("p", "k"))),
                 NamedExpression("__gw_agg_0", total.expression)},
             .grouping_sets = {ColumnValueExp(ColumnName("p", "k"))}},
          std::move(body));
      total = NamedExpression("total",
                              ColumnValueExp(ColumnName("", "__gw_agg_0")));
    }
    body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("k", ColumnValueExp(ColumnName("p", "k"))),
               std::move(total)}},
        std::move(body));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(body));
    std::vector<NodePtr> jkids;
    for (const auto& [alias, key] :
         {std::pair{"c1", int64_t{1}}, std::pair{"c2", int64_t{2}}}) {
      NodePtr c = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = alias,
                                                .cte_name = "c",
                                                .cte_id = cid},
                                             {}, {alias});
      c->scan_filter =
          BinaryExpressionExp(ColumnValueExp(ColumnName(alias, "k")),
                              BO::kEquals, ConstantValueExp(Value(key)));
      jkids.push_back(std::move(c));
    }
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c1", "total")), BO::kLessThan,
               ColumnValueExp(ColumnName("c2", "total"))),
           .join_type = 0},
        std::move(jkids), {"c1", "c2"});
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(join));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
            std::move(akids), {"c1", "c2"}),
        .context_memo = &memo};

    const auto stats = normalize::NormalizeLogicalTree(tree);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    return (tree.root->rbo_flags & normalize::kRboCteDisjPushed) != 0;
  };
  const auto col = [](const char* name) {
    return ColumnValueExp(ColumnName("p", name));
  };
  const auto mx = [&](const char* name) {
    return AggregateExpressionExp(AT::kMax, col(name));
  };
  const auto str = [](const char* s) { return ConstantValueExp(Value(s)); };

  const bool max_i_eq_s = run_case(
      BinaryExpressionExp(mx("i"), BO::kEquals, mx("s")), /*is_agg=*/true);
  const bool not_max_i =
      run_case(UnaryExpressionExp(mx("i"), UnaryOperation::kNot), true);
  const bool max_i_and_true = run_case(
      BinaryExpressionExp(mx("i"), BO::kAnd, ConstantValueExp(Value(true))),
      true);
  const bool max_ci_eq_bin = run_case(
      BinaryExpressionExp(mx("ci"), BO::kEquals, mx("bin")), /*is_agg=*/true);
  const bool max_i_in_str =
      run_case(InExpressionExp(mx("i"), {str("a"), str("b")}), true);
  const bool case_d_else_s = run_case(
      CaseExpressionExp({{mx("flag"), mx("d")}}, mx("s")), /*is_agg=*/true);
  const bool case_non_bool_when = run_case(
      CaseExpressionExp({{mx("i"), mx("v")}}, mx("i")), /*is_agg=*/true);
  const bool row_i_lt_s =
      run_case(BinaryExpressionExp(col("i"), BO::kLessThan, col("s")), false);
  const bool row_d_eq_s =
      run_case(BinaryExpressionExp(col("d"), BO::kEquals, col("s")), false);
  const bool max_i_eq_v = run_case(
      BinaryExpressionExp(mx("i"), BO::kEquals, mx("v")), /*is_agg=*/true);
  const bool not_max_flag =
      run_case(UnaryExpressionExp(mx("flag"), UnaryOperation::kNot), true);

  for (const bool pushed :
       {max_i_eq_s, not_max_i, max_i_and_true, max_ci_eq_bin, max_i_in_str,
        case_d_else_s, case_non_bool_when, row_i_lt_s, row_d_eq_s}) {
    EXPECT_FALSE(pushed);
  }
  EXPECT_TRUE(max_i_eq_v);
  EXPECT_TRUE(not_max_flag);
}

}  // namespace
}  // namespace tinylamb

namespace tinylamb {
namespace {

// HAVING MAX/MIN compares the HAVING values with TryLess, which raises on
// incomparable values, so an aggregate with a grouped modifier or a partial
// state keeps a may-throw CTE body unfiltered; the plain aggregate pushes.
TEST(RboSargPropagationTest, CteDisjPushRejectsGroupedAggregateModifiers) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using AT = AggregationType;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;
  const auto run_case = [](Expression agg_expr) {
    cascades::Memo memo;
    const Schema p_sc("p", {Column(ColumnName("p", "k"), ValueType::kInt64),
                            Column(ColumnName("p", "i"), ValueType::kInt64),
                            Column(ColumnName("p", "s"), ValueType::kVarChar)});
    const Schema c_sc("c",
                      {Column(ColumnName("", "k"), ValueType::kInt64),
                       Column(ColumnName("", "total"), ValueType::kInt64)});
    memo.SetTableSchemas({{"p", p_sc}, {"c1", c_sc}, {"c2", c_sc}});
    plan_ir::CteMeta meta;
    meta.name = "c";
    meta.may_throw_must_preserve = true;
    meta.output_schema = c_sc;
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));
    NodePtr agg = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .target_list = {
               NamedExpression("k", ColumnValueExp(ColumnName("p", "k"))),
               NamedExpression("__gw_agg_0", std::move(agg_expr))},
           .grouping_sets = {ColumnValueExp(ColumnName("p", "k"))}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "p"}, {},
                                   {"p"}));
    NodePtr body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("k", ColumnValueExp(ColumnName("p", "k"))),
               NamedExpression("total",
                               ColumnValueExp(ColumnName("", "__gw_agg_0")))}},
        std::move(agg));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(body));
    std::vector<NodePtr> jkids;
    for (const auto& [alias, key] :
         {std::pair{"c1", int64_t{1}}, std::pair{"c2", int64_t{2}}}) {
      NodePtr c = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = alias,
                                                .cte_name = "c",
                                                .cte_id = cid},
                                             {}, {alias});
      c->scan_filter =
          BinaryExpressionExp(ColumnValueExp(ColumnName(alias, "k")),
                              BO::kEquals, ConstantValueExp(Value(key)));
      jkids.push_back(std::move(c));
    }
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c1", "total")), BO::kLessThan,
               ColumnValueExp(ColumnName("c2", "total"))),
           .join_type = 0},
        std::move(jkids), {"c1", "c2"});
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(join));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
            std::move(akids), {"c1", "c2"}),
        .context_memo = &memo};

    const auto stats = normalize::NormalizeLogicalTree(tree);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    return (tree.root->rbo_flags & normalize::kRboCteDisjPushed) != 0;
  };
  const auto max_i = [] {
    return std::make_shared<AggregateExpression>(
        AT::kMax, ColumnValueExp(ColumnName("p", "i")));
  };
  auto having = max_i();
  having->SetHaving(AggregateHavingModifier::kMax,
                    ColumnValueExp(ColumnName("p", "s")));
  auto partial = max_i();
  partial->SetPartialMode(PartialAggMode::kPartial);

  const bool plain_pushed = run_case(max_i());
  const bool having_pushed = run_case(having);
  const bool partial_pushed = run_case(partial);

  EXPECT_TRUE(plain_pushed);
  EXPECT_FALSE(having_pushed);
  EXPECT_FALSE(partial_pushed);
}

}  // namespace
}  // namespace tinylamb

namespace tinylamb {
namespace {

// A HAVING filter reads the aggregation's output: `__gw_agg_0 > 0` (as the
// logical builder spells HAVING SUM(d) > 0, on the aggregation or in a
// Selection above it) types the column through its aggregate, so the SUM keeps
// the snapshot proof, while an output typed VARCHAR (including an alias that
// shadows the DOUBLE base column `d`) or a mix of output columns and aggregate
// arguments fails closed.
TEST(RboSargPropagationTest, CteDisjPushTypesHavingOutputColumns) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using AT = AggregationType;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;
  struct Outcome {
    bool pushed{false};
    int notes{0};
  };
  const auto col = [](const char* name) {
    return ColumnValueExp(ColumnName("p", name));
  };
  const auto out = [](const char* name) {
    return ColumnValueExp(ColumnName("", name));
  };
  const auto gt0 = [](Expression e) {
    return BinaryExpressionExp(std::move(e), BO::kGreaterThan,
                               ConstantValueExp(Value(int64_t{0})));
  };
  const auto run_case = [&](std::vector<NamedExpression> aggs,
                            Expression having, bool as_selection) {
    cascades::Memo memo;
    const Schema p_sc("p", {Column(ColumnName("p", "k"), ValueType::kInt64),
                            Column(ColumnName("p", "d"), ValueType::kDouble),
                            Column(ColumnName("p", "s"), ValueType::kVarChar)});
    const Schema c_sc("c",
                      {Column(ColumnName("", "k"), ValueType::kInt64),
                       Column(ColumnName("", "total"), ValueType::kDouble)});
    memo.SetTableSchemas({{"p", p_sc}, {"c1", c_sc}, {"c2", c_sc}});
    plan_ir::CteMeta meta;
    meta.name = "c";
    meta.may_throw_must_preserve = true;
    meta.output_schema = c_sc;
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));

    std::vector<NamedExpression> targets{NamedExpression("k", col("k"))};
    for (NamedExpression& a : aggs) {
      targets.push_back(std::move(a));
    }
    NodePtr body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .predicate =
               as_selection ? std::nullopt : std::optional<Expression>(having),
           .target_list = std::move(targets),
           .grouping_sets = {col("k")}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "p"}, {},
                                   {"p"}));
    if (as_selection) {
      body = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kSelection, .predicate = having},
          std::move(body));
    }
    body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("k", col("k")),
                           NamedExpression("total", out("__gw_agg_0"))}},
        std::move(body));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(body));
    std::vector<NodePtr> jkids;
    for (const auto& [alias, key] :
         {std::pair{"c1", int64_t{1}}, std::pair{"c2", int64_t{2}}}) {
      NodePtr c = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = alias,
                                                .cte_name = "c",
                                                .cte_id = cid},
                                             {}, {alias});
      c->scan_filter =
          BinaryExpressionExp(ColumnValueExp(ColumnName(alias, "k")),
                              BO::kEquals, ConstantValueExp(Value(key)));
      jkids.push_back(std::move(c));
    }
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c1", "total")), BO::kLessThan,
               ColumnValueExp(ColumnName("c2", "total"))),
           .join_type = 0},
        std::move(jkids), {"c1", "c2"});
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(join));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
            std::move(akids), {"c1", "c2"}),
        .context_memo = &memo};
    Outcome res;
    normalize::RboOptions opts;
    opts.snapshot_column_bounds = [](const std::string& rel,
                                     const std::string& column)
        -> std::optional<normalize::SnapshotColumnBounds> {
      if (rel != "p") {
        return std::nullopt;
      }
      normalize::SnapshotColumnBounds sb{.rows = 1000};
      if (column == "k") {
        sb.type = ValueType::kInt64;
        sb.int_lo = 1;
        sb.int_hi = 20;
      } else if (column == "d") {
        sb.type = ValueType::kDouble;
        sb.dbl_lo = 0.0;
        sb.dbl_hi = 10000.0;
      } else if (!column.empty()) {
        return std::nullopt;
      }
      return sb;
    };
    opts.note_snapshot_proof = [&res]() { ++res.notes; };

    const auto stats = normalize::NormalizeLogicalTree(tree, opts);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    res.pushed = (tree.root->rbo_flags & normalize::kRboCteDisjPushed) != 0;
    return res;
  };
  const auto sum_d = [&] {
    std::vector<NamedExpression> aggs;
    aggs.emplace_back("__gw_agg_0", AggregateExpressionExp(AT::kSum, col("d")));
    return aggs;
  };
  const auto max_s_as = [&](const char* alias) {
    std::vector<NamedExpression> aggs;
    aggs.emplace_back("__gw_agg_0", AggregateExpressionExp(AT::kSum, col("d")));
    aggs.emplace_back(alias, AggregateExpressionExp(AT::kMax, col("s")));
    return aggs;
  };

  const Outcome on_agg = run_case(sum_d(), gt0(out("__gw_agg_0")), false);
  const Outcome on_sel = run_case(sum_d(), gt0(out("__gw_agg_0")), true);
  const Outcome agg_arg =
      run_case(sum_d(), gt0(AggregateExpressionExp(AT::kSum, col("d"))), false);
  const Outcome varchar_out = run_case(max_s_as("m"), gt0(out("m")), false);
  const Outcome shadow_out = run_case(max_s_as("d"), gt0(out("d")), true);
  const Outcome mixed =
      run_case(sum_d(),
               BinaryExpressionExp(out("__gw_agg_0"), BO::kGreaterThanEquals,
                                   AggregateExpressionExp(AT::kSum, col("d"))),
               false);

  for (const Outcome& o : {on_agg, on_sel, agg_arg}) {
    EXPECT_TRUE(o.pushed);
    EXPECT_GT(o.notes, 0);
  }
  for (const Outcome& o : {varchar_out, shadow_out, mixed}) {
    EXPECT_FALSE(o.pushed);
  }
}

TEST(RboSargPropagationTest, CteDisjPushIgnoresActiveRewriteSchemaShadowing) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using AT = AggregationType;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;
  struct Outcome {
    bool pushed{false};
    int notes{0};
  };
  const auto col = [](const char* name) {
    return ColumnValueExp(ColumnName("p", name));
  };
  const auto out = [](const char* name) {
    return ColumnValueExp(ColumnName("", name));
  };
  const auto gt0 = [](Expression e) {
    return BinaryExpressionExp(std::move(e), BO::kGreaterThan,
                               ConstantValueExp(Value(int64_t{0})));
  };
  const auto div2 = [](Expression e) {
    return BinaryExpressionExp(std::move(e), BO::kDivide,
                               ConstantValueExp(Value(int64_t{2})));
  };
  const auto cte_only_opts = [](int* notes) {
    normalize::RboOptions opts;
    for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
      if (name != "simplify_setops_unnest_cte") {
        opts.disabled_passes.insert(name);
      }
    }
    if (notes != nullptr) {
      opts.snapshot_column_bounds = [](const std::string& rel,
                                       const std::string& column)
          -> std::optional<normalize::SnapshotColumnBounds> {
        if (rel != "p") {
          return std::nullopt;
        }
        normalize::SnapshotColumnBounds sb{.rows = 1000};
        if (column == "k") {
          sb.type = ValueType::kInt64;
          sb.int_lo = 1;
          sb.int_hi = 20;
        } else if (column == "d") {
          sb.type = ValueType::kDouble;
          sb.dbl_lo = 0.0;
          sb.dbl_hi = 10000.0;
        } else if (!column.empty()) {
          return std::nullopt;
        }
        return sb;
      };
      opts.note_snapshot_proof = [notes]() { ++(*notes); };
    }
    return opts;
  };
  const auto run_agg = [&](std::vector<NamedExpression> aggs, Expression having,
                           bool as_selection) {
    cascades::Memo memo;
    const Schema p_sc(
        "p", {Column(ColumnName("p", "k"), ValueType::kInt64),
              Column(ColumnName("p", "__gw_agg_0"), ValueType::kDouble),
              Column(ColumnName("p", "d"), ValueType::kDouble),
              Column(ColumnName("p", "s"), ValueType::kVarChar)});
    const Schema c_sc("c",
                      {Column(ColumnName("", "k"), ValueType::kInt64),
                       Column(ColumnName("", "total"), ValueType::kInt64)});
    memo.SetTableSchemas({{"p", p_sc}, {"c1", c_sc}, {"c2", c_sc}});
    plan_ir::CteMeta meta;
    meta.name = "c";
    meta.may_throw_must_preserve = true;
    meta.output_schema = c_sc;
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));
    std::vector<NamedExpression> targets{NamedExpression("k", col("k"))};
    for (NamedExpression& a : aggs) {
      targets.push_back(std::move(a));
    }
    NodePtr body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kAggregation,
           .predicate =
               as_selection ? std::nullopt : std::optional<Expression>(having),
           .target_list = std::move(targets),
           .grouping_sets = {col("k")}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "p"}, {},
                                   {"p"}));
    if (as_selection) {
      body = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kSelection, .predicate = having},
          std::move(body));
    }
    body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("k", col("k")),
               NamedExpression("total", ConstantValueExp(Value(int64_t{1})))}},
        std::move(body));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(body));
    std::vector<NodePtr> jkids;
    for (const auto& [alias, key] :
         {std::pair{"c1", int64_t{1}}, std::pair{"c2", int64_t{2}}}) {
      NodePtr c = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = alias,
                                                .cte_name = "c",
                                                .cte_id = cid},
                                             {}, {alias});
      c->scan_filter =
          BinaryExpressionExp(ColumnValueExp(ColumnName(alias, "k")),
                              BO::kEquals, ConstantValueExp(Value(key)));
      jkids.push_back(std::move(c));
    }
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c1", "total")), BO::kEquals,
               ColumnValueExp(ColumnName("c2", "total"))),
           .join_type = 0},
        std::move(jkids), {"c1", "c2"});
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(join));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
            std::move(akids), {"c1", "c2"}),
        .context_memo = &memo};
    Outcome res;
    normalize::RboOptions opts = cte_only_opts(&res.notes);
    const ScopedActiveRewriteSchema guard(&p_sc);

    const auto stats = normalize::NormalizeLogicalTree(tree, opts);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    res.pushed = (tree.root->rbo_flags & normalize::kRboCteDisjPushed) != 0;
    return res;
  };
  const auto run_case_bound = [&](bool shadow) {
    cascades::Memo memo;
    const Schema p_sc("p", {Column(ColumnName("p", "k"), ValueType::kInt64),
                            Column(ColumnName("p", "d"), ValueType::kDouble),
                            Column(ColumnName("p", "s"), ValueType::kVarChar)});
    const Schema c_sc("c",
                      {Column(ColumnName("", "k"), ValueType::kInt64),
                       Column(ColumnName("", "total"), ValueType::kInt64)});
    memo.SetTableSchemas({{"p", p_sc}, {"c1", c_sc}, {"c2", c_sc}});
    plan_ir::CteMeta meta;
    meta.name = "c";
    meta.may_throw_must_preserve = true;
    meta.output_schema = c_sc;
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));
    NodePtr inner = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("k", col("k")),
                           NamedExpression("d", col(shadow ? "s" : "d"))}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "p"}, {},
                                   {"p"}));
    Expression case_expr = CaseExpressionExp(
        {{gt0(out("d")), ConstantValueExp(Value(int64_t{1}))}},
        ConstantValueExp(Value(int64_t{2})));
    NodePtr body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("k", col("k")),
                           NamedExpression("total", BinaryExpressionExp(
                                                        std::move(case_expr),
                                                        BO::kAdd, out("k")))}},
        std::move(inner));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(body));
    std::vector<NodePtr> jkids;
    for (const auto& [alias, key] :
         {std::pair{"c1", int64_t{1}}, std::pair{"c2", int64_t{2}}}) {
      NodePtr c = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = alias,
                                                .cte_name = "c",
                                                .cte_id = cid},
                                             {}, {alias});
      c->scan_filter =
          BinaryExpressionExp(ColumnValueExp(ColumnName(alias, "k")),
                              BO::kEquals, ConstantValueExp(Value(key)));
      jkids.push_back(std::move(c));
    }
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c1", "total")), BO::kEquals,
               ColumnValueExp(ColumnName("c2", "total"))),
           .join_type = 0},
        std::move(jkids), {"c1", "c2"});
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(join));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
            std::move(akids), {"c1", "c2"}),
        .context_memo = &memo};
    int notes = 0;
    normalize::RboOptions opts = cte_only_opts(&notes);
    const ScopedActiveRewriteSchema guard(&p_sc);

    const auto stats = normalize::NormalizeLogicalTree(tree, opts);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    return (tree.root->rbo_flags & normalize::kRboCteDisjPushed) != 0;
  };
  const auto run_prune = [&](bool shadow) -> size_t {
    cascades::Memo memo;
    const Schema p_sc("p", {Column(ColumnName("p", "k"), ValueType::kInt64),
                            Column(ColumnName("p", "d"), ValueType::kInt64),
                            Column(ColumnName("p", "s"), ValueType::kVarChar)});
    const Schema c_sc("c",
                      {Column(ColumnName("", "k"), ValueType::kInt64),
                       Column(ColumnName("", "total"), ValueType::kInt64),
                       Column(ColumnName("", "dead"), ValueType::kDouble)});
    memo.SetTableSchemas({{"p", p_sc}, {"c1", c_sc}, {"c2", c_sc}});
    plan_ir::CteMeta meta;
    meta.name = "c";
    meta.may_throw_must_preserve = true;
    meta.output_schema = c_sc;
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));
    NodePtr inner = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("k", col("k")),
                           NamedExpression("d", col("s"))}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "p"}, {},
                                   {"p"}));
    NodePtr body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("k", col("k")),
               NamedExpression("total", ConstantValueExp(Value(int64_t{1}))),
               NamedExpression("dead", div2(shadow ? out("d") : col("d")))}},
        std::move(inner));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(body));
    std::vector<NodePtr> jkids;
    for (const auto& [alias, key] :
         {std::pair{"c1", int64_t{1}}, std::pair{"c2", int64_t{2}}}) {
      NodePtr c = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = alias,
                                                .cte_name = "c",
                                                .cte_id = cid},
                                             {}, {alias});
      c->scan_filter =
          BinaryExpressionExp(ColumnValueExp(ColumnName(alias, "k")),
                              BO::kEquals, ConstantValueExp(Value(key)));
      jkids.push_back(std::move(c));
    }
    NodePtr root_proj = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {
               NamedExpression("k", ColumnValueExp(ColumnName("c1", "k")))}},
        normalize::MakeLogicalNode(
            LE{.operation = LO::kJoin,
               .predicate = BinaryExpressionExp(
                   ColumnValueExp(ColumnName("c1", "total")), BO::kEquals,
                   ColumnValueExp(ColumnName("c2", "total"))),
               .join_type = 0},
            std::move(jkids), {"c1", "c2"}));
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(root_proj));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
            std::move(akids), {"c1", "c2"}),
        .context_memo = &memo};
    normalize::RboOptions opts = cte_only_opts(nullptr);
    const ScopedActiveRewriteSchema guard(&p_sc);

    const auto stats = normalize::NormalizeLogicalTree(tree, opts);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    const normalize::LogicalNode* p = tree.root->kids[0]->kids[0].get();
    while (p != nullptr && p->expr.operation == LO::kSelection &&
           !p->kids.empty()) {
      p = p->kids[0].get();
    }
    return p != nullptr ? p->expr.target_list.size() : 0;
  };
  const auto max_s_as = [&](const char* alias) {
    return std::vector<NamedExpression>{
        NamedExpression(alias, AggregateExpressionExp(AT::kMax, col("s")))};
  };
  const auto sum_d_as = [&](const char* alias) {
    return std::vector<NamedExpression>{
        NamedExpression(alias, AggregateExpressionExp(AT::kSum, col("d")))};
  };
  const Expression count_star =
      AggregateExpressionExp(AT::kCount, ColumnValueExp(ColumnName("", "*")));

  const Outcome gw_on_agg =
      run_agg(max_s_as("__gw_agg_0"), gt0(out("__gw_agg_0")), false);
  const Outcome gw_on_sel =
      run_agg(max_s_as("__gw_agg_0"), gt0(out("__gw_agg_0")), true);
  const Outcome shadow_out = run_agg(max_s_as("d"), gt0(out("d")), true);
  const Outcome mixed = run_agg(
      max_s_as("d"),
      BinaryExpressionExp(gt0(out("d")), BO::kAnd, gt0(count_star)), false);
  const Outcome sum_ok =
      run_agg(sum_d_as("__gw_agg_0"), gt0(out("__gw_agg_0")), false);
  const Outcome qual_ok = run_agg(max_s_as("m"), gt0(col("__gw_agg_0")), false);
  const bool case_shadow = run_case_bound(/*shadow=*/true);
  const bool case_ok = run_case_bound(/*shadow=*/false);
  const size_t prune_shadow = run_prune(/*shadow=*/true);
  const size_t prune_ok = run_prune(/*shadow=*/false);

  SargSql sql;
  sql.Exec("CREATE TABLE p (k INT64, __gw_agg_0 DOUBLE, s STRING);");
  sql.Exec(
      "INSERT INTO p VALUES (1, 1.0, NULL), (2, 2.0, NULL), "
      "(3, 3.0, 'boom');");
  const auto live = sql.TryQuery(
      "WITH c AS ("
      "  SELECT k, MAX(s) AS m, COUNT(*) AS cnt "
      "  FROM p GROUP BY k HAVING MAX(s) > 0"
      ") "
      "SELECT c1.k, c2.k FROM c AS c1 JOIN c AS c2 ON c1.cnt = c2.cnt "
      "WHERE c1.k = 1 AND c2.k = 2;");

  EXPECT_FALSE(gw_on_agg.pushed);
  EXPECT_FALSE(gw_on_sel.pushed);
  EXPECT_FALSE(shadow_out.pushed);
  EXPECT_FALSE(mixed.pushed);
  EXPECT_TRUE(sum_ok.pushed);
  EXPECT_GT(sum_ok.notes, 0);
  EXPECT_TRUE(qual_ok.pushed);
  EXPECT_FALSE(case_shadow);
  EXPECT_TRUE(case_ok);
  EXPECT_EQ(prune_shadow, 3U);
  EXPECT_EQ(prune_ok, 2U);
  EXPECT_FALSE(live.HasValue());
}

TEST(RboSargPropagationTest, CteDisjPushRejectsShadowedScopedColumns) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using AT = AggregationType;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;
  const auto col = [](const char* name) {
    return ColumnValueExp(ColumnName("p", name));
  };
  const auto out = [](const char* name) {
    return ColumnValueExp(ColumnName("", name));
  };
  const auto one = [] { return ConstantValueExp(Value(int64_t{1})); };
  const auto str = [](const char* s) { return ConstantValueExp(Value(s)); };
  const auto gt0 = [](Expression e) {
    return BinaryExpressionExp(std::move(e), BO::kGreaterThan,
                               ConstantValueExp(Value(int64_t{0})));
  };
  const auto count_k = [&] {
    return AggregateExpressionExp(AT::kCount, col("k"));
  };
  const auto make_scan = [] {
    return normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "p"},
                                      {}, {"p"});
  };
  const auto run_case = [&](NodePtr scoped, const char* probe_name,
                            bool on_having = false) {
    cascades::Memo memo;
    const Schema p_sc("p", {Column(ColumnName("p", "k"), ValueType::kInt64),
                            Column(ColumnName("p", "s"), ValueType::kVarChar)});
    const Schema c_sc("c",
                      {Column(ColumnName("", "k"), ValueType::kInt64),
                       Column(ColumnName("", "total"), ValueType::kInt64)});
    memo.SetTableSchemas({{"p", p_sc}, {"c1", c_sc}, {"c2", c_sc}});
    plan_ir::CteMeta meta;
    meta.name = "c";
    meta.may_throw_must_preserve = true;
    meta.output_schema = c_sc;
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));
    Expression pred = gt0(out(probe_name));
    NodePtr body;
    if (on_having) {
      scoped->expr.predicate = std::move(pred);
      body = std::move(scoped);
    } else {
      body = normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kSelection, .predicate = std::move(pred)},
          std::move(scoped));
    }
    body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("k", col("k")),
                           NamedExpression("total", one())}},
        std::move(body));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(body));
    std::vector<NodePtr> jkids;
    for (const auto& [alias, key] :
         {std::pair{"c1", int64_t{1}}, std::pair{"c2", int64_t{2}}}) {
      NodePtr c = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = alias,
                                                .cte_name = "c",
                                                .cte_id = cid},
                                             {}, {alias});
      c->scan_filter =
          BinaryExpressionExp(ColumnValueExp(ColumnName(alias, "k")),
                              BO::kEquals, ConstantValueExp(Value(key)));
      jkids.push_back(std::move(c));
    }
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c1", "total")), BO::kEquals,
               ColumnValueExp(ColumnName("c2", "total"))),
           .join_type = 0},
        std::move(jkids), {"c1", "c2"});
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(join));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
            std::move(akids), {"c1", "c2"}),
        .context_memo = &memo};
    normalize::RboOptions opts;
    for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
      if (name != "simplify_setops_unnest_cte") {
        opts.disabled_passes.insert(name);
      }
    }

    const auto stats = normalize::NormalizeLogicalTree(tree, opts);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    return (tree.root->rbo_flags & normalize::kRboCteDisjPushed) != 0;
  };
  const auto proj = [&](std::vector<NamedExpression> tl,
                        NodePtr child = nullptr) {
    return normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection, .target_list = std::move(tl)},
        child ? std::move(child) : make_scan());
  };
  const auto agg =
      [&](std::vector<NamedExpression> tl, std::vector<Expression> gsets,
          std::vector<Expression> pby = {}, NodePtr child = nullptr) {
        return normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kAggregation,
               .target_list = std::move(tl),
               .partition_by = std::move(pby),
               .grouping_sets = std::move(gsets)},
            child ? std::move(child) : make_scan());
      };

  const bool unnamed_shadow = run_case(
      proj({NamedExpression("", col("s")), NamedExpression("s", one())}), "s");
  const bool unnamed_safe =
      run_case(proj({NamedExpression("", col("k"))}), "k");
  const bool dollar_col_shadow = run_case(
      proj({NamedExpression("", str("boom")), NamedExpression("$col0", one())}),
      "$col0");
  const bool dollar_col_ci = run_case(
      proj({NamedExpression("", str("boom")), NamedExpression("$col0", one())}),
      "$COL0");
  const bool partition_by_shadow =
      run_case(agg({NamedExpression("s", count_k())}, {}, {col("s")}), "s",
               /*on_having=*/true);
  const bool wildcard_target = run_case(
      proj({NamedExpression("", col("*")), NamedExpression("s", one())}), "s");
  const bool null_target = run_case(
      proj({NamedExpression("x", Expression{}), NamedExpression("s", one())}),
      "s");
  const bool non_col_gkey =
      run_case(agg({NamedExpression("group_key_0", count_k())},
                   {FunctionCallExp("lower", {col("s")})}),
               "group_key_0", /*on_having=*/true);
  const bool non_col_gkey_ci =
      run_case(agg({NamedExpression("group_key_0", count_k())},
                   {FunctionCallExp("lower", {col("s")})}),
               "GROUP_KEY_0", /*on_having=*/true);
  const bool non_col_gkey_other =
      run_case(agg({NamedExpression("group_key_1", count_k())},
                   {FunctionCallExp("lower", {col("s")})}),
               "group_key_1", /*on_having=*/true);
  const bool tostring_collision =
      run_case(agg({NamedExpression("1", one())}, {out("1")}, {},
                   proj({NamedExpression("k", col("k")),
                         NamedExpression("1", col("s"))})),
               "1");
  const bool dup_bare_ci = run_case(
      proj({NamedExpression("s", col("s")), NamedExpression("S", one())}), "s");
  const bool dup_bare_diff_col = run_case(
      proj({NamedExpression("s", col("s")), NamedExpression("s", col("k"))}),
      "s");
  const bool dotted_alias_shadow = run_case(
      proj({NamedExpression("p.s", col("s")), NamedExpression("s", one())}),
      "s");
  const bool agg_unnamed_no_gkey =
      run_case(agg({NamedExpression("", col("k"))}, {}), "k");
  const bool agg_qual_vs_bare = run_case(
      agg({NamedExpression("k", out("k")), NamedExpression("c", count_k())},
          {col("k")}),
      "k");
  const bool agg_passthrough_ok = run_case(
      agg({NamedExpression("k", col("k")), NamedExpression("c", count_k())},
          {col("k")}),
      "k");
  const bool agg_partition_by_ok = run_case(
      agg({NamedExpression("k", col("k")), NamedExpression("c", count_k())}, {},
          {col("k")}),
      "k");

  for (const bool pushed :
       {unnamed_shadow, dollar_col_shadow, dollar_col_ci, partition_by_shadow,
        wildcard_target, null_target, non_col_gkey, non_col_gkey_ci,
        tostring_collision, dup_bare_ci, dup_bare_diff_col, dotted_alias_shadow,
        agg_unnamed_no_gkey, agg_qual_vs_bare}) {
    EXPECT_FALSE(pushed);
  }
  EXPECT_TRUE(unnamed_safe);
  EXPECT_TRUE(non_col_gkey_other);
  EXPECT_TRUE(agg_passthrough_ok);
  EXPECT_TRUE(agg_partition_by_ok);
}

TEST(RboSargPropagationTest,
     EquiFilterPropagationGuardsSemiJoinAndCurSShadowing) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using AT = AggregationType;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;
  const auto col = [](const char* r, const char* c) {
    return ColumnValueExp(ColumnName(r, c));
  };
  const auto out = [](const char* c) {
    return ColumnValueExp(ColumnName("", c));
  };
  const auto div = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kDivide, std::move(b));
  };
  const auto gt0 = [](Expression e) {
    return BinaryExpressionExp(std::move(e), BO::kGreaterThan,
                               ConstantValueExp(Value(int64_t{0})));
  };
  const auto i64 = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const Schema l_sc("l", {Column(ColumnName("l", "k"), ValueType::kInt64)});
  const Schema r_sc("r", {Column(ColumnName("r", "k"), ValueType::kInt64),
                          Column(ColumnName("r", "x"), ValueType::kInt64),
                          Column(ColumnName("r", "s"), ValueType::kVarChar)});
  const Schema s_sc("s", {Column(ColumnName("s", "id"), ValueType::kInt64),
                          Column(ColumnName("s", "sv"), ValueType::kVarChar)});
  const Schema search_sc = r_sc + s_sc;
  const auto make_scan = [](const char* rel) {
    return normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = rel},
                                      {}, {rel});
  };
  const auto make_shadow_proj = [&] {
    return normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("k", col("r", "k")),
                           NamedExpression("x", col("r", "s"))}},
        make_scan("r"));
  };
  const auto run_tree = [&](LO join_op, NodePtr rhs, Expression rhs_key,
                            std::vector<std::string> join_rels) {
    cascades::Memo memo;
    memo.SetTableSchemas({{"l", l_sc}, {"r", r_sc}, {"s", s_sc}});
    NodePtr l = make_scan("l");
    l->scan_filter = BinaryExpressionExp(col("l", "k"), BO::kEquals, i64(4242));
    std::vector<NodePtr> jkids;
    jkids.push_back(std::move(l));
    jkids.push_back(std::move(rhs));
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = join_op,
           .predicate = BinaryExpressionExp(col("l", "k"), BO::kEquals,
                                            std::move(rhs_key)),
           .join_type = 0},
        std::move(jkids), std::move(join_rels));
    normalize::LogicalTree tree{.root = std::move(join), .context_memo = &memo};
    normalize::RboOptions opts;
    for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
      if (name != "tree_equivalence_propagate") {
        opts.disabled_passes.insert(name);
      }
    }
    const ScopedActiveRewriteSchema guard(&search_sc);

    const auto stats = normalize::NormalizeLogicalTree(tree, opts);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    const normalize::LogicalNode* n =
        tree.root->kids.size() == 2 ? tree.root->kids[1].get() : nullptr;
    while (n != nullptr && n->expr.operation != LO::kScan && !n->kids.empty()) {
      n = n->kids[0].get();
    }
    return n != nullptr && n->scan_filter != nullptr &&
           n->scan_filter->ToString().find("4242") != std::string::npos;
  };
  const auto run_sibling = [&](bool shadow) {
    NodePtr s_proj = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("id", col("s", "id")),
                           NamedExpression("x", col("s", "sv"))}},
        make_scan("s"));
    NodePtr s_sel = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = gt0(div(shadow ? out("x") : col("s", "id"), i64(2)))},
        std::move(s_proj));
    std::vector<NodePtr> rkids;
    rkids.push_back(make_scan("r"));
    rkids.push_back(std::move(s_sel));
    NodePtr rhs = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate =
               BinaryExpressionExp(col("r", "k"), BO::kEquals, col("s", "id")),
           .join_type = 0},
        std::move(rkids), {"r", "s"});
    return run_tree(LO::kSemiJoin, std::move(rhs), col("r", "k"),
                    {"l", "r", "s"});
  };

  const bool semi_unsafe_gkey = run_tree(
      LO::kSemiJoin,
      normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kAggregation,
             .target_list = {NamedExpression("k", col("r", "k"))},
             .grouping_sets = {col("r", "k"), div(i64(1), col("r", "x"))}},
          make_scan("r")),
      col("r", "k"), {"l", "r"});
  const bool semi_safe_gkey = run_tree(
      LO::kSemiJoin,
      normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kAggregation,
             .target_list = {NamedExpression("k", col("r", "k"))},
             .grouping_sets = {col("r", "k"), div(col("r", "x"), i64(2))}},
          make_scan("r")),
      col("r", "k"), {"l", "r"});
  const bool join_shadow_gkey =
      run_tree(LO::kJoin,
               normalize::MakeUnaryLogicalNode(
                   LE{.operation = LO::kAggregation,
                      .target_list = {NamedExpression("k", out("k"))},
                      .grouping_sets = {out("k"), div(out("x"), i64(2))}},
                   make_shadow_proj()),
               out("k"), {"l", "r"});
  const bool semi_shadow_gkey =
      run_tree(LO::kSemiJoin,
               normalize::MakeUnaryLogicalNode(
                   LE{.operation = LO::kAggregation,
                      .target_list = {NamedExpression("k", out("k"))},
                      .grouping_sets = {out("k"), div(out("x"), i64(2))}},
                   make_shadow_proj()),
               out("k"), {"l", "r"});
  const bool join_shadow_having =
      run_tree(LO::kJoin,
               normalize::MakeUnaryLogicalNode(
                   LE{.operation = LO::kAggregation,
                      .predicate = gt0(div(out("x"), i64(2))),
                      .target_list = {NamedExpression("k", out("k"))},
                      .grouping_sets = {out("k")}},
                   make_shadow_proj()),
               out("k"), {"l", "r"});
  const bool join_shadow_sel =
      run_tree(LO::kJoin,
               normalize::MakeUnaryLogicalNode(
                   LE{.operation = LO::kSelection,
                      .predicate = gt0(div(out("x"), i64(2)))},
                   make_shadow_proj()),
               out("k"), {"l", "r"});
  const bool join_shadow_proj = run_tree(
      LO::kJoin,
      normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kProjection,
             .target_list = {NamedExpression("k", out("k")),
                             NamedExpression("y", div(out("x"), i64(2)))}},
          make_shadow_proj()),
      out("k"), {"l", "r"});
  const bool join_shadow_agg_target = run_tree(
      LO::kJoin,
      normalize::MakeUnaryLogicalNode(
          LE{.operation = LO::kAggregation,
             .target_list = {
                 NamedExpression("k", out("k")),
                 NamedExpression("c", AggregateExpressionExp(
                                          AT::kCount, div(out("x"), i64(2))))},
             .grouping_sets = {out("k")}},
          make_shadow_proj()),
      out("k"), {"l", "r"});
  const bool sibling_shadow = run_sibling(/*shadow=*/true);
  const bool sibling_safe = run_sibling(/*shadow=*/false);
  const bool semi_qual_over_proj_ok =
      run_tree(LO::kSemiJoin,
               normalize::MakeUnaryLogicalNode(
                   LE{.operation = LO::kAggregation,
                      .target_list = {NamedExpression("k", out("k"))},
                      .grouping_sets = {out("k"), div(col("r", "x"), i64(2))}},
                   normalize::MakeUnaryLogicalNode(
                       LE{.operation = LO::kProjection,
                          .target_list = {NamedExpression("k", col("r", "k")),
                                          NamedExpression("x", col("r", "x"))}},
                       make_scan("r"))),
               out("k"), {"l", "r"});

  SargSql sql;
  sql.Exec("CREATE TABLE l (k INT64);");
  sql.Exec("CREATE TABLE r (k INT64, v INT64);");
  sql.Exec("INSERT INTO l VALUES (99);");
  sql.Exec("INSERT INTO r VALUES (2, 0);");
  const auto live = sql.TryQuery(
      "SELECT l.k FROM l WHERE l.k = 99 AND "
      "l.k IN (SELECT r.k FROM r GROUP BY r.k, 1 / r.v);");

  for (const bool pushed :
       {semi_unsafe_gkey, join_shadow_gkey, semi_shadow_gkey,
        join_shadow_having, join_shadow_sel, join_shadow_proj,
        join_shadow_agg_target, sibling_shadow}) {
    EXPECT_FALSE(pushed);
  }
  EXPECT_TRUE(semi_safe_gkey);
  EXPECT_TRUE(sibling_safe);
  EXPECT_TRUE(semi_qual_over_proj_ok);
  EXPECT_FALSE(live.HasValue());
}

TEST(RboSargPropagationTest, CteDisjPushAlignsAggregateAndDistinctScopeGuards) {
  using LO = cascades::LogicalOperator;
  using LE = cascades::LogicalExpression;
  using BO = BinaryOperation;
  using AT = AggregationType;
  using NodePtr = std::unique_ptr<normalize::LogicalNode>;
  const auto col = [](const char* name) {
    return ColumnValueExp(ColumnName("p", name));
  };
  const auto out = [](const char* name) {
    return ColumnValueExp(ColumnName("", name));
  };
  const auto one = [] { return ConstantValueExp(Value(int64_t{1})); };
  const auto gt0 = [](Expression e) {
    return BinaryExpressionExp(std::move(e), BO::kGreaterThan,
                               ConstantValueExp(Value(int64_t{0})));
  };
  const auto run_body = [&](NodePtr inner) {
    cascades::Memo memo;
    const Schema p_sc("p", {Column(ColumnName("p", "k"), ValueType::kInt64),
                            Column(ColumnName("p", "s"), ValueType::kVarChar)});
    const Schema c_sc("c",
                      {Column(ColumnName("", "k"), ValueType::kInt64),
                       Column(ColumnName("", "total"), ValueType::kInt64)});
    memo.SetTableSchemas({{"p", p_sc}, {"c1", c_sc}, {"c2", c_sc}});
    plan_ir::CteMeta meta;
    meta.name = "c";
    meta.may_throw_must_preserve = true;
    meta.output_schema = c_sc;
    const plan_ir::CteId cid = memo.MutableCtes().Register(std::move(meta));
    NodePtr body = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("k", col("k")),
                           NamedExpression("total", one())}},
        std::move(inner));
    NodePtr prod = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kCteProducer, .cte_name = "c", .cte_id = cid},
        std::move(body));
    std::vector<NodePtr> jkids;
    for (const auto& [alias, key] :
         {std::pair{"c1", int64_t{1}}, std::pair{"c2", int64_t{2}}}) {
      NodePtr c = normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                                .table = alias,
                                                .cte_name = "c",
                                                .cte_id = cid},
                                             {}, {alias});
      c->scan_filter =
          BinaryExpressionExp(ColumnValueExp(ColumnName(alias, "k")),
                              BO::kEquals, ConstantValueExp(Value(key)));
      jkids.push_back(std::move(c));
    }
    NodePtr join = normalize::MakeLogicalNode(
        LE{.operation = LO::kJoin,
           .predicate = BinaryExpressionExp(
               ColumnValueExp(ColumnName("c1", "total")), BO::kEquals,
               ColumnValueExp(ColumnName("c2", "total"))),
           .join_type = 0},
        std::move(jkids), {"c1", "c2"});
    std::vector<NodePtr> akids;
    akids.push_back(std::move(prod));
    akids.push_back(std::move(join));
    normalize::LogicalTree tree{
        .root = normalize::MakeLogicalNode(
            LE{.operation = LO::kCteAnchor, .cte_name = "c", .cte_id = cid},
            std::move(akids), {"c1", "c2"}),
        .context_memo = &memo};
    normalize::RboOptions opts;
    for (const std::string& name : normalize::DefaultLogicalRboPassNames()) {
      if (name != "simplify_setops_unnest_cte") {
        opts.disabled_passes.insert(name);
      }
    }

    const auto stats = normalize::NormalizeLogicalTree(tree, opts);

    EXPECT_TRUE(stats.HasValue()) << normalize::VerifyLogicalTree(tree);
    return (tree.root->rbo_flags & normalize::kRboCteDisjPushed) != 0;
  };
  const auto make_agg = [&](Expression agg_expr, bool direct_having = false) {
    Expression pred = direct_having ? gt0(agg_expr) : gt0(out("cnt"));
    return normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = std::move(pred)},
        normalize::MakeUnaryLogicalNode(
            LE{.operation = LO::kAggregation,
               .target_list = {NamedExpression("k", col("k")),
                               NamedExpression("cnt", std::move(agg_expr))},
               .grouping_sets = {col("k")}},
            normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "p"},
                                       {}, {"p"})));
  };
  const auto make_distinct_case = [&](std::vector<NamedExpression> tl,
                                      bool sample_barrier, bool with_derived,
                                      Schema out_sc = {}) {
    NodePtr base = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("k", col("k")),
                           NamedExpression("s", one())}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "p"}, {},
                                   {"p"}));
    LE dist_le{.operation = LO::kDistinct,
               .target_list = std::move(tl),
               .output_schema = std::move(out_sc)};
    if (with_derived) {
      dist_le.derived_plan = std::make_shared<EmptyPlan>(Schema{});
    }
    NodePtr dist =
        normalize::MakeUnaryLogicalNode(std::move(dist_le), std::move(base));
    dist->sample_barrier = sample_barrier;
    return normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = gt0(out("s"))},
        std::move(dist));
  };
  const auto make_sel_case = [&](bool sample_barrier, Schema out_sc = {}) {
    NodePtr base = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kProjection,
           .target_list = {NamedExpression("k", col("k")),
                           NamedExpression("s", one())}},
        normalize::MakeLogicalNode(LE{.operation = LO::kScan, .table = "p"}, {},
                                   {"p"}));
    NodePtr mid = normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection,
           .predicate = BinaryExpressionExp(col("k"), BO::kEquals, one()),
           .output_schema = std::move(out_sc)},
        std::move(base));
    mid->sample_barrier = sample_barrier;
    return normalize::MakeUnaryLogicalNode(
        LE{.operation = LO::kSelection, .predicate = gt0(out("s"))},
        std::move(mid));
  };
  auto count_having_cond =
      std::make_shared<AggregateExpression>(AT::kCount, Expression{});
  count_having_cond->SetHaving(AggregateHavingModifier::kNone, col("s"));
  auto count_distinct_star =
      std::make_shared<AggregateExpression>(AT::kCount, Expression{}, true);
  auto count_distinct_col =
      std::make_shared<AggregateExpression>(AT::kCount, col("k"), true);
  const Schema dummy_sc("d", {Column("k", ValueType::kInt64)});

  const bool count_null_alias_ok =
      run_body(make_agg(AggregateExpressionExp(AT::kCount, Expression{})));
  const bool count_null_direct_ok =
      run_body(make_agg(AggregateExpressionExp(AT::kCount, Expression{}),
                        /*direct_having=*/true));
  const bool count_star_ok = run_body(make_agg(
      AggregateExpressionExp(AT::kCount, ColumnValueExp(ColumnName("", "*")))));
  const bool count_distinct_col_ok = run_body(make_agg(count_distinct_col));
  const bool count_having_rejected = run_body(make_agg(count_having_cond));
  const bool count_distinct_star_rejected =
      run_body(make_agg(count_distinct_star));
  const bool count_qual_star_rejected =
      run_body(make_agg(AggregateExpressionExp(
          AT::kCount, ColumnValueExp(ColumnName("p", "*")))));
  const bool countif_null_rejected =
      run_body(make_agg(AggregateExpressionExp(AT::kCountIf, Expression{})));
  const bool any_value_null_rejected =
      run_body(make_agg(AggregateExpressionExp(AT::kAnyValue, Expression{})));
  const bool dist_plain_ok = run_body(make_distinct_case({}, false, false));
  const bool dist_target_list_rejected = run_body(
      make_distinct_case({NamedExpression("k", col("k"))}, false, false));
  const bool dist_sample_rejected =
      run_body(make_distinct_case({}, true, false));
  const bool dist_derived_rejected =
      run_body(make_distinct_case({}, false, true));
  const bool dist_schema_rejected =
      run_body(make_distinct_case({}, false, false, dummy_sc));
  const bool sel_plain_ok = run_body(make_sel_case(false));
  const bool sel_sample_rejected = run_body(make_sel_case(true));
  const bool sel_schema_rejected = run_body(make_sel_case(false, dummy_sc));

  EXPECT_TRUE(count_null_alias_ok);
  EXPECT_TRUE(count_null_direct_ok);
  EXPECT_TRUE(count_star_ok);
  EXPECT_TRUE(count_distinct_col_ok);
  EXPECT_TRUE(dist_plain_ok);
  EXPECT_TRUE(sel_plain_ok);
  for (const bool pushed :
       {count_having_rejected, count_distinct_star_rejected,
        count_qual_star_rejected, countif_null_rejected,
        any_value_null_rejected, dist_target_list_rejected,
        dist_sample_rejected, dist_derived_rejected, dist_schema_rejected,
        sel_sample_rejected, sel_schema_rejected}) {
    EXPECT_FALSE(pushed);
  }
}

}  // namespace
}  // namespace tinylamb
