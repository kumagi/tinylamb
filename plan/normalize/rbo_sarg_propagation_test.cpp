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
#include "query/sql_engine.hpp"
#include "type/row.hpp"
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

}  // namespace
}  // namespace tinylamb
