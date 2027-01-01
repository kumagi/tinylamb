/**
 * Rule D: shared-CTE disjunctive restriction pushdown for GROUP BY bodies.
 *
 * The pushed WHERE is evaluated before GROUP BY, so only restrictions whose
 * columns are grouping keys may be pushed.  Aggregate outputs must keep the
 * body unfiltered.
 *
 * Lean proof: lean/TinylambOpt/Optimizer/RollupAndJoinFilterRewrites.lean
 *   (shared_cte_disjunct_pushdown_sound, cte_volatile_inline_unsound)
 */

#include "query/query_test.hpp"

namespace tinylamb {

TEST_F(QueryTest, SharedGroupedCteTakesGroupingKeyRestriction) {
  TransactionContext ctx = db_->BeginContext();
  RunSql(ctx, *db_, "CREATE TABLE gd_t (k INT64, v INT64);");
  RunSql(ctx, *db_,
         "INSERT INTO gd_t VALUES (1, 10), (1, 20), (2, 30), (3, 40);");
  RunSql(ctx, *db_, "ANALYZE gd_t;");

  SqlEngine engine(*db_);
  const std::string sql =
      "WITH c AS (SELECT k, SUM(v) AS total FROM gd_t GROUP BY k) "
      "SELECT x.total, y.total FROM c x JOIN c y ON x.k = y.k "
      "WHERE x.k = 1 AND y.k = 1;";
  StatusOr<Executor> prepared = engine.Prepare(ctx, sql);
  ASSERT_EQ(prepared.GetStatus(), Status::kSuccess) << sql << "\n"
                                                    << engine.LastError();
  std::vector<Row> rows;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(row);
  }
  EXPECT_EQ(engine.LastCteRestrictionPushdowns(), 1U);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0], Row({Value(30), Value(30)}));
  EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
}

TEST_F(QueryTest, SharedGroupedCteRefusesAggregateOutputRestriction) {
  TransactionContext ctx = db_->BeginContext();
  RunSql(ctx, *db_, "CREATE TABLE gd_t (k INT64, v INT64);");
  RunSql(ctx, *db_,
         "INSERT INTO gd_t VALUES (1, 10), (1, 20), (2, 30), (3, 40);");
  RunSql(ctx, *db_, "ANALYZE gd_t;");

  SqlEngine engine(*db_);
  const std::string sql =
      "WITH c AS (SELECT k, SUM(v) AS total FROM gd_t GROUP BY k) "
      "SELECT x.k, y.k FROM c x JOIN c y ON x.k = y.k "
      "WHERE x.total > 25 AND y.total > 25;";
  StatusOr<Executor> prepared = engine.Prepare(ctx, sql);
  ASSERT_EQ(prepared.GetStatus(), Status::kSuccess) << sql << "\n"
                                                    << engine.LastError();
  std::vector<Row> rows;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(row);
  }
  EXPECT_EQ(engine.LastCteRestrictionPushdowns(), 0U);
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0], Row({Value(1), Value(1)}));
  EXPECT_EQ(rows[1], Row({Value(2), Value(2)}));
  EXPECT_EQ(rows[2], Row({Value(3), Value(3)}));
  EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
}

TEST_F(QueryTest, SharedGroupedUnionCtePushesToBranchZeroAndQualifiedCols) {
  TransactionContext ctx = db_->BeginContext();
  RunSql(ctx, *db_, "CREATE TABLE gu_d (dk INT64, d_year INT64);");
  RunSql(ctx, *db_, "CREATE TABLE gu_f1 (dk INT64, k INT64, v INT64);");
  RunSql(ctx, *db_, "CREATE TABLE gu_f2 (dk INT64, k INT64, v INT64);");
  RunSql(ctx, *db_,
         "INSERT INTO gu_d VALUES (1, 1998), (2, 1999), (3, 2000), (4, 2001), "
         "(5, 2002);");
  RunSql(ctx, *db_,
         "INSERT INTO gu_f1 VALUES (1, 10, 1), (2, 10, 2), (3, 10, 3), "
         "(4, 10, 4), (5, 10, 5);");
  RunSql(ctx, *db_,
         "INSERT INTO gu_f2 VALUES (1, 10, 10), (2, 10, 20), (3, 10, 30), "
         "(4, 10, 40), (5, 10, 50);");
  RunSql(ctx, *db_, "ANALYZE gu_d;");
  RunSql(ctx, *db_, "ANALYZE gu_f1;");
  RunSql(ctx, *db_, "ANALYZE gu_f2;");
  SqlEngine engine(*db_);
  const auto run = [&](std::string_view sql) {
    std::vector<Row> rows;
    StatusOr<Executor> prepared = engine.Prepare(ctx, sql);
    EXPECT_EQ(prepared.GetStatus(), Status::kSuccess) << sql << "\n"
                                                      << engine.LastError();
    if (!prepared.HasValue()) {
      return rows;
    }
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      rows.push_back(row);
    }
    return rows;
  };
  const auto explain = [&](std::string_view sql) {
    std::string out;
    for (const Row& r : run("EXPLAIN " + std::string(sql))) {
      out += r[0].AsString() + "\n";
    }
    return out;
  };

  const std::string unqualified_union =
      "WITH cte AS ("
      "  SELECT d_year, k, MAX(v) AS sv FROM ("
      "    SELECT d_year, k, v FROM gu_f1 JOIN gu_d ON gu_f1.dk = gu_d.dk "
      "    UNION "
      "    SELECT d_year, k, v FROM gu_f2 JOIN gu_d ON gu_f2.dk = gu_d.dk"
      "  ) u GROUP BY d_year, k"
      ") "
      "SELECT a.sv, b.sv FROM cte a JOIN cte b ON a.k = b.k "
      "WHERE a.d_year = 2000 AND b.d_year = 1999;";
  const std::vector<Row> unq_rows = run(unqualified_union);
  const size_t unq_pushes = engine.LastCteRestrictionPushdowns();
  const std::string unq_plan = explain(unqualified_union);

  const std::string qualified_union_all =
      "WITH cte AS ("
      "  SELECT u.d_year, u.k, MAX(u.v) AS sv FROM ("
      "    SELECT d1.d_year, f1.k, f1.v FROM gu_f1 f1 JOIN gu_d d1 "
      "      ON f1.dk = d1.dk "
      "    UNION ALL "
      "    SELECT d2.d_year, f2.k, f2.v FROM gu_f2 f2 JOIN gu_d d2 "
      "      ON f2.dk = d2.dk"
      "  ) u GROUP BY u.d_year, u.k"
      ") "
      "SELECT a.sv, b.sv FROM cte a JOIN cte b ON a.k = b.k "
      "WHERE a.d_year = 2000 AND b.d_year = 1999;";
  const std::vector<Row> qual_rows = run(qualified_union_all);
  const size_t qual_pushes = engine.LastCteRestrictionPushdowns();
  const std::string qual_plan = explain(qualified_union_all);

  EXPECT_EQ(unq_pushes, 1U) << unq_plan;
  ASSERT_EQ(unq_rows.size(), 1U);
  EXPECT_EQ(unq_rows[0], Row({Value(30), Value(20)}));
  EXPECT_EQ(qual_pushes, 1U) << qual_plan;
  ASSERT_EQ(qual_rows.size(), 1U);
  EXPECT_EQ(qual_rows[0], Row({Value(30), Value(20)}));
  // SUM may overflow in a pruned year, so the same CTE with SUM keeps every
  // branch unfiltered and still returns the exact totals.
  std::string sum_union = qualified_union_all;
  sum_union.replace(sum_union.find("MAX(u.v)"), 3, "SUM");
  const std::vector<Row> sum_rows = run(sum_union);
  EXPECT_EQ(engine.LastCteRestrictionPushdowns(), 0U);
  ASSERT_EQ(sum_rows.size(), 1U);
  EXPECT_EQ(sum_rows[0], Row({Value(33), Value(22)}));
  const auto count_substr = [](std::string_view hay, std::string_view needle) {
    size_t count = 0;
    for (size_t pos = 0;
         (pos = hay.find(needle, pos)) != std::string_view::npos;
         pos += needle.size()) {
      ++count;
    }
    return count;
  };
  const auto plan_nodes_section =
      [](const std::string& plan) -> std::string_view {
    const size_t pos = plan.find("Plan nodes:");
    return pos == std::string::npos ? std::string_view{}
                                    : std::string_view(plan).substr(pos);
  };
  // EXPLAIN does not expand SharedCteScan producers or print predicates inside
  // "Plan nodes:", so verify the pushed filter appears in both UNION branches
  // across the two consumer copies (4 lines) plus the 2 outer consumer filters
  // (also est_rows=2 once SharedCteConsumer uses producer stats est_rows=4),
  // for 6 "Selection est_rows=2" lines total, and 4 op=filter nodes in HighIR.
  EXPECT_EQ(count_substr(plan_nodes_section(unq_plan), "Selection est_rows=2"),
            6U)
      << unq_plan;
  EXPECT_EQ(count_substr(plan_nodes_section(qual_plan), "Selection est_rows=2"),
            6U)
      << qual_plan;
  EXPECT_EQ(count_substr(unq_plan, "op=filter"), 4U) << unq_plan;
  EXPECT_EQ(count_substr(qual_plan, "op=filter"), 4U) << qual_plan;
  EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
}

TEST_F(QueryTest, SharedGroupedUnionCteRefusesMixedTypeBranchRestriction) {
  TransactionContext ctx = db_->BeginContext();
  RunSql(ctx, *db_, "CREATE TABLE gu_i (k INT64, x INT64, v INT64);");
  RunSql(ctx, *db_, "CREATE TABLE gu_dbl (k INT64, x DOUBLE, v INT64);");
  RunSql(ctx, *db_,
         "INSERT INTO gu_i VALUES (1, 9007199254740992, 10), "
         "(1, 9007199254740993, 20);");
  RunSql(ctx, *db_, "INSERT INTO gu_dbl VALUES (1, 1.5, 100);");
  RunSql(ctx, *db_, "ANALYZE gu_i;");
  RunSql(ctx, *db_, "ANALYZE gu_dbl;");
  SqlEngine engine(*db_);
  const std::string sql =
      "WITH cte AS (SELECT x, k, MAX(v) AS sv FROM ("
      "  SELECT x, k, v FROM gu_i UNION ALL SELECT x, k, v FROM gu_dbl"
      ") u GROUP BY x, k) "
      "SELECT a.sv, b.sv FROM cte a JOIN cte b ON a.k = b.k "
      "WHERE a.x = 9007199254740992 AND b.x = 9007199254740992;";

  StatusOr<Executor> prepared = engine.Prepare(ctx, sql);
  ASSERT_EQ(prepared.GetStatus(), Status::kSuccess) << sql << "\n"
                                                    << engine.LastError();
  std::vector<Row> rows;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(row);
  }

  // UNION ALL widens gu_i.x to DOUBLE, where 2^53 + 1 rounds to 2^53, so the
  // group holds both rows; filtering gu_i.x as INT64 first would keep only 10.
  EXPECT_EQ(engine.LastCteRestrictionPushdowns(), 0U);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0], Row({Value(20), Value(20)}));
  EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
}

TEST_F(QueryTest, SharedGroupedUnionCteRefusesRestrictionOverRaisingBody) {
  TransactionContext ctx = db_->BeginContext();
  RunSql(ctx, *db_, "CREATE TABLE gt_d (dk INT64, d_year INT64);");
  RunSql(ctx, *db_, "CREATE TABLE gt_f1 (dk INT64, k INT64, v INT64);");
  RunSql(ctx, *db_, "CREATE TABLE gt_f2 (dk INT64, k INT64, v INT64);");
  RunSql(ctx, *db_, "INSERT INTO gt_d VALUES (1, 1999), (2, 2000);");
  RunSql(ctx, *db_, "INSERT INTO gt_f1 VALUES (1, 10, 0), (2, 10, 3);");
  RunSql(ctx, *db_, "INSERT INTO gt_f2 VALUES (1, 10, 0), (2, 10, 7);");
  RunSql(ctx, *db_, "ANALYZE gt_d;");
  RunSql(ctx, *db_, "ANALYZE gt_f1;");
  RunSql(ctx, *db_, "ANALYZE gt_f2;");
  SqlEngine engine(*db_);
  struct Outcome {
    size_t pushes{0};
    Status status{Status::kSuccess};
  };
  const auto run = [&](const std::string& body_items,
                       const std::string& branch_items) {
    const std::string sql =
        "WITH cte AS (SELECT u.d_year, u.k, " + body_items +
        " FROM (SELECT d1.d_year, f1.k, f1.v" + branch_items +
        " FROM gt_f1 f1 JOIN gt_d d1 ON f1.dk = d1.dk UNION ALL "
        "SELECT d2.d_year, f2.k, f2.v" +
        branch_items +
        " FROM gt_f2 f2 JOIN gt_d d2 ON f2.dk = d2.dk) u "
        "GROUP BY u.d_year, u.k) "
        "SELECT a.r, b.r FROM cte a JOIN cte b ON a.k = b.k "
        "WHERE a.d_year = 2000 AND b.d_year = 2000;";
    Outcome out;
    StatusOr<Executor> prepared = engine.Prepare(ctx, sql);
    if (!prepared.HasValue()) {
      out.status = prepared.GetStatus();
      return out;
    }
    out.pushes = engine.LastCteRestrictionPushdowns();
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
    }
    out.status = prepared.Value()->GetStatus();
    return out;
  };

  const Outcome body_div = run("100 / SUM(u.v) AS r", "");
  const Outcome branch_div = run("MAX(u.q) AS r", ", 100 / f1.v AS q");
  const Outcome branch_rand = run("MAX(u.rnd) AS r", ", RAND() AS rnd");
  const Outcome plain_sum = run("SUM(u.v) AS r", "");
  const Outcome plain_max = run("MAX(u.v) AS r", "");

  // d_year = 1999 sums (and holds) v = 0, so the full CTE raises division by
  // zero; pushing `d_year = 2000` into the branches would hide that group.
  EXPECT_EQ(body_div.pushes, 0U);
  EXPECT_NE(body_div.status, Status::kSuccess);
  EXPECT_EQ(branch_div.pushes, 0U);
  EXPECT_NE(branch_div.status, Status::kSuccess);
  EXPECT_EQ(branch_rand.pushes, 0U);
  EXPECT_EQ(plain_sum.pushes, 0U);
  EXPECT_EQ(plain_sum.status, Status::kSuccess);
  EXPECT_EQ(plain_max.pushes, 1U);
  EXPECT_EQ(plain_max.status, Status::kSuccess);
  EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
}

// Stage 1b Step 2.5 specializes a may-throw UNION ALL CTE whose branches SUM
// DOUBLE arithmetic (TPC-DS q4/q11 year_total) only while snapshot-exact
// statistics prove no row expression or group total can overflow. A later
// write, an un-boundable value (1e308, NaN, +Inf), an uncommitted write, or an
// older MVCC snapshot falls back to the full CTE, which still raises on the
// pruned year's overflow.
class SnapshotOverflowProofHarness {
 public:
  struct Outcome {
    bool specialized{false};
    std::vector<Row> rows;
    Status status{Status::kSuccess};
  };

  explicit SnapshotOverflowProofHarness(Database& db) : db_(db), engine_(db) {
    Commit("CREATE TABLE ov_c (c_sk INT64 PRIMARY KEY, c_id INT64);");
    Commit(
        "CREATE TABLE ov_s (s_csk INT64, s_dsk INT64, s_list DOUBLE, "
        "s_cost DOUBLE, s_disc DOUBLE);");
    Commit(
        "CREATE TABLE ov_w (w_csk INT64, w_dsk INT64, w_list DOUBLE, "
        "w_disc DOUBLE);");
    Commit("CREATE TABLE ov_d (d_sk INT64 PRIMARY KEY, d_year INT64);");
    Commit("INSERT INTO ov_c VALUES (1, 100), (2, 200);");
    Commit("INSERT INTO ov_d VALUES (10, 1999), (20, 2000), (30, 2001);");
    Commit(
        "INSERT INTO ov_s VALUES (1, 10, 50.5, 10.25, 0.5), "
        "(1, 20, 70.0, 20.0, 1.0), (2, 10, 10.0, 1.0, 0.0), "
        "(2, 30, 99.0, 9.0, 0.0);");
    Commit(
        "INSERT INTO ov_w VALUES (1, 10, 5.0, 0.5), (1, 20, 80.0, 2.0), "
        "(2, 30, 9.0, 0.0);");
    Analyze();
  }

  // Year 2001 is pruned by the query, so this row's `s_list + s_list`
  // overflow only surfaces when the full CTE runs.
  static constexpr std::string_view kHugeRow =
      "INSERT INTO ov_s VALUES (1, 30, 1e308, 0, 0);";

  static std::vector<Row> Expected() {
    return {Row({Value(int64_t{100}), Value((50.5 - 10.25 - 0.5 + 50.5) / 2),
                 Value(80.0 - 2.0)})};
  }

  void Commit(std::string_view sql) {
    TransactionContext ctx = db_.BeginContext();
    RunSql(ctx, db_, sql);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess) << sql;
  }

  void Analyze() {
    for (const char* t : {"ov_c", "ov_s", "ov_w", "ov_d"}) {
      Commit(std::string("ANALYZE ") + t + ";");
    }
  }

  Outcome Run(TransactionContext& ctx, const std::string& sql) {
    Outcome out;
    StatusOr<Executor> prepared = engine_.Prepare(ctx, sql);
    if (!prepared.HasValue()) {
      out.status = prepared.GetStatus();
      return out;
    }
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      out.rows.push_back(row);
    }
    out.status = prepared.Value()->GetStatus();
    return out;
  }

  Outcome Query(TransactionContext& ctx) {
    const std::string sql =
        "WITH yt AS ("
        "  SELECT c_id, d_year AS dyear,"
        "    SUM(((s_list - s_cost - s_disc) + s_list) / 2) AS total,"
        "    's' AS kind"
        "  FROM ov_c, ov_s, ov_d WHERE c_sk = s_csk AND s_dsk = d_sk"
        "  GROUP BY c_id, d_year"
        "  UNION ALL"
        "  SELECT c_id, d_year AS dyear, SUM(w_list - w_disc) AS total,"
        "    'w' AS kind"
        "  FROM ov_c, ov_w, ov_d WHERE c_sk = w_csk AND w_dsk = d_sk"
        "  GROUP BY c_id, d_year) "
        "SELECT a.c_id, a.total, b.total FROM yt a, yt b "
        "WHERE a.c_id = b.c_id AND a.kind = 's' AND b.kind = 'w' "
        "  AND a.dyear = 1999 AND b.dyear = 2000 ORDER BY a.c_id";
    const Outcome plan = Run(ctx, "EXPLAIN " + sql);
    Outcome out = Run(ctx, sql);
    for (const Row& r : plan.rows) {
      if (r.Count() > 0 &&
          r[0].AsString().find("__cte_sp_") != std::string::npos) {
        out.specialized = true;
      }
    }
    return out;
  }

  Outcome QueryFresh() {
    TransactionContext ctx = db_.BeginContext();
    Outcome out = Query(ctx);
    EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
    return out;
  }

 private:
  Database& db_;
  SqlEngine engine_;
};

TEST_F(QueryTest, SnapshotOverflowProofSpecializesUntilAWriteRevokesIt) {
  SnapshotOverflowProofHarness h(*db_);

  const auto proven = h.QueryFresh();
  h.Commit(SnapshotOverflowProofHarness::kHugeRow);
  const auto after_insert = h.QueryFresh();
  h.Analyze();
  const auto analyzed_huge = h.QueryFresh();

  EXPECT_TRUE(proven.specialized);
  EXPECT_EQ(proven.status, Status::kSuccess);
  EXPECT_EQ(proven.rows, SnapshotOverflowProofHarness::Expected());
  for (const auto* o : {&after_insert, &analyzed_huge}) {
    EXPECT_FALSE(o->specialized);
    EXPECT_NE(o->status, Status::kSuccess);
  }
}

TEST_F(QueryTest, SnapshotOverflowProofFailsClosedOnUncommittedWrite) {
  SnapshotOverflowProofHarness h(*db_);

  TransactionContext writer = db_->BeginContext();
  RunSql(writer, *db_, SnapshotOverflowProofHarness::kHugeRow);
  const auto uncommitted = h.Query(writer);
  EXPECT_EQ(writer.txn_.Abort(), Status::kSuccess);

  EXPECT_FALSE(uncommitted.specialized);
  EXPECT_NE(uncommitted.status, Status::kSuccess);
}

TEST_F(QueryTest, SnapshotOverflowProofFailsClosedOnOlderSnapshot) {
  SnapshotOverflowProofHarness h(*db_);
  h.Commit(SnapshotOverflowProofHarness::kHugeRow);
  h.Analyze();

  TransactionContext old_snapshot = db_->BeginContext();
  const auto pinned = h.Run(old_snapshot, "SELECT COUNT(*) FROM ov_s;");
  h.Commit("DELETE FROM ov_s WHERE s_list > 1e300;");
  h.Analyze();
  const auto old_view = h.Query(old_snapshot);
  EXPECT_EQ(old_snapshot.txn_.Abort(), Status::kSuccess);
  const auto fresh_view = h.QueryFresh();

  EXPECT_EQ(pinned.status, Status::kSuccess);
  // The old snapshot still sees the 1e308 row deleted (and re-ANALYZEd away)
  // after it began, so it must run the full CTE and raise.
  EXPECT_FALSE(old_view.specialized);
  EXPECT_NE(old_view.status, Status::kSuccess);
  EXPECT_EQ(fresh_view.status, Status::kSuccess);
  EXPECT_EQ(fresh_view.rows, SnapshotOverflowProofHarness::Expected());
}

TEST_F(QueryTest, SnapshotOverflowProofFailsClosedOnNan) {
  SnapshotOverflowProofHarness h(*db_);
  h.Commit("INSERT INTO ov_s VALUES (1, 30, CAST('NaN' AS FLOAT64), 0, 0);");
  h.Analyze();

  const auto with_nan = h.QueryFresh();

  EXPECT_FALSE(with_nan.specialized);
  EXPECT_EQ(with_nan.status, Status::kSuccess);
  EXPECT_EQ(with_nan.rows, SnapshotOverflowProofHarness::Expected());
}

TEST_F(QueryTest, SnapshotOverflowProofFailsClosedOnInfinity) {
  SnapshotOverflowProofHarness h(*db_);
  h.Commit("INSERT INTO ov_s VALUES (1, 30, CAST('inf' AS FLOAT64), 0, 0);");
  h.Analyze();

  const auto with_inf = h.QueryFresh();

  // +Inf operands never raise, but the proof still fails closed on them.
  EXPECT_FALSE(with_inf.specialized);
  EXPECT_EQ(with_inf.status, Status::kSuccess);
  EXPECT_EQ(with_inf.rows, SnapshotOverflowProofHarness::Expected());
}

}  // namespace tinylamb
