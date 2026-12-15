/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "executor/executor_feature_test.hpp"

namespace tinylamb {
// ===========================================================================
// SQL-level coverage: set operations and join shapes through SqlEngine.
// ===========================================================================

class ExecutorFeatureSqlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "SQL frontend unavailable";
    }
    database_ =
        Database::Create("executor_feature_test-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  std::vector<Row> Exec(const std::string& sql) {
    return RunSql(engine_.get(), context_.get(), sql);
  }
  void Run(const std::string& sql) { (void)Exec(sql); }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(ExecutorFeatureSqlTest, Smoke) {
  const auto rows = Exec("SELECT 1");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
}

TEST_F(ExecutorFeatureSqlTest, SetOperationsDistinctAndAll) {
  Run("CREATE TABLE s1(x INT64)");
  Run("CREATE TABLE s2(x INT64)");
  Run("INSERT INTO s1 VALUES (1), (2), (2), (3)");
  Run("INSERT INTO s2 VALUES (2), (3), (5)");

  const auto union_rows =
      Exec("SELECT x FROM s1 UNION DISTINCT SELECT x FROM s2 ORDER BY x");
  ASSERT_EQ(union_rows.size(), 4U);
  EXPECT_EQ(union_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(union_rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(union_rows[2][0], Value(int64_t{3}));
  EXPECT_EQ(union_rows[3][0], Value(int64_t{5}));

  const auto union_all =
      Exec("SELECT x FROM s1 UNION ALL SELECT x FROM s2 ORDER BY x");
  ASSERT_EQ(union_all.size(), 7U);

  const auto intersect =
      Exec("SELECT x FROM s1 INTERSECT DISTINCT SELECT x FROM s2 ORDER BY x");
  ASSERT_EQ(intersect.size(), 2U);
  EXPECT_EQ(intersect[0][0], Value(int64_t{2}));
  EXPECT_EQ(intersect[1][0], Value(int64_t{3}));

  // INTERSECT ALL keeps min(left, right) multiplicity: 2 appears twice on
  // the left but once on the right.
  const auto intersect_all =
      Exec("SELECT x FROM s1 INTERSECT ALL SELECT x FROM s2 ORDER BY x");
  ASSERT_EQ(intersect_all.size(), 2U);
  EXPECT_EQ(intersect_all[0][0], Value(int64_t{2}));
  EXPECT_EQ(intersect_all[1][0], Value(int64_t{3}));

  const auto except =
      Exec("SELECT x FROM s1 EXCEPT DISTINCT SELECT x FROM s2 ORDER BY x");
  ASSERT_EQ(except.size(), 1U);
  EXPECT_EQ(except[0][0], Value(int64_t{1}));

  // EXCEPT ALL consumes one right-hand copy per left occurrence: the
  // duplicate 2 on the left survives once.
  const auto except_all =
      Exec("SELECT x FROM s1 EXCEPT ALL SELECT x FROM s2 ORDER BY x");
  ASSERT_EQ(except_all.size(), 2U);
  EXPECT_EQ(except_all[0][0], Value(int64_t{1}));
  EXPECT_EQ(except_all[1][0], Value(int64_t{2}));
}

TEST_F(ExecutorFeatureSqlTest, SetOperationsWithNulls) {
  Run("CREATE TABLE n1(x INT64)");
  Run("CREATE TABLE n2(x INT64)");
  Run("INSERT INTO n1 VALUES (1), (NULL), (NULL)");
  Run("INSERT INTO n2 VALUES (1), (NULL)");

  // UNION deduplicates NULLs to a single row.
  const auto union_rows =
      Exec("SELECT x FROM n1 UNION DISTINCT SELECT x FROM n2 ORDER BY x");
  ASSERT_EQ(union_rows.size(), 2U);
  EXPECT_TRUE(union_rows[0][0].IsNull());
  EXPECT_EQ(union_rows[1][0], Value(int64_t{1}));

  // INTERSECT: NULL matches NULL in set operations.
  const auto intersect =
      Exec("SELECT x FROM n1 INTERSECT DISTINCT SELECT x FROM n2");
  ASSERT_EQ(intersect.size(), 2U);

  // EXCEPT removes the matching NULL too.
  const auto except = Exec("SELECT x FROM n1 EXCEPT DISTINCT SELECT x FROM n2");
  EXPECT_TRUE(except.empty());

  // EXCEPT ALL: left has two NULLs, right one -> one NULL survives.
  const auto except_all = Exec("SELECT x FROM n1 EXCEPT ALL SELECT x FROM n2");
  ASSERT_EQ(except_all.size(), 1U);
  EXPECT_TRUE(except_all[0][0].IsNull());
}

TEST_F(ExecutorFeatureSqlTest, SetOperationTypeCoercion) {
  Run("CREATE TABLE ci(x INT64)");
  Run("CREATE TABLE cd(x DOUBLE)");
  Run("INSERT INTO ci VALUES (1), (2)");
  Run("INSERT INTO cd VALUES (2.5), (0.5)");
  const auto mixed =
      Exec("SELECT x FROM ci UNION DISTINCT SELECT x FROM cd ORDER BY x");
  ASSERT_EQ(mixed.size(), 4U);
  EXPECT_EQ(mixed[0][0].type, ValueType::kDouble);
  EXPECT_EQ(mixed[0][0], Value(0.5));
  EXPECT_EQ(mixed[1][0], Value(1.0));
  EXPECT_EQ(mixed[2][0], Value(2.0));
  EXPECT_EQ(mixed[3][0], Value(2.5));

  // INT64 2 and DOUBLE 2.0 dedup to one row under UNION DISTINCT.
  Run("INSERT INTO cd VALUES (2.0)");
  const auto dedup = Exec("SELECT x FROM ci UNION DISTINCT SELECT x FROM cd");
  EXPECT_EQ(dedup.size(), 4U);
}

TEST_F(ExecutorFeatureSqlTest, MultiSourceUnionAllChains) {
  const auto rows =
      Exec("SELECT 1 AS v UNION ALL SELECT 2 UNION ALL SELECT 3 ORDER BY v");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(rows[2][0], Value(int64_t{3}));
}

TEST_F(ExecutorFeatureSqlTest, OuterJoinShapesWithNullAndDuplicateKeys) {
  Run("CREATE TABLE l(a INT64, lv VARCHAR)");
  Run("CREATE TABLE r(b INT64, rv VARCHAR)");
  Run("INSERT INTO l VALUES (1, 'l1'), (1, 'l1b'), (2, 'l2'), (NULL, 'ln')");
  Run("INSERT INTO r VALUES (1, 'r1'), (1, 'r1b'), (3, 'r3'), (NULL, 'rn')");

  const auto inner =
      Exec("SELECT l.a, lv, b, rv FROM l JOIN r ON l.a = r.b ORDER BY lv, rv");
  ASSERT_EQ(inner.size(), 4U);  // 2 x 2 matches on key 1

  const auto left =
      Exec("SELECT l.a, lv, b, rv FROM l LEFT JOIN r ON l.a = r.b ORDER BY lv");
  ASSERT_EQ(left.size(), 6U);  // 4 matches + l2 + the NULL-keyed row
  // The NULL-keyed left row survives with a NULL-padded right side.
  EXPECT_EQ(left[5][1], Value("ln"));
  EXPECT_TRUE(left[5][2].IsNull());

  const auto right = Exec(
      "SELECT l.a, lv, b, rv FROM l RIGHT JOIN r ON l.a = r.b ORDER BY rv");
  ASSERT_EQ(right.size(), 6U);
  EXPECT_EQ(right[5][3], Value("rn"));
  EXPECT_TRUE(right[5][0].IsNull());

  const auto full = Exec(
      "SELECT l.a, lv, b, rv FROM l FULL JOIN r ON l.a = r.b ORDER BY lv, rv");
  ASSERT_EQ(full.size(), 8U);  // 4 matches + 2 unmatched per side
}

TEST_F(ExecutorFeatureSqlTest, JoinKeysOfEveryType) {
  Run("CREATE TABLE sl(s VARCHAR, v INT64)");
  Run("CREATE TABLE sr(s VARCHAR, w INT64)");
  Run("INSERT INTO sl VALUES ('a', 1), ('b', 2), ('', 3)");
  Run("INSERT INTO sr VALUES ('a', 10), ('', 30), ('c', 40)");
  const auto string_join =
      Exec("SELECT sl.v, sr.w FROM sl JOIN sr ON sl.s = sr.s ORDER BY sl.v");
  ASSERT_EQ(string_join.size(), 2U);
  EXPECT_EQ(string_join[0][0], Value(int64_t{1}));
  EXPECT_EQ(string_join[0][1], Value(int64_t{10}));
  EXPECT_EQ(string_join[1][0], Value(int64_t{3}));
  EXPECT_EQ(string_join[1][1], Value(int64_t{30}));

  Run("CREATE TABLE dl(d DOUBLE, v INT64)");
  Run("CREATE TABLE dr(d DOUBLE, w INT64)");
  Run("INSERT INTO dl VALUES (-0.0, 1), (1.5, 2)");
  Run("INSERT INTO dr VALUES (0.0, 10), (1.5, 20)");
  // -0.0 and 0.0 are the same key in SQL equality.
  const auto double_join =
      Exec("SELECT dl.v, dr.w FROM dl JOIN dr ON dl.d = dr.d ORDER BY dl.v");
  ASSERT_EQ(double_join.size(), 2U);
  EXPECT_EQ(double_join[0][1], Value(int64_t{10}));
  EXPECT_EQ(double_join[1][1], Value(int64_t{20}));

  Run("CREATE TABLE tl(d DATE, v INT64)");
  Run("CREATE TABLE tr(d DATE, w INT64)");
  Run("INSERT INTO tl VALUES (DATE '2020-01-01', 1), (DATE '2021-06-15', 2)");
  Run("INSERT INTO tr VALUES (DATE '2020-01-01', 10), (DATE '1999-12-31', 20)");
  const auto date_join =
      Exec("SELECT tl.v, tr.w FROM tl JOIN tr ON tl.d = tr.d ORDER BY tl.v");
  ASSERT_EQ(date_join.size(), 1U);
  EXPECT_EQ(date_join[0][1], Value(int64_t{10}));
}

TEST_F(ExecutorFeatureSqlTest, MixedNumericJoinUsesCoercingFallback) {
  Run("CREATE TABLE mixed_i(i INT64)");
  Run("CREATE TABLE mixed_d(d DOUBLE)");
  Run("INSERT INTO mixed_i VALUES (1), (2)");
  Run("INSERT INTO mixed_d VALUES (1.0), (2.5)");
  const auto rows = Exec(
      "SELECT mixed_i.i, mixed_d.d FROM mixed_i JOIN mixed_d "
      "ON mixed_i.i = mixed_d.d ORDER BY mixed_i.i");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(1));
  EXPECT_EQ(rows[0][1], Value(1.0));
}

TEST_F(ExecutorFeatureSqlTest, MultiKeyJoinAndNullSafeEquiJoin) {
  Run("CREATE TABLE mk1(a INT64, b INT64, v VARCHAR)");
  Run("CREATE TABLE mk2(a INT64, b INT64, w VARCHAR)");
  Run("INSERT INTO mk1 VALUES (1, 1, 'x'), (1, 2, 'y'), (2, 1, 'z')");
  Run("INSERT INTO mk2 VALUES (1, 1, 'p'), (1, 2, 'q'), (2, 2, 'r')");
  const auto multi = Exec(
      "SELECT mk1.v, mk2.w FROM mk1 JOIN mk2 ON mk1.a = mk2.a AND mk1.b = "
      "mk2.b ORDER BY mk1.v");
  ASSERT_EQ(multi.size(), 2U);
  EXPECT_EQ(multi[0][0], Value("x"));
  EXPECT_EQ(multi[0][1], Value("p"));
  EXPECT_EQ(multi[1][0], Value("y"));
  EXPECT_EQ(multi[1][1], Value("q"));

  Run("CREATE TABLE ns1(a INT64)");
  Run("CREATE TABLE ns2(b INT64)");
  Run("INSERT INTO ns1 VALUES (1), (NULL), (2)");
  Run("INSERT INTO ns2 VALUES (NULL), (2), (3)");
  const auto null_safe = Exec(
      "SELECT ns1.a, ns2.b FROM ns1 JOIN ns2 ON ns1.a IS NOT DISTINCT FROM "
      "ns2.b ORDER BY ns1.a");
  // NULL matches NULL; 2 matches 2; unmatched (1) and (3) drop.
  ASSERT_EQ(null_safe.size(), 2U);
  EXPECT_TRUE(null_safe[0][0].IsNull());
  EXPECT_TRUE(null_safe[0][1].IsNull());
  EXPECT_EQ(null_safe[1][0], Value(int64_t{2}));
}

TEST_F(ExecutorFeatureSqlTest, NullSafeOuterKindsKeepNullAndOuterSemantics) {
  Run("CREATE TABLE nso_l(id INT64, k INT64)");
  Run("CREATE TABLE nso_r(id INT64, k INT64)");
  Run("INSERT INTO nso_l VALUES (1, NULL), (2, NULL), (3, 1), (4, NULL), "
      "(5, 2)");
  Run("INSERT INTO nso_r VALUES (10, NULL), (11, NULL), (12, 1), (13, 2), "
      "(14, 3)");

  EXPECT_EQ(Exec("SELECT l.id, r.id FROM nso_l l LEFT JOIN nso_r r "
                 "ON l.k IS NOT DISTINCT FROM r.k ORDER BY l.id, r.id"),
            (std::vector<Row>{
                Row({Value(1), Value(10)}), Row({Value(1), Value(11)}),
                Row({Value(2), Value(10)}), Row({Value(2), Value(11)}),
                Row({Value(3), Value(12)}), Row({Value(4), Value(10)}),
                Row({Value(4), Value(11)}), Row({Value(5), Value(13)})}));
  EXPECT_EQ(
      Exec("SELECT l.id, r.id FROM nso_l l RIGHT JOIN nso_r r "
           "ON l.k IS NOT DISTINCT FROM r.k ORDER BY r.id, l.id"),
      (std::vector<Row>{Row({Value(1), Value(10)}), Row({Value(2), Value(10)}),
                        Row({Value(4), Value(10)}), Row({Value(1), Value(11)}),
                        Row({Value(2), Value(11)}), Row({Value(4), Value(11)}),
                        Row({Value(3), Value(12)}), Row({Value(5), Value(13)}),
                        Row({Value(), Value(14)})}));
  EXPECT_EQ(
      Exec("SELECT l.id, r.id FROM nso_l l FULL JOIN nso_r r "
           "ON l.k IS NOT DISTINCT FROM r.k ORDER BY r.id, l.id"),
      (std::vector<Row>{Row({Value(1), Value(10)}), Row({Value(2), Value(10)}),
                        Row({Value(4), Value(10)}), Row({Value(1), Value(11)}),
                        Row({Value(2), Value(11)}), Row({Value(4), Value(11)}),
                        Row({Value(3), Value(12)}), Row({Value(5), Value(13)}),
                        Row({Value(), Value(14)})}));

  EXPECT_EQ(
      Exec("SELECT l.id, r.id FROM nso_l l LEFT JOIN nso_r r "
           "ON l.k = r.k ORDER BY l.id, r.id"),
      (std::vector<Row>{Row({Value(1), Value()}), Row({Value(2), Value()}),
                        Row({Value(3), Value(12)}), Row({Value(4), Value()}),
                        Row({Value(5), Value(13)})}));
  const auto distinct_count = Exec(
      "SELECT COUNT(*) FROM nso_l l JOIN nso_r r "
      "ON l.k IS DISTINCT FROM r.k");
  ASSERT_EQ(distinct_count.size(), 1U);
  EXPECT_EQ(distinct_count[0][0], Value(int64_t{17}));
  EXPECT_EQ(Exec("SELECT l.id, r.id FROM nso_l l LEFT JOIN nso_r r "
                 "ON l.k IS DISTINCT FROM r.k WHERE l.id IN (1, 4) "
                 "ORDER BY l.id, r.id"),
            (std::vector<Row>{
                Row({Value(1), Value(12)}), Row({Value(1), Value(13)}),
                Row({Value(1), Value(14)}), Row({Value(4), Value(12)}),
                Row({Value(4), Value(13)}), Row({Value(4), Value(14)})}));

  std::string plan;
  for (const Row& row :
       Exec("EXPLAIN SELECT l.id, r.id FROM nso_l l LEFT JOIN nso_r r "
            "ON l.k IS NOT DISTINCT FROM r.k")) {
    plan += row[0].AsString();
    plan.push_back('\n');
  }
  EXPECT_NE(plan.find("LeftHashJoin null_safe=true"), std::string::npos)
      << plan;
  EXPECT_EQ(plan.find("SemiHashJoin"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("AntiHashJoin"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("IndexJoin"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("MergeJoin"), std::string::npos) << plan;

  Run("CREATE TABLE nso_empty(id INT64, k INT64)");
  const auto empty_left = Exec(
      "SELECT l.id, e.id FROM nso_l l LEFT JOIN nso_empty e "
      "ON l.k IS NOT DISTINCT FROM e.k ORDER BY l.id");
  ASSERT_EQ(empty_left.size(), 5U);
  for (const Row& row : empty_left) {
    EXPECT_TRUE(row[1].IsNull());
  }
  const auto empty_full = Exec(
      "SELECT l.id, e.id FROM nso_l l FULL JOIN nso_empty e "
      "ON l.k IS NOT DISTINCT FROM e.k ORDER BY l.id");
  ASSERT_EQ(empty_full.size(), 5U);
  for (const Row& row : empty_full) {
    EXPECT_TRUE(row[1].IsNull());
  }

  EXPECT_THROW((void)Exec("SELECT l.id, r.id FROM nso_l l LEFT JOIN nso_r r "
                          "ON l.k IS NOT DISTINCT FROM r.missing"),
               std::runtime_error);
}

TEST_F(ExecutorFeatureSqlTest, ScalarSubquerySingleJoin) {
  Run("CREATE TABLE s1(a INT64)");
  Run("CREATE TABLE s2(b INT64)");
  Run("INSERT INTO s1 VALUES (1), (2), (3)");
  Run("INSERT INTO s2 VALUES (2)");
  const auto rows = Exec(
      "SELECT s1.a, (SELECT s2.b FROM s2 WHERE s2.b = s1.a) FROM s1 ORDER BY "
      "s1.a");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_TRUE(rows[0][1].IsNull());
  EXPECT_EQ(rows[1][1], Value(int64_t{2}));
  EXPECT_TRUE(rows[2][1].IsNull());

  // A scalar subquery matching more than one row is a runtime error.
  Run("INSERT INTO s2 VALUES (2)");
  EXPECT_THROW(
      (void)Exec("SELECT s1.a, (SELECT s2.b FROM s2 WHERE s2.b = s1.a) FROM "
                 "s1"),
      std::runtime_error);
}

TEST_F(ExecutorFeatureSqlTest, SemiAntiAndNullAwareAntiSubqueries) {
  Run("CREATE TABLE e1(a INT64)");
  Run("CREATE TABLE e2(b INT64)");
  Run("INSERT INTO e1 VALUES (1), (2), (3), (NULL)");
  Run("INSERT INTO e2 VALUES (2), (NULL)");

  const auto semi = Exec("SELECT a FROM e1 WHERE a IN (SELECT b FROM e2)");
  ASSERT_EQ(semi.size(), 1U);
  EXPECT_EQ(semi[0][0], Value(int64_t{2}));

  // NOT EXISTS: NULL probe keys match nothing, so they survive.  NULLs sort
  // first under the default ascending ordering.
  const auto anti = Exec(
      "SELECT a FROM e1 AS e1x WHERE NOT EXISTS (SELECT 1 FROM e2 WHERE e2.b "
      "= e1x.a) ORDER BY a");
  ASSERT_EQ(anti.size(), 3U);
  EXPECT_TRUE(anti[0][0].IsNull());
  EXPECT_EQ(anti[1][0], Value(int64_t{1}));
  EXPECT_EQ(anti[2][0], Value(int64_t{3}));

  // NOT IN with a NULL in the set is UNKNOWN for non-matching rows: nothing
  // survives.
  const auto not_in_null =
      Exec("SELECT a FROM e1 WHERE a NOT IN (SELECT b FROM e2)");
  EXPECT_TRUE(not_in_null.empty());

  Run("CREATE TABLE e3(b INT64)");
  Run("INSERT INTO e3 VALUES (2)");
  const auto not_in =
      Exec("SELECT a FROM e1 WHERE a NOT IN (SELECT b FROM e3) ORDER BY a");
  ASSERT_EQ(not_in.size(), 2U);
  EXPECT_EQ(not_in[0][0], Value(int64_t{1}));
  EXPECT_EQ(not_in[1][0], Value(int64_t{3}));
}

TEST_F(ExecutorFeatureSqlTest, EmptySideJoins) {
  Run("CREATE TABLE empty_t(a INT64)");
  Run("CREATE TABLE one(a INT64)");
  Run("INSERT INTO one VALUES (1)");
  EXPECT_TRUE(
      Exec("SELECT * FROM one JOIN empty_t ON one.a = empty_t.a").empty());
  const auto left = Exec(
      "SELECT one.a, empty_t.a FROM one LEFT JOIN empty_t ON one.a = "
      "empty_t.a");
  ASSERT_EQ(left.size(), 1U);
  EXPECT_EQ(left[0][0], Value(int64_t{1}));
  EXPECT_TRUE(left[0][1].IsNull());
  const auto full = Exec(
      "SELECT one.a, empty_t.a FROM one FULL JOIN empty_t ON one.a = "
      "empty_t.a");
  ASSERT_EQ(full.size(), 1U);
  EXPECT_TRUE(
      Exec("SELECT * FROM empty_t JOIN one ON empty_t.a = one.a").empty());
}

TEST_F(ExecutorFeatureSqlTest, CrossJoin) {
  Run("CREATE TABLE cj(a INT64)");
  Run("INSERT INTO cj VALUES (1), (2)");
  const auto cross = Exec("SELECT x.a, y.a FROM cj x, cj y ORDER BY x.a, y.a");
  ASSERT_EQ(cross.size(), 4U);
  EXPECT_EQ(cross[0][0], Value(int64_t{1}));
  EXPECT_EQ(cross[0][1], Value(int64_t{1}));
  EXPECT_EQ(cross[3][0], Value(int64_t{2}));
  EXPECT_EQ(cross[3][1], Value(int64_t{2}));
}

TEST_F(ExecutorFeatureSqlTest, SetOperationSpillsUnderTinyBudget) {
  Run("CREATE TABLE big1(x INT64)");
  Run("CREATE TABLE big2(x INT64)");
  for (int64_t base = 0; base < 4; ++base) {
    std::string values;
    values.reserve(size_t{40} * 6);
    for (int64_t i = 0; i < 40; ++i) {
      if (i != 0) {
        values += ", ";
      }
      values += "(" + std::to_string((base * 10) + (i % 10)) + ")";
    }
    Run("INSERT INTO big1 VALUES " + values);
    Run("INSERT INTO big2 VALUES " + values);
  }
  BudgetGuard guard(2048);
  // base*10 + i%10 yields 40 distinct values repeated 4x in each table.
  const auto union_rows =
      Exec("SELECT x FROM big1 UNION DISTINCT SELECT x FROM big2 ORDER BY x");
  EXPECT_EQ(union_rows.size(), 40U);
  const auto intersect = Exec(
      "SELECT x FROM big1 INTERSECT DISTINCT SELECT x FROM big2 ORDER BY x");
  EXPECT_EQ(intersect.size(), 40U);
  // UNION ALL used to be exempt from the budget check although its input is
  // materialized identically. Under the same tiny budget it must still return
  // every row from both sources.
  const auto union_all =
      Exec("SELECT x FROM big1 UNION ALL SELECT x FROM big2 ORDER BY x");
  EXPECT_EQ(union_all.size(), 320U);
}

}  // namespace tinylamb
