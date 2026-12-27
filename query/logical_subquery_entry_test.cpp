/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Live SQL coverage for the decorrelation entry points of
// LowerSelectToLogicalNode (query/logical_plan_builder.cpp): subqueries under
// demand-evaluated calls (IF / IFNULL / COALESCE / __between / IN lists),
// error-catching calls (IFERROR / ISERROR / NULLIFERROR), SAFE_* arithmetic,
// HAVING, ORDER BY, INNER JOIN ON and LATERAL / correlated derived tables.
// Each case checks the rows, that a subquery in a non-taken branch never
// raises, and (via EXPLAIN) whether the statement was unnested onto the
// canonical OptimizeLogical path instead of the per-row subquery runtime.

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

class LogicalSubqueryEntryTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "GoogleSQL frontend unavailable";
    }
    db_ = Database::Create("logical-subquery-entry-" + RandomString())
              .MoveValue();
    ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*db_);
    for (const char* sql : {
             "CREATE TABLE o (id INT64 PRIMARY KEY, k INT64, v INT64);",
             "INSERT INTO o VALUES (1, 10, 5), (2, 20, NULL), (3, 30, 7), "
             "(4, NULL, 1);",
             "CREATE TABLE i (k INT64, w INT64);",
             "INSERT INTO i VALUES (10, 100), (10, 101), (20, 200), (30, 50);",
         }) {
      auto r = engine_->Execute(*ctx_, sql);
      ASSERT_TRUE(r.HasValue()) << engine_->LastError();
      r.Value().Drain();
      ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
    }
    ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
    ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());
  }

  void TearDown() override {
    engine_.reset();
    ctx_.reset();
    if (db_ != nullptr) {
      db_->DeleteAll();
    }
    db_.reset();
  }

  // Renders every row as "c0|c1|..." joined by ";" (NULL as "NULL"), or
  // "ERROR" when the statement fails at prepare or execution time.
  std::string Rows(const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    if (!r.HasValue()) {
      return "ERROR";
    }
    std::string out;
    Row row;
    while (r.Value().Next(&row)) {
      if (!out.empty()) {
        out += ";";
      }
      for (size_t c = 0; c < row.values_.size(); ++c) {
        if (c > 0) {
          out += "|";
        }
        out += row[c].IsNull() ? std::string("NULL") : row[c].AsString();
      }
      row = Row();
    }
    if (r.Value().GetStatus() != Status::kSuccess) {
      return "ERROR";
    }
    return out;
  }

  std::string Explain(const std::string& sql) {
    auto r = engine_->Execute(*ctx_, "EXPLAIN " + sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    std::string out;
    if (r.HasValue()) {
      for (const Row& row : r.Value().Collect()) {
        out += row[0].AsString();
        out.push_back('\n');
      }
    }
    return out;
  }

  // True when the plan carries no per-row QueryExpression (the subquery was
  // lowered into a kApply and unnested by decorrelate.cpp).
  bool Unnested(const std::string& sql) {
    const std::string plan = Explain(sql);
    for (const char* marker : {"SCALAR_SUBQUERY(", "EXISTS(", " IN(...)",
                               "ANY(...)", "ALL(...)", "ARRAY_SUBQUERY("}) {
      if (plan.find(marker) != std::string::npos) {
        return false;
      }
    }
    return plan.find("rbo:apply_decorrelate") != std::string::npos;
  }

  std::unique_ptr<Database> db_;
  std::unique_ptr<TransactionContext> ctx_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(LogicalSubqueryEntryTest, CoalesceEvaluatesSubqueryOnlyForNullPrefix) {
  // id=1 would see two rows for k=10, but v=5 is not NULL so the subquery arm
  // is never demanded.
  const std::string sql =
      "SELECT id, COALESCE(v, (SELECT w FROM i WHERE i.k = o.k)) FROM o "
      "ORDER BY id";

  const std::string rows = Rows(sql);

  EXPECT_EQ(rows, "1|5;2|200;3|7;4|1");
  EXPECT_TRUE(Unnested(sql)) << Explain(sql);
}

TEST_F(LogicalSubqueryEntryTest, CoalesceRaisesWhenDemandedArmHasManyRows) {
  EXPECT_EQ(Rows("SELECT id, COALESCE(CASE WHEN id = 1 THEN NULL ELSE v END, "
                 "(SELECT w FROM i WHERE i.k = o.k)) FROM o ORDER BY id"),
            "ERROR");
}

TEST_F(LogicalSubqueryEntryTest, IfnullAndMultiArgCoalesceChainGuards) {
  const std::string ifnull_sql =
      "SELECT id, IFNULL(v, (SELECT MAX(w) FROM i WHERE i.k = o.k)) FROM o "
      "ORDER BY id";
  const std::string chain_sql =
      "SELECT id, COALESCE(CASE WHEN id IN (2, 4) THEN NULL ELSE v END, "
      "(SELECT w FROM i WHERE i.k = o.k AND i.w > 150), "
      "(SELECT COUNT(*) FROM i WHERE i.k = o.k)) FROM o ORDER BY id";

  const std::string ifnull_rows = Rows(ifnull_sql);
  const std::string chain_rows = Rows(chain_sql);

  EXPECT_EQ(ifnull_rows, "1|5;2|200;3|7;4|1");
  EXPECT_TRUE(Unnested(ifnull_sql)) << Explain(ifnull_sql);
  EXPECT_EQ(chain_rows, "1|5;2|200;3|7;4|0");
  EXPECT_TRUE(Unnested(chain_sql)) << Explain(chain_sql);
}

TEST_F(LogicalSubqueryEntryTest, IfEvaluatesOnlyTheTakenBranch) {
  // k=10 has two matches, but that row takes the ELSE arm; a NULL condition
  // also takes the ELSE arm.
  const std::string sql =
      "SELECT id, IF(k = 20 OR k = 30, (SELECT w FROM i WHERE i.k = o.k), "
      "(SELECT COUNT(*) FROM i WHERE i.k = o.k)) FROM o ORDER BY id";

  const std::string rows = Rows(sql);

  EXPECT_EQ(rows, "1|2;2|200;3|50;4|0");
  EXPECT_TRUE(Unnested(sql)) << Explain(sql);
  EXPECT_EQ(Rows("SELECT id, IF(k = 10, (SELECT w FROM i WHERE i.k = o.k), 0) "
                 "FROM o ORDER BY id"),
            "ERROR");
}

TEST_F(LogicalSubqueryEntryTest, ErrorCatchingCallsUnnestOnlyNonRaisingArms) {
  const std::string count_sql =
      "SELECT id, IFERROR((SELECT COUNT(*) FROM i WHERE i.k = o.k), -1), "
      "ISERROR(EXISTS(SELECT 1 FROM i WHERE i.k = o.k)) FROM o ORDER BY id";
  // A >1-row scalar subquery inside IFERROR must be caught per row, which an
  // Apply cannot do, so this statement must not be unnested.
  const std::string raising_sql =
      "SELECT id, IFERROR((SELECT w FROM i WHERE i.k = o.k), -1), "
      "NULLIFERROR((SELECT w FROM i WHERE i.k = o.k)) FROM o ORDER BY id";

  const std::string count_rows = Rows(count_sql);

  EXPECT_EQ(count_rows, "1|2|0;2|1|0;3|1|0;4|0|0");
  EXPECT_TRUE(Unnested(count_sql)) << Explain(count_sql);
  EXPECT_FALSE(Unnested(raising_sql)) << Explain(raising_sql);
}

TEST_F(LogicalSubqueryEntryTest, SafeArithmeticArgumentsAreEager) {
  const std::string sql =
      "SELECT id, SAFE_DIVIDE(v, (SELECT COUNT(*) FROM i WHERE i.k = o.k)) "
      "FROM o ORDER BY id";

  const std::string rows = Rows(sql);

  EXPECT_EQ(rows, "1|2.5;2|NULL;3|7;4|NULL");
  EXPECT_TRUE(Unnested(sql)) << Explain(sql);
}

TEST_F(LogicalSubqueryEntryTest, SubqueryBetweenSkipsUpperBoundWhenBelowLow) {
  // `(SELECT COUNT) BETWEEN 3 AND (...)` routes through __between; the upper
  // bound would raise for k=10 but `2 >= 3` is FALSE, so it is never demanded.
  const std::string skip_sql =
      "SELECT id FROM o WHERE (SELECT COUNT(*) FROM i WHERE i.k = o.k) "
      "BETWEEN 3 AND (SELECT w FROM i WHERE i.k = o.k) ORDER BY id";
  const std::string hit_sql =
      "SELECT id FROM o WHERE (SELECT COUNT(*) FROM i WHERE i.k = o.k) "
      "BETWEEN 1 AND (SELECT MAX(w) FROM i WHERE i.k = o.k) ORDER BY id";

  const std::string skip_rows = Rows(skip_sql);
  const std::string hit_rows = Rows(hit_sql);

  EXPECT_EQ(skip_rows, "");
  EXPECT_EQ(hit_rows, "1;2;3");
  EXPECT_EQ(Rows("SELECT id FROM o WHERE (SELECT COUNT(*) FROM i WHERE "
                 "i.k = o.k) BETWEEN 2 AND (SELECT w FROM i WHERE i.k = o.k)"),
            "ERROR");
}

TEST_F(LogicalSubqueryEntryTest, InListElementsAfterFirstAreDemandEvaluated) {
  const std::string max_sql =
      "SELECT id FROM o WHERE 1 IN (v, (SELECT COUNT(*) FROM i WHERE "
      "i.k = o.k)) ORDER BY id";
  const std::string raising_sql =
      "SELECT id FROM o WHERE 5 IN (v, (SELECT w FROM i WHERE i.k = o.k)) "
      "ORDER BY id";

  const std::string max_rows = Rows(max_sql);
  const std::string raising_rows = Rows(raising_sql);

  EXPECT_EQ(max_rows, "2;3;4");
  EXPECT_TRUE(Unnested(max_sql)) << Explain(max_sql);
  EXPECT_EQ(raising_rows, "1");
}

TEST_F(LogicalSubqueryEntryTest, HavingSubqueriesUnnestAfterAggregation) {
  const std::string scalar_sql =
      "SELECT k, COUNT(*) AS c FROM i GROUP BY k "
      "HAVING COUNT(*) >= (SELECT COUNT(*) FROM o WHERE o.k = i.k) "
      "ORDER BY k";
  const std::string exists_sql =
      "SELECT k, SUM(w) FROM i GROUP BY k "
      "HAVING NOT EXISTS(SELECT 1 FROM o WHERE o.k = i.k AND o.v IS NULL) "
      "ORDER BY k";
  const std::string in_sql =
      "SELECT k FROM i GROUP BY k HAVING MAX(w) > 150 "
      "OR k IN (SELECT k FROM o WHERE v = 5) ORDER BY k";

  const std::string scalar_rows = Rows(scalar_sql);
  const std::string exists_rows = Rows(exists_sql);
  const std::string in_rows = Rows(in_sql);

  EXPECT_EQ(scalar_rows, "10|2;20|1;30|1");
  EXPECT_TRUE(Unnested(scalar_sql)) << Explain(scalar_sql);
  EXPECT_EQ(exists_rows, "10|201;30|50");
  EXPECT_TRUE(Unnested(exists_sql)) << Explain(exists_sql);
  EXPECT_EQ(in_rows, "10;20");
  EXPECT_TRUE(Unnested(in_sql)) << Explain(in_sql);
}

TEST_F(LogicalSubqueryEntryTest, HavingFiltersBeforeSelectListSubqueries) {
  // Group k=10 would make the select-list scalar subquery see two rows, but
  // HAVING rejects it first.
  const std::string sql =
      "SELECT k, (SELECT w FROM i AS i2 WHERE i2.k = i.k) FROM i GROUP BY k "
      "HAVING COUNT(*) < (SELECT COUNT(*) + 1 FROM o WHERE o.k = i.k) "
      "ORDER BY k";

  const std::string rows = Rows(sql);

  EXPECT_EQ(rows, "20|200;30|50");
  EXPECT_TRUE(Unnested(sql)) << Explain(sql);
}

TEST_F(LogicalSubqueryEntryTest, OrderBySubqueriesUnnestForPlainAndGrouped) {
  const std::string plain_sql =
      "SELECT id FROM o ORDER BY (SELECT COUNT(*) FROM i WHERE i.k = o.k) "
      "DESC, id";
  const std::string topn_sql =
      "SELECT id, v FROM o ORDER BY (SELECT MAX(w) FROM i WHERE i.k = o.k) "
      "NULLS FIRST LIMIT 2";
  const std::string grouped_sql =
      "SELECT k, COUNT(*) FROM i GROUP BY k "
      "ORDER BY (SELECT MAX(v) FROM o WHERE o.k = i.k) NULLS LAST, k";

  const std::string plain_rows = Rows(plain_sql);
  const std::string topn_rows = Rows(topn_sql);
  const std::string grouped_rows = Rows(grouped_sql);

  EXPECT_EQ(plain_rows, "1;2;3;4");
  EXPECT_TRUE(Unnested(plain_sql)) << Explain(plain_sql);
  EXPECT_EQ(topn_rows, "4|1;3|7");
  EXPECT_TRUE(Unnested(topn_sql)) << Explain(topn_sql);
  EXPECT_EQ(grouped_rows, "10|2;30|1;20|1");
  EXPECT_TRUE(Unnested(grouped_sql)) << Explain(grouped_sql);
}

TEST_F(LogicalSubqueryEntryTest, InnerJoinOnSubqueriesUnnestLikeWhere) {
  const std::string scalar_sql =
      "SELECT o.id, i.w FROM o JOIN i ON o.k = i.k AND "
      "i.w = (SELECT MAX(w) FROM i AS i2 WHERE i2.k = o.k) ORDER BY o.id";
  const std::string exists_sql =
      "SELECT o.id, i.w FROM o JOIN i ON o.k = i.k AND "
      "EXISTS(SELECT 1 FROM o AS o2 WHERE o2.k = i.k AND o2.v > 5) "
      "ORDER BY o.id";
  // A LEFT JOIN after the inner join preserves exactly the inner join's rows,
  // so the ON subquery may still be evaluated above it.
  const std::string left_after_sql =
      "SELECT o.id, i.w, o3.v FROM o JOIN i ON o.k = i.k AND "
      "i.w IN (SELECT MAX(w) FROM i AS i3 GROUP BY k) "
      "LEFT JOIN o AS o3 ON o3.id = o.id + 1 ORDER BY o.id";

  const std::string scalar_rows = Rows(scalar_sql);
  const std::string exists_rows = Rows(exists_sql);
  const std::string left_after_rows = Rows(left_after_sql);

  EXPECT_EQ(scalar_rows, "1|101;2|200;3|50");
  EXPECT_TRUE(Unnested(scalar_sql)) << Explain(scalar_sql);
  EXPECT_EQ(exists_rows, "3|50");
  EXPECT_TRUE(Unnested(exists_sql)) << Explain(exists_sql);
  EXPECT_EQ(left_after_rows, "1|101|NULL;2|200|7;3|50|1");
  EXPECT_TRUE(Unnested(left_after_sql)) << Explain(left_after_sql);
}

TEST_F(LogicalSubqueryEntryTest, LateralDerivedTablesUnnestThroughApply) {
  const std::string agg_sql =
      "SELECT o.id, l.mw FROM o, LATERAL (SELECT MAX(w) AS mw FROM i "
      "WHERE i.k = o.k) AS l WHERE l.mw IS NULL OR l.mw > 60 ORDER BY o.id";
  const std::string left_topn_sql =
      "SELECT o.id, l.w FROM o LEFT JOIN LATERAL (SELECT w FROM i "
      "WHERE i.k = o.k ORDER BY w DESC LIMIT 1) AS l ON TRUE ORDER BY o.id";
  const std::string inner_on_sql =
      "SELECT o.id, l.w FROM o JOIN LATERAL (SELECT w FROM i "
      "WHERE i.k = o.k ORDER BY w LIMIT 2) AS l ON l.w > 60 "
      "ORDER BY o.id, l.w";

  const std::string agg_rows = Rows(agg_sql);
  const std::string left_topn_rows = Rows(left_topn_sql);
  const std::string inner_on_rows = Rows(inner_on_sql);

  EXPECT_EQ(agg_rows, "1|101;2|200;4|NULL");
  EXPECT_TRUE(Unnested(agg_sql)) << Explain(agg_sql);
  EXPECT_EQ(left_topn_rows, "1|101;2|200;3|50;4|NULL");
  EXPECT_TRUE(Unnested(left_topn_sql)) << Explain(left_topn_sql);
  EXPECT_EQ(inner_on_rows, "1|100;1|101;2|200");
  EXPECT_TRUE(Unnested(inner_on_sql)) << Explain(inner_on_sql);
}

TEST_F(LogicalSubqueryEntryTest, CorrelatedDerivedTableInsideSubquery) {
  const std::string sql =
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM (SELECT w FROM i "
      "WHERE i.k = o.k) AS d WHERE d.w > 150) ORDER BY id";

  const std::string rows = Rows(sql);

  EXPECT_EQ(rows, "2");
  EXPECT_TRUE(Unnested(sql)) << Explain(sql);
}

TEST_F(LogicalSubqueryEntryTest, NonRaisingMinMaxArmNeedsNoDemandGuard) {
  // MIN/MAX over one column cannot raise, so the CASE arm needs no demand
  // guard and unnests to a plain LEFT JOIN against the grouped aggregate
  // instead of a guarded magic-set domain.
  const std::string sql =
      "SELECT id, CASE WHEN v > 4 THEN (SELECT MAX(w) FROM i "
      "WHERE i.k = o.k) END, CASE WHEN v IS NULL THEN (SELECT MIN(w) FROM i "
      "WHERE i.k = o.k) END FROM o ORDER BY id";

  const std::string rows = Rows(sql);
  const std::string plan = Explain(sql);

  EXPECT_EQ(rows, "1|101|NULL;2|NULL|200;3|50|NULL;4|NULL|NULL");
  EXPECT_TRUE(Unnested(sql)) << plan;
  EXPECT_EQ(plan.find("djoin"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("magic"), std::string::npos) << plan;
}

TEST_F(LogicalSubqueryEntryTest, TopOnePerKeyUnnestsWithoutDomainSelfJoin) {
  // `ORDER BY ... LIMIT 1` per outer key: the equality binds the domain
  // column to i.k, so the plan ranks i per key directly instead of joining
  // i with DISTINCT(o.k) and re-joining o.
  const std::string sql =
      "SELECT id, (SELECT w FROM i WHERE i.k = o.k ORDER BY w DESC LIMIT 1) "
      "FROM o ORDER BY id";
  const std::string exists_sql =
      "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM (SELECT w FROM i "
      "WHERE i.k = o.k) AS d WHERE d.w > 150) ORDER BY id";

  const std::string rows = Rows(sql);
  const std::string plan = Explain(sql);
  const std::string exists_rows = Rows(exists_sql);
  const std::string exists_plan = Explain(exists_sql);

  EXPECT_EQ(rows, "1|101;2|200;3|50;4|NULL");
  EXPECT_TRUE(Unnested(sql)) << plan;
  EXPECT_EQ(plan.find("djoin"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("Distinct"), std::string::npos) << plan;
  EXPECT_EQ(exists_rows, "2");
  EXPECT_EQ(exists_plan.find("djoin"), std::string::npos) << exists_plan;
}

TEST_F(LogicalSubqueryEntryTest, ForeignKeyAndSelfSemiAntiJoinsEliminate) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  for (const char* sql : {
           "CREATE TABLE fk_dim (id INT64 PRIMARY KEY, name STRING);",
           "CREATE TABLE fk_fact (fid INT64 PRIMARY KEY, "
           "did INT64 REFERENCES fk_dim(id), amt INT64);",
           "INSERT INTO fk_dim VALUES (1, 'a'), (2, 'b'), (3, 'c');",
           "INSERT INTO fk_fact VALUES (10, 1, 5), (11, 2, 6), (12, NULL, 7), "
           "(13, 1, 8);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());
  const std::string fk_semi =
      "SELECT fid FROM fk_fact f WHERE EXISTS (SELECT 1 FROM fk_dim d "
      "WHERE d.id = f.did) ORDER BY fid";
  const std::string fk_anti =
      "SELECT fid FROM fk_fact f WHERE NOT EXISTS (SELECT 1 FROM fk_dim d "
      "WHERE d.id = f.did) ORDER BY fid";
  const std::string self_semi =
      "SELECT fid FROM fk_fact f WHERE EXISTS (SELECT 1 FROM fk_fact g "
      "WHERE g.did = f.did) ORDER BY fid";
  const std::string self_anti =
      "SELECT fid FROM fk_fact f WHERE NOT EXISTS (SELECT 1 FROM fk_fact g "
      "WHERE g.did = f.did) ORDER BY fid";

  const std::string fk_semi_rows = Rows(fk_semi);
  const std::string fk_anti_rows = Rows(fk_anti);
  const std::string self_semi_rows = Rows(self_semi);
  const std::string self_anti_rows = Rows(self_anti);

  EXPECT_EQ(fk_semi_rows, "10;11;13");
  EXPECT_EQ(fk_anti_rows, "12");
  EXPECT_EQ(self_semi_rows, "10;11;13");
  EXPECT_EQ(self_anti_rows, "12");
  for (const std::string& sql : {fk_semi, fk_anti}) {
    const std::string plan = Explain(sql);
    EXPECT_EQ(plan.find("fk_dim"), std::string::npos) << plan;
  }
  for (const std::string& sql : {self_semi, self_anti}) {
    const std::string plan = Explain(sql);
    EXPECT_EQ(plan.find("Semi"), std::string::npos) << plan;
    EXPECT_EQ(plan.find("Anti"), std::string::npos) << plan;
  }
}

TEST_F(LogicalSubqueryEntryTest, ArraySubqueryUnnestsThroughApply) {
  // Expression item `w * 2` and non-equi/filtered bodies bypass AST-level
  // LiftCollections and enter LowerSelectToLogicalNode's kApply path.
  const std::string sql =
      "SELECT id, ARRAY_LENGTH(ARRAY(SELECT w * 2 FROM i WHERE i.k = o.k)), "
      "ARRAY_LENGTH(ARRAY(SELECT w + 1 FROM i WHERE i.k = o.k AND w > 100)) "
      "FROM o ORDER BY id";
  const std::string empty_sql =
      "SELECT id, ARRAY(SELECT w + 1 FROM i WHERE i.k = o.k AND w > 500) "
      "FROM o ORDER BY id";

  const std::string rows = Rows(sql);
  const std::string empty_rows = Rows(empty_sql);

  EXPECT_EQ(rows, "1|2|1;2|1|1;3|1|0;4|0|0");
  EXPECT_EQ(empty_rows,
            "1|ARRAY<INT64>[];2|ARRAY<INT64>[];"
            "3|ARRAY<INT64>[];4|ARRAY<INT64>[]");
  EXPECT_TRUE(Unnested(sql)) << Explain(sql);
  EXPECT_TRUE(Unnested(empty_sql)) << Explain(empty_sql);
}

TEST_F(LogicalSubqueryEntryTest, PredicatePullUpDropsRedundantParentFilter) {
  const std::string agg_sql =
      "SELECT k, COUNT(*) FROM i WHERE k > 10 GROUP BY k HAVING k > 10 "
      "ORDER BY k";
  const std::string limit_sql =
      "SELECT k FROM (SELECT k, w FROM i WHERE k > 10 LIMIT 5) "
      "WHERE k > 10 ORDER BY k";
  const std::string agg_limit_sql =
      "SELECT k FROM (SELECT k, COUNT(*) AS c FROM i WHERE k > 10 GROUP BY k "
      "LIMIT 5) WHERE k > 10 ORDER BY k";

  EXPECT_EQ(Rows(agg_sql), "20|1;30|1");
  EXPECT_EQ(Rows(limit_sql), "20;30");
  EXPECT_EQ(Rows(agg_limit_sql), "20;30");
  // LIMIT blocks filter pushdown, so dropping the outer filter on agg_limit_sql
  // requires pulling `k > 10` up through both GROUP BY and LIMIT.
  for (const std::string& sql : {agg_sql, limit_sql, agg_limit_sql}) {
    const std::string plan = Explain(sql);
    const size_t first_sel = plan.find("Selection:");
    EXPECT_NE(first_sel, std::string::npos) << sql << "\n" << plan;
    EXPECT_EQ(plan.find("Selection:", first_sel + 1), std::string::npos)
        << sql << "\n"
        << plan;
  }
}

TEST_F(LogicalSubqueryEntryTest, CheckConstraintDropsTautologyRespectsNull) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  for (const char* sql : {
           "CREATE TABLE ck_nn (id INT64 PRIMARY KEY, x INT64 NOT NULL, "
           "CHECK (x > 0));",
           "INSERT INTO ck_nn VALUES (1, 10), (2, 20);",
           "CREATE TABLE ck_null (id INT64 PRIMARY KEY, x INT64, "
           "CHECK (x > 0));",
           "INSERT INTO ck_null VALUES (1, 10), (2, NULL);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());
  const std::string taut_sql = "SELECT id FROM ck_nn WHERE x >= 0 ORDER BY id";
  const std::string keep_sql = "SELECT id FROM ck_null WHERE x > 0 ORDER BY id";
  const std::string null_or_sql =
      "SELECT id FROM ck_null WHERE x IS NULL OR x >= 0 ORDER BY id";

  EXPECT_EQ(Rows(taut_sql), "1;2");
  EXPECT_EQ(Rows(keep_sql), "1");
  EXPECT_EQ(Rows(null_or_sql), "1;2");
  const std::string taut_plan = Explain(taut_sql);
  EXPECT_EQ(taut_plan.find("Selection:"), std::string::npos) << taut_plan;
  const std::string keep_plan = Explain(keep_sql);
  EXPECT_NE(keep_plan.find("x > 0"), std::string::npos) << keep_plan;
}

TEST_F(LogicalSubqueryEntryTest,
       CteWithHavingScalarSubqueryReferencingSiblingCte) {
  // i sums: k=10 -> 201, k=20 -> 200, k=30 -> 50. max=201, 0.5*201=100.5.
  const std::string sql =
      "WITH max_s AS ("
      "  SELECT MAX(s) AS m FROM (SELECT k, SUM(w) AS s FROM i GROUP BY k) x"
      "), best AS ("
      "  SELECT k, SUM(w) AS s FROM i GROUP BY k "
      "  HAVING SUM(w) > 0.5 * (SELECT * FROM max_s)"
      ") SELECT k, s FROM best ORDER BY k";
  const std::string empty_sibling_sql =
      "WITH max_s AS (SELECT w FROM i WHERE k = 999), "
      "best AS ("
      "  SELECT k, SUM(w) AS s FROM i GROUP BY k "
      "  HAVING SUM(w) > (SELECT * FROM max_s)"
      ") SELECT k, s FROM best ORDER BY k";
  const std::string dup_sibling_sql =
      "WITH multi AS (SELECT w FROM i WHERE k = 10), "
      "best AS ("
      "  SELECT k, SUM(w) AS s FROM i GROUP BY k "
      "  HAVING SUM(w) > (SELECT * FROM multi)"
      ") SELECT k FROM best";

  EXPECT_EQ(Rows(sql), "10|201;20|200");
  EXPECT_TRUE(Unnested(sql)) << Explain(sql);
  EXPECT_EQ(Rows(empty_sibling_sql), "");
  EXPECT_TRUE(Unnested(empty_sibling_sql)) << Explain(empty_sibling_sql);
  EXPECT_EQ(Rows(dup_sibling_sql), "ERROR");
}

TEST_F(LogicalSubqueryEntryTest,
       CteDerivedAndSetOpBranchesLowerSubqueriesAndShareCtes) {
  // Exercises cte_opts, sub_opts, and br_opts together (Q23a shape).
  const std::string q23_shape =
      "WITH high_k AS ("
      "  SELECT k, COUNT(*) AS cnt FROM i GROUP BY k HAVING COUNT(*) >= 1"
      "), max_w AS ("
      "  SELECT MAX(w) AS mw FROM i"
      "), best AS ("
      "  SELECT k, SUM(w) AS s FROM i GROUP BY k "
      "  HAVING SUM(w) > 0.5 * (SELECT * FROM max_w)"
      ") "
      "SELECT SUM(val) FROM ("
      "  SELECT id * 1 AS val FROM o WHERE k IN (SELECT k FROM high_k) "
      "    AND k IN (SELECT k FROM best) "
      "  UNION ALL "
      "  SELECT id * 10 AS val FROM o WHERE k IN (SELECT k FROM high_k) "
      "    AND k IN (SELECT k FROM best)"
      ") y";
  const std::string nested_exists_cte =
      "WITH max_w AS (SELECT MAX(w) AS mw FROM i), "
      "top_o AS ("
      "  SELECT o.id FROM o WHERE EXISTS ("
      "    SELECT 1 FROM i WHERE i.k = o.k AND i.w >= "
      "      0.5 * (SELECT * FROM max_w))"
      ") SELECT id FROM top_o ORDER BY id";
  const std::string not_in_null_sql =
      "WITH keys AS (SELECT k FROM o WHERE id IN (1, 4)), "
      "kept AS (SELECT k FROM i WHERE k NOT IN (SELECT k FROM keys)) "
      "SELECT k FROM kept ORDER BY k";
  const std::string select_sq_sql =
      "WITH sib AS (SELECT k, MAX(w) AS mw FROM i GROUP BY k), "
      "c AS (SELECT o.id, (SELECT mw FROM sib WHERE sib.k = o.k) AS mw FROM o) "
      "SELECT id, mw FROM c ORDER BY id";

  // best yields k=10 (201) and k=20 (200), matching o.id 1 and 2.
  // (1 + 2) + (10 + 20) = 33.
  EXPECT_EQ(Rows(q23_shape), "33");
  const std::string plan = Explain(q23_shape);
  EXPECT_TRUE(Unnested(q23_shape)) << plan;
  EXPECT_EQ(plan.find("call=%"), std::string::npos) << plan;
  EXPECT_NE(plan.find("SharedCte"), std::string::npos) << plan;
  EXPECT_EQ(Rows(nested_exists_cte), "1;2");
  EXPECT_TRUE(Unnested(nested_exists_cte)) << Explain(nested_exists_cte);
  EXPECT_EQ(Rows(not_in_null_sql), "");
  EXPECT_TRUE(Unnested(not_in_null_sql)) << Explain(not_in_null_sql);
  EXPECT_EQ(Rows(select_sq_sql), "1|101;2|200;3|50;4|NULL");
  EXPECT_TRUE(Unnested(select_sq_sql)) << Explain(select_sq_sql);
}

TEST_F(LogicalSubqueryEntryTest,
       CteSubqueryRespectsDemandGuardErrorCatchShadowingAndVolatility) {
  const std::string guarded_sql =
      "WITH c AS ("
      "  SELECT id, COALESCE(v, (SELECT w FROM i WHERE i.k = o.k)) AS r FROM o"
      ") SELECT id, r FROM c ORDER BY id";
  const std::string iferror_sql =
      "WITH c AS ("
      "  SELECT id, IFERROR((SELECT w FROM i WHERE i.k = o.k), -1) AS r FROM o"
      ") SELECT id, r FROM c ORDER BY id";
  const std::string shadow_sql =
      "WITH i AS (SELECT 10 AS k, 999 AS w FROM o WHERE id = 1), "
      "c AS (SELECT o.id, (SELECT w FROM i WHERE i.k = o.k) AS w FROM o) "
      "SELECT id, w FROM c ORDER BY id";
  const std::string volatile_sql =
      "WITH c AS ("
      "  SELECT id FROM o WHERE EXISTS ("
      "    SELECT 1 FROM i WHERE i.k = o.k AND RAND() >= 0.0)"
      ") SELECT id FROM c ORDER BY id";
  const std::string corr_derived_in_sq =
      "SELECT o.id FROM o WHERE EXISTS ("
      "  SELECT 1 FROM ("
      "    SELECT k FROM i WHERE k IN (SELECT k FROM i WHERE w >= 100)"
      "  ) d WHERE d.k = o.k"
      ") ORDER BY o.id";

  EXPECT_EQ(Rows(guarded_sql), "1|5;2|200;3|7;4|1");
  EXPECT_TRUE(Unnested(guarded_sql)) << Explain(guarded_sql);
  EXPECT_EQ(Rows(iferror_sql), "1|-1;2|200;3|50;4|NULL");
  EXPECT_EQ(Rows(shadow_sql), "1|999;2|NULL;3|NULL;4|NULL");
  EXPECT_TRUE(Unnested(shadow_sql)) << Explain(shadow_sql);
  EXPECT_EQ(Rows(volatile_sql), "1;2;3");
  EXPECT_EQ(Rows(corr_derived_in_sq), "1;2");
  EXPECT_TRUE(Unnested(corr_derived_in_sq)) << Explain(corr_derived_in_sq);
}

}  // namespace

}  // namespace tinylamb
