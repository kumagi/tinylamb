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
#include "plan/plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/logical_plan_builder.hpp"
#include "query/plan_cache.hpp"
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

  // Returns the formatted error string (empty when the statement succeeds).
  std::string ErrorOf(const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    if (!r.HasValue()) {
      return engine_->LastError().empty() ? ToString(r.GetStatus())
                                          : engine_->LastError();
    }
    Row row;
    while (r.Value().Next(&row)) {
    }
    const Status st = r.Value().GetStatus();
    if (st.ok()) {
      return {};
    }
    return std::string(ToString(st.GetCode())) + ": " +
           std::string(st.GetMessage());
  }

  std::string ExplainAnalyze(const std::string& sql) {
    auto r = engine_->Execute(*ctx_, "EXPLAIN ANALYZE " + sql);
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

  std::vector<std::string> ColumnNames() const {
    return engine_->ResultColumnNames();
  }

  StatusOr<Plan> TryLowerLogical(const std::string& sql) {
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
    if (!parsed.ok) {
      return StatusError(StatusCode::kInvalidArgument, parsed.error);
    }
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    if (!ast.HasValue()) {
      return ast.GetStatus();
    }
    auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
    if (!visited.HasValue()) {
      return visited.GetStatus();
    }
    auto stmt = std::move(visited).MoveValue();
    if (stmt == nullptr || stmt->Type() != StatementType::kSelect) {
      return StatusError(StatusCode::kInvalidArgument, "not a SELECT");
    }
    return TryOptimizeLogicalSelect(static_cast<const SelectStatement&>(*stmt),
                                    db_.get(), nullptr, *ctx_,
                                    OptimizerOptions::Default());
  }

  bool LowersViaLogicalPlanBuilder(const std::string& sql) {
    auto plan_or = TryLowerLogical(sql);
    return plan_or.HasValue() && plan_or.Value() != nullptr;
  }

  // True when the plan carries no per-row QueryExpression or HighIR call
  // region (including uncorrelated scalars lowered directly via CrossJoin).
  bool HasNoCallRegion(const std::string& sql, bool analyze = true) {
    const std::string plan = analyze ? ExplainAnalyze(sql) : Explain(sql);
    for (const char* marker :
         {"call=%", "SCALAR_SUBQUERY(", "EXISTS(", " IN(...)", "ANY(...)",
          "ALL(...)", "ARRAY_SUBQUERY("}) {
      if (plan.find(marker) != std::string::npos) {
        return false;
      }
    }
    return true;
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

TEST_F(LogicalSubqueryEntryTest, ScalarAggregateEstimatesAfterEmptyAnalyze) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  ASSERT_EQ(ErrorOf("CREATE TABLE t (k INT64)"), "");
  ASSERT_EQ(ErrorOf("ANALYZE t"), "");
  ASSERT_EQ(ErrorOf("INSERT INTO t VALUES (1), (2), (3)"), "");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  for (const std::string agg : {"MIN(k)", "MAX(k)", "SUM(k)", "COUNT(*)"}) {
    SCOPED_TRACE(agg);
    const std::string sql =
        "SELECT * FROM (SELECT " + agg + " AS n FROM t) a WHERE n > 0";
    const auto plan = TryLowerLogical(sql);

    ASSERT_TRUE(plan.HasValue());
    ASSERT_NE(plan.Value(), nullptr);
    // EXPLAIN rounds positive fractional estimates to the nearest integer.
    EXPECT_GT(plan.Value()->ExplainInfo().estimated_rows.value_or(0.0), 0.0);
    EXPECT_EQ(plan.Value()->EmitRowCount(), 1U);
    EXPECT_NE(ExplainAnalyze(sql).find("Actual Rows: 1"), std::string::npos);
  }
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

TEST_F(LogicalSubqueryEntryTest,
       PairedThrowingUncorrScalarSubqueriesPreserveSemanticsAndCache) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  for (const char* sql : {
           "CREATE TABLE sq_o (m INT64);",
           "INSERT INTO sq_o VALUES (5), (6), (10), (13), (20);",
           "CREATE TABLE sq_o1 (m INT64);",
           "INSERT INTO sq_o1 VALUES (10);",
           "CREATE TABLE sq_empty_o (m INT64);",
           "CREATE TABLE sq_d (y INT64, x INT64);",
           "INSERT INTO sq_d VALUES (2000, 9), (2000, 9), (2001, 5), "
           "(2002, 100), (2003, 1), (2004, 1), (2004, 2), "
           "(2005, 9223372036854775807), (2006, 0), (2007, NULL), "
           "(2007, NULL), (2008, 1), (2008, 2), "
           "(2008, 9223372036854775807);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  const std::string between_2000 =
      "SELECT m FROM sq_o WHERE m BETWEEN "
      "(SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2000) AND "
      "(SELECT DISTINCT x + 4 FROM sq_d WHERE y = 2000) ORDER BY m";
  const std::string between_2001 =
      "SELECT m FROM sq_o WHERE m BETWEEN "
      "(SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2001) AND "
      "(SELECT DISTINCT x + 4 FROM sq_d WHERE y = 2001) ORDER BY m";

  // PlanCache hit on repeated run and accurate replay with different literals.
  EXPECT_EQ(Rows(between_2000), "10;13");
  const uint64_t hits_before = PlanCacheStats().hits.load();
  const uint64_t replays_before = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(between_2000), "10;13");
  EXPECT_GT(PlanCacheStats().hits.load(), hits_before);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before);
  EXPECT_EQ(Rows(between_2001), "6");
  EXPECT_TRUE(HasNoCallRegion(between_2000)) << ExplainAnalyze(between_2000);
  EXPECT_TRUE(HasNoCallRegion(between_2001)) << ExplainAnalyze(between_2001);

  // Empty outer table must never raise for single or paired throwing scalars.
  const std::string empty_single_aliased =
      "SELECT m FROM sq_empty_o WHERE m >= "
      "(SELECT DISTINCT x + 1 AS v FROM sq_d WHERE y = 2005)";
  const std::string empty_single_unnamed =
      "SELECT m FROM sq_empty_o WHERE m >= "
      "(SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2005)";
  const std::string empty_pair =
      "SELECT m FROM sq_empty_o WHERE m BETWEEN "
      "(SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2005) AND "
      "(SELECT DISTINCT 1 / x FROM sq_d WHERE y = 2006)";
  EXPECT_EQ(Rows(empty_single_aliased), "");
  EXPECT_EQ(Rows(empty_single_unnamed), "");
  EXPECT_EQ(Rows(empty_pair), "");
  EXPECT_TRUE(HasNoCallRegion(empty_single_aliased))
      << ExplainAnalyze(empty_single_aliased);
  EXPECT_TRUE(HasNoCallRegion(empty_single_unnamed))
      << ExplainAnalyze(empty_single_unnamed);
  EXPECT_TRUE(HasNoCallRegion(empty_pair)) << ExplainAnalyze(empty_pair);

  // Clean FALSE or NULL sibling conjuncts suppress errors in either position.
  EXPECT_EQ(Rows("SELECT m FROM sq_o1 WHERE "
                 "m >= (SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2005) AND "
                 "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 2003)"),
            "");
  EXPECT_EQ(Rows("SELECT m FROM sq_o1 WHERE "
                 "m >= (SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2002) AND "
                 "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 2005)"),
            "");
  EXPECT_EQ(Rows("SELECT m FROM sq_o1 WHERE "
                 "m >= (SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2005) AND "
                 "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 9999)"),
            "");
  EXPECT_EQ(Rows("SELECT m FROM sq_o1 WHERE "
                 "m >= (SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2004) AND "
                 "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 9999)"),
            "");
  EXPECT_EQ(Rows("SELECT m FROM sq_o1 WHERE "
                 "m >= (SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2007) AND "
                 "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 2002)"),
            "");
  EXPECT_EQ(Rows("SELECT m FROM sq_o1 WHERE "
                 "m >= (SELECT DISTINCT x FROM sq_d WHERE y = 2004) AND "
                 "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 2003)"),
            "");

  // Exact left-to-right error ordering when no conjunct rejects the row.
  const std::string err_ovf_then_multi =
      "SELECT m FROM sq_o1 WHERE "
      "m >= (SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2005) AND "
      "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 2004)";
  const std::string err_multi_then_ovf =
      "SELECT m FROM sq_o1 WHERE "
      "m >= (SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2004) AND "
      "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 2005)";
  const std::string err_ovf_then_div0 =
      "SELECT m FROM sq_o1 WHERE "
      "m >= (SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2005) AND "
      "m <= (SELECT DISTINCT 1 / x FROM sq_d WHERE y = 2006)";
  const std::string err_div0_then_ovf =
      "SELECT m FROM sq_o1 WHERE "
      "m >= (SELECT DISTINCT 1 / x FROM sq_d WHERE y = 2006) AND "
      "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 2005)";
  const std::string err_bare_multi_then_ovf =
      "SELECT m FROM sq_o1 WHERE "
      "m >= (SELECT DISTINCT x FROM sq_d WHERE y = 2004) AND "
      "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 2005)";
  const std::string err_multi_then_max_ovf =
      "SELECT m FROM sq_o1 WHERE "
      "m >= (SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2004) AND "
      "m <= (SELECT MAX(x) + 1 FROM sq_d WHERE y = 2005)";
  const std::string err_mix_proj_before_multi =
      "SELECT m FROM sq_o1 WHERE "
      "m >= (SELECT DISTINCT x + 1 FROM sq_d WHERE y = 2008) AND "
      "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 2002)";
  const std::string err_null_arg_throw =
      "SELECT m FROM sq_o1 WHERE "
      "m >= (SELECT DISTINCT IF(x IS NULL, 1 / 0, x) FROM sq_d "
      "      WHERE y = 2007) AND "
      "m <= (SELECT DISTINCT x + 3 FROM sq_d WHERE y = 2002)";

  EXPECT_NE(ErrorOf(err_ovf_then_multi).find("integer overflow"),
            std::string::npos);
  EXPECT_NE(ErrorOf(err_multi_then_ovf)
                .find("Scalar subquery produced more than one row"),
            std::string::npos);
  EXPECT_NE(ErrorOf(err_ovf_then_div0).find("integer overflow"),
            std::string::npos);
  EXPECT_NE(ErrorOf(err_div0_then_ovf).find("division by zero"),
            std::string::npos);
  EXPECT_NE(ErrorOf(err_bare_multi_then_ovf)
                .find("Scalar subquery produced more than one row"),
            std::string::npos);
  EXPECT_NE(ErrorOf(err_multi_then_max_ovf)
                .find("Scalar subquery produced more than one row"),
            std::string::npos);
  EXPECT_NE(ErrorOf(err_mix_proj_before_multi).find("integer overflow"),
            std::string::npos);
  EXPECT_NE(ErrorOf(err_null_arg_throw).find("division by zero"),
            std::string::npos);
  for (const std::string& sql :
       {err_ovf_then_multi, err_multi_then_ovf, err_ovf_then_div0,
        err_div0_then_ovf, err_bare_multi_then_ovf, err_multi_then_max_ovf,
        err_mix_proj_before_multi, err_null_arg_throw}) {
    EXPECT_TRUE(HasNoCallRegion(sql, /*analyze=*/false)) << Explain(sql);
  }
}

TEST_F(LogicalSubqueryEntryTest,
       DeferredUncorrScalarInOrLhsPreservesErrorOrder) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  for (const char* sql : {
           "CREATE TABLE or_o (a INT64, b INT64);",
           "INSERT INTO or_o VALUES (1, 1);",
           "CREATE TABLE or_empty (a INT64, b INT64);",
           "CREATE TABLE or_zero (x INT64);",
           "INSERT INTO or_zero VALUES (0);",
           "CREATE TABLE or_two (x INT64);",
           "INSERT INTO or_two VALUES (1), (2);",
           "CREATE TABLE or_ok (x INT64);",
           "INSERT INTO or_ok VALUES (1);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  const std::vector<std::string> div0_templates = {
      "SELECT a FROM %T% WHERE "
      "(a = (SELECT DISTINCT 1 / x FROM or_zero)) OR (b = 1)",
      "SELECT a FROM %T% WHERE "
      "(a = (SELECT DISTINCT 1 / x AS v FROM or_zero)) OR (b = 1)",
      "SELECT a FROM %T% WHERE "
      "((a = (SELECT DISTINCT 1 / x FROM or_zero)) OR (b = 1)) AND (a = 1)",
      "SELECT a FROM %T% WHERE "
      "(COALESCE((SELECT DISTINCT 1 / x FROM or_zero), 1) = 1) OR (b = 1)",
      "SELECT a FROM %T% WHERE "
      "CASE WHEN (SELECT DISTINCT 1 / x FROM or_zero) = 1 THEN 1 ELSE 0 END "
      "= 1 OR b = 1",
      "SELECT a FROM %T% WHERE "
      "IF((SELECT DISTINCT 1 / x FROM or_zero) = 1, 1, 0) = 1 OR b = 1",
      "SELECT a FROM %T% WHERE "
      "(SAFE_ADD(a, (SELECT DISTINCT 1 / x FROM or_zero)) = 1) OR (b = 1)",
      "SELECT a FROM %T% WHERE "
      "((SELECT DISTINCT 1 / x FROM or_zero) IN (1, 2)) OR (b = 1)",
      "SELECT a FROM %T% WHERE "
      "(a = (SELECT DISTINCT 1 / x FROM or_zero)) OR "
      "(a = (SELECT DISTINCT x FROM or_two))",
  };
  for (const std::string& tmpl : div0_templates) {
    auto instantiate = [&](const char* tbl) {
      std::string s = tmpl;
      s.replace(s.find("%T%"), 3, tbl);
      return s;
    };
    const std::string non_empty = instantiate("or_o");
    const std::string empty = instantiate("or_empty");
    EXPECT_NE(ErrorOf(non_empty).find("division by zero"), std::string::npos)
        << non_empty << " -> " << ErrorOf(non_empty);
    EXPECT_EQ(Rows(empty), "") << empty;
  }

  // Tolerant sibling conjunct FALSE still suppresses the OR-LHS error, and a
  // pure RHS still matches when the LHS evaluates cleanly to FALSE.
  EXPECT_EQ(Rows("SELECT a FROM or_o WHERE "
                 "((a = (SELECT DISTINCT 1 / x FROM or_zero)) OR (b = 1)) "
                 "AND (a = 999)"),
            "");
  EXPECT_EQ(Rows("SELECT a FROM or_o WHERE "
                 "(a = (SELECT DISTINCT x + 1 FROM or_ok)) OR (b = 1)"),
            "1");
  // Left-to-right error order when an eager sibling before the scalar throws.
  EXPECT_NE(ErrorOf("SELECT a FROM or_o WHERE "
                    "1 / (a - 1) = (SELECT DISTINCT 9223372036854775807 + x "
                    "FROM or_ok) AND a <= (SELECT DISTINCT x + 10 FROM or_ok)")
                .find("division by zero"),
            std::string::npos);
}

TEST_F(LogicalSubqueryEntryTest, UnnamedDistinctExpressionSubqueriesUnnest) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  for (const char* sql : {
           "CREATE TABLE ud_t (a INT64, b INT64);",
           "INSERT INTO ud_t VALUES (10, 5), (10, 5), (20, 3);",
           "CREATE TABLE ud_empty (a INT64);",
           "CREATE TABLE ud_nulls (a INT64);",
           "INSERT INTO ud_nulls VALUES (NULL), (NULL);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  const std::string in_sql =
      "SELECT id FROM o WHERE k IN (SELECT DISTINCT a * 2 FROM ud_t) "
      "ORDER BY id";
  const std::string select_sql =
      "SELECT id, (SELECT DISTINCT a + b FROM ud_t WHERE a = 10) "
      "FROM o ORDER BY id";
  const std::string two_col_scalar =
      "SELECT id FROM o WHERE v = "
      "(SELECT DISTINCT a - b FROM ud_t WHERE a = 10) ORDER BY id";
  const std::string const_empty_pair =
      "SELECT id FROM o WHERE "
      "id >= (SELECT DISTINCT 1 / 0 FROM ud_empty) AND "
      "id <= (SELECT DISTINCT 10 FROM ud_t) ORDER BY id";
  const std::string const_null_select =
      "SELECT id, (SELECT DISTINCT a + 1 FROM ud_nulls) FROM o ORDER BY id";
  const std::string const_nonempty_err =
      "SELECT id FROM o WHERE "
      "id >= (SELECT DISTINCT 1 / 0 FROM ud_t) AND "
      "id <= (SELECT DISTINCT 10 FROM ud_t)";
  const std::string array_sql =
      "SELECT ARRAY_LENGTH(ARRAY(SELECT DISTINCT a + b FROM ud_t WHERE a = 10))"
      " FROM o WHERE id = 1";

  EXPECT_EQ(Rows(in_sql), "2");
  EXPECT_EQ(Rows(select_sql), "1|15;2|15;3|15;4|15");
  EXPECT_EQ(Rows(two_col_scalar), "1");
  EXPECT_EQ(Rows(const_empty_pair), "");
  EXPECT_EQ(Rows(const_null_select), "1|NULL;2|NULL;3|NULL;4|NULL");
  EXPECT_EQ(Rows(array_sql), "1");
  EXPECT_NE(ErrorOf(const_nonempty_err).find("division by zero"),
            std::string::npos);

  for (const std::string& sql :
       {in_sql, select_sql, two_col_scalar, const_empty_pair, const_null_select,
        array_sql}) {
    EXPECT_TRUE(HasNoCallRegion(sql)) << sql << "\n" << ExplainAnalyze(sql);
  }
  EXPECT_TRUE(HasNoCallRegion(const_nonempty_err, /*analyze=*/false))
      << Explain(const_nonempty_err);
}

TEST_F(LogicalSubqueryEntryTest, ShortCircuitGuardsNestedComparisonErrors) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  ASSERT_EQ(ErrorOf("CREATE TABLE outer_t (x INT64)"), "");
  ASSERT_EQ(ErrorOf("INSERT INTO outer_t VALUES (0)"), "");
  ASSERT_EQ(ErrorOf("CREATE TABLE t (id INT64)"), "");
  ASSERT_EQ(ErrorOf("INSERT INTO t VALUES (1)"), "");
  ASSERT_EQ(ErrorOf("CREATE TABLE u (s VARCHAR)"), "");
  ASSERT_EQ(ErrorOf("INSERT INTO u VALUES ('not_an_int')"), "");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  for (const std::string op : {"IN", "NOT IN", "< ALL", "= ANY"}) {
    SCOPED_TRACE(op);
    const std::string scalar =
        "(SELECT COUNT(*) FROM t WHERE t.id " + op + " (SELECT u.s FROM u))";

    EXPECT_EQ(Rows("SELECT CASE WHEN outer_t.x = 0 THEN 0 ELSE " + scalar +
                   " END FROM outer_t"),
              "0");
    EXPECT_EQ(Rows("SELECT x FROM outer_t WHERE x = 0 OR " + scalar + " > 0"),
              "0");
    EXPECT_NE(ErrorOf("SELECT CASE WHEN outer_t.x = 1 THEN 0 ELSE " + scalar +
                      " END FROM outer_t")
                  .find("InvalidArgument"),
              std::string::npos);
  }
}

TEST_F(LogicalSubqueryEntryTest, ShortCircuitGuardsInferredComparisonDomains) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  ASSERT_EQ(ErrorOf("CREATE TABLE outer_t (x INT64)"), "");
  ASSERT_EQ(ErrorOf("INSERT INTO outer_t VALUES (0)"), "");
  ASSERT_EQ(ErrorOf("CREATE TABLE tc1 (id INT64, s VARCHAR COLLATE 'und:ci')"),
            "");
  ASSERT_EQ(ErrorOf("INSERT INTO tc1 VALUES (1, 'a')"), "");
  ASSERT_EQ(ErrorOf("CREATE TABLE tc2 (id INT64, s VARCHAR COLLATE 'binary')"),
            "");
  ASSERT_EQ(ErrorOf("INSERT INTO tc2 VALUES (1, 'a')"), "");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  for (const std::string comparison :
       {"tc1 WHERE tc1.s IN (SELECT MIN(tc2.s) FROM tc2)",
        "tc1 WHERE tc1.s NOT IN (SELECT MAX(tc2.s) FROM tc2)",
        "tc1 WHERE tc1.s < ALL (SELECT COALESCE(CAST(NULL AS VARCHAR), tc2.s) "
        "FROM tc2)",
        "tc1 WHERE tc1.s = ANY (SELECT CASE WHEN id = 1 THEN s ELSE CAST(NULL "
        "AS VARCHAR) END FROM tc2)",
        // Mixed tags give no static collation. Neither side's schema is a
        // proof.
        "tc1 WHERE tc1.s IN (SELECT IF(id=1, s, 'b') FROM tc2)",
        "tc1 WHERE tc1.s IN (WITH c AS (SELECT id, IF(id=1, s, 'b') AS v FROM "
        "tc2) SELECT v FROM c)",
        "(SELECT IF(id=1, s, 'b') AS v FROM tc1) d WHERE d.v IN (SELECT s FROM "
        "tc2)"}) {
    SCOPED_TRACE(comparison);
    const std::string scalar = "(SELECT COUNT(*) FROM " + comparison + ")";

    EXPECT_EQ(Rows("SELECT CASE WHEN outer_t.x = 0 THEN 0 ELSE " + scalar +
                   " END FROM outer_t"),
              "0");
    EXPECT_EQ(Rows("SELECT x FROM outer_t WHERE x = 0 OR " + scalar + " > 0"),
              "0");
    EXPECT_NE(ErrorOf("SELECT CASE WHEN outer_t.x = 1 THEN 0 ELSE " + scalar +
                      " END FROM outer_t")
                  .find("Collation conflict"),
              std::string::npos);
  }
}

TEST_F(LogicalSubqueryEntryTest, StoredTextComparisonsNeedNoDemandGuard) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  ASSERT_EQ(ErrorOf("CREATE TABLE t (x VARCHAR)"), "");
  ASSERT_EQ(ErrorOf("CREATE TABLE u (y VARCHAR)"), "");
  ASSERT_EQ(ErrorOf("INSERT INTO t VALUES ('a'), ('b')"), "");
  ASSERT_EQ(ErrorOf("INSERT INTO u VALUES ('a')"), "");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  // IFERROR only allows a non-raising scalar subquery to lower directly.
  for (const std::string rhs : {"y", "MIN(y)", "MAX(y)"}) {
    const std::string sql =
        "SELECT IFERROR((SELECT COUNT(*) FROM t WHERE x IN (SELECT " + rhs +
        " FROM u)), -1)";

    EXPECT_TRUE(LowersViaLogicalPlanBuilder(sql)) << sql;
    EXPECT_EQ(Rows(sql), "1");
  }
}

TEST_F(LogicalSubqueryEntryTest, ShortCircuitInSubqueryGuardsThrowingLhs) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  for (const char* sql : {
           "CREATE TABLE sc_o (id INT64, x INT64);",
           "INSERT INTO sc_o VALUES (1, 0), (2, 1);",
           "CREATE TABLE sc_oz (id INT64, x INT64);",
           "INSERT INTO sc_oz VALUES (1, 0), (2, 0);",
           "CREATE TABLE sc_r (v INT64);",
           "INSERT INTO sc_r VALUES (5);",
           "CREATE TABLE sc_oc (id INT64, x INT64, k INT64);",
           "INSERT INTO sc_oc VALUES (1, 0, 10), (2, 1, 10);",
           "CREATE TABLE sc_rc (k INT64, v INT64);",
           "INSERT INTO sc_rc VALUES (10, 5);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  EXPECT_EQ(Rows("SELECT id FROM sc_o WHERE x = 0 OR "
                 "(1 / x) IN (SELECT v FROM sc_r) ORDER BY id"),
            "1");
  EXPECT_EQ(Rows("SELECT id FROM sc_oz WHERE x = 0 OR "
                 "(1 / x) IN (SELECT v FROM sc_r) ORDER BY id"),
            "1;2");
  EXPECT_EQ(Rows("SELECT id FROM sc_o WHERE x = 0 OR "
                 "(1 / x) NOT IN (SELECT v FROM sc_r) ORDER BY id"),
            "1;2");
  EXPECT_EQ(Rows("SELECT id FROM sc_o WHERE x = 0 OR "
                 "(1 / x) = ANY (SELECT v FROM sc_r) ORDER BY id"),
            "1");
  EXPECT_EQ(Rows("SELECT id FROM sc_o WHERE x = 0 OR "
                 "(1 / x) < ALL (SELECT v FROM sc_r) ORDER BY id"),
            "1;2");
  EXPECT_EQ(Rows("SELECT id FROM sc_o WHERE x != 0 AND "
                 "(1 / x) IN (SELECT v FROM sc_r) ORDER BY id"),
            "");
  EXPECT_EQ(Rows("SELECT id FROM sc_oc WHERE x = 0 OR "
                 "(1 / x) IN (SELECT v FROM sc_rc WHERE sc_rc.k = sc_oc.k) "
                 "ORDER BY id"),
            "1");

  EXPECT_NE(ErrorOf("SELECT id FROM sc_o WHERE x = 1 OR "
                    "(1 / x) IN (SELECT v FROM sc_r)")
                .find("division by zero"),
            std::string::npos);
  EXPECT_NE(ErrorOf("SELECT id FROM sc_o WHERE x = 1 OR "
                    "(1 / x) NOT IN (SELECT v FROM sc_r)")
                .find("division by zero"),
            std::string::npos);
  EXPECT_NE(ErrorOf("SELECT id FROM sc_o WHERE x = 1 OR "
                    "(1 / x) = ANY (SELECT v FROM sc_r)")
                .find("division by zero"),
            std::string::npos);
  EXPECT_NE(ErrorOf("SELECT id FROM sc_o WHERE x = 1 OR "
                    "(1 / x) < ALL (SELECT v FROM sc_r)")
                .find("division by zero"),
            std::string::npos);
}

TEST_F(LogicalSubqueryEntryTest, FromLessSelectLowersViaDummyScan) {
  for (const std::string& sql : {
           "SELECT 1",
           "SELECT 1 + 2 AS x",
           "SELECT 1 WHERE false",
           "SELECT 1 WHERE true",
           "SELECT (SELECT k FROM o WHERE id = 1)",
           "SELECT (SELECT 1)",
           "SELECT id, (SELECT o.k + 1) FROM o ORDER BY id",
           "SELECT 1 UNION ALL SELECT 2",
           "SELECT 1 AS x UNION SELECT 1 AS x",
           "SELECT COUNT(*)",
           "SELECT COUNT(*) WHERE false",
           "SELECT 1 GROUP BY 1",
           "SELECT COUNT(*) HAVING COUNT(*) = 1",
           "SELECT COUNT(*) HAVING COUNT(*) = 0",
           "SELECT 1 AS x ORDER BY x",
           "SELECT 1 LIMIT 1",
           "SELECT 1 LIMIT 0",
           "SELECT 1 LIMIT 1 OFFSET 1",
           "WITH c AS (SELECT 10 AS x) SELECT x + 5 FROM c",
       }) {
    EXPECT_TRUE(LowersViaLogicalPlanBuilder(sql)) << sql;
  }

  EXPECT_EQ(Rows("SELECT 1"), "1");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"1"}));
  EXPECT_EQ(Rows("SELECT 2"), "2");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"2"}));
  EXPECT_EQ(Rows("SELECT 1"), "1");
  EXPECT_EQ(Rows("SELECT 1 + 2 AS x"), "3");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"x"}));
  EXPECT_EQ(Rows("SELECT 10 + 20 AS x"), "30");
  EXPECT_EQ(Rows("SELECT 1 WHERE false"), "");
  EXPECT_EQ(Rows("SELECT 1 WHERE true"), "1");
  EXPECT_EQ(Rows("SELECT (SELECT k FROM o WHERE id = 1)"), "10");
  EXPECT_EQ(Rows("SELECT (SELECT 1)"), "1");
  EXPECT_EQ(Rows("SELECT (SELECT 1 WHERE false)"), "NULL");
  EXPECT_EQ(Rows("SELECT id, (SELECT o.k + 1) FROM o ORDER BY id"),
            "1|11;2|21;3|31;4|NULL");
  EXPECT_EQ(Rows("SELECT 1 UNION ALL SELECT 2"), "1;2");
  EXPECT_EQ(Rows("SELECT 1 AS x UNION SELECT 1 AS x"), "1");
  EXPECT_EQ(Rows("SELECT COUNT(*)"), "1");
  EXPECT_EQ(Rows("SELECT COUNT(*) WHERE false"), "0");
  EXPECT_EQ(Rows("SELECT 1 GROUP BY 1"), "1");
  EXPECT_EQ(Rows("SELECT COUNT(*) HAVING COUNT(*) = 1"), "1");
  EXPECT_EQ(Rows("SELECT COUNT(*) HAVING COUNT(*) = 0"), "");
  EXPECT_EQ(Rows("SELECT 1 AS x ORDER BY x"), "1");
  EXPECT_EQ(Rows("SELECT 1 LIMIT 1"), "1");
  EXPECT_EQ(Rows("SELECT 1 LIMIT 0"), "");
  EXPECT_EQ(Rows("SELECT 1 LIMIT 1 OFFSET 1"), "");
  EXPECT_EQ(Rows("WITH c AS (SELECT 10 AS x) SELECT x + 5 FROM c"), "15");

  const std::string plan = Explain("SELECT 1");
  EXPECT_NE(plan.find("DummyScan"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("__tinylamb_dual"), std::string::npos) << plan;

  EXPECT_NE(ErrorOf("SELECT *").find("FROM"), std::string::npos);
  EXPECT_FALSE(ErrorOf("SELECT 1 WHERE no_such_col = 1").empty());
  EXPECT_FALSE(LowersViaLogicalPlanBuilder("SELECT *"));

  // Narrow FROM-less sub-cases that fail closed to preserve unowned
  // SqlEngine / ResolveType / collation-conflict semantics.
  EXPECT_FALSE(
      LowersViaLogicalPlanBuilder("SELECT AS VALUE 10 UNION ALL SELECT 20"));
  EXPECT_FALSE(LowersViaLogicalPlanBuilder(
      "SELECT 99 AS x UNION ALL SELECT STRUCT(1.5 AS d).d"));
  EXPECT_FALSE(LowersViaLogicalPlanBuilder(
      "SELECT DATE('1984-08-02') AS d UNION ALL SELECT DATE('2000-01-01')"));
  EXPECT_FALSE(LowersViaLogicalPlanBuilder("SELECT CAST(1 AS INT32) AS i"));
  EXPECT_FALSE(LowersViaLogicalPlanBuilder(
      "SELECT CAST(1 AS INT32) AS i UNION ALL SELECT 2"));
  EXPECT_FALSE(LowersViaLogicalPlanBuilder(
      "SELECT COLLATE('a', 'binary') IN (SELECT COLLATE('A', 'und:ci'))"));
  EXPECT_EQ(Rows("SELECT 99 AS x UNION ALL SELECT STRUCT(1.5 AS d).d "
                 "ORDER BY 1"),
            "1.5;99");
  EXPECT_EQ(Rows("SELECT DATE('1984-08-02') AS d UNION ALL "
                 "SELECT DATE('2000-01-01') ORDER BY 1"),
            "1984-08-02;2000-01-01");
  EXPECT_NE(ErrorOf("SELECT COLLATE('a', 'binary') IN "
                    "(SELECT COLLATE('A', 'und:ci'))")
                .find("Collation conflict"),
            std::string::npos);
}

TEST_F(LogicalSubqueryEntryTest, StarModifiersLowerDirectly) {
  for (const std::string& sql : {
           "SELECT * EXCEPT (v) FROM o ORDER BY id",
           "SELECT * EXCEPT (V) FROM o ORDER BY id",
           "SELECT o.* EXCEPT (v) FROM o ORDER BY id",
           "SELECT x.* EXCEPT (v) FROM o AS x ORDER BY id",
           "SELECT * REPLACE (k * 2 AS k) FROM o ORDER BY id",
           "SELECT * EXCEPT (v) REPLACE (k + 1 AS k) FROM o ORDER BY id",
           "SELECT v, * EXCEPT (v) REPLACE (k * 10 AS k) FROM o ORDER BY id",
           "SELECT * EXCEPT (k) FROM o JOIN i ON o.k = i.k ORDER BY id, w",
           "SELECT o.* EXCEPT (v), i.* REPLACE (w + 1 AS w) "
           "FROM o JOIN i ON o.k = i.k ORDER BY id, i.w",
           "SELECT * EXCEPT (v) FROM (SELECT id, k, v FROM o) AS d ORDER BY id",
           "WITH c AS (SELECT id, k, v FROM o) "
           "SELECT * REPLACE (COALESCE(v, -1) AS v) FROM c ORDER BY id",
           "SELECT * EXCEPT (id, k, v), 7 AS c FROM o WHERE id = 1",
           "SELECT * EXCEPT (k) FROM o WHERE id = 1 "
           "UNION ALL SELECT * EXCEPT (k) FROM o WHERE id = 3",
           "SELECT * REPLACE (k + 100 AS k) FROM o ORDER BY k DESC",
           "SELECT * REPLACE ((SELECT MAX(w) FROM i WHERE i.k = o.k) AS v) "
           "FROM o ORDER BY id",
       }) {
    EXPECT_TRUE(LowersViaLogicalPlanBuilder(sql)) << sql;
  }

  EXPECT_EQ(Rows("SELECT * EXCEPT (v) FROM o ORDER BY id"),
            "1|10;2|20;3|30;4|NULL");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"id", "k"}));
  EXPECT_EQ(Rows("SELECT x.* EXCEPT (V) FROM o AS x WHERE id = 1"), "1|10");
  EXPECT_EQ(Rows("SELECT * REPLACE (k * 2 AS k) FROM o ORDER BY id"),
            "1|20|5;2|40|NULL;3|60|7;4|NULL|1");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"id", "k", "v"}));
  EXPECT_EQ(Rows("SELECT v, * EXCEPT (v) REPLACE (k * 10 AS k) "
                 "FROM o WHERE id = 1"),
            "5|1|100");
  EXPECT_EQ(Rows("SELECT * EXCEPT (k) FROM o JOIN i ON o.k = i.k "
                 "ORDER BY id, w"),
            "1|5|100;1|5|101;2|NULL|200;3|7|50");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"id", "v", "w"}));
  EXPECT_EQ(Rows("SELECT o.* EXCEPT (v), i.* REPLACE (w + 1 AS w) "
                 "FROM o JOIN i ON o.k = i.k WHERE o.id = 2"),
            "2|20|20|201");
  EXPECT_EQ(Rows("SELECT * EXCEPT (id, k, v), 7 AS c FROM o WHERE id = 1"),
            "7");
  EXPECT_EQ(Rows("SELECT * EXCEPT (k) FROM o WHERE id = 1 "
                 "UNION ALL SELECT * EXCEPT (k) FROM o WHERE id = 3 "
                 "ORDER BY id"),
            "1|5;3|7");
  EXPECT_EQ(Rows("SELECT * REPLACE ((SELECT MAX(w) FROM i WHERE i.k = o.k) "
                 "AS v) FROM o ORDER BY id"),
            "1|10|101;2|20|200;3|30|50;4|NULL|NULL");
  EXPECT_TRUE(HasNoCallRegion(
      "SELECT * REPLACE ((SELECT MAX(w) FROM i WHERE i.k = o.k) AS v) "
      "FROM o ORDER BY id"));

  EXPECT_EQ(Rows("SELECT * EXCEPT (v) FROM o WHERE id = 1"), "1|10");
  EXPECT_EQ(Rows("SELECT * EXCEPT (v) FROM o WHERE id = 3"), "3|30");
  EXPECT_EQ(Rows("SELECT * REPLACE (k + 1 AS k) FROM o WHERE id = 1"),
            "1|11|5");
  EXPECT_EQ(Rows("SELECT * REPLACE (k + 2 AS k) FROM o WHERE id = 1"),
            "1|12|5");

  EXPECT_NE(ErrorOf("SELECT * EXCEPT (missing) FROM o").find("not present"),
            std::string::npos);
  EXPECT_NE(
      ErrorOf("SELECT * REPLACE (1 AS missing) FROM o").find("not present"),
      std::string::npos);
  EXPECT_NE(ErrorOf("SELECT * EXCEPT (a, a) FROM (SELECT 1 AS a, 2 AS b) t")
                .find("duplicate"),
            std::string::npos);
  EXPECT_NE(
      ErrorOf("SELECT * REPLACE (1 AS k, 2 AS k) FROM o").find("duplicate"),
      std::string::npos);
  EXPECT_FALSE(LowersViaLogicalPlanBuilder("SELECT * EXCEPT (missing) FROM o"));
  EXPECT_FALSE(
      LowersViaLogicalPlanBuilder("SELECT * REPLACE (1 AS missing) FROM o"));
}

TEST_F(LogicalSubqueryEntryTest, ParenthesizedJoinsPreserveAssociativity) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  for (const char* sql : {
           "CREATE TABLE pj_a (k INT64, av INT64);",
           "INSERT INTO pj_a VALUES (1, 10), (2, 20), (3, 30);",
           "CREATE TABLE pj_b (k INT64, bv INT64);",
           "INSERT INTO pj_b VALUES (1, 100), (2, 200), (4, 400);",
           "CREATE TABLE pj_c (k INT64, cv INT64);",
           "INSERT INTO pj_c VALUES (1, 1000), (4, 4000);",
           "CREATE TABLE pj_d (k INT64, dv INT64);",
           "INSERT INTO pj_d VALUES (1, 9);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  const std::string left_over_inner =
      "SELECT a.k, b.bv, c.cv FROM pj_a a LEFT JOIN "
      "(pj_b b INNER JOIN pj_c c ON b.k = c.k) ON a.k = b.k ORDER BY a.k";
  const std::string leading_paren =
      "SELECT a.k, b.bv, c.cv FROM (pj_a a LEFT JOIN pj_b b ON a.k = b.k) "
      "INNER JOIN pj_c c ON b.k = c.k ORDER BY a.k";
  const std::string right_over_left =
      "SELECT a.av, b.k, c.cv FROM pj_a a RIGHT JOIN "
      "(pj_b b LEFT JOIN pj_c c ON b.k = c.k) ON a.k = b.k ORDER BY b.k";
  const std::string full_over_inner =
      "SELECT a.k, b.k, c.cv FROM pj_a a FULL JOIN "
      "(pj_b b INNER JOIN pj_c c ON b.k = c.k) ON a.k = b.k "
      "ORDER BY COALESCE(a.k, b.k)";
  const std::string nested_three =
      "SELECT a.k, b.bv, c.cv, d.dv FROM pj_a a LEFT JOIN "
      "(pj_b b INNER JOIN (pj_c c INNER JOIN pj_d d ON c.k = d.k) "
      "ON b.k = c.k) ON a.k = b.k ORDER BY a.k";
  const std::string inner_both =
      "SELECT a.k, b.bv, c.cv, d.dv FROM (pj_a a INNER JOIN pj_b b ON a.k = "
      "b.k) "
      "INNER JOIN (pj_c c INNER JOIN pj_d d ON c.k = d.k) ON a.k = c.k";
  const std::string nested_leading =
      "SELECT a.k, b.bv, c.cv, d.dv FROM "
      "((pj_a a INNER JOIN pj_b b ON a.k = b.k) INNER JOIN pj_c c ON b.k = "
      "c.k) LEFT JOIN pj_d d ON c.k = d.k ORDER BY a.k";
  const std::string single_paren =
      "SELECT a.k, b.bv FROM (pj_a a INNER JOIN pj_b b ON a.k = b.k) "
      "ORDER BY a.k";

  for (const std::string& sql :
       {left_over_inner, leading_paren, right_over_left, full_over_inner,
        nested_three, inner_both, nested_leading, single_paren}) {
    EXPECT_TRUE(LowersViaLogicalPlanBuilder(sql)) << sql;
  }

  EXPECT_EQ(Rows(left_over_inner), "1|100|1000;2|NULL|NULL;3|NULL|NULL");
  EXPECT_EQ(Rows(leading_paren), "1|100|1000");
  EXPECT_EQ(Rows(right_over_left), "10|1|1000;20|2|NULL;NULL|4|4000");
  EXPECT_EQ(Rows(full_over_inner),
            "1|1|1000;2|NULL|NULL;3|NULL|NULL;NULL|4|4000");
  EXPECT_EQ(Rows(nested_three),
            "1|100|1000|9;2|NULL|NULL|NULL;3|NULL|NULL|NULL");
  EXPECT_EQ(Rows(inner_both), "1|100|1000|9");
  EXPECT_EQ(Rows(nested_leading), "1|100|1000|9");
  EXPECT_EQ(Rows(single_paren), "1|100;2|200");

  // Duplicate alias across parentheses and out-of-scope ON references fail.
  EXPECT_FALSE(ErrorOf("SELECT * FROM pj_a a JOIN (pj_a a JOIN pj_b b ON "
                       "a.k = b.k) ON a.k = b.k")
                   .empty());
  EXPECT_FALSE(LowersViaLogicalPlanBuilder(
      "SELECT * FROM pj_a a JOIN (pj_b b JOIN pj_c c ON a.k = c.k) "
      "ON a.k = b.k"));
  // NULL-supplying side of a parenthesized outer join must not trust NOT NULL.
  EXPECT_EQ(Rows("SELECT a.k FROM pj_a a LEFT JOIN "
                 "(pj_b b INNER JOIN pj_c c ON b.k = c.k) ON a.k = b.k "
                 "WHERE c.k IS NULL ORDER BY a.k"),
            "2;3");
}

TEST_F(LogicalSubqueryEntryTest, JoinUsingLowersDirectlyForAllJoinKinds) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  for (const char* sql : {
           "CREATE TABLE u_l (lv INT64, k INT64, k2 INT64);",
           "INSERT INTO u_l VALUES (10, 1, 100), (20, 2, 200), (30, NULL, "
           "300);",
           "CREATE TABLE u_r (rv INT64, k INT64, k2 INT64);",
           "INSERT INTO u_r VALUES (11, 1, 100), (22, 2, 999), (44, 4, 400), "
           "(55, NULL, 500);",
           "CREATE TABLE u_m (k INT64, mv INT64);",
           "INSERT INTO u_m VALUES (1, 1000), (5, 5000);",
           "CREATE TABLE u_plain (pid INT64);",
           "INSERT INTO u_plain VALUES (1);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  const std::string inner_sql =
      "SELECT * FROM u_l JOIN u_r USING (k, k2) ORDER BY k";
  const std::string left_sql =
      "SELECT k, u_l.k AS lk, u_r.k AS rk, lv, rv FROM u_l LEFT JOIN u_r "
      "USING (k) ORDER BY k NULLS LAST";
  const std::string right_sql =
      "SELECT k, u_l.k AS lk, u_r.k AS rk, lv, rv FROM u_l RIGHT JOIN u_r "
      "USING (k) ORDER BY k NULLS LAST";
  const std::string full_sql =
      "SELECT k, u_l.k AS lk, u_r.k AS rk, lv, rv FROM u_l FULL JOIN u_r "
      "USING (k) ORDER BY k NULLS LAST, lv NULLS LAST, rv NULLS LAST";
  const std::string full_star_sql =
      "SELECT * FROM u_l FULL JOIN u_m USING (k) "
      "ORDER BY k NULLS LAST, lv NULLS LAST";
  const std::string chained_full_sql =
      "SELECT k, lv, u_r.rv, mv FROM u_l FULL JOIN u_r USING (k) "
      "FULL JOIN u_m USING (k) "
      "ORDER BY k NULLS LAST, lv NULLS LAST, u_r.rv NULLS LAST";
  const std::string qual_star_sql =
      "SELECT u_l.*, u_m.* FROM u_l JOIN u_m USING (k) ORDER BY u_l.k";
  const std::string except_sql =
      "SELECT * EXCEPT (k) FROM u_l JOIN u_m USING (k) ORDER BY lv";
  const std::string replace_sql =
      "SELECT * REPLACE (k * 10 AS k) FROM u_l FULL JOIN u_m USING (k) "
      "WHERE k IS NOT NULL ORDER BY k";
  const std::string group_full_sql =
      "SELECT k, COUNT(*) FROM u_l FULL JOIN u_m USING (k) "
      "GROUP BY k ORDER BY k NULLS LAST";
  const std::string on_after_using_sql =
      "SELECT k, pid FROM u_l JOIN u_m USING (k) JOIN u_plain ON k = pid";
  const std::string paren_using_sql =
      "SELECT * FROM u_l LEFT JOIN (u_r JOIN u_m USING (k)) USING (k) "
      "ORDER BY k NULLS LAST";
  const std::string order_hidden_using =
      "SELECT lv, mv FROM u_l FULL JOIN u_m USING (k) "
      "WHERE k IS NOT NULL ORDER BY k";
  const std::string corr_subq_using =
      "SELECT k FROM u_l FULL JOIN u_m USING (k) "
      "WHERE EXISTS (SELECT 1 FROM u_plain WHERE u_plain.pid = k)";

  for (const std::string& sql :
       {inner_sql, left_sql, right_sql, full_sql, full_star_sql,
        chained_full_sql, qual_star_sql, except_sql, replace_sql,
        group_full_sql, on_after_using_sql, paren_using_sql, order_hidden_using,
        corr_subq_using}) {
    EXPECT_TRUE(LowersViaLogicalPlanBuilder(sql)) << sql;
  }

  EXPECT_EQ(Rows(inner_sql), "1|100|10|11");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"k", "k2", "lv", "rv"}));
  EXPECT_EQ(Rows(left_sql), "1|1|1|10|11;2|2|2|20|22;NULL|NULL|NULL|30|NULL");
  EXPECT_EQ(Rows(right_sql),
            "1|1|1|10|11;2|2|2|20|22;4|NULL|4|NULL|44;NULL|NULL|NULL|NULL|55");
  EXPECT_EQ(Rows(full_sql),
            "1|1|1|10|11;2|2|2|20|22;4|NULL|4|NULL|44;"
            "NULL|NULL|NULL|30|NULL;NULL|NULL|NULL|NULL|55");
  EXPECT_EQ(Rows(full_star_sql),
            "1|10|100|1000;2|20|200|NULL;5|NULL|NULL|5000;"
            "NULL|30|300|NULL");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"k", "lv", "k2", "mv"}));
  EXPECT_EQ(Rows(chained_full_sql),
            "1|10|11|1000;2|20|22|NULL;4|NULL|44|NULL;5|NULL|NULL|5000;"
            "NULL|30|NULL|NULL;NULL|NULL|55|NULL");
  EXPECT_EQ(Rows(qual_star_sql), "10|1|100|1|1000");
  EXPECT_EQ(ColumnNames(),
            (std::vector<std::string>{"lv", "k", "k2", "k", "mv"}));
  EXPECT_EQ(Rows(except_sql), "10|100|1000");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"lv", "k2", "mv"}));
  EXPECT_EQ(Rows(replace_sql),
            "10|10|100|1000;20|20|200|NULL;50|NULL|NULL|5000");
  EXPECT_EQ(Rows(group_full_sql), "1|1;2|1;5|1;NULL|1");
  EXPECT_EQ(Rows(on_after_using_sql), "1|1");
  EXPECT_EQ(Rows(paren_using_sql),
            "1|10|100|11|100|1000;2|20|200|NULL|NULL|NULL;"
            "NULL|30|300|NULL|NULL|NULL");
  EXPECT_EQ(Rows(order_hidden_using), "10|1000;20|NULL;NULL|5000");
  EXPECT_EQ(Rows(corr_subq_using), "1");
  EXPECT_TRUE(HasNoCallRegion(corr_subq_using));
  EXPECT_NE(ErrorOf("SELECT u_l.k, u_m.k FROM u_l FULL JOIN u_m USING (k) "
                    "ORDER BY k")
                .find("ambiguous"),
            std::string::npos);
  EXPECT_NE(ErrorOf("SELECT u_l.*, u_m.* FROM u_l JOIN u_m USING (k) "
                    "ORDER BY k")
                .find("ambiguous"),
            std::string::npos);

  // Missing and ambiguous USING columns fail cleanly.
  EXPECT_NE(
      ErrorOf("SELECT * FROM u_l JOIN u_m USING (no_col)").find("not found"),
      std::string::npos);
  EXPECT_NE(ErrorOf("SELECT * FROM u_l JOIN u_m USING (mv)").find("left"),
            std::string::npos);
  EXPECT_FALSE(
      ErrorOf("SELECT k FROM u_l JOIN u_m USING (k) CROSS JOIN u_r").empty());
  EXPECT_FALSE(
      LowersViaLogicalPlanBuilder("SELECT * FROM u_l JOIN u_m USING (no_col)"));
  EXPECT_FALSE(LowersViaLogicalPlanBuilder(
      "SELECT k FROM u_l JOIN u_m USING (k) CROSS JOIN u_r"));
}

TEST_F(LogicalSubqueryEntryTest, LeftUnnestPreservesArrayAndOnEvaluation) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  ASSERT_EQ(ErrorOf("CREATE TABLE t (id INT64, arr ARRAY<INT64>)"), "");
  ASSERT_EQ(ErrorOf("INSERT INTO t VALUES (0, []), (1, [100, 200]), (2, NULL)"),
            "");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  const std::string throwing_array =
      "SELECT t.id, x FROM t LEFT JOIN UNNEST(IF(t.id = 0, [1 / t.id], [1])) "
      "AS x ON t.id > 0 ORDER BY t.id, x";
  const std::string throwing_on =
      "SELECT t.id, x FROM t LEFT JOIN UNNEST(t.arr) AS x ON 1 / t.id = 1 "
      "WHERE t.id = 0";
  const std::string volatile_on =
      "SELECT t.id, x FROM t LEFT JOIN UNNEST(t.arr) AS x ON RAND() < 0.5";

  EXPECT_NE(ErrorOf(throwing_array).find("division by zero"),
            std::string::npos);
  EXPECT_EQ(Rows(throwing_on), "0|NULL");
  // Check routing, not the random outcome: ON must run per element.
  EXPECT_FALSE(LowersViaLogicalPlanBuilder(volatile_on));
  EXPECT_EQ(ErrorOf(volatile_on), "");
}

TEST_F(LogicalSubqueryEntryTest, LeftUnnestDoesNotTrustInferredDomains) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  ASSERT_EQ(ErrorOf("CREATE TABLE tc2 (id INT64, s VARCHAR COLLATE 'binary')"),
            "");
  ASSERT_EQ(ErrorOf("INSERT INTO tc2 VALUES (1, 'a')"), "");
  ASSERT_EQ(ErrorOf("CREATE TABLE tu (id INT64, s VARCHAR COLLATE 'und:ci', "
                    "arr ARRAY<INT64>)"),
            "");
  ASSERT_EQ(ErrorOf("INSERT INTO tu VALUES (0, 'a', [])"), "");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  for (const std::string sql :
       {"SELECT tu.id, u FROM tu CROSS JOIN (SELECT MIN(s) AS ms FROM tc2) sub "
        "LEFT JOIN UNNEST(tu.arr) AS u ON tu.s = sub.ms",
        "SELECT tu.id, u FROM tu CROSS JOIN (SELECT IF(id=1, 1, 'bad') AS v "
        "FROM tu) sub "
        "LEFT JOIN UNNEST(tu.arr) AS u ON tu.id = sub.v",
        "SELECT tu.id, u FROM tu CROSS JOIN (SELECT ARRAY_CONCAT(arr, arr) AS "
        "v FROM tu) sub "
        "LEFT JOIN UNNEST(tu.arr) AS u ON tu.s = sub.v",
        "WITH sub AS (SELECT IF(id=1, 1, 'bad') AS v FROM tu) "
        "SELECT tu.id, u FROM tu CROSS JOIN sub LEFT JOIN UNNEST(tu.arr) AS u "
        "ON tu.id = sub.v",
        "SELECT sub.id, u FROM (SELECT id, ARRAY_CONCAT(arr, arr) AS a FROM "
        "tu) sub "
        "LEFT JOIN UNNEST(sub.a) AS u ON sub.id > 0"}) {
    SCOPED_TRACE(sql);
    EXPECT_FALSE(LowersViaLogicalPlanBuilder(sql));
    EXPECT_EQ(Rows(sql), "0|NULL");
  }

  for (const std::string stored :
       {"SELECT t.id, u FROM tu t LEFT JOIN UNNEST(t.arr) AS u ON t.id > 0",
        "SELECT t.id, u FROM (SELECT id, arr FROM tu WHERE id >= 0) t "
        "LEFT JOIN UNNEST(t.arr) AS u ON t.id > 0",
        "WITH t AS (SELECT id, arr FROM tu) SELECT t.id, u FROM t "
        "LEFT JOIN UNNEST(t.arr) AS u ON t.id > 0",
        "SELECT t.id, u FROM (SELECT id, arr FROM tu) t "
        "LEFT JOIN UNNEST(t.arr) AS u ON TRUE AND 1 = 1"}) {
    SCOPED_TRACE(stored);
    EXPECT_TRUE(LowersViaLogicalPlanBuilder(stored));
    EXPECT_EQ(Rows(stored), "0|NULL");
  }
}

TEST_F(LogicalSubqueryEntryTest, UnnestLowersDirectlyViaKUnnest) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  for (const char* sql : {
           "CREATE TABLE un_t (id INT64, tags ARRAY<INT64>);",
           "INSERT INTO un_t VALUES "
           "(1, [10, NULL, 20]), (2, []), (3, NULL), (4, [30]);",
           "CREATE TABLE un_s (id INT64, names ARRAY<STRING>);",
           "INSERT INTO un_s VALUES (1, ['a', 'b']), (2, []);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  const std::string const_arr =
      "SELECT x FROM UNNEST([1, 2, 3]) AS x ORDER BY x";
  const std::string const_with_off =
      "SELECT x, pos FROM UNNEST(['a', 'b', 'c']) AS x WITH OFFSET AS pos "
      "ORDER BY pos";
  const std::string unnamed_arr = "SELECT * FROM UNNEST([10, 20])";
  const std::string empty_arr = "SELECT x FROM UNNEST(ARRAY<INT64>[]) AS x";
  const std::string null_arr =
      "SELECT x FROM UNNEST(CAST(NULL AS ARRAY<INT64>)) AS x";
  const std::string gen_series =
      "SELECT * FROM GENERATE_SERIES(1, 3) ORDER BY value";
  const std::string cross_corr =
      "SELECT t.id, x FROM un_t t CROSS JOIN UNNEST(t.tags) AS x "
      "ORDER BY t.id, x NULLS LAST";
  const std::string left_corr =
      "SELECT t.id, x, pos FROM un_t t LEFT JOIN UNNEST(t.tags) AS x "
      "WITH OFFSET AS pos ORDER BY t.id, pos NULLS LAST";
  const std::string left_on_outer =
      "SELECT t.id, x FROM un_t t LEFT JOIN UNNEST(t.tags) AS x ON t.id = 1 "
      "ORDER BY t.id, x NULLS LAST";
  const std::string left_on_true =
      "SELECT t.id, x FROM un_t t LEFT JOIN UNNEST(t.tags) AS x ON TRUE "
      "ORDER BY t.id, x NULLS LAST";
  const std::string inner_on_elem =
      "SELECT t.id, x FROM un_t t INNER JOIN UNNEST(t.tags) AS x ON x >= 20 "
      "ORDER BY t.id, x";
  const std::string comma_path =
      "SELECT t.id, x FROM un_s t, t.names AS x ORDER BY t.id, x";
  const std::string array_expr_corr =
      "SELECT id, x FROM o CROSS JOIN UNNEST([o.k, o.v]) AS x "
      "WHERE id = 1 ORDER BY x";
  const std::string unnest_join_table =
      "SELECT x, o.id FROM UNNEST([10, 20]) AS x JOIN o ON o.k = x "
      "ORDER BY x, o.id";
  const std::string corr_gen_series =
      "SELECT id, g FROM o, GENERATE_SERIES(1, 2) AS g "
      "WHERE id <= 2 ORDER BY id, g";
  const std::string unnest_in_subq =
      "SELECT t.id FROM un_t t WHERE EXISTS "
      "(SELECT 1 FROM UNNEST(t.tags) AS x WHERE x = 20) ORDER BY t.id";
  const std::string unnest_filter_subq =
      "SELECT x FROM UNNEST([1, 2, 99]) AS x WHERE x IN (SELECT id FROM o) "
      "ORDER BY x";
  const std::string unnest_agg =
      "SELECT COUNT(*), SUM(x) FROM UNNEST([10, NULL, 30]) AS x";

  for (const std::string& sql :
       {const_arr, const_with_off, unnamed_arr, empty_arr, null_arr, gen_series,
        cross_corr, left_corr, left_on_outer, left_on_true, inner_on_elem,
        comma_path, array_expr_corr, unnest_join_table, corr_gen_series,
        unnest_in_subq, unnest_filter_subq, unnest_agg}) {
    EXPECT_TRUE(LowersViaLogicalPlanBuilder(sql)) << sql;
  }

  EXPECT_EQ(Rows(const_arr), "1;2;3");
  EXPECT_EQ(Rows("SELECT x FROM UNNEST([4, 5]) AS x ORDER BY x"), "4;5");
  EXPECT_EQ(Rows(const_with_off), "\"a\"|0;\"b\"|1;\"c\"|2");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"x", "pos"}));
  EXPECT_EQ(Rows(unnamed_arr), "10;20");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"unnest"}));
  EXPECT_EQ(Rows(empty_arr), "");
  EXPECT_EQ(Rows(null_arr), "");
  EXPECT_EQ(Rows(gen_series), "1;2;3");
  EXPECT_EQ(ColumnNames(), (std::vector<std::string>{"value"}));
  EXPECT_EQ(Rows(cross_corr), "1|10;1|20;1|NULL;4|30");
  EXPECT_EQ(Rows(left_corr),
            "1|10|0;1|NULL|1;1|20|2;2|NULL|NULL;3|NULL|NULL;4|30|0");
  EXPECT_EQ(Rows(left_on_outer), "1|10;1|20;1|NULL;2|NULL;3|NULL;4|NULL");
  EXPECT_EQ(Rows(left_on_true), "1|10;1|20;1|NULL;2|NULL;3|NULL;4|30");
  EXPECT_EQ(Rows(inner_on_elem), "1|20;4|30");
  EXPECT_EQ(Rows(comma_path), "1|\"a\";1|\"b\"");
  EXPECT_EQ(Rows(array_expr_corr), "1|5;1|10");
  EXPECT_EQ(Rows(unnest_join_table), "10|1;20|2");
  EXPECT_EQ(Rows(corr_gen_series), "1|1;1|2;2|1;2|2");
  EXPECT_EQ(Rows(unnest_in_subq), "1");
  EXPECT_EQ(Rows(unnest_filter_subq), "1;2");
  EXPECT_EQ(Rows(unnest_agg), "3|40");

  // Constant UNNEST folds to Values via Stage 1b; correlated stays Unnest.
  const std::string const_plan = Explain(const_arr);
  EXPECT_NE(const_plan.find("Values"), std::string::npos) << const_plan;
  EXPECT_EQ(const_plan.find("Unnest"), std::string::npos) << const_plan;
  EXPECT_NE(Explain(cross_corr).find("Unnest"), std::string::npos);

  // Narrow sub-cases fail closed to ExecuteUnnestSelect and still produce
  // exact results.
  const std::string left_on_elem =
      "SELECT t.id, x FROM un_t t LEFT JOIN UNNEST(t.tags) AS x ON x > 15 "
      "ORDER BY t.id, x NULLS LAST";
  const std::string struct_unnest =
      "SELECT a, b FROM UNNEST([STRUCT(1 AS a, 'p' AS b), "
      "STRUCT(2 AS a, 'q' AS b)]) ORDER BY a";
  const std::string unnest_with_prior_subq =
      "SELECT t.id, x FROM un_t t CROSS JOIN UNNEST(t.tags) AS x "
      "WHERE t.id IN (SELECT id FROM o WHERE id = 1) ORDER BY x NULLS LAST";
  const std::string default_offset =
      "SELECT x, `offset` FROM UNNEST([5, 6]) AS x WITH OFFSET ORDER BY x";
  const std::string chained_unnest =
      "SELECT x, y FROM UNNEST([1, 2]) AS x, UNNEST([3, 4]) AS y "
      "ORDER BY x, y";
  const std::string same_alias_nested_unnest =
      "SELECT x FROM UNNEST([1, 2]) AS x "
      "WHERE x IN (SELECT x FROM UNNEST([2, 3]) AS x) ORDER BY x";
  const std::string unnest_split =
      "SELECT x FROM UNNEST(SPLIT('b,a', ',')) AS x ORDER BY x";
  const std::string unnest_untyped_empty = "SELECT x FROM UNNEST([]) AS x";
  const std::string unnest_untyped_null = "SELECT x FROM UNNEST(NULL) AS x";
  for (const std::string& sql :
       {default_offset, chained_unnest, same_alias_nested_unnest, unnest_split,
        unnest_untyped_empty, unnest_untyped_null}) {
    EXPECT_TRUE(LowersViaLogicalPlanBuilder(sql)) << sql;
  }
  EXPECT_EQ(Rows(default_offset), "5|0;6|1");
  EXPECT_EQ(Rows(chained_unnest), "1|3;1|4;2|3;2|4");
  EXPECT_EQ(Rows(same_alias_nested_unnest), "2");
  EXPECT_EQ(Rows(unnest_split), "\"a\";\"b\"");
  EXPECT_EQ(Rows(unnest_untyped_empty), "");
  EXPECT_EQ(Rows(unnest_untyped_null), "");

  const std::string struct_field_unnest =
      "SELECT * FROM UNNEST([STRUCT(1.5 AS d).d])";
  EXPECT_FALSE(LowersViaLogicalPlanBuilder(left_on_elem));
  EXPECT_FALSE(LowersViaLogicalPlanBuilder(struct_unnest));
  EXPECT_FALSE(LowersViaLogicalPlanBuilder(unnest_with_prior_subq));
  EXPECT_FALSE(LowersViaLogicalPlanBuilder(struct_field_unnest));
  EXPECT_EQ(Rows(left_on_elem), "1|20;2|NULL;3|NULL;4|30");
  EXPECT_EQ(Rows(struct_unnest), "1|\"p\";2|\"q\"");
  EXPECT_EQ(Rows(unnest_with_prior_subq), "1|10;1|20;1|NULL");
  EXPECT_EQ(Rows(struct_field_unnest), "1.5");
}

// `d.seq BETWEEN (SELECT ...) AND (SELECT ...)` defers both uncorrelated
// scalar subqueries into 1-row aggregates. Each bound must bind at `dim`, the
// one relation it filters, so neither range check waits above the join with
// the larger `fact`; the deferred cardinality / error checks stay on top.
TEST_F(LogicalSubqueryEntryTest,
       ScalarSubqueryRangeBoundsBothBindAtTheirTable) {
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
  std::string dim = "INSERT INTO dim VALUES ";
  for (int i = 0; i < 200; ++i) {
    dim += (i ? ", (" : "(") + std::to_string(i) + ", " +
           std::to_string(i / 10) + ")";
  }
  std::string fact = "INSERT INTO fact VALUES ";
  for (int i = 0; i < 4000; ++i) {
    fact += (i ? ", (" : "(") + std::to_string(i % 200) + ", " +
            std::to_string(i) + ")";
  }
  for (const std::string& sql : std::vector<std::string>{
           "CREATE TABLE dim (dk INT64 PRIMARY KEY, seq INT64);", dim,
           "CREATE TABLE fact (fk INT64, amt INT64);", fact,
           "CREATE TABLE cal (seq INT64, flag INT64);",
           "INSERT INTO cal VALUES (5, 1), (5, 1), (9, 2), (NULL, 3), (7, 4), "
           "(8, 4);",
           "ANALYZE;"}) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());
  auto ranged = [](int lo_flag, int hi_flag) {
    return "SELECT COUNT(*), SUM(f.amt) FROM fact f, dim d "
           "WHERE f.fk = d.dk AND d.seq BETWEEN "
           "(SELECT DISTINCT seq + 1 FROM cal WHERE flag = " +
           std::to_string(lo_flag) +
           ") AND (SELECT DISTINCT seq + 3 FROM cal WHERE flag = " +
           std::to_string(hi_flag) + ")";
  };
  const std::string literal =
      "SELECT COUNT(*), SUM(f.amt) FROM fact f, dim d "
      "WHERE f.fk = d.dk AND d.seq BETWEEN 6 AND 8";
  auto first_join = [](const std::string& explain) {
    const size_t join = explain.find("Join", explain.find("Plan nodes:"));
    if (join == std::string::npos) {
      return std::string();
    }
    const size_t begin = explain.rfind('\n', join) + 1;
    return explain.substr(begin, explain.find('\n', join) - begin);
  };

  const std::string explain = ExplainAnalyze(ranged(1, 1));
  const std::string rows = Rows(ranged(1, 1));

  EXPECT_EQ(rows, Rows(literal));
  EXPECT_EQ(rows, "600|1184700");
  EXPECT_EQ(first_join(explain).find("BatchNestedLoopJoin"), std::string::npos)
      << explain;
  EXPECT_EQ(Rows(ranged(3, 1)), "0|NULL");
  EXPECT_EQ(Rows(ranged(1, 99)), "0|NULL");
  EXPECT_EQ(Rows(ranged(2, 1)), "0|NULL");
  EXPECT_EQ(Rows(ranged(4, 1)), "ERROR");
  EXPECT_EQ(Rows(ranged(1, 4)), "ERROR");
}

}  // namespace

}  // namespace tinylamb
