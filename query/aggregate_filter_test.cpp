/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Live SQL coverage for `AGG(...) FILTER (WHERE p)` on the canonical
// OptimizeLogical path (query/logical_plan_builder.cpp normalizes the
// NULL-ignoring basic aggregates to `AGG(CASE WHEN p THEN x END)`) and for the
// Stage 1b `aggregate_filter_disjunction_pushdown` rule
// (plan/normalize/rbo_passes.cpp), which filters the aggregate input by
// `OR_i p_i` only when that cannot drop an output row: global aggregates, or
// grouped aggregates under a HAVING that rejects empty groups.

#include <gtest/gtest.h>

#include <memory>
#include <string>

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

// Stage 1b re-simplifies the pushed disjunction ((t.x > 0) OR (t.x > 5)) via
// expr:sarg_simplify because (t.x > 0) strictly subsumes (t.x > 5).
constexpr const char* kPushedMarker = "Selection: (t.x > 0)";

class AggregateFilterTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "GoogleSQL frontend unavailable";
    }
    db_ = Database::Create("aggregate-filter-" + RandomString()).MoveValue();
    ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*db_);
    for (const char* sql : {
             "CREATE TABLE t (id INT64 PRIMARY KEY, k INT64, x INT64, "
             "y INT64);",
             "INSERT INTO t VALUES (1, 1, 5, 10), (2, 1, -1, 20), "
             "(3, 2, 0, NULL), (4, 3, 7, 40), (5, 3, NULL, 50), "
             "(6, 4, -3, 1);",
             "CREATE TABLE e (id INT64 PRIMARY KEY, x INT64, y INT64);",
             "CREATE TABLE o (id INT64 PRIMARY KEY, k INT64);",
             "INSERT INTO o VALUES (1, 1), (2, 2), (3, 9), (4, NULL);",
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

  static bool Has(const std::string& plan, const std::string& needle) {
    return plan.find(needle) != std::string::npos;
  }

  std::unique_ptr<Database> db_;
  std::unique_ptr<TransactionContext> ctx_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(AggregateFilterTest, GlobalFilterAggregatesPushDisjunctionBelow) {
  const std::string sql =
      "SELECT COUNT(*) FILTER (WHERE x > 0), SUM(y) FILTER (WHERE x > 5) "
      "FROM t";

  const std::string rows = Rows(sql);
  const std::string plan = Explain(sql);

  EXPECT_EQ(rows, "2|40");
  EXPECT_FALSE(Has(plan, "GroupedPipeline")) << plan;
  EXPECT_TRUE(Has(plan, "COUNT(CASE WHEN (t.x > 0) THEN 1 END)")) << plan;
  EXPECT_TRUE(Has(plan, kPushedMarker)) << plan;
}

TEST_F(AggregateFilterTest,
       GlobalFilterNonSubsumingDisjunctionPreservesBothArms) {
  const std::string sql =
      "SELECT COUNT(*) FILTER (WHERE x > 5), SUM(y) FILTER (WHERE y < 10) "
      "FROM t";

  const std::string rows = Rows(sql);
  const std::string plan = Explain(sql);

  EXPECT_EQ(rows, "1|1");
  EXPECT_FALSE(Has(plan, "GroupedPipeline")) << plan;
  EXPECT_TRUE(Has(plan, "Selection: ((t.x > 5) OR (t.y < 10))")) << plan;
}

TEST_F(AggregateFilterTest, ImpliedDisjunctionIsNotReinserted) {
  const std::string sql =
      "SELECT COUNT(*) FILTER (WHERE x > 0), SUM(y) FILTER (WHERE x > 0) "
      "FROM t WHERE x >= 1";

  const std::string rows = Rows(sql);
  const std::string plan = Explain(sql);

  EXPECT_EQ(rows, "2|50");
  EXPECT_FALSE(Has(plan, "Selection: (t.x > 0)")) << plan;
}

TEST_F(AggregateFilterTest, GlobalFilterAggregatesOverEmptyInput) {
  EXPECT_EQ(Rows("SELECT COUNT(*) FILTER (WHERE x > 0), SUM(y) FILTER "
                 "(WHERE x > 0), MIN(y) FILTER (WHERE x > 0) FROM e"),
            "0|NULL|NULL");
  EXPECT_EQ(Rows("SELECT COUNT(*) FILTER (WHERE x > 100), SUM(y) FILTER "
                 "(WHERE x > 100) FROM t"),
            "0|NULL");
}

TEST_F(AggregateFilterTest, GroupedFilterKeepsGroupsWithoutMatchingRows) {
  const std::string sql =
      "SELECT k, COUNT(*) FILTER (WHERE x > 0), SUM(y) FILTER (WHERE x > 5) "
      "FROM t GROUP BY k ORDER BY k";

  const std::string rows = Rows(sql);
  const std::string plan = Explain(sql);

  EXPECT_EQ(rows, "1|1|NULL;2|0|NULL;3|1|40;4|0|NULL");
  EXPECT_FALSE(Has(plan, "GroupedPipeline")) << plan;
  EXPECT_FALSE(Has(plan, "Selection:")) << plan;
  EXPECT_FALSE(Has(plan, kPushedMarker)) << plan;
}

TEST_F(AggregateFilterTest, HavingRejectingEmptyGroupsPushesDisjunction) {
  const std::string sql =
      "SELECT k, COUNT(*) FILTER (WHERE x > 0) AS c, SUM(y) FILTER (WHERE x "
      "> 5) AS s FROM t GROUP BY k HAVING COUNT(*) FILTER (WHERE x > 0) > 0 "
      "ORDER BY k";

  const std::string rows = Rows(sql);
  const std::string plan = Explain(sql);

  EXPECT_EQ(rows, "1|1|NULL;3|1|40");
  EXPECT_TRUE(Has(plan, kPushedMarker)) << plan;
}

TEST_F(AggregateFilterTest, HavingAcceptingEmptyGroupsKeepsInput) {
  const std::string is_null =
      "SELECT k, SUM(y) FILTER (WHERE x > 0) FROM t GROUP BY k HAVING "
      "SUM(y) FILTER (WHERE x > 0) IS NULL ORDER BY k";
  const std::string zero =
      "SELECT k FROM t GROUP BY k HAVING COUNT(*) FILTER (WHERE x > 0) = 0 "
      "ORDER BY k";
  const std::string key_ref =
      "SELECT k FROM t GROUP BY k HAVING COUNT(*) FILTER (WHERE x > 0) > 0 "
      "OR k = 2 ORDER BY k";

  EXPECT_EQ(Rows(is_null), "2|NULL;4|NULL");
  EXPECT_EQ(Rows(zero), "2;4");
  EXPECT_EQ(Rows(key_ref), "1;2;3");
  EXPECT_FALSE(Has(Explain(is_null), "Selection: (t.x > 0)"));
  EXPECT_FALSE(Has(Explain(zero), "Selection: (t.x > 0)"));
  EXPECT_FALSE(Has(Explain(key_ref), "Selection: (t.x > 0)"));
}

TEST_F(AggregateFilterTest, CaseWhenWithoutElseIsARowCondition) {
  const std::string sql =
      "SELECT SUM(CASE WHEN x > 0 THEN y END), MAX(CASE WHEN x > 5 THEN y "
      "END) FROM t";
  const std::string else_zero =
      "SELECT SUM(CASE WHEN x > 0 THEN y ELSE 0 END), COUNT(*) FROM t";

  EXPECT_EQ(Rows(sql), "50|40");
  EXPECT_TRUE(Has(Explain(sql), kPushedMarker));
  EXPECT_EQ(Rows(else_zero), "50|6");
  EXPECT_FALSE(Has(Explain(else_zero), "Selection: (t.x > 0)"));
}

TEST_F(AggregateFilterTest, CaseGroupedNeedsHavingThatRejectsEmptyGroups) {
  const std::string plain =
      "SELECT k, COUNT(CASE WHEN x > 0 THEN 1 END) FROM t GROUP BY k ORDER BY "
      "k";
  const std::string having =
      "SELECT k, COUNT(CASE WHEN x > 0 THEN 1 END) FROM t GROUP BY k HAVING "
      "COUNT(CASE WHEN x > 0 THEN 1 END) > 0 ORDER BY k";

  EXPECT_EQ(Rows(plain), "1|1;2|0;3|1;4|0");
  EXPECT_FALSE(Has(Explain(plain), "Selection: (t.x > 0)"));
  EXPECT_EQ(Rows(having), "1|1;3|1");
  EXPECT_TRUE(Has(Explain(having), "Selection: (t.x > 0)"));
}

TEST_F(AggregateFilterTest, ArgumentIsEvaluatedOnlyWhenFilterIsTrue) {
  EXPECT_EQ(Rows("SELECT COUNT(100 / x) FILTER (WHERE x <> 0), COUNT(100 / x) "
                 "FILTER (WHERE x > 0) FROM t"),
            "4|2");
  EXPECT_EQ(Rows("SELECT k, COUNT(100 / x) FILTER (WHERE x <> 0) FROM t GROUP "
                 "BY k ORDER BY k"),
            "1|2;2|0;3|1;4|1");
  EXPECT_EQ(Rows("SELECT COUNT(*) FILTER (WHERE 100 / x > 1) FROM t"), "ERROR");
  EXPECT_EQ(Rows("SELECT SUM(100 / x) FILTER (WHERE x >= 0) FROM t"), "ERROR");
}

TEST_F(AggregateFilterTest, DistinctAndNullPredicateSemantics) {
  EXPECT_EQ(Rows("SELECT COUNT(DISTINCT k) FILTER (WHERE x > 0), "
                 "AVG(y) FILTER (WHERE x IS NULL), COUNT(x) FILTER (WHERE "
                 "y >= 20) FROM t"),
            "2|50|2");
  EXPECT_EQ(Rows("SELECT COUNT(*) FILTER (WHERE x > 0), COUNT(*) FILTER "
                 "(WHERE NOT (x > 0)), COUNT(*) FROM t"),
            "2|3|6");
}

TEST_F(AggregateFilterTest, NonBasicAggregatesKeepTheirFilter) {
  EXPECT_EQ(Rows("SELECT COUNTIF(y > 15) FILTER (WHERE x > 0), "
                 "COUNTIF(y > 30) FILTER (WHERE x < 0) FROM t"),
            "1|0");
  EXPECT_EQ(Rows("SELECT k, STRING_AGG(CAST(y AS STRING), ',') FILTER (WHERE "
                 "x > 0) FROM t GROUP BY k ORDER BY k"),
            "1|\"10\";2|NULL;3|\"40\";4|NULL");
}

TEST_F(AggregateFilterTest, CorrelatedSubqueryWithFilterAggregate) {
  EXPECT_EQ(Rows("SELECT id, (SELECT COUNT(*) FILTER (WHERE t.x > 0) FROM t "
                 "WHERE t.k = o.k) FROM o ORDER BY id"),
            "1|1;2|0;3|0;4|0");
  EXPECT_EQ(Rows("SELECT id, (SELECT SUM(t.y) FILTER (WHERE t.x < 0) FROM t "
                 "WHERE t.k = o.k) FROM o ORDER BY id"),
            "1|20;2|NULL;3|NULL;4|NULL");
}

TEST_F(AggregateFilterTest, LiteralsRebindAcrossTemplateReplays) {
  EXPECT_EQ(Rows("SELECT COUNT(*) FILTER (WHERE x > 0) FROM t"), "2");
  EXPECT_EQ(Rows("SELECT COUNT(*) FILTER (WHERE x > 5) FROM t"), "1");
  EXPECT_EQ(Rows("SELECT COUNT(*) FILTER (WHERE x > -5) FROM t"), "5");
}

}  // namespace

}  // namespace tinylamb
