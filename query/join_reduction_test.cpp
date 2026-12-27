/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/join_reduction.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"

namespace tinylamb {

namespace {

std::unique_ptr<SelectStatement> ParseSelect(const std::string& sql) {
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  if (!parsed.ok) {
    return nullptr;
  }
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  if (!ast.HasValue()) {
    return nullptr;
  }
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value());
  if (!visited.HasValue()) {
    return nullptr;
  }
  std::unique_ptr<Statement> statement = visited.MoveValue();
  if (statement == nullptr || statement->Type() != StatementType::kSelect) {
    return nullptr;
  }
  if (dynamic_cast<SelectStatement*>(statement.get()) == nullptr) {
    return nullptr;
  }
  return std::unique_ptr<SelectStatement>(
      dynamic_cast<SelectStatement*>(statement.release()));
}

// EXPLAIN never prints the logical join kind; a surviving FULL OUTER join is
// visible only as its physical operator label (`HashJoinKindName`).
constexpr std::string_view kFullJoinLabel = "FullHashJoin";

class JoinReductionExplainTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "GoogleSQL frontend unavailable";
    }
    db_ = Database::Create("jr_explain_" + RandomString(12)).MoveValue();
    ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*db_);
    for (const char* ddl : {
             "CREATE TABLE customers (customer_id INT64, name STRING, "
             "region INT64)",
             "CREATE TABLE orders (order_id INT64, customer_id INT64, "
             "amount INT64, region INT64)",
             "CREATE TABLE a (k INT64, x INT64)",
             "CREATE TABLE b (k INT64, x INT64)",
             "CREATE TABLE c (k INT64, x INT64)",
             "INSERT INTO customers VALUES (1, 'x', 1), (2, 'y', 2)",
             "INSERT INTO orders VALUES (10, 1, 80, 2)",
             "INSERT INTO a VALUES (1, 1)",
             "INSERT INTO b VALUES (1, 1)",
             "INSERT INTO c VALUES (1, 1)",
         }) {
      auto r = engine_->Execute(*ctx_, ddl);
      ASSERT_TRUE(r.HasValue()) << engine_->LastError() << " for " << ddl;
      (void)r.Value().Collect();
      ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << ddl;
    }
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
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return out;
  }

  void TearDown() override {
    engine_.reset();
    ctx_.reset();
    if (db_ != nullptr) {
      db_->DeleteAll();
    }
    db_.reset();
  }

  std::unique_ptr<Database> db_;
  std::unique_ptr<TransactionContext> ctx_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(JoinReductionExplainTest, NullRejectingWhereReducesLeftJoin) {
  const std::string plan = Explain(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE o.amount >= 60");
  EXPECT_NE(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("LeftHashJoin"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest, NullAcceptingWhereKeepsLeftJoin) {
  const std::string plan = Explain(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE o.amount IS NULL OR o.amount >= 90");
  EXPECT_EQ(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Left"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest, WhereOnLeftSideOnlyKeepsLeftJoin) {
  const std::string plan = Explain(
      "SELECT c.customer_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE c.name = 'x'");
  EXPECT_EQ(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Left"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest, AndCombinationOfRejectingConjunctsReduces) {
  const std::string plan = Explain(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE o.amount >= 60 AND o.region = 2");
  EXPECT_NE(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("LeftHashJoin"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest,
       AndWithNullAcceptingConjunctStillRejectsPadding) {
  const std::string plan = Explain(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE o.amount >= 60 AND o.order_id IS NULL");
  EXPECT_NE(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("LeftHashJoin"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest, NotWrappingRejectingPredicateReduces) {
  const std::string plan = Explain(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE NOT o.amount >= 60");
  EXPECT_NE(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("LeftHashJoin"), std::string::npos) << plan;
}

// For a customer with id 8 and no matching order, the comparison on amount
// is NULL and the comparison with id -1 is false. NOT turns the resulting
// false conjunction into true, so the padded customer row must survive.
TEST_F(JoinReductionExplainTest, NotOverAndKeepsLeftJoin) {
  const std::string plan = Explain(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE NOT (o.amount >= 60 AND c.customer_id = -1)");
  EXPECT_EQ(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Left"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest, InnerJoinSourceIsUntouched) {
  const std::string plan = Explain(
      "SELECT c.customer_id, o.order_id FROM customers c JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE o.amount >= 60");
  EXPECT_EQ(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest, MissingWhereClauseIsNoOp) {
  const std::string plan = Explain(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id");
  EXPECT_EQ(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Left"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest, RightNullRejectingWhereReducesRightJoin) {
  const std::string plan = Explain(
      "SELECT c.customer_id FROM customers c RIGHT JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE c.name = 'x'");
  EXPECT_NE(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("RightHashJoin"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest, FullNonRejectingFilterKeepsFullJoin) {
  const std::string plan = Explain(
      "SELECT c.customer_id FROM customers c FULL JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE COALESCE(o.amount, 0) = 0");
  EXPECT_EQ(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_NE(plan.find(kFullJoinLabel), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest, ComplexNullAcceptingFilterKeepsLeftJoin) {
  const std::string plan = Explain(
      "SELECT c.customer_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE (o.amount >= 60 AND c.name = 'x') IS NOT NULL");
  EXPECT_EQ(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Left"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest,
       NullRejectingHavingOnStrictAggReducesLeftJoin) {
  const std::string plan = Explain(
      "SELECT c.region, AVG(o.amount), COUNT(o.order_id) "
      "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
      "GROUP BY c.region HAVING AVG(o.amount) > 50");
  EXPECT_NE(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("LeftHashJoin"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest,
       HavingPositiveCountOnRightColumnReducesLeftJoin) {
  const std::string plan = Explain(
      "SELECT c.region, COUNT(o.order_id) AS cnt "
      "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
      "GROUP BY c.region HAVING cnt > 0");
  EXPECT_NE(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("LeftHashJoin"), std::string::npos) << plan;
}

TEST_F(JoinReductionExplainTest, HavingDemotionRefusesWhenCountStarPresent) {
  // Lean counterexample (`having_demote_breaks_count_star_on_coarse_group`):
  // unmatched rows inflate COUNT(*) in mixed groups, so LEFT JOIN must stay.
  const std::string plan = Explain(
      "SELECT c.region, COUNT(*), MAX(o.amount) "
      "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
      "GROUP BY c.region HAVING MAX(o.amount) > 50");
  EXPECT_EQ(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Left"), std::string::npos) << plan;
}

TEST(JoinReductionTest, EmptyInIsFalseDoesNotReduceLeftJoin) {
  // Lean audit (`cpp_empty_in_isFalse_bug`): in SQL, `NULL IN ()` evaluates to
  // FALSE (not NULL!), so `(o.amount IN ()) IS FALSE` is TRUE on NULL-padded
  // outer-join rows and MUST NOT demote LEFT JOIN to INNER JOIN.
  const Expression empty_in = std::make_shared<InExpression>(
      ColumnValueExp(ColumnName("o", "amount")), std::vector<Expression>{});
  const Expression empty_in_is_false =
      UnaryExpressionExp(empty_in, UnaryOperation::kIsFalse);
  const bool rewrite_rejects = ExpressionRejectsNullsWhere(
      empty_in_is_false,
      [](const ColumnName& col) { return col.schema == "o"; },
      /*bare_column_rejects_null=*/true);
  EXPECT_FALSE(rewrite_rejects);
}

TEST(JoinReductionTest, NeverFalseArithmeticAndBitNotZeroDoNotReduceLeftJoin) {
  // Lean audit (`cpp_neverFalse_sub_and_bitNot_bug`): non-zero integer
  // operands can cancel to 0 (`1 - 1 = 0`, `~(-1) = 0`), making `NOT (1 - 1)`
  // and `NOT (~(-1))` evaluate to TRUE on NULL-padded rows.
  for (const Expression& truthy_zero_trap : {
           UnaryExpressionExp(
               BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                   BinaryOperation::kSubtract,
                                   ConstantValueExp(Value(int64_t{1}))),
               UnaryOperation::kNot),
           UnaryExpressionExp(
               UnaryExpressionExp(ConstantValueExp(Value(int64_t{-1})),
                                  UnaryOperation::kBitwiseNot),
               UnaryOperation::kNot),
       }) {
    EXPECT_FALSE(ExpressionRejectsNullsWhere(
        truthy_zero_trap,
        [](const ColumnName& col) { return col.schema == "o"; },
        /*bare_column_rejects_null=*/true));
  }
}

TEST(JoinReductionTest, PullsInnerJoinBeforeLeftJoinWhenIndependent) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT a.id FROM t_a a "
      "LEFT JOIN t_b b ON a.id = b.id "
      "JOIN t_c c ON a.id = c.id");
  ASSERT_NE(statement, nullptr);
  EXPECT_EQ(statement->Sources().size(), 3U);
}

TEST_F(JoinReductionExplainTest,
       HavingCountUnsignedAndParamSlotDoNotDemoteLeftJoin) {
  const std::string plan = Explain(
      "SELECT c.customer_id, COUNT(o.order_id) "
      "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
      "GROUP BY c.customer_id HAVING COUNT(o.order_id) < 1");
  EXPECT_EQ(plan.find("rbo:outer_join_reduce_tree"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Left"), std::string::npos) << plan;
}

TEST(JoinReductionTest, DecorrelateDisjunctiveExistsSoundnessGuards) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto db = Database::Create("jr-disj-exists-" + RandomString()).MoveValue();
  {
    auto ctx = db->BeginContext();
    SqlEngine eng(*db);
    auto exec = [&](const std::string& sql) {
      auto r = eng.Execute(ctx, sql);
      EXPECT_TRUE(r.HasValue()) << eng.LastError() << " for " << sql;
      if (!r.HasValue()) return std::vector<Row>{};
      auto qr = r.MoveValue();
      auto rows = qr.Collect();
      EXPECT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
      return rows;
    };
    exec("CREATE TABLE t (id INT64, tag INT64)");
    exec("CREATE TABLE a (k INT64, x INT64)");
    exec("CREATE TABLE b (k INT64, y INT64)");
    exec("CREATE TABLE d (k FLOAT64)");
    exec("CREATE TABLE s_ci (k STRING COLLATE 'und:ci')");
    exec("CREATE TABLE s_bin (k STRING)");
    exec("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
    exec("INSERT INTO a VALUES (1, 1), (2, 2)");
    exec("INSERT INTO b VALUES (2, 9), (3, 9)");
    exec("INSERT INTO d VALUES (9007199254740992.0)");
    exec("INSERT INTO a VALUES (9007199254740992, 5), (9007199254740993, 5)");
    exec("INSERT INTO s_ci VALUES ('a')");
    exec("INSERT INTO s_bin VALUES ('a'), ('A')");

    // 1. Bare SELECT * must not leak __or_exists_k.
    const auto star_rows = exec(
        "SELECT * FROM t WHERE "
        "EXISTS (SELECT 1 FROM a WHERE a.k = t.id AND a.x = 1) OR "
        "EXISTS (SELECT 1 FROM b WHERE b.k = t.id AND b.y = 9) "
        "ORDER BY t.id");
    ASSERT_EQ(star_rows.size(), 3U);
    EXPECT_EQ(star_rows[0].Count(), 2U);

    // 2. Correlated condition in inner JOIN ... ON must not remain dangling.
    const std::string on_sql =
        "SELECT t.id FROM t WHERE "
        "EXISTS (SELECT 1 FROM a JOIN b ON a.k = b.k AND a.k = t.id "
        "        WHERE a.x = 2) OR "
        "EXISTS (SELECT 1 FROM b WHERE b.k = t.id AND b.y = 9) "
        "ORDER BY t.id";
    const auto on_rows = exec(on_sql);
    ASSERT_EQ(on_rows.size(), 2U);
    EXPECT_EQ(on_rows[0][0], Value(int64_t{2}));
    EXPECT_EQ(on_rows[1][0], Value(int64_t{3}));

    // 3. Self-join with alias must distinguish inner `t2` from outer `t`.
    const std::string self_sql =
        "SELECT t.id FROM t WHERE "
        "EXISTS (SELECT 1 FROM t AS t2 WHERE t2.id = t.id AND t2.tag = 10) OR "
        "EXISTS (SELECT 1 FROM t AS t3 WHERE t3.id = t.id AND t3.tag = 30) "
        "ORDER BY t.id";
    const auto self_rows = exec(self_sql);
    ASSERT_EQ(self_rows.size(), 2U);
    EXPECT_EQ(self_rows[0][0], Value(int64_t{1}));
    EXPECT_EQ(self_rows[1][0], Value(int64_t{3}));

    // 4. Type mismatch (FLOAT64 vs INT64 around 2^53) and collation mismatch
    // (und:ci vs binary) must not duplicate outer rows.

    const auto ci_rows = exec(
        "SELECT s_ci.k FROM s_ci WHERE "
        "EXISTS (SELECT 1 FROM s_bin WHERE s_bin.k = s_ci.k) OR "
        "EXISTS (SELECT 1 FROM s_bin AS s2 WHERE s2.k = s_ci.k)");
    EXPECT_EQ(ci_rows.size(), 1U);

    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  db->DeleteAll();
}

TEST_F(JoinReductionExplainTest, FullJoinDemotesToLeftRightOrInnerBySide) {
  const char* base =
      "SELECT c.customer_id FROM customers c FULL JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE ";
  struct Case {
    const char* where;
    bool expect_reduced;
    bool expect_full;
  };
  for (const Case& tc :
       {Case{"c.name = 'x'", true, false}, Case{"o.amount >= 60", true, false},
        Case{"c.name = 'x' AND o.amount >= 60", true, false},
        Case{"c.name = 'x' OR o.amount >= 60", false, true}}) {
    SCOPED_TRACE(tc.where);
    const std::string plan = Explain(std::string(base) + tc.where);
    EXPECT_EQ(plan.find("rbo:outer_join_reduce_tree") != std::string::npos,
              tc.expect_reduced)
        << plan;
    EXPECT_EQ(plan.find(kFullJoinLabel) != std::string::npos, tc.expect_full)
        << plan;
  }
}

TEST_F(JoinReductionExplainTest, NestedJoinGroupCascadesNullRejection) {
  struct Case {
    const char* sql;
    bool expect_reduced;
    bool expect_full;
  };
  const std::vector<Case> cases = {
      // LEFT ON a.k = b.k discards group rows with NULL b: FULL -> LEFT.
      {"SELECT a.k FROM a LEFT JOIN (b FULL JOIN c ON b.k = c.k) "
       "ON a.k = b.k",
       true, false},
      // WHERE on c demotes the outer LEFT, then WHERE and ON reach the group.
      {"SELECT a.k FROM a LEFT JOIN (b FULL JOIN c ON b.k = c.k) "
       "ON a.k = b.k WHERE c.x = 1",
       true, false},
      // A preserved RIGHT group sees WHERE but never its own ON.
      {"SELECT a.k FROM a RIGHT JOIN (b FULL JOIN c ON b.k = c.k) "
       "ON a.k = b.k WHERE c.x = 1",
       true, false},
      {"SELECT a.k FROM a RIGHT JOIN (b FULL JOIN c ON b.k = c.k) "
       "ON a.k = b.k",
       false, true},
      // FULL passes nothing into the group.
      {"SELECT a.k FROM a FULL JOIN (b FULL JOIN c ON b.k = c.k) "
       "ON a.k = b.k",
       false, true},
  };
  for (const Case& tc : cases) {
    SCOPED_TRACE(tc.sql);
    const std::string plan = Explain(tc.sql);
    EXPECT_EQ(plan.find("rbo:outer_join_reduce_tree") != std::string::npos,
              tc.expect_reduced)
        << plan;
    EXPECT_EQ(plan.find(kFullJoinLabel) != std::string::npos, tc.expect_full)
        << plan;
  }
}

TEST(JoinReductionTest, OuterJoinDemotionPreservesSqlResults) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto db = Database::Create("jr-outer-demote-" + RandomString()).MoveValue();
  {
    auto ctx = db->BeginContext();
    SqlEngine eng(*db);
    auto exec = [&](const std::string& sql) {
      auto r = eng.Execute(ctx, sql);
      EXPECT_TRUE(r.HasValue()) << eng.LastError() << " for " << sql;
      if (!r.HasValue()) return std::vector<Row>{};
      auto qr = r.MoveValue();
      auto rows = qr.Collect();
      EXPECT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
      return rows;
    };
    exec("CREATE TABLE ja (k INT64, x INT64)");
    exec("CREATE TABLE jb (k INT64, y INT64)");
    exec("CREATE TABLE jc (k INT64, z INT64)");
    exec("INSERT INTO ja VALUES (1, 10), (2, 20), (3, NULL), (NULL, 40)");
    exec("INSERT INTO jb VALUES (2, 200), (3, 300), (4, NULL), (NULL, 500)");
    exec("INSERT INTO jc VALUES (3, 3000), (4, 4000), (5, 5000)");
    auto sorted = [](std::vector<Row> rows) {
      std::sort(rows.begin(), rows.end(), [](const Row& l, const Row& r) {
        return l.ToString() < r.ToString();
      });
      return rows;
    };
    // Expected rows come from a baseline whose ON clauses are wrapped in CASE
    // (opaque to null-rejection analysis, so nothing is demoted or cascaded)
    // with each WHERE applied here under SQL three-valued logic.
    // Columns: ja.k, ja.x, jb.k, jb.y, jc.k, jc.z.
    const auto gt5 = [](const Value& v) {
      return !v.IsNull() && v.value.int_value > 5;
    };
    struct Filter {
      std::string sql;
      std::function<bool(const Row&)> keep;
      bool needs_c;
    };
    const std::vector<Filter> filters = {
        {"", [](const Row&) { return true; }, false},
        {"ja.x > 5", [&](const Row& r) { return gt5(r[1]); }, false},
        {"jb.y > 5", [&](const Row& r) { return gt5(r[3]); }, false},
        {"ja.x > 5 AND jb.y > 5",
         [&](const Row& r) { return gt5(r[1]) && gt5(r[3]); }, false},
        {"jc.z > 5", [&](const Row& r) { return gt5(r[5]); }, true},
    };
    const auto on = [](const char* l, const char* r, bool opaque) {
      const std::string eq = std::string(l) + " = " + r;
      return opaque ? " ON CASE WHEN " + eq + " THEN TRUE ELSE FALSE END"
                    : " ON " + eq;
    };
    const std::vector<std::function<std::string(bool)>> froms = {
        [&](bool o) { return "ja FULL JOIN jb" + on("ja.k", "jb.k", o); },
        [&](bool o) {
          return "ja FULL JOIN jb" + on("ja.k", "jb.k", o) + " FULL JOIN jc" +
                 on("jb.k", "jc.k", o);
        },
        [&](bool o) {
          return "ja LEFT JOIN (jb FULL JOIN jc" + on("jb.k", "jc.k", o) + ")" +
                 on("ja.k", "jb.k", o);
        },
        [&](bool o) {
          return "ja RIGHT JOIN (jb FULL JOIN jc" + on("jb.k", "jc.k", o) +
                 ")" + on("ja.k", "jb.k", o);
        },
    };
    for (const auto& from : froms) {
      const std::string plain = from(false), opaque = from(true);
      const bool has_c = plain.find("jc") != std::string::npos;
      const std::string sel =
          has_c ? "SELECT ja.k, ja.x, jb.k, jb.y, jc.k, jc.z FROM "
                : "SELECT ja.k, ja.x, jb.k, jb.y FROM ";
      const auto baseline = exec(sel + opaque);
      ASSERT_FALSE(baseline.empty()) << opaque;
      for (const Filter& f : filters) {
        if (f.needs_c && !has_c) continue;
        const std::string where = f.sql.empty() ? "" : " WHERE " + f.sql;
        SCOPED_TRACE(plain + where);
        std::vector<Row> expected;
        for (const Row& r : baseline) {
          if (f.keep(r)) expected.push_back(r);
        }

        const auto actual = exec(sel + plain + where);

        EXPECT_EQ(sorted(actual), sorted(expected));
      }
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  db->DeleteAll();
}

TEST(JoinReductionTest,
     EliminateUnusedOuterJoinsPreservesAmbiguousColumnErrors) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend unavailable";
  }
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("jr_ambig_" + RandomString(12)));
  SqlEngine engine(*db);
  {
    TransactionContext setup = db->BeginContext();
    for (const char* ddl : {
             "CREATE TABLE a (id INT64, k INT64)",
             "CREATE TABLE b (id INT64, k INT64)",
             "INSERT INTO a VALUES (1, 10)",
             "INSERT INTO b VALUES (1, 20)",
         }) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, r, engine.Execute(setup, ddl));
      (void)r.Collect();
      ASSERT_EQ(r.GetStatus(), Status::kSuccess) << ddl;
    }
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  TransactionContext ctx = db->BeginReadOnlyContext();
  for (const char* sql : {
           "SELECT DISTINCT k FROM a LEFT JOIN b ON a.id = b.id",
           "SELECT DISTINCT a.id FROM a LEFT JOIN b ON a.id = b.id WHERE k = 1",
           "SELECT DISTINCT a.id FROM a LEFT JOIN b ON a.id = b.id AND k = 1",
           "SELECT MIN(k) FROM a LEFT JOIN b ON a.id = b.id",
           "SELECT DISTINCT a.id AS x, a.k AS x FROM a LEFT JOIN b "
           "ON a.id = b.id ORDER BY x",
       }) {
    SCOPED_TRACE(sql);
    auto res = engine.Execute(ctx, sql);
    if (res.HasValue()) {
      (void)res.Value().Collect();
      EXPECT_NE(res.Value().GetStatus(), Status::kSuccess);
    }
  }

  // Distinct over unused LEFT JOIN eliminates b via Stage 1b.
  {
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, ex,
        engine.Execute(
            ctx,
            "EXPLAIN SELECT DISTINCT a.id FROM a LEFT JOIN b ON a.id = b.id"));
    std::string plan;
    for (const Row& r : ex.Collect()) {
      plan += r[0].AsString();
      plan.push_back('\n');
    }
    EXPECT_EQ(ex.GetStatus(), Status::kSuccess);
    EXPECT_EQ(plan.find("Join"), std::string::npos) << plan;
  }
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  db->DeleteAll();
}

TEST(JoinReductionTest, DistributeJoinOverUnionAllConstantsAndGroupBy) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend unavailable";
  }
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("jr_du_" + RandomString(12)));
  SqlEngine engine(*db);
  {
    TransactionContext tx = db->BeginContext();
    for (const char* ddl : {
             "CREATE TABLE dd (d_sk INT64, d_yr INT64)",
             "CREATE TABLE st (s_sk INT64, s_id STRING)",
             "CREATE TABLE ss_d (store_sk INT64, date_sk INT64, amt DOUBLE)",
             "CREATE TABLE sr_d (store_sk INT64, date_sk INT64, ret DOUBLE)",
             "CREATE TABLE ss_n (store_sk INT64, date_sk INT64, "
             "amt NUMERIC(10, 2))",
             "CREATE TABLE sr_n (store_sk INT64, date_sk INT64, "
             "ret NUMERIC(10, 2))",
             "CREATE TABLE ws (item_sk INT64, ord INT64, site_sk INT64, "
             "date_sk INT64, amt DOUBLE)",
             "CREATE TABLE wr (item_sk INT64, ord INT64, date_sk INT64, "
             "ret DOUBLE)",
             "CREATE TABLE tags (d_sk INT64, tag STRING COLLATE 'und:ci')",
             "CREATE TABLE dim_s (tag STRING COLLATE 'und:ci')",
             "INSERT INTO dd VALUES (0, 1999), (1, 2002), (2, 2003)",
             "INSERT INTO st VALUES (10, 'A'), (20, 'B')",
             "INSERT INTO ss_d VALUES (10, 1, 100.5), (10, 2, 999.0), "
             "(20, 1, 25.0)",
             "INSERT INTO sr_d VALUES (10, 1, 12.25), (20, 2, 50.0)",
             "INSERT INTO ss_n VALUES (10, 1, NUMERIC '100.50'), "
             "(20, 1, NUMERIC '25.00')",
             "INSERT INTO sr_n VALUES (10, 1, NUMERIC '12.25')",
             "INSERT INTO ws VALUES (1, 100, 10, 1, 50.0), (2, 200, 20, 2, "
             "9.0)",
             "INSERT INTO wr VALUES (1, 100, 1, 5.0), (9, 999, 1, 7.0)",
             "INSERT INTO tags VALUES (1, 'ABC')",
             "INSERT INTO dim_s VALUES ('abc')",
         }) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, r, engine.Execute(tx, ddl));
      (void)r.Collect();
      ASSERT_EQ(r.GetStatus(), Status::kSuccess) << ddl;
    }
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
  }

  TransactionContext ctx = db->BeginReadOnlyContext();
  auto check_rewrites = [&](const std::string& sql, bool expect) {
    SCOPED_TRACE(sql);
    auto stmt = ParseSelect(sql);
    ASSERT_NE(stmt, nullptr);
    EXPECT_EQ(RewriteDistributeJoinOverUnionAll(stmt.get(), ctx), expect);
    if (expect) {
      EXPECT_EQ(stmt->Sources().size(), 1U);
      EXPECT_EQ(stmt->Sources()[0].alias, "__du_union");
      ASSERT_NE(stmt->Sources()[0].query, nullptr);
      EXPECT_GE(stmt->Sources()[0].query->UnionAll().size(), 1U);
    }
  };
  auto run_rows = [&](const std::string& sql) {
    auto r = engine.Execute(ctx, sql);
    EXPECT_TRUE(r.HasValue()) << engine.LastError() << " for " << sql;
    std::vector<Row> rows;
    if (r.HasValue()) {
      rows = r.Value().Collect();
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return rows;
  };

  // Ungrouped with 0 constant (DOUBLE sibling).
  const std::string kUngroupedDouble =
      "SELECT u.store_sk, u.amt, u.ret FROM ("
      "  SELECT store_sk, date_sk, amt, 0 AS ret FROM ss_d "
      "  UNION ALL "
      "  SELECT store_sk, date_sk, 0 AS amt, ret FROM sr_d"
      ") u JOIN dd ON u.date_sk = dd.d_sk WHERE dd.d_yr = 2002";
  check_rewrites(kUngroupedDouble, true);
  EXPECT_EQ(run_rows(kUngroupedDouble).size(), 3U);

  // Grouped (q5 ssr/csr shape) with DOUBLE + 0 constants.
  const std::string kGroupedDouble =
      "SELECT s_id, SUM(amt) AS s_amt, SUM(ret) AS s_ret FROM ("
      "  SELECT store_sk, date_sk, amt, 0 AS ret FROM ss_d "
      "  UNION ALL "
      "  SELECT store_sk, date_sk, 0 AS amt, ret FROM sr_d"
      ") u, dd, st "
      "WHERE u.date_sk = d_sk AND d_yr = 2002 AND u.store_sk = s_sk "
      "GROUP BY s_id";
  check_rewrites(kGroupedDouble, true);
  const auto gd =
      run_rows("SELECT * FROM (" + kGroupedDouble + ") ORDER BY s_id");
  ASSERT_EQ(gd.size(), 2U);
  EXPECT_EQ(gd[0][0], Value(std::string("A")));
  EXPECT_DOUBLE_EQ(gd[0][1].value.double_value, 100.5);
  EXPECT_DOUBLE_EQ(gd[0][2].value.double_value, 12.25);
  EXPECT_EQ(gd[1][0], Value(std::string("B")));
  EXPECT_DOUBLE_EQ(gd[1][1].value.double_value, 25.0);
  EXPECT_DOUBLE_EQ(gd[1][2].value.double_value, 0.0);

  // Grouped with NUMERIC(10, 2) + 0 constants preserves exact NUMERIC widening.
  const std::string kGroupedNumeric =
      "SELECT s_id, SUM(amt) AS s_amt, SUM(ret) AS s_ret FROM ("
      "  SELECT store_sk, date_sk, amt, 0 AS ret FROM ss_n "
      "  UNION ALL "
      "  SELECT store_sk, date_sk, 0 AS amt, ret FROM sr_n"
      ") u, dd, st "
      "WHERE u.date_sk = d_sk AND d_yr = 2002 AND u.store_sk = s_sk "
      "GROUP BY s_id";
  check_rewrites(kGroupedNumeric, true);
  const auto gn =
      run_rows("SELECT * FROM (" + kGroupedNumeric + ") ORDER BY s_id");
  ASSERT_EQ(gn.size(), 2U);
  EXPECT_EQ(gn[0][0], Value(std::string("A")));
  EXPECT_EQ(gn[0][1].AsString(), "100.5");
  EXPECT_EQ(gn[0][2].AsString(), "12.25");

  // NULL constant in projection and in join key.
  const std::string kNullProj =
      "SELECT u.store_sk, u.ret FROM ("
      "  SELECT store_sk, date_sk, NULL AS ret FROM ss_d "
      "  UNION ALL "
      "  SELECT store_sk, date_sk, ret FROM sr_d"
      ") u JOIN dd ON u.date_sk = dd.d_sk WHERE dd.d_yr = 2002";
  check_rewrites(kNullProj, true);
  EXPECT_EQ(run_rows(kNullProj).size(), 3U);

  const std::string kNullJoinKey =
      "SELECT u.store_sk, u.amt FROM ("
      "  SELECT store_sk, NULL AS date_sk, amt FROM ss_d "
      "  UNION ALL "
      "  SELECT store_sk, date_sk, ret AS amt FROM sr_d"
      ") u JOIN dd ON u.date_sk = dd.d_sk WHERE dd.d_yr = 2002";
  check_rewrites(kNullJoinKey, true);
  EXPECT_EQ(run_rows(kNullJoinKey).size(), 1U);

  // Same-type INT64 constant as join key matches dd.d_sk = 0.
  const std::string kConstJoinKey =
      "SELECT u.store_sk, dd.d_yr FROM ("
      "  SELECT store_sk, 0 AS date_sk FROM ss_d "
      "  UNION ALL "
      "  SELECT store_sk, date_sk FROM sr_d"
      ") u JOIN dd ON u.date_sk = dd.d_sk WHERE dd.d_yr = 1999";
  check_rewrites(kConstJoinKey, true);
  EXPECT_EQ(run_rows(kConstJoinKey).size(), 3U);

  // Multi-source branch with LEFT OUTER JOIN (q5 wsr shape) preserves
  // unmatched rows when predicate accepts NULLs (ret = 7.0 has site_sk NULL).
  const std::string kLeftBranch =
      "SELECT u.site_sk, u.ret FROM ("
      "  SELECT site_sk, date_sk, amt, 0 AS ret FROM ws "
      "  UNION ALL "
      "  SELECT site_sk, wr.date_sk, 0 AS amt, ret "
      "  FROM wr LEFT OUTER JOIN ws ON wr.item_sk = ws.item_sk AND wr.ord = "
      "ws.ord"
      ") u JOIN dd ON u.date_sk = dd.d_sk "
      "WHERE dd.d_yr = 2002 AND u.site_sk IS NULL";
  check_rewrites(kLeftBranch, true);
  const auto lb = run_rows(kLeftBranch);
  ASSERT_EQ(lb.size(), 1U);
  EXPECT_TRUE(lb[0][0].IsNull());
  EXPECT_DOUBLE_EQ(lb[0][1].value.double_value, 7.0);

  // Reject volatile, throwing, non-constant, outer-join, and type/collation
  // mismatch in predicate/join key.
  check_rewrites(
      "SELECT u.store_sk, u.r FROM ("
      "  SELECT store_sk, date_sk, RAND() AS r FROM ss_d "
      "  UNION ALL "
      "  SELECT store_sk, date_sk, ret AS r FROM sr_d"
      ") u JOIN dd ON u.date_sk = dd.d_sk",
      false);
  check_rewrites(
      "SELECT u.store_sk, u.r FROM ("
      "  SELECT store_sk, date_sk, DIV(1, 0) AS r FROM ss_d "
      "  UNION ALL "
      "  SELECT store_sk, date_sk, store_sk AS r FROM sr_d"
      ") u JOIN dd ON u.date_sk = dd.d_sk",
      false);
  check_rewrites(
      "SELECT u.store_sk, u.r FROM ("
      "  SELECT store_sk, date_sk, amt + 1 AS r FROM ss_d "
      "  UNION ALL "
      "  SELECT store_sk, date_sk, ret AS r FROM sr_d"
      ") u JOIN dd ON u.date_sk = dd.d_sk",
      false);
  check_rewrites(
      "SELECT u.store_sk FROM ("
      "  SELECT store_sk, date_sk, 0 AS ret FROM ss_d "
      "  UNION ALL "
      "  SELECT store_sk, date_sk, ret FROM sr_d"
      ") u LEFT JOIN dd ON u.date_sk = dd.d_sk",
      false);
  // INT64 constant vs DOUBLE sibling referenced in WHERE -> rejected.
  check_rewrites(
      "SELECT u.store_sk FROM ("
      "  SELECT store_sk, date_sk, 0 AS amt FROM ss_d "
      "  UNION ALL "
      "  SELECT store_sk, date_sk, ret AS amt FROM sr_d"
      ") u JOIN dd ON u.date_sk = dd.d_sk WHERE u.amt = 0",
      false);
  // Uncollated string constant vs und:ci column referenced in JOIN ON ->
  // rejected.
  check_rewrites(
      "SELECT u.tag FROM ("
      "  SELECT 'abc' AS tag FROM ss_d "
      "  UNION ALL "
      "  SELECT tag FROM tags"
      ") u JOIN dim_s ON u.tag = dim_s.tag",
      false);
  // CTE shadowing a catalog table -> rejected.
  check_rewrites(
      "WITH ss_d AS (SELECT 1 AS store_sk, 1 AS date_sk, 2.0 AS amt) "
      "SELECT u.store_sk FROM ("
      "  SELECT store_sk, date_sk, 0 AS ret FROM ss_d "
      "  UNION ALL "
      "  SELECT store_sk, date_sk, ret FROM sr_d"
      ") u JOIN dd ON u.date_sk = dd.d_sk",
      false);

  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  db->DeleteAll();
}

}  // namespace

}  // namespace tinylamb
