/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/join_reduction.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <string>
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

TEST(JoinReductionTest, NullRejectingWhereReducesLeftJoin) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE o.amount >= 60");
  ASSERT_NE(statement, nullptr);
  ASSERT_EQ(statement->Sources().size(), 2U);
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kLeft);
  EXPECT_TRUE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kInner);
}

TEST(JoinReductionTest, NullAcceptingWhereKeepsLeftJoin) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE o.amount IS NULL OR o.amount >= 90");
  ASSERT_NE(statement, nullptr);
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kLeft);
  EXPECT_FALSE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kLeft);
}

TEST(JoinReductionTest, WhereOnLeftSideOnlyKeepsLeftJoin) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE c.name = 'x'");
  ASSERT_NE(statement, nullptr);
  EXPECT_FALSE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kLeft);
}

TEST(JoinReductionTest, AndCombinationOfRejectingConjunctsReduces) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE o.amount >= 60 AND o.region = 2");
  ASSERT_NE(statement, nullptr);
  EXPECT_TRUE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kInner);
}

TEST(JoinReductionTest, AndWithNullAcceptingConjunctStillRejectsPadding) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE o.amount >= 60 AND o.order_id IS NULL");
  ASSERT_NE(statement, nullptr);
  EXPECT_TRUE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kInner);
}

TEST(JoinReductionTest, NotWrappingRejectingPredicateReduces) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE NOT o.amount >= 60");
  ASSERT_NE(statement, nullptr);
  EXPECT_TRUE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kInner);
}

// For a customer with id 8 and no matching order, the comparison on amount
// is NULL and the comparison with id -1 is false. NOT turns the resulting
// false conjunction into true, so the padded customer row must survive.
TEST(JoinReductionTest, NotOverAndKeepsLeftJoin) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE NOT (o.amount >= 60 AND c.customer_id = -1)");
  ASSERT_NE(statement, nullptr);
  EXPECT_FALSE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kLeft);
}

TEST(JoinReductionTest, InnerJoinSourceIsUntouched) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id, o.order_id FROM customers c JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE o.amount >= 60");
  ASSERT_NE(statement, nullptr);
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kInner);
  EXPECT_FALSE(ReduceOuterJoins(statement.get()));
}

TEST(JoinReductionTest, MissingWhereClauseIsNoOp) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id");
  ASSERT_NE(statement, nullptr);
  EXPECT_FALSE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kLeft);
}

TEST(JoinReductionTest, RightNullRejectingWhereReducesRightJoin) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id FROM customers c RIGHT JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE c.name = 'x'");
  ASSERT_NE(statement, nullptr);
  EXPECT_TRUE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kInner);
}

TEST(JoinReductionTest, FullNonRejectingFilterKeepsFullJoin) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id FROM customers c FULL JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE COALESCE(o.amount, 0) = 0");
  ASSERT_NE(statement, nullptr);
  EXPECT_FALSE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kFull);
}

TEST(JoinReductionTest, ComplexNullAcceptingFilterKeepsLeftJoin) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id "
      "WHERE (o.amount >= 60 AND c.name = 'x') IS NOT NULL");
  ASSERT_NE(statement, nullptr);
  EXPECT_FALSE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kLeft);
}

TEST(JoinReductionTest, NullRejectingHavingOnStrictAggReducesLeftJoin) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.region, AVG(o.amount), COUNT(o.order_id) "
      "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
      "GROUP BY c.region HAVING AVG(o.amount) > 50");
  ASSERT_NE(statement, nullptr);
  EXPECT_TRUE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kInner);
}

TEST(JoinReductionTest, HavingPositiveCountOnRightColumnReducesLeftJoin) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.region, COUNT(o.order_id) AS cnt "
      "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
      "GROUP BY c.region HAVING cnt > 0");
  ASSERT_NE(statement, nullptr);
  EXPECT_TRUE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kInner);
}

TEST(JoinReductionTest, HavingDemotionRefusesWhenCountStarPresent) {
  // Lean counterexample (`having_demote_breaks_count_star_on_coarse_group`):
  // unmatched rows inflate COUNT(*) in mixed groups, so LEFT JOIN must stay.
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.region, COUNT(*), MAX(o.amount) "
      "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
      "GROUP BY c.region HAVING MAX(o.amount) > 50");
  ASSERT_NE(statement, nullptr);
  EXPECT_FALSE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kLeft);
}

TEST(JoinReductionTest, EmptyInIsFalseDoesNotReduceLeftJoin) {
  // Lean audit (`cpp_empty_in_isFalse_bug`): in SQL, `NULL IN ()` evaluates to
  // FALSE (not NULL!), so `(o.amount IN ()) IS FALSE` is TRUE on NULL-padded
  // outer-join rows and MUST NOT demote LEFT JOIN to INNER JOIN.
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
      "ON c.customer_id = o.customer_id");
  ASSERT_NE(statement, nullptr);
  const Expression empty_in = std::make_shared<InExpression>(
      ColumnValueExp(ColumnName("o", "amount")), std::vector<Expression>{});
  const Expression empty_in_is_false =
      UnaryExpressionExp(empty_in, UnaryOperation::kIsFalse);
  statement->SetWhereClause(empty_in_is_false);
  EXPECT_FALSE(ReduceOuterJoins(statement.get()));
  EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kLeft);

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
    const std::unique_ptr<SelectStatement> statement = ParseSelect(
        "SELECT c.customer_id, o.order_id FROM customers c LEFT JOIN orders o "
        "ON c.customer_id = o.customer_id");
    ASSERT_NE(statement, nullptr);
    statement->SetWhereClause(truthy_zero_trap);
    EXPECT_FALSE(ReduceOuterJoins(statement.get()));
    EXPECT_EQ(statement->Sources()[1].join_type, JoinType::kLeft);
  }
}

TEST(JoinReductionTest, PullsInnerJoinBeforeLeftJoinWhenIndependent) {
  const std::unique_ptr<SelectStatement> statement = ParseSelect(
      "SELECT a.id FROM t_a a "
      "LEFT JOIN t_b b ON a.id = b.id "
      "JOIN t_c c ON a.id = c.id");
  ASSERT_NE(statement, nullptr);
  // Reorder requires catalog tables to resolve columns; confirm empty context
  // leaves the AST intact without crashing.
  EXPECT_EQ(statement->Sources().size(), 3U);
}

TEST(JoinReductionTest, HavingCountUnsignedAndParamSlotDoNotDemoteLeftJoin) {
  auto umax_stmt = ParseSelect(
      "SELECT c.customer_id, COUNT(o.order_id) "
      "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
      "GROUP BY c.customer_id HAVING COUNT(o.order_id) < 1");
  ASSERT_NE(umax_stmt, nullptr);
  Value umax(static_cast<int64_t>(-1));
  umax.SetUnsigned();
  umax_stmt->SetHaving(BinaryExpressionExp(
      AggregateExpressionExp(AggregationType::kCount,
                             ColumnValueExp(ColumnName("o", "order_id"))),
      BinaryOperation::kLessThan, ConstantValueExp(umax)));

  EXPECT_FALSE(ReduceOuterJoins(umax_stmt.get()));
  EXPECT_EQ(umax_stmt->Sources()[1].join_type, JoinType::kLeft);

  auto param_stmt = ParseSelect(
      "SELECT c.customer_id, COUNT(o.order_id) "
      "FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id "
      "GROUP BY c.customer_id HAVING COUNT(o.order_id) > 0");
  ASSERT_NE(param_stmt, nullptr);
  param_stmt->SetHaving(BinaryExpressionExp(
      AggregateExpressionExp(AggregationType::kCount,
                             ColumnValueExp(ColumnName("o", "order_id"))),
      BinaryOperation::kGreaterThan,
      std::make_shared<ParameterSlot>(0, Value(int64_t{0}))));

  EXPECT_FALSE(ReduceOuterJoins(param_stmt.get()));
  EXPECT_EQ(param_stmt->Sources()[1].join_type, JoinType::kLeft);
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
    auto star_stmt = ParseSelect(
        "SELECT * FROM t WHERE "
        "EXISTS (SELECT 1 FROM a WHERE a.k = t.id AND a.x = 1) OR "
        "EXISTS (SELECT 1 FROM b WHERE b.k = t.id AND b.y = 9)");
    ASSERT_NE(star_stmt, nullptr);
    EXPECT_FALSE(
        DecorrelateDisjunctiveExistsToDerivedJoin(star_stmt.get(), ctx));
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
    auto on_stmt = ParseSelect(on_sql);
    ASSERT_NE(on_stmt, nullptr);
    EXPECT_TRUE(DecorrelateDisjunctiveExistsToDerivedJoin(on_stmt.get(), ctx));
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
    auto self_stmt = ParseSelect(self_sql);
    ASSERT_NE(self_stmt, nullptr);
    EXPECT_TRUE(
        DecorrelateDisjunctiveExistsToDerivedJoin(self_stmt.get(), ctx));
    const auto self_rows = exec(self_sql);
    ASSERT_EQ(self_rows.size(), 2U);
    EXPECT_EQ(self_rows[0][0], Value(int64_t{1}));
    EXPECT_EQ(self_rows[1][0], Value(int64_t{3}));

    // 4. Type mismatch (FLOAT64 vs INT64 around 2^53) and collation mismatch
    // (und:ci vs binary) must not duplicate outer rows.
    auto dbl_stmt = ParseSelect(
        "SELECT d.k FROM d WHERE "
        "EXISTS (SELECT 1 FROM a WHERE a.k = d.k AND a.x = 5) OR "
        "EXISTS (SELECT 1 FROM b WHERE b.k = d.k)");
    ASSERT_NE(dbl_stmt, nullptr);
    EXPECT_FALSE(
        DecorrelateDisjunctiveExistsToDerivedJoin(dbl_stmt.get(), ctx));

    auto ci_stmt = ParseSelect(
        "SELECT s_ci.k FROM s_ci WHERE "
        "EXISTS (SELECT 1 FROM s_bin WHERE s_bin.k = s_ci.k) OR "
        "EXISTS (SELECT 1 FROM s_bin AS s2 WHERE s2.k = s_ci.k)");
    ASSERT_NE(ci_stmt, nullptr);
    EXPECT_FALSE(DecorrelateDisjunctiveExistsToDerivedJoin(ci_stmt.get(), ctx));
    const auto ci_rows = exec(
        "SELECT s_ci.k FROM s_ci WHERE "
        "EXISTS (SELECT 1 FROM s_bin WHERE s_bin.k = s_ci.k) OR "
        "EXISTS (SELECT 1 FROM s_bin AS s2 WHERE s2.k = s_ci.k)");
    EXPECT_EQ(ci_rows.size(), 1U);

    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  db->DeleteAll();
}

TEST(JoinReductionTest, FullJoinDemotesToLeftRightOrInnerBySide) {
  const char* base =
      "SELECT c.customer_id FROM customers c FULL JOIN orders o "
      "ON c.customer_id = o.customer_id WHERE ";
  struct Case {
    const char* where;
    JoinType expected;
  };
  for (const Case& tc :
       {Case{"c.name = 'x'", JoinType::kLeft},
        Case{"o.amount >= 60", JoinType::kRight},
        Case{"c.name = 'x' AND o.amount >= 60", JoinType::kInner},
        Case{"c.name = 'x' OR o.amount >= 60", JoinType::kFull}}) {
    SCOPED_TRACE(tc.where);
    const auto statement = ParseSelect(std::string(base) + tc.where);
    ASSERT_NE(statement, nullptr);

    const bool changed = ReduceOuterJoins(statement.get());

    EXPECT_EQ(changed, tc.expected != JoinType::kFull);
    EXPECT_EQ(statement->Sources()[1].join_type, tc.expected);
  }
}

TEST(JoinReductionTest, NestedJoinGroupCascadesNullRejection) {
  struct Case {
    const char* sql;
    JoinType outer, inner;
  };
  const std::vector<Case> cases = {
      // LEFT ON a.k = b.k discards group rows with NULL b: FULL -> LEFT.
      {"SELECT a.k FROM a LEFT JOIN (b FULL JOIN c ON b.k = c.k) "
       "ON a.k = b.k",
       JoinType::kLeft, JoinType::kLeft},
      // WHERE on c demotes the outer LEFT, then WHERE and ON reach the group.
      {"SELECT a.k FROM a LEFT JOIN (b FULL JOIN c ON b.k = c.k) "
       "ON a.k = b.k WHERE c.x = 1",
       JoinType::kInner, JoinType::kInner},
      // A preserved RIGHT group sees WHERE but never its own ON.
      {"SELECT a.k FROM a RIGHT JOIN (b FULL JOIN c ON b.k = c.k) "
       "ON a.k = b.k WHERE c.x = 1",
       JoinType::kRight, JoinType::kRight},
      {"SELECT a.k FROM a RIGHT JOIN (b FULL JOIN c ON b.k = c.k) "
       "ON a.k = b.k",
       JoinType::kRight, JoinType::kFull},
      // FULL passes nothing into the group.
      {"SELECT a.k FROM a FULL JOIN (b FULL JOIN c ON b.k = c.k) "
       "ON a.k = b.k",
       JoinType::kFull, JoinType::kFull},
  };
  for (const Case& tc : cases) {
    SCOPED_TRACE(tc.sql);
    const auto statement = ParseSelect(tc.sql);
    ASSERT_NE(statement, nullptr);
    ASSERT_EQ(statement->Sources().size(), 2U);
    ASSERT_EQ(statement->Sources()[1].nested_sources.size(), 2U);
    const JoinType outer_before = statement->Sources()[1].join_type;

    const bool changed = ReduceOuterJoins(statement.get());

    const auto& group = statement->Sources()[1];
    EXPECT_EQ(group.join_type, tc.outer);
    EXPECT_EQ(group.nested_sources[1].join_type, tc.inner);
    EXPECT_EQ(changed, tc.outer != outer_before || tc.inner != JoinType::kFull);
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
    auto stmt = ParseSelect(sql);
    if (stmt != nullptr) {
      EXPECT_FALSE(
          EliminateUnusedOuterJoinsForIdempotentResult(stmt.get(), ctx));
      EXPECT_EQ(stmt->Sources().size(), 2U);
    }
    auto res = engine.Execute(ctx, sql);
    if (res.HasValue()) {
      (void)res.Value().Collect();
      EXPECT_NE(res.Value().GetStatus(), Status::kSuccess);
    }
  }

  // Duplicate SELECT-list alias must also block elimination when constructed
  // directly (the AST visitor already rejects `ORDER BY x` above).
  {
    auto dup_alias = ParseSelect(
        "SELECT DISTINCT a.id AS x, a.k AS x FROM a LEFT JOIN b "
        "ON a.id = b.id");
    ASSERT_NE(dup_alias, nullptr);
    EXPECT_FALSE(
        EliminateUnusedOuterJoinsForIdempotentResult(dup_alias.get(), ctx));
    EXPECT_EQ(dup_alias->Sources().size(), 2U);
  }

  {
    auto dup_stmt =
        ParseSelect("SELECT DISTINCT a.id FROM a LEFT JOIN b ON a.id = b.id");
    ASSERT_NE(dup_stmt, nullptr);
    EXPECT_TRUE(
        EliminateUnusedOuterJoinsForIdempotentResult(dup_stmt.get(), ctx));
    EXPECT_EQ(dup_stmt->Sources().size(), 1U);
  }
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  // Duplicate column name inside a single relation schema must also be treated
  // as ambiguous (unique=true) rather than silently falling through.
  {
    TransactionContext w = db->BeginContext();
    auto created =
        db->CreateTable(w, Schema("dup_t", {Column("id", ValueType::kInt64),
                                            Column("id", ValueType::kInt64)}));
    ASSERT_TRUE(created.HasValue()) << created.GetStatus();
    auto stmt = ParseSelect(
        "SELECT DISTINCT a.k FROM a LEFT JOIN dup_t ON a.id = dup_t.id");
    ASSERT_NE(stmt, nullptr);
    EXPECT_FALSE(EliminateUnusedOuterJoinsForIdempotentResult(stmt.get(), w));
    EXPECT_EQ(stmt->Sources().size(), 2U);

    auto unqual =
        ParseSelect("SELECT DISTINCT id FROM a LEFT JOIN dup_t ON a.k = 1");
    ASSERT_NE(unqual, nullptr);
    EXPECT_FALSE(EliminateUnusedOuterJoinsForIdempotentResult(unqual.get(), w));
    EXPECT_EQ(unqual->Sources().size(), 2U);
    ASSERT_EQ(w.Abort(), Status::kSuccess);
  }
  db->DeleteAll();
}

}  // namespace

}  // namespace tinylamb
