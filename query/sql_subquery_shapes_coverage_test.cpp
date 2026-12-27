/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// SQL coverage for the subquery runtime (executor/detail/subquery_runtime.cpp):
// correlated and uncorrelated scalar/IN/EXISTS shapes, three-valued NULL
// membership, quantified comparisons, row-value IN, EXISTS normalization,
// subqueries inside HAVING / derived tables / UNNEST, and repeated execution
// of cached subqueries.

#include <gtest/gtest.h>

#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/spill_file.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/executor_base.hpp"
#include "expression/constant_value.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/query_expression.hpp"
#include "expression/statement.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {
std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  StatusOr<QueryResult> result = engine->Execute(*ctx, sql);
  if (!result.HasValue()) {
    if (engine->LastError().empty()) {
      result = engine->Execute(*ctx, sql);
    }
    if (!result.HasValue()) {
      throw std::runtime_error(engine->LastError());
    }
  }
  std::vector<Row> rows;
  QueryResult drained = result.MoveValue();
  Row row;
  while (drained.Next(&row)) {
    rows.push_back(row);
    row = Row();
  }
  if (drained.GetStatus() != Status::kSuccess) {
    throw std::runtime_error(drained.GetStatus().GetMessage());
  }
  return rows;
}

std::string JoinFirstColumn(const std::vector<Row>& rows) {
  std::string out;
  for (const Row& row : rows) {
    if (!out.empty()) {
      out += ",";
    }
    out += row[0].AsString();
  }
  return out;
}
}  // namespace

TEST(SqlSubquerySpillTest,
     ReadFailureReachesScalarArrayAndQuantifiedConsumers) {
  using namespace relational_detail;
  auto statement = std::make_shared<SelectStatement>();
  auto relation = std::make_shared<Relation>();
  relation->schema = Schema("", {Column("v", ValueType::kInt64)});
  relation->spill = std::make_shared<SpillFile>();
  ASSERT_EQ(relation->spill->Append(Row({Value(1)})), Status::kSuccess);
  ASSERT_EQ(relation->spill->FinishWriting(), Status::kSuccess);
  std::error_code error;
  std::filesystem::resize_file(relation->spill->Path(), 0, error);
  ASSERT_FALSE(error) << error.message();
  ExecutionRuntime runtime;
  runtime.uncorrelated_results.emplace(statement.get(), relation);
  TransactionContext context(Transaction{}, nullptr);
  context.set_execution_runtime(&runtime);

  class SpillRelationEvalContext final : public EvaluationContext {
   public:
    explicit SpillRelationEvalContext(const Relation& rel) : rel_(rel) {}
    StatusOr<std::vector<Value>> RunSubquery(
        const SelectStatement& /*statement*/,
        const Row* /*outer_row*/) override {
      std::vector<Value> values;
      RETURN_IF_FAIL(rel_.ForEachRow([&](const Row& row) {
        if (!row.values_.empty()) {
          values.push_back(row[0]);
        }
      }));
      return values;
    }
    const AggregateResultMap* CurrentAggregates() const override {
      return nullptr;
    }
    Status GetOrAddFunction(std::string_view /*function_name*/,
                            int /*argument_count*/) override {
      return Status::kSuccess;
    }

   private:
    const Relation& rel_;
  };
  SpillRelationEvalContext eval_ctx(*relation);
  ScopedThreadEvaluationContext eval_guard(&eval_ctx);

  auto scalar =
      std::make_shared<QueryExpression>(statement, Expression{}, false, false);
  auto array =
      std::make_shared<QueryExpression>(statement, Expression{}, false, false);
  array->SetArrayResult(true);
  auto quantified = std::make_shared<QueryExpression>(
      statement, ConstantValueExp(Value(1)), false, false,
      BinaryOperation::kEquals, QuantifierMode::kAny);
  for (const auto& expression : {scalar, array, quantified}) {
    const auto result = TryEvaluate(expression, Scope{}, nullptr, context, {});
    EXPECT_FALSE(result.HasValue());
    EXPECT_EQ(result.GetStatus().GetCode(), StatusCode::kCorrupt);
  }
  EXPECT_TRUE(runtime.uncorrelated_scalar_by_node.empty());
}

class SqlSubqueryShapesCoverageTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ = Database::Create("sql_subquery_shapes_test-" + RandomString())
                    .MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE orders(id INT64, cust INT64, amt FLOAT64)");
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE custs(id INT64, name STRING(MAX))");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO orders VALUES (1, 10, 5.0), (2, 10, 7.5), "
           "(3, 20, 1.0), (4, 30, 2.0), (5, NULL, 9.0)");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO custs VALUES (10, 'a'), (20, 'b')");
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  std::vector<Row> Query(const std::string& sql) {
    // One engine wrapper per statement mirrors production call patterns and
    // keeps this suite's cases independent of prepared-plan cache state left
    // by earlier cases.
    SqlEngine engine(*database_);
    return RunSql(&engine, context_.get(), sql);
  }
  Value Scalar(const std::string& sql) {
    const auto rows = Query(sql);
    if (rows.size() != 1U) {
      ADD_FAILURE() << "expected one row: " << sql;
      return {};
    }
    return rows[0][0];
  }
  void ExpectColumn(const std::string& sql, const std::string& expected) {
    SCOPED_TRACE(sql);
    EXPECT_EQ(JoinFirstColumn(Query(sql)), expected);
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(SqlSubqueryShapesCoverageTest, UncorrelatedScalarSubquery) {
  ExpectColumn(
      "SELECT id FROM orders WHERE amt > (SELECT AVG(amt) FROM orders) "
      "ORDER BY id",
      "1,2,5");
  // Repeated execution of the same uncorrelated shape stays consistent.
  ExpectColumn(
      "SELECT id FROM orders WHERE amt > (SELECT AVG(amt) FROM orders) "
      "ORDER BY id DESC",
      "5,2,1");
}

TEST_F(SqlSubqueryShapesCoverageTest, CorrelatedScalarSubquery) {
  // Per-cust maximum: rows matching their own group's max qualify.  The
  // NULL-cust row's correlated comparison is UNKNOWN and filters out.
  ExpectColumn(
      "SELECT id FROM orders o WHERE amt >= "
      "(SELECT MAX(amt) FROM orders o2 WHERE o2.cust = o.cust) ORDER BY id",
      "2,3,4");
  EXPECT_EQ(Query("SELECT o.id, (SELECT name FROM custs c WHERE c.id = o.cust) "
                  "FROM orders o ORDER BY o.id"),
            (std::vector<Row>{
                Row({Value(1), Value("a")}), Row({Value(2), Value("a")}),
                Row({Value(3), Value("b")}), Row({Value(4), Value()}),
                Row({Value(5), Value()})}));
}

TEST_F(SqlSubqueryShapesCoverageTest, InMembershipAndNullThreeValuedLogic) {
  ExpectColumn(
      "SELECT id FROM orders WHERE cust IN (SELECT id FROM custs) "
      "ORDER BY id",
      "1,2,3");
  // A NULL probe value yields UNKNOWN, filtering the row out.
  ExpectColumn(
      "SELECT id FROM orders WHERE NULL IN (SELECT id FROM custs) "
      "ORDER BY id",
      "");
  // NOT IN with an empty build side is TRUE for every probe.
  ExpectColumn(
      "SELECT id FROM orders WHERE cust NOT IN "
      "(SELECT id FROM custs WHERE id > 1000) ORDER BY id",
      "1,2,3,4,5");
}

TEST_F(SqlSubqueryShapesCoverageTest, QuantifiedComparisons) {
  // cust 20's single amt is 1.0: every order above it qualifies.
  ExpectColumn(
      "SELECT id FROM orders WHERE amt > ALL "
      "(SELECT amt FROM orders WHERE cust = 20) ORDER BY id",
      "1,2,4,5");
  // cust 10's amts are {5.0, 7.5}: above at least one of them.
  ExpectColumn(
      "SELECT id FROM orders WHERE amt > ANY "
      "(SELECT amt FROM orders WHERE cust = 10) ORDER BY id",
      "2,5");
  ExpectColumn(
      "SELECT id FROM orders WHERE amt = SOME "
      "(SELECT amt FROM orders WHERE cust = 30) ORDER BY id",
      "4");
}

TEST_F(SqlSubqueryShapesCoverageTest, ExistsAndItsNegation) {
  ExpectColumn(
      "SELECT id FROM custs c WHERE EXISTS "
      "(SELECT 1 FROM orders o WHERE o.cust = c.id) ORDER BY id",
      "10,20");
  // Negation of a scalar EXISTS shape (no correlation inside the subquery):
  // both fixture custs qualify when no order exceeds 100.
  ExpectColumn(
      "SELECT id FROM custs WHERE NOT EXISTS "
      "(SELECT 1 FROM orders WHERE amt > 100) ORDER BY id",
      "10,20");
  // EXISTS with an ORDER BY and LIMIT normalizes the inner query safely.
  ExpectColumn(
      "SELECT id FROM custs c WHERE EXISTS "
      "(SELECT 1 FROM orders o WHERE o.cust = c.id ORDER BY o.amt LIMIT 1) "
      "ORDER BY id",
      "10,20");
}

TEST_F(SqlSubqueryShapesCoverageTest, RowValueIn) {
  ExpectColumn(
      "SELECT id FROM orders WHERE (id, cust) IN "
      "(SELECT (id, cust) FROM orders WHERE amt > 4.0) ORDER BY id",
      "1,2");
  ExpectColumn(
      "SELECT id FROM orders WHERE (id, cust) IN "
      "(SELECT AS STRUCT id, cust FROM orders WHERE amt > 4.0) "
      "ORDER BY id",
      "1,2");
  EXPECT_TRUE(Scalar("SELECT (1, NULL) IN ((1, 1), (2, 1));").IsNull());
  EXPECT_TRUE(Scalar("SELECT (1, NULL) IN ((1, 1), (1, NULL));").IsNull());

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE pair_targets(k INT64, g INT64, v STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE pair_source(k INT64, g INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO pair_targets VALUES (1, 10, 'keep1'), "
         "(1, 20, 'drop1'), (2, 10, 'keep2')");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO pair_source VALUES (1, 10)");
  Query(
      "UPDATE pair_targets SET v = 'updated' WHERE (k, g) IN "
      "(SELECT AS STRUCT k, g FROM pair_source)");
  std::vector<Row> updated =
      Query("SELECT k, g, v FROM pair_targets ORDER BY k, g");
  ASSERT_EQ(updated.size(), 3U);
  EXPECT_EQ(updated[0][2], Value("updated"));
  EXPECT_EQ(updated[1][2], Value("drop1"));
  EXPECT_EQ(updated[2][2], Value("keep2"));

  RunSql(engine_.get(), context_.get(),
         "INSERT INTO pair_source VALUES (1, 20)");
  Query(
      "DELETE FROM pair_targets WHERE (k, g) NOT IN "
      "(SELECT AS STRUCT k, g FROM pair_source)");
  const std::vector<Row> remaining =
      Query("SELECT k, g FROM pair_targets ORDER BY k, g");
  ASSERT_EQ(remaining.size(), 2U);
  EXPECT_EQ(remaining[0][0], Value(int64_t{1}));
  EXPECT_EQ(remaining[0][1], Value(int64_t{10}));
  EXPECT_EQ(remaining[1][0], Value(int64_t{1}));
  EXPECT_EQ(remaining[1][1], Value(int64_t{20}));

  // A plain multi-column subquery is now a positional row-value probe:
  // amt > 4.0 keeps orders 1 and 2.
  ExpectColumn(
      "SELECT id FROM orders WHERE (id, cust) IN "
      "(SELECT id, cust FROM orders WHERE amt > 4.0) ORDER BY id",
      "1,2");
  // NOT IN over a two-column subquery flips only decisive outcomes; the
  // NULL-cust order 5 stays UNKNOWN and excluded.
  ExpectColumn(
      "SELECT id FROM orders WHERE (id, cust) NOT IN "
      "(SELECT id, cust FROM orders WHERE amt > 4.0) ORDER BY id",
      "3,4");
  // A NULL in any field of a candidate makes a probe miss UNKNOWN.
  EXPECT_TRUE(Scalar("SELECT (1, NULL) IN (SELECT 1, NULL);").IsNull());
  EXPECT_TRUE(Scalar("SELECT (1, 2) IN (SELECT 1, NULL);").IsNull());

  // A scalar probe against a multi-column subquery keeps the contract.
  bool rejected = false;
  try {
    Query(
        "SELECT id FROM orders WHERE id IN "
        "(SELECT id, cust FROM orders)");
  } catch (const std::runtime_error& error) {
    rejected =
        std::string(error.what())
            .find("Subquery of type IN must have only one output column") !=
        std::string::npos;
  }
  EXPECT_TRUE(rejected);
}

TEST_F(SqlSubqueryShapesCoverageTest, CorrelatedRowValueIn) {
  // A row-value `(a, b) IN (SELECT AS STRUCT ... WHERE correlated)` must
  // stay on the scope-aware relational evaluator: the keyed semi-join
  // decorrelator only probes with a single column, and routing the
  // composite (deferred struct) test to the Cascades core used to strand
  // the conjunct on a context-free physical filter ("query expression
  // requires relational evaluation").
  RunSql(engine_.get(), context_.get(), "CREATE TABLE tgt(k INT64, g INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE src(k INT64, g INT64, v STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO tgt VALUES (1, 10), (1, 20), (2, 30)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO src VALUES (1, 10, 'hit1'), (1, NULL, 'nullv'), "
         "(2, 30, 'hit2')");
  // (1, 10) matches; (1, 20) misses against a NULL-bearing candidate set
  // (UNKNOWN); (2, 30) matches.
  ExpectColumn(
      "SELECT t.k FROM tgt t WHERE (t.k, t.g) IN "
      "(SELECT AS STRUCT s.k, s.g FROM src s WHERE s.k = t.k) ORDER BY t.k",
      "1,2");
  // NOT IN flips only the decisive FALSE/TRUE outcomes; the UNKNOWN row
  // (the NULL candidate for k=1) stays excluded.
  ExpectColumn(
      "SELECT t.k FROM tgt t WHERE (t.k, t.g) NOT IN "
      "(SELECT AS STRUCT s.k, s.g FROM src s WHERE s.k = t.k) ORDER BY t.k",
      "");
  // A non-correlated inner block keeps the semi-join lowering and must not
  // regress through the same gate.
  ExpectColumn(
      "SELECT t.k FROM tgt t WHERE (t.k, t.g) IN "
      "(SELECT AS STRUCT s.k, s.g FROM src s WHERE s.v = 'hit2') "
      "ORDER BY t.k",
      "2");
}

TEST_F(SqlSubqueryShapesCoverageTest, SubqueriesInHavingAndDerived) {
  // Groups whose total exceeds the constant-scalar 4: cust 10 (12.5) and
  // the NULL-cust group (9.0). Only the set is pinned: NULL ordering
  // relative to values is a per-plan detail here.
  const auto rows = Query(
      "SELECT cust FROM orders GROUP BY cust "
      "HAVING SUM(amt) > (SELECT 4)");
  ASSERT_EQ(rows.size(), 2U);
  bool saw_ten = false;
  bool saw_null = false;
  for (const Row& row : rows) {
    if (row[0].IsNull()) {
      saw_null = true;
    } else if (row[0] == (Value(int64_t{10}))) {
      saw_ten = true;
    }
  }
  EXPECT_TRUE(saw_ten);
  EXPECT_TRUE(saw_null);
  ExpectColumn(
      "SELECT t.c FROM (SELECT cust AS c, COUNT(*) AS n FROM orders GROUP BY "
      "cust) t WHERE t.n >= (SELECT COUNT(*) FROM custs) ORDER BY t.c",
      "10");
}

TEST_F(SqlSubqueryShapesCoverageTest, UncorrelatedInSelectListStaysConsistent) {
  // The subquery result must be stable across every output row.
  const auto rows =
      Query("SELECT id, (SELECT MAX(amt) FROM orders) FROM orders ORDER BY id");
  ASSERT_EQ(rows.size(), 5U);
  for (const Row& row : rows) {
    EXPECT_EQ(row[1], (Value(9.0)));
  }
}

TEST_F(SqlSubqueryShapesCoverageTest, VolatileUncorrelatedSubqueryIsNotReused) {
  const Value first = Scalar("SELECT (SELECT RAND() FROM custs LIMIT 1)");
  const Value second = Scalar("SELECT (SELECT RAND() FROM custs LIMIT 1)");
  EXPECT_NE(first, second);
}

TEST_F(SqlSubqueryShapesCoverageTest, SetOperandOrderDeterminesVolatility) {
  // This is a frontend-shape test: it deliberately goes through the pinned
  // external parser (GoogleSqlFrontend::Parse -> AST -> Statement) because the
  // volatility verdict depends on where the parser keeps a set operand's
  // ORDER BY.  The fixture's SetUp already GTEST_SKIPs the whole suite when
  // TINYLAMB_GOOGLESQL_EXECUTABLE is unavailable, so a missing parser cannot
  // make this test red -- it is simply skipped, like the rest of the file.
  ASSERT_TRUE(GoogleSqlFrontend::Available()) << "fixture SetUp must skip";
  for (const bool volatile_order : {false, true}) {
    const std::string sql = std::string("(SELECT id FROM orders ORDER BY ") +
                            (volatile_order ? "RAND()" : "id") +
                            " LIMIT 1) UNION ALL SELECT 0";
    const auto parsed = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(parsed.ok) << parsed.error;
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    ASSERT_TRUE(ast.HasValue()) << ast.GetStatus();
    auto statement = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
    ASSERT_TRUE(statement.HasValue()) << statement.GetStatus();
    const auto* select =
        dynamic_cast<const SelectStatement*>(statement.Value().get());
    ASSERT_NE(select, nullptr);
    EXPECT_TRUE(select->OrderBy().empty());
    const auto& tree = select->GetSetOperationTree();
    ASSERT_NE(tree, nullptr);
    ASSERT_NE(tree->first, nullptr);
    ASSERT_FALSE(tree->first->OrderBy().empty());
    EXPECT_EQ(relational_detail::StatementContainsVolatileFunction(*select),
              volatile_order);
  }
}

TEST_F(SqlSubqueryShapesCoverageTest, AntiJoinResidualNullsAndDuplicates) {
  Query("INSERT INTO orders VALUES (6,10,NULL),(7,10,7.5),(8,NULL,10.0)");
  const std::string sql =
      "SELECT a.id FROM orders a WHERE NOT EXISTS "
      "(SELECT 1 FROM orders b WHERE b.cust=a.cust AND b.amt>a.amt) "
      "ORDER BY a.id";

  const auto plan = JoinFirstColumn(Query("EXPLAIN ANALYZE " + sql));

  EXPECT_NE(plan.find("AntiHashJoin residual:"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("call=%"), std::string::npos) << plan;
  ExpectColumn(sql, "2,3,4,5,6,7,8");
}

TEST_F(SqlSubqueryShapesCoverageTest, UnsafeAntiJoinFiltersStayCorrelated) {
  const std::string div_sql =
      "SELECT a.id FROM orders a WHERE NOT EXISTS "
      "(SELECT 1 FROM orders b WHERE b.cust=a.cust AND b.amt / a.amt > 1)";
  const auto div_plan = JoinFirstColumn(Query("EXPLAIN " + div_sql));
  EXPECT_NE(div_plan.find("call=%"), std::string::npos) << div_plan;

  const std::string rand_sql =
      "SELECT a.id FROM orders a WHERE NOT EXISTS "
      "(SELECT 1 FROM orders b WHERE b.cust=a.cust AND "
      "b.amt > a.amt AND RAND() > 0.5)";
  const auto rand_plan = JoinFirstColumn(Query("EXPLAIN " + rand_sql));
  EXPECT_NE(rand_plan.find("call=%"), std::string::npos) << rand_plan;
}

TEST_F(SqlSubqueryShapesCoverageTest, SiblingExistsUseSemiAndAntiResiduals) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE lines(ord INT64, sup INT64, amt INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO lines VALUES (1, 1, 10), (1, 2, 20), (2, 1, 10), "
         "(2, 2, 300), (3, 1, 10)");
  const std::string query =
      "SELECT s.ord FROM lines s WHERE s.sup = 1 "
      "AND EXISTS (SELECT * FROM lines l2 WHERE l2.ord = s.ord "
      "AND l2.sup <> s.sup AND l2.amt <> s.amt) "
      "AND NOT EXISTS (SELECT * FROM lines l3 WHERE l3.ord = s.ord "
      "AND l3.sup <> s.sup AND l3.amt > 100) ORDER BY s.ord";
  ExpectColumn(query, "1");

  SqlEngine engine(*database_);
  StatusOr<Executor> prepared =
      engine.Prepare(*context_, "EXPLAIN ANALYZE " + query);
  ASSERT_TRUE(prepared.HasValue()) << engine.LastError();
  std::string plan;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    plan += std::string(row[0].value.varchar_value);
    plan += '\n';
  }
  ASSERT_EQ(prepared.Value()->GetStatus(), Status::kSuccess);
  EXPECT_NE(plan.find("SemiHashJoin residual:"), std::string::npos) << plan;
  EXPECT_NE(plan.find("AntiHashJoin residual:"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("call=%"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Pipeline:"), std::string::npos) << plan;
  EXPECT_NE(plan.find("legacy_source_ms=0"), std::string::npos) << plan;
  EXPECT_EQ(context_->PreCommit(), Status::kSuccess);
}

// Correlated scalar subqueries that stay per-row calls because they sit under
// a conditional or error-suppressing function must still read the outer row.
class SqlCorrelatedCallArgumentTest : public SqlSubqueryShapesCoverageTest {
 protected:
  void SetUp() override {
    SqlSubqueryShapesCoverageTest::SetUp();
    if (IsSkipped()) {
      return;
    }
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE o(id INT64 PRIMARY KEY, k INT64, v INT64)");
    RunSql(engine_.get(), context_.get(), "CREATE TABLE i(k INT64, w INT64)");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO o VALUES (1, 10, 5), (2, 20, NULL), (3, 30, 7), "
           "(4, NULL, 1)");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO i VALUES (10, 100), (10, 101), (20, 200), (30, 50)");
  }

  void ExpectSecondColumn(const std::string& select_item,
                          const std::string& expected) {
    const std::string sql = "SELECT id, " + select_item + " FROM o ORDER BY id";
    SCOPED_TRACE(sql);
    std::string out;
    for (const Row& row : Query(sql)) {
      out += (out.empty() ? "" : ",") + row[1].AsString();
    }
    EXPECT_EQ(out, expected);
  }
};

TEST_F(SqlCorrelatedCallArgumentTest, ErrorSuppressingFunctionsReadOuterRow) {
  const std::string max_w = "(SELECT MAX(w) FROM i WHERE i.k = o.k)";
  const std::string one_w = "(SELECT w FROM i WHERE i.k = o.k)";

  ExpectSecondColumn("IFERROR(" + max_w + ", -1)", "101,200,50,NULL");
  ExpectSecondColumn("NULLIFERROR(" + one_w + ")", "NULL,200,50,NULL");
  ExpectSecondColumn("IFERROR(" + one_w + ", -1)", "-1,200,50,NULL");
  ExpectSecondColumn("IF(ISERROR(" + one_w + "), 1, 0)", "1,0,0,0");
  ExpectSecondColumn("SAFE_ADD(" + max_w + ", v)", "106,NULL,57,NULL");
  ExpectSecondColumn("IFERROR(SAFE_ADD(" + one_w + ", v), -1)",
                     "-1,NULL,57,NULL");
}

TEST_F(SqlCorrelatedCallArgumentTest, ConditionalFunctionsReadOuterRow) {
  const std::string max_w = "(SELECT MAX(w) FROM i WHERE i.k = o.k)";
  const std::string one_w = "(SELECT w FROM i WHERE i.k = o.k)";

  ExpectSecondColumn(
      "COALESCE(IF(id IN (2, 4), NULL, v), "
      "(SELECT w FROM i WHERE i.k = o.k AND i.w > 150), -1)",
      "5,200,7,-1");
  ExpectSecondColumn("IFNULL(" + max_w + ", -1)", "101,200,50,-1");
  ExpectSecondColumn("IFERROR(IFNULL(" + max_w + ", -1), -2)", "101,200,50,-1");
  ExpectSecondColumn(
      "IFERROR(CASE WHEN id = 1 THEN " + one_w + " ELSE " + max_w + " END, -2)",
      "-2,200,50,NULL");
  ExpectSecondColumn("IFERROR(IF(id > 2, " + max_w +
                         ", (SELECT MIN(w) FROM i "
                         "WHERE i.k = o.k)), -2)",
                     "100,200,50,NULL");
  ExpectSecondColumn("NULLIF(IFERROR(" + max_w + ", -1), 200)",
                     "101,NULL,50,NULL");
}

TEST_F(SqlCorrelatedCallArgumentTest, UntakenBranchDoesNotEvaluateSubquery) {
  const std::string one_w = "(SELECT w FROM i WHERE i.k = o.k)";

  // o.k = 10 has two matches, so evaluating `one_w` for id 1 would raise.
  ExpectSecondColumn("IF(id = 1, -9, " + one_w + ")", "-9,200,50,NULL");
  ExpectSecondColumn("CASE WHEN id = 1 THEN -9 ELSE " + one_w + " END",
                     "-9,200,50,NULL");
  ExpectSecondColumn("COALESCE(v, " + one_w + ")", "5,200,7,1");
  ExpectSecondColumn("IFNULL(v, " + one_w + ")", "5,200,7,1");
  ExpectSecondColumn("IFERROR(IF(id = 1, -9, " + one_w + "), -1)",
                     "-9,200,50,NULL");
  EXPECT_THROW(
      Query("SELECT id, IF(id = 2, -9, " + one_w + ") FROM o ORDER BY id"),
      std::runtime_error);
}

TEST_F(SqlCorrelatedCallArgumentTest, OtherClausesReadOuterRow) {
  const std::string max_w = "(SELECT MAX(w) FROM i WHERE i.k = o.k)";
  const std::string one_w = "(SELECT w FROM i WHERE i.k = o.k)";

  ExpectColumn(
      "SELECT id FROM o WHERE IFERROR(" + one_w + ", -1) > 0 ORDER BY id",
      "2,3");
  ExpectColumn("SELECT k FROM o GROUP BY k HAVING IFERROR(" + max_w +
                   ", -1) > 60 ORDER BY k",
               "10,20");
  ExpectColumn("SELECT id FROM o ORDER BY COALESCE(IFERROR(" + max_w +
                   ", -1), 0) DESC, id",
               "2,1,3,4");
  ExpectColumn(
      "SELECT o.id FROM o JOIN o AS p ON p.v = IFERROR((SELECT COUNT(*) "
      "FROM i WHERE i.k = o.k), -1) ORDER BY o.id, p.id",
      "2,3");
  ExpectColumn(
      "SELECT IFNULL(p.id, 0) FROM o LEFT JOIN o AS p ON p.id = IFERROR(" +
          one_w + ", -1) / 50 ORDER BY o.id",
      "0,4,1,0");
}

// A volatile body can never be decorrelated, so these stay per-row calls over
// the primary-key scan whatever the frontend learns to unnest. The scan must
// decode o.k even though only the call reads it.
TEST_F(SqlCorrelatedCallArgumentTest, PerRowCallOverIndexScanDecodesCaptures) {
  const std::string volatile_max =
      "(SELECT MAX(w) FROM i WHERE i.k = o.k AND RAND() >= 0)";
  const std::string project_sql =
      "SELECT id, " + volatile_max + " FROM o ORDER BY id";
  const std::string filter_sql =
      "SELECT id, v FROM o WHERE " + volatile_max + " > 60 ORDER BY id";

  const auto project_plan = JoinFirstColumn(Query("EXPLAIN " + project_sql));
  const auto filter_plan = JoinFirstColumn(Query("EXPLAIN " + filter_sql));

  EXPECT_NE(project_plan.find("call=%"), std::string::npos) << project_plan;
  EXPECT_NE(project_plan.find("IndexScan"), std::string::npos) << project_plan;
  EXPECT_NE(filter_plan.find("call=%"), std::string::npos) << filter_plan;
  ExpectSecondColumn(volatile_max, "101,200,50,NULL");
  ExpectColumn(filter_sql, "1,2");
}

// A CTE hides a base table of the same name for the whole statement, however
// the reference is spelled and wherever it stands.
class SqlCteShadowingTest : public SqlSubqueryShapesCoverageTest {
 protected:
  void SetUp() override {
    SqlSubqueryShapesCoverageTest::SetUp();
    if (IsSkipped()) {
      return;
    }
    Query("CREATE TABLE dim (d_sk INT64, m INT64)");
    Query("CREATE TABLE other_dim (d_sk INT64, m INT64)");
    Query("CREATE TABLE fact (d_sk INT64, v INT64)");
    Query("INSERT INTO dim VALUES (1, 100)");
    Query("INSERT INTO other_dim VALUES (1, 100), (2, 200)");
    Query("INSERT INTO fact VALUES (1, 10), (2, 20)");
  }
  void ExpectRows(const std::string& sql, const std::vector<Row>& expected) {
    SCOPED_TRACE(sql);
    EXPECT_EQ(Query(sql), expected);
  }
  // The base table `dim` would select d_sk 1; every CTE below selects 2.
  void ExpectOnlyRow(const std::string& sql, const Row& expected) {
    SCOPED_TRACE(sql);
    const auto rows = Query(sql);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0], expected);
  }
};

TEST_F(SqlCteShadowingTest, ScalarSubqueryBoundsReadTheCte) {
  const std::string where =
      " FROM fact f, other_dim d WHERE f.d_sk = d.d_sk "
      "AND d.m >= (SELECT m FROM dim) AND d.m <= (SELECT m + 2 FROM dim)";

  ExpectOnlyRow("WITH dim AS (SELECT 200 AS m) SELECT f.d_sk, f.v" + where,
                Row({Value(2), Value(20)}));
  ExpectOnlyRow("WITH dim AS (SELECT 200 AS m) SELECT f.d_sk, SUM(f.v)" +
                    where + " GROUP BY f.d_sk",
                Row({Value(2), Value(20)}));
}

TEST_F(SqlCteShadowingTest, DecorrelatedExistsReadsTheCte) {
  const std::string where =
      " FROM fact f WHERE EXISTS (SELECT 1 FROM dim WHERE dim.d_sk = f.d_sk) "
      "AND EXISTS (SELECT 1 FROM dim WHERE dim.d_sk = f.d_sk)";

  ExpectOnlyRow("WITH dim AS (SELECT 2 AS d_sk) SELECT f.d_sk" + where,
                Row({Value(2)}));
  ExpectOnlyRow("WITH dim AS (SELECT 2 AS d_sk) SELECT f.d_sk, COUNT(*)" +
                    where + " GROUP BY f.d_sk",
                Row({Value(2), Value(1)}));
  ExpectOnlyRow(
      "WITH RECURSIVE dim AS (SELECT 2 AS d_sk UNION ALL "
      "SELECT d_sk + 1 FROM dim WHERE d_sk < 3) SELECT f.d_sk" +
          where,
      Row({Value(2)}));
}

TEST_F(SqlCteShadowingTest, NameMatchingIgnoresCase) {
  ExpectOnlyRow(
      "WITH Dim AS (SELECT 200 AS m) SELECT f.d_sk, SUM(f.v) "
      "FROM fact f, other_dim d WHERE f.d_sk = d.d_sk "
      "AND d.m >= (SELECT m FROM DIM) AND d.m <= (SELECT m + 2 FROM dim) "
      "GROUP BY f.d_sk",
      Row({Value(2), Value(20)}));
  ExpectOnlyRow(
      "WITH DIM AS (SELECT 2 AS d_sk) SELECT f.d_sk FROM fact f "
      "WHERE EXISTS (SELECT 1 FROM dim WHERE dim.d_sk = f.d_sk) "
      "AND EXISTS (SELECT 1 FROM Dim WHERE dim.d_sk = f.d_sk)",
      Row({Value(2)}));
  ExpectOnlyRow("WITH DIM AS (SELECT 2 AS d_sk) SELECT dim.d_sk FROM dim",
                Row({Value(2)}));
  // No base table is involved: the spelling alone must not matter.
  ExpectOnlyRow(
      "WITH Bounds AS (SELECT 2 AS lo) SELECT f.d_sk FROM fact f "
      "WHERE f.d_sk = (SELECT lo FROM bounds) AND f.d_sk IN "
      "(SELECT lo FROM BOUNDS)",
      Row({Value(2)}));
}

TEST_F(SqlCteShadowingTest, NestedScopesResolveToTheInnermostName) {
  // A non-recursive body still reads the base table it shadows.
  ExpectOnlyRow(
      "WITH dim AS (SELECT d_sk + 1 AS d_sk FROM dim) "
      "SELECT a.d_sk FROM dim a, dim b",
      Row({Value(2)}));
  ExpectOnlyRow(
      "WITH dim AS (SELECT 2 AS d_sk) SELECT f.d_sk FROM fact f "
      "WHERE f.d_sk IN (SELECT d_sk FROM dim) AND f.d_sk > "
      "(WITH dim AS (SELECT 1 AS d_sk) SELECT d_sk FROM dim) "
      "AND EXISTS (SELECT 1 FROM dim WHERE dim.d_sk = f.d_sk)",
      Row({Value(2)}));
  // Another CTE and a nested EXISTS reach the CTE as well.
  ExpectOnlyRow(
      "WITH dim AS (SELECT 2 AS d_sk), c AS (SELECT f.d_sk FROM fact f "
      "WHERE EXISTS (SELECT 1 FROM dim WHERE dim.d_sk = f.d_sk) "
      "AND EXISTS (SELECT 1 FROM dim WHERE dim.d_sk = f.d_sk)) "
      "SELECT a.d_sk FROM c a, c b",
      Row({Value(2)}));
  ExpectOnlyRow(
      "WITH dim AS (SELECT 2 AS d_sk) SELECT f.d_sk FROM fact f "
      "WHERE EXISTS (SELECT 1 FROM other_dim o WHERE o.d_sk = f.d_sk "
      "AND EXISTS (SELECT 1 FROM dim WHERE dim.d_sk = o.d_sk)) "
      "AND EXISTS (SELECT 1 FROM dim WHERE dim.d_sk = f.d_sk)",
      Row({Value(2)}));
}

TEST_F(SqlCteShadowingTest, EveryFromPositionReadsTheCte) {
  const std::string with = "WITH dim AS (SELECT 2 AS d_sk, 5 AS m) ";

  ExpectOnlyRow(with +
                    "SELECT f.d_sk, x.m, y.m FROM fact f LEFT JOIN "
                    "(dim x JOIN dim y ON x.d_sk = y.d_sk) "
                    "ON f.d_sk = x.d_sk WHERE f.d_sk = 2",
                Row({Value(2), Value(5), Value(5)}));
  ExpectOnlyRow(with +
                    "SELECT q.m, dim.m FROM (SELECT d_sk, dim.m FROM fact "
                    "JOIN dim USING (d_sk)) q, dim",
                Row({Value(5), Value(5)}));
  ExpectOnlyRow(with +
                    "SELECT f.d_sk, dim.m FROM fact f TABLESAMPLE BERNOULLI "
                    "(100 PERCENT), dim WHERE f.d_sk = 2",
                Row({Value(2), Value(5)}));
  ExpectOnlyRow(with +
                    "SELECT f.d_sk, SUM(COUNT(*)) OVER () AS w "
                    "FROM fact f, dim g WHERE EXISTS (SELECT 1 FROM dim "
                    "WHERE dim.d_sk = f.d_sk) GROUP BY f.d_sk",
                Row({Value(2), Value(1)}));
  // A derived alias is not a CTE: the subquery reads the base table.
  ExpectOnlyRow(
      "SELECT dim.d_sk, SUM(COUNT(*)) OVER () AS w "
      "FROM (SELECT d_sk, v FROM fact LIMIT 5) dim "
      "WHERE EXISTS (SELECT 1 FROM dim z WHERE z.d_sk = dim.d_sk) "
      "GROUP BY dim.d_sk",
      Row({Value(1), Value(1)}));
}

TEST_F(SqlCteShadowingTest, NonRecursiveBodyDoesNotSeeLaterSiblings) {
  ExpectOnlyRow(
      "WITH c AS (SELECT d_sk FROM dim), dim AS (SELECT 2 AS d_sk) "
      "SELECT c.d_sk, dim.d_sk FROM c, dim",
      Row({Value(1), Value(2)}));
}

TEST_F(SqlCteShadowingTest, PersistentViewRejectsTempTableBeforeItsCte) {
  Query("CREATE TEMP TABLE session_only (k INT64)");
  SqlEngine engine(*database_);

  const auto created = engine.Execute(
      *context_,
      "CREATE VIEW leaky AS WITH c AS (SELECT k FROM session_only), "
      "session_only AS (SELECT 2 AS k) SELECT c.k FROM c, session_only");

  EXPECT_FALSE(created.HasValue());
}

TEST_F(SqlCteShadowingTest, PipeOperatorsSeeTheWithClause) {
  const std::string with = "WITH dim AS (SELECT 2 AS d_sk, 5 AS m) ";

  ExpectOnlyRow(with + "FROM fact |> JOIN dim USING (d_sk) |> SELECT d_sk, m",
                Row({Value(2), Value(5)}));
  ExpectOnlyRow(with + "SELECT d_sk FROM fact |> JOIN dim USING (d_sk)",
                Row({Value(2), Value(5)}));
}

// UNNEST / LATERAL queries join CTE references, derived tables, and samples as
// already planned relations.
class SqlCteUnnestTest : public SqlCteShadowingTest {
 protected:
  void SetUp() override {
    SqlCteShadowingTest::SetUp();
    if (IsSkipped()) {
      return;
    }
    Query("CREATE TABLE arrs (id INT64, arr ARRAY<INT64>)");
    Query("INSERT INTO arrs VALUES (1, [99])");
  }
};

TEST_F(SqlCteUnnestTest, SampledSourcesStaySampled) {
  const std::string with = "WITH arrs AS (SELECT 2 AS id, [10, 20] AS arr) ";
  const std::string unnest = ", UNNEST(arrs.arr) AS u";
  const std::string exists =
      " WHERE EXISTS (SELECT 1 FROM arrs WHERE arrs.id = 2)";
  const std::string none = " TABLESAMPLE BERNOULLI (0 PERCENT)";
  const std::string all = " TABLESAMPLE BERNOULLI (100 PERCENT)";

  ExpectRows(with + "SELECT arrs.id, u FROM arrs" + none + unnest + exists, {});
  ExpectRows(with + "SELECT arrs.id, u FROM arrs" + none + unnest, {});
  ExpectRows(with + "SELECT arrs.id, u FROM arrs" + all + unnest + exists +
                 " ORDER BY u",
             {Row({Value(2), Value(10)}), Row({Value(2), Value(20)})});
  ExpectRows(with + "SELECT COUNT(*) FROM arrs" + none + unnest + exists,
             {Row({Value(0)})});
  ExpectRows(with + "SELECT arrs.id, u FROM arrs" + none +
                 " LEFT JOIN UNNEST(arrs.arr) AS u",
             {});
  // The shared CTE is read again outside the sampled reference.
  ExpectRows(with + "SELECT q.id, q.u FROM (SELECT arrs.id, u FROM arrs" +
                 none + unnest + ") q, arrs z",
             {});
  // Base and derived tables carry their sample the same way.
  ExpectRows("SELECT arrs.id, u FROM arrs" + none + unnest, {});
  ExpectRows("SELECT * FROM arrs" + all + unnest,
             {Row({Value(1), Value::Array({Value(99)}, "INT64"), Value(99)})});
  ExpectRows("SELECT arrs.id, u FROM (SELECT * FROM arrs) arrs" + none + unnest,
             {});
}

TEST_F(SqlCteUnnestTest, SampledSourcesStaySampledBesideLateral) {
  const std::string with = "WITH dim AS (SELECT 2 AS d_sk, 5 AS m) ";
  const std::string none = " TABLESAMPLE BERNOULLI (0 PERCENT)";
  const std::string all = " TABLESAMPLE BERNOULLI (100 PERCENT)";
  const std::string from_dim =
      ", LATERAL (SELECT f.v FROM fact f WHERE f.d_sk = dim.d_sk LIMIT 1) l "
      "WHERE EXISTS (SELECT 1 FROM dim WHERE dim.d_sk = 2)";
  const std::string from_fact =
      ", LATERAL (SELECT dim.m FROM dim WHERE dim.d_sk = f.d_sk LIMIT 1) l";

  ExpectRows(with + "SELECT dim.d_sk, l.v FROM dim" + none + from_dim, {});
  ExpectRows(with + "SELECT dim.d_sk, l.v FROM dim" + all + from_dim,
             {Row({Value(2), Value(20)})});
  ExpectRows(with + "SELECT dim.d_sk, COUNT(l.v) FROM dim" + none + from_dim +
                 " GROUP BY dim.d_sk",
             {});
  ExpectRows(with + "SELECT f.d_sk, l.m FROM fact f" + none + from_fact, {});
  ExpectRows(with + "SELECT f.d_sk, l.m FROM fact f" + all + from_fact,
             {Row({Value(2), Value(5)})});
}

TEST_F(SqlCteUnnestTest, RecursiveCteJoinsUnnest) {
  // `arrs` hides a base table; `seq` does not.
  for (const std::string name : {"arrs", "seq"}) {
    const std::string with =
        "WITH RECURSIVE " + name +
        " AS (SELECT 2 AS id, [10, 20] AS arr UNION ALL SELECT id + 1, arr "
        "FROM " +
        name + " WHERE id < 3) ";
    const std::string from =
        " FROM " + name + ", UNNEST(" + name + ".arr) AS u ";

    ExpectRows(with + "SELECT " + name + ".id, u" + from + "ORDER BY 1, 2",
               {Row({Value(2), Value(10)}), Row({Value(2), Value(20)}),
                Row({Value(3), Value(10)}), Row({Value(3), Value(20)})});
    ExpectRows(with + "SELECT " + name + ".id, SUM(u)" + from +
                   "GROUP BY 1 ORDER BY 1",
               {Row({Value(2), Value(30)}), Row({Value(3), Value(30)})});
    ExpectRows(
        with + "SELECT ROW_NUMBER() OVER (ORDER BY id, u) AS rn" + from +
            "ORDER BY rn",
        {Row({Value(1)}), Row({Value(2)}), Row({Value(3)}), Row({Value(4)})});
    ExpectRows(with + "SELECT " + name + ".id, l.v FROM " + name +
                   ", LATERAL (SELECT f.v FROM fact f WHERE f.d_sk = " + name +
                   ".id LIMIT 1) l",
               {Row({Value(2), Value(20)})});
  }
}

TEST_F(SqlCteShadowingTest, DerivedTablesInsideParenthesizedJoins) {
  const std::string with = "WITH dim AS (SELECT 2 AS d_sk, 5 AS m) ";
  const std::string sub = "(SELECT d_sk, m FROM dim) AS sub ";
  const std::string on_other =
      "JOIN other_dim o ON sub.d_sk = o.d_sk) ON f.d_sk = sub.d_sk ";
  const std::string exists =
      "WHERE EXISTS (SELECT 1 FROM dim WHERE dim.d_sk = f.d_sk)";

  ExpectOnlyRow(with + "SELECT f.d_sk, sub.m FROM fact f LEFT JOIN (" + sub +
                    on_other + exists,
                Row({Value(2), Value(5)}));
  ExpectOnlyRow(
      with + "SELECT * FROM fact f LEFT JOIN (" + sub + on_other + exists,
      Row({Value(2), Value(20), Value(2), Value(5), Value(2), Value(200)}));
  ExpectOnlyRow(with + "SELECT f.d_sk, SUM(sub.m) FROM fact f LEFT JOIN (" +
                    sub + on_other + exists + " GROUP BY f.d_sk",
                Row({Value(2), Value(5)}));
  ExpectOnlyRow(with +
                    "SELECT f.d_sk, sub.m, SUM(COUNT(*)) OVER () AS w "
                    "FROM fact f LEFT JOIN (" +
                    sub + on_other + exists + " GROUP BY f.d_sk, sub.m",
                Row({Value(2), Value(5), Value(1)}));
  // An unaliased derived table, and one read without a shadowing CTE.
  ExpectOnlyRow(with +
                    "SELECT f.d_sk FROM fact f LEFT JOIN ((SELECT m FROM dim) "
                    "JOIN other_dim o ON o.d_sk = 2) ON f.d_sk = o.d_sk " +
                    exists,
                Row({Value(2)}));
  ExpectOnlyRow("SELECT f.d_sk, sub.m FROM fact f LEFT JOIN (" + sub +
                    on_other + "WHERE f.d_sk = 1",
                Row({Value(1), Value(100)}));
  // Doubly nested, as either operand.
  ExpectOnlyRow(with + "SELECT f.d_sk, sub.m, x.m FROM fact f LEFT JOIN ((" +
                    sub +
                    "JOIN other_dim o ON sub.d_sk = o.d_sk) "
                    "JOIN other_dim x ON x.d_sk = 1) ON f.d_sk = sub.d_sk " +
                    exists,
                Row({Value(2), Value(5), Value(100)}));
  ExpectOnlyRow(with +
                    "SELECT f.d_sk, sub.m, x.m FROM fact f LEFT JOIN "
                    "(other_dim x JOIN (" +
                    sub +
                    "JOIN other_dim o ON sub.d_sk = o.d_sk) ON x.d_sk = 1) "
                    "ON f.d_sk = sub.d_sk " +
                    exists,
                Row({Value(2), Value(5), Value(100)}));
  // The leading operand of the FROM clause.
  const std::string leading =
      " FROM (" + sub +
      "JOIN other_dim o ON sub.d_sk = o.d_sk) JOIN fact f "
      "ON f.d_sk = sub.d_sk " +
      exists;
  ExpectOnlyRow(with + "SELECT f.d_sk, sub.m" + leading,
                Row({Value(2), Value(5)}));
  ExpectOnlyRow(
      with + "SELECT f.d_sk, SUM(sub.m)" + leading + " GROUP BY f.d_sk",
      Row({Value(2), Value(5)}));
}

TEST_F(SqlCteShadowingTest, SamplesInsideParenthesizedJoins) {
  const std::string with = "WITH dim AS (SELECT 2 AS d_sk, 5 AS m) ";
  const std::string tail =
      " JOIN other_dim o ON x.d_sk = o.d_sk) ON f.d_sk = x.d_sk "
      "WHERE EXISTS (SELECT 1 FROM dim WHERE dim.d_sk = f.d_sk)";

  for (const std::string source : {"(SELECT d_sk, m FROM dim) AS x", "dim x"}) {
    const std::string select =
        with + "SELECT f.d_sk, x.m FROM fact f LEFT JOIN (" + source;
    ExpectOnlyRow(select + " TABLESAMPLE BERNOULLI (0 PERCENT)" + tail,
                  Row({Value(2), Value()}));
    ExpectOnlyRow(select + " TABLESAMPLE BERNOULLI (100 PERCENT)" + tail,
                  Row({Value(2), Value(5)}));
  }
}

// A CTE hides a view of the same name within the WITH scope only, and the view
// keeps reading the relations its own definition names.
class SqlCteViewShadowingTest : public SqlCteShadowingTest {
 protected:
  void SetUp() override {
    SqlCteShadowingTest::SetUp();
    if (IsSkipped()) {
      return;
    }
    Query("CREATE VIEW v AS SELECT 1 AS d_sk, 100 AS m");
    Query("CREATE VIEW over_dim AS SELECT d_sk, m FROM dim");
    Query("CREATE VIEW over_view AS SELECT d_sk, m FROM over_dim");
  }
};

TEST_F(SqlCteViewShadowingTest, CteHidesTheView) {
  const std::string with = "WITH v AS (SELECT 2 AS d_sk, 5 AS m) ";
  const Row expected({Value(2), Value(5)});

  ExpectOnlyRow(with + "SELECT v.d_sk, v.m FROM v", expected);
  ExpectOnlyRow(with + "SELECT a.d_sk, b.m FROM V a, v b", expected);
  ExpectOnlyRow(with +
                    "SELECT f.d_sk, (SELECT m FROM v) FROM fact f WHERE "
                    "EXISTS (SELECT 1 FROM v WHERE v.d_sk = f.d_sk)",
                expected);
  ExpectOnlyRow(with +
                    "SELECT f.d_sk, x.m FROM fact f LEFT JOIN "
                    "(v x JOIN v y ON x.d_sk = y.d_sk) ON f.d_sk = x.d_sk "
                    "WHERE f.d_sk = 2",
                expected);
  ExpectOnlyRow(with +
                    "SELECT f.d_sk, SUM(v.m) FROM fact f JOIN v "
                    "USING (d_sk) GROUP BY f.d_sk",
                expected);
  ExpectOnlyRow(with + "FROM fact |> JOIN v USING (d_sk) |> SELECT d_sk, m",
                expected);
  ExpectColumn(with +
                   "SELECT d_sk FROM v UNION ALL SELECT d_sk + 10 FROM v "
                   "ORDER BY d_sk",
               "2,12");
  ExpectColumn(
      "WITH RECURSIVE v AS (SELECT 2 AS d_sk UNION ALL "
      "SELECT d_sk + 1 FROM v WHERE d_sk < 4) SELECT d_sk FROM v ORDER BY d_sk",
      "2,3,4");
}

TEST_F(SqlCteViewShadowingTest, ViewIsVisibleOutsideTheCteScope) {
  // A non-recursive body sees neither itself nor a later sibling.
  ExpectOnlyRow("WITH v AS (SELECT * FROM v) SELECT d_sk, m FROM v",
                Row({Value(1), Value(100)}));
  ExpectOnlyRow(
      "WITH v AS (SELECT d_sk + 1 AS d_sk FROM v) "
      "SELECT a.d_sk, b.d_sk FROM v a, v b",
      Row({Value(2), Value(2)}));
  ExpectOnlyRow(
      "WITH c AS (SELECT d_sk FROM v), v AS (SELECT 2 AS d_sk), "
      "e AS (SELECT d_sk + 1 AS d_sk FROM v) "
      "SELECT c.d_sk, v.d_sk, e.d_sk FROM c, v, e",
      Row({Value(1), Value(2), Value(3)}));
  // A nested WITH ends with its query.
  ExpectOnlyRow(
      "SELECT q.d_sk, v.d_sk FROM "
      "(WITH v AS (SELECT 2 AS d_sk) SELECT d_sk FROM v) q, v",
      Row({Value(2), Value(1)}));
  ExpectOnlyRow(
      "SELECT (WITH v AS (SELECT 2 AS d_sk) SELECT d_sk FROM v), d_sk FROM v",
      Row({Value(2), Value(1)}));
  ExpectOnlyRow(
      "WITH v AS (SELECT 2 AS d_sk) SELECT q.d_sk, v.d_sk FROM "
      "(WITH v AS (SELECT d_sk + 5 AS d_sk FROM v) SELECT d_sk FROM v) q, v",
      Row({Value(7), Value(2)}));
  ExpectColumn(
      "(WITH v AS (SELECT 2 AS d_sk) SELECT d_sk FROM v) "
      "UNION ALL SELECT d_sk + 10 FROM v ORDER BY d_sk",
      "2,11");
}

TEST_F(SqlCteViewShadowingTest, ViewBodyIgnoresTheCallersCtes) {
  const std::string with = "WITH dim AS (SELECT 2 AS d_sk, 5 AS m) ";
  const Row expected({Value(1), Value(100), Value(2)});

  ExpectOnlyRow(with + "SELECT d_sk, m FROM over_dim",
                Row({Value(1), Value(100)}));
  ExpectOnlyRow(with + "SELECT w.d_sk, w.m, dim.d_sk FROM over_dim w, dim",
                expected);
  ExpectOnlyRow(with + "SELECT w.d_sk, w.m, dim.d_sk FROM over_view w, dim",
                expected);
  ExpectOnlyRow(
      "WITH over_dim AS (SELECT 2 AS d_sk, 5 AS m) "
      "SELECT w.d_sk, w.m, over_dim.d_sk FROM over_view w, over_dim",
      expected);
  ExpectOnlyRow(with +
                    "SELECT f.d_sk, dim.d_sk FROM fact f, dim WHERE EXISTS "
                    "(SELECT 1 FROM over_dim w WHERE w.d_sk = f.d_sk)",
                Row({Value(1), Value(2)}));
  // The view is read from inside the CTE that shadows its base table.
  ExpectOnlyRow(
      "WITH dim AS (SELECT d_sk + 1 AS d_sk FROM over_dim) "
      "SELECT w.d_sk, dim.d_sk FROM over_dim w, dim",
      Row({Value(1), Value(2)}));
  ExpectColumn(
      "WITH RECURSIVE dim AS (SELECT d_sk + 1 AS d_sk FROM over_dim UNION ALL "
      "SELECT d_sk + 1 FROM dim WHERE d_sk < 3) "
      "SELECT dim.d_sk FROM over_dim w, dim ORDER BY 1",
      "2,3");
}

TEST_F(SqlCteViewShadowingTest, FunctionBodyIgnoresTheCallersCtes) {
  Query("CREATE TEMP FUNCTION view_key() AS ((SELECT MAX(d_sk) FROM v))");
  Query("CREATE TEMP FUNCTION dim_key() AS ((SELECT MAX(d_sk) FROM dim))");

  ExpectOnlyRow("WITH v AS (SELECT 2 AS d_sk) SELECT view_key(), d_sk FROM v",
                Row({Value(1), Value(2)}));
  ExpectOnlyRow(
      "WITH dim AS (SELECT 2 AS d_sk) SELECT dim_key(), d_sk FROM dim",
      Row({Value(1), Value(2)}));
}

TEST_F(SqlCteViewShadowingTest, SafeCallsAndDefaultsIgnoreTheCallersCtes) {
  Query("CREATE TEMP FUNCTION dim_m() AS ((SELECT MAX(m) FROM dim))");
  Query(
      "CREATE TEMP FUNCTION or_dim_m(x INT64 DEFAULT (SELECT MAX(m) FROM dim)) "
      "AS (x)");
  Query("CREATE TEMP FUNCTION nested_m() AS (SAFE.dim_m() + or_dim_m())");
  const std::string with = "WITH dim AS (SELECT 1 AS d_sk, 999 AS m) ";

  ExpectOnlyRow(with +
                    "SELECT SAFE.dim_m(), Safe.Dim_M(), or_dim_m(), "
                    "SAFE.or_dim_m(), or_dim_m(7), (SELECT MAX(m) FROM dim)",
                Row({Value(100), Value(100), Value(100), Value(100), Value(7),
                     Value(999)}));
  ExpectOnlyRow(with + "SELECT nested_m(), m FROM dim",
                Row({Value(200), Value(999)}));
}

TEST_F(SqlCteViewShadowingTest, PersistentViewsRejectSafeSessionFunctions) {
  Query("CREATE TEMP FUNCTION dim_m() AS ((SELECT MAX(m) FROM dim))");
  Query("CREATE TEMP FUNCTION next_key(x INT64) AS (x + 1)");
  SqlEngine engine(*database_);

  for (const std::string body :
       {"SELECT SAFE.dim_m() AS x", "SELECT safe.next_key(d_sk) AS x FROM dim",
        "SELECT x FROM (SELECT SUM(SAFE.NEXT_KEY(d_sk)) AS x FROM dim)"}) {
    EXPECT_FALSE(
        engine.Execute(*context_, "CREATE VIEW leaky AS " + body).HasValue())
        << body;
  }
  // SAFE.<builtin> stays allowed.
  Query("CREATE VIEW no_leak AS SELECT SAFE.ABS(d_sk) AS x FROM dim");
  ExpectColumn("SELECT x FROM no_leak", "1");
  // A materialized view over a session function is never known to be fresh.
  Query("CREATE MATERIALIZED VIEW mv_plain AS SELECT d_sk + 1 AS x FROM dim");
  Query(
      "CREATE MATERIALIZED VIEW mv_safe AS "
      "SELECT SAFE.next_key(d_sk) AS x FROM dim");
  Query("REFRESH MATERIALIZED VIEW mv_plain");
  Query("REFRESH MATERIALIZED VIEW mv_safe");
  EXPECT_TRUE(
      database_->IsMaterializedViewFresh(*context_, "mv_plain").Value());
  EXPECT_FALSE(
      database_->IsMaterializedViewFresh(*context_, "mv_safe").Value());
}

TEST_F(SqlCteViewShadowingTest, RenamedCteAvoidsOtherRelations) {
  const std::string dim = "dim AS (SELECT 1 AS d_sk, 200 AS m)";
  const std::string with0 = "`dim$with` AS (SELECT 1 AS d_sk, 300 AS m)";
  const std::string with1 = "`Dim$With0` AS (SELECT 1 AS d_sk, 400 AS m)";
  const std::string two =
      " SELECT w.m AS p, dim.m AS q, x.m AS r "
      "FROM over_dim w, dim, `dim$with` x";
  const std::string three =
      " SELECT w.m AS p, dim.m AS q, x.m AS r, y.m AS s "
      "FROM over_dim w, dim, `dim$with` x, `dim$with0` y";
  const Row two_rows({Value(100), Value(200), Value(300)});
  const Row three_rows({Value(100), Value(200), Value(300), Value(400)});

  ExpectOnlyRow("WITH " + dim + ", " + with0 + two, two_rows);
  ExpectOnlyRow("WITH " + with0 + ", " + dim + two, two_rows);
  ExpectOnlyRow("WITH RECURSIVE " + dim + ", " + with0 + two, two_rows);
  ExpectOnlyRow("WITH " + dim + ", " + with0 + ", " + with1 + three,
                three_rows);
  ExpectOnlyRow("WITH " + with1 + ", " + with0 + ", " + dim + three,
                three_rows);
  // The other name belongs to an enclosing or a nested WITH.
  ExpectOnlyRow("WITH " + with0 + " SELECT * FROM (WITH " + dim + two + ")",
                two_rows);
  ExpectOnlyRow("WITH " + dim + " SELECT * FROM (WITH " + with0 + two + ")",
                two_rows);
  ExpectOnlyRow("WITH " + dim +
                    " SELECT w.m, dim.m, (WITH dim AS (SELECT 5 AS m) "
                    "SELECT dim.m + w2.m FROM over_dim w2, dim) "
                    "FROM over_dim w, dim",
                Row({Value(100), Value(200), Value(105)}));
  // A base table, read by the statement or by another view.
  Query("CREATE TABLE `dim$with` (d_sk INT64, m INT64)");
  Query("INSERT INTO `dim$with` VALUES (1, 300)");
  Query("CREATE VIEW over_with AS SELECT m FROM `dim$with`");
  ExpectOnlyRow("WITH " + dim + two, two_rows);
  ExpectOnlyRow("WITH " + dim +
                    " SELECT w.m, dim.m, x.m FROM over_dim w, dim, over_with x",
                two_rows);
}

// WITH entries of a parenthesized query belong to that query alone.
TEST_F(SqlCteViewShadowingTest, ParenthesizedOperandKeepsItsCtesPrivate) {
  const std::string outer = "WITH c AS (SELECT 1 AS x) ";
  const std::string first = "(WITH c AS (SELECT 2 AS x) SELECT x FROM c) ";
  const std::string third = "(WITH c AS (SELECT 3 AS x) SELECT x FROM c)";
  const std::string reads = "SELECT x FROM c";

  ExpectColumn(outer + first + "UNION ALL " + reads, "2,1");
  ExpectColumn(outer + "(" + first + ") UNION ALL " + reads, "2,1");
  ExpectColumn(outer + first + "UNION ALL " + third, "2,3");
  ExpectColumn(outer + first + "UNION ALL " + third + " UNION ALL " + reads,
               "2,3,1");
  ExpectColumn(
      outer + "(" + first + "UNION ALL " + reads + ") EXCEPT DISTINCT " + reads,
      "2");
  ExpectColumn(outer + reads + " UNION ALL " + third, "1,3");
  ExpectColumn(outer + reads + " UNION ALL " + third + " UNION ALL " + first +
                   "UNION ALL " + reads,
               "1,3,2,1");
  ExpectColumn(first + "UNION ALL " + third, "2,3");
  ExpectOnlyRow(outer + "SELECT q.x, c.x FROM " + third + " q, c",
                Row({Value(3), Value(1)}));
  ExpectColumn(outer + reads +
                   " WHERE EXISTS (WITH c AS (SELECT 1 AS y) "
                   "SELECT y FROM c inner_c WHERE inner_c.y = c.x)",
               "1");
  // The body of the private CTE reads the outer one.
  ExpectColumn(outer +
                   "(WITH c AS (SELECT x + 4 AS x FROM c) SELECT x FROM c) "
                   "UNION ALL " +
                   reads,
               "5,1");
  ExpectColumn(outer + "(WITH d AS (SELECT x + 4 AS x FROM c) SELECT x FROM d)",
               "5");
  // A name that only the first operand declares is a base table elsewhere.
  const std::string dim =
      "(WITH dim AS (SELECT 2 AS d_sk) SELECT d_sk FROM dim) ";
  ExpectColumn(dim + "UNION ALL SELECT d_sk FROM dim", "2,1");
  ExpectColumn(
      outer + dim + "UNION ALL SELECT d_sk FROM dim UNION ALL " + reads,
      "2,1,1");
}

TEST_F(SqlCteViewShadowingTest, PrivateCtesUnderEverySetOperation) {
  const std::string outer = "WITH c AS (SELECT 1 AS x UNION ALL SELECT 2) ";
  const std::string first =
      "(WITH c AS (SELECT 2 AS x UNION ALL SELECT 9) SELECT x FROM c) ";

  ExpectColumn(outer + first + "INTERSECT DISTINCT SELECT x FROM c", "2");
  ExpectColumn(outer + first + "EXCEPT DISTINCT SELECT x FROM c", "9");
  ExpectColumn(outer + first + "UNION DISTINCT SELECT x FROM c ORDER BY x",
               "1,2,9");
  ExpectColumn(
      outer + first + "UNION ALL SELECT x FROM c ORDER BY x DESC LIMIT 3",
      "9,2,2");
  ExpectColumn(outer +
                   "(WITH c AS (SELECT 2 AS x UNION ALL SELECT 9) "
                   "SELECT x FROM c ORDER BY x DESC LIMIT 1) "
                   "UNION ALL SELECT x FROM c ORDER BY x LIMIT 5",
               "1,2,9");
  ExpectColumn(
      "WITH c AS (SELECT 5 AS x) (WITH RECURSIVE c AS (SELECT 1 AS x UNION ALL "
      "SELECT x + 1 FROM c WHERE x < 3) SELECT x FROM c) "
      "UNION ALL SELECT x FROM c ORDER BY x",
      "1,2,3,5");
  ExpectColumn(
      "WITH RECURSIVE c AS (SELECT 1 AS x UNION ALL "
      "SELECT x + 1 FROM c WHERE x < 3) (WITH c AS (SELECT 5 AS x) "
      "SELECT x FROM c) UNION ALL SELECT x FROM c ORDER BY x",
      "1,2,3,5");
  ExpectColumn(
      "WITH RECURSIVE c AS ((WITH c AS (SELECT 5 AS x) SELECT x FROM c) "
      "UNION ALL SELECT x + 1 FROM c WHERE x < 7) SELECT x FROM c ORDER BY x",
      "5,6,7");
}

// The literal template replays the operands with new parameters.
TEST_F(SqlCteViewShadowingTest, PrivateCtesSurviveLiteralReplay) {
  for (int i = 0; i < 3; ++i) {
    const std::string n = std::to_string(10 * i);

    ExpectColumn(
        "WITH c AS (SELECT 1 + " + n + " AS x) (WITH c AS (SELECT 2 + " + n +
            " AS x) SELECT x + 100 AS x FROM c) "
            "UNION ALL SELECT x + 200 FROM c",
        std::to_string(102 + (10 * i)) + "," + std::to_string(201 + (10 * i)));
  }
}

// Pipe operators over inputs whose columns repeat a name.
class SqlPipeInputTest : public SqlCteViewShadowingTest {
 protected:
  void SetUp() override {
    SqlCteViewShadowingTest::SetUp();
    if (IsSkipped()) {
      return;
    }
    Query("CREATE TABLE a (id INT64, v INT64)");
    Query("CREATE TABLE b (id INT64, v INT64)");
    Query("CREATE TABLE c (id INT64, v INT64)");
    Query("INSERT INTO a VALUES (1, 999), (2, 5)");
    Query("INSERT INTO b VALUES (1, 100)");
    Query("INSERT INTO c VALUES (1, 7)");
  }
  const Row joined_{{Value(1), Value(999), Value(1), Value(100)}};
};

TEST_F(SqlPipeInputTest, JoinKeepsRepeatedColumnNamesApart) {
  const std::string join = "FROM a |> JOIN b ON a.id = b.id ";

  ExpectOnlyRow(join, joined_);
  ExpectOnlyRow(join + "|> SELECT *", joined_);
  ExpectOnlyRow(join + "|> SELECT * |> SELECT *", joined_);
  ExpectOnlyRow(join + "|> WHERE b.v = 100", joined_);
  ExpectOnlyRow(join + "|> WHERE a.v > 1 |> WHERE b.v > 1 |> SELECT *",
                joined_);
  ExpectOnlyRow(join + "|> LIMIT 1", joined_);
  ExpectOnlyRow(join + "|> ORDER BY b.v |> LIMIT 1 |> SELECT *", joined_);
  ExpectOnlyRow(join + "|> SELECT DISTINCT *", joined_);
  ExpectOnlyRow(join + "|> SELECT a.v, b.v", Row({Value(999), Value(100)}));
  ExpectOnlyRow(join + "|> ORDER BY b.v |> SELECT a.v - b.v AS v, b.v",
                Row({Value(899), Value(100)}));
  ExpectOnlyRow(join + "|> AGGREGATE a.id, SUM(b.v) AS s GROUP BY a.id",
                Row({Value(1), Value(100)}));
  ExpectOnlyRow("FROM a JOIN b ON a.id = b.id |> SELECT *", joined_);
  ExpectOnlyRow("FROM a |> JOIN b USING (id) |> SELECT *",
                Row({Value(1), Value(999), Value(100)}));
  ExpectOnlyRow(
      "WITH b AS (SELECT 1 AS id, 11 AS v) "
      "FROM a |> JOIN b ON a.id = b.id |> SELECT *",
      Row({Value(1), Value(999), Value(1), Value(11)}));
  ExpectOnlyRow(
      "WITH a AS (SELECT 1 AS id, 11 AS v) "
      "FROM a |> JOIN b ON a.id = b.id |> SELECT b.v, a.v",
      Row({Value(100), Value(11)}));
}

TEST_F(SqlPipeInputTest, JoinsChain) {
  const Row three(
      {Value(1), Value(999), Value(1), Value(100), Value(1), Value(7)});
  const std::string join = "FROM a |> JOIN b ON a.id = b.id ";
  const std::string join_c = "|> JOIN c ON b.id = c.id ";

  ExpectOnlyRow(join + join_c + "|> SELECT *", three);
  ExpectOnlyRow(join + "|> WHERE b.v = 100 " + join_c + "|> SELECT *", three);
  ExpectOnlyRow(join + join_c + "|> WHERE c.v = 7 |> SELECT a.v, b.v, c.v",
                Row({Value(999), Value(100), Value(7)}));
  // WHERE filters the left input before an outer join pads it.
  ExpectRows(
      "FROM a |> WHERE a.v > 1 |> LEFT JOIN b ON a.id = b.id "
      "|> SELECT a.v, b.v |> ORDER BY 1",
      {Row({Value(5), Value()}), Row({Value(999), Value(100)})});
  ExpectOnlyRow(
      "FROM a |> WHERE a.v > 100 |> RIGHT JOIN b ON b.id = a.id + 5 "
      "|> SELECT *",
      Row({Value(), Value(), Value(1), Value(100)}));
  // The joined table is not the CTE private to the input.
  ExpectColumn(
      "(WITH dim AS (SELECT 2 AS d_sk) SELECT d_sk FROM dim) "
      "|> JOIN dim AS z ON z.d_sk < 2 |> SELECT z.m",
      "100");
  // Unqualified names belong to the input, not to the joined table.
  ExpectOnlyRow(
      "FROM a |> WHERE v > 100 |> JOIN b ON a.id = b.id |> SELECT a.v, b.v",
      Row({Value(999), Value(100)}));
  ExpectRows("FROM a |> JOIN a USING (id) |> ORDER BY id",
             {Row({Value(1), Value(999), Value(999)}),
              Row({Value(2), Value(5), Value(5)})});
}

TEST_F(SqlPipeInputTest, DerivedInputKeepsRepeatedColumnNamesApart) {
  const std::string head = "SELECT a.v, b.v FROM a JOIN b ON a.id = b.id ";
  const Row both({Value(999), Value(100)});

  ExpectOnlyRow(head + "|> SELECT *", both);
  ExpectOnlyRow(head + "|> WHERE v > 0", both);
  ExpectOnlyRow(head + "|> LIMIT 1 |> WHERE v > 0 |> ORDER BY 1 |> SELECT *",
                both);
  ExpectOnlyRow(head + "|> SELECT DISTINCT *", both);
  ExpectOnlyRow(head + "|> JOIN c ON c.id = 1 |> SELECT *",
                Row({Value(999), Value(100), Value(1), Value(7)}));
  ExpectOnlyRow(
      "SELECT a.v, b.v, 1 + 1 FROM a JOIN b ON a.id = b.id "
      "|> WHERE v > 0 |> ORDER BY 1",
      Row({Value(999), Value(100), Value(2)}));
}

TEST_F(SqlPipeInputTest, SeparatedJoinOutputKeepsRangeVariablesAndDuplicates) {
  Query("CREATE TABLE a2 (id INT64, v INT64, w INT64)");
  Query("CREATE TABLE b2 (id INT64, z INT64)");
  Query("INSERT INTO a2 VALUES (1, 10, 20), (2, 40, 50)");
  Query("INSERT INTO b2 VALUES (1, 30)");
  const Row expected({Value(1), Value(10), Value(20), Value(1), Value(30)});
  const std::string joined =
      "FROM a2 |> SELECT a2.id, a2.v AS x, a2.w AS x |> AS p "
      "|> JOIN b2 ON p.id = b2.id ";

  ExpectOnlyRow(joined + "|> WHERE b2.z > 0", expected);
  ExpectOnlyRow(joined + "|> WHERE true", expected);
  ExpectOnlyRow(joined + "|> WHERE p.id = 1 |> SELECT p.id, b2.z",
                Row({Value(1), Value(30)}));
  ExpectOnlyRow(joined + "|> JOIN c ON b2.id = c.id |> WHERE c.v = 7",
                Row({Value(1), Value(10), Value(20), Value(1), Value(30),
                     Value(1), Value(7)}));
  ExpectOnlyRow(
      "FROM a2 |> ORDER BY a2.id |> SELECT a2.id, a2.v AS x, a2.w AS x "
      "|> AS p |> LIMIT 5 |> LIMIT 1 |> WHERE p.id >= 1",
      Row({Value(1), Value(10), Value(20)}));
  ExpectOnlyRow(
      "FROM a2 |> ORDER BY a2.id |> SELECT a2.v AS x, a2.w AS x |> AS p "
      "|> WHERE true |> LIMIT 1",
      Row({Value(10), Value(20)}));
}

TEST_F(SqlPipeInputTest, WhereBeforeRightAndFullJoinKeepsAllRangeVariables) {
  Query("CREATE TABLE t1 (id INT64, v INT64)");
  Query("CREATE TABLE t2 (id INT64, t1_id INT64, v INT64)");
  Query("CREATE TABLE t3 (id INT64, w INT64)");
  Query("INSERT INTO t1 VALUES (1, 10), (3, 99)");
  Query("INSERT INTO t2 VALUES (1, 1, 20), (2, 1, 25), (3, 3, 88)");
  Query("INSERT INTO t3 VALUES (1, 30), (2, 40), (3, 50)");

  // INNER JOIN + WHERE + RIGHT JOIN preserves `t2` distinct from `t1` (even
  // when `t1.id != t2.id` and `t1.v != t2.v`) and filters before padding `t3`.
  ExpectRows(
      "FROM t1 |> JOIN t2 ON t1.id = t2.t1_id |> WHERE t1.v = 10 "
      "|> RIGHT JOIN t3 ON t2.id = t3.id |> ORDER BY t3.id",
      {Row({Value(1), Value(10), Value(1), Value(1), Value(20), Value(1),
            Value(30)}),
       Row({Value(1), Value(10), Value(2), Value(1), Value(25), Value(2),
            Value(40)}),
       Row({Value(), Value(), Value(), Value(), Value(), Value(3),
            Value(50)})});

  // Same with FULL JOIN and an unmatched left-side row.
  Query("CREATE TABLE t4 (id INT64, w INT64)");
  Query("INSERT INTO t4 VALUES (2, 40), (9, 90)");
  ExpectRows(
      "FROM t1 |> JOIN t2 ON t1.id = t2.t1_id |> WHERE t1.v = 10 "
      "|> FULL JOIN t4 ON t2.id = t4.id |> ORDER BY COALESCE(t2.id, t4.id)",
      {Row({Value(1), Value(10), Value(1), Value(1), Value(20), Value(),
            Value()}),
       Row({Value(1), Value(10), Value(2), Value(1), Value(25), Value(2),
            Value(40)}),
       Row({Value(), Value(), Value(), Value(), Value(), Value(9),
            Value(90)})});

  // Outer-join tail (LEFT JOIN) + WHERE + RIGHT JOIN also keeps `t1` and `t2`
  // apart without exposing the synthetic gate column.
  Query("INSERT INTO t1 VALUES (4, 10)");
  ExpectRows(
      "FROM t1 |> LEFT JOIN t2 ON t1.id = t2.t1_id "
      "|> WHERE t1.v = 10 AND t2.id IS NOT NULL "
      "|> RIGHT JOIN t3 ON t2.id = t3.id |> ORDER BY t3.id",
      {Row({Value(1), Value(10), Value(1), Value(1), Value(20), Value(1),
            Value(30)}),
       Row({Value(1), Value(10), Value(2), Value(1), Value(25), Value(2),
            Value(40)}),
       Row({Value(), Value(), Value(), Value(), Value(), Value(3),
            Value(50)})});
  // Plain RIGHT JOIN without WHERE keeps `a.v` and `b.v` distinct too.
  ExpectOnlyRow(
      "FROM a |> JOIN b ON a.id = b.id |> RIGHT JOIN c ON b.id = c.id",
      Row({Value(1), Value(999), Value(1), Value(100), Value(1), Value(7)}));

  // Subsequent SELECT can still qualify `t1`, `t2`, `t3` separately.
  ExpectRows(
      "FROM t1 |> LEFT JOIN t2 ON t1.id = t2.t1_id |> WHERE t2.id IS NULL "
      "|> RIGHT JOIN t3 ON t1.id = t3.id "
      "|> SELECT t1.id, t2.v, t3.w |> ORDER BY w",
      {Row({Value(), Value(), Value(30)}), Row({Value(), Value(), Value(40)}),
       Row({Value(), Value(), Value(50)})});
  ExpectRows(
      "FROM t1 |> LEFT JOIN t2 ON t1.id = t2.t1_id |> WHERE t2.id IS NULL "
      "|> RIGHT JOIN t3 ON t1.id = t3.id "
      "|> ORDER BY t3.id |> SELECT t1.id, t2.v, t3.w",
      {Row({Value(), Value(), Value(30)}), Row({Value(), Value(), Value(40)}),
       Row({Value(), Value(), Value(50)})});

  // `SELECT *`, `SELECT *, extra`, and an enclosing `SELECT * EXCEPT` over a
  // gated RIGHT JOIN do not leak the hidden synthetic gate column.
  Query("CREATE TABLE g1 (k1 INT64)");
  Query("CREATE TABLE g2 (k2 INT64)");
  Query("CREATE TABLE g3 (k3 INT64)");
  Query("INSERT INTO g1 VALUES (1)");
  Query("INSERT INTO g2 VALUES (1)");
  Query("INSERT INTO g3 VALUES (1), (2)");
  const std::string gated =
      "FROM g1 |> LEFT JOIN g2 ON g1.k1 = g2.k2 |> WHERE g1.k1 = 1 "
      "|> RIGHT JOIN g3 ON g2.k2 = g3.k3 ";
  ExpectRows(gated + "|> SELECT *, 99 AS extra |> ORDER BY 3",
             {Row({Value(1), Value(1), Value(1), Value(99)}),
              Row({Value(), Value(), Value(2), Value(99)})});
  ExpectRows("SELECT * EXCEPT (k2) FROM (" + gated + ") ORDER BY 2",
             {Row({Value(1), Value(1)}), Row({Value(), Value(2)})});

  // Template-cache replay with a different literal in the gated WHERE does not
  // shift parameter slots (the gate projects NULL, not a bindable literal).
  ExpectRows(
      "SELECT * FROM t1 |> LEFT JOIN t2 ON t1.id = t2.t1_id "
      "|> WHERE t1.v = 99 |> RIGHT JOIN t3 ON t2.id = t3.id |> ORDER BY t3.id",
      {Row({Value(), Value(), Value(), Value(), Value(), Value(1), Value(30)}),
       Row({Value(), Value(), Value(), Value(), Value(), Value(2), Value(40)}),
       Row({Value(3), Value(99), Value(3), Value(3), Value(88), Value(3),
            Value(50)})});
  ExpectRows(
      "SELECT * FROM t1 |> LEFT JOIN t2 ON t1.id = t2.t1_id "
      "|> WHERE t1.v = 10 |> RIGHT JOIN t3 ON t2.id = t3.id |> ORDER BY t3.id",
      {Row({Value(1), Value(10), Value(1), Value(1), Value(20), Value(1),
            Value(30)}),
       Row({Value(1), Value(10), Value(2), Value(1), Value(25), Value(2),
            Value(40)}),
       Row({Value(), Value(), Value(), Value(), Value(), Value(3),
            Value(50)})});

  // Wrapping multiple sources across LIMIT refuses a stale qualified ref with
  // an explicit error instead of silently binding `t2.id` to `t1.id`.
  const StatusOr<QueryResult> wrapped_err =
      engine_->Execute(*context_,
                       "FROM t1 |> JOIN t2 ON t1.id = t2.t1_id |> LIMIT 5 "
                       "|> RIGHT JOIN t3 ON t2.id = t3.id");
  EXPECT_FALSE(wrapped_err.HasValue());
  EXPECT_NE(engine_->LastError().find("t2.id"), std::string::npos)
      << engine_->LastError();
  EXPECT_NE(engine_->LastError().find("wrapped multi-table"), std::string::npos)
      << engine_->LastError();

  // Explicit `|> AS` hides prior range variables and keeps the new alias.
  const StatusOr<QueryResult> hidden_err =
      engine_->Execute(*context_,
                       "FROM t1 |> JOIN t2 ON t1.id = t2.t1_id |> AS p "
                       "|> RIGHT JOIN t3 ON t2.id = t3.id");
  EXPECT_FALSE(hidden_err.HasValue());

  // Leading non-pipe FROM join also keeps `t1` and `t2` distinct across
  // `|> WHERE ... |> RIGHT JOIN`.
  ExpectRows(
      "FROM t1 JOIN t2 ON t1.id = t2.t1_id |> WHERE t1.v = 10 "
      "|> RIGHT JOIN t3 ON t2.id = t3.id |> ORDER BY t3.id",
      {Row({Value(1), Value(10), Value(1), Value(1), Value(20), Value(1),
            Value(30)}),
       Row({Value(1), Value(10), Value(2), Value(1), Value(25), Value(2),
            Value(40)}),
       Row({Value(), Value(), Value(), Value(), Value(), Value(3),
            Value(50)})});
}

TEST_F(SqlPipeInputTest, LaterOperatorsSeeTheRowsOfEarlierOnes) {
  ExpectRows("FROM a |> ORDER BY v DESC |> LIMIT 1 |> WHERE a.v < 10", {});
  ExpectColumn("FROM a |> LIMIT 5 |> LIMIT 1 |> LIMIT 3", "1");
  ExpectColumn("FROM a |> ORDER BY a.v |> SELECT -a.v AS v", "-5,-999");
  ExpectColumn("FROM a |> AS t |> WHERE t.v > 10 |> SELECT t.v", "999");
  ExpectColumn("FROM a |> SELECT id + 1 AS id |> WHERE id > 2", "3");
}

TEST_F(SqlPipeInputTest, SetOperationsAcceptAnyInput) {
  const Row two({Value(2), Value(200)});
  const std::string op = " |> UNION ALL (SELECT 2 AS id, 200 AS v)";
  const Row dim({Value(1), Value(100)});

  ExpectRows("FROM over_dim" + op, {dim, two});
  ExpectRows("FROM over_view" + op, {dim, two});
  ExpectRows("SELECT * FROM over_dim" + op, {dim, two});
  ExpectRows("FROM over_dim AS w" + op, {dim, two});
  ExpectRows("FROM (SELECT d_sk, m FROM dim)" + op, {dim, two});
  ExpectRows("FROM b" + op, {dim, two});
  ExpectRows("FROM over_dim |> WHERE m > 0" + op + " |> WHERE d_sk = 2", {two});
  ExpectRows("FROM a |> ORDER BY id |> LIMIT 1" + op,
             {Row({Value(1), Value(999)}), two});
  ExpectRows(
      "WITH dim AS (SELECT 5 AS d_sk, 6 AS m) "
      "FROM over_dim |> UNION ALL (SELECT * FROM dim)",
      {dim, Row({Value(5), Value(6)})});
  ExpectRows(
      "WITH over_dim AS (SELECT 5 AS d_sk, 6 AS m) "
      "FROM over_dim |> UNION ALL (SELECT * FROM dim)",
      {Row({Value(5), Value(6)}), dim});
  ExpectRows("FROM a |> JOIN b ON a.id = b.id |> UNION ALL (SELECT 1, 2, 3, 4)",
             {joined_, Row({Value(1), Value(2), Value(3), Value(4)})});
  ExpectRows("FROM a |> EXCEPT DISTINCT (SELECT 2, 5)",
             {Row({Value(1), Value(999)})});
  ExpectRows("FROM a |> INTERSECT DISTINCT (SELECT 2, 5)",
             {Row({Value(2), Value(5)})});
  ExpectRows(
      "FROM a |> UNION ALL (FROM b) |> UNION ALL (FROM c) "
      "|> AGGREGATE COUNT(*), SUM(v)",
      {Row({Value(4), Value(1111)})});
}

TEST_F(SqlPipeInputTest, JoinUsingAfterWhereGateWorksAndRepeatedStillFails) {
  Query("CREATE TABLE x (id INT64, xv INT64)");
  Query("CREATE TABLE y (yk INT64, yv INT64)");
  Query("CREATE TABLE z (zk INT64, zv INT64)");
  Query("CREATE TABLE w (id INT64, wv INT64)");
  Query("INSERT INTO x VALUES (1, 10), (2, 20)");
  Query("INSERT INTO y VALUES (1, 100)");
  Query("INSERT INTO z VALUES (2, 200), (3, 300)");
  Query("INSERT INTO w VALUES (2, 22), (3, 33)");

  // Valid non-duplicate USING joins after `can_insert_where_gate` succeed
  // without leaking `$pipe_w` or firing the repeated-column error.
  ExpectRows(
      "FROM x |> LEFT JOIN y ON x.id = y.yk |> WHERE y.yv IS NULL "
      "|> RIGHT JOIN z ON x.id = z.zk |> JOIN w USING (id)",
      {Row({Value(2), Value(20), Value(), Value(), Value(2), Value(200),
            Value(22)})});
  ExpectRows(
      "FROM x |> LEFT JOIN y ON x.id = y.yk |> WHERE y.yv IS NULL "
      "|> RIGHT JOIN z ON x.id = z.zk |> RIGHT JOIN w USING (id) "
      "|> ORDER BY id",
      {Row({Value(2), Value(20), Value(), Value(), Value(2), Value(200),
            Value(22)}),
       Row({Value(3), Value(), Value(), Value(), Value(), Value(),
            Value(33)})});
  Query("CREATE TABLE u (uk INT64, uv INT64)");
  Query("INSERT INTO u VALUES (2, 7)");
  ExpectRows(
      "FROM x |> LEFT JOIN y ON x.id = y.yk |> WHERE y.yv IS NULL "
      "|> RIGHT JOIN z ON x.id = z.zk |> JOIN u ON z.zk = u.uk "
      "|> WHERE u.uv > 0 |> RIGHT JOIN w USING (id) |> ORDER BY id",
      {Row({Value(2), Value(20), Value(), Value(), Value(2), Value(200),
            Value(2), Value(7), Value(22)}),
       Row({Value(3), Value(), Value(), Value(), Value(), Value(), Value(),
            Value(), Value(33)})});
  ExpectRows(
      "FROM x |> LEFT JOIN y ON x.id = y.yk |> WHERE y.yv IS NULL "
      "|> RIGHT JOIN z ON x.id = z.zk |> JOIN w ON z.zk = w.id "
      "|> SELECT x.xv, y.yv, z.zv, w.wv |> ORDER BY zv",
      {Row({Value(20), Value(), Value(200), Value(22)}),
       Row({Value(), Value(), Value(300), Value(33)})});

  // Pipe JOIN USING over repeated column names stays rejected (immediately
  // after WrapPipeInput, after an intermediate ON join, and after a gate).
  Query("CREATE TABLE ra (id INT64, v INT64, w INT64)");
  Query("CREATE TABLE rb (id INT64, x INT64)");
  Query("CREATE TABLE rc (id INT64, x INT64)");
  Query("INSERT INTO ra VALUES (1, 10, 20)");
  Query("INSERT INTO rb VALUES (1, 10)");
  Query("INSERT INTO rc VALUES (1, 10)");
  for (const std::string& bad : {
           std::string("FROM ra |> SELECT ra.id, ra.v AS x, ra.w AS x |> AS p "
                       "|> JOIN rb USING (x)"),
           std::string("FROM ra |> SELECT ra.id, ra.v AS x, ra.w AS x |> AS p "
                       "|> JOIN rb ON p.id = rb.id |> JOIN rc USING (x)"),
           std::string(
               "FROM ra |> SELECT ra.id, ra.v AS x, ra.w AS x |> AS p "
               "|> JOIN rb ON p.id = rb.id |> WHERE rb.x > 0 "
               "|> RIGHT JOIN rc ON rb.id = rc.id |> JOIN w USING (id)"),
       }) {
    SCOPED_TRACE(bad);
    const StatusOr<QueryResult> res = engine_->Execute(*context_, bad);
    EXPECT_FALSE(res.HasValue());
    EXPECT_NE(
        engine_->LastError().find("pipe JOIN USING over repeated column names"),
        std::string::npos)
        << engine_->LastError();
  }
}

TEST_F(SqlSubqueryShapesCoverageTest,
       IndexOnlyScanPreservesBinaryCollationTag) {
  auto run_status = [&](const std::string& sql, std::string* err_out) {
    StatusOr<QueryResult> res = engine_->Execute(*context_, sql);
    if (!res.HasValue()) {
      *err_out = engine_->LastError();
      return res.GetStatus();
    }
    QueryResult qr = res.MoveValue();
    (void)qr.Collect();
    if (!qr.GetStatus().ok()) {
      *err_out = qr.GetStatus().GetMessage();
    }
    return qr.GetStatus();
  };
  auto explain_text = [&](const std::string& sql) {
    const auto rows = Query("EXPLAIN " + sql);
    std::string text;
    for (const Row& r : rows) {
      if (!text.empty()) {
        text += "\n";
      }
      text += r[0].AsString();
    }
    return text;
  };

  Query("CREATE TABLE b_bin (id INT64, k STRING COLLATE 'binary')");
  Query("CREATE TABLE b_ci (id INT64, k STRING COLLATE 'und:ci')");
  Query("CREATE TABLE b_none (id INT64, k STRING)");
  Query("INSERT INTO b_bin VALUES (1, 'A'), (2, 'a'), (3, NULL)");
  Query("INSERT INTO b_ci VALUES (1, 'A'), (2, 'a'), (3, NULL)");
  Query("INSERT INTO b_none VALUES (1, 'A'), (2, 'a'), (3, NULL)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  const std::string q_join = "SELECT b.k FROM b_bin b JOIN b_ci c ON b.k = c.k";
  const std::string q_in =
      "SELECT k FROM b_ci WHERE k IN (SELECT k FROM b_bin)";
  const std::string q_union =
      "SELECT k FROM b_bin UNION ALL SELECT k FROM b_ci ORDER BY k";

  std::string err_no_idx[3];
  ASSERT_FALSE(run_status(q_join, &err_no_idx[0]).ok());
  ASSERT_FALSE(run_status(q_in, &err_no_idx[1]).ok());
  ASSERT_FALSE(run_status(q_union, &err_no_idx[2]).ok());

  Query("CREATE INDEX idx_bin ON b_bin (k)");
  Query("CREATE INDEX idx_ci ON b_ci (k)");
  Query("CREATE INDEX idx_none ON b_none (k)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  EXPECT_NE(explain_text(q_join).find("IndexOnlyScan"), std::string::npos)
      << explain_text(q_join);

  std::string err_idx[3];
  EXPECT_FALSE(run_status(q_join, &err_idx[0]).ok());
  EXPECT_FALSE(run_status(q_in, &err_idx[1]).ok());
  EXPECT_FALSE(run_status(q_union, &err_idx[2]).ok());
  EXPECT_NE(err_idx[0].find("Collation conflict"), std::string::npos)
      << err_idx[0];
  EXPECT_NE(err_idx[1].find("Collation conflict"), std::string::npos)
      << err_idx[1];
  EXPECT_NE(err_idx[2].find("incompatible collations"), std::string::npos)
      << err_idx[2];

  // NULL, untagged, and `und:ci` keys must not be mis-tagged as `binary`.
  const auto null_rows = Query("SELECT k FROM b_bin WHERE k IS NULL");
  ASSERT_EQ(null_rows.size(), 1U);
  EXPECT_TRUE(null_rows[0][0].IsNull());
  EXPECT_EQ(null_rows[0][0].Collation(), 0U);
  EXPECT_EQ(Query("SELECT n.k FROM b_none n JOIN b_ci c ON n.k = c.k").size(),
            4U);
  EXPECT_EQ(Query("SELECT k FROM b_ci WHERE k = 'A'").size(), 2U);

  // Composite indexes `(k, id)` and `(id, k)` preserve `binary` only on `k`.
  Query("CREATE TABLE b_comp1 (k STRING COLLATE 'binary', id INT64)");
  Query("CREATE TABLE b_comp2 (id INT64, k STRING COLLATE 'binary')");
  Query("INSERT INTO b_comp1 VALUES ('A', 1), ('a', 2), (NULL, 3)");
  Query("INSERT INTO b_comp2 VALUES (1, 'A'), (2, 'a'), (3, NULL)");
  Query("CREATE INDEX idx_comp1 ON b_comp1 (k, id)");
  Query("CREATE INDEX idx_comp2 ON b_comp2 (id, k)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  for (const std::string& q : {
           std::string("SELECT b.k FROM b_comp1 b JOIN b_ci c ON b.k = c.k"),
           std::string("SELECT b.k FROM b_comp2 b JOIN b_ci c ON b.k = c.k"),
       }) {
    SCOPED_TRACE(q);
    EXPECT_NE(explain_text(q).find("IndexOnlyScan"), std::string::npos)
        << explain_text(q);
    std::string err;
    EXPECT_FALSE(run_status(q, &err).ok());
    EXPECT_NE(err.find("Collation conflict"), std::string::npos) << err;
  }

  // Uncommitted insert installs a page version chain, forcing `iter_->GetKey()`
  // fallback in IndexOnlyScan instead of TryReadIndexOnly.
  Query("INSERT INTO b_bin VALUES (4, 'B')");
  std::string err_fallback;
  EXPECT_FALSE(run_status(q_join, &err_fallback).ok());
  EXPECT_NE(err_fallback.find("Collation conflict"), std::string::npos)
      << err_fallback;
}

}  // namespace tinylamb
