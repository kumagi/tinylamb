/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// EXPLAIN / EXPLAIN ANALYZE breadth: every plan shape (joins, aggregates,
// windows, set operations, CTEs, derived tables, UNNEST, LIMIT/OFFSET) must
// render a non-empty plan, and ANALYZE must additionally stream the runtime
// statistics footer (Actual Joins / Runtime / MemoryPeak lines).

#include <gtest/gtest.h>

#include <limits>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/executor_base.hpp"
#include "plan/values_plan.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_engine_internal.hpp"
#include "type/row.hpp"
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
}  // namespace

class SqlExplainFormatCoverageTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ = Database::Create("sql_explain_format_test-" + RandomString())
                    .MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE o(id INT64, c INT64, amt FLOAT64)");
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE c(id INT64, name STRING(MAX))");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO o VALUES (1, 10, 5.0), (2, 10, 7.5), (3, 20, 1.0)");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO c VALUES (10, 'a'), (20, 'b')");
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  // The plan text must be present, non-empty, and mention at least one of
  // the expected node keywords.
  void ExpectExplain(const std::string& sql,
                     const std::vector<std::string>& keywords) {
    SCOPED_TRACE(sql);
    const auto rows = RunSql(engine_.get(), context_.get(), sql);
    ASSERT_FALSE(rows.empty());
    std::string plan;
    plan.reserve(rows.size());
    for (const Row& row : rows) {
      ASSERT_EQ(row.values_.size(), 1U);
      plan += row[0].AsString();
      plan += "\n";
    }
    bool matched = false;
    for (const std::string& keyword : keywords) {
      if (plan.find(keyword) != std::string::npos) {
        matched = true;
        break;
      }
    }
    EXPECT_TRUE(matched) << "plan missing all of [" << keywords.size()
                         << "] keywords:\n"
                         << plan;
  }

  void ExpectAnalyzeFooter(const std::string& sql) {
    SCOPED_TRACE(sql);
    const auto rows = RunSql(engine_.get(), context_.get(), sql);
    ASSERT_FALSE(rows.empty());
    std::string plan;
    plan.reserve(rows.size());
    for (const Row& row : rows) {
      plan += row[0].AsString();
      plan += "\n";
    }
    EXPECT_NE(plan.find("Runtime"), std::string::npos) << plan;
    EXPECT_NE(plan.find("Planning Time"), std::string::npos) << plan;
    EXPECT_NE(plan.find("Memory:"), std::string::npos) << plan;
    EXPECT_NE(plan.find("OOC:"), std::string::npos) << plan;
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(SqlExplainFormatCoverageTest, Joins) {
  ExpectExplain("EXPLAIN SELECT name, amt FROM o JOIN c ON o.c = c.id",
                {"Join", "Scan"});
  ExpectExplain("EXPLAIN SELECT name, amt FROM o LEFT JOIN c ON o.c = c.id",
                {"Join", "Scan"});
  ExpectExplain("EXPLAIN SELECT a.id, b.id FROM o a, o b WHERE a.id < b.id",
                {"Join", "Scan", "NestedLoop", "Merge"});
}

TEST_F(SqlExplainFormatCoverageTest, AggregationAndGrouping) {
  ExpectExplain(
      "EXPLAIN SELECT c, SUM(amt) FROM o GROUP BY c HAVING SUM(amt) > 1",
      {"Aggregate", "Group"});
  ExpectExplain("EXPLAIN SELECT COUNT(DISTINCT c) FROM o", {"Aggregate"});
  // The grouping-sets estimated plan currently renders the expansion as a
  // constant leaf; only require the statement to plan and render.
  ExpectExplain(
      "EXPLAIN SELECT c, GROUPING(c), SUM(amt) FROM o GROUP BY "
      "GROUPING SETS ((c), ())",
      {"Plan", "Constant", "Aggregate"});
}

TEST_F(SqlExplainFormatCoverageTest, WindowsSetsAndCtes) {
  ExpectExplain(
      "EXPLAIN SELECT id, SUM(amt) OVER (PARTITION BY c ORDER BY id) FROM o",
      {"Window", "Sort"});
  // A bare UNION is not part of the grammar; DISTINCT must be explicit.
  ExpectExplain("EXPLAIN SELECT id FROM o UNION DISTINCT SELECT id FROM o",
                {"Distinct"});
  ExpectExplain(
      "EXPLAIN WITH t AS (SELECT c AS k, SUM(amt) AS s FROM o GROUP BY k) "
      "SELECT * FROM t WHERE s > 1",
      {"Values", "Selection", "Scan"});
  // WITH RECURSIVE without a column list renders the work-table/shared-CTE
  // scan.
  ExpectExplain(
      "EXPLAIN WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 "
      "FROM r WHERE n < 3) SELECT n FROM r",
      {"Recursive", "WorkTable", "SharedCteScan"});
}

TEST_F(SqlExplainFormatCoverageTest, DerivedUnnestAndLimit) {
  ExpectExplain(
      "EXPLAIN SELECT * FROM (SELECT c, SUM(amt) AS s FROM o GROUP BY c) d",
      {"Scan", "Aggregate"});
  // A constant array unnest folds to kValues (constant_unnest_to_values).
  ExpectExplain("EXPLAIN SELECT * FROM UNNEST([1, 2, 3]) AS x", {"Values"});
  ExpectExplain("EXPLAIN SELECT id FROM o ORDER BY id LIMIT 2 OFFSET 1",
                {"Sort", "Limit", "Scan"});
}

TEST_F(SqlExplainFormatCoverageTest, SubqueriesInPlan) {
  ExpectExplain("EXPLAIN SELECT id FROM o WHERE c IN (SELECT id FROM c)",
                {"Scan", "Join", "Semi"});
  ExpectExplain(
      "EXPLAIN SELECT id FROM o o1 WHERE EXISTS (SELECT 1 FROM c WHERE "
      "c.id = o1.c)",
      {"Scan"});
  ExpectExplain(
      "EXPLAIN SELECT id, (SELECT name FROM c WHERE c.id = o.c) FROM o",
      {"Scan", "Apply", "Subquery"});
}

TEST_F(SqlExplainFormatCoverageTest, AnalyzeRunsTheQueryAndReportsRuntime) {
  ExpectAnalyzeFooter(
      "EXPLAIN ANALYZE SELECT name, amt FROM o JOIN c ON o.c = c.id");
  ExpectAnalyzeFooter(
      "EXPLAIN ANALYZE SELECT c, SUM(amt) FROM o GROUP BY c ORDER BY c");
  ExpectAnalyzeFooter("EXPLAIN ANALYZE SELECT id FROM o WHERE amt > 1");
  ExpectAnalyzeFooter(
      "EXPLAIN ANALYZE WITH t AS (SELECT * FROM o WHERE amt > 1) "
      "SELECT * FROM t");
}

TEST_F(SqlExplainFormatCoverageTest,
       PerNodeObservabilityBuildSideQErrorAndJson) {
  auto render = [&](const std::string& sql) {
    const auto rows = RunSql(engine_.get(), context_.get(), sql);
    std::string text;
    for (const Row& r : rows) {
      text += r[0].AsStringView();
      text += '\n';
    }
    return text;
  };
  RunSql(engine_.get(), context_.get(), "CREATE TABLE empty_t(id INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE unanalyzed_t(id INT64)");
  // Measure 0 rows before INSERT so the scan carries stale-0 stats rather than
  // an unmeasured footprint hint, exercising q_error=zero_est(0/3).
  RunSql(engine_.get(), context_.get(), "ANALYZE unanalyzed_t");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO unanalyzed_t VALUES (1), (2), (3)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE stale_t(id INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO stale_t VALUES (1), (2), (3)");
  RunSql(engine_.get(), context_.get(), "ANALYZE o");
  RunSql(engine_.get(), context_.get(), "ANALYZE c");
  RunSql(engine_.get(), context_.get(), "ANALYZE empty_t");
  RunSql(engine_.get(), context_.get(), "ANALYZE stale_t");
  RunSql(engine_.get(), context_.get(), "DELETE FROM stale_t");

  const std::string join_plan =
      render("EXPLAIN ANALYZE SELECT name, amt FROM o JOIN c ON o.c = c.id");
  const std::string zero_zero =
      render("EXPLAIN ANALYZE SELECT id FROM empty_t");
  const std::string zero_est =
      render("EXPLAIN ANALYZE SELECT id FROM unanalyzed_t");
  const std::string zero_actual =
      render("EXPLAIN ANALYZE SELECT id FROM stale_t");
  const std::string json_plan = render(
      "EXPLAIN (ANALYZE, FORMAT JSON) "
      "SELECT name, amt FROM o JOIN c ON o.c = c.id");

  EXPECT_NE(join_plan.find("Plan nodes:"), std::string::npos) << join_plan;
  EXPECT_NE(join_plan.find("est_rows="), std::string::npos) << join_plan;
  EXPECT_NE(join_plan.find("cost="), std::string::npos) << join_plan;
  EXPECT_NE(join_plan.find("actual_rows=3"), std::string::npos) << join_plan;
  EXPECT_NE(join_plan.find("q_error="), std::string::npos) << join_plan;
  EXPECT_NE(join_plan.find("Q-Error: "), std::string::npos) << join_plan;
  EXPECT_TRUE(join_plan.find("build_side=left") != std::string::npos ||
              join_plan.find("build_side=right") != std::string::npos)
      << join_plan;
  EXPECT_TRUE(join_plan.find("join_keys=[o.c=c.id]") != std::string::npos ||
              join_plan.find("join_keys=[c.id=o.c]") != std::string::npos)
      << join_plan;

  EXPECT_NE(zero_zero.find("q_error=0/0"), std::string::npos) << zero_zero;
  EXPECT_NE(zero_est.find("q_error=zero_est(0/3)"), std::string::npos)
      << zero_est;
  EXPECT_NE(zero_actual.find("q_error=zero_actual(3/0)"), std::string::npos)
      << zero_actual;
  for (const std::string* p :
       {&join_plan, &zero_zero, &zero_est, &zero_actual, &json_plan}) {
    EXPECT_EQ(p->find("q_error=inf"), std::string::npos) << *p;
    EXPECT_EQ(p->find("q_error=nan"), std::string::npos) << *p;
    EXPECT_EQ(p->find("Q-Error: inf"), std::string::npos) << *p;
    EXPECT_EQ(p->find("Q-Error: nan"), std::string::npos) << *p;
  }

  EXPECT_NE(json_plan.find("\"nodes\":["), std::string::npos) << json_plan;
  EXPECT_NE(json_plan.find("\"q_error\":"), std::string::npos) << json_plan;
  EXPECT_NE(json_plan.find("\"search_incomplete\":"), std::string::npos)
      << json_plan;
  EXPECT_NE(json_plan.find("\"build_side\":"), std::string::npos) << json_plan;
  EXPECT_TRUE(
      json_plan.find("\"join_keys\":[\"o.c=c.id\"]") != std::string::npos ||
      json_plan.find("\"join_keys\":[\"c.id=o.c\"]") != std::string::npos)
      << json_plan;
}

TEST(SqlExplainEstimatedRowsTest,
     PrefersFinitePlanExplainInfoAndFallsBackCleanly) {
  auto render_est = [](std::optional<double> est) {
    Plan plan = std::make_shared<DummyScanPlan>();
    plan->SetExplainInfo({.rule_name = "dummy",
                          .local_cost = 1.0,
                          .cumulative_cost = 1.0,
                          .estimated_rows = est});
    auto exec =
        WithPlanExplain(std::make_shared<ConstantExecutor>(Row{}), plan);
    std::ostringstream out;
    exec->Explain(out, 0);
    return out.str();
  };

  const std::string rounded = render_est(42.6);
  const std::string negative = render_est(-3.0);
  const std::string nan_val =
      render_est(std::numeric_limits<double>::quiet_NaN());
  const std::string inf_val =
      render_est(std::numeric_limits<double>::infinity());
  const std::string huge = render_est(1e30);
  const std::string unset = render_est(std::nullopt);

  EXPECT_NE(rounded.find("Estimated rows: rows~43"), std::string::npos)
      << rounded;
  EXPECT_NE(rounded.find("DummyScan est_rows=43"), std::string::npos)
      << rounded;
  EXPECT_NE(negative.find("Estimated rows: rows~0"), std::string::npos)
      << negative;
  EXPECT_NE(negative.find("DummyScan est_rows=0"), std::string::npos)
      << negative;
  EXPECT_NE(nan_val.find("Estimated rows: rows~1"), std::string::npos)
      << nan_val;
  EXPECT_NE(inf_val.find("Estimated rows: rows~1"), std::string::npos)
      << inf_val;
  EXPECT_NE(unset.find("Estimated rows: rows~1"), std::string::npos) << unset;
  const std::string max_str =
      std::to_string(std::numeric_limits<size_t>::max());
  EXPECT_NE(huge.find("Estimated rows: rows~" + max_str), std::string::npos)
      << huge;
  EXPECT_NE(huge.find("DummyScan est_rows=" + max_str), std::string::npos)
      << huge;
}

TEST(SqlExplainParseTest, ParsesIrBooleanOptionAndRejectsInvalidValues) {
  const auto plain = ParseExplain("EXPLAIN SELECT 1");
  const auto ir = ParseExplain("EXPLAIN (IR) SELECT 1");
  const auto analyze_ir = ParseExplain("EXPLAIN (ANALYZE, ir) SELECT 1");
  const auto combo =
      ParseExplain("EXPLAIN (IR TRUE, PIPELINE ON, FORMAT JSON) SELECT 1");
  const auto ir_one = ParseExplain("EXPLAIN (IR 1) SELECT 1");
  const auto ir_false = ParseExplain("EXPLAIN (IR FALSE) SELECT 1");
  const auto ir_off = ParseExplain("EXPLAIN (IR OFF) SELECT 1");
  const auto ir_zero = ParseExplain("EXPLAIN (IR 0) SELECT 1");
  const auto ir_bad = ParseExplain("EXPLAIN (IR maybe) SELECT 1");

  ASSERT_TRUE(plain.has_value());
  EXPECT_TRUE(plain->error.empty());
  EXPECT_FALSE(plain->ir);

  ASSERT_TRUE(ir.has_value());
  EXPECT_TRUE(ir->error.empty());
  EXPECT_TRUE(ir->ir);
  EXPECT_FALSE(ir->analyze);
  EXPECT_FALSE(ir->pipeline);
  EXPECT_FALSE(ir->format_json);
  EXPECT_EQ(ir->query, "SELECT 1");

  ASSERT_TRUE(analyze_ir.has_value());
  EXPECT_TRUE(analyze_ir->error.empty());
  EXPECT_TRUE(analyze_ir->ir);
  EXPECT_TRUE(analyze_ir->analyze);

  ASSERT_TRUE(combo.has_value());
  EXPECT_TRUE(combo->error.empty());
  EXPECT_TRUE(combo->ir);
  EXPECT_TRUE(combo->pipeline);
  EXPECT_TRUE(combo->format_json);

  ASSERT_TRUE(ir_one.has_value());
  EXPECT_TRUE(ir_one->error.empty());
  EXPECT_TRUE(ir_one->ir);

  for (const auto* off : {&ir_false, &ir_off, &ir_zero}) {
    ASSERT_TRUE(off->has_value());
    EXPECT_TRUE((*off)->error.empty());
    EXPECT_FALSE((*off)->ir);
  }

  ASSERT_TRUE(ir_bad.has_value());
  EXPECT_NE(ir_bad->error.find("IR"), std::string::npos) << ir_bad->error;
}

TEST_F(SqlExplainFormatCoverageTest, ExplainIrOptionAndDeduplication) {
  const auto render = [&](const std::string& sql) {
    std::string text;
    for (const Row& row : RunSql(engine_.get(), context_.get(), sql)) {
      text.append(row[0].type == ValueType::kVarChar ? row[0].AsStringView()
                                                     : row[0].AsString());
      text.push_back('\n');
    }
    return text;
  };
  const auto count_substr = [](const std::string& hay,
                               const std::string& needle) {
    size_t count = 0;
    for (size_t p = hay.find(needle); p != std::string::npos;
         p = hay.find(needle, p + needle.size())) {
      ++count;
    }
    return count;
  };
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE je_parent(parent_id INT64 PRIMARY KEY, "
         "label STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE je_child(child_id INT64 PRIMARY KEY, "
         "parent_id INT64 NOT NULL, val INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO je_parent VALUES (10, 'ten'), (20, 'twenty')");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO je_child VALUES (101, 10, 5), (102, 20, 7)");
  RunSql(engine_.get(), context_.get(), "ANALYZE je_parent");
  RunSql(engine_.get(), context_.get(), "ANALYZE je_child");

  const std::string probe = render("EXPLAIN (IR) SELECT 1");
  const std::string sel_ir =
      render("EXPLAIN (IR) SELECT id, amt FROM o ORDER BY id LIMIT 2");
  const std::string sel_analyze_ir =
      render("EXPLAIN (ANALYZE, IR) SELECT id, amt FROM o ORDER BY id LIMIT 2");
  const std::string sel_ir_false =
      render("EXPLAIN (IR FALSE) SELECT id, amt FROM o ORDER BY id LIMIT 2");
  const std::string sel_ir_json =
      render("EXPLAIN (IR, FORMAT JSON) SELECT id FROM o");
  const std::string dml_sel_ir =
      render("EXPLAIN (IR) INSERT INTO o SELECT id + 100, c, amt FROM o");
  const std::string dml_vals_ir =
      render("EXPLAIN (IR) INSERT INTO o VALUES (99, 10, 1.0)");
  const auto o_count =
      RunSql(engine_.get(), context_.get(), "SELECT COUNT(*) FROM o");
  const std::string je_ir = render(
      "EXPLAIN (IR) SELECT ch.child_id, ch.val "
      "FROM je_child ch JOIN je_parent op ON ch.parent_id = op.parent_id "
      "ORDER BY ch.child_id");
  const std::string rule_ir = render(
      "EXPLAIN (IR) SELECT id FROM (SELECT id FROM o ORDER BY id) LIMIT 1");
  const std::string rule_analyze_ir = render(
      "EXPLAIN (ANALYZE, IR) SELECT id FROM (SELECT id FROM o ORDER BY id) "
      "LIMIT 1");
  const std::string grouped_ir =
      render("EXPLAIN (IR) SELECT c, COUNT(DISTINCT id) FROM o GROUP BY c");
  const auto bad = engine_->Execute(*context_, "EXPLAIN (IR maybe) SELECT 1");

  EXPECT_NE(probe.find("IR:"), std::string::npos) << probe;
  EXPECT_EQ(probe.find("not supported"), std::string::npos) << probe;

  const size_t ir_hdr = sel_ir.find("\nIR:\n");
  ASSERT_NE(ir_hdr, std::string::npos) << sel_ir;
  EXPECT_EQ(count_substr(sel_ir, "HighIR %0 "), 1U) << sel_ir;
  EXPECT_GT(sel_ir.find("HighIR %0 "), ir_hdr) << sel_ir;
  EXPECT_EQ(count_substr(sel_ir, "LambIR "), 1U) << sel_ir;
  EXPECT_NE(sel_ir.find("Rule: "), std::string::npos) << sel_ir;

  const size_t an_ir_hdr = sel_analyze_ir.find("\nIR:\n");
  const size_t an_rt = sel_analyze_ir.find("\nRuntime: ");
  ASSERT_NE(an_ir_hdr, std::string::npos) << sel_analyze_ir;
  ASSERT_NE(an_rt, std::string::npos) << sel_analyze_ir;
  EXPECT_LT(an_ir_hdr, an_rt) << sel_analyze_ir;
  EXPECT_EQ(count_substr(sel_analyze_ir, "HighIR %0 "), 1U) << sel_analyze_ir;
  EXPECT_EQ(count_substr(sel_analyze_ir, "LambIR "), 1U) << sel_analyze_ir;
  EXPECT_NE(sel_analyze_ir.find("Actual Rows: 2"), std::string::npos)
      << sel_analyze_ir;
  EXPECT_NE(sel_analyze_ir.find("Planning Time:"), std::string::npos)
      << sel_analyze_ir;
  EXPECT_NE(sel_analyze_ir.find("Memory:"), std::string::npos)
      << sel_analyze_ir;
  EXPECT_NE(sel_analyze_ir.find("OOC:"), std::string::npos) << sel_analyze_ir;

  EXPECT_EQ(sel_ir_false.find("\nIR:\n"), std::string::npos) << sel_ir_false;
  EXPECT_EQ(sel_ir_false.find("\nIR: "), std::string::npos) << sel_ir_false;

  EXPECT_NE(sel_ir_json.find("\"format\":\"json\""), std::string::npos)
      << sel_ir_json;
  EXPECT_NE(sel_ir_json.find("\"IR:\""), std::string::npos) << sel_ir_json;

  EXPECT_NE(dml_sel_ir.find("\nIR:\n"), std::string::npos) << dml_sel_ir;
  EXPECT_EQ(count_substr(dml_sel_ir, "HighIR %0 "), 1U) << dml_sel_ir;
  EXPECT_NE(dml_vals_ir.find("IR: (not lowered to pipeline executor)"),
            std::string::npos)
      << dml_vals_ir;
  ASSERT_EQ(o_count.size(), 1U);
  EXPECT_EQ(o_count[0][0].AsInt64(), 3);

  // `op` appears in `HighIR %0 ... op=...`; it must not suppress
  // JoinElimination when the eliminated parent is aliased to `op`.
  EXPECT_NE(je_ir.find("\nJoinElimination\n"), std::string::npos) << je_ir;
  EXPECT_NE(je_ir.find("\nIR:\n"), std::string::npos) << je_ir;

  EXPECT_NE(rule_ir.find("\nIR:\n"), std::string::npos) << rule_ir;
  EXPECT_EQ(count_substr(rule_ir, "Rules fired: lamb:R7b=1"), 1U) << rule_ir;
  EXPECT_EQ(count_substr(rule_analyze_ir, "Rules fired: lamb:R7b=1"), 1U)
      << rule_analyze_ir;
  EXPECT_NE(grouped_ir.find("\nIR:\n"), std::string::npos) << grouped_ir;
  EXPECT_EQ(count_substr(grouped_ir, "HighIR %0 "), 1U) << grouped_ir;

  EXPECT_FALSE(bad.HasValue());
}

}  // namespace tinylamb
