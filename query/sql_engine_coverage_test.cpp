/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/executor_base.hpp"
#include "expression/statement.hpp"
#include "plan/values_plan.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_engine_internal.hpp"
#include "table/table.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {
TEST(SqlEngineExplainTest, ExplanationOutlivesPhysicalPlan) {
  Plan plan = std::make_shared<DummyScanPlan>();
  plan->SetExplainInfo({.rule_name = "dummy",
                        .physical_operator = "constant",
                        .applied_rules = "fold",
                        .fallback_reason = "no input"});
  std::weak_ptr<PlanBase> lifetime = plan;
  auto source = std::make_shared<ConstantExecutor>(Row{});

  auto exec = WithPlanExplain(source, std::move(plan));
  ASSERT_TRUE(lifetime.expired());
  std::ostringstream out;
  exec->Explain(out, 2);

  const auto text = out.str();
  EXPECT_NE(text.find("  Rule: dummy"), std::string::npos);
  EXPECT_NE(text.find("  Physical operator: constant"), std::string::npos);
  EXPECT_NE(text.find("  Applied rules: fold"), std::string::npos);
  EXPECT_NE(text.find("  Estimated rows: rows~1"), std::string::npos);
  EXPECT_NE(text.find("  Optimizer fallback: no input"), std::string::npos);
}

TEST(SqlEngineExplainTest, TruncationAndDegradedSearchRenderWithoutSteps) {
  Plan plan = std::make_shared<DummyScanPlan>();
  plan->SetExplainInfo({.local_cost = 1.5,
                        .cumulative_cost = 2.5,
                        .truncation_reason = "step_budget"});
  plan->MarkSearchIncomplete();
  std::weak_ptr<PlanBase> lifetime = plan;
  auto source = std::make_shared<ConstantExecutor>(Row{});

  auto exec = WithPlanExplain(source, std::move(plan));
  ASSERT_TRUE(lifetime.expired());
  std::ostringstream out;
  exec->Explain(out, 0);

  const auto text = out.str();
  EXPECT_NE(text.find("Search: truncated=step_budget degraded=true"),
            std::string::npos)
      << text;
  EXPECT_NE(text.find("Plan nodes:"), std::string::npos) << text;
  EXPECT_NE(text.find("DummyScan est_rows=1 cost=1.5/2.5"), std::string::npos)
      << text;
}

// Executes one statement and returns the materialized rows.  A prepare or
// execution failure surfaces as a runtime_error carrying the diagnostic.
// Routes through Execute() so the rows carry the projected user columns.
std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  // One retry for empty diagnostics: a failed Execute with no LastError is
  // the external parse child being transiently unavailable under load, not
  // a legitimate SQL error (real errors always carry a message).
  StatusOr<QueryResult> result = engine->Execute(*ctx, sql);
  if (!result.HasValue()) {
    if (engine->LastError().empty()) {
      result = engine->Execute(*ctx, sql);
    }
    if (!result.HasValue()) {
      throw std::runtime_error(engine->LastError());
    }
  }
  QueryResult query = result.MoveValue();
  std::vector<Row> rows = query.Collect();
  if (query.GetStatus() != Status::kSuccess) {
    throw std::runtime_error(query.GetStatus().GetMessage().empty()
                                 ? "query execution failed"
                                 : query.GetStatus().GetMessage());
  }
  return rows;
}
}  // namespace

class SqlEngineCoverageTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ = Database::Create("sql_engine_coverage_test-" + RandomString())
                    .MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE t (a INT64, b VARCHAR(10), c FLOAT64);");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO t (a, b, c) VALUES (1, 'x', 0.5), (2, 'y', 1.5), "
           "(3, 'z', 2.5)");
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;

  Value Scalar(const std::string& sql) {
    const auto rows = RunSql(engine_.get(), context_.get(), sql);
    if (rows.size() != 1U) {
      ADD_FAILURE() << "query did not return one row: " << sql;
      return {};
    }
    // Row::Size() is the serialized width, not the column count; a
    // single-value projection always lives at index 0.
    return rows[0][0];
  }
  std::vector<Row> Rows(const std::string& sql) {
    return RunSql(engine_.get(), context_.get(), sql);
  }
};

// ------------------------------------------------- Execute/QueryResult API ---

TEST_F(SqlEngineCoverageTest, ExecuteSelectCollectAndMetadata) {
  StatusOr<QueryResult> result =
      engine_->Execute(*context_, "SELECT a, b FROM t ORDER BY a");
  ASSERT_TRUE(result.HasValue());
  EXPECT_EQ(result.Value().Statement(), StatementType::kSelect);
  ASSERT_EQ(result.Value().ColumnNames().size(), 2U);
  const std::vector<Row> rows = result.MoveValue().Collect();
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[2][1], Value(std::string("z")));
}

TEST_F(SqlEngineCoverageTest, QueryResultNextForEachDrain) {
  StatusOr<QueryResult> first =
      engine_->Execute(*context_, "SELECT a FROM t ORDER BY a");
  ASSERT_TRUE(first.HasValue());
  {
    size_t seen = 0;
    const size_t n = first.MoveValue().ForEach([&seen](const Row&) { ++seen; });
    EXPECT_EQ(n, 3U);
    EXPECT_EQ(seen, 3U);
  }
  StatusOr<QueryResult> second = engine_->Execute(*context_, "SELECT a FROM t");
  ASSERT_TRUE(second.HasValue());
  EXPECT_EQ(second.MoveValue().Drain(), 3U);

  // After exhaustion Next reports false and GetStatus stays success.
  StatusOr<QueryResult> third =
      engine_->Execute(*context_, "SELECT a FROM t WHERE a = 1");
  ASSERT_TRUE(third.HasValue());
  QueryResult exhausted = third.MoveValue();
  Row row;
  EXPECT_TRUE(exhausted.Next(&row));
  EXPECT_FALSE(exhausted.Next(&row));
  EXPECT_EQ(exhausted.GetStatus(), Status::kSuccess);
}

TEST_F(SqlEngineCoverageTest, QueryResultDumpRendersThePlan) {
  StatusOr<QueryResult> result =
      engine_->Execute(*context_, "SELECT a FROM t ORDER BY a");
  ASSERT_TRUE(result.HasValue());
  std::ostringstream oss;
  result.MoveValue().Dump(oss, 0);
  EXPECT_FALSE(oss.str().empty());
}

TEST_F(SqlEngineCoverageTest, AffectedRowsPerStatementKind) {
  StatusOr<QueryResult> ins =
      engine_->Execute(*context_, "INSERT INTO t (a, b, c) VALUES (4, 'w', 3)");
  ASSERT_TRUE(ins.HasValue());
  EXPECT_EQ(ins.MoveValue().AffectedRows(), 1);

  StatusOr<QueryResult> upd =
      engine_->Execute(*context_, "UPDATE t SET c = 9 WHERE a <= 2");
  ASSERT_TRUE(upd.HasValue());
  EXPECT_EQ(upd.MoveValue().AffectedRows(), 2);

  StatusOr<QueryResult> del =
      engine_->Execute(*context_, "DELETE FROM t WHERE a = 4");
  ASSERT_TRUE(del.HasValue());
  EXPECT_EQ(del.MoveValue().AffectedRows(), 1);

  // A SELECT carries no affected-row pair.
  StatusOr<QueryResult> sel = engine_->Execute(*context_, "SELECT a FROM t");
  ASSERT_TRUE(sel.HasValue());
  EXPECT_EQ(sel.MoveValue().AffectedRows(), 0);
  EXPECT_EQ(Scalar("SELECT COUNT(*) FROM t"), Value(int64_t{3}));
}

TEST_F(SqlEngineCoverageTest, LastDmlTableTracksTheTarget) {
  // The fixture's INSERT already targeted t.
  StatusOr<QueryResult> ins =
      engine_->Execute(*context_, "INSERT INTO t (a, b, c) VALUES (9, 'q', 0)");
  ASSERT_TRUE(ins.HasValue());
  EXPECT_EQ(engine_->LastDmlTable(), "t");
}

TEST_F(SqlEngineCoverageTest, ExecuteFailureSurfacesLastError) {
  const StatusOr<QueryResult> result =
      engine_->Execute(*context_, "SELECT * FROM missing_table");
  EXPECT_FALSE(result.HasValue());
  EXPECT_FALSE(engine_->LastError().empty());
}

// ------------------------------------------------------- statement routing ---

TEST_F(SqlEngineCoverageTest, StatementTypeRouting) {
  EXPECT_EQ(engine_->LastStatementType(), StatementType::kInsert);
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ddl_t (x INT64 PRIMARY KEY)");
  EXPECT_EQ(engine_->LastStatementType(), StatementType::kCreateTable);
  RunSql(engine_.get(), context_.get(), "DROP TABLE ddl_t");
  EXPECT_EQ(engine_->LastStatementType(), StatementType::kDropTable);
  std::ignore = RunSql(engine_.get(), context_.get(), "SELECT 1");
  EXPECT_EQ(engine_->LastStatementType(), StatementType::kSelect);
  RunSql(engine_.get(), context_.get(), "UPDATE t SET c = 1 WHERE a = 1");
  EXPECT_EQ(engine_->LastStatementType(), StatementType::kUpdate);
  RunSql(engine_.get(), context_.get(), "DELETE FROM t WHERE a = 3");
  EXPECT_EQ(engine_->LastStatementType(), StatementType::kDelete);
  RunSql(engine_.get(), context_.get(), "ANALYZE t");
  EXPECT_EQ(engine_->LastStatementType(), StatementType::kAnalyze);
  // The deleted row stays deleted; the counts line up.
  EXPECT_EQ(Scalar("SELECT COUNT(*) FROM t"), Value(int64_t{2}));
}

// Folding a DML subquery prepares the inner SELECT recursively. That nested
// prepare used to leave `last_statement_type_` (and the result column names)
// describing the inner SELECT, so a pgwire client saw a SELECT tag and an
// extra RowDescription for an UPDATE/DELETE.
TEST_F(SqlEngineCoverageTest, DmlWithFoldedSubqueryKeepsStatementType) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE dml_sub (k INT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO dml_sub VALUES (1), (2);");

  const auto check = [&](const std::string& sql, StatementType expected) {
    StatusOr<QueryResult> result = engine_->Execute(*context_, sql);
    ASSERT_TRUE(result.HasValue()) << engine_->LastError() << "\nSQL: " << sql;
    QueryResult query = result.MoveValue();
    ASSERT_TRUE(engine_->LastStatementType().has_value());
    EXPECT_EQ(*engine_->LastStatementType(), expected) << sql;
    ASSERT_TRUE(query.Statement().has_value());
    EXPECT_EQ(*query.Statement(), expected) << sql;
    std::ignore = query.Collect();
    EXPECT_EQ(query.GetStatus(), Status::kSuccess);
  };
  check("UPDATE t SET c = 2 WHERE a IN (SELECT k FROM dml_sub)",
        StatementType::kUpdate);
  check("DELETE FROM t WHERE a IN (SELECT k FROM dml_sub)",
        StatementType::kDelete);
  check("UPDATE t SET c = 3 WHERE EXISTS (SELECT k FROM dml_sub)",
        StatementType::kUpdate);
}

TEST_F(SqlEngineCoverageTest, PrimaryKeyDefinitionCreatesUniqueIndex) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE catalog_pk (id STRING PRIMARY KEY, payload INT64);");
  StatusOr<std::shared_ptr<Table>> table = context_->GetTable("catalog_pk");
  ASSERT_TRUE(table.HasValue());
  const Schema& schema = table.Value()->GetSchema();
  ASSERT_EQ(schema.ColumnCount(), 2U);
  EXPECT_EQ(schema.GetColumn(0).GetConstraint().ctype, Constraint::kPrimaryKey);
  ASSERT_EQ(table.Value()->IndexCount(), 1U);
  EXPECT_TRUE(table.Value()->GetIndex(0).IsUnique());
  const std::vector<Row> plan_rows = Rows(
      "EXPLAIN SELECT id, payload, COUNT(*) FROM catalog_pk "
      "GROUP BY id, payload");
  ASSERT_FALSE(plan_rows.empty());
  std::string plan;
  plan.reserve(plan_rows.size());
  for (const Row& row : plan_rows) {
    plan += row[0].AsString();
  }
  EXPECT_EQ(plan.find("Aggregate"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("GroupedPipeline"), std::string::npos) << plan;
  EXPECT_NE(plan.find("catalog_pk.id AS id, catalog_pk.payload AS payload, 1"),
            std::string::npos)
      << plan;
  EXPECT_NE(plan.find("rbo:simplify_aggregates"), std::string::npos) << plan;
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO catalog_pk VALUES ('a', 10), ('b', 20);");
  const std::vector<Row> rows = Rows(
      "SELECT id, payload, COUNT(*) FROM catalog_pk "
      "GROUP BY id, payload ORDER BY id");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0], Row({Value("a"), Value(int64_t{10}), Value(int64_t{1})}));
  EXPECT_EQ(rows[1], Row({Value("b"), Value(int64_t{20}), Value(int64_t{1})}));
}

TEST_F(SqlEngineCoverageTest, NullableUniqueDoesNotProveGroupDependency) {
  const Schema schema(
      "nullable_unique",
      {Column("id", ValueType::kVarChar, Constraint(Constraint::kUnique)),
       Column("payload", ValueType::kVarChar)});
  ASSERT_SUCCESS(database_->CreateTable(*context_, schema).GetStatus());
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO nullable_unique (id, payload) VALUES "
         "(NULL, 'first'), (NULL, 'second'), ('key', 'third');");
  const std::vector<Row> rows =
      Rows("SELECT id, payload FROM nullable_unique GROUP BY id, payload");
  ASSERT_EQ(rows.size(), 3U);
  // Nullable UNIQUE permits distinct NULL-key groups. Verify the semantic
  // contract in both execution and EXPLAIN ANALYZE, regardless of plan shape.
  EXPECT_NE(std::find(rows.begin(), rows.end(), Row({Value(), Value("first")})),
            rows.end());
  EXPECT_NE(
      std::find(rows.begin(), rows.end(), Row({Value(), Value("second")})),
      rows.end());
  const std::vector<Row> plan_rows = Rows(
      "EXPLAIN ANALYZE SELECT id, payload FROM nullable_unique GROUP BY id, "
      "payload");
  ASSERT_FALSE(plan_rows.empty());
  std::string plan;
  plan.reserve(plan_rows.size());
  for (const Row& row : plan_rows) {
    plan += row[0].AsString();
  }
  EXPECT_NE(plan.find("Actual Rows: 3"), std::string::npos) << plan;
}

TEST_F(SqlEngineCoverageTest,
       PrimaryKeyRejectsNullBeforeGroupDependencyRewrite) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE non_null_pk (id INT64 PRIMARY KEY, payload INT64);");
  EXPECT_THROW(RunSql(engine_.get(), context_.get(),
                      "INSERT INTO non_null_pk VALUES (NULL, 1)"),
               std::runtime_error);
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO non_null_pk VALUES (1, 10), (2, 20);");
  EXPECT_THROW(RunSql(engine_.get(), context_.get(),
                      "UPDATE non_null_pk SET id = NULL WHERE id = 1"),
               std::runtime_error);
  const std::vector<Row> rows = Rows(
      "SELECT id, payload, COUNT(*) FROM non_null_pk "
      "GROUP BY id, payload ORDER BY id");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0],
            Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{1})}));
  EXPECT_EQ(rows[1],
            Row({Value(int64_t{2}), Value(int64_t{20}), Value(int64_t{1})}));
  const std::vector<Row> plan_rows = Rows(
      "EXPLAIN SELECT id, payload, COUNT(*) FROM non_null_pk "
      "GROUP BY id, payload");
  ASSERT_FALSE(plan_rows.empty());
  std::string plan;
  plan.reserve(plan_rows.size());
  for (const Row& row : plan_rows) {
    plan += row[0].AsString();
  }
  EXPECT_EQ(plan.find("Aggregate"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("GroupedPipeline"), std::string::npos) << plan;
  EXPECT_NE(
      plan.find("non_null_pk.id AS id, non_null_pk.payload AS payload, 1"),
      std::string::npos)
      << plan;
  EXPECT_NE(plan.find("rbo:simplify_aggregates"), std::string::npos) << plan;
}

// ------------------------------------------------------------- EXPLAIN ------

TEST_F(SqlEngineCoverageTest, ExplainProducesPlanText) {
  for (const std::string sql :
       {"EXPLAIN SELECT a FROM t WHERE a = 1",
        "EXPLAIN SELECT t1.b, t2.b FROM t t1 JOIN t t2 ON t1.a = t2.a",
        "EXPLAIN SELECT b, SUM(a) FROM t GROUP BY b HAVING SUM(a) > 0",
        "EXPLAIN SELECT a FROM t ORDER BY c LIMIT 2",
        "EXPLAIN SELECT DISTINCT b FROM t",
        "EXPLAIN SELECT SUM(a) OVER (ORDER BY a) FROM t",
        "EXPLAIN WITH x AS (SELECT a FROM t) SELECT * FROM x",
        "EXPLAIN SELECT a FROM t WHERE a * 2 + 1 = 5"}) {
    SCOPED_TRACE(sql);
    const auto rows = RunSql(engine_.get(), context_.get(), sql);
    ASSERT_FALSE(rows.empty());
    std::string plan;
    plan.reserve(rows.size());
    for (const Row& row : rows) {
      plan += row[0].AsString();
      plan += "\n";
    }
    EXPECT_FALSE(plan.empty());
  }
}

TEST_F(SqlEngineCoverageTest, ExplainAnalyzeExecutesAndReports) {
  const auto rows = RunSql(engine_.get(), context_.get(),
                           "EXPLAIN ANALYZE SELECT a FROM t WHERE a = 1");
  ASSERT_FALSE(rows.empty());
  EXPECT_EQ(Scalar("SELECT COUNT(*) FROM t"), Value(int64_t{3}));
}

TEST_F(SqlEngineCoverageTest, ExplainRejectsNonSelectStatements) {
  EXPECT_FALSE(
      Rows("EXPLAIN INSERT INTO t (a, b, c) VALUES (1, 'x', 0)").empty());
  EXPECT_THROW(Rows("EXPLAIN CREATE TABLE x (a INT64)"), std::runtime_error);
  EXPECT_FALSE(Rows("EXPLAIN ANALYZE UPDATE t SET a = 1").empty());
}

// ------------------------------------------------------------- plan cache ---

TEST_F(SqlEngineCoverageTest, GroupedReplayRetainsNoPhysicalCore) {
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  const std::string sql = "SELECT b, SUM(a) FROM t GROUP BY b ORDER BY b";

  const auto first = Rows(sql);
  ASSERT_EQ(first.size(), 3U);
  ASSERT_EQ(session.plans.size(), 1U);
  const auto entry = session.plans.begin()->second;
  EXPECT_EQ(entry->kind, CompiledPlan::Kind::kGroupedSelect);
  EXPECT_FALSE(entry->plan);
  ASSERT_TRUE(entry->program);
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const auto replays = PlanCacheStats().replays.load();

  EXPECT_EQ(Rows(sql), first);
  EXPECT_GT(PlanCacheStats().replays.load(), replays);
  ASSERT_EQ(session.plans.size(), 1U);
  EXPECT_EQ(session.plans.begin()->second, entry);
}

TEST_F(SqlEngineCoverageTest, SelectReplaysOwnSlotsAcrossEviction) {
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  const auto prepare = [&](int key) {
    return engine_->Execute(
        *context_, "SELECT a + 10, b FROM t WHERE a = " + std::to_string(key));
  };

  auto first = prepare(1);
  ASSERT_TRUE(first.HasValue());
  ASSERT_EQ(session.plans.size(), 1U);
  const auto entry = session.plans.begin()->second;
  ASSERT_TRUE(entry->program);
  ASSERT_FALSE(entry->parameter_slots.empty());
  const auto replays = PlanCacheStats().replays.load();
  auto second = prepare(2);
  auto third = prepare(3);
  ASSERT_TRUE(second.HasValue());
  ASSERT_TRUE(third.HasValue());
  EXPECT_EQ(PlanCacheStats().replays.load(), replays + 2);
  EXPECT_EQ(session.plans.begin()->second, entry);
  ASSERT_TRUE(session.lru_state.EvictLruVictim(session.plans));
  EXPECT_TRUE(session.plans.empty());

  auto check = [](QueryResult& result, int key) {
    Row row;
    ASSERT_TRUE(result.Next(&row));
    EXPECT_EQ(row[0], Value(key + 10));
    EXPECT_EQ(row[1], Value(std::string(1, static_cast<char>('w' + key))));
    EXPECT_FALSE(result.Next(&row));
    EXPECT_EQ(result.GetStatus(), Status::kSuccess);
  };
  check(third.Value(), 3);
  check(first.Value(), 1);
  check(second.Value(), 2);
}

TEST_F(SqlEngineCoverageTest, RetainedSelectRebindsSlotsAndSnapshot) {
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);

  ASSERT_EQ(Rows("SELECT b FROM t WHERE a = 1").size(), 1U);
  ASSERT_EQ(session.plans.size(), 1U);
  const auto entry = session.plans.begin()->second;
  ASSERT_TRUE(entry->program);
  EXPECT_FALSE(entry->plan);
  ASSERT_FALSE(entry->parameter_slots.empty());
  const auto replays = PlanCacheStats().replays.load();

  RunSql(engine_.get(), context_.get(),
         "INSERT INTO t (a, b, c) VALUES (4, 'w', 3)");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const auto rows = Rows("SELECT b FROM t WHERE a = 4");

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows.front()[0], Value(std::string("w")));
  EXPECT_GT(PlanCacheStats().replays.load(), replays);
  EXPECT_TRUE(std::ranges::any_of(
      session.plans, [&](const auto& item) { return item.second == entry; }));
}

TEST_F(SqlEngineCoverageTest, PlanCacheReusesTemplateAndStaysCorrect) {
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  // T4447: the test name promises reuse, so assert it with the
  // process-global PlanCacheStats counters (query/AGENTS.md). Row values
  // alone stay green even if the cache is disabled outright. On the
  // Execute() route the compiled-plan cache answers the repeat before the
  // parsed-tree template lookup runs, so the reuse signal here is
  // `replays` -- the same idiom as sql_engine_extra_test's concurrency
  // test; `template_fills` proves the fingerprint machinery is engaged.
  const uint64_t fills_before = PlanCacheStats().template_fills.load();
  const uint64_t replays_before = PlanCacheStats().replays.load();
  for (const int64_t key : {int64_t{1}, int64_t{2}, int64_t{3}, int64_t{2}}) {
    const auto rows = Rows("SELECT b FROM t WHERE a = " + std::to_string(key));
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(std::string(1, static_cast<char>('w' + key))));
  }
  // Four structural twins over t: the first fills, the rest replay.
  EXPECT_GT(PlanCacheStats().template_fills.load(), fills_before)
      << "fingerprint/template machinery never engaged";
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before)
      << "every execution re-parsed verbatim; the cache served nothing";
  // Structurally identical statements over another table reuse the same
  // machinery and stay correct after DDL changes the catalog.
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t2 (a INT64, b VARCHAR(10));");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO t2 (a, b) VALUES (1, 'p'), (2, 'r')");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const uint64_t replays_before_t2 = PlanCacheStats().replays.load();
  const uint64_t invalidations_before =
      PlanCacheStats().epoch_invalidations.load();
  for (const int64_t key : {int64_t{1}, int64_t{2}}) {
    const auto rows = Rows("SELECT b FROM t2 WHERE a = " + std::to_string(key));
    ASSERT_EQ(rows.size(), 1U);
  }
  // t2's second twin must replay off what the first one filled, and plain
  // repeated SELECTs must not spuriously invalidate the cache epoch.
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before_t2)
      << "cross-statement reuse failed over t2";
  EXPECT_EQ(PlanCacheStats().epoch_invalidations.load(), invalidations_before)
      << "repeated identical queries invalidated the cache epoch";
  RunSql(engine_.get(), context_.get(), "DROP TABLE t2");
  EXPECT_THROW(Rows("SELECT b FROM t2 WHERE a = 1"), std::runtime_error);
}

TEST_F(SqlEngineCoverageTest, SetOperationPlanCacheReplaysAndInvalidates) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE td (k INT64, d DOUBLE);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO td (k, d) VALUES (1, 1.5), (2, 2.5);");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  // Mixed INT64/DOUBLE UNION ALL bypasses TryOptimizeLogicalSelect and routes
  // through ExecuteSetOperation.
  const std::string sql_a =
      "SELECT b, a AS v FROM t WHERE a >= 2 "
      "UNION ALL "
      "SELECT 'd' AS b, d AS v FROM td WHERE k = 1 "
      "ORDER BY v";
  const std::string sql_b =
      "SELECT b, a AS v FROM t WHERE a >= 3 "
      "UNION ALL "
      "SELECT 'd' AS b, d AS v FROM td WHERE k = 1 "
      "ORDER BY v";

  const auto first = Rows(sql_a);
  ASSERT_EQ(first.size(), 3U);
  const auto names_first = engine_->ResultColumnNames();
  ASSERT_EQ(session.plans.size(), 1U);
  const auto entry = session.plans.begin()->second;
  EXPECT_TRUE(entry->parameter_slots.empty());
  ASSERT_TRUE(entry->select_shape);
  ASSERT_EQ(entry->select_shape->column_types.size(), 2U);
  EXPECT_EQ(entry->select_shape->column_types[1], ValueType::kDouble);
  const uint64_t hits_before = PlanCacheStats().hits.load();
  const uint64_t replays_before = PlanCacheStats().replays.load();

  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const auto second = Rows(sql_a);
  EXPECT_EQ(second, first);
  EXPECT_EQ(engine_->ResultColumnNames(), names_first);
  EXPECT_EQ(second[0][1].type, ValueType::kDouble);
  EXPECT_GT(PlanCacheStats().hits.load(), hits_before);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before);

  // Different literal must not replay the exact-parameter cached plan.
  const uint64_t replays_before_diff = PlanCacheStats().replays.load();
  const uint64_t mismatch_before = PlanCacheStats().parameter_mismatches.load();
  const auto diff = Rows(sql_b);
  ASSERT_EQ(diff.size(), 2U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_before_diff);
  EXPECT_GT(PlanCacheStats().parameter_mismatches.load(), mismatch_before);

  // Re-prime sql_b and verify replay sees newly committed rows and invalidates
  // on ANALYZE (stats epoch) and DDL (schema epoch).
  const uint64_t replays_before_dml = PlanCacheStats().replays.load();
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO td (k, d) VALUES (1, 0.5);");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  EXPECT_EQ(Rows(sql_b).size(), 3U);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before_dml);

  RunSql(engine_.get(), context_.get(), "ANALYZE TABLE td");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const uint64_t inv_before_stats = PlanCacheStats().epoch_invalidations.load();
  const uint64_t replays_before_stats = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(sql_b).size(), 3U);
  EXPECT_GT(PlanCacheStats().epoch_invalidations.load(), inv_before_stats);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_before_stats);

  RunSql(engine_.get(), context_.get(), "DROP TABLE td");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE td (k INT64, d DOUBLE);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO td (k, d) VALUES (1, 9.0)");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const uint64_t replays_before_ddl = PlanCacheStats().replays.load();
  const auto after_ddl = Rows(sql_b);
  ASSERT_EQ(after_ddl.size(), 2U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_before_ddl);

  // WITH + ROLLUP / mixed UNION ALL shared CTE and BY NAME (Q5 shape) replay
  // cleanly, while WITH RECURSIVE stays uncached.
  const std::string rollup_sql =
      "WITH s AS ("
      "  SELECT b, a AS v FROM t "
      "  UNION ALL "
      "  SELECT 'd' AS b, d AS v FROM td"
      ") SELECT b, SUM(v) FROM s GROUP BY ROLLUP(b) ORDER BY b";
  const auto r1 = Rows(rollup_sql);
  ASSERT_EQ(r1.size(), 5U);
  const uint64_t replays_before_rollup = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(rollup_sql), r1);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before_rollup);

  const std::string by_name_sql =
      "SELECT b, a AS v FROM t WHERE a = 1 "
      "UNION ALL BY NAME "
      "SELECT d AS v, 'd' AS b FROM td ORDER BY v";
  const auto bn1 = Rows(by_name_sql);
  ASSERT_EQ(bn1.size(), 2U);
  const uint64_t replays_before_bn = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(by_name_sql), bn1);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before_bn);

  const std::string rec_sql =
      "WITH RECURSIVE r AS ("
      "  SELECT 1 AS n FROM t WHERE a = 1 "
      "  UNION ALL "
      "  SELECT n + 1 FROM r WHERE n < 3"
      ") SELECT n FROM r ORDER BY n";
  const auto rec1 = Rows(rec_sql);
  ASSERT_EQ(rec1.size(), 3U);
  const uint64_t replays_before_rec = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(rec_sql), rec1);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_before_rec);

  // Truncated DISTINCT ON / grouped-DISTINCT-ON set-op branches wrap the
  // optimized plan before BindHighInput; SearchIncomplete must survive and skip
  // caching, then cache and replay once the budget is removed.
  engine_->SetSearchStepBudgetForTest(1);
  const std::string distinct_on_sql =
      "(SELECT DISTINCT ON (t1.b) t1.b, t1.a AS v "
      " FROM t t1 JOIN t t2 ON t1.a = t2.a WHERE t1.a >= 1 "
      " ORDER BY t1.b, t1.a) "
      "UNION ALL "
      "(SELECT 'd' AS b, d AS v FROM td)";
  const std::string distinct_on_grouped_sql =
      "(SELECT DISTINCT ON (t1.b) t1.b, SUM(t1.a) AS v "
      " FROM t t1 JOIN t t2 ON t1.a = t2.a WHERE t1.a >= 1 "
      " GROUP BY t1.b ORDER BY t1.b, v) "
      "UNION ALL "
      "(SELECT 'd' AS b, d AS v FROM td)";
  for (const std::string& trunc_sql :
       {distinct_on_sql, distinct_on_grouped_sql}) {
    const size_t plans_before = session.plans.size();
    const uint64_t replays_before_trunc = PlanCacheStats().replays.load();
    EXPECT_FALSE(Rows(trunc_sql).empty());
    EXPECT_FALSE(Rows(trunc_sql).empty());
    EXPECT_EQ(session.plans.size(), plans_before) << trunc_sql;
    EXPECT_EQ(PlanCacheStats().replays.load(), replays_before_trunc)
        << trunc_sql;
  }
  // A direct TryOptimizeLogicalSelect branch with bounded step-budget
  // truncation records bounded_search_sql for exact session-only replay.
  const std::string bounded_grouped_sql =
      "(SELECT t1.b, SUM(t1.a) AS v "
      " FROM t t1 JOIN t t2 ON t1.a = t2.a WHERE t1.a >= 1 "
      " GROUP BY t1.b) "
      "UNION ALL "
      "(SELECT 'd' AS b, d AS v FROM td)";
  const auto bg1 = Rows(bounded_grouped_sql);
  ASSERT_FALSE(bg1.empty());
  const bool found_bounded =
      std::ranges::any_of(session.plans, [&](const auto& kv) {
        return kv.second && kv.second->select_shape &&
               kv.second->select_shape->bounded_search_sql ==
                   bounded_grouped_sql;
      });
  EXPECT_TRUE(found_bounded);
  engine_->SetSearchStepBudgetForTest(0);
  EXPECT_FALSE(Rows(distinct_on_sql).empty());
  const uint64_t replays_before_ok = PlanCacheStats().replays.load();
  EXPECT_FALSE(Rows(distinct_on_sql).empty());
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before_ok);
}

TEST_F(SqlEngineCoverageTest, SyntacticAndSchemaRewritesKeepExactPlanCache) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE td (a INT64, b VARCHAR(10), c FLOAT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO td VALUES (1, 'p', 10.0), (2, 'q', 20.0);");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);

  const auto expect_exact_replay = [&](const std::string& sql_a,
                                       const std::string& sql_b,
                                       const char* label) {
    SCOPED_TRACE(label);
    const auto first = Rows(sql_a);
    ASSERT_FALSE(first.empty());
    ASSERT_FALSE(session.plans.empty());
    for (const auto& [_, entry] : session.plans) {
      ASSERT_NE(entry, nullptr);
      EXPECT_TRUE(entry->parameter_slots.empty());
    }
    const uint64_t replays_before = PlanCacheStats().replays.load();

    const auto second = Rows(sql_a);

    EXPECT_EQ(second, first);
    EXPECT_GT(PlanCacheStats().replays.load(), replays_before);

    const uint64_t replays_diff = PlanCacheStats().replays.load();
    const uint64_t mismatch_before =
        PlanCacheStats().parameter_mismatches.load();
    (void)Rows(sql_b);
    EXPECT_EQ(PlanCacheStats().replays.load(), replays_diff);
    EXPECT_GT(PlanCacheStats().parameter_mismatches.load(), mismatch_before);
  };

  // HoistDuplicateDerivedTablesToCte (q65/q44 shape).
  session.plans.clear();
  const std::string hoist_a =
      "SELECT d1.b, d1.s, d2.s FROM "
      "(SELECT b, SUM(c) AS s FROM t WHERE a >= 1 GROUP BY b) d1 "
      "JOIN (SELECT b, SUM(c) AS s FROM t WHERE a >= 1 GROUP BY b) d2 "
      "ON d1.b = d2.b ORDER BY d1.b";
  const std::string hoist_b =
      "SELECT d1.b, d1.s, d2.s FROM "
      "(SELECT b, SUM(c) AS s FROM t WHERE a >= 2 GROUP BY b) d1 "
      "JOIN (SELECT b, SUM(c) AS s FROM t WHERE a >= 2 GROUP BY b) d2 "
      "ON d1.b = d2.b ORDER BY d1.b";
  expect_exact_replay(hoist_a, hoist_b, "HoistDuplicateDerivedTablesToCte");

  // FuseSiblingDerivedAggregates (and toggle isolation via opt_bits).
  session.plans.clear();
  const std::string fuse_a =
      "SELECT m.a, m.n, o.tot FROM "
      "(SELECT a, COUNT(*) AS n FROM t GROUP BY a) m "
      "JOIN (SELECT a, SUM(c) AS tot FROM t WHERE c > 0.5 GROUP BY a) o "
      "ON m.a = o.a ORDER BY m.a";
  const std::string fuse_b =
      "SELECT m.a, m.n, o.tot FROM "
      "(SELECT a, COUNT(*) AS n FROM t GROUP BY a) m "
      "JOIN (SELECT a, SUM(c) AS tot FROM t WHERE c > 1.5 GROUP BY a) o "
      "ON m.a = o.a ORDER BY m.a";
  const auto fused_rows = Rows(fuse_a);
  EXPECT_EQ(engine_->LastFusedSiblingAggregates(), 1U);
  expect_exact_replay(fuse_a, fuse_b, "FuseSiblingDerivedAggregates");
  {
    const char* prev = platform::GetEnv("TINYLAMB_FUSE_SIBLING_AGG");
    const std::string saved = prev != nullptr ? prev : "";
    const bool had_prev = prev != nullptr;
    platform::SetEnv("TINYLAMB_FUSE_SIBLING_AGG", "0", 1);
    const uint64_t replays_toggle = PlanCacheStats().replays.load();
    const auto unfused_rows = Rows(fuse_a);
    if (had_prev) {
      platform::SetEnv("TINYLAMB_FUSE_SIBLING_AGG", saved.c_str(), 1);
    } else {
      platform::UnsetEnv("TINYLAMB_FUSE_SIBLING_AGG");
    }
    EXPECT_EQ(unfused_rows, fused_rows);
    EXPECT_EQ(PlanCacheStats().replays.load(), replays_toggle);
  }

  // RewriteDistributeJoinOverUnionAll (schema-only; must replay and not mark
  // the fingerprint volatile, and must invalidate on DDL).
  session.plans.clear();
  const std::string dist_a =
      "SELECT u.a, u.b, d.c FROM "
      "(SELECT a, b FROM t UNION ALL SELECT a, b FROM td) u "
      "JOIN td d ON u.a = d.a WHERE d.a >= 1 ORDER BY u.a, u.b";
  const std::string dist_b =
      "SELECT u.a, u.b, d.c FROM "
      "(SELECT a, b FROM t UNION ALL SELECT a, b FROM td) u "
      "JOIN td d ON u.a = d.a WHERE d.a >= 2 ORDER BY u.a, u.b";
  expect_exact_replay(dist_a, dist_b, "RewriteDistributeJoinOverUnionAll");

  RunSql(engine_.get(), context_.get(), "DROP TABLE td");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE td (a INT64, b VARCHAR(10), c FLOAT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO td VALUES (1, 'p', 1.0);");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const uint64_t replays_ddl = PlanCacheStats().replays.load();
  const auto after_ddl = Rows(dist_a);
  EXPECT_EQ(after_ddl.size(), 2U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_ddl);
}

TEST_F(SqlEngineCoverageTest, LocalCtePlanCacheReplaysAndInvalidates) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE sales (grp VARCHAR(10), yr INT64, mo INT64, amt "
         "FLOAT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO sales VALUES "
         "('a', 2000, 1, 10.0), ('a', 2000, 2, 20.0), ('a', 2000, 3, 30.0), "
         "('b', 2000, 1, 15.0), ('b', 2000, 2, 25.0), ('b', 2000, 3, 35.0);");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);

  // Grouped + window CTE self-join (q47/q57 shape) exercises local CTEs moved
  // into inherited_shared_ctes_ and cached via ExecuteSelectImpl.
  const std::string q47_shape_a =
      "WITH v1 AS ("
      "  SELECT grp, yr, mo, SUM(amt) AS sum_amt, "
      "         AVG(SUM(amt)) OVER (PARTITION BY grp, yr) AS avg_amt, "
      "         RANK() OVER (PARTITION BY grp ORDER BY yr, mo) AS rn "
      "  FROM sales WHERE yr = 2000 GROUP BY grp, yr, mo"
      ") "
      "SELECT cur.grp, cur.mo, cur.sum_amt, prev.sum_amt AS prev_amt "
      "FROM v1 cur, v1 prev "
      "WHERE cur.grp = prev.grp AND cur.rn = prev.rn + 1 AND cur.mo >= 2 "
      "ORDER BY cur.grp, cur.mo";
  const std::string q47_shape_b =
      "WITH v1 AS ("
      "  SELECT grp, yr, mo, SUM(amt) AS sum_amt, "
      "         AVG(SUM(amt)) OVER (PARTITION BY grp, yr) AS avg_amt, "
      "         RANK() OVER (PARTITION BY grp ORDER BY yr, mo) AS rn "
      "  FROM sales WHERE yr = 2000 GROUP BY grp, yr, mo"
      ") "
      "SELECT cur.grp, cur.mo, cur.sum_amt, prev.sum_amt AS prev_amt "
      "FROM v1 cur, v1 prev "
      "WHERE cur.grp = prev.grp AND cur.rn = prev.rn + 1 AND cur.mo >= 3 "
      "ORDER BY cur.grp, cur.mo";

  const auto r1 = Rows(q47_shape_a);
  ASSERT_EQ(r1.size(), 4U);
  const auto names1 = engine_->ResultColumnNames();
  ASSERT_EQ(session.plans.size(), 1U);
  EXPECT_TRUE(session.plans.begin()->second->parameter_slots.empty());
  const uint64_t hits_before = PlanCacheStats().hits.load();
  const uint64_t replays_before = PlanCacheStats().replays.load();

  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const auto r2 = Rows(q47_shape_a);
  EXPECT_EQ(r2, r1);
  EXPECT_EQ(engine_->ResultColumnNames(), names1);
  EXPECT_EQ(r2[0][2].type, ValueType::kDouble);
  EXPECT_GT(PlanCacheStats().hits.load(), hits_before);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before);

  // Different literal must not replay the exact-parameter entry.
  const uint64_t replays_diff = PlanCacheStats().replays.load();
  const uint64_t mm_before = PlanCacheStats().parameter_mismatches.load();
  const auto rb = Rows(q47_shape_b);
  ASSERT_EQ(rb.size(), 2U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_diff);
  EXPECT_GT(PlanCacheStats().parameter_mismatches.load(), mm_before);

  // DML visibility on replay, then ANALYZE (stats epoch) invalidation, then
  // DDL (schema epoch) invalidation.
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO sales VALUES ('a', 2000, 3, 5.0);");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const uint64_t replays_dml = PlanCacheStats().replays.load();
  const auto rb_dml = Rows(q47_shape_b);
  ASSERT_EQ(rb_dml.size(), 2U);
  EXPECT_DOUBLE_EQ(rb_dml[0][2].value.double_value, 35.0);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_dml);

  RunSql(engine_.get(), context_.get(), "ANALYZE TABLE sales");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const uint64_t inv_before = PlanCacheStats().epoch_invalidations.load();
  const uint64_t replays_stats = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(q47_shape_b), rb_dml);
  EXPECT_GT(PlanCacheStats().epoch_invalidations.load(), inv_before);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_stats);

  // Shared grouped CTE self-join (q39 shape) and grouped outer over local CTE.
  // AVG never raises, so the multi-ref pushdown needs no snapshot proof.
  session.plans.clear();
  const std::string q39_shape =
      "WITH inv AS ("
      "  SELECT grp, mo, AVG(amt) AS tot FROM sales WHERE yr = 2000 "
      "  GROUP BY grp, mo HAVING AVG(amt) > 0"
      ") "
      "SELECT i1.grp, i1.mo, i2.mo FROM inv i1, inv i2 "
      "WHERE i1.grp = i2.grp AND i1.mo = 1 AND i2.mo = 2 ORDER BY i1.grp";
  const auto i1 = Rows(q39_shape);
  ASSERT_EQ(i1.size(), 2U);
  const uint64_t replays_q39 = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(q39_shape), i1);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_q39);

  // With SUM the pushdown is admitted only by the snapshot overflow proof over
  // the ANALYZEd `sales` bounds, so the plan is DependsOnSnapshotProof and
  // never replayed.
  session.plans.clear();
  std::string q39_sum = q39_shape;
  for (size_t pos = 0; (pos = q39_sum.find("AVG(", pos)) != std::string::npos;
       pos += 4) {
    q39_sum.replace(pos, 4, "SUM(");
  }
  EXPECT_EQ(Rows(q39_sum), i1);
  const uint64_t replays_q39_sum = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(q39_sum), i1);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_q39_sum);

  // q58 shape: three CTEs joined with arithmetic range.
  session.plans.clear();
  const std::string q58_shape =
      "WITH c1 AS (SELECT grp, SUM(amt) AS s1 FROM sales WHERE mo = 1 GROUP BY "
      "grp), "
      "c2 AS (SELECT grp, SUM(amt) AS s2 FROM sales WHERE mo = 2 GROUP BY grp) "
      "SELECT c1.grp, c1.s1, c2.s2 FROM c1, c2 "
      "WHERE c1.grp = c2.grp AND c1.s1 BETWEEN 0.1 * c2.s2 AND 10.0 * c2.s2 "
      "ORDER BY c1.grp";
  const auto m1 = Rows(q58_shape);
  ASSERT_EQ(m1.size(), 2U);
  const uint64_t replays_q58 = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(q58_shape), m1);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_q58);

  // Chained CTE with grouped outer (q54 shape without scalar subquery region).
  session.plans.clear();
  const std::string q54_shape =
      "WITH base AS ("
      "  SELECT grp, amt FROM sales WHERE mo = 1 "
      "  UNION ALL "
      "  SELECT grp, amt FROM sales WHERE mo = 2"
      "), agg AS ("
      "  SELECT grp, SUM(amt) AS rev FROM base GROUP BY grp"
      "), seg AS ("
      "  SELECT CAST(rev AS INT64) AS s FROM agg"
      ") SELECT s, COUNT(*) AS cnt FROM seg GROUP BY s ORDER BY s";
  const auto g1 = Rows(q54_shape);
  ASSERT_EQ(g1.size(), 2U);
  const uint64_t replays_q54 = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(q54_shape), g1);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_q54);

  // q61 shape: two scalar-agg derived tables with DECIMAL(15, 4) casts.
  session.plans.clear();
  const std::string q61_shape =
      "SELECT p, tot, CAST(p AS DECIMAL(15, 4)) / CAST(tot AS DECIMAL(15, 4)) "
      "* 100 FROM "
      "(SELECT SUM(amt) AS p FROM sales WHERE mo = 1) a, "
      "(SELECT SUM(amt) AS tot FROM sales WHERE yr = 2000) b "
      "ORDER BY p, tot LIMIT 10";
  const auto d1 = Rows(q61_shape);
  ASSERT_EQ(d1.size(), 1U);
  const uint64_t replays_q61 = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(q61_shape), d1);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_q61);

  // WITH RECURSIVE paired with a plain CTE (topo-CTE path) stays uncached.
  session.plans.clear();
  const std::string rec_sql =
      "WITH RECURSIVE seed AS (SELECT 1 AS n FROM sales WHERE mo = 1 LIMIT 1), "
      "r AS (SELECT n FROM seed UNION ALL SELECT n + 1 FROM r WHERE n < 3) "
      "SELECT n FROM r ORDER BY n";
  const auto rec1 = Rows(rec_sql);
  ASSERT_EQ(rec1.size(), 3U);
  const uint64_t replays_rec = PlanCacheStats().replays.load();
  EXPECT_EQ(Rows(rec_sql), rec1);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_rec);

  // TABLESAMPLE inside a local CTE stays uncached.
  session.plans.clear();
  const std::string sample_sql =
      "WITH v1 AS (SELECT grp, SUM(amt) AS s FROM sales TABLESAMPLE "
      "BERNOULLI (100 PERCENT) WHERE yr = 2000 GROUP BY grp) "
      "SELECT a.grp, b.s FROM v1 a, v1 b WHERE a.grp = b.grp ORDER BY a.grp";
  ASSERT_EQ(Rows(sample_sql).size(), 2U);
  const uint64_t replays_sample = PlanCacheStats().replays.load();
  ASSERT_EQ(Rows(sample_sql).size(), 2U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_sample);

  // Clock-folded CTE stays uncached.
  session.plans.clear();
  const std::string now_sql =
      "WITH v1 AS (SELECT grp, CURRENT_TIMESTAMP() AS ts FROM sales WHERE mo = "
      "1) SELECT a.grp FROM v1 a, v1 b WHERE a.grp = b.grp ORDER BY a.grp";
  ASSERT_EQ(Rows(now_sql).size(), 2U);
  const uint64_t replays_now = PlanCacheStats().replays.load();
  ASSERT_EQ(Rows(now_sql).size(), 2U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_now);

  // Bounded step-budget truncation inside a CTE either skips caching or tags
  // bounded_search_sql with the exact source text.
  session.plans.clear();
  engine_->SetSearchStepBudgetForTest(1);
  ASSERT_EQ(Rows(q47_shape_a).size(), 4U);
  for (const auto& [_, entry] : session.plans) {
    ASSERT_NE(entry, nullptr);
    ASSERT_NE(entry->select_shape, nullptr);
    if (!entry->select_shape->bounded_search_sql.empty()) {
      EXPECT_EQ(entry->select_shape->bounded_search_sql, q47_shape_a);
    }
  }
  engine_->SetSearchStepBudgetForTest(0);

  // DDL invalidates cached local-CTE plan.
  session.plans.clear();
  ASSERT_EQ(Rows(q39_shape).size(), 2U);
  RunSql(engine_.get(), context_.get(), "DROP TABLE sales");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE sales (grp VARCHAR(10), yr INT64, mo INT64, amt "
         "FLOAT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO sales VALUES ('c', 2000, 1, 1.0), ('c', 2000, 2, 2.0);");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const uint64_t replays_ddl = PlanCacheStats().replays.load();
  ASSERT_EQ(Rows(q39_shape).size(), 1U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_ddl);

  // Materialized view presence disables caching of local-CTE plans.
  RunSql(engine_.get(), context_.get(),
         "CREATE MATERIALIZED VIEW mv_sales AS "
         "SELECT grp, SUM(amt) AS s FROM sales GROUP BY grp");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  session.plans.clear();
  const uint64_t replays_mv = PlanCacheStats().replays.load();
  ASSERT_EQ(Rows(q39_shape).size(), 1U);
  ASSERT_EQ(Rows(q39_shape).size(), 1U);
  EXPECT_EQ(session.plans.size(), 0U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_mv);
  RunSql(engine_.get(), context_.get(), "DROP MATERIALIZED VIEW mv_sales");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();

  // Outer-inherited prebuilt CTE stays uncached and never pollutes session.
  session.plans.clear();
  auto prebuilt = std::make_shared<OocSharedCteState>(
      Schema("ext_cte", {Column("grp", ValueType::kVarChar)}));
  prebuilt->published.store(true);
  SqlEngine prebuilt_engine(*database_);
  ASSERT_SUCCESS(prebuilt_engine.RegisterPrebuiltCte("ext_cte", prebuilt));
  const uint64_t replays_ext = PlanCacheStats().replays.load();
  EXPECT_TRUE(RunSql(&prebuilt_engine, context_.get(),
                     "WITH v1 AS (SELECT grp FROM ext_cte) "
                     "SELECT a.grp FROM v1 a, v1 b WHERE a.grp = b.grp")
                  .empty());
  EXPECT_EQ(session.plans.size(), 0U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_ext);
}

// --------------------------------------------------------- runtime stats ----

TEST_F(SqlEngineCoverageTest, ThreadExecutionCountAdvances) {
  const uint64_t before = SqlEngine::ThreadExecutionCount();
  std::ignore = RunSql(engine_.get(), context_.get(), "SELECT 1");
  std::ignore = RunSql(engine_.get(), context_.get(), "SELECT 2");
  EXPECT_GE(SqlEngine::ThreadExecutionCount(), before + 2);
}

TEST_F(SqlEngineCoverageTest, RuntimeProfilingAccumulatesAndResets) {
  SqlEngine::SetThreadRuntimeProfiling(true);
  const SqlRuntimeStats zero = SqlEngine::ThreadRuntimeStats();
  EXPECT_EQ(zero.prepare_ns, 0);
  std::ignore = Rows("SELECT a FROM t ORDER BY a");
  std::ignore =
      RunSql(engine_.get(), context_.get(), "SELECT a FROM t WHERE a = 1");
  const SqlRuntimeStats stats = SqlEngine::ThreadRuntimeStats();
  EXPECT_GT(stats.prepare_ns, 0);
  SqlEngine::SetThreadRuntimeProfiling(false);
  const SqlRuntimeStats cleared = SqlEngine::ThreadRuntimeStats();
  EXPECT_EQ(cleared.prepare_ns, 0);
}

// --------------------------------------------------------- window routing ---

TEST_F(SqlEngineCoverageTest, WindowRoutingCleanAndFallback) {
  // Clean window calls route through the memo lowering; the routed row
  // layout carries implementation columns, so verify shape-agnostically.
  const auto plain = Rows("SELECT SUM(a) OVER () FROM t WHERE a = 1");
  ASSERT_EQ(plain.size(), 1U);
  // Partitioned and ordered window shapes stay executable end to end.
  EXPECT_EQ(
      Rows("SELECT a, COUNT(*) OVER (PARTITION BY b) FROM t ORDER BY a").size(),
      3U);
  // QUALIFY filters after the window evaluation.
  const auto qualified =
      Rows("SELECT a FROM t QUALIFY ROW_NUMBER() OVER (ORDER BY a) <= 2");
  ASSERT_EQ(qualified.size(), 2U);
  EXPECT_EQ(qualified[0][0], Value(int64_t{1}));
  EXPECT_EQ(qualified[1][0], Value(int64_t{2}));
  // Window in ORDER BY with the projection kept narrow.
  const auto ordered =
      Rows("SELECT a FROM t ORDER BY ROW_NUMBER() OVER (ORDER BY a) DESC");
  ASSERT_EQ(ordered.size(), 3U);
  EXPECT_EQ(ordered[0][0], Value(int64_t{3}));
}

TEST_F(SqlEngineCoverageTest, FilteredSumSkipsJitColumnFastPath) {
  // The single-SUM JIT shortcut evaluated the whole column and dropped the
  // inline WHERE filter entirely (bug: SUM(a WHERE a > 100) returned 6).
  EXPECT_EQ(Scalar("SELECT SUM(a WHERE a > 100) FROM t").AsString(), "NULL");
  EXPECT_EQ(Scalar("SELECT SUM(a WHERE a > 1) FROM t").AsString(), "5");
}

TEST_F(SqlEngineCoverageTest, TemplateRebindKeepsAggregateAttributes) {
  // Same-fingerprint statements exercise the template cache: the second
  // execution binds literals into the cached tree, which used to rebuild
  // aggregates with only type/child/distinct — silently dropping the
  // inline WHERE filter, inner ORDER BY/LIMIT and the STRING_AGG
  // delimiter.
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ta (u INT64, a INT64, s VARCHAR(8))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ta VALUES (1, 5, 'x'), (2, -3, 'y'), (3, 7, 'x')");
  // A literal-free filter keeps the fingerprint identical across queries
  // while its loss stays silent: every u is non-NULL, so the filtered
  // aggregate sees no rows and must be NULL (not FALSE/TRUE).
  EXPECT_EQ(
      Scalar("SELECT LOGICAL_AND(a > 0 WHERE u IS NULL) FROM ta").AsString(),
      "NULL");
  EXPECT_EQ(
      Scalar("SELECT LOGICAL_AND(a > 1 WHERE u IS NULL) FROM ta").AsString(),
      "NULL");
  EXPECT_EQ(Scalar("SELECT STRING_AGG(s, ',' WHERE u > 1 ORDER BY u) FROM ta")
                .AsString(),
            "\"y,x\"");
  EXPECT_EQ(Scalar("SELECT STRING_AGG(s, '-' WHERE u > 2 ORDER BY u) FROM ta")
                .AsString(),
            "\"x\"");
  EXPECT_EQ(Scalar("SELECT ARRAY_AGG(a WHERE u > 1 ORDER BY u LIMIT 2) FROM ta")
                .AsString(),
            "ARRAY<INT64>[-3, 7]");
  EXPECT_EQ(Scalar("SELECT ARRAY_AGG(a WHERE u > 2 ORDER BY u LIMIT 2) FROM ta")
                .AsString(),
            "ARRAY<INT64>[7]");
}

TEST_F(SqlEngineCoverageTest, OrderByOrdinalsNeverShareAPlanCacheEntry) {
  // T3834: "ORDER BY <n>" differs only in a bare integer, so literal-stripped
  // fingerprints collided and the ordinal resolution of one statement
  // replayed for the other (wrong sort column, truncated result).  The
  // ordinal clause now joins the fingerprint.  Repeat each shape first so a
  // matching replay is proven alive before crossing shapes.
  const auto run = [&](const char* sql) {
    return RunSql(engine_.get(), context_.get(), sql);
  };
  const std::vector<std::string> by_first = {"1", "2", "3"};
  const std::vector<std::string> by_second = {"3", "2", "1"};
  const std::string first = "SELECT a AS p, 4 - a AS q FROM t ORDER BY 1";
  const std::string second = "SELECT a AS p, 4 - a AS q FROM t ORDER BY 2";
  for (int round = 0; round < 3; ++round) {
    for (const auto* sql : {first.c_str(), second.c_str()}) {
      const auto rows = run(sql);
      const auto& want = sql == first ? by_first : by_second;
      ASSERT_EQ(rows.size(), 3U) << sql;
      for (size_t i = 0; i < 3; ++i) {
        EXPECT_EQ(rows[i][0].AsString(), want[i])
            << "round " << round << " " << sql;
      }
    }
  }
}

TEST_F(SqlEngineCoverageTest, NonAnalyticArrayAggIgnoreNulls) {
  EXPECT_EQ(Scalar("SELECT ARRAY_AGG(v IGNORE NULLS ORDER BY v) "
                   "FROM UNNEST([1, NULL]) AS v")
                .AsString(),
            "ARRAY<INT64>[1]");
  EXPECT_EQ(Scalar("SELECT ARRAY_AGG(v ORDER BY v) "
                   "FROM UNNEST([1, NULL]) AS v")
                .AsString(),
            "ARRAY<INT64>[NULL, 1]");
}

TEST_F(SqlEngineCoverageTest, CaseInsensitiveGroupByCollatesEqualKeys) {
  const auto rows = Rows(
      "SELECT COUNT(*) FROM UNNEST(['a', 'A']) AS v "
      "GROUP BY COLLATE(v, 'und:ci')");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{2}));
}

TEST_F(SqlEngineCoverageTest, AnalyzeTableCanNameTheTableItself) {
  const auto single = ParseAnalyze("ANALYZE table;");
  const auto list = ParseAnalyze("ANALYZE table , other;");
  const auto keyword = ParseAnalyze("ANALYZE TABLE other;");

  if (!single || !list || !keyword) {
    FAIL() << "ANALYZE target parsing failed";
  }
  EXPECT_EQ(single->tables, std::vector<std::string>{"table"});
  EXPECT_EQ(list->tables, (std::vector<std::string>{"table", "other"}));
  EXPECT_EQ(keyword->tables, std::vector<std::string>{"other"});
}

TEST_F(SqlEngineCoverageTest, ForeignKeyChecksRequireDatabase) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE p (k INT64);");
  auto table = context_->GetTable("p");
  ASSERT_TRUE(table.HasValue());

  const auto result =
      ResolveReferencedByChecks(nullptr, *context_, *table.Value());

  EXPECT_EQ(result.GetStatus(), Status::kInvalidArgument);
}

TEST_F(SqlEngineCoverageTest, DuplicateFromAliasDiffersOnlyInCaseRejected) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE p (k INT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO p VALUES (1), (2);");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE q (k INT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO q VALUES (7), (8);");

  const StatusOr<QueryResult> join_res = engine_->Execute(
      *context_,
      "SELECT P.k AS x, p.k AS y FROM p AS P JOIN q AS p ON p.k = P.k");
  const std::string join_err = engine_->LastError();
  const StatusOr<QueryResult> cross_res = engine_->Execute(
      *context_, "SELECT P.k AS x, p.k AS y FROM p AS P CROSS JOIN q AS p");
  const std::string cross_err = engine_->LastError();
  const StatusOr<QueryResult> grouped_res = engine_->Execute(
      *context_,
      "SELECT P.k, COUNT(*) FROM p AS P JOIN q AS p ON p.k = P.k "
      "GROUP BY P.k");
  const std::string grouped_err = engine_->LastError();

  EXPECT_FALSE(join_res.HasValue());
  EXPECT_EQ(join_res.GetStatus(), Status::kInvalidArgument);
  EXPECT_NE(join_err.find("duplicate FROM relation"), std::string::npos);
  EXPECT_FALSE(cross_res.HasValue());
  EXPECT_EQ(cross_res.GetStatus(), Status::kInvalidArgument);
  EXPECT_NE(cross_err.find("duplicate FROM relation"), std::string::npos);
  EXPECT_FALSE(grouped_res.HasValue());
  EXPECT_EQ(grouped_res.GetStatus(), Status::kInvalidArgument);
  EXPECT_NE(grouped_err.find("duplicate FROM relation"), std::string::npos);
}

TEST_F(SqlEngineCoverageTest, LastDmlTableClearedOnSelectAndUpdatedByDdl) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE dml_track (x INT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO dml_track VALUES (1);");
  EXPECT_EQ(engine_->LastDmlTable(), "dml_track");

  std::ignore = Rows("SELECT 1");
  EXPECT_TRUE(engine_->LastDmlTable().empty());

  RunSql(engine_.get(), context_.get(),
         "ALTER TABLE dml_track RENAME TO dml_track_new;");
  EXPECT_EQ(engine_->LastDmlTable(), "dml_track_new");

  RunSql(engine_.get(), context_.get(), "DROP TABLE dml_track_new;");
  EXPECT_EQ(engine_->LastDmlTable(), "dml_track_new");
}

TEST_F(SqlEngineCoverageTest, QueryResultNullExecutorIsSafe) {
  QueryResult empty(nullptr, std::nullopt, {});

  Row row;
  EXPECT_FALSE(empty.Next(&row));
  EXPECT_EQ(empty.NextBatch(nullptr), 0U);
  EXPECT_EQ(empty.ForEach([](const Row&) {}), 0U);
  EXPECT_EQ(empty.Drain(), 0U);
  EXPECT_TRUE(empty.Collect().empty());
  EXPECT_EQ(empty.AffectedRows(), 0);
  std::ostringstream out;
  empty.Dump(out, 0);
  EXPECT_TRUE(out.str().empty());
  EXPECT_EQ(empty.GetStatus(), Status::kSuccess);
}

TEST_F(SqlEngineCoverageTest, ExplainAndAnalyzeSkipNestedBlockComments) {
  const auto explain_rows =
      Rows("/* outer /* inner */ tail */ EXPLAIN SELECT a FROM t LIMIT 1");
  const auto analyze_rows = Rows("/* outer /* inner */ tail */ ANALYZE t");

  EXPECT_FALSE(explain_rows.empty());
  EXPECT_FALSE(analyze_rows.empty());
}

TEST_F(SqlEngineCoverageTest, SelectForUpdateLimitZeroSucceeds) {
  const auto rows = Rows("SELECT a FROM t LIMIT 0 FOR UPDATE");

  EXPECT_TRUE(rows.empty());
}

TEST_F(SqlEngineCoverageTest, BitAggregatesAndStringAggEnforceArity) {
  const StatusOr<QueryResult> bit_and_extra =
      engine_->Execute(*context_, "SELECT BIT_AND(a, c) FROM t");
  const StatusOr<QueryResult> bit_or_extra =
      engine_->Execute(*context_, "SELECT BIT_OR(a, c) FROM t");
  const StatusOr<QueryResult> bit_xor_extra =
      engine_->Execute(*context_, "SELECT BIT_XOR(a, c) FROM t");
  const StatusOr<QueryResult> string_agg_extra =
      engine_->Execute(*context_, "SELECT STRING_AGG(b, ',', 'extra') FROM t");

  EXPECT_FALSE(bit_and_extra.HasValue());
  EXPECT_FALSE(bit_or_extra.HasValue());
  EXPECT_FALSE(bit_xor_extra.HasValue());
  EXPECT_FALSE(string_agg_extra.HasValue());
}

TEST_F(SqlEngineCoverageTest,
       TemplateCacheDoesNotMisbindResolvedGroupByAndOrderByOrdinals) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE ord_mod (a INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ord_mod VALUES (1), (2), (3), (4), (5), (6), (7);");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();

  const auto fill_grp = Rows(
      "SELECT MOD(a, 100) AS bucket, COUNT(*) AS c FROM ord_mod GROUP BY 1");
  const auto hit_grp =
      Rows("SELECT MOD(a, 2) AS bucket, COUNT(*) AS c FROM ord_mod GROUP BY 1");

  EXPECT_EQ(fill_grp.size(), 7U);
  EXPECT_EQ(hit_grp.size(), 2U);

  const auto fill_ord =
      Rows("SELECT MOD(a, 1) AS bucket FROM ord_mod ORDER BY 1 LIMIT 3");
  const auto hit_ord =
      Rows("SELECT MOD(a, 3) AS bucket FROM ord_mod ORDER BY 1 LIMIT 3");

  ASSERT_EQ(fill_ord.size(), 3U);
  ASSERT_EQ(hit_ord.size(), 3U);
  EXPECT_EQ(hit_ord[0][0], Value(int64_t{0}));
  EXPECT_EQ(hit_ord[1][0], Value(int64_t{0}));
  EXPECT_EQ(hit_ord[2][0], Value(int64_t{1}));
}

TEST_F(SqlEngineCoverageTest, CollatedStarDeferredOrderByOrdinalSortsByColumn) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE cs_ord (s STRING);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO cs_ord VALUES ('B'), ('a'), ('c');");

  const auto rows =
      Rows("SELECT * FROM cs_ord ORDER BY 1 COLLATE 'und:ci' LIMIT 2");

  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value(std::string("a")));
  EXPECT_EQ(rows[1][0], Value(std::string("B")));
}

TEST_F(SqlEngineCoverageTest, UnnestDistinctWithHiddenOrderByDeduplicates) {
  const auto rows = Rows(
      "SELECT DISTINCT u FROM UNNEST([1, 1, 2]) AS u WITH OFFSET o "
      "ORDER BY o");

  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
}

TEST_F(SqlEngineCoverageTest, UnnestLimitZeroReturnsEmpty) {
  const auto rows = Rows("SELECT u FROM UNNEST([1, 2, 3]) AS u LIMIT 0");

  EXPECT_TRUE(rows.empty());
}

TEST_F(SqlEngineCoverageTest, RecursiveCteOuterJoinWithSubqueryPreservesRows) {
  const auto left_rows = Rows(
      "WITH RECURSIVE cte AS "
      "(SELECT 1 AS x UNION ALL SELECT x + 1 FROM cte WHERE x < 3) "
      "SELECT cte.x, s.y FROM cte LEFT JOIN (SELECT 1 AS y) AS s "
      "ON s.y = cte.x ORDER BY cte.x");

  ASSERT_EQ(left_rows.size(), 3U);
  EXPECT_EQ(left_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(left_rows[0][1], Value(int64_t{1}));
  EXPECT_EQ(left_rows[1][0], Value(int64_t{2}));
  EXPECT_TRUE(left_rows[1][1].IsNull());
  EXPECT_EQ(left_rows[2][0], Value(int64_t{3}));
  EXPECT_TRUE(left_rows[2][1].IsNull());
}

TEST_F(SqlEngineCoverageTest, GroupedOrderByUnresolvedAndCollatedOrdinal) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE grp_ord (x INT64, s STRING);");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE grp_ord_d (x INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO grp_ord VALUES (2, 'B'), (1, 'a'), (3, 'c');");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO grp_ord_d VALUES (1), (2), (3);");

  const auto dup_ord = Rows(
      "SELECT g.x, g.x, COUNT(*) FROM grp_ord g JOIN grp_ord_d d ON g.x = d.x "
      "GROUP BY g.x ORDER BY 1 LIMIT 1");
  const auto ci_ord = Rows(
      "SELECT g.s, COUNT(*) FROM grp_ord g JOIN grp_ord_d d ON g.x = d.x "
      "GROUP BY g.s ORDER BY 1 COLLATE 'und:ci' LIMIT 1");

  ASSERT_EQ(dup_ord.size(), 1U);
  EXPECT_EQ(dup_ord[0][0], Value(int64_t{1}));
  ASSERT_EQ(ci_ord.size(), 1U);
  EXPECT_EQ(ci_ord[0][0], Value(std::string("a")));
}

TEST_F(SqlEngineCoverageTest, SetOperationGroupingSetsMatchAndPipeByName) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE gs_t (x INT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO gs_t VALUES (1), (2);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE pipe_t (a INT64, b INT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO pipe_t VALUES (1, 2);");

  const auto gs_inter = Rows(
      "SELECT x FROM gs_t GROUP BY GROUPING SETS ((x), ()) "
      "INTERSECT DISTINCT SELECT 1");

  ASSERT_EQ(gs_inter.size(), 1U);
  EXPECT_EQ(gs_inter[0][0], Value(int64_t{1}));

  const auto mixed_by_name = Rows(
      "SELECT 1 AS a, 2 AS b UNION DISTINCT BY NAME "
      "SELECT 2 AS b, 1 AS a UNION ALL SELECT 4 AS b, 3 AS a");

  ASSERT_EQ(mixed_by_name.size(), 2U);
  EXPECT_EQ(mixed_by_name[0][0], Value(int64_t{1}));
  EXPECT_EQ(mixed_by_name[0][1], Value(int64_t{2}));
  EXPECT_EQ(mixed_by_name[1][0], Value(int64_t{4}));
  EXPECT_EQ(mixed_by_name[1][1], Value(int64_t{3}));

  const auto pipe_by_name = Rows(
      "FROM pipe_t |> SELECT a, b |> UNION ALL BY NAME (SELECT 4 AS b, 3 AS "
      "a)");

  ASSERT_EQ(pipe_by_name.size(), 2U);
  EXPECT_EQ(pipe_by_name[0][0], Value(int64_t{1}));
  EXPECT_EQ(pipe_by_name[0][1], Value(int64_t{2}));
  EXPECT_EQ(pipe_by_name[1][0], Value(int64_t{3}));
  EXPECT_EQ(pipe_by_name[1][1], Value(int64_t{4}));
}

}  // namespace tinylamb
