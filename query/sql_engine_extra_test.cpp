/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Engine-path sweep (query/sql_engine.cpp): UNNEST selects, CTE narrowing
// vs materialization, LATERAL decorrelation, narrow-integer insert checks,
// statement-template reuse through the plan cache, and Prepare/Execute
// error surfaces.

#include <gtest/gtest.h>

#include <atomic>
#include <cmath>
#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/query_expression.hpp"
#include "expression/statement.hpp"
#include "plan/cascades.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/scoped_db_fuzzer_util.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_engine_internal.hpp"
#include "query/sql_template.hpp"
#include "table/table.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

size_t ActiveTempTableUndoHookCountForTest();

namespace {

std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  StatusOr<Executor> prepared = engine->Prepare(*ctx, sql);
  if (!prepared.HasValue()) {
    if (engine->LastError().empty()) {
      prepared = engine->Prepare(*ctx, sql);
    }
    if (!prepared.HasValue()) {
      std::string msg = engine->LastError();
      if (msg.empty()) {
        msg = prepared.GetStatus().GetMessage();
      }
      throw std::runtime_error(sql + " => " + msg);
    }
  }
  std::vector<Row> rows;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(row);
    row = Row();
  }
  const Status st = prepared.Value()->GetStatus();
  if (st != Status::kSuccess) {
    throw std::runtime_error(sql + " => " + st.GetMessage());
  }
  return rows;
}

}  // namespace

class SqlEngineExtraTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    path_ = "sql_engine_extra_test-" + RandomString();
    database_ = Database::Create(path_).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE t(k INT64, s STRING(MAX), f FLOAT64)");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO t (k, s, f) VALUES (1, 'a', 1.5), (2, 'b', 2.5), "
           "(3, 'a', 3.5)");
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }
  void ExpectQuery(const std::string& sql, const std::vector<Row>& expected) {
    SCOPED_TRACE(sql);
    const auto rows = RunSql(engine_.get(), context_.get(), sql);
    ASSERT_EQ(rows.size(), expected.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      EXPECT_EQ(rows[i], expected[i]);
    }
  }
  void ExpectScalar(const std::string& sql, Value expected) {
    SCOPED_TRACE(sql);
    ExpectQuery(sql, {Row({std::move(expected)})});
  }
  void ExpectError(const std::string& sql) {
    SCOPED_TRACE(sql);
    EXPECT_FALSE(engine_->Execute(*context_, sql).HasValue());
  }
  // Some statement shapes only go through the Execute wrapper.
  void ExpectQueryExecute(const std::string& sql,
                          const std::vector<Row>& expected) {
    SCOPED_TRACE(sql);
    std::vector<Row> rows;
    StatusOr<QueryResult> result = engine_->Execute(*context_, sql);
    ASSERT_TRUE(result.HasValue());
    result.MoveValue().ForEach(
        [&rows](const Row& row) { rows.push_back(row); });
    ASSERT_EQ(rows.size(), expected.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      EXPECT_EQ(rows[i], expected[i]);
    }
  }
  std::unique_ptr<Database> database_;
  std::string path_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(SqlEngineExtraTest, GroupedBudgetedSearchUsesSessionOnly) {
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  PreparedPlanSessionCache cache;
  ScopedPreparedPlanSession scope(&cache);
  engine_->SetSearchStepBudgetForTest(1);
  const ScopeExit reset_budget([&] { engine_->SetSearchStepBudgetForTest(0); });
  const std::string sql =
      "SELECT a.k, COUNT(*) FROM t a "
      "LEFT JOIN t b ON a.k=b.k LEFT JOIN t c ON b.k=c.k "
      "LEFT JOIN t d ON c.k=d.k LEFT JOIN t e ON d.k=e.k "
      "LEFT JOIN t f ON e.k=f.k LEFT JOIN t g ON f.k=g.k "
      "LEFT JOIN t h ON g.k=h.k LEFT JOIN t i ON h.k=i.k "
      "LEFT JOIN t j ON i.k=j.k WHERE a.k <= 1 GROUP BY a.k";
  const auto key = ExtractSqlTemplate(sql).fingerprint;
  const std::vector<Row> rows = {Row({Value(1), Value(1)})};

  ExpectQuery(sql, rows);
  auto cached =
      FindThreadCompiledPlan(key, database_.get(), database_->SchemaEpoch());
  ASSERT_TRUE(cached && cached->select_shape);
  EXPECT_EQ(cached->kind, CompiledPlan::Kind::kGroupedSelect);
  EXPECT_EQ(cached->select_shape->bounded_search_sql, sql);
  EXPECT_FALSE(cached->immutable_exact_read);

  const auto before = PlanCacheStats().replays.load();
  ExpectQuery(sql, rows);
  EXPECT_EQ(PlanCacheStats().replays.load(), before + 1);
}

TEST_F(SqlEngineExtraTest, BudgetedSearchReplaysOnlyTheSameSessionStatement) {
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  PreparedPlanSessionCache cache;
  ScopedPreparedPlanSession scope(&cache);
  // Pin a tight search step budget so the 10-way LEFT JOIN deterministically
  // hits step_budget_exhausted (without triggering join_enum_degraded) even
  // under CD-C join_enumeration and Columbia B&B. Their aggregates must still
  // read the current snapshot.
  engine_->SetSearchStepBudgetForTest(1);
  const ScopeExit reset_budget([&] { engine_->SetSearchStepBudgetForTest(0); });
  const auto query = [](int first_limit) {
    std::string sql = "SELECT * FROM ";
    for (int i = 1; i <= 10; ++i) {
      if (i != 1) sql += " LEFT JOIN ";
      sql += "(SELECT COUNT(DISTINCT k) AS n" + std::to_string(i) +
             " FROM t WHERE k <= " + std::to_string(i == 1 ? first_limit : i) +
             ") AS src" + std::to_string(i);
      if (i != 1) {
        sql += " ON src" + std::to_string(i - 1) + ".n" +
               std::to_string(i - 1) + " <= src" + std::to_string(i) + ".n" +
               std::to_string(i);
      }
    }
    return sql;
  };
  const auto sql = query(1);
  const auto key = ExtractSqlTemplate(sql).fingerprint;
  ASSERT_EQ(ExtractSqlTemplate(query(2)).fingerprint, key);
  const auto lookup = [&] {
    return FindThreadCompiledPlan(key, database_.get(),
                                  database_->SchemaEpoch());
  };

  ExpectQuery(sql, {Row({Value(1), Value(2), Value(3), Value(3), Value(3),
                         Value(3), Value(3), Value(3), Value(3), Value(3)})});
  auto cached = lookup();
  ASSERT_TRUE(cached && cached->program && cached->select_shape);
  EXPECT_EQ(cached->select_shape->bounded_search_sql, sql);
  EXPECT_TRUE(cached->parameter_slots.empty());
  EXPECT_FALSE(cached->immutable_exact_read);
  PreparedPlanCache::Instance().Store(key, cached);
  {
    PreparedPlanSessionCache other;
    ScopedPreparedPlanSession separate(&other);
    EXPECT_FALSE(lookup());
    EXPECT_FALSE(PreparedPlanCache::Instance().Find(key, database_.get(),
                                                    database_->SchemaEpoch()));
  }

  RunSql(engine_.get(), context_.get(), "INSERT INTO t VALUES (4, 'd', 4.5)");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const auto before = PlanCacheStats().replays.load();
  ExpectQuery(sql, {Row({Value(1), Value(2), Value(3), Value(4), Value(4),
                         Value(4), Value(4), Value(4), Value(4), Value(4)})});
  EXPECT_EQ(PlanCacheStats().replays.load(), before + 1);
  EXPECT_EQ(lookup(), cached);
  ExpectQuery(query(2),
              {Row({Value(2), Value(2), Value(3), Value(4), Value(4), Value(4),
                    Value(4), Value(4), Value(4), Value(4)})});
  EXPECT_EQ(PlanCacheStats().replays.load(), before + 1);
  EXPECT_NE(lookup(), cached);

  RunSql(engine_.get(), context_.get(), "CREATE TABLE cache_epoch (x INT64)");
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  EXPECT_FALSE(lookup());
}

TEST_F(SqlEngineExtraTest, SelectOnlyEnforcesKindBeforeReplayAndPreparation) {
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const std::string write = "UPDATE t SET k = 4 WHERE k = 1";
  RunSql(engine_.get(), context_.get(), write);
  const std::string read = "SELECT k FROM t WHERE k > 0 ORDER BY k LIMIT 3";
  const std::vector<Row> expected = {Row({Value(2)}), Row({Value(3)}),
                                     Row({Value(4)})};
  ExpectQuery(read, expected);

  engine_->RestrictToSelect();
  const auto before = PlanCacheStats().replays.load();
  ExpectQuery(read, expected);
  EXPECT_GT(PlanCacheStats().replays.load(), before);
  for (const auto* sql :
       {"UPDATE t SET k = 5 WHERE k = 4", "DELETE FROM t", "DROP TABLE t",
        "ANALYZE t", "EXPLAIN ANALYZE DELETE FROM t"}) {
    SCOPED_TRACE(sql);
    EXPECT_EQ(engine_->Execute(*context_, sql).GetStatus().GetCode(),
              StatusCode::kInvalidArgument);
  }

  ExpectQuery(read, expected);
}

TEST_F(SqlEngineExtraTest,
       CommandsAndSetBranchesExposeVerifiedHighInstructions) {
  engine_->SetCapturePipelineExplain(true);
  auto dump = [&](const std::string& sql) {
    auto result = engine_->Prepare(*context_, sql);
    EXPECT_TRUE(result.HasValue()) << sql << " " << engine_->LastError();
    if (!result.HasValue()) return std::string{};
    std::ostringstream out;
    result.Value()->Dump(out, 0);
    DataChunk batch;
    while (result.Value()->NextBatch(&batch)) {
    }
    EXPECT_EQ(result.Value()->GetStatus(), Status::kSuccess);
    return out.str();
  };

  const auto ddl = dump("CREATE TABLE cmd_src (k INT64)");
  const auto insert = dump("INSERT INTO cmd_src VALUES (1), (2)");
  const auto set = dump("SELECT k FROM cmd_src UNION ALL SELECT k FROM t");
  const auto explain = dump("EXPLAIN DELETE FROM cmd_src");

  EXPECT_NE(ddl.find("op=command CreateTable"), std::string::npos) << ddl;
  EXPECT_NE(insert.find("op=command Insert"), std::string::npos) << insert;
  EXPECT_NE(explain.find("op=command Delete explain"), std::string::npos)
      << explain;
  EXPECT_NE(set.find("op=set"), std::string::npos) << set;
  EXPECT_EQ(set.find("op=external"), std::string::npos) << set;
  const std::string grouped_sql =
      "SELECT k, SUM(f) AS total FROM t GROUP BY k UNION ALL "
      "SELECT 9 AS k, SUM(f) AS total FROM t WHERE k > 100 ORDER BY k";
  const auto grouped = dump(grouped_sql);
  auto first = grouped.find("HighIR %0 ");
  ASSERT_NE(first, std::string::npos) << grouped;
  EXPECT_EQ(grouped.find("HighIR %0 ", first + 1), std::string::npos)
      << grouped;
  auto reduce = grouped.find("op=reduce");
  ASSERT_NE(reduce, std::string::npos) << grouped;
  auto second = grouped.find("op=reduce", reduce + 1);
  ASSERT_NE(second, std::string::npos) << grouped;
  ASSERT_NE(grouped.find("op=set", second), std::string::npos) << grouped;
  EXPECT_EQ(grouped.find("op=external"), std::string::npos) << grouped;
  ExpectQuery(grouped_sql,
              {Row({Value(1), Value(1.5)}), Row({Value(2), Value(2.5)}),
               Row({Value(3), Value(3.5)}), Row({Value(9), Value()})});
  const auto first_scan = set.find("op=scan");
  ASSERT_NE(first_scan, std::string::npos) << set;
  EXPECT_NE(set.find("op=scan", first_scan + 1), std::string::npos) << set;
  ExpectQuery("SELECT k FROM cmd_src ORDER BY k",
              {Row({Value(1)}), Row({Value(2)})});
}

TEST_F(SqlEngineExtraTest, JoinMultiplicityPreservesExactFloatingSum) {
  auto run = [&](const std::string& sql) {
    RunSql(engine_.get(), context_.get(), sql);
  };
  run("CREATE TABLE a(g INT64,k INT64,v FLOAT64)");
  run("CREATE TABLE b(k INT64)");
  run("INSERT INTO a VALUES "
      "(1,1,9007199254740991.0),(1,2,-27021597764222972.0)");
  run("INSERT INTO b VALUES (1),(1),(1),(2)");
  const std::string sql =
      "SELECT a.g,SUM(a.v),COUNT(*) FROM a JOIN b ON a.k=b.k GROUP BY a.g";

  // Rounding the product of the first value and three before adding
  // the second value would yield zero.
  for (const auto& suffix : {"", " HAVING COUNT(*)>0"}) {
    ExpectQuery(sql + suffix, {Row({Value(1), Value(1.0), Value(4)})});
  }
}

TEST_F(SqlEngineExtraTest, HavingKeepsItsPipelineSelection) {
  engine_->SetCapturePipelineExplain(true);
  const std::string sql = "SELECT s, SUM(k) FROM t GROUP BY s HAVING SUM(k)>2";

  auto prepared = engine_->Prepare(*context_, sql);
  ASSERT_TRUE(prepared.HasValue()) << engine_->LastError();
  std::ostringstream out;
  prepared.Value()->Dump(out, 0);

  EXPECT_NE(out.str().find("op=filter"), std::string::npos) << out.str();
  EXPECT_NE(out.str().find("Selection"), std::string::npos) << out.str();
  // R16 pushes an advisory safe scalar HAVING bound into OocGroupAggSink for
  // finalize-time pruning while keeping the canonical Selection operator in the
  // downstream pipeline stage.
  EXPECT_NE(out.str().find("HashAggregateOutput -> Selection -> Projection"),
            std::string::npos)
      << out.str();
  EXPECT_NE(out.str().find(" having=(__gw_agg_0 > 2)"), std::string::npos)
      << out.str();
  ExpectQuery(sql, {Row({Value("a"), Value(4)})});

  auto unsafe_prepared = engine_->Prepare(
      *context_, "SELECT s, SUM(k) FROM t GROUP BY s HAVING 10 / SUM(k) > 0");
  ASSERT_TRUE(unsafe_prepared.HasValue()) << engine_->LastError();
  std::ostringstream unsafe_out;
  unsafe_prepared.Value()->Dump(unsafe_out, 0);
  EXPECT_EQ(unsafe_out.str().find(" having="), std::string::npos)
      << unsafe_out.str();
}

TEST_F(SqlEngineExtraTest, SubqueryRegionsUseOneInstructionSpace) {
  engine_->SetCapturePipelineExplain(true);
  auto dump = [&](const std::string& sql) {
    auto prepared = engine_->Prepare(*context_, sql);
    EXPECT_TRUE(prepared.HasValue()) << sql << engine_->LastError();
    std::ostringstream out;
    if (prepared.HasValue()) prepared.Value()->Dump(out, 0);
    return out.str();
  };
  const std::string correlated =
      "SELECT x.k, (SELECT MAX(y.k) FROM t y WHERE y.k < x.k) FROM t x ORDER "
      "BY x.k";
  const std::string recursive =
      "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM r WHERE "
      "n<3) SELECT n FROM r ORDER BY n";
  const std::string scalar =
      "SELECT k, (SELECT MAX(k) FROM t) FROM t ORDER BY k";
  const std::string nested =
      "WITH c AS (SELECT 2 AS cutoff) "
      "SELECT x.n, (SELECT COUNT(*) FROM t z WHERE z.k<x.n AND "
      "z.k<=(SELECT cutoff FROM c)) FROM "
      "(WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM r "
      "WHERE n<4) SELECT n FROM r) x ORDER BY x.n";

  auto calls = dump(correlated);
  auto loop = dump(recursive);
  auto once = dump(scalar);
  auto combined = dump(nested);

  for (const auto* text : {&calls, &loop, &once, &combined}) {
    const auto zero = text->find("HighIR %0 ");
    ASSERT_NE(zero, std::string::npos) << *text;
    EXPECT_EQ(text->find("HighIR %0 ", zero + 1), std::string::npos) << *text;
    EXPECT_EQ(text->find("deferred_error"), std::string::npos) << *text;
  }
  EXPECT_NE(calls.find("op=join"), std::string::npos) << calls;
  EXPECT_EQ(calls.find("call=%"), std::string::npos) << calls;
  EXPECT_EQ(calls.find("capture=["), std::string::npos) << calls;
  EXPECT_NE(once.find("op=join"), std::string::npos) << once;
  EXPECT_EQ(once.find("capture=["), std::string::npos) << once;
  EXPECT_EQ(once.find("call=%"), std::string::npos) << once;
  EXPECT_NE(once.find("op=reduce"), std::string::npos) << once;
  EXPECT_NE(loop.find("anchor=%"), std::string::npos) << loop;
  EXPECT_NE(loop.find("step=%"), std::string::npos) << loop;
  EXPECT_NE(loop.find("op=delta feedback=%"), std::string::npos) << loop;
  EXPECT_NE(combined.find("PipelineIR %"), std::string::npos) << combined;
  EXPECT_NE(combined.find(" captures=1"), std::string::npos) << combined;
  const auto first_call = combined.find("call=%");
  ASSERT_NE(first_call, std::string::npos) << combined;
  EXPECT_NE(combined.find("call=%", first_call + 1), std::string::npos)
      << combined;
  EXPECT_NE(combined.find("capture=["), std::string::npos) << combined;
  EXPECT_NE(combined.find("op=delta feedback=%"), std::string::npos)
      << combined;
  ExpectQuery(nested, {Row({Value(1), Value(0)}), Row({Value(2), Value(1)}),
                       Row({Value(3), Value(2)}), Row({Value(4), Value(2)})});
  ExpectQuery(correlated, {Row({Value(1), Value()}), Row({Value(2), Value(1)}),
                           Row({Value(3), Value(2)})});
  ExpectQuery(recursive, {Row({Value(1)}), Row({Value(2)}), Row({Value(3)})});
  ExpectQuery(scalar, {Row({Value(1), Value(3)}), Row({Value(2), Value(3)}),
                       Row({Value(3), Value(3)})});
}

TEST_F(SqlEngineExtraTest, CommandInputsShareTheCommandInstructionSpace) {
  engine_->SetCapturePipelineExplain(true);
  // Wrap the scalar subquery in IFERROR with a non-constant divisor (MIN(k) =
  // 1) so it stays potentially raising and remains an un-unnested call=% edge
  // on op=map even though FROM-less SELECT lowers via kDummyScan and constant
  // division by 1.0 is proven total.
  auto result = engine_->Prepare(*context_,
                                 "INSERT INTO t (k,s,f) SELECT 4, 'c', "
                                 "IFERROR((SELECT MAX(f) / MIN(k) FROM t), "
                                 "0.0)");
  ASSERT_TRUE(result.HasValue()) << engine_->LastError();
  auto exec = result.MoveValue();

  std::ostringstream out;
  exec->Dump(out, 0);
  const auto dump = out.str();
  DataChunk batch;
  while (exec->NextBatch(&batch)) batch.Reset();

  ASSERT_SUCCESS(exec->GetStatus());
  EXPECT_NE(dump.find("op=command Insert call=%"), std::string::npos) << dump;
  const auto map = dump.find("op=map ");
  ASSERT_NE(map, std::string::npos) << dump;
  // Scalar projection metadata can precede the subquery edge.
  EXPECT_LT(dump.find(" call=%", map), dump.find('\n', map)) << dump;
  EXPECT_NE(dump.find("op=reduce"), std::string::npos) << dump;
  ExpectQuery("SELECT f FROM t WHERE k=4", {Row({Value(3.5)})});
}

TEST_F(SqlEngineExtraTest, InsertSelectSpillsBeforeWritingAndReadsSelfOnce) {
  auto& budget = ProcessMemoryBudget::Global();
  const bool forced = budget.AlwaysSpillEnabled();
  const ScopeExit reset([&] { budget.SetTestAlwaysSpill(forced); });
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE copies(k INT64, flag INT64 DEFAULT 42, s STRING(MAX))");
  const auto before = budget.TempBytesUsed();
  budget.SetTestAlwaysSpill(true);

  auto pending =
      engine_->Prepare(*context_,
                       "INSERT INTO copies(s,k) SELECT IF(n = 1, NULL, 'v'), n "
                       "FROM UNNEST(GENERATE_ARRAY(1, 1025)) AS n");
  ASSERT_TRUE(pending.HasValue()) << engine_->LastError();
  auto write = pending.MoveValue();
  EXPECT_GT(budget.TempBytesUsed(), before);
  DataChunk batch;
  while (write->NextBatch(&batch)) batch.Reset();
  ASSERT_SUCCESS(write->GetStatus());
  EXPECT_EQ(budget.TempBytesUsed(), before);

  RunSql(engine_.get(), context_.get(),
         "INSERT INTO copies SELECT k + 1025, flag + 1, s FROM copies");
  ExpectQuery(
      "SELECT flag, COUNT(*), COUNT(s), MIN(k), MAX(k) FROM copies "
      "GROUP BY flag ORDER BY flag",
      {Row({Value(42), Value(1025), Value(1024), Value(1), Value(1025)}),
       Row({Value(43), Value(1025), Value(1024), Value(1026), Value(2050)})});
}

TEST_F(SqlEngineExtraTest, InsertSelectRejectsLateCoercionBeforeWriting) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE dates(d DATE)");
  auto& budget = ProcessMemoryBudget::Global();
  const bool forced = budget.AlwaysSpillEnabled();
  const ScopeExit reset([&] { budget.SetTestAlwaysSpill(forced); });
  const auto before = budget.TempBytesUsed();
  budget.SetTestAlwaysSpill(true);

  auto failed = engine_->Prepare(
      *context_,
      "INSERT INTO dates SELECT IF(n = 1025, 'invalid', '2025-01-01') "
      "FROM UNNEST(GENERATE_ARRAY(1, 1025)) AS n");

  ASSERT_FALSE(failed.HasValue());
  EXPECT_NE(engine_->LastError().find("invalid DATE"), std::string::npos)
      << engine_->LastError();
  EXPECT_EQ(budget.TempBytesUsed(), before);
  ExpectScalar("SELECT COUNT(*) FROM dates", Value(0));
}

TEST_F(SqlEngineExtraTest, InsertSelectSpillFailureAndAbandonReleaseStorage) {
  auto& budget = ProcessMemoryBudget::Global();
  const auto limit = budget.TempLimitBytes();
  const bool forced = budget.AlwaysSpillEnabled();
  const ScopeExit reset([&] {
    budget.SetTestTempLimitBytes(limit);
    budget.SetTestAlwaysSpill(forced);
  });
  const auto before = budget.TempBytesUsed();
  budget.SetTestAlwaysSpill(true);
  budget.SetTestTempLimitBytes(1);

  // Use high-entropy hex digests so Zstd outer framing cannot shrink the staged
  // payload below SpillStore's 64 KiB block-rounded temp limit (CeilBlocks(1)).
  auto full = engine_->Prepare(
      *context_,
      "INSERT INTO t(k, s) SELECT n, TO_HEX(SHA256(CAST(n AS STRING))) "
      "FROM UNNEST(GENERATE_ARRAY(1, 4096)) AS n");

  ASSERT_FALSE(full.HasValue());
  EXPECT_EQ(full.GetStatus().GetCode(), StatusCode::kNoSpace);
  EXPECT_EQ(budget.TempBytesUsed(), before);

  budget.SetTestTempLimitBytes(limit);
  {
    auto pending = engine_->Prepare(*context_, "INSERT INTO t(k) SELECT 7");
    ASSERT_TRUE(pending.HasValue()) << engine_->LastError();
    EXPECT_GT(budget.TempBytesUsed(), before);
  }
  EXPECT_EQ(budget.TempBytesUsed(), before);
  ExpectScalar("SELECT COUNT(*) FROM t", Value(3));
}

TEST_F(SqlEngineExtraTest, RecursiveInsertRebasesFeedbackWithItsCommand) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE generated_ids(id INT64)");

  RunSql(
      engine_.get(), context_.get(),
      "INSERT INTO generated_ids WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL "
      "SELECT n+1 FROM r WHERE n<3) SELECT n FROM r");

  ExpectQuery("SELECT id FROM generated_ids ORDER BY id",
              {Row({Value(1)}), Row({Value(2)}), Row({Value(3)})});
}

TEST_F(SqlEngineExtraTest, CallsReusePublishedVolatileCteRows) {
  const std::string sql =
      "WITH c AS (SELECT k, RAND() AS v FROM t ORDER BY k LIMIT 3) "
      "SELECT x.k, x.v=(SELECT y.v FROM c y WHERE x.k=y.k), "
      "x.v=(SELECT (SELECT y.v FROM c y WHERE x.k=y.k)) "
      "FROM c x ORDER BY x.k";

  ExpectQuery(sql, {Row({Value(1), Value(1), Value(1)}),
                    Row({Value(2), Value(1), Value(1)}),
                    Row({Value(3), Value(1), Value(1)})});
}

TEST_F(SqlEngineExtraTest, NestedScalarRegionCapturesItsLocalCte) {
  const std::string sql =
      "SELECT x.k, (WITH local_rows AS (SELECT y.k FROM t y WHERE y.k<x.k "
      "LIMIT 2) "
      "SELECT (SELECT COUNT(*) FROM local_rows)) FROM t x ORDER BY x.k";

  ExpectQuery(sql, {Row({Value(1), Value(0)}), Row({Value(2), Value(1)}),
                    Row({Value(3), Value(2)})});
}

TEST_F(SqlEngineExtraTest, CorrelatedWritesKeepTargetPositionsAndAliases) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE src (id INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO src VALUES (1,11), (3,33)");

  RunSql(engine_.get(), context_.get(),
         "UPDATE t AS dst SET f = (SELECT MAX(v) FROM src WHERE src.id = "
         "dst.k) WHERE k <> 2");
  ExpectQuery("SELECT k, f FROM t ORDER BY k",
              {Row({Value(1), Value(11.0)}), Row({Value(2), Value(2.5)}),
               Row({Value(3), Value(33.0)})});
  RunSql(engine_.get(), context_.get(),
         "DELETE FROM t AS dst WHERE NOT EXISTS (SELECT 1 FROM src WHERE "
         "src.id = dst.k)");

  ExpectQuery("SELECT k FROM t ORDER BY k", {Row({Value(1)}), Row({Value(3)})});
}

TEST_F(SqlEngineExtraTest, SqlCreateIndexMaintainsDuplicatesAndSurvivesReopen) {
  RunSql(engine_.get(), context_.get(), "CREATE INDEX by_s ON t(s) STORING(f)");
  ExpectQuery("SELECT k FROM t WHERE s = 'a' ORDER BY k",
              {Row({Value(1)}), Row({Value(3)})});
  RunSql(engine_.get(), context_.get(), "INSERT INTO t VALUES (4, 'a', 4.5)");
  RunSql(engine_.get(), context_.get(), "UPDATE t SET s = 'c' WHERE k = 1");
  RunSql(engine_.get(), context_.get(), "DELETE FROM t WHERE k = 3");
  ExpectQuery("SELECT k FROM t WHERE s = 'a'", {Row({Value(4)})});
  ExpectError("CREATE INDEX by_s ON t(k)");
  RunSql(engine_.get(), context_.get(),
         "CREATE INDEX IF NOT EXISTS BY_S ON t(k)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_.reset();
  engine_.reset();
  database_.reset();
  database_ = Database::Create(path_).MoveValue();
  ASSERT_NE(database_, nullptr);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  engine_ = std::make_unique<SqlEngine>(*database_);
  auto table = context_->GetTable("t");
  ASSERT_TRUE(table.HasValue());
  ASSERT_EQ(table.Value()->IndexCount(), 1U);
  EXPECT_FALSE(table.Value()->GetIndex(0).IsUnique());
  ExpectQuery("SELECT k FROM t WHERE s = 'a'", {Row({Value(4)})});
  RunSql(engine_.get(), context_.get(), "INSERT INTO t VALUES (5, 'a', 5.5)");
  ExpectQuery("SELECT k FROM t WHERE s = 'a' ORDER BY k",
              {Row({Value(4)}), Row({Value(5)})});
}

TEST_F(SqlEngineExtraTest, SqlCreateIndexFailureAndAbortKeepCatalogAtomic) {
  // A failed unique-index build can make eager writes before it detects the
  // duplicate. Keep the fixture committed and roll back each failed DDL.
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  for (const char* sql : {"CREATE UNIQUE INDEX fail_unique ON t(s)",
                          "CREATE INDEX missing_column ON t(missing)",
                          "CREATE INDEX repeated_column ON t(k, k)"}) {
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    ExpectError(sql);
    auto table = context_->GetTable("t");
    ASSERT_TRUE(table.HasValue());
    EXPECT_EQ(table.Value()->IndexCount(), 0U) << sql;
    ASSERT_EQ(context_->Abort(), Status::kSuccess);
  }
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  ExpectScalar("SELECT COUNT(*) FROM t", Value(3));
  RunSql(engine_.get(), context_.get(), "CREATE UNIQUE INDEX good ON t(k)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  RunSql(engine_.get(), context_.get(), "CREATE INDEX aborted ON t(s)");
  EXPECT_EQ(context_->Abort(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  auto table = context_->GetTable("t");
  ASSERT_TRUE(table.HasValue());
  ASSERT_EQ(table.Value()->IndexCount(), 1U);
  EXPECT_EQ(table.Value()->GetIndex(0).sc_.name_, "good");
  auto duplicate =
      engine_->Execute(*context_, "INSERT INTO t VALUES (1, 'z', 9.0)");
  ASSERT_TRUE(duplicate.HasValue());
  duplicate.Value().Drain();
  EXPECT_NE(duplicate.Value().GetStatus(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, UnnestSelectShapes) {
  ExpectQuery("SELECT x FROM UNNEST([1, 2, 3]) AS x WHERE x >= 2 ORDER BY x",
              {Row({Value(2)}), Row({Value(3)})});
  ExpectScalar("SELECT COUNT(*) FROM UNNEST([1, 2, 3]) AS u", Value(3));
  ExpectScalar("SELECT SUM(u) FROM UNNEST([10, 20]) AS u", Value(30));
  ExpectQuery(
      "SELECT t.k, u FROM t CROSS JOIN UNNEST([7]) AS u "
      "ORDER BY t.k",
      {Row({Value(1), Value(7)}), Row({Value(2), Value(7)}),
       Row({Value(3), Value(7)})});
  ExpectQuery("SELECT t.k FROM t WHERE t.k IN UNNEST([2, 3]) ORDER BY t.k",
              {Row({Value(2)}), Row({Value(3)})});
  ExpectQuery(
      "SELECT t.k, (SELECT COUNT(*) FROM UNNEST([1, 2, 3]) AS u "
      "WHERE u > t.k) AS cnt FROM t ORDER BY t.k LIMIT 1",
      {Row({Value(1), Value(2)})});
}

TEST_F(SqlEngineExtraTest, CteNarrowingVersusMaterialization) {
  // The twice-referenced CTE shape goes through the materialized CTE path.
  // The single-reference narrowing shape (inlined derived source) resolves
  // alias-qualified columns through the outer scope; it used to leak a
  // "column a.k not found" exception out of Execute and is pinned below.
  auto cte_db = Database::Create("sql_engine_extra_test-cte-" + RandomString())
                    .MoveValue();
  TransactionContext cte_ctx = cte_db->BeginContext();
  SqlEngine cte_engine(*cte_db);
  const auto run = [&](const std::string& sql) {
    std::vector<Row> rows;
    StatusOr<QueryResult> result = cte_engine.Execute(cte_ctx, sql);
    EXPECT_TRUE(result.HasValue()) << sql;
    if (result.HasValue()) {
      result.MoveValue().ForEach(
          [&rows](const Row& row) { rows.push_back(row); });
    }
    return rows;
  };
  run("CREATE TABLE t(k INT64, s STRING(MAX), f FLOAT64)");
  run("INSERT INTO t (k, s, f) VALUES (1, 'a', 1.5), (2, 'b', 2.5), "
      "(3, 'a', 3.5)");
  EXPECT_EQ(run("WITH x AS (SELECT k FROM t) SELECT COUNT(*) FROM x, x x2"),
            std::vector<Row>({Row({Value(9)})}));
  EXPECT_EQ(run("WITH x AS (SELECT k FROM t WHERE k > 1) SELECT COUNT(*) "
                "FROM x"),
            std::vector<Row>({Row({Value(2)})}));
  // Single-reference narrowing shapes: the inlined CTE body must resolve
  // alias-qualified column references (previously threw out of Execute).
  EXPECT_EQ(run("WITH x AS (SELECT k FROM t) SELECT a.k FROM x a "
                "WHERE a.k > 1 ORDER BY a.k"),
            std::vector<Row>({Row({Value(2)}), Row({Value(3)})}));
  EXPECT_EQ(run("WITH x AS (SELECT k, s FROM t) SELECT a.k, a.s FROM x a "
                "WHERE a.k > 1 ORDER BY a.k"),
            std::vector<Row>(
                {Row({Value(2), Value("b")}), Row({Value(3), Value("a")})}));
  EXPECT_EQ(cte_ctx.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, LateralDecorrelation) {
  ExpectQuery(
      "SELECT t.k, u.n FROM t, LATERAL "
      "(SELECT COUNT(*) AS n FROM t t2 WHERE t2.k >= t.k) u "
      "ORDER BY t.k",
      {Row({Value(1), Value(3)}), Row({Value(2), Value(2)}),
       Row({Value(3), Value(1)})});
}

TEST_F(SqlEngineExtraTest, NarrowIntegerInserts) {
  ExpectQuery("CREATE TABLE ni(x INT32)",
              {Row({Value("CREATE TABLE"), Value(0)})});
  ExpectQuery("INSERT INTO ni (x) VALUES (5)",
              {Row({Value("Insert Rows"), Value(1)})});
  ExpectScalar("SELECT x FROM ni", Value(5));
  ExpectError("INSERT INTO ni (x) VALUES ('abc')");
  ExpectError("INSERT INTO t (nope) VALUES (1)");
  ExpectError("INSERT INTO t (k) VALUES (1, 2)");
}

TEST_F(SqlEngineExtraTest, StatementTemplateReuse) {
  // Preparing and executing the same statement shape repeatedly walks the
  // template/plan-cache hit and miss paths.
  for (int i = 0; i < 3; ++i) {
    ExpectScalar("SELECT k FROM t WHERE k = 1", Value(1));
    ExpectScalar("SELECT COUNT(*) FROM t WHERE s = 'a'", Value(2));
  }
  ExpectScalar("SELECT k FROM t WHERE k = 2", Value(2));
  // DDL invalidates cached plans for the touched table.
  ExpectQuery("CREATE TABLE other(x INT64)",
              {Row({Value("CREATE TABLE"), Value(0)})});
  ExpectScalar("SELECT COUNT(*) FROM t", Value(3));
}

TEST_F(SqlEngineExtraTest, CountDistinctIndexKeysKeepsNullsAndMultiplicity) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE distinct_keys(k INT64, payload STRING(MAX))");
  {
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          database_->GetTable(*context_, "distinct_keys"));
    for (int i = 0; i < 6000; ++i) {
      ASSERT_SUCCESS(table
                         .Insert(context_->txn_,
                                 Row({i % 11 == 10 ? Value() : Value(i % 11),
                                      Value(std::string(256, 'x'))}))
                         .GetStatus());
    }
  }
  RunSql(engine_.get(), context_.get(),
         "CREATE INDEX distinct_key_index ON distinct_keys(k)");
  ASSERT_SUCCESS(database_->RefreshStatistics(*context_, "distinct_keys"));
  ASSERT_SUCCESS(context_->PreCommit());
  context_ =
      std::make_unique<TransactionContext>(database_->BeginReadOnlyContext());
  ASSIGN_OR_ASSERT_FAIL(
      Executor, executor,
      engine_->Prepare(*context_,
                       "SELECT COUNT(DISTINCT k) FROM distinct_keys"));
  std::ostringstream dump;
  executor->Dump(dump, 0);
  EXPECT_NE(dump.str().find("distinct-keys"), std::string::npos) << dump.str();
  Row row;
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row, Row({Value(10)}));
  EXPECT_FALSE(executor->Next(&row, nullptr));
  ASSERT_SUCCESS(executor->GetStatus());
  executor.reset();
  ExpectQuery("SELECT COUNT(DISTINCT k), COUNT(*) FROM distinct_keys",
              {Row({Value(10), Value(6000)})});
  ExpectScalar("SELECT COUNT(DISTINCT k) FROM distinct_keys WHERE k >= 5",
               Value(5));
  ExpectScalar("SELECT COUNT(DISTINCT k) FROM distinct_keys WHERE k > 20",
               Value(0));
  ExpectScalar(
      "SELECT COUNT(DISTINCT k) FROM distinct_keys "
      "WHERE payload = 'absent'",
      Value(0));
}

TEST_F(SqlEngineExtraTest, CountDistinctIndexKeysKeepsOldSnapshotFallback) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE distinct_snapshot(k INT64, payload STRING(MAX))");
  {
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          database_->GetTable(*context_, "distinct_snapshot"));
    for (int i = 0; i < 2000; ++i) {
      ASSERT_SUCCESS(
          table
              .Insert(context_->txn_,
                      Row({Value(i % 4), Value(std::string(256, 'x'))}))
              .GetStatus());
    }
  }
  RunSql(engine_.get(), context_.get(),
         "CREATE INDEX snapshot_key ON distinct_snapshot(k)");
  ASSERT_SUCCESS(database_->RefreshStatistics(*context_, "distinct_snapshot"));
  ASSERT_SUCCESS(context_->PreCommit());
  context_ =
      std::make_unique<TransactionContext>(database_->BeginReadOnlyContext());
  {
    TransactionContext writer = database_->BeginContext();
    RunSql(engine_.get(), &writer,
           "INSERT INTO distinct_snapshot VALUES (9, 'new key')");
    ASSERT_SUCCESS(writer.PreCommit());
  }
  ExpectScalar("SELECT COUNT(DISTINCT k) FROM distinct_snapshot", Value(4));
  TransactionContext fresh = database_->BeginReadOnlyContext();
  EXPECT_EQ(RunSql(engine_.get(), &fresh,
                   "SELECT COUNT(DISTINCT k) FROM distinct_snapshot"),
            std::vector<Row>({Row({Value(5)})}));
  ASSERT_SUCCESS(fresh.PreCommit());
}

TEST_F(SqlEngineExtraTest,
       ImmutableOrderedPlanSharesAcrossWorkersWithExactLimits) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE shared_ordered(k INT64, v INT64)");
  {
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          database_->GetTable(*context_, "shared_ordered"));
    for (int i = 0; i < 300; ++i) {
      ASSERT_SUCCESS(
          table.Insert(context_->txn_, Row({Value(i % 10), Value(i)}))
              .GetStatus());
    }
  }
  RunSql(engine_.get(), context_.get(),
         "CREATE INDEX shared_keys ON shared_ordered(k, v)");
  ASSERT_SUCCESS(database_->RefreshStatistics(*context_, "shared_ordered"));
  ASSERT_SUCCESS(context_->PreCommit());
  context_ =
      std::make_unique<TransactionContext>(database_->BeginReadOnlyContext());
  const std::string query =
      "SELECT v FROM shared_ordered ORDER BY k DESC, v LIMIT ";
  PreparedPlanCache::Instance().Clear();
  thread_compiled_plans.clear();
  ExpectQuery(query + "3",
              {Row({Value(9)}), Row({Value(19)}), Row({Value(29)})});
  auto initial = PreparedPlanCache::Instance().Find(
      ExtractSqlTemplate(query + "3").fingerprint, database_.get(),
      database_->SchemaEpoch());
  ASSERT_NE(initial, nullptr);
  EXPECT_EQ(initial->parameters, ExtractSqlTemplate(query + "3").parameters);
  EXPECT_FALSE(initial->retired.load());
  auto execute_on_worker = [&](int limit, int repeats) {
    SqlEngine engine(*database_);
    auto reader = database_->BeginReadOnlyContext();
    for (int n = 0; n < repeats; ++n) {
      const auto rows = RunSql(&engine, &reader, query + std::to_string(limit));
      ASSERT_EQ(rows.size(), static_cast<size_t>(limit));
      for (int i = 0; i < limit; ++i) {
        EXPECT_EQ(rows[static_cast<size_t>(i)], Row({Value(9 + (i * 10))}));
      }
    }
    EXPECT_SUCCESS(reader.PreCommit());
  };
  const uint64_t replay_before = PlanCacheStats().replays.load();
  const auto invalidations = PlanCacheStats().epoch_invalidations.load();
  const auto mismatches = PlanCacheStats().parameter_mismatches.load();
  std::thread first(execute_on_worker, 3, 1);
  first.join();
  EXPECT_EQ(PlanCacheStats().epoch_invalidations.load(), invalidations);
  EXPECT_EQ(PlanCacheStats().parameter_mismatches.load(), mismatches);
  EXPECT_GT(PlanCacheStats().replays.load(), replay_before);
  // LIMIT literals stay in the fingerprint. Concurrent workers must keep
  // the two immutable trees and result sizes separate.
  std::thread left(execute_on_worker, 3, 32);
  std::thread peer(execute_on_worker, 3, 32);
  std::thread right(execute_on_worker, 5, 32);
  left.join();
  peer.join();
  right.join();
  std::thread seed(execute_on_worker, 3, 1);
  seed.join();
  const auto fingerprint = ExtractSqlTemplate(query + "3").fingerprint;
  auto artifact = PreparedPlanCache::Instance().Find(
      fingerprint, database_.get(), database_->SchemaEpoch());
  ASSERT_NE(artifact, nullptr);
  EXPECT_TRUE(artifact->parameter_slots.empty());
  artifact->retired.store(true);
  const uint64_t replay_at_retire = PlanCacheStats().replays.load();
  std::thread replan(execute_on_worker, 3, 1);
  replan.join();
  EXPECT_EQ(PlanCacheStats().replays.load(), replay_at_retire);
  EXPECT_NE(PreparedPlanCache::Instance().Find(fingerprint, database_.get(),
                                               database_->SchemaEpoch()),
            artifact);
  // A shared index plan still rechecks visibility for an older snapshot.
  {
    auto writer = database_->BeginContext();
    RunSql(engine_.get(), &writer,
           "UPDATE shared_ordered SET k = 99 WHERE v = 0");
    ASSERT_SUCCESS(writer.PreCommit());
  }
  ExpectQuery(query + "3",
              {Row({Value(9)}), Row({Value(19)}), Row({Value(29)})});
  auto fresh = database_->BeginReadOnlyContext();
  EXPECT_EQ(
      RunSql(engine_.get(), &fresh, query + "3"),
      std::vector<Row>({Row({Value(0)}), Row({Value(9)}), Row({Value(19)})}));
  ASSERT_SUCCESS(fresh.PreCommit());
}

TEST_F(SqlEngineExtraTest, EngineErrorSurfaces) {
  ExpectError("SELECT * FROM missing_table");
  ExpectError("SELECT missing_col FROM t");
  ExpectError("SELECT k FROM t ORDER BY nope");
  ExpectError("UPDATE t SET nope = 1");
  ExpectError("DELETE FROM missing_table");
}

// `ORDER BY <SELECT-list alias>` delegates the sort to the post-plan
// SortExecutor (the optimizer never learns the ordering), so the compiled-plan
// shape has to capture the projection-bound keys it was built from. Capturing
// the optimizer's cleared logical keys instead left `order_expressions` empty,
// and an empty key vector makes the replay's `need_sort` false: every cache hit
// silently returned scan order. Insert order deliberately differs from sort
// order so a missing sort changes the answer.
TEST_F(SqlEngineExtraTest, CompiledPlanCacheKeepsAliasOrderingOnReplay) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE ao (x INT64, z INT64)");
  {
    ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(*context_, "ao"));
    for (const int64_t v : {5, 1, 4}) {
      ASSERT_SUCCESS(
          table.Insert(context_->txn_, Row({Value(v), Value(v)})).GetStatus());
    }
  }
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  const std::string query = "SELECT x + 1 AS y, z FROM ao ORDER BY y LIMIT 3";
  // y = 2, 5, 6 in sort order; scan order would give 6, 2, 5.
  const std::vector<Row> expected = {Row({Value(2), Value(1)}),
                                     Row({Value(5), Value(4)}),
                                     Row({Value(6), Value(5)})};
  PreparedPlanCache::Instance().Clear();
  thread_compiled_plans.clear();
  const uint64_t replay_before = PlanCacheStats().replays.load();
  // First execution fills the cache; the repeats are the regression.
  for (int n = 0; n < 4; ++n) {
    ExpectQuery(query, expected);
  }
  EXPECT_GT(PlanCacheStats().replays.load(), replay_before)
      << "no compiled-plan replay happened; the cache gate moved";
  // Descending direction plus NULLS placement ride the same captured keys.
  PreparedPlanCache::Instance().Clear();
  thread_compiled_plans.clear();
  const std::string descending =
      "SELECT x + 1 AS y, z FROM ao ORDER BY y DESC NULLS LAST LIMIT 3";
  const std::vector<Row> descending_expected = {Row({Value(6), Value(5)}),
                                                Row({Value(5), Value(4)}),
                                                Row({Value(2), Value(1)})};
  for (int n = 0; n < 4; ++n) {
    ExpectQuery(descending, descending_expected);
  }
}

TEST_F(SqlEngineExtraTest, ImmutableScalarAggregatePlanSharesButNotItsResult) {
  ASSERT_SUCCESS(context_->PreCommit());
  context_ =
      std::make_unique<TransactionContext>(database_->BeginReadOnlyContext());
  PreparedPlanCache::Instance().Clear();
  thread_compiled_plans.clear();
  const std::string sql = "SELECT COUNT(*), COUNT(DISTINCT k), SUM(k) FROM t";
  const auto expected = std::vector<Row>{Row({Value(3), Value(3), Value(6)})};
  ExpectQuery(sql, expected);
  auto artifact = PreparedPlanCache::Instance().Find(
      ExtractSqlTemplate(sql).fingerprint, database_.get(),
      database_->SchemaEpoch());
  ASSERT_NE(artifact, nullptr);
  EXPECT_TRUE(artifact->immutable_exact_read);
  EXPECT_TRUE(artifact->parameter_slots.empty());
  const uint64_t replays = PlanCacheStats().replays.load();
  auto execute = [&] {
    SqlEngine engine(*database_);
    auto reader = database_->BeginReadOnlyContext();
    for (int n = 0; n < 16; ++n) {
      EXPECT_EQ(RunSql(&engine, &reader, sql), expected);
    }
    EXPECT_SUCCESS(reader.PreCommit());
  };
  std::thread first(execute);
  std::thread second(execute);
  first.join();
  second.join();
  EXPECT_GE(PlanCacheStats().replays.load(), replays + 32);
  {
    auto writer = database_->BeginContext();
    RunSql(engine_.get(), &writer,
           "INSERT INTO t VALUES (4, 'new', 4.5), (NULL, 'null', 0.0)");
    ASSERT_SUCCESS(writer.PreCommit());
  }
  ExpectQuery(sql, expected);
  auto fresh = database_->BeginReadOnlyContext();
  EXPECT_EQ(RunSql(engine_.get(), &fresh, sql),
            std::vector<Row>({Row({Value(5), Value(4), Value(10)})}));
  ASSERT_SUCCESS(fresh.PreCommit());
  artifact->retired.store(true);
  const uint64_t retired_replays = PlanCacheStats().replays.load();
  std::thread replan([&] {
    SqlEngine engine(*database_);
    auto reader = database_->BeginReadOnlyContext();
    EXPECT_EQ(RunSql(&engine, &reader, sql),
              std::vector<Row>({Row({Value(5), Value(4), Value(10)})}));
    ASSERT_SUCCESS(reader.PreCommit());
  });
  replan.join();
  EXPECT_EQ(PlanCacheStats().replays.load(), retired_replays);
  EXPECT_NE(PreparedPlanCache::Instance().Find(
                ExtractSqlTemplate(sql).fingerprint, database_.get(),
                database_->SchemaEpoch()),
            artifact);
}

TEST_F(SqlEngineExtraTest,
       ImmutableScalarAggregateRevalidatesEpochAndIncarnation) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE scalar_epoch(k INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO scalar_epoch VALUES (7), (NULL)");
  ASSERT_SUCCESS(context_->PreCommit());
  context_ =
      std::make_unique<TransactionContext>(database_->BeginReadOnlyContext());
  const std::string sql = "SELECT COUNT(*), SUM(k) FROM scalar_epoch";
  ExpectQuery(sql, {Row({Value(2), Value(7)})});
  auto old = PreparedPlanCache::Instance().Find(
      ExtractSqlTemplate(sql).fingerprint, database_.get(),
      database_->SchemaEpoch());
  ASSERT_NE(old, nullptr);
  ASSERT_SUCCESS(context_->PreCommit());
  context_.reset();
  {
    auto ddl = database_->BeginContext();
    RunSql(engine_.get(), &ddl, "DROP TABLE scalar_epoch");
    RunSql(engine_.get(), &ddl, "CREATE TABLE scalar_epoch(k INT64)");
    RunSql(engine_.get(), &ddl, "INSERT INTO scalar_epoch VALUES (99)");
    ASSERT_SUCCESS(ddl.PreCommit());
  }
  context_ =
      std::make_unique<TransactionContext>(database_->BeginReadOnlyContext());
  ExpectQuery(sql, {Row({Value(1), Value(99)})});
  EXPECT_NE(PreparedPlanCache::Instance().Find(
                ExtractSqlTemplate(sql).fingerprint, database_.get(),
                database_->SchemaEpoch()),
            old);
  const std::string volatile_sql =
      "SELECT SUM(k + CAST(RAND() AS INT64)) FROM scalar_epoch";
  RunSql(engine_.get(), context_.get(), volatile_sql);
  EXPECT_EQ(PreparedPlanCache::Instance().Find(
                ExtractSqlTemplate(volatile_sql).fingerprint, database_.get(),
                database_->SchemaEpoch()),
            nullptr);
}

TEST_F(SqlEngineExtraTest, TransactionalDmlAcrossContexts) {
  ExpectQuery("UPDATE t SET f = f * 2 WHERE k = 1",
              {Row({Value("Update Rows"), Value(1)})});
  ExpectScalar("SELECT f FROM t WHERE k = 1", Value(3.0));
  ExpectQuery("DELETE FROM t WHERE k = 2",
              {Row({Value("Delete Rows"), Value(1)})});
  ExpectScalar("SELECT COUNT(*) FROM t", Value(2));
  ExpectQuery("INSERT INTO t (k, s, f) VALUES (9, 'z', 9.0)",
              {Row({Value("Insert Rows"), Value(1)})});
  ExpectScalar("SELECT COUNT(*) FROM t", Value(3));
}

TEST_F(SqlEngineExtraTest,
       LiteralConstantCertificationExcludesContextAndModifiers) {
  for (const std::string sql : {"SELECT 1", "SELECT 2 + 3 AS answer",
                                "SELECT NULL, 'x', 1.25", "SELECT -7"}) {
    auto result = engine_->Execute(*context_, sql);
    ASSERT_TRUE(result.HasValue()) << sql << engine_->LastError();
    result.Value().Drain();
    EXPECT_TRUE(result.Value().GetStatus().ok());
    EXPECT_TRUE(engine_->LastQueryIsLiteralConstant()) << sql;
  }
  for (const std::string sql :
       {"SELECT k FROM t", "SELECT RAND()", "SELECT 1 WHERE TRUE",
        "SELECT 1 LIMIT 1", "SELECT 1 UNION ALL SELECT 2", "SELECT (SELECT 1)",
        "EXPLAIN SELECT 1"}) {
    auto result = engine_->Execute(*context_, sql);
    ASSERT_TRUE(result.HasValue()) << sql << engine_->LastError();
    result.Value().Drain();
    EXPECT_FALSE(engine_->LastQueryIsLiteralConstant()) << sql;
  }
  EXPECT_FALSE(engine_->Execute(*context_, "SELECT / broken").HasValue());
  EXPECT_FALSE(engine_->LastQueryIsLiteralConstant());
}

TEST_F(SqlEngineExtraTest,
       SessionPlansMigrateWorkersWithoutSharingMutableSlots) {
  ASSERT_SUCCESS(context_->PreCommit());
  context_.reset();
  thread_compiled_plans.clear();
  PreparedPlanCache::Instance().Clear();
  std::array<PreparedPlanSessionCache, 2> sessions;
  const auto execute = [&](size_t session, int64_t key) {
    ScopedPreparedPlanSession scope(&sessions[session]);
    auto read = database_->BeginReadOnlyContext();
    SqlEngine engine(*database_);
    const auto rows = RunSql(
        &engine, &read, "SELECT k FROM t WHERE k = " + std::to_string(key));
    const bool valid = rows == std::vector<Row>{Row({Value(key)})};
    const bool committed = read.PreCommit().ok();
    return valid && committed;
  };
  ASSERT_TRUE(execute(0, 1));
  const auto fills_after_first = PlanCacheStats().fills.load();
  ASSERT_TRUE(execute(1, 2));
  const auto fingerprint =
      ExtractSqlTemplate("SELECT k FROM t WHERE k = 1").fingerprint;
  const auto cache_key = PlanCacheKeyWithSettings(
      fingerprint, CurrentPlanOptToggleBits(), PlanMemorySettings::Current());
  ASSERT_TRUE(sessions[0].plans.contains(cache_key));
  ASSERT_TRUE(sessions[1].plans.contains(cache_key));
  const auto first = sessions[0].plans.at(cache_key);
  const auto second = sessions[1].plans.at(cache_key);
  ASSERT_FALSE(first->parameter_slots.empty());
  ASSERT_FALSE(second->parameter_slots.empty());
  // Immutable HighQuery plans are shared across sessions without re-planning;
  // parameter values are bound per execution via LambExecutionFrame, so the
  // embedded ParameterSlot is never mutated in place.
  ASSERT_NE(first->program, nullptr);
  EXPECT_EQ(first->plan, nullptr);
  EXPECT_EQ(first.get(), second.get());
  EXPECT_EQ(PlanCacheStats().fills.load(), fills_after_first);
  EXPECT_EQ(first->parameter_slots[0]->AsConstantValue().GetValue(),
            Value(int64_t{1}));
  const auto fills = PlanCacheStats().fills.load();
  std::atomic<int> failures{0};
  for (int round = 0; round < 3; ++round) {
    std::thread a([&] {
      for (int i = 0; i < 24; ++i) {
        if (!execute(0, 1 + (i % 3))) {
          ++failures;
        }
      }
    });
    std::thread b([&] {
      for (int i = 0; i < 24; ++i) {
        if (!execute(1, 3 - (i % 3))) {
          ++failures;
        }
      }
    });
    a.join();
    b.join();
  }
  EXPECT_EQ(failures.load(), 0);
  EXPECT_EQ(PlanCacheStats().fills.load(), fills);
  EXPECT_EQ(first->parameter_slots[0]->AsConstantValue().GetValue(),
            Value(int64_t{1}));
  EXPECT_TRUE(thread_compiled_plans.empty());
  EXPECT_EQ(active_plan_session, nullptr);
  {
    ScopedPreparedPlanSession outer(sessions.data());
    EXPECT_TRUE(MarkFingerprintVolatile("session-only"));
    {
      ScopedPreparedPlanSession inner(&sessions[1]);
      EXPECT_FALSE(IsVolatileSpecializedPlan("session-only"));
    }
    EXPECT_TRUE(IsVolatileSpecializedPlan("session-only"));
  }
  EXPECT_FALSE(IsVolatileSpecializedPlan("session-only"));
}

TEST_F(SqlEngineExtraTest,
       FirstIndexColumnUpperBoundKeepsNullsEdgesAndRebinding) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE UpperOnly (k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO UpperOnly VALUES "
         "(NULL,100),(-2,1),(-1,2),(0,3),(1,4),(2,5),(2,6),(3,7),(4,8)");
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        context_->GetTable("UpperOnly"));
  for (int i = 10; i < 1000; ++i) {
    ASSERT_SUCCESS(
        table->Insert(context_->txn_, Row({Value(i), Value(i)})).GetStatus());
  }
  RunSql(engine_.get(), context_.get(),
         "CREATE INDEX upper_kv ON UpperOnly(k,v)");
  RunSql(engine_.get(), context_.get(), "ANALYZE UpperOnly");
  ASSERT_SUCCESS(context_->PreCommit());
  context_ =
      std::make_unique<TransactionContext>(database_->BeginReadOnlyContext());
  for (const std::string direction : {"ASC", "DESC"}) {
    auto expected =
        std::vector<Row>{Row({Value(-2), Value(1)}), Row({Value(-1), Value(2)}),
                         Row({Value(0), Value(3)}), Row({Value(1), Value(4)})};
    if (direction == "DESC") {
      std::ranges::reverse(expected);
    }
    std::string sql = "SELECT k,v FROM UpperOnly WHERE k < 2 ORDER BY k ";
    sql += direction;
    sql += ", v ";
    sql += direction;
    EXPECT_EQ(RunSql(engine_.get(), context_.get(), sql), expected);
    const auto plan = RunSql(engine_.get(), context_.get(), "EXPLAIN " + sql);
    bool index_used = false;
    for (const auto& row : plan) {
      if (row[0].value.varchar_value.find("IndexOnlyScan") !=
          std::string::npos) {
        index_used = true;
      }
    }
    EXPECT_TRUE(index_used);
  }
  EXPECT_EQ(RunSql(engine_.get(), context_.get(),
                   "SELECT SUM(v) FROM UpperOnly WHERE k < 2"),
            std::vector<Row>{Row({Value(10)})});
  EXPECT_EQ(RunSql(engine_.get(), context_.get(),
                   "SELECT SUM(v) FROM UpperOnly WHERE k < 3"),
            std::vector<Row>{Row({Value(21)})});
  EXPECT_EQ(RunSql(engine_.get(), context_.get(),
                   "SELECT SUM(v) FROM UpperOnly WHERE k < -2"),
            std::vector<Row>{Row({Value()})});
  EXPECT_EQ(RunSql(engine_.get(), context_.get(),
                   "SELECT SUM(v) FROM UpperOnly WHERE k <= -2"),
            std::vector<Row>{Row({Value(1)})});
}

TEST_F(SqlEngineExtraTest, FilteredComputedIntegerAggregateKeepsTypedFold) {
  for (size_t replay = 0; replay < 3; ++replay) {
    SCOPED_TRACE(replay);
    ExpectQuery(
        "SELECT SUM(k * k + 1), MIN(k * 2), MAX(k + 1) FROM t WHERE k > 1",
        {Row({Value(15), Value(4), Value(4)})});
    ExpectQuery("SELECT SUM(k * k + 1) FROM t WHERE k > 3", {Row({Value()})});
  }
}

// P363/432: the STRUCT/PROTO templating gate used to substring-match the
// uppercased query text, so statements merely mentioning the token inside a
// word (FROM protocols), a string ('STRUCT') or a comment were permanently
// kept out of the template cache.  The gate now fires only on real keywords
// outside quoted spans; genuine constructor shapes still opt out.
TEST_F(SqlEngineExtraTest, StructProtoTemplateGateIsWordAndQuoteAware) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE gate_t(a INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE protocols(a INT64)");
  ASSERT_SUCCESS(context_->PreCommit());
  context_ =
      std::make_unique<TransactionContext>(database_->BeginReadOnlyContext());
  const auto replay_pair = [&](const std::string& first,
                               const std::string& second, bool expect_fill) {
    const uint64_t before = PlanCacheStats().template_fills.load();
    RunSql(engine_.get(), context_.get(), first);
    RunSql(engine_.get(), context_.get(), second);
    const uint64_t after = PlanCacheStats().template_fills.load();
    if (expect_fill) {
      EXPECT_GT(after, before) << "not templated: " << first;
    } else {
      EXPECT_EQ(after, before) << "unexpectedly templated: " << first;
    }
  };
  replay_pair("SELECT a FROM gate_t WHERE a = 1;",
              "SELECT a FROM gate_t WHERE a = 2;", true);
  replay_pair("SELECT a FROM protocols WHERE a = 1;",
              "SELECT a FROM protocols WHERE a = 2;", true);
  replay_pair("SELECT a FROM gate_t WHERE a = 1 AND 'STRUCT' <> 'X';",
              "SELECT a FROM gate_t WHERE a = 2 AND 'STRUCT' <> 'X';", true);
  replay_pair("SELECT a AS note_a FROM gate_t WHERE a = 1; -- STRUCT note",
              "SELECT a AS note_a FROM gate_t WHERE a = 2; -- STRUCT note",
              true);
  replay_pair(
      "SELECT a FROM gate_t WHERE a = 1 AND "
      "CAST(NULL AS STRUCT<x INT64>) IS NULL;",
      "SELECT a FROM gate_t WHERE a = 2 AND "
      "CAST(NULL AS STRUCT<x INT64>) IS NULL;",
      false);
}

TEST_F(SqlEngineExtraTest, TemplateCacheRetainsARecentlyUsedLocalEntry) {
  struct TemplateCleanup {
    TemplateCleanup() = default;
    TemplateCleanup(const TemplateCleanup&) = delete;
    TemplateCleanup& operator=(const TemplateCleanup&) = delete;
    TemplateCleanup(TemplateCleanup&&) = delete;
    TemplateCleanup& operator=(TemplateCleanup&&) = delete;
    ~TemplateCleanup() { SqlEngine::ClearTemplateCacheForTest(); }
  } cleanup;
  SqlEngine::ClearTemplateCacheForTest();
  ASSERT_SUCCESS(context_->PreCommit());
  context_ =
      std::make_unique<TransactionContext>(database_->BeginReadOnlyContext());
  const std::string hot = "SELECT k AS hot_alias FROM t WHERE k = 1";
  const auto shard = [](const std::string& sql) {
    return std::hash<std::string>{}(ExtractSqlTemplate(sql).fingerprint) % 16;
  };
  const size_t hot_shard = shard(hot);
  const std::string padding(65000, 'x');
  const uint64_t fills_before = PlanCacheStats().template_fills.load();
  const auto prepare_only = [&](const std::string& sql) {
    auto prepared = engine_->Prepare(*context_, sql);
    ASSERT_TRUE(prepared.HasValue()) << engine_->LastError() << ": " << sql;
    Executor executor = prepared.MoveValue();
    executor.reset();
  };
  prepare_only(hot);
  // Fill 64 entries in hot_shard (evicting `hot` from the 64-entry shared
  // shard while keeping local.map under its 4 MiB byte cap), touch `hot` via
  // local.map before the 65th cold entry exceeds 4 MiB, and verify `hot` stays
  // in local.map rather than being evicted.
  for (size_t cold = 0, candidate = 0; cold < 65; ++candidate) {
    const std::string sql = "SELECT k AS cold_alias_" +
                            std::to_string(candidate) + " /* " + padding +
                            " */ FROM t WHERE k = 1";
    if (shard(sql) != hot_shard) {
      continue;
    }
    if (cold == 64) {
      // Force the template lookup even if the compiled-plan cache can serve
      // an identical execution. The shared template has already been evicted.
      PreparedPlanCache::Instance().Clear();
      thread_compiled_plans.clear();
      const uint64_t hits = PlanCacheStats().template_hits.load();
      ExpectQuery(hot, {Row({Value(1)})});
      EXPECT_EQ(PlanCacheStats().template_hits.load(), hits + 1);
    }
    prepare_only(sql);
    ++cold;
  }
  ASSERT_EQ(PlanCacheStats().template_fills.load(), fills_before + 66);
  PreparedPlanCache::Instance().Clear();
  thread_compiled_plans.clear();
  const uint64_t hits = PlanCacheStats().template_hits.load();
  ExpectQuery(hot, {Row({Value(1)})});
  EXPECT_EQ(PlanCacheStats().template_hits.load(), hits + 1);
}

TEST_F(SqlEngineExtraTest, InsertPlansDeclineClockAndRandomExpressions) {
  ASSERT_SUCCESS(context_->PreCommit());
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  const std::string sql = "INSERT INTO t (k, s, f) VALUES (10, 'r', RAND())";
  for (int i = 0; i < 3; ++i) {
    ExpectQuery(sql, {Row({Value("Insert Rows"), Value(1)})});
  }
  const auto fp = ExtractSqlTemplate(sql).fingerprint;
  EXPECT_EQ(PreparedPlanCache::Instance().Find(fp, database_.get(),
                                               database_->SchemaEpoch()),
            nullptr);
  ExpectScalar("SELECT COUNT(DISTINCT f) FROM t WHERE k = 10", Value(3));
  const std::string select = "SELECT RAND() AS r FROM t LIMIT 1";
  const auto first = RunSql(engine_.get(), context_.get(), select);
  ASSERT_EQ(first.size(), 1U);
  EXPECT_NE(first, RunSql(engine_.get(), context_.get(), select));
  EXPECT_TRUE(
      ContainsNonDeterministicCall(FunctionCallExp("CURRENT_DATE", {})));
  EXPECT_TRUE(
      ContainsNonDeterministicCall(FunctionCallExp("GENERATE_UUID", {})));
  EXPECT_FALSE(ContainsNonDeterministicCall(FunctionCallExp("abs", {})));
}

TEST_F(SqlEngineExtraTest,
       SameTxnPutViewDefinitionRefreshesWarmViewRegistryAndIsolatesReaders) {
  ASSERT_SUCCESS(context_->PreCommit());
  {
    auto setup = database_->BeginContext();
    ASSERT_SUCCESS(
        database_->PutViewDefinition(setup, "myv", "SELECT 1 AS n", false));
    ASSERT_SUCCESS(setup.PreCommit());
  }

  auto writer = database_->BeginContext();
  EXPECT_EQ(RunSql(engine_.get(), &writer, "SELECT n FROM myv"),
            (std::vector<Row>{Row({Value(int64_t{1})})}));

  ASSERT_SUCCESS(
      database_->PutViewDefinition(writer, "myv", "SELECT 2 AS n", true));
  EXPECT_EQ(RunSql(engine_.get(), &writer, "SELECT n FROM myv"),
            (std::vector<Row>{Row({Value(int64_t{2})})}));

  auto reader = database_->BeginReadOnlyContext();
  EXPECT_EQ(RunSql(engine_.get(), &reader, "SELECT n FROM myv"),
            (std::vector<Row>{Row({Value(int64_t{1})})}));
  ASSERT_SUCCESS(reader.PreCommit());

  ASSERT_SUCCESS(writer.Abort());
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
}

TEST_F(SqlEngineExtraTest, TempTableCrudCtasShadowingAlterAndAnalyze) {
  struct TempScopeReset {
    TempScopeReset() = default;
    TempScopeReset(const TempScopeReset&) = delete;
    TempScopeReset& operator=(const TempScopeReset&) = delete;
    TempScopeReset(TempScopeReset&&) = delete;
    TempScopeReset& operator=(TempScopeReset&&) = delete;
    ~TempScopeReset() { ClearSessionTempTables(); }
  } reset_guard;

  // Reserved internal prefix is rejected for CREATE TABLE and ALTER TABLE.
  ExpectError("CREATE TABLE __tinylamb_temp_foo(a INT64)");
  ExpectError("CREATE TEMP TABLE __tinylamb_temp_bar(a INT64)");

  // Basic CREATE TEMP TABLE & CREATE TEMPORARY TABLE + CRUD + qualified names.
  RunSql(engine_.get(), context_.get(),
         "CREATE TEMP TABLE scratch(id INT64 PRIMARY KEY, val INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TEMPORARY TABLE scratch2(id INT64, label STRING)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO scratch VALUES (1, 10), (2, 20)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO scratch2 VALUES (1, 'one'), (2, 'two')");
  ExpectQuery(
      "SELECT scratch.id, scratch.val, scratch2.label "
      "FROM scratch JOIN scratch2 ON scratch.id = scratch2.id "
      "ORDER BY scratch.id",
      {Row({Value(1), Value(10), Value("one")}),
       Row({Value(2), Value(20), Value("two")})});
  RunSql(engine_.get(), context_.get(),
         "UPDATE scratch SET val = val + 5 WHERE id = 1");
  RunSql(engine_.get(), context_.get(), "DELETE FROM scratch WHERE id = 2");
  ExpectQuery("SELECT id, val FROM scratch ORDER BY id",
              {Row({Value(1), Value(15)})});

  // MERGE targeting a TEMP TABLE.
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO scratch USING scratch2 ON scratch.id = scratch2.id "
         "WHEN MATCHED THEN UPDATE SET val = 99 "
         "WHEN NOT MATCHED THEN INSERT (id, val) VALUES (scratch2.id, 42)");
  ExpectQuery("SELECT id, val FROM scratch ORDER BY id",
              {Row({Value(1), Value(99)}), Row({Value(2), Value(42)})});

  // CREATE INDEX, ANALYZE, and EXPLAIN on a TEMP TABLE.
  RunSql(engine_.get(), context_.get(),
         "CREATE INDEX idx_scratch_val ON scratch(val)");
  ExpectQuery("ANALYZE scratch",
              {Row({Value("ANALYZE"), Value("scratch"), Value(2)})});
  const auto plan = RunSql(engine_.get(), context_.get(),
                           "EXPLAIN SELECT id FROM scratch WHERE val = 99");
  EXPECT_FALSE(plan.empty());

  // IF NOT EXISTS, CTAS, and self-referencing OR REPLACE.
  RunSql(engine_.get(), context_.get(),
         "CREATE TEMP TABLE IF NOT EXISTS scratch(x INT64)");
  ExpectScalar("SELECT COUNT(*) FROM scratch", Value(2));
  RunSql(engine_.get(), context_.get(),
         "CREATE TEMP TABLE ctas_tmp AS SELECT id, val * 2 AS v2 FROM scratch");
  ExpectQuery("SELECT id, v2 FROM ctas_tmp ORDER BY id",
              {Row({Value(1), Value(198)}), Row({Value(2), Value(84)})});
  RunSql(engine_.get(), context_.get(),
         "CREATE OR REPLACE TEMP TABLE ctas_tmp AS "
         "SELECT id, v2 + 1 AS v2 FROM ctas_tmp");
  ExpectQuery("SELECT id, v2 FROM ctas_tmp ORDER BY id",
              {Row({Value(1), Value(199)}), Row({Value(2), Value(85)})});

  // ALTER TABLE RENAME TO and RENAME COLUMN on a TEMP TABLE.
  ExpectError("ALTER TABLE scratch2 RENAME TO __tinylamb_temp_illegal");
  RunSql(engine_.get(), context_.get(),
         "ALTER TABLE scratch2 RENAME TO scratch2_renamed");
  ExpectError("SELECT * FROM scratch2");
  RunSql(engine_.get(), context_.get(),
         "ALTER TABLE scratch2_renamed RENAME COLUMN label TO tag");
  ExpectQuery("SELECT id, tag FROM scratch2_renamed ORDER BY id",
              {Row({Value(1), Value("one")}), Row({Value(2), Value("two")})});

  // Shadowing a persistent table `t`: writes hit TEMP TABLE, DROP reveals `t`.
  RunSql(engine_.get(), context_.get(),
         "CREATE TEMP TABLE t(k INT64, note STRING)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO t VALUES (99, 'temp')");
  ExpectQuery("SELECT t.k, t.note FROM t", {Row({Value(99), Value("temp")})});
  RunSql(engine_.get(), context_.get(), "DROP TABLE t");
  ExpectScalar("SELECT COUNT(*) FROM t", Value(3));

  // Shadowing a persistent view: TEMP TABLE takes precedence until dropped.
  RunSql(engine_.get(), context_.get(),
         "CREATE VIEW pv_shadow AS SELECT 100 AS n");
  ExpectScalar("SELECT n FROM pv_shadow", Value(100));
  RunSql(engine_.get(), context_.get(), "CREATE TEMP TABLE pv_shadow(n INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO pv_shadow VALUES (200)");
  ExpectScalar("SELECT n FROM pv_shadow", Value(200));
  RunSql(engine_.get(), context_.get(), "DROP TABLE pv_shadow");
  ExpectScalar("SELECT n FROM pv_shadow", Value(100));

  // Database::TryListTables hides internal physical temp tables.
  ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, listed,
                        database_->TryListTables(*context_));
  for (const std::string& name : listed) {
    EXPECT_FALSE(IsTempTablePhysicalName(name)) << name;
  }
}

TEST_F(SqlEngineExtraTest, TempTableRollbackAndReopenCleanup) {
  struct TempScopeReset {
    TempScopeReset() = default;
    TempScopeReset(const TempScopeReset&) = delete;
    TempScopeReset& operator=(const TempScopeReset&) = delete;
    TempScopeReset(TempScopeReset&&) = delete;
    TempScopeReset& operator=(TempScopeReset&&) = delete;
    ~TempScopeReset() { ClearSessionTempTables(); }
  } reset_guard;

  ASSERT_SUCCESS(context_->PreCommit());

  // 1) Aborting CREATE TEMP TABLE removes registry entry and physical table.
  {
    auto txn = database_->BeginContext();
    RunSql(engine_.get(), &txn, "CREATE TEMP TABLE rolled_back(a INT64)");
    RunSql(engine_.get(), &txn, "INSERT INTO rolled_back VALUES (1)");
    ASSERT_SUCCESS(txn.Abort());
  }
  {
    auto txn = database_->BeginContext();
    EXPECT_FALSE(engine_->Execute(txn, "SELECT * FROM rolled_back").HasValue());
    ASSERT_SUCCESS(txn.Abort());
  }

  // 2) Commit a TEMP TABLE, then abort DROP TABLE and abort ALTER RENAME TO.
  {
    auto txn = database_->BeginContext();
    RunSql(engine_.get(), &txn, "CREATE TEMP TABLE kept(a INT64 PRIMARY KEY)");
    RunSql(engine_.get(), &txn, "INSERT INTO kept VALUES (7)");
    ASSERT_SUCCESS(txn.PreCommit());
  }
  {
    auto txn = database_->BeginContext();
    RunSql(engine_.get(), &txn, "DROP TABLE kept");
    EXPECT_FALSE(engine_->Execute(txn, "SELECT * FROM kept").HasValue());
    ASSERT_SUCCESS(txn.Abort());
  }
  {
    auto txn = database_->BeginContext();
    EXPECT_EQ(RunSql(engine_.get(), &txn, "SELECT a FROM kept"),
              (std::vector<Row>{Row({Value(7)})}));
    RunSql(engine_.get(), &txn, "ALTER TABLE kept RENAME TO kept_moved");
    ASSERT_SUCCESS(txn.Abort());
  }
  {
    auto txn = database_->BeginContext();
    EXPECT_EQ(RunSql(engine_.get(), &txn, "SELECT a FROM kept"),
              (std::vector<Row>{Row({Value(7)})}));
    EXPECT_FALSE(engine_->Execute(txn, "SELECT * FROM kept_moved").HasValue());
    // Also add a child TEMP TABLE referencing `kept` to verify multi-pass
    // orphan sweep on Database::Create reopen.
    RunSql(engine_.get(), &txn,
           "CREATE TEMP TABLE kept_child(id INT64, pid INT64 REFERENCES "
           "kept(a))");
    RunSql(engine_.get(), &txn, "INSERT INTO kept_child VALUES (1, 7)");
    ASSERT_SUCCESS(txn.PreCommit());
  }

  // 3) Reopen the Database without explicit session cleanup: leftover physical
  // temp tables (including FK chains) must be swept on open.
  context_.reset();
  engine_.reset();
  database_.reset();
  database_ = Database::Create(path_).MoveValue();
  ASSERT_NE(database_, nullptr);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  engine_ = std::make_unique<SqlEngine>(*database_);
  EXPECT_FALSE(engine_->Execute(*context_, "SELECT * FROM kept").HasValue());
  EXPECT_FALSE(
      engine_->Execute(*context_, "SELECT * FROM kept_child").HasValue());
  // Persistent table `t` survived intact.
  ExpectScalar("SELECT COUNT(*) FROM t", Value(3));
}

TEST_F(SqlEngineExtraTest, TempTablePersistentViewAndForeignKeyRules) {
  struct TempScopeReset {
    TempScopeReset() = default;
    TempScopeReset(const TempScopeReset&) = delete;
    TempScopeReset& operator=(const TempScopeReset&) = delete;
    TempScopeReset(TempScopeReset&&) = delete;
    TempScopeReset& operator=(TempScopeReset&&) = delete;
    ~TempScopeReset() { ClearSessionTempTables(); }
  } reset_guard;

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE p_parent(id INT64 PRIMARY KEY)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO p_parent VALUES (1), (2)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TEMP TABLE t_parent(id INT64 PRIMARY KEY)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO t_parent VALUES (10)");

  // Persistent VIEW referencing TEMP TABLE is forbidden; TEMP VIEW is allowed.
  ExpectError("CREATE VIEW bad_pview AS SELECT id FROM t_parent");
  RunSql(engine_.get(), context_.get(),
         "CREATE TEMP VIEW good_tview AS SELECT id FROM t_parent");
  ExpectScalar("SELECT id FROM good_tview", Value(10));

  // Persistent TABLE FK referencing TEMP TABLE is forbidden.
  ExpectError(
      "CREATE TABLE bad_pchild(id INT64, tid INT64 REFERENCES t_parent(id))");

  // TEMP TABLE FK referencing persistent TABLE works (both forward & reverse).
  RunSql(engine_.get(), context_.get(),
         "CREATE TEMP TABLE t_child_p(id INT64, pid INT64 REFERENCES "
         "p_parent(id))");
  RunSql(engine_.get(), context_.get(), "INSERT INTO t_child_p VALUES (1, 1)");
  {
    auto bad_ins =
        engine_->Execute(*context_, "INSERT INTO t_child_p VALUES (2, 999)");
    ASSERT_TRUE(bad_ins.HasValue());
    bad_ins.Value().Drain();
    EXPECT_NE(bad_ins.Value().GetStatus(), Status::kSuccess);
  }
  {
    auto bad_del =
        engine_->Execute(*context_, "DELETE FROM p_parent WHERE id = 1");
    ASSERT_TRUE(bad_del.HasValue());
    bad_del.Value().Drain();
    EXPECT_NE(bad_del.Value().GetStatus(), Status::kSuccess);
  }

  // TEMP TABLE FK referencing another TEMP TABLE works (forward & reverse).
  RunSql(engine_.get(), context_.get(),
         "CREATE TEMP TABLE t_child_t(id INT64, tid INT64 REFERENCES "
         "t_parent(id))");
  RunSql(engine_.get(), context_.get(), "INSERT INTO t_child_t VALUES (1, 10)");
  {
    auto bad_ins =
        engine_->Execute(*context_, "INSERT INTO t_child_t VALUES (2, 999)");
    ASSERT_TRUE(bad_ins.HasValue());
    bad_ins.Value().Drain();
    EXPECT_NE(bad_ins.Value().GetStatus(), Status::kSuccess);
  }
  {
    auto bad_del =
        engine_->Execute(*context_, "DELETE FROM t_parent WHERE id = 10");
    ASSERT_TRUE(bad_del.HasValue());
    bad_del.Value().Drain();
    EXPECT_NE(bad_del.Value().GetStatus(), Status::kSuccess);
  }
}

TEST_F(SqlEngineExtraTest, TypeParametersAndFloat32EndToEndAndReopen) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE tp_e2e("
         "id INT64, "
         "f FLOAT32, "
         "s STRING(3), "
         "b BYTES(4), "
         "n NUMERIC(5, 2), "
         "bn BIGNUMERIC(MAX, 3))");

  // Valid INSERT (also warms the compiled INSERT plan cache).
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO tp_e2e VALUES "
         "(1, 1.234567890123456, 'あいう', b'abcd', 12.346, 9.8765)");
  // Second INSERT with the same shape exercises ServeCompiledInsert.
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO tp_e2e VALUES "
         "(2, 2.5, 'xy', b'12', 999.99, 1.0004)");

  // Out-of-bounds / invalid inserts (both slow and compiled-plan shapes).
  EXPECT_FALSE(engine_
                   ->Execute(*context_,
                             "INSERT INTO tp_e2e VALUES "
                             "(3, 1.0, 'あいうえ', b'ab', 1.0, 1.0)")
                   .HasValue());
  EXPECT_FALSE(engine_
                   ->Execute(*context_,
                             "INSERT INTO tp_e2e VALUES "
                             "(4, 1.0, 'a', b'12345', 1.0, 1.0)")
                   .HasValue());
  EXPECT_FALSE(engine_
                   ->Execute(*context_,
                             "INSERT INTO tp_e2e VALUES "
                             "(5, 1.0, 'a', b'12', 1000.0, 1.0)")
                   .HasValue());
  EXPECT_FALSE(engine_
                   ->Execute(*context_,
                             "INSERT INTO tp_e2e VALUES "
                             "(6, 1e40, 'a', b'12', 1.0, 1.0)")
                   .HasValue());

  // Verify rounded values on SELECT.
  {
    auto res = engine_->Execute(*context_,
                                "SELECT f, s, n, bn FROM tp_e2e WHERE id = 1");
    ASSERT_TRUE(res.HasValue()) << engine_->LastError();
    auto rows = res.Value().Collect();
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_DOUBLE_EQ(
        rows[0][0].value.double_value,
        static_cast<double>(static_cast<float>(1.234567890123456)));
    EXPECT_EQ(rows[0][1].value.varchar_value, "あいう");
    EXPECT_EQ(rows[0][2].type, ValueType::kNumeric);
    EXPECT_EQ(rows[0][2].AsNumeric().ToString(), "12.35");
    EXPECT_EQ(rows[0][3].type, ValueType::kNumeric);
    EXPECT_EQ(rows[0][3].AsNumeric().ToString(), "9.877");
  }

  // UPDATE enforces type parameters and rounding.
  RunSql(engine_.get(), context_.get(),
         "UPDATE tp_e2e SET n = 45.678, f = 3.1415926535 WHERE id = 2");
  {
    auto bad_upd = engine_->Execute(
        *context_, "UPDATE tp_e2e SET s = 'toolong' WHERE id = 2");
    if (bad_upd.HasValue()) {
      bad_upd.Value().Drain();
      EXPECT_NE(bad_upd.Value().GetStatus(), Status::kSuccess);
    }
  }
  {
    auto res =
        engine_->Execute(*context_, "SELECT f, n FROM tp_e2e WHERE id = 2");
    ASSERT_TRUE(res.HasValue()) << engine_->LastError();
    auto rows = res.Value().Collect();
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_DOUBLE_EQ(rows[0][0].value.double_value,
                     static_cast<double>(static_cast<float>(3.1415926535)));
    EXPECT_EQ(rows[0][1].type, ValueType::kNumeric);
    EXPECT_EQ(rows[0][1].AsNumeric().ToString(), "45.68");
  }

  // MERGE enforces type parameters on both UPDATE and INSERT actions.
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO tp_e2e T USING (SELECT 2 AS id, 7.896 AS nv) S "
         "ON T.id = S.id "
         "WHEN MATCHED THEN UPDATE SET n = S.nv");
  {
    auto bad_merge = engine_->Execute(
        *context_,
        "MERGE INTO tp_e2e T USING (SELECT 99 AS id, 'abcd' AS sv) S "
        "ON T.id = S.id "
        "WHEN NOT MATCHED THEN INSERT (id, s) VALUES (S.id, S.sv)");
    if (bad_merge.HasValue()) {
      bad_merge.Value().Drain();
      EXPECT_NE(bad_merge.Value().GetStatus(), Status::kSuccess);
    }
  }

  // CTAS propagates declared column metadata.
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE tp_ctas AS SELECT id, f, s, b, n, bn FROM tp_e2e");
  EXPECT_FALSE(engine_
                   ->Execute(*context_,
                             "INSERT INTO tp_ctas VALUES "
                             "(10, 1.0, 'abcd', b'ab', 1.0, 1.0)")
                   .HasValue());

  // Commit, reopen database, and verify catalog metadata persisted.
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_.reset();
  engine_.reset();
  database_.reset();

  database_ = Database::Create(path_).MoveValue();
  ASSERT_NE(database_, nullptr);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  engine_ = std::make_unique<SqlEngine>(*database_);

  EXPECT_FALSE(engine_
                   ->Execute(*context_,
                             "INSERT INTO tp_e2e VALUES "
                             "(20, 1.0, 'abcd', b'ab', 1.0, 1.0)")
                   .HasValue());
  EXPECT_FALSE(engine_
                   ->Execute(*context_,
                             "INSERT INTO tp_e2e VALUES "
                             "(21, 1e40, 'ab', b'ab', 1.0, 1.0)")
                   .HasValue());
  auto after =
      engine_->Execute(*context_, "SELECT id, n FROM tp_e2e WHERE id = 2");
  ASSERT_TRUE(after.HasValue()) << engine_->LastError();
  auto rows = after.Value().Collect();
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][1].type, ValueType::kNumeric);
  EXPECT_EQ(rows[0][1].AsNumeric().ToString(), "7.9");
}

TEST_F(SqlEngineExtraTest, AlterTableMissingTableReportsTableName) {
  const auto rename_tbl =
      engine_->Execute(*context_, "ALTER TABLE ghost RENAME TO g2");
  const std::string rename_tbl_err = engine_->LastError();

  EXPECT_FALSE(rename_tbl.HasValue());
  EXPECT_EQ(rename_tbl.GetStatus(), Status::kNotExists);
  EXPECT_NE(rename_tbl_err.find("table ghost not found"), std::string::npos)
      << rename_tbl_err;

  const auto rename_col =
      engine_->Execute(*context_, "ALTER TABLE ghost RENAME COLUMN a TO b");
  const std::string rename_col_err = engine_->LastError();

  EXPECT_FALSE(rename_col.HasValue());
  EXPECT_EQ(rename_col.GetStatus(), Status::kNotExists);
  EXPECT_NE(rename_col_err.find("table ghost not found"), std::string::npos)
      << rename_col_err;
}

TEST_F(SqlEngineExtraTest, AlterTableRenameColumnIfExists) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE alter_ie (a INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO alter_ie VALUES (42)");

  const auto noop = engine_->Execute(
      *context_, "ALTER TABLE alter_ie RENAME COLUMN IF EXISTS nope TO x");
  const auto strict_fail = engine_->Execute(
      *context_, "ALTER TABLE alter_ie RENAME COLUMN nope TO x");
  const auto renamed = engine_->Execute(
      *context_, "ALTER TABLE alter_ie RENAME COLUMN IF EXISTS a TO b");

  ASSERT_TRUE(noop.HasValue()) << engine_->LastError();
  EXPECT_FALSE(strict_fail.HasValue());
  EXPECT_EQ(strict_fail.GetStatus(), Status::kNotExists);
  ASSERT_TRUE(renamed.HasValue()) << engine_->LastError();

  auto res = engine_->Execute(*context_, "SELECT b FROM alter_ie");
  ASSERT_TRUE(res.HasValue()) << engine_->LastError();
  auto rows = res.Value().Collect();
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0].value.int_value, 42);
}

TEST_F(SqlEngineExtraTest, AnalyzeMissingTableReportsTableName) {
  const auto res = engine_->Execute(*context_, "ANALYZE nope");
  const std::string err = engine_->LastError();

  EXPECT_FALSE(res.HasValue());
  EXPECT_EQ(res.GetStatus(), Status::kNotExists);
  EXPECT_NE(err.find("ANALYZE failed: table nope not found"), std::string::npos)
      << err;
}

TEST_F(SqlEngineExtraTest, CreateViewRejectsMissingBaseTableAndColumn) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE view_base_empty (k INT64)");

  const auto missing_tbl = engine_->Execute(
      *context_, "CREATE VIEW v_missing_tbl AS SELECT * FROM no_such_table");
  const auto missing_col = engine_->Execute(
      *context_,
      "CREATE VIEW v_missing_col AS SELECT nope FROM view_base_empty");

  EXPECT_FALSE(missing_tbl.HasValue());
  EXPECT_EQ(missing_tbl.GetStatus(), Status::kNotExists);
  EXPECT_EQ(
      database_->GetViewDefinition(*context_, "v_missing_tbl").GetStatus(),
      Status::kNotExists);
  EXPECT_FALSE(missing_col.HasValue());
  EXPECT_EQ(missing_col.GetStatus(), Status::kNotExists);
  EXPECT_EQ(
      database_->GetViewDefinition(*context_, "v_missing_col").GetStatus(),
      Status::kNotExists);
}

TEST_F(SqlEngineExtraTest, DropIndexLifecycleAndIfExists) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE drop_idx_t (k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO drop_idx_t VALUES (1, 10), (2, 20)");
  RunSql(engine_.get(), context_.get(),
         "CREATE INDEX idx_drop_v ON drop_idx_t (v)");

  auto before = database_->GetTable(*context_, "drop_idx_t");
  ASSERT_TRUE(before.HasValue());
  ASSERT_EQ(before.Value().IndexCount(), 1U);

  const auto dropped = engine_->Execute(*context_, "DROP INDEX idx_drop_v");
  ASSERT_TRUE(dropped.HasValue()) << engine_->LastError();

  auto after = database_->GetTable(*context_, "drop_idx_t");
  ASSERT_TRUE(after.HasValue());
  EXPECT_EQ(after.Value().IndexCount(), 0U);

  const auto second_drop = engine_->Execute(*context_, "DROP INDEX idx_drop_v");
  EXPECT_FALSE(second_drop.HasValue());
  EXPECT_EQ(second_drop.GetStatus(), Status::kNotExists);

  const auto if_exists_drop =
      engine_->Execute(*context_, "DROP INDEX IF EXISTS idx_drop_v");
  EXPECT_TRUE(if_exists_drop.HasValue()) << engine_->LastError();

  const auto recreated =
      engine_->Execute(*context_, "CREATE INDEX idx_drop_v ON drop_idx_t (v)");
  EXPECT_TRUE(recreated.HasValue()) << engine_->LastError();

  RunSql(engine_.get(), context_.get(), "CREATE TABLE drop_idx_t2 (v INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE INDEX idx_drop_v ON drop_idx_t2 (v)");
  const auto ambiguous = engine_->Execute(*context_, "DROP INDEX idx_drop_v");
  EXPECT_FALSE(ambiguous.HasValue());
  EXPECT_EQ(ambiguous.GetStatus(), Status::kConflicts);
}

TEST_F(SqlEngineExtraTest,
       RecursiveCteRejectsExceptAndIntersectAndHonorsUnionDistinct) {
  auto run_status = [&](std::string_view sql) -> Status {
    auto res = engine_->Execute(*context_, sql);
    if (!res.HasValue()) {
      return res.GetStatus();
    }
    res.Value().Drain();
    return res.Value().GetStatus();
  };

  const Status except_st = run_status(
      "WITH RECURSIVE z AS ("
      "  SELECT 1 AS n UNION ALL SELECT n + 1 FROM z WHERE n < 5 "
      "  EXCEPT DISTINCT SELECT 5"
      ") SELECT n FROM z");
  const Status intersect_st = run_status(
      "WITH RECURSIVE z AS ("
      "  SELECT 1 AS n UNION ALL SELECT n + 1 FROM z WHERE n < 5 "
      "  INTERSECT DISTINCT SELECT 3"
      ") SELECT n FROM z");
  auto distinct_res =
      engine_->Execute(*context_,
                       "WITH RECURSIVE z AS ("
                       "  SELECT 1 AS n UNION ALL SELECT 1 UNION DISTINCT "
                       "  SELECT n + 1 FROM z WHERE n < 3"
                       ") SELECT n FROM z ORDER BY n");

  EXPECT_FALSE(except_st.ok());
  EXPECT_NE(except_st.GetMessage().find("UNION ALL"), std::string::npos);
  EXPECT_FALSE(intersect_st.ok());
  EXPECT_NE(intersect_st.GetMessage().find("UNION ALL"), std::string::npos);
  ASSERT_TRUE(distinct_res.HasValue()) << engine_->LastError();
  EXPECT_EQ(
      distinct_res.Value().Collect(),
      (std::vector<Row>{Row({Value(1)}), Row({Value(2)}), Row({Value(3)})}));
  EXPECT_EQ(distinct_res.Value().GetStatus(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       DistinctSetChainsShareOneCoordinatorInTheSameDomain) {
  engine_->SetCapturePipelineExplain(true);
  auto check_stages = [&](const std::string& sql, size_t expected) {
    SCOPED_TRACE(sql);
    auto prepared = engine_->Prepare(*context_, sql);
    ASSERT_TRUE(prepared.HasValue()) << engine_->LastError();
    std::ostringstream plan;
    prepared.Value()->Dump(plan, 0);
    const auto text = plan.str();
    size_t count = 0;
    for (auto pos = text.find("op=set"); pos != std::string::npos;
         pos = text.find("op=set", pos + 1))
      ++count;
    EXPECT_EQ(count, expected) << text;
    DataChunk batch;
    while (prepared.Value()->NextBatch(&batch)) {
    }
    ASSERT_SUCCESS(prepared.Value()->GetStatus());
  };
  const std::string joined =
      "SELECT k AS n, s AS tag FROM t WHERE k <= 2 UNION DISTINCT BY NAME "
      "SELECT s AS tag, k AS n FROM t WHERE k >= 2 UNION DISTINCT BY NAME "
      "SELECT k AS n, s AS tag FROM t ORDER BY n DESC LIMIT 1 OFFSET 1";
  const std::string diff =
      "SELECT k FROM t EXCEPT DISTINCT SELECT k FROM t WHERE k = 1 "
      "EXCEPT DISTINCT SELECT k FROM t WHERE k = 2";
  const std::string widened =
      "SELECT 9007199254740993 AS k EXCEPT DISTINCT SELECT 9007199254740992 "
      "EXCEPT DISTINCT SELECT 0.0";
  const std::string grouped =
      "SELECT k FROM t EXCEPT DISTINCT (SELECT k FROM t "
      "EXCEPT DISTINCT SELECT k FROM t WHERE k = 3)";
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE set_ci (s STRING COLLATE 'und:ci')");
  const std::string mixed_collation =
      "SELECT s FROM t EXCEPT DISTINCT SELECT s FROM t WHERE k = 1 "
      "EXCEPT DISTINCT SELECT s FROM set_ci";

  check_stages(joined, 1);
  check_stages(diff, 1);
  check_stages(widened, 2);
  check_stages(grouped, 2);
  check_stages(mixed_collation, 2);

  ExpectQuery(joined, {Row({Value(2), Value("b")})});
  EXPECT_EQ(engine_->ResultColumnNames(),
            (std::vector<std::string>{"n", "tag"}));
  ExpectScalar(diff, Value(3));
  ExpectScalar(grouped, Value(3));
  ExpectScalar(widened, Value(9007199254740992.0));
  ExpectScalar(mixed_collation, Value("b"));
  ExpectScalar(
      "SELECT k FROM t EXCEPT DISTINCT (SELECT k FROM t ORDER BY k LIMIT 1) "
      "EXCEPT DISTINCT SELECT k FROM t WHERE k = 2",
      Value(3));

  auto error = engine_->Execute(
      *context_,
      "SELECT k FROM t UNION DISTINCT SELECT CAST(s AS INT64) FROM t "
      "UNION DISTINCT SELECT k FROM t LIMIT 1");
  if (error.HasValue()) {
    error.Value().Drain();
    EXPECT_FALSE(error.Value().GetStatus().ok());
  } else {
    EXPECT_FALSE(error.GetStatus().ok());
  }
}

TEST_F(SqlEngineExtraTest,
       DistinctSetChainSpillPreservesFloatingPeersAndNulls) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE fp_set (i INT64, x FLOAT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO fp_set VALUES (1, NULL),(1, -0.0),(1, CAST('NaN' AS "
         "FLOAT64)),"
         "(1, 7.5),(1, 7.5),(2, CAST('NaN' AS FLOAT64)),(2, NULL),(3, 0.0)");
  const std::string united =
      "SELECT COUNT(*) FROM (SELECT x FROM fp_set WHERE i=1 "
      "UNION DISTINCT SELECT x FROM fp_set WHERE i=2 "
      "UNION DISTINCT SELECT x FROM fp_set WHERE i=3) AS d";
  const std::string removed =
      "SELECT x FROM fp_set WHERE i=1 EXCEPT DISTINCT "
      "SELECT x FROM fp_set WHERE i=2 EXCEPT DISTINCT "
      "SELECT x FROM fp_set WHERE i=3";

  auto& budget = ProcessMemoryBudget::Global();
  const bool forced = budget.AlwaysSpillEnabled();
  const ScopeExit reset([&] { budget.SetTestAlwaysSpill(forced); });
  for (bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    budget.SetTestAlwaysSpill(spill);

    ExpectScalar(united, Value(4));
    ExpectScalar(removed, Value(7.5));
  }
}

TEST_F(SqlEngineExtraTest, SetOperationRejectsNumericStringUnification) {
  auto run_status = [&](std::string_view sql) -> Status {
    auto res = engine_->Execute(*context_, sql);
    if (!res.HasValue()) {
      return res.GetStatus();
    }
    res.Value().Drain();
    return res.Value().GetStatus();
  };

  const Status int_str_distinct =
      run_status("SELECT 10 AS x UNION DISTINCT SELECT '10'");
  const Status int_str_all = run_status("SELECT 10 AS x UNION ALL SELECT '10'");
  const Status dbl_str =
      run_status("SELECT 1.0 AS x UNION DISTINCT SELECT '1'");
  auto int_dbl =
      engine_->Execute(*context_, "SELECT 1 AS x UNION ALL SELECT 1.5");

  EXPECT_FALSE(int_str_distinct.ok());
  EXPECT_FALSE(int_str_all.ok());
  EXPECT_FALSE(dbl_str.ok());
  ASSERT_TRUE(int_dbl.HasValue()) << engine_->LastError();
  EXPECT_EQ(int_dbl.Value().Collect(),
            (std::vector<Row>{Row({Value(1.0)}), Row({Value(1.5)})}));
  EXPECT_EQ(int_dbl.Value().GetStatus(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       RecursiveCteIterationLimitErrorIncludesNameAndDepth) {
  auto run_status = [&](std::string_view sql) -> Status {
    auto res = engine_->Execute(*context_, sql);
    if (!res.HasValue()) {
      return res.GetStatus();
    }
    res.Value().Drain();
    return res.Value().GetStatus();
  };

  const Status plain_limit = run_status(
      "WITH RECURSIVE runaway_cte AS ("
      "  SELECT 1 AS n UNION ALL SELECT n + 1 FROM runaway_cte WHERE n < 2000"
      ") SELECT COUNT(*) FROM runaway_cte");
  const Status depth_limit = run_status(
      "WITH RECURSIVE bounded_cte AS ("
      "  SELECT 1 AS n UNION ALL SELECT n + 1 FROM bounded_cte WHERE n < 2000"
      ") WITH DEPTH BETWEEN 0 AND 2000 SELECT COUNT(*) FROM bounded_cte");

  EXPECT_FALSE(plain_limit.ok());
  EXPECT_NE(plain_limit.GetMessage().find("runaway_cte"), std::string::npos);
  EXPECT_NE(plain_limit.GetMessage().find("1024"), std::string::npos);
  EXPECT_FALSE(depth_limit.ok());
  EXPECT_NE(depth_limit.GetMessage().find("bounded_cte"), std::string::npos);
  EXPECT_NE(depth_limit.GetMessage().find("2000"), std::string::npos);
  EXPECT_NE(depth_limit.GetMessage().find("1024"), std::string::npos);
}

TEST_F(SqlEngineExtraTest, PivotSupportsInListAliasesAndOuterAlias) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE pivot_alias_t (g INT64, q INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO pivot_alias_t VALUES (1, 1, 10), (1, 2, 20), (2, 1, 30)");

  auto res = engine_->Execute(
      *context_,
      "SELECT p.g, p.q1, p.q2 FROM ("
      "  SELECT g, q, v FROM pivot_alias_t"
      ") PIVOT(SUM(v) FOR q IN (1 AS q1, 2 AS q2)) AS p ORDER BY p.g");

  ASSERT_TRUE(res.HasValue()) << engine_->LastError();
  EXPECT_EQ(res.Value().Collect(),
            (std::vector<Row>{Row({Value(1), Value(10), Value(20)}),
                              Row({Value(2), Value(30), Value()})}));
}

TEST_F(SqlEngineExtraTest,
       TopLevelSetOperationLowersThroughPipelineWithoutMaterializing) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE setop_m1 (k INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE setop_m2 (k INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO setop_m1 VALUES (1), (2), (3), (4), (5), (6)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO setop_m2 VALUES (10), (20), (30)");

  auto explain = engine_->Execute(*context_,
                                  "EXPLAIN SELECT k FROM setop_m1 UNION "
                                  "ALL SELECT k FROM setop_m2 LIMIT 3");
  auto res = engine_->Execute(
      *context_,
      "SELECT k FROM setop_m1 UNION ALL SELECT k FROM setop_m2 LIMIT 3");

  ASSERT_TRUE(explain.HasValue()) << engine_->LastError();
  std::string plan_text;
  for (const Row& r : explain.Value().Collect()) {
    if (!r.values_.empty()) {
      plan_text += r.values_[0].AsString() + "\n";
    }
  }
  EXPECT_NE(plan_text.find("SetOperation"), std::string::npos) << plan_text;
  EXPECT_EQ(plan_text.find("ConstantExecutor"), std::string::npos) << plan_text;
  ASSERT_TRUE(res.HasValue()) << engine_->LastError();
  EXPECT_EQ(res.Value().Collect().size(), 3U);
}

TEST_F(SqlEngineExtraTest, StatementClockFunctionsAreConstantPerStatement) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE clock_scan (id INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO clock_scan "
         "SELECT x FROM UNNEST(GENERATE_ARRAY(1, 512)) AS x");

  auto res = engine_->Execute(
      *context_,
      "SELECT COUNT(*), COUNT(DISTINCT CURRENT_TIMESTAMP()), "
      "COUNT(DISTINCT CURRENT_DATETIME()), COUNT(DISTINCT CURRENT_DATE()), "
      "COUNT(DISTINCT CURRENT_DATETIME('Asia/Tokyo')) FROM clock_scan");
  auto consistent = engine_->Execute(
      *context_,
      "SELECT CURRENT_DATETIME('UTC') = "
      "EXTRACT(DATETIME FROM CURRENT_TIMESTAMP() AT TIME ZONE 'UTC')");

  ASSERT_TRUE(res.HasValue()) << engine_->LastError();
  EXPECT_EQ(res.Value().Collect(),
            (std::vector<Row>{
                Row({Value(512), Value(1), Value(1), Value(1), Value(1)})}));
  ASSERT_TRUE(consistent.HasValue()) << engine_->LastError();
  EXPECT_EQ(consistent.Value().Collect(),
            (std::vector<Row>{Row({Value(true)})}));
  auto invalid_tz =
      engine_->Execute(*context_, "SELECT CURRENT_DATE('No/SuchZone')");
  if (invalid_tz.HasValue()) {
    (void)invalid_tz.Value().Drain();
    EXPECT_FALSE(invalid_tz.Value().GetStatus().ok());
  }
}

TEST_F(SqlEngineExtraTest,
       TopLevelAtTimeZoneOperatorEvaluatesAndPreservesExtract) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE tz_ops (id INT64, ts VARCHAR, tz VARCHAR)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO tz_ops VALUES "
         "(1, '2026-01-02 03:04:05+00', 'Asia/Tokyo'), "
         "(2, '2026-01-02 03:04:05+00', 'America/New_York')");

  auto jst = engine_->Execute(
      *context_,
      "SELECT TIMESTAMP '2026-01-02 03:04:05' AT TIME ZONE 'Asia/Tokyo'");
  auto from_col = engine_->Execute(
      *context_,
      "SELECT ts AT TIME ZONE tz AS local_dt FROM tz_ops ORDER BY id");
  auto native_extract = engine_->Execute(
      *context_,
      "SELECT EXTRACT(HOUR FROM TIMESTAMP '2026-01-02 03:04:05' "
      "AT TIME ZONE 'Asia/Tokyo')");

  ASSERT_TRUE(jst.HasValue()) << engine_->LastError();
  EXPECT_EQ(
      jst.Value().Collect(),
      (std::vector<Row>{
          Row({Value::Datetime(*ParseDatetimeText("2026-01-02 12:04:05"))})}));
  ASSERT_TRUE(from_col.HasValue()) << engine_->LastError();
  EXPECT_EQ(
      from_col.Value().Collect(),
      (std::vector<Row>{
          Row({Value::Datetime(*ParseDatetimeText("2026-01-02 12:04:05"))}),
          Row({Value::Datetime(*ParseDatetimeText("2026-01-01 22:04:05"))})}));
  ASSERT_TRUE(native_extract.HasValue()) << engine_->LastError();
  EXPECT_EQ(native_extract.Value().Collect(),
            (std::vector<Row>{Row({Value(12)})}));
  auto bad_zone = engine_->Execute(
      *context_,
      "SELECT TIMESTAMP '2026-01-02 03:04:05' AT TIME ZONE 'No/SuchZone'");
  if (bad_zone.HasValue()) {
    (void)bad_zone.Value().Drain();
    EXPECT_FALSE(bad_zone.Value().GetStatus().ok());
  }
}

TEST_F(SqlEngineExtraTest, LimitWithTiesWithoutOrderByIsRejected) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE wt_a (k INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE wt_b (k INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO wt_a VALUES (1), (1)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO wt_b VALUES (2)");

  auto setop_literal = engine_->Execute(
      *context_, "SELECT 1 UNION ALL SELECT 2 LIMIT 1 WITH TIES");
  auto setop_table = engine_->Execute(
      *context_,
      "SELECT k FROM wt_a UNION ALL SELECT k FROM wt_b LIMIT 1 WITH TIES");
  auto plain_select = engine_->Execute(*context_, "SELECT 1 LIMIT 1 WITH TIES");
  auto ordered_setop =
      engine_->Execute(*context_,
                       "SELECT k FROM wt_a UNION ALL SELECT k FROM wt_b "
                       "ORDER BY k LIMIT 1 WITH TIES");

  EXPECT_EQ(setop_literal.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(setop_table.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(plain_select.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_TRUE(ordered_setop.HasValue()) << engine_->LastError();
  EXPECT_EQ(ordered_setop.Value().Collect(),
            (std::vector<Row>{Row({Value(1)}), Row({Value(1)})}));
}

TEST_F(SqlEngineExtraTest, UpdateFromMultiMatchReportsUpdateNotMerge) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE uf_t (id INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE uf_s (id INT64, v INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO uf_t VALUES (1, 10)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO uf_s VALUES (1, 20), (1, 30)");

  auto res = engine_->Execute(
      *context_,
      "UPDATE uf_t SET v = uf_s.v FROM uf_s WHERE uf_t.id = uf_s.id");

  ASSERT_FALSE(res.HasValue());
  const std::string err = engine_->LastError().empty()
                              ? res.GetStatus().GetMessage()
                              : engine_->LastError();
  EXPECT_NE(err.find("UPDATE ... FROM"), std::string::npos) << err;
  EXPECT_EQ(err.find("MERGE"), std::string::npos) << err;
}

TEST_F(SqlEngineExtraTest, PlanOptToggleBitsTrackExecEngineAndSiblingFusion) {
  ScopedEnvVar restore_engine("TINYLAMB_EXEC_ENGINE", nullptr);
  ScopedEnvVar restore_fuse("TINYLAMB_FUSE_SIBLING_AGG", nullptr);
  ScopedEnvVar restore_split("TINYLAMB_DISABLE_SPLIT_JOIN", nullptr);
  const uint64_t baseline = CurrentPlanOptToggleBits();

  // TINYLAMB_EXEC_ENGINE=legacy and TINYLAMB_DISABLE_SPLIT_JOIN are retired.
  ::tinylamb::platform::SetEnv("TINYLAMB_EXEC_ENGINE", "legacy", 1);
  const uint64_t with_legacy = CurrentPlanOptToggleBits();
  ::tinylamb::platform::UnsetEnv("TINYLAMB_EXEC_ENGINE");
  ::tinylamb::platform::SetEnv("TINYLAMB_FUSE_SIBLING_AGG", "0", 1);
  const uint64_t with_no_fuse = CurrentPlanOptToggleBits();
  ::tinylamb::platform::UnsetEnv("TINYLAMB_FUSE_SIBLING_AGG");
  ::tinylamb::platform::SetEnv("TINYLAMB_DISABLE_SPLIT_JOIN", "1", 1);
  const uint64_t with_no_split = CurrentPlanOptToggleBits();

  EXPECT_EQ(with_legacy, baseline);
  EXPECT_EQ(with_no_split, baseline);
  EXPECT_NE(with_no_fuse, baseline);
}

TEST_F(SqlEngineExtraTest, SessionLocalDefinitionsBypassPlanAndTemplateCaches) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE sl_base (id INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO sl_base VALUES (1), (2)");
  ASSERT_EQ(context_->txn_.PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  RunSql(engine_.get(), context_.get(), "CREATE TEMP TABLE sl_tmp (id INT64)");
  const uint64_t hits_before =
      PlanCacheStats().template_hits.load(std::memory_order_relaxed);
  const uint64_t fills_before =
      PlanCacheStats().template_fills.load(std::memory_order_relaxed);

  const auto r1 = RunSql(engine_.get(), context_.get(),
                         "SELECT id FROM sl_base WHERE id = 1");
  const auto r2 = RunSql(engine_.get(), context_.get(),
                         "SELECT id FROM sl_base WHERE id = 2");

  EXPECT_EQ(r1, (std::vector<Row>{Row({Value(1)})}));
  EXPECT_EQ(r2, (std::vector<Row>{Row({Value(2)})}));
  EXPECT_EQ(PlanCacheStats().template_hits.load(std::memory_order_relaxed),
            hits_before);
  EXPECT_EQ(PlanCacheStats().template_fills.load(std::memory_order_relaxed),
            fills_before);
  RunSql(engine_.get(), context_.get(), "DROP TABLE sl_tmp");
}

TEST_F(SqlEngineExtraTest, VectorSearchComputedColumnTypesAndPositiveTopK) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE vs_types (id INT64, v VECTOR(2))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO vs_types VALUES (1, CAST('[1,0]' AS VECTOR(2))), "
         "(2, CAST('[0,1]' AS VECTOR(2)))");
  RunSql(engine_.get(), context_.get(),
         "CREATE VECTOR INDEX vs_types_idx ON vs_types(v)");

  auto ok_res = engine_->Execute(
      *context_,
      "SELECT id, cosine_distance(v, CAST('[1,0]' AS VECTOR(2))) AS d, "
      "id + 1 AS next_id, CAST('[0,1]' AS VECTOR(2)) AS q "
      "FROM VECTOR_SEARCH(TABLE vs_types, 'v', CAST('[1,0]' AS VECTOR(2)), "
      "top_k => 2)");
  ASSERT_TRUE(ok_res.HasValue()) << engine_->LastError();
  const auto types = ok_res.Value().ColumnTypes();
  const auto cols = ok_res.Value().Columns();
  auto zero_k =
      engine_->Execute(*context_,
                       "SELECT id FROM VECTOR_SEARCH(TABLE vs_types, 'v', "
                       "CAST('[1,0]' AS VECTOR(2)), 0)");

  ASSERT_EQ(types.size(), 4U);
  EXPECT_EQ(types[0], ValueType::kInt64);
  EXPECT_EQ(types[1], ValueType::kDouble);
  EXPECT_EQ(types[2], ValueType::kInt64);
  EXPECT_EQ(types[3], ValueType::kBytes);
  ASSERT_EQ(cols.size(), 4U);
  EXPECT_TRUE(cols[3].IsVector());
  EXPECT_EQ(cols[3].VectorDimension(), 2U);
  EXPECT_FALSE(zero_k.HasValue());
  EXPECT_EQ(zero_k.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST_F(SqlEngineExtraTest, BacktickDottedTableAndColumnIdentifiers) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE `weird.name` (`a.b` INT64, c INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO `weird.name` VALUES (5, 9)");

  const auto star_rows =
      RunSql(engine_.get(), context_.get(), "SELECT * FROM `weird.name`");
  const auto col_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT `a.b`, `weird.name`.c FROM `weird.name` WHERE `a.b` = 5");

  EXPECT_EQ(star_rows, (std::vector<Row>{Row({Value(5), Value(9)})}));
  EXPECT_EQ(col_rows, (std::vector<Row>{Row({Value(5), Value(9)})}));
  RunSql(engine_.get(), context_.get(), "DROP TABLE `weird.name`");
}

TEST_F(SqlEngineExtraTest, LimitAllReturnsAllRowsWithOptionalOffset) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE lim_all_t (a INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO lim_all_t VALUES (1), (2), (3)");

  const auto all_rows = RunSql(engine_.get(), context_.get(),
                               "SELECT a FROM lim_all_t ORDER BY a LIMIT ALL");
  const auto offset_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT a FROM lim_all_t ORDER BY a LIMIT ALL OFFSET 1");

  EXPECT_EQ(all_rows, (std::vector<Row>{Row({Value(1)}), Row({Value(2)}),
                                        Row({Value(3)})}));
  EXPECT_EQ(offset_rows, (std::vector<Row>{Row({Value(2)}), Row({Value(3)})}));
}

TEST_F(SqlEngineExtraTest, NotExistsErrorsIncludeObjectNames) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE err_obj_t (a INT64)");

  auto drop_missing = engine_->Execute(*context_, "DROP TABLE nosuch_tbl");
  auto col_missing =
      engine_->Execute(*context_, "SELECT nosuch_col FROM err_obj_t");
  auto qual_col_missing = engine_->Execute(
      *context_, "SELECT err_obj_t.nosuch_qcol FROM err_obj_t");
  auto rel_missing =
      engine_->Execute(*context_, "SELECT nosuch_rel.a FROM err_obj_t");
  auto star_rel_missing =
      engine_->Execute(*context_, "SELECT nosuch_star.* FROM err_obj_t");

  ASSERT_FALSE(drop_missing.HasValue());
  EXPECT_EQ(drop_missing.GetStatus(), Status::kNotExists);
  EXPECT_NE(drop_missing.GetStatus().GetMessage().find("nosuch_tbl"),
            std::string::npos)
      << drop_missing.GetStatus().GetMessage();

  ASSERT_FALSE(col_missing.HasValue());
  EXPECT_EQ(col_missing.GetStatus(), Status::kNotExists);
  EXPECT_NE(col_missing.GetStatus().GetMessage().find("nosuch_col"),
            std::string::npos)
      << col_missing.GetStatus().GetMessage();

  ASSERT_FALSE(qual_col_missing.HasValue());
  EXPECT_EQ(qual_col_missing.GetStatus(), Status::kNotExists);
  EXPECT_NE(qual_col_missing.GetStatus().GetMessage().find("nosuch_qcol"),
            std::string::npos)
      << qual_col_missing.GetStatus().GetMessage();

  ASSERT_FALSE(rel_missing.HasValue());
  EXPECT_EQ(rel_missing.GetStatus(), Status::kNotExists);
  EXPECT_NE(rel_missing.GetStatus().GetMessage().find("nosuch_rel"),
            std::string::npos)
      << rel_missing.GetStatus().GetMessage();

  ASSERT_FALSE(star_rel_missing.HasValue());
  EXPECT_EQ(star_rel_missing.GetStatus(), Status::kNotExists);
  EXPECT_NE(star_rel_missing.GetStatus().GetMessage().find("nosuch_star"),
            std::string::npos)
      << star_rel_missing.GetStatus().GetMessage();
}

namespace {

std::string ExplainText(SqlEngine* engine, TransactionContext* context,
                        const std::string& sql) {
  std::string out;
  for (const Row& row : RunSql(engine, context, sql)) {
    if (!out.empty()) {
      out += '\n';
    }
    out += row[0].AsString();
  }
  return out;
}

double ExtractExplainMetricMs(const std::string& plan, std::string_view label) {
  const size_t pos = plan.find(label);
  if (pos == std::string::npos) {
    return -1.0;
  }
  const size_t start = pos + label.size();
  const size_t end = plan.find(" ms", start);
  if (end == std::string::npos) {
    return -1.0;
  }
  return std::stod(plan.substr(start, end - start));
}

}  // namespace

TEST_F(SqlEngineExtraTest,
       ExplainPlanningTimeIncludesSqlParseTimeAndBypassesTemplateCache) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE exp_parse_t (a INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO exp_parse_t VALUES (1)");
  RunSql(engine_.get(), context_.get(),
         "SELECT a FROM exp_parse_t WHERE a = 1");

  const uint64_t hits_before =
      PlanCacheStats().template_hits.load(std::memory_order_relaxed);
  const std::string plan = ExplainText(
      engine_.get(), context_.get(),
      "EXPLAIN SELECT /* cold_parse_38619 */ a FROM exp_parse_t WHERE a = 2");
  const uint64_t hits_after =
      PlanCacheStats().template_hits.load(std::memory_order_relaxed);
  const double planning_ms = ExtractExplainMetricMs(plan, "Planning Time: ");

  EXPECT_EQ(hits_after, hits_before);
  EXPECT_GT(planning_ms, 0.0) << plan;
}

TEST_F(SqlEngineExtraTest,
       ExplainAnalyzeAttributesEagerCteAndSetOpExecutionToExecutionTime) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE exp_eager_t (id INT64, v INT64)");
  std::string values;
  for (int i = 1; i <= 200; ++i) {
    if (i > 1) {
      values += ", ";
    }
    values += "(" + std::to_string(i) + ", " + std::to_string(i * 10) + ")";
  }
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO exp_eager_t VALUES " + values);

  const std::string cte_plan = ExplainText(
      engine_.get(), context_.get(),
      "EXPLAIN ANALYZE WITH c AS (SELECT id, v FROM exp_eager_t WHERE v > 0) "
      "SELECT a.id, b.id FROM c a JOIN c b ON a.id = b.id");
  const double cte_planning_ms =
      ExtractExplainMetricMs(cte_plan, "Planning Time: ");
  const double cte_execution_ms =
      ExtractExplainMetricMs(cte_plan, "Execution Time: ");

  const std::string setop_plan =
      ExplainText(engine_.get(), context_.get(),
                  "EXPLAIN ANALYZE SELECT id FROM exp_eager_t UNION ALL "
                  "SELECT id FROM exp_eager_t");
  const double setop_planning_ms =
      ExtractExplainMetricMs(setop_plan, "Planning Time: ");
  const double setop_execution_ms =
      ExtractExplainMetricMs(setop_plan, "Execution Time: ");

  EXPECT_NE(cte_plan.find("Actual Rows: 200"), std::string::npos) << cte_plan;
  EXPECT_GE(cte_planning_ms, 0.0) << cte_plan;
  EXPECT_GT(cte_execution_ms, 0.0) << cte_plan;
  EXPECT_NE(setop_plan.find("Actual Rows: 400"), std::string::npos)
      << setop_plan;
  EXPECT_GE(setop_planning_ms, 0.0) << setop_plan;
  EXPECT_GT(setop_execution_ms, 0.0) << setop_plan;
}

TEST_F(SqlEngineExtraTest,
       ExplainCascadesEmitsEstimatedRowsAndSurfacesOptimizerFallbackReason) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE exp_c1 (a INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE exp_c2 (b INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE exp_c3 (c INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO exp_c1 VALUES (1), (2), (3)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO exp_c2 VALUES (1), (2), (3)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO exp_c3 VALUES (1), (2), (3)");
  RunSql(engine_.get(), context_.get(), "ANALYZE exp_c1");
  RunSql(engine_.get(), context_.get(), "ANALYZE exp_c2");
  RunSql(engine_.get(), context_.get(), "ANALYZE exp_c3");

  const std::string cascades_plan =
      ExplainText(engine_.get(), context_.get(),
                  "EXPLAIN SELECT * FROM exp_c1, exp_c2, exp_c3");
  const std::string fallback_plan =
      ExplainText(engine_.get(), context_.get(),
                  "EXPLAIN SELECT exp_c1.a, exp_c2.b FROM exp_c1 LEFT JOIN "
                  "exp_c2 ON 1 = 2");

  EXPECT_NE(cascades_plan.find("Applied rules:"), std::string::npos)
      << cascades_plan;
  EXPECT_NE(cascades_plan.find("Estimated rows: rows~27"), std::string::npos)
      << cascades_plan;
  EXPECT_NE(fallback_plan.find("BatchNestedLoopJoin"), std::string::npos)
      << fallback_plan;
  EXPECT_NE(fallback_plan.find("Estimated rows: rows~3"), std::string::npos)
      << fallback_plan;
  EXPECT_NE(fallback_plan.find("Planning Time:"), std::string::npos)
      << fallback_plan;
}

TEST_F(SqlEngineExtraTest,
       SubNanosecondTimestampsAgreeAcrossLiteralCastComparisonAndDistinct) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE ts_subns (x TIMESTAMP)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ts_subns VALUES "
         "(TIMESTAMP '2026-01-01 00:00:00.123456789123+00'), "
         "(TIMESTAMP '2026-01-01 00:00:00.123456789+00'), "
         "(CAST('2026-01-01 00:00:00.123456789999+00' AS TIMESTAMP))");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE ts_raw_str (s STRING)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ts_raw_str VALUES "
         "('2026-01-01 00:00:00.123456789123'), "
         "('2026-01-01 00:00:00.123456789')");

  const std::vector<Row> ts_eq =
      RunSql(engine_.get(), context_.get(),
             "SELECT TIMESTAMP '2026-01-01 00:00:00.123456789123+00' = "
             "TIMESTAMP '2026-01-01 00:00:00.123456789+00', "
             "TIMESTAMP '2026-01-01 00:00:00.5+00' = "
             "TIMESTAMP '2026-01-01 00:00:00.500000+00'");
  const std::vector<Row> ts_distinct =
      RunSql(engine_.get(), context_.get(),
             "SELECT COUNT(DISTINCT x), COUNT(*) FROM ts_subns");
  const std::vector<Row> ts_grouped =
      RunSql(engine_.get(), context_.get(),
             "SELECT x, COUNT(*) FROM ts_subns GROUP BY x");
  const std::vector<Row> frac_distinct =
      RunSql(engine_.get(), context_.get(),
             "SELECT COUNT(DISTINCT t) FROM UNNEST(["
             "TIMESTAMP '2026-01-01 00:00:00.5+00', "
             "TIMESTAMP '2026-01-01 00:00:00.500+00', "
             "TIMESTAMP '2026-01-01 00:00:00.500000+00']) AS t");
  const std::vector<Row> raw_str_check = RunSql(
      engine_.get(), context_.get(),
      "SELECT COUNT(DISTINCT s), "
      "('2026-01-01 00:00:00.123456789123' = '2026-01-01 00:00:00.123456789') "
      "FROM ts_raw_str");

  ASSERT_EQ(ts_eq.size(), 1U);
  EXPECT_EQ(ts_eq[0][0], Value(true));
  EXPECT_EQ(ts_eq[0][1], Value(true));
  ASSERT_EQ(ts_distinct.size(), 1U);
  EXPECT_EQ(ts_distinct[0][0], Value(int64_t{1}));
  EXPECT_EQ(ts_distinct[0][1], Value(int64_t{3}));
  ASSERT_EQ(ts_grouped.size(), 1U);
  EXPECT_EQ(ts_grouped[0][0], Value::Timestamp(*ParseTimestampText(
                                  "2026-01-01 00:00:00.123456789+00")));
  EXPECT_EQ(ts_grouped[0][1], Value(int64_t{3}));
  ASSERT_EQ(frac_distinct.size(), 1U);
  EXPECT_EQ(frac_distinct[0][0], Value(int64_t{1}));
  ASSERT_EQ(raw_str_check.size(), 1U);
  EXPECT_EQ(raw_str_check[0][0], Value(int64_t{2}));
  EXPECT_EQ(raw_str_check[0][1], Value(false));
}

TEST_F(SqlEngineExtraTest, StructArrayAggCastDateStarPreservesArrayDateType) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TEMP AGGREGATE FUNCTION BunchOfArgsDate(a ANY TYPE) AS ("
         "STRUCT(ARRAY_AGG(a) AS aarr, COUNT(a) AS acount, "
         "MIN(a) AS amin, MAX(a) AS amax))");

  const std::vector<Row> rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT BunchOfArgsDate(CAST(e AS DATE)).* "
             "FROM UNNEST(['2020-01-01', '2000-02-02', '2022-03-03']) AS e");

  ASSERT_EQ(rows.size(), 1U);
  ASSERT_EQ(rows[0].values_.size(), 4U);
  EXPECT_EQ(rows[0][0].type, ValueType::kArray);
  EXPECT_EQ(rows[0][0].ArrayElementSqlType(), "DATE");
  ASSERT_EQ(rows[0][0].ArrayElements().size(), 3U);
  for (const Value& elem : rows[0][0].ArrayElements()) {
    EXPECT_EQ(elem.type, ValueType::kDate);
  }
  EXPECT_EQ(rows[0][1], Value(int64_t{3}));
  EXPECT_EQ(rows[0][2].type, ValueType::kDate);
  EXPECT_EQ(rows[0][2].AsString(), "2000-02-02");
  EXPECT_EQ(rows[0][3].type, ValueType::kDate);
  EXPECT_EQ(rows[0][3].AsString(), "2022-03-03");
}

TEST_F(SqlEngineExtraTest, TimeFunctionsJsonExistsAndUtf8LeftRightSql) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t_time_fn (id INT64, t STRING, delta INT64, j STRING)");
  RunSql(engine_.get(), context_.get(),
         R"(INSERT INTO t_time_fn VALUES
              (1, '23:30:00', 2, '{"a": null, "b": [1, 2]}'),
              (2, '00:15:30.500000', -1, '{"b": 42}'))");

  const std::vector<Row> time_rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT "
      "TIME_ADD(TIME '23:30:00', INTERVAL 2 HOUR), "
      "TIME_SUB(TIME '00:15:00', INTERVAL 30 MINUTE), "
      "TIME_ADD(TIME '23:59:59.500000', INTERVAL 600 MILLISECOND), "
      "TIME_DIFF(TIME '15:30:00', TIME '14:35:00', HOUR), "
      "TIME_DIFF(TIME '10:00:01.500', TIME '10:00:00.600', MILLISECOND), "
      "TIME_TRUNC(TIME '15:30:45.123456', HOUR), "
      "TIME_TRUNC(TIME '15:30:45.123456', MINUTE), "
      "TIME_TRUNC(TIME '15:30:45.123456', SECOND), "
      "FORMAT_TIME('%R', TIME '15:30:00'), "
      "FORMAT_TIME('%H:%M:%E3S', TIME '15:30:05.123456'), "
      "PARSE_TIME('%I:%M:%S %p', '02:23:38 PM'), "
      "PARSE_TIME('%H:%M:%E6S', '15:30:45.123456')");

  const auto tm = [](std::string_view s) {
    return Value::TimeFromNanos(*ParseTimeText(s));
  };
  ASSERT_EQ(time_rows.size(), 1U);
  EXPECT_EQ(time_rows[0][0], tm("01:30:00"));
  EXPECT_EQ(time_rows[0][1], tm("23:45:00"));
  EXPECT_EQ(time_rows[0][2], tm("00:00:00.100"));
  EXPECT_EQ(time_rows[0][3], Value(int64_t{1}));
  EXPECT_EQ(time_rows[0][4], Value(int64_t{900}));
  EXPECT_EQ(time_rows[0][5], tm("15:00:00"));
  EXPECT_EQ(time_rows[0][6], tm("15:30:00"));
  EXPECT_EQ(time_rows[0][7], tm("15:30:45"));
  EXPECT_EQ(time_rows[0][8], Value("15:30"));
  EXPECT_EQ(time_rows[0][9], Value("15:30:05.123"));
  EXPECT_EQ(time_rows[0][10], tm("14:23:38"));
  EXPECT_EQ(time_rows[0][11], tm("15:30:45.123456"));

  const std::vector<Row> col_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT id, TIME_ADD(t, INTERVAL delta HOUR), "
             "TIME_DIFF(t, TIME '12:00:00', HOUR), "
             "TIME_TRUNC(t, MINUTE), "
             "JSON_EXISTS(j, '$.a'), JSON_EXISTS(j, '$.b'), "
             "JSON_EXISTS(j, '$.missing') "
             "FROM t_time_fn ORDER BY id");

  ASSERT_EQ(col_rows.size(), 2U);
  EXPECT_EQ(col_rows[0][1], tm("01:30:00"));
  EXPECT_EQ(col_rows[0][2], Value(int64_t{11}));
  EXPECT_EQ(col_rows[0][3], tm("23:30:00"));
  EXPECT_EQ(col_rows[0][4], Value(true));
  EXPECT_EQ(col_rows[0][5], Value(true));
  EXPECT_EQ(col_rows[0][6], Value(false));
  EXPECT_EQ(col_rows[1][1], tm("23:15:30.500"));
  EXPECT_EQ(col_rows[1][2], Value(int64_t{-12}));
  EXPECT_EQ(col_rows[1][3], tm("00:15:00"));
  EXPECT_EQ(col_rows[1][4], Value(false));
  EXPECT_EQ(col_rows[1][5], Value(true));
  EXPECT_EQ(col_rows[1][6], Value(false));

  const std::vector<Row> str_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT UTF8_LEFT('あいうえお', 3), UTF8_RIGHT('あいうえお', 2), "
             "JSON_EXISTS(NULL, '$.a'), JSON_EXISTS('{\"a\": 1}', NULL)");

  ASSERT_EQ(str_rows.size(), 1U);
  EXPECT_EQ(str_rows[0][0], Value("あいう"));
  EXPECT_EQ(str_rows[0][1], Value("えお"));
  EXPECT_TRUE(str_rows[0][2].IsNull());
  EXPECT_TRUE(str_rows[0][3].IsNull());

  EXPECT_THROW(RunSql(engine_.get(), context_.get(),
                      "SELECT JSON_EXISTS('{\"a\": 1}', 'bad_path')"),
               std::exception);
  EXPECT_THROW(RunSql(engine_.get(), context_.get(),
                      "SELECT TIME_ADD(TIME '10:00:00', INTERVAL 1 DAY)"),
               std::exception);
  EXPECT_THROW(RunSql(engine_.get(), context_.get(),
                      "SELECT TIME_TRUNC(TIME '10:00:00', DAY)"),
               std::exception);
}

TEST_F(SqlEngineExtraTest,
       UpdateStructFieldDefaultResolvesToNullNotSiblingColumnDefault) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE upd_sf_def (id INT64, f INT64 DEFAULT 99, s STRING)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO upd_sf_def VALUES (1, 10, STRUCT(42 AS f))");

  RunSql(engine_.get(), context_.get(),
         "UPDATE upd_sf_def SET s.f = DEFAULT WHERE id = 1");
  const auto after_struct_default =
      RunSql(engine_.get(), context_.get(),
             "SELECT f, s.f FROM upd_sf_def WHERE id = 1");

  ASSERT_EQ(after_struct_default.size(), 1U);
  EXPECT_EQ(after_struct_default[0][0], Value(int64_t{10}));
  EXPECT_TRUE(after_struct_default[0][1].IsNull());

  RunSql(engine_.get(), context_.get(),
         "UPDATE upd_sf_def SET upd_sf_def.f = DEFAULT WHERE id = 1");
  const auto after_plain_default = RunSql(
      engine_.get(), context_.get(), "SELECT f FROM upd_sf_def WHERE id = 1");

  ASSERT_EQ(after_plain_default.size(), 1U);
  EXPECT_EQ(after_plain_default[0][0], Value(int64_t{99}));
}

TEST_F(SqlEngineExtraTest, ParseExplainAndAnalyzeUseAsciiCaseFolding) {
  const auto c_explain =
      RunSql(engine_.get(), context_.get(), "explain select 1");
  EXPECT_FALSE(c_explain.empty());
  const auto c_pipeline =
      RunSql(engine_.get(), context_.get(), "explain (pipeline) select 1");
  EXPECT_FALSE(c_pipeline.empty());

  if (const ScopedTestLocale turkish("tr_TR.UTF-8"); turkish.Active()) {
    const auto tr_explain =
        RunSql(engine_.get(), context_.get(), "explain select 1");
    const auto tr_analyze =
        RunSql(engine_.get(), context_.get(), "explain analyze select 1");
    const auto tr_pipeline =
        RunSql(engine_.get(), context_.get(), "explain (pipeline) select 1");

    EXPECT_FALSE(tr_explain.empty());
    EXPECT_FALSE(tr_analyze.empty());
    EXPECT_FALSE(tr_pipeline.empty());
  }
}

TEST_F(SqlEngineExtraTest, StatementClockFolderPinsCtasAndStarReplace) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE clock_src (id INT64, ts STRING)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO clock_src VALUES (1, 'a'), (2, 'b'), (3, 'c')");

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE clock_ctas AS "
         "SELECT CURRENT_TIMESTAMP() AS ts, id FROM clock_src");
  const auto ctas_distinct =
      RunSql(engine_.get(), context_.get(),
             "SELECT COUNT(DISTINCT ts) FROM clock_ctas");
  const uint64_t fills_before =
      PlanCacheStats().fills.load(std::memory_order_relaxed);
  const auto replace_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT * REPLACE(CURRENT_TIMESTAMP() AS ts) FROM clock_src");
  const uint64_t fills_after =
      PlanCacheStats().fills.load(std::memory_order_relaxed);

  EXPECT_EQ(ctas_distinct, (std::vector<Row>{Row({Value(int64_t{1})})}));
  ASSERT_EQ(replace_rows.size(), 3U);
  EXPECT_EQ(replace_rows[0][1], replace_rows[1][1]);
  EXPECT_EQ(replace_rows[1][1], replace_rows[2][1]);
  // StatementClockFolder sets dml_fold_applied_ when it folds * REPLACE,
  // keeping the pinned timestamp out of the compiled-plan cache.
  EXPECT_EQ(fills_after, fills_before);
}

TEST_F(SqlEngineExtraTest, SafeAnalyticFunctionsExecute) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE safe_win_t (id INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO safe_win_t VALUES (1, 10), (2, 20), (3, 30)");

  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT id, SAFE.SUM(v) OVER (ORDER BY id), "
                           "SAFE.MEDIAN(v) OVER (PARTITION BY 1) "
                           "FROM safe_win_t ORDER BY id");

  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][1], Value(int64_t{10}));
  EXPECT_EQ(rows[1][1], Value(int64_t{30}));
  EXPECT_EQ(rows[2][1], Value(int64_t{60}));
  EXPECT_DOUBLE_EQ(rows[0][2].AsDouble(), 20.0);
}

TEST_F(SqlEngineExtraTest, NotEnforcedPkAndFkAllowDuplicatesAndOrphans) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE pk_ne (k INT64 PRIMARY KEY NOT ENFORCED)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO pk_ne VALUES (1), (1)");
  const auto pk_rows =
      RunSql(engine_.get(), context_.get(), "SELECT COUNT(*) FROM pk_ne");

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE p_ne (id INT64 PRIMARY KEY)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE c_ne (pid INT64 REFERENCES p_ne(id) NOT ENFORCED)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE c_ne2 (pid INT64, FOREIGN KEY (pid) REFERENCES p_ne(id) "
         "NOT ENFORCED)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO c_ne VALUES (999)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO c_ne2 VALUES (999)");
  const auto fk_rows =
      RunSql(engine_.get(), context_.get(), "SELECT pid FROM c_ne");
  const auto fk2_rows =
      RunSql(engine_.get(), context_.get(), "SELECT pid FROM c_ne2");

  EXPECT_EQ(pk_rows, (std::vector<Row>{Row({Value(int64_t{2})})}));
  EXPECT_EQ(fk_rows, (std::vector<Row>{Row({Value(int64_t{999})})}));
  EXPECT_EQ(fk2_rows, (std::vector<Row>{Row({Value(int64_t{999})})}));
}

TEST_F(SqlEngineExtraTest, DropViewIfExistsHandlesMissingCleanly) {
  auto ok =
      engine_->Execute(*context_, "DROP VIEW IF EXISTS missing_view_3554");
  auto missing = engine_->Execute(*context_, "DROP VIEW missing_view_3554");

  ASSERT_TRUE(ok.HasValue()) << engine_->LastError();
  ok.Value().Drain();
  EXPECT_EQ(ok.Value().GetStatus(), Status::kSuccess);
  ASSERT_FALSE(missing.HasValue());
  EXPECT_EQ(missing.GetStatus(), Status::kNotExists);
}

TEST_F(SqlEngineExtraTest, ForeignKeyReferencedByCheckUsesAsciiLowering) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ITEM (id INT64 PRIMARY KEY)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE item_child (pid INT64 REFERENCES item(id))");
  RunSql(engine_.get(), context_.get(), "INSERT INTO ITEM VALUES (1)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO item_child VALUES (1)");
  ASSERT_EQ(context_->txn_.PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  auto del_c = engine_->Execute(*context_, "DELETE FROM ITEM WHERE id = 1");
  ASSERT_TRUE(del_c.HasValue()) << engine_->LastError();
  del_c.Value().Drain();
  EXPECT_EQ(del_c.Value().GetStatus(), Status::kConflicts);

  if (const ScopedTestLocale turkish("tr_TR.UTF-8"); turkish.Active()) {
    auto del_tr = engine_->Execute(*context_, "DELETE FROM ITEM WHERE id = 1");
    ASSERT_TRUE(del_tr.HasValue()) << engine_->LastError();
    del_tr.Value().Drain();
    EXPECT_EQ(del_tr.Value().GetStatus(), Status::kConflicts);
  }
}

TEST_F(SqlEngineExtraTest, DeferUniqueDimJoinPreservesStringAggDelimiter) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dim_39373 (id INT64 PRIMARY KEY, c1 STRING, c2 STRING)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE fact_39373 (dim_id INT64, v STRING)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO dim_39373 VALUES (1, 'alpha', 'beta')");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO fact_39373 VALUES (1, 'x'), (1, 'y')");

  const auto rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT d.c1, d.c2, STRING_AGG(f.v, ';') "
             "FROM fact_39373 f JOIN dim_39373 d ON f.dim_id = d.id "
             "GROUP BY d.id, d.c1, d.c2");

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value("alpha"));
  EXPECT_EQ(rows[0][1], Value("beta"));
  const std::string agg(rows[0][2].value.varchar_value);
  EXPECT_TRUE(agg == "x;y" || agg == "y;x") << agg;
}

TEST_F(SqlEngineExtraTest, SplitScalarAvgOverUnionAllRespectsLateralQualifier) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE o_39374 (id INT64, z INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE t1_39374 (x INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE t2_39374 (x INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO o_39374 VALUES (1, 10)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO t1_39374 VALUES (1)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO t2_39374 VALUES (1)");

  const auto rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT o.id, s.a "
             "FROM o_39374 o, "
             "LATERAL (SELECT AVG(o.z + u.v) AS a "
             "         FROM (SELECT 1 AS v, 100 AS z FROM t1_39374 "
             "               UNION ALL "
             "               SELECT 2 AS v, 200 AS z FROM t2_39374) u) s");

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_NEAR(rows[0][1].value.double_value, 11.5, 1e-9);
}

TEST_F(SqlEngineExtraTest,
       GroupedHavingAndGroupByPreferBaseColumnsOverAliases) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t_39423 (a INT64, b INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO t_39423 VALUES (1, 100), (2, 1)");

  const auto having_rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT b AS a, COUNT(*) AS c FROM t_39423 GROUP BY t_39423.a, t_39423.b "
      "HAVING a > 1");

  ASSERT_EQ(having_rows.size(), 1U);
  EXPECT_EQ(having_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(having_rows[0][1], Value(int64_t{1}));

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t_39424 (a INT64, b INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO t_39424 VALUES (1, 10), (1, 20), (2, 10)");

  const auto gb_rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT MAX(b) AS a, COUNT(*) AS c FROM t_39424 GROUP BY a ORDER BY c");

  ASSERT_EQ(gb_rows.size(), 2U);
  EXPECT_EQ(gb_rows[0][0], Value(int64_t{10}));
  EXPECT_EQ(gb_rows[0][1], Value(int64_t{1}));
  EXPECT_EQ(gb_rows[1][0], Value(int64_t{20}));
  EXPECT_EQ(gb_rows[1][1], Value(int64_t{2}));
}

TEST_F(SqlEngineExtraTest, SimpleCaseBetweenSubqueryAndLikeAnyEvaluateOnce) {
  const auto case_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT CASE (SELECT 2) WHEN 1 THEN 'one' WHEN 2 THEN 'two' "
             "ELSE 'other' END");
  const auto between_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT (SELECT RAND()) BETWEEN 0.0 AND 1.0");
  const auto like_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT (SELECT 'alpha') LIKE ANY ('a%', 'b%')");

  ASSERT_EQ(case_rows.size(), 1U);
  EXPECT_EQ(case_rows[0][0], Value("two"));
  ASSERT_EQ(between_rows.size(), 1U);
  EXPECT_EQ(between_rows[0][0], Value(true));
  ASSERT_EQ(like_rows.size(), 1U);
  EXPECT_EQ(like_rows[0][0], Value(true));
}

TEST_F(SqlEngineExtraTest,
       FieldPathPrePassCoversAggregateExtrasQualifyAndOrderBy) {
  const std::string cte =
      "WITH t_39455 AS ("
      "  SELECT 1 AS id, STRUCT(20 AS ts, STRUCT(2 AS b) AS a) AS v "
      "  UNION ALL "
      "  SELECT 2 AS id, STRUCT(10 AS ts, STRUCT(1 AS b) AS a) AS v"
      ") ";

  const auto agg_rows =
      RunSql(engine_.get(), context_.get(),
             cte + "SELECT ARRAY_AGG(id ORDER BY v.ts) FROM t_39455");
  const auto qualify_rows =
      RunSql(engine_.get(), context_.get(),
             cte +
                 "SELECT v.a.b FROM t_39455 QUALIFY "
                 "ROW_NUMBER() OVER (ORDER BY v.a.b) = 1");
  const auto order_rows =
      RunSql(engine_.get(), context_.get(),
             cte + "SELECT v.ts FROM t_39455 ORDER BY v.ts");

  ASSERT_EQ(agg_rows.size(), 1U);
  EXPECT_EQ(agg_rows[0][0].AsString(), "ARRAY<INT64>[2, 1]");
  ASSERT_EQ(qualify_rows.size(), 1U);
  EXPECT_EQ(qualify_rows[0][0], Value(int64_t{1}));
  ASSERT_EQ(order_rows.size(), 2U);
  EXPECT_EQ(order_rows[0][0], Value(int64_t{10}));
  EXPECT_EQ(order_rows[1][0], Value(int64_t{20}));
}

TEST_F(SqlEngineExtraTest, PivotOnViewAndDmlSourcesIsNotDropped) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE src_39469 (id INT64, k STRING, x INT64)");
  RunSql(
      engine_.get(), context_.get(),
      "INSERT INTO src_39469 VALUES (1, 'a', 10), (1, 'a', 5), (1, 'b', 99)");
  RunSql(engine_.get(), context_.get(),
         "CREATE VIEW v_39469 AS SELECT id, k, x FROM src_39469");

  const auto view_pivot =
      RunSql(engine_.get(), context_.get(),
             "SELECT id, s_a FROM v_39469 PIVOT (SUM(x) AS s FOR k IN ('a'))");

  ASSERT_EQ(view_pivot.size(), 1U);
  EXPECT_EQ(view_pivot[0][0], Value(int64_t{1}));
  EXPECT_EQ(view_pivot[0][1], Value(int64_t{15}));

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE tgt_39470 (id INT64, val INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO tgt_39470 VALUES (1, 0)");

  RunSql(engine_.get(), context_.get(),
         "MERGE INTO tgt_39470 USING "
         "(SELECT id, k, x FROM src_39469) PIVOT (SUM(x) AS s FOR k IN ('a')) "
         "AS p "
         "ON tgt_39470.id = p.id "
         "WHEN MATCHED THEN UPDATE SET val = p.s_a");
  const auto merged =
      RunSql(engine_.get(), context_.get(), "SELECT id, val FROM tgt_39470");

  ASSERT_EQ(merged.size(), 1U);
  EXPECT_EQ(merged[0][0], Value(int64_t{1}));
  EXPECT_EQ(merged[0][1], Value(int64_t{15}));

  RunSql(engine_.get(), context_.get(),
         "UPDATE tgt_39470 SET val = p.s_a + 1 "
         "FROM (SELECT id, k, x FROM src_39469) "
         "PIVOT (SUM(x) AS s FOR k IN ('a')) AS p "
         "WHERE tgt_39470.id = p.id");
  const auto updated =
      RunSql(engine_.get(), context_.get(), "SELECT id, val FROM tgt_39470");

  ASSERT_EQ(updated.size(), 1U);
  EXPECT_EQ(updated[0][0], Value(int64_t{1}));
  EXPECT_EQ(updated[0][1], Value(int64_t{16}));
}

TEST_F(SqlEngineExtraTest, SingleColumnUpdateRebindsValueTableAliasInSetExpr) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE t_39499 (x INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO t_39499 VALUES (1)");

  RunSql(engine_.get(), context_.get(),
         "UPDATE t_39499 AS v SET v = v + 1 WHERE v > 0");
  const auto rows =
      RunSql(engine_.get(), context_.get(), "SELECT x FROM t_39499");

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{2}));
}

TEST_F(SqlEngineExtraTest, SafePrefixWorksWithDatePartAndCaseAliases) {
  const auto day_rows = RunSql(engine_.get(), context_.get(),
                               "SELECT SAFE.DAY(DATE '2024-02-29')");
  const auto month_rows = RunSql(engine_.get(), context_.get(),
                                 "SELECT SAFE.MONTH(DATE '2024-02-29')");
  const auto ucase_rows =
      RunSql(engine_.get(), context_.get(), "SELECT SAFE.UCASE('ab')");
  const auto lcase_rows =
      RunSql(engine_.get(), context_.get(), "SELECT SAFE.LCASE('AB')");

  ASSERT_EQ(day_rows.size(), 1U);
  EXPECT_EQ(day_rows[0][0], Value(int64_t{29}));
  ASSERT_EQ(month_rows.size(), 1U);
  EXPECT_EQ(month_rows[0][0], Value(int64_t{2}));
  ASSERT_EQ(ucase_rows.size(), 1U);
  EXPECT_EQ(ucase_rows[0][0], Value("AB"));
  ASSERT_EQ(lcase_rows.size(), 1U);
  EXPECT_EQ(lcase_rows[0][0], Value("ab"));
}

TEST_F(SqlEngineExtraTest, DeferredStructArrayFieldSchemaAndMixedAlign) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE t_39448 (col INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO t_39448 VALUES (7)");

  const auto deferred_rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT (ARRAY<STRUCT<arr ARRAY<STRUCT<b INT64>>, c INT64>>"
      "[STRUCT([STRUCT(1)], col)])[OFFSET(0)].arr[OFFSET(0)].b FROM t_39448");
  const auto mixed_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT [STRUCT(1 AS a, 2), STRUCT(3, 4)][OFFSET(1)].a");

  ASSERT_EQ(deferred_rows.size(), 1U);
  EXPECT_EQ(deferred_rows[0][0], Value(int64_t{1}));
  ASSERT_EQ(mixed_rows.size(), 1U);
  EXPECT_EQ(mixed_rows[0][0], Value(int64_t{3}));
}

TEST_F(SqlEngineExtraTest, CastHexIntLiteralToNumericAndBigNumeric) {
  const auto rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT CAST(0x10 AS NUMERIC(10, 2)), CAST(-0x10 AS BIGNUMERIC)");

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0].AsString(), "16");
  EXPECT_EQ(rows[0][1].AsString(), "-16");
}

TEST_F(SqlEngineExtraTest, AnalyzeRejectsTrailingCommaAndAcceptsBacktickTable) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE `my-table` (id INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO `my-table` VALUES (1)");

  auto trailing = engine_->Prepare(*context_, "ANALYZE `my-table`,");
  auto backtick = engine_->Prepare(*context_, "ANALYZE `my-table`");

  EXPECT_FALSE(trailing.HasValue());
  EXPECT_TRUE(backtick.HasValue()) << engine_->LastError();
}

TEST_F(SqlEngineExtraTest,
       InsertThenReturnPreservesAliasAndExpressionResultTypes) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t_39472 (x INT64, y INT64)");

  auto res = engine_->Execute(
      *context_,
      "INSERT INTO t_39472 VALUES (1, 2) THEN RETURN x AS renamed, "
      "CAST(y + 1 AS INT64) AS total");

  ASSERT_TRUE(res.HasValue()) << engine_->LastError();
  EXPECT_EQ(engine_->ResultColumnNames(),
            (std::vector<std::string>{"renamed", "total"}));
  EXPECT_EQ(res.Value().ColumnTypes(),
            (std::vector<ValueType>{ValueType::kInt64, ValueType::kInt64}));
  Row row;
  ASSERT_TRUE(res.Value().Next(&row));
  EXPECT_EQ(row[0], Value(int64_t{1}));
  EXPECT_EQ(row[1], Value(int64_t{3}));
}

TEST_F(SqlEngineExtraTest, MultiplePrimaryKeysAndBodylessTvfRejected) {
  auto multi_pk = engine_->Prepare(*context_,
                                   "CREATE TABLE t_39473 (a INT64, b INT64, "
                                   "PRIMARY KEY(a), PRIMARY KEY(b))");
  auto bodyless_tvf = engine_->Prepare(
      *context_, "CREATE TEMP TABLE FUNCTION tvf_39475(x INT64)");

  EXPECT_FALSE(multi_pk.HasValue());
  EXPECT_FALSE(bodyless_tvf.HasValue());
}

TEST_F(SqlEngineExtraTest, CtasAndMatViewShareSpilledBatchesAndTypeFacts) {
  auto& budget = ProcessMemoryBudget::Global();
  const bool forced = budget.AlwaysSpillEnabled();
  const ScopeExit reset([&] { budget.SetTestAlwaysSpill(forced); });
  const auto before = budget.TempBytesUsed();
  budget.SetTestAlwaysSpill(true);

  ExpectQuery(
      "CREATE TABLE data AS SELECT n, IF(n=1025, ['last'], []) AS a "
      "FROM UNNEST(GENERATE_ARRAY(1, 1025)) AS n",
      {Row({Value("CREATE TABLE"), Value(1025)})});
  ExpectQuery(
      "CREATE MATERIALIZED VIEW saved AS SELECT n, a FROM data WHERE n=1025",
      {Row({Value("CREATE MATERIALIZED VIEW"), Value(1)})});
  ExpectQuery("CREATE TABLE no_data AS SELECT n FROM data WHERE FALSE",
              {Row({Value("CREATE TABLE"), Value(0)})});

  EXPECT_EQ(budget.TempBytesUsed(), before);
  ExpectQuery("SELECT n, a[OFFSET(0)] FROM saved",
              {Row({Value(1025), Value("last")})});
  ExpectScalar("SELECT COUNT(*) FROM no_data", Value(0));
  ExpectError("INSERT INTO data VALUES (1026, [1])");
}

TEST_F(SqlEngineExtraTest, FailedCtasStageKeepsReplacementTarget) {
  auto& budget = ProcessMemoryBudget::Global();
  const auto limit = budget.TempLimitBytes();
  const bool forced = budget.AlwaysSpillEnabled();
  const ScopeExit reset([&] {
    budget.SetTestTempLimitBytes(limit);
    budget.SetTestAlwaysSpill(forced);
  });
  const auto before = budget.TempBytesUsed();
  budget.SetTestAlwaysSpill(true);
  budget.SetTestTempLimitBytes(1);

  // Use high-entropy hex digests so Zstd outer framing cannot shrink the staged
  // payload below SpillStore's 64 KiB block-rounded temp limit (CeilBlocks(1)),
  // keeping the failure in Stage() before OR REPLACE drops t (and staying at
  // 4096 rows so TransactionWriteSet cannot spill during InsertInto).
  auto full =
      engine_->Prepare(*context_,
                       "CREATE OR REPLACE TABLE t AS "
                       "SELECT n, TO_HEX(SHA256(CAST(n AS STRING))) AS s "
                       "FROM UNNEST(GENERATE_ARRAY(1, 4096)) AS n");

  ASSERT_FALSE(full.HasValue());
  EXPECT_EQ(full.GetStatus().GetCode(), StatusCode::kNoSpace);
  EXPECT_EQ(budget.TempBytesUsed(), before);
  budget.SetTestTempLimitBytes(limit);
  ExpectScalar("SELECT SUM(k) FROM t", Value(6));
}

TEST_F(SqlEngineExtraTest, AbortRestoresTargetAfterCtasWriteFailure) {
  ASSERT_SUCCESS(context_->PreCommit());
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  auto& budget = ProcessMemoryBudget::Global();
  const auto limit = budget.TempLimitBytes();
  const bool forced = budget.AlwaysSpillEnabled();
  const ScopeExit reset([&] {
    budget.SetTestTempLimitBytes(limit);
    budget.SetTestAlwaysSpill(forced);
  });
  const auto before = budget.TempBytesUsed();
  budget.SetTestAlwaysSpill(true);
  budget.SetTestTempLimitBytes(1);

  auto full = engine_->Prepare(*context_,
                               "CREATE OR REPLACE TABLE t AS SELECT n "
                               "FROM UNNEST(GENERATE_ARRAY(1, 16384)) AS n");

  ASSERT_FALSE(full.HasValue());
  EXPECT_EQ(full.GetStatus().GetCode(), StatusCode::kNoSpace);
  ASSERT_SUCCESS(context_->Abort());
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  EXPECT_EQ(budget.TempBytesUsed(), before);
  budget.SetTestTempLimitBytes(limit);
  ExpectScalar("SELECT SUM(k) FROM t", Value(6));
}

TEST_F(SqlEngineExtraTest, CtasAndMatViewRejectDuplicateColumnNames) {
  auto ctas = engine_->Prepare(*context_,
                               "CREATE TABLE t_39500 AS SELECT 1 AS a, 2 AS a");
  auto mv = engine_->Prepare(
      *context_, "CREATE MATERIALIZED VIEW mv_39500 AS SELECT 1 AS a, 2 AS a");

  EXPECT_FALSE(ctas.HasValue());
  EXPECT_FALSE(mv.HasValue());
}

TEST_F(SqlEngineExtraTest, CreateIndexSetsLastDmlTableAndLastError) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE t_39415 (k INT64)");

  auto ok =
      engine_->Execute(*context_, "CREATE INDEX idx_39415 ON t_39415 (k)");

  ASSERT_TRUE(ok.HasValue()) << engine_->LastError();
  EXPECT_EQ(engine_->LastDmlTable(), "t_39415");

  auto dup =
      engine_->Execute(*context_, "CREATE INDEX idx_39415 ON t_39415 (k)");

  EXPECT_FALSE(dup.HasValue());
  EXPECT_FALSE(engine_->LastError().empty());

  auto missing =
      engine_->Execute(*context_, "CREATE INDEX idx_ghost ON ghost_39502 (k)");

  EXPECT_FALSE(missing.HasValue());
  EXPECT_FALSE(engine_->LastError().empty());
}

TEST_F(SqlEngineExtraTest, DropIndexRejectsInternalPkAndIgnoresTempConflict) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t_39504 (a INT64, b INT64, PRIMARY KEY(a, b))");
  RunSql(engine_.get(), context_.get(), "INSERT INTO t_39504 VALUES (1, 1)");

  auto drop_pk = engine_->Execute(*context_, "DROP INDEX __pk_t_39504");

  EXPECT_FALSE(drop_pk.HasValue());
  EXPECT_FALSE(engine_->LastError().empty());

  auto dup_pk =
      engine_->Execute(*context_, "INSERT INTO t_39504 VALUES (1, 1)");
  ASSERT_TRUE(dup_pk.HasValue());
  dup_pk.Value().Drain();
  EXPECT_NE(dup_pk.Value().GetStatus(), Status::kSuccess);

  RunSql(engine_.get(), context_.get(), "CREATE TEMP TABLE tt_39505 (k INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE INDEX idx_39505 ON tt_39505 (k)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE p_39505 (k INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE INDEX idx_39505 ON p_39505 (k)");

  auto drop_idx = engine_->Execute(*context_, "DROP INDEX idx_39505");

  EXPECT_TRUE(drop_idx.HasValue()) << engine_->LastError();
}

TEST_F(SqlEngineExtraTest,
       GroupedPipelineLoweringCaseInsensitiveSynthCollision) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t_39425 (g INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO t_39425 VALUES (1, 100), (2, 1)");

  const auto ord_rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT g AS __TINYLAMB_ORD_0, SUM(v) AS s FROM t_39425 GROUP BY g "
      "ORDER BY s DESC");

  ASSERT_EQ(ord_rows.size(), 2U);
  EXPECT_EQ(ord_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(ord_rows[0][1], Value(int64_t{100}));
  EXPECT_EQ(ord_rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(ord_rows[1][1], Value(int64_t{1}));

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t_39426 (a INT64, b INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO t_39426 VALUES (1, 10), (2, 20)");

  const auto sel_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT a AS __TINYLAMB_SEL_1, b, COUNT(*) AS c FROM t_39426 "
             "GROUP BY a, b ORDER BY c, a");

  ASSERT_EQ(sel_rows.size(), 2U);
  EXPECT_EQ(sel_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(sel_rows[0][1], Value(int64_t{10}));
  EXPECT_EQ(sel_rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(sel_rows[1][1], Value(int64_t{20}));
}

TEST_F(SqlEngineExtraTest, ParenthesizedQueryKeepsOuterOrderByLimitOffset) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE u_39641 (a INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO u_39641 VALUES (1), (2), (3)");

  const auto desc_rows = RunSql(engine_.get(), context_.get(),
                                "(SELECT a FROM u_39641) ORDER BY a DESC");
  const auto union_limit =
      RunSql(engine_.get(), context_.get(),
             "(SELECT a FROM u_39641 UNION ALL SELECT a FROM u_39641) LIMIT 1");
  const auto inner_order_outer_limit =
      RunSql(engine_.get(), context_.get(),
             "(SELECT a FROM u_39641 ORDER BY a DESC) LIMIT 1");
  const auto inner_limit_outer_order = RunSql(
      engine_.get(), context_.get(),
      "(SELECT a FROM u_39641 ORDER BY a DESC LIMIT 2) ORDER BY a ASC LIMIT 1");
  const auto nested_parens =
      RunSql(engine_.get(), context_.get(),
             "((SELECT a FROM u_39641)) ORDER BY a DESC LIMIT 2 OFFSET 1");
  const auto with_paren = RunSql(
      engine_.get(), context_.get(),
      "WITH w AS (SELECT a FROM u_39641) (SELECT a FROM w) ORDER BY a DESC");

  ASSERT_EQ(desc_rows.size(), 3U);
  EXPECT_EQ(desc_rows[0][0], Value(int64_t{3}));
  EXPECT_EQ(desc_rows[2][0], Value(int64_t{1}));
  ASSERT_EQ(union_limit.size(), 1U);
  ASSERT_EQ(inner_order_outer_limit.size(), 1U);
  EXPECT_EQ(inner_order_outer_limit[0][0], Value(int64_t{3}));
  ASSERT_EQ(inner_limit_outer_order.size(), 1U);
  EXPECT_EQ(inner_limit_outer_order[0][0], Value(int64_t{2}));
  ASSERT_EQ(nested_parens.size(), 2U);
  EXPECT_EQ(nested_parens[0][0], Value(int64_t{2}));
  EXPECT_EQ(nested_parens[1][0], Value(int64_t{1}));
  ASSERT_EQ(with_paren.size(), 3U);
  EXPECT_EQ(with_paren[0][0], Value(int64_t{3}));
}

TEST_F(SqlEngineExtraTest, JoinEliminationRespectsCollationMultiplicity) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE kept_39673 (id INT64, k STRING COLLATE 'und:ci')");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dim_39673 (k STRING PRIMARY KEY, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO kept_39673 VALUES (1, 'a'), (2, 'b')");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO dim_39673 VALUES ('A', 10), ('a', 20), ('b', 30)");

  const auto inner_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT kept_39673.id FROM kept_39673, dim_39673 "
             "WHERE kept_39673.k = dim_39673.k ORDER BY kept_39673.id");
  const auto left_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT kept_39673.id FROM kept_39673 LEFT JOIN dim_39673 "
             "ON kept_39673.k = dim_39673.k ORDER BY kept_39673.id");

  ASSERT_EQ(inner_rows.size(), 3U);
  EXPECT_EQ(inner_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(inner_rows[1][0], Value(int64_t{1}));
  EXPECT_EQ(inner_rows[2][0], Value(int64_t{2}));
  ASSERT_EQ(left_rows.size(), 3U);
  EXPECT_EQ(left_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(left_rows[1][0], Value(int64_t{1}));
  EXPECT_EQ(left_rows[2][0], Value(int64_t{2}));
}

TEST_F(SqlEngineExtraTest, TransitiveEquijoinRespectsMixedCollation) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE a_39681 (id INT64 PRIMARY KEY, k STRING)");
  RunSql(
      engine_.get(), context_.get(),
      "CREATE TABLE b_39681 (id INT64 PRIMARY KEY, k STRING COLLATE 'und:ci')");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE c_39681 (id INT64 PRIMARY KEY, k STRING)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO a_39681 VALUES (1, 'A')");
  RunSql(engine_.get(), context_.get(), "INSERT INTO b_39681 VALUES (1, 'a')");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO c_39681 VALUES (1, 'a'), (2, 'A')");

  const auto rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT a_39681.id, b_39681.id, c_39681.id "
             "FROM a_39681, b_39681, c_39681 "
             "WHERE a_39681.k = b_39681.k AND b_39681.k = c_39681.k "
             "ORDER BY c_39681.id");

  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][2], Value(int64_t{1}));
  EXPECT_EQ(rows[1][2], Value(int64_t{2}));
}

TEST_F(SqlEngineExtraTest, UnnestCollatedDeferredOrderByOrdinal) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t_39701 (id INT64, arr ARRAY<INT64>, s STRING)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO t_39701 VALUES (1, [30, 10, 20], 'b'), (2, [40], 'a')");

  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT * FROM t_39701, UNNEST(t_39701.arr) AS n "
                           "ORDER BY 4 COLLATE 'und:ci'");
  const auto unnest_only = RunSql(
      engine_.get(), context_.get(),
      "SELECT * FROM UNNEST([3, 1, 2]) AS n ORDER BY 1 COLLATE 'und:ci'");
  auto out_of_range =
      engine_->Execute(*context_,
                       "SELECT * FROM t_39701, UNNEST(t_39701.arr) AS n "
                       "ORDER BY 99 COLLATE 'und:ci'");

  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][3], Value(int64_t{10}));
  EXPECT_EQ(rows[1][3], Value(int64_t{20}));
  EXPECT_EQ(rows[2][3], Value(int64_t{30}));
  EXPECT_EQ(rows[3][3], Value(int64_t{40}));
  ASSERT_EQ(unnest_only.size(), 3U);
  EXPECT_EQ(unnest_only[0][0], Value(int64_t{1}));
  EXPECT_EQ(unnest_only[1][0], Value(int64_t{2}));
  EXPECT_EQ(unnest_only[2][0], Value(int64_t{3}));
  EXPECT_FALSE(out_of_range.HasValue());
}

TEST_F(SqlEngineExtraTest, PlanCacheReplayUpdatesLiteralDependentColumnNames) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE t_39645 (a INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO t_39645 VALUES (1), (2)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  auto run_ro = [&](const std::string& sql) {
    TransactionContext ro = database_->BeginContext();
    auto res = engine_->Execute(ro, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << engine_->LastError();
    if (res.HasValue()) {
      (void)res.Value().Collect();
    }
    return engine_->ResultColumnNames();
  };

  const auto names_add1 = run_ro("SELECT a + 1 FROM t_39645");
  const auto names_add2 = run_ro("SELECT a + 2 FROM t_39645");
  const auto names_str1 = run_ro("SELECT 'x' FROM t_39645");
  const auto names_str2 = run_ro("SELECT 'y' FROM t_39645");
  const auto names_num1 = run_ro("SELECT 100 FROM t_39645");
  const auto names_num2 = run_ro("SELECT 200 FROM t_39645");

  ASSERT_EQ(names_add1.size(), 1U);
  ASSERT_EQ(names_add2.size(), 1U);
  EXPECT_EQ(names_add1[0], "(a + 1)");
  EXPECT_EQ(names_add2[0], "(a + 2)");
  ASSERT_EQ(names_str1.size(), 1U);
  ASSERT_EQ(names_str2.size(), 1U);
  EXPECT_EQ(names_str1[0], "\"x\"");
  EXPECT_EQ(names_str2[0], "\"y\"");
  ASSERT_EQ(names_num1.size(), 1U);
  ASSERT_EQ(names_num2.size(), 1U);
  EXPECT_EQ(names_num1[0], "100");
  EXPECT_EQ(names_num2[0], "200");
}

TEST_F(SqlEngineExtraTest, TableSamplePartitionByFoldsStatementClock) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE t_39712 (id INT64)");
  RunSql(
      engine_.get(), context_.get(),
      "INSERT INTO t_39712 SELECT x FROM UNNEST(GENERATE_ARRAY(1, 50)) AS x");

  const auto rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT COUNT(*) FROM ("
             "SELECT id FROM t_39712 "
             "TABLESAMPLE RESERVOIR(1 ROWS PARTITION BY CURRENT_TIMESTAMP))");

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
}

TEST_F(SqlEngineExtraTest, UnanalyzedHashJoinBuildsSmallerTable) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE fact_39588 (k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dim_39588 (k INT64, weight INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO fact_39588 "
         "SELECT x, x FROM UNNEST(GENERATE_ARRAY(1, 2000)) AS x");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO dim_39588 "
         "SELECT x, x FROM UNNEST(GENERATE_ARRAY(1, 50)) AS x");

  const auto fwd =
      RunSql(engine_.get(), context_.get(),
             "SELECT COUNT(*), SUM(fact_39588.v * dim_39588.weight) "
             "FROM fact_39588 JOIN dim_39588 ON fact_39588.k = dim_39588.k");
  const auto rev =
      RunSql(engine_.get(), context_.get(),
             "SELECT COUNT(*), SUM(fact_39588.v * dim_39588.weight) "
             "FROM dim_39588 JOIN fact_39588 ON fact_39588.k = dim_39588.k");

  ASSERT_EQ(fwd.size(), 1U);
  EXPECT_EQ(fwd[0][0], Value(int64_t{50}));
  ASSERT_EQ(rev.size(), 1U);
  EXPECT_EQ(rev[0][0], Value(int64_t{50}));
  EXPECT_EQ(fwd[0][1], rev[0][1]);
}

TEST_F(SqlEngineExtraTest, ScalarFnCascadesEnvToggleIsNotFrozen) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t_39622 (k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO t_39622 VALUES (1, -5), (1, 3), (2, -2)");

  const char* prev =
      ::tinylamb::platform::GetEnv("TINYLAMB_SCALAR_FN_CASCADES");
  const std::string saved = prev != nullptr ? std::string(prev) : std::string();
  const bool had_prev = prev != nullptr;

  ::tinylamb::platform::SetEnv("TINYLAMB_SCALAR_FN_CASCADES", "0");
  const auto rows_off =
      RunSql(engine_.get(), context_.get(),
             "SELECT k, ABS(SUM(v)) AS s FROM t_39622 GROUP BY k ORDER BY k");

  ::tinylamb::platform::SetEnv("TINYLAMB_SCALAR_FN_CASCADES", "1");
  const auto rows_on =
      RunSql(engine_.get(), context_.get(),
             "SELECT k, ABS(SUM(v)) AS s FROM t_39622 GROUP BY k ORDER BY k");

  if (had_prev) {
    ::tinylamb::platform::SetEnv("TINYLAMB_SCALAR_FN_CASCADES", saved.c_str());
  } else {
    ::tinylamb::platform::UnsetEnv("TINYLAMB_SCALAR_FN_CASCADES");
  }

  ASSERT_EQ(rows_off.size(), 2U);
  EXPECT_EQ(rows_off, rows_on);
  EXPECT_EQ(rows_on[0][1], Value(int64_t{2}));
  EXPECT_EQ(rows_on[1][1], Value(int64_t{2}));
}

TEST_F(SqlEngineExtraTest, VectorSearchDeferredDrainAndStarAndOrderByAlias) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE vs_39706 (id INT64, s STRING, v VECTOR(2))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO vs_39706 VALUES "
         "(1, 'b', CAST('[1,0]' AS VECTOR(2))), "
         "(2, 'a', CAST('[0,1]' AS VECTOR(2)))");
  RunSql(engine_.get(), context_.get(),
         "CREATE VECTOR INDEX vs_39706_idx ON vs_39706 (v)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  // #39706: SELECT * and ORDER BY select-alias on VECTOR_SEARCH.
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    const auto plan =
        RunSql(engine_.get(), &ro,
               "EXPLAIN SELECT * FROM VECTOR_SEARCH(TABLE vs_39706, 'v', "
               "CAST('[1,0]' AS VECTOR(2)), top_k => 2)");
    std::string text;
    for (const Row& row : plan) text += row[0].AsString();
    EXPECT_NE(text.find("op=vector_scan"), std::string::npos) << text;
    EXPECT_EQ(text.find("op=external"), std::string::npos) << text;

    const auto star_rows =
        RunSql(engine_.get(), &ro,
               "SELECT * FROM VECTOR_SEARCH(TABLE vs_39706, 'v', "
               "CAST('[1,0]' AS VECTOR(2)), top_k => 2)");
    const auto alias_rows =
        RunSql(engine_.get(), &ro,
               "SELECT id AS x, s FROM VECTOR_SEARCH(TABLE vs_39706, 'v', "
               "CAST('[1,0]' AS VECTOR(2)), top_k => 2) ORDER BY x DESC");

    ASSERT_EQ(star_rows.size(), 2U);
    ASSERT_EQ(star_rows[0].Count(), 4U);
    ASSERT_EQ(alias_rows.size(), 2U);
    EXPECT_EQ(alias_rows[0][0], Value(int64_t{2}));
    EXPECT_EQ(alias_rows[1][0], Value(int64_t{1}));
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
  }

  // #39665: Executor returned by Prepare must survive TransactionContext
  // destruction before draining.
  Executor deferred;
  {
    TransactionContext temp = database_->BeginReadOnlyContext();
    auto prep = engine_->Prepare(
        temp,
        "SELECT id FROM VECTOR_SEARCH(TABLE vs_39706, 'v', "
        "CAST('[1,0]' AS VECTOR(2)), top_k => 2) ORDER BY id ASC");
    ASSERT_TRUE(prep.HasValue()) << engine_->LastError();
    deferred = prep.MoveValue();
    EXPECT_EQ(temp.Abort(), Status::kSuccess);
  }
  std::vector<Row> drained;
  Row r;
  while (deferred->Next(&r, nullptr)) {
    drained.push_back(r);
  }
  ASSERT_EQ(deferred->GetStatus(), Status::kSuccess);
  ASSERT_EQ(drained.size(), 2U);
  EXPECT_EQ(drained[0][0], Value(int64_t{1}));
  EXPECT_EQ(drained[1][0], Value(int64_t{2}));
}

TEST_F(SqlEngineExtraTest, GroupedStarDeferredOrderByOrdinalAndCollate) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t_39704 (id INT64, k INT64, s STRING)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO t_39704 VALUES "
         "(1, 10, 'B'), (2, 20, 'a'), (3, 10, 'C'), (4, 20, 'd')");

  const auto ordered = RunSql(engine_.get(), context_.get(),
                              "SELECT * FROM t_39704 GROUP BY ALL ORDER BY 3");
  const auto limited =
      RunSql(engine_.get(), context_.get(),
             "SELECT * FROM t_39704 GROUP BY ALL ORDER BY 3 LIMIT 2");
  const auto collated = RunSql(
      engine_.get(), context_.get(),
      "SELECT * FROM t_39704 GROUP BY id, k, s ORDER BY 3 COLLATE 'und:ci'");

  ASSERT_EQ(ordered.size(), 4U);
  EXPECT_EQ(ordered[0][2], Value("B"));
  EXPECT_EQ(ordered[1][2], Value("C"));
  EXPECT_EQ(ordered[2][2], Value("a"));
  EXPECT_EQ(ordered[3][2], Value("d"));

  ASSERT_EQ(limited.size(), 2U);
  EXPECT_EQ(limited[0][2], Value("B"));
  EXPECT_EQ(limited[1][2], Value("C"));

  ASSERT_EQ(collated.size(), 4U);
  EXPECT_EQ(collated[0][2], Value("a"));
  EXPECT_EQ(collated[1][2], Value("B"));
  EXPECT_EQ(collated[2][2], Value("C"));
  EXPECT_EQ(collated[3][2], Value("d"));
}

TEST_F(SqlEngineExtraTest, PerSplitThreeWayChainIsOptInByDefault) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ps_r (a INT64, rv INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ps_s (a INT64, b INT64, sv INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ps_t (b INT64, tv INT64)");
  std::string r_ins = "INSERT INTO ps_r VALUES ";
  std::string s_ins = "INSERT INTO ps_s VALUES ";
  std::string t_ins = "INSERT INTO ps_t VALUES ";
  for (int i = 1; i <= 40; ++i) {
    if (i > 1) {
      r_ins += ", ";
      s_ins += ", ";
      t_ins += ", ";
    }
    r_ins += "(" + std::to_string(i) + ", " + std::to_string(i * 10) + ")";
    s_ins += "(" + std::to_string(i) + ", " + std::to_string(i) + ", 1)";
    t_ins += "(" + std::to_string(i) + ", " + std::to_string(i * 100) + ")";
  }
  RunSql(engine_.get(), context_.get(), r_ins);
  RunSql(engine_.get(), context_.get(), s_ins);
  RunSql(engine_.get(), context_.get(), t_ins);

  const std::string sql =
      "SELECT ps_r.a, ps_r.rv, ps_t.tv "
      "FROM ps_r JOIN ps_s ON ps_r.a = ps_s.a "
      "JOIN ps_t ON ps_s.b = ps_t.b "
      "ORDER BY ps_r.a";

  std::vector<Row> rows = RunSql(engine_.get(), context_.get(), sql);

  ASSERT_EQ(rows.size(), 40U);
  EXPECT_EQ(rows.front()[0], Value(int64_t{1}));
  EXPECT_EQ(rows.front()[1], Value(int64_t{10}));
  EXPECT_EQ(rows.front()[2], Value(int64_t{100}));
  EXPECT_EQ(rows.back()[0], Value(int64_t{40}));
  EXPECT_EQ(rows.back()[1], Value(int64_t{400}));
  EXPECT_EQ(rows.back()[2], Value(int64_t{4000}));
}

TEST_F(SqlEngineExtraTest, MultiBatchUnionAllGeometricGrowthPreservesAllRows) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE mb_u (id INT64)");
  std::string ins = "INSERT INTO mb_u VALUES ";
  for (int i = 1; i <= 5000; ++i) {
    if (i > 1) {
      ins += ", ";
    }
    ins += "(" + std::to_string(i) + ")";
  }
  RunSql(engine_.get(), context_.get(), ins);

  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT id FROM mb_u UNION ALL SELECT id FROM mb_u");

  ASSERT_EQ(rows.size(), 10000U);
  int64_t sum = 0;
  for (const Row& row : rows) {
    sum += row[0].AsInt64();
  }
  EXPECT_EQ(sum, int64_t{25005000});
}

TEST_F(SqlEngineExtraTest,
       DisjointUnionAllLimitShortCircuitsUnderDefaultPipelineEngine) {
  ScopedEnvVar restore_engine("TINYLAMB_EXEC_ENGINE", nullptr);
  ::tinylamb::platform::UnsetEnv("TINYLAMB_EXEC_ENGINE");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dj_sc_c (k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dj_sc_s (k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dj_sc_w (k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO dj_sc_c VALUES (1, 2), (1, 2), (2, 5), (3, 10)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO dj_sc_s VALUES (1, 0)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO dj_sc_w VALUES (1, 0)");
  // Branch order is intentionally unsorted (`store`, `web`, `catalog`) so
  // `BypassDisjointUnionGroupBy` reorders `catalog` first for ASC order.
  // `store` and `web` carry `v = 0`, so executing either branch triggers
  // division by zero.
  const std::string limit_sql =
      "SELECT ch, k, COUNT(*) AS cnt, SUM(v) AS total FROM ("
      "  SELECT 'store' AS ch, k, 10 / v AS v FROM dj_sc_s "
      "  UNION ALL "
      "  SELECT 'web' AS ch, k, 10 / v AS v FROM dj_sc_w "
      "  UNION ALL "
      "  SELECT 'catalog' AS ch, k, 10 / v AS v FROM dj_sc_c"
      ") foo GROUP BY ch, k ORDER BY ch, k LIMIT 2";
  const std::string offset_sql =
      "SELECT ch, k, COUNT(*) AS cnt, SUM(v) AS total FROM ("
      "  SELECT 'store' AS ch, k, 10 / v AS v FROM dj_sc_s "
      "  UNION ALL "
      "  SELECT 'web' AS ch, k, 10 / v AS v FROM dj_sc_w "
      "  UNION ALL "
      "  SELECT 'catalog' AS ch, k, 10 / v AS v FROM dj_sc_c"
      ") foo GROUP BY ch, k ORDER BY ch, k LIMIT 1 OFFSET 2";
  const std::string spillover_sql =
      "SELECT ch, k, COUNT(*) AS cnt, SUM(v) AS total FROM ("
      "  SELECT 'store' AS ch, k, 10 / v AS v FROM dj_sc_s "
      "  UNION ALL "
      "  SELECT 'web' AS ch, k, 10 / v AS v FROM dj_sc_w "
      "  UNION ALL "
      "  SELECT 'catalog' AS ch, k, 10 / v AS v FROM dj_sc_c"
      ") foo GROUP BY ch, k ORDER BY ch, k LIMIT 4";

  const auto rows = RunSql(engine_.get(), context_.get(), limit_sql);
  const auto offset_rows = RunSql(engine_.get(), context_.get(), offset_sql);
  auto spillover = engine_->Execute(*context_, spillover_sql);

  EXPECT_EQ(rows, (std::vector<Row>{
                      Row({Value("catalog"), Value(1), Value(2), Value(10.0)}),
                      Row({Value("catalog"), Value(2), Value(1), Value(2.0)}),
                  }));
  EXPECT_EQ(offset_rows,
            (std::vector<Row>{
                Row({Value("catalog"), Value(3), Value(1), Value(1.0)}),
            }));
  if (spillover.HasValue()) {
    spillover.Value().Drain();
    EXPECT_FALSE(spillover.Value().GetStatus().ok());
  }
}

TEST_F(SqlEngineExtraTest,
       TempTableCrossThreadAbortRestoresZeroAndExplicitScopeWithoutHookLeak) {
  struct ScopeGuard {
    uint64_t prev_scope{TempTableSessionScope()};
    ScopeGuard() = default;
    ScopeGuard(const ScopeGuard&) = delete;
    ScopeGuard& operator=(const ScopeGuard&) = delete;
    ScopeGuard(ScopeGuard&&) = delete;
    ScopeGuard& operator=(ScopeGuard&&) = delete;
    ~ScopeGuard() {
      ClearSessionTempTables();
      SetTempTableSessionScope(prev_scope);
      ClearSessionTempTables();
    }
  } scope_guard;

  ASSERT_SUCCESS(context_->PreCommit());
  const size_t hooks_before = ActiveTempTableUndoHookCountForTest();

  {
    auto txn = database_->BeginContext();
    RunSql(engine_.get(), &txn, "CREATE TEMP TABLE keep_zero(a INT64)");
    RunSql(engine_.get(), &txn, "INSERT INTO keep_zero VALUES (11)");
    ASSERT_SUCCESS(txn.PreCommit());
  }
  EXPECT_EQ(ActiveTempTableUndoHookCountForTest(), hooks_before);

  {
    auto txn = database_->BeginContext();
    RunSql(engine_.get(), &txn, "DROP TABLE keep_zero");
    RunSql(engine_.get(), &txn, "CREATE TEMP TABLE transient_zero(b INT64)");
    std::thread worker([moved = std::move(txn)]() mutable {
      EXPECT_EQ(TempTableSessionScope(), 0U);
      ASSERT_SUCCESS(moved.Abort());
    });
    worker.join();
  }
  EXPECT_EQ(ActiveTempTableUndoHookCountForTest(), hooks_before);

  {
    auto txn = database_->BeginContext();
    EXPECT_EQ(RunSql(engine_.get(), &txn, "SELECT a FROM keep_zero"),
              (std::vector<Row>{Row({Value(int64_t{11})})}));
    EXPECT_FALSE(
        engine_->Execute(txn, "SELECT * FROM transient_zero").HasValue());
    ASSERT_SUCCESS(txn.PreCommit());
  }

  for (int i = 0; i < 20; ++i) {
    auto txn = database_->BeginContext();
    const std::string tname = "tmp_cycle_" + std::to_string(i);
    RunSql(engine_.get(), &txn, "CREATE TEMP TABLE " + tname + "(v INT64)");
    const bool do_commit = (i % 2 == 0);
    std::thread worker([moved = std::move(txn), do_commit]() mutable {
      if (do_commit) {
        ASSERT_SUCCESS(moved.PreCommit());
      } else {
        ASSERT_SUCCESS(moved.Abort());
      }
    });
    worker.join();
    EXPECT_EQ(ActiveTempTableUndoHookCountForTest(), hooks_before);
    auto verify_txn = database_->BeginReadOnlyContext();
    if (do_commit) {
      EXPECT_TRUE(
          engine_->Execute(verify_txn, "SELECT * FROM " + tname).HasValue());
    } else {
      EXPECT_FALSE(
          engine_->Execute(verify_txn, "SELECT * FROM " + tname).HasValue());
    }
    ASSERT_SUCCESS(verify_txn.PreCommit());
  }
  EXPECT_EQ(ActiveTempTableUndoHookCountForTest(), hooks_before);

  constexpr uint64_t kExplicitScope = 42001;
  SetTempTableSessionScope(kExplicitScope);
  {
    auto txn = database_->BeginContext();
    RunSql(engine_.get(), &txn, "CREATE TEMP TABLE keep_sess(a INT64)");
    RunSql(engine_.get(), &txn, "INSERT INTO keep_sess VALUES (22)");
    ASSERT_SUCCESS(txn.PreCommit());
  }
  EXPECT_EQ(ActiveTempTableUndoHookCountForTest(), hooks_before);

  {
    auto txn = database_->BeginContext();
    RunSql(engine_.get(), &txn, "ALTER TABLE keep_sess RENAME TO moved_sess");
    RunSql(engine_.get(), &txn, "CREATE TEMP TABLE new_sess(b INT64)");
    std::thread worker([moved = std::move(txn)]() mutable {
      EXPECT_EQ(TempTableSessionScope(), 0U);
      EXPECT_FALSE(HasAnySessionTempTables());
      ASSERT_SUCCESS(moved.Abort());
    });
    worker.join();
  }
  EXPECT_EQ(ActiveTempTableUndoHookCountForTest(), hooks_before);

  {
    auto txn = database_->BeginContext();
    EXPECT_EQ(RunSql(engine_.get(), &txn, "SELECT a FROM keep_sess"),
              (std::vector<Row>{Row({Value(int64_t{22})})}));
    EXPECT_FALSE(engine_->Execute(txn, "SELECT * FROM moved_sess").HasValue());
    EXPECT_FALSE(engine_->Execute(txn, "SELECT * FROM new_sess").HasValue());
    ASSERT_SUCCESS(txn.PreCommit());
  }
}

TEST_F(SqlEngineExtraTest, ConcurrentSessionTempTableResolutionAndSnapshot) {
  struct ScopeGuard {
    uint64_t prev_scope{TempTableSessionScope()};
    ScopeGuard() = default;
    ScopeGuard(const ScopeGuard&) = delete;
    ScopeGuard& operator=(const ScopeGuard&) = delete;
    ScopeGuard(ScopeGuard&&) = delete;
    ScopeGuard& operator=(ScopeGuard&&) = delete;
    ~ScopeGuard() {
      ClearSessionTempTables();
      SetTempTableSessionScope(prev_scope);
      ClearSessionTempTables();
    }
  } scope_guard;

  ASSERT_SUCCESS(context_->PreCommit());
  {
    auto txn = database_->BeginContext();
    RunSql(engine_.get(), &txn, "CREATE TEMP TABLE zero_vis(id INT64)");
    RunSql(engine_.get(), &txn, "INSERT INTO zero_vis VALUES (77)");
    ASSERT_SUCCESS(txn.PreCommit());
  }

  {
    TransactionContext ro_ctx = database_->BeginReadOnlyContext();
    std::atomic<bool> worker_ok{false};
    std::thread worker([&]() {
      EXPECT_EQ(TempTableSessionScope(), 0U);
      const StatusOr<bool> exists = ro_ctx.TableExists("zero_vis");
      const StatusOr<std::shared_ptr<Table>> tbl = ro_ctx.GetTable("zero_vis");
      const StatusOr<std::shared_ptr<TableStatistics>> stats =
          ro_ctx.GetStats("zero_vis");
      const auto rows =
          RunSql(engine_.get(), &ro_ctx, "SELECT id FROM zero_vis");
      worker_ok.store(exists.HasValue() && exists.Value() && tbl.HasValue() &&
                      stats.HasValue() &&
                      rows == (std::vector<Row>{Row({Value(int64_t{77})})}));
    });
    worker.join();
    EXPECT_TRUE(worker_ok.load());
    ASSERT_SUCCESS(ro_ctx.PreCommit());
  }

  constexpr uint64_t kSessionScope = 42002;
  const uint64_t db_id = database_->CatalogInstanceId();
  SetTempTableSessionScope(kSessionScope);
  const std::string stable_phys =
      MakeTempTablePhysicalName(kSessionScope, "stable_t");
  SetSessionTempTable(kSessionScope, db_id, "stable_t", stable_phys);

  std::atomic<bool> stop{false};
  std::atomic<bool> failed{false};
  std::vector<std::thread> readers;
  readers.reserve(4);
  for (int t = 0; t < 4; ++t) {
    readers.emplace_back([&]() {
      SetTempTableSessionScope(kSessionScope);
      while (!stop.load(std::memory_order_acquire)) {
        const TempTableRegistryMap snap = SnapshotSessionTempTables(db_id);
        const auto it = snap.find("stable_t");
        if (it == snap.end() || it->second != stable_phys) {
          failed.store(true, std::memory_order_release);
        }
        const auto resolved = ResolveSessionTempTable(db_id, "stable_t");
        if (!resolved.has_value() || *resolved != stable_phys) {
          failed.store(true, std::memory_order_release);
        }
        const auto ephemeral =
            ResolveSessionTempTable(kSessionScope, db_id, "ephemeral_t");
        if (ephemeral.has_value() && !IsTempTablePhysicalName(*ephemeral)) {
          failed.store(true, std::memory_order_release);
        }
      }
      SetTempTableSessionScope(0);
    });
  }

  for (int i = 0; i < 400; ++i) {
    const std::string phys =
        MakeTempTablePhysicalName(kSessionScope, "ephemeral_t");
    SetSessionTempTable(kSessionScope, db_id, "ephemeral_t", phys);
    EXPECT_TRUE(EraseSessionTempTable(kSessionScope, db_id, "ephemeral_t"));
  }
  stop.store(true, std::memory_order_release);
  for (auto& reader : readers) {
    reader.join();
  }
  EXPECT_FALSE(failed.load());
  EXPECT_TRUE(EraseSessionTempTable(kSessionScope, db_id, "stable_t"));
}

TEST_F(SqlEngineExtraTest,
       TemplateCacheChargesColumnarBudgetAndReclaimsWithZeroDrift) {
  auto& budget = ProcessMemoryBudget::Global();
  const size_t saved_columnar_limit = budget.ColumnarPoolLimit();
  struct Cleanup {
    ProcessMemoryBudget& budget;
    size_t saved_limit;
    Cleanup(ProcessMemoryBudget& b, size_t limit)
        : budget(b), saved_limit(limit) {}
    Cleanup(const Cleanup&) = delete;
    Cleanup& operator=(const Cleanup&) = delete;
    Cleanup(Cleanup&&) = delete;
    Cleanup& operator=(Cleanup&&) = delete;
    ~Cleanup() {
      SqlEngine::ClearTemplateCacheForTest();
      PreparedPlanCache::Instance().Clear();
      budget.SetColumnarPoolLimitForTest(saved_limit);
    }
  } cleanup(budget, saved_columnar_limit);

  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  SqlEngine::ClearTemplateCacheForTest();
  PreparedPlanCache::Instance().Clear();
  GoogleSqlFrontend::ClearParseCacheForTest();
  const size_t baseline_columnar = budget.ColumnarUsed();

  for (int i = 0; i < 6; ++i) {
    const std::string sql =
        "SELECT k AS col_" + std::to_string(i) + " FROM t WHERE k > 0";
    EXPECT_EQ(RunSql(engine_.get(), context_.get(), sql).size(), 3U);
  }
  const size_t cached_before_reclaim = SqlEngine::TemplateCacheBytesForTest();
  const size_t columnar_after_fill = budget.ColumnarUsed();
  EXPECT_GT(cached_before_reclaim, 0U);
  EXPECT_GE(columnar_after_fill, baseline_columnar + cached_before_reclaim);

  const size_t added_columnar = columnar_after_fill - baseline_columnar;
  budget.SetColumnarPoolLimitForTest(columnar_after_fill + 64U);
  const bool reclaimed_ok =
      budget.TryReserveWithReclaim(MemoryPoolKind::kColumnar, added_columnar);
  if (reclaimed_ok) {
    budget.Release(MemoryPoolKind::kColumnar, added_columnar);
  }
  EXPECT_TRUE(reclaimed_ok);
  EXPECT_LT(SqlEngine::TemplateCacheBytesForTest(), cached_before_reclaim);

  SqlEngine::ClearTemplateCacheForTest();
  EXPECT_EQ(SqlEngine::TemplateCacheBytesForTest(), 0U);
  EXPECT_EQ(SqlEngine::TemplateCacheCountForTest(), 0U);

  const size_t tight_baseline = budget.ColumnarUsed();
  budget.SetColumnarPoolLimitForTest(tight_baseline + 16U);
  EXPECT_EQ(RunSql(engine_.get(), context_.get(),
                   "SELECT k AS tight_c FROM t WHERE k > 0")
                .size(),
            3U);
  EXPECT_EQ(SqlEngine::TemplateCacheCountForTest(), 0U);
  EXPECT_EQ(SqlEngine::TemplateCacheBytesForTest(), 0U);

  budget.SetColumnarPoolLimitForTest(saved_columnar_limit);
  EXPECT_EQ(RunSql(engine_.get(), context_.get(),
                   "SELECT k AS shared_w FROM t WHERE k > 0")
                .size(),
            3U);
  // Force the worker through the shared template lookup. A literal-free
  // query never enters this cache, and a compiled plan can mask a miss.
  PreparedPlanCache::Instance().Clear();
  const auto hits = PlanCacheStats().template_hits.load();
  const auto bytes = SqlEngine::TemplateCacheBytesForTest();
  ASSERT_GT(bytes, 0U);
  const size_t before_worker_used = budget.ColumnarUsed();
  std::thread worker([&] {
    TransactionContext worker_tx = database_->BeginContext();
    SqlEngine worker_engine(*database_);
    EXPECT_EQ(RunSql(&worker_engine, &worker_tx,
                     "SELECT k AS shared_w FROM t WHERE k > 0")
                  .size(),
              3U);
  });
  worker.join();
  PreparedPlanCache::Instance().Clear();
  EXPECT_EQ(PlanCacheStats().template_hits.load(), hits + 1);
  EXPECT_EQ(SqlEngine::TemplateCacheBytesForTest(), bytes);
  EXPECT_EQ(budget.ColumnarUsed(), before_worker_used);
}

TEST_F(SqlEngineExtraTest,
       DefaultSelectSkipsPipelineExplainWhileExplainStillCapturesIt) {
  EXPECT_FALSE(engine_->CapturePipelineExplain());

  const std::vector<Row> select_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT k, s FROM t WHERE k >= 2 ORDER BY k");
  EXPECT_EQ(select_rows.size(), 2U);
  EXPECT_FALSE(engine_->CapturePipelineExplain());

  const std::vector<Row> explain_rows =
      RunSql(engine_.get(), context_.get(),
             "EXPLAIN SELECT k, s FROM t WHERE k >= 2 ORDER BY k");
  ASSERT_FALSE(explain_rows.empty());
  EXPECT_FALSE(explain_rows.front()[0].AsString().empty());
  EXPECT_FALSE(engine_->CapturePipelineExplain());
}

TEST_F(SqlEngineExtraTest,
       PrepareAndExecuteParameterizedHandlesRepeatNegativesAndNullProbes) {
  ASSERT_SUCCESS(context_->PreCommit());
  *context_ = database_->BeginContext();
  {
    auto first = engine_->ExecuteParameterized(
        *context_, "SELECT k, s FROM t WHERE k >= $1 AND s = $2 ORDER BY k",
        {Value(int64_t{-5}), Value("a")});
    ASSERT_TRUE(first.HasValue())
        << first.GetStatus() << " " << engine_->LastError();
    const auto first_rows = first.Value().Collect();
    ASSERT_EQ(first_rows.size(), 2U);
    EXPECT_EQ(first_rows[0][0].value.int_value, 1);
    EXPECT_EQ(first_rows[1][0].value.int_value, 3);
  }

  const uint64_t cache_replays_before = PlanCacheStats().replays.load();
  auto second = engine_->ExecuteParameterized(
      *context_, "SELECT k, s FROM t WHERE k >= $1 AND s = $2 ORDER BY k",
      {Value(int64_t{2}), Value("a")});
  ASSERT_TRUE(second.HasValue())
      << second.GetStatus() << " " << engine_->LastError();
  const auto second_rows = second.Value().Collect();
  ASSERT_EQ(second_rows.size(), 1U);
  EXPECT_EQ(second_rows[0][0].value.int_value, 3);
  EXPECT_GT(PlanCacheStats().replays.load(), cache_replays_before);

  const auto null_probe = engine_->PrepareParameterized(
      *context_, "SELECT k, s FROM t WHERE k = $1", {Value()});
  ASSERT_TRUE(null_probe.HasValue())
      << null_probe.GetStatus() << " " << engine_->LastError();
  EXPECT_EQ(engine_->ResultColumnNames(), (std::vector<std::string>{"k", "s"}));

  auto dml = engine_->ExecuteParameterized(
      *context_, "INSERT INTO t (k, s, f) VALUES ($1, $2, $3)",
      {Value(int64_t{9}), Value("z'w"), Value(-4.5)});
  ASSERT_TRUE(dml.HasValue()) << dml.GetStatus() << " " << engine_->LastError();
  EXPECT_EQ(dml.Value().Drain(), 1U);
  ASSERT_SUCCESS(dml.Value().GetStatus());
  const auto inserted_rows =
      RunSql(engine_.get(), context_.get(), "SELECT s, f FROM t WHERE k = 9");
  ASSERT_EQ(inserted_rows.size(), 1U);
  EXPECT_EQ(inserted_rows.front()[0].AsStringView(), "z'w");
}

TEST_F(SqlEngineExtraTest,
       DefaultGroupedRouteUsesCascadesAndDecorrelatesMultiRelationSubquery) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE t2(k INT64, tag STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO t2 (k, tag) VALUES (1, 'x'), (2, 'y'), (3, 'x')");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE sub_k(k INT64)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO sub_k VALUES (1), (3)");

  const std::vector<Row> explain = RunSql(engine_.get(), context_.get(),
                                          "EXPLAIN SELECT t.s, COUNT(*) AS cnt "
                                          "FROM t JOIN t2 ON t.k = t2.k "
                                          "WHERE t.k IN (SELECT k FROM sub_k) "
                                          "GROUP BY t.s ORDER BY t.s");
  ASSERT_FALSE(explain.empty());
  std::string plan;
  for (const Row& row : explain) {
    if (!plan.empty()) {
      plan.push_back('\n');
    }
    plan.append(row[0].AsStringView());
  }
  EXPECT_EQ(plan.find("(heuristic estimate; selected route)"),
            std::string::npos)
      << plan;

  const std::vector<Row> rows = RunSql(engine_.get(), context_.get(),
                                       "SELECT t.s, COUNT(*) AS cnt "
                                       "FROM t JOIN t2 ON t.k = t2.k "
                                       "WHERE t.k IN (SELECT k FROM sub_k) "
                                       "GROUP BY t.s ORDER BY t.s");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0].AsStringView(), "a");
  EXPECT_EQ(rows[0][1].value.int_value, 2);
}

TEST_F(SqlEngineExtraTest, VarcharCompactGroupAggInlineArenaAndNulls) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE vc_agg (k STRING(MAX), v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO vc_agg VALUES "
         "('a', 1), ('a', 2), ('long_arena_key_01', 10), "
         "('long_arena_key_01', 20), (NULL, 5), (NULL, 7)");

  const auto rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT k, COUNT(*) AS cnt, SUM(v) AS tot FROM vc_agg "
             "GROUP BY k ORDER BY k NULLS FIRST");

  ASSERT_EQ(rows.size(), 3U);
  EXPECT_TRUE(rows[0][0].IsNull());
  EXPECT_EQ(rows[0][1].AsInt64(), 2);
  EXPECT_EQ(rows[0][2].AsInt64(), 12);
  EXPECT_EQ(rows[1][0].AsStringView(), "a");
  EXPECT_EQ(rows[1][1].AsInt64(), 2);
  EXPECT_EQ(rows[1][2].AsInt64(), 3);
  EXPECT_EQ(rows[2][0].AsStringView(), "long_arena_key_01");
  EXPECT_EQ(rows[2][1].AsInt64(), 2);
  EXPECT_EQ(rows[2][2].AsInt64(), 30);
}

TEST_F(SqlEngineExtraTest,
       GroupedDerivedTablesAndOuterJoinUseCanonicalPipeline) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE gd_c (ck INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE gd_o (ok INT64, ock INT64, tag STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO gd_c VALUES (1), (2), (3)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO gd_o VALUES "
         "(10, 1, 'good'), (11, 1, 'skip_me'), (12, 2, 'good'), (13, 2, 'ok')");

  const std::string q_outer =
      "SELECT c_cnt, COUNT(*) AS dist FROM ("
      "  SELECT gd_c.ck, COUNT(gd_o.ok) AS c_cnt "
      "  FROM gd_c LEFT OUTER JOIN gd_o "
      "    ON gd_c.ck = gd_o.ock AND gd_o.tag NOT LIKE '%skip%' "
      "  GROUP BY gd_c.ck"
      ") sub GROUP BY c_cnt ORDER BY c_cnt ASC";
  const auto explain =
      RunSql(engine_.get(), context_.get(), "EXPLAIN " + q_outer);
  const auto rows = RunSql(engine_.get(), context_.get(), q_outer);

  std::string plan;
  for (const Row& row : explain) {
    plan.append(row[0].AsStringView());
    plan.push_back('\n');
  }
  EXPECT_NE(plan.find("op=reduce"), std::string::npos) << plan;
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0].AsInt64(), 0);
  EXPECT_EQ(rows[0][1].AsInt64(), 1);
  EXPECT_EQ(rows[1][0].AsInt64(), 1);
  EXPECT_EQ(rows[1][1].AsInt64(), 1);
  EXPECT_EQ(rows[2][0].AsInt64(), 2);
  EXPECT_EQ(rows[2][1].AsInt64(), 1);
}

TEST_F(SqlEngineExtraTest,
       UnqualifiedExistsAndUniqueInGroupByUseCanonicalPipeline) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ue_o (ok INT64, prio STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ue_l (lok INT64, qty INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ue_o VALUES (1, 'P1'), (2, 'P1'), (3, 'P2')");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ue_l VALUES (1, 100), (1, 150), (2, 50), (3, 300)");

  const std::string q_exists =
      "SELECT prio, COUNT(*) AS cnt FROM ue_o "
      "WHERE EXISTS (SELECT * FROM ue_l WHERE lok = ok AND qty > 80) "
      "GROUP BY prio ORDER BY prio";
  const std::string q_in =
      "SELECT ue_o.ok, SUM(ue_l.qty) AS total FROM ue_o, ue_l "
      "WHERE ok IN (SELECT lok FROM ue_l GROUP BY lok HAVING SUM(qty) > 200) "
      "  AND ue_o.ok = ue_l.lok "
      "GROUP BY ue_o.ok ORDER BY ue_o.ok LIMIT 10";

  const auto exists_explain =
      RunSql(engine_.get(), context_.get(), "EXPLAIN " + q_exists);
  const auto exists_rows = RunSql(engine_.get(), context_.get(), q_exists);
  const auto in_explain =
      RunSql(engine_.get(), context_.get(), "EXPLAIN " + q_in);
  const auto in_rows = RunSql(engine_.get(), context_.get(), q_in);

  auto join_lines = [](const std::vector<Row>& rs) {
    std::string out;
    for (const Row& r : rs) {
      out.append(r[0].AsStringView());
      out.push_back('\n');
    }
    return out;
  };
  EXPECT_NE(join_lines(exists_explain).find("op=reduce"), std::string::npos);
  EXPECT_NE(join_lines(in_explain).find("op=reduce"), std::string::npos);

  ASSERT_EQ(exists_rows.size(), 2U);
  EXPECT_EQ(exists_rows[0][0].AsStringView(), "P1");
  EXPECT_EQ(exists_rows[0][1].AsInt64(), 1);
  EXPECT_EQ(exists_rows[1][0].AsStringView(), "P2");
  EXPECT_EQ(exists_rows[1][1].AsInt64(), 1);

  ASSERT_EQ(in_rows.size(), 2U);
  EXPECT_EQ(in_rows[0][0].AsInt64(), 1);
  EXPECT_EQ(in_rows[0][1].AsInt64(), 250);
  EXPECT_EQ(in_rows[1][0].AsInt64(), 3);
  EXPECT_EQ(in_rows[1][1].AsInt64(), 300);
}

TEST_F(SqlEngineExtraTest,
       CountDistinctParallelAndCteScalarAggSubqueryUseCanonicalPipeline) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE cd_s (sk INT64, name STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE cd_l (sk INT64, val INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO cd_s VALUES (1, 's1'), (2, 's2')");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO cd_l VALUES (1, 10), (1, 20), (1, 20), (2, 50)");

  const std::string q_cte_max =
      "WITH rev AS (SELECT sk AS sno, SUM(val) AS tot FROM cd_l GROUP BY sk) "
      "SELECT cd_s.sk, cd_s.name, rev.tot FROM cd_s, rev "
      "WHERE cd_s.sk = rev.sno AND rev.tot = (SELECT MAX(tot) FROM rev) "
      "ORDER BY cd_s.sk";
  const std::string q_cd =
      "SELECT sk, COUNT(DISTINCT val) AS dcnt FROM cd_l GROUP BY sk "
      "ORDER BY sk";

  const auto explain =
      RunSql(engine_.get(), context_.get(), "EXPLAIN " + q_cte_max);
  const auto cte_rows = RunSql(engine_.get(), context_.get(), q_cte_max);
  const auto cd_rows = RunSql(engine_.get(), context_.get(), q_cd);

  std::string plan;
  for (const Row& r : explain) {
    plan.append(r[0].AsStringView());
    plan.push_back('\n');
  }
  EXPECT_EQ(plan.find("(heuristic estimate; selected route)"),
            std::string::npos)
      << plan;
  ASSERT_EQ(cte_rows.size(), 2U);
  EXPECT_EQ(cte_rows[0][0].AsInt64(), 1);
  EXPECT_EQ(cte_rows[0][2].AsInt64(), 50);
  EXPECT_EQ(cte_rows[1][0].AsInt64(), 2);
  EXPECT_EQ(cte_rows[1][2].AsInt64(), 50);

  ASSERT_EQ(cd_rows.size(), 2U);
  EXPECT_EQ(cd_rows[0][0].AsInt64(), 1);
  EXPECT_EQ(cd_rows[0][1].AsInt64(), 2);
  EXPECT_EQ(cd_rows[1][0].AsInt64(), 2);
  EXPECT_EQ(cd_rows[1][1].AsInt64(), 1);
}

TEST_F(SqlEngineExtraTest, SubstrScalarSubqueryAndNotInUseCanonicalPipeline) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE q22_c (ck INT64, phone STRING(MAX), bal DOUBLE)");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE q22_o (ock INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO q22_c VALUES "
         "(1, '10-111', 50.0), (2, '10-222', 200.0), (3, '10-333', 300.0), "
         "(4, '19-444', 250.0), (5, '99-555', 500.0)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO q22_o VALUES (3)");

  const std::string q =
      "SELECT code, COUNT(*) AS cnt, SUM(bal) AS tot FROM ("
      "  SELECT substr(phone, 1, 2) AS code, bal FROM q22_c "
      "  WHERE substr(phone, 1, 2) IN ('10', '19') "
      "    AND bal > (SELECT AVG(bal) FROM q22_c "
      "               WHERE bal > 0.0 AND substr(phone, 1, 2) IN ('10', '19')) "
      "    AND ck NOT IN (SELECT ock FROM q22_o)"
      ") sub GROUP BY code ORDER BY code";
  const auto explain = RunSql(engine_.get(), context_.get(), "EXPLAIN " + q);
  const auto rows = RunSql(engine_.get(), context_.get(), q);

  std::string plan;
  for (const Row& r : explain) {
    plan.append(r[0].AsStringView());
    plan.push_back('\n');
  }
  EXPECT_NE(plan.find("op=reduce"), std::string::npos) << plan;
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0].AsStringView(), "19");
  EXPECT_EQ(rows[0][1].AsInt64(), 1);
  EXPECT_DOUBLE_EQ(rows[0][2].value.double_value, 250.0);
}

TEST_F(SqlEngineExtraTest, VectorizedVarcharLikeAndSemiFilterPreserveNulls) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE w3_o (ok INT64, flag STRING(MAX), st STRING(MAX), "
         "amt DOUBLE, cmt STRING(MAX))");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE w3_l (lok INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO w3_o VALUES "
         "(1, 'A', 'F', 10.0, 'special packages'), "
         "(2, 'A', 'F', 20.0, 'unusual big packages'), "
         "(3, 'B', 'O', 30.0, NULL), "
         "(4, 'B', 'O', 40.0, 'normal order')");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO w3_l VALUES (1), (4), (NULL)");

  const auto like_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT flag, st, COUNT(*), SUM(amt), AVG(amt) FROM w3_o "
             "WHERE cmt NOT LIKE '%unusual%packages%' "
             "GROUP BY flag, st ORDER BY flag, st");
  const auto exists_rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT COUNT(*) FROM w3_o o "
             "WHERE EXISTS (SELECT 1 FROM w3_l l WHERE l.lok = o.ok)");
  const auto not_in_rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT COUNT(*) FROM w3_o WHERE ok NOT IN (SELECT lok FROM w3_l)");

  ASSERT_EQ(like_rows.size(), 2U);
  EXPECT_EQ(like_rows[0][0].AsStringView(), "A");
  EXPECT_EQ(like_rows[0][1].AsStringView(), "F");
  EXPECT_EQ(like_rows[0][2].AsInt64(), 1);
  EXPECT_DOUBLE_EQ(like_rows[0][3].value.double_value, 10.0);
  EXPECT_EQ(like_rows[1][0].AsStringView(), "B");
  EXPECT_EQ(like_rows[1][1].AsStringView(), "O");
  EXPECT_EQ(like_rows[1][2].AsInt64(), 1);
  EXPECT_DOUBLE_EQ(like_rows[1][3].value.double_value, 40.0);
  ASSERT_EQ(exists_rows.size(), 1U);
  EXPECT_EQ(exists_rows[0][0].AsInt64(), 2);
  ASSERT_EQ(not_in_rows.size(), 1U);
  EXPECT_EQ(not_in_rows[0][0].AsInt64(), 0);
}

TEST_F(SqlEngineExtraTest, ExtractYearGroupedDerivedJoinUsesCanonicalPipeline) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE w3_n (nk INT64, nm STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE w3_d (dk INT64, nk INT64, dt DATE, v DOUBLE)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO w3_n VALUES (1, 'JAPAN'), (2, 'FRANCE')");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO w3_d VALUES "
         "(10, 1, DATE '1995-03-01', 100.0), "
         "(11, 1, DATE '1995-08-15', 50.0), "
         "(12, 2, DATE '1996-01-20', 75.0)");

  const std::string q =
      "SELECT nation, yr, SUM(val) AS tot FROM ("
      "  SELECT n.nm AS nation, EXTRACT(YEAR FROM d.dt) AS yr, d.v AS val "
      "  FROM w3_n n, w3_d d WHERE n.nk = d.nk"
      ") sub GROUP BY nation, yr ORDER BY nation, yr DESC";
  const auto explain = RunSql(engine_.get(), context_.get(), "EXPLAIN " + q);
  const auto rows = RunSql(engine_.get(), context_.get(), q);

  std::string plan;
  for (const Row& r : explain) {
    plan.append(r[0].AsStringView());
    plan.push_back('\n');
  }
  EXPECT_NE(plan.find("op=reduce"), std::string::npos) << plan;
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0].AsStringView(), "FRANCE");
  EXPECT_EQ(rows[0][1].AsInt64(), 1996);
  EXPECT_DOUBLE_EQ(rows[0][2].value.double_value, 75.0);
  EXPECT_EQ(rows[1][0].AsStringView(), "JAPAN");
  EXPECT_EQ(rows[1][1].AsInt64(), 1995);
  EXPECT_DOUBLE_EQ(rows[1][2].value.double_value, 150.0);
}

TEST_F(SqlEngineExtraTest, FilteredSmallDimJoinStatsDoNotCollapseToZero) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE w4_reg (rk INT64, rn STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE w4_nat (nk INT64, rk INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO w4_reg VALUES "
         "(0, 'AFRICA'), (1, 'AMERICA'), (2, 'ASIA'), "
         "(3, 'EUROPE'), (4, 'MIDDLE EAST')");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO w4_nat VALUES "
         "(0, 0), (1, 0), (2, 1), (3, 1), (4, 2), "
         "(5, 2), (6, 3), (7, 3), (8, 4), (9, 4)");
  RunSql(engine_.get(), context_.get(), "ANALYZE");

  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT COUNT(*) FROM w4_nat n, w4_reg r "
                           "WHERE n.rk = r.rk AND r.rn = 'AFRICA'");
  const auto explain = RunSql(engine_.get(), context_.get(),
                              "EXPLAIN SELECT COUNT(*) FROM w4_nat n, w4_reg r "
                              "WHERE n.rk = r.rk AND r.rn = 'AFRICA'");

  std::string plan;
  for (const Row& r : explain) {
    plan.append(r[0].AsStringView());
    plan.push_back('\n');
  }
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0].AsInt64(), 2);
  EXPECT_EQ(plan.find("estimated rows: 0)"), std::string::npos) << plan;
}

TEST_F(SqlEngineExtraTest, GroupedMemoReplaysExactPlanAcrossTransactions) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE memo_fact (k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE memo_dim (k INT64, tag STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO memo_fact VALUES (1, 5), (1, 7), (2, 9)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO memo_dim VALUES (1, 'x'), (2, 'y')");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  PreparedPlanCache::Instance().Clear();
  thread_compiled_plans.clear();
  const auto read = [&](const std::string& tag) {
    auto ctx = database_->BeginReadOnlyContext();
    auto rows = RunSql(engine_.get(), &ctx,
                       "SELECT d.tag, COUNT(*) AS n, AVG(f.v) AS mean_v "
                       "FROM memo_fact f, memo_dim d WHERE f.k = d.k "
                       "AND d.tag = '" +
                           tag + "' GROUP BY d.tag");
    EXPECT_EQ(ctx.PreCommit(), Status::kSuccess);
    return rows;
  };

  const auto first = read("x");
  const auto before = PlanCacheStats().replays.load();
  const auto replay = read("x");

  ASSERT_EQ(first.size(), 1U);
  EXPECT_EQ(first[0][0].AsStringView(), "x");
  EXPECT_EQ(first[0][1].AsInt64(), 2);
  EXPECT_DOUBLE_EQ(first[0][2].value.double_value, 6.0);
  EXPECT_EQ(first, replay);
  EXPECT_GT(PlanCacheStats().replays.load(), before);

  const auto changed = read("y");
  ASSERT_EQ(changed.size(), 1U);
  EXPECT_EQ(changed[0][0].AsStringView(), "y");
  EXPECT_EQ(changed[0][1].AsInt64(), 1);
  EXPECT_DOUBLE_EQ(changed[0][2].value.double_value, 9.0);
}

TEST_F(SqlEngineExtraTest, GroupedCorePlanCacheHitsAndInvalidatesOnDdl) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE w5_a (ak INT64, bk INT64, v DOUBLE)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE w5_b (bk INT64, nm STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO w5_a VALUES (1, 10, 5.0), (2, 10, 7.0), (3, 20, 9.0)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO w5_b VALUES (10, 'X'), (20, 'Y')");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  const std::string q =
      "SELECT b.nm, SUM(a.v) AS s FROM w5_a a, w5_b b "
      "WHERE a.bk = b.bk AND b.bk = a.bk "
      "GROUP BY b.nm ORDER BY b.nm";
  auto ctx1 = database_->BeginReadOnlyContext();
  const auto r1 = RunSql(engine_.get(), &ctx1, q);
  ASSERT_EQ(ctx1.PreCommit(), Status::kSuccess);
  auto ctx2 = database_->BeginReadOnlyContext();
  const auto r2 = RunSql(engine_.get(), &ctx2, q);
  ASSERT_EQ(ctx2.PreCommit(), Status::kSuccess);
  ASSERT_EQ(r1, r2);
  ASSERT_EQ(r1.size(), 2U);
  EXPECT_EQ(r1[0][0].AsStringView(), "X");
  EXPECT_DOUBLE_EQ(r1[0][1].value.double_value, 12.0);
  EXPECT_EQ(r1[1][0].AsStringView(), "Y");
  EXPECT_DOUBLE_EQ(r1[1][1].value.double_value, 9.0);

  auto ctx_ins = database_->BeginContext();
  RunSql(engine_.get(), &ctx_ins, "INSERT INTO w5_a VALUES (4, 20, 1.0)");
  ASSERT_EQ(ctx_ins.PreCommit(), Status::kSuccess);
  auto ctx3 = database_->BeginReadOnlyContext();
  const auto r3 = RunSql(engine_.get(), &ctx3, q);
  ASSERT_EQ(ctx3.PreCommit(), Status::kSuccess);
  ASSERT_EQ(r3.size(), 2U);
  EXPECT_DOUBLE_EQ(r3[1][1].value.double_value, 10.0);
}

TEST_F(SqlEngineExtraTest,
       GroupedAndMultiRelationPlanCacheReplaysExactLiteralsAndInvalidates) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE pc_a (k INT64 PRIMARY KEY, g INT64, v DOUBLE)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE pc_b (g INT64 PRIMARY KEY, tag STRING(MAX))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO pc_a VALUES (1, 10, 5.0), (2, 10, 7.0), (3, 20, 9.0)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO pc_b VALUES (10, 'alpha'), (20, 'beta')");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  {
    auto analyze_ctx = database_->BeginContext();
    RunSql(engine_.get(), &analyze_ctx, "ANALYZE");
    ASSERT_EQ(analyze_ctx.PreCommit(), Status::kSuccess);
  }

  PreparedPlanCache::Instance().Clear();
  thread_compiled_plans.clear();
  const std::string grouped_q =
      "SELECT b.tag, SUM(a.v) AS s FROM pc_a a, pc_b b "
      "WHERE a.g = b.g AND a.v >= 5.0 GROUP BY b.tag ORDER BY b.tag";
  const std::string grouped_diff_lit =
      "SELECT b.tag, SUM(a.v) AS s FROM pc_a a, pc_b b "
      "WHERE a.g = b.g AND a.v >= 8.0 GROUP BY b.tag ORDER BY b.tag";
  const std::string join_q =
      "SELECT a.k, b.tag FROM pc_a a, pc_b b "
      "WHERE a.g = b.g AND b.tag = 'alpha' ORDER BY a.k LIMIT 10";

  auto ctx1 = database_->BeginReadOnlyContext();
  const auto g1 = RunSql(engine_.get(), &ctx1, grouped_q);
  const auto j1 = RunSql(engine_.get(), &ctx1, join_q);
  ASSERT_EQ(ctx1.PreCommit(), Status::kSuccess);

  const uint64_t replays_before = PlanCacheStats().replays.load();
  auto ctx2 = database_->BeginReadOnlyContext();
  const auto g2 = RunSql(engine_.get(), &ctx2, grouped_q);
  const auto j2 = RunSql(engine_.get(), &ctx2, join_q);
  ASSERT_EQ(ctx2.PreCommit(), Status::kSuccess);
  EXPECT_EQ(g1, g2);
  EXPECT_EQ(j1, j2);
  EXPECT_GE(PlanCacheStats().replays.load(), replays_before + 2U);

  auto ctx_lit = database_->BeginReadOnlyContext();
  const auto g_diff = RunSql(engine_.get(), &ctx_lit, grouped_diff_lit);
  ASSERT_EQ(ctx_lit.PreCommit(), Status::kSuccess);
  ASSERT_EQ(g_diff.size(), 1U);
  EXPECT_EQ(g_diff[0][0].AsStringView(), "beta");
  EXPECT_DOUBLE_EQ(g_diff[0][1].value.double_value, 9.0);

  auto ctx_dml = database_->BeginContext();
  RunSql(engine_.get(), &ctx_dml, "INSERT INTO pc_a VALUES (4, 10, 8.0)");
  ASSERT_EQ(ctx_dml.PreCommit(), Status::kSuccess);

  auto ctx3 = database_->BeginReadOnlyContext();
  const auto g3 = RunSql(engine_.get(), &ctx3, grouped_q);
  ASSERT_EQ(ctx3.PreCommit(), Status::kSuccess);
  ASSERT_EQ(g3.size(), 2U);
  EXPECT_DOUBLE_EQ(g3[0][1].value.double_value, 20.0);

  auto ctx_ddl = database_->BeginContext();
  RunSql(engine_.get(), &ctx_ddl, "CREATE INDEX pc_a_g_idx ON pc_a(g)");
  ASSERT_EQ(ctx_ddl.PreCommit(), Status::kSuccess);

  const uint64_t replays_after_ddl = PlanCacheStats().replays.load();
  auto ctx4 = database_->BeginReadOnlyContext();
  const auto g4 = RunSql(engine_.get(), &ctx4, grouped_q);
  ASSERT_EQ(ctx4.PreCommit(), Status::kSuccess);
  EXPECT_EQ(g4, g3);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_after_ddl);
}

TEST_F(SqlEngineExtraTest, ExplainFormatJsonEmitsStructuredPlanAndCost) {
  auto ctx0 = database_->BeginContext();
  RunSql(engine_.get(), &ctx0, "CREATE TABLE ej_t (id INT64, v INT64)");
  RunSql(engine_.get(), &ctx0,
         "INSERT INTO ej_t VALUES (1, 10), (2, 20), (3, 30)");
  ASSERT_EQ(ctx0.PreCommit(), Status::kSuccess);

  auto ctx1 = database_->BeginReadOnlyContext();
  const auto rows =
      RunSql(engine_.get(), &ctx1,
             "EXPLAIN (FORMAT JSON) SELECT id FROM ej_t WHERE v > 15");
  ASSERT_EQ(ctx1.PreCommit(), Status::kSuccess);

  ASSERT_EQ(rows.size(), 1U);
  const std::string json(rows[0][0].AsStringView());
  EXPECT_NE(json.find("\"format\":\"json\""), std::string::npos);
  EXPECT_NE(json.find("\"planning_ms\":"), std::string::npos);
  EXPECT_NE(json.find("\"estimated_rows\":"), std::string::npos);
  EXPECT_NE(json.find("\"cumulative_cost\":"), std::string::npos);
  EXPECT_NE(json.find("\"consumed_steps\":"), std::string::npos);
  EXPECT_NE(json.find("\"plan_lines\":["), std::string::npos);
}

TEST_F(SqlEngineExtraTest, CeFeedbackRecordsObservedRowsOnSelectExecution) {
  auto ctx0 = database_->BeginContext();
  RunSql(engine_.get(), &ctx0, "CREATE TABLE fb_t (id INT64, v INT64)");
  RunSql(engine_.get(), &ctx0,
         "INSERT INTO fb_t VALUES (1, 10), (2, 20), (3, 30), (4, 40)");
  ASSERT_EQ(ctx0.PreCommit(), Status::kSuccess);

  engine_->CeFeedback().Clear();
  EXPECT_EQ(engine_->CeFeedback().Size(), 0U);

  auto ctx1 = database_->BeginReadOnlyContext();
  const auto r1 =
      RunSql(engine_.get(), &ctx1, "SELECT id FROM fb_t WHERE v >= 20");
  ASSERT_EQ(ctx1.PreCommit(), Status::kSuccess);

  EXPECT_EQ(r1.size(), 3U);
  EXPECT_GE(engine_->CeFeedback().Size(), 1U);
}

TEST_F(SqlEngineExtraTest,
       CeFeedbackHitsAcrossSessionQueriesAndChildEnginesAndInvalidates) {
  // Commit the fixture's catalog-dirty SetUp txn so CREATE INDEX below does
  // not see an unrelated in-flight DDL transaction.
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  auto ctx0 = database_->BeginContext();
  RunSql(engine_.get(), &ctx0, "CREATE TABLE fbh_t (id INT64, v INT64)");
  RunSql(engine_.get(), &ctx0,
         "INSERT INTO fbh_t VALUES (1, 10), (2, 20), (3, 30), (4, 40)");
  ASSERT_EQ(ctx0.PreCommit(), Status::kSuccess);
  engine_->CeFeedback().Clear();
  const uint64_t hits_before = engine_->CeFeedback().HitCount();

  auto ctx1 = database_->BeginReadOnlyContext();
  const auto r1 = RunSql(engine_.get(), &ctx1, "SELECT id FROM fbh_t");
  const uint64_t hits_after_fill = engine_->CeFeedback().HitCount();
  // Different projection bypasses the compiled plan cache and re-runs Cascades.
  const auto r2 = RunSql(engine_.get(), &ctx1, "SELECT v FROM fbh_t");
  const uint64_t hits_after_second = engine_->CeFeedback().HitCount();
  // Child SqlEngine for UNION ALL branches shares the session cache.
  const auto r3 = RunSql(engine_.get(), &ctx1,
                         "SELECT id FROM fbh_t UNION ALL SELECT v FROM fbh_t");
  const uint64_t hits_after_child = engine_->CeFeedback().HitCount();
  // Separate SqlEngine session stays isolated.
  SqlEngine other_session(*database_);
  ASSERT_EQ(ctx1.PreCommit(), Status::kSuccess);

  EXPECT_EQ(r1.size(), 4U);
  EXPECT_EQ(r2.size(), 4U);
  EXPECT_EQ(r3.size(), 8U);
  EXPECT_EQ(hits_after_fill, hits_before);
  EXPECT_GT(hits_after_second, hits_after_fill);
  EXPECT_GT(hits_after_child, hits_after_second);
  EXPECT_EQ(other_session.CeFeedback().Size(), 0U);

  // DML invalidates the session cache.
  auto ctx_dml = database_->BeginContext();
  RunSql(engine_.get(), &ctx_dml, "INSERT INTO fbh_t VALUES (5, 50)");
  ASSERT_EQ(ctx_dml.PreCommit(), Status::kSuccess);
  EXPECT_EQ(engine_->CeFeedback().Size(), 0U);

  // Re-populate, then verify ANALYZE invalidates.
  auto ctx2 = database_->BeginReadOnlyContext();
  (void)RunSql(engine_.get(), &ctx2, "SELECT id, v FROM fbh_t");
  ASSERT_EQ(ctx2.PreCommit(), Status::kSuccess);
  EXPECT_GE(engine_->CeFeedback().Size(), 1U);
  auto ctx_an = database_->BeginContext();
  RunSql(engine_.get(), &ctx_an, "ANALYZE fbh_t");
  ASSERT_EQ(ctx_an.PreCommit(), Status::kSuccess);
  EXPECT_EQ(engine_->CeFeedback().Size(), 0U);

  // Re-populate, then verify DDL from another session invalidates via
  // SchemaEpoch sync on the next prepare.
  auto ctx3 = database_->BeginReadOnlyContext();
  (void)RunSql(engine_.get(), &ctx3, "SELECT v, id FROM fbh_t");
  ASSERT_EQ(ctx3.PreCommit(), Status::kSuccess);
  EXPECT_GE(engine_->CeFeedback().Size(), 1U);
  auto ctx_ddl = database_->BeginContext();
  RunSql(&other_session, &ctx_ddl, "CREATE INDEX fbh_idx ON fbh_t(v)");
  ASSERT_EQ(ctx_ddl.PreCommit(), Status::kSuccess);
  const uint64_t hits_pre_epoch = engine_->CeFeedback().HitCount();
  auto ctx4 = database_->BeginReadOnlyContext();
  (void)RunSql(engine_.get(), &ctx4, "EXPLAIN SELECT id FROM fbh_t");
  ASSERT_EQ(ctx4.PreCommit(), Status::kSuccess);
  EXPECT_EQ(engine_->CeFeedback().Size(), 0U);
  EXPECT_EQ(engine_->CeFeedback().HitCount(), hits_pre_epoch);

  // Uncommitted dirty-txn observation is discarded on rollback.
  auto ctx_abort = database_->BeginContext();
  RunSql(engine_.get(), &ctx_abort, "INSERT INTO fbh_t VALUES (6, 60)");
  (void)RunSql(engine_.get(), &ctx_abort, "SELECT id + 1 FROM fbh_t");
  EXPECT_GE(engine_->CeFeedback().Size(), 1U);
  ASSERT_EQ(ctx_abort.Abort(), Status::kSuccess);
  EXPECT_EQ(engine_->CeFeedback().Size(), 0U);
}

TEST_F(SqlEngineExtraTest,
       CeFeedbackCombinedFilteredScanJoinCostAndInvalidationE2E) {
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  auto ctx0 = database_->BeginContext();
  RunSql(engine_.get(), &ctx0,
         "CREATE TABLE corr_a (id INT64, a INT64, b INT64, v FLOAT64)");
  RunSql(engine_.get(), &ctx0,
         "CREATE TABLE corr_b (id INT64, a INT64, b INT64, v FLOAT64)");
  RunSql(engine_.get(), &ctx0, "CREATE TABLE corr_stale (id INT64, a INT64)");
  RunSql(engine_.get(), &ctx0,
         "INSERT INTO corr_a SELECT n, MOD(n, 100), MOD(n, 100), "
         "CAST(MOD(n, 50) AS FLOAT64) * 0.25 "
         "FROM UNNEST(GENERATE_ARRAY(0, 9999)) AS n");
  RunSql(engine_.get(), &ctx0,
         "INSERT INTO corr_b SELECT n, MOD(n, 100), MOD(n, 100), "
         "CAST(MOD(n, 50) AS FLOAT64) * 0.5 "
         "FROM UNNEST(GENERATE_ARRAY(0, 9999)) AS n");
  RunSql(engine_.get(), &ctx0,
         "INSERT INTO corr_stale SELECT n, MOD(n, 5) "
         "FROM UNNEST(GENERATE_ARRAY(0, 9)) AS n");
  ASSERT_EQ(ctx0.PreCommit(), Status::kSuccess);

  auto ctx_an = database_->BeginContext();
  RunSql(engine_.get(), &ctx_an, "ANALYZE corr_a");
  RunSql(engine_.get(), &ctx_an, "ANALYZE corr_b");
  RunSql(engine_.get(), &ctx_an, "ANALYZE corr_stale");
  ASSERT_EQ(ctx_an.PreCommit(), Status::kSuccess);

  // Make corr_stale column-value stats stale (10 analyzed -> 500 actual, with
  // all 490 new rows carrying a = 0 so a = 0 has 492 actual rows vs ~100 est).
  auto ctx_stale = database_->BeginContext();
  RunSql(engine_.get(), &ctx_stale,
         "INSERT INTO corr_stale SELECT 10 + n, 0 "
         "FROM UNNEST(GENERATE_ARRAY(0, 489)) AS n");
  ASSERT_EQ(ctx_stale.PreCommit(), Status::kSuccess);
  // Warm in-memory table scan state before measuring pre/post-feedback cost so
  // the first-read drop in base scan cost does not mask the Projection
  // increase.
  {
    auto ctx_warm = database_->BeginReadOnlyContext();
    (void)RunSql(engine_.get(), &ctx_warm, "SELECT COUNT(*) FROM corr_stale");
    ASSERT_EQ(ctx_warm.PreCommit(), Status::kSuccess);
  }
  engine_->CeFeedback().Clear();

  struct ExplainMetrics {
    uint64_t est_rows{0};
    double local_cost{0.0};
    double cumulative_cost{0.0};
    std::string raw;
  };
  auto parse_num = [](const std::string& text, std::string_view key) -> double {
    const size_t pos = text.find(key);
    EXPECT_NE(pos, std::string::npos) << "missing " << key << " in " << text;
    if (pos == std::string::npos) {
      return -1.0;
    }
    return std::stod(text.substr(pos + key.size()));
  };
  auto explain_json = [&](TransactionContext* ctx,
                          const std::string& sql) -> ExplainMetrics {
    const auto rows =
        RunSql(engine_.get(), ctx, "EXPLAIN (FORMAT JSON) " + sql);
    std::string text;
    for (const Row& r : rows) {
      text += r[0].AsStringView();
    }
    ExplainMetrics m;
    const size_t ep = text.find("\"estimated_rows\":");
    EXPECT_NE(ep, std::string::npos) << text;
    if (ep != std::string::npos) {
      m.est_rows = std::stoull(text.substr(ep + 17));
    }
    m.local_cost = parse_num(text, "\"local_cost\":");
    m.cumulative_cost = parse_num(text, "\"cumulative_cost\":");
    m.raw = std::move(text);
    return m;
  };
  auto explain_text = [&](TransactionContext* ctx, const std::string& sql) {
    const auto rows = RunSql(engine_.get(), ctx, sql);
    std::string text;
    for (const Row& r : rows) {
      text += r[0].AsStringView();
      text += '\n';
    }
    return text;
  };

  auto ctx = database_->BeginReadOnlyContext();
  const auto check_feedback = [&](const std::string& sql,
                                  uint64_t expected_actual,
                                  bool expect_cost_higher) -> ExplainMetrics {
    SCOPED_TRACE(sql);
    const ExplainMetrics before = explain_json(&ctx, sql);
    EXPECT_NE(before.est_rows, expected_actual) << before.raw;
    const auto got = RunSql(engine_.get(), &ctx, sql);
    EXPECT_EQ(got.size(), expected_actual);
    const uint64_t hits_before = engine_->CeFeedback().HitCount();
    const ExplainMetrics after = explain_json(&ctx, sql);
    EXPECT_GT(engine_->CeFeedback().HitCount(), hits_before) << after.raw;
    EXPECT_EQ(after.est_rows, expected_actual)
        << "before=" << before.est_rows << " after=" << after.raw;
    const std::string est_token = "est_rows=" + std::to_string(expected_actual);
    bool found_exact_est_token = false;
    for (size_t pos = after.raw.find(est_token); pos != std::string::npos;
         pos = after.raw.find(est_token, pos + est_token.size())) {
      const size_t end = pos + est_token.size();
      if (end == after.raw.size() || after.raw[end] < '0' ||
          after.raw[end] > '9') {
        found_exact_est_token = true;
        break;
      }
    }
    EXPECT_TRUE(found_exact_est_token) << est_token << "\n" << after.raw;
    if (expect_cost_higher) {
      EXPECT_GT(after.cumulative_cost, before.cumulative_cost)
          << "before=" << before.raw << "\nafter=" << after.raw;
      EXPECT_GT(after.local_cost, before.local_cost)
          << "before=" << before.raw << "\nafter=" << after.raw;
    } else {
      EXPECT_LT(after.cumulative_cost, before.cumulative_cost)
          << "before=" << before.raw << "\nafter=" << after.raw;
      EXPECT_LT(after.local_cost, before.local_cost)
          << "before=" << before.raw << "\nafter=" << after.raw;
    }
    return before;
  };

  // 1. Stale kScan: unfiltered scan uses LiveRows() (exact 500), while a = 0
  // still uses the stale pre-insert histogram until feedback corrects it.
  EXPECT_EQ(explain_json(&ctx, "SELECT id FROM corr_stale").est_rows, 500U);
  (void)check_feedback("SELECT id FROM corr_stale WHERE a = 0", 492U, true);

  // 2. Filtered kScan: correlated hit (FORMAT is outside IsSafeForSampleEval,
  // so stats-v8 cannot collapse it to exact 100 before feedback) and correlated
  // zero (>0 -> 0).
  const std::string scan_hit_sql =
      "SELECT id FROM corr_a WHERE a = 7 AND FORMAT('%d', b) = '7'";
  const ExplainMetrics scan_hit_before =
      check_feedback(scan_hit_sql, 100U, true);
  const std::string scan_analyze =
      explain_text(&ctx, "EXPLAIN ANALYZE " + scan_hit_sql);
  EXPECT_NE(scan_analyze.find("Q-Error: 1.00"), std::string::npos)
      << scan_analyze;
  (void)check_feedback("SELECT id FROM corr_a WHERE a = 7 AND b = 8", 0U,
                       false);

  // 3. Truncated / sampled exclusions must not record or alter EXPLAIN.
  const std::vector<std::pair<std::string, std::string>> exclusions = {
      {"SELECT id FROM corr_a WHERE a = 11 AND b = 11",
       "SELECT id FROM corr_a WHERE a = 11 AND b = 11 LIMIT 0"},
      {"SELECT id FROM corr_a WHERE a = 12 AND b = 12",
       "SELECT id FROM corr_a WHERE a = 12 AND b = 12 LIMIT 5"},
      {"SELECT id FROM corr_a WHERE a = 13 AND b = 13",
       "SELECT id FROM corr_a WHERE a = 13 AND b = 13 LIMIT 1000 OFFSET 90"},
      {"SELECT id FROM corr_a WHERE a = 14 AND b = 14",
       "SELECT id FROM corr_a TABLESAMPLE RESERVOIR(5 ROWS) "
       "WHERE a = 14 AND b = 14"},
  };
  for (const auto& [probe_sql, run_sql] : exclusions) {
    SCOPED_TRACE(run_sql);
    const ExplainMetrics before = explain_json(&ctx, probe_sql);
    const size_t size_before = engine_->CeFeedback().Size();
    (void)RunSql(engine_.get(), &ctx, run_sql);
    EXPECT_EQ(engine_->CeFeedback().Size(), size_before);
    const uint64_t hits_before = engine_->CeFeedback().HitCount();
    const ExplainMetrics after = explain_json(&ctx, probe_sql);
    EXPECT_EQ(engine_->CeFeedback().HitCount(), hits_before);
    EXPECT_EQ(after.est_rows, before.est_rows);
  }

  // 4. kJoin: aliased correlated hit, unaliased correlated hit, disjoint zero.
  const std::string join_alias_sql =
      "SELECT x.id FROM corr_a x JOIN corr_b y ON x.id = y.id "
      "WHERE x.a = 7 AND x.b = 7 AND y.a = 7 AND y.b = 7";
  const ExplainMetrics join_alias_before =
      check_feedback(join_alias_sql, 100U, true);
  (void)check_feedback(
      "SELECT corr_a.id FROM corr_a JOIN corr_b ON corr_a.id = corr_b.id "
      "WHERE corr_a.a = 9 AND corr_a.b = 9 AND corr_b.a = 9 AND corr_b.b = 9",
      100U, true);
  (void)check_feedback(
      "SELECT x.id FROM corr_a x JOIN corr_b y ON x.id = y.id "
      "WHERE x.a = 7 AND y.b = 8",
      0U, false);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  // 5. Post-DML INSERT invalidates corr_a (and joins referencing corr_a)
  // while preserving unrelated corr_stale's and untouched corr_b build-side
  // cached feedback entries.
  auto ctx_dml = database_->BeginContext();
  RunSql(engine_.get(), &ctx_dml,
         "INSERT INTO corr_a VALUES (999999, 7, 7, 1.0)");
  ASSERT_EQ(ctx_dml.PreCommit(), Status::kSuccess);
  EXPECT_EQ(engine_->CeFeedback().Size(), 4U);

  auto ctx_post = database_->BeginReadOnlyContext();
  const uint64_t hits_post_before = engine_->CeFeedback().HitCount();
  const uint64_t tmpl_hits_post_before =
      engine_->CeFeedback().TemplateHitCount();
  const ExplainMetrics scan_post = explain_json(&ctx_post, scan_hit_sql);
  // Exact observation for corr_a is invalidated by the 1-row INSERT, while the
  // template selectivity multiplier survives small DML below the 10% threshold.
  EXPECT_EQ(engine_->CeFeedback().HitCount(), hits_post_before);
  EXPECT_GT(engine_->CeFeedback().TemplateHitCount(), tmpl_hits_post_before);
  EXPECT_GT(scan_post.est_rows, scan_hit_before.est_rows);
  (void)explain_json(&ctx_post, "SELECT id FROM corr_stale WHERE a = 0");
  const uint64_t hits_after_stale = engine_->CeFeedback().HitCount();
  EXPECT_GT(hits_after_stale, hits_post_before);
  // Verify all three surviving corr_b build-side entries are genuine 100-row
  // scan observations (multi-table parameterized RunSql does not synthesize
  // IS NOT NULL on the corr_b subtree, so the observed Selection excludes it).
  const std::vector<std::string> corr_b_probes = {
      "SELECT y.id FROM corr_b y WHERE y.a = 7 AND y.b = 7",
      "SELECT corr_b.id FROM corr_b WHERE corr_b.a = 9 AND corr_b.b = 9",
      "SELECT y.id FROM corr_b y WHERE y.b = 8",
  };
  size_t corr_b_hits = 0;
  for (const std::string& b_sql : corr_b_probes) {
    const uint64_t before_b = engine_->CeFeedback().HitCount();
    const ExplainMetrics b_post = explain_json(&ctx_post, b_sql);
    if (engine_->CeFeedback().HitCount() > before_b) {
      ++corr_b_hits;
      EXPECT_EQ(b_post.est_rows, 100U) << b_sql;
    }
  }
  EXPECT_EQ(corr_b_hits, 3U);
  // Drop corr_b's surviving build-side entries before checking join_alias_sql
  // so a hit on corr_b's child group is not confused with the invalidated join.
  EXPECT_TRUE(engine_->CeFeedback().InvalidateTable("corr_b"));
  EXPECT_EQ(engine_->CeFeedback().Size(), 1U);
  const uint64_t hits_before_join = engine_->CeFeedback().HitCount();
  const ExplainMetrics join_post = explain_json(&ctx_post, join_alias_sql);
  ASSERT_EQ(ctx_post.PreCommit(), Status::kSuccess);
  EXPECT_EQ(engine_->CeFeedback().HitCount(), hits_before_join);
  EXPECT_EQ(join_post.est_rows, join_alias_before.est_rows);
}

TEST_F(SqlEngineExtraTest,
       CeFeedbackExcludesTruncatedSampledAggregatePartialAndExplain) {
  auto ctx0 = database_->BeginContext();
  RunSql(engine_.get(), &ctx0, "CREATE TABLE fbx_t (id INT64, v INT64)");
  RunSql(engine_.get(), &ctx0,
         "INSERT INTO fbx_t VALUES (1, 10), (2, 20), (3, 20), (4, 40)");
  ASSERT_EQ(ctx0.PreCommit(), Status::kSuccess);
  engine_->CeFeedback().Clear();

  auto ctx1 = database_->BeginReadOnlyContext();
  for (const char* sql : {
           "SELECT id FROM fbx_t LIMIT 0",
           "SELECT id FROM fbx_t WHERE v >= 20 LIMIT 0",
           "SELECT id FROM fbx_t LIMIT 2",
           "SELECT id FROM fbx_t LIMIT 10 OFFSET 1",
           "SELECT DISTINCT v FROM fbx_t",
           "SELECT DISTINCT ON (v) id, v FROM fbx_t ORDER BY v, id",
           "SELECT id FROM fbx_t TABLESAMPLE BERNOULLI (50 PERCENT)",
           "EXPLAIN ANALYZE SELECT id FROM fbx_t WHERE v >= 20",
       }) {
    (void)RunSql(engine_.get(), &ctx1, sql);
    EXPECT_EQ(engine_->CeFeedback().Size(), 0U) << sql;
  }

  // Partial consumption (stopping after the first batch without EOF) and
  // zero-row pulls must not record an observation.
  {
    auto prepared = engine_->Prepare(ctx1, "SELECT id FROM fbx_t");
    ASSERT_TRUE(prepared.HasValue()) << engine_->LastError();
    DataChunk chunk;
    EXPECT_EQ(prepared.Value()->NextBatch(&chunk, 0), 0U);
    EXPECT_EQ(engine_->CeFeedback().Size(), 0U);
    EXPECT_EQ(prepared.Value()->NextBatch(&chunk, 1), 1U);
    EXPECT_EQ(engine_->CeFeedback().Size(), 0U);
  }
  EXPECT_EQ(engine_->CeFeedback().Size(), 0U);

  // Runtime error during scan/projection must not record an observation.
  {
    auto res = engine_->Execute(ctx1, "SELECT 1 / (id - 2) FROM fbx_t");
    if (res.HasValue()) {
      QueryResult qr = res.MoveValue();
      qr.Drain();
      EXPECT_NE(qr.GetStatus(), Status::kSuccess);
    }
    EXPECT_EQ(engine_->CeFeedback().Size(), 0U);
  }
  ASSERT_EQ(ctx1.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, CeFeedbackLruRefreshAndCanonicalSignature) {
  feedback::CeFeedbackCache cache(/*max_entries=*/2);
  const feedback::FeedbackKey k1{1, 0};
  const feedback::FeedbackKey k2{2, 0};
  const feedback::FeedbackKey k3{3, 0};

  cache.Record(k1, 10.0, 100.0, feedback::ObservationKind::kPartial);
  cache.Record(k1, 10.0, 100.0, feedback::ObservationKind::kSampled);
  EXPECT_EQ(cache.Size(), 0U);

  cache.Record(k1, 10.0, 100.0);
  cache.Record(k2, 10.0, 200.0);
  ASSERT_TRUE(cache.Lookup(k1).has_value());
  cache.Record(k3, 10.0, 300.0);

  EXPECT_TRUE(cache.Lookup(k1).has_value());
  EXPECT_FALSE(cache.Lookup(k2).has_value());
  EXPECT_TRUE(cache.Lookup(k3).has_value());
  EXPECT_EQ(cache.HitCount(), 3U);
  EXPECT_EQ(cache.MissCount(), 1U);

  // Stale in-flight generation is dropped after Clear().
  const uint64_t gen = cache.Generation();
  cache.Clear();
  cache.RecordIfGeneration(k1, 10.0, 100.0, gen);
  EXPECT_EQ(cache.Size(), 0U);

  // Relation-order independence and relation/predicate domain separation.
  const std::vector<feedback::RelationInstance> ab{{"a", "a", 1},
                                                   {"b", "b", 2}};
  const std::vector<feedback::RelationInstance> ba{{"b", "b", 2},
                                                   {"a", "a", 1}};
  const std::vector<feedback::RelationInstance> a_only{{"a", "a", 1}};
  const std::vector<Expression> join_eq{BinaryExpressionExp(
      ColumnValueExp("a.x"), BinaryOperation::kEquals, ColumnValueExp("b.x"))};
  EXPECT_EQ(feedback::BuildCanonicalFeedbackKey(1, ab, join_eq),
            feedback::BuildCanonicalFeedbackKey(1, ba, join_eq));
  EXPECT_NE(feedback::BuildCanonicalFeedbackKey(1, ab, {}),
            feedback::BuildCanonicalFeedbackKey(1, a_only, join_eq));

  // Alias canonicalization (phys#k), self-join safety, and typed value hashing.
  const auto eq = [](const char* col, Value v) {
    return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                               ConstantValueExp(std::move(v)));
  };
  const std::vector<feedback::RelationInstance> fg{{"f", "Fact", 10},
                                                   {"d", "Dim", 20}};
  const std::vector<feedback::RelationInstance> xy{{"x", "fact", 10},
                                                   {"y", "dim", 20}};
  const std::vector<Expression> fg_pred{
      BinaryExpressionExp(ColumnValueExp("f.did"), BinaryOperation::kEquals,
                          ColumnValueExp("d.id")),
      eq("d.k", Value(int64_t{7}))};
  const std::vector<Expression> xy_pred{
      eq("y.k", Value(int64_t{7})),
      BinaryExpressionExp(ColumnValueExp("y.id"), BinaryOperation::kEquals,
                          ColumnValueExp("x.did"))};
  EXPECT_EQ(feedback::BuildCanonicalFeedbackKey(2, fg, fg_pred),
            feedback::BuildCanonicalFeedbackKey(2, xy, xy_pred));

  // Self-join with swapped aliases matches; distinct predicate does not.
  const std::vector<feedback::RelationInstance> sj1{{"d1", "date_dim", 5},
                                                    {"d2", "date_dim", 5}};
  const std::vector<feedback::RelationInstance> sj2{{"x2", "date_dim", 5},
                                                    {"x1", "date_dim", 5}};
  const std::vector<Expression> sj1_pred{eq("d1.yr", Value(int64_t{2001})),
                                         eq("d2.yr", Value(int64_t{2002}))};
  const std::vector<Expression> sj2_pred{eq("x1.yr", Value(int64_t{2001})),
                                         eq("x2.yr", Value(int64_t{2002}))};
  const std::vector<Expression> sj3_pred{eq("d1.yr", Value(int64_t{2001})),
                                         eq("d2.yr", Value(int64_t{2003}))};
  EXPECT_EQ(feedback::BuildCanonicalFeedbackKey(2, sj1, sj1_pred),
            feedback::BuildCanonicalFeedbackKey(2, sj2, sj2_pred));
  EXPECT_NE(feedback::BuildCanonicalFeedbackKey(2, sj1, sj1_pred),
            feedback::BuildCanonicalFeedbackKey(2, sj1, sj3_pred));

  // -0.0 matches +0.0; INT64 vs UINT64 vs DOUBLE vs STRING stay distinct;
  // und:ci folds case while binary does not; NUMERIC scale is preserved.
  const std::vector<feedback::RelationInstance> one{{"t", "T", 3}};
  const auto key1 = [&](const char* col, Value v) {
    const std::vector<Expression> ps{eq(col, std::move(v))};
    return feedback::BuildCanonicalFeedbackKey(1, one, ps);
  };
  EXPECT_EQ(key1("t.f", Value(-0.0)), key1("t.f", Value(0.0)));
  EXPECT_NE(key1("t.k", Value(int64_t{1})),
            key1("t.k", Value(int64_t{1}).WithUnsigned()));
  EXPECT_NE(key1("t.k", Value(int64_t{1})), key1("t.k", Value(1.0)));
  const uint8_t ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
  EXPECT_EQ(key1("t.s", Value("ABC").WithCollation(ci)),
            key1("t.s", Value("abc").WithCollation(ci)));
  EXPECT_NE(key1("t.s", Value("ABC")), key1("t.s", Value("abc")));
  EXPECT_NE(key1("t.n", Value::Numeric(Numeric128::FromInt64(1, 1))),
            key1("t.n", Value::Numeric(Numeric128::FromInt64(1, 2))));

  // Optimizer-injected IS NOT NULL implied by a strict equality is stripped,
  // while standalone IS NOT NULL stays distinct.
  const std::vector<Expression> eq_only{eq("t.k", Value(int64_t{1}))};
  const std::vector<Expression> eq_plus_nn{
      eq("t.k", Value(int64_t{1})),
      UnaryExpressionExp(ColumnValueExp("t.k"), UnaryOperation::kIsNotNull)};
  const std::vector<Expression> nn_only{
      UnaryExpressionExp(ColumnValueExp("t.k"), UnaryOperation::kIsNotNull)};
  EXPECT_EQ(feedback::BuildCanonicalFeedbackKey(1, one, eq_only),
            feedback::BuildCanonicalFeedbackKey(1, one, eq_plus_nn));
  EXPECT_NE(feedback::BuildCanonicalFeedbackKey(1, one, {}),
            feedback::BuildCanonicalFeedbackKey(1, one, nn_only));

  // Default CeFeedbackCache capacity is 4096.
  feedback::CeFeedbackCache default_cache;
  for (uint64_t i = 0; i < 4200; ++i) {
    default_cache.Record({i + 1, 1}, 1.0, 1.0);
  }
  EXPECT_EQ(default_cache.Size(), 4096U);
}

TEST_F(SqlEngineExtraTest,
       ExplainJsonEmitsResourceIdAndRankingWindowNotPreserving) {
  {
    auto ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "CREATE TABLE ew_t (k INT64, v INT64)");
    RunSql(engine_.get(), &ctx,
           "INSERT INTO ew_t VALUES (1, 10), (2, 20), (3, 30), (4, 40)");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  auto ctx = database_->BeginReadOnlyContext();
  const auto json_rows =
      RunSql(engine_.get(), &ctx,
             "EXPLAIN (ANALYZE, FORMAT JSON) SELECT k, "
             "ROW_NUMBER() OVER (ORDER BY k) AS rn FROM ew_t QUALIFY rn <= 2");
  ASSERT_FALSE(json_rows.empty());
  const std::string json(json_rows[0][0].AsStringView());
  EXPECT_NE(json.find("\"resource_id\":"), std::string::npos) << json;
  EXPECT_NE(json.find("\"actual_rows\":2"), std::string::npos) << json;
  const size_t scan_pos = json.find("\"operator\":\"FullScan\"");
  ASSERT_NE(scan_pos, std::string::npos) << json;
  EXPECT_NE(json.find("\"actual_rows\":4", scan_pos), std::string::npos)
      << json;
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, ExplainPipelinePrintsRealPipelineOnPlainSelect) {
  auto ctx0 = database_->BeginContext();
  RunSql(engine_.get(), &ctx0, "CREATE TABLE ep_t (id INT64, v INT64)");
  RunSql(engine_.get(), &ctx0, "INSERT INTO ep_t VALUES (1, 10), (2, 20)");
  ASSERT_EQ(ctx0.PreCommit(), Status::kSuccess);

  auto ctx1 = database_->BeginReadOnlyContext();
  const auto rows = RunSql(engine_.get(), &ctx1,
                           "EXPLAIN PIPELINE SELECT id FROM ep_t WHERE v > 5");
  ASSERT_EQ(ctx1.PreCommit(), Status::kSuccess);

  std::string text;
  for (const Row& r : rows) {
    text += r[0].AsString();
    text += '\n';
  }
  EXPECT_EQ(text.find("not lowered to pipeline executor"), std::string::npos)
      << text;
  EXPECT_NE(text.find("Pipeline: stages="), std::string::npos) << text;
}

TEST_F(SqlEngineExtraTest, CteInSubqueryRewriteSoundnessGuards) {
  auto ctx0 = database_->BeginContext();
  RunSql(engine_.get(), &ctx0,
         "CREATE TABLE ci_t (id INT64, k INT64, s STRING COLLATE 'und:ci')");
  RunSql(engine_.get(), &ctx0,
         "INSERT INTO ci_t VALUES (1, 10, 'abc'), (2, 20, 'xyz')");
  RunSql(engine_.get(), &ctx0,
         "CREATE TABLE ci_s (id INT64, k INT64, s STRING)");
  RunSql(engine_.get(), &ctx0,
         "INSERT INTO ci_s VALUES (1, 10, 'ABC'), (1, 10, 'abc'), "
         "(1, 20, 'other')");
  ASSERT_EQ(ctx0.PreCommit(), Status::kSuccess);

  auto ctx1 = database_->BeginReadOnlyContext();
  const auto star_rows =
      RunSql(engine_.get(), &ctx1,
             "WITH c AS (SELECT k FROM ci_s) "
             "SELECT * FROM ci_t WHERE k IN (SELECT k FROM c) "
             "AND k IN (SELECT k FROM c) ORDER BY id");
  const auto self_corr =
      RunSql(engine_.get(), &ctx1,
             "WITH c AS (SELECT id, k FROM ci_s) "
             "SELECT ci_t.id FROM ci_t "
             "WHERE ci_t.k IN (SELECT c.k FROM c JOIN ci_t AS inner_t "
             "  ON c.id = inner_t.id AND inner_t.id = ci_t.id) "
             "AND ci_t.k IN (SELECT k FROM c) "
             "ORDER BY ci_t.id");
  const auto ci_rows =
      RunSql(engine_.get(), &ctx1,
             "WITH c AS (SELECT s FROM ci_s) "
             "SELECT id FROM ci_t WHERE s IN (SELECT s FROM c) "
             "AND s IN (SELECT s FROM c) ORDER BY id");
  const auto inner_with_rows =
      RunSql(engine_.get(), &ctx1,
             "WITH c AS (SELECT k FROM ci_s) "
             "SELECT d.id FROM ("
             "  WITH c AS (SELECT 20 AS k) "
             "  SELECT id FROM ci_t WHERE k IN (SELECT k FROM c)"
             ") d JOIN (SELECT DISTINCT k FROM c) o ON o.k = 10 "
             "ORDER BY d.id");
  ASSERT_EQ(ctx1.PreCommit(), Status::kSuccess);

  ASSERT_EQ(star_rows.size(), 2U);
  EXPECT_EQ(star_rows[0].values_.size(), 3U);
  ASSERT_EQ(self_corr.size(), 1U);
  EXPECT_EQ(self_corr[0][0], Value(int64_t{1}));
  ASSERT_EQ(ci_rows.size(), 1U);
  EXPECT_EQ(ci_rows[0][0], Value(int64_t{1}));
  ASSERT_EQ(inner_with_rows.size(), 1U);
  EXPECT_EQ(inner_with_rows[0][0], Value(int64_t{2}));
}

TEST_F(SqlEngineExtraTest, UnnestDistinctOverHiddenOrderAndLimit) {
  auto ctx0 = database_->BeginContext();
  RunSql(engine_.get(), &ctx0,
         "CREATE TABLE u_ci (id INT64, ci STRING COLLATE 'und:ci')");
  RunSql(engine_.get(), &ctx0,
         "INSERT INTO u_ci VALUES (1, 'a'), (2, 'A'), (3, 'b')");
  ASSERT_EQ(ctx0.PreCommit(), Status::kSuccess);

  auto ctx = database_->BeginReadOnlyContext();
  const auto rows =
      RunSql(engine_.get(), &ctx,
             "SELECT DISTINCT x + 1 FROM UNNEST([3, 1, 2, 1, 4]) AS x "
             "ORDER BY -x LIMIT 2 OFFSET 1");
  const auto zero_rows =
      RunSql(engine_.get(), &ctx,
             "SELECT DISTINCT x + 1 FROM UNNEST([3, 1, 2]) AS x "
             "ORDER BY -x LIMIT 0");
  const auto ci_ties =
      RunSql(engine_.get(), &ctx,
             "SELECT DISTINCT u_ci.id FROM u_ci, UNNEST([1, 1]) AS x "
             "ORDER BY u_ci.ci FETCH FIRST 1 ROWS WITH TIES");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0].values_.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{4}));
  EXPECT_EQ(rows[1][0], Value(int64_t{3}));
  EXPECT_TRUE(zero_rows.empty());
  ASSERT_EQ(ci_ties.size(), 2U);
  EXPECT_TRUE((ci_ties[0][0] == Value(int64_t{1}) &&
               ci_ties[1][0] == Value(int64_t{2})) ||
              (ci_ties[0][0] == Value(int64_t{2}) &&
               ci_ties[1][0] == Value(int64_t{1})));
}

TEST_F(SqlEngineExtraTest,
       DmlFreshnessTracksParameterizedAffectedRowsExplainAndReturning) {
  auto ctx0 = database_->BeginContext();
  RunSql(engine_.get(), &ctx0, "CREATE TABLE df_param (x INT64)");
  RunSql(engine_.get(), &ctx0, "CREATE TABLE df_single (x INT64)");
  RunSql(engine_.get(), &ctx0, "CREATE TABLE df_explain (x INT64)");
  RunSql(engine_.get(), &ctx0, "CREATE TABLE df_spoof (tag STRING, n INT64)");
  ASSERT_EQ(ctx0.PreCommit(), Status::kSuccess);

  auto ctx1 = database_->BeginContext();
  auto prep =
      engine_->PrepareParameterized(ctx1,
                                    "INSERT INTO df_param SELECT x + $1 "
                                    "FROM UNNEST(GENERATE_ARRAY(1, 260)) AS x",
                                    {Value(int64_t{0})});
  ASSERT_TRUE(prep.HasValue()) << prep.GetStatus();
  QueryResult param_qr(prep.MoveValue(), engine_->LastStatementType(),
                       engine_->ResultColumnNames());
  EXPECT_EQ(param_qr.AffectedRows(), 260);

  auto single_prep =
      engine_->Prepare(ctx1,
                       "INSERT INTO df_single SELECT x "
                       "FROM UNNEST(GENERATE_ARRAY(1, 260)) AS x");
  ASSERT_TRUE(single_prep.HasValue()) << single_prep.GetStatus();
  DataChunk first_batch;
  EXPECT_EQ(single_prep.Value()->NextBatch(&first_batch, 1), 1U);

  (void)RunSql(engine_.get(), &ctx1,
               "EXPLAIN ANALYZE INSERT INTO df_explain SELECT x "
               "FROM UNNEST(GENERATE_ARRAY(1, 260)) AS x");
  const auto spoof_rows = RunSql(
      engine_.get(), &ctx1,
      "INSERT INTO df_spoof VALUES ('Inserted Rows', 999) THEN RETURN tag, n");
  ASSERT_EQ(spoof_rows.size(), 1U);
  ASSERT_EQ(ctx1.PreCommit(), Status::kSuccess);

  EXPECT_TRUE(database_->TableNeedsAutoAnalyze("df_param"));
  EXPECT_TRUE(database_->TableNeedsAutoAnalyze("df_single"));
  EXPECT_TRUE(database_->TableNeedsAutoAnalyze("df_explain"));
  EXPECT_FALSE(database_->TableNeedsAutoAnalyze("df_spoof"));
}

TEST_F(SqlEngineExtraTest,
       SyncAutoAnalyzeRefreshesSeverelyStaleTableAndRespectsDisable) {
  {
    auto ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "CREATE TABLE saa_t (k INT64, v INT64)");
    RunSql(engine_.get(), &ctx,
           "INSERT INTO saa_t SELECT x, MOD(x, 10) FROM "
           "UNNEST(GENERATE_ARRAY(1, 300)) AS x");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  ASSERT_TRUE(database_->TableNeedsAutoAnalyze("saa_t"));

  database_->SetAutoAnalyzeEnabled(false);
  {
    auto ctx = database_->BeginContext();
    (void)RunSql(engine_.get(), &ctx, "SELECT COUNT(*) FROM saa_t");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  EXPECT_TRUE(database_->TableNeedsAutoAnalyze("saa_t"));

  database_->SetAutoAnalyzeEnabled(true);
  {
    auto ctx = database_->BeginContext();
    (void)RunSql(engine_.get(), &ctx, "EXPLAIN SELECT COUNT(*) FROM saa_t");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  EXPECT_TRUE(database_->TableNeedsAutoAnalyze("saa_t"));

  {
    auto ctx = database_->BeginContext();
    const auto rows = RunSql(engine_.get(), &ctx, "SELECT COUNT(*) FROM saa_t");
    ASSERT_EQ(rows, (std::vector<Row>{Row({Value(int64_t{300})})}));
    auto st = ctx.GetStats("saa_t");
    ASSERT_TRUE(st.HasValue()) << st.GetStatus();
    EXPECT_EQ(st.Value()->Rows(), 300U);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  EXPECT_FALSE(database_->TableNeedsAutoAnalyze("saa_t"));
}

TEST_F(SqlEngineExtraTest, SyncAutoAnalyzeClearsLayoutProofsForOlderSnapshot) {
  {
    auto ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx,
           "CREATE TABLE saa_ord (k INT64 NOT NULL PRIMARY KEY, v INT64)");
    RunSql(engine_.get(), &ctx, "INSERT INTO saa_ord VALUES (500, 0)");
    RunSql(engine_.get(), &ctx,
           "INSERT INTO saa_ord SELECT x, x FROM "
           "UNNEST(GENERATE_ARRAY(1, 299)) AS x");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  auto ro = database_->BeginReadOnlyContext();

  {
    auto del = database_->BeginContext();
    RunSql(engine_.get(), &del, "DELETE FROM saa_ord WHERE k = 500");
    ASSERT_EQ(del.PreCommit(), Status::kSuccess);
  }
  ASSERT_TRUE(database_->TableNeedsAutoAnalyze("saa_ord"));

  const auto rows =
      RunSql(engine_.get(), &ro, "SELECT k, v FROM saa_ord ORDER BY k");
  ASSERT_EQ(rows.size(), 300U);
  for (int64_t i = 0; i < 299; ++i) {
    EXPECT_EQ(rows[static_cast<size_t>(i)][0], Value(i + 1));
  }
  EXPECT_EQ(rows[299][0], Value(int64_t{500}));
  EXPECT_FALSE(database_->TableNeedsAutoAnalyze("saa_ord"));

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ro_stats,
                        ro.GetStats("saa_ord"));
  EXPECT_EQ(ro_stats->Rows(), 299U);
  EXPECT_EQ(ro_stats->LayoutGeneration(), 0U);
  EXPECT_FALSE(ro_stats->Column(0).IsNonDecreasing());
  EXPECT_FALSE(ro_stats->Column(0).NormsExactUpper());
  EXPECT_EQ(ro_stats->Column(0).SynopsisFlags(), 0U);

  const auto explain_rows =
      RunSql(engine_.get(), &ro, "EXPLAIN SELECT k, v FROM saa_ord ORDER BY k");
  std::string explain;
  for (const Row& r : explain_rows) {
    explain += r[0].AsStringView();
    explain += '\n';
  }
  EXPECT_NE(explain.find("Sort"), std::string::npos) << explain;
  ASSERT_EQ(ro.PreCommit(), Status::kSuccess);

  auto fresh = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, fresh_stats,
                        fresh.GetStats("saa_ord"));
  EXPECT_NE(fresh_stats->LayoutGeneration(), 0U);
  EXPECT_TRUE(fresh_stats->Column(0).IsNonDecreasing());
  ASSERT_EQ(fresh.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, SyncAutoAnalyzeDoesNotBlockSameTxnCreateIndex) {
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  {
    auto setup = database_->BeginContext();
    RunSql(engine_.get(), &setup, "CREATE TABLE saa_idx (k INT64, v INT64)");
    RunSql(engine_.get(), &setup,
           "INSERT INTO saa_idx SELECT x, MOD(x, 17) FROM "
           "UNNEST(GENERATE_ARRAY(1, 300)) AS x");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }
  ASSERT_TRUE(database_->TableNeedsAutoAnalyze("saa_idx"));

  auto ctx = database_->BeginContext();
  const auto rows = RunSql(engine_.get(), &ctx, "SELECT COUNT(*) FROM saa_idx");
  ASSERT_EQ(rows, (std::vector<Row>{Row({Value(int64_t{300})})}));
  EXPECT_FALSE(database_->TableNeedsAutoAnalyze("saa_idx"));
  EXPECT_TRUE(ctx.txn_.HasCommitsAfterSnapshot());
  EXPECT_FALSE(ctx.txn_.HasDataCommitsAfterSnapshot());

  EXPECT_EQ(database_->CreateIndex(
                ctx, "saa_idx",
                IndexSchema("idx_saa_v", {1}, {0}, IndexMode::kNonUnique)),
            Status::kSuccess);
  (void)RunSql(engine_.get(), &ctx, "ANALYZE saa_idx");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  auto stale = database_->BeginContext();
  {
    auto writer = database_->BeginContext();
    RunSql(engine_.get(), &writer, "INSERT INTO saa_idx VALUES (301, 1)");
    ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  }
  EXPECT_TRUE(stale.txn_.HasDataCommitsAfterSnapshot());
  EXPECT_EQ(database_
                ->CreateIndex(
                    stale, "saa_idx",
                    IndexSchema("idx_saa_k", {0}, {}, IndexMode::kNonUnique))
                .GetCode(),
            StatusCode::kConflicts);
  ASSERT_EQ(stale.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, BypassPlanCachePreventsProbeCachePollution) {
  auto ctx0 = database_->BeginContext();
  RunSql(engine_.get(), &ctx0, "CREATE TABLE bpc_t (id INT64, v INT64)");
  RunSql(engine_.get(), &ctx0, "INSERT INTO bpc_t VALUES (1, 10), (2, 20)");
  ASSERT_EQ(ctx0.PreCommit(), Status::kSuccess);

  PreparedPlanSessionCache session_cache;
  PreparedPlanSessionCache probe_cache;
  SqlEngine::ClearTemplateCacheForTest();
  const uint64_t fills_before = PlanCacheStats().fills.load();
  const uint64_t tmpl_fills_before = PlanCacheStats().template_fills.load();
  const uint64_t replays_before = PlanCacheStats().replays.load();

  auto ctx1 = database_->BeginReadOnlyContext();
  {
    ScopedPreparedPlanSession probe_scope(&probe_cache);
    engine_->SetBypassPlanCache(true);
    EXPECT_TRUE(engine_->BypassPlanCache());
    auto p = engine_->PrepareParameterized(
        ctx1, "SELECT v FROM bpc_t WHERE id = $1", {Value(int64_t{999})});
    ASSERT_TRUE(p.HasValue()) << p.GetStatus();
    auto q = engine_->Prepare(ctx1, "SELECT v FROM bpc_t WHERE id = 1");
    ASSERT_TRUE(q.HasValue()) << q.GetStatus();
    engine_->SetBypassPlanCache(false);
  }

  EXPECT_FALSE(engine_->BypassPlanCache());
  EXPECT_EQ(PlanCacheStats().fills.load(), fills_before);
  EXPECT_EQ(PlanCacheStats().template_fills.load(), tmpl_fills_before);
  EXPECT_EQ(SqlEngine::TemplateCacheCountForTest(), 0U);
  {
    ScopedPreparedPlanSession session_scope(&session_cache);
    auto r1 = engine_->PrepareParameterized(
        ctx1, "SELECT v FROM bpc_t WHERE id = $1", {Value(int64_t{1})});
    ASSERT_TRUE(r1.HasValue()) << r1.GetStatus();
    EXPECT_EQ(PlanCacheStats().replays.load(), replays_before);
    auto r2 = engine_->PrepareParameterized(
        ctx1, "SELECT v FROM bpc_t WHERE id = $1", {Value(int64_t{2})});
    ASSERT_TRUE(r2.HasValue()) << r2.GetStatus();
    EXPECT_GT(PlanCacheStats().replays.load(), replays_before);
  }
  ASSERT_EQ(ctx1.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, RightSemiAndRightAntiBuildSmallLeftOverLargeRight) {
  auto ctx0 = database_->BeginContext();
  RunSql(engine_.get(), &ctx0, "CREATE TABLE rs_small (id INT64, tag INT64)");
  RunSql(engine_.get(), &ctx0, "CREATE TABLE rs_big (id INT64, v INT64)");
  RunSql(engine_.get(), &ctx0,
         "INSERT INTO rs_small VALUES (1, 10), (2, 20), (2, 21), (500, 50), "
         "(NULL, 99)");
  std::string ins = "INSERT INTO rs_big VALUES ";
  for (int i = 1; i <= 400; ++i) {
    if (i > 1) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string(i * 10) + ")";
  }
  RunSql(engine_.get(), &ctx0, ins);
  ASSERT_EQ(ctx0.PreCommit(), Status::kSuccess);

  auto ctx_a = database_->BeginContext();
  RunSql(engine_.get(), &ctx_a, "ANALYZE rs_small");
  RunSql(engine_.get(), &ctx_a, "ANALYZE rs_big");
  ASSERT_EQ(ctx_a.PreCommit(), Status::kSuccess);

  auto ctx1 = database_->BeginReadOnlyContext();
  const auto semi_rows =
      RunSql(engine_.get(), &ctx1,
             "SELECT id, tag FROM rs_small s "
             "WHERE EXISTS (SELECT 1 FROM rs_big b WHERE b.id = s.id) "
             "ORDER BY id, tag");
  const auto anti_rows =
      RunSql(engine_.get(), &ctx1,
             "SELECT id, tag FROM rs_small s "
             "WHERE NOT EXISTS (SELECT 1 FROM rs_big b WHERE b.id = s.id) "
             "ORDER BY tag");
  ASSERT_EQ(ctx1.PreCommit(), Status::kSuccess);

  ASSERT_EQ(semi_rows.size(), 3U);
  EXPECT_EQ(semi_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(semi_rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(semi_rows[1][1], Value(int64_t{20}));
  EXPECT_EQ(semi_rows[2][0], Value(int64_t{2}));
  EXPECT_EQ(semi_rows[2][1], Value(int64_t{21}));

  ASSERT_EQ(anti_rows.size(), 2U);
  EXPECT_EQ(anti_rows[0][0], Value(int64_t{500}));
  EXPECT_TRUE(anti_rows[1][0].IsNull());
  EXPECT_EQ(anti_rows[1][1], Value(int64_t{99}));
}

TEST_F(SqlEngineExtraTest, RecursiveCteInfersAnchorSchemaAndNullablePromotion) {
  auto ctx = database_->BeginContext();
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE rec_seed (id INT64 PRIMARY KEY, tag STRING NOT NULL)");
  RunSql(engine_.get(), &ctx,
         "INSERT INTO rec_seed VALUES (1, 'root'), (2, 'leaf')");

  // Real anchor types replace kNull while stripping PK/NOT NULL so recursive
  // terms may emit NULLs and duplicates without violating schema metadata.
  const std::string rec_sql =
      "WITH RECURSIVE r AS ("
      "  SELECT id, tag FROM rec_seed "
      "  UNION ALL "
      "  SELECT id + 10, CAST(NULL AS STRING) FROM r WHERE id < 10"
      ") SELECT id, tag FROM r ORDER BY id";
  StatusOr<Executor> explain = engine_->Prepare(ctx, "EXPLAIN " + rec_sql);
  ASSERT_TRUE(explain.HasValue()) << engine_->LastError();
  std::string plan_text;
  Row exp_row;
  while (explain.Value()->Next(&exp_row, nullptr)) {
    plan_text += exp_row[0].AsString() + "\n";
  }
  const std::vector<Row> rows = RunSql(engine_.get(), &ctx, rec_sql);

  EXPECT_NE(plan_text.find("project_i64="), std::string::npos) << plan_text;
  EXPECT_NE(plan_text.find("project_string="), std::string::npos) << plan_text;
  EXPECT_EQ(plan_text.find("NULL"), std::string::npos) << plan_text;
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value("root")}));
  EXPECT_EQ(rows[1], Row({Value(int64_t{2}), Value("leaf")}));
  EXPECT_EQ(rows[2][0], Value(int64_t{11}));
  EXPECT_TRUE(rows[2][1].IsNull());
  EXPECT_EQ(rows[3][0], Value(int64_t{12}));
  EXPECT_TRUE(rows[3][1].IsNull());

  // kNull anchor column widens from the recursive term's concrete type.
  const std::string widen_sql =
      "WITH RECURSIVE w AS ("
      "  SELECT NULL AS x, 0 AS n "
      "  UNION ALL "
      "  SELECT n + 1, n + 1 FROM w WHERE n < 2"
      ") SELECT x, n FROM w ORDER BY n";
  StatusOr<Executor> widen_explain =
      engine_->Prepare(ctx, "EXPLAIN " + widen_sql);
  ASSERT_TRUE(widen_explain.HasValue()) << engine_->LastError();
  std::string widen_plan;
  while (widen_explain.Value()->Next(&exp_row, nullptr)) {
    widen_plan += exp_row[0].AsString() + "\n";
  }
  const std::vector<Row> widen_rows = RunSql(engine_.get(), &ctx, widen_sql);

  EXPECT_EQ(widen_plan.find("w.x:NULL"), std::string::npos) << widen_plan;
  const size_t step_pos = widen_plan.find("op=delta");
  ASSERT_NE(step_pos, std::string::npos) << widen_plan;
  const size_t first_i64 = widen_plan.find("project_i64=", step_pos);
  ASSERT_NE(first_i64, std::string::npos) << widen_plan;
  EXPECT_NE(widen_plan.find("project_i64=", first_i64 + 1), std::string::npos)
      << widen_plan;
  ASSERT_EQ(widen_rows.size(), 3U);
  EXPECT_TRUE(widen_rows[0][0].IsNull());
  EXPECT_EQ(widen_rows[1], Row({Value(int64_t{1}), Value(int64_t{1})}));
  EXPECT_EQ(widen_rows[2], Row({Value(int64_t{2}), Value(int64_t{2})}));

  // WITH DEPTH column stays INT64 NOT NULL.
  const std::string depth_sql =
      "WITH RECURSIVE d AS ("
      "  SELECT 0 AS n UNION ALL SELECT n + 1 FROM d WHERE n < 1"
      ") WITH DEPTH BETWEEN 0 AND 1 SELECT n, depth FROM d ORDER BY depth";
  const std::vector<Row> depth_rows = RunSql(engine_.get(), &ctx, depth_sql);
  ASSERT_EQ(depth_rows.size(), 2U);
  EXPECT_EQ(depth_rows[0], Row({Value(int64_t{0}), Value(int64_t{0})}));
  EXPECT_EQ(depth_rows[1], Row({Value(int64_t{1}), Value(int64_t{1})}));
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       DecideCteMaterializationUsesRealProfileAndLeafGuard) {
  auto ctx = database_->BeginContext();
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE cm_t (k INT64 PRIMARY KEY, g INT64, v INT64)");
  std::string ins = "INSERT INTO cm_t VALUES ";
  for (int i = 1; i <= 100; ++i) {
    if (i > 1) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string(i % 5) + ", " +
           std::to_string(i * 10) + ")";
  }
  RunSql(engine_.get(), &ctx, ins);
  RunSql(engine_.get(), &ctx, "ANALYZE cm_t");

  auto explain_of = [&](const std::string& sql) {
    StatusOr<Executor> exp = engine_->Prepare(ctx, "EXPLAIN " + sql);
    EXPECT_TRUE(exp.HasValue()) << engine_->LastError() << " for " << sql;
    std::string out;
    if (exp.HasValue()) {
      Row r;
      while (exp.Value()->Next(&r, nullptr)) {
        out += r[0].AsString() + "\n";
      }
    }
    return out;
  };

  // 1. Selective 2-ref unfiltered CTE inlines because pushdown beats
  // write+read.
  const std::string inline_sql =
      "WITH c AS (SELECT k, g, v FROM cm_t) "
      "SELECT c1.k, c2.v FROM c c1 JOIN c c2 ON c1.g = c2.g "
      "WHERE c1.k = 1 AND c2.k = 6";
  const std::string inline_plan = explain_of(inline_sql);
  const std::vector<Row> inline_rows = RunSql(engine_.get(), &ctx, inline_sql);
  EXPECT_EQ(inline_plan.find("SharedCteScan"), std::string::npos)
      << inline_plan;
  ASSERT_EQ(inline_rows.size(), 1U);
  EXPECT_EQ(inline_rows[0], Row({Value(int64_t{1}), Value(int64_t{60})}));

  // 2. Unselective 2-ref grouped CTE materializes because compute > write+read.
  const std::string mat_sql =
      "WITH c AS (SELECT g, SUM(v) AS sv FROM cm_t GROUP BY g) "
      "SELECT c1.g, c2.sv FROM c c1 JOIN c c2 ON c1.g = c2.g ORDER BY c1.g";
  const std::string mat_plan = explain_of(mat_sql);
  const std::vector<Row> mat_rows = RunSql(engine_.get(), &ctx, mat_sql);
  EXPECT_NE(mat_plan.find("SharedCteScan"), std::string::npos) << mat_plan;
  ASSERT_EQ(mat_rows.size(), 5U);

  // 3. Volatile 2-ref CTE always materializes so both refs see the same RAND().
  const std::string vol_sql =
      "WITH c AS (SELECT k, RAND() AS r FROM cm_t WHERE k <= 3) "
      "SELECT COUNT(*) FROM c c1 JOIN c c2 ON c1.k = c2.k WHERE c1.r = c2.r";
  const std::string vol_plan = explain_of(vol_sql);
  const std::vector<Row> vol_rows = RunSql(engine_.get(), &ctx, vol_sql);
  EXPECT_NE(vol_plan.find("SharedCteScan"), std::string::npos) << vol_plan;
  ASSERT_EQ(vol_rows.size(), 1U);
  EXPECT_EQ(vol_rows[0], Row({Value(int64_t{3})}));

  // 4. No hardcoded 63-leaf cap: a 16-table CTE referenced 4 times (64 leaves
  // > 63) still considers cte_inline_consumer in the single Memo; when all 4
  // consumers share the identical PK filter k = 1, Orca pushes k = 1 into the
  // 16 base scans and shares the single 1-row producer instead of running 64
  // index scans. A 4-table CTE referenced 16 times still returns the exact row.
  std::string wide_sql = "WITH c AS (SELECT t1.k AS k, t1.v AS v FROM cm_t t1";
  for (int i = 2; i <= 16; ++i) {
    wide_sql += " JOIN cm_t t" + std::to_string(i) + " ON t1.k = t" +
                std::to_string(i) + ".k";
  }
  wide_sql +=
      ") SELECT c1.k FROM c c1 JOIN c c2 ON c1.k = c2.k "
      "JOIN c c3 ON c1.k = c3.k JOIN c c4 ON c1.k = c4.k "
      "WHERE c1.k = 1 AND c2.k = 1 AND c3.k = 1 AND c4.k = 1";
  const std::string wide_plan = explain_of(wide_sql);
  const std::vector<Row> wide_rows = RunSql(engine_.get(), &ctx, wide_sql);
  EXPECT_NE(wide_plan.find("cte_inline_consumer"), std::string::npos)
      << wide_plan;
  EXPECT_NE(wide_plan.find("IndexOnlyScan est_rows=1"), std::string::npos)
      << wide_plan;
  // Stage 1b OptimizeCteAnchorNode Step 4 pushes the shared identical predicate
  // `k = 1` into `c` and clears all 4 consumer scan_filters up front, so no
  // redundant consumer Selection/op=filter survives for LambIR R3 to rewrite.
  EXPECT_NE(wide_plan.find("rbo:simplify_setops_unnest_cte"), std::string::npos)
      << wide_plan;
  EXPECT_EQ(wide_plan.find("op=filter"), std::string::npos) << wide_plan;
  EXPECT_EQ(wide_plan.find("Selection"), std::string::npos) << wide_plan;
  ASSERT_EQ(wide_rows.size(), 1U);
  EXPECT_EQ(wide_rows[0], Row({Value(int64_t{1})}));

  std::string guard_sql =
      "WITH c AS ("
      "  SELECT a.k AS k, a.v AS v FROM cm_t a "
      "  JOIN cm_t b ON a.k = b.k "
      "  JOIN cm_t d ON a.k = d.k "
      "  JOIN cm_t e ON a.k = e.k"
      ") SELECT c1.k FROM c c1";
  for (int i = 2; i <= 16; ++i) {
    guard_sql += " JOIN c c" + std::to_string(i) + " ON c1.k = c" +
                 std::to_string(i) + ".k";
  }
  guard_sql += " WHERE c1.k = 1";
  for (int i = 2; i <= 16; ++i) {
    guard_sql += " AND c" + std::to_string(i) + ".k = 1";
  }
  const std::vector<Row> guard_rows = RunSql(engine_.get(), &ctx, guard_sql);
  ASSERT_EQ(guard_rows.size(), 1U);
  EXPECT_EQ(guard_rows[0], Row({Value(int64_t{1})}));

  // 5. Mixed WITH: volatile CTE stays materialized; non-volatile s shares a
  // single 1-row IndexScan when both refs have identical filter k = 1, and
  // inlines when the two refs have distinct PK filters (k = 1 vs k = 6).
  auto count_shared_scans = [](const std::string& plan) {
    size_t count = 0;
    for (size_t pos = plan.find("SharedCteScan"); pos != std::string::npos;
         pos = plan.find("SharedCteScan", pos + 1)) {
      ++count;
    }
    return count;
  };
  const std::string mixed_sql =
      "WITH m AS (SELECT k, RAND() AS r FROM cm_t WHERE k <= 2), "
      "     s AS (SELECT k, v FROM cm_t) "
      "SELECT s1.k, s2.v FROM m m1 JOIN m m2 ON m1.k = m2.k "
      "JOIN s s1 ON s1.k = m1.k JOIN s s2 ON s2.k = m1.k "
      "WHERE m1.r = m2.r AND s1.k = 1 AND s2.k = 1";
  const std::string mixed_plan = explain_of(mixed_sql);
  const std::vector<Row> mixed_rows = RunSql(engine_.get(), &ctx, mixed_sql);
  EXPECT_EQ(count_shared_scans(mixed_plan), 4U) << mixed_plan;
  EXPECT_NE(mixed_plan.find("IndexScan est_rows=1"), std::string::npos)
      << mixed_plan;
  EXPECT_NE(mixed_plan.find("filter_redundant"), std::string::npos)
      << mixed_plan;
  ASSERT_EQ(mixed_rows.size(), 1U);
  EXPECT_EQ(mixed_rows[0], Row({Value(int64_t{1}), Value(int64_t{10})}));

  const std::string mixed_distinct_sql =
      "WITH m AS (SELECT k, RAND() AS r FROM cm_t WHERE k <= 2), "
      "     s AS (SELECT k, v FROM cm_t) "
      "SELECT m1.k, s1.k, s2.v FROM m m1 JOIN m m2 ON m1.k = m2.k "
      "CROSS JOIN s s1 CROSS JOIN s s2 "
      "WHERE m1.r = m2.r AND m1.k = 1 AND s1.k = 1 AND s2.k = 6";
  const std::string mixed_distinct_plan = explain_of(mixed_distinct_sql);
  const std::vector<Row> mixed_distinct_rows =
      RunSql(engine_.get(), &ctx, mixed_distinct_sql);
  EXPECT_EQ(count_shared_scans(mixed_distinct_plan), 2U) << mixed_distinct_plan;
  ASSERT_EQ(mixed_distinct_rows.size(), 1U);
  EXPECT_EQ(mixed_distinct_rows[0],
            Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{60})}));

  // 6. Nested WITH counts toward the 63-leaf guard (4-table CTE x 16 = 64).
  std::string nested_guard_sql =
      "WITH big AS ("
      "  SELECT a.k AS k, a.v AS v FROM cm_t a "
      "  JOIN cm_t b ON a.k = b.k "
      "  JOIN cm_t d ON a.k = d.k "
      "  JOIN cm_t e ON a.k = e.k"
      ") SELECT sub.k FROM ("
      "  WITH x AS ("
      "    SELECT b1.k AS k FROM big b1";
  for (int i = 2; i <= 16; ++i) {
    nested_guard_sql += " JOIN big b" + std::to_string(i) + " ON b1.k = b" +
                        std::to_string(i) + ".k";
  }
  nested_guard_sql += " WHERE b1.k = 1";
  for (int i = 2; i <= 16; ++i) {
    nested_guard_sql += " AND b" + std::to_string(i) + ".k = 1";
  }
  nested_guard_sql += "  ) SELECT k FROM x) sub";
  const std::string nested_guard_plan = explain_of(nested_guard_sql);
  const std::vector<Row> nested_guard_rows =
      RunSql(engine_.get(), &ctx, nested_guard_sql);
  EXPECT_NE(nested_guard_plan.find("SharedCteScan"), std::string::npos)
      << nested_guard_plan;
  ASSERT_EQ(nested_guard_rows.size(), 1U);
  EXPECT_EQ(nested_guard_rows[0], Row({Value(int64_t{1})}));

  // 7. LEFT JOIN null-padded IS NULL predicate does not credit fake base-table
  // selectivity to inline a CTE keeping ~99% of rows.
  RunSql(engine_.get(), &ctx, "CREATE TABLE cm_r (k INT64, v INT64 NOT NULL)");
  RunSql(engine_.get(), &ctx, "INSERT INTO cm_r VALUES (1, 999)");
  RunSql(engine_.get(), &ctx, "ANALYZE cm_r");
  const std::string lj_sel_sql =
      "WITH c AS ("
      "  SELECT cm_t.k AS ak, cm_r.v AS bv "
      "  FROM cm_t LEFT JOIN cm_r ON cm_t.k = cm_r.k"
      ") SELECT COUNT(*) FROM c c1 JOIN c c2 ON c1.ak = c2.ak "
      "WHERE c1.bv IS NULL AND c2.bv IS NULL";
  const std::string lj_sel_plan = explain_of(lj_sel_sql);
  const std::vector<Row> lj_sel_rows = RunSql(engine_.get(), &ctx, lj_sel_sql);
  EXPECT_NE(lj_sel_plan.find("SharedCteScan"), std::string::npos)
      << lj_sel_plan;
  ASSERT_EQ(lj_sel_rows.size(), 1U);
  EXPECT_EQ(lj_sel_rows[0], Row({Value(int64_t{99})}));
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       TableStatsEpochSelectivelyInvalidatesPlanCacheAndCeFeedback) {
  PreparedPlanCache::Instance().Clear();
  thread_compiled_plans.clear();
  struct Cleanup {
    ~Cleanup() {
      PreparedPlanCache::Instance().Clear();
      thread_compiled_plans.clear();
    }
  } cleanup;

  TransactionContext setup = database_->BeginContext();
  RunSql(engine_.get(), &setup, "CREATE TABLE se_a (k INT64, v INT64)");
  RunSql(engine_.get(), &setup, "CREATE TABLE se_b (k INT64, v INT64)");
  RunSql(engine_.get(), &setup, "INSERT INTO se_a VALUES (1, 10), (2, 20)");
  RunSql(engine_.get(), &setup, "INSERT INTO se_b VALUES (1, 100), (2, 200)");
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

  TransactionContext ctx = database_->BeginContext();
  const std::string sql_a = "SELECT v FROM se_a WHERE k = 1";
  const std::string sql_b = "SELECT v FROM se_b WHERE k = 1";
  EXPECT_EQ(RunSql(engine_.get(), &ctx, sql_a),
            std::vector<Row>({Row({Value(int64_t{10})})}));
  EXPECT_EQ(RunSql(engine_.get(), &ctx, sql_b),
            std::vector<Row>({Row({Value(int64_t{100})})}));
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  // Confirm CeFeedbackCache holds entries for both tables (Size == 2).
  EXPECT_EQ(engine_->CeFeedback().Size(), 2U);

  // 1. ANALYZE on unrelated table se_b preserves se_a's cached plan AND
  // CeFeedback, while invalidating se_b on commit.
  const uint64_t epoch_a_before = database_->TableStatsEpoch("se_a");
  const uint64_t epoch_b_before = database_->TableStatsEpoch("se_b");
  const uint64_t schema_before = database_->SchemaEpoch();
  TransactionContext an_b = database_->BeginContext();
  RunSql(engine_.get(), &an_b, "ANALYZE se_b");
  EXPECT_TRUE(an_b.HasUncommittedStatsUpdate());
  EXPECT_EQ(engine_->CeFeedback().Size(), 1U);  // se_a preserved, se_b dropped
  // Uncommitted ANALYZE must bypass shared PlanCache fill and CeFeedback.
  const uint64_t fills_before_uncomm = PlanCacheStats().fills.load();
  EXPECT_EQ(RunSql(engine_.get(), &an_b, sql_b),
            std::vector<Row>({Row({Value(int64_t{100})})}));
  EXPECT_EQ(PlanCacheStats().fills.load(), fills_before_uncomm);
  EXPECT_EQ(engine_->CeFeedback().Size(), 1U);
  ASSERT_EQ(an_b.PreCommit(), Status::kSuccess);
  EXPECT_EQ(database_->SchemaEpoch(), schema_before);
  EXPECT_EQ(database_->TableStatsEpoch("se_a"), epoch_a_before);
  EXPECT_EQ(database_->TableStatsEpoch("se_b"), epoch_b_before + 1);

  TransactionContext read_ctx = database_->BeginContext();
  const uint64_t hits_before = PlanCacheStats().hits.load();
  const uint64_t inv_before = PlanCacheStats().epoch_invalidations.load();
  EXPECT_EQ(RunSql(engine_.get(), &read_ctx, sql_a),
            std::vector<Row>({Row({Value(int64_t{10})})}));
  EXPECT_EQ(PlanCacheStats().hits.load(), hits_before + 1);
  EXPECT_EQ(PlanCacheStats().epoch_invalidations.load(), inv_before);
  EXPECT_EQ(engine_->CeFeedback().Size(), 1U);  // se_a preserved, se_b dropped

  EXPECT_EQ(RunSql(engine_.get(), &read_ctx, sql_b),
            std::vector<Row>({Row({Value(int64_t{100})})}));
  EXPECT_GT(PlanCacheStats().epoch_invalidations.load(), inv_before);
  ASSERT_EQ(read_ctx.PreCommit(), Status::kSuccess);

  // 2. Rolled-back ANALYZE on se_a must NOT advance TableStatsEpoch or
  // invalidate se_a's cached plan.
  TransactionContext rb_a = database_->BeginContext();
  RunSql(engine_.get(), &rb_a, "ANALYZE se_a");
  ASSERT_EQ(rb_a.Abort(), Status::kSuccess);
  EXPECT_EQ(database_->TableStatsEpoch("se_a"), epoch_a_before);
  TransactionContext after_rb = database_->BeginContext();
  const uint64_t hits_rb = PlanCacheStats().hits.load();
  const uint64_t inv_rb = PlanCacheStats().epoch_invalidations.load();
  EXPECT_EQ(RunSql(engine_.get(), &after_rb, sql_a),
            std::vector<Row>({Row({Value(int64_t{10})})}));
  EXPECT_EQ(PlanCacheStats().hits.load(), hits_rb + 1);
  EXPECT_EQ(PlanCacheStats().epoch_invalidations.load(), inv_rb);
  ASSERT_EQ(after_rb.PreCommit(), Status::kSuccess);

  // 3. DropTable + recreate + ANALYZE invalidates via SchemaEpoch (no ABA).
  TransactionContext ddl = database_->BeginContext();
  RunSql(engine_.get(), &ddl, "DROP TABLE se_a");
  RunSql(engine_.get(), &ddl, "CREATE TABLE se_a (k INT64, v INT64)");
  RunSql(engine_.get(), &ddl, "INSERT INTO se_a VALUES (1, 999)");
  ASSERT_EQ(ddl.PreCommit(), Status::kSuccess);
  EXPECT_GT(database_->SchemaEpoch(), schema_before);
  EXPECT_EQ(database_->TableStatsEpoch("se_a"), 0U);
  TransactionContext after_ddl = database_->BeginContext();
  EXPECT_EQ(RunSql(engine_.get(), &after_ddl, sql_a),
            std::vector<Row>({Row({Value(int64_t{999})})}));
  EXPECT_GT(PlanCacheStats().epoch_invalidations.load(), inv_rb);
  ASSERT_EQ(after_ddl.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       PspBucketsSkewedParamsAndHandlesNonFiniteOrUnmeasured) {
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();
  struct Cleanup {
    ~Cleanup() {
      PreparedPlanCache::Instance().Clear();
      CurrentCompiledPlans().clear();
      CurrentPspTemplates().Clear();
    }
  } cleanup;

  TransactionContext setup = database_->BeginContext();
  RunSql(engine_.get(), &setup,
         "CREATE TABLE psp_t (id INT64 PRIMARY KEY, skew INT64, d FLOAT64)");
  std::string ins = "INSERT INTO psp_t VALUES ";
  for (int i = 0; i < 200; ++i) {
    if (i > 0) ins += ", ";
    // skew=1 appears 1 time (0.5% -> bucket 1); skew=2 appears 199 times
    // (99.5% -> bucket 3).
    const int sv = (i == 0) ? 1 : 2;
    ins += "(" + std::to_string(i) + ", " + std::to_string(sv) + ", " +
           std::to_string(static_cast<double>(i)) + ")";
  }
  RunSql(engine_.get(), &setup, ins);
  RunSql(engine_.get(), &setup, "ANALYZE psp_t");
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

  TransactionContext ctx = database_->BeginContext();
  // Selective binding fills bucket 1 (0.5% < 1%).
  const std::string q_sel = "SELECT id FROM psp_t WHERE skew = 1";
  const std::string q_broad = "SELECT id FROM psp_t WHERE skew = 2";
  const uint64_t fills0 = PlanCacheStats().fills.load();
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_sel).size(), 1U);
  EXPECT_EQ(PlanCacheStats().fills.load(), fills0 + 1);
  // Broad binding computes bucket 3 (99.5% >= 10%) -> misses and fills its own
  // independent variant instead of anchoring to skew=1's plan!
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_broad).size(), 199U);
  EXPECT_EQ(PlanCacheStats().fills.load(), fills0 + 2);
  // Repeating both replays independently without overwriting either bucket.
  const uint64_t replays0 = PlanCacheStats().replays.load();
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_sel).size(), 1U);
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_broad).size(), 199U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays0 + 2);
  EXPECT_EQ(CurrentPspTemplates().Size(), 1U);

  // Unmeasured table disables PSP (no PspTemplateMeta entry created).
  TransactionContext unm = database_->BeginContext();
  RunSql(engine_.get(), &unm, "CREATE TABLE psp_u (k INT64, v INT64)");
  RunSql(engine_.get(), &unm, "INSERT INTO psp_u VALUES (1, 10), (2, 20)");
  ASSERT_EQ(unm.PreCommit(), Status::kSuccess);
  TransactionContext unm_read = database_->BeginContext();
  EXPECT_EQ(RunSql(engine_.get(), &unm_read, "SELECT v FROM psp_u WHERE k = 1"),
            std::vector<Row>({Row({Value(int64_t{10})})}));
  EXPECT_EQ(CurrentPspTemplates().Size(), 1U);
  ASSERT_EQ(unm_read.Abort(), Status::kSuccess);

  // Non-finite DOUBLE binding bypasses PSP safely.
  const std::string q_nan = "SELECT id FROM psp_t WHERE d = 1.0";
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_nan).size(), 1U);
  const uint64_t replays_before_nan = PlanCacheStats().replays.load();
  auto nan_exec = engine_->PrepareParameterized(
      ctx, "SELECT id FROM psp_t WHERE d = $1",
      {Value(std::numeric_limits<double>::quiet_NaN())});
  ASSERT_TRUE(nan_exec.HasValue()) << engine_->LastError();
  Row nan_row;
  EXPECT_FALSE(nan_exec.Value()->Next(&nan_row, nullptr));
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_before_nan);

  // Proven out-of-range (0 rows with real MCV/histogram/range) gets bucket 0.
  const std::string q_miss = "SELECT id FROM psp_t WHERE skew = 999";
  EXPECT_TRUE(RunSql(engine_.get(), &ctx, q_miss).empty());
  EXPECT_EQ(PlanCacheStats().fills.load(), fills0 + 3);
  EXPECT_EQ(CurrentPspTemplates().Size(), 1U);
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       VectorSearchComposesWithCteSubqueryJoinGroupByDistinctAndSetOps) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE vs_comp (id INT64, tag STRING, v VECTOR(2))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO vs_comp VALUES "
         "(1, 'a', CAST('[1,0]' AS VECTOR(2))), "
         "(2, 'a', CAST('[0.8,0.6]' AS VECTOR(2))), "
         "(3, 'b', CAST('[0,1]' AS VECTOR(2))), "
         "(4, 'b', CAST('[-1,0]' AS VECTOR(2)))");
  RunSql(engine_.get(), context_.get(),
         "CREATE VECTOR INDEX vs_comp_idx ON vs_comp (v)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE vs_meta (id INT64, label STRING)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO vs_meta VALUES (1, 'm1'), (2, 'm2'), (3, 'm3')");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginReadOnlyContext();
  const auto ids_of = [](const std::vector<Row>& rows) {
    std::vector<int64_t> ids;
    ids.reserve(rows.size());
    for (const Row& row : rows) {
      ids.push_back(row[0].value.int_value);
    }
    return ids;
  };

  // CTE over VECTOR_SEARCH.
  EXPECT_EQ(
      ids_of(RunSql(
          engine_.get(), &ro,
          "WITH hits AS ("
          "  SELECT id, distance FROM VECTOR_SEARCH("
          "    TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 2)"
          ") SELECT id FROM hits ORDER BY id")),
      (std::vector<int64_t>{1, 2}));

  // FROM subquery and LIMIT 0 inside subquery.
  EXPECT_EQ(
      ids_of(RunSql(
          engine_.get(), &ro,
          "SELECT id FROM ("
          "  SELECT id, distance FROM VECTOR_SEARCH("
          "    TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 3)"
          ") AS sub WHERE distance >= 0 ORDER BY id")),
      (std::vector<int64_t>{1, 2, 3}));
  EXPECT_TRUE(
      RunSql(engine_.get(), &ro,
             "SELECT id FROM ("
             "  SELECT id FROM VECTOR_SEARCH("
             "    TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 3) "
             "  LIMIT 0) AS empty_sub")
          .empty());

  // WHERE IN subquery referencing VECTOR_SEARCH, and plain subquery inside
  // outer VECTOR_SEARCH WHERE clause.
  EXPECT_EQ(
      ids_of(RunSql(
          engine_.get(), &ro,
          "SELECT id FROM vs_meta WHERE id IN ("
          "  SELECT id FROM VECTOR_SEARCH("
          "    TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 2)"
          ") ORDER BY id")),
      (std::vector<int64_t>{1, 2}));
  EXPECT_EQ(ids_of(RunSql(
                engine_.get(), &ro,
                "SELECT id FROM VECTOR_SEARCH("
                "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 3) "
                "WHERE id IN (SELECT id FROM vs_meta WHERE id = 2)")),
            (std::vector<int64_t>{2}));

  // INNER JOIN and LEFT JOIN preserving unmatched VECTOR_SEARCH rows.
  const auto inner_rows = RunSql(
      engine_.get(), &ro,
      "SELECT v.id, m.label FROM VECTOR_SEARCH("
      "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 4) AS v "
      "INNER JOIN vs_meta AS m ON v.id = m.id ORDER BY v.id");
  ASSERT_EQ(inner_rows.size(), 3U);
  EXPECT_EQ(ids_of(inner_rows), (std::vector<int64_t>{1, 2, 3}));
  EXPECT_EQ(inner_rows[2][1], Value(std::string("m3")));

  const auto left_rows = RunSql(
      engine_.get(), &ro,
      "SELECT v.id, m.label FROM VECTOR_SEARCH("
      "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 4) AS v "
      "LEFT JOIN vs_meta AS m ON v.id = m.id ORDER BY v.id");
  ASSERT_EQ(left_rows.size(), 4U);
  EXPECT_EQ(ids_of(left_rows), (std::vector<int64_t>{1, 2, 3, 4}));
  EXPECT_TRUE(left_rows[3][1].IsNull());

  // Self-join of two VECTOR_SEARCH calls with distinct query vectors/aliases.
  EXPECT_EQ(ids_of(RunSql(
                engine_.get(), &ro,
                "SELECT a.id FROM VECTOR_SEARCH("
                "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 2) "
                "  AS a "
                "INNER JOIN VECTOR_SEARCH("
                "  TABLE vs_comp, 'v', CAST('[0.1,1]' AS VECTOR(2)), "
                "  top_k => 2) AS b ON a.id = b.id ORDER BY a.id")),
            (std::vector<int64_t>{2}));

  // GROUP BY + aggregate and DISTINCT over VECTOR_SEARCH.
  const auto grouped =
      RunSql(engine_.get(), &ro,
             "SELECT tag, COUNT(*) AS c FROM VECTOR_SEARCH("
             "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 3) "
             "GROUP BY tag ORDER BY tag");
  ASSERT_EQ(grouped.size(), 2U);
  EXPECT_EQ(grouped[0][0], Value(std::string("a")));
  EXPECT_EQ(grouped[0][1], Value(int64_t{2}));
  EXPECT_EQ(grouped[1][0], Value(std::string("b")));
  EXPECT_EQ(grouped[1][1], Value(int64_t{1}));

  const auto distinct_tags =
      RunSql(engine_.get(), &ro,
             "SELECT DISTINCT tag FROM VECTOR_SEARCH("
             "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 3) "
             "ORDER BY tag");
  ASSERT_EQ(distinct_tags.size(), 2U);
  EXPECT_EQ(distinct_tags[0][0], Value(std::string("a")));
  EXPECT_EQ(distinct_tags[1][0], Value(std::string("b")));

  // Set operations: UNION ALL and INTERSECT DISTINCT.
  auto union_ids = ids_of(
      RunSql(engine_.get(), &ro,
             "SELECT id FROM VECTOR_SEARCH("
             "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 2) "
             "UNION ALL "
             "SELECT id FROM VECTOR_SEARCH("
             "  TABLE vs_comp, 'v', CAST('[-1,0]' AS VECTOR(2)), top_k => 1)"));
  std::sort(union_ids.begin(), union_ids.end());
  EXPECT_EQ(union_ids, (std::vector<int64_t>{1, 2, 4}));

  EXPECT_EQ(ids_of(RunSql(
                engine_.get(), &ro,
                "SELECT id FROM VECTOR_SEARCH("
                "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 2) "
                "INTERSECT DISTINCT "
                "SELECT id FROM vs_meta WHERE id >= 2")),
            (std::vector<int64_t>{2}));

  // Nested VECTOR_SEARCH inside WHERE IN of an outer VECTOR_SEARCH.
  EXPECT_EQ(ids_of(RunSql(
                engine_.get(), &ro,
                "SELECT id FROM VECTOR_SEARCH("
                "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 3) "
                "WHERE id IN ("
                "  SELECT id FROM VECTOR_SEARCH("
                "    TABLE vs_comp, 'v', CAST('[0.1,1]' AS VECTOR(2)), "
                "    top_k => 2)"
                ") ORDER BY id")),
            (std::vector<int64_t>{2, 3}));

  // Exact ORDER BY COSINE_DISTANCE(v, q) LIMIT k must stay exact (never HNSW).
  const auto exact_plan = RunSql(
      engine_.get(), &ro,
      "EXPLAIN SELECT id FROM vs_comp "
      "ORDER BY COSINE_DISTANCE(v, CAST('[1,0]' AS VECTOR(2))) ASC LIMIT 2");
  std::string exact_plan_text;
  for (const Row& row : exact_plan) exact_plan_text += row[0].AsString();
  EXPECT_EQ(exact_plan_text.find("op=vector_scan"), std::string::npos)
      << exact_plan_text;
  EXPECT_EQ(exact_plan_text.find("approx=true"), std::string::npos)
      << exact_plan_text;
  EXPECT_EQ(ids_of(RunSql(engine_.get(), &ro,
                          "SELECT id FROM vs_comp "
                          "ORDER BY COSINE_DISTANCE(v, CAST('[1,0]' AS "
                          "VECTOR(2))) ASC LIMIT 2")),
            (std::vector<int64_t>{1, 2}));

  // Template/plan cache isolation across distinct query vectors and top_k.
  const uint64_t tpl_hits0 = PlanCacheStats().template_hits.load();
  const uint64_t tpl_fills0 = PlanCacheStats().template_fills.load();
  EXPECT_EQ(ids_of(RunSql(
                engine_.get(), &ro,
                "SELECT v.id FROM VECTOR_SEARCH("
                "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 1) "
                "  AS v INNER JOIN vs_meta AS m ON v.id = m.id ORDER BY v.id")),
            (std::vector<int64_t>{1}));
  EXPECT_EQ(ids_of(RunSql(
                engine_.get(), &ro,
                "SELECT v.id FROM VECTOR_SEARCH("
                "  TABLE vs_comp, 'v', CAST('[0,1]' AS VECTOR(2)), top_k => 1) "
                "  AS v INNER JOIN vs_meta AS m ON v.id = m.id ORDER BY v.id")),
            (std::vector<int64_t>{3}));
  EXPECT_EQ(ids_of(RunSql(
                engine_.get(), &ro,
                "SELECT v.id FROM VECTOR_SEARCH("
                "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), top_k => 2) "
                "  AS v INNER JOIN vs_meta AS m ON v.id = m.id ORDER BY v.id")),
            (std::vector<int64_t>{1, 2}));
  EXPECT_EQ(PlanCacheStats().template_hits.load(), tpl_hits0);
  EXPECT_EQ(PlanCacheStats().template_fills.load(), tpl_fills0);

  // FOR UPDATE and TABLESAMPLE remain rejected on VECTOR_SEARCH.
  EXPECT_FALSE(
      engine_
          ->Prepare(ro,
                    "SELECT id FROM VECTOR_SEARCH("
                    "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), "
                    "  top_k => 2) FOR UPDATE")
          .HasValue());
  EXPECT_FALSE(
      engine_
          ->Prepare(ro,
                    "SELECT v.id FROM VECTOR_SEARCH("
                    "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), "
                    "  top_k => 2) AS v "
                    "INNER JOIN vs_meta AS m ON v.id = m.id FOR UPDATE")
          .HasValue());
  EXPECT_FALSE(
      engine_
          ->Prepare(ro,
                    "SELECT id FROM VECTOR_SEARCH("
                    "  TABLE vs_comp, 'v', CAST('[1,0]' AS VECTOR(2)), "
                    "  top_k => 2) TABLESAMPLE BERNOULLI (50 PERCENT)")
          .HasValue());
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       AnalyzeAutoCompactsOnlyTargetWithoutSecondCheckpoint) {
  const std::string prefix = "analyze_single_ckpt_" + RandomString(12);
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    SqlEngine eng(*db);
    {
      TransactionContext setup = db->BeginContext();
      RunSql(&eng, &setup, "CREATE TABLE an_a (id INT64, v INT64)");
      RunSql(&eng, &setup, "CREATE TABLE an_b (id INT64, v INT64)");
      RunSql(&eng, &setup, "INSERT INTO an_a VALUES (1, 10), (2, 20), (3, 30)");
      RunSql(&eng, &setup, "INSERT INTO an_b VALUES (1, 100), (2, 200)");
      ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
    }

    {
      TransactionContext an = db->BeginContext();
      const auto res = RunSql(&eng, &an, "ANALYZE an_a");
      ASSERT_EQ(res.size(), 1U);
      EXPECT_EQ(res[0][2], Value(int64_t{3}));
      ASSERT_EQ(an.PreCommit(), Status::kSuccess);
    }

    TransactionContext check = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db->GetTable(check, "an_a"));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->GetTable(check, "an_b"));
    EXPECT_NE(ta.GetBackingTlcsStore(), nullptr);
    // A redundant Database::WriteCheckpoint(allow_auto_compaction=true) inside
    // ExecuteAnalyze would have swept and auto-compacted unrelated `an_b` too.
    EXPECT_EQ(tb.GetBackingTlcsStore(), nullptr);
    ASSERT_EQ(check.PreCommit(), Status::kSuccess);
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(prefix));
  SqlEngine eng(*reopened);
  TransactionContext ro = reopened->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, ta, reopened->GetTable(ro, "an_a"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, sa,
                        reopened->GetStatistics(ro, "an_a"));
  EXPECT_EQ(sa.Rows(), 3U);
  EXPECT_EQ(sa.LayoutGeneration(), ta.LayoutGeneration());
  EXPECT_EQ(RunSql(&eng, &ro, "SELECT id, v FROM an_a ORDER BY id").size(), 3U);
  ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  reopened->DeleteAll();
}

TEST_F(SqlEngineExtraTest,
       CtasMaterializedViewAndEarlyStopReturningPersistCommittedMutations) {
  const std::string prefix = "dml_fresh_ctas_ret_" + RandomString(12);
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    SqlEngine eng(*db);
    {
      TransactionContext setup = db->BeginContext();
      RunSql(&eng, &setup, "CREATE TABLE src (id INT64, v INT64)");
      RunSql(&eng, &setup, "INSERT INTO src VALUES (1, 10), (2, 20), (3, 30)");
      RunSql(&eng, &setup, "CREATE TABLE dst_ctas AS SELECT id, v FROM src");
      RunSql(&eng, &setup,
             "CREATE MATERIALIZED VIEW dst_mv AS SELECT id, v FROM src");
      RunSql(&eng, &setup, "CREATE TABLE dst_ret (id INT64, v INT64)");
      ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
    }
    EXPECT_EQ(db->TablePendingMutations("dst_ctas"), 3U);
    EXPECT_EQ(db->TablePendingMutations("dst_mv"), 3U);

    // Stop after the first returned row (never pulling EOF) and commit while
    // the QueryResult is still alive.
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(
          QueryResult, qr,
          eng.Execute(ctx,
                      "INSERT INTO dst_ret VALUES (1, 10), (2, 20), (3, 30) "
                      "THEN RETURN id"));
      Row first;
      ASSERT_TRUE(qr.Next(&first));
      EXPECT_EQ(first[0], Value(int64_t{1}));
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    EXPECT_EQ(db->TablePendingMutations("dst_ret"), 3U);

    // Draining a second RETURNING insert to EOF must not double-count.
    {
      TransactionContext ctx = db->BeginContext();
      const auto rows =
          RunSql(&eng, &ctx,
                 "INSERT INTO dst_ret VALUES (4, 40), (5, 50) THEN RETURN id");
      ASSERT_EQ(rows.size(), 2U);
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    EXPECT_EQ(db->TablePendingMutations("dst_ret"), 5U);
  }

  // Reopen without checkpoint: WAL-persisted committed_mutations survive.
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(prefix));
  EXPECT_EQ(reopened->TablePendingMutations("dst_ctas"), 3U);
  EXPECT_EQ(reopened->TablePendingMutations("dst_mv"), 3U);
  EXPECT_EQ(reopened->TablePendingMutations("dst_ret"), 5U);
  reopened->DeleteAll();
}

TEST_F(SqlEngineExtraTest,
       OuterScopeBindingAndCanDecorrelateHandleNestedSubqueries) {
  TransactionContext setup = database_->BeginContext();
  RunSql(engine_.get(), &setup, "CREATE TABLE os_gp (id INT64, x INT64)");
  RunSql(engine_.get(), &setup, "CREATE TABLE os_p (id INT64, gp_id INT64)");
  RunSql(engine_.get(), &setup,
         "CREATE TABLE os_c (p_id INT64, gp_ref INT64, x INT64)");
  RunSql(engine_.get(), &setup, "INSERT INTO os_gp VALUES (1, 100), (2, 200)");
  RunSql(engine_.get(), &setup, "INSERT INTO os_p VALUES (10, 1), (20, 2)");
  RunSql(engine_.get(), &setup,
         "INSERT INTO os_c VALUES (10, 1, 999), (20, 99, 200)");
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginReadOnlyContext();
  // Non-decorrelated 2-level correlated EXISTS (inside OR) propagates
  // grandparent `os_gp` into the innermost subquery.
  EXPECT_EQ(
      RunSql(engine_.get(), &ro,
             "SELECT g.id FROM os_gp g WHERE g.id = 999 OR EXISTS ("
             "  SELECT 1 FROM os_p p WHERE p.gp_id = g.id AND EXISTS ("
             "    SELECT 1 FROM os_c c WHERE c.p_id = p.id AND c.gp_ref = g.id"
             "  )) ORDER BY g.id"),
      std::vector<Row>({Row({Value(int64_t{1})})}));

  // Unaliased column `x` projected by a derived table inside a correlated
  // subquery must shadow outer `os_gp.x` (999 != 100, 999 == 999).
  EXPECT_EQ(RunSql(engine_.get(), &ro,
                   "SELECT g.id FROM os_gp g WHERE EXISTS ("
                   "  SELECT 1 FROM (SELECT x, gp_ref FROM os_c) d "
                   "  WHERE d.gp_ref = g.id AND x = 999) ORDER BY g.id"),
            std::vector<Row>({Row({Value(int64_t{1})})}));

  // Non-lateral derived table aliased with the same name as the outer table
  // must still capture the outer `g.id` inside its body.
  EXPECT_EQ(
      RunSql(engine_.get(), &ro,
             "SELECT g.id FROM os_gp g WHERE g.id = 999 OR EXISTS ("
             "  SELECT 1 FROM (SELECT gp_ref FROM os_c WHERE gp_ref = g.id) g"
             ") ORDER BY g.id"),
      std::vector<Row>({Row({Value(int64_t{1})})}));

  // CanDecorrelateWhereClause: accepts simple self-aliased EXISTS, rejects
  // nested subquery in SELECT/GROUP BY, vector_search, and GroupingSetKeys.
  auto make_exists = [](std::shared_ptr<SelectStatement> sub) -> Expression {
    return std::make_shared<QueryExpression>(std::move(sub), nullptr,
                                             /*exists=*/true,
                                             /*negated=*/false);
  };
  auto make_base_sub = []() {
    auto sub = std::make_shared<SelectStatement>();
    SelectSource src;
    src.table = "os_gp";
    src.alias = "g2";
    sub->SetSources({src});
    sub->SetSelectList(
        {NamedExpression("", ConstantValueExp(Value(int64_t{1})))});
    sub->SetWhereClause(BinaryExpressionExp(
        ColumnValueExp(ColumnName("g2", "id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("os_gp", "id"))));
    return sub;
  };
  EXPECT_TRUE(
      CanDecorrelateWhereClause(make_exists(make_base_sub()), {"os_gp"}, &ro));
  {
    auto sub = make_base_sub();
    sub->SetSelectList({NamedExpression("", make_exists(make_base_sub()))});
    EXPECT_FALSE(CanDecorrelateWhereClause(make_exists(sub), {"os_gp"}, &ro));
  }
  {
    auto sub = make_base_sub();
    sub->SetGroupingSets({ColumnValueExp(ColumnName("g2", "id"))}, {{0}});
    EXPECT_FALSE(CanDecorrelateWhereClause(make_exists(sub), {"os_gp"}, &ro));
  }
  {
    auto sub = make_base_sub();
    auto srcs = sub->Sources();
    srcs[0].vector_search = VectorSearchSpec{};
    sub->SetSources(std::move(srcs));
    EXPECT_FALSE(CanDecorrelateWhereClause(make_exists(sub), {"os_gp"}, &ro));
  }
  ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       SubqueryHoistingRejectsJoinConditionCorrelationAndShortCircuit) {
  TransactionContext setup = database_->BeginContext();
  RunSql(engine_.get(), &setup, "CREATE TABLE sh_o (id INT64, v INT64)");
  RunSql(engine_.get(), &setup, "CREATE TABLE sh_a (id INT64, k INT64)");
  RunSql(engine_.get(), &setup,
         "CREATE TABLE sh_b (id INT64, o_id INT64, v INT64)");
  RunSql(engine_.get(), &setup,
         "INSERT INTO sh_o VALUES (1, 10), (2, 10), (3, 100)");
  RunSql(engine_.get(), &setup, "INSERT INTO sh_a VALUES (1, 1), (2, 2)");
  RunSql(engine_.get(), &setup,
         "INSERT INTO sh_b VALUES (1, 1, 5), (2, 2, 50), (1, 3, 200)");
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

  auto explain_str = [&](TransactionContext& c, const std::string& sql) {
    std::string out;
    for (const Row& r : RunSql(engine_.get(), &c, "EXPLAIN " + sql)) {
      out += r[0].AsString();
      out.push_back('\n');
    }
    return out;
  };

  TransactionContext ro = database_->BeginReadOnlyContext();
  // Scalar-agg subquery correlated only through ON (ss.join_condition).
  const std::string q_sc_on =
      "SELECT o.id FROM sh_o o WHERE o.v > ("
      "  SELECT COALESCE(MAX(b.v), 0) FROM sh_a a "
      "  LEFT JOIN sh_b b ON a.id = b.id AND b.o_id = o.id"
      ") ORDER BY o.id";
  EXPECT_EQ(explain_str(ro, q_sc_on).find("__tinylamb_scalar_"),
            std::string::npos);
  EXPECT_EQ(RunSql(engine_.get(), &ro, q_sc_on),
            std::vector<Row>({Row({Value(int64_t{1})})}));

  // Scalar-agg subquery correlated through a derived table inside FROM.
  const std::string q_sc_der =
      "SELECT o.id FROM sh_o o WHERE o.v > ("
      "  SELECT MAX(d.v) FROM (SELECT b.v FROM sh_b b WHERE b.o_id = o.id) d"
      ") ORDER BY o.id";
  EXPECT_EQ(explain_str(ro, q_sc_der).find("__tinylamb_scalar_"),
            std::string::npos);
  EXPECT_EQ(RunSql(engine_.get(), &ro, q_sc_der),
            std::vector<Row>({Row({Value(int64_t{1})})}));

  // Scalar-agg subquery inside short-circuit CASE / OR / COALESCE / IF must
  // not be hoisted into an unconditional CROSS JOIN.
  for (const std::string& q : {
           std::string("SELECT o.id FROM sh_o o WHERE o.id > 0 OR o.v > "
                       "(SELECT SUM(DIV(1, a.k - a.k)) FROM sh_a a) "
                       "ORDER BY o.id"),
           std::string("SELECT o.id FROM sh_o o WHERE CASE WHEN o.id > 0 "
                       "THEN 1 ELSE (SELECT SUM(DIV(1, a.k - a.k)) FROM sh_a a)"
                       " END = 1 ORDER BY o.id"),
           std::string("SELECT o.id FROM sh_o o WHERE COALESCE(o.id, "
                       "(SELECT SUM(DIV(1, a.k - a.k)) FROM sh_a a)) > 0 "
                       "ORDER BY o.id"),
           std::string("SELECT o.id FROM sh_o o WHERE IF(o.id > 0, 1, "
                       "(SELECT SUM(DIV(1, a.k - a.k)) FROM sh_a a)) = 1 "
                       "ORDER BY o.id"),
       }) {
    SCOPED_TRACE(q);
    EXPECT_EQ(explain_str(ro, q).find("__tinylamb_scalar_"), std::string::npos);
    EXPECT_EQ(RunSql(engine_.get(), &ro, q).size(), 3U);
  }

  // IN subquery correlated only through ON (ss.join_condition) and through a
  // derived source's ON (ds.join_condition).
  const std::string q_in_on =
      "SELECT o.id FROM sh_o o WHERE o.id IN ("
      "  SELECT b.id FROM sh_a a "
      "  LEFT JOIN sh_b b ON a.id = b.id AND b.o_id = o.id"
      ") ORDER BY o.id";
  EXPECT_EQ(explain_str(ro, q_in_on).find("__tinylamb_in_sub_"),
            std::string::npos);
  EXPECT_EQ(
      RunSql(engine_.get(), &ro, q_in_on),
      (std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})}));

  const std::string q_in_der_on =
      "SELECT o.id FROM sh_o o WHERE o.id IN ("
      "  SELECT d.id FROM ("
      "    SELECT b.id FROM sh_a a "
      "    LEFT JOIN sh_b b ON a.id = b.id AND b.o_id = o.id"
      "  ) d"
      ") ORDER BY o.id";
  EXPECT_EQ(explain_str(ro, q_in_der_on).find("__tinylamb_in_sub_"),
            std::string::npos);
  EXPECT_EQ(
      RunSql(engine_.get(), &ro, q_in_der_on),
      (std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})}));
  ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, OrderByOutputAliasPreservesIndexScanAndLimit) {
  TransactionContext setup = database_->BeginContext();
  RunSql(engine_.get(), &setup,
         "CREATE TABLE oba_d (id INT64 PRIMARY KEY, v INT64)");
  std::string ins = "INSERT INTO oba_d VALUES ";
  for (int i = 200; i >= 1; --i) {
    if (i < 200) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string(201 - i) + ")";
  }
  RunSql(engine_.get(), &setup, ins);
  RunSql(engine_.get(), &setup, "ANALYZE oba_d");
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginReadOnlyContext();
  std::string plan;
  for (const Row& r :
       RunSql(engine_.get(), &ro,
              "EXPLAIN SELECT id AS x, v FROM oba_d ORDER BY x LIMIT 5")) {
    plan += r[0].AsString();
    plan.push_back('\n');
  }
  EXPECT_NE(plan.find("IndexScan"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("FullScan"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("TopN"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("BufferedSort"), std::string::npos) << plan;

  const auto rows = RunSql(engine_.get(), &ro,
                           "SELECT id AS x, v FROM oba_d ORDER BY x LIMIT 5");
  ASSERT_EQ(rows.size(), 5U);
  for (int64_t i = 0; i < 5; ++i) {
    EXPECT_EQ(rows[static_cast<size_t>(i)][0], Value(i + 1));
    EXPECT_EQ(rows[static_cast<size_t>(i)][1], Value(200 - i));
  }

  // Swapped column aliases must still sort by the output alias `id` (= `v`).
  const auto swapped =
      RunSql(engine_.get(), &ro,
             "SELECT id AS v, v AS id FROM oba_d ORDER BY id LIMIT 3");
  ASSERT_EQ(swapped.size(), 3U);
  EXPECT_EQ(swapped[0], Row({Value(int64_t{200}), Value(int64_t{1})}));
  EXPECT_EQ(swapped[1], Row({Value(int64_t{199}), Value(int64_t{2})}));
  EXPECT_EQ(swapped[2], Row({Value(int64_t{198}), Value(int64_t{3})}));

  // Non-column expression and window aliases remain exact.
  const auto expr_rows = RunSql(
      engine_.get(), &ro, "SELECT v + 10 AS id FROM oba_d ORDER BY id LIMIT 2");
  EXPECT_EQ(expr_rows, (std::vector<Row>{Row({Value(int64_t{11})}),
                                         Row({Value(int64_t{12})})}));
  const auto win_rows =
      RunSql(engine_.get(), &ro,
             "SELECT id, ROW_NUMBER() OVER (ORDER BY v) AS rn "
             "FROM oba_d ORDER BY rn LIMIT 2");
  EXPECT_EQ(win_rows,
            (std::vector<Row>{Row({Value(int64_t{200}), Value(int64_t{1})}),
                              Row({Value(int64_t{199}), Value(int64_t{2})})}));
  ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, MinDistinctAndHavingExtremumUseOptimizeGrouping) {
  TransactionContext setup = database_->BeginContext();
  RunSql(engine_.get(), &setup,
         "CREATE TABLE md_d (id INT64 PRIMARY KEY, v INT64)");
  RunSql(engine_.get(), &setup,
         "INSERT INTO md_d VALUES (1, 10), (2, 10), (3, 20), (4, 20), (5, 30)");
  RunSql(engine_.get(), &setup, "ANALYZE md_d");
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

  auto explain_str = [&](TransactionContext& c, const std::string& sql) {
    std::string out;
    for (const Row& r : RunSql(engine_.get(), &c, "EXPLAIN " + sql)) {
      out += r[0].AsString();
      out.push_back('\n');
    }
    return out;
  };

  TransactionContext ro = database_->BeginReadOnlyContext();
  const std::string min_plan =
      explain_str(ro, "SELECT v, MIN(DISTINCT id) FROM md_d GROUP BY v");
  EXPECT_EQ(min_plan.find("GroupedPipeline (OOC)"), std::string::npos)
      << min_plan;
  EXPECT_NE(min_plan.find("Search:"), std::string::npos) << min_plan;
  EXPECT_EQ(
      RunSql(engine_.get(), &ro,
             "SELECT v, MIN(DISTINCT id) FROM md_d GROUP BY v ORDER BY v"),
      (std::vector<Row>{Row({Value(int64_t{10}), Value(int64_t{1})}),
                        Row({Value(int64_t{20}), Value(int64_t{3})}),
                        Row({Value(int64_t{30}), Value(int64_t{5})})}));

  const std::string hav_sql =
      "SELECT v, MAX(DISTINCT id) AS m FROM md_d GROUP BY v "
      "HAVING MAX(DISTINCT id) > 2 ORDER BY v";
  const std::string hav_plan = explain_str(ro, hav_sql);
  EXPECT_EQ(hav_plan.find("GroupedPipeline (OOC)"), std::string::npos)
      << hav_plan;
  EXPECT_NE(hav_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << hav_plan;
  EXPECT_EQ(RunSql(engine_.get(), &ro, hav_sql),
            (std::vector<Row>{Row({Value(int64_t{20}), Value(int64_t{4})}),
                              Row({Value(int64_t{30}), Value(int64_t{5})})}));

  // HAVING referencing an output alias falls back from OptimizeGrouping;
  // PushHavingExtremumBounds still pushes `id > 2` and keeps exact results.
  const std::string alias_hav_sql =
      "SELECT v, MAX(id) AS m FROM md_d GROUP BY v HAVING m > 2 ORDER BY v";
  const std::string alias_hav_plan = explain_str(ro, alias_hav_sql);
  EXPECT_NE(alias_hav_plan.find("(md_d.id > 2)"), std::string::npos)
      << alias_hav_plan;
  EXPECT_EQ(RunSql(engine_.get(), &ro, alias_hav_sql),
            (std::vector<Row>{Row({Value(int64_t{20}), Value(int64_t{4})}),
                              Row({Value(int64_t{30}), Value(int64_t{5})})}));
  ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       SelectDistinctWithResidualPredicateKeepsFilterAndSkipsSkipScan) {
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  TransactionContext setup = database_->BeginContext();
  RunSql(engine_.get(), &setup, "CREATE TABLE ssd_t (id INT64, k INT64)");
  RunSql(engine_.get(), &setup, "CREATE INDEX idx_ssd_k ON ssd_t (k)");
  std::string ins = "INSERT INTO ssd_t VALUES ";
  for (int i = 0; i < 200; ++i) {
    if (i > 0) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string(i % 5) + ")";
  }
  RunSql(engine_.get(), &setup, ins);
  RunSql(engine_.get(), &setup, "ANALYZE ssd_t");
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

  auto explain_str = [&](TransactionContext& c, const std::string& sql) {
    std::string out;
    for (const Row& r : RunSql(engine_.get(), &c, "EXPLAIN " + sql)) {
      out += r[0].AsString();
      out.push_back('\n');
    }
    return out;
  };

  TransactionContext ro = database_->BeginReadOnlyContext();
  const std::string q_mod =
      "SELECT DISTINCT k FROM ssd_t WHERE MOD(k, 2) = 0 ORDER BY k";
  EXPECT_EQ(explain_str(ro, q_mod).find("SkipScanDistinct"), std::string::npos);
  EXPECT_EQ(
      RunSql(engine_.get(), &ro, q_mod),
      (std::vector<Row>{Row({Value(int64_t{0})}), Row({Value(int64_t{2})}),
                        Row({Value(int64_t{4})})}));

  const std::string q_ne =
      "SELECT DISTINCT k FROM ssd_t WHERE k != 2 ORDER BY k";
  EXPECT_EQ(explain_str(ro, q_ne).find("SkipScanDistinct"), std::string::npos);
  EXPECT_EQ(
      RunSql(engine_.get(), &ro, q_ne),
      (std::vector<Row>{Row({Value(int64_t{0})}), Row({Value(int64_t{1})}),
                        Row({Value(int64_t{3})}), Row({Value(int64_t{4})})}));

  // Unfiltered DISTINCT still uses Cascades' ImplSkipScanDistinct.
  const std::string q_all = "SELECT DISTINCT k FROM ssd_t ORDER BY k";
  EXPECT_NE(explain_str(ro, q_all).find("SkipScanDistinct"), std::string::npos);
  EXPECT_EQ(RunSql(engine_.get(), &ro, q_all).size(), 5U);
  ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, PspMultiPredicateUsesStoredPredicateOrder) {
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();
  const ScopeExit cleanup([] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    CurrentPspTemplates().Clear();
  });

  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup,
           "CREATE TABLE psp2 (id INT64 PRIMARY KEY, a INT64, b INT64)");
    std::string ins = "INSERT INTO psp2 VALUES ";
    for (int i = 0; i < 200; ++i) {
      if (i > 0) ins += ", ";
      // a=1: 1 row (0.5%, bucket 1), a=2: 199 rows (99.5%, bucket 3).
      // b=1: 1 row (0.5%, bucket 1), b=2: 199 rows (99.5%, bucket 3).
      const int a = (i == 0) ? 1 : 2;
      const int b = (i == 1) ? 1 : 2;
      ins += "(" + std::to_string(i) + ", " + std::to_string(a) + ", " +
             std::to_string(b) + ")";
    }
    RunSql(engine_.get(), &setup, ins);
    RunSql(engine_.get(), &setup, "ANALYZE psp2");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  TransactionContext ctx = database_->BeginReadOnlyContext();
  const std::string q_ab = "SELECT id FROM psp2 WHERE a = 1 AND b = 2";
  const std::string q_ba = "SELECT id FROM psp2 WHERE a = 2 AND b = 1";
  const uint64_t fills0 = PlanCacheStats().fills.load();
  // First fill anchors meta->predicates = [a, b], bucket = 1 | (3 << 2) = 13.
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_ab),
            std::vector<Row>({Row({Value(int64_t{0})})}));
  // Second fill flips selectivity order; must store under 3 | (1 << 2) = 7
  // rather than overwriting bucket 13.
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_ba),
            std::vector<Row>({Row({Value(int64_t{1})})}));
  EXPECT_EQ(PlanCacheStats().fills.load(), fills0 + 2);

  const uint64_t replays0 = PlanCacheStats().replays.load();
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_ab),
            std::vector<Row>({Row({Value(int64_t{0})})}));
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_ba),
            std::vector<Row>({Row({Value(int64_t{1})})}));
  EXPECT_EQ(PlanCacheStats().replays.load(), replays0 + 2);
  EXPECT_EQ(PlanCacheStats().fills.load(), fills0 + 2);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, NonTemplatableQueryWithLiteralsDoesNotFillCache) {
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  const ScopeExit cleanup([] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
  });

  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup, "CREATE TABLE nt_t (id INT64, v INT64)");
    RunSql(engine_.get(), &setup, "INSERT INTO nt_t VALUES (1, 10), (2, 20)");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  const std::string sql = "SELECT v FROM nt_t WHERE id = 1 AND 0x10 = 16";
  const SqlTemplate tpl = ExtractSqlTemplate(sql);
  ASSERT_FALSE(tpl.templatable);
  ASSERT_FALSE(tpl.parameters.empty());

  TransactionContext ro = database_->BeginReadOnlyContext();
  const uint64_t fills_before = PlanCacheStats().fills.load();
  EXPECT_EQ(RunSql(engine_.get(), &ro, sql),
            std::vector<Row>({Row({Value(int64_t{10})})}));
  EXPECT_EQ(PlanCacheStats().fills.load(), fills_before);
  ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, DmlPlanCacheInvalidatedByAnalyzeOnTargetTableOnly) {
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  const ScopeExit cleanup([] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
  });

  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup, "CREATE TABLE dml_a (k INT64, v INT64)");
    RunSql(engine_.get(), &setup, "CREATE TABLE dml_b (k INT64, v INT64)");
    RunSql(engine_.get(), &setup,
           "INSERT INTO dml_a VALUES (1, 10), (2, 20), (3, 30)");
    RunSql(engine_.get(), &setup, "INSERT INTO dml_b VALUES (1, 100)");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext an0 = database_->BeginContext();
    RunSql(engine_.get(), &an0, "ANALYZE dml_a");
    RunSql(engine_.get(), &an0, "ANALYZE dml_b");
    ASSERT_EQ(an0.PreCommit(), Status::kSuccess);
  }

  const std::string upd = "UPDATE dml_a SET v = 99 WHERE k = 1";
  const std::string del = "DELETE FROM dml_a WHERE k = 999";
  {
    TransactionContext c = database_->BeginContext();
    (void)RunSql(engine_.get(), &c, upd);
    (void)RunSql(engine_.get(), &c, del);
    ASSERT_EQ(c.PreCommit(), Status::kSuccess);
  }

  const uint64_t schema_before = database_->SchemaEpoch();
  {
    TransactionContext an_b = database_->BeginContext();
    RunSql(engine_.get(), &an_b, "ANALYZE dml_b");
    ASSERT_EQ(an_b.PreCommit(), Status::kSuccess);
  }
  ASSERT_EQ(database_->SchemaEpoch(), schema_before);

  {
    TransactionContext c = database_->BeginContext();
    const uint64_t hits0 = PlanCacheStats().hits.load();
    const uint64_t inv0 = PlanCacheStats().epoch_invalidations.load();
    (void)RunSql(engine_.get(), &c, upd);
    (void)RunSql(engine_.get(), &c, del);
    EXPECT_EQ(PlanCacheStats().hits.load(), hits0 + 2);
    EXPECT_EQ(PlanCacheStats().epoch_invalidations.load(), inv0);
    ASSERT_EQ(c.PreCommit(), Status::kSuccess);
  }

  {
    TransactionContext an_a = database_->BeginContext();
    RunSql(engine_.get(), &an_a, "ANALYZE dml_a");
    ASSERT_EQ(an_a.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext c = database_->BeginContext();
    const uint64_t inv0 = PlanCacheStats().epoch_invalidations.load();
    (void)RunSql(engine_.get(), &c, upd);
    (void)RunSql(engine_.get(), &c, del);
    EXPECT_GE(PlanCacheStats().epoch_invalidations.load(), inv0 + 2);
    ASSERT_EQ(c.PreCommit(), Status::kSuccess);
  }
}

TEST_F(SqlEngineExtraTest,
       CeFeedbackInvalidationGenerationClearFoldedSlotAndGroupedSync) {
  // 1. InvalidateTable and SyncTableStatsEpoch bump generation even when no
  // stored entry is removed, rejecting in-flight observations; Clear() also
  // drops tracked table_stats_epochs_.
  {
    feedback::CeFeedbackCache cache(16);
    const feedback::FeedbackKey k1{11, 1};
    const std::vector<std::string> tbls{"t1"};
    const uint64_t g0 = cache.Generation();
    EXPECT_FALSE(cache.InvalidateTable("t1"));
    EXPECT_GT(cache.Generation(), g0);
    cache.RecordIfGeneration(k1, 10.0, 50.0, g0,
                             feedback::ObservationKind::kComplete, tbls);
    EXPECT_EQ(cache.Size(), 0U);

    EXPECT_FALSE(cache.SyncTableStatsEpoch("t1", 1));
    const uint64_t g1 = cache.Generation();
    EXPECT_FALSE(cache.SyncTableStatsEpoch("t1", 2));
    EXPECT_GT(cache.Generation(), g1);
    cache.RecordIfGeneration(k1, 10.0, 50.0, g1,
                             feedback::ObservationKind::kComplete, tbls);
    EXPECT_EQ(cache.Size(), 0U);

    cache.Clear();
    const uint64_t g2 = cache.Generation();
    // After Clear(), syncing "t1" at a new epoch seeds it fresh without
    // treating 2 -> 9 as a post-clear epoch change.
    EXPECT_FALSE(cache.SyncTableStatsEpoch("t1", 9));
    EXPECT_EQ(cache.Generation(), g2);
  }

  // 2. Folded-away ParameterSlot (!slots_preserved) still records `tables` for
  // per-table invalidation, unrelated DML preserves other tables' entries, and
  // ExecuteGroupedSelect syncs TableStatsEpoch.
  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup, "CREATE TABLE cf_a (id INT64, k INT64)");
    RunSql(engine_.get(), &setup, "CREATE TABLE cf_b (id INT64, k INT64)");
    RunSql(engine_.get(), &setup, "INSERT INTO cf_a VALUES (1, 1), (2, 2)");
    RunSql(engine_.get(), &setup, "INSERT INTO cf_b VALUES (1, 1), (2, 2)");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext an0 = database_->BeginContext();
    RunSql(engine_.get(), &an0, "ANALYZE cf_a");
    RunSql(engine_.get(), &an0, "ANALYZE cf_b");
    ASSERT_EQ(an0.PreCommit(), Status::kSuccess);
  }
  engine_->CeFeedback().Clear();

  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    // `1 = 1` / `k = 1 AND (k = 1 OR k = 2)` may fold away a ParameterSlot;
    // cf_a's entry must still carry table "cf_a".
    EXPECT_EQ(RunSql(engine_.get(), &ro,
                     "SELECT id FROM cf_a WHERE k = 1 AND (k = 1 OR k = 2)")
                  .size(),
              1U);
    EXPECT_EQ(
        RunSql(engine_.get(), &ro, "SELECT id FROM cf_a WHERE k = 1 AND 1 = 1")
            .size(),
        1U);
    EXPECT_EQ(
        RunSql(engine_.get(), &ro, "SELECT id FROM cf_b WHERE k = 1").size(),
        1U);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  EXPECT_GE(engine_->CeFeedback().Size(), 2U);

  // DML on cf_a (fresh + cached replay) removes cf_a entries and keeps cf_b.
  {
    TransactionContext dml = database_->BeginContext();
    (void)RunSql(engine_.get(), &dml, "INSERT INTO cf_a VALUES (3, 3)");
    (void)RunSql(engine_.get(), &dml, "INSERT INTO cf_a VALUES (4, 4)");
    (void)RunSql(engine_.get(), &dml, "UPDATE cf_a SET k = 5 WHERE id = 4");
    (void)RunSql(engine_.get(), &dml, "DELETE FROM cf_a WHERE id = 999");
    ASSERT_EQ(dml.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(engine_->CeFeedback().Size(), 1U);

  // Another session commits ANALYZE cf_b; ExecuteGroupedSelect on engine_ must
  // call SyncTableStatsEpoch and evict cf_b's stale entry.
  {
    SqlEngine other(*database_);
    TransactionContext an_b = database_->BeginContext();
    RunSql(&other, &an_b, "ANALYZE cf_b");
    ASSERT_EQ(an_b.PreCommit(), Status::kSuccess);
  }
  feedback::FeedbackKey cf_b_k1_key{};
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, ro.GetTable("cf_b"));
    const std::vector<feedback::RelationInstance> cb_inst{
        {.alias = "cf_b",
         .physical_table = std::string(tb->GetSchema().Name()),
         .layout_generation = ro.TableLayoutEpoch(*tb)}};
    const std::vector<Expression> cb_preds{
        BinaryExpressionExp(ColumnValueExp("cf_b.k"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})))};
    const auto k = feedback::BuildCanonicalFeedbackKey(
        static_cast<uint8_t>(cascades::LogicalOperator::kScan), cb_inst,
        cb_preds);
    ASSERT_TRUE(k.has_value());
    cf_b_k1_key = *k;
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    EXPECT_EQ(RunSql(engine_.get(), &ro,
                     "SELECT k, COUNT(*) FROM cf_b GROUP BY k ORDER BY k")
                  .size(),
              2U);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  // Stale `cf_b WHERE k = 1` entry is evicted by the synced TableStatsEpoch
  // (while the fresh GROUP BY query records its own kAggregation observation).
  EXPECT_FALSE(engine_->CeFeedback().Peek(cf_b_k1_key).has_value());
}

TEST_F(SqlEngineExtraTest,
       SameTxnCreateInsertAnalyzeKeepsClusteredOrderAfterCommitAndReopen) {
  const std::string db_path = "q37_reopen_" + RandomString();
  const auto explain_order = [](SqlEngine* eng, TransactionContext* ctx) {
    std::string out;
    for (const Row& r : RunSql(
             eng, ctx, "EXPLAIN SELECT id, name FROM dim ORDER BY id, name")) {
      out += r[0].AsString();
      out.push_back('\n');
    }
    return out;
  };
  std::string insert_sql = "INSERT INTO dim VALUES ";
  for (int i = 1; i <= 200; ++i) {
    if (i > 1) {
      insert_sql.push_back(',');
    }
    insert_sql += "(" + std::to_string(i) + ", " + std::to_string(i % 10) +
                  ", 'name_" + std::to_string(i) + "', " +
                  std::to_string(i * 10) + ", " + std::to_string(i * 3) + ")";
  }

  std::string post_commit_plan;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_path));
    SqlEngine eng(*db);
    {
      TransactionContext setup = db->BeginContext();
      RunSql(&eng, &setup,
             "CREATE TABLE dim (id INT64 PRIMARY KEY, cat INT64 NOT NULL, "
             "name STRING NOT NULL, ts INT64 NOT NULL, v INT64)");
      RunSql(&eng, &setup, insert_sql);
      RunSql(&eng, &setup, "ANALYZE TABLE dim");
      ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
    }
    TransactionContext ro = db->BeginReadOnlyContext();
    post_commit_plan = explain_order(&eng, &ro);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }

  std::string reopened_plan;
  std::string after_insert_plan;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_path));
    SqlEngine eng(*db);
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      reopened_plan = explain_order(&eng, &ro);
      const std::vector<Row> rows =
          RunSql(&eng, &ro, "SELECT id, name FROM dim ORDER BY id, name");
      ASSERT_EQ(rows.size(), 200U);
      EXPECT_EQ(rows.front()[0], Value(int64_t{1}));
      EXPECT_EQ(rows.back()[0], Value(int64_t{200}));
      ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
    }
    {
      TransactionContext dml = db->BeginContext();
      RunSql(&eng, &dml, "INSERT INTO dim VALUES (0, 0, 'name_0', 0, 0)");
      ASSERT_EQ(dml.PreCommit(), Status::kSuccess);
    }
    TransactionContext ro2 = db->BeginReadOnlyContext();
    after_insert_plan = explain_order(&eng, &ro2);
    ASSERT_EQ(ro2.PreCommit(), Status::kSuccess);
    db->DeleteAll();
  }

  EXPECT_NE(post_commit_plan.find("clustered order: id ASC"), std::string::npos)
      << post_commit_plan;
  EXPECT_EQ(post_commit_plan.find("BufferedSort"), std::string::npos)
      << post_commit_plan;
  EXPECT_NE(reopened_plan.find("clustered order: id ASC"), std::string::npos)
      << reopened_plan;
  EXPECT_EQ(reopened_plan.find("BufferedSort"), std::string::npos)
      << reopened_plan;
  EXPECT_EQ(after_insert_plan.find("clustered order: id ASC"),
            std::string::npos)
      << after_insert_plan;
}

TEST(SqlEngineSearchReuseTest,
     BoundedExplorationTruncationAllowsPatternMatchCapOnlyWithValidBudget) {
  auto make_info = [](std::string reason, std::optional<size_t> budget,
                      std::optional<size_t> consumed,
                      std::optional<double> cost = 42.0) {
    PlanExplainInfo info;
    info.truncation_reason = std::move(reason);
    info.step_budget = budget;
    info.consumed_steps = consumed;
    info.cumulative_cost = cost;
    return info;
  };

  EXPECT_TRUE(IsBoundedExplorationTruncation(
      make_info("step_budget_exhausted", 50000, 50000)));
  EXPECT_TRUE(IsBoundedExplorationTruncation(
      make_info("pattern_match_truncated", 50000, 1234)));
  EXPECT_TRUE(IsBoundedExplorationTruncation(
      make_info("pattern_match_truncated", std::nullopt, std::nullopt)));
  EXPECT_TRUE(IsBoundedExplorationTruncation(make_info(
      "step_budget_exhausted,pattern_match_truncated", 50000, 50000)));
  EXPECT_TRUE(IsBoundedExplorationTruncation(make_info(
      "pattern_match_truncated,step_budget_exhausted", 50000, 50000)));

  EXPECT_FALSE(IsBoundedExplorationTruncation(make_info("", 50000, 50000)));
  EXPECT_FALSE(IsBoundedExplorationTruncation(
      make_info("step_budget_exhausted", 50000, 49999)));
  EXPECT_FALSE(
      IsBoundedExplorationTruncation(make_info("step_budget_exhausted", 0, 0)));
  EXPECT_FALSE(IsBoundedExplorationTruncation(
      make_info("step_budget_exhausted", std::nullopt, 50000)));
  EXPECT_FALSE(IsBoundedExplorationTruncation(
      make_info("step_budget_exhausted,pattern_match_truncated", 50000, 100)));
  EXPECT_FALSE(IsBoundedExplorationTruncation(
      make_info("pattern_match_truncated", 50000, 100, std::nullopt)));
  EXPECT_FALSE(IsBoundedExplorationTruncation(
      make_info("step_budget_exhausted,", 50000, 50000)));
  EXPECT_FALSE(IsBoundedExplorationTruncation(
      make_info(",pattern_match_truncated", 50000, 100)));
  EXPECT_FALSE(IsBoundedExplorationTruncation(make_info(
      "step_budget_exhausted,,pattern_match_truncated", 50000, 50000)));
  for (const char* bad :
       {"explore_limit_reached", "optimize_limit_reached", "memo_degraded",
        "memo_limit_reached", "join_enum_degraded",
        "step_budget_exhausted,join_enum_degraded",
        "pattern_match_truncated,memo_limit_reached", "unknown_cutoff"}) {
    SCOPED_TRACE(bad);
    EXPECT_FALSE(IsBoundedExplorationTruncation(make_info(bad, 50000, 50000)));
  }
}

TEST_F(SqlEngineExtraTest, SetOpUnifiesDeclaredTypedNullsAcrossBranches) {
  TransactionContext ro = database_->BeginReadOnlyContext();

  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, num_res,
      engine_->Execute(ro,
                       "SELECT CAST(NULL AS INT64) AS x UNION ALL "
                       "SELECT CAST(NULL AS NUMERIC) AS x"));
  const std::vector<ValueType> num_types = num_res.ColumnTypes();
  const std::vector<Row> num_rows = num_res.Collect();
  ASSERT_EQ(num_res.GetStatus(), Status::kSuccess);

  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, dbl_res,
      engine_->Execute(ro,
                       "SELECT CAST(NULL AS INT64) AS x UNION ALL "
                       "SELECT CAST(NULL AS NUMERIC) AS x UNION ALL "
                       "SELECT CAST(NULL AS FLOAT64) AS x"));
  const std::vector<ValueType> dbl_types = dbl_res.ColumnTypes();
  const std::vector<Row> dbl_rows = dbl_res.Collect();
  ASSERT_EQ(dbl_res.GetStatus(), Status::kSuccess);
  ASSERT_EQ(ro.PreCommit(), Status::kSuccess);

  ASSERT_EQ(num_types.size(), 1U);
  EXPECT_EQ(num_types[0], ValueType::kNumeric);
  EXPECT_EQ(num_rows.size(), 2U);
  ASSERT_EQ(dbl_types.size(), 1U);
  EXPECT_EQ(dbl_types[0], ValueType::kDouble);
  EXPECT_EQ(dbl_rows.size(), 3U);
}

TEST_F(SqlEngineExtraTest,
       CteInOrderByGuardDmlSubqueryStatsSnapshotAndStalePspMetaErase) {
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();
  const ScopeExit cleanup([] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    CurrentPspTemplates().Clear();
  });

  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup, "CREATE TABLE ci_a (id INT64, k INT64)");
    RunSql(engine_.get(), &setup, "CREATE TABLE ci_b (k INT64, v INT64)");
    RunSql(engine_.get(), &setup, "INSERT INTO ci_a VALUES (1, 10), (2, 20)");
    RunSql(engine_.get(), &setup, "INSERT INTO ci_b VALUES (10, 1), (30, 2)");
    RunSql(engine_.get(), &setup, "ANALYZE ci_a");
    RunSql(engine_.get(), &setup, "ANALYZE ci_b");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  // 1. rewrite_cte_in_where must not silently drop invalid/throwing ORDER BY.
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    auto bad_col = engine_->Execute(
        ro,
        "WITH c AS (SELECT k, COUNT(*) AS cnt FROM ci_b GROUP BY k) "
        "SELECT a.id FROM ci_a a JOIN c c2 ON a.k = c2.k "
        "WHERE a.k IN (SELECT k FROM c ORDER BY no_such_col)");
    if (bad_col.HasValue()) {
      (void)bad_col.Value().Collect();
      EXPECT_NE(bad_col.Value().GetStatus(), Status::kSuccess);
    }
    auto bad_ord = engine_->Execute(
        ro,
        "WITH c AS (SELECT k, COUNT(*) AS cnt FROM ci_b GROUP BY k) "
        "SELECT a.id FROM ci_a a JOIN c c2 ON a.k = c2.k "
        "WHERE a.k IN (SELECT k FROM c ORDER BY 99)");
    if (bad_ord.HasValue()) {
      (void)bad_ord.Value().Collect();
      EXPECT_NE(bad_ord.Value().GetStatus(), Status::kSuccess);
    }
    const auto ok_rows =
        RunSql(engine_.get(), &ro,
               "WITH c AS (SELECT k, COUNT(*) AS cnt FROM ci_b GROUP BY k) "
               "SELECT a.id FROM ci_a a JOIN c c2 ON a.k = c2.k "
               "WHERE a.k IN (SELECT k FROM c ORDER BY k)");
    EXPECT_EQ(ok_rows, (std::vector<Row>{Row({Value(int64_t{1})})}));
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }

  // 2. DML with a decorrelatable subquery snapshots the subquery table's stats
  // epoch before planning (even when absent from ctx.tables_) and invalidates
  // when that subquery table is re-ANALYZEd. Use `ci_b.v = 2` (inside exact
  // [1, 2] min/max, matching only k = 30 so 0 rows are deleted); out-of-range
  // `ci_b.v = 999` triggers stats_minmax_empty_prune and is intentionally
  // excluded from the plan cache via DependsOnSnapshotProof().
  const std::string pruned_del_sql =
      "DELETE FROM ci_a WHERE EXISTS "
      "(SELECT 1 FROM ci_b WHERE ci_b.k = ci_a.k AND ci_b.v = 999)";
  {
    TransactionContext p1 = database_->BeginContext();
    (void)RunSql(engine_.get(), &p1, pruned_del_sql);
    ASSERT_EQ(p1.PreCommit(), Status::kSuccess);
  }
  const uint64_t pruned_replays_before = PlanCacheStats().replays.load();
  {
    TransactionContext p2 = database_->BeginContext();
    (void)RunSql(engine_.get(), &p2, pruned_del_sql);
    ASSERT_EQ(p2.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(PlanCacheStats().replays.load(), pruned_replays_before);

  const std::string del_sql =
      "DELETE FROM ci_a WHERE EXISTS "
      "(SELECT 1 FROM ci_b WHERE ci_b.k = ci_a.k AND ci_b.v = 2)";
  {
    TransactionContext d1 = database_->BeginContext();
    (void)RunSql(engine_.get(), &d1, del_sql);
    ASSERT_EQ(d1.PreCommit(), Status::kSuccess);
  }
  const uint64_t replays_before = PlanCacheStats().replays.load();
  {
    TransactionContext d2 = database_->BeginContext();
    (void)RunSql(engine_.get(), &d2, del_sql);
    ASSERT_EQ(d2.PreCommit(), Status::kSuccess);
  }
  const uint64_t replays_after_replay = PlanCacheStats().replays.load();
  EXPECT_GT(replays_after_replay, replays_before);
  {
    TransactionContext an = database_->BeginContext();
    RunSql(engine_.get(), &an, "ANALYZE ci_b");
    ASSERT_EQ(an.PreCommit(), Status::kSuccess);
  }
  const uint64_t inv_before = PlanCacheStats().epoch_invalidations.load();
  {
    TransactionContext d3 = database_->BeginContext();
    (void)RunSql(engine_.get(), &d3, del_sql);
    ASSERT_EQ(d3.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_after_replay);
  EXPECT_GT(PlanCacheStats().epoch_invalidations.load(), inv_before);

  // 3. Stale PspTemplateMeta is erased on fill even when the new binding has
  // no PSP bucket (non-sargable predicate k + 1 = 11 yields !psp_bucket).
  const std::string psp_sql = "SELECT id FROM ci_a WHERE k + 1 = 11";
  const SqlTemplate tpl = ExtractSqlTemplate(psp_sql);
  ASSERT_TRUE(tpl.templatable);
  const std::string meta_key =
      PlanCacheKeyWithSettings(tpl.fingerprint, CurrentPlanOptToggleBits(),
                               PlanMemorySettings::Current());
  PspTemplateMeta stale;
  stale.database = database_.get();
  stale.catalog_instance_id = database_->CatalogInstanceId();
  stale.schema_epoch = database_->SchemaEpoch();
  // Empty table_stats_epochs passes ServeFromPlanCache's all_of check, while
  // empty predicates makes ComputePspBucketKey return nullopt, sending the
  // query straight to the fill path with !meta_valid.
  ASSERT_FALSE(CurrentCompiledPlans().empty());
  CurrentPspTemplates().Put(meta_key, std::move(stale));
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    EXPECT_EQ(RunSql(engine_.get(), &ro, psp_sql).size(), 1U);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(CurrentPspTemplates().Find(meta_key), nullptr);
}

TEST_F(SqlEngineExtraTest,
       DmlFreshnessCoalescesSingleRowReturningBatchesAndPreservesAnalyzeOrder) {
  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup, "CREATE TABLE dfc_t (id INT64)");
    RunSql(engine_.get(), &setup, "ANALYZE dfc_t");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  // Pull 1 row per NextBatch across 5 rows, then ANALYZE, then insert 2 more
  // rows in the same transaction: per-statement coalescing must keep the
  // post-ANALYZE count of 2 rather than folding it before ANALYZE's reset.
  {
    TransactionContext tx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Executor, ins1,
        engine_->Prepare(
            tx, "INSERT INTO dfc_t VALUES (1),(2),(3),(4),(5) THEN RETURN id"));
    DataChunk chunk;
    size_t pulled = 0;
    while (ins1->NextBatch(&chunk, 1) > 0) {
      pulled += chunk.Size();
      chunk = DataChunk{};
    }
    ASSERT_EQ(ins1->GetStatus(), Status::kSuccess);
    EXPECT_EQ(pulled, 5U);
    RunSql(engine_.get(), &tx, "ANALYZE dfc_t");
    ASSIGN_OR_ASSERT_FAIL(
        Executor, ins2,
        engine_->Prepare(tx,
                         "INSERT INTO dfc_t VALUES (6),(7) THEN RETURN id"));
    while (ins2->NextBatch(&chunk, 1) > 0) {
      chunk = DataChunk{};
    }
    ASSERT_EQ(ins2->GetStatus(), Status::kSuccess);
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(database_->TablePendingMutations("dfc_t"), 2U);

  // Aborted multi-batch RETURNING must not increment committed_mutations.
  {
    TransactionContext ab = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Executor, ins3,
        engine_->Prepare(ab,
                         "INSERT INTO dfc_t VALUES (8),(9) THEN RETURN id"));
    DataChunk chunk;
    EXPECT_EQ(ins3->NextBatch(&chunk, 1), 1U);
    ASSERT_EQ(ab.Abort(), Status::kSuccess);
  }
  EXPECT_EQ(database_->TablePendingMutations("dfc_t"), 2U);
}

TEST_F(SqlEngineExtraTest, UnnestAndDmlSyncCeFeedbackStatsEpoch) {
  engine_->CeFeedback().Clear();
  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup,
           "CREATE TABLE uo_a (id INT64, k INT64, xs ARRAY<INT64>)");
    RunSql(engine_.get(), &setup, "CREATE TABLE uo_b (id INT64, k INT64)");
    RunSql(engine_.get(), &setup,
           "INSERT INTO uo_a VALUES (1, 1, [10, 20]), (2, 2, [30])");
    RunSql(engine_.get(), &setup, "INSERT INTO uo_b VALUES (1, 1), (2, 2)");
    RunSql(engine_.get(), &setup, "ANALYZE uo_a");
    RunSql(engine_.get(), &setup, "ANALYZE uo_b");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    EXPECT_EQ(
        RunSql(engine_.get(), &ro, "SELECT id FROM uo_a WHERE k = 1").size(),
        1U);
    EXPECT_EQ(
        RunSql(engine_.get(), &ro, "SELECT id FROM uo_b WHERE k = 1").size(),
        1U);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  ASSERT_EQ(engine_->CeFeedback().Size(), 2U);

  // External ANALYZE on uo_a is observed by ExecuteUnnestSelect.
  {
    SqlEngine other(*database_);
    TransactionContext an = database_->BeginContext();
    RunSql(&other, &an, "ANALYZE uo_a");
    ASSERT_EQ(an.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    EXPECT_EQ(RunSql(engine_.get(), &ro,
                     "SELECT uo_a.id, x FROM uo_a, UNNEST(uo_a.xs) AS x "
                     "WHERE uo_a.k = 1")
                  .size(),
              2U);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(engine_->CeFeedback().Size(), 1U);

  // External ANALYZE on uo_b is observed by EXPLAIN DELETE (OptimizeDmlSource)
  // without invalidating via DML execution.
  {
    SqlEngine other(*database_);
    TransactionContext an = database_->BeginContext();
    RunSql(&other, &an, "ANALYZE uo_b");
    ASSERT_EQ(an.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    EXPECT_FALSE(
        RunSql(engine_.get(), &ro, "EXPLAIN DELETE FROM uo_b WHERE k = 1")
            .empty());
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(engine_->CeFeedback().Size(), 0U);
}

TEST_F(SqlEngineExtraTest,
       UnnestSelectPropagatesCancellationInsteadOfNotImplemented) {
  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup,
           "CREATE TABLE uc_t (id INT64 PRIMARY KEY, xs ARRAY<INT64>)");
    RunSql(engine_.get(), &setup,
           "INSERT INTO uc_t VALUES (1, [10, 20]), (2, [30])");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }
  const std::vector<std::pair<std::string, size_t>> queries = {
      {"SELECT x FROM UNNEST([1, 2, 3]) AS x ORDER BY x", 3U},
      {"SELECT x, COUNT(*) FROM UNNEST([1, 2, 2]) AS x GROUP BY x ORDER BY x",
       2U},
      {"SELECT x FROM UNNEST([1, 2, 3]) AS x LIMIT 0", 0U},
      {"SELECT x, ROW_NUMBER() OVER (ORDER BY x) FROM UNNEST([2, 1]) AS x "
       "ORDER BY x",
       2U},
      {"SELECT uc_t.id, x FROM uc_t, UNNEST(uc_t.xs) AS x ORDER BY uc_t.id, x",
       3U},
  };
  {
    TransactionContext warm = database_->BeginReadOnlyContext();
    for (const auto& [sql, expected_rows] : queries) {
      EXPECT_EQ(RunSql(engine_.get(), &warm, sql).size(), expected_rows) << sql;
    }
    ASSERT_EQ(warm.PreCommit(), Status::kSuccess);
  }

  engine_->SetBypassPlanCache(true);
  {
    TransactionContext canceled = database_->BeginReadOnlyContext();
    canceled.txn_.Cancel();
    for (const auto& [sql, expected_rows] : queries) {
      (void)expected_rows;
      auto prepared = engine_->Prepare(canceled, sql);
      ASSERT_FALSE(prepared.HasValue()) << sql;
      EXPECT_EQ(prepared.GetStatus().GetCode(), StatusCode::kQueryCanceled)
          << sql << ": " << prepared.GetStatus().GetMessage();
    }
    EXPECT_EQ(canceled.Abort(), Status::kSuccess);
  }
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    const Transaction::ScopedThreadStatementDeadline expired(/*deadline_ns=*/1);
    for (const auto& [sql, expected_rows] : queries) {
      (void)expected_rows;
      auto prepared = engine_->Prepare(ro, sql);
      ASSERT_FALSE(prepared.HasValue()) << sql;
      EXPECT_EQ(prepared.GetStatus().GetCode(), StatusCode::kQueryCanceled)
          << sql << ": " << prepared.GetStatus().GetMessage();
    }
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
  }
  engine_->SetBypassPlanCache(false);
}

TEST_F(SqlEngineExtraTest,
       InlinedMultiRefCteReflattensAndPushesOuterWhereSoundly) {
  auto ctx = database_->BeginContext();
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE ip_a (k INT64 PRIMARY KEY, g INT64, v INT64)");
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE ip_b (k INT64 PRIMARY KEY, w INT64)");
  std::string ins_a = "INSERT INTO ip_a VALUES ";
  std::string ins_b = "INSERT INTO ip_b VALUES ";
  for (int i = 1; i <= 100; ++i) {
    if (i > 1) {
      ins_a += ", ";
      ins_b += ", ";
    }
    ins_a += "(" + std::to_string(i) + ", " + std::to_string(i % 5) + ", " +
             std::to_string(i * 10) + ")";
    ins_b += "(" + std::to_string(i) + ", " + std::to_string(i * 100) + ")";
  }
  RunSql(engine_.get(), &ctx, ins_a);
  RunSql(engine_.get(), &ctx, ins_b);
  RunSql(engine_.get(), &ctx, "ANALYZE ip_a");
  RunSql(engine_.get(), &ctx, "ANALYZE ip_b");

  auto explain_of = [&](const std::string& sql) {
    std::string out;
    for (const Row& r : RunSql(engine_.get(), &ctx, "EXPLAIN " + sql)) {
      out.append(r[0].type == ValueType::kVarChar ? r[0].AsStringView()
                                                  : r[0].AsString());
      out.push_back('\n');
    }
    return out;
  };

  // 1. Multi-table 2-ref CTE inlines and pushes c1.k = 1 / c2.k = 6 into each
  //    derived branch (point IndexScan on ip_a, no SharedCteScan, no outer
  //    Selection(c1.k = 1)).
  const std::string join_cte_sql =
      "WITH c AS ("
      "  SELECT a.k AS k, a.g AS g, b.w AS w "
      "  FROM ip_a a JOIN ip_b b ON a.k = b.k"
      ") "
      "SELECT c1.k, c2.w FROM c c1 JOIN c c2 ON c1.g = c2.g "
      "WHERE c1.k = 1 AND c2.k = 6";
  const std::string join_plan = explain_of(join_cte_sql);
  EXPECT_EQ(join_plan.find("SharedCteScan"), std::string::npos) << join_plan;
  EXPECT_NE(join_plan.find("a.k = 1"), std::string::npos) << join_plan;
  EXPECT_NE(join_plan.find("a.k = 6"), std::string::npos) << join_plan;
  EXPECT_EQ(join_plan.find("c1.k = 1"), std::string::npos) << join_plan;
  EXPECT_EQ(RunSql(engine_.get(), &ctx, join_cte_sql),
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{600})})}));

  // 2. Mixed WITH (volatile CTE stays materialized): identical outer WHERE
  //    s1.k = 1 AND s2.k = 1 pushes into s's single 1-row IndexScan producer
  //    and eliminates both redundant outer filters.
  const std::string mixed_sql =
      "WITH m AS (SELECT k, RAND() AS r FROM ip_a WHERE k <= 2), "
      "     s AS (SELECT k, v FROM ip_a) "
      "SELECT s1.k, s2.v FROM m m1 JOIN m m2 ON m1.k = m2.k "
      "JOIN s s1 ON s1.k = m1.k JOIN s s2 ON s2.k = m1.k "
      "WHERE m1.r = m2.r AND s1.k = 1 AND s2.k = 1";
  const std::string mixed_plan = explain_of(mixed_sql);
  EXPECT_NE(mixed_plan.find("IndexScan est_rows=1"), std::string::npos)
      << mixed_plan;
  EXPECT_NE(mixed_plan.find("filter_redundant"), std::string::npos)
      << mixed_plan;
  EXPECT_EQ(RunSql(engine_.get(), &ctx, mixed_sql),
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})})}));

  // 3. Single-ref CTE with LIMIT must NOT receive pushed outer WHERE.
  const std::string limit_sql =
      "WITH c AS (SELECT k, v FROM ip_a ORDER BY k LIMIT 1) "
      "SELECT c.k FROM c WHERE c.k = 50";
  EXPECT_TRUE(RunSql(engine_.get(), &ctx, limit_sql).empty());

  // 4. Nullable side of LEFT JOIN must NOT receive IS NULL predicate pushdown:
  //    l(1) matches c1(1), so pushing `c1.k IS NULL` into c1 would empty c1
  //    and falsely emit the null-padded row (1).
  const std::string lj_sql =
      "WITH c AS ("
      "  SELECT a.k AS k, b.w AS w FROM ip_a a JOIN ip_b b ON a.k = b.k"
      ") "
      "SELECT l.k FROM ip_a l LEFT JOIN c c1 ON l.k = c1.k "
      "WHERE l.k = 1 AND c1.k IS NULL";
  EXPECT_TRUE(RunSql(engine_.get(), &ctx, lj_sql).empty());

  // 5. Keyless global aggregate CTE must NOT push predicate below COUNT(*).
  const std::string glob_sql =
      "WITH c AS (SELECT COUNT(*) AS cnt FROM ip_a) "
      "SELECT c.cnt FROM c WHERE c.cnt = 0";
  EXPECT_TRUE(RunSql(engine_.get(), &ctx, glob_sql).empty());

  // 6. Multi-table CTE with 1-ref global agg + outer filter, and throwing
  //    predicate on a 0-row join must not be pushed ahead of the join.
  const std::string throw_sql =
      "WITH c AS ("
      "  SELECT a.k AS k, a.g AS g, b.w AS w "
      "  FROM ip_a a JOIN ip_b b ON a.k = b.k"
      ") "
      "SELECT c1.k FROM c c1 JOIN c c2 ON c1.k = c2.k + 1000 "
      "WHERE c1.k = 1 AND c2.k = 5 AND DIV(10, c2.g) > 0";
  EXPECT_TRUE(RunSql(engine_.get(), &ctx, throw_sql).empty());

  // 7. A remaining CTE shadowing a base table with a different collation/type
  //    must NOT let build_stmt_schema consult the base table's schema when
  //    deciding whether to push outer WHERE below a grouped derived source.
  RunSql(engine_.get(), &ctx, "CREATE TABLE ip_sh (k STRING)");
  RunSql(engine_.get(), &ctx, "INSERT INTO ip_sh VALUES ('only_base')");
  RunSql(engine_.get(), &ctx, "CREATE TABLE ip_ci (s STRING COLLATE 'und:ci')");
  RunSql(engine_.get(), &ctx, "INSERT INTO ip_ci VALUES ('a'), ('A'), ('b')");
  RunSql(engine_.get(), &ctx, "ANALYZE ip_sh");
  RunSql(engine_.get(), &ctx, "ANALYZE ip_ci");
  const auto make_shadow_sql = [](const std::string& pred) {
    return "WITH ip_sh AS (SELECT s AS k FROM ip_ci WHERE RAND() >= 0.0), "
           "     inl AS (SELECT k FROM ip_a) "
           "SELECT d.cnt FROM "
           "  (SELECT k, COUNT(*) AS cnt FROM ip_sh GROUP BY k) d "
           "CROSS JOIN inl i1 CROSS JOIN inl i2 "
           "WHERE i1.k = 1 AND i2.k = 1 AND " +
           pred;
  };
  const std::string sh_eq_sql = make_shadow_sql("d.k = 'a'");
  const std::string sh_plan = explain_of(sh_eq_sql);
  EXPECT_TRUE(sh_plan.find("IndexOnlyScan est_rows=1") != std::string::npos ||
              sh_plan.find("IndexScan est_rows=1") != std::string::npos)
      << sh_plan;
  // Stage 1b OptimizeCteAnchorNode Step 4 pushes `k = 1` into `inl` and clears
  // both `i1.k = 1` and `i2.k = 1` consumer filters up front (leaving only the
  // two unpushed filters: `RAND() >= 0.0` on `ip_sh` and `d.k = "a"` above
  // `Rename: d`).
  EXPECT_NE(sh_plan.find("rbo:simplify_setops_unnest_cte"), std::string::npos)
      << sh_plan;
  size_t sh_filter_ops = 0;
  for (size_t pos = sh_plan.find("op=filter"); pos != std::string::npos;
       pos = sh_plan.find("op=filter", pos + 1)) {
    ++sh_filter_ops;
  }
  EXPECT_EQ(sh_filter_ops, 2U) << sh_plan;
  EXPECT_EQ(sh_plan.find("i1.k"), std::string::npos) << sh_plan;
  EXPECT_EQ(sh_plan.find("i2.k"), std::string::npos) << sh_plan;
  EXPECT_NE(sh_plan.find("Aggregate est_rows="), std::string::npos) << sh_plan;
  const size_t sel_pos = sh_plan.find("Selection: (d.k = \"a\")");
  const size_t ren_pos = sh_plan.find("Rename: d");
  ASSERT_NE(sel_pos, std::string::npos) << sh_plan;
  ASSERT_NE(ren_pos, std::string::npos) << sh_plan;
  EXPECT_LT(sel_pos, ren_pos) << sh_plan;
  EXPECT_EQ(RunSql(engine_.get(), &ctx, sh_eq_sql),
            (std::vector<Row>{Row({Value(int64_t{2})})}));
  const auto sh_lo =
      RunSql(engine_.get(), &ctx, make_shadow_sql("CAST(d.k AS BYTES) = b'a'"));
  const auto sh_hi =
      RunSql(engine_.get(), &ctx, make_shadow_sql("CAST(d.k AS BYTES) = b'A'"));
  for (const Row& r : sh_lo) {
    EXPECT_EQ(r[0], Value(int64_t{2}));
  }
  for (const Row& r : sh_hi) {
    EXPECT_EQ(r[0], Value(int64_t{2}));
  }
  EXPECT_GE(sh_lo.size() + sh_hi.size(), 1U);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, SetOpKeepsPreplannedGroupedCteSharedAcrossBranches) {
  TransactionContext ctx = database_->BeginContext();
  RunSql(engine_.get(), &ctx, "CREATE TABLE spc_t (k INT64, v INT64)");
  RunSql(engine_.get(), &ctx,
         "INSERT INTO spc_t VALUES (1, 10), (1, 20), (2, 30)");
  const std::string sql =
      "WITH c AS (SELECT k, COUNT(*) AS cnt FROM spc_t GROUP BY k) "
      "SELECT k, cnt FROM c "
      "UNION ALL "
      "SELECT NULL AS k, COALESCE(SUM(cnt), 0) AS cnt FROM c "
      "ORDER BY k NULLS LAST";

  std::string plan;
  for (const Row& r : RunSql(engine_.get(), &ctx, "EXPLAIN " + sql)) {
    plan += r[0].AsString();
    plan.push_back('\n');
  }
  const std::vector<Row> rows = RunSql(engine_.get(), &ctx, sql);

  EXPECT_NE(plan.find("SharedCteScan"), std::string::npos) << plan;
  EXPECT_EQ(rows, (std::vector<Row>{
                      Row({Value(int64_t{1}), Value(int64_t{2})}),
                      Row({Value(int64_t{2}), Value(int64_t{1})}),
                      Row({Value(), Value(int64_t{3})}),
                  }));
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, OrderByImmutableExprAliasKeepsTopNAndLimit) {
  TransactionContext setup = database_->BeginContext();
  RunSql(engine_.get(), &setup,
         "CREATE TABLE obe_t (id INT64 PRIMARY KEY, v INT64)");
  std::string ins = "INSERT INTO obe_t VALUES ";
  for (int i = 100; i >= 1; --i) {
    if (i < 100) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string(101 - i) + ")";
  }
  RunSql(engine_.get(), &setup, ins);
  RunSql(engine_.get(), &setup, "ANALYZE obe_t");
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  const auto explain_of = [&](TransactionContext* tx, const std::string& sql) {
    std::string out;
    for (const Row& r : RunSql(engine_.get(), tx, "EXPLAIN " + sql)) {
      out += r[0].AsString();
      out.push_back('\n');
    }
    return out;
  };

  TransactionContext ro = database_->BeginReadOnlyContext();
  const std::string expr_sql =
      "SELECT id + 1 AS x, v FROM obe_t ORDER BY x LIMIT 5";
  const std::string expr_plan = explain_of(&ro, expr_sql);
  const auto expr_rows = RunSql(engine_.get(), &ro, expr_sql);
  const auto self_shadow = RunSql(
      engine_.get(), &ro, "SELECT -v AS v FROM obe_t ORDER BY v LIMIT 3");
  const std::string rand_sql =
      "SELECT RAND() AS r, id FROM obe_t ORDER BY r LIMIT 5";
  const std::string rand_plan = explain_of(&ro, rand_sql);
  const auto rand_rows = RunSql(engine_.get(), &ro, rand_sql);
  const auto dup_res = engine_->Execute(
      ro, "SELECT id + 1 AS x, v + 1 AS x FROM obe_t ORDER BY x LIMIT 5");
  const std::string dup_err = engine_->LastError();

  EXPECT_NE(expr_plan.find("TopN"), std::string::npos) << expr_plan;
  EXPECT_NE(expr_plan.find("limit_hint=5"), std::string::npos) << expr_plan;
  ASSERT_EQ(expr_rows.size(), 5U);
  for (int64_t i = 0; i < 5; ++i) {
    EXPECT_EQ(expr_rows[static_cast<size_t>(i)][0], Value(i + 2));
    EXPECT_EQ(expr_rows[static_cast<size_t>(i)][1], Value(100 - i));
  }
  EXPECT_EQ(self_shadow, (std::vector<Row>{Row({Value(int64_t{-100})}),
                                           Row({Value(int64_t{-99})}),
                                           Row({Value(int64_t{-98})})}));
  EXPECT_NE(rand_plan.find("limit_hint=unlimited"), std::string::npos)
      << rand_plan;
  ASSERT_EQ(rand_rows.size(), 5U);
  for (size_t i = 1; i < rand_rows.size(); ++i) {
    EXPECT_LE(rand_rows[i - 1][0].value.double_value,
              rand_rows[i][0].value.double_value);
  }
  EXPECT_FALSE(dup_res.HasValue());
  EXPECT_NE(dup_err.find("ambiguous"), std::string::npos) << dup_err;
  ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, InsertReturningEarlyStopRecordsFullBufferedCount) {
  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup, "CREATE TABLE ire_t (id INT64)");
    RunSql(engine_.get(), &setup, "ANALYZE ire_t");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  {
    TransactionContext tx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Executor, ins,
        engine_->Prepare(
            tx, "INSERT INTO ire_t VALUES (1),(2),(3),(4),(5) THEN RETURN id"));
    DataChunk chunk;
    EXPECT_EQ(ins->NextBatch(&chunk, 1), 1U);
    ASSERT_EQ(ins->GetStatus(), Status::kSuccess);
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
  }
  const uint64_t after_five = database_->TablePendingMutations("ire_t");

  {
    TransactionContext an = database_->BeginContext();
    RunSql(engine_.get(), &an, "ANALYZE ire_t");
    ASSERT_EQ(an.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext tx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Executor, ins,
        engine_->Prepare(tx,
                         "INSERT INTO ire_t "
                         "SELECT x FROM UNNEST(GENERATE_ARRAY(1, 1200)) AS x "
                         "THEN RETURN id"));
    DataChunk chunk;
    EXPECT_EQ(ins->NextBatch(&chunk, kDefaultVectorSize), kDefaultVectorSize);
    ASSERT_EQ(ins->GetStatus(), Status::kSuccess);
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
  }
  const uint64_t after_batch = database_->TablePendingMutations("ire_t");

  {
    TransactionContext tx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Executor, ins,
        engine_->Prepare(
            tx, "INSERT INTO ire_t VALUES (1),(2),(3),(4),(5) THEN RETURN id"));
    DataChunk chunk;
    size_t pulled = 0;
    while (ins->NextBatch(&chunk, 1) > 0) {
      pulled += chunk.Size();
      chunk = DataChunk{};
    }
    ASSERT_EQ(ins->GetStatus(), Status::kSuccess);
    EXPECT_EQ(pulled, 5U);
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
  }
  const uint64_t after_drain = database_->TablePendingMutations("ire_t");

  {
    TransactionContext ab = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Executor, ins,
        engine_->Prepare(
            ab, "INSERT INTO ire_t VALUES (1),(2),(3) THEN RETURN id"));
    DataChunk chunk;
    EXPECT_EQ(ins->NextBatch(&chunk, 1), 1U);
    ASSERT_EQ(ab.Abort(), Status::kSuccess);
  }

  EXPECT_EQ(after_five, 5U);
  EXPECT_EQ(after_batch, 1200U);
  EXPECT_EQ(after_drain, 1205U);
  EXPECT_EQ(database_->TablePendingMutations("ire_t"), 1205U);
}

TEST_F(SqlEngineExtraTest,
       CreateDropExtendedStatisticsEndToEndAndDdlMaintenance) {
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx,
           "CREATE TABLE es_t (a INT64, b INT64, c INT64)");
    RunSql(engine_.get(), &ctx, "CREATE TABLE es_other (x INT64)");
    for (int64_t i = 0; i < 200; ++i) {
      const int64_t a = i < 120 ? 1 : (i % 10);
      const int64_t b = a * 10;
      RunSql(engine_.get(), &ctx,
             "INSERT INTO es_t VALUES (" + std::to_string(a) + ", " +
                 std::to_string(b) + ", " + std::to_string(i % 5) + ")");
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  const uint64_t schema_before = database_->SchemaEpoch();
  const uint64_t stats_ep_before = database_->TableStatsEpoch("es_t");
  const uint64_t other_ep_before = database_->TableStatsEpoch("es_other");
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx,
           "CREATE STATISTICS s_ab (ndistinct, dependencies, mcv) "
           "ON a, b FROM es_t;");
    RunSql(engine_.get(), &ctx,
           "CREATE STATISTICS IF NOT EXISTS s_ab ON a, b FROM es_t;");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  EXPECT_EQ(database_->SchemaEpoch(), schema_before);
  EXPECT_GT(database_->TableStatsEpoch("es_t"), stats_ep_before);
  EXPECT_EQ(database_->TableStatsEpoch("es_other"), other_ep_before);

  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "ANALYZE es_t;");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("es_t"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          database_->GetStatistics(ctx, "es_t"));
    ASSERT_NE(st.ExtendedStats(), nullptr);
    ASSERT_EQ(st.ExtendedStats()->size(), 1U);
    const auto& entry = (*st.ExtendedStats())[0];
    EXPECT_TRUE(entry.user_declared);
    EXPECT_EQ(entry.stat_name, "s_ab");
    const auto* mc = std::get_if<MultiColStats>(&entry.payload);
    ASSERT_NE(mc, nullptr);
    EXPECT_TRUE(mc->has_ndv);
    EXPECT_TRUE(mc->has_mcv);
    EXPECT_TRUE(mc->has_deps);
    EXPECT_NEAR(st.EstimateDistinctRows({0, 1}), 10.0, 1.0);
    const Expression eq_ab = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("es_t", "a")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1}))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("es_t", "b")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{10}))));
    EXPECT_NEAR(st.EstimateSelectivity(tbl->GetSchema(), eq_ab), 128.0 / 200.0,
                0.08);
    // Auto-FD skips (0 -> 1) when covered by user-declared kMultiColStats.
    if (st.FunctionalDeps() != nullptr) {
      for (const auto& fd : *st.FunctionalDeps()) {
        EXPECT_FALSE(fd.determinant_cols == std::vector<size_t>{0} &&
                     fd.dependent_col == 1);
      }
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  // RENAME COLUMN + RENAME TABLE keep the definition valid; DROP removes it.
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "ALTER TABLE es_t RENAME COLUMN b TO b2");
    RunSql(engine_.get(), &ctx, "ALTER TABLE es_t RENAME TO es_t2");
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<ExtendedStatDefinition>, defs,
        database_->ListExtendedStatisticsForTable(ctx, "es_t2"));
    ASSERT_EQ(defs.size(), 1U);
    EXPECT_EQ(defs[0].col_names, (std::vector<std::string>{"a", "b2"}));
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  const uint64_t ep_before_drop = database_->TableStatsEpoch("es_t2");
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "DROP STATISTICS s_ab;");
    RunSql(engine_.get(), &ctx, "DROP STATISTICS IF EXISTS s_ab;");
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<ExtendedStatDefinition>, defs,
        database_->ListExtendedStatisticsForTable(ctx, "es_t2"));
    EXPECT_TRUE(defs.empty());
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          database_->GetStatistics(ctx, "es_t2"));
    EXPECT_TRUE(st.ExtendedStats() == nullptr || st.ExtendedStats()->empty());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  EXPECT_GT(database_->TableStatsEpoch("es_t2"), ep_before_drop);

  // TEMP table extended statistics stay session-local (and rollback on abort).
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "CREATE TEMP TABLE es_tmp (p INT64, q INT64)");
    RunSql(engine_.get(), &ctx, "CREATE STATISTICS s_tmp ON p, q FROM es_tmp");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "DROP STATISTICS s_tmp");
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "DROP TABLE es_tmp");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
}

TEST_F(SqlEngineExtraTest, AnalyzeColumnListAndSampleOptions) {
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx,
           "CREATE TABLE ao_t (a INT64, b INT64, c INT64)");
    for (int64_t i = 1; i <= 100; ++i) {
      RunSql(engine_.get(), &ctx,
             "INSERT INTO ao_t VALUES (" + std::to_string(i) + ", " +
                 std::to_string(i % 10) + ", " + std::to_string(i % 5) + ")");
    }
    RunSql(engine_.get(), &ctx, "ANALYZE ao_t;");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx,
           "ANALYZE ao_t (a) WITH (SAMPLE_RATE = 0.5, SAMPLE_ROWS = 40);");
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          database_->GetStatistics(ctx, "ao_t"));
    EXPECT_TRUE(st.IsSampled());
    EXPECT_EQ(st.LayoutGeneration(), 0U);
    ASSERT_NE(st.RowSample(), nullptr);
    EXPECT_LE(st.RowSample()->size(), 40U);
    EXPECT_FALSE(st.Column(0).NormsExactUpper());
    EXPECT_TRUE(st.Column(1).IsMeasured());
    EXPECT_EQ(st.Column(1).Distinct(), 10U);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "ANALYZE ao_t TABLESAMPLE (25 PERCENT);");
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          database_->GetStatistics(ctx, "ao_t"));
    EXPECT_TRUE(st.IsSampled());
    EXPECT_EQ(st.LayoutGeneration(), 0U);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "ANALYZE ao_t WITH (FULL_SCAN = true);");
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          database_->GetStatistics(ctx, "ao_t"));
    EXPECT_FALSE(st.IsSampled());
    EXPECT_NE(st.LayoutGeneration(), 0U);
    EXPECT_TRUE(st.Column(0).IsNonDecreasing());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  // Subset ANALYZE after an insert updates `a`, preserves `b`, clears stale
  // proofs.
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "INSERT INTO ao_t VALUES (101, 99, 99)");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx, "ANALYZE ao_t (a);");
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          database_->GetStatistics(ctx, "ao_t"));
    EXPECT_FALSE(st.IsSampled());
    EXPECT_EQ(st.Rows(), 101U);
    EXPECT_EQ(st.LayoutGeneration(), 0U);
    EXPECT_EQ(st.Column(0).NonNullCount(), 101U);
    EXPECT_EQ(st.Column(1).NonNullCount(), 100U);
    EXPECT_FALSE(st.Column(1).IsNonDecreasing());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
}

TEST_F(SqlEngineExtraTest, PspBetweenMergesIntervalAndHandlesInvertedAndNull) {
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();
  const ScopeExit cleanup([] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    CurrentPspTemplates().Clear();
  });

  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup,
           "CREATE TABLE psp_rng (id INT64 PRIMARY KEY, k INT64)");
    std::string ins = "INSERT INTO psp_rng VALUES ";
    for (int i = 0; i < 200; ++i) {
      if (i > 0) ins += ", ";
      ins += "(" + std::to_string(i) + ", " + std::to_string(i) + ")";
    }
    RunSql(engine_.get(), &setup, ins);
    RunSql(engine_.get(), &setup, "ANALYZE psp_rng");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  TransactionContext ctx = database_->BeginReadOnlyContext();
  const std::string q_narrow =
      "SELECT id FROM psp_rng WHERE k BETWEEN 100 AND 100";
  const std::string q_wide =
      "SELECT id FROM psp_rng WHERE k BETWEEN 50 AND 150";
  const std::string q_inverted =
      "SELECT id FROM psp_rng WHERE k BETWEEN 150 AND 50";
  const uint64_t fills0 = PlanCacheStats().fills.load();

  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_narrow).size(), 1U);
  const SqlTemplate tpl = ExtractSqlTemplate(q_narrow);
  const std::string meta_key =
      PlanCacheKeyWithSettings(tpl.fingerprint, CurrentPlanOptToggleBits(),
                               PlanMemorySettings::Current());
  PspTemplateMeta* meta = CurrentPspTemplates().Find(meta_key);
  ASSERT_NE(meta, nullptr);
  ASSERT_EQ(meta->predicates.size(), 1U);
  EXPECT_EQ(meta->predicates[0].op, PspPredicateInfo::Op::kRange);

  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_wide).size(), 101U);
  EXPECT_TRUE(RunSql(engine_.get(), &ctx, q_inverted).empty());
  EXPECT_EQ(PlanCacheStats().fills.load(), fills0 + 3);
  EXPECT_EQ(meta->variant_buckets.size(), 3U);

  const uint64_t replays0 = PlanCacheStats().replays.load();
  EXPECT_EQ(RunSql(engine_.get(), &ctx,
                   "SELECT id FROM psp_rng WHERE k BETWEEN 120 AND 120")
                .size(),
            1U);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays0 + 1);

  const uint64_t replays_before_null = PlanCacheStats().replays.load();
  auto null_exec = engine_->PrepareParameterized(
      ctx, "SELECT id FROM psp_rng WHERE k BETWEEN $1 AND $2",
      {Value(int64_t{100}), Value()});
  ASSERT_TRUE(null_exec.HasValue()) << engine_->LastError();
  Row r;
  EXPECT_FALSE(null_exec.Value()->Next(&r, nullptr));
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_before_null);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, PspMultiTableSelfJoinLeftJoinAndContradiction) {
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();
  const ScopeExit cleanup([] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    CurrentPspTemplates().Clear();
  });

  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup,
           "CREATE TABLE psp_d (id INT64 PRIMARY KEY, grp INT64)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE psp_f (id INT64 PRIMARY KEY, d_id INT64)");
    std::string ins_d = "INSERT INTO psp_d VALUES ";
    std::string ins_f = "INSERT INTO psp_f VALUES ";
    for (int i = 0; i < 200; ++i) {
      if (i > 0) {
        ins_d += ", ";
        ins_f += ", ";
      }
      const int grp = (i < 190) ? 1 : (i - 188);
      ins_d += "(" + std::to_string(i) + ", " + std::to_string(grp) + ")";
      ins_f += "(" + std::to_string(i) + ", " + std::to_string(i) + ")";
    }
    RunSql(engine_.get(), &setup, ins_d);
    RunSql(engine_.get(), &setup, ins_f);
    RunSql(engine_.get(), &setup, "ANALYZE psp_d");
    RunSql(engine_.get(), &setup, "ANALYZE psp_f");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  TransactionContext ctx = database_->BeginReadOnlyContext();
  const std::string q_common =
      "SELECT f.id FROM psp_f f JOIN psp_d d ON f.d_id = d.id WHERE d.grp = 1";
  const std::string q_rare1 =
      "SELECT f.id FROM psp_f f JOIN psp_d d ON f.d_id = d.id WHERE d.grp = 2";
  const std::string q_rare2 =
      "SELECT f.id FROM psp_f f JOIN psp_d d ON f.d_id = d.id WHERE d.grp = 3";
  const uint64_t fills0 = PlanCacheStats().fills.load();

  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_common).size(), 190U);
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_rare1).size(), 1U);
  EXPECT_EQ(PlanCacheStats().fills.load(), fills0 + 2);

  const uint64_t replays0 = PlanCacheStats().replays.load();
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_rare2),
            std::vector<Row>({Row({Value(int64_t{191})})}));
  EXPECT_EQ(PlanCacheStats().replays.load(), replays0 + 1);
  EXPECT_EQ(PlanCacheStats().fills.load(), fills0 + 2);

  // Self-join distinguishes d1 vs d2 aliases.
  const std::string q_sj1 =
      "SELECT d1.id FROM psp_d d1 JOIN psp_d d2 ON d1.id = d2.id "
      "WHERE d1.grp = 2 AND d2.grp = 2";
  const std::string q_sj2 =
      "SELECT d1.id FROM psp_d d1 JOIN psp_d d2 ON d1.id = d2.id "
      "WHERE d1.grp = 2 AND d2.grp = 1";
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_sj1),
            std::vector<Row>({Row({Value(int64_t{190})})}));
  EXPECT_TRUE(RunSql(engine_.get(), &ctx, q_sj2).empty());
  const SqlTemplate sj_tpl = ExtractSqlTemplate(q_sj1);
  PspTemplateMeta* sj_meta = CurrentPspTemplates().Find(
      PlanCacheKeyWithSettings(sj_tpl.fingerprint, CurrentPlanOptToggleBits(),
                               PlanMemorySettings::Current()));
  if (sj_meta != nullptr && sj_meta->predicates.size() == 2U) {
    EXPECT_NE(sj_meta->predicates[0].relation_alias,
              sj_meta->predicates[1].relation_alias);
  }

  // LEFT JOIN preserves unmatched left rows across distinct ON/WHERE bindings.
  const std::string q_lj1 =
      "SELECT f.id, d.grp FROM psp_f f LEFT JOIN psp_d d "
      "ON f.d_id = d.id AND d.grp = 2 WHERE f.id = 0";
  const std::string q_lj2 =
      "SELECT f.id, d.grp FROM psp_f f LEFT JOIN psp_d d "
      "ON f.d_id = d.id AND d.grp = 2 WHERE f.id = 190";
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_lj1),
            std::vector<Row>({Row({Value(int64_t{0}), Value()})}));
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_lj2),
            std::vector<Row>({Row({Value(int64_t{190}), Value(int64_t{2})})}));

  // Folded contradiction on first call does not leak into second binding.
  const std::string q_c1 =
      "SELECT f.id FROM psp_f f JOIN psp_d d ON f.d_id = d.id "
      "WHERE d.grp = 2 AND d.grp = 3";
  const std::string q_c2 =
      "SELECT f.id FROM psp_f f JOIN psp_d d ON f.d_id = d.id "
      "WHERE d.grp = 2 AND d.grp = 2";
  EXPECT_TRUE(RunSql(engine_.get(), &ctx, q_c1).empty());
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q_c2),
            std::vector<Row>({Row({Value(int64_t{190})})}));
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       PspGroupByAndHavingParameterizedAndOrdinalExactOnly) {
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();
  const ScopeExit cleanup([] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    CurrentPspTemplates().Clear();
  });

  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup,
           "CREATE TABLE psp_g (id INT64 PRIMARY KEY, grp INT64, tag INT64)");
    std::string ins = "INSERT INTO psp_g VALUES ";
    for (int i = 0; i < 200; ++i) {
      if (i > 0) ins += ", ";
      const int tag = (i < 180) ? 1 : (i < 190 ? 2 : 3);
      const int grp = (tag == 1) ? 10 : (tag == 2 ? 20 : 30);
      ins += "(" + std::to_string(i) + ", " + std::to_string(grp) + ", " +
             std::to_string(tag) + ")";
    }
    RunSql(engine_.get(), &setup, ins);
    RunSql(engine_.get(), &setup, "ANALYZE psp_g");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  TransactionContext ctx = database_->BeginReadOnlyContext();
  const std::string q1 =
      "SELECT grp, COUNT(*) AS cnt FROM psp_g WHERE tag = 1 "
      "GROUP BY grp HAVING COUNT(*) > 5";
  const std::string q2 =
      "SELECT grp, COUNT(*) AS cnt FROM psp_g WHERE tag = 2 "
      "GROUP BY grp HAVING COUNT(*) > 5";
  const std::string q3 =
      "SELECT grp, COUNT(*) AS cnt FROM psp_g WHERE tag = 3 "
      "GROUP BY grp HAVING COUNT(*) > 5";
  const std::string q3_hi =
      "SELECT grp, COUNT(*) AS cnt FROM psp_g WHERE tag = 3 "
      "GROUP BY grp HAVING COUNT(*) > 50";
  const uint64_t fills0 = PlanCacheStats().fills.load();

  EXPECT_EQ(RunSql(engine_.get(), &ctx, q1),
            std::vector<Row>({Row({Value(int64_t{10}), Value(int64_t{180})})}));
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q2),
            std::vector<Row>({Row({Value(int64_t{20}), Value(int64_t{10})})}));
  EXPECT_EQ(PlanCacheStats().fills.load(), fills0 + 2);

  const uint64_t replays0 = PlanCacheStats().replays.load();
  EXPECT_EQ(RunSql(engine_.get(), &ctx, q3),
            std::vector<Row>({Row({Value(int64_t{30}), Value(int64_t{10})})}));
  EXPECT_TRUE(RunSql(engine_.get(), &ctx, q3_hi).empty());
  EXPECT_EQ(PlanCacheStats().replays.load(), replays0 + 2);
  EXPECT_EQ(PlanCacheStats().fills.load(), fills0 + 2);

  // GROUP BY 1 ordinal stays exact-only across differing literals.
  const std::string qo1 =
      "SELECT grp, COUNT(*) AS cnt FROM psp_g WHERE tag = 2 GROUP BY 1";
  const std::string qo2 =
      "SELECT grp, COUNT(*) AS cnt FROM psp_g WHERE tag = 3 GROUP BY 1";
  const uint64_t fills_ord = PlanCacheStats().fills.load();
  const uint64_t replays_ord = PlanCacheStats().replays.load();
  EXPECT_EQ(RunSql(engine_.get(), &ctx, qo1),
            std::vector<Row>({Row({Value(int64_t{20}), Value(int64_t{10})})}));
  EXPECT_EQ(RunSql(engine_.get(), &ctx, qo2),
            std::vector<Row>({Row({Value(int64_t{30}), Value(int64_t{10})})}));
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_ord);
  EXPECT_EQ(PlanCacheStats().fills.load(), fills_ord + 2);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       PspSkipsAutoSlottingDisjunctiveJoinAndGroupedPredicates) {
  {
    auto setup = database_->BeginContext();
    RunSql(engine_.get(), &setup,
           "CREATE TABLE psp_or_f (id INT64, d_id INT64, v DOUBLE)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE psp_or_d (id INT64, tag STRING, state STRING)");
    RunSql(engine_.get(), &setup,
           "INSERT INTO psp_or_d SELECT x, "
           "CASE MOD(x, 3) WHEN 0 THEN 'M' WHEN 1 THEN 'S' ELSE 'W' END, "
           "CASE MOD(x, 2) WHEN 0 THEN 'TX' ELSE 'CA' END "
           "FROM UNNEST(GENERATE_ARRAY(1, 60)) AS x");
    RunSql(engine_.get(), &setup,
           "INSERT INTO psp_or_f SELECT x, MOD(x, 60) + 1, "
           "CAST(MOD(x, 200) AS DOUBLE) "
           "FROM UNNEST(GENERATE_ARRAY(1, 300)) AS x");
    RunSql(engine_.get(), &setup, "ANALYZE psp_or_f");
    RunSql(engine_.get(), &setup, "ANALYZE psp_or_d");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();

  auto ctx = database_->BeginReadOnlyContext();
  const auto explain_text = [&](const std::string& sql) {
    std::string out;
    for (const Row& r : RunSql(engine_.get(), &ctx, "EXPLAIN " + sql)) {
      out += r[0].AsStringView();
      out += '\n';
    }
    return out;
  };
  const std::string grouped_q1 =
      "SELECT SUM(f.v) FROM psp_or_f f, psp_or_d d "
      "WHERE ((f.d_id = d.id AND d.tag = 'M' AND d.state IN ('TX', 'OH') "
      "AND f.v BETWEEN 100.0 AND 150.0) "
      "OR (f.d_id = d.id AND d.tag = 'S' AND d.state IN ('CA', 'NY') "
      "AND f.v BETWEEN 50.0 AND 100.0))";
  const std::string grouped_q2 =
      "SELECT SUM(f.v) FROM psp_or_f f, psp_or_d d "
      "WHERE ((f.d_id = d.id AND d.tag = 'W' AND d.state IN ('TX', 'OH') "
      "AND f.v BETWEEN 10.0 AND 40.0) "
      "OR (f.d_id = d.id AND d.tag = 'M' AND d.state IN ('CA', 'NY') "
      "AND f.v BETWEEN 160.0 AND 190.0))";
  const std::string join_q1 =
      "SELECT f.id FROM psp_or_f f, psp_or_d d "
      "WHERE ((f.d_id = d.id AND d.tag = 'M' AND f.v BETWEEN 100.0 AND 150.0) "
      "OR (f.d_id = d.id AND d.tag = 'S' AND f.v BETWEEN 50.0 AND 100.0))";
  const std::string join_q2 =
      "SELECT f.id FROM psp_or_f f, psp_or_d d "
      "WHERE ((f.d_id = d.id AND d.tag = 'W' AND f.v BETWEEN 10.0 AND 40.0) "
      "OR (f.d_id = d.id AND d.tag = 'M' AND f.v BETWEEN 160.0 AND 190.0))";

  for (const std::string& sql : {grouped_q1, join_q1}) {
    const std::string plan = explain_text(sql);
    EXPECT_NE(plan.find("HashJoin"), std::string::npos) << plan;
    EXPECT_EQ(plan.find("Cross Join"), std::string::npos) << plan;
  }

  const uint64_t replays0 = PlanCacheStats().replays.load();
  const auto g1 = RunSql(engine_.get(), &ctx, grouped_q1);
  const auto g2 = RunSql(engine_.get(), &ctx, grouped_q2);
  const auto j1 = RunSql(engine_.get(), &ctx, join_q1);
  const auto j2 = RunSql(engine_.get(), &ctx, join_q2);
  ASSERT_EQ(g1.size(), 1U);
  ASSERT_EQ(g2.size(), 1U);
  EXPECT_FALSE(j1.empty());
  EXPECT_FALSE(j2.empty());
  EXPECT_EQ(PlanCacheStats().replays.load(), replays0);

  // Also verify single-table grouped OR stays unslotted / exact-only.
  const std::string sg1 =
      "SELECT COUNT(*) FROM psp_or_d WHERE tag = 'M' OR tag = 'S'";
  const std::string sg2 =
      "SELECT COUNT(*) FROM psp_or_d WHERE tag = 'W' OR tag = 'Z'";
  EXPECT_EQ(RunSql(engine_.get(), &ctx, sg1),
            (std::vector<Row>{Row({Value(int64_t{40})})}));
  EXPECT_EQ(RunSql(engine_.get(), &ctx, sg2),
            (std::vector<Row>{Row({Value(int64_t{20})})}));
  EXPECT_EQ(PlanCacheStats().replays.load(), replays0);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       LogicalPlanBuilderSingleMemoUnnestSetOpAndGroupedWindow) {
  {
    auto setup = database_->BeginContext();
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lpb_cust (id INT64 PRIMARY KEY, region STRING NOT "
           "NULL, tier STRING NOT NULL)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lpb_ord (id INT64 PRIMARY KEY, cust_id INT64 NOT "
           "NULL, amt INT64 NOT NULL)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lpb_u (id INT64 PRIMARY KEY, tags ARRAY<INT64>)");
    RunSql(engine_.get(), &setup, "CREATE TABLE lpb_s1 (k INT64)");
    RunSql(engine_.get(), &setup, "CREATE TABLE lpb_s2 (k INT64)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lpb_gw_col (k INT64, __gw_agg_0 INT64)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lpb_tier (tier STRING PRIMARY KEY, mult INT64 NOT "
           "NULL)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lpb_hav (a INT64 NOT NULL, b INT64 NOT NULL)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lpb_struct AS "
           "SELECT 1 AS id, "
           "STRUCT(STRUCT([10, 20] AS arr) AS inner_s) AS s, "
           "99 AS extra "
           "UNION ALL "
           "SELECT 2 AS id, "
           "STRUCT(STRUCT([30] AS arr) AS inner_s) AS s, "
           "88 AS extra");
    RunSql(engine_.get(), &setup,
           "INSERT INTO lpb_cust VALUES "
           "(1, 'east', 'a'), (2, 'west', 'a'), (3, 'north', 'b'), "
           "(4, 'south', 'b')");
    RunSql(engine_.get(), &setup,
           "INSERT INTO lpb_ord VALUES "
           "(10, 1, 20), (11, 1, 30), (12, 2, 40), (13, 3, 10)");
    RunSql(engine_.get(), &setup,
           "INSERT INTO lpb_u VALUES (1, [10, 20]), (2, [20, 30])");
    RunSql(engine_.get(), &setup,
           "INSERT INTO lpb_s1 VALUES (1), (2), (2), (NULL)");
    RunSql(engine_.get(), &setup, "INSERT INTO lpb_s2 VALUES (2), (3), (NULL)");
    RunSql(engine_.get(), &setup,
           "INSERT INTO lpb_gw_col VALUES (1, 7), (1, 3), (2, 5)");
    RunSql(engine_.get(), &setup,
           "INSERT INTO lpb_tier VALUES ('a', 2), ('b', 3)");
    RunSql(engine_.get(), &setup,
           "INSERT INTO lpb_hav VALUES (0, 10), (0, 20), (2, 5)");
    RunSql(engine_.get(), &setup, "ANALYZE lpb_cust");
    RunSql(engine_.get(), &setup, "ANALYZE lpb_ord");
    RunSql(engine_.get(), &setup, "ANALYZE lpb_u");
    RunSql(engine_.get(), &setup, "ANALYZE lpb_s1");
    RunSql(engine_.get(), &setup, "ANALYZE lpb_s2");
    RunSql(engine_.get(), &setup, "ANALYZE lpb_tier");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  auto explain_text = [&](TransactionContext& ctx, const std::string& sql) {
    std::string out;
    for (const Row& r : RunSql(engine_.get(), &ctx, "EXPLAIN " + sql)) {
      out += r[0].AsString();
      out.push_back('\n');
    }
    return out;
  };

  auto ctx = database_->BeginReadOnlyContext();
  const auto unnest_rows =
      RunSql(engine_.get(), &ctx,
             "SELECT DISTINCT t FROM lpb_u, UNNEST(lpb_u.tags) AS t "
             "ORDER BY t DESC LIMIT 2");
  const auto unnest_empty =
      RunSql(engine_.get(), &ctx,
             "SELECT lpb_u.id, t FROM lpb_u, UNNEST(lpb_u.tags) AS t "
             "ORDER BY lpb_u.id LIMIT 0");
  const auto unnest_dotted_qual =
      RunSql(engine_.get(), &ctx,
             "SELECT id, e FROM lpb_struct t, t.s.inner_s.arr e "
             "WHERE id = 1 ORDER BY id, e");
  const auto unnest_dotted_unqual =
      RunSql(engine_.get(), &ctx,
             "SELECT id, e FROM lpb_struct, s.inner_s.arr e "
             "WHERE id = 1 ORDER BY id, e");
  auto dup_alias = engine_->Execute(
      ctx, "SELECT t FROM lpb_u, lpb_u, UNNEST(lpb_u.tags) AS t");

  const std::string union_sql =
      "SELECT k FROM lpb_s1 UNION DISTINCT SELECT k FROM lpb_s2 ORDER BY k";
  const std::string inter_sql =
      "SELECT k FROM lpb_s1 INTERSECT DISTINCT SELECT k FROM lpb_s2 ORDER BY k";
  const std::string except_sql =
      "SELECT k FROM lpb_s1 EXCEPT DISTINCT SELECT k FROM lpb_s2 ORDER BY k";
  const std::string self_inter_sql =
      "SELECT k FROM lpb_s1 INTERSECT DISTINCT SELECT k FROM lpb_s1 ORDER BY k";
  const std::string ties_sql =
      "SELECT k FROM lpb_s1 UNION ALL SELECT k FROM lpb_s2 "
      "WHERE k IS NOT NULL ORDER BY k ASC FETCH FIRST 3 ROWS WITH TIES";
  const std::string union_plan = explain_text(ctx, union_sql);
  const std::string inter_plan = explain_text(ctx, inter_sql);
  const auto union_rows = RunSql(engine_.get(), &ctx, union_sql);
  const auto inter_rows = RunSql(engine_.get(), &ctx, inter_sql);
  const auto except_rows = RunSql(engine_.get(), &ctx, except_sql);
  const auto self_inter_rows = RunSql(engine_.get(), &ctx, self_inter_sql);
  const auto ties_rows = RunSql(engine_.get(), &ctx, ties_sql);
  const auto mixed_union =
      RunSql(engine_.get(), &ctx,
             "SELECT 1 AS v UNION DISTINCT SELECT 1.5 AS v ORDER BY v");
  const auto dup_setop_ord_asc =
      RunSql(engine_.get(), &ctx,
             "SELECT 2 AS a, 1 AS a UNION DISTINCT SELECT 1, 2 ORDER BY 2 ASC");
  const auto dup_setop_ord_desc = RunSql(
      engine_.get(), &ctx,
      "SELECT 2 AS a, 1 AS a UNION DISTINCT SELECT 1, 2 ORDER BY 2 DESC");

  const std::string gw_sql =
      "SELECT c.region, c.tier, SUM(o.amt) AS total_amt, "
      "ROW_NUMBER() OVER (ORDER BY SUM(o.amt) DESC, c.region ASC) AS rn, "
      "SUM(SUM(o.amt)) OVER (PARTITION BY c.tier) AS tier_sum "
      "FROM lpb_cust c JOIN lpb_ord o ON c.id = o.cust_id "
      "GROUP BY c.region, c.tier "
      "HAVING total_amt >= 10 "
      "QUALIFY rn <= 2 "
      "ORDER BY rn ASC";
  const std::string gw_plan = explain_text(ctx, gw_sql);
  const auto gw_rows = RunSql(engine_.get(), &ctx, gw_sql);
  const std::string gw_left_sql =
      "SELECT c.region, COUNT(o.id) AS cnt, "
      "RANK() OVER (ORDER BY COUNT(o.id) DESC) AS rnk "
      "FROM lpb_cust c LEFT JOIN lpb_ord o ON c.id = o.cust_id "
      "GROUP BY c.region ORDER BY c.region";
  const std::string gw_left_plan = explain_text(ctx, gw_left_sql);
  const auto gw_left_rows = RunSql(engine_.get(), &ctx, gw_left_sql);
  const auto gw_global_rows =
      RunSql(engine_.get(), &ctx,
             "SELECT SUM(amt) AS s, ROW_NUMBER() OVER () AS rn FROM lpb_ord");
  const auto gw_hidden_ord = RunSql(
      engine_.get(), &ctx,
      "SELECT c.region FROM lpb_cust c JOIN lpb_ord o ON c.id = o.cust_id "
      "GROUP BY c.region "
      "ORDER BY ROW_NUMBER() OVER (ORDER BY SUM(o.amt) DESC) LIMIT 2");
  const auto gw_col_collision = RunSql(engine_.get(), &ctx,
                                       "SELECT k, SUM(__gw_agg_0) AS s, "
                                       "ROW_NUMBER() OVER (ORDER BY k) AS rn "
                                       "FROM lpb_gw_col GROUP BY k ORDER BY k");
  const auto gw_count_distinct =
      RunSql(engine_.get(), &ctx,
             "SELECT c.tier, COUNT(DISTINCT o.cust_id) AS dc, "
             "ROW_NUMBER() OVER (ORDER BY c.tier) AS rn "
             "FROM lpb_cust c JOIN lpb_ord o ON c.id = o.cust_id "
             "GROUP BY c.tier ORDER BY c.tier");
  const std::string gw_comma_sql =
      "SELECT c.region, SUM(o.amt * t.mult) AS wsum, "
      "ROW_NUMBER() OVER (ORDER BY SUM(o.amt * t.mult) DESC) AS rn "
      "FROM lpb_tier t, lpb_ord o, lpb_cust c "
      "WHERE o.cust_id = c.id AND c.tier = t.tier "
      "GROUP BY c.region ORDER BY rn";
  const std::string gw_comma_plan = explain_text(ctx, gw_comma_sql);
  const auto gw_comma_rows = RunSql(engine_.get(), &ctx, gw_comma_sql);
  const std::string gw_dup_ord_sql =
      "SELECT c.tier AS x, c.region AS x, SUM(o.amt) AS s, "
      "ROW_NUMBER() OVER (ORDER BY SUM(o.amt) DESC) AS rn "
      "FROM lpb_cust c JOIN lpb_ord o ON c.id = o.cust_id "
      "GROUP BY c.tier, c.region ORDER BY 2 DESC";
  const std::string gw_dup_ord_plan = explain_text(ctx, gw_dup_ord_sql);
  const auto gw_dup_ord_rows = RunSql(engine_.get(), &ctx, gw_dup_ord_sql);
  const std::string gw_dup_hid_sql =
      "SELECT c.tier AS x, c.region AS x, SUM(o.amt) AS s, "
      "ROW_NUMBER() OVER (ORDER BY SUM(o.amt) DESC) AS rn "
      "FROM lpb_cust c JOIN lpb_ord o ON c.id = o.cust_id "
      "GROUP BY c.tier, c.region ORDER BY SUM(o.amt) + 1 ASC";
  const std::string gw_dup_hid_plan = explain_text(ctx, gw_dup_hid_sql);
  const auto gw_dup_hid_rows = RunSql(engine_.get(), &ctx, gw_dup_hid_sql);
  const auto gw_dollar_alias_rows =
      RunSql(engine_.get(), &ctx,
             "SELECT c.tier AS `$gw_vis_0`, SUM(o.amt) AS s, "
             "ROW_NUMBER() OVER (ORDER BY SUM(o.amt) DESC) AS rn "
             "FROM lpb_cust c JOIN lpb_ord o ON c.id = o.cust_id "
             "GROUP BY c.tier ORDER BY SUM(o.amt) + 1 ASC");
  const auto gw_col0_alias_rows =
      RunSql(engine_.get(), &ctx,
             "SELECT c.tier || '', c.region AS `$col0`, SUM(o.amt) AS s, "
             "ROW_NUMBER() OVER (ORDER BY SUM(o.amt) DESC) AS rn "
             "FROM lpb_cust c JOIN lpb_ord o ON c.id = o.cust_id "
             "GROUP BY c.tier, c.region ORDER BY 2 DESC");
  const std::string gw_hav_shadow_sql =
      "SELECT a + 1 AS a, SUM(b) AS s, "
      "ROW_NUMBER() OVER (ORDER BY SUM(b) DESC) AS rn "
      "FROM lpb_hav GROUP BY a HAVING SUM(a) > 0 ORDER BY rn";
  const std::string gw_hav_shadow_plan = explain_text(ctx, gw_hav_shadow_sql);
  const auto gw_hav_shadow_rows =
      RunSql(engine_.get(), &ctx, gw_hav_shadow_sql);
  const std::string gw_qual_shadow_sql =
      "SELECT a + 1 AS a, SUM(b) AS s, "
      "ROW_NUMBER() OVER (ORDER BY SUM(b) DESC) AS rn "
      "FROM lpb_hav GROUP BY a QUALIFY SUM(a) > 0 ORDER BY rn";
  const auto gw_qual_shadow_rows =
      RunSql(engine_.get(), &ctx, gw_qual_shadow_sql);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  EXPECT_EQ(unnest_rows, (std::vector<Row>{Row({Value(int64_t{30})}),
                                           Row({Value(int64_t{20})})}));
  EXPECT_TRUE(unnest_empty.empty());
  EXPECT_EQ(unnest_dotted_qual,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                              Row({Value(int64_t{1}), Value(int64_t{20})})}));
  EXPECT_EQ(unnest_dotted_unqual,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                              Row({Value(int64_t{1}), Value(int64_t{20})})}));
  EXPECT_FALSE(dup_alias.HasValue());

  EXPECT_NE(union_plan.find("Applied rules:"), std::string::npos) << union_plan;
  // Both branches project neutral column `k`, so setop_to_existence_join wraps
  // them in disjoint kCteConsumer aliases before emitting SemiJoin/AntiJoin
  // (cost-based selection may still keep SetOperation on tiny inputs).
  EXPECT_NE(inter_plan.find("setop_to_existence_join"), std::string::npos)
      << inter_plan;
  EXPECT_EQ(
      union_rows,
      (std::vector<Row>{Row({Value()}), Row({Value(int64_t{1})}),
                        Row({Value(int64_t{2})}), Row({Value(int64_t{3})})}));
  EXPECT_EQ(inter_rows,
            (std::vector<Row>{Row({Value()}), Row({Value(int64_t{2})})}));
  EXPECT_EQ(except_rows, (std::vector<Row>{Row({Value(int64_t{1})})}));
  EXPECT_EQ(self_inter_rows,
            (std::vector<Row>{Row({Value()}), Row({Value(int64_t{1})}),
                              Row({Value(int64_t{2})})}));
  EXPECT_EQ(ties_rows, (std::vector<Row>{
                           Row({Value()}), Row({Value(int64_t{1})}),
                           Row({Value(int64_t{2})}), Row({Value(int64_t{2})}),
                           Row({Value(int64_t{2})})}));
  EXPECT_EQ(mixed_union,
            (std::vector<Row>{Row({Value(1.0)}), Row({Value(1.5)})}));
  EXPECT_EQ(dup_setop_ord_asc,
            (std::vector<Row>{Row({Value(int64_t{2}), Value(int64_t{1})}),
                              Row({Value(int64_t{1}), Value(int64_t{2})})}));
  EXPECT_EQ(dup_setop_ord_desc,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{2})}),
                              Row({Value(int64_t{2}), Value(int64_t{1})})}));

  EXPECT_EQ(gw_plan.find("__tinylamb_agg_win"), std::string::npos) << gw_plan;
  EXPECT_EQ(gw_plan.find("__tinylamb_wg"), std::string::npos) << gw_plan;
  EXPECT_NE(gw_plan.find("Window"), std::string::npos) << gw_plan;
  EXPECT_NE(gw_plan.find("Aggregate"), std::string::npos) << gw_plan;
  EXPECT_EQ(gw_rows, (std::vector<Row>{
                         Row({Value("east"), Value("a"), Value(int64_t{50}),
                              Value(int64_t{1}), Value(int64_t{90})}),
                         Row({Value("west"), Value("a"), Value(int64_t{40}),
                              Value(int64_t{2}), Value(int64_t{90})})}));
  EXPECT_EQ(gw_left_plan.find("__tinylamb_agg_win"), std::string::npos)
      << gw_left_plan;
  EXPECT_EQ(gw_left_plan.find("__tinylamb_wg"), std::string::npos)
      << gw_left_plan;
  EXPECT_EQ(gw_left_rows,
            (std::vector<Row>{
                Row({Value("east"), Value(int64_t{2}), Value(int64_t{1})}),
                Row({Value("north"), Value(int64_t{1}), Value(int64_t{2})}),
                Row({Value("south"), Value(int64_t{0}), Value(int64_t{4})}),
                Row({Value("west"), Value(int64_t{1}), Value(int64_t{2})})}));
  EXPECT_EQ(gw_global_rows,
            (std::vector<Row>{Row({Value(int64_t{100}), Value(int64_t{1})})}));
  EXPECT_EQ(gw_hidden_ord,
            (std::vector<Row>{Row({Value("east")}), Row({Value("west")})}));
  EXPECT_EQ(
      gw_col_collision,
      (std::vector<Row>{
          Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{1})}),
          Row({Value(int64_t{2}), Value(int64_t{5}), Value(int64_t{2})})}));
  EXPECT_EQ(gw_count_distinct,
            (std::vector<Row>{
                Row({Value("a"), Value(int64_t{2}), Value(int64_t{1})}),
                Row({Value("b"), Value(int64_t{1}), Value(int64_t{2})})}));
  EXPECT_EQ(gw_comma_plan.find("CrossJoin"), std::string::npos)
      << gw_comma_plan;
  EXPECT_EQ(gw_comma_plan.find("NestedLoopJoin"), std::string::npos)
      << gw_comma_plan;
  EXPECT_EQ(gw_comma_plan.find("__tinylamb_agg_win"), std::string::npos)
      << gw_comma_plan;
  EXPECT_EQ(gw_comma_rows,
            (std::vector<Row>{
                Row({Value("east"), Value(int64_t{100}), Value(int64_t{1})}),
                Row({Value("west"), Value(int64_t{80}), Value(int64_t{2})}),
                Row({Value("north"), Value(int64_t{30}), Value(int64_t{3})})}));
  EXPECT_EQ(gw_dup_ord_plan.find("__tinylamb_agg_win"), std::string::npos)
      << gw_dup_ord_plan;
  EXPECT_EQ(gw_dup_ord_plan.find("__tinylamb_wg"), std::string::npos)
      << gw_dup_ord_plan;
  EXPECT_EQ(gw_dup_ord_rows,
            (std::vector<Row>{Row({Value("a"), Value("west"),
                                   Value(int64_t{40}), Value(int64_t{2})}),
                              Row({Value("b"), Value("north"),
                                   Value(int64_t{10}), Value(int64_t{3})}),
                              Row({Value("a"), Value("east"),
                                   Value(int64_t{50}), Value(int64_t{1})})}));
  EXPECT_EQ(gw_dup_hid_plan.find("__tinylamb_agg_win"), std::string::npos)
      << gw_dup_hid_plan;
  EXPECT_EQ(gw_dup_hid_plan.find("__tinylamb_wg"), std::string::npos)
      << gw_dup_hid_plan;
  EXPECT_EQ(gw_dup_hid_rows,
            (std::vector<Row>{Row({Value("b"), Value("north"),
                                   Value(int64_t{10}), Value(int64_t{3})}),
                              Row({Value("a"), Value("west"),
                                   Value(int64_t{40}), Value(int64_t{2})}),
                              Row({Value("a"), Value("east"),
                                   Value(int64_t{50}), Value(int64_t{1})})}));
  EXPECT_EQ(gw_dollar_alias_rows,
            (std::vector<Row>{
                Row({Value("b"), Value(int64_t{10}), Value(int64_t{2})}),
                Row({Value("a"), Value(int64_t{90}), Value(int64_t{1})})}));
  EXPECT_EQ(gw_col0_alias_rows,
            (std::vector<Row>{Row({Value("a"), Value("west"),
                                   Value(int64_t{40}), Value(int64_t{2})}),
                              Row({Value("b"), Value("north"),
                                   Value(int64_t{10}), Value(int64_t{3})}),
                              Row({Value("a"), Value("east"),
                                   Value(int64_t{50}), Value(int64_t{1})})}));
  EXPECT_EQ(gw_hav_shadow_plan.find("__tinylamb_agg_win"), std::string::npos)
      << gw_hav_shadow_plan;
  EXPECT_EQ(gw_hav_shadow_plan.find("__tinylamb_wg"), std::string::npos)
      << gw_hav_shadow_plan;
  EXPECT_EQ(gw_hav_shadow_rows,
            (std::vector<Row>{Row(
                {Value(int64_t{3}), Value(int64_t{5}), Value(int64_t{1})})}));
  EXPECT_EQ(gw_qual_shadow_rows,
            (std::vector<Row>{Row(
                {Value(int64_t{3}), Value(int64_t{5}), Value(int64_t{2})})}));
}

TEST_F(SqlEngineExtraTest, LogicalPlanBuilderOrcaCteSingleMemoAndEdgeCases) {
  TransactionContext ctx = database_->BeginContext();
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE lpb_cte_t ("
         "k INT64 PRIMARY KEY, g INT64 NOT NULL, v INT64 NOT NULL)");
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE lpb_cte_r ("
         "k INT64 PRIMARY KEY, label STRING NOT NULL)");
  std::string ins_t = "INSERT INTO lpb_cte_t VALUES ";
  for (int i = 1; i <= 40; ++i) {
    if (i > 1) ins_t += ", ";
    ins_t += "(" + std::to_string(i) + ", " + std::to_string(i % 4) + ", " +
             std::to_string(i * 10) + ")";
  }
  RunSql(engine_.get(), &ctx, ins_t);
  RunSql(engine_.get(), &ctx,
         "INSERT INTO lpb_cte_r VALUES (1, 'one'), (2, 'two')");
  RunSql(engine_.get(), &ctx, "ANALYZE lpb_cte_t");
  RunSql(engine_.get(), &ctx, "ANALYZE lpb_cte_r");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  TransactionContext rctx = database_->BeginReadOnlyContext();
  auto explain_of = [&](const std::string& sql) {
    std::string out;
    for (const Row& r : RunSql(engine_.get(), &rctx, "EXPLAIN " + sql)) {
      out.append(r[0].type == ValueType::kVarChar ? r[0].AsStringView()
                                                  : r[0].AsString());
      out.push_back('\n');
    }
    return out;
  };

  const std::vector<Row> dead_rows =
      RunSql(engine_.get(), &rctx,
             "WITH dead AS (SELECT k, DIV(1, 0) AS boom FROM lpb_cte_t) "
             "SELECT k FROM lpb_cte_t WHERE k = 2");
  const std::string inline_sql =
      "WITH c AS (SELECT k, g, v FROM lpb_cte_t) "
      "SELECT c1.k, c2.v FROM c c1 JOIN c c2 ON c1.g = c2.g "
      "WHERE c1.k = 1 AND c2.k = 5";
  const std::string inline_plan = explain_of(inline_sql);
  const std::vector<Row> inline_rows = RunSql(engine_.get(), &rctx, inline_sql);
  const std::string throw_sql =
      "WITH c AS (SELECT k, DIV(100, v) AS q FROM lpb_cte_t WHERE k <= 20) "
      "SELECT c1.k, c2.q FROM c c1 JOIN c c2 ON c1.k = c2.k "
      "WHERE c1.k = 1 OR c2.k = 2 ORDER BY c1.k";
  const std::string throw_plan = explain_of(throw_sql);
  const std::vector<Row> throw_rows = RunSql(engine_.get(), &rctx, throw_sql);
  const std::vector<Row> alias_rows = RunSql(
      engine_.get(), &rctx,
      "WITH c1 AS (SELECT t.k AS k FROM lpb_cte_t t WHERE t.k <= 2), "
      "     c2 AS (SELECT t.k AS k, t.v AS v FROM lpb_cte_t t WHERE t.k <= 3) "
      "SELECT t.k, c2.v FROM lpb_cte_t t JOIN c1 ON t.k = c1.k "
      "JOIN c2 ON t.k = c2.k ORDER BY t.k");
  const std::string shadow_sql =
      "WITH base AS (SELECT k, v FROM lpb_cte_t WHERE k <= 2), "
      "     lpb_cte_r AS (SELECT k AS id, v * 2 AS doubled FROM base) "
      "SELECT * FROM lpb_cte_r ORDER BY id";
  StatusOr<Executor> shadow_exec = engine_->Prepare(rctx, shadow_sql);
  ASSERT_TRUE(shadow_exec.HasValue()) << engine_->LastError();
  const std::vector<std::string> shadow_cols = engine_->ResultColumnNames();
  std::vector<Row> shadow_rows;
  Row srow;
  while (shadow_exec.Value()->Next(&srow, nullptr)) {
    shadow_rows.push_back(srow);
  }
  const std::vector<Row> lj_rows =
      RunSql(engine_.get(), &rctx,
             "WITH j AS ("
             "  SELECT l.k AS k, r.label AS label "
             "  FROM lpb_cte_t l LEFT JOIN lpb_cte_r r ON l.k = r.k "
             "  WHERE l.k <= 3"
             ") SELECT k FROM j WHERE label IS NULL");
  const std::string gw_sql =
      "WITH src AS (SELECT k, g, v FROM lpb_cte_t WHERE k <= 8) "
      "SELECT g, SUM(v) AS sv, "
      "       ROW_NUMBER() OVER (ORDER BY SUM(v) DESC, g ASC) AS rn "
      "FROM src GROUP BY g QUALIFY rn <= 2 ORDER BY rn";
  const std::string gw_plan = explain_of(gw_sql);
  const std::vector<Row> gw_rows = RunSql(engine_.get(), &rctx, gw_sql);
  const std::vector<Row> union_rows =
      RunSql(engine_.get(), &rctx,
             "WITH u AS ("
             "  SELECT k FROM lpb_cte_t WHERE k = 1 "
             "  UNION ALL "
             "  SELECT k FROM lpb_cte_t WHERE k = 3"
             ") SELECT k FROM u ORDER BY k");
  const std::vector<Row> dup_rows =
      RunSql(engine_.get(), &rctx,
             "WITH d AS (SELECT k AS x, v AS x FROM lpb_cte_t WHERE k = 1) "
             "SELECT COUNT(*) FROM d");
  const std::vector<Row> sub_rows = RunSql(
      engine_.get(), &rctx,
      "WITH c AS (SELECT k, v FROM lpb_cte_t WHERE k <= 4) "
      "SELECT sub.k FROM (SELECT k FROM c WHERE k >= 3) sub ORDER BY sub.k");
  const std::vector<Row> empty_agg_rows =
      RunSql(engine_.get(), &rctx,
             "WITH e AS (SELECT k, v FROM lpb_cte_t WHERE k < 0) "
             "SELECT COUNT(*), SUM(v) FROM e");
  const std::vector<Row> setop_tail_rows =
      RunSql(engine_.get(), &rctx,
             "WITH c AS (SELECT k FROM lpb_cte_t WHERE k <= 5) "
             "SELECT k FROM c WHERE k <= 3 "
             "UNION "
             "SELECT k FROM c WHERE k >= 2 "
             "ORDER BY 1 DESC LIMIT 2 OFFSET 1");
  const std::vector<Row> limit0_join_rows =
      RunSql(engine_.get(), &rctx,
             "WITH c AS (SELECT k, v FROM lpb_cte_t WHERE k <= 10) "
             "SELECT c1.k, c2.v FROM c c1 JOIN c c2 ON c1.k = c2.k LIMIT 0");

  EXPECT_EQ(dead_rows, (std::vector<Row>{Row({Value(int64_t{2})})}));
  EXPECT_NE(inline_plan.find("cte_inline_consumer"), std::string::npos)
      << inline_plan;
  EXPECT_EQ(inline_plan.find("SharedCteScan"), std::string::npos)
      << inline_plan;
  EXPECT_EQ(inline_rows,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{50})})}));
  EXPECT_NE(throw_plan.find("SharedCteScan"), std::string::npos) << throw_plan;
  EXPECT_EQ(throw_rows,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                              Row({Value(int64_t{2}), Value(int64_t{5})})}));
  EXPECT_EQ(alias_rows,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                              Row({Value(int64_t{2}), Value(int64_t{20})})}));
  EXPECT_EQ(shadow_cols, (std::vector<std::string>{"id", "doubled"}));
  EXPECT_EQ(shadow_rows,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{20})}),
                              Row({Value(int64_t{2}), Value(int64_t{40})})}));
  EXPECT_EQ(lj_rows, (std::vector<Row>{Row({Value(int64_t{3})})}));
  EXPECT_EQ(gw_plan.find("__tinylamb_agg_win"), std::string::npos) << gw_plan;
  EXPECT_EQ(gw_plan.find("__tinylamb_wg"), std::string::npos) << gw_plan;
  EXPECT_EQ(
      gw_rows,
      (std::vector<Row>{
          Row({Value(int64_t{0}), Value(int64_t{120}), Value(int64_t{1})}),
          Row({Value(int64_t{3}), Value(int64_t{100}), Value(int64_t{2})}),
      }));
  EXPECT_EQ(union_rows, (std::vector<Row>{Row({Value(int64_t{1})}),
                                          Row({Value(int64_t{3})})}));
  EXPECT_EQ(dup_rows, (std::vector<Row>{Row({Value(int64_t{1})})}));
  EXPECT_EQ(sub_rows, (std::vector<Row>{Row({Value(int64_t{3})}),
                                        Row({Value(int64_t{4})})}));
  ASSERT_EQ(empty_agg_rows.size(), 1U);
  EXPECT_EQ(empty_agg_rows[0], Row({Value(int64_t{0}), Value()}));
  EXPECT_EQ(setop_tail_rows, (std::vector<Row>{Row({Value(int64_t{4})}),
                                               Row({Value(int64_t{3})})}));
  EXPECT_TRUE(limit0_join_rows.empty());
}

TEST_F(SqlEngineExtraTest,
       LogicalSelectCoversDistinctAggSetOpsRollupAndDerivedUnionPushdown) {
  TransactionContext ctx = database_->BeginContext();
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE lss_f (id INT64 PRIMARY KEY, d_id INT64 NOT NULL, "
         "d2_id INT64 NOT NULL, a INT64 NOT NULL, b INT64 NOT NULL, "
         "v INT64 NOT NULL)");
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE lss_d (id INT64 PRIMARY KEY, cat INT64 NOT NULL)");
  RunSql(engine_.get(), &ctx,
         "INSERT INTO lss_f VALUES "
         "(1, 10, 1, 0, 5, 50), (2, 10, 1, 0, 6, 60), (3, 10, 2, 1, 5, 950), "
         "(4, 20, 1, 0, 7, 990), (5, 20, 2, 0, 7, 40), (6, 30, 1, 2, 8, 920)");
  RunSql(engine_.get(), &ctx,
         "INSERT INTO lss_d VALUES (10, 0), (20, 1), (30, 1)");
  RunSql(engine_.get(), &ctx, "ANALYZE lss_f");
  RunSql(engine_.get(), &ctx, "ANALYZE lss_d");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  TransactionContext rctx = database_->BeginReadOnlyContext();
  auto explain_of = [&](const std::string& sql) {
    std::string out;
    for (const Row& r : RunSql(engine_.get(), &rctx, "EXPLAIN " + sql)) {
      out.append(r[0].type == ValueType::kVarChar ? r[0].AsStringView()
                                                  : r[0].AsString());
      out.push_back('\n');
    }
    return out;
  };

  const std::string distinct_agg_sql =
      "SELECT d_id, COUNT(DISTINCT a), COUNT(DISTINCT b) "
      "FROM lss_f GROUP BY d_id ORDER BY d_id";
  const std::string distinct_agg_plan = explain_of(distinct_agg_sql);
  const std::vector<Row> distinct_agg_rows =
      RunSql(engine_.get(), &rctx, distinct_agg_sql);
  const std::string except_sql =
      "SELECT d_id FROM lss_f WHERE a = 0 "
      "EXCEPT DISTINCT "
      "SELECT id FROM lss_d WHERE cat = 1 ORDER BY 1";
  const std::string except_plan = explain_of(except_sql);
  const std::vector<Row> except_rows = RunSql(engine_.get(), &rctx, except_sql);
  const std::string prec_sql =
      "SELECT id FROM lss_d WHERE id = 10 "
      "UNION ALL "
      "SELECT id FROM lss_d WHERE id = 20 "
      "INTERSECT "
      "SELECT id FROM lss_d WHERE id = 30 ORDER BY 1";
  const std::vector<Row> prec_rows = RunSql(engine_.get(), &rctx, prec_sql);
  const std::string rollup_sql =
      "SELECT a, d2_id, SUM(v) FROM lss_f GROUP BY ROLLUP(a, d2_id)";
  const std::string rollup_plan = explain_of(rollup_sql);
  const std::vector<Row> rollup_rows = RunSql(engine_.get(), &rctx, rollup_sql);
  const std::string push_sql =
      "SELECT id FROM ("
      "  SELECT id, a FROM lss_f WHERE v < 100 "
      "  UNION ALL "
      "  SELECT id, a FROM lss_f WHERE v > 900"
      ") u WHERE u.a = 0 ORDER BY id";
  const std::string push_plan = explain_of(push_sql);
  const std::vector<Row> push_rows = RunSql(engine_.get(), &rctx, push_sql);
  const std::string safe_sql =
      "SELECT id FROM ("
      "  SELECT id, DIV(10, a) AS q FROM lss_f WHERE v < 100 "
      "  UNION ALL "
      "  SELECT id, DIV(10, a) AS q FROM lss_f WHERE v > 900"
      ") u WHERE u.q = 10";
  const std::string safe_plan = explain_of(safe_sql);
  const std::string null_union_sql =
      "SELECT a, CAST(NULL AS INT64) AS n FROM lss_f WHERE id = 1 "
      "UNION ALL "
      "SELECT NULL, v FROM lss_f WHERE id = 2";
  const std::vector<Row> null_union_rows =
      RunSql(engine_.get(), &rctx, null_union_sql);

  EXPECT_EQ(distinct_agg_plan.find("GroupedPipeline"), std::string::npos)
      << distinct_agg_plan;
  EXPECT_EQ(distinct_agg_rows,
            (std::vector<Row>{
                Row({Value(int64_t{10}), Value(int64_t{2}), Value(int64_t{2})}),
                Row({Value(int64_t{20}), Value(int64_t{1}), Value(int64_t{1})}),
                Row({Value(int64_t{30}), Value(int64_t{1}), Value(int64_t{1})}),
            }));
  EXPECT_EQ(except_plan.find("DerivedInput"), std::string::npos) << except_plan;
  EXPECT_EQ(except_rows, (std::vector<Row>{Row({Value(int64_t{10})})}));
  EXPECT_EQ(prec_rows, (std::vector<Row>{Row({Value(int64_t{10})})}));
  EXPECT_EQ(rollup_plan.find("DerivedInput"), std::string::npos) << rollup_plan;
  EXPECT_EQ(rollup_rows.size(), 8U);
  EXPECT_EQ(push_plan.find("DerivedInput"), std::string::npos) << push_plan;
  const size_t merge_pos = push_plan.find("MergeAppend");
  ASSERT_NE(merge_pos, std::string::npos) << push_plan;
  EXPECT_EQ(push_plan.find("u.a = 0"), std::string::npos) << push_plan;
  EXPECT_NE(push_plan.find("(lss_f.v < 100) AND (lss_f.a = 0)", merge_pos),
            std::string::npos)
      << push_plan;
  EXPECT_NE(push_plan.find("(lss_f.v > 900) AND (lss_f.a = 0)", merge_pos),
            std::string::npos)
      << push_plan;
  EXPECT_EQ(
      push_rows,
      (std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                        Row({Value(int64_t{4})}), Row({Value(int64_t{5})})}));
  EXPECT_NE(safe_plan.find("u.q = 10"), std::string::npos) << safe_plan;
  EXPECT_EQ(null_union_rows.size(), 2U);
}

TEST_F(SqlEngineExtraTest,
       LogicalApplyDecorrelatesCorrelatedSubqueriesAndPreservesSemantics) {
  TransactionContext ctx = database_->BeginContext();
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE lap_d2 (id INT64 PRIMARY KEY, region INT64 NOT NULL)");
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE lap_d (id INT64 PRIMARY KEY, cat INT64, ts INT64 NOT "
         "NULL)");
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE lap_f (id INT64 PRIMARY KEY, d_id INT64, d2_id INT64, "
         "v INT64, ts INT64 NOT NULL)");
  RunSql(engine_.get(), &ctx, "INSERT INTO lap_d2 VALUES (1, 0), (2, 1)");
  RunSql(engine_.get(), &ctx,
         "INSERT INTO lap_d VALUES (10, 0, 50), (20, 1, 50), (30, NULL, 50), "
         "(40, NULL, 50)");
  RunSql(engine_.get(), &ctx,
         "INSERT INTO lap_f VALUES "
         "(1, 10, 1, 995, 10), (2, 10, 1, 100, 20), "
         "(3, 20, 2, 500, 60), (4, 30, 1, 999, 30), "
         "(5, NULL, 1, 50, 40)");
  RunSql(engine_.get(), &ctx, "ANALYZE lap_d2");
  RunSql(engine_.get(), &ctx, "ANALYZE lap_d");
  RunSql(engine_.get(), &ctx, "ANALYZE lap_f");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  TransactionContext rctx = database_->BeginReadOnlyContext();
  auto explain_of = [&](const std::string& sql) {
    std::string out;
    for (const Row& r : RunSql(engine_.get(), &rctx, "EXPLAIN " + sql)) {
      out.append(r[0].type == ValueType::kVarChar ? r[0].AsStringView()
                                                  : r[0].AsString());
      out.push_back('\n');
    }
    return out;
  };

  const std::string q19 =
      "SELECT d.id FROM lap_d d "
      "WHERE d.cat = 0 OR EXISTS "
      "(SELECT 1 FROM lap_f f WHERE f.d_id = d.id AND f.v > 990) ORDER BY d.id";
  const std::string q20 =
      "SELECT d.id, (SELECT COUNT(*) FROM lap_f f WHERE f.d_id = d.id) AS cnt "
      "FROM lap_d d ORDER BY d.id";
  const std::string q21 =
      "SELECT d.id, (SELECT MAX(f.v) FROM lap_f f "
      "WHERE f.d_id = d.id AND f.ts < d.ts) AS mv FROM lap_d d ORDER BY d.id";
  const std::string q23 =
      "SELECT d.id, (SELECT f.v FROM lap_f f "
      "WHERE f.d_id = d.id ORDER BY f.ts DESC LIMIT 1) AS lv "
      "FROM lap_d d ORDER BY d.id";
  const std::string q47 =
      "SELECT d2.id FROM lap_d2 d2 WHERE EXISTS ("
      "  SELECT 1 FROM lap_d d WHERE d.cat = d2.region AND EXISTS ("
      "    SELECT 1 FROM lap_f f "
      "    WHERE f.d_id = d.id AND f.d2_id = d2.id AND f.v > 950)) "
      "ORDER BY d2.id";
  const std::string not_in_null =
      "SELECT d.id FROM lap_d d "
      "WHERE d.id NOT IN (SELECT f.d_id FROM lap_f f WHERE f.ts <= 50) "
      "ORDER BY d.id";
  const std::string or_not_in =
      "SELECT d.id FROM lap_d d "
      "WHERE d.cat = 0 OR d.id NOT IN "
      "(SELECT f.d_id FROM lap_f f WHERE f.d_id = d.id AND f.v > 900) "
      "ORDER BY d.id";
  const std::string self_corr =
      "SELECT d.id FROM lap_d d WHERE EXISTS "
      "(SELECT 1 FROM lap_d d_in WHERE d_in.ts = d.ts AND d_in.id > d.id) "
      "ORDER BY d.id";
  const std::string empty_eq =
      "SELECT id FROM lap_d WHERE id = (SELECT id FROM lap_d WHERE false)";
  const std::string guard_if =
      "SELECT d.id, IF(d.id > 0, 1, "
      "(SELECT 1 / (d.id - d.id) FROM lap_f f WHERE f.d_id = d.id LIMIT 1)) "
      "FROM lap_d d ORDER BY d.id";
  const std::string guard_coalesce =
      "SELECT d.id FROM lap_d d "
      "WHERE COALESCE(d.id, (SELECT SUM(DIV(1, f.id - f.id)) FROM lap_f f)) > "
      "0 ORDER BY d.id";
  const std::string guard_iferror =
      "SELECT d.id FROM lap_d d "
      "WHERE IFERROR(d.id = (SELECT f.d_id FROM lap_f f), FALSE) "
      "ORDER BY d.id";

  for (const std::string* sql : {&q19, &q20, &q21, &q23, &q47, &self_corr}) {
    const std::string plan = explain_of(*sql);
    EXPECT_NE(plan.find("rbo:apply_decorrelate"), std::string::npos) << plan;
    EXPECT_EQ(plan.find("call=%"), std::string::npos) << plan;
  }

  EXPECT_EQ(
      RunSql(engine_.get(), &rctx, q19),
      (std::vector<Row>{Row({Value(int64_t{10})}), Row({Value(int64_t{30})})}));
  EXPECT_EQ(RunSql(engine_.get(), &rctx, q20),
            (std::vector<Row>{Row({Value(int64_t{10}), Value(int64_t{2})}),
                              Row({Value(int64_t{20}), Value(int64_t{1})}),
                              Row({Value(int64_t{30}), Value(int64_t{1})}),
                              Row({Value(int64_t{40}), Value(int64_t{0})})}));
  EXPECT_EQ(RunSql(engine_.get(), &rctx, q21),
            (std::vector<Row>{Row({Value(int64_t{10}), Value(int64_t{995})}),
                              Row({Value(int64_t{20}), Value()}),
                              Row({Value(int64_t{30}), Value(int64_t{999})}),
                              Row({Value(int64_t{40}), Value()})}));
  EXPECT_EQ(RunSql(engine_.get(), &rctx, q23),
            (std::vector<Row>{Row({Value(int64_t{10}), Value(int64_t{100})}),
                              Row({Value(int64_t{20}), Value(int64_t{500})}),
                              Row({Value(int64_t{30}), Value(int64_t{999})}),
                              Row({Value(int64_t{40}), Value()})}));
  EXPECT_EQ(RunSql(engine_.get(), &rctx, q47),
            (std::vector<Row>{Row({Value(int64_t{1})})}));
  EXPECT_TRUE(RunSql(engine_.get(), &rctx, not_in_null).empty());
  EXPECT_EQ(
      RunSql(engine_.get(), &rctx, or_not_in),
      (std::vector<Row>{Row({Value(int64_t{10})}), Row({Value(int64_t{20})}),
                        Row({Value(int64_t{40})})}));
  EXPECT_EQ(
      RunSql(engine_.get(), &rctx, self_corr),
      (std::vector<Row>{Row({Value(int64_t{10})}), Row({Value(int64_t{20})}),
                        Row({Value(int64_t{30})})}));
  EXPECT_TRUE(RunSql(engine_.get(), &rctx, empty_eq).empty());
  EXPECT_EQ(RunSql(engine_.get(), &rctx, guard_if).size(), 4U);
  EXPECT_EQ(RunSql(engine_.get(), &rctx, guard_coalesce).size(), 4U);
  EXPECT_TRUE(RunSql(engine_.get(), &rctx, guard_iferror).empty());

  const std::string and_null_lhs =
      "SELECT d.id, (d.cat > 0) AND "
      "((SELECT MAX(f.v) FROM lap_f f WHERE f.d_id = d.id) > 1000) "
      "FROM lap_d d WHERE d.id = 30";
  const std::vector<Row> and_null_rows =
      RunSql(engine_.get(), &rctx, and_null_lhs);
  ASSERT_EQ(and_null_rows.size(), 1U);
  EXPECT_FALSE(and_null_rows[0][1].IsNull());
  EXPECT_FALSE(and_null_rows[0][1].Truthy());

  const std::string and_null_lhs_throw =
      "SELECT d.id, (d.cat > 0) AND "
      "((SELECT DIV(1, f.d_id - f.d_id) FROM lap_f f "
      "WHERE f.d_id = d.id LIMIT 1) > 0) "
      "FROM lap_d d WHERE d.id = 30";
  auto throw_res = engine_->Execute(rctx, and_null_lhs_throw);
  if (throw_res.HasValue()) {
    throw_res.Value().Drain();
    EXPECT_FALSE(throw_res.Value().GetStatus().ok());
  } else {
    EXPECT_FALSE(throw_res.GetStatus().ok());
  }
}

TEST_F(SqlEngineExtraTest,
       LogicalBuilderHandlesOuterJoinsGroupByExprAndKeyOnlyGroupBy) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE lb_a (id INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE lb_b (id INT64, w INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE lb_c (id INT64, z INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO lb_a VALUES (1, 10), (2, 20), (2, 25)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO lb_b VALUES (2, 200), (3, 300)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO lb_c VALUES (2, 2000), (4, 4000)");
  RunSql(engine_.get(), context_.get(), "CREATE INDEX lb_c_id_idx ON lb_c(id)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_.reset();

  TransactionContext rctx = database_->BeginReadOnlyContext();
  const std::string right_sql =
      "WITH wa AS (SELECT id, v FROM lb_a) "
      "SELECT wa.id, lb_b.id, lb_b.w FROM wa "
      "RIGHT JOIN lb_b ON wa.id = lb_b.id "
      "ORDER BY lb_b.id, wa.v";
  const std::string full_sql =
      "WITH wa AS (SELECT id, v FROM lb_a) "
      "SELECT wa.id, wa.v, lb_b.id, lb_b.w FROM wa "
      "FULL JOIN lb_b ON wa.id = lb_b.id "
      "ORDER BY COALESCE(wa.id, lb_b.id), wa.v";
  const std::string right_where_sql =
      "WITH wa AS (SELECT id, v FROM lb_a) "
      "SELECT wa.id, wa.v, lb_b.id, lb_c.id FROM wa "
      "JOIN lb_b ON wa.id = lb_b.id "
      "RIGHT JOIN lb_c ON lb_b.id = lb_c.id "
      "WHERE wa.v < lb_b.w "
      "ORDER BY lb_c.id, wa.v";
  const std::string full_where_sql =
      "WITH wa AS (SELECT id, v FROM lb_a) "
      "SELECT wa.id, wa.v, lb_b.id, lb_c.id FROM wa "
      "JOIN lb_b ON wa.id = lb_b.id "
      "FULL JOIN lb_c ON lb_b.id = lb_c.id "
      "WHERE wa.v < lb_b.w "
      "ORDER BY lb_c.id, wa.v";
  const std::string gb_expr_sql =
      "WITH wa AS (SELECT id, v FROM lb_a) "
      "SELECT id + 1 AS k, COUNT(*) AS c FROM wa "
      "GROUP BY id + 1 HAVING id + 1 > 2 ORDER BY 1";
  const std::string key_only_join_sql =
      "WITH wa AS (SELECT id, v FROM lb_a) "
      "SELECT wa.id AS aid, lb_b.id AS bid FROM wa "
      "JOIN lb_b ON wa.id = lb_b.id "
      "GROUP BY wa.id, lb_b.id HAVING wa.id > 0 ORDER BY 1, 2";
  const std::string key_only_expr_sql =
      "WITH wa AS (SELECT id, v FROM lb_a) "
      "SELECT id + 1 AS k FROM wa "
      "GROUP BY id + 1 HAVING id + 1 >= 2 ORDER BY 1";
  const std::string key_only_win_sql =
      "WITH wa AS (SELECT id, v FROM lb_a) "
      "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM wa "
      "GROUP BY id ORDER BY id";

  EXPECT_EQ(
      RunSql(engine_.get(), &rctx, right_sql),
      (std::vector<Row>{
          Row({Value(int64_t{2}), Value(int64_t{2}), Value(int64_t{200})}),
          Row({Value(int64_t{2}), Value(int64_t{2}), Value(int64_t{200})}),
          Row({Value(), Value(int64_t{3}), Value(int64_t{300})})}));
  EXPECT_EQ(
      RunSql(engine_.get(), &rctx, full_sql),
      (std::vector<Row>{
          Row({Value(int64_t{1}), Value(int64_t{10}), Value(), Value()}),
          Row({Value(int64_t{2}), Value(int64_t{20}), Value(int64_t{2}),
               Value(int64_t{200})}),
          Row({Value(int64_t{2}), Value(int64_t{25}), Value(int64_t{2}),
               Value(int64_t{200})}),
          Row({Value(), Value(), Value(int64_t{3}), Value(int64_t{300})})}));
  const std::vector<Row> expected_outer_where{
      Row({Value(int64_t{2}), Value(int64_t{20}), Value(int64_t{2}),
           Value(int64_t{2})}),
      Row({Value(int64_t{2}), Value(int64_t{25}), Value(int64_t{2}),
           Value(int64_t{2})})};
  EXPECT_EQ(RunSql(engine_.get(), &rctx, right_where_sql),
            expected_outer_where);
  EXPECT_EQ(RunSql(engine_.get(), &rctx, full_where_sql), expected_outer_where);
  EXPECT_EQ(RunSql(engine_.get(), &rctx, gb_expr_sql),
            (std::vector<Row>{Row({Value(int64_t{3}), Value(int64_t{2})})}));
  EXPECT_EQ(RunSql(engine_.get(), &rctx, key_only_join_sql),
            (std::vector<Row>{Row({Value(int64_t{2}), Value(int64_t{2})})}));
  EXPECT_EQ(
      RunSql(engine_.get(), &rctx, key_only_expr_sql),
      (std::vector<Row>{Row({Value(int64_t{2})}), Row({Value(int64_t{3})})}));
  EXPECT_EQ(RunSql(engine_.get(), &rctx, key_only_win_sql),
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{1})}),
                              Row({Value(int64_t{2}), Value(int64_t{2})})}));

  auto explain_dml = [&](const std::string& sql) {
    auto res = engine_->Prepare(rctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << engine_->LastError();
    std::string out;
    if (res.HasValue()) {
      Row r;
      while (res.Value()->Next(&r, nullptr)) {
        out.append(r[0].type == ValueType::kVarChar ? r[0].AsStringView()
                                                    : r[0].AsString());
        out.push_back('\n');
        r = Row();
      }
    }
    return out;
  };
  const std::string explain_del =
      explain_dml("EXPLAIN DELETE FROM lb_c WHERE id = 2");
  const std::string explain_upd =
      explain_dml("EXPLAIN UPDATE lb_c SET z = 1 WHERE id = 2");
  EXPECT_EQ(explain_del.find("IndexOnlyScan"), std::string::npos)
      << explain_del;
  EXPECT_EQ(explain_upd.find("IndexOnlyScan"), std::string::npos)
      << explain_upd;
  EXPECT_TRUE(explain_del.find("IndexScan") != std::string::npos ||
              explain_del.find("FullScan") != std::string::npos)
      << explain_del;
  EXPECT_TRUE(explain_upd.find("IndexScan") != std::string::npos ||
              explain_upd.find("FullScan") != std::string::npos)
      << explain_upd;

  TransactionContext w1 = database_->BeginContext();
  RunSql(engine_.get(), &w1, "UPDATE lb_c SET z = 2001 WHERE id = 2");
  TransactionContext w2 = database_->BeginContext();
  auto del_conflict = engine_->Execute(w2, "DELETE FROM lb_c WHERE id = 2");
  Status del_status = Status::kSuccess;
  if (del_conflict.HasValue()) {
    del_conflict.Value().Drain();
    del_status = del_conflict.Value().GetStatus();
  } else {
    del_status = del_conflict.GetStatus();
  }
  EXPECT_EQ(del_status.GetCode(), StatusCode::kConflicts);
  EXPECT_EQ(w2.txn_.Abort(), Status::kSuccess);
  EXPECT_EQ(w1.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, NonInnerIeJoinSqlE2eMatchesExactRows) {
  TransactionContext setup = database_->BeginContext();
  RunSql(engine_.get(), &setup,
         "CREATE TABLE ie_o_l (id INT64 PRIMARY KEY, t1 INT64, t2 INT64)");
  RunSql(engine_.get(), &setup,
         "CREATE TABLE ie_o_r (id INT64 PRIMARY KEY, s1 INT64, s2 INT64)");
  std::string ins_l = "INSERT INTO ie_o_l VALUES ";
  std::string ins_r = "INSERT INTO ie_o_r VALUES ";
  for (int i = 0; i < 40; ++i) {
    if (i > 0) {
      ins_l += ", ";
      ins_r += ", ";
    }
    const std::string t1 = (i == 0) ? "NULL" : std::to_string(i * 2);
    const std::string t2 = (i == 1) ? "NULL" : std::to_string((i % 10) * 3);
    const std::string s1 = (i == 0) ? "NULL" : std::to_string(i * 2 + 10);
    const std::string s2 = (i == 1) ? "NULL" : std::to_string((i % 10) * 3 + 5);
    ins_l += "(" + std::to_string(i) + ", " + t1 + ", " + t2 + ")";
    ins_r += "(" + std::to_string(i) + ", " + s1 + ", " + s2 + ")";
  }
  RunSql(engine_.get(), &setup, ins_l);
  RunSql(engine_.get(), &setup, ins_r);
  RunSql(engine_.get(), &setup, "ANALYZE TABLE ie_o_l");
  RunSql(engine_.get(), &setup, "ANALYZE TABLE ie_o_r");
  RunSql(engine_.get(), &setup,
         "CREATE TABLE ie_nn_l (id INT64 PRIMARY KEY, t1 INT64 NOT NULL, "
         "t2 INT64 NOT NULL)");
  RunSql(engine_.get(), &setup,
         "CREATE TABLE ie_nn_r (id INT64 PRIMARY KEY, s1 INT64 NOT NULL, "
         "s2 INT64 NOT NULL)");
  std::string ins_nn_l = "INSERT INTO ie_nn_l VALUES ";
  std::string ins_nn_r = "INSERT INTO ie_nn_r VALUES ";
  for (int i = 0; i < 40; ++i) {
    if (i > 0) {
      ins_nn_l += ", ";
      ins_nn_r += ", ";
    }
    ins_nn_l += "(" + std::to_string(i) + ", " + std::to_string(i * 2) + ", " +
                std::to_string((i % 10) * 3) + ")";
    ins_nn_r += "(" + std::to_string(i) + ", " + std::to_string(i * 2 + 10) +
                ", " + std::to_string((i % 10) * 3 + 5) + ")";
  }
  RunSql(engine_.get(), &setup, ins_nn_l);
  RunSql(engine_.get(), &setup, ins_nn_r);
  RunSql(engine_.get(), &setup, "ANALYZE TABLE ie_nn_l");
  RunSql(engine_.get(), &setup, "ANALYZE TABLE ie_nn_r");
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginReadOnlyContext();
  auto run_all = [&](const std::string& sql) {
    auto res = engine_->Execute(ro, sql);
    EXPECT_TRUE(res.HasValue()) << sql << " -> " << res.GetStatus();
    std::vector<Row> rows;
    if (res.HasValue()) {
      Row r;
      while (res.Value().Next(&r)) {
        rows.push_back(std::move(r));
        r = Row();
      }
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return rows;
  };
  auto explain_of = [&](const std::string& sql) {
    std::ostringstream os;
    for (const Row& r : run_all("EXPLAIN " + sql)) {
      os << r[0].value.varchar_value << "\n";
    }
    return os.str();
  };

  struct Case {
    const char* name;
    const char* sql;
    bool expect_ie;
  };
  const std::vector<Case> cases{
      {"left",
       "SELECT COUNT(*) FROM ie_o_l l LEFT JOIN ie_o_r r "
       "ON l.t1 >= r.s1 AND l.t2 <= r.s2",
       true},
      {"right",
       "SELECT COUNT(*) FROM ie_o_l l RIGHT JOIN ie_o_r r "
       "ON l.t1 >= r.s1 AND l.t2 <= r.s2",
       true},
      {"full",
       "SELECT COUNT(*) FROM ie_o_l l FULL OUTER JOIN ie_o_r r "
       "ON l.t1 >= r.s1 AND l.t2 <= r.s2",
       true},
      {"semi",
       "SELECT COUNT(*) FROM ie_o_l l WHERE EXISTS ("
       "SELECT 1 FROM ie_o_r r WHERE l.t1 >= r.s1 AND l.t2 <= r.s2)",
       true},
      {"anti",
       "SELECT COUNT(*) FROM ie_o_l l WHERE NOT EXISTS ("
       "SELECT 1 FROM ie_o_r r WHERE l.t1 >= r.s1 AND l.t2 <= r.s2)",
       false},
      // NOT EXISTS currently decorrelates via kMark (kind=7) + NOT filter.
      {"anti_nn",
       "SELECT COUNT(*) FROM ie_nn_l l WHERE NOT EXISTS ("
       "SELECT 1 FROM ie_nn_r r WHERE l.t1 >= r.s1 AND l.t2 <= r.s2)",
       false},
  };
  // Reference counts computed directly from the 40x40 data set.
  struct Item {
    std::optional<int> a;
    std::optional<int> b;
  };
  std::vector<Item> ls, rs;
  for (int i = 0; i < 40; ++i) {
    ls.push_back({i == 0 ? std::nullopt : std::optional(i * 2),
                  i == 1 ? std::nullopt : std::optional((i % 10) * 3)});
    rs.push_back({i == 0 ? std::nullopt : std::optional(i * 2 + 10),
                  i == 1 ? std::nullopt : std::optional((i % 10) * 3 + 5)});
  }
  int64_t inner_cnt = 0;
  std::vector<bool> lm(40, false), rm(40, false);
  for (size_t i = 0; i < 40; ++i) {
    for (size_t j = 0; j < 40; ++j) {
      if (ls[i].a && ls[i].b && rs[j].a && rs[j].b && *ls[i].a >= *rs[j].a &&
          *ls[i].b <= *rs[j].b) {
        ++inner_cnt;
        lm[i] = true;
        rm[j] = true;
      }
    }
  }
  int64_t l_hit = 0, r_hit = 0;
  for (size_t i = 0; i < 40; ++i) {
    if (lm[i]) ++l_hit;
    if (rm[i]) ++r_hit;
  }
  int64_t nn_l_hit = 0;
  for (int i = 0; i < 40; ++i) {
    bool hit = false;
    for (int j = 0; j < 40; ++j) {
      if (i * 2 >= j * 2 + 10 && (i % 10) * 3 <= (j % 10) * 3 + 5) {
        hit = true;
        break;
      }
    }
    if (hit) ++nn_l_hit;
  }
  const std::vector<int64_t> expected{
      inner_cnt + (40 - l_hit),
      inner_cnt + (40 - r_hit),
      inner_cnt + (40 - l_hit) + (40 - r_hit),
      l_hit,
      40 - l_hit,
      40 - nn_l_hit,
  };
  for (size_t ci = 0; ci < cases.size(); ++ci) {
    const std::string exp = explain_of(cases[ci].sql);
    if (cases[ci].expect_ie) {
      EXPECT_NE(exp.find("IEJoin"), std::string::npos)
          << cases[ci].name << ":\n"
          << exp;
    }
    const std::vector<Row> rows = run_all(cases[ci].sql);
    ASSERT_EQ(rows.size(), 1U) << cases[ci].name;
    EXPECT_EQ(rows[0][0].value.int_value, expected[ci]) << cases[ci].name;
  }
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, MergeJoinDescAndNullSafeSqlE2e) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE mj_l (id INT64 PRIMARY KEY, k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE mj_r (id INT64 PRIMARY KEY, k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE INDEX idx_mj_l_k ON mj_l (k)");
  RunSql(engine_.get(), context_.get(), "CREATE INDEX idx_mj_r_k ON mj_r (k)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO mj_l VALUES (1, NULL, 10), (2, 1, 20), (3, 2, 30), "
         "(4, 2, 31), (5, 4, 40)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO mj_r VALUES (1, NULL, 100), (2, 2, 200), (3, 2, 201), "
         "(4, 3, 300), (5, 4, 400)");
  RunSql(engine_.get(), context_.get(), "ANALYZE TABLE mj_l");
  RunSql(engine_.get(), context_.get(), "ANALYZE TABLE mj_r");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_.reset();

  TransactionContext ro = database_->BeginReadOnlyContext();
  auto run_all = [&](const std::string& sql) {
    auto res = engine_->Execute(ro, sql);
    EXPECT_TRUE(res.HasValue()) << sql << " -> " << res.GetStatus();
    std::vector<Row> rows;
    if (res.HasValue()) {
      Row r;
      while (res.Value().Next(&r)) {
        rows.push_back(std::move(r));
        r = Row();
      }
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return rows;
  };
  auto run_count = [&](const std::string& sql) -> int64_t {
    const auto rows = run_all(sql);
    if (rows.size() != 1U) return -1;
    return rows[0][0].value.int_value;
  };

  // DESC ORDER BY over indexed join keys returns exact order with NULLs last.
  const auto desc_rows = run_all(
      "SELECT l.k, l.v, r.v FROM mj_l l JOIN mj_r r ON l.k = r.k "
      "ORDER BY l.k DESC, l.v ASC, r.v ASC");
  ASSERT_EQ(desc_rows.size(), 5U);
  EXPECT_EQ(desc_rows[0][0].value.int_value, 4);
  EXPECT_EQ(desc_rows[1][0].value.int_value, 2);
  EXPECT_EQ(desc_rows[4][0].value.int_value, 2);

  // IS NOT DISTINCT FROM matches NULL-to-NULL across join kinds.
  // Matches: (NULL,10)-(NULL,100), (2,30)-(2,200/201), (2,31)-(2,200/201),
  // (4,40)-(4,400) => 6 matched pairs; 4/5 left matched; 4/5 right matched.
  EXPECT_EQ(run_count("SELECT COUNT(*) FROM mj_l l JOIN mj_r r "
                      "ON l.k IS NOT DISTINCT FROM r.k"),
            6);
  EXPECT_EQ(run_count("SELECT COUNT(*) FROM mj_l l LEFT JOIN mj_r r "
                      "ON l.k IS NOT DISTINCT FROM r.k"),
            7);
  EXPECT_EQ(run_count("SELECT COUNT(*) FROM mj_l l RIGHT JOIN mj_r r "
                      "ON l.k IS NOT DISTINCT FROM r.k"),
            7);
  EXPECT_EQ(run_count("SELECT COUNT(*) FROM mj_l l FULL OUTER JOIN mj_r r "
                      "ON l.k IS NOT DISTINCT FROM r.k"),
            8);
  EXPECT_EQ(
      run_count("SELECT COUNT(*) FROM mj_l l WHERE EXISTS ("
                "SELECT 1 FROM mj_r r WHERE l.k IS NOT DISTINCT FROM r.k)"),
      4);
  EXPECT_EQ(
      run_count("SELECT COUNT(*) FROM mj_l l WHERE NOT EXISTS ("
                "SELECT 1 FROM mj_r r WHERE l.k IS NOT DISTINCT FROM r.k)"),
      1);
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, SortedSetOpSqlE2eMatchesExactRows) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE so_l (id INT64 PRIMARY KEY, k INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE so_r (id INT64 PRIMARY KEY, k INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO so_l VALUES (1, 10), (2, NULL), (3, 20), (4, 30)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO so_r VALUES (2, NULL), (3, 20), (5, 40)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_.reset();

  TransactionContext ro = database_->BeginReadOnlyContext();
  auto run_all = [&](const std::string& sql) {
    auto res = engine_->Execute(ro, sql);
    EXPECT_TRUE(res.HasValue()) << sql << " -> " << res.GetStatus();
    std::vector<Row> rows;
    if (res.HasValue()) {
      Row r;
      while (res.Value().Next(&r)) {
        rows.push_back(std::move(r));
        r = Row();
      }
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return rows;
  };
  EXPECT_EQ(run_all("SELECT id, k FROM so_l UNION DISTINCT "
                    "SELECT id, k FROM so_r ORDER BY id, k")
                .size(),
            5U);
  EXPECT_EQ(run_all("SELECT id, k FROM so_l INTERSECT DISTINCT "
                    "SELECT id, k FROM so_r ORDER BY id, k")
                .size(),
            2U);
  EXPECT_EQ(run_all("SELECT id, k FROM so_l INTERSECT ALL "
                    "SELECT id, k FROM so_r ORDER BY id, k")
                .size(),
            2U);
  EXPECT_EQ(run_all("SELECT id, k FROM so_l EXCEPT DISTINCT "
                    "SELECT id, k FROM so_r ORDER BY id, k")
                .size(),
            2U);
  EXPECT_EQ(run_all("SELECT id, k FROM so_l EXCEPT ALL "
                    "SELECT id, k FROM so_r ORDER BY id, k")
                .size(),
            2U);
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, LookupJoinLeftSemiAntiSqlE2eMatchesExactRows) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE lj_l (id INT64 PRIMARY KEY, k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE lj_r (id INT64 PRIMARY KEY, k INT64, w INT64)");
  RunSql(engine_.get(), context_.get(), "CREATE INDEX idx_lj_r_k ON lj_r (k)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO lj_l VALUES (1, NULL, 10), (2, 1, 5), (3, 2, 10), "
         "(4, 3, 20), (5, 4, 30)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO lj_r VALUES (1, NULL, 1), (2, 1, 20), (3, 2, 5), "
         "(4, 2, 15), (5, 4, 10)");
  RunSql(engine_.get(), context_.get(), "ANALYZE TABLE lj_l");
  RunSql(engine_.get(), context_.get(), "ANALYZE TABLE lj_r");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_.reset();

  TransactionContext ro = database_->BeginReadOnlyContext();
  auto run_all = [&](const std::string& sql) {
    auto res = engine_->Execute(ro, sql);
    EXPECT_TRUE(res.HasValue()) << sql << " -> " << res.GetStatus();
    std::vector<Row> rows;
    if (res.HasValue()) {
      Row r;
      while (res.Value().Next(&r)) {
        rows.push_back(std::move(r));
        r = Row();
      }
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return rows;
  };
  // Matching pairs for ON l.k = r.k AND l.v > r.w:
  // (1,NULL,10): unmatched
  // (2,1,5): r(1,20) fails 5 > 20 -> unmatched
  // (3,2,10): r(2,5) matches, r(2,15) fails -> 1 match
  // (4,3,20): unmatched
  // (5,4,30): r(4,10) matches -> 1 match
  const auto left_rows = run_all(
      "SELECT l.id, r.w FROM lj_l l LEFT JOIN lj_r r "
      "ON l.k = r.k AND l.v > r.w ORDER BY l.id");
  ASSERT_EQ(left_rows.size(), 5U);
  EXPECT_TRUE(left_rows[0][1].IsNull());
  EXPECT_TRUE(left_rows[1][1].IsNull());
  EXPECT_EQ(left_rows[2][1].value.int_value, 5);
  EXPECT_TRUE(left_rows[3][1].IsNull());
  EXPECT_EQ(left_rows[4][1].value.int_value, 10);

  const auto semi_rows = run_all(
      "SELECT l.id FROM lj_l l WHERE EXISTS ("
      "SELECT 1 FROM lj_r r WHERE l.k = r.k AND l.v > r.w) ORDER BY l.id");
  ASSERT_EQ(semi_rows.size(), 2U);
  EXPECT_EQ(semi_rows[0][0].value.int_value, 3);
  EXPECT_EQ(semi_rows[1][0].value.int_value, 5);

  const auto anti_rows = run_all(
      "SELECT l.id FROM lj_l l WHERE NOT EXISTS ("
      "SELECT 1 FROM lj_r r WHERE l.k = r.k AND l.v > r.w) ORDER BY l.id");
  ASSERT_EQ(anti_rows.size(), 3U);
  EXPECT_EQ(anti_rows[0][0].value.int_value, 1);
  EXPECT_EQ(anti_rows[1][0].value.int_value, 2);
  EXPECT_EQ(anti_rows[2][0].value.int_value, 4);
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       SetopToExistenceJoinAliasedNeutralColumnsPreserveExactRows) {
  auto ctx = database_->BeginContext();
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE setop_al (k INT64, a INT64, b INT64)");
  RunSql(engine_.get(), &ctx,
         "CREATE TABLE setop_ar (k INT64, a INT64, b INT64)");
  RunSql(engine_.get(), &ctx,
         "INSERT INTO setop_al VALUES "
         "(NULL, 1, 2), (NULL, 1, 2), (1, 1, 2), (2, 3, 4), (2, 3, 4), "
         "(3, 5, 5)");
  RunSql(engine_.get(), &ctx,
         "INSERT INTO setop_ar VALUES "
         "(NULL, 9, 9), (2, 2, 1), (4, 4, 3), (5, 5, 5)");
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  auto ro = database_->BeginReadOnlyContext();
  const std::string inter_sql =
      "SELECT k FROM setop_al INTERSECT DISTINCT SELECT K FROM setop_ar "
      "ORDER BY k NULLS FIRST";
  const std::string except_sql =
      "SELECT k FROM setop_al EXCEPT DISTINCT SELECT k FROM setop_ar "
      "ORDER BY k NULLS FIRST";
  const std::string swap_sql =
      "SELECT a, b FROM setop_al INTERSECT DISTINCT SELECT b, a FROM setop_ar "
      "ORDER BY a, b";
  const std::string dup_col_sql =
      "SELECT a, a FROM setop_al INTERSECT DISTINCT SELECT a, a FROM setop_ar "
      "ORDER BY 1";
  const std::string inter_plan =
      ExplainText(engine_.get(), &ro, "EXPLAIN " + inter_sql);
  const std::string except_plan =
      ExplainText(engine_.get(), &ro, "EXPLAIN " + except_sql);
  const auto inter_rows = RunSql(engine_.get(), &ro, inter_sql);
  const auto except_rows = RunSql(engine_.get(), &ro, except_sql);
  const auto swap_rows = RunSql(engine_.get(), &ro, swap_sql);
  const auto dup_col_rows = RunSql(engine_.get(), &ro, dup_col_sql);
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);

  EXPECT_NE(inter_plan.find("setop_to_existence_join"), std::string::npos)
      << inter_plan;
  EXPECT_NE(except_plan.find("setop_to_existence_join"), std::string::npos)
      << except_plan;
  EXPECT_EQ(inter_rows,
            (std::vector<Row>{Row({Value()}), Row({Value(int64_t{2})})}));
  EXPECT_EQ(except_rows, (std::vector<Row>{Row({Value(int64_t{1})}),
                                           Row({Value(int64_t{3})})}));
  EXPECT_EQ(swap_rows,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{2})}),
                              Row({Value(int64_t{3}), Value(int64_t{4})}),
                              Row({Value(int64_t{5}), Value(int64_t{5})})}));
  EXPECT_EQ(dup_col_rows,
            (std::vector<Row>{Row({Value(int64_t{5}), Value(int64_t{5})})}));
}

TEST_F(SqlEngineExtraTest,
       LogicalSelectCachesExactPlanAndInvalidatesOnStatsOrLiteralChange) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend unavailable";
  }
  auto setup = database_->BeginContext();
  RunSql(engine_.get(), &setup,
         "CREATE TABLE lpc_date (d_sk INT64, d_year INT64)");
  RunSql(engine_.get(), &setup,
         "CREATE TABLE lpc_s (s_d INT64, s_k INT64, s_v INT64)");
  RunSql(engine_.get(), &setup,
         "CREATE TABLE lpc_w (w_d INT64, w_k INT64, w_v INT64)");
  RunSql(engine_.get(), &setup,
         "INSERT INTO lpc_date VALUES (1, 2000), (2, 2001), (3, 2002)");
  RunSql(engine_.get(), &setup,
         "INSERT INTO lpc_s VALUES (1, 1, 90), (2, 1, 10), (3, 1, 20)");
  RunSql(engine_.get(), &setup,
         "INSERT INTO lpc_w VALUES (1, 1, 80), (2, 1, 30), (3, 1, 40)");
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

  const std::string sql =
      "WITH yt AS ("
      "  SELECT s_k AS k, d_year AS yr, SUM(s_v) AS total "
      "  FROM lpc_s, lpc_date WHERE s_d = d_sk GROUP BY s_k, d_year "
      "  UNION ALL "
      "  SELECT w_k AS k, d_year AS yr, SUM(w_v) AS total "
      "  FROM lpc_w, lpc_date WHERE w_d = d_sk GROUP BY w_k, d_year"
      ") "
      "SELECT s1.k, s1.total, s2.total "
      "FROM yt s1, yt s2 "
      "WHERE s1.k = s2.k AND s1.yr = 2001 AND s2.yr = 2002 "
      "ORDER BY s1.total, s2.total";
  const std::string diff_sql =
      "WITH yt AS ("
      "  SELECT s_k AS k, d_year AS yr, SUM(s_v) AS total "
      "  FROM lpc_s, lpc_date WHERE s_d = d_sk GROUP BY s_k, d_year "
      "  UNION ALL "
      "  SELECT w_k AS k, d_year AS yr, SUM(w_v) AS total "
      "  FROM lpc_w, lpc_date WHERE w_d = d_sk GROUP BY w_k, d_year"
      ") "
      "SELECT s1.k, s1.total, s2.total "
      "FROM yt s1, yt s2 "
      "WHERE s1.k = s2.k AND s1.yr = 2000 AND s2.yr = 2002 "
      "ORDER BY s1.total, s2.total";

  auto ro = database_->BeginReadOnlyContext();
  const std::string plan = ExplainText(engine_.get(), &ro, "EXPLAIN " + sql);
  const auto r1 = RunSql(engine_.get(), &ro, sql);
  const uint64_t replays_after_fill = PlanCacheStats().replays.load();
  const uint64_t inv_after_fill = PlanCacheStats().epoch_invalidations.load();
  const uint64_t mm_after_fill = PlanCacheStats().parameter_mismatches.load();
  const auto r2 = RunSql(engine_.get(), &ro, sql);
  const uint64_t replays_after_hit = PlanCacheStats().replays.load();
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);

  ASSERT_NE(plan.find("Rule: cte"), std::string::npos) << plan;
  const std::vector<Row> expected_r1 = {
      Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{20})}),
      Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{40})}),
      Row({Value(int64_t{1}), Value(int64_t{30}), Value(int64_t{20})}),
      Row({Value(int64_t{1}), Value(int64_t{30}), Value(int64_t{40})})};
  EXPECT_EQ(r1, expected_r1);
  EXPECT_EQ(r2, expected_r1);
  EXPECT_EQ(replays_after_hit, replays_after_fill + 1);

  auto mutate = database_->BeginContext();
  RunSql(engine_.get(), &mutate, "INSERT INTO lpc_s VALUES (2, 1, 5)");
  RunSql(engine_.get(), &mutate, "ANALYZE lpc_s");
  ASSERT_EQ(mutate.PreCommit(), Status::kSuccess);

  auto ro2 = database_->BeginReadOnlyContext();
  const auto r3 = RunSql(engine_.get(), &ro2, sql);
  const uint64_t replays_after_analyze = PlanCacheStats().replays.load();
  const uint64_t inv_after_analyze =
      PlanCacheStats().epoch_invalidations.load();
  const auto r_diff = RunSql(engine_.get(), &ro2, diff_sql);
  const uint64_t replays_after_diff = PlanCacheStats().replays.load();
  const uint64_t mm_after_diff = PlanCacheStats().parameter_mismatches.load();
  EXPECT_EQ(ro2.txn_.Abort(), Status::kSuccess);

  EXPECT_EQ(replays_after_analyze, replays_after_hit);
  EXPECT_GT(inv_after_analyze, inv_after_fill);
  EXPECT_EQ(
      r3,
      (std::vector<Row>{
          Row({Value(int64_t{1}), Value(int64_t{15}), Value(int64_t{20})}),
          Row({Value(int64_t{1}), Value(int64_t{15}), Value(int64_t{40})}),
          Row({Value(int64_t{1}), Value(int64_t{30}), Value(int64_t{20})}),
          Row({Value(int64_t{1}), Value(int64_t{30}), Value(int64_t{40})})}));
  EXPECT_EQ(replays_after_diff, replays_after_analyze);
  EXPECT_GT(mm_after_diff, mm_after_fill);
  EXPECT_EQ(
      r_diff,
      (std::vector<Row>{
          Row({Value(int64_t{1}), Value(int64_t{80}), Value(int64_t{20})}),
          Row({Value(int64_t{1}), Value(int64_t{80}), Value(int64_t{40})}),
          Row({Value(int64_t{1}), Value(int64_t{90}), Value(int64_t{20})}),
          Row({Value(int64_t{1}), Value(int64_t{90}), Value(int64_t{40})})}));
}

TEST_F(SqlEngineExtraTest,
       DecorrelatesMaterializedCteConsumerWithSpillAndExactExplain) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE cte_d_sales (cid INT64, grp INT64, amt DOUBLE);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO cte_d_sales VALUES "
         "(1, 10, 100.0), (2, 10, 50.0), (3, 10, 30.0), "
         "(4, 20, 40.0), (5, 20, 40.0), "
         "(6, NULL, 999.0), (7, NULL, 1.0);");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_.reset();

  TransactionContext ro = database_->BeginReadOnlyContext();
  auto explain_of = [&](const std::string& prefix, const std::string& sql) {
    auto res = engine_->Execute(ro, prefix + sql);
    EXPECT_TRUE(res.HasValue()) << prefix << sql << " -> " << res.GetStatus();
    std::string out;
    if (res.HasValue()) {
      Row r;
      while (res.Value().Next(&r)) {
        if (r.Size() > 0) {
          out.append(r[0].value.varchar_value);
          out.push_back('\n');
        }
        r = Row();
      }
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << prefix << sql;
    }
    return out;
  };
  auto count_substr = [](const std::string& text, std::string_view needle) {
    size_t count = 0;
    for (size_t pos = text.find(needle); pos != std::string::npos;
         pos = text.find(needle, pos + needle.size())) {
      ++count;
    }
    return count;
  };

  const std::string exists_sql =
      "WITH totals AS ("
      "  SELECT cid, grp, SUM(amt) AS tot FROM cte_d_sales GROUP BY cid, grp"
      ") "
      "SELECT t1.cid FROM totals t1 "
      "WHERE EXISTS (SELECT 1 FROM totals t2 WHERE t2.grp < t1.grp) "
      "ORDER BY t1.cid";
  const std::string scalar_agg_sql =
      "WITH totals AS ("
      "  SELECT cid, grp, SUM(amt) AS tot FROM cte_d_sales GROUP BY cid, grp"
      ") "
      "SELECT t1.cid FROM totals t1 "
      "WHERE t1.tot > ("
      "  SELECT AVG(t2.tot) * 1.2 FROM totals t2 WHERE t1.grp = t2.grp"
      ") ORDER BY t1.cid";

  const std::string exists_plan = explain_of("EXPLAIN ", exists_sql);
  EXPECT_NE(exists_plan.find("rbo:apply_decorrelate"), std::string::npos)
      << exists_plan;
  EXPECT_EQ(exists_plan.find("SCALAR_SUBQUERY"), std::string::npos)
      << exists_plan;
  EXPECT_EQ(exists_plan.find("call=%"), std::string::npos) << exists_plan;
  EXPECT_EQ(count_substr(exists_plan, "SharedCteScan"), 2U) << exists_plan;

  const std::string scalar_plan = explain_of("EXPLAIN ", scalar_agg_sql);
  EXPECT_NE(scalar_plan.find("rbo:apply_decorrelate"), std::string::npos)
      << scalar_plan;
  EXPECT_EQ(scalar_plan.find("SCALAR_SUBQUERY"), std::string::npos)
      << scalar_plan;
  EXPECT_EQ(scalar_plan.find("call=%"), std::string::npos) << scalar_plan;
  EXPECT_EQ(count_substr(scalar_plan, "SharedCteScan"), 2U) << scalar_plan;
  EXPECT_EQ(scalar_plan.find("$djoin_"), std::string::npos) << scalar_plan;
  EXPECT_NE(scalar_plan.find("LeftHashJoin"), std::string::npos) << scalar_plan;

  auto& budget = ProcessMemoryBudget::Global();
  const bool prev_spill = budget.AlwaysSpillEnabled();
  const ScopeExit reset_spill([&] { budget.SetTestAlwaysSpill(prev_spill); });
  for (bool spill : {false, true}) {
    budget.SetTestAlwaysSpill(spill);
    const std::string exists_analyze =
        explain_of("EXPLAIN ANALYZE ", exists_sql);
    EXPECT_EQ(count_substr(exists_analyze, "(SharedCteMaterialize)"), 1U)
        << "spill=" << spill << "\n"
        << exists_analyze;
    const std::string scalar_analyze =
        explain_of("EXPLAIN ANALYZE ", scalar_agg_sql);
    EXPECT_EQ(count_substr(scalar_analyze, "(SharedCteMaterialize)"), 1U)
        << "spill=" << spill << "\n"
        << scalar_analyze;
    EXPECT_EQ(
        RunSql(engine_.get(), &ro, exists_sql),
        (std::vector<Row>{Row({Value(int64_t{4})}), Row({Value(int64_t{5})})}))
        << "spill=" << spill;
    EXPECT_EQ(RunSql(engine_.get(), &ro, scalar_agg_sql),
              (std::vector<Row>{Row({Value(int64_t{1})})}))
        << "spill=" << spill;
  }
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       MultiSubqueryShortCircuitAndRootWhereErrorSuppression) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE s9_t (k INT64, z INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE s9_u (k INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE s9_w (k INT64, v INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE s9_w2 (k INT64, v INT64);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO s9_t VALUES (1, 0);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO s9_w VALUES (1, 1), (1, 2);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginContext();
  const auto and_rows = RunSql(
      engine_.get(), &ro,
      "SELECT k, ((SELECT COUNT(*) FROM s9_u WHERE s9_u.k = s9_t.k) > 0 AND "
      "(SELECT s9_w.v FROM s9_w WHERE s9_w.k = s9_t.k) = 1) FROM s9_t;");
  const auto or_rows = RunSql(
      engine_.get(), &ro,
      "SELECT k, ((SELECT COUNT(*) FROM s9_u WHERE s9_u.k = s9_t.k) = 0 OR "
      "(SELECT s9_w.v FROM s9_w WHERE s9_w.k = s9_t.k) = 1) FROM s9_t;");
  const auto where_exists_rows =
      RunSql(engine_.get(), &ro,
             "SELECT k FROM s9_t WHERE "
             "(SELECT s9_w.v FROM s9_w WHERE s9_w.k = s9_t.k) = 1 AND "
             "EXISTS (SELECT 1 FROM s9_u WHERE s9_u.k = s9_t.k);");
  const auto where_two_scalar_rows =
      RunSql(engine_.get(), &ro,
             "SELECT k FROM s9_t WHERE "
             "(SELECT s9_w.v FROM s9_w WHERE s9_w.k = s9_t.k) = 1 AND "
             "(SELECT s9_w2.v FROM s9_w2 WHERE s9_w2.k = s9_t.k) = 1;");
  const auto where_compound_throw_rows =
      RunSql(engine_.get(), &ro,
             "SELECT k FROM s9_t WHERE "
             "((1 / s9_t.z > 0) OR EXISTS (SELECT 1 FROM s9_w)) AND "
             "EXISTS (SELECT 1 FROM s9_u WHERE s9_u.k = s9_t.k);");
  auto null_and_scalar = engine_->Execute(
      ro,
      "SELECT k, (CAST(NULL AS BOOL) AND "
      "(SELECT s9_w.v FROM s9_w WHERE s9_w.k = s9_t.k) = 1) FROM s9_t;");
  bool null_and_failed = !null_and_scalar.HasValue();
  if (!null_and_failed) {
    Row r;
    while (null_and_scalar.Value().Next(&r)) {
    }
    null_and_failed = null_and_scalar.Value().GetStatus() != Status::kSuccess;
  }

  EXPECT_EQ(and_rows,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(false)})}));
  EXPECT_EQ(or_rows, (std::vector<Row>{Row({Value(int64_t{1}), Value(true)})}));
  EXPECT_TRUE(where_exists_rows.empty());
  EXPECT_TRUE(where_two_scalar_rows.empty());
  EXPECT_TRUE(where_compound_throw_rows.empty());
  EXPECT_TRUE(null_and_failed);
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       LogicalSelectRecordsCeFeedbackAndCountDistinctCaches) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE lc_t (k INT64, x INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE lc_u (k INT64);");
  (void)RunSql(engine_.get(), &rw,
               "INSERT INTO lc_t VALUES (1, 10), (2, 20), (3, 30), (1, 20);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO lc_u VALUES (1), (1), (2);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);

  engine_->CeFeedback().Clear();
  TransactionContext ro = database_->BeginContext();
  const auto subq_rows =
      RunSql(engine_.get(), &ro,
             "SELECT k, (SELECT COUNT(*) FROM lc_u WHERE lc_u.k = lc_t.k) "
             "FROM lc_t WHERE lc_t.x > 15 ORDER BY k;");
  EXPECT_EQ(subq_rows.size(), 3U);
  EXPECT_GE(engine_->CeFeedback().Size(), 1U);

  const uint64_t replays_before = PlanCacheStats().replays.load();
  const auto cd1 = RunSql(engine_.get(), &ro,
                          "SELECT COUNT(DISTINCT k) FROM lc_t WHERE x = 20;");
  const auto cd2 = RunSql(engine_.get(), &ro,
                          "SELECT COUNT(DISTINCT k) FROM lc_t WHERE x = 20;");
  const uint64_t replays_after_same = PlanCacheStats().replays.load();
  const auto cd3 = RunSql(engine_.get(), &ro,
                          "SELECT COUNT(DISTINCT k) FROM lc_t WHERE x = 10;");
  EXPECT_EQ(cd1, (std::vector<Row>{Row({Value(int64_t{2})})}));
  EXPECT_EQ(cd2, (std::vector<Row>{Row({Value(int64_t{2})})}));
  EXPECT_EQ(cd3, (std::vector<Row>{Row({Value(int64_t{1})})}));
  EXPECT_GT(replays_after_same, replays_before);
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, S8QuantifiedAggSubqueryAndArrayLimit) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE s8_d (id INT64, v INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE s8_u (d INT64, x INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE s8_empty (id INT64);");
  (void)RunSql(engine_.get(), &rw,
               "CREATE TABLE s8_flt (id INT64, f FLOAT64);");
  (void)RunSql(engine_.get(), &rw,
               "INSERT INTO s8_d VALUES (1, 10), (2, 20), (3, 30), (4, NULL);");
  (void)RunSql(engine_.get(), &rw,
               "INSERT INTO s8_u VALUES (1, 5), (1, 15), (2, 25), (2, 5), "
               "(3, 1);");
  (void)RunSql(
      engine_.get(), &rw,
      "INSERT INTO s8_flt VALUES (1, 1.0), (2, CAST('NaN' AS FLOAT64)), "
      "(3, 2.0), (4, NULL);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginContext();
  auto explain_text = [&](const std::string& sql) {
    const auto rows = RunSql(engine_.get(), &ro, sql);
    std::string out;
    for (const Row& r : rows) {
      if (r.Size() > 0 && !r[0].IsNull()) {
        out += r[0].AsString();
        out.push_back('\n');
      }
    }
    return out;
  };
  // = ANY / <> ALL / > ANY / > ALL.
  const auto eq_any = RunSql(
      engine_.get(), &ro,
      "SELECT id FROM s8_d WHERE id = ANY (SELECT d FROM s8_u) ORDER BY id;");
  const auto ne_all = RunSql(
      engine_.get(), &ro,
      "SELECT id FROM s8_d WHERE id <> ALL (SELECT d FROM s8_u) ORDER BY id;");
  const auto gt_any = RunSql(
      engine_.get(), &ro,
      "SELECT id FROM s8_d WHERE v > ANY (SELECT x FROM s8_u WHERE d = 1) "
      "ORDER BY id;");
  const auto gt_all = RunSql(
      engine_.get(), &ro,
      "SELECT id FROM s8_d WHERE v > ALL (SELECT x FROM s8_u WHERE d = 1) "
      "ORDER BY id;");
  // IEEE 754 NaN, NULL, and empty-set semantics for ordered op ALL (B1).
  const auto nan_gt_all =
      RunSql(engine_.get(), &ro,
             "SELECT id FROM s8_flt WHERE f > ALL (SELECT f2.f FROM s8_flt f2 "
             "WHERE f2.id = 1) ORDER BY id;");
  const auto one_gt_all_nan =
      RunSql(engine_.get(), &ro,
             "SELECT id FROM s8_flt WHERE f > ALL (SELECT f2.f FROM s8_flt f2 "
             "WHERE f2.id = 2) ORDER BY id;");
  const auto null_gt_all_empty = RunSql(
      engine_.get(), &ro,
      "SELECT id FROM s8_d WHERE v > ALL (SELECT x FROM s8_u WHERE d = 999) "
      "ORDER BY id;");
  const auto one_gt_all_null =
      RunSql(engine_.get(), &ro,
             "SELECT id FROM s8_d WHERE 1 > ALL (SELECT f FROM s8_flt "
             "WHERE id IN (3, 4)) ORDER BY id;");
  const auto ten_gt_all_null =
      RunSql(engine_.get(), &ro,
             "SELECT id FROM s8_d WHERE 10 > ALL (SELECT f FROM s8_flt "
             "WHERE id IN (3, 4)) ORDER BY id;");
  const auto corr_gt_all =
      RunSql(engine_.get(), &ro,
             "SELECT d.id FROM s8_d d WHERE d.v > ALL (SELECT u.x FROM s8_u u "
             "WHERE u.d = d.id) ORDER BY d.id;");
  // Scalar subquery in aggregating SELECT list (must NOT fall back).
  const std::string agg_subq_sql =
      "SELECT d.id, COUNT(*) AS cnt, "
      "(SELECT MAX(u.x) FROM s8_u u WHERE u.d = d.id) AS mx "
      "FROM s8_d d WHERE d.id <= 3 GROUP BY d.id ORDER BY d.id;";
  const std::string agg_subq_explain = explain_text("EXPLAIN " + agg_subq_sql);
  EXPECT_EQ(agg_subq_explain.find("SCALAR_SUBQUERY("), std::string::npos)
      << agg_subq_explain;
  EXPECT_EQ(agg_subq_explain.find("__tinylamb_grp_"), std::string::npos)
      << agg_subq_explain;
  const auto agg_subq = RunSql(engine_.get(), &ro, agg_subq_sql);
  const auto agg_expr_subq =
      RunSql(engine_.get(), &ro,
             "SELECT d.id, COUNT(*) + COALESCE((SELECT MAX(u.x) FROM s8_u u "
             "WHERE u.d = d.id), 0) AS total "
             "FROM s8_d d WHERE d.id <= 4 GROUP BY d.id HAVING COUNT(*) >= 1 "
             "ORDER BY total DESC, d.id;");
  const auto agg_ord_mx = RunSql(
      engine_.get(), &ro,
      "SELECT d.id, COUNT(*) AS cnt, "
      "(SELECT MAX(u.x) FROM s8_u u WHERE u.d = d.id) AS mx "
      "FROM s8_d d WHERE d.id <= 3 GROUP BY d.id ORDER BY mx DESC, d.id;");
  const auto agg_empty_global =
      RunSql(engine_.get(), &ro,
             "SELECT COUNT(*), (SELECT MAX(u.x) FROM s8_u u) FROM s8_empty;");
  const auto agg_alias_outer =
      RunSql(engine_.get(), &ro,
             "SELECT a.id, COUNT(*) AS cnt, "
             "(SELECT MAX(u.x) FROM s8_u u WHERE u.d = a.id) AS mx "
             "FROM s8_d a WHERE a.id <= 2 GROUP BY a.id ORDER BY a.id;");
  // Ungrouped column and subquery-inside-aggregate must still reject/fall back.
  EXPECT_FALSE(engine_
                   ->Prepare(ro,
                             "SELECT d.id, d.v, COUNT(*), "
                             "(SELECT MAX(u.x) FROM s8_u u WHERE u.d = d.id) "
                             "FROM s8_d d GROUP BY d.id;")
                   .HasValue());
  const std::string sum_subq_explain = explain_text(
      "EXPLAIN SELECT d.id, "
      "SUM((SELECT MAX(u.x) FROM s8_u u WHERE u.d = d.id)) "
      "FROM s8_d d WHERE d.id <= 2 GROUP BY d.id ORDER BY d.id;");
  EXPECT_NE(sum_subq_explain.find("call=%"), std::string::npos)
      << sum_subq_explain;
  // ARRAY(SELECT ... ORDER BY ... LIMIT n) lifted to ARRAY_AGG w/ inner limit.
  const std::string arr_lim_sql =
      "SELECT d.id, ARRAY(SELECT u.x FROM s8_u u "
      "WHERE u.d = d.id ORDER BY u.x DESC LIMIT 1) AS arr "
      "FROM s8_d d WHERE d.id <= 4 ORDER BY d.id;";
  const std::string arr_lim_explain = explain_text("EXPLAIN " + arr_lim_sql);
  EXPECT_NE(arr_lim_explain.find("__collection_"), std::string::npos)
      << arr_lim_explain;
  const auto arr_lim = RunSql(engine_.get(), &ro, arr_lim_sql);
  const auto arr_nulls_first =
      RunSql(engine_.get(), &ro,
             "SELECT d.id, ARRAY(SELECT f.f FROM s8_flt f WHERE f.id >= d.id "
             "ORDER BY f.f ASC NULLS FIRST LIMIT 1) AS arr "
             "FROM s8_d d WHERE d.id IN (3, 4) ORDER BY d.id;");
  const auto arr_nulls_last =
      RunSql(engine_.get(), &ro,
             "SELECT d.id, ARRAY(SELECT f.f FROM s8_flt f WHERE f.id >= d.id "
             "ORDER BY f.f ASC NULLS LAST LIMIT 1) AS arr "
             "FROM s8_d d WHERE d.id IN (3, 4) ORDER BY d.id;");

  EXPECT_EQ(eq_any, (std::vector<Row>{Row({Value(int64_t{1})}),
                                      Row({Value(int64_t{2})}),
                                      Row({Value(int64_t{3})})}));
  EXPECT_EQ(ne_all, (std::vector<Row>{Row({Value(int64_t{4})})}));
  EXPECT_EQ(gt_any, (std::vector<Row>{Row({Value(int64_t{1})}),
                                      Row({Value(int64_t{2})}),
                                      Row({Value(int64_t{3})})}));
  EXPECT_EQ(gt_all, (std::vector<Row>{Row({Value(int64_t{2})}),
                                      Row({Value(int64_t{3})})}));
  EXPECT_EQ(nan_gt_all, (std::vector<Row>{Row({Value(int64_t{3})})}));
  EXPECT_TRUE(one_gt_all_nan.empty());
  EXPECT_EQ(
      null_gt_all_empty,
      (std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                        Row({Value(int64_t{3})}), Row({Value(int64_t{4})})}));
  EXPECT_TRUE(one_gt_all_null.empty());
  EXPECT_TRUE(ten_gt_all_null.empty());
  EXPECT_EQ(corr_gt_all, (std::vector<Row>{Row({Value(int64_t{3})}),
                                           Row({Value(int64_t{4})})}));
  EXPECT_EQ(agg_subq,
            (std::vector<Row>{
                Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{15})}),
                Row({Value(int64_t{2}), Value(int64_t{1}), Value(int64_t{25})}),
                Row({Value(int64_t{3}), Value(int64_t{1}), Value(int64_t{1})}),
            }));
  EXPECT_EQ(agg_expr_subq,
            (std::vector<Row>{Row({Value(int64_t{2}), Value(int64_t{26})}),
                              Row({Value(int64_t{1}), Value(int64_t{16})}),
                              Row({Value(int64_t{3}), Value(int64_t{2})}),
                              Row({Value(int64_t{4}), Value(int64_t{1})})}));
  EXPECT_EQ(agg_ord_mx,
            (std::vector<Row>{
                Row({Value(int64_t{2}), Value(int64_t{1}), Value(int64_t{25})}),
                Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{15})}),
                Row({Value(int64_t{3}), Value(int64_t{1}), Value(int64_t{1})}),
            }));
  EXPECT_EQ(agg_empty_global,
            (std::vector<Row>{Row({Value(int64_t{0}), Value(int64_t{25})})}));
  EXPECT_EQ(agg_alias_outer,
            (std::vector<Row>{
                Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{15})}),
                Row({Value(int64_t{2}), Value(int64_t{1}), Value(int64_t{25})}),
            }));
  ASSERT_EQ(arr_lim.size(), 4U);
  EXPECT_EQ(arr_lim[0][1].ArrayElements(),
            (std::vector<Value>{Value(int64_t{15})}));
  EXPECT_EQ(arr_lim[1][1].ArrayElements(),
            (std::vector<Value>{Value(int64_t{25})}));
  EXPECT_EQ(arr_lim[2][1].ArrayElements(),
            (std::vector<Value>{Value(int64_t{1})}));
  EXPECT_TRUE(arr_lim[3][1].ArrayElements().empty());
  ASSERT_EQ(arr_nulls_first.size(), 2U);
  ASSERT_EQ(arr_nulls_first[0][1].ArrayElements().size(), 1U);
  EXPECT_TRUE(arr_nulls_first[0][1].ArrayElements()[0].IsNull());
  ASSERT_EQ(arr_nulls_first[1][1].ArrayElements().size(), 1U);
  EXPECT_TRUE(arr_nulls_first[1][1].ArrayElements()[0].IsNull());
  ASSERT_EQ(arr_nulls_last.size(), 2U);
  EXPECT_EQ(arr_nulls_last[0][1].ArrayElements(),
            (std::vector<Value>{Value(double{2.0})}));
  ASSERT_EQ(arr_nulls_last[1][1].ArrayElements().size(), 1U);
  EXPECT_TRUE(arr_nulls_last[1][1].ArrayElements()[0].IsNull());
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, UnionAllUnifiesIntegerBits) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE ub_i32 (x INT32);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE ub_i64 (x INT64);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO ub_i32 VALUES (1), (2);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO ub_i64 VALUES (3);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, mixed_res,
      engine_->Execute(ro,
                       "SELECT x FROM ub_i32 UNION ALL SELECT x FROM ub_i64;"));
  ASSERT_EQ(mixed_res.Columns().size(), 1U);
  EXPECT_EQ(mixed_res.Columns()[0].IntegerBits(), 64);
  const auto mixed_rows =
      RunSql(engine_.get(), &ro,
             "SELECT x FROM ub_i32 UNION ALL SELECT x FROM ub_i64 ORDER BY x;");
  EXPECT_EQ(mixed_rows, (std::vector<Row>{Row({Value(int64_t{1})}),
                                          Row({Value(int64_t{2})}),
                                          Row({Value(int64_t{3})})}));
  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, same_res,
      engine_->Execute(ro,
                       "SELECT x FROM ub_i32 UNION ALL SELECT x FROM ub_i32;"));
  ASSERT_EQ(same_res.Columns().size(), 1U);
  EXPECT_EQ(same_res.Columns()[0].IntegerBits(), 32);
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       DecorrelateProjectionOverSelectionDoesNotHoistThrowingTarget) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r2_t (k INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r2_u (k INT64, x INT64);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r2_t VALUES (1);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r2_u VALUES (1, 1), (2, 0);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginContext();
  const auto scalar_rows =
      RunSql(engine_.get(), &ro,
             "SELECT k, (SELECT 10 / u.x FROM r2_u u WHERE u.k = t.k) "
             "FROM r2_t t;");
  const auto exists_rows =
      RunSql(engine_.get(), &ro,
             "SELECT k FROM r2_t t WHERE EXISTS "
             "(SELECT 10 / u.x FROM r2_u u WHERE u.k = t.k);");

  ASSERT_EQ(scalar_rows.size(), 1U);
  EXPECT_EQ(scalar_rows[0][0], Value(int64_t{1}));
  EXPECT_DOUBLE_EQ(scalar_rows[0][1].AsDouble(), 10.0);
  EXPECT_EQ(exists_rows, (std::vector<Row>{Row({Value(int64_t{1})})}));
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       UnsafePlainWhereConjunctIsDeferredAboveSubqueryApply) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r3_t (k INT64, x INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r3_u (k INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r3_w (k INT64, v INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r3_a (id INT64, x INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r3_b (id INT64, x INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r3_one (k INT64);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r3_t VALUES (1, 0);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r3_w VALUES (1, 1), (1, 2);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r3_a VALUES (1, 0), (2, 0);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r3_b VALUES (1, 0), (2, 0);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r3_one VALUES (99);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginContext();
  const auto exists_rows =
      RunSql(engine_.get(), &ro,
             "SELECT k FROM r3_t WHERE 10 / r3_t.x > 0 AND "
             "EXISTS (SELECT 1 FROM r3_u WHERE r3_u.k = r3_t.k);");
  const auto scalar_rows =
      RunSql(engine_.get(), &ro,
             "SELECT k FROM r3_t WHERE 10 / r3_t.x > 0 AND "
             "(SELECT r3_w.v FROM r3_w WHERE r3_w.k = r3_t.k) = 1 AND "
             "EXISTS (SELECT 1 FROM r3_u WHERE r3_u.k = r3_t.k);");
  const auto scalar_nonmatch_rows =
      RunSql(engine_.get(), &ro,
             "SELECT k FROM r3_t WHERE 10 / r3_t.x > 0 AND "
             "(SELECT r3_w.v FROM r3_w WHERE r3_w.k = r3_t.k) = 1 AND "
             "EXISTS (SELECT 1 FROM r3_one o WHERE o.k = r3_t.k);");
  const auto multi_tbl_rows = RunSql(
      engine_.get(), &ro,
      "SELECT a.id FROM r3_a a JOIN r3_b b ON a.id = b.id "
      "WHERE 10 / (a.x + b.x) > 0 AND "
      "EXISTS (SELECT 1 FROM r3_one o WHERE o.k = a.id AND o.k = b.id);");

  EXPECT_TRUE(exists_rows.empty());
  EXPECT_TRUE(scalar_rows.empty());
  EXPECT_TRUE(scalar_nonmatch_rows.empty());
  EXPECT_TRUE(multi_tbl_rows.empty());
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       ProvenAtMostOneRowScalarSubqueryPrecedesMultiRowScalarAndDecorrelates) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r8_d (m INT64, y INT64);");
  (void)RunSql(engine_.get(), &rw,
               "CREATE TABLE r8_i (cat INT64, price DOUBLE);");
  (void)RunSql(engine_.get(), &rw,
               "INSERT INTO r8_d VALUES (1, 2000), (2, 2001);");
  (void)RunSql(engine_.get(), &rw,
               "INSERT INTO r8_i VALUES (1, 10.0), (1, 20.0), (2, 5.0);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginContext();
  const std::string count_shape =
      "SELECT i.cat, i.price FROM r8_d d, r8_i i "
      "WHERE d.m = (SELECT DISTINCT d2.m FROM r8_d d2 WHERE d2.y = 2000) "
      "AND i.cat < (SELECT COUNT(*) FROM r8_i j WHERE j.cat = i.cat);";
  const auto exp_rows = RunSql(engine_.get(), &ro, "EXPLAIN " + count_shape);
  std::string exp_text;
  for (const Row& r : exp_rows) {
    if (r.Size() > 0 && !r[0].IsNull()) {
      exp_text += r[0].AsString() + "\n";
    }
  }
  const auto rows = RunSql(engine_.get(), &ro, count_shape);

  EXPECT_NE(exp_text.find("rbo:apply_decorrelate"), std::string::npos)
      << exp_text;
  EXPECT_EQ(exp_text.find("SCALAR_SUBQUERY("), std::string::npos) << exp_text;
  ASSERT_EQ(rows.size(), 2U);

  // Double AVG can overflow to Inf, so tolerant WHERE must still suppress it
  // when the sibling predicate rejects the row.
  TransactionContext rw2 = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw2,
               "INSERT INTO r8_i VALUES (2, 1e308), (2, 1e308);");
  ASSERT_EQ(rw2.PreCommit(), Status::kSuccess);
  TransactionContext ro2 = database_->BeginContext();
  const auto avg_rows =
      RunSql(engine_.get(), &ro2,
             "SELECT i.cat FROM r8_d d, r8_i i "
             "WHERE i.cat = 1 "
             "AND d.m = (SELECT DISTINCT d2.m FROM r8_d d2 WHERE d2.y = 9999) "
             "AND i.price > 1.2 * (SELECT AVG(j.price) FROM r8_i j "
             "                     WHERE j.cat = 2);");
  EXPECT_TRUE(avg_rows.empty());

  // Uncorrelated deferred scalar subquery returning 0 rows yields no matches,
  // and returning >1 rows still raises an error when the row is not rejected.
  const auto zero_rows = RunSql(
      engine_.get(), &ro2,
      "SELECT i.cat FROM r8_d d, r8_i i "
      "WHERE d.m = (SELECT DISTINCT d2.m FROM r8_d d2 WHERE d2.y = 9999) "
      "AND i.cat < (SELECT COUNT(*) FROM r8_i j WHERE j.cat = i.cat);");
  EXPECT_TRUE(zero_rows.empty());

  (void)RunSql(engine_.get(), &ro2, "INSERT INTO r8_d VALUES (3, 2000);");
  auto multi_res = engine_->Execute(
      ro2,
      "SELECT i.cat FROM r8_d d, r8_i i "
      "WHERE d.m = (SELECT DISTINCT d2.m FROM r8_d d2 WHERE d2.y = 2000) "
      "AND i.cat < (SELECT COUNT(*) FROM r8_i j WHERE j.cat = i.cat);");
  bool multi_failed = !multi_res.HasValue();
  if (!multi_failed) {
    Row r;
    while (multi_res.Value().Next(&r)) {
    }
    multi_failed = multi_res.Value().GetStatus() != Status::kSuccess;
  }
  EXPECT_TRUE(multi_failed);
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
  EXPECT_EQ(ro2.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       AvgDoubleScalarSubqueryDecorrelatesAndMatchesInfSemantics) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r8q6_d (m INT64, y INT64);");
  (void)RunSql(engine_.get(), &rw,
               "CREATE TABLE r8q6_i (cat INT64, price DOUBLE);");
  (void)RunSql(engine_.get(), &rw,
               "INSERT INTO r8q6_d VALUES (1, 2000), (2, 2001);");
  (void)RunSql(engine_.get(), &rw,
               "INSERT INTO r8q6_i VALUES (1, 10.0), (1, 20.0), (2, 1e308), "
               "(2, 1e308), (3, 1.5e308);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);
  TransactionContext ro = database_->BeginContext();
  const std::string q6_zero =
      "SELECT i.cat FROM r8q6_d d, r8q6_i i "
      "WHERE d.m = (SELECT DISTINCT d2.m FROM r8q6_d d2 WHERE d2.y = 9999) "
      "AND i.price > 1.2 * (SELECT AVG(j.price) FROM r8q6_i j "
      "                     WHERE j.cat = i.cat);";
  const std::string q6_hit =
      "SELECT i.cat FROM r8q6_d d, r8q6_i i "
      "WHERE d.m = (SELECT DISTINCT d2.m FROM r8q6_d d2 WHERE d2.y = 2000) "
      "AND i.cat = 1 "
      "AND i.price > 1.2 * (SELECT AVG(j.price) FROM r8q6_i j "
      "                     WHERE j.cat = i.cat);";
  const std::string q6_inf =
      "SELECT i.cat FROM r8q6_d d, r8q6_i i "
      "WHERE d.m = (SELECT DISTINCT d2.m FROM r8q6_d d2 WHERE d2.y = 2000) "
      "AND i.cat <= 2 "
      "AND i.price > 1.2 * (SELECT AVG(j.price) FROM r8q6_i j "
      "                     WHERE j.cat = i.cat);";
  const std::string q6_ovf =
      "SELECT i.cat FROM r8q6_d d, r8q6_i i "
      "WHERE d.m = (SELECT DISTINCT d2.m FROM r8q6_d d2 WHERE d2.y = 2000) "
      "AND i.price > 1.2 * (SELECT AVG(j.price) FROM r8q6_i j "
      "                     WHERE j.cat = i.cat);";

  const auto exp_rows = RunSql(engine_.get(), &ro, "EXPLAIN " + q6_hit);
  std::string exp_text;
  for (const Row& r : exp_rows) {
    if (r.Size() > 0 && !r[0].IsNull()) {
      exp_text += r[0].AsString() + "\n";
    }
  }
  const auto zero_rows = RunSql(engine_.get(), &ro, q6_zero);
  const auto hit_rows = RunSql(engine_.get(), &ro, q6_hit);
  const auto inf_rows = RunSql(engine_.get(), &ro, q6_inf);
  const auto raw_avg = RunSql(engine_.get(), &ro,
                              "SELECT AVG(price) FROM r8q6_i WHERE cat = 2;");
  auto ovf_res = engine_->Execute(ro, q6_ovf);
  bool ovf_failed = !ovf_res.HasValue();
  if (!ovf_failed) {
    Row r;
    while (ovf_res.Value().Next(&r)) {
    }
    ovf_failed =
        ovf_res.Value().GetStatus().GetCode() == StatusCode::kIsInfinity;
  }

  EXPECT_NE(exp_text.find("rbo:apply_decorrelate"), std::string::npos)
      << exp_text;
  EXPECT_EQ(exp_text.find("SCALAR_SUBQUERY("), std::string::npos) << exp_text;
  EXPECT_TRUE(zero_rows.empty());
  ASSERT_EQ(hit_rows.size(), 1U);
  EXPECT_EQ(hit_rows[0][0], Value(int64_t{1}));
  ASSERT_EQ(inf_rows.size(), 1U);
  EXPECT_EQ(inf_rows[0][0], Value(int64_t{1}));
  ASSERT_EQ(raw_avg.size(), 1U);
  EXPECT_TRUE(std::isinf(raw_avg[0][0].AsDouble()));
  EXPECT_TRUE(ovf_failed);
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       DeferredUncorrScalarLeafJoinPreservesErrorAndPushesDown) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE q6l_d (k INT64, m INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE q6l_e (k INT64, m INT64);");
  (void)RunSql(engine_.get(), &rw,
               "CREATE TABLE q6l_i (k INT64, cat INT64, price DOUBLE);");
  (void)RunSql(engine_.get(), &rw,
               "INSERT INTO q6l_d VALUES (1, 10), (2, 20), (3, 99);");
  (void)RunSql(engine_.get(), &rw,
               "INSERT INTO q6l_i VALUES (1, 1, 10.0), (2, 1, 20.0), "
               "(3, 2, 1.5e308);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE q6l_s (m INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE q6l_s2 (m INT64, y INT64);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO q6l_s VALUES (1), (2), (3);");
  (void)RunSql(engine_.get(), &rw,
               "INSERT INTO q6l_s2 VALUES (1, 2000), (2, 2001);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginContext();
  auto run_err = [&](const std::string& sql) -> std::string {
    auto res = engine_->Execute(ro, sql);
    if (!res.HasValue()) {
      return engine_->LastError().empty() ? ToString(res.GetStatus())
                                          : engine_->LastError();
    }
    Row r;
    while (res.Value().Next(&r)) {
    }
    return res.Value().GetStatus().ok()
               ? std::string{}
               : (std::string(ToString(res.Value().GetStatus().GetCode())) +
                  ": " + std::string(res.Value().GetStatus().GetMessage()));
  };
  const std::string q_push =
      "SELECT i.cat FROM q6l_d d, q6l_i i "
      "WHERE d.k = i.k "
      "AND d.m = (SELECT DISTINCT d2.m FROM q6l_d d2 WHERE d2.k = 1) "
      "AND i.price > 1.2 * (SELECT AVG(j.price) FROM q6l_i j "
      "                     WHERE j.cat = i.cat);";
  const std::string q_multi_unmatched =
      "SELECT i.cat FROM q6l_d d, q6l_i i "
      "WHERE d.k = i.k AND d.m = 99 "
      "AND d.m = (SELECT DISTINCT d2.m FROM q6l_d d2 WHERE d2.k <= 2) "
      "AND i.price > 1.2 * (SELECT AVG(j.price) FROM q6l_i j "
      "                     WHERE j.cat = i.cat);";
  const std::string q_multi_ovf =
      "SELECT i.cat FROM q6l_d d, q6l_i i "
      "WHERE d.k = i.k "
      "AND d.m = (SELECT DISTINCT d2.m FROM q6l_d d2 WHERE d2.k <= 2) "
      "AND i.price > 1.2 * (SELECT AVG(j.price) FROM q6l_i j "
      "                     WHERE j.cat = i.cat);";
  const std::string q_multi_empty_outer =
      "SELECT i.cat FROM q6l_e d, q6l_i i "
      "WHERE d.k = i.k "
      "AND d.m = (SELECT DISTINCT d2.m FROM q6l_d d2 WHERE d2.k <= 2) "
      "AND i.price > 1.2 * (SELECT AVG(j.price) FROM q6l_i j "
      "                     WHERE j.cat = i.cat);";
  const std::string q_zero_suppress_ovf =
      "SELECT i.cat FROM q6l_d d, q6l_i i "
      "WHERE d.k = i.k "
      "AND d.m = (SELECT DISTINCT d2.m FROM q6l_d d2 WHERE d2.k = 999) "
      "AND i.price > 1.2 * (SELECT AVG(j.price) FROM q6l_i j "
      "                     WHERE j.cat = i.cat);";
  const std::string q_one_ovf =
      "SELECT i.cat FROM q6l_d d, q6l_i i "
      "WHERE d.k = i.k "
      "AND d.m = (SELECT DISTINCT d2.m FROM q6l_d d2 WHERE d2.k = 3) "
      "AND i.price > 1.2 * (SELECT AVG(j.price) FROM q6l_i j "
      "                     WHERE j.cat = i.cat);";
  const std::string q_same_rel =
      "SELECT q6l_d.m FROM q6l_d, q6l_i i "
      "WHERE q6l_d.k = i.k AND q6l_d.k = 2 "
      "AND q6l_d.m = (SELECT DISTINCT q6l_d.m FROM q6l_d WHERE q6l_d.k = 2) "
      "AND i.price > 1.2 * (SELECT AVG(j.price) FROM q6l_i j "
      "                     WHERE j.cat = i.cat);";
  const std::string q_single_div =
      "SELECT d.m FROM q6l_s d "
      "WHERE d.m = (SELECT m FROM q6l_s2 WHERE y = 2000) "
      "AND 10 / d.m > 0;";
  const std::string q_single_two =
      "SELECT d.m FROM q6l_s d "
      "WHERE d.m = (SELECT m FROM q6l_s2 WHERE y = 2000) "
      "AND d.m <= (SELECT m FROM q6l_s2 WHERE y = 2001);";
  const std::string q_single_multi =
      "SELECT d.m FROM q6l_s d "
      "WHERE d.m = (SELECT m FROM q6l_s2) "
      "AND d.m <= (SELECT m FROM q6l_s2 WHERE y = 2001);";
  const std::string q_single_between =
      "SELECT d.m FROM q6l_s d "
      "WHERE d.m BETWEEN (SELECT m FROM q6l_s2 WHERE y = 2000) "
      "AND (SELECT m FROM q6l_s2 WHERE y = 2001);";
  const std::string q_safe_avg =
      "SELECT i.cat FROM q6l_d d, q6l_i i "
      "WHERE d.k = i.k "
      "AND d.m = (SELECT DISTINCT d2.m FROM q6l_d d2 WHERE d2.k = 2) "
      "AND i.price > (SELECT AVG(j.price) FROM q6l_i j "
      "               WHERE j.cat = i.cat);";

  const auto exp_rows = RunSql(engine_.get(), &ro, "EXPLAIN " + q_push);
  std::string exp_text;
  for (const Row& r : exp_rows) {
    if (r.Size() > 0 && !r[0].IsNull()) {
      exp_text += r[0].AsString() + "\n";
    }
  }
  const auto push_rows = RunSql(engine_.get(), &ro, q_push);
  const std::string multi_err = run_err(q_multi_unmatched);
  const std::string multi_ovf_err = run_err(q_multi_ovf);
  const auto empty_outer_rows = RunSql(engine_.get(), &ro, q_multi_empty_outer);
  const auto zero_rows = RunSql(engine_.get(), &ro, q_zero_suppress_ovf);
  const std::string ovf_err = run_err(q_one_ovf);
  const auto same_rel_rows = RunSql(engine_.get(), &ro, q_same_rel);
  const auto single_div_rows = RunSql(engine_.get(), &ro, q_single_div);
  const auto single_two_rows = RunSql(engine_.get(), &ro, q_single_two);
  const std::string single_multi_err = run_err(q_single_multi);
  const auto single_between_rows = RunSql(engine_.get(), &ro, q_single_between);
  const auto safe_avg_rows = RunSql(engine_.get(), &ro, q_safe_avg);

  EXPECT_NE(exp_text.find("rbo:apply_decorrelate"), std::string::npos)
      << exp_text;
  EXPECT_EQ(exp_text.find("SCALAR_SUBQUERY("), std::string::npos) << exp_text;
  EXPECT_NE(exp_text.find("(__sq_cnt_"), std::string::npos) << exp_text;
  EXPECT_TRUE(push_rows.empty());
  EXPECT_NE(multi_err.find("Scalar subquery produced more than one row"),
            std::string::npos)
      << multi_err;
  EXPECT_NE(multi_ovf_err.find("Scalar subquery produced more than one row"),
            std::string::npos)
      << multi_ovf_err;
  EXPECT_TRUE(empty_outer_rows.empty());
  EXPECT_TRUE(zero_rows.empty());
  EXPECT_NE(ovf_err.find("IsInfinity"), std::string::npos) << ovf_err;
  ASSERT_EQ(same_rel_rows.size(), 1U);
  EXPECT_EQ(same_rel_rows[0][0], Value(int64_t{20}));
  ASSERT_EQ(single_div_rows.size(), 1U);
  EXPECT_EQ(single_div_rows[0][0], Value(int64_t{1}));
  ASSERT_EQ(single_two_rows.size(), 1U);
  EXPECT_EQ(single_two_rows[0][0], Value(int64_t{1}));
  EXPECT_NE(single_multi_err.find("Scalar subquery produced more than one row"),
            std::string::npos)
      << single_multi_err;
  ASSERT_EQ(single_between_rows.size(), 2U);
  ASSERT_EQ(safe_avg_rows.size(), 1U);
  EXPECT_EQ(safe_avg_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       NonInnerOnThrowingBeforeEquiKeyThrowsInsteadOfUsingMergeJoin) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE rj2_l (k INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE rj2_r (k INT64, z INT64);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO rj2_l VALUES (2);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO rj2_r VALUES (3, 1), (1, 99);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginContext();
  for (const std::string& sql :
       {std::string("SELECT l5.k, r5.z FROM rj2_l l5 LEFT JOIN rj2_r r5 "
                    "ON (10 / (l5.k - 2) > 0) AND l5.k = r5.k;"),
        std::string("SELECT l5.k, r5.z FROM rj2_l l5 LEFT JOIN rj2_r r5 "
                    "ON (10 / (l5.k + r5.k - 5) > 0) AND l5.k = r5.k;")}) {
    auto res = engine_->Execute(ro, sql);
    bool failed = !res.HasValue();
    if (!failed) {
      Row r;
      while (res.Value().Next(&r)) {
      }
      failed = res.Value().GetStatus() != Status::kSuccess;
    }
    EXPECT_TRUE(failed) << sql;
  }
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       PostAggSubqueryRejectsNonGroupedColumnInsteadOfBindingOuter) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r7_o (id INT64, x INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r7_t (k INT64, x INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r7_s (y INT64, v INT64);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r7_o VALUES (1, 10);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r7_t VALUES (1, 20);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r7_s VALUES (10, 99);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginContext();
  auto res =
      engine_->Execute(ro,
                       "SELECT o.id FROM r7_o o WHERE o.id IN "
                       "(SELECT (SELECT MAX(s.v) FROM r7_s s WHERE s.y = x) "
                       "FROM r7_t t GROUP BY t.k);");
  bool failed = !res.HasValue();
  if (!failed) {
    Row r;
    while (res.Value().Next(&r)) {
    }
    failed = res.Value().GetStatus() != Status::kSuccess;
  }
  EXPECT_TRUE(failed);
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, FallbackDefersUnsafePlainWhereAboveExistsSubquery) {
  TransactionContext rw = database_->BeginContext();
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r3f_a (id INT64, x INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r3f_b (id INT64, x INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r3f_one (k INT64);");
  (void)RunSql(engine_.get(), &rw,
               "CREATE TABLE r3s_a (id INT64, x INT64, y INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r3s_b (id INT64, x INT64);");
  (void)RunSql(engine_.get(), &rw, "CREATE TABLE r3s_one (k INT64);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r3f_a VALUES (1, 0), (2, 0);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r3f_b VALUES (1, 0), (2, 0);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r3f_one VALUES (1), (2), (3);");
  (void)RunSql(engine_.get(), &rw,
               "INSERT INTO r3s_a VALUES (1, -1, 0), (2, 1, 5);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r3s_b VALUES (1, -1), (2, 1);");
  (void)RunSql(engine_.get(), &rw, "INSERT INTO r3s_one VALUES (1);");
  ASSERT_EQ(rw.PreCommit(), Status::kSuccess);

  TransactionContext ro = database_->BeginContext();
  const auto expr_corr_rows =
      RunSql(engine_.get(), &ro,
             "SELECT a.id FROM r3f_a a JOIN r3f_b b ON a.id = b.id "
             "WHERE 10 / (a.x + b.x) > 0 AND "
             "EXISTS (SELECT 1 FROM r3f_one o WHERE o.k = a.id + b.id + 100);");
  const auto uncorr_rows =
      RunSql(engine_.get(), &ro,
             "SELECT a.id FROM r3f_a a JOIN r3f_b b ON a.id = b.id "
             "WHERE 10 / (a.x + b.x) > 0 AND "
             "EXISTS (SELECT 1 FROM r3f_one o WHERE o.k = 999);");
  const auto defer_proj_rows =
      RunSql(engine_.get(), &ro,
             "SELECT 10 / a.y FROM r3s_a a JOIN r3s_b b ON a.id = b.id "
             "WHERE 10 / (a.x + b.x) > 0 AND "
             "EXISTS (SELECT 1 FROM r3s_one WHERE r3s_one.k = 1);");
  const auto defer_proj_subq_rows =
      RunSql(engine_.get(), &ro,
             "SELECT a.id, (SELECT 10 / a.y FROM r3s_one) "
             "FROM r3s_a a JOIN r3s_b b ON a.id = b.id "
             "WHERE 10 / (a.x + b.x) > 0 AND "
             "EXISTS (SELECT 1 FROM r3s_one WHERE r3s_one.k = 1);");
  const auto synth_alias_rows =
      RunSql(engine_.get(), &ro,
             "SELECT a.id AS __r3_def_0 FROM r3s_a a JOIN r3s_b b "
             "ON a.id = b.id WHERE 10 / (a.x + b.x) > 0 AND "
             "EXISTS (SELECT 1 FROM r3s_one WHERE r3s_one.k = 1);");
  const auto dup_alias_rows =
      RunSql(engine_.get(), &ro,
             "SELECT a.id + 10 AS k, b.id + 20 AS k FROM r3s_a a JOIN r3s_b b "
             "ON a.id = b.id WHERE 10 / (a.x + b.x) > 0 AND "
             "EXISTS (SELECT 1 FROM r3s_one WHERE r3s_one.k = 1);");

  EXPECT_TRUE(expr_corr_rows.empty());
  EXPECT_TRUE(uncorr_rows.empty());
  ASSERT_EQ(defer_proj_rows.size(), 1U);
  EXPECT_EQ(defer_proj_rows[0][0], Value(int64_t{2}));
  ASSERT_EQ(defer_proj_subq_rows.size(), 1U);
  EXPECT_EQ(defer_proj_subq_rows[0][0], Value(int64_t{2}));
  EXPECT_EQ(defer_proj_subq_rows[0][1], Value(int64_t{2}));
  ASSERT_EQ(synth_alias_rows.size(), 1U);
  EXPECT_EQ(synth_alias_rows[0][0], Value(int64_t{2}));
  ASSERT_EQ(dup_alias_rows.size(), 1U);
  EXPECT_EQ(dup_alias_rows[0][0], Value(int64_t{12}));
  EXPECT_EQ(dup_alias_rows[0][1], Value(int64_t{22}));
  EXPECT_EQ(ro.txn_.Abort(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest, TryOptimizeLogicalSelectPspBucketsReplaysAndGuards) {
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();
  const ScopeExit cleanup([] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    CurrentPspTemplates().Clear();
  });

  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lpsp_d (id INT64 PRIMARY KEY, grp INT64)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lpsp_f (id INT64 PRIMARY KEY, d_id INT64, tag INT64)");
    std::string ins_d = "INSERT INTO lpsp_d VALUES ";
    std::string ins_f = "INSERT INTO lpsp_f VALUES ";
    for (int i = 0; i < 200; ++i) {
      if (i > 0) {
        ins_d += ", ";
        ins_f += ", ";
      }
      const int grp = (i < 190) ? 1 : (i - 188);
      const int tag = (i < 180) ? 1 : (i < 190 ? 2 : 3);
      const int d_id =
          (tag == 1) ? i : (tag == 2 ? (180 + (i % 5)) : (190 + (i % 4)));
      ins_d += "(" + std::to_string(i) + ", " + std::to_string(grp) + ")";
      ins_f += "(" + std::to_string(i) + ", " + std::to_string(d_id) + ", " +
               std::to_string(tag) + ")";
    }
    RunSql(engine_.get(), &setup, ins_d);
    RunSql(engine_.get(), &setup, ins_f);
    RunSql(engine_.get(), &setup, "ANALYZE lpsp_d");
    RunSql(engine_.get(), &setup, "ANALYZE lpsp_f");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  TransactionContext ctx = database_->BeginReadOnlyContext();
  const std::string q_single_common =
      "SELECT COUNT(DISTINCT d_id) FROM lpsp_f WHERE tag = 1";
  const std::string q_single_rare1 =
      "SELECT COUNT(DISTINCT d_id) FROM lpsp_f WHERE tag = 2";
  const std::string q_single_rare2 =
      "SELECT COUNT(DISTINCT d_id) FROM lpsp_f WHERE tag = 3";
  const uint64_t fills0 = PlanCacheStats().fills.load();

  const auto r_s1 = RunSql(engine_.get(), &ctx, q_single_common);
  const auto r_s2 = RunSql(engine_.get(), &ctx, q_single_rare1);
  const uint64_t fills_after_single_pair = PlanCacheStats().fills.load();
  const uint64_t replays_before_single_hit = PlanCacheStats().replays.load();
  const auto r_s3 = RunSql(engine_.get(), &ctx, q_single_rare2);
  const uint64_t replays_after_single_hit = PlanCacheStats().replays.load();
  const uint64_t fills_after_single_hit = PlanCacheStats().fills.load();

  EXPECT_EQ(r_s1, std::vector<Row>({Row({Value(int64_t{180})})}));
  EXPECT_EQ(r_s2, std::vector<Row>({Row({Value(int64_t{5})})}));
  EXPECT_EQ(r_s3, std::vector<Row>({Row({Value(int64_t{4})})}));
  EXPECT_EQ(fills_after_single_pair, fills0 + 2);
  EXPECT_EQ(replays_after_single_hit, replays_before_single_hit + 1);
  EXPECT_EQ(fills_after_single_hit, fills0 + 2);
  EXPECT_EQ(CurrentPspTemplates().Size(), 1U);

  const std::string q_join_common =
      "SELECT d.grp, COUNT(DISTINCT f.id) AS cnt "
      "FROM lpsp_f f JOIN lpsp_d d ON f.d_id = d.id "
      "WHERE d.grp = 1 GROUP BY d.grp HAVING COUNT(DISTINCT f.id) > 0";
  const std::string q_join_rare1 =
      "SELECT d.grp, COUNT(DISTINCT f.id) AS cnt "
      "FROM lpsp_f f JOIN lpsp_d d ON f.d_id = d.id "
      "WHERE d.grp = 2 GROUP BY d.grp HAVING COUNT(DISTINCT f.id) > 0";
  const std::string q_join_rare2 =
      "SELECT d.grp, COUNT(DISTINCT f.id) AS cnt "
      "FROM lpsp_f f JOIN lpsp_d d ON f.d_id = d.id "
      "WHERE d.grp = 3 GROUP BY d.grp HAVING COUNT(DISTINCT f.id) > 0";
  const std::string q_join_rare2_hi =
      "SELECT d.grp, COUNT(DISTINCT f.id) AS cnt "
      "FROM lpsp_f f JOIN lpsp_d d ON f.d_id = d.id "
      "WHERE d.grp = 3 GROUP BY d.grp HAVING COUNT(DISTINCT f.id) > 50";
  const uint64_t fills_join0 = PlanCacheStats().fills.load();

  const auto r_j1 = RunSql(engine_.get(), &ctx, q_join_common);
  const auto r_j2 = RunSql(engine_.get(), &ctx, q_join_rare1);
  const uint64_t fills_join_pair = PlanCacheStats().fills.load();
  const uint64_t replays_join0 = PlanCacheStats().replays.load();
  const auto r_j3 = RunSql(engine_.get(), &ctx, q_join_rare2);
  const auto r_j3_hi = RunSql(engine_.get(), &ctx, q_join_rare2_hi);

  EXPECT_EQ(r_j1,
            std::vector<Row>({Row({Value(int64_t{1}), Value(int64_t{190})})}));
  EXPECT_EQ(r_j2,
            std::vector<Row>({Row({Value(int64_t{2}), Value(int64_t{2})})}));
  EXPECT_EQ(r_j3,
            std::vector<Row>({Row({Value(int64_t{3}), Value(int64_t{2})})}));
  EXPECT_TRUE(r_j3_hi.empty());
  EXPECT_EQ(fills_join_pair, fills_join0 + 2);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_join0 + 2);
  EXPECT_EQ(PlanCacheStats().fills.load(), fills_join0 + 2);
  EXPECT_EQ(CurrentPspTemplates().Size(), 2U);

  const auto r_lj1 =
      RunSql(engine_.get(), &ctx,
             "SELECT f.id, COUNT(DISTINCT d.grp) "
             "FROM lpsp_f f LEFT JOIN lpsp_d d ON f.d_id = d.id AND d.grp = 2 "
             "WHERE f.id = 0 GROUP BY f.id");
  const auto r_lj2 =
      RunSql(engine_.get(), &ctx,
             "SELECT f.id, COUNT(DISTINCT d.grp) "
             "FROM lpsp_f f LEFT JOIN lpsp_d d ON f.d_id = d.id AND d.grp = 2 "
             "WHERE f.id = 192 GROUP BY f.id");

  EXPECT_EQ(r_lj1,
            std::vector<Row>({Row({Value(int64_t{0}), Value(int64_t{0})})}));
  EXPECT_EQ(r_lj2,
            std::vector<Row>({Row({Value(int64_t{192}), Value(int64_t{1})})}));

  const auto r_c1 = RunSql(engine_.get(), &ctx,
                           "SELECT COUNT(DISTINCT f.id) "
                           "FROM lpsp_f f JOIN lpsp_d d ON f.d_id = d.id "
                           "WHERE d.grp = 2 AND d.grp = 3");
  const auto r_c2 = RunSql(engine_.get(), &ctx,
                           "SELECT COUNT(DISTINCT f.id) "
                           "FROM lpsp_f f JOIN lpsp_d d ON f.d_id = d.id "
                           "WHERE d.grp = 2 AND d.grp = 2");

  EXPECT_EQ(r_c1, std::vector<Row>({Row({Value(int64_t{0})})}));
  EXPECT_EQ(r_c2, std::vector<Row>({Row({Value(int64_t{2})})}));

  const uint64_t replays_or0 = PlanCacheStats().replays.load();
  const auto r_or1 = RunSql(engine_.get(), &ctx,
                            "SELECT COUNT(DISTINCT f.id) "
                            "FROM lpsp_f f JOIN lpsp_d d ON f.d_id = d.id "
                            "WHERE d.grp = 2 OR d.grp = 3");
  const auto r_or2 = RunSql(engine_.get(), &ctx,
                            "SELECT COUNT(DISTINCT f.id) "
                            "FROM lpsp_f f JOIN lpsp_d d ON f.d_id = d.id "
                            "WHERE d.grp = 4 OR d.grp = 5");

  EXPECT_EQ(r_or1, std::vector<Row>({Row({Value(int64_t{4})})}));
  EXPECT_EQ(r_or2, std::vector<Row>({Row({Value(int64_t{6})})}));
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_or0);

  const uint64_t fills_ord0 = PlanCacheStats().fills.load();
  const uint64_t replays_ord0 = PlanCacheStats().replays.load();
  const auto r_ord1 = RunSql(engine_.get(), &ctx,
                             "SELECT tag, COUNT(DISTINCT d_id) FROM lpsp_f "
                             "WHERE tag = 2 GROUP BY 1");
  const auto r_ord2 = RunSql(engine_.get(), &ctx,
                             "SELECT tag, COUNT(DISTINCT d_id) FROM lpsp_f "
                             "WHERE tag = 3 GROUP BY 1");

  EXPECT_EQ(r_ord1,
            std::vector<Row>({Row({Value(int64_t{2}), Value(int64_t{5})})}));
  EXPECT_EQ(r_ord2,
            std::vector<Row>({Row({Value(int64_t{3}), Value(int64_t{4})})}));
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_ord0);
  EXPECT_EQ(PlanCacheStats().fills.load(), fills_ord0 + 2);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       TryOptimizeLogicalSelectIntermediateCeFeedbackAndSubqueryIsolation) {
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  {
    TransactionContext setup = database_->BeginContext();
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lce_a (id INT64 NOT NULL, k INT64 NOT NULL, "
           "m INT64 NOT NULL)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lce_b (id INT64 NOT NULL, k INT64 NOT NULL, "
           "m INT64 NOT NULL)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lce_c (id INT64 NOT NULL, k INT64 NOT NULL, "
           "m INT64 NOT NULL)");
    RunSql(engine_.get(), &setup,
           "CREATE TABLE lce_d (id INT64 NOT NULL, v INT64 NOT NULL)");
    std::string vals_abc;
    for (int i = 0; i < 200; ++i) {
      if (i > 0) vals_abc += ", ";
      const int km = i % 20;
      vals_abc += "(" + std::to_string(i) + ", " + std::to_string(km) + ", " +
                  std::to_string(km) + ")";
    }
    RunSql(engine_.get(), &setup, "INSERT INTO lce_a VALUES " + vals_abc);
    RunSql(engine_.get(), &setup, "INSERT INTO lce_b VALUES " + vals_abc);
    RunSql(engine_.get(), &setup, "INSERT INTO lce_c VALUES " + vals_abc);
    std::string vals_d;
    for (int i = 0; i < 50; ++i) {
      if (i > 0) vals_d += ", ";
      vals_d += "(" + std::to_string(i) + ", " + std::to_string(i) + ")";
    }
    RunSql(engine_.get(), &setup, "INSERT INTO lce_d VALUES " + vals_d);
    RunSql(engine_.get(), &setup, "ANALYZE lce_a");
    RunSql(engine_.get(), &setup, "ANALYZE lce_b");
    RunSql(engine_.get(), &setup, "ANALYZE lce_c");
    RunSql(engine_.get(), &setup, "ANALYZE lce_d");
    ASSERT_EQ(setup.PreCommit(), Status::kSuccess);
  }

  engine_->CeFeedback().Clear();
  TransactionContext ctx = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, ctx.GetTable("lce_a"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, ctx.GetTable("lce_b"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tc, ctx.GetTable("lce_c"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, td, ctx.GetTable("lce_d"));

  const auto make_inst = [](const std::string& alias, const std::string& tbl,
                            const Table& t) {
    return feedback::RelationInstance{
        .alias = alias,
        .physical_table = tbl,
        .layout_generation = t.LayoutGeneration()};
  };
  const auto eq_col_const = [](const std::string& col, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };
  const auto eq_cols = [](const std::string& l, const std::string& r) {
    return BinaryExpressionExp(ColumnValueExp(l), BinaryOperation::kEquals,
                               ColumnValueExp(r));
  };
  const auto build_key = [](cascades::LogicalOperator op,
                            std::vector<feedback::RelationInstance> insts,
                            std::vector<Expression> preds) {
    return feedback::BuildCanonicalFeedbackKey(static_cast<uint8_t>(op), insts,
                                               preds);
  };
  const auto a_key = build_key(
      cascades::LogicalOperator::kScan, {make_inst("a", "lce_a", *ta)},
      {eq_col_const("a.k", 7), eq_col_const("a.m", 7)});
  const auto b_key = build_key(
      cascades::LogicalOperator::kScan, {make_inst("b", "lce_b", *tb)},
      {eq_col_const("b.k", 7), eq_col_const("b.m", 7)});
  const auto c_key =
      build_key(cascades::LogicalOperator::kScan,
                {make_inst("c", "lce_c", *tc)}, {eq_col_const("c.k", 7)});
  const auto d_key = build_key(cascades::LogicalOperator::kScan,
                               {make_inst("d", "lce_d", *td)}, {});
  const auto ab_key = build_key(
      cascades::LogicalOperator::kJoin,
      {make_inst("a", "lce_a", *ta), make_inst("b", "lce_b", *tb)},
      {eq_col_const("a.k", 7), eq_col_const("a.m", 7), eq_col_const("b.k", 7),
       eq_col_const("b.m", 7), eq_cols("a.id", "b.id")});
  const auto bc_key =
      build_key(cascades::LogicalOperator::kJoin,
                {make_inst("b", "lce_b", *tb), make_inst("c", "lce_c", *tc)},
                {eq_col_const("b.k", 7), eq_col_const("b.m", 7),
                 eq_col_const("c.k", 7), eq_cols("b.id", "c.id")});
  ASSERT_TRUE(a_key.has_value());
  ASSERT_TRUE(b_key.has_value());
  ASSERT_TRUE(c_key.has_value());
  ASSERT_TRUE(d_key.has_value());
  ASSERT_TRUE(ab_key.has_value());
  ASSERT_TRUE(bc_key.has_value());

  const auto rows3 = RunSql(
      engine_.get(), &ctx,
      "SELECT a.id, (SELECT MAX(d.v) FROM lce_d d) AS mv "
      "FROM lce_a a JOIN lce_b b ON a.id = b.id JOIN lce_c c ON b.id = c.id "
      "WHERE a.k = 7 AND a.m = 7 AND b.k = 7 AND b.m = 7 AND c.k = 7");

  ASSERT_EQ(rows3.size(), 10U);
  for (const Row& r : rows3) {
    EXPECT_EQ(r[1], Value(int64_t{49}));
  }
  const auto obs_a = engine_->CeFeedback().Peek(*a_key);
  const auto obs_b = engine_->CeFeedback().Peek(*b_key);
  const auto obs_c = engine_->CeFeedback().Peek(*c_key);
  const auto obs_d = engine_->CeFeedback().Peek(*d_key);
  const auto obs_ab = engine_->CeFeedback().Peek(*ab_key);
  const auto obs_bc = engine_->CeFeedback().Peek(*bc_key);
  EXPECT_GE(engine_->CeFeedback().Size(), 3U);
  EXPECT_TRUE(obs_a.has_value() || obs_b.has_value() || obs_c.has_value());
  if (obs_a.has_value()) EXPECT_DOUBLE_EQ(obs_a->observed_rows, 10.0);
  if (obs_b.has_value()) EXPECT_DOUBLE_EQ(obs_b->observed_rows, 10.0);
  if (obs_c.has_value()) EXPECT_DOUBLE_EQ(obs_c->observed_rows, 10.0);
  EXPECT_FALSE(obs_d.has_value());
  EXPECT_TRUE(obs_ab.has_value() || obs_bc.has_value());
  if (obs_ab.has_value()) EXPECT_DOUBLE_EQ(obs_ab->observed_rows, 10.0);
  if (obs_bc.has_value()) EXPECT_DOUBLE_EQ(obs_bc->observed_rows, 10.0);

  const uint64_t hits_before = engine_->CeFeedback().HitCount();
  (void)RunSql(engine_.get(), &ctx,
               "EXPLAIN (FORMAT JSON) SELECT a.id FROM lce_a a "
               "JOIN lce_b b ON a.id = b.id JOIN lce_c c ON b.id = c.id "
               "WHERE a.k = 7 AND a.m = 7 AND b.k = 7 AND b.m = 7 AND c.k = 7");
  EXPECT_GT(engine_->CeFeedback().HitCount(), hits_before);

  // Same-table scalar COUNT(*) and LIMIT 1 subqueries must never corrupt the
  // outer table's scan observation.
  engine_->CeFeedback().Clear();
  const auto a_unfiltered_key = build_key(
      cascades::LogicalOperator::kScan, {make_inst("lce_a", "lce_a", *ta)}, {});
  const auto b_filtered_key = build_key(
      cascades::LogicalOperator::kScan, {make_inst("lce_b", "lce_b", *tb)},
      {eq_col_const("lce_b.k", 7), eq_col_const("lce_b.m", 7)});
  ASSERT_TRUE(a_unfiltered_key.has_value());
  ASSERT_TRUE(b_filtered_key.has_value());

  const auto rows_same =
      RunSql(engine_.get(), &ctx,
             "SELECT lce_a.id, (SELECT COUNT(*) FROM lce_a) AS total_a, "
             "(SELECT lce_a.id FROM lce_a LIMIT 1) AS one_a "
             "FROM lce_a JOIN lce_b ON lce_a.id = lce_b.id "
             "WHERE lce_b.k = 7 AND lce_b.m = 7");

  ASSERT_EQ(rows_same.size(), 10U);
  for (const Row& r : rows_same) {
    EXPECT_EQ(r[1], Value(int64_t{200}));
  }
  const auto obs_a_unfiltered = engine_->CeFeedback().Peek(*a_unfiltered_key);
  if (obs_a_unfiltered.has_value()) {
    EXPECT_DOUBLE_EQ(obs_a_unfiltered->observed_rows, 200.0);
  }
  const auto obs_b_filtered = engine_->CeFeedback().Peek(*b_filtered_key);
  ASSERT_TRUE(obs_b_filtered.has_value());
  EXPECT_DOUBLE_EQ(obs_b_filtered->observed_rows, 10.0);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  // Selective table DML invalidation drops lce_c-touching entries while
  // keeping lce_b's standalone observation intact.
  {
    TransactionContext dml = database_->BeginContext();
    RunSql(engine_.get(), &dml, "INSERT INTO lce_c VALUES (999, 1, 1)");
    ASSERT_EQ(dml.PreCommit(), Status::kSuccess);
  }
  EXPECT_TRUE(engine_->CeFeedback().Peek(*b_filtered_key).has_value());
}

TEST_F(SqlEngineExtraTest,
       CreateExpressionStatisticsSqlAnalyzeSelectivityGroupByAndReopen) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  ASSERT_SUCCESS(context_->PreCommit());

  {
    TransactionContext ctx = database_->BeginContext();
    (void)RunSql(engine_.get(), &ctx,
                 "CREATE TABLE expr_e2e (a BIGINT, b BIGINT, s VARCHAR, "
                 "dt DATE)");
    std::string insert_sql = "INSERT INTO expr_e2e VALUES ";
    for (int64_t i = 0; i < 400; ++i) {
      if (i > 0) {
        insert_sql += ", ";
      }
      const int64_t a = i % 20;
      const int64_t b = 100 - a;
      const std::string s_lit =
          (i < 40) ? "NULL"
                   : ("'" + std::string((i % 2 == 0) ? "Grp_" : "gRp_") +
                      std::to_string(i % 5) + "'");
      const int year = 2020 + static_cast<int>(i % 4);
      const int day = 1 + static_cast<int>(i % 28);
      const std::string dt_lit = "DATE '" + std::to_string(year) + "-01-" +
                                 (day < 10 ? "0" : "") + std::to_string(day) +
                                 "'";
      insert_sql += "(" + std::to_string(a) + ", " + std::to_string(b) + ", " +
                    s_lit + ", " + dt_lit + ")";
    }
    (void)RunSql(engine_.get(), &ctx, insert_sql);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Validate clean rejection of invalid expression statistics targets.
  {
    TransactionContext ctx = database_->BeginContext();
    EXPECT_FALSE(
        engine_
            ->Execute(ctx, "CREATE STATISTICS bad_rand ON expr_e2e ((RAND()))")
            .HasValue());
    EXPECT_FALSE(
        engine_
            ->Execute(ctx,
                      "CREATE STATISTICS bad_subq ON expr_e2e (((SELECT 1)))")
            .HasValue());
    EXPECT_FALSE(
        engine_
            ->Execute(ctx, "CREATE STATISTICS bad_agg ON expr_e2e ((COUNT(a)))")
            .HasValue());
    EXPECT_FALSE(
        engine_->Execute(ctx, "CREATE STATISTICS bad_bare ON expr_e2e ((s))")
            .HasValue());
    EXPECT_FALSE(
        engine_
            ->Execute(ctx, "CREATE STATISTICS bad_const ON expr_e2e ((1 + 2))")
            .HasValue());
    EXPECT_FALSE(
        engine_
            ->Execute(ctx,
                      "CREATE STATISTICS bad_col ON expr_e2e ((LOWER(nope)))")
            .HasValue());
    ASSERT_SUCCESS(ctx.Abort());
  }

  // Create expression statistics using both `ON table ((expr))` and
  // `ON (expr) FROM table` syntax, then ANALYZE.
  {
    TransactionContext ctx = database_->BeginContext();
    (void)RunSql(engine_.get(), &ctx,
                 "CREATE STATISTICS st_lower ON expr_e2e ((LOWER(s)))");
    (void)RunSql(engine_.get(), &ctx,
                 "CREATE STATISTICS st_year ON expr_e2e "
                 "((EXTRACT(YEAR FROM dt)))");
    (void)RunSql(engine_.get(), &ctx,
                 "CREATE STATISTICS st_sum ON (a + b) FROM expr_e2e");
    (void)RunSql(engine_.get(), &ctx, "ANALYZE expr_e2e");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Verify persisted expression stats drive selectivity and GROUP BY NDV.
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, database_->GetTable(ro, "expr_e2e"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          database_->GetStatistics(ro, "expr_e2e"));
    const Schema& sc = tbl.GetSchema();
    const Expression lower_e =
        FunctionCallExp("lower", {ColumnValueExp(ColumnName("e", "s"))});
    const Expression year_e =
        FunctionCallExp("extract_year", {ColumnValueExp("dt")});
    const Expression sum_e = BinaryExpressionExp(
        ColumnValueExp("b"), BinaryOperation::kAdd, ColumnValueExp("a"));

    ASSERT_NE(st.FindExpressionStats(sc, lower_e), nullptr);
    ASSERT_NE(st.FindExpressionStats(sc, year_e), nullptr);
    ASSERT_NE(st.FindExpressionStats(sc, sum_e), nullptr);

    // LOWER(s) has 5 non-null values (72 rows each) + 40 NULLs => 6 groups.
    EXPECT_NEAR(st.EstimateSelectivity(
                    sc, BinaryExpressionExp(lower_e, BinaryOperation::kEquals,
                                            ConstantValueExp(Value("grp_0")))),
                72.0 / 400.0, 0.02);
    EXPECT_NEAR(st.EstimateSelectivity(
                    sc, UnaryExpressionExp(lower_e, UnaryOperation::kIsNull)),
                40.0 / 400.0, 0.01);
    const std::array<Expression, 1> grp_lower = {lower_e};
    EXPECT_NEAR(st.EstimateDistinctExprs(sc, grp_lower), 6.0, 0.5);
    const std::array<Expression, 1> grp_year = {year_e};
    EXPECT_NEAR(st.EstimateDistinctExprs(sc, grp_year), 4.0, 0.5);
    // b + a == 100 for all 400 rows => 1 group, selectivity 1.0.
    EXPECT_NEAR(
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(sum_e, BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{100})))),
        1.0, 0.01);
    const std::array<Expression, 1> grp_sum = {sum_e};
    EXPECT_NEAR(st.EstimateDistinctExprs(sc, grp_sum), 1.0, 0.2);

    // Real SQL GROUP BY expr query executes accurately.
    const auto g_rows =
        RunSql(engine_.get(), &ro,
               "SELECT LOWER(s), COUNT(*) FROM expr_e2e GROUP BY LOWER(s)");
    EXPECT_EQ(g_rows.size(), 6U);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Checkpoint, reopen in a fresh Database + SqlEngine, and re-run ANALYZE to
  // verify persisted TLESDEF2 definitions re-compile and refresh cleanly.
  ASSERT_SUCCESS(
      database_->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  engine_.reset();
  database_.reset();

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path_));
  database_ = std::move(reopened);
  engine_ = std::make_unique<SqlEngine>(*database_);
  {
    TransactionContext ctx = database_->BeginContext();
    (void)RunSql(engine_.get(), &ctx, "ANALYZE expr_e2e");
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, database_->GetTable(ctx, "expr_e2e"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          database_->GetStatistics(ctx, "expr_e2e"));
    const Expression lower_e = FunctionCallExp("lower", {ColumnValueExp("s")});
    ASSERT_NE(st.FindExpressionStats(tbl.GetSchema(), lower_e), nullptr);
    (void)RunSql(engine_.get(), &ctx, "DROP STATISTICS st_lower");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  *context_ = database_->BeginContext();
}

TEST_F(SqlEngineExtraTest,
       UnifiedOptimizeLogicalPreservesRuntimeEmptyBuildShortCircuit) {
  auto ctx = database_->BeginContext();
  RunSql(engine_.get(), &ctx, "CREATE TABLE eb_probe (id INT64, k INT64)");
  RunSql(engine_.get(), &ctx, "CREATE TABLE eb_build (k INT64, v INT64)");
  RunSql(engine_.get(), &ctx,
         "INSERT INTO eb_probe VALUES (1, 10), (2, 20), (3, 30)");
  RunSql(engine_.get(), &ctx, "INSERT INTO eb_build VALUES (10, 1), (20, 2)");
  RunSql(engine_.get(), &ctx, "ANALYZE eb_probe");
  RunSql(engine_.get(), &ctx, "ANALYZE eb_build");

  const auto plan_rows =
      RunSql(engine_.get(), &ctx,
             "EXPLAIN ANALYZE SELECT p.id FROM eb_probe p "
             "JOIN (SELECT k FROM eb_build GROUP BY k HAVING COUNT(*) > 100) b "
             "ON p.k = b.k");

  std::string plan;
  for (const Row& r : plan_rows) {
    plan += r[0].AsString();
    plan.push_back('\n');
  }
  EXPECT_NE(plan.find("EmptyBuildShortCircuit probe_opened=false"),
            std::string::npos)
      << plan;
  EXPECT_NE(plan.find("Actual Rows: 0"), std::string::npos) << plan;
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       ReopenAutoAnalyzePreservesAndRefreshesExpressionStats) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  ASSERT_SUCCESS(context_->PreCommit());

  {
    TransactionContext ctx = database_->BeginContext();
    (void)RunSql(engine_.get(), &ctx,
                 "CREATE TABLE expr_aa_reopen (a BIGINT, b BIGINT, s VARCHAR)");
    std::string vals = "INSERT INTO expr_aa_reopen VALUES ";
    for (int i = 0; i < 400; ++i) {
      if (i > 0) vals += ", ";
      vals += "(" + std::to_string(i) + ", " + std::to_string(100 - i) +
              ", 'GRP_" + std::to_string(i % 4) + "')";
    }
    (void)RunSql(engine_.get(), &ctx, vals);
    ASSERT_TRUE(engine_
                    ->Execute(ctx,
                              "CREATE STATISTICS st_expr_aa ON expr_aa_reopen "
                              "((a + b), LOWER(s))")
                    .HasValue())
        << engine_->LastError();
    (void)RunSql(engine_.get(), &ctx, "ANALYZE expr_aa_reopen");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  ASSERT_SUCCESS(
      database_->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  engine_.reset();
  database_.reset();

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path_));
  database_ = std::move(reopened);
  EXPECT_FALSE(database_->HasExprStatCompiler());
  engine_ = std::make_unique<SqlEngine>(*database_);
  EXPECT_TRUE(database_->HasExprStatCompiler());

  {
    TransactionContext dml = database_->BeginContext();
    std::string vals = "INSERT INTO expr_aa_reopen VALUES ";
    for (int i = 0; i < 400; ++i) {
      if (i > 0) vals += ", ";
      vals += "(" + std::to_string(i) + ", " + std::to_string(200 - i) +
              ", 'NEW_GRP')";
    }
    (void)RunSql(engine_.get(), &dml, vals);
    ASSERT_SUCCESS(dml.PreCommit());
  }
  ASSERT_TRUE(database_->TableNeedsAutoAnalyze("expr_aa_reopen"));

  // Trigger Auto-ANALYZE via DML + SELECT without any explicit ANALYZE.
  ASSERT_SUCCESS(database_->RunAutoAnalyzeTable("expr_aa_reopen"));
  EXPECT_FALSE(database_->TableNeedsAutoAnalyze("expr_aa_reopen"));

  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl,
                          database_->GetTable(ro, "expr_aa_reopen"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          database_->GetStatistics(ro, "expr_aa_reopen"));
    const Schema& sc = tbl.GetSchema();
    const Expression sum_e = BinaryExpressionExp(
        ColumnValueExp("a"), BinaryOperation::kAdd, ColumnValueExp("b"));
    const Expression lower_e = FunctionCallExp("lower", {ColumnValueExp("s")});

    EXPECT_EQ(st.Rows(), 800U);
    ASSERT_NE(st.FindExpressionStats(sc, sum_e), nullptr);
    ASSERT_NE(st.FindExpressionStats(sc, lower_e), nullptr);
    EXPECT_NEAR(
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(sum_e, BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{100})))),
        0.5, 0.05);
    EXPECT_NEAR(
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(sum_e, BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{200})))),
        0.5, 0.05);
    EXPECT_NEAR(
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(lower_e, BinaryOperation::kEquals,
                                    ConstantValueExp(Value("new_grp")))),
        0.5, 0.05);

    const auto explain_rows =
        RunSql(engine_.get(), &ro,
               "EXPLAIN SELECT a FROM expr_aa_reopen WHERE a + b = 200");
    std::string explain_text;
    for (const Row& r : explain_rows) {
      explain_text.append(r[0].AsStringView());
      explain_text.push_back('\n');
    }
    const size_t pos = explain_text.find("est_rows=");
    ASSERT_NE(pos, std::string::npos) << explain_text;
    const double est_rows = std::stod(explain_text.substr(pos + 9));
    EXPECT_NEAR(est_rows, 400.0, 60.0) << explain_text;
    ASSERT_SUCCESS(ro.PreCommit());
  }
  *context_ = database_->BeginContext();
}

TEST_F(SqlEngineExtraTest, WarmThreadOorExtrapolationReflectsCommittedInsert) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  database_->SetAutoAnalyzeEnabled(false);
  ASSERT_SUCCESS(context_->PreCommit());

  {
    TransactionContext ctx = database_->BeginContext();
    (void)RunSql(engine_.get(), &ctx,
                 "CREATE TABLE oor_warm (a INT64 NOT NULL, v INT64 NOT NULL)");
    // Duplicate-bearing domain [0, 99] (10 rows per key, 1000 total) so OOR
    // equality extrapolation reflects multi-row key density, not unique 1.
    (void)RunSql(engine_.get(), &ctx,
                 "INSERT INTO oor_warm SELECT MOD(n, 100), n "
                 "FROM UNNEST(GENERATE_ARRAY(0, 999)) AS n");
    (void)RunSql(engine_.get(), &ctx, "ANALYZE oor_warm");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const auto explain_est = [&](TransactionContext* ctx,
                               const std::string& sql) -> double {
    const auto rows = RunSql(engine_.get(), ctx, sql);
    std::string text;
    for (const Row& r : rows) {
      text.append(r[0].AsStringView());
      text.push_back('\n');
    }
    const size_t pos = text.find("est_rows=");
    EXPECT_NE(pos, std::string::npos) << text;
    return pos == std::string::npos ? -1.0 : std::stod(text.substr(pos + 9));
  };

  // Warm the thread-local ThreadStatsCache on this thread before DML.
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    const double warm_in_range =
        explain_est(&ro, "EXPLAIN SELECT a FROM oor_warm WHERE a = 50");
    EXPECT_GT(warm_in_range, 5.0);
    const double cold_oor_eq =
        explain_est(&ro, "EXPLAIN SELECT a FROM oor_warm WHERE a = 9999");
    EXPECT_LE(cold_oor_eq, 2.0);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Insert 10,000 OOR rows and commit on the same warm thread (no ANALYZE).
  {
    TransactionContext dml = database_->BeginContext();
    (void)RunSql(engine_.get(), &dml,
                 "INSERT INTO oor_warm SELECT 9999, n "
                 "FROM UNNEST(GENERATE_ARRAY(0, 9999)) AS n");
    ASSERT_SUCCESS(dml.PreCommit());
  }

  // On the exact same warm thread, OOR equality and range EXPLAIN estimates
  // must reflect the live committed mutation count (est_rows >> 1).
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, live_stats,
                          ro.GetStats("oor_warm"));
    EXPECT_EQ(live_stats->ModificationCount(), 10000U);
    const double oor_eq =
        explain_est(&ro, "EXPLAIN SELECT a FROM oor_warm WHERE a = 9999");
    const double oor_gt =
        explain_est(&ro, "EXPLAIN SELECT a FROM oor_warm WHERE a > 1000");
    EXPECT_GT(oor_eq, 10.0) << "OOR equality collapsed on warm thread";
    EXPECT_GT(oor_gt, 100.0) << "OOR range collapsed on warm thread";
    ASSERT_SUCCESS(ro.PreCommit());
  }
  database_->SetAutoAnalyzeEnabled(true);
  *context_ = database_->BeginContext();
}

TEST_F(SqlEngineExtraTest, LpBoundRemainsActiveAndSoundAfterUnanalyzedDml) {
  database_->SetAutoAnalyzeEnabled(false);
  const ScopeExit restore_aa([&] { database_->SetAutoAnalyzeEnabled(true); });
  {
    TransactionContext setup = database_->BeginContext();
    (void)RunSql(engine_.get(), &setup,
                 "CREATE TABLE lpe_a (id INT64 PRIMARY KEY, k INT64 NOT NULL)");
    (void)RunSql(engine_.get(), &setup,
                 "CREATE TABLE lpe_b (id INT64 PRIMARY KEY, k INT64 NOT NULL)");
    (void)RunSql(engine_.get(), &setup,
                 "INSERT INTO lpe_a SELECT n, IF(n < 20, 0, n) "
                 "FROM UNNEST(GENERATE_ARRAY(0, 199)) AS n");
    (void)RunSql(engine_.get(), &setup,
                 "INSERT INTO lpe_b SELECT n, IF(n < 20, 0, n) "
                 "FROM UNNEST(GENERATE_ARRAY(0, 199)) AS n");
    (void)RunSql(engine_.get(), &setup, "ANALYZE lpe_a");
    (void)RunSql(engine_.get(), &setup, "ANALYZE lpe_b");
    ASSERT_SUCCESS(setup.PreCommit());
  }

  const auto explain_join_est = [&](TransactionContext* ctx) -> double {
    const auto rows = RunSql(engine_.get(), ctx,
                             "EXPLAIN SELECT lpe_a.id FROM lpe_a "
                             "JOIN lpe_b ON lpe_a.k = lpe_b.k");
    std::string text;
    for (const Row& r : rows) {
      text.append(r[0].AsStringView());
      text.push_back('\n');
    }
    const size_t pos = text.find("est_rows=");
    EXPECT_NE(pos, std::string::npos) << text;
    return pos == std::string::npos ? -1.0 : std::stod(text.substr(pos + 9));
  };

  double fresh_est = 0.0;
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    fresh_est = explain_join_est(&ro);
    EXPECT_GT(fresh_est, 0.0);
    EXPECT_LT(fresh_est, 40000.0);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Perform in-place UPDATE, DELETE, and INSERT on heavy key k = 0 without
  // re-ANALYZE.
  {
    TransactionContext dml = database_->BeginContext();
    (void)RunSql(engine_.get(), &dml, "UPDATE lpe_a SET k = 0 WHERE id = 20");
    (void)RunSql(engine_.get(), &dml, "DELETE FROM lpe_a WHERE id = 21");
    (void)RunSql(engine_.get(), &dml,
                 "INSERT INTO lpe_a VALUES (200, 0), (201, 0), (202, 0)");
    ASSERT_SUCCESS(dml.PreCommit());
  }

  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    const auto actual_rows = RunSql(engine_.get(), &ro,
                                    "SELECT lpe_a.id FROM lpe_a "
                                    "JOIN lpe_b ON lpe_a.k = lpe_b.k");
    // Actual = (20 + 1 + 3)*20 + 178*1 = 658.
    EXPECT_EQ(actual_rows.size(), 658U);
    const double post_dml_est = explain_join_est(&ro);
    EXPECT_GT(post_dml_est, 0.0);
    EXPECT_LT(post_dml_est, 40000.0);
    EXPECT_GE(post_dml_est, static_cast<double>(actual_rows.size()))
        << "fresh_est=" << fresh_est << " post_dml_est=" << post_dml_est;
    ASSERT_SUCCESS(ro.PreCommit());
  }
  *context_ = database_->BeginContext();
}

TEST_F(SqlEngineExtraTest,
       CeFeedbackPersistsAcrossSessionsAndReopenAndResetsOnAnalyze) {
  const std::string path = "sql_cefb_reopen_" + RandomString(12);
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      SqlEngine s1(*db);
      auto ctx = db->BeginContext();
      RunSql(&s1, &ctx, "CREATE TABLE cfp_t (id INT64, v INT64)");
      RunSql(&s1, &ctx,
             "INSERT INTO cfp_t VALUES (1, 10), (2, 20), (3, 30), (4, 40)");
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

      auto ro = db->BeginReadOnlyContext();
      const auto r1 = RunSql(&s1, &ro, "SELECT id, v FROM cfp_t WHERE v >= 20");
      ASSERT_EQ(r1.size(), 3U);
      EXPECT_GE(s1.CeFeedback().Size(), 1U);
      ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
    }

    // New session on the same Database inherits flushed CE feedback.
    {
      SqlEngine s2(*db);
      EXPECT_GE(s2.CeFeedback().Size(), 1U);
      const uint64_t hits_before = s2.CeFeedback().HitCount();
      auto ro = db->BeginReadOnlyContext();
      const auto r2 = RunSql(&s2, &ro, "SELECT id FROM cfp_t WHERE v >= 20");
      ASSERT_EQ(r2.size(), 3U);
      EXPECT_GT(s2.CeFeedback().HitCount(), hits_before);
      ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
    }
  }

  // Reopen persists CE feedback across restarts and resets cleanly on ANALYZE.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db2,
                          Database::Create(path));
    {
      SqlEngine s3(*db2);
      EXPECT_GE(s3.CeFeedback().Size(), 1U);
      const uint64_t hits_before = s3.CeFeedback().HitCount();
      auto ro = db2->BeginReadOnlyContext();
      const auto r3 = RunSql(&s3, &ro, "SELECT v FROM cfp_t WHERE v >= 20");
      ASSERT_EQ(r3.size(), 3U);
      EXPECT_GT(s3.CeFeedback().HitCount(), hits_before);
      ASSERT_EQ(ro.PreCommit(), Status::kSuccess);

      auto an_ctx = db2->BeginContext();
      RunSql(&s3, &an_ctx, "ANALYZE cfp_t");
      ASSERT_EQ(an_ctx.PreCommit(), Status::kSuccess);
      EXPECT_EQ(s3.CeFeedback().Size(), 0U);
    }
    SqlEngine s4(*db2);
    EXPECT_EQ(s4.CeFeedback().Size(), 0U);
  }

  // After ANALYZE cleared feedback and closed, reopen starts clean.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db3,
                          Database::Create(path));
    SqlEngine s5(*db3);
    EXPECT_EQ(s5.CeFeedback().Size(), 0U);
    db3->DeleteAll();
  }
}

TEST_F(SqlEngineExtraTest, NonLogicalSelectSharesAndPersistsCeFeedback) {
  const std::string path = "sql_cefb_nonlogical_" + RandomString(12);
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      SqlEngine s1(*db);
      auto ctx = db->BeginContext();
      RunSql(&s1, &ctx, "CREATE TABLE nlc_t (id INT64, k INT64, v INT64)");
      RunSql(&s1, &ctx, "CREATE TABLE nlc_u (k INT64, w INT64)");
      RunSql(&s1, &ctx,
             "INSERT INTO nlc_t VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30), "
             "(4, 2, 40)");
      RunSql(&s1, &ctx, "INSERT INTO nlc_u VALUES (1, 100), (2, 200)");
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

      // SELECT AS STRUCT bypasses OptimizeLogical and runs ExecuteSelectImpl.
      auto ro = db->BeginReadOnlyContext();
      const auto r1 =
          RunSql(&s1, &ro,
                 "SELECT AS STRUCT nlc_t.id, nlc_t.k, nlc_t.v, nlc_u.w FROM "
                 "nlc_t JOIN nlc_u ON nlc_t.k = nlc_u.k WHERE nlc_t.v >= 20");
      ASSERT_EQ(r1.size(), 3U);
      EXPECT_GE(s1.CeFeedback().Size(), 1U);
      ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
    }
    SqlEngine s2(*db);
    EXPECT_GE(s2.CeFeedback().Size(), 1U);
  }
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db2,
                          Database::Create(path));
    SqlEngine s3(*db2);
    EXPECT_GE(s3.CeFeedback().Size(), 1U);
    db2->DeleteAll();
  }
}

TEST_F(SqlEngineExtraTest, PlanCacheInvalidatesOnLargeOorDmlWithoutThrashing) {
  {
    auto ctx = database_->BeginContext();
    RunSql(&*engine_, &ctx,
           "CREATE TABLE pc_oor_t (id INT64 PRIMARY KEY, a INT64)");
    std::string vals;
    for (int i = 1; i <= 1000; ++i) {
      if (i > 1) vals += ", ";
      vals += "(" + std::to_string(i) + ", " + std::to_string(i) + ")";
    }
    RunSql(&*engine_, &ctx, "INSERT INTO pc_oor_t VALUES " + vals);
    RunSql(&*engine_, &ctx, "ANALYZE pc_oor_t");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  const std::string q = "SELECT id FROM pc_oor_t WHERE a = 9999";
  {
    auto ro = database_->BeginReadOnlyContext();
    EXPECT_TRUE(RunSql(&*engine_, &ro, q).empty());
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  const uint64_t inv_before = PlanCacheStats().epoch_invalidations.load();
  const uint64_t replays_before = PlanCacheStats().replays.load();

  // Trivial 1-row DML must not thrash the cached plan.
  database_->RecordTableDmlCommitted("pc_oor_t", 1, /*is_delete=*/false);
  {
    auto ro = database_->BeginReadOnlyContext();
    EXPECT_TRUE(RunSql(&*engine_, &ro, q).empty());
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(PlanCacheStats().epoch_invalidations.load(), inv_before);
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before);

  // DELETE-only bulk mutations must not trigger OOR invalidation.
  database_->RecordTableDmlCommitted("pc_oor_t", 500, /*is_delete=*/true);
  {
    auto ro = database_->BeginReadOnlyContext();
    EXPECT_TRUE(RunSql(&*engine_, &ro, q).empty());
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(PlanCacheStats().epoch_invalidations.load(), inv_before);

  // Large non-delete DML invalidates the stale cached plan.
  database_->RecordTableDmlCommitted("pc_oor_t", 500, /*is_delete=*/false);
  {
    auto ro = database_->BeginReadOnlyContext();
    EXPECT_TRUE(RunSql(&*engine_, &ro, q).empty());
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  EXPECT_GT(PlanCacheStats().epoch_invalidations.load(), inv_before);
}

TEST_F(SqlEngineExtraTest, DmlPlanCacheInvalidatesOnLargeOorInsert) {
  {
    auto ctx = database_->BeginContext();
    RunSql(&*engine_, &ctx,
           "CREATE TABLE dml_oor_t (id INT64 PRIMARY KEY, k INT64, v INT64)");
    std::string vals;
    for (int i = 1; i <= 1000; ++i) {
      if (i > 1) vals += ", ";
      vals += "(" + std::to_string(i) + ", " + std::to_string(i) + ", 0)";
    }
    RunSql(&*engine_, &ctx, "INSERT INTO dml_oor_t VALUES " + vals);
    RunSql(&*engine_, &ctx, "ANALYZE dml_oor_t");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  const auto run_dml = [&](const std::string& sql) {
    auto ctx = database_->BeginContext();
    RunSql(&*engine_, &ctx, sql);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  };
  run_dml("UPDATE dml_oor_t SET v = 1 WHERE k >= 50000");
  run_dml("DELETE FROM dml_oor_t WHERE k >= 60000");
  const uint64_t inv_before = PlanCacheStats().epoch_invalidations.load();

  database_->RecordTableDmlCommitted("dml_oor_t", 500, /*is_delete=*/true);
  run_dml("UPDATE dml_oor_t SET v = 2 WHERE k >= 50000");
  run_dml("DELETE FROM dml_oor_t WHERE k >= 60000");
  EXPECT_EQ(PlanCacheStats().epoch_invalidations.load(), inv_before);

  database_->RecordTableDmlCommitted("dml_oor_t", 1000, /*is_delete=*/false);
  run_dml("UPDATE dml_oor_t SET v = 3 WHERE k >= 50000");
  const uint64_t inv_after_upd = PlanCacheStats().epoch_invalidations.load();
  EXPECT_GT(inv_after_upd, inv_before);
  run_dml("DELETE FROM dml_oor_t WHERE k >= 60000");
  EXPECT_GT(PlanCacheStats().epoch_invalidations.load(), inv_after_upd);
}

TEST_F(SqlEngineExtraTest,
       SetOperationMergesOpenClippedBucketsAndUnclampedDistScale) {
  {
    auto ctx = database_->BeginContext();
    RunSql(&*engine_, &ctx,
           "CREATE TABLE so_a (id INT64 PRIMARY KEY, x INT64)");
    RunSql(&*engine_, &ctx,
           "CREATE TABLE so_b (id INT64 PRIMARY KEY, x INT64)");
    RunSql(&*engine_, &ctx,
           "CREATE TABLE so_m (id INT64 PRIMARY KEY, k INT64)");
    std::string va, vb, vm;
    for (int i = 1; i <= 200; ++i) {
      if (i > 1) {
        va += ", ";
        vb += ", ";
      }
      va += "(" + std::to_string(i) + ", " + std::to_string(i) + ")";
      vb += "(" + std::to_string(i) + ", " + std::to_string(i) + ")";
    }
    for (int i = 1; i <= 600; ++i) {
      if (i > 1) vm += ", ";
      vm +=
          "(" + std::to_string(i) + ", " + std::to_string((i % 200) + 1) + ")";
    }
    RunSql(&*engine_, &ctx, "INSERT INTO so_a VALUES " + va);
    RunSql(&*engine_, &ctx, "INSERT INTO so_b VALUES " + vb);
    RunSql(&*engine_, &ctx, "INSERT INTO so_m VALUES " + vm);
    RunSql(&*engine_, &ctx, "ANALYZE so_a");
    RunSql(&*engine_, &ctx, "ANALYZE so_b");
    RunSql(&*engine_, &ctx, "ANALYZE so_m");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    auto ro = database_->BeginReadOnlyContext();
    // Both branches apply strict inequalities (creating open boundary buckets)
    // and the outer filter selects an interior point.
    const std::string explain_open =
        ExplainText(&*engine_, &ro,
                    "EXPLAIN SELECT x FROM ("
                    "SELECT x FROM so_a WHERE x > 10 "
                    "UNION ALL "
                    "SELECT x FROM so_b WHERE x < 100) u "
                    "WHERE u.x = 50");
    EXPECT_NE(explain_open.find("SetOperation"), std::string::npos)
        << explain_open;
    const auto rows_open = RunSql(&*engine_, &ro,
                                  "SELECT x FROM ("
                                  "SELECT x FROM so_a WHERE x > 10 "
                                  "UNION ALL "
                                  "SELECT x FROM so_b WHERE x < 100) u "
                                  "WHERE u.x = 50");
    EXPECT_EQ(rows_open.size(), 2U);

    // 1:N join branch increases DistScale() > 1.0 before UNION ALL.
    const auto rows_scaled =
        RunSql(&*engine_, &ro,
               "SELECT x FROM ("
               "SELECT so_a.x AS x FROM so_a JOIN so_m ON so_a.id = so_m.k "
               "WHERE so_a.x > 10 "
               "UNION ALL "
               "SELECT x FROM so_b WHERE x < 100) u "
               "WHERE u.x = 50");
    EXPECT_EQ(rows_scaled.size(), 4U);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
}

TEST_F(SqlEngineExtraTest, ScopedDbRemoveDbFilesCleansUniqueCeFeedbackTemps) {
  std::string db_tmp;
  std::string bare_tmp;
  std::string bare_cefb;
  {
    ScopedDb scoped("w9_cefb_tmp_");
    db_tmp = scoped.name() + ".db.cefb.tmp.24680.3";
    bare_tmp = scoped.name() + ".cefb.tmp.24680.4";
    bare_cefb = scoped.name() + ".cefb";
    // Simulate a failed reopen / release where db_ is null so ~ScopedDb relies
    // solely on RemoveDbFiles() rather than Database::DeleteAll().
    scoped.Close();
    for (const std::string& p : {db_tmp, bare_tmp, bare_cefb}) {
      std::ofstream out(p, std::ios::binary | std::ios::trunc);
      ASSERT_TRUE(out.good()) << p;
      out << "stale";
    }
  }

  EXPECT_FALSE(std::filesystem::exists(db_tmp));
  EXPECT_FALSE(std::filesystem::exists(bare_tmp));
  EXPECT_FALSE(std::filesystem::exists(bare_cefb));
}

TEST_F(SqlEngineExtraTest,
       SqlDeleteOnlyPersistsZeroOorModificationAcrossReopen) {
  const std::string path = "sql_del_oor_reopen_" + RandomString(12);
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    db->SetAutoAnalyzeEnabled(false);
    SqlEngine eng(*db);
    {
      auto ctx = db->BeginContext();
      RunSql(&eng, &ctx, "CREATE TABLE td (k INT64 PRIMARY KEY, v INT64)");
      std::string vals;
      for (int i = 1; i <= 1000; ++i) {
        if (i > 1) vals += ", ";
        vals += "(" + std::to_string(i) + ", " + std::to_string(i % 200) + ")";
      }
      RunSql(&eng, &ctx, "INSERT INTO td VALUES " + vals);
      RunSql(&eng, &ctx, "ANALYZE td");
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    {
      auto ctx = db->BeginContext();
      RunSql(&eng, &ctx, "DELETE FROM td WHERE k <= 400");
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    EXPECT_EQ(db->TablePendingMutationCounts("td"),
              (CatalogReader::PendingMutationCounts{400U, 400U}));
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path));
  reopened->SetAutoAnalyzeEnabled(false);
  {
    auto ro = reopened->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          reopened->GetStatistics(ro, "td"));
    EXPECT_EQ(st.ModificationCount(), 400U);
    EXPECT_EQ(st.DeletedModificationCount(), 400U);
    EXPECT_EQ(st.OorModificationCount(), 0U);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  reopened->DeleteAll();
}

TEST_F(SqlEngineExtraTest,
       SetOperationDistScaleCapsDistinctAndPreservesBucketInvariants) {
  const Schema sc("so_inv", {Column("tag", ValueType::kInt64)});
  const Schema sc2("so_inv2", {Column("tag", ValueType::kInt64)});
  Table t1;
  Table t2;
  {
    auto ctx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, c1, database_->CreateTable(ctx, sc));
    ASSIGN_OR_ASSERT_FAIL(Table, c2, database_->CreateTable(ctx, sc2));
    t1 = std::move(c1);
    t2 = std::move(c2);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  auto assert_bucket_invariants = [](const ColumnStats& cs) {
    for (const HistogramBucket& b : cs.Histogram()) {
      EXPECT_GT(b.count, 0U);
      EXPECT_GE(b.distinct, 1U);
      EXPECT_LE(b.distinct, b.count);
      const int cmp = CompareUnderCollation(b.lower, b.upper, Collation::kNone);
      EXPECT_LE(cmp, 0);
      if (cmp == 0) {
        EXPECT_EQ(b.distinct, 1U);
        EXPECT_EQ(b.repeat_count, b.count);
        EXPECT_EQ(b.lower_repeat, b.count);
      } else {
        EXPECT_LE(b.repeat_count, b.count);
        EXPECT_LE(b.lower_repeat, b.count - b.repeat_count);
      }
    }
  };

  // 1. 1:N join-expanded branch (ds = 50.0) with a multi-point bucket [1..500]
  //    and a single-point bucket [700, 700].
  {
    HistogramBucket b_multi{Value(int64_t{1}), Value(int64_t{500}), 500, 500,
                            1};
    b_multi.lower_repeat = 1;
    HistogramBucket b_pt{Value(int64_t{700}), Value(int64_t{700}), 1, 1, 1};
    b_pt.lower_repeat = 1;
    ColumnStats c_left = ColumnStats::FromRawParts(
        ValueType::kInt64, 501, 0, 501, {b_multi, b_pt},
        {{Value(int64_t{1}), 1}}, {{Value(int64_t{700}), 1}}, {}, 0.0);
    c_left.SetCounts(501 * 50, 0, 501);
    c_left.ClipToRange(Value(int64_t{0}), true, Value(int64_t{800}), true);
    ASSERT_NEAR(c_left.DistScale(), 50.0, 1e-6);

    HistogramBucket b_other{Value(int64_t{1001}), Value(int64_t{1500}), 500,
                            500, 1};
    b_other.lower_repeat = 1;
    ColumnStats c_right = ColumnStats::FromRawParts(
        ValueType::kInt64, 500, 0, 500, {b_other}, {{Value(int64_t{1001}), 1}},
        {{Value(int64_t{1500}), 1}}, {}, 0.0);

    TableStatistics ts1(sc);
    ts1.Assign(501 * 50, {c_left}, 0, true);
    TableStatistics ts2(sc2);
    ts2.Assign(500, {c_right}, 0, true);
    auto p1 = std::make_shared<FullScanPlan>(t1, ts1);
    auto p2 = std::make_shared<FullScanPlan>(t2, ts2);

    SetOperationPlan uall({p1, p2}, SetOperationKind::kUnionAll);
    const ColumnStats& uall_col = uall.GetStats().Column(0);
    assert_bucket_invariants(uall_col);
    // Non-MCV equality in [1..500] stays ~50 rows, not 1.
    EXPECT_NEAR(uall_col.EstimateEqual(Value(int64_t{250})), 50.0, 1e-6);
    // Single-point bucket [700, 700] scales count to 50 with distinct == 1.
    EXPECT_NEAR(uall_col.EstimateEqual(Value(int64_t{700})), 50.0, 1e-6);

    // Single-column UNION DISTINCT preserves bucket distinct counts without
    // inflating mass by ds = 50.
    SetOperationPlan udist({p1, p2}, SetOperationKind::kUnion);
    const ColumnStats& udist_col = udist.GetStats().Column(0);
    assert_bucket_invariants(udist_col);
    const double rng_250 = udist_col.EstimateRange(Value(int64_t{1}), true,
                                                   Value(int64_t{250}), true);
    EXPECT_NEAR(rng_250, 250.0, 5.0);
  }

  // 2. Heavily shrunk branch where cmp_lohi < 0 and sc == 1:
  //    lower_repeat + repeat_count must remain <= sc.
  {
    HistogramBucket b_wide{Value(int64_t{10}), Value(int64_t{20}), 100, 10, 5};
    b_wide.lower_repeat = 5;
    ColumnStats c_left = ColumnStats::FromRawParts(
        ValueType::kInt64, 100, 0, 10, {b_wide}, {{Value(int64_t{10}), 5}},
        {{Value(int64_t{20}), 5}}, {}, 0.0);
    c_left.SetCounts(1, 0, 1);
    c_left.ClipToRange(Value(int64_t{0}), true, Value(int64_t{100}), true);
    ASSERT_NEAR(c_left.DistScale(), 0.01, 1e-6);

    HistogramBucket b_right{Value(int64_t{100}), Value(int64_t{110}), 10, 10,
                            1};
    b_right.lower_repeat = 1;
    ColumnStats c_right = ColumnStats::FromRawParts(
        ValueType::kInt64, 10, 0, 10, {b_right}, {{Value(int64_t{100}), 1}},
        {{Value(int64_t{110}), 1}}, {}, 0.0);

    TableStatistics ts1(sc);
    ts1.Assign(1, {c_left}, 0, true);
    TableStatistics ts2(sc2);
    ts2.Assign(10, {c_right}, 0, true);
    auto p1 = std::make_shared<FullScanPlan>(t1, ts1);
    auto p2 = std::make_shared<FullScanPlan>(t2, ts2);

    SetOperationPlan uall({p1, p2}, SetOperationKind::kUnionAll);
    assert_bucket_invariants(uall.GetStats().Column(0));
    SetOperationPlan udist({p1, p2}, SetOperationKind::kUnion);
    assert_bucket_invariants(udist.GetStats().Column(0));
  }
}

TEST_F(SqlEngineExtraTest, SetOperationUnionAllJoinEstimateMatchesTrueRows) {
  {
    auto ctx = database_->BeginContext();
    RunSql(&*engine_, &ctx,
           "CREATE TABLE so_dim (k INT64 PRIMARY KEY, tag INT64)");
    RunSql(&*engine_, &ctx,
           "CREATE TABLE so_fact (id INT64 PRIMARY KEY, k INT64)");
    RunSql(&*engine_, &ctx, "CREATE TABLE so_other (tag INT64 PRIMARY KEY)");
    RunSql(&*engine_, &ctx, "CREATE TABLE so_probe (tag INT64 PRIMARY KEY)");
    std::string vd, vo;
    for (int i = 1; i <= 200; ++i) {
      if (i > 1) {
        vd += ", ";
        vo += ", ";
      }
      vd += "(" + std::to_string(i) + ", " + std::to_string(i) + ")";
      vo += "(" + std::to_string(1000 + i) + ")";
    }
    RunSql(&*engine_, &ctx, "INSERT INTO so_dim VALUES " + vd);
    RunSql(&*engine_, &ctx, "INSERT INTO so_other VALUES " + vo);
    RunSql(&*engine_, &ctx, "INSERT INTO so_probe VALUES (100)");
    for (int batch = 0; batch < 10; ++batch) {
      std::string vf;
      for (int i = 0; i < 1000; ++i) {
        const int id = batch * 1000 + i + 1;
        const int k = (id % 200) + 1;
        if (i > 0) vf += ", ";
        vf += "(" + std::to_string(id) + ", " + std::to_string(k) + ")";
      }
      RunSql(&*engine_, &ctx, "INSERT INTO so_fact VALUES " + vf);
    }
    RunSql(&*engine_, &ctx, "ANALYZE so_dim");
    RunSql(&*engine_, &ctx, "ANALYZE so_fact");
    RunSql(&*engine_, &ctx, "ANALYZE so_other");
    RunSql(&*engine_, &ctx, "ANALYZE so_probe");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  auto ro = database_->BeginReadOnlyContext();
  const auto cnt = RunSql(&*engine_, &ro,
                          "SELECT COUNT(*) FROM ("
                          "SELECT d.tag FROM so_dim d JOIN so_fact f "
                          "ON d.k = f.k "
                          "UNION ALL SELECT o.tag FROM so_other o"
                          ") u JOIN so_probe p ON u.tag = p.tag");
  ASSERT_EQ(cnt.size(), 1U);
  EXPECT_EQ(cnt[0][0].value.int_value, 50);
  const std::string ex =
      ExplainText(&*engine_, &ro,
                  "EXPLAIN SELECT COUNT(*) FROM ("
                  "SELECT d.tag FROM so_dim d JOIN so_fact f "
                  "ON d.k = f.k "
                  "UNION ALL SELECT o.tag FROM so_other o"
                  ") u JOIN so_probe p ON u.tag = p.tag");
  // Previously collapsed to est_rows=1 on the outer join because ds=50 inflated
  // hb.distinct; ensure the join estimate reflects the 50x fan-out.
  EXPECT_EQ(ex.find("Join (est_rows=1,"), std::string::npos) << ex;
  ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineExtraTest,
       CeFeedbackKeyUsesCommittedLayoutEpochAcrossRollbackAndReopen) {
  const std::string path = "sql_cefb_rb_epoch_" + RandomString(12);
  uint64_t expected_epoch = 0;
  uint64_t recorded_sig = 0;
  uint64_t recorded_gen_hash = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    db->SetAutoAnalyzeEnabled(false);
    {
      SqlEngine eng(*db);
      auto ctx = db->BeginContext();
      RunSql(&eng, &ctx, "CREATE TABLE rb_t (id INT64, a INT64)");
      RunSql(&eng, &ctx,
             "INSERT INTO rb_t VALUES (1, 10), (2, 10), (3, 20), (4, 30)");
      RunSql(&eng, &ctx, "ANALYZE rb_t");
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

      // Rolled-back DML advances volatile LayoutGeneration, not committed
      // epoch.
      auto check_before = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                            check_before.GetTable("rb_t"));
      expected_epoch = check_before.TableLayoutEpoch(*tbl);
      const uint64_t vol_before = tbl->LayoutGeneration();
      ASSERT_EQ(check_before.PreCommit(), Status::kSuccess);

      auto rb = db->BeginContext();
      RunSql(&eng, &rb, "INSERT INTO rb_t VALUES (999, 10)");
      ASSERT_EQ(rb.Abort(), Status::kSuccess);

      auto ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_after_rb,
                            ro.GetTable("rb_t"));
      EXPECT_GT(tbl_after_rb->LayoutGeneration(), vol_before);
      EXPECT_EQ(ro.TableLayoutEpoch(*tbl_after_rb), expected_epoch);

      const auto rows = RunSql(&eng, &ro, "SELECT id FROM rb_t WHERE a = 10");
      ASSERT_EQ(rows.size(), 2U);
      ASSERT_EQ(ro.PreCommit(), Status::kSuccess);

      const auto snap = db->ExportSharedCeFeedback();
      ASSERT_FALSE(snap.exact_entries.empty());
      recorded_sig = snap.exact_entries.front().plan_signature;
      recorded_gen_hash = snap.exact_entries.front().layout_generation;
    }
  }

  // Reopen: the exact FeedbackKey stored before restart must match the
  // committed epoch reconstructed on reopen (not the bumped volatile gen).
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db2,
                          Database::Create(path));
    db2->SetAutoAnalyzeEnabled(false);
    auto ro = db2->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl2, ro.GetTable("rb_t"));
    EXPECT_EQ(ro.TableLayoutEpoch(*tbl2), expected_epoch);
    EXPECT_EQ(tbl2->LayoutGeneration(), expected_epoch);
    const std::vector<feedback::RelationInstance> insts{
        {.alias = "rb_t",
         .physical_table = "rb_t",
         .layout_generation = expected_epoch}};
    const std::vector<Expression> preds{BinaryExpressionExp(
        ColumnValueExp(ColumnName("rb_t.a")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{10})))};
    const auto key = feedback::BuildCanonicalFeedbackKey(
        static_cast<uint8_t>(cascades::LogicalOperator::kScan), insts, preds);
    ASSERT_TRUE(key.has_value());
    EXPECT_EQ(recorded_sig, key->plan_signature);
    EXPECT_EQ(recorded_gen_hash, key->layout_generation);

    SqlEngine s2(*db2);
    const auto peek = s2.CeFeedback().Peek(*key);
    ASSERT_TRUE(peek.has_value());
    EXPECT_DOUBLE_EQ(peek->observed_rows, 2.0);
    // Verify optimizer lookup hits the exact persisted entry via committed
    // TableLayoutEpoch after reopen (and across a second rolled-back DML).
    const uint64_t hits_before = s2.CeFeedback().HitCount();
    const uint64_t misses_before = s2.CeFeedback().MissCount();
    ASSERT_FALSE(
        RunSql(&s2, &ro, "EXPLAIN SELECT id FROM rb_t WHERE a = 10").empty());
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
    EXPECT_GT(s2.CeFeedback().HitCount(), hits_before);
    EXPECT_EQ(s2.CeFeedback().MissCount(), misses_before);
    // A rolled-back write in another session bumps volatile LayoutGeneration
    // without changing committed TableLayoutEpoch; s2 (and a fresh session s3)
    // must still hit the exact key (the aborting session itself clears its
    // local cache via CeFeedbackAbortClearHook).
    {
      SqlEngine writer(*db2);
      auto rb2 = db2->BeginContext();
      RunSql(&writer, &rb2, "INSERT INTO rb_t VALUES (1000, 10)");
      ASSERT_EQ(rb2.Abort(), Status::kSuccess);
    }
    const uint64_t hits_rb = s2.CeFeedback().HitCount();
    const uint64_t misses_rb = s2.CeFeedback().MissCount();
    auto ro2 = db2->BeginReadOnlyContext();
    ASSERT_FALSE(
        RunSql(&s2, &ro2, "EXPLAIN SELECT id FROM rb_t WHERE a = 10").empty());
    EXPECT_GT(s2.CeFeedback().HitCount(), hits_rb);
    EXPECT_EQ(s2.CeFeedback().MissCount(), misses_rb);
    SqlEngine s3(*db2);
    ASSERT_FALSE(
        RunSql(&s3, &ro2, "EXPLAIN SELECT id FROM rb_t WHERE a = 10").empty());
    EXPECT_GT(s3.CeFeedback().HitCount(), 0U);
    EXPECT_EQ(s3.CeFeedback().MissCount(), 0U);
    ASSERT_EQ(ro2.PreCommit(), Status::kSuccess);
    db2->DeleteAll();
  }
}

TEST_F(SqlEngineExtraTest,
       PlanCacheReplaySharesCeFeedbackAndIsolatesDirtyTransactions) {
  const std::string path = "sql_pc_cefb_share_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  db->SetAutoAnalyzeEnabled(false);
  uint64_t committed_epoch = 0;
  {
    SqlEngine init(*db);
    auto ctx = db->BeginContext();
    RunSql(&init, &ctx, "CREATE TABLE pc_cf (id INT64, a INT64)");
    RunSql(&init, &ctx,
           "INSERT INTO pc_cf VALUES (1, 10), (2, 10), (3, 20), (4, 20), "
           "(5, 20)");
    RunSql(&init, &ctx, "ANALYZE pc_cf");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    auto ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ro.GetTable("pc_cf"));
    committed_epoch = ro.TableLayoutEpoch(*tbl);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  auto make_key = [&](int64_t val) {
    const std::vector<feedback::RelationInstance> insts{
        {.alias = "pc_cf",
         .physical_table = "pc_cf",
         .layout_generation = committed_epoch}};
    const std::vector<Expression> preds{BinaryExpressionExp(
        ColumnValueExp(ColumnName("pc_cf.a")), BinaryOperation::kEquals,
        ConstantValueExp(Value(val)))};
    return feedback::BuildCanonicalFeedbackKey(
        static_cast<uint8_t>(cascades::LogicalOperator::kScan), insts, preds);
  };

  SqlEngine s1(*db);
  // 1. Prime PlanCache on a = 10, then clear feedback so only the replay can
  //    populate and flush a = 20.
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(&s1, &ro, "SELECT id FROM pc_cf WHERE a = 10").size(), 2U);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  s1.CeFeedback().Clear();
  db->ClearSharedCeFeedback();

  const uint64_t replays_before = PlanCacheStats().replays.load();
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(&s1, &ro, "SELECT id FROM pc_cf WHERE a = 20").size(), 3U);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before);

  // While s1 is still alive, a new session sees the flushed replay feedback.
  const auto key_20 = make_key(20);
  ASSERT_TRUE(key_20.has_value());
  {
    SqlEngine s2(*db);
    const auto peek = s2.CeFeedback().Peek(*key_20);
    ASSERT_TRUE(peek.has_value());
    EXPECT_DOUBLE_EQ(peek->observed_rows, 3.0);
  }

  // 2. Dirty-txn isolation: replay inside an uncommitted write transaction must
  //    block shared export until the dirty transaction finishes and clear on
  //    abort, while not leaving ce_feedback_dirty_txns_ stuck > 0.
  s1.CeFeedback().Clear();
  db->ClearSharedCeFeedback();
  {
    auto dirty = db->BeginContext();
    RunSql(&s1, &dirty, "INSERT INTO pc_cf VALUES (6, 20), (7, 20)");
    const uint64_t dirty_replays = PlanCacheStats().replays.load();
    ASSERT_EQ(RunSql(&s1, &dirty, "SELECT id FROM pc_cf WHERE a = 20").size(),
              5U);
    EXPECT_GT(PlanCacheStats().replays.load(), dirty_replays);

    // A concurrent clean commit on the same session must not flush while dirty
    // is active.
    {
      auto ro = db->BeginReadOnlyContext();
      ASSERT_EQ(RunSql(&s1, &ro, "SELECT id FROM pc_cf WHERE a = 10").size(),
                2U);
      ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
    }
    EXPECT_TRUE(db->ExportSharedCeFeedback().exact_entries.empty());

    ASSERT_EQ(dirty.Abort(), Status::kSuccess);
    EXPECT_EQ(s1.CeFeedback().Size(), 0U);
  }

  // After abort, dirty_txns counter is back to 0 and clean replay flushes.
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(&s1, &ro, "SELECT id FROM pc_cf WHERE a = 10").size(), 2U);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  const auto key_10 = make_key(10);
  ASSERT_TRUE(key_10.has_value());
  {
    SqlEngine s3(*db);
    const auto peek = s3.CeFeedback().Peek(*key_10);
    ASSERT_TRUE(peek.has_value());
    EXPECT_DOUBLE_EQ(peek->observed_rows, 2.0);
  }
  db->DeleteAll();
}

TEST_F(SqlEngineExtraTest,
       GlobalCompiledPlanSharingConcurrentExecutionAndIsolation) {
  ASSERT_SUCCESS(context_->PreCommit());
  context_.reset();
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();
  const ScopeExit cleanup([&] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    CurrentPspTemplates().Clear();
    ClearSessionTempTables();
  });

  {
    auto setup = database_->BeginContext();
    RunSql(engine_.get(), &setup,
           "CREATE TABLE gshare (batch_id INT64, sym INT64, bid INT64)");
    std::string vals;
    for (int i = 0; i < 64; ++i) {
      if (i > 0) vals += ", ";
      vals += "(" + std::to_string(i / 8) + ", " + std::to_string(i % 8) +
              ", " + std::to_string(100 + i) + ")";
    }
    RunSql(engine_.get(), &setup, "INSERT INTO gshare VALUES " + vals);
    RunSql(engine_.get(), &setup, "ANALYZE gshare");
    ASSERT_SUCCESS(setup.PreCommit());
  }

  auto make_sql = [](int b, int sym) {
    return "SELECT COUNT(*), SUM(bid) FROM gshare WHERE batch_id < " +
           std::to_string(b) + " AND sym = " + std::to_string(sym);
  };
  auto expected_for = [](int b, int sym) {
    int64_t cnt = 0;
    int64_t sum = 0;
    for (int i = 0; i < 64; ++i) {
      if (i / 8 < b && i % 8 == sym) {
        ++cnt;
        sum += 100 + i;
      }
    }
    return std::vector<Row>{Row({Value(cnt), cnt == 0 ? Value() : Value(sum)})};
  };

  // Warm in one dedicated session (also populates shared PSP metadata).
  PreparedPlanSessionCache warm_session;
  {
    ScopedPreparedPlanSession scope(&warm_session);
    auto ro = database_->BeginReadOnlyContext();
    SqlEngine eng(*database_);
    EXPECT_EQ(RunSql(&eng, &ro, make_sql(8, 0)), expected_for(8, 0));
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Concurrent fresh sessions on separate threads must share the compiled plan
  // and PSP template without re-filling and return exact per-literal results.
  const uint64_t fills_after_warm = PlanCacheStats().fills.load();
  const uint64_t replays_before = PlanCacheStats().replays.load();
  std::atomic<int> failures{0};
  std::vector<std::thread> workers;
  for (int t = 0; t < 4; ++t) {
    workers.emplace_back([&, t] {
      PreparedPlanSessionCache session;
      ScopedPreparedPlanSession scope(&session);
      SqlEngine eng(*database_);
      auto ro = database_->BeginReadOnlyContext();
      for (int iter = 0; iter < 16; ++iter) {
        const int sym = (t + iter) % 8;
        if (RunSql(&eng, &ro, make_sql(8, sym)) != expected_for(8, sym)) {
          ++failures;
        }
      }
      if (!ro.PreCommit().ok()) {
        ++failures;
      }
    });
  }
  for (auto& w : workers) {
    w.join();
  }
  EXPECT_EQ(failures.load(), 0);
  EXPECT_EQ(PlanCacheStats().fills.load(), fills_after_warm);
  EXPECT_GE(PlanCacheStats().replays.load(), replays_before + 64U);

  // Two distinct Database instances with identical schema/SQL never share
  // plans.
  auto db2_or = Database::Create("gshare_db2-" + RandomString());
  ASSERT_TRUE(db2_or.HasValue());
  auto db2 = db2_or.MoveValue();
  const ScopeExit drop_db2([&] { db2->DeleteAll(); });
  {
    auto setup = db2->BeginContext();
    SqlEngine eng2(*db2);
    RunSql(&eng2, &setup,
           "CREATE TABLE gshare (batch_id INT64, sym INT64, bid INT64)");
    RunSql(&eng2, &setup, "INSERT INTO gshare VALUES (0, 0, 9999)");
    ASSERT_SUCCESS(setup.PreCommit());
  }
  {
    PreparedPlanSessionCache s2;
    ScopedPreparedPlanSession scope(&s2);
    SqlEngine eng2(*db2);
    auto ro = db2->BeginReadOnlyContext();
    EXPECT_EQ(
        RunSql(&eng2, &ro, make_sql(8, 0)),
        std::vector<Row>({Row({Value(int64_t{1}), Value(int64_t{9999})})}));
    ASSERT_SUCCESS(ro.PreCommit());
  }
  {
    PreparedPlanSessionCache s1;
    ScopedPreparedPlanSession scope(&s1);
    SqlEngine eng1(*database_);
    auto ro = database_->BeginReadOnlyContext();
    EXPECT_EQ(RunSql(&eng1, &ro, make_sql(8, 0)), expected_for(8, 0));
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Uncommitted DDL sees its own schema and never poisons other sessions.
  {
    PreparedPlanSessionCache ddl_session;
    ScopedPreparedPlanSession scope(&ddl_session);
    auto ddl = database_->BeginContext();
    SqlEngine eng(*database_);
    RunSql(
        &eng, &ddl,
        "CREATE TABLE gshare_tmp_ddl (batch_id INT64, sym INT64, bid INT64)");
    RunSql(&eng, &ddl, "INSERT INTO gshare_tmp_ddl VALUES (0, 0, 77)");
    EXPECT_EQ(RunSql(&eng, &ddl,
                     "SELECT COUNT(*), SUM(bid) FROM gshare_tmp_ddl "
                     "WHERE batch_id < 8 AND sym = 0"),
              std::vector<Row>({Row({Value(int64_t{1}), Value(int64_t{77})})}));
    ASSERT_SUCCESS(ddl.Abort());
  }
  {
    PreparedPlanSessionCache other;
    ScopedPreparedPlanSession scope(&other);
    auto ro = database_->BeginReadOnlyContext();
    SqlEngine eng(*database_);
    EXPECT_FALSE(eng.Execute(ro,
                             "SELECT COUNT(*), SUM(bid) FROM gshare_tmp_ddl "
                             "WHERE batch_id < 8 AND sym = 0")
                     .HasValue());
    ASSERT_SUCCESS(ro.Abort());
  }

  // Temp tables stay isolated to the creating session.
  {
    PreparedPlanSessionCache temp_session;
    ScopedPreparedPlanSession scope(&temp_session);
    auto ctx = database_->BeginContext();
    SqlEngine eng(*database_);
    RunSql(&eng, &ctx,
           "CREATE TEMP TABLE gshare (batch_id INT64, sym INT64, bid INT64)");
    RunSql(&eng, &ctx, "INSERT INTO gshare VALUES (0, 0, 12345)");
    EXPECT_EQ(
        RunSql(&eng, &ctx, make_sql(8, 0)),
        std::vector<Row>({Row({Value(int64_t{1}), Value(int64_t{12345})})}));
    ASSERT_SUCCESS(ctx.PreCommit());
    ClearSessionTempTables();
  }
  {
    PreparedPlanSessionCache clean_session;
    ScopedPreparedPlanSession scope(&clean_session);
    auto ro = database_->BeginReadOnlyContext();
    SqlEngine eng(*database_);
    EXPECT_EQ(RunSql(&eng, &ro, make_sql(8, 0)), expected_for(8, 0));
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Committed DROP + CREATE invalidates the globally shared plan.
  {
    auto ddl = database_->BeginContext();
    RunSql(engine_.get(), &ddl, "DROP TABLE gshare");
    RunSql(engine_.get(), &ddl,
           "CREATE TABLE gshare (batch_id INT64, sym INT64, bid INT64)");
    RunSql(engine_.get(), &ddl, "INSERT INTO gshare VALUES (0, 0, 42)");
    ASSERT_SUCCESS(ddl.PreCommit());
  }
  {
    PreparedPlanSessionCache post_ddl;
    ScopedPreparedPlanSession scope(&post_ddl);
    auto ro = database_->BeginReadOnlyContext();
    SqlEngine eng(*database_);
    EXPECT_EQ(RunSql(&eng, &ro, make_sql(8, 0)),
              std::vector<Row>({Row({Value(int64_t{1}), Value(int64_t{42})})}));
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST_F(SqlEngineExtraTest,
       PlanCacheOorSkipsSingleTableIndexFreeScansButEvictsJoinsAndIndexed) {
  ASSERT_SUCCESS(context_->PreCommit());
  context_.reset();
  database_->SetAutoAnalyzeEnabled(false);
  PreparedPlanCache::Instance().Clear();
  CurrentCompiledPlans().clear();
  CurrentPspTemplates().Clear();
  const ScopeExit cleanup([&] {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    CurrentPspTemplates().Clear();
  });

  {
    auto ctx = database_->BeginContext();
    RunSql(engine_.get(), &ctx,
           "CREATE TABLE oor_plain (batch_id INT64, sym INT64, bid INT64)");
    RunSql(engine_.get(), &ctx,
           "CREATE TABLE oor_plain2 (sym INT64, weight INT64)");
    std::string vals;
    for (int i = 0; i < 128; ++i) {
      if (i > 0) vals += ", ";
      vals += "(0, " + std::to_string(i % 8) + ", " + std::to_string(i) + ")";
    }
    RunSql(engine_.get(), &ctx, "INSERT INTO oor_plain VALUES " + vals);
    RunSql(engine_.get(), &ctx,
           "INSERT INTO oor_plain2 VALUES (0, 1), (1, 2), (2, 3)");
    RunSql(engine_.get(), &ctx, "ANALYZE oor_plain");
    RunSql(engine_.get(), &ctx, "ANALYZE oor_plain2");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const std::string q_agg =
      "SELECT COUNT(*), SUM(bid) FROM oor_plain WHERE batch_id < 1 AND sym = 0";
  const std::string q_grp =
      "SELECT sym, COUNT(*), SUM(bid) FROM oor_plain WHERE batch_id = 0 "
      "GROUP BY sym";
  const std::string q_self =
      "SELECT COUNT(*) FROM oor_plain a JOIN oor_plain b ON a.sym = b.sym "
      "WHERE a.batch_id >= 0";
  const std::string q_join =
      "SELECT COUNT(*) FROM oor_plain a JOIN oor_plain2 b ON a.sym = b.sym "
      "WHERE a.batch_id >= 0";
  {
    auto ro = database_->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_agg).size(), 1U);
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_grp).size(), 8U);
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_self).size(), 1U);
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_join).size(), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  const uint64_t warm_rep = PlanCacheStats().replays.load();
  {
    auto ro = database_->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_self).size(), 1U);
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_join).size(), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  EXPECT_EQ(PlanCacheStats().replays.load(), warm_rep + 2U);

  // Large OOR mutation delta on index-free table must not evict single-table
  // full-scan queries, while still evicting self-join and two-table join plans.
  database_->RecordTableDmlCommitted("oor_plain", 500, /*is_delete=*/false);
  const uint64_t inv0 = PlanCacheStats().epoch_invalidations.load();
  const uint64_t rep0 = PlanCacheStats().replays.load();
  {
    auto ro = database_->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_agg).size(), 1U);
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_grp).size(), 8U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  EXPECT_EQ(PlanCacheStats().epoch_invalidations.load(), inv0);
  EXPECT_EQ(PlanCacheStats().replays.load(), rep0 + 2U);

  {
    auto ro = database_->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_self).size(), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  const uint64_t inv_after_self = PlanCacheStats().epoch_invalidations.load();
  EXPECT_GT(inv_after_self, inv0);

  {
    auto ro = database_->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_join).size(), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  EXPECT_GT(PlanCacheStats().epoch_invalidations.load(), inv_after_self);

  // Adding an index re-enables OOR eviction for the single-table query.
  {
    auto ddl = database_->BeginContext();
    RunSql(engine_.get(), &ddl, "CREATE INDEX oor_plain_sym ON oor_plain(sym)");
    RunSql(engine_.get(), &ddl, "ANALYZE oor_plain");
    ASSERT_SUCCESS(ddl.PreCommit());
  }
  {
    auto ro = database_->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_agg).size(), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  const uint64_t inv_idx = PlanCacheStats().epoch_invalidations.load();
  database_->RecordTableDmlCommitted("oor_plain", 500, /*is_delete=*/false);
  {
    auto ro = database_->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(engine_.get(), &ro, q_agg).size(), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  EXPECT_GT(PlanCacheStats().epoch_invalidations.load(), inv_idx);
}

TEST_F(SqlEngineExtraTest,
       PlanCacheReplayRecordsIntermediateCeFeedbackAndSharesConcurrently) {
  const std::string path = "sql_pc_interm_cefb_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const ScopeExit cleanup_db([&] {
    PreparedPlanCache::Instance().Clear();
    db->DeleteAll();
  });
  db->SetAutoAnalyzeEnabled(false);

  {
    SqlEngine init(*db);
    auto ctx = db->BeginContext();
    RunSql(&init, &ctx,
           "CREATE TABLE pcr_a (id INT64 NOT NULL, k INT64 NOT NULL, "
           "m INT64 NOT NULL)");
    RunSql(&init, &ctx,
           "CREATE TABLE pcr_b (id INT64 NOT NULL, k INT64 NOT NULL, "
           "m INT64 NOT NULL)");
    RunSql(&init, &ctx,
           "CREATE TABLE pcr_c (id INT64 NOT NULL, k INT64 NOT NULL, "
           "m INT64 NOT NULL)");
    const std::string fill_rows =
        "SELECT n, MOD(n, 20), MOD(n, 20) "
        "FROM UNNEST(GENERATE_ARRAY(0, 199)) AS n";
    RunSql(&init, &ctx, "INSERT INTO pcr_a " + fill_rows);
    RunSql(&init, &ctx, "INSERT INTO pcr_b " + fill_rows);
    RunSql(&init, &ctx, "INSERT INTO pcr_c " + fill_rows);
    RunSql(&init, &ctx, "ANALYZE pcr_a");
    RunSql(&init, &ctx, "ANALYZE pcr_b");
    RunSql(&init, &ctx, "ANALYZE pcr_c");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  uint64_t ep_a = 1;
  uint64_t ep_b = 1;
  uint64_t ep_c = 1;
  {
    auto ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, ro.GetTable("pcr_a"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, ro.GetTable("pcr_b"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tc, ro.GetTable("pcr_c"));
    ep_a = ro.TableLayoutEpoch(*ta);
    ep_b = ro.TableLayoutEpoch(*tb);
    ep_c = ro.TableLayoutEpoch(*tc);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  const auto make_inst = [](const std::string& alias, const std::string& tbl,
                            uint64_t ep) {
    return feedback::RelationInstance{
        .alias = alias, .physical_table = tbl, .layout_generation = ep};
  };
  const auto eq_c = [](const std::string& col, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };
  const auto eq_cc = [](const std::string& l, const std::string& r) {
    return BinaryExpressionExp(ColumnValueExp(l), BinaryOperation::kEquals,
                               ColumnValueExp(r));
  };
  const auto build_join_key = [](std::vector<feedback::RelationInstance> insts,
                                 std::vector<Expression> preds) {
    return feedback::BuildCanonicalFeedbackKey(
        static_cast<uint8_t>(cascades::LogicalOperator::kJoin), insts, preds);
  };
  const auto make_join_key = [&](int64_t val, bool ab) {
    if (ab) {
      return build_join_key(
          {make_inst("a", "pcr_a", ep_a), make_inst("b", "pcr_b", ep_b)},
          {eq_c("a.k", val), eq_c("a.m", val), eq_c("b.k", val),
           eq_c("b.m", val), eq_cc("a.id", "b.id")});
    }
    return build_join_key(
        {make_inst("b", "pcr_b", ep_b), make_inst("c", "pcr_c", ep_c)},
        {eq_c("b.k", val), eq_c("b.m", val), eq_c("c.k", val),
         eq_cc("b.id", "c.id")});
  };
  const auto ab_key_7 = make_join_key(7, true);
  const auto bc_key_7 = make_join_key(7, false);
  const auto abc_key_7 = build_join_key(
      {make_inst("a", "pcr_a", ep_a), make_inst("b", "pcr_b", ep_b),
       make_inst("c", "pcr_c", ep_c)},
      {eq_c("a.k", 7), eq_c("a.m", 7), eq_c("b.k", 7), eq_c("b.m", 7),
       eq_c("c.k", 7), eq_cc("a.id", "b.id"), eq_cc("b.id", "c.id"),
       eq_cc("a.id", "c.id")});
  ASSERT_TRUE(ab_key_7.has_value());
  ASSERT_TRUE(bc_key_7.has_value());
  ASSERT_TRUE(abc_key_7.has_value());

  const std::string join_sql =
      "SELECT a.id FROM pcr_a a JOIN pcr_b b ON a.id = b.id "
      "JOIN pcr_c c ON b.id = c.id "
      "WHERE a.k = 7 AND a.m = 7 AND b.k = 7 AND b.m = 7 AND c.k = 7";
  const std::string agg_join_sql =
      "SELECT COUNT(*) FROM pcr_a a JOIN pcr_b b ON a.id = b.id "
      "JOIN pcr_c c ON b.id = c.id "
      "WHERE a.k = 7 AND a.m = 7 AND b.k = 7 AND b.m = 7 AND c.k = 7";
  const std::string limit_join_sql = join_sql + " LIMIT 3";

  PreparedPlanSessionCache primary_session;
  ScopedPreparedPlanSession primary_scope(&primary_session);
  SqlEngine s1(*db);

  // Warm the 3-way join plan, then wipe feedback so only replay can populate.
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(&s1, &ro, join_sql).size(), 10U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  s1.CeFeedback().Clear();
  db->ClearSharedCeFeedback();

  const uint64_t replays_before = PlanCacheStats().replays.load();
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(&s1, &ro, join_sql).size(), 10U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before);
  const auto root_obs = s1.CeFeedback().Peek(*abc_key_7);
  ASSERT_TRUE(root_obs.has_value());
  EXPECT_DOUBLE_EQ(root_obs->observed_rows, 10.0);
  const auto ab_obs = s1.CeFeedback().Peek(*ab_key_7);
  const auto bc_obs = s1.CeFeedback().Peek(*bc_key_7);
  EXPECT_TRUE(ab_obs.has_value() || bc_obs.has_value());
  if (ab_obs.has_value()) EXPECT_DOUBLE_EQ(ab_obs->observed_rows, 10.0);
  if (bc_obs.has_value()) EXPECT_DOUBLE_EQ(bc_obs->observed_rows, 10.0);

  // Grouped/aggregate replay without a root feedback spec still records
  // intermediate join observations.
  {
    auto ro = db->BeginReadOnlyContext();
    const auto rows = RunSql(&s1, &ro, agg_join_sql);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{10}));
    ASSERT_SUCCESS(ro.PreCommit());
  }
  s1.CeFeedback().Clear();
  db->ClearSharedCeFeedback();
  const uint64_t agg_replays_before = PlanCacheStats().replays.load();
  {
    auto ro = db->BeginReadOnlyContext();
    const auto rows = RunSql(&s1, &ro, agg_join_sql);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{10}));
    ASSERT_SUCCESS(ro.PreCommit());
  }
  EXPECT_GT(PlanCacheStats().replays.load(), agg_replays_before);
  EXPECT_GE(s1.CeFeedback().Size(), 1U);
  const auto agg_ab = s1.CeFeedback().Peek(*ab_key_7);
  const auto agg_bc = s1.CeFeedback().Peek(*bc_key_7);
  if (agg_ab.has_value()) EXPECT_DOUBLE_EQ(agg_ab->observed_rows, 10.0);
  if (agg_bc.has_value()) EXPECT_DOUBLE_EQ(agg_bc->observed_rows, 10.0);

  // Early-stop (partial) and LIMIT replays must not record feedback.
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(&s1, &ro, limit_join_sql).size(), 3U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  s1.CeFeedback().Clear();
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(&s1, &ro, limit_join_sql).size(), 3U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  EXPECT_EQ(s1.CeFeedback().Size(), 0U);
  {
    auto ro = db->BeginReadOnlyContext();
    auto exec_or = s1.Prepare(ro, join_sql);
    ASSERT_TRUE(exec_or.HasValue());
    DataChunk chunk;
    (void)exec_or.Value()->NextBatch(&chunk, 1);
    exec_or.Value().reset();
    ASSERT_SUCCESS(ro.PreCommit());
  }
  EXPECT_EQ(s1.CeFeedback().Size(), 0U);

  // Concurrent cross-thread replay of the globally shared CompiledPlan must be
  // race-free and record accurate intermediate feedback in each session.
  db->ClearSharedCeFeedback();
  const uint64_t conc_replays_before = PlanCacheStats().replays.load();
  std::atomic<int> failures{0};
  std::vector<std::thread> workers;
  workers.reserve(4);
  for (int t = 0; t < 4; ++t) {
    workers.emplace_back([&] {
      PreparedPlanSessionCache session;
      ScopedPreparedPlanSession scope(&session);
      SqlEngine eng(*db);
      eng.CeFeedback().Clear();
      for (int iter = 0; iter < 6; ++iter) {
        auto ro = db->BeginReadOnlyContext();
        const auto rows = RunSql(&eng, &ro, join_sql);
        if (rows.size() != 10U || ro.PreCommit() != Status::kSuccess) {
          failures.fetch_add(1, std::memory_order_relaxed);
          return;
        }
      }
      const auto r_obs = eng.CeFeedback().Peek(*abc_key_7);
      const auto i_ab = eng.CeFeedback().Peek(*ab_key_7);
      const auto i_bc = eng.CeFeedback().Peek(*bc_key_7);
      if (!r_obs.has_value() || r_obs->observed_rows != 10.0 ||
          (!i_ab.has_value() && !i_bc.has_value()) ||
          (i_ab.has_value() && i_ab->observed_rows != 10.0) ||
          (i_bc.has_value() && i_bc->observed_rows != 10.0)) {
        failures.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }
  for (std::thread& w : workers) {
    w.join();
  }
  EXPECT_EQ(failures.load(), 0);
  EXPECT_GT(PlanCacheStats().replays.load(), conc_replays_before);
}

TEST_F(SqlEngineExtraTest,
       CeFeedbackTemplateSurvivesSmallDmlAndEvictsOnDriftTruncateAnalyze) {
  // 1. Direct CeFeedbackCache drift-threshold & cleanup contract.
  {
    feedback::CeFeedbackCache cache(/*max_entries=*/2);
    const std::vector<std::string> tbl_t{"t"};
    const std::vector<std::string> tbl_u{"u"};
    const std::vector<std::string> tbl_v{"v"};
    const feedback::FeedbackKey exact_t{1, 10};
    const feedback::FeedbackKey tmpl_t{2, 0};
    const feedback::FeedbackKey tmpl_u{3, 0};
    const feedback::FeedbackKey tmpl_v{4, 0};

    cache.Record(exact_t, 5.0, 50.0, feedback::ObservationKind::kComplete,
                 tbl_t);
    cache.RecordTemplate(tmpl_t, 5.0, 50.0,
                         feedback::ObservationKind::kComplete, tbl_t);
    cache.RecordTableDml("t", 1, 1000);
    EXPECT_EQ(cache.Size(), 0U);
    EXPECT_EQ(cache.TemplateSize(), 1U);
    EXPECT_EQ(cache.TrackedDmlDeltaCount(), 1U);

    cache.RecordTableDml("t", 98, 1000);
    EXPECT_EQ(cache.TemplateSize(), 1U);
    cache.RecordTableDml("t", 1, 1000);
    EXPECT_EQ(cache.TemplateSize(), 0U);
    EXPECT_EQ(cache.TrackedDmlDeltaCount(), 0U);

    // LRU eviction of the last template entry referencing a table prunes its
    // tracked DML delta.
    cache.RecordTemplate(tmpl_t, 5.0, 50.0,
                         feedback::ObservationKind::kComplete, tbl_t);
    cache.RecordTableDml("t", 5, 1000);
    EXPECT_EQ(cache.TrackedDmlDeltaCount(), 1U);
    cache.RecordTemplate(tmpl_u, 5.0, 50.0,
                         feedback::ObservationKind::kComplete, tbl_u);
    cache.RecordTemplate(tmpl_v, 5.0, 50.0,
                         feedback::ObservationKind::kComplete, tbl_v);
    EXPECT_EQ(cache.TrackedDmlDeltaCount(), 0U);

    // Clear and SyncTableStatsEpoch clean up deltas.
    cache.RecordTableDml("u", 5, 1000);
    EXPECT_EQ(cache.TrackedDmlDeltaCount(), 1U);
    (void)cache.SyncTableStatsEpoch("u", 1);
    (void)cache.SyncTableStatsEpoch("u", 2);
    EXPECT_EQ(cache.TrackedDmlDeltaCount(), 0U);
    EXPECT_EQ(cache.TemplateSize(), 1U);

    cache.RecordTableDml("v", 5, 1000);
    EXPECT_EQ(cache.TrackedDmlDeltaCount(), 1U);
    cache.Clear();
    EXPECT_EQ(cache.TrackedDmlDeltaCount(), 0U);
  }

  // 2. End-to-end HTAP behavior across 1-row DML, >= 10% drift, cross-session
  //    drift sync, TRUNCATE on a small table, and ANALYZE.
  const std::string path = "sql_cefb_htap_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const ScopeExit cleanup_db([&] {
    PreparedPlanCache::Instance().Clear();
    db->DeleteAll();
  });
  db->SetAutoAnalyzeEnabled(false);

  {
    SqlEngine init(*db);
    auto ctx = db->BeginContext();
    RunSql(&init, &ctx,
           "CREATE TABLE htap_t (id INT64 NOT NULL, a INT64 NOT NULL, "
           "b INT64 NOT NULL)");
    RunSql(&init, &ctx,
           "INSERT INTO htap_t SELECT n, MOD(n, 50), MOD(n, 50) "
           "FROM UNNEST(GENERATE_ARRAY(0, 999)) AS n");
    RunSql(&init, &ctx,
           "CREATE TABLE htap_small (id INT64 NOT NULL, a INT64 NOT NULL, "
           "b INT64 NOT NULL)");
    RunSql(&init, &ctx,
           "INSERT INTO htap_small SELECT n, MOD(n, 5), MOD(n, 5) "
           "FROM UNNEST(GENERATE_ARRAY(0, 9)) AS n");
    RunSql(&init, &ctx, "ANALYZE htap_t");
    RunSql(&init, &ctx, "ANALYZE htap_small");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  SqlEngine s1(*db);
  s1.CeFeedback().Clear();
  db->ClearSharedCeFeedback();

  const std::string q7 =
      "SELECT id FROM htap_t WHERE a = 7 AND FORMAT('%d', b) = '7'";
  const std::string q8 =
      "SELECT id FROM htap_t WHERE a = 8 AND FORMAT('%d', b) = '8'";
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(&s1, &ro, q7).size(), 20U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  ASSERT_GE(s1.CeFeedback().Size(), 1U);
  ASSERT_GE(s1.CeFeedback().TemplateSize(), 1U);
  ASSERT_GE(db->ExportSharedCeFeedback().template_entries.size(), 1U);

  // 1-row INSERT clears exact entry but keeps template alive (and usable after
  // TableLayoutEpoch advances) in both s1 and newly opened s2.
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w, "INSERT INTO htap_t VALUES (10000, 1, 1)");
    ASSERT_SUCCESS(w.PreCommit());
  }
  EXPECT_EQ(s1.CeFeedback().Size(), 0U);
  EXPECT_GE(s1.CeFeedback().TemplateSize(), 1U);
  EXPECT_TRUE(db->ExportSharedCeFeedback().exact_entries.empty());
  EXPECT_GE(db->ExportSharedCeFeedback().template_entries.size(), 1U);

  {
    auto ro = db->BeginReadOnlyContext();
    const uint64_t tmpl_before = s1.CeFeedback().TemplateHitCount();
    (void)RunSql(&s1, &ro, "EXPLAIN " + q8);
    EXPECT_GT(s1.CeFeedback().TemplateHitCount(), tmpl_before);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  SqlEngine s2(*db);
  EXPECT_GE(s2.CeFeedback().TemplateSize(), 1U);

  // >= 10% cumulative DML (99 more rows -> 100 / 1000) evicts template in s1,
  // shared DB cache, and s2 (on next sync).
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w,
           "INSERT INTO htap_t SELECT 20000 + n, MOD(n, 50), MOD(n, 50) "
           "FROM UNNEST(GENERATE_ARRAY(0, 98)) AS n");
    ASSERT_SUCCESS(w.PreCommit());
  }
  EXPECT_EQ(s1.CeFeedback().TemplateSize(), 0U);
  EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());
  {
    auto ro = db->BeginReadOnlyContext();
    (void)RunSql(&s2, &ro, "EXPLAIN " + q8);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  EXPECT_EQ(s2.CeFeedback().TemplateSize(), 0U);

  // TRUNCATE TABLE on a small (10-row < 64) table evicts template immediately.
  {
    auto ro = db->BeginReadOnlyContext();
    (void)RunSql(&s1, &ro,
                 "SELECT id FROM htap_small "
                 "WHERE a = 1 AND FORMAT('%d', b) = '1'");
    ASSERT_SUCCESS(ro.PreCommit());
  }
  ASSERT_GE(s1.CeFeedback().TemplateSize(), 1U);
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w, "TRUNCATE TABLE htap_small");
    ASSERT_SUCCESS(w.PreCommit());
  }
  EXPECT_EQ(s1.CeFeedback().TemplateSize(), 0U);
  EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());

  // ANALYZE evicts template immediately.
  {
    auto ro = db->BeginReadOnlyContext();
    (void)RunSql(&s1, &ro, q7);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  ASSERT_GE(s1.CeFeedback().TemplateSize(), 1U);
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w, "ANALYZE htap_t");
    ASSERT_SUCCESS(w.PreCommit());
  }
  EXPECT_EQ(s1.CeFeedback().TemplateSize(), 0U);
  EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());
}

TEST_F(SqlEngineExtraTest,
       CeFeedbackTemplateReloadMergeDriftAndZeroRowTruncate) {
  const std::string path = "sql_cefb_r2p0_" + RandomString(12);
  const ScopeExit cleanup_cache([] { PreparedPlanCache::Instance().Clear(); });
  const std::string q7 =
      "SELECT id FROM htap_t WHERE a = 7 AND FORMAT('%d', b) = '7'";
  const std::string q8 =
      "SELECT id FROM htap_t WHERE a = 8 AND FORMAT('%d', b) = '8'";
  auto has_table_entry = [](const Database::SharedCeFeedbackSnapshot& snap,
                            std::string_view tbl) {
    return std::ranges::any_of(snap.template_entries, [&](const auto& e) {
      return std::ranges::find(e.tables, tbl) != e.tables.end();
    });
  };

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    db->SetAutoAnalyzeEnabled(false);
    page_id_t empty_pid = 0;
    {
      SqlEngine init(*db);
      auto ctx = db->BeginContext();
      RunSql(&init, &ctx,
             "CREATE TABLE htap_t (id INT64 NOT NULL, a INT64 NOT NULL, "
             "b INT64 NOT NULL)");
      RunSql(&init, &ctx,
             "INSERT INTO htap_t SELECT n, MOD(n, 50), MOD(n, 50) "
             "FROM UNNEST(GENERATE_ARRAY(0, 999)) AS n");
      RunSql(&init, &ctx,
             "CREATE TABLE empty_t (id INT64 NOT NULL, a INT64 NOT NULL, "
             "b INT64 NOT NULL)");
      ASSIGN_OR_ASSERT_FAIL(Table, et, db->GetTable(ctx, "empty_t"));
      empty_pid = et.FirstPageId();
      RunSql(&init, &ctx, "ANALYZE htap_t");
      RunSql(&init, &ctx, "ANALYZE empty_t");
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    // Cumulative 1-row DMLs without a shared LRU entry still evict s1 on sync.
    {
      SqlEngine s1(*db);
      SqlEngine s2(*db);
      s1.CeFeedback().Clear();
      s2.CeFeedback().Clear();
      db->ClearSharedCeFeedback();
      {
        auto ro = db->BeginReadOnlyContext();
        ASSERT_EQ(RunSql(&s1, &ro, q7).size(), 20U);
        ASSERT_SUCCESS(ro.PreCommit());
      }
      ASSERT_GE(s1.CeFeedback().TemplateSize(), 1U);
      db->ClearSharedCeFeedback();
      for (int i = 0; i < 100; ++i) {
        auto w = db->BeginContext();
        RunSql(&s2, &w,
               "INSERT INTO htap_t VALUES (" + std::to_string(30000 + i) +
                   ", 1, 1)");
        ASSERT_SUCCESS(w.PreCommit());
      }
      {
        auto ro = db->BeginReadOnlyContext();
        (void)RunSql(&s1, &ro, "EXPLAIN " + q8);
        ASSERT_SUCCESS(ro.PreCommit());
      }
      EXPECT_EQ(s1.CeFeedback().TemplateSize(), 0U);
    }

    // 1-row DML + cross-session merge drops exact and preserves template.
    {
      SqlEngine init(*db);
      auto ctx = db->BeginContext();
      RunSql(&init, &ctx, "ANALYZE htap_t");
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    ASSERT_EQ(db->TableAnalyzedRows("htap_t"), 1100U);

    {
      SqlEngine sa(*db);
      SqlEngine sb(*db);
      sa.CeFeedback().Clear();
      sb.CeFeedback().Clear();
      db->ClearSharedCeFeedback();
      {
        auto ro = db->BeginReadOnlyContext();
        ASSERT_EQ(RunSql(&sa, &ro, q7).size(), 20U);
        ASSERT_SUCCESS(ro.PreCommit());
      }
      ASSERT_GE(sa.CeFeedback().Size(), 1U);
      ASSERT_GE(sa.CeFeedback().TemplateSize(), 1U);
      db->ClearSharedCeFeedback();

      {
        auto w = db->BeginContext();
        RunSql(&sb, &w, "INSERT INTO htap_t VALUES (40000, 1, 1)");
        ASSERT_SUCCESS(w.PreCommit());
      }
      sa.FlushCeFeedbackToDatabase();
      const auto merged = db->ExportSharedCeFeedback();
      EXPECT_TRUE(merged.exact_entries.empty());
      EXPECT_TRUE(has_table_entry(merged, "htap_t"));
    }

    // 0-row TRUNCATE bumps drift_epoch without changing layout_epoch and blocks
    // stale-session template resurrection.
    {
      SqlEngine st1(*db);
      SqlEngine st2(*db);
      st1.CeFeedback().Clear();
      st2.CeFeedback().Clear();
      {
        auto ro = db->BeginReadOnlyContext();
        ASSERT_TRUE(
            RunSql(&st1, &ro,
                   "SELECT id FROM empty_t WHERE a = 1 AND FORMAT('%d', b) = "
                   "'1'")
                .empty());
        ASSERT_SUCCESS(ro.PreCommit());
      }
      ASSERT_GE(st1.CeFeedback().TemplateSize(), 1U);
      const uint64_t layout_before = db->TableLayoutEpoch(empty_pid);
      const uint64_t drift_before = db->TableCeFeedbackDriftEpoch("empty_t");
      {
        auto w = db->BeginContext();
        RunSql(&st2, &w, "TRUNCATE TABLE empty_t");
        ASSERT_SUCCESS(w.PreCommit());
      }
      EXPECT_EQ(db->TableLayoutEpoch(empty_pid), layout_before);
      EXPECT_GT(db->TableCeFeedbackDriftEpoch("empty_t"), drift_before);
      st1.FlushCeFeedbackToDatabase();
      EXPECT_FALSE(has_table_entry(db->ExportSharedCeFeedback(), "empty_t"));
    }
  }

  // Reopen after the single-row INSERT keeps htap_t's template and tracks the
  // remaining 109 mutations toward threshold 110 (1100 / 10).
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db2, Database::Create(path));
  const ScopeExit cleanup_db2([&] { db2->DeleteAll(); });
  db2->SetAutoAnalyzeEnabled(false);
  const auto reopened_snap = db2->ExportSharedCeFeedback();
  EXPECT_TRUE(reopened_snap.exact_entries.empty());
  EXPECT_TRUE(has_table_entry(reopened_snap, "htap_t"));
  EXPECT_FALSE(has_table_entry(reopened_snap, "empty_t"));

  SqlEngine sr(*db2);
  EXPECT_GE(sr.CeFeedback().TemplateSize(), 1U);
  {
    auto w = db2->BeginContext();
    RunSql(&sr, &w,
           "INSERT INTO htap_t SELECT 50000 + n, MOD(n, 50), MOD(n, 50) "
           "FROM UNNEST(GENERATE_ARRAY(0, 107)) AS n");
    ASSERT_SUCCESS(w.PreCommit());
  }
  EXPECT_TRUE(has_table_entry(db2->ExportSharedCeFeedback(), "htap_t"));
  {
    auto w = db2->BeginContext();
    RunSql(&sr, &w, "INSERT INTO htap_t VALUES (60000, 1, 1)");
    ASSERT_SUCCESS(w.PreCommit());
  }
  EXPECT_FALSE(has_table_entry(db2->ExportSharedCeFeedback(), "htap_t"));
}

TEST_F(SqlEngineExtraTest,
       CeFeedbackInvalidatesOnCachedMixedCaseTruncateAndMergeDelete) {
  const std::string path = "sql_cefb_r2p1_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const ScopeExit cleanup([&] {
    PreparedPlanCache::Instance().Clear();
    db->DeleteAll();
  });
  db->SetAutoAnalyzeEnabled(false);

  SqlEngine s1(*db);
  {
    auto ctx = db->BeginContext();
    RunSql(&s1, &ctx,
           "CREATE TABLE htap_small (id INT64 NOT NULL, a INT64 NOT NULL, "
           "b INT64 NOT NULL)");
    RunSql(&s1, &ctx,
           "INSERT INTO htap_small SELECT n, MOD(n, 5), MOD(n, 5) "
           "FROM UNNEST(GENERATE_ARRAY(0, 9)) AS n");
    RunSql(&s1, &ctx,
           "CREATE TABLE src_ids (id INT64 NOT NULL, a INT64 NOT NULL, "
           "b INT64 NOT NULL)");
    RunSql(&s1, &ctx,
           "INSERT INTO src_ids SELECT n, MOD(n, 5), MOD(n, 5) "
           "FROM UNNEST(GENERATE_ARRAY(0, 9)) AS n");
    RunSql(&s1, &ctx, "ANALYZE htap_small");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::string probe =
      "SELECT id FROM htap_small WHERE a = 1 AND FORMAT('%d', b) = '1'";

  // Warm the compiled plan cache with a mixed-case TRUNCATE TABLE and a
  // parameterized mixed-case unconditional DELETE (both wrap FullScanPlan in
  // RelationRenamePlan). Note literal-free TRUNCATE is stored in the thread
  // cache without immutable_exact_read, while the templatable unconditional
  // DELETE replays directly through ServeFromPlanCache's Kind::kDelete branch.
  const std::string uncond_del_sql =
      "DELETE FROM HTAP_SMALL WHERE id IS NOT NULL OR id = 1";
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w, "TRUNCATE TABLE HTAP_SMALL");
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w, uncond_del_sql);
    ASSERT_SUCCESS(w.PreCommit());
  }
  const auto uncond_cached =
      FindThreadCompiledPlan(ExtractSqlTemplate(uncond_del_sql).fingerprint,
                             db.get(), db->SchemaEpoch());
  ASSERT_NE(uncond_cached, nullptr);
  ASSERT_EQ(uncond_cached->kind, CompiledPlan::Kind::kDelete);
  ASSERT_NE(uncond_cached->plan, nullptr);
  EXPECT_EQ(uncond_cached->plan->NodeKind(), PlanKind::kRelationRename);
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w, "INSERT INTO htap_small VALUES (0, 1, 1), (1, 1, 1)");
    ASSERT_SUCCESS(w.PreCommit());
  }
  // Warm conditional mixed-case DELETE as well.
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w, "DELETE FROM HTAP_SMALL WHERE id = 999");
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(&s1, &ro, probe).size(), 2U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  ASSERT_GE(s1.CeFeedback().TemplateSize(), 1U);
  ASSERT_FALSE(db->ExportSharedCeFeedback().template_entries.empty());

  // Cached conditional DELETE must keep templates alive.
  const uint64_t cond_replays_before = PlanCacheStats().replays.load();
  const uint64_t cond_drift_before =
      db->TableCeFeedbackDriftEpoch("htap_small");
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w, "DELETE FROM HTAP_SMALL WHERE id = 999");
    ASSERT_SUCCESS(w.PreCommit());
  }
  EXPECT_GT(PlanCacheStats().replays.load(), cond_replays_before);
  EXPECT_GE(s1.CeFeedback().TemplateSize(), 1U);
  EXPECT_EQ(db->TableCeFeedbackDriftEpoch("htap_small"), cond_drift_before);

  // Cached mixed-case unconditional DELETE (deleting 2 < analyzed_rows=10 < 64)
  // must unwrap RelationRenamePlan, wipe templates, and bump drift_epoch.
  const uint64_t uncond_replays_before = PlanCacheStats().replays.load();
  const uint64_t uncond_drift_before =
      db->TableCeFeedbackDriftEpoch("htap_small");
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w, uncond_del_sql);
    ASSERT_SUCCESS(w.PreCommit());
  }
  EXPECT_GT(PlanCacheStats().replays.load(), uncond_replays_before);
  EXPECT_EQ(s1.CeFeedback().TemplateSize(), 0U);
  EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());
  EXPECT_GT(db->TableCeFeedbackDriftEpoch("htap_small"), uncond_drift_before);

  // Repeated mixed-case TRUNCATE TABLE (even on 0 rows) also wipes templates
  // and bumps drift_epoch; verify its cached entry also wraps kRelationRename.
  const auto trunc_cached = FindThreadCompiledPlan(
      ExtractSqlTemplate("TRUNCATE TABLE HTAP_SMALL").fingerprint, db.get(),
      db->SchemaEpoch());
  ASSERT_NE(trunc_cached, nullptr);
  ASSERT_EQ(trunc_cached->kind, CompiledPlan::Kind::kDelete);
  ASSERT_NE(trunc_cached->plan, nullptr);
  EXPECT_EQ(trunc_cached->plan->NodeKind(), PlanKind::kRelationRename);
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w, "INSERT INTO htap_small VALUES (0, 1, 1)");
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(&s1, &ro, probe).size(), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  ASSERT_GE(s1.CeFeedback().TemplateSize(), 1U);
  const uint64_t trunc_drift_before =
      db->TableCeFeedbackDriftEpoch("htap_small");
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w, "TRUNCATE TABLE HTAP_SMALL");
    ASSERT_SUCCESS(w.PreCommit());
  }
  EXPECT_EQ(s1.CeFeedback().TemplateSize(), 0U);
  EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());
  EXPECT_GT(db->TableCeFeedbackDriftEpoch("htap_small"), trunc_drift_before);

  // MERGE without DELETE does not mark deleted mutations; MERGE with DELETE
  // passes is_delete=true so deleting all 10 analyzed rows evicts templates.
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w,
           "INSERT INTO htap_small SELECT n, MOD(n, 5), MOD(n, 5) "
           "FROM UNNEST(GENERATE_ARRAY(0, 9)) AS n");
    RunSql(&s1, &w, "ANALYZE htap_small");
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(RunSql(&s1, &ro, probe).size(), 2U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  ASSERT_GE(s1.CeFeedback().TemplateSize(), 1U);
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w,
           "MERGE INTO htap_small t "
           "USING (SELECT 0 AS id, 1 AS a, 1 AS b) s ON t.id = s.id "
           "WHEN MATCHED THEN UPDATE SET a = s.a");
    ASSERT_SUCCESS(w.PreCommit());
  }
  EXPECT_EQ(
      db->TablePendingMutationCounts("htap_small").committed_deleted_mutations,
      0U);
  EXPECT_GE(s1.CeFeedback().TemplateSize(), 1U);

  const uint64_t merge_drift_before =
      db->TableCeFeedbackDriftEpoch("htap_small");
  {
    auto w = db->BeginContext();
    RunSql(&s1, &w,
           "MERGE INTO htap_small t USING src_ids s ON t.id = s.id "
           "WHEN MATCHED THEN DELETE");
    ASSERT_SUCCESS(w.PreCommit());
  }
  EXPECT_EQ(
      db->TablePendingMutationCounts("htap_small").committed_deleted_mutations,
      10U);
  EXPECT_EQ(s1.CeFeedback().TemplateSize(), 0U);
  EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());
  EXPECT_GT(db->TableCeFeedbackDriftEpoch("htap_small"), merge_drift_before);
}

TEST_F(SqlEngineExtraTest,
       CeFeedbackCoversGroupByOuterSemiAntiJoinsPlanCacheAndDmlDrift) {
  const std::string path = "sql_cefb_ext_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const ScopeExit cleanup_db([&] {
    PreparedPlanCache::Instance().Clear();
    db->DeleteAll();
  });
  db->SetAutoAnalyzeEnabled(false);

  {
    SqlEngine init(*db);
    auto ctx = db->BeginContext();
    RunSql(&init, &ctx,
           "CREATE TABLE ce_a (id INT64 NOT NULL, g1 INT64 NOT NULL, "
           "g2 INT64 NOT NULL, f INT64 NOT NULL, nk INT64)");
    RunSql(&init, &ctx,
           "CREATE TABLE ce_b (id INT64 NOT NULL, m INT64 NOT NULL, nk INT64)");
    RunSql(&init, &ctx, "CREATE TABLE ce_c (id INT64 NOT NULL)");
    // ce_a: 100 rows; g1 has 5 distinct values, g2 has 25 distinct values;
    // ids 0..99; nk = id (non-null).
    RunSql(&init, &ctx,
           "INSERT INTO ce_a "
           "SELECT n, MOD(n, 5), MOD(n, 25), MOD(n, 4), n "
           "FROM UNNEST(GENERATE_ARRAY(0, 99)) AS n");
    // ce_b: 40 rows; ids 0..39 (with 2 rows each for 0..9, 1 for 10..29);
    // nk is id for 0..9, NULL for 10 (to trigger kNullAwareAnti on NOT IN).
    RunSql(
        &init, &ctx,
        "INSERT INTO ce_b "
        "SELECT MOD(n, 30), MOD(n, 4), CASE WHEN n = 39 THEN NULL ELSE n END "
        "FROM UNNEST(GENERATE_ARRAY(0, 39)) AS n");
    RunSql(&init, &ctx, "INSERT INTO ce_c VALUES (1), (2), (3)");
    RunSql(&init, &ctx, "ANALYZE ce_a");
    RunSql(&init, &ctx, "ANALYZE ce_b");
    RunSql(&init, &ctx, "ANALYZE ce_c");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto read_epochs = [&]() -> std::pair<uint64_t, uint64_t> {
    auto ro = db->BeginReadOnlyContext();
    auto ta = ro.GetTable("ce_a");
    auto tb = ro.GetTable("ce_b");
    EXPECT_TRUE(ta.HasValue() && tb.HasValue());
    const uint64_t ea = ro.TableLayoutEpoch(*ta.Value());
    const uint64_t eb = ro.TableLayoutEpoch(*tb.Value());
    EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
    return {ea, eb};
  };
  const auto [ep_a, ep_b] = read_epochs();
  const feedback::RelationInstance ia{
      .alias = "a", .physical_table = "ce_a", .layout_generation = ep_a};
  const feedback::RelationInstance ib{
      .alias = "b", .physical_table = "ce_b", .layout_generation = ep_b};
  const auto spj_a = feedback::FeedbackNode::Spj({ia}, {});
  const auto spj_b = feedback::FeedbackNode::Spj({ib}, {});
  const Expression eq_ab = BinaryExpressionExp(
      ColumnValueExp("a.id"), BinaryOperation::kEquals, ColumnValueExp("b.id"));
  const Expression eq_nk = BinaryExpressionExp(
      ColumnValueExp("a.nk"), BinaryOperation::kEquals, ColumnValueExp("b.nk"));
  const auto eq_int = [](const std::string& col, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };

  PreparedPlanSessionCache session_cache;
  ScopedPreparedPlanSession session_scope(&session_cache);
  SqlEngine eng(*db);
  eng.CeFeedback().Clear();

  const auto k_agg_g1 = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(spj_a, {ColumnValueExp("a.g1")}));
  const auto k_agg_g2 = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(spj_a, {ColumnValueExp("a.g2")}));
  const auto k_agg_g1_g2 = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(
          spj_a, {ColumnValueExp("a.g1"), ColumnValueExp("a.g2")}));
  const auto k_agg_empty = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(spj_a, {}));
  const auto k_left_ab = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kLeftOuter, spj_a, spj_b,
                                          {eq_ab}));
  const auto k_left_ba = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kLeftOuter, spj_b, spj_a,
                                          {eq_ab}));
  const auto k_full_ab = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kFullOuter, spj_a, spj_b,
                                          {eq_ab}));
  const auto k_semi_ab = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kSemi, spj_a, spj_b,
                                          {eq_ab}));
  const auto k_anti_ab = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kAnti, spj_a, spj_b,
                                          {eq_ab}));
  const auto k_naa_ab = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::KindedJoin(JoinKind::kNullAwareAnti, spj_a,
                                          spj_b, {eq_nk}));
  const auto k_agg_over_left = feedback::BuildCanonicalFeedbackTreeKey(
      *feedback::FeedbackNode::Aggregation(
          feedback::FeedbackNode::KindedJoin(JoinKind::kLeftOuter, spj_a, spj_b,
                                             {eq_ab}),
          {ColumnValueExp("a.g1")}));
  ASSERT_TRUE(k_agg_g1 && k_agg_g2 && k_agg_g1_g2 && k_agg_empty && k_left_ab &&
              k_left_ba && k_full_ab && k_semi_ab && k_anti_ab && k_naa_ab &&
              k_agg_over_left);

  // 1. GROUP BY g1 vs g2 non-collision, reversed key order, empty grouping,
  //    and LIMIT truncation exclusion.
  {
    auto ro = db->BeginReadOnlyContext();
    ASSERT_EQ(
        RunSql(&eng, &ro, "SELECT g1, COUNT(*) FROM ce_a GROUP BY g1 LIMIT 2")
            .size(),
        2U);
    EXPECT_FALSE(eng.CeFeedback().Peek(*k_agg_g1).has_value());

    ASSERT_EQ(
        RunSql(&eng, &ro, "SELECT g1, COUNT(*) FROM ce_a GROUP BY g1").size(),
        5U);
    const auto obs_g1 = eng.CeFeedback().Peek(*k_agg_g1);
    ASSERT_TRUE(obs_g1.has_value());
    EXPECT_DOUBLE_EQ(obs_g1->observed_rows, 5.0);
    EXPECT_FALSE(eng.CeFeedback().Peek(*k_agg_g2).has_value());

    ASSERT_EQ(
        RunSql(&eng, &ro, "SELECT g2, COUNT(*) FROM ce_a GROUP BY g2").size(),
        25U);
    const auto obs_g2 = eng.CeFeedback().Peek(*k_agg_g2);
    ASSERT_TRUE(obs_g2.has_value());
    EXPECT_DOUBLE_EQ(obs_g2->observed_rows, 25.0);
    EXPECT_DOUBLE_EQ(eng.CeFeedback().Peek(*k_agg_g1)->observed_rows, 5.0);

    ASSERT_EQ(
        RunSql(&eng, &ro, "SELECT g2, g1, COUNT(*) FROM ce_a GROUP BY g2, g1")
            .size(),
        25U);
    const auto obs_g12 = eng.CeFeedback().Peek(*k_agg_g1_g2);
    ASSERT_TRUE(obs_g12.has_value());
    EXPECT_DOUBLE_EQ(obs_g12->observed_rows, 25.0);

    ASSERT_EQ(RunSql(&eng, &ro, "SELECT COUNT(*) FROM ce_a").size(), 1U);
    const auto obs_empty = eng.CeFeedback().Peek(*k_agg_empty);
    ASSERT_TRUE(obs_empty.has_value());
    EXPECT_DOUBLE_EQ(obs_empty->observed_rows, 1.0);

    // Optimizer EXPLAIN hits the recorded GROUP BY feedback entry.
    const uint64_t hits_before = eng.CeFeedback().HitCount();
    (void)RunSql(&eng, &ro,
                 "EXPLAIN SELECT x.g1, COUNT(*) FROM ce_a x GROUP BY x.g1");
    EXPECT_GT(eng.CeFeedback().HitCount(), hits_before);

    // DISTINCT-only (no aggregate) stays excluded.
    eng.CeFeedback().Clear();
    ASSERT_EQ(RunSql(&eng, &ro, "SELECT g1 FROM ce_a GROUP BY g1").size(), 5U);
    EXPECT_EQ(eng.CeFeedback().Size(), 0U);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 2. LEFT, RIGHT, FULL, SEMI, ANTI, NULL-AWARE ANTI joins & GROUP BY over
  //    LEFT JOIN; verify non-symmetry and PlanCache replay recording.
  eng.CeFeedback().Clear();
  {
    auto ro = db->BeginReadOnlyContext();
    // LIMIT-truncated LEFT JOIN must not record.
    ASSERT_EQ(RunSql(&eng, &ro,
                     "SELECT a.id FROM ce_a a LEFT JOIN ce_b b "
                     "ON a.id = b.id LIMIT 3")
                  .size(),
              3U);
    EXPECT_FALSE(eng.CeFeedback().Peek(*k_left_ab).has_value());

    // ce_a LEFT JOIN ce_b: ids 0..9 match twice (20), 10..29 once (20),
    // 30..99 unmatched (70) -> 110 rows.
    ASSERT_EQ(RunSql(&eng, &ro,
                     "SELECT a.id FROM ce_a a LEFT JOIN ce_b b ON a.id = b.id")
                  .size(),
              110U);
    const auto obs_left = eng.CeFeedback().Peek(*k_left_ab);
    ASSERT_TRUE(obs_left.has_value());
    EXPECT_DOUBLE_EQ(obs_left->observed_rows, 110.0);
    EXPECT_FALSE(eng.CeFeedback().Peek(*k_left_ba).has_value());

    // RIGHT JOIN(b, a) hits the exact same canonical key as LEFT JOIN(a, b)!
    const uint64_t rj_hits_before = eng.CeFeedback().HitCount();
    (void)RunSql(&eng, &ro,
                 "EXPLAIN SELECT b.id FROM ce_b b RIGHT JOIN ce_a a "
                 "ON b.id = a.id");
    EXPECT_GT(eng.CeFeedback().HitCount(), rj_hits_before);

    // RIGHT JOIN(a, b) normalizes to LEFT JOIN(b, a) -> 40 rows (all b match).
    ASSERT_EQ(RunSql(&eng, &ro,
                     "SELECT b.id FROM ce_a a RIGHT JOIN ce_b b ON a.id = b.id")
                  .size(),
              40U);
    const auto obs_right = eng.CeFeedback().Peek(*k_left_ba);
    ASSERT_TRUE(obs_right.has_value());
    EXPECT_DOUBLE_EQ(obs_right->observed_rows, 40.0);

    // FULL JOIN(a, b) -> 110 rows, and EXPLAIN FULL JOIN(b, a) hits it.
    ASSERT_EQ(RunSql(&eng, &ro,
                     "SELECT a.id FROM ce_a a FULL JOIN ce_b b ON a.id = b.id")
                  .size(),
              110U);
    const auto obs_full = eng.CeFeedback().Peek(*k_full_ab);
    ASSERT_TRUE(obs_full.has_value());
    EXPECT_DOUBLE_EQ(obs_full->observed_rows, 110.0);
    const uint64_t fj_hits_before = eng.CeFeedback().HitCount();
    (void)RunSql(&eng, &ro,
                 "EXPLAIN SELECT b.id FROM ce_b b FULL JOIN ce_a a "
                 "ON b.id = a.id");
    EXPECT_GT(eng.CeFeedback().HitCount(), fj_hits_before);

    // SEMI JOIN (EXISTS): 30 matching ce_a rows (0..29).
    ASSERT_EQ(RunSql(&eng, &ro,
                     "SELECT a.id FROM ce_a a "
                     "WHERE EXISTS (SELECT 1 FROM ce_b b WHERE b.id = a.id)")
                  .size(),
              30U);
    const auto obs_semi = eng.CeFeedback().Peek(*k_semi_ab);
    ASSERT_TRUE(obs_semi.has_value());
    EXPECT_DOUBLE_EQ(obs_semi->observed_rows, 30.0);
    // IN (SELECT b.id FROM ce_b b) resolves the renamed subquery projection and
    // hits the same canonical kSemi feedback key as EXISTS.
    const uint64_t in_hits_before = eng.CeFeedback().HitCount();
    (void)RunSql(&eng, &ro,
                 "EXPLAIN SELECT a.id FROM ce_a a "
                 "WHERE a.id IN (SELECT b.id FROM ce_b b)");
    EXPECT_GT(eng.CeFeedback().HitCount(), in_hits_before);

    // ANTI JOIN (NOT EXISTS): 70 unmatched ce_a rows (30..99).
    ASSERT_EQ(
        RunSql(&eng, &ro,
               "SELECT a.id FROM ce_a a "
               "WHERE NOT EXISTS (SELECT 1 FROM ce_b b WHERE b.id = a.id)")
            .size(),
        70U);
    const auto obs_anti = eng.CeFeedback().Peek(*k_anti_ab);
    ASSERT_TRUE(obs_anti.has_value());
    EXPECT_DOUBLE_EQ(obs_anti->observed_rows, 70.0);

    // NULL-AWARE ANTI JOIN (NOT IN with nullable ce_b.nk containing NULL): 0.
    ASSERT_EQ(RunSql(&eng, &ro,
                     "SELECT a.id FROM ce_a a "
                     "WHERE a.nk NOT IN (SELECT b.nk FROM ce_b b)")
                  .size(),
              0U);
    const auto obs_naa = eng.CeFeedback().Peek(*k_naa_ab);
    ASSERT_TRUE(obs_naa.has_value());
    EXPECT_DOUBLE_EQ(obs_naa->observed_rows, 0.0);
    const uint64_t naa_hits_before = eng.CeFeedback().HitCount();
    (void)RunSql(&eng, &ro,
                 "EXPLAIN SELECT x.id FROM ce_a x "
                 "WHERE x.nk NOT IN (SELECT y.nk FROM ce_b y)");
    EXPECT_GT(eng.CeFeedback().HitCount(), naa_hits_before);

    // GROUP BY over LEFT JOIN: 5 groups.
    ASSERT_EQ(RunSql(&eng, &ro,
                     "SELECT a.g1, COUNT(*) FROM ce_a a "
                     "LEFT JOIN ce_b b ON a.id = b.id GROUP BY a.g1")
                  .size(),
              5U);
    const auto obs_agg_lj = eng.CeFeedback().Peek(*k_agg_over_left);
    ASSERT_TRUE(obs_agg_lj.has_value());
    EXPECT_DOUBLE_EQ(obs_agg_lj->observed_rows, 5.0);

    // Warm PlanCache replay for GROUP BY with WHERE predicate re-records exact
    // observation (and template key on exact-parameter replay).
    const std::string grp_param_sql =
        "SELECT g2, COUNT(*) FROM ce_a WHERE f = 1 GROUP BY g2";
    const auto k_grp_f1 = feedback::BuildCanonicalFeedbackTreeKey(
        *feedback::FeedbackNode::Aggregation(
            feedback::FeedbackNode::Spj({ia}, {eq_int("a.f", 1)}),
            {ColumnValueExp("a.g2")}));
    const auto k_grp_f2 = feedback::BuildCanonicalFeedbackTreeKey(
        *feedback::FeedbackNode::Aggregation(
            feedback::FeedbackNode::Spj({ia}, {eq_int("a.f", 2)}),
            {ColumnValueExp("a.g2")}));
    const auto tk_grp_f = feedback::BuildTemplateFeedbackTreeKey(
        *feedback::FeedbackNode::Aggregation(
            feedback::FeedbackNode::Spj({ia}, {eq_int("a.f", 1)}),
            {ColumnValueExp("a.g2")}));
    ASSERT_TRUE(k_grp_f1 && k_grp_f2 && tk_grp_f);
    ASSERT_EQ(RunSql(&eng, &ro, grp_param_sql).size(), 25U);
    eng.CeFeedback().Clear();
    const uint64_t rep_before = PlanCacheStats().replays.load();
    ASSERT_EQ(RunSql(&eng, &ro, grp_param_sql).size(), 25U);
    EXPECT_GT(PlanCacheStats().replays.load(), rep_before);
    ASSERT_TRUE(eng.CeFeedback().Peek(*k_grp_f1).has_value());
    EXPECT_DOUBLE_EQ(eng.CeFeedback().Peek(*k_grp_f1)->observed_rows, 25.0);
    const auto tmpl_f1 = eng.CeFeedback().PeekTemplateObservation(*tk_grp_f);
    ASSERT_TRUE(tmpl_f1.has_value());
    const uint64_t tmpl_samples_before = tmpl_f1->sample_count;
    // Cross-parameter replay records exact count for f = 2 without polluting
    // the template observation using f = 1's compile-time raw estimate.
    ASSERT_EQ(RunSql(&eng, &ro,
                     "SELECT g2, COUNT(*) FROM ce_a WHERE f = 2 GROUP BY g2")
                  .size(),
              25U);
    if (const auto tmpl_after =
            eng.CeFeedback().PeekTemplateObservation(*tk_grp_f)) {
      EXPECT_EQ(tmpl_after->sample_count, tmpl_samples_before);
    }
    const auto obs_grp_f2 = eng.CeFeedback().Peek(*k_grp_f2);
    ASSERT_TRUE(obs_grp_f2.has_value());
    EXPECT_DOUBLE_EQ(obs_grp_f2->observed_rows, 25.0);

    // Warm PlanCache replay for LEFT JOIN with WHERE predicate on RHS (ON).
    const std::string lj_param_sql =
        "SELECT a.id FROM ce_a a LEFT JOIN ce_b b "
        "ON a.id = b.id WHERE a.f = 1";
    const auto k_lj_f1 = feedback::BuildCanonicalFeedbackTreeKey(
        *feedback::FeedbackNode::KindedJoin(
            JoinKind::kLeftOuter,
            feedback::FeedbackNode::Spj({ia}, {eq_int("a.f", 1)}), spj_b,
            {eq_ab}));
    const auto tk_lj_f = feedback::BuildTemplateFeedbackTreeKey(
        *feedback::FeedbackNode::KindedJoin(
            JoinKind::kLeftOuter,
            feedback::FeedbackNode::Spj({ia}, {eq_int("a.f", 1)}), spj_b,
            {eq_ab}));
    ASSERT_TRUE(k_lj_f1 && tk_lj_f);
    const size_t lj_f1_rows = RunSql(&eng, &ro, lj_param_sql).size();
    eng.CeFeedback().Clear();
    const uint64_t lj_rep_before = PlanCacheStats().replays.load();
    ASSERT_EQ(RunSql(&eng, &ro, lj_param_sql).size(), lj_f1_rows);
    EXPECT_GT(PlanCacheStats().replays.load(), lj_rep_before);
    ASSERT_TRUE(eng.CeFeedback().Peek(*k_lj_f1).has_value());
    EXPECT_DOUBLE_EQ(eng.CeFeedback().Peek(*k_lj_f1)->observed_rows,
                     static_cast<double>(lj_f1_rows));
    EXPECT_TRUE(eng.CeFeedback().PeekTemplateObservation(*tk_lj_f).has_value());
    ASSERT_SUCCESS(ro.PreCommit());

    // 3. DML drift invalidation across referenced tables (ce_b) while leaving
    //    ce_a-only and unrelated ce_c DML behavior intact.
    {
      auto ro2 = db->BeginReadOnlyContext();
      ASSERT_EQ(RunSql(&eng, &ro2, grp_param_sql).size(), 25U);
      ASSERT_EQ(RunSql(&eng, &ro2, lj_param_sql).size(), lj_f1_rows);
      ASSERT_SUCCESS(ro2.PreCommit());
    }
    {
      auto w = db->BeginContext();
      RunSql(&eng, &w, "INSERT INTO ce_c VALUES (99)");
      ASSERT_SUCCESS(w.PreCommit());
    }
    EXPECT_TRUE(eng.CeFeedback().Peek(*k_grp_f1).has_value());
    EXPECT_TRUE(eng.CeFeedback().Peek(*k_lj_f1).has_value());

    // 1-row INSERT into ce_b drops exact LEFT JOIN (touches ce_b), keeps exact
    // GROUP BY on ce_a, and keeps LEFT JOIN template below drift threshold.
    {
      auto w = db->BeginContext();
      RunSql(&eng, &w, "INSERT INTO ce_b VALUES (50, 1, 50)");
      ASSERT_SUCCESS(w.PreCommit());
    }
    EXPECT_TRUE(eng.CeFeedback().Peek(*k_grp_f1).has_value());
    EXPECT_FALSE(eng.CeFeedback().Peek(*k_lj_f1).has_value());
    EXPECT_TRUE(eng.CeFeedback().PeekTemplateObservation(*tk_lj_f).has_value());

    // Bulk INSERT into ce_b crossing kDmlDriftMinRows (64) evicts template.
    {
      auto w = db->BeginContext();
      RunSql(&eng, &w,
             "INSERT INTO ce_b "
             "SELECT 100 + n, MOD(n, 4), 100 + n "
             "FROM UNNEST(GENERATE_ARRAY(0, 69)) AS n");
      ASSERT_SUCCESS(w.PreCommit());
    }
    EXPECT_FALSE(
        eng.CeFeedback().PeekTemplateObservation(*tk_lj_f).has_value());
    EXPECT_TRUE(
        eng.CeFeedback().PeekTemplateObservation(*tk_grp_f).has_value());
  }
}

}  // namespace tinylamb
