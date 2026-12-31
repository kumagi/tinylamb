/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_ast_visitor_internal.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

class MaterializedViewTest : public ::testing::Test {
 protected:
  void SetUp() override {
    database_name_ = "matview_test-" + RandomString(8);
    auto database_or = Database::Create(database_name_);
    ASSERT_TRUE(database_or.HasValue()) << database_or.GetStatus();
    database_ = std::move(database_or.Value());
    // One long-lived context per test: DDL and DML share the session's
    // transaction the way a client session would (the pattern the other
    // frontend test fixtures use).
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

  std::vector<Row> Run(const std::string& sql) {
    StatusOr<Executor> prepared = engine_->Prepare(*context_, sql);
    if (!prepared.HasValue()) {
      last_error_ = engine_->LastError();
      ADD_FAILURE() << sql << " failed: " << last_error_;
      return {};
    }
    std::vector<Row> rows;
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      rows.push_back(row);
      row = Row();
    }
    if (prepared.Value()->GetStatus() != Status::kSuccess) {
      last_error_ = "executor error";
      ADD_FAILURE() << sql << " executor error";
      return {};
    }
    return rows;
  }

  bool Fails(const std::string& sql) {
    StatusOr<Executor> prepared = engine_->Prepare(*context_, sql);
    if (!prepared.HasValue()) {
      last_error_ = engine_->LastError();
      return true;
    }
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
    }
    if (prepared.Value()->GetStatus() != Status::kSuccess) {
      last_error_ = "executor error";
      return true;
    }
    return false;
  }

  std::string Explain(const std::string& sql) {
    auto ex = engine_->Execute(*context_, "EXPLAIN " + sql);
    EXPECT_TRUE(ex.HasValue()) << sql << ": " << engine_->LastError();
    std::string text;
    Row r;
    while (ex.HasValue() && ex.Value().Next(&r)) {
      if (r.Count() > 0 && !r[0].IsNull()) {
        text.append(r[0].value.varchar_value);
        text.push_back('\n');
      }
    }
    return text;
  }

  bool UsesMv(const std::string& sql, const std::string& mv) {
    return Explain(sql).find(mv) != std::string::npos;
  }

  std::string database_name_;
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
  std::string last_error_;
};

}  // namespace

// CREATE MATERIALIZED VIEW materializes the query into a catalog table that
// answers queries like any base relation, persists the defining text, and
// cleans up on DROP.  Staleness is manual: rows only change through an
// explicit recreate (or base-table writes followed by a recreate).
TEST_F(MaterializedViewTest, DropTableClearsMaterializedViewDefinition) {
  Run("CREATE TABLE mat_src (k INT64);");
  Run("INSERT INTO mat_src VALUES (1), (2);");
  Run("CREATE MATERIALIZED VIEW m AS SELECT k FROM mat_src;");
  // DROP TABLE on the materialized view's backing physical table (m) must
  // remove the view's definition too.
  Run("DROP TABLE m;");
  EXPECT_FALSE(Fails("CREATE MATERIALIZED VIEW m AS SELECT k FROM mat_src;"))
      << last_error_;
  EXPECT_FALSE(Fails("DROP MATERIALIZED VIEW m;")) << last_error_;
}

TEST_F(MaterializedViewTest, ViewAndTablesShareOneCaseInsensitiveNamespace) {
  Run("CREATE VIEW occupied_name AS SELECT 17 AS id");
  EXPECT_TRUE(Fails("CREATE TABLE OCCUPIED_NAME (id INT64)"));
  EXPECT_TRUE(Fails("CREATE TABLE occupied_name AS SELECT 30 AS id"));
  EXPECT_TRUE(
      Fails("CREATE MATERIALIZED VIEW occupied_name AS SELECT 30 AS id"));
  EXPECT_EQ(Run("SELECT id FROM occupied_name"),
            std::vector<Row>({Row({Value(17)})}));
  Run("DROP VIEW occupied_name");
  Run("CREATE TABLE occupied_name (id INT64)");
  EXPECT_TRUE(Fails("CREATE OR REPLACE VIEW OCCUPIED_NAME AS SELECT 30 AS id"));
  Run("INSERT INTO occupied_name VALUES (42)");
  EXPECT_EQ(Run("SELECT id FROM occupied_name"),
            std::vector<Row>({Row({Value(42)})}));
  // The same shared namespace applies to RENAME TO and materialized views.
  Run("CREATE VIEW rename_view_target AS SELECT 9 AS id");
  Run("CREATE TABLE rename_source (id INT64)");
  EXPECT_TRUE(Fails("ALTER TABLE rename_source RENAME TO rename_view_target"));
  Run("CREATE MATERIALIZED VIEW rename_mv_target AS SELECT 1 AS id");
  EXPECT_TRUE(Fails("ALTER TABLE rename_source RENAME TO rename_mv_target"));
}

TEST_F(MaterializedViewTest, CreateQueryDropRoundTrip) {
  Run("CREATE TABLE base_t (k INT64, v STRING);");
  Run("INSERT INTO base_t VALUES (1, 'a'), (2, 'b'), (3, 'c');");
  const std::vector<Row> created =
      Run("CREATE MATERIALIZED VIEW mv_agg AS "
          "SELECT v, COUNT(*) AS c, SUM(k) AS sk FROM base_t "
          "GROUP BY v;");
  ASSERT_EQ(created.size(), 1U);
  EXPECT_EQ(std::string_view(created[0][0].value.varchar_value),
            "CREATE MATERIALIZED VIEW");
  EXPECT_EQ(created[0][1].value.int_value, 3);

  const std::vector<Row> scanned =
      Run("SELECT v, c, sk FROM mv_agg ORDER BY v;");
  ASSERT_EQ(scanned.size(), 3U);
  EXPECT_EQ(std::string_view(scanned[0][0].value.varchar_value), "a");
  EXPECT_EQ(scanned[0][1].value.int_value, 1);
  EXPECT_EQ(scanned[0][2].value.int_value, 1);
  EXPECT_EQ(std::string_view(scanned[2][0].value.varchar_value), "c");
  EXPECT_EQ(scanned[2][1].value.int_value, 1);
  EXPECT_EQ(scanned[2][2].value.int_value, 3);

  // The MV joins like a base table.
  const std::vector<Row> joined =
      Run("SELECT b.k, m.c FROM base_t b JOIN mv_agg m "
          "ON b.v = m.v WHERE b.k = 2;");
  ASSERT_EQ(joined.size(), 1U);
  EXPECT_EQ(joined[0][0].value.int_value, 2);
  EXPECT_EQ(joined[0][1].value.int_value, 1);

  // Base-table writes do not flow through (manual staleness).
  Run("INSERT INTO base_t VALUES (4, 'a');");
  const std::vector<Row> stale = Run("SELECT c FROM mv_agg WHERE v = 'a';");
  ASSERT_EQ(stale.size(), 1U);
  EXPECT_EQ(stale[0][0].value.int_value, 1);

  // DROP removes the rows and the definition.
  const std::vector<Row> dropped = Run("DROP MATERIALIZED VIEW mv_agg;");
  ASSERT_EQ(dropped.size(), 1U);
  EXPECT_EQ(std::string_view(dropped[0][0].value.varchar_value),
            "DROP MATERIALIZED VIEW");
  EXPECT_TRUE(Fails("SELECT * FROM mv_agg;"));
  EXPECT_TRUE(Fails("DROP MATERIALIZED VIEW mv_agg;"));
}

TEST_F(MaterializedViewTest, CreateNameRules) {
  Run("CREATE TABLE base_t (k INT64);");
  Run("INSERT INTO base_t VALUES (1);");
  Run("CREATE MATERIALIZED VIEW mv1 AS SELECT k FROM base_t;");
  // Duplicate without IF NOT EXISTS is a conflict...
  EXPECT_TRUE(Fails("CREATE MATERIALIZED VIEW mv1 AS SELECT k FROM base_t;"));
  // ...and IF NOT EXISTS is a silent no-op that keeps the old definition.
  const std::vector<Row> idempotent =
      Run("CREATE MATERIALIZED VIEW IF NOT EXISTS mv1 AS SELECT k + 1 AS k "
          "FROM base_t;");
  ASSERT_EQ(idempotent.size(), 1U);
  const std::vector<Row> kept = Run("SELECT k FROM mv1;");
  ASSERT_EQ(kept.size(), 1U);
  EXPECT_EQ(kept[0][0].value.int_value, 1);
  // A plain table of the same name blocks creation too.
  Run("CREATE TABLE plain_t (k INT64);");
  EXPECT_TRUE(
      Fails("CREATE MATERIALIZED VIEW plain_t AS SELECT k FROM base_t;"));
  // DROP MATERIALIZED VIEW must not accept a non-materialized table.
  EXPECT_TRUE(Fails("DROP MATERIALIZED VIEW plain_t;"));
  EXPECT_TRUE(Fails("DROP MATERIALIZED VIEW no_such_mv;"));
}

TEST_F(MaterializedViewTest, DefinitionPersistsAcrossRestart) {
  Run("CREATE TABLE base_t (k INT64);");
  Run("INSERT INTO base_t VALUES (7);");
  Run("CREATE MATERIALIZED VIEW mv_p AS SELECT k FROM base_t;");
  // Reopen: both the stored rows and the definition survive. PreCommit the
  // session, then tear it down (engine, context, database) before opening
  // the database again. PageManager does not write a final snapshot during
  // teardown; reopening recovers committed changes from the WAL and any
  // existing checkpoint.
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  engine_.reset();
  context_.reset();
  database_.reset();
  auto reopened = Database::Create(database_name_);
  ASSERT_TRUE(reopened.HasValue()) << reopened.GetStatus();
  database_ = std::move(reopened.Value());
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  engine_ = std::make_unique<SqlEngine>(*database_);
  const std::vector<Row> scanned = Run("SELECT k FROM mv_p;");
  ASSERT_EQ(scanned.size(), 1U);
  EXPECT_EQ(scanned[0][0].value.int_value, 7);
  const std::vector<Row> dropped = Run("DROP MATERIALIZED VIEW mv_p;");
  ASSERT_EQ(dropped.size(), 1U);
}

// Recreating after a DROP refreshes the content: the documented manual
// refresh path is DROP + CREATE with the same definition.
TEST_F(MaterializedViewTest, RefreshByRecreateSeesBaseWrites) {
  Run("CREATE TABLE base_t (k INT64);");
  Run("INSERT INTO base_t VALUES (1);");
  Run("CREATE MATERIALIZED VIEW mv_r AS SELECT COUNT(*) AS c FROM base_t;");
  Run("INSERT INTO base_t VALUES (2);");
  Run("DROP MATERIALIZED VIEW mv_r;");
  Run("CREATE MATERIALIZED VIEW mv_r AS SELECT COUNT(*) AS c FROM base_t;");
  const std::vector<Row> refreshed = Run("SELECT c FROM mv_r;");
  ASSERT_EQ(refreshed.size(), 1U);
  EXPECT_EQ(refreshed[0][0].value.int_value, 2);
}

TEST_F(MaterializedViewTest, RenamingBackingTableMovesViewDefinition) {
  Run("CREATE TABLE mv_rename_src (k INT64);");
  Run("INSERT INTO mv_rename_src VALUES (7);");
  Run("CREATE MATERIALIZED VIEW mv_rename AS SELECT k FROM mv_rename_src;");
  Run("ALTER TABLE mv_rename RENAME TO mv_renamed;");
  // The old name is free for a new table; DROP MATERIALIZED VIEW must target
  // the renamed view, not the unrelated new table.
  Run("CREATE TABLE mv_rename (v INT64);");
  Run("INSERT INTO mv_rename VALUES (777);");
  // The old name no longer names a materialized view; DROP MV on it must fail
  // and must NOT drop the unrelated table that now uses that name.
  EXPECT_TRUE(Fails("DROP MATERIALIZED VIEW mv_rename;"));
  const auto survived = Run("SELECT v FROM mv_rename;");
  ASSERT_EQ(survived.size(), 1U);
  EXPECT_EQ(survived[0][0], Value(int64_t{777}));
  // The renamed view still has its definition and can be dropped normally.
  EXPECT_FALSE(Fails("DROP MATERIALIZED VIEW mv_renamed;")) << last_error_;
}

TEST_F(MaterializedViewTest, AlterTableRenameBlockedByMaterializedView) {
  Run("CREATE TABLE mv_dep_base (k INT64, v INT64);");
  Run("INSERT INTO mv_dep_base VALUES (1, 10);");
  Run("CREATE MATERIALIZED VIEW mv_dep_m1 AS SELECT k, v FROM mv_dep_base;");

  const StatusOr<Executor> rename_col = engine_->Prepare(
      *context_, "ALTER TABLE mv_dep_base RENAME COLUMN v TO w;");
  const StatusOr<Executor> rename_tbl = engine_->Prepare(
      *context_, "ALTER TABLE mv_dep_base RENAME TO mv_dep_base2;");

  EXPECT_FALSE(rename_col.HasValue());
  EXPECT_EQ(rename_col.GetStatus(), Status::kConflicts);
  EXPECT_FALSE(rename_tbl.HasValue());
  EXPECT_EQ(rename_tbl.GetStatus(), Status::kConflicts);

  Run("DROP MATERIALIZED VIEW mv_dep_m1;");
  EXPECT_FALSE(Fails("ALTER TABLE mv_dep_base RENAME COLUMN v TO w;"))
      << last_error_;
  EXPECT_FALSE(Fails("ALTER TABLE mv_dep_base RENAME TO mv_dep_base2;"))
      << last_error_;
}

TEST_F(MaterializedViewTest,
       CreateMaterializedViewRejectsUnknownColumnOnEmptySource) {
  Run("CREATE TABLE mv_empty_src (k INT64);");

  const StatusOr<Executor> created = engine_->Prepare(
      *context_,
      "CREATE MATERIALIZED VIEW mv_bad AS SELECT k, v FROM mv_empty_src;");

  EXPECT_FALSE(created.HasValue());
  EXPECT_EQ(created.GetStatus(), Status::kNotExists);
  EXPECT_TRUE(Fails("SELECT * FROM mv_bad;"));
  EXPECT_EQ(
      database_->GetMaterializedViewDefinition(*context_, "mv_bad").GetStatus(),
      Status::kNotExists);
}

TEST_F(MaterializedViewTest, DropMaterializedViewBlockedByDependentView) {
  Run("CREATE TABLE mv_drop_s (k INT64);");
  Run("CREATE MATERIALIZED VIEW mv_drop_m AS SELECT k FROM mv_drop_s;");
  Run("CREATE VIEW mv_drop_vv AS SELECT k + 100 AS k2 FROM mv_drop_m;");

  const StatusOr<Executor> blocked =
      engine_->Prepare(*context_, "DROP MATERIALIZED VIEW mv_drop_m;");

  EXPECT_FALSE(blocked.HasValue());
  EXPECT_EQ(blocked.GetStatus(), Status::kConflicts);
  EXPECT_NE(engine_->LastError().find("mv_drop_vv"), std::string::npos);

  Run("DROP VIEW mv_drop_vv;");
  Run("CREATE TEMP VIEW mv_drop_tv AS SELECT k FROM mv_drop_m;");
  const StatusOr<Executor> blocked_temp =
      engine_->Prepare(*context_, "DROP MATERIALIZED VIEW mv_drop_m;");

  EXPECT_FALSE(blocked_temp.HasValue());
  EXPECT_EQ(blocked_temp.GetStatus(), Status::kConflicts);

  Run("DROP VIEW mv_drop_tv;");
  EXPECT_FALSE(Fails("DROP MATERIALIZED VIEW mv_drop_m;")) << last_error_;
}

TEST_F(MaterializedViewTest,
       RefreshRebuildsRowsAndTracksFreshnessAcrossDmlAndAnalyze) {
  Run("CREATE TABLE mv_rf_base (id INT64 PRIMARY KEY, k INT64, v INT64);");
  Run("INSERT INTO mv_rf_base VALUES (1, 10, 5), (2, 10, 7), (3, 20, 3);");
  Run("CREATE MATERIALIZED VIEW mv_rf AS "
      "SELECT k, SUM(v) AS total FROM mv_rf_base GROUP BY k;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_rf").Value(),
            true);
  EXPECT_FALSE(Fails("ANALYZE mv_rf_base;")) << last_error_;
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_rf").Value(),
            true);
  EXPECT_FALSE(Fails("INSERT INTO mv_rf_base VALUES (4, 10, 8);"))
      << last_error_;
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_rf").Value(),
            false);
  ASSERT_EQ(context_->txn_.Abort(), Status::kSuccess);

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_rf").Value(),
            true);
  Run("INSERT INTO mv_rf_base VALUES (4, 10, 8), (5, 30, 9);");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_rf").Value(),
            false);
  EXPECT_FALSE(Fails("REFRESH MATERIALIZED VIEW mv_rf;")) << last_error_;
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_rf").Value(),
            true);
  const auto rows = Run("SELECT k, total FROM mv_rf ORDER BY k;");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0], Row({Value(int64_t{10}), Value(int64_t{20})}));
  EXPECT_EQ(rows[1], Row({Value(int64_t{20}), Value(int64_t{3})}));
  EXPECT_EQ(rows[2], Row({Value(int64_t{30}), Value(int64_t{9})}));
  EXPECT_FALSE(Fails("REFRESH MATERIALIZED VIEW IF EXISTS no_such_mv;"))
      << last_error_;
  EXPECT_EQ(engine_->Prepare(*context_, "REFRESH MATERIALIZED VIEW no_such_mv;")
                .GetStatus(),
            Status::kNotExists);
  EXPECT_EQ(engine_->Prepare(*context_, "REFRESH MATERIALIZED VIEW mv_rf_base;")
                .GetStatus(),
            Status::kNotExists);
  EXPECT_EQ(
      engine_->Prepare(*context_, "REFRESH MATERIALIZED VIEW mv_rf extra;")
          .GetStatus(),
      Status::kInvalidArgument);
  EXPECT_EQ(
      engine_->Prepare(*context_, "EXPLAIN REFRESH MATERIALIZED VIEW mv_rf;")
          .GetStatus(),
      Status::kInvalidArgument);
}

TEST_F(MaterializedViewTest, RefreshFreshnessSurvivesCrashRecovery) {
  const std::string db_name = "mv_crash_" + RandomString();
  {
    auto db = Database::Create(db_name).MoveValue();
    SqlEngine eng(*db);
    auto ctx = db->BeginContext();
    ASSERT_TRUE(
        eng.Execute(ctx, "CREATE TABLE mvc_b (id INT64 PRIMARY KEY, v INT64);")
            .HasValue());
    auto ins = eng.Execute(ctx, "INSERT INTO mvc_b VALUES (1, 10), (2, 20);");
    ASSERT_TRUE(ins.HasValue());
    ins.Value().Drain();
    ASSERT_TRUE(eng.Execute(ctx,
                            "CREATE MATERIALIZED VIEW mvc_v AS "
                            "SELECT SUM(v) AS s FROM mvc_b;")
                    .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    db->EmulateCrash();
  }
  {
    auto db = Database::Create(db_name).MoveValue();
    SqlEngine eng(*db);
    auto ctx = db->BeginContext();
    EXPECT_EQ(db->IsMaterializedViewFresh(ctx, "mvc_v").Value(), true);
    auto ins = eng.Execute(ctx, "INSERT INTO mvc_b VALUES (3, 15);");
    ASSERT_TRUE(ins.HasValue());
    ins.Value().Drain();
    ASSERT_EQ(ins.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    db->EmulateCrash();
  }
  {
    auto db = Database::Create(db_name).MoveValue();
    SqlEngine eng(*db);
    auto ctx = db->BeginContext();
    EXPECT_EQ(db->IsMaterializedViewFresh(ctx, "mvc_v").Value(), false);
    auto rf = eng.Execute(ctx, "REFRESH MATERIALIZED VIEW mvc_v;");
    ASSERT_TRUE(rf.HasValue());
    rf.Value().Drain();
    ASSERT_EQ(rf.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    db->EmulateCrash();
  }
  {
    auto db = Database::Create(db_name).MoveValue();
    SqlEngine eng(*db);
    auto ctx = db->BeginContext();
    EXPECT_EQ(db->IsMaterializedViewFresh(ctx, "mvc_v").Value(), true);
    auto sel = eng.Execute(ctx, "SELECT s FROM mvc_v;");
    ASSERT_TRUE(sel.HasValue());
    Row r;
    ASSERT_TRUE(sel.Value().Next(&r));
    EXPECT_EQ(r, Row({Value(int64_t{45})}));
    EXPECT_FALSE(sel.Value().Next(&r));
  }
}

TEST_F(MaterializedViewTest, DirectDmlAbortRenameAndNestedMvInvalidate) {
  Run("CREATE TABLE mv_n_b (id INT64 PRIMARY KEY, k INT64, v INT64);");
  Run("INSERT INTO mv_n_b VALUES (1, 1, 10), (2, 1, 20);");
  Run("CREATE MATERIALIZED VIEW mv_n_in AS "
      "SELECT k, SUM(v) AS s FROM mv_n_b GROUP BY k;");
  Run("CREATE MATERIALIZED VIEW mv_n_out AS "
      "SELECT SUM(s) AS total FROM mv_n_in;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  Run("INSERT INTO mv_n_b VALUES (3, 1, 5);");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_n_in").Value(),
            false);
  EXPECT_FALSE(Fails("REFRESH MATERIALIZED VIEW mv_n_in;")) << last_error_;
  ASSERT_EQ(context_->txn_.Abort(), Status::kSuccess);

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_n_in").Value(),
            false);
  EXPECT_EQ(Run("SELECT s FROM mv_n_in;"),
            (std::vector<Row>{Row({Value(int64_t{30})})}));
  EXPECT_FALSE(Fails("REFRESH MATERIALIZED VIEW mv_n_in;")) << last_error_;
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_n_in").Value(),
            true);
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_n_out").Value(),
            false);
  EXPECT_EQ(Run("SELECT s FROM mv_n_in;"),
            (std::vector<Row>{Row({Value(int64_t{35})})}));
  EXPECT_FALSE(Fails("DELETE FROM mv_n_in;")) << last_error_;
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_n_in").Value(),
            false);
  EXPECT_FALSE(Fails("ALTER TABLE mv_n_out RENAME TO mv_n_out2;"))
      << last_error_;
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_n_out2").Value(),
            false);
  EXPECT_FALSE(Fails("REFRESH MATERIALIZED VIEW mv_n_out2;")) << last_error_;
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_n_out2").Value(),
            true);
  EXPECT_EQ(Run("SELECT total FROM mv_n_out2;"),
            (std::vector<Row>{Row({Value()})}));
}

TEST_F(MaterializedViewTest, RenameRoundTripViewAndVolatilityStayStale) {
  Run("CREATE TABLE mv_r_b (id INT64 PRIMARY KEY, v INT64);");
  Run("INSERT INTO mv_r_b VALUES (1, 10);");
  Run("CREATE MATERIALIZED VIEW mv_r_self AS SELECT id, v FROM mv_r_b;");
  Run("CREATE VIEW mv_r_view AS SELECT id, v FROM mv_r_b;");
  Run("CREATE MATERIALIZED VIEW mv_r_from_view AS "
      "SELECT id, v FROM mv_r_view;");
  Run("CREATE MATERIALIZED VIEW mv_r_rand AS "
      "SELECT id, RAND() AS r FROM mv_r_b;");
  Run("CREATE MATERIALIZED VIEW mv_r_null AS "
      "SELECT CASE WHEN v > 0 THEN 1 END AS x FROM mv_r_b;");

  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_r_self").Value(),
            true);
  EXPECT_EQ(
      database_->IsMaterializedViewFresh(*context_, "mv_r_from_view").Value(),
      false);
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_r_rand").Value(),
            false);

  EXPECT_FALSE(Fails("DELETE FROM mv_r_self;")) << last_error_;
  EXPECT_FALSE(Fails("ALTER TABLE mv_r_self RENAME TO mv_r_self2;"))
      << last_error_;
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_r_self2").Value(),
            false);
  EXPECT_FALSE(Fails("REFRESH MATERIALIZED VIEW mv_r_self2;")) << last_error_;
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_r_self2").Value(),
            true);

  EXPECT_FALSE(Fails("ALTER TABLE mv_r_self2 RENAME TO mv_r_self3;"))
      << last_error_;
  EXPECT_FALSE(Fails("DELETE FROM mv_r_self3;")) << last_error_;
  EXPECT_FALSE(Fails("ALTER TABLE mv_r_self3 RENAME TO mv_r_self2;"))
      << last_error_;
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_r_self2").Value(),
            false);

  EXPECT_FALSE(Fails("DELETE FROM mv_r_b;")) << last_error_;
  EXPECT_FALSE(Fails("REFRESH MATERIALIZED VIEW mv_r_null;")) << last_error_;
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_r_null").Value(),
            true);

  Run("CREATE TABLE mv_r_base2 (id INT64 PRIMARY KEY, v INT64);");
  Run("INSERT INTO mv_r_base2 VALUES (1, 2);");
  Run("CREATE MATERIALIZED VIEW mv_r_b2 AS SELECT id, v FROM mv_r_base2;");
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_r_b2").Value(),
            true);
  // Direct base rename is blocked while referenced, and the first_pid-keyed
  // watch/epoch ensures even a low-level RenameTable round-trip invalidates.
  ASSERT_TRUE(Fails("ALTER TABLE mv_r_base2 RENAME TO mv_r_base2_tmp;"));
  const page_id_t base2_pid =
      database_->GetTable(*context_, "mv_r_base2").Value().FirstPageId();
  EXPECT_TRUE(database_->IsMvWatchedTable(base2_pid));
  ASSERT_EQ(database_->BumpTableDataEpochInTxn(*context_, base2_pid),
            Status::kSuccess);
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_r_b2").Value(),
            false);
  // Also verify TEMP view shadowing a persistent table marks MV stale.
  Run("CREATE TEMP VIEW mv_r_base2 AS SELECT 1 AS id, 2 AS v;");
  Run("CREATE MATERIALIZED VIEW mv_r_tmpv AS SELECT id, v FROM mv_r_base2;");
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_r_tmpv").Value(),
            false);
}

TEST_F(MaterializedViewTest, SpjgMatchingRollupStaleFallbackAndRefresh) {
  Run("CREATE TABLE mvm_dim (id INT64 PRIMARY KEY, region INT64 NOT NULL);");
  Run("CREATE TABLE mvm_fact (id INT64 PRIMARY KEY, d_id INT64 NOT NULL, "
      "cat INT64 NOT NULL, amt INT64 NOT NULL);");
  for (int i = 0; i < 8; ++i) {
    Run("INSERT INTO mvm_dim VALUES (" + std::to_string(i) + ", " +
        std::to_string(i % 4) + ");");
  }
  for (int i = 0; i < 200; ++i) {
    Run("INSERT INTO mvm_fact VALUES (" + std::to_string(i) + ", " +
        std::to_string(i % 8) + ", " + std::to_string(i % 3) + ", " +
        std::to_string((i % 10) + 1) + ");");
  }
  Run("ANALYZE TABLE mvm_dim;");
  Run("ANALYZE TABLE mvm_fact;");
  Run("CREATE MATERIALIZED VIEW mvm_sales AS "
      "SELECT d.region, f.cat, SUM(f.amt) AS total_amt, COUNT(*) AS cnt "
      "FROM mvm_fact f JOIN mvm_dim d ON f.d_id = d.id "
      "GROUP BY d.region, f.cat;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  auto explain_of = [&](const std::string& sql) {
    auto ex = engine_->Execute(*context_, "EXPLAIN " + sql);
    EXPECT_TRUE(ex.HasValue()) << sql << ": " << last_error_;
    std::string text;
    Row r;
    while (ex.HasValue() && ex.Value().Next(&r)) {
      if (r.Count() > 0 && !r[0].IsNull()) {
        text.append(r[0].value.varchar_value);
        text.push_back('\n');
      }
    }
    return text;
  };
  const std::string exact_sql =
      "SELECT d.region, f.cat, SUM(f.amt) AS total_amt, COUNT(*) AS cnt "
      "FROM mvm_fact f JOIN mvm_dim d ON f.d_id = d.id "
      "WHERE d.region >= 1 GROUP BY d.region, f.cat ORDER BY d.region, f.cat";
  const std::string rollup_sql =
      "SELECT d.region, SUM(f.amt) AS total_amt, COUNT(*) AS cnt "
      "FROM mvm_fact f JOIN mvm_dim d ON f.d_id = d.id "
      "WHERE d.region >= 1 GROUP BY d.region ORDER BY d.region";
  const std::string empty_global_sql =
      "SELECT SUM(f.amt) AS total_amt, COUNT(*) AS cnt "
      "FROM mvm_fact f JOIN mvm_dim d ON f.d_id = d.id "
      "WHERE d.region >= 99";

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  const std::string ex_exact = explain_of(exact_sql);
  EXPECT_NE(ex_exact.find("mvm_sales"), std::string::npos) << ex_exact;
  EXPECT_EQ(ex_exact.find("FullScan: mvm_fact"), std::string::npos) << ex_exact;
  EXPECT_EQ(ex_exact.find("IndexScan: mvm_fact"), std::string::npos)
      << ex_exact;
  const std::string ex_rollup = explain_of(rollup_sql);
  EXPECT_NE(ex_rollup.find("mvm_sales"), std::string::npos) << ex_rollup;
  EXPECT_EQ(ex_rollup.find("FullScan: mvm_fact"), std::string::npos)
      << ex_rollup;
  const auto exact_fresh = Run(exact_sql);
  EXPECT_EQ(exact_fresh.size(), 9U);
  const auto rollup_fresh = Run(rollup_sql);
  EXPECT_EQ(rollup_fresh.size(), 3U);
  EXPECT_EQ(Run(empty_global_sql),
            (std::vector<Row>{Row({Value(), Value(int64_t{0})})}));
  // Direct self-query must never self-rewrite into a cycle.
  const auto self_rows =
      Run("SELECT region, SUM(cnt) FROM mvm_sales GROUP BY region ORDER BY "
          "region");
  EXPECT_EQ(self_rows.size(), 4U);

  // Uncommitted DML immediately invalidates MV rewrite inside same txn.
  Run("INSERT INTO mvm_fact VALUES (200, 1, 0, 1000);");
  const std::string ex_stale = explain_of(exact_sql);
  EXPECT_EQ(ex_stale.find("mvm_sales"), std::string::npos) << ex_stale;
  const auto exact_stale = Run(exact_sql);
  EXPECT_NE(exact_stale, exact_fresh);

  // Refresh restores freshness and re-enables MV rewrite with updated rows.
  ASSERT_FALSE(Fails("REFRESH MATERIALIZED VIEW mvm_sales;")) << last_error_;
  const std::string ex_refreshed = explain_of(exact_sql);
  EXPECT_NE(ex_refreshed.find("mvm_sales"), std::string::npos) << ex_refreshed;
  EXPECT_EQ(Run(exact_sql), exact_stale);
}

TEST_F(MaterializedViewTest, SpjgSoundnessGuardsAndEdgeCases) {
  auto explain_of = [&](const std::string& sql) {
    auto ex = engine_->Execute(*context_, "EXPLAIN " + sql);
    EXPECT_TRUE(ex.HasValue()) << sql << ": " << last_error_;
    std::string text;
    Row r;
    while (ex.HasValue() && ex.Value().Next(&r)) {
      if (r.Count() > 0 && !r[0].IsNull()) {
        text.append(r[0].value.varchar_value);
        text.push_back('\n');
      }
    }
    return text;
  };

  Run("CREATE TABLE mvg_dim (id INT64 PRIMARY KEY, region INT64);");
  Run("CREATE TABLE mvg_fact (id INT64 PRIMARY KEY, d_id INT64, "
      "cat INT64, amt INT64);");
  Run("INSERT INTO mvg_dim VALUES (1, 1), (2, 2), (3, NULL);");
  Run("INSERT INTO mvg_fact VALUES (1, 1, 10, 5), (2, 2, 10, NULL), "
      "(3, 3, 20, 7);");
  Run("CREATE MATERIALIZED VIEW mvg_sales AS "
      "SELECT d.region, f.cat, SUM(f.amt) AS s, COUNT(*) AS cnt, "
      "COUNT(f.amt) AS cnt_amt FROM mvg_fact f JOIN mvg_dim d ON f.d_id = d.id "
      "WHERE d.region >= 1 GROUP BY d.region, f.cat;");
  Run("CREATE MATERIALIZED VIEW mvg_global AS "
      "SELECT SUM(amt) AS s, COUNT(*) AS cnt FROM mvg_fact;");
  Run("CREATE MATERIALIZED VIEW mvg_using AS "
      "SELECT d.region, COUNT(*) AS cnt "
      "FROM mvg_fact f JOIN mvg_dim d USING (id) GROUP BY d.region;");
  Run("CREATE MATERIALIZED VIEW mvg_selfeq AS "
      "SELECT region, COUNT(*) AS cnt FROM mvg_dim "
      "WHERE region = region GROUP BY region;");
  Run("CREATE TABLE mvg_u (id INT64 PRIMARY KEY, u UINT64 NOT NULL, v INT64);");
  Run("INSERT INTO mvg_u VALUES (1, 10, 1), (2, 200, 2);");
  Run("CREATE MATERIALIZED VIEW mvg_u_mv AS "
      "SELECT u, SUM(v) AS s FROM mvg_u WHERE u >= 100 GROUP BY u;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  // Range subsumption hit (d.region >= 2 implies d.region >= 1) +
  // COUNT(nullable) vs COUNT(*).
  const std::string sub_hit =
      "SELECT d.region, SUM(f.amt) AS s, COUNT(*) AS cnt, "
      "COUNT(f.amt) AS cnt_amt FROM mvg_fact f JOIN mvg_dim d ON f.d_id = d.id "
      "WHERE d.region >= 2 GROUP BY d.region ORDER BY d.region";
  EXPECT_NE(explain_of(sub_hit).find("mvg_sales"), std::string::npos);
  EXPECT_EQ(Run(sub_hit),
            (std::vector<Row>{Row({Value(int64_t{2}), Value(),
                                   Value(int64_t{1}), Value(int64_t{0})})}));
  // Range subsumption miss (d.region >= 0 does not imply d.region >= 1).
  const std::string sub_miss =
      "SELECT d.region, SUM(f.amt) AS s FROM mvg_fact f "
      "JOIN mvg_dim d ON f.d_id = d.id WHERE d.region >= 0 GROUP BY d.region";
  EXPECT_EQ(explain_of(sub_miss).find("mvg_sales"), std::string::npos);
  // Global ungrouped MV + false compensating filter must return 1 row (NULL,0).
  EXPECT_EQ(Run("SELECT SUM(amt) AS s, COUNT(*) AS cnt FROM mvg_fact "
                "WHERE 1 = 2;"),
            (std::vector<Row>{Row({Value(), Value(int64_t{0})})}));
  // JOIN ... USING must never be treated as CROSS JOIN.
  const std::string using_q =
      "SELECT d.region, COUNT(*) AS cnt FROM mvg_fact f "
      "JOIN mvg_dim d ON f.id = d.id GROUP BY d.region";
  const std::string using_cross_q =
      "SELECT d.region, COUNT(*) AS cnt FROM mvg_fact f CROSS JOIN mvg_dim d "
      "GROUP BY d.region";
  EXPECT_EQ(explain_of(using_cross_q).find("mvg_using"), std::string::npos);
  EXPECT_EQ(Run(using_q).size(), 3U);
  // Self-equality WHERE region = region must not drop NULLs on unfiltered
  // query.
  const std::string selfeq_q =
      "SELECT region, COUNT(*) AS cnt FROM mvg_dim GROUP BY region "
      "ORDER BY region";
  EXPECT_EQ(explain_of(selfeq_q).find("mvg_selfeq"), std::string::npos);
  EXPECT_EQ(Run(selfeq_q).size(), 3U);
  // Signed/unsigned range bound must not falsely subsume u >= 100 from u >= -1.
  const std::string u_q =
      "SELECT u, SUM(v) AS s FROM mvg_u WHERE u >= -1 GROUP BY u ORDER BY u";
  EXPECT_EQ(explain_of(u_q).find("mvg_u_mv"), std::string::npos);
  EXPECT_EQ(Run(u_q).size(), 2U);

  // Self-join bijection.
  Run("CREATE TABLE mvg_e (a INT64 NOT NULL, b INT64 NOT NULL);");
  Run("INSERT INTO mvg_e VALUES (1, 2), (2, 3), (1, 3);");
  Run("CREATE MATERIALIZED VIEW mvg_p2 AS "
      "SELECT x.a, y.b, COUNT(*) AS cnt "
      "FROM mvg_e x JOIN mvg_e y ON x.b = y.a GROUP BY x.a, y.b;");
  const std::string p2_q =
      "SELECT e2.a, e1.b, COUNT(*) AS cnt "
      "FROM mvg_e e2 JOIN mvg_e e1 ON e2.b = e1.a GROUP BY e2.a, e1.b";
  EXPECT_NE(explain_of(p2_q).find("mvg_p2"), std::string::npos);
  EXPECT_EQ(Run(p2_q),
            (std::vector<Row>{Row(
                {Value(int64_t{1}), Value(int64_t{3}), Value(int64_t{1})})}));

  // 0-FROM outer query with MV-rewritten scalar subquery invalidates after DML.
  const std::string scalar_q = "SELECT (SELECT SUM(amt) FROM mvg_fact) AS s;";
  EXPECT_EQ(Run(scalar_q), (std::vector<Row>{Row({Value(int64_t{12})})}));
  Run("INSERT INTO mvg_fact VALUES (4, 1, 10, 8);");
  EXPECT_EQ(Run(scalar_q), (std::vector<Row>{Row({Value(int64_t{20})})}));
  ASSERT_EQ(context_->txn_.Abort(), Status::kSuccess);

  // TEMP TABLE shadowing persistent MV must not scan the temp table.
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  Run("CREATE TEMP TABLE mvg_global (s INT64, cnt INT64);");
  Run("INSERT INTO mvg_global VALUES (999, 999);");
  EXPECT_EQ(explain_of("SELECT SUM(amt) AS s, COUNT(*) AS cnt FROM mvg_fact;")
                .find("mvg_global"),
            std::string::npos);
  EXPECT_EQ(Run("SELECT SUM(amt) AS s, COUNT(*) AS cnt FROM mvg_fact;"),
            (std::vector<Row>{Row({Value(int64_t{12}), Value(int64_t{3})})}));

  // TEMP TABLE shadowing persistent base table must not rewrite to persistent
  // MV.
  Run("CREATE TEMP TABLE mvg_fact (id INT64, d_id INT64, cat INT64, "
      "amt INT64);");
  Run("INSERT INTO mvg_fact VALUES (1, 1, 10, 777);");
  EXPECT_EQ(Run("SELECT SUM(amt) AS s, COUNT(*) AS cnt FROM mvg_fact;"),
            (std::vector<Row>{Row({Value(int64_t{777}), Value(int64_t{1})})}));
}

TEST_F(MaterializedViewTest,
       OptimizeLogicalRoutesRewriteCteSubquerySetOpAndGroupedWindow) {
  Run("CREATE TABLE mvl_dim (id INT64 PRIMARY KEY, region INT64 NOT NULL);");
  Run("CREATE TABLE mvl_fact (id INT64 PRIMARY KEY, d_id INT64 NOT NULL, "
      "cat INT64 NOT NULL, amt INT64 NOT NULL);");
  std::string ins_dim = "INSERT INTO mvl_dim VALUES ";
  for (int i = 0; i < 8; ++i) {
    if (i > 0) ins_dim += ", ";
    ins_dim += "(" + std::to_string(i) + ", " + std::to_string(i % 4) + ")";
  }
  Run(ins_dim + ";");
  std::string ins_fact = "INSERT INTO mvl_fact VALUES ";
  for (int i = 0; i < 200; ++i) {
    if (i > 0) ins_fact += ", ";
    ins_fact += "(" + std::to_string(i) + ", " + std::to_string(i % 8) + ", " +
                std::to_string(i % 3) + ", " + std::to_string((i % 10) + 1) +
                ")";
  }
  Run(ins_fact + ";");
  Run("ANALYZE TABLE mvl_dim;");
  Run("ANALYZE TABLE mvl_fact;");
  Run("CREATE MATERIALIZED VIEW mvl_sales AS "
      "SELECT d.region, f.cat, SUM(f.amt) AS total_amt, COUNT(*) AS cnt "
      "FROM mvl_fact f JOIN mvl_dim d ON f.d_id = d.id "
      "GROUP BY d.region, f.cat;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  auto explain_of = [&](const std::string& sql) {
    auto ex = engine_->Execute(*context_, "EXPLAIN " + sql);
    EXPECT_TRUE(ex.HasValue()) << sql << ": " << last_error_;
    std::string text;
    Row r;
    while (ex.HasValue() && ex.Value().Next(&r)) {
      if (r.Count() > 0 && !r[0].IsNull()) {
        text.append(r[0].value.varchar_value);
        text.push_back('\n');
      }
    }
    return text;
  };
  auto explain_pipeline_of = [&](const std::string& sql) {
    auto ex = engine_->Execute(*context_, "EXPLAIN (PIPELINE) " + sql);
    EXPECT_TRUE(ex.HasValue()) << sql << ": " << last_error_;
    std::string text;
    Row r;
    while (ex.HasValue() && ex.Value().Next(&r)) {
      if (r.Count() > 0 && !r[0].IsNull()) {
        text.append(r[0].value.varchar_value);
        text.push_back('\n');
      }
    }
    return text;
  };

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  // 1. Multi-use WITH CTE routed through TryOptimizeLogicalSelect.
  const std::string cte_sql =
      "WITH agg AS ("
      "  SELECT d.region, f.cat, SUM(f.amt) AS total_amt, COUNT(*) AS cnt "
      "  FROM mvl_fact f JOIN mvl_dim d ON f.d_id = d.id "
      "  GROUP BY d.region, f.cat HAVING SUM(f.amt) > 0"
      ") "
      "SELECT a1.region, a1.cat, a1.total_amt + a2.total_amt AS doubled "
      "FROM agg a1 JOIN agg a2 ON a1.region = a2.region AND a1.cat = a2.cat "
      "WHERE a1.region >= 2 ORDER BY a1.region, a1.cat";
  const std::string ex_cte = explain_pipeline_of(cte_sql);
  EXPECT_NE(ex_cte.find("mvl_sales"), std::string::npos) << ex_cte;
  EXPECT_EQ(ex_cte.find("mvl_fact"), std::string::npos) << ex_cte;
  const auto cte_fresh = Run(cte_sql);
  ASSERT_EQ(cte_fresh.size(), 6U);

  // 2. IN subquery routed through TryOptimizeLogicalSelect (with MV rollup).
  const std::string subq_sql =
      "SELECT d.id, d.region FROM mvl_dim d "
      "WHERE d.region IN ("
      "  SELECT d2.region FROM mvl_fact f JOIN mvl_dim d2 ON f.d_id = d2.id "
      "  WHERE d2.region >= 2 GROUP BY d2.region HAVING SUM(f.amt) > 0"
      ") ORDER BY d.id";
  const std::string ex_subq = explain_of(subq_sql);
  EXPECT_NE(ex_subq.find("mvl_sales"), std::string::npos) << ex_subq;
  EXPECT_EQ(ex_subq.find("FullScan: mvl_fact"), std::string::npos) << ex_subq;
  const auto subq_fresh = Run(subq_sql);
  ASSERT_EQ(subq_fresh.size(), 4U);

  // 3. SetOp (UNION ALL) routed through TryOptimizeLogicalSelect.
  const std::string setop_sql =
      "SELECT d.region, f.cat, SUM(f.amt) AS total_amt "
      "FROM mvl_fact f JOIN mvl_dim d ON f.d_id = d.id "
      "WHERE d.region >= 1 GROUP BY d.region, f.cat HAVING SUM(f.amt) > 0 "
      "UNION ALL "
      "SELECT d.region, f.cat, SUM(f.amt) AS total_amt "
      "FROM mvl_fact f JOIN mvl_dim d ON f.d_id = d.id "
      "WHERE d.region >= 2 GROUP BY d.region, f.cat HAVING SUM(f.amt) > 0 "
      "ORDER BY region, cat";
  const std::string ex_setop = explain_of(setop_sql);
  EXPECT_NE(ex_setop.find("mvl_sales"), std::string::npos) << ex_setop;
  EXPECT_EQ(ex_setop.find("FullScan: mvl_fact"), std::string::npos) << ex_setop;
  const auto setop_fresh = Run(setop_sql);
  ASSERT_EQ(setop_fresh.size(), 15U);

  // 4. SetOp (BY NAME) routed through ExecuteSetOperation ->
  // TryOptimizeSetOperationPlan.
  const std::string by_name_setop_sql =
      "SELECT d.region, SUM(f.amt) AS total_amt "
      "FROM mvl_fact f JOIN mvl_dim d ON f.d_id = d.id "
      "WHERE d.region = 1 GROUP BY d.region "
      "UNION ALL BY NAME "
      "SELECT SUM(f.amt) AS total_amt, d.region "
      "FROM mvl_fact f JOIN mvl_dim d ON f.d_id = d.id "
      "WHERE d.region = 2 GROUP BY d.region "
      "ORDER BY region";
  const std::string ex_by_name = explain_of(by_name_setop_sql);
  EXPECT_NE(ex_by_name.find("mvl_sales"), std::string::npos) << ex_by_name;
  EXPECT_EQ(ex_by_name.find("FullScan: mvl_fact"), std::string::npos)
      << ex_by_name;
  const auto by_name_fresh = Run(by_name_setop_sql);
  ASSERT_EQ(by_name_fresh.size(), 2U);

  // 5. Grouped + Window query routed through TryOptimizeGroupedWindowSelect.
  const std::string gw_sql =
      "SELECT d.region, f.cat, SUM(f.amt) AS total_amt, "
      "SUM(SUM(f.amt)) OVER (PARTITION BY d.region) AS region_total "
      "FROM mvl_fact f JOIN mvl_dim d ON f.d_id = d.id "
      "WHERE d.region >= 1 GROUP BY d.region, f.cat "
      "ORDER BY d.region, f.cat";
  const std::string ex_gw = explain_of(gw_sql);
  EXPECT_NE(ex_gw.find("mvl_sales"), std::string::npos) << ex_gw;
  EXPECT_EQ(ex_gw.find("FullScan: mvl_fact"), std::string::npos) << ex_gw;
  const auto gw_fresh = Run(gw_sql);
  ASSERT_EQ(gw_fresh.size(), 9U);

  // 6. Prior read of mvl_sales in the same txn must NOT suppress MV rewrite
  // on subsequent OptimizeLogical queries (q_phys excludes unrelated
  // ctx.tables_).
  EXPECT_EQ(Run("SELECT COUNT(*) FROM mvl_sales;"),
            (std::vector<Row>{Row({Value(int64_t{12})})}));
  EXPECT_NE(explain_pipeline_of(cte_sql).find("mvl_sales"), std::string::npos);

  // 7. Direct query referencing mvl_sales inside a CTE must never self-rewrite.
  const auto self_cte =
      Run("WITH s AS (SELECT region, cnt FROM mvl_sales) "
          "SELECT region, SUM(cnt) FROM s GROUP BY region ORDER BY region;");
  ASSERT_EQ(self_cte.size(), 4U);

  // 8. Uncommitted DML immediately invalidates MV rewrite across all routes
  // (no stale plan-cache replay either) and computes updated results.
  Run("INSERT INTO mvl_fact VALUES (200, 2, 0, 1000);");
  EXPECT_EQ(explain_pipeline_of(cte_sql).find("mvl_sales"), std::string::npos);
  EXPECT_EQ(explain_of(subq_sql).find("mvl_sales"), std::string::npos);
  EXPECT_EQ(explain_of(setop_sql).find("mvl_sales"), std::string::npos);
  EXPECT_EQ(explain_of(gw_sql).find("mvl_sales"), std::string::npos);
  const auto cte_stale = Run(cte_sql);
  const auto setop_stale = Run(setop_sql);
  const auto gw_stale = Run(gw_sql);
  EXPECT_NE(cte_stale, cte_fresh);
  EXPECT_NE(setop_stale, setop_fresh);
  EXPECT_NE(gw_stale, gw_fresh);

  // 9. REFRESH restores MV freshness and re-enables rewrite with updated rows.
  ASSERT_FALSE(Fails("REFRESH MATERIALIZED VIEW mvl_sales;")) << last_error_;
  EXPECT_NE(explain_pipeline_of(cte_sql).find("mvl_sales"), std::string::npos);
  EXPECT_NE(explain_of(subq_sql).find("mvl_sales"), std::string::npos);
  EXPECT_NE(explain_of(setop_sql).find("mvl_sales"), std::string::npos);
  EXPECT_NE(explain_of(gw_sql).find("mvl_sales"), std::string::npos);
  EXPECT_EQ(Run(cte_sql), cte_stale);
  EXPECT_EQ(Run(setop_sql), setop_stale);
  EXPECT_EQ(Run(gw_sql), gw_stale);
}

TEST_F(MaterializedViewTest, PlainSpjgCteAndSetOpMatchThroughProjBelowAgg) {
  Run("CREATE TABLE mvp_dim (id INT64 PRIMARY KEY, region INT64 NOT NULL);");
  Run("CREATE TABLE mvp_fact (id INT64 PRIMARY KEY, d_id INT64 NOT NULL, "
      "cat INT64 NOT NULL, amt INT64 NOT NULL);");
  std::string ins_dim = "INSERT INTO mvp_dim VALUES ";
  for (int i = 0; i < 8; ++i) {
    if (i > 0) ins_dim += ", ";
    ins_dim += "(" + std::to_string(i) + ", " + std::to_string(i % 4) + ")";
  }
  Run(ins_dim + ";");
  std::string ins_fact = "INSERT INTO mvp_fact VALUES ";
  for (int i = 0; i < 200; ++i) {
    if (i > 0) ins_fact += ", ";
    ins_fact += "(" + std::to_string(i) + ", " + std::to_string(i % 8) + ", " +
                std::to_string(i % 3) + ", " + std::to_string((i % 10) + 1) +
                ")";
  }
  Run(ins_fact + ";");
  Run("ANALYZE TABLE mvp_dim;");
  Run("ANALYZE TABLE mvp_fact;");
  Run("CREATE MATERIALIZED VIEW mvp_sales AS "
      "SELECT d.region, f.cat, SUM(f.amt) AS total_amt, COUNT(*) AS cnt "
      "FROM mvp_fact f JOIN mvp_dim d ON f.d_id = d.id "
      "GROUP BY d.region, f.cat;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  auto explain_text = [&](const std::string& prefix, const std::string& sql) {
    auto ex = engine_->Execute(*context_, prefix + sql);
    EXPECT_TRUE(ex.HasValue()) << sql << ": " << last_error_;
    std::string text;
    Row r;
    while (ex.HasValue() && ex.Value().Next(&r)) {
      if (r.Count() > 0 && !r[0].IsNull()) {
        text.append(r[0].value.varchar_value);
        text.push_back('\n');
      }
    }
    return text;
  };

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  // Plain SPJG CTE without HAVING triggers `proj_below_agg` (empty ne.name)
  // directly beneath kAggregation in OptimizeLogical.
  const std::string plain_cte_sql =
      "WITH agg AS ("
      "  SELECT d.region, f.cat, SUM(f.amt) AS total_amt, COUNT(*) AS cnt "
      "  FROM mvp_fact f JOIN mvp_dim d ON f.d_id = d.id "
      "  GROUP BY d.region, f.cat"
      ") "
      "SELECT a1.region, a1.cat, a1.total_amt + a2.total_amt AS doubled "
      "FROM agg a1 JOIN agg a2 ON a1.region = a2.region AND a1.cat = a2.cat "
      "WHERE a1.region >= 2 ORDER BY a1.region, a1.cat";
  const std::string ex_cte = explain_text("EXPLAIN (PIPELINE) ", plain_cte_sql);
  EXPECT_NE(ex_cte.find("mvp_sales"), std::string::npos) << ex_cte;
  EXPECT_EQ(ex_cte.find("mvp_fact"), std::string::npos) << ex_cte;
  const auto cte_rows = Run(plain_cte_sql);
  ASSERT_EQ(cte_rows.size(), 6U);

  // Plain SPJG UNION ALL without HAVING triggers `proj_below_agg` on both
  // branches in OptimizeLogical.
  const std::string plain_setop_sql =
      "SELECT d.region, f.cat, SUM(f.amt) AS total_amt "
      "FROM mvp_fact f JOIN mvp_dim d ON f.d_id = d.id "
      "WHERE d.region >= 1 GROUP BY d.region, f.cat "
      "UNION ALL "
      "SELECT d.region, f.cat, SUM(f.amt) AS total_amt "
      "FROM mvp_fact f JOIN mvp_dim d ON f.d_id = d.id "
      "WHERE d.region >= 2 GROUP BY d.region, f.cat "
      "ORDER BY region, cat";
  const std::string ex_setop = explain_text("EXPLAIN ", plain_setop_sql);
  EXPECT_NE(ex_setop.find("mvp_sales"), std::string::npos) << ex_setop;
  EXPECT_EQ(ex_setop.find("FullScan: mvp_fact"), std::string::npos) << ex_setop;
  const auto setop_rows = Run(plain_setop_sql);
  ASSERT_EQ(setop_rows.size(), 15U);

  // Uncommitted base insert invalidates MV rewrite and changes totals.
  Run("INSERT INTO mvp_fact VALUES (200, 2, 0, 1000);");
  EXPECT_EQ(
      explain_text("EXPLAIN (PIPELINE) ", plain_cte_sql).find("mvp_sales"),
      std::string::npos);
  EXPECT_EQ(explain_text("EXPLAIN ", plain_setop_sql).find("mvp_sales"),
            std::string::npos);
  EXPECT_NE(Run(plain_cte_sql), cte_rows);
  EXPECT_NE(Run(plain_setop_sql), setop_rows);
}

// Residual containment runs on SargSet over every exact domain (STRING with
// the default binary order, NUMERIC, TIMESTAMP, IN lists, multi-atom ranges)
// and fails closed on DOUBLE and non-binary collations.
TEST_F(MaterializedViewTest, SargSetContainmentAcrossExactDomains) {
  Run("CREATE TABLE mvs_t (id INT64 PRIMARY KEY, s STRING NOT NULL, "
      "n NUMERIC NOT NULL, ts TIMESTAMP NOT NULL, d DOUBLE NOT NULL, "
      "ci STRING COLLATE 'und:ci' NOT NULL, amt INT64);");
  const char* const strs[] = {"a", "ab", "b", "bb", "c", "cd", "d"};
  const char* const cis[] = {"A", "b", "B", "c", "C", "d", "e"};
  std::string ins = "INSERT INTO mvs_t VALUES ";
  for (int i = 0; i < 42; ++i) {
    if (i > 0) ins += ", ";
    ins += "(" + std::to_string(i) + ", '" + strs[i % 7] + "', NUMERIC '" +
           std::to_string(i % 5) + ".5', TIMESTAMP '2024-01-0" +
           std::to_string((i % 6) + 1) + " 00:00:00+00', " +
           std::to_string(i % 4) + ".25, '" + cis[i % 7] + "', " +
           (i % 9 == 0 ? std::string("NULL") : std::to_string(i)) + ")";
  }
  Run(ins + ";");
  Run("ANALYZE TABLE mvs_t;");
  struct Probe {
    std::string mv;
    std::string sql;
    bool expect_mv;
  };
  const std::string agg = "SUM(amt) AS total, COUNT(*) AS cnt FROM mvs_t ";
  const std::vector<Probe> probes = {
      {"mvs_str", "SELECT s, " + agg + "WHERE s >= 'c' GROUP BY s ORDER BY s",
       true},
      {"mvs_str",
       "SELECT s, " + agg + "WHERE s > 'b' AND s <= 'cd' GROUP BY s ORDER BY s",
       true},
      {"mvs_str",
       "SELECT s, " + agg + "WHERE s IN ('bb', 'd') GROUP BY s ORDER BY s",
       true},
      {"mvs_str", "SELECT s, " + agg + "WHERE s > 'a' GROUP BY s ORDER BY s",
       false},
      {"mvs_str",
       "SELECT s, " + agg + "WHERE s IN ('ab', 'c') GROUP BY s ORDER BY s",
       false},
      {"mvs_num",
       "SELECT n, " + agg + "WHERE n >= NUMERIC '2.5' GROUP BY n ORDER BY n",
       true},
      {"mvs_num",
       "SELECT n, " + agg + "WHERE n > NUMERIC '1.4' GROUP BY n ORDER BY n",
       false},
      {"mvs_ts",
       "SELECT ts, " + agg +
           "WHERE ts > TIMESTAMP '2024-01-03 00:00:00+00' GROUP BY ts ORDER BY "
           "ts",
       true},
      {"mvs_ts",
       "SELECT ts, " + agg +
           "WHERE ts >= TIMESTAMP '2024-01-01 12:00:00+00' GROUP BY ts ORDER "
           "BY ts",
       false},
      {"mvs_in", "SELECT s, " + agg + "WHERE s = 'b' GROUP BY s ORDER BY s",
       true},
      {"mvs_in",
       "SELECT s, " + agg + "WHERE s IN ('a', 'c') GROUP BY s ORDER BY s",
       true},
      {"mvs_in",
       "SELECT s, " + agg + "WHERE s IN ('a', 'd') GROUP BY s ORDER BY s",
       false},
      {"mvs_dbl", "SELECT d, " + agg + "WHERE d > 2.0 GROUP BY d ORDER BY d",
       false},
      {"mvs_ci",
       "SELECT ci, " + agg + "WHERE ci >= 'c' GROUP BY ci ORDER BY ci", false},
  };
  std::vector<std::vector<Row>> expected;
  expected.reserve(probes.size());
  for (const Probe& p : probes) {
    expected.push_back(Run(p.sql));
  }

  Run("CREATE MATERIALIZED VIEW mvs_str AS SELECT s, " + agg +
      "WHERE s >= 'b' GROUP BY s;");
  Run("CREATE MATERIALIZED VIEW mvs_num AS SELECT n, " + agg +
      "WHERE n > NUMERIC '1.5' GROUP BY n;");
  Run("CREATE MATERIALIZED VIEW mvs_ts AS SELECT ts, " + agg +
      "WHERE ts >= TIMESTAMP '2024-01-02 00:00:00+00' GROUP BY ts;");
  Run("CREATE MATERIALIZED VIEW mvs_in AS SELECT s, " + agg +
      "WHERE s IN ('a', 'b', 'c') GROUP BY s;");
  Run("CREATE MATERIALIZED VIEW mvs_dbl AS SELECT d, " + agg +
      "WHERE d > 1.0 GROUP BY d;");
  Run("CREATE MATERIALIZED VIEW mvs_ci AS SELECT ci, " + agg +
      "WHERE ci >= 'b' GROUP BY ci;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  for (size_t i = 0; i < probes.size(); ++i) {
    EXPECT_EQ(UsesMv(probes[i].sql, probes[i].mv), probes[i].expect_mv)
        << probes[i].sql << "\n"
        << Explain(probes[i].sql);
    EXPECT_EQ(Run(probes[i].sql), expected[i]) << probes[i].sql;
  }
}

// AVG(x) derives from the MV's SUM(x) / COUNT(x) with native typing (NUMERIC
// stays NUMERIC, DOUBLE stays DOUBLE), NULL for all-NULL groups and empty
// global input, and a SUM/COUNT re-aggregation for coarser groupings. INT64
// (int128-rounded native AVG) and DOUBLE rollups (re-added rounded sums) fail
// closed.
TEST_F(MaterializedViewTest, AvgDerivesFromSumAndCount) {
  Run("CREATE TABLE mva_t (id INT64 PRIMARY KEY, g INT64 NOT NULL, "
      "h INT64 NOT NULL, n NUMERIC, d DOUBLE, i INT64, nn NUMERIC NOT NULL);");
  std::string ins = "INSERT INTO mva_t VALUES ";
  for (int i = 0; i < 60; ++i) {
    const int g = i % 4;
    const int h = i % 3;
    const bool all_null = g == 3 && h == 0;
    if (i > 0) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string(g) + ", " +
           std::to_string(h) + ", " +
           (all_null || i % 5 == 0
                ? std::string("NULL")
                : "NUMERIC '" + std::to_string(i * 7) + ".125'") +
           ", " +
           (all_null || i % 7 == 0 ? std::string("NULL")
                                   : std::to_string(i) + ".1") +
           ", " + std::to_string(i * 1000003) + ", NUMERIC '" +
           std::to_string(i % 11) + ".3')";
  }
  Run(ins + ";");
  Run("ANALYZE TABLE mva_t;");
  struct Probe {
    std::string sql;
    bool expect_mv;
  };
  const std::vector<Probe> probes = {
      {"SELECT g, h, AVG(n) AS an, AVG(d) AS ad FROM mva_t GROUP BY g, h "
       "ORDER BY g, h",
       true},
      {"SELECT g, AVG(n) AS an, SUM(n) AS sn, COUNT(*) AS c FROM mva_t "
       "GROUP BY g ORDER BY g",
       true},
      {"SELECT AVG(n) AS an FROM mva_t", true},
      {"SELECT AVG(n) AS an, COUNT(*) AS c FROM mva_t WHERE g >= 99", false},
      {"SELECT AVG(n) AS an, COUNT(*) AS c FROM mva_t WHERE g IN (99, 100)",
       true},
      {"SELECT g, h, AVG(nn) AS ann FROM mva_t WHERE h >= 1 GROUP BY g, h "
       "ORDER BY g, h",
       true},
      {"SELECT g, AVG(d) AS ad FROM mva_t GROUP BY g ORDER BY g", false},
      {"SELECT g, h, AVG(i) AS ai FROM mva_t GROUP BY g, h ORDER BY g, h",
       false},
  };
  std::vector<std::vector<Row>> expected;
  expected.reserve(probes.size());
  for (const Probe& p : probes) {
    expected.push_back(Run(p.sql));
  }

  Run("CREATE MATERIALIZED VIEW mva_mv AS SELECT g, h, SUM(n) AS sn, "
      "COUNT(n) AS cn, SUM(d) AS sd, COUNT(d) AS cd, SUM(i) AS si, "
      "COUNT(i) AS ci, SUM(nn) AS snn, COUNT(*) AS c FROM mva_t "
      "GROUP BY g, h;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  for (size_t i = 0; i < probes.size(); ++i) {
    EXPECT_EQ(UsesMv(probes[i].sql, "mva_mv"), probes[i].expect_mv)
        << probes[i].sql << "\n"
        << Explain(probes[i].sql);
    const std::vector<Row> got = Run(probes[i].sql);
    EXPECT_EQ(got, expected[i]) << probes[i].sql;
    for (size_t r = 0; r < got.size() && r < expected[i].size(); ++r) {
      for (size_t c = 0; c < got[r].Count(); ++c) {
        EXPECT_EQ(got[r][c].type, expected[i][r][c].type)
            << probes[i].sql << " row " << r << " col " << c;
      }
    }
  }
  ASSERT_EQ(expected[0].size(), 12U);
  // The all-NULL (g=3, h=0) group averages to NULL.
  EXPECT_TRUE(expected[0][9][2].IsNull());
  EXPECT_EQ(expected[0][1][2].type, ValueType::kNumeric);
  EXPECT_EQ(expected[0][1][3].type, ValueType::kDouble);
  ASSERT_EQ(expected[3].size(), 1U);
  EXPECT_TRUE(expected[3][0][0].IsNull());
}

// Non-aggregate (SPJ) materialized views answer SPJ queries whose predicate is
// contained in the view's: the query's projection is recomputed over the
// view's exposed columns above a compensating filter, rows match the base
// plan exactly, and freshness rules apply as for grouped views.
TEST_F(MaterializedViewTest, SpjViewMatchesWithCompensation) {
  Run("CREATE TABLE mvj_dim (id INT64 PRIMARY KEY, region INT64 NOT NULL, "
      "nm STRING);");
  Run("CREATE TABLE mvj_fact (id INT64 PRIMARY KEY, d_id INT64 NOT NULL, "
      "amt INT64, note STRING);");
  std::string ins_dim = "INSERT INTO mvj_dim VALUES ";
  for (int i = 0; i < 8; ++i) {
    if (i > 0) ins_dim += ", ";
    ins_dim += "(" + std::to_string(i) + ", " + std::to_string(i % 4) + ", 'n" +
               std::to_string(i % 3) + "')";
  }
  Run(ins_dim + ";");
  std::string ins_fact = "INSERT INTO mvj_fact VALUES ";
  for (int i = 0; i < 300; ++i) {
    if (i > 0) ins_fact += ", ";
    ins_fact += "(" + std::to_string(i) + ", " + std::to_string(i % 9) + ", " +
                (i % 13 == 0 ? std::string("NULL") : std::to_string(i % 17)) +
                ", 'x')";
  }
  Run(ins_fact + ";");
  Run("ANALYZE TABLE mvj_dim;");
  Run("ANALYZE TABLE mvj_fact;");
  struct Probe {
    std::string mv;
    std::string sql;
    bool expect_mv;
  };
  const std::string from = "FROM mvj_fact f JOIN mvj_dim d ON f.d_id = d.id ";
  const std::vector<Probe> probes = {
      {"mvj_spj",
       "SELECT f.id, f.amt, d.region " + from +
           "WHERE d.region >= 2 ORDER BY f.id",
       true},
      {"mvj_spj",
       "SELECT f.amt * 2 AS a2, d.nm " + from +
           "WHERE d.region >= 1 AND f.amt > 5 ORDER BY a2, d.nm",
       true},
      {"mvj_spj",
       "SELECT f.id, f.amt " + from + "WHERE d.region >= 0 ORDER BY f.id",
       false},
      {"mvj_spj",
       "SELECT f.id, f.note " + from + "WHERE d.region >= 2 ORDER BY f.id",
       false},
      {"mvj_single", "SELECT id, amt FROM mvj_fact WHERE amt > 12 ORDER BY id",
       true},
      {"mvj_single", "SELECT id, amt FROM mvj_fact WHERE amt >= 10 ORDER BY id",
       false},
  };
  std::vector<std::vector<Row>> expected;
  expected.reserve(probes.size());
  for (const Probe& p : probes) {
    expected.push_back(Run(p.sql));
  }

  Run("CREATE MATERIALIZED VIEW mvj_spj AS SELECT f.id, f.d_id, f.amt, "
      "d.id AS did, d.region, d.nm " +
      from + "WHERE d.region >= 1;");
  Run("CREATE MATERIALIZED VIEW mvj_single AS "
      "SELECT id, amt FROM mvj_fact WHERE amt > 10;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  for (size_t i = 0; i < probes.size(); ++i) {
    EXPECT_EQ(UsesMv(probes[i].sql, probes[i].mv), probes[i].expect_mv)
        << probes[i].sql << "\n"
        << Explain(probes[i].sql);
    EXPECT_EQ(Run(probes[i].sql), expected[i]) << probes[i].sql;
  }
  EXPECT_FALSE(expected[0].empty());
  EXPECT_EQ(Explain(probes[0].sql).find("mvj_fact"), std::string::npos);

  // A base write in the same transaction makes the view stale: the rewrite
  // stops and the base plan sees the new row; REFRESH re-enables it.
  Run("INSERT INTO mvj_fact VALUES (1000, 2, 16, 'y');");
  EXPECT_FALSE(UsesMv(probes[0].sql, "mvj_spj"));
  const std::vector<Row> stale = Run(probes[0].sql);
  EXPECT_EQ(stale.size(), expected[0].size() + 1);
  ASSERT_FALSE(Fails("REFRESH MATERIALIZED VIEW mvj_spj;")) << last_error_;
  EXPECT_TRUE(UsesMv(probes[0].sql, "mvj_spj"));
  EXPECT_EQ(Run(probes[0].sql), stale);
}

// Back-join compensation: a query joining tables beyond an SPJ view's uses the
// view for the covered join and joins the extra tables above it, provided the
// view exposes every column the covered scans would emit (join keys
// included). Bag semantics hold for duplicate extra matches.
TEST_F(MaterializedViewTest, SpjViewBackJoinsExtraTables) {
  Run("CREATE TABLE mvb_dim (id INT64 PRIMARY KEY, region INT64 NOT NULL);");
  Run("CREATE TABLE mvb_fact (id INT64 PRIMARY KEY, d_id INT64 NOT NULL, "
      "amt INT64);");
  Run("CREATE TABLE mvb_extra (id INT64 PRIMARY KEY, f_id INT64, x INT64);");
  std::string ins = "INSERT INTO mvb_dim VALUES ";
  for (int i = 0; i < 8; ++i) {
    if (i > 0) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string(i % 4) + ")";
  }
  Run(ins + ";");
  ins = "INSERT INTO mvb_fact VALUES ";
  for (int i = 0; i < 300; ++i) {
    if (i > 0) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string(i % 9) + ", " +
           (i % 11 == 0 ? std::string("NULL") : std::to_string(i % 23)) + ")";
  }
  Run(ins + ";");
  ins = "INSERT INTO mvb_extra VALUES ";
  for (int i = 0; i < 280; ++i) {
    if (i > 0) ins += ", ";
    // Several extra rows per fact row, some unmatched, some NULL keys.
    ins += "(" + std::to_string(i) + ", " +
           (i % 10 == 9 ? std::string("NULL") : std::to_string((i * 7) % 199)) +
           ", " + std::to_string(i) + ")";
  }
  Run(ins + ";");
  Run("ANALYZE TABLE mvb_dim;");
  Run("ANALYZE TABLE mvb_fact;");
  Run("ANALYZE TABLE mvb_extra;");
  struct Probe {
    std::string mv;
    std::string sql;
    bool expect_mv;
  };
  const std::string from =
      "FROM mvb_fact f JOIN mvb_dim d ON f.d_id = d.id "
      "JOIN mvb_extra e ON e.f_id = f.id ";
  const std::vector<Probe> probes = {
      {"mvb_spj",
       "SELECT f.id, f.amt, d.region, e.x " + from +
           "WHERE d.region >= 2 ORDER BY f.id, e.x",
       true},
      {"mvb_spj",
       "SELECT d.region, COUNT(*) AS c, SUM(e.x) AS sx " + from +
           "WHERE d.region >= 1 AND e.x > 3 GROUP BY d.region "
           "ORDER BY d.region",
       true},
      {"mvb_spj",
       "SELECT f.id, e.x " + from + "WHERE d.region >= 0 ORDER BY f.id, e.x",
       false},
      // An aggregate directly over the covered join (no projection between)
      // uses the view through the replaced join group.
      {"mvb_spj",
       "SELECT d.region, SUM(f.amt) AS s, COUNT(*) AS c FROM mvb_fact f "
       "JOIN mvb_dim d ON f.d_id = d.id WHERE d.region IN (1, 3) "
       "GROUP BY d.region ORDER BY d.region",
       true},
      // The view without f.id cannot feed the join with mvb_extra.
      {"mvb_nokey",
       "SELECT f.amt, e.x FROM mvb_fact f JOIN mvb_dim d ON f.d_id = d.id "
       "JOIN mvb_extra e ON e.x = f.amt WHERE d.region >= 2 "
       "ORDER BY f.amt, e.x",
       true},
      {"mvb_nokey",
       "SELECT f.amt, e.x " + from + "WHERE d.region >= 2 ORDER BY f.amt, e.x",
       false},
  };
  std::vector<std::vector<Row>> expected;
  expected.reserve(probes.size());
  for (const Probe& p : probes) {
    expected.push_back(Run(p.sql));
  }

  Run("CREATE MATERIALIZED VIEW mvb_spj AS SELECT f.id, f.d_id, f.amt, "
      "d.id AS did, d.region FROM mvb_fact f JOIN mvb_dim d ON f.d_id = d.id "
      "WHERE d.region >= 1;");
  Run("CREATE MATERIALIZED VIEW mvb_nokey AS SELECT f.d_id, f.amt, "
      "d.id AS did, d.region FROM mvb_fact f JOIN mvb_dim d ON f.d_id = d.id "
      "WHERE d.region >= 2;");
  Run("ANALYZE TABLE mvb_spj;");
  Run("ANALYZE TABLE mvb_nokey;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  for (size_t i = 0; i < probes.size(); ++i) {
    const std::string ex = Explain(probes[i].sql);
    EXPECT_EQ(ex.find(probes[i].mv) != std::string::npos, probes[i].expect_mv)
        << probes[i].sql << "\n"
        << ex;
    if (probes[i].expect_mv) {
      EXPECT_EQ(ex.find("mvb_fact"), std::string::npos) << ex;
      EXPECT_EQ(ex.find("mvb_extra") != std::string::npos,
                probes[i].sql.find("mvb_extra") != std::string::npos)
          << ex;
    }
    EXPECT_EQ(Run(probes[i].sql), expected[i]) << probes[i].sql;
  }
  EXPECT_FALSE(expected[0].empty());
}

TEST_F(MaterializedViewTest, FromOrderIndependentSingleTableAndSpjgBackJoin) {
  Run("CREATE TABLE mv6_dim (id INT64 PRIMARY KEY, grp INT64 NOT NULL);");
  Run("CREATE TABLE mv6_nonuniq (id INT64, grp INT64 NOT NULL);");
  Run("CREATE TABLE mv6_fact (id INT64 PRIMARY KEY, d_id INT64 NOT NULL, "
      "amt INT64);");
  Run("CREATE TABLE mv6_extra (id INT64 PRIMARY KEY, f_id INT64, x INT64);");
  Run("INSERT INTO mv6_dim VALUES (0, 10), (1, 10), (2, 20), (3, 30);");
  Run("INSERT INTO mv6_nonuniq VALUES (0, 10), (0, 10), (1, 20);");
  std::string ins = "INSERT INTO mv6_fact VALUES ";
  for (int i = 0; i < 400; ++i) {
    if (i > 0) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string(i % 5) + ", " +
           std::to_string((i % 2) == 0 ? 100 + (i % 50) : i % 10) + ")";
  }
  Run(ins + ";");
  ins = "INSERT INTO mv6_extra VALUES ";
  for (int i = 0; i < 160; ++i) {
    if (i > 0) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string((i * 2) % 400) +
           ", " + std::to_string(i) + ")";
  }
  Run(ins + ";");
  Run("ANALYZE TABLE mv6_dim;");
  Run("ANALYZE TABLE mv6_nonuniq;");
  Run("ANALYZE TABLE mv6_fact;");
  Run("ANALYZE TABLE mv6_extra;");

  // (a) FROM order starting with extra table still matches SPJ MV on (f, d).
  const std::string q_reordered1 =
      "SELECT f.id, d.grp, e.x FROM mv6_extra e "
      "JOIN mv6_fact f ON e.f_id = f.id "
      "JOIN mv6_dim d ON f.d_id = d.id "
      "WHERE d.grp >= 20 AND f.amt >= 140 ORDER BY f.id, e.x;";
  const std::string q_reordered2 =
      "SELECT f.id, d.grp, e.x FROM mv6_dim d "
      "JOIN mv6_extra e ON e.x >= 0 "
      "JOIN mv6_fact f ON f.d_id = d.id AND e.f_id = f.id "
      "WHERE d.grp >= 20 AND f.amt >= 140 ORDER BY f.id, e.x;";
  // (b) Single-table SPJ MV back-join.
  const std::string q_single =
      "SELECT f.id, f.amt, e.x FROM mv6_extra e "
      "JOIN mv6_fact f ON e.f_id = f.id "
      "WHERE f.amt >= 130 ORDER BY f.id, e.x;";
  // (c) SPJG aggregate MV back-join with unique dimension (rollup + exact +
  // empty global COUNT = 0), and non-unique negative case.
  const std::string q_spjg_rollup =
      "SELECT d.grp, SUM(f.amt) AS s, COUNT(*) AS c "
      "FROM mv6_fact f JOIN mv6_dim d ON f.d_id = d.id "
      "WHERE d.grp >= 10 GROUP BY d.grp ORDER BY d.grp;";
  const std::string q_spjg_exact =
      "SELECT d.id, SUM(f.amt) AS s "
      "FROM mv6_fact f JOIN mv6_dim d ON f.d_id = d.id "
      "WHERE d.grp = 20 GROUP BY d.id ORDER BY d.id;";
  const std::string q_spjg_empty =
      "SELECT COUNT(*) AS c, SUM(f.amt) AS s "
      "FROM mv6_fact f JOIN mv6_dim d ON f.d_id = d.id "
      "WHERE d.grp = 999;";
  const std::string q_spjg_nonuniq =
      "SELECT u.grp, SUM(f.amt) AS s, COUNT(*) AS c "
      "FROM mv6_fact f JOIN mv6_nonuniq u ON f.d_id = u.id "
      "GROUP BY u.grp ORDER BY u.grp;";

  const auto exp_r1 = Run(q_reordered1);
  const auto exp_r2 = Run(q_reordered2);
  const auto exp_single = Run(q_single);
  const auto exp_rollup = Run(q_spjg_rollup);
  const auto exp_exact = Run(q_spjg_exact);
  const auto exp_empty = Run(q_spjg_empty);
  const auto exp_nonuniq = Run(q_spjg_nonuniq);

  Run("CREATE MATERIALIZED VIEW mv6_spj AS "
      "SELECT f.id, f.d_id, f.amt, d.id AS did, d.grp "
      "FROM mv6_fact f JOIN mv6_dim d ON f.d_id = d.id "
      "WHERE d.grp >= 20 AND f.amt >= 140;");
  Run("CREATE MATERIALIZED VIEW mv6_hi AS "
      "SELECT id, d_id, amt FROM mv6_fact WHERE amt >= 120;");
  Run("CREATE MATERIALIZED VIEW mv6_agg AS "
      "SELECT d_id, SUM(amt) AS s, COUNT(*) AS c FROM mv6_fact GROUP BY d_id;");
  Run("ANALYZE TABLE mv6_spj;");
  Run("ANALYZE TABLE mv6_hi;");
  Run("ANALYZE TABLE mv6_agg;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  EXPECT_TRUE(UsesMv(q_reordered1, "mv6_spj")) << Explain(q_reordered1);
  EXPECT_EQ(Run(q_reordered1), exp_r1);
  EXPECT_TRUE(UsesMv(q_reordered2, "mv6_spj")) << Explain(q_reordered2);
  EXPECT_EQ(Run(q_reordered2), exp_r2);
  EXPECT_TRUE(UsesMv(q_single, "mv6_hi")) << Explain(q_single);
  EXPECT_EQ(Run(q_single), exp_single);
  EXPECT_TRUE(UsesMv(q_spjg_rollup, "mv6_agg")) << Explain(q_spjg_rollup);
  EXPECT_EQ(Run(q_spjg_rollup), exp_rollup);
  EXPECT_TRUE(UsesMv(q_spjg_exact, "mv6_agg")) << Explain(q_spjg_exact);
  EXPECT_EQ(Run(q_spjg_exact), exp_exact);
  EXPECT_TRUE(UsesMv(q_spjg_empty, "mv6_agg")) << Explain(q_spjg_empty);
  EXPECT_EQ(Run(q_spjg_empty), exp_empty);
  EXPECT_FALSE(UsesMv(q_spjg_nonuniq, "mv6_agg")) << Explain(q_spjg_nonuniq);
  EXPECT_EQ(Run(q_spjg_nonuniq), exp_nonuniq);
}

TEST_F(MaterializedViewTest, MvIndexScanIntervalContainmentAndUnblockedCse) {
  Run("CREATE TABLE mv6_iv (id INT64 PRIMARY KEY, k INT64 NOT NULL, "
      "d INTERVAL NOT NULL, v INT64);");
  std::string ins = "INSERT INTO mv6_iv VALUES ";
  for (int i = 0; i < 600; ++i) {
    if (i > 0) ins += ", ";
    ins += "(" + std::to_string(i) + ", " + std::to_string(i) + ", " +
           "INTERVAL " + std::to_string(i % 10) + " DAY, " +
           std::to_string(i * 3) + ")";
  }
  Run(ins + ";");
  Run("ANALYZE TABLE mv6_iv;");

  const std::string q_pt =
      "SELECT k, s FROM (SELECT k, SUM(v) AS s FROM mv6_iv "
      "WHERE d >= INTERVAL 5 DAY GROUP BY k) WHERE k = 105;";
  const std::string q_wide =
      "SELECT k, SUM(v) AS s FROM mv6_iv "
      "WHERE d >= INTERVAL 1 DAY AND k = 105 GROUP BY k;";
  const std::string q_cse =
      "SELECT a.id, b.v FROM "
      "(SELECT id, v FROM mv6_iv WHERE k BETWEEN 10 AND 500) a "
      "JOIN (SELECT id, v FROM mv6_iv WHERE k BETWEEN 10 AND 500) b "
      "ON a.id = b.id ORDER BY a.id;";
  const auto exp_pt = Run(q_pt);
  const auto exp_wide = Run(q_wide);
  const auto exp_cse = Run(q_cse);
  const std::string cse_before = Explain(q_cse);

  Run("CREATE MATERIALIZED VIEW mv6_iv_agg AS "
      "SELECT k, d, SUM(v) AS s FROM mv6_iv "
      "WHERE d >= INTERVAL 3 DAY GROUP BY k, d;");
  Run("CREATE INDEX mv6_iv_agg_k_idx ON mv6_iv_agg (k);");
  Run("ANALYZE TABLE mv6_iv_agg;");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  const std::string ex_pt = Explain(q_pt);
  EXPECT_NE(ex_pt.find("mv6_iv_agg"), std::string::npos) << ex_pt;
  EXPECT_NE(ex_pt.find("Index"), std::string::npos) << ex_pt;
  EXPECT_EQ(Run(q_pt), exp_pt);
  EXPECT_FALSE(UsesMv(q_wide, "mv6_iv_agg")) << Explain(q_wide);
  EXPECT_EQ(Run(q_wide), exp_wide);

  // Grouped MV `mv6_iv_agg` cannot match the ungrouped self-join, so implicit
  // CSE hoisting keeps firing if it fired without the MV.
  const std::string cse_after = Explain(q_cse);
  if (cse_before.find("$cse_") != std::string::npos ||
      cse_before.find("SharedCte") != std::string::npos) {
    EXPECT_TRUE(cse_after.find("$cse_") != std::string::npos ||
                cse_after.find("SharedCte") != std::string::npos)
        << "before:\n"
        << cse_before << "\nafter:\n"
        << cse_after;
  }
  EXPECT_EQ(Run(q_cse), exp_cse);
}

// A view created without rows never learned its ARRAY element type; the first
// rows may supply one as long as storing them loses no collation.
TEST_F(MaterializedViewTest, RefreshFillsArraysOfAViewCreatedEmpty) {
  Run("CREATE TABLE src (id INT64, x INT64, c STRING);");
  Run("CREATE MATERIALIZED VIEW mv_arr AS SELECT id, [x] AS a FROM src;");
  Run("CREATE MATERIALIZED VIEW mv_deep AS "
      "SELECT id, [STRUCT(c AS c, x AS x)] AS a FROM src;");
  Run("CREATE MATERIALIZED VIEW mv_ci AS "
      "SELECT id, [COLLATE(c, 'und:ci')] AS a FROM src;");
  Run("CREATE MATERIALIZED VIEW mv_deep_ci AS "
      "SELECT id, [STRUCT(COLLATE(c, 'und:ci') AS c, x AS x)] AS a FROM src;");
  Run("INSERT INTO src VALUES (1, 10, 'a'), (2, 20, 'B');");

  for (int round = 0; round < 2; ++round) {
    Run("REFRESH MATERIALIZED VIEW mv_arr;");
    Run("REFRESH MATERIALIZED VIEW mv_deep;");
  }

  EXPECT_EQ(Run("SELECT a[OFFSET(0)] FROM mv_arr ORDER BY id;"),
            (std::vector<Row>{Row({Value(10)}), Row({Value(20)})}));
  EXPECT_EQ(Run("SELECT a[OFFSET(0)].c, a[OFFSET(0)].x FROM mv_deep "
                "ORDER BY id;"),
            (std::vector<Row>{Row({Value("a"), Value(10)}),
                              Row({Value("B"), Value(20)})}));
  EXPECT_TRUE(Fails("REFRESH MATERIALIZED VIEW mv_ci;"));
  EXPECT_NE(last_error_.find("column type changed"), std::string::npos);
  EXPECT_TRUE(Fails("REFRESH MATERIALIZED VIEW mv_deep_ci;"));
  EXPECT_NE(last_error_.find("column type changed"), std::string::npos);
}

// Empty-created STRUCT / ARRAY<STRUCT> MVs stay untyped (`!HasNestedType()`),
// so a first refresh carrying a collated field alongside a NULL sibling must
// still fail with kConflicts instead of silently stripping the collation.
TEST_F(MaterializedViewTest,
       RefreshRejectsEmptyCreatedCollatedContainerWithPartialNull) {
  Run("CREATE TABLE src_st (id INT64, c STRING, n INT64);");
  Run("CREATE MATERIALIZED VIEW mv_st_ci AS "
      "SELECT id, STRUCT(COLLATE(c, 'und:ci') AS c, n AS n) AS s "
      "FROM src_st;");
  Run("CREATE MATERIALIZED VIEW mv_arr_st_ci AS "
      "SELECT id, [STRUCT(COLLATE(c, 'und:ci') AS c, n AS n)] AS a "
      "FROM src_st;");
  Run("CREATE MATERIALIZED VIEW mv_nested_ci AS "
      "SELECT id, STRUCT(n AS n, STRUCT(COLLATE(c, 'und:ci') AS c, "
      "n AS m) AS inner_s) AS s FROM src_st;");
  Run("CREATE MATERIALIZED VIEW mv_arr_i64 AS "
      "SELECT id, [n] AS a FROM src_st;");
  Run("INSERT INTO src_st VALUES (1, 'a', NULL);");

  const StatusOr<Executor> st_ref =
      engine_->Prepare(*context_, "REFRESH MATERIALIZED VIEW mv_st_ci;");
  EXPECT_FALSE(st_ref.HasValue());
  EXPECT_EQ(st_ref.GetStatus().GetCode(), StatusCode::kConflicts);

  const StatusOr<Executor> arr_ref =
      engine_->Prepare(*context_, "REFRESH MATERIALIZED VIEW mv_arr_st_ci;");
  EXPECT_FALSE(arr_ref.HasValue());
  EXPECT_EQ(arr_ref.GetStatus().GetCode(), StatusCode::kConflicts);

  const StatusOr<Executor> nested_ref =
      engine_->Prepare(*context_, "REFRESH MATERIALIZED VIEW mv_nested_ci;");
  EXPECT_FALSE(nested_ref.HasValue());
  EXPECT_EQ(nested_ref.GetStatus().GetCode(), StatusCode::kConflicts);

  // Plain non-collated ARRAY<INT64> still succeeds on partial NULL / non-NULL.
  Run("INSERT INTO src_st VALUES (2, 'b', 42);");
  Run("REFRESH MATERIALIZED VIEW mv_arr_i64;");
  EXPECT_EQ(Run("SELECT a[OFFSET(0)] FROM mv_arr_i64 ORDER BY id;"),
            (std::vector<Row>{Row({Value()}), Row({Value(42)})}));
}

// Persistent views must reject session-local CREATE CONSTANT references (and
// VECTOR_SEARCH(TABLE temp_t, ...)), while TEMP views stay allowed and MVs
// referencing session-local constants record all_persistent = false.
TEST_F(MaterializedViewTest, PersistentViewRejectsSessionConstantAndReopens) {
  const ScopeExit cleanup([] { ClearSessionRegistries(); });
  Run("CREATE TABLE t_sc (id INT64, my_c INT64);");
  Run("INSERT INTO t_sc VALUES (1, 7);");
  Run("CREATE TABLE my_c (id INT64);");
  Run("INSERT INTO my_c VALUES (9);");
  Run("CREATE CONSTANT my_c = 42;");

  for (const std::string& bad_sql : {
           "CREATE VIEW v_c AS SELECT my_c AS x FROM t_sc;",
           "CREATE VIEW v_c_case AS SELECT MY_C AS x FROM t_sc;",
           "CREATE VIEW v_c_where AS SELECT id FROM t_sc WHERE id = my_c;",
           "CREATE VIEW v_c_cte AS WITH w AS (SELECT my_c AS x) SELECT x FROM "
           "w;",
           "CREATE VIEW v_c_sub AS SELECT id FROM t_sc "
           "WHERE EXISTS (SELECT 1 WHERE my_c = 42);",
           "CREATE VIEW v_c_safe AS SELECT SAFE.ABS(-my_c) AS x FROM t_sc;",
           "CREATE VIEW v_c_iv AS SELECT INTERVAL my_c DAY AS d FROM t_sc;",
           "CREATE VIEW v_c_lambda AS "
           "SELECT ARRAY_TRANSFORM([1, 2], y -> y + my_c) AS a FROM t_sc;",
       }) {
    SCOPED_TRACE(bad_sql);
    EXPECT_TRUE(Fails(bad_sql));
    EXPECT_NE(last_error_.find("session-local"), std::string::npos)
        << last_error_;
  }
  // Rejected CREATE VIEW must leave the catalog name free.
  Run("CREATE VIEW v_c AS SELECT 1 AS x FROM t_sc;");

  // Non-constant positions and shadowed lambda parameters remain valid.
  Run("CREATE VIEW v_alias AS SELECT 1 AS my_c FROM t_sc;");
  Run("CREATE VIEW v_qual AS SELECT t_sc.my_c FROM t_sc;");
  Run("CREATE VIEW v_tbl AS SELECT id FROM my_c;");
  Run("CREATE VIEW v_star AS SELECT my_c.* FROM my_c;");
  Run("CREATE VIEW v_except AS SELECT * EXCEPT (my_c) FROM t_sc;");
  Run("CREATE VIEW v_lambda AS "
      "SELECT ARRAY_TRANSFORM([1, 2], my_c -> my_c + 1) AS a FROM t_sc;");

  // Direct AST check: UDF DEFAULT referencing `my_c` is caught (including via
  // SAFE.<fn>), while a UDF parameter named `my_c` shadows the constant.
  Run("CREATE TEMP FUNCTION f_def(x INT64 DEFAULT my_c) AS (x);");
  Run("CREATE TEMP FUNCTION f_param(my_c INT64) AS (my_c + 1);");
  const auto find_const = [](const std::string& sql) {
    const auto parsed = GoogleSqlFrontend::Parse(sql);
    EXPECT_TRUE(parsed.ok) << parsed.error;
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    EXPECT_TRUE(ast.HasValue());
    return ast_visitor_detail::FirstSessionLocalConstantReference(*ast.Value());
  };
  EXPECT_EQ(find_const("SELECT f_def()"), std::optional<std::string>("my_c"));
  EXPECT_EQ(find_const("SELECT SAFE.f_def()"),
            std::optional<std::string>("my_c"));
  EXPECT_EQ(find_const("SELECT f_param(5)"), std::nullopt);
  EXPECT_EQ(find_const("SELECT f_param(my_c)"),
            std::optional<std::string>("my_c"));

  // TEMP views may capture session-local constants.
  Run("CREATE TEMP VIEW tv_c AS SELECT my_c AS x FROM t_sc;");
  EXPECT_EQ(Run("SELECT x FROM tv_c;"), (std::vector<Row>{Row({Value(42)})}));

  // VECTOR_SEARCH(TABLE temp_t, ...) is rejected in persistent views.
  Run("CREATE TEMP TABLE vs_tmp (id INT64, v VECTOR(2));");
  EXPECT_TRUE(
      Fails("CREATE VIEW v_vs AS SELECT * FROM "
            "VECTOR_SEARCH(TABLE vs_tmp, 'v', "
            "CAST('[1,0]' AS VECTOR(2)));"));
  EXPECT_NE(last_error_.find("session-local"), std::string::npos)
      << last_error_;

  // MVs referencing a session-local constant set all_persistent = false.
  Run("CREATE MATERIALIZED VIEW mv_c AS SELECT id, my_c AS x FROM t_sc;");
  Run("CREATE MATERIALIZED VIEW mv_ok AS SELECT id, t_sc.my_c AS x FROM t_sc;");
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_c").Value(),
            false);
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_ok").Value(),
            true);

  // Reopen in a fresh session (no session constants): surviving views still
  // read cleanly, `v_c` keeps its valid body, and `mv_c` remains untracked.
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  engine_.reset();
  context_.reset();
  database_.reset();
  ClearSessionRegistries();
  auto reopened = Database::Create(database_name_);
  ASSERT_TRUE(reopened.HasValue()) << reopened.GetStatus();
  database_ = std::move(reopened.Value());
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  engine_ = std::make_unique<SqlEngine>(*database_);

  EXPECT_EQ(Run("SELECT x FROM v_c;"), (std::vector<Row>{Row({Value(1)})}));
  EXPECT_EQ(Run("SELECT my_c FROM v_qual;"),
            (std::vector<Row>{Row({Value(7)})}));
  EXPECT_EQ(Run("SELECT id FROM v_tbl;"), (std::vector<Row>{Row({Value(9)})}));
  EXPECT_TRUE(Fails("SELECT * FROM tv_c;"));
  EXPECT_EQ(database_->IsMaterializedViewFresh(*context_, "mv_c").Value(),
            false);
}

// Parts that are NULL in some or all rows say nothing about their type, and
// must not hide a change in the ones that do.
TEST_F(MaterializedViewTest, RefreshIgnoresPartsThatAreNull) {
  Run("CREATE TABLE src (id INT64, ci BOOL, c STRING, n INT64);");
  Run("INSERT INTO src VALUES (1, true, 'a', 1);");
  Run("CREATE MATERIALIZED VIEW mv_st AS SELECT id, "
      "STRUCT(COLLATE(c, 'und:ci') AS c, n AS n) AS s FROM src;");
  Run("CREATE MATERIALIZED VIEW mv_deep AS SELECT id, "
      "STRUCT([COLLATE(c, 'und:ci')] AS a, STRUCT(n AS n) AS t) AS s "
      "FROM src;");
  Run("CREATE MATERIALIZED VIEW mv_arr AS SELECT id, "
      "[STRUCT(COLLATE(c, 'und:ci') AS c, n AS n)] AS s FROM src;");
  Run("CREATE MATERIALIZED VIEW mv_if AS SELECT id, "
      "IF(ci, STRUCT(COLLATE(c, 'und:ci') AS c, n AS n), "
      "STRUCT(c AS c, n AS n)) AS s FROM src;");
  Run("CREATE MATERIALIZED VIEW mv_plain AS SELECT id, [c] AS a FROM src;");
  const std::vector<std::string> views = {"mv_st", "mv_deep", "mv_arr", "mv_if",
                                          "mv_plain"};

  for (const char* change : {"UPDATE src SET n = NULL WHERE TRUE;",
                             "UPDATE src SET c = NULL, n = 5 WHERE TRUE;",
                             "INSERT INTO src VALUES (3, true, 'x', 7);",
                             "DELETE FROM src WHERE id = 3;",
                             "UPDATE src SET c = 'b', n = NULL WHERE TRUE;"}) {
    SCOPED_TRACE(change);
    Run(change);
    for (const std::string& view : views) {
      SCOPED_TRACE(view);
      Run("REFRESH MATERIALIZED VIEW " + view + ";");
    }
  }

  // The declared collation survived the NULLs.
  EXPECT_EQ(Run("SELECT s.c = 'B', s.n IS NULL FROM mv_st;"),
            (std::vector<Row>{Row({Value(1), Value(1)})}));
  EXPECT_EQ(Run("SELECT s.a[OFFSET(0)] = 'B', s.t.n IS NULL FROM mv_deep;"),
            (std::vector<Row>{Row({Value(1), Value(1)})}));
  EXPECT_EQ(Run("SELECT s[OFFSET(0)].c = 'B' FROM mv_arr;"),
            (std::vector<Row>{Row({Value(1)})}));

  // Drifted or mixed collations stay an error with the sibling still NULL.
  Run("INSERT INTO src VALUES (2, false, 'c', NULL);");
  EXPECT_TRUE(Fails("REFRESH MATERIALIZED VIEW mv_if;"));
  Run("DELETE FROM src WHERE id = 1;");
  EXPECT_TRUE(Fails("REFRESH MATERIALIZED VIEW mv_if;"));
  EXPECT_NE(last_error_.find("column type changed"), std::string::npos);

  // So does a type.
  Run("DROP TABLE src;");
  Run("CREATE TABLE src (id INT64, ci BOOL, c STRING, n STRING);");
  Run("INSERT INTO src VALUES (1, true, NULL, 'x');");
  EXPECT_TRUE(Fails("REFRESH MATERIALIZED VIEW mv_st;"));
  EXPECT_NE(last_error_.find("column type changed"), std::string::npos);
}

TEST_F(MaterializedViewTest, RefreshSeesRenamedStructFieldsWithoutRows) {
  Run("CREATE TABLE src (id INT64, s STRUCT<a INT64>);");
  Run("CREATE MATERIALIZED VIEW mv AS SELECT id, s FROM src;");
  Run("REFRESH MATERIALIZED VIEW mv;");
  Run("DROP TABLE src;");
  Run("CREATE TABLE src (id INT64, s STRUCT<b INT64>);");

  EXPECT_TRUE(Fails("REFRESH MATERIALIZED VIEW mv;"));

  EXPECT_NE(last_error_.find("column type changed"), std::string::npos);
}

// Every way to write a row into a column without declared parts stores the
// same untagged text, so ORDER BY and ANALYZE see one collation.
TEST_F(MaterializedViewTest, UndeclaredContainerColumnsStoreOneCollation) {
  Run("CREATE TABLE st AS SELECT 1 AS id, "
      "STRUCT(COLLATE('a', 'und:ci') AS c, CAST(NULL AS INT64) AS n) AS s;");
  Run("INSERT INTO st VALUES (2, STRUCT('A', 1));");
  Run("INSERT INTO st VALUES (3, STRUCT(COLLATE('b', 'und:ci'), 2));");
  Run("INSERT INTO st SELECT 4, STRUCT(COLLATE('B', 'und:ci') AS c, 3 AS n);");
  Run("UPDATE st SET s = STRUCT(COLLATE('C', 'und:ci') AS c, 4 AS n) "
      "WHERE id = 2;");
  Run("MERGE INTO st USING (SELECT 1 AS k UNION ALL SELECT 5) src "
      "ON st.id = src.k "
      "WHEN MATCHED THEN UPDATE SET "
      "s = STRUCT(COLLATE('a', 'und:ci') AS c, 5 AS n) "
      "WHEN NOT MATCHED THEN INSERT (id, s) VALUES "
      "(src.k, STRUCT(COLLATE('D', 'und:ci') AS c, 6 AS n));");
  Run("CREATE TABLE arr AS SELECT 1 AS id, ARRAY<STRING>[] AS a;");
  Run("INSERT INTO arr VALUES (2, ['b']), (3, [COLLATE('B', 'und:ci')]);");
  Run("UPDATE arr SET a = [COLLATE('a', 'und:ci')] WHERE id = 2;");

  const std::vector<Row> structs = Run("SELECT id FROM st ORDER BY s;");
  const std::vector<Row> folded = Run("SELECT id FROM st WHERE s.c = 'c';");
  const std::vector<Row> arrays = Run("SELECT id FROM arr ORDER BY a;");

  EXPECT_EQ(structs,
            (std::vector<Row>{Row({Value(4)}), Row({Value(2)}), Row({Value(5)}),
                              Row({Value(1)}), Row({Value(3)})}));
  EXPECT_TRUE(folded.empty());
  EXPECT_EQ(arrays, (std::vector<Row>{Row({Value(1)}), Row({Value(3)}),
                                      Row({Value(2)})}));
  EXPECT_EQ(Run("ANALYZE st;").size(), 1U);
  EXPECT_EQ(Run("ANALYZE arr;").size(), 1U);
}

// GREATEST/LEAST/MIN/MAX either agree with `<` or refuse, as ORDER BY does.
TEST_F(MaterializedViewTest, ContainerExtremesNeverContradictLessThan) {
  const std::string a = "STRUCT(COLLATE('a', 'und:ci') AS c, 1 AS n)";
  const std::string plain = "STRUCT('A' AS c, 2 AS n)";
  const std::string folded = "STRUCT(COLLATE('A', 'und:ci') AS c, 2 AS n)";
  const auto rows = [&](const std::string& b) {
    return "(SELECT " + a + " AS s UNION ALL SELECT " + b + ")";
  };

  EXPECT_EQ(Run("SELECT " + a + " < " + plain + ", " + a + " < " + folded +
                ", GREATEST(" + a + ", " + folded + ").n, LEAST(" + a + ", " +
                folded + ").n;"),
            (std::vector<Row>{Row({Value(1), Value(1), Value(2), Value(1)})}));
  EXPECT_EQ(Run("SELECT MIN(s).n, MAX(s).n FROM " + rows(folded) + ";"),
            (std::vector<Row>{Row({Value(1), Value(2)})}));
  for (const std::string& sql :
       {"SELECT GREATEST(" + a + ", " + plain + ");",
        "SELECT LEAST(" + plain + ", " + a + ");",
        "SELECT MIN(s) FROM " + rows(plain) + ";",
        "SELECT MAX(s) FROM " + rows(plain) + ";",
        "SELECT MAX(s) OVER () FROM " + rows(plain) + ";",
        "SELECT s FROM " + rows(plain) + " ORDER BY s;"}) {
    EXPECT_TRUE(Fails(sql)) << sql;
  }
}

}  // namespace tinylamb
