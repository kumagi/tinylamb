/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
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

}  // namespace tinylamb
