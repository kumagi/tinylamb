/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "executor/foreign_key.hpp"

#include <gtest/gtest.h>

#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/check_constraint_codec.hpp"
#include "executor/executor_base.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "type/column.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {
// Executes one statement and returns the materialized rows.  A prepare or
// execution failure surfaces as a runtime_error carrying the diagnostic.
std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  StatusOr<Executor> prepared = engine->Prepare(*ctx, sql);
  if (!prepared.HasValue()) {
    // Prepare-time DDL failures carry the diagnostic in the Status;
    // LastError is only populated on some paths.
    const std::string& last = engine->LastError();
    throw std::runtime_error(last.empty() ? prepared.GetStatus().GetMessage()
                                          : last);
  }
  std::vector<Row> rows;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(row);
    row = Row();
  }
  const Status st = prepared.Value()->GetStatus();
  if (st != Status::kSuccess) {
    throw std::runtime_error(st.GetMessage());
  }
  return rows;
}

std::string ExpectThrow(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  try {
    RunSql(engine, ctx, sql);
  } catch (const std::runtime_error& e) {
    return e.what();
  }
  return "";
}

void ExpectOk(SqlEngine* engine, TransactionContext* ctx,
              const std::string& sql) {
  EXPECT_EQ(ExpectThrow(engine, ctx, sql), "") << sql;
}

void ExpectViolation(SqlEngine* engine, TransactionContext* ctx,
                     const std::string& sql) {
  const std::string error = ExpectThrow(engine, ctx, sql);
  EXPECT_NE(error.find("foreign key"), std::string::npos)
      << sql << " :: " << error;
}
}  // namespace

class ForeignKeyTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    // Test binaries can run in parallel in the same directory, and a prior
    // crash can leave database files behind. Give each fixture instance a
    // unique database name so neither case can reuse another's files.
    const ::testing::TestInfo* info =
        ::testing::UnitTest::GetInstance()->current_test_info();
    db_name_ = std::string("sql_foreign_key_test_") +
               (info != nullptr ? info->name() : "unknown") + "_" +
               RandomString(8);
    database_ = Database::Create(db_name_).MoveValue();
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
  void MakeParentChild() {
    ExpectOk(engine_.get(), context_.get(),
             "CREATE TABLE fk_parent (id INT64)");
    ExpectOk(engine_.get(), context_.get(),
             "CREATE TABLE fk_child (id INT64, pid INT64, FOREIGN KEY (pid) "
             "REFERENCES fk_parent(id))");
    ExpectOk(engine_.get(), context_.get(),
             "INSERT INTO fk_parent VALUES (1), (2)");
  }
  std::string db_name_;
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(ForeignKeyTest, TableLevelDefinitionStoredCanonically) {
  ASSERT_NO_THROW(MakeParentChild());
  StatusOr<std::shared_ptr<Table>> child = context_->GetTable("fk_child");
  ASSERT_TRUE(child.HasValue());
  const auto& fks = child.Value()->EnforcedForeignKeys();
  ASSERT_EQ(fks.size(), 1U);
  EXPECT_EQ(fks[0].child_columns, (std::vector<std::string>{"pid"}));
  EXPECT_EQ(fks[0].parent_table, "fk_parent");
  EXPECT_EQ(fks[0].parent_columns, (std::vector<std::string>{"id"}));
  EXPECT_TRUE(fks[0].enforced);
}

TEST_F(ForeignKeyTest, ColumnLevelReferencesAccepted) {
  ExpectOk(engine_.get(), context_.get(), "CREATE TABLE fk_p2 (id INT64)");
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_c2 (id INT64, pid INT64 REFERENCES fk_p2(id))");
  ExpectOk(engine_.get(), context_.get(), "INSERT INTO fk_p2 VALUES (1)");
  ExpectOk(engine_.get(), context_.get(), "INSERT INTO fk_c2 VALUES (1, 1)");
  ExpectViolation(engine_.get(), context_.get(),
                  "INSERT INTO fk_c2 VALUES (2, 9)");
}

TEST_F(ForeignKeyTest, InsertValidAndNullPass) {
  ASSERT_NO_THROW(MakeParentChild());
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_child VALUES (10, 1), (11, NULL)");
  const std::vector<Row> rows = RunSql(engine_.get(), context_.get(),
                                       "SELECT id FROM fk_child ORDER BY id");
  ASSERT_EQ(rows.size(), 2U);
}

TEST_F(ForeignKeyTest, InsertViolationRejected) {
  ASSERT_NO_THROW(MakeParentChild());
  ExpectViolation(engine_.get(), context_.get(),
                  "INSERT INTO fk_child VALUES (10, 9)");
}

TEST_F(ForeignKeyTest, UpdateChildKeyEnforced) {
  ASSERT_NO_THROW(MakeParentChild());
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_child VALUES (10, 1)");
  ExpectOk(engine_.get(), context_.get(),
           "UPDATE fk_child SET pid = 2 WHERE id = 10");
  ExpectViolation(engine_.get(), context_.get(),
                  "UPDATE fk_child SET pid = 9 WHERE id = 10");
}

TEST_F(ForeignKeyTest, DeleteReferencedParentRejected) {
  ASSERT_NO_THROW(MakeParentChild());
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_child VALUES (10, 1)");
  ExpectViolation(engine_.get(), context_.get(),
                  "DELETE FROM fk_parent WHERE id = 1");
  ExpectOk(engine_.get(), context_.get(), "DELETE FROM fk_parent WHERE id = 2");
}

TEST_F(ForeignKeyTest, DeleteKeepsReferencesToSurvivingDuplicateParentKeys) {
  // The referenced column need not be unique: deleting one of several
  // parent rows that share a key leaves the key supplied by a surviving
  // row, so the child reference must not reject. The NO ACTION check used
  // to emit every pending row's key without subtracting the keys that
  // remain in the parent (the UPDATE side already applies the equivalent
  // supplied_keys correction).
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_repeat_parent (a INT64, tag INT64)");
  ExpectOk(
      engine_.get(), context_.get(),
      "CREATE TABLE fk_repeat_child (a INT64 REFERENCES fk_repeat_parent(a))");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_repeat_parent VALUES (1, 10), (1, 20), (1, 30)");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_repeat_child VALUES (1)");
  // Two of the three a=1 rows go away; (1, 30) keeps the key alive.
  ExpectOk(engine_.get(), context_.get(),
           "DELETE FROM fk_repeat_parent WHERE tag < 30");
  // Vacating the last row that supplies a=1 still rejects.
  ExpectViolation(engine_.get(), context_.get(),
                  "DELETE FROM fk_repeat_parent WHERE tag = 30");
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), "SELECT a FROM fk_repeat_parent"),
      (std::vector<Row>{Row({Value(1)})}));
}

TEST_F(ForeignKeyTest, UpdateReferencedParentKeyRejected) {
  ASSERT_NO_THROW(MakeParentChild());
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_child VALUES (10, 1)");
  ExpectViolation(engine_.get(), context_.get(),
                  "UPDATE fk_parent SET id = 7 WHERE id = 1");
  ExpectOk(engine_.get(), context_.get(),
           "UPDATE fk_parent SET id = 8 WHERE id = 2");
}

TEST_F(ForeignKeyTest, UpdateKeySwapKeepsReferencedKeysAlive) {
  // A key the statement itself re-supplies is not vacated: swapping the
  // referenced values between two parent rows (1->2, 2->1) leaves both
  // present at statement end, so the child row referencing 1 must not
  // reject the statement. The check used to emit every old key of a changed
  // row as a referenced candidate without subtracting the new keys.
  ASSERT_NO_THROW(MakeParentChild());
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_child VALUES (10, 1)");
  ExpectOk(engine_.get(), context_.get(),
           "UPDATE fk_parent SET id = CASE id WHEN 1 THEN 2 ELSE 1 END");
  const std::vector<Row> rows =
      RunSql(engine_.get(), context_.get(), "SELECT id FROM fk_parent");
  ASSERT_EQ(rows.size(), 2U);

  // Vacating a key the statement does not re-supply still rejects.
  ExpectViolation(engine_.get(), context_.get(),
                  "UPDATE fk_parent SET id = 9 WHERE id = 1");
}

TEST_F(ForeignKeyTest, UpdateKeepsReferencesToUntouchedDuplicateParentKeys) {
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_repeat_parent (a INT64, tag INT64)");
  ExpectOk(
      engine_.get(), context_.get(),
      "CREATE TABLE fk_repeat_child (a INT64 REFERENCES fk_repeat_parent(a))");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_repeat_parent VALUES (1, 10), (1, 20), (1, 30)");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_repeat_child VALUES (1)");
  ExpectOk(engine_.get(), context_.get(),
           "UPDATE fk_repeat_parent SET a = 99 WHERE tag < 30");
  ExpectViolation(engine_.get(), context_.get(),
                  "UPDATE fk_repeat_parent SET a = 99 WHERE tag = 30");
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(),
             "SELECT a FROM fk_repeat_parent ORDER BY tag"),
      (std::vector<Row>{Row({Value(99)}), Row({Value(99)}), Row({Value(1)})}));
}

TEST_F(ForeignKeyTest, UpdateSelfReferenceCanSupplyNewParentKey) {
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE self_rekey (id INT64, parent INT64, "
           "FOREIGN KEY (parent) REFERENCES self_rekey(id))");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO self_rekey VALUES (1, NULL)");
  ExpectOk(engine_.get(), context_.get(),
           "UPDATE self_rekey SET id = 5, parent = 5 WHERE id = 1");
  ExpectViolation(engine_.get(), context_.get(),
                  "UPDATE self_rekey SET id = 6, parent = 5 WHERE id = 5");
}

TEST_F(ForeignKeyTest, UpdateSelfReferenceUsesPostImages) {
  // Self-referencing NO ACTION: the probe skips the statement's own
  // pre-images, and a rewritten row violates only when its POST-image still
  // references a vacated key.
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_emp (id INT64, mgr INT64, FOREIGN KEY (mgr) "
           "REFERENCES fk_emp(id))");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_emp VALUES (1, NULL), (2, 1)");
  // Re-key a row while dropping its reference: the pre-image reference to
  // the vacated key must not reject.
  ExpectOk(engine_.get(), context_.get(),
           "UPDATE fk_emp SET id = 29, mgr = NULL WHERE id = 2");
  // Re-key both rows of a self-edge in one statement; the row that keeps
  // referencing the vacated key 1 rejects through its post-image.
  ExpectOk(engine_.get(), context_.get(), "INSERT INTO fk_emp VALUES (2, 1)");
  ExpectViolation(engine_.get(), context_.get(),
                  "UPDATE fk_emp SET id = CASE id WHEN 1 THEN 39 ELSE 49 END "
                  "WHERE id IN (1, 2)");
}

TEST_F(ForeignKeyTest, DropReferencedTableBlocked) {
  ASSERT_NO_THROW(MakeParentChild());
  const std::string error =
      ExpectThrow(engine_.get(), context_.get(), "DROP TABLE fk_parent");
  EXPECT_NE(error.find("FOREIGN KEY"), std::string::npos) << error;
  ExpectOk(engine_.get(), context_.get(), "DROP TABLE fk_child");
  ExpectOk(engine_.get(), context_.get(), "DROP TABLE fk_parent");
}

TEST_F(ForeignKeyTest, MissingParentTableRejected) {
  const std::string error = ExpectThrow(
      engine_.get(), context_.get(),
      "CREATE TABLE fk_orphan (id INT64, pid INT64, FOREIGN KEY (pid) "
      "REFERENCES fk_missing(id))");
  EXPECT_NE(error.find("fk_missing"), std::string::npos) << error;
}

TEST_F(ForeignKeyTest, MissingParentColumnRejected) {
  ExpectOk(engine_.get(), context_.get(), "CREATE TABLE fk_p3 (id INT64)");
  const std::string error =
      ExpectThrow(engine_.get(), context_.get(),
                  "CREATE TABLE fk_c3 (id INT64, pid INT64, FOREIGN KEY (pid) "
                  "REFERENCES fk_p3(nope))");
  EXPECT_NE(error.find("nope"), std::string::npos) << error;
}

TEST_F(ForeignKeyTest, TypeMismatchRejected) {
  ExpectOk(engine_.get(), context_.get(), "CREATE TABLE fk_p4 (id VARCHAR(8))");
  const std::string error =
      ExpectThrow(engine_.get(), context_.get(),
                  "CREATE TABLE fk_c4 (id INT64, pid INT64, FOREIGN KEY (pid) "
                  "REFERENCES fk_p4(id))");
  EXPECT_NE(error.find("type mismatch"), std::string::npos) << error;
}

TEST_F(ForeignKeyTest, UnsupportedActionsRejected) {
  ExpectOk(engine_.get(), context_.get(), "CREATE TABLE fk_p5 (id INT64)");
  EXPECT_NE(ExpectThrow(engine_.get(), context_.get(),
                        "CREATE TABLE fk_c5 (id INT64, pid INT64, FOREIGN KEY "
                        "(pid) REFERENCES fk_p5(id) ON DELETE CASCADE)")
                .find("NO ACTION"),
            std::string::npos);
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_p6 (x INT64, y INT64)");
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_c6 (a INT64, b INT64, FOREIGN KEY "
           "(a, b) REFERENCES fk_p6(x, y))");
  EXPECT_FALSE(ExpectThrow(engine_.get(), context_.get(),
                           "CREATE TABLE fk_c6_bad (a INT64, b INT64, "
                           "FOREIGN KEY (a, b) REFERENCES fk_p6(x))")
                   .empty());
}

TEST_F(ForeignKeyTest, SelfReferenceEnforced) {
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_emp (id INT64, mgr INT64, FOREIGN KEY (mgr) "
           "REFERENCES fk_emp(id))");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_emp VALUES (1, NULL), (2, 1)");
  ExpectViolation(engine_.get(), context_.get(),
                  "INSERT INTO fk_emp VALUES (3, 9)");
  ExpectViolation(engine_.get(), context_.get(),
                  "DELETE FROM fk_emp WHERE id = 1");
}

TEST_F(ForeignKeyTest, ConstraintSurvivesCatalogRoundTrip) {
  ASSERT_NO_THROW(MakeParentChild());
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_child VALUES (10, 1)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  engine_.reset();
  context_.reset();
  database_.reset();
  database_ = Database::Create(db_name_).MoveValue();
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  engine_ = std::make_unique<SqlEngine>(*database_);
  // The reloaded schema still carries the edge: violations keep failing.
  ExpectViolation(engine_.get(), context_.get(),
                  "INSERT INTO fk_child VALUES (11, 9)");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_child VALUES (11, 2)");
}

TEST_F(ForeignKeyTest,
       CombinesForeignKeyWithDefaultAndRejectsPrimaryKeyOnSameColumn) {
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_base (id BIGINT PRIMARY KEY)");
  // DEFAULT lives in its own Column attribute, so DEFAULT + FOREIGN KEY works
  // and enforces referential integrity on both defaulted and explicit values.
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_def (id BIGINT PRIMARY KEY, "
           "pid BIGINT DEFAULT 1 REFERENCES fk_base(id))");
  // Parent key 1 does not exist yet: omitted pid substitutes 1 and is rejected.
  ExpectViolation(engine_.get(), context_.get(),
                  "INSERT INTO fk_def (id) VALUES (10)");
  ExpectOk(engine_.get(), context_.get(), "INSERT INTO fk_base VALUES (1)");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_def (id) VALUES (10)");
  ExpectViolation(engine_.get(), context_.get(),
                  "INSERT INTO fk_def VALUES (11, 999)");

  // Table-level TLFKDEF1 storage lets PRIMARY KEY and FOREIGN KEY coexist on
  // the same column and enforces both constraints.
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_pk_and_fk ("
           "pid BIGINT PRIMARY KEY REFERENCES fk_base(id))");
  ExpectViolation(engine_.get(), context_.get(),
                  "INSERT INTO fk_pk_and_fk VALUES (999)");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_pk_and_fk VALUES (1)");
  EXPECT_FALSE(ExpectThrow(engine_.get(), context_.get(),
                           "INSERT INTO fk_pk_and_fk VALUES (1)")
                   .empty());
}

TEST_F(ForeignKeyTest, CompositeForeignKeyMatchSimpleAndNotEnforcedOrphan) {
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE cfk_p (a INT64, b INT64, PRIMARY KEY (a, b))");
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE cfk_c (id INT64, ca INT64, cb INT64, "
           "FOREIGN KEY (ca, cb) REFERENCES cfk_p (a, b))");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO cfk_p VALUES (1, 10), (1, 20), (2, 10)");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO cfk_c VALUES (1, 1, 10), (2, 1, NULL), (3, NULL, 99)");
  ExpectViolation(engine_.get(), context_.get(),
                  "INSERT INTO cfk_c VALUES (4, 2, 20)");
  ExpectViolation(engine_.get(), context_.get(),
                  "UPDATE cfk_c SET cb = 30 WHERE id = 1");
  ExpectViolation(engine_.get(), context_.get(),
                  "DELETE FROM cfk_p WHERE a = 1 AND b = 10");
  ExpectOk(engine_.get(), context_.get(),
           "DELETE FROM cfk_p WHERE a = 1 AND b = 20");
  ExpectViolation(engine_.get(), context_.get(),
                  "UPDATE cfk_p SET b = 99 WHERE a = 1 AND b = 10");

  // NOT ENFORCED FK allows orphan rows and MUST NOT trigger join elimination.
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE ne_dim (id INT64 PRIMARY KEY)");
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE ne_fact (id INT64, d_id INT64 NOT NULL, "
           "CONSTRAINT fk_ne FOREIGN KEY (d_id) REFERENCES ne_dim (id) "
           "NOT ENFORCED)");
  ExpectOk(engine_.get(), context_.get(), "INSERT INTO ne_dim VALUES (1)");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO ne_fact VALUES (10, 1), (20, 999999)");

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl,
                        context_->GetTable("ne_fact"));
  EXPECT_TRUE(fact_tbl->EnforcedForeignKeys().empty());
  ASSERT_EQ(fact_tbl->AllForeignKeysForEstimation().size(), 1U);
  EXPECT_FALSE(fact_tbl->AllForeignKeysForEstimation()[0].enforced);

  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, qr,
      engine_->Execute(*context_,
                       "SELECT f.id FROM ne_fact f JOIN ne_dim d "
                       "ON f.d_id = d.id ORDER BY f.id"));
  const std::vector<Row> rows = qr.Collect();
  ASSERT_EQ(qr.GetStatus(), Status::kSuccess);
  EXPECT_EQ(rows, (std::vector<Row>{Row({Value(int64_t{10})})}));

  // DROP TABLE on parent referenced only by NOT ENFORCED FK succeeds and drops
  // the dangling edge.
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  engine_.reset();
  context_.reset();
  database_.reset();
  database_ = Database::Create(db_name_).MoveValue();
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  engine_ = std::make_unique<SqlEngine>(*database_);

  ExpectViolation(engine_.get(), context_.get(),
                  "INSERT INTO cfk_c VALUES (5, 2, 20)");
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_reopened,
                        context_->GetTable("ne_fact"));
  EXPECT_TRUE(fact_reopened->EnforcedForeignKeys().empty());
  ASSERT_EQ(fact_reopened->AllForeignKeysForEstimation().size(), 1U);
  EXPECT_FALSE(fact_reopened->AllForeignKeysForEstimation()[0].enforced);

  ExpectOk(engine_.get(), context_.get(), "DROP TABLE ne_dim");
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_after,
                        context_->GetTable("ne_fact"));
  EXPECT_TRUE(fact_after->AllForeignKeysForEstimation().empty());

  // Child/parent FK columns must agree on signedness and collation.
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_meta_p (u UINT64, s STRING COLLATE 'und:ci')");
  const std::string sign_err =
      ExpectThrow(engine_.get(), context_.get(),
                  "CREATE TABLE fk_meta_bad_sign (u INT64, "
                  "FOREIGN KEY (u) REFERENCES fk_meta_p (u))");
  EXPECT_NE(sign_err.find("signedness"), std::string::npos) << sign_err;
  const std::string coll_err =
      ExpectThrow(engine_.get(), context_.get(),
                  "CREATE TABLE fk_meta_bad_coll (s STRING, "
                  "FOREIGN KEY (s) REFERENCES fk_meta_p (s))");
  EXPECT_NE(coll_err.find("collation"), std::string::npos) << coll_err;
}

TEST_F(ForeignKeyTest, CombinesForeignKeyWithNotNullOnSameColumn) {
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_base (id BIGINT PRIMARY KEY)");
  ExpectOk(engine_.get(), context_.get(), "INSERT INTO fk_base VALUES (10)");
  // NOT NULL lives in its own Column attribute independent of the FK
  // constraint slot, so both column-level and table-level FK declarations
  // enforce both NOT NULL and referential integrity simultaneously.
  ExpectOk(
      engine_.get(), context_.get(),
      "CREATE TABLE fk_nn_col (pid BIGINT NOT NULL REFERENCES fk_base(id))");
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_nn_tbl (pid BIGINT NOT NULL, "
           "FOREIGN KEY (pid) REFERENCES fk_base(id))");
  for (const char* tbl : {"fk_nn_col", "fk_nn_tbl"}) {
    ExpectOk(engine_.get(), context_.get(),
             std::string("INSERT INTO ") + tbl + " VALUES (10)");
    EXPECT_FALSE(
        ExpectThrow(engine_.get(), context_.get(),
                    std::string("INSERT INTO ") + tbl + " VALUES (NULL)")
            .empty());
    EXPECT_FALSE(
        ExpectThrow(engine_.get(), context_.get(),
                    std::string("INSERT INTO ") + tbl + " VALUES (999)")
            .empty());
  }
}

TEST_F(ForeignKeyTest,
       SpillsLargeParentKeysSelfReferenceAndDeletesViaExternalSorter) {
  struct KnobGuard {
    KnobGuard() {
      ForeignKeyCounts::SetBudgetBytesForTest(512);
      ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    }
    KnobGuard(const KnobGuard&) = delete;
    KnobGuard& operator=(const KnobGuard&) = delete;
    KnobGuard(KnobGuard&&) = delete;
    KnobGuard& operator=(KnobGuard&&) = delete;
    ~KnobGuard() {
      ForeignKeyCounts::SetBudgetBytesForTest(0);
      ProcessMemoryBudget::Global().ResetTestKnobs();
    }
  } guard;

  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_big_parent (id INT64, pad VARCHAR(128))");
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_big_child (id INT64, pid INT64, "
           "FOREIGN KEY (pid) REFERENCES fk_big_parent(id))");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_big_parent "
           "SELECT value, REPEAT('p', 64) FROM GENERATE_SERIES(1, 150)");

  // Valid child insert (including NULL) and out-of-range violation under spill.
  ExpectOk(
      engine_.get(), context_.get(),
      "INSERT INTO fk_big_child "
      "SELECT value, CASE WHEN MOD(value, 10) = 0 THEN NULL ELSE value END "
      "FROM GENERATE_SERIES(1, 80)");
  ExpectViolation(engine_.get(), context_.get(),
                  "INSERT INTO fk_big_child VALUES (999, 9999)");

  // Update child key to another valid spilled parent key, then reject invalid.
  ExpectOk(engine_.get(), context_.get(),
           "UPDATE fk_big_child SET pid = 140 WHERE id = 10");
  ExpectViolation(engine_.get(), context_.get(),
                  "UPDATE fk_big_child SET pid = 9999 WHERE id = 11");

  // Batch delete unreferenced parents (> 80 except 140) succeeds via OOC merge.
  ExpectOk(engine_.get(), context_.get(),
           "DELETE FROM fk_big_parent WHERE id > 80 AND id != 140");
  // Batch delete overlapping referenced parent 140 rejects.
  ExpectViolation(engine_.get(), context_.get(),
                  "DELETE FROM fk_big_parent WHERE id >= 135");

  // Self-reference bulk insert & statement-end delete removing parent+children.
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_self_ooc (id INT64, mgr INT64, "
           "FOREIGN KEY (mgr) REFERENCES fk_self_ooc(id))");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_self_ooc "
           "SELECT value, CASE WHEN value = 1 THEN NULL ELSE value - 1 END "
           "FROM GENERATE_SERIES(1, 40)");
  ExpectViolation(engine_.get(), context_.get(),
                  "DELETE FROM fk_self_ooc WHERE id <= 10");
  ExpectOk(engine_.get(), context_.get(),
           "DELETE FROM fk_self_ooc WHERE id >= 1");
}

TEST_F(ForeignKeyTest,
       DirectForeignKeyCountsDeltaRebuildAndSpillIoErrorPropagation) {
  struct KnobGuard {
    KnobGuard() { ForeignKeyCounts::SetBudgetBytesForTest(256); }
    KnobGuard(const KnobGuard&) = delete;
    KnobGuard& operator=(const KnobGuard&) = delete;
    KnobGuard(KnobGuard&&) = delete;
    KnobGuard& operator=(KnobGuard&&) = delete;
    ~KnobGuard() {
      ForeignKeyCounts::SetBudgetBytesForTest(0);
      ProcessMemoryBudget::Global().ResetTestKnobs();
    }
  } guard;

  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_dir_parent (id INT64)");
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE fk_dir_child (id INT64, pid INT64)");
  ExpectOk(
      engine_.get(), context_.get(),
      "INSERT INTO fk_dir_parent SELECT value FROM GENERATE_SERIES(1, 80)");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO fk_dir_child SELECT value, value FROM "
           "GENERATE_SERIES(1, 20)");

  auto parent_tbl = context_->GetTable("fk_dir_parent");
  ASSERT_EQ(parent_tbl.GetStatus(), Status::kSuccess);
  auto child_tbl = context_->GetTable("fk_dir_child");
  ASSERT_EQ(child_tbl.GetStatus(), Status::kSuccess);

  StatusOr<ForeignKeyCounts> built =
      BuildForeignKeyCounts(*parent_tbl.Value(), context_->txn_, 0);
  ASSERT_EQ(built.GetStatus(), Status::kSuccess);
  ForeignKeyCounts counts = built.MoveValue();
  EXPECT_TRUE(counts.Spilled());

  // Existing keys and missing keys under spilled 16 KiB segment lookup.
  EXPECT_EQ(counts.Contains(Value(int64_t{1})).Value(), true);
  EXPECT_EQ(counts.Contains(Value(int64_t{80})).Value(), true);
  EXPECT_EQ(counts.Contains(Value(int64_t{81})).Value(), false);
  EXPECT_EQ(IsForeignKeyViolation(counts, Value()).Value(), false);

  // Decrement key 50 -> 0, increment 1000..1120 -> forces RebuildWithDeltas.
  ASSERT_EQ(counts.DecrementKey(Value(int64_t{50})), Status::kSuccess);
  EXPECT_EQ(counts.Contains(Value(int64_t{50})).Value(), false);
  for (int64_t k = 1000; k < 1120; ++k) {
    ASSERT_EQ(counts.IncrementKey(Value(k)), Status::kSuccess);
  }
  EXPECT_EQ(counts.Contains(Value(int64_t{50})).Value(), false);
  EXPECT_EQ(counts.Contains(Value(int64_t{1119})).Value(), true);
  EXPECT_EQ(counts.Contains(Value(int64_t{49})).Value(), true);

  // Injected spill read I/O failure propagates as Status instead of silent
  // bool. Clear the decoded leaf cache warmed by the lookups above so the
  // next lookup must issue a real SpillStore::Read.
  counts.ClearSpillBlockCachesForTest();
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(1);
  auto read_fail = counts.Contains(Value(int64_t{10}));
  EXPECT_NE(read_fail.GetStatus(), Status::kSuccess);
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);

  // Direct FindReferencedParentKey respects ignore positions under AlwaysSpill.
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  SpillableRowPositionList child_positions;
  auto it = child_tbl.Value()->BeginFullScan(context_->txn_);
  for (; it.IsValid(); ++it) {
    ASSERT_EQ(child_positions.PushBack(it.Position()), Status::kSuccess);
  }
  ASSERT_EQ(it.GetStatus(), Status::kSuccess);
  EXPECT_TRUE(child_positions.Spilled());

  auto unignored = FindReferencedParentKey(
      *child_tbl.Value(), context_->txn_, 1,
      [&](const std::function<Status(const Value&)>& emit) -> Status {
        return emit(Value(int64_t{15}));
      },
      [&](const std::function<Status(const RowPosition&)>&) -> Status {
        return Status::kSuccess;
      });
  ASSERT_EQ(unignored.GetStatus(), Status::kSuccess);
  EXPECT_TRUE(unignored.Value().has_value());

  auto ignored_all = FindReferencedParentKey(
      *child_tbl.Value(), context_->txn_, 1,
      [&](const std::function<Status(const Value&)>& emit) -> Status {
        return emit(Value(int64_t{15}));
      },
      [&](const std::function<Status(const RowPosition&)>& emit) -> Status {
        return child_positions.ForEach(emit);
      });
  ASSERT_EQ(ignored_all.GetStatus(), Status::kSuccess);
  EXPECT_FALSE(ignored_all.Value().has_value());
}

TEST_F(ForeignKeyTest, CheckConstraintsEndToEndDdlDmlAndCorruptFailClosed) {
  auto expect_check_fail = [&](const std::string& sql) {
    const std::string err = ExpectThrow(engine_.get(), context_.get(), sql);
    EXPECT_NE(err.find("CHECK constraint"), std::string::npos)
        << sql << " :: " << err;
  };

  ExpectOk(engine_.get(), context_.get(),
           "CREATE TABLE ck_t ("
           "id INT64 PRIMARY KEY, "
           "v INT64, "
           "tag STRING, "
           "CHECK (v > 0), "
           "CONSTRAINT ck_tag CHECK (tag IN ('a', 'b') OR "
           "CASE WHEN v = 42 THEN TRUE ELSE FALSE END), "
           "CONSTRAINT ck_abs CHECK (ABS(v) <= CAST(100 AS INT64)), "
           "CONSTRAINT ck_ne CHECK (v > 1000) NOT ENFORCED)");

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                        context_->GetTable("ck_t"));
  EXPECT_EQ(tbl->EnforcedCheckConstraints().size(), 3U);

  // TRUE and SQL UNKNOWN (NULL) pass; FALSE fails on INSERT.
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO ck_t VALUES (1, 10, 'a'), (2, NULL, NULL), "
           "(3, 42, 'z')");
  expect_check_fail("INSERT INTO ck_t VALUES (4, 0, 'a')");
  expect_check_fail("INSERT INTO ck_t VALUES (5, 10, 'z')");
  expect_check_fail("INSERT INTO ck_t VALUES (6, 101, 'a')");

  // UPDATE (including repeated cached-plan UPDATE) enforces CHECK.
  ExpectOk(engine_.get(), context_.get(),
           "UPDATE ck_t SET v = 20 WHERE id = 1");
  expect_check_fail("UPDATE ck_t SET v = -5 WHERE id = 1");
  ExpectOk(engine_.get(), context_.get(),
           "UPDATE ck_t SET v = NULL WHERE id = 1");

  // ON CONFLICT DO UPDATE enforces CHECK on the updated row.
  expect_check_fail(
      "INSERT INTO ck_t VALUES (2, 5, 'a') "
      "ON CONFLICT (id) DO UPDATE SET v = -1");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO ck_t VALUES (2, 5, 'a') "
           "ON CONFLICT (id) DO UPDATE SET v = 50");

  // MERGE enforces CHECK on both UPDATE and INSERT actions.
  expect_check_fail(
      "MERGE ck_t t USING (SELECT 2 AS id, -9 AS v) s ON t.id = s.id "
      "WHEN MATCHED THEN UPDATE SET v = s.v");
  expect_check_fail(
      "MERGE ck_t t USING (SELECT 99 AS id, 0 AS v) s ON t.id = s.id "
      "WHEN NOT MATCHED THEN INSERT (id, v, tag) VALUES (s.id, s.v, 'a')");

  // RENAME COLUMN preserves slot-encoded CHECK constraints; RENAME TABLE moves
  // them.
  ExpectOk(engine_.get(), context_.get(),
           "ALTER TABLE ck_t RENAME COLUMN v TO val");
  expect_check_fail("INSERT INTO ck_t VALUES (7, -2, 'a')");
  ExpectOk(engine_.get(), context_.get(), "ALTER TABLE ck_t RENAME TO ck_t2");
  expect_check_fail("INSERT INTO ck_t2 VALUES (7, -2, 'a')");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO ck_t2 VALUES (7, 7, 'b')");

  // TEMP TABLE CHECK is enforced in-session and never persisted.
  ExpectOk(engine_.get(), context_.get(),
           "CREATE TEMP TABLE ck_tmp (x INT64, CHECK (x > 0))");
  expect_check_fail("INSERT INTO ck_tmp VALUES (0)");
  ExpectOk(engine_.get(), context_.get(), "INSERT INTO ck_tmp VALUES (1)");

  // Subquery, volatile function, and unknown column are rejected at DDL time.
  EXPECT_FALSE(ExpectThrow(engine_.get(), context_.get(),
                           "CREATE TABLE ck_bad1 (x INT64, "
                           "CHECK (x IN (SELECT 1)))")
                   .empty());
  EXPECT_FALSE(ExpectThrow(engine_.get(), context_.get(),
                           "CREATE TABLE ck_bad2 (x INT64, CHECK (RAND() > 0))")
                   .empty());
  EXPECT_FALSE(ExpectThrow(engine_.get(), context_.get(),
                           "CREATE TABLE ck_bad3 (x INT64, CHECK (nope > 0))")
                   .empty());

  // Close/Open round-trip persistence.
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  engine_.reset();
  context_.reset();
  database_.reset();
  database_ = Database::Create(db_name_).MoveValue();
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  engine_ = std::make_unique<SqlEngine>(*database_);

  expect_check_fail("INSERT INTO ck_t2 VALUES (8, -3, 'a')");
  ExpectOk(engine_.get(), context_.get(),
           "INSERT INTO ck_t2 VALUES (8, 8, 'a')");

  // Corrupt expr_blob fails closed with kCorrupt.
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, reopened,
                        context_->GetTable("ck_t2"));
  EXPECT_EQ(DecodeCheckExpression("not-a-valid-blob", reopened->GetSchema())
                .GetStatus(),
            StatusCode::kCorrupt);
  ASSERT_FALSE(reopened->EnforcedCheckConstraints().empty());
  const std::string& valid_blob =
      reopened->EnforcedCheckConstraints()[0].expr_blob;
  EXPECT_EQ(DecodeCheckExpression(valid_blob + "x", reopened->GetSchema())
                .GetStatus(),
            StatusCode::kCorrupt);
  EXPECT_EQ(DecodeCheckExpression(
                std::string_view(valid_blob).substr(0, valid_blob.size() - 1),
                reopened->GetSchema())
                .GetStatus(),
            StatusCode::kCorrupt);
}

}  // namespace tinylamb
