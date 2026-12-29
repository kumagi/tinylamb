/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/executor_base.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/table_statistics.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  StatusOr<Executor> prepared = engine->Prepare(*ctx, sql);
  if (!prepared.HasValue()) {
    throw std::runtime_error(prepared.GetStatus().GetMessage());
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

std::string CellText(const Row& row, size_t column) {
  return row.values_.at(column).AsString();
}

}  // namespace

class MergeTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ = Database::Create("merge-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE tgt (k INT64, v STRING);");
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE src (k INT64, nv STRING);");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO tgt VALUES (1, 'old1'), (2, 'old2'), (3, 'old3');");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO src VALUES (1, 'new1'), (2, 'new2'), (4, 'new4');");
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  std::vector<std::string> TargetRows() {
    std::vector<std::string> out;
    for (const Row& row : RunSql(engine_.get(), context_.get(),
                                 "SELECT k, v FROM tgt ORDER BY k;")) {
      out.push_back(CellText(row, 0) + ":" + CellText(row, 1));
    }
    return out;
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(MergeTest, UpdatesMatchedAndInsertsUnmatchedSourceRows) {
  const std::vector<Row> affected =
      RunSql(engine_.get(), context_.get(),
             "MERGE INTO tgt USING src ON tgt.k = src.k "
             "WHEN MATCHED THEN UPDATE SET v = src.nv "
             "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (src.k, src.nv);");
  ASSERT_EQ(affected.size(), 1U);
  EXPECT_EQ(CellText(affected[0], 1), "3");
  EXPECT_EQ((TargetRows()),
            (std::vector<std::string>{"1:\"new1\"", "2:\"new2\"", "3:\"old3\"",
                                      "4:\"new4\""}));
}

TEST_F(MergeTest, UnusedDeleteClauseDoesNotCollapseLiveRows) {
  database_->SetAutoAnalyzeEnabled(false);
  RunSql(engine_.get(), context_.get(), "CREATE TABLE dest (id INT64)");
  RunSql(engine_.get(), context_.get(), "ANALYZE dest");
  ASSERT_SUCCESS(context_->PreCommit());

  auto writer = database_->BeginContext();
  const auto affected =
      RunSql(engine_.get(), &writer,
             "MERGE INTO dest USING (SELECT n FROM UNNEST(GENERATE_ARRAY(1, "
             "1000)) AS n) s "
             "ON dest.id = s.n WHEN MATCHED THEN DELETE "
             "WHEN NOT MATCHED THEN INSERT (id) VALUES (s.n)");
  ASSERT_SUCCESS(writer.PreCommit());

  ASSERT_EQ(affected.size(), 1U);
  EXPECT_EQ(CellText(affected[0], 1), "1000");
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        reader.GetStats("dest"));
  EXPECT_EQ(stats->LiveRows(), 1000U);
  EXPECT_EQ(stats->DeletedModificationCount(), 0U);
  EXPECT_EQ(stats->OorModificationCount(), 1000U);
}

TEST_F(MergeTest, MixedActionsWithForeignKeyCountOnlyActualDeletes) {
  database_->SetAutoAnalyzeEnabled(false);
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dest (id INT64 PRIMARY KEY)");
  // Exercise the path that retains pre-images for reverse FK checks.
  RunSql(
      engine_.get(), context_.get(),
      "CREATE TABLE child (fk INT64, FOREIGN KEY (fk) REFERENCES dest (id))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO dest SELECT n FROM UNNEST(GENERATE_ARRAY(1, 10)) AS n");
  RunSql(engine_.get(), context_.get(), "ANALYZE dest");
  ASSERT_SUCCESS(context_->PreCommit());
  const auto drift = database_->TableCeFeedbackDriftEpoch("dest");

  auto writer = database_->BeginContext();
  const auto affected =
      RunSql(engine_.get(), &writer,
             "MERGE INTO dest USING (SELECT n FROM UNNEST(GENERATE_ARRAY(6, "
             "20)) AS n) s "
             "ON dest.id = s.n WHEN MATCHED THEN DELETE "
             "WHEN NOT MATCHED THEN INSERT (id) VALUES (s.n)");
  ASSERT_SUCCESS(writer.PreCommit());

  ASSERT_EQ(affected.size(), 1U);
  EXPECT_EQ(CellText(affected[0], 1), "15");
  EXPECT_EQ(database_->TableCeFeedbackDriftEpoch("dest"), drift);
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        reader.GetStats("dest"));
  EXPECT_EQ(stats->LiveRows(), 15U);
  EXPECT_EQ(stats->DeletedModificationCount(), 5U);
  EXPECT_EQ(stats->OorModificationCount(), 10U);
}

TEST_F(MergeTest, MatchedClausesEvaluateInDeclarationOrder) {
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO tgt USING src ON tgt.k = src.k "
         "WHEN MATCHED AND src.k = 1 THEN DELETE "
         "WHEN MATCHED AND src.k = 2 THEN UPDATE SET v = src.nv;");
  EXPECT_EQ(TargetRows(),
            (std::vector<std::string>{"2:\"new2\"", "3:\"old3\""}));
}

TEST_F(MergeTest, NotMatchedBySourceDeletesTargetOnlyRows) {
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO tgt USING src ON tgt.k = src.k "
         "WHEN NOT MATCHED BY SOURCE THEN DELETE;");
  EXPECT_EQ((TargetRows()),
            (std::vector<std::string>{"1:\"old1\"", "2:\"old2\""}));
}

TEST_F(MergeTest, NotMatchedBySourceUpdateTouchesTargetColumnsOnly) {
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO tgt USING src ON tgt.k = src.k "
         "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = 'unmatched';");
  EXPECT_EQ(TargetRows(), (std::vector<std::string>{"1:\"old1\"", "2:\"old2\"",
                                                    "3:\"unmatched\""}));
}

TEST_F(MergeTest, SubquerySourceResolvesAliasReferences) {
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO tgt USING (SELECT 2 AS k, 'sub2' AS nv UNION ALL "
         "SELECT 5, 'sub5') AS s ON tgt.k = s.k "
         "WHEN MATCHED THEN UPDATE SET v = s.nv "
         "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.nv);");
  EXPECT_EQ((TargetRows()),
            (std::vector<std::string>{"1:\"old1\"", "2:\"sub2\"", "3:\"old3\"",
                                      "5:\"sub5\""}));
}

TEST_F(MergeTest, InsertColumnListReordersAndLeavesMissingCellsNull) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE wide (a INT64, b INT64, c INT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO wide VALUES (1, 2, 3);");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO wide USING (SELECT 99 AS k) AS s ON wide.a = s.k "
         "WHEN NOT MATCHED THEN INSERT (c, a) VALUES (7, s.k);");
  const std::vector<Row> rows = RunSql(
      engine_.get(), context_.get(), "SELECT a, b, c FROM wide WHERE a = 99;");
  ASSERT_EQ(rows.size(), 1);
  EXPECT_EQ(CellText(rows[0], 0), "99");
  EXPECT_TRUE(rows[0].values_[1].IsNull());
  EXPECT_EQ(CellText(rows[0], 2), "7");
}

TEST_F(MergeTest, NotMatchedInsertAppliesDeclaredDefaultsToOmittedColumns) {
  // Omitted columns take the declared DEFAULT, matching the INSERT
  // statement path; a column the clause assigns NULL keeps NULL.
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dflt (a INT64, b INT64 DEFAULT 42, s STRING);");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO dflt USING (SELECT 99 AS k, CAST(NULL AS STRING) AS nv) "
         "AS s ON dflt.a = s.k "
         "WHEN NOT MATCHED THEN INSERT (a, s) VALUES (s.k, s.nv);");
  const std::vector<Row> rows = RunSql(
      engine_.get(), context_.get(), "SELECT a, b, s FROM dflt WHERE a = 99;");
  ASSERT_EQ(rows.size(), 1);
  EXPECT_EQ(CellText(rows[0], 1), "42");
  EXPECT_TRUE(rows[0].values_[2].IsNull());
}

TEST_F(MergeTest, MultipleMatchingSourceRowsAreRejected) {
  RunSql(engine_.get(), context_.get(), "INSERT INTO src VALUES (2, 'dup2');");
  try {
    RunSql(engine_.get(), context_.get(),
           "MERGE INTO tgt USING src ON tgt.k = src.k "
           "WHEN MATCHED THEN UPDATE SET v = src.nv;");
    FAIL() << "expected a duplicate-match rejection";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("more than once"),
              std::string::npos)
        << error.what();
  }
  // The statement failed: no target row may reflect the rejected merge.
  EXPECT_EQ(TargetRows(), (std::vector<std::string>{"1:\"old1\"", "2:\"old2\"",
                                                    "3:\"old3\""}));
}

TEST_F(MergeTest, AmbiguousBareColumnNameIsRejected) {
  try {
    RunSql(engine_.get(), context_.get(),
           "MERGE INTO tgt USING src ON k = k "
           "WHEN MATCHED THEN UPDATE SET v = src.nv;");
    FAIL() << "expected an ambiguity rejection";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("ambiguous"), std::string::npos)
        << error.what();
  }
}

TEST_F(MergeTest, NullJoinKeysNeverMatch) {
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO tgt VALUES (NULL, 'nulltgt');");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO src VALUES (NULL, 'nullsrc');");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO tgt USING src ON tgt.k = src.k "
         "WHEN MATCHED THEN UPDATE SET v = src.nv "
         "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (src.k, src.nv);");
  EXPECT_EQ((TargetRows()),
            (std::vector<std::string>{"NULL:\"nulltgt\"", "NULL:\"nullsrc\"",
                                      "1:\"new1\"", "2:\"new2\"", "3:\"old3\"",
                                      "4:\"new4\""}));
}

TEST_F(MergeTest, ForeignKeyFailureAfterDeletePreventsPartialCommit) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE parent (k INT64 PRIMARY KEY)");
  RunSql(
      engine_.get(), context_.get(),
      "CREATE TABLE child (fk INT64, FOREIGN KEY (fk) REFERENCES parent (k))");
  RunSql(engine_.get(), context_.get(), "INSERT INTO parent VALUES (1)");
  RunSql(engine_.get(), context_.get(), "INSERT INTO child VALUES (1)");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  auto writer = database_->BeginContext();
  const auto result = engine_->Prepare(
      writer,
      "MERGE INTO child USING (SELECT 1 AS k UNION ALL SELECT 2 AS k) "
      "AS s ON child.fk = s.k WHEN MATCHED THEN DELETE "
      "WHEN NOT MATCHED THEN INSERT (fk) VALUES (s.k)");
  ASSERT_EQ(result.GetStatus(), Status::kConflicts);
  ASSERT_GT(writer.txn_.WriteEpoch(), 0U);
  EXPECT_TRUE(writer.txn_.IsFailed());
  EXPECT_NE(writer.PreCommit(), Status::kSuccess);

  auto reader = database_->BeginReadOnlyContext();
  EXPECT_EQ(RunSql(engine_.get(), &reader, "SELECT fk FROM child"),
            (std::vector<Row>{Row({Value(1)})}));
}

TEST_F(MergeTest, ForeignKeyEnforcedOnInsertAndUpdate) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE parent (pk INT64, PRIMARY KEY (pk));");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE child (fk INT64, FOREIGN KEY (fk) REFERENCES "
         "parent (pk));");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO parent VALUES (10), (20);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO child VALUES (10);");
  // Inserting a child key absent from the parent must fail.
  try {
    RunSql(engine_.get(), context_.get(),
           "MERGE INTO child USING (SELECT 99 AS k) AS s ON child.fk = s.k "
           "WHEN NOT MATCHED THEN INSERT (fk) VALUES (s.k);");
    FAIL() << "expected a foreign key rejection";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("foreign key"), std::string::npos)
        << error.what();
  }
  // Deleting the still-referenced parent key must fail.
  try {
    RunSql(engine_.get(), context_.get(),
           "MERGE INTO parent USING (SELECT 10 AS k) AS s ON parent.pk = s.k "
           "WHEN MATCHED THEN DELETE;");
    FAIL() << "expected a foreign key rejection";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("foreign key"), std::string::npos)
        << error.what();
  }
}

TEST_F(MergeTest, ForeignKeyEnforcedOnParentKeyUpdate) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE parent (pk INT64, PRIMARY KEY (pk));");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE child (fk INT64, FOREIGN KEY (fk) REFERENCES "
         "parent (pk));");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO parent VALUES (10), (20);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO child VALUES (10);");
  // Rekeying a parent row that a child still references must fail on the
  // MERGE path, exactly like a plain UPDATE does in executor/update.cpp.
  try {
    RunSql(engine_.get(), context_.get(),
           "MERGE INTO parent USING (SELECT 10 AS k) AS s ON parent.pk = s.k "
           "WHEN MATCHED THEN UPDATE SET pk = 30;");
    FAIL() << "expected a foreign key rejection";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("referenced by"),
              std::string::npos)
        << error.what();
  }
  // The desugared UPDATE...FROM goes through the same machinery.
  try {
    RunSql(engine_.get(), context_.get(),
           "UPDATE parent SET pk = 30 FROM (SELECT 10 AS k) AS s "
           "WHERE parent.pk = s.k;");
    FAIL() << "expected a foreign key rejection";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("referenced by"),
              std::string::npos)
        << error.what();
  }
  // Both rejections left the parent untouched.
  EXPECT_EQ(RunSql(engine_.get(), context_.get(),
                   "SELECT pk FROM parent ORDER BY pk;")
                .size(),
            2);
  // Rekeying a parent row nobody references is still allowed.
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO parent USING (SELECT 20 AS k) AS s ON parent.pk = s.k "
         "WHEN MATCHED THEN UPDATE SET pk = 40;");
  const std::vector<Row> rows = RunSql(engine_.get(), context_.get(),
                                       "SELECT pk FROM parent ORDER BY pk;");
  ASSERT_EQ(rows.size(), 2);
  EXPECT_EQ(CellText(rows[0], 0), "10");
  EXPECT_EQ(CellText(rows[1], 0), "40");
}

TEST_F(MergeTest, SelfReferencingForeignKeyAcceptsInStatementForwardKey) {
  // A self-referencing edge (mgr REFERENCES emp(id) on emp itself) reads the
  // multiset the statement is extending. executor/insert.cpp publishes every
  // row it inserts (note_inserted_row), so INSERT INTO emp VALUES (2,1),
  // (3,2) accepts the forward reference; MERGE must not be stricter.
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE emp (id INT64, mgr INT64, FOREIGN KEY (mgr) REFERENCES "
         "emp (id));");
  RunSql(engine_.get(), context_.get(), "INSERT INTO emp VALUES (1, NULL);");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO emp USING (SELECT 2 AS id, 1 AS mgr UNION ALL "
         "SELECT 3 AS id, 2 AS mgr) AS s ON emp.id = s.id "
         "WHEN NOT MATCHED THEN INSERT (id, mgr) VALUES (s.id, s.mgr);");
  const std::vector<Row> rows =
      RunSql(engine_.get(), context_.get(), "SELECT id, mgr FROM emp;");
  ASSERT_EQ(rows.size(), 3);

  // Plain INSERT keeps the same answer (the asymmetry this pins).
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE emp2 (id INT64, mgr INT64, FOREIGN KEY (mgr) REFERENCES "
         "emp2 (id));");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO emp2 VALUES (1, NULL), (2, 1), (3, 2);");
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), "SELECT id FROM emp2;").size(), 3);
  // A key no row publishes is still rejected inside one statement.
  try {
    RunSql(engine_.get(), context_.get(),
           "MERGE INTO emp2 USING (SELECT 4 AS id, 77 AS mgr) AS s "
           "ON emp2.id = s.id "
           "WHEN NOT MATCHED THEN INSERT (id, mgr) VALUES (s.id, s.mgr);");
    FAIL() << "expected a foreign key rejection";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("foreign key"), std::string::npos)
        << error.what();
  }
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), "SELECT id FROM emp2;").size(), 3);
}

TEST_F(MergeTest, SelfReferencingForeignKeyFollowsUpdateRekeys) {
  // The parent multiset must be re-seeded after the UPDATE phase: an UPDATE
  // that rekeys this very table removes the old key and publishes the new
  // one, so a later INSERT of the same statement may reference the new key
  // and must not be allowed to reference the removed one.
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE e2 (id INT64, mgr INT64, FOREIGN KEY (mgr) REFERENCES "
         "e2 (id));");
  RunSql(engine_.get(), context_.get(), "INSERT INTO e2 VALUES (1, NULL);");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO e2 USING (SELECT 1 AS id, 0 AS mgr UNION ALL "
         "SELECT 9 AS id, 5 AS mgr) AS s ON e2.id = s.id "
         "WHEN MATCHED THEN UPDATE SET id = 5 "
         "WHEN NOT MATCHED THEN INSERT (id, mgr) VALUES (s.id, s.mgr);");
  const std::vector<Row> rows =
      RunSql(engine_.get(), context_.get(), "SELECT id, mgr FROM e2;");
  ASSERT_EQ(rows.size(), 2);
  // The UPDATE phase rekeyed row 1 to 5 and the INSERT phase followed it.
  bool saw_five = false;
  bool saw_nine_on_five = false;
  for (const Row& row : rows) {
    saw_five = saw_five || CellText(row, 0) == "5";
    saw_nine_on_five = saw_nine_on_five ||
                       (CellText(row, 0) == "9" && CellText(row, 1) == "5");
  }
  EXPECT_TRUE(saw_five) << "rekeyed parent row missing";
  EXPECT_TRUE(saw_nine_on_five) << "insert must see the rekeyed parent";

  // Same shape, but the INSERT references the key the UPDATE removed.
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE e3 (id INT64, mgr INT64, FOREIGN KEY (mgr) REFERENCES "
         "e3 (id));");
  RunSql(engine_.get(), context_.get(), "INSERT INTO e3 VALUES (1, NULL);");
  try {
    RunSql(engine_.get(), context_.get(),
           "MERGE INTO e3 USING (SELECT 1 AS id, 0 AS mgr UNION ALL "
           "SELECT 9 AS id, 1 AS mgr) AS s ON e3.id = s.id "
           "WHEN MATCHED THEN UPDATE SET id = 5 "
           "WHEN NOT MATCHED THEN INSERT (id, mgr) VALUES (s.id, s.mgr);");
    FAIL() << "expected a foreign key rejection";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("foreign key"), std::string::npos)
        << error.what();
  }
  // The rejected INSERT never landed, whatever the statement-time rollback
  // does with the UPDATE phase that already ran.
  const std::vector<Row> survivors =
      RunSql(engine_.get(), context_.get(), "SELECT id, mgr FROM e3;");
  bool saw_nine = false;
  for (const Row& survivor : survivors) {
    saw_nine = saw_nine || CellText(survivor, 0) == "9";
  }
  EXPECT_FALSE(saw_nine) << "rejected INSERT row must not be visible";
}

TEST_F(MergeTest, SelfReferencingDeleteIgnoresRowsThisStatementRemoves) {
  // NO ACTION is statement-end semantics: the rows the statement itself
  // removes no longer keep a parent key alive. Executor::Delete passes its
  // pending positions to FindReferencedParentKey; this MERGE arm passed none,
  // so deleting a chain in one statement was rejected as "referenced by"
  // itself while the identical plain DELETE succeeded.
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE emp (k INT64, mgr INT64, FOREIGN KEY (mgr) REFERENCES "
         "emp (k))");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO emp VALUES (1, NULL), (2, 1)");
  // Baseline: the plain DELETE of both rows succeeds.
  RunSql(engine_.get(), context_.get(), "DELETE FROM emp WHERE k IN (1, 2)");
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), "SELECT COUNT(*) FROM emp;")[0][0],
      Value(0));
  // Same shape through MERGE must not be stricter.
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO emp VALUES (1, NULL), (2, 1)");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO emp USING (SELECT 1 AS k UNION ALL SELECT 2 AS k) AS s "
         "ON emp.k = s.k WHEN MATCHED THEN DELETE;");
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), "SELECT COUNT(*) FROM emp;")[0][0],
      Value(0));
  // Control: deleting only the referenced parent is still rejected, and the
  // surviving child row keeps it that way.
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO emp VALUES (1, NULL), (2, 1)");
  try {
    RunSql(engine_.get(), context_.get(),
           "MERGE INTO emp USING (SELECT 1 AS k) AS s ON emp.k = s.k "
           "WHEN MATCHED THEN DELETE;");
    FAIL() << "expected a foreign key rejection";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("referenced by"),
              std::string::npos)
        << error.what();
  }
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), "SELECT COUNT(*) FROM emp;")[0][0],
      Value(2));
}

TEST_F(MergeTest, TruncateTableDropsRowsAndKeepsSchema) {
  const std::vector<Row> affected =
      RunSql(engine_.get(), context_.get(), "TRUNCATE TABLE tgt;");
  ASSERT_EQ(affected.size(), 1U);
  EXPECT_EQ(CellText(affected[0], 1), "3");
  EXPECT_TRUE(
      RunSql(engine_.get(), context_.get(), "SELECT k FROM tgt;").empty());
  // The table definition survives: inserts and merges keep working.
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO tgt VALUES (7, 'post-truncate');");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO tgt USING src ON tgt.k = src.k "
         "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (src.k, src.nv);");
  EXPECT_EQ((TargetRows()),
            (std::vector<std::string>{"1:\"new1\"", "2:\"new2\"", "4:\"new4\"",
                                      "7:\"post-truncate\""}));
}

TEST_F(MergeTest, UpdateFromSubqueryDesugarsToMerge) {
  // BigQuery UPDATE...FROM: target rows joined with the source; SET values
  // may reference source columns through the source alias.
  RunSql(engine_.get(), context_.get(),
         "UPDATE tgt SET v = src.nv FROM (SELECT k, nv FROM src) AS src "
         "WHERE tgt.k = src.k;");
  EXPECT_EQ((TargetRows()), (std::vector<std::string>{
                                "1:\"new1\"", "2:\"new2\"", "3:\"old3\""}));
}

TEST_F(MergeTest, UpdateFromTableSourceAndWhereResidual) {
  RunSql(engine_.get(), context_.get(),
         "UPDATE tgt SET v = 'x' FROM src WHERE tgt.k = src.k AND src.k = 2;");
  EXPECT_EQ((TargetRows()),
            (std::vector<std::string>{"1:\"old1\"", "2:\"x\"", "3:\"old3\""}));
}

TEST_F(MergeTest, UpdateFromWhereMatchesOnlyJoinedTarget) {
  // The WHERE equality matches only target key 1 to the single source row.
  RunSql(engine_.get(), context_.get(),
         "UPDATE tgt SET v = 'all' FROM (SELECT 1 AS k) AS one "
         "WHERE tgt.k = one.k;");
  EXPECT_EQ((TargetRows()), (std::vector<std::string>{"1:\"all\"", "2:\"old2\"",
                                                      "3:\"old3\""}));
}

TEST_F(MergeTest, UpdateFromMultiMatchRejectsAmbiguousSource) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dupsrc (k INT64, nv STRING);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO dupsrc VALUES (1, 'a'), (1, 'b');");
  try {
    RunSql(engine_.get(), context_.get(),
           "UPDATE tgt SET v = dupsrc.nv FROM dupsrc "
           "WHERE tgt.k = dupsrc.k;");
    FAIL() << "expected a multi-match rejection";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("once"), std::string::npos)
        << error.what();
  }
}

TEST_F(MergeTest, UpdateFromReportsUpdateCommand) {
  const std::vector<Row> affected =
      RunSql(engine_.get(), context_.get(),
             "UPDATE tgt SET v = src.nv FROM src WHERE tgt.k = src.k;");
  // The statement ran on the MERGE machinery, but the user statement is an
  // UPDATE: the diagnostic and server tags report UPDATE with the count.
  ASSERT_EQ(affected.size(), 1U);
  EXPECT_EQ(CellText(affected[0], 0), "\"Update Rows\"");
  EXPECT_EQ(CellText(affected[0], 1), "2");
  EXPECT_EQ(engine_->LastStatementType(), StatementType::kUpdate);
}

TEST_F(MergeTest, MatchedConditionEvaluatesLaterMatchingSourceRow) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE mt (k INT64, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ms (k INT64, flag BOOL, v INT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO mt VALUES (1, 0);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ms VALUES (1, false, 10), (1, true, 20);");

  RunSql(engine_.get(), context_.get(),
         "MERGE INTO mt USING ms ON mt.k = ms.k "
         "WHEN MATCHED AND ms.flag THEN UPDATE SET v = ms.v;");

  const std::vector<Row> rows =
      RunSql(engine_.get(), context_.get(), "SELECT k, v FROM mt ORDER BY k;");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(CellText(rows[0], 0), "1");
  EXPECT_EQ(CellText(rows[0], 1), "20");
}

TEST_F(MergeTest, MatchedConditionRejectsMultipleSatisfiedSourceRows) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE mt2 (k INT64, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ms2 (k INT64, flag BOOL, v INT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO mt2 VALUES (1, 0);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ms2 VALUES (1, false, 10), (1, true, 20), "
         "(1, true, 30);");

  try {
    RunSql(engine_.get(), context_.get(),
           "MERGE INTO mt2 USING ms2 ON mt2.k = ms2.k "
           "WHEN MATCHED AND ms2.flag THEN UPDATE SET v = ms2.v;");
    FAIL() << "expected a multi-match rejection";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("more than once"),
              std::string::npos)
        << error.what();
  }

  const std::vector<Row> rows =
      RunSql(engine_.get(), context_.get(), "SELECT k, v FROM mt2 ORDER BY k;");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(CellText(rows[0], 1), "0");
}

TEST_F(MergeTest, MergeUpdateSetDefaultUsesDeclaredDefaultOrNull) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE mt_def (id INT64, v INT64 DEFAULT 7, w INT64);");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE ms_def (id INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO mt_def VALUES (1, 100, 200);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO ms_def VALUES (1);");

  RunSql(engine_.get(), context_.get(),
         "MERGE INTO mt_def AS m USING ms_def AS q ON m.id = q.id "
         "WHEN MATCHED THEN UPDATE SET v = DEFAULT, w = DEFAULT;");

  const std::vector<Row> rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT id, v, w FROM mt_def ORDER BY id;");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(CellText(rows[0], 0), "1");
  EXPECT_EQ(CellText(rows[0], 1), "7");
  EXPECT_TRUE(rows[0][2].IsNull());
}

TEST_F(MergeTest, MergeHashFallbackHandlesCollationAndUnsignedKeys) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE mt_ci (k STRING, v INT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO mt_ci VALUES ('a', 1);");

  RunSql(engine_.get(), context_.get(),
         "MERGE INTO mt_ci t USING (SELECT COLLATE('A', 'und:ci') AS k, 2 AS "
         "v) s ON t.k = s.k "
         "WHEN MATCHED THEN UPDATE SET v = s.v "
         "WHEN NOT MATCHED BY TARGET THEN INSERT (k, v) VALUES (s.k, s.v);");

  const std::vector<Row> ci_rows =
      RunSql(engine_.get(), context_.get(), "SELECT k, v FROM mt_ci;");
  ASSERT_EQ(ci_rows.size(), 1U);
  EXPECT_EQ(CellText(ci_rows[0], 1), "2");

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE mt_u64 (k INT64, v INT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO mt_u64 VALUES (5, 10);");

  RunSql(engine_.get(), context_.get(),
         "MERGE INTO mt_u64 t USING (SELECT CAST(5 AS UINT64) AS k, 20 AS v) s "
         "ON t.k = s.k "
         "WHEN MATCHED THEN UPDATE SET v = s.v "
         "WHEN NOT MATCHED BY TARGET THEN INSERT (k, v) VALUES (CAST(s.k AS "
         "INT64), s.v);");

  const std::vector<Row> u_rows =
      RunSql(engine_.get(), context_.get(), "SELECT k, v FROM mt_u64;");
  ASSERT_EQ(u_rows.size(), 1U);
  EXPECT_EQ(CellText(u_rows[0], 1), "20");
}

TEST_F(MergeTest, MergeUpdateSelfRefFkAllowsSelfSuppliedAndCrossRowKeys) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE emp_self (id INT64 PRIMARY KEY, "
         "mgr INT64 REFERENCES emp_self(id));");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO emp_self VALUES (1, NULL);");

  RunSql(engine_.get(), context_.get(),
         "MERGE INTO emp_self e USING (SELECT 1 AS old_id, 5 AS new_id) s "
         "ON e.id = s.old_id "
         "WHEN MATCHED THEN UPDATE SET id = s.new_id, mgr = s.new_id;");

  const std::vector<Row> rows =
      RunSql(engine_.get(), context_.get(), "SELECT id, mgr FROM emp_self;");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(CellText(rows[0], 0), "5");
  EXPECT_EQ(CellText(rows[0], 1), "5");
}

TEST_F(MergeTest, MergeDeleteFkRespectsNonUniqueSurvivorAndSelfRefUpdate) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE p_dup (a INT64, tag INT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE c_dup (f INT64 REFERENCES p_dup(a));");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO p_dup VALUES (1, 10), (1, 20);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO c_dup VALUES (1);");

  RunSql(engine_.get(), context_.get(),
         "MERGE INTO p_dup p USING (SELECT 10 AS tag) s ON p.tag = s.tag "
         "WHEN MATCHED THEN DELETE;");

  const std::vector<Row> p_rows =
      RunSql(engine_.get(), context_.get(), "SELECT a, tag FROM p_dup;");
  ASSERT_EQ(p_rows.size(), 1U);
  EXPECT_EQ(CellText(p_rows[0], 1), "20");

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE emp_xphase (id INT64 PRIMARY KEY, "
         "mgr INT64 REFERENCES emp_xphase(id));");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO emp_xphase VALUES (1, NULL), (2, 1);");

  RunSql(engine_.get(), context_.get(),
         "MERGE INTO emp_xphase e "
         "USING (SELECT 1 AS id, 'del' AS op UNION ALL SELECT 2, 'clr') s "
         "ON e.id = s.id "
         "WHEN MATCHED AND s.op = 'del' THEN DELETE "
         "WHEN MATCHED AND s.op = 'clr' THEN UPDATE SET mgr = NULL;");

  const std::vector<Row> emp_rows =
      RunSql(engine_.get(), context_.get(), "SELECT id, mgr FROM emp_xphase;");
  ASSERT_EQ(emp_rows.size(), 1U);
  EXPECT_EQ(CellText(emp_rows[0], 0), "2");
  EXPECT_TRUE(emp_rows[0][1].IsNull());
}

TEST_F(MergeTest, MergeAndUpdateFromRejectDuplicateSetTargets) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE mt_dup_set (k INT64, v INT64);");
  RunSql(engine_.get(), context_.get(), "CREATE TABLE ms_dup_set (k INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO mt_dup_set VALUES (1, 0);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO ms_dup_set VALUES (1);");

  const StatusOr<QueryResult> merge_res = engine_->Execute(
      *context_,
      "MERGE INTO mt_dup_set t USING ms_dup_set s ON t.k = s.k "
      "WHEN MATCHED THEN UPDATE SET v = 1, v = 2;");
  const StatusOr<QueryResult> upd_from_res =
      engine_->Execute(*context_,
                       "UPDATE mt_dup_set t SET v = 1, v = 2 FROM ms_dup_set s "
                       "WHERE t.k = s.k;");

  EXPECT_FALSE(merge_res.HasValue());
  EXPECT_FALSE(upd_from_res.HasValue());
}

TEST_F(MergeTest, SelfMergeWithAliasesUpdatesAndInsertsWithoutFeedback) {
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO tgt AS t USING tgt AS s ON t.k = s.k + 1 "
         "WHEN MATCHED THEN UPDATE SET v = s.v;");

  EXPECT_EQ((TargetRows()), (std::vector<std::string>{
                                "1:\"old1\"", "2:\"old1\"", "3:\"old2\""}));

  RunSql(engine_.get(), context_.get(),
         "MERGE INTO tgt AS t USING (SELECT k + 10 AS k, v FROM tgt) AS s "
         "ON t.k = s.k "
         "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v);");

  EXPECT_EQ((TargetRows()), (std::vector<std::string>{
                                "1:\"old1\"", "2:\"old1\"", "3:\"old2\"",
                                "11:\"old1\"", "12:\"old1\"", "13:\"old2\""}));
}

TEST_F(MergeTest, UnaliasedSelfMergeRejectsAmbiguousQualifierAndBareColumns) {
  const StatusOr<QueryResult> self_qualified = engine_->Execute(
      *context_,
      "MERGE INTO tgt USING tgt ON tgt.k = tgt.k WHEN MATCHED THEN DELETE;");
  const StatusOr<QueryResult> same_subquery_alias = engine_->Execute(
      *context_,
      "MERGE INTO tgt USING (SELECT 2 AS k) AS tgt ON tgt.k = 2 "
      "WHEN MATCHED THEN DELETE;");
  const StatusOr<QueryResult> bare_ambiguous = engine_->Execute(
      *context_, "MERGE INTO tgt USING tgt ON k = k WHEN MATCHED THEN DELETE;");

  ASSERT_FALSE(self_qualified.HasValue());
  EXPECT_EQ(self_qualified.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_NE(self_qualified.GetStatus().GetMessage().find("ambiguous"),
            std::string::npos);
  ASSERT_FALSE(same_subquery_alias.HasValue());
  EXPECT_EQ(same_subquery_alias.GetStatus().GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_NE(same_subquery_alias.GetStatus().GetMessage().find("ambiguous"),
            std::string::npos);
  ASSERT_FALSE(bare_ambiguous.HasValue());
  EXPECT_EQ(bare_ambiguous.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(TargetRows(), (std::vector<std::string>{"1:\"old1\"", "2:\"old2\"",
                                                    "3:\"old3\""}));
}

TEST_F(MergeTest, SourceMaterializationRejectsQueryMemoryBudgetExhaustion) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE big_src (k INT64, v STRING);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE big_tgt (k INT64, v STRING);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO big_src SELECT x, REPEAT('a', 64) "
         "FROM UNNEST(GENERATE_ARRAY(1, 64)) AS x;");
  auto& budget = ProcessMemoryBudget::Global();
  const size_t used_before = budget.QueryUsed();
  const size_t qmax = budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  std::vector<QueryMemoryGrant> held;
  const ScopeExit release_held([&] {
    for (auto& g : held) {
      g.ReleaseConsumed(g.UsedBytes());
    }
    held.clear();
  });
  while (true) {
    const size_t avail = budget.Available();
    const size_t chunk = std::min<size_t>(avail, qmax / 2);
    if (chunk < (16ULL << 10)) {
      break;
    }
    auto g = QueryMemoryCoordinator::Global().AcquireGrant(
        chunk, 16ULL << 10, /*wait_timeout_ms=*/0);
    if (!g.HasValue()) {
      break;
    }
    ASSERT_TRUE(g.Value().TryConsume(g.Value().GrantedBytes()));
    held.push_back(g.MoveValue());
  }
  ASSERT_FALSE(held.empty());
  const size_t used_full = budget.QueryUsed();
  ScopedEnvVar no_wait("TINYLAMB_GRANT_WAIT_TIMEOUT_MS", "0");

  const StatusOr<QueryResult> res = engine_->Execute(
      *context_,
      "MERGE INTO big_tgt USING big_src ON big_tgt.k = big_src.k "
      "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (big_src.k, big_src.v);");

  ASSERT_FALSE(res.HasValue());
  EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(budget.QueryUsed(), used_full);
  EXPECT_EQ(OocQueryScope::CurrentScope(), nullptr);
  for (auto& g : held) {
    g.ReleaseConsumed(g.UsedBytes());
  }
  held.clear();
  EXPECT_EQ(budget.QueryUsed(), used_before);
  EXPECT_TRUE(
      RunSql(engine_.get(), context_.get(), "SELECT k FROM big_tgt;").empty());
}

TEST_F(MergeTest, PendingUpdateAndInsertSpillUnderTightQueryGrant) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE small_src (k INT64, v STRING);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE wide_tgt (k INT64, v STRING);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO small_src VALUES (1, 'x');");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO wide_tgt SELECT 1, REPEAT('a', 256) "
         "FROM UNNEST(GENERATE_ARRAY(1, 192)) AS x;");
  auto tight_or = QueryMemoryCoordinator::Global().AcquireGrant(64ULL << 10,
                                                                64ULL << 10, 0);
  ASSERT_TRUE(tight_or.HasValue()) << tight_or.GetStatus();
  QueryMemoryGrant tight = tight_or.MoveValue();
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics, &tight);

  const StatusOr<QueryResult> upd_res = engine_->Execute(
      *context_,
      "MERGE INTO wide_tgt USING small_src ON wide_tgt.k = small_src.k "
      "WHEN MATCHED THEN UPDATE SET v = REPEAT('u', 256);");
  const StatusOr<QueryResult> ins_res = engine_->Execute(
      *context_,
      "MERGE INTO wide_tgt USING small_src ON wide_tgt.k = small_src.k + 99 "
      "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (2, REPEAT('i', 4096));");

  ASSERT_TRUE(upd_res.HasValue()) << upd_res.GetStatus();
  ASSERT_TRUE(ins_res.HasValue()) << ins_res.GetStatus();
  EXPECT_GT(metrics.Snapshot().spill_bytes, 0U);
  EXPECT_EQ(tight.UsedBytes(), 0U);
  EXPECT_EQ(QueryMemoryBudget::Global().Used(), 0U);
  EXPECT_EQ(
      RunSql(engine_.get(), context_.get(), "SELECT COUNT(*) FROM wide_tgt;")
          .at(0)[0]
          .value.int_value,
      193);
}

TEST_F(MergeTest,
       ForcedSpillMergeAndUpdateFromPreserveSemanticsAndReportSpill) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE sp_tgt (id INT64 PRIMARY KEY, k INT64, v INT64, "
         "pad STRING);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE sp_src (id INT64 PRIMARY KEY, k INT64, nv INT64, "
         "pad STRING);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO sp_tgt SELECT x, x, x * 2, REPEAT('t', 256) "
         "FROM UNNEST(GENERATE_ARRAY(1, 120)) AS x;");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO sp_tgt VALUES (999, NULL, 7, REPEAT('n', 256));");
  RunSql(
      engine_.get(), context_.get(),
      "INSERT INTO sp_src SELECT 1000 + x, x + 60, x + 500, REPEAT('s', 256) "
      "FROM UNNEST(GENERATE_ARRAY(1, 120)) AS x;");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO sp_src VALUES (2000, NULL, 11, REPEAT('m', 256));");
  const bool prev_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  const ScopeExit restore(
      [&] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_spill); });

  const std::vector<Row> explain_rows =
      RunSql(engine_.get(), context_.get(),
             "EXPLAIN ANALYZE MERGE INTO sp_tgt t USING sp_src s ON t.k = s.k "
             "WHEN MATCHED THEN UPDATE SET v = s.nv "
             "WHEN NOT MATCHED THEN INSERT (id, k, v, pad) "
             "VALUES (s.id, s.k, s.nv, s.pad);");
  const std::vector<Row> summary = RunSql(
      engine_.get(), context_.get(),
      "SELECT COUNT(*), SUM(v), SUM(CASE WHEN k IS NULL THEN 1 ELSE 0 END) "
      "FROM sp_tgt;");
  RunSql(engine_.get(), context_.get(),
         "UPDATE sp_tgt SET v = v + 1 "
         "FROM (SELECT k FROM sp_src WHERE k BETWEEN 61 AND 70) s "
         "WHERE sp_tgt.k = s.k;");
  const std::vector<Row> after_upd =
      RunSql(engine_.get(), context_.get(),
             "SELECT COUNT(*), SUM(v) FROM sp_tgt WHERE k BETWEEN 61 AND 70;");

  std::string explain_text;
  for (const Row& r : explain_rows) {
    explain_text += CellText(r, 0);
    explain_text += '\n';
  }
  EXPECT_NE(explain_text.find("Merge"), std::string::npos);
  const size_t ooc_pos = explain_text.find("OOC:");
  ASSERT_NE(ooc_pos, std::string::npos) << explain_text;
  const size_t sb_pos = explain_text.find("spill_bytes=", ooc_pos);
  ASSERT_NE(sb_pos, std::string::npos) << explain_text;
  const uint64_t spill_bytes = std::stoull(
      explain_text.substr(sb_pos + std::string("spill_bytes=").size()));
  EXPECT_GT(spill_bytes, 0U) << explain_text;
  EXPECT_EQ(QueryMemoryBudget::Global().Used(), 0U);
  ASSERT_EQ(summary.size(), 1U);
  EXPECT_EQ(CellText(summary[0], 0), "182");
  int64_t expected_sum = 7 + 11;
  for (int64_t x = 1; x <= 60; ++x) {
    expected_sum += x * 2;
  }
  for (int64_t x = 1; x <= 120; ++x) {
    expected_sum += x + 500;
  }
  EXPECT_EQ(CellText(summary[0], 1), std::to_string(expected_sum));
  EXPECT_EQ(CellText(summary[0], 2), "2");
  ASSERT_EQ(after_upd.size(), 1U);
  EXPECT_EQ(CellText(after_upd[0], 0), "10");
  int64_t expected_upd_sum = 0;
  for (int64_t x = 1; x <= 10; ++x) {
    expected_upd_sum += (x + 500) + 1;
  }
  EXPECT_EQ(CellText(after_upd[0], 1), std::to_string(expected_upd_sum));
}

TEST_F(MergeTest, ForcedSpillHandlesDuplicateKeysBySourceAndCollationFallback) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dm_tgt (k INT64, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dm_src (k INT64, flag BOOL, nv INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO dm_tgt VALUES (1, 10), (2, 20), (3, 30);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO dm_src VALUES (1, false, 100), (1, true, 101), "
         "(2, true, 200), (2, true, 201), (4, true, 400);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE ci_tgt (k STRING, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO ci_tgt VALUES ('a', 1), ('b', 2);");
  const bool prev_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  const ScopeExit restore(
      [&] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_spill); });

  const StatusOr<QueryResult> dup_err =
      engine_->Execute(*context_,
                       "MERGE INTO dm_tgt t USING dm_src s ON t.k = s.k "
                       "WHEN MATCHED AND s.flag THEN UPDATE SET v = s.nv;");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO dm_tgt t USING (SELECT k, flag, nv FROM dm_src WHERE k != "
         "2) s "
         "ON t.k = s.k "
         "WHEN MATCHED AND s.flag THEN UPDATE SET v = s.nv "
         "WHEN NOT MATCHED BY TARGET THEN INSERT (k, v) VALUES (s.k, s.nv) "
         "WHEN NOT MATCHED BY SOURCE THEN DELETE;");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO ci_tgt t "
         "USING (SELECT COLLATE('A', 'und:ci') AS k, 9 AS v "
         "UNION ALL SELECT 'c', 3) s ON t.k = s.k "
         "WHEN MATCHED THEN UPDATE SET v = s.v "
         "WHEN NOT MATCHED BY TARGET THEN INSERT (k, v) VALUES (s.k, s.v) "
         "WHEN NOT MATCHED BY SOURCE THEN DELETE;");
  const std::vector<Row> dm_rows = RunSql(
      engine_.get(), context_.get(), "SELECT k, v FROM dm_tgt ORDER BY k, v;");
  const std::vector<Row> ci_rows = RunSql(
      engine_.get(), context_.get(), "SELECT k, v FROM ci_tgt ORDER BY k;");

  ASSERT_FALSE(dup_err.HasValue());
  EXPECT_NE(dup_err.GetStatus().GetMessage().find("more than once"),
            std::string::npos);
  ASSERT_EQ(dm_rows.size(), 2U);
  EXPECT_EQ(CellText(dm_rows[0], 0), "1");
  EXPECT_EQ(CellText(dm_rows[0], 1), "101");
  EXPECT_EQ(CellText(dm_rows[1], 0), "4");
  EXPECT_EQ(CellText(dm_rows[1], 1), "400");
  ASSERT_EQ(ci_rows.size(), 2U);
  EXPECT_EQ(CellText(ci_rows[0], 0), "\"a\"");
  EXPECT_EQ(CellText(ci_rows[0], 1), "9");
  EXPECT_EQ(CellText(ci_rows[1], 0), "\"c\"");
  EXPECT_EQ(CellText(ci_rows[1], 1), "3");
}

TEST_F(MergeTest, OuterJoinOnConjunctsPreserveUnmatchedTargetAndSourceRows) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE oj_src (k INT64, flag INT64, nv INT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE oj_left_del (k INT64, flag INT64, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE oj_left_upd (k INT64, flag INT64, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE oj_right (k INT64, flag INT64, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE oj_full (k INT64, flag INT64, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO oj_src VALUES (1, 1, 100), (2, 1, 200), (3, 1, 300);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO oj_left_del VALUES (1, 1, 10), (2, 0, 20), (3, NULL, "
         "30);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO oj_left_upd VALUES (1, 1, 10), (2, 0, 20), (3, NULL, "
         "30);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO oj_right VALUES (1, 1, 10), (2, 1, 20);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO oj_full VALUES (1, 1, 10), (2, 0, 20), (3, 1, 30), "
         "(4, NULL, 40);");

  RunSql(engine_.get(), context_.get(),
         "MERGE INTO oj_left_del t USING oj_src s "
         "ON t.k = s.k AND t.flag = 1 "
         "WHEN MATCHED THEN UPDATE SET v = s.nv "
         "WHEN NOT MATCHED BY SOURCE THEN DELETE;");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO oj_left_upd t USING oj_src s "
         "ON t.k = s.k AND t.flag = 1 "
         "WHEN MATCHED THEN UPDATE SET v = s.nv "
         "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = -1;");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO oj_right t "
         "USING (SELECT 1 AS k, 1 AS flag, 100 AS nv UNION ALL "
         "SELECT 2, 0, 200 UNION ALL SELECT 3, CAST(NULL AS INT64), 300) s "
         "ON t.k = s.k AND s.flag = 1 "
         "WHEN MATCHED THEN UPDATE SET v = s.nv "
         "WHEN NOT MATCHED BY TARGET THEN INSERT (k, flag, v) "
         "VALUES (s.k, s.flag, s.nv);");
  RunSql(engine_.get(), context_.get(),
         "MERGE INTO oj_full t "
         "USING (SELECT 1 AS k, 1 AS flag, 100 AS nv UNION ALL "
         "SELECT 2, 1, 200 UNION ALL SELECT 3, 0, 300 UNION ALL "
         "SELECT 5, CAST(NULL AS INT64), 500) s "
         "ON t.k = s.k AND t.flag = 1 AND s.flag = 1 "
         "WHEN MATCHED THEN UPDATE SET v = s.nv "
         "WHEN NOT MATCHED BY TARGET THEN INSERT (k, flag, v) "
         "VALUES (s.k, s.flag, s.nv) "
         "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = -1;");

  auto fmt = [&](const std::string& table) {
    std::vector<std::string> out;
    for (const Row& r :
         RunSql(engine_.get(), context_.get(),
                "SELECT k, flag, v FROM " + table + " ORDER BY k, v;")) {
      out.push_back(CellText(r, 0) + ":" + CellText(r, 1) + ":" +
                    CellText(r, 2));
    }
    return out;
  };
  EXPECT_EQ(fmt("oj_left_del"), (std::vector<std::string>{"1:1:100"}));
  EXPECT_EQ(fmt("oj_left_upd"),
            (std::vector<std::string>{"1:1:100", "2:0:-1", "3:NULL:-1"}));
  EXPECT_EQ(
      fmt("oj_right"),
      (std::vector<std::string>{"1:1:100", "2:1:20", "2:0:200", "3:NULL:300"}));
  EXPECT_EQ(fmt("oj_full"),
            (std::vector<std::string>{"1:1:100", "2:0:-1", "2:1:200", "3:1:-1",
                                      "3:0:300", "4:NULL:-1", "5:NULL:500"}));
}

}  // namespace tinylamb
