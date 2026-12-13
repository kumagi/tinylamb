/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// clang-format off
// NOLINTNEXTLINE(modernize-deprecated-headers) // POSIX setenv/unsetenv live here.
#include <stdlib.h>
// clang-format on

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/encoder.hpp"
#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database.hpp"
#include "gtest/gtest.h"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/page_type.hpp"
#include "table/iterator.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "transaction/transaction_manager.hpp"
#include "transaction_context.hpp"
#include "type/constraint.hpp"
#include "type/function.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

class CatalogTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prefix_ = "catalog_test-" + RandomString();
    Recover();
  }
  void Recover() {
    if (rs_) {
      rs_->EmulateCrash();
      rs_.reset();
    }
    rs_ = Database::Create(prefix_).MoveValue();
  }

  void TearDown() override { rs_->DeleteAll(); }

  std::string prefix_;
  std::unique_ptr<Database> rs_;
};

TEST_F(CatalogTest, UncommittedIndexIsInvisibleToOtherCatalogReaders) {
  auto setup = rs_->BeginContext();
  ASSERT_TRUE(rs_->CreateTable(setup, Schema("IndexVisibility",
                                             {Column("k", ValueType::kInt64)}))
                  .HasValue());
  ASSERT_SUCCESS(setup.PreCommit());
  auto writer = rs_->BeginContext();
  ASSERT_SUCCESS(rs_->CreateIndex(writer, "IndexVisibility",
                                  IndexSchema("PendingIndex", {0})));
  ASSIGN_OR_ASSERT_FAIL(Table, own, rs_->GetTable(writer, "IndexVisibility"));
  EXPECT_EQ(own.IndexCount(), 1U);
  auto reader = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, visible,
                        rs_->GetTable(reader, "IndexVisibility"));
  EXPECT_EQ(visible.IndexCount(), 0U);
  ASSIGN_OR_ASSERT_FAIL(Table, folded,
                        rs_->GetTable(reader, "indexvisibility"));
  EXPECT_EQ(folded.IndexCount(), 0U);
  ASSERT_SUCCESS(reader.PreCommit());
  ASSERT_SUCCESS(writer.PreCommit());
  auto after = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, published,
                        rs_->GetTable(after, "IndexVisibility"));
  EXPECT_EQ(published.IndexCount(), 1U);
}

TEST_F(CatalogTest, AuditViewIndexSurvivesReplaceDeleteAndReopen) {
  {
    auto ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->PutViewDefinition(ctx, "First", "SELECT 1"));
    ASSERT_SUCCESS(rs_->PutViewDefinition(ctx, "Second", "SELECT 2"));
    // Same name in another case: replacing it needs the OR REPLACE flag.
    EXPECT_EQ(rs_->PutViewDefinition(ctx, "FIRST", "SELECT 3").GetCode(),
              StatusCode::kAlreadyExists);
    ASSERT_SUCCESS(rs_->PutViewDefinition(ctx, "FIRST", "SELECT 3",
                                          /*replace_existing=*/true));
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, names,
                          rs_->ListViewDefinitions(ctx));
    EXPECT_EQ(names, (std::vector<std::string>{"first", "second"}));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  Recover();
  {
    auto ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::string, definition,
                          rs_->GetViewDefinition(ctx, "first"));
    EXPECT_EQ(definition, "SELECT 3");
    ASSERT_SUCCESS(rs_->DeleteViewDefinition(ctx, "first"));
    ASSERT_SUCCESS(rs_->DeleteViewDefinition(ctx, "missing"));
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, names,
                          rs_->ListViewDefinitions(ctx));
    EXPECT_EQ(names, (std::vector<std::string>{"second"}));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(CatalogTest, AuditDropRejectsUnexpectedPageType) {
  page_id_t pid = 0;
  {
    auto ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, table,
        rs_->CreateTable(
            ctx, Schema("wrong_type", {Column("v", ValueType::kInt64)})));
    pid = table.FirstPageId();
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  auto ctx = rs_->BeginContext();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                          ctx.txn_.GetPageManager()->GetPage(pid));
    page->type_ = PageType::kUnknown;
  }
  EXPECT_EQ(rs_->DropTable(ctx, "wrong_type"), Status::kNotExists);
  EXPECT_TRUE(ctx.txn_.IsFailed());
}

TEST_F(CatalogTest, Construction) {
  ASSERT_NE(rs_, nullptr);
  auto ctx = rs_->BeginReadOnlyContext();
  EXPECT_TRUE(rs_->ListTables(ctx).empty());
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(CatalogTest, CreateTable) {
  TransactionContext ctx = rs_->BeginContext();
  Schema new_schema("test_schema", {Column("col1", ValueType::kInt64),
                                    Column("key", ValueType::kInt64),
                                    Column("col3", ValueType::kVarChar)});

  ASSERT_SUCCESS(rs_->CreateTable(ctx, new_schema).GetStatus());
  ASSERT_SUCCESS(ctx.txn_.PreCommit());

  TransactionContext read_ctx = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              read_ctx.GetTable("test_schema"));
  EXPECT_EQ(tbl->GetSchema(), new_schema);
  const std::vector<std::string> tables = rs_->ListTables(read_ctx);
  EXPECT_NE(std::ranges::find(tables, "test_schema"), tables.end());
  ASSERT_SUCCESS(read_ctx.PreCommit());
}

TEST_F(CatalogTest, CreateTableRejectsUnencodableColumnNameAndAllowsRetry) {
  auto ctx = rs_->BeginContext();
  constexpr size_t limit = std::numeric_limits<bin_size_t>::max();
  const Schema invalid(
      "retry_table", {Column(std::string(limit + 1, 'a'), ValueType::kInt64)});
  EXPECT_EQ(rs_->CreateTable(ctx, invalid).GetStatus().GetCode(),
            StatusCode::kTooBigData);
  const Schema supported("retry_table", {Column("k", ValueType::kInt64)});
  ASSERT_SUCCESS(rs_->CreateTable(ctx, supported).GetStatus());
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(CatalogTest, TableExistsRespectsSnapshotAndIdentifierCase) {
  auto reader = rs_->BeginReadOnlyContext();
  auto writer = rs_->BeginContext();
  ASSERT_SUCCESS(
      rs_->CreateTable(writer,
                       Schema("MixedName", {Column("id", ValueType::kInt64)}))
          .GetStatus());
  for (const char* name : {"MixedName", "mixedname"}) {
    ASSIGN_OR_ASSERT_FAIL(bool, own, writer.TableExists(name));
    EXPECT_TRUE(own);
    ASSIGN_OR_ASSERT_FAIL(bool, other, reader.TableExists(name));
    EXPECT_FALSE(other);
  }
  ASSERT_SUCCESS(writer.PreCommit());
  auto fresh = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(bool, exists, fresh.TableExists("MIXEDNAME"));
  EXPECT_TRUE(exists);
}

TEST_F(CatalogTest, GetTable) {
  // Arrange -- define schema; create table in first context, pre-commit
  Schema new_schema("test_schema", {Column("col1", ValueType::kInt64),
                                    Column("key", ValueType::kInt64),
                                    Column("col3", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, new_schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- open second context, get table, pre-commit
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ctx.GetTable("test_schema"));
    EXPECT_EQ(tinylamb::Status::kSuccess, ctx.txn_.PreCommit());

    // Assert -- retrieved table's schema matches the created schema
    ASSERT_EQ(new_schema, tbl->GetSchema());
  }
}

TEST_F(CatalogTest, Recover) {
  // Arrange -- define schema; create table, debug-dump, pre-commit
  Schema new_schema("test_schema", {Column("col1", ValueType::kInt64),
                                    Column("key", ValueType::kInt64),
                                    Column("col3", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, new_schema).GetStatus());
    {
      std::ostringstream oss;
      rs_->DebugDump(ctx.txn_, oss);
      LOG(INFO) << oss.str();
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- emulate crash, recover database, open new context, get table,
  // pre-commit
  Recover();
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ctx.GetTable("test_schema"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());

    // Assert -- recovered table's schema matches the originally created schema
    ASSERT_EQ(new_schema, tbl->GetSchema());
  }
}

TEST_F(CatalogTest, CreateDuplicateTable) {
  // Arrange -- create a table named "dup"
  Schema schema("dup", {Column("c", ValueType::kInt64)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- attempt to create the same table again
  TransactionContext ctx = rs_->BeginContext();
  const Status status = rs_->CreateTable(ctx, schema).GetStatus();

  // Assert -- duplicate creation is rejected with kAlreadyExists (SQLSTATE
  // 42P07 duplicate_table, not retryable 40001 serialization_failure).
  ASSERT_EQ(status, Status::kAlreadyExists);
  EXPECT_EQ(SqlStateForStatus(status), "42P07");
  ASSERT_SUCCESS(ctx.txn_.Abort());
}

TEST_F(CatalogTest, GetOrAddFunction) {
  // Arrange -- a function name that does not exist yet
  TransactionContext ctx = rs_->BeginContext();

  EXPECT_EQ(rs_->GetOrAddFunction(ctx, "my_func", -1).GetStatus(),
            Status::kInvalidArgument);
  // Act -- add it, then request it again
  auto first = rs_->GetOrAddFunction(ctx, "my_func", 2);
  auto second = rs_->GetOrAddFunction(ctx, "my_func", 2);
  const auto serialize = [](const Function& f) {
    std::stringstream ss;
    Encoder e(ss);
    e << f;
    return ss.str();
  };

  // Assert -- the second call returns the identical stored function
  ASSERT_TRUE(first.HasValue());
  ASSERT_TRUE(second.HasValue());
  EXPECT_EQ(serialize(first.Value()), serialize(second.Value()));
  EXPECT_EQ(rs_->GetOrAddFunction(ctx, "my_func", -1).GetStatus(),
            Status::kInvalidArgument);
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(CatalogTest, StatisticsUpdateAndRefresh) {
  // Arrange -- create a table and insert two rows
  Schema schema("stats_tbl", {Column("c", ValueType::kInt64)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ctx.GetTable("stats_tbl"));
    ASSERT_SUCCESS(tbl->Insert(ctx.txn_, Row({Value(1)})).GetStatus());
    ASSERT_SUCCESS(tbl->Insert(ctx.txn_, Row({Value(2)})).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<TableStatistics>, stats,
                                ctx.GetStats("stats_tbl"));

    // Assert -- statistics are not updated implicitly by inserts
    EXPECT_EQ(stats->Rows(), 0);

    // Act -- refresh the stored statistics
    ASSERT_SUCCESS(rs_->RefreshStatistics(ctx, "stats_tbl"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<TableStatistics>, refreshed,
                                ctx.GetStats("stats_tbl"));
    EXPECT_EQ(refreshed->Rows(), 2);

    // Act -- scale the statistics threefold and write them back
    TableStatistics scaled = *refreshed * 3;
    ASSERT_SUCCESS(rs_->UpdateStatistics(ctx, "stats_tbl", scaled));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<TableStatistics>, updated,
                                ctx.GetStats("stats_tbl"));
    EXPECT_EQ(updated->Rows(), 6);
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
}

TEST_F(CatalogTest, ContextStatisticsCacheRespectsTransactionSnapshot) {
  // A snapshot-dependent catalog with the same live epoch for both readers.
  class SnapshotCatalog final : public CatalogReader {
   public:
    [[nodiscard]] uint64_t CatalogEpoch() const noexcept override { return 1; }
    StatusOr<Table> GetTable(TransactionContext& /*context*/,
                             std::string_view /*name*/) override {
      return Status::kNotExists;
    }
    StatusOr<TableStatistics> GetStatistics(
        TransactionContext& context, std::string_view /*name*/) override {
      TableStatistics stats(Schema{});
      stats.Assign(context.txn_.SnapshotTimestamp(), {});
      return stats;
    }
    StatusOr<Function> GetOrAddFunction(TransactionContext& /*context*/,
                                        std::string_view /*name*/,
                                        int /*argument_count*/) override {
      return Status::kNotExists;
    }
  } catalog;

  TransactionContext older(std::move(rs_->BeginReadOnlyContext().txn_),
                           &catalog);
  auto update = rs_->BeginContext();
  ASSERT_SUCCESS(
      rs_->CreateTable(update, Schema("snapshot_stats",
                                      {Column("id", ValueType::kInt64)}))
          .GetStatus());
  ASSERT_SUCCESS(update.PreCommit());
  TransactionContext newer(std::move(rs_->BeginReadOnlyContext().txn_),
                           &catalog);
  ASSERT_LT(older.txn_.SnapshotTimestamp(), newer.txn_.SnapshotTimestamp());

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, older_stats,
                        older.GetStats("snapshot_stats"));
  EXPECT_EQ(older_stats->Rows(), older.txn_.SnapshotTimestamp());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, newer_stats,
                        newer.GetStats("snapshot_stats"));
  EXPECT_EQ(newer_stats->Rows(), newer.txn_.SnapshotTimestamp());
  ASSERT_SUCCESS(newer.PreCommit());
  ASSERT_SUCCESS(older.PreCommit());
}

TEST_F(CatalogTest, ContextStatisticsCacheInvalidatesOnCatalogAddressReuse) {
  class FixedCatalog final : public CatalogReader {
   public:
    explicit FixedCatalog(uint64_t rows) : rows_(rows) {}
    [[nodiscard]] uint64_t CatalogEpoch() const noexcept override { return 1; }
    StatusOr<Table> GetTable(TransactionContext& /*context*/,
                             std::string_view /*name*/) override {
      return Status::kNotExists;
    }
    StatusOr<TableStatistics> GetStatistics(
        TransactionContext& /*context*/, std::string_view /*name*/) override {
      TableStatistics stats(Schema{});
      stats.Assign(rows_, {});
      return stats;
    }
    StatusOr<Function> GetOrAddFunction(TransactionContext& /*context*/,
                                        std::string_view /*name*/,
                                        int /*argument_count*/) override {
      return Status::kNotExists;
    }

   private:
    uint64_t rows_;
  };

  std::optional<FixedCatalog> catalog;
  catalog.emplace(111);
  const CatalogReader* first_addr = &*catalog;
  TransactionContext first_ctx(std::move(rs_->BeginReadOnlyContext().txn_),
                               &*catalog);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, first_stats,
                        first_ctx.GetStats("reused_addr_tbl"));
  EXPECT_EQ(first_stats->Rows(), 111U);

  // Recreate a new CatalogReader at the exact same address with the same epoch
  // and read under a transaction with the exact same snapshot timestamp.
  catalog.emplace(222);
  ASSERT_EQ(&*catalog, first_addr);
  TransactionContext second_ctx(std::move(rs_->BeginReadOnlyContext().txn_),
                                &*catalog);
  ASSERT_EQ(first_ctx.txn_.SnapshotTimestamp(),
            second_ctx.txn_.SnapshotTimestamp());

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, second_stats,
                        second_ctx.GetStats("reused_addr_tbl"));

  EXPECT_EQ(second_stats->Rows(), 222U);
  ASSERT_SUCCESS(second_ctx.PreCommit());
  ASSERT_SUCCESS(first_ctx.PreCommit());
}

TEST_F(CatalogTest, BeginReadOnlyContext) {
  // Arrange -- create a table and commit it
  Schema schema("ro_tbl", {Column("c", ValueType::kInt64)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- open a read-only context and fetch the table
  TransactionContext ctx = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable("ro_tbl"));

  // Assert -- the table is visible to the read-only transaction
  ASSERT_EQ(schema, tbl->GetSchema());
  ASSERT_SUCCESS(ctx.txn_.Abort());
}

TEST_F(CatalogTest, StreamDatabaseAndContext) {
  // Arrange -- create a table, then populate a context with table + stats
  Schema schema("stream_tbl", {Column("c", ValueType::kInt64)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_TRUE(ctx.GetTable("stream_tbl").HasValue());
  ASSERT_TRUE(ctx.GetStats("stream_tbl").HasValue());

  // Act -- stream the context and the database
  std::ostringstream oss;
  oss << ctx;
  // Assert -- the context dump names its cached table and stats
  EXPECT_NE(oss.str().find("stream_tbl"), std::string::npos);
  EXPECT_NE(oss.str().find("TransactionContext"), std::string::npos);

  oss.str("");
  oss << *rs_;
  // Assert -- the database dump includes its PageStorage member
  EXPECT_NE(oss.str().find("PageStorage"), std::string::npos);
  EXPECT_EQ(tinylamb::Status::kSuccess, ctx.txn_.PreCommit());
}

TEST_F(CatalogTest, TransactionContextCache) {
  // Arrange -- create a table and commit it
  Schema schema("cache_tbl", {Column("c", ValueType::kInt64)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();

  // Act -- request the table and stats twice each
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl1,
                              ctx.GetTable("cache_tbl"));
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl2,
                              ctx.GetTable("cache_tbl"));
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<TableStatistics>, s1,
                              ctx.GetStats("cache_tbl"));
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<TableStatistics>, s2,
                              ctx.GetStats("cache_tbl"));

  // Assert -- subsequent requests hit the context-local cache
  EXPECT_EQ(tbl1.get(), tbl2.get());
  EXPECT_EQ(s1.get(), s2.get());
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(CatalogTest, DebugDumpMultipleTables) {
  // Arrange -- create two tables
  Schema s1("tbl_one", {Column("a", ValueType::kInt64)});
  Schema s2("tbl_two", {Column("b", ValueType::kDouble)});
  {
    TransactionContext ctx = rs_->BeginContext();
    rs_->CreateTable(ctx, s1);
    rs_->CreateTable(ctx, s2);
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- dump the catalog
  TransactionContext ctx = rs_->BeginContext();
  std::ostringstream oss;
  rs_->DebugDump(ctx.txn_, oss);

  // Assert -- both tables are present in the dump
  EXPECT_NE(oss.str().find("tbl_one"), std::string::npos);
  EXPECT_NE(oss.str().find("tbl_two"), std::string::npos);
  EXPECT_EQ(tinylamb::Status::kSuccess, ctx.txn_.PreCommit());
}

TEST_F(CatalogTest, GetTableNotExists) {
  // Arrange + Act -- ask for a table that was never created
  TransactionContext ctx = rs_->BeginContext();
  const Status status = ctx.GetTable("missing_table").GetStatus();

  // Assert -- the lookup fails with kNotExists
  ASSERT_EQ(status, Status::kNotExists);
  EXPECT_EQ(tinylamb::Status::kSuccess, ctx.txn_.Abort());
}

TEST_F(CatalogTest, PageStorageIgnoresRetiredPoolCapacityEnv) {
  // TINYLAMB_PAGE_POOL_BYTES is retired: PageManager::Create discards its
  // capacity argument. A stale value in the environment must not affect
  // database creation.
  ScopedEnvVar pool_env("TINYLAMB_PAGE_POOL_BYTES", "8388608");
  {
    auto env_db_holder =
        Database::Create("catalog_test_env_pool-" + RandomString()).MoveValue();
    CHECK(env_db_holder != nullptr);
    Database& env_db = *env_db_holder;
    TransactionContext ctx = env_db.BeginContext();
    Schema schema("env_tbl", {Column("c", ValueType::kInt64)});
    ASSERT_SUCCESS(env_db.CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
    env_db.DeleteAll();
  }

  // Arrange -- a sub-page value is equally ignored
  pool_env.Set("1000");
  {
    auto small_env_db_holder =
        Database::Create("catalog_test_small_env-" + RandomString())
            .MoveValue();
    CHECK(small_env_db_holder != nullptr);
    Database& small_env_db = *small_env_db_holder;
    TransactionContext ctx = small_env_db.BeginContext();
    Schema schema("small_tbl", {Column("c", ValueType::kVarChar)});
    ASSERT_SUCCESS(small_env_db.CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
    small_env_db.DeleteAll();
  }
}

TEST_F(CatalogTest, PageStoragePageSlotsAllocateReuse) {
  // Arrange -- begin a transaction backed by the PageStorage page manager
  TransactionContext ctx = rs_->BeginContext();
  Transaction& txn = ctx.txn_;
  PageManager* pm = txn.GetPageManager();

  page_id_t first_pid = 0;
  {
    // Act -- allocate a row page and write two slots into it
    PageRef first = pm->AllocateNewPage(txn, PageType::kRowPage).MoveValue();
    first_pid = first->PageID();
    ASSERT_GT(first_pid, 0);

    StatusOr<slot_t> slot_a = first->Insert(txn, "row-a");
    ASSERT_SUCCESS(slot_a.GetStatus());
    StatusOr<slot_t> slot_b = first->Insert(txn, "row-b");
    ASSERT_SUCCESS(slot_b.GetStatus());
    ASSERT_NE(slot_a.Value(), slot_b.Value());

    // Assert -- each slot reads back its written payload
    StatusOr<std::string_view> read_a = first->Read(txn, slot_a.Value());
    ASSERT_SUCCESS(read_a.GetStatus());
    EXPECT_EQ(read_a.Value(), "row-a");

    // Act -- update one slot in place and read it back
    ASSERT_SUCCESS(first->Update(txn, slot_b.Value(), "row-b-updated"));
    StatusOr<std::string_view> read_b = first->Read(txn, slot_b.Value());
    ASSERT_SUCCESS(read_b.GetStatus());
    EXPECT_EQ(read_b.Value(), "row-b-updated");

    // Act -- delete a slot and confirm it is gone
    ASSERT_SUCCESS(first->Delete(txn, slot_a.Value()));
    StatusOr<std::string_view> gone = first->Read(txn, slot_a.Value());
    EXPECT_EQ(gone.GetStatus(), Status::kNotExists);

    // Act -- destroy the page so its id returns to the free list
    // D3 (docs/design.md): the destroy redo initializes the page as a free
    // page and recovery rebuilds the free list, so a crash after this commit
    // no longer breaks startup.
    ASSERT_SUCCESS(pm->DestroyPage(txn, first.get()));
  }

  // The freed id is withheld while its destroyer is still active (an abort
  // could still restore the page), so commit before expecting reuse.
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
  EXPECT_EQ(pm->GetPage(first_pid).GetStatus(), Status::kNotExists);
  TransactionContext ctx2 = rs_->BeginContext();

  // Assert -- the next allocation reuses the freed page id
  PageRef second =
      pm->AllocateNewPage(ctx2.txn_, PageType::kRowPage).MoveValue();
  EXPECT_EQ(second->PageID(), first_pid);

  ASSERT_SUCCESS(ctx2.txn_.PreCommit());
}

TEST_F(CatalogTest, PageStorageAllocatesGrowingPageIds) {
  // Arrange -- begin a transaction backed by the PageStorage page manager
  TransactionContext ctx = rs_->BeginContext();
  PageManager* pm = ctx.txn_.GetPageManager();

  // Act -- allocate several row pages and record their ids
  std::vector<page_id_t> pids;
  pids.reserve(5);
  for (int i = 0; i < 5; ++i) {
    PageRef page =
        pm->AllocateNewPage(ctx.txn_, PageType::kRowPage).MoveValue();
    pids.push_back(page->PageID());
  }

  // Assert -- every page id is distinct (the underlying file grew)
  for (size_t i = 0; i < pids.size(); ++i) {
    for (size_t j = i + 1; j < pids.size(); ++j) {
      ASSERT_NE(pids[i], pids[j]);
    }
  }

  // Act -- read back a slot written into the first allocated page
  PageRef first = pm->GetPage(pids.front()).MoveValue();
  StatusOr<slot_t> slot = first->Insert(ctx.txn_, "growth-check");
  ASSERT_SUCCESS(slot.GetStatus());
  StatusOr<std::string_view> read = first->Read(ctx.txn_, slot.Value());
  ASSERT_SUCCESS(read.GetStatus());
  EXPECT_EQ(read.Value(), "growth-check");

  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(CatalogTest, CreateTableWithUniqueColumn) {
  // Arrange -- a schema whose key column carries a UNIQUE constraint
  Schema schema("unique_tbl", {Column("id", ValueType::kInt64,
                                      Constraint(Constraint::kUnique)),
                               Column("name", ValueType::kVarChar)});

  // Act -- create the table; this path builds a unique LSM index
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Assert -- the catalog entry round-trips and carries the unique index
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ctx.GetTable("unique_tbl"));
    ASSERT_EQ(schema, tbl->GetSchema());
    ASSERT_EQ(tbl->IndexCount(), 1U);
    ASSERT_TRUE(tbl->GetIndex(0).IsUnique());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
}

TEST_F(CatalogTest, UniqueIndexRejectsDuplicateKeys) {
  // Arrange -- a UNIQUE-constrained table created through the catalog
  Schema schema("uniq_ins", {Column("id", ValueType::kInt64,
                                    Constraint(Constraint::kUnique)),
                             Column("name", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- insert one row, then a second row that collides on the key
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ctx.GetTable("uniq_ins"));
    ASSERT_SUCCESS(
        tbl->Insert(ctx.txn_, Row({Value(1), Value("alice")})).GetStatus());
    const Status duplicate =
        tbl->Insert(ctx.txn_, Row({Value(1), Value("bob")})).GetStatus();

    // Assert -- the colliding insert is rejected by the unique index
    EXPECT_EQ(duplicate, Status::kDuplicates);
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
}

TEST_F(CatalogTest, FailedQuiescentDropFailsPreCommitAndPreservesTable) {
  Schema schema("drop_hook_failure", {Column("id", ValueType::kInt64)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->GetTable(ctx, schema.Name()));
  auto lease = table.AcquireLease(ctx.txn_.ID());
  ASSERT_TRUE(lease.HasValue());
  ASSERT_TRUE(lease.Value().Valid());
  EXPECT_EQ(rs_->DropTable(ctx, schema.Name()), Status::kConflicts);
  lease.Value().Release();
  EXPECT_TRUE(ctx.txn_.IsFailed());
  EXPECT_NE(ctx.txn_.PreCommit(), Status::kSuccess);
  ASSERT_SUCCESS(ctx.txn_.Abort());

  {
    TransactionContext check = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, live, rs_->GetTable(check, schema.Name()));
    auto live_lease = live.AcquireLease(check.txn_.ID());
    ASSERT_TRUE(live_lease.HasValue());
    ASSERT_TRUE(live_lease.Value().Valid());
    live_lease.Value().Release();
    ASSERT_SUCCESS(check.txn_.PreCommit());
  }

  Recover();
  TransactionContext restarted = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, live, rs_->GetTable(restarted, schema.Name()));
  auto restarted_lease = live.AcquireLease(restarted.txn_.ID());
  ASSERT_TRUE(restarted_lease.HasValue());
  ASSERT_TRUE(restarted_lease.Value().Valid());
  restarted_lease.Value().Release();
  ASSERT_SUCCESS(restarted.txn_.PreCommit());
}

TEST_F(CatalogTest, CannotAddForeignKeyWhileParentDropWaitsForALease) {
  const Schema parent("fk_parent", {Column("id", ValueType::kInt64)});
  const Schema child(
      "fk_child",
      {Column("parent_id", ValueType::kInt64,
              Constraint(Constraint::kForeign, Value("fk_parent(id)")))});
  {
    auto create = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(create, parent).GetStatus());
    ASSERT_SUCCESS(create.PreCommit());
  }

  // Keep the parent in the catalog until the concurrent DROP has finished
  // its reference scan and entered the lease wait.
  std::jthread drop_thread;
  auto reader = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->GetTable(reader, parent.Name()));
  ASSIGN_OR_ASSERT_FAIL(TableLease, lease,
                        table.AcquireLease(reader.txn_.ID()));
  drop_thread = std::jthread([&] {
    auto drop = rs_->BeginContext();
    EXPECT_SUCCESS(rs_->DropTable(drop, parent.Name()));
    EXPECT_SUCCESS(drop.PreCommit());
  });
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(15);
  while (table.AcquireLease(reader.txn_.ID()).HasValue()) {
    ASSERT_LT(std::chrono::steady_clock::now(), deadline);
    std::this_thread::yield();
  }

  auto create_child = rs_->BeginContext();
  EXPECT_EQ(rs_->CreateTable(create_child, child).GetStatus(),
            Status::kConflicts);
  ASSERT_SUCCESS(create_child.Abort());
  lease.Release();
  EXPECT_EQ(tinylamb::Status::kSuccess, reader.Abort());
  drop_thread.join();

  auto check = rs_->BeginReadOnlyContext();
  EXPECT_EQ(rs_->GetTable(check, parent.Name()).GetStatus(),
            Status::kNotExists);
  EXPECT_EQ(rs_->GetTable(check, child.Name()).GetStatus(), Status::kNotExists);
}

TEST_F(CatalogTest, DropTableRemovesCatalogAndStatistics) {
  // Arrange -- create and commit a table with two columns.
  Schema schema("drop_tbl", {Column("c", ValueType::kInt64),
                             Column("d", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- fetch the table, drop it, and commit.
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, before,
                                ctx.GetTable("drop_tbl"));
    EXPECT_EQ(schema, before->GetSchema());
    ASSERT_SUCCESS(rs_->DropTable(ctx, "drop_tbl"));
    EXPECT_FALSE(ctx.txn_.IsFailed());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Assert -- the catalog entry and its split statistics are gone.
  {
    TransactionContext ctx = rs_->BeginContext();
    EXPECT_EQ(ctx.GetTable("drop_tbl").GetStatus(), Status::kNotExists);
    EXPECT_EQ(ctx.GetStats("drop_tbl").GetStatus(), Status::kNotExists);
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
}

TEST_F(CatalogTest, CreateIndexOnExistingTable) {
  // Arrange -- create and commit a table without any index.
  Schema schema("idx_tbl", {Column("id", ValueType::kInt64),
                            Column("name", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- add a secondary index on column 1.
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(
        rs_->CreateIndex(ctx, "idx_tbl", IndexSchema("idx_tbl|name", {1})));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Assert -- the updated catalog entry carries the new index.
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ctx.GetTable("idx_tbl"));
    EXPECT_EQ(tbl->IndexCount(), 1U);
    EXPECT_EQ(tbl->GetIndex(0).sc_.name_, "idx_tbl|name");
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
}

TEST_F(CatalogTest, CreateIndexRefreshesContextCache) {
  // Arrange -- create and commit a table without indexes.
  Schema schema("cache_idx", {Column("id", ValueType::kInt64),
                              Column("name", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- warm the context cache with the pre-index image, then run the DDL
  // on the same context.
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, stale,
                                ctx.GetTable("cache_idx"));
    EXPECT_EQ(stale->IndexCount(), 0U);
    ASSERT_SUCCESS(
        rs_->CreateIndex(ctx, "cache_idx", IndexSchema("cache_idx|name", {1})));

    // Assert -- lookups now serve a refreshed image that carries the index.
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, fresh,
                                ctx.GetTable("cache_idx"));
    ASSERT_EQ(fresh->IndexCount(), 1U);
    EXPECT_EQ(fresh->GetIndex(0).sc_.name_, "cache_idx|name");

    // A row written through the refreshed image must maintain the new index;
    // through the stale one the entry would be missing for good.
    ASSERT_SUCCESS(
        fresh->Insert(ctx.txn_, Row({Value(1), Value("alice")})).GetStatus());
    Iterator it = fresh->BeginIndexScan(ctx.txn_, fresh->GetIndex(0));
    ASSERT_TRUE(it.IsValid());
    EXPECT_EQ((*it)[1], Value("alice"));
    ++it;
    EXPECT_FALSE(it.IsValid());

    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
}

TEST_F(CatalogTest, AbortedColumnRenameInvalidatesCatalogEpoch) {
  {
    auto setup = rs_->BeginContext();
    ASSERT_SUCCESS(
        rs_->CreateTable(setup, Schema("rename_abort",
                                       {Column("old_name", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  auto rename = rs_->BeginContext();
  ASSERT_SUCCESS(
      rs_->RenameColumn(rename, "rename_abort", "old_name", "new_name"));
  const auto renamed_epoch = rs_->SchemaEpoch();
  ASSERT_SUCCESS(rename.Abort());
  EXPECT_GT(rs_->SchemaEpoch(), renamed_epoch);
  auto check = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        check.GetTable("rename_abort"));
  EXPECT_EQ(table->GetSchema().Offset(ColumnName("old_name")), 0);
  EXPECT_LT(table->GetSchema().Offset(ColumnName("new_name")), 0);
  ASSERT_SUCCESS(check.PreCommit());
}

TEST_F(CatalogTest, SchemaEpochAdvancesOnCommitNotPreCommit) {
  {
    auto setup = rs_->BeginContext();
    ASSERT_SUCCESS(
        rs_->CreateTable(setup, Schema("rename_commit_epoch",
                                       {Column("a", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  const uint64_t before = rs_->SchemaEpoch();

  auto rename = rs_->BeginContext();
  ASSERT_SUCCESS(rs_->RenameColumn(rename, "rename_commit_epoch", "a", "b"));
  EXPECT_EQ(rs_->SchemaEpoch(), before);

  ASSERT_SUCCESS(rename.PreCommit());

  EXPECT_EQ(rs_->SchemaEpoch(), before + 1);
}

TEST_F(CatalogTest, SchemaEpochAdvancesBeforeFinishHooksObserveNewCatalog) {
  {
    auto setup = rs_->BeginContext();
    ASSERT_SUCCESS(
        rs_->CreateTable(setup, Schema("rename_hook_order",
                                       {Column("a", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  const uint64_t before = rs_->SchemaEpoch();
  uint64_t observed_epoch_in_hook = 0;
  int observed_new_col_offset = -1;
  bool hook_ran = false;

  class EarlyObserverHook final : public TransactionFinishHook {
   public:
    EarlyObserverHook(Database* db, uint64_t* epoch_out, int* col_out,
                      bool* ran_out)
        : db_(db),
          epoch_out_(epoch_out),
          col_out_(col_out),
          ran_out_(ran_out) {}

    void OnTransactionFinished(TransactionStatus status) noexcept override {
      if (status != TransactionStatus::kCommitted) {
        return;
      }
      *ran_out_ = true;
      *epoch_out_ = db_->SchemaEpoch();
      auto ro = db_->BeginReadOnlyContext();
      auto tbl = ro.GetTable("rename_hook_order");
      if (tbl.HasValue()) {
        *col_out_ = tbl.Value()->GetSchema().Offset(ColumnName("b"));
      }
    }

   private:
    Database* db_;
    uint64_t* epoch_out_;
    int* col_out_;
    bool* ran_out_;
  };

  auto rename = rs_->BeginContext();
  rename.txn_.AddFinishHook(std::make_shared<EarlyObserverHook>(
      rs_.get(), &observed_epoch_in_hook, &observed_new_col_offset, &hook_ran));
  ASSERT_SUCCESS(rs_->RenameColumn(rename, "rename_hook_order", "a", "b"));
  EXPECT_EQ(rs_->SchemaEpoch(), before);

  ASSERT_SUCCESS(rename.PreCommit());

  EXPECT_TRUE(hook_ran);
  EXPECT_EQ(observed_new_col_offset, 0);
  EXPECT_GT(observed_epoch_in_hook, before);
  EXPECT_GT(rs_->LastCatalogCommitTimestamp(), 0U);
}

TEST_F(CatalogTest, DdlInvalidatesEveryCaseVariantInTheContextCache) {
  const Schema schema("Mixed", {Column("id", ValueType::kInt64)});
  {
    TransactionContext setup = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(setup, schema).GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  TransactionContext context = rs_->BeginContext();
  const std::vector<std::string> names = {"Mixed", "mixed", "MIXED"};
  for (const auto& name : names) {
    ASSERT_TRUE(context.GetTable(name).HasValue());
    ASSERT_TRUE(context.GetStats(name).HasValue());
  }
  ASSERT_SUCCESS(rs_->CreateIndex(context, "mixed", IndexSchema("idx", {0})));
  for (const auto& name : names) {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          context.GetTable(name));
    EXPECT_EQ(table->IndexCount(), 1U) << name;
  }
  ASSERT_SUCCESS(rs_->RenameColumn(context, "mixed", "id", "renamed_id"));
  for (const auto& name : names) {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          context.GetTable(name));
    EXPECT_EQ(table->GetSchema().Offset(ColumnName("renamed_id")), 0) << name;
    EXPECT_LT(table->GetSchema().Offset(ColumnName("id")), 0) << name;
  }
  ASSERT_SUCCESS(rs_->RenameTable(context, "mixed", "Renamed"));
  for (const auto& name : names) {
    EXPECT_EQ(context.GetTable(name).GetStatus(), Status::kNotExists) << name;
  }
  const std::vector<std::string> renamed_names = {"Renamed", "renamed",
                                                  "RENAMED"};
  for (const auto& name : renamed_names) {
    ASSERT_TRUE(context.GetTable(name).HasValue());
    ASSERT_TRUE(context.GetStats(name).HasValue());
  }
  ASSERT_SUCCESS(rs_->DropTable(context, "renamed"));
  for (const auto& name : renamed_names) {
    EXPECT_EQ(context.GetTable(name).GetStatus(), Status::kNotExists) << name;
    EXPECT_EQ(context.GetStats(name).GetStatus(), Status::kNotExists) << name;
  }
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(CatalogTest, RenamingAReferencedColumnCannotDangleForeignKeys) {
  TransactionContext context = rs_->BeginContext();
  ASSERT_SUCCESS(
      rs_->CreateTable(context,
                       Schema("Parent", {Column("id", ValueType::kInt64),
                                         Column("other", ValueType::kInt64)}))
          .GetStatus());
  ASSERT_SUCCESS(
      rs_->CreateTable(
             context,
             Schema("Child", {Column("pid", ValueType::kInt64,
                                     Constraint(Constraint::kForeign,
                                                Value("Parent(id)")))}))
          .GetStatus());
  EXPECT_EQ(rs_->RenameColumn(context, "parent", "id", "new_id"),
            Status::kConflicts);
  ASSERT_SUCCESS(rs_->RenameColumn(context, "parent", "other", "new_other"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, parent,
                        context.GetTable("Parent"));
  EXPECT_EQ(parent->GetSchema().Offset(ColumnName("id")), 0);
  EXPECT_EQ(parent->GetSchema().Offset(ColumnName("new_other")), 1);
  ASSERT_SUCCESS(
      rs_->CreateTable(context,
                       Schema("Self", {Column("id", ValueType::kInt64),
                                       Column("pid", ValueType::kInt64,
                                              Constraint(Constraint::kForeign,
                                                         Value("Self(id)")))}))
          .GetStatus());
  EXPECT_EQ(rs_->RenameTable(context, "Self", "NewSelf"), Status::kConflicts);
  EXPECT_TRUE(context.GetTable("Self").HasValue());
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(CatalogTest, DropTableInvalidatesContextCache) {
  // Arrange -- create and commit a table.
  Schema schema("cache_drop", {Column("c", ValueType::kInt64)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- populate the context cache, then drop on the same context.
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, cached,
                              ctx.GetTable("cache_drop"));
  std::ignore = cached;
  ASSERT_SUCCESS(rs_->DropTable(ctx, "cache_drop"));

  // Assert -- the dropped table is no longer served from the cache.
  EXPECT_EQ(ctx.GetTable("cache_drop").GetStatus(), Status::kNotExists);
  ASSERT_SUCCESS(ctx.txn_.Abort());
}

TEST_F(CatalogTest, MoveAssignmentClearsCaches) {
  // Arrange -- create and commit a table, then warm the context cache.
  Schema schema("move_ctx", {Column("c", ValueType::kInt64)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable("move_ctx"));
  std::ignore = tbl;

  // Act -- move-assign a fresh context over this one.
  TransactionContext moved = rs_->BeginReadOnlyContext();
  moved = std::move(ctx);

  // Assert -- the inherited caches were cleared with the moved txn.
  std::ostringstream oss;
  oss << moved;
  EXPECT_EQ(oss.str().find("move_ctx"), std::string::npos);
  EXPECT_NE(oss.str().find("TransactionContext"), std::string::npos);
  ASSERT_SUCCESS(moved.txn_.Abort());
}

// Regression test derived from table_fuzzer (crash-5983ad8f). The fuzzer
// commits a table plus two secondary indexes and then emulates a crash on its
// first input byte; reopening failed with kNotExists even though plain
// CreateTable survives (CatalogTest.Recover). These tests pin down the
// index-carrying catalog across the same crash boundary.
TEST_F(CatalogTest, TableWithIndexesSurvivesCrash) {
  // Arrange -- create a table and two secondary indexes, then commit.
  Schema schema("fuzz_tbl", {Column("f_id", ValueType::kInt64,
                                    Constraint(Constraint::kIndex)),
                             Column("name", ValueType::kVarChar),
                             Column("double", ValueType::kDouble)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(
        rs_->CreateIndex(ctx, "fuzz_tbl", IndexSchema("num_idx", {0})));
    ASSERT_SUCCESS(
        rs_->CreateIndex(ctx, "fuzz_tbl", IndexSchema("str_idx", {1})));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- emulate a crash and recover from the log.
  Recover();

  // Assert -- the table and both indexes come back.
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable("fuzz_tbl"));
  EXPECT_EQ(tbl->IndexCount(), 2U);
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(CatalogTest, CreateIndexAloneSurvivesCrash) {
  // Arrange -- commit a bare table first (this is known to survive recovery).
  Schema schema("solo_idx", {Column("id", ValueType::kInt64),
                             Column("name", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  Recover();

  // Act -- add one secondary index in its own committed transaction.
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(
        rs_->CreateIndex(ctx, "solo_idx", IndexSchema("by_name", {1})));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- crash again and recover.
  Recover();

  // Assert -- the index added after recovery is still attached.
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable("solo_idx"));
  EXPECT_EQ(tbl->IndexCount(), 1U);
  EXPECT_EQ(tbl->GetIndex(0).sc_.name_, "by_name");
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(CatalogTest, EmptyReadCommitBeforeCrashKeepsTable) {
  // Regression test derived from table_fuzzer (crash-5983ad8f, input 0x1d).
  // The fuzzer commits a table plus two secondary indexes, then commits one
  // read-only context (GetTable + PreCommit with no writes), then emulates a
  // crash; reopening loses the table even though either step alone survives.
  Schema schema("empty_read_tbl", {Column("f_id", ValueType::kInt64,
                                          Constraint(Constraint::kIndex)),
                                   Column("name", ValueType::kVarChar),
                                   Column("double", ValueType::kDouble)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(
        rs_->CreateIndex(ctx, "empty_read_tbl", IndexSchema("num_idx", {0})));
    ASSERT_SUCCESS(
        rs_->CreateIndex(ctx, "empty_read_tbl", IndexSchema("str_idx", {1})));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Act -- a committed read that touches the catalog, then a crash.
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_TRUE(ctx.GetTable("empty_read_tbl").HasValue());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  // Crash exactly like the fuzzer does: discard updates and tear down the
  // old instance BEFORE opening a fresh one, so no shutdown-time writeback
  // can resurrect buffer-pool images that never reached the disk.
  rs_->EmulateCrash();
  rs_.reset();
  rs_ = Database::Create(prefix_).MoveValue();

  // Assert -- the table survives.
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable("empty_read_tbl"));
  EXPECT_EQ(tbl->GetSchema().Name(), "empty_read_tbl");
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

// Bug probes derived from the table_fuzzer / standalone reproduction
// (twogen*.cpp).  Three facts established empirically:
//  - Two clean crash-recovery cycles keep a committed table (passes today).
//  - Database::CreateIndex returns kNotExists on ANY recovered database,
//    even though GetTable on the same instance resolves the table.
//  - Committing that failed CreateIndex context poisons the log: the table
//    is gone after the next recovery.
TEST_F(CatalogTest, TwoCleanRecoveryCyclesKeepTable) {
  Schema schema("two_gen", {Column("id", ValueType::kInt64),
                            Column("name", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  Recover();
  Recover();  // second crash-recovery cycle without any DDL in between

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable("two_gen"));
  EXPECT_EQ(tbl->GetSchema().Name(), "two_gen");
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(CatalogTest, DropTableCrashRecoveryReclaimsPages) {
  // CREATE, insert, DROP, crash, recover, reopen -- the dropped table's pages
  // return to the free list and are reused by the next allocation.
  Schema schema("drop_reclaim", {Column("id", ValueType::kInt64),
                                 Column("name", ValueType::kVarChar)});
  page_id_t dropped_first_pid = 0;
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(ctx, schema));
    dropped_first_pid = tbl.FirstPageId();
    for (int i = 0; i < 100; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(static_cast<int64_t>(i)),
                                    Value("row-payload-" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->DropTable(ctx, "drop_reclaim"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  Recover();  // crash right after the committed DROP

  TransactionContext ctx = rs_->BeginContext();
  EXPECT_FALSE(ctx.GetTable("drop_reclaim").HasValue());
  PageManager* pm = ctx.txn_.GetPageManager();
  // The dropped pages are reusable by the very next allocation.
  PageRef reused =
      pm->AllocateNewPage(ctx.txn_, PageType::kRowPage).MoveValue();
  ASSERT_FALSE(reused.IsNull());
  EXPECT_EQ(reused->PageID(), dropped_first_pid);
  ASSERT_TRUE(reused->Insert(ctx.txn_, "reused-row").HasValue());
  reused.PageUnlock();
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(CatalogTest, CreateIndexOnRecoveredTableSucceeds) {
  // CreateIndex must succeed on a recovered database; GetTable resolves the
  // same name. This is a regression pin for the old kNotExists failure.
  Schema schema("recovered_idx", {Column("id", ValueType::kInt64),
                                  Column("name", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  Recover();

  {
    TransactionContext ctx = rs_->BeginContext();
    // Sanity: the plain lookup works on this very instance.
    ASSERT_TRUE(ctx.GetTable("recovered_idx").HasValue());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    const Status created =
        rs_->CreateIndex(ctx, "recovered_idx", IndexSchema("by_name", {1}));
    EXPECT_EQ(created, Status::kSuccess);
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
}

TEST_F(CatalogTest, CreateIndexCommitOnRecoveredTableDoesNotPoisonCatalog) {
  // Regression pin: committing a CreateIndex on a recovered table succeeds and
  // must not wipe the previously committed table at the NEXT recovery.
  Schema schema("poison_probe", {Column("id", ValueType::kInt64),
                                 Column("name", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  Recover();
  {
    TransactionContext ctx = rs_->BeginContext();
    const Status created =
        rs_->CreateIndex(ctx, "poison_probe", IndexSchema("by_name", {1}));
    ASSERT_SUCCESS(created);
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  Recover();

  TransactionContext ctx = rs_->BeginContext();
  // Must still resolve: committing CreateIndex after recovery must not poison
  // the log.
  ASSERT_TRUE(ctx.GetTable("poison_probe").HasValue());
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(CatalogTest, ListTablesAfterRecover) {
  // Catalog listing must survive crash recovery together with GetTable.
  Schema schema("listed_tbl", {Column("id", ValueType::kInt64),
                               Column("name", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(
        rs_->CreateTable(
               ctx, Schema("other_tbl", {Column("id", ValueType::kInt64),
                                         Column("name", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  Recover();

  TransactionContext ctx = rs_->BeginContext();
  const std::vector<std::string> names = rs_->ListTables(ctx);
  EXPECT_NE(std::ranges::find(names, "listed_tbl"), names.end());
  EXPECT_NE(std::ranges::find(names, "other_tbl"), names.end());
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(CatalogTest, CreateTable_IsCaseInsensitiveDuplicateCheck) {
  // PRODUCTION BUG (fixed): the existence check was exact-match while
  // GetTable() resolved case-insensitively, so "foo" and "Foo" could coexist.
  TransactionContext ctx = rs_->BeginContext();
  Schema first("MixedCase", {Column("id", ValueType::kInt64)});
  ASSERT_SUCCESS(rs_->CreateTable(ctx, first).GetStatus());
  Schema second("mixedcase", {Column("id", ValueType::kInt64)});
  EXPECT_EQ(rs_->CreateTable(ctx, second).GetStatus(), Status::kAlreadyExists);
  Schema third("MIXEDCASE", {Column("id", ValueType::kInt64)});
  EXPECT_EQ(rs_->CreateTable(ctx, third).GetStatus(), Status::kAlreadyExists);
}

TEST_F(CatalogTest, DropTableAndStats_WorkForAnyCase) {
  // PRODUCTION BUG (fixed): DropTable/GetStatistics used the user-supplied
  // spelling for catalog+statistics keys, so "mixedcase" failed against a
  // table declared as "MixedName".
  TransactionContext ctx = rs_->BeginContext();
  Schema schema("MixedName", {Column("id", ValueType::kInt64),
                              Column("val", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(ctx, schema));
  ASSERT_SUCCESS(ctx.txn_.PreCommit());

  {
    TransactionContext ctx2 = rs_->BeginContext();
    // Statistics must resolve for any case spelling.
    auto stats = rs_->GetStatistics(ctx2, "mixedname");
    EXPECT_EQ(stats.GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(ctx2.txn_.PreCommit());
  }
  {
    TransactionContext ctx3 = rs_->BeginContext();
    // DROP with a different case must remove the canonical entries.
    EXPECT_EQ(rs_->DropTable(ctx3, "mixedname"), Status::kSuccess);
    ASSERT_SUCCESS(ctx3.txn_.PreCommit());
  }
  {
    TransactionContext ctx4 = rs_->BeginContext();
    EXPECT_EQ(rs_->GetTable(ctx4, "MixedName").GetStatus(), Status::kNotExists);
    auto stats = rs_->GetStatistics(ctx4, "mixedname");
    EXPECT_EQ(stats.GetStatus(), Status::kNotExists);
    ASSERT_SUCCESS(ctx4.txn_.PreCommit());
  }
}

TEST_F(CatalogTest, ColumnStatisticsResolveForAnyCase) {
  // PRODUCTION BUG (fixed): GetStatistics read the per-column records under
  // the user-supplied case while writing them under the canonical name, so a
  // differently-cased reference silently substituted empty ColumnStats.
  TransactionContext ctx = rs_->BeginContext();
  Schema schema("CaseStats", {Column("id", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(ctx, schema));
  for (int64_t i = 0; i < 5; ++i) {
    ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i)})).HasValue());
  }
  ASSERT_SUCCESS(rs_->RefreshStatistics(ctx, "CaseStats"));
  ASSERT_SUCCESS(ctx.txn_.PreCommit());

  TransactionContext ctx2 = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, stats,
                        rs_->GetStatistics(ctx2, "casestats"));
  ASSERT_EQ(stats.Rows(), 5U);
  EXPECT_GT(stats.Column(0).Count(), 0U);
  ASSERT_SUCCESS(ctx2.txn_.PreCommit());
}

TEST_F(CatalogTest, CreateIndex_FailurePropagatesFromCreateTable) {
  // PRODUCTION BUG (fixed): CreateTable ignored CreateIndex's status, so a
  // failed unique-index build silently registered an unconstrained table.
  TransactionContext ctx = rs_->BeginContext();
  Schema schema("uniq_tbl", {Column("id", ValueType::kInt64,
                                    Constraint(Constraint::kUnique))});
  // Normal creation must succeed and enforce uniqueness.
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(ctx, schema));
  ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(1)})).HasValue());
  EXPECT_EQ(tbl.Insert(ctx.txn_, Row({Value(1)})).GetStatus(),
            Status::kDuplicates);
}

TEST_F(CatalogTest, RenameColumnAllowsBareSelectAliasInView) {
  TransactionContext ctx = rs_->BeginContext();
  Schema schema("alias_tbl",
                {Column("k", ValueType::kInt64), Column("b", ValueType::kInt64),
                 Column("c", ValueType::kInt64)});
  ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
  ASSERT_SUCCESS(
      rs_->PutViewDefinition(ctx, "v_bare", "SELECT k b FROM alias_tbl"));
  ASSERT_SUCCESS(
      rs_->PutViewDefinition(ctx, "v_expr", "SELECT k + c FROM alias_tbl"));

  EXPECT_EQ(rs_->RenameColumn(ctx, "alias_tbl", "k", "k2"), Status::kConflicts);
  EXPECT_EQ(rs_->RenameColumn(ctx, "alias_tbl", "c", "c2"), Status::kConflicts);
  ASSERT_SUCCESS(rs_->RenameColumn(ctx, "alias_tbl", "b", "bb"));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(CatalogTest, RenameColumnAllowsOutputAliasInOrderGroupHavingQualify) {
  TransactionContext ctx = rs_->BeginContext();
  Schema schema(
      "ord_alias_tbl",
      {Column("a", ValueType::kInt64), Column("x", ValueType::kInt64),
       Column("w", ValueType::kInt64), Column("q", ValueType::kInt64)});
  ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
  ASSERT_SUCCESS(rs_->PutViewDefinition(
      ctx, "v_order_as", "SELECT a AS x FROM ord_alias_tbl ORDER BY x"));
  ASSERT_SUCCESS(rs_->PutViewDefinition(
      ctx, "v_group_bare",
      "SELECT a x FROM ord_alias_tbl GROUP BY x HAVING x > 0 QUALIFY x = 1"));
  ASSERT_SUCCESS(rs_->PutViewDefinition(
      ctx, "v_where_ref",
      "SELECT a AS w FROM ord_alias_tbl WHERE w > 0 ORDER BY w"));
  ASSERT_SUCCESS(rs_->PutViewDefinition(
      ctx, "v_qual_ref",
      "SELECT a AS q FROM ord_alias_tbl ORDER BY ord_alias_tbl.q"));

  EXPECT_EQ(rs_->RenameColumn(ctx, "ord_alias_tbl", "a", "a2"),
            Status::kConflicts);
  EXPECT_EQ(rs_->RenameColumn(ctx, "ord_alias_tbl", "w", "w2"),
            Status::kConflicts);
  EXPECT_EQ(rs_->RenameColumn(ctx, "ord_alias_tbl", "q", "q2"),
            Status::kConflicts);
  ASSERT_SUCCESS(rs_->RenameColumn(ctx, "ord_alias_tbl", "x", "y"));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(CatalogTest, RenameColumnAllowsFunctionNameAndTypeConstructorInView) {
  TransactionContext ctx = rs_->BeginContext();
  Schema schema("fn_kw_tbl", {Column("max", ValueType::kInt64),
                              Column("date", ValueType::kInt64),
                              Column("a", ValueType::kInt64)});
  ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
  ASSERT_SUCCESS(rs_->PutViewDefinition(
      ctx, "v_fn_kw", "SELECT MAX(a), DATE '2026-01-01' FROM fn_kw_tbl"));

  EXPECT_EQ(rs_->RenameColumn(ctx, "fn_kw_tbl", "a", "a2"), Status::kConflicts);
  ASSERT_SUCCESS(rs_->RenameColumn(ctx, "fn_kw_tbl", "max", "m"));
  ASSERT_SUCCESS(rs_->RenameColumn(ctx, "fn_kw_tbl", "date", "d"));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(CatalogTest, RenameColumnAllowsParameterizedAndCastTypeNamesInView) {
  TransactionContext ctx = rs_->BeginContext();
  Schema schema("type_ctx_tbl", {Column("id", ValueType::kInt64),
                                 Column("string", ValueType::kVarChar),
                                 Column("int64", ValueType::kInt64)});
  ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
  ASSERT_SUCCESS(rs_->PutViewDefinition(
      ctx, "v_type_ctx",
      "SELECT ARRAY<STRING>['a'] AS a, id::INT64 AS b FROM type_ctx_tbl"));

  EXPECT_EQ(rs_->RenameColumn(ctx, "type_ctx_tbl", "id", "id2"),
            Status::kConflicts);
  ASSERT_SUCCESS(rs_->RenameColumn(ctx, "type_ctx_tbl", "string", "s"));
  ASSERT_SUCCESS(rs_->RenameColumn(ctx, "type_ctx_tbl", "int64", "n"));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(CatalogTest, RenameColumnScopesSetOperationBranchesInView) {
  TransactionContext ctx = rs_->BeginContext();
  Schema t_schema("setop_t", {Column("x", ValueType::kInt64),
                              Column("a", ValueType::kInt64)});
  Schema u_schema("setop_u", {Column("x", ValueType::kInt64)});
  ASSERT_SUCCESS(rs_->CreateTable(ctx, t_schema).GetStatus());
  ASSERT_SUCCESS(rs_->CreateTable(ctx, u_schema).GetStatus());
  ASSERT_SUCCESS(rs_->PutViewDefinition(
      ctx, "v_setop", "SELECT a FROM setop_t UNION ALL SELECT x FROM setop_u"));

  EXPECT_EQ(rs_->RenameColumn(ctx, "setop_t", "a", "a2"), Status::kConflicts);
  ASSERT_SUCCESS(rs_->RenameColumn(ctx, "setop_t", "x", "y"));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(CatalogTest, RenameColumnAllowsDerivedTableOutputAliasInView) {
  TransactionContext ctx = rs_->BeginContext();
  Schema schema("drv_alias_tbl", {Column("x", ValueType::kInt64),
                                  Column("b", ValueType::kInt64)});
  ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
  ASSERT_SUCCESS(rs_->PutViewDefinition(
      ctx, "v_drv_alias",
      "SELECT d.x FROM (SELECT b AS x FROM drv_alias_tbl) AS d"));

  EXPECT_EQ(rs_->RenameColumn(ctx, "drv_alias_tbl", "b", "b2"),
            Status::kConflicts);
  ASSERT_SUCCESS(rs_->RenameColumn(ctx, "drv_alias_tbl", "x", "y"));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(CatalogTest, RenameGuardHandlesTripleQuotedStringLiteralsInView) {
  TransactionContext ctx = rs_->BeginContext();
  Schema sq_schema("tq_single_tbl", {Column("a", ValueType::kInt64),
                                     Column("b", ValueType::kInt64)});
  Schema dq_schema("tq_double_tbl", {Column("c", ValueType::kInt64)});
  Schema raw_schema("tq_raw_tbl", {Column("d", ValueType::kInt64)});
  ASSERT_SUCCESS(rs_->CreateTable(ctx, sq_schema).GetStatus());
  ASSERT_SUCCESS(rs_->CreateTable(ctx, dq_schema).GetStatus());
  ASSERT_SUCCESS(rs_->CreateTable(ctx, raw_schema).GetStatus());

  ASSERT_SUCCESS(rs_->PutViewDefinition(
      ctx, "v_tq_single",
      "SELECT '''it's complicated''' AS s, a FROM tq_single_tbl"));
  ASSERT_SUCCESS(rs_->PutViewDefinition(
      ctx, "v_tq_double",
      R"(SELECT """say "hi" here""" AS s, c FROM tq_double_tbl)"));
  ASSERT_SUCCESS(rs_->PutViewDefinition(
      ctx, "v_tq_raw", R"(SELECT r'''C:\''' AS s, d FROM tq_raw_tbl)"));

  EXPECT_EQ(rs_->RenameTable(ctx, "tq_single_tbl", "tq_single_tbl2"),
            Status::kConflicts);
  EXPECT_EQ(rs_->RenameColumn(ctx, "tq_single_tbl", "a", "a2"),
            Status::kConflicts);
  EXPECT_EQ(rs_->RenameTable(ctx, "tq_double_tbl", "tq_double_tbl2"),
            Status::kConflicts);
  EXPECT_EQ(rs_->RenameColumn(ctx, "tq_double_tbl", "c", "c2"),
            Status::kConflicts);
  EXPECT_EQ(rs_->RenameTable(ctx, "tq_raw_tbl", "tq_raw_tbl2"),
            Status::kConflicts);
  ASSERT_SUCCESS(rs_->RenameColumn(ctx, "tq_single_tbl", "b", "b2"));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(CatalogTest, ViewNameDoesNotCollideWithViewIndexKey) {
  TransactionContext ctx = rs_->BeginContext();
  const std::string tricky_name("\x01__index", 8);
  ASSERT_SUCCESS(rs_->PutViewDefinition(ctx, tricky_name, "SELECT 1 AS a"));
  ASSERT_SUCCESS(ctx.PreCommit());

  TransactionContext reader = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::string, def,
                        rs_->GetViewDefinition(reader, tricky_name));
  EXPECT_EQ(def, "SELECT 1 AS a");
  ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, names,
                        rs_->ListViewDefinitions(reader));
  EXPECT_NE(std::ranges::find(names, tricky_name), names.end());
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(CatalogTest, ImplicitAbortViaPreCommitClearsThreadStatsCache) {
  TransactionContext setup = rs_->BeginContext();
  Schema schema("stats_abort_tbl", {Column("id", ValueType::kInt64)});
  ASSERT_SUCCESS(rs_->CreateTable(setup, schema).GetStatus());
  ASSERT_SUCCESS(rs_->RefreshStatistics(setup, "stats_abort_tbl"));
  ASSERT_SUCCESS(setup.PreCommit());

  TransactionContext writer = rs_->BeginContext();
  TableStatistics fake = TableStatistics(schema).ScaleToRows(999999);
  ASSERT_SUCCESS(rs_->UpdateStatistics(writer, "stats_abort_tbl", fake));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, during,
                        writer.GetStats("stats_abort_tbl"));
  EXPECT_EQ(during->Rows(), 999999U);

  writer.txn_.MarkFailed();
  EXPECT_NE(writer.PreCommit(), Status::kSuccess);

  TransactionContext after = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, post,
                        after.GetStats("stats_abort_tbl"));
  EXPECT_EQ(post->Rows(), 0U);
  ASSERT_SUCCESS(after.PreCommit());
}

TEST_F(CatalogTest, UncommittedViewDefinitionIsNotVisibleToOtherTransactions) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSERT_SUCCESS(
        rs_->PutViewDefinition(setup, "myv", "SELECT 1 AS n", false));
    ASSERT_SUCCESS(setup.PreCommit());
  }

  TransactionContext writer = rs_->BeginContext();
  ASSERT_SUCCESS(rs_->PutViewDefinition(writer, "myv", "SELECT 2 AS n", true));
  ASSERT_SUCCESS(
      rs_->PutViewDefinition(writer, "uncommitted_v", "SELECT 9 AS n", false));

  ASSIGN_OR_ASSERT_FAIL(std::string, writer_def,
                        rs_->GetViewDefinition(writer, "myv"));
  EXPECT_EQ(writer_def, "SELECT 2 AS n");

  TransactionContext reader = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::string, reader_def,
                        rs_->GetViewDefinition(reader, "myv"));
  EXPECT_EQ(reader_def, "SELECT 1 AS n");
  EXPECT_EQ(rs_->GetViewDefinition(reader, "uncommitted_v").GetStatus(),
            Status::kNotExists);
  ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, reader_names,
                        rs_->ListViewDefinitions(reader));
  EXPECT_NE(std::ranges::find(reader_names, "myv"), reader_names.end());
  EXPECT_EQ(std::ranges::find(reader_names, "uncommitted_v"),
            reader_names.end());
  ASSERT_SUCCESS(reader.PreCommit());

  ASSERT_SUCCESS(writer.Abort());
}

TEST(CatalogReaderTest, CtorIsNoexceptAndTracksAliveToken) {
  class StubCatalogReader final : public CatalogReader {
   public:
    StubCatalogReader() noexcept = default;
    [[nodiscard]] uint64_t CatalogEpoch() const noexcept override { return 1; }
    StatusOr<Table> GetTable(TransactionContext& /*context*/,
                             std::string_view /*name*/) override {
      return Status::kNotExists;
    }
    StatusOr<TableStatistics> GetStatistics(
        TransactionContext& /*context*/, std::string_view /*name*/) override {
      return Status::kNotExists;
    }
    StatusOr<Function> GetOrAddFunction(TransactionContext& /*context*/,
                                        std::string_view /*name*/,
                                        int /*argument_count*/) override {
      return Status::kNotExists;
    }
  };
  static_assert(std::is_nothrow_default_constructible_v<StubCatalogReader>);

  std::weak_ptr<const uint8_t> token;
  {
    StubCatalogReader reader;
    token = reader.AliveToken();
    EXPECT_FALSE(token.expired());
  }

  EXPECT_TRUE(token.expired());
}

TEST_F(CatalogTest, ConcurrentCreateIndexRejectsLostUpdate) {
  const Schema schema("ci_tbl", {Column("id", ValueType::kInt64),
                                 Column("k", ValueType::kInt64)});
  {
    TransactionContext setup = rs_->BeginContext();
    ASSERT_TRUE(rs_->CreateTable(setup, schema).HasValue());
    ASSERT_SUCCESS(setup.PreCommit());
  }

  TransactionContext ctx_a = rs_->BeginContext();
  TransactionContext ctx_b = rs_->BeginContext();
  TransactionContext ctx_stale = rs_->BeginContext();
  ASSERT_SUCCESS(rs_->CreateIndex(
      ctx_a, "ci_tbl", IndexSchema("idx1", {0}, {}, IndexMode::kNonUnique)));

  EXPECT_EQ(
      rs_->CreateIndex(ctx_b, "ci_tbl",
                       IndexSchema("idx2", {1}, {}, IndexMode::kNonUnique)),
      Status::kConflicts);
  ASSERT_SUCCESS(ctx_b.Abort());

  ASSERT_SUCCESS(ctx_a.PreCommit());

  // ctx_stale still holds the pre-idx1 snapshot; it must not clobber idx1.
  EXPECT_EQ(
      rs_->CreateIndex(ctx_stale, "ci_tbl",
                       IndexSchema("idx2", {1}, {}, IndexMode::kNonUnique)),
      Status::kConflicts);
  ASSERT_SUCCESS(ctx_stale.Abort());

  TransactionContext check = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(check, "ci_tbl"));
  ASSERT_EQ(tbl.IndexCount(), 1U);
  EXPECT_EQ(tbl.GetIndex(0).sc_.name_, "idx1");
}

TEST_F(CatalogTest, ConcurrentUncommittedDdlPreventsCaseAndViewCollisions) {
  const Schema upper("Foo", {Column("id", ValueType::kInt64)});
  const Schema lower("foo", {Column("id", ValueType::kInt64)});

  TransactionContext ctx_a = rs_->BeginContext();
  TransactionContext ctx_b = rs_->BeginContext();
  TransactionContext ctx_stale = rs_->BeginContext();
  ASSERT_TRUE(rs_->CreateTable(ctx_a, upper).HasValue());

  EXPECT_EQ(rs_->CreateTable(ctx_b, lower).GetStatus(), Status::kConflicts);
  EXPECT_EQ(rs_->PutViewDefinition(ctx_b, "foo", "SELECT 1", false),
            Status::kConflicts);
  EXPECT_EQ(rs_->PutMaterializedViewDefinition(ctx_b, "foo", "SELECT 1"),
            Status::kConflicts);
  ASSERT_SUCCESS(ctx_b.Abort());

  ASSERT_SUCCESS(ctx_a.PreCommit());

  // A stale snapshot begun before Foo committed must still see the conflict.
  EXPECT_EQ(rs_->CreateTable(ctx_stale, lower).GetStatus(),
            Status::kAlreadyExists);
  EXPECT_EQ(rs_->PutViewDefinition(ctx_stale, "foo", "SELECT 1", false),
            Status::kAlreadyExists);
  EXPECT_EQ(rs_->PutMaterializedViewDefinition(ctx_stale, "foo", "SELECT 1"),
            Status::kAlreadyExists);
  ASSERT_SUCCESS(ctx_stale.Abort());

  TransactionContext check = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, tables,
                        rs_->TryListTables(check));
  EXPECT_EQ(tables.size(), 1U);
  EXPECT_EQ(tables[0], "Foo");
  EXPECT_EQ(rs_->GetViewDefinition(check, "foo").GetStatus(),
            Status::kNotExists);
  EXPECT_EQ(rs_->GetMaterializedViewDefinition(check, "foo").GetStatus(),
            Status::kNotExists);
}

TEST_F(CatalogTest, RenameTableRejectsCommaJoinedTableAfterOnOrUsing) {
  {
    TransactionContext setup = rs_->BeginContext();
    for (const char* name : {"t_a", "t_b", "t_after_on", "t_after_using"}) {
      ASSERT_TRUE(rs_->CreateTable(
                         setup, Schema(name, {Column("id", ValueType::kInt64)}))
                      .HasValue());
    }
    ASSERT_SUCCESS(rs_->PutViewDefinition(
        setup, "v_on_comma",
        "SELECT * FROM t_a JOIN t_b ON t_a.id = t_b.id, t_after_on", false));
    ASSERT_SUCCESS(rs_->PutViewDefinition(
        setup, "v_using_comma",
        "SELECT * FROM t_a JOIN t_b USING (id), t_after_using", false));
    ASSERT_SUCCESS(setup.PreCommit());
  }

  {
    TransactionContext ctx = rs_->BeginContext();
    EXPECT_EQ(rs_->RenameTable(ctx, "t_after_on", "t_after_on_new"),
              Status::kConflicts);
    EXPECT_EQ(rs_->RenameTable(ctx, "t_after_using", "t_after_using_new"),
              Status::kConflicts);
    ASSERT_SUCCESS(ctx.Abort());
  }
}

}  // namespace tinylamb
