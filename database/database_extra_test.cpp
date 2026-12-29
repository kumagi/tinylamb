/**
 * Copyright 2026 KUMAZAKI Hiroki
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

// End-to-end durability guarantees of the transaction engine under
// concurrent commits and interleaved checkpoints, verified across a
// simulated crash.

#ifndef _WIN32
#include <sys/stat.h>
#endif

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <set>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "common/crc32c.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/incarnation.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/unwind_guard.hpp"
#include "database/database.hpp"
#include "database/database_files.hpp"
#include "database/transaction_context.hpp"
#include "index/index_scan_iterator.hpp"
#include "index/lsm_index.hpp"
#include "page/page_manager.hpp"
#include "page/row_position.hpp"
#include "query/sql_engine.hpp"
#include "recovery/logger.hpp"
#include "table/iterator.hpp"
#include "table/parachute.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "table/tlcs_import.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {

TEST(TableIncarnationTest, UnknownOwnerCannotReleaseLastLease) {
  TableIncarnation incarnation;
  ASSERT_TRUE(incarnation.Acquire(10));
  incarnation.Release(11);
  ASSERT_TRUE(incarnation.BeginDrop());
  EXPECT_FALSE(incarnation.WaitForQuiescence(12, /*non_blocking=*/true));
  incarnation.Release(10);
  EXPECT_TRUE(incarnation.WaitForQuiescence(12, /*non_blocking=*/true));
}

TEST(TableIncarnationTest, UnrepresentableWaitSettingUsesDefaultTimeout) {
  constexpr const char* kTimeout = "TINYLAMB_DDL_QUIESCENCE_TIMEOUT_MS";
  const char* old = ::tinylamb::platform::GetEnv(kTimeout);
  const std::optional<std::string> saved =
      old == nullptr ? std::nullopt : std::optional<std::string>(old);
  const UnwindGuard restore([&] {
    if (saved) {
      EXPECT_EQ(platform::SetEnv(kTimeout, saved->c_str(), 1), 0);
    } else {
      EXPECT_EQ(platform::UnsetEnv(kTimeout), 0);
    }
  });
  ASSERT_EQ(platform::SetEnv(kTimeout, "18446744073709551615", 1), 0);
  TableIncarnation incarnation;
  ASSERT_TRUE(incarnation.Acquire(10));
  ASSERT_TRUE(incarnation.BeginDrop());
  const std::jthread reader([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    incarnation.Release(10);
  });
  EXPECT_TRUE(incarnation.WaitForQuiescence(11));
}

namespace {
// Runs one statement and drains the result; returns nullopt on failure.
bool RunStatement(SqlEngine* engine, TransactionContext* ctx,
                  const std::string& sql, std::vector<Row>* rows = nullptr) {
  StatusOr<QueryResult> result = engine->Execute(*ctx, sql);
  if (!result.HasValue()) {
    return false;
  }
  QueryResult drained = result.MoveValue();
  if (rows != nullptr) {
    Row row;
    while (drained.Next(&row)) {
      rows->push_back(row);
      row = Row();
    }
  } else {
    drained.Drain();
  }
  return drained.GetStatus() == Status::kSuccess;
}

std::map<std::string, std::vector<char>> DatabaseArtifacts(
    const std::string& prefix) {
  std::map<std::string, std::vector<char>> artifacts;
  const auto capture = [&](const std::filesystem::path& path) {
    std::error_code error;
    if (!std::filesystem::is_regular_file(path, error)) {
      return;
    }
    std::ifstream input(path, std::ios::binary);
    artifacts.emplace(path.string(),
                      std::vector<char>(std::istreambuf_iterator<char>(input),
                                        std::istreambuf_iterator<char>()));
  };
  capture(prefix + ".db");
  capture(prefix + ".db.blocks");
  capture(prefix + ".db.lsm");
  capture(prefix + ".log");
  capture(prefix + ".log.meta");
  capture(prefix + ".log.meta.tmp");
  capture(prefix + ".last_checkpoint");
  capture(prefix + ".last_checkpoint.tmp");

  std::error_code error;
  std::filesystem::directory_iterator iterator(".", error);
  if (error) {
    return artifacts;
  }
  // DeleteAll()/RemoveCreatedDatabaseFiles() also remove the companion
  // block, LSM and TLCS families; the verification set must cover them or
  // a leak there would go unnoticed.
  const std::vector<std::string> family_prefixes = {
      prefix + ".log.",    prefix + ".db.blocks.", prefix + ".db.lsm.",
      prefix + ".db.tlcs", prefix + ".blocks.",    prefix + ".lsm.",
      prefix + ".tlcs",
  };
  for (const std::filesystem::directory_entry& entry : iterator) {
    const std::string filename = entry.path().filename().string();
    if (std::ranges::any_of(family_prefixes, [&](const std::string& p) {
          return filename.starts_with(p);
        })) {
      capture(entry.path());
    }
  }
  return artifacts;
}
}  // namespace

class DatabaseExtraTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prefix_ = "database_extra_test-" + RandomString();
    db_ = Database::Create(prefix_).MoveValue();
  }

  void TearDown() override {
    if (db_ != nullptr) {
      db_->SetBeforeCompactIndexCommitHookForTest({});
      db_->SetBeforeCreateIndexCatalogCommitHookForTest({});
      db_->SetBeforeDropTableDestroyHookForTest({});
      db_->DeleteAll();
      db_.reset();
    }
  }

  std::string prefix_;
  std::unique_ptr<Database> db_;
};

TEST_F(DatabaseExtraTest, DurableWalFrontierWaitsForSuccessfulSync) {
  SqlEngine engine(*db_);
  auto setup = db_->BeginContext();
  ASSERT_TRUE(
      RunStatement(&engine, &setup, "CREATE TABLE durable_frontier (k INT64)"));
  ASSERT_SUCCESS(setup.PreCommit());
  const auto previous = db_->DurableWalLSN();
  auto writer = db_->BeginContext();
  ASSERT_TRUE(RunStatement(&engine, &writer,
                           "INSERT INTO durable_frontier VALUES (1)"));
  struct Gate {
    std::mutex mutex;
    std::condition_variable cv;
    bool entered{false};
    bool released{false};
  };
  auto gate = std::make_shared<Gate>();
  struct ResetHook {  // NOLINT(cppcoreguidelines-special-member-functions)
    std::shared_ptr<Gate> gate;
    ~ResetHook() {
      Logger::SetBeforeSyncHookForTest({});
      std::scoped_lock lock(gate->mutex);
      gate->released = true;
      gate->cv.notify_all();
    }
  } reset{gate};
  Logger::SetBeforeSyncHookForTest([gate](int) {
    std::unique_lock lock(gate->mutex);
    gate->entered = true;
    gate->cv.notify_all();
    gate->cv.wait(lock, [&] { return gate->released; });
    return 0;
  });
  ASSIGN_OR_ASSERT_FAIL(lsn_t, target, writer.PrepareCommitForDurableReply());
  {
    std::unique_lock lock(gate->mutex);
    ASSERT_TRUE(gate->cv.wait_for(lock, std::chrono::seconds(5),
                                  [&] { return gate->entered; }));
    EXPECT_GE(db_->DurableWalLSN(), previous);
    EXPECT_LT(db_->DurableWalLSN(), target);
    gate->released = true;
    gate->cv.notify_all();
  }
  ASSERT_SUCCESS(db_->WaitForCommitDurable(target));
  EXPECT_GE(db_->DurableWalLSN(), target);
}

TEST_F(DatabaseExtraTest, SecondLiveDatabaseOpenFailsWithoutChangingFiles) {
  SqlEngine engine(*db_);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "CREATE TABLE single_writer (k INT64);"));
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "INSERT INTO single_writer VALUES (1);"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_SUCCESS(db_->WriteCheckpoint().GetStatus());
  const auto before = DatabaseArtifacts(prefix_);
  ASSERT_FALSE(before.empty());

  const auto second = Database::Create(prefix_);
  ASSERT_FALSE(second.HasValue());
  EXPECT_EQ(second.GetStatus(), Status::kConflicts);
  EXPECT_NE(second.GetStatus().GetMessage().find("already open"),
            std::string::npos);
  EXPECT_EQ(DatabaseArtifacts(prefix_), before);

  TransactionContext ctx = db_->BeginContext();
  ASSERT_TRUE(
      RunStatement(&engine, &ctx, "INSERT INTO single_writer VALUES (2);"));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(DatabaseExtraTest, DeleteAllClosesFilesAndLeavesTerminalDatabase) {
  SqlEngine engine(*db_);
  TransactionContext ctx = db_->BeginContext();
  ASSERT_TRUE(
      RunStatement(&engine, &ctx, "CREATE TABLE delete_all (k INT64);"));
  ASSERT_TRUE(
      RunStatement(&engine, &ctx, "INSERT INTO delete_all VALUES (1);"));
  ASSERT_SUCCESS(ctx.PreCommit());
  ASSERT_SUCCESS(db_->WriteCheckpoint().GetStatus());
  {
    std::ofstream segment(prefix_ + ".log.99999999999999999999",
                          std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(segment.good());
    segment << "segment";
  }
  ASSERT_FALSE(DatabaseArtifacts(prefix_).empty());

  db_->DeleteAll();
  EXPECT_TRUE(DatabaseArtifacts(prefix_).empty());

  auto replacement = Database::Create(prefix_);
  ASSERT_TRUE(replacement.HasValue()) << replacement.GetStatus();
  replacement.Value()->DeleteAll();
  EXPECT_TRUE(DatabaseArtifacts(prefix_).empty());
}

// Regression guard for the checkpoint ATT-classification race: a commit
// record appended just below a concurrent checkpoint's begin LSN made the
// active-transaction snapshot record the transaction as still running, and
// restart recovery then classified the DURABLY COMMITTED transaction as a
// loser and rolled it back. Writer threads commit continuously while the
// main thread checkpoints; every commit that reported success must survive
// a crash + reopen.
TEST_F(DatabaseExtraTest, CommittedRowsSurviveCrashDuringCheckpointStorm) {
  {
    SqlEngine engine(*db_);
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "CREATE TABLE storm (k INT64 NOT NULL, v INT64,"
                             " PRIMARY KEY (k))"))
        << engine.LastError();
    ASSERT_EQ(Status::kSuccess, ctx.PreCommit());
  }
  constexpr int kRows = 64;
  constexpr int kWriters = 4;
  static_assert(kRows % kWriters == 0);
  constexpr int kKeysPerWriter = kRows / kWriters;
  {
    SqlEngine engine(*db_);
    for (int i = 0; i < kRows; ++i) {
      TransactionContext ctx = db_->BeginContext();
      ASSERT_TRUE(RunStatement(
          &engine, &ctx,
          "INSERT INTO storm (k, v) VALUES (" + std::to_string(i) + ", 0)"));
      ASSERT_EQ(Status::kSuccess, ctx.PreCommit());
    }
  }

  std::mutex results_mu;
  std::map<int, int> committed_values;
  std::atomic<bool> stop{false};
  std::atomic<int> acknowledged{0};
  std::vector<std::thread> writers;
  writers.reserve(kWriters);
  for (int w = 0; w < kWriters; ++w) {
    writers.emplace_back([&, w] {
      SqlEngine engine(*db_);
      for (int round = 0; !stop.load(std::memory_order_relaxed) && round < 400;
           ++round) {
        const int key = (w * kKeysPerWriter) + (round % kKeysPerWriter);
        const int value = (w * 100000) + round;
        TransactionContext ctx = db_->BeginContext();
        const std::string sql =
            "UPDATE storm SET v = " + std::to_string(value) +
            " WHERE k = " + std::to_string(key);
        if (!RunStatement(&engine, &ctx, sql)) {
          continue;
        }
        if (ctx.PreCommit() != Status::kSuccess) {
          continue;
        }
        // The commit is acknowledged: after any later crash this value must
        // be what a fresh database serves for this key.
        std::scoped_lock lock(results_mu);
        committed_values[key] = value;
        acknowledged.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }
  // Interleave checkpoints with the commit stream: each one snapshots the
  // active-transaction table while commits are in flight.
  SqlEngine engine(*db_);
  for (int i = 0; i < 200 && acknowledged.load(std::memory_order_relaxed) < 50;
       ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ASSERT_SUCCESS(db_->WriteCheckpoint().GetStatus());
  }
  stop.store(true, std::memory_order_relaxed);
  for (std::thread& w : writers) {
    w.join();
  }
  // The storm must actually overlap at least one commit, otherwise the ATT
  // classification race this test targets was never stressed.  The exact count
  // is scheduling dependent: under loaded ctest -j / Debug or TSan builds the
  // writers can be far slower than 50 commits per storm, and pinning 50 made
  // this test flake without catching a real bug.
  ASSERT_GT(acknowledged.load(std::memory_order_relaxed), 0);

  // Simulated crash + reopen: every acknowledged commit must be visible,
  // with exactly the acknowledged value.
  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();
  SqlEngine reopened(*db_);
  for (const auto& [key, value] : committed_values) {
    TransactionContext ctx = db_->BeginContext();
    std::vector<Row> rows;
    ASSERT_TRUE(RunStatement(
        &reopened, &ctx, "SELECT v FROM storm WHERE k = " + std::to_string(key),
        &rows));
    ASSERT_EQ(rows.size(), 1U) << "key " << key;
    ASSERT_EQ(rows[0][0], Value(static_cast<int64_t>(value)))
        << "key " << key << " lost or rolled back its committed value";
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(DatabaseExtraTest, MissingWalFailsClosed) {
  SqlEngine engine(*db_);
  TransactionContext ctx = db_->BeginContext();
  ASSERT_TRUE(
      RunStatement(&engine, &ctx, "CREATE TABLE wal_missing (k INT64);"))
      << engine.LastError();
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  ASSERT_SUCCESS(db_->WriteCheckpoint().GetStatus());
  db_->EmulateCrash();
  db_.reset();

  std::error_code ec;
  RemoveLogAndSegments(prefix_ + ".log");
  std::filesystem::remove(prefix_ + ".last_checkpoint", ec);
  ASSERT_FALSE(ec) << ec.message();
  const auto reopened = Database::Create(prefix_);
  EXPECT_EQ(reopened.GetStatus(), Status::kCorrupt);
  std::filesystem::remove(prefix_ + ".db", ec);
  ASSERT_FALSE(ec) << ec.message();
  std::filesystem::remove(prefix_ + ".log", ec);
  ASSERT_FALSE(ec) << ec.message();
  std::filesystem::remove(prefix_ + ".log.meta", ec);
  ASSERT_FALSE(ec) << ec.message();
  std::filesystem::remove(prefix_ + ".last_checkpoint", ec);
  ASSERT_FALSE(ec) << ec.message();
}

TEST_F(DatabaseExtraTest, OfflineImportReopensAcrossTlcsBlocks) {
  const int64_t count = RowPage::kMaxColumnarRows + 1;
  {
    auto ctx = db_->BeginContext();
    Schema schema("imported", {Column("id", ValueType::kInt64)});
    ASSERT_TRUE(db_->CreateTable(ctx, schema).HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    int64_t id = 0;
    auto ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->ImportOfflineTable(ctx, "imported",
                                           [&](Row& row) -> StatusOr<bool> {
                                             if (id == count) return false;
                                             row.values_ = {Value(++id)};
                                             return true;
                                           }));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_TRUE(db_->WriteCheckpoint(false).HasValue());
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();

  auto ctx = db_->BeginReadOnlyContext();
  SqlEngine reopened(*db_);
  std::vector<Row> rows;
  ASSERT_TRUE(RunStatement(&reopened, &ctx,
                           "SELECT COUNT(*), SUM(id) FROM imported", &rows))
      << reopened.LastError();
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0], (Row{Value(count), Value(count * (count + 1) / 2)}));
}

TEST_F(DatabaseExtraTest, OfflineRowImportPreservesNullsAcrossReopen) {
  {
    auto ctx = db_->BeginContext();
    Schema schema("nullable_input", {Column("id", ValueType::kInt64),
                                     Column("s", ValueType::kVarChar)});
    ASSERT_TRUE(db_->CreateTable(ctx, schema).HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  std::vector<Row> input{Row{Value(), Value("a")}, Row{Value(7), Value()},
                         Row{Value(), Value()}};
  size_t index = 0;

  {
    auto ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->ImportOfflineTable(ctx, "nullable_input",
                                           [&](Row& row) -> StatusOr<bool> {
                                             if (index == input.size())
                                               return false;
                                             row = input[index++];
                                             return true;
                                           }));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_TRUE(db_->WriteCheckpoint(false).HasValue());
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();

  auto ctx = db_->BeginReadOnlyContext();
  SqlEngine reopened(*db_);
  std::vector<Row> rows;
  ASSERT_TRUE(RunStatement(&reopened, &ctx,
                           "SELECT COUNT(*), COUNT(id), COUNT(s), SUM(id) "
                           "FROM nullable_input",
                           &rows))
      << reopened.LastError();
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows.front(), (Row{Value(3), Value(1), Value(1), Value(7)}));
}

TEST_F(DatabaseExtraTest, ParallelOfflineImportReopensInBlockOrder) {
  constexpr size_t blocks = 11;
  {
    auto ctx = db_->BeginContext();
    Schema schema("imported", {Column("id", ValueType::kInt64),
                               Column("memo", ValueType::kVarChar)});
    ASSERT_TRUE(db_->CreateTable(ctx, schema).HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    auto ctx = db_->BeginContext();
    TlcsImportSource source{
        .blocks = blocks,
        .workers = 2,
        .read = [](size_t i, ImportBlock& block) {
          block.rows = 2;
          block.columns.resize(2);
          block.columns[0].words = {static_cast<int64_t>(i), -1};
          block.columns[1].bytes = {static_cast<uint8_t>('a' + i)};
          block.columns[1].ends = {0, 1};
          return Status::kSuccess;
        }};
    ASSERT_SUCCESS(db_->ImportOfflineTable(ctx, "imported", source));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_TRUE(db_->WriteCheckpoint(false).HasValue());
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();

  auto ctx = db_->BeginReadOnlyContext();
  auto table = db_->GetTable(ctx, "imported").MoveValue();
  auto iter = table.BeginFullScan(ctx.txn_);
  for (size_t i = 0; i < blocks; ++i) {
    ASSERT_TRUE(iter.IsValid());
    EXPECT_EQ(*iter, (Row{Value(static_cast<int64_t>(i)), Value("")}));
    ++iter;
    ASSERT_TRUE(iter.IsValid());
    EXPECT_EQ(*iter, (Row{Value(int64_t{-1}), Value(std::string(1, 'a' + i))}));
    ++iter;
  }
  EXPECT_FALSE(iter.IsValid());
  ASSERT_SUCCESS(iter.GetStatus());
}

TEST_F(DatabaseExtraTest, CompactTableToTlcsWithoutCheckpointSurvivesCrash) {
  // Multi-page table compacted to TLCS with write_checkpoint=false must not
  // emit premature DestroyPageLog records into the WAL that corrupt the
  // pre-compaction RowPage chain if a crash occurs before the next checkpoint.
  db_->SetSynchronousCommit(true);
  SqlEngine engine(*db_);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(RunStatement(
        &engine, &ctx, "CREATE TABLE tlcs_crash (id INT64, pad VARCHAR);"))
        << engine.LastError();
    const std::string big(400, 'x');
    for (int i = 0; i < 60; ++i) {
      ASSERT_TRUE(RunStatement(&engine, &ctx,
                               "INSERT INTO tlcs_crash VALUES (" +
                                   std::to_string(i) + ", '" + big + "');"))
          << engine.LastError();
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_crash",
                                           /*write_checkpoint=*/false,
                                           /*refresh_statistics=*/false));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();
  SqlEngine reopened(*db_);
  TransactionContext ctx = db_->BeginReadOnlyContext();
  std::vector<Row> rows;
  ASSERT_TRUE(
      RunStatement(&reopened, &ctx, "SELECT COUNT(*) FROM tlcs_crash;", &rows))
      << reopened.LastError();
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{60}));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(DatabaseExtraTest, RecompactTlcsWithoutCheckpointDoesNotDuplicateRows) {
  // Compact -> insert tail row -> checkpoint ->
  // re-compact(write_checkpoint=false)
  // -> crash -> reopen must not duplicate the tail row by reading it from both
  // the overwritten .tlcs file and the checkpointed tail RowPage.
  db_->SetSynchronousCommit(true);
  SqlEngine engine(*db_);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "CREATE TABLE t_recompact (id INT64);"))
        << engine.LastError();
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "INSERT INTO t_recompact VALUES (5);"))
        << engine.LastError();
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "t_recompact",
                                           /*write_checkpoint=*/false,
                                           /*refresh_statistics=*/false));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "INSERT INTO t_recompact VALUES (15);"))
        << engine.LastError();
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_SUCCESS(db_->WriteCheckpoint().GetStatus());
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "t_recompact",
                                           /*write_checkpoint=*/false,
                                           /*refresh_statistics=*/false));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();
  SqlEngine reopened(*db_);
  TransactionContext ctx = db_->BeginReadOnlyContext();
  std::vector<Row> rows;
  ASSERT_TRUE(
      RunStatement(&reopened, &ctx, "SELECT COUNT(*) FROM t_recompact;", &rows))
      << reopened.LastError();
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{2}));
  ASSERT_SUCCESS(ctx.PreCommit());
}
TEST_F(DatabaseExtraTest, CleanReopenSkipsNoOpEndOfRecoveryCheckpoint) {
  SqlEngine engine(*db_);
  TransactionContext ctx = db_->BeginContext();
  ASSERT_TRUE(RunStatement(&engine, &ctx, "CREATE TABLE eor_skip (k INT64)"));
  ASSERT_TRUE(RunStatement(&engine, &ctx, "INSERT INTO eor_skip VALUES (1)"));
  ASSERT_SUCCESS(ctx.PreCommit());

  // First reopen replays the WAL and writes the EOR checkpoint snapshot.
  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();
  const auto db_path = prefix_ + ".db";
  ASSERT_TRUE(std::filesystem::exists(db_path));
  // Backdate mtime so even a fast in-place overwrite within coarse timestamp
  // granularity is observable, and record the POSIX inode so a temp-file
  // rename that preserves mtime is also caught.
  const auto backdated =
      std::filesystem::last_write_time(db_path) - std::chrono::seconds(10);
  std::filesystem::last_write_time(db_path, backdated);
  const auto before_mtime = std::filesystem::last_write_time(db_path);
#ifndef _WIN32
  struct stat before_stat{};
  ASSERT_EQ(::stat(db_path.c_str(), &before_stat), 0);
#endif

  // Second reopen has nothing new to replay: the snapshot must not be
  // serialized/fsynced/renamed again.
  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();
  const auto after_mtime = std::filesystem::last_write_time(db_path);
  EXPECT_EQ(after_mtime, before_mtime);
#ifndef _WIN32
  struct stat after_stat{};
  ASSERT_EQ(::stat(db_path.c_str(), &after_stat), 0);
  EXPECT_EQ(after_stat.st_dev, before_stat.st_dev);
  EXPECT_EQ(after_stat.st_ino, before_stat.st_ino);
#endif

  SqlEngine reopened(*db_);
  TransactionContext verify = db_->BeginContext();
  std::vector<Row> rows;
  ASSERT_TRUE(
      RunStatement(&reopened, &verify, "SELECT k FROM eor_skip", &rows));
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  ASSERT_SUCCESS(verify.PreCommit());
}

// #1100: the compiled-plan cache probes this instead of a catalog
// GetTable + full deserialization per retained table per hit.  The
// binding must be stable across repeated lookups and must break exactly
// when the identity changes (drop, recreate, unknown name).
TEST_F(DatabaseExtraTest, IsCurrentIncarnationTracksDdlLifecycle) {
  TransactionContext setup = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, created,
      db_->CreateTable(setup,
                       Schema("probe_t", {Column("v", ValueType::kInt64)})));
  ASSERT_SUCCESS(setup.PreCommit());

  TransactionContext reader = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, first, db_->GetTable(reader, "probe_t"));
  const std::shared_ptr<TableIncarnation>& state = first.IncarnationState();
  ASSERT_NE(state, nullptr);
  EXPECT_TRUE(db_->IsCurrentIncarnation("probe_t", state));
  // Repeated lookups bind the same identity object: the plan-cache probe is
  // answered by pointer equality, no churn across replays.
  ASSIGN_OR_ASSERT_FAIL(Table, second, db_->GetTable(reader, "probe_t"));
  EXPECT_EQ(second.IncarnationState(), state);
  EXPECT_TRUE(db_->IsCurrentIncarnation("probe_t", second.IncarnationState()));
  EXPECT_FALSE(db_->IsCurrentIncarnation("no_such_table", state));
  EXPECT_FALSE(db_->IsCurrentIncarnation("probe_t", nullptr));
  ASSERT_SUCCESS(reader.PreCommit());

  TransactionContext dropper = db_->BeginContext();
  ASSERT_SUCCESS(db_->DropTable(dropper, "probe_t"));
  ASSERT_SUCCESS(dropper.PreCommit());
  EXPECT_FALSE(db_->IsCurrentIncarnation("probe_t", state));

  TransactionContext rebuilder = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, fresh,
      db_->CreateTable(rebuilder,
                       Schema("probe_t", {Column("w", ValueType::kInt64)})));
  ASSERT_SUCCESS(rebuilder.PreCommit());
  EXPECT_FALSE(db_->IsCurrentIncarnation("probe_t", state));
  TransactionContext again = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, t3, db_->GetTable(again, "probe_t"));
  EXPECT_TRUE(db_->IsCurrentIncarnation("probe_t", t3.IncarnationState()));
  ASSERT_SUCCESS(again.PreCommit());
}

TEST_F(DatabaseExtraTest,
       AnalyzeAutoCompactsCommittedTablesAndSkipsUncommittedTxn) {
  struct AnalyzeTlcsEnvGuard {
    std::optional<std::string> prev;
    explicit AnalyzeTlcsEnvGuard(const char* value) {
      if (const char* cur =
              ::tinylamb::platform::GetEnv("TINYLAMB_ANALYZE_AUTO_TLCS")) {
        prev = cur;
      }
      if (value != nullptr) {
        ::tinylamb::platform::SetEnv("TINYLAMB_ANALYZE_AUTO_TLCS", value, 1);
      } else {
        ::tinylamb::platform::UnsetEnv("TINYLAMB_ANALYZE_AUTO_TLCS");
      }
    }
    AnalyzeTlcsEnvGuard(const AnalyzeTlcsEnvGuard&) = delete;
    AnalyzeTlcsEnvGuard& operator=(const AnalyzeTlcsEnvGuard&) = delete;
    AnalyzeTlcsEnvGuard(AnalyzeTlcsEnvGuard&&) = delete;
    AnalyzeTlcsEnvGuard& operator=(AnalyzeTlcsEnvGuard&&) = delete;
    ~AnalyzeTlcsEnvGuard() {
      if (prev.has_value()) {
        ::tinylamb::platform::SetEnv("TINYLAMB_ANALYZE_AUTO_TLCS",
                                     prev->c_str(), 1);
      } else {
        ::tinylamb::platform::UnsetEnv("TINYLAMB_ANALYZE_AUTO_TLCS");
      }
    }
  };

  SqlEngine engine(*db_);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "CREATE TABLE analyze_auto (k INT64);"));
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "INSERT INTO analyze_auto VALUES (10), (20);"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    AnalyzeTlcsEnvGuard off_guard("0");
    {
      TransactionContext ctx = db_->BeginContext();
      ASSERT_TRUE(RunStatement(&engine, &ctx, "ANALYZE analyze_auto;"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext check = db_->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(check, "analyze_auto"));
      EXPECT_EQ(tbl.GetBackingTlcsStore(), nullptr);
      ASSERT_SUCCESS(check.PreCommit());
    }
  }

  AnalyzeTlcsEnvGuard default_on_guard(nullptr);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(RunStatement(&engine, &ctx, "ANALYZE analyze_auto;"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext check = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(check, "analyze_auto"));
    EXPECT_NE(tbl.GetBackingTlcsStore(), nullptr);
    EXPECT_TRUE(std::filesystem::exists(prefix_ + ".db.tlcs." +
                                        std::to_string(tbl.FirstPageId())));
    ASSERT_SUCCESS(check.PreCommit());
  }

  // Open transaction with uncommitted INSERT: ANALYZE must not bake dirty
  // rows into a backing TLCS file, and Abort() must roll back cleanly.
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "CREATE TABLE analyze_dirty (k INT64);"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext dirty = db_->BeginContext();
    ASSERT_TRUE(RunStatement(&engine, &dirty,
                             "INSERT INTO analyze_dirty VALUES (99);"));
    ASSERT_TRUE(RunStatement(&engine, &dirty, "ANALYZE analyze_dirty;"));
    ASSERT_SUCCESS(dirty.Abort());
  }
  {
    TransactionContext verify = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(verify, "analyze_dirty"));
    EXPECT_EQ(tbl.GetBackingTlcsStore(), nullptr);
    std::vector<Row> rows;
    ASSERT_TRUE(RunStatement(&engine, &verify,
                             "SELECT COUNT(*) FROM analyze_dirty;", &rows));
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{0}));
    ASSERT_SUCCESS(verify.PreCommit());
  }
}

TEST_F(DatabaseExtraTest, CatalogDirtyContextOutlivingDatabaseDestroysCleanly) {
  SqlEngine engine(*db_);
  std::optional<TransactionContext> ctx(db_->BeginContext());
  ASSERT_TRUE(
      RunStatement(&engine, &*ctx, "CREATE TABLE orphan_ddl (k INT64);"))
      << engine.LastError();
  ASSERT_TRUE(ctx->txn_.IsCatalogDirty());

  db_->EmulateCrash();
  db_.reset();
  ctx.reset();
}

TEST_F(DatabaseExtraTest,
       AbortedCreateTableRestoresIncarnationAndIsolatesViewsAndStats) {
  const Schema s1("rebind_tbl", {Column("k", ValueType::kInt64)});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(ctx, s1).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  std::shared_ptr<TableIncarnation> original_inc;
  {
    TransactionContext reader = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(reader, "rebind_tbl"));
    original_inc = tbl.IncarnationState();
    ASSERT_SUCCESS(reader.PreCommit());
  }

  // Rolling back DROP TABLE + CREATE TABLE must restore the original
  // incarnation binding rather than leaving the aborted CreateTable's object.
  {
    TransactionContext txn = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropTable(txn, "rebind_tbl"));
    const Schema s2("rebind_tbl", {Column("k", ValueType::kInt64),
                                   Column("v", ValueType::kVarChar)});
    ASSERT_SUCCESS(db_->CreateTable(txn, s2).GetStatus());
    ASSERT_SUCCESS(txn.Abort());
  }
  {
    TransactionContext reader = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(reader, "rebind_tbl"));
    EXPECT_EQ(tbl.IncarnationState(), original_inc);
    EXPECT_EQ(tbl.GetSchema().ColumnCount(), 1U);
    EXPECT_TRUE(db_->IsCurrentIncarnation("rebind_tbl", original_inc));
    ASSERT_SUCCESS(reader.PreCommit());
  }

  // Uncommitted views, functions, and dirty statistics must not leak across
  // same-snapshot transactions via Read() or ThreadStatsCache.
  {
    TransactionContext writer = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->PutViewDefinition(writer, "uncommitted_v", "SELECT 1", false));
    ASSERT_SUCCESS(db_->PutMaterializedViewDefinition(writer, "uncommitted_mv",
                                                      "SELECT 2"));
    ASSERT_SUCCESS(
        db_->GetOrAddFunction(writer, "uncommitted_fn", 1).GetStatus());
    TableStatistics dirty_stats(s1);
    dirty_stats.Assign(777, {ColumnStats(ValueType::kInt64)}, 0);
    ASSERT_SUCCESS(db_->UpdateStatistics(writer, "rebind_tbl", dirty_stats));

    TransactionContext peer = db_->BeginReadOnlyContext();
    EXPECT_EQ(db_->GetViewDefinition(peer, "uncommitted_v").GetStatus(),
              Status::kNotExists);
    EXPECT_EQ(
        db_->GetMaterializedViewDefinition(peer, "uncommitted_mv").GetStatus(),
        Status::kNotExists);
    const auto list = db_->ListViewDefinitions(peer);
    ASSERT_TRUE(list.HasValue());
    EXPECT_TRUE(list.Value().empty());
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, peer_stats,
                          db_->GetStatistics(peer, "rebind_tbl"));
    EXPECT_EQ(peer_stats.Rows(), 0U);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, writer_stats,
                          writer.GetStats("rebind_tbl"));
    EXPECT_EQ(writer_stats->Rows(), 777U);

    ASSERT_SUCCESS(peer.PreCommit());
    ASSERT_SUCCESS(writer.Abort());
  }
}

TEST_F(DatabaseExtraTest, CompactAllTablesToTlcsRenameAndRecoveryEnvPaths) {
  SqlEngine engine(*db_);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "CREATE TABLE compact_a (k INT64, v INT64);"));
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "CREATE INDEX idx_a ON compact_a (v);"));
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "INSERT INTO compact_a VALUES (1, 10), (2, 20);"));
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "CREATE TABLE compact_b (k INT64, s VARCHAR);"));
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "INSERT INTO compact_b VALUES (3, 'hello');"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  ASSERT_SUCCESS(db_->CompactAllTablesToTlcs());

  {
    TransactionContext ctx = db_->BeginContext();
    EXPECT_EQ(db_->RenameTable(ctx, "compact_a", ""), Status::kInvalidArgument);
    EXPECT_EQ(db_->RenameTable(ctx, "compact_a", "COMPACT_A"),
              Status::kSuccess);
    EXPECT_EQ(db_->RenameTable(ctx, "compact_a", "compact_b"),
              Status::kAlreadyExists);
    ASSERT_SUCCESS(db_->RenameTable(ctx, "compact_b", "compact_c"));
    ASSERT_SUCCESS(db_->RenameColumn(ctx, "compact_c", "s", "label"));
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "compact_a"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext check = db_->BeginReadOnlyContext();
    std::vector<Row> rows;
    ASSERT_TRUE(RunStatement(&engine, &check,
                             "SELECT k, v FROM compact_a ORDER BY k;", &rows));
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0][0], Value(int64_t{1}));
    EXPECT_EQ(rows[1][0], Value(int64_t{2}));
    std::vector<Row> renamed;
    ASSERT_TRUE(RunStatement(&engine, &check, "SELECT k, label FROM compact_c;",
                             &renamed));
    ASSERT_EQ(renamed.size(), 1U);
    EXPECT_EQ(renamed[0][1], Value("hello"));
    ASSERT_SUCCESS(check.PreCommit());
  }

  const char* prev =
      ::tinylamb::platform::GetEnv("TINYLAMB_CHECKPOINT_SECONDS");
  const std::optional<std::string> saved =
      prev == nullptr ? std::nullopt : std::optional<std::string>(prev);
  const UnwindGuard restore_env([&] {
    if (saved) {
      (void)platform::SetEnv("TINYLAMB_CHECKPOINT_SECONDS", saved->c_str(), 1);
    } else {
      (void)platform::UnsetEnv("TINYLAMB_CHECKPOINT_SECONDS");
    }
  });
  for (const char* setting : {"-5", "not_a_number", "0"}) {
    ASSERT_EQ(platform::SetEnv("TINYLAMB_CHECKPOINT_SECONDS", setting, 1), 0);
    const std::string env_db = "db_extra_ckpt-" + RandomString();
    auto db_or = Database::Create(env_db);
    ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
    EXPECT_SUCCESS(db_or.Value()->TryDeleteAll());
  }

  const std::string corrupt_base = "db_extra_emptywal-" + RandomString();
  {
    std::ofstream db_out(corrupt_base + ".db", std::ios::binary);
    db_out << "nonempty-page-header";
    std::ofstream log_out(corrupt_base + ".log", std::ios::binary);
  }
  const StatusOr<std::unique_ptr<Database>> corrupt_res =
      Database::Create(corrupt_base);
  EXPECT_FALSE(corrupt_res.HasValue());
  EXPECT_EQ(corrupt_res.GetStatus().GetCode(), StatusCode::kCorrupt);

  const std::string scratch_base = "db_extra_cleanup-" + RandomString();
  {
    std::ofstream f1(scratch_base + ".db.tmp");
    std::ofstream f2(scratch_base + ".blocks.0");
    std::ofstream f3(scratch_base + ".log.1");
    f1 << "x";
    f2 << "y";
    f3 << "z";
  }
  database_files::RegisterCreated(scratch_base);
  Database::RemoveCreatedDatabaseFiles(
      std::unordered_set<std::string>{prefix_});
  EXPECT_FALSE(std::filesystem::exists(scratch_base + ".db.tmp"));
  EXPECT_FALSE(std::filesystem::exists(scratch_base + ".log.1"));
  EXPECT_TRUE(database_files::RemoveWalSegmentFiles(scratch_base + ".log"));
  EXPECT_TRUE(database_files::RemoveCompanionStorageFiles(scratch_base));
}

TEST_F(DatabaseExtraTest, TransactionContextStandaloneAndCatalogReaderPaths) {
  Transaction no_cat_txn = db_->BeginContext().txn_;
  EXPECT_EQ(no_cat_txn.Abort(), Status::kSuccess);

  const std::string tbl_name = "StandaloneTbl";
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(ctx,
                         Schema(tbl_name, {Column("id", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ctx = db_->BeginContext();
  EXPECT_EQ(ctx.execution_runtime(), nullptr);
  {
    int dummy_runtime_storage = 0;
    auto* fake_rt = reinterpret_cast<relational_detail::ExecutionRuntime*>(
        &dummy_runtime_storage);
    TransactionContext::ScopedRuntimeOverride override_guard(ctx, fake_rt);
    EXPECT_EQ(ctx.execution_runtime(), fake_rt);
  }
  EXPECT_EQ(ctx.execution_runtime(), nullptr);
  EXPECT_TRUE(ctx.TableExists(tbl_name).Value());
  ASSERT_TRUE(ctx.GetTable(tbl_name).HasValue());
  EXPECT_TRUE(ctx.TableExists(tbl_name).Value());
  ASSERT_TRUE(ctx.GetStats(tbl_name).HasValue());

  CatalogReader& reader = *db_;
  EXPECT_EQ(reader.CatalogEpoch(), db_->SchemaEpoch());
  EXPECT_NE(reader.CatalogInstanceId(), 0U);
  EXPECT_TRUE(reader.TableExists(ctx, tbl_name).Value());
  EXPECT_TRUE(reader.GetTable(ctx, tbl_name).HasValue());
  EXPECT_TRUE(reader.GetStatistics(ctx, tbl_name).HasValue());
  ASSERT_SUCCESS(ctx.PreCommit());

  TransactionContext dirty_lhs = db_->BeginContext();
  ASSERT_SUCCESS(
      db_->PutViewDefinition(dirty_lhs, "dirty_move_view", "SELECT 1", false));
  const uint64_t epoch_before_move = db_->SchemaEpoch();
  TransactionContext fresh_rhs = db_->BeginReadOnlyContext();
  dirty_lhs = std::move(fresh_rhs);
  EXPECT_GT(db_->SchemaEpoch(), epoch_before_move);
  ASSERT_SUCCESS(dirty_lhs.PreCommit());
}

TEST_F(DatabaseExtraTest, ViewSqlTokenizerStorageEnvAndCatalogLifecyclePaths) {
  struct EnvGuard {
    const char* name;
    std::optional<std::string> prev;
    explicit EnvGuard(const char* n, const char* v) : name(n) {
      if (const char* cur = ::tinylamb::platform::GetEnv(n)) {
        prev = cur;
      }
      if (v != nullptr) {
        ::tinylamb::platform::SetEnv(n, v, 1);
      } else {
        ::tinylamb::platform::UnsetEnv(n);
      }
    }
    EnvGuard(const EnvGuard&) = delete;
    EnvGuard& operator=(const EnvGuard&) = delete;
    EnvGuard(EnvGuard&&) = delete;
    EnvGuard& operator=(EnvGuard&&) = delete;
    ~EnvGuard() {
      if (prev.has_value()) {
        ::tinylamb::platform::SetEnv(name, prev->c_str(), 1);
      } else {
        ::tinylamb::platform::UnsetEnv(name);
      }
    }
  };

  for (const char* seg_val : {"-1", "+10", " 10", "bad", "128", "1048576"}) {
    EnvGuard seg_guard("TINYLAMB_LOG_SEGMENT_BYTES", seg_val);
    EnvGuard ckpt_guard("TINYLAMB_CHECKPOINT_SECONDS", "0");
    EnvGuard tlcs_guard("TINYLAMB_AUTO_TLCS", "off");
    const std::string p = "db_extra_seg-" + RandomString();
    auto ps_or = PageStorage::Create(p, 1, false);
    ASSERT_TRUE(ps_or.HasValue()) << ps_or.GetStatus();
    auto& ps = *ps_or.Value();
    EXPECT_EQ(ps.DBName(), p + ".db");
    EXPECT_EQ(ps.LogName(), p + ".log");
    EXPECT_EQ(ps.MasterRecordName(), p + ".last_checkpoint");
    std::ostringstream oss;
    oss << ps;
    EXPECT_FALSE(oss.str().empty());
    Transaction ro = ps.BeginReadOnly();
    ASSERT_SUCCESS(ro.PreCommit());
    ps_or.Value().reset();
    EXPECT_TRUE(database_files::RemoveWalSegmentFiles(p + ".log"));
    EXPECT_TRUE(database_files::RemoveCompanionStorageFiles(p + ".db"));
    std::error_code ec;
    std::filesystem::remove(p + ".db", ec);
    std::filesystem::remove(p + ".log", ec);
    std::filesystem::remove(p + ".last_checkpoint", ec);
  }

  SqlEngine engine(*db_);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(
        engine
            .Execute(ctx,
                     "CREATE TABLE dep_base (id INT64, v DOUBLE, s STRING)")
            .HasValue());
    ASSERT_TRUE(engine.Execute(ctx, "CREATE INDEX idx_dep_v ON dep_base (v)")
                    .HasValue());
    ASSERT_TRUE(
        engine
            .Execute(ctx,
                     "INSERT INTO dep_base VALUES (1, 1.5, 'a'), (2, 2.5, 'b')")
            .HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const std::string rich_view_sql =
      "/* leading comment */ WITH cte_shadow AS (SELECT id FROM dep_base) "
      "-- line cmt ref dep_fake\n"
      "# hash cmt ref dep_fake2\n"
      "SELECT \"id\", `v`, 'it\\'s''dep_base' AS lit, 0x10 AS hx, 1.5e-2 AS fl "
      "FROM `dep_base` JOIN cte_shadow USING (id) WHERE id >= 0";
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->PutViewDefinition(ctx, "v_rich_dep", rich_view_sql, false));
    auto got = db_->GetViewDefinition(ctx, "v_rich_dep");
    ASSERT_TRUE(got.HasValue());
    EXPECT_EQ(got.Value(), rich_view_sql);
    auto views = db_->ListViewDefinitions(ctx);
    ASSERT_TRUE(views.HasValue());
    EXPECT_FALSE(views.Value().empty());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db_->BeginContext();
    EXPECT_EQ(db_->RenameTable(ctx, "dep_base", "dep_blocked").GetCode(),
              StatusCode::kConflicts);
    EXPECT_EQ(db_->RenameColumn(ctx, "dep_base", "id", "id2").GetCode(),
              StatusCode::kConflicts);
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  }

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->PutViewDefinition(ctx, "v_tmp_cov", "SELECT 1 AS c", false));
    ASSERT_SUCCESS(
        db_->PutViewDefinition(ctx, "v_tmp_cov", "SELECT 2 AS c", true));
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  }

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->DeleteViewDefinition(ctx, "v_rich_dep"));
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  }

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->DeleteViewDefinition(ctx, "v_rich_dep"));
    auto gone = db_->GetViewDefinition(ctx, "v_rich_dep");
    EXPECT_FALSE(gone.HasValue());
    ASSERT_SUCCESS(db_->RenameColumn(ctx, "dep_base", "id", "id2"));
    ASSERT_SUCCESS(db_->RenameTable(ctx, "dep_base", "dep_renamed"));
    ASSERT_SUCCESS(db_->DropTable(ctx, "dep_renamed"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->PutMaterializedViewDefinition(ctx, "mv_cov", "SELECT 1 AS a"));
    EXPECT_EQ(db_->GetMaterializedViewDefinition(ctx, "mv_cov").Value(),
              "SELECT 1 AS a");
    ASSERT_SUCCESS(db_->DeleteMaterializedViewDefinition(ctx, "mv_cov"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(
        engine.Execute(ctx, "CREATE TABLE tlcs_reopen_cov (id INT64, s STRING)")
            .HasValue());
    const std::string payload(300, 't');
    for (int i = 0; i < 40; ++i) {
      ASSERT_TRUE(engine
                      .Execute(ctx, "INSERT INTO tlcs_reopen_cov VALUES (" +
                                        std::to_string(i) + ", '" + payload +
                                        "')")
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_reopen_cov", true, true));
    // Re-compacting an unchanged table exercises the up-to-date fast return.
    ASSERT_SUCCESS(
        db_->CompactTableToTlcs(ctx, "tlcs_reopen_cov", false, false));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  EXPECT_GE(db_->CacheHits() + db_->CacheMisses() + db_->PinnedPageCount(),
            uint64_t{0});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(
        engine.Execute(ctx, "CREATE TABLE wal_post_tlcs (k INT64)").HasValue());
    ASSERT_TRUE(
        engine.Execute(ctx, "INSERT INTO wal_post_tlcs VALUES (1)").HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();
  ASSERT_NE(db_, nullptr);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropTable(ctx, "tlcs_reopen_cov"));
    ASSERT_SUCCESS(ctx.PreCommit());
    ASSERT_SUCCESS(db_->WriteCheckpoint().GetStatus());
  }
}

TEST_F(DatabaseExtraTest,
       TlcsStubHydrationDuringWalRecoveryAndDatabaseFilesCleanupPaths) {
  SqlEngine engine(*db_);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "CREATE TABLE tlcs_hyd_cov (id INT64, s STRING)"));
    const std::string payload(300, 'h');
    for (int i = 0; i < 45; ++i) {
      ASSERT_TRUE(RunStatement(&engine, &ctx,
                               "INSERT INTO tlcs_hyd_cov VALUES (" +
                                   std::to_string(i) + ", '" + payload + "')"));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_hyd_cov", true, true));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(
        RunStatement(&engine, &ctx,
                     "UPDATE tlcs_hyd_cov SET s = 'updated_hyd' WHERE id = 1"));
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "DELETE FROM tlcs_hyd_cov WHERE id = 2"));
    ASSERT_TRUE(
        RunStatement(&engine, &ctx,
                     "INSERT INTO tlcs_hyd_cov VALUES (999, 'inserted_hyd')"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const std::string bad_tlcs_sibling = prefix_ + ".db.tlcs.notanint";
  const std::string corrupt_tlcs_num = prefix_ + ".db.tlcs.999";
  const UnwindGuard remove_bad_sibling([&] {
    std::error_code ec;
    std::filesystem::remove(bad_tlcs_sibling, ec);
    std::filesystem::remove(corrupt_tlcs_num, ec);
  });
  {
    std::ofstream bad_file(bad_tlcs_sibling,
                           std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(bad_file.good());
    bad_file << "ignored";
    std::ofstream corrupt_tlcs(corrupt_tlcs_num,
                               std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(corrupt_tlcs.good());
    corrupt_tlcs << "not_a_valid_tlcs_header";
  }

  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();
  ASSERT_NE(db_, nullptr);

  {
    SqlEngine reopened_engine(*db_);
    TransactionContext ctx = db_->BeginContext();
    std::vector<Row> count_rows;
    ASSERT_TRUE(RunStatement(&reopened_engine, &ctx,
                             "SELECT COUNT(*) FROM tlcs_hyd_cov", &count_rows));
    ASSERT_EQ(count_rows.size(), size_t{1});
    EXPECT_EQ(count_rows[0][0].AsInt64(), 45);
    std::vector<Row> updated_rows;
    ASSERT_TRUE(RunStatement(&reopened_engine, &ctx,
                             "SELECT s FROM tlcs_hyd_cov WHERE id = 1",
                             &updated_rows));
    ASSERT_EQ(updated_rows.size(), size_t{1});
    EXPECT_EQ(updated_rows[0][0].AsStringView(), "updated_hyd");
    std::vector<Row> inserted_rows;
    ASSERT_TRUE(RunStatement(&reopened_engine, &ctx,
                             "SELECT s FROM tlcs_hyd_cov WHERE id = 999",
                             &inserted_rows));
    ASSERT_EQ(inserted_rows.size(), size_t{1});
    EXPECT_EQ(inserted_rows[0][0].AsStringView(), "inserted_hyd");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  db_->SetTransactionMetricsEnabled(true);
  db_->SetDeadlockPolicy(Database::DeadlockPolicy::kWaitDie);
  EXPECT_EQ(db_->GetDeadlockPolicy(), Database::DeadlockPolicy::kWaitDie);
  EXPECT_FALSE(db_->FailStopped());
  (void)db_->TransactionStats();
  {
    TransactionContext ctx = db_->BeginContext();
    EXPECT_FALSE(
        db_->AutoCompactTableForAnalyze(ctx, "nonexistent_tlcs_table"));
    EXPECT_TRUE(db_->AutoCompactTableForAnalyze(ctx, "tlcs_hyd_cov"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_SUCCESS(db_->CompactAllTablesToTlcs());
  ASSERT_SUCCESS(db_->WriteCheckpoint(false).GetStatus());

  const std::string missing_dir =
      "/tmp/tinylamb_missing_" + RandomString() + "/db";
  EXPECT_TRUE(database_files::RemoveWalSegmentFiles(missing_dir + ".log"));
  EXPECT_TRUE(database_files::RemoveCompanionStorageFiles(missing_dir + ".db"));

  const std::string temp_dir = "/tmp/tinylamb_dbfiles_" + RandomString();
  std::filesystem::create_directories(temp_dir);
  const UnwindGuard cleanup_temp_dir([&] {
    std::error_code ec;
    std::filesystem::permissions(temp_dir, std::filesystem::perms::owner_all,
                                 std::filesystem::perm_options::replace, ec);
    std::filesystem::remove_all(temp_dir, ec);
  });
  const std::string fake_prefix = temp_dir + "/dbbase";
  for (const char* suffix :
       {".log.000001", ".log.bad", ".db.blocks.0", ".db.lsm.1", ".db.tlcs",
        ".db.tlcs.2", ".blocks.3", ".lsm.4", ".tlcs", ".tlcs.5", ".other"}) {
    std::ofstream out(fake_prefix + suffix, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(out.good());
    out << "x";
  }
  EXPECT_TRUE(database_files::RemoveWalSegmentFiles(fake_prefix + ".log"));
  EXPECT_TRUE(database_files::RemoveCompanionStorageFiles(fake_prefix + ".db"));
  EXPECT_TRUE(std::filesystem::exists(fake_prefix + ".log.bad"));
  EXPECT_TRUE(std::filesystem::exists(fake_prefix + ".other"));
  EXPECT_FALSE(std::filesystem::exists(fake_prefix + ".log.000001"));
  EXPECT_FALSE(std::filesystem::exists(fake_prefix + ".db.tlcs.2"));
  EXPECT_TRUE(std::filesystem::exists(fake_prefix + ".tlcs.5"));
}

TEST_F(DatabaseExtraTest, CatalogReaderDefaultsAndViewRenameDependencyPaths) {
  SqlEngine engine(*db_);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "CREATE TABLE vr_base (id INT64, v INT64)"));
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "CREATE TABLE vr_aux (id INT64, w INT64)"));
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "INSERT INTO vr_base VALUES (1, 10), (2, 20)"));
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "INSERT INTO vr_aux VALUES (1, 100)"));
    ASSERT_TRUE(RunStatement(
        &engine, &ctx,
        "CREATE VIEW vr_view AS "
        "WITH cte AS (SELECT b.id, b.v FROM vr_base AS b) "
        "SELECT cte.*, a.w FROM cte JOIN vr_aux a ON cte.id = a.id"));
    EXPECT_FALSE(RunStatement(&engine, &ctx,
                              "ALTER TABLE vr_base RENAME TO vr_base_new"));
    EXPECT_FALSE(RunStatement(&engine, &ctx,
                              "ALTER TABLE vr_base RENAME COLUMN v TO v2"));
    ASSERT_TRUE(RunStatement(&engine, &ctx, "DROP VIEW vr_view"));
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "ALTER TABLE vr_base RENAME TO vr_base_new"));
    EXPECT_EQ(db_->RenameTable(ctx, "vr_base_new", ""),
              Status::kInvalidArgument);
    EXPECT_EQ(db_->RenameTable(ctx, "vr_base_new", "VR_BASE_NEW"),
              Status::kSuccess);
    EXPECT_EQ(db_->RenameTable(ctx, "vr_base_new", "vr_aux"),
              Status::kAlreadyExists);
    EXPECT_EQ(db_->RenameColumn(ctx, "vr_base_new", "v", ""),
              Status::kInvalidArgument);
    EXPECT_EQ(db_->RenameColumn(ctx, "vr_base_new", "missing", "x"),
              Status::kNotExists);
    EXPECT_EQ(db_->RenameColumn(ctx, "vr_base_new", "v", "id"),
              Status::kAlreadyExists);
    ASSERT_TRUE(RunStatement(
        &engine, &ctx, "CREATE VIEW vr_conflict AS SELECT id FROM vr_aux"));
    EXPECT_EQ(db_->RenameTable(ctx, "vr_base_new", "vr_conflict"),
              Status::kAlreadyExists);
    EXPECT_EQ(db_->DropTable(ctx, "no_such_tbl"), Status::kNotExists);
    EXPECT_EQ(db_->GetViewDefinition(ctx, "no_such_view").GetStatus(),
              Status::kNotExists);
    EXPECT_EQ(db_->GetMaterializedViewDefinition(ctx, "no_such_mv").GetStatus(),
              Status::kNotExists);
    EXPECT_EQ(db_->DeleteViewDefinition(ctx, "no_such_view"), Status::kSuccess);
    EXPECT_EQ(db_->DeleteMaterializedViewDefinition(ctx, "no_such_mv"),
              Status::kSuccess);
    ASSERT_TRUE(RunStatement(&engine, &ctx, "DROP VIEW vr_conflict"));

    CatalogReader& reader = *db_;
    reader.BumpCatalogEpoch();
    const auto ex_yes = reader.CatalogReader::TableExists(ctx, "vr_base_new");
    ASSERT_TRUE(ex_yes.HasValue());
    EXPECT_TRUE(ex_yes.Value());
    const auto ex_no = reader.CatalogReader::TableExists(ctx, "no_such_tbl");
    ASSERT_TRUE(ex_no.HasValue());
    EXPECT_FALSE(ex_no.Value());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  const std::string tag = RandomString(8);
  const std::string non_dir =
      (std::filesystem::temp_directory_path() / ("tl_nondir_" + tag)).string();
  {
    std::ofstream f(non_dir, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(f.good());
    f << "regular_file";
  }
  EXPECT_FALSE(database_files::RemoveWalSegmentFiles(non_dir + "/wal.log"));
  EXPECT_FALSE(
      database_files::RemoveCompanionStorageFiles(non_dir + "/test.db"));
  std::error_code ec;
  std::filesystem::remove(non_dir, ec);

  const std::string keep_db = "keep_db_cov_" + RandomString();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db_keep,
                          Database::Create(keep_db));
    EXPECT_NE(db_keep, nullptr);
  }
  Database::RemoveCreatedDatabaseFiles({keep_db});
  EXPECT_TRUE(std::filesystem::exists(keep_db + ".db"));
  Database::RemoveCreatedDatabaseFiles();
}

TEST_F(DatabaseExtraTest, ViewCteUnnestWildcardAndIdempotentCompactPaths) {
  {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    ASSERT_TRUE(
        RunStatement(&engine, &ctx, "CREATE TABLE cmp_t (id INT64, v INT64)"));
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "INSERT INTO cmp_t VALUES (1, 10), (2, 20)"));
    ASSERT_TRUE(RunStatement(
        &engine, &ctx,
        "CREATE VIEW cmp_v AS WITH RECURSIVE cte AS (SELECT DISTINCT * FROM "
        "cmp_t) SELECT * FROM cte"));
    EXPECT_FALSE(
        RunStatement(&engine, &ctx, "ALTER TABLE cmp_t RENAME TO cmp_t2"));
    ASSERT_TRUE(RunStatement(&engine, &ctx, "DROP VIEW cmp_v"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "cmp_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "cmp_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(DatabaseExtraTest, OperationsAfterDeleteAllAreSafe) {
  db_->DeleteAll();

  db_->EmulateCrash();
  auto ckpt = db_->WriteCheckpoint();
  EXPECT_FALSE(ckpt.HasValue());
  std::ostringstream oss;
  oss << *db_;
  EXPECT_NE(oss.str().find("<null>"), std::string::npos);
}

TEST_F(DatabaseExtraTest, UncommittedRenameDoesNotSplitIncarnation) {
  Schema schema("incarn_t", {Column("id", ValueType::kInt64)});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ctx, schema).HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext reader1 = db_->BeginContext();
  auto tbl_before = db_->GetTable(reader1, "incarn_t");
  ASSERT_TRUE(tbl_before.HasValue());
  {
    auto lease = tbl_before.Value().AcquireLease(reader1.txn_.ID());
    ASSERT_TRUE(lease.HasValue());

    TransactionContext renamer = db_->BeginContext();
    ASSERT_SUCCESS(db_->RenameTable(renamer, "incarn_t", "incarn_t2"));

    TransactionContext reader2 = db_->BeginContext();
    auto tbl_during = db_->GetTable(reader2, "incarn_t");
    ASSERT_TRUE(tbl_during.HasValue());
    EXPECT_EQ(tbl_before.Value().LayoutGeneration(),
              tbl_during.Value().LayoutGeneration());

    ASSERT_SUCCESS(renamer.Abort());
    ASSERT_SUCCESS(reader2.PreCommit());

    TransactionContext dropper = db_->BeginContext();
    auto tbl_after = db_->GetTable(dropper, "incarn_t");
    ASSERT_TRUE(tbl_after.HasValue());
    EXPECT_EQ(tbl_before.Value().LayoutGeneration(),
              tbl_after.Value().LayoutGeneration());
    ASSERT_SUCCESS(dropper.PreCommit());
  }
  ASSERT_SUCCESS(reader1.PreCommit());
}

TEST_F(DatabaseExtraTest, RenameDoesNotResurrectTableDroppedConcurrently) {
  Schema schema("race_t", {Column("id", ValueType::kInt64)});
  std::shared_ptr<TableIncarnation> inc;
  {
    TransactionContext ctx = db_->BeginContext();
    auto created = db_->CreateTable(ctx, schema);
    ASSERT_TRUE(created.HasValue());
    inc = created.Value().IncarnationState();
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Case 1: RenameTable rejects a table whose drop is already pending.
  {
    TransactionContext dropper = db_->BeginContext();
    ASSERT_TRUE(inc->BeginDrop(dropper.txn_.ID()));
    TransactionContext renamer = db_->BeginContext();

    const Status rename_status = db_->RenameTable(renamer, "race_t", "race_q");

    EXPECT_EQ(rename_status.GetCode(), StatusCode::kConflicts);
    ASSERT_SUCCESS(renamer.Abort());
    inc->AbortDrop();
    ASSERT_SUCCESS(dropper.Abort());
  }

  // Case 2: If a table is dropped after RenameTable buffered its catalog
  // entries, PreCommit must abort the rename instead of resurrecting the table.
  TransactionContext renamer = db_->BeginContext();
  ASSERT_SUCCESS(db_->RenameTable(renamer, "race_t", "race_q"));
  TransactionContext dropper = db_->BeginContext();
  ASSERT_TRUE(inc->BeginDrop(dropper.txn_.ID()));
  inc->CommitDrop();

  const Status commit_status = renamer.PreCommit();

  EXPECT_EQ(commit_status.GetCode(), StatusCode::kConflicts);
  ASSERT_SUCCESS(dropper.Abort());
  TransactionContext verify = db_->BeginContext();
  EXPECT_EQ(db_->GetTable(verify, "race_q").GetStatus().GetCode(),
            StatusCode::kNotExists);
  ASSERT_SUCCESS(verify.PreCommit());
}

TEST_F(DatabaseExtraTest, SameTxnCreateAndRenameAbortClearsGhostIncarnation) {
  Schema schema("ghost_t", {Column("id", ValueType::kInt64)});
  std::shared_ptr<TableIncarnation> created_inc;

  {
    TransactionContext ctx = db_->BeginContext();
    auto created = db_->CreateTable(ctx, schema);
    ASSERT_TRUE(created.HasValue());
    created_inc = created.Value().IncarnationState();
    ASSERT_SUCCESS(db_->RenameTable(ctx, "ghost_t", "ghost_u"));
    ASSERT_SUCCESS(ctx.Abort());
  }

  EXPECT_FALSE(db_->IsCurrentIncarnation("ghost_t", created_inc));
  EXPECT_FALSE(db_->IsCurrentIncarnation("ghost_u", created_inc));
}

TEST_F(DatabaseExtraTest, RefreshStatisticsMissingTableIncludesTableName) {
  TransactionContext ctx = db_->BeginContext();

  const Status st = db_->RefreshStatistics(ctx, "missing_stats_tbl");

  EXPECT_EQ(st, Status::kNotExists);
  EXPECT_NE(st.GetMessage().find("table missing_stats_tbl not found"),
            std::string::npos)
      << st.GetMessage();
}

TEST_F(DatabaseExtraTest, DropIndexRemovesCatalogEntryAndRejectsMissing) {
  Schema schema("drop_idx_cat", {Column("k", ValueType::kInt64),
                                 Column("v", ValueType::kInt64)});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ctx, schema).HasValue());
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "drop_idx_cat",
        IndexSchema("cat_idx_v", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropIndex(ctx, "cat_idx_v"));
    auto tbl = db_->GetTable(ctx, "drop_idx_cat");
    ASSERT_TRUE(tbl.HasValue());
    EXPECT_EQ(tbl.Value().IndexCount(), 0U);
    EXPECT_EQ(db_->DropIndex(ctx, "cat_idx_v"), Status::kNotExists);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(DatabaseExtraTest, DropTempTableByPhysicalNameClearsLogicalCache) {
  const uint64_t db_id = db_->CatalogInstanceId();
  const std::string physical =
      MakeTempTablePhysicalName(TempTableSessionScope(), "temp_cached");
  TransactionContext ctx = db_->BeginContext();
  ASSERT_TRUE(
      db_->CreateTable(ctx, Schema(physical, {Column("id", ValueType::kInt64)}))
          .HasValue());
  TempTableRegistry(db_id)["temp_cached"] = physical;
  const auto cleanup = [&]() { TempTableRegistry(db_id).erase("temp_cached"); };

  auto cached_tbl = ctx.GetTable("temp_cached");
  auto cached_stats = ctx.GetStats("temp_cached");
  ASSERT_TRUE(cached_tbl.HasValue());
  ASSERT_TRUE(cached_stats.HasValue());
  ASSERT_SUCCESS(db_->DropTable(ctx, physical));

  auto after_tbl = ctx.GetTable("temp_cached");
  auto after_exists = ctx.TableExists("temp_cached");
  auto after_stats = ctx.GetStats("temp_cached");
  cleanup();
  ASSERT_SUCCESS(ctx.PreCommit());

  EXPECT_EQ(after_tbl.GetStatus(), Status::kNotExists);
  ASSERT_TRUE(after_exists.HasValue());
  EXPECT_FALSE(after_exists.Value());
  EXPECT_EQ(after_stats.GetStatus(), Status::kNotExists);
}

TEST_F(DatabaseExtraTest,
       RejectsReservedTempPrefixInDirectCreateAndRenameTable) {
  TransactionContext ctx = db_->BeginContext();
  ASSERT_TRUE(db_->CreateTable(ctx, Schema("regular_tbl",
                                           {Column("id", ValueType::kInt64)}))
                  .HasValue());

  const auto create_lower = db_->CreateTable(
      ctx, Schema("__tinylamb_temp_mine", {Column("id", ValueType::kInt64)}));
  const auto create_upper = db_->CreateTable(
      ctx, Schema("__TINYLAMB_TEMP_mine", {Column("id", ValueType::kInt64)}));
  const Status rename_regular_to_temp =
      db_->RenameTable(ctx, "regular_tbl", "__tinylamb_temp_mine");
  const std::string minted_create =
      MakeTempTablePhysicalName(TempTableSessionScope(), "ok_temp");
  const auto create_minted = db_->CreateTable(
      ctx, Schema(minted_create, {Column("id", ValueType::kInt64)}));
  const std::string minted_rename =
      MakeTempTablePhysicalName(TempTableSessionScope(), "ok_temp_renamed");
  const Status rename_minted =
      db_->RenameTable(ctx, minted_create, minted_rename);
  ASSERT_SUCCESS(db_->DropTable(ctx, minted_rename));
  ASSERT_SUCCESS(ctx.PreCommit());

  EXPECT_EQ(create_lower.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(create_upper.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(rename_regular_to_temp.GetCode(), StatusCode::kInvalidArgument);
  EXPECT_TRUE(create_minted.HasValue());
  EXPECT_EQ(rename_minted, Status::kSuccess);
}

TEST_F(DatabaseExtraTest, LogSegmentBytesEnvAboveOneTiBFallsBackToDefault) {
  const std::string name = "huge_seg_env_" + RandomString();
  {
    const std::string two_tib = std::to_string(uint64_t{2} << 40);
    const ScopedEnvVar env("TINYLAMB_LOG_SEGMENT_BYTES", two_tib.c_str());
    auto db_or = Database::Create(name);
    ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
    TransactionContext ctx = db_or.Value()->BeginContext();
    ASSERT_TRUE(
        db_or.Value()
            ->CreateTable(ctx, Schema("t", {Column("id", ValueType::kInt64)}))
            .HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  auto reopened = Database::Create(name);
  ASSERT_TRUE(reopened.HasValue()) << reopened.GetStatus();
  reopened.Value()->DeleteAll();
}

TEST_F(DatabaseExtraTest, CreateDropCreateAbortLeavesNoGhostIncarnation) {
  const Schema schema("ghost_tbl", {Column("id", ValueType::kInt64)});

  TransactionContext ctx = db_->BeginContext();
  auto t1 = db_->CreateTable(ctx, schema);
  ASSERT_TRUE(t1.HasValue()) << t1.GetStatus();
  const auto inc1 = t1.Value().IncarnationState();
  ASSERT_SUCCESS(db_->DropTable(ctx, "ghost_tbl"));
  auto t2 = db_->CreateTable(ctx, schema);
  ASSERT_TRUE(t2.HasValue()) << t2.GetStatus();
  const auto inc2 = t2.Value().IncarnationState();
  ASSERT_SUCCESS(ctx.txn_.Abort());

  EXPECT_FALSE(db_->IsCurrentIncarnation("ghost_tbl", inc1));
  EXPECT_FALSE(db_->IsCurrentIncarnation("ghost_tbl", inc2));
  TransactionContext verify = db_->BeginContext();
  EXPECT_EQ(db_->GetTable(verify, "ghost_tbl").GetStatus(), Status::kNotExists);
}

TEST_F(DatabaseExtraTest, PersistentForeignKeyCannotReferenceTempTable) {
  const std::string temp_parent =
      MakeTempTablePhysicalName(TempTableSessionScope(), "fk_temp_parent");
  TransactionContext ctx = db_->BeginContext();
  ASSERT_TRUE(db_->CreateTable(ctx, Schema(temp_parent,
                                           {Column("id", ValueType::kInt64)}))
                  .HasValue());

  const Schema persistent_child("persistent_fk_child",
                                {Column("pid", ValueType::kInt64)});
  ASSERT_TRUE(db_->CreateTable(ctx, persistent_child).HasValue());
  const Status child_res =
      db_->SetTableForeignKeys(ctx, "persistent_fk_child",
                               {TableForeignKey{.name = {},
                                                .child_columns = {"pid"},
                                                .parent_table = temp_parent,
                                                .parent_columns = {"id"},
                                                .enforced = true}});

  EXPECT_EQ(child_res.GetCode(), StatusCode::kInvalidArgument);
  // Legacy column-level Constraint::kForeign is retired on CreateTable.
  const Schema legacy_child(
      "legacy_fk_child",
      {Column("pid", ValueType::kInt64,
              Constraint(Constraint::kForeign, Value(temp_parent + "(id)")))});
  EXPECT_EQ(db_->CreateTable(ctx, legacy_child).GetStatus().GetCode(),
            StatusCode::kInvalidArgument);
  ASSERT_SUCCESS(ctx.txn_.Abort());
}

TEST_F(DatabaseExtraTest, DropTableCommitHookRemovesTlcsBackupAndTempSidecars) {
  const Schema schema("tlcs_bak_drop", {Column("id", ValueType::kInt64)});
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db_->BeginContext();
    auto tbl = db_->CreateTable(ctx, schema);
    ASSERT_TRUE(tbl.HasValue()) << tbl.GetStatus();
    first_pid = tbl.Value().FirstPageId();
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::string tlcs_base =
      prefix_ + ".db.tlcs." + std::to_string(first_pid);
  const std::string bak_path = tlcs_base + ".bak.1";
  const std::string tmp_path = tlcs_base + ".tmp.2";
  {
    std::ofstream f1(bak_path, std::ios::binary | std::ios::trunc);
    f1 << "bak";
    std::ofstream f2(tmp_path, std::ios::binary | std::ios::trunc);
    f2 << "tmp";
  }
  ASSERT_TRUE(std::filesystem::exists(bak_path));
  ASSERT_TRUE(std::filesystem::exists(tmp_path));

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropTable(ctx, "tlcs_bak_drop"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  EXPECT_FALSE(std::filesystem::exists(bak_path));
  EXPECT_FALSE(std::filesystem::exists(tmp_path));
}

TEST_F(DatabaseExtraTest, GetOrAddFunctionDistinguishesArityOverloads) {
  const auto serialize = [](const Function& f) {
    std::stringstream ss;
    Encoder e(ss);
    e << f;
    return ss.str();
  };

  {
    TransactionContext ctx = db_->BeginContext();
    auto fn1 = db_->GetOrAddFunction(ctx, "ov_fn", 1);
    auto fn2 = db_->GetOrAddFunction(ctx, "ov_fn", 2);
    ASSERT_TRUE(fn1.HasValue()) << fn1.GetStatus();
    ASSERT_TRUE(fn2.HasValue()) << fn2.GetStatus();
    EXPECT_NE(serialize(fn1.Value()), serialize(fn2.Value()));
    EXPECT_EQ(serialize(fn1.Value()), serialize(Function("ov_fn", 1)));
    EXPECT_EQ(serialize(fn2.Value()), serialize(Function("ov_fn", 2)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext verify = db_->BeginContext();
  auto fn1_again = db_->GetOrAddFunction(verify, "OV_FN", 1);
  auto fn2_again = db_->GetOrAddFunction(verify, "OV_FN", 2);
  ASSERT_TRUE(fn1_again.HasValue()) << fn1_again.GetStatus();
  ASSERT_TRUE(fn2_again.HasValue()) << fn2_again.GetStatus();
  EXPECT_EQ(serialize(fn1_again.Value()), serialize(Function("ov_fn", 1)));
  EXPECT_EQ(serialize(fn2_again.Value()), serialize(Function("ov_fn", 2)));
}

TEST_F(DatabaseExtraTest,
       PutMaterializedViewDefinitionRejectsCommittedTableAndViewCollisions) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ctx, Schema("plain_tbl_mv",
                                             {Column("id", ValueType::kInt64)}))
                    .HasValue());
    ASSERT_SUCCESS(
        db_->PutViewDefinition(ctx, "plain_view_mv", "SELECT 1", false));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ctx = db_->BeginContext();
  const Status on_table =
      db_->PutMaterializedViewDefinition(ctx, "plain_tbl_mv", "SELECT 1");
  const Status on_view =
      db_->PutMaterializedViewDefinition(ctx, "plain_view_mv", "SELECT 1");

  EXPECT_EQ(on_table.GetCode(), StatusCode::kAlreadyExists);
  EXPECT_EQ(on_view.GetCode(), StatusCode::kAlreadyExists);
  ASSERT_SUCCESS(ctx.txn_.Abort());
}

TEST_F(DatabaseExtraTest,
       DropTableRejectsForeignKeyChildCommittedAfterSnapshot) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ctx, Schema("fk_snap_parent",
                                             {Column("id", ValueType::kInt64)}))
                    .HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext drop_ctx = db_->BeginContext();
  {
    TransactionContext child_ctx = db_->BeginContext();
    const Schema child_schema("fk_snap_child",
                              {Column("pid", ValueType::kInt64)});
    ASSERT_TRUE(db_->CreateTable(child_ctx, child_schema).HasValue());
    ASSERT_SUCCESS(db_->SetTableForeignKeys(
        child_ctx, "fk_snap_child",
        {TableForeignKey{.name = {},
                         .child_columns = {"pid"},
                         .parent_table = "fk_snap_parent",
                         .parent_columns = {"id"},
                         .enforced = true}}));
    ASSERT_SUCCESS(child_ctx.PreCommit());
  }

  const Status drop_status = db_->DropTable(drop_ctx, "fk_snap_parent");

  EXPECT_EQ(drop_status.GetCode(), StatusCode::kConflicts);
  ASSERT_SUCCESS(drop_ctx.txn_.Abort());
}

TEST_F(DatabaseExtraTest, LegacyColumnForeignKeyFailsClosedOnOpenAndRead) {
  const std::string path = "legacy_col_fk_" + RandomString();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    TransactionContext ctx = db->BeginContext();
    Schema sc("old_fk",
              {Column("pid", ValueType::kInt64,
                      Constraint(Constraint::kForeign, Value("parent(id)")))});
    Table legacy_tbl(sc, /*first_pid=*/999, /*incarnation=*/1);
    std::string encoded;
    Encoder enc(encoded);
    enc << legacy_tbl;
    ASSERT_SUCCESS(enc.GetStatus());
    constexpr page_id_t kTestTableCatalogRoot = 1;
    BPlusTree cat_tree(kTestTableCatalogRoot);
    ASSERT_SUCCESS(cat_tree.Insert(ctx.txn_, "old_fk", encoded));
    ASSERT_SUCCESS(ctx.PreCommit());

    TransactionContext ro = db->BeginReadOnlyContext();
    EXPECT_EQ(db->GetTable(ro, "old_fk").GetStatus().GetCode(),
              StatusCode::kCorrupt);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  const auto reopened = Database::Create(path);

  EXPECT_FALSE(reopened.HasValue());
  EXPECT_EQ(reopened.GetStatus().GetCode(), StatusCode::kCorrupt);
}

TEST_F(DatabaseExtraTest,
       UpdateStatisticsRejectsSchemaMismatchAndRefreshRepairs) {
  Schema schema("stats_validate_tbl", {Column("a", ValueType::kInt64)});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ctx, schema).HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Wrong column type must be rejected by UpdateStatistics.
  {
    TransactionContext ctx = db_->BeginContext();
    TableStatistics bad_type(
        Schema("other", {Column("a", ValueType::kVarChar)}));
    const Status st =
        db_->UpdateStatistics(ctx, "stats_validate_tbl", bad_type);
    EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
    ASSERT_SUCCESS(ctx.Abort());
  }

  // Wrong column count must be rejected by UpdateStatistics.
  {
    TransactionContext ctx = db_->BeginContext();
    TableStatistics bad_count(Schema(
        "other",
        {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)}));
    const Status st =
        db_->UpdateStatistics(ctx, "stats_validate_tbl", bad_count);
    EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
    ASSERT_SUCCESS(ctx.Abort());
  }

  // RefreshStatistics succeeds cleanly.
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "stats_validate_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(DatabaseExtraTest, ViewDropGuardIgnoresNestedBlockComments) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ctx, Schema("real_tbl",
                                             {Column("a", ValueType::kInt64)}))
                    .HasValue());
    ASSERT_TRUE(db_->CreateTable(ctx, Schema("comment_tbl",
                                             {Column("a", ValueType::kInt64)}))
                    .HasValue());
    ASSERT_SUCCESS(db_->PutViewDefinition(
        ctx, "nested_comment_view",
        "SELECT /* outer /* inner */ a FROM comment_tbl */ a FROM real_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // comment_tbl is only mentioned inside a nested block comment, so DROP TABLE
  // must NOT be rejected as a view dependency.
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropTable(ctx, "comment_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(DatabaseExtraTest, CollectOutOfLineGarbagePreservesTempTableValues) {
  const std::string phys =
      MakeTempTablePhysicalName(TempTableSessionScope(), "temp_ool_gc");
  const Schema schema(phys, {Column("id", ValueType::kInt64),
                             Column("payload", ValueType::kVarChar)});
  const std::string big(size_t{40} * 1024, 'Z');
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(ctx, schema));
    for (int i = 0; i < 3; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(static_cast<int64_t>(i)),
                                            Value(std::string(big))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_TRUE(db_->WriteCheckpoint().HasValue());

  ASSIGN_OR_ASSERT_FAIL(OutOfLineGcResult, gc_res,
                        db_->CollectOutOfLineGarbage());
  EXPECT_EQ(gc_res.dead_values_removed, 0U);
  EXPECT_GE(gc_res.live_values, 3U);

  {
    TransactionContext ctx = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable(phys));
    Iterator iter = tbl->BeginFullScan(ctx.txn_);
    int count = 0;
    while (iter.IsValid()) {
      EXPECT_EQ((*iter)[1].value.varchar_value, big);
      ++count;
      ++iter;
    }
    ASSERT_SUCCESS(iter.GetStatus());
    EXPECT_EQ(count, 3);
  }
}

TEST_F(DatabaseExtraTest,
       MintedTempNamesPreserveMoreThanSixtyFourAndSessionTempVisibleToWorker) {
  std::vector<std::string> minted;
  minted.reserve(100);
  for (int i = 0; i < 100; ++i) {
    minted.push_back(
        MakeTempTablePhysicalName(777, "batch_temp_" + std::to_string(i)));
  }

  for (const std::string& name : minted) {
    EXPECT_TRUE(ConsumeMintedTempTablePhysicalName(name));
  }

  const uint64_t prev_scope = TempTableSessionScope();
  SetTempTableSessionScope(9001);
  const uint64_t db_id = db_->CatalogInstanceId();
  const std::string phys = MakeTempTablePhysicalName(9001, "worker_vis");
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(
        db_->CreateTable(ctx, Schema(phys, {Column("id", ValueType::kInt64)}))
            .HasValue());
    TempTableRegistry(db_id)["worker_vis"] = phys;
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext session_ctx = db_->BeginReadOnlyContext();
  std::atomic<bool> worker_saw_table{false};
  std::thread worker([&] {
    // Worker thread has tl_temp_table_session_scope == 0, yet must resolve the
    // session temp table captured on session_ctx.
    EXPECT_EQ(TempTableSessionScope(), 0U);
    auto tbl_or = session_ctx.GetTable("worker_vis");
    worker_saw_table.store(tbl_or.HasValue() &&
                           tbl_or.Value()->GetSchema().Name() == phys);
  });
  worker.join();
  EXPECT_TRUE(worker_saw_table.load());

  {
    TransactionContext drop_ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropTable(drop_ctx, phys));
    ASSERT_SUCCESS(drop_ctx.PreCommit());
  }
  ClearSessionTempTables();
  SetTempTableSessionScope(prev_scope);
}

TEST_F(DatabaseExtraTest,
       StreamFallbackExternalSortRebuildsHighDuplicityIndex) {
  const Schema schema("dup_compact_tbl", {Column("id", ValueType::kInt64),
                                          Column("grp", ValueType::kInt64),
                                          Column("pad", ValueType::kVarChar)});
  constexpr int64_t kRows = 6000;
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(ctx, schema));
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "dup_compact_tbl",
        IndexSchema("idx_grp", {1}, {0}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl_idx,
                          db_->GetTable(ctx, "dup_compact_tbl"));
    const std::string pad(128, 'd');
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_TRUE(tbl_idx
                      .Insert(ctx.txn_, Row({Value(i), Value(i % 2),
                                             Value(std::string(pad))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Tighten storage pool limit so staging in CompactTableToTlcs spills to the
  // multi-run SpillStore external-merge stream_fallback path (X-16) and
  // rebuilds the high-duplicity non-unique secondary index cleanly.
  {
    const auto prev_storage_limit =
        ProcessMemoryBudget::Global().StoragePoolLimit();
    ProcessMemoryBudget::Global().SetStoragePoolLimitForTest(size_t{32} * 1024);
    TransactionContext ctx = db_->BeginContext();
    const Status st = db_->CompactTableToTlcs(ctx, "dup_compact_tbl");
    ProcessMemoryBudget::Global().SetStoragePoolLimitForTest(
        prev_storage_limit);
    ASSERT_SUCCESS(st);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "dup_compact_tbl"));
    ASSERT_EQ(tbl.IndexCount(), 1U);
    Iterator it = tbl.BeginIndexScan(ro.txn_, tbl.GetIndex(0),
                                     Value(int64_t{1}), Value(int64_t{1}));
    size_t matched = 0;
    while (it.IsValid()) {
      EXPECT_EQ((*it)[1].value.int_value, 1);
      ++matched;
      ++it;
    }
    ASSERT_SUCCESS(it.GetStatus());
    EXPECT_EQ(matched, static_cast<size_t>(kRows / 2));
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST_F(DatabaseExtraTest, ConcurrentGetTableAndCreateIndexSucceedSafely) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db_->CreateTable(
            ctx, Schema("conc_ddl_tbl", {Column("a", ValueType::kInt64),
                                         Column("b", ValueType::kInt64)})));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 3)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  std::atomic<bool> stop{false};
  std::atomic<bool> reader_failed{false};
  std::thread reader([&] {
    while (!stop.load(std::memory_order_relaxed)) {
      TransactionContext rctx = db_->BeginReadOnlyContext();
      auto tbl_or = db_->GetTable(rctx, "conc_ddl_tbl");
      if (!tbl_or.HasValue()) {
        reader_failed.store(true, std::memory_order_relaxed);
        break;
      }
    }
  });

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateIndex(ctx, "conc_ddl_tbl",
                         IndexSchema("idx_b", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  stop.store(true, std::memory_order_relaxed);
  reader.join();
  EXPECT_FALSE(reader_failed.load());

  {
    TransactionContext verify = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(verify, "conc_ddl_tbl"));
    EXPECT_EQ(tbl.IndexCount(), 1U);
    ASSERT_SUCCESS(verify.PreCommit());
  }
}

TEST_F(DatabaseExtraTest, CompactTableToTlcsPreservesCompositeIndexEntries) {
  EXPECT_TRUE(Table::CompositeNonUniqueIndexWritesEnabled());
  db_->SetSynchronousCommit(true);
  const std::string colliding_tag = std::string(1, 'x') + std::string(14, '\0');
  const std::string colliding_alt = std::string(1, 'y') + std::string(14, '\0');
  EXPECT_EQ(Encode(Row({Value(std::string(colliding_tag))})).size(), 26U);

  const Schema schema(
      "tlcs_comp_idx",
      {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
       Column("tag", ValueType::kVarChar), Column("pad", ValueType::kVarChar)});
  RowPosition colliding_pos;
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ctx, schema).HasValue());
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "tlcs_comp_idx",
        IndexSchema("idx_k_no_inc", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "tlcs_comp_idx",
        IndexSchema("idx_k_inc", {1}, {2}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "tlcs_comp_idx",
        IndexSchema("idx_id_uniq", {0}, {2}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "tlcs_comp_idx"));

    {
      const bool prev = Table::CompositeNonUniqueIndexWritesEnabled();
      Table::SetCompositeNonUniqueIndexWritesForTest(false);
      const UnwindGuard restore(
          [prev] { Table::SetCompositeNonUniqueIndexWritesForTest(prev); });
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(int64_t{0}), Value(int64_t{7}),
                                           Value("leg"), Value("p")})
                      .HasValue());
    }

    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, pos1,
        tbl.Insert(ctx.txn_,
                   Row{Value(int64_t{1}), Value(int64_t{7}),
                       Value(std::string(colliding_tag)), Value("p")}));
    colliding_pos = pos1;
    ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(int64_t{2}), Value(int64_t{7}),
                                         Value("t2"), Value("p")})
                    .HasValue());
    ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(int64_t{3}), Value(int64_t{9}),
                                         Value("t3"), Value("p")})
                    .HasValue());
    ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(int64_t{4}), Value(int64_t{9}),
                                         Value("t4"), Value("p")})
                    .HasValue());
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row{Value(), Value(), Value("n1"), Value("p")})
            .HasValue());
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row{Value(), Value(), Value("n2"), Value("p")})
            .HasValue());
    ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(int64_t{5}), Value(),
                                         Value("n3"), Value("p")})
                    .HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext aborted = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(aborted, "tlcs_comp_idx"));
    ASSERT_TRUE(tbl.Update(aborted.txn_, colliding_pos,
                           Row{Value(int64_t{1}), Value(int64_t{7}),
                               Value(std::string(colliding_alt)), Value("p")})
                    .HasValue());
    ASSERT_SUCCESS(aborted.Abort());
  }

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_comp_idx",
                                           /*write_checkpoint=*/true,
                                           /*refresh_statistics=*/false));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto verify_state = [&]() {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "tlcs_comp_idx"));
    ASSERT_EQ(tbl.IndexCount(), 3U);

    {
      LsmIndex raw(tbl.GetIndex(0).Root());
      LsmIndexIterator it = raw.Begin(ro.txn_);
      it.EnableStableLeafCache();
      size_t count = 0;
      for (; it.IsValid(); ++it) {
        Row decoded_key;
        std::string prefix;
        bool is_composite = false;
        RowPosition pos;
        ASSERT_SUCCESS(IndexScanIterator::DecodeIndexKeyOrComposite(
            it.KeyView(), 1, &decoded_key, &prefix, &is_composite, &pos));
        EXPECT_TRUE(is_composite);
        EXPECT_TRUE(it.Value().empty());
        ++count;
      }
      EXPECT_EQ(it.GetStatus(), Status::kSuccess);
      EXPECT_EQ(count, 8U);
    }

    {
      LsmIndex raw(tbl.GetIndex(1).Root());
      LsmIndexIterator it = raw.Begin(ro.txn_);
      it.EnableStableLeafCache();
      size_t count = 0;
      for (; it.IsValid(); ++it) {
        Row decoded_key;
        std::string prefix;
        bool is_composite = false;
        RowPosition pos;
        ASSERT_SUCCESS(IndexScanIterator::DecodeIndexKeyOrComposite(
            it.KeyView(), 1, &decoded_key, &prefix, &is_composite, &pos));
        EXPECT_TRUE(is_composite);
        ASSIGN_OR_ASSERT_FAIL(Row, inc_row, Decode<Row>(it.Value()));
        EXPECT_EQ(inc_row.Count(), 1U);
        ++count;
      }
      EXPECT_EQ(it.GetStatus(), Status::kSuccess);
      EXPECT_EQ(count, 8U);
    }

    {
      LsmIndex raw(tbl.GetIndex(2).Root());
      LsmIndexIterator it = raw.Begin(ro.txn_);
      it.EnableStableLeafCache();
      size_t null_composite = 0;
      size_t non_null_single = 0;
      for (; it.IsValid(); ++it) {
        Row decoded_key;
        std::string prefix;
        bool is_composite = false;
        RowPosition pos;
        ASSERT_SUCCESS(IndexScanIterator::DecodeIndexKeyOrComposite(
            it.KeyView(), 1, &decoded_key, &prefix, &is_composite, &pos));
        if (decoded_key[0].IsNull()) {
          EXPECT_TRUE(is_composite);
          ++null_composite;
        } else {
          EXPECT_FALSE(is_composite);
          ++non_null_single;
        }
      }
      EXPECT_EQ(it.GetStatus(), Status::kSuccess);
      EXPECT_EQ(null_composite, 2U);
      EXPECT_EQ(non_null_single, 6U);
    }

    std::set<int64_t> k7_ids;
    std::string id1_tag;
    IndexScanIterator scan(tbl, tbl.GetIndex(1), ro.txn_, Value(int64_t{7}),
                           Value(int64_t{7}), /*ascending=*/true);
    for (; scan.IsValid(); ++scan) {
      const int64_t id = (*scan)[0].AsInt64();
      k7_ids.insert(id);
      if (id == 1) {
        id1_tag = std::string(scan.Include()[0].AsStringView());
      }
    }
    EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
    EXPECT_EQ(k7_ids, (std::set<int64_t>{0, 1, 2}));
    EXPECT_EQ(id1_tag, colliding_tag);
    ASSERT_SUCCESS(ro.PreCommit());
  };

  verify_state();

  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();

  verify_state();
}

TEST_F(DatabaseExtraTest,
       CompactTableToTlcsStreamFallbackPreservesCompositeEntries) {
  const Schema schema(
      "tlcs_comp_stream",
      {Column("id", ValueType::kInt64), Column("grp", ValueType::kInt64),
       Column("tag", ValueType::kVarChar), Column("pad", ValueType::kVarChar)});
  constexpr int64_t kRows = 3000;
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ctx, schema).HasValue());
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "tlcs_comp_stream",
        IndexSchema("idx_grp_no_inc", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "tlcs_comp_stream",
        IndexSchema("idx_grp_inc", {1}, {2}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "tlcs_comp_stream",
        IndexSchema("idx_id_uniq", {0}, {2}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "tlcs_comp_stream"));
    const std::string pad(128, 'p');
    for (int64_t i = 0; i < kRows; ++i) {
      const Value id = (i % 500 == 0) ? Value() : Value(i);
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{id, Value(i % 3),
                                           Value("t" + std::to_string(i % 10)),
                                           Value(std::string(pad))})
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    const auto prev_storage_limit =
        ProcessMemoryBudget::Global().StoragePoolLimit();
    const UnwindGuard restore_limit([prev_storage_limit] {
      ProcessMemoryBudget::Global().SetStoragePoolLimitForTest(
          prev_storage_limit);
    });
    ProcessMemoryBudget::Global().SetStoragePoolLimitForTest(size_t{32} * 1024);
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_comp_stream"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "tlcs_comp_stream"));
    ASSERT_EQ(tbl.IndexCount(), 3U);

    {
      LsmIndex raw(tbl.GetIndex(0).Root());
      LsmIndexIterator it = raw.Begin(ro.txn_);
      it.EnableStableLeafCache();
      size_t count = 0;
      for (; it.IsValid(); ++it) {
        Row decoded_key;
        std::string prefix;
        bool is_composite = false;
        RowPosition pos;
        ASSERT_SUCCESS(IndexScanIterator::DecodeIndexKeyOrComposite(
            it.KeyView(), 1, &decoded_key, &prefix, &is_composite, &pos));
        EXPECT_TRUE(is_composite);
        EXPECT_TRUE(it.Value().empty());
        ++count;
      }
      EXPECT_EQ(it.GetStatus(), Status::kSuccess);
      EXPECT_EQ(count, static_cast<size_t>(kRows));
    }

    {
      LsmIndex raw(tbl.GetIndex(1).Root());
      LsmIndexIterator it = raw.Begin(ro.txn_);
      it.EnableStableLeafCache();
      size_t count = 0;
      for (; it.IsValid(); ++it) {
        Row decoded_key;
        std::string prefix;
        bool is_composite = false;
        RowPosition pos;
        ASSERT_SUCCESS(IndexScanIterator::DecodeIndexKeyOrComposite(
            it.KeyView(), 1, &decoded_key, &prefix, &is_composite, &pos));
        EXPECT_TRUE(is_composite);
        ASSIGN_OR_ASSERT_FAIL(Row, inc_row, Decode<Row>(it.Value()));
        EXPECT_EQ(inc_row.Count(), 1U);
        ++count;
      }
      EXPECT_EQ(it.GetStatus(), Status::kSuccess);
      EXPECT_EQ(count, static_cast<size_t>(kRows));
    }

    {
      LsmIndex raw(tbl.GetIndex(2).Root());
      LsmIndexIterator it = raw.Begin(ro.txn_);
      it.EnableStableLeafCache();
      size_t null_composite = 0;
      size_t non_null_single = 0;
      for (; it.IsValid(); ++it) {
        Row decoded_key;
        std::string prefix;
        bool is_composite = false;
        RowPosition pos;
        ASSERT_SUCCESS(IndexScanIterator::DecodeIndexKeyOrComposite(
            it.KeyView(), 1, &decoded_key, &prefix, &is_composite, &pos));
        if (decoded_key[0].IsNull()) {
          EXPECT_TRUE(is_composite);
          ++null_composite;
        } else {
          EXPECT_FALSE(is_composite);
          ++non_null_single;
        }
      }
      EXPECT_EQ(it.GetStatus(), Status::kSuccess);
      EXPECT_EQ(null_composite, 6U);
      EXPECT_EQ(non_null_single, static_cast<size_t>(kRows - 6));
    }

    size_t matched = 0;
    IndexScanIterator scan(tbl, tbl.GetIndex(1), ro.txn_, Value(int64_t{1}),
                           Value(int64_t{1}), /*ascending=*/true);
    for (; scan.IsValid(); ++scan) {
      EXPECT_EQ((*scan)[1], Value(int64_t{1}));
      ++matched;
    }
    EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
    EXPECT_EQ(matched, static_cast<size_t>(kRows / 3));
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

namespace {

size_t CountTlcsSidecars(const std::string& tlcs_path, std::string_view infix) {
  const std::filesystem::path p(tlcs_path);
  const std::filesystem::path dir = p.has_parent_path() ? p.parent_path() : ".";
  const std::string prefix = p.filename().string() + std::string(infix);
  std::error_code ec;
  size_t count = 0;
  for (std::filesystem::directory_iterator it(dir, ec), end; !ec && it != end;
       it.increment(ec)) {
    if (it->path().filename().string().starts_with(prefix)) {
      ++count;
    }
  }
  return count;
}

std::vector<char> ReadBinaryFile(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  EXPECT_TRUE(in.good()) << path;
  return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

using ExpectedIndexedRows = std::map<int64_t, std::pair<int64_t, std::string>>;

void InsertIndexedRowsRange(Database* db, std::string_view table_name,
                            int64_t begin_id, int64_t end_id,
                            ExpectedIndexedRows* expected_out) {
  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, table_name));
  for (int64_t i = begin_id; i < end_id; ++i) {
    const int64_t grp = i % 7;
    std::string tag = "tag_" + std::to_string(i) + "_" +
                      std::string(960, static_cast<char>('a' + (i % 26)));
    ASSERT_TRUE(tbl.Insert(ctx.txn_,
                           Row({Value(i), Value(grp), Value(std::string(tag))}))
                    .HasValue());
    expected_out->emplace(i, std::make_pair(grp, std::move(tag)));
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

void SetupIndexedCompactTable(Database* db, std::string_view table_name,
                              int64_t initial_rows,
                              ExpectedIndexedRows* expected_out,
                              page_id_t* first_pid_out) {
  const Schema schema(table_name, {Column("id", ValueType::kInt64),
                                   Column("grp", ValueType::kInt64),
                                   Column("tag", ValueType::kVarChar)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    *first_pid_out = tbl.FirstPageId();
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, table_name, IndexSchema("idx_id", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, table_name,
        IndexSchema("idx_grp", {1}, {2}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  InsertIndexedRowsRange(db, table_name, 0, initial_rows, expected_out);
}

void EvictSomeTablePages(Database* db, std::string_view table_name,
                         int64_t* next_id, ExpectedIndexedRows* expected_out) {
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    PageManager* pm = ctx.txn_.GetPageManager();
    ASSERT_NE(pm, nullptr);
    pm->SetBufferPoolLimitBytesForTest(size_t{512} * 1024);
    ASSERT_SUCCESS(pm->EvictColdPagesForTest(0));
    ASSERT_GT(pm->EvictedPageCount(), 0U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const int64_t start_id = *next_id;
  *next_id += 40;
  InsertIndexedRowsRange(db, table_name, start_id, *next_id, expected_out);
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    PageManager* pm = ro.txn_.GetPageManager();
    ASSERT_NE(pm, nullptr);
    ASSERT_GT(pm->EvictedPageCount(), 0U);
    ASSERT_GT(pm->ResidentBytes(), 0U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

void VerifyIndexedTableMatches(Database* db, std::string_view table_name,
                               const ExpectedIndexedRows& expected) {
  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, table_name));
  ASSERT_EQ(tbl.IndexCount(), 2U);
  PageManager* pm = ro.txn_.GetPageManager();
  ASSERT_NE(pm, nullptr);
  EXPECT_EQ(pm->LsmUncommittedStateForTest(tbl.GetIndex(0).Root()), 0U);
  EXPECT_EQ(pm->LsmUncommittedStateForTest(tbl.GetIndex(1).Root()), 0U);

  ExpectedIndexedRows full_scan_rows;
  {
    Iterator it = tbl.BeginFullScan(ro.txn_);
    while (it.IsValid()) {
      const Row r = *it;
      ASSERT_TRUE(r.IsValid());
      const int64_t id = r[0].value.int_value;
      const int64_t grp = r[1].value.int_value;
      full_scan_rows.emplace(
          id, std::make_pair(grp, std::string(r[2].value.varchar_value)));
      ++it;
    }
    ASSERT_SUCCESS(it.GetStatus());
  }
  EXPECT_EQ(full_scan_rows, expected);

  ASSERT_FALSE(expected.empty());
  const int64_t first_key = expected.begin()->first;
  const int64_t mid_key =
      std::next(expected.begin(),
                static_cast<std::ptrdiff_t>(expected.size() / 2))
          ->first;
  const int64_t last_key = expected.rbegin()->first;
  for (const int64_t probe : {first_key, mid_key, last_key}) {
    Iterator pk_it = tbl.BeginIndexScan(ro.txn_, tbl.GetIndex(0), Value(probe),
                                        Value(probe));
    ASSERT_TRUE(pk_it.IsValid()) << "missing unique key " << probe;
    const Row r = *pk_it;
    EXPECT_EQ(r[0].value.int_value, probe);
    EXPECT_EQ(r[1].value.int_value, expected.at(probe).first);
    EXPECT_EQ(r[2].value.varchar_value, expected.at(probe).second);
    ++pk_it;
    EXPECT_FALSE(pk_it.IsValid());
    ASSERT_SUCCESS(pk_it.GetStatus());
  }
  {
    Iterator missing_it = tbl.BeginIndexScan(
        ro.txn_, tbl.GetIndex(0), Value(last_key + 100), Value(last_key + 100));
    EXPECT_FALSE(missing_it.IsValid());
    ASSERT_SUCCESS(missing_it.GetStatus());
  }
  {
    const int64_t range_lo = first_key + 5;
    const int64_t range_hi = std::min(last_key, range_lo + 15);
    std::set<int64_t> expected_range;
    for (const auto& [k, _] : expected) {
      if (k >= range_lo && k <= range_hi) {
        expected_range.insert(k);
      }
    }
    std::set<int64_t> actual_range;
    Iterator range_it = tbl.BeginIndexScan(ro.txn_, tbl.GetIndex(0),
                                           Value(range_lo), Value(range_hi));
    while (range_it.IsValid()) {
      const Row r = *range_it;
      actual_range.insert(r[0].value.int_value);
      ++range_it;
    }
    ASSERT_SUCCESS(range_it.GetStatus());
    EXPECT_EQ(actual_range, expected_range);
  }

  ExpectedIndexedRows expected_grp3;
  for (const auto& [k, v] : expected) {
    if (v.first == 3) {
      expected_grp3.emplace(k, v);
    }
  }
  ExpectedIndexedRows actual_grp3;
  IndexScanIterator grp_it(tbl, tbl.GetIndex(1), ro.txn_, Value(int64_t{3}),
                           Value(int64_t{3}), /*ascending=*/true);
  for (; grp_it.IsValid(); ++grp_it) {
    const Row& r = *grp_it;
    ASSERT_TRUE(r.IsValid());
    const int64_t id = r[0].value.int_value;
    const int64_t grp = r[1].value.int_value;
    EXPECT_EQ(grp, 3);
    const std::string tag(grp_it.Include()[0].AsStringView());
    EXPECT_EQ(tag, std::string(r[2].value.varchar_value));
    actual_grp3.emplace(id, std::make_pair(grp, tag));
  }
  ASSERT_SUCCESS(grp_it.GetStatus());
  EXPECT_EQ(actual_grp3, expected_grp3);

  ASSERT_SUCCESS(ro.PreCommit());
}

}  // namespace

TEST_F(DatabaseExtraTest,
       CompactTableToTlcsRetriesTransientIndexCommitConflict) {
  db_->SetSynchronousCommit(true);
  ExpectedIndexedRows expected;
  page_id_t first_pid = 0;
  int64_t next_id = 180;
  SetupIndexedCompactTable(db_.get(), "tlcs_retry_idx", next_id, &expected,
                           &first_pid);
  EvictSomeTablePages(db_.get(), "tlcs_retry_idx", &next_id, &expected);

  int hook_calls = 0;
  const UnwindGuard clear_hook(
      [&] { db_->SetBeforeCompactIndexCommitHookForTest({}); });
  db_->SetBeforeCompactIndexCommitHookForTest([&]() -> Status {
    if (hook_calls++ == 0) {
      return Status::kConflicts;
    }
    return Status::kSuccess;
  });

  Status compact_st = Status::kUnknown;
  {
    TransactionContext ctx = db_->BeginContext();
    compact_st = db_->CompactTableToTlcs(ctx, "tlcs_retry_idx");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  ASSERT_SUCCESS(compact_st);
  EXPECT_EQ(hook_calls, 2);
  const std::string tlcs_path =
      prefix_ + ".db.tlcs." + std::to_string(first_pid);
  EXPECT_TRUE(std::filesystem::exists(tlcs_path));
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".bak."), 0U);
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".tmp."), 0U);
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "tlcs_retry_idx"));
    EXPECT_NE(tbl.GetBackingTlcsStore(), nullptr);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  VerifyIndexedTableMatches(db_.get(), "tlcs_retry_idx", expected);

  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();

  VerifyIndexedTableMatches(db_.get(), "tlcs_retry_idx", expected);
}

TEST_F(DatabaseExtraTest,
       CompactTableToTlcsPermanentCommitFailureRollsBackInitialCompaction) {
  db_->SetSynchronousCommit(true);
  ExpectedIndexedRows expected;
  page_id_t first_pid = 0;
  int64_t next_id = 180;
  SetupIndexedCompactTable(db_.get(), "tlcs_fail_init", next_id, &expected,
                           &first_pid);
  std::shared_ptr<TableIncarnation> incarnation;
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "tlcs_fail_init"));
    incarnation = tbl.IncarnationState();
    ASSERT_NE(incarnation, nullptr);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  const std::string tlcs_path =
      prefix_ + ".db.tlcs." + std::to_string(first_pid);

  const UnwindGuard clear_hook(
      [&] { db_->SetBeforeCompactIndexCommitHookForTest({}); });

  EvictSomeTablePages(db_.get(), "tlcs_fail_init", &next_id, &expected);
  int io_calls = 0;
  db_->SetBeforeCompactIndexCommitHookForTest([&]() -> Status {
    ++io_calls;
    return Status::kIOError;
  });

  Status io_st = Status::kUnknown;
  {
    TransactionContext ctx = db_->BeginContext();
    io_st = db_->CompactTableToTlcs(ctx, "tlcs_fail_init");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  EXPECT_EQ(io_st, Status::kIOError);
  EXPECT_EQ(io_calls, 1);
  EXPECT_FALSE(std::filesystem::exists(tlcs_path));
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".bak."), 0U);
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".tmp."), 0U);
  EXPECT_TRUE(db_->IsCurrentIncarnation("tlcs_fail_init", incarnation));
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "tlcs_fail_init"));
    EXPECT_EQ(tbl.GetBackingTlcsStore(), nullptr);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  VerifyIndexedTableMatches(db_.get(), "tlcs_fail_init", expected);

  EvictSomeTablePages(db_.get(), "tlcs_fail_init", &next_id, &expected);
  int conflict_calls = 0;
  db_->SetBeforeCompactIndexCommitHookForTest([&]() -> Status {
    ++conflict_calls;
    return Status::kConflicts;
  });

  Status conflict_st = Status::kUnknown;
  {
    TransactionContext ctx = db_->BeginContext();
    conflict_st = db_->CompactTableToTlcs(ctx, "tlcs_fail_init");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  EXPECT_EQ(conflict_st, Status::kConflicts);
  EXPECT_EQ(conflict_calls, 17);
  EXPECT_FALSE(std::filesystem::exists(tlcs_path));
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".bak."), 0U);
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".tmp."), 0U);
  EXPECT_TRUE(db_->IsCurrentIncarnation("tlcs_fail_init", incarnation));
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "tlcs_fail_init"));
    EXPECT_EQ(tbl.GetBackingTlcsStore(), nullptr);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  VerifyIndexedTableMatches(db_.get(), "tlcs_fail_init", expected);

  db_->SetBeforeCompactIndexCommitHookForTest({});
  InsertIndexedRowsRange(db_.get(), "tlcs_fail_init", next_id, next_id + 10,
                         &expected);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_fail_init"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  EXPECT_TRUE(std::filesystem::exists(tlcs_path));
  VerifyIndexedTableMatches(db_.get(), "tlcs_fail_init", expected);
  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();
  VerifyIndexedTableMatches(db_.get(), "tlcs_fail_init", expected);
}

TEST_F(DatabaseExtraTest,
       CompactTableToTlcsPermanentCommitFailureRollsBackRecompaction) {
  db_->SetSynchronousCommit(true);
  ExpectedIndexedRows expected;
  page_id_t first_pid = 0;
  SetupIndexedCompactTable(db_.get(), "tlcs_fail_recompact", 180, &expected,
                           &first_pid);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_fail_recompact"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::string tlcs_path =
      prefix_ + ".db.tlcs." + std::to_string(first_pid);
  ASSERT_TRUE(std::filesystem::exists(tlcs_path));
  const std::vector<char> pre_tlcs_bytes = ReadBinaryFile(tlcs_path);

  int64_t next_id = 360;
  InsertIndexedRowsRange(db_.get(), "tlcs_fail_recompact", 180, next_id,
                         &expected);
  std::shared_ptr<TableIncarnation> incarnation;
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "tlcs_fail_recompact"));
    incarnation = tbl.IncarnationState();
    ASSERT_NE(incarnation, nullptr);
    ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  const UnwindGuard clear_hook(
      [&] { db_->SetBeforeCompactIndexCommitHookForTest({}); });

  EvictSomeTablePages(db_.get(), "tlcs_fail_recompact", &next_id, &expected);
  int io_calls = 0;
  db_->SetBeforeCompactIndexCommitHookForTest([&]() -> Status {
    ++io_calls;
    return Status::kIOError;
  });

  Status io_st = Status::kUnknown;
  {
    TransactionContext ctx = db_->BeginContext();
    io_st = db_->CompactTableToTlcs(ctx, "tlcs_fail_recompact");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  EXPECT_EQ(io_st, Status::kIOError);
  EXPECT_EQ(io_calls, 1);
  ASSERT_TRUE(std::filesystem::exists(tlcs_path));
  EXPECT_EQ(ReadBinaryFile(tlcs_path), pre_tlcs_bytes);
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".bak."), 0U);
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".tmp."), 0U);
  EXPECT_TRUE(db_->IsCurrentIncarnation("tlcs_fail_recompact", incarnation));
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "tlcs_fail_recompact"));
    EXPECT_NE(tbl.GetBackingTlcsStore(), nullptr);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  VerifyIndexedTableMatches(db_.get(), "tlcs_fail_recompact", expected);

  EvictSomeTablePages(db_.get(), "tlcs_fail_recompact", &next_id, &expected);
  int conflict_calls = 0;
  db_->SetBeforeCompactIndexCommitHookForTest([&]() -> Status {
    ++conflict_calls;
    return Status::kConflicts;
  });

  Status conflict_st = Status::kUnknown;
  {
    TransactionContext ctx = db_->BeginContext();
    conflict_st = db_->CompactTableToTlcs(ctx, "tlcs_fail_recompact");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  EXPECT_EQ(conflict_st, Status::kConflicts);
  EXPECT_EQ(conflict_calls, 17);
  ASSERT_TRUE(std::filesystem::exists(tlcs_path));
  EXPECT_EQ(ReadBinaryFile(tlcs_path), pre_tlcs_bytes);
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".bak."), 0U);
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".tmp."), 0U);
  EXPECT_TRUE(db_->IsCurrentIncarnation("tlcs_fail_recompact", incarnation));
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "tlcs_fail_recompact"));
    EXPECT_NE(tbl.GetBackingTlcsStore(), nullptr);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  VerifyIndexedTableMatches(db_.get(), "tlcs_fail_recompact", expected);

  db_->SetBeforeCompactIndexCommitHookForTest({});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_fail_recompact"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  EXPECT_NE(ReadBinaryFile(tlcs_path), pre_tlcs_bytes);
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".bak."), 0U);
  EXPECT_EQ(CountTlcsSidecars(tlcs_path, ".tmp."), 0U);
  VerifyIndexedTableMatches(db_.get(), "tlcs_fail_recompact", expected);
  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();
  VerifyIndexedTableMatches(db_.get(), "tlcs_fail_recompact", expected);
}

TEST_F(DatabaseExtraTest,
       CompactTableToTlcsAttemptTagAvoidsLeftoverBackupCollision) {
  ExpectedIndexedRows expected;
  page_id_t first_pid = 0;
  SetupIndexedCompactTable(db_.get(), "tlcs_tag_col", 10, &expected,
                           &first_pid);
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_tag_col"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const std::string tlcs_path =
      prefix_ + ".db.tlcs." + std::to_string(first_pid);
  const std::string pid_zero_bak =
      tlcs_path + ".bak." + std::to_string(platform::GetPid()) + ".0";
  const std::string pid_zero_tmp =
      tlcs_path + ".tmp." + std::to_string(platform::GetPid()) + ".0";
  {
    std::ofstream f_bak(pid_zero_bak, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(f_bak.good());
    f_bak << "leftover_bak";
    std::ofstream f_tmp(pid_zero_tmp, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(f_tmp.good());
    f_tmp << "leftover_tmp";
  }
  const UnwindGuard cleanup_leftovers([&] {
    std::error_code ec;
    std::filesystem::remove(pid_zero_bak, ec);
    std::filesystem::remove(pid_zero_tmp, ec);
  });
  InsertIndexedRowsRange(db_.get(), "tlcs_tag_col", 10, 20, &expected);

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_tag_col"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  EXPECT_EQ(ReadBinaryFile(pid_zero_bak),
            (std::vector<char>{'l', 'e', 'f', 't', 'o', 'v', 'e', 'r', '_', 'b',
                               'a', 'k'}));
  EXPECT_EQ(ReadBinaryFile(pid_zero_tmp),
            (std::vector<char>{'l', 'e', 'f', 't', 'o', 'v', 'e', 'r', '_', 't',
                               'm', 'p'}));
  VerifyIndexedTableMatches(db_.get(), "tlcs_tag_col", expected);
}

TEST_F(DatabaseExtraTest, RecoveryHydratesColumnarStubFromDottedBackupTag) {
  SqlEngine engine(*db_);
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(RunStatement(&engine, &ctx,
                             "CREATE TABLE tlcs_bak_hyd (id INT64, s STRING)"));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "tlcs_bak_hyd"));
    first_pid = tbl.FirstPageId();
    const std::string payload(300, 'b');
    for (int i = 0; i < 20; ++i) {
      ASSERT_TRUE(RunStatement(&engine, &ctx,
                               "INSERT INTO tlcs_bak_hyd VALUES (" +
                                   std::to_string(i) + ", '" + payload + "')"));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_bak_hyd", true, false));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(RunStatement(
        &engine, &ctx, "UPDATE tlcs_bak_hyd SET s = 'hydrated' WHERE id = 1"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  db_->EmulateCrash();
  db_.reset();

  const std::string tlcs_path =
      prefix_ + ".db.tlcs." + std::to_string(first_pid);
  const std::string dotted_bak_path = tlcs_path + ".bak.42.987654321.0";
  const UnwindGuard cleanup_bak([&] {
    std::error_code ec;
    std::filesystem::remove(dotted_bak_path, ec);
  });
  std::filesystem::rename(tlcs_path, dotted_bak_path);

  db_ = Database::Create(prefix_).MoveValue();
  ASSERT_NE(db_, nullptr);
  SqlEngine verify_engine(*db_);
  TransactionContext ro = db_->BeginContext();
  std::vector<Row> updated_rows;
  ASSERT_TRUE(RunStatement(&verify_engine, &ro,
                           "SELECT s FROM tlcs_bak_hyd WHERE id = 1",
                           &updated_rows));
  ASSERT_EQ(updated_rows.size(), size_t{1});
  EXPECT_EQ(updated_rows[0][0].AsStringView(), "hydrated");
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(DatabaseExtraTest,
       CreateIndexDoesNotStallUnrelatedDdlAndHandlesConflicts) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, main_tbl,
        db_->CreateTable(ctx,
                         Schema("ci_main", {Column("id", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})));
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(
          main_tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 10)})).HasValue());
    }
    ASSERT_TRUE(db_->CreateTable(ctx, Schema("ci_other",
                                             {Column("id", ValueType::kInt64)}))
                    .HasValue());
    ASSERT_TRUE(db_->CreateTable(ctx, Schema("ci_drop",
                                             {Column("id", ValueType::kInt64)}))
                    .HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  struct Gate {
    std::mutex mu;
    std::condition_variable cv;
    std::atomic<bool> armed{true};
    bool entered{false};
    bool released{false};
    bool timed_out{false};
  };
  auto gate = std::make_shared<Gate>();
  const UnwindGuard cleanup_hook([db = db_.get()] {
    db->SetBeforeCreateIndexCatalogCommitHookForTest({});
  });
  db_->SetBeforeCreateIndexCatalogCommitHookForTest([gate] {
    if (!gate->armed.exchange(false, std::memory_order_acq_rel)) {
      return;
    }
    std::unique_lock lk(gate->mu);
    gate->entered = true;
    gate->cv.notify_all();
    gate->timed_out = !gate->cv.wait_for(lk, std::chrono::seconds(10),
                                         [gate] { return gate->released; });
  });

  Status create_idx_status = Status::kUnknown;
  Status create_idx_commit = Status::kUnknown;
  std::thread idx_worker([&] {
    TransactionContext ctx = db_->BeginContext();
    create_idx_status = db_->CreateIndex(
        ctx, "ci_main", IndexSchema("idx_v", {1}, {}, IndexMode::kNonUnique));
    if (create_idx_status.ok()) {
      create_idx_commit = ctx.PreCommit();
    } else {
      std::ignore = ctx.Abort();
    }
  });
  const UnwindGuard release_and_join_idx([&] {
    {
      std::scoped_lock lk(gate->mu);
      gate->released = true;
      gate->cv.notify_all();
    }
    if (idx_worker.joinable()) {
      idx_worker.join();
    }
  });

  {
    std::unique_lock lk(gate->mu);
    ASSERT_TRUE(gate->cv.wait_for(lk, std::chrono::seconds(10),
                                  [&] { return gate->entered; }));
  }

  // While CreateIndex is paused outside catalog_mu_, GetTable and DDL on
  // unrelated tables must complete without stalling.
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSERT_TRUE(db_->GetTable(ro, "ci_other").HasValue());
    ASSERT_SUCCESS(ro.PreCommit());
  }
  {
    TransactionContext ddl = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ddl, Schema("ci_concurrent",
                                             {Column("k", ValueType::kInt64)}))
                    .HasValue());
    ASSERT_SUCCESS(db_->DropTable(ddl, "ci_drop"));
    ASSERT_SUCCESS(ddl.PreCommit());
  }

  {
    std::scoped_lock lk(gate->mu);
    gate->released = true;
    gate->cv.notify_all();
  }
  idx_worker.join();
  db_->SetBeforeCreateIndexCatalogCommitHookForTest({});

  EXPECT_FALSE(gate->timed_out);
  EXPECT_SUCCESS(create_idx_status);
  EXPECT_SUCCESS(create_idx_commit);

  // Duplicate index name is rejected cleanly without mutating the table.
  {
    TransactionContext dup_ctx = db_->BeginContext();
    const Status dup_st =
        db_->CreateIndex(dup_ctx, "ci_main",
                         IndexSchema("IDX_V", {1}, {}, IndexMode::kNonUnique));
    EXPECT_EQ(dup_st.GetCode(), StatusCode::kAlreadyExists);
    EXPECT_FALSE(dup_ctx.txn_.IsCatalogDirty());
    ASSERT_SUCCESS(dup_ctx.Abort());
  }

  // Concurrent metadata change on the SAME table between build and catalog
  // validation unwinds the built index without leaving dirty catalog state.
  auto conflict_gate = std::make_shared<Gate>();
  const UnwindGuard cleanup_conflict([db = db_.get()] {
    db->SetBeforeCreateIndexCatalogCommitHookForTest({});
  });
  db_->SetBeforeCreateIndexCatalogCommitHookForTest([conflict_gate] {
    if (!conflict_gate->armed.exchange(false, std::memory_order_acq_rel)) {
      return;
    }
    std::unique_lock lk(conflict_gate->mu);
    conflict_gate->entered = true;
    conflict_gate->cv.notify_all();
    conflict_gate->timed_out = !conflict_gate->cv.wait_for(
        lk, std::chrono::seconds(10),
        [conflict_gate] { return conflict_gate->released; });
  });

  Status conflict_status = Status::kUnknown;
  bool conflict_dirty = true;
  std::thread conflict_worker([&] {
    TransactionContext ctx = db_->BeginContext();
    conflict_status = db_->CreateIndex(
        ctx, "ci_main",
        IndexSchema("idx_losing", {0}, {}, IndexMode::kNonUnique));
    conflict_dirty = ctx.txn_.IsCatalogDirty();
    EXPECT_SUCCESS(ctx.Abort());
  });
  const UnwindGuard release_and_join_conflict([&] {
    {
      std::scoped_lock lk(conflict_gate->mu);
      conflict_gate->released = true;
      conflict_gate->cv.notify_all();
    }
    if (conflict_worker.joinable()) {
      conflict_worker.join();
    }
  });

  {
    std::unique_lock lk(conflict_gate->mu);
    ASSERT_TRUE(conflict_gate->cv.wait_for(
        lk, std::chrono::seconds(10), [&] { return conflict_gate->entered; }));
  }
  {
    TransactionContext winner = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateIndex(
        winner, "ci_main",
        IndexSchema("idx_winner", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(winner.PreCommit());
  }
  {
    std::scoped_lock lk(conflict_gate->mu);
    conflict_gate->released = true;
    conflict_gate->cv.notify_all();
  }
  conflict_worker.join();
  db_->SetBeforeCreateIndexCatalogCommitHookForTest({});

  EXPECT_FALSE(conflict_gate->timed_out);
  EXPECT_EQ(conflict_status.GetCode(), StatusCode::kConflicts);
  EXPECT_FALSE(conflict_dirty);

  {
    TransactionContext verify = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, main_tbl, db_->GetTable(verify, "ci_main"));
    EXPECT_EQ(main_tbl.IndexCount(), 2U);
    EXPECT_TRUE(db_->GetTable(verify, "ci_concurrent").HasValue());
    EXPECT_EQ(db_->GetTable(verify, "ci_drop").GetStatus(), Status::kNotExists);
    Iterator it =
        main_tbl.BeginIndexScan(verify.txn_, main_tbl.GetIndex(0),
                                Value(int64_t{70}), Value(int64_t{70}));
    ASSERT_TRUE(it.IsValid());
    EXPECT_EQ((*it)[0], Value(int64_t{7}));
    ++it;
    EXPECT_FALSE(it.IsValid());
    ASSERT_SUCCESS(it.GetStatus());
    ASSERT_SUCCESS(verify.PreCommit());
  }
}

TEST_F(DatabaseExtraTest,
       DropTableDoesNotStallUnrelatedDdlDuringPhysicalTeardown) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, victim,
        db_->CreateTable(
            ctx, Schema("dt_victim", {Column("id", ValueType::kInt64),
                                      Column("pad", ValueType::kVarChar)})));
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "dt_victim",
        IndexSchema("idx_dt_victim", {0}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, victim_idx, db_->GetTable(ctx, "dt_victim"));
    const std::string payload(512, 'v');
    for (int64_t i = 0; i < 40; ++i) {
      ASSERT_TRUE(
          victim_idx
              .Insert(ctx.txn_, Row({Value(i), Value(std::string(payload))}))
              .HasValue());
    }
    ASSERT_TRUE(db_->CreateTable(ctx, Schema("dt_other",
                                             {Column("id", ValueType::kInt64)}))
                    .HasValue());
    ASSERT_TRUE(db_->CreateTable(ctx, Schema("dt_other_drop",
                                             {Column("id", ValueType::kInt64)}))
                    .HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  struct Gate {
    std::mutex mu;
    std::condition_variable cv;
    std::atomic<bool> armed{true};
    bool entered{false};
    bool released{false};
    bool timed_out{false};
  };
  auto gate = std::make_shared<Gate>();
  const UnwindGuard cleanup_hook(
      [db = db_.get()] { db->SetBeforeDropTableDestroyHookForTest({}); });
  db_->SetBeforeDropTableDestroyHookForTest([gate] {
    if (!gate->armed.exchange(false, std::memory_order_acq_rel)) {
      return;
    }
    std::unique_lock lk(gate->mu);
    gate->entered = true;
    gate->cv.notify_all();
    gate->timed_out = !gate->cv.wait_for(lk, std::chrono::seconds(10),
                                         [gate] { return gate->released; });
  });

  Status drop_status = Status::kUnknown;
  Status drop_commit = Status::kUnknown;
  std::thread drop_worker([&] {
    TransactionContext ctx = db_->BeginContext();
    drop_status = db_->DropTable(ctx, "dt_victim");
    if (drop_status.ok()) {
      drop_commit = ctx.PreCommit();
    } else {
      std::ignore = ctx.Abort();
    }
  });
  const UnwindGuard release_and_join([&] {
    {
      std::scoped_lock lk(gate->mu);
      gate->released = true;
      gate->cv.notify_all();
    }
    if (drop_worker.joinable()) {
      drop_worker.join();
    }
  });

  {
    std::unique_lock lk(gate->mu);
    ASSERT_TRUE(gate->cv.wait_for(lk, std::chrono::seconds(10),
                                  [&] { return gate->entered; }));
  }

  // DropTable has already released catalog_mu_ before destroying pages and
  // indexes, so GetTable and DDL on unrelated tables proceed concurrently.
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSERT_TRUE(db_->GetTable(ro, "dt_other").HasValue());
    ASSERT_SUCCESS(ro.PreCommit());
  }
  {
    TransactionContext ddl = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ddl, Schema("dt_concurrent",
                                             {Column("k", ValueType::kInt64)}))
                    .HasValue());
    ASSERT_SUCCESS(db_->DropTable(ddl, "dt_other_drop"));
    ASSERT_SUCCESS(ddl.PreCommit());
  }

  {
    std::scoped_lock lk(gate->mu);
    gate->released = true;
    gate->cv.notify_all();
  }
  drop_worker.join();
  db_->SetBeforeDropTableDestroyHookForTest({});

  EXPECT_FALSE(gate->timed_out);

  EXPECT_SUCCESS(drop_status);
  EXPECT_SUCCESS(drop_commit);

  {
    TransactionContext verify = db_->BeginReadOnlyContext();
    EXPECT_EQ(db_->GetTable(verify, "dt_victim").GetStatus(),
              Status::kNotExists);
    EXPECT_EQ(db_->GetTable(verify, "dt_other_drop").GetStatus(),
              Status::kNotExists);
    EXPECT_TRUE(db_->GetTable(verify, "dt_other").HasValue());
    EXPECT_TRUE(db_->GetTable(verify, "dt_concurrent").HasValue());
    ASSERT_SUCCESS(verify.PreCommit());
  }
}

TEST_F(DatabaseExtraTest,
       DropTableMidDestroyFailureMarksTxnFailedAndPreventsCommit) {
  // Case 1: Page-chain failure after the first row page was already destroyed.
  RowPosition first_row_pos;
  page_id_t second_pid = 0;
  {
    TransactionContext setup = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db_->CreateTable(setup, Schema("dt_fail_page",
                                       {Column("id", ValueType::kInt64),
                                        Column("pad", ValueType::kVarChar)})));
    const std::string big(1500, 'p');
    for (int64_t i = 0; i < 40; ++i) {
      ASSIGN_OR_ASSERT_FAIL(
          RowPosition, pos,
          tbl.Insert(setup.txn_, Row({Value(i), Value(std::string(big))})));
      if (i == 0) {
        first_row_pos = pos;
      } else if (pos.page_id != first_row_pos.page_id && second_pid == 0) {
        second_pid = pos.page_id;
      }
    }
    ASSERT_NE(second_pid, 0U);
    ASSERT_SUCCESS(setup.PreCommit());
  }

  {
    TransactionContext corrupt_ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        PageRef, second_page,
        corrupt_ctx.txn_.GetPageManager()->GetPage(second_pid));
    second_page->type_ = PageType::kUnknown;
    second_page.PageUnlock();
    ASSERT_SUCCESS(corrupt_ctx.Abort());
  }

  {
    TransactionContext ctx = db_->BeginContext();
    EXPECT_EQ(db_->DropTable(ctx, "dt_fail_page"), Status::kNotExists);
    EXPECT_TRUE(ctx.txn_.IsFailed());
    EXPECT_NE(ctx.PreCommit(), Status::kSuccess);
  }

  {
    TransactionContext verify = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(verify, "dt_fail_page"));
    ASSIGN_OR_ASSERT_FAIL(
        Row, row0,
        tbl.Read(verify.txn_, first_row_pos, /*resolve_head=*/false));
    EXPECT_EQ(row0[0], Value(int64_t{0}));
    ASSERT_SUCCESS(verify.PreCommit());
  }

  // Case 2: Index destruction fails after row pages were already destroyed.
  {
    TransactionContext setup = db_->BeginContext();
    ASSERT_TRUE(
        db_->CreateTable(
               setup, Schema("dt_fail_idx", {Column("id", ValueType::kInt64),
                                             Column("v", ValueType::kInt64)}))
            .HasValue());
    ASSERT_SUCCESS(db_->CreateIndex(
        setup, "dt_fail_idx",
        IndexSchema("idx_fail_v", {1}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(setup, "dt_fail_idx"));
    ASSERT_TRUE(
        tbl.Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
            .HasValue());
    ASSERT_TRUE(
        tbl.Insert(setup.txn_, Row({Value(int64_t{2}), Value(int64_t{20})}))
            .HasValue());
    ASSERT_SUCCESS(setup.PreCommit());
  }

  {
    TransactionContext other = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropIndex(other, "idx_fail_v", "dt_fail_idx"));

    TransactionContext dropper = db_->BeginContext();
    EXPECT_EQ(db_->DropTable(dropper, "dt_fail_idx"), Status::kConflicts);
    EXPECT_TRUE(dropper.txn_.IsFailed());
    EXPECT_NE(dropper.PreCommit(), Status::kSuccess);

    ASSERT_SUCCESS(other.Abort());
  }

  {
    TransactionContext verify = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(verify, "dt_fail_idx"));
    ASSERT_EQ(tbl.IndexCount(), 1U);
    size_t count = 0;
    for (Iterator it = tbl.BeginFullScan(verify.txn_); it.IsValid(); ++it) {
      ++count;
    }
    EXPECT_EQ(count, 2U);
    Iterator idx_it = tbl.BeginIndexScan(
        verify.txn_, tbl.GetIndex(0), Value(int64_t{20}), Value(int64_t{20}));
    ASSERT_TRUE(idx_it.IsValid());
    EXPECT_EQ((*idx_it)[0], Value(int64_t{2}));
    ++idx_it;
    EXPECT_FALSE(idx_it.IsValid());
    ASSERT_SUCCESS(idx_it.GetStatus());
    ASSERT_SUCCESS(verify.PreCommit());
  }
}

TEST_F(DatabaseExtraTest, ConcurrentGetTableUsesSharedTlcsFastPathSafely) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ctx, Schema("tlcs_fast_plain",
                                             {Column("k", ValueType::kInt64)}))
                    .HasValue());
    ASSERT_TRUE(
        db_->CreateTable(
               ctx, Schema("tlcs_fast_col", {Column("k", ValueType::kInt64),
                                             Column("s", ValueType::kVarChar)}))
            .HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, col_tbl, db_->GetTable(ctx, "tlcs_fast_col"));
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_TRUE(
          col_tbl
              .Insert(ctx.txn_,
                      Row({Value(i), Value("val_" + std::to_string(i))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "tlcs_fast_col", true, false));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();

  std::atomic<bool> failed{false};
  std::vector<std::thread> readers;
  readers.reserve(4);
  for (int t = 0; t < 4; ++t) {
    readers.emplace_back([&] {
      for (int i = 0; i < 32; ++i) {
        TransactionContext ro = db_->BeginReadOnlyContext();
        auto plain = db_->GetTable(ro, "tlcs_fast_plain");
        auto col = db_->GetTable(ro, "tlcs_fast_col");
        if (!plain.HasValue() ||
            plain.Value().GetBackingTlcsStore() != nullptr || !col.HasValue() ||
            col.Value().GetBackingTlcsStore() == nullptr) {
          failed.store(true, std::memory_order_relaxed);
          break;
        }
        if (ro.PreCommit() != Status::kSuccess) {
          failed.store(true, std::memory_order_relaxed);
          break;
        }
      }
    });
  }
  for (std::thread& r : readers) {
    r.join();
  }
  EXPECT_FALSE(failed.load());
}

TEST_F(DatabaseExtraTest,
       DropTableRollbackPreservesLiveTailAndSubsequentWrites) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(
               ctx, Schema("drop_tail_tbl", {Column("k", ValueType::kInt64),
                                             Column("v", ValueType::kVarChar)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "drop_tail_tbl"));
    for (int64_t i = 0; i < 100; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value("payload_" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext drop_ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropTable(drop_ctx, "drop_tail_tbl"));
    ASSERT_SUCCESS(drop_ctx.Abort());
  }

  {
    TransactionContext w2 = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(w2, "drop_tail_tbl"));
    for (int64_t i = 100; i < 110; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w2.txn_,
                     Row({Value(i), Value("payload_" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w2.PreCommit());
  }

  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();

  TransactionContext ro = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "drop_tail_tbl"));
  size_t count = 0;
  for (Iterator it = tbl.BeginFullScan(ro.txn_); it.IsValid(); ++it) {
    ++count;
  }
  EXPECT_EQ(count, 110U);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(DatabaseExtraTest, ThreadStatsCacheInvalidatesAcrossDdlAndStatsRefresh) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(
               ctx, Schema("stats_cache_t", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "stats_cache_t"));
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "stats_cache_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro1 = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, s1,
                          db_->GetStatistics(ro1, "stats_cache_t"));
    EXPECT_EQ(s1.Rows(), 10U);
    ASSERT_SUCCESS(ro1.PreCommit());
  }

  TransactionContext old_ro = db_->BeginReadOnlyContext();
  {
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, s_old_ctx,
                          db_->GetStatistics(old_ro, "stats_cache_t"));
    EXPECT_EQ(s_old_ctx.Rows(), 10U);
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<TableStatistics>, old_cached,
                                old_ro.GetStats("stats_cache_t"));
    EXPECT_EQ(old_cached->Rows(), 10U);
  }
  {
    TransactionContext w2 = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(w2, "stats_cache_t"));
    for (int64_t i = 10; i < 50; ++i) {
      ASSERT_SUCCESS(tbl.Insert(w2.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(w2, "stats_cache_t"));

    // Uncommitted catalog mutations must stay invisible to readers and must
    // not pollute the shared ThreadStatsCache.
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, s_w2,
                          db_->GetStatistics(w2, "stats_cache_t"));
    EXPECT_EQ(s_w2.Rows(), 50U);

    TransactionContext pre_commit_ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, s_pre,
                          db_->GetStatistics(pre_commit_ro, "stats_cache_t"));
    EXPECT_EQ(s_pre.Rows(), 10U);
    ASSERT_SUCCESS(pre_commit_ro.PreCommit());

    ASSERT_SUCCESS(w2.PreCommit());
  }

  {
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<TableStatistics>, old_still,
                                old_ro.GetStats("stats_cache_t"));
    EXPECT_EQ(old_still->Rows(), 10U);
    ASSERT_SUCCESS(old_ro.PreCommit());
  }
  {
    TransactionContext ro2 = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, s2,
                          db_->GetStatistics(ro2, "stats_cache_t"));
    EXPECT_EQ(s2.Rows(), 50U);
    ASSERT_SUCCESS(ro2.PreCommit());
  }

  {
    TransactionContext ddl = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropTable(ddl, "stats_cache_t"));
    ASSERT_SUCCESS(
        db_->CreateTable(
               ddl, Schema("stats_cache_t", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ddl, "stats_cache_t"));
    for (int64_t i = 0; i < 3; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ddl.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(ddl, "stats_cache_t"));
    ASSERT_SUCCESS(ddl.PreCommit());
  }

  TransactionContext ro3 = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, s3,
                        db_->GetStatistics(ro3, "stats_cache_t"));
  EXPECT_EQ(s3.Rows(), 3U);
  ASSERT_SUCCESS(ro3.PreCommit());
}

TEST_F(DatabaseExtraTest, LpBoundNormsPersistAcrossCheckpointReopen) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(ctx,
                         Schema("lp_persist", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "lp_persist"));
    for (int i = 0; i < 150; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(int64_t{0})})).GetStatus());
    }
    for (int64_t i = 1; i <= 50; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "lp_persist"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  double expected_l2 = 0.0;
  double expected_linf = 0.0;
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, before,
                          db_->GetStatistics(ro, "lp_persist"));
    expected_l2 = before.Column(0).DegreeL2Norm();
    expected_linf = before.Column(0).DegreeLinfNorm();
    EXPECT_DOUBLE_EQ(expected_linf, 150.0);
    EXPECT_GT(expected_l2, 150.0);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  ASSERT_SUCCESS(db_->WriteCheckpoint().GetStatus());
  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();

  TransactionContext ro = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, after,
                        db_->GetStatistics(ro, "lp_persist"));
  EXPECT_DOUBLE_EQ(after.Column(0).DegreeL2Norm(), expected_l2);
  EXPECT_DOUBLE_EQ(after.Column(0).DegreeLinfNorm(), expected_linf);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(DatabaseExtraTest, AutoCompactPersistsStubsAcrossSubsequentDmlAndCrash) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(ctx, Schema("auto_tlcs_crash",
                                     {Column("k", ValueType::kInt64),
                                      Column("pad", ValueType::kVarChar)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "auto_tlcs_crash"));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(std::string(256, 'x'))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    EXPECT_TRUE(db_->AutoCompactTableForAnalyze(ro, "auto_tlcs_crash"));
    ASSERT_SUCCESS(ro.PreCommit());
  }

  {
    TransactionContext w = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(w, "auto_tlcs_crash"));
    for (int64_t i = 400; i < 405; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_, Row({Value(i), Value(std::string(256, 'y'))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  db_->EmulateCrash();
  db_.reset();
  db_ = Database::Create(prefix_).MoveValue();

  TransactionContext ro = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "auto_tlcs_crash"));
  size_t count = 0;
  for (Iterator it = tbl.BeginFullScan(ro.txn_); it.IsValid(); ++it) {
    ++count;
  }
  EXPECT_EQ(count, 405U);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(DatabaseExtraTest, InlineStatsRespectCallerAbortAndPendingAnalyze) {
  SqlEngine engine(*db_);
  auto setup = db_->BeginContext();
  ASSERT_TRUE(RunStatement(&engine, &setup, "CREATE TABLE measured (k INT64)"));
  ASSERT_TRUE(
      RunStatement(&engine, &setup, "INSERT INTO measured VALUES (1), (2)"));
  ASSERT_SUCCESS(setup.PreCommit());
  db_->RecordTableDmlCommitted("measured", 300);
  const auto before = db_->LastCatalogCommitTimestamp();

  auto writer = db_->BeginContext();
  ASSERT_SUCCESS(db_->CompactTableToTlcs(writer, "measured", true, false));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, local,
                        db_->GetStatistics(writer, "measured"));
  EXPECT_EQ(local.Rows(), 2U);
  EXPECT_EQ(db_->LastCatalogCommitTimestamp(), before);
  ASSERT_SUCCESS(writer.Abort());

  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, persisted,
                        db_->GetStatistics(reader, "measured"));
  EXPECT_EQ(persisted.Rows(), 0U);
  EXPECT_TRUE(db_->TableNeedsAutoAnalyze("measured"));
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(DatabaseExtraTest, CheckpointDefersStatsAcrossAnOpenSnapshot) {
  SqlEngine engine(*db_);
  auto setup = db_->BeginContext();
  ASSERT_TRUE(
      RunStatement(&engine, &setup, "CREATE TABLE deferred_t (k INT64)"));
  ASSERT_TRUE(
      RunStatement(&engine, &setup, "INSERT INTO deferred_t VALUES (1), (2)"));
  ASSERT_SUCCESS(setup.PreCommit());

  auto writer = db_->BeginContext();
  const auto before = db_->LastCatalogCommitTimestamp();
  ASSERT_SUCCESS(db_->WriteCheckpoint().GetStatus());

  EXPECT_EQ(db_->LastCatalogCommitTimestamp(), before);
  EXPECT_TRUE(db_->TableNeedsAutoAnalyze("deferred_t"));
  EXPECT_GT(db_->TablePendingMutations("deferred_t"), 0U);
  ASSERT_SUCCESS(writer.PreCommit());
  ASSERT_SUCCESS(db_->WriteCheckpoint().GetStatus());
  EXPECT_FALSE(db_->TableNeedsAutoAnalyze("deferred_t"));
  EXPECT_EQ(db_->TablePendingMutations("deferred_t"), 0U);
  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, stats,
                        db_->GetStatistics(reader, "deferred_t"));
  EXPECT_EQ(stats.Rows(), 2U);
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(DatabaseExtraTest, CheckpointPublishesInlineStatsForEachCompactedTable) {
  SqlEngine engine(*db_);
  auto setup = db_->BeginContext();
  for (const std::string name : {"first_t", "second_t"}) {
    ASSERT_TRUE(
        RunStatement(&engine, &setup, "CREATE TABLE " + name + " (k INT64)"));
    ASSERT_TRUE(RunStatement(&engine, &setup,
                             "INSERT INTO " + name + " VALUES (1), (2)"));
  }
  ASSERT_SUCCESS(setup.PreCommit());

  ASSERT_SUCCESS(db_->WriteCheckpoint().GetStatus());

  auto reader = db_->BeginReadOnlyContext();
  for (const std::string name : {"first_t", "second_t"}) {
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, stats,
                          db_->GetStatistics(reader, name));
    EXPECT_EQ(stats.Rows(), 2U) << name;
  }
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(DatabaseExtraTest,
       TlcsCompactionPublishesInlineStatsAndAutoAnalyzeTracksFreshness) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db_->CreateTable(ctx,
                         Schema("stats3b", {Column("id", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})));
    for (int64_t i = 0; i < 300; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 10)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Compact with refresh_statistics=false: 3B must still publish inline TLCS
  // statistics collected during WriteTlcsTempFile with zero extra scan.
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "stats3b", true, false));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db_->GetStatistics(ro, "stats3b"));
    EXPECT_EQ(st.Rows(), 300U);
    EXPECT_FALSE(db_->TableNeedsAutoAnalyze("stats3b"));
    EXPECT_EQ(db_->TablePendingMutations("stats3b"), 0U);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Unchanged table must not run Auto-ANALYZE.
  EXPECT_EQ(db_->RunPendingAutoAnalyze(), 0U);

  // Record DML mutations exceeding threshold (max(256, 300/5)=256) without
  // netting updates/deletes; RunPendingAutoAnalyze refreshes and clears flag.
  db_->RecordTableDmlCommitted("stats3b", 150);
  EXPECT_FALSE(db_->TableNeedsAutoAnalyze("stats3b"));
  db_->RecordTableDmlCommitted("stats3b", 150);
  EXPECT_TRUE(db_->TableNeedsAutoAnalyze("stats3b"));
  EXPECT_EQ(db_->TablePendingMutations("stats3b"), 300U);

  EXPECT_EQ(db_->RunPendingAutoAnalyze(), 1U);
  EXPECT_FALSE(db_->TableNeedsAutoAnalyze("stats3b"));
  EXPECT_EQ(db_->TablePendingMutations("stats3b"), 0U);

  // RecordTableDmlOnCommit ignores aborted txns and records committed txns.
  {
    TransactionContext aborted = db_->BeginContext();
    db_->RecordTableDmlOnCommit(aborted, "stats3b", 400);
    ASSERT_SUCCESS(aborted.txn_.Abort());
    EXPECT_EQ(db_->TablePendingMutations("stats3b"), 0U);
    EXPECT_FALSE(db_->TableNeedsAutoAnalyze("stats3b"));
  }
  {
    TransactionContext committed = db_->BeginContext();
    db_->RecordTableDmlOnCommit(committed, "stats3b", 300);
    ASSERT_SUCCESS(committed.PreCommit());
    EXPECT_EQ(db_->TablePendingMutations("stats3b"), 300U);
    EXPECT_TRUE(db_->TableNeedsAutoAnalyze("stats3b"));
  }

  // RenameTable migrates freshness tracking from old name to new name.
  {
    TransactionContext ren_ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RenameTable(ren_ctx, "stats3b", "stats3b_renamed"));
    ASSERT_SUCCESS(ren_ctx.PreCommit());
    EXPECT_EQ(db_->TablePendingMutations("stats3b"), 0U);
    EXPECT_FALSE(db_->TableNeedsAutoAnalyze("stats3b"));
    EXPECT_EQ(db_->TablePendingMutations("stats3b_renamed"), 300U);
    EXPECT_TRUE(db_->TableNeedsAutoAnalyze("stats3b_renamed"));
  }

  // DropTable cleans up freshness tracking for the dropped table.
  {
    TransactionContext drop_ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropTable(drop_ctx, "stats3b_renamed"));
    ASSERT_SUCCESS(drop_ctx.PreCommit());
    EXPECT_EQ(db_->TablePendingMutations("stats3b_renamed"), 0U);
    EXPECT_FALSE(db_->TableNeedsAutoAnalyze("stats3b_renamed"));
  }
}

TEST_F(DatabaseExtraTest, AutoAnalyzeIdleTriggerAndReopenReevaluation) {
  const std::string reopen_path = "auto_analyze_reopen_" + RandomString();
  {
    auto db_or = Database::Create(reopen_path);
    ASSERT_SUCCESS(db_or.GetStatus());
    auto db = db_or.MoveValue();
    {
      TransactionContext ctx = db->BeginContext();
      Schema sc("reopen_t", {Column("k", ValueType::kInt64),
                             Column("v", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      for (int64_t i = 0; i < 300; ++i) {
        ASSERT_TRUE(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 2)})).HasValue());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    // Outside checkpoint: record mutations and trigger via idle hook.
    db->RecordTableDmlCommitted("reopen_t", 300);
    EXPECT_TRUE(db->TableNeedsAutoAnalyze("reopen_t"));
    EXPECT_EQ(db->MaybeTriggerAutoAnalyzeIfIdle(1), 1U);
    EXPECT_FALSE(db->TableNeedsAutoAnalyze("reopen_t"));

    ASSERT_TRUE(db->WriteCheckpoint().HasValue());
    // Create a second un-analyzed table after checkpoint (replayed via WAL)
    // to test Database::Open re-evaluation without checkpoint auto-compaction.
    {
      TransactionContext ctx = db->BeginContext();
      Schema sc("unanalyzed_t", {Column("k", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(int64_t{1})})).HasValue());
      ASSERT_SUCCESS(ctx.PreCommit());
    }
  }
  {
    auto reopened_or = Database::Create(reopen_path);
    ASSERT_SUCCESS(reopened_or.GetStatus());
    auto reopened = reopened_or.MoveValue();
    // Already-analyzed table must retain analyzed_at_ms across reopen.
    EXPECT_FALSE(reopened->TableNeedsAutoAnalyze("reopen_t"));
    // Un-analyzed table must be flagged on Database::Open.
    EXPECT_TRUE(reopened->TableNeedsAutoAnalyze("unanalyzed_t"));
    EXPECT_GE(reopened->MaybeTriggerAutoAnalyzeIfIdle(2), 1U);
    EXPECT_FALSE(reopened->TableNeedsAutoAnalyze("unanalyzed_t"));
    reopened->DeleteAll();
  }
}

TEST_F(DatabaseExtraTest, FullCompactionZeroExtraScanAndPartialTailGuard) {
  {
    TransactionContext ctx = db_->BeginContext();
    Schema sc("compact_zero_scan",
              {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 17)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "compact_zero_scan"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const uint64_t scans_before = TableStatistics::FullScanCountForTesting();
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "compact_zero_scan"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const uint64_t scans_after = TableStatistics::FullScanCountForTesting();

  EXPECT_EQ(scans_after, scans_before);
  {
    TransactionContext ctx = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db_->GetStatistics(ctx, "compact_zero_scan"));
    EXPECT_EQ(st.Rows(), 400U);
  }

  // Insert post-compaction tail rows: RefreshStatistics must not reuse stale
  // inline stats from the earlier compaction generation alone.
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "compact_zero_scan"));
    for (int64_t i = 400; i < 450; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 17)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "compact_zero_scan"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db_->GetStatistics(ctx, "compact_zero_scan"));
    EXPECT_EQ(st.Rows(), 450U);
  }
}

TEST_F(DatabaseExtraTest,
       RenameTableDuringAutoAnalyzeDoesNotDeadlockRefreshStatistics) {
  {
    TransactionContext ctx = db_->BeginContext();
    Schema sc("aa_old", {Column("k", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db_->RecordTableDmlCommitted("aa_old", 300);
  ASSERT_TRUE(db_->TableNeedsAutoAnalyze("aa_old"));

  struct Gate {
    std::mutex mu;
    std::condition_variable cv;
    std::atomic<bool> armed{true};
    bool entered{false};
    bool released{false};
    bool timed_out{false};
  };
  auto gate = std::make_shared<Gate>();
  const UnwindGuard cleanup_hook(
      [db = db_.get()] { db->SetBeforeAutoAnalyzePublishHookForTest({}); });
  db_->SetBeforeAutoAnalyzePublishHookForTest([gate] {
    if (!gate->armed.exchange(false, std::memory_order_acq_rel)) {
      return;
    }
    std::unique_lock lk(gate->mu);
    gate->entered = true;
    gate->cv.notify_all();
    gate->timed_out = !gate->cv.wait_for(lk, std::chrono::seconds(10),
                                         [gate] { return gate->released; });
  });

  Status aa_status = Status::kUnknown;
  std::thread worker([&] { aa_status = db_->RunAutoAnalyzeTable("aa_old"); });
  const UnwindGuard release_and_join([&] {
    {
      std::scoped_lock lk(gate->mu);
      gate->released = true;
      gate->cv.notify_all();
    }
    if (worker.joinable()) {
      worker.join();
    }
  });

  {
    std::unique_lock lk(gate->mu);
    ASSERT_TRUE(gate->cv.wait_for(lk, std::chrono::seconds(10),
                                  [gate] { return gate->entered; }));
  }
  {
    TransactionContext ren_ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RenameTable(ren_ctx, "aa_old", "aa_new"));
    ASSERT_SUCCESS(ren_ctx.PreCommit());
  }
  {
    TransactionContext ref_ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(ref_ctx, "aa_new"));
    ASSERT_SUCCESS(ref_ctx.PreCommit());
  }
  {
    std::scoped_lock lk(gate->mu);
    gate->released = true;
    gate->cv.notify_all();
  }
  worker.join();

  EXPECT_FALSE(gate->timed_out);
  EXPECT_TRUE(aa_status.ok());
  EXPECT_FALSE(db_->TableNeedsAutoAnalyze("aa_old"));
  EXPECT_FALSE(db_->TableNeedsAutoAnalyze("aa_new"));
  TransactionContext after_ctx = db_->BeginContext();
  ASSERT_SUCCESS(db_->RefreshStatistics(after_ctx, "aa_new"));
  ASSERT_SUCCESS(after_ctx.PreCommit());
  TransactionContext ro = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db_->GetStatistics(ro, "aa_new"));
  EXPECT_EQ(st.Rows(), 10U);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(DatabaseExtraTest,
       RenameTableRoundTripDuringAutoAnalyzeRejectsStaleRun) {
  {
    TransactionContext ctx = db_->BeginContext();
    Schema sc("aba_t", {Column("k", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 5; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db_->RecordTableDmlCommitted("aba_t", 300);

  struct Gate {
    std::mutex mu;
    std::condition_variable cv;
    std::atomic<bool> armed{true};
    bool entered{false};
    bool released{false};
    bool timed_out{false};
  };
  auto gate = std::make_shared<Gate>();
  const UnwindGuard cleanup_hook(
      [db = db_.get()] { db->SetBeforeAutoAnalyzePublishHookForTest({}); });
  db_->SetBeforeAutoAnalyzePublishHookForTest([gate] {
    if (!gate->armed.exchange(false, std::memory_order_acq_rel)) {
      return;
    }
    std::unique_lock lk(gate->mu);
    gate->entered = true;
    gate->cv.notify_all();
    gate->timed_out = !gate->cv.wait_for(lk, std::chrono::seconds(10),
                                         [gate] { return gate->released; });
  });

  Status aa_status = Status::kUnknown;
  std::thread worker([&] { aa_status = db_->RunAutoAnalyzeTable("aba_t"); });
  const UnwindGuard release_and_join([&] {
    {
      std::scoped_lock lk(gate->mu);
      gate->released = true;
      gate->cv.notify_all();
    }
    if (worker.joinable()) {
      worker.join();
    }
  });

  {
    std::unique_lock lk(gate->mu);
    ASSERT_TRUE(gate->cv.wait_for(lk, std::chrono::seconds(10),
                                  [gate] { return gate->entered; }));
  }
  {
    TransactionContext r1 = db_->BeginContext();
    ASSERT_SUCCESS(db_->RenameTable(r1, "aba_t", "aba_tmp"));
    ASSERT_SUCCESS(r1.PreCommit());
    TransactionContext r2 = db_->BeginContext();
    ASSERT_SUCCESS(db_->RenameTable(r2, "aba_tmp", "aba_t"));
    ASSERT_SUCCESS(r2.PreCommit());
  }
  {
    std::scoped_lock lk(gate->mu);
    gate->released = true;
    gate->cv.notify_all();
  }
  worker.join();

  EXPECT_FALSE(gate->timed_out);
  EXPECT_TRUE(aa_status.ok());
  EXPECT_EQ(db_->TablePendingMutations("aba_t"), 300U);
  EXPECT_TRUE(db_->TableNeedsAutoAnalyze("aba_t"));
  ASSERT_SUCCESS(db_->RunAutoAnalyzeTable("aba_t"));
  EXPECT_FALSE(db_->TableNeedsAutoAnalyze("aba_t"));
  EXPECT_EQ(db_->TablePendingMutations("aba_t"), 0U);
}

TEST_F(DatabaseExtraTest, StatsFreshnessKeysAreCaseInsensitive) {
  {
    TransactionContext ctx = db_->BeginContext();
    Schema sc("MixedCaseT", {Column("k", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(ctx, sc));
    ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(int64_t{1})})).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  db_->RecordTableDmlCommitted("mixedcaset", 150);
  db_->RecordTableDmlCommitted("MIXEDCASET", 150);

  EXPECT_EQ(db_->TablePendingMutations("MixedCaseT"), 300U);
  EXPECT_EQ(db_->TablePendingMutations("mixedcaset"), 300U);
  EXPECT_TRUE(db_->TableNeedsAutoAnalyze("MIXEDCASET"));

  ASSERT_SUCCESS(db_->RunAutoAnalyzeTable("mIxEdCaSeT"));

  EXPECT_FALSE(db_->TableNeedsAutoAnalyze("MixedCaseT"));
  EXPECT_FALSE(db_->TableNeedsAutoAnalyze("mixedcaset"));
  EXPECT_EQ(db_->TablePendingMutations("MIXEDCASET"), 0U);

  db_->RecordTableDmlCommitted("MIXEDCASET", 300);
  {
    TransactionContext ren = db_->BeginContext();
    ASSERT_SUCCESS(db_->RenameTable(ren, "mixedcaset", "RenamedMix"));
    ASSERT_SUCCESS(ren.PreCommit());
  }

  EXPECT_EQ(db_->TablePendingMutations("MixedCaseT"), 0U);
  EXPECT_EQ(db_->TablePendingMutations("renamedmix"), 300U);
  EXPECT_TRUE(db_->TableNeedsAutoAnalyze("RENAMEDMIX"));

  {
    TransactionContext drop = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropTable(drop, "RENAMEDMIX"));
    ASSERT_SUCCESS(drop.PreCommit());
  }

  EXPECT_EQ(db_->TablePendingMutations("RenamedMix"), 0U);
  EXPECT_FALSE(db_->TableNeedsAutoAnalyze("renamedmix"));
}

TEST_F(DatabaseExtraTest,
       ReopenConvertsPersistedAnalyzedAtWallClockToMonotonicDomain) {
  const std::string path = "auto_analyze_clock_" + RandomString();
  const int64_t wall_now_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count();
  {
    auto db_or = Database::Create(path);
    ASSERT_SUCCESS(db_or.GetStatus());
    auto db = db_or.MoveValue();
    auto make_table = [&](const std::string& name, int64_t analyzed_at_ms,
                          uint64_t mods) {
      TransactionContext ctx = db->BeginContext();
      Schema sc(name, {Column("k", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(int64_t{42})})).GetStatus());
      TableStatistics ts(sc);
      ASSERT_SUCCESS(ts.Update(ctx.txn_, tbl));
      ts.SetAnalyzedAtMs(analyzed_at_ms);
      ts.SetModificationCount(mods);
      ASSERT_SUCCESS(db->UpdateStatistics(ctx, name, ts));
      ASSERT_SUCCESS(ctx.PreCommit());
    };
    make_table("StaleMutated", wall_now_ms - 120000, 1);
    make_table("StaleClean", wall_now_ms - 120000, 0);
    make_table("FreshMutated", wall_now_ms, 1);
    make_table("FutureSkew", wall_now_ms + 3600000, 1);
  }

  auto reopened_or = Database::Create(path);
  ASSERT_SUCCESS(reopened_or.GetStatus());
  auto reopened = reopened_or.MoveValue();
  const bool stale_mutated = reopened->TableNeedsAutoAnalyze("stalemutated");
  const bool stale_clean_before = reopened->TableNeedsAutoAnalyze("StaleClean");
  reopened->RecordTableDmlCommitted("STALECLEAN", 1);
  const bool stale_clean_after = reopened->TableNeedsAutoAnalyze("staleclean");
  const bool fresh_mutated = reopened->TableNeedsAutoAnalyze("FreshMutated");
  const bool future_skew = reopened->TableNeedsAutoAnalyze("FutureSkew");

  EXPECT_TRUE(stale_mutated);
  EXPECT_FALSE(stale_clean_before);
  EXPECT_TRUE(stale_clean_after);
  EXPECT_FALSE(fresh_mutated);
  EXPECT_FALSE(future_skew);
  EXPECT_EQ(reopened->RunPendingAutoAnalyze(4), 2U);
  EXPECT_FALSE(reopened->TableNeedsAutoAnalyze("StaleMutated"));
  EXPECT_FALSE(reopened->TableNeedsAutoAnalyze("StaleClean"));
  reopened->DeleteAll();
}

namespace {

void WriteTlcsLe32(uint8_t* dst, uint32_t value) {
  for (size_t i = 0; i < 4; ++i) {
    dst[i] = static_cast<uint8_t>((value >> (i * 8U)) & 0xFFU);
  }
}

void WriteTlcsLe64(uint8_t* dst, uint64_t value) {
  for (size_t i = 0; i < 8; ++i) {
    dst[i] = static_cast<uint8_t>((value >> (i * 8U)) & 0xFFU);
  }
}

std::vector<char> WriteVersionMismatchedTlcsHeader(const std::string& path,
                                                   page_id_t first_pid,
                                                   uint32_t version = 1U) {
  std::array<uint8_t, 72> hdr{};
  std::memcpy(hdr.data(), "TLCS0001", 8);
  WriteTlcsLe32(hdr.data() + 8, version);  // Incompatible format version.
  WriteTlcsLe64(hdr.data() + 24, first_pid);
  WriteTlcsLe32(hdr.data() + 68, Crc32C(hdr.data(), 68));
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  out.write(reinterpret_cast<const char*>(hdr.data()),
            static_cast<std::streamsize>(hdr.size()));
  out.flush();
  return std::vector<char>(
      reinterpret_cast<const char*>(hdr.data()),
      reinterpret_cast<const char*>(hdr.data()) + hdr.size());
}

std::vector<char> PatchTlcsHeaderVersion(const std::string& path,
                                         uint32_t version) {
  std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
  EXPECT_TRUE(f.is_open());
  std::array<uint8_t, 72> hdr{};
  f.read(reinterpret_cast<char*>(hdr.data()),
         static_cast<std::streamsize>(hdr.size()));
  EXPECT_TRUE(f.good());
  WriteTlcsLe32(hdr.data() + 8, version);
  WriteTlcsLe32(hdr.data() + 68, Crc32C(hdr.data(), 68));
  f.seekp(0);
  f.write(reinterpret_cast<const char*>(hdr.data()),
          static_cast<std::streamsize>(hdr.size()));
  f.flush();
  EXPECT_TRUE(f.good());
  f.close();
  return ReadBinaryFile(path);
}

void RemoveStandaloneDbFiles(const std::string& prefix) {
  std::error_code ec;
  for (const char* suffix :
       {".db", ".db.tmp", ".db.ckpt", ".db.ckpt.tmp", ".log", ".log.meta",
        ".last_checkpoint", ".last_checkpoint.tmp"}) {
    std::filesystem::remove(prefix + suffix, ec);
  }
  static_cast<void>(
      database_files::RemoveCompanionStorageFiles(prefix + ".db"));
  static_cast<void>(database_files::RemoveWalSegmentFiles(prefix + ".log"));
}

}  // namespace

TEST(DatabaseTlcsStubSafetyTest,
     ReopenPreservesVersionMismatchedTlcsOnUnreadableTailPage) {
  const std::string prefix = "tlcs_stub_dangling_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  page_id_t first_pid = 0;
  {
    auto db_or = Database::Create(prefix);
    ASSERT_SUCCESS(db_or.GetStatus());
    auto db = db_or.MoveValue();
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db->CreateTable(ctx, Schema("t", {Column("id", ValueType::kInt64)})));
    first_pid = tbl.FirstPageId();
    ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(int64_t{1})})).HasValue());
    ASSIGN_OR_ASSERT_FAIL(PageRef, first_page,
                          ctx.txn_.GetPageManager()->GetPage(first_pid));
    ASSERT_SUCCESS(first_page->SetNextPage(ctx.txn_, page_id_t{999999}));
    first_page.PageUnlock();
    ASSERT_SUCCESS(ctx.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  const std::vector<char> expected =
      WriteVersionMismatchedTlcsHeader(tlcs_path, first_pid);
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

  auto reopened = Database::Create(prefix);

  ASSERT_FALSE(reopened.HasValue());
  EXPECT_EQ(reopened.GetStatus(), Status::kCorrupt);
  EXPECT_TRUE(std::filesystem::exists(tlcs_path));
  EXPECT_EQ(ReadBinaryFile(tlcs_path), expected);
}

TEST(DatabaseTlcsStubSafetyTest,
     ReopenPreservesVersionMismatchedTlcsOnPageChainCycle) {
  const std::string prefix = "tlcs_stub_cycle_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  page_id_t first_pid = 0;
  page_id_t second_pid = 0;
  {
    auto db_or = Database::Create(prefix);
    ASSERT_SUCCESS(db_or.GetStatus());
    auto db = db_or.MoveValue();
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db->CreateTable(ctx,
                        Schema("t", {Column("id", ValueType::kInt64),
                                     Column("pad", ValueType::kVarChar)})));
    first_pid = tbl.FirstPageId();
    const std::string pad(1500, 'c');
    for (int64_t i = 0; i < 40 && second_pid == 0; ++i) {
      ASSIGN_OR_ASSERT_FAIL(
          RowPosition, pos,
          tbl.Insert(ctx.txn_, Row({Value(i), Value(std::string(pad))})));
      if (pos.page_id != first_pid) {
        second_pid = pos.page_id;
      }
    }
    ASSERT_NE(second_pid, 0U);
    ASSIGN_OR_ASSERT_FAIL(PageRef, second_page,
                          ctx.txn_.GetPageManager()->GetPage(second_pid));
    ASSERT_SUCCESS(second_page->SetNextPage(ctx.txn_, first_pid));
    second_page.PageUnlock();
    ASSERT_SUCCESS(ctx.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  const std::vector<char> expected =
      WriteVersionMismatchedTlcsHeader(tlcs_path, first_pid);
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

  auto reopened = Database::Create(prefix);

  ASSERT_FALSE(reopened.HasValue());
  EXPECT_EQ(reopened.GetStatus(), Status::kCorrupt);
  EXPECT_TRUE(std::filesystem::exists(tlcs_path));
  EXPECT_EQ(ReadBinaryFile(tlcs_path), expected);
}

TEST(DatabaseTlcsStubSafetyTest,
     ReopenDoesNotOverwriteVersionMismatchedTlcsFromBackupOnIncompleteScan) {
  const std::string prefix = "tlcs_stub_bak_inc_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  page_id_t first_pid = 0;
  {
    auto db_or = Database::Create(prefix);
    ASSERT_SUCCESS(db_or.GetStatus());
    auto db = db_or.MoveValue();
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          db->CreateTable(ctx, Schema("t", {Column("id", ValueType::kInt64)})));
      first_pid = tbl.FirstPageId();
      for (int64_t i = 0; i < 32; ++i) {
        ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i)})).HasValue());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "t"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(PageRef, first_page,
                            ctx.txn_.GetPageManager()->GetPage(first_pid));
      ASSERT_TRUE(first_page->body.row_page.IsColumnarStub());
      ASSERT_SUCCESS(first_page->SetNextPage(ctx.txn_, page_id_t{999999}));
      first_page.PageUnlock();
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  const std::string bak_path = tlcs_path + ".bak.1";
  std::filesystem::copy_file(tlcs_path, bak_path);
  const std::vector<char> expected_bak = ReadBinaryFile(bak_path);
  {
    std::fstream f(tlcs_path, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(f.is_open());
    std::array<uint8_t, 72> hdr{};
    f.read(reinterpret_cast<char*>(hdr.data()),
           static_cast<std::streamsize>(hdr.size()));
    ASSERT_TRUE(f.good());
    WriteTlcsLe32(hdr.data() + 8, 1U);
    WriteTlcsLe32(hdr.data() + 68, Crc32C(hdr.data(), 68));
    f.seekp(0);
    f.write(reinterpret_cast<const char*>(hdr.data()),
            static_cast<std::streamsize>(hdr.size()));
    ASSERT_TRUE(f.good());
  }
  const std::vector<char> expected_tlcs = ReadBinaryFile(tlcs_path);
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

  auto reopened = Database::Create(prefix);

  ASSERT_FALSE(reopened.HasValue());
  EXPECT_EQ(reopened.GetStatus(), Status::kCorrupt);
  EXPECT_TRUE(std::filesystem::exists(tlcs_path));
  EXPECT_TRUE(std::filesystem::exists(bak_path));
  EXPECT_EQ(ReadBinaryFile(tlcs_path), expected_tlcs);
  EXPECT_EQ(ReadBinaryFile(bak_path), expected_bak);
}

TEST_F(DatabaseExtraTest,
       MaybeAttachPreservesVersionMismatchedTlcsOnIncompleteScan) {
  auto create_two_page_table = [&](const std::string& name,
                                   page_id_t* first_out,
                                   page_id_t* second_out) {
    TransactionContext ctx = db_->BeginContext();
    auto tbl_or = db_->CreateTable(
        ctx, Schema(name, {Column("id", ValueType::kInt64),
                           Column("pad", ValueType::kVarChar)}));
    ASSERT_SUCCESS(tbl_or.GetStatus());
    Table tbl = tbl_or.MoveValue();
    *first_out = tbl.FirstPageId();
    *second_out = 0;
    const std::string pad(1500, 'm');
    for (int64_t i = 0; i < 40 && *second_out == 0; ++i) {
      auto pos_or =
          tbl.Insert(ctx.txn_, Row({Value(i), Value(std::string(pad))}));
      ASSERT_SUCCESS(pos_or.GetStatus());
      if (pos_or.Value().page_id != *first_out) {
        *second_out = pos_or.Value().page_id;
      }
    }
    ASSERT_NE(*second_out, 0U);
    ASSERT_SUCCESS(ctx.PreCommit());
  };
  auto set_next_page = [&](page_id_t pid, page_id_t next_pid) {
    TransactionContext ctx = db_->BeginContext();
    auto page_or = ctx.txn_.GetPageManager()->GetPage(pid);
    ASSERT_SUCCESS(page_or.GetStatus());
    ASSERT_SUCCESS(page_or.Value()->SetNextPage(ctx.txn_, next_pid));
    page_or.Value().PageUnlock();
    ASSERT_SUCCESS(ctx.PreCommit());
  };
  auto mark_page_unknown = [&](page_id_t pid) {
    TransactionContext ctx = db_->BeginContext();
    auto page_or = ctx.txn_.GetPageManager()->GetPage(pid);
    ASSERT_SUCCESS(page_or.GetStatus());
    page_or.Value()->type_ = PageType::kUnknown;
    page_or.Value().PageUnlock();
    ASSERT_SUCCESS(ctx.Abort());
  };
  auto expect_preserved_corrupt = [&](const std::string& name,
                                      const std::string& tlcs_path,
                                      const std::vector<char>& expected) {
    TransactionContext ro = db_->BeginReadOnlyContext();
    auto tbl_or = db_->GetTable(ro, name);
    EXPECT_FALSE(tbl_or.HasValue()) << name;
    EXPECT_EQ(tbl_or.GetStatus(), Status::kCorrupt) << name;
    EXPECT_TRUE(std::filesystem::exists(tlcs_path)) << name;
    EXPECT_EQ(ReadBinaryFile(tlcs_path), expected) << name;
    ASSERT_SUCCESS(ro.PreCommit());
  };

  page_id_t first_pid = 0;
  page_id_t second_pid = 0;
  ASSERT_NO_FATAL_FAILURE(
      create_two_page_table("attach_inc", &first_pid, &second_pid));
  const std::string tlcs_path =
      prefix_ + ".db.tlcs." + std::to_string(first_pid);
  const std::vector<char> expected =
      WriteVersionMismatchedTlcsHeader(tlcs_path, first_pid);
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

  ASSERT_NO_FATAL_FAILURE(set_next_page(first_pid, page_id_t{999999}));
  ASSERT_NO_FATAL_FAILURE(
      expect_preserved_corrupt("attach_inc", tlcs_path, expected));

  ASSERT_NO_FATAL_FAILURE(set_next_page(first_pid, first_pid));
  ASSERT_NO_FATAL_FAILURE(
      expect_preserved_corrupt("attach_inc", tlcs_path, expected));

  // Restoring a complete 0-stub chain proves failed probes did not cache
  // `first_pid` as probed and still allow discarding the mismatched `.tlcs`.
  ASSERT_NO_FATAL_FAILURE(set_next_page(first_pid, second_pid));
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    auto tbl_or = db_->GetTable(ro, "attach_inc");
    ASSERT_SUCCESS(tbl_or.GetStatus());
    EXPECT_FALSE(std::filesystem::exists(tlcs_path));
    ASSERT_SUCCESS(ro.PreCommit());
  }

  page_id_t bad_first = 0;
  page_id_t bad_first_tail = 0;
  ASSERT_NO_FATAL_FAILURE(
      create_two_page_table("attach_bad_first", &bad_first, &bad_first_tail));
  const std::string bad_first_tlcs =
      prefix_ + ".db.tlcs." + std::to_string(bad_first);
  const std::vector<char> bad_first_expected =
      WriteVersionMismatchedTlcsHeader(bad_first_tlcs, bad_first);
  ASSERT_NO_FATAL_FAILURE(mark_page_unknown(bad_first));
  ASSERT_NO_FATAL_FAILURE(expect_preserved_corrupt(
      "attach_bad_first", bad_first_tlcs, bad_first_expected));

  page_id_t bad_second_head = 0;
  page_id_t bad_second = 0;
  ASSERT_NO_FATAL_FAILURE(create_two_page_table("attach_bad_second",
                                                &bad_second_head, &bad_second));
  const std::string bad_second_tlcs =
      prefix_ + ".db.tlcs." + std::to_string(bad_second_head);
  const std::vector<char> bad_second_expected =
      WriteVersionMismatchedTlcsHeader(bad_second_tlcs, bad_second_head);
  ASSERT_NO_FATAL_FAILURE(mark_page_unknown(bad_second));
  ASSERT_NO_FATAL_FAILURE(expect_preserved_corrupt(
      "attach_bad_second", bad_second_tlcs, bad_second_expected));
}

namespace {

constexpr page_id_t kTestStatisticsCatalogRoot = 2;

std::string MakeStatsColSubkey(std::string_view table_name, uint16_t col) {
  std::string key(table_name);
  key.push_back('\0');
  key.push_back('C');
  key.push_back(static_cast<char>((col >> 8) & 0xFFU));
  key.push_back(static_cast<char>(col & 0xFFU));
  return key;
}

std::string MakeStatsFdSubkey(std::string_view table_name) {
  std::string key(table_name);
  key.push_back('\0');
  key.push_back('F');
  return key;
}

std::string MakeStatsSampleSubkey(std::string_view table_name, uint16_t idx) {
  std::string key(table_name);
  key.push_back('\0');
  key.push_back('S');
  key.push_back(static_cast<char>((idx >> 8) & 0xFFU));
  key.push_back(static_cast<char>(idx & 0xFFU));
  return key;
}

std::vector<std::string> ListStatsSubkeys(Transaction& txn,
                                          std::string_view table_name) {
  BPlusTree tree(kTestStatisticsCatalogRoot);
  std::string lo(table_name);
  lo.push_back('\0');
  std::string hi(table_name);
  hi.push_back('\1');
  std::vector<std::string> out;
  for (BPlusTreeIterator it = tree.Begin(txn, lo, hi, /*ascending=*/true);
       it.IsValid(); ++it) {
    const std::string key(it.Key());
    if (!key.starts_with(lo)) {
      break;
    }
    out.push_back(key);
  }
  return out;
}

}  // namespace

TEST_F(DatabaseExtraTest, StatsV8HeapRoundTripAndSubkeyLifecycle) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "stats_v8_heap_" + RandomString();
  const double nan = std::numeric_limits<double>::quiet_NaN();

  TableStatistics rich_before(Schema("", {}));
  TableStatistics empty_measured_before(Schema("", {}));
  TableStatistics wide_before(Schema("", {}));
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    Column ci_col("ci", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    Column vec_col("vec", ValueType::kBytes);
    vec_col.SetVectorDimension(2);
    Schema rich_sc(
        "rich",
        {Column("id", ValueType::kInt64), Column("grp", ValueType::kInt64),
         Column("dep", ValueType::kInt64), Column("d", ValueType::kDouble),
         ci_col, Column("arr", ValueType::kArray),
         Column("st", ValueType::kStruct), vec_col});
    Schema empty_sc("empty_m", {Column("k", ValueType::kInt64)});
    Schema unanalyzed_sc("unanalyzed", {Column("k", ValueType::kInt64)});
    Schema sibling_sc("rich_x", {Column("k", ValueType::kInt64)});

    // Wide table: col 0 is 140B (>128B, marked truncated and elided to NULL in
    // row_sample_), cols 1..19 are 120B (kept intact), producing >2 KiB/row and
    // multiple 256 KiB TLSTSMP9 chunks across 150 rows.
    std::vector<Column> wide_cols;
    wide_cols.reserve(20);
    for (int c = 0; c < 20; ++c) {
      wide_cols.emplace_back("w" + std::to_string(c), ValueType::kVarChar);
    }
    Schema wide_sc("wide", std::move(wide_cols));

    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, rich, db->CreateTable(ctx, rich_sc));
      for (int64_t i = 0; i < 200; ++i) {
        const double dv = (i == 0)   ? nan
                          : (i == 1) ? -0.0
                          : (i == 2) ? 0.0
                                     : static_cast<double>(i);
        const std::string ci_val =
            (i % 2 == 0 ? "Alpha-" : "alpha-") + std::to_string(i % 10);
        std::string vec_payload;
        ASSERT_SUCCESS(EncodeVectorPayload(
            std::vector<float>{static_cast<float>(i + 1), 1.0F}, &vec_payload));
        const Value arr = Value::Array({Value(i), Value(i + 1)}, "INT64");
        const Value st = Value::Struct({{"x", Value(i % 5)}});
        ASSERT_SUCCESS(
            rich.Insert(ctx.txn_,
                        Row({Value(i), Value(i % 20), Value((i % 20) / 2),
                             Value(dv),
                             Value(std::string(ci_val))
                                 .WithCollation(static_cast<uint8_t>(
                                     Collation::kCaseInsensitive)),
                             arr, st, Value::VectorFromPayload(vec_payload)}))
                .GetStatus());
      }
      ASSERT_SUCCESS(db->CreateTable(ctx, empty_sc).GetStatus());
      ASSERT_SUCCESS(db->CreateTable(ctx, unanalyzed_sc).GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Table, sib, db->CreateTable(ctx, sibling_sc));
      ASSERT_SUCCESS(
          sib.Insert(ctx.txn_, Row({Value(int64_t{7})})).GetStatus());

      ASSIGN_OR_ASSERT_FAIL(Table, wide, db->CreateTable(ctx, wide_sc));
      for (int r = 0; r < 150; ++r) {
        std::vector<Value> cells;
        cells.reserve(20);
        for (int c = 0; c < 20; ++c) {
          const size_t len = (c == 0) ? 280U : 120U;
          cells.emplace_back(
              std::string(len, static_cast<char>('a' + ((r + c) % 26))));
        }
        ASSERT_SUCCESS(
            wide.Insert(ctx.txn_, Row(std::move(cells))).GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "rich"));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "empty_m"));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "rich_x"));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "wide"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, r, db->GetStatistics(ro, "rich"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, e,
                            db->GetStatistics(ro, "empty_m"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, w, db->GetStatistics(ro, "wide"));
      rich_before = std::move(r);
      empty_measured_before = std::move(e);
      wide_before = std::move(w);

      // Verify wide row_sample_ actually spanned multiple TLSTSMP9 chunks.
      const auto wide_keys = ListStatsSubkeys(ro.txn_, "wide");
      size_t sample_chunk_keys = 0;
      for (const std::string& k : wide_keys) {
        if (k.size() == 8 && k[4] == '\0' && k[5] == 'S') {
          ++sample_chunk_keys;
        }
      }
      EXPECT_GE(sample_chunk_keys, 2U);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  ASSERT_TRUE(rich_before.IsMeasured());
  ASSERT_TRUE(rich_before.Column(0).IsNonDecreasing());
  ASSERT_TRUE(rich_before.Column(0).NormsExactUpper());
  ASSERT_NE(rich_before.Column(0).Hll(), nullptr);
  ASSERT_EQ(rich_before.Column(7).Hll(), nullptr);
  ASSERT_TRUE(rich_before.Column(7).VectorStats().has_value());
  ASSERT_NE(rich_before.RowSample(), nullptr);
  ASSERT_NE(rich_before.FunctionalDeps(), nullptr);
  ASSERT_FALSE(rich_before.FunctionalDeps()->empty());
  ASSERT_NE(wide_before.RowSampleDataPtr(), nullptr);
  ASSERT_TRUE(wide_before.RowSampleDataPtr()->IsColumnElided(0));

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path));
  const UnwindGuard cleanup([&] { reopened->DeleteAll(); });
  {
    TransactionContext ro = reopened->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, rich_after,
                          reopened->GetStatistics(ro, "rich"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, empty_after,
                          reopened->GetStatistics(ro, "empty_m"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, unanalyzed_after,
                          reopened->GetStatistics(ro, "unanalyzed"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, wide_after,
                          reopened->GetStatistics(ro, "wide"));

    EXPECT_EQ(rich_after, rich_before);
    EXPECT_EQ(empty_after, empty_measured_before);
    EXPECT_TRUE(empty_after.IsMeasured());
    EXPECT_EQ(empty_after.Rows(), 0U);
    EXPECT_TRUE(empty_after.Column(0).IsNonDecreasing());
    EXPECT_FALSE(unanalyzed_after.IsMeasured());
    EXPECT_FALSE(unanalyzed_after.Column(0).IsMeasured());
    EXPECT_FALSE(unanalyzed_after.Column(0).IsNonDecreasing());
    EXPECT_EQ(wide_after, wide_before);
    ASSERT_NE(wide_after.RowSampleDataPtr(), nullptr);
    EXPECT_TRUE(wide_after.RowSampleDataPtr()->IsColumnElided(0));
    EXPECT_FALSE(wide_after.RowSampleDataPtr()->IsColumnElided(1));
    ASSERT_NE(wide_after.RowSample(), nullptr);
    EXPECT_TRUE(wide_after.RowSample()->front()[0].IsNull());
    EXPECT_EQ(wide_after.RowSample()->front()[1].value.varchar_value.size(),
              120U);

    // Shared stats LRU shares immutable sample/HLL payloads across calls.
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, rich_again,
                          reopened->GetStatistics(ro, "RICH"));
    EXPECT_EQ(rich_after.RowSampleDataPtr().get(),
              rich_again.RowSampleDataPtr().get());
    EXPECT_EQ(rich_after.Column(0).HllPtr().get(),
              rich_again.Column(0).HllPtr().get());
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Shrinking sample chunks and dropping FDs deletes stale F/S* subkeys.
  {
    TransactionContext ctx = reopened->BeginContext();
    std::vector<ColumnStats> shrunk_cols;
    for (size_t i = 0; i < wide_before.Columns(); ++i) {
      shrunk_cols.push_back(wide_before.Column(i));
    }
    TableStatistics shrunk(Schema("", {}));
    shrunk.Assign(wide_before.Rows(), std::move(shrunk_cols), 0, true, nullptr,
                  nullptr);
    ASSERT_SUCCESS(reopened->UpdateStatistics(ctx, "wide", shrunk));
    const auto wide_keys = ListStatsSubkeys(ctx.txn_, "wide");
    EXPECT_EQ(wide_keys.size(), 20U);

    // Rename & drop must clean up `rich` subkeys without touching `rich_x`.
    ASSERT_SUCCESS(reopened->RenameTable(ctx, "rich", "rich_renamed"));
    EXPECT_TRUE(ListStatsSubkeys(ctx.txn_, "rich").empty());
    EXPECT_FALSE(ListStatsSubkeys(ctx.txn_, "rich_renamed").empty());
    ASSERT_SUCCESS(reopened->DropTable(ctx, "rich_renamed"));
    EXPECT_TRUE(ListStatsSubkeys(ctx.txn_, "rich_renamed").empty());
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sib_stats,
                          reopened->GetStatistics(ctx, "rich_x"));
    EXPECT_EQ(sib_stats.Rows(), 1U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(DatabaseExtraTest, StatsV8TlcsRoundTripPreservesBundle) {
  const std::string path = "stats_v8_tlcs_" + RandomString();
  TableStatistics before(Schema("", {}));
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    Schema sc(
        "tlcs_s",
        {Column("id", ValueType::kInt64), Column("grp", ValueType::kInt64),
         Column("dep", ValueType::kInt64), Column("tag", ValueType::kVarChar)});
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      for (int64_t i = 0; i < 300; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_,
                       Row({Value(i), Value(i % 25), Value((i % 25) % 5),
                            Value("tag-" + std::to_string(i % 10))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "tlcs_s", true, false));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "tlcs_s"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ro, "tlcs_s"));
      before = std::move(st);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  ASSERT_TRUE(before.IsMeasured());
  ASSERT_TRUE(before.Column(0).IsNonDecreasing());
  ASSERT_TRUE(before.Column(0).NormsExactUpper());
  ASSERT_NE(before.Column(0).Hll(), nullptr);
  ASSERT_NE(before.RowSample(), nullptr);
  ASSERT_EQ(before.RowSample()->size(), 300U);
  ASSERT_NE(before.FunctionalDeps(), nullptr);
  ASSERT_FALSE(before.FunctionalDeps()->empty());

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path));
  const UnwindGuard cleanup([&] { reopened->DeleteAll(); });
  TransactionContext ro = reopened->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, after,
                        reopened->GetStatistics(ro, "tlcs_s"));
  EXPECT_EQ(after, before);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(DatabaseExtraTest, StatsV8CatalogFailsClosedOnLegacyAndCorruptSubkeys) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  auto make_analyzed = [&](const std::string& name) {
    TransactionContext ctx = db_->BeginContext();
    Schema sc(name,
              {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 160; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i % 20), Value((i % 20) / 2)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, name));
    ASSERT_SUCCESS(ctx.PreCommit());
  };
  auto expect_corrupt = [&](const std::string& name) {
    db_->BumpSchemaEpoch();
    TransactionContext ro = db_->BeginReadOnlyContext();
    const auto res = db_->GetStatistics(ro, name);
    EXPECT_FALSE(res.HasValue()) << name;
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kCorrupt) << name;
    ASSERT_SUCCESS(ro.PreCommit());
  };

  BPlusTree stats_tree(kTestStatisticsCatalogRoot);

  // 1. Legacy TLSTMET7 metadata.
  ASSERT_NO_FATAL_FAILURE(make_analyzed("corrupt_met7"));
  {
    std::string payload;
    Encoder enc(payload);
    enc << uint64_t{0x544C53544D455437ULL} << uint64_t{2} << uint64_t{160};
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(stats_tree.Update(ctx.txn_, "corrupt_met7", payload));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_NO_FATAL_FAILURE(expect_corrupt("corrupt_met7"));

  // 2. Legacy monolithic TLSTATS v7 metadata.
  ASSERT_NO_FATAL_FAILURE(make_analyzed("corrupt_v7"));
  {
    std::string payload;
    Encoder enc(payload);
    enc << uint64_t{0x544C535441545302ULL} << uint64_t{7} << uint64_t{160};
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(stats_tree.Update(ctx.txn_, "corrupt_v7", payload));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_NO_FATAL_FAILURE(expect_corrupt("corrupt_v7"));

  // 3. Missing column subkey C\0\0.
  ASSERT_NO_FATAL_FAILURE(make_analyzed("corrupt_no_col"));
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        stats_tree.Delete(ctx.txn_, MakeStatsColSubkey("corrupt_no_col", 0)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_NO_FATAL_FAILURE(expect_corrupt("corrupt_no_col"));

  // 4. Missing FD subkey F.
  ASSERT_NO_FATAL_FAILURE(make_analyzed("corrupt_no_fd"));
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        stats_tree.Delete(ctx.txn_, MakeStatsFdSubkey("corrupt_no_fd")));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_NO_FATAL_FAILURE(expect_corrupt("corrupt_no_fd"));

  // 5. Missing row-sample chunk subkey S\0\0.
  ASSERT_NO_FATAL_FAILURE(make_analyzed("corrupt_no_smp"));
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(stats_tree.Delete(
        ctx.txn_, MakeStatsSampleSubkey("corrupt_no_smp", 0)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_NO_FATAL_FAILURE(expect_corrupt("corrupt_no_smp"));

  // 6. Unexpected subkey tag X.
  ASSERT_NO_FATAL_FAILURE(make_analyzed("corrupt_extra"));
  {
    std::string bad_key = "corrupt_extra";
    bad_key.push_back('\0');
    bad_key.push_back('X');
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(stats_tree.Insert(ctx.txn_, bad_key, "junk"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_NO_FATAL_FAILURE(expect_corrupt("corrupt_extra"));

  // 7. Legacy TLSTMET8 metadata.
  ASSERT_NO_FATAL_FAILURE(make_analyzed("corrupt_met8"));
  {
    std::string payload;
    Encoder enc(payload);
    enc << uint64_t{0x544C53544D455438ULL} << uint8_t{1} << uint32_t{2}
        << uint64_t{160} << uint64_t{1} << int64_t{0} << uint64_t{0}
        << uint32_t{0} << uint16_t{0} << uint32_t{0};
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(stats_tree.Update(ctx.txn_, "corrupt_met8", payload));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_NO_FATAL_FAILURE(expect_corrupt("corrupt_met8"));
}

TEST_F(DatabaseExtraTest,
       StatsV9LazyStartupDecodeMetaFailClosedAndExtendedRoundTrip) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  BPlusTree stats_tree(kTestStatisticsCatalogRoot);

  // 1. PhysicalTableStats, IndexStats, and TLSTEXT9 survive reopen and
  //    meta-only modification-count flush; missing E\0\0 fails closed.
  {
    const std::string path = "stats_v9_ext_" + RandomString();
    const PhysicalTableStats phys{.heap_page_count = 3,
                                  .stub_page_count = 0,
                                  .cold_page_count = 1,
                                  .heap_bytes = 1024};
    const std::vector<IndexStats> idxs = {
        IndexStats{.index_name = "idx_ab",
                   .kind = IndexStatKind::kLsm,
                   .root_pid = 42,
                   .entry_count = 55,
                   .live_entries = 50,
                   .tombstone_count = 5,
                   .run_count = 1,
                   .level_count = 1,
                   .size_bytes = 2048,
                   .prefix_ndv = {10, 50}},
    };
    const ExtendedStatEntry ext{
        .user_declared = true,
        .stat_name = "s_ab",
        .cols = {0, 1},
        .payload = MultiColStats{.has_ndv = true,
                                 .ndv_subsets = {{0x03, 25, 25}},
                                 .mcv = {},
                                 .deps = {}},
    };
    {
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                            Database::Create(path));
      TransactionContext ctx = db->BeginContext();
      Schema sc("t", {Column("a", ValueType::kInt64),
                      Column("b", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      for (int64_t i = 0; i < 50; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i % 10), Value(i)})).GetStatus());
      }
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "t"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ctx, "t"));
      st.SetPhysicalStats(phys);
      st.SetIndexStats(idxs);
      st.SetExtendedStats({ext});
      ASSERT_SUCCESS(db->UpdateStatistics(ctx, "t", st));
      ASSERT_SUCCESS(ctx.PreCommit());
      db->RecordTableDmlCommitted("t", 7);
      ASSERT_SUCCESS(
          db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(path));
    const UnwindGuard cleanup([&] { reopened->DeleteAll(); });
    {
      TransactionContext ro = reopened->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            reopened->GetStatistics(ro, "t"));
      EXPECT_EQ(st.PhysicalStats(), phys);
      ASSERT_NE(st.Indexes(), nullptr);
      EXPECT_EQ(*st.Indexes(), idxs);
      ASSERT_NE(st.ExtendedStats(), nullptr);
      ASSERT_EQ(st.ExtendedStats()->size(), 1U);
      EXPECT_EQ((*st.ExtendedStats())[0], ext);
      EXPECT_EQ(st.ModificationCount(), 7U);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    {
      std::string ext_key = "t";
      ext_key.push_back('\0');
      ext_key.push_back('E');
      ext_key.push_back('\0');
      ext_key.push_back('\0');
      TransactionContext ctx = reopened->BeginContext();
      ASSERT_SUCCESS(stats_tree.Delete(ctx.txn_, ext_key));
      ASSERT_SUCCESS(ctx.PreCommit());
      reopened->BumpSchemaEpoch();
      TransactionContext ro = reopened->BeginReadOnlyContext();
      EXPECT_EQ(reopened->GetStatistics(ro, "t").GetStatus().GetCode(),
                StatusCode::kCorrupt);
      ASSERT_SUCCESS(ro.PreCommit());
    }
  }

  // 2. Corrupt TLSTCOL9 subkey does NOT fail Database::Create (lazy startup
  //    decode reads only TLSTMET9), then fails closed on GetStatistics.
  {
    const std::string path = "stats_v9_lazy_" + RandomString();
    {
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                            Database::Create(path));
      TransactionContext ctx = db->BeginContext();
      Schema sc("lazy_t", {Column("a", ValueType::kInt64)});
      ASSERT_SUCCESS(db->CreateTable(ctx, sc).GetStatus());
      ASSERT_SUCCESS(
          stats_tree.Update(ctx.txn_, MakeStatsColSubkey("lazy_t", 0), "bad"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(path));
    const UnwindGuard cleanup([&] { reopened->DeleteAll(); });
    TransactionContext ro = reopened->BeginReadOnlyContext();
    EXPECT_EQ(reopened->GetStatistics(ro, "lazy_t").GetStatus().GetCode(),
              StatusCode::kCorrupt);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 3. Legacy TLSTMET8 fails closed during Database::Create.
  {
    const std::string path = "stats_v9_met8_open_" + RandomString();
    {
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                            Database::Create(path));
      TransactionContext ctx = db->BeginContext();
      Schema sc("old_t", {Column("a", ValueType::kInt64)});
      ASSERT_SUCCESS(db->CreateTable(ctx, sc).GetStatus());
      std::string v8_meta;
      Encoder enc(v8_meta);
      enc << uint64_t{0x544C53544D455438ULL} << uint8_t{0} << uint32_t{1}
          << uint64_t{0} << uint64_t{0} << int64_t{0} << uint64_t{0}
          << uint32_t{0} << uint16_t{0} << uint32_t{0};
      ASSERT_SUCCESS(stats_tree.Update(ctx.txn_, "old_t", v8_meta));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    const auto reopened = Database::Create(path);
    EXPECT_FALSE(reopened.HasValue());
    EXPECT_EQ(reopened.GetStatus().GetCode(), StatusCode::kCorrupt);
  }
}

TEST_F(DatabaseExtraTest,
       AutoAnalyzeSoftPublishesUnderConcurrentDmlAndClearsLayoutProofs) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  {
    TransactionContext ctx = db_->BeginContext();
    Schema sc("aa_dml", {Column("k", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db_->RecordTableDmlCommitted("aa_dml", 300);

  std::atomic<bool> armed{true};
  const UnwindGuard cleanup_hook(
      [db = db_.get()] { db->SetBeforeAutoAnalyzePublishHookForTest({}); });
  db_->SetBeforeAutoAnalyzePublishHookForTest([&] {
    if (!armed.exchange(false, std::memory_order_acq_rel)) {
      return;
    }
    TransactionContext dml = db_->BeginContext();
    auto tbl_or = db_->GetTable(dml, "aa_dml");
    ASSERT_SUCCESS(tbl_or.GetStatus());
    Table tbl = tbl_or.MoveValue();
    for (int64_t i = 0; i < 5; ++i) {
      ASSERT_SUCCESS(tbl.Insert(dml.txn_, Row({Value(-1 - i)})).GetStatus());
    }
    ASSERT_SUCCESS(dml.PreCommit());
    db_->RecordTableDmlCommitted("aa_dml", 5);
  });

  const Status st = db_->RunAutoAnalyzeTable("aa_dml");

  ASSERT_SUCCESS(st);
  EXPECT_EQ(db_->TablePendingMutations("aa_dml"), 5U);
  TransactionContext ro = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, stats,
                        db_->GetStatistics(ro, "aa_dml"));
  EXPECT_TRUE(stats.IsMeasured());
  EXPECT_EQ(stats.Rows(), 20U);
  EXPECT_EQ(stats.LayoutGeneration(), 0U);
  EXPECT_FALSE(stats.Column(0).IsNonDecreasing());
  EXPECT_FALSE(stats.Column(0).NormsExactUpper());
  EXPECT_EQ(stats.ModificationCount(), 5U);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(DatabaseExtraTest,
       MaybeTriggerAutoAnalyzeIfIdleRefreshesAgeStaleDirtyTable) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "aa_idle_age_" + RandomString();
  const int64_t wall_now_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    TransactionContext ctx = db->BeginContext();
    Schema sc("aged", {Column("k", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(int64_t{1})})).GetStatus());
    TableStatistics ts(sc);
    ASSERT_SUCCESS(ts.Update(ctx.txn_, tbl));
    ts.SetAnalyzedAtMs(wall_now_ms - 120000);
    ts.SetModificationCount(0);
    ASSERT_SUCCESS(db->UpdateStatistics(ctx, "aged", ts));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path));
  const UnwindGuard cleanup([&] { reopened->DeleteAll(); });
  ASSERT_FALSE(reopened->HasPendingAutoAnalyze());
  reopened->RecordTableDmlCommitted("aged", 1);
  ASSERT_FALSE(reopened->HasPendingAutoAnalyze());
  ASSERT_TRUE(reopened->TableNeedsAutoAnalyze("aged"));

  const size_t refreshed = reopened->MaybeTriggerAutoAnalyzeIfIdle(1);

  EXPECT_EQ(refreshed, 1U);
  EXPECT_FALSE(reopened->TableNeedsAutoAnalyze("aged"));
  EXPECT_EQ(reopened->TablePendingMutations("aged"), 0U);
}

TEST_F(DatabaseExtraTest, AutoAnalyzeBusyFairAgingAndDisable) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(ctx,
                         Schema("aa_hot", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db_->CreateTable(ctx,
                         Schema("aa_cold", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const uint64_t hot_e0 = db_->TableStatsEpoch("aa_hot");
  const uint64_t cold_e0 = db_->TableStatsEpoch("aa_cold");
  db_->RecordTableDmlCommitted("aa_hot", 5000);
  db_->RecordTableDmlCommitted("aa_cold", 300);

  // Hold an active transaction throughout to exercise the busy path.
  TransactionContext holder = db_->BeginReadOnlyContext();
  Database::AutoAnalyzePolicy busy_policy;
  busy_policy.max_tables = 1;
  busy_policy.max_defer_ms = 0;

  busy_policy.allow_while_busy = false;
  EXPECT_EQ(db_->MaybeTriggerAutoAnalyze(busy_policy), 0U);
  busy_policy.allow_while_busy = true;

  db_->SetAutoAnalyzeEnabled(false);
  EXPECT_EQ(db_->MaybeTriggerAutoAnalyze(busy_policy), 0U);
  db_->SetAutoAnalyzeEnabled(true);

  // First call analyzes the hotter table; immediately re-dirty aa_hot with an
  // even larger delta so round-robin last_attempt_seq must still pick aa_cold.
  EXPECT_EQ(db_->MaybeTriggerAutoAnalyze(busy_policy), 1U);
  EXPECT_GT(db_->TableStatsEpoch("aa_hot"), hot_e0);
  db_->RecordTableDmlCommitted("aa_hot", 10000);

  EXPECT_EQ(db_->MaybeTriggerAutoAnalyze(busy_policy), 1U);
  EXPECT_GT(db_->TableStatsEpoch("aa_cold"), cold_e0);
  EXPECT_FALSE(db_->TableNeedsAutoAnalyze("aa_cold"));

  // Mid-scan commit delta must be retained without being dropped on publish.
  const UnwindGuard clear_hook(
      [&] { db_->SetBeforeAutoAnalyzePublishHookForTest({}); });
  db_->SetBeforeAutoAnalyzePublishHookForTest(
      [&] { db_->RecordTableDmlCommitted("aa_hot", 42); });
  EXPECT_EQ(db_->MaybeTriggerAutoAnalyze(busy_policy), 1U);
  EXPECT_EQ(db_->TablePendingMutations("aa_hot"), 42U);

  ASSERT_SUCCESS(holder.Abort());
}

TEST_F(DatabaseExtraTest,
       WriteCheckpointFlushesPendingStatsModificationCountWithoutEpochBump) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "aa_mod_flush_" + RandomString();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ctx = db->BeginContext();
      Schema sc("mods_t", {Column("k", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      for (int64_t i = 0; i < 10; ++i) {
        ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
      }
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "mods_t"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    const uint64_t epoch_before = db->SchemaEpoch();
    db->RecordTableDmlCommitted("mods_t", 17);
    ASSERT_FALSE(db->TableNeedsAutoAnalyze("mods_t"));

    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    EXPECT_EQ(db->SchemaEpoch(), epoch_before);
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path));
  const UnwindGuard cleanup([&] { reopened->DeleteAll(); });
  EXPECT_EQ(reopened->TablePendingMutations("mods_t"), 17U);
  TransactionContext ro = reopened->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                        reopened->GetStatistics(ro, "mods_t"));
  EXPECT_EQ(st.ModificationCount(), 17U);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(DatabaseTlcsStubSafetyTest,
     V4ToV5StubWithoutBackupFailsClosedAndPreservesFile) {
  ASSERT_EQ(TlcsFile::kFormatVersion, 5U);
  const std::string prefix = "tlcs_v4v5_stub_nobak_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  page_id_t first_pid = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db->CreateTable(ctx, Schema("t", {Column("id", ValueType::kInt64)})));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "t"));
    ASSERT_SUCCESS(comp.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  const std::vector<char> expected_v4 = PatchTlcsHeaderVersion(tlcs_path, 4U);
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

  auto reopened = Database::Create(prefix);

  ASSERT_FALSE(reopened.HasValue());
  EXPECT_EQ(reopened.GetStatus(), Status::kCorrupt);
  EXPECT_TRUE(std::filesystem::exists(tlcs_path));
  EXPECT_EQ(ReadBinaryFile(tlcs_path), expected_v4);
}

TEST(DatabaseTlcsStubSafetyTest,
     V4ToV5StubRejectsV4BackupAndPreservesOriginalFile) {
  ASSERT_EQ(TlcsFile::kFormatVersion, 5U);
  const std::string prefix = "tlcs_v4v5_stub_v4bak_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  page_id_t first_pid = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db->CreateTable(ctx, Schema("t", {Column("id", ValueType::kInt64)})));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "t"));
    ASSERT_SUCCESS(comp.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  const std::string bak_path = tlcs_path + ".bak.v4stale";
  std::filesystem::copy_file(tlcs_path, bak_path);
  static_cast<void>(PatchTlcsHeaderVersion(bak_path, 4U));
  {
    std::ofstream append(bak_path, std::ios::binary | std::ios::app);
    append.put('\x7F');
  }
  const std::vector<char> expected_v4 = PatchTlcsHeaderVersion(tlcs_path, 4U);
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(bak_path));

  auto reopened = Database::Create(prefix);

  ASSERT_FALSE(reopened.HasValue());
  EXPECT_EQ(reopened.GetStatus(), Status::kCorrupt);
  EXPECT_TRUE(std::filesystem::exists(tlcs_path));
  EXPECT_EQ(ReadBinaryFile(tlcs_path), expected_v4);
}

TEST(DatabaseTlcsStubSafetyTest,
     V4ToV5MidChainStubAfterNonStubFirstPageFailsClosedAndPreservesFile) {
  ASSERT_EQ(TlcsFile::kFormatVersion, 5U);
  const std::string prefix = "tlcs_v4v5_midstub_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  page_id_t first_pid = 0;
  page_id_t stub_pid = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          db->CreateTable(ctx, Schema("t", {Column("id", ValueType::kInt64)})));
      first_pid = tbl.FirstPageId();
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(int64_t{1})})).HasValue());
      ASSIGN_OR_ASSERT_FAIL(
          Table, stbl,
          db->CreateTable(ctx,
                          Schema("t_stub", {Column("id", ValueType::kInt64)})));
      stub_pid = stbl.FirstPageId();
      for (int64_t i = 0; i < 32; ++i) {
        ASSERT_TRUE(stbl.Insert(ctx.txn_, Row({Value(i)})).HasValue());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext comp = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "t_stub"));
      ASSERT_SUCCESS(comp.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(PageRef, stub_page,
                            ctx.txn_.GetPageManager()->GetPage(stub_pid));
      ASSERT_TRUE(stub_page->body.row_page.IsColumnarStub());
      stub_page.PageUnlock();
      ASSIGN_OR_ASSERT_FAIL(PageRef, first_page,
                            ctx.txn_.GetPageManager()->GetPage(first_pid));
      ASSERT_FALSE(first_page->body.row_page.IsColumnarStub());
      ASSERT_SUCCESS(first_page->SetNextPage(ctx.txn_, stub_pid));
      first_page.PageUnlock();
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  const std::vector<char> expected_v4 =
      WriteVersionMismatchedTlcsHeader(tlcs_path, first_pid, 4U);
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

  auto reopened = Database::Create(prefix);

  ASSERT_FALSE(reopened.HasValue());
  EXPECT_EQ(reopened.GetStatus(), Status::kCorrupt);
  EXPECT_TRUE(std::filesystem::exists(tlcs_path));
  EXPECT_EQ(ReadBinaryFile(tlcs_path), expected_v4);
}

TEST(DatabaseTlcsStubSafetyTest,
     V4ToV5StubWithMatchingV5BackupRestoresAndReadsAllRows) {
  ASSERT_EQ(TlcsFile::kFormatVersion, 5U);
  const std::string prefix = "tlcs_v4v5_stub_bak_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  page_id_t first_pid = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db->CreateTable(ctx,
                        Schema("t", {Column("id", ValueType::kInt64),
                                     Column("label", ValueType::kVarChar)})));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value("r_" + std::to_string(i))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "t"));
    ASSERT_SUCCESS(comp.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  const std::string bak_path = tlcs_path + ".bak.v5restore";
  std::filesystem::copy_file(tlcs_path, bak_path);
  static_cast<void>(PatchTlcsHeaderVersion(tlcs_path, 4U));
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(prefix));

  EXPECT_FALSE(TlcsFile::IsVersionMismatch(tlcs_path));
  TransactionContext ro = reopened->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, reopened->GetTable(ro, "t"));
  ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
  EXPECT_EQ(tbl.GetBackingTlcsStore()->FormatVersion(), 5U);
  Iterator it = tbl.BeginFullScan(ro.txn_);
  int64_t count = 0;
  for (; it.IsValid(); ++it, ++count) {
    EXPECT_EQ((*it)[0].AsInt64(), count);
    EXPECT_EQ((*it)[1].AsStringView(), "r_" + std::to_string(count));
  }
  ASSERT_SUCCESS(it.GetStatus());
  EXPECT_EQ(count, 64);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(DatabaseTlcsStubSafetyTest, V4ToV5HeapOnlyRebuildsAsV5AndReadsAllRows) {
  ASSERT_EQ(TlcsFile::kFormatVersion, 5U);
  const std::string prefix = "tlcs_v4v5_heap_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  page_id_t first_pid = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db->CreateTable(ctx,
                        Schema("t", {Column("id", ValueType::kInt64),
                                     Column("label", ValueType::kVarChar)})));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value("h_" + std::to_string(i))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  static_cast<void>(WriteVersionMismatchedTlcsHeader(tlcs_path, first_pid, 4U));
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(prefix));

  EXPECT_FALSE(TlcsFile::IsVersionMismatch(tlcs_path));
  ASSERT_TRUE(std::filesystem::exists(tlcs_path));
  TransactionContext ro = reopened->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, reopened->GetTable(ro, "t"));
  ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
  EXPECT_EQ(tbl.GetBackingTlcsStore()->FormatVersion(), 5U);
  Iterator it = tbl.BeginFullScan(ro.txn_);
  int64_t count = 0;
  for (; it.IsValid(); ++it, ++count) {
    EXPECT_EQ((*it)[0].AsInt64(), count);
    EXPECT_EQ((*it)[1].AsStringView(), "h_" + std::to_string(count));
  }
  ASSERT_SUCCESS(it.GetStatus());
  EXPECT_EQ(count, 64);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(DatabaseTlcsStubSafetyTest,
     V4ToV5IncompleteChainScanFailsClosedAndPreservesFile) {
  ASSERT_EQ(TlcsFile::kFormatVersion, 5U);
  {
    const std::string prefix = "tlcs_v4v5_dangling_" + RandomString(12);
    const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
    page_id_t first_pid = 0;
    {
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                            Database::Create(prefix));
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          db->CreateTable(ctx, Schema("t", {Column("id", ValueType::kInt64)})));
      first_pid = tbl.FirstPageId();
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(int64_t{1})})).HasValue());
      ASSIGN_OR_ASSERT_FAIL(PageRef, first_page,
                            ctx.txn_.GetPageManager()->GetPage(first_pid));
      ASSERT_SUCCESS(first_page->SetNextPage(ctx.txn_, page_id_t{999999}));
      first_page.PageUnlock();
      ASSERT_SUCCESS(ctx.PreCommit());
      ASSERT_SUCCESS(
          db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    }
    const std::string tlcs_path =
        prefix + ".db.tlcs." + std::to_string(first_pid);
    const std::vector<char> expected =
        WriteVersionMismatchedTlcsHeader(tlcs_path, first_pid, 4U);
    ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

    auto reopened = Database::Create(prefix);

    ASSERT_FALSE(reopened.HasValue());
    EXPECT_EQ(reopened.GetStatus(), Status::kCorrupt);
    EXPECT_TRUE(std::filesystem::exists(tlcs_path));
    EXPECT_EQ(ReadBinaryFile(tlcs_path), expected);
  }
  {
    const std::string prefix = "tlcs_v4v5_cycle_" + RandomString(12);
    const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
    page_id_t first_pid = 0;
    page_id_t second_pid = 0;
    {
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                            Database::Create(prefix));
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          db->CreateTable(ctx,
                          Schema("t", {Column("id", ValueType::kInt64),
                                       Column("pad", ValueType::kVarChar)})));
      first_pid = tbl.FirstPageId();
      const std::string pad(1500, 'c');
      for (int64_t i = 0; i < 40 && second_pid == 0; ++i) {
        ASSIGN_OR_ASSERT_FAIL(
            RowPosition, pos,
            tbl.Insert(ctx.txn_, Row({Value(i), Value(std::string(pad))})));
        if (pos.page_id != first_pid) {
          second_pid = pos.page_id;
        }
      }
      ASSERT_NE(second_pid, 0U);
      ASSIGN_OR_ASSERT_FAIL(PageRef, second_page,
                            ctx.txn_.GetPageManager()->GetPage(second_pid));
      ASSERT_SUCCESS(second_page->SetNextPage(ctx.txn_, first_pid));
      second_page.PageUnlock();
      ASSERT_SUCCESS(ctx.PreCommit());
      ASSERT_SUCCESS(
          db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    }
    const std::string tlcs_path =
        prefix + ".db.tlcs." + std::to_string(first_pid);
    const std::vector<char> expected =
        WriteVersionMismatchedTlcsHeader(tlcs_path, first_pid, 4U);
    ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

    auto reopened = Database::Create(prefix);

    ASSERT_FALSE(reopened.HasValue());
    EXPECT_EQ(reopened.GetStatus(), Status::kCorrupt);
    EXPECT_TRUE(std::filesystem::exists(tlcs_path));
    EXPECT_EQ(ReadBinaryFile(tlcs_path), expected);
  }
}

TEST_F(DatabaseExtraTest,
       NativeTemporalTableIndexesConstraintsAndIntervalTlcsFallback) {
  const Schema schema(
      "nat_temp",
      {Column("id", ValueType::kInt64), Column("tm", ValueType::kTime),
       Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("iv", ValueType::kInterval)});
  const Schema text_schema("txt_iv", {Column("txt", ValueType::kVarChar)});

  const Value tm0 = Value::TimeFromNanos(0);
  const Value tm1 =
      Value::TimeFromNanos((int64_t{45'045} * kNanosPerSecond) + 123);
  const Value tm2 = Value::TimeFromNanos(kTimeMaxNanos);
  const Value ts0 = Value::Timestamp(TimestampValue{-86'400, 500, 0});
  const Value ts1 = Value::Timestamp(TimestampValue{0, 0, 0});
  const Value ts2 =
      Value::Timestamp(TimestampValue{1'700'000'000, 999'999'999, 0});
  const Value dt0 = Value::Datetime(TimestampValue{-1, 999'999'999, 0});
  const Value dt1 = Value::Datetime(TimestampValue{86'400, 0, 0});
  const Value dt2 = Value::Datetime(TimestampValue{1'700'000'000, 42, 0});
  const Value iv0 =
      Value::Interval(IntervalValue{.months = -2, .days = 0, .nanos = 0});
  const Value iv1 =
      Value::Interval(IntervalValue{.months = 0, .days = 3, .nanos = 500});
  const Value iv2 =
      Value::Interval(IntervalValue{.months = 1, .days = 0, .nanos = 0});

  RowPosition pos1{};
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(ctx, text_schema).GetStatus());
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "nat_temp",
        IndexSchema("idx_tm", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "nat_temp",
        IndexSchema("idx_ts", {2}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "nat_temp",
        IndexSchema("idx_dt", {3}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "nat_temp",
        IndexSchema("idx_iv", {4}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "nat_temp"));
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{0}), tm0, ts0, dt0, iv0}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, p1,
        tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), tm1, ts1, dt1, iv1})));
    pos1 = p1;
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{2}), tm2, ts2, dt2, iv2}))
            .GetStatus());
    ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(int64_t{3}), Value(),
                                             Value(), Value(), Value()}))
                       .GetStatus());

    // Constraint validation: INTERVAL/text mismatch and invalid values.
    const Value iv_text(std::string("0-0 3 0:0:0"));
    EXPECT_FALSE(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{9}), tm0, ts0, dt0, iv_text}))
            .HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, ttbl, db_->GetTable(ctx, "txt_iv"));
    EXPECT_FALSE(ttbl.Insert(ctx.txn_, Row({iv1})).HasValue());
    EXPECT_TRUE(ttbl.Insert(ctx.txn_, Row({iv_text})).HasValue());

    Value bad_tm_neg = Value::TimeFromNanos(0);
    bad_tm_neg.value.int_value = -1;
    Value bad_tm_hi = Value::TimeFromNanos(0);
    bad_tm_hi.value.int_value = kTimeMaxNanos + 1;
    Value bad_ts_ns = Value::Timestamp(TimestampValue{0, 0, 0});
    bad_ts_ns.value.timestamp_value.nanos = 1'000'000'000;
    Value bad_ts_sec = Value::Timestamp(TimestampValue{0, 0, 0});
    bad_ts_sec.value.timestamp_value.seconds = kTimestampMaxSeconds + 1;
    Value bad_dt_sec = Value::Datetime(TimestampValue{0, 0, 0});
    bad_dt_sec.value.timestamp_value.seconds = kTimestampMinSeconds - 1;
    EXPECT_FALSE(tbl.Insert(ctx.txn_,
                            Row({Value(int64_t{9}), bad_tm_neg, ts0, dt0, iv0}))
                     .HasValue());
    EXPECT_FALSE(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{9}), bad_tm_hi, ts0, dt0, iv0}))
            .HasValue());
    EXPECT_FALSE(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{9}), tm0, bad_ts_ns, dt0, iv0}))
            .HasValue());
    EXPECT_FALSE(tbl.Insert(ctx.txn_,
                            Row({Value(int64_t{9}), tm0, bad_ts_sec, dt0, iv0}))
                     .HasValue());
    EXPECT_FALSE(tbl.Insert(ctx.txn_,
                            Row({Value(int64_t{9}), tm0, ts0, bad_dt_sec, iv0}))
                     .HasValue());
    EXPECT_FALSE(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{9}), tm0, dt0, dt0, iv0}))
            .HasValue());
    EXPECT_FALSE(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{9}), tm0, ts0, ts0, iv0}))
            .HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto scan_ids = [&](size_t idx_pos, const Value& lo, const Value& hi,
                      slot_t col, ValueType expected_type) {
    std::vector<int64_t> ids;
    TransactionContext ro = db_->BeginReadOnlyContext();
    auto tbl_or = db_->GetTable(ro, "nat_temp");
    EXPECT_TRUE(tbl_or.HasValue());
    Table tbl = tbl_or.MoveValue();
    Iterator it = tbl.BeginIndexScan(ro.txn_, tbl.GetIndex(idx_pos), lo, hi);
    for (; it.IsValid(); ++it) {
      EXPECT_EQ((*it)[col].type, expected_type);
      ids.push_back((*it)[0].AsInt64());
    }
    EXPECT_EQ(it.GetStatus(), Status::kSuccess);
    EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
    return ids;
  };

  EXPECT_EQ(scan_ids(0, tm0, tm2, 1, ValueType::kTime),
            (std::vector<int64_t>{0, 1, 2}));
  EXPECT_EQ(scan_ids(1, ts0, ts2, 2, ValueType::kTimestamp),
            (std::vector<int64_t>{0, 1, 2}));
  EXPECT_EQ(scan_ids(2, dt0, dt2, 3, ValueType::kDatetime),
            (std::vector<int64_t>{0, 1, 2}));
  EXPECT_EQ(scan_ids(3, iv0, iv2, 4, ValueType::kInterval),
            (std::vector<int64_t>{0, 1, 2}));
  EXPECT_EQ(scan_ids(3, iv1, iv1, 4, ValueType::kInterval),
            (std::vector<int64_t>{1}));

  // Update row 1: change tm/ts/dt while keeping iv1 identical (SameIndexKey).
  const Value tm1_new = Value::TimeFromNanos(1'000);
  const Value ts1_new = Value::Timestamp(TimestampValue{500, 777, 0});
  const Value dt1_new = Value::Datetime(TimestampValue{500, 888, 0});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "nat_temp"));
    ASSERT_SUCCESS(
        tbl.Update(ctx.txn_, pos1,
                   Row({Value(int64_t{1}), tm1_new, ts1_new, dt1_new, iv1}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  EXPECT_TRUE(scan_ids(0, tm1, tm1, 1, ValueType::kTime).empty());
  EXPECT_EQ(scan_ids(0, tm1_new, tm1_new, 1, ValueType::kTime),
            (std::vector<int64_t>{1}));
  EXPECT_EQ(scan_ids(1, ts1_new, ts1_new, 2, ValueType::kTimestamp),
            (std::vector<int64_t>{1}));
  EXPECT_EQ(scan_ids(2, dt1_new, dt1_new, 3, ValueType::kDatetime),
            (std::vector<int64_t>{1}));
  EXPECT_EQ(scan_ids(3, iv1, iv1, 4, ValueType::kInterval),
            (std::vector<int64_t>{1}));

  // kInterval stays on the heap path (kNotImplemented), leaving rows intact.
  {
    TransactionContext comp = db_->BeginContext();
    EXPECT_EQ(db_->CompactTableToTlcs(comp, "nat_temp"),
              Status::kNotImplemented);
    comp.Abort();
  }
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "nat_temp"));
    EXPECT_EQ(tbl.GetBackingTlcsStore(), nullptr);
    size_t rows = 0;
    Iterator it = tbl.BeginFullScan(ro.txn_);
    for (; it.IsValid(); ++it) {
      ++rows;
    }
    ASSERT_SUCCESS(it.GetStatus());
    EXPECT_EQ(rows, 4U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST_F(DatabaseExtraTest,
       TableStatsEpochAdvancesPerTableOnCommitOnlyWithoutSchemaEpochBump) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const Schema schema_a("epoch_a", {Column("k", ValueType::kInt64)});
  const Schema schema_b("epoch_b", {Column("k", ValueType::kInt64)});
  {
    TransactionContext setup = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(setup, schema_a).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(setup, schema_b).GetStatus());
    ASSERT_SUCCESS(db_->RefreshStatistics(setup, "epoch_a"));
    ASSERT_SUCCESS(db_->RefreshStatistics(setup, "epoch_b"));
    ASSERT_SUCCESS(setup.PreCommit());
  }

  const uint64_t schema_before = db_->SchemaEpoch();
  const uint64_t cat_ts_before = db_->LastCatalogCommitTimestamp();
  const uint64_t epoch_a0 = db_->TableStatsEpoch("epoch_a");
  const uint64_t epoch_b0 = db_->TableStatsEpoch("epoch_b");
  const uint64_t pub0 = db_->StatsPublishEpoch();
  EXPECT_EQ(epoch_a0, 1U);
  EXPECT_EQ(epoch_b0, 1U);
  EXPECT_EQ(db_->TableStatsEpoch("EPOCH_A"), epoch_a0);
  EXPECT_EQ(db_->TableStatsEpoch("missing_epoch_tbl"), 0U);

  uint64_t hook_pub_epoch = 0;
  uint64_t hook_stats_ts = 0;
  class StatsEpochObserverHook final : public TransactionFinishHook {
   public:
    StatsEpochObserverHook(Database* db, uint64_t* pub_out, uint64_t* ts_out)
        : db_(db), pub_out_(pub_out), ts_out_(ts_out) {}
    void OnTransactionFinished(TransactionStatus st) noexcept override {
      if (st == TransactionStatus::kCommitted) {
        *pub_out_ = db_->StatsPublishEpoch();
        *ts_out_ = db_->LastStatsCommitTimestamp();
      }
    }

   private:
    Database* db_;
    uint64_t* pub_out_;
    uint64_t* ts_out_;
  };
  {
    TransactionContext writer = db_->BeginContext();
    ASSERT_FALSE(writer.HasUncommittedStatsUpdate());
    writer.txn_.AddFinishHook(std::make_unique<StatsEpochObserverHook>(
        db_.get(), &hook_pub_epoch, &hook_stats_ts));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(writer, "epoch_a"));
    for (int64_t i = 0; i < 5; ++i) {
      ASSERT_SUCCESS(tbl.Insert(writer.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(writer, "epoch_a"));

    EXPECT_TRUE(writer.HasUncommittedStatsUpdate());
    EXPECT_FALSE(writer.txn_.IsCatalogDirty());
    TransactionContext moved = std::move(writer);
    EXPECT_TRUE(moved.HasUncommittedStatsUpdate());
    EXPECT_FALSE(writer.HasUncommittedStatsUpdate());

    EXPECT_EQ(db_->TableStatsEpoch("epoch_a"), epoch_a0);
    EXPECT_EQ(db_->TableStatsEpoch("epoch_b"), epoch_b0);
    EXPECT_EQ(db_->SchemaEpoch(), schema_before);
    EXPECT_EQ(db_->StatsPublishEpoch(), pub0);

    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, local,
                          moved.GetStats("epoch_a"));
    EXPECT_EQ(local->Rows(), 5U);

    TransactionContext peer = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, peer_cached,
                          peer.GetStats("epoch_a"));
    EXPECT_EQ(peer_cached->Rows(), 0U);
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, peer_direct,
                          db_->GetStatistics(peer, "epoch_a"));
    EXPECT_EQ(peer_direct.Rows(), 0U);
    ASSERT_SUCCESS(peer.PreCommit());

    ASSERT_SUCCESS(moved.PreCommit());
    EXPECT_FALSE(moved.HasUncommittedStatsUpdate());
  }

  EXPECT_EQ(hook_pub_epoch, pub0 + 1);
  EXPECT_GT(hook_stats_ts, 0U);
  EXPECT_EQ(db_->SchemaEpoch(), schema_before);
  EXPECT_EQ(db_->LastCatalogCommitTimestamp(), cat_ts_before);
  EXPECT_EQ(db_->TableStatsEpoch("epoch_a"), epoch_a0 + 1);
  EXPECT_EQ(db_->TableStatsEpoch("epoch_b"), epoch_b0);
  EXPECT_EQ(db_->StatsPublishEpoch(), pub0 + 1);

  {
    TransactionContext after = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_a,
                          after.GetStats("epoch_a"));
    EXPECT_EQ(st_a->Rows(), 5U);
    ASSERT_SUCCESS(after.PreCommit());
  }

  const uint64_t epoch_a1 = db_->TableStatsEpoch("epoch_a");
  const uint64_t pub1 = db_->StatsPublishEpoch();
  const uint64_t stats_ts1 = db_->LastStatsCommitTimestamp();

  for (bool implicit_fail : {false, true}) {
    TransactionContext aborted = db_->BeginContext();
    TableStatistics fake = TableStatistics(schema_a).ScaleToRows(123456);
    ASSERT_SUCCESS(db_->UpdateStatistics(aborted, "epoch_a", fake));
    EXPECT_TRUE(aborted.HasUncommittedStatsUpdate());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, seen_local,
                          aborted.GetStats("epoch_a"));
    EXPECT_EQ(seen_local->Rows(), 123456U);
    if (implicit_fail) {
      aborted.txn_.MarkFailed();
      EXPECT_NE(aborted.PreCommit(), Status::kSuccess);
    } else {
      ASSERT_SUCCESS(aborted.Abort());
    }
    EXPECT_FALSE(aborted.HasUncommittedStatsUpdate());

    EXPECT_EQ(db_->SchemaEpoch(), schema_before);
    EXPECT_EQ(db_->TableStatsEpoch("epoch_a"), epoch_a1);
    EXPECT_EQ(db_->TableStatsEpoch("epoch_b"), epoch_b0);
    EXPECT_EQ(db_->StatsPublishEpoch(), pub1);
    EXPECT_EQ(db_->LastStatsCommitTimestamp(), stats_ts1);

    TransactionContext check = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_after,
                          check.GetStats("epoch_a"));
    EXPECT_EQ(st_after->Rows(), 5U);
    ASSERT_SUCCESS(check.PreCommit());
  }

  {
    SqlEngine engine(*db_);
    TransactionContext analyze_ctx = db_->BeginContext();
    ASSERT_TRUE(RunStatement(&engine, &analyze_ctx, "ANALYZE epoch_a;"));
    EXPECT_TRUE(analyze_ctx.HasUncommittedStatsUpdate());
    EXPECT_EQ(db_->TableStatsEpoch("epoch_a"), epoch_a1);
    ASSERT_SUCCESS(analyze_ctx.PreCommit());
    EXPECT_FALSE(analyze_ctx.HasUncommittedStatsUpdate());
  }

  EXPECT_EQ(db_->SchemaEpoch(), schema_before);
  EXPECT_EQ(db_->TableStatsEpoch("epoch_a"), epoch_a1 + 1);
  EXPECT_EQ(db_->TableStatsEpoch("epoch_b"), epoch_b0);

  {
    TransactionContext bad = db_->BeginContext();
    const Schema wrong("epoch_a", {Column("k", ValueType::kInt64),
                                   Column("v", ValueType::kInt64)});
    EXPECT_EQ(
        db_->UpdateStatistics(bad, "epoch_a", TableStatistics(wrong)).GetCode(),
        StatusCode::kInvalidArgument);
    EXPECT_FALSE(bad.HasUncommittedStatsUpdate());
    EXPECT_FALSE(bad.txn_.IsCatalogDirty());
    ASSERT_SUCCESS(bad.Abort());
  }

  EXPECT_EQ(db_->TableStatsEpoch("epoch_a"), epoch_a1 + 1);
  EXPECT_EQ(db_->SchemaEpoch(), schema_before);

  {
    TransactionContext drop = db_->BeginContext();
    ASSERT_SUCCESS(db_->DropTable(drop, "epoch_a"));
    ASSERT_SUCCESS(drop.PreCommit());
  }

  EXPECT_GT(db_->SchemaEpoch(), schema_before);
  EXPECT_EQ(db_->TableStatsEpoch("epoch_a"), 0U);
  EXPECT_EQ(db_->TableStatsEpoch("epoch_b"), epoch_b0);
}

TEST_F(DatabaseExtraTest, StatsCacheRespectsMvccSnapshotsAcrossStatsCommit) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  {
    TransactionContext setup = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(
               setup, Schema("mvcc_stats_t", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(setup, "mvcc_stats_t"));
    for (int64_t i = 0; i < 3; ++i) {
      ASSERT_SUCCESS(tbl.Insert(setup.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(setup, "mvcc_stats_t"));
    ASSERT_SUCCESS(setup.PreCommit());
  }

  std::shared_ptr<TableStatistics> warmed;
  {
    TransactionContext warm = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                          warm.GetStats("mvcc_stats_t"));
    EXPECT_EQ(st->Rows(), 3U);
    warmed = st;
    ASSERT_SUCCESS(warm.PreCommit());
  }

  TransactionContext old_ro_pinned = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, pinned_before,
                        old_ro_pinned.GetStats("mvcc_stats_t"));
  EXPECT_EQ(pinned_before.get(), warmed.get());

  TransactionContext old_ro_first = db_->BeginReadOnlyContext();
  TransactionContext old_ro_second = db_->BeginReadOnlyContext();
  const uint64_t schema_before = db_->SchemaEpoch();
  const uint64_t cat_ts_before = db_->LastCatalogCommitTimestamp();

  {
    TransactionContext writer = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(writer, "mvcc_stats_t"));
    for (int64_t i = 3; i < 10; ++i) {
      ASSERT_SUCCESS(tbl.Insert(writer.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(writer, "mvcc_stats_t"));
    ASSERT_SUCCESS(writer.PreCommit());
  }

  EXPECT_EQ(db_->SchemaEpoch(), schema_before);
  EXPECT_EQ(db_->LastCatalogCommitTimestamp(), cat_ts_before);
  ASSERT_LT(old_ro_first.txn_.SnapshotTimestamp(),
            db_->LastStatsCommitTimestamp());
  ASSERT_LT(old_ro_second.txn_.SnapshotTimestamp(),
            db_->LastStatsCommitTimestamp());

  // Pinned per-txn cache retains 3 rows; unpinned pre-commit snapshots bypass
  // the shared/thread caches (never reading from or inserting into them).
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, pinned_after,
                        old_ro_pinned.GetStats("mvcc_stats_t"));
  EXPECT_EQ(pinned_after.get(), pinned_before.get());
  EXPECT_EQ(pinned_after->Rows(), 3U);
  ASSERT_SUCCESS(old_ro_pinned.PreCommit());

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, old1,
                        old_ro_first.GetStats("mvcc_stats_t"));
  EXPECT_EQ(old1->Rows(), 10U);
  ASSERT_SUCCESS(old_ro_first.PreCommit());

  std::shared_ptr<TableStatistics> fresh_cached;
  {
    TransactionContext fresh1 = db_->BeginReadOnlyContext();
    ASSERT_GE(fresh1.txn_.SnapshotTimestamp(), db_->LastStatsCommitTimestamp());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, f1,
                          fresh1.GetStats("mvcc_stats_t"));
    EXPECT_EQ(f1->Rows(), 10U);
    EXPECT_NE(f1.get(), warmed.get());
    EXPECT_NE(f1.get(), old1.get());
    fresh_cached = f1;
    ASSERT_SUCCESS(fresh1.PreCommit());
  }

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, old2,
                        old_ro_second.GetStats("mvcc_stats_t"));
  EXPECT_EQ(old2->Rows(), 10U);
  EXPECT_NE(old2.get(), fresh_cached.get());
  ASSERT_SUCCESS(old_ro_second.PreCommit());

  {
    TransactionContext dirty = db_->BeginContext();
    const Schema sc("mvcc_stats_t", {Column("k", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->UpdateStatistics(dirty, "mvcc_stats_t",
                                         TableStatistics(sc).ScaleToRows(777)));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, d_st,
                          dirty.GetStats("mvcc_stats_t"));
    EXPECT_EQ(d_st->Rows(), 777U);
    EXPECT_NE(d_st.get(), fresh_cached.get());

    TransactionContext fresh2 = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, f2,
                          fresh2.GetStats("mvcc_stats_t"));
    EXPECT_EQ(f2->Rows(), 10U);
    EXPECT_EQ(f2.get(), fresh_cached.get());
    ASSERT_SUCCESS(fresh2.PreCommit());
    ASSERT_SUCCESS(dirty.Abort());
  }
}

TEST_F(DatabaseExtraTest, UncommittedStatsUpdateBlocksConcurrentCompaction) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const Schema sc("compact_stats_guard", {Column("k", ValueType::kInt64)});
  {
    TransactionContext setup = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(setup, sc));
    for (int64_t i = 0; i < 4; ++i) {
      ASSERT_SUCCESS(tbl.Insert(setup.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(setup, "compact_stats_guard"));
    ASSERT_SUCCESS(setup.PreCommit());
  }

  TransactionContext stats_writer = db_->BeginContext();
  ASSERT_SUCCESS(db_->UpdateStatistics(stats_writer, "compact_stats_guard",
                                       TableStatistics(sc).ScaleToRows(42)));
  EXPECT_TRUE(stats_writer.HasUncommittedStatsUpdate());
  EXPECT_FALSE(stats_writer.txn_.IsCatalogDirty());

  {
    TransactionContext compactor = db_->BeginContext();
    EXPECT_TRUE(compactor.txn_.HasOtherCatalogDirtyTransactions());
    EXPECT_EQ(db_->CompactTableToTlcs(compactor, "compact_stats_guard"),
              Status::kConflicts);
    ASSERT_SUCCESS(compactor.Abort());
  }

  ASSERT_SUCCESS(stats_writer.Abort());

  {
    TransactionContext compactor = db_->BeginContext();
    EXPECT_FALSE(compactor.txn_.HasOtherCatalogDirtyTransactions());
    ASSERT_SUCCESS(db_->CompactTableToTlcs(compactor, "compact_stats_guard"));
    ASSERT_SUCCESS(compactor.PreCommit());
  }
}

TEST(DatabaseLayoutEpochPersistenceTest,
     HeapLayoutEpochAndMutationsSurviveReopenAndCrashWithoutCheckpoint) {
  const std::string prefix = "layout_epoch_heap_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  uint64_t analyzed_gen = 0;

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          db->CreateTable(
              ctx, Schema("h", {Column("id", ValueType::kInt64,
                                       Constraint(Constraint::kPrimaryKey))})));
      for (int64_t i = 1; i <= 10; ++i) {
        ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
      }
      db->RecordTableDmlOnCommit(ctx, "h", 10);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    // Aborted insert bumps in-memory layout_gen before ANALYZE; reopen must
    // still match the analyzed generation with no ABA collision.
    {
      TransactionContext aborted = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(aborted, "h"));
      ASSERT_SUCCESS(
          tbl.Insert(aborted.txn_, Row({Value(int64_t{99})})).GetStatus());
      db->RecordTableDmlOnCommit(aborted, "h", 1);
      ASSERT_SUCCESS(aborted.Abort());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "h"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ctx, "h"));
      analyzed_gen = st.LayoutGeneration();
      ASSERT_NE(analyzed_gen, 0U);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    db->EmulateCrash();
  }

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "h"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "h"));
      EXPECT_EQ(tbl.LayoutGeneration(), analyzed_gen);
      EXPECT_EQ(st.LayoutGeneration(), analyzed_gen);
      EXPECT_TRUE(st.Column(0).IsNonDecreasing());
      EXPECT_EQ(db->TablePendingMutations("h"), 0U);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    // Commit DML with NO checkpoint, then crash.
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "h"));
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(int64_t{-5})})).GetStatus());
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(int64_t{-4})})).GetStatus());
      db->RecordTableDmlOnCommit(ctx, "h", 2);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    db->EmulateCrash();
  }

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "h"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "h"));
    EXPECT_EQ(st.LayoutGeneration(), analyzed_gen);
    EXPECT_GT(tbl.LayoutGeneration(), analyzed_gen);
    EXPECT_EQ(db->TablePendingMutations("h"), 2U);
    ASSERT_SUCCESS(ro.PreCommit());

    // Fuzzy checkpoint while another transaction is active must persist
    // committed_mutations without double-counting on WAL replay.
    TransactionContext active = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, active_tbl, db->GetTable(active, "h"));
    ASSERT_SUCCESS(
        active_tbl.Insert(active.txn_, Row({Value(int64_t{500})})).GetStatus());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    ASSERT_SUCCESS(active.Abort());
    db->EmulateCrash();
  }

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    EXPECT_EQ(db->TablePendingMutations("h"), 2U);
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "h"));
    EXPECT_GT(tbl.LayoutGeneration(), analyzed_gen);
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(DatabaseLayoutEpochPersistenceTest,
     TlcsAnalyzedTablePreservesMatchingGenerationAcrossReopenAndCrash) {
  const std::string prefix = "layout_epoch_tlcs_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  uint64_t analyzed_gen = 0;

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          db->CreateTable(
              ctx, Schema("c", {Column("id", ValueType::kInt64,
                                       Constraint(Constraint::kPrimaryKey)),
                                Column("v", ValueType::kInt64)})));
      for (int64_t i = 0; i < 64; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
      }
      db->RecordTableDmlOnCommit(ctx, "c", 64);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "c", /*write_checkpoint=*/true,
                                            /*refresh_statistics=*/true));
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "c"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ctx, "c"));
      analyzed_gen = tbl.LayoutGeneration();
      ASSERT_NE(analyzed_gen, 0U);
      ASSERT_EQ(st.LayoutGeneration(), analyzed_gen);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
  }

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "c"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "c"));
      ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
      EXPECT_EQ(tbl.LayoutGeneration(), analyzed_gen);
      EXPECT_EQ(st.LayoutGeneration(), analyzed_gen);
      EXPECT_EQ(tbl.GetBackingTlcsStore()->LayoutGeneration(), analyzed_gen);
      EXPECT_EQ(db->TablePendingMutations("c"), 0U);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "c"));
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(int64_t{1000}), Value(int64_t{1})}))
              .GetStatus());
      db->RecordTableDmlOnCommit(ctx, "c", 1);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    db->EmulateCrash();
  }

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "c"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "c"));
    EXPECT_GT(tbl.LayoutGeneration(), analyzed_gen);
    EXPECT_EQ(st.LayoutGeneration(), analyzed_gen);
    EXPECT_EQ(db->TablePendingMutations("c"), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(DatabaseLayoutEpochPersistenceTest,
     StaleSnapshotAnalyzeDoesNotStampPostCommitLayoutGeneration) {
  const std::string prefix = "layout_epoch_stale_snap_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db->CreateTable(
            ctx, Schema("s", {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey))})));
    ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(int64_t{10})})).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext old_ctx = db->BeginContext();
  {
    TransactionContext writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(writer, "s"));
    ASSERT_SUCCESS(
        tbl.Insert(writer.txn_, Row({Value(int64_t{1})})).GetStatus());
    ASSERT_SUCCESS(writer.PreCommit());
  }
  ASSIGN_OR_ASSERT_FAIL(Table, old_tbl, db->GetTable(old_ctx, "s"));
  TableStatistics st(old_tbl.GetSchema());
  ASSERT_SUCCESS(st.Update(old_ctx.txn_, old_tbl));

  EXPECT_EQ(st.LayoutGeneration(), 0U);
  EXPECT_FALSE(st.Column(0).IsNonDecreasing());
  ASSERT_SUCCESS(old_ctx.Abort());
}

TEST_F(DatabaseExtraTest,
       SharedStatsCacheInvalidatesOnlyUpdatedTableAndPreservesMvcc) {
  {
    TransactionContext setup = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, ta,
        db_->CreateTable(setup,
                         Schema("cache_a", {Column("k", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, tb,
        db_->CreateTable(setup,
                         Schema("cache_b", {Column("k", ValueType::kInt64)})));
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_SUCCESS(ta.Insert(setup.txn_, Row({Value(i)})).GetStatus());
      ASSERT_SUCCESS(tb.Insert(setup.txn_, Row({Value(i + 100)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(setup, "cache_a"));
    ASSERT_SUCCESS(db_->RefreshStatistics(setup, "cache_b"));
    ASSERT_SUCCESS(setup.PreCommit());
  }

  std::shared_ptr<const stats::HllSketch> a_hll_before;
  std::shared_ptr<const stats::HllSketch> b_hll_before;
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sa,
                          db_->GetStatistics(ro, "cache_a"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sb,
                          db_->GetStatistics(ro, "cache_b"));
    a_hll_before = sa.Column(0).HllPtr();
    b_hll_before = sb.Column(0).HllPtr();
    ASSERT_NE(a_hll_before, nullptr);
    ASSERT_NE(b_hll_before, nullptr);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  TransactionContext old_ro = db_->BeginReadOnlyContext();
  {
    TransactionContext writer = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db_->GetTable(writer, "cache_a"));
    for (int64_t i = 16; i < 32; ++i) {
      ASSERT_SUCCESS(ta.Insert(writer.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(writer, "cache_a"));
    // Uncommitted stats update is visible to writer without poisoning the
    // shared cache seen by concurrent readers.
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sa_writer,
                          db_->GetStatistics(writer, "cache_a"));
    EXPECT_EQ(sa_writer.Rows(), 32U);
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sa_during,
                          db_->GetStatistics(old_ro, "cache_a"));
    EXPECT_EQ(sa_during.Rows(), 16U);
    EXPECT_EQ(sa_during.Column(0).HllPtr().get(), a_hll_before.get());
    ASSERT_SUCCESS(writer.PreCommit());
  }

  // `statistics_` is an LsmIndex (read-committed, not snapshot-versioned), so
  // an older snapshot must bypass the shared cache for `cache_a` (neither
  // hitting nor populating it) while still hitting the untouched `cache_b`.
  std::shared_ptr<const stats::HllSketch> a_hll_old;
  {
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sa_old,
                          db_->GetStatistics(old_ro, "cache_a"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sb_old,
                          db_->GetStatistics(old_ro, "cache_b"));
    a_hll_old = sa_old.Column(0).HllPtr();
    EXPECT_EQ(sa_old.Rows(), 32U);
    EXPECT_NE(a_hll_old.get(), a_hll_before.get());
    EXPECT_EQ(sb_old.Column(0).HllPtr().get(), b_hll_before.get());
  }
  std::shared_ptr<const stats::HllSketch> a_hll_new;
  {
    TransactionContext fresh_ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sa_new,
                          db_->GetStatistics(fresh_ro, "cache_a"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sb_new,
                          db_->GetStatistics(fresh_ro, "cache_b"));
    a_hll_new = sa_new.Column(0).HllPtr();
    EXPECT_EQ(sa_new.Rows(), 32U);
    EXPECT_NE(a_hll_new.get(), a_hll_before.get());
    EXPECT_NE(a_hll_new.get(), a_hll_old.get());
    EXPECT_EQ(sb_new.Column(0).HllPtr().get(), b_hll_before.get());
    ASSERT_SUCCESS(fresh_ro.PreCommit());
  }
  {
    TransactionContext fresh_ro2 = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sa_hit,
                          db_->GetStatistics(fresh_ro2, "cache_a"));
    EXPECT_EQ(sa_hit.Column(0).HllPtr().get(), a_hll_new.get());
    ASSERT_SUCCESS(fresh_ro2.PreCommit());

    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sa_old2,
                          db_->GetStatistics(old_ro, "cache_a"));
    EXPECT_NE(sa_old2.Column(0).HllPtr().get(), a_hll_new.get());
    ASSERT_SUCCESS(old_ro.PreCommit());
  }
  // Meta-only flush (commit_ts=0) invalidates only `cache_a`, keeping `cache_b`
  // cached, and does not drop the MVCC commit-ts watermark.
  db_->RecordTableDmlCommitted("cache_a", 3);
  ASSERT_SUCCESS(
      db_->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  {
    TransactionContext post_ckpt = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sa_post,
                          db_->GetStatistics(post_ckpt, "cache_a"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, sb_post,
                          db_->GetStatistics(post_ckpt, "cache_b"));
    EXPECT_EQ(sa_post.ModificationCount(), 3U);
    EXPECT_NE(sa_post.Column(0).HllPtr().get(), a_hll_new.get());
    EXPECT_EQ(sb_post.Column(0).HllPtr().get(), b_hll_before.get());
    ASSERT_SUCCESS(post_ckpt.PreCommit());
  }
}

TEST(DatabaseLayoutEpochPersistenceTest,
     SameTxnCreateInsertAnalyzePreservesLayoutEpochAcrossCommitAndReopen) {
  const std::string prefix = "layout_epoch_same_txn_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  const auto pk_schema = [](std::string_view name) {
    return Schema(
        std::string(name),
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("v", ValueType::kInt64)});
  };
  uint64_t fresh_gen = 0;
  uint64_t post_ins_gen = 0;
  uint64_t upd_gen = 0;
  uint64_t replaced_gen = 0;
  uint64_t existing_gen = 0;

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    // 1. Fresh CREATE + INSERT + ANALYZE in one transaction keeps its analyzed
    //    LayoutGeneration across commit, crash recovery, and checkpoint reopen.
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl,
                            db->CreateTable(ctx, pk_schema("fresh")));
      for (int64_t i = 1; i <= 200; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 3)})).GetStatus());
      }
      db->RecordTableDmlOnCommit(ctx, "fresh", 200);
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "fresh"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ctx, "fresh"));
      fresh_gen = st.LayoutGeneration();
      ASSERT_NE(fresh_gen, 0U);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "fresh"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ro, "fresh"));
      EXPECT_EQ(tbl.LayoutGeneration(), fresh_gen);
      EXPECT_EQ(st.LayoutGeneration(), fresh_gen);
      EXPECT_TRUE(st.Column(0).IsNonDecreasing());
      EXPECT_EQ(db->TablePendingMutations("fresh"), 0U);
      ASSERT_SUCCESS(ro.PreCommit());
    }

    // 2. Post-ANALYZE INSERT in the same transaction must still invalidate.
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl,
                            db->CreateTable(ctx, pk_schema("post_ins")));
      for (int64_t i = 1; i <= 10; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
      }
      db->RecordTableDmlOnCommit(ctx, "post_ins", 10);
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "post_ins"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ctx, "post_ins"));
      post_ins_gen = st.LayoutGeneration();
      ASSERT_NE(post_ins_gen, 0U);
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(int64_t{0}), Value(int64_t{0})}))
              .GetStatus());
      db->RecordTableDmlOnCommit(ctx, "post_ins", 1);
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    // 3. In-place rewrite (DELETE) before ANALYZE in the same transaction stays
    //    conservative and keeps the commit-time bump.
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, pk_schema("upd")));
      RowPosition first_pos;
      for (int64_t i = 1; i <= 10; ++i) {
        ASSIGN_OR_ASSERT_FAIL(RowPosition, pos,
                              tbl.Insert(ctx.txn_, Row({Value(i), Value(i)})));
        if (i == 1) {
          first_pos = pos;
        }
      }
      ASSERT_SUCCESS(tbl.Delete(ctx.txn_, first_pos));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "upd"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ctx, "upd"));
      upd_gen = st.LayoutGeneration();
      ASSERT_NE(upd_gen, 0U);
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    // 4. DROP + CREATE under the same name in one transaction replaces an
    //    existing incarnation entry, so keep the commit-time bump.
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CreateTable(ctx, pk_schema("replaced")).GetStatus());
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->DropTable(ctx, "replaced"));
      ASSIGN_OR_ASSERT_FAIL(Table, tbl,
                            db->CreateTable(ctx, pk_schema("replaced")));
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
              .GetStatus());
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "replaced"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ctx, "replaced"));
      replaced_gen = st.LayoutGeneration();
      ASSERT_NE(replaced_gen, 0U);
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    // 5. Existing table INSERT + ANALYZE in one transaction bumps
    //    LayoutGeneration to G + 1 at commit (invalidating readers that
    //    observed G) and rewrites TLSTMET9 to G + 1 so the proof survives
    //    commit, crash recovery, and checkpoint reopen.
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CreateTable(ctx, pk_schema("existing")).GetStatus());
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    uint64_t existing_pre_gen = 0;
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "existing"));
      existing_pre_gen = tbl.LayoutGeneration();
      for (int64_t i = 1; i <= 5; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
      }
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "existing"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ctx, "existing"));
      existing_gen = st.LayoutGeneration();
      ASSERT_GT(existing_gen, existing_pre_gen);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "existing"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ro, "existing"));
      EXPECT_EQ(tbl.LayoutGeneration(), existing_gen + 1);
      EXPECT_EQ(st.LayoutGeneration(), existing_gen + 1);
      EXPECT_GT(tbl.LayoutGeneration(), existing_pre_gen);
      EXPECT_TRUE(st.Column(0).IsNonDecreasing());
      ASSERT_SUCCESS(ro.PreCommit());
    }

    db->EmulateCrash();
  }

  // Verify WAL-only crash recovery (no checkpoint).
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, fresh, db->GetTable(ro, "fresh"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, fresh_st,
                            db->GetStatistics(ro, "fresh"));
      EXPECT_EQ(fresh.LayoutGeneration(), fresh_gen);
      EXPECT_EQ(fresh_st.LayoutGeneration(), fresh_gen);
      EXPECT_TRUE(fresh_st.Column(0).IsNonDecreasing());
      EXPECT_EQ(db->TablePendingMutations("fresh"), 0U);

      ASSIGN_OR_ASSERT_FAIL(Table, existing, db->GetTable(ro, "existing"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, existing_st,
                            db->GetStatistics(ro, "existing"));
      EXPECT_EQ(existing.LayoutGeneration(), existing_gen + 1);
      EXPECT_EQ(existing_st.LayoutGeneration(), existing_gen + 1);
      EXPECT_TRUE(existing_st.Column(0).IsNonDecreasing());

      for (const auto& [name, st_gen] :
           std::vector<std::pair<const char*, uint64_t>>{
               {"post_ins", post_ins_gen},
               {"upd", upd_gen},
               {"replaced", replaced_gen},
           }) {
        SCOPED_TRACE(name);
        ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, name));
        ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, name));
        EXPECT_EQ(st.LayoutGeneration(), st_gen);
        EXPECT_GT(tbl.LayoutGeneration(), st_gen);
      }
      ASSERT_SUCCESS(ro.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  // Verify checkpoint reopen, then verify a subsequent INSERT revokes it.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, fresh, db->GetTable(ro, "fresh"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, fresh_st,
                            db->GetStatistics(ro, "fresh"));
      EXPECT_EQ(fresh.LayoutGeneration(), fresh_gen);
      EXPECT_EQ(fresh_st.LayoutGeneration(), fresh_gen);
      EXPECT_TRUE(fresh_st.Column(0).IsNonDecreasing());
      ASSIGN_OR_ASSERT_FAIL(Table, existing, db->GetTable(ro, "existing"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, existing_st,
                            db->GetStatistics(ro, "existing"));
      EXPECT_EQ(existing.LayoutGeneration(), existing_gen + 1);
      EXPECT_EQ(existing_st.LayoutGeneration(), existing_gen + 1);
      EXPECT_TRUE(existing_st.Column(0).IsNonDecreasing());
      ASSERT_SUCCESS(ro.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, fresh, db->GetTable(ctx, "fresh"));
      ASSERT_SUCCESS(
          fresh.Insert(ctx.txn_, Row({Value(int64_t{0}), Value(int64_t{0})}))
              .GetStatus());
      db->RecordTableDmlOnCommit(ctx, "fresh", 1);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    db->EmulateCrash();
  }
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, fresh, db->GetTable(ro, "fresh"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, fresh_st,
                          db->GetStatistics(ro, "fresh"));
    EXPECT_EQ(fresh_st.LayoutGeneration(), fresh_gen);
    EXPECT_GT(fresh.LayoutGeneration(), fresh_gen);
    EXPECT_EQ(db->TablePendingMutations("fresh"), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(DatabaseLayoutEpochPersistenceTest,
     SameTxnExistingTableAnalyzePreBumpEdgeCases) {
  const std::string prefix = "layout_epoch_prebump_" + RandomString(12);
  const UnwindGuard cleanup([&] { RemoveStandaloneDbFiles(prefix); });
  const auto pk_schema = [](std::string_view name) {
    return Schema(
        std::string(name),
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("v", ValueType::kInt64)});
  };
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  {
    TransactionContext setup = db->BeginContext();
    for (const char* name :
         {"post_no_delta", "concurrent", "double_analyze", "durable_reply",
          "rewritten", "rename_src", "guard_race"}) {
      ASSERT_SUCCESS(db->CreateTable(setup, pk_schema(name)).GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  uint64_t post_gen = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "post_no_delta"));
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "post_no_delta"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ctx, "post_no_delta"));
    post_gen = st.LayoutGeneration();
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{2}), Value(int64_t{2})}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  uint64_t conc_gen = 0;
  {
    TransactionContext t1 = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl1, db->GetTable(t1, "concurrent"));
    ASSERT_SUCCESS(
        tbl1.Insert(t1.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(db->RefreshStatistics(t1, "concurrent"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st1,
                          db->GetStatistics(t1, "concurrent"));
    conc_gen = st1.LayoutGeneration();
    {
      TransactionContext t2 = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl2, db->GetTable(t2, "concurrent"));
      ASSERT_SUCCESS(
          tbl2.Insert(t2.txn_, Row({Value(int64_t{0}), Value(int64_t{0})}))
              .GetStatus());
      ASSERT_SUCCESS(t2.PreCommit());
    }
    ASSERT_SUCCESS(t1.PreCommit());
  }

  uint64_t second_gen = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "double_analyze"));
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "double_analyze"));
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{2}), Value(int64_t{2})}))
            .GetStatus());
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "double_analyze"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ctx, "double_analyze"));
    second_gen = st.LayoutGeneration();
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  uint64_t durable_gen = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "durable_reply"));
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "durable_reply"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ctx, "durable_reply"));
    durable_gen = st.LayoutGeneration();
    ASSERT_SUCCESS(ctx.PrepareCommitForDurableReply().GetStatus());
  }

  uint64_t rewritten_gen = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "rewritten"));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, pos,
        tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})})));
    ASSERT_SUCCESS(tbl.Delete(ctx.txn_, pos));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "rewritten"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ctx, "rewritten"));
    rewritten_gen = st.LayoutGeneration();
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "rename_src"));
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "rename_src"));
    ASSERT_SUCCESS(db->RenameTable(ctx, "rename_src", "rename_dst"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  uint64_t guard_gen = 0;
  {
    TransactionContext t1 = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl1, db->GetTable(t1, "guard_race"));
    ASSERT_SUCCESS(
        tbl1.Insert(t1.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(db->RefreshStatistics(t1, "guard_race"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st1,
                          db->GetStatistics(t1, "guard_race"));
    guard_gen = st1.LayoutGeneration();
    uint64_t published = guard_gen;
    ASSERT_SUCCESS(db->RewriteSameTxnStatsLayoutGen(
        t1, "guard_race", tbl1.FirstPageId(), guard_gen, &published));
    ASSERT_EQ(published, guard_gen + 1);
    {
      TransactionContext t2 = db->BeginContext();
      ASSERT_SUCCESS(
          db->CreateTable(t2, pk_schema("unrelated_commit")).GetStatus());
      ASSERT_SUCCESS(t2.PreCommit());
    }
    ASSERT_SUCCESS(t1.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  {
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "post_no_delta"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ro, "post_no_delta"));
    EXPECT_EQ(st.LayoutGeneration(), post_gen);
    EXPECT_GT(tbl.LayoutGeneration(), post_gen);
  }
  {
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "concurrent"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ro, "concurrent"));
    EXPECT_EQ(st.LayoutGeneration(), conc_gen);
    EXPECT_GT(tbl.LayoutGeneration(), conc_gen);
  }
  {
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "double_analyze"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ro, "double_analyze"));
    EXPECT_EQ(tbl.LayoutGeneration(), second_gen + 1);
    EXPECT_EQ(st.LayoutGeneration(), second_gen + 1);
  }
  {
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "durable_reply"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ro, "durable_reply"));
    EXPECT_EQ(tbl.LayoutGeneration(), durable_gen + 1);
    EXPECT_EQ(st.LayoutGeneration(), durable_gen + 1);
  }
  {
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "rewritten"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ro, "rewritten"));
    EXPECT_EQ(st.LayoutGeneration(), rewritten_gen);
    EXPECT_GT(tbl.LayoutGeneration(), rewritten_gen);
  }
  {
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "rename_dst"));
    auto st_or = db->GetStatistics(ro, "rename_dst");
    if (st_or.HasValue()) {
      EXPECT_GT(tbl.LayoutGeneration(), st_or.Value().LayoutGeneration());
    } else {
      EXPECT_EQ(st_or.GetStatus(), Status::kNotExists);
    }
  }
  {
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "guard_race"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ro, "guard_race"));
    EXPECT_EQ(st.LayoutGeneration(), guard_gen + 1);
    EXPECT_EQ(tbl.LayoutGeneration(), guard_gen + 2);
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(DatabaseExtraTest, CompactTableEmitsParachuteAuxSectionForEnforcedFk) {
  const std::string parent_name = "para_p_" + RandomString();
  const std::string child_name = "para_c_" + RandomString();
  const Schema parent_sc(
      parent_name,
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("region", ValueType::kInt64)});
  const Schema child_sc(
      child_name,
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("p_id", ValueType::kInt64), Column("amt", ValueType::kInt64)});
  page_id_t parent_pid = 0;
  uint64_t parent_gen = 0;
  page_id_t child_pid = 0;
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, p, db_->CreateTable(ctx, parent_sc));
    ASSIGN_OR_ASSERT_FAIL(Table, c, db_->CreateTable(ctx, child_sc));
    parent_pid = p.FirstPageId();
    child_pid = c.FirstPageId();
    for (int64_t i = 0; i < 4; ++i) {
      ASSERT_SUCCESS(
          p.Insert(ctx.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
    }
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_SUCCESS(
          c.Insert(ctx.txn_, Row({Value(i), Value(i % 4), Value(i * 5)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db_->SetTableForeignKeys(
        ctx, child_name,
        {TableForeignKey{.name = "fk_p",
                         .child_columns = {"p_id"},
                         .parent_table = AsciiToLower(parent_name),
                         .parent_columns = {"id"},
                         .enforced = true}}));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, p, db_->GetTable(ctx, parent_name));
    parent_gen = p.LayoutGeneration();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, child_name));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const std::string tlcs_path =
      prefix_ + ".db.tlcs." + std::to_string(child_pid);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, file,
                        TlcsFile::Open(tlcs_path, child_sc));
  ASSERT_TRUE(file->HasAuxSection(TlcsFile::kAuxTagParachute));
  ASSIGN_OR_ASSERT_FAIL(std::optional<std::vector<uint8_t>>, payload,
                        file->ReadAuxSection(TlcsFile::kAuxTagParachute));
  ASSERT_TRUE(payload.has_value());
  ASSIGN_OR_ASSERT_FAIL(
      ParachuteIndex, idx,
      DecodeParachuteIndex(*payload, file->BlockCount(), file->TotalRows()));
  const ParachuteEntry* entry = idx.FindEntry(1, parent_pid, 0, 1);
  ASSERT_NE(entry, nullptr);
  EXPECT_EQ(entry->parent_layout_generation, parent_gen);
  EXPECT_EQ(entry->total_rows, 16U);
  EXPECT_TRUE(entry->has_row_codes);
  EXPECT_EQ(entry->row_codes.size(), 16U);
  EXPECT_EQ(entry->encoding, ParachuteEncoding::kExactU8);
}

TEST_F(DatabaseExtraTest, CompactTableSkipsInvalidOrRewrittenParachuteParents) {
  const std::string p_name = "para_rw_p_" + RandomString();
  const std::string c_unenf = "para_unenf_c_" + RandomString();
  const std::string c_self = "para_self_c_" + RandomString();
  const std::string c_rw = "para_rw_c_" + RandomString();
  const Schema p_sc(p_name, {Column("id", ValueType::kInt64,
                                    Constraint(Constraint::kPrimaryKey)),
                             Column("region", ValueType::kInt64)});
  const Schema c_sc_unenf(c_unenf, {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("p_id", ValueType::kInt64)});
  const Schema c_sc_self(c_self, {Column("id", ValueType::kInt64,
                                         Constraint(Constraint::kPrimaryKey)),
                                  Column("p_id", ValueType::kInt64)});
  const Schema c_sc_rw(c_rw, {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey)),
                              Column("p_id", ValueType::kInt64)});
  page_id_t pid_unenf = 0;
  page_id_t pid_self = 0;
  page_id_t pid_rw = 0;
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, p, db_->CreateTable(ctx, p_sc));
    ASSIGN_OR_ASSERT_FAIL(Table, cu, db_->CreateTable(ctx, c_sc_unenf));
    ASSIGN_OR_ASSERT_FAIL(Table, cs, db_->CreateTable(ctx, c_sc_self));
    ASSIGN_OR_ASSERT_FAIL(Table, cr, db_->CreateTable(ctx, c_sc_rw));
    pid_unenf = cu.FirstPageId();
    pid_self = cs.FirstPageId();
    pid_rw = cr.FirstPageId();
    ASSERT_SUCCESS(
        p.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
            .GetStatus());
    ASSERT_SUCCESS(
        cu.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(
        cs.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(
        cr.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(db_->SetTableForeignKeys(
        ctx, c_unenf,
        {TableForeignKey{.name = "fk_unenf",
                         .child_columns = {"p_id"},
                         .parent_table = AsciiToLower(p_name),
                         .parent_columns = {"id"},
                         .enforced = false}}));
    ASSERT_SUCCESS(db_->SetTableForeignKeys(
        ctx, c_self,
        {TableForeignKey{.name = "fk_self",
                         .child_columns = {"p_id"},
                         .parent_table = AsciiToLower(c_self),
                         .parent_columns = {"id"},
                         .enforced = true}}));
    ASSERT_SUCCESS(db_->SetTableForeignKeys(
        ctx, c_rw,
        {TableForeignKey{.name = "fk_rw",
                         .child_columns = {"p_id"},
                         .parent_table = AsciiToLower(p_name),
                         .parent_columns = {"id"},
                         .enforced = true}}));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, c_unenf));
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, c_self));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, p, db_->GetTable(ctx, p_name));
    Iterator it = p.BeginFullScan(ctx.txn_);
    ASSERT_TRUE(it.IsValid());
    ASSERT_SUCCESS(p.Update(ctx.txn_, it.Position(),
                            Row({Value(int64_t{1}), Value(int64_t{99})}))
                       .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, c_rw));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  for (const auto& [pid, sc] : std::vector<std::pair<page_id_t, Schema>>{
           {pid_unenf, c_sc_unenf}, {pid_self, c_sc_self}, {pid_rw, c_sc_rw}}) {
    const std::string path = prefix_ + ".db.tlcs." + std::to_string(pid);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, file,
                          TlcsFile::Open(path, sc));
    EXPECT_FALSE(file->HasAuxSection(TlcsFile::kAuxTagParachute)) << sc.Name();
  }
}

TEST_F(DatabaseExtraTest,
       CompactTableRefreshesStaleParachuteAndBuildsOnOfflineImport) {
  const std::string p_name = "para_ref_p_" + RandomString();
  const std::string c_name = "para_ref_c_" + RandomString();
  const Schema p_sc(p_name, {Column("id", ValueType::kInt64,
                                    Constraint(Constraint::kPrimaryKey)),
                             Column("region", ValueType::kInt64)});
  const Schema c_sc(c_name, {Column("id", ValueType::kInt64),
                             Column("p_id", ValueType::kInt64)});
  page_id_t parent_pid = 0;
  page_id_t child_pid = 0;
  uint64_t parent_gen_v1 = 0;
  uint64_t parent_gen_v2 = 0;
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, p, db_->CreateTable(ctx, p_sc));
    ASSIGN_OR_ASSERT_FAIL(Table, c, db_->CreateTable(ctx, c_sc));
    parent_pid = p.FirstPageId();
    child_pid = c.FirstPageId();
    for (int64_t i = 1; i <= 4; ++i) {
      ASSERT_TRUE(
          p.Insert(ctx.txn_, Row({Value(i), Value(i * 10)})).HasValue());
    }
    ASSERT_SUCCESS(db_->SetTableForeignKeys(
        ctx, c_name,
        std::vector<TableForeignKey>{{.name = "fk_p",
                                      .child_columns = {"p_id"},
                                      .parent_table = AsciiToLower(p_name),
                                      .parent_columns = {"id"},
                                      .enforced = true}}));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, p, db_->GetTable(ctx, p_name));
    parent_gen_v1 = p.LayoutGeneration();
    size_t idx = 0;
    ASSERT_SUCCESS(db_->ImportOfflineTable(ctx, c_name, [&](Row& out) {
      if (idx >= 4) {
        return StatusOr<bool>(false);
      }
      ++idx;
      out = Row(
          {Value(static_cast<int64_t>(idx)), Value(static_cast<int64_t>(idx))});
      return StatusOr<bool>(true);
    }));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::string tlcs_path =
      prefix_ + ".db.tlcs." + std::to_string(child_pid);
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, file,
                          TlcsFile::Open(tlcs_path, c_sc));
    ASSERT_TRUE(file->HasAuxSection(TlcsFile::kAuxTagParachute));
    ASSIGN_OR_ASSERT_FAIL(std::optional<std::vector<uint8_t>>, payload,
                          file->ReadAuxSection(TlcsFile::kAuxTagParachute));
    ASSERT_TRUE(payload.has_value());
    ASSIGN_OR_ASSERT_FAIL(
        ParachuteIndex, idx,
        DecodeParachuteIndex(*payload, file->BlockCount(), file->TotalRows()));
    const ParachuteEntry* entry = idx.FindEntry(1, parent_pid, 0, 1);
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(entry->parent_layout_generation, parent_gen_v1);
  }
  // Advance parent LayoutGeneration() without touching child.
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, p_name));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, p, db_->GetTable(ctx, p_name));
    parent_gen_v2 = p.LayoutGeneration();
    ASSERT_NE(parent_gen_v2, parent_gen_v1);
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, c_name));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, file,
                          TlcsFile::Open(tlcs_path, c_sc));
    ASSERT_TRUE(file->HasAuxSection(TlcsFile::kAuxTagParachute));
    ASSIGN_OR_ASSERT_FAIL(std::optional<std::vector<uint8_t>>, payload,
                          file->ReadAuxSection(TlcsFile::kAuxTagParachute));
    ASSERT_TRUE(payload.has_value());
    ASSIGN_OR_ASSERT_FAIL(
        ParachuteIndex, idx,
        DecodeParachuteIndex(*payload, file->BlockCount(), file->TotalRows()));
    const ParachuteEntry* entry = idx.FindEntry(1, parent_pid, 0, 1);
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(entry->parent_layout_generation, parent_gen_v2);
  }
}

TEST_F(DatabaseExtraTest, CompactTableAtParachuteEntryCapDoesNotRecompact) {
  const std::string suffix = RandomString();
  std::vector<std::string> parents;
  std::vector<Column> child_cols = {Column("id", ValueType::kInt64)};
  std::vector<TableForeignKey> fks;
  constexpr size_t kParentCount = 5;
  constexpr size_t kAttrsPerParent = 8;
  for (size_t p = 0; p < kParentCount; ++p) {
    const std::string p_name = "para_cap_p" + std::to_string(p) + "_" + suffix;
    const std::string fk_col = "p" + std::to_string(p) + "_id";
    parents.push_back(p_name);
    child_cols.push_back(Column(fk_col, ValueType::kInt64));
    fks.push_back({.name = "fk_" + std::to_string(p),
                   .child_columns = {fk_col},
                   .parent_table = AsciiToLower(p_name),
                   .parent_columns = {"id"},
                   .enforced = true});
  }
  const std::string c_name = "para_cap_c_" + suffix;
  const Schema c_sc(c_name, child_cols);
  page_id_t child_pid = 0;
  {
    TransactionContext ctx = db_->BeginContext();
    for (size_t p = 0; p < kParentCount; ++p) {
      std::vector<Column> p_cols = {
          Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey))};
      for (size_t a = 0; a < kAttrsPerParent; ++a) {
        p_cols.push_back(Column("a" + std::to_string(a), ValueType::kInt64));
      }
      ASSIGN_OR_ASSERT_FAIL(Table, ptbl,
                            db_->CreateTable(ctx, Schema(parents[p], p_cols)));
      std::vector<Value> p_vals = {Value(int64_t{1})};
      for (size_t a = 0; a < kAttrsPerParent; ++a) {
        p_vals.emplace_back(static_cast<int64_t>(a + 1));
      }
      ASSERT_TRUE(ptbl.Insert(ctx.txn_, Row(std::move(p_vals))).HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, ctbl, db_->CreateTable(ctx, c_sc));
    child_pid = ctbl.FirstPageId();
    ASSERT_SUCCESS(db_->SetTableForeignKeys(ctx, c_name, fks));
    std::vector<Value> c_vals = {Value(int64_t{1})};
    for (size_t p = 0; p < kParentCount; ++p) {
      c_vals.emplace_back(int64_t{1});
    }
    ASSERT_TRUE(ctbl.Insert(ctx.txn_, Row(std::move(c_vals))).HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  uint64_t child_gen_after_first = 0;
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, c_name));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ctbl, db_->GetTable(ctx, c_name));
    child_gen_after_first = ctbl.LayoutGeneration();
  }
  const std::string tlcs_path =
      prefix_ + ".db.tlcs." + std::to_string(child_pid);
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, file,
                          TlcsFile::Open(tlcs_path, c_sc));
    ASSERT_TRUE(file->HasAuxSection(TlcsFile::kAuxTagParachute));
    ASSIGN_OR_ASSERT_FAIL(std::optional<std::vector<uint8_t>>, payload,
                          file->ReadAuxSection(TlcsFile::kAuxTagParachute));
    ASSERT_TRUE(payload.has_value());
    ASSIGN_OR_ASSERT_FAIL(
        ParachuteIndex, idx,
        DecodeParachuteIndex(*payload, file->BlockCount(), file->TotalRows()));
    EXPECT_EQ(idx.entries.size(), kMaxParachuteEntries);
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, c_name));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ctbl, db_->GetTable(ctx, c_name));
    EXPECT_EQ(ctbl.LayoutGeneration(), child_gen_after_first);
  }
}

TEST_F(DatabaseExtraTest,
       ExpressionStatisticsTlesdef2PersistenceRenameAndDrop) {
  const Schema sc(
      "es_cat", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
                 Column("s", ValueType::kVarChar)});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_TRUE(db_->CreateTable(ctx, sc).HasValue());
    ExtendedStatDefinition def;
    def.stat_name = "st_expr_cat";
    def.table_canonical = "es_cat";
    def.expr_defs.push_back(ExpressionStatDef{
        .expr_sql = "LOWER(s)",
        .canonical_key = "F:lower(#2)",
        .ref_cols = {"s"},
    });
    ASSERT_SUCCESS(db_->CreateExtendedStatistics(ctx, def, false));
    // Duplicate expression stats rejected unless IF NOT EXISTS.
    EXPECT_EQ(db_->CreateExtendedStatistics(ctx, def, false).GetCode(),
              StatusCode::kAlreadyExists);
    EXPECT_SUCCESS(db_->CreateExtendedStatistics(ctx, def, true));
    // Mixed bare columns and expressions rejected.
    ExtendedStatDefinition mixed = def;
    mixed.stat_name = "st_mixed";
    mixed.col_names = {"a", "b"};
    EXPECT_EQ(db_->CreateExtendedStatistics(ctx, mixed, false).GetCode(),
              StatusCode::kInvalidArgument);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // RENAME COLUMN rewrites ref_cols and expr_sql cleanly.
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RenameColumn(ctx, "es_cat", "s", "s_renamed"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  // RENAME TABLE updates table_canonical cleanly.
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RenameTable(ctx, "es_cat", "es_cat2"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_SUCCESS(
      db_->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  db_.reset();

  // Reopen verifies TLESDEF2 durability across restart.
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(prefix_));
  db_ = std::move(reopened);
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::vector<ExtendedStatDefinition>, defs,
                          db_->ListExtendedStatisticsForTable(ro, "es_cat2"));
    ASSERT_EQ(defs.size(), 1U);
    EXPECT_EQ(defs[0].stat_name, "st_expr_cat");
    EXPECT_EQ(defs[0].table_canonical, "es_cat2");
    ASSERT_EQ(defs[0].expr_defs.size(), 1U);
    EXPECT_EQ(defs[0].expr_defs[0].expr_sql, "LOWER(s_renamed)");
    EXPECT_EQ(defs[0].expr_defs[0].canonical_key, "F:lower(#2)");
    EXPECT_EQ(defs[0].expr_defs[0].ref_cols,
              (std::vector<std::string>{"s_renamed"}));
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // DROP STATISTICS removes definition cleanly.
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        std::string, affected,
        db_->DropExtendedStatistics(ctx, "st_expr_cat", false));
    EXPECT_EQ(affected, "es_cat2");
    ASSIGN_OR_ASSERT_FAIL(std::vector<ExtendedStatDefinition>, defs,
                          db_->ListExtendedStatisticsForTable(ctx, "es_cat2"));
    EXPECT_TRUE(defs.empty());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(DatabaseExtraTest,
       AutoAnalyzeWithoutExprCompilerPreservesPersistedExprStats) {
  const Schema sc("es_no_comp", {Column("a", ValueType::kInt64),
                                 Column("b", ValueType::kInt64)});
  const Expression sum_expr = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ColumnValueExp("b"));
  const auto canon = TableStatistics::CanonicalizeExpressionKey(sc, sum_expr);
  ASSERT_TRUE(canon.has_value());

  db_->SetExprStatCompiler(
      [sum_expr](const Schema&, std::string_view) -> StatusOr<Expression> {
        return sum_expr;
      });
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 300; ++i) {
      const int64_t target = (i < 150) ? 100 : 200;
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(target - i)})).GetStatus());
    }
    ExtendedStatDefinition def;
    def.stat_name = "st_sum_nocomp";
    def.table_canonical = "es_no_comp";
    def.expr_defs.push_back(ExpressionStatDef{
        .expr_sql = "a + b",
        .canonical_key = *canon,
        .ref_cols = {"a", "b"},
        .compiled_expr = sum_expr,
    });
    ASSERT_SUCCESS(db_->CreateExtendedStatistics(ctx, def, false));
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "es_no_comp"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  ASSERT_SUCCESS(
      db_->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  db_.reset();

  // Reopen without registering an expression compiler (non-SQL context).
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(prefix_));
  db_ = std::move(reopened);
  ASSERT_FALSE(db_->HasExprStatCompiler());

  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "es_no_comp"));
    for (int64_t i = 300; i < 600; ++i) {
      const int64_t target = (i < 450) ? 100 : 200;
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(target - i)})).GetStatus());
    }
    db_->RecordTableDmlOnCommit(ctx, "es_no_comp", 300);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_TRUE(db_->TableNeedsAutoAnalyze("es_no_comp"));

  ASSERT_SUCCESS(db_->RunAutoAnalyzeTable("es_no_comp"));

  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db_->GetStatistics(ro, "es_no_comp"));
    EXPECT_EQ(st.Rows(), 600U);
    ASSERT_NE(st.FindExpressionStats(sc, sum_expr), nullptr);
    EXPECT_NEAR(
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(sum_expr, BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{100})))),
        0.5, 0.05);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Explicit non-SQL RefreshStatistics must also keep persisted expression
  // stats when no compiler is registered.
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "es_no_comp"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db_->GetStatistics(ctx, "es_no_comp"));
    ASSERT_NE(st.FindExpressionStats(sc, sum_expr), nullptr);
    EXPECT_NEAR(
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(sum_expr, BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{200})))),
        0.5, 0.05);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(DatabaseExtraTest,
       ThreadStatsCacheRefreshesPendingMutationsAfterWarmHit) {
  const Schema sc_a("warm_a", {Column("a", ValueType::kInt64)});
  const Schema sc_b("warm_b", {Column("b", ValueType::kInt64)});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db_->CreateTable(ctx, sc_a));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db_->CreateTable(ctx, sc_b));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(ta.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
      ASSERT_SUCCESS(tb.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "warm_a"));
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "warm_b"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Warm the thread-local ThreadStatsCache for both tables.
  std::shared_ptr<TableStatistics> before_b;
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sa,
                          ro.GetStats("warm_a"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sb,
                          ro.GetStats("warm_b"));
    EXPECT_EQ(sa->ModificationCount(), 0U);
    EXPECT_EQ(sb->ModificationCount(), 0U);
    before_b = sb;
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Commit DML on warm_a without bumping SchemaEpoch or StatsPublishEpoch.
  {
    TransactionContext dml = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db_->GetTable(dml, "warm_a"));
    ASSERT_SUCCESS(
        ta.Insert(dml.txn_, Row({Value(int64_t{9999})})).GetStatus());
    db_->RecordTableDmlOnCommit(dml, "warm_a", 10000);
    ASSERT_SUCCESS(dml.PreCommit());
  }

  // On the same warm thread, warm_a must reflect the live committed mutation
  // count while unrelated warm_b stays cached without copy/eviction.
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sa,
                          ro.GetStats("warm_a"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sb,
                          ro.GetStats("warm_b"));
    EXPECT_EQ(sa->ModificationCount(), 10000U);
    EXPECT_EQ(sb->ModificationCount(), 0U);
    EXPECT_EQ(sb.get(), before_b.get());
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST_F(DatabaseExtraTest,
       SharedCeFeedbackPersistsAcrossReopenAndInvalidatesOnDmlAnalyzeDdl) {
  const std::string path = "cefb_persist_" + RandomString(12);
  page_id_t first_pid = 0;
  uint64_t layout_epoch = 1;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ctx = db->BeginContext();
      const Schema sc("ce_t", {Column("id", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, t, db->CreateTable(ctx, sc));
      ASSERT_SUCCESS(t.Insert(ctx.txn_, Row({Value(int64_t{1})})).GetStatus());
      first_pid = t.FirstPageId();
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, t, db->GetTable(ro, "ce_t"));
      layout_epoch = t.LayoutGeneration();
      ASSERT_SUCCESS(ro.PreCommit());
    }

    Database::SharedCeFeedbackSnapshot snap;
    snap.has_schema_epoch = true;
    snap.schema_epoch = db->SchemaEpoch();
    snap.table_metas.push_back(Database::SharedCeFeedbackTableMeta{
        .table = "ce_t",
        .first_pid = first_pid,
        .layout_epoch = layout_epoch,
        .stats_epoch = db->TableStatsEpoch("ce_t")});
    snap.exact_entries.push_back(
        Database::SharedCeFeedbackExactEntry{.plan_signature = 0x12345ULL,
                                             .layout_generation = 0x99ULL,
                                             .observed_rows = 42.0,
                                             .estimated_rows = 5.0,
                                             .sample_count = 2,
                                             .tables = {"ce_t"}});
    snap.template_entries.push_back(
        Database::SharedCeFeedbackTemplateEntry{.plan_signature = 0x67890ULL,
                                                .layout_generation = 0x99ULL,
                                                .log_ratio_ema = 1.5,
                                                .sample_count = 3,
                                                .tables = {"ce_t"}});
    db->MergeSharedCeFeedback(snap);
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  // Reopen loads persisted CE feedback.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    const auto loaded = db->ExportSharedCeFeedback();
    ASSERT_EQ(loaded.exact_entries.size(), 1U);
    ASSERT_EQ(loaded.template_entries.size(), 1U);
    EXPECT_DOUBLE_EQ(loaded.exact_entries[0].observed_rows, 42.0);
    EXPECT_DOUBLE_EQ(loaded.template_entries[0].log_ratio_ema, 1.5);

    // Small DML drops exact absolute-count feedback promptly while preserving
    // template selectivity-ratio feedback until cumulative delta reaches the
    // drift threshold (max(64, analyzed_rows / 10) = 64 when unanalyzed).
    db->RecordTableDmlCommitted("ce_t", 1);
    const auto after_small_dml = db->ExportSharedCeFeedback();
    EXPECT_TRUE(after_small_dml.exact_entries.empty());
    EXPECT_EQ(after_small_dml.template_entries.size(), 1U);

    db->RecordTableDmlCommitted("ce_t", 62);
    EXPECT_EQ(db->ExportSharedCeFeedback().template_entries.size(), 1U);

    db->RecordTableDmlCommitted("ce_t", 1);
    const auto after_drift_dml = db->ExportSharedCeFeedback();
    EXPECT_TRUE(after_drift_dml.exact_entries.empty());
    EXPECT_TRUE(after_drift_dml.template_entries.empty());

    // Re-seed then verify DDL BumpSchemaEpoch clears feedback.
    Database::SharedCeFeedbackSnapshot snap2;
    snap2.has_schema_epoch = true;
    snap2.schema_epoch = db->SchemaEpoch();
    snap2.table_metas.push_back(Database::SharedCeFeedbackTableMeta{
        .table = "ce_t",
        .first_pid = first_pid,
        .layout_epoch = layout_epoch,
        .stats_epoch = db->TableStatsEpoch("ce_t"),
        .drift_epoch = db->TableCeFeedbackDriftEpoch("ce_t")});
    snap2.exact_entries.push_back(
        Database::SharedCeFeedbackExactEntry{.plan_signature = 0x54321ULL,
                                             .layout_generation = 0x99ULL,
                                             .observed_rows = 10.0,
                                             .estimated_rows = 2.0,
                                             .sample_count = 1,
                                             .tables = {"ce_t"}});
    db->MergeSharedCeFeedback(snap2);
    ASSERT_EQ(db->ExportSharedCeFeedback().exact_entries.size(), 1U);
    db->BumpSchemaEpoch();
    EXPECT_TRUE(db->ExportSharedCeFeedback().exact_entries.empty());
    db->DeleteAll();
  }
}

TEST_F(DatabaseExtraTest,
       SharedCeFeedbackTemplateSurvivesSmallDmlAndEvictsOnDriftOrDelete) {
  const std::string path = "cefb_dml_drift_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  page_id_t pid_big = 0;
  page_id_t pid_small = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, big,
        db->CreateTable(ctx,
                        Schema("big_t", {Column("id", ValueType::kInt64)})));
    for (int64_t i = 0; i < 1000; ++i) {
      ASSERT_SUCCESS(big.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    pid_big = big.FirstPageId();
    ASSIGN_OR_ASSERT_FAIL(
        Table, small,
        db->CreateTable(ctx,
                        Schema("small_t", {Column("id", ValueType::kInt64)})));
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(small.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    pid_small = small.FirstPageId();
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "big_t"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "small_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_EQ(db->TableAnalyzedRows("big_t"), 1000U);
  ASSERT_EQ(db->TableAnalyzedRows("small_t"), 10U);

  auto seed = [&](const std::string& tbl, page_id_t pid, uint64_t sig) {
    Database::SharedCeFeedbackSnapshot snap;
    snap.has_schema_epoch = true;
    snap.schema_epoch = db->SchemaEpoch();
    snap.table_metas.push_back(Database::SharedCeFeedbackTableMeta{
        .table = tbl,
        .first_pid = pid,
        .layout_epoch = db->TableLayoutEpoch(pid),
        .stats_epoch = db->TableStatsEpoch(tbl),
        .analyzed_at_ms = db->TablePersistedAnalyzedAtMs(tbl),
        .drift_epoch = db->TableCeFeedbackDriftEpoch(tbl)});
    snap.exact_entries.push_back(Database::SharedCeFeedbackExactEntry{
        .plan_signature = sig,
        .layout_generation = db->TableLayoutEpoch(pid),
        .observed_rows = 50.0,
        .estimated_rows = 5.0,
        .sample_count = 1,
        .tables = {tbl}});
    snap.template_entries.push_back(
        Database::SharedCeFeedbackTemplateEntry{.plan_signature = sig + 1,
                                                .layout_generation = 0,
                                                .log_ratio_ema = 2.0,
                                                .sample_count = 2,
                                                .tables = {tbl}});
    db->MergeSharedCeFeedback(snap);
  };

  seed("big_t", pid_big, 0x100ULL);
  const uint64_t drift_before = db->TableCeFeedbackDriftEpoch("big_t");

  // Threshold for 1000 analyzed rows is max(64, 1000/10) = 100.
  db->RecordTableDmlCommitted("big_t", 1);
  EXPECT_TRUE(db->ExportSharedCeFeedback().exact_entries.empty());
  EXPECT_EQ(db->ExportSharedCeFeedback().template_entries.size(), 1U);
  EXPECT_EQ(db->TableCeFeedbackDriftEpoch("big_t"), drift_before);

  db->RecordTableDmlCommitted("big_t", 98);
  EXPECT_EQ(db->ExportSharedCeFeedback().template_entries.size(), 1U);
  EXPECT_EQ(db->TableCeFeedbackDriftEpoch("big_t"), drift_before);

  db->RecordTableDmlCommitted("big_t", 1);
  EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());
  EXPECT_GT(db->TableCeFeedbackDriftEpoch("big_t"), drift_before);

  // Full delete on a small analyzed table (10 < 64) still evicts template.
  seed("small_t", pid_small, 0x200ULL);
  db->RecordTableDmlCommitted("small_t", 9, /*is_delete=*/true);
  EXPECT_EQ(db->ExportSharedCeFeedback().template_entries.size(), 1U);
  db->RecordTableDmlCommitted("small_t", 1, /*is_delete=*/true);
  EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());

  // exact_only=false invalidates templates immediately; exact_only=true keeps.
  seed("big_t", pid_big, 0x300ULL);
  db->InvalidateSharedCeFeedbackTable("big_t", /*exact_only=*/true);
  EXPECT_TRUE(db->ExportSharedCeFeedback().exact_entries.empty());
  EXPECT_EQ(db->ExportSharedCeFeedback().template_entries.size(), 1U);
  db->InvalidateSharedCeFeedbackTable("big_t", /*exact_only=*/false);
  EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());

  db->DeleteAll();
}

TEST_F(DatabaseExtraTest, SharedCeFeedbackCorruptSidecarRecoveredOnOpen) {
  const std::string path = "cefb_corrupt_" + RandomString(12);
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  const std::string cefb_path = path + ".db.cefb";
  auto write_bytes = [&](std::string_view bytes) {
    std::FILE* fp = std::fopen(cefb_path.c_str(), "wb");
    ASSERT_NE(fp, nullptr);
    if (!bytes.empty()) {
      ASSERT_EQ(std::fwrite(bytes.data(), 1, bytes.size(), fp), bytes.size());
    }
    ASSERT_EQ(std::fclose(fp), 0);
  };
  std::string old_version_payload;
  {
    old_version_payload.append("TLCEFB01", 8);
    Encoder enc(old_version_payload);
    enc << uint32_t{0} << uint32_t{0} << uint32_t{0} << uint32_t{0};
    const uint32_t crc =
        Crc32C(old_version_payload.data(), old_version_payload.size());
    enc << crc;
    ASSERT_SUCCESS(enc.GetStatus());
  }
  std::string bad_crc_payload;
  {
    bad_crc_payload.append("TLCEFB01", 8);
    Encoder enc(bad_crc_payload);
    enc << uint32_t{2} << uint32_t{0} << uint32_t{0} << uint32_t{0}
        << uint32_t{0xDEADBEEFU};
    ASSERT_SUCCESS(enc.GetStatus());
  }
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"zero_byte", ""},
      {"truncated", "TLCEFB01\x01\x00"},
      {"bad_magic", "TLCEFB99corrupt_payload_bytes"},
      {"bad_crc", bad_crc_payload},
      {"old_version", old_version_payload},
  };
  for (const auto& [label, payload] : cases) {
    SCOPED_TRACE(label);
    write_bytes(payload);
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(path));
    EXPECT_TRUE(reopened->ExportSharedCeFeedback().exact_entries.empty());
    EXPECT_TRUE(reopened->ExportSharedCeFeedback().template_entries.empty());
    EXPECT_FALSE(std::filesystem::exists(cefb_path));

    write_bytes(payload);
    EXPECT_EQ(reopened->LoadSharedCeFeedback().GetCode(), StatusCode::kCorrupt);
    std::filesystem::remove(cefb_path);
  }
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, clean,
                        Database::Create(path));
  clean->DeleteAll();
}

TEST_F(DatabaseExtraTest, SharedCeFeedbackRetainsMixedCaseTablesAcrossReopen) {
  const std::string path = "cefb_mixed_case_" + RandomString(12);
  page_id_t pid1 = 0;
  page_id_t pid2 = 0;
  uint64_t epoch1 = 1;
  uint64_t epoch2 = 1;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ctx = db->BeginContext();
      const Schema s1("Orders1", {Column("id", ValueType::kInt64)});
      const Schema s2("Orders2", {Column("id", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, t1, db->CreateTable(ctx, s1));
      ASSIGN_OR_ASSERT_FAIL(Table, t2, db->CreateTable(ctx, s2));
      ASSERT_SUCCESS(t1.Insert(ctx.txn_, Row({Value(int64_t{1})})).GetStatus());
      ASSERT_SUCCESS(t2.Insert(ctx.txn_, Row({Value(int64_t{2})})).GetStatus());
      pid1 = t1.FirstPageId();
      pid2 = t2.FirstPageId();
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, t1, db->GetTable(ro, "Orders1"));
      ASSIGN_OR_ASSERT_FAIL(Table, t2, db->GetTable(ro, "Orders2"));
      epoch1 = t1.LayoutGeneration();
      epoch2 = t2.LayoutGeneration();
      ASSERT_SUCCESS(ro.PreCommit());
    }

    Database::SharedCeFeedbackSnapshot snap;
    snap.has_schema_epoch = true;
    snap.schema_epoch = db->SchemaEpoch();
    snap.table_metas.push_back(Database::SharedCeFeedbackTableMeta{
        .table = "Orders1",
        .first_pid = pid1,
        .layout_epoch = epoch1,
        .stats_epoch = db->TableStatsEpoch("Orders1")});
    snap.table_metas.push_back(Database::SharedCeFeedbackTableMeta{
        .table = "Orders2",
        .first_pid = pid2,
        .layout_epoch = epoch2,
        .stats_epoch = db->TableStatsEpoch("Orders2")});
    snap.exact_entries.push_back(
        Database::SharedCeFeedbackExactEntry{.plan_signature = 0xABCDEULL,
                                             .layout_generation = 0x11ULL,
                                             .observed_rows = 1994.0,
                                             .estimated_rows = 198.0,
                                             .sample_count = 2,
                                             .tables = {"Orders1", "Orders2"}});
    db->MergeSharedCeFeedback(snap);
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path));
  const auto loaded = reopened->ExportSharedCeFeedback();
  ASSERT_EQ(loaded.exact_entries.size(), 1U);
  EXPECT_DOUBLE_EQ(loaded.exact_entries[0].observed_rows, 1994.0);
  reopened->DeleteAll();
}

TEST_F(DatabaseExtraTest,
       SharedCeFeedbackSurvivesRolledBackDmlAndDropsAfterAnalyzeCrash) {
  const std::string path = "cefb_epoch_unify_" + RandomString(12);
  page_id_t pid = 0;
  uint64_t committed_epoch = 1;
  int64_t analyzed_ms = 0;
  std::string saved_cefb_bytes;
  const std::string cefb_path = path + ".db.cefb";
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ctx = db->BeginContext();
      const Schema sc("ep_t", {Column("id", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, t, db->CreateTable(ctx, sc));
      ASSERT_SUCCESS(t.Insert(ctx.txn_, Row({Value(int64_t{1})})).GetStatus());
      pid = t.FirstPageId();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "ep_t"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    committed_epoch = db->TableLayoutEpoch(pid);
    analyzed_ms = db->TablePersistedAnalyzedAtMs("ep_t");

    // Rolled-back DML advances in-memory LayoutGeneration, not committed epoch.
    {
      TransactionContext rb = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, t, db->GetTable(rb, "ep_t"));
      const uint64_t gen_before = t.LayoutGeneration();
      ASSERT_SUCCESS(t.Insert(rb.txn_, Row({Value(int64_t{2})})).GetStatus());
      ASSERT_SUCCESS(rb.txn_.Abort());
      EXPECT_GT(t.LayoutGeneration(), gen_before);
    }
    EXPECT_EQ(db->TableLayoutEpoch(pid), committed_epoch);

    Database::SharedCeFeedbackSnapshot snap;
    snap.has_schema_epoch = true;
    snap.schema_epoch = db->SchemaEpoch();
    snap.table_metas.push_back(Database::SharedCeFeedbackTableMeta{
        .table = "ep_t",
        .first_pid = pid,
        .layout_epoch = committed_epoch,
        .stats_epoch = db->TableStatsEpoch("ep_t"),
        .analyzed_at_ms = analyzed_ms});
    snap.template_entries.push_back(
        Database::SharedCeFeedbackTemplateEntry{.plan_signature = 0x7777ULL,
                                                .layout_generation = 0x22ULL,
                                                .log_ratio_ema = 2.0,
                                                .sample_count = 3,
                                                .tables = {"ep_t"}});
    db->MergeSharedCeFeedback(snap);
    EXPECT_EQ(db->ExportSharedCeFeedback().template_entries.size(), 1U);
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());

    // Capture pre-ANALYZE .cefb bytes to simulate a crash before sidecar flush.
    std::ifstream ifs(cefb_path, std::ios::binary);
    ASSERT_TRUE(ifs.good());
    saved_cefb_bytes.assign((std::istreambuf_iterator<char>(ifs)),
                            std::istreambuf_iterator<char>());
    ASSERT_FALSE(saved_cefb_bytes.empty());

    // Run ANALYZE, then restore old .cefb to simulate crash right after commit.
    {
      TransactionContext an = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(an, "ep_t"));
      ASSERT_SUCCESS(an.PreCommit());
    }
    EXPECT_NE(db->TablePersistedAnalyzedAtMs("ep_t"), analyzed_ms);
    EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());
  }

  // Simulate crash: stale pre-ANALYZE .cefb survived on disk.
  {
    std::FILE* fp = std::fopen(cefb_path.c_str(), "wb");
    ASSERT_NE(fp, nullptr);
    ASSERT_EQ(
        std::fwrite(saved_cefb_bytes.data(), 1, saved_cefb_bytes.size(), fp),
        saved_cefb_bytes.size());
    ASSERT_EQ(std::fclose(fp), 0);
  }
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path));
  EXPECT_TRUE(reopened->ExportSharedCeFeedback().template_entries.empty());
  reopened->DeleteAll();
}

TEST_F(DatabaseExtraTest, CeFeedbackUniqueTempFilesCleanedByAllDatabasePaths) {
  auto touch = [](const std::string& p, std::string_view data = "tmp") {
    std::ofstream out(p, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(out.good()) << p;
    out.write(data.data(), static_cast<std::streamsize>(data.size()));
    ASSERT_TRUE(out.good()) << p;
  };
  const std::filesystem::path dir =
      std::filesystem::temp_directory_path() /
      ("tinylamb_cefb_cleanup_w9_" + RandomString(12));
  ASSERT_TRUE(std::filesystem::create_directories(dir));
  const ScopeExit cleanup_dir([&] {
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  });

  // 1. Database::Create corrupt recovery removes unique
  // .db.cefb.tmp.<pid>.<seq>.
  {
    const std::string base = (dir / "corrupt_rec").string();
    {
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                            Database::Create(base));
      ASSERT_SUCCESS(
          db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    }
    const std::string cefb = base + ".db.cefb";
    const std::string legacy_tmp = cefb + ".tmp";
    const std::string uniq_tmp = cefb + ".tmp.12345.0";
    const std::string other_tmp = (dir / "other.db.cefb.tmp.12345.0").string();
    touch(cefb, "TLCEFB99bad");
    touch(legacy_tmp);
    touch(uniq_tmp);
    touch(other_tmp);

    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(base));

    EXPECT_FALSE(std::filesystem::exists(cefb));
    EXPECT_FALSE(std::filesystem::exists(legacy_tmp));
    EXPECT_FALSE(std::filesystem::exists(uniq_tmp));
    EXPECT_TRUE(std::filesystem::exists(other_tmp));
    std::filesystem::remove(other_tmp);
    EXPECT_SUCCESS(reopened->TryDeleteAll());
  }

  // 2. Database::TryDeleteAll removes both .db.cefb.tmp.* and .cefb.tmp.*.
  {
    const std::string base = (dir / "try_del").string();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(base));
    const std::string db_tmp = base + ".db.cefb.tmp.999.1";
    const std::string bare_tmp = base + ".cefb.tmp.999.2";
    const std::string bare_cefb = base + ".cefb";
    touch(db_tmp);
    touch(bare_tmp);
    touch(bare_cefb);

    EXPECT_SUCCESS(db->TryDeleteAll());

    EXPECT_FALSE(std::filesystem::exists(db_tmp));
    EXPECT_FALSE(std::filesystem::exists(bare_tmp));
    EXPECT_FALSE(std::filesystem::exists(bare_cefb));
  }

  // 3. RemoveCompanionStorageFiles & RemoveCreatedDatabaseFiles cover both
  // forms.
  {
    const std::string base = (dir / "reg_del").string();
    const std::string db_tmp = base + ".db.cefb.tmp.42.7";
    const std::string bare_tmp = base + ".cefb.tmp.42.8";
    const std::string db_cefb = base + ".db.cefb";
    touch(db_tmp);
    touch(bare_tmp);
    touch(db_cefb);
    database_files::RegisterCreated(base);

    Database::RemoveCreatedDatabaseFiles(
        std::unordered_set<std::string>{prefix_});

    EXPECT_FALSE(std::filesystem::exists(db_tmp));
    EXPECT_FALSE(std::filesystem::exists(bare_tmp));
    EXPECT_FALSE(std::filesystem::exists(db_cefb));

    const std::string comp_tmp = base + ".db.cefb.tmp.77.0";
    touch(comp_tmp);
    EXPECT_TRUE(database_files::RemoveCompanionStorageFiles(base + ".db"));
    EXPECT_FALSE(std::filesystem::exists(comp_tmp));
  }

  // 4. PersistSharedCeFeedback empty-sidecar removal cleans stale
  // .tmp.<pid>.<seq>.
  {
    const std::string base = (dir / "empty_persist").string();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(base));
    page_id_t pid = 0;
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(
          Table, t,
          db->CreateTable(ctx,
                          Schema("ep_t", {Column("id", ValueType::kInt64)})));
      pid = t.FirstPageId();
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    Database::SharedCeFeedbackSnapshot snap;
    snap.has_schema_epoch = true;
    snap.schema_epoch = db->SchemaEpoch();
    snap.table_metas.push_back(Database::SharedCeFeedbackTableMeta{
        .table = "ep_t",
        .first_pid = pid,
        .layout_epoch = db->TableLayoutEpoch(pid),
        .stats_epoch = db->TableStatsEpoch("ep_t"),
        .analyzed_at_ms = db->TablePersistedAnalyzedAtMs("ep_t")});
    snap.template_entries.push_back(
        Database::SharedCeFeedbackTemplateEntry{.plan_signature = 1,
                                                .layout_generation = 1,
                                                .log_ratio_ema = 1.0,
                                                .sample_count = 1,
                                                .tables = {"ep_t"}});
    db->MergeSharedCeFeedback(snap);
    ASSERT_EQ(db->ExportSharedCeFeedback().template_entries.size(), 1U);
    db->ClearSharedCeFeedback();
    const std::string uniq_tmp = base + ".db.cefb.tmp.555.3";
    touch(uniq_tmp);

    EXPECT_SUCCESS(db->PersistSharedCeFeedback());

    EXPECT_FALSE(std::filesystem::exists(uniq_tmp));
    EXPECT_SUCCESS(db->TryDeleteAll());
  }
}

TEST_F(DatabaseExtraTest,
       TablePendingMutationCountsAtomicUnderConcurrentAnalyze) {
  db_->SetAutoAnalyzeEnabled(false);
  const Schema sc("toctou_del", {Column("id", ValueType::kInt64,
                                        Constraint(Constraint::kPrimaryKey)),
                                 Column("v", ValueType::kInt64)});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "toctou_del"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  std::atomic<bool> stop{false};
  std::atomic<uint64_t> torn_counts{0};
  std::atomic<uint64_t> torn_stats{0};
  std::atomic<uint64_t> torn_ctx_stats{0};
  std::atomic<uint64_t> reads{0};

  auto reader = [&] {
    while (!stop.load(std::memory_order_acquire) ||
           reads.load(std::memory_order_relaxed) < 2000) {
      const CatalogReader::PendingMutationCounts c =
          db_->TablePendingMutationCounts("toctou_del");
      if (c.committed_mutations != c.committed_deleted_mutations) {
        torn_counts.fetch_add(1, std::memory_order_relaxed);
      }
      TransactionContext ro = db_->BeginReadOnlyContext();
      if (auto st = db_->GetStatistics(ro, "toctou_del"); st.HasValue()) {
        if (st.Value().OorModificationCount() != 0U) {
          torn_stats.fetch_add(1, std::memory_order_relaxed);
        }
      }
      if (auto cst = ro.GetStats("toctou_del");
          cst.HasValue() && cst.Value() != nullptr) {
        if (cst.Value()->OorModificationCount() != 0U) {
          torn_ctx_stats.fetch_add(1, std::memory_order_relaxed);
        }
      }
      std::ignore = ro.PreCommit();
      reads.fetch_add(1, std::memory_order_relaxed);
    }
  };

  std::thread t1(reader);
  std::thread t2(reader);
  const ScopeExit join_readers([&] {
    stop.store(true, std::memory_order_release);
    if (t1.joinable()) t1.join();
    if (t2.joinable()) t2.join();
  });
  for (int iter = 0; iter < 80; ++iter) {
    db_->RecordTableDmlCommitted("toctou_del", 500, /*is_delete=*/true);
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(ctx, "toctou_del"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  stop.store(true, std::memory_order_release);
  t1.join();
  t2.join();

  EXPECT_EQ(torn_counts.load(), 0U);
  EXPECT_EQ(torn_stats.load(), 0U);
  EXPECT_EQ(torn_ctx_stats.load(), 0U);
  EXPECT_GE(reads.load(), 2000U);
}

TEST_F(DatabaseExtraTest,
       SharedCeFeedbackDriftEpochBumpsWithoutSharedTemplate) {
  const std::string path = "cefb_drift_nolru_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  db->SetAutoAnalyzeEnabled(false);
  page_id_t pid_big = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, big,
        db->CreateTable(ctx,
                        Schema("big_t", {Column("id", ValueType::kInt64)})));
    for (int64_t i = 0; i < 1000; ++i) {
      ASSERT_SUCCESS(big.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    pid_big = big.FirstPageId();
    ASSIGN_OR_ASSERT_FAIL(
        Table, small,
        db->CreateTable(ctx,
                        Schema("small_t", {Column("id", ValueType::kInt64)})));
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(small.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "big_t"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "small_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->ClearSharedCeFeedback();
  ASSERT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());

  const uint64_t big_d0 = db->TableCeFeedbackDriftEpoch("big_t");
  for (int i = 0; i < 99; ++i) {
    db->RecordTableDmlCommitted("big_t", 1);
  }
  EXPECT_EQ(db->TableCeFeedbackDriftEpoch("big_t"), big_d0);

  db->RecordTableDmlCommitted("big_t", 1);
  const uint64_t big_d1 = db->TableCeFeedbackDriftEpoch("big_t");
  EXPECT_EQ(big_d1, big_d0 + 1);

  for (int i = 0; i < 99; ++i) {
    db->RecordTableDmlCommitted("big_t", 1);
  }
  EXPECT_EQ(db->TableCeFeedbackDriftEpoch("big_t"), big_d1);
  db->RecordTableDmlCommitted("big_t", 1);
  const uint64_t big_d2 = db->TableCeFeedbackDriftEpoch("big_t");
  EXPECT_EQ(big_d2, big_d1 + 1);

  const uint64_t small_d0 = db->TableCeFeedbackDriftEpoch("small_t");
  for (int i = 0; i < 9; ++i) {
    db->RecordTableDmlCommitted("small_t", 1, /*is_delete=*/true);
  }
  EXPECT_EQ(db->TableCeFeedbackDriftEpoch("small_t"), small_d0);
  db->RecordTableDmlCommitted("small_t", 1, /*is_delete=*/true);
  EXPECT_EQ(db->TableCeFeedbackDriftEpoch("small_t"), small_d0 + 1);

  for (int i = 0; i < 50; ++i) {
    db->RecordTableDmlCommitted("big_t", 1);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "big_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  for (int i = 0; i < 99; ++i) {
    db->RecordTableDmlCommitted("big_t", 1);
  }
  EXPECT_EQ(db->TableCeFeedbackDriftEpoch("big_t"), big_d2);
  db->RecordTableDmlCommitted("big_t", 1);
  const uint64_t big_d3 = db->TableCeFeedbackDriftEpoch("big_t");
  EXPECT_EQ(big_d3, big_d2 + 1);

  // Mid-window merge after 50 DMLs still evicts when cumulative delta hits 100.
  for (int i = 0; i < 50; ++i) {
    db->RecordTableDmlCommitted("big_t", 1);
  }
  Database::SharedCeFeedbackSnapshot snap;
  snap.has_schema_epoch = true;
  snap.schema_epoch = db->SchemaEpoch();
  snap.table_metas.push_back(Database::SharedCeFeedbackTableMeta{
      .table = "big_t",
      .first_pid = pid_big,
      .layout_epoch = db->TableLayoutEpoch(pid_big),
      .stats_epoch = db->TableStatsEpoch("big_t"),
      .analyzed_at_ms = db->TablePersistedAnalyzedAtMs("big_t"),
      .drift_epoch = db->TableCeFeedbackDriftEpoch("big_t")});
  snap.template_entries.push_back(
      Database::SharedCeFeedbackTemplateEntry{.plan_signature = 0x555ULL,
                                              .layout_generation = 0,
                                              .log_ratio_ema = 1.25,
                                              .sample_count = 1,
                                              .tables = {"big_t"}});
  db->MergeSharedCeFeedback(snap);
  ASSERT_EQ(db->ExportSharedCeFeedback().template_entries.size(), 1U);

  for (int i = 0; i < 49; ++i) {
    db->RecordTableDmlCommitted("big_t", 1);
  }
  EXPECT_EQ(db->ExportSharedCeFeedback().template_entries.size(), 1U);
  db->RecordTableDmlCommitted("big_t", 1);
  EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());
  EXPECT_EQ(db->TableCeFeedbackDriftEpoch("big_t"), big_d3 + 1);

  db->DeleteAll();
}

TEST_F(DatabaseExtraTest,
       SharedCeFeedbackSeparatesExactAndTemplateValidationMergeAndReload) {
  const std::string path = "cefb_sep_val_" + RandomString(12);
  const std::string cefb_path = path + ".db.cefb";
  page_id_t pid_big = 0;
  page_id_t pid_small = 0;
  std::string saved_cefb_bytes;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    db->SetAutoAnalyzeEnabled(false);
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(
          Table, big,
          db->CreateTable(ctx,
                          Schema("big_t", {Column("id", ValueType::kInt64)})));
      for (int64_t i = 0; i < 1000; ++i) {
        ASSERT_SUCCESS(big.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
      }
      pid_big = big.FirstPageId();
      ASSIGN_OR_ASSERT_FAIL(
          Table, small,
          db->CreateTable(
              ctx, Schema("small_t", {Column("id", ValueType::kInt64)})));
      for (int64_t i = 0; i < 10; ++i) {
        ASSERT_SUCCESS(small.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
      }
      pid_small = small.FirstPageId();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "big_t"));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "small_t"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    const uint64_t layout_big0 = db->TableLayoutEpoch(pid_big);
    const uint64_t layout_small0 = db->TableLayoutEpoch(pid_small);
    Database::SharedCeFeedbackSnapshot snap;
    snap.has_schema_epoch = true;
    snap.schema_epoch = db->SchemaEpoch();
    snap.table_metas.push_back(Database::SharedCeFeedbackTableMeta{
        .table = "big_t",
        .first_pid = pid_big,
        .layout_epoch = layout_big0,
        .stats_epoch = db->TableStatsEpoch("big_t"),
        .analyzed_at_ms = db->TablePersistedAnalyzedAtMs("big_t"),
        .drift_epoch = db->TableCeFeedbackDriftEpoch("big_t")});
    snap.table_metas.push_back(Database::SharedCeFeedbackTableMeta{
        .table = "small_t",
        .first_pid = pid_small,
        .layout_epoch = layout_small0,
        .stats_epoch = db->TableStatsEpoch("small_t"),
        .analyzed_at_ms = db->TablePersistedAnalyzedAtMs("small_t"),
        .drift_epoch = db->TableCeFeedbackDriftEpoch("small_t")});
    snap.exact_entries.push_back(
        Database::SharedCeFeedbackExactEntry{.plan_signature = 0x10ULL,
                                             .layout_generation = layout_big0,
                                             .observed_rows = 20.0,
                                             .estimated_rows = 5.0,
                                             .sample_count = 1,
                                             .tables = {"big_t"}});
    snap.template_entries.push_back(
        Database::SharedCeFeedbackTemplateEntry{.plan_signature = 0x11ULL,
                                                .layout_generation = 0,
                                                .log_ratio_ema = 1.4,
                                                .sample_count = 2,
                                                .tables = {"big_t"}});
    snap.template_entries.push_back(
        Database::SharedCeFeedbackTemplateEntry{.plan_signature = 0x21ULL,
                                                .layout_generation = 0,
                                                .log_ratio_ema = 0.8,
                                                .sample_count = 2,
                                                .tables = {"small_t"}});
    db->MergeSharedCeFeedback(snap);
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    std::ifstream ifs(cefb_path, std::ios::binary);
    ASSERT_TRUE(ifs.good());
    saved_cefb_bytes.assign((std::istreambuf_iterator<char>(ifs)),
                            std::istreambuf_iterator<char>());
    ASSERT_FALSE(saved_cefb_bytes.empty());

    // 1-row committed DML advances layout_epoch and persists pending delta = 1.
    {
      TransactionContext w = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, big, db->GetTable(w, "big_t"));
      ASSERT_SUCCESS(
          big.Insert(w.txn_, Row({Value(int64_t{9999})})).GetStatus());
      db->RecordTableDmlOnCommit(w, "big_t", 1);
      ASSERT_SUCCESS(w.PreCommit());
    }
    const uint64_t layout_big1 = db->TableLayoutEpoch(pid_big);
    ASSERT_GT(layout_big1, layout_big0);

    // Cross-session merge after 1-row DML: stale layout_epoch drops exact entry
    // while keeping template entry and not downgrading a newer meta's layout.
    Database::SharedCeFeedbackSnapshot newer;
    newer.has_schema_epoch = true;
    newer.schema_epoch = db->SchemaEpoch();
    newer.table_metas.push_back(Database::SharedCeFeedbackTableMeta{
        .table = "big_t",
        .first_pid = pid_big,
        .layout_epoch = layout_big1,
        .stats_epoch = db->TableStatsEpoch("big_t"),
        .analyzed_at_ms = db->TablePersistedAnalyzedAtMs("big_t"),
        .drift_epoch = db->TableCeFeedbackDriftEpoch("big_t")});
    newer.exact_entries.push_back(
        Database::SharedCeFeedbackExactEntry{.plan_signature = 0x30ULL,
                                             .layout_generation = layout_big1,
                                             .observed_rows = 21.0,
                                             .estimated_rows = 5.0,
                                             .sample_count = 1,
                                             .tables = {"big_t"}});
    db->ClearSharedCeFeedback();
    db->MergeSharedCeFeedback(newer);

    Database::SharedCeFeedbackSnapshot stale_layout = snap;
    stale_layout.template_entries.resize(1);
    db->MergeSharedCeFeedback(stale_layout);
    const auto merged = db->ExportSharedCeFeedback();
    ASSERT_EQ(merged.exact_entries.size(), 1U);
    EXPECT_EQ(merged.exact_entries[0].plan_signature, 0x30ULL);
    ASSERT_EQ(merged.template_entries.size(), 1U);
    EXPECT_EQ(merged.template_entries[0].plan_signature, 0x11ULL);
    const auto meta_it = std::ranges::find_if(
        merged.table_metas, [](const auto& m) { return m.table == "big_t"; });
    ASSERT_NE(meta_it, merged.table_metas.end());
    EXPECT_EQ(meta_it->layout_epoch, layout_big1);

    // 0-row TRUNCATE (drift_epoch bump with unchanged layout_epoch) prevents
    // stale-drift snapshots from resurrecting either exact or template entries.
    db->InvalidateSharedCeFeedbackTable("big_t", /*exact_only=*/false);
    db->BumpTableCeFeedbackDriftEpoch("big_t");
    ASSERT_EQ(db->TableLayoutEpoch(pid_big), layout_big1);
    db->MergeSharedCeFeedback(newer);
    db->MergeSharedCeFeedback(stale_layout);
    EXPECT_TRUE(db->ExportSharedCeFeedback().exact_entries.empty());
    EXPECT_TRUE(db->ExportSharedCeFeedback().template_entries.empty());

    // Re-seed templates with pre-DML layout_epoch to test clean reopen reload.
    Database::SharedCeFeedbackSnapshot persist_snap = snap;
    persist_snap.exact_entries.clear();
    persist_snap.table_metas[0].drift_epoch =
        db->TableCeFeedbackDriftEpoch("big_t");
    db->MergeSharedCeFeedback(persist_snap);
  }

  // Reopen after 1-row DML keeps surviving templates despite old layout_epoch.
  auto write_saved = [&]() {
    std::FILE* fp = std::fopen(cefb_path.c_str(), "wb");
    ASSERT_NE(fp, nullptr);
    ASSERT_EQ(
        std::fwrite(saved_cefb_bytes.data(), 1, saved_cefb_bytes.size(), fp),
        saved_cefb_bytes.size());
    ASSERT_EQ(std::fclose(fp), 0);
  };
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(path));
    reopened->SetAutoAnalyzeEnabled(false);
    const auto loaded = reopened->ExportSharedCeFeedback();
    EXPECT_TRUE(loaded.exact_entries.empty());
    EXPECT_EQ(loaded.template_entries.size(), 2U);

    // Restoring pre-DML .cefb (with stale exact + template) drops exact for
    // big_t and keeps both templates.
    write_saved();
    ASSERT_SUCCESS(reopened->LoadSharedCeFeedback());
    const auto reloaded = reopened->ExportSharedCeFeedback();
    EXPECT_TRUE(reloaded.exact_entries.empty());
    EXPECT_EQ(reloaded.template_entries.size(), 2U);

    // Bump drift epoch (resets ce_drift_base_mutations = 1 without clearing
    // shared_ce_dml_deltas_) to verify shared_ce_dml_deltas_ was re-seeded to 1
    // from TablePendingMutationCounts: 1 + 98 survives, +1 evicts big_t.
    reopened->BumpTableCeFeedbackDriftEpoch("big_t");
    reopened->RecordTableDmlCommitted("big_t", 98);
    EXPECT_EQ(reopened->ExportSharedCeFeedback().template_entries.size(), 2U);
    reopened->RecordTableDmlCommitted("big_t", 1);
    const auto after_evict = reopened->ExportSharedCeFeedback();
    ASSERT_EQ(after_evict.template_entries.size(), 1U);
    EXPECT_EQ(after_evict.template_entries[0].plan_signature, 0x21ULL);

    // Persist 99 more mutations on big_t (total 100 >= 100) and 10 deletes on
    // small_t (total 10 >= 10), then verify reload drops both templates.
    {
      TransactionContext w = reopened->BeginContext();
      reopened->RecordTableDmlOnCommit(w, "big_t", 99);
      reopened->RecordTableDmlOnCommit(w, "small_t", 10, /*is_delete=*/true);
      ASSERT_SUCCESS(w.PreCommit());
    }
    write_saved();
    ASSERT_SUCCESS(reopened->LoadSharedCeFeedback());
    EXPECT_TRUE(reopened->ExportSharedCeFeedback().template_entries.empty());
    reopened->DeleteAll();
  }
}

TEST_F(DatabaseExtraTest, CompositeIndexPrefixNdvHydratedOnReload) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "stats_pfx_reload_" + RandomString();
  const Schema sc(
      "t",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema sc_sub(
      "t_sub",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema sc_empty(
      "t_empty",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema sc_mismatch(
      "t_mismatch",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  std::vector<uint64_t> before_prefix_ndv;
  double before_ndv = 0.0;
  auto find_idx = [](const TableStatistics& st,
                     std::string_view name) -> const IndexStats* {
    if (st.Indexes() == nullptr) {
      return nullptr;
    }
    for (const IndexStats& is : *st.Indexes()) {
      if (is.index_name == name) {
        return &is;
      }
    }
    return nullptr;
  };
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    db->SetAutoAnalyzeEnabled(false);
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, sc).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "t", IndexSchema("idx_ab", {1, 2}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "t"));
    for (int64_t i = 0; i < 3000; ++i) {
      const int64_t a = i % 100;
      const int64_t b = (a * 3 + ((i / 100) % 2)) % 100;
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i), Value(a), Value(b)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "t"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ctx, "t"));
    const IndexStats* idx_ab = find_idx(st, "idx_ab");
    ASSERT_NE(idx_ab, nullptr);
    EXPECT_EQ(idx_ab->key_cols, (std::vector<uint16_t>{1U, 2U}));
    ASSERT_EQ(idx_ab->prefix_ndv.size(), 2U);
    before_prefix_ndv = idx_ab->prefix_ndv;
    before_ndv = st.EstimateDistinctRows({1, 2});
    EXPECT_DOUBLE_EQ(before_ndv, static_cast<double>(before_prefix_ndv[1]));
    EXPECT_DOUBLE_EQ(st.EstimateDistinctRows({2, 1}), before_ndv);
    EXPECT_LT(before_ndv, 300.0);

    ASSERT_SUCCESS(db->CreateTable(ctx, sc_sub).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "t_sub",
        IndexSchema("idx_sub_ab", {1, 2}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl_sub, db->GetTable(ctx, "t_sub"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          tbl_sub.Insert(ctx.txn_, Row({Value(i), Value(i % 20), Value(i % 7)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(
        db->RefreshStatistics(ctx, "t_sub", AnalyzeOptions{.columns = {"a"}}));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st_sub,
                          db->GetStatistics(ctx, "t_sub"));
    const IndexStats* idx_sub = find_idx(st_sub, "idx_sub_ab");
    ASSERT_NE(idx_sub, nullptr);
    EXPECT_EQ(idx_sub->key_cols, (std::vector<uint16_t>{1U}));

    ASSERT_SUCCESS(db->CreateTable(ctx, sc_empty).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "t_empty",
        IndexSchema("idx_empty_ab", {1, 2}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "t_empty"));

    ASSERT_SUCCESS(db->CreateTable(ctx, sc_mismatch).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "t_mismatch",
        IndexSchema("idx_mm_ab", {1, 2}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl_mm, db->GetTable(ctx, "t_mismatch"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          tbl_mm.Insert(ctx.txn_, Row({Value(i), Value(i % 20), Value(i % 7)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "t_mismatch"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st_mm,
                          db->GetStatistics(ctx, "t_mismatch"));
    ASSERT_NE(st_mm.Indexes(), nullptr);
    std::vector<IndexStats> altered = *st_mm.Indexes();
    for (IndexStats& is : altered) {
      if (is.index_name == "idx_mm_ab") {
        is.root_pid += 999999;
      }
    }
    st_mm.SetIndexStats(std::move(altered));
    ASSERT_SUCCESS(db->UpdateStatistics(ctx, "t_mismatch", st_mm));

    ASSERT_SUCCESS(ctx.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path));
  const UnwindGuard cleanup([&] { reopened->DeleteAll(); });
  reopened->SetAutoAnalyzeEnabled(false);
  TransactionContext ro = reopened->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, reloaded,
                        reopened->GetStatistics(ro, "t"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, reloaded_cached,
                        reopened->GetStatistics(ro, "t"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, reloaded_sub,
                        reopened->GetStatistics(ro, "t_sub"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, reloaded_empty,
                        reopened->GetStatistics(ro, "t_empty"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, reloaded_mm,
                        reopened->GetStatistics(ro, "t_mismatch"));
  ASSERT_SUCCESS(ro.PreCommit());

  const IndexStats* idx_ab = find_idx(reloaded, "idx_ab");
  ASSERT_NE(idx_ab, nullptr);
  EXPECT_EQ(idx_ab->key_cols, (std::vector<uint16_t>{1U, 2U}));
  EXPECT_EQ(idx_ab->prefix_ndv, before_prefix_ndv);
  EXPECT_DOUBLE_EQ(reloaded.EstimateDistinctRows({1, 2}), before_ndv);
  EXPECT_DOUBLE_EQ(reloaded.EstimateDistinctRows({2, 1}), before_ndv);
  const IndexStats* idx_ab_cached = find_idx(reloaded_cached, "idx_ab");
  ASSERT_NE(idx_ab_cached, nullptr);
  EXPECT_EQ(idx_ab_cached->key_cols, (std::vector<uint16_t>{1U, 2U}));
  EXPECT_DOUBLE_EQ(reloaded_cached.EstimateDistinctRows({1, 2}), before_ndv);

  const IndexStats* idx_sub = find_idx(reloaded_sub, "idx_sub_ab");
  ASSERT_NE(idx_sub, nullptr);
  EXPECT_EQ(idx_sub->key_cols, (std::vector<uint16_t>{1U}));

  const IndexStats* idx_empty = find_idx(reloaded_empty, "idx_empty_ab");
  ASSERT_NE(idx_empty, nullptr);
  EXPECT_TRUE(idx_empty->key_cols.empty());

  const IndexStats* idx_mm = find_idx(reloaded_mm, "idx_mm_ab");
  ASSERT_NE(idx_mm, nullptr);
  EXPECT_TRUE(idx_mm->key_cols.empty());
}

TEST_F(DatabaseExtraTest, CompositeIndexLeadingAllNullHydratedOnReload) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "stats_pfx_null_lead_" + RandomString();
  const Schema sc(
      "t_null_lead",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto find_idx = [](const TableStatistics& st,
                     std::string_view name) -> const IndexStats* {
    if (st.Indexes() == nullptr) {
      return nullptr;
    }
    for (const IndexStats& is : *st.Indexes()) {
      if (is.index_name == name) {
        return &is;
      }
    }
    return nullptr;
  };
  std::vector<uint64_t> before_prefix_ndv;
  double before_ndv = 0.0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    db->SetAutoAnalyzeEnabled(false);
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, sc).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "t_null_lead",
        IndexSchema("idx_ab", {1, 2}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "t_null_lead"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(), Value(i % 37)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "t_null_lead"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ctx, "t_null_lead"));
    const IndexStats* idx_ab = find_idx(st, "idx_ab");
    ASSERT_NE(idx_ab, nullptr);
    ASSERT_EQ(idx_ab->prefix_ndv.size(), 2U);
    EXPECT_EQ(idx_ab->prefix_ndv[0], 0U);
    EXPECT_GT(idx_ab->prefix_ndv[1], 0U);
    EXPECT_EQ(idx_ab->key_cols, (std::vector<uint16_t>{1U, 2U}));
    before_prefix_ndv = idx_ab->prefix_ndv;
    before_ndv = st.EstimateDistinctRows({1, 2});
    EXPECT_DOUBLE_EQ(before_ndv, static_cast<double>(before_prefix_ndv[1]));
    ASSERT_SUCCESS(ctx.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path));
  const UnwindGuard cleanup([&] { reopened->DeleteAll(); });
  reopened->SetAutoAnalyzeEnabled(false);
  TransactionContext ro = reopened->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, reloaded,
                        reopened->GetStatistics(ro, "t_null_lead"));
  ASSERT_SUCCESS(ro.PreCommit());

  const IndexStats* idx_ab = find_idx(reloaded, "idx_ab");
  ASSERT_NE(idx_ab, nullptr);
  EXPECT_EQ(idx_ab->key_cols, (std::vector<uint16_t>{1U, 2U}));
  EXPECT_EQ(idx_ab->prefix_ndv, before_prefix_ndv);
  EXPECT_DOUBLE_EQ(reloaded.EstimateDistinctRows({1, 2}), before_ndv);
  EXPECT_DOUBLE_EQ(reloaded.EstimateDistinctRows({2, 1}), before_ndv);
}

}  // namespace tinylamb
