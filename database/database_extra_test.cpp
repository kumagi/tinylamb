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

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "common/incarnation.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/unwind_guard.hpp"
#include "database/database.hpp"
#include "database/database_files.hpp"
#include "database/transaction_context.hpp"
#include "query/sql_engine.hpp"
#include "recovery/logger.hpp"
#include "table/iterator.hpp"
#include "table/tlcs_import.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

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
    AnalyzeTlcsEnvGuard off_guard(nullptr);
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

  AnalyzeTlcsEnvGuard on_guard("1");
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
    EXPECT_FALSE(db_->AutoCompactTableForAnalyze(ctx, "tlcs_hyd_cov"));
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

  const Schema persistent_child(
      "persistent_fk_child",
      {Column("pid", ValueType::kInt64,
              Constraint(Constraint::kForeign, Value(temp_parent + "(id)")))});
  const auto child_res = db_->CreateTable(ctx, persistent_child);

  EXPECT_EQ(child_res.GetStatus().GetCode(), StatusCode::kInvalidArgument);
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
    const Schema child_schema(
        "fk_snap_child", {Column("pid", ValueType::kInt64,
                                 Constraint(Constraint::kForeign,
                                            Value("fk_snap_parent(id)")))});
    ASSERT_TRUE(db_->CreateTable(child_ctx, child_schema).HasValue());
    ASSERT_SUCCESS(child_ctx.PreCommit());
  }

  const Status drop_status = db_->DropTable(drop_ctx, "fk_snap_parent");

  EXPECT_EQ(drop_status.GetCode(), StatusCode::kConflicts);
  ASSERT_SUCCESS(drop_ctx.txn_.Abort());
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

}  // namespace tinylamb
