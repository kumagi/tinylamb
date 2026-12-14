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

#include "transaction/transaction.hpp"

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/file_io.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "gtest/gtest.h"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/page_type.hpp"
#include "recovery/log_record.hpp"
#include "recovery/logger.hpp"
#include "recovery/recovery_manager.hpp"
#include "transaction/gc_wakeup.hpp"
#include "transaction/transaction_manager.hpp"

namespace tinylamb {
// A write set can live on disk, so enumeration must expose I/O failures.
static_assert(!std::ranges::range<TransactionWriteSet>);
static_assert(!std::ranges::range<const TransactionWriteSet>);

class TransactionTest : public ::testing::Test {
 public:
  void SetUp() override { Reset(); }

  virtual void Reset() {
    tm_.reset();
    pm_.reset();
    l_.reset();
    if (!log_name_.empty()) {
      tinylamb::RemoveLogAndSegments(log_name_);
      log_name_.clear();
    }
    // Unique log file per run: parallel test suites must not share a WAL.
    log_name_ = "transaction_test-" + RandomString() + ".log";
    l_ = Logger::Create(log_name_).MoveValue();
    // Fixture premise: pm_/recovery_ stay null on purpose.  The tests below
    // only exercise lock/version bookkeeping; any page-accessing method would
    // crash on the null PageManager.
    tm_ = std::make_unique<TransactionManager>(pm_.get(), l_.get(), nullptr);
  }

  void TearDown() override {
    tm_.reset();
    pm_.reset();
    l_.reset();
    if (!log_name_.empty()) {
      tinylamb::RemoveLogAndSegments(log_name_);
      log_name_.clear();
    }
  }

 protected:
  std::string log_name_;
  std::unique_ptr<PageManager> pm_;
  std::unique_ptr<Logger> l_;
  std::unique_ptr<TransactionManager> tm_;
};

namespace {
class RecordingFinishHook final : public TransactionFinishHook {
 public:
  void OnTransactionFinished(TransactionStatus status) noexcept override {
    status_ = status;
    calls_++;
  }

  TransactionStatus status_{TransactionStatus::kUnknown};
  size_t calls_{0};
};
}  // namespace

// Round 9 regression: the index-undo reservation drain is the wait every
// LSM index insert parks when a split's bytes are still reserved. A wounded
// waiter (deadlock-detector victim) must bail at the first slice -- its
// abort releases the very reservations everyone is waiting for -- instead
// of riding the full write-intent limit while holding its own row intents.
TEST_F(TransactionTest, ReservationDrainBailsWhenWounded) {
  Transaction holder = tm_->Begin();
  ASSERT_SUCCESS(holder.ReserveIndexUndoBytes(1234, 512));
  Transaction waiter = tm_->Begin();
  waiter.Wound();
  const auto start = std::chrono::steady_clock::now();
  const Status drained =
      waiter.WaitAllIndexReservationsDrain(std::chrono::seconds(30));
  const auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_EQ(drained, Status::kConflicts);
  EXPECT_LT(elapsed, std::chrono::seconds(5));
  ASSERT_SUCCESS(tm_->Abort(holder));
}

// The drain honors an explicit short budget: LSM index ops pass one wherever
// the caller may hold an index write gate, because a multi-second wait under
// the gate deadlocks against a reservation owner whose next index op needs
// the same gate. Past the budget the honest kConflicts surfaces.
TEST_F(TransactionTest, ReservationDrainHonorsShortBudget) {
  Transaction holder = tm_->Begin();
  ASSERT_SUCCESS(holder.ReserveIndexUndoBytes(4321, 512));
  Transaction waiter = tm_->Begin();
  const auto start = std::chrono::steady_clock::now();
  const Status drained =
      waiter.WaitAllIndexReservationsDrain(std::chrono::milliseconds(150));
  const auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_EQ(drained, Status::kConflicts);
  EXPECT_LT(elapsed, std::chrono::seconds(5));
  ASSERT_SUCCESS(tm_->Abort(holder));
}

TEST_F(TransactionTest, Construct) {
  // SetUp() default-constructs the manager; verify it can hand out a usable
  // transaction rather than relying on "no crash" alone.
  ASSERT_NE(tm_, nullptr);
  Transaction txn = tm_->Begin();
  EXPECT_NE(txn.ID(), 0U);
  EXPECT_EQ(txn.PreCommit(), Status::kSuccess);
}

TEST(TransactionFinishHookTest, ConcurrentFinalizationRunsHookOnce) {
  class Counter final : public TransactionFinishHook {
   public:
    void OnTransactionFinished(TransactionStatus /*status*/) noexcept override {
      ++calls;
    }
    std::atomic<int> calls{0};
  };
  auto hook = std::make_shared<Counter>();
  Transaction txn;
  txn.AddFinishHook(hook);
  txn.SetStatus(TransactionStatus::kCommitted);
  std::vector<std::thread> threads;
  threads.reserve(16);
  for (int i = 0; i < 16; ++i) {
    threads.emplace_back([&] { txn.FinalizeFinishHooks(); });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(hook->calls.load(), 1);
}

TEST(TransactionFinishHookTest, RegistrationRacingFinalizationRunsEachHook) {
  Transaction txn;
  txn.SetStatus(TransactionStatus::kCommitted);
  std::vector<std::shared_ptr<RecordingFinishHook>> hooks;
  hooks.reserve(64);
  for (int i = 0; i < 64; ++i) {
    hooks.push_back(std::make_shared<RecordingFinishHook>());
  }
  std::barrier start(2);
  {
    std::jthread finish([&] {
      start.arrive_and_wait();
      txn.FinalizeFinishHooks();
    });
    start.arrive_and_wait();
    for (const auto& hook : hooks) {
      txn.AddFinishHook(hook);
    }
  }
  const auto late = std::make_shared<RecordingFinishHook>();
  txn.AddFinishHook(late);
  hooks.push_back(late);
  for (const auto& hook : hooks) {
    EXPECT_EQ(hook->calls_, 1U);
    EXPECT_EQ(hook->status_, TransactionStatus::kCommitted);
  }
}

TEST_F(TransactionTest, FinishHooksRunOnCommitAbortAndMove) {
  auto committed_hook = std::make_shared<RecordingFinishHook>();
  Transaction committed = tm_->Begin();
  committed.AddFinishHook(committed_hook);
  ASSERT_EQ(committed.PreCommit(), Status::kSuccess);
  EXPECT_EQ(committed_hook->calls_, 1U);
  EXPECT_EQ(committed_hook->status_, TransactionStatus::kCommitted);

  auto aborted_hook = std::make_shared<RecordingFinishHook>();
  Transaction aborted = tm_->Begin();
  aborted.AddFinishHook(aborted_hook);
  ASSERT_EQ(tm_->Abort(aborted), Status::kSuccess);
  EXPECT_EQ(aborted_hook->calls_, 1U);
  EXPECT_EQ(aborted_hook->status_, TransactionStatus::kAborted);

  auto moved_hook = std::make_shared<RecordingFinishHook>();
  Transaction source = tm_->Begin();
  source.AddFinishHook(moved_hook);
  Transaction moved(std::move(source));
  ASSERT_EQ(moved.PreCommit(), Status::kSuccess);
  EXPECT_EQ(moved_hook->calls_, 1U);
  EXPECT_EQ(moved_hook->status_, TransactionStatus::kCommitted);
}

TEST_F(TransactionTest,
       OutlivingTransactionDiscardsFinishHooksOnManagerTeardown) {
  auto hook = std::make_shared<RecordingFinishHook>();
  std::optional<Transaction> outliving;
  outliving.emplace(tm_->Begin());
  outliving->AddFinishHook(hook);

  tm_.reset();
  outliving.reset();

  EXPECT_EQ(hook->calls_, 0U);
}

TEST_F(TransactionTest, TransactionIdsIncrement) {
  // Arrange -- nothing more than fixture setup
  // Act -- begin three sequential transactions
  auto first = tm_->Begin();
  auto second = tm_->Begin();
  auto third = tm_->Begin();

  // Assert -- transaction ids are assigned in strictly increasing order
  ASSERT_EQ(first.ID(), 1U);
  ASSERT_EQ(second.ID(), 2U);
  ASSERT_EQ(third.ID(), 3U);
}

// Long-uptime gauges: an operator watching RuntimeStats must see the MVCC
// chain backlog and the live-transaction count move so a GC-pinning runaway
// transaction is diagnosable before memory becomes a problem.
TEST_F(TransactionTest, RuntimeStatsReportsGaugesForLongUptime) {
  tm_->SetMetricsEnabled(true);
  const RowPosition row(7, 1);
  Transaction publisher = tm_->Begin();
  ASSERT_TRUE(publisher.AddWriteSet(row, "before"));
  EXPECT_EQ(publisher.RegisterVersionWrite(row, "before", "after"),
            Status::kSuccess);
  ASSERT_EQ(publisher.PreCommit(), Status::kSuccess);

  Transaction writer = tm_->Begin();
  Transaction reader = tm_->Begin();
  const TransactionRuntimeStats stats = tm_->RuntimeStats();
  EXPECT_EQ(stats.active_transactions, 2U);
  // The committed chain from |publisher| (GC runs asynchronously and only
  // after kGcCommitThreshold commits, so it is still retained here).
  EXPECT_GE(stats.version_chains, 1U);
  EXPECT_GE(stats.current_commit_ts, 1U);
  EXPECT_NE(stats.oldest_snapshot_ts, 0U);
  EXPECT_LE(stats.oldest_snapshot_ts, stats.current_commit_ts);
  // publisher.AddWriteSet(row, "before") above must register a measured
  // attempt.
  EXPECT_GE(stats.write_intent_attempts, 1U);

  ASSERT_EQ(tm_->Abort(writer), Status::kSuccess);
  ASSERT_EQ(reader.PreCommit(), Status::kSuccess);
  EXPECT_EQ(tm_->RuntimeStats().active_transactions, 0U);
}

// RuntimeStats is an observability entry point that callers may invoke even
// on a TransactionManager constructed without a logger (WAL-less setups).
// It must report zero WAL gauges rather than dereferencing a null logger_.
TEST_F(TransactionTest, RuntimeStatsWithoutLoggerReportsZeroWalGauges) {
  TransactionManager no_logger(pm_.get(), nullptr, nullptr);
  const TransactionRuntimeStats stats = no_logger.RuntimeStats();
  EXPECT_EQ(stats.wal_sync_count, 0U);
  EXPECT_EQ(stats.wal_sync_ns, 0U);
  EXPECT_EQ(stats.wal_buffered_bytes, 0U);
  EXPECT_EQ(stats.wal_durable_bytes, 0U);
}

TEST_F(TransactionTest, ReadOnlyTransactionCommit) {
  // Arrange -- nothing more than fixture setup
  // Act -- commit a read-only transaction
  Transaction txn = tm_->Begin(true);
  ASSERT_TRUE(txn.IsReadOnly());
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);

  // Assert -- the read-only transaction finishes without writing a commit log
  ASSERT_TRUE(txn.IsFinished());
}

TEST_F(TransactionTest, WalScratchReuseKeepsCommitBytesExact) {
  Transaction txn = tm_->Begin();
  const std::string first_payload(1024, 'a');
  const std::string second_payload("b\0c", 3);
  const LogRecord first =
      LogRecord::InsertingLogRecord(0, txn.ID(), 1, 2, first_payload);
  const lsn_t first_start = txn.InsertLog(1, 2, first_payload).Value();
  const lsn_t second_start = txn.InsertLog(3, 4, second_payload).Value();
  ASSERT_EQ(first_start, 0U);
  ASSERT_EQ(second_start, first_start + first.Serialize().size());
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);
  ASSERT_EQ(l_->WaitForDurable(l_->BufferedLSN()), Status::kSuccess);

  const LogRecord second = LogRecord::InsertingLogRecord(first_start, txn.ID(),
                                                         3, 4, second_payload);
  const LogRecord commit(second_start, txn.ID(), LogType::kCommit);
  const std::string expected =
      first.Serialize() + second.Serialize() + commit.Serialize();

  std::ifstream file(log_name_, std::ios::binary);
  std::ostringstream contents;
  contents << file.rdbuf();
  EXPECT_EQ(contents.str(), expected);
}

TEST_F(TransactionTest, FirstLsnRemainsAtOldestRecord) {
  Transaction txn = tm_->Begin();
  const lsn_t first = txn.InsertLog(1, 0, "first").Value();
  const lsn_t second = txn.InsertLog(1, 1, "second").Value();
  EXPECT_EQ(txn.FirstLSN(), first);
  EXPECT_NE(txn.PrevLSN(), first);
  EXPECT_EQ(
      second,
      first + LogRecord::InsertingLogRecord(0, txn.ID(), 1, 0, "first").Size());
  ASSERT_SUCCESS(txn.PreCommit());
}

TEST_F(TransactionTest, FinishedTransactionCannotAppendWal) {
  Transaction txn = tm_->Begin();
  ASSERT_SUCCESS(txn.PreCommit());
  EXPECT_EQ(txn.InsertLog(1, 0, "forbidden").GetStatus(),
            Status::kRuntimeError);
}

TEST_F(TransactionTest, FinishedTransactionCannotPreCommitAgain) {
  Transaction txn = tm_->Begin();
  ASSERT_SUCCESS(txn.Abort());
  EXPECT_EQ(txn.PreCommit(), Status::kRuntimeError);
}

TEST_F(TransactionTest, WoundedTransactionCannotCommit) {
  Transaction txn = tm_->Begin();
  txn.Wound();
  EXPECT_EQ(txn.PreCommit(), Status::kConflicts);
  EXPECT_TRUE(txn.IsFinished());
}

TEST_F(TransactionTest, ReadOnlyTransactionCannotAppendWal) {
  Transaction txn = tm_->Begin(true);
  EXPECT_EQ(txn.InsertLog(1, 0, "forbidden").GetStatus(),
            Status::kInvalidArgument);
  EXPECT_FALSE(txn.HasLogRecord());
  ASSERT_SUCCESS(txn.PreCommit());
}

TEST_F(TransactionTest, ReadOnlyTransactionAbort) {
  // Arrange -- nothing more than fixture setup
  // Act -- abort a read-only transaction
  Transaction txn = tm_->Begin(true);
  ASSERT_SUCCESS(txn.Abort());

  // Assert -- the read-only abort path skips log undo entirely
  ASSERT_TRUE(txn.IsFinished());
}

TEST_F(TransactionTest, MvccVisibilityChain) {
  // Arrange -- a row position shared by all versions in this test
  const RowPosition rp(1, 1);

  // Act 1 -- writer 1 publishes version "v1"
  Transaction writer = tm_->Begin();
  ASSERT_TRUE(writer.AddWriteSet(rp));
  EXPECT_EQ(writer.RegisterVersionWrite(rp, std::nullopt, "v1"),
            Status::kSuccess);
  ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  ASSERT_SUCCESS(writer.CommitWait());

  // Assert 1 -- a snapshot reader started after the commit sees "v1"
  {
    Transaction reader = tm_->Begin(true);
    ASSERT_SUCCESS_AND_EQ(tm_->ReadVersion(reader, rp, std::nullopt), "v1");

    // Act 2 -- writer 2 overwrites with "v2" while the reader's snapshot is
    // open
    Transaction writer2 = tm_->Begin();
    ASSERT_TRUE(writer2.AddWriteSet(rp));
    EXPECT_EQ(writer2.RegisterVersionWrite(rp, "v1", "v2"), Status::kSuccess);

    // Assert 2 -- committed v1 stays visible; pending writes are not a plan
    // gate
    ASSERT_FALSE(reader.RequiresHistoricalRead());
    ASSERT_SUCCESS_AND_EQ(tm_->ReadVersion(reader, rp, std::nullopt), "v1");
    // Assert 3 -- the writer itself sees its own uncommitted pending version
    ASSERT_SUCCESS_AND_EQ(tm_->ReadVersion(writer2, rp, std::nullopt), "v2");
    ASSERT_EQ(writer2.PreCommit(), Status::kSuccess);
  }

  // Assert 4 -- a fresh reader after both commits sees the newest version
  {
    Transaction reader = tm_->Begin(true);
    ASSERT_SUCCESS_AND_EQ(tm_->ReadVersion(reader, rp, std::nullopt), "v2");
    ASSERT_SUCCESS(reader.PreCommit());
  }
}

TEST_F(TransactionTest, ReadVersionDeleteVisibleAsNotExists) {
  // Arrange -- a row position whose committed version is a deletion
  const RowPosition rp(9, 1);
  Transaction writer = tm_->Begin();
  ASSERT_TRUE(writer.AddWriteSet(rp));
  EXPECT_EQ(writer.RegisterVersionWrite(rp, "v", std::nullopt),
            Status::kSuccess);
  ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  ASSERT_SUCCESS(writer.CommitWait());

  // Act -- read the deleted row from a snapshot after the commit
  Transaction reader = tm_->Begin(true);
  auto result = tm_->ReadVersion(reader, rp, std::nullopt);

  // Assert -- a deleted version is visible as kNotExists, not as garbage
  ASSERT_EQ(result.GetStatus(), Status::kNotExists);
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(TransactionTest, ReadVersionPhysicalFallback) {
  // Arrange -- a row position with no MVCC version history
  const RowPosition rp(77, 1);
  Transaction txn = tm_->Begin(true);

  // Act -- read it with and without a physical (page) value
  auto with_physical = tm_->ReadVersion(txn, rp, std::string_view("physical"));
  auto without_physical = tm_->ReadVersion(txn, rp, std::nullopt);

  // Assert -- with no version chain the manager reports nullopt: the
  // latched page image is authoritative and the caller serves a view of
  // it (no per-read copy).
  ASSERT_SUCCESS_AND_EQ(with_physical, std::optional<std::string>());
  ASSERT_EQ(without_physical.GetStatus(), Status::kNotExists);
  ASSERT_SUCCESS(txn.PreCommit());
}

TEST_F(TransactionTest, GcDropsRedundantLatestVersionBeforeDeleteIntentRead) {
  const RowPosition rp(78, 1);
  {
    Transaction writer = tm_->Begin();
    ASSERT_TRUE(writer.AddWriteSet(rp));
    EXPECT_EQ(writer.RegisterVersionWrite(rp, std::nullopt, "physical"),
              Status::kSuccess);
    ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
    ASSERT_SUCCESS(writer.CommitWait());
  }

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (tm_->HasVersionChain(rp) &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  ASSERT_FALSE(tm_->HasVersionChain(rp));

  // Delete reserves an unstaged write intent before it asks MVCC for the
  // before-image. With the redundant committed chain collected, the owner
  // must still see the authoritative physical row.
  Transaction deleting = tm_->Begin();
  ASSERT_TRUE(deleting.AddWriteSet(rp));
  ASSERT_SUCCESS_AND_EQ(
      tm_->ReadVersion(deleting, rp, std::string_view("physical")),
      std::optional<std::string>());
  ASSERT_SUCCESS(deleting.Abort());
}

TEST_F(TransactionTest, MvccWriteIntentCanFollowACommittedWriter) {
  const RowPosition rp(5, 1);
  Transaction first = tm_->Begin();
  Transaction concurrent = tm_->Begin();
  ASSERT_TRUE(first.AddWriteSet(rp));
  EXPECT_FALSE(concurrent.AddWriteSet(rp));
  EXPECT_EQ(first.RegisterVersionWrite(rp, "old", "new"), Status::kSuccess);
  ASSERT_EQ(first.PreCommit(), Status::kSuccess);

  // Strict write locking lets the concurrently-started transaction proceed
  // once the former owner commits; DML scans then resolve the predecessor's
  // newest committed image under this unstaged intent, not their old Begin
  // snapshot.
  EXPECT_TRUE(concurrent.AddWriteSet(rp));
  ASSERT_SUCCESS_AND_EQ(
      tm_->ReadVersion(concurrent, rp, std::string_view("new")), "new");
  EXPECT_EQ(tinylamb::Status::kSuccess, concurrent.Abort());

  Transaction fresh = tm_->Begin();
  EXPECT_TRUE(fresh.AddWriteSet(rp));
  EXPECT_EQ(tinylamb::Status::kSuccess, fresh.Abort());
}

TEST_F(TransactionTest, CompensateLogsThroughManager) {
  ASSERT_TRUE(tm_->CompensateUpdateLog(1, 3, 4, "redo").HasValue());
}

TEST_F(TransactionTest, TransactionStatusStreaming) {
  // Arrange -- one value per TransactionStatus enum member
  // Act -- stream each status to a string buffer
  std::ostringstream oss;
  oss << TransactionStatus::kUnknown << "|" << TransactionStatus::kRunning
      << "|" << TransactionStatus::kCommitted << "|"
      << TransactionStatus::kAborted;
  // Assert -- every status has a documented textual representation
  EXPECT_EQ(oss.str(), "Unknown|Running|Committed|Aborted");
}

TEST_F(TransactionTest, AddWriteSetRejectedOnReadOnlyTransaction) {
  // Arrange -- a read-only transaction and a row position
  Transaction txn = tm_->Begin(true);
  const RowPosition rp(11, 1);
  // Act + Assert -- read-only transactions refuse to join the write set
  EXPECT_FALSE(txn.AddWriteSet(rp));
  EXPECT_TRUE(txn.IsReadOnly());
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);
}

TEST_F(TransactionTest, AddWriteSetFailsWhenMvccIntentHeldElsewhere) {
  const RowPosition rp(12, 1);
  Transaction owner = tm_->Begin();
  Transaction contender = tm_->Begin();
  ASSERT_TRUE(owner.AddWriteSet(rp));
  EXPECT_FALSE(contender.AddWriteSet(rp));
  ASSERT_SUCCESS(owner.Abort());
  EXPECT_TRUE(contender.AddWriteSet(rp));
  ASSERT_SUCCESS(contender.Abort());
}

TEST_F(TransactionTest, AuditReservationModeKeepsRegistrationWithoutDiscount) {
  const char* mode =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_INDEX_RESERVATION");
  const bool discount_off = mode != nullptr && std::string_view(mode) == "4";
  if (mode != nullptr && std::string_view(mode) != "0" && !discount_off) {
    GTEST_SKIP() << "TINYLAMB_DISABLE_INDEX_RESERVATION is set to an "
                    "unrecognized value; audit mode is not active";
  }
  Transaction owner = tm_->Begin();
  Transaction other = tm_->Begin();
  ASSERT_SUCCESS(owner.ReserveIndexUndoBytes(132, 64));
  EXPECT_TRUE(tm_->HasForeignIndexReservations(other.ID()));
  EXPECT_EQ(other.IndexUndoReservedBytes(132), discount_off ? 0U : 64U);
  EXPECT_EQ(owner.IndexUndoReservedBytes(132), 0U);
  ASSERT_SUCCESS(owner.Abort());
  EXPECT_FALSE(tm_->HasForeignIndexReservations(other.ID()));
}

TEST_F(TransactionTest, AuditWaitFailuresCarrySpecificDiagnostics) {
  const RowPosition rp(131, 1);
  Transaction done = tm_->Begin();
  ASSERT_SUCCESS(done.PreCommit());
  EXPECT_EQ(tm_->WaitForRowWriteIntent(done, rp), Status::kConflicts);
  EXPECT_EQ(done.LastIntentWaitFailure(),
            Transaction::IntentWaitFailure::kConflict);
  Transaction wounded = tm_->Begin();
  wounded.Wound();
  EXPECT_EQ(tm_->WaitForRowWriteIntent(wounded, rp), Status::kConflicts);
  EXPECT_EQ(wounded.LastIntentWaitFailure(),
            Transaction::IntentWaitFailure::kWounded);
  tm_->SetDeadlockPolicy(TransactionManager::DeadlockPolicy::kNoWait);
  Transaction no_wait = tm_->Begin();
  EXPECT_EQ(tm_->WaitForRowWriteIntent(no_wait, rp), Status::kConflicts);
  EXPECT_EQ(no_wait.LastIntentWaitFailure(),
            Transaction::IntentWaitFailure::kConflict);
}

TEST_F(TransactionTest, AuditWoundedReservationCannotBypassAcquisition) {
  const RowPosition rp(130, 1);
  Transaction owner = tm_->Begin();
  ASSERT_TRUE(owner.TryAddWriteSet(rp));
  owner.Wound();
  EXPECT_FALSE(owner.AddWriteSet(rp, "before"));
  EXPECT_FALSE(owner.AddWriteSet(rp));
  EXPECT_FALSE(owner.TryAddWriteSet(rp));
  ASSERT_SUCCESS(owner.Abort());
}

TEST_F(TransactionTest, AuditDefaultTransactionIntentApisAreSafe) {
  Transaction txn;
  const RowPosition rp(130, 2);
  EXPECT_FALSE(txn.SnapshotSeesRow(rp));
  EXPECT_FALSE(txn.AddWriteSet(rp));
  EXPECT_FALSE(txn.AddWriteSet(rp, "before"));
  EXPECT_FALSE(txn.TryAddWriteSet(rp));
  EXPECT_NO_FATAL_FAILURE(txn.ReleaseWriteIntent(rp));
  EXPECT_EQ(txn.CommitWait(), Status::kSuccess);
}

TEST_F(TransactionTest, DefaultTransactionReadVersionWithoutManager) {
  // Arrange -- a default-constructed Transaction (no TransactionManager)
  Transaction txn;
  const RowPosition rp(13, 1);
  // Act -- read with and without a physical fallback value
  auto without_physical = txn.ReadVersion(rp, std::nullopt);
  auto with_physical = txn.ReadVersion(rp, std::string_view("fallback"));
  // Assert -- no manager means no MVCC chain: physical or kNotExists
  EXPECT_EQ(without_physical.GetStatus(), Status::kNotExists);
  ASSERT_SUCCESS_AND_EQ(with_physical, "fallback");
}

TEST_F(TransactionTest, FinishedTransactionRejectsReadAndWriteOperations) {
  const RowPosition rp(130, 3);
  for (const bool commit : {true, false}) {
    auto txn = tm_->Begin();
    if (commit) {
      ASSERT_SUCCESS(txn.PreCommit());
    } else {
      ASSERT_SUCCESS(txn.Abort());
    }
    ASSERT_TRUE(txn.IsFinished());
    EXPECT_FALSE(txn.AddReadSet(rp));
    EXPECT_FALSE(txn.ReadVersion(rp, std::string_view("physical")).HasValue());
    EXPECT_FALSE(txn.AddWriteSet(rp));
    EXPECT_FALSE(txn.AddWriteSet(rp, "before"));
    EXPECT_FALSE(txn.TryAddWriteSet(rp));
  }
}

TEST_F(TransactionTest, DefaultTransactionRegisterVersionWriteIsNoop) {
  // Arrange -- a default-constructed Transaction (no TransactionManager)
  Transaction txn;
  const RowPosition rp(13, 2);
  // Act + Assert -- version writes without a manager are silently ignored
  EXPECT_EQ(
      txn.RegisterVersionWrite(rp, std::nullopt, std::string_view("after")),
      Status::kSuccess);
  EXPECT_EQ(
      txn.RegisterVersionWrite(rp, std::string_view("before"), std::nullopt),
      Status::kSuccess);
}

TEST_F(TransactionTest, RegisterVersionWriteWithoutIntentReturnsCorrupt) {
  Transaction txn = tm_->Begin();
  const RowPosition rp(13, 9);

  const Status st = txn.RegisterVersionWrite(rp, std::nullopt,
                                             std::string_view("unreserved"));

  EXPECT_EQ(st, Status::kCorrupt);
}

TEST_F(TransactionTest, CancelStagedVersionReleasesPayloadAccounting) {
  // Canceling a staged version (e.g. after an InsertLog/UpdateLog failure)
  // drops the write-set entry. It must also give back the resident payload
  // bytes that RegisterVersionWrite charged, or repeated failed writes leak.
  const RowPosition rp(14, 2);
  const uint64_t baseline = tm_->RuntimeStats().version_payload_resident_bytes;
  Transaction txn = tm_->Begin();
  ASSERT_TRUE(txn.AddWriteSet(rp));
  EXPECT_EQ(txn.RegisterVersionWrite(rp, std::nullopt, "staged-payload-value"),
            Status::kSuccess);
  const uint64_t staged = tm_->RuntimeStats().version_payload_resident_bytes;
  ASSERT_GT(staged, baseline);

  ASSERT_TRUE(txn.CancelStagedVersion(rp));
  EXPECT_EQ(tm_->RuntimeStats().version_payload_resident_bytes, baseline);
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);
}

TEST_F(TransactionTest, CrossWorkerReadSeesOwnUncommittedWrite) {
  // Arrange -- a write transaction with an uncommitted version registered by
  // worker A (this thread).
  const RowPosition rp(31, 1);
  Transaction txn = tm_->Begin();
  ASSERT_TRUE(txn.AddWriteSet(rp));
  EXPECT_EQ(txn.RegisterVersionWrite(rp, std::nullopt, "pending"),
            Status::kSuccess);
  EXPECT_EQ(txn.WriteEpoch(), 1U);

  // Act -- worker B (a different thread under the SAME transaction) re-reads
  // the row through its own cache shard.
  std::string seen;
  std::thread worker([&] {
    auto value = txn.ReadVersion(rp, std::nullopt);
    ASSERT_TRUE(value.HasValue());
    seen = std::string(value.Value());
  });
  worker.join();

  // Assert -- read-your-writes holds across workers: the pending value is
  // served, never a stale pre-write copy from another shard.
  EXPECT_EQ(seen, "pending");
}

TEST_F(TransactionTest, WriteEpochBumpsPerVersionWrite) {
  const RowPosition rp(32, 1);
  Transaction txn = tm_->Begin();
  ASSERT_TRUE(txn.AddWriteSet(rp));
  const uint64_t before = txn.WriteEpoch();
  EXPECT_EQ(txn.RegisterVersionWrite(rp, std::nullopt, "a"), Status::kSuccess);
  EXPECT_EQ(txn.WriteEpoch(), before + 1);
  EXPECT_EQ(txn.RegisterVersionWrite(rp, "a", "b"), Status::kSuccess);
  EXPECT_EQ(txn.WriteEpoch(), before + 2);

  // A same-thread read after the writes observes the newest pending value.
  auto value = txn.ReadVersion(rp, std::nullopt);
  ASSERT_SUCCESS_AND_EQ(value, "b");
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);
}

TEST_F(TransactionTest, ReadOnlyCacheHitServesStableSnapshot) {
  // Arrange -- one committed version, then a snapshot reader.
  const RowPosition rp(34, 1);
  Transaction writer = tm_->Begin();
  ASSERT_TRUE(writer.AddWriteSet(rp));
  EXPECT_EQ(writer.RegisterVersionWrite(rp, std::nullopt, "v1"),
            Status::kSuccess);
  ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  ASSERT_SUCCESS(writer.CommitWait());

  Transaction reader = tm_->Begin(true);
  auto first = reader.ReadVersion(rp, std::nullopt);
  ASSERT_SUCCESS_AND_EQ(first, "v1");
  // Act -- a repeat read is served from this thread's cache shard...
  auto second = reader.ReadVersion(rp, std::nullopt);
  ASSERT_SUCCESS_AND_EQ(second, "v1");

  // ...even after another transaction commits a newer version: the reader's
  // fixed snapshot keeps seeing v1 through the cache-hit path.
  {
    Transaction writer2 = tm_->Begin();
    ASSERT_TRUE(writer2.AddWriteSet(rp));
    EXPECT_EQ(writer2.RegisterVersionWrite(rp, "v1", "v2"), Status::kSuccess);
    ASSERT_EQ(writer2.PreCommit(), Status::kSuccess);
    ASSERT_SUCCESS(writer2.CommitWait());
  }
  auto third = reader.ReadVersion(rp, std::nullopt);
  ASSERT_SUCCESS_AND_EQ(third, "v1");
}

TEST_F(TransactionTest, PreCommitLoggerFailureLeavesAbortedNotHalfCommitted) {
  const RowPosition rp(33, 1);
  Transaction txn = tm_->Begin();
  ASSERT_TRUE(txn.AddWriteSet(rp));
  EXPECT_EQ(txn.RegisterVersionWrite(rp, std::nullopt, "doomed"),
            Status::kSuccess);

  // Point the WAL fd at /dev/full so the commit record can never persist and
  // WaitForDurable must surface a write error.
  const int full_fd = platform::OpenWriteFailingDescriptor();
  ASSERT_GE(full_fd, 0);
  ASSERT_EQ(platform::Dup2(full_fd, l_->Fd()), l_->Fd());
  ASSERT_EQ(platform::CloseFile(full_fd), 0);

  EXPECT_NE(txn.PreCommit(), Status::kSuccess);

  // No half-finished state: the transaction reports finished and its MVCC
  // write intent is released even though WAL durability failed.
  EXPECT_TRUE(txn.IsFinished());
  Transaction retry = tm_->Begin();
  EXPECT_TRUE(retry.AddWriteSet(rp));
}

TEST(TransactionManagerTest, AbortedWriteIsNotVisibleToLaterReaders) {
  // A writer's pending version write must be rolled back on Abort() so a
  // later reader never observes the aborted value.  A write transaction logs
  // its Begin record, so the manager needs a real RecoveryManager (the shared
  // TransactionTest fixture intentionally runs without one).
  const std::string db_name = "abort_txn-test-" + RandomString() + ".db";
  const std::string log_name = "abort_txn-test-" + RandomString() + ".log";
  {
    auto pm_holder = PageManager::Create(db_name, 10).MoveValue();
    CHECK(pm_holder != nullptr);
    PageManager& pm = *pm_holder;
    auto logger_holder = Logger::Create(log_name).MoveValue();
    CHECK(logger_holder != nullptr);
    Logger& logger = *logger_holder;
    RecoveryManager rm(log_name, pm.GetPool());
    TransactionManager tm(&pm, &logger, &rm);

    const RowPosition rp(1, 1);
    Transaction writer = tm.Begin();
    ASSERT_TRUE(writer.AddWriteSet(rp));
    EXPECT_EQ(writer.RegisterVersionWrite(rp, std::nullopt, "ghost"),
              Status::kSuccess);
    ASSERT_SUCCESS(writer.Abort());
    ASSERT_TRUE(writer.IsFinished());

    Transaction reader = tm.Begin(true);
    ASSERT_EQ(tm.ReadVersion(reader, rp, std::nullopt).GetStatus(),
              Status::kNotExists);
  }
  std::ignore = std::remove(db_name.c_str());
  RemoveLogAndSegments(log_name);
}

TEST(TransactionManagerTest, ReaderSeesRowWhileWriterHoldsUnstagedIntent) {
  // PRODUCTION BUG (fixed): between AddWriteSet() and RegisterVersionWrite()
  // the chain had no committed version, so every OTHER reader received
  // kNotExists for a row that still exists -- a phantom disappearance.
  // RowPage::Update/Delete now install the before-image as the base
  // committed version while reserving the intent.
  const std::string db_name = "intent_window-test-" + RandomString() + ".db";
  const std::string log_name = "intent_window-test-" + RandomString() + ".log";
  {
    auto pm_holder = PageManager::Create(db_name, 10).MoveValue();
    CHECK(pm_holder != nullptr);
    PageManager& pm = *pm_holder;
    auto logger_holder = Logger::Create(log_name).MoveValue();
    CHECK(logger_holder != nullptr);
    Logger& logger = *logger_holder;
    RecoveryManager rm(log_name, pm.GetPool());
    TransactionManager tm(&pm, &logger, &rm);

    const RowPosition rp(2, 1);
    // Seed a committed base version the way RegisterVersionWrite does.
    Transaction seeder = tm.Begin();
    ASSERT_TRUE(seeder.AddWriteSet(rp));
    EXPECT_EQ(seeder.RegisterVersionWrite(rp, std::nullopt, "old"),
              Status::kSuccess);
    ASSERT_EQ(seeder.PreCommit(), Status::kSuccess);

    // A writer reserves its intent but has not staged a value yet.
    Transaction writer = tm.Begin();
    ASSERT_TRUE(writer.AddWriteSet(rp, std::string_view("old")));

    // A concurrent reader (older snapshot) must still see the old row.
    Transaction reader = tm.Begin();
    ASSERT_SUCCESS_AND_EQ(tm.ReadVersion(reader, rp, std::nullopt), "old");
    ASSERT_SUCCESS(reader.Abort());
    ASSERT_SUCCESS(writer.Abort());
  }
  std::ignore = std::remove(db_name.c_str());
  RemoveLogAndSegments(log_name);
}

TEST(TransactionManagerTest, AbortAfterPreCommitIsNoOp) {
  // PRODUCTION BUG (fixed): Abort() lacked an IsFinished guard, so calling it
  // after a successful PreCommit ran the undo walk and physically rolled
  // back already-committed writes.
  const std::string db_name =
      "abort_after_commit-test-" + RandomString() + ".db";
  const std::string log_name =
      "abort_after_commit-test-" + RandomString() + ".log";
  {
    auto pm_holder = PageManager::Create(db_name, 10).MoveValue();
    CHECK(pm_holder != nullptr);
    PageManager& pm = *pm_holder;
    auto logger_holder = Logger::Create(log_name).MoveValue();
    CHECK(logger_holder != nullptr);
    Logger& logger = *logger_holder;
    RecoveryManager rm(log_name, pm.GetPool());
    TransactionManager tm(&pm, &logger, &rm);

    const RowPosition rp(3, 1);
    Transaction writer = tm.Begin();
    ASSERT_TRUE(writer.AddWriteSet(rp));
    EXPECT_EQ(writer.RegisterVersionWrite(rp, std::nullopt, "committed-value"),
              Status::kSuccess);
    ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
    ASSERT_TRUE(writer.IsFinished());

    // Must not roll back the committed write.
    EXPECT_EQ(tinylamb::Status::kSuccess, writer.Abort());
    ASSERT_TRUE(writer.IsFinished());

    Transaction reader = tm.Begin(true);
    ASSERT_SUCCESS_AND_EQ(tm.ReadVersion(reader, rp, std::nullopt),
                          "committed-value");
  }
  std::ignore = std::remove(db_name.c_str());
  RemoveLogAndSegments(log_name);
}

TEST_F(TransactionTest, WoundFlagSurvivesMove) {
  // PRODUCTION BUG (fixed): the move constructor/assignment dropped the
  // wounded_ flag, so a Wound-Wait victim that was moved escaped its
  // preemption and kept running with its write intents.
  Transaction victim = tm_->Begin();
  victim.Wound();
  ASSERT_TRUE(victim.IsWounded());

  Transaction moved = std::move(victim);
  EXPECT_TRUE(moved.IsWounded());
  EXPECT_EQ(tinylamb::Status::kSuccess, moved.Abort());
}

}  // namespace tinylamb

namespace tinylamb {
TEST_F(TransactionTest, ConcurrentExplicitGcPreservesPinnedVersions) {
  constexpr uint64_t kRows = 10000;
  auto old = tm_->Begin(true);
  {
    auto writer = tm_->Begin();
    for (uint64_t i = 0; i < kRows; ++i) {
      const RowPosition position(i + 100, 0);
      ASSERT_TRUE(writer.AddWriteSet(position, "before"));
      EXPECT_EQ(writer.RegisterVersionWrite(position, "before", "after"),
                Status::kSuccess);
    }
    ASSERT_SUCCESS(writer.PreCommit());
    ASSERT_SUCCESS(writer.CommitWait());
  }
  std::barrier start(3);
  const auto sweep = [&] {
    start.arrive_and_wait();
    for (size_t pass = 0; pass < 32; ++pass) {
      tm_->SweepCommittedVersionChains();
    }
  };
  {
    std::jthread first(sweep);
    std::jthread second(sweep);
    sweep();
  }
  EXPECT_EQ(tm_->RuntimeStats().version_chains, kRows);
  for (const uint64_t i : {uint64_t{0}, kRows / 2, kRows - 1}) {
    ASSERT_SUCCESS_AND_EQ(tm_->ReadVersion(old, RowPosition(i + 100, 0),
                                           std::string_view("after")),
                          std::optional<std::string>("before"));
  }
  ASSERT_SUCCESS(old.PreCommit());
  tm_->SweepCommittedVersionChains();
  EXPECT_EQ(tm_->RuntimeStats().version_chains, 0U);
}

TEST_F(TransactionTest, GcFinishesRotatingSweepWithoutAnotherWrite) {
  constexpr uint64_t kRows = 10000;  // exceeds the adaptive full-scan limit
  {
    auto writer = tm_->Begin();
    for (uint64_t i = 0; i < kRows; ++i) {
      const RowPosition position(i + 100, 0);
      ASSERT_TRUE(writer.AddWriteSet(position, "before"));
      EXPECT_EQ(writer.RegisterVersionWrite(position, "before", "after"),
                Status::kSuccess);
    }
    ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  }
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (tm_->RuntimeStats().version_chains != 0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_EQ(tm_->RuntimeStats().version_chains, 0);
}

TEST_F(TransactionTest,
       GcRetriesAfterLastOldSnapshotFinishesWithoutAWritableCommit) {
  const RowPosition position(321, 0);
  auto old = tm_->Begin(true);
  {
    auto writer = tm_->Begin();
    ASSERT_TRUE(writer.AddWriteSet(position, "before"));
    EXPECT_EQ(writer.RegisterVersionWrite(position, "before", "after"),
              Status::kSuccess);
    ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  }
  // Let the first GC pass observe the pin and drain its writable-commit
  // counter. Finishing this read-only transaction must suffice to reclaim.
  std::this_thread::sleep_for(std::chrono::milliseconds(250));
  EXPECT_TRUE(tm_->HasVersionChain(position));
  ASSERT_SUCCESS_AND_EQ(
      tm_->ReadVersion(old, position, std::string_view("after")),
      std::optional<std::string>("before"));
  ASSERT_EQ(old.PreCommit(), Status::kSuccess);
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (tm_->HasVersionChain(position) &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_FALSE(tm_->HasVersionChain(position));
}
TEST_F(TransactionTest, GcRearmsForSuccessiveQuietBursts) {
  for (int burst = 0; burst < 2; ++burst) {
    auto old = tm_->Begin(true);
    std::vector<RowPosition> rows;
    rows.reserve(3);
    for (int i = 0; i < 3; ++i) {
      const RowPosition position(
          static_cast<page_id_t>(1000 + (burst * 10) + i), 0);
      rows.push_back(position);
      auto writer = tm_->Begin();
      ASSERT_TRUE(writer.AddWriteSet(position, "before"));
      EXPECT_EQ(writer.RegisterVersionWrite(position, "before", "after"),
                Status::kSuccess);
      ASSERT_SUCCESS(writer.PreCommit());
    }
    for (const auto& position : rows) {
      ASSERT_SUCCESS_AND_EQ(
          tm_->ReadVersion(old, position, std::string_view("after")),
          std::optional<std::string>("before"));
    }
    ASSERT_SUCCESS(old.PreCommit());
    // No more writable work: both sub-threshold bursts must be reclaimed
    // through the timed wake, including after the first counter reset.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (tm_->RuntimeStats().version_chains != 0 &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_EQ(tm_->RuntimeStats().version_chains, 0U);
  }
}

// T389 (P422): move-ASSIGN dropped the statement timeout/deadline and debug
// fields that the move constructor transfers, so a relocated Transaction
// silently lost an explicit per-statement timer (or kept the moved-from
// object's one).
TEST_F(TransactionTest, MoveAssignmentTransfersStatementTimer) {
  Transaction source = tm_->Begin(/*read_only=*/true);
  source.SetStatementTimeout(std::chrono::milliseconds(5000));
  source.BeginStatementTimer();
  ASSERT_TRUE(source.HasStatementTimeout());
  const int64_t deadline_ns = source.StatementDeadlineNs();
  ASSERT_GT(deadline_ns, 0);

  Transaction sink;  // default-constructed: owns no registry slot
  sink = std::move(source);
  EXPECT_TRUE(sink.HasStatementTimeout());
  EXPECT_EQ(sink.StatementDeadlineNs(), deadline_ns);
  EXPECT_EQ(sink.CheckStatementTimeout(), Status::kSuccess);
}

namespace {

std::vector<std::pair<std::string, std::string>> DrainLsmCursor(
    const PageManager& pm, page_id_t tree_id, std::string_view begin,
    std::string_view end, bool ascending, const Transaction* reader = nullptr,
    Status* status_out = nullptr) {
  if (status_out != nullptr) {
    *status_out = Status::kSuccess;
  }
  auto cursor = pm.OpenLsmScanCursor(tree_id, begin, end, reader, ascending);
  std::vector<std::pair<std::string, std::string>> result;
  std::pair<std::string, std::string> entry;
  while (cursor->Next(&entry)) {
    result.push_back(std::move(entry));
  }
  const Status st = cursor->status();
  if (st != Status::kSuccess) {
    if (status_out != nullptr) {
      *status_out = st;
    }
    return {};
  }
  return result;
}

TEST_F(TransactionTest, WalStagingFailureDoesNotAppendRecord) {
  struct ResetKnob {  // NOLINT(cppcoreguidelines-special-member-functions):
                      // scope-owned cleanup.
    ~ResetKnob() {
      ProcessMemoryBudget::Global().SetTestMemoryFailCountdown(0);
    }
  } reset;
  Transaction txn = tm_->Begin();
  const lsn_t before = l_->BufferedLSN();
  ProcessMemoryBudget::Global().SetTestMemoryFailCountdown(1);
  const auto failed = txn.InsertLog(1, 0, "image");
  EXPECT_EQ(failed.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_FALSE(txn.HasLogRecord());
  EXPECT_EQ(l_->BufferedLSN(), before);

  const auto retried = txn.InsertLog(1, 0, "image");
  ASSERT_TRUE(retried.HasValue()) << retried.GetStatus().GetMessage();
  EXPECT_EQ(retried.Value(), before);
  EXPECT_TRUE(txn.HasLogRecord());
}

class TransactionP6aTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prefix_ = "txn_p6a_test-" + RandomString();
    Open(false);
  }

  void Open(bool open_existing) {
    tm_.reset();
    rm_.reset();
    logger_.reset();
    pm_.reset();
    pm_ = PageManager::Create(prefix_ + ".db", 64, open_existing).MoveValue();
    logger_ = Logger::Create(prefix_ + ".log").MoveValue();
    pm_->SetDurableWaiter(
        [l = logger_.get()](lsn_t lsn) { return l->WaitForDurable(lsn); });
    rm_ = std::make_unique<RecoveryManager>(prefix_ + ".log", pm_->GetPool(),
                                            logger_->SegmentSize());
    rm_->SetLogger(logger_.get());
    tm_ = std::make_unique<TransactionManager>(pm_.get(), logger_.get(),
                                               rm_.get());
    if (open_existing) {
      ASSERT_SUCCESS(rm_->RecoverFrom(0, tm_.get()));
    }
  }

  void TearDown() override {
    tm_.reset();
    rm_.reset();
    logger_.reset();
    pm_.reset();
    std::ignore = std::remove((prefix_ + ".db").c_str());
    std::ignore = std::remove((prefix_ + ".db.ckpt").c_str());
    std::ignore = std::remove((prefix_ + ".db.ckpt.tmp").c_str());
    std::ignore = std::remove((prefix_ + ".db.blocks").c_str());
    std::error_code ec;
    const std::filesystem::directory_iterator end;
    std::filesystem::directory_iterator it(".", ec);
    EXPECT_FALSE(ec) << "cannot sweep companion artifacts: " << ec.message();
    for (; !ec && it != end; it.increment(ec)) {
      const std::string fname = it->path().filename().string();
      if (fname.starts_with(prefix_ + ".db.blocks.") ||
          fname.starts_with(prefix_ + ".db.lsm.")) {
        std::error_code rem_ec;
        std::filesystem::remove(it->path(), rem_ec);
        EXPECT_FALSE(rem_ec)
            << "failed to remove " << fname << ": " << rem_ec.message();
      }
    }
    EXPECT_FALSE(ec) << "companion sweep failed: " << ec.message();
    RemoveLogAndSegments(prefix_ + ".log");
  }

  std::string prefix_;
  std::unique_ptr<PageManager> pm_;
  std::unique_ptr<Logger> logger_;
  std::unique_ptr<RecoveryManager> rm_;
  std::unique_ptr<TransactionManager> tm_;
};

TEST_F(TransactionP6aTest, WalRereadAbortUndoesFirstRecordAtZero) {
  tm_->SetWalRereadThresholdBytesForTest(128);
  Transaction txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(txn, PageType::kRowPage));
  const page_id_t pid = page->PageID();
  ASSERT_EQ(txn.FirstLSN(), 0U);
  ASSERT_SUCCESS(page->Insert(txn, std::string(1024, 'x')).GetStatus());
  page.PageUnlock();
  EXPECT_TRUE(txn.IsWalRereadMode());
  ASSERT_SUCCESS(txn.Abort());
  EXPECT_FALSE(tm_->FailStopped());
  EXPECT_FALSE(pm_->GetPage(pid).HasValue());
}

TEST_F(TransactionP6aTest, WalRereadAbortFailsStopOnCorruptPrevLsn) {
  const std::string local_prefix = "txn_p6a_corrupt_prev-" + RandomString();
  const std::string log_path = local_prefix + ".log";
  {
    auto pm = PageManager::Create(local_prefix + ".db", 64, false).MoveValue();
    auto logger = Logger::Create(log_path, /*buffer_size=*/128, 1).MoveValue();
    RecoveryManager rm(log_path, pm->GetPool(), logger->SegmentSize());
    rm.SetLogger(logger.get());
    TransactionManager tm(pm.get(), logger.get(), &rm);

    // Seed one committed record so the target transaction's FirstLSN() > 0.
    {
      Transaction seed = tm.Begin();
      ASSIGN_OR_ASSERT_FAIL(PageRef, p,
                            pm->AllocateNewPage(seed, PageType::kRowPage));
      p.PageUnlock();
      ASSERT_SUCCESS(seed.PreCommit());
    }

    tm.SetWalRereadThresholdBytesForTest(128);
    Transaction txn = tm.Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                          pm->AllocateNewPage(txn, PageType::kRowPage));
    const lsn_t first_lsn = txn.FirstLSN();
    ASSERT_GT(first_lsn, 0U);
    ASSERT_SUCCESS(page->Insert(txn, std::string(1024, 'x')).GetStatus());
    page.PageUnlock();
    ASSERT_TRUE(txn.IsWalRereadMode());

    const lsn_t cur_lsn = txn.PrevLSN();
    ASSERT_GT(cur_lsn, first_lsn);
    ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));

    // Overwrite cur_lsn on disk with a CRC-valid record whose prev_lsn points
    // below first_lsn (0 < first_lsn), then advance the tiny ring past it so
    // abort re-reads the damaged record from disk.
    LogRecord rec;
    ASSERT_TRUE(rm.ReadLog(cur_lsn, &rec));
    ASSERT_EQ(rec.prev_lsn, first_lsn);
    const size_t orig_size = rec.Size();
    rec.prev_lsn = 0;
    const std::string patched = rec.Serialize();
    ASSERT_EQ(patched.size(), orig_size);
    {
      std::fstream wal(log_path,
                       std::ios::binary | std::ios::in | std::ios::out);
      ASSERT_TRUE(wal.good());
      wal.seekp(static_cast<std::streamoff>(cur_lsn));
      wal.write(patched.data(), static_cast<std::streamsize>(patched.size()));
      wal.flush();
      ASSERT_TRUE(wal.good());
    }
    const std::string pad = LogRecord::BeginCheckpointLogRecord().Serialize();
    for (int i = 0; i < 8; ++i) {
      ASSERT_TRUE(logger->AddLog(pad).HasValue());
    }
    ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));

    const Status abort_st = txn.Abort();

    EXPECT_EQ(abort_st.GetCode(), StatusCode::kCorrupt);
    EXPECT_TRUE(tm.FailStopped());
  }
  std::ignore = std::remove((local_prefix + ".db").c_str());
  RemoveLogAndSegments(log_path);
}

TEST_F(TransactionP6aTest,
       WalRereadModeCommitsAndAbortsBeyond4MiBAndSurvivesCrash) {
  // Commit a baseline page first so abort rollback can be verified against it.
  page_id_t base_pid = 0;
  slot_t base_slot = 0;
  {
    Transaction base = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                          pm_->AllocateNewPage(base, PageType::kRowPage));
    base_pid = page->PageID();
    ASSIGN_OR_ASSERT_FAIL(slot_t, slot, page->Insert(base, "baseline_value"));
    base_slot = slot;
    page.PageUnlock();
    ASSERT_SUCCESS(base.PreCommit());
  }

  // 1) Single transaction writing >5 MiB (>4 MiB ADR 0008 default threshold)
  // triggers WAL re-read mode and commits all rows cleanly across restart.
  constexpr int kLargeOps = 560;
  const std::string big_payload(9500, 'c');
  std::vector<std::pair<page_id_t, slot_t>> committed_rows;
  committed_rows.reserve(kLargeOps);
  {
    Transaction txn = tm_->Begin();
    for (int i = 0; i < kLargeOps; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                            pm_->AllocateNewPage(txn, PageType::kRowPage));
      ASSIGN_OR_ASSERT_FAIL(slot_t, slot, page->Insert(txn, big_payload));
      committed_rows.emplace_back(page->PageID(), slot);
      page.PageUnlock();
    }
    EXPECT_TRUE(txn.IsWalRereadMode());
    ASSERT_SUCCESS(txn.PreCommit());
  }
  const TransactionRuntimeStats after_commit = tm_->RuntimeStats();
  EXPECT_GE(after_commit.wal_reread_activations, 1U);
  EXPECT_GT(after_commit.wal_reread_bytes, size_t{4} << 20);

  // 2) Second >5 MiB transaction updates baseline + allocates pages, enters WAL
  // re-read mode, then aborts cleanly via backward prev_lsn traversal.
  {
    Transaction abort_txn = tm_->Begin();
    {
      ASSIGN_OR_ASSERT_FAIL(PageRef, bp, pm_->GetPage(base_pid));
      ASSERT_SUCCESS(bp->Update(abort_txn, base_slot, "aborted_overwrite"));
      bp.PageUnlock();
    }
    for (int i = 0; i < kLargeOps; ++i) {
      ASSIGN_OR_ASSERT_FAIL(
          PageRef, page, pm_->AllocateNewPage(abort_txn, PageType::kRowPage));
      ASSERT_SUCCESS(page->Insert(abort_txn, big_payload).GetStatus());
      page.PageUnlock();
    }
    EXPECT_TRUE(abort_txn.IsWalRereadMode());
    ASSERT_SUCCESS(abort_txn.Abort());
  }
  EXPECT_GE(tm_->RuntimeStats().wal_reread_activations, 2U);

  // 3) Third >5 MiB transaction flushes WAL, drops in-memory pages, and aborts
  // via move-assignment before reopen & recovery.
  {
    Transaction loser = tm_->Begin();
    {
      ASSIGN_OR_ASSERT_FAIL(PageRef, bp, pm_->GetPage(base_pid));
      ASSERT_SUCCESS(bp->Update(loser, base_slot, "loser_crash_overwrite"));
      bp.PageUnlock();
    }
    for (int i = 0; i < kLargeOps; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                            pm_->AllocateNewPage(loser, PageType::kRowPage));
      ASSERT_SUCCESS(page->Insert(loser, big_payload).GetStatus());
      page.PageUnlock();
    }
    EXPECT_TRUE(loser.IsWalRereadMode());
    ASSERT_SUCCESS(logger_->WaitForDurable(logger_->BufferedLSN()));
    pm_->DropAllPages();
    loser = Transaction();
  }

  // Reopen & recover: committed >4 MiB rows survive; aborted & loser writes
  // leave baseline untouched.
  Open(true);
  Transaction verify = tm_->Begin();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, bp, pm_->GetPage(base_pid));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, got, bp->Read(verify, base_slot));
    EXPECT_EQ(got, "baseline_value");
    bp.PageUnlock();
  }
  for (const auto& [pid, slot] : committed_rows) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, p, pm_->GetPage(pid));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, got, p->Read(verify, slot));
    ASSERT_EQ(got, big_payload);
    p.PageUnlock();
  }
  ASSERT_SUCCESS(verify.PreCommit());
}

TEST_F(TransactionP6aTest,
       WalRereadPreservesPendingLsmScanUnderForeignOverwrite) {
  tm_->SetWalRereadThresholdBytesForTest(4096);
  constexpr page_id_t kTree = 88001;

  Transaction txn_a = tm_->Begin();
  Transaction txn_b = tm_->Begin();
  // Push TXN A past the test WAL re-read threshold before mutating shared key.
  for (int i = 0; i < 64; ++i) {
    ASSERT_SUCCESS(pm_->LsmInsert(txn_a, kTree, "pad_" + std::to_string(i),
                                  std::string(256, 'p')));
  }
  EXPECT_TRUE(txn_a.IsWalRereadMode());

  ASSERT_SUCCESS(pm_->LsmInsert(txn_a, kTree, "shared", "from_a"));
  ASSERT_SUCCESS(pm_->LsmUpdate(txn_b, kTree, "shared", "from_b"));
  const auto scan_a =
      DrainLsmCursor(*pm_, kTree, "shared", "shared", true, &txn_a);
  ASSERT_EQ(scan_a.size(), 1U);
  EXPECT_EQ(scan_a[0].second, "from_a");
  EXPECT_GT(tm_->RuntimeStats().wal_reread_bytes, 0U);

  ASSERT_SUCCESS(txn_a.PreCommit());
  ASSERT_SUCCESS(txn_b.Abort());
}

TEST_F(TransactionP6aTest,
       WalRereadBufferedWalksSpanMultipleSegmentsAndRingOverflow) {
  tm_.reset();
  rm_.reset();
  logger_.reset();
  pm_.reset();
  RemoveLogAndSegments(prefix_ + ".log");
  pm_ = PageManager::Create(prefix_ + ".db", 64, false).MoveValue();
  logger_ = Logger::Create(prefix_ + ".log", /*buffer_size=*/2048,
                           /*every_ms=*/1, /*segment_size=*/1024,
                           /*preallocate_new_series=*/true)
                .MoveValue();
  pm_->SetDurableWaiter(
      [l = logger_.get()](lsn_t lsn) { return l->WaitForDurable(lsn); });
  rm_ = std::make_unique<RecoveryManager>(prefix_ + ".log", pm_->GetPool(),
                                          logger_->SegmentSize());
  rm_->SetLogger(logger_.get());
  tm_ =
      std::make_unique<TransactionManager>(pm_.get(), logger_.get(), rm_.get());
  tm_->SetWalRereadThresholdBytesForTest(128);
  constexpr page_id_t kTree = 88002;
  constexpr int kPadCount = 32;

  Transaction txn = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmInsert(txn, kTree, "target_keep", "kept_value"));
  for (int i = 0; i < kPadCount; ++i) {
    ASSERT_SUCCESS(pm_->LsmInsert(txn, kTree, "pad_" + std::to_string(i),
                                  std::string(200, 'p')));
  }
  ASSERT_TRUE(txn.IsWalRereadMode());

  std::string out_val;
  bool out_del = true;
  EXPECT_TRUE(
      txn.FindPendingLsmWrite(kTree, "target_keep", &out_val, &out_del));
  EXPECT_FALSE(out_del);
  EXPECT_EQ(out_val, "kept_value");
  EXPECT_FALSE(txn.FindPendingLsmWrite(kTree, "absent", &out_val, &out_del));
  const auto scan =
      DrainLsmCursor(*pm_, kTree, "target_keep", "target_keep", true, &txn);
  ASSERT_EQ(scan.size(), 1U);
  EXPECT_EQ(scan[0].second, "kept_value");

  ASSERT_SUCCESS(txn.PreCommit());
  Transaction verify = tm_->Begin(/*read_only=*/true);
  const auto committed =
      DrainLsmCursor(*pm_, kTree, "target_keep", "target_keep", true, &verify);
  ASSERT_EQ(committed.size(), 1U);
  EXPECT_EQ(committed[0].second, "kept_value");
  EXPECT_GT(tm_->RuntimeStats().wal_reread_bytes, 0U);
  ASSERT_SUCCESS(verify.PreCommit());
}

TEST_F(TransactionP6aTest,
       WalRereadBufferedAbortUndoesAcrossMultipleSegmentsAndRingOverflow) {
  tm_.reset();
  rm_.reset();
  logger_.reset();
  pm_.reset();
  RemoveLogAndSegments(prefix_ + ".log");
  pm_ = PageManager::Create(prefix_ + ".db", 64, false).MoveValue();
  logger_ = Logger::Create(prefix_ + ".log", /*buffer_size=*/2048,
                           /*every_ms=*/1, /*segment_size=*/1024,
                           /*preallocate_new_series=*/true)
                .MoveValue();
  pm_->SetDurableWaiter(
      [l = logger_.get()](lsn_t lsn) { return l->WaitForDurable(lsn); });
  rm_ = std::make_unique<RecoveryManager>(prefix_ + ".log", pm_->GetPool(),
                                          logger_->SegmentSize());
  rm_->SetLogger(logger_.get());
  tm_ =
      std::make_unique<TransactionManager>(pm_.get(), logger_.get(), rm_.get());
  tm_->SetWalRereadThresholdBytesForTest(128);
  constexpr page_id_t kTree = 88003;
  constexpr int kPadCount = 32;
  page_id_t base_pid = 0;
  slot_t base_slot = 0;
  {
    Transaction base = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                          pm_->AllocateNewPage(base, PageType::kRowPage));
    base_pid = page->PageID();
    ASSIGN_OR_ASSERT_FAIL(slot_t, slot, page->Insert(base, "baseline_value"));
    base_slot = slot;
    page.PageUnlock();
    ASSERT_SUCCESS(base.PreCommit());
  }
  Transaction txn = tm_->Begin();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, bp, pm_->GetPage(base_pid));
    ASSERT_SUCCESS(bp->Update(txn, base_slot, "overwrite_0001"));
    bp.PageUnlock();
  }
  ASSERT_SUCCESS(pm_->LsmInsert(txn, kTree, "early_key", "early_value"));
  for (int i = 0; i < kPadCount; ++i) {
    ASSERT_SUCCESS(pm_->LsmInsert(txn, kTree, "pad_" + std::to_string(i),
                                  std::string(200, 'p')));
  }
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, bp, pm_->GetPage(base_pid));
    ASSERT_SUCCESS(bp->Update(txn, base_slot, "overwrite_0002"));
    bp.PageUnlock();
  }
  ASSERT_TRUE(txn.IsWalRereadMode());
  ASSERT_GT(txn.PrevLSN() - txn.FirstLSN(),
            static_cast<lsn_t>(logger_->SegmentSize()) * 2);
  const uint64_t reread_before = tm_->RuntimeStats().wal_reread_bytes;

  ASSERT_SUCCESS(txn.Abort());

  EXPECT_FALSE(tm_->FailStopped());
  EXPECT_GT(tm_->RuntimeStats().wal_reread_bytes, reread_before);
  Transaction verify = tm_->Begin(/*read_only=*/true);
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, bp, pm_->GetPage(base_pid));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, got, bp->Read(verify, base_slot));
    EXPECT_EQ(got, "baseline_value");
    bp.PageUnlock();
  }
  EXPECT_TRUE(DrainLsmCursor(*pm_, kTree, "a", "z", true, &verify).empty());
  ASSERT_SUCCESS(verify.PreCommit());
}

TEST_F(TransactionP6aTest,
       StagedForEachPendingLsmWritesBatchHandlesPutBatchDeleteAndDuplicates) {
  constexpr page_id_t kTree = 88010;
  constexpr page_id_t kOtherTree = 88011;
  constexpr page_id_t kBatchTree = 88012;
  Transaction txn = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmInsert(txn, kTree, "k_put", "v1"));
  ASSERT_SUCCESS(pm_->LsmUpdate(txn, kTree, "k_put", "v2"));
  ASSERT_SUCCESS(pm_->LsmInsert(txn, kTree, "k_del", "vd"));
  ASSERT_SUCCESS(pm_->LsmDelete(txn, kTree, "k_del"));
  ASSERT_SUCCESS(pm_->LsmInsert(txn, kOtherTree, "k_put", "wrong_tree"));
  ASSERT_SUCCESS(
      pm_->LsmInsertBatch(txn, kBatchTree, "_s", {"p_00", "p_01", "p_02"}));
  ASSERT_FALSE(txn.IsWalRereadMode());

  std::vector<size_t> empty_calls;
  ASSERT_SUCCESS(txn.ForEachPendingLsmWritesBatch(
      kTree, {},
      [&](size_t idx, const LogRecord&) { empty_calls.push_back(idx); }));

  EXPECT_TRUE(empty_calls.empty());

  const std::vector<std::string_view> query_keys = {"k_put", "missing", "k_del",
                                                    "k_put"};
  std::vector<std::vector<std::pair<LogType, std::string>>> per_idx(
      query_keys.size());
  ASSERT_SUCCESS(txn.ForEachPendingLsmWritesBatch(
      kTree, query_keys, [&](size_t idx, const LogRecord& lr) {
        per_idx[idx].emplace_back(lr.type, std::string(lr.redo_data));
      }));

  ASSERT_EQ(per_idx[0].size(), 2U);
  EXPECT_EQ(per_idx[0][0], std::make_pair(LogType::kLsmPut, std::string("v1")));
  EXPECT_EQ(per_idx[0][1], std::make_pair(LogType::kLsmPut, std::string("v2")));
  EXPECT_TRUE(per_idx[1].empty());
  ASSERT_EQ(per_idx[2].size(), 2U);
  EXPECT_EQ(per_idx[2][0], std::make_pair(LogType::kLsmPut, std::string("vd")));
  EXPECT_EQ(per_idx[2][1].first, LogType::kLsmDelete);
  EXPECT_EQ(per_idx[3], per_idx[0]);

  const std::vector<std::string_view> batch_keys = {"p_02_s", "p_00_s",
                                                    "p_00_s", "absent"};
  std::vector<std::vector<std::pair<LogType, std::string>>> batch_idx(
      batch_keys.size());
  ASSERT_SUCCESS(txn.ForEachPendingLsmWritesBatch(
      kBatchTree, batch_keys, [&](size_t idx, const LogRecord& lr) {
        batch_idx[idx].emplace_back(lr.type, std::string(lr.redo_data));
      }));

  ASSERT_EQ(batch_idx[0].size(), 1U);
  EXPECT_EQ(batch_idx[0][0], std::make_pair(LogType::kLsmPut, std::string{}));
  ASSERT_EQ(batch_idx[1].size(), 1U);
  EXPECT_EQ(batch_idx[1][0], std::make_pair(LogType::kLsmPut, std::string{}));
  EXPECT_EQ(batch_idx[2], batch_idx[1]);
  EXPECT_TRUE(batch_idx[3].empty());
  ASSERT_SUCCESS(txn.PreCommit());
}

TEST_F(
    TransactionP6aTest,
    WalRereadPendingWalStateSpillsCompactsServesBatchAndSkipsForeignRecordsOnCommit) {
  tm_->SetWalRereadThresholdBytesForTest(128);
  constexpr page_id_t kTree = 88020;
  constexpr page_id_t kBatchTree = 88021;
  constexpr page_id_t kForeignTree = 88022;
  constexpr int kPutCount = 2150;
  auto make_key = [](const char* pfx, int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%s_%05d", pfx, i);
    return std::string(buf);
  };

  Transaction txn = tm_->Begin();
  Transaction foreign_txn = tm_->Begin();
  const std::string foreign_payload(2048, 'f');
  int foreign_seq = 0;
  for (int i = 0; i < kPutCount; ++i) {
    ASSERT_SUCCESS(
        pm_->LsmInsert(txn, kTree, make_key("k", i), make_key("val", i)));
    if (i % 256 == 0) {
      for (int f = 0; f < 30; ++f) {
        ASSERT_SUCCESS(pm_->LsmInsert(foreign_txn, kForeignTree,
                                      make_key("fk", foreign_seq++),
                                      foreign_payload));
      }
    }
  }
  ASSERT_SUCCESS(pm_->LsmUpdate(txn, kTree, make_key("k", 10), "updated_10"));
  ASSERT_SUCCESS(pm_->LsmDelete(txn, kTree, make_key("k", 20)));
  ASSERT_SUCCESS(pm_->LsmInsertBatch(
      txn, kBatchTree, "_bs",
      {"bp_0", "bp_1", "bp_2", "bp_3", "bp_4", "bp_5", "bp_6", "bp_7"}));

  EXPECT_TRUE(txn.IsWalRereadMode());
  EXPECT_TRUE(txn.HasPendingWalStateForTest());
  EXPECT_FALSE(txn.IsPendingWalDegradedForTest());
  EXPECT_GE(txn.PendingWalLsmRunsForTest(), 1U);
  EXPECT_LT(txn.PendingWalLsmRunsForTest(), 16U);

  const uint64_t reread_before_absent = tm_->RuntimeStats().wal_reread_bytes;
  std::string out_val;
  bool out_del = false;
  for (int i = 0; i < 1000; ++i) {
    EXPECT_FALSE(txn.FindPendingLsmWrite(kTree, make_key("absent", i), &out_val,
                                         &out_del));
  }
  EXPECT_EQ(tm_->RuntimeStats().wal_reread_bytes, reread_before_absent);

  for (int i = 0; i < 1000; ++i) {
    out_val.clear();
    out_del = false;
    ASSERT_TRUE(
        txn.FindPendingLsmWrite(kTree, make_key("k", i), &out_val, &out_del));
    if (i == 20) {
      EXPECT_TRUE(out_del);
    } else if (i == 10) {
      EXPECT_FALSE(out_del);
      EXPECT_EQ(out_val, "updated_10");
    } else {
      EXPECT_FALSE(out_del);
      EXPECT_EQ(out_val, make_key("val", i));
    }
  }
  EXPECT_TRUE(
      txn.FindPendingLsmWrite(kBatchTree, "bp_3_bs", &out_val, &out_del));
  EXPECT_FALSE(out_del);
  EXPECT_TRUE(out_val.empty());

  Transaction moved_ctor(std::move(txn));
  Transaction moved_assign;
  moved_assign = std::move(moved_ctor);
  EXPECT_TRUE(moved_assign.HasPendingWalStateForTest());
  EXPECT_FALSE(txn.HasPendingWalStateForTest());

  const std::string k0 = make_key("k", 0);
  const std::string k10 = make_key("k", 10);
  const std::string k20 = make_key("k", 20);
  const std::string k_last = make_key("k", kPutCount - 1);
  const std::vector<std::string_view> batch_q = {k10, k20,    k0,
                                                 k10, k_last, "absent_batch"};
  std::vector<std::vector<std::pair<LogType, std::string>>> batch_res(
      batch_q.size());
  ASSERT_SUCCESS(moved_assign.ForEachPendingLsmWritesBatch(
      kTree, batch_q, [&](size_t idx, const LogRecord& lr) {
        batch_res[idx].emplace_back(lr.type, std::string(lr.redo_data));
      }));
  ASSERT_EQ(batch_res[0].size(), 2U);
  EXPECT_EQ(batch_res[0][0].second, make_key("val", 10));
  EXPECT_EQ(batch_res[0][1].second, "updated_10");
  ASSERT_EQ(batch_res[1].size(), 2U);
  EXPECT_EQ(batch_res[1][0].first, LogType::kLsmPut);
  EXPECT_EQ(batch_res[1][1].first, LogType::kLsmDelete);
  ASSERT_EQ(batch_res[2].size(), 1U);
  EXPECT_EQ(batch_res[2][0].second, make_key("val", 0));
  EXPECT_EQ(batch_res[3], batch_res[0]);
  ASSERT_EQ(batch_res[4].size(), 1U);
  EXPECT_EQ(batch_res[4][0].second, make_key("val", kPutCount - 1));
  EXPECT_TRUE(batch_res[5].empty());

  const std::vector<std::string_view> post_q = {"bp_5_bs", "bp_0_bs", "bp_0_bs",
                                                "bp_missing_bs"};
  std::vector<size_t> post_hits(post_q.size(), 0);
  ASSERT_SUCCESS(moved_assign.ForEachPendingLsmWritesBatch(
      kBatchTree, post_q, [&](size_t idx, const LogRecord& lr) {
        EXPECT_EQ(lr.type, LogType::kLsmPut);
        EXPECT_TRUE(lr.redo_data.empty());
        ++post_hits[idx];
      }));
  EXPECT_EQ(post_hits, (std::vector<size_t>{1, 1, 1, 0}));

  const uint64_t reread_before_commit = tm_->RuntimeStats().wal_reread_bytes;
  ASSERT_SUCCESS(moved_assign.PreCommit());
  const uint64_t commit_reread =
      tm_->RuntimeStats().wal_reread_bytes - reread_before_commit;
  EXPECT_GT(commit_reread, 0U);
  EXPECT_LT(commit_reread, 350U * 1024U);
  ASSERT_SUCCESS(foreign_txn.Abort());

  Transaction verify = tm_->Begin(/*read_only=*/true);
  const auto k10_scan = DrainLsmCursor(*pm_, kTree, k10, k10, true, &verify);
  ASSERT_EQ(k10_scan.size(), 1U);
  EXPECT_EQ(k10_scan[0].second, "updated_10");
  EXPECT_TRUE(DrainLsmCursor(*pm_, kTree, k20, k20, true, &verify).empty());
  EXPECT_EQ(DrainLsmCursor(*pm_, kTree, k_last, k_last, true, &verify).size(),
            1U);
  EXPECT_EQ(
      DrainLsmCursor(*pm_, kBatchTree, "bp_7_bs", "bp_7_bs", true, &verify)
          .size(),
      1U);
  ASSERT_SUCCESS(verify.PreCommit());
}

TEST_F(TransactionP6aTest, WalRereadPendingWalStateSpillAbortRollsBackAllKeys) {
  tm_->SetWalRereadThresholdBytesForTest(128);
  constexpr page_id_t kTree = 88030;

  Transaction txn = tm_->Begin();
  for (int i = 0; i < 300; ++i) {
    ASSERT_SUCCESS(pm_->LsmInsert(txn, kTree, "ak_" + std::to_string(i),
                                  "aval_" + std::to_string(i)));
  }
  EXPECT_TRUE(txn.HasPendingWalStateForTest());
  EXPECT_GE(txn.PendingWalLsmRunsForTest(), 1U);

  ASSERT_SUCCESS(txn.Abort());

  EXPECT_FALSE(tm_->FailStopped());
  Transaction verify = tm_->Begin(/*read_only=*/true);
  EXPECT_TRUE(DrainLsmCursor(*pm_, kTree, "a", "z", true, &verify).empty());
  ASSERT_SUCCESS(verify.PreCommit());
}

TEST_F(TransactionP6aTest,
       WalRereadPendingWalStateDegradedFallbackStillSucceeds) {
  tm_->SetWalRereadThresholdBytesForTest(128);
  struct ResetGuard {
    ~ResetGuard() { ProcessMemoryBudget::Global().ResetTestKnobs(); }
  } reset_guard;

  constexpr page_id_t kTreeIo = 88040;
  Transaction io_txn = tm_->Begin();
  for (int i = 0; i < 120; ++i) {
    ASSERT_SUCCESS(pm_->LsmInsert(io_txn, kTreeIo, "ik_" + std::to_string(i),
                                  "iv_" + std::to_string(i)));
  }
  EXPECT_TRUE(io_txn.HasPendingWalStateForTest());
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(1);
  for (int i = 120; i < 140; ++i) {
    ASSERT_SUCCESS(pm_->LsmInsert(io_txn, kTreeIo, "ik_" + std::to_string(i),
                                  "iv_" + std::to_string(i)));
  }
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);

  EXPECT_TRUE(io_txn.IsPendingWalDegradedForTest());
  std::string val;
  bool del = true;
  EXPECT_TRUE(io_txn.FindPendingLsmWrite(kTreeIo, "ik_5", &val, &del));
  EXPECT_FALSE(del);
  EXPECT_EQ(val, "iv_5");
  const std::vector<std::string_view> q = {"ik_139", "ik_0", "ik_missing"};
  std::vector<size_t> hits(q.size(), 0);
  ASSERT_SUCCESS(io_txn.ForEachPendingLsmWritesBatch(
      kTreeIo, q, [&](size_t idx, const LogRecord&) { ++hits[idx]; }));
  EXPECT_EQ(hits, (std::vector<size_t>{1, 1, 0}));
  ASSERT_SUCCESS(io_txn.PreCommit());

  constexpr page_id_t kTreeForced = 88041;
  Transaction forced_txn = tm_->Begin();
  for (int i = 0; i < 200; ++i) {
    ASSERT_SUCCESS(pm_->LsmInsert(forced_txn, kTreeForced,
                                  "fk_" + std::to_string(i),
                                  "fv_" + std::to_string(i)));
  }
  ASSERT_SUCCESS(pm_->LsmUpdate(forced_txn, kTreeForced, "fk_42", "fv_new"));
  ASSERT_SUCCESS(pm_->LsmDelete(forced_txn, kTreeForced, "fk_7"));

  forced_txn.ForcePendingWalDegradedForTest();
  EXPECT_TRUE(forced_txn.IsPendingWalDegradedForTest());
  EXPECT_TRUE(forced_txn.FindPendingLsmWrite(kTreeForced, "fk_42", &val, &del));
  EXPECT_FALSE(del);
  EXPECT_EQ(val, "fv_new");
  EXPECT_TRUE(forced_txn.FindPendingLsmWrite(kTreeForced, "fk_7", &val, &del));
  EXPECT_TRUE(del);
  const std::vector<std::string_view> fq = {"fk_42", "fk_7", "fk_missing"};
  std::vector<size_t> fhits(fq.size(), 0);
  ASSERT_SUCCESS(forced_txn.ForEachPendingLsmWritesBatch(
      kTreeForced, fq, [&](size_t idx, const LogRecord&) { ++fhits[idx]; }));
  EXPECT_EQ(fhits, (std::vector<size_t>{2, 2, 0}));
  ASSERT_SUCCESS(forced_txn.PreCommit());

  Transaction verify = tm_->Begin(/*read_only=*/true);
  EXPECT_EQ(
      DrainLsmCursor(*pm_, kTreeIo, "ik_139", "ik_139", true, &verify).size(),
      1U);
  const auto fk42_scan =
      DrainLsmCursor(*pm_, kTreeForced, "fk_42", "fk_42", true, &verify);
  ASSERT_EQ(fk42_scan.size(), 1U);
  EXPECT_EQ(fk42_scan[0].second, "fv_new");
  EXPECT_TRUE(
      DrainLsmCursor(*pm_, kTreeForced, "fk_7", "fk_7", true, &verify).empty());
  ASSERT_SUCCESS(verify.PreCommit());
}

TEST_F(TransactionP6aTest,
       SpillableWriteSetHandlesManyIntentsOnCommitAndAbort) {
  tm_->SetWriteSetSpillThresholdForTest(64);
  const size_t prev_limit = ProcessMemoryBudget::Global().Limit();
  const size_t prev_storage = ProcessMemoryBudget::Global().StoragePoolLimit();
  const size_t prev_columnar =
      ProcessMemoryBudget::Global().ColumnarPoolLimit();
  struct BudgetGuard {
    size_t limit;
    size_t storage;
    size_t columnar;
    BudgetGuard(size_t lim, size_t stor, size_t col)
        : limit(lim), storage(stor), columnar(col) {}
    BudgetGuard(const BudgetGuard&) = delete;
    BudgetGuard& operator=(const BudgetGuard&) = delete;
    BudgetGuard(BudgetGuard&&) = delete;
    BudgetGuard& operator=(BudgetGuard&&) = delete;
    ~BudgetGuard() {
      ProcessMemoryBudget::Global().ResetForTest(limit, storage, columnar);
    }
  } guard{prev_limit, prev_storage, prev_columnar};
  ProcessMemoryBudget::Global().ResetForTest(size_t{2} << 20, size_t{512} << 10,
                                             size_t{256} << 10);

  constexpr size_t kRows = 2500;
  std::vector<RowPosition> positions;
  positions.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    positions.emplace_back(static_cast<page_id_t>(10 + (i / 64)),
                           static_cast<slot_t>(i % 64));
  }

  // 1) Acquire >2500 write intents, spill write_set_ to SpillStore, release a
  // few intents, check HasWriteSet accuracy, then PreCommit.
  {
    Transaction writer = tm_->Begin();
    for (size_t i = 0; i < kRows; ++i) {
      ASSERT_TRUE(writer.AddWriteSet(positions[i], "before"));
      EXPECT_EQ(writer.RegisterVersionWrite(positions[i], "before", "after"),
                Status::kSuccess);
    }
    EXPECT_TRUE(writer.IsWriteSetDiskSpilled());
    // Re-checking existing and missing entries in spilled mode is exact.
    EXPECT_TRUE(writer.HasWriteSet(positions[0]));
    EXPECT_TRUE(writer.HasWriteSet(positions[kRows - 1]));
    EXPECT_FALSE(writer.HasWriteSet(RowPosition(99999, 0)));

    // Duplicate insert of held position succeeds without failing.
    EXPECT_TRUE(writer.AddWriteSet(positions[42]));

    ASSERT_SUCCESS(writer.PreCommit());
  }
  const TransactionRuntimeStats s1 = tm_->RuntimeStats();
  EXPECT_GE(s1.write_set_spills, 1U);
  EXPECT_GT(s1.write_set_spilled_bytes, 0U);

  // Verify every committed version is visible to a subsequent reader.
  Transaction reader = tm_->Begin(/*read_only=*/true);
  for (size_t i = 0; i < kRows; ++i) {
    ASSERT_SUCCESS_AND_EQ(
        tm_->ReadVersion(reader, positions[i], std::string_view("after")),
        std::optional<std::string>("after"));
  }
  ASSERT_SUCCESS(reader.PreCommit());

  // 2) Second spilled write_set_ aborts and releases every write intent so a
  // fresh writer can immediately acquire them without conflict.
  {
    Transaction aborted = tm_->Begin();
    for (size_t i = 0; i < kRows; ++i) {
      ASSERT_TRUE(aborted.AddWriteSet(positions[i], "after"));
      EXPECT_EQ(aborted.RegisterVersionWrite(positions[i], "after", "aborted"),
                Status::kSuccess);
    }
    EXPECT_TRUE(aborted.IsWriteSetDiskSpilled());
    ASSERT_SUCCESS(aborted.Abort());
  }
  {
    Transaction follower = tm_->Begin();
    EXPECT_TRUE(follower.TryAddWriteSet(positions[0]));
    EXPECT_TRUE(follower.TryAddWriteSet(positions[kRows - 1]));
    ASSERT_SUCCESS(follower.Abort());
  }
}

TEST_F(TransactionP6aTest, DiagnosticReadSetRemainsBounded) {
  Transaction txn = tm_->Begin(/*read_only=*/true);
  for (int i = 0; i < 4000; ++i) {
    EXPECT_TRUE(txn.AddReadSet(RowPosition(1, static_cast<slot_t>(i))));
  }
  std::ostringstream oss;
  oss << txn;
  EXPECT_NE(oss.str().find("read_set=4000"), std::string::npos);
  ASSERT_SUCCESS(txn.PreCommit());
}

TEST_F(TransactionP6aTest, ConcurrentVersionSpillPreservesCommittedPayloads) {
  tm_->SetVersionSpillThresholdBytesForTest(512);
  constexpr size_t kRows = 64;
  const std::string before(512, 'a');
  const std::string after(512, 'b');
  auto pin = tm_->Begin(/*read_only=*/true);
  std::barrier start(2);
  {
    const auto write_rows = [&](page_id_t first_page) {
      start.arrive_and_wait();
      auto txn = tm_->Begin();
      for (size_t i = 0; i < kRows; ++i) {
        const RowPosition rp(first_page + i, 0);
        ASSERT_TRUE(txn.AddWriteSet(rp, before));
        EXPECT_EQ(txn.RegisterVersionWrite(rp, before, after),
                  Status::kSuccess);
      }
      ASSERT_SUCCESS(txn.PreCommit());
    };
    std::jthread first(write_rows, 1000);
    std::jthread second(write_rows, 1256);
  }
  EXPECT_GT(tm_->RuntimeStats().version_spills, 0U);
  auto latest = tm_->Begin(/*read_only=*/true);
  for (page_id_t first_page : {1000, 1256}) {
    for (size_t i = 0; i < kRows; ++i) {
      const RowPosition rp(first_page + i, 0);
      ASSERT_SUCCESS_AND_EQ(tm_->ReadVersion(pin, rp, after),
                            std::optional<std::string>(before));
      ASSERT_SUCCESS_AND_EQ(tm_->ReadVersion(latest, rp, after),
                            std::optional<std::string>(after));
    }
  }
  ASSERT_SUCCESS(latest.PreCommit());
  ASSERT_SUCCESS(pin.PreCommit());
}

TEST_F(TransactionP6aTest, ColdMvccVersionPayloadsSpillAndReadAcrossSnapshots) {
  tm_->SetVersionSpillThresholdBytesForTest(512);
  constexpr int kRows = 32;
  std::vector<RowPosition> rps;
  rps.reserve(kRows);
  for (int i = 0; i < kRows; ++i) {
    rps.emplace_back(200 + (i / 8), static_cast<slot_t>(i % 8));
  }

  auto make_payload = [](char tag, int row) {
    return std::string(512, tag) + "-" + std::to_string(row);
  };

  // Initial committed version v1 (keeps before-image v0 on first mutation).
  {
    Transaction t = tm_->Begin();
    for (size_t i = 0; i < static_cast<size_t>(kRows); ++i) {
      const std::string v0 = make_payload('A', static_cast<int>(i));
      const std::string v1 = make_payload('B', static_cast<int>(i));
      ASSERT_TRUE(t.AddWriteSet(rps[i], v0));
      EXPECT_EQ(t.RegisterVersionWrite(rps[i], v0, v1), Status::kSuccess);
    }
    ASSERT_SUCCESS(t.PreCommit());
  }

  Transaction snap_v1 = tm_->Begin(/*read_only=*/true);

  // Overwrite v1 -> v2 -> v3 while snap_v1 pins history in version chains.
  for (char ver : {'C', 'D'}) {
    Transaction t = tm_->Begin();
    for (size_t i = 0; i < static_cast<size_t>(kRows); ++i) {
      const std::string prev =
          make_payload(static_cast<char>(ver - 1), static_cast<int>(i));
      const std::string next = make_payload(ver, static_cast<int>(i));
      ASSERT_TRUE(t.AddWriteSet(rps[i], prev));
      EXPECT_EQ(t.RegisterVersionWrite(rps[i], prev, next), Status::kSuccess);
    }
    ASSERT_SUCCESS(t.PreCommit());
  }

  const TransactionRuntimeStats stats = tm_->RuntimeStats();
  EXPECT_GT(stats.version_spills, 0U);
  EXPECT_GT(stats.version_spill_bytes, 0U);
  EXPECT_LE(stats.version_payload_resident_bytes, 1024U);

  // Verify snapshot read (v1) and latest read (v3) recover exact spilled bytes.
  Transaction reader_latest = tm_->Begin(/*read_only=*/true);
  for (size_t i = 0; i < static_cast<size_t>(kRows); ++i) {
    ASSERT_SUCCESS_AND_EQ(
        tm_->ReadVersion(snap_v1, rps[i], std::string_view("phys")),
        std::optional<std::string>(make_payload('B', static_cast<int>(i))));
    ASSERT_SUCCESS_AND_EQ(
        tm_->ReadVersion(reader_latest, rps[i], std::string_view("phys")),
        std::optional<std::string>(make_payload('D', static_cast<int>(i))));
    ASSERT_SUCCESS_AND_EQ(
        tm_->ReadLatestVersion(reader_latest, rps[i], std::string_view("phys")),
        std::optional<std::string>(make_payload('D', static_cast<int>(i))));
  }
  ASSERT_SUCCESS(reader_latest.PreCommit());
  ASSERT_SUCCESS(snap_v1.PreCommit());

  // Once snapshots finish and GC collects chains, resident payload bytes -> 0.
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (tm_->RuntimeStats().version_chains != 0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_EQ(tm_->RuntimeStats().version_chains, 0U);
  EXPECT_EQ(tm_->RuntimeStats().version_payload_resident_bytes, 0U);
}

TEST_F(TransactionP6aTest,
       UncommittedStagedSpillsAbortAndIoFailurePropagatesCleanly) {
  tm_->SetVersionSpillThresholdBytesForTest(512);
  constexpr int kRows = 20;
  std::vector<RowPosition> rps;
  rps.reserve(kRows);
  for (int i = 0; i < kRows; ++i) {
    rps.emplace_back(300, static_cast<slot_t>(i));
  }

  {
    Transaction writer = tm_->Begin();
    for (size_t i = 0; i < static_cast<size_t>(kRows); ++i) {
      const std::string before = std::string(512, 'X') + std::to_string(i);
      const std::string after = std::string(512, 'Y') + std::to_string(i);
      ASSERT_TRUE(writer.AddWriteSet(rps[i], before));
      EXPECT_EQ(writer.RegisterVersionWrite(rps[i], before, after),
                Status::kSuccess);
    }
    const TransactionRuntimeStats stats = tm_->RuntimeStats();
    EXPECT_GT(stats.version_spills, 0U);
    EXPECT_LE(stats.version_payload_resident_bytes, 1024U);

    // Writer sees its own staged values even after spill.
    for (size_t i = 0; i < static_cast<size_t>(kRows); ++i) {
      const std::string after = std::string(512, 'Y') + std::to_string(i);
      ASSERT_SUCCESS_AND_EQ(
          tm_->ReadVersion(writer, rps[i], std::string_view("phys")),
          std::optional<std::string>(after));
    }

    // Injected spill read I/O failure propagates cleanly as an error Status.
    ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(1);
    auto io_fail = tm_->ReadVersion(writer, rps[0], std::string_view("phys"));
    EXPECT_NE(io_fail.GetStatus(), Status::kSuccess);
    ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(0);

    ASSERT_SUCCESS(writer.Abort());
  }

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (tm_->RuntimeStats().version_chains != 0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_EQ(tm_->RuntimeStats().version_payload_resident_bytes, 0U);
}

TEST_F(TransactionP6aTest,
       StatementTimeoutAndGcPinWarningFireDeterministically) {
  struct TimeoutGuard {
    TimeoutGuard() = default;
    TimeoutGuard(const TimeoutGuard&) = delete;
    TimeoutGuard& operator=(const TimeoutGuard&) = delete;
    TimeoutGuard(TimeoutGuard&&) = delete;
    TimeoutGuard& operator=(TimeoutGuard&&) = delete;
    ~TimeoutGuard() {
      Transaction::SetDefaultStatementTimeoutForTest(
          std::chrono::milliseconds(-1));
    }
  } guard;

  Transaction::SetDefaultStatementTimeoutForTest(std::chrono::milliseconds(15));
  {
    Transaction timed = tm_->Begin(/*read_only=*/true);
    timed.BeginStatementTimer();
    EXPECT_TRUE(timed.HasStatementTimeout());
    EXPECT_EQ(timed.CheckStatementTimeout(), Status::kSuccess);
    std::this_thread::sleep_for(std::chrono::milliseconds(25));
    const Status expired = timed.CheckStatementTimeout();
    // A statement timeout cancels the query (SQLSTATE 57014).
    EXPECT_EQ(expired.GetCode(), StatusCode::kQueryCanceled);
    EXPECT_NE(expired.GetMessage().find("timeout"), std::string::npos);

    timed.SetStatementTimeout(std::chrono::milliseconds(0));
    EXPECT_FALSE(timed.HasStatementTimeout());
    EXPECT_EQ(timed.CheckStatementTimeout(), Status::kSuccess);
    ASSERT_SUCCESS(timed.PreCommit());
  }
  Transaction::SetDefaultStatementTimeoutForTest(std::chrono::milliseconds(-1));

  // Verify rate-limited GC pin warning fires when an old snapshot pins chains.
  tm_->SetGcPinWarnThresholdsForTest(/*chain_limit=*/4, /*age_commits=*/8);
  Transaction blocker = tm_->Begin(/*read_only=*/true);
  for (int i = 0; i < 10; ++i) {
    Transaction w = tm_->Begin();
    const RowPosition rp(500, static_cast<slot_t>(i));
    ASSERT_TRUE(w.AddWriteSet(rp, "v0"));
    EXPECT_EQ(w.RegisterVersionWrite(rp, "v0", "v1"), Status::kSuccess);
    ASSERT_SUCCESS(w.PreCommit());
  }
  const auto warn_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (tm_->GcPinWarnCountForTest() == 0 &&
         std::chrono::steady_clock::now() < warn_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_GE(tm_->GcPinWarnCountForTest(), 1U);
  ASSERT_SUCCESS(blocker.PreCommit());
}

TEST_F(TransactionP6aTest,
       WriteSetSpillIoFailurePreservesStatusWithoutMaskingAsConflict) {
  tm_->SetWriteSetSpillThresholdForTest(64);
  struct
      InjectResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions):
                          // scope-owned cleanup.
    ~InjectResetGuard() { ProcessMemoryBudget::Global().ResetTestKnobs(); }
  } guard;

  Transaction writer = tm_->Begin();
  ProcessMemoryBudget::Global().SetTestSpillIoFailCountdown(1);
  bool failed = false;
  for (size_t i = 0; i < 2000; ++i) {
    const RowPosition rp(static_cast<page_id_t>(700 + (i / 64)),
                         static_cast<slot_t>(i % 64));
    if (!writer.TryAddWriteSet(rp)) {
      failed = true;
      break;
    }
  }
  ASSERT_TRUE(failed);
  EXPECT_EQ(writer.LastWriteSetFailureStatus().GetCode(), StatusCode::kIOError);
  // A transient write-set spill failure must not permanently poison an active
  // transaction whose invariants remain intact.
  EXPECT_FALSE(writer.IsFailed());
  ASSERT_SUCCESS(writer.Abort());
}

TEST_F(TransactionP6aTest,
       WriteSetSpillBufferChargeFailureKeepsIntentsReleaseable) {
  tm_->SetWriteSetSpillThresholdForTest(64);
  // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) guard type is
  // non-copyable by design
  struct
      InjectResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions):
                          // scope-owned cleanup.
    ~InjectResetGuard() { ProcessMemoryBudget::Global().ResetTestKnobs(); }
  } guard;

  constexpr size_t kRows = 64;
  std::vector<RowPosition> rows;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    rows.emplace_back(static_cast<page_id_t>(800), static_cast<slot_t>(i));
  }

  Transaction writer = tm_->Begin();
  for (const RowPosition& rp : rows) {
    ASSERT_TRUE(writer.AddWriteSet(rp, "before"));
  }
  ASSERT_FALSE(writer.IsWriteSetDiskSpilled());
  auto staged_count = [&]() {
    size_t count = 0;
    for (const RowPosition& rp : rows) {
      count += writer.HasWriteSet(rp) ? 1U : 0U;
    }
    return count;
  };
  ASSERT_EQ(staged_count(), kRows);

  // The one-shot injection lands on the spill-buffer charge inside
  // transition_to_disk. The already staged in-memory entries (and the write
  // intents they track) must survive the failed spill transition intact.
  ProcessMemoryBudget::Global().SetTestMemoryFailCountdown(1);
  const RowPosition extra(800, static_cast<slot_t>(kRows));
  EXPECT_FALSE(writer.TryAddWriteSet(extra));
  EXPECT_EQ(writer.LastWriteSetFailureStatus().GetCode(),
            StatusCode::kMemoryLimitExceeded);
  EXPECT_FALSE(writer.IsWriteSetDiskSpilled());
  EXPECT_EQ(staged_count(), kRows);
  for (const RowPosition& rp : rows) {
    EXPECT_TRUE(writer.HasWriteSet(rp));
  }

  // Every original intent is still held: no contender can take one, and all
  // of them become available again once the writer aborts.
  {
    Transaction contender = tm_->Begin();
    for (const RowPosition& rp : rows) {
      EXPECT_FALSE(contender.TryAddWriteSet(rp));
    }
    ASSERT_SUCCESS(contender.Abort());
  }
  ASSERT_SUCCESS(writer.Abort());
  for (const RowPosition& rp : rows) {
    Transaction after = tm_->Begin();
    EXPECT_TRUE(after.TryAddWriteSet(rp));
    ASSERT_SUCCESS(after.Abort());
  }
}

// Lean proof:
// lean/TinylambOpt/ResearchProofs/RestartRaces/Goal_Concurrency_CycleInstant.lean
TEST(TransactionCycleInstantTest, SimultaneousWaitCycleCriterion) {
  using W = TransactionManager::WaitEdgeWindow;
  EXPECT_FALSE(TransactionManager::IsSimultaneousWaitCycle({}));
  EXPECT_TRUE(TransactionManager::IsSimultaneousWaitCycle({W{1, 5}, W{3, 7}}));
  EXPECT_TRUE(
      TransactionManager::IsSimultaneousWaitCycle({W{1, 4}, W{4, 9}, W{2, 4}}));
  EXPECT_FALSE(TransactionManager::IsSimultaneousWaitCycle({W{1, 3}, W{4, 5}}));
  EXPECT_FALSE(TransactionManager::IsSimultaneousWaitCycle(
      {W{1, 10}, W{2, 5}, W{6, 9}}));
}

TEST(TransactionGcWakeupTest, FenceReleasesOnlyAtOrAboveWatermark) {
  constexpr uint64_t kMaxU64 = std::numeric_limits<uint64_t>::max();
  const std::vector<mvcc::GcVersionStamp> one_version = {{.ts = 4, .lsn = 100}};
  EXPECT_FALSE(
      mvcc::IsGcChainWakeupDue(one_version, /*pending=*/false, kMaxU64, 99));
  mvcc::GcSweepWakeupFence fence;
  fence.Observe(one_version, /*pending=*/false);
  EXPECT_FALSE(fence.MayReleaseAt(kMaxU64, 99));
  EXPECT_TRUE(fence.MayReleaseAt(kMaxU64, 100));

  mvcc::GcSweepWakeupFence endpoint_fence;
  endpoint_fence.ObserveEndpoints(std::nullopt, one_version.back(),
                                  /*pending=*/false);
  EXPECT_FALSE(endpoint_fence.MayReleaseAt(kMaxU64, 99));
  EXPECT_TRUE(endpoint_fence.MayReleaseAt(kMaxU64, 100));
}

TEST_F(TransactionTest, ReadVersionCacheBoundedByBytesForWideRows) {
  constexpr size_t kRowCount = 256;
  constexpr size_t kPayloadBytes = 32ULL << 10;  // 32 KiB per row (8 MiB total)

  // Stage wide rows inside a single read-write transaction and read them back
  // repeatedly: the retired view pool must stay bounded by bytes, not just
  // entry count, while keeping the most recent views valid.
  Transaction writer = tm_->Begin();
  for (size_t i = 0; i < kRowCount; ++i) {
    const RowPosition rp(900, static_cast<slot_t>(i));
    std::string payload(kPayloadBytes, static_cast<char>('a' + (i % 26)));
    ASSERT_TRUE(writer.AddWriteSet(rp));
    EXPECT_EQ(writer.RegisterVersionWrite(rp, std::nullopt, payload),
              Status::kSuccess);
  }
  for (size_t i = 0; i < kRowCount; ++i) {
    const RowPosition rp(900, static_cast<slot_t>(i));
    auto res = writer.ReadVersion(rp, std::nullopt);
    ASSERT_TRUE(res.HasValue()) << res.GetStatus();
    ASSERT_EQ(res.Value().size(), kPayloadBytes);
    EXPECT_EQ(res.Value()[0], static_cast<char>('a' + (i % 26)));
  }
  EXPECT_LE(writer.VersionReadCacheBytesForTest(), 2ULL << 20);
  ASSERT_SUCCESS(writer.PreCommit());

  // Also verify read-only snapshot reads across the same wide rows stay
  // bounded across both the live cache and the retired keep-alive pool.
  Transaction reader = tm_->Begin(/*read_only=*/true);
  for (size_t i = 0; i < kRowCount; ++i) {
    const RowPosition rp(900, static_cast<slot_t>(i));
    auto res = reader.ReadVersion(rp, std::nullopt);
    ASSERT_TRUE(res.HasValue()) << res.GetStatus();
    ASSERT_EQ(res.Value().size(), kPayloadBytes);
    EXPECT_EQ(res.Value()[0], static_cast<char>('a' + (i % 26)));
  }
  EXPECT_LE(reader.VersionReadCacheBytesForTest(), 3ULL << 20);
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(TransactionTest, CatalogCommitCallbackDoesNotCopyCallableOnNotify) {
  struct ThrowingOnCopyCallback {
    std::shared_ptr<bool> arm_throw;
    std::shared_ptr<std::atomic<int>> invocations;

    ThrowingOnCopyCallback(std::shared_ptr<bool> arm,
                           std::shared_ptr<std::atomic<int>> count)
        : arm_throw(std::move(arm)), invocations(std::move(count)) {}
    ThrowingOnCopyCallback(const ThrowingOnCopyCallback& other)
        : arm_throw(other.arm_throw), invocations(other.invocations) {
      if (arm_throw && *arm_throw) {
        throw std::runtime_error("unexpected callback copy during notify");
      }
    }
    ThrowingOnCopyCallback(ThrowingOnCopyCallback&&) noexcept = default;
    ThrowingOnCopyCallback& operator=(const ThrowingOnCopyCallback&) = default;
    ThrowingOnCopyCallback& operator=(ThrowingOnCopyCallback&&) noexcept =
        default;
    ~ThrowingOnCopyCallback() = default;

    void operator()(uint64_t /*commit_ts*/) const {
      invocations->fetch_add(1, std::memory_order_relaxed);
    }
  };

  auto arm_throw = std::make_shared<bool>(false);
  auto invocations = std::make_shared<std::atomic<int>>(0);
  tm_->SetCatalogCommitCallback(ThrowingOnCopyCallback(arm_throw, invocations));
  *arm_throw = true;

  Transaction txn = tm_->Begin();
  txn.MarkCatalogDirty();
  ASSERT_SUCCESS(txn.PreCommit());

  EXPECT_EQ(invocations->load(std::memory_order_relaxed), 1);
  tm_->SetCatalogCommitCallback({});
}

TEST_F(TransactionTest, CatalogOnlyCommitAdvancesCatalogCommitTimestamp) {
  std::atomic<uint64_t> notified_ts{0};
  tm_->SetCatalogCommitCallback([&](uint64_t commit_ts) {
    notified_ts.store(commit_ts, std::memory_order_release);
  });

  Transaction before = tm_->Begin(/*read_only=*/true);
  const uint64_t before_snapshot = before.SnapshotTimestamp();
  ASSERT_SUCCESS(before.PreCommit());

  Transaction ddl_txn = tm_->Begin();
  ddl_txn.MarkCatalogDirty();
  ASSERT_SUCCESS(ddl_txn.PreCommit());

  const uint64_t catalog_ts = notified_ts.load(std::memory_order_acquire);
  EXPECT_GT(catalog_ts, before_snapshot);

  Transaction after = tm_->Begin(/*read_only=*/true);
  EXPECT_GE(after.SnapshotTimestamp(), catalog_ts);
  ASSERT_SUCCESS(after.PreCommit());

  tm_->SetCatalogCommitCallback({});
}

TEST_F(TransactionTest,
       NoCommitRecordPreCommitReleasesLayoutGuardBeforeDurableWait) {
  std::mutex hook_mu;
  std::condition_variable hook_cv;
  bool sync_entered = false;
  bool allow_sync = false;
  const ScopeExit hook_guard([] { Logger::SetBeforeSyncHookForTest({}); });
  Logger::SetBeforeSyncHookForTest([&](int /*fd*/) {
    std::unique_lock lk(hook_mu);
    sync_entered = true;
    hook_cv.notify_all();
    hook_cv.wait(lk, [&]() { return allow_sync; });
    return 0;
  });

  auto inc = std::make_shared<TableIncarnation>();
  ASSIGN_OR_ASSERT_FAIL(
      lsn_t, dep_lsn,
      l_->AddLog(LogRecord::BeginCheckpointLogRecord().Serialize()));
  const lsn_t target_lsn = l_->BufferedLSN();
  ASSERT_GT(target_lsn, dep_lsn);

  Status ddl_status = Status::kRuntimeError;
  std::thread ddl_thread([&]() {
    Transaction ddl_txn = tm_->Begin();
    ddl_txn.AddLiveIncarnationCheck(inc);
    ddl_txn.RecordDurabilityDependence(target_lsn);
    ddl_status = ddl_txn.PreCommit();
  });

  {
    std::unique_lock lk(hook_mu);
    ASSERT_TRUE(hook_cv.wait_for(lk, std::chrono::seconds(5),
                                 [&]() { return sync_entered; }));
  }

  // While ddl_thread is parked inside WaitForWalDurable(target_lsn), a
  // concurrent DML PreCommit needing the shared layout_commit_mu_ guard must
  // not block behind it.
  Transaction dml_txn = tm_->Begin();
  dml_txn.NoteMutatedTableIncarnation(inc);
  EXPECT_EQ(dml_txn.PreCommit(), Status::kSuccess);

  {
    std::scoped_lock lk(hook_mu);
    allow_sync = true;
  }
  hook_cv.notify_all();
  ddl_thread.join();

  EXPECT_EQ(ddl_status, Status::kSuccess);
}

TEST_F(TransactionTest, BisectMode5KeepsDiscountOnAndDisablesDrainRetry) {
  const ScopedEnvVar mode("TINYLAMB_DISABLE_INDEX_RESERVATION", "5");
  ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_DISABLE_INDEX_RESERVATION",
                                         "5", true),
            0);
  ASSERT_EQ(TransactionManager::ReservationBisectMode(), 5);

  Transaction owner = tm_->Begin();
  Transaction waiter = tm_->Begin();
  ASSERT_SUCCESS(owner.ReserveIndexUndoBytes(132, 64));

  // Mode 5 keeps admission discount ON.
  EXPECT_EQ(waiter.IndexUndoReservedBytes(132), 64U);
  EXPECT_EQ(owner.IndexUndoReservedBytes(132), 0U);

  // Mode 5 disables tree-level drain wait/retry: fails immediately without
  // sleeping for the 5-second budget.
  const auto started = std::chrono::steady_clock::now();
  const Status drained =
      waiter.WaitAllIndexReservationsDrain(std::chrono::seconds(5));
  const auto elapsed = std::chrono::steady_clock::now() - started;

  EXPECT_EQ(drained.GetCode(), StatusCode::kConflicts);
  EXPECT_LT(elapsed, std::chrono::seconds(1));

  ASSERT_SUCCESS(owner.Abort());
  EXPECT_EQ(waiter.WaitAllIndexReservationsDrain(std::chrono::seconds(5)),
            Status::kSuccess);
  ASSERT_SUCCESS(waiter.Abort());
}

TEST_F(TransactionTest,
       TransactionWriteSetPackedSpillRoundTripPreservesHighBits) {
  auto store = std::make_shared<SpillStore>();
  TransactionWriteSet ws;
  std::vector<RowPosition> expected;
  constexpr size_t kCount = 1500;
  expected.reserve(kCount);
  uint64_t total_spilled_bytes = 0;
  size_t initial_spills = 0;

  for (size_t i = 0; i < kCount; ++i) {
    const RowPosition rp(0x1020304050600000ULL + static_cast<page_id_t>(i),
                         static_cast<slot_t>(0xA000U + (i % 500U)));
    expected.push_back(rp);
    uint64_t spilled_now = 0;
    bool initial_now = false;
    Status err = Status::kSuccess;
    ASSERT_TRUE(ws.TryInsert(rp, store, /*max_in_memory_entries=*/16,
                             &spilled_now, &initial_now, &err))
        << err;
    total_spilled_bytes += spilled_now;
    if (initial_now) {
      ++initial_spills;
    }
  }
  EXPECT_EQ(initial_spills, 1U);
  EXPECT_TRUE(ws.IsDiskSpilled());
  EXPECT_GT(total_spilled_bytes, 0U);
  EXPECT_EQ(total_spilled_bytes % RowPosition::Size(), 0U);
  EXPECT_EQ(total_spilled_bytes, (16U + 1024U) * RowPosition::Size());

  std::vector<RowPosition> got;
  got.reserve(kCount);
  ASSERT_SUCCESS(ws.ForEach([&](const RowPosition& rp) {
    got.push_back(rp);
    return Status::kSuccess;
  }));

  auto by_pos = [](const RowPosition& a, const RowPosition& b) {
    return std::tie(a.page_id, a.slot) < std::tie(b.page_id, b.slot);
  };
  std::sort(got.begin(), got.end(), by_pos);
  std::sort(expected.begin(), expected.end(), by_pos);
  ASSERT_EQ(got.size(), expected.size());
  EXPECT_EQ(got, expected);
}

TEST_F(TransactionTest,
       TransactionCancelMarksQueryCanceledAndPropagatesAcrossMoves) {
  Transaction first = tm_->Begin(/*read_only=*/true);
  EXPECT_FALSE(first.IsCanceled());
  EXPECT_EQ(first.CheckStatementTimeout(), Status::kSuccess);
  auto sig = first.CancelSignal();
  ASSERT_NE(sig, nullptr);
  EXPECT_FALSE(sig->load(std::memory_order_acquire));

  Transaction second(std::move(first));
  Transaction third = tm_->Begin(/*read_only=*/true);
  third = std::move(second);
  EXPECT_FALSE(third.IsCanceled());
  EXPECT_EQ(Transaction::ThreadStatementCancelFlag(), nullptr);

  {
    Transaction::ScopedThreadStatementDeadline scope(0, sig.get());
    EXPECT_EQ(Transaction::CheckThreadStatementTimeout(), Status::kSuccess);
    third.Cancel();
    EXPECT_EQ(Transaction::CheckThreadStatementTimeout().GetCode(),
              StatusCode::kQueryCanceled);
  }

  EXPECT_EQ(Transaction::ThreadStatementCancelFlag(), nullptr);
  EXPECT_TRUE(third.IsCanceled());
  EXPECT_TRUE(sig->load(std::memory_order_acquire));
  EXPECT_TRUE(third.HasStatementTimeout());
  EXPECT_EQ(third.CheckStatementTimeout().GetCode(),
            StatusCode::kQueryCanceled);
  third.BeginStatementTimer();
  EXPECT_TRUE(third.HasStatementTimeout());
  EXPECT_EQ(third.CheckStatementTimeout().GetCode(),
            StatusCode::kQueryCanceled);
  ASSERT_SUCCESS(third.Abort());
}

TEST_F(TransactionTest,
       TransactionAppendLogBatchesStagingChargeAcrossSmallRecords) {
  struct ResetKnob {  // NOLINT(cppcoreguidelines-special-member-functions):
                      // scope-owned cleanup.
    ~ResetKnob() {
      ProcessMemoryBudget::Global().SetTestMemoryFailCountdown(0);
    }
  } reset;
  Transaction txn = tm_->Begin();
  const std::string img(96, 'w');

  for (int i = 0; i < 300; ++i) {
    ASSERT_TRUE(txn.InsertLog(10, static_cast<slot_t>(i), img).HasValue());
  }
  EXPECT_TRUE(txn.HasLogRecord());

  Transaction failing = tm_->Begin();
  ProcessMemoryBudget::Global().SetTestMemoryFailCountdown(1);
  EXPECT_EQ(failing.InsertLog(11, 0, img).GetStatus().GetCode(),
            StatusCode::kMemoryLimitExceeded);
  EXPECT_FALSE(failing.HasLogRecord());
  ASSERT_SUCCESS(txn.PreCommit());
  ASSERT_SUCCESS(failing.Abort());
}

TEST_F(TransactionP6aTest,
       SpilledVersionSegmentsDropCleanlyOnGcAndAbortOutsideShardLocks) {
  tm_->SetVersionSpillThresholdBytesForTest(256);
  constexpr size_t kRows = 64;
  const std::string v0(512, '0');
  const std::string v1(512, '1');
  const std::string v2(512, '2');
  const std::string v3(512, '3');

  {
    Transaction t1 = tm_->Begin();
    for (size_t i = 0; i < kRows; ++i) {
      const RowPosition rp(500 + static_cast<page_id_t>(i), 0);
      ASSERT_TRUE(t1.AddWriteSet(rp, v0));
      ASSERT_SUCCESS(t1.RegisterVersionWrite(rp, v0, v1));
    }
    ASSERT_SUCCESS(t1.PreCommit());
  }
  {
    Transaction t2 = tm_->Begin();
    for (size_t i = 0; i < kRows; ++i) {
      const RowPosition rp(500 + static_cast<page_id_t>(i), 0);
      ASSERT_TRUE(t2.AddWriteSet(rp, v1));
      ASSERT_SUCCESS(t2.RegisterVersionWrite(rp, v1, v2));
    }
    ASSERT_SUCCESS(t2.PreCommit());
  }
  {
    Transaction aborted = tm_->Begin();
    for (size_t i = 0; i < kRows; ++i) {
      const RowPosition rp(600 + static_cast<page_id_t>(i), 0);
      ASSERT_TRUE(aborted.AddWriteSet(rp, v0));
      ASSERT_SUCCESS(aborted.RegisterVersionWrite(rp, v0, v3));
    }
    ASSERT_SUCCESS(aborted.Abort());
  }

  ASSERT_GT(tm_->RuntimeStats().version_spills, 0U);
  ASSERT_SUCCESS(logger_->WaitForDurable(logger_->BufferedLSN()));
  tm_->SweepCommittedVersionChains();

  EXPECT_EQ(tm_->RuntimeStats().version_chains, 0U);
  Transaction verify = tm_->Begin(/*read_only=*/true);
  for (size_t i = 0; i < kRows; ++i) {
    const RowPosition rp(500 + static_cast<page_id_t>(i), 0);
    EXPECT_FALSE(tm_->HasVersionChain(rp));
    ASSERT_SUCCESS_AND_EQ(tm_->ReadVersion(verify, rp, v2),
                          std::optional<std::string>(std::nullopt));
  }
  ASSERT_SUCCESS(verify.PreCommit());
}

}  // namespace

}  // namespace tinylamb
