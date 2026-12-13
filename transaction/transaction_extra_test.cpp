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

#include <atomic>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "gtest/gtest.h"
#include "index/index.hpp"
#include "index/index_schema.hpp"
#include "page/row_page.hpp"
#include "page/row_position.hpp"
#include "recovery/logger.hpp"
#include "table/iterator.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "transaction/transaction_manager.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

int64_t IntValue(const Value& v) {
  return v.type == ValueType::kInt64 ? v.value.int_value : 0;
}

TEST(IndexReservationTest, NoWaitPolicyDoesNotParkBehindAnotherSession) {
  const std::string path = "reservation_nowait-" + RandomString();
  auto database = Database::Create(path).MoveValue();
  ASSERT_NE(database, nullptr);
  {
    database->SetDeadlockPolicy(TransactionManager::DeadlockPolicy::kNoWait);
    auto owner = database->BeginContext();
    auto waiter = database->BeginContext();
    // A reservation without a physical mutation isolates admission from WAL
    // and row-intent waits. It must remain reserved after a failed drain.
    constexpr page_id_t page = 42;
    ASSERT_SUCCESS(owner.txn_.ReserveIndexUndoBytes(page, 128));
    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(
        waiter.txn_.WaitAllIndexReservationsDrain(std::chrono::seconds(2)),
        Status::kConflicts);
    EXPECT_EQ(waiter.txn_.WaitIndexReservationsDrain(page), Status::kConflicts);
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(500));
    EXPECT_EQ(waiter.txn_.IndexUndoReservedBytes(page), 128U);
    EXPECT_EQ(owner.txn_.WaitAllIndexReservationsDrain(), Status::kSuccess);
    ASSERT_EQ(owner.PreCommit(), Status::kSuccess);
    EXPECT_EQ(waiter.txn_.WaitAllIndexReservationsDrain(), Status::kSuccess);
    EXPECT_EQ(waiter.txn_.IndexUndoReservedBytes(page), 0U);
  }
  database->DeleteAll();
}

TEST(IndexReservationTest, ForeignOwnerSummaryTracksRepeatedAndSharedPages) {
  const std::string path = "reservation_summary-" + RandomString();
  auto database = Database::Create(path).MoveValue();
  ASSERT_NE(database, nullptr);
  {
    auto owner = database->BeginContext();
    auto other = database->BeginContext();
    auto observer = database->BeginReadOnlyContext();
    // Cover every shard and many entries belonging only to one owner.
    for (page_id_t page = 1; page <= 4097; ++page) {
      ASSERT_SUCCESS(owner.txn_.ReserveIndexUndoBytes(page, 32));
      ASSERT_SUCCESS(owner.txn_.ReserveIndexUndoBytes(page, 64));
    }
    EXPECT_FALSE(owner.txn_.HasForeignIndexReservations());
    EXPECT_TRUE(other.txn_.HasForeignIndexReservations());
    EXPECT_TRUE(observer.txn_.HasForeignIndexReservations());
    ASSERT_SUCCESS(other.txn_.ReserveIndexUndoBytes(1, 128));
    ASSERT_SUCCESS(other.txn_.ReserveIndexUndoBytes(1, 256));
    ASSERT_SUCCESS(other.txn_.ReserveIndexUndoBytes(4098, 128));
    EXPECT_TRUE(owner.txn_.HasForeignIndexReservations());
    EXPECT_TRUE(other.txn_.HasForeignIndexReservations());
    EXPECT_EQ(owner.txn_.IndexUndoReservedBytes(1), 384U);
    EXPECT_EQ(other.Abort(), Status::kSuccess);
    EXPECT_FALSE(owner.txn_.HasForeignIndexReservations());
    EXPECT_TRUE(observer.txn_.HasForeignIndexReservations());
    EXPECT_EQ(owner.txn_.IndexUndoReservedBytes(1), 0U);
    ASSERT_EQ(owner.PreCommit(), Status::kSuccess);
    EXPECT_FALSE(observer.txn_.HasForeignIndexReservations());
    auto again = database->BeginContext();
    ASSERT_SUCCESS(again.txn_.ReserveIndexUndoBytes(1, 16));
    EXPECT_FALSE(again.txn_.HasForeignIndexReservations());
    EXPECT_TRUE(observer.txn_.HasForeignIndexReservations());
    EXPECT_EQ(again.Abort(), Status::kSuccess);
    EXPECT_FALSE(observer.txn_.HasForeignIndexReservations());
  }
  database->DeleteAll();
}

// ---------------------------------------------------------------------------
// Commit-path publication: timestamps come from an atomic
// fetch_add and versions publish under shard locks; snapshots come from the
// stable watermark.  These tests pin the invariant that makes that safe:
// a reader can observe commits out of thin air only in timestamp order --
// seeing B_k (committed after A_k) implies seeing at least A_k.
// ---------------------------------------------------------------------------

TEST(CommitPublicationTest, ReaderNeverSeesLaterCommitWithoutEarlierOne) {
  const std::string log_name =
      "commit_publication-test-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  CHECK(logger_holder != nullptr);
  Logger& logger = *logger_holder;
  TransactionManager tm(nullptr, &logger, nullptr);
  // Visibility is decided at version publication; durability waits would
  // only slow this test down.
  tm.SetSynchronousCommit(false);

  constexpr int kRounds = 120;

  const RowPosition row_a(41, 1);
  const RowPosition row_b(41, 2);

  auto commit_value = [&](const RowPosition& rp, const std::string& value) {
    Transaction writer = tm.Begin();
    ASSERT_TRUE(writer.AddWriteSet(rp));
    EXPECT_EQ(writer.RegisterVersionWrite(
                  rp, std::nullopt,
                  std::optional<std::string_view>(std::string_view(value))),
              Status::kSuccess);
    ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  };

  commit_value(row_a, "0");
  commit_value(row_b, "0");

  // Pin a snapshot for the duration of the test.  Raw manager-level version
  // chains have no physical row image to fall back to: GC may legally erase
  // a whole chain once its newest version is visible to the oldest snapshot,
  // and the next writer then re-roots the chain at a fabricated tombstone.
  // A snapshot that lagged behind that collapse reads kNotExists -- not a
  // visibility-order violation, so readers skip it (production reads fall
  // back to the heap image and cannot observe this artifact).
  Transaction version_pin = tm.Begin(true);

  std::atomic<bool> stop{false};
  std::atomic<int> violations{0};
  std::atomic<int> order_violations{0};
  std::atomic<int> observations{0};
  std::vector<std::thread> readers;
  readers.reserve(2);
  for (int i = 0; i < 2; ++i) {
    readers.emplace_back([&] {
      while (!stop.load(std::memory_order_relaxed)) {
        Transaction reader = tm.Begin(true);
        const auto a = tm.ReadVersion(reader, row_a, std::nullopt);
        const auto b = tm.ReadVersion(reader, row_b, std::nullopt);
        if (!a.HasValue() || !b.HasValue()) {
          // A lagging snapshot past a GC chain collapse sees nothing here;
          // production never does (the heap image backs every live row).
          // Only the ordering invariant below is checkable manager-level.
          continue;
        }
        observations.fetch_add(1, std::memory_order_relaxed);
        // B is always committed after A within a round, so observing B_k
        // while seeing an older A would mean a snapshot ran ahead of the
        // stable watermark.
        // Use a checked conversion: atoi silently maps malformed text to 0,
        // which would make this invariant check pass vacuously.
        const auto& b_opt = b.Value();
        const auto& a_opt = a.Value();
        if (!b_opt.has_value() || !a_opt.has_value()) {
          continue;
        }
        const std::string& b_text = *b_opt;
        const std::string& a_text = *a_opt;
        ASSERT_FALSE(b_text.empty());
        ASSERT_FALSE(a_text.empty());
        const long b_round = std::strtol(b_text.c_str(), nullptr, 10);
        const long a_round = std::strtol(a_text.c_str(), nullptr, 10);
        // Round 0 is the seed committed before the readers start, so a
        // reader may legitimately see "0"; strtol's 0 for malformed text is
        // ruled out by the non-empty checks plus the digit check below.
        ASSERT_GE(b_round, 0);
        ASSERT_GE(a_round, 0);
        ASSERT_TRUE(std::isdigit(static_cast<unsigned char>(b_text[0])) != 0);
        ASSERT_TRUE(std::isdigit(static_cast<unsigned char>(a_text[0])) != 0);
        if (b_round > a_round) {
          ++violations;
          order_violations.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }

  const auto observe_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (observations.load(std::memory_order_relaxed) == 0 &&
         violations.load(std::memory_order_relaxed) == 0 &&
         std::chrono::steady_clock::now() < observe_deadline) {
    std::this_thread::yield();
  }

  for (int round = 1; round <= kRounds; ++round) {
    commit_value(row_a, std::to_string(round));
    commit_value(row_b, std::to_string(round));
  }
  stop.store(true, std::memory_order_relaxed);
  for (std::thread& t : readers) {
    t.join();
  }

  EXPECT_EQ(order_violations.load(), 0)
      << "a snapshot observed B_k while reading an older A";
  EXPECT_EQ(violations.load(), 0);
  EXPECT_GT(observations.load(), 0);

  // Once all rounds are published, a fresh snapshot is uniform.
  Transaction final_reader = tm.Begin(true);
  ASSERT_SUCCESS_AND_EQ(tm.ReadVersion(final_reader, row_a, std::nullopt),
                        std::optional<std::string>(std::to_string(kRounds)));
  ASSERT_SUCCESS_AND_EQ(tm.ReadVersion(final_reader, row_b, std::nullopt),
                        std::optional<std::string>(std::to_string(kRounds)));
  ASSERT_EQ(final_reader.PreCommit(), Status::kSuccess);
  ASSERT_EQ(version_pin.Abort(), Status::kSuccess);
  ASSERT_EQ(std::remove(log_name.c_str()), 0);
}

TEST(CommitPublicationTest, SnapshotIsRepeatableAcrossConcurrentCommits) {
  const std::string log_name =
      "snapshot_repeatable-test-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  CHECK(logger_holder != nullptr);
  Logger& logger = *logger_holder;
  TransactionManager tm(nullptr, &logger, nullptr);

  const RowPosition rp(43, 1);
  {
    Transaction writer = tm.Begin();
    ASSERT_TRUE(writer.AddWriteSet(rp));
    EXPECT_EQ(writer.RegisterVersionWrite(rp, std::nullopt, "base"),
              Status::kSuccess);
    ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  }

  Transaction reader = tm.Begin(true);
  const auto first = tm.ReadVersion(reader, rp, std::nullopt);
  ASSERT_SUCCESS_AND_EQ(first, std::optional<std::string>("base"));

  std::thread writer_thread([&] {
    for (int i = 0; i < 50; ++i) {
      Transaction writer = tm.Begin();
      ASSERT_TRUE(writer.AddWriteSet(rp));
      EXPECT_EQ(writer.RegisterVersionWrite(
                    rp, std::optional<std::string_view>("base"),
                    std::optional<std::string_view>("update")),
                Status::kSuccess);
      ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
    }
  });
  writer_thread.join();

  // The reader's snapshot predates every update; manager-level reads (no
  // cache involved) must stay on that snapshot even though the watermark
  // moved forward many times under it.
  const auto second = tm.ReadVersion(reader, rp, std::nullopt);
  ASSERT_SUCCESS_AND_EQ(second, std::optional<std::string>("base"));
  ASSERT_EQ(reader.PreCommit(), Status::kSuccess);
  ASSERT_EQ(std::remove(log_name.c_str()), 0);
}

// ---------------------------------------------------------------------------
// Write-intent wait escalation: the intent holder may be deadlocked on the
// WAITER's page latch (RowPage ops run exclusively latched; the holder's
// Abort undo walk re-acquires that latch before AbortVersions releases the
// intents) -- a cycle no wait-for detector can see.  The waiter must give up
// with kConflicts after the wait limit instead of sleeping forever.
// ---------------------------------------------------------------------------

TEST(WriteIntentWaitTest, WaiterGivesUpAfterWaitLimit) {
  const std::string log_name = "intent_wait-test-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  CHECK(logger_holder != nullptr);
  Logger& logger = *logger_holder;
  TransactionManager tm(nullptr, &logger, nullptr);
  tm.SetDeadlockPolicy(TransactionManager::DeadlockPolicy::kWoundWait);
  tm.SetWriteIntentWaitLimit(std::chrono::milliseconds(80));

  const RowPosition contested(71, 3);
  Transaction holder = tm.Begin();
  ASSERT_TRUE(holder.AddWriteSet(contested));

  std::thread waiter([&] {
    Transaction t2 = tm.Begin();
    // The waiter is younger than the holder, so kWoundWait makes it wait (by
    // contrast, kWaitDie would abort it immediately); the holder never
    // releases, and only the wait limit can end the wait.
    const auto start = std::chrono::steady_clock::now();
    EXPECT_FALSE(t2.AddWriteSet(contested));
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_GE(elapsed, std::chrono::milliseconds(20));
    EXPECT_LT(elapsed, std::chrono::milliseconds(10000));
    EXPECT_EQ(tm.Abort(t2), Status::kSuccess);
  });
  waiter.join();
  EXPECT_EQ(tm.Abort(holder), Status::kSuccess);
  RemoveLogAndSegments(log_name);
}

// A stalled WAL durability barrier (a checkpoint's data-file sync stretching
// group commit, a slow disk under a write-back gate) slows INTENT HOLDERS
// without deadlocking them.  Timing such waiters out at the ordinary limit
// manufactured abort cascades: TPC-C produced bursts of 5 s escapes exactly
// while a checkpoint flushed, each one a full undo walk.  While a durability
// barrier is in flight the escape hatch stretches toward
// kDurabilityIntentWaitFloor; without a barrier the hatch still trips at the
// ordinary limit (see WaiterGivesUpAfterWaitLimit).
TEST(WriteIntentWaitTest, DurabilityBarrierExtendsTheEscapeHatch) {
  const std::string log_name = "intent_wait-test-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  CHECK(logger_holder != nullptr);
  Logger& logger = *logger_holder;
  TransactionManager tm(nullptr, &logger, nullptr);
  tm.SetDeadlockPolicy(TransactionManager::DeadlockPolicy::kWoundWait);
  tm.SetWriteIntentWaitLimit(std::chrono::milliseconds(80));

  const RowPosition contested(73, 3);
  Transaction holder = tm.Begin();
  ASSERT_TRUE(holder.AddWriteSet(contested));

  std::thread waiter([&] {
    Transaction t2 = tm.Begin();
    const auto start = std::chrono::steady_clock::now();
    // Granted by the holder's release, never by the escape hatch: the wait
    // outlives the 80 ms limit several times over while the barrier stalls.
    EXPECT_TRUE(t2.AddWriteSet(contested));
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_GE(elapsed, std::chrono::milliseconds(20));
    EXPECT_EQ(t2.LastIntentWaitFailure(),
              Transaction::IntentWaitFailure::kNone);
    EXPECT_EQ(Status::kSuccess, t2.PreCommit());
  });
  {
    TransactionManager::DurabilityBarrierGuard barrier(tm);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    ASSERT_TRUE(tm.ReleaseWriteIntent(holder, contested));
    waiter.join();
  }
  EXPECT_EQ(tm.Abort(holder), Status::kSuccess);
  RemoveLogAndSegments(log_name);
}

// A contended hot row legitimately queues waiters (TPC-C delivery: every
// transaction in a district deletes the SAME oldest new_order row). Each
// HANDOVER of the intent is progress, so the escape-hatch deadline restarts
// from the handover: the waiter survives a chain of short-lived holders whose
// TOTAL time exceeds the limit, while a single stuck holder still trips it.
TEST(WriteIntentWaitTest, HandoverProgressResetsTheWaitDeadline) {
  const std::string log_name = "intent_wait-test-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  CHECK(logger_holder != nullptr);
  Logger& logger = *logger_holder;
  TransactionManager tm(nullptr, &logger, nullptr);
  tm.SetDeadlockPolicy(TransactionManager::DeadlockPolicy::kWoundWait);
  // Two holders at ~60 ms each outlive the 90 ms limit together but not
  // singly: without the handover reset the waiter dies at 90 ms while the
  // second holder still owns the row; with it, the wait is granted.
  tm.SetWriteIntentWaitLimit(std::chrono::milliseconds(90));

  const RowPosition contested(74, 3);
  Transaction holder1 = tm.Begin();
  ASSERT_TRUE(holder1.AddWriteSet(contested));

  std::thread waiter([&] {
    Transaction t2 = tm.Begin();
    EXPECT_TRUE(t2.AddWriteSet(contested));
    // The hatch must never have fired: the grant came from a release, not
    // from giving up.
    EXPECT_EQ(t2.LastIntentWaitFailure(),
              Transaction::IntentWaitFailure::kNone);
    EXPECT_EQ(Status::kSuccess, t2.PreCommit());
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(60));
  ASSERT_EQ(Status::kSuccess, holder1.PreCommit());
  // Second holder: usually wins the wake-up race against the parked waiter
  // (this thread acts inline); if the waiter is granted first, its wait was
  // short and the handover chain never formed -- both outcomes prove the
  // contract, so the second holder simply stands down.
  Transaction holder2 = tm.Begin();
  if (holder2.AddWriteSet(contested)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    ASSERT_EQ(Status::kSuccess, holder2.PreCommit());
  } else {
    ASSERT_EQ(Status::kSuccess, holder2.Abort());
  }
  waiter.join();
  EXPECT_EQ(tm.Abort(holder1), Status::kSuccess);
  RemoveLogAndSegments(log_name);
}

// The latch cycle's fast lane: once the holder STARTS aborting, its undo
// walk may need the very page latch the waiter holds, so the waiter (not
// the holder) must move first. The abort flag makes that give-up definitive
// -- one poll tick (~10ms) instead of the full wait limit.
TEST(WriteIntentWaitTest, WaiterGivesUpWhenHolderStartsAbort) {
  const std::string log_name = "intent_wait-test-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  CHECK(logger_holder != nullptr);
  Logger& logger = *logger_holder;
  TransactionManager tm(nullptr, &logger, nullptr);
  // Default kDeadlockDetect: bounded, detector-assisted waiting, so only the
  // abort flag (not the policy) can end this wait early within the 10 s cap.
  tm.SetWriteIntentWaitLimit(std::chrono::seconds(10));

  const RowPosition contested(72, 3);
  Transaction holder = tm.Begin();
  ASSERT_TRUE(holder.AddWriteSet(contested));
  const uint64_t giveups_before =
      tm.RuntimeStats().write_intent_holder_abort_giveups;
  EXPECT_FALSE(holder.IsAbortStarted());

  std::thread waiter([&] {
    Transaction t2 = tm.Begin();
    const auto start = std::chrono::steady_clock::now();
    EXPECT_FALSE(t2.AddWriteSet(contested));
    const auto elapsed = std::chrono::steady_clock::now() - start;
    // Far below the 10s wait limit: the flag, not the deadline, ended it.
    EXPECT_LT(elapsed, std::chrono::milliseconds(5000));
    EXPECT_EQ(t2.LastIntentWaitFailure(),
              Transaction::IntentWaitFailure::kHolderAborting);
    EXPECT_EQ(tm.Abort(t2), Status::kSuccess);
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  // The same store TransactionManager::Abort performs at the top of the
  // undo walk; calling it directly keeps the test deterministic (the real
  // Abort would also release the intent, which would mask which path ended
  // the wait).
  holder.MarkAbortStarted();
  waiter.join();

  EXPECT_EQ(tm.RuntimeStats().write_intent_holder_abort_giveups,
            giveups_before + 1);
  EXPECT_EQ(tm.Abort(holder), Status::kSuccess);
  EXPECT_TRUE(holder.IsAbortStarted());
  RemoveLogAndSegments(log_name);
}

// Abort() itself arms the flag before the undo walk, on every non-read-only
// path, so a waiter parked on the aborting holder's intent sees it no matter
// which entry point started the rollback.
TEST(WriteIntentWaitTest, AbortArmsHolderAbortFlag) {
  const std::string log_name = "intent_wait-test-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  CHECK(logger_holder != nullptr);
  Logger& logger = *logger_holder;
  TransactionManager tm(nullptr, &logger, nullptr);

  Transaction holder = tm.Begin();
  const RowPosition rp(73, 1);
  ASSERT_TRUE(holder.AddWriteSet(rp));
  EXPECT_FALSE(holder.IsAbortStarted());
  EXPECT_EQ(tm.Abort(holder), Status::kSuccess);
  EXPECT_TRUE(holder.IsAbortStarted());

  Transaction read_only = tm.Begin(true);
  EXPECT_EQ(tm.Abort(read_only), Status::kSuccess);
  RemoveLogAndSegments(log_name);
}

// ---------------------------------------------------------------------------
// Delivery DELETE visibility contract.
//
// Contract under test: Table::Delete deletes exactly the rows the caller
// selected through its own snapshot, and TransactionManager::ReadVersion
// agrees about existence before and after the delete -- SELECT MIN(...) and
// DELETE must never disagree inside one transaction.
// ---------------------------------------------------------------------------

class QueueTableTest : public ::testing::Test {
 protected:
  void SetUp() override {
    database_ =
        Database::Create("queue_table_test-" + RandomString()).MoveValue();
    TransactionContext ctx = database_->BeginContext();
    Schema schema("new_order_t", {Column("no_w_id", ValueType::kInt64),
                                  Column("no_d_id", ValueType::kInt64),
                                  Column("no_o_id", ValueType::kInt64),
                                  Column("no_line", ValueType::kInt64)});
    StatusOr<Table> table = database_->CreateTable(ctx, schema);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    Status index = database_->CreateIndex(
        ctx, "new_order_t",
        IndexSchema("new_order_t_pk", {0, 1, 2, 3}, {}, IndexMode::kUnique));
    ASSERT_EQ(index, Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  void TearDown() override { database_->DeleteAll(); }

  // Loads districts_per_warehouse x orders_per_district queue rows in one
  // transaction, mirroring the TPC-C loader's sequential insert pattern that
  // grows the index with ascending keys.
  void LoadQueue(int warehouse, int district, int orders) {
    TransactionContext ctx = database_->BeginContext();
    StatusOr<std::shared_ptr<Table>> table = ctx.GetTable("new_order_t");
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    constexpr int kLinesPerOrder = 8;
    for (int order = 1; order <= orders; ++order) {
      for (int line = 1; line <= kLinesPerOrder; ++line) {
        const Row row({Value(static_cast<int64_t>(warehouse)),
                       Value(static_cast<int64_t>(district)),
                       Value(static_cast<int64_t>(order)),
                       Value(static_cast<int64_t>(line))});
        ASSERT_TRUE(table.Value()->Insert(ctx.txn_, row).HasValue());
      }
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  std::unique_ptr<Database> database_;
};

TEST_F(QueueTableTest, DeleteAffectsExactlyTheSnapshotSelectedRows) {
  constexpr int kExpectedGone = 8;  // one order == 8 queue rows
  LoadQueue(1, 1, 256);             // 256 orders x 8 lines.

  TransactionContext ctx = database_->BeginContext();
  StatusOr<std::shared_ptr<Table>> table = ctx.GetTable("new_order_t");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();

  // Snapshot selection (what "SELECT MIN(no_o_id)" resolves to): pick the
  // queue head for the district through a full scan so the positions come
  // from the heap, not from the index under test.
  constexpr int kTargetOrder = 100;
  std::vector<RowPosition> selected;
  for (Iterator it = table.Value()->BeginFullScan(ctx.txn_); it.IsValid();
       ++it) {
    if (static_cast<int>(IntValue((*it)[2])) == kTargetOrder) {
      selected.push_back(it.Position());
    }
  }
  ASSERT_EQ(selected.size(), kExpectedGone);

  // DELETE of those exact rows must succeed once and only once.
  for (const RowPosition& pos : selected) {
    EXPECT_EQ(table.Value()->Delete(ctx.txn_, pos), Status::kSuccess);
    // Re-deleting the same position cannot succeed again (the row image is
    // gone and the tombstone is visible as kNotExists).
    EXPECT_NE(table.Value()->Delete(ctx.txn_, pos), Status::kSuccess);
  }

  // The surviving rows are untouched.
  int remaining = 0;
  int surviving_deleted = 0;
  for (Iterator it = table.Value()->BeginFullScan(ctx.txn_); it.IsValid();
       ++it) {
    ++remaining;
    // Check every deleted position, not just selected.front(): a swap that
    // removes the first row but leaves another selected one must be caught.
    for (const RowPosition& pos : selected) {
      if (it.Position() == pos) {
        ++surviving_deleted;
        break;
      }
    }
  }
  EXPECT_EQ(surviving_deleted, 0);
  EXPECT_EQ(remaining, (256 * 8) - kExpectedGone);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  // A fresh snapshot agrees with the delete.
  TransactionContext verify = database_->BeginReadOnlyContext();
  StatusOr<std::shared_ptr<Table>> vtable = verify.GetTable("new_order_t");
  ASSERT_TRUE(vtable.HasValue());
  int total = 0;
  for (Iterator it = vtable.Value()->BeginFullScan(verify.txn_); it.IsValid();
       ++it) {
    ++total;
  }
  EXPECT_EQ(total, (256 * 8) - kExpectedGone);
  ASSERT_EQ(verify.PreCommit(), Status::kSuccess);
}

// Regression probe for the 1-client Delivery failure mode ("delivery queue
// delete affected too few rows"): a point-shaped index range over a strict
// key PREFIX must resolve to the same rows the heap contains.  The original
// failure signature was exactly this disagreement: the queue-head SELECT saw
// a row while the follow-up DELETE/UPDATE resolved through a partial-key
// index range and found nothing.
//
// Known root cause (documented here because the fix belongs to the index
// layer, outside this task's write scope): LsmIndexIterator's initial
// descent seeks `begin` as if it were a complete key.  When the seek key is
// a strict prefix of a branch separator (separator == first key of the right
// leaf), the comparison sends the descent to the LEFT child although every
// key beginning with the prefix lives RIGHT of it; the leaf search then
// lands past its last entry and the whole range comes back empty.  Raw
// LsmIndex::Read with the full key finds the row, and a heap full scan sees
// it too -- only the partial-prefix range misses.
TEST_F(QueueTableTest, PointRangeOnKeyPrefixResolvesHeapRows) {
  // Ascending inserts force many leaf splits whose separators land inside
  // the probed key space (mirrors the TPC-C load pattern).  The count must
  // be large enough to grow the tree beyond a single leaf page.
  constexpr int kOrders = 30000;
  LoadQueue(1, 1, kOrders);

  // Heap truth, computed without touching index ranges.
  TransactionContext ctx = database_->BeginReadOnlyContext();
  StatusOr<std::shared_ptr<Table>> table = ctx.GetTable("new_order_t");
  ASSERT_TRUE(table.HasValue());
  std::map<int, int> heap_counts;
  for (Iterator it = table.Value()->BeginFullScan(ctx.txn_); it.IsValid();
       ++it) {
    ++heap_counts[static_cast<int>(IntValue((*it)[2]))];
  }
  ASSERT_EQ(heap_counts.size(), static_cast<size_t>(kOrders));

  std::vector<int> mismatches;
  mismatches.reserve(heap_counts.size());
  {
    TransactionContext probe_ctx = database_->BeginReadOnlyContext();
    StatusOr<std::shared_ptr<Table>> ptable = probe_ctx.GetTable("new_order_t");
    ASSERT_TRUE(ptable.HasValue());
    const Index& idx = ptable.Value()->GetIndex(0);
    ASSERT_EQ(idx.sc_.name_, "new_order_t_pk");
    for (const auto& [order, heap_count] : heap_counts) {
      // The exact shape the planner emits for a DELETE ... WHERE all-but-
      // last key column equality: begin == end == the prefix columns.
      const std::vector<Value> prefix{Value(static_cast<int64_t>(1)),
                                      Value(static_cast<int64_t>(1)),
                                      Value(static_cast<int64_t>(order))};
      int seen = 0;
      for (Iterator it = ptable.Value()->BeginIndexScan(
               probe_ctx.txn_, idx, prefix, prefix, /*ascending=*/true);
           it.IsValid(); ++it) {
        if ((*it).IsValid()) {
          ++seen;
        }
      }
      if (seen != heap_count) {
        mismatches.push_back(order);
        if (mismatches.size() >= 8) {
          break;
        }
      }
    }
    ASSERT_EQ(probe_ctx.PreCommit(), Status::kSuccess);
  }

  // A disagreement must FAIL the test. The old GTEST_SKIP() turned the known
  // prefix-descent bug (the 1-client TPC-C Delivery "affected too few rows"
  // root cause) into a passing run, so a regression could never be detected.
  if (!mismatches.empty()) {
    ADD_FAILURE() << "prefix range disagrees with heap for orders: "
                  << mismatches.front()
                  << (mismatches.size() > 1
                          ? ", " + std::to_string(mismatches[1]) + ", ..."
                          : ", ...");
  }

  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
}

// Regression pin for the second half of the Delivery failure chain
// ("delivery queue delete affected too few rows"): abort-time undo restores a
// deleted row into the FIRST free slot of its page (recovery LogUndo ->
// Page::InsertImpl -> RowPage::InsertRow ignores log.slot), so after an
// aborted delete whose page already had holes from earlier committed deletes,
// the index keeps pointing at the now-vacant original slots while RowPage::
// Read serves the still-visible MVCC version from the fallback path.  In that
// state Table::Delete used to return kNotExists even though its own snapshot
// read had just proved the row exists -- SELECT MIN and DELETE disagreed and
// every later Delivery died.  The contract under test: once the snapshot read
// sees the row, Delete must complete (index keys removed + tombstone
// published) instead of surfacing the displaced physical image as a failure.
TEST_F(QueueTableTest, DeleteCompletesWhenPhysicalImageWasDisplaced) {
  LoadQueue(1, 1, 64);  // orders 1..64 x 8 lines, sequential heap layout.

  // Committed deletes leave permanent holes directly below order 10's rows.
  TransactionContext setup = database_->BeginContext();
  StatusOr<std::shared_ptr<Table>> setup_table = setup.GetTable("new_order_t");
  ASSERT_TRUE(setup_table.HasValue());
  std::vector<RowPosition> nine;
  std::vector<RowPosition> ten;
  for (Iterator it = setup_table.Value()->BeginFullScan(setup.txn_);
       it.IsValid(); ++it) {
    const int order = static_cast<int>(IntValue((*it)[2]));
    if (order == 9) {
      nine.push_back(it.Position());
    } else if (order == 10) {
      ten.push_back(it.Position());
    }
  }
  ASSERT_EQ(nine.size(), static_cast<size_t>(8));
  ASSERT_EQ(ten.size(), static_cast<size_t>(8));
  for (const RowPosition& pos : nine) {
    ASSERT_EQ(setup_table.Value()->Delete(setup.txn_, pos), Status::kSuccess);
  }
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

  // An aborted delete of order 10: undo puts each image into order 9's old
  // holes while the index entries keep targeting order 10's vacant slots.
  TransactionContext doomed = database_->BeginContext();
  StatusOr<std::shared_ptr<Table>> doomed_table =
      doomed.GetTable("new_order_t");
  ASSERT_TRUE(doomed_table.HasValue());
  for (const RowPosition& pos : ten) {
    ASSERT_EQ(doomed_table.Value()->Delete(doomed.txn_, pos), Status::kSuccess);
  }
  ASSERT_EQ(doomed.Abort(), Status::kSuccess);

  // Precondition: the queue-head slot no longer holds its physical image
  // (undo restored order 10's images into order 9's old holes), yet the row
  // stays logically reachable -- RowPage::Read serves the MVCC version from
  // the vacant slot.  Visibility, not physical presence, must decide.
  TransactionContext probe = database_->BeginReadOnlyContext();
  StatusOr<std::shared_ptr<Table>> probe_table = probe.GetTable("new_order_t");
  ASSERT_TRUE(probe_table.HasValue());
  const RowPosition head = ten.front();
  auto still_visible = probe_table.Value()->Read(probe.txn_, head);
  ASSERT_TRUE(still_visible.HasValue());
  ASSERT_EQ(probe.PreCommit(), Status::kSuccess);

  // The contract: a snapshot-visible row must be deletable even though its
  // physical image sits elsewhere.  (Read falls back to the version chain,
  // so this succeeds only because visibility -- not physical presence --
  // decides.)
  TransactionContext ctx = database_->BeginContext();
  StatusOr<std::shared_ptr<Table>> table = ctx.GetTable("new_order_t");
  ASSERT_TRUE(table.HasValue());
  EXPECT_EQ(table.Value()->Delete(ctx.txn_, head), Status::kSuccess);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  // After commit the deleted queue head is gone for fresh snapshots.  Probe
  // with the exact four-column key: full-key ranges resolve reliably (the
  // shorter-prefix shapes above are the separately documented index-layer
  // defect).
  TransactionContext verify = database_->BeginReadOnlyContext();
  StatusOr<std::shared_ptr<Table>> vtable = verify.GetTable("new_order_t");
  ASSERT_TRUE(vtable.HasValue());
  const Index& vidx = vtable.Value()->GetIndex(0);
  const std::vector<Value> head_key{
      Value(static_cast<int64_t>(1)), Value(static_cast<int64_t>(1)),
      Value(static_cast<int64_t>(10)), Value(static_cast<int64_t>(1))};
  int remaining_head = 0;
  for (Iterator it =
           vtable.Value()->BeginIndexScan(verify.txn_, vidx, head_key, head_key,
                                          /*ascending=*/true);
       it.IsValid(); ++it) {
    ++remaining_head;
  }
  EXPECT_EQ(remaining_head, 0);
  auto gone = vtable.Value()->Read(verify.txn_, head);
  EXPECT_FALSE(gone.HasValue());
  ASSERT_EQ(verify.PreCommit(), Status::kSuccess);
}

// ---------------------------------------------------------------------------
// D4 (docs/design.md): WAL durability and external visibility are separated.
// A reader records the commit LSN of any committed version it observes and
// the commit path must wait for that dependency LSN to be durable before the
// result is returned -- including for a read-only transaction and regardless
// of the synchronous_commit setting.
// ---------------------------------------------------------------------------

TEST(DurabilityBarrierTest, WriteCapableEmptyTransactionDoesNotAppendWal) {
  auto logger =
      Logger::Create("empty_commit-" + RandomString() + ".log").MoveValue();
  ASSERT_NE(logger, nullptr);
  TransactionManager tm(nullptr, logger.get(), nullptr);
  const lsn_t before = logger->BufferedLSN();
  auto blocking = tm.Begin(false);
  EXPECT_FALSE(blocking.IsReadOnly());
  EXPECT_EQ(blocking.PreCommit(), Status::kSuccess);
  EXPECT_TRUE(blocking.IsFinished());
  EXPECT_EQ(logger->BufferedLSN(), before);
  auto prepared = tm.Begin(false);
  ASSERT_SUCCESS_AND_EQ(prepared.PrepareCommitForDurableReply(), lsn_t{0});
  EXPECT_TRUE(prepared.IsFinished());
  EXPECT_EQ(logger->BufferedLSN(), before);
}

TEST(DurabilityBarrierTest, WriteCapableReaderKeepsDependencyWithoutOwnWal) {
  auto logger =
      Logger::Create("empty_reader-" + RandomString() + ".log").MoveValue();
  ASSERT_NE(logger, nullptr);
  TransactionManager tm(nullptr, logger.get(), nullptr);
  tm.SetSynchronousCommit(false);
  // Pin a pre-write snapshot so GC cannot remove this synthetic version;
  // this test has no backing heap from which to reconstruct its value.
  auto pin = tm.Begin(true);
  const RowPosition row(19, 1);
  auto writer = tm.Begin();
  ASSERT_TRUE(writer.AddWriteSet(row));
  EXPECT_EQ(writer.RegisterVersionWrite(row, std::nullopt,
                                        std::optional<std::string_view>("A")),
            Status::kSuccess);
  ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  const lsn_t commit_end = logger->BufferedLSN();
  ASSERT_GT(commit_end, 0U);
  auto reader = tm.Begin(false);
  ASSERT_SUCCESS_AND_EQ(tm.ReadVersion(reader, row, std::nullopt),
                        std::optional<std::string>("A"));
  EXPECT_EQ(reader.DurabilityDependence(), commit_end);
  ASSERT_EQ(reader.PreCommit(), Status::kSuccess);
  EXPECT_GE(logger->DurableLSN(), commit_end);
  EXPECT_EQ(logger->BufferedLSN(), commit_end);
  tm.SetSynchronousCommit(true);
  auto prepared = tm.Begin(false);
  ASSERT_SUCCESS_AND_EQ(tm.ReadVersion(prepared, row, std::nullopt),
                        std::optional<std::string>("A"));
  ASSERT_SUCCESS_AND_EQ(prepared.PrepareCommitForDurableReply(), commit_end);
  EXPECT_EQ(logger->BufferedLSN(), commit_end);
  EXPECT_EQ(tm.WaitForWalDurable(commit_end), Status::kSuccess);
  EXPECT_EQ(pin.PreCommit(), Status::kSuccess);
}

TEST(DurabilityBarrierTest, DeferredReplyCarriesOwnAndObservedCommitTargets) {
  const std::string name = "durability_deferred-" + RandomString() + ".log";
  auto logger = Logger::Create(name).MoveValue();
  ASSERT_NE(logger, nullptr);
  TransactionManager tm(nullptr, logger.get(), nullptr);
  const RowPosition a(11, 1), b(12, 1);
  auto writer = tm.Begin();
  ASSERT_TRUE(writer.AddWriteSet(a));
  EXPECT_EQ(writer.RegisterVersionWrite(a, std::nullopt,
                                        std::optional<std::string_view>("A")),
            Status::kSuccess);
  auto own = writer.PrepareCommitForDurableReply();
  ASSERT_TRUE(own.HasValue());
  EXPECT_GT(own.Value(), writer.PrevLSN());
  EXPECT_TRUE(writer.IsFinished());
  tm.SetSynchronousCommit(false);
  auto reader = tm.Begin(true);
  ASSERT_SUCCESS_AND_EQ(tm.ReadVersion(reader, a, std::nullopt),
                        std::optional<std::string>("A"));
  auto dependence = reader.PrepareCommitForDurableReply();
  ASSERT_TRUE(dependence.HasValue());
  EXPECT_EQ(dependence.Value(), own.Value());
  auto chained = tm.Begin();
  ASSERT_SUCCESS_AND_EQ(tm.ReadVersion(chained, a, std::nullopt),
                        std::optional<std::string>("A"));
  ASSERT_TRUE(chained.AddWriteSet(b));
  EXPECT_EQ(chained.RegisterVersionWrite(b, std::nullopt,
                                         std::optional<std::string_view>("B")),
            Status::kSuccess);
  auto target = chained.PrepareCommitForDurableReply();
  ASSERT_TRUE(target.HasValue());
  EXPECT_EQ(target.Value(), own.Value());  // async own commit still keeps D4.
  EXPECT_EQ(tm.WaitForWalDurable(target.Value()), Status::kSuccess);
  EXPECT_GE(logger->DurableLSN(), own.Value());
  auto empty = tm.Begin(true);
  ASSERT_SUCCESS_AND_EQ(empty.PrepareCommitForDurableReply(), lsn_t{0});
}

TEST(DurabilityBarrierTest, ReadOnlyReaderWaitsForObservedCommitLSN) {
  const std::string log_name =
      "durability_barrier-test-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  CHECK(logger_holder != nullptr);
  Logger& logger = *logger_holder;
  TransactionManager tm(nullptr, &logger, nullptr);
  // Own-commit waiting is OFF, so the only durability barrier a read-only
  // reader can hit is the dependency wait introduced by D4.
  tm.SetSynchronousCommit(false);

  const RowPosition row(7, 1);
  {
    Transaction writer = tm.Begin();
    ASSERT_TRUE(writer.AddWriteSet(row));
    EXPECT_EQ(
        writer.RegisterVersionWrite(
            row, std::nullopt, std::optional<std::string_view>("committed")),
        Status::kSuccess);
    ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  }

  {
    Transaction reader = tm.Begin(true);
    ASSERT_SUCCESS_AND_EQ(tm.ReadVersion(reader, row, std::nullopt),
                          std::optional<std::string>("committed"));
    // The observed version came from a real commit record, so the reader
    // must have recorded a non-zero dependency LSN.
    EXPECT_NE(reader.DurabilityDependence(), 0U);
    const lsn_t dependence = reader.DurabilityDependence();
    ASSERT_EQ(reader.PreCommit(), Status::kSuccess);
    // After PreCommit the dependency must be durable (WaitForDurable ran).
    EXPECT_GE(logger.DurableLSN(), dependence);
  }

  ASSERT_EQ(std::remove(log_name.c_str()), 0);
}

TEST(DurabilityBarrierTest, ReadOnlyReaderWithoutVersionReadHasNoBarrier) {
  const std::string log_name =
      "durability_barrier_none-test-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  CHECK(logger_holder != nullptr);
  Logger& logger = *logger_holder;
  TransactionManager tm(nullptr, &logger, nullptr);
  tm.SetSynchronousCommit(false);

  // A read-only transaction that observes no committed version records no
  // dependency and therefore must not wait on any durability barrier.
  Transaction reader = tm.Begin(true);
  EXPECT_EQ(reader.DurabilityDependence(), 0U);
  ASSERT_EQ(reader.PreCommit(), Status::kSuccess);
  ASSERT_EQ(std::remove(log_name.c_str()), 0);
}

TEST(DurabilityBarrierTest, ChainedWriterDependsOnEarlierCommit) {
  const std::string log_name =
      "durability_barrier_chain-test-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  CHECK(logger_holder != nullptr);
  Logger& logger = *logger_holder;
  TransactionManager tm(nullptr, &logger, nullptr);
  tm.SetSynchronousCommit(false);

  const RowPosition a(11, 1);
  const RowPosition b(12, 1);
  lsn_t a_commit_lsn = 0;
  {
    Transaction t1 = tm.Begin();
    ASSERT_TRUE(t1.AddWriteSet(a));
    EXPECT_EQ(t1.RegisterVersionWrite(a, std::nullopt,
                                      std::optional<std::string_view>("A")),
              Status::kSuccess);
    ASSERT_EQ(t1.PreCommit(), Status::kSuccess);
    // T1's commit record ends at BufferedLSN() at commit time; the version
    // stamps that durable point (any byte offset above the record start).
    a_commit_lsn = t1.PrevLSN();
  }
  {
    // T2 reads T1's committed A, then writes B and commits.
    Transaction t2 = tm.Begin();
    ASSERT_TRUE(t2.AddWriteSet(b));
    EXPECT_EQ(t2.RegisterVersionWrite(b, std::nullopt,
                                      std::optional<std::string_view>("B")),
              Status::kSuccess);
    ASSERT_SUCCESS_AND_EQ(tm.ReadVersion(t2, a, std::nullopt),
                          std::optional<std::string>("A"));
    // T2 must carry a durability dependency from reading T1's version: the
    // end of T1's commit record, strictly above the record's start LSN.
    EXPECT_GT(t2.DurabilityDependence(), a_commit_lsn);
    const lsn_t dep = t2.DurabilityDependence();
    ASSERT_EQ(t2.PreCommit(), Status::kSuccess);
    EXPECT_GE(logger.DurableLSN(), dep);
  }

  ASSERT_EQ(std::remove(log_name.c_str()), 0);
}

// Regression (sql_session_fuzzer seed 11075184383238071200): after a commit
// makes the heap image authoritative, GC erases the version chain; a later
// transaction that reserves a write intent on the row (UPDATE/DELETE row
// locking touches every scanned row) and commits without staging that intent
// used to leave an empty chain shell behind.  ReadVersion served the shell
// instead of the physical image and the committed row disappeared from every
// later snapshot.
TEST_F(QueueTableTest, CommittedRowSurvivesGcThenUnstagedIntent) {
  TransactionContext inserter = database_->BeginContext();
  StatusOr<std::shared_ptr<Table>> table = inserter.GetTable("new_order_t");
  ASSERT_TRUE(table.HasValue());
  std::vector<RowPosition> inserted;
  for (int64_t line = 1; line <= 4; ++line) {
    Row row({Value(static_cast<int64_t>(1)), Value(static_cast<int64_t>(1)),
             Value(static_cast<int64_t>(100)), Value(line)});
    StatusOr<RowPosition> pos = table.Value()->Insert(inserter.txn_, row);
    ASSERT_TRUE(pos.HasValue());
    inserted.push_back(pos.MoveValue());
  }
  ASSERT_EQ(inserter.PreCommit(), Status::kSuccess);

  // Cross the GC commit threshold so the background collector runs, then
  // give the worker time to take its pass.
  for (int i = 0; i < 10; ++i) {
    TransactionContext idle = database_->BeginContext();
    ASSERT_EQ(idle.PreCommit(), Status::kSuccess);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  // Intent without a staged write: exactly the row-lock shape an UPDATE
  // takes on scanned-but-unmatched rows.
  TransactionContext locker = database_->BeginContext();
  for (const RowPosition& pos : inserted) {
    ASSERT_TRUE(locker.txn_.AddWriteSet(pos));
  }
  ASSERT_EQ(locker.PreCommit(), Status::kSuccess);

  // A fresh snapshot must still see every committed row (physical image or
  // surviving version).
  TransactionContext reader = database_->BeginContext();
  StatusOr<std::shared_ptr<Table>> rtable = reader.GetTable("new_order_t");
  ASSERT_TRUE(rtable.HasValue());
  size_t visible = 0;
  for (Iterator it = rtable.Value()->BeginFullScan(reader.txn_); it.IsValid();
       ++it) {
    ++visible;
  }
  EXPECT_EQ(visible, inserted.size());
  for (const RowPosition& pos : inserted) {
    auto row = rtable.Value()->Read(reader.txn_, pos);
    EXPECT_TRUE(row.HasValue()) << "row vanished after commit+GC+intent";
  }
  ASSERT_EQ(reader.PreCommit(), Status::kSuccess);
}

TEST(WriteIntentWaitTest, HolderAbortGraceAnchoredToAbortStart) {
  const std::string log_name = "intent_wait-test-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  CHECK(logger_holder != nullptr);
  Logger& logger = *logger_holder;
  TransactionManager tm(nullptr, &logger, nullptr);
  tm.SetWriteIntentWaitLimit(std::chrono::seconds(10));

  const RowPosition contested(74, 5);
  Transaction holder = tm.Begin();
  ASSERT_TRUE(holder.AddWriteSet(contested));

  bool waiter_acquired = false;
  std::thread waiter([&] {
    Transaction t2 = tm.Begin();
    waiter_acquired = t2.AddWriteSet(contested);
    EXPECT_EQ(tm.Abort(t2), Status::kSuccess);
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(350));
  holder.MarkAbortStarted();
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  ASSERT_EQ(tm.Abort(holder), Status::kSuccess);
  waiter.join();

  EXPECT_TRUE(waiter_acquired);
  RemoveLogAndSegments(log_name);
}

TEST(RowPageWriteIntentTest, UpdateReleasesWriteIntentOnMvccConflict) {
  const std::string log_name =
      "row_page_update_intent-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  ASSERT_NE(logger_holder, nullptr);
  TransactionManager tm(nullptr, logger_holder.get(), nullptr);
  RowPage page;
  constexpr page_id_t kPageId = 101;
  Transaction t1 = tm.Begin();
  const StatusOr<slot_t> inserted = page.Insert(kPageId, t1, "v1");
  ASSERT_TRUE(inserted.HasValue());
  const slot_t slot = inserted.Value();
  const RowPosition pos(kPageId, slot);
  ASSERT_EQ(tm.PreCommit(t1), Status::kSuccess);
  Transaction t2 = tm.Begin();
  ASSERT_EQ(page.Update(kPageId, t2, slot, "v2"), Status::kSuccess);
  ASSERT_EQ(tm.PreCommit(t2), Status::kSuccess);
  page.RestoreLiveSlot(slot, "v1");

  Transaction t3 = tm.Begin();
  const Status update_status = page.Update(kPageId, t3, slot, "v3");

  EXPECT_EQ(update_status, Status::kConflicts);
  EXPECT_FALSE(t3.HasWriteSet(pos));
  Transaction t4 = tm.Begin();
  EXPECT_TRUE(t4.TryAddWriteSet(pos));
  EXPECT_EQ(tm.Abort(t4), Status::kSuccess);
  EXPECT_EQ(tm.Abort(t3), Status::kSuccess);
  RemoveLogAndSegments(log_name);
}

TEST(RowPageWriteIntentTest, DeleteReleasesWriteIntentOnMvccConflict) {
  const std::string log_name =
      "row_page_delete_intent-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  ASSERT_NE(logger_holder, nullptr);
  TransactionManager tm(nullptr, logger_holder.get(), nullptr);
  RowPage page;
  constexpr page_id_t kPageId = 102;
  Transaction t1 = tm.Begin();
  const StatusOr<slot_t> inserted = page.Insert(kPageId, t1, "v1");
  ASSERT_TRUE(inserted.HasValue());
  const slot_t slot = inserted.Value();
  const RowPosition pos(kPageId, slot);
  ASSERT_EQ(tm.PreCommit(t1), Status::kSuccess);
  Transaction t2 = tm.Begin();
  ASSERT_EQ(page.Update(kPageId, t2, slot, "v2"), Status::kSuccess);
  ASSERT_EQ(tm.PreCommit(t2), Status::kSuccess);
  page.RestoreLiveSlot(slot, "v1");

  Transaction t3 = tm.Begin();
  const Status delete_status = page.Delete(kPageId, t3, slot);

  EXPECT_EQ(delete_status, Status::kConflicts);
  EXPECT_FALSE(t3.HasWriteSet(pos));
  Transaction t4 = tm.Begin();
  EXPECT_TRUE(t4.TryAddWriteSet(pos));
  EXPECT_EQ(tm.Abort(t4), Status::kSuccess);
  EXPECT_EQ(tm.Abort(t3), Status::kSuccess);
  RemoveLogAndSegments(log_name);
}

TEST(IndexReservationTest,
     ReleaseMissingOrZeroSummaryDoesNotUnderflowGlobalCounter) {
  const std::string log_name =
      "reservation_missing_summary-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  ASSERT_NE(logger_holder, nullptr);
  TransactionManager tm(nullptr, logger_holder.get(), nullptr);
  Transaction t1 = tm.Begin();
  ASSERT_SUCCESS(t1.ReserveIndexUndoBytes(17, 64));
  ASSERT_EQ(tm.IndexReservationOwnerEntriesForTest(), 1U);
  tm.CorruptIndexReservationOwnerSummaryForTest(17, t1.ID(),
                                                /*erase_entry=*/true);
  ASSERT_EQ(tm.IndexReservationOwnerEntriesForTest(), 0U);

  const Status abort1 = tm.Abort(t1);

  EXPECT_EQ(abort1, Status::kSuccess);
  EXPECT_EQ(tm.IndexReservationOwnerEntriesForTest(), 0U);

  Transaction t2 = tm.Begin();
  ASSERT_SUCCESS(t2.ReserveIndexUndoBytes(19, 64));
  ASSERT_EQ(tm.IndexReservationOwnerEntriesForTest(), 1U);
  tm.CorruptIndexReservationOwnerSummaryForTest(19, t2.ID(),
                                                /*erase_entry=*/false);
  ASSERT_EQ(tm.IndexReservationOwnerEntriesForTest(), 0U);

  const Status abort2 = tm.Abort(t2);

  EXPECT_EQ(abort2, Status::kSuccess);
  EXPECT_EQ(tm.IndexReservationOwnerEntriesForTest(), 0U);
  EXPECT_FALSE(tm.HasForeignIndexReservations(0));
  RemoveLogAndSegments(log_name);
}

TEST(TransactionExtraTest, MovedFromTransactionSafelyNoOpsReadSetAndVersion) {
  const std::string log_name = "moved_from_txn-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  ASSERT_NE(logger_holder, nullptr);
  TransactionManager tm(nullptr, logger_holder.get(), nullptr);
  Transaction orig = tm.Begin();
  Transaction moved(std::move(orig));

  // The moved-from transaction must accept diagnostic calls as no-ops.
  // NOLINTBEGIN(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
  const bool added = orig.AddReadSet(RowPosition{1, 0});
  const Status reg = orig.RegisterVersionWrite(RowPosition{1, 0}, std::nullopt,
                                               std::string_view("x"));
  // NOLINTEND(bugprone-use-after-move,clang-analyzer-cplusplus.Move)

  EXPECT_FALSE(added);
  EXPECT_EQ(reg, Status::kSuccess);
  EXPECT_EQ(tm.Abort(moved), Status::kSuccess);
  RemoveLogAndSegments(log_name);
}

TEST(TransactionExtraTest, RuntimeStatsPreservesZeroOldestSnapshot) {
  const std::string log_name = "oldest_snap_zero-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  ASSERT_NE(logger_holder, nullptr);
  TransactionManager tm(nullptr, logger_holder.get(), nullptr);
  Transaction snap0 = tm.Begin(/*read_only=*/true);
  ASSERT_EQ(snap0.SnapshotTimestamp(), 0U);

  Transaction writer = tm.Begin();
  ASSERT_TRUE(writer.TryAddWriteSet(RowPosition{1, 0}));
  ASSERT_EQ(tm.PreCommit(writer), Status::kSuccess);
  Transaction newer = tm.Begin(/*read_only=*/true);
  ASSERT_GT(newer.SnapshotTimestamp(), 0U);

  const TransactionRuntimeStats stats = tm.RuntimeStats();

  EXPECT_EQ(stats.oldest_snapshot_ts, 0U);
  EXPECT_EQ(tm.Abort(newer), Status::kSuccess);
  EXPECT_EQ(tm.Abort(snap0), Status::kSuccess);
  RemoveLogAndSegments(log_name);
}

TEST(TransactionExtraTest, WaitForRowWriteIntentReevaluatesWaitDieOnHandover) {
  const std::string log_name = "wait_die_handover-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  ASSERT_NE(logger_holder, nullptr);
  TransactionManager tm(nullptr, logger_holder.get(), nullptr);
  tm.SetDeadlockPolicy(TransactionManager::DeadlockPolicy::kWaitDie);

  const RowPosition rp{7, 0};
  Transaction t1 = tm.Begin();  // oldest (id 1)
  Transaction t2 = tm.Begin();  // middle (id 2)
  Transaction t3 = tm.Begin();  // youngest (id 3)
  ASSERT_LT(t1.ID(), t2.ID());
  ASSERT_LT(t2.ID(), t3.ID());

  // T3 (youngest) holds rp; T2 (older than T3) is allowed to wait under
  // Wait-Die. Then T3 aborts and T1 (older than T2) immediately acquires rp
  // (handover). Whenever T1 wins the handover before T2 re-checks, T2 must
  // re-evaluate Wait-Die and die promptly with kConflicts rather than waiting
  // for the 5s escape hatch.
  bool observed_handover_conflict = false;
  for (int attempt = 0; attempt < 20 && !observed_handover_conflict;
       ++attempt) {
    Transaction a1 = tm.Begin();
    Transaction a2 = tm.Begin();
    Transaction a3 = tm.Begin();
    ASSERT_LT(a1.ID(), a2.ID());
    ASSERT_LT(a2.ID(), a3.ID());
    ASSERT_TRUE(a3.TryAddWriteSet(rp));

    std::atomic<bool> a2_started{false};
    std::atomic<StatusCode> a2_result{StatusCode::kSuccess};
    const auto start = std::chrono::steady_clock::now();
    std::thread waiter([&] {
      a2_started.store(true, std::memory_order_release);
      const Status st = tm.WaitForRowWriteIntent(a2, rp);
      a2_result.store(st.GetCode(), std::memory_order_release);
    });

    while (!a2_started.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    ASSERT_EQ(tm.Abort(a3), Status::kSuccess);
    ASSERT_TRUE(a1.TryAddWriteSet(rp));
    waiter.join();
    const auto elapsed = std::chrono::steady_clock::now() - start;

    const StatusCode code = a2_result.load(std::memory_order_acquire);
    EXPECT_TRUE(code == StatusCode::kConflicts || code == StatusCode::kSuccess);
    EXPECT_LT(elapsed, std::chrono::seconds(2));
    if (code == StatusCode::kConflicts) {
      observed_handover_conflict = true;
    }

    EXPECT_EQ(tm.Abort(a2), Status::kSuccess);
    EXPECT_EQ(tm.Abort(a1), Status::kSuccess);
  }
  EXPECT_TRUE(observed_handover_conflict);

  EXPECT_EQ(tm.Abort(t3), Status::kSuccess);
  EXPECT_EQ(tm.Abort(t2), Status::kSuccess);
  EXPECT_EQ(tm.Abort(t1), Status::kSuccess);
  RemoveLogAndSegments(log_name);
}

TEST(TransactionExtraTest,
     CatalogOnlyPreCommitKeepsCommittedStatusOnDurabilityFailure) {
  const std::string log_name = "cat_only_durable-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  ASSERT_NE(logger_holder, nullptr);
  TransactionManager tm(nullptr, logger_holder.get(), nullptr);

  struct CaptureFinishHook : TransactionFinishHook {
    TransactionStatus observed{TransactionStatus::kUnknown};
    void OnTransactionFinished(TransactionStatus status) noexcept override {
      observed = status;
    }
  };
  auto hook = std::make_shared<CaptureFinishHook>();

  Transaction txn = tm.Begin();
  txn.AddFinishHook(hook);
  txn.MarkCatalogDirty();
  txn.RecordDurabilityDependence(logger_holder->BufferedLSN() + 1024);
  // Stop logger so WaitForWalDurable fails with a durability error.
  ASSERT_EQ(logger_holder->Finish(), Status::kSuccess);

  const Status st = tm.PreCommit(txn);

  EXPECT_NE(st, Status::kSuccess);
  EXPECT_EQ(hook->observed, TransactionStatus::kCommitted);
  RemoveLogAndSegments(log_name);
}

TEST(TransactionExtraTest,
     GcPreservesSnapshotUnderIdleStartAndConcurrentCommit) {
  const std::string log_name = "gc_si_race-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  ASSERT_NE(logger_holder, nullptr);
  TransactionManager tm(nullptr, logger_holder.get(), nullptr);
  tm.SetSynchronousCommit(false);
  const RowPosition rp{11, 0};
  std::string current_heap = "v0";
  {
    Transaction init = tm.Begin();
    ASSERT_TRUE(init.AddWriteSet(rp));
    ASSERT_EQ(init.RegisterVersionWrite(rp, std::nullopt, current_heap),
              Status::kSuccess);
    ASSERT_EQ(tm.PreCommit(init), Status::kSuccess);
    ASSERT_EQ(init.CommitWait(), Status::kSuccess);
  }
  tm.SweepCommittedVersionChains();
  ASSERT_EQ(tm.RuntimeStats().version_chains, 0U);

  std::atomic<bool> stop{false};
  std::vector<std::jthread> gc_workers;
  gc_workers.reserve(2);
  for (int i = 0; i < 2; ++i) {
    gc_workers.emplace_back([&] {
      while (!stop.load(std::memory_order_relaxed)) {
        tm.SweepCommittedVersionChains();
      }
    });
  }

  for (int iter = 1; iter <= 500; ++iter) {
    // At this point no transactions are active, so a racing GC thread observes
    // an empty active_snapshots_ map. Bounding GC by the snapshotted
    // stable_timestamp_ and durable_lsn under transaction_table_lock must
    // prevent erasing the pre-image needed by a reader that starts immediately
    // afterwards and races with a subsequent commit.
    Transaction reader = tm.Begin(/*read_only=*/true);
    const std::string expected_before = current_heap;
    const std::string next_val = "v" + std::to_string(iter);

    {
      Transaction writer = tm.Begin();
      ASSERT_TRUE(writer.AddWriteSet(rp, expected_before));
      ASSERT_EQ(writer.RegisterVersionWrite(rp, expected_before, next_val),
                Status::kSuccess);
      ASSERT_EQ(tm.PreCommit(writer), Status::kSuccess);
      if (iter <= 64 || (iter % 16) == 0) {
        ASSERT_EQ(writer.CommitWait(), Status::kSuccess);
      }
    }
    current_heap = next_val;

    const auto visible = tm.ReadVersion(reader, rp, current_heap);
    ASSERT_EQ(visible.GetStatus(), Status::kSuccess);
    ASSERT_EQ(visible.Value(), std::optional<std::string>(expected_before))
        << "snapshot isolation broken at iter=" << iter;
    ASSERT_EQ(tm.PreCommit(reader), Status::kSuccess);
  }
  stop.store(true, std::memory_order_release);
  gc_workers.clear();

  ASSERT_EQ(logger_holder->WaitForDurable(logger_holder->BufferedLSN()),
            Status::kSuccess);
  tm.SweepCommittedVersionChains();
  EXPECT_EQ(tm.RuntimeStats().version_chains, 0U);
  RemoveLogAndSegments(log_name);
}

TEST(TransactionExtraTest, HotRowCommittedChainGrowsAndTracksEnvGeneration) {
  const std::string log_name = "hot_row_geom-" + RandomString() + ".log";
  auto logger_holder = Logger::Create(log_name).MoveValue();
  ASSERT_NE(logger_holder, nullptr);
  TransactionManager tm(nullptr, logger_holder.get(), nullptr);
  tm.SetSynchronousCommit(false);
  const RowPosition rp{21, 0};
  std::string heap = "init";
  {
    Transaction init = tm.Begin();
    ASSERT_TRUE(init.AddWriteSet(rp));
    ASSERT_EQ(init.RegisterVersionWrite(rp, std::nullopt, heap),
              Status::kSuccess);
    ASSERT_EQ(tm.PreCommit(init), Status::kSuccess);
  }
  Transaction pinned = tm.Begin(/*read_only=*/true);

  constexpr int kUpdates = 512;
  for (int i = 1; i <= kUpdates; ++i) {
    const std::string next = "val_" + std::to_string(i);
    Transaction w = tm.Begin();
    ASSERT_TRUE(w.AddWriteSet(rp, heap));
    ASSERT_EQ(w.RegisterVersionWrite(rp, heap, next), Status::kSuccess);
    ASSERT_EQ(tm.PreCommit(w), Status::kSuccess);
    heap = next;
  }

  const auto pinned_val = tm.ReadVersion(pinned, rp, heap);
  ASSERT_EQ(pinned_val.GetStatus(), Status::kSuccess);
  EXPECT_EQ(pinned_val.Value(), std::optional<std::string>("init"));
  Transaction latest = tm.Begin(/*read_only=*/true);
  const auto latest_val = tm.ReadVersion(latest, rp, heap);
  ASSERT_EQ(latest_val.GetStatus(), Status::kSuccess);
  EXPECT_EQ(latest_val.Value(),
            std::optional<std::string>("val_" + std::to_string(kUpdates)));

  const auto saved =
      platform::GetEnvString("TINYLAMB_DISABLE_INDEX_RESERVATION");
  ASSERT_EQ(platform::SetEnv("TINYLAMB_DISABLE_INDEX_RESERVATION", "4", 1), 0);
  EXPECT_EQ(TransactionManager::ReservationBisectMode(), 4);
  if (saved.has_value()) {
    ASSERT_EQ(platform::SetEnv("TINYLAMB_DISABLE_INDEX_RESERVATION",
                               saved->c_str(), 1),
              0);
  } else {
    ASSERT_EQ(platform::UnsetEnv("TINYLAMB_DISABLE_INDEX_RESERVATION"), 0);
    EXPECT_EQ(TransactionManager::ReservationBisectMode(), 0);
  }

  ASSERT_EQ(tm.PreCommit(pinned), Status::kSuccess);
  ASSERT_EQ(tm.PreCommit(latest), Status::kSuccess);
  ASSERT_EQ(logger_holder->WaitForDurable(logger_holder->BufferedLSN()),
            Status::kSuccess);
  RemoveLogAndSegments(log_name);
}

TEST(TransactionExtraTest, DeadlockDetectorAndBatchedCommitWakeWaitersCleanly) {
  const std::string db_name = "deadlock_lo_" + RandomString() + ".db";
  const std::string log_name = "deadlock_lo_" + RandomString() + ".log";
  auto pm_or = PageManager::Create(db_name);
  ASSERT_TRUE(pm_or.HasValue());
  std::unique_ptr<PageManager> pm = pm_or.MoveValue();
  auto logger_holder = Logger::Create(log_name).MoveValue();
  ASSERT_NE(logger_holder, nullptr);
  {
    TransactionManager tm(pm.get(), logger_holder.get(), nullptr);
    tm.SetSynchronousCommit(false);
    tm.SetDeadlockPolicy(TransactionManager::DeadlockPolicy::kDeadlockDetect);

    // Verify off-lock batched CommitVersions notification wakes a contended
    // waiter across a multi-row transaction.
    const RowPosition target_rp{31, 0};
    {
      Transaction holder = tm.Begin();
      ASSERT_TRUE(holder.AddWriteSet(target_rp));
      ASSERT_EQ(holder.RegisterVersionWrite(target_rp, std::nullopt, "h"),
                Status::kSuccess);
      for (slot_t s = 1; s <= 16; ++s) {
        const RowPosition extra{31, s};
        ASSERT_TRUE(holder.AddWriteSet(extra));
        ASSERT_EQ(holder.RegisterVersionWrite(extra, std::nullopt, "e"),
                  Status::kSuccess);
      }
      std::atomic<bool> waiter_started{false};
      std::atomic<bool> waiter_ok{false};
      std::thread waiter([&] {
        Transaction w = tm.Begin();
        waiter_started.store(true, std::memory_order_release);
        if (w.AddWriteSet(target_rp, "h")) {
          waiter_ok.store(true, std::memory_order_release);
          (void)tm.Abort(w);
        }
      });
      while (!waiter_started.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      ASSERT_EQ(tm.PreCommit(holder), Status::kSuccess);
      waiter.join();
      EXPECT_TRUE(waiter_ok.load(std::memory_order_acquire));
    }

    // Verify AB/BA deadlock wounds one participant cleanly with PageManager
    // wired (exercising NotifyTableTailWaiters outside transaction_table_lock).
    const RowPosition rp_a{32, 0};
    const RowPosition rp_b{33, 0};
    Transaction t1 = tm.Begin();
    Transaction t2 = tm.Begin();
    ASSERT_TRUE(t1.AddWriteSet(rp_a));
    ASSERT_TRUE(t2.AddWriteSet(rp_b));

    std::atomic<bool> t1_got_b{false};
    std::atomic<bool> t2_got_a{false};
    std::thread th1([&] {
      if (t1.AddWriteSet(rp_b)) {
        t1_got_b.store(true, std::memory_order_release);
        (void)tm.Abort(t1);
      } else {
        (void)tm.Abort(t1);
      }
    });
    std::thread th2([&] {
      if (t2.AddWriteSet(rp_a)) {
        t2_got_a.store(true, std::memory_order_release);
        (void)tm.Abort(t2);
      } else {
        (void)tm.Abort(t2);
      }
    });
    th1.join();
    th2.join();

    EXPECT_NE(t1_got_b.load(std::memory_order_acquire),
              t2_got_a.load(std::memory_order_acquire));
    ASSERT_EQ(logger_holder->WaitForDurable(logger_holder->BufferedLSN()),
              Status::kSuccess);
  }
  pm->CloseDatabaseFile();
  pm.reset();
  RemoveLogAndSegments(log_name);
  std::error_code ec;
  std::filesystem::remove(db_name, ec);
  std::filesystem::remove(db_name + ".lock", ec);
}

}  // namespace
}  // namespace tinylamb
