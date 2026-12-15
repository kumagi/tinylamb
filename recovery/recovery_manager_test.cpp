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

#include "recovery/recovery_manager.hpp"

#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <mutex>
#include <span>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/crc32c.hpp"
#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "gtest/gtest.h"
#include "index/lsm_index.hpp"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/page_type.hpp"
#include "recovery/log_record.hpp"
#include "recovery/logger.hpp"
#include "transaction/transaction.hpp"
#include "transaction/transaction_manager.hpp"
#include "type/out_of_line_ref.hpp"

namespace tinylamb {
namespace {

TEST(LogRecordTest, RoundTripSerialization) {
  const std::vector<LogRecord> records = {
      LogRecord::BeginLogRecord(0, 10),
      LogRecord::CommitLogRecord(0, 10),
      LogRecord::AbortLogRecord(0, 10),
      LogRecord::BeginCheckpointLogRecord(),
      LogRecord::InsertingLogRecord(0, 10, 5, 2, "hello_world"),
      LogRecord::UpdatingLogRecord(0, 10, 5, 2, "new_val", "old_val"),
      LogRecord::DeletingLogRecord(0, 10, 5, 2, "deleted_val"),
      LogRecord::SetRowPageNextLogRecord(0, 10, 5, 6, 0),
      LogRecord::SetRowPagePrevLogRecord(0, 10, 5, 4, 0),
      LogRecord::AllocatePageLogRecord(0, 10, 7, PageType::kRowPage),
      LogRecord::DestroyPageLogRecord(0, 10, 7),
      LogRecord::LsmPutLogRecord(0, 10, 3, "lsm_key", "lsm_val", "old", true),
      LogRecord::LsmDeleteLogRecord(0, 10, 3, "lsm_key", "old"),
      LogRecord::LsmDestroyLogRecord(0, 10, 3),
  };

  for (const LogRecord& orig : records) {
    const std::string bytes = orig.Serialize();
    LogRecord decoded;
    ASSERT_GT(decoded.Deserialize(bytes.data()), 0U);
    EXPECT_EQ(decoded, orig);
  }
}

TEST(LogRecordTest, FailedDeserializeLeavesFullyInvalidRecord) {
  // A 0 return means "no bytes consumed": callers may reuse the same
  // LogRecord afterwards, so a failure must never leave half-decoded fields.
  const std::string valid =
      LogRecord::UpdatingLogRecord(0, 10, 5, 2, "new_val", "old_val")
          .Serialize();
  LogRecord decoded;
  ASSERT_GT(decoded.Deserialize(valid.data(), valid.size()), 0U);
  ASSERT_NE(decoded, LogRecord{});
  // A failed decode leaves all fields cleared, but record_lsn is deliberately
  // 0 rather than kUnknownRecordLsn so the record can never be mistaken for a
  // live in-memory record waiting for its LSN assignment.
  LogRecord expected_failed;
  expected_failed.record_lsn = 0;

  // Fails after the field reset (total exceeds the available bytes).
  const std::string truncated = valid.substr(0, valid.size() - 4);
  EXPECT_EQ(decoded.Deserialize(truncated.data(), truncated.size()), 0U);
  EXPECT_EQ(decoded, expected_failed);

  // Fails before the field reset (bad magic) -- must also clear stale state.
  std::string bad_magic = valid;
  bad_magic[0] = static_cast<char>(bad_magic[0] ^ 0xFF);
  EXPECT_EQ(decoded.Deserialize(bad_magic.data(), bad_magic.size()), 0U);
  EXPECT_EQ(decoded, expected_failed);
}

class RecoveryManagerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prefix_ = "recovery_manager_test-" + RandomString();
    Open();
  }

  void Open() {
    tm_.reset();
    rm_.reset();
    logger_.reset();
    pm_.reset();
    pm_ = PageManager::Create(prefix_ + ".db", 64, false).MoveValue();
    logger_ = Logger::Create(prefix_ + ".log").MoveValue();
    rm_ = std::make_unique<RecoveryManager>(prefix_ + ".log", pm_->GetPool(),
                                            logger_->SegmentSize());
    rm_->SetLogger(logger_.get());
    tm_ = std::make_unique<TransactionManager>(pm_.get(), logger_.get(),
                                               rm_.get());
    ASSERT_SUCCESS(rm_->RecoverFrom(0, tm_.get()));
  }

  void TearDown() override {
    tm_.reset();
    rm_.reset();
    logger_.reset();
    pm_.reset();
    std::ignore = std::remove((prefix_ + ".db").c_str());
    std::ignore = std::remove((prefix_ + ".db.ckpt").c_str());
    std::ignore = std::remove((prefix_ + ".db.ckpt.tmp").c_str());
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(".", ec)) {
      // T4188: a failed enumeration or dereference must not silently leave
      // this test's .db.blocks.*/.db.lsm.* debris behind (AGENTS.md §3
      // throwaway-artifact contract); surface it loudly instead.
      if (ec) {
        ADD_FAILURE() << "TearDown directory scan failed: " << ec.message();
        break;
      }
      const std::string fname = entry.path().filename().string();
      if (fname.starts_with(prefix_ + ".db.blocks.") ||
          fname.starts_with(prefix_ + ".db.lsm.")) {
        std::filesystem::remove(entry.path(), ec);
        if (ec) {
          ADD_FAILURE() << "TearDown could not remove " << fname << ": "
                        << ec.message();
        }
      }
    }
    if (ec) {
      ADD_FAILURE() << "TearDown directory iteration error: " << ec.message();
    }
    RemoveLogAndSegments(prefix_ + ".log");
    // Direct Logger::Create / ofstream WALs use these alias paths instead of
    // the fixture's primary log. Clean them here too so a failed ASSERT before
    // a test's own remove() cannot leave debris behind.
    RemoveLogAndSegments(prefix_ + "-size-limit.log");
    RemoveLogAndSegments(prefix_ + "-inflated-length.log");
    RemoveLogAndSegments(prefix_ + "-fixed-inflated-length.log");
    RemoveLogAndSegments(prefix_ + "-small-ring.log");
    RemoveLogAndSegments(prefix_ + "-current-footer.log");
  }

  std::string prefix_;
  std::unique_ptr<PageManager> pm_;
  std::unique_ptr<Logger> logger_;
  std::unique_ptr<RecoveryManager> rm_;
  std::unique_ptr<TransactionManager> tm_;
};

// Both end queries distinguish a missing directory from an empty WAL.
TEST(RecoveryManagerLogEndStatus, PropagatesIoFailure) {
  const std::string dir = "recovery_logend_" + RandomString();
  const std::string missing = dir + "/nested/nope.log";
  {
    RecoveryManager rm(missing, nullptr);
    const StatusOr<lsn_t> end = rm.LogEndStatus();
    ASSERT_FALSE(end.HasValue());
    EXPECT_EQ(end.GetStatus().GetCode(), StatusCode::kIOError);
    EXPECT_EQ(rm.LogEnd().GetStatus(), Status::kIOError);
  }
  std::filesystem::create_directories(dir);
  {
    // Present but empty WAL directory: the scan succeeds and positively
    // reports "no segments" (0), which is the only shape the kCorrupt
    // misdiagnosis guard must accept.
    const std::string empty = dir + "/empty.log";
    RecoveryManager rm(empty, nullptr);
    ASSERT_SUCCESS(rm.LogEndStatus().GetStatus());
    EXPECT_EQ(rm.LogEndStatus().Value(), 0U);
  }
  {
    // A readable unsuffixed segment reports its logical size, not 0.
    const std::string base = dir + "/data.log";
    {
      std::ofstream out(base);
      out << std::string(1234, 'x');
    }
    RecoveryManager rm(base, nullptr);
    ASSIGN_OR_ASSERT_FAIL(lsn_t, end, rm.LogEndStatus());
    EXPECT_EQ(end, 1234U);
  }
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
}

TEST_F(RecoveryManagerTest, TornTailWithoutLoggerIsNotReportedRepaired) {
  const std::string path = prefix_ + "-torn-no-logger.log";
  const std::string valid = LogRecord::BeginLogRecord(0, 10).Serialize();
  const std::string tail = LogRecord::CommitLogRecord(0, 10).Serialize();
  {
    std::ofstream output(path, std::ios::binary);
    output << valid << tail.substr(0, tail.size() / 2);
  }
  RecoveryManager reader(path, nullptr, size_t{64} << 20);
  EXPECT_EQ(reader.RecoverFrom(0, nullptr), Status::kCorrupt);
  EXPECT_EQ(std::filesystem::file_size(path), valid.size() + (tail.size() / 2));
  EXPECT_TRUE(std::filesystem::remove(path));
}

TEST_F(RecoveryManagerTest, ZeroSegmentSizeIsRejectedAtEntryPoints) {
  const std::string path = prefix_ + ".log";
  EXPECT_EQ(Logger::Create(path, 4096, 1, /*segment_size=*/0).GetStatus(),
            StatusCode::kInvalidArgument);
  RecoveryManager reader(path, nullptr, /*segment_size=*/0);
  EXPECT_EQ(reader.LogEndStatus().GetStatus(), StatusCode::kInvalidArgument);
  EXPECT_EQ(reader.RecoverFrom(0, nullptr), StatusCode::kInvalidArgument);
  LogRecord record;
  EXPECT_FALSE(reader.ReadLog(0, &record));
}

TEST_F(RecoveryManagerTest, ReadsRecordLargerThanLoggerRing) {
  const std::string path = prefix_ + "-small-ring.log";
  auto logger = Logger::Create(path, 4096, 1).MoveValue();
  ASSERT_NE(logger, nullptr);
  RecoveryManager reader(path, pm_->GetPool(), logger->SegmentSize());
  reader.SetLogger(logger.get());
  const auto original = LogRecord::LsmPutLogRecord(
      0, 10, 3, "key", std::string(size_t{128} * 1024, 'x'), "", false);
  const auto position = logger->AddLog(original.Serialize());
  ASSERT_TRUE(position.HasValue());
  LogRecord decoded;
  ASSERT_TRUE(reader.ReadLog(position.Value(), &decoded));
  EXPECT_EQ(decoded, original);
  ASSERT_SUCCESS(logger->Finish());
}

// #10844: the current (live) segment's logical-end footer must be validated
// before a read fd is handed out. Otherwise a single corrupted end slot after
// a crash reopen lets ReadAtDetailed compute record boundaries from a broken
// end and read garbage.
TEST_F(RecoveryManagerTest, RejectsCorruptFooterOnCurrentSegment) {
  const std::string path = prefix_ + "-current-footer.log";
  constexpr size_t kSegment = size_t{256} << 10;
  auto created = Logger::Create(path, /*buffer_size=*/4096, /*every_ms=*/1,
                                kSegment, /*preallocate_new_series=*/true);
  ASSERT_SUCCESS(created.GetStatus());
  auto logger = created.MoveValue();
  ASSERT_NE(logger, nullptr);
  ASSERT_TRUE(logger->FixedSizeSegments());

  const std::string payload(size_t{128} * 1024, 'x');
  const auto record =
      LogRecord::LsmPutLogRecord(0, 10, 3, "key", payload, "", false);
  const auto pos = logger->AddLog(record.Serialize());
  ASSERT_TRUE(pos.HasValue());
  ASSERT_SUCCESS(logger->WaitForDurable(pos.Value() + record.Size()));

  // Sanity: with a healthy footer the record is readable from disk through a
  // reader that has the live logger attached (so SegmentFdFor takes the
  // logger-present path). It is larger than the ring, so this really reads
  // the segment file rather than the in-memory buffer.
  {
    RecoveryManager reader(path, nullptr, kSegment);
    reader.SetLogger(logger.get());
    LogRecord decoded;
    EXPECT_TRUE(reader.ReadLog(pos.Value(), &decoded));
  }

  // Damage one end slot's CRC of segment 0 while the logger stays attached.
  const auto seg_path = Logger::SegmentPath(path, 0);
  {
    std::fstream footer(seg_path,
                        std::ios::binary | std::ios::in | std::ios::out);
    ASSERT_TRUE(footer.good());
    footer.seekg(static_cast<std::streamoff>(kSegment + 28));
    char crc_byte = 0;
    footer.read(&crc_byte, 1);
    ASSERT_TRUE(footer.good());
    crc_byte = static_cast<char>(crc_byte ^ 0xFFU);
    footer.seekp(static_cast<std::streamoff>(kSegment + 28));
    footer.write(&crc_byte, 1);
    footer.flush();
    ASSERT_TRUE(footer.good());
  }

  // A fresh reader must now reject the fd for the damaged current segment.
  {
    RecoveryManager reader(path, nullptr, kSegment);
    reader.SetLogger(logger.get());
    LogRecord decoded;
    EXPECT_FALSE(reader.ReadLog(pos.Value(), &decoded));
  }

  ASSERT_SUCCESS(logger->Finish());
}

TEST_F(RecoveryManagerTest, RejectsRecordsLargerThanTheLoggerLimit) {
  // Serialize records directly: AddLog already refuses the second one.
  const size_t overhead = LogRecord::InsertingLogRecord(0, 10, 5, 2, "").Size();
  const size_t max_payload = Logger::kMaxRecordSize - overhead;
  const auto record = [&](size_t size) {
    return LogRecord::InsertingLogRecord(0, 10, 5, 2, std::string(size, 'x'))
        .Serialize();
  };
  const auto path = prefix_ + "-size-limit.log";
  {
    std::ofstream log(path, std::ios::binary);
    log << record(max_payload) << record(max_payload + 1);
    ASSERT_TRUE(log.good());
  }

  // Keep both records inside a single segment; only their per-record length
  // distinguishes them, and both have a valid checksum.
  {
    RecoveryManager reader(path, pm_->GetPool(), size_t{64} << 20);
    LogRecord recovered;
    EXPECT_TRUE(reader.ReadLog(0, &recovered));
    EXPECT_EQ(recovered.Size(), Logger::kMaxRecordSize);
    EXPECT_FALSE(reader.ReadLog(Logger::kMaxRecordSize, &recovered));
  }
  std::filesystem::remove(path);
}

// T10517: an inflated total_len on a non-final record reads short just like a
// genuinely torn final record. Recovery must not auto-truncate that as a torn
// tail: committed records follow it, so without --force it must report
// kCorrupt instead of silently discarding them.
TEST_F(RecoveryManagerTest, InflatedLengthOnNonFinalRecordNeedsForce) {
  const std::string path = prefix_ + "-inflated-length.log";
  std::string first = LogRecord::BeginLogRecord(0, 1).Serialize();
  std::string damaged = LogRecord::BeginLogRecord(first.size(), 2).Serialize();
  std::string committed =
      LogRecord::CommitLogRecord(first.size() + damaged.size(), 2).Serialize();

  // Inflate damaged's total_len past the end of the file so ReadLogDetailed
  // reports kShort at its offset even though `committed` follows it.
  const auto inflated = static_cast<uint32_t>(first.size() + damaged.size() +
                                              committed.size() + 4096);
  ASSERT_GE(inflated, 30U);
  ASSERT_LE(inflated, Logger::kMaxRecordSize);
  std::memcpy(damaged.data() + 4, &inflated, sizeof(inflated));
  {
    std::ofstream log(path, std::ios::binary);
    log << first << damaged << committed;
    ASSERT_TRUE(log.good());
  }

  {
    RecoveryManager rm(path, nullptr, size_t{64} << 20);
    rm.SetTornTailTruncationAllowedForInstance(false);
    EXPECT_EQ(rm.RecoverFrom(0, nullptr), Status::kCorrupt);
  }
  {
    // Force permits truncation but cannot repair without a logger.
    RecoveryManager forced(path, nullptr, size_t{64} << 20);
    forced.SetTornTailTruncationAllowedForInstance(true);
    EXPECT_EQ(forced.RecoverFrom(0, nullptr), Status::kCorrupt);
  }
  std::filesystem::remove(path);
}

TEST_F(RecoveryManagerTest, FixedSegmentRejectsDamageInsidePublishedEnd) {
  const std::string path = prefix_ + "-fixed-inflated-length.log";
  constexpr size_t kSegment = 4096;
  const std::string first = LogRecord::BeginLogRecord(0, 1).Serialize();
  const std::string damaged =
      LogRecord::BeginLogRecord(first.size(), 2).Serialize();
  const std::string committed =
      LogRecord::CommitLogRecord(first.size() + damaged.size(), 2).Serialize();
  const size_t published_end = first.size() + damaged.size() + committed.size();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Logger>, fixed,
                          Logger::Create(path, 4096, 1, kSegment, true));
    ASSERT_TRUE(fixed->FixedSizeSegments());
    ASSERT_SUCCESS(fixed->AddLog(first + damaged + committed).GetStatus());
    ASSERT_SUCCESS(fixed->Finish());
  }
  {
    std::fstream segment(path, std::ios::binary | std::ios::in | std::ios::out);
    const auto inflated = static_cast<uint32_t>(published_end + 1);
    segment.seekp(static_cast<std::streamoff>(first.size() + 4));
    segment.write(reinterpret_cast<const char*>(&inflated), sizeof(inflated));
    ASSERT_TRUE(segment.good());
  }
  RecoveryManager reader(path, nullptr, kSegment);
  reader.SetTornTailTruncationAllowedForInstance(false);
  ASSERT_EQ(reader.LogEndStatus().Value(), published_end);
  EXPECT_EQ(reader.RecoverFrom(0, nullptr), Status::kCorrupt);
  EXPECT_EQ(reader.LogEndStatus().Value(), published_end);
  ASSERT_FALSE(reader.RecoveryTornTailTruncated());
}

TEST_F(RecoveryManagerTest, ReplaysCommittedAndIgnoresUncommittedLosers) {
  page_id_t block_pid = 0;
  page_id_t lsm_root = 0;
  slot_t committed_slot = 0;

  {
    Transaction txn = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                          pm_->AllocateNewPage(txn, PageType::kRowPage));
    block_pid = page->PageID();
    ASSIGN_OR_ASSERT_FAIL(slot_t, s, page->Insert(txn, "committed_row"));
    committed_slot = s;
    page.PageUnlock();

    ASSIGN_OR_ASSERT_FAIL(LsmIndex, idx, LsmIndex::Open(txn));
    lsm_root = idx.Root();
    ASSERT_SUCCESS(idx.Insert(txn, "k_committed", "v_committed"));
    ASSERT_SUCCESS(txn.PreCommit());
  }

  // Start a loser transaction that writes to WAL and modifies in-memory state,
  // then simulate a sudden crash without aborting or committing!
  {
    Transaction loser = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, page, pm_->GetPage(block_pid));
    ASSERT_SUCCESS(page->Update(loser, committed_slot, "loser_overwrite"));
    page.PageUnlock();
    LsmIndex idx(lsm_root);
    ASSERT_SUCCESS(idx.Insert(loser, "k_loser", "v_loser"));
    // Flush the loser's WAL records to disk before crashing.
    ASSERT_SUCCESS(logger_->WaitForDurable(logger_->BufferedLSN()));
    pm_->DropAllPages();
    // Detach loser without running runtime Abort: simulates process death.
    loser = Transaction();
  }

  // Reopen and run commit-filtered fuzzy recovery.
  Open();

  Transaction verify = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page, pm_->GetPage(block_pid));
  ASSIGN_OR_ASSERT_FAIL(std::string_view, row,
                        page->Read(verify, committed_slot));
  EXPECT_EQ(row, "committed_row");
  page.PageUnlock();

  LsmIndex idx(lsm_root);
  ASSIGN_OR_ASSERT_FAIL(std::string, val, idx.Read(verify, "k_committed"));
  EXPECT_EQ(val, "v_committed");
  EXPECT_EQ(idx.Read(verify, "k_loser").GetStatus(), Status::kNotExists);
  ASSERT_SUCCESS(verify.PreCommit());
}

TEST_F(RecoveryManagerTest,
       RecoveryTxnBitmapHandlesSpacedAndAbortedTransactions) {
  std::vector<page_id_t> committed_pids;
  committed_pids.reserve(64);
  std::vector<slot_t> committed_slots;
  committed_slots.reserve(64);
  std::vector<std::string> committed_values;
  committed_values.reserve(64);
  std::vector<page_id_t> aborted_pids;
  aborted_pids.reserve(64);

  for (int i = 0; i < 64; ++i) {
    Transaction txn = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, p,
                          pm_->AllocateNewPage(txn, PageType::kRowPage));
    const page_id_t pid = p->PageID();
    if (i % 4 == 0) {
      aborted_pids.push_back(pid);
      p.PageUnlock();
      ASSERT_SUCCESS(txn.Abort());
      continue;
    }
    const std::string value = "txn_val_" + std::to_string(i);
    ASSIGN_OR_ASSERT_FAIL(slot_t, slot, p->Insert(txn, value));
    committed_pids.push_back(pid);
    committed_slots.push_back(slot);
    committed_values.push_back(value);
    p.PageUnlock();
    ASSERT_SUCCESS(txn.PreCommit());
    if (i == 31) {
      ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));
    }
  }

  ASSERT_SUCCESS(logger_->WaitForDurable(logger_->BufferedLSN()));
  pm_->DropAllPages();
  Open();

  Transaction verify = tm_->Begin();
  for (size_t i = 0; i < committed_pids.size(); ++i) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, p, pm_->GetPage(committed_pids[i]));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, got,
                          p->Read(verify, committed_slots[i]));
    EXPECT_EQ(std::string(got), committed_values[i]);
    p.PageUnlock();
  }
  ASSERT_SUCCESS(verify.PreCommit());
}

// T2115: the LogRecord stream form rendered `type` as a raw uint8 and
// printed the pid/slot numeric_limits::max() sentinels for record kinds
// that never touch them (BEGIN/COMMIT/ABORT/checkpoints).  Names now,
// and location fields only when real.
TEST(LogRecordDumpTest, RendersTypeNameAndSuppressesSentinelLocation) {
  std::ostringstream oss;
  oss << LogRecord(1, 2, LogType::kBegin);
  EXPECT_EQ(oss.str(), "{prev:1 txn:2 type:kBegin}");

  LogRecord insert(3, 4, LogType::kInsertRow);
  insert.pid = 7;
  insert.slot = 2;
  oss.str("");
  oss << insert;
  EXPECT_EQ(oss.str(), "{prev:3 txn:4 type:kInsertRow pid:7 slot:2}");

  oss.str("");
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  const auto invalid_log_type = static_cast<LogType>(200);
  oss << LogRecord(5, 6, invalid_log_type);
  EXPECT_EQ(oss.str(), "{prev:5 txn:6 type:kInvalid}");

  for (const LogRecord& rec : {
           LogRecord::CommitLogRecord(1, 2),
           LogRecord::AbortLogRecord(1, 2),
           LogRecord::BeginCheckpointLogRecord(),
           LogRecord(0, 0, LogType::kEndCheckpoint),
           LogRecord::AllocatePageLogRecord(1, 2, 10, PageType::kRowPage),
           LogRecord::DestroyPageLogRecord(1, 2, 10),
           LogRecord::CompensateUpdatingLogRecord(1, 2, 10, 1, "r"),
           LogRecord::DeletingLogRecord(1, 2, 10, 1, "u"),
           LogRecord::SetRowPageNextLogRecord(1, 2, 10, 11, 0),
           LogRecord::SetRowPagePrevLogRecord(1, 2, 10, 9, 0),
           LogRecord::LsmPutLogRecord(1, 2, 5, "k", "v", "", false),
           LogRecord::LsmDeleteLogRecord(1, 2, 5, "k", "v"),
           LogRecord::LsmDestroyLogRecord(1, 2, 5),
       }) {
    std::ostringstream rec_oss;
    rec_oss << rec;
    EXPECT_FALSE(rec_oss.str().empty());
  }
}

TEST_F(RecoveryManagerTest,
       MissingWalAndNonEmptySnapshotAreRejectedOrAccepted) {
  const std::string prefix = "missing_wal_test-" + RandomString();
  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    RecoveryManager rm(prefix + ".log", pm->GetPool(), 4096);
    TransactionManager tm(pm.get(), nullptr, &rm);
    EXPECT_EQ(rm.RecoverFrom(0, &tm), Status::kSuccess);

    {
      std::ofstream out(prefix + ".db", std::ios::binary | std::ios::trunc);
      out << "non_empty_snapshot";
    }
    EXPECT_EQ(rm.RecoverFrom(0, &tm), Status::kCorrupt);
  }
  std::ignore = std::remove((prefix + ".db").c_str());
}

TEST_F(RecoveryManagerTest, ZeroSegmentSizeAndCorruptMetaRejectOperations) {
  const std::string prefix = "rm_err_test-" + RandomString();
  auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
  RecoveryManager zero_rm(prefix + ".log", pm->GetPool(), 0);
  TransactionManager tm(pm.get(), nullptr, &zero_rm);

  EXPECT_EQ(zero_rm.RecoverFrom(0, &tm), Status::kInvalidArgument);
  EXPECT_EQ(zero_rm.LogStart(), 0U);
  EXPECT_FALSE(zero_rm.LogEndStatus().HasValue());
  LogRecord unused_rec;
  EXPECT_FALSE(zero_rm.ReadLog(0, &unused_rec));
  EXPECT_FALSE(zero_rm.ValidLogEnd(0).HasValue());
  std::ostringstream rm_oss;
  rm_oss << zero_rm;
  EXPECT_NE(rm_oss.str().find("RecoveryManager("), std::string::npos);

  {
    std::ofstream bad_meta(Logger::SegmentMetadataPath(prefix + ".log"),
                           std::ios::binary | std::ios::trunc);
    bad_meta << "CORRUPT_META_BYTES";
  }
  RecoveryManager bad_meta_rm(prefix + ".log", pm->GetPool(), 4096);
  EXPECT_EQ(bad_meta_rm.LogStart(), 0U);
  EXPECT_FALSE(bad_meta_rm.LogEndStatus().HasValue());
  EXPECT_EQ(bad_meta_rm.RecoverFrom(0, &tm), Status::kCorrupt);

  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(prefix + ".log");
}

TEST_F(RecoveryManagerTest, SegmentFdCacheEvictsOldestAcrossManySegments) {
  const std::string prefix = "rm_fdcache-" + RandomString();
  constexpr size_t kSeg = 1024;
  auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
  auto logger = Logger::Create(prefix + ".log", 64, 1, kSeg, true).MoveValue();
  std::vector<lsn_t> lsns;
  for (int i = 0; i < 40; ++i) {
    LogRecord rec =
        LogRecord::InsertingLogRecord(0, 1, 1, i, std::string(320, 'x'));
    ASSIGN_OR_ASSERT_FAIL(lsn_t, lsn, logger->AddLog(rec.Serialize()));
    lsns.push_back(lsn);
  }
  ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));
  logger.reset();

  RecoveryManager rm(prefix + ".log", pm->GetPool(), kSeg);
  EXPECT_NE(rm.DebugReadStatusFor(lsns.back() + 100000), 0U);
  for (const lsn_t lsn : lsns) {
    LogRecord out;
    ASSERT_TRUE(rm.ReadLog(lsn, &out));
  }
  LogRecord first_again;
  ASSERT_TRUE(rm.ReadLog(lsns.front(), &first_again));

  lsn_t next_lsn = 0;
  LogRecord fwd;
  EXPECT_EQ(rm.ReadWalRecordForward(lsns.front(), &fwd, &next_lsn),
            RecoveryManager::WalScanStep::kRecord);
  EXPECT_EQ(next_lsn, lsns.front() + fwd.Size());

  // Advance through records to hit a fixed-segment pre-roll padding skip.
  bool saw_padding_skip = false;
  lsn_t cursor = 0;
  for (int steps = 0; steps < 64; ++steps) {
    lsn_t step_next = 0;
    LogRecord step_rec;
    const auto step = rm.ReadWalRecordForward(cursor, &step_rec, &step_next);
    if (step == RecoveryManager::WalScanStep::kPaddingSkip) {
      saw_padding_skip = true;
      EXPECT_GT(step_next, cursor);
      break;
    }
    if (step != RecoveryManager::WalScanStep::kRecord) {
      break;
    }
    cursor = step_next;
  }
  EXPECT_TRUE(saw_padding_skip);

  const auto log_end = rm.LogEndStatus();
  ASSERT_TRUE(log_end.HasValue());
  EXPECT_EQ(rm.ReadWalRecordForward(log_end.Value() + 1024, &fwd, &next_lsn),
            RecoveryManager::WalScanStep::kUnavailable);
  const auto valid_end = rm.ValidLogEnd(0);
  ASSERT_TRUE(valid_end.HasValue());
  EXPECT_EQ(valid_end.Value(), log_end.Value());

  // Overwrite middle bytes in segment 0 with junk and confirm kCorrupt step.
  {
    std::fstream seg0(Logger::SegmentPath(prefix + ".log", 0),
                      std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(seg0.good());
    seg0.seekp(static_cast<std::streamoff>(lsns[1]));
    const std::string garbage(16, '\x7f');
    seg0.write(garbage.data(), static_cast<std::streamsize>(garbage.size()));
  }
  RecoveryManager corrupt_rm(prefix + ".log", pm->GetPool(), kSeg);
  EXPECT_EQ(corrupt_rm.ReadWalRecordForward(lsns[1], &fwd, &next_lsn),
            RecoveryManager::WalScanStep::kCorrupt);

  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(prefix + ".log");
}

TEST_F(RecoveryManagerTest, MultiSegmentSpanningRecordAndDestroyLogRecovery) {
  const std::string prefix = "rm_multiseg-" + RandomString();
  constexpr size_t kSeg = 512;
  page_id_t pid1 = 0;
  page_id_t pid2 = 0;
  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    auto logger =
        Logger::Create(prefix + ".log", 128, 1, kSeg, false).MoveValue();
    RecoveryManager rm(prefix + ".log", pm->GetPool(), kSeg);
    rm.SetLogger(logger.get());
    TransactionManager tm(pm.get(), logger.get(), &rm);

    Transaction t1 = tm.Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, p1,
                          pm->AllocateNewPage(t1, PageType::kRowPage));
    pid1 = p1->PageID();
    ASSERT_TRUE(p1->Insert(t1, std::string(20, 'a')).HasValue());
    p1.PageUnlock();
    // Verify oversized record exceeds segment_size, then append records that
    // roll across multiple 512-byte segments via pre-roll padding.
    EXPECT_EQ(t1.InsertLog(pid1, 0, std::string(1100, 'z')).GetStatus(),
              Status::kTooBigData);
    for (int k = 0; k < 4; ++k) {
      ASSERT_TRUE(t1.InsertLog(pid1, 0, std::string(300, 'a' + k)).HasValue());
    }
    ASSERT_SUCCESS(t1.PreCommit());

    Transaction t2 = tm.Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, p2,
                          pm->AllocateNewPage(t2, PageType::kRowPage));
    pid2 = p2->PageID();
    Page* raw_p2 = &*p2;
    p2.PageReleaseLatch();
    ASSERT_SUCCESS(pm->DestroyPage(t2, raw_p2));
    ASSERT_SUCCESS(t2.PreCommit());
    EXPECT_GT(pid2, 0U);
    ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));
  }

  auto pm2 = PageManager::Create(prefix + ".db", 64, false).MoveValue();
  RecoveryManager rm2(prefix + ".log", pm2->GetPool(), kSeg);
  TransactionManager tm2(pm2.get(), nullptr, &rm2);
  ASSERT_SUCCESS(rm2.RecoverFrom(0, &tm2));

  // Verify legacy log migration to segmented log via Logger::Create.
  const std::string leg_prefix = "rm_legacy_mig-" + RandomString();
  {
    auto leg_log =
        Logger::Create(leg_prefix + ".log", 64, 1, 2048, false).MoveValue();
    ASSERT_TRUE(leg_log->AddLog(LogRecord::CommitLogRecord(0, 1).Serialize())
                    .HasValue());
    ASSERT_SUCCESS(leg_log->Finish());
  }
  std::ignore = std::remove(
      Logger::SegmentMetadataPath(leg_prefix + ".log").string().c_str());
  {
    auto reopened =
        Logger::Create(leg_prefix + ".log", 64, 1, 512, false).MoveValue();
    EXPECT_GE(reopened->BufferedLSN(), 0U);
    EXPECT_NE(reopened->TruncateTo(reopened->BufferedLSN() + 100),
              Status::kSuccess);
    EXPECT_FALSE(reopened->ConfirmRecoveryEnd(0));
    ASSERT_SUCCESS(reopened->Finish());
  }
  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(prefix + ".log");
  RemoveLogAndSegments(leg_prefix + ".log");
}

TEST_F(RecoveryManagerTest, TornTailRejectionAndLoggerTruncationRepair) {
  const std::string prefix = "rm_torn_repair-" + RandomString();
  constexpr size_t kSeg = 2048;
  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    auto logger =
        Logger::Create(prefix + ".log", 512, 1, kSeg, false).MoveValue();
    RecoveryManager rm(prefix + ".log", pm->GetPool(), kSeg);
    TransactionManager tm(pm.get(), logger.get(), &rm);

    Transaction tx = tm.Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, p,
                          pm->AllocateNewPage(tx, PageType::kRowPage));
    p.PageUnlock();
    ASSERT_SUCCESS(tx.PreCommit());
    ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));
    EXPECT_TRUE(logger->Finish().ok());
  }

  {
    std::ofstream app(prefix + ".log", std::ios::binary | std::ios::app);
    ASSERT_TRUE(app.good());
    const std::string garbage(40, '\x5a');
    app.write(garbage.data(), static_cast<std::streamsize>(garbage.size()));
  }

  RecoveryManager::SetTornTailTruncationAllowed(false);
  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    RecoveryManager rm(prefix + ".log", pm->GetPool(), kSeg);
    TransactionManager tm(pm.get(), nullptr, &rm);
    EXPECT_EQ(rm.RecoverFrom(0, &tm), Status::kCorrupt);
  }

  RecoveryManager::SetTornTailTruncationAllowed(true);
  struct ResetTornFlag {
    ResetTornFlag() = default;
    ResetTornFlag(const ResetTornFlag&) = delete;
    ResetTornFlag& operator=(const ResetTornFlag&) = delete;
    ResetTornFlag(ResetTornFlag&&) = delete;
    ResetTornFlag& operator=(ResetTornFlag&&) = delete;
    ~ResetTornFlag() { RecoveryManager::SetTornTailTruncationAllowed(false); }
  } reset_flag;
  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    RecoveryManager rm(prefix + ".log", pm->GetPool(), kSeg);
    TransactionManager tm(pm.get(), nullptr, &rm);
    EXPECT_EQ(rm.RecoverFrom(0, &tm), Status::kCorrupt);
  }
  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    auto logger =
        Logger::Create(prefix + ".log", 512, 1, kSeg, false).MoveValue();
    RecoveryManager rm(prefix + ".log", pm->GetPool(), kSeg);
    rm.SetLogger(logger.get());
    TransactionManager tm(pm.get(), logger.get(), &rm);
    ASSERT_SUCCESS(rm.RecoverFrom(0, &tm));
    EXPECT_TRUE(rm.RecoveryTornTailTruncated());
    ASSERT_SUCCESS(logger->Finish());
  }

  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(prefix + ".log");
}

TEST_F(RecoveryManagerTest, RejectsInvalidCheckpointAnchorsAndSuspectTornTail) {
  const std::string prefix = "recovery_anchor_test-" + RandomString();
  constexpr size_t kSeg = 256;

  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    auto logger =
        Logger::Create(prefix + ".log", 512, 1, kSeg, false).MoveValue();
    ASSERT_SUCCESS(logger->Finish());
    RecoveryManager rm(prefix + ".log", pm->GetPool(), kSeg);
    TransactionManager tm(pm.get(), nullptr, &rm);

    EXPECT_EQ(rm.RecoverFrom(16, &tm), Status::kCorrupt);
  }
  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(prefix + ".log");

  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    auto logger =
        Logger::Create(prefix + ".log", 512, 1, kSeg, false).MoveValue();
    lsn_t end_lsn = 0;
    {
      TransactionManager tm(pm.get(), logger.get(), nullptr);
      Transaction t = tm.Begin();
      for (int i = 0; i < 6; ++i) {
        ASSERT_SUCCESS(t.InsertLog(1, i, std::string(40, 'r')).GetStatus());
      }
      ASSERT_SUCCESS(t.PreCommit());
      end_lsn = logger->BufferedLSN();
      ASSERT_SUCCESS(logger->WaitForDurable(end_lsn));
    }
    logger->AdviseOldBytesDurable(kSeg);
    ASSERT_GE(logger->RecycleUpTo(kSeg), 1U);
    ASSERT_SUCCESS(logger->Finish());
    logger.reset();

    RecoveryManager rm(prefix + ".log", pm->GetPool(), kSeg);
    TransactionManager rec_tm(pm.get(), nullptr, &rm);
    EXPECT_EQ(rm.RecoverFrom(0, &rec_tm), Status::kCorrupt);
    EXPECT_EQ(rm.RecoverFrom(1, &rec_tm), Status::kCorrupt);
    EXPECT_EQ(rm.RecoverFrom(end_lsn + 64, &rec_tm), Status::kCorrupt);
  }
  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(prefix + ".log");

  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    auto logger =
        Logger::Create(prefix + ".log", 512, 1, kSeg, false).MoveValue();
    {
      TransactionManager tm(pm.get(), logger.get(), nullptr);
      Transaction t = tm.Begin();
      ASSERT_SUCCESS(t.InsertLog(1, 0, "seed").GetStatus());
      ASSERT_SUCCESS(t.PreCommit());
      ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));
    }
    ASSERT_SUCCESS(logger->Finish());
    logger.reset();

    // Craft a short-header torn record whose trailing bytes hide another
    // valid LogRecord, forcing ClassifyTailDamage to classify kSuspect.
    const LogRecord hidden = LogRecord::BeginCheckpointLogRecord();
    const std::string hidden_bytes = hidden.Serialize();
    LogRecord big =
        LogRecord::InsertingLogRecord(0, 1, 1, 0, std::string(80, 't'));
    const std::string big_bytes = big.Serialize();
    {
      std::ofstream app(prefix + ".log", std::ios::binary | std::ios::app);
      ASSERT_TRUE(app.good());
      app.write(big_bytes.data(), 12);
      app.write(hidden_bytes.data(),
                static_cast<std::streamsize>(hidden_bytes.size()));
    }

    RecoveryManager::SetTornTailTruncationAllowed(true);
    struct ResetTornFlag {
      ResetTornFlag() = default;
      ResetTornFlag(const ResetTornFlag&) = delete;
      ResetTornFlag& operator=(const ResetTornFlag&) = delete;
      ResetTornFlag(ResetTornFlag&&) = delete;
      ResetTornFlag& operator=(ResetTornFlag&&) = delete;
      ~ResetTornFlag() { RecoveryManager::SetTornTailTruncationAllowed(false); }
    } reset_flag;
    RecoveryManager rm(prefix + ".log", pm->GetPool(), kSeg);
    TransactionManager rec_tm(pm.get(), nullptr, &rm);
    EXPECT_EQ(rm.RecoverFrom(0, &rec_tm), Status::kCorrupt);
  }
  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(prefix + ".log");
}

TEST_F(RecoveryManagerTest,
       RejectsTruncatedCrcValidRecordsAndUsesEmergencyRecoveryBudget) {
  auto resign_crc = [](std::string buf) {
    const auto total = static_cast<uint32_t>(buf.size());
    std::memcpy(buf.data() + 4, &total, sizeof(total));
    const uint32_t crc = Crc32C(buf.data(), buf.size() - sizeof(uint32_t));
    std::memcpy(buf.data() + buf.size() - sizeof(uint32_t), &crc, sizeof(crc));
    return buf;
  };

  const std::vector<LogRecord> samples = {
      LogRecord::AllocatePageLogRecord(0, 1, 2, PageType::kRowPage),
      LogRecord::SetRowPageNextLogRecord(0, 1, 2, 3, 4),
      LogRecord::InsertingLogRecord(0, 1, 2, 3, "redo"),
      LogRecord::DeletingLogRecord(0, 1, 2, 3, "undo"),
      LogRecord::UpdatingLogRecord(0, 1, 2, 3, "redo", "undo"),
      LogRecord::LsmPutLogRecord(0, 1, 2, "key", "val", "prev", true),
      LogRecord::LsmDeleteLogRecord(0, 1, 2, "key", "prev"),
  };
  for (const LogRecord& sample : samples) {
    const std::string valid = sample.Serialize();
    const size_t body_len = valid.size() - sizeof(uint32_t);
    for (size_t trunc_len = 8; trunc_len < body_len; ++trunc_len) {
      std::string malformed = valid.substr(0, trunc_len);
      malformed.append(sizeof(uint32_t), '\0');
      malformed = resign_crc(std::move(malformed));
      LogRecord parsed;
      EXPECT_EQ(parsed.Deserialize(malformed.data(), malformed.size()), 0U);
    }
  }

  const std::string base_begin = LogRecord::BeginLogRecord(0, 1).Serialize();
  ASSERT_GE(base_begin.size(), 10U);
  {
    std::string bad_zero = base_begin;
    bad_zero[bad_zero.size() - 6] = 0;
    LogRecord parsed;
    EXPECT_EQ(parsed.Deserialize(resign_crc(bad_zero).data(), bad_zero.size()),
              0U);
  }
  {
    std::string bad_high = base_begin;
    bad_high[bad_high.size() - 6] = 99;
    LogRecord parsed;
    EXPECT_EQ(parsed.Deserialize(resign_crc(bad_high).data(), bad_high.size()),
              0U);
  }
  {
    std::string bad_flags = base_begin;
    bad_flags[bad_flags.size() - 5] = 0x10;
    LogRecord parsed;
    EXPECT_EQ(
        parsed.Deserialize(resign_crc(bad_flags).data(), bad_flags.size()), 0U);
  }
  {
    std::string trailing = base_begin.substr(0, base_begin.size() - 4);
    trailing.push_back('\x01');
    trailing.append(sizeof(uint32_t), '\0');
    trailing = resign_crc(std::move(trailing));
    LogRecord parsed;
    EXPECT_EQ(parsed.Deserialize(trailing.data(), trailing.size()), 0U);
  }

  const std::string prefix = "rm_emerg-" + RandomString();
  page_id_t destroyed_pid = 0;
  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    auto logger = Logger::Create(prefix + ".log").MoveValue();
    RecoveryManager rm(prefix + ".log", pm->GetPool(), logger->SegmentSize());
    rm.SetLogger(logger.get());
    TransactionManager tm(pm.get(), logger.get(), &rm);
    Transaction t1 = tm.Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, p1,
                          pm->AllocateNewPage(t1, PageType::kRowPage));
    destroyed_pid = p1->PageID();
    ASSERT_TRUE(p1->Insert(t1, "row").HasValue());
    p1.PageUnlock();
    ASSERT_SUCCESS(
        t1.DestroyPageLog(destroyed_pid, PageType::kRowPage, "").GetStatus());
    ASSERT_SUCCESS(t1.PreCommit());
    ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));
    ASSERT_SUCCESS(logger->Finish());
  }
  {
    struct ResetMem {
      ResetMem() = default;
      ResetMem(const ResetMem&) = delete;
      ResetMem& operator=(const ResetMem&) = delete;
      ResetMem(ResetMem&&) = delete;
      ResetMem& operator=(ResetMem&&) = delete;
      ~ResetMem() {
        ProcessMemoryBudget::Global().SetTestMemoryFailCountdown(0);
      }
    } reset_mem;
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    RecoveryManager rm(prefix + ".log", pm->GetPool(), 16ULL << 20);
    TransactionManager rec_tm(pm.get(), nullptr, &rm);
    ProcessMemoryBudget::Global().SetTestMemoryFailCountdown(1);
    ASSERT_SUCCESS(rm.RecoverFrom(0, &rec_tm));
  }
  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(prefix + ".log");
}

TEST_F(RecoveryManagerTest, AutoTruncatesZeroPaddedWalTailWithinSegment) {
  const std::string prefix = "rm_zerotail-" + RandomString();
  lsn_t valid_end = 0;
  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    auto logger = Logger::Create(prefix + ".log").MoveValue();
    RecoveryManager rm(prefix + ".log", pm->GetPool(), logger->SegmentSize());
    rm.SetLogger(logger.get());
    TransactionManager tm(pm.get(), logger.get(), &rm);
    Transaction t1 = tm.Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, p1,
                          pm->AllocateNewPage(t1, PageType::kRowPage));
    ASSERT_TRUE(p1->Insert(t1, "row").HasValue());
    p1.PageUnlock();
    ASSERT_SUCCESS(t1.PreCommit());
    ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));
    valid_end = logger->BufferedLSN();
    ASSERT_SUCCESS(logger->Finish());
  }

  {
    std::ofstream pad(prefix + ".log", std::ios::binary | std::ios::app);
    ASSERT_TRUE(pad.good());
    const std::string zeros(64, '\0');
    pad.write(zeros.data(), static_cast<std::streamsize>(zeros.size()));
  }

  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    auto logger = Logger::Create(prefix + ".log").MoveValue();
    RecoveryManager rm(prefix + ".log", pm->GetPool(), logger->SegmentSize());
    rm.SetLogger(logger.get());
    TransactionManager tm(pm.get(), logger.get(), &rm);

    ASSERT_SUCCESS(rm.RecoverFrom(0, &tm));
    EXPECT_EQ(logger->BufferedLSN(), valid_end);
    ASSERT_SUCCESS(logger->Finish());
  }

  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(prefix + ".log");
}

TEST_F(RecoveryManagerTest,
       HandlesEmptyLogStartSpanningTrailingCommitPreRollAndMaxTxnId) {
  const std::string missing_log = "rm_missing-" + RandomString() + ".log";
  RecoveryManager empty_rm(missing_log, nullptr, 4096);
  EXPECT_EQ(empty_rm.LogStart(), 0U);
  EXPECT_EQ(empty_rm.RecoverFrom(0, nullptr), Status::kSuccess);

  const std::string span_prefix = "rm_span-" + RandomString();
  {
    const std::string rec1 =
        LogRecord::UpdatingLogRecord(0, 1, 2, 3, std::string(140, 'r'),
                                     std::string(140, 'u'))
            .Serialize();
    const std::string rec2 = LogRecord::CommitLogRecord(0, 1).Serialize();
    const std::string rec3 = LogRecord::BeginLogRecord(0, 2).Serialize();
    const std::string rec4 = LogRecord::CommitLogRecord(0, 2).Serialize();
    std::ofstream raw(span_prefix + ".log", std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(raw.good());
    raw.write(rec1.data(), static_cast<std::streamsize>(rec1.size()));
    raw.write(rec2.data(), static_cast<std::streamsize>(rec2.size()));
    raw.write(rec3.data(), static_cast<std::streamsize>(rec3.size()));
    raw.write(rec4.data(), static_cast<std::streamsize>(rec4.size()));
  }
  {
    auto logger =
        Logger::Create(span_prefix + ".log", 1024, 1, 128, false).MoveValue();
    RecoveryManager rm(span_prefix + ".log", nullptr, logger->SegmentSize());
    rm.SetLogger(logger.get());

    ASSERT_SUCCESS(rm.RecoverFrom(0, nullptr));
    ASSERT_SUCCESS(logger->Finish());
  }
  RemoveLogAndSegments(span_prefix + ".log");

  const std::string preroll_prefix = "rm_preroll-" + RandomString();
  {
    auto pm =
        PageManager::Create(preroll_prefix + ".db", 64, false).MoveValue();
    auto logger =
        Logger::Create(preroll_prefix + ".log", 1024, 1, 128, true).MoveValue();
    const std::string r1 =
        LogRecord::UpdatingLogRecord(0, 1, 0, 0, std::string(30, 'a'),
                                     std::string(20, 'b'))
            .Serialize();
    ASSERT_GE(r1.size(), 70U);
    ASSERT_LT(r1.size(), 128U);
    ASSERT_TRUE(logger->AddLog(r1).HasValue());
    ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));
    ASSERT_TRUE(logger->AddLog(r1).HasValue());
    ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));
    ASSERT_SUCCESS(logger->Finish());
  }
  {
    auto pm =
        PageManager::Create(preroll_prefix + ".db", 64, false).MoveValue();
    auto logger = Logger::Create(preroll_prefix + ".log", 1024, 1, 128, false)
                      .MoveValue();
    RecoveryManager rm(preroll_prefix + ".log", pm->GetPool(), 128);
    rm.SetLogger(logger.get());
    TransactionManager tm(pm.get(), logger.get(), &rm);
    ASSERT_SUCCESS(rm.RecoverFrom(0, &tm));
    ASSERT_SUCCESS(logger->Finish());
  }
  std::ignore = std::remove((preroll_prefix + ".db").c_str());
  RemoveLogAndSegments(preroll_prefix + ".log");

  const std::string max_prefix = "rm_maxtxn-" + RandomString();
  {
    auto logger =
        Logger::Create(max_prefix + ".log", 1024, 1, 4096, false).MoveValue();
    const std::string max_rec =
        LogRecord::CommitLogRecord(0, std::numeric_limits<txn_id_t>::max())
            .Serialize();
    ASSERT_TRUE(logger->AddLog(max_rec).HasValue());
    ASSERT_SUCCESS(logger->Finish());
  }
  {
    RecoveryManager rm(max_prefix + ".log", nullptr, 4096);
    EXPECT_EQ(rm.RecoverFrom(0, nullptr).GetCode(), StatusCode::kCorrupt);
  }
  RemoveLogAndSegments(max_prefix + ".log");
}

TEST_F(RecoveryManagerTest, RecoverFromDiscardsOutOfLineStagingOnFailure) {
  const std::string prefix = "rm_ool_staging-" + RandomString();
  auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
  OutOfLineValueId val_id;
  val_id.bytes.fill(0x42);
  const std::string raw_id = val_id.ToRawBytes();

  {
    std::ofstream wal(prefix + ".log", std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(wal.good());
    const std::string r1 = LogRecord::BeginLogRecord(0, 1).Serialize();
    const std::string r2 =
        LogRecord::ValueChunkLogRecord(0, 1, raw_id, 1, "stale").Serialize();
    const std::string r3 =
        LogRecord::ValueSealLogRecord(0, 1, raw_id, 5, 5, 1, 0xdeadbeefU)
            .Serialize();
    const std::string r4 = LogRecord::CommitLogRecord(0, 1).Serialize();
    wal.write(r1.data(), static_cast<std::streamsize>(r1.size()));
    wal.write(r2.data(), static_cast<std::streamsize>(r2.size()));
    wal.write(r3.data(), static_cast<std::streamsize>(r3.size()));
    wal.write(r4.data(), static_cast<std::streamsize>(r4.size()));
  }

  RecoveryManager rm_fail(prefix + ".log", pm->GetPool(), 4096);
  const Status first_st = rm_fail.RecoverFrom(0, nullptr);

  EXPECT_EQ(first_st.GetCode(), StatusCode::kCorrupt);

  const std::string payload = "hello";
  {
    std::ofstream wal(prefix + ".log", std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(wal.good());
    const std::string r1 = LogRecord::BeginLogRecord(0, 1).Serialize();
    const std::string r2 =
        LogRecord::ValueChunkLogRecord(0, 1, raw_id, 0, payload).Serialize();
    const std::string r3 =
        LogRecord::ValueSealLogRecord(0, 1, raw_id, payload.size(),
                                      static_cast<uint32_t>(payload.size()), 1,
                                      Crc32cOf(payload.data(), payload.size()))
            .Serialize();
    const std::string r4 = LogRecord::CommitLogRecord(0, 1).Serialize();
    wal.write(r1.data(), static_cast<std::streamsize>(r1.size()));
    wal.write(r2.data(), static_cast<std::streamsize>(r2.size()));
    wal.write(r3.data(), static_cast<std::streamsize>(r3.size()));
    wal.write(r4.data(), static_cast<std::streamsize>(r4.size()));
  }

  RecoveryManager rm_retry(prefix + ".log", pm->GetPool(), 4096);
  const Status retry_st = rm_retry.RecoverFrom(0, nullptr);

  EXPECT_EQ(retry_st, Status::kSuccess);
  EXPECT_TRUE(
      pm->GetOutOfLineStore().HasCommittedValue(val_id, payload.size()));

  pm.reset();
  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(prefix + ".log");
}

TEST_F(RecoveryManagerTest,
       OutOfLineStoreLoadDirectoryRejectsDuplicateSegmentAndValueIds) {
  const std::string prefix = "ool_dup_dir-" + RandomString();
  auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
  OutOfLineStore& store = pm->GetOutOfLineStore();
  const std::string payload(128, 'z');
  uint32_t chunk_count = 0;
  uint32_t whole_crc = 0;
  ASSIGN_OR_ASSERT_FAIL(
      OutOfLineValueId, val_id,
      store.StagePendingValue(1, payload, 128, &chunk_count, &whole_crc));
  (void)val_id;
  store.CommitTxn(1);
  ASSERT_SUCCESS(store.PackCommittedToSegments());

  std::string encoded;
  ASSERT_SUCCESS(store.SerializeDirectory(&encoded));
  // Header is 28 bytes (magic:4, version:4, next_seg:8, active_seg:8,
  // seg_count:4); 1 SegmentMeta is 25 bytes (id:8, committed_end:8,
  // stored_frame_bytes:8, sealed:1); val_count is 4 bytes at offset 53.
  ASSERT_GT(encoded.size(), 57U);

  auto set_u32_le = [](std::string* buf, size_t off, uint32_t v) {
    (*buf)[off + 0] = static_cast<char>(v & 0xFFU);
    (*buf)[off + 1] = static_cast<char>((v >> 8U) & 0xFFU);
    (*buf)[off + 2] = static_cast<char>((v >> 16U) & 0xFFU);
    (*buf)[off + 3] = static_cast<char>((v >> 24U) & 0xFFU);
  };

  std::string dup_seg = encoded;
  set_u32_le(&dup_seg, 24, 2);
  dup_seg.insert(53, encoded.substr(28, 25));

  const Status dup_seg_status = store.LoadDirectory(dup_seg);

  EXPECT_EQ(dup_seg_status.GetCode(), StatusCode::kCorrupt);

  std::string dup_val = encoded;
  set_u32_le(&dup_val, 53, 2);
  dup_val.append(encoded.substr(57));

  const Status dup_val_status = store.LoadDirectory(dup_val);

  EXPECT_EQ(dup_val_status.GetCode(), StatusCode::kCorrupt);

  EXPECT_EQ(store.LoadDirectory(encoded), Status::kSuccess);

  pm.reset();
  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(prefix + ".log");
}

TEST_F(RecoveryManagerTest, FailedOpenLeavesLegacyWalAndSidecarUntouched) {
  const std::string prefix = "rm_legacy_fail_closed-" + RandomString();
  const std::string log_path = prefix + ".log";
  constexpr size_t kSeg = 120;
  const std::string corrupt_payload(122, '\x5a');
  {
    std::ofstream out(log_path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(out.good());
    out.write(corrupt_payload.data(),
              static_cast<std::streamsize>(corrupt_payload.size()));
    ASSERT_TRUE(out.good());
  }

  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Logger>, logger,
                          Logger::Create(log_path, 4096, 1, kSeg, false));
    RecoveryManager rm(log_path, pm->GetPool(), logger->SegmentSize());
    rm.SetLogger(logger.get());
    TransactionManager tm(pm.get(), logger.get(), &rm);

    const Status recovered = rm.RecoverFrom(0, &tm);

    EXPECT_EQ(recovered.GetCode(), StatusCode::kCorrupt);
    ASSERT_SUCCESS(logger->Finish());
  }

  std::error_code ec;
  EXPECT_EQ(std::filesystem::file_size(log_path, ec), corrupt_payload.size());
  EXPECT_FALSE(std::filesystem::exists(Logger::SegmentPath(log_path, 1), ec));
  EXPECT_FALSE(
      std::filesystem::exists(Logger::SegmentMetadataPath(log_path), ec));

  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(log_path);
}

TEST_F(RecoveryManagerTest, ValidOversizedLegacyWalMigratesAfterRecoverFrom) {
  const std::string prefix = "rm_legacy_valid_mig-" + RandomString();
  const std::string log_path = prefix + ".log";
  constexpr size_t kSeg = 120;
  std::string valid_stream;
  for (txn_id_t tid = 1; tid <= 6; ++tid) {
    valid_stream.append(LogRecord::CommitLogRecord(0, tid).Serialize());
  }
  ASSERT_GT(valid_stream.size(), kSeg);
  {
    std::ofstream out(log_path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(out.good());
    out.write(valid_stream.data(),
              static_cast<std::streamsize>(valid_stream.size()));
    ASSERT_TRUE(out.good());
  }

  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Logger>, logger,
                          Logger::Create(log_path, 4096, 1, kSeg, false));
    RecoveryManager rm(log_path, pm->GetPool(), logger->SegmentSize());
    rm.SetLogger(logger.get());
    TransactionManager tm(pm.get(), logger.get(), &rm);

    ASSERT_SUCCESS(rm.RecoverFrom(0, &tm));
    ASSERT_SUCCESS(logger->Finish());
  }

  std::error_code ec;
  EXPECT_EQ(std::filesystem::file_size(log_path, ec), kSeg);
  EXPECT_TRUE(std::filesystem::exists(Logger::SegmentPath(log_path, 1), ec));
  EXPECT_TRUE(
      std::filesystem::exists(Logger::SegmentMetadataPath(log_path), ec));

  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(log_path);
}

TEST_F(RecoveryManagerTest,
       ForceTruncationReportsDroppedRecordsAndCommittedTxns) {
  const std::string prefix = "rm_force_loss_report-" + RandomString();
  const std::string log_path = prefix + ".log";
  constexpr size_t kSeg = 4096;

  std::string wal_bytes;
  wal_bytes.append(LogRecord::BeginLogRecord(0, 1).Serialize());
  wal_bytes.append(LogRecord::CommitLogRecord(0, 1).Serialize());
  const lsn_t valid_end = wal_bytes.size();
  wal_bytes.append(24, '\x5a');
  const lsn_t first_dropped = wal_bytes.size();
  wal_bytes.append(LogRecord::BeginLogRecord(0, 2).Serialize());
  wal_bytes.append(LogRecord::CommitLogRecord(0, 2).Serialize());
  wal_bytes.append(LogRecord::BeginLogRecord(0, 3).Serialize());
  wal_bytes.append(LogRecord::CommitLogRecord(0, 3).Serialize());
  const lsn_t last_dropped_end = wal_bytes.size();
  {
    std::ofstream out(log_path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(out.good());
    out.write(wal_bytes.data(), static_cast<std::streamsize>(wal_bytes.size()));
    ASSERT_TRUE(out.good());
  }

  std::string stderr_output;
  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Logger>, logger,
                          Logger::Create(log_path, 4096, 1, kSeg, false));
    RecoveryManager rm(log_path, pm->GetPool(), logger->SegmentSize());
    rm.SetLogger(logger.get());
    rm.SetTornTailTruncationAllowedForInstance(true);
    TransactionManager tm(pm.get(), logger.get(), &rm);

    testing::internal::CaptureStderr();
    const Status recovered = rm.RecoverFrom(0, &tm);
    stderr_output = testing::internal::GetCapturedStderr();

    ASSERT_SUCCESS(recovered);
    EXPECT_TRUE(rm.RecoveryTornTailTruncated());
    ASSERT_SUCCESS(logger->Finish());
  }

  const std::string expected_lsn_range =
      "dropped 4 records (LSN " + std::to_string(first_dropped) + ".." +
      std::to_string(last_dropped_end) + ") including 2 committed transactions";
  EXPECT_NE(stderr_output.find(expected_lsn_range), std::string::npos)
      << stderr_output;
  EXPECT_NE(stderr_output.find("[" + std::to_string(valid_end) + ".." +
                               std::to_string(wal_bytes.size()) + ")"),
            std::string::npos)
      << stderr_output;

  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(log_path);
}

TEST_F(RecoveryManagerTest, ZeroByteMiddleFixedSegmentRejectedAsCorrupt) {
  const std::string prefix = "zero_mid_fixed_" + RandomString();
  const std::string log_path = prefix + ".log";
  constexpr size_t kSeg = 128;

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Logger>, logger,
                          Logger::Create(log_path, 4096, 1, kSeg, true));
    // Fill segment 0, segment 1, and segment 2 with valid records.
    for (int i = 1; i <= 12; ++i) {
      const auto owner = static_cast<txn_id_t>(i);
      ASSERT_TRUE(
          logger->AddLog(LogRecord::BeginLogRecord(0, owner).Serialize())
              .HasValue());
      ASSERT_TRUE(
          logger->AddLog(LogRecord::CommitLogRecord(0, owner).Serialize())
              .HasValue());
    }
    ASSERT_SUCCESS(logger->Finish());
  }

  ASSERT_TRUE(std::filesystem::exists(Logger::SegmentPath(log_path, 0)));
  ASSERT_TRUE(std::filesystem::exists(Logger::SegmentPath(log_path, 1)));
  ASSERT_TRUE(std::filesystem::exists(Logger::SegmentPath(log_path, 2)));

  // Truncate middle segment 1 to 0 bytes (external corruption).
  {
    std::ofstream trunc(Logger::SegmentPath(log_path, 1),
                        std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(trunc.good());
  }

  RecoveryManager rm(log_path, nullptr, kSeg);
  const Status st = rm.RecoverFrom(0, nullptr);

  EXPECT_EQ(st.GetCode(), StatusCode::kCorrupt);

  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(log_path);
}

TEST_F(RecoveryManagerTest,
       MultiSegmentBufferedTwoPassRecoveryWithPreRollAndTornTail) {
  const std::string prefix = "rm_buf_2pass_" + RandomString();
  const std::string log_path = prefix + ".log";
  // Use 64 KiB segments so >2.5 MiB of WAL records span ~45 segments,
  // exercising both multi-segment parallel Pass 1, pre-roll zero-padding,
  // read-ahead refills, uncommitted losers, and torn-tail truncation.
  constexpr size_t kSeg = size_t{64} << 10;
  constexpr int kCommittedTxns = 40;
  constexpr int kPagesPerTxn = 16;
  constexpr int kRowsPerPage = 4;
  const std::string payload_pad(800, 'p');
  std::vector<page_id_t> committed_pids;
  committed_pids.reserve(static_cast<size_t>(kCommittedTxns) *
                         static_cast<size_t>(kPagesPerTxn));
  page_id_t loser_pid = 0;
  lsn_t clean_end = 0;

  {
    auto pm = PageManager::Create(prefix + ".db", 128, false).MoveValue();
    auto logger =
        Logger::Create(log_path, size_t{1} << 20, 1, kSeg, false).MoveValue();
    RecoveryManager rm(log_path, pm->GetPool(), kSeg);
    rm.SetLogger(logger.get());
    TransactionManager tm(pm.get(), logger.get(), &rm);

    for (int t = 0; t < kCommittedTxns; ++t) {
      Transaction tx = tm.Begin();
      for (int p = 0; p < kPagesPerTxn; ++p) {
        ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                              pm->AllocateNewPage(tx, PageType::kRowPage));
        committed_pids.push_back(page->PageID());
        for (int r = 0; r < kRowsPerPage; ++r) {
          const std::string row = "t" + std::to_string(t) + "_p" +
                                  std::to_string(p) + "_r" + std::to_string(r) +
                                  "_" + payload_pad;
          ASSERT_TRUE(page->Insert(tx, row).HasValue());
        }
        page.PageUnlock();
      }
      ASSERT_SUCCESS(tx.PreCommit());
    }

    Transaction loser = tm.Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, lp,
                          pm->AllocateNewPage(loser, PageType::kRowPage));
    loser_pid = lp->PageID();
    ASSERT_TRUE(lp->Insert(loser, "loser_" + payload_pad).HasValue());
    lp.PageUnlock();
    ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));
    clean_end = logger->BufferedLSN();
    // Finish the logger before `loser` goes out of scope to simulate a crash
    // before any abort record reaches the WAL.
    ASSERT_SUCCESS(logger->Finish());
  }

  bool any_seg = false;
  ASSIGN_OR_ASSERT_FAIL(uint64_t, highest_seg,
                        Logger::FindHighestSegment(log_path, &any_seg));
  ASSERT_TRUE(any_seg);
  ASSERT_GT(highest_seg, 20U);

  const std::string torn_rec =
      LogRecord::InsertingLogRecord(0, 999999, 1, 0, std::string(120, 'q'))
          .Serialize();
  {
    std::ofstream tail_out(Logger::SegmentPath(log_path, highest_seg),
                           std::ios::binary | std::ios::app);
    ASSERT_TRUE(tail_out.good());
    tail_out.write(torn_rec.data(),
                   static_cast<std::streamsize>(torn_rec.size() / 2));
    ASSERT_TRUE(tail_out.good());
  }

  {
    auto pm = PageManager::Create(prefix + ".db", 128, false).MoveValue();
    auto logger =
        Logger::Create(log_path, size_t{1} << 20, 1, kSeg, false).MoveValue();
    RecoveryManager rm(log_path, pm->GetPool(), kSeg);
    rm.SetLogger(logger.get());
    TransactionManager tm(pm.get(), logger.get(), &rm);

    ASSERT_SUCCESS(rm.RecoverFrom(0, &tm));
    EXPECT_TRUE(rm.RecoveryTornTailTruncated());
    EXPECT_EQ(logger->BufferedLSN(), clean_end);

    Transaction verify = tm.Begin();
    for (int t = 0; t < kCommittedTxns; ++t) {
      const page_id_t first_pid =
          committed_pids[static_cast<size_t>(t) *
                         static_cast<size_t>(kPagesPerTxn)];
      ASSIGN_OR_ASSERT_FAIL(PageRef, page, pm->GetPage(first_pid));
      ASSIGN_OR_ASSERT_FAIL(std::string_view, first_row, page->Read(verify, 0));
      EXPECT_TRUE(first_row.starts_with("t" + std::to_string(t) + "_p0_r0_"));
      ASSIGN_OR_ASSERT_FAIL(std::string_view, last_row,
                            page->Read(verify, kRowsPerPage - 1));
      EXPECT_TRUE(last_row.starts_with("t" + std::to_string(t) + "_p0_r" +
                                       std::to_string(kRowsPerPage - 1) + "_"));
      page.PageUnlock();
    }
    EXPECT_FALSE(pm->GetPage(loser_pid).HasValue());
    ASSERT_SUCCESS(verify.PreCommit());
    ASSERT_SUCCESS(logger->Finish());
  }

  std::ignore = std::remove((prefix + ".db").c_str());
  RemoveLogAndSegments(log_path);
}

TEST_F(RecoveryManagerTest, ReadFdLruCacheHoldsMoreThanEightSegmentsNoThrash) {
  const std::string prefix = "rm_fd_lru_" + RandomString();
  const std::string log_path = prefix + ".log";
  constexpr size_t kSeg = 256;
  constexpr size_t kHotSegments = 24;
  constexpr size_t kTotalSegments = 72;
  std::vector<lsn_t> seg_lsns;
  seg_lsns.reserve(kTotalSegments);

  {
    auto logger = Logger::Create(log_path, 4096, 1, kSeg, false).MoveValue();
    const std::string rec_bytes =
        LogRecord::InsertingLogRecord(0, 1, 1, 0, std::string(150, 'x'))
            .Serialize();
    ASSERT_GT(rec_bytes.size(), kSeg / 2);
    ASSERT_LT(rec_bytes.size(), kSeg);
    for (size_t s = 0; s < kTotalSegments; ++s) {
      ASSIGN_OR_ASSERT_FAIL(lsn_t, lsn, logger->AddLog(rec_bytes));
      seg_lsns.push_back(lsn);
    }
    ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));
    ASSERT_SUCCESS(logger->Finish());
  }

  RecoveryManager rm(log_path, nullptr, kSeg);
  LogRecord rec;
  for (size_t pass = 0; pass < 3; ++pass) {
    for (size_t s = 0; s < kHotSegments; ++s) {
      ASSERT_TRUE(rm.ReadLog(seg_lsns[s], &rec));
    }
  }

  EXPECT_EQ(rm.CachedReadFdCountForTest(), kHotSegments);
  EXPECT_EQ(rm.ReadFdOpenCountForTest(), kHotSegments);

  for (size_t s = 0; s < kTotalSegments; ++s) {
    ASSERT_TRUE(rm.ReadLog(seg_lsns[s], &rec));
  }

  EXPECT_EQ(rm.CachedReadFdCountForTest(), RecoveryManager::kMaxCachedReadFds);
  const uint64_t opens_before_mru = rm.ReadFdOpenCountForTest();
  ASSERT_TRUE(rm.ReadLog(seg_lsns.back(), &rec));
  EXPECT_EQ(rm.ReadFdOpenCountForTest(), opens_before_mru);

  RemoveLogAndSegments(log_path);
}

class ScopedLogCleanup {
 public:
  explicit ScopedLogCleanup(std::string log_path) : path(std::move(log_path)) {}
  ScopedLogCleanup(const ScopedLogCleanup&) = delete;
  ScopedLogCleanup& operator=(const ScopedLogCleanup&) = delete;
  ScopedLogCleanup(ScopedLogCleanup&&) = delete;
  ScopedLogCleanup& operator=(ScopedLogCleanup&&) = delete;
  ~ScopedLogCleanup() { RemoveLogAndSegments(path); }

  std::string path;
};

TEST_F(RecoveryManagerTest,
       ReadWalRecordsAtLsnsSkipsIntraAndCrossSegmentGapsAndCorruptSkips) {
  ScopedLogCleanup cleanup(prefix_ + "-sparse.log");
  const std::string& log_path = cleanup.path;
  constexpr size_t kSeg = size_t{4} << 20;
  constexpr txn_id_t kTargetTxn = 42;
  constexpr txn_id_t kForeignTxn = 99;
  const std::string foreign_payload(size_t{700} << 10, 'f');

  std::vector<LogRecord> expected_records;
  std::vector<lsn_t> target_lsns;
  lsn_t corrupt_gap_lsn = 0;
  lsn_t seg1_corrupt_lsn = 0;
  lsn_t end_lsn = 0;

  {
    ASSIGN_OR_ASSERT_FAIL(
        std::unique_ptr<Logger>, logger,
        Logger::Create(log_path, size_t{1} << 20, 1, kSeg, false));

    const LogRecord r0 = LogRecord::BeginLogRecord(0, kTargetTxn);
    ASSIGN_OR_ASSERT_FAIL(lsn_t, lsn0, logger->AddLog(r0.Serialize()));
    expected_records.push_back(r0);
    target_lsns.push_back(lsn0);

    for (int i = 0; i < 4; ++i) {
      const LogRecord foreign =
          LogRecord::InsertingLogRecord(0, kForeignTxn, 1, i, foreign_payload);
      ASSIGN_OR_ASSERT_FAIL(lsn_t, flsn, logger->AddLog(foreign.Serialize()));
      if (i == 0) {
        corrupt_gap_lsn = flsn;
      }
    }

    const LogRecord r1 = LogRecord::InsertingLogRecord(
        lsn0, kTargetTxn, 7, 1, "intra_seg_after_readahead_jump");
    ASSIGN_OR_ASSERT_FAIL(lsn_t, lsn1, logger->AddLog(r1.Serialize()));
    ASSERT_EQ(Logger::SegmentIndex(lsn1, kSeg), 0U);
    ASSERT_GT(lsn1, size_t{2} << 20);
    expected_records.push_back(r1);
    target_lsns.push_back(lsn1);

    const LogRecord r2 = LogRecord::UpdatingLogRecord(lsn1, kTargetTxn, 7, 2,
                                                      "new_val", "old_val");
    ASSIGN_OR_ASSERT_FAIL(lsn_t, lsn2, logger->AddLog(r2.Serialize()));
    ASSERT_EQ(Logger::SegmentIndex(lsn2, kSeg), 0U);
    expected_records.push_back(r2);
    target_lsns.push_back(lsn2);

    int foreign_seq = 10;
    while (Logger::SegmentIndex(logger->BufferedLSN(), kSeg) < 2) {
      const LogRecord foreign = LogRecord::InsertingLogRecord(
          0, kForeignTxn, 1, foreign_seq++, foreign_payload);
      ASSIGN_OR_ASSERT_FAIL(lsn_t, flsn, logger->AddLog(foreign.Serialize()));
      if (Logger::SegmentIndex(flsn, kSeg) == 1 && seg1_corrupt_lsn == 0) {
        seg1_corrupt_lsn = flsn;
      }
    }
    ASSERT_NE(seg1_corrupt_lsn, 0U);

    const LogRecord r3 = LogRecord::CommitLogRecord(lsn2, kTargetTxn);
    ASSIGN_OR_ASSERT_FAIL(lsn_t, lsn3, logger->AddLog(r3.Serialize()));
    ASSERT_EQ(Logger::SegmentIndex(lsn3, kSeg), 2U);
    expected_records.push_back(r3);
    target_lsns.push_back(lsn3);

    end_lsn = logger->BufferedLSN();
    ASSERT_SUCCESS(logger->WaitForDurable(end_lsn));
    ASSERT_SUCCESS(logger->Finish());
  }

  {
    std::fstream seg0(Logger::SegmentPath(log_path, 0),
                      std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(seg0.good());
    seg0.seekp(static_cast<std::streamoff>(corrupt_gap_lsn));
    const std::string junk(64, '\x5a');
    seg0.write(junk.data(), static_cast<std::streamsize>(junk.size()));
    ASSERT_TRUE(seg0.good());
  }
  {
    std::fstream seg1(Logger::SegmentPath(log_path, 1),
                      std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(seg1.good());
    seg1.seekp(static_cast<std::streamoff>(seg1_corrupt_lsn % kSeg));
    const std::string junk(64, '\x7f');
    seg1.write(junk.data(), static_cast<std::streamsize>(junk.size()));
    ASSERT_TRUE(seg1.good());
  }

  RecoveryManager rm(log_path, nullptr, kSeg);
  std::vector<lsn_t> got_lsns;
  std::vector<LogRecord> got_records;
  std::vector<size_t> got_sizes;
  constexpr lsn_t kSentinelFailedLsn = std::numeric_limits<lsn_t>::max();
  lsn_t failed_lsn = kSentinelFailedLsn;

  const auto sparse_step = rm.ReadWalRecordsAtLsns(
      target_lsns, end_lsn,
      [&](lsn_t rec_lsn, LogRecord& rec, size_t bytes) {
        got_lsns.push_back(rec_lsn);
        got_records.push_back(rec);
        got_sizes.push_back(bytes);
        return true;
      },
      &failed_lsn);

  EXPECT_EQ(sparse_step, RecoveryManager::WalScanStep::kRecord);
  EXPECT_EQ(failed_lsn, kSentinelFailedLsn);
  EXPECT_EQ(got_lsns, target_lsns);
  EXPECT_EQ(got_records, expected_records);
  ASSERT_EQ(got_sizes.size(), expected_records.size());
  for (size_t i = 0; i < expected_records.size(); ++i) {
    EXPECT_EQ(got_sizes[i], expected_records[i].Size());
  }
  EXPECT_EQ(rm.ReadFdOpenCountForTest(), 2U);

  lsn_t walk_failed_lsn = kSentinelFailedLsn;
  const auto full_walk_step = rm.WalkWalRecordsForward(
      0, end_lsn, [](lsn_t, LogRecord&, size_t) {}, &walk_failed_lsn);

  EXPECT_EQ(full_walk_step, RecoveryManager::WalScanStep::kCorrupt);
  EXPECT_EQ(walk_failed_lsn, corrupt_gap_lsn);
}

TEST_F(RecoveryManagerTest, ReadWalRecordsAtLsnsReadsMixedDiskAndRingBuffer) {
  ScopedLogCleanup cleanup(prefix_ + "-sparse-ring.log");
  const std::string& log_path = cleanup.path;
  constexpr size_t kSeg = size_t{64} << 10;
  constexpr txn_id_t kTargetTxn = 11;
  constexpr txn_id_t kForeignTxn = 22;

  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Logger>, logger,
      Logger::Create(log_path, size_t{64} << 10, 1, kSeg, false));
  struct SyncPauseGate {
    SyncPauseGate() = default;
    SyncPauseGate(const SyncPauseGate&) = delete;
    SyncPauseGate& operator=(const SyncPauseGate&) = delete;
    SyncPauseGate(SyncPauseGate&&) = delete;
    SyncPauseGate& operator=(SyncPauseGate&&) = delete;
    ~SyncPauseGate() { Release(); }

    std::mutex mu;
    std::condition_variable cv;
    bool armed = false;
    bool entered = false;
    bool released = false;

    void Release() {
      {
        std::scoped_lock lk(mu);
        armed = false;
        released = true;
      }
      cv.notify_all();
      Logger::SetBeforeSyncHookForTest({});
    }
  } gate;

  const LogRecord r0 = LogRecord::BeginLogRecord(0, kTargetTxn);
  ASSIGN_OR_ASSERT_FAIL(lsn_t, lsn0, logger->AddLog(r0.Serialize()));
  const LogRecord foreign_disk = LogRecord::InsertingLogRecord(
      0, kForeignTxn, 1, 0, std::string(120, 'd'));
  ASSERT_TRUE(logger->AddLog(foreign_disk.Serialize()).HasValue());
  ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));

  Logger::SetBeforeSyncHookForTest([&](int) {
    std::unique_lock lk(gate.mu);
    if (!gate.armed) {
      return 0;
    }
    gate.armed = false;
    gate.entered = true;
    gate.cv.notify_all();
    gate.cv.wait(lk, [&] { return gate.released; });
    return 0;
  });
  {
    std::scoped_lock lk(gate.mu);
    gate.armed = true;
  }
  const LogRecord trigger_sync = LogRecord::BeginLogRecord(0, kForeignTxn + 1);
  ASSERT_TRUE(logger->AddLog(trigger_sync.Serialize()).HasValue());
  {
    std::unique_lock lk(gate.mu);
    gate.cv.wait(lk, [&] { return gate.entered; });
  }

  const LogRecord r1 = LogRecord::InsertingLogRecord(lsn0, kTargetTxn, 3, 0,
                                                     "in_ring_buffer_first");
  ASSIGN_OR_ASSERT_FAIL(lsn_t, lsn1, logger->AddLog(r1.Serialize()));
  const LogRecord foreign_ring = LogRecord::InsertingLogRecord(
      0, kForeignTxn, 1, 1, std::string(180, 'r'));
  ASSERT_TRUE(logger->AddLog(foreign_ring.Serialize()).HasValue());
  const LogRecord r2 = LogRecord::CommitLogRecord(lsn1, kTargetTxn);
  ASSIGN_OR_ASSERT_FAIL(lsn_t, lsn2, logger->AddLog(r2.Serialize()));
  const lsn_t end_lsn = logger->BufferedLSN();
  // r0 is durable on disk while [lsn1, end_lsn) has not even reached pwrite yet
  // (CommitLSN/flushed_lsn_ == lsn1 is expected when trigger_sync was written
  // right before parking in before_sync_hook).
  ASSERT_GE(logger->CommittedLSN(), lsn0 + r0.Serialize().size());
  ASSERT_LE(logger->CommittedLSN(), lsn1);
  ASSERT_LT(lsn1, end_lsn);
  const std::vector<lsn_t> lsns{lsn0, lsn1, lsn2};
  const std::vector<LogRecord> expected{r0, r1, r2};

  RecoveryManager rm_attached(log_path, nullptr, kSeg);
  rm_attached.SetLogger(logger.get());
  std::vector<LogRecord> got_attached;
  const auto step_attached = rm_attached.ReadWalRecordsAtLsns(
      lsns, end_lsn, [&](lsn_t, LogRecord& rec, size_t) {
        got_attached.push_back(rec);
        return true;
      });

  RecoveryManager rm_fallback(log_path, nullptr, kSeg);
  std::vector<LogRecord> got_fallback;
  const auto step_fallback = rm_fallback.ReadWalRecordsAtLsns(
      lsns, end_lsn,
      [&](lsn_t, LogRecord& rec, size_t) {
        got_fallback.push_back(rec);
        return true;
      },
      nullptr, logger.get());

  EXPECT_EQ(step_attached, RecoveryManager::WalScanStep::kRecord);
  EXPECT_EQ(got_attached, expected);
  EXPECT_EQ(step_fallback, RecoveryManager::WalScanStep::kRecord);
  EXPECT_EQ(got_fallback, expected);

  gate.Release();
  ASSERT_SUCCESS(logger->Finish());
}

TEST_F(RecoveryManagerTest,
       ReadWalRecordsAtLsnsHandlesEmptyEarlyStopAndErrors) {
  ScopedLogCleanup cleanup(prefix_ + "-sparse-errors.log");
  ScopedLogCleanup preroll_cleanup(prefix_ + "-sparse-preroll.log");
  const std::string& log_path = cleanup.path;
  constexpr size_t kSeg = 4096;

  const LogRecord r0 = LogRecord::BeginLogRecord(0, 1);
  const LogRecord r1 = LogRecord::InsertingLogRecord(0, 1, 2, 0, "payload");
  const LogRecord r2 = LogRecord::CommitLogRecord(0, 1);
  lsn_t lsn0 = 0;
  lsn_t lsn1 = 0;
  lsn_t lsn2 = 0;
  lsn_t end_lsn = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Logger>, logger,
                          Logger::Create(log_path, 4096, 1, kSeg, false));
    ASSIGN_OR_ASSERT_FAIL(lsn_t, p0, logger->AddLog(r0.Serialize()));
    ASSIGN_OR_ASSERT_FAIL(lsn_t, p1, logger->AddLog(r1.Serialize()));
    ASSIGN_OR_ASSERT_FAIL(lsn_t, p2, logger->AddLog(r2.Serialize()));
    lsn0 = p0;
    lsn1 = p1;
    lsn2 = p2;
    end_lsn = logger->BufferedLSN();
    ASSERT_SUCCESS(logger->WaitForDurable(end_lsn));
    ASSERT_SUCCESS(logger->Finish());
  }

  RecoveryManager rm(log_path, nullptr, kSeg);
  constexpr lsn_t kSentinel = std::numeric_limits<lsn_t>::max();

  lsn_t failed_empty = kSentinel;
  bool empty_called = false;
  const auto empty_step = rm.ReadWalRecordsAtLsns(
      {}, end_lsn,
      [&](lsn_t, LogRecord&, size_t) {
        empty_called = true;
        return true;
      },
      &failed_empty);

  EXPECT_EQ(empty_step, RecoveryManager::WalScanStep::kRecord);
  EXPECT_FALSE(empty_called);
  EXPECT_EQ(failed_empty, kSentinel);

  std::vector<lsn_t> early_lsns;
  lsn_t failed_early = kSentinel;
  const std::vector<lsn_t> stop_input{lsn0, lsn1, lsn2};
  const auto early_step = rm.ReadWalRecordsAtLsns(
      stop_input, end_lsn,
      [&](lsn_t rec_lsn, LogRecord&, size_t) {
        early_lsns.push_back(rec_lsn);
        return rec_lsn != lsn1;
      },
      &failed_early);

  EXPECT_EQ(early_step, RecoveryManager::WalScanStep::kRecord);
  EXPECT_EQ(early_lsns, (std::vector<lsn_t>{lsn0, lsn1}));
  EXPECT_EQ(failed_early, kSentinel);

  lsn_t failed_oob_eq = kSentinel;
  const std::vector<lsn_t> oob_eq_input{lsn0, end_lsn};
  const auto oob_eq_step = rm.ReadWalRecordsAtLsns(
      oob_eq_input, end_lsn, [](lsn_t, LogRecord&, size_t) { return true; },
      &failed_oob_eq);

  EXPECT_EQ(oob_eq_step, RecoveryManager::WalScanStep::kCorrupt);
  EXPECT_EQ(failed_oob_eq, end_lsn);

  lsn_t failed_oob_gt = kSentinel;
  const std::vector<lsn_t> oob_gt_input{end_lsn + 16};
  const auto oob_gt_step = rm.ReadWalRecordsAtLsns(
      oob_gt_input, end_lsn, [](lsn_t, LogRecord&, size_t) { return true; },
      &failed_oob_gt);

  EXPECT_EQ(oob_gt_step, RecoveryManager::WalScanStep::kCorrupt);
  EXPECT_EQ(failed_oob_gt, end_lsn + 16);

  lsn_t failed_truncated = kSentinel;
  const std::vector<lsn_t> truncated_input{lsn0, lsn1};
  const auto truncated_step = rm.ReadWalRecordsAtLsns(
      truncated_input, lsn1 + 10,
      [](lsn_t, LogRecord&, size_t) { return true; }, &failed_truncated);

  EXPECT_EQ(truncated_step, RecoveryManager::WalScanStep::kCorrupt);
  EXPECT_EQ(failed_truncated, lsn1);

  lsn_t failed_unsorted = kSentinel;
  const std::vector<lsn_t> unsorted_input{lsn1, lsn0};
  const auto unsorted_step = rm.ReadWalRecordsAtLsns(
      unsorted_input, end_lsn, [](lsn_t, LogRecord&, size_t) { return true; },
      &failed_unsorted);

  EXPECT_EQ(unsorted_step, RecoveryManager::WalScanStep::kCorrupt);
  EXPECT_EQ(failed_unsorted, lsn0);

  lsn_t failed_unavail = kSentinel;
  const std::vector<lsn_t> unavail_input{lsn0, end_lsn + 64};
  const auto unavail_step = rm.ReadWalRecordsAtLsns(
      unavail_input, end_lsn + 1024,
      [](lsn_t, LogRecord&, size_t) { return true; }, &failed_unavail);

  EXPECT_EQ(unavail_step, RecoveryManager::WalScanStep::kUnavailable);
  EXPECT_EQ(failed_unavail, end_lsn + 64);

  {
    std::fstream seg0(log_path,
                      std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(seg0.good());
    seg0.seekp(static_cast<std::streamoff>(lsn1));
    const std::string corrupt(8, '\xff');
    seg0.write(corrupt.data(), static_cast<std::streamsize>(corrupt.size()));
    ASSERT_TRUE(seg0.good());
  }
  lsn_t failed_corrupt = kSentinel;
  const std::vector<lsn_t> corrupt_input{lsn0, lsn1, lsn2};
  const auto corrupt_step = rm.ReadWalRecordsAtLsns(
      corrupt_input, end_lsn, [](lsn_t, LogRecord&, size_t) { return true; },
      &failed_corrupt);

  EXPECT_EQ(corrupt_step, RecoveryManager::WalScanStep::kCorrupt);
  EXPECT_EQ(failed_corrupt, lsn1);

  constexpr size_t kPrerollSeg = 128;
  lsn_t preroll_pad_lsn = 0;
  lsn_t preroll_end = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(
        std::unique_ptr<Logger>, logger,
        Logger::Create(preroll_cleanup.path, 1024, 1, kPrerollSeg, false));
    const std::string rec_bytes =
        LogRecord::UpdatingLogRecord(0, 1, 0, 0, std::string(30, 'a'),
                                     std::string(20, 'b'))
            .Serialize();
    ASSERT_GT(rec_bytes.size(), kPrerollSeg / 2);
    ASSERT_LT(rec_bytes.size(), kPrerollSeg);
    ASSERT_TRUE(logger->AddLog(rec_bytes).HasValue());
    preroll_pad_lsn = logger->BufferedLSN();
    ASSERT_TRUE(logger->AddLog(rec_bytes).HasValue());
    preroll_end = logger->BufferedLSN();
    ASSERT_SUCCESS(logger->WaitForDurable(preroll_end));
    ASSERT_SUCCESS(logger->Finish());
  }
  RecoveryManager preroll_rm(preroll_cleanup.path, nullptr, kPrerollSeg);
  lsn_t failed_pad = kSentinel;
  const std::vector<lsn_t> pad_input{preroll_pad_lsn};
  const auto pad_step = preroll_rm.ReadWalRecordsAtLsns(
      pad_input, preroll_end, [](lsn_t, LogRecord&, size_t) { return true; },
      &failed_pad);

  EXPECT_EQ(pad_step, RecoveryManager::WalScanStep::kCorrupt);
  EXPECT_EQ(failed_pad, preroll_pad_lsn);
}

TEST_F(RecoveryManagerTest,
       ParallelMultiSegmentPass1AndPass2ReplaysOnlyCommits) {
  ScopedLogCleanup cleanup(prefix_ + "-p2-multi.log");
  const std::string db_path = prefix_ + "-p2-multi.db";
  struct DbCleanup {
    std::string path;
    explicit DbCleanup(std::string p) : path(std::move(p)) {}
    DbCleanup(const DbCleanup&) = delete;
    DbCleanup& operator=(const DbCleanup&) = delete;
    DbCleanup(DbCleanup&&) = delete;
    DbCleanup& operator=(DbCleanup&&) = delete;
    ~DbCleanup() {
      std::error_code ec;
      std::filesystem::remove(path, ec);
    }
  } db_cleanup(db_path);
  constexpr size_t kSeg = 256;
  constexpr page_id_t kPid = 1;
  const std::string row_ok(40, 'k');
  const std::string row_aborted(40, 'x');
  lsn_t log_end = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Logger>, logger,
                          Logger::Create(cleanup.path, 4096, 1, kSeg, false));
    for (txn_id_t txn = 1; txn <= 24; ++txn) {
      ASSERT_TRUE(logger->AddLog(LogRecord::BeginLogRecord(0, txn).Serialize())
                      .HasValue());
      if (txn == 1) {
        ASSERT_TRUE(logger
                        ->AddLog(LogRecord::AllocatePageLogRecord(
                                     0, txn, kPid, PageType::kRowPage)
                                     .Serialize())
                        .HasValue());
      }
      const bool commit = (txn % 3) != 0;
      const std::string& val = commit ? row_ok : row_aborted;
      ASSERT_TRUE(
          logger
              ->AddLog(LogRecord::InsertingLogRecord(
                           0, txn, kPid, static_cast<slot_t>(txn - 1), val)
                           .Serialize())
              .HasValue());
      if (commit) {
        ASSERT_TRUE(
            logger->AddLog(LogRecord::CommitLogRecord(0, txn).Serialize())
                .HasValue());
      } else {
        ASSERT_TRUE(
            logger->AddLog(LogRecord::AbortLogRecord(0, txn).Serialize())
                .HasValue());
      }
    }
    log_end = logger->BufferedLSN();
    ASSERT_SUCCESS(logger->WaitForDurable(log_end));
    ASSERT_GT(log_end, 16 * kSeg);
    ASSERT_SUCCESS(logger->Finish());
  }

  // Use an isolated PageManager so Pass 2 replay does not inherit the fixture
  // logger's durable waiter (bound to prefix_.log, whose LSN stops near 0).
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<PageManager>, pm,
                        PageManager::Create(db_path, size_t{1} << 20, false));
  RecoveryManager rm(cleanup.path, pm->GetPool(), kSeg);
  ASSERT_SUCCESS(rm.RecoverFrom(0, nullptr));
  EXPECT_EQ(pm->MaxCommittedTxnId(), 23U);
  TransactionManager tm(pm.get(), nullptr, &rm);
  Transaction verify = tm.Begin(/*read_only=*/true);
  ASSIGN_OR_ASSERT_FAIL(PageRef, recovered_page, pm->GetPage(kPid));
  ASSIGN_OR_ASSERT_FAIL(std::string_view, committed_row,
                        recovered_page->Read(verify, 22));
  EXPECT_EQ(committed_row, row_ok);
  EXPECT_EQ(recovered_page->Read(verify, 23).GetStatus(), Status::kNotExists);
  recovered_page.PageUnlock();
  ASSERT_SUCCESS(verify.PreCommit());
}

}  // namespace
}  // namespace tinylamb
