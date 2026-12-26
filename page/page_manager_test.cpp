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

#include "page/page_manager.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <initializer_list>
#include <limits>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "common/crc32c.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "gtest/gtest.h"
#include "page/page.hpp"
#include "page/page_lsm_store.hpp"
#include "page/page_ref.hpp"
#include "page/page_type.hpp"
#include "page/row_page.hpp"
#include "page/row_position.hpp"
#include "recovery/log_record.hpp"
#include "recovery/logger.hpp"
#include "recovery/recovery_manager.hpp"
#include "transaction/transaction.hpp"
#include "transaction/transaction_manager.hpp"
#include "type/row.hpp"

namespace tinylamb {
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

StatusOr<std::vector<page_id_t>> ReplaceTableChainWithColumnarStubs(
    PageManager& pm, page_id_t first_pid,
    const std::vector<page_id_t>& old_pids,
    const std::vector<uint32_t>& block_row_counts, lsn_t commit_lsn) {
  ASSIGN_OR_RETURN(PageManager::ColumnarStubInstallGuard, guard,
                   pm.BeginColumnarStubReplacement(
                       first_pid, old_pids, block_row_counts, commit_lsn));
  std::vector<page_id_t> pids = guard.InstalledPids();
  guard.Commit();
  return pids;
}

class PageManagerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prefix_ = "page_manager_test-" + RandomString();
    pm_ = PageManager::Create(prefix_ + ".db", 64, false).MoveValue();
    logger_ = Logger::Create(prefix_ + ".log").MoveValue();
    pm_->SetDurableWaiter(
        [l = logger_.get()](lsn_t lsn) { return l->WaitForDurable(lsn); });
    rm_ = std::make_unique<RecoveryManager>(prefix_ + ".log", pm_->GetPool(),
                                            logger_->SegmentSize());
    rm_->SetLogger(logger_.get());
    tm_ = std::make_unique<TransactionManager>(pm_.get(), logger_.get(),
                                               rm_.get());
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
    for (const auto& entry : std::filesystem::directory_iterator(".", ec)) {
      const std::string fname = entry.path().filename().string();
      if (fname.starts_with(prefix_ + ".db.blocks.") ||
          fname.starts_with(prefix_ + ".db.lsm.")) {
        std::filesystem::remove(entry.path(), ec);
      }
    }
    RemoveLogAndSegments(prefix_ + ".log");
  }

  std::string prefix_;
  std::unique_ptr<PageManager> pm_;
  std::unique_ptr<Logger> logger_;
  std::unique_ptr<RecoveryManager> rm_;
  std::unique_ptr<TransactionManager> tm_;
};

// GetPage refreshes byte accounting from live row-page fields. Those fields
// are mutated by writers under the page content latch only, so the refresh
// must take that latch (non-blockingly) rather than blocks_mu_ alone. Under
// TSAN this test would report a race on the live vector/refcount state with
// the old accounting site.
TEST_F(PageManagerTest, GetPageAccountingConcurrentWithPageWrites) {
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid = page->PageID();
  ASSERT_TRUE(page->Insert(setup, "init").HasValue());
  page.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());

  std::atomic<bool> done{false};
  std::vector<std::thread> readers;
  readers.reserve(4);
  struct ReadersJoinGuard {
    ReadersJoinGuard(std::atomic<bool>& s, std::vector<std::thread>& t)
        : stop(s), threads(t) {}
    ReadersJoinGuard(const ReadersJoinGuard&) = delete;
    ReadersJoinGuard& operator=(const ReadersJoinGuard&) = delete;
    ReadersJoinGuard(ReadersJoinGuard&&) = delete;
    ReadersJoinGuard& operator=(ReadersJoinGuard&&) = delete;
    std::atomic<bool>& stop;
    std::vector<std::thread>& threads;
    ~ReadersJoinGuard() {
      stop.store(true, std::memory_order_relaxed);
      for (auto& t : threads) {
        if (t.joinable()) {
          t.join();
        }
      }
    }
  } readers_guard(done, readers);
  for (int i = 0; i < 4; ++i) {
    readers.emplace_back([&] {
      while (!done.load(std::memory_order_relaxed)) {
        auto ref = pm_->GetPage(pid, /*shared=*/true);
        if (ref.HasValue()) {
          (void)ref.Value()->Type();
        }
      }
    });
  }
  auto writer = tm_->Begin();
  for (int i = 0; i < 512; ++i) {
    auto ref = pm_->GetPage(pid, /*shared=*/false);
    ASSERT_TRUE(ref.HasValue());
    ASSERT_TRUE(
        ref.Value()->Insert(writer, "v" + std::to_string(i)).HasValue());
  }
  done.store(true, std::memory_order_relaxed);
  for (auto& t : readers) {
    t.join();
  }
  ASSERT_SUCCESS(writer.PreCommit());
}

TEST_F(PageManagerTest, CommittedDestroySkipsObsoleteStubHydration) {
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid = page->PageID();
  ASSERT_TRUE(page->Insert(setup, "before").HasValue());
  page.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());
  const lsn_t compact_lsn = logger_->BufferedLSN();
  ASSERT_TRUE(
      ReplaceTableChainWithColumnarStubs(*pm_, pid, {pid}, {1}, compact_lsn)
          .HasValue());
  const lsn_t destroy_lsn = compact_lsn + 100;
  pm_->SetRecoveryDestroyFloorLsns({{pid, destroy_lsn}});
  const auto update =
      LogRecord::UpdatingLogRecord(0, 100, pid, 0, "after", "before");
  // DROP's backing file is already gone. No hydration may be attempted.
  ASSERT_SUCCESS(pm_->ReplayCommittedRecord(compact_lsn + 1, update));
  ASSERT_SUCCESS(pm_->ReplayCommittedRecord(
      destroy_lsn, LogRecord::DestroyPageLogRecord(0, 100, pid)));
  EXPECT_EQ(pm_->GetPage(pid).GetStatus(), Status::kNotExists);
  pm_->ClearRecoveryDestroyFloorLsns();
}

TEST_F(PageManagerTest, CommitRetriesTransientOverlayReadBeforeCheckpoint) {
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid = page->PageID();
  ASSERT_TRUE(page->Insert(setup, "before").HasValue());
  page.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());
  auto update = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, changed, pm_->GetPage(pid));
  ASSERT_SUCCESS(changed->Update(update, 0, "after"));
  changed.PageUnlock();
  ASSERT_SUCCESS(pm_->EvictColdPagesForTest(0));
  ASSERT_GT(pm_->UncommittedSpillCount(), 0U);
  auto& budget = ProcessMemoryBudget::Global();
  budget.SetTestSpillIoFailCountdown(1);
  const Status committed = update.PreCommit();
  budget.SetTestSpillIoFailCountdown(0);
  ASSERT_SUCCESS(committed);
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));
  pm_->DropAllPages();
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr));
  ASSIGN_OR_ASSERT_FAIL(PageRef, restored, pm_->GetPage(pid));
  EXPECT_EQ(restored->body.row_page.GetRow(0), "after");
}

TEST_F(PageManagerTest, CompactionDropsOverlayBeforeReusingTailPage) {
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, head,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  ASSIGN_OR_ASSERT_FAIL(PageRef, tail,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t first = head->PageID();
  const page_id_t retired = tail->PageID();
  ASSERT_TRUE(head->Insert(setup, "head").HasValue());
  ASSERT_TRUE(tail->Insert(setup, "old tail").HasValue());
  head.PageUnlock();
  tail.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());
  pm_->SetBufferPoolLimitBytesForTest(1);
  auto compact = tm_->Begin();
  ASSERT_TRUE(compact.DestroyPageLog(retired).HasValue());
  ASSERT_SUCCESS(compact.PreCommit());
  // The pager no longer has to spill the destroy overlay under a tiny pool
  // (it may keep it resident); what matters is that none survives the chain
  // replacement and that the reused page reads back its new incarnation.
  ASSERT_TRUE(ReplaceTableChainWithColumnarStubs(*pm_, first, {first, retired},
                                                 {1}, logger_->BufferedLSN())
                  .HasValue());
  EXPECT_EQ(pm_->UncommittedSpillCount(), 0U);
  auto reuse = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, fresh,
                        pm_->AllocateNewPage(reuse, PageType::kRowPage));
  ASSERT_EQ(fresh->PageID(), retired);
  ASSERT_TRUE(fresh->Insert(reuse, "new incarnation").HasValue());
  fresh.PageUnlock();
  ASSERT_SUCCESS(reuse.PreCommit());
  ASSERT_SUCCESS(pm_->EvictColdPagesForTest(0));
  ASSIGN_OR_ASSERT_FAIL(PageRef, loaded, pm_->GetPage(retired));
  EXPECT_EQ(loaded->body.row_page.GetRow(0), "new incarnation");
}

TEST_F(PageManagerTest, CheckpointCleanupPreservesOtherCompanionSuffixes) {
  const std::filesystem::path lsm_tmp = prefix_ + ".db.lsm.tmp";
  const std::filesystem::path blocks_tmp = prefix_ + ".db.blocks.tmp";
  const std::filesystem::path lsm_stale = prefix_ + ".db.lsm.42";
  const std::filesystem::path blocks_stale = prefix_ + ".db.blocks.42";
  for (const auto& path : {lsm_tmp, blocks_tmp, lsm_stale, blocks_stale}) {
    std::ofstream file(path);
    ASSERT_TRUE(file.is_open());
    file << "fixture";
  }
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(0));
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr));
  EXPECT_TRUE(std::filesystem::exists(lsm_tmp));
  EXPECT_TRUE(std::filesystem::exists(blocks_tmp));
  EXPECT_FALSE(std::filesystem::exists(lsm_stale));
  EXPECT_FALSE(std::filesystem::exists(blocks_stale));
}

TEST_F(PageManagerTest, CheckpointRejectsUnrepresentableBlockGeneration) {
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(0));
  const auto path = prefix_ + ".db";
  std::string bytes;
  {
    std::ifstream input(path, std::ios::binary);
    ASSERT_TRUE(input.good());
    bytes.assign(std::istreambuf_iterator<char>(input),
                 std::istreambuf_iterator<char>());
  }
  constexpr std::string_view kMagic = "TLSMCKP1";
  const size_t magic = bytes.find(kMagic);
  ASSERT_NE(magic, std::string::npos);
  const size_t block_generation =
      magic + kMagic.size() + (2 * sizeof(uint32_t)) + (2 * sizeof(uint64_t));
  ASSERT_GE(bytes.size(),
            block_generation + sizeof(uint64_t) + sizeof(uint32_t));
  constexpr uint64_t kUnrepresentable = uint64_t{1} << 32;
  std::memcpy(bytes.data() + block_generation, &kUnrepresentable,
              sizeof(kUnrepresentable));
  const size_t payload_size = bytes.size() - sizeof(uint32_t);
  const uint32_t crc = Crc32C(bytes.data(), payload_size);
  std::memcpy(bytes.data() + payload_size, &crc, sizeof(crc));
  {
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    ASSERT_TRUE(output.good());
  }
  EXPECT_EQ(pm_->LoadFuzzyCheckpoint(nullptr), Status::kCorrupt);
}

TEST_F(PageManagerTest, CheckpointMergesResidentAndEvictedPageStreams) {
  pm_->SetBufferPoolLimitBytesForTest(size_t{64} << 10);
  std::vector<page_id_t> ids;
  ids.reserve(600);
  auto setup = tm_->Begin();
  for (int i = 0; i < 600; ++i) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    ASSERT_TRUE(page->Insert(setup, std::string(1500, 'x')).HasValue());
    ids.push_back(page->PageID());
  }
  ASSERT_SUCCESS(setup.PreCommit());
  ASSERT_SUCCESS(pm_->EvictColdPagesForTest(0));
  ASSERT_GE(pm_->EvictedPageCount(), 500U);
  // A high resident key must not jump over the next batch of evicted keys.
  // A low dirty resident key must also participate in file classification.
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, low, pm_->GetPage(ids.front()));
    ASSIGN_OR_ASSERT_FAIL(PageRef, high, pm_->GetPage(ids.back()));
    auto update = tm_->Begin();
    ASSERT_SUCCESS(low->Update(update, 0, "changed"));
    low.PageUnlock();
    high.PageUnlock();
    ASSERT_SUCCESS(update.PreCommit());
  }
  ASSIGN_OR_ASSERT_FAIL(PageRef, high, pm_->GetPage(ids.back()));
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));
  high.PageUnlock();
  pm_->DropAllPages();
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr));
  auto reader = tm_->Begin();
  for (size_t i = 0; i < ids.size(); ++i) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, page, pm_->GetPage(ids[i]));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, value, page->Read(reader, 0));
    EXPECT_EQ(value, i == 0 ? "changed" : std::string(1500, 'x')) << i;
  }
}

TEST_F(PageManagerTest, AuditLsmScanKeepsOwnWriteUnderForeignOverwrite) {
  auto first = tm_->Begin();
  auto second = tm_->Begin();
  auto observer = tm_->Begin();
  constexpr page_id_t tree = 99999;
  ASSERT_SUCCESS(pm_->LsmInsert(first, tree, "key", "first"));
  ASSERT_SUCCESS(pm_->LsmUpdate(second, tree, "key", "second"));
  const auto scan = [&](const Transaction& txn) {
    return DrainLsmCursor(*pm_, tree, "key", "key", true, &txn);
  };
  const auto own = scan(first);
  ASSERT_EQ(own.size(), 1U);
  EXPECT_EQ(own[0].second, "first");
  const auto foreign = scan(second);
  ASSERT_EQ(foreign.size(), 1U);
  EXPECT_EQ(foreign[0].second, "second");
  EXPECT_TRUE(scan(observer).empty());
  ASSERT_SUCCESS(pm_->LsmDelete(second, tree, "key"));
  const auto under_delete = scan(first);
  ASSERT_EQ(under_delete.size(), 1U);
  EXPECT_EQ(under_delete[0].second, "first");
  EXPECT_TRUE(scan(second).empty());
  EXPECT_TRUE(scan(observer).empty());
  ASSERT_SUCCESS(second.Abort());
  ASSERT_SUCCESS(first.Abort());
  ASSERT_SUCCESS(observer.Abort());
}

TEST_F(PageManagerTest, LsmInsertBatchSkipsLiveKeysAndCommitsTheRest) {
  constexpr page_id_t tree = 772001;
  auto seed = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmInsert(seed, tree, "a@p", ""));
  ASSERT_SUCCESS(seed.PreCommit());
  auto writer = tm_->Begin();
  size_t inserted = 0;

  ASSERT_SUCCESS(
      pm_->LsmInsertBatch(writer, tree, "@p", {"a", "b", "c"}, &inserted));

  EXPECT_EQ(inserted, 2U);
  EXPECT_EQ(DrainLsmCursor(*pm_, tree, "", "", true, &writer).size(), 3U);
  ASSERT_SUCCESS(
      pm_->LsmInsertBatch(writer, tree, "@p", {"b", "c"}, &inserted));
  EXPECT_EQ(inserted, 0U);
  ASSERT_SUCCESS(writer.PreCommit());
  EXPECT_EQ(pm_->LsmUncommittedStateForTest(tree), 0U);
  auto reader = tm_->Begin();
  EXPECT_EQ(DrainLsmCursor(*pm_, tree, "", "", true, &reader).size(), 3U);
  ASSERT_SUCCESS(reader.Abort());
}

TEST_F(PageManagerTest, DivaRejectsGapsWithoutReadingRunBlocks) {
  pm_->SetBufferPoolLimitBytesForTest(size_t{2} << 20);
  constexpr page_id_t tree = 772005;
  auto writer = tm_->Begin();
  for (int chunk = 0; chunk < 16; ++chunk) {
    std::vector<std::string> keys;
    keys.reserve(128);
    for (int i = 0; i < 128; ++i) {
      keys.push_back("tenant/" +
                     std::to_string(100000 + (4 * (128 * chunk + i))));
    }
    ASSERT_SUCCESS(pm_->LsmInsertBatch(writer, tree, "", keys));
  }
  ASSERT_SUCCESS(writer.PreCommit());
  pm_->FlushLsmBuffersForTest(tree);
  ASSERT_EQ(pm_->LsmBlockCacheBytes(), 0U);

  const auto point = pm_->LsmRead(tree, "tenant/100001");
  auto range =
      pm_->OpenLsmScanCursor(tree, "tenant/100001", "tenant/100003", nullptr);

  EXPECT_EQ(point.GetStatus(), Status::kNotExists);
  ASSERT_NE(range, nullptr);
  std::pair<std::string, std::string> row;
  EXPECT_FALSE(range->Next(&row));
  EXPECT_EQ(range->status(), Status::kSuccess);
  EXPECT_EQ(pm_->LsmBlockCacheBytes(), 0U);
  EXPECT_TRUE(pm_->LsmRead(tree, "tenant/100004").HasValue());
  EXPECT_GT(pm_->LsmBlockCacheBytes(), 0U);
}

TEST_F(PageManagerTest, LsmEstimateRangeCountRanksRangesBySize) {
  constexpr page_id_t tree = 772004;
  auto writer = tm_->Begin();
  for (int chunk = 0; chunk < 100; ++chunk) {
    std::vector<std::string> keys;
    keys.reserve(200);
    for (int i = 0; i < 200; ++i) {
      keys.push_back("b" + std::to_string(100000 + (chunk * 200) + i));
    }
    ASSERT_SUCCESS(pm_->LsmInsertBatch(writer, tree, "", keys));
  }
  ASSERT_SUCCESS(pm_->LsmInsertBatch(writer, tree, "", {"a1", "a2", "c1"}));
  ASSERT_SUCCESS(writer.PreCommit());
  // Whether the keys sit in memory (exact) or in a run (two half blocks of
  // slack per run), the long range stays far apart from the short one.
  for (int pass = 0; pass < 2; ++pass) {
    const size_t big = pm_->LsmEstimateRangeCount(tree, "b", "c", 1U << 30);
    const size_t small =
        pm_->LsmEstimateRangeCount(tree, "a", "a\xFF", 1U << 30);
    EXPECT_GE(big, 18000U);
    EXPECT_LE(big, 22100U);
    EXPECT_GE(small, 1U);
    EXPECT_LE(small, 2100U);
    EXPECT_EQ(pm_->LsmEstimateRangeCount(tree, "b", "c", 100), 100U);
    EXPECT_EQ(pm_->LsmEstimateRangeCount(tree, "d", "", 1U << 30), 0U);
    pm_->FlushLsmBuffersForTest(tree);
  }
  EXPECT_EQ(pm_->LsmEstimateRangeCount(tree, "c", "b", 1U << 30), 0U);
}

TEST_F(PageManagerTest, LsmInsertBatchRewritesKeysOnlyASortedRunHolds) {
  constexpr page_id_t tree = 772003;
  auto first = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmInsertBatch(first, tree, "@p", {"a", "b"}));
  ASSERT_SUCCESS(first.PreCommit());
  pm_->FlushLsmBuffersForTest(tree);
  auto second = tm_->Begin();
  size_t inserted = 0;

  ASSERT_SUCCESS(
      pm_->LsmInsertBatch(second, tree, "@p", {"a", "b", "c"}, &inserted));
  ASSERT_SUCCESS(second.PreCommit());

  EXPECT_GE(inserted, 1U);
  EXPECT_EQ(pm_->LsmUncommittedStateForTest(tree), 0U);
  auto reader = tm_->Begin();
  const auto rows = DrainLsmCursor(*pm_, tree, "", "", true, &reader);
  ASSERT_EQ(rows.size(), 3U);
  for (const auto& [key, value] : rows) {
    EXPECT_TRUE(value.empty()) << key;
  }
  ASSERT_SUCCESS(reader.Abort());
}

TEST_F(PageManagerTest, LsmInsertBatchConflictsOnKeysHeldByOthers) {
  constexpr page_id_t tree = 772002;
  auto first = tm_->Begin();
  auto second = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmInsertBatch(first, tree, "@p", {"k", "m"}));

  EXPECT_EQ(pm_->LsmInsertBatch(second, tree, "@p", {"j", "k"}).GetCode(),
            StatusCode::kConflicts);

  EXPECT_TRUE(DrainLsmCursor(*pm_, tree, "", "", true, &second).empty());
  ASSERT_SUCCESS(first.Abort());
  size_t inserted = 0;
  ASSERT_SUCCESS(
      pm_->LsmInsertBatch(second, tree, "@p", {"j", "k"}, &inserted));
  EXPECT_EQ(inserted, 2U);
  ASSERT_SUCCESS(second.PreCommit());
  EXPECT_EQ(pm_->LsmUncommittedStateForTest(tree), 0U);
}

TEST_F(PageManagerTest, LsmInsertBatchAbortLeavesNoKeyOrOwner) {
  for (const size_t threshold : {size_t{0}, size_t{1}}) {
    if (threshold != 0) {
      tm_->SetWalRereadThresholdBytesForTest(threshold);  // WAL re-read path
    }
    const page_id_t tree = 772010 + threshold;
    auto writer = tm_->Begin();
    ASSERT_SUCCESS(pm_->LsmInsertBatch(writer, tree, "@p", {"x", "y", "z"}));
    ASSERT_SUCCESS(pm_->LsmInsertBatch(writer, tree, "@q", {"x"}));
    EXPECT_EQ(DrainLsmCursor(*pm_, tree, "", "", true, &writer).size(), 4U);

    ASSERT_SUCCESS(writer.Abort());

    EXPECT_EQ(pm_->LsmUncommittedStateForTest(tree), 0U) << threshold;
    auto reader = tm_->Begin();
    EXPECT_TRUE(DrainLsmCursor(*pm_, tree, "", "", true, &reader).empty());
    ASSERT_SUCCESS(reader.Abort());
  }
}

TEST_F(PageManagerTest, PendingLsmDestroyIsVisibleOnlyToItsOwner) {
  constexpr page_id_t tree = 991387;
  auto seed = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmInsert(seed, tree, "key", "committed"));
  ASSERT_SUCCESS(seed.PreCommit());

  auto destroyer = tm_->Begin();
  auto observer = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmDestroy(destroyer, tree));
  EXPECT_EQ(pm_->LsmDestroy(observer, tree), Status::kConflicts);
  EXPECT_EQ(pm_->LsmRead(tree, "key", &destroyer).GetStatus(),
            Status::kNotExists);
  EXPECT_TRUE(DrainLsmCursor(*pm_, tree, "", "", true, &destroyer).empty());

  auto visible = pm_->LsmRead(tree, "key", &observer);
  ASSERT_TRUE(visible.HasValue()) << visible.GetStatus();
  EXPECT_EQ(visible.Value(), "committed");
  EXPECT_TRUE(pm_->LsmRead(tree, "key").HasValue());
  const auto rows = DrainLsmCursor(*pm_, tree, "", "", true, &observer);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows.front().second, "committed");
  ASSERT_SUCCESS(destroyer.Abort());
  EXPECT_TRUE(pm_->LsmRead(tree, "key", &observer).HasValue());
  ASSERT_SUCCESS(observer.Abort());

  auto committed_destroyer = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmDestroy(committed_destroyer, tree));
  ASSERT_SUCCESS(committed_destroyer.PreCommit());
  auto new_reader = tm_->Begin();
  EXPECT_EQ(pm_->LsmRead(tree, "key", &new_reader).GetStatus(),
            Status::kNotExists);
  EXPECT_TRUE(DrainLsmCursor(*pm_, tree, "", "", true, &new_reader).empty());
  ASSERT_SUCCESS(new_reader.Abort());
}

// P3834/386: LsmInsert/LsmUpdate/LsmDelete probe under the SHARED tree latch
// (cold LSM block preads must not serialize the whole tree) and revalidate
// under the exclusive latch via the tree mutation epoch.  Pin the externally
// visible contract the revalidation must preserve: duplicate detection
// across commit promotion, key release through abort, pre-image-bearing
// updates, kNotExists on missing keys, and the destroy/conflict prologue.
TEST_F(PageManagerTest, TwoPhaseLsmWritersPreserveConflictAndPreimageContract) {
  constexpr page_id_t tree = 991386;
  auto t1 = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmInsert(t1, tree, "k", "v1"));
  {
    auto t2 = tm_->Begin();
    EXPECT_EQ(pm_->LsmInsert(t2, tree, "k", "other"), Status::kDuplicates);
    ASSERT_SUCCESS(pm_->LsmUpdate(t2, tree, "k", "v2"));
    ASSERT_SUCCESS(t2.Abort());
  }
  ASSERT_SUCCESS(t1.Abort());  // frees the key again
  auto t3 = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmInsert(t3, tree, "k", "v3"));
  ASSERT_SUCCESS(t3.PreCommit());  // promotes to committed_mem (epoch bump)
  auto t4 = tm_->Begin();
  EXPECT_EQ(pm_->LsmInsert(t4, tree, "k", "again"), Status::kDuplicates);
  EXPECT_EQ(pm_->LsmDelete(t4, tree, "missing"), Status::kNotExists);
  ASSERT_SUCCESS(pm_->LsmUpdate(t4, tree, "k", "v4"));  // pre-image = "v3"
  ASSERT_SUCCESS(pm_->LsmDelete(t4, tree, "k"));
  ASSERT_SUCCESS(t4.Abort());  // "k" stays resident as committed v3
  auto t5 = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmDestroy(t5, tree));
  auto t6 = tm_->Begin();
  EXPECT_EQ(pm_->LsmInsert(t6, tree, "k", "foreign"), Status::kConflicts);
  EXPECT_EQ(pm_->LsmInsert(t5, tree, "k", "reopen"), Status::kDuplicates);
  // (the promoted "k" entry is still resident until the destroy commit
  // applies; the forced revalidation after clearing own destroy must see it
  // exactly like the old exclusive-probe order did)
  ASSERT_SUCCESS(t6.Abort());
  ASSERT_SUCCESS(t5.PreCommit());
  auto t7 = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmInsert(t7, tree, "fresh", "after-destroy"));
  ASSERT_SUCCESS(t7.PreCommit());
}

// P411: checkpoint LSM rotation must serialize with in-flight flushes and
// background compactions.  Streams into the old `<db>.lsm.<gen>` fd used to
// race the generation swap: a run streamed before rotation ended up with
// block offsets that no longer resolved against the live fd (wrong bytes or
// IO errors on later reads).  Hammer flushes against checkpoints and verify
// every committed key survives, in memory and after reload.
TEST_F(PageManagerTest, CheckpointLsmRotationSerializesWithConcurrentFlushes) {
  constexpr page_id_t tree = 424242;
  constexpr int kChunks = 60;
  constexpr int kPerChunk = 50;
  // Shrink the buffer pool so the 1MiB of committed LSM data crosses the
  // write-buffer limit and flush/compaction streams actually run.
  pm_->SetBufferPoolLimitBytesForTest(1U << 20);
  std::vector<std::string> keys;
  keys.reserve(size_t{kChunks} * kPerChunk);
  std::vector<std::string> values;
  values.reserve(size_t{kChunks} * kPerChunk);
  for (int i = 0; i < kChunks * kPerChunk; ++i) {
    // NOLINTNEXTLINE(modernize-avoid-c-arrays) runtime-sized buffer
    char buf[16];
    // NOLINTNEXTLINE(cert-err33-c) error intentionally ignored
    std::snprintf(buf, sizeof(buf), "key-%06d", i);
    keys.emplace_back(buf);
    values.push_back("value-" + std::to_string(i) + std::string(90, 'p'));
  }

  std::atomic<bool> stop_ckpt{false};
  std::atomic<int> ckpt_fail{0};
  std::atomic<int> ckpt_ok{0};
  std::thread ckpter([&] {
    while (!stop_ckpt.load(std::memory_order_relaxed)) {
      if (pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()) ==
          Status::kSuccess) {
        ckpt_ok.fetch_add(1);
      } else {
        ckpt_fail.fetch_add(1);
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  });
  struct ThreadJoinGuard {
    ThreadJoinGuard(std::atomic<bool>& s, std::thread& w)
        : stop_flag(s), worker(w) {}
    ThreadJoinGuard(const ThreadJoinGuard&) = delete;
    ThreadJoinGuard& operator=(const ThreadJoinGuard&) = delete;
    ThreadJoinGuard(ThreadJoinGuard&&) = delete;
    ThreadJoinGuard& operator=(ThreadJoinGuard&&) = delete;
    std::atomic<bool>& stop_flag;
    std::thread& worker;
    ~ThreadJoinGuard() {
      stop_flag.store(true, std::memory_order_relaxed);
      if (worker.joinable()) {
        worker.join();
      }
    }
  } ckpter_guard(stop_ckpt, ckpter);

  for (int chunk = 0; chunk < kChunks; ++chunk) {
    auto txn = tm_->Begin();
    std::vector<LogRecord> recs;
    recs.reserve(kPerChunk);
    for (int j = 0; j < kPerChunk; ++j) {
      const int i = (chunk * kPerChunk) + j;
      ASSERT_SUCCESS(pm_->LsmInsert(txn, tree, keys[i], values[i]));
      LogRecord r(0, txn.ID(), LogType::kLsmPut);
      r.pid = tree;
      r.key = keys[i];
      r.redo_data = values[i];
      recs.push_back(std::move(r));
    }
    ASSERT_SUCCESS(
        pm_->ApplyTransactionCommit(txn.ID(), logger_->BufferedLSN(), recs));
    // Forces tree flush/compaction streams concurrently with the checker
    // thread's rotation window.
    pm_->FlushLsmBuffersForTest(tree);
    ASSERT_SUCCESS(txn.Abort());
  }
  stop_ckpt.store(true);
  ckpter.join();
  EXPECT_EQ(ckpt_fail.load(), 0);
  EXPECT_GT(ckpt_ok.load(), 0);
  pm_->FlushLsmBuffersForTest(tree);
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));

  auto reader = tm_->Begin();
  const auto live =
      DrainLsmCursor(*pm_, tree, keys.front(), keys.back(), true, &reader);
  ASSERT_EQ(live.size(), keys.size());
  for (size_t i = 0; i < live.size(); ++i) {
    EXPECT_EQ(live[i].first, keys[i]) << i;
    EXPECT_EQ(live[i].second, values[i]) << i;
  }
  ASSERT_SUCCESS(reader.Abort());

  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr));
  const auto reloaded =
      DrainLsmCursor(*pm_, tree, keys.front(), keys.back(), true);
  ASSERT_EQ(reloaded.size(), keys.size());
  for (size_t i = 0; i < reloaded.size(); ++i) {
    EXPECT_EQ(reloaded[i].first, keys[i]) << i;
    EXPECT_EQ(reloaded[i].second, values[i]) << i;
  }
}

// P144: exercise the restructured wait/notify loop of ReserveTableTailImpl:
// an uninvolved second transaction must block on a tail held by another and
// proceed once the holder resolves.  (With the txn_id_t overload the watcher
// is null, so the deferred wait-for-edge registration itself is a no-op; the
// deadlock-detect wiring is covered by the query-level transaction suites.)
TEST_F(PageManagerTest, TableTailWaiterProceedsAfterHolderRelease) {
  constexpr txn_id_t kA = 303;
  constexpr txn_id_t kB = 404;
  constexpr page_id_t kT = 21;
  ASSERT_SUCCESS(pm_->ReserveTableTail(kB, kT, kT));
  std::promise<void> entering;
  auto entered = entering.get_future();
  std::future<Status> waiter = std::async(std::launch::async, [&] {
    entering.set_value();
    return pm_->ReserveTableTail(kA, kT, kT);
  });
  EXPECT_EQ(entered.wait_for(std::chrono::seconds(4)),
            std::future_status::ready);
  EXPECT_EQ(waiter.wait_for(std::chrono::milliseconds(10)),
            std::future_status::timeout);
  pm_->ResolveTableTailReservations(kB, TableTailResolution::kDiscard);
  ASSERT_EQ(waiter.wait_for(std::chrono::seconds(4)),
            std::future_status::ready);
  ASSERT_SUCCESS(waiter.get());
  pm_->ResolveTableTailReservations(kA, TableTailResolution::kDiscard);
}

// sql_ooc_fuzzer finding: a transaction that had grown one table could not
// grow a second one ("transaction already holds a table tail reservation"),
// so a single-transaction bulk load into two tables failed outright.  An
// uncontended tail must be granted; only waiting while holding is refused.
TEST_F(PageManagerTest, OneTransactionMayHoldTailsOfSeveralTables) {
  constexpr txn_id_t kA = 101;
  constexpr txn_id_t kB = 202;
  constexpr page_id_t kT1 = 11;
  constexpr page_id_t kT2 = 12;
  constexpr page_id_t kT3 = 13;
  ASSERT_SUCCESS(pm_->ReserveTableTail(kA, kT1, kT1));
  ASSERT_SUCCESS(pm_->ReserveTableTail(kA, kT2, kT2));
  // B holds T3; A (holding T1/T2) must not wait for it: immediate conflict.
  ASSERT_SUCCESS(pm_->ReserveTableTail(kB, kT3, kT3));
  const Status contended = pm_->ReserveTableTail(kA, kT3, kT3);
  EXPECT_EQ(contended, Status::kConflicts);
  EXPECT_FALSE(contended.GetMessage().empty());
  pm_->ResolveTableTailReservations(kB, TableTailResolution::kDiscard);
  ASSERT_SUCCESS(pm_->ReserveTableTail(kA, kT3, kT3));
  pm_->ResolveTableTailReservations(kA, TableTailResolution::kDiscard);
}

TEST_F(PageManagerTest, AuditCheckpointCountsAreBoundedBeforeAllocation) {
  for (const bool rows : {true, false}) {
    std::string bytes("TLSMCKP1", 8);
    const auto append = [&]<typename T>(T value) {
      bytes.append(reinterpret_cast<const char*>(&value), sizeof(value));
    };
    append(PageManager::kFuzzyCheckpointVersion);
    append(uint64_t{0});   // replay_lsn
    append(uint64_t{0});   // persisted_max_txn
    append(uint32_t{0});   // has_blocks_file
    append(uint64_t{0});   // ckpt_blocks_gen
    append(uint32_t{0});   // has_lsm_file
    append(uint64_t{0});   // ckpt_lsm_gen
    append(uint64_t{11});  // max_pid
    append(uint32_t{0});   // free_range_count
    if (rows) {
      append(uint32_t{1});   // chunk_count
      append(uint64_t{11});  // pid
      // Clear the top two tag bits (columnar stub / disk-backed) so the
      // resident-row nslots bounds check is exercised directly.
      append(uint32_t{0x3FFFFFFFU});  // nslots (> kMaxColumnarRows)
      append(uint64_t{0});            // prev_pid
      append(uint64_t{0});            // next_pid
      append(uint64_t{0});            // link_lsn
    } else {
      append(uint32_t{0});   // chunk_count == 0 (end of block chunks)
      append(uint32_t{1});   // num_trees
      append(uint64_t{12});  // tid
      append(uint8_t{0});    // kLsmTreeStorageInline
      append(std::numeric_limits<uint32_t>::max());  // nentries
    }
    append(Crc32C(bytes.data(), bytes.size()));
    // Give each shape its own file: writing both to the fixture's prefix_.db
    // truncatingly overwrote the first case and clobbered a file owned by
    // this test's PageManager. Remove it here instead of depending on the
    // fixture TearDown to sweep malformed checkpoints.
    const std::string bad_path =
        prefix_ + ".db.audit." + (rows ? "rows" : "no_rows");
    {
      std::ofstream output(bad_path, std::ios::binary | std::ios::trunc);
      output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
      ASSERT_TRUE(output.good());
    }
    {
      StatusOr<std::unique_ptr<PageManager>> corrupt_pm =
          PageManager::Create(bad_path, 64, false);
      EXPECT_EQ(corrupt_pm.GetStatus(), Status::kSuccess);
      if (corrupt_pm.HasValue()) {
        bool loaded = true;
        Status status = Status::kSuccess;
        EXPECT_NO_THROW(
            status = corrupt_pm.Value()->LoadFuzzyCheckpoint(nullptr, &loaded));
        EXPECT_EQ(status, Status::kCorrupt);
        EXPECT_EQ(
            status.GetMessage().find("unsupported checkpoint format version"),
            std::string::npos);
        EXPECT_FALSE(loaded);
      }
    }
    std::ignore = std::remove(bad_path.c_str());
  }
}

TEST_F(PageManagerTest, ReallocationReusesIdWithFreshPageWhileOldPageIsHeld) {
  Transaction setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid = page->PageID();
  page.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());
  Transaction remove = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, held, pm_->GetPage(pid));
  ASSERT_SUCCESS(pm_->DestroyPage(remove, held.get()));
  ASSERT_SUCCESS(remove.PreCommit());
  const lsn_t before = held->PageLSN();
  EXPECT_EQ(pm_->GetPage(pid).GetStatus(), Status::kNotExists);

  // The old reference owns the detached shell. Reuse its id in another
  // transaction while that reference still owns the old page's latch.
  auto allocation = std::async(std::launch::async, [&] {
    Transaction create = tm_->Begin();
    auto result = pm_->AllocateNewPage(create, PageType::kRowPage);
    if (!result.HasValue()) {
      return page_id_t{0};
    }
    PageRef fresh = result.MoveValue();
    const page_id_t actual = fresh->PageID();
    fresh.PageUnlock();
    return create.PreCommit() == Status::kSuccess ? actual : page_id_t{0};
  });
  const page_id_t allocated = allocation.get();
  ASSERT_EQ(allocated, pid);
  EXPECT_EQ(held->Type(), PageType::kUnknown);
  EXPECT_EQ(held->PageLSN(), before);
  ASSIGN_OR_ASSERT_FAIL(PageRef, fresh, pm_->GetPage(pid));
  EXPECT_NE(fresh.get(), held.get());
  EXPECT_EQ(fresh->Type(), PageType::kRowPage);
}

TEST_F(PageManagerTest, UnboundedRowBlockInsertUpdateDeleteAndFuzzyCheckpoint) {
  Transaction txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(txn, PageType::kRowPage));
  const page_id_t pid = page->PageID();

  // Insert and update rows within the block, then verify fuzzy checkpointing.
  const std::string initial_row(8192, 'x');
  ASSIGN_OR_ASSERT_FAIL(slot_t, slot, page->Insert(txn, initial_row));
  ASSIGN_OR_ASSERT_FAIL(std::string_view, read_back, page->Read(txn, slot));
  EXPECT_EQ(read_back, initial_row);

  const std::string updated_row(16384, 'y');
  ASSERT_SUCCESS(page->Update(txn, slot, updated_row));
  ASSIGN_OR_ASSERT_FAIL(std::string_view, read_updated, page->Read(txn, slot));
  EXPECT_EQ(read_updated, updated_row);
  page.PageUnlock();
  ASSERT_SUCCESS(txn.PreCommit());

  // Start an uncommitted transaction that modifies the slot, then write a
  // fuzzy checkpoint. The fuzzy checkpoint must capture only committed state!
  Transaction uncommitted = tm_->Begin();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, p2, pm_->GetPage(pid));
    ASSERT_SUCCESS(p2->Update(uncommitted, slot, "uncommitted_dirty_value"));
  }
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(100));
  ASSERT_SUCCESS(uncommitted.Abort());

  // Simulate crash + reload from fuzzy checkpoint.
  pm_->DropAllPages();
  lsn_t replay_start = 0;
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(&replay_start));
  EXPECT_EQ(replay_start, 100U);

  Transaction check = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, recovered, pm_->GetPage(pid));
  ASSIGN_OR_ASSERT_FAIL(std::string_view, recovered_row,
                        recovered->Read(check, slot));
  EXPECT_EQ(recovered_row, updated_row);
  recovered.PageUnlock();
  ASSERT_SUCCESS(check.PreCommit());
}

TEST_F(PageManagerTest, ExclusiveFileLockRejectsConcurrentOpen) {
  StatusOr<std::unique_ptr<PageManager>> second =
      PageManager::Create(prefix_ + ".db", 64, false);
  EXPECT_EQ(second.GetStatus(), Status::kConflicts);
}

TEST_F(PageManagerTest,
       WriteFuzzyCheckpointAtomicRenamePreservesExclusiveLockAndData) {
  Transaction txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(txn, PageType::kRowPage));
  const page_id_t pid = page->PageID();
  ASSIGN_OR_ASSERT_FAIL(slot_t, slot, page->Insert(txn, "checkpoint_payload"));
  page.PageUnlock();
  ASSERT_SUCCESS(txn.PreCommit());

  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(42));
  EXPECT_FALSE(std::filesystem::exists(prefix_ + ".db.tmp"));

  // After atomic tmp+rename replacement, the new inode must still hold an
  // exclusive flock so concurrent opens fail with Status::kConflicts.
  StatusOr<std::unique_ptr<PageManager>> second =
      PageManager::Create(prefix_ + ".db", 64, false);
  EXPECT_EQ(second.GetStatus(), Status::kConflicts);

  pm_->DropAllPages();
  lsn_t replay_start = 0;
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(&replay_start));
  EXPECT_EQ(replay_start, 42U);

  Transaction verify = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, loaded, pm_->GetPage(pid));
  ASSIGN_OR_ASSERT_FAIL(std::string_view, row, loaded->Read(verify, slot));
  EXPECT_EQ(row, "checkpoint_payload");
  loaded.PageUnlock();
  ASSERT_SUCCESS(verify.PreCommit());
}

TEST_F(PageManagerTest, AuditHoleProbeRetainsStagedDeleteIntent) {
  Transaction setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid = page->PageID();
  ASSIGN_OR_ASSERT_FAIL(slot_t, first, page->Insert(setup, "first"));
  ASSIGN_OR_ASSERT_FAIL(slot_t, second, page->Insert(setup, "second"));
  ASSIGN_OR_ASSERT_FAIL(slot_t, third, page->Insert(setup, "third"));
  page.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());
  Transaction owner = tm_->Begin();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, current, pm_->GetPage(pid));
    ASSERT_SUCCESS(current->Delete(owner, first));
    ASSERT_SUCCESS(current->Delete(owner, third));
    ASSIGN_OR_ASSERT_FAIL(slot_t, replacement,
                          current->Insert(owner, "replacement"));
    EXPECT_EQ(replacement, first);
  }
  EXPECT_TRUE(owner.HasWriteSet(RowPosition(pid, third)));
  Transaction contender = tm_->Begin();
  EXPECT_FALSE(contender.TryAddWriteSet(RowPosition(pid, third)));
  ASSERT_SUCCESS(contender.Abort());
  ASSERT_SUCCESS(owner.Abort());
  ASSIGN_OR_ASSERT_FAIL(PageRef, restored, pm_->GetPage(pid));
  EXPECT_EQ(restored->body.row_page.GetRow(first), "first");
  EXPECT_EQ(restored->body.row_page.GetRow(second), "second");
  EXPECT_EQ(restored->body.row_page.GetRow(third), "third");
}

TEST_F(PageManagerTest, AuditAbortRestoresRowsAfterFreedSpaceIsReused) {
  for (const bool deleting : {false, true}) {
    SCOPED_TRACE(deleting);
    Transaction setup = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    const page_id_t pid = page->PageID();
    const std::string original(8192, 'a');
    ASSIGN_OR_ASSERT_FAIL(slot_t, victim, page->Insert(setup, original));
    ASSIGN_OR_ASSERT_FAIL(slot_t, survivor,
                          page->Insert(setup, std::string(16000, 'b')));
    page.PageUnlock();
    ASSERT_SUCCESS(setup.PreCommit());
    Transaction undone = tm_->Begin();
    {
      ASSIGN_OR_ASSERT_FAIL(PageRef, current, pm_->GetPage(pid));
      if (deleting) {
        ASSERT_SUCCESS(current->Delete(undone, victim));
      } else {
        ASSERT_SUCCESS(current->Update(undone, victim, "short"));
      }
    }
    Transaction kept = tm_->Begin();
    const std::string enlarged(RowPage::kBlockBudgetBytes - 64, 'c');
    {
      ASSIGN_OR_ASSERT_FAIL(PageRef, current, pm_->GetPage(pid));
      ASSERT_SUCCESS(current->Update(kept, survivor, enlarged));
    }
    ASSERT_SUCCESS(kept.PreCommit());
    ASSERT_SUCCESS(undone.Abort());
    ASSIGN_OR_ASSERT_FAIL(PageRef, restored, pm_->GetPage(pid));
    EXPECT_EQ(restored->body.row_page.GetRow(victim), original);
    EXPECT_EQ(restored->body.row_page.GetRow(survivor), enlarged);
    EXPECT_EQ(restored->body.row_page.RowCount(), 2U);
  }
}

// Aborting an INSERT must restore the empty slot it came from. Using DeleteRow
// instead leaves the inserted row's length in hole_sizes_ as a phantom undo
// reservation; a later insert on a full page then subtracts it as a locked
// hole and wrongly returns kNoSpace.
TEST_F(PageManagerTest, AbortInsertClearsHoleReservation) {
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid = page->PageID();
  ASSIGN_OR_ASSERT_FAIL(slot_t, kept,
                        page->Insert(setup, std::string(4096, 'a')));
  page.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());

  slot_t aborted_slot = 0;
  {
    auto undone = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, ref, pm_->GetPage(pid));
    ASSIGN_OR_ASSERT_FAIL(slot_t, inserted,
                          ref->Insert(undone, std::string(8192, 'b')));
    aborted_slot = inserted;
    ref.PageUnlock();
    ASSERT_SUCCESS(undone.Abort());
  }

  ASSIGN_OR_ASSERT_FAIL(PageRef, after, pm_->GetPage(pid));
  EXPECT_TRUE(after->body.row_page.GetRow(aborted_slot).empty());
  EXPECT_EQ(after->body.row_page.HoleReservationForTest(aborted_slot), 0U);
  EXPECT_EQ(after->body.row_page.GetRow(kept), std::string(4096, 'a'));
  after.PageUnlock();
}

// P666: an UPDATE shrink frees bytes the abort-restore may need.  While the
// shrinker is open, foreign Inserts must treat the delta like a locked delete
// hole (available = free - reservations); RestoreLiveSlot itself stays
// unchecked, so unreserved consumption would push the page past
// kBlockBudgetBytes on abort.
TEST_F(PageManagerTest, UpdateShrinkReservesFreeSpaceForAbortRestore) {
  Transaction setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid = page->PageID();
  ASSIGN_OR_ASSERT_FAIL(slot_t, victim,
                        page->Insert(setup, std::string(4096, 'a')));
  page.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());

  constexpr size_t kShrunk = 64;
  const size_t freed = 4096 - kShrunk;
  Transaction shrinker = tm_->Begin();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, current, pm_->GetPage(pid));
    ASSERT_SUCCESS(
        current->Update(shrinker, victim, std::string(kShrunk, 'b')));
  }
  EXPECT_TRUE(shrinker.HasWriteSet(RowPosition(pid, victim)));

  Transaction contender = tm_->Begin();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, current, pm_->GetPage(pid));
    const size_t free = current->body.row_page.FreeSize();
    ASSERT_GT(free, freed);
    // Fits the raw free space but eats into the shrink reservation.
    StatusOr<slot_t> refused =
        current->Insert(contender, std::string(free - (freed / 2), 'c'));
    EXPECT_EQ(refused.GetStatus(), Status::kNoSpace)
        << "shrink delta must stay reserved for the abort-restore";
    // Inside the reservation it still inserts.
    ASSERT_SUCCESS(
        current->Insert(contender, std::string(free - freed - 64, 'd'))
            .GetStatus());
  }
  ASSERT_SUCCESS(contender.Abort());
  ASSERT_SUCCESS(shrinker.Abort());
  ASSIGN_OR_ASSERT_FAIL(PageRef, restored, pm_->GetPage(pid));
  EXPECT_EQ(restored->body.row_page.GetRow(victim), std::string(4096, 'a'));
  EXPECT_LE(restored->body.row_page.UsedBytes(), RowPage::kBlockBudgetBytes);
}

struct TestIndexEntry {
  RowPosition pos;
  Row include;
  friend Encoder& operator<<(Encoder& e, const TestIndexEntry& v) {
    e << v.pos << v.include;
    return e;
  }
  friend Decoder& operator>>(Decoder& d, TestIndexEntry& t) {
    d >> t.pos >> t.include;
    return d;
  }
};

TEST_F(PageManagerTest,
       MultiTxnNonUniqueIndexListDeltaIsolationCommitAbortAndRecovery) {
  constexpr page_id_t tree = 77777;
  const RowPosition pos0(11, 0);
  const RowPosition pos1(11, 1);
  const RowPosition pos2(11, 2);
  const auto encode_positions = [](std::initializer_list<RowPosition> rps) {
    std::vector<TestIndexEntry> entries;
    for (const RowPosition& rp : rps) {
      entries.push_back(TestIndexEntry{.pos = rp, .include = Row()});
    }
    return Encode(entries);
  };
  const auto decode_positions = [](std::string_view bytes) {
    StatusOr<std::vector<TestIndexEntry>> decoded =
        Decode<std::vector<TestIndexEntry>>(bytes);
    EXPECT_EQ(decoded.GetStatus(), Status::kSuccess);
    if (!decoded.HasValue()) {
      return std::vector<RowPosition>{};
    }
    std::vector<RowPosition> out;
    out.reserve(decoded.Value().size());
    for (const TestIndexEntry& e : decoded.Value()) {
      out.push_back(e.pos);
    }
    return out;
  };

  // Seed committed baseline [pos0] under "dup_key".
  {
    Transaction setup = tm_->Begin();
    ASSERT_SUCCESS(
        pm_->LsmInsert(setup, tree, "dup_key", encode_positions({pos0})));
    ASSERT_SUCCESS(setup.PreCommit());
  }

  // T1 removes pos0 and inserts pos1 ([pos0] -> [] -> [pos1]).
  // T2 concurrently reads the live list [pos1] and appends pos2 ([pos1, pos2]).
  Transaction t1 = tm_->Begin();
  Transaction t2 = tm_->Begin();
  Transaction obs = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmDelete(t1, tree, "dup_key"));
  ASSERT_SUCCESS(pm_->LsmInsert(t1, tree, "dup_key", encode_positions({pos1})));
  ASSERT_SUCCESS(
      pm_->LsmUpdate(t2, tree, "dup_key", encode_positions({pos1, pos2})));

  // Scan isolation:
  // - T1 sees only its own changes: [pos1]
  // - T2 sees committed baseline + its own delta: [pos0, pos2]
  // - Observer sees committed baseline: [pos0]
  const auto scan_t1 =
      DrainLsmCursor(*pm_, tree, "dup_key", "dup_key", true, &t1);
  ASSERT_EQ(scan_t1.size(), 1U);
  EXPECT_EQ(decode_positions(scan_t1[0].second),
            (std::vector<RowPosition>{pos1}));

  const auto scan_t2 =
      DrainLsmCursor(*pm_, tree, "dup_key", "dup_key", true, &t2);
  ASSERT_EQ(scan_t2.size(), 1U);
  EXPECT_EQ(decode_positions(scan_t2[0].second),
            (std::vector<RowPosition>{pos0, pos2}));

  const auto scan_obs =
      DrainLsmCursor(*pm_, tree, "dup_key", "dup_key", true, &obs);
  ASSERT_EQ(scan_obs.size(), 1U);
  EXPECT_EQ(decode_positions(scan_obs[0].second),
            (std::vector<RowPosition>{pos0}));

  // Commit T2 while T1 is still active: committed baseline must become
  // [pos0, pos2] without baking in T1's uncommitted pos1 or deletion of pos0.
  ASSERT_SUCCESS(t2.PreCommit());
  const auto scan_obs_after_t2 =
      DrainLsmCursor(*pm_, tree, "dup_key", "dup_key", true, &obs);
  ASSERT_EQ(scan_obs_after_t2.size(), 1U);
  EXPECT_EQ(decode_positions(scan_obs_after_t2[0].second),
            (std::vector<RowPosition>{pos0, pos2}));

  // Abort T1: live memtable and committed state must both equal [pos0, pos2].
  ASSERT_SUCCESS(t1.Abort());
  ASSERT_SUCCESS(obs.Abort());

  ASSIGN_OR_ASSERT_FAIL(std::string, live_after_abort,
                        pm_->LsmRead(tree, "dup_key"));
  EXPECT_EQ(decode_positions(live_after_abort),
            (std::vector<RowPosition>{pos0, pos2}));

  // Verify crash recovery also reconstructs [pos0, pos2] without phantom pos1.
  pm_->DropAllState();
  ASSERT_SUCCESS(rm_->RecoverFrom(0, tm_.get()));
  ASSIGN_OR_ASSERT_FAIL(std::string, recovered, pm_->LsmRead(tree, "dup_key"));
  EXPECT_EQ(decode_positions(recovered),
            (std::vector<RowPosition>{pos0, pos2}));
}

TEST_F(PageManagerTest,
       MultiTxnNonUniqueIndexListOutOfOrderCommitAndFuzzyCheckpointRecovery) {
  constexpr page_id_t tree = 77778;
  const RowPosition pos0(12, 0);
  const RowPosition pos1(12, 1);
  const RowPosition pos2(12, 2);
  const auto encode_positions = [](std::initializer_list<RowPosition> rps) {
    std::vector<TestIndexEntry> entries;
    for (const RowPosition& rp : rps) {
      entries.push_back(TestIndexEntry{.pos = rp, .include = Row()});
    }
    return Encode(entries);
  };
  const auto decode_sorted_positions = [](std::string_view bytes) {
    StatusOr<std::vector<TestIndexEntry>> decoded =
        Decode<std::vector<TestIndexEntry>>(bytes);
    EXPECT_EQ(decoded.GetStatus(), Status::kSuccess);
    std::vector<RowPosition> out;
    if (decoded.HasValue()) {
      out.reserve(decoded.Value().size());
      for (const TestIndexEntry& e : decoded.Value()) {
        out.push_back(e.pos);
      }
      std::sort(out.begin(), out.end(),
                [](const RowPosition& a, const RowPosition& b) {
                  return std::tie(a.page_id, a.slot) <
                         std::tie(b.page_id, b.slot);
                });
    }
    return out;
  };

  {
    Transaction setup = tm_->Begin();
    ASSERT_SUCCESS(
        pm_->LsmInsert(setup, tree, "dup_key", encode_positions({pos0})));
    ASSERT_SUCCESS(setup.PreCommit());
  }

  const lsn_t recovery_anchor_lsn = logger_->BufferedLSN();
  Transaction t1 = tm_->Begin();
  Transaction t2 = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmDelete(t1, tree, "dup_key"));
  ASSERT_SUCCESS(pm_->LsmInsert(t1, tree, "dup_key", encode_positions({pos1})));
  ASSERT_SUCCESS(
      pm_->LsmUpdate(t2, tree, "dup_key", encode_positions({pos1, pos2})));

  ASSERT_SUCCESS(t2.PreCommit());
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(recovery_anchor_lsn));
  ASSERT_SUCCESS(t1.PreCommit());

  ASSIGN_OR_ASSERT_FAIL(std::string, after_commits,
                        pm_->LsmRead(tree, "dup_key"));
  EXPECT_EQ(decode_sorted_positions(after_commits),
            (std::vector<RowPosition>{pos1, pos2}));

  pm_->DropAllState();
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr));
  ASSERT_SUCCESS(rm_->RecoverFrom(0, tm_.get()));

  ASSIGN_OR_ASSERT_FAIL(std::string, recovered, pm_->LsmRead(tree, "dup_key"));
  EXPECT_EQ(decode_sorted_positions(recovered),
            (std::vector<RowPosition>{pos1, pos2}));
}

TEST_F(PageManagerTest, ConcurrentLsmReadsSurviveCheckpointFileRotation) {
  constexpr int kTrees = 4;
  constexpr int kKeysPerTree = 64;
  const std::string payload(1024, 'v');

  {
    Transaction setup = tm_->Begin();
    for (int t = 0; t < kTrees; ++t) {
      const page_id_t tree = 91000 + t;
      for (int k = 0; k < kKeysPerTree; ++k) {
        ASSERT_SUCCESS(pm_->LsmInsert(
            setup, tree, "k" + std::to_string(k),
            payload + ":" + std::to_string(t) + ":" + std::to_string(k)));
      }
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));

  std::atomic<bool> stop{false};
  std::atomic<int> failures{0};
  std::vector<std::jthread> readers;
  readers.reserve(4);
  for (int r = 0; r < 4; ++r) {
    readers.emplace_back([&, r] {
      int iter = 0;
      while (!stop.load(std::memory_order_relaxed)) {
        const int t = (r + iter) % kTrees;
        const int k = (r * 7 + iter) % kKeysPerTree;
        const page_id_t tree = 91000 + t;
        const std::string key = "k" + std::to_string(k);
        const std::string expected =
            payload + ":" + std::to_string(t) + ":" + std::to_string(k);
        const StatusOr<std::string> got = pm_->LsmRead(tree, key);
        if (!got.HasValue() || got.Value() != expected) {
          failures.fetch_add(1, std::memory_order_relaxed);
          break;
        }
        Status scan_st = Status::kSuccess;
        const auto rows =
            DrainLsmCursor(*pm_, tree, key, key, true, nullptr, &scan_st);
        if (scan_st != Status::kSuccess || rows.size() != 1U ||
            rows[0].second != expected) {
          failures.fetch_add(1, std::memory_order_relaxed);
          break;
        }
        ++iter;
      }
    });
  }

  for (int round = 0; round < 12; ++round) {
    Transaction writer = tm_->Begin();
    for (int t = 0; t < kTrees; ++t) {
      const page_id_t tree = 91000 + t;
      ASSERT_SUCCESS(pm_->LsmInsert(writer, tree,
                                    "extra_" + std::to_string(round), payload));
    }
    ASSERT_SUCCESS(writer.PreCommit());
    ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));
  }

  stop.store(true, std::memory_order_relaxed);
  readers.clear();
  EXPECT_EQ(failures.load(), 0);

  pm_->DropAllState();
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr));
  ASSIGN_OR_ASSERT_FAIL(std::string, reloaded, pm_->LsmRead(91000, "k0"));
  EXPECT_EQ(reloaded, payload + ":0:0");
}

TEST_F(PageManagerTest, EvictsColdCommittedPagesToDiskAndReloadsOnAccess) {
  // Enforce a tiny 256 KiB buffer pool limit so multiple 20 KiB committed pages
  // trigger eviction to <db>.db.blocks and transparent reload on GetPage.
  pm_->SetBufferPoolLimitBytesForTest(256ULL * 1024ULL);
  std::vector<std::pair<page_id_t, slot_t>> refs;
  refs.reserve(40);
  const std::string payload(8000, 'X');
  for (int i = 0; i < 40; ++i) {
    Transaction txn = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                          pm_->AllocateNewPage(txn, PageType::kRowPage));
    const page_id_t pid = page->PageID();
    ASSIGN_OR_ASSERT_FAIL(slot_t, slot, page->Insert(txn, payload));
    page.PageUnlock();
    ASSERT_SUCCESS(txn.PreCommit());
    refs.emplace_back(pid, slot);
  }
  EXPECT_GT(pm_->EvictedPageCount(), 0U);
  EXPECT_LE(pm_->ResidentBytes(), 512U * 1024U);

  // Verify every page (evicted or resident) returns intact rows cleanly.
  Transaction reader = tm_->Begin();
  for (const auto& [pid, slot] : refs) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, loaded, pm_->GetPage(pid, /*shared=*/true));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, row, loaded->Read(reader, slot));
    EXPECT_EQ(row, payload);
  }
  ASSERT_SUCCESS(reader.PreCommit());

  // Persist v4 checkpoint (>1 MiB payload / evicted blocks), simulate restart,
  // and verify reload + lazy hydration work identically.
  const lsn_t ckpt_lsn = logger_->BufferedLSN();
  ASSERT_SUCCESS(logger_->WaitForDurable(ckpt_lsn));
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(ckpt_lsn));
  pm_->DropAllPages();
  lsn_t loaded_lsn = 0;
  bool loaded = false;
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(&loaded_lsn, &loaded));
  EXPECT_TRUE(loaded);
  EXPECT_EQ(loaded_lsn, ckpt_lsn);
  EXPECT_EQ(pm_->EvictedPageCount(), refs.size());

  Transaction post = tm_->Begin();
  for (const auto& [pid, slot] : refs) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, loaded_page,
                          pm_->GetPage(pid, /*shared=*/false));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, row, loaded_page->Read(post, slot));
    EXPECT_EQ(row, payload);
  }
  ASSERT_SUCCESS(post.PreCommit());
}

TEST_F(PageManagerTest, CompactNonResidentDirectoryAndRejectsV3Checkpoint) {
  pm_->SetBufferPoolLimitBytesForTest(size_t{64} << 10);

  constexpr int kPages = 600;
  std::vector<page_id_t> pids;
  std::vector<slot_t> slots;
  pids.reserve(kPages);
  slots.reserve(kPages);

  Transaction setup = tm_->Begin();
  for (int i = 0; i < kPages; ++i) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    const std::string payload =
        "compact_row_" + std::to_string(i) + "_" + std::string(1600, 'x');
    ASSIGN_OR_ASSERT_FAIL(slot_t, slot, page->Insert(setup, payload));
    pids.push_back(page->PageID());
    slots.push_back(slot);
    page.PageUnlock();
  }
  ASSERT_SUCCESS(setup.PreCommit());
  ASSERT_SUCCESS(pm_->EvictColdPagesForTest(size_t{32} << 10));

  EXPECT_GE(pm_->EvictedPageCount(), 500U);
  // Resident page memory stays near the target pool limit because clean
  // evicted pages are dropped from `blocks_` instead of retaining shells.
  EXPECT_LE(pm_->ResidentBytes(), size_t{96} << 10);
  // 16B sparse chunk table slots use well under 24B/evicted page when dense.
  EXPECT_LE(pm_->EvictedDirBytes(), (pm_->EvictedPageCount() * 24U) + 4096U);

  // Fault a subset of evicted pages back from `.blocks`.
  Transaction reader = tm_->Begin();
  for (const size_t i : {size_t{0}, size_t{17}, size_t{255}, size_t{256},
                         size_t{511}, size_t{599}}) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, page, pm_->GetPage(pids[i]));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, row, page->Read(reader, slots[i]));
    const std::string expected =
        "compact_row_" + std::to_string(i) + "_" + std::string(1600, 'x');
    EXPECT_EQ(row, expected);
    page.PageUnlock();
  }
  ASSERT_SUCCESS(reader.PreCommit());

  // Craft a version-3 header on top of a valid v4 checkpoint and confirm ADR
  // 0011 version rejection fails explicitly with Status::kCorrupt.
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));
  std::string ckpt_bytes;
  {
    std::ifstream in(prefix_ + ".db", std::ios::binary);
    ASSERT_TRUE(in.good());
    ckpt_bytes.assign(std::istreambuf_iterator<char>(in),
                      std::istreambuf_iterator<char>());
  }
  ASSERT_GE(ckpt_bytes.size(), 16U);
  const size_t magic_pos = ckpt_bytes.find("TLSMCKP1");
  ASSERT_NE(magic_pos, std::string::npos);
  const size_t ver_pos = magic_pos + 8;
  ASSERT_LE(ver_pos + sizeof(uint32_t) + sizeof(uint32_t), ckpt_bytes.size());
  {
    uint32_t ver = 0;
    std::memcpy(&ver, ckpt_bytes.data() + ver_pos, sizeof(ver));
    ASSERT_EQ(ver, PageManager::kFuzzyCheckpointVersion);
  }
  const std::string bad_path = prefix_ + ".db.v3";
  const uint32_t v3 = 3;
  std::memcpy(ckpt_bytes.data() + ver_pos, &v3, sizeof(v3));
  const uint32_t new_crc =
      Crc32C(ckpt_bytes.data(), ckpt_bytes.size() - sizeof(uint32_t));
  std::memcpy(ckpt_bytes.data() + ckpt_bytes.size() - sizeof(uint32_t),
              &new_crc, sizeof(new_crc));
  {
    std::ofstream out(bad_path, std::ios::binary | std::ios::trunc);
    out.write(ckpt_bytes.data(),
              static_cast<std::streamsize>(ckpt_bytes.size()));
    ASSERT_TRUE(out.good());
  }
  StatusOr<std::unique_ptr<PageManager>> bad_open =
      PageManager::Create(bad_path, 64, true);
  if (bad_open.HasValue()) {
    lsn_t start = 0;
    EXPECT_EQ(bad_open.Value()->LoadFuzzyCheckpoint(&start), Status::kCorrupt);
  } else {
    EXPECT_EQ(bad_open.GetStatus(), Status::kCorrupt);
  }
  std::ignore = std::remove(bad_path.c_str());
}

TEST_F(PageManagerTest,
       OutOfCoreDatasetBeyond5xPoolWithLsmCompactionAndRestart) {
  constexpr size_t kPoolBytes = size_t{96} << 10;
  pm_->SetBufferPoolLimitBytesForTest(kPoolBytes);

  // Write >5x pool size (>600 KiB) in RowPages plus multi-batch LSM entries so
  // both `.blocks.<gen>` and `.lsm.<gen>` (with K-way compaction across >=4
  // persisted runs) are exercised across restart.
  constexpr int kBatches = 5;
  constexpr int kPagesPerBatch = 36;
  constexpr int kLsmKeysPerBatch = 180;
  constexpr page_id_t kTreeA = 70001;
  constexpr page_id_t kTreeB = 70002;

  std::vector<std::pair<page_id_t, slot_t>> rows;
  rows.reserve(static_cast<size_t>(kBatches) * kPagesPerBatch);

  for (int b = 0; b < kBatches; ++b) {
    Transaction txn = tm_->Begin();
    for (int p = 0; p < kPagesPerBatch; ++p) {
      const int idx = (b * kPagesPerBatch) + p;
      ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                            pm_->AllocateNewPage(txn, PageType::kRowPage));
      const std::string payload =
          "row_" + std::to_string(idx) + "_" + std::string(3400, 'r');
      ASSIGN_OR_ASSERT_FAIL(slot_t, slot, page->Insert(txn, payload));
      rows.emplace_back(page->PageID(), slot);
      page.PageUnlock();
    }
    for (int k = 0; k < kLsmKeysPerBatch; ++k) {
      const int kid = (b * kLsmKeysPerBatch) + k;
      std::array<char, 32> kbuf{};
      (void)std::snprintf(kbuf.data(), kbuf.size(), "k_%05d", kid);
      const std::string val(768, static_cast<char>('a' + (kid % 26)));
      ASSERT_SUCCESS(pm_->LsmInsert(txn, kTreeA, kbuf.data(), val));
      if (k % 3 == 0) {
        ASSERT_SUCCESS(pm_->LsmInsert(txn, kTreeB, kbuf.data(), val));
      }
      if (b > 0 && kid % 17 == 0) {
        std::array<char, 32> delbuf{};
        (void)std::snprintf(delbuf.data(), delbuf.size(), "k_%05d", kid - 1);
        ASSERT_SUCCESS(pm_->LsmDelete(txn, kTreeA, delbuf.data()));
      }
    }
    ASSERT_SUCCESS(txn.PreCommit());
    ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));
  }

  ASSERT_SUCCESS(pm_->EvictColdPagesForTest(kPoolBytes));
  EXPECT_GE(pm_->EvictedPageCount(), 100U);
  EXPECT_LE(pm_->ResidentBytes(), kPoolBytes * 2U);

  // Drop in-memory state and recover from the latest fuzzy checkpoint + WAL.
  tm_.reset();
  rm_.reset();
  logger_.reset();
  pm_.reset();

  pm_ = PageManager::Create(prefix_ + ".db", 64, true).MoveValue();
  pm_->SetBufferPoolLimitBytesForTest(kPoolBytes);
  logger_ = Logger::Create(prefix_ + ".log").MoveValue();
  pm_->SetDurableWaiter(
      [l = logger_.get()](lsn_t lsn) { return l->WaitForDurable(lsn); });
  rm_ = std::make_unique<RecoveryManager>(prefix_ + ".log", pm_->GetPool(),
                                          logger_->SegmentSize());
  rm_->SetLogger(logger_.get());
  tm_ =
      std::make_unique<TransactionManager>(pm_.get(), logger_.get(), rm_.get());
  ASSERT_SUCCESS(rm_->RecoverFrom(0, tm_.get()));

  Transaction verify = tm_->Begin();
  for (size_t i = 0; i < rows.size(); ++i) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, page, pm_->GetPage(rows[i].first));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, got,
                          page->Read(verify, rows[i].second));
    const std::string expected =
        "row_" + std::to_string(i) + "_" + std::string(3400, 'r');
    ASSERT_EQ(got, expected);
    page.PageUnlock();
  }

  const auto range_a =
      DrainLsmCursor(*pm_, kTreeA, "k_00000", "k_99999", true, &verify);
  // Tree A inserts one key per (batch, slot) and tombstones kid-1 whenever
  // b > 0 && kid % 17 == 0. Mirror that generation here so a lost key or a
  // resurrected tombstone is caught, not just an empty scan.
  std::set<int> deleted_a;
  for (int b = 1; b < kBatches; ++b) {
    for (int k = 0; k < kLsmKeysPerBatch; ++k) {
      const int kid = (b * kLsmKeysPerBatch) + k;
      if (kid % 17 == 0) {
        deleted_a.insert(kid - 1);
      }
    }
  }
  EXPECT_EQ(range_a.size(), static_cast<size_t>(kBatches * kLsmKeysPerBatch) -
                                deleted_a.size());
  const auto range_b =
      DrainLsmCursor(*pm_, kTreeB, "k_00000", "k_99999", true, &verify);
  EXPECT_EQ(range_b.size(),
            static_cast<size_t>(kBatches * (kLsmKeysPerBatch / 3)));

  // Spot-check deleted vs live keys after K-way merge + restart.
  const auto pt_del =
      DrainLsmCursor(*pm_, kTreeA, "k_00186", "k_00186", true, &verify);
  EXPECT_TRUE(pt_del.empty());
  const auto pt_live =
      DrainLsmCursor(*pm_, kTreeA, "k_00187", "k_00187", true, &verify);
  ASSERT_EQ(pt_live.size(), 1U);
  EXPECT_EQ(pt_live[0].second,
            std::string(768, static_cast<char>('a' + (187 % 26))));
  ASSERT_SUCCESS(verify.PreCommit());
}

TEST_F(PageManagerTest,
       UncommittedDirtyPagesSpillUnderTightPoolForUpdateInsertAndCommit) {
  constexpr size_t kPoolBytes = size_t{64} << 10;
  pm_->SetBufferPoolLimitBytesForTest(kPoolBytes);

  constexpr int kBasePages = 40;
  constexpr int kNewPages = 120;
  std::vector<std::pair<page_id_t, slot_t>> base_rows;
  base_rows.reserve(kBasePages);
  {
    Transaction base = tm_->Begin();
    for (int i = 0; i < kBasePages; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                            pm_->AllocateNewPage(base, PageType::kRowPage));
      const std::string payload =
          "base_" + std::to_string(i) + "_" + std::string(3400, 'b');
      ASSIGN_OR_ASSERT_FAIL(slot_t, slot, page->Insert(base, payload));
      base_rows.emplace_back(page->PageID(), slot);
      page.PageUnlock();
    }
    ASSERT_SUCCESS(base.PreCommit());
  }

  std::vector<std::pair<page_id_t, slot_t>> new_rows;
  new_rows.reserve(kNewPages);
  {
    Transaction bulk = tm_->Begin();
    for (size_t i = 0; i < static_cast<size_t>(kBasePages); ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, page, pm_->GetPage(base_rows[i].first));
      const std::string upd =
          "upd_" + std::to_string(i) + "_" + std::string(3400, 'u');
      ASSERT_SUCCESS(page->Update(bulk, base_rows[i].second, upd));
      page.PageUnlock();
    }
    for (size_t i = 0; i < static_cast<size_t>(kNewPages); ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                            pm_->AllocateNewPage(bulk, PageType::kRowPage));
      const std::string ins =
          "new_" + std::to_string(i) + "_" + std::string(3400, 'n');
      ASSIGN_OR_ASSERT_FAIL(slot_t, slot, page->Insert(bulk, ins));
      new_rows.emplace_back(page->PageID(), slot);
      page.PageUnlock();
    }

    ASSERT_SUCCESS(pm_->EvictColdPagesForTest(kPoolBytes / 2));
    EXPECT_GT(pm_->UncommittedSpillEvictions(), 0U);
    EXPECT_GT(pm_->UncommittedSpillCount(), 0U);
    EXPECT_LE(pm_->ResidentBytes(), kPoolBytes);

    // Fault spilled uncommitted pages (both updated-committed and new
    // uncommitted-only pages) back before commit and check live values.
    {
      ASSIGN_OR_ASSERT_FAIL(PageRef, p0, pm_->GetPage(base_rows[0].first));
      ASSIGN_OR_ASSERT_FAIL(std::string_view, v0,
                            p0->Read(bulk, base_rows[0].second));
      EXPECT_EQ(v0, "upd_0_" + std::string(3400, 'u'));
      p0.PageUnlock();

      ASSIGN_OR_ASSERT_FAIL(PageRef, pn, pm_->GetPage(new_rows[0].first));
      ASSIGN_OR_ASSERT_FAIL(std::string_view, vn,
                            pn->Read(bulk, new_rows[0].second));
      EXPECT_EQ(vn, "new_0_" + std::string(3400, 'n'));
      pn.PageUnlock();
    }
    EXPECT_GT(pm_->UncommittedSpillFaults(), 0U);

    ASSERT_SUCCESS(bulk.PreCommit());
  }

  EXPECT_EQ(pm_->UncommittedSpillCount(), 0U);
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));

  // Restart and confirm every updated and newly inserted row persisted.
  tm_.reset();
  rm_.reset();
  logger_.reset();
  pm_.reset();
  pm_ = PageManager::Create(prefix_ + ".db", 64, true).MoveValue();
  pm_->SetBufferPoolLimitBytesForTest(kPoolBytes);
  logger_ = Logger::Create(prefix_ + ".log").MoveValue();
  pm_->SetDurableWaiter(
      [l = logger_.get()](lsn_t lsn) { return l->WaitForDurable(lsn); });
  rm_ = std::make_unique<RecoveryManager>(prefix_ + ".log", pm_->GetPool(),
                                          logger_->SegmentSize());
  rm_->SetLogger(logger_.get());
  tm_ =
      std::make_unique<TransactionManager>(pm_.get(), logger_.get(), rm_.get());
  ASSERT_SUCCESS(rm_->RecoverFrom(0, tm_.get()));

  Transaction verify = tm_->Begin();
  for (size_t i = 0; i < static_cast<size_t>(kBasePages); ++i) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, p, pm_->GetPage(base_rows[i].first));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, got,
                          p->Read(verify, base_rows[i].second));
    ASSERT_EQ(got, "upd_" + std::to_string(i) + "_" + std::string(3400, 'u'));
    p.PageUnlock();
  }
  for (size_t i = 0; i < static_cast<size_t>(kNewPages); ++i) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, p, pm_->GetPage(new_rows[i].first));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, got,
                          p->Read(verify, new_rows[i].second));
    ASSERT_EQ(got, "new_" + std::to_string(i) + "_" + std::string(3400, 'n'));
    p.PageUnlock();
  }
  ASSERT_SUCCESS(verify.PreCommit());
}

TEST_F(PageManagerTest, UncommittedSpilledPagesAbortAndCrashDiscardOverlays) {
  constexpr size_t kPoolBytes = size_t{64} << 10;
  pm_->SetBufferPoolLimitBytesForTest(kPoolBytes);

  constexpr int kBasePages = 24;
  constexpr int kExtraPages = 60;
  std::vector<std::pair<page_id_t, slot_t>> base_rows;
  base_rows.reserve(kBasePages);
  {
    Transaction setup = tm_->Begin();
    for (int i = 0; i < kBasePages; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, p,
                            pm_->AllocateNewPage(setup, PageType::kRowPage));
      ASSIGN_OR_ASSERT_FAIL(slot_t, slot,
                            p->Insert(setup, "baseline_" + std::to_string(i) +
                                                 "_" + std::string(3400, 'z')));
      base_rows.emplace_back(p->PageID(), slot);
      p.PageUnlock();
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  // 1) Aborted transaction after uncommitted page spill restores baseline rows
  // and drops uncommitted-only spilled pages cleanly.
  {
    Transaction doomed = tm_->Begin();
    for (size_t i = 0; i < static_cast<size_t>(kBasePages); ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, p, pm_->GetPage(base_rows[i].first));
      ASSERT_SUCCESS(p->Update(
          doomed, base_rows[i].second,
          "aborted_" + std::to_string(i) + "_" + std::string(3400, 'a')));
      p.PageUnlock();
    }
    for (int i = 0; i < kExtraPages; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, p,
                            pm_->AllocateNewPage(doomed, PageType::kRowPage));
      ASSERT_SUCCESS(p->Insert(doomed, std::string(3400, 'q')).GetStatus());
      p.PageUnlock();
    }
    ASSERT_SUCCESS(pm_->EvictColdPagesForTest(kPoolBytes / 4));
    EXPECT_GT(pm_->UncommittedSpillEvictions(), 0U);
    EXPECT_LE(pm_->ResidentBytes(), kPoolBytes);
    ASSERT_SUCCESS(doomed.Abort());
  }
  EXPECT_EQ(pm_->UncommittedSpillCount(), 0U);

  // 2) Fuzzy checkpoint DURING an active spilled uncommitted TX followed by a
  // crash must persist ONLY committed baselines (ADR 0007 invariant).
  const uint64_t spills_before = pm_->UncommittedSpillEvictions();
  {
    Transaction loser = tm_->Begin();
    for (size_t i = 0; i < static_cast<size_t>(kBasePages); ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, p, pm_->GetPage(base_rows[i].first));
      ASSERT_SUCCESS(p->Update(
          loser, base_rows[i].second,
          "crashed_" + std::to_string(i) + "_" + std::string(3400, 'x')));
      p.PageUnlock();
    }
    std::vector<page_id_t> loser_new_pids;
    for (int i = 0; i < kExtraPages; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, p,
                            pm_->AllocateNewPage(loser, PageType::kRowPage));
      loser_new_pids.push_back(p->PageID());
      ASSERT_SUCCESS(p->Insert(loser, std::string(3400, 'y')).GetStatus());
      p.PageUnlock();
    }
    ASSERT_SUCCESS(pm_->EvictColdPagesForTest(kPoolBytes / 4));
    EXPECT_GT(pm_->UncommittedSpillEvictions(), spills_before);
    ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));
    ASSERT_SUCCESS(logger_->WaitForDurable(logger_->BufferedLSN()));

    // Crash without abort or commit.
    pm_->DropAllPages();
    loser = Transaction();

    tm_.reset();
    rm_.reset();
    logger_.reset();
    pm_.reset();
    pm_ = PageManager::Create(prefix_ + ".db", 64, true).MoveValue();
    logger_ = Logger::Create(prefix_ + ".log").MoveValue();
    pm_->SetDurableWaiter(
        [l = logger_.get()](lsn_t lsn) { return l->WaitForDurable(lsn); });
    rm_ = std::make_unique<RecoveryManager>(prefix_ + ".log", pm_->GetPool(),
                                            logger_->SegmentSize());
    rm_->SetLogger(logger_.get());
    tm_ = std::make_unique<TransactionManager>(pm_.get(), logger_.get(),
                                               rm_.get());
    ASSERT_SUCCESS(rm_->RecoverFrom(0, tm_.get()));

    Transaction verify = tm_->Begin();
    for (size_t i = 0; i < static_cast<size_t>(kBasePages); ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, p, pm_->GetPage(base_rows[i].first));
      ASSIGN_OR_ASSERT_FAIL(std::string_view, got,
                            p->Read(verify, base_rows[i].second));
      ASSERT_EQ(got,
                "baseline_" + std::to_string(i) + "_" + std::string(3400, 'z'));
      p.PageUnlock();
    }
    for (page_id_t pid : loser_new_pids) {
      auto p_or = pm_->GetPage(pid);
      EXPECT_FALSE(p_or.HasValue());
    }
    ASSERT_SUCCESS(verify.PreCommit());
  }
}

TEST_F(PageManagerTest,
       ReplayCommittedLargeIndexListExactMatchAndGeneralDelta) {
  constexpr page_id_t tree = 88888;
  const auto encode_positions = [](const std::vector<RowPosition>& rps) {
    std::vector<TestIndexEntry> entries;
    entries.reserve(rps.size());
    for (const RowPosition& rp : rps) {
      entries.push_back(TestIndexEntry{.pos = rp, .include = Row()});
    }
    return Encode(entries);
  };
  const auto decode_positions = [](std::string_view bytes) {
    StatusOr<std::vector<TestIndexEntry>> decoded =
        Decode<std::vector<TestIndexEntry>>(bytes);
    EXPECT_EQ(decoded.GetStatus(), Status::kSuccess);
    if (!decoded.HasValue()) {
      return std::vector<RowPosition>{};
    }
    std::vector<RowPosition> out;
    out.reserve(decoded.Value().size());
    for (const TestIndexEntry& e : decoded.Value()) {
      out.push_back(e.pos);
    }
    return out;
  };

  std::vector<RowPosition> baseline;
  baseline.reserve(300);
  for (size_t i = 0; i < 300; ++i) {
    baseline.emplace_back(static_cast<page_id_t>(20 + (i / 50)),
                          static_cast<slot_t>(i % 50));
  }
  {
    Transaction setup = tm_->Begin();
    ASSERT_SUCCESS(
        pm_->LsmInsert(setup, tree, "hot_key", encode_positions(baseline)));
    ASSERT_SUCCESS(setup.PreCommit());
  }

  // Concurrent append (+50) followed by erase (-10) reading the live state
  // exercises both exact-equality fast path (when sequential) and general
  // delta.
  std::vector<RowPosition> after_t1 = baseline;
  after_t1.reserve(50);
  for (size_t i = 0; i < 50; ++i) {
    after_t1.emplace_back(static_cast<page_id_t>(100 + i), 0);
  }
  std::vector<RowPosition> after_t2 = after_t1;
  after_t2.erase(after_t2.begin(), after_t2.begin() + 10);

  Transaction t1 = tm_->Begin();
  Transaction t2 = tm_->Begin();
  ASSERT_SUCCESS(
      pm_->LsmUpdate(t1, tree, "hot_key", encode_positions(after_t1)));
  ASSERT_SUCCESS(
      pm_->LsmUpdate(t2, tree, "hot_key", encode_positions(after_t2)));
  // Commit in reverse order so replay applies t1 then t2 with exact deltas.
  ASSERT_SUCCESS(t2.PreCommit());
  ASSERT_SUCCESS(t1.PreCommit());

  pm_->DropAllState();
  ASSERT_SUCCESS(rm_->RecoverFrom(0, tm_.get()));

  ASSIGN_OR_ASSERT_FAIL(std::string, recovered, pm_->LsmRead(tree, "hot_key"));
  const std::vector<RowPosition> recovered_pos = decode_positions(recovered);
  EXPECT_EQ(recovered_pos, after_t2);
}

// #1110: Insert must not pay a write-intent acquire/release pair per hole.
// Pins the verdicts the restructured scan shares with the old per-hole
// probing: committed holes are first-fit candidates, foreign-intent holes
// only feed the locked-byte accounting (read-only probe), the too-large
// record short-circuits without touching any intent, and the row that is
// written reads back.
TEST_F(PageManagerTest, InsertOnHoleyPageKeepsIntentVerdicts) {
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid = page->PageID();
  std::vector<slot_t> slots;
  slots.reserve(20);
  for (int i = 0; i < 20; ++i) {
    ASSIGN_OR_ASSERT_FAIL(slot_t, slot,
                          page->Insert(setup, "row-" + std::to_string(i)));
    slots.push_back(slot);
  }
  // Holes at index 3/7/11 belong to a committed delete (no intent held);
  // index 5/9 stay write-intent-locked by the open `foreign` txn below.
  for (const size_t idx : {3U, 7U, 11U}) {
    ASSERT_SUCCESS(page->Delete(setup, slots[idx]));
  }
  page.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());

  auto foreign = tm_->Begin();
  {
    auto foreign_ref = pm_->GetPage(pid, /*shared=*/false);
    ASSERT_TRUE(foreign_ref.HasValue());
    for (const size_t idx : {5U, 9U}) {
      ASSERT_SUCCESS(foreign_ref.Value()->Delete(foreign, slots[idx]));
    }
    foreign_ref.Value().PageUnlock();
  }

  auto probe = tm_->Begin();
  auto probe_ref = pm_->GetPage(pid, /*shared=*/false);
  ASSERT_TRUE(probe_ref.HasValue());
  // First-fit lands on the earliest committed-freed hole (index 3): the
  // foreign-intent hole at index 5 must not steal it and must not be
  // acquired/released as a side effect.  #1110 contract: exactly ONE
  // write-intent acquire attempt (the candidate); the rest are read-only.
  RowPage::ResetHoleAcquireProbesForTest();
  ASSIGN_OR_ASSERT_FAIL(slot_t, reused, probe_ref.Value()->Insert(probe, "ok"));
  EXPECT_EQ(reused, slots[3]);
  EXPECT_EQ(RowPage::HoleAcquireProbesForTest(), 1U);
  ASSIGN_OR_ASSERT_FAIL(std::string_view, read_back,
                        probe_ref.Value()->Read(probe, reused));
  EXPECT_EQ(read_back, "ok");
  // A record beyond the whole block budget returns kNoSpace without ever
  // probing an intent: index 7's hole remains acquirable by this txn.
  const auto big = std::string(kPageBodySize * 2, 'z');
  RowPage::ResetHoleAcquireProbesForTest();
  EXPECT_EQ(probe_ref.Value()->Insert(probe, big).GetStatus(),
            Status::kNoSpace);
  EXPECT_EQ(RowPage::HoleAcquireProbesForTest(), 0U);
  const RowPosition hole(pid, slots[7]);
  ASSERT_TRUE(probe.TryAddWriteSet(hole));
  probe.ReleaseWriteIntent(hole);
  probe_ref.Value().PageUnlock();
  ASSERT_SUCCESS(foreign.PreCommit());
  ASSERT_SUCCESS(probe.PreCommit());
}

// Erasing the interior of a free-id range splits it in two; the split must
// honor kMaxRanges exactly like Insert/LoadRanges, or the checkpoint writer
// emits a free-range count the next LoadFuzzyCheckpoint rejects as kCorrupt.
TEST(BoundedFreeIdSetTest, EraseSplitEnforcesMaxRanges) {
  BoundedFreeIdSet free_ids;
  std::vector<std::pair<page_id_t, page_id_t>> ranges;
  ranges.reserve(BoundedFreeIdSet::kMaxRanges);
  for (size_t i = 0; i < BoundedFreeIdSet::kMaxRanges; ++i) {
    const auto lo = static_cast<page_id_t>((4 * i) + 1);
    ranges.emplace_back(lo, lo + 2);
  }
  free_ids.LoadRanges(ranges);
  ASSERT_EQ(free_ids.RangeCount(), BoundedFreeIdSet::kMaxRanges);
  // Interior erase of the lowest range: without the bound check the split
  // grows the map to kMaxRanges + 1.
  free_ids.Erase(2);
  EXPECT_LE(free_ids.RangeCount(), BoundedFreeIdSet::kMaxRanges);
  EXPECT_FALSE(free_ids.Contains(2));
  EXPECT_TRUE(free_ids.Contains(3));
  // Further interior splits stay bounded too.
  free_ids.Erase(6);
  EXPECT_LE(free_ids.RangeCount(), BoundedFreeIdSet::kMaxRanges);
  EXPECT_FALSE(free_ids.Contains(6));
}

TEST(EvictedPageTableTest, SetWithInvalidDescUndoesInsertBookkeeping) {
  // T4184: Set() used to only count empty->occupied transitions; writing an
  // invalid desc over an occupied slot left Count() overstating the live
  // entries forever (and kept Erase's count==0 chunk reclaim from firing).
  EvictedPageTable table;
  const EvictedPageDesc valid{
      .disk_offset = 4096, .disk_length = 1024, .file_gen = 1};
  table.Set(7, valid);
  ASSERT_TRUE(table.Contains(7));
  EXPECT_EQ(table.Count(), 1U);

  table.Set(7, EvictedPageDesc{});  // invalidate through Set
  EXPECT_FALSE(table.Contains(7));
  EXPECT_EQ(table.Count(), 0U);

  // Repeated valid/invalid round trips must not drift the count either.
  for (int i = 0; i < 4; ++i) {
    table.Set(7, valid);
    table.Set(7, EvictedPageDesc{});
  }
  EXPECT_EQ(table.Count(), 0U);
  table.Set(7, valid);
  EXPECT_EQ(table.Count(), 1U);
}

TEST(EvictedPageTableTest, InvalidDescNeverLeaksAnEmptyChunk) {
  EvictedPageTable table;
  const EvictedPageDesc valid{
      .disk_offset = 4096, .disk_length = 1024, .file_gen = 1};

  // Setting an invalid desc where no chunk exists must not allocate a chunk
  // that Erase would then refuse to reclaim (it reports {false, 0}).
  EXPECT_EQ(table.Set(7, EvictedPageDesc{}), 0);
  EXPECT_EQ(table.Bytes(), 0U);
  EXPECT_FALSE(table.Contains(7));
  EXPECT_FALSE(table.Erase(7).first);
  EXPECT_EQ(table.Bytes(), 0U);

  // A chunk emptied by invalidation through Set is reclaimed on the spot.
  EXPECT_GT(table.Set(7, valid), 0);
  EXPECT_GT(table.Bytes(), 0U);
  EXPECT_LT(table.Set(7, EvictedPageDesc{}), 0);
  EXPECT_EQ(table.Bytes(), 0U);
  EXPECT_FALSE(table.Contains(7));
}

// T1936: RowPage::InsertRowAt is the public low-level entry used by WAL
// hole-fill; internal callers pre-gate capacity but a slot at/over
// kMaxSlotsPerBlock must be rejected at the entry itself, not grow the
// packed slot index toward a 65535-entry (~256 KiB) page.
TEST(RowPageSlotCapTest, InsertRowAtRejectsSlotsAtOrPastCap) {
  RowPage page;
  page.Initialize();
  const StatusOr<slot_t> at_cap =
      page.InsertRowAt(RowPage::kMaxSlotsPerBlock, "r");
  ASSERT_FALSE(at_cap.HasValue());
  EXPECT_EQ(at_cap.GetStatus(), Status::kNoSpace);

  const StatusOr<slot_t> past_cap = page.InsertRowAt(
      static_cast<slot_t>(RowPage::kMaxSlotsPerBlock + 100), "r");
  ASSERT_FALSE(past_cap.HasValue());
  EXPECT_EQ(past_cap.GetStatus(), Status::kNoSpace);
  EXPECT_EQ(page.RowCount(), 0);

  const StatusOr<slot_t> in_range = page.InsertRowAt(0, "r");
  ASSERT_TRUE(in_range.HasValue());
  EXPECT_EQ(page.RowCount(), 1);
}

// T10851: PageInit is also called by recovery/abort paths that hold no
// PageRef. A recycled Page carrying the previous generation's exclusive
// owner would make IsExclusivelyOwnedByCurrentThread() spuriously true, so
// lock_page_if_needed would skip the content latch and race. PageInit must
// clear the owner so the next latch is always taken.
TEST(PageInitTest, ClearsStaleExclusiveOwner) {
  Page page(1, PageType::kRowPage);
  page.SetExclusiveOwner(std::this_thread::get_id());
  ASSERT_TRUE(page.IsExclusivelyOwnedByCurrentThread());

  page.PageInit(2, PageType::kRowPage);

  EXPECT_FALSE(page.IsExclusivelyOwnedByCurrentThread());
  EXPECT_EQ(page.PageID(), 2);
  EXPECT_EQ(page.Type(), PageType::kRowPage);
  // A second generation must not inherit it either.
  page.SetExclusiveOwner(std::this_thread::get_id());
  page.PageInit(3, PageType::kRowPage);
  EXPECT_FALSE(page.IsExclusivelyOwnedByCurrentThread());
  EXPECT_EQ(page.PageID(), 3);
}

TEST(PageInitTest, PreservesAccountingFieldsForPageManagerLedger) {
  Page page(1, PageType::kRowPage);
  page.accounted_bytes_ = 4096;
  page.accounted_emergency_bytes_ = 512;
  page.accounted_untracked_bytes_ = 128;

  page.PageInit(2, PageType::kRowPage);

  EXPECT_EQ(page.accounted_bytes_, 4096U);
  EXPECT_EQ(page.accounted_emergency_bytes_, 512U);
  EXPECT_EQ(page.accounted_untracked_bytes_, 128U);
}

TEST_F(PageManagerTest,
       ReplaceTableChainWithColumnarStubsDoesNotLeakResidentBytes) {
  pm_->SetBufferPoolLimitBytesForTest(256ULL * 1024ULL);
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid = page->PageID();
  const std::string payload(16384, 'x');
  ASSERT_TRUE(page->Insert(setup, payload).HasValue());
  page.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());
  const size_t before_bytes = pm_->ResidentBytes();
  ASSERT_GT(before_bytes, sizeof(Page));

  const lsn_t compact_lsn = logger_->BufferedLSN();
  ASSERT_TRUE(
      ReplaceTableChainWithColumnarStubs(*pm_, pid, {pid}, {1}, compact_lsn)
          .HasValue());
  const size_t after_first = pm_->ResidentBytes();
  ASSERT_TRUE(
      ReplaceTableChainWithColumnarStubs(*pm_, pid, {pid}, {1}, compact_lsn + 1)
          .HasValue());
  const size_t after_second = pm_->ResidentBytes();

  EXPECT_LT(after_first, before_bytes);
  EXPECT_LE(after_first, sizeof(Page) + 256U);
  EXPECT_EQ(after_second, after_first);
}

TEST_F(PageManagerTest,
       ReplaceTableChainWithColumnarStubsAdvancesRowChainEpoch) {
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, p1,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  ASSIGN_OR_ASSERT_FAIL(PageRef, p2,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid1 = p1->PageID();
  const page_id_t pid2 = p2->PageID();
  ASSERT_SUCCESS(p1->SetNextPage(setup, pid2));
  ASSERT_SUCCESS(p2->SetPrevPage(setup, pid1));
  ASSERT_TRUE(p1->Insert(setup, "row1").HasValue());
  ASSERT_TRUE(p2->Insert(setup, "row2").HasValue());
  p2.PageUnlock();
  p1.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());
  const uint64_t epoch_before_compact = pm_->RowChainEpoch();

  const lsn_t compact_lsn = logger_->BufferedLSN();
  ASSERT_TRUE(ReplaceTableChainWithColumnarStubs(*pm_, pid1, {pid1, pid2}, {2},
                                                 compact_lsn)
                  .HasValue());
  const uint64_t epoch_after_compact = pm_->RowChainEpoch();
  const std::vector<page_id_t> reserved = pm_->ReserveFreshPageIds(1);
  const uint64_t epoch_after_reserve = pm_->RowChainEpoch();

  EXPECT_GT(epoch_after_compact, epoch_before_compact);
  EXPECT_EQ(reserved.size(), 1U);
  EXPECT_GT(epoch_after_reserve, epoch_after_compact);
}

TEST_F(PageManagerTest, AbortRowPageLinkUndoAdvancesLiveSeq) {
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, p1,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  ASSIGN_OR_ASSERT_FAIL(PageRef, p2,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid1 = p1->PageID();
  const page_id_t pid2 = p2->PageID();
  p2.PageUnlock();
  p1.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());

  auto txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, w1, pm_->GetPage(pid1));
  ASSIGN_OR_ASSERT_FAIL(PageRef, w2, pm_->GetPage(pid2));
  ASSERT_SUCCESS(w1->SetNextPage(txn, pid2));
  ASSERT_SUCCESS(w2->SetPrevPage(txn, pid1));
  const uint64_t p1_seq_before_abort = w1->body.row_page.live_seq_;
  const uint64_t p2_seq_before_abort = w2->body.row_page.live_seq_;
  w2.PageUnlock();
  w1.PageUnlock();

  ASSERT_SUCCESS(txn.Abort());

  ASSIGN_OR_ASSERT_FAIL(PageRef, r1, pm_->GetPage(pid1, /*shared=*/true));
  ASSIGN_OR_ASSERT_FAIL(PageRef, r2, pm_->GetPage(pid2, /*shared=*/true));
  EXPECT_EQ(r1->body.row_page.next_page_id_, 0U);
  EXPECT_EQ(r2->body.row_page.prev_page_id_, 0U);
  EXPECT_GT(r1->body.row_page.live_seq_, p1_seq_before_abort);
  EXPECT_GT(r2->body.row_page.live_seq_, p2_seq_before_abort);
  r2.PageUnlock();
  r1.PageUnlock();
}

// T10856: a positive WAL LSN with no connected durability waiter must not be
// silently reported durable. Otherwise EvictBatch / WriteFuzzyCheckpoint
// persist committed page images before the WAL reaches the durable frontier,
// breaking WAL-before-data (docs/recovery_invariants.md). A logger-less
// embedded PageManager only ever passes LSN 0, which stays a no-op.
TEST(PageManagerDurableWaiterTest,
     CheckpointWithoutWaiterFailsForPositiveWalLsn) {
  const std::string prefix = "pm_durable_waiter-" + RandomString();
  {
    // Deliberately no SetDurableWaiter: this is the embedded-with-logger
    // misconfiguration the barrier must catch.
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    ASSERT_TRUE(pm != nullptr);

    // A committed alloc with a positive LSN stands in for committed WAL
    // records that back a disk-dirty page image.
    ASSERT_SUCCESS(pm->ReplayCommittedRecord(
        12345,
        LogRecord::AllocatePageLogRecord(0, 100, 1, PageType::kRowPage)));

    // The snapshot must refuse to be written: durability cannot be proven.
    EXPECT_EQ(pm->WriteFuzzyCheckpoint(0), Status::kRuntimeError);
  }
  std::ignore = std::remove((prefix + ".db").c_str());
}

TEST(PageManagerReplayLinkTest,
     ReplayCommittedSetRowPageLinksPersistsAcrossFuzzyCheckpoint) {
  const std::string prefix = "pm_replay_links-" + RandomString();
  {
    auto pm = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    ASSERT_TRUE(pm != nullptr);
    pm->SetDurableWaiter([](lsn_t) { return Status::kSuccess; });

    ASSERT_SUCCESS(pm->ReplayCommittedRecord(
        100, LogRecord::SetRowPageNextLogRecord(0, 1, 5, 6, 0)));
    ASSERT_SUCCESS(pm->ReplayCommittedRecord(
        101, LogRecord::SetRowPagePrevLogRecord(0, 1, 6, 5, 0)));
    ASSERT_SUCCESS(pm->WriteFuzzyCheckpoint(101));
    pm.reset();

    auto reloaded = PageManager::Create(prefix + ".db", 64, false).MoveValue();
    ASSERT_TRUE(reloaded != nullptr);
    lsn_t loaded_lsn = 0;
    ASSERT_SUCCESS(reloaded->LoadFuzzyCheckpoint(&loaded_lsn));
    ASSIGN_OR_ASSERT_FAIL(PageRef, p5, reloaded->GetPage(5));
    ASSIGN_OR_ASSERT_FAIL(PageRef, p6, reloaded->GetPage(6));

    EXPECT_EQ(p5->body.row_page.next_page_id_, 6U);
    EXPECT_EQ(p5->body.row_page.committed_next_page_id_, 6U);
    EXPECT_EQ(p6->body.row_page.prev_page_id_, 5U);
    EXPECT_EQ(p6->body.row_page.committed_prev_page_id_, 5U);
  }
  std::ignore = std::remove((prefix + ".db").c_str());
}

TEST(RowPageReservationTest, UpdateRowNoSpaceDoesNotMutateSlotTable) {
  RowPage rp;
  rp.Initialize();
  const slot_t initial_max = rp.RowMax();
  const bin_size_t initial_free = rp.FreeSize();

  const Status st =
      rp.UpdateRow(5, std::string(RowPage::kBlockBudgetBytes, 'x'));

  EXPECT_EQ(st, Status::kNoSpace);
  EXPECT_EQ(rp.RowMax(), initial_max);
  EXPECT_EQ(rp.FreeSize(), initial_free);
}

TEST(RowPageReservationTest, RepeatedUpdateAndDeletePreserveShrinkReservation) {
  RowPage rp;
  rp.Initialize();
  ASSIGN_OR_ASSERT_FAIL(slot_t, slot, rp.InsertRow(std::string(100, 'a')));

  ASSERT_SUCCESS(rp.UpdateRow(slot, std::string(50, 'b')));
  EXPECT_EQ(rp.HoleReservationForTest(slot), 50U);

  ASSERT_SUCCESS(rp.UpdateRow(slot, std::string(40, 'c')));
  EXPECT_EQ(rp.HoleReservationForTest(slot), 60U);

  ASSERT_SUCCESS(rp.UpdateRow(slot, std::string(70, 'd')));
  EXPECT_EQ(rp.HoleReservationForTest(slot), 30U);

  rp.DeleteRow(slot);
  EXPECT_EQ(rp.HoleReservationForTest(slot), 100U);

  rp.RestoreLiveSlot(slot, std::string(70, 'd'));
  EXPECT_EQ(rp.HoleReservationForTest(slot), 30U);

  rp.RestoreLiveSlot(slot, std::string(100, 'a'));
  EXPECT_EQ(rp.HoleReservationForTest(slot), 0U);

  ASSERT_SUCCESS(rp.UpdateRow(slot, std::string(40, 'e')));
  EXPECT_EQ(rp.HoleReservationForTest(slot), 60U);
  EXPECT_TRUE(rp.ApplyCommittedSlot(slot, std::string(40, 'e'), 10));
  EXPECT_EQ(rp.HoleReservationForTest(slot), 0U);
}

TEST_F(PageManagerTest, PageDumpAndPageTypeCodecRoundTrip) {
  Transaction txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                        pm_->AllocateNewPage(txn, PageType::kRowPage));
  ASSERT_TRUE(page->Insert(txn, "dump_row").HasValue());
  std::ostringstream page_oss;
  page->Dump(page_oss, 0);
  EXPECT_NE(page_oss.str().find("RowPageType"), std::string::npos);
  page.PageUnlock();
  ASSERT_SUCCESS(txn.PreCommit());

  std::ostringstream type_oss;
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  const auto invalid_page_type = static_cast<PageType>(99);
  type_oss << PageType::kUnknown << " " << PageType::kRowPage << " "
           << invalid_page_type;
  EXPECT_EQ(type_oss.str(), "UnknownPageType RowPageType (unknown)");

  std::stringstream wire;
  Encoder enc(wire);
  enc << PageType::kRowPage << PageType::kUnknown;
  Decoder dec(wire);
  PageType out1 = PageType::kUnknown;
  PageType out2 = PageType::kRowPage;
  dec >> out1 >> out2;
  EXPECT_FALSE(dec.Failed());
  EXPECT_EQ(out1, PageType::kRowPage);
  EXPECT_EQ(out2, PageType::kUnknown);

  std::stringstream bad_wire;
  Encoder bad_enc(bad_wire);
  bad_enc << uint64_t{999};
  Decoder bad_dec(bad_wire);
  PageType invalid_out = PageType::kRowPage;
  bad_dec >> invalid_out;
  EXPECT_TRUE(bad_dec.Failed());
}

TEST_F(PageManagerTest,
       LoadFuzzyCheckpointRejectsUnsortedFreeRangesAndDuplicateIds) {
  for (int mode = 0; mode < 3; ++mode) {
    std::string bytes("TLSMCKP1", 8);
    const auto append = [&]<typename T>(T value) {
      bytes.append(reinterpret_cast<const char*>(&value), sizeof(value));
    };
    append(PageManager::kFuzzyCheckpointVersion);
    append(uint64_t{0});   // replay_lsn
    append(uint64_t{0});   // persisted_max_txn
    append(uint32_t{0});   // has_blocks_file
    append(uint64_t{0});   // ckpt_blocks_gen
    append(uint32_t{0});   // has_lsm_file
    append(uint64_t{0});   // ckpt_lsm_gen
    append(uint64_t{20});  // max_pid
    if (mode == 0) {
      // Overlapping / unsorted free ranges must be rejected.
      append(uint32_t{2});
      append(uint64_t{4});
      append(uint64_t{6});
      append(uint64_t{5});
      append(uint64_t{7});
      append(uint32_t{0});  // chunk_count
      append(uint32_t{0});  // num_trees
    } else if (mode == 1) {
      // Duplicate pid across resident chunks must be rejected.
      append(uint32_t{0});  // free_range_count
      append(uint32_t{2});  // chunk_count
      for (int c = 0; c < 2; ++c) {
        append(uint64_t{3});  // duplicate pid
        append(uint32_t{0});  // tag=0, nslots=0
        append(uint64_t{0});  // prev_pid
        append(uint64_t{0});  // next_pid
        append(uint64_t{0});  // link_lsn
      }
      append(uint32_t{0});  // num_trees
    } else {
      // Duplicate tree id must be rejected.
      append(uint32_t{0});  // free_range_count
      append(uint32_t{0});  // chunk_count
      append(uint32_t{2});  // num_trees
      for (int t = 0; t < 2; ++t) {
        append(uint64_t{7});  // duplicate tid
        append(uint8_t{0});   // kLsmTreeStorageInline
        append(uint32_t{0});  // nentries
      }
    }
    append(Crc32C(bytes.data(), bytes.size()));

    const std::string bad_path = prefix_ + ".db.dup." + std::to_string(mode);
    {
      std::ofstream output(bad_path, std::ios::binary | std::ios::trunc);
      output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
      ASSERT_TRUE(output.good());
    }
    auto corrupt_pm = PageManager::Create(bad_path, 64, false).MoveValue();
    bool loaded = true;
    const Status status = corrupt_pm->LoadFuzzyCheckpoint(nullptr, &loaded);
    EXPECT_EQ(status, Status::kCorrupt);
    EXPECT_EQ(status.GetMessage().find("unsupported checkpoint format version"),
              std::string::npos);
    EXPECT_FALSE(loaded);
    corrupt_pm.reset();
    std::ignore = std::remove(bad_path.c_str());
  }
}

TEST_F(PageManagerTest, DestroyEvictedPageRemovesPageAndMissingBlockFails) {
  std::vector<page_id_t> pids;
  for (int i = 0; i < 16; ++i) {
    Transaction setup = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, p,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    ASSERT_TRUE(p->Insert(setup, std::string(1200, 'x')).HasValue());
    pids.push_back(p->PageID());
    p.PageUnlock();
    ASSERT_SUCCESS(setup.PreCommit());
  }
  ASSERT_SUCCESS(pm_->EvictColdPagesForTest(0));
  ASSERT_GE(pm_->EvictedPageCount(), 2U);

  {
    Transaction destroy_txn = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, p0, pm_->GetPage(pids[0]));
    ASSERT_SUCCESS(pm_->DestroyPage(destroy_txn, p0.get()));
    ASSERT_SUCCESS(destroy_txn.PreCommit());
    EXPECT_EQ(pm_->GetPage(pids[0]).GetStatus(), Status::kNotExists);
  }

  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));
  tm_.reset();
  rm_.reset();
  logger_.reset();
  pm_.reset();

  std::error_code ec;
  std::filesystem::remove(prefix_ + ".db.blocks", ec);
  for (const auto& entry : std::filesystem::directory_iterator(".", ec)) {
    const std::string fname = entry.path().filename().string();
    if (fname.starts_with(prefix_ + ".db.blocks.")) {
      std::filesystem::remove(entry.path(), ec);
    }
  }
  auto reopened = PageManager::Create(prefix_ + ".db", 64, false).MoveValue();
  const Status load_st = reopened->LoadFuzzyCheckpoint(nullptr);
  if (load_st == Status::kSuccess) {
    bool saw_error = false;
    for (size_t i = 1; i < pids.size(); ++i) {
      auto res = reopened->GetPage(pids[i]);
      if (!res.HasValue()) {
        saw_error = true;
        EXPECT_EQ(res.GetStatus(), Status::kCorrupt);
      } else {
        res.Value().PageUnlock();
      }
    }
    EXPECT_TRUE(saw_error);
  } else {
    EXPECT_EQ(load_st, Status::kCorrupt);
  }
}

TEST_F(PageManagerTest, PageRefAndRowPageErrorAndFormatCoverage) {
  Transaction setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, p,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  EXPECT_TRUE(p->IsValid());
  EXPECT_TRUE(p->IsExclusivelyOwnedByCurrentThread());
  EXPECT_NE(p->Latch(), nullptr);
  p->SetEvicted(true);
  EXPECT_TRUE(p->IsEvicted());
  p->SetEvicted(false);
  p->SetPageLSN(42);
  EXPECT_EQ(p->PageLSN(), 42U);

  RowPosition def_pos;
  RowPosition rp_pos(1, 2);
  EXPECT_FALSE(def_pos.IsValid());
  EXPECT_NE(def_pos, rp_pos);
  std::ostringstream pos_oss;
  pos_oss << rp_pos;
  EXPECT_EQ(pos_oss.str(), "{1: 2}");

  RowPage& rp = p.GetRowPage();
  std::ostringstream oss;
  oss << p << *p;
  EXPECT_NE(oss.str().find("PageID"), std::string::npos);

  const std::string huge(70000, 'x');
  EXPECT_EQ(rp.InsertRow(huge).GetStatus(), Status::kNoSpace);
  ASSIGN_OR_ASSERT_FAIL(slot_t, s0, rp.InsertRow("alpha"));
  ASSIGN_OR_ASSERT_FAIL(slot_t, s1, rp.InsertRow("beta"));
  EXPECT_EQ(rp.InsertRowAt(s0, "dup").GetStatus(), Status::kConflicts);
  rp.DeleteRow(s0);
  ASSIGN_OR_ASSERT_FAIL(slot_t, s0_reused, rp.InsertRow("gamma"));
  EXPECT_EQ(s0_reused, s0);

  EXPECT_EQ(rp.Update(p->PageID(), setup, s1 + 10, "missing"),
            Status::kNotExists);
  EXPECT_EQ(rp.Update(p->PageID(), setup, s1, huge), Status::kNoSpace);

  EXPECT_EQ(rp.SetPrevPage(p->PageID(), setup, 11), Status::kSuccess);
  EXPECT_EQ(rp.SetNextPage(p->PageID(), setup, 22), Status::kSuccess);
  EXPECT_EQ(rp.Read(p->PageID(), setup, s1 + 10).GetStatus(),
            Status::kNotExists);
  EXPECT_EQ(rp.Delete(p->PageID(), setup, s1 + 10), Status::kNotExists);

  std::ostringstream rp_dump;
  rp.Dump(rp_dump, 0);
  EXPECT_NE(rp_dump.str().find("RowCount"), std::string::npos);

  p.PageUnlock();
  EXPECT_TRUE(p.IsNull());
  std::ostringstream null_ref;
  null_ref << p;
  EXPECT_EQ(null_ref.str(), "PageRef(NULL)");
  EXPECT_EQ(setup.Abort(), Status::kSuccess);
}

TEST_F(PageManagerTest, OverlappingSharedPageRefsOnSameThreadNonLifo) {
  Transaction setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, created,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid = created->PageID();
  created.PageUnlock();
  ASSERT_EQ(setup.PreCommit(), Status::kSuccess);

  ASSIGN_OR_ASSERT_FAIL(PageRef, r1, pm_->GetPage(pid, /*shared=*/true));
  ASSIGN_OR_ASSERT_FAIL(PageRef, r2, pm_->GetPage(pid, /*shared=*/true));
  EXPECT_EQ(r1->PageID(), pid);
  EXPECT_EQ(r2->PageID(), pid);

  r1.PageUnlock();
  EXPECT_EQ(r2->PageID(), pid);
  r2.PageUnlock();

  ASSIGN_OR_ASSERT_FAIL(PageRef, excl, pm_->GetPage(pid, /*shared=*/false));
  EXPECT_EQ(excl->PageID(), pid);
  excl.PageUnlock();
}

TEST_F(PageManagerTest, LsmInsertBatchRejectsOversizedPrefix) {
  Transaction txn = tm_->Begin();
  const std::vector<std::string> oversized{std::string(70000, 'a')};

  const Status status =
      pm_->LsmInsertBatch(txn, /*tree_id=*/42, "s", oversized);

  EXPECT_EQ(status.GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(txn.Abort(), Status::kSuccess);
}

TEST_F(PageManagerTest,
       LoadFuzzyCheckpointRejectsLegacyVersion4WithExplicitError) {
  const std::string legacy_path = prefix_ + ".v4.db";
  std::string bytes("TLSMCKP1", 8);
  const auto append_u32 = [&](uint32_t v) {
    bytes.append(reinterpret_cast<const char*>(&v), sizeof(v));
  };
  const auto append_u64 = [&](uint64_t v) {
    bytes.append(reinterpret_cast<const char*>(&v), sizeof(v));
  };
  append_u32(4U);
  append_u64(1U);
  append_u64(1U);
  append_u32(0U);
  append_u64(0U);
  append_u32(0U);
  append_u64(0U);
  append_u64(10U);
  append_u32(0U);
  bytes.append("\xFF\xFE\xFD\xFC", 4);
  const uint32_t crc = Crc32C(bytes.data(), bytes.size());
  append_u32(crc);
  {
    std::ofstream out(legacy_path, std::ios::binary | std::ios::trunc);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    ASSERT_TRUE(out.good());
  }
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<PageManager>, legacy_pm,
                        PageManager::Create(legacy_path, 64, true));
  lsn_t replay_start = 42;
  bool loaded = true;

  const Status status = legacy_pm->LoadFuzzyCheckpoint(&replay_start, &loaded);

  EXPECT_EQ(status, Status::kCorrupt);
  EXPECT_EQ(status.GetMessage(),
            "unsupported checkpoint format version 4 (expected 8)");
  EXPECT_FALSE(loaded);
  EXPECT_EQ(replay_start, 0U);
  legacy_pm.reset();
  std::ignore = std::remove(legacy_path.c_str());

  // Also reject v5 (immediately prior to U3 native temporal ValueType tags).
  const std::string v5_path = prefix_ + ".v5.db";
  const uint32_t v5 = 5U;
  std::memcpy(bytes.data() + 8, &v5, sizeof(v5));
  const uint32_t v5_crc = Crc32C(bytes.data(), bytes.size() - sizeof(uint32_t));
  std::memcpy(bytes.data() + bytes.size() - sizeof(uint32_t), &v5_crc,
              sizeof(v5_crc));
  {
    std::ofstream out(v5_path, std::ios::binary | std::ios::trunc);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    ASSERT_TRUE(out.good());
  }
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<PageManager>, v5_pm,
                        PageManager::Create(v5_path, 64, true));
  replay_start = 42;
  loaded = true;
  const Status v5_status = v5_pm->LoadFuzzyCheckpoint(&replay_start, &loaded);
  EXPECT_EQ(v5_status, Status::kCorrupt);
  EXPECT_EQ(v5_status.GetMessage(),
            "unsupported checkpoint format version 5 (expected 8)");
  EXPECT_FALSE(loaded);
  EXPECT_EQ(replay_start, 0U);
  v5_pm.reset();
  std::ignore = std::remove(v5_path.c_str());

  // Also reject v6 (immediately prior to persistent TableLayoutMeta).
  const std::string v6_path = prefix_ + ".v6.db";
  const uint32_t v6 = 6U;
  std::memcpy(bytes.data() + 8, &v6, sizeof(v6));
  const uint32_t v6_crc = Crc32C(bytes.data(), bytes.size() - sizeof(uint32_t));
  std::memcpy(bytes.data() + bytes.size() - sizeof(uint32_t), &v6_crc,
              sizeof(v6_crc));
  {
    std::ofstream out(v6_path, std::ios::binary | std::ios::trunc);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    ASSERT_TRUE(out.good());
  }
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<PageManager>, v6_pm,
                        PageManager::Create(v6_path, 64, true));
  replay_start = 42;
  loaded = true;
  const Status v6_status = v6_pm->LoadFuzzyCheckpoint(&replay_start, &loaded);
  EXPECT_EQ(v6_status, Status::kCorrupt);
  EXPECT_EQ(v6_status.GetMessage(),
            "unsupported checkpoint format version 6 (expected 8)");
  EXPECT_FALSE(loaded);
  EXPECT_EQ(replay_start, 0U);
  v6_pm.reset();
  std::ignore = std::remove(v6_path.c_str());

  // Also reject v7 (immediately prior to committed_deleted_mutations).
  const std::string v7_path = prefix_ + ".v7.db";
  const uint32_t v7 = 7U;
  std::memcpy(bytes.data() + 8, &v7, sizeof(v7));
  const uint32_t v7_crc = Crc32C(bytes.data(), bytes.size() - sizeof(uint32_t));
  std::memcpy(bytes.data() + bytes.size() - sizeof(uint32_t), &v7_crc,
              sizeof(v7_crc));
  {
    std::ofstream out(v7_path, std::ios::binary | std::ios::trunc);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    ASSERT_TRUE(out.good());
  }
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<PageManager>, v7_pm,
                        PageManager::Create(v7_path, 64, true));
  replay_start = 42;
  loaded = true;
  const Status v7_status = v7_pm->LoadFuzzyCheckpoint(&replay_start, &loaded);
  EXPECT_EQ(v7_status, Status::kCorrupt);
  EXPECT_EQ(v7_status.GetMessage(),
            "unsupported checkpoint format version 7 (expected 8)");
  EXPECT_FALSE(loaded);
  EXPECT_EQ(replay_start, 0U);
  v7_pm.reset();
  std::ignore = std::remove(v7_path.c_str());
}

TEST_F(PageManagerTest,
       TableLayoutMetaCheckpointRoundTripReplayIdempotencyAndValidation) {
  pm_->ApplyTableLayoutMeta(11, 1, 0, LogRecord::kLayoutMetaCreate, 0, 0,
                            /*is_replay=*/false);
  pm_->ApplyTableLayoutMeta(11, 4, 5, LogRecord::kLayoutMetaMutate, 100, 0,
                            /*is_replay=*/false, /*deleted_mutation_delta=*/3);
  pm_->ApplyTableLayoutMeta(22, 9, 3, LogRecord::kLayoutMetaCreate, 200, 0,
                            /*is_replay=*/false, /*deleted_mutation_delta=*/2);
  pm_->AdvanceTableLayoutEpoch(22, 10);

  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(50));
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr));

  const auto m11 = pm_->GetTableLayoutMeta(11);
  ASSERT_TRUE(m11.has_value());
  EXPECT_EQ(m11->layout_epoch, 4U);
  EXPECT_EQ(m11->committed_mutations, 5U);
  EXPECT_EQ(m11->committed_deleted_mutations, 3U);
  EXPECT_EQ(m11->last_lsn, 100U);
  const auto m22 = pm_->GetTableLayoutMeta(22);
  ASSERT_TRUE(m22.has_value());
  EXPECT_EQ(m22->layout_epoch, 10U);
  EXPECT_EQ(m22->committed_mutations, 3U);
  EXPECT_EQ(m22->committed_deleted_mutations, 2U);

  ASSERT_SUCCESS(pm_->ReplayCommittedRecord(
      100, LogRecord::TableLayoutMetaLogRecord(
               0, 1, 11, 4, 5, LogRecord::kLayoutMetaMutate, 3)));
  EXPECT_EQ(pm_->GetTableLayoutMeta(11)->committed_mutations, 5U);
  EXPECT_EQ(pm_->GetTableLayoutMeta(11)->committed_deleted_mutations, 3U);
  EXPECT_EQ(pm_->GetTableLayoutMeta(11)->layout_epoch, 4U);

  ASSERT_SUCCESS(pm_->ReplayCommittedRecord(
      300, LogRecord::TableLayoutMetaLogRecord(
               0, 2, 11, 4, 2, LogRecord::kLayoutMetaMutate, 1)));
  EXPECT_EQ(pm_->GetTableLayoutMeta(11)->layout_epoch, 5U);
  EXPECT_EQ(pm_->GetTableLayoutMeta(11)->committed_mutations, 7U);
  EXPECT_EQ(pm_->GetTableLayoutMeta(11)->committed_deleted_mutations, 4U);

  for (int mode = 0; mode < 5; ++mode) {
    std::string bytes("TLSMCKP1", 8);
    const auto append = [&]<typename T>(T v) {
      bytes.append(reinterpret_cast<const char*>(&v), sizeof(v));
    };
    append(PageManager::kFuzzyCheckpointVersion);
    append(uint64_t{0});
    append(uint64_t{0});
    append(uint32_t{0});
    append(uint64_t{0});
    append(uint32_t{0});
    append(uint64_t{0});
    append(uint64_t{20});
    append(uint32_t{0});
    append(uint32_t{0});
    append(uint32_t{0});
    append(uint32_t{0});
    if (mode == 0) {
      append(uint32_t{1});
      append(uint64_t{0});
      append(uint64_t{1});
      append(uint64_t{0});
      append(uint64_t{0});
      append(uint64_t{0});
    } else if (mode == 1) {
      append(uint32_t{1});
      append(uint64_t{11});
      append(uint64_t{0});
      append(uint64_t{0});
      append(uint64_t{0});
      append(uint64_t{0});
    } else if (mode == 2) {
      append(uint32_t{2});
      for (const uint64_t pid : {uint64_t{12}, uint64_t{11}}) {
        append(pid);
        append(uint64_t{1});
        append(uint64_t{0});
        append(uint64_t{0});
        append(uint64_t{0});
      }
    } else if (mode == 3) {
      append(uint32_t{1});
      append(uint64_t{11});
      append(uint64_t{1});
      append(uint64_t{5});
      append(uint64_t{6});  // deleted > committed
      append(uint64_t{0});
    } else {
      append(uint32_t{0xFFFFFFFFU});
    }
    append(Crc32C(bytes.data(), bytes.size()));
    const std::string bad_path =
        prefix_ + ".bad_meta." + std::to_string(mode) + ".db";
    {
      std::ofstream out(bad_path, std::ios::binary | std::ios::trunc);
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
      ASSERT_TRUE(out.good());
    }
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<PageManager>, bad_pm,
                          PageManager::Create(bad_path, 64, false));
    bool loaded_bad = true;
    EXPECT_EQ(bad_pm->LoadFuzzyCheckpoint(nullptr, &loaded_bad),
              Status::kCorrupt)
        << mode;
    EXPECT_FALSE(loaded_bad) << mode;
    bad_pm.reset();
    std::ignore = std::remove(bad_path.c_str());
  }
}

TEST_F(PageManagerTest,
       InlineCheckpointSurvivesConcurrentEvictionWithoutZeroSlotLoss) {
  constexpr int kRounds = 6;
  constexpr int kPagesPerRound = 32;

  for (int round = 0; round < kRounds; ++round) {
    const std::string round_prefix =
        prefix_ + "_inline_evict_" + std::to_string(round);
    auto pm = PageManager::Create(round_prefix + ".db", 64, false).MoveValue();
    auto logger = Logger::Create(round_prefix + ".log").MoveValue();
    pm->SetDurableWaiter(
        [l = logger.get()](lsn_t lsn) { return l->WaitForDurable(lsn); });
    auto rm = std::make_unique<RecoveryManager>(
        round_prefix + ".log", pm->GetPool(), logger->SegmentSize());
    rm->SetLogger(logger.get());
    auto tm =
        std::make_unique<TransactionManager>(pm.get(), logger.get(), rm.get());

    std::vector<std::pair<page_id_t, slot_t>> committed_slots;
    committed_slots.reserve(kPagesPerRound);
    for (int i = 0; i < kPagesPerRound; ++i) {
      Transaction txn = tm->Begin();
      ASSIGN_OR_ASSERT_FAIL(PageRef, p,
                            pm->AllocateNewPage(txn, PageType::kRowPage));
      const std::string payload =
          "r" + std::to_string(round) + "_p" + std::to_string(i);
      ASSIGN_OR_ASSERT_FAIL(slot_t, slot, p->Insert(txn, payload));
      committed_slots.emplace_back(p->PageID(), slot);
      p.PageUnlock();
      ASSERT_SUCCESS(txn.PreCommit());
    }
    ASSERT_SUCCESS(logger->WaitForDurable(logger->BufferedLSN()));

    std::atomic<bool> stop_evict{false};
    std::thread evictor([&]() {
      while (!stop_evict.load(std::memory_order_acquire)) {
        std::ignore = pm->EvictColdPagesForTest(0);
        std::this_thread::yield();
      }
    });
    const Status ckpt_st = pm->WriteFuzzyCheckpoint(logger->BufferedLSN());
    stop_evict.store(true, std::memory_order_release);
    evictor.join();
    ASSERT_SUCCESS(ckpt_st);

    tm.reset();
    rm.reset();
    logger.reset();
    pm.reset();

    auto reopened =
        PageManager::Create(round_prefix + ".db", 64, false).MoveValue();
    ASSERT_SUCCESS(reopened->LoadFuzzyCheckpoint(nullptr));
    auto check_logger = Logger::Create(round_prefix + ".log").MoveValue();
    auto check_rm = std::make_unique<RecoveryManager>(
        round_prefix + ".log", reopened->GetPool(),
        check_logger->SegmentSize());
    check_rm->SetLogger(check_logger.get());
    auto check_tm = std::make_unique<TransactionManager>(
        reopened.get(), check_logger.get(), check_rm.get());
    Transaction reader = check_tm->Begin();
    for (int i = 0; i < kPagesPerRound; ++i) {
      const auto [pid, slot] = committed_slots[i];
      ASSIGN_OR_ASSERT_FAIL(PageRef, p,
                            reopened->GetPage(pid, /*shared=*/true));
      const std::string expected =
          "r" + std::to_string(round) + "_p" + std::to_string(i);
      ASSIGN_OR_ASSERT_FAIL(std::string_view, got, p->Read(reader, slot));
      EXPECT_EQ(got, expected) << "round=" << round << " pid=" << pid;
      p.PageUnlock();
    }
    EXPECT_SUCCESS(reader.Abort());

    check_tm.reset();
    check_rm.reset();
    check_logger.reset();
    reopened.reset();
    std::ignore = std::remove((round_prefix + ".db").c_str());
    std::ignore = std::remove((round_prefix + ".db.ckpt").c_str());
    std::ignore = std::remove((round_prefix + ".db.ckpt.tmp").c_str());
    std::ignore = std::remove((round_prefix + ".db.blocks").c_str());
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(".", ec)) {
      const std::string fname = entry.path().filename().string();
      if (fname.starts_with(round_prefix + ".db.blocks.") ||
          fname.starts_with(round_prefix + ".db.lsm.")) {
        std::filesystem::remove(entry.path(), ec);
      }
    }
    RemoveLogAndSegments(round_prefix + ".log");
  }
}

TEST_F(PageManagerTest, LsmChurnWriteAmplificationBounded) {
  constexpr page_id_t tree = 9139023;
  constexpr int kBaseKeys = 1500;
  constexpr int kChurnRounds = 40;
  constexpr int kChurnOpsPerRound = 50;
  constexpr int kHotKeyUpdates = 150;
  std::map<std::string, std::string> expected;
  const std::string value_pad(100, 'v');
  const std::string hot_pad(70U << 10, 'h');

  auto make_base_key = [](int i) {
    std::string num = std::to_string(i);
    if (num.size() < 6) {
      num.insert(0, 6 - num.size(), '0');
    }
    return "base-" + num;
  };

  {
    Transaction txn = tm_->Begin();
    for (int i = 0; i < kBaseKeys; ++i) {
      const std::string key = make_base_key(i);
      const std::string val = "init-" + std::to_string(i) + "-" + value_pad;
      ASSERT_SUCCESS(pm_->LsmInsert(txn, tree, key, val));
      expected[key] = val;
    }
    ASSERT_SUCCESS(txn.PreCommit());
  }
  for (int round = 0; round < kChurnRounds; ++round) {
    Transaction txn = tm_->Begin();
    for (int j = 0; j < kChurnOpsPerRound; ++j) {
      const int idx = ((round * kChurnOpsPerRound) + j) % kBaseKeys;
      const std::string key = make_base_key(idx);
      if (round == 10 && j < 25) {
        ASSERT_SUCCESS(pm_->LsmDelete(txn, tree, key));
        expected.erase(key);
      } else if (expected.contains(key)) {
        const std::string val = "upd-" + std::to_string(round) + "-" +
                                std::to_string(j) + "-" + value_pad;
        ASSERT_SUCCESS(pm_->LsmUpdate(txn, tree, key, val));
        expected[key] = val;
      } else {
        const std::string val = "reins-" + std::to_string(round) + "-" +
                                std::to_string(j) + "-" + value_pad;
        ASSERT_SUCCESS(pm_->LsmInsert(txn, tree, key, val));
        expected[key] = val;
      }
    }
    ASSERT_SUCCESS(txn.PreCommit());
  }
  {
    Transaction txn = tm_->Begin();
    const std::string val = "hot-0-" + hot_pad;
    ASSERT_SUCCESS(pm_->LsmInsert(txn, tree, "hot-key", val));
    expected["hot-key"] = val;
    ASSERT_SUCCESS(txn.PreCommit());
  }
  for (int u = 1; u <= kHotKeyUpdates; ++u) {
    Transaction txn = tm_->Begin();
    const std::string val = "hot-" + std::to_string(u) + "-" + hot_pad;
    ASSERT_SUCCESS(pm_->LsmUpdate(txn, tree, "hot-key", val));
    expected["hot-key"] = val;
    ASSERT_SUCCESS(txn.PreCommit());
  }

  uint64_t total_lsm_bytes = 0;
  std::error_code ec;
  for (const auto& entry : std::filesystem::directory_iterator(".", ec)) {
    const std::string fname = entry.path().filename().string();
    if (fname.starts_with(prefix_ + ".db.lsm.")) {
      total_lsm_bytes += entry.file_size(ec);
    }
  }
  EXPECT_LT(total_lsm_bytes, size_t{6} << 20);
  auto check_all = [&]() {
    const auto live = DrainLsmCursor(*pm_, tree, "", "", /*ascending=*/true);
    ASSERT_EQ(live.size(), expected.size());
    size_t idx = 0;
    for (const auto& [k, v] : expected) {
      EXPECT_EQ(live[idx].first, k) << idx;
      EXPECT_EQ(live[idx].second, v) << k;
      ++idx;
    }
  };
  check_all();
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr));
  check_all();
}

TEST_F(PageManagerTest, LoadFuzzyCheckpointReportsMissingCompanionFilePath) {
  for (const bool missing_blocks : {true, false}) {
    std::string bytes("TLSMCKP1", 8);
    const auto append = [&]<typename T>(T value) {
      bytes.append(reinterpret_cast<const char*>(&value), sizeof(value));
    };
    append(PageManager::kFuzzyCheckpointVersion);
    append(uint64_t{0});                             // replay_lsn
    append(uint64_t{0});                             // persisted_max_txn
    append(uint32_t{missing_blocks ? 1U : 0U});      // has_blocks_file
    append(uint64_t{missing_blocks ? 7ULL : 0ULL});  // ckpt_blocks_gen
    append(uint32_t{missing_blocks ? 0U : 1U});      // has_lsm_file
    append(uint64_t{missing_blocks ? 0ULL : 9ULL});  // ckpt_lsm_gen
    append(uint64_t{20});                            // max_pid
    append(uint32_t{0});                             // free_range_count
    append(uint32_t{0});                             // chunk_count
    append(uint32_t{0});                             // num_trees
    append(uint32_t{0});                             // ool_dir size
    append(uint32_t{0});                             // layout_meta_count
    append(Crc32C(bytes.data(), bytes.size()));

    const std::string bad_path =
        prefix_ + ".db.missing." + (missing_blocks ? "blocks" : "lsm");
    {
      std::ofstream output(bad_path, std::ios::binary | std::ios::trunc);
      output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
      ASSERT_TRUE(output.good());
    }

    auto corrupt_pm = PageManager::Create(bad_path, 64, false).MoveValue();
    bool loaded = true;
    const Status status = corrupt_pm->LoadFuzzyCheckpoint(nullptr, &loaded);

    EXPECT_EQ(status, Status::kCorrupt);
    EXPECT_FALSE(loaded);
    const std::string expected_companion =
        bad_path + (missing_blocks ? ".blocks.7" : ".lsm.9");
    EXPECT_NE(status.GetMessage().find("missing checkpoint companion file"),
              std::string::npos)
        << status.GetMessage();
    EXPECT_NE(status.GetMessage().find(expected_companion), std::string::npos)
        << status.GetMessage();

    corrupt_pm.reset();
    std::ignore = std::remove(bad_path.c_str());
  }
}

TEST_F(PageManagerTest, OutOfLineStoreSweepsOrphanBlobSegmentsOnOpen) {
  OutOfLineStore& store = pm_->GetOutOfLineStore();
  const std::string payload(128, 'b');
  uint32_t chunk_count = 0;
  uint32_t whole_crc = 0;
  ASSIGN_OR_ASSERT_FAIL(
      OutOfLineValueId, val_id,
      store.StagePendingValue(1, payload, 128, &chunk_count, &whole_crc));
  (void)val_id;
  store.CommitTxn(1);
  ASSERT_SUCCESS(store.PackCommittedToSegments());

  const auto active_ids = store.ActiveSegmentIds();
  ASSERT_EQ(active_ids.size(), 1U);
  const std::string live_path = store.SegmentPath(active_ids[0]);
  const std::string orphan_path = store.SegmentPath(9999);
  {
    std::ofstream orphan(orphan_path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(orphan.good());
    orphan << "orphan-blob-data";
  }
  ASSERT_TRUE(std::filesystem::exists(orphan_path));

  std::string encoded;
  ASSERT_SUCCESS(store.SerializeDirectory(&encoded));
  ASSERT_SUCCESS(store.LoadDirectory(encoded));

  EXPECT_TRUE(std::filesystem::exists(live_path));
  EXPECT_FALSE(std::filesystem::exists(orphan_path));

  // No-checkpoint open (missing/empty .db) also sweeps orphan blob files.
  const std::string fresh_db = prefix_ + ".fresh.db";
  auto fresh_pm = PageManager::Create(fresh_db, 64, false).MoveValue();
  const std::string fresh_orphan =
      fresh_pm->GetOutOfLineStore().SegmentPath(7777);
  {
    std::ofstream orphan(fresh_orphan, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(orphan.good());
    orphan << "pre-checkpoint-orphan";
  }
  ASSERT_TRUE(std::filesystem::exists(fresh_orphan));

  bool loaded = true;
  ASSERT_SUCCESS(fresh_pm->LoadFuzzyCheckpoint(nullptr, &loaded));

  EXPECT_FALSE(loaded);
  EXPECT_FALSE(std::filesystem::exists(fresh_orphan));
  fresh_pm.reset();
  std::ignore = std::remove(fresh_db.c_str());
}

TEST_F(PageManagerTest, CacheHitsMissesAndEvictedFaultInsAreDistinct) {
  pm_->SetBufferPoolLimitBytesForTest(256ULL * 1024ULL);
  const std::string payload(8000, 'C');
  page_id_t target_pid = 0;
  for (int i = 0; i < 40; ++i) {
    Transaction txn = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                          pm_->AllocateNewPage(txn, PageType::kRowPage));
    if (i == 0) {
      target_pid = page->PageID();
    }
    ASSERT_TRUE(page->Insert(txn, payload).HasValue());
    page.PageUnlock();
    ASSERT_SUCCESS(txn.PreCommit());
  }
  const lsn_t ckpt_lsn = logger_->BufferedLSN();
  ASSERT_SUCCESS(logger_->WaitForDurable(ckpt_lsn));
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(ckpt_lsn));
  pm_->DropAllPages();
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr, nullptr));
  ASSERT_GT(pm_->EvictedPageCount(), 0U);

  const uint64_t hits_before = pm_->CacheHits();
  const uint64_t misses_before = pm_->CacheMisses();
  const uint64_t faultins_before = pm_->EvictedFaultIns();

  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, faulted,
                          pm_->GetPage(target_pid, /*shared=*/true));
    EXPECT_EQ(pm_->CacheHits(), hits_before);
    EXPECT_EQ(pm_->CacheMisses(), misses_before + 1);
    EXPECT_EQ(pm_->EvictedFaultIns(), faultins_before + 1);
  }
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, resident,
                          pm_->GetPage(target_pid, /*shared=*/true));
    EXPECT_EQ(pm_->CacheHits(), hits_before + 1);
    EXPECT_EQ(pm_->CacheMisses(), misses_before + 1);
    EXPECT_EQ(pm_->EvictedFaultIns(), faultins_before + 1);
  }

  // Non-existent LSM tree lookups and scans must count as misses, not hits.
  EXPECT_EQ(pm_->LsmRead(999999, "missing", nullptr).GetStatus(),
            Status::kNotExists);
  auto cursor = pm_->OpenLsmScanCursor(999999, "", "", nullptr);
  ASSERT_NE(cursor, nullptr);
  EXPECT_EQ(pm_->CacheHits(), hits_before + 1);
  EXPECT_EQ(pm_->CacheMisses(), misses_before + 3);
}

TEST_F(PageManagerTest, LsmCompactionUnderConcurrentDestroyStaysClean) {
  pm_->SetBufferPoolLimitBytesForTest(256ULL * 1024ULL);
  constexpr page_id_t kTreeId = 77001;
  const std::string value(256, 'v');

  for (int round = 0; round < 4; ++round) {
    for (int batch = 0; batch < 4; ++batch) {
      Transaction txn = tm_->Begin();
      for (int i = 0; i < 64; ++i) {
        ASSERT_SUCCESS(pm_->LsmInsert(txn, kTreeId,
                                      "r" + std::to_string(round) + "_b" +
                                          std::to_string(batch) + "_k" +
                                          std::to_string(i),
                                      value));
      }
      ASSERT_SUCCESS(txn.PreCommit());
    }
    Transaction destroy_txn = tm_->Begin();
    ASSERT_SUCCESS(pm_->LsmDestroy(destroy_txn, kTreeId));
    ASSERT_SUCCESS(destroy_txn.PreCommit());
  }

  auto scan = DrainLsmCursor(*pm_, kTreeId, "", "", true, nullptr);
  EXPECT_TRUE(scan.empty());
}

TEST_F(PageManagerTest, CompactingCheckpointBoundsDiskFixupVector) {
  constexpr size_t kNumPages = 600;
  constexpr size_t kRowsPerPage = 3;
  std::vector<page_id_t> pids;
  pids.reserve(kNumPages);
  // 3 * 4 KiB = 12 KiB per page * 600 pages ~= 7.2 MiB per checkpoint;
  // 10 overwrite rounds push the blocks file past the 64 MiB compaction
  // threshold with >80% dead space so `compacted_blocks` fires with >256
  // disk-backed pages.
  const std::string payload(4096, 'x');

  {
    Transaction txn = tm_->Begin();
    for (size_t i = 0; i < kNumPages; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, pref,
                            pm_->AllocateNewPage(txn, PageType::kRowPage));
      pids.push_back(pref->PageID());
      for (size_t r = 0; r < kRowsPerPage; ++r) {
        ASSIGN_OR_ASSERT_FAIL(slot_t, slot, pref->Insert(txn, payload));
        (void)slot;
      }
    }
    ASSERT_SUCCESS(txn.PreCommit());
  }

  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(0));
  const std::string updated(4096, 'y');
  for (int round = 0; round < 11; ++round) {
    Transaction txn = tm_->Begin();
    for (size_t i = 0; i < kNumPages; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, pref, pm_->GetPage(pids[i]));
      ASSERT_SUCCESS(pref->Update(txn, 0, updated));
    }
    ASSERT_SUCCESS(txn.PreCommit());
    ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(0));
    if (pm_->LastCheckpointDiskFixupPeakEntries() > 0) {
      break;
    }
  }

  EXPECT_EQ(pm_->LastCheckpointDiskFixupPeakEntries(), 256U);

  Transaction read_txn = tm_->Begin();
  for (page_id_t pid : pids) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, pref, pm_->GetPage(pid));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, got, pref->Read(read_txn, 0));
    EXPECT_EQ(got, updated);
  }
  ASSERT_SUCCESS(read_txn.PreCommit());
}

TEST_F(PageManagerTest, OutOfLineLoadDirectoryRejectsBadSegmentIdsAndShape) {
  const std::string base = "ool_dir_validate_" + RandomString();
  OutOfLineStore store(base);
  const std::string payload(128, 'a');
  uint32_t chunk_count = 0;
  uint32_t whole_crc = 0;
  ASSIGN_OR_ASSERT_FAIL(
      OutOfLineValueId, id,
      store.StagePendingValue(1, payload, 64, &chunk_count, &whole_crc));
  (void)id;
  store.CommitTxn(1);
  ASSERT_SUCCESS(store.PackCommittedToSegments());

  std::string valid_dir;
  ASSERT_SUCCESS(store.SerializeDirectory(&valid_dir));
  // Header layout: magic(4) + version(4) + next_seg(8) + active_seg(8) +
  // seg_count(4) = 28 bytes.
  ASSERT_GE(valid_dir.size(), 28U + 25U);

  auto load_patched = [&](const std::string& raw) {
    OutOfLineStore probe(base);
    return probe.LoadDirectory(raw);
  };

  // #39272: next_segment_id <= max_segment_id (1 <= 1).
  {
    std::string raw = valid_dir;
    const uint64_t bad_next = 1;
    std::memcpy(raw.data() + 8, &bad_next, sizeof(bad_next));
    EXPECT_EQ(load_patched(raw).GetCode(), StatusCode::kCorrupt);
  }

  // #39272: dangling active_segment_id not in loaded segments.
  {
    std::string raw = valid_dir;
    const uint64_t bad_active = 99;
    std::memcpy(raw.data() + 16, &bad_active, sizeof(bad_active));
    EXPECT_EQ(load_patched(raw).GetCode(), StatusCode::kCorrupt);
  }

  // #39272: segment_id == 0.
  {
    std::string raw = valid_dir;
    const uint64_t zero_seg = 0;
    std::memcpy(raw.data() + 28, &zero_seg, sizeof(zero_seg));
    EXPECT_EQ(load_patched(raw).GetCode(), StatusCode::kCorrupt);
  }

  // #39274: huge seg_count (0xFFFFFFFF) rejected before reserve without OOM.
  {
    std::string raw = valid_dir;
    const uint32_t huge_segs = 0xFFFFFFFFU;
    std::memcpy(raw.data() + 24, &huge_segs, sizeof(huge_segs));
    EXPECT_EQ(load_patched(raw).GetCode(), StatusCode::kCorrupt);
  }

  // #39274: stored_frame_bytes > committed_end.
  {
    std::string raw = valid_dir;
    const uint64_t huge_stored = uint64_t{1} << 40;
    std::memcpy(raw.data() + 28 + 16, &huge_stored, sizeof(huge_stored));
    EXPECT_EQ(load_patched(raw).GetCode(), StatusCode::kCorrupt);
  }

  // #39274: total_length mismatch with chunk_count / payload sum.
  {
    std::string raw = valid_dir;
    // val_count(4) at offset 28+25=53; first value id(16) at 57; total_len(8)
    // at 73.
    const uint64_t bad_total = 127;
    std::memcpy(raw.data() + 73, &bad_total, sizeof(bad_total));
    EXPECT_EQ(load_patched(raw).GetCode(), StatusCode::kCorrupt);
  }

  // #39274: frame_length != kFrameOverheadBytes + payload_length.
  {
    std::string raw = valid_dir;
    // First ChunkLoc starts at 73 + 8 + 4 + 4 + 4 = 93;
    // frame_length is at 93 + 8 + 8 = 109.
    const uint32_t bad_frame_len = 10;
    std::memcpy(raw.data() + 109, &bad_frame_len, sizeof(bad_frame_len));
    EXPECT_EQ(load_patched(raw).GetCode(), StatusCode::kCorrupt);
  }

  // Valid directory still loads cleanly.
  EXPECT_EQ(load_patched(valid_dir), Status::kSuccess);

  std::error_code ec;
  std::filesystem::remove(store.SegmentPath(1), ec);
}

TEST_F(PageManagerTest, LsmStalePutCommittedAfterDestroyDoesNotResurrectTree) {
  constexpr page_id_t kTreeId = 77701;
  constexpr page_id_t kBatchTreeId = 77702;

  // T1 logs LsmInsert on kTreeId (rec_lsn < destroy_lsn) before T2 destroys it.
  Transaction t1 = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmInsert(t1, kTreeId, "k1", "v1"));

  Transaction t2 = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmDestroy(t2, kTreeId));
  ASSERT_SUCCESS(t2.PreCommit());

  // T1 commits after T2's destroy already committed.
  ASSERT_SUCCESS(t1.PreCommit());

  Transaction reader = tm_->Begin();
  const auto read_or = pm_->LsmRead(kTreeId, "k1", &reader);
  EXPECT_FALSE(read_or.HasValue());
  EXPECT_EQ(read_or.GetStatus(), Status::kNotExists);
  EXPECT_TRUE(DrainLsmCursor(*pm_, kTreeId, "", "", true, &reader).empty());
  ASSERT_SUCCESS(reader.PreCommit());

  // Same scenario for kLsmPutBatch.
  Transaction b1 = tm_->Begin();
  size_t inserted = 0;
  ASSERT_SUCCESS(
      pm_->LsmInsertBatch(b1, kBatchTreeId, "b", {"k1", "k2"}, &inserted));
  EXPECT_EQ(inserted, 2U);

  Transaction b2 = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmDestroy(b2, kBatchTreeId));
  ASSERT_SUCCESS(b2.PreCommit());

  ASSERT_SUCCESS(b1.PreCommit());

  Transaction breader = tm_->Begin();
  EXPECT_TRUE(
      DrainLsmCursor(*pm_, kBatchTreeId, "", "", true, &breader).empty());
  ASSERT_SUCCESS(breader.PreCommit());
}

TEST_F(PageManagerTest,
       ReplaceTableChainWithColumnarStubsRestoresCallerExclusiveOwner) {
  Transaction t = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, ref,
                        pm_->AllocateNewPage(t, PageType::kRowPage));
  const page_id_t pid = ref->PageID();
  ASSERT_TRUE(ref->IsExclusivelyOwnedByCurrentThread());

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<page_id_t>, new_pids,
      ReplaceTableChainWithColumnarStubs(*pm_, pid, {pid}, {10}, 1));

  ASSERT_EQ(new_pids.size(), 1U);
  EXPECT_EQ(new_pids[0], pid);
  EXPECT_TRUE(ref->IsExclusivelyOwnedByCurrentThread());
  ref.PageUnlock();
  ASSERT_SUCCESS(tm_->Abort(t));
}

TEST_F(PageManagerTest, LoadFuzzyCheckpointSucceedsAfterGetPageQuiescence) {
  std::vector<page_id_t> pids;
  {
    Transaction txn = tm_->Begin();
    for (int i = 0; i < 8; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, ref,
                            pm_->AllocateNewPage(txn, PageType::kRowPage));
      pids.push_back(ref->PageID());
      ASSERT_TRUE(
          ref->Insert(txn, "row_payload_" + std::to_string(i)).HasValue());
      ref.PageUnlock();
    }
    ASSERT_SUCCESS(txn.PreCommit());
  }
  for (const page_id_t pid : pids) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, ref, pm_->GetPage(pid, /*shared=*/true));
    EXPECT_EQ(ref->RowCount(), 1U);
  }
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(0));
  for (const page_id_t pid : pids) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, ref, pm_->GetPage(pid, /*shared=*/true));
    EXPECT_EQ(ref->RowCount(), 1U);
  }

  lsn_t replay_lsn = 0;
  bool loaded = false;
  const Status load_st = pm_->LoadFuzzyCheckpoint(&replay_lsn, &loaded);

  ASSERT_SUCCESS(load_st);
  EXPECT_TRUE(loaded);
  Transaction reader = tm_->Begin(/*read_only=*/true);
  for (size_t i = 0; i < pids.size(); ++i) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, ref, pm_->GetPage(pids[i], /*shared=*/true));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, got, ref->Read(reader, 0));
    EXPECT_EQ(got, "row_payload_" + std::to_string(i));
  }
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(PageManagerTest, AbortAllocatedPageAfterGetPageReleasesResidentMemory) {
  Transaction txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, ref,
                        pm_->AllocateNewPage(txn, PageType::kRowPage));
  const page_id_t pid = ref->PageID();
  ASSERT_TRUE(ref->Insert(txn, "aborted_row").HasValue());
  ref.PageUnlock();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, probe, pm_->GetPage(pid, /*shared=*/true));
    EXPECT_EQ(probe->RowCount(), 1U);
  }

  ASSERT_SUCCESS(tm_->Abort(txn));

  EXPECT_EQ(pm_->GetPage(pid, /*shared=*/true).GetStatus(), Status::kNotExists);
  EXPECT_EQ(pm_->ResidentBytes(), 0U);
}

TEST_F(PageManagerTest, ConcurrentWriteFuzzyCheckpointAndEvictBatch) {
  std::vector<page_id_t> pids;
  std::vector<slot_t> slots;
  {
    Transaction txn = tm_->Begin();
    for (int i = 0; i < 16; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, ref,
                            pm_->AllocateNewPage(txn, PageType::kRowPage));
      pids.push_back(ref->PageID());
      ASSIGN_OR_ASSERT_FAIL(slot_t, slot,
                            ref->Insert(txn, "init_" + std::to_string(i) + "_" +
                                                 std::string(200, 'a')));
      slots.push_back(slot);
      ref.PageUnlock();
    }
    ASSERT_SUCCESS(txn.PreCommit());
  }
  // Force an initial eviction so disk-backed block files are active.
  ASSERT_SUCCESS(pm_->EvictColdPagesForTest(0));
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(0));

  std::atomic<bool> stop{false};
  std::atomic<bool> failed{false};
  std::thread ckpt_thread([&] {
    for (int iter = 0; iter < 20 && !failed.load(std::memory_order_relaxed);
         ++iter) {
      if (pm_->WriteFuzzyCheckpoint(0) != Status::kSuccess) {
        failed.store(true, std::memory_order_relaxed);
        break;
      }
    }
    stop.store(true, std::memory_order_release);
  });

  std::vector<std::string> expected(pids.size());
  for (size_t i = 0; i < pids.size(); ++i) {
    expected[i] = "init_" + std::to_string(i) + "_" + std::string(200, 'a');
  }
  int round = 0;
  while (!stop.load(std::memory_order_acquire) &&
         !failed.load(std::memory_order_relaxed)) {
    const size_t idx = static_cast<size_t>(round) % pids.size();
    const std::string val = "v" + std::to_string(round) + "_" +
                            std::to_string(idx) + "_" + std::string(200, 'b');
    {
      Transaction txn = tm_->Begin();
      auto ref_or = pm_->GetPage(pids[idx]);
      if (!ref_or.HasValue() ||
          ref_or.Value()->Update(txn, slots[idx], val) != Status::kSuccess) {
        failed.store(true, std::memory_order_relaxed);
        break;
      }
      ref_or.Value().PageUnlock();
      if (txn.PreCommit() != Status::kSuccess) {
        failed.store(true, std::memory_order_relaxed);
        break;
      }
    }
    expected[idx] = val;
    if (pm_->EvictColdPagesForTest(0) != Status::kSuccess) {
      failed.store(true, std::memory_order_relaxed);
      break;
    }
    ++round;
  }
  ckpt_thread.join();

  ASSERT_FALSE(failed.load());
  Transaction reader = tm_->Begin(/*read_only=*/true);
  for (size_t i = 0; i < pids.size(); ++i) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, ref, pm_->GetPage(pids[i], /*shared=*/true));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, got, ref->Read(reader, slots[i]));
    EXPECT_EQ(got, expected[i]);
  }
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(PageManagerTest, OutOfLineFdCacheLruBoundsInvalidationAndDirSync) {
  const std::string base = "ool_fd_cache_" + RandomString();
  OutOfLineStore store(base);
  store.SetSegmentCapacity(4096);
  store.SetMaxCachedSegmentFds(3);

  std::vector<OutOfLineValueId> ids;
  std::vector<std::string> payloads;
  for (int i = 0; i < 6; ++i) {
    std::string payload(3200, static_cast<char>('a' + i));
    uint32_t chunks = 0;
    uint32_t crc = 0;
    ASSIGN_OR_ASSERT_FAIL(
        OutOfLineValueId, id,
        store.StagePendingValue(static_cast<txn_id_t>(i) + 1, payload, 1024,
                                &chunks, &crc));
    store.CommitTxn(static_cast<txn_id_t>(i) + 1);
    ids.push_back(id);
    payloads.push_back(std::move(payload));
  }

  ASSERT_SUCCESS(store.PackCommittedToSegments());

  EXPECT_GE(store.SegmentCount(), 6U);
  EXPECT_GE(store.DirSyncCount(), 1U);
  EXPECT_LE(store.CachedSegmentFdCount(), 3U);

  const uint64_t hits_before = store.FdCacheHits();
  for (int rep = 0; rep < 3; ++rep) {
    for (size_t i = 0; i < 3; ++i) {
      ASSIGN_OR_ASSERT_FAIL(std::string, got,
                            store.ReadFull(0, ids[i], payloads[i].size()));
      EXPECT_EQ(got, payloads[i]);
    }
  }

  EXPECT_GT(store.FdCacheHits(), hits_before);
  EXPECT_LE(store.CachedSegmentFdCount(), 3U);

  std::unordered_set<OutOfLineValueId, OutOfLineValueIdHash> live{ids.back()};
  const uint64_t dir_sync_before_gc = store.DirSyncCount();
  ASSIGN_OR_ASSERT_FAIL(OutOfLineGcResult, gc, store.CompactForGc(live));
  ASSERT_FALSE(gc.reclaimable_segment_ids.empty());
  store.UnlinkReclaimableSegments(gc.reclaimable_segment_ids);

  EXPECT_GE(store.DirSyncCount(), dir_sync_before_gc);
  for (const uint64_t seg_id : gc.reclaimable_segment_ids) {
    EXPECT_FALSE(std::filesystem::exists(store.SegmentPath(seg_id)));
  }
  ASSIGN_OR_ASSERT_FAIL(std::string, survivor,
                        store.ReadFull(0, ids.back(), payloads.back().size()));
  EXPECT_EQ(survivor, payloads.back());

  store.ResetInMemory();

  EXPECT_EQ(store.CachedSegmentFdCount(), 0U);
  for (uint64_t sid = 1; sid <= 16; ++sid) {
    std::error_code ec;
    std::filesystem::remove(store.SegmentPath(sid), ec);
  }
}

TEST_F(PageManagerTest, ShardedBlocksConcurrentAccessAndCheckpoint) {
  constexpr size_t kNumPages = 128;
  std::vector<page_id_t> pids;
  pids.reserve(kNumPages);
  {
    Transaction txn = tm_->Begin();
    for (size_t i = 0; i < kNumPages; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, ref,
                            pm_->AllocateNewPage(txn, PageType::kRowPage));
      pids.push_back(ref->PageID());
      ASSERT_TRUE(
          ref->Insert(txn, "shard_row_" + std::to_string(i)).HasValue());
      ref.PageUnlock();
    }
    ASSERT_SUCCESS(txn.PreCommit());
  }

  std::atomic<bool> stop{false};
  std::atomic<bool> failed{false};
  std::vector<std::thread> readers;
  readers.reserve(6);
  for (int t = 0; t < 6; ++t) {
    readers.emplace_back([&, t] {
      Transaction rtxn = tm_->Begin(/*read_only=*/true);
      for (int iter = 0; iter < 40 && !stop.load(std::memory_order_acquire) &&
                         !failed.load(std::memory_order_relaxed);
           ++iter) {
        const size_t idx =
            (static_cast<size_t>(t) * 19 + static_cast<size_t>(iter)) %
            pids.size();
        auto ref_or = pm_->GetPage(pids[idx], /*shared=*/true);
        if (!ref_or.HasValue()) {
          failed.store(true, std::memory_order_relaxed);
          break;
        }
        auto val_or = ref_or.Value()->Read(rtxn, 0);
        if (!val_or.HasValue() ||
            val_or.Value() != "shard_row_" + std::to_string(idx)) {
          failed.store(true, std::memory_order_relaxed);
          break;
        }
      }
      if (rtxn.PreCommit() != Status::kSuccess) {
        failed.store(true, std::memory_order_relaxed);
      }
    });
  }
  for (int ck = 0; ck < 4; ++ck) {
    if (pm_->EvictColdPagesForTest(0) != Status::kSuccess ||
        pm_->WriteFuzzyCheckpoint(0) != Status::kSuccess) {
      failed.store(true, std::memory_order_relaxed);
      break;
    }
  }
  stop.store(true, std::memory_order_release);
  for (std::thread& th : readers) {
    th.join();
  }

  ASSERT_FALSE(failed.load());
  pm_->DropAllPages();
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr, nullptr));
  Transaction verify_txn = tm_->Begin(/*read_only=*/true);
  for (size_t i = 0; i < pids.size(); ++i) {
    ASSIGN_OR_ASSERT_FAIL(PageRef, ref, pm_->GetPage(pids[i], /*shared=*/true));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, got, ref->Read(verify_txn, 0));
    EXPECT_EQ(got, "shard_row_" + std::to_string(i));
  }
  ASSERT_SUCCESS(verify_txn.PreCommit());
}

TEST_F(PageManagerTest, IncrementalLsmCheckpointSkipsUnmodifiedTrees) {
  pm_->SetBufferPoolLimitBytesForTest(256ULL * 1024ULL);
  constexpr page_id_t kTreeA = 88001;
  constexpr page_id_t kTreeB = 88002;
  const std::string val_a(1024, 'A');
  const std::string val_b(1024, 'B');
  {
    Transaction txn = tm_->Begin();
    for (int i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          pm_->LsmInsert(txn, kTreeA, "ka_" + std::to_string(1000 + i), val_a));
      ASSERT_SUCCESS(
          pm_->LsmInsert(txn, kTreeB, "kb_" + std::to_string(1000 + i), val_b));
    }
    ASSERT_SUCCESS(txn.PreCommit());
  }
  pm_->FlushLsmBuffersForTest(kTreeA);
  pm_->FlushLsmBuffersForTest(kTreeB);

  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(0));

  EXPECT_EQ(pm_->LastCheckpointLsmTreesRewritten(), 2U);
  EXPECT_EQ(pm_->LastCheckpointLsmTreesSkipped(), 0U);

  auto count_lsm_files = [&]() -> std::vector<std::string> {
    std::vector<std::string> files;
    std::error_code ec;
    const std::filesystem::path db_p(pm_->DbPath());
    const std::filesystem::path parent = db_p.has_parent_path()
                                             ? db_p.parent_path()
                                             : std::filesystem::path(".");
    const std::string pref = db_p.filename().string() + ".lsm.";
    for (std::filesystem::directory_iterator it(parent, ec), end;
         !ec && it != end; it.increment(ec)) {
      const std::string fn = it->path().filename().string();
      if (fn.starts_with(pref)) {
        files.push_back(fn);
      }
    }
    std::ranges::sort(files);
    return files;
  };
  const std::vector<std::string> files_after_ckpt1 = count_lsm_files();
  ASSERT_EQ(files_after_ckpt1.size(), 1U);

  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(0));

  EXPECT_EQ(pm_->LastCheckpointLsmTreesRewritten(), 0U);
  EXPECT_EQ(pm_->LastCheckpointLsmTreesSkipped(), 2U);
  EXPECT_EQ(count_lsm_files(), files_after_ckpt1);

  {
    Transaction txn = tm_->Begin();
    ASSERT_SUCCESS(
        pm_->LsmUpdate(txn, kTreeA, "ka_1000", std::string(1024, 'Z')));
    ASSERT_SUCCESS(pm_->LsmInsert(txn, kTreeA, "ka_9999", "extra_a"));
    ASSERT_SUCCESS(txn.PreCommit());
  }

  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(0));

  EXPECT_EQ(pm_->LastCheckpointLsmTreesRewritten(), 1U);
  EXPECT_EQ(pm_->LastCheckpointLsmTreesSkipped(), 1U);
  EXPECT_EQ(count_lsm_files().size(), 2U);

  pm_->DropAllPages();
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr, nullptr));

  ASSIGN_OR_ASSERT_FAIL(std::string, got_a0, pm_->LsmRead(kTreeA, "ka_1000"));
  EXPECT_EQ(got_a0, std::string(1024, 'Z'));
  ASSIGN_OR_ASSERT_FAIL(std::string, got_a_new,
                        pm_->LsmRead(kTreeA, "ka_9999"));
  EXPECT_EQ(got_a_new, "extra_a");
  ASSIGN_OR_ASSERT_FAIL(std::string, got_b0, pm_->LsmRead(kTreeB, "kb_1000"));
  EXPECT_EQ(got_b0, val_b);
  ASSIGN_OR_ASSERT_FAIL(std::string, got_b199, pm_->LsmRead(kTreeB, "kb_1199"));
  EXPECT_EQ(got_b199, val_b);

  {
    Transaction txn = tm_->Begin();
    ASSERT_SUCCESS(
        pm_->LsmUpdate(txn, kTreeB, "kb_1000", std::string(1024, 'W')));
    ASSERT_SUCCESS(txn.PreCommit());
  }

  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(0));

  EXPECT_EQ(pm_->LastCheckpointLsmTreesRewritten(), 1U);
  EXPECT_EQ(pm_->LastCheckpointLsmTreesSkipped(), 1U);
  EXPECT_EQ(count_lsm_files().size(), 2U);
}

TEST_F(PageManagerTest, ReverseLsmScanCursorStreamsAndSeeksBeforeAcrossRuns) {
  pm_->SetBufferPoolLimitBytesForTest(256ULL * 1024ULL);
  constexpr page_id_t kTreeId = 88101;
  const std::string pad(600, 'p');

  {
    Transaction txn = tm_->Begin();
    for (int i = 0; i < 180; i += 2) {
      ASSERT_SUCCESS(pm_->LsmInsert(txn, kTreeId,
                                    "k" + std::to_string(1000 + i),
                                    "run1_" + std::to_string(i) + "_" + pad));
    }
    ASSERT_SUCCESS(txn.PreCommit());
  }
  pm_->FlushLsmBuffersForTest(kTreeId);

  {
    Transaction txn = tm_->Begin();
    for (int i = 1; i < 180; i += 2) {
      ASSERT_SUCCESS(pm_->LsmInsert(txn, kTreeId,
                                    "k" + std::to_string(1000 + i),
                                    "run2_" + std::to_string(i) + "_" + pad));
    }
    ASSERT_SUCCESS(pm_->LsmUpdate(txn, kTreeId, "k1050", "override_50"));
    ASSERT_SUCCESS(pm_->LsmDelete(txn, kTreeId, "k1052"));
    ASSERT_SUCCESS(txn.PreCommit());
  }

  auto asc = DrainLsmCursor(*pm_, kTreeId, "k1010", "k1160",
                            /*ascending=*/true, nullptr);
  auto desc_cursor = pm_->OpenLsmScanCursor(kTreeId, "k1010", "k1160", nullptr,
                                            /*ascending=*/false);
  ASSERT_NE(desc_cursor, nullptr);
  std::vector<std::pair<std::string, std::string>> desc_got;
  std::pair<std::string, std::string> item;
  while (desc_cursor->Next(&item)) {
    desc_got.push_back(std::move(item));
  }

  ASSERT_SUCCESS(desc_cursor->status());
  std::vector<std::pair<std::string, std::string>> expected_desc(asc.rbegin(),
                                                                 asc.rend());
  EXPECT_EQ(desc_got, expected_desc);

  ASSERT_TRUE(desc_cursor->SeekBefore("k1053", &item));
  EXPECT_EQ(item.first, "k1051");
  ASSERT_TRUE(desc_cursor->Next(&item));
  EXPECT_EQ(item.first, "k1050");
  EXPECT_EQ(item.second, "override_50");
  EXPECT_FALSE(desc_cursor->SeekBefore("k1010", &item));
  EXPECT_SUCCESS(desc_cursor->status());
}

void VerifyLsmBatchScanUnderForeignOverwrites(PageManager& pm,
                                              TransactionManager& tm,
                                              bool use_wal_reread,
                                              page_id_t tree) {
  const auto fmt_key = [](std::string_view prefix, int idx,
                          std::string_view suffix = "") {
    std::string num = std::to_string(idx);
    if (num.size() < 3) {
      num.insert(0, 3 - num.size(), '0');
    }
    std::string out(prefix);
    out.append(num);
    out.append(suffix);
    return out;
  };
  const auto encode_positions = [](std::initializer_list<RowPosition> rps) {
    std::vector<TestIndexEntry> entries;
    entries.reserve(rps.size());
    for (const RowPosition& rp : rps) {
      entries.push_back(TestIndexEntry{.pos = rp, .include = Row()});
    }
    return Encode(entries);
  };

  constexpr int kBatchCount = 150;
  constexpr int kInsertCount = 150;
  constexpr int kUpdateCount = 150;
  constexpr int kDeleteCount = 100;
  constexpr int kIndexCount = 100;
  constexpr int kT1OnlyCount = 20;
  constexpr int kForeignOnlyCount = 30;

  {
    Transaction setup_run = tm.Begin();
    for (int i = 0; i < kUpdateCount / 2; ++i) {
      ASSERT_SUCCESS(pm.LsmInsert(setup_run, tree, fmt_key("upd_", i),
                                  "base_upd_" + std::to_string(i)));
    }
    for (int i = 0; i < kDeleteCount / 2; ++i) {
      ASSERT_SUCCESS(pm.LsmInsert(setup_run, tree, fmt_key("del_", i),
                                  "base_del_" + std::to_string(i)));
    }
    for (int i = 0; i < kIndexCount / 2; ++i) {
      const RowPosition pos0(10, static_cast<slot_t>(i));
      ASSERT_SUCCESS(pm.LsmInsert(setup_run, tree, fmt_key("idx_", i),
                                  encode_positions({pos0})));
    }
    for (int i = 0; i < kForeignOnlyCount / 2; ++i) {
      ASSERT_SUCCESS(pm.LsmInsert(setup_run, tree, fmt_key("fbase_", i),
                                  "base_fonly_" + std::to_string(i)));
    }
    ASSERT_SUCCESS(setup_run.PreCommit());
  }
  pm.FlushLsmBuffersForTest(tree);

  {
    Transaction setup_mem = tm.Begin();
    for (int i = kUpdateCount / 2; i < kUpdateCount; ++i) {
      ASSERT_SUCCESS(pm.LsmInsert(setup_mem, tree, fmt_key("upd_", i),
                                  "base_upd_" + std::to_string(i)));
    }
    for (int i = kDeleteCount / 2; i < kDeleteCount; ++i) {
      ASSERT_SUCCESS(pm.LsmInsert(setup_mem, tree, fmt_key("del_", i),
                                  "base_del_" + std::to_string(i)));
    }
    for (int i = kIndexCount / 2; i < kIndexCount; ++i) {
      const RowPosition pos0(10, static_cast<slot_t>(i));
      ASSERT_SUCCESS(pm.LsmInsert(setup_mem, tree, fmt_key("idx_", i),
                                  encode_positions({pos0})));
    }
    for (int i = kForeignOnlyCount / 2; i < kForeignOnlyCount; ++i) {
      ASSERT_SUCCESS(pm.LsmInsert(setup_mem, tree, fmt_key("fbase_", i),
                                  "base_fonly_" + std::to_string(i)));
    }
    ASSERT_SUCCESS(setup_mem.PreCommit());
  }

  tm.SetWalRereadThresholdBytesForTest(use_wal_reread ? size_t{2048}
                                                      : (size_t{4} << 20));
  Transaction t1 = tm.Begin();
  Transaction t2 = tm.Begin();
  Transaction obs = tm.Begin();

  std::vector<std::string> batch_prefixes;
  batch_prefixes.reserve(kBatchCount);
  for (int i = 0; i < kBatchCount; ++i) {
    batch_prefixes.push_back(fmt_key("b_", i));
  }
  ASSERT_SUCCESS(pm.LsmInsertBatch(t1, tree, "@b", batch_prefixes));

  for (int i = 0; i < kInsertCount; ++i) {
    ASSERT_SUCCESS(pm.LsmInsert(t1, tree, fmt_key("ins_", i),
                                "t1_ins_" + std::to_string(i)));
  }
  for (int i = 0; i < kUpdateCount; ++i) {
    ASSERT_SUCCESS(pm.LsmUpdate(t1, tree, fmt_key("upd_", i),
                                "t1_upd_" + std::to_string(i)));
    if (i < 20) {
      ASSERT_SUCCESS(pm.LsmUpdate(t1, tree, fmt_key("upd_", i),
                                  "t1_upd2_" + std::to_string(i)));
    }
  }
  for (int i = 0; i < kDeleteCount; ++i) {
    ASSERT_SUCCESS(pm.LsmDelete(t1, tree, fmt_key("del_", i)));
  }
  for (int i = 0; i < kIndexCount; ++i) {
    const RowPosition pos0(10, static_cast<slot_t>(i));
    const RowPosition pos1(20, static_cast<slot_t>(i));
    if (i < 80) {
      ASSERT_SUCCESS(pm.LsmUpdate(t1, tree, fmt_key("idx_", i),
                                  encode_positions({pos0, pos1})));
    } else {
      ASSERT_SUCCESS(pm.LsmDelete(t1, tree, fmt_key("idx_", i)));
      ASSERT_SUCCESS(
          pm.LsmInsert(t1, tree, fmt_key("idx_", i), encode_positions({pos1})));
    }
  }
  for (int i = 0; i < kT1OnlyCount; ++i) {
    ASSERT_SUCCESS(pm.LsmInsert(t1, tree, fmt_key("t1_only_", i),
                                "t1_sole_" + std::to_string(i)));
  }
  ASSERT_EQ(t1.IsWalRereadMode(), use_wal_reread);

  for (int i = 0; i < kBatchCount; ++i) {
    const std::string key = fmt_key("b_", i, "@b");
    if (i % 2 == 0) {
      ASSERT_SUCCESS(
          pm.LsmUpdate(t2, tree, key, "foreign_b_" + std::to_string(i)));
    } else {
      ASSERT_SUCCESS(pm.LsmDelete(t2, tree, key));
    }
  }
  for (int i = 0; i < kInsertCount; ++i) {
    const std::string key = fmt_key("ins_", i);
    if (i % 2 == 0) {
      ASSERT_SUCCESS(
          pm.LsmUpdate(t2, tree, key, "foreign_ins_" + std::to_string(i)));
    } else {
      ASSERT_SUCCESS(pm.LsmDelete(t2, tree, key));
    }
  }
  for (int i = 0; i < kUpdateCount; ++i) {
    const std::string key = fmt_key("upd_", i);
    if (i % 2 == 0) {
      ASSERT_SUCCESS(
          pm.LsmUpdate(t2, tree, key, "foreign_upd_" + std::to_string(i)));
    } else {
      ASSERT_SUCCESS(pm.LsmDelete(t2, tree, key));
    }
  }
  for (int i = 0; i < kDeleteCount; ++i) {
    ASSERT_SUCCESS(pm.LsmInsert(t2, tree, fmt_key("del_", i),
                                "foreign_reins_" + std::to_string(i)));
  }
  for (int i = 0; i < kIndexCount; ++i) {
    const RowPosition pos0(10, static_cast<slot_t>(i));
    const RowPosition pos1(20, static_cast<slot_t>(i));
    const RowPosition pos2(30, static_cast<slot_t>(i));
    if (i >= 20 && i < 40) {
      ASSERT_SUCCESS(pm.LsmDelete(t2, tree, fmt_key("idx_", i)));
    } else if (i < 80) {
      ASSERT_SUCCESS(pm.LsmUpdate(t2, tree, fmt_key("idx_", i),
                                  encode_positions({pos0, pos1, pos2})));
    } else {
      ASSERT_SUCCESS(pm.LsmUpdate(t2, tree, fmt_key("idx_", i),
                                  encode_positions({pos1, pos2})));
    }
  }
  for (int i = 0; i < kForeignOnlyCount; ++i) {
    const std::string fbase = fmt_key("fbase_", i);
    if (i % 2 == 0) {
      ASSERT_SUCCESS(pm.LsmUpdate(t2, tree, fbase,
                                  "foreign_only_upd_" + std::to_string(i)));
    } else {
      ASSERT_SUCCESS(pm.LsmDelete(t2, tree, fbase));
    }
    ASSERT_SUCCESS(pm.LsmInsert(t2, tree, fmt_key("fnew_", i),
                                "foreign_only_new_" + std::to_string(i)));
  }

  std::vector<std::string> foreign_batch_prefixes;
  foreign_batch_prefixes.reserve(20);
  for (int i = 0; i < 20; ++i) {
    foreign_batch_prefixes.push_back(fmt_key("fb_", i));
  }
  ASSERT_SUCCESS(pm.LsmInsertBatch(t2, tree, "@fb", foreign_batch_prefixes));

  {
    Transaction t3 = tm.Begin();
    for (int i = 0; i < 20; ++i) {
      const RowPosition pos0(10, static_cast<slot_t>(i));
      const RowPosition pos1(20, static_cast<slot_t>(i));
      const RowPosition pos2(30, static_cast<slot_t>(i));
      const RowPosition pos3(40, static_cast<slot_t>(i));
      ASSERT_SUCCESS(pm.LsmUpdate(t3, tree, fmt_key("idx_", i),
                                  encode_positions({pos0, pos1, pos2, pos3})));
    }
    ASSERT_SUCCESS(t3.PreCommit());
  }

  std::vector<std::pair<std::string, std::string>> expected_t1;
  expected_t1.reserve(kBatchCount + kForeignOnlyCount + kIndexCount +
                      kInsertCount + kT1OnlyCount + kUpdateCount);
  for (int i = 0; i < kBatchCount; ++i) {
    expected_t1.emplace_back(fmt_key("b_", i, "@b"), "");
  }
  for (int i = 0; i < kForeignOnlyCount; ++i) {
    expected_t1.emplace_back(fmt_key("fbase_", i),
                             "base_fonly_" + std::to_string(i));
  }
  for (int i = 0; i < kIndexCount; ++i) {
    const RowPosition pos0(10, static_cast<slot_t>(i));
    const RowPosition pos1(20, static_cast<slot_t>(i));
    const RowPosition pos3(40, static_cast<slot_t>(i));
    if (i < 20) {
      expected_t1.emplace_back(fmt_key("idx_", i),
                               encode_positions({pos0, pos3, pos1}));
    } else if (i < 80) {
      expected_t1.emplace_back(fmt_key("idx_", i),
                               encode_positions({pos0, pos1}));
    } else {
      expected_t1.emplace_back(fmt_key("idx_", i), encode_positions({pos1}));
    }
  }
  for (int i = 0; i < kInsertCount; ++i) {
    expected_t1.emplace_back(fmt_key("ins_", i), "t1_ins_" + std::to_string(i));
  }
  for (int i = 0; i < kT1OnlyCount; ++i) {
    expected_t1.emplace_back(fmt_key("t1_only_", i),
                             "t1_sole_" + std::to_string(i));
  }
  for (int i = 0; i < kUpdateCount; ++i) {
    expected_t1.emplace_back(
        fmt_key("upd_", i),
        (i < 20 ? "t1_upd2_" : "t1_upd_") + std::to_string(i));
  }

  std::vector<std::pair<std::string, std::string>> expected_obs;
  expected_obs.reserve(kDeleteCount + kForeignOnlyCount + kIndexCount +
                       kUpdateCount);
  for (int i = 0; i < kDeleteCount; ++i) {
    expected_obs.emplace_back(fmt_key("del_", i),
                              "base_del_" + std::to_string(i));
  }
  for (int i = 0; i < kForeignOnlyCount; ++i) {
    expected_obs.emplace_back(fmt_key("fbase_", i),
                              "base_fonly_" + std::to_string(i));
  }
  for (int i = 0; i < kIndexCount; ++i) {
    const RowPosition pos0(10, static_cast<slot_t>(i));
    const RowPosition pos3(40, static_cast<slot_t>(i));
    expected_obs.emplace_back(
        fmt_key("idx_", i),
        i < 20 ? encode_positions({pos0, pos3}) : encode_positions({pos0}));
  }
  for (int i = 0; i < kUpdateCount; ++i) {
    expected_obs.emplace_back(fmt_key("upd_", i),
                              "base_upd_" + std::to_string(i));
  }

  const uint64_t reread_bytes_before = tm.RuntimeStats().wal_reread_bytes;
  Status asc_status = Status::kSuccess;
  const auto asc_t1 =
      DrainLsmCursor(pm, tree, "", "", /*ascending=*/true, &t1, &asc_status);
  ASSERT_SUCCESS(asc_status);
  EXPECT_EQ(asc_t1, expected_t1);
  if (use_wal_reread) {
    EXPECT_GT(tm.RuntimeStats().wal_reread_bytes, reread_bytes_before);
  }

  auto desc_cursor =
      pm.OpenLsmScanCursor(tree, "", "", &t1, /*ascending=*/false);
  ASSERT_NE(desc_cursor, nullptr);
  std::vector<std::pair<std::string, std::string>> desc_t1;
  std::pair<std::string, std::string> item;
  while (desc_cursor->Next(&item)) {
    desc_t1.push_back(std::move(item));
  }
  ASSERT_SUCCESS(desc_cursor->status());
  const std::vector<std::pair<std::string, std::string>> expected_desc(
      expected_t1.rbegin(), expected_t1.rend());
  EXPECT_EQ(desc_t1, expected_desc);

  auto sub_cursor =
      pm.OpenLsmScanCursor(tree, "idx_010", "ins_010", &t1, /*ascending=*/true);
  ASSERT_NE(sub_cursor, nullptr);
  std::vector<std::pair<std::string, std::string>> sub_got;
  while (sub_cursor->Next(&item)) {
    sub_got.push_back(std::move(item));
  }
  ASSERT_SUCCESS(sub_cursor->status());
  std::vector<std::pair<std::string, std::string>> expected_sub;
  for (const auto& entry : expected_t1) {
    if (entry.first >= "idx_010" && entry.first <= "ins_010") {
      expected_sub.push_back(entry);
    }
  }
  EXPECT_EQ(sub_got, expected_sub);

  Status obs_status = Status::kSuccess;
  const auto obs_scan =
      DrainLsmCursor(pm, tree, "", "", /*ascending=*/true, &obs, &obs_status);
  ASSERT_SUCCESS(obs_status);
  EXPECT_EQ(obs_scan, expected_obs);

  ASSERT_SUCCESS(t2.Abort());
  ASSERT_SUCCESS(t1.PreCommit());
  ASSERT_SUCCESS(obs.Abort());
  EXPECT_EQ(pm.LsmUncommittedStateForTest(tree), 0U);
  EXPECT_EQ(DrainLsmCursor(pm, tree, "", "", /*ascending=*/true, nullptr),
            expected_t1);
}

TEST_F(PageManagerTest, OpenLsmScanCursorBatchIsolationBelowWalReread) {
  VerifyLsmBatchScanUnderForeignOverwrites(*pm_, *tm_,
                                           /*use_wal_reread=*/false, 88201);
}

TEST_F(PageManagerTest, OpenLsmScanCursorBatchIsolationAboveWalReread) {
  VerifyLsmBatchScanUnderForeignOverwrites(*pm_, *tm_,
                                           /*use_wal_reread=*/true, 88202);
}

TEST_F(PageManagerTest,
       ColumnarStubInstallGuardExplicitRollbackRestoresAllState) {
  pm_->SetBufferPoolLimitBytesForTest(256ULL * 1024ULL);
  const std::string large_p1_payload(16384, 'a');
  page_id_t p1 = 0;
  page_id_t p2 = 0;
  page_id_t p3 = 0;
  {
    auto setup = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, r1,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    ASSIGN_OR_ASSERT_FAIL(PageRef, r2,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    ASSIGN_OR_ASSERT_FAIL(PageRef, r3,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    p1 = r1->PageID();
    p2 = r2->PageID();
    p3 = r3->PageID();
    ASSERT_SUCCESS(r1->SetNextPage(setup, p2));
    ASSERT_SUCCESS(r2->SetPrevPage(setup, p1));
    ASSERT_SUCCESS(r2->SetNextPage(setup, p3));
    ASSERT_SUCCESS(r3->SetPrevPage(setup, p2));
    ASSERT_TRUE(r1->Insert(setup, large_p1_payload).HasValue());
    ASSERT_TRUE(r2->Insert(setup, "p2_before").HasValue());
    ASSERT_TRUE(r3->Insert(setup, "p3_tail").HasValue());
    r3.PageUnlock();
    r2.PageUnlock();
    r1.PageUnlock();
    ASSERT_SUCCESS(setup.PreCommit());
  }
  auto uncomm = tm_->Begin();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, r2, pm_->GetPage(p2));
    ASSERT_SUCCESS(r2->Update(uncomm, 0, "p2_uncommitted_after"));
    r2.PageUnlock();
  }
  ASSERT_SUCCESS(pm_->EvictColdPagesForTest(0));
  ASSERT_EQ(pm_->EvictedPageCount(), 3U);
  ASSERT_EQ(pm_->UncommittedSpillCount(), 1U);
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, r1, pm_->GetPage(p1, /*shared=*/true));
    ASSERT_EQ(r1->body.row_page.GetRow(0), large_p1_payload);
    r1.PageUnlock();
  }
  pm_->AdvanceTableTail(p1, p1, p3);
  const size_t before_resident = pm_->ResidentBytes();
  const size_t before_evicted_count = pm_->EvictedPageCount();
  const size_t before_evicted_dir = pm_->EvictedDirBytes();
  const size_t before_spill_count = pm_->UncommittedSpillCount();
  const uint64_t before_epoch = pm_->RowChainEpoch();
  ASSERT_GT(before_resident, sizeof(Page));
  ASSERT_EQ(before_evicted_count, 2U);
  ASSERT_GT(before_evicted_dir, 0U);
  ASSERT_EQ(before_spill_count, 1U);

  const lsn_t compact_lsn = logger_->BufferedLSN() + 100;
  ASSIGN_OR_ASSERT_FAIL(
      PageManager::ColumnarStubInstallGuard, guard,
      pm_->BeginColumnarStubReplacement(p1, {p1, p2, p3}, {3, 4}, compact_lsn));
  EXPECT_TRUE(guard.Active());
  EXPECT_EQ(guard.InstalledPids(), (std::vector<page_id_t>{p1, p2}));
  EXPECT_EQ(pm_->GetTableTail(p1, 999), p2);
  EXPECT_EQ(pm_->EvictedPageCount(), 0U);
  EXPECT_EQ(pm_->UncommittedSpillCount(), 0U);
  EXPECT_GT(pm_->ResidentBytes(), before_resident);
  const uint64_t active_epoch = pm_->RowChainEpoch();
  EXPECT_GT(active_epoch, before_epoch);

  {
    auto probe = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, fresh,
                          pm_->AllocateNewPage(probe, PageType::kRowPage));
    EXPECT_NE(fresh->PageID(), p3);
    fresh.PageUnlock();
    ASSERT_SUCCESS(tm_->Abort(probe));
  }
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, s1, pm_->GetPage(p1, /*shared=*/true));
    ASSIGN_OR_ASSERT_FAIL(PageRef, s2, pm_->GetPage(p2, /*shared=*/true));
    EXPECT_TRUE(s1->body.row_page.IsColumnarStub());
    EXPECT_EQ(s1->body.row_page.ColumnarRowCount(), 3U);
    EXPECT_TRUE(s2->body.row_page.IsColumnarStub());
    EXPECT_EQ(s2->body.row_page.ColumnarRowCount(), 4U);
  }

  ASSERT_SUCCESS(guard.Rollback());

  EXPECT_FALSE(guard.Active());
  EXPECT_EQ(pm_->ResidentBytes(), before_resident);
  EXPECT_EQ(pm_->EvictedPageCount(), before_evicted_count);
  EXPECT_EQ(pm_->EvictedDirBytes(), before_evicted_dir);
  EXPECT_EQ(pm_->UncommittedSpillCount(), before_spill_count);
  EXPECT_GT(pm_->RowChainEpoch(), active_epoch);
  EXPECT_EQ(pm_->GetTableTail(p1, 999), p3);
  EXPECT_EQ(pm_->GetPage(p1, /*shared=*/true).Value()->body.row_page.GetRow(0),
            large_p1_payload);
  EXPECT_EQ(pm_->GetPage(p2, /*shared=*/true).Value()->body.row_page.GetRow(0),
            "p2_uncommitted_after");
  EXPECT_EQ(pm_->GetPage(p3, /*shared=*/true).Value()->body.row_page.GetRow(0),
            "p3_tail");
  ASSERT_SUCCESS(tm_->Abort(uncomm));
  ASSERT_SUCCESS(pm_->EvictColdPagesForTest(0));
  EXPECT_EQ(pm_->EvictedPageCount(), 3U);
}

TEST_F(PageManagerTest,
       ColumnarStubInstallGuardDestructorRollbackAndAddedPidCleanup) {
  pm_->SetBufferPoolLimitBytesForTest(256ULL * 1024ULL);
  const std::string payload(8192, 'b');
  page_id_t p1 = 0;
  {
    auto setup = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, r1,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    p1 = r1->PageID();
    ASSERT_TRUE(r1->Insert(setup, payload).HasValue());
    r1.PageUnlock();
    ASSERT_SUCCESS(setup.PreCommit());
  }
  const size_t before_resident = pm_->ResidentBytes();
  const uint64_t before_epoch = pm_->RowChainEpoch();
  page_id_t added_1 = 0;
  page_id_t added_2 = 0;
  uint64_t active_epoch = 0;

  {
    ASSIGN_OR_ASSERT_FAIL(
        PageManager::ColumnarStubInstallGuard, guard,
        pm_->BeginColumnarStubReplacement(p1, {p1}, {2, 3, 4},
                                          logger_->BufferedLSN() + 10));
    PageManager::ColumnarStubInstallGuard moved(std::move(guard));
    // NOLINTNEXTLINE(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
    EXPECT_FALSE(guard.Active());
    ASSERT_TRUE(moved.Active());
    ASSERT_EQ(moved.InstalledPids().size(), 3U);
    EXPECT_EQ(moved.InstalledPids()[0], p1);
    added_1 = moved.InstalledPids()[1];
    added_2 = moved.InstalledPids()[2];
    EXPECT_EQ(pm_->GetTableTail(p1, 999), added_2);
    active_epoch = pm_->RowChainEpoch();
    EXPECT_GT(active_epoch, before_epoch);
  }

  EXPECT_EQ(pm_->ResidentBytes(), before_resident);
  EXPECT_GT(pm_->RowChainEpoch(), active_epoch);
  EXPECT_EQ(pm_->GetTableTail(p1, 999), 999U);
  EXPECT_EQ(pm_->GetPage(added_1).GetStatus(), Status::kNotExists);
  EXPECT_EQ(pm_->GetPage(added_2).GetStatus(), Status::kNotExists);
  EXPECT_EQ(pm_->GetPage(p1, /*shared=*/true).Value()->body.row_page.GetRow(0),
            payload);
  auto reuse = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, n1,
                        pm_->AllocateNewPage(reuse, PageType::kRowPage));
  ASSIGN_OR_ASSERT_FAIL(PageRef, n2,
                        pm_->AllocateNewPage(reuse, PageType::kRowPage));
  const std::set<page_id_t> recycled{n1->PageID(), n2->PageID()};
  EXPECT_EQ(recycled, (std::set<page_id_t>{added_1, added_2}));
  n2.PageUnlock();
  n1.PageUnlock();
  ASSERT_SUCCESS(tm_->Abort(reuse));
}

TEST_F(PageManagerTest,
       ColumnarStubInstallGuardCommitReleasesMemoryAndRetiresState) {
  pm_->SetBufferPoolLimitBytesForTest(256ULL * 1024ULL);
  const std::string large_payload(16384, 'c');
  page_id_t p1 = 0;
  page_id_t p2 = 0;
  page_id_t p3 = 0;
  {
    auto setup = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, r1,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    ASSIGN_OR_ASSERT_FAIL(PageRef, r2,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    ASSIGN_OR_ASSERT_FAIL(PageRef, r3,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    p1 = r1->PageID();
    p2 = r2->PageID();
    p3 = r3->PageID();
    ASSERT_TRUE(r1->Insert(setup, large_payload).HasValue());
    ASSERT_TRUE(r2->Insert(setup, "p2_row").HasValue());
    ASSERT_TRUE(r3->Insert(setup, large_payload).HasValue());
    r3.PageUnlock();
    r2.PageUnlock();
    r1.PageUnlock();
    ASSERT_SUCCESS(setup.PreCommit());
  }
  auto uncomm = tm_->Begin();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, r2, pm_->GetPage(p2));
    ASSERT_SUCCESS(r2->Update(uncomm, 0, "p2_dirty"));
    r2.PageUnlock();
  }
  ASSERT_SUCCESS(pm_->EvictColdPagesForTest(0));
  ASSERT_EQ(pm_->UncommittedSpillCount(), 1U);
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, r1, pm_->GetPage(p1, /*shared=*/true));
    ASSIGN_OR_ASSERT_FAIL(PageRef, r3, pm_->GetPage(p3, /*shared=*/true));
    (void)r1;
    (void)r3;
  }
  const size_t before_resident = pm_->ResidentBytes();
  ASSERT_GT(before_resident, sizeof(Page) * 2);

  ASSIGN_OR_ASSERT_FAIL(PageManager::ColumnarStubInstallGuard, guard,
                        pm_->BeginColumnarStubReplacement(
                            p1, {p1, p2, p3}, {5}, logger_->BufferedLSN()));
  EXPECT_GT(pm_->ResidentBytes(), before_resident);

  guard.Commit();

  EXPECT_FALSE(guard.Active());
  EXPECT_LT(pm_->ResidentBytes(), before_resident);
  EXPECT_LE(pm_->ResidentBytes(), sizeof(Page) + 256U);
  EXPECT_EQ(pm_->UncommittedSpillCount(), 0U);
  EXPECT_EQ(pm_->EvictedPageCount(), 0U);
  EXPECT_EQ(pm_->GetTableTail(p1, 999), p1);
  guard.Commit();
  EXPECT_EQ(guard.Rollback(), Status::kSuccess);
  auto reuse = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, n1,
                        pm_->AllocateNewPage(reuse, PageType::kRowPage));
  ASSIGN_OR_ASSERT_FAIL(PageRef, n2,
                        pm_->AllocateNewPage(reuse, PageType::kRowPage));
  const std::set<page_id_t> recycled{n1->PageID(), n2->PageID()};
  EXPECT_EQ(recycled, (std::set<page_id_t>{p2, p3}));
  n2.PageUnlock();
  n1.PageUnlock();
  ASSERT_SUCCESS(tm_->Abort(reuse));
  ASSERT_SUCCESS(tm_->Abort(uncomm));
}

TEST_F(PageManagerTest,
       BeginColumnarStubReplacementBlocksWriteFuzzyCheckpointUntilDecision) {
  page_id_t p1 = 0;
  {
    auto setup = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, r1,
                          pm_->AllocateNewPage(setup, PageType::kRowPage));
    p1 = r1->PageID();
    ASSERT_TRUE(r1->Insert(setup, "checkpoint_row").HasValue());
    r1.PageUnlock();
    ASSERT_SUCCESS(setup.PreCommit());
  }
  const lsn_t pre_compact_lsn = logger_->BufferedLSN();

  ASSIGN_OR_ASSERT_FAIL(
      PageManager::ColumnarStubInstallGuard, guard,
      pm_->BeginColumnarStubReplacement(p1, {p1}, {2}, pre_compact_lsn));
  std::promise<Status> ckpt_promise;
  std::future<Status> ckpt_future = ckpt_promise.get_future();
  std::thread ckpt_thread([&] {
    ckpt_promise.set_value(pm_->WriteFuzzyCheckpoint(pre_compact_lsn));
  });
  EXPECT_EQ(ckpt_future.wait_for(std::chrono::milliseconds(30)),
            std::future_status::timeout);

  ASSERT_SUCCESS(guard.Rollback());
  ckpt_thread.join();

  ASSERT_SUCCESS(ckpt_future.get());
  pm_->DropAllPages();
  ASSERT_SUCCESS(pm_->LoadFuzzyCheckpoint(nullptr));
  ASSIGN_OR_ASSERT_FAIL(PageRef, restored, pm_->GetPage(p1, /*shared=*/true));
  EXPECT_FALSE(restored->body.row_page.IsColumnarStub());
  EXPECT_EQ(restored->body.row_page.GetRow(0), "checkpoint_row");
}

TEST_F(PageManagerTest, OutOfLineSpilledPendingValuesPackCoalescedAndVerify) {
  const std::string base = "ool_spill_coalesced_" + RandomString();
  struct Cleanup {
    std::string prefix;
    bool prev_always_spill{false};
    Cleanup(std::string p, bool prev)
        : prefix(std::move(p)), prev_always_spill(prev) {}
    Cleanup(const Cleanup&) = delete;
    Cleanup& operator=(const Cleanup&) = delete;
    Cleanup(Cleanup&&) = delete;
    Cleanup& operator=(Cleanup&&) = delete;
    ~Cleanup() {
      ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_always_spill);
      std::error_code ec;
      for (const auto& entry : std::filesystem::directory_iterator(".", ec)) {
        if (entry.path().filename().string().starts_with(prefix + ".")) {
          std::filesystem::remove(entry.path(), ec);
        }
      }
    }
  } cleanup(base, ProcessMemoryBudget::Global().AlwaysSpillEnabled());
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  OutOfLineStore store(base);
  store.SetSegmentCapacity(8192);
  std::vector<OutOfLineValueId> ids;
  std::vector<std::string> payloads;
  for (int i = 0; i < 4; ++i) {
    std::string payload(3000, static_cast<char>('k' + i));
    uint32_t chunks = 0;
    uint32_t crc = 0;
    ASSIGN_OR_ASSERT_FAIL(
        OutOfLineValueId, id,
        store.StagePendingValue(static_cast<txn_id_t>(i) + 1, payload, 1024,
                                &chunks, &crc));
    store.CommitTxn(static_cast<txn_id_t>(i) + 1);
    ids.push_back(id);
    payloads.push_back(std::move(payload));
  }

  EXPECT_GT(store.IoStats().pending_spill_bytes, 0U);
  ASSERT_SUCCESS(store.PackCommittedToSegments());

  EXPECT_EQ(store.IoStats().pending_spill_bytes, 0U);
  ASSERT_SUCCESS(store.VerifyAll());
  for (size_t i = 0; i < ids.size(); ++i) {
    ASSIGN_OR_ASSERT_FAIL(std::string, got,
                          store.ReadFull(0, ids[i], payloads[i].size()));
    EXPECT_EQ(got, payloads[i]);
    ASSIGN_OR_ASSERT_FAIL(std::string, slice,
                          store.ReadRange(0, ids[i], 500, 750));
    EXPECT_EQ(slice, payloads[i].substr(500, 750));
  }
}

TEST_F(PageManagerTest, OutOfLineCompactForGcAllowsConcurrentReadersAndVerify) {
  const std::string base = "ool_gc_concurrent_" + RandomString();
  struct Cleanup {
    std::string prefix;
    explicit Cleanup(std::string p) : prefix(std::move(p)) {}
    Cleanup(const Cleanup&) = delete;
    Cleanup& operator=(const Cleanup&) = delete;
    Cleanup(Cleanup&&) = delete;
    Cleanup& operator=(Cleanup&&) = delete;
    ~Cleanup() {
      std::error_code ec;
      for (const auto& entry : std::filesystem::directory_iterator(".", ec)) {
        if (entry.path().filename().string().starts_with(prefix + ".")) {
          std::filesystem::remove(entry.path(), ec);
        }
      }
    }
  } cleanup(base);
  OutOfLineStore store(base);
  store.SetSegmentCapacity(4096);
  std::vector<OutOfLineValueId> ids;
  std::vector<std::string> payloads;
  for (int i = 0; i < 8; ++i) {
    std::string payload(2400, static_cast<char>('A' + i));
    uint32_t chunks = 0;
    uint32_t crc = 0;
    ASSIGN_OR_ASSERT_FAIL(OutOfLineValueId, id,
                          store.StagePendingValue(static_cast<txn_id_t>(i) + 1,
                                                  payload, 800, &chunks, &crc));
    store.CommitTxn(static_cast<txn_id_t>(i) + 1);
    ids.push_back(id);
    payloads.push_back(std::move(payload));
  }
  ASSERT_SUCCESS(store.PackCommittedToSegments());
  const std::unordered_set<OutOfLineValueId, OutOfLineValueIdHash> live{ids[0],
                                                                        ids[7]};

  std::atomic<bool> stop{false};
  std::atomic<int> failures{0};
  std::vector<std::thread> readers;
  readers.reserve(2);
  for (int r = 0; r < 2; ++r) {
    readers.emplace_back([&, r] {
      const size_t target_idx = r == 0 ? 0 : 7;
      while (!stop.load(std::memory_order_relaxed)) {
        auto full =
            store.ReadFull(0, ids[target_idx], payloads[target_idx].size());
        auto part = store.ReadRange(0, ids[target_idx], 300, 900);
        if (!full.HasValue() || full.Value() != payloads[target_idx] ||
            !part.HasValue() ||
            part.Value() != payloads[target_idx].substr(300, 900)) {
          failures.fetch_add(1, std::memory_order_relaxed);
          break;
        }
      }
    });
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  StatusOr<OutOfLineGcResult> gc = store.CompactForGc(live);
  stop.store(true, std::memory_order_relaxed);
  for (auto& t : readers) {
    t.join();
  }

  ASSERT_SUCCESS(gc.GetStatus());
  EXPECT_EQ(failures.load(), 0);
  EXPECT_EQ(gc.Value().live_values, 2U);
  EXPECT_EQ(gc.Value().dead_values_removed, 6U);
  store.UnlinkReclaimableSegments(gc.Value().reclaimable_segment_ids);
  ASSERT_SUCCESS(store.VerifyAll());
  EXPECT_EQ(store.CommittedValueCount(), 2U);
  EXPECT_EQ(store.ReadFull(0, ids[0], payloads[0].size()).Value(), payloads[0]);
  EXPECT_EQ(store.ReadFull(0, ids[7], payloads[7].size()).Value(), payloads[7]);
}

TEST_F(PageManagerTest,
       OpenLsmScanCursorCoversAscendingDescendingSeekAndEarlyStop) {
  constexpr page_id_t kTree = 994411;
  {
    Transaction seed = tm_->Begin();
    for (int i = 0; i < 40; ++i) {
      std::array<char, 16> buf{};
      const int n = std::snprintf(buf.data(), buf.size(), "k_%03d", i);
      ASSERT_GT(n, 0);
      ASSERT_SUCCESS(
          pm_->LsmInsert(seed, kTree, buf.data(), "v_" + std::to_string(i)));
    }
    ASSERT_SUCCESS(seed.PreCommit());
  }
  pm_->FlushLsmBuffersForTest(kTree);
  Transaction writer = tm_->Begin();
  ASSERT_SUCCESS(pm_->LsmUpdate(writer, kTree, "k_015", "v_15_local"));
  ASSERT_SUCCESS(pm_->LsmDelete(writer, kTree, "k_016"));
  ASSERT_SUCCESS(pm_->LsmInsert(writer, kTree, "k_015b", "v_15b_local"));

  auto early = pm_->OpenLsmScanCursor(kTree, "k_010", "k_030", &writer,
                                      /*ascending=*/true);
  std::vector<std::pair<std::string, std::string>> head3;
  std::pair<std::string, std::string> entry;
  while (head3.size() < 3 && early->Next(&entry)) {
    head3.push_back(std::move(entry));
  }
  ASSERT_SUCCESS(early->status());
  EXPECT_EQ(head3.size(), 3U);
  EXPECT_EQ(head3[0].first, "k_010");
  EXPECT_EQ(head3[2].first, "k_012");

  auto desc = pm_->OpenLsmScanCursor(kTree, "k_010", "k_020", &writer,
                                     /*ascending=*/false);
  ASSERT_TRUE(desc->SeekBefore("k_017", &entry));
  EXPECT_EQ(entry.first, "k_015b");
  EXPECT_EQ(entry.second, "v_15b_local");
  ASSERT_TRUE(desc->Next(&entry));
  EXPECT_EQ(entry.first, "k_015");
  EXPECT_EQ(entry.second, "v_15_local");
  ASSERT_SUCCESS(desc->status());
  ASSERT_SUCCESS(writer.Abort());
}

TEST_F(PageManagerTest, LsmApproxStatsTracksTombstonesLevelsAndSizeBytes) {
  pm_->SetBufferPoolLimitBytesForTest(size_t{2} << 20);
  constexpr page_id_t kTree = 994412;
  constexpr int kBatch = 1200;
  constexpr int kDeletes = 1000;
  const auto make_key = [](int id) {
    std::array<char, 16> buf{};
    std::snprintf(buf.data(), buf.size(), "key_%06d", id);
    return std::string(buf.data());
  };
  const auto empty = pm_->LsmApproxStats(kTree);
  EXPECT_EQ(empty.approximate_entries, 0U);
  EXPECT_EQ(empty.tombstone_count, 0U);
  EXPECT_EQ(empty.run_count, 0U);
  EXPECT_EQ(empty.level_count, 0U);
  EXPECT_EQ(empty.size_bytes, 0U);

  {
    Transaction seed = tm_->Begin();
    for (int i = 0; i < kBatch; ++i) {
      ASSERT_SUCCESS(pm_->LsmInsert(seed, kTree, make_key(i), "value_payload"));
    }
    const auto uncommitted = pm_->LsmApproxStats(kTree);
    EXPECT_EQ(uncommitted.approximate_entries, static_cast<uint64_t>(kBatch));
    EXPECT_EQ(uncommitted.tombstone_count, 0U);
    EXPECT_GT(uncommitted.size_bytes, 0U);
    ASSERT_SUCCESS(seed.PreCommit());
  }
  pm_->FlushLsmBuffersForTest(kTree);

  const auto after_flush1 = pm_->LsmApproxStats(kTree);
  EXPECT_EQ(after_flush1.approximate_entries, static_cast<uint64_t>(kBatch));
  EXPECT_EQ(after_flush1.tombstone_count, 0U);
  ASSERT_EQ(after_flush1.run_count, 1U);
  EXPECT_EQ(after_flush1.level_count, 1U);
  EXPECT_GT(after_flush1.size_bytes, 0U);

  {
    Transaction aborted = tm_->Begin();
    ASSERT_SUCCESS(pm_->LsmDelete(aborted, kTree, make_key(0)));
    ASSERT_SUCCESS(pm_->LsmDelete(aborted, kTree, make_key(1)));
    const auto during_del = pm_->LsmApproxStats(kTree);
    EXPECT_EQ(during_del.tombstone_count, 2U);
    EXPECT_LE(during_del.tombstone_count, during_del.approximate_entries);
    ASSERT_SUCCESS(aborted.Abort());
  }
  EXPECT_EQ(pm_->LsmApproxStats(kTree).tombstone_count, 0U);

  {
    Transaction del = tm_->Begin();
    for (int i = 0; i < kDeletes; ++i) {
      ASSERT_SUCCESS(pm_->LsmDelete(del, kTree, make_key(i)));
    }
    ASSERT_SUCCESS(del.PreCommit());
  }
  EXPECT_EQ(pm_->LsmApproxStats(kTree).tombstone_count,
            static_cast<uint64_t>(kDeletes));
  pm_->FlushLsmBuffersForTest(kTree);

  const auto after_flush2 = pm_->LsmApproxStats(kTree);
  ASSERT_EQ(after_flush2.run_count, 2U);
  EXPECT_EQ(after_flush2.approximate_entries,
            static_cast<uint64_t>(kBatch + kDeletes));
  EXPECT_EQ(after_flush2.tombstone_count, static_cast<uint64_t>(kDeletes));
  EXPECT_EQ(after_flush2.level_count, 1U);
  EXPECT_GT(after_flush2.size_bytes, after_flush1.size_bytes);

  // Two more comparable-size flushes reach kCompactionThreshold (4) and merge
  // from start_idx == 0, dropping tombstones.
  for (int batch = 0; batch < 2; ++batch) {
    Transaction ins = tm_->Begin();
    for (int i = 0; i < kBatch; ++i) {
      const int id = 10000 + (batch * kBatch) + i;
      ASSERT_SUCCESS(pm_->LsmInsert(ins, kTree, make_key(id), "value_payload"));
    }
    ASSERT_SUCCESS(ins.PreCommit());
    pm_->FlushLsmBuffersForTest(kTree);
  }

  const auto after_compact = pm_->LsmApproxStats(kTree);
  EXPECT_GE(after_compact.run_count, 1U);
  EXPECT_LT(after_compact.run_count, LsmTreeState::kCompactionThreshold);
  EXPECT_EQ(after_compact.approximate_entries,
            static_cast<uint64_t>((3 * kBatch) - kDeletes));
  EXPECT_EQ(after_compact.tombstone_count, 0U);
  EXPECT_EQ(after_compact.level_count, 1U);
  EXPECT_GT(after_compact.size_bytes, 0U);
}

}  // namespace
}  // namespace tinylamb
