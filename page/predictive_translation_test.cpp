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

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "gtest/gtest.h"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/page_type.hpp"
#include "recovery/logger.hpp"
#include "recovery/recovery_manager.hpp"
#include "transaction/transaction.hpp"
#include "transaction/transaction_manager.hpp"

namespace tinylamb {
namespace {

class PredictiveTranslationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    PageManager::SetPredictiveTranslationDisabledForTest(false);
    prefix_ = "predictive_translation_test-" + RandomString();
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
    PageManager::SetPredictiveTranslationDisabledForTest(false);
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

TEST_F(PredictiveTranslationTest, HitsAndInvalidationParity) {
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, p1,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  ASSIGN_OR_ASSERT_FAIL(PageRef, p2,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid1 = p1->PageID();
  const page_id_t pid2 = p2->PageID();
  ASSIGN_OR_ASSERT_FAIL(slot_t, s1, p1->Insert(setup, "alpha"));
  ASSIGN_OR_ASSERT_FAIL(slot_t, s2, p2->Insert(setup, "beta"));
  p1.PageUnlock();
  p2.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());

  // Repeated GetPage should record predictive translation hits.
  const uint64_t hits_before = pm_->PredictiveTranslationHits();
  {
    auto r = tm_->Begin();
    for (int i = 0; i < 8; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, ref, pm_->GetPage(pid1, /*shared=*/true));
      ASSIGN_OR_ASSERT_FAIL(std::string_view, v, ref->Read(r, s1));
      EXPECT_EQ(v, "alpha");
    }
    ASSERT_SUCCESS(r.Abort());
  }
  const uint64_t hits_after = pm_->PredictiveTranslationHits();
  EXPECT_GT(hits_after, hits_before);

  // Disabled mode must not record predictive hits and must return identical
  // data.
  PageManager::SetPredictiveTranslationDisabledForTest(true);
  {
    auto r = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, ref, pm_->GetPage(pid1, /*shared=*/true));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, v, ref->Read(r, s1));
    EXPECT_EQ(v, "alpha");
    ASSERT_SUCCESS(r.Abort());
  }
  EXPECT_EQ(pm_->PredictiveTranslationHits(), hits_after);
  PageManager::SetPredictiveTranslationDisabledForTest(false);

  // DestroyPage must invalidate the predicted slot immediately.
  {
    auto del = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, held, pm_->GetPage(pid1));
    ASSERT_SUCCESS(pm_->DestroyPage(del, held.get()));
    held.PageUnlock();
    ASSERT_SUCCESS(del.PreCommit());
  }
  EXPECT_EQ(pm_->GetPage(pid1, /*shared=*/true).GetStatus(),
            Status::kNotExists);

  // Eviction must invalidate the predicted slot and reload cleanly from disk.
  ASSERT_SUCCESS(pm_->EvictColdPagesForTest(0));
  {
    auto r = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(PageRef, reloaded,
                          pm_->GetPage(pid2, /*shared=*/true));
    ASSIGN_OR_ASSERT_FAIL(std::string_view, v, reloaded->Read(r, s2));
    EXPECT_EQ(v, "beta");
    ASSERT_SUCCESS(r.Abort());
  }

  // DropAllState clears predicted slots without leaving dangling pointers.
  pm_->DropAllState();
  EXPECT_EQ(pm_->GetPage(pid2, /*shared=*/true).GetStatus(),
            Status::kNotExists);
}

TEST_F(PredictiveTranslationTest,
       PredictedSlotDoesNotBreakLoadFuzzyCheckpointQuiescence) {
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, p1,
                        pm_->AllocateNewPage(setup, PageType::kRowPage));
  const page_id_t pid = p1->PageID();
  ASSIGN_OR_ASSERT_FAIL(slot_t, slot, p1->Insert(setup, "persisted"));
  p1.PageUnlock();
  ASSERT_SUCCESS(setup.PreCommit());
  ASSERT_SUCCESS(pm_->WriteFuzzyCheckpoint(logger_->BufferedLSN()));
  const uint64_t hits_before = pm_->PredictiveTranslationHits();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, ref1, pm_->GetPage(pid, /*shared=*/true));
  }
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, ref2, pm_->GetPage(pid, /*shared=*/true));
  }
  ASSERT_GT(pm_->PredictiveTranslationHits(), hits_before);

  const Status load_status = pm_->LoadFuzzyCheckpoint(nullptr);

  EXPECT_EQ(load_status, Status::kSuccess);
  auto reader = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, reloaded, pm_->GetPage(pid, /*shared=*/true));
  ASSIGN_OR_ASSERT_FAIL(std::string_view, value, reloaded->Read(reader, slot));
  EXPECT_EQ(value, "persisted");
  reloaded.PageUnlock();
  ASSERT_SUCCESS(reader.Abort());

  auto aborted = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(PageRef, temp_page,
                        pm_->AllocateNewPage(aborted, PageType::kRowPage));
  const page_id_t temp_pid = temp_page->PageID();
  temp_page.PageUnlock();
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, warm1,
                          pm_->GetPage(temp_pid, /*shared=*/true));
  }
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, warm2,
                          pm_->GetPage(temp_pid, /*shared=*/true));
  }
  ASSERT_SUCCESS(aborted.Abort());
  EXPECT_EQ(pm_->GetPage(temp_pid, /*shared=*/true).GetStatus(),
            Status::kNotExists);
  EXPECT_EQ(pm_->LoadFuzzyCheckpoint(nullptr), Status::kSuccess);
}

TEST_F(PredictiveTranslationTest, MicrobenchmarkHotLookup) {
  constexpr size_t kTotalPages = 8192;
  constexpr size_t kHotPages = 4096;
  constexpr size_t kBatchSize = 512;
  constexpr size_t kLookups = 500000;

  pm_->SetBufferPoolLimitBytesForTest(size_t{256} << 20);
  std::vector<page_id_t> pids;
  pids.reserve(kTotalPages);

  for (size_t base = 0; base < kTotalPages; base += kBatchSize) {
    auto txn = tm_->Begin();
    for (size_t i = 0; i < kBatchSize; ++i) {
      ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                            pm_->AllocateNewPage(txn, PageType::kRowPage));
      pids.push_back(page->PageID());
      page.PageUnlock();
    }
    ASSERT_SUCCESS(txn.PreCommit());
  }

  auto run_workload = [&](bool disable_predictive,
                          uint64_t* checksum_out) -> double {
    PageManager::SetPredictiveTranslationDisabledForTest(disable_predictive);
    // Warm up slots.
    for (size_t i = 0; i < kHotPages; ++i) {
      auto ref = pm_->GetPage(pids[i], /*shared=*/true);
      EXPECT_TRUE(ref.HasValue());
    }
    uint64_t state = 0x9e3779b97f4a7c15ULL;
    uint64_t checksum = 0;
    const auto t0 = std::chrono::steady_clock::now();
    for (size_t i = 0; i < kLookups; ++i) {
      state = (state * 6364136223846793005ULL) + 1442695040888963407ULL;
      const auto idx = static_cast<size_t>((state >> 32) & (kHotPages - 1));
      auto ref = pm_->GetPage(pids[idx], /*shared=*/true);
      checksum += ref.Value()->PageID();
    }
    const auto t1 = std::chrono::steady_clock::now();
    *checksum_out = checksum;
    return std::chrono::duration<double, std::milli>(t1 - t0).count();
  };

  uint64_t baseline_sum = 0;
  uint64_t predictive_sum = 0;
  const double baseline_ms = run_workload(true, &baseline_sum);
  const uint64_t hits_before = pm_->PredictiveTranslationHits();
  const double predictive_ms = run_workload(false, &predictive_sum);
  const uint64_t hits_delta = pm_->PredictiveTranslationHits() - hits_before;

  EXPECT_EQ(baseline_sum, predictive_sum);
  EXPECT_GT(hits_delta, kLookups / 2);

  std::cout << "[PREDICTIVE_BENCH] pages=" << kTotalPages
            << " lookups=" << kLookups << " baseline_ms=" << baseline_ms
            << " predictive_ms=" << predictive_ms
            << " speedup=" << (baseline_ms / predictive_ms)
            << "x hits=" << hits_delta << "\n";
}

}  // namespace
}  // namespace tinylamb
