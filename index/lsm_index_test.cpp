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

#include "index/lsm_index.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <memory>
#include <sstream>
#include <string>
#include <system_error>
#include <unordered_set>
#include <vector>

#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "gtest/gtest.h"
#include "index/hnsw_index.hpp"
#include "index/index.hpp"
#include "index/index_schema.hpp"
#include "page/page_manager.hpp"
#include "recovery/logger.hpp"
#include "recovery/recovery_manager.hpp"
#include "transaction/transaction.hpp"
#include "transaction/transaction_manager.hpp"
#include "type/row.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {

class LsmIndexTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prefix_ = "lsm_index_test-" + RandomString();
    Reopen();
  }

  void Reopen() {
    tm_.reset();
    rm_.reset();
    logger_.reset();
    pm_.reset();
    pm_ = PageManager::Create(prefix_ + ".db", 128, false).MoveValue();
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
      const std::string fname = entry.path().filename().string();
      // Compaction/eviction create <db>.lsm.<gen> and <db>.blocks.<gen>
      // files; remove them so parallel ctest runs do not accumulate debris.
      if (fname.starts_with(prefix_ + ".db.lsm.") ||
          fname.starts_with(prefix_ + ".db.blocks.")) {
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

TEST_F(LsmIndexTest, InsertReadUpdateDeleteAndRangeScan) {
  page_id_t root = 0;
  {
    Transaction txn = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(LsmIndex, idx, LsmIndex::Open(txn));
    root = idx.Root();
    EXPECT_GT(root, 0U);
    ASSERT_SUCCESS(idx.Insert(txn, "b", "val_b"));
    ASSERT_SUCCESS(idx.Insert(txn, "a", "val_a"));
    ASSERT_SUCCESS(idx.Insert(txn, "c", "val_c"));
    EXPECT_EQ(idx.Insert(txn, "b", "dup"), Status::kDuplicates);

    ASSIGN_OR_ASSERT_FAIL(std::string, v, idx.Read(txn, "b"));
    EXPECT_EQ(v, "val_b");
    ASSERT_SUCCESS(idx.Update(txn, "b", "val_b2"));
    ASSIGN_OR_ASSERT_FAIL(std::string, v2, idx.Read(txn, "b"));
    EXPECT_EQ(v2, "val_b2");

    std::vector<std::string> asc;
    for (LsmIndexIterator it = idx.Begin(txn, "", "", true); it.IsValid();
         ++it) {
      asc.push_back(it.Key() + "=" + it.Value());
    }
    EXPECT_EQ(asc,
              (std::vector<std::string>{"a=val_a", "b=val_b2", "c=val_c"}));

    std::vector<std::string> desc;
    for (LsmIndexIterator it = idx.Begin(txn, "", "", false); it.IsValid();
         --it) {
      desc.push_back(it.Key() + "=" + it.Value());
    }
    EXPECT_EQ(desc,
              (std::vector<std::string>{"c=val_c", "b=val_b2", "a=val_a"}));

    ASSERT_SUCCESS(idx.Delete(txn, "b"));
    EXPECT_EQ(idx.Read(txn, "b").GetStatus(), Status::kNotExists);
    ASSERT_SUCCESS(txn.PreCommit());
  }

  Reopen();
  {
    Transaction txn = tm_->Begin();
    LsmIndex idx(root);
    ASSIGN_OR_ASSERT_FAIL(std::string, va, idx.Read(txn, "a"));
    EXPECT_EQ(va, "val_a");
    EXPECT_EQ(idx.Read(txn, "b").GetStatus(), Status::kNotExists);
    ASSIGN_OR_ASSERT_FAIL(std::string, vc, idx.Read(txn, "c"));
    EXPECT_EQ(vc, "val_c");
    ASSERT_SUCCESS(txn.PreCommit());
  }
}

TEST_F(LsmIndexTest, UnboundedKeyAndValueSizes) {
  Transaction txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(LsmIndex, idx, LsmIndex::Open(txn));

  // 64 KiB keys and 256 KiB values -- far beyond any fixed-page B+Tree limit.
  const std::string huge_key_1 = std::string(65536, 'k') + "_1";
  const std::string huge_key_2 = std::string(65536, 'k') + "_2";
  const std::string huge_val_1(262144, 'v');
  const std::string huge_val_2(262144, 'w');

  ASSERT_SUCCESS(idx.Insert(txn, huge_key_2, huge_val_2));
  ASSERT_SUCCESS(idx.Insert(txn, huge_key_1, huge_val_1));

  ASSIGN_OR_ASSERT_FAIL(std::string, r1, idx.Read(txn, huge_key_1));
  EXPECT_EQ(r1, huge_val_1);
  ASSIGN_OR_ASSERT_FAIL(std::string, r2, idx.Read(txn, huge_key_2));
  EXPECT_EQ(r2, huge_val_2);

  LsmIndexIterator it = idx.Begin(txn);
  ASSERT_TRUE(it.IsValid());
  EXPECT_EQ(it.Key(), huge_key_1);
  EXPECT_EQ(it.Value(), huge_val_1);
  ++it;
  ASSERT_TRUE(it.IsValid());
  EXPECT_EQ(it.Key(), huge_key_2);
  EXPECT_EQ(it.Value(), huge_val_2);
  ++it;
  EXPECT_FALSE(it.IsValid());

  ASSERT_SUCCESS(txn.PreCommit());
}

TEST_F(LsmIndexTest, MemTableFlushAndCompactionWithPartitionBoundaries) {
  Transaction txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(LsmIndex, idx, LsmIndex::Open(txn));

  // Insert 5000 keys to trigger MemTable flushes into immutable sorted runs.
  for (int i = 0; i < 5000; ++i) {
    std::array<char, 16> buf{};
    ASSERT_GT(std::snprintf(buf.data(), buf.size(), "key_%05d", i), 0);
    ASSERT_SUCCESS(idx.Insert(txn, buf.data(), "val_" + std::to_string(i)));
  }

  ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, boundaries,
                        idx.ScanPartitionBoundaries(txn, "", "", 1));
  EXPECT_GE(boundaries.size(), 4U);
  for (size_t i = 1; i < boundaries.size(); ++i) {
    EXPECT_LT(boundaries[i - 1], boundaries[i]);
  }

  ASSERT_SUCCESS(txn.PreCommit());
}

TEST_F(LsmIndexTest, PartitionBoundariesPropagateScanFailure) {
  pm_->SetBufferPoolLimitBytesForTest(1U << 20);
  auto writer = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(LsmIndex, idx, LsmIndex::Open(writer));
  for (int i = 0; i < 1000; ++i) {
    ASSERT_SUCCESS(
        idx.Insert(writer, "key" + std::to_string(i), std::string(256, 'x')));
  }
  ASSERT_SUCCESS(writer.PreCommit());
  pm_->FlushLsmBuffersForTest(idx.Root());
  bool truncated_lsm = false;
  for (const auto& entry : std::filesystem::directory_iterator(".")) {
    const std::string fname = entry.path().filename().string();
    if (fname.starts_with(prefix_ + ".db.lsm.")) {
      std::filesystem::resize_file(entry.path(), 0);
      truncated_lsm = true;
    }
  }
  ASSERT_TRUE(truncated_lsm);

  auto reader = tm_->Begin();
  auto boundaries = idx.ScanPartitionBoundaries(reader, "", "", 1);
  EXPECT_EQ(boundaries.GetStatus(), Status::kCorrupt);
  ASSERT_SUCCESS(reader.Abort());
}

TEST_F(LsmIndexTest, AbortRevertsUncommittedMutations) {
  page_id_t root = 0;
  {
    Transaction txn = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(LsmIndex, idx, LsmIndex::Open(txn));
    root = idx.Root();
    ASSERT_SUCCESS(idx.Insert(txn, "keep", "v1"));
    ASSERT_SUCCESS(txn.PreCommit());
  }
  {
    Transaction txn = tm_->Begin();
    LsmIndex idx(root);
    ASSERT_SUCCESS(idx.Update(txn, "keep", "v2"));
    ASSERT_SUCCESS(idx.Insert(txn, "temp", "v_temp"));
    ASSERT_SUCCESS(txn.Abort());
  }
  {
    Transaction txn = tm_->Begin();
    LsmIndex idx(root);
    ASSIGN_OR_ASSERT_FAIL(std::string, v, idx.Read(txn, "keep"));
    EXPECT_EQ(v, "v1");
    EXPECT_EQ(idx.Read(txn, "temp").GetStatus(), Status::kNotExists);
    std::ostringstream oss;
    idx.Dump(oss, 2);
    EXPECT_NE(oss.str().find("LsmIndex"), std::string::npos);
    auto it = idx.Begin(txn);
    ASSERT_TRUE(it.IsValid());
    EXPECT_EQ(it.Key(), "keep");
    EXPECT_EQ(it.Value(), "v1");
    ++it;
    EXPECT_FALSE(it.IsValid());
    ASSERT_SUCCESS(txn.PreCommit());
  }
}

TEST_F(LsmIndexTest, AuditForeignUpdateCannotReplaceCommittedRangeValue) {
  auto setup = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(LsmIndex, index, LsmIndex::Open(setup));
  ASSERT_SUCCESS(index.Insert(setup, "key", "committed"));
  ASSERT_SUCCESS(setup.PreCommit());
  auto writer = tm_->Begin();
  ASSERT_SUCCESS(index.Update(writer, "key", "pending"));
  auto reader = tm_->Begin();
  auto scan = index.Begin(reader, "key", "key");
  ASSERT_TRUE(scan.IsValid());
  scan.EnableStableLeafCache();
  EXPECT_EQ(scan.Value(), "committed");
  auto own = index.Begin(writer, "key", "key");
  own.EnableStableLeafCache();
  EXPECT_EQ(own.Value(), "pending");
  ASSERT_SUCCESS(writer.Abort());
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(LsmIndexTest, ReadVisibleEmptyKeyDoesNotReturnFirstEntry) {
  auto txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(LsmIndex, index, LsmIndex::Open(txn));
  ASSERT_SUCCESS(index.Insert(txn, "alpha", "v1"));
  ASSERT_SUCCESS(index.Insert(txn, "beta", "v2"));
  // Empty key was never inserted; ReadVisible must not fall through to the
  // unbounded LsmScanRange prefix and return "v1".
  EXPECT_EQ(index.ReadVisible(txn, "").GetStatus(), Status::kNotExists);
  ASSERT_SUCCESS(index.Insert(txn, "", "empty_val"));
  ASSIGN_OR_ASSERT_FAIL(std::string, got, index.ReadVisible(txn, ""));
  EXPECT_EQ(got, "empty_val");
  ASSERT_SUCCESS(index.Delete(txn, ""));
  EXPECT_EQ(index.ReadVisible(txn, "").GetStatus(), Status::kNotExists);
  ASSERT_SUCCESS(txn.PreCommit());
}

TEST_F(LsmIndexTest, CursorNavigationSeekBeforeStreamAndDestroy) {
  auto txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(LsmIndex, index, LsmIndex::Open(txn));
  for (int i = 0; i < 10; ++i) {
    ASSERT_SUCCESS(
        index.Insert(txn, "k" + std::to_string(i), "v" + std::to_string(i)));
  }

  auto desc = index.Begin(txn, "k0", "k9", /*ascending=*/false);
  ASSERT_TRUE(desc.IsValid());
  std::ostringstream oss_valid;
  oss_valid << desc;
  EXPECT_NE(oss_valid.str().find("LsmIndexIterator"), std::string::npos);
  EXPECT_TRUE(desc.SeekBefore("k5"));
  EXPECT_EQ(desc.Key(), "k4");
  --desc;
  EXPECT_EQ(desc.Key(), "k3");
  EXPECT_FALSE(desc.SeekBefore("k0"));
  EXPECT_FALSE(desc.IsValid());

  auto moved_it = std::move(desc);
  EXPECT_FALSE(moved_it.IsValid());
  std::ostringstream oss_invalid;
  oss_invalid << moved_it;
  EXPECT_EQ(oss_invalid.str(), "<invalid LsmIndexIterator>");

  auto asc = index.Begin(txn, "k0", "k9", /*ascending=*/true);
  ASSERT_TRUE(asc.IsValid());
  ++asc;
  EXPECT_EQ(asc.Key(), "k1");
  --asc;
  EXPECT_EQ(asc.Key(), "k0");
  --asc;
  EXPECT_FALSE(asc.IsValid());
  asc.Clear();
  EXPECT_EQ(asc.Key(), "");
  EXPECT_EQ(asc.Value(), "");

  ASSERT_SUCCESS(index.Destroy(txn));
  ASSERT_SUCCESS(txn.PreCommit());
}

TEST_F(LsmIndexTest, IndexAndIndexSchemaMetadataOperations) {
  IndexSchema schema("idx_meta", {0, 2}, {1, 2, 1, 3},
                     IndexMode::kVersionedUnique);
  schema.NormalizeInclude();
  EXPECT_EQ(schema.include_, (std::vector<slot_t>{1, 3}));

  Index idx("idx_meta", {0, 2}, 42, {1, 2, 1, 3}, IndexMode::kVersionedUnique);
  idx.sc_.NormalizeInclude();
  EXPECT_EQ(idx.CoveredColumns(), (std::unordered_set<slot_t>{0, 1, 2, 3}));

  std::ostringstream oss_idx;
  oss_idx << idx;
  EXPECT_NE(oss_idx.str().find("VersionedUnique"), std::string::npos);
  EXPECT_NE(oss_idx.str().find("Include: {1, 3}"), std::string::npos);
  EXPECT_NE(oss_idx.str().find("Root: 42"), std::string::npos);

  const Value arr = Value::Array({Value(10), Value(), Value(20)}, "INT64");
  const Row row({Value("alpha_beta_gamma"), Value(int64_t{7}), arr});
  const std::string key = idx.GenerateKey(row);
  EXPECT_FALSE(key.empty());

  IndexSchema missing_col_schema("idx_missing", {0, 99}, {},
                                 IndexMode::kNonUnique);
  EXPECT_FALSE(missing_col_schema.GenerateKey(row).empty());

  std::stringstream ss;
  Encoder enc(ss);
  enc << idx;
  Decoder dec(ss);
  Index decoded_idx;
  dec >> decoded_idx;
  EXPECT_FALSE(dec.Failed());
  EXPECT_EQ(decoded_idx.pid_, 42U);

  std::ostringstream oss_bad_mode;
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  oss_bad_mode << static_cast<IndexMode>(99);
  EXPECT_EQ(oss_bad_mode.str(), "Invalid(99)");
}

TEST_F(LsmIndexTest,
       ScanPartitionBoundariesHandlesHugeLeavesPerPartitionWithoutTrap) {
  auto txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(LsmIndex, index, LsmIndex::Open(txn));

  const size_t wrap_leaves = size_t{1} << 57;
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<std::string>, empty_bounds,
      index.ScanPartitionBoundaries(txn, "", "", wrap_leaves));
  EXPECT_TRUE(empty_bounds.empty());

  ASSERT_SUCCESS(index.Insert(txn, "a", "1"));
  ASSERT_SUCCESS(index.Insert(txn, "b", "2"));

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<std::string>, nonempty_bounds,
      index.ScanPartitionBoundaries(txn, "", "", wrap_leaves));
  EXPECT_TRUE(nonempty_bounds.empty());

  ASSERT_SUCCESS(txn.PreCommit());
}

TEST_F(LsmIndexTest, MovedFromLsmIndexIteratorIsInvalid) {
  auto txn = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(LsmIndex, index, LsmIndex::Open(txn));
  ASSERT_SUCCESS(index.Insert(txn, "k1", "v1"));
  ASSERT_SUCCESS(index.Insert(txn, "k2", "v2"));

  LsmIndexIterator src = index.Begin(txn, "k0", "k9", /*ascending=*/false);
  ASSERT_TRUE(src.IsValid());

  LsmIndexIterator dst(std::move(src));

  // These operations are part of the documented moved-from contract.
  // NOLINTBEGIN(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
  EXPECT_FALSE(src.IsValid());
  EXPECT_EQ(src.GetStatus(), Status::kSuccess);
  EXPECT_TRUE(src.Key().empty());
  EXPECT_TRUE(src.Value().empty());
  // NOLINTEND(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
  EXPECT_TRUE(dst.IsValid());
  EXPECT_EQ(dst.Key(), "k2");

  LsmIndexIterator dst2;
  dst2 = std::move(dst);

  // NOLINTBEGIN(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
  EXPECT_FALSE(dst.IsValid());
  EXPECT_EQ(dst.GetStatus(), Status::kSuccess);
  EXPECT_TRUE(dst.Key().empty());
  EXPECT_TRUE(dst.Value().empty());
  // NOLINTEND(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
  EXPECT_TRUE(dst2.IsValid());
  EXPECT_EQ(dst2.Key(), "k2");

  ASSERT_SUCCESS(txn.PreCommit());
}

TEST(HnswIndexTest, RejectsZeroNormAndDuplicatePositionsOnBuildAndDeserialize) {
  std::string v1;
  std::string v2;
  ASSERT_SUCCESS(EncodeVectorPayload(std::vector<float>{1.0F, 0.0F}, &v1));
  ASSERT_SUCCESS(EncodeVectorPayload(std::vector<float>{0.0F, 1.0F}, &v2));
  const std::vector<std::pair<RowPosition, std::string>> dup_rows = {
      {RowPosition(1, 0), v1},
      {RowPosition(1, 0), v2},
  };

  auto dup_built = HnswIndex::Build(2, dup_rows);

  EXPECT_FALSE(dup_built.HasValue());
  EXPECT_EQ(dup_built.GetStatus().GetCode(), StatusCode::kInvalidArgument);

  const std::vector<std::pair<RowPosition, std::string>> good_rows = {
      {RowPosition(1, 0), v1},
      {RowPosition(1, 1), v2},
  };
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<HnswIndex>, graph,
                        HnswIndex::Build(2, good_rows));
  std::string blob;
  EXPECT_EQ(graph->Search(v1, 1, 10, {}, nullptr), Status::kInvalidArgument);
  ASSERT_SUCCESS(graph->Serialize(&blob));

  // Header size: magic(4) + version(4) + dim(2) + m(2) + ef_c(2) + ef_s(2) +
  // seed(8) + entry(4) + max_lvl(4) + count(4) = 36 bytes.
  // Node 0 starts at offset 36: page_id(8) + slot(2) + vec[0](4) + vec[1](4).
  constexpr size_t kHeaderSize = 36;
  constexpr size_t kNode0VecOff =
      kHeaderSize + sizeof(page_id_t) + sizeof(slot_t);

  std::string zero_blob = blob;
  const auto tiny_bits = std::bit_cast<uint32_t>(1e-30F);
  const auto zero_bits = std::bit_cast<uint32_t>(0.0F);
  std::memcpy(zero_blob.data() + kNode0VecOff, &tiny_bits, sizeof(uint32_t));
  std::memcpy(zero_blob.data() + kNode0VecOff + sizeof(uint32_t), &zero_bits,
              sizeof(uint32_t));

  auto zero_res = HnswIndex::Deserialize(zero_blob);

  EXPECT_FALSE(zero_res.HasValue());
  EXPECT_EQ(zero_res.GetStatus().GetCode(), StatusCode::kCorrupt);

  // Locate node 1 header right after node 0's neighbor list and patch its
  // RowPosition to duplicate node 0's (1, 0).
  size_t off = kNode0VecOff + (2 * sizeof(uint32_t));
  uint32_t nlayers = 0;
  std::memcpy(&nlayers, blob.data() + off, sizeof(uint32_t));
  off += sizeof(uint32_t);
  for (uint32_t l = 0; l < nlayers; ++l) {
    uint32_t deg = 0;
    std::memcpy(&deg, blob.data() + off, sizeof(uint32_t));
    off += sizeof(uint32_t) + (static_cast<size_t>(deg) * sizeof(uint32_t));
  }
  std::string dup_pos_blob = blob;
  std::memcpy(dup_pos_blob.data() + off, blob.data() + kHeaderSize,
              sizeof(page_id_t) + sizeof(slot_t));

  auto dup_res = HnswIndex::Deserialize(dup_pos_blob);

  EXPECT_FALSE(dup_res.HasValue());
  EXPECT_EQ(dup_res.GetStatus().GetCode(), StatusCode::kCorrupt);
}

TEST_F(LsmIndexTest,
       BoundedMemoryDescendingAndAscendingStreamingWithUncommitted) {
  constexpr int kTotalKeys = 4000;
  auto make_key = [](int i) {
    std::array<char, 16> buf{};
    std::snprintf(buf.data(), buf.size(), "k_%05d", i);
    return std::string(buf.data());
  };

  page_id_t root = 0;
  {
    Transaction setup = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(LsmIndex, idx, LsmIndex::Open(setup));
    root = idx.Root();
    for (int i = 0; i < kTotalKeys; ++i) {
      ASSERT_SUCCESS(idx.Insert(setup, make_key(i), "v_" + std::to_string(i)));
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  pm_->FlushLsmBuffersForTest(root);

  LsmIndex idx(root);
  Transaction writer = tm_->Begin();
  ASSERT_SUCCESS(idx.Update(writer, make_key(kTotalKeys - 1), "updated_top"));
  ASSERT_SUCCESS(idx.Delete(writer, make_key(kTotalKeys - 2)));
  ASSERT_SUCCESS(idx.Insert(writer, "k_99999", "uncommitted_max"));
  ASSERT_SUCCESS(idx.Delete(writer, make_key(100)));

  Transaction reader = tm_->Begin();

  LsmIndexIterator desc_limit1 = idx.Begin(reader, "", "", /*ascending=*/false);
  ASSERT_TRUE(desc_limit1.IsValid());
  EXPECT_EQ(desc_limit1.Key(), make_key(kTotalKeys - 1));
  EXPECT_EQ(desc_limit1.Value(), "v_" + std::to_string(kTotalKeys - 1));
  EXPECT_EQ(desc_limit1.BufferedEntriesForTest(), 1U);

  LsmIndexIterator writer_limit1 =
      idx.Begin(writer, "", "", /*ascending=*/false);
  ASSERT_TRUE(writer_limit1.IsValid());
  EXPECT_EQ(writer_limit1.Key(), "k_99999");
  EXPECT_EQ(writer_limit1.Value(), "uncommitted_max");
  EXPECT_EQ(writer_limit1.BufferedEntriesForTest(), 1U);

  size_t desc_count = 0;
  size_t max_desc_window = 0;
  std::string prev_key;
  for (LsmIndexIterator it = idx.Begin(reader, "", "", /*ascending=*/false);
       it.IsValid(); --it) {
    const std::string cur = it.Key();
    if (desc_count > 0) {
      ASSERT_LT(cur, prev_key);
    }
    prev_key = cur;
    max_desc_window = std::max(max_desc_window, it.BufferedEntriesForTest());
    ++desc_count;
  }

  EXPECT_EQ(desc_count, static_cast<size_t>(kTotalKeys));
  EXPECT_LE(max_desc_window, LsmIndexIterator::kMaxWindowEntries);

  LsmIndexIterator writer_desc =
      idx.Begin(writer, make_key(98), make_key(102), /*ascending=*/false);
  std::vector<std::string> writer_range;
  while (writer_desc.IsValid()) {
    writer_range.push_back(writer_desc.Key());
    --writer_desc;
  }

  EXPECT_EQ(writer_range,
            (std::vector<std::string>{make_key(102), make_key(101),
                                      make_key(99), make_key(98)}));

  LsmIndexIterator seek_it = idx.Begin(reader, "", "", /*ascending=*/false);
  ASSERT_TRUE(seek_it.SeekBefore(make_key(2500)));
  EXPECT_EQ(seek_it.Key(), make_key(2499));
  EXPECT_EQ(seek_it.BufferedEntriesForTest(), 1U);
  --seek_it;
  ASSERT_TRUE(seek_it.IsValid());
  EXPECT_EQ(seek_it.Key(), make_key(2498));
  ++seek_it;
  ASSERT_TRUE(seek_it.IsValid());
  EXPECT_EQ(seek_it.Key(), make_key(2499));

  size_t asc_count = 0;
  size_t max_asc_window = 0;
  LsmIndexIterator asc = idx.Begin(reader, "", "", /*ascending=*/true);
  for (; asc.IsValid(); ++asc) {
    if (asc_count == 120) {
      // Step backward past the 64-entry window to exercise bounded rewind.
      for (int back = 0; back < 70; ++back) {
        --asc;
        ASSERT_TRUE(asc.IsValid());
      }
      EXPECT_EQ(asc.Key(), make_key(50));
      for (int fwd = 0; fwd < 70; ++fwd) {
        ++asc;
        ASSERT_TRUE(asc.IsValid());
      }
      EXPECT_EQ(asc.Key(), make_key(120));
    }
    max_asc_window = std::max(max_asc_window, asc.BufferedEntriesForTest());
    ++asc_count;
  }

  EXPECT_EQ(asc_count, static_cast<size_t>(kTotalKeys));
  EXPECT_LE(max_asc_window, LsmIndexIterator::kMaxWindowEntries + 70U);

  ASSERT_SUCCESS(writer.Abort());
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(LsmIndexTest, NonUniqueCompositeKeysTenThousandDuplicatesAndRollback) {
  constexpr int kDuplicates = 10000;
  const std::string hot_key = "dup_hot_key";
  const std::string neighbor_lo = "dup_hot";
  const std::string neighbor_nul = std::string("dup_hot_key") + '\0';
  const std::string neighbor_hi = "dup_hot_key_next";

  // Verify strict lexicographical order and round-trip across tricky byte keys.
  const std::vector<std::string> ordered_keys = {"",
                                                 std::string(1, '\0'),
                                                 std::string(2, '\0'),
                                                 "\x01",
                                                 "a",
                                                 std::string("a") + '\0',
                                                 "ab"};
  for (size_t i = 0; i < ordered_keys.size(); ++i) {
    const RowPosition pos(static_cast<page_id_t>(i + 1),
                          static_cast<slot_t>(i));
    const std::string enc = LsmIndex::EncodeNonUniqueKey(ordered_keys[i], pos);
    std::string dec_key;
    RowPosition dec_pos;
    ASSERT_TRUE(LsmIndex::DecodeNonUniqueKey(enc, &dec_key, &dec_pos));
    EXPECT_EQ(dec_key, ordered_keys[i]);
    EXPECT_EQ(dec_pos, pos);
    if (i > 0) {
      const std::string prev_enc = LsmIndex::EncodeNonUniqueKey(
          ordered_keys[i - 1],
          RowPosition(std::numeric_limits<page_id_t>::max(),
                      std::numeric_limits<slot_t>::max()));
      EXPECT_LT(prev_enc, enc);
    }
  }

  page_id_t root = 0;
  {
    Transaction txn = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(LsmIndex, idx, LsmIndex::Open(txn));
    root = idx.Root();
    ASSERT_SUCCESS(
        idx.InsertNonUnique(txn, neighbor_lo, RowPosition(1, 0), "lo"));
    ASSERT_SUCCESS(
        idx.InsertNonUnique(txn, neighbor_nul, RowPosition(1, 1), "nul"));
    ASSERT_SUCCESS(
        idx.InsertNonUnique(txn, neighbor_hi, RowPosition(1, 2), "hi"));
    for (int i = 0; i < kDuplicates; ++i) {
      const RowPosition pos(static_cast<page_id_t>(10 + (i / 100)),
                            static_cast<slot_t>(i % 100));
      ASSERT_SUCCESS(
          idx.InsertNonUnique(txn, hot_key, pos, "row_" + std::to_string(i)));
    }
    ASSERT_SUCCESS(txn.PreCommit());
  }
  pm_->FlushLsmBuffersForTest(root);

  // Stage and abort extra duplicates to confirm rollback leaves committed
  // duplicates untouched.
  {
    Transaction aborted = tm_->Begin();
    LsmIndex idx(root);
    for (int i = 0; i < 100; ++i) {
      ASSERT_SUCCESS(idx.InsertNonUnique(
          aborted, hot_key, RowPosition(9000, static_cast<slot_t>(i)), "tmp"));
    }
    ASSERT_SUCCESS(idx.DeleteNonUnique(aborted, hot_key, RowPosition(10, 1)));
    ASSERT_SUCCESS(aborted.Abort());
  }

  // Selectively delete all even duplicates (5,000 of 10,000) in O(log N) each.
  {
    Transaction del_txn = tm_->Begin();
    LsmIndex idx(root);
    for (int i = 0; i < kDuplicates; i += 2) {
      const RowPosition pos(static_cast<page_id_t>(10 + (i / 100)),
                            static_cast<slot_t>(i % 100));
      ASSERT_SUCCESS(idx.DeleteNonUnique(del_txn, hot_key, pos));
    }
    ASSERT_SUCCESS(del_txn.PreCommit());
  }

  // Verify point lookup, forward scan, reverse scan, and bounded window.
  {
    Transaction txn = tm_->Begin();
    LsmIndex idx(root);
    EXPECT_EQ(idx.ReadNonUnique(txn, hot_key, RowPosition(10, 0)).GetStatus(),
              Status::kNotExists);
    ASSIGN_OR_ASSERT_FAIL(std::string, kept_val,
                          idx.ReadNonUnique(txn, hot_key, RowPosition(10, 1)));
    EXPECT_EQ(kept_val, "row_1");
    EXPECT_EQ(idx.ReadNonUnique(txn, hot_key, RowPosition(9000, 0)).GetStatus(),
              Status::kNotExists);

    size_t fwd_count = 0;
    size_t max_fwd_window = 0;
    RowPosition prev_pos;
    for (LsmIndexIterator it =
             idx.BeginNonUniqueKey(txn, hot_key, /*ascending=*/true);
         it.IsValid(); ++it) {
      std::string k;
      RowPosition p;
      ASSERT_TRUE(it.DecodeCompositeKey(&k, &p));
      ASSERT_EQ(k, hot_key);
      if (fwd_count > 0) {
        ASSERT_LT(std::tie(prev_pos.page_id, prev_pos.slot),
                  std::tie(p.page_id, p.slot));
      }
      prev_pos = p;
      max_fwd_window = std::max(max_fwd_window, it.BufferedEntriesForTest());
      ++fwd_count;
    }

    EXPECT_EQ(fwd_count, static_cast<size_t>(kDuplicates / 2));
    EXPECT_LE(max_fwd_window, LsmIndexIterator::kMaxWindowEntries);

    size_t rev_count = 0;
    size_t max_rev_window = 0;
    for (LsmIndexIterator it =
             idx.BeginNonUniqueKey(txn, hot_key, /*ascending=*/false);
         it.IsValid(); --it) {
      std::string k;
      RowPosition p;
      ASSERT_TRUE(it.DecodeCompositeKey(&k, &p));
      ASSERT_EQ(k, hot_key);
      if (rev_count > 0) {
        ASSERT_LT(std::tie(p.page_id, p.slot),
                  std::tie(prev_pos.page_id, prev_pos.slot));
      }
      prev_pos = p;
      max_rev_window = std::max(max_rev_window, it.BufferedEntriesForTest());
      ++rev_count;
    }

    EXPECT_EQ(rev_count, static_cast<size_t>(kDuplicates / 2));
    EXPECT_LE(max_rev_window, LsmIndexIterator::kMaxWindowEntries);
    ASSERT_SUCCESS(txn.PreCommit());
  }

  ASSERT_SUCCESS(logger_->WaitForDurable(logger_->BufferedLSN()));
  Reopen();
  {
    Transaction txn = tm_->Begin();
    LsmIndex idx(root);
    size_t recovered_count = 0;
    for (LsmIndexIterator it =
             idx.BeginNonUniqueKey(txn, hot_key, /*ascending=*/true);
         it.IsValid(); ++it) {
      ++recovered_count;
    }

    EXPECT_EQ(recovered_count, static_cast<size_t>(kDuplicates / 2));
    ASSIGN_OR_ASSERT_FAIL(
        std::string, nul_val,
        idx.ReadNonUnique(txn, neighbor_nul, RowPosition(1, 1)));
    EXPECT_EQ(nul_val, "nul");
    ASSERT_SUCCESS(txn.PreCommit());
  }
}

class ScopedStorageLimit {
 public:
  explicit ScopedStorageLimit(size_t limit) noexcept {
    ProcessMemoryBudget::Global().SetStoragePoolLimitForTest(limit);
  }
  ~ScopedStorageLimit() {
    ProcessMemoryBudget::Global().SetStoragePoolLimitForTest(0);
  }
};

std::vector<std::pair<RowPosition, std::string>> MakeTestHnswRows(
    size_t count, uint16_t dim) {
  std::vector<std::pair<RowPosition, std::string>> rows;
  rows.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    std::vector<float> vec(dim, 0.0F);
    const float angle = static_cast<float>(i) * 0.13F;
    vec[0] = std::cos(angle);
    vec[1] = std::sin(angle);
    for (uint16_t d = 2; d < dim; ++d) {
      vec[d] = 0.1F * static_cast<float>((i + d) % 7 + 1);
    }
    std::string payload;
    EXPECT_EQ(EncodeVectorPayload(vec, &payload), Status::kSuccess);
    rows.emplace_back(RowPosition(static_cast<page_id_t>((i / 50) + 1),
                                  static_cast<slot_t>(i % 50)),
                      std::move(payload));
  }
  return rows;
}

TEST_F(LsmIndexTest, AscendingDefaultLeafCacheIgnoresForeignUncommittedWrites) {
  page_id_t root = 0;
  {
    auto setup = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(LsmIndex, idx, LsmIndex::Open(setup));
    root = idx.Root();
    ASSERT_SUCCESS(idx.Insert(setup, "k1", "v1"));
    ASSERT_SUCCESS(idx.Insert(setup, "k2", "v2"));
    ASSERT_SUCCESS(setup.PreCommit());
  }
  pm_->FlushLsmBuffersForTest(root);
  {
    auto setup2 = tm_->Begin();
    LsmIndex idx(root);
    ASSERT_SUCCESS(idx.Insert(setup2, "k3", "v3"));
    ASSERT_SUCCESS(idx.Insert(setup2, "k4", "v4"));
    ASSERT_SUCCESS(setup2.PreCommit());
  }

  LsmIndex idx(root);
  auto writer = tm_->Begin();
  ASSERT_SUCCESS(idx.Update(writer, "k1", "uncommitted1"));
  ASSERT_SUCCESS(idx.Delete(writer, "k2"));
  ASSERT_SUCCESS(idx.Update(writer, "k4", "uncommitted4"));

  auto reader = tm_->Begin();
  auto asc = idx.Begin(reader, "", "", /*ascending=*/true);
  EXPECT_TRUE(asc.StableLeafCacheEnabled());
  ASSERT_SUCCESS(idx.Update(writer, "k3", "uncommitted3"));

  std::vector<std::pair<std::string, std::string>> asc_rows;
  while (asc.IsValid()) {
    asc_rows.emplace_back(std::string(asc.Key()), std::string(asc.Value()));
    ++asc;
  }
  EXPECT_EQ(asc_rows,
            (std::vector<std::pair<std::string, std::string>>{
                {"k1", "v1"}, {"k2", "v2"}, {"k3", "v3"}, {"k4", "v4"}}));

  auto desc = idx.Begin(reader, "", "", /*ascending=*/false);
  EXPECT_TRUE(desc.StableLeafCacheEnabled());
  std::vector<std::pair<std::string, std::string>> desc_rows;
  while (desc.IsValid()) {
    desc_rows.emplace_back(std::string(desc.Key()), std::string(desc.Value()));
    --desc;
  }
  std::reverse(desc_rows.begin(), desc_rows.end());
  EXPECT_EQ(desc_rows, asc_rows);

  auto resolve_head_scan = idx.Begin(reader, "", "", /*ascending=*/true);
  resolve_head_scan.DisableStableLeafCache();
  EXPECT_FALSE(resolve_head_scan.StableLeafCacheEnabled());

  ASSERT_SUCCESS(writer.Abort());
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST(HnswIndexTest, AccountsStorageMemoryBudgetAndRejectsTightLimit) {
  constexpr uint16_t kDim = 8;
  constexpr size_t kRows = 300;
  auto rows = MakeTestHnswRows(kRows, kDim);
  HnswParams params{.m = 8, .ef_construction = 32, .ef_search = 16, .seed = 77};
  auto& budget = ProcessMemoryBudget::Global();
  const size_t baseline = budget.StorageUsed();
  std::string serialized;

  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<HnswIndex>, graph,
                          HnswIndex::Build(kDim, rows, params));
    EXPECT_EQ(graph->NodeCount(), kRows);
    EXPECT_GT(graph->TrackedMemoryBytes(), 0U);
    EXPECT_GE(budget.StorageUsed(), baseline + graph->TrackedMemoryBytes());
    ASSERT_SUCCESS(graph->Serialize(&serialized));

    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<HnswIndex>, restored,
                          HnswIndex::Deserialize(serialized));
    EXPECT_GT(restored->TrackedMemoryBytes(), 0U);
    EXPECT_GE(budget.StorageUsed(), baseline + graph->TrackedMemoryBytes() +
                                        restored->TrackedMemoryBytes());
  }
  EXPECT_EQ(budget.StorageUsed(), baseline);

  {
    ScopedStorageLimit tight(baseline + 1024);
    auto build_fail = HnswIndex::Build(kDim, rows, params);
    EXPECT_EQ(build_fail.GetStatus(), StatusCode::kMemoryLimitExceeded);
    auto deser_fail = HnswIndex::Deserialize(serialized);
    EXPECT_EQ(deser_fail.GetStatus(), StatusCode::kMemoryLimitExceeded);
  }
  EXPECT_EQ(budget.StorageUsed(), baseline);
}

TEST(HnswIndexTest, ParallelBuildDeterminismAndConcurrentSearchSafety) {
  constexpr uint16_t kDim = 8;
  constexpr size_t kRows = 320;
  auto rows = MakeTestHnswRows(kRows, kDim);
  HnswParams params{
      .m = 8, .ef_construction = 32, .ef_search = 24, .seed = 123};

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<HnswIndex>, g1,
                        HnswIndex::Build(kDim, rows, params));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<HnswIndex>, g2,
                        HnswIndex::Build(kDim, rows, params));
  std::string b1;
  std::string b2;
  ASSERT_SUCCESS(g1->Serialize(&b1));
  ASSERT_SUCCESS(g2->Serialize(&b2));
  EXPECT_EQ(b1, b2);

  constexpr size_t kQueries = 16;
  std::vector<Status> statuses(kQueries, Status::kSuccess);
  std::vector<std::vector<HnswHit>> all_hits(kQueries);
  RunParallelTasks(kQueries, [&](size_t q) {
    const size_t target_idx = (q * 19) % kRows;
    statuses[q] = g1->Search(rows[target_idx].second, /*k=*/3, /*ef_search=*/32,
                             nullptr, &all_hits[q]);
  });

  for (size_t q = 0; q < kQueries; ++q) {
    ASSERT_SUCCESS(statuses[q]);
    ASSERT_FALSE(all_hits[q].empty());
    const size_t target_idx = (q * 19) % kRows;
    EXPECT_EQ(all_hits[q].front().pos, rows[target_idx].first);
  }
}

TEST_F(LsmIndexTest, IteratorValueHandlesLiveDeleteWithoutZeroSentinel) {
  page_id_t root = 0;
  {
    Transaction txn = tm_->Begin();
    ASSIGN_OR_ASSERT_FAIL(LsmIndex, idx, LsmIndex::Open(txn));
    root = idx.Root();
    ASSERT_SUCCESS(idx.Insert(txn, "k1", "val_k1"));
    ASSERT_SUCCESS(idx.Insert(txn, "k2", "val_k2"));
    ASSERT_SUCCESS(txn.PreCommit());
  }

  Transaction reader = tm_->Begin();
  ASSIGN_OR_ASSERT_FAIL(LsmIndex, idx, LsmIndex::Open(reader, root));
  auto it = idx.Begin(reader, "", "", /*ascending=*/true);
  it.DisableStableLeafCache();
  ASSERT_TRUE(it.IsValid());
  ASSERT_EQ(it.Key(), "k1");

  ASSERT_SUCCESS(idx.Delete(reader, "k1"));

  std::string live_val = "stale";
  bool vanished = false;
  EXPECT_FALSE(it.TryReadLiveValue(&live_val, &vanished));
  EXPECT_TRUE(vanished);
  EXPECT_TRUE(live_val.empty());
  EXPECT_TRUE(it.Value().empty());
  EXPECT_EQ(it.GetStatus(), Status::kSuccess);

  ++it;
  ASSERT_TRUE(it.IsValid());
  EXPECT_EQ(it.Key(), "k2");
  EXPECT_EQ(it.Value(), "val_k2");
  ASSERT_SUCCESS(reader.PreCommit());
}

}  // namespace
}  // namespace tinylamb
