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

#include "type/vector.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "index/hnsw_index.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/vector_statistics.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

std::string MakePayload(const std::vector<float>& elems) {
  std::string out;
  Status st = EncodeVectorPayload(elems, &out);
  EXPECT_EQ(st, Status::kSuccess);
  return out;
}

class VectorSqlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    db_name_ = "vector_test_" + RandomString();
    auto db_or = Database::Create(db_name_);
    ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
    db_ = std::move(db_or.Value());
  }

  void TearDown() override { db_.reset(); }

  StatusOr<std::vector<Row>> Exec(std::string_view sql) {
    auto ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    auto res = engine.Execute(ctx, sql);
    if (!res.HasValue()) {
      return res.GetStatus();
    }
    std::vector<Row> rows = res.Value().Collect();
    if (res.Value().GetStatus() != Status::kSuccess) {
      return res.Value().GetStatus();
    }
    Status commit = ctx.PreCommit();
    if (commit != Status::kSuccess) {
      return commit;
    }
    return rows;
  }

  std::string db_name_;
  std::unique_ptr<Database> db_;
};

TEST(VectorCodecTest, TextAndBinaryRoundTripAndValidation) {
  std::vector<float> orig = {1.0F, -0.0F,
                             std::numeric_limits<float>::denorm_min(), 3.25F};
  std::string payload;
  ASSERT_EQ(EncodeVectorPayload(orig, &payload), Status::kSuccess);

  uint16_t dim = 0;
  std::vector<float> decoded;
  ASSERT_EQ(DecodeVectorPayload(payload, &dim, &decoded), Status::kSuccess);
  ASSERT_EQ(dim, 4);
  for (size_t i = 0; i < orig.size(); ++i) {
    EXPECT_EQ(std::bit_cast<uint32_t>(decoded[i]),
              std::bit_cast<uint32_t>(orig[i]));
  }

  std::string wire;
  ASSERT_EQ(EncodeVectorPgBinary(payload, &wire), Status::kSuccess);
  EXPECT_EQ(wire.size(), 4 + (4 * sizeof(float)));

  std::string from_wire;
  ASSERT_EQ(DecodeVectorPgBinary(wire, 4, &from_wire), Status::kSuccess);
  EXPECT_EQ(from_wire, payload);

  std::string bad_unused = wire;
  bad_unused[3] = 1;
  std::string dummy;
  EXPECT_EQ(DecodeVectorPgBinary(bad_unused, 4, &dummy),
            Status::kInvalidArgument);

  std::string truncated = wire.substr(0, wire.size() - 1);
  EXPECT_EQ(DecodeVectorPgBinary(truncated, 4, &dummy),
            Status::kInvalidArgument);

  std::string parsed;
  ASSERT_EQ(ParseVectorText("[ 1.0 , -2.5 , 0.0 ]", 3, &parsed),
            Status::kSuccess);
  auto formatted = FormatVectorText(parsed);
  ASSERT_TRUE(formatted.HasValue());
  EXPECT_EQ(formatted.Value(), "[1,-2.5,0]");

  EXPECT_EQ(ParseVectorText("[]", std::nullopt, &dummy),
            Status::kInvalidArgument);
  EXPECT_EQ(ParseVectorText("[NaN, 1.0]", 2, &dummy), Status::kInvalidArgument);
  EXPECT_EQ(ParseVectorText("[Inf, 1.0]", 2, &dummy), Status::kInvalidArgument);
  EXPECT_EQ(ParseVectorText("[1e50, 1.0]", 2, &dummy),
            Status::kInvalidArgument);
  EXPECT_EQ(ParseVectorText("[1.0, 2.0]", 3, &dummy), Status::kInvalidArgument);
}

TEST(VectorCodecTest, CosineDistanceReferenceSemantics) {
  std::string vx = MakePayload({1.0F, 0.0F});
  std::string vy = MakePayload({0.0F, 1.0F});
  std::string vneg = MakePayload({-1.0F, 0.0F});
  std::string vzero = MakePayload({0.0F, 0.0F});
  std::string v3 = MakePayload({1.0F, 0.0F, 0.0F});

  auto d_same = VectorCosineDistance(vx, vx);
  ASSERT_TRUE(d_same.HasValue());
  EXPECT_NEAR(d_same.Value(), 0.0, 1e-12);

  auto d_orth = VectorCosineDistance(vx, vy);
  ASSERT_TRUE(d_orth.HasValue());
  EXPECT_NEAR(d_orth.Value(), 1.0, 1e-12);

  auto d_opp = VectorCosineDistance(vx, vneg);
  ASSERT_TRUE(d_opp.HasValue());
  EXPECT_NEAR(d_opp.Value(), 2.0, 1e-12);

  auto d_zero = VectorCosineDistance(vx, vzero);
  ASSERT_TRUE(d_zero.HasValue());
  EXPECT_TRUE(std::isnan(d_zero.Value()));

  auto d_mismatch = VectorCosineDistance(vx, v3);
  EXPECT_EQ(d_mismatch.GetStatus(), Status::kInvalidArgument);
}

TEST(SplitVectorBlockTest, LosslessReconstructionAndExactIntervalPruning) {
  constexpr uint16_t kDim = 32;
  auto rng = SeededTestRng(2026);
  std::normal_distribution<float> dist(0.0F, 1.0F);

  std::vector<std::string> storage;
  std::vector<std::optional<std::string_view>> rows;
  storage.reserve(64);
  rows.reserve(64);

  std::vector<float> special(kDim, 0.0F);
  special[0] = -0.0F;
  special[1] = std::numeric_limits<float>::denorm_min();
  special[2] = 1.0F;
  storage.push_back(MakePayload(special));

  storage.push_back(MakePayload(std::vector<float>(kDim, 0.0F)));

  for (int r = 2; r < 60; ++r) {
    std::vector<float> v(kDim);
    for (uint16_t d = 0; d < kDim; ++d) {
      v[d] = dist(rng);
    }
    storage.push_back(MakePayload(v));
  }

  rows.reserve(storage.size() + 1);
  for (const auto& s : storage) {
    rows.emplace_back(std::string_view(s));
  }
  rows.emplace_back(std::nullopt);

  auto block_or = SplitVectorBlock::Build(kDim, rows);
  ASSERT_TRUE(block_or.HasValue()) << block_or.GetStatus();
  const SplitVectorBlock& block = block_or.Value();
  EXPECT_FALSE(block.lo_all_zero);

  for (uint32_t i = 0; i < storage.size(); ++i) {
    std::string recon;
    ASSERT_EQ(block.ReconstructRow(i, &recon), Status::kSuccess);
    EXPECT_EQ(recon, storage[i]);
  }

  std::vector<float> q(kDim);
  for (uint16_t d = 0; d < kDim; ++d) {
    q[d] = dist(rng);
  }
  std::string q_payload = MakePayload(q);

  std::vector<double> exact_dists;
  exact_dists.reserve(storage.size());
  for (const auto& s : storage) {
    auto d = VectorCosineDistance(s, q_payload);
    ASSERT_TRUE(d.HasValue());
    exact_dists.push_back(d.Value());
  }

  std::vector<double> thresholds = {0.0, 0.5, 1.0, 1.5, 2.0};
  for (size_t i = 0; i < std::min<size_t>(10, exact_dists.size()); ++i) {
    if (!std::isnan(exact_dists[i])) {
      thresholds.push_back(std::nextafter(exact_dists[i], 0.0));
      thresholds.push_back(exact_dists[i]);
      thresholds.push_back(std::nextafter(exact_dists[i], 2.0));
    }
  }

  bool saw_pruning = false;
  for (double t : thresholds) {
    std::vector<uint32_t> expected;
    for (uint32_t i = 0; i < exact_dists.size(); ++i) {
      if (!std::isnan(exact_dists[i]) && exact_dists[i] <= t) {
        expected.push_back(i);
      }
    }

    std::vector<uint32_t> matched;
    SplitVectorScanStats stats;
    ASSERT_EQ(block.FilterRange(q, t, &matched, &stats), Status::kSuccess);
    EXPECT_EQ(matched, expected) << "threshold=" << t;
    if (stats.decided_by_hi_only > 0) {
      saw_pruning = true;
      EXPECT_LT(stats.lo_bytes_read, static_cast<uint64_t>(storage.size()) *
                                         kDim * sizeof(uint16_t));
    }
  }
  EXPECT_TRUE(saw_pruning);

  std::string bf16_exact = MakePayload({1.0F, 2.0F, -0.5F, 0.25F});
  std::vector<std::optional<std::string_view>> bf16_rows = {bf16_exact};
  auto bf16_block = SplitVectorBlock::Build(4, bf16_rows);
  ASSERT_TRUE(bf16_block.HasValue());
  EXPECT_TRUE(bf16_block.Value().lo_all_zero);
  EXPECT_TRUE(bf16_block.Value().lo_stream.empty());
  std::string bf16_recon;
  ASSERT_EQ(bf16_block.Value().ReconstructRow(0, &bf16_recon),
            Status::kSuccess);
  EXPECT_EQ(bf16_recon, bf16_exact);
}

TEST(VectorStatisticsTest, BudgetedEMeansBuildSerializeAndSelectivity) {
  constexpr uint16_t kDim = 16;
  auto rng = SeededTestRng(7);
  std::normal_distribution<float> noise(0.0F, 0.05F);

  std::vector<std::string> storage;
  std::vector<std::optional<std::string_view>> rows;
  for (int c = 0; c < 4; ++c) {
    for (int i = 0; i < 40; ++i) {
      std::vector<float> v(kDim, 0.0F);
      v[c] = 1.0F;
      for (uint16_t d = 0; d < kDim; ++d) {
        v[d] += noise(rng);
      }
      storage.push_back(MakePayload(v));
    }
  }
  storage.push_back(MakePayload(std::vector<float>(kDim, 0.0F)));

  rows.reserve(storage.size() + 2);
  for (const auto& s : storage) {
    rows.emplace_back(std::string_view(s));
  }
  rows.emplace_back(std::nullopt);
  rows.emplace_back(std::nullopt);

  auto stats_or = VectorColumnStatistics::BuildCentroidsFromSample(
      kDim, storage, VectorColumnStatistics::kDefaultByteBudget, 42);
  ASSERT_TRUE(stats_or.HasValue()) << stats_or.GetStatus();
  VectorColumnStatistics& stats = stats_or.Value();
  for (const auto& r : rows) {
    ASSERT_EQ(stats.AccumulateRow(r), Status::kSuccess);
  }
  for (const auto& r : rows) {
    ASSERT_EQ(stats.AccumulateHistogramRow(r), Status::kSuccess);
  }

  EXPECT_LE(stats.SerializedBytes(),
            VectorColumnStatistics::kDefaultByteBudget);
  EXPECT_EQ(stats.total_rows, rows.size());
  EXPECT_EQ(stats.null_count, 2);
  EXPECT_EQ(stats.zero_count, 1);
  EXPECT_FALSE(stats.centroids.empty());

  std::string serialized;
  ASSERT_EQ(stats.Serialize(&serialized), Status::kSuccess);
  EXPECT_EQ(serialized.size(), stats.SerializedBytes());

  auto roundtrip = VectorColumnStatistics::Deserialize(serialized);
  ASSERT_TRUE(roundtrip.HasValue()) << roundtrip.GetStatus();
  EXPECT_EQ(roundtrip.Value().total_rows, stats.total_rows);
  EXPECT_EQ(roundtrip.Value().null_count, stats.null_count);
  EXPECT_EQ(roundtrip.Value().zero_count, stats.zero_count);
  EXPECT_EQ(roundtrip.Value().centroids.size(), stats.centroids.size());

  std::vector<float> q(kDim, 0.0F);
  q[0] = 1.0F;
  double sel_tight = roundtrip.Value().EstimateCosineRangeSelectivity(q, 0.05);
  double sel_wide = roundtrip.Value().EstimateCosineRangeSelectivity(q, 1.5);
  EXPECT_GT(sel_tight, 0.05);
  EXPECT_LT(sel_tight, 0.6);
  EXPECT_GT(sel_wide, sel_tight);
}

TEST_F(VectorSqlTest, DdlInsertSelectCosineDistanceAndTypeSeparation) {
  ASSERT_TRUE(Exec("CREATE TABLE samples (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(Exec("INSERT INTO samples VALUES "
                   "(1, CAST([1.0, 0.0] AS VECTOR(2))), "
                   "(2, CAST('[0.0, 1.0]' AS VECTOR(2))), "
                   "(3, CAST([0.9, 0.1] AS VECTOR(2))), "
                   "(4, CAST([0.0, 0.0] AS VECTOR(2))), "
                   "(5, NULL)")
                  .HasValue());

  auto res = Exec(
      "SELECT id FROM samples "
      "WHERE COSINE_DISTANCE(v, CAST([1.0, 0.0] AS VECTOR(2))) <= 0.2 "
      "ORDER BY COSINE_DISTANCE(v, CAST([1.0, 0.0] AS VECTOR(2))), id "
      "LIMIT 5");
  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  ASSERT_EQ(res.Value().size(), 2);
  EXPECT_EQ(res.Value()[0][0].value.int_value, 1);
  EXPECT_EQ(res.Value()[1][0].value.int_value, 3);

  auto bad_dim = Exec(
      "INSERT INTO samples VALUES (6, CAST([1.0, 0.0, 0.0] AS VECTOR(3)))");
  EXPECT_FALSE(bad_dim.HasValue());

  auto bad_null_elem =
      Exec("INSERT INTO samples VALUES (7, CAST([1.0, NULL] AS VECTOR(2)))");
  EXPECT_FALSE(bad_null_elem.HasValue());

  ASSERT_TRUE(Exec("CREATE TABLE raw_bytes (id INT64, b BYTES)").HasValue());
  auto cross_type =
      Exec("INSERT INTO raw_bytes VALUES (1, CAST([1.0, 0.0] AS VECTOR(2)))");
  EXPECT_FALSE(cross_type.HasValue());
}

TEST_F(VectorSqlTest, LargeDimensionOutOfLineStorageCheckpointAndReopen) {
  ASSERT_TRUE(
      Exec("CREATE TABLE big_vecs (id INT64, v VECTOR(16000))").HasValue());

  std::vector<float> v1(16000, 0.0F);
  v1[0] = 1.0F;
  v1[15999] = 0.5F;
  std::vector<float> v2(16000, 0.0F);
  v2[1] = 1.0F;

  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "big_vecs");
    ASSERT_TRUE(tbl_or.HasValue());
    Row r1({Value(int64_t{1}), Value::VectorFromPayload(MakePayload(v1))});
    Row r2({Value(int64_t{2}), Value::VectorFromPayload(MakePayload(v2))});
    ASSERT_TRUE(tbl_or.Value().Insert(ctx.txn_, r1).HasValue());
    ASSERT_TRUE(tbl_or.Value().Insert(ctx.txn_, r2).HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  ASSERT_TRUE(db_->WriteCheckpoint().HasValue());
  db_.reset();

  auto reopened = Database::Create(db_name_);
  ASSERT_TRUE(reopened.HasValue()) << reopened.GetStatus();
  db_ = std::move(reopened.Value());

  auto ctx = db_->BeginContext();
  auto tbl_or = db_->GetTable(ctx, "big_vecs");
  ASSERT_TRUE(tbl_or.HasValue());
  auto scan = tbl_or.Value().BeginFullScan(ctx.txn_);

  std::vector<Row> fetched;
  while (scan.IsValid()) {
    fetched.push_back(*scan);
    ++scan;
  }
  ASSERT_EQ(fetched.size(), 2);
  for (const auto& row : fetched) {
    EXPECT_TRUE(row[1].IsVector());
    uint16_t dim = 0;
    ASSERT_EQ(PeekVectorDimension(row[1].value.varchar_value, &dim),
              Status::kSuccess);
    EXPECT_EQ(dim, 16000);
  }
}

TEST_F(VectorSqlTest, CreateVectorIndexHnswSearchAndMvccVisibility) {
  constexpr uint16_t kDim = 8;
  ASSERT_TRUE(Exec("CREATE TABLE docs (id INT64, v VECTOR(8))").HasValue());

  auto rng = SeededTestRng(12345);
  std::normal_distribution<float> dist(0.0F, 1.0F);

  std::vector<std::pair<int64_t, std::string>> inserted;
  std::vector<RowPosition> positions;
  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "docs");
    ASSERT_TRUE(tbl_or.HasValue());
    for (int64_t id = 1; id <= 80; ++id) {
      std::vector<float> vec(kDim);
      for (uint16_t d = 0; d < kDim; ++d) {
        vec[d] = dist(rng);
      }
      std::string payload = MakePayload(vec);
      Row row({Value(id), Value::VectorFromPayload(payload)});
      auto pos_or = tbl_or.Value().Insert(ctx.txn_, row);
      ASSERT_TRUE(pos_or.HasValue());
      inserted.emplace_back(id, std::move(payload));
      positions.push_back(pos_or.Value());
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  auto idx_res = Exec("CREATE VECTOR INDEX docs_v_idx ON docs(v)");
  ASSERT_TRUE(idx_res.HasValue()) << idx_res.GetStatus();

  std::vector<float> q_vec(kDim);
  for (uint16_t d = 0; d < kDim; ++d) {
    q_vec[d] = dist(rng);
  }
  std::string q_payload = MakePayload(q_vec);

  std::vector<std::pair<double, int64_t>> exact;
  for (const auto& [id, payload] : inserted) {
    auto d = VectorCosineDistance(payload, q_payload);
    ASSERT_TRUE(d.HasValue());
    exact.emplace_back(d.Value(), id);
  }
  std::sort(exact.begin(), exact.end());

  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "docs");
    ASSERT_TRUE(tbl_or.HasValue());
    auto hits_or =
        tbl_or.Value().VectorSearch(ctx.txn_, "docs_v_idx", q_payload, 5, 64);
    ASSERT_TRUE(hits_or.HasValue()) << hits_or.GetStatus();
    ASSERT_EQ(hits_or.Value().size(), 5);
    EXPECT_EQ(hits_or.Value()[0].first[0].value.int_value, exact[0].second);
  }

  auto snapshot_ctx = db_->BeginContext();

  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "docs");
    ASSERT_TRUE(tbl_or.HasValue());
    int64_t best_id = exact[0].second;
    ASSERT_EQ(tbl_or.Value().Delete(ctx.txn_, positions[best_id - 1]),
              Status::kSuccess);

    Row exact_match({Value(int64_t{999}), Value::VectorFromPayload(q_payload)});
    ASSERT_TRUE(tbl_or.Value().Insert(ctx.txn_, exact_match).HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  {
    auto tbl_or = db_->GetTable(snapshot_ctx, "docs");
    ASSERT_TRUE(tbl_or.HasValue());
    auto old_hits = tbl_or.Value().VectorSearch(snapshot_ctx.txn_, "docs_v_idx",
                                                q_payload, 5, 64);
    ASSERT_TRUE(old_hits.HasValue());
    ASSERT_EQ(old_hits.Value().size(), 5);
    EXPECT_EQ(old_hits.Value()[0].first[0].value.int_value, exact[0].second);
  }

  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "docs");
    ASSERT_TRUE(tbl_or.HasValue());
    auto new_hits =
        tbl_or.Value().VectorSearch(ctx.txn_, "docs_v_idx", q_payload, 5, 64);
    ASSERT_TRUE(new_hits.HasValue());
    ASSERT_EQ(new_hits.Value().size(), 5);
    EXPECT_EQ(new_hits.Value()[0].first[0].value.int_value, 999);
    for (const auto& [row, _] : new_hits.Value()) {
      EXPECT_NE(row[0].value.int_value, exact[0].second);
    }
  }
}

TEST_F(VectorSqlTest,
       VectorSearchIgnoresPostSnapshotCommitWithScanOnlyWriteIntent) {
  ASSERT_TRUE(
      Exec("CREATE TABLE docs_intent (id INT64, v VECTOR(4))").HasValue());
  const std::string q_payload = MakePayload({1.0F, 0.0F, 0.0F, 0.0F});
  const std::string other_payload = MakePayload({0.0F, 1.0F, 0.0F, 0.0F});
  RowPosition pos1;
  {
    auto ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "docs_intent"));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, p1,
        tbl.Insert(ctx.txn_, Row({Value(int64_t{1}),
                                  Value::VectorFromPayload(q_payload)})));
    pos1 = p1;
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{2}),
                                  Value::VectorFromPayload(other_payload)}))
            .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  ASSERT_TRUE(
      Exec("CREATE VECTOR INDEX docs_intent_idx ON docs_intent(v)").HasValue());
  {
    auto warm = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(warm, "docs_intent"));
    ASSERT_TRUE(tbl.VectorSearch(warm.txn_, "docs_intent_idx", q_payload, 2, 16)
                    .HasValue());
    ASSERT_EQ(warm.PreCommit(), Status::kSuccess);
  }

  auto t0 = db_->BeginContext();
  RowPosition pos_new;
  {
    auto t1 = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(t1, "docs_intent"));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, pn,
        tbl.Insert(t1.txn_, Row({Value(int64_t{999}),
                                 Value::VectorFromPayload(q_payload)})));
    pos_new = pn;
    ASSERT_EQ(tbl.Delete(t1.txn_, pos1), Status::kSuccess);
    ASSERT_EQ(t1.PreCommit(), Status::kSuccess);
  }
  ASSERT_NE(pos_new, pos1);
  ASSERT_TRUE(t0.txn_.TryAddWriteSet(pos1));
  ASSERT_TRUE(t0.txn_.TryAddWriteSet(pos_new));

  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(t0, "docs_intent"));
  HnswSearchStats stats{};
  auto hits_or = tbl.VectorSearch(t0.txn_, "docs_intent_idx", q_payload, 2, 16,
                                  {}, &stats);

  ASSERT_TRUE(hits_or.HasValue()) << hits_or.GetStatus();
  EXPECT_FALSE(stats.used_full_scan_fallback);
  EXPECT_GE(stats.delta_rows_scanned, 1U);
  ASSERT_EQ(hits_or.Value().size(), 2U);
  EXPECT_EQ(hits_or.Value()[0].first[0].value.int_value, 1);
  EXPECT_EQ(hits_or.Value()[1].first[0].value.int_value, 2);
  ASSERT_EQ(t0.Abort(), Status::kSuccess);
}

TEST(SplitVectorBlockTest, Fp32SquaredUnderflowAndExtremeValuesMatchReference) {
  std::string tiny = MakePayload({1e-30F});
  std::vector<std::optional<std::string_view>> rows = {tiny};
  auto blk_or = SplitVectorBlock::Build(1, rows);
  ASSERT_TRUE(blk_or.HasValue()) << blk_or.GetStatus();

  std::vector<float> q_tiny = {1e-30F};
  auto exact_d = VectorCosineDistance(tiny, MakePayload(q_tiny));
  ASSERT_TRUE(exact_d.HasValue());
  EXPECT_TRUE(std::isnan(exact_d.Value()));

  std::vector<uint32_t> matched;
  SplitVectorScanStats stats;
  ASSERT_EQ(blk_or.Value().FilterRange(q_tiny, 0.2, &matched, &stats),
            Status::kSuccess);
  EXPECT_TRUE(matched.empty());
  EXPECT_EQ(stats.decided_by_hi_only, 0);
  EXPECT_EQ(stats.reconstructed_rows, 1);

  std::vector<std::string> mixed_storage = {
      MakePayload({1e-30F}),
      MakePayload({std::numeric_limits<float>::denorm_min()}),
      MakePayload({1e-20F}),
      MakePayload({1.0F}),
      MakePayload({-1.0F}),
      MakePayload({1e20F}),
  };
  std::vector<std::optional<std::string_view>> mixed_rows;
  mixed_rows.reserve(mixed_storage.size());
  for (const auto& s : mixed_storage) {
    mixed_rows.emplace_back(std::string_view(s));
  }
  auto mixed_blk = SplitVectorBlock::Build(1, mixed_rows);
  ASSERT_TRUE(mixed_blk.HasValue());

  std::vector<std::vector<float>> queries = {
      {1e-30F}, {1e-20F}, {1.0F}, {1e20F}};
  for (const auto& q : queries) {
    std::string qp = MakePayload(q);
    std::vector<double> dists;
    std::vector<double> thresholds = {0.0, 0.2, 1.0, 2.0};
    for (const auto& s : mixed_storage) {
      auto d = VectorCosineDistance(s, qp);
      ASSERT_TRUE(d.HasValue());
      dists.push_back(d.Value());
      if (!std::isnan(d.Value())) {
        thresholds.push_back(std::nextafter(d.Value(), 0.0));
        thresholds.push_back(d.Value());
        thresholds.push_back(std::nextafter(d.Value(), 2.0));
      }
    }
    for (double t : thresholds) {
      std::vector<uint32_t> expected;
      for (uint32_t i = 0; i < dists.size(); ++i) {
        if (!std::isnan(dists[i]) && dists[i] <= t) {
          expected.push_back(i);
        }
      }
      std::vector<uint32_t> actual;
      ASSERT_EQ(mixed_blk.Value().FilterRange(q, t, &actual), Status::kSuccess);
      EXPECT_EQ(actual, expected);
    }
  }
}

TEST_F(VectorSqlTest, VectorSearchTvfSqlExplainFilterAndExactSeparation) {
  ASSERT_TRUE(
      Exec("CREATE TABLE items (id INT64, tag INT64, v VECTOR(4))").HasValue());
  ASSERT_TRUE(Exec("INSERT INTO items VALUES "
                   "(1, 1, CAST([1.0, 0.0, 0.0, 0.0] AS VECTOR(4))), "
                   "(2, 2, CAST([0.9, 0.1, 0.0, 0.0] AS VECTOR(4))), "
                   "(3, 1, CAST([0.0, 1.0, 0.0, 0.0] AS VECTOR(4))), "
                   "(4, 2, CAST([-1.0, 0.0, 0.0, 0.0] AS VECTOR(4)))")
                  .HasValue());
  ASSERT_TRUE(Exec("CREATE VECTOR INDEX items_v_idx ON items(v)").HasValue());

  auto res = Exec(
      "SELECT id, distance FROM VECTOR_SEARCH("
      "TABLE items, 'v', CAST([1.0, 0.0, 0.0, 0.0] AS VECTOR(4)), top_k => 2)");
  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  ASSERT_EQ(res.Value().size(), 2);
  EXPECT_EQ(res.Value()[0][0].value.int_value, 1);
  EXPECT_NEAR(res.Value()[0][1].value.double_value, 0.0, 1e-6);
  EXPECT_EQ(res.Value()[1][0].value.int_value, 2);

  auto filtered = Exec(
      "SELECT id FROM VECTOR_SEARCH("
      "TABLE items, 'v', CAST([1.0, 0.0, 0.0, 0.0] AS VECTOR(4)), top_k => 5) "
      "WHERE tag = 2");
  ASSERT_TRUE(filtered.HasValue()) << filtered.GetStatus();
  ASSERT_EQ(filtered.Value().size(), 2);
  EXPECT_EQ(filtered.Value()[0][0].value.int_value, 2);
  EXPECT_EQ(filtered.Value()[1][0].value.int_value, 4);

  auto explain_approx = Exec(
      "EXPLAIN SELECT id, distance FROM VECTOR_SEARCH("
      "TABLE items, 'v', CAST([1.0, 0.0, 0.0, 0.0] AS VECTOR(4)), top_k => 2)");
  ASSERT_TRUE(explain_approx.HasValue()) << explain_approx.GetStatus();
  std::string approx_plan;
  for (const auto& r : explain_approx.Value()) {
    approx_plan += r[0].value.varchar_value;
    approx_plan += "\n";
  }
  EXPECT_NE(approx_plan.find("VectorIndexScan"), std::string::npos)
      << approx_plan;
  EXPECT_NE(approx_plan.find("approx=true"), std::string::npos) << approx_plan;

  auto explain_exact = Exec(
      "EXPLAIN SELECT id FROM items "
      "ORDER BY COSINE_DISTANCE(v, CAST([1.0, 0.0, 0.0, 0.0] AS VECTOR(4))) "
      "LIMIT 2");
  ASSERT_TRUE(explain_exact.HasValue()) << explain_exact.GetStatus();
  std::string exact_plan;
  for (const auto& r : explain_exact.Value()) {
    exact_plan += r[0].value.varchar_value;
    exact_plan += "\n";
  }
  EXPECT_EQ(exact_plan.find("VectorIndexScan"), std::string::npos)
      << exact_plan;
}

TEST_F(VectorSqlTest, VectorSearchCboChoosesPreFilterAndPostFilter) {
  ASSERT_TRUE(
      Exec("CREATE TABLE vs_cbo (id INT64 PRIMARY KEY, cat INT64 NOT NULL, "
           "v VECTOR(4) NOT NULL)")
          .HasValue());
  for (int start = 0; start < 600; start += 100) {
    std::string sql = "INSERT INTO vs_cbo VALUES ";
    for (int i = start; i < start + 100; ++i) {
      if (i > start) {
        sql += ", ";
      }
      const int cat = i % 100;
      const float x = (cat == 0) ? 1.0F : 0.1F;
      // Tie id=100 and id=200 at identical distance to exercise PK tie-break.
      const float y = (cat == 0)
                          ? ((i == 200) ? 0.1F : static_cast<float>(i) * 0.001F)
                          : 1.0F;
      sql += "(" + std::to_string(i) + ", " + std::to_string(cat) + ", CAST([" +
             std::to_string(x) + ", " + std::to_string(y) +
             ", 0.0, 0.0] AS VECTOR(4)))";
    }
    ASSERT_TRUE(Exec(sql).HasValue());
  }
  // Zero-vector rows yield NaN cosine distance and must be excluded by both
  // pre-filter and post-filter strategies.
  ASSERT_TRUE(Exec("INSERT INTO vs_cbo VALUES "
                   "(9000, 0, CAST([0.0, 0.0, 0.0, 0.0] AS VECTOR(4))), "
                   "(9001, 1, CAST([0.0, 0.0, 0.0, 0.0] AS VECTOR(4)))")
                  .HasValue());
  ASSERT_TRUE(
      Exec("CREATE VECTOR INDEX idx_vs_cbo_v ON vs_cbo (v)").HasValue());
  ASSERT_TRUE(Exec("ANALYZE TABLE vs_cbo").HasValue());

  auto explain_of = [&](const std::string& sql) {
    auto res = Exec("EXPLAIN " + sql);
    EXPECT_TRUE(res.HasValue()) << res.GetStatus();
    std::string out;
    if (res.HasValue()) {
      for (const auto& r : res.Value()) {
        out += r[0].value.varchar_value;
        out += "\n";
      }
    }
    return out;
  };

  // Selective 1% predicate lowers onto the canonical exact TopN/FullScan path.
  const std::string pre_sql =
      "SELECT id FROM VECTOR_SEARCH(TABLE vs_cbo, 'v', "
      "CAST([1.0, 0.0, 0.0, 0.0] AS VECTOR(4)), top_k => 2) "
      "WHERE cat = 0 ORDER BY distance ASC, id ASC";
  const std::string pre_plan = explain_of(pre_sql);
  EXPECT_NE(pre_plan.find("strategy=pre"), std::string::npos) << pre_plan;
  EXPECT_NE(pre_plan.find("approx=false"), std::string::npos) << pre_plan;
  EXPECT_NE(pre_plan.find("TopN"), std::string::npos) << pre_plan;
  EXPECT_EQ(pre_plan.find("VectorIndexScan"), std::string::npos) << pre_plan;
  auto pre_rows = Exec(pre_sql);
  ASSERT_TRUE(pre_rows.HasValue()) << pre_rows.GetStatus();
  ASSERT_EQ(pre_rows.Value().size(), 2U);
  EXPECT_EQ(pre_rows.Value()[0][0].value.int_value, 0);
  EXPECT_EQ(pre_rows.Value()[1][0].value.int_value, 100);

  // Unselective 80% predicate: HNSW post-filter.
  const std::string post_sql =
      "SELECT id FROM VECTOR_SEARCH(TABLE vs_cbo, 'v', "
      "CAST([1.0, 0.0, 0.0, 0.0] AS VECTOR(4)), top_k => 5) "
      "WHERE cat < 80 ORDER BY distance ASC, id ASC";
  const std::string post_plan = explain_of(post_sql);
  EXPECT_NE(post_plan.find("strategy=post"), std::string::npos) << post_plan;
  EXPECT_NE(post_plan.find("approx=true"), std::string::npos) << post_plan;
  auto post_rows = Exec(post_sql);
  ASSERT_TRUE(post_rows.HasValue()) << post_rows.GetStatus();
  ASSERT_EQ(post_rows.Value().size(), 5U);
  for (const auto& r : post_rows.Value()) {
    EXPECT_LT(r[0].value.int_value % 100, 80);
    EXPECT_NE(r[0].value.int_value, 9000);
    EXPECT_NE(r[0].value.int_value, 9001);
  }

  // Exact ORDER BY COSINE_DISTANCE must never substitute VectorIndexScan.
  const std::string exact_plan = explain_of(
      "SELECT id FROM vs_cbo ORDER BY COSINE_DISTANCE(v, "
      "CAST([1.0, 0.0, 0.0, 0.0] AS VECTOR(4))) ASC, id ASC LIMIT 5");
  EXPECT_EQ(exact_plan.find("VectorIndexScan"), std::string::npos)
      << exact_plan;
  EXPECT_EQ(exact_plan.find("approx=true"), std::string::npos) << exact_plan;
}

TEST_F(VectorSqlTest, PersistentSplitVectorScanMatchesReferenceAfterReopen) {
  constexpr uint16_t kDim = 32;
  ASSERT_TRUE(Exec("CREATE TABLE emb (id INT64, v VECTOR(32))").HasValue());

  auto rng = SeededTestRng(99);
  std::normal_distribution<float> dist(0.0F, 1.0F);
  std::vector<float> q(kDim, 0.0F);
  q[0] = 1.0F;

  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "emb");
    ASSERT_TRUE(tbl_or.HasValue());
    for (int64_t id = 1; id <= 80; ++id) {
      std::vector<float> v(kDim);
      for (uint16_t d = 0; d < kDim; ++d) {
        v[d] = dist(rng);
      }
      if (id == 1) {
        std::fill(v.begin(), v.end(), 1e-30F);
      } else if (id == 2) {
        std::fill(v.begin(), v.end(), 0.0F);
      } else if (id == 3) {
        std::fill(v.begin(), v.end(), 0.0F);
        v[0] = 0.8F;
        v[1] = 0.6F;
      }
      Row row({Value(id), Value::VectorFromPayload(MakePayload(v))});
      ASSERT_TRUE(tbl_or.Value().Insert(ctx.txn_, row).HasValue());
    }
    Row null_row({Value(int64_t{81}), Value()});
    ASSERT_TRUE(tbl_or.Value().Insert(ctx.txn_, null_row).HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  ASSERT_TRUE(db_->WriteCheckpoint().HasValue());
  db_.reset();

  auto reopened = Database::Create(db_name_);
  ASSERT_TRUE(reopened.HasValue()) << reopened.GetStatus();
  db_ = std::move(reopened.Value());

  auto q_text = FormatVectorText(MakePayload(q));
  ASSERT_TRUE(q_text.HasValue());
  const std::string sql_ids =
      "SELECT id FROM emb WHERE COSINE_DISTANCE(v, CAST('" + q_text.Value() +
      "' AS VECTOR(32))) <= 0.2 ORDER BY id";
  const std::string sql_cnt =
      "SELECT COUNT(*) FROM emb WHERE COSINE_DISTANCE(v, CAST('" +
      q_text.Value() + "' AS VECTOR(32))) <= 0.2";

  Table::ResetLastSplitVectorScanStats();
  auto split_ids = Exec(sql_ids);
  ASSERT_TRUE(split_ids.HasValue()) << split_ids.GetStatus();
  const SplitVectorScanStats stats = Table::LastSplitVectorScanStats();
  EXPECT_EQ(stats.rows_scanned, 81);
  EXPECT_GT(stats.decided_by_hi_only, 0);
  EXPECT_GT(stats.reconstructed_rows, 0);
  EXPECT_LT(stats.lo_bytes_read,
            static_cast<uint64_t>(81) * kDim * sizeof(uint16_t));

  auto split_cnt = Exec(sql_cnt);
  ASSERT_TRUE(split_cnt.HasValue()) << split_cnt.GetStatus();

  const auto [ref_ids, ref_cnt] = [&] {
    const ScopedEnvVar env("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN", "1");
    return std::pair{Exec(sql_ids), Exec(sql_cnt)};
  }();

  ASSERT_TRUE(ref_ids.HasValue()) << ref_ids.GetStatus();
  ASSERT_TRUE(ref_cnt.HasValue()) << ref_cnt.GetStatus();
  EXPECT_EQ(split_cnt.Value()[0][0].value.int_value,
            ref_cnt.Value()[0][0].value.int_value);
  ASSERT_EQ(split_ids.Value().size(), ref_ids.Value().size());
  for (size_t i = 0; i < split_ids.Value().size(); ++i) {
    EXPECT_EQ(split_ids.Value()[i][0].value.int_value,
              ref_ids.Value()[i][0].value.int_value);
  }
}

TEST_F(VectorSqlTest, AnalyzePersistsVectorStatsAndGuidesPlannerSelectivity) {
  constexpr uint16_t kDim = 8;
  ASSERT_TRUE(Exec("CREATE TABLE clus (id INT64, v VECTOR(8))").HasValue());

  auto rng = SeededTestRng(314);
  std::normal_distribution<float> noise(0.0F, 0.03F);
  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "clus");
    ASSERT_TRUE(tbl_or.HasValue());
    int64_t id = 1;
    for (int c = 0; c < 4; ++c) {
      for (int i = 0; i < 30; ++i) {
        std::vector<float> v(kDim, 0.0F);
        v[c] = 1.0F;
        for (uint16_t d = 0; d < kDim; ++d) {
          v[d] += noise(rng);
        }
        Row row({Value(id++), Value::VectorFromPayload(MakePayload(v))});
        ASSERT_TRUE(tbl_or.Value().Insert(ctx.txn_, row).HasValue());
      }
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  ASSERT_TRUE(Exec("ANALYZE clus").HasValue());
  ASSERT_TRUE(db_->WriteCheckpoint().HasValue());
  db_.reset();

  auto reopened = Database::Create(db_name_);
  ASSERT_TRUE(reopened.HasValue()) << reopened.GetStatus();
  db_ = std::move(reopened.Value());

  auto ctx = db_->BeginContext();
  auto tbl_or = db_->GetTable(ctx, "clus");
  ASSERT_TRUE(tbl_or.HasValue());
  auto stats_or = db_->GetStatistics(ctx, "clus");
  ASSERT_TRUE(stats_or.HasValue()) << stats_or.GetStatus();

  const auto& col_stats = stats_or.Value().Column(1);
  if (const auto& vector_stats = col_stats.VectorStats(); vector_stats) {
    EXPECT_LE(vector_stats->SerializedBytes(),
              VectorColumnStatistics::kDefaultByteBudget);
  } else {
    FAIL() << "Vector column statistics are missing after ANALYZE";
  }

  std::vector<float> q(kDim, 0.0F);
  q[0] = 1.0F;
  Expression pred_tight = BinaryExpressionExp(
      FunctionCallExp(
          "cosine_distance",
          {ColumnValueExp("v"),
           ConstantValueExp(Value::VectorFromPayload(MakePayload(q)))}),
      BinaryOperation::kLessThanEquals, ConstantValueExp(Value(0.05)));
  Expression pred_wide = BinaryExpressionExp(
      FunctionCallExp(
          "cosine_distance",
          {ColumnValueExp("v"),
           ConstantValueExp(Value::VectorFromPayload(MakePayload(q)))}),
      BinaryOperation::kLessThanEquals, ConstantValueExp(Value(1.5)));
  const double sel_tight = stats_or.Value().EstimateSelectivity(
      tbl_or.Value().GetSchema(), pred_tight);
  const double sel_wide = stats_or.Value().EstimateSelectivity(
      tbl_or.Value().GetSchema(), pred_wide);
  EXPECT_GT(sel_tight, 0.05);
  EXPECT_LT(sel_tight, 0.6);
  EXPECT_GT(sel_wide, sel_tight);

  Expression pred_unknown = BinaryExpressionExp(
      FunctionCallExp("cosine_distance",
                      {ColumnValueExp("v"), ColumnValueExp("v")}),
      BinaryOperation::kLessThanEquals, ConstantValueExp(Value(0.2)));
  const double sel_fallback = stats_or.Value().EstimateSelectivity(
      tbl_or.Value().GetSchema(), pred_unknown);
  EXPECT_FALSE(std::isnan(sel_fallback));
  EXPECT_GE(sel_fallback, 0.0);
  EXPECT_LE(sel_fallback, 1.0);
}

TEST_F(VectorSqlTest, HnswDeltaSearchAvoidsFullScanOnSmallMutation) {
  constexpr uint16_t kDim = 8;
  ASSERT_TRUE(Exec("CREATE TABLE big_docs (id INT64, v VECTOR(8))").HasValue());

  auto rng = SeededTestRng(777);
  std::normal_distribution<float> dist(0.0F, 1.0F);
  std::vector<RowPosition> positions;
  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "big_docs");
    ASSERT_TRUE(tbl_or.HasValue());
    for (int64_t id = 1; id <= 400; ++id) {
      std::vector<float> v(kDim);
      for (uint16_t d = 0; d < kDim; ++d) {
        v[d] = dist(rng);
      }
      Row row({Value(id), Value::VectorFromPayload(MakePayload(v))});
      auto pos_or = tbl_or.Value().Insert(ctx.txn_, row);
      ASSERT_TRUE(pos_or.HasValue());
      positions.push_back(pos_or.Value());
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  ASSERT_TRUE(
      Exec("CREATE VECTOR INDEX big_docs_v_idx ON big_docs(v)").HasValue());

  std::vector<float> q_vec(kDim, 0.0F);
  q_vec[0] = 1.0F;
  std::string q_payload = MakePayload(q_vec);

  auto old_snap = db_->BeginContext();

  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "big_docs");
    ASSERT_TRUE(tbl_or.HasValue());
    Row updated({Value(int64_t{1}), Value::VectorFromPayload(q_payload)});
    ASSERT_TRUE(
        tbl_or.Value().Update(ctx.txn_, positions[0], updated).HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "big_docs");
    ASSERT_TRUE(tbl_or.HasValue());
    HnswSearchStats stats;
    auto hits = tbl_or.Value().VectorSearch(ctx.txn_, "big_docs_v_idx",
                                            q_payload, 5, 32, nullptr, &stats);
    ASSERT_TRUE(hits.HasValue()) << hits.GetStatus();
    ASSERT_EQ(hits.Value().size(), 5);
    EXPECT_EQ(hits.Value()[0].first[0].value.int_value, 1);
    EXPECT_FALSE(stats.used_full_scan_fallback);
    EXPECT_LE(stats.delta_rows_scanned, 4);
  }

  {
    auto tbl_or = db_->GetTable(old_snap, "big_docs");
    ASSERT_TRUE(tbl_or.HasValue());
    auto old_hits = tbl_or.Value().VectorSearch(old_snap.txn_, "big_docs_v_idx",
                                                q_payload, 5, 32);
    ASSERT_TRUE(old_hits.HasValue());
    ASSERT_EQ(old_hits.Value().size(), 5);
    EXPECT_GT(old_hits.Value()[0].second, 1e-6);
  }
}

TEST_F(VectorSqlTest, HnswVectorSearchPropagatesDistanceError) {
  ASSERT_TRUE(Exec("CREATE TABLE err_docs (id INT64, v VECTOR(4))").HasValue());
  ASSERT_TRUE(Exec("INSERT INTO err_docs VALUES "
                   "(1, CAST([1.0, 0.0, 0.0, 0.0] AS VECTOR(4)))")
                  .HasValue());
  ASSERT_TRUE(
      Exec("CREATE VECTOR INDEX err_docs_v_idx ON err_docs(v)").HasValue());

  auto ctx = db_->BeginContext();
  auto tbl_or = db_->GetTable(ctx, "err_docs");
  ASSERT_TRUE(tbl_or.HasValue());
  std::string wrong_dim_query = MakePayload({1.0F, 0.0F});
  auto res = tbl_or.Value().VectorSearch(ctx.txn_, "err_docs_v_idx",
                                         wrong_dim_query, 3, 16);
  EXPECT_FALSE(res.HasValue());
  EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(HnswIndexRegressionTest, RejectsOverflowMAndMaliciousDeserializeHeader) {
  HnswParams bad_params;
  bad_params.m = 32768;
  auto build_or = HnswIndex::Build(2, {}, bad_params);
  EXPECT_FALSE(build_or.HasValue());
  EXPECT_EQ(build_or.GetStatus().GetCode(), StatusCode::kInvalidArgument);

  std::string forged;
  uint32_t magic = HnswIndex::kFormatMagic;
  uint32_t ver = HnswIndex::kFormatVersion;
  uint16_t dim = 2;
  uint16_t m = 16;
  uint16_t ef_c = 64;
  uint16_t ef_s = 32;
  uint64_t seed = 42;
  uint32_t entry = 0;
  uint32_t max_lvl = 1;
  uint32_t huge_count = 100000000U;
  const auto append_field = [&forged]<typename T>(T value) {
    const auto bytes = std::bit_cast<std::array<char, sizeof(T)>>(value);
    forged.append(bytes.data(), bytes.size());
  };
  append_field(magic);
  append_field(ver);
  append_field(dim);
  append_field(m);
  append_field(ef_c);
  append_field(ef_s);
  append_field(seed);
  append_field(entry);
  append_field(max_lvl);
  append_field(huge_count);
  forged.resize(54, '\0');
  auto deser = HnswIndex::Deserialize(forged);
  EXPECT_FALSE(deser.HasValue());
  EXPECT_EQ(deser.GetStatus().GetCode(), StatusCode::kCorrupt);
}

TEST(VectorStatisticsTest, ZeroSampleCapAndFp32UnderflowZeroCount) {
  std::string tiny = MakePayload({1e-30F, 0.0F});
  std::string unit = MakePayload({1.0F, 0.0F});
  std::vector<std::optional<std::string_view>> rows = {tiny, unit};

  auto zero_cap = VectorColumnStatistics::BuildCentroidsFromSample(
      2, {}, VectorColumnStatistics::kDefaultByteBudget, 42);
  ASSERT_TRUE(zero_cap.HasValue()) << zero_cap.GetStatus();
  for (const auto& r : rows) {
    ASSERT_EQ(zero_cap.Value().AccumulateRow(r), Status::kSuccess);
  }
  EXPECT_EQ(zero_cap.Value().total_rows, 2);
  EXPECT_EQ(zero_cap.Value().zero_count, 1);
  EXPECT_TRUE(zero_cap.Value().centroids.empty());

  const std::vector<std::string> samples = {tiny, unit};
  auto stats = VectorColumnStatistics::BuildCentroidsFromSample(
      2, samples, VectorColumnStatistics::kDefaultByteBudget, 42);
  ASSERT_TRUE(stats.HasValue()) << stats.GetStatus();
  for (const auto& r : rows) {
    ASSERT_EQ(stats.Value().AccumulateRow(r), Status::kSuccess);
  }
  for (const auto& r : rows) {
    ASSERT_EQ(stats.Value().AccumulateHistogramRow(r), Status::kSuccess);
  }
  EXPECT_EQ(stats.Value().zero_count, 1);
  std::vector<float> opp = {-1.0F, 0.0F};
  EXPECT_DOUBLE_EQ(stats.Value().EstimateCosineRangeSelectivity(opp, 0.01),
                   0.0);
}

TEST_F(VectorSqlTest, SafeCastVectorReturnsNullOnInvalidInput) {
  auto ok = Exec("SELECT SAFE_CAST([1.0, 2.0] AS VECTOR(2))");
  ASSERT_TRUE(ok.HasValue()) << ok.GetStatus();
  ASSERT_EQ(ok.Value().size(), 1);
  EXPECT_TRUE(ok.Value()[0][0].IsVector());

  auto bad_dim = Exec("SELECT SAFE_CAST([1.0] AS VECTOR(2))");
  ASSERT_TRUE(bad_dim.HasValue()) << bad_dim.GetStatus();
  ASSERT_EQ(bad_dim.Value().size(), 1);
  EXPECT_TRUE(bad_dim.Value()[0][0].IsNull());

  auto bad_text = Exec("SELECT SAFE_CAST('[NaN, 1.0]' AS VECTOR(2))");
  ASSERT_TRUE(bad_text.HasValue()) << bad_text.GetStatus();
  ASSERT_EQ(bad_text.Value().size(), 1);
  EXPECT_TRUE(bad_text.Value()[0][0].IsNull());
}

TEST_F(VectorSqlTest, StaleSplitVectorFileInvalidatedAfterWalReplayReopen) {
  ASSERT_TRUE(Exec("CREATE TABLE emb_wal (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(
      Exec("INSERT INTO emb_wal VALUES (1, CAST('[1, 0]' AS VECTOR(2))), "
           "(2, CAST('[0, 1]' AS VECTOR(2)))")
          .HasValue());
  ASSERT_TRUE(db_->WriteCheckpoint().HasValue());

  ASSERT_TRUE(
      Exec("INSERT INTO emb_wal VALUES (3, CAST('[1, 0]' AS VECTOR(2)))")
          .HasValue());

  db_->EmulateCrash();
  db_.reset();
  auto reopened = Database::Create(db_name_);
  ASSERT_TRUE(reopened.HasValue()) << reopened.GetStatus();
  db_ = std::move(reopened.Value());

  const std::string sql =
      "SELECT id FROM emb_wal "
      "WHERE COSINE_DISTANCE(v, CAST('[1, 0]' AS VECTOR(2))) <= 0.1 "
      "ORDER BY id";
  Table::ResetLastSplitVectorScanStats();
  auto res1 = Exec(sql);

  ASSERT_TRUE(res1.HasValue()) << res1.GetStatus();
  ASSERT_EQ(res1.Value().size(), 2U);
  EXPECT_EQ(res1.Value()[0][0].value.int_value, 1);
  EXPECT_EQ(res1.Value()[1][0].value.int_value, 3);
  EXPECT_EQ(Table::LastSplitVectorScanStats().rows_scanned, 0U);

  db_.reset();
  auto reopened2 = Database::Create(db_name_);
  ASSERT_TRUE(reopened2.HasValue()) << reopened2.GetStatus();
  db_ = std::move(reopened2.Value());

  Table::ResetLastSplitVectorScanStats();
  auto res2 = Exec(sql);

  ASSERT_TRUE(res2.HasValue()) << res2.GetStatus();
  ASSERT_EQ(res2.Value().size(), 2U);
  EXPECT_EQ(res2.Value()[0][0].value.int_value, 1);
  EXPECT_EQ(res2.Value()[1][0].value.int_value, 3);
  EXPECT_EQ(Table::LastSplitVectorScanStats().rows_scanned, 0U);
}

TEST_F(VectorSqlTest, ConcurrentInsertDuringVectorRebuildNeverHidesRows) {
  ASSERT_TRUE(Exec("CREATE TABLE race_vec (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(
      Exec("INSERT INTO race_vec VALUES (1, CAST('[0, 1]' AS VECTOR(2)))")
          .HasValue());
  ASSERT_TRUE(
      Exec("CREATE VECTOR INDEX race_vec_idx ON race_vec(v)").HasValue());
  ASSERT_TRUE(db_->WriteCheckpoint().HasValue());

  db_.reset();
  auto reopened = Database::Create(db_name_);
  ASSERT_TRUE(reopened.HasValue()) << reopened.GetStatus();
  db_ = std::move(reopened.Value());

  constexpr int64_t kAddedRows = 20;
  std::atomic<bool> start{false};
  std::atomic<bool> writer_done{false};
  std::string target_payload = MakePayload({1.0F, 0.0F});

  std::thread writer([&]() {
    while (!start.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    for (int64_t id = 100; id < 100 + kAddedRows; ++id) {
      auto ctx = db_->BeginContext();
      auto tbl_or = db_->GetTable(ctx, "race_vec");
      ASSERT_TRUE(tbl_or.HasValue());
      Row row({Value(id), Value::VectorFromPayload(target_payload)});
      ASSERT_TRUE(tbl_or.Value().Insert(ctx.txn_, row).HasValue());
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    writer_done.store(true, std::memory_order_release);
  });

  std::thread reader([&]() {
    start.store(true, std::memory_order_release);
    while (!writer_done.load(std::memory_order_acquire)) {
      auto ctx = db_->BeginReadOnlyContext();
      auto tbl_or = db_->GetTable(ctx, "race_vec");
      if (tbl_or.HasValue()) {
        auto hits = tbl_or.Value().VectorSearch(ctx.txn_, "race_vec_idx",
                                                target_payload, 30, 64);
        EXPECT_TRUE(hits.HasValue()) << hits.GetStatus();
      }
    }
  });

  writer.join();
  reader.join();

  auto verify_ctx = db_->BeginReadOnlyContext();
  auto tbl_or = db_->GetTable(verify_ctx, "race_vec");
  ASSERT_TRUE(tbl_or.HasValue());
  auto hits = tbl_or.Value().VectorSearch(
      verify_ctx.txn_, "race_vec_idx", target_payload,
      static_cast<size_t>(kAddedRows + 5), 64);

  ASSERT_TRUE(hits.HasValue()) << hits.GetStatus();
  std::unordered_set<int64_t> found_ids;
  for (const auto& [row, _] : hits.Value()) {
    found_ids.insert(row[0].value.int_value);
  }
  for (int64_t id = 100; id < 100 + kAddedRows; ++id) {
    EXPECT_TRUE(found_ids.contains(id)) << "missing committed row id=" << id;
  }
}

TEST_F(VectorSqlTest, VectorSearchComposesClausesAndRejectsForUpdateAndSample) {
  ASSERT_TRUE(Exec("CREATE TABLE vs_t (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(Exec("INSERT INTO vs_t VALUES "
                   "(1, CAST('[1, 0]' AS VECTOR(2))), "
                   "(2, CAST('[0.8, 0.6]' AS VECTOR(2))), "
                   "(3, CAST('[-1, 0]' AS VECTOR(2)))")
                  .HasValue());
  ASSERT_TRUE(Exec("CREATE VECTOR INDEX vs_t_idx ON vs_t(v)").HasValue());

  const std::string vs =
      "VECTOR_SEARCH(TABLE vs_t, 'v', CAST('[1, 0]' AS VECTOR(2)), top_k => 2)";
  const auto ids_of = [](const std::vector<Row>& rows) {
    std::vector<int64_t> ids;
    ids.reserve(rows.size());
    for (const Row& row : rows) {
      ids.push_back(row[0].value.int_value);
    }
    return ids;
  };

  auto distinct_res = Exec("SELECT DISTINCT id FROM " + vs + " ORDER BY id");
  ASSERT_TRUE(distinct_res.HasValue()) << distinct_res.GetStatus();
  EXPECT_EQ(ids_of(distinct_res.Value()), (std::vector<int64_t>{1, 2}));

  auto group_res =
      Exec("SELECT id, COUNT(*) FROM " + vs + " GROUP BY id ORDER BY id");
  ASSERT_TRUE(group_res.HasValue()) << group_res.GetStatus();
  ASSERT_EQ(group_res.Value().size(), 2U);
  EXPECT_EQ(group_res.Value()[0][0].value.int_value, 1);
  EXPECT_EQ(group_res.Value()[0][1].value.int_value, 1);
  EXPECT_EQ(group_res.Value()[1][0].value.int_value, 2);
  EXPECT_EQ(group_res.Value()[1][1].value.int_value, 1);

  auto having_res = Exec("SELECT id FROM " + vs + " GROUP BY id HAVING id > 1");
  ASSERT_TRUE(having_res.HasValue()) << having_res.GetStatus();
  EXPECT_EQ(ids_of(having_res.Value()), (std::vector<int64_t>{2}));

  auto qualify_res = Exec("SELECT id FROM " + vs +
                          " QUALIFY ROW_NUMBER() OVER (ORDER BY id) = 1");
  ASSERT_TRUE(qualify_res.HasValue()) << qualify_res.GetStatus();
  EXPECT_EQ(ids_of(qualify_res.Value()), (std::vector<int64_t>{1}));

  auto window_res = Exec("SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM " +
                         vs + " ORDER BY id");
  ASSERT_TRUE(window_res.HasValue()) << window_res.GetStatus();
  ASSERT_EQ(window_res.Value().size(), 2U);
  EXPECT_EQ(window_res.Value()[0][0].value.int_value, 1);
  EXPECT_EQ(window_res.Value()[0][1].value.int_value, 1);
  EXPECT_EQ(window_res.Value()[1][0].value.int_value, 2);
  EXPECT_EQ(window_res.Value()[1][1].value.int_value, 2);

  auto count_res = Exec("SELECT COUNT(*) FROM " + vs);
  ASSERT_TRUE(count_res.HasValue()) << count_res.GetStatus();
  EXPECT_EQ(ids_of(count_res.Value()), (std::vector<int64_t>{2}));

  auto union_res =
      Exec("SELECT id FROM " + vs + " UNION ALL SELECT id FROM vs_t");
  ASSERT_TRUE(union_res.HasValue()) << union_res.GetStatus();
  auto union_ids = ids_of(union_res.Value());
  std::sort(union_ids.begin(), union_ids.end());
  EXPECT_EQ(union_ids, (std::vector<int64_t>{1, 1, 2, 2, 3}));

  auto with_res =
      Exec("WITH c AS (SELECT 1 AS x) SELECT id FROM " + vs + " ORDER BY id");
  ASSERT_TRUE(with_res.HasValue()) << with_res.GetStatus();
  EXPECT_EQ(ids_of(with_res.Value()), (std::vector<int64_t>{1, 2}));

  // Exact ORDER BY COSINE_DISTANCE(v, q) LIMIT k must never use approx HNSW.
  auto explain_res = Exec(
      "EXPLAIN SELECT id FROM vs_t "
      "ORDER BY COSINE_DISTANCE(v, CAST('[1, 0]' AS VECTOR(2))) ASC LIMIT 2");
  ASSERT_TRUE(explain_res.HasValue()) << explain_res.GetStatus();
  std::string explain_text;
  for (const Row& row : explain_res.Value()) {
    explain_text += row[0].AsString();
  }
  EXPECT_EQ(explain_text.find("op=vector_scan"), std::string::npos)
      << explain_text;
  EXPECT_EQ(explain_text.find("approx=true"), std::string::npos)
      << explain_text;
  auto exact_res = Exec(
      "SELECT id FROM vs_t "
      "ORDER BY COSINE_DISTANCE(v, CAST('[1, 0]' AS VECTOR(2))) ASC LIMIT 2");
  ASSERT_TRUE(exact_res.HasValue()) << exact_res.GetStatus();
  EXPECT_EQ(ids_of(exact_res.Value()), (std::vector<int64_t>{1, 2}));

  auto for_update = Exec("SELECT id FROM " + vs + " FOR UPDATE");
  EXPECT_FALSE(for_update.HasValue());
  if (!for_update.HasValue()) {
    EXPECT_EQ(for_update.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  }

  auto sampled =
      Exec("SELECT id FROM " + vs + " TABLESAMPLE BERNOULLI (50 PERCENT)");
  EXPECT_FALSE(sampled.HasValue());
}

TEST_F(VectorSqlTest, NestedVectorSearchReturnsExactTopKInsteadOfFullScan) {
  ASSERT_TRUE(Exec("CREATE TABLE nvs_t (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(Exec("INSERT INTO nvs_t VALUES "
                   "(1, CAST('[1, 0]' AS VECTOR(2))), "
                   "(2, CAST('[0.8, 0.6]' AS VECTOR(2))), "
                   "(3, CAST('[-1, 0]' AS VECTOR(2)))")
                  .HasValue());
  ASSERT_TRUE(Exec("CREATE VECTOR INDEX nvs_t_idx ON nvs_t(v)").HasValue());

  const std::string vs =
      "VECTOR_SEARCH(TABLE nvs_t, 'v', CAST('[1, 0]' AS VECTOR(2)), top_k => "
      "2)";
  const auto ids_of = [](const std::vector<Row>& rows) {
    std::vector<int64_t> ids;
    ids.reserve(rows.size());
    for (const Row& row : rows) {
      ids.push_back(row[0].value.int_value);
    }
    return ids;
  };

  auto sub_res =
      Exec("SELECT id FROM (SELECT id FROM " + vs + ") AS sub ORDER BY id");
  ASSERT_TRUE(sub_res.HasValue()) << sub_res.GetStatus();
  EXPECT_EQ(ids_of(sub_res.Value()), (std::vector<int64_t>{1, 2}));

  auto cte_res = Exec("WITH hits AS (SELECT id FROM " + vs +
                      ") SELECT id FROM hits ORDER BY id");
  ASSERT_TRUE(cte_res.HasValue()) << cte_res.GetStatus();
  EXPECT_EQ(ids_of(cte_res.Value()), (std::vector<int64_t>{1, 2}));

  auto join_res = Exec("SELECT a.id FROM nvs_t AS a JOIN " + vs +
                       " AS b ON a.id = b.id ORDER BY a.id");
  ASSERT_TRUE(join_res.HasValue()) << join_res.GetStatus();
  EXPECT_EQ(ids_of(join_res.Value()), (std::vector<int64_t>{1, 2}));

  auto union_res = Exec("SELECT id FROM nvs_t UNION ALL SELECT id FROM " + vs);
  ASSERT_TRUE(union_res.HasValue()) << union_res.GetStatus();
  auto union_ids = ids_of(union_res.Value());
  std::sort(union_ids.begin(), union_ids.end());
  EXPECT_EQ(union_ids, (std::vector<int64_t>{1, 1, 2, 2, 3}));

  auto in_res = Exec("SELECT id FROM nvs_t WHERE id IN (SELECT id FROM " + vs +
                     ") ORDER BY id");
  ASSERT_TRUE(in_res.HasValue()) << in_res.GetStatus();
  EXPECT_EQ(ids_of(in_res.Value()), (std::vector<int64_t>{1, 2}));
}

TEST_F(VectorSqlTest,
       UpdateVectorColumnSupportsCastStringSelfNullAndRejectsBad) {
  ASSERT_TRUE(Exec("CREATE TABLE upd_v (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(Exec("INSERT INTO upd_v VALUES (1, CAST('[1, 0]' AS VECTOR(2)))")
                  .HasValue());

  ASSERT_TRUE(
      Exec("UPDATE upd_v SET v = CAST('[0, 1]' AS VECTOR(2)) WHERE id = 1")
          .HasValue());
  auto d1 = Exec(
      "SELECT COSINE_DISTANCE(v, CAST('[0, 1]' AS VECTOR(2))) FROM upd_v "
      "WHERE id = 1");
  ASSERT_TRUE(d1.HasValue()) << d1.GetStatus();
  ASSERT_EQ(d1.Value().size(), 1U);
  EXPECT_NEAR(d1.Value()[0][0].value.double_value, 0.0, 1e-6);

  ASSERT_TRUE(Exec("UPDATE upd_v SET v = '[1, 0]' WHERE id = 1").HasValue());
  auto d2 = Exec(
      "SELECT COSINE_DISTANCE(v, CAST('[1, 0]' AS VECTOR(2))) FROM upd_v "
      "WHERE id = 1");
  ASSERT_TRUE(d2.HasValue()) << d2.GetStatus();
  ASSERT_EQ(d2.Value().size(), 1U);
  EXPECT_NEAR(d2.Value()[0][0].value.double_value, 0.0, 1e-6);

  ASSERT_TRUE(Exec("UPDATE upd_v SET v = v WHERE id = 1").HasValue());
  ASSERT_TRUE(Exec("UPDATE upd_v SET v = [0.0, 1.0] WHERE id = 1").HasValue());
  auto d3 = Exec(
      "SELECT COSINE_DISTANCE(v, CAST('[0, 1]' AS VECTOR(2))) FROM upd_v "
      "WHERE id = 1");
  ASSERT_TRUE(d3.HasValue()) << d3.GetStatus();
  ASSERT_EQ(d3.Value().size(), 1U);
  EXPECT_NEAR(d3.Value()[0][0].value.double_value, 0.0, 1e-6);

  ASSERT_TRUE(Exec("UPDATE upd_v SET v = NULL WHERE id = 1").HasValue());
  auto is_null = Exec("SELECT v IS NULL FROM upd_v WHERE id = 1");
  ASSERT_TRUE(is_null.HasValue()) << is_null.GetStatus();
  ASSERT_EQ(is_null.Value().size(), 1U);
  EXPECT_EQ(is_null.Value()[0][0].value.int_value, 1);

  auto bad_dim =
      Exec("UPDATE upd_v SET v = CAST('[1, 0, 0]' AS VECTOR(3)) WHERE id = 1");
  EXPECT_FALSE(bad_dim.HasValue());
  if (!bad_dim.HasValue()) {
    EXPECT_EQ(bad_dim.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  }

  auto bad_text = Exec("UPDATE upd_v SET v = 'not a vector' WHERE id = 1");
  EXPECT_FALSE(bad_text.HasValue());
  if (!bad_text.HasValue()) {
    EXPECT_EQ(bad_text.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  }
}

TEST_F(VectorSqlTest, VectorSearchRejectsIndexOnDifferentColumn) {
  ASSERT_TRUE(
      Exec("CREATE TABLE vs_col_mismatch (id INT64, v VECTOR(2), w VECTOR(2))")
          .HasValue());
  ASSERT_TRUE(Exec("INSERT INTO vs_col_mismatch VALUES "
                   "(1, CAST('[1, 0]' AS VECTOR(2)), "
                   "CAST('[0, 1]' AS VECTOR(2))), "
                   "(2, CAST('[0, 1]' AS VECTOR(2)), "
                   "CAST('[1, 0]' AS VECTOR(2)))")
                  .HasValue());
  ASSERT_TRUE(
      Exec("CREATE VECTOR INDEX idx_v ON vs_col_mismatch(v)").HasValue());
  ASSERT_TRUE(
      Exec("CREATE VECTOR INDEX idx_w ON vs_col_mismatch(w)").HasValue());

  auto mismatched = Exec(
      "SELECT id FROM VECTOR_SEARCH("
      "TABLE vs_col_mismatch, 'v', CAST('[1, 0]' AS VECTOR(2)), "
      "top_k => 1, index_name => 'idx_w')");
  auto matched = Exec(
      "SELECT id FROM VECTOR_SEARCH("
      "TABLE vs_col_mismatch, 'v', CAST('[1, 0]' AS VECTOR(2)), "
      "top_k => 1, index_name => 'idx_v')");

  ASSERT_FALSE(mismatched.HasValue());
  EXPECT_EQ(mismatched.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_TRUE(matched.HasValue()) << matched.GetStatus();
  ASSERT_EQ(matched.Value().size(), 1U);
  EXPECT_EQ(matched.Value()[0][0].value.int_value, 1);
}

TEST_F(VectorSqlTest, CosineDistanceSelectivityMatchesSafeCastVector) {
  ASSERT_TRUE(Exec("CREATE TABLE sc_stats (id INT64, v VECTOR(2))").HasValue());
  for (int i = 0; i < 10; ++i) {
    ASSERT_TRUE(Exec("INSERT INTO sc_stats VALUES (" + std::to_string(i) +
                     ", CAST('[1, 0]' AS VECTOR(2)))")
                    .HasValue());
    ASSERT_TRUE(Exec("INSERT INTO sc_stats VALUES (" + std::to_string(100 + i) +
                     ", CAST('[0, 1]' AS VECTOR(2)))")
                    .HasValue());
  }
  auto ctx = db_->BeginContext();
  ASSERT_EQ(db_->RefreshStatistics(ctx, "sc_stats"), Status::kSuccess);
  auto tbl_or = db_->GetTable(ctx, "sc_stats");
  ASSERT_TRUE(tbl_or.HasValue()) << tbl_or.GetStatus();
  auto stats_or = db_->GetStatistics(ctx, "sc_stats");
  ASSERT_TRUE(stats_or.HasValue()) << stats_or.GetStatus();
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  Expression pred_cast = BinaryExpressionExp(
      FunctionCallExp("cosine_distance",
                      {ColumnValueExp("v"),
                       FunctionCallExp("__cast_vector",
                                       {ConstantValueExp(Value("[1, 0]")),
                                        ConstantValueExp(Value(int64_t{2}))})}),
      BinaryOperation::kLessThanEquals, ConstantValueExp(Value(0.1)));
  Expression pred_safe_cast = BinaryExpressionExp(
      FunctionCallExp("cosine_distance",
                      {ColumnValueExp("v"),
                       FunctionCallExp("__safe_cast_vector",
                                       {ConstantValueExp(Value("[1, 0]")),
                                        ConstantValueExp(Value(int64_t{2}))})}),
      BinaryOperation::kLessThanEquals, ConstantValueExp(Value(0.1)));
  const double sel_cast = stats_or.Value().EstimateSelectivity(
      tbl_or.Value().GetSchema(), pred_cast);
  const double sel_safe_cast = stats_or.Value().EstimateSelectivity(
      tbl_or.Value().GetSchema(), pred_safe_cast);

  EXPECT_NEAR(sel_safe_cast, sel_cast, 1e-12);
  EXPECT_GT(sel_safe_cast, 0.25);
  EXPECT_LT(sel_safe_cast, 0.75);
}

TEST_F(VectorSqlTest, VectorSearchHugeTopKDoesNotThrowOrOOM) {
  ASSERT_TRUE(Exec("CREATE TABLE vs_bigk (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(
      Exec("INSERT INTO vs_bigk VALUES (1, CAST('[1, 0]' AS VECTOR(2))), "
           "(2, CAST('[0, 1]' AS VECTOR(2)))")
          .HasValue());
  ASSERT_TRUE(Exec("CREATE VECTOR INDEX idx_bigk ON vs_bigk(v)").HasValue());

  auto res = Exec(
      "SELECT id FROM VECTOR_SEARCH("
      "TABLE vs_bigk, 'v', CAST('[1, 0]' AS VECTOR(2)), "
      "top_k => 9223372036854775807) ORDER BY id");

  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  ASSERT_EQ(res.Value().size(), 2U);
  EXPECT_EQ(res.Value()[0][0].value.int_value, 1);
  EXPECT_EQ(res.Value()[1][0].value.int_value, 2);
}

TEST_F(VectorSqlTest, DropTableUnlinksSplitVectorSidecarFiles) {
  ASSERT_TRUE(
      Exec("CREATE TABLE drop_vsplit (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(
      Exec("INSERT INTO drop_vsplit VALUES (1, CAST('[1, 0]' AS VECTOR(2)))")
          .HasValue());
  ASSERT_TRUE(db_->WriteCheckpoint().HasValue());
  const std::string sidecar = db_name_ + ".db.vsplit.drop_vsplit.1";
  ASSERT_TRUE(std::filesystem::exists(sidecar));

  {
    auto ctx = db_->BeginContext();
    ASSERT_EQ(db_->DropTable(ctx, "drop_vsplit"), Status::kSuccess);
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }
  EXPECT_TRUE(std::filesystem::exists(sidecar));

  ASSERT_TRUE(Exec("DROP TABLE drop_vsplit").HasValue());

  EXPECT_FALSE(std::filesystem::exists(sidecar));
}

TEST_F(VectorSqlTest,
       RenameTableRebindsSplitVectorPrefixAndRemovesOldSidecars) {
  ASSERT_TRUE(Exec("CREATE TABLE ren_old (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(
      Exec("INSERT INTO ren_old VALUES (1, CAST('[1, 0]' AS VECTOR(2))), "
           "(2, CAST('[0, 1]' AS VECTOR(2)))")
          .HasValue());
  ASSERT_TRUE(db_->WriteCheckpoint().HasValue());
  const std::string old_sidecar = db_name_ + ".db.vsplit.ren_old.1";
  const std::string new_sidecar = db_name_ + ".db.vsplit.ren_new.1";
  ASSERT_TRUE(std::filesystem::exists(old_sidecar));

  ASSERT_TRUE(Exec("ALTER TABLE ren_old RENAME TO ren_new").HasValue());

  EXPECT_FALSE(std::filesystem::exists(old_sidecar));

  ASSERT_TRUE(db_->WriteCheckpoint().HasValue());

  EXPECT_FALSE(std::filesystem::exists(old_sidecar));
  EXPECT_TRUE(std::filesystem::exists(new_sidecar));

  Table::ResetLastSplitVectorScanStats();
  auto res = Exec(
      "SELECT id FROM ren_new "
      "WHERE COSINE_DISTANCE(v, CAST('[1, 0]' AS VECTOR(2))) <= 0.1");

  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  ASSERT_EQ(res.Value().size(), 1U);
  EXPECT_EQ(res.Value()[0][0].value.int_value, 1);
  EXPECT_GT(Table::LastSplitVectorScanStats().rows_scanned, 0U);
}

TEST_F(VectorSqlTest, CorruptOrMismatchedSplitVectorFileFallsBackToExactScan) {
  ASSERT_TRUE(
      Exec("CREATE TABLE corrupt_vsplit (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(Exec("INSERT INTO corrupt_vsplit VALUES "
                   "(1, CAST('[1, 0]' AS VECTOR(2))), "
                   "(2, CAST('[0, 1]' AS VECTOR(2)))")
                  .HasValue());
  ASSERT_TRUE(db_->WriteCheckpoint().HasValue());
  const std::string sidecar = db_name_ + ".db.vsplit.corrupt_vsplit.1";
  ASSERT_TRUE(std::filesystem::exists(sidecar));

  {
    std::ofstream out(sidecar, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(out.good());
    out << "corrupted-vsplit-header";
  }

  Table::ResetLastSplitVectorScanStats();
  auto res_corrupt = Exec(
      "SELECT id FROM corrupt_vsplit "
      "WHERE COSINE_DISTANCE(v, CAST('[1, 0]' AS VECTOR(2))) <= 0.1");

  ASSERT_TRUE(res_corrupt.HasValue()) << res_corrupt.GetStatus();
  ASSERT_EQ(res_corrupt.Value().size(), 1U);
  EXPECT_EQ(res_corrupt.Value()[0][0].value.int_value, 1);
  EXPECT_EQ(Table::LastSplitVectorScanStats().rows_scanned, 0U);

  ASSERT_TRUE(db_->WriteCheckpoint().HasValue());
  const std::string payload_3d = MakePayload({1.0F, 0.0F, 0.0F});
  auto blk_or = SplitVectorBlock::Build(
      3, std::vector<std::optional<std::string_view>>{payload_3d});
  ASSERT_TRUE(blk_or.HasValue()) << blk_or.GetStatus();
  ASSERT_EQ(blk_or.Value().WriteToFile(sidecar, {{1ULL, 0U}}, 0ULL),
            Status::kSuccess);

  Table::ResetLastSplitVectorScanStats();
  auto res_dim = Exec(
      "SELECT id FROM corrupt_vsplit "
      "WHERE COSINE_DISTANCE(v, CAST('[1, 0]' AS VECTOR(2))) <= 0.1");

  ASSERT_TRUE(res_dim.HasValue()) << res_dim.GetStatus();
  ASSERT_EQ(res_dim.Value().size(), 1U);
  EXPECT_EQ(res_dim.Value()[0][0].value.int_value, 1);
  EXPECT_EQ(Table::LastSplitVectorScanStats().rows_scanned, 0U);
}

TEST_F(VectorSqlTest, CosineDistanceLowerBoundExcludesNullAndZeroVectors) {
  ASSERT_TRUE(
      Exec("CREATE TABLE lb_null_zero (id INT64, v VECTOR(2))").HasValue());
  for (int i = 0; i < 10; ++i) {
    ASSERT_TRUE(Exec("INSERT INTO lb_null_zero VALUES (" + std::to_string(i) +
                     ", CAST('[1, 0]' AS VECTOR(2)))")
                    .HasValue());
  }
  for (int i = 10; i < 15; ++i) {
    ASSERT_TRUE(Exec("INSERT INTO lb_null_zero VALUES (" + std::to_string(i) +
                     ", NULL)")
                    .HasValue());
  }
  for (int i = 15; i < 20; ++i) {
    ASSERT_TRUE(Exec("INSERT INTO lb_null_zero VALUES (" + std::to_string(i) +
                     ", CAST('[0, 0]' AS VECTOR(2)))")
                    .HasValue());
  }
  auto ctx = db_->BeginContext();
  ASSERT_EQ(db_->RefreshStatistics(ctx, "lb_null_zero"), Status::kSuccess);
  auto tbl_or = db_->GetTable(ctx, "lb_null_zero");
  ASSERT_TRUE(tbl_or.HasValue()) << tbl_or.GetStatus();
  auto stats_or = db_->GetStatistics(ctx, "lb_null_zero");
  ASSERT_TRUE(stats_or.HasValue()) << stats_or.GetStatus();
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  const auto make_cosine = [](std::string_view q) {
    return FunctionCallExp(
        "cosine_distance",
        {ColumnValueExp("v"),
         FunctionCallExp("__cast_vector",
                         {ConstantValueExp(Value(std::string(q))),
                          ConstantValueExp(Value(int64_t{2}))})});
  };
  const Schema& schema = tbl_or.Value().GetSchema();
  const TableStatistics& stats = stats_or.Value();

  const double sel_high_lb = stats.EstimateSelectivity(
      schema, BinaryExpressionExp(make_cosine("[1, 0]"),
                                  BinaryOperation::kGreaterThanEquals,
                                  ConstantValueExp(Value(1.5))));
  const double sel_all_lb = stats.EstimateSelectivity(
      schema, BinaryExpressionExp(make_cosine("[1, 0]"),
                                  BinaryOperation::kGreaterThanEquals,
                                  ConstantValueExp(Value(-0.1))));
  const double sel_upper = stats.EstimateSelectivity(
      schema, BinaryExpressionExp(make_cosine("[1, 0]"),
                                  BinaryOperation::kLessThanEquals,
                                  ConstantValueExp(Value(0.5))));
  const double sel_lower = stats.EstimateSelectivity(
      schema, BinaryExpressionExp(make_cosine("[1, 0]"),
                                  BinaryOperation::kGreaterThanEquals,
                                  ConstantValueExp(Value(0.5))));
  const double sel_zero_query_lb = stats.EstimateSelectivity(
      schema, BinaryExpressionExp(make_cosine("[0, 0]"),
                                  BinaryOperation::kGreaterThanEquals,
                                  ConstantValueExp(Value(0.0))));

  EXPECT_NEAR(sel_high_lb, 0.0, 1e-9);
  EXPECT_NEAR(sel_all_lb, 0.5, 1e-9);
  EXPECT_NEAR(sel_upper + sel_lower, 0.5, 1e-9);
  EXPECT_NEAR(sel_zero_query_lb, 0.0, 1e-9);
}

TEST_F(VectorSqlTest,
       CosineDistanceBetweenAndCorrelatedBoundsUseCdfDifference) {
  ASSERT_TRUE(Exec("CREATE TABLE cos_band (id INT64, v VECTOR(2))").HasValue());
  for (int i = 0; i < 10; ++i) {
    ASSERT_TRUE(Exec("INSERT INTO cos_band VALUES (" + std::to_string(i) +
                     ", CAST('[1, 0]' AS VECTOR(2)))")
                    .HasValue());
    ASSERT_TRUE(Exec("INSERT INTO cos_band VALUES (" + std::to_string(10 + i) +
                     ", CAST('[0, 1]' AS VECTOR(2)))")
                    .HasValue());
    ASSERT_TRUE(Exec("INSERT INTO cos_band VALUES (" + std::to_string(20 + i) +
                     ", CAST('[-1, 0]' AS VECTOR(2)))")
                    .HasValue());
  }
  auto ctx = db_->BeginContext();
  ASSERT_EQ(db_->RefreshStatistics(ctx, "cos_band"), Status::kSuccess);
  auto tbl_or = db_->GetTable(ctx, "cos_band");
  ASSERT_TRUE(tbl_or.HasValue()) << tbl_or.GetStatus();
  auto stats_or = db_->GetStatistics(ctx, "cos_band");
  ASSERT_TRUE(stats_or.HasValue()) << stats_or.GetStatus();
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  const auto make_cosine = []() {
    return FunctionCallExp(
        "cosine_distance",
        {ColumnValueExp("v"),
         FunctionCallExp("__cast_vector",
                         {ConstantValueExp(Value("[1, 0]")),
                          ConstantValueExp(Value(int64_t{2}))})});
  };
  const Schema& schema = tbl_or.Value().GetSchema();
  const TableStatistics& stats = stats_or.Value();

  const Expression empty_band = BinaryExpressionExp(
      BinaryExpressionExp(make_cosine(), BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(0.2))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(make_cosine(), BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(0.8))));
  const Expression inverted_band = BinaryExpressionExp(
      BinaryExpressionExp(make_cosine(), BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(1.5))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(make_cosine(), BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(0.5))));
  const Expression strict_point = BinaryExpressionExp(
      BinaryExpressionExp(make_cosine(), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0.5))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(make_cosine(), BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(0.5))));
  const Expression middle_band = BinaryExpressionExp(
      BinaryExpressionExp(make_cosine(), BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(0.5))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(make_cosine(), BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(1.5))));
  const Expression double_upper = BinaryExpressionExp(
      BinaryExpressionExp(make_cosine(), BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(0.2))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(make_cosine(), BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(1.5))));
  const double single_upper = stats.EstimateSelectivity(
      schema,
      BinaryExpressionExp(make_cosine(), BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(0.2))));

  EXPECT_NEAR(stats.EstimateSelectivity(schema, empty_band), 0.0, 1e-6);
  EXPECT_NEAR(stats.EstimateSelectivity(schema, inverted_band), 0.0, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(schema, strict_point), 0.0, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(schema, middle_band), 1.0 / 3.0, 1e-6);
  EXPECT_NEAR(stats.EstimateSelectivity(schema, double_upper), single_upper,
              1e-9);
}

TEST_F(VectorSqlTest,
       ConcurrentWriteCheckpointSerializesSplitVectorPublication) {
  ASSERT_TRUE(
      Exec("CREATE TABLE conc_ckpt (id INT64, v VECTOR(4))").HasValue());
  for (int i = 0; i < 60; ++i) {
    const std::string vec = (i % 2 == 0) ? "'[1, 0, 0, 0]'" : "'[0, 1, 0, 0]'";
    ASSERT_TRUE(Exec("INSERT INTO conc_ckpt VALUES (" + std::to_string(i) +
                     ", CAST(" + vec + " AS VECTOR(4)))")
                    .HasValue());
  }

  std::atomic<int> failures{0};
  std::vector<std::thread> threads;
  threads.reserve(4);
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([&]() {
      for (int i = 0; i < 5; ++i) {
        if (!db_->WriteCheckpoint(/*allow_auto_compaction=*/false).HasValue()) {
          failures.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }
  for (auto& th : threads) {
    th.join();
  }

  EXPECT_EQ(failures.load(), 0);
  const std::string sidecar = db_name_ + ".db.vsplit.conc_ckpt.1";
  ASSERT_TRUE(std::filesystem::exists(sidecar));
  auto reader_or = SplitVectorFileReader::Open(sidecar);
  ASSERT_TRUE(reader_or.HasValue()) << reader_or.GetStatus();
  EXPECT_EQ(reader_or.Value().RowCount(), 60U);

  Table::ResetLastSplitVectorScanStats();
  auto res = Exec(
      "SELECT id FROM conc_ckpt "
      "WHERE COSINE_DISTANCE(v, CAST('[1, 0, 0, 0]' AS VECTOR(4))) <= 0.1");
  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  EXPECT_EQ(res.Value().size(), 30U);
  EXPECT_GT(Table::LastSplitVectorScanStats().rows_scanned, 0U);
}

TEST_F(VectorSqlTest,
       ConcurrentInsertDuringWriteCheckpointNeverStampsIncompleteSplitFile) {
  ASSERT_TRUE(
      Exec("CREATE TABLE ckpt_race (id INT64, v VECTOR(2))").HasValue());
  for (int i = 0; i < 20; ++i) {
    ASSERT_TRUE(Exec("INSERT INTO ckpt_race VALUES (" + std::to_string(i) +
                     ", CAST('[1, 0]' AS VECTOR(2)))")
                    .HasValue());
  }

  const std::string payload = MakePayload({1.0F, 0.0F});
  std::atomic<bool> writer_done{false};
  std::atomic<int> failures{0};
  std::thread writer([&]() {
    for (int64_t i = 20; i < 60; ++i) {
      auto ctx = db_->BeginContext();
      auto tbl_or = db_->GetTable(ctx, "ckpt_race");
      if (!tbl_or.HasValue()) {
        failures.fetch_add(1, std::memory_order_relaxed);
        continue;
      }
      Row row({Value(i), Value::VectorFromPayload(payload)});
      if (!tbl_or.Value().Insert(ctx.txn_, row).HasValue() ||
          ctx.PreCommit() != Status::kSuccess) {
        failures.fetch_add(1, std::memory_order_relaxed);
      }
    }
    writer_done.store(true, std::memory_order_release);
  });
  std::thread checkpointer([&]() {
    while (!writer_done.load(std::memory_order_acquire)) {
      if (!db_->WriteCheckpoint(/*allow_auto_compaction=*/false).HasValue()) {
        failures.fetch_add(1, std::memory_order_relaxed);
      }
    }
  });
  writer.join();
  checkpointer.join();

  ASSERT_EQ(failures.load(), 0);
  auto res = Exec(
      "SELECT id FROM ckpt_race "
      "WHERE COSINE_DISTANCE(v, CAST('[1, 0]' AS VECTOR(2))) <= 0.1 "
      "ORDER BY id");
  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  ASSERT_EQ(res.Value().size(), 60U);
  for (int i = 0; i < 60; ++i) {
    EXPECT_EQ(res.Value()[i][0].value.int_value, i);
  }
}

TEST_F(VectorSqlTest,
       ConcurrentMutationDuringSplitVectorRangeScanNeverDropsRows) {
  ASSERT_TRUE(
      Exec("CREATE TABLE scan_race (id INT64, v VECTOR(2))").HasValue());
  for (int i = 0; i < 40; ++i) {
    ASSERT_TRUE(Exec("INSERT INTO scan_race VALUES (" + std::to_string(i) +
                     ", CAST('[1, 0]' AS VECTOR(2)))")
                    .HasValue());
  }
  ASSERT_TRUE(db_->WriteCheckpoint(/*allow_auto_compaction=*/false).HasValue());

  const std::vector<float> query = {1.0F, 0.0F};
  std::atomic<bool> done{false};
  std::atomic<int> bad_results{0};
  std::atomic<int> errors{0};
  std::thread updater([&]() {
    for (int round = 0; round < 15; ++round) {
      const int target = round % 40;
      auto st =
          Exec("UPDATE scan_race SET id = " + std::to_string(1000 + round) +
               " WHERE id = " + std::to_string(target));
      if (!st.HasValue()) {
        errors.fetch_add(1, std::memory_order_relaxed);
      }
    }
    done.store(true, std::memory_order_release);
  });
  std::thread reader([&]() {
    while (!done.load(std::memory_order_acquire)) {
      auto ctx = db_->BeginReadOnlyContext();
      auto tbl_or = db_->GetTable(ctx, "scan_race");
      if (!tbl_or.HasValue()) {
        errors.fetch_add(1, std::memory_order_relaxed);
        continue;
      }
      std::vector<Row> matched;
      auto used_or = tbl_or.Value().TrySplitVectorRangeScan(
          ctx.txn_, 1, query, 0.1, /*strict_less=*/false, &matched);
      if (!used_or.HasValue()) {
        errors.fetch_add(1, std::memory_order_relaxed);
        continue;
      }
      if (used_or.Value()) {
        if (matched.size() != 40U) {
          bad_results.fetch_add(1, std::memory_order_relaxed);
        }
      } else if (!matched.empty()) {
        bad_results.fetch_add(1, std::memory_order_relaxed);
      }
    }
  });
  updater.join();
  reader.join();

  EXPECT_EQ(errors.load(), 0);
  EXPECT_EQ(bad_results.load(), 0);
  auto final_res = Exec(
      "SELECT id FROM scan_race "
      "WHERE COSINE_DISTANCE(v, CAST('[1, 0]' AS VECTOR(2))) <= 0.1");
  ASSERT_TRUE(final_res.HasValue()) << final_res.GetStatus();
  EXPECT_EQ(final_res.Value().size(), 40U);
}

TEST_F(VectorSqlTest, SplitVectorSidecarStampedWhenCheckpointLsnLagsWal) {
  ASSERT_TRUE(
      Exec("CREATE TABLE vsplit_lag (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(Exec("CREATE TABLE other_lag (id INT64)").HasValue());

  auto uncommitted_ctx = db_->BeginContext();
  {
    auto other_tbl = db_->GetTable(uncommitted_ctx, "other_lag");
    ASSERT_TRUE(other_tbl.HasValue());
    ASSERT_TRUE(other_tbl.Value()
                    .Insert(uncommitted_ctx.txn_, Row({Value(int64_t{1})}))
                    .HasValue());
  }
  for (int i = 0; i < 20; ++i) {
    ASSERT_TRUE(Exec("INSERT INTO vsplit_lag VALUES (" + std::to_string(i) +
                     ", CAST('[1, 0]' AS VECTOR(2)))")
                    .HasValue());
  }

  auto ckpt_or = db_->WriteCheckpoint(/*allow_auto_compaction=*/false);

  ASSERT_TRUE(ckpt_or.HasValue()) << ckpt_or.GetStatus();
  const std::string sidecar = db_name_ + ".db.vsplit.vsplit_lag.1";
  ASSERT_TRUE(std::filesystem::exists(sidecar));
  auto file_lsn = SplitVectorFileReader::ReadCheckpointLSN(sidecar);
  ASSERT_TRUE(file_lsn.HasValue()) << file_lsn.GetStatus();
  EXPECT_GT(file_lsn.Value(), 0U);
  EXPECT_GT(file_lsn.Value(), static_cast<uint64_t>(ckpt_or.Value()));

  Table::ResetLastSplitVectorScanStats();
  auto res = Exec(
      "SELECT id FROM vsplit_lag "
      "WHERE COSINE_DISTANCE(v, CAST('[1, 0]' AS VECTOR(2))) <= 0.1");
  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  EXPECT_EQ(res.Value().size(), 20U);
  EXPECT_EQ(Table::LastSplitVectorScanStats().rows_scanned, 20U);

  ASSERT_EQ(uncommitted_ctx.Abort(), Status::kSuccess);
}

TEST_F(VectorSqlTest, SplitVectorSidecarSurvivesConcurrentOtherTableCommits) {
  ASSERT_TRUE(Exec("CREATE TABLE vec_keep (id INT64, v VECTOR(2))").HasValue());
  ASSERT_TRUE(Exec("CREATE TABLE other_churn (id INT64)").HasValue());
  for (int i = 0; i < 40; ++i) {
    ASSERT_TRUE(Exec("INSERT INTO vec_keep VALUES (" + std::to_string(i) +
                     ", CAST('[1, 0]' AS VECTOR(2)))")
                    .HasValue());
  }

  std::atomic<bool> writer_done{false};
  std::atomic<int> failures{0};
  std::thread other_writer([&]() {
    for (int64_t i = 0; i < 40; ++i) {
      auto ctx = db_->BeginContext();
      auto tbl_or = db_->GetTable(ctx, "other_churn");
      if (!tbl_or.HasValue()) {
        failures.fetch_add(1, std::memory_order_relaxed);
        continue;
      }
      if (!tbl_or.Value().Insert(ctx.txn_, Row({Value(i)})).HasValue() ||
          ctx.PreCommit() != Status::kSuccess) {
        failures.fetch_add(1, std::memory_order_relaxed);
      }
    }
    writer_done.store(true, std::memory_order_release);
  });
  std::thread checkpointer([&]() {
    while (!writer_done.load(std::memory_order_acquire)) {
      if (!db_->WriteCheckpoint(/*allow_auto_compaction=*/false).HasValue()) {
        failures.fetch_add(1, std::memory_order_relaxed);
      }
    }
  });
  other_writer.join();
  checkpointer.join();

  ASSERT_EQ(failures.load(), 0);
  const std::string sidecar = db_name_ + ".db.vsplit.vec_keep.1";
  ASSERT_TRUE(std::filesystem::exists(sidecar));
  auto file_lsn = SplitVectorFileReader::ReadCheckpointLSN(sidecar);
  ASSERT_TRUE(file_lsn.HasValue()) << file_lsn.GetStatus();
  EXPECT_GT(file_lsn.Value(), 0U);

  Table::ResetLastSplitVectorScanStats();
  auto res = Exec(
      "SELECT id FROM vec_keep "
      "WHERE COSINE_DISTANCE(v, CAST('[1, 0]' AS VECTOR(2))) <= 0.1");
  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  EXPECT_EQ(res.Value().size(), 40U);
  EXPECT_EQ(Table::LastSplitVectorScanStats().rows_scanned, 40U);
}

TEST_F(VectorSqlTest, CreateVectorIndexPreCommitRejectsConcurrentCommit) {
  ASSERT_TRUE(Exec("CREATE TABLE vec_race (id INT64, v VECTOR(4))").HasValue());
  const std::string base_payload = MakePayload({1.0F, 0.0F, 0.0F, 0.0F});
  const std::string concurrent_payload = MakePayload({0.0F, 1.0F, 0.0F, 0.0F});

  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "vec_race");
    ASSERT_TRUE(tbl_or.HasValue());
    for (int64_t id = 1; id <= 8; ++id) {
      Row row({Value(id), Value::VectorFromPayload(base_payload)});
      ASSERT_TRUE(tbl_or.Value().Insert(ctx.txn_, row).HasValue());
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  auto ddl_ctx = db_->BeginContext();
  IndexSchema idx_schema("vec_race_idx", {1}, {}, IndexMode::kNonUnique);
  ASSERT_EQ(db_->CreateVectorIndex(ddl_ctx, "vec_race", idx_schema),
            Status::kSuccess);

  {
    auto writer_ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(writer_ctx, "vec_race");
    ASSERT_TRUE(tbl_or.HasValue());
    Row late_row(
        {Value(int64_t{999}), Value::VectorFromPayload(concurrent_payload)});
    ASSERT_TRUE(tbl_or.Value().Insert(writer_ctx.txn_, late_row).HasValue());
    ASSERT_EQ(writer_ctx.PreCommit(), Status::kSuccess);
  }

  EXPECT_EQ(ddl_ctx.PreCommit(), Status::kConflicts);

  {
    auto retry_ctx = db_->BeginContext();
    ASSERT_EQ(db_->CreateVectorIndex(retry_ctx, "vec_race", idx_schema),
              Status::kSuccess);
    ASSERT_EQ(retry_ctx.PreCommit(), Status::kSuccess);
  }

  {
    auto query_ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(query_ctx, "vec_race");
    ASSERT_TRUE(tbl_or.HasValue());
    auto hits_or = tbl_or.Value().VectorSearch(query_ctx.txn_, "vec_race_idx",
                                               concurrent_payload, 1, 32);
    ASSERT_TRUE(hits_or.HasValue()) << hits_or.GetStatus();
    ASSERT_EQ(hits_or.Value().size(), 1U);
    EXPECT_EQ(hits_or.Value()[0].first[0].value.int_value, 999);
    ASSERT_EQ(query_ctx.PreCommit(), Status::kSuccess);
  }
}

TEST_F(VectorSqlTest, CreateVectorIndexRejectsConcurrentDdlClobber) {
  ASSERT_TRUE(
      Exec("CREATE TABLE vec_ddl_clobber (id INT64, k INT64, v VECTOR(4))")
          .HasValue());
  const std::string payload = MakePayload({1.0F, 0.0F, 0.0F, 0.0F});
  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "vec_ddl_clobber");
    ASSERT_TRUE(tbl_or.HasValue());
    for (int64_t i = 1; i <= 16; ++i) {
      Row row({Value(i), Value(i * 10), Value::VectorFromPayload(payload)});
      ASSERT_TRUE(tbl_or.Value().Insert(ctx.txn_, row).HasValue());
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  auto vec_ctx = db_->BeginContext();
  {
    auto idx_ctx = db_->BeginContext();
    ASSERT_EQ(
        db_->CreateIndex(idx_ctx, "vec_ddl_clobber",
                         IndexSchema("idx_k", {1}, {}, IndexMode::kNonUnique)),
        Status::kSuccess);
    ASSERT_EQ(idx_ctx.PreCommit(), Status::kSuccess);
  }

  IndexSchema vec_schema("idx_v", {2}, {}, IndexMode::kNonUnique);
  EXPECT_EQ(db_->CreateVectorIndex(vec_ctx, "vec_ddl_clobber", vec_schema),
            Status::kConflicts);
  ASSERT_EQ(vec_ctx.Abort(), Status::kSuccess);

  {
    auto verify_ctx = db_->BeginReadOnlyContext();
    auto tbl_or = db_->GetTable(verify_ctx, "vec_ddl_clobber");
    ASSERT_TRUE(tbl_or.HasValue());
    EXPECT_EQ(tbl_or.Value().IndexCount(), 1U);
    EXPECT_EQ(tbl_or.Value().GetIndex(0).sc_.name_, "idx_k");
  }
}

TEST_F(VectorSqlTest, CreateVectorIndexRejectsStaleSnapshotAfterCommit) {
  ASSERT_TRUE(
      Exec("CREATE TABLE vec_stale_snap (id INT64, v VECTOR(4))").HasValue());
  const std::string p1 = MakePayload({1.0F, 0.0F, 0.0F, 0.0F});
  const std::string p2 = MakePayload({0.0F, 1.0F, 0.0F, 0.0F});
  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "vec_stale_snap");
    ASSERT_TRUE(tbl_or.HasValue());
    ASSERT_TRUE(tbl_or.Value()
                    .Insert(ctx.txn_, Row({Value(int64_t{1}),
                                           Value::VectorFromPayload(p1)}))
                    .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  auto ddl_ctx = db_->BeginContext();
  {
    auto writer_ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(writer_ctx, "vec_stale_snap");
    ASSERT_TRUE(tbl_or.HasValue());
    ASSERT_TRUE(
        tbl_or.Value()
            .Insert(writer_ctx.txn_,
                    Row({Value(int64_t{2}), Value::VectorFromPayload(p2)}))
            .HasValue());
    ASSERT_EQ(writer_ctx.PreCommit(), Status::kSuccess);
  }

  IndexSchema vec_schema("vec_stale_idx", {1}, {}, IndexMode::kNonUnique);
  EXPECT_EQ(db_->CreateVectorIndex(ddl_ctx, "vec_stale_snap", vec_schema),
            Status::kConflicts);
  ASSERT_EQ(ddl_ctx.Abort(), Status::kSuccess);
}

TEST_F(VectorSqlTest,
       VectorSearchLazyRebuildDoesNotPoisonCacheFromStaleSnapshot) {
  ASSERT_TRUE(
      Exec("CREATE TABLE vec_lazy_poison (id INT64, v VECTOR(4))").HasValue());
  const std::string p1 = MakePayload({1.0F, 0.0F, 0.0F, 0.0F});
  const std::string p2 = MakePayload({0.0F, 1.0F, 0.0F, 0.0F});
  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "vec_lazy_poison");
    ASSERT_TRUE(tbl_or.HasValue());
    ASSERT_TRUE(tbl_or.Value()
                    .Insert(ctx.txn_, Row({Value(int64_t{1}),
                                           Value::VectorFromPayload(p1)}))
                    .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    auto ctx = db_->BeginContext();
    ASSERT_EQ(db_->CreateVectorIndex(
                  ctx, "vec_lazy_poison",
                  IndexSchema("v_lazy_idx", {1}, {}, IndexMode::kNonUnique)),
              Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    auto ctx = db_->BeginReadOnlyContext();
    auto tbl_or = db_->GetTable(ctx, "vec_lazy_poison");
    ASSERT_TRUE(tbl_or.HasValue());
    ASSERT_NE(tbl_or.Value().IncarnationState(), nullptr);
    tbl_or.Value().IncarnationState()->SetVectorIndexGraphRaw("v_lazy_idx",
                                                              nullptr, 0);
  }

  auto stale_reader = db_->BeginReadOnlyContext();
  {
    auto writer = db_->BeginContext();
    auto tbl_or = db_->GetTable(writer, "vec_lazy_poison");
    ASSERT_TRUE(tbl_or.HasValue());
    ASSERT_TRUE(tbl_or.Value()
                    .Insert(writer.txn_, Row({Value(int64_t{2}),
                                              Value::VectorFromPayload(p2)}))
                    .HasValue());
    ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  }

  {
    auto tbl_or = db_->GetTable(stale_reader, "vec_lazy_poison");
    ASSERT_TRUE(tbl_or.HasValue());
    auto stale_hits =
        tbl_or.Value().VectorSearch(stale_reader.txn_, "v_lazy_idx", p2, 1, 32);
    ASSERT_TRUE(stale_hits.HasValue()) << stale_hits.GetStatus();
    ASSERT_EQ(stale_hits.Value().size(), 1U);
    EXPECT_EQ(stale_hits.Value()[0].first[0].value.int_value, 1);
  }

  {
    auto fresh_reader = db_->BeginReadOnlyContext();
    auto tbl_or = db_->GetTable(fresh_reader, "vec_lazy_poison");
    ASSERT_TRUE(tbl_or.HasValue());
    auto fresh_hits =
        tbl_or.Value().VectorSearch(fresh_reader.txn_, "v_lazy_idx", p2, 1, 32);
    ASSERT_TRUE(fresh_hits.HasValue()) << fresh_hits.GetStatus();
    ASSERT_EQ(fresh_hits.Value().size(), 1U);
    EXPECT_EQ(fresh_hits.Value()[0].first[0].value.int_value, 2);
  }
}

TEST_F(VectorSqlTest, TlcsCompactionSkipsVectorIndexedTableAndPreservesSearch) {
  ASSERT_TRUE(Exec("CREATE TABLE vec_tlcs (id INT64, v VECTOR(4))").HasValue());
  const std::string p1 = MakePayload({1.0F, 0.0F, 0.0F, 0.0F});
  const std::string p2 = MakePayload({0.0F, 1.0F, 0.0F, 0.0F});
  const std::string p3 = MakePayload({0.0F, 0.0F, 1.0F, 0.0F});
  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "vec_tlcs");
    ASSERT_TRUE(tbl_or.HasValue());
    auto r1 = tbl_or.Value().Insert(
        ctx.txn_, Row({Value(int64_t{1}), Value::VectorFromPayload(p1)}));
    ASSERT_TRUE(r1.HasValue());
    ASSERT_TRUE(tbl_or.Value()
                    .Insert(ctx.txn_, Row({Value(int64_t{2}),
                                           Value::VectorFromPayload(p2)}))
                    .HasValue());
    ASSERT_TRUE(tbl_or.Value()
                    .Insert(ctx.txn_, Row({Value(int64_t{3}),
                                           Value::VectorFromPayload(p3)}))
                    .HasValue());
    ASSERT_EQ(tbl_or.Value().Delete(ctx.txn_, r1.Value()), Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    auto ctx = db_->BeginContext();
    ASSERT_EQ(db_->CreateVectorIndex(
                  ctx, "vec_tlcs",
                  IndexSchema("vec_tlcs_idx", {1}, {}, IndexMode::kNonUnique)),
              Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  {
    auto ctx = db_->BeginContext();
    EXPECT_EQ(db_->CompactTableToTlcs(ctx, "vec_tlcs",
                                      /*write_checkpoint=*/false,
                                      /*refresh_statistics=*/false),
              Status::kNotImplemented);
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }
  EXPECT_EQ(db_->CompactAllTablesToTlcs(), Status::kSuccess);

  {
    auto ctx = db_->BeginReadOnlyContext();
    auto tbl_or = db_->GetTable(ctx, "vec_tlcs");
    ASSERT_TRUE(tbl_or.HasValue());
    auto hits2 =
        tbl_or.Value().VectorSearch(ctx.txn_, "vec_tlcs_idx", p2, 1, 32);
    ASSERT_TRUE(hits2.HasValue()) << hits2.GetStatus();
    ASSERT_EQ(hits2.Value().size(), 1U);
    EXPECT_EQ(hits2.Value()[0].first[0].value.int_value, 2);

    auto hits3 =
        tbl_or.Value().VectorSearch(ctx.txn_, "vec_tlcs_idx", p3, 1, 32);
    ASSERT_TRUE(hits3.HasValue()) << hits3.GetStatus();
    ASSERT_EQ(hits3.Value().size(), 1U);
    EXPECT_EQ(hits3.Value()[0].first[0].value.int_value, 3);
  }
}

TEST_F(VectorSqlTest, DropVectorIndexReleasesGraphAndStopsDeltaTracking) {
  ASSERT_TRUE(
      Exec("CREATE TABLE vec_drop_leak (id INT64, v VECTOR(4))").HasValue());
  const std::string p1 = MakePayload({1.0F, 0.0F, 0.0F, 0.0F});
  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "vec_drop_leak");
    ASSERT_TRUE(tbl_or.HasValue());
    ASSERT_TRUE(tbl_or.Value()
                    .Insert(ctx.txn_, Row({Value(int64_t{1}),
                                           Value::VectorFromPayload(p1)}))
                    .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    auto ctx = db_->BeginContext();
    ASSERT_EQ(db_->CreateVectorIndex(
                  ctx, "vec_drop_leak",
                  IndexSchema("v_drop_idx", {1}, {}, IndexMode::kNonUnique)),
              Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  std::shared_ptr<TableIncarnation> inc;
  {
    auto ctx = db_->BeginReadOnlyContext();
    auto tbl_or = db_->GetTable(ctx, "vec_drop_leak");
    ASSERT_TRUE(tbl_or.HasValue());
    inc = tbl_or.Value().IncarnationState();
  }
  ASSERT_NE(inc, nullptr);
  EXPECT_NE(inc->GetVectorIndexGraphRaw("v_drop_idx"), nullptr);
  EXPECT_TRUE(inc->HasVectorIndex());

  // Aborted DROP INDEX must keep the graph and delta tracking intact.
  {
    auto ctx = db_->BeginContext();
    ASSERT_EQ(db_->DropIndex(ctx, "v_drop_idx", "vec_drop_leak"),
              Status::kSuccess);
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }
  EXPECT_NE(inc->GetVectorIndexGraphRaw("v_drop_idx"), nullptr);
  EXPECT_TRUE(inc->HasVectorIndex());

  // Committed DROP INDEX must release the graph and stop delta tracking.
  {
    auto ctx = db_->BeginContext();
    ASSERT_EQ(db_->DropIndex(ctx, "v_drop_idx", "vec_drop_leak"),
              Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(inc->GetVectorIndexGraphRaw("v_drop_idx"), nullptr);
  EXPECT_FALSE(inc->HasVectorIndex());
}

TEST_F(VectorSqlTest,
       PersistedHnswSidecarDeserializesAcrossCheckpointReopenAndRejectsBad) {
  ASSERT_TRUE(
      Exec("CREATE TABLE vec_persist (id INT64, v VECTOR(4))").HasValue());
  const std::vector<std::vector<float>> vecs = {
      {1.0F, 0.0F, 0.0F, 0.0F}, {0.9F, 0.1F, 0.0F, 0.0F},
      {0.0F, 1.0F, 0.0F, 0.0F}, {0.0F, 0.0F, 1.0F, 0.0F},
      {0.0F, 0.0F, 0.0F, 1.0F}, {-1.0F, 0.0F, 0.0F, 0.0F},
  };
  {
    auto ctx = db_->BeginContext();
    auto tbl_or = db_->GetTable(ctx, "vec_persist");
    ASSERT_TRUE(tbl_or.HasValue());
    for (size_t i = 0; i < vecs.size(); ++i) {
      ASSERT_TRUE(
          tbl_or.Value()
              .Insert(ctx.txn_,
                      Row({Value(static_cast<int64_t>(i)),
                           Value::VectorFromPayload(MakePayload(vecs[i]))}))
              .HasValue());
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    auto ctx = db_->BeginContext();
    ASSERT_EQ(db_->CreateVectorIndex(
                  ctx, "vec_persist",
                  IndexSchema("idx_persist", {1}, {}, IndexMode::kNonUnique)),
              Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  page_id_t first_pid = 0;
  {
    auto ctx = db_->BeginReadOnlyContext();
    auto tbl_or = db_->GetTable(ctx, "vec_persist");
    ASSERT_TRUE(tbl_or.HasValue());
    first_pid = tbl_or.Value().FirstPageId();
  }
  ASSERT_GT(first_pid, 0U);
  ASSERT_EQ(db_->WriteCheckpoint().GetStatus(), Status::kSuccess);

  const std::string sidecar_path =
      Table::HnswSidecarPath(db_name_ + ".db", first_pid, "idx_persist");
  ASSERT_TRUE(std::filesystem::exists(sidecar_path));

  auto lsn_mismatch =
      Table::TryReadHnswSidecar(sidecar_path, /*expected_dim=*/4, HnswParams{},
                                /*expected_wal_lsn=*/1);
  EXPECT_EQ(lsn_mismatch.GetStatus().GetCode(), StatusCode::kConflicts);

  {
    const std::string bad_path = sidecar_path + ".bad";
    std::error_code ec;
    ASSERT_TRUE(std::filesystem::copy_file(
        sidecar_path, bad_path,
        std::filesystem::copy_options::overwrite_existing, ec));
    {
      std::fstream bad_file(bad_path, std::ios::in | std::ios::out |
                                          std::ios::binary | std::ios::ate);
      const std::streamoff sz = bad_file.tellg();
      ASSERT_GT(sz, 40);
      bad_file.seekp(sz - 1);
      bad_file.seekg(sz - 1);
      char tail = 0;
      bad_file.get(tail);
      bad_file.seekp(sz - 1);
      tail ^= static_cast<char>(0xFF);
      bad_file.put(tail);
    }
    auto corrupt = Table::TryReadHnswSidecar(
        bad_path, /*expected_dim=*/4, HnswParams{}, db_->DurableWalLSN());
    std::filesystem::remove(bad_path, ec);
    EXPECT_EQ(corrupt.GetStatus().GetCode(), StatusCode::kCorrupt);
  }

  db_.reset();
  auto reopened_or = Database::Create(db_name_);
  ASSERT_TRUE(reopened_or.HasValue()) << reopened_or.GetStatus();
  db_ = std::move(reopened_or.Value());

  const std::string q_target = MakePayload({0.0F, 0.0F, 1.0F, 0.0F});
  std::atomic<bool> failed{false};
  std::vector<std::thread> readers;
  readers.reserve(4);
  for (int t = 0; t < 4; ++t) {
    readers.emplace_back([&] {
      auto ro = db_->BeginReadOnlyContext();
      auto tbl_or = db_->GetTable(ro, "vec_persist");
      if (!tbl_or.HasValue()) {
        failed.store(true, std::memory_order_relaxed);
        return;
      }
      auto hits = tbl_or.Value().VectorSearch(ro.txn_, "idx_persist", q_target,
                                              /*k=*/1, /*ef_search=*/32);
      if (!hits.HasValue() || hits.Value().empty() ||
          hits.Value()[0].first[0].value.int_value != 3) {
        failed.store(true, std::memory_order_relaxed);
      }
      if (ro.PreCommit() != Status::kSuccess) {
        failed.store(true, std::memory_order_relaxed);
      }
    });
  }
  for (std::thread& r : readers) {
    r.join();
  }
  EXPECT_FALSE(failed.load());
  db_->DeleteAll();
}

TEST_F(VectorSqlTest,
       VectorSearchCboUsesSecondaryIndexPreFilterAndJoinsInMainMemo) {
  ASSERT_TRUE(
      Exec("CREATE TABLE vs_sec (id INT64 PRIMARY KEY, cat INT64 NOT NULL, "
           "v VECTOR(4) NOT NULL)")
          .HasValue());
  ASSERT_TRUE(Exec("CREATE TABLE vs_dim (id INT64 PRIMARY KEY, label STRING)")
                  .HasValue());
  for (int start = 0; start < 400; start += 100) {
    std::string sql = "INSERT INTO vs_sec VALUES ";
    for (int i = start; i < start + 100; ++i) {
      if (i > start) {
        sql += ", ";
      }
      const int cat = i % 100;
      const float x = (cat == 0) ? 1.0F : 0.1F;
      const float y = (cat == 0) ? (static_cast<float>(i) * 0.001F) : 1.0F;
      sql += "(" + std::to_string(i) + ", " + std::to_string(cat) + ", CAST([" +
             std::to_string(x) + ", " + std::to_string(y) +
             ", 0.0, 0.0] AS VECTOR(4)))";
    }
    ASSERT_TRUE(Exec(sql).HasValue());
  }
  ASSERT_TRUE(Exec("INSERT INTO vs_dim VALUES (0, 'zero'), (100, 'hundred'), "
                   "(200, 'two_hundred'), (300, 'three_hundred')")
                  .HasValue());
  ASSERT_TRUE(Exec("CREATE INDEX idx_vs_sec_cat ON vs_sec (cat)").HasValue());
  ASSERT_TRUE(
      Exec("CREATE VECTOR INDEX idx_vs_sec_v ON vs_sec (v)").HasValue());
  ASSERT_TRUE(Exec("ANALYZE TABLE vs_sec").HasValue());
  ASSERT_TRUE(Exec("ANALYZE TABLE vs_dim").HasValue());

  auto explain_of = [&](const std::string& sql) {
    auto res = Exec("EXPLAIN " + sql);
    EXPECT_TRUE(res.HasValue()) << res.GetStatus();
    std::string out;
    if (res.HasValue()) {
      for (const auto& r : res.Value()) {
        out += r[0].value.varchar_value;
        out += "\n";
      }
    }
    return out;
  };

  const std::string pre_idx_sql =
      "SELECT id FROM VECTOR_SEARCH(TABLE vs_sec, 'v', "
      "CAST([1.0, 0.0, 0.0, 0.0] AS VECTOR(4)), top_k => 2) "
      "WHERE cat = 0 ORDER BY distance ASC, id ASC";
  const std::string pre_idx_plan = explain_of(pre_idx_sql);
  EXPECT_NE(pre_idx_plan.find("strategy=pre"), std::string::npos)
      << pre_idx_plan;
  EXPECT_NE(pre_idx_plan.find("approx=false"), std::string::npos)
      << pre_idx_plan;
  EXPECT_NE(pre_idx_plan.find("IndexScan"), std::string::npos) << pre_idx_plan;
  EXPECT_EQ(pre_idx_plan.find("VectorIndexScan"), std::string::npos)
      << pre_idx_plan;
  EXPECT_EQ(pre_idx_plan.find("DerivedInput"), std::string::npos)
      << pre_idx_plan;

  auto pre_idx_rows = Exec(pre_idx_sql);
  ASSERT_TRUE(pre_idx_rows.HasValue()) << pre_idx_rows.GetStatus();
  ASSERT_EQ(pre_idx_rows.Value().size(), 2U);
  EXPECT_EQ(pre_idx_rows.Value()[0][0].value.int_value, 0);
  EXPECT_EQ(pre_idx_rows.Value()[1][0].value.int_value, 100);

  const std::string join_sql =
      "SELECT v.id, d.label FROM VECTOR_SEARCH(TABLE vs_sec, 'v', "
      "CAST([1.0, 0.0, 0.0, 0.0] AS VECTOR(4)), top_k => 3) AS v "
      "INNER JOIN vs_dim AS d ON v.id = d.id "
      "WHERE v.cat = 0 ORDER BY v.id ASC";
  const std::string join_plan = explain_of(join_sql);
  EXPECT_EQ(join_plan.find("DerivedInput"), std::string::npos) << join_plan;
  EXPECT_NE(join_plan.find("IndexScan"), std::string::npos) << join_plan;

  auto join_rows = Exec(join_sql);
  ASSERT_TRUE(join_rows.HasValue()) << join_rows.GetStatus();
  ASSERT_EQ(join_rows.Value().size(), 3U);
  EXPECT_EQ(join_rows.Value()[0][0].value.int_value, 0);
  EXPECT_EQ(join_rows.Value()[0][1].value.varchar_value, "zero");
  EXPECT_EQ(join_rows.Value()[1][0].value.int_value, 100);
  EXPECT_EQ(join_rows.Value()[1][1].value.varchar_value, "hundred");
  EXPECT_EQ(join_rows.Value()[2][0].value.int_value, 200);
  EXPECT_EQ(join_rows.Value()[2][1].value.varchar_value, "two_hundred");
}

}  // namespace
}  // namespace tinylamb
