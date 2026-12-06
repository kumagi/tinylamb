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
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "index/hnsw_index.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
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
  std::vector<float> orig = {1.0f, -0.0f,
                             std::numeric_limits<float>::denorm_min(), 3.25f};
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
  EXPECT_EQ(wire.size(), 4 + 4 * sizeof(float));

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
  std::string vx = MakePayload({1.0f, 0.0f});
  std::string vy = MakePayload({0.0f, 1.0f});
  std::string vneg = MakePayload({-1.0f, 0.0f});
  std::string vzero = MakePayload({0.0f, 0.0f});
  std::string v3 = MakePayload({1.0f, 0.0f, 0.0f});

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
  std::mt19937 rng(2026);
  std::normal_distribution<float> dist(0.0f, 1.0f);

  std::vector<std::string> storage;
  std::vector<std::optional<std::string_view>> rows;
  storage.reserve(64);
  rows.reserve(64);

  std::vector<float> special(kDim, 0.0f);
  special[0] = -0.0f;
  special[1] = std::numeric_limits<float>::denorm_min();
  special[2] = 1.0f;
  storage.push_back(MakePayload(special));

  storage.push_back(MakePayload(std::vector<float>(kDim, 0.0f)));

  for (int r = 2; r < 60; ++r) {
    std::vector<float> v(kDim);
    for (uint16_t d = 0; d < kDim; ++d) {
      v[d] = dist(rng);
    }
    storage.push_back(MakePayload(v));
  }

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

  std::string bf16_exact = MakePayload({1.0f, 2.0f, -0.5f, 0.25f});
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
  std::mt19937 rng(7);
  std::normal_distribution<float> noise(0.0f, 0.05f);

  std::vector<std::string> storage;
  std::vector<std::optional<std::string_view>> rows;
  for (int c = 0; c < 4; ++c) {
    for (int i = 0; i < 40; ++i) {
      std::vector<float> v(kDim, 0.0f);
      v[c] = 1.0f;
      for (uint16_t d = 0; d < kDim; ++d) {
        v[d] += noise(rng);
      }
      storage.push_back(MakePayload(v));
    }
  }
  storage.push_back(MakePayload(std::vector<float>(kDim, 0.0f)));

  for (const auto& s : storage) {
    rows.emplace_back(std::string_view(s));
  }
  rows.emplace_back(std::nullopt);
  rows.emplace_back(std::nullopt);

  auto stats_or = VectorColumnStatistics::Build(
      kDim, rows, VectorColumnStatistics::kDefaultByteBudget, 42);
  ASSERT_TRUE(stats_or.HasValue()) << stats_or.GetStatus();
  const auto& stats = stats_or.Value();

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

  std::vector<float> q(kDim, 0.0f);
  q[0] = 1.0f;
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

  std::vector<float> v1(16000, 0.0f);
  v1[0] = 1.0f;
  v1[15999] = 0.5f;
  std::vector<float> v2(16000, 0.0f);
  v2[1] = 1.0f;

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

  std::mt19937 rng(12345);
  std::normal_distribution<float> dist(0.0f, 1.0f);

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

}  // namespace
}  // namespace tinylamb
