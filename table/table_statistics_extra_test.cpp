/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Extra TableStatistics coverage beyond table_statistics_test.cpp: the shape
// of the public estimators on a known uniform column (monotonicity, domain
// bounds, inversion clamps) and the distinct-rows group estimate.
#include <gtest/gtest.h>

#include <bit>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "table/table_statistics.hpp"
#include "table/vector_statistics.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb {

class TableStatisticsExtraTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prefix_ = "table_statistics_extra-" + RandomString();
    db_ = Database::Create(prefix_).MoveValue();
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db_->CreateTable(ctx, Schema("U", {Column("n", ValueType::kInt64),
                                           Column("s", ValueType::kVarChar)})));
    // 200 uniform rows: n = 0..199 with every key distinct.
    for (int i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(int64_t{i}),
                                    Value("key-" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
    TransactionContext stat_tx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(stat_tx, "U"));
    ASSERT_SUCCESS(stat_tx.PreCommit());
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, stats,
                          db_->GetStatistics(stat_tx, "U"));
    stats_ = std::move(stats);
  }

  void TearDown() override { db_->DeleteAll(); }

  std::string prefix_;
  std::unique_ptr<Database> db_;
  TableStatistics stats_{Schema("U", {})};
};

TEST_F(TableStatisticsExtraTest, EqualEstimateRespectsTheObservedDomain) {
  const ColumnStats& n = stats_.Column(0);
  // Every observed key is unique: an equality estimate may not exceed a
  // small row count, and a key outside the measured domain matches nothing.
  EXPECT_GE(n.EstimateEqual(Value(int64_t{100})), 0.0);
  EXPECT_LE(n.EstimateEqual(Value(int64_t{100})), 4.0);
  EXPECT_DOUBLE_EQ(n.EstimateEqual(Value(int64_t{100000})), 0.0);
}

TEST_F(TableStatisticsExtraTest, RangeEstimateNeverInvertsOrExceedsRows) {
  const ColumnStats& n = stats_.Column(0);
  // An inverted range (lower above upper) clamps to zero rows.
  EXPECT_DOUBLE_EQ(
      n.EstimateRange(Value(int64_t{150}), true, Value(int64_t{50}), true),
      0.0);
  // The full domain stays within the measured row budget and covers
  // essentially every row.
  const double full =
      n.EstimateRange(Value(int64_t{0}), true, Value(int64_t{199}), true);
  EXPECT_GE(full, 0.0);
  EXPECT_LE(full, static_cast<double>(stats_.Rows()) + 1.0);
  // A range outside the domain matches nothing.
  EXPECT_DOUBLE_EQ(
      n.EstimateRange(Value(int64_t{1000}), true, Value(int64_t{2000}), true),
      0.0);
}

TEST_F(TableStatisticsExtraTest, JoinEstimateStaysBoundedByRowCounts) {
  const ColumnStats& n = stats_.Column(0);
  // Self-join over 200 unique keys: at most one match per side, so the
  // estimate may not blow past the row budget.
  const double self_join = n.EstimateJoinMatches(n);
  EXPECT_GE(self_join, 0.0);
  EXPECT_LE(self_join, static_cast<double>(stats_.Rows()) + 1.0);
}

TEST_F(TableStatisticsExtraTest, DistinctRowsEstimateTracksUniqueKeys) {
  // n has 200 distinct values; the group estimate should be near 200 (NULL
  // included), never orders of magnitude off.
  const double groups = stats_.EstimateDistinctRows({0});
  EXPECT_GE(groups, 100.0);
  EXPECT_LE(groups, 400.0);
  // The varchar column is also unique per row (key-<n>).
  const double strings = stats_.EstimateDistinctRows({1});
  EXPECT_GE(strings, 100.0);
  EXPECT_LE(strings, 400.0);
}

// T2112: the stream form must show the symbolic type, the UNMEASURED
// distinction (both counters zero = never measured, not empty), and the
// optimizer-visible fields (correlation / clustering / boundary / MCV),
// and TableStatistics must label column identity by ordinal.
TEST(ColumnStatsRenderTest, RendersSymbolicTypeAndOptimizerFields) {
  std::ostringstream unmeasured;
  unmeasured << ColumnStats(ValueType::kInt64);
  EXPECT_NE(unmeasured.str().find("Type: Integer"), std::string::npos)
      << unmeasured.str();
  EXPECT_NE(unmeasured.str().find("UNMEASURED"), std::string::npos)
      << unmeasured.str();

  const ColumnStats measured = ColumnStats::FromRawParts(
      ValueType::kInt64, /*non_null_count=*/4, /*null_count=*/1,
      /*distinct_count=*/2,
      /*histogram=*/
      {HistogramBucket{
          .lower = Value(1), .upper = Value(9), .count = 3, .distinct = 2}},
      /*lowest_values=*/{ValueFrequency{.value = Value(1), .count = 3}},
      /*highest_values=*/{ValueFrequency{.value = Value(9), .count = 1}},
      /*most_common_values=*/{ValueFrequency{.value = Value(1), .count = 3}},
      /*correlation=*/1.0);
  std::ostringstream oss;
  oss << measured;
  const std::string text = oss.str();
  EXPECT_EQ(text.find("UNMEASURED"), std::string::npos) << text;
  EXPECT_NE(text.find("Correlation: 1"), std::string::npos) << text;
  EXPECT_NE(text.find("Clustering: "), std::string::npos) << text;
  EXPECT_NE(text.find("Lowest: ["), std::string::npos) << text;
  EXPECT_NE(text.find("Highest: ["), std::string::npos) << text;
  EXPECT_NE(text.find("MostCommon: ["), std::string::npos) << text;
}

TEST(VectorColumnStatisticsTest,
     DeserializeRejectsCorruptCountsNegativeRadiusAndOverflow) {
  std::string v1;
  std::string v2;
  ASSERT_SUCCESS(EncodeVectorPayload(std::vector<float>{1.0F, 0.0F}, &v1));
  ASSERT_SUCCESS(EncodeVectorPayload(std::vector<float>{0.0F, 1.0F}, &v2));
  std::vector<std::optional<std::string_view>> payloads = {v1, v2};
  ASSIGN_OR_ASSERT_FAIL(VectorColumnStatistics, stats,
                        VectorColumnStatistics::Build(2, payloads));
  std::string blob;
  ASSERT_SUCCESS(stats.Serialize(&blob));
  ASSERT_GT(blob.size(), VectorColumnStatistics::kHeaderBytes);

  // Patch max_euclid_dist of centroid 0 to -100.0.
  std::string neg_radius_blob = blob;
  const size_t radius_off = VectorColumnStatistics::kHeaderBytes +
                            (2 * sizeof(uint32_t)) + sizeof(uint64_t);
  const double neg_radius = -100.0;
  std::memcpy(neg_radius_blob.data() + radius_off, &neg_radius, sizeof(double));

  auto neg_res = VectorColumnStatistics::Deserialize(neg_radius_blob);

  EXPECT_FALSE(neg_res.HasValue());
  EXPECT_EQ(neg_res.GetStatus().GetCode(), StatusCode::kCorrupt);

  // Patch null_count = UINT64_MAX and zero_count = 2 so null+zero wraps to 1.
  std::string wrap_counts_blob = blob;
  const uint64_t max_u64 = std::numeric_limits<uint64_t>::max();
  const uint64_t two = 2;
  std::memcpy(wrap_counts_blob.data() + 18, &max_u64, sizeof(uint64_t));
  std::memcpy(wrap_counts_blob.data() + 26, &two, sizeof(uint64_t));

  auto wrap_res = VectorColumnStatistics::Deserialize(wrap_counts_blob);

  EXPECT_FALSE(wrap_res.HasValue());
  EXPECT_EQ(wrap_res.GetStatus().GetCode(), StatusCode::kCorrupt);

  // Direct in-memory EstimateCosineRangeSelectivity must also guard overflow.
  VectorColumnStatistics poisoned = stats;
  poisoned.total_rows = 10;
  poisoned.null_count = max_u64;
  poisoned.zero_count = 2;
  const std::vector<float> q = {1.0F, 0.0F};
  EXPECT_EQ(poisoned.EstimateCosineRangeSelectivity(q, 2.0), 0.0);

  // Forged 32-bit wrap payload: dim=2 (88B/centroid), ncentroids=(1<<29)+1,
  // 88B payload.
  std::string overflow_blob(VectorColumnStatistics::kHeaderBytes + 88, '\0');
  const uint32_t magic = VectorColumnStatistics::kFormatMagic;
  const uint32_t version = VectorColumnStatistics::kFormatVersion;
  const uint16_t dim = 2;
  const uint32_t forged_ncentroids = (uint32_t{1} << 29) + 1U;
  std::memcpy(overflow_blob.data() + 0, &magic, 4);
  std::memcpy(overflow_blob.data() + 4, &version, 4);
  std::memcpy(overflow_blob.data() + 8, &dim, 2);
  std::memcpy(overflow_blob.data() + 42, &forged_ncentroids, 4);

  auto overflow_res = VectorColumnStatistics::Deserialize(overflow_blob);

  EXPECT_FALSE(overflow_res.HasValue());
  EXPECT_EQ(overflow_res.GetStatus().GetCode(), StatusCode::kCorrupt);
}

TEST(VectorColumnStatisticsTest, BuildStreamsWithBoundedSampleAndExactCounts) {
  std::vector<std::string> encoded;
  encoded.reserve(60);
  for (int i = 0; i < 60; ++i) {
    std::string s;
    ASSERT_SUCCESS(EncodeVectorPayload(
        std::vector<float>{static_cast<float>(i + 1), 1.0F}, &s));
    encoded.push_back(std::move(s));
  }
  std::string zero_v;
  ASSERT_SUCCESS(EncodeVectorPayload(std::vector<float>{0.0F, 0.0F}, &zero_v));
  std::vector<std::optional<std::string_view>> payloads;
  payloads.emplace_back(std::nullopt);
  payloads.emplace_back(zero_v);
  for (const std::string& s : encoded) {
    payloads.emplace_back(s);
  }

  ASSIGN_OR_ASSERT_FAIL(
      VectorColumnStatistics, stats,
      VectorColumnStatistics::Build(2, payloads,
                                    VectorColumnStatistics::kDefaultByteBudget,
                                    /*seed=*/7, /*max_sample_rows=*/10));

  EXPECT_EQ(stats.total_rows, 62U);
  EXPECT_EQ(stats.null_count, 1U);
  EXPECT_EQ(stats.zero_count, 1U);
  EXPECT_EQ(stats.sample_count, 10U);
  uint64_t total_assigned = 0;
  for (const auto& cs : stats.centroids) {
    total_assigned += cs.count;
    uint64_t hist_sum = 0;
    for (uint64_t b : cs.hist_bins) {
      hist_sum += b;
    }
    EXPECT_EQ(hist_sum, cs.count);
  }
  EXPECT_EQ(total_assigned, 60U);
}

TEST(LpBoundStatisticsTest, MaximumFrequencyDoesNotRequireSortedInput) {
  const auto stats =
      ColumnStats::FromRawParts(ValueType::kInt64, 1001, 0, 2, {}, {}, {},
                                {{Value(1), 1}, {Value(2), 1000}}, 0.0);

  EXPECT_DOUBLE_EQ(stats.DegreeLinfNorm(), 1000.0);
}

TEST(StreamingStatsCollectorTest, RefinesFrequentKeysBeyondReservoir) {
  Schema schema("fact", {Column("fk", ValueType::kInt64)});
  StreamingStatsCollector collector(schema);
  for (int i = 0; i < 20003; ++i) {
    collector.BeginRow();
    collector.AddInt(0, i % 3 == 0 ? -11 : i % 67);
  }

  const auto stats = collector.FinishStats();

  ASSERT_EQ(stats.size(), 1U);
  ASSERT_FALSE(stats[0].MostCommonValues().empty());
  EXPECT_EQ(stats[0].MostCommonValues().front().value, Value(-11));
  EXPECT_EQ(stats[0].MostCommonValues().front().count, 6668U);
  EXPECT_DOUBLE_EQ(stats[0].EstimateEqual(Value(-11)), 6668.0);
  EXPECT_DOUBLE_EQ(stats[0].DegreeLinfNorm(), 6668.0);
}

TEST(StreamingStatsCollectorTest, MovedFromCollectorIsEmpty) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  StreamingStatsCollector source(schema);
  source.AddRow(Row({Value(5)}));

  StreamingStatsCollector target(std::move(source));

  EXPECT_EQ(target.RowCount(), 1U);
  // The moved-from collector retains an empty, usable state.
  // NOLINTBEGIN(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
  EXPECT_EQ(source.RowCount(), 0U);
  EXPECT_TRUE(source.FinishStats().empty());
  source = std::move(target);
  EXPECT_EQ(source.RowCount(), 1U);
  EXPECT_EQ(target.RowCount(), 0U);
  // NOLINTEND(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
}

TEST(LpBoundStatisticsTest, NormsAndHolderJoinUpperBound) {
  Schema fk_schema("fk", {Column("k", ValueType::kInt64)});
  StreamingStatsCollector fk_col(fk_schema);
  // 1000 rows: heavy key 0 appears 500 times, keys 1..500 appear once each.
  for (int i = 0; i < 500; ++i) {
    fk_col.BeginRow();
    fk_col.AddInt(0, 0);
  }
  for (int i = 1; i <= 500; ++i) {
    fk_col.BeginRow();
    fk_col.AddInt(0, i);
  }
  const auto fk_stats = fk_col.FinishStats();
  ASSERT_EQ(fk_stats.size(), 1U);
  EXPECT_DOUBLE_EQ(fk_stats[0].DegreeLinfNorm(), 500.0);
  // sqrt(500^2 + 500 * 1^2) = sqrt(250500) ~= 500.49975
  EXPECT_NEAR(fk_stats[0].DegreeL2Norm(), std::sqrt(250500.0), 1e-6);

  Schema pk_schema("pk", {Column("k", ValueType::kInt64)});
  StreamingStatsCollector pk_col(pk_schema);
  // 500 unique keys: Linf = 1, L2 = sqrt(500).
  for (int i = 0; i < 500; ++i) {
    pk_col.BeginRow();
    pk_col.AddInt(0, i);
  }
  const auto pk_stats = pk_col.FinishStats();
  ASSERT_EQ(pk_stats.size(), 1U);
  EXPECT_DOUBLE_EQ(pk_stats[0].DegreeLinfNorm(), 1.0);
  EXPECT_NEAR(pk_stats[0].DegreeL2Norm(), std::sqrt(500.0), 1e-6);

  // FK-PK join: L1_fk * Linf_pk = 1000 * 1 = 1000 (exact upper bound, far
  // tighter than L2_fk * L2_pk ~= 11,191 or cross = 500,000).
  EXPECT_DOUBLE_EQ(fk_stats[0].EstimateLpJoinUpperBound(pk_stats[0]), 1000.0);

  // Skewed many-to-many join: L2_fk * L2_skew2 beats L1 * Linf when both
  // sides have moderate max degree but concentrated mass.
  Schema m2m_schema("m2m", {Column("k", ValueType::kInt64)});
  StreamingStatsCollector m2m_col(m2m_schema);
  // 200 distinct keys each appearing 5 times: L1 = 1000, Linf = 5, L2 =
  // sqrt(5000) ~= 70.71.
  for (int i = 0; i < 200; ++i) {
    for (int j = 0; j < 5; ++j) {
      m2m_col.BeginRow();
      m2m_col.AddInt(0, i);
    }
  }
  const auto m2m_stats = m2m_col.FinishStats();
  // L1*Linf = 1000*5 = 5000, L2*L2 = 5000 (exact!), cross = 1,000,000.
  EXPECT_NEAR(m2m_stats[0].EstimateLpJoinUpperBound(m2m_stats[0]), 5000.0,
              1e-6);
}

TEST(LpBoundStatisticsTest,
     FallbackL2IsUpperBoundAndDegreeNormsPersistAcrossSerialization) {
  // 6 heavy keys of count 1000 + 10000 singletons (N=16000, NDV=10006).
  // Only 5 MCVs are stored; true self-join size = 6 * 1000^2 + 10000 = 6010000.
  const auto unmeasured =
      ColumnStats::FromRawParts(ValueType::kInt64, 16000, 0, 10006, {}, {}, {},
                                {{Value(1), 1000},
                                 {Value(2), 1000},
                                 {Value(3), 1000},
                                 {Value(4), 1000},
                                 {Value(5), 1000}},
                                0.0);

  EXPECT_GE(unmeasured.EstimateLpJoinUpperBound(unmeasured), 6010000.0);

  const Schema schema("lp_persist", {Column("k", ValueType::kInt64)});
  StreamingStatsCollector collector(schema);
  for (int k = 1; k <= 6; ++k) {
    for (int i = 0; i < 50; ++i) {
      collector.BeginRow();
      collector.AddInt(0, k);
    }
  }
  for (int k = 100; k < 200; ++k) {
    collector.BeginRow();
    collector.AddInt(0, k);
  }
  TableStatistics orig(schema);
  orig.Assign(collector.RowCount(), collector.FinishStats());
  const double expected_l2 = orig.Column(0).DegreeL2Norm();
  const double expected_linf = orig.Column(0).DegreeLinfNorm();

  std::stringstream stream;
  Encoder encoder(stream);
  encoder << orig;
  TableStatistics decoded(schema);
  Decoder decoder(stream);
  decoder >> decoded;

  ASSERT_FALSE(decoder.Failed());
  EXPECT_DOUBLE_EQ(decoded.Column(0).DegreeL2Norm(), expected_l2);
  EXPECT_DOUBLE_EQ(decoded.Column(0).DegreeLinfNorm(), expected_linf);
  EXPECT_GE(decoded.Column(0).EstimateLpJoinUpperBound(decoded.Column(0)),
            static_cast<double>(6 * 50 * 50 + 100));
}

TEST(LpBoundStatisticsTest,
     SelectiveScalingPreservesConservativeLpJoinUpperBound) {
  const Schema schema("skew_scale", {Column("k", ValueType::kInt64)});
  StreamingStatsCollector collector(schema);
  // Value 1 appears 100 times + 990 singletons (N=1090, Linf=100, L2~=104.83).
  for (int i = 0; i < 100; ++i) {
    collector.BeginRow();
    collector.AddInt(0, 1);
  }
  for (int i = 2; i <= 991; ++i) {
    collector.BeginRow();
    collector.AddInt(0, i);
  }
  TableStatistics base(schema);
  base.Assign(collector.RowCount(), collector.FinishStats());

  const TableStatistics scaled_rows = base.ScaleToRows(100);
  const TableStatistics scaled_card = base.ScaleCardinality(100);

  // If a selective filter keeps the 100 copies of value 1, the true self-join
  // size is 100 * 100 = 10000. The Holder upper bound must not fall below it.
  EXPECT_GE(
      scaled_rows.Column(0).EstimateLpJoinUpperBound(scaled_rows.Column(0)),
      10000.0);
  EXPECT_GE(
      scaled_card.Column(0).EstimateLpJoinUpperBound(scaled_card.Column(0)),
      10000.0);
}

}  // namespace tinylamb
