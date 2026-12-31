/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Extra TableStatistics coverage beyond table_statistics_test.cpp: the shape
// of the public estimators on a known uniform column (monotonicity, domain
// bounds, inversion clamps) and the distinct-rows group estimate.
#include <gtest/gtest.h>

#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/crc32c.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/memory_budget.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/serdes.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/unary_expression.hpp"
#include "table/stats/extended_stats.hpp"
#include "table/stats/hll_sketch.hpp"
#include "table/table_statistics.hpp"
#include "table/vector_statistics.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/constraint.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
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
  std::vector<std::string> sample = {v1, v2};
  std::vector<std::optional<std::string_view>> payloads = {v1, v2};
  ASSIGN_OR_ASSERT_FAIL(
      VectorColumnStatistics, stats,
      VectorColumnStatistics::BuildCentroidsFromSample(2, sample));
  for (const auto& p : payloads) {
    ASSERT_SUCCESS(stats.AccumulateRow(p));
  }
  for (const auto& p : payloads) {
    ASSERT_SUCCESS(stats.AccumulateHistogramRow(p));
  }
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

  std::vector<std::string> sample(encoded.begin(), encoded.begin() + 10);
  ASSIGN_OR_ASSERT_FAIL(
      VectorColumnStatistics, stats,
      VectorColumnStatistics::BuildCentroidsFromSample(
          2, sample, VectorColumnStatistics::kDefaultByteBudget, /*seed=*/7));
  for (const auto& p : payloads) {
    ASSERT_SUCCESS(stats.AccumulateRow(p));
  }
  for (const auto& p : payloads) {
    ASSERT_SUCCESS(stats.AccumulateHistogramRow(p));
  }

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
  ASSERT_EQ(m2m_stats.size(), 1U);
  EXPECT_DOUBLE_EQ(m2m_stats[0].DegreeLinfNorm(), 5.0);
  EXPECT_NEAR(m2m_stats[0].DegreeL2Norm(), std::sqrt(5000.0), 1e-6);
}

TEST(LpBoundStatisticsTest, LargePopulationKillswitchAndLinfNoInflation) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  constexpr int kRows = 20000;

  StreamingStatsCollector unique_with_sketch(schema);
  for (int i = 0; i < kRows; ++i) {
    unique_with_sketch.BeginRow();
    unique_with_sketch.AddInt(0, i);
  }
  const auto unique_stats = unique_with_sketch.FinishStats();

  ASSERT_EQ(unique_stats.size(), 1U);
  EXPECT_LE(unique_stats[0].DegreeLinfNorm(), 2.0);
  EXPECT_GE(unique_stats[0].DegreeL2Norm(), std::sqrt(kRows) * 0.5);
  EXPECT_LE(unique_stats[0].DegreeL2Norm(), std::sqrt(kRows) * 2.0);

  ScopedEnvVar disable_sketch("TINYLAMB_DISABLE_SUBLIME_SKETCH", "1");
  StreamingStatsCollector skewed_no_sketch(schema);
  for (int i = 0; i < 4000; ++i) {
    skewed_no_sketch.BeginRow();
    skewed_no_sketch.AddInt(0, 0);
  }
  for (int i = 1; i <= 16000; ++i) {
    skewed_no_sketch.BeginRow();
    skewed_no_sketch.AddInt(0, i);
  }
  const auto skewed_stats = skewed_no_sketch.FinishStats();

  ASSERT_EQ(skewed_stats.size(), 1U);
  EXPECT_GE(skewed_stats[0].DegreeLinfNorm(), 1000.0);
  EXPECT_LE(skewed_stats[0].DegreeLinfNorm(), static_cast<double>(kRows));
  EXPECT_GE(skewed_stats[0].DegreeL2Norm(), 1000.0);
  EXPECT_LE(skewed_stats[0].DegreeL2Norm(), static_cast<double>(kRows));
}

TEST(LpBoundStatisticsTest, SublimeSketchBailsOutSafelyOnHighCardinality) {
  ScopedEnvVar enable_sketch("TINYLAMB_DISABLE_SUBLIME_SKETCH", "0");
  const Schema schema("hc", {Column("k", ValueType::kInt64)});
  StreamingStatsCollector collector(schema);
  constexpr int kRows = 25000;

  for (int i = 0; i < kRows; ++i) {
    collector.BeginRow();
    collector.AddInt(0, static_cast<int64_t>(i) * 2654435761LL);
  }
  const auto stats = collector.FinishStats();

  ASSERT_EQ(stats.size(), 1U);
  EXPECT_LE(stats[0].DegreeLinfNorm(), 2.0);
  EXPECT_GT(stats[0].DegreeL2Norm(), 0.0);
  EXPECT_LE(stats[0].DegreeL2Norm(), static_cast<double>(kRows));
}

namespace {

std::string BuildRawColV9(uint64_t magic, ValueType type, slot_t flags,
                          uint8_t collation, uint64_t nn, uint64_t nulls,
                          uint64_t ndv, uint64_t base_ndv, double corr,
                          double l2, double linf, double width,
                          uint64_t nans = 0, uint8_t syn_flags = 0,
                          double l1 = -1.0, double l4 = -1.0,
                          double l2_est = -1.0) {
  const double eff_l1 = l1 < 0.0 ? static_cast<double>(nn) : l1;
  const double eff_l4 = l4 < 0.0 ? l2 : l4;
  const double eff_est = l2_est < 0.0 ? l2 : l2_est;
  std::string out;
  Encoder enc(out);
  enc << magic << type << flags << collation << nn << nulls << nans << ndv
      << base_ndv << uint64_t{0} << syn_flags << uint32_t{0} << uint32_t{0}
      << uint32_t{0} << uint32_t{0} << corr << width << eff_l1 << l2 << eff_l4
      << linf << eff_est;
  return out;
}

std::string ResealTlcsCrc(std::string blob) {
  if (blob.size() < 4) {
    return blob;
  }
  const size_t body_len = blob.size() - 4;
  const uint32_t crc = Crc32C(blob.data(), body_len);
  SerializeU32(blob.data() + body_len, crc);
  return blob;
}

ColumnStats CollectInt64(const std::vector<int64_t>& vals) {
  const Schema sc("t", {Column("k", ValueType::kInt64)});
  StreamingStatsCollector c(sc);
  for (int64_t v : vals) {
    c.BeginRow();
    c.AddInt(0, v);
    c.EndRow();
  }
  return c.FinishStats().at(0);
}

Expression Eq(std::string_view col, const Value& v) {
  return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                             ConstantValueExp(v));
}

Expression Cmp(std::string_view col, BinaryOperation op, const Value& v) {
  return BinaryExpressionExp(ColumnValueExp(col), op, ConstantValueExp(v));
}

Expression And(Expression a, Expression b) {
  return BinaryExpressionExp(std::move(a), BinaryOperation::kAnd, std::move(b));
}

Expression Or(Expression a, Expression b) {
  return BinaryExpressionExp(std::move(a), BinaryOperation::kOr, std::move(b));
}

}  // namespace

TEST(StatsV9CodecTest, ColumnStatsFailsClosedOnCorruptPayloads) {
  auto sparse_hll = std::make_shared<stats::HllSketch>();
  for (uint64_t i = 1; i <= 20; ++i) {
    sparse_hll->AddHash(i * 0x9E3779B97F4A7C15ULL);
  }
  ASSERT_FALSE(sparse_hll->IsDense());
  stats::HllSketch sparse_copy(*sparse_hll);
  sparse_copy.Merge(sparse_copy);
  EXPECT_EQ(sparse_copy, *sparse_hll);

  auto dense_hll = std::make_shared<stats::HllSketch>();
  for (uint64_t i = 1; i <= 1000; ++i) {
    dense_hll->AddHash(i * 0x9E3779B97F4A7C15ULL);
  }
  ASSERT_TRUE(dense_hll->IsDense());
  stats::HllSketch dense_copy(*dense_hll);
  dense_copy.Merge(dense_copy);
  EXPECT_EQ(dense_copy, *dense_hll);

  for (const auto& hll : {sparse_hll, dense_hll}) {
    ColumnStats cs = ColumnStats::FromRawParts(
        ValueType::kInt64, 100, 5, 40,
        {{Value(int64_t{1}), Value(int64_t{10}), 50, 10, 7, 2},
         {Value(int64_t{15}), Value(int64_t{50}), 30, 29, 3, 1}},
        {{Value(int64_t{1}), 2, false}}, {{Value(int64_t{50}), 3, false}},
        {{Value(int64_t{99}), 20, false}}, -0.5, 22.0, 20.0, 8.0, 0, true, true,
        false, 80, hll, false);
    cs.SetMinMax(ColumnMinMax{.min_value = Value(int64_t{1}),
                              .max_value = Value(int64_t{99}),
                              .min_exact = true,
                              .max_exact = true});
    cs.SetCompressedBytes(4096);
    cs.SetSynopsisFlags(kSynopsisHas | kSynopsisMonotonic);
    cs.SetNormsV9(100.0, 22.0, 20.5, 20.0, 21.0, true, true);
    ASSIGN_OR_ASSERT_FAIL(std::string, enc, TryEncode(cs));
    ASSIGN_OR_ASSERT_FAIL(ColumnStats, dec, Decode<ColumnStats>(enc));
    EXPECT_EQ(dec, cs);
    EXPECT_FALSE(Decode<ColumnStats>(enc.substr(0, enc.size() - 1)).HasValue());
    EXPECT_FALSE(Decode<ColumnStats>(enc + '\0').HasValue());
  }

  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const std::string valid =
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 5, 5,
                    0.2, 3.0, 2.0, 8.0);
  ASSERT_TRUE(Decode<ColumnStats>(valid).HasValue());

  const std::vector<std::string> bad_payloads = {
      // Legacy v7 & v8 magics + bit-flipped v9 magic.
      BuildRawColV9(0x544C535441545302ULL, ValueType::kInt64, 0x0001, 0, 10, 0,
                    5, 5, 0.0, 0.0, 0.0, 8.0),
      BuildRawColV9(0x544C5354434F4C38ULL, ValueType::kInt64, 0x0001, 0, 10, 0,
                    5, 5, 0.0, 0.0, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9 ^ 1ULL, ValueType::kInt64, 0x0001, 0, 10,
                    0, 5, 5, 0.0, 0.0, 0.0, 8.0),
      // Reserved flag bits 13..15.
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x2001, 0, 10, 0, 5, 5,
                    0.0, 0.0, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x8001, 0, 10, 0, 5, 5,
                    0.0, 0.0, 0.0, 8.0),
      // Type-flag / collation mismatches.
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 2, 10, 0, 5, 5,
                    0.0, 0.0, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kDouble, 0x0021, 0, 10, 0, 5,
                    5, 0.0, 0.0, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0041, 0, 10, 0, 5, 5,
                    0.0, 0.0, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kVarChar, 0x0041, 2, 10, 0, 5,
                    5, 0.0, 0.0, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x00A1, 0, 10, 0, 5, 5,
                    0.0, 0.0, 0.0, 8.0),
      // nan_count / ndv / synopsis_flags.
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 5, 5,
                    0.0, 0.0, 0.0, 8.0, /*nans=*/1),
      BuildRawColV9(kStatsColMagicV9, ValueType::kDouble, 0x0001, 0, 10, 0, 5,
                    5, 0.0, 0.0, 0.0, 8.0, /*nans=*/11),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 11,
                    11, 0.0, 0.0, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 5, 5,
                    0.0, 0.0, 0.0, 8.0, 0, /*syn_flags=*/0x02),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 5, 5,
                    0.0, 0.0, 0.0, 8.0, 0, /*syn_flags=*/0x11),
      // Scalars & norms.
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 5, 5,
                    1.5, 0.0, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 5, 5,
                    nan, 0.0, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 5, 5,
                    -inf, 0.0, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 5, 5,
                    0.0, -1.0, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 5, 5,
                    0.0, inf, 0.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 5, 5,
                    0.0, 0.0, nan, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0001, 0, 10, 0, 5, 5,
                    0.0, 0.0, 0.0, -0.5),
      // norms_exact_upper without linf_exact_upper, l1 < nn, l4 > l2, l2_est >
      // l2.
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0003, 0, 10, 0, 5, 5,
                    0.0, 5.0, 2.0, 8.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0007, 0, 10, 0, 5, 5,
                    0.0, 5.0, 2.0, 8.0, 0, 0, /*l1=*/9.0, 4.0, 4.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0007, 0, 10, 0, 5, 5,
                    0.0, 5.0, 2.0, 8.0, 0, 0, 10.0, /*l4=*/6.0, 4.0),
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0007, 0, 10, 0, 5, 5,
                    0.0, 5.0, 2.0, 8.0, 0, 0, 10.0, 4.0, /*l2_est=*/5.5),
  };
  for (size_t i = 0; i < bad_payloads.size(); ++i) {
    const auto res = Decode<ColumnStats>(bad_payloads[i]);
    EXPECT_FALSE(res.HasValue()) << "case " << i;
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kCorrupt) << "case " << i;
  }

  auto make_col = [](ValueType vt, slot_t flags, uint64_t nn, uint64_t nans,
                     auto body_fn) {
    std::string raw;
    Encoder enc(raw);
    enc << kStatsColMagicV9 << vt << flags << uint8_t{0} << nn << uint64_t{0}
        << nans << std::min<uint64_t>(nn, 5) << uint64_t{5} << uint64_t{0}
        << uint8_t{0};
    body_fn(enc);
    enc << 0.0 << 8.0 << static_cast<double>(nn) << 0.0 << 0.0 << 0.0 << 0.0;
    return raw;
  };
  // has_exact_minmax rejected when all-NaN or min_exact && min_truncated.
  EXPECT_FALSE(Decode<ColumnStats>(make_col(ValueType::kDouble, 0x0101, 4, 4,
                                            [](Encoder& e) {
                                              e << uint8_t{0} << Value(1.0)
                                                << Value(2.0) << uint32_t{0}
                                                << uint32_t{0} << uint32_t{0}
                                                << uint32_t{0};
                                            }))
                   .HasValue());
  EXPECT_FALSE(Decode<ColumnStats>(make_col(ValueType::kInt64, 0x0101, 10, 0,
                                            [](Encoder& e) {
                                              e << uint8_t{0x05}
                                                << Value(int64_t{1})
                                                << Value(int64_t{2})
                                                << uint32_t{0} << uint32_t{0}
                                                << uint32_t{0} << uint32_t{0};
                                            }))
                   .HasValue());
  // lower_repeat + upper_repeat > count, distinct==1 with lower<upper,
  // touching closed buckets (rejected) vs open-lower (accepted).
  EXPECT_FALSE(Decode<ColumnStats>(make_col(ValueType::kInt64, 0x0001, 10, 0,
                                            [](Encoder& e) {
                                              e << uint32_t{1}
                                                << Value(int64_t{1})
                                                << Value(int64_t{5})
                                                << uint64_t{10} << uint64_t{5}
                                                << uint64_t{6} << uint64_t{6}
                                                << uint8_t{0x03} << uint32_t{0}
                                                << uint32_t{0} << uint32_t{0};
                                            }))
                   .HasValue());
  EXPECT_FALSE(Decode<ColumnStats>(make_col(ValueType::kInt64, 0x0001, 10, 0,
                                            [](Encoder& e) {
                                              e << uint32_t{1}
                                                << Value(int64_t{1})
                                                << Value(int64_t{5})
                                                << uint64_t{10} << uint64_t{1}
                                                << uint64_t{10} << uint64_t{10}
                                                << uint8_t{0x03} << uint32_t{0}
                                                << uint32_t{0} << uint32_t{0};
                                            }))
                   .HasValue());
  auto touching = [&](uint8_t second_flags) {
    return make_col(ValueType::kInt64, 0x0001, 10, 0, [&](Encoder& e) {
      e << uint32_t{2} << Value(int64_t{1}) << Value(int64_t{5}) << uint64_t{5}
        << uint64_t{3} << uint64_t{1} << uint64_t{1} << uint8_t{0x03}
        << Value(int64_t{5}) << Value(int64_t{10}) << uint64_t{5} << uint64_t{2}
        << uint64_t{0} << uint64_t{1} << second_flags << uint32_t{0}
        << uint32_t{0} << uint32_t{0};
    });
  };
  EXPECT_FALSE(Decode<ColumnStats>(touching(0x03)).HasValue());
  EXPECT_TRUE(Decode<ColumnStats>(touching(0x02)).HasValue());

  // ValueFrequency count==0, has_full_hash without truncated, NaN in MCV,
  // and UINT64 tag mismatch all fail closed.
  EXPECT_FALSE(Decode<ColumnStats>(make_col(ValueType::kInt64, 0x0001, 10, 0,
                                            [](Encoder& e) {
                                              e << uint32_t{0} << uint32_t{1}
                                                << Value(int64_t{1})
                                                << uint64_t{0} << uint8_t{0}
                                                << uint32_t{0} << uint32_t{0};
                                            }))
                   .HasValue());
  EXPECT_FALSE(Decode<ColumnStats>(make_col(ValueType::kInt64, 0x0001, 10, 0,
                                            [](Encoder& e) {
                                              e << uint32_t{0} << uint32_t{1}
                                                << Value(int64_t{1})
                                                << uint64_t{2} << uint8_t{0x02}
                                                << uint32_t{10} << uint64_t{9}
                                                << uint32_t{0} << uint32_t{0};
                                            }))
                   .HasValue());
  EXPECT_FALSE(Decode<ColumnStats>(make_col(ValueType::kDouble, 0x0001, 10, 1,
                                            [&](Encoder& e) {
                                              e << uint32_t{0} << uint32_t{0}
                                                << uint32_t{0} << uint32_t{1}
                                                << Value(nan) << uint64_t{1}
                                                << uint8_t{0};
                                            }))
                   .HasValue());
  EXPECT_FALSE(
      Decode<ColumnStats>(make_col(ValueType::kInt64, 0x0001, 10, 0,
                                   [](Encoder& e) {
                                     e << uint32_t{0} << uint32_t{0}
                                       << uint32_t{0} << uint32_t{1}
                                       << Value(int64_t{1}).WithUnsigned()
                                       << uint64_t{2} << uint8_t{0};
                                   }))
          .HasValue());

  // HLL corrupt payloads: mode=2, sparse>256, unsorted, dup, dense reg>53.
  const std::string hll_prefix =
      BuildRawColV9(kStatsColMagicV9, ValueType::kInt64, 0x0401, 0, 10, 0, 5, 5,
                    0.0, 0.0, 0.0, 8.0);
  auto with_hll = [&](auto fn) {
    std::string tail;
    Encoder enc(tail);
    fn(enc);
    return hll_prefix + tail;
  };
  EXPECT_FALSE(Decode<ColumnStats>(with_hll([](Encoder& e) {
                 e << uint8_t{2};
               })).HasValue());
  EXPECT_FALSE(Decode<ColumnStats>(with_hll([](Encoder& e) {
                 e << uint8_t{0} << uint16_t{257};
               })).HasValue());
  EXPECT_FALSE(Decode<ColumnStats>(with_hll([](Encoder& e) {
                 e << uint8_t{0} << uint16_t{2} << uint64_t{20} << uint64_t{10};
               })).HasValue());
  EXPECT_FALSE(Decode<ColumnStats>(with_hll([](Encoder& e) {
                 e << uint8_t{0} << uint16_t{2} << uint64_t{10} << uint64_t{10};
               })).HasValue());
  EXPECT_FALSE(Decode<ColumnStats>(with_hll([](Encoder& e) {
                 e << uint8_t{1};
                 for (size_t i = 0; i < stats::HllSketch::kNumRegisters; ++i) {
                   e << static_cast<uint8_t>(i == 7 ? 54 : 0);
                 }
               })).HasValue());
}

TEST(StatsV9CodecTest, FunctionalDepsSampleChunksAndTlcsBundleFailClosed) {
  const std::vector<stats::FunctionalDependencyStat> fds = {
      {{0}, 1, 1.0, 64, true}, {{0, 1}, 2, 0.95, 32, false}};
  ASSIGN_OR_ASSERT_FAIL(std::string, fd_enc, EncodeFunctionalDepsV9(fds, 3));
  ASSIGN_OR_ASSERT_FAIL(std::vector<stats::FunctionalDependencyStat>, fd_dec,
                        DecodeFunctionalDepsV9(fd_enc, 3));
  EXPECT_EQ(fd_dec, fds);
  EXPECT_FALSE(
      DecodeFunctionalDepsV9(fd_enc, 3, /*table_is_sampled=*/true).HasValue());
  EXPECT_FALSE(DecodeFunctionalDepsV9(fd_enc.substr(0, fd_enc.size() - 1), 3)
                   .HasValue());
  EXPECT_FALSE(DecodeFunctionalDepsV9(fd_enc + '\0', 3).HasValue());

  auto make_fd_raw = [](uint64_t magic, auto fn) {
    std::string s;
    Encoder e(s);
    e << magic;
    fn(e);
    return s;
  };
  const double nan = std::numeric_limits<double>::quiet_NaN();
  EXPECT_FALSE(
      DecodeFunctionalDepsV9(make_fd_raw(0x544C535446443038ULL,
                                         [](Encoder& e) { e << uint32_t{1}; }),
                             3)
          .HasValue());
  EXPECT_FALSE(
      DecodeFunctionalDepsV9(
          make_fd_raw(kStatsFdMagicV9, [](Encoder& e) { e << uint32_t{0}; }), 3)
          .HasValue());
  EXPECT_FALSE(DecodeFunctionalDepsV9(make_fd_raw(kStatsFdMagicV9,
                                                  [&](Encoder& e) {
                                                    e << uint32_t{1}
                                                      << uint8_t{0}
                                                      << uint16_t{1}
                                                      << uint16_t{0}
                                                      << uint16_t{1} << nan
                                                      << uint32_t{10};
                                                  }),
                                      3)
                   .HasValue());
  EXPECT_FALSE(DecodeFunctionalDepsV9(make_fd_raw(kStatsFdMagicV9,
                                                  [](Encoder& e) {
                                                    e << uint32_t{1}
                                                      << uint8_t{0x02}
                                                      << uint16_t{1}
                                                      << uint16_t{0}
                                                      << uint16_t{1} << 1.0
                                                      << uint32_t{10};
                                                  }),
                                      3)
                   .HasValue());
  EXPECT_FALSE(DecodeFunctionalDepsV9(make_fd_raw(kStatsFdMagicV9,
                                                  [](Encoder& e) {
                                                    e << uint32_t{1}
                                                      << uint8_t{0}
                                                      << uint16_t{1}
                                                      << uint16_t{0}
                                                      << uint16_t{1} << 1.0
                                                      << uint32_t{0};
                                                  }),
                                      3)
                   .HasValue());
  EXPECT_FALSE(DecodeFunctionalDepsV9(
                   make_fd_raw(kStatsFdMagicV9,
                               [](Encoder& e) {
                                 e << uint32_t{2} << uint8_t{0} << uint16_t{1}
                                   << uint16_t{0} << uint16_t{1} << 1.0
                                   << uint32_t{10} << uint8_t{0} << uint16_t{1}
                                   << uint16_t{0} << uint16_t{1} << 0.9
                                   << uint32_t{10};
                               }),
                   3)
                   .HasValue());

  RowSampleData sample;
  sample.rows = {Row({Value(int64_t{1}), Value()}), Row({Value(), Value()})};
  sample.elided_col_mask = {0x02};
  sample.MarkCellTruncated(0, 0, 2);
  RowSampleData sample_padded = sample;
  sample_padded.elided_col_mask.push_back(0x00);
  sample_padded.cell_trunc_mask.push_back(0x00);
  EXPECT_EQ(sample, sample_padded);

  const std::vector<StatsColumnSpec> specs = {{.type = ValueType::kInt64},
                                              {.type = ValueType::kVarChar}};
  ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, chunks,
                        EncodeRowSampleChunksV9(sample, 2));
  ASSERT_EQ(chunks.size(), 1U);
  RowSampleData decoded_sample;
  ASSERT_SUCCESS(DecodeRowSampleChunkV9(chunks[0], specs, &decoded_sample));
  EXPECT_EQ(decoded_sample, sample);
  EXPECT_TRUE(decoded_sample.IsCellTruncated(0, 0, 2));
  EXPECT_FALSE(decoded_sample.IsCellTruncated(1, 0, 2));

  RowSampleData scratch;
  EXPECT_FALSE(DecodeRowSampleChunkV9(chunks[0].substr(0, chunks[0].size() - 1),
                                      specs, &scratch)
                   .ok());
  EXPECT_FALSE(DecodeRowSampleChunkV9(chunks[0] + '\0', specs, &scratch).ok());
  {
    // Unused high elided mask bit set (bit 2 for 2-column schema).
    std::string bad_mask;
    Encoder e(bad_mask);
    e << kStatsSampleMagicV9 << uint8_t{0} << uint32_t{1} << uint16_t{1}
      << uint8_t{0x04} << uint32_t{0} << Value(int64_t{1}) << Value("a");
    EXPECT_FALSE(DecodeRowSampleChunkV9(bad_mask, specs, &scratch).ok());
  }
  {
    // Elided column carrying a non-NULL cell is rejected.
    std::string bad_elided;
    Encoder e(bad_elided);
    e << kStatsSampleMagicV9 << uint8_t{0} << uint32_t{1} << uint16_t{1}
      << uint8_t{0x02} << uint32_t{0} << Value(int64_t{1}) << Value("a");
    EXPECT_FALSE(DecodeRowSampleChunkV9(bad_elided, specs, &scratch).ok());
  }
  {
    // Elided column with cell_trunc_mask bit set is rejected.
    std::string bad_ct;
    Encoder e(bad_ct);
    e << kStatsSampleMagicV9 << uint8_t{0} << uint32_t{1} << uint16_t{1}
      << uint8_t{0x02} << uint32_t{1} << uint8_t{0x02} << Value(int64_t{1})
      << Value();
    EXPECT_FALSE(DecodeRowSampleChunkV9(bad_ct, specs, &scratch).ok());
  }
  {
    // Mismatched cell type (kVarChar in kInt64 slot).
    std::string bad_type;
    Encoder e(bad_type);
    e << kStatsSampleMagicV9 << uint8_t{0} << uint32_t{1} << uint16_t{1}
      << uint8_t{0x00} << uint32_t{0} << Value("oops") << Value("a");
    EXPECT_FALSE(DecodeRowSampleChunkV9(bad_type, specs, &scratch).ok());
  }
  {
    // Legacy TLSTSMP8 magic.
    std::string bad_magic = chunks[0];
    bad_magic[7] = '8';
    EXPECT_FALSE(DecodeRowSampleChunkV9(bad_magic, specs, &scratch).ok());
  }

  TlcsStatsBundle bundle;
  bundle.is_measured = true;
  bundle.columns = {
      ColumnStats::FromRawParts(ValueType::kInt64, 2, 0, 2, {}, {}, {}, {},
                                1.0),
      ColumnStats::FromRawParts(ValueType::kVarChar, 2, 0, 2, {}, {}, {}, {},
                                1.0),
  };
  bundle.row_sample = std::make_shared<RowSampleData>(sample);
  bundle.functional_deps =
      std::make_shared<std::vector<stats::FunctionalDependencyStat>>(
          std::vector<stats::FunctionalDependencyStat>{{{0}, 1, 1.0, 2, true}});
  TlcsStatsBundle sampled_bundle = bundle;
  sampled_bundle.is_sampled = true;
  EXPECT_EQ(EncodeTlcsStats(sampled_bundle).GetStatus().GetCode(),
            StatusCode::kInvalidArgument);

  ASSIGN_OR_ASSERT_FAIL(std::string, tlcs_enc, EncodeTlcsStats(bundle));
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, tlcs_dec,
                        DecodeTlcsStatsV9(tlcs_enc, 2));
  EXPECT_EQ(tlcs_dec.columns, bundle.columns);
  ASSERT_NE(tlcs_dec.row_sample, nullptr);
  EXPECT_EQ(*tlcs_dec.row_sample, *bundle.row_sample);
  ASSERT_NE(tlcs_dec.functional_deps, nullptr);
  EXPECT_EQ(*tlcs_dec.functional_deps, *bundle.functional_deps);

  EXPECT_EQ(DecodeTlcsStatsV9(tlcs_enc, 1).GetStatus().GetCode(),
            StatusCode::kCorrupt);
  EXPECT_EQ(DecodeTlcsStatsV9(tlcs_enc.substr(0, tlcs_enc.size() - 1), 2)
                .GetStatus()
                .GetCode(),
            StatusCode::kCorrupt);
  EXPECT_EQ(DecodeTlcsStatsV9(tlcs_enc + '\0', 2).GetStatus().GetCode(),
            StatusCode::kCorrupt);
  std::string bad_crc = tlcs_enc;
  bad_crc.back() ^= 0x01;
  EXPECT_EQ(DecodeTlcsStatsV9(bad_crc, 2).GetStatus().GetCode(),
            StatusCode::kCorrupt);
  std::string bad_flag = tlcs_enc;
  bad_flag[sizeof(uint64_t)] = static_cast<char>(
      static_cast<uint8_t>(bad_flag[sizeof(uint64_t)]) | 0x10);
  EXPECT_EQ(DecodeTlcsStatsV9(ResealTlcsCrc(bad_flag), 2).GetStatus().GetCode(),
            StatusCode::kCorrupt);
  std::string bad_tlcs_magic = tlcs_enc;
  bad_tlcs_magic[7] = '8';
  EXPECT_EQ(
      DecodeTlcsStatsV9(ResealTlcsCrc(bad_tlcs_magic), 2).GetStatus().GetCode(),
      StatusCode::kCorrupt);
}

TEST(StatsV9CodecTest, MetaBigramCompositeExtendedAndEqualityCompleteness) {
  StatisticsMetaV9 meta{
      .is_measured = true,
      .is_sampled = false,
      .column_count = 3,
      .row_count = 100,
      .layout_generation = 7,
      .analyzed_at_ms = 123456,
      .modification_count = 4,
      .deleted_modification_count = 2,
      .sample_rate = 1.0,
      .sample_rows = 10,
      .sample_chunks = 1,
      .fd_count = 1,
      .ext_count = 3,
      .physical = PhysicalTableStats{.heap_page_count = 5,
                                     .stub_page_count = 2,
                                     .cold_page_count = 1,
                                     .heap_bytes = 2048,
                                     .tlcs_compressed_bytes = 512,
                                     .tlcs_uncompressed_bytes = 4096,
                                     .tlcs_block_count = 2},
      .index_stats = {
          IndexStats{.index_name = "a_lsm",
                     .kind = IndexStatKind::kLsm,
                     .is_unique = true,
                     .root_pid = 11,
                     .entry_count = 120,
                     .live_entries = 100,
                     .tombstone_count = 20,
                     .run_count = 2,
                     .level_count = 1,
                     .size_bytes = 4096,
                     .prefix_ndv = {10, 100},
                     .has_clustering_stats = true,
                     .leaf_page_count = 3,
                     .clustering_factor_val = 0.875},
          IndexStats{.index_name = "b_search",
                     .kind = IndexStatKind::kBigramSearch,
                     .root_pid = 12,
                     .entry_count = 500,
                     .live_entries = 480,
                     .tombstone_count = 20,
                     .prefix_ndv = {}},
          IndexStats{.index_name = "c_hnsw",
                     .kind = IndexStatKind::kHnsw,
                     .root_pid = 0,
                     .entry_count = 100,
                     .live_entries = 100,
                     .level_count = 3,
                     .prefix_ndv = {}},
      },
  };
  ASSIGN_OR_ASSERT_FAIL(std::string, meta_enc, EncodeStatsMetaV9(meta));
  ASSIGN_OR_ASSERT_FAIL(StatisticsMetaV9, meta_dec,
                        DecodeStatsMetaV9(meta_enc));
  EXPECT_EQ(meta_dec, meta);
  EXPECT_DOUBLE_EQ(meta_dec.index_stats[0].BloatRatio(), 1.2);
  EXPECT_TRUE(meta_dec.index_stats[0].has_clustering_factor());
  EXPECT_EQ(meta_dec.index_stats[0].leaf_pages(), 3U);
  EXPECT_DOUBLE_EQ(meta_dec.index_stats[0].clustering_factor(), 0.875);
  EXPECT_FALSE(meta_dec.index_stats[1].has_clustering_factor());
  EXPECT_EQ(meta_dec.index_stats[1].leaf_pages(), 0U);
  EXPECT_DOUBLE_EQ(meta_dec.index_stats[1].clustering_factor(), 0.0);
  std::string meta_v9 = meta_enc;
  meta_v9.replace(0, 8, "TLSTMET9");
  EXPECT_EQ(DecodeStatsMetaV9(meta_v9).GetStatus().GetCode(),
            StatusCode::kCorrupt);
  std::string meta_v8 = meta_enc;
  meta_v8[7] = '8';
  EXPECT_EQ(DecodeStatsMetaV9(meta_v8).GetStatus().GetCode(),
            StatusCode::kCorrupt);
  EXPECT_EQ(DecodeStatsMetaV9(std::string(kMaxStatsMetaBytes + 1, '\0'))
                .GetStatus()
                .GetCode(),
            StatusCode::kCorrupt);
  {
    StatisticsMetaV9 bad = meta;
    bad.index_stats[2].root_pid = 99;
    EXPECT_FALSE(EncodeStatsMetaV9(bad).HasValue());
    bad = meta;
    bad.index_stats[1].prefix_ndv = {5};
    EXPECT_FALSE(EncodeStatsMetaV9(bad).HasValue());
    bad = meta;
    bad.index_stats[1].has_clustering_stats = true;
    EXPECT_FALSE(EncodeStatsMetaV9(bad).HasValue());
    bad = meta;
    bad.deleted_modification_count = bad.modification_count + 1;
    EXPECT_FALSE(EncodeStatsMetaV9(bad).HasValue());
    bad = meta;
    bad.index_stats[0].clustering_factor_val = 1.5;
    EXPECT_FALSE(EncodeStatsMetaV9(bad).HasValue());
    bad = meta;
    bad.index_stats[0].clustering_factor_val = -0.1;
    EXPECT_FALSE(EncodeStatsMetaV9(bad).HasValue());
    bad = meta;
    bad.index_stats[0].clustering_factor_val =
        std::numeric_limits<double>::quiet_NaN();
    EXPECT_FALSE(EncodeStatsMetaV9(bad).HasValue());
    bad = meta;
    bad.index_stats[0].has_clustering_stats = false;
    bad.index_stats[0].leaf_page_count = 2;
    EXPECT_FALSE(EncodeStatsMetaV9(bad).HasValue());
    bad = meta;
    bad.physical->cold_page_count = 6;
    EXPECT_FALSE(EncodeStatsMetaV9(bad).HasValue());
    bad = meta;
    bad.is_sampled = true;
    bad.sample_rate = 0.5;
    EXPECT_FALSE(EncodeStatsMetaV9(bad).HasValue());  // layout_generation != 0
  }

  // BigramDfStats + >256B hashed MCV (und:ci) round-trip and lookup.
  const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
  const std::string long_raw = "HTTPS://EXAMPLE.COM/" + std::string(300, 'X');
  const std::string long_folded = FoldCaseForCollation(long_raw);
  ValueFrequency long_mcv{
      .value =
          Value(long_folded.substr(0, kStoredMcvMaxBytes)).WithCollation(ci),
      .count = 80,
      .truncated = true,
      .has_full_hash = true,
      .full_len = static_cast<uint32_t>(long_folded.size()),
      .full_hash = StatsHash64V9(long_folded, kMcvHashSeed),
  };
  ColumnStats str_cs = ColumnStats::FromRawParts(
      ValueType::kVarChar, 100, 0, 10, {}, {}, {}, {long_mcv}, 0.0, 0.0, 0.0,
      320.0, ci, false, true, false, 10, nullptr, true);
  auto bd = std::make_shared<BigramDfStats>();
  bd->doc_count = 100;
  bd->distinct_grams = 2;
  bd->total_gram_docs = 60;
  bd->top = {{"ab", 50}};
  bd->cms_rows = 4;
  bd->cms_width_log2 = 8;
  bd->cms_counters.assign(4 * 256, 0);
  for (uint8_t r = 0; r < 4; ++r) {
    bd->cms_counters[(r * 256) + (StatsHash64V9("cd", kBigramCmsSeed[r]) &
                                  255)] = 6554;  // ~0.1
  }
  str_cs.SetBigramDf(bd);
  ASSIGN_OR_ASSERT_FAIL(std::string, str_enc, TryEncode(str_cs));
  ASSIGN_OR_ASSERT_FAIL(ColumnStats, str_dec, Decode<ColumnStats>(str_enc));
  EXPECT_EQ(str_dec, str_cs);
  EXPECT_DOUBLE_EQ(str_dec.EstimateEqual(Value(std::string(long_raw))), 80.0);
  EXPECT_LT(str_dec.EstimateEqual(Value(long_raw + "y")), 10.0);
  ASSERT_TRUE(str_dec.EstimateBigramSelectivity("ab").has_value());
  EXPECT_NEAR(*str_dec.EstimateBigramSelectivity("ab"), 0.5, 1e-6);
  EXPECT_NEAR(*str_dec.EstimateBigramSelectivity("cd"), 0.1, 1e-3);

  // CompositeColumnStats: ARRAY, empty STRUCT<> (omitted), STRUCT, JSON ("").
  ColumnStats arr_cs = ColumnStats::FromRawParts(ValueType::kArray, 10, 0, 5,
                                                 {}, {}, {}, {}, 0.0);
  arr_cs.SetCompositeStats(std::make_shared<CompositeColumnStats>(
      CompositeColumnStats{ArrayColumnStats{
          .empty_count = 1,
          .min_len = 0,
          .max_len = 4,
          .avg_len = 2.5,
          .elem_null_frac = 0.2,
          .elem_ndv = 7,
          .elem_mcv = {{Value(int64_t{42}), 3, false}},
      }}));
  ASSIGN_OR_ASSERT_FAIL(std::string, arr_enc, TryEncode(arr_cs));
  EXPECT_EQ(Decode<ColumnStats>(arr_enc).MoveValue(), arr_cs);

  ColumnStats empty_st = ColumnStats::FromRawParts(ValueType::kStruct, 5, 0, 1,
                                                   {}, {}, {}, {}, 0.0);
  empty_st.SetCompositeStats(std::make_shared<CompositeColumnStats>(
      CompositeColumnStats{StructColumnStats{}}));
  ASSIGN_OR_ASSERT_FAIL(std::string, empty_st_enc, TryEncode(empty_st));
  EXPECT_EQ(Decode<ColumnStats>(empty_st_enc).MoveValue().CompositeStats(),
            nullptr);

  ColumnStats js_cs = ColumnStats::FromRawParts(ValueType::kVarChar, 10, 0, 8,
                                                {}, {}, {}, {}, 0.0);
  js_cs.SetTypeFlags(false, true, false);
  js_cs.SetCompositeStats(std::make_shared<CompositeColumnStats>(
      CompositeColumnStats{JsonColumnStats{
          .type_counts = {1, 1, 1, 1, 1, 5},
          .keys = {{"", 2, 2}, {"k", 5, 3}},
      }}));
  ASSIGN_OR_ASSERT_FAIL(std::string, js_enc, TryEncode(js_cs));
  EXPECT_EQ(Decode<ColumnStats>(js_enc).MoveValue(), js_cs);

  // TLSTEXT9 kinds 1, 2, 3 round-trip + ClearLayoutProofs + corrupt rejection.
  const std::vector<StatsColumnSpec> specs = {
      {.type = ValueType::kInt64},
      {.type = ValueType::kVarChar},
      {.type = ValueType::kInt64, .is_unsigned = true},
  };
  ExtendedStatEntry e1{
      .user_declared = true,
      .stat_name = "s_mc",
      .cols = {0, 1},
      .payload = MultiColStats{
          .has_ndv = true,
          .has_mcv = true,
          .has_deps = true,
          .ndv_subsets = {{0x03, 20, 18}},
          .mcv = {
              {15, 0.1, {Value(int64_t{1}), Value("pfx")}, 0x02, 0xBEEFULL}},
          .deps = {{0x01, 1, 0.95, 50}},
      },
  };
  ExtendedStatEntry e2{
      .stat_name = "s_cs2",
      .cols = {0, 2},
      .payload = Cs2CorrelatedSample{
          .hash_seed = 0x1234ULL,
          .hash_algo = 1,
          .key_cols = {2, 0},
          .threshold_u64 = 1000,
          .source_nn_rows = 100,
          .proj_cols = {0, 1, 2},
          .elided_proj_mask = {0x02},
          .cell_trunc_mask = {0x01},
          .rows = {
              {500,
               2,
               {Value(int64_t{7}), Value(), Value(int64_t{9}).WithUnsigned()}}},
      },
  };
  ExtendedStatEntry e3{
      .stat_name = "s_lp",
      .cols = {0, 1},
      .payload = ConditionalLpNorms{
          .cond_col = kUnconditionalLpCondCol,
          .buckets = {{.cond_kind = 4,
                       .bucket_flags = 0,
                       .exact_flags = 0x03,
                       .val_lo = {},
                       .val_hi = {},
                       .l1 = 100.0,
                       .l2 = 20.0,
                       .l4 = 12.0,
                       .linf = 10.0}},
      },
  };
  for (const ExtendedStatEntry* e : {&e1, &e2, &e3}) {
    ASSIGN_OR_ASSERT_FAIL(std::string, enc,
                          EncodeExtendedStatV9(*e, specs, 100, false));
    ASSIGN_OR_ASSERT_FAIL(ExtendedStatEntry, dec,
                          DecodeExtendedStatV9(enc, specs, 100, false));
    EXPECT_EQ(dec, *e);
    EXPECT_EQ(DecodeExtendedStatV9(enc.substr(0, enc.size() - 1), specs, 100)
                  .GetStatus()
                  .GetCode(),
              StatusCode::kCorrupt);
  }
  {
    ASSIGN_OR_ASSERT_FAIL(std::string, lp_enc,
                          EncodeExtendedStatV9(e3, specs, 100, false));
    EXPECT_EQ(
        DecodeExtendedStatV9(lp_enc, specs, 100, /*table_is_sampled=*/true)
            .GetStatus()
            .GetCode(),
        StatusCode::kCorrupt);
    // TLCSST09 rejects embedded ext_flags.is_sampled.
    ExtendedStatEntry sampled_e1 = e1;
    sampled_e1.is_sampled = true;
    ASSIGN_OR_ASSERT_FAIL(std::string, se_enc,
                          EncodeExtendedStatV9(sampled_e1, specs, 100, false));
    TlcsStatsBundle b;
    b.columns = {
        ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 10, {}, {}, {}, {},
                                  0.0),
        ColumnStats::FromRawParts(ValueType::kVarChar, 100, 0, 10, {}, {}, {},
                                  {}, 0.0),
        ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 10, {}, {}, {}, {},
                                  0.0),
    };
    b.columns[2].SetTypeFlags(true, false, false);
    b.extended_stats = std::make_shared<std::vector<ExtendedStatEntry>>(
        std::vector<ExtendedStatEntry>{e1});
    ASSIGN_OR_ASSERT_FAIL(std::string, valid_b, EncodeTlcsStats(b));
    EXPECT_EQ(DecodeTlcsStatsV9(valid_b, 3).MoveValue().extended_stats->size(),
              1U);
    // Splice sampled_e1 (same byte length as e1, only ext_flags bit 1 set).
    ASSIGN_OR_ASSERT_FAIL(std::string, e1_enc,
                          EncodeExtendedStatV9(e1, specs, 100, false));
    ASSERT_EQ(e1_enc.size(), se_enc.size());
    const size_t pos = valid_b.find(e1_enc);
    ASSERT_NE(pos, std::string::npos);
    std::string spliced = valid_b;
    spliced.replace(pos, se_enc.size(), se_enc);
    EXPECT_EQ(
        DecodeTlcsStatsV9(ResealTlcsCrc(spliced), 3).GetStatus().GetCode(),
        StatusCode::kCorrupt);
  }

  // Per-field operator== mutation checks (ColumnStats & TableStatistics) and
  // ClearLayoutProofs clearing ConditionalLpNorms::exact_flags.
  ColumnStats base = ColumnStats::FromRawParts(ValueType::kDouble, 10, 1, 5, {},
                                               {}, {}, {}, 0.1);
  base.SetNormsV9(10.0, 5.0, 4.0, 3.0, 4.5, true, true);
  base.SetMinMax(
      ColumnMinMax{Value(1.0), Value(9.0), true, true, false, false});
  base.SetSynopsisFlags(kSynopsisHas | kSynopsisUniqueNonNull);
  auto expect_col_ne = [&](auto mutate, const char* label) {
    ColumnStats copy = base;
    mutate(copy);
    EXPECT_NE(copy, base) << label;
  };
  expect_col_ne([](ColumnStats& c) { c.SetNanCount(2); }, "nan_count");
  expect_col_ne([](ColumnStats& c) { c.SetCompressedBytes(77); },
                "compressed_bytes");
  expect_col_ne([](ColumnStats& c) { c.SetSynopsisFlags(kSynopsisHas); },
                "synopsis_flags");
  expect_col_ne(
      [](ColumnStats& c) {
        c.SetMinMax(
            ColumnMinMax{Value(1.0), Value(9.0), false, true, false, false});
      },
      "min_max.min_exact");
  expect_col_ne(
      [](ColumnStats& c) {
        c.SetNormsV9(11.0, 5.0, 4.0, 3.0, 4.5, true, true);
      },
      "l1");
  expect_col_ne(
      [](ColumnStats& c) {
        c.SetNormsV9(10.0, 5.0, 4.2, 3.0, 4.5, true, true);
      },
      "l4");
  expect_col_ne(
      [](ColumnStats& c) {
        c.SetNormsV9(10.0, 5.0, 4.0, 3.0, 4.6, true, true);
      },
      "l2_est");
  expect_col_ne(
      [](ColumnStats& c) {
        c.SetNormsV9(10.0, 5.0, 4.0, 3.0, 4.5, false, true);
      },
      "norms_exact_upper");
  {
    ColumnStats i0(ValueType::kInt64), iu(ValueType::kInt64),
        ib(ValueType::kInt64);
    iu.SetTypeFlags(true, false, false);
    ib.SetTypeFlags(false, false, true);
    EXPECT_NE(i0, iu);
    EXPECT_NE(i0, ib);
    ColumnStats s0(ValueType::kVarChar), sj(ValueType::kVarChar);
    sj.SetTypeFlags(false, true, false);
    EXPECT_NE(s0, sj);
  }
  TableStatistics ts(Schema("", {}));
  ts.Assign(100, {base, str_cs}, 7, true);
  ts.SetExtendedStats({e3});
  {
    TableStatistics t2 = ts;
    t2.SetSampling(true, 0.5);
    EXPECT_NE(t2, ts);
    t2 = ts;
    t2.SetPhysicalStats(PhysicalTableStats{.heap_page_count = 1});
    EXPECT_NE(t2, ts);
    t2 = ts;
    t2.SetIndexStats(meta.index_stats);
    EXPECT_NE(t2, ts);
    t2 = ts;
    t2.SetExtendedStats({});
    EXPECT_NE(t2, ts);
  }
  ts.ClearLayoutProofs();
  EXPECT_EQ(ts.LayoutGeneration(), 0U);
  EXPECT_FALSE(ts.Column(0).NormsExactUpper());
  EXPECT_FALSE(ts.Column(0).LinfExactUpper());
  EXPECT_EQ(ts.Column(0).SynopsisFlags(), 0U);
  EXPECT_FALSE(ts.Column(0).MinMax()->min_exact);
  EXPECT_FALSE(ts.Column(0).MinMax()->max_exact);
  EXPECT_DOUBLE_EQ(ts.Column(0).DegreeL2Est(), 4.5);
  ASSERT_NE(ts.ExtendedStats(), nullptr);
  EXPECT_EQ(std::get<ConditionalLpNorms>((*ts.ExtendedStats())[0].payload)
                .buckets[0]
                .exact_flags,
            0U);
}

TEST(StatsV8QualityTest, UniformHighCardinalityProducesZeroNoiseMcvs) {
  constexpr int64_t kRows = 200'000;
  constexpr int64_t kNdv = 50'000;
  const Schema sc("u", {Column("k", ValueType::kInt64)});

  for (const char* disable : {"0", "1"}) {
    ScopedEnvVar env("TINYLAMB_DISABLE_SUBLIME_SKETCH", disable);
    StreamingStatsCollector cyclic(sc);
    for (int64_t i = 0; i < kRows; ++i) {
      cyclic.BeginRow();
      cyclic.AddInt(0, i % kNdv);
      cyclic.EndRow();
    }
    const auto cyclic_stats = cyclic.FinishStats();
    EXPECT_TRUE(cyclic_stats[0].MostCommonValues().empty())
        << "cyclic disable=" << disable
        << " mcvs=" << cyclic_stats[0].MostCommonValues().size();

    std::mt19937_64 rng(0xC0FFEEULL);
    std::uniform_int_distribution<int64_t> dist(0, kNdv - 1);
    StreamingStatsCollector rand_u(sc);
    for (int64_t i = 0; i < kRows; ++i) {
      rand_u.BeginRow();
      rand_u.AddInt(0, dist(rng));
      rand_u.EndRow();
    }
    const auto rand_stats = rand_u.FinishStats();
    EXPECT_TRUE(rand_stats[0].MostCommonValues().empty())
        << "random disable=" << disable
        << " mcvs=" << rand_stats[0].MostCommonValues().size();
  }
}

TEST(StatsV8QualityTest, SkewedHybridHistogramInvariantsAndMassConservation) {
  const Schema sc(
      "z", {Column("k", ValueType::kInt64), Column("d", ValueType::kDouble)});
  const double nan = std::numeric_limits<double>::quiet_NaN();
  StreamingStatsCollector c(sc);
  constexpr int64_t kRows = 10'000;
  for (int64_t i = 0; i < kRows; ++i) {
    const int64_t k = (i < 2000)   ? 1
                      : (i < 3000) ? 2
                      : (i < 3500) ? 3
                                   : (100 + (i % 1500));
    const double d = (i == 0) ? nan : static_cast<double>(i % 500);
    c.BeginRow();
    c.AddInt(0, k);
    c.AddDouble(1, d);
    c.EndRow();
  }

  const auto stats = c.FinishStats();
  const ColumnStats& ks = stats[0];
  ASSERT_GE(ks.MostCommonValues().size(), 3U);
  EXPECT_EQ(ks.MostCommonValues()[0].value, Value(int64_t{1}));
  EXPECT_EQ(ks.MostCommonValues()[0].count, 2000U);

  size_t mass = 0;
  for (const auto& m : ks.MostCommonValues()) {
    mass += m.count;
  }
  const auto& hist = ks.Histogram();
  ASSERT_FALSE(hist.empty());
  ASSERT_LE(hist.size(), kMaxHistogramBucketCount);
  for (size_t i = 0; i < hist.size(); ++i) {
    mass += hist[i].count;
    EXPECT_LE(hist[i].lower_repeat, hist[i].count);
    EXPECT_LE(hist[i].repeat_count, hist[i].count);
    EXPECT_TRUE(hist[i].lower_inclusive);
    EXPECT_TRUE(hist[i].upper_inclusive);
    if (i > 0) {
      EXPECT_LT(CompareForOrderBy(hist[i - 1].upper, hist[i].lower), 0);
    }
  }
  EXPECT_EQ(mass, ks.NonNullCount());

  // Stats v9 isolates NaN in NanCount() (never inside finite histogram
  // buckets) and conserves finite + NaN mass.
  EXPECT_EQ(stats[1].NanCount(), 1U);
  const auto& dhist = stats[1].Histogram();
  ASSERT_FALSE(dhist.empty());
  size_t dmass = stats[1].NanCount();
  for (const auto& m : stats[1].MostCommonValues()) {
    EXPECT_FALSE(std::isnan(m.value.value.double_value));
    dmass += m.count;
  }
  for (const auto& b : dhist) {
    EXPECT_FALSE(std::isnan(b.lower.value.double_value));
    EXPECT_FALSE(std::isnan(b.upper.value.double_value));
    dmass += b.count;
  }
  EXPECT_EQ(dmass, stats[1].NonNullCount());
}

TEST(StatsV8QualityTest, RankCorrelationOrderProofsAndPrefixTieAmbiguity) {
  std::mt19937_64 rng(42);
  std::vector<int64_t> bits(2000);
  for (auto& b : bits) {
    b = static_cast<int64_t>(rng() & 1ULL);
  }
  const ColumnStats bit_cs = CollectInt64(bits);
  EXPECT_LT(std::abs(bit_cs.Correlation()), 0.1);
  EXPECT_FALSE(bit_cs.IsNonDecreasing());

  std::vector<int64_t> two_runs;
  two_runs.reserve(1000);
  for (int r = 0; r < 2; ++r) {
    for (int64_t i = 0; i < 500; ++i) {
      two_runs.push_back(i);
    }
  }
  const ColumnStats two_cs = CollectInt64(two_runs);
  EXPECT_NEAR(two_cs.Correlation(), 0.5, 0.05);
  EXPECT_FALSE(two_cs.IsNonDecreasing());

  std::vector<int64_t> desc;
  for (int64_t i = 99; i >= 0; --i) {
    desc.push_back(i);
  }
  const ColumnStats desc_cs = CollectInt64(desc);
  EXPECT_DOUBLE_EQ(desc_cs.Correlation(), -1.0);
  EXPECT_FALSE(desc_cs.IsNonDecreasing());

  const ColumnStats empty_cs = CollectInt64({});
  EXPECT_TRUE(empty_cs.IsMeasured());
  EXPECT_TRUE(empty_cs.IsNonDecreasing());
  const ColumnStats one_cs = CollectInt64({7});
  EXPECT_TRUE(one_cs.IsMeasured());
  EXPECT_TRUE(one_cs.IsNonDecreasing());

  const Schema ssc("s", {Column("v", ValueType::kVarChar)});
  {
    StreamingStatsCollector c(ssc);
    c.AddRow(Row({Value(std::string(256, 'a') + "b")}));
    c.AddRow(Row({Value(std::string(256, 'a') + "c")}));
    EXPECT_FALSE(c.FinishStats()[0].IsNonDecreasing());
  }
  {
    // 254 ASCII bytes + 3-byte UTF-8 straddling the 256B order-tracker cap.
    StreamingStatsCollector c(ssc);
    c.AddRow(Row({Value(std::string(254, 'a') + "\xE3\x81\x82")}));
    c.AddRow(Row({Value(std::string(254, 'a') + "\xE3\x81\x84")}));
    EXPECT_FALSE(c.FinishStats()[0].IsNonDecreasing());
  }
}

TEST(StatsV8QualityTest, CompositeOmissionAndAvgWidthBytes) {
  const Schema sc("comp", {Column("num", ValueType::kNumeric),
                           Column("arr", ValueType::kArray),
                           Column("st", ValueType::kStruct)});
  StreamingStatsCollector c(sc);
  const Value big_arr = Value::Array({Value(std::string(200, 'a'))}, "STRING");
  const Value big_st =
      Value::Struct({{"payload", Value(std::string(200, 'b'))}});
  for (int i = 0; i < 10; ++i) {
    c.AddRow(Row({Value::Numeric(Numeric128::FromInt64(i)), big_arr, big_st}));
  }

  const auto stats = c.FinishStats();
  EXPECT_DOUBLE_EQ(stats[0].AvgWidthBytes(), 16.0);
  for (size_t idx : {size_t{1}, size_t{2}}) {
    EXPECT_GT(stats[idx].AvgWidthBytes(), 128.0);
    EXPECT_TRUE(stats[idx].LowestValues().empty());
    EXPECT_TRUE(stats[idx].MostCommonValues().empty());
    EXPECT_TRUE(stats[idx].Histogram().empty());
    EXPECT_FALSE(stats[idx].NormsExactUpper());
  }
}

TEST(StatsV8QualityTest, FunctionalDependencyDetectionAndDistinctRows) {
  const Schema sc(
      "fd_t",
      {Column("pk", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("singleton", ValueType::kInt64),
       Column("a400", ValueType::kInt64), Column("b_det", ValueType::kInt64),
       Column("skew99", ValueType::kInt64),
       Column("long_trunc", ValueType::kVarChar),
       Column("indep", ValueType::kInt64)});
  StreamingStatsCollector c(sc);
  std::mt19937_64 rng(12345);
  for (int64_t i = 0; i < 1600; ++i) {
    const int64_t a = i % 400;
    c.AddRow(Row({Value(i), Value(i + 10000), Value(a), Value(a % 20),
                  Value(int64_t{i < 1584 ? 0 : 1}),
                  Value(std::string(280, 'x') + std::to_string(i % 10)),
                  Value(static_cast<int64_t>(rng() % 20))}));
  }

  const std::string encoded = c.FinishEncoded();
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, bundle,
                        DecodeTlcsStatsV9(encoded, sc.ColumnCount()));
  ASSERT_NE(bundle.functional_deps, nullptr);

  bool saw_a400_to_b = false;
  for (const auto& fd : *bundle.functional_deps) {
    for (size_t d : fd.determinant_cols) {
      EXPECT_NE(d, 0U) << "single-col PK must be skipped";
      EXPECT_NE(d, 1U) << "singleton col must be skipped";
      EXPECT_NE(d, 5U) << "truncated col must be skipped";
    }
    EXPECT_NE(fd.dependent_col, 4U) << "99%-skewed dependent must be skipped";
    EXPECT_NE(fd.dependent_col, 5U) << "truncated col must be skipped";
    if (fd.determinant_cols == std::vector<size_t>{2} &&
        fd.dependent_col == 3) {
      saw_a400_to_b = true;
      EXPECT_DOUBLE_EQ(fd.degree, 1.0);
    }
  }
  EXPECT_TRUE(saw_a400_to_b);

  TableStatistics ts(sc);
  ts.Assign(1600, bundle.columns, 1, true, bundle.row_sample,
            bundle.functional_deps);
  EXPECT_NEAR(ts.EstimateDistinctRows({2, 3}), ts.EstimateDistinctRows({2}),
              1.0);

  // Mutual FD (0 <-> 1) must be order-independent and keep one representative.
  const Schema msc(
      "m", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("u", ValueType::kInt64)});
  TableStatistics mts(msc);
  mts.Assign(100'000, {ColumnStats::FromRawParts(ValueType::kInt64, 100'000, 0,
                                                 50, {}, {}, {}, {}, 0.0),
                       ColumnStats::FromRawParts(ValueType::kInt64, 100'000, 0,
                                                 50, {}, {}, {}, {}, 0.0),
                       ColumnStats(ValueType::kInt64)});
  mts.SetFunctionalDepsForTesting({{{0}, 1, 1.0}, {{1}, 0, 1.0}});
  EXPECT_DOUBLE_EQ(mts.EstimateDistinctRows({0, 1}),
                   mts.EstimateDistinctRows({1, 0}));
  EXPECT_NEAR(mts.EstimateDistinctRows({0, 1}), 50.0, 1.0);

  // One measured (ndv=50) + one unmeasured key must not collapse to 100,000.
  const double mixed = mts.EstimateDistinctRows({0, 2});
  EXPECT_GE(mixed, 50.0);
  EXPECT_LT(mixed, 20'000.0);
}

TEST(StatsV9AutoFdTest, WideTableHighNdvGuardAndJsonSkip) {
  std::vector<Column> cols;
  for (int i = 0; i < 40; ++i) {
    if (i == 39) {
      cols.emplace_back("j", ValueType::kVarChar);
    } else {
      cols.emplace_back("c" + std::to_string(i), ValueType::kInt64);
    }
  }
  const Schema sc("wide_fd", cols);
  StreamingStatsCollector c(sc);
  std::mt19937_64 rng(777);
  for (int64_t r = 0; r < 1000; ++r) {
    std::vector<Value> vals;
    vals.reserve(40);
    for (int i = 0; i < 40; ++i) {
      if (i == 35) {
        vals.emplace_back(r % 25);
      } else if (i == 38) {
        vals.emplace_back((r % 25) * 10);
      } else if (i == 36) {
        // Near-singleton: 850 distinct values in 1000 rows (> 0.8 * 1000).
        vals.emplace_back(r < 300 ? r / 2 : r);
      } else if (i == 37) {
        vals.emplace_back((r < 300 ? r / 2 : r) % 7);
      } else if (i == 39) {
        vals.push_back(
            Value("{\"k\":" + std::to_string(r % 25) + "}").WithJson());
      } else {
        vals.emplace_back(static_cast<int64_t>(rng() % 500));
      }
    }
    c.AddRow(Row(std::move(vals)));
  }

  const std::string encoded = c.FinishEncoded();
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, bundle,
                        DecodeTlcsStatsV9(encoded, 40));
  ASSERT_NE(bundle.functional_deps, nullptr);

  bool saw_35_38 = false;
  for (const auto& fd : *bundle.functional_deps) {
    if (fd.determinant_cols == std::vector<size_t>{35} &&
        fd.dependent_col == 38) {
      saw_35_38 = true;
    }
    EXPECT_FALSE(fd.determinant_cols == std::vector<size_t>{36} &&
                 fd.dependent_col == 37)
        << "near-singleton determinant (>80% NDV) must be skipped";
    EXPECT_NE(fd.dependent_col, 39U) << "JSON column must be skipped";
    for (size_t d : fd.determinant_cols) {
      EXPECT_NE(d, 39U) << "JSON column must be skipped";
    }
  }
  EXPECT_TRUE(saw_35_38) << "FD beyond column 32 must be detected";
}

TEST(StatsV9AutoFdTest, TwoColumnLhsFdDetectionSelectivityDistinctAndPersist) {
  const Schema sc("fd2", {Column("pk", ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey)),
                          Column("region", ValueType::kInt64),
                          Column("product", ValueType::kInt64),
                          Column("tax_tier", ValueType::kInt64),
                          Column("derived_from_region", ValueType::kInt64),
                          Column("noise", ValueType::kInt64)});
  StreamingStatsCollector c(sc);
  std::mt19937_64 rng(20261224);
  for (int64_t i = 0; i < 1600; ++i) {
    const int64_t region = i % 8;
    const int64_t product = (i / 8) % 10;
    // tax_tier is uniquely determined by (region, product), NOT by either
    // column alone.
    const int64_t tax_tier = ((region * 3) + (product * 7)) % 13;
    const int64_t derived = region * 100;
    const int64_t noise = static_cast<int64_t>(rng() % 13);
    c.AddRow(Row({Value(i), Value(region), Value(product), Value(tax_tier),
                  Value(derived), Value(noise)}));
  }

  const std::string encoded = c.FinishEncoded();
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, bundle,
                        DecodeTlcsStatsV9(encoded, sc.ColumnCount()));
  ASSERT_NE(bundle.functional_deps, nullptr);

  bool saw_ab_to_c = false;
  for (const auto& fd : *bundle.functional_deps) {
    for (const size_t d : fd.determinant_cols) {
      EXPECT_NE(d, 0U) << "PK must not appear in LHS";
    }
    EXPECT_NE(fd.dependent_col, 5U) << "independent noise must not be a target";
    if (fd.determinant_cols == (std::vector<size_t>{1, 2}) &&
        fd.dependent_col == 3) {
      saw_ab_to_c = true;
      EXPECT_DOUBLE_EQ(fd.degree, 1.0);
    }
    // Redundant 2-col FD `(region, product) -> derived_from_region` must be
    // pruned because 1-col `region -> derived_from_region` already holds.
    EXPECT_FALSE(fd.determinant_cols == (std::vector<size_t>{1, 2}) &&
                 fd.dependent_col == 4);
  }
  EXPECT_TRUE(saw_ab_to_c);

  // Verify EstimateDistinctRows and EstimateSelectivity consume (1, 2) -> 3
  // even when row_sample_ is absent (pure catalog FD path).
  TableStatistics ts(sc);
  ts.Assign(1600, bundle.columns, 1, true, /*row_sample=*/nullptr,
            bundle.functional_deps);
  EXPECT_NEAR(ts.EstimateDistinctRows({1, 2, 3}),
              ts.EstimateDistinctRows({1, 2}), 1.0);

  const Expression eq_ab = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("region"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{2}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("product"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{5}))));
  const Expression eq_abc = BinaryExpressionExp(
      eq_ab, BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("tax_tier"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{2}))));
  EXPECT_NEAR(ts.EstimateSelectivity(sc, eq_abc),
              ts.EstimateSelectivity(sc, eq_ab), 1e-6);
}

TEST(StatsV8SelectivityTest, UnmeasuredVsMeasuredEmptyAndCoerceBound) {
  const Schema sc(
      "t", {Column("n", ValueType::kInt64), Column("z", ValueType::kNull)});
  TableStatistics unmeasured(sc);
  EXPECT_FALSE(unmeasured.IsMeasured());
  EXPECT_GT(unmeasured.EstimateSelectivity(sc, Eq("n", Value(int64_t{1}))),
            0.0);
  EXPECT_GT(unmeasured.EstimateSelectivity(sc, Eq("z", Value(int64_t{1}))),
            0.0);

  TableStatistics measured_empty(sc);
  measured_empty.Assign(
      0,
      {ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, true, true, true),
       ColumnStats::FromRawParts(ValueType::kNull, 0, 0, 0, {}, {}, {}, {}, 0.0,
                                 0.0, 0.0, 0.0, 0, true, true, true)},
      1, true);
  EXPECT_DOUBLE_EQ(
      measured_empty.EstimateSelectivity(sc, Eq("n", Value(int64_t{1}))), 0.0);

  // Fractional DOUBLE bounds against INT64 (0..9) and UINT64 (0..9).
  Column ucol("u", ValueType::kInt64);
  ucol.SetUnsigned(true);
  const Schema nsc("ns", {Column("i", ValueType::kInt64), ucol});
  StreamingStatsCollector nc(nsc);
  for (int64_t v = 0; v < 10; ++v) {
    nc.BeginRow();
    nc.AddInt(0, v, false);
    nc.AddInt(1, v, true);
    nc.EndRow();
  }
  TableStatistics nts(nsc);
  nts.Assign(10, nc.FinishStats(), 1, true);
  const double inf = std::numeric_limits<double>::infinity();
  const double nan = std::numeric_limits<double>::quiet_NaN();
  for (std::string_view col : {"i", "u"}) {
    EXPECT_NEAR(nts.EstimateSelectivity(
                    nsc, Cmp(col, BinaryOperation::kLessThan, Value(1.5))),
                0.2, 1e-6);
    EXPECT_NEAR(
        nts.EstimateSelectivity(
            nsc, Cmp(col, BinaryOperation::kLessThanEquals, Value(1.5))),
        0.2, 1e-6);
    EXPECT_NEAR(nts.EstimateSelectivity(
                    nsc, Cmp(col, BinaryOperation::kGreaterThan, Value(1.5))),
                0.8, 1e-6);
    EXPECT_NEAR(
        nts.EstimateSelectivity(
            nsc, Cmp(col, BinaryOperation::kGreaterThanEquals, Value(1.5))),
        0.8, 1e-6);
    EXPECT_DOUBLE_EQ(nts.EstimateSelectivity(nsc, Eq(col, Value(1.5))), 0.0);
    EXPECT_DOUBLE_EQ(
        nts.EstimateSelectivity(
            nsc, Cmp(col, BinaryOperation::kNotEquals, Value(1.5))),
        1.0);
    EXPECT_DOUBLE_EQ(nts.EstimateSelectivity(
                         nsc, Cmp(col, BinaryOperation::kLessThan, Value(inf))),
                     1.0);
    EXPECT_DOUBLE_EQ(
        nts.EstimateSelectivity(
            nsc, Cmp(col, BinaryOperation::kGreaterThan, Value(inf))),
        0.0);
    EXPECT_DOUBLE_EQ(
        nts.EstimateSelectivity(
            nsc, Cmp(col, BinaryOperation::kLessThan, Value(-inf))),
        0.0);
    EXPECT_DOUBLE_EQ(
        nts.EstimateSelectivity(
            nsc, Cmp(col, BinaryOperation::kGreaterThan, Value(-inf))),
        1.0);
    EXPECT_DOUBLE_EQ(nts.EstimateSelectivity(
                         nsc, Cmp(col, BinaryOperation::kLessThan, Value(nan))),
                     0.0);
    EXPECT_DOUBLE_EQ(nts.EstimateSelectivity(nsc, Eq(col, Value(nan))), 0.0);
    EXPECT_DOUBLE_EQ(
        nts.EstimateSelectivity(
            nsc, Cmp(col, BinaryOperation::kNotEquals, Value(nan))),
        1.0);
  }

  // UINT64 >= 2^63 Position() interpolation.
  constexpr uint64_t kHigh = uint64_t{1} << 63;
  const auto uval = [](uint64_t x) {
    return Value(static_cast<int64_t>(x)).WithUnsigned();
  };
  const ColumnStats high_u = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 1000,
      {{uval(kHigh), uval(kHigh + 1000), 1000, 1000, 1}},
      {{uval(kHigh), 1, false}}, {{uval(kHigh + 1000), 1, false}}, {}, 1.0);
  EXPECT_NEAR(
      high_u.EstimateRange(std::nullopt, false, uval(kHigh + 500), false),
      500.0, 20.0);

  // DOUBLE NaN semantics: {NaN, NaN, 1..8}.
  const Schema dsc("ds", {Column("d", ValueType::kDouble)});
  StreamingStatsCollector dc(dsc);
  for (double v : {nan, nan, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0}) {
    dc.BeginRow();
    dc.AddDouble(0, v);
    dc.EndRow();
  }
  TableStatistics dts(dsc);
  dts.Assign(10, dc.FinishStats(), 1, true);
  EXPECT_DOUBLE_EQ(dts.EstimateSelectivity(dsc, Eq("d", Value(nan))), 0.0);
  EXPECT_DOUBLE_EQ(dts.EstimateSelectivity(
                       dsc, Cmp("d", BinaryOperation::kNotEquals, Value(nan))),
                   1.0);
  EXPECT_NEAR(dts.EstimateSelectivity(
                  dsc, Cmp("d", BinaryOperation::kLessThan, Value(5.0))),
              0.4, 1e-6);
}

TEST(StatsV8SelectivityTest, LikeInOrSameTableAndEdgeCases) {
  Column ci("ci", ValueType::kVarChar);
  ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sc(
      "s",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("s", ValueType::kVarChar), ci, Column("b", ValueType::kInt64),
       Column("u", ValueType::kInt64)});
  StreamingStatsCollector c(sc);
  for (int64_t i = 0; i < 100; ++i) {
    const std::string sv = (i == 0) ? "abc"
                                    : (i < 50 ? "abc_" + std::to_string(i)
                                              : "zzz_" + std::to_string(i));
    const std::string civ = (i < 20) ? "ABC" : "other_" + std::to_string(i);
    c.AddRow(Row(
        {Value(i), Value(std::string(sv)),
         Value(std::string(civ))
             .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive)),
         Value(i), Value(i)}));
  }
  auto cols = c.FinishStats();
  cols[4] = ColumnStats(ValueType::kInt64);  // unmeasured
  TableStatistics ts(sc);
  ts.Assign(100, cols, /*layout_generation=*/1, true);

  EXPECT_GT(ts.EstimateSelectivity(
                sc, And(Eq("s", Value("abc")),
                        Cmp("s", BinaryOperation::kLike, Value("a%")))),
            0.0);
  EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(
                       sc, And(Eq("s", Value("abc")),
                               Cmp("s", BinaryOperation::kLike, Value("z%")))),
                   0.0);
  EXPECT_GT(ts.EstimateSelectivity(
                sc, And(Eq("ci", Value("ABC")),
                        Cmp("ci", BinaryOperation::kLike, Value("a%")))),
            0.0);

  // 'abc%' LIKE s must NOT be flipped into s LIKE 'abc%'.
  const double flipped_like = ts.EstimateSelectivity(
      sc, BinaryExpressionExp(ConstantValueExp(Value("abc%")),
                              BinaryOperation::kLike, ColumnValueExp("s")));
  const double normal_like = ts.EstimateSelectivity(
      sc, Cmp("s", BinaryOperation::kLike, Value("abc%")));
  EXPECT_NE(flipped_like, normal_like);

  // Suffix literal segment discounts selectivity below bare prefix.
  const double suffix_like = ts.EstimateSelectivity(
      sc, Cmp("s", BinaryOperation::kLike, Value("abc%def")));
  EXPECT_LT(suffix_like, normal_like);

  // OR with NULL branch and with unmeasured column.
  EXPECT_DOUBLE_EQ(
      ts.EstimateSelectivity(
          sc, Or(Cmp("id", BinaryOperation::kLessThan, Value(int64_t{20})),
                 Eq("id", Value()))),
      ts.EstimateSelectivity(
          sc, Cmp("id", BinaryOperation::kLessThan, Value(int64_t{20}))));
  EXPECT_GT(ts.EstimateSelectivity(
                sc, Or(Eq("u", Value(int64_t{1})), Eq("u", Value(int64_t{2})))),
            0.0);

  // IN deduplication (incl. und:ci) and NOT IN (..., NULL) == 0.
  EXPECT_DOUBLE_EQ(
      ts.EstimateSelectivity(
          sc, InExpressionExp(ColumnValueExp("id"),
                              {ConstantValueExp(Value(int64_t{1})),
                               ConstantValueExp(Value(int64_t{1})),
                               ConstantValueExp(Value(int64_t{1}))})),
      ts.EstimateSelectivity(
          sc, InExpressionExp(ColumnValueExp("id"),
                              {ConstantValueExp(Value(int64_t{1}))})));
  EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(
                       sc, InExpressionExp(ColumnValueExp("ci"),
                                           {ConstantValueExp(Value("abc")),
                                            ConstantValueExp(Value("ABC"))})),
                   ts.EstimateSelectivity(
                       sc, InExpressionExp(ColumnValueExp("ci"),
                                           {ConstantValueExp(Value("abc"))})));
  EXPECT_DOUBLE_EQ(
      ts.EstimateSelectivity(
          sc, UnaryExpressionExp(
                  InExpressionExp(ColumnValueExp("id"),
                                  {ConstantValueExp(Value(int64_t{1})),
                                   ConstantValueExp(Value())}),
                  UnaryOperation::kNot)),
      0.0);

  // Same-table col1 <op> col2.
  EXPECT_GT(
      ts.EstimateSelectivity(sc, BinaryExpressionExp(ColumnValueExp("id"),
                                                     BinaryOperation::kEquals,
                                                     ColumnValueExp("u"))),
      0.0);
  EXPECT_GT(ts.EstimateSelectivity(
                sc, BinaryExpressionExp(ColumnValueExp("id"),
                                        BinaryOperation::kNotEquals,
                                        ColumnValueExp("b"))),
            0.5);
  EXPECT_GT(
      ts.EstimateSelectivity(sc, BinaryExpressionExp(ColumnValueExp("id"),
                                                     BinaryOperation::kLessThan,
                                                     ColumnValueExp("b"))),
      0.0);
  EXPECT_GT(ts.EstimateSelectivity(
                sc, BinaryExpressionExp(ColumnValueExp("id"),
                                        BinaryOperation::kGreaterThan,
                                        ColumnValueExp("b"))),
            0.0);

  // Empty histogram + non-empty MCV two-sided range > 0.
  const ColumnStats mcv_only =
      ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 10, {}, {}, {},
                                {{Value(int64_t{50}), 20, false}}, 0.0);
  EXPECT_GT(mcv_only.EstimateRange(Value(int64_t{10}), true, Value(int64_t{20}),
                                   true),
            0.0);

  // OOR 1-row floor vs provable IS NULL AND IS NOT NULL contradiction.
  EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(sc, Eq("id", Value(int64_t{9999}))),
                   0.01);
  EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(
                       sc, And(UnaryExpressionExp(ColumnValueExp("id"),
                                                  UnaryOperation::kIsNull),
                               UnaryExpressionExp(ColumnValueExp("id"),
                                                  UnaryOperation::kIsNotNull))),
                   0.0);

  // Truncated highest_ prefix guard: 64*'a' + 'z' must not be treated as OOR
  // when highest_ is truncated at 64*'a'.
  const std::string p64(64, 'a');
  const ColumnStats trunc_hi = ColumnStats::FromRawParts(
      ValueType::kVarChar, 100, 0, 10,
      {{Value(std::string(p64)), Value(std::string(p64)), 100, 10, 10}},
      {{Value(std::string(p64)), 10, true}},
      {{Value(std::string(p64)), 10, true}}, {}, 0.0, 0.0, 0.0, 80.0, 0, false,
      true, false, 10, nullptr, true);
  EXPECT_GT(trunc_hi.EstimateEqual(Value(p64 + "z")), 0.0);

  // AND PK shortcut: on a base table (layout_gen != 0) or with proven
  // exact L_inf <= 1.0, PK equality absorbs other non-contradictory conjuncts
  // (returning sel(id = 1) = 0.001 instead of 0.001 * 0.1 = 0.0001); on a
  // post-join schema (layout_gen == 0, !NormsExactUpper()) it is disabled.
  const Schema pk_sc("pk_t", {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey)),
                              Column("k", ValueType::kInt64)});
  const ColumnStats pk_col = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 1000, {}, {}, {}, {}, 0.0, 0.0, 0.0, 8.0, 0,
      /*norms_exact_upper=*/false, /*is_measured=*/true);
  const ColumnStats pk_proven = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 1000, {}, {}, {}, {}, 0.0, 31.6, 1.0, 8.0, 0,
      /*norms_exact_upper=*/true, /*is_measured=*/true);
  const ColumnStats k_col = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 10, {}, {}, {}, {}, 0.0);
  TableStatistics base_pk(pk_sc);
  base_pk.Assign(1000, {pk_col, k_col}, /*layout_generation=*/1, true);
  TableStatistics proven_pk(pk_sc);
  proven_pk.Assign(1000, {pk_proven, k_col}, /*layout_generation=*/0, true);
  TableStatistics join_pk(pk_sc);
  join_pk.Assign(1000, {pk_col, k_col}, /*layout_generation=*/0, true);
  const Expression pk_and =
      And(Eq("id", Value(int64_t{1})), Eq("k", Value(int64_t{2})));
  EXPECT_NEAR(base_pk.EstimateSelectivity(pk_sc, pk_and), 0.001, 1e-9);
  EXPECT_NEAR(proven_pk.EstimateSelectivity(pk_sc, pk_and), 0.001, 1e-9);
  EXPECT_NEAR(join_pk.EstimateSelectivity(pk_sc, pk_and), 0.0001, 1e-9);
}

TEST(StatsV8SelectivityTest, IsSafeForSampleEvalAndWilsonClamp) {
  const Expression col = ColumnValueExp("s");
  EXPECT_TRUE(CaseExpressionExp({{ConstantValueExp(Value(true)), col}}, col)
                  ->IsSafeForSampleEval(16));
  EXPECT_TRUE(CastExpressionExp(col, "STRING")->IsSafeForSampleEval(16));
  EXPECT_TRUE(FunctionCallExp("LOWER", {col})->IsSafeForSampleEval(16));
  EXPECT_TRUE(FunctionCallExp("ABS", {ConstantValueExp(Value(int64_t{-1}))})
                  ->IsSafeForSampleEval(16));

  for (const char* bad :
       {"RAND", "ERROR", "REPEAT", "LPAD", "RPAD", "FORMAT", "GENERATE_ARRAY",
        "__cast_vector", "__safe_cast_vector"}) {
    EXPECT_FALSE(FunctionCallExp(bad, {col})->IsSafeForSampleEval(16)) << bad;
  }

  Expression deep = col;
  for (int i = 0; i < 20; ++i) {
    deep = FunctionCallExp("LOWER", {deep});
  }
  EXPECT_FALSE(deep->IsSafeForSampleEval(16));

  // Wilson clamp on 2048-row sample (100k-row table).
  const Schema sc(
      "ws", {Column("s", ValueType::kVarChar), Column("a", ValueType::kInt64),
             Column("b", ValueType::kInt64)});
  TableStatistics ts(sc);
  ts.Assign(100'000,
            {ColumnStats::FromRawParts(ValueType::kVarChar, 100'000, 0, 1000,
                                       {}, {}, {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 100'000, 0, 2, {}, {},
                                       {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 100'000, 0, 2, {}, {},
                                       {}, {}, 0.0)},
            1, true);
  std::vector<Row> rows;
  rows.reserve(2048);
  for (int i = 0; i < 2048; ++i) {
    const std::string sv = (i < 5) ? "xx_few_xx" : "common";
    const int64_t v = i % 2;
    rows.emplace_back(
        std::vector<Value>{Value(std::string(sv)), Value(v), Value(v)});
  }
  ts.SetRowSampleForTesting(rows);

  const double zero_hit = ts.EstimateSelectivity(
      sc, Cmp("s", BinaryOperation::kLike, Value("%rare%")));
  EXPECT_GT(zero_hit, 0.0);
  EXPECT_LT(zero_hit, 0.003);

  const double five_hit = ts.EstimateSelectivity(
      sc, Cmp("s", BinaryOperation::kLike, Value("%few%")));
  EXPECT_GE(five_hit, 5.0 / 2048.0 - 1e-9);
  EXPECT_LT(five_hit, 0.01);

  // Correlated AND (a=0 AND b=1 has 0/2048 hits vs 0.25 analytical).
  const double corr_zero = ts.EstimateSelectivity(
      sc, And(Eq("a", Value(int64_t{0})), Eq("b", Value(int64_t{1}))));
  EXPECT_LT(corr_zero, 0.003);

  // Truncated column skips sample eval and falls back to analytical LIKE prior.
  ts.SetRowSampleForTesting(rows, {0x01});
  const double trunc_like = ts.EstimateSelectivity(
      sc, Cmp("s", BinaryOperation::kLike, Value("%rare%")));
  EXPECT_GT(trunc_like, 0.01);
}

TEST(StatsV8PropagationTest, CowScaleSetNormsClipToRangeAndFilter) {
  const Schema sc(
      "p", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  StreamingStatsCollector c(sc);
  for (int64_t i = 0; i < 1000; ++i) {
    const std::string sv = (i < 200 ? "pre_" : "oth_") + std::to_string(i);
    c.AddRow(Row({Value(i), Value(std::string(sv))}));
  }
  TableStatistics base(sc);
  base.Assign(1000, c.FinishStats(), 1, true);

  // CoW ScaleCardinality shares histogram storage and keeps sub-row DistScale.
  const TableStatistics scaled = base.ScaleCardinality(4, /*is_subset=*/true);
  EXPECT_EQ(&base.Column(0).Histogram(), &scaled.Column(0).Histogram());
  EXPECT_DOUBLE_EQ(scaled.Column(0).DistScale(), 0.004);
  EXPECT_NEAR(scaled.Column(0).EstimateEqual(Value(int64_t{500})), 0.004,
              0.002);

  // SetNorms & FromRawParts reject NaN/+Inf/-1 for norms_exact_upper_ and
  // normalize -0.0 to +0.0.
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  for (double bad : {nan, inf, -1.0}) {
    ColumnStats cs(ValueType::kInt64);
    cs.SetNorms(bad, 1.0, true);
    EXPECT_FALSE(cs.NormsExactUpper());
    EXPECT_DOUBLE_EQ(cs.DegreeL2Norm(), 0.0);
    cs.SetNorms(1.0, bad, true);
    EXPECT_FALSE(cs.NormsExactUpper());
    const ColumnStats raw =
        ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {}, {}, {}, {},
                                  0.0, bad, 1.0, 8.0, 0, true);
    EXPECT_FALSE(raw.NormsExactUpper());
  }
  ColumnStats neg_zero(ValueType::kInt64);
  neg_zero.SetNorms(-0.0, -0.0, true);
  EXPECT_TRUE(neg_zero.NormsExactUpper());
  EXPECT_FALSE(std::signbit(neg_zero.DegreeL2Norm()));

  // ClipToRange: inverted, empty, NaN, and clipped-upper repeat_count=0.
  ColumnStats span = ColumnStats::FromRawParts(
      ValueType::kDouble, 100, 0, 21,
      {{Value(nan), Value(nan), 5, 1, 5},
       {Value(0.0), Value(20.0), 95, 20, 15}},
      {{Value(nan), 5, false}, {Value(0.0), 1, false}},
      {{Value(20.0), 15, false}}, {}, 1.0);
  ColumnStats inv = span;
  inv.ClipToRange(Value(10.0), true, Value(5.0), true);
  EXPECT_TRUE(inv.Histogram().empty());
  EXPECT_EQ(span.Histogram().size(), 2U);  // CoW preserved original.

  ColumnStats empty_r = span;
  empty_r.ClipToRange(Value(5.0), true, Value(5.0), false);
  EXPECT_TRUE(empty_r.Histogram().empty());

  ColumnStats nan_r = span;
  nan_r.ClipToRange(Value(nan), true, std::nullopt, false);
  EXPECT_TRUE(nan_r.Histogram().empty());

  ColumnStats clipped = span;
  clipped.ClipToRange(Value(0.0), true, Value(10.0), true);
  ASSERT_EQ(clipped.Histogram().size(), 1U);
  EXPECT_EQ(clipped.Histogram()[0].upper, Value(10.0));
  EXPECT_EQ(clipped.Histogram()[0].repeat_count, 0U);
  EXPECT_LT(clipped.Histogram()[0].count, 95U);

  // Filter() clips domains, preserves BaseDomainNdv and exact L2/Linf, clears
  // HLL on clipped column.
  const double orig_l2 = base.Column(0).DegreeL2Norm();
  const double orig_linf = base.Column(0).DegreeLinfNorm();
  const TableStatistics f_range = base.Filter(
      sc,
      And(Cmp("k", BinaryOperation::kGreaterThanEquals, Value(int64_t{100})),
          Cmp("k", BinaryOperation::kLessThan, Value(int64_t{200}))));
  EXPECT_EQ(f_range.Column(0).BaseDomainNdv(), base.Column(0).BaseDomainNdv());
  EXPECT_TRUE(f_range.Column(0).NormsExactUpper());
  EXPECT_DOUBLE_EQ(f_range.Column(0).DegreeL2Norm(), orig_l2);
  EXPECT_DOUBLE_EQ(f_range.Column(0).DegreeLinfNorm(), orig_linf);
  EXPECT_EQ(f_range.Column(0).Hll(), nullptr);
  EXPECT_DOUBLE_EQ(f_range.Column(0).EstimateEqual(Value(int64_t{900})), 0.0);

  const TableStatistics f_eq = base.Filter(sc, Eq("k", Value(int64_t{42})));
  EXPECT_DOUBLE_EQ(f_eq.Column(0).EstimateEqual(Value(int64_t{43})), 0.0);
  EXPECT_EQ(f_eq.Column(0).Hll(), nullptr);

  const TableStatistics f_neq = base.Filter(
      sc, Cmp("k", BinaryOperation::kNotEquals, Value(int64_t{42})));
  EXPECT_EQ(f_neq.Column(0).Hll(), nullptr);

  const TableStatistics f_in =
      base.Filter(sc, InExpressionExp(ColumnValueExp("k"),
                                      {ConstantValueExp(Value(int64_t{10})),
                                       ConstantValueExp(Value(int64_t{20}))}));
  EXPECT_DOUBLE_EQ(f_in.Column(0).EstimateEqual(Value(int64_t{500})), 0.0);

  const TableStatistics f_like =
      base.Filter(sc, Cmp("s", BinaryOperation::kLike, Value("pre%")));
  EXPECT_EQ(f_like.Column(1).Hll(), nullptr);
  EXPECT_DOUBLE_EQ(f_like.Column(1).EstimateEqual(Value("oth_500")), 0.0);
}

TEST(StatsV8PropagationTest, EstimateJoinMatchesHllOverlap) {
  // Sparse exact disjoint (50 even vs 50 odd, 100 <= 256).
  std::vector<int64_t> se;
  std::vector<int64_t> so;
  for (int64_t i = 0; i < 50; ++i) {
    se.push_back(i * 2);
    so.push_back(i * 2 + 1);
  }
  EXPECT_DOUBLE_EQ(CollectInt64(se).EstimateJoinMatches(CollectInt64(so)), 0.0);

  // Dense interleaved even vs odd (10k each): much lower than 10k containment.
  std::vector<int64_t> de;
  std::vector<int64_t> do_;
  de.reserve(10'000);
  do_.reserve(10'000);
  for (int64_t i = 0; i < 10'000; ++i) {
    de.push_back(i * 2);
    do_.push_back(i * 2 + 1);
  }
  EXPECT_LT(CollectInt64(de).EstimateJoinMatches(CollectInt64(do_)), 1500.0);

  // 50% range overlap (0..9999 vs 5000..14999): ~5000, not double-counted.
  std::vector<int64_t> r1;
  std::vector<int64_t> r2;
  r1.reserve(10'000);
  r2.reserve(10'000);
  for (int64_t i = 0; i < 10'000; ++i) {
    r1.push_back(i);
    r2.push_back(i + 5000);
  }
  EXPECT_NEAR(CollectInt64(r1).EstimateJoinMatches(CollectInt64(r2)), 5000.0,
              1000.0);

  // PK-FK 100% containment (5k vs 5k x 2 = 10k matches).
  std::vector<int64_t> pk;
  std::vector<int64_t> fk;
  for (int64_t i = 0; i < 5000; ++i) {
    pk.push_back(i);
    fk.push_back(i);
    fk.push_back(i);
  }
  EXPECT_NEAR(CollectInt64(pk).EstimateJoinMatches(CollectInt64(fk)), 10'000.0,
              1500.0);

  // Tiny-vs-huge (10 vs 10k): 3*SE guard avoids collapsing to 0.
  std::vector<int64_t> tiny;
  for (int64_t i = 0; i < 10; ++i) {
    tiny.push_back(i * 100);
  }
  EXPECT_GT(CollectInt64(tiny).EstimateJoinMatches(CollectInt64(r1)), 5.0);
}

TEST_F(TableStatisticsExtraTest,
       TightGrantFailsCleanlyModerateSucceedsAndCancelAborts) {
  const Schema sc("budget_t", {Column("a", ValueType::kInt64),
                               Column("b", ValueType::kVarChar)});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 2000; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(std::string(60, 'x'))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const size_t query_used_before = ProcessMemoryBudget::Global().QueryUsed();
  {
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, tight,
        QueryMemoryCoordinator::Global().AcquireGrant(4096, 4096, 0));
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "budget_t"));
    TableStatistics stats(sc);
    const Status st = stats.Update(ro.txn_, tbl, &tight);
    EXPECT_EQ(st.GetCode(), StatusCode::kMemoryLimitExceeded);
    EXPECT_EQ(tight.UsedBytes(), 0U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), query_used_before);

  {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, moderate,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              size_t{2} << 20, size_t{2} << 20, 0));
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "budget_t"));
    TableStatistics stats(sc);
    ASSERT_SUCCESS(stats.Update(ro.txn_, tbl, &moderate));
    EXPECT_EQ(stats.Rows(), 2000U);
    EXPECT_EQ(moderate.UsedBytes(), 0U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), query_used_before);

  {
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, tight,
        QueryMemoryCoordinator::Global().AcquireGrant(4096, 4096, 0));
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics, &tight);
    {
      StreamingStatsCollector c(sc);
      for (int64_t i = 0; i < 2000; ++i) {
        c.AddRow(Row({Value(i), Value(std::string(60, 'y'))}));
      }
      EXPECT_TRUE(c.BudgetExceeded());
    }
    EXPECT_EQ(tight.UsedBytes(), 0U);
  }
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), query_used_before);

  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ro, "budget_t"));
    ro.txn_.Cancel();
    TableStatistics stats(sc);
    const Status st = stats.Update(ro.txn_, tbl);
    EXPECT_EQ(st.GetCode(), StatusCode::kQueryCanceled);
  }
}

TEST(StatsV8PropagationTest,
     ExactNormsCrossTypeUnknownUnsignedEmptyDistAndLargeScaleSoundness) {
  // 1. Chained ScaleCardinality(..., true) + Filter() and operator*=(1.0) must
  // never clamp exact upper-bound norms down to an underestimated non_null.
  const Schema sc(
      "n", {Column("k", ValueType::kInt64), Column("num", ValueType::kNumeric),
            Column("d", ValueType::kDouble)});
  const ColumnStats k_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 100,
      {{Value(int64_t{0}), Value(int64_t{99}), 1000, 100, 10}},
      {{Value(int64_t{0}), 10, false}}, {{Value(int64_t{99}), 10, false}}, {},
      0.0, 500.0, 400.0, 8.0, 0, /*norms_exact_upper=*/true, true);
  const ColumnStats num_cs = ColumnStats::FromRawParts(
      ValueType::kNumeric, 1000, 0, 100, {}, {}, {}, {}, 0.0, 200.0, 100.0,
      16.0, 0, /*norms_exact_upper=*/true, true);
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const ColumnStats d_cs = ColumnStats::FromRawParts(
      ValueType::kDouble, 1000, 0, 10,
      {{Value(nan), Value(nan), 100, 1, 100},
       {Value(1.0), Value(9.0), 900, 9, 100}},
      {{Value(nan), 100, false}}, {{Value(9.0), 100, false}}, {}, 0.0, 300.0,
      100.0, 8.0, 0, /*norms_exact_upper=*/true, true);
  TableStatistics base(sc);
  base.Assign(1000, {k_cs, num_cs, d_cs}, 1, true);

  const TableStatistics under = base.ScaleCardinality(10, /*is_subset=*/true);
  const TableStatistics f_under = under.Filter(
      sc, Cmp("k", BinaryOperation::kLessThan, Value(int64_t{50})));
  EXPECT_TRUE(f_under.Column(0).NormsExactUpper());
  EXPECT_DOUBLE_EQ(f_under.Column(0).DegreeL2Norm(), 500.0);
  EXPECT_DOUBLE_EQ(f_under.Column(0).DegreeLinfNorm(), 400.0);

  ColumnStats mul_one = under.Column(0);
  mul_one *= 1.0;
  EXPECT_TRUE(mul_one.NormsExactUpper());
  EXPECT_DOUBLE_EQ(mul_one.DegreeL2Norm(), 500.0);
  EXPECT_DOUBLE_EQ(mul_one.DegreeLinfNorm(), 400.0);

  // Domain contradiction preserves original exact upper bounds (not 0.0),
  // whereas provable IS NULL AND IS NOT NULL stamps exact 0.0.
  const TableStatistics f_dom_contra = base.Filter(
      sc, And(Eq("k", Value(int64_t{1})), Eq("k", Value(int64_t{2}))));
  EXPECT_TRUE(f_dom_contra.Column(0).NormsExactUpper());
  EXPECT_DOUBLE_EQ(f_dom_contra.Column(0).DegreeL2Norm(), 500.0);
  EXPECT_DOUBLE_EQ(f_dom_contra.Column(0).DegreeLinfNorm(), 400.0);

  const TableStatistics f_null_contra = base.Filter(
      sc,
      And(UnaryExpressionExp(ColumnValueExp("k"), UnaryOperation::kIsNull),
          UnaryExpressionExp(ColumnValueExp("k"), UnaryOperation::kIsNotNull)));
  EXPECT_TRUE(f_null_contra.Column(0).NormsExactUpper());
  EXPECT_DOUBLE_EQ(f_null_contra.Column(0).DegreeL2Norm(), 0.0);
  EXPECT_DOUBLE_EQ(f_null_contra.Column(0).DegreeLinfNorm(), 0.0);

  // 2. Unsupported cross-type coercions return kUnknown (not kAlwaysFalse), and
  // kNumeric vs ±Inf / 1e100 resolves cleanly.
  const Value num5 = Value::Numeric(Numeric128::FromInt64(5));
  EXPECT_GT(base.EstimateSelectivity(sc, Eq("k", num5)), 0.0);
  EXPECT_GT(
      base.EstimateSelectivity(sc, Cmp("k", BinaryOperation::kLessThan, num5)),
      0.0);
  EXPECT_GT(
      base.EstimateSelectivity(
          sc, InExpressionExp(ColumnValueExp("k"), {ConstantValueExp(num5)})),
      0.0);
  EXPECT_GT(base.EstimateSelectivity(
                sc, Or(Eq("k", num5), Eq("k", Value(int64_t{1})))),
            0.0);
  const TableStatistics f_in_num = base.Filter(
      sc, InExpressionExp(ColumnValueExp("k"), {ConstantValueExp(num5)}));
  EXPECT_GT(f_in_num.Rows(), 0U);
  EXPECT_DOUBLE_EQ(f_in_num.Column(0).DegreeL2Norm(), 500.0);

  EXPECT_DOUBLE_EQ(
      base.EstimateSelectivity(
          sc, Cmp("num", BinaryOperation::kLessThan, Value(1e100))),
      1.0);
  EXPECT_DOUBLE_EQ(
      base.EstimateSelectivity(
          sc, Cmp("num", BinaryOperation::kGreaterThan, Value(1e100))),
      0.0);
  EXPECT_DOUBLE_EQ(
      base.EstimateSelectivity(
          sc, Cmp("num", BinaryOperation::kLessThan,
                  Value(-std::numeric_limits<double>::infinity()))),
      0.0);

  // Self-comparison on DOUBLE with NaN: NaN != NaN is true, NaN = NaN is false.
  EXPECT_NEAR(base.EstimateSelectivity(
                  sc, BinaryExpressionExp(ColumnValueExp("d"),
                                          BinaryOperation::kNotEquals,
                                          ColumnValueExp("d"))),
              0.1, 1e-9);
  EXPECT_NEAR(
      base.EstimateSelectivity(
          sc, BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                                  ColumnValueExp("d"))),
      0.9, 1e-9);

  // Empty-dist UINT64 column uses schema.IsUnsigned() for UINT64_MAX.
  Column ucol("u", ValueType::kInt64);
  ucol.SetUnsigned(true);
  const Schema usc("ut", {ucol});
  TableStatistics uts(usc);
  uts.Assign(100,
             {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 10, {}, {},
                                        {}, {}, 0.0)},
             1, true);
  const Value umax = Value(static_cast<int64_t>(UINT64_MAX)).WithUnsigned();
  EXPECT_NEAR(uts.EstimateSelectivity(usc, Eq("u", umax)), 0.1, 1e-9);
  EXPECT_GT(uts.Filter(usc, Eq("u", umax)).Rows(), 0U);

  // 4. Huge dist_scale_ / >2^63 counts must not overflow std::llround.
  ColumnStats huge = k_cs;
  huge *= 1e30;
  EXPECT_EQ(huge.NonNullCount(), std::numeric_limits<size_t>::max());
  TableStatistics hts(Schema("h", {Column("k", ValueType::kInt64)}));
  hts.Assign(std::numeric_limits<size_t>::max(), {huge}, 0, true);
  const TableStatistics h_filt =
      hts.Filter(Schema("h", {Column("k", ValueType::kInt64)}),
                 Cmp("k", BinaryOperation::kLessThan, Value(int64_t{50})));
  EXPECT_GT(h_filt.Column(0).Distinct(), 0U);
  const TableStatistics h_scaled =
      hts.ScaleCardinality(std::numeric_limits<size_t>::max() / 2);
  EXPECT_GT(h_scaled.Column(0).Distinct(), 0U);
  ColumnStats nan_mul = k_cs;
  nan_mul *= nan;
  EXPECT_EQ(nan_mul.NonNullCount(), 0U);
}

TEST(StatsV8NativeTemporalTest, AllFourTypesHllWidthPositionCoerceAndCodecs) {
  const Schema schema(
      "nt",
      {Column("tm", ValueType::kTime), Column("ts", ValueType::kTimestamp),
       Column("dt", ValueType::kDatetime), Column("iv", ValueType::kInterval)});

  const int64_t base_sec =
      Value::Date("2020-01-01").value.int_value * kSecondsPerDay;
  const int64_t exact_time_ns =
      (int64_t{(12 * 3600) + (30 * 60) + 45} * kNanosPerSecond) + 123'456'789LL;
  constexpr int64_t kRows = 200;

  const std::string prefix = "stats_v8_native_temp_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t tm_ns =
          i == 100 ? exact_time_ns : i * 400 * kNanosPerSecond;
      const TimestampValue tv{base_sec + ((i - 50) * 3600),
                              static_cast<int32_t>(i == 50 || i == 41 ? 0 : i),
                              0};
      const IntervalValue iv{.months = i / 30, .days = i % 30, .nanos = i * 10};
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value::TimeFromNanos(tm_ns), Value::Timestamp(tv),
                          Value::Datetime(tv), Value::Interval(iv)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext stx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(stx, "nt"));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  TableStatistics stats(schema);
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, loaded, db->GetStatistics(ro, "nt"));
    stats = std::move(loaded);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  db->DeleteAll();

  ASSERT_TRUE(stats.IsMeasured());
  EXPECT_DOUBLE_EQ(stats.Column(0).AvgWidthBytes(), 8.0);
  EXPECT_DOUBLE_EQ(stats.Column(1).AvgWidthBytes(), 16.0);
  EXPECT_DOUBLE_EQ(stats.Column(2).AvgWidthBytes(), 16.0);
  EXPECT_DOUBLE_EQ(stats.Column(3).AvgWidthBytes(), 24.0);

  for (size_t c = 0; c < 4; ++c) {
    ASSERT_NE(stats.Column(c).Hll(), nullptr);
    EXPECT_NEAR(static_cast<double>(stats.Column(c).Distinct()),
                static_cast<double>(kRows), 25.0);
  }
  EXPECT_NE(*stats.Column(1).Hll(), *stats.Column(2).Hll());

  // CoerceValue ISO strings, DATE -> DATETIME, VARCHAR -> INTERVAL, and named
  // timezone falling back to CoercedBound::Kind::kUnknown (> 0, never 0).
  EXPECT_GT(stats.EstimateSelectivity(
                schema, Eq("tm", Value(std::string("12:30:45.123456789")))),
            0.0);
  const double ts_lt_jst = stats.EstimateSelectivity(
      schema, Cmp("ts", BinaryOperation::kLessThan,
                  Value(std::string("2020-01-01 00:00:00+09:00"))));
  const double ts_lt_utc = stats.EstimateSelectivity(
      schema, Cmp("ts", BinaryOperation::kLessThan,
                  Value(std::string("2020-01-01T00:00:00Z"))));
  EXPECT_NEAR(ts_lt_jst, 41.0 / 200.0, 0.05);
  EXPECT_NEAR(ts_lt_utc, 50.0 / 200.0, 0.05);
  EXPECT_LT(ts_lt_jst, ts_lt_utc);

  const double dt_lt_str = stats.EstimateSelectivity(
      schema, Cmp("dt", BinaryOperation::kLessThan,
                  Value(std::string("2020-01-01T00:00:00"))));
  const double dt_lt_date = stats.EstimateSelectivity(
      schema, Cmp("dt", BinaryOperation::kLessThan, Value::Date("2020-01-01")));
  EXPECT_NEAR(dt_lt_str, 50.0 / 200.0, 0.05);
  EXPECT_NEAR(dt_lt_date, dt_lt_str, 1e-9);

  const IntervalValue mid_iv{.months = 3, .days = 10, .nanos = 0};
  const double iv_lt = stats.EstimateSelectivity(
      schema, Cmp("iv", BinaryOperation::kLessThan, Value(mid_iv.ToString())));
  EXPECT_NEAR(iv_lt, 0.5, 0.1);

  const double named_tz_sel = stats.EstimateSelectivity(
      schema,
      Eq("ts", Value(std::string("2020-01-01 00:00:00 America/New_York"))));
  EXPECT_GT(named_tz_sel, 0.0);

  // Position() linear interpolation inside a single wide bucket.
  const ColumnStats tm_bucket = ColumnStats::FromRawParts(
      ValueType::kTime, 1000, 0, 1000,
      {HistogramBucket{Value::TimeFromNanos(0), Value::TimeFromNanos(1000),
                       1000, 1000, 1}},
      {ValueFrequency{Value::TimeFromNanos(0), 1}},
      {ValueFrequency{Value::TimeFromNanos(1000), 1}}, {}, 0.0);
  EXPECT_NEAR(tm_bucket.EstimateRange(std::nullopt, true,
                                      Value::TimeFromNanos(250), false),
              250.0, 15.0);

  const ColumnStats ts_subsec = ColumnStats::FromRawParts(
      ValueType::kTimestamp, 1000, 0, 1000,
      {HistogramBucket{Value::Timestamp(TimestampValue{10, 0, 0}),
                       Value::Timestamp(TimestampValue{10, 800'000'000, 0}),
                       1000, 1000, 1}},
      {ValueFrequency{Value::Timestamp(TimestampValue{10, 0, 0}), 1}},
      {ValueFrequency{Value::Timestamp(TimestampValue{10, 800'000'000, 0}), 1}},
      {}, 0.0);
  EXPECT_NEAR(ts_subsec.EstimateRange(
                  std::nullopt, true,
                  Value::Timestamp(TimestampValue{10, 200'000'000, 0}), false),
              250.0, 15.0);

  const ColumnStats iv_bucket = ColumnStats::FromRawParts(
      ValueType::kInterval, 1000, 0, 1000,
      {HistogramBucket{
          Value::Interval(IntervalValue{.months = 0, .days = 0, .nanos = 0}),
          Value::Interval(IntervalValue{.months = 0, .days = 100, .nanos = 0}),
          1000, 1000, 1}},
      {ValueFrequency{
          Value::Interval(IntervalValue{.months = 0, .days = 0, .nanos = 0}),
          1}},
      {ValueFrequency{
          Value::Interval(IntervalValue{.months = 0, .days = 100, .nanos = 0}),
          1}},
      {}, 0.0);
  EXPECT_NEAR(iv_bucket.EstimateRange(std::nullopt, true,
                                      Value::Interval(IntervalValue{
                                          .months = 0, .days = 40, .nanos = 0}),
                                      false),
              400.0, 20.0);

  // TLSTCOL9, TLSTSMP9, and TLCSST09 round-trip for all 4 native types.
  std::vector<ColumnStats> native_cols;
  for (size_t c = 0; c < 4; ++c) {
    std::string buf;
    Encoder enc(buf);
    enc << stats.Column(c);
    std::istringstream iss(buf);
    Decoder dec(iss);
    ColumnStats round_tripped;
    dec >> round_tripped;
    ASSERT_FALSE(dec.Failed());
    EXPECT_EQ(round_tripped, stats.Column(c));
    native_cols.push_back(std::move(round_tripped));
  }

  RowSampleData sample;
  sample.rows = {
      Row({Value::TimeFromNanos(exact_time_ns),
           Value::Timestamp(TimestampValue{-10, 5, 0}),
           Value::Datetime(TimestampValue{base_sec, 999'999'999, 0}),
           Value::Interval(mid_iv)}),
      Row({Value(), Value(), Value(), Value()}),
  };
  const std::vector<StatsColumnSpec> native_specs = {
      {.type = ValueType::kTime},
      {.type = ValueType::kTimestamp},
      {.type = ValueType::kDatetime},
      {.type = ValueType::kInterval}};
  ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, chunks,
                        EncodeRowSampleChunksV9(sample, 4));
  ASSERT_EQ(chunks.size(), 1U);
  RowSampleData decoded_sample;
  ASSERT_SUCCESS(
      DecodeRowSampleChunkV9(chunks[0], native_specs, &decoded_sample));
  EXPECT_EQ(decoded_sample, sample);

  TlcsStatsBundle bundle;
  bundle.columns = native_cols;
  bundle.row_sample = std::make_shared<RowSampleData>(sample);
  bundle.is_measured = true;
  ASSIGN_OR_ASSERT_FAIL(std::string, tlcs_blob, EncodeTlcsStats(bundle));
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, decoded_bundle,
                        DecodeTlcsStatsV9(tlcs_blob, 4));
  EXPECT_EQ(decoded_bundle.columns, native_cols);
  ASSERT_NE(decoded_bundle.row_sample, nullptr);
  EXPECT_EQ(*decoded_bundle.row_sample, sample);

  // StreamingStatsCollector::AddTimestamp (and AddInt for kTime).
  const Schema stream_sc("ss", {Column("tm", ValueType::kTime),
                                Column("ts", ValueType::kTimestamp),
                                Column("dt", ValueType::kDatetime)});
  StreamingStatsCollector collector(stream_sc);
  for (int64_t i = 0; i < 10; ++i) {
    collector.BeginRow();
    if (i == 0) {
      collector.AddNull(0);
      collector.AddNull(1);
      collector.AddNull(2);
    } else {
      collector.AddInt(0, i * kNanosPerSecond);
      collector.AddTimestamp(1, TimestampValue{base_sec + i, 123, 0});
      collector.AddTimestamp(2, TimestampValue{base_sec - i, 456, 0});
    }
    collector.EndRow();
  }
  const std::string stream_enc = collector.FinishEncoded();
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, stream_dec,
                        DecodeTlcsStatsV9(stream_enc, 3));
  ASSERT_EQ(stream_dec.columns.size(), 3U);
  for (size_t c = 0; c < 3; ++c) {
    EXPECT_EQ(stream_dec.columns[c].NonNullCount(), 9U);
    EXPECT_EQ(stream_dec.columns[c].NullCount(), 1U);
    EXPECT_EQ(stream_dec.columns[c].Distinct(), 9U);
  }
  EXPECT_EQ(stream_dec.columns[0].Type(), ValueType::kTime);
  EXPECT_EQ(stream_dec.columns[1].Type(), ValueType::kTimestamp);
  EXPECT_EQ(stream_dec.columns[2].Type(), ValueType::kDatetime);
}

TEST(StatsV8SelectivityTest, InListDedupKeepsFirstOccurrenceOrderAndSemantics) {
  Column ci("ci", ValueType::kVarChar);
  ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sc(
      "dd", {Column("b", ValueType::kInt64), ci,
             Column("d", ValueType::kDouble), Column("u", ValueType::kInt64)});
  StreamingStatsCollector c(sc);
  for (int64_t i = 0; i < 1000; ++i) {
    c.AddRow(Row(
        {Value(i % 200),
         Value("k" + std::to_string(i % 50))
             .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive)),
         Value(static_cast<double>(i % 10) - 5.0), Value(i)}));
  }
  auto cols = c.FinishStats();
  cols[3] = ColumnStats(ValueType::kInt64);  // unmeasured
  TableStatistics ts(sc);
  ts.Assign(1000, cols, /*layout_generation=*/1, true);
  const auto in_list = [](std::string_view col, const std::vector<Value>& vs) {
    std::vector<Expression> items;
    items.reserve(vs.size());
    for (const Value& v : vs) {
      items.push_back(ConstantValueExp(v));
    }
    return InExpressionExp(ColumnValueExp(col), std::move(items));
  };
  const auto ints = [](std::initializer_list<int64_t> xs) {
    std::vector<Value> out;
    for (const int64_t x : xs) {
      out.emplace_back(x);
    }
    return out;
  };
  std::vector<Value> big;
  std::vector<Value> big_distinct;
  for (int64_t r = 0; r < 100; ++r) {
    for (int64_t k = 0; k < 40; ++k) {
      big.emplace_back((k * 7) % 40);
    }
  }
  for (int64_t k = 0; k < 40; ++k) {
    big_distinct.emplace_back((k * 7) % 40);
  }
  const std::vector<Value> ci_dups = {
      Value(std::string("k1")), Value(std::string("K1")),
      Value(std::string("k2")), Value(std::string("K2")),
      Value(std::string("k1"))};
  const std::vector<Value> ci_distinct = {Value(std::string("k1")),
                                          Value(std::string("k2"))};

  const double big_sel = ts.EstimateSelectivity(sc, in_list("b", big));
  const double big_distinct_sel =
      ts.EstimateSelectivity(sc, in_list("b", big_distinct));
  const double ooo_sel =
      ts.EstimateSelectivity(sc, in_list("b", ints({7, 3, 7, 1, 3})));
  const double ooo_distinct_sel =
      ts.EstimateSelectivity(sc, in_list("b", ints({7, 3, 1})));
  const double ci_sel = ts.EstimateSelectivity(sc, in_list("ci", ci_dups));
  const double ci_distinct_sel =
      ts.EstimateSelectivity(sc, in_list("ci", ci_distinct));
  const double zero_sel =
      ts.EstimateSelectivity(sc, in_list("d", {Value(0.0), Value(-0.0)}));
  const double zero_distinct_sel =
      ts.EstimateSelectivity(sc, in_list("d", {Value(0.0)}));
  const double unmeasured_sel =
      ts.EstimateSelectivity(sc, in_list("u", ints({1, 1, 2, 2, 3})));
  const double unmeasured_distinct_sel =
      ts.EstimateSelectivity(sc, in_list("u", ints({1, 2, 3})));
  const TableStatistics big_filt = ts.Filter(sc, in_list("b", big));
  const TableStatistics big_distinct_filt =
      ts.Filter(sc, in_list("b", big_distinct));

  EXPECT_DOUBLE_EQ(big_sel, big_distinct_sel);
  EXPECT_GT(big_sel, 0.0);
  EXPECT_DOUBLE_EQ(ooo_sel, ooo_distinct_sel);
  EXPECT_DOUBLE_EQ(ci_sel, ci_distinct_sel);
  EXPECT_DOUBLE_EQ(zero_sel, zero_distinct_sel);
  EXPECT_DOUBLE_EQ(unmeasured_sel, unmeasured_distinct_sel);
  EXPECT_EQ(big_filt.Rows(), big_distinct_filt.Rows());
  EXPECT_EQ(big_filt.Column(0).Distinct(),
            big_distinct_filt.Column(0).Distinct());
  EXPECT_LE(big_filt.Column(0).Distinct(), 40U);
}

TEST(StatsV8NativeTemporalTest, CoerceRejectsMoreThanNineFractionalDigits) {
  const Schema sc("fd", {Column("tm", ValueType::kTime),
                         Column("ts", ValueType::kTimestamp)});
  StreamingStatsCollector c(sc);
  const int64_t base_sec =
      Value::Date("2020-01-01").value.int_value * kSecondsPerDay;
  for (int64_t i = 0; i < 1000; ++i) {
    c.AddRow(
        Row({Value::TimeFromNanos(i * 86 * kNanosPerSecond),
             Value::Timestamp(TimestampValue{base_sec + (i * 3600), 0, 0})}));
  }
  TableStatistics ts(sc);
  ts.Assign(1000, c.FinishStats(), /*layout_generation=*/1, true);
  const auto lt = [&](std::string_view col, std::string text) {
    return ts.EstimateSelectivity(
        sc, Cmp(col, BinaryOperation::kLessThan, Value(std::move(text))));
  };

  const double tm_nine = lt("tm", "23:59:59.999999999");
  const double tm_ten = lt("tm", "23:59:59.9999999999");
  const double ts_nine = lt("ts", "2030-01-01 00:00:00.000000001");
  const double ts_ten = lt("ts", "2030-01-01 00:00:00.0000000001");

  // Nine digits coerce exactly (nearly every row qualifies); ten digits are
  // rejected and fall back to the neutral unknown-bound prior.
  EXPECT_GT(tm_nine, 0.9);
  EXPECT_GT(tm_ten, 0.0);
  EXPECT_LT(tm_ten, 0.5);
  EXPECT_GT(ts_nine, 0.9);
  EXPECT_GT(ts_ten, 0.0);
  EXPECT_LT(ts_ten, 0.5);
}

TEST_F(TableStatisticsExtraTest, EstimateJoinMatchesFastPathParity) {
  auto naive_estimate = [](const ColumnStats& lhs, const ColumnStats& rhs,
                           bool null_safe) -> double {
    const double cross =
        static_cast<double>(lhs.NonNullCount()) * rhs.NonNullCount();
    const double null_pairs =
        null_safe ? static_cast<double>(lhs.NullCount()) * rhs.NullCount()
                  : 0.0;
    if (cross == 0.0) {
      return null_pairs;
    }
    const bool same_coll = lhs.CollationId() == rhs.CollationId();
    const Collation coll =
        same_coll ? CollationOf(lhs.CollationId()) : Collation::kNone;
    const auto is_nan = [](const Value& v) {
      return v.type == ValueType::kDouble && std::isnan(v.value.double_value);
    };
    double l_mass = static_cast<double>(lhs.NonNullCount());
    double r_mass = static_cast<double>(rhs.NonNullCount());
    std::vector<Value> tracked;
    for (const auto* mcv : {&lhs.MostCommonValues(), &rhs.MostCommonValues()}) {
      for (const ValueFrequency& f : *mcv) {
        if (f.truncated || is_nan(f.value)) {
          continue;
        }
        const bool seen = std::ranges::any_of(tracked, [&](const Value& v) {
          return same_coll ? (v.type == f.value.type &&
                              CompareUnderCollation(v, f.value, coll) == 0)
                           : (v.type == f.value.type && v == f.value);
        });
        if (!seen) {
          tracked.push_back(f.value);
        }
      }
    }
    double pairs = 0.0;
    for (const Value& v : tracked) {
      const double l = std::min(l_mass, lhs.EstimateEqual(v));
      const double r = std::min(r_mass, rhs.EstimateEqual(v));
      pairs += l * r;
      l_mass -= l;
      r_mass -= r;
    }
    if (lhs.Histogram().empty() && rhs.Histogram().empty()) {
      return std::clamp(pairs, 0.0, cross) + null_pairs;
    }
    return -1.0;
  };

  // High-MCV 100x100 overlap on INT64 (including misses into histograms).
  {
    std::vector<ValueFrequency> lmcv;
    std::vector<ValueFrequency> rmcv;
    for (int64_t i = 0; i < 100; ++i) {
      lmcv.push_back(ValueFrequency{.value = Value(i * 2), .count = 10});
      rmcv.push_back(
          ValueFrequency{.value = Value(i * 2 + (i < 50 ? 0 : 1)), .count = 8});
    }
    const ColumnStats l = ColumnStats::FromRawParts(
        ValueType::kInt64, 1000, 5, 100, {}, {}, {}, std::move(lmcv), 0.0);
    const ColumnStats r = ColumnStats::FromRawParts(
        ValueType::kInt64, 800, 7, 100, {}, {}, {}, std::move(rmcv), 0.0);

    EXPECT_DOUBLE_EQ(l.EstimateJoinMatches(r, false),
                     naive_estimate(l, r, false));
    EXPECT_DOUBLE_EQ(l.EstimateJoinMatches(r, true),
                     naive_estimate(l, r, true));
  }

  // Case-insensitive VARCHAR MCV folding and binary vs und:ci mismatch.
  {
    const uint8_t ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
    const ColumnStats l_ci = ColumnStats::FromRawParts(
        ValueType::kVarChar, 30, 0, 3, {}, {}, {},
        {{Value("Alpha"), 10}, {Value("Beta"), 10}, {Value("Gamma"), 10}}, 0.0,
        0.0, 0.0, 0.0, ci);
    const ColumnStats r_ci = ColumnStats::FromRawParts(
        ValueType::kVarChar, 20, 0, 2, {}, {}, {},
        {{Value("alpha"), 12}, {Value("DELTA"), 8}}, 0.0, 0.0, 0.0, 0.0, ci);
    const ColumnStats r_bin = ColumnStats::FromRawParts(
        ValueType::kVarChar, 20, 0, 2, {}, {}, {},
        {{Value("alpha"), 12}, {Value("Alpha"), 8}}, 0.0, 0.0, 0.0, 0.0, 0);

    EXPECT_DOUBLE_EQ(l_ci.EstimateJoinMatches(r_ci, false),
                     naive_estimate(l_ci, r_ci, false));
    EXPECT_DOUBLE_EQ(l_ci.EstimateJoinMatches(r_bin, false),
                     naive_estimate(l_ci, r_bin, false));
  }

  // DOUBLE -0.0 / +0.0 folding with NaN ignored when null_safe=false.
  {
    const double neg_zero = -0.0;
    const double pos_zero = +0.0;
    const ColumnStats l = ColumnStats::FromRawParts(
        ValueType::kDouble, 25, 0, 3, {}, {}, {},
        {{Value(neg_zero), 10}, {Value(1.5), 15}}, 0.0);
    const ColumnStats r = ColumnStats::FromRawParts(
        ValueType::kDouble, 30, 0, 2, {}, {}, {},
        {{Value(pos_zero), 20}, {Value(2.5), 10}}, 0.0);

    EXPECT_DOUBLE_EQ(l.EstimateJoinMatches(r, false),
                     naive_estimate(l, r, false));
  }

  // Overlapping INT64 128-bucket histograms exercise cached open/position math.
  {
    std::vector<HistogramBucket> lh;
    std::vector<HistogramBucket> rh;
    for (int64_t i = 0; i < 128; ++i) {
      lh.push_back(HistogramBucket{
          .lower = Value(i * 10),
          .upper = Value((i + 1) * 10),
          .count = 20,
          .distinct = 5,
      });
      rh.push_back(HistogramBucket{
          .lower = Value(i * 10 + 5),
          .upper = Value((i + 1) * 10 + 5),
          .count = 15,
          .distinct = 5,
      });
    }
    const ColumnStats l = ColumnStats::FromRawParts(
        ValueType::kInt64, 2560, 0, 640, std::move(lh), {}, {},
        {{Value(int64_t{5}), 50}, {Value(int64_t{105}), 50}}, 0.0);
    const ColumnStats r = ColumnStats::FromRawParts(
        ValueType::kInt64, 1920, 0, 640, std::move(rh), {}, {},
        {{Value(int64_t{105}), 40}, {Value(int64_t{205}), 40}}, 0.0);

    const double est = l.EstimateJoinMatches(r, false);
    EXPECT_TRUE(std::isfinite(est));
    EXPECT_GT(est, 0.0);
    EXPECT_LE(est, 2560.0 * 1920.0);
    EXPECT_DOUBLE_EQ(est, r.EstimateJoinMatches(l, false));
  }
}

TEST(StatsV8PropagationTest, ClipToRangeRenormalizesDistScaleForPointAndRange) {
  ColumnStats dim = ColumnStats::FromRawParts(
      ValueType::kInt64, 200, 0, 200,
      {{Value(int64_t{1}), Value(int64_t{100}), 100, 100, 1},
       {Value(int64_t{100}), Value(int64_t{200}), 100, 100, 1}},
      {{Value(int64_t{1}), 1, false}}, {{Value(int64_t{200}), 1, false}}, {},
      1.0);
  const ColumnStats fact = ColumnStats::FromRawParts(
      ValueType::kInt64, 10000, 0, 200,
      {{Value(int64_t{2}), Value(int64_t{200}), 5000, 199, 25}},
      {{Value(int64_t{1}), 5000, false}}, {{Value(int64_t{200}), 25, false}},
      {{Value(int64_t{1}), 5000, false}}, 0.0);

  // Simulate TransformBy scaling dim by 1/200 before clipping to d.id = 1.
  ColumnStats dim_eq = dim;
  dim_eq *= (1.0 / 200.0);
  dim_eq.SetCounts(1, 0, 1);
  dim_eq.ClipToRange(Value(int64_t{1}), true, Value(int64_t{1}), true);

  EXPECT_DOUBLE_EQ(dim_eq.DistScale(), 1.0);
  EXPECT_DOUBLE_EQ(dim_eq.EstimateEqual(Value(int64_t{1})), 1.0);
  EXPECT_NEAR(fact.EstimateJoinMatches(dim_eq), 5000.0, 1e-6);

  // Range clip after scaling by 10/200 must renormalize surviving mass to 10.
  ColumnStats dim_range = dim;
  dim_range *= 0.05;
  dim_range.SetCounts(10, 0, 10);
  dim_range.ClipToRange(Value(int64_t{1}), true, Value(int64_t{10}), true);

  double scaled_mass = 0.0;
  for (const auto& b : dim_range.Histogram()) {
    scaled_mass += static_cast<double>(b.count) * dim_range.DistScale();
  }
  EXPECT_NEAR(scaled_mass, 10.0, 1e-6);
}

TEST(StatsV8PropagationTest,
     SyntheticZeroCountBoundsDoNotActAsExactFrequencies) {
  const ColumnStats synth = ColumnStats::FromRawParts(
      ValueType::kInt64, 2000, 0, 5, {}, {{Value(int64_t{0}), 0, false}},
      {{Value(int64_t{4}), 0, false}}, {}, 0.0);

  const double eq0 = synth.EstimateEqual(Value(int64_t{0}));
  const double eq4 = synth.EstimateEqual(Value(int64_t{4}));

  EXPECT_DOUBLE_EQ(eq0, 400.0);
  EXPECT_DOUBLE_EQ(eq4, 400.0);

  const double nan = std::numeric_limits<double>::quiet_NaN();
  const ColumnStats synth_nan = ColumnStats::FromRawParts(
      ValueType::kDouble, 100, 0, 10,
      {{Value(nan), Value(nan), 20, 1, 20},
       {Value(1.0), Value(10.0), 80, 9, 8}},
      {{Value(nan), 0, false}}, {{Value(10.0), 0, false}}, {}, 0.0);
  EXPECT_NEAR(synth_nan.EstimateRange(Value(1.0), true, Value(10.0), true),
              80.0, 1e-6);
}

TEST(StatsV8PropagationTest, BlockSampledGeeNdvUsesConsistentSampleScale) {
  // 100M unique column, 10M scanned in sampled blocks (pop_scale=10), 16,384
  // reservoir: true GEE = 10M * sqrt(10) ~= 31.62M (not ~10.03M).
  const size_t unique_est = EstimateBlockSampledGeeNdv(
      /*scanned_non_null=*/10'000'000, /*population_non_null=*/100'000'000,
      /*pop_scale=*/10.0, /*hll_estimate=*/10'000'000,
      /*reservoir_rows=*/16'384, /*reservoir_distinct=*/16'384,
      /*reservoir_singletons=*/16'384, /*reservoir_exact_repeats=*/0);
  EXPECT_NEAR(static_cast<double>(unique_est), 10'000'000.0 * std::sqrt(10.0),
              10.0);

  // Low-cardinality column (10 values, 0 singletons) stays at 10.
  EXPECT_EQ(EstimateBlockSampledGeeNdv(10'000'000, 100'000'000, 10.0, 10,
                                       16'384, 10, 0, 10),
            10U);

  // Unique >64B strings sharing a 64B prefix collapse in the reservoir, but
  // exact_repeats == 0 and pigeonhole bound recovers all 10M singletons.
  const size_t trunc_est = EstimateBlockSampledGeeNdv(
      10'000'000, 100'000'000, 10.0, 10'000'000, 16'384, 1, 0, 0);
  EXPECT_NEAR(static_cast<double>(trunc_est), 10'000'000.0 * std::sqrt(10.0),
              10.0);

  // 10 heavy keys + 100k unique tail keys (1% of rows -> 164 in reservoir).
  const size_t skewed_est = EstimateBlockSampledGeeNdv(
      10'000'000, 100'000'000, 10.0, 100'010, 16'384, 174, 164, 10);
  EXPECT_NEAR(static_cast<double>(skewed_est),
              100'010.0 + (std::sqrt(10.0) - 1.0) * 100'000.0, 100.0);
}

TEST(StatsV8PropagationTest, FilterFloorsPositiveSubHalfRowButKeepsProvenZero) {
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  TableStatistics ts(sc);
  ts.Assign(
      1,
      {ColumnStats::FromRawParts(ValueType::kInt64, 1, 0, 1, {},
                                 {{Value(int64_t{5}), 1, false}},
                                 {{Value(int64_t{5}), 1, false}}, {}, 0.0),
       ColumnStats(ValueType::kInt64)},
      /*layout_generation=*/1, /*is_measured=*/true);

  const TableStatistics pos =
      ts.Filter(sc, Cmp("v", BinaryOperation::kGreaterThan, Value(int64_t{0})));
  const TableStatistics contra = ts.Filter(
      sc, And(Cmp("k", BinaryOperation::kGreaterThan, Value(int64_t{10})),
              Cmp("k", BinaryOperation::kLessThan, Value(int64_t{5}))));
  const TableStatistics is_null =
      ts.Filter(sc, UnaryExpressionExp(ColumnValueExp(ColumnName("k")),
                                       UnaryOperation::kIsNull));

  EXPECT_EQ(pos.Rows(), 1U);
  EXPECT_EQ(pos.Column(0).NonNullCount(), 1U);
  EXPECT_EQ(contra.Rows(), 0U);
  EXPECT_EQ(is_null.Rows(), 0U);
}

TEST(StatsV8PropagationTest, JsonHllTagMatchesBetweenRowAndStreamingVarChar) {
  const Schema sc("j", {Column("payload", ValueType::kVarChar)});
  StreamingStatsCollector row_col(sc);
  StreamingStatsCollector stream_col(sc);
  StreamingStatsCollector plain_col(sc);
  for (int i = 0; i < 20; ++i) {
    const std::string s = "{\"k\":" + std::to_string(i) + "}";
    row_col.AddRow(Row({Value(std::string(s)).WithJson()}));
    stream_col.BeginRow();
    stream_col.AddVarChar(0, s, /*is_json=*/true);
    stream_col.EndRow();
    plain_col.BeginRow();
    plain_col.AddVarChar(0, s, /*is_json=*/false);
    plain_col.EndRow();
  }

  const auto r_stats = row_col.FinishStats();
  const auto s_stats = stream_col.FinishStats();
  const auto p_stats = plain_col.FinishStats();

  ASSERT_NE(r_stats[0].Hll(), nullptr);
  ASSERT_NE(s_stats[0].Hll(), nullptr);
  ASSERT_NE(p_stats[0].Hll(), nullptr);
  EXPECT_EQ(
      stats::HllSketch::EstimateUnion(*r_stats[0].Hll(), *s_stats[0].Hll()),
      20U);
  EXPECT_EQ(
      stats::HllSketch::EstimateUnion(*r_stats[0].Hll(), *p_stats[0].Hll()),
      40U);
}

TEST(StatsV8PropagationTest,
     TruncatedHistogramBoundaryDoesNotFalselyReturnZeroJoinMatches) {
  // 62 'a's + 3-byte UTF-8 char (65B) compacts to a 62-byte prefix "aaa...a",
  // which compares strictly below "aaa...ab" (63B) even though the full string
  // sorts inside ["aaa...ab", "b"].
  const std::string pfx62(62, 'a');
  const std::string full_utf8 = pfx62 + "\xE6\x97\xA5";
  const ColumnStats left = ColumnStats::FromRawParts(
      ValueType::kVarChar, 100, 0, 10,
      {{Value(std::string(full_utf8)), Value(std::string(full_utf8)), 100, 10,
        10}},
      {}, {}, {}, 0.0, 0.0, 0.0, 65.0, 0, false, true, false, 0, nullptr,
      /*has_truncated_values=*/true);
  const ColumnStats right_overlap = ColumnStats::FromRawParts(
      ValueType::kVarChar, 100, 0, 10,
      {{Value(pfx62 + "b"), Value("b"), 100, 10, 10}}, {}, {}, {}, 0.0);
  const ColumnStats right_disjoint = ColumnStats::FromRawParts(
      ValueType::kVarChar, 100, 0, 10, {{Value("y"), Value("z"), 100, 10, 10}},
      {}, {}, {}, 0.0);

  EXPECT_GT(left.EstimateJoinMatches(right_overlap), 0.0);
  EXPECT_GT(right_overlap.EstimateJoinMatches(left), 0.0);
  EXPECT_DOUBLE_EQ(left.EstimateJoinMatches(right_disjoint), 0.0);

  // Oversized ARRAY values are omitted (not prefix-truncated), so truncation on
  // only the upper side (lo_trunc=true, hi_trunc=false) must still prevent
  // returning a false 0.
  const Value arr_lo = Value::Array({Value(int64_t{1})}, "INT64");
  const Value arr_hi = Value::Array({Value(int64_t{9})}, "INT64");
  const ColumnStats arr_left = ColumnStats::FromRawParts(
      ValueType::kArray, 100, 0, 10, {{arr_lo, arr_lo, 100, 10, 10}}, {}, {},
      {}, 0.0);
  const ColumnStats arr_right_trunc = ColumnStats::FromRawParts(
      ValueType::kArray, 100, 0, 10, {{arr_hi, arr_hi, 100, 10, 10}}, {}, {},
      {}, 0.0, 0.0, 0.0, 16.0, 0, false, true, false, 0, nullptr,
      /*has_truncated_values=*/true);
  const ColumnStats arr_right_exact = ColumnStats::FromRawParts(
      ValueType::kArray, 100, 0, 10, {{arr_hi, arr_hi, 100, 10, 10}}, {}, {},
      {}, 0.0);

  EXPECT_GT(arr_left.EstimateJoinMatches(arr_right_trunc), 0.0);
  EXPECT_GT(arr_right_trunc.EstimateJoinMatches(arr_left), 0.0);
  EXPECT_DOUBLE_EQ(arr_left.EstimateJoinMatches(arr_right_exact), 0.0);
}

TEST(StatsV9CollectionTest, GapAwareHistogramSplitsBimodalAndInfinities) {
  const Schema sc(
      "bm", {Column("x", ValueType::kDouble), Column("y", ValueType::kDouble)});
  StreamingStatsCollector c(sc);
  const double inf = std::numeric_limits<double>::infinity();
  for (int i = 0; i < 2000; ++i) {
    // 1373 is deliberately not a multiple of 2000/128 so plain equi-depth
    // would straddle the [10, 1000] gap with a single bucket.
    const double x = i < 1373 ? (static_cast<double>(i) * 10.0 / 1373.0)
                              : (1000.0 + static_cast<double>(i - 1373) * 0.01);
    const double y = (i == 0)      ? -inf
                     : (i == 1999) ? inf
                                   : static_cast<double>(i);
    c.BeginRow();
    c.AddDouble(0, x);
    c.AddDouble(1, y);
    c.EndRow();
  }

  const auto stats = c.FinishStats();
  const ColumnStats& xs = stats[0];
  const ColumnStats& ys = stats[1];

  ASSERT_FALSE(xs.Histogram().empty());
  EXPECT_LE(xs.Histogram().size(), kMaxHistogramBucketCount);
  for (const HistogramBucket& b : xs.Histogram()) {
    const double lo = b.lower.value.double_value;
    const double hi = b.upper.value.double_value;
    EXPECT_FALSE(lo < 10.0 && hi >= 1000.0)
        << "bucket straddled bimodal gap: [" << lo << ", " << hi << "]";
  }
  EXPECT_DOUBLE_EQ(xs.EstimateRange(Value(100.0), true, Value(900.0), true),
                   0.0);
  EXPECT_NEAR(xs.EstimateRange(Value(0.0), true, Value(10.0), true), 1373.0,
              5.0);
  ASSERT_GE(ys.Histogram().size(), 3U);
  EXPECT_EQ(ys.Histogram().front().lower.value.double_value, -inf);
  EXPECT_EQ(ys.Histogram().front().upper.value.double_value, -inf);
  EXPECT_EQ(ys.Histogram().back().lower.value.double_value, inf);
  EXPECT_EQ(ys.Histogram().back().upper.value.double_value, inf);
  for (const ColumnStats& cs : {xs, ys}) {
    ASSIGN_OR_ASSERT_FAIL(std::string, enc, TryEncode(cs));
    ASSIGN_OR_ASSERT_FAIL(ColumnStats, dec, Decode<ColumnStats>(enc));
    EXPECT_EQ(dec, cs);
  }
}

TEST(StatsV9CollectionTest, LongStringMcvsUpTo256BAndHashedOver256B) {
  const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
  Column ci_col("u", ValueType::kVarChar);
  ci_col.SetCollation(ci);
  const Schema sc("urls", {Column("s", ValueType::kVarChar), ci_col,
                           Column("utf", ValueType::kVarChar)});
  StreamingStatsCollector c(sc);
  const std::string pfx80(80, 'p');
  const std::string s_a = pfx80 + "_alpha_hot";
  const std::string s_b = pfx80 + "_beta_warm";
  const std::string pfx280 = "HTTPS://EXAMPLE.COM/" + std::string(260, 'Q');
  const std::string u_a = pfx280 + "/PAGE_A";
  const std::string u_a_low = FoldCaseForCollation(u_a);
  const std::string u_b = pfx280 + "/PAGE_B";
  const std::string u_unseen = pfx280 + "/PAGE_Z";
  const std::string utf_straddle = std::string(63, 'a') + "\xC3\xA9";
  const std::string utf_ascii64 = std::string(63, 'a') + "b";

  for (int i = 0; i < 200; ++i) {
    const std::string s = (i < 90)    ? s_a
                          : (i < 130) ? s_b
                                      : (pfx80 + "_r" + std::to_string(i));
    const std::string u = (i < 50)    ? u_a
                          : (i < 100) ? u_a_low
                          : (i < 140) ? u_b
                                      : (pfx280 + "/R" + std::to_string(i));
    const std::string utf =
        (i == 0)   ? utf_straddle
        : (i == 1) ? utf_ascii64
                   : (std::string(63, 'a') + "\xC3\xA9" + std::to_string(i));
    c.AddRow(
        Row({Value(std::string(s)), Value(std::string(u)).WithCollation(ci),
             Value(std::string(utf))}));
  }

  const auto stats = c.FinishStats();
  ASSERT_EQ(stats.size(), 3U);
  for (const ColumnStats& cs : stats) {
    ASSIGN_OR_ASSERT_FAIL(std::string, enc, TryEncode(cs));
    ASSIGN_OR_ASSERT_FAIL(ColumnStats, dec, Decode<ColumnStats>(enc));
    EXPECT_EQ(dec, cs);
  }
  EXPECT_DOUBLE_EQ(stats[0].EstimateEqual(Value(std::string(s_a))), 90.0);
  EXPECT_DOUBLE_EQ(stats[0].EstimateEqual(Value(std::string(s_b))), 40.0);
  EXPECT_FALSE(stats[0].MostCommonValues()[0].truncated);
  EXPECT_LT(stats[0].EstimateEqual(Value(pfx80 + "_missing")), 5.0);

  ASSERT_GE(stats[1].MostCommonValues().size(), 2U);
  EXPECT_TRUE(stats[1].MostCommonValues()[0].truncated);
  EXPECT_TRUE(stats[1].MostCommonValues()[0].has_full_hash);
  EXPECT_DOUBLE_EQ(stats[1].EstimateEqual(Value(std::string(u_a))), 100.0);
  EXPECT_DOUBLE_EQ(stats[1].EstimateEqual(Value(std::string(u_a_low))), 100.0);
  EXPECT_DOUBLE_EQ(stats[1].EstimateEqual(Value(std::string(u_b))), 40.0);
  EXPECT_LT(stats[1].EstimateEqual(Value(std::string(u_unseen))), 5.0);
  size_t u_mass = 0;
  for (const auto& m : stats[1].MostCommonValues()) u_mass += m.count;
  for (const auto& b : stats[1].Histogram()) u_mass += b.count;
  EXPECT_EQ(u_mass, 200U);
}

TEST(StatsV9CollectionTest,
     EstimateEqualHonorsExplicitCaseInsensitiveLiteralOnBinaryColumn) {
  const Schema sc("ci_lit", {Column("btag", ValueType::kVarChar)});
  StreamingStatsCollector c(sc);
  for (int i = 0; i < 60; ++i) {
    c.AddRow(Row({Value("Hit")}));
  }
  for (int i = 0; i < 40; ++i) {
    c.AddRow(Row({Value("hit")}));
  }
  for (int i = 0; i < 100; ++i) {
    c.AddRow(Row({Value("miss")}));
  }
  const auto stats = c.FinishStats();
  ASSERT_EQ(stats.size(), 1U);
  const Value ci_hit =
      ApplyCollation(Value("HIT"), Collation::kCaseInsensitive);
  EXPECT_DOUBLE_EQ(stats[0].EstimateEqual(Value("HIT")), 0.0);
  EXPECT_DOUBLE_EQ(stats[0].EstimateEqual(ci_hit), 100.0);

  // Also cover residual non-MCV tail so binary-ordered hist is never searched
  // with und:ci.
  StreamingStatsCollector c_tail(sc);
  for (int i = 0; i < 50; ++i) {
    c_tail.AddRow(Row({Value("Hit")}));
  }
  for (int i = 0; i < 250; ++i) {
    c_tail.AddRow(Row({Value("k_" + std::to_string(i))}));
  }
  const auto tail_stats = c_tail.FinishStats();
  ASSERT_EQ(tail_stats.size(), 1U);
  EXPECT_GE(tail_stats[0].EstimateEqual(ci_hit), 50.0);
}

TEST(StatsV9CollectionTest, LpNormsOver16KSortedUnsortedAndUnique) {
  constexpr int64_t kRows = 20000;
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(ci);
  const Schema sc("lp", {Column("sorted_k", ValueType::kInt64),
                         Column("unsorted_k", ValueType::kInt64),
                         Column("dbl_k", ValueType::kDouble), ci_col});
  StreamingStatsCollector c(sc);
  std::mt19937_64 rng(9001);
  std::vector<int64_t> perm(kRows);
  for (int64_t i = 0; i < kRows; ++i) {
    perm[static_cast<size_t>(i)] = (i < 4000)   ? 7
                                   : (i < 6000) ? 42
                                                : (1000 + (i % 5000));
  }
  std::shuffle(perm.begin(), perm.end(), rng);
  std::vector<uint64_t> u_freq(6000, 0);
  for (int64_t v : perm) {
    ++u_freq[static_cast<size_t>(v)];
  }
  long double true_u_s2 = 0.0L, true_u_s4 = 0.0L;
  uint64_t true_u_max = 0;
  for (uint64_t f : u_freq) {
    const auto ld = static_cast<long double>(f);
    true_u_s2 += ld * ld;
    true_u_s4 += (ld * ld) * (ld * ld);
    true_u_max = std::max(true_u_max, f);
  }
  for (int64_t i = 0; i < kRows; ++i) {
    const int64_t sk = (i < 5000) ? 1 : (i < 8000) ? 2 : (i - 7997);
    const double dk = (i < 300)    ? nan
                      : (i < 1300) ? ((i & 1) ? -0.0 : 0.0)
                                   : static_cast<double>(perm[i]);
    const std::string sv =
        (i < 2500) ? ((i & 1) ? "HOT_KEY" : "hot_key")
                   : ("k_" + std::to_string(perm[static_cast<size_t>(i)]));
    c.BeginRow();
    c.AddInt(0, sk);
    c.AddInt(1, perm[static_cast<size_t>(i)]);
    c.AddDouble(2, dk);
    c.AddVarChar(3, sv);
    c.EndRow();
  }

  const auto stats = c.FinishStats();
  const double true_sk_l2 =
      std::sqrt((5000.0 * 5000.0) + (3000.0 * 3000.0) + 12000.0);
  const double true_sk_l4 =
      std::pow(std::pow(5000.0, 4) + std::pow(3000.0, 4) + 12000.0, 0.25);
  EXPECT_TRUE(stats[0].IsNonDecreasing());
  EXPECT_TRUE(stats[0].NormsExactUpper());
  EXPECT_TRUE(stats[0].LinfExactUpper());
  EXPECT_DOUBLE_EQ(stats[0].DegreeL1Norm(), 20000.0);
  EXPECT_DOUBLE_EQ(stats[0].DegreeLinfNorm(), 5000.0);
  EXPECT_GE(stats[0].DegreeL2Norm(), true_sk_l2);
  EXPECT_NEAR(stats[0].DegreeL2Norm(), true_sk_l2, 1e-6);
  EXPECT_GE(stats[0].DegreeL4Norm(), true_sk_l4);
  EXPECT_NEAR(stats[0].DegreeL4Norm(), true_sk_l4, 1e-6);

  const double true_u_l2 = static_cast<double>(std::sqrt(true_u_s2));
  const double true_u_l4 = static_cast<double>(std::sqrt(std::sqrt(true_u_s4)));
  EXPECT_FALSE(stats[1].IsNonDecreasing());
  EXPECT_TRUE(stats[1].NormsExactUpper());
  EXPECT_TRUE(stats[1].LinfExactUpper());
  EXPECT_GE(stats[1].DegreeLinfNorm(), static_cast<double>(true_u_max));
  EXPECT_GE(stats[1].DegreeL2Norm(), true_u_l2);
  EXPECT_GE(stats[1].DegreeL4Norm(), true_u_l4);
  EXPECT_LE(stats[1].DegreeLinfNorm(), stats[1].DegreeL4Norm());
  EXPECT_LE(stats[1].DegreeL4Norm(), stats[1].DegreeL2Norm());
  EXPECT_LE(stats[1].DegreeL2Norm(), stats[1].DegreeL1Norm());
  EXPECT_LE(stats[1].DegreeL2Est(), stats[1].DegreeL2Norm());
  EXPECT_NEAR(stats[1].DegreeL2Est(), true_u_l2, true_u_l2 * 0.25);

  EXPECT_TRUE(stats[2].NormsExactUpper());
  EXPECT_EQ(stats[2].NanCount(), 300U);
  EXPECT_GE(stats[2].DegreeLinfNorm(), 1000.0);
  EXPECT_TRUE(stats[3].NormsExactUpper());
  EXPECT_GE(stats[3].DegreeLinfNorm(), 2500.0);
  for (const ColumnStats& cs : stats) {
    ASSIGN_OR_ASSERT_FAIL(std::string, enc, TryEncode(cs));
    ASSIGN_OR_ASSERT_FAIL(ColumnStats, dec, Decode<ColumnStats>(enc));
    EXPECT_EQ(dec, cs);
  }

  // Enforced single-column unique index + parallel sorted RLE via Database.
  const std::string path = "lp_v9_uniq_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    Schema dsc(
        "u", {Column("uk", ValueType::kInt64), Column("sk", ValueType::kInt64),
              Column("rk", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, dsc));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "u", IndexSchema("idx_uk", {0}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl2, db->GetTable(ctx, "u"));
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t uk = (i * 7919) % kRows;  // gcd(7919, 20000) == 1, unsorted
      const int64_t sk = (i < 5000) ? 1 : (i < 8000) ? 2 : (i - 7997);
      ASSERT_SUCCESS(
          tbl2.Insert(ctx.txn_, Row({Value(uk), Value(sk),
                                     Value(perm[static_cast<size_t>(i)])}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "u"));
    TableStatistics ts(tbl.GetSchema());
    ASSERT_SUCCESS(ts.Update(ctx.txn_, tbl));
    EXPECT_TRUE(ts.Column(0).NormsExactUpper());
    EXPECT_DOUBLE_EQ(ts.Column(0).DegreeLinfNorm(), 1.0);
    EXPECT_NEAR(ts.Column(0).DegreeL2Norm(), std::sqrt(20000.0), 1e-9);
    EXPECT_TRUE(ts.Column(1).NormsExactUpper());
    EXPECT_DOUBLE_EQ(ts.Column(1).DegreeLinfNorm(), 5000.0);
    EXPECT_NEAR(ts.Column(1).DegreeL2Norm(), true_sk_l2, 1e-6);
    EXPECT_TRUE(ts.Column(2).NormsExactUpper());
    EXPECT_GE(ts.Column(2).DegreeL2Norm(), true_u_l2);
    EXPECT_GE(ts.Column(2).DegreeLinfNorm(), static_cast<double>(true_u_max));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->DeleteAll();
}

TEST(StatsV9CollectionTest, BigramDfAndCompositeStatsCollection) {
  const Schema sc(
      "bc",
      {Column("short_s", ValueType::kVarChar),
       Column("text_s", ValueType::kVarChar), Column("arr", ValueType::kArray),
       Column("st", ValueType::kStruct), Column("empty_st", ValueType::kStruct),
       Column("js", ValueType::kVarChar)});
  StreamingStatsCollector c(sc);
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const std::string huge_key(140, 'k');
  for (int i = 0; i < 400; ++i) {
    const char c1 = static_cast<char>('a' + (i / 20));
    const char c2 = static_cast<char>('a' + (i % 20));
    std::string txt = "zz_";
    txt.push_back(c1);
    txt.push_back(c2);
    if (i < 4) {
      txt += "_qx";
    }
    Value arr = (i == 0) ? Value::Array({}, "FLOAT64")
                         : Value::Array({Value(1.0), Value{}, Value(nan),
                                         Value(static_cast<double>(i % 5))},
                                        "FLOAT64");
    Value st =
        Value::Struct({{"a", (i % 4 == 0) ? Value{} : Value(int64_t{i % 10})},
                       {"b", Value(int64_t{i % 3})}});
    Value est = Value::Struct({});
    std::string jstr;
    if (i == 0) {
      jstr = "null";
    } else if (i == 1) {
      jstr = "true";
    } else if (i == 2) {
      jstr = "-42.5";
    } else if (i == 3) {
      jstr = "\"hello\"";
    } else if (i == 4) {
      jstr = "[1,2]";
    } else {
      jstr = "{\"\":1,\"a\\\"b\":" + std::to_string(i % 7) +
             ",\"a\\\"b\":99,\"" + huge_key + "\":0}";
    }
    Value jv(std::move(jstr));
    jv.SetJson();
    c.AddRow(Row({Value("ab"), Value(std::move(txt)), std::move(arr),
                  std::move(st), std::move(est), std::move(jv)}));
  }

  const auto stats = c.FinishStats();
  EXPECT_EQ(stats[0].BigramDf(), nullptr);  // avg_width == 2 < 4

  ASSERT_NE(stats[1].BigramDf(), nullptr);
  EXPECT_EQ(stats[1].BigramDf()->doc_count, 400U);
  EXPECT_EQ(stats[1].BigramDf()->top.size(), 256U);
  EXPECT_EQ(stats[1].BigramDf()->cms_rows, 4U);
  EXPECT_EQ(stats[1].BigramDf()->cms_width_log2, 8U);
  ASSERT_TRUE(stats[1].EstimateBigramSelectivity("zz").has_value());
  EXPECT_NEAR(*stats[1].EstimateBigramSelectivity("zz"), 1.0, 1e-6);
  ASSERT_TRUE(stats[1].EstimateBigramSelectivity("qx").has_value());
  EXPECT_GE(*stats[1].EstimateBigramSelectivity("qx"), 4.0 / 400.0 - 1e-6);
  EXPECT_LT(*stats[1].EstimateBigramSelectivity("qx"), 0.2);

  ASSERT_NE(stats[2].CompositeStats(), nullptr);
  const auto& arr = std::get<ArrayColumnStats>(stats[2].CompositeStats()->data);
  EXPECT_EQ(arr.empty_count, 1U);
  EXPECT_EQ(arr.min_len, 0U);
  EXPECT_EQ(arr.max_len, 4U);
  EXPECT_NEAR(arr.avg_len, (399.0 * 4.0) / 400.0, 1e-9);
  EXPECT_NEAR(arr.elem_null_frac, 0.25, 1e-9);
  ASSERT_FALSE(arr.elem_mcv.empty());
  EXPECT_EQ(arr.elem_mcv.front().value, Value(1.0));
  for (const auto& m : arr.elem_mcv) {
    EXPECT_FALSE(std::isnan(m.value.value.double_value));
  }

  ASSERT_NE(stats[3].CompositeStats(), nullptr);
  const auto& st = std::get<StructColumnStats>(stats[3].CompositeStats()->data);
  ASSERT_EQ(st.fields.size(), 2U);
  EXPECT_EQ(st.fields[0].null_count, 100U);
  EXPECT_EQ(st.fields[0].ndv, 10U);
  EXPECT_EQ(st.fields[1].null_count, 0U);
  EXPECT_EQ(st.fields[1].ndv, 3U);
  EXPECT_EQ(stats[4].CompositeStats(), nullptr);  // STRUCT<> omitted

  EXPECT_TRUE(stats[5].IsJson());
  EXPECT_EQ(stats[5].BigramDf(), nullptr);
  ASSERT_NE(stats[5].CompositeStats(), nullptr);
  const auto& js = std::get<JsonColumnStats>(stats[5].CompositeStats()->data);
  EXPECT_EQ(js.type_counts, (std::array<uint64_t, 6>{1, 1, 1, 1, 1, 395}));
  ASSERT_EQ(js.keys.size(), 2U);
  EXPECT_EQ(js.keys[0].key, "");
  EXPECT_EQ(js.keys[0].present_count, 395U);
  EXPECT_EQ(js.keys[0].ndv, 1U);
  EXPECT_EQ(js.keys[1].key, "a\"b");
  EXPECT_EQ(js.keys[1].present_count, 395U);  // dup key in object counted once
  EXPECT_EQ(js.keys[1].ndv, 7U);

  for (const ColumnStats& cs : stats) {
    ASSIGN_OR_ASSERT_FAIL(std::string, enc, TryEncode(cs));
    ASSIGN_OR_ASSERT_FAIL(ColumnStats, dec, Decode<ColumnStats>(enc));
    EXPECT_EQ(dec, cs);
  }
}

TEST(StatsV9CollectionTest, NonStickyRowSampleCellTruncMaskAndFilterRemap) {
  const Schema sc("ns", {Column("c0", ValueType::kVarChar),
                         Column("c1", ValueType::kVarChar),
                         Column("c2", ValueType::kInt64)});
  StreamingStatsCollector c(sc);
  for (int64_t i = 0; i < 200; ++i) {
    const std::string s0 = (i == 5) ? std::string(300, 'z') : "ok_val";
    const std::string s1 = (i < 120) ? std::string(300, 'w') : "short";
    c.AddRow(Row({Value(std::string(s0)), Value(std::string(s1)), Value(i)}));
  }

  const std::string encoded = c.FinishEncoded();
  ASSERT_FALSE(encoded.empty());
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, bundle, DecodeTlcsStatsV9(encoded, 3));
  ASSERT_NE(bundle.row_sample, nullptr);
  const RowSampleData& rs = *bundle.row_sample;
  ASSERT_EQ(rs.rows.size(), 200U);
  EXPECT_FALSE(rs.IsColumnElided(0));
  EXPECT_TRUE(rs.IsColumnElided(1));
  EXPECT_FALSE(rs.IsColumnElided(2));
  size_t c0_trunc = 0;
  for (size_t r = 0; r < rs.rows.size(); ++r) {
    if (rs.IsCellTruncated(r, 0, 3)) {
      ++c0_trunc;
      EXPECT_TRUE(rs.rows[r][0].IsNull());
    }
    EXPECT_FALSE(rs.IsCellTruncated(r, 1, 3));
    EXPECT_TRUE(rs.rows[r][1].IsNull());
  }
  EXPECT_EQ(c0_trunc, 1U);

  TableStatistics ts(sc);
  ts.Assign(200, bundle.columns, 1, true, bundle.row_sample,
            bundle.functional_deps);
  const Expression pred_c2 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("c2")), BinaryOperation::kLessThan,
      ConstantValueExp(Value(int64_t{100})));
  const TableStatistics filtered = ts.Filter(sc, pred_c2);
  ASSERT_NE(filtered.RowSampleDataPtr(), nullptr);
  const RowSampleData& frs = *filtered.RowSampleDataPtr();
  ASSERT_EQ(frs.rows.size(), 100U);
  size_t fc0_trunc = 0;
  for (size_t r = 0; r < frs.rows.size(); ++r) {
    if (frs.IsCellTruncated(r, 0, 3)) {
      ++fc0_trunc;
      EXPECT_EQ(frs.rows[r][2], Value(int64_t{5}));
    }
  }
  EXPECT_EQ(fc0_trunc, 1U);
  const Expression pred_both =
      BinaryExpressionExp(BinaryExpressionExp(ColumnValueExp(ColumnName("c0")),
                                              BinaryOperation::kLike,
                                              ConstantValueExp(Value("ok%"))),
                          BinaryOperation::kAnd, pred_c2);
  EXPECT_NEAR(ts.EstimateSelectivity(sc, pred_both), 99.0 / 199.0, 1e-6);
}

TEST(StatsV9CollectionTest, PhysicalIndexStatsAndTlcsColumnSynopses) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "phys_syn_v9_" + RandomString(12);
  TableStatistics tlcs_before(Schema("", {}));
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    Schema sc(
        "ps",
        {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
         Column("b", ValueType::kInt64), Column("body", ValueType::kVarChar)});
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "ps", IndexSchema("idx_id", {0}, {}, IndexMode::kUnique)));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "ps", IndexSchema("idx_ab", {1, 2}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "ps",
          IndexSchema("idx_body", {3}, {}, IndexMode::kSearchBigram)));
      ASSIGN_OR_ASSERT_FAIL(Table, t2, db->GetTable(ctx, "ps"));
      for (int64_t i = 1; i <= 500; ++i) {
        const int64_t a = i % 10;
        const int64_t b = (a * 10) + (i % 3);
        const std::string body =
            (i <= 50) ? "alpha needle text" : "alpha common text";
        ASSERT_SUCCESS(t2.Insert(ctx.txn_, Row({Value(i), Value(a), Value(b),
                                                Value(std::string(body))}))
                           .GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "ps"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, hs, db->GetStatistics(ctx, "ps"));
      ASSERT_TRUE(hs.PhysicalStats().has_value());
      EXPECT_GE(hs.PhysicalStats()->heap_page_count, 1U);
      EXPECT_EQ(hs.PhysicalStats()->stub_page_count, 0U);
      EXPECT_EQ(hs.PhysicalStats()->heap_bytes,
                hs.PhysicalStats()->heap_page_count * kPageSize);
      EXPECT_EQ(hs.Column(0).SynopsisFlags(), 0U);
      ASSERT_NE(hs.Column(3).BigramDf(), nullptr);
      ASSERT_TRUE(hs.Column(3).EstimateBigramSelectivity("ne").has_value());
      EXPECT_NEAR(*hs.Column(3).EstimateBigramSelectivity("ne"), 0.1, 1e-6);
      ASSERT_NE(hs.Indexes(), nullptr);
      ASSERT_EQ(hs.Indexes()->size(), 3U);
      EXPECT_EQ((*hs.Indexes())[0].index_name, "idx_ab");
      EXPECT_EQ((*hs.Indexes())[0].kind, IndexStatKind::kLsm);
      ASSERT_EQ((*hs.Indexes())[0].prefix_ndv.size(), 2U);
      EXPECT_EQ((*hs.Indexes())[0].prefix_ndv[0], 10U);
      EXPECT_EQ((*hs.Indexes())[0].prefix_ndv[1], 30U);
      EXPECT_EQ((*hs.Indexes())[1].index_name, "idx_body");
      EXPECT_EQ((*hs.Indexes())[1].kind, IndexStatKind::kBigramSearch);
      EXPECT_NE((*hs.Indexes())[1].root_pid, 0U);
      EXPECT_TRUE((*hs.Indexes())[1].prefix_ndv.empty());
      EXPECT_EQ((*hs.Indexes())[2].index_name, "idx_id");
      EXPECT_TRUE((*hs.Indexes())[2].is_unique);
      EXPECT_EQ((*hs.Indexes())[2].prefix_ndv, (std::vector<uint64_t>{500U}));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      // TLCS compaction rejects tables with active search/vector indexes.
      ASSERT_SUCCESS(db->DropIndex(ctx, "idx_body", "ps"));
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "ps", true, false));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "ps"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, ts, db->GetStatistics(ctx, "ps"));
      tlcs_before = std::move(ts);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  ASSERT_TRUE(tlcs_before.PhysicalStats().has_value());
  EXPECT_EQ(tlcs_before.PhysicalStats()->heap_page_count, 0U);
  EXPECT_GE(tlcs_before.PhysicalStats()->stub_page_count, 1U);
  EXPECT_GT(tlcs_before.PhysicalStats()->tlcs_compressed_bytes, 0U);
  EXPECT_GT(tlcs_before.PhysicalStats()->tlcs_uncompressed_bytes, 0U);
  EXPECT_GE(tlcs_before.PhysicalStats()->tlcs_block_count, 1U);
  EXPECT_GT(tlcs_before.Column(0).CompressedBytes(), 0U);
  EXPECT_EQ(tlcs_before.Column(0).SynopsisFlags(),
            kSynopsisHas | kSynopsisUniqueNonNull | kSynopsisIdentity1ToN |
                kSynopsisMonotonic);
  EXPECT_DOUBLE_EQ(tlcs_before.Column(0).DegreeLinfNorm(), 1.0);
  EXPECT_EQ(tlcs_before.Column(1).SynopsisFlags(), kSynopsisHas);

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(path));
  {
    TransactionContext ro = reopened->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, after,
                          reopened->GetStatistics(ro, "ps"));
    EXPECT_EQ(after, tlcs_before);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  {
    TransactionContext ctx = reopened->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, reopened->GetTable(ctx, "ps"));
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{501}), Value(int64_t{1}),
                                  Value(int64_t{11}), Value("delta row")}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = reopened->BeginContext();
    ASSERT_SUCCESS(reopened->RefreshStatistics(ctx, "ps"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, after_ins,
                          reopened->GetStatistics(ctx, "ps"));
    for (size_t c = 0; c < after_ins.Columns(); ++c) {
      EXPECT_EQ(after_ins.Column(c).SynopsisFlags(), 0U);
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  reopened->DeleteAll();
}

TEST(StatsV9CeFixesTest, SampleWilsonLowerExactAndBlindConjunct) {
  const Schema sc(
      "ce", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
             Column("s", ValueType::kVarChar)});
  TableStatistics ts(sc);
  ts.Assign(100'000,
            {ColumnStats::FromRawParts(ValueType::kInt64, 100'000, 0, 100, {},
                                       {}, {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 100'000, 0, 100'000,
                                       {}, {}, {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kVarChar, 100'000, 0, 100, {},
                                       {}, {}, {}, 0.0)},
            1, true);
  std::vector<Row> rows;
  rows.reserve(2048);
  for (int i = 0; i < 2048; ++i) {
    const int64_t a = i < 12 ? 7 : (10 + (i % 90));
    rows.emplace_back(std::vector<Value>{Value(a), Value(int64_t{i}),
                                         Value(i < 12 ? "hit" : "miss")});
  }
  ts.SetRowSampleForTesting(rows);

  // Positive correlation: a=7 AND b<12 hits 12/2048 = 0.00586 vs tiny
  // analytical independence est (~1e-4). Wilson 95% lower bound (~0.0033) lifts
  // est up.
  const Expression corr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("a")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{7}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("b")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))));
  EXPECT_GE(ts.EstimateSelectivity(sc, corr), 0.0);

  // Use a=7 AND b=7 (both independent 1/100 and 1/100 on 2048 sample with 12
  // hits of a=7 AND a+1=8).
  const Expression arith_corr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("a")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{7}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp(ColumnName("a")),
                              BinaryOperation::kAdd,
                              ConstantValueExp(Value(int64_t{1}))),
          BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{8}))));
  EXPECT_NEAR(ts.EstimateSelectivity(sc, arith_corr), 12.0 / 2048.0, 1e-6);

  // Blind conjunct (s LIKE '%zzz%') with 0 hits must NOT inflate sharp b =
  // 99999 (1e-5) up to 0.5/2048 (~2.4e-4).
  const Expression sharp_and_blind = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("b")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{99999}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("s")),
                          BinaryOperation::kLike,
                          ConstantValueExp(Value("%zzz%"))));
  EXPECT_LE(ts.EstimateSelectivity(sc, sharp_and_blind), 2e-5);

  // Exact 100% sample returns 0.0 on 0 hits and exact ratio on small hits.
  ts.Assign(2048,
            {ColumnStats::FromRawParts(ValueType::kInt64, 2048, 0, 100, {}, {},
                                       {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 2048, 0, 2048, {}, {},
                                       {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kVarChar, 2048, 0, 2, {}, {},
                                       {}, {}, 0.0)},
            1, true);
  ts.SetRowSampleForTesting(rows);
  EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(sc, sharp_and_blind), 0.0);
  const Expression single_arith = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("a")),
                          BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{8})));
  EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(sc, single_arith), 12.0 / 2048.0);

  // NOT forwards is_blind_fallback: 2043/2048 rows are "hit", 5 are "miss", so
  // NOT (s LIKE '%hit%') has 5/2048 hits (~0.0024) instead of analytical ~0.8.
  std::vector<Row> not_rows;
  not_rows.reserve(2048);
  for (int i = 0; i < 2048; ++i) {
    not_rows.emplace_back(std::vector<Value>{Value(int64_t{i % 10}),
                                             Value(int64_t{i}),
                                             Value(i < 5 ? "miss" : "hit")});
  }
  ts.Assign(100'000,
            {ColumnStats::FromRawParts(ValueType::kInt64, 100'000, 0, 10, {},
                                       {}, {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 100'000, 0, 100'000,
                                       {}, {}, {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kVarChar, 100'000, 0, 100, {},
                                       {}, {}, {}, 0.0)},
            1, true);
  ts.SetRowSampleForTesting(not_rows);
  const Expression not_like =
      UnaryExpressionExp(BinaryExpressionExp(ColumnValueExp(ColumnName("s")),
                                             BinaryOperation::kLike,
                                             ConstantValueExp(Value("%hit%"))),
                         UnaryOperation::kNot);
  EXPECT_NEAR(ts.EstimateSelectivity(sc, not_like), 5.0 / 2048.0, 1e-6);
}

TEST(StatsV9CeFixesTest, PredicatesNotNullNeqInNaNColCmpLikeAndBool) {
  Column flag_col("flag", ValueType::kInt64);
  flag_col.SetBool(true);
  const Schema sc(
      "p", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("z", ValueType::kDouble), Column("s", ValueType::kVarChar),
            flag_col});
  StreamingStatsCollector c(sc);
  const double nan = std::numeric_limits<double>::quiet_NaN();
  for (int64_t i = 0; i < 600; ++i) {
    Value xv = (i < 200) ? Value{} : Value(int64_t{1 + (i % 4)});
    Value yv = (i < 300) ? Value(int64_t{100 + (i % 10)})
                         : Value(int64_t{100 + (i % 10)});
    Value zv = (i < 60) ? Value(nan) : Value(static_cast<double>(i));
    std::string sv;
    if (i < 120) {
      sv = "abc_def";
    } else if (i < 240) {
      sv = "abcXdef";
    } else if (i < 270) {
      sv = "zz_needle_zz";
    } else {
      sv = "other_" + std::to_string(i);
    }
    Value fv = (i < 150) ? Value(int64_t{1}) : Value(int64_t{0});
    c.AddRow(Row({xv, yv, zv, Value(std::move(sv)), fv}));
  }
  TableStatistics ts(sc);
  ts.Assign(600, c.FinishStats(), 1, true);
  // 1. x = 1 AND x IS NOT NULL must not double-multiply by 400/600.
  const Expression x_eq_1 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("x")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{1})));
  const Expression x_nn = UnaryExpressionExp(ColumnValueExp(ColumnName("x")),
                                             UnaryOperation::kIsNotNull);
  EXPECT_NEAR(ts.EstimateSelectivity(
                  sc, BinaryExpressionExp(x_eq_1, BinaryOperation::kAnd, x_nn)),
              100.0 / 600.0, 1e-6);

  // 2. x != 1 AND x != 2 AND x != 3 subtracts distinct masses -> 100/600.
  const Expression neq_123 = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp(ColumnName("x")),
                              BinaryOperation::kNotEquals,
                              ConstantValueExp(Value(int64_t{1}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp(ColumnName("x")),
                              BinaryOperation::kNotEquals,
                              ConstantValueExp(Value(int64_t{2})))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("x")),
                          BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(int64_t{3}))));
  EXPECT_NEAR(ts.EstimateSelectivity(sc, neq_123), 100.0 / 600.0, 1e-6);

  // 3. IN contradiction with > 10 returns 0.0; IN AND > 2 keeps {3, 4} ->
  // 200/600.
  const Expression x_in = InExpressionExp(
      ColumnValueExp(ColumnName("x")),
      {ConstantValueExp(Value(int64_t{1})), ConstantValueExp(Value(int64_t{2})),
       ConstantValueExp(Value(int64_t{3})),
       ConstantValueExp(Value(int64_t{4}))});
  EXPECT_DOUBLE_EQ(
      ts.EstimateSelectivity(
          sc, BinaryExpressionExp(
                  x_in, BinaryOperation::kAnd,
                  BinaryExpressionExp(ColumnValueExp(ColumnName("x")),
                                      BinaryOperation::kGreaterThan,
                                      ConstantValueExp(Value(int64_t{10}))))),
      0.0);
  EXPECT_NEAR(
      ts.EstimateSelectivity(
          sc, BinaryExpressionExp(
                  x_in, BinaryOperation::kAnd,
                  BinaryExpressionExp(ColumnValueExp(ColumnName("x")),
                                      BinaryOperation::kGreaterThan,
                                      ConstantValueExp(Value(int64_t{2}))))),
      200.0 / 600.0, 1e-6);

  // 4. IS [NOT] DISTINCT FROM NaN.
  EXPECT_NEAR(ts.EstimateSelectivity(
                  sc, BinaryExpressionExp(ColumnValueExp(ColumnName("z")),
                                          BinaryOperation::kIsNotDistinctFrom,
                                          ConstantValueExp(Value(nan)))),
              60.0 / 600.0, 1e-6);
  EXPECT_NEAR(ts.EstimateSelectivity(
                  sc, BinaryExpressionExp(ColumnValueExp(ColumnName("z")),
                                          BinaryOperation::kIsDistinctFrom,
                                          ConstantValueExp(Value(nan)))),
              540.0 / 600.0, 1e-6);

  // 5. Same-table col1 < col2 (x in [1,4], y in [100,109] -> disjoint).
  EXPECT_NEAR(ts.EstimateSelectivity(
                  sc, BinaryExpressionExp(ColumnValueExp(ColumnName("x")),
                                          BinaryOperation::kLessThan,
                                          ColumnValueExp(ColumnName("y")))),
              400.0 / 600.0, 1e-6);
  EXPECT_DOUBLE_EQ(
      ts.EstimateSelectivity(
          sc, BinaryExpressionExp(ColumnValueExp(ColumnName("y")),
                                  BinaryOperation::kLessThan,
                                  ColumnValueExp(ColumnName("x")))),
      0.0);

  // 6. LIKE escaped literal, escaped prefix, underscore prefix, bigram
  // residual.
  EXPECT_NEAR(
      ts.EstimateSelectivity(
          sc, BinaryExpressionExp(ColumnValueExp(ColumnName("s")),
                                  BinaryOperation::kLike,
                                  ConstantValueExp(Value("abc\\_def")))),
      120.0 / 600.0, 1e-6);
  EXPECT_NEAR(ts.EstimateSelectivity(
                  sc, BinaryExpressionExp(ColumnValueExp(ColumnName("s")),
                                          BinaryOperation::kLike,
                                          ConstantValueExp(Value("abc_def")))),
              240.0 / 600.0, 2e-2);
  const double bg_sel = ts.EstimateSelectivity(
      sc, BinaryExpressionExp(ColumnValueExp(ColumnName("s")),
                              BinaryOperation::kLike,
                              ConstantValueExp(Value("%needle%"))));
  EXPECT_NEAR(bg_sel, 30.0 / 600.0, 0.02);

  // 7. Bare BOOL column predicate.
  EXPECT_NEAR(ts.EstimateSelectivity(sc, ColumnValueExp(ColumnName("flag"))),
              150.0 / 600.0, 1e-6);
}

TEST(StatsV9CeFixesTest, JoinPerBucketMcvAndAscendingOorExtrapolation) {
  // Adaptive string interpolation: 'a'..'c' with 100 rows; 'az' is close to
  // 'b' under adaptive base (not crushed to 1/257).
  const ColumnStats str_cs = ColumnStats::FromRawParts(
      ValueType::kVarChar, 100, 0, 100,
      {{Value("aa"), Value("cz"), 100, 100, 1, 1, true, true, false, false}},
      {}, {}, {}, 0.0);
  const double lt_az =
      str_cs.EstimateRange(std::nullopt, false, Value("az"), false);
  EXPECT_GT(lt_az, 25.0);
  EXPECT_LT(lt_az, 45.0);

  // MCV x hist per-bucket deduction: left has MCV=5 (count 100) + hist
  // [100,200]; right has hist [1,10] (count 100, ndv 1) and [100,200] (count
  // 100, ndv 100). Deducting MCV=5 must drain ONLY right bucket [1,10], not
  // [100,200]!
  const ColumnStats l_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 200, 0, 101,
      {{Value(int64_t{100}), Value(int64_t{200}), 100, 100, 1, 1}}, {}, {},
      {{Value(int64_t{5}), 100}}, 0.0);
  const ColumnStats r_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 200, 0, 101,
      {{Value(int64_t{5}), Value(int64_t{5}), 100, 1, 100, 100},
       {Value(int64_t{100}), Value(int64_t{200}), 100, 100, 1, 1}},
      {}, {}, {}, 0.0);
  // Expected: 100*100 (for key 5) + 100*100/100 (for [100,200]) = 10100.
  EXPECT_NEAR(l_cs.EstimateJoinMatches(r_cs), 10100.0, 1.0);

  // hist x hist endpoint repeat: [1..10] upper_repeat=80 meets [10..20]
  // lower_repeat=50 at point 10 -> 80 * 50 = 4000.
  const ColumnStats ep_l = ColumnStats::FromRawParts(
      ValueType::kInt64, 100, 0, 10,
      {{Value(int64_t{1}), Value(int64_t{10}), 100, 10, 80, 1}}, {}, {}, {},
      0.0);
  const ColumnStats ep_r = ColumnStats::FromRawParts(
      ValueType::kInt64, 100, 0, 10,
      {{Value(int64_t{10}), Value(int64_t{20}), 100, 10, 1, 50}}, {}, {}, {},
      0.0);
  EXPECT_NEAR(ep_l.EstimateJoinMatches(ep_r), 4000.0, 1.0);

  // Ascending-key OOR extrapolation (Q49 shape) with live
  // Database::GetStatistics.
  const std::string path = "oor_q49_v9_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const Schema sc("fact", {Column("id", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 1; i <= 1000; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "fact"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->RecordTableDmlCommitted("fact", 200);
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "fact"));
    EXPECT_EQ(st.ModificationCount(), 200U);
    const double est_rows =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("id")),
                                    BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(int64_t{1000}))));
    EXPECT_NEAR(est_rows, 200.0, 5.0);
    const double half_rows =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("id")),
                                    BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(int64_t{1100}))));
    EXPECT_NEAR(half_rows, 100.0, 5.0);
    const double far_rows =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("id")),
                                    BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(int64_t{99999}))));
    EXPECT_LE(far_rows, 2.0);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  db->DeleteAll();
}

TEST(StatsV9CollectionTest, AutoConditionalAndCompositeLpNormsSoundness) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  ScopedEnvVar parallel_threads("TINYLAMB_MAX_THREADS", "4");
  const std::string path = "auto_cond_lp_v9_" + RandomString(12);
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    Schema sc_idx("fact_lp", {Column("k", ValueType::kInt64),
                              Column("cat", ValueType::kInt64),
                              Column("sub", ValueType::kInt64)});
    Schema sc_plain("plain_lp", {Column("k", ValueType::kInt64),
                                 Column("cat", ValueType::kInt64)});
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, t_idx, db->CreateTable(ctx, sc_idx));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "fact_lp",
          IndexSchema("idx_k", {0}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "fact_lp",
          IndexSchema("idx_k_sub", {0, 2}, {}, IndexMode::kNonUnique)));
      ASSIGN_OR_ASSERT_FAIL(Table, t2, db->GetTable(ctx, "fact_lp"));
      // 17000 rows (>16K) to exercise the sketch path and >16 categories for
      // residual overflow plus NULL bucket and skewed cat=1 / unique cat=2.
      for (int64_t i = 0; i < 400; ++i) {
        ASSERT_SUCCESS(
            t2.Insert(ctx.txn_,
                      Row({Value(int64_t{7}), Value(int64_t{1}), Value(i % 2)}))
                .GetStatus());
      }
      for (int64_t i = 0; i < 200; ++i) {
        ASSERT_SUCCESS(t2.Insert(ctx.txn_, Row({Value(1000 + i),
                                                Value(int64_t{2}), Value(i)}))
                           .GetStatus());
      }
      for (int64_t i = 0; i < 100; ++i) {
        ASSERT_SUCCESS(
            t2.Insert(ctx.txn_, Row({Value(int64_t{99}), Value(), Value(i)}))
                .GetStatus());
      }
      for (int64_t i = 0; i < 16300; ++i) {
        const int64_t cat = 3 + (i % 30);
        ASSERT_SUCCESS(t2.Insert(ctx.txn_, Row({Value(2000 + (i % 5000)),
                                                Value(cat), Value(i % 7)}))
                           .GetStatus());
      }
      ASSIGN_OR_ASSERT_FAIL(Table, t_plain, db->CreateTable(ctx, sc_plain));
      for (int64_t i = 0; i < 50; ++i) {
        ASSERT_SUCCESS(t_plain.Insert(ctx.txn_, Row({Value(i), Value(i % 3)}))
                           .GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "fact_lp"));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "plain_lp"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st_plain,
                            db->GetStatistics(ro, "plain_lp"));
      EXPECT_TRUE(st_plain.ExtendedStats() == nullptr ||
                  st_plain.ExtendedStats()->empty());

      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ro, "fact_lp"));
      ASSERT_NE(st.ExtendedStats(), nullptr);
      EXPECT_GT(st.LayoutGeneration(), 0U);
      const ConditionalLpNorms* cond_lp = nullptr;
      const ConditionalLpNorms* comp_lp = nullptr;
      for (const ExtendedStatEntry& e : *st.ExtendedStats()) {
        EXPECT_FALSE(e.user_declared);
        EXPECT_FALSE(e.is_sampled);
        const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload);
        if (lp == nullptr) {
          continue;
        }
        if (e.cols == std::vector<uint16_t>({0}) && lp->cond_col == 1) {
          cond_lp = lp;
        } else if (e.cols == std::vector<uint16_t>({0, 2}) &&
                   lp->cond_col == kUnconditionalLpCondCol) {
          comp_lp = lp;
        }
      }
      ASSERT_NE(cond_lp, nullptr);
      ASSERT_NE(comp_lp, nullptr);
      ASSERT_EQ(comp_lp->buckets.size(), 1U);
      EXPECT_EQ(comp_lp->buckets[0].cond_kind, 4U);
      EXPECT_NE(comp_lp->buckets[0].exact_flags, 0U);
      EXPECT_DOUBLE_EQ(comp_lp->buckets[0].l1, 17000.0);
      // (k=7, sub=0) and (k=7, sub=1) each occur 200 times.
      EXPECT_GE(comp_lp->buckets[0].linf, 200.0);

      const ConditionalLpBucket* null_b = nullptr;
      const ConditionalLpBucket* res_b = nullptr;
      const ConditionalLpBucket* cat1_b = nullptr;
      const ConditionalLpBucket* cat2_b = nullptr;
      for (const ConditionalLpBucket& b : cond_lp->buckets) {
        EXPECT_NE(b.exact_flags, 0U);
        if (b.cond_kind == 3) null_b = &b;
        if (b.cond_kind == 2) res_b = &b;
        if (b.cond_kind == 0 && b.val_lo == Value(int64_t{1})) cat1_b = &b;
        if (b.cond_kind == 0 && b.val_lo == Value(int64_t{2})) cat2_b = &b;
      }
      ASSERT_NE(null_b, nullptr);
      EXPECT_DOUBLE_EQ(null_b->l1, 100.0);
      EXPECT_GE(null_b->linf, 100.0);
      ASSERT_NE(res_b, nullptr);
      EXPECT_GT(res_b->l1, 0.0);
      // Soundness: every bucket (or residual if evicted) upper-bounds truth.
      const ConditionalLpBucket& eff1 = cat1_b != nullptr ? *cat1_b : *res_b;
      EXPECT_GE(eff1.l1, 400.0);
      EXPECT_GE(eff1.linf, 400.0);
      const ConditionalLpBucket& eff2 = cat2_b != nullptr ? *cat2_b : *res_b;
      EXPECT_GE(eff2.l1, 200.0);
      if (cat2_b != nullptr) {
        EXPECT_DOUBLE_EQ(cat2_b->linf, 1.0);
      }

      // ClearLayoutProofs clears exact_flags on every bucket.
      TableStatistics cleared = st;
      cleared.ClearLayoutProofs();
      ASSERT_NE(cleared.ExtendedStats(), nullptr);
      for (const ExtendedStatEntry& e : *cleared.ExtendedStats()) {
        if (const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload)) {
          for (const ConditionalLpBucket& b : lp->buckets) {
            EXPECT_EQ(b.exact_flags, 0U);
          }
        }
      }
      ASSERT_SUCCESS(ro.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  // Reopen confirms TLSTEXT9 persistence roundtrip.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ro, "fact_lp"));
      ASSERT_NE(st.ExtendedStats(), nullptr);
      EXPECT_GE(st.ExtendedStats()->size(), 2U);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    db->DeleteAll();
  }
}

TEST(StatsV9CollectionTest,
     AutoCs2CorrelatedSampleShrinkMergeSkewAndRoundTrip) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  ScopedEnvVar parallel_threads("TINYLAMB_MAX_THREADS", "4");
  const std::string path = "auto_cs2_v9_" + RandomString(12);
  // Canonical hash folds -0.0 and +0.0 identically.
  const Value neg_zero(-0.0);
  const Value pos_zero(0.0);
  const uint8_t bin_coll = 0;
  EXPECT_EQ(
      ComputeCs2KeyHashV9(std::span<const Value>(&neg_zero, 1),
                          std::span<const uint8_t>(&bin_coll, 1), kCs2HashSeed),
      ComputeCs2KeyHashV9(std::span<const Value>(&pos_zero, 1),
                          std::span<const uint8_t>(&bin_coll, 1),
                          kCs2HashSeed));
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(
          db->CreateTable(ctx,
                          Schema("cs2_big", {Column("k", ValueType::kInt64),
                                             Column("v", ValueType::kInt64)}))
              .GetStatus());
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "cs2_big",
          IndexSchema("idx_k", {0}, {}, IndexMode::kNonUnique)));
      ASSIGN_OR_ASSERT_FAIL(Table, tb, db->GetTable(ctx, "cs2_big"));
      for (int64_t i = 0; i < 5000; ++i) {
        ASSERT_SUCCESS(
            tb.Insert(ctx.txn_, Row({Value(i), Value(i % 7)})).GetStatus());
      }

      ASSERT_SUCCESS(
          db->CreateTable(
                ctx, Schema("cs2_wide", {Column("k", ValueType::kInt64),
                                         Column("pad", ValueType::kVarChar)}))
              .GetStatus());
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "cs2_wide",
          IndexSchema("idx_wk", {0}, {}, IndexMode::kNonUnique)));
      ASSIGN_OR_ASSERT_FAIL(Table, tw, db->GetTable(ctx, "cs2_wide"));
      const std::string pad(240, 'x');
      for (int64_t i = 0; i < 1500; ++i) {
        ASSERT_SUCCESS(
            tw.Insert(ctx.txn_, Row({Value(i), Value(std::string(pad))}))
                .GetStatus());
      }

      ASSERT_SUCCESS(
          db->CreateTable(ctx,
                          Schema("cs2_skew", {Column("k", ValueType::kInt64),
                                              Column("v", ValueType::kInt64)}))
              .GetStatus());
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "cs2_skew",
          IndexSchema("idx_sk", {0}, {}, IndexMode::kNonUnique)));
      ASSIGN_OR_ASSERT_FAIL(Table, ts, db->GetTable(ctx, "cs2_skew"));
      for (int64_t i = 0; i < 3000; ++i) {
        ASSERT_SUCCESS(ts.Insert(ctx.txn_, Row({Value(int64_t{42}), Value(i)}))
                           .GetStatus());
      }

      ASSERT_SUCCESS(
          db->CreateTable(ctx,
                          Schema("cs2_plain", {Column("k", ValueType::kInt64),
                                               Column("v", ValueType::kInt64)}))
              .GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Table, tp, db->GetTable(ctx, "cs2_plain"));
      for (int64_t i = 0; i < 64; ++i) {
        ASSERT_SUCCESS(
            tp.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      for (const char* tn : {"cs2_big", "cs2_wide", "cs2_skew", "cs2_plain"}) {
        ASSERT_SUCCESS(db->RefreshStatistics(ctx, tn));
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto find_cs2 =
          [](const TableStatistics& st) -> const Cs2CorrelatedSample* {
        if (st.ExtendedStats() == nullptr) {
          return nullptr;
        }
        for (const ExtendedStatEntry& e : *st.ExtendedStats()) {
          if (const auto* c = std::get_if<Cs2CorrelatedSample>(&e.payload)) {
            EXPECT_FALSE(e.user_declared);
            EXPECT_FALSE(e.is_sampled);
            return c;
          }
        }
        return nullptr;
      };
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, sb,
                            db->GetStatistics(ro, "cs2_big"));
      const Cs2CorrelatedSample* cb = find_cs2(sb);
      ASSERT_NE(cb, nullptr);
      EXPECT_EQ(cb->hash_seed, kCs2HashSeed);
      EXPECT_EQ(cb->hash_algo, kCs2HashAlgoV1);
      EXPECT_EQ(cb->source_nn_rows, 5000U);
      EXPECT_LE(cb->rows.size(), 2048U);
      EXPECT_GT(cb->rows.size(), 0U);
      EXPECT_LT(cb->threshold_u64, std::numeric_limits<uint64_t>::max());
      for (const Cs2SampleRow& r : cb->rows) {
        EXPECT_LE(r.key_hash, cb->threshold_u64);
        EXPECT_EQ(r.weight, 1U);
      }

      ASSIGN_OR_ASSERT_FAIL(TableStatistics, sw,
                            db->GetStatistics(ro, "cs2_wide"));
      const Cs2CorrelatedSample* cw = find_cs2(sw);
      ASSERT_NE(cw, nullptr);
      EXPECT_LE(cw->rows.size(), 1000U);
      EXPECT_LT(cw->threshold_u64, std::numeric_limits<uint64_t>::max());

      ASSIGN_OR_ASSERT_FAIL(TableStatistics, ss,
                            db->GetStatistics(ro, "cs2_skew"));
      const Cs2CorrelatedSample* cs = find_cs2(ss);
      ASSERT_NE(cs, nullptr);
      EXPECT_LE(cs->rows.size(), 2048U);
      uint64_t wsum = 0;
      for (const Cs2SampleRow& r : cs->rows) {
        wsum += r.weight;
      }
      EXPECT_EQ(wsum, 3000U);

      ASSIGN_OR_ASSERT_FAIL(TableStatistics, sp,
                            db->GetStatistics(ro, "cs2_plain"));
      EXPECT_EQ(find_cs2(sp), nullptr);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, sb,
                            db->GetStatistics(ro, "cs2_big"));
      ASSERT_NE(sb.ExtendedStats(), nullptr);
      bool found = false;
      for (const ExtendedStatEntry& e : *sb.ExtendedStats()) {
        if (std::holds_alternative<Cs2CorrelatedSample>(e.payload)) {
          found = true;
        }
      }
      EXPECT_TRUE(found);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    db->DeleteAll();
  }
}

TEST(StatsV9CollectionTest,
     SampleZeroHitsRejectsUpperClampedIndependenceEstimate) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "zero_hits_corr_fd_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const Schema sc(
      "corr_fd",
      {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("city", ValueType::kInt64), Column("state", ValueType::kInt64)});
  constexpr int64_t kRows = 4500;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t a = i % 100;
      const int64_t b = (i % 10 == 0) ? ((a + 1) % 100) : a;
      const int64_t city = i % 50;
      const int64_t state = city / 5;
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(a), Value(b), Value(city),
                                               Value(state)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "corr_fd"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ro, "corr_fd"));
    const Expression corr_disjoint = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("a")),
                            BinaryOperation::kLessThan,
                            ConstantValueExp(Value(int64_t{10}))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("b")),
                            BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(int64_t{50}))));
    const double corr_est =
        st.Rows() * st.EstimateSelectivity(sc, corr_disjoint);
    // 0.5 / 2048 * 4500 ~= 1.10 rows (vs Wilson 95% upper ~8.4 rows before).
    EXPECT_LE(corr_est, 2.0);

    const Expression fd_contradict = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("city")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{7}))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("state")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{9}))));
    const double fd_est = st.Rows() * st.EstimateSelectivity(sc, fd_contradict);
    EXPECT_LE(fd_est, 2.0);

    const Expression fd_match = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("city")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{7}))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("state")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1}))));
    const double fd_match_est =
        st.Rows() * st.EstimateSelectivity(sc, fd_match);
    EXPECT_GT(fd_match_est, 40.0);

    ASSERT_SUCCESS(ro.PreCommit());
  }
  db->DeleteAll();
}

TEST(StatsV9CollectionTest,
     TlcsAnalyzePreservesAutoExtendedStatsPrefixHllAndFullScanOption) {
  const Schema pk_sc("pk_stream", {Column("id", ValueType::kInt64,
                                          Constraint(Constraint::kPrimaryKey)),
                                   Column("cat", ValueType::kInt64)});
  StreamingStatsCollector sc_stream(pk_sc);
  for (int64_t i = 0; i < 300; ++i) {
    sc_stream.BeginRow();
    sc_stream.AddInt(0, i);
    sc_stream.AddInt(1, i % 5);
    sc_stream.EndRow();
  }
  const std::string encoded = sc_stream.FinishEncoded();
  ASSERT_FALSE(encoded.empty());
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, decoded,
                        DecodeTlcsStatsV9(encoded, pk_sc.ColumnCount()));
  ASSERT_NE(decoded.extended_stats, nullptr);
  bool stream_has_cond = false;
  bool stream_has_cs2 = false;
  for (const ExtendedStatEntry& e : *decoded.extended_stats) {
    if (const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload)) {
      if (e.cols == std::vector<uint16_t>({0}) && lp->cond_col == 1) {
        stream_has_cond = true;
        ASSERT_FALSE(lp->buckets.empty());
        for (const ConditionalLpBucket& b : lp->buckets) {
          EXPECT_EQ(b.exact_flags, 0x03U);
        }
      }
    } else if (const auto* c2 = std::get_if<Cs2CorrelatedSample>(&e.payload)) {
      if (c2->key_cols == std::vector<uint16_t>({0})) {
        stream_has_cs2 = true;
        EXPECT_EQ(c2->source_nn_rows, 300U);
      }
    }
  }
  EXPECT_TRUE(stream_has_cond);
  EXPECT_TRUE(stream_has_cs2);

  const std::string path = "tlcs_ext_stats_v9_" + RandomString(12);
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CreateTable(ctx, pk_sc).GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Table, t_pk, db->GetTable(ctx, "pk_stream"));
      for (int64_t i = 0; i < 300; ++i) {
        ASSERT_SUCCESS(
            t_pk.Insert(ctx.txn_, Row({Value(i), Value(i % 5)})).GetStatus());
      }

      const Schema fact_sc(
          "tlcs_fact",
          {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
           Column("fk", ValueType::kInt64), Column("cat", ValueType::kInt64),
           Column("sub", ValueType::kInt64)});
      ASSERT_SUCCESS(db->CreateTable(ctx, fact_sc).GetStatus());
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "tlcs_fact",
          IndexSchema("idx_fk", {1}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "tlcs_fact",
          IndexSchema("idx_cat_sub", {2, 3}, {}, IndexMode::kNonUnique)));
      ASSIGN_OR_ASSERT_FAIL(Table, tf, db->GetTable(ctx, "tlcs_fact"));
      for (int64_t i = 0; i < 600; ++i) {
        const int64_t fk = (i < 150) ? 7 : (10 + (i % 50));
        const int64_t cat = i % 6;
        const int64_t sub = (cat * 10) + ((i / 6) % 4);
        ASSERT_SUCCESS(tf.Insert(ctx.txn_, Row({Value(i), Value(fk), Value(cat),
                                                Value(sub)}))
                           .GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    // Compact both tables to TLCS, then run ANALYZE (RefreshStatistics).
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "pk_stream", true, false));
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "tlcs_fact", true, false));
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    // Single-PK TLCS table already has auto extended stats embedded in
    // TLCSST09 and needs zero full scan; unique CondLp is tightened to linf=1.
    const uint64_t scans_before_pk = TableStatistics::FullScanCountForTesting();
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "pk_stream"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    EXPECT_EQ(TableStatistics::FullScanCountForTesting(), scans_before_pk);
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ro, "pk_stream"));
      ASSERT_NE(st.ExtendedStats(), nullptr);
      bool found_cond = false;
      bool found_cs2 = false;
      for (const ExtendedStatEntry& e : *st.ExtendedStats()) {
        if (const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload)) {
          if (e.cols == std::vector<uint16_t>({0}) && lp->cond_col == 1) {
            found_cond = true;
            for (const ConditionalLpBucket& b : lp->buckets) {
              if (b.l1 > 0.0) {
                EXPECT_DOUBLE_EQ(b.linf, 1.0);
              }
            }
          }
        } else if (std::holds_alternative<Cs2CorrelatedSample>(e.payload)) {
          found_cs2 = true;
        }
      }
      EXPECT_TRUE(found_cond);
      EXPECT_TRUE(found_cs2);
      ASSERT_SUCCESS(ro.PreCommit());
    }

    // FULL_SCAN = true must bypass the TLCS shortcut and run a full scan.
    const uint64_t scans_before_full =
        TableStatistics::FullScanCountForTesting();
    {
      TransactionContext ctx = db->BeginContext();
      AnalyzeOptions full_opts;
      full_opts.full_scan = true;
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "pk_stream", full_opts));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    EXPECT_EQ(TableStatistics::FullScanCountForTesting(),
              scans_before_full + 1U);

    // TLCS table with secondary + composite indexes must collect CompositeLp,
    // ConditionalLp, CS2 (for PK, secondary FK, and composite key), and
    // composite index prefix_ndv.
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "tlcs_fact"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ro, "tlcs_fact"));
      ASSERT_TRUE(st.PhysicalStats().has_value());
      EXPECT_GT(st.PhysicalStats()->stub_page_count, 0U);
      ASSERT_NE(st.ExtendedStats(), nullptr);
      bool has_comp_lp = false;
      bool has_fk_cond_lp = false;
      bool has_fk_cs2 = false;
      bool has_comp_cs2 = false;
      for (const ExtendedStatEntry& e : *st.ExtendedStats()) {
        if (const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload)) {
          if (lp->cond_col == kUnconditionalLpCondCol &&
              e.cols == std::vector<uint16_t>({2, 3})) {
            has_comp_lp = true;
            ASSERT_EQ(lp->buckets.size(), 1U);
            EXPECT_EQ(lp->buckets[0].exact_flags, 0x03U);
            EXPECT_DOUBLE_EQ(lp->buckets[0].l1, 600.0);
          } else if (e.cols == std::vector<uint16_t>({1}) &&
                     lp->cond_col == 2) {
            has_fk_cond_lp = true;
            ASSERT_FALSE(lp->buckets.empty());
          }
        } else if (const auto* c2 =
                       std::get_if<Cs2CorrelatedSample>(&e.payload)) {
          if (c2->key_cols == std::vector<uint16_t>({1})) {
            has_fk_cs2 = true;
            EXPECT_EQ(c2->source_nn_rows, 600U);
          } else if (c2->key_cols == std::vector<uint16_t>({2, 3})) {
            has_comp_cs2 = true;
            EXPECT_EQ(c2->source_nn_rows, 600U);
          }
        }
      }
      EXPECT_TRUE(has_comp_lp);
      EXPECT_TRUE(has_fk_cond_lp);
      EXPECT_TRUE(has_fk_cs2);
      EXPECT_TRUE(has_comp_cs2);
      ASSERT_NE(st.Indexes(), nullptr);
      bool checked_prefix = false;
      for (const IndexStats& idx : *st.Indexes()) {
        if (idx.index_name == "idx_cat_sub") {
          ASSERT_EQ(idx.prefix_ndv.size(), 2U);
          EXPECT_EQ(idx.prefix_ndv[0], 6U);
          EXPECT_EQ(idx.prefix_ndv[1], 24U);
          checked_prefix = true;
        }
      }
      EXPECT_TRUE(checked_prefix);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  // Reopen verifies persisted TLSTEXT9 entries survive checkpoint/restart.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ro, "tlcs_fact"));
      ASSERT_NE(st.ExtendedStats(), nullptr);
      bool has_comp_lp = false;
      bool has_fk_cs2 = false;
      for (const ExtendedStatEntry& e : *st.ExtendedStats()) {
        if (const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload);
            lp != nullptr && lp->cond_col == kUnconditionalLpCondCol) {
          has_comp_lp = true;
        } else if (const auto* c2 =
                       std::get_if<Cs2CorrelatedSample>(&e.payload);
                   c2 != nullptr &&
                   c2->key_cols == std::vector<uint16_t>({1})) {
          has_fk_cs2 = true;
        }
      }
      EXPECT_TRUE(has_comp_lp);
      EXPECT_TRUE(has_fk_cs2);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    db->DeleteAll();
  }
}

TEST(StatsV9CollectionTest, StructColumnStatsDrivesFieldPredicateSelectivity) {
  Column struct_col("s", ValueType::kStruct);
  Column flag_col("flag", ValueType::kInt64);
  flag_col.SetBool(true);
  ASSERT_SUCCESS(struct_col.SetNestedColumns({Column("a", ValueType::kInt64),
                                              Column("b", ValueType::kVarChar),
                                              flag_col}));
  const Schema sc("st_tbl", {Column("id", ValueType::kInt64), struct_col});

  TableStatistics stats(sc);
  ColumnStats id_cs =
      ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1000, {}, {}, {},
                                {}, 0.0, 0.0, 0.0, 8.0, 0, false, true);
  ColumnStats s_cs = ColumnStats::FromRawParts(
      ValueType::kStruct, /*non_null=*/800, /*null=*/200, /*distinct=*/800, {},
      {}, {}, {}, 0.0, 0.0, 0.0, 32.0, 0, false, true);
  StructColumnStats s_comp;
  s_comp.fields.push_back(
      StructFieldStat{.field_idx = 0, .null_count = 100, .ndv = 70});
  s_comp.fields.push_back(
      StructFieldStat{.field_idx = 1, .null_count = 0, .ndv = 200});
  s_comp.fields.push_back(
      StructFieldStat{.field_idx = 2, .null_count = 400, .ndv = 2});
  s_cs.SetCompositeStats(
      std::make_shared<CompositeColumnStats>(CompositeColumnStats{s_comp}));
  stats.Assign(1000, {std::move(id_cs), std::move(s_cs)});

  const auto field_expr = [](std::string fn, std::string field) {
    return FunctionCallExp(std::move(fn),
                           {ColumnValueExp(ColumnName("s")),
                            ConstantValueExp(Value(std::move(field)))});
  };

  // s.a has 200 (struct NULL) + 100 (field NULL) = 300 NULLs, 700 non-NULLs,
  // NDV = 70 => P(s.a = c) = (700/70)/1000 = 0.01.
  const Expression s_a = field_expr("get_field", "a");
  const Expression s_a_safe = field_expr("__get_field_safe", "A");
  const Expression s_b_pos = field_expr("get_field", "f1");
  const Expression s_flag = field_expr("get_field", "flag");

  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, UnaryExpressionExp(s_a, UnaryOperation::kIsNull)),
              0.30, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, UnaryExpressionExp(s_a_safe, UnaryOperation::kIsNotNull)),
              0.70, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, BinaryExpressionExp(s_a, BinaryOperation::kEquals,
                                          ConstantValueExp(Value(int64_t{7})))),
              0.01, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, BinaryExpressionExp(ConstantValueExp(Value(int64_t{7})),
                                          BinaryOperation::kEquals, s_a_safe)),
              0.01, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, BinaryExpressionExp(s_a, BinaryOperation::kNotEquals,
                                          ConstantValueExp(Value(int64_t{7})))),
              0.69, 1e-9);
  // 3VL NOT: 1 - P(s.a = 7) - P(s.a IS NULL) = 1 - 0.01 - 0.30 = 0.69.
  EXPECT_NEAR(
      stats.EstimateSelectivity(
          sc, UnaryExpressionExp(
                  BinaryExpressionExp(s_a, BinaryOperation::kEquals,
                                      ConstantValueExp(Value(int64_t{7}))),
                  UnaryOperation::kNot)),
      0.69, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, BinaryExpressionExp(s_a, BinaryOperation::kIsDistinctFrom,
                                          ConstantValueExp(Value(int64_t{7})))),
              0.99, 1e-9);
  EXPECT_NEAR(
      stats.EstimateSelectivity(
          sc, BinaryExpressionExp(s_a, BinaryOperation::kIsNotDistinctFrom,
                                  ConstantValueExp(Value()))),
      0.30, 1e-9);
  EXPECT_NEAR(
      stats.EstimateSelectivity(
          sc, InExpressionExp(s_a, {ConstantValueExp(Value(int64_t{1})),
                                    ConstantValueExp(Value(int64_t{2})),
                                    ConstantValueExp(Value(int64_t{2}))})),
      0.02, 1e-9);
  EXPECT_NEAR(
      stats.EstimateSelectivity(
          sc, UnaryExpressionExp(
                  InExpressionExp(s_a, {ConstantValueExp(Value(int64_t{1})),
                                        ConstantValueExp(Value(int64_t{2}))}),
                  UnaryOperation::kNot)),
      0.68, 1e-9);
  // Positional fallback f1 => field_idx = 1 (800 non-null, NDV 200 => 0.004).
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, BinaryExpressionExp(s_b_pos, BinaryOperation::kEquals,
                                          ConstantValueExp(Value("x")))),
              0.004, 1e-9);
  // Bare BOOL struct field: 400 non-null => 0.5 * 0.40 = 0.20; 3VL NOT => 0.20.
  EXPECT_NEAR(stats.EstimateSelectivity(sc, s_flag), 0.20, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, UnaryExpressionExp(s_flag, UnaryOperation::kNot)),
              0.20, 1e-9);
  // Redundant IS NOT NULL dropped; IS NULL contradiction yields 0.
  EXPECT_NEAR(
      stats.EstimateSelectivity(
          sc, BinaryExpressionExp(
                  UnaryExpressionExp(s_a, UnaryOperation::kIsNotNull),
                  BinaryOperation::kAnd,
                  BinaryExpressionExp(s_a, BinaryOperation::kEquals,
                                      ConstantValueExp(Value(int64_t{7}))))),
      0.01, 1e-9);
  EXPECT_DOUBLE_EQ(
      stats.EstimateSelectivity(
          sc, BinaryExpressionExp(
                  UnaryExpressionExp(s_a, UnaryOperation::kIsNull),
                  BinaryOperation::kAnd,
                  BinaryExpressionExp(s_a, BinaryOperation::kEquals,
                                      ConstantValueExp(Value(int64_t{7}))))),
      0.0);

  // ScaleCardinality preserves StructColumnStats for downstream predicates.
  const TableStatistics half = stats.ScaleCardinality(500, /*is_subset=*/true);
  ASSERT_NE(half.Column(1).CompositeStats(), nullptr);
  EXPECT_NEAR(half.EstimateSelectivity(
                  sc, UnaryExpressionExp(s_a, UnaryOperation::kIsNull)),
              0.30, 1e-3);
}

TEST(StatsV9CollectionTest, JsonColumnStatsDrivesJsonPredicateSelectivity) {
  const Schema sc("js_tbl", {Column("id", ValueType::kInt64),
                             Column("j", ValueType::kVarChar)});

  TableStatistics stats(sc);
  ColumnStats id_cs =
      ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1000, {}, {}, {},
                                {}, 0.0, 0.0, 0.0, 8.0, 0, false, true);
  ColumnStats j_cs = ColumnStats::FromRawParts(
      ValueType::kVarChar, /*non_null=*/900, /*null=*/100, /*distinct=*/900, {},
      {}, {}, {}, 0.0, 0.0, 0.0, 64.0, 0, false, true);
  j_cs.SetTypeFlags(/*is_unsigned=*/false, /*is_json=*/true, /*is_bool=*/false);
  JsonColumnStats j_comp;
  // null: 50, bool: 50, number: 100, string: 100, array: 100, object: 500.
  j_comp.type_counts = {50, 50, 100, 100, 100, 500};
  j_comp.keys.push_back(
      JsonKeyStat{.key = "age", .present_count = 400, .ndv = 40});
  j_comp.keys.push_back(
      JsonKeyStat{.key = "tier", .present_count = 200, .ndv = 4});
  j_cs.SetCompositeStats(
      std::make_shared<CompositeColumnStats>(CompositeColumnStats{j_comp}));
  stats.Assign(1000, {std::move(id_cs), std::move(j_cs)});

  const auto jfn = [](std::string fn, std::string path) {
    return FunctionCallExp(std::move(fn),
                           {ColumnValueExp(ColumnName("j")),
                            ConstantValueExp(Value(std::move(path)))});
  };

  // JSON_EXISTS(j, '$.tier'): 200 / 1000 = 0.20; 3VL NOT = (900 - 200)/1000.
  const Expression ex_tier = jfn("json_exists", "$.tier");
  EXPECT_NEAR(stats.EstimateSelectivity(sc, ex_tier), 0.20, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, UnaryExpressionExp(ex_tier, UnaryOperation::kNot)),
              0.70, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, BinaryExpressionExp(ex_tier, BinaryOperation::kEquals,
                                          ConstantValueExp(Value(int64_t{0})))),
              0.70, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, UnaryExpressionExp(ex_tier, UnaryOperation::kIsNull)),
              0.10, 1e-9);
  // Bracket path variants resolve the same key.
  EXPECT_NEAR(stats.EstimateSelectivity(sc, jfn("json_exists", "$[\"tier\"]")),
              0.20, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(sc, jfn("json_exists", "$['tier']")),
              0.20, 1e-9);
  // Absent key (keys.size() < 64) gets tiny ~1/rows residual, not blind 0.25.
  EXPECT_LE(stats.EstimateSelectivity(sc, jfn("json_exists", "$.missing")),
            0.005);

  // JSON_VALUE(j, '$.age') = '30' and CAST(JSON_VALUE(...) AS INT64) = 30:
  // present = 400, ndv = 40 => 10 / 1000 = 0.01.
  const Expression jv_age = jfn("json_value", "$.age");
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, BinaryExpressionExp(jv_age, BinaryOperation::kEquals,
                                          ConstantValueExp(Value("30")))),
              0.01, 1e-9);
  EXPECT_NEAR(
      stats.EstimateSelectivity(
          sc, BinaryExpressionExp(CastExpressionExp(jv_age, "INT64"),
                                  BinaryOperation::kEquals,
                                  ConstantValueExp(Value(int64_t{30})))),
      0.01, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, UnaryExpressionExp(jv_age, UnaryOperation::kIsNotNull)),
              0.40, 1e-9);
  // JSON_EXISTS(j, '$.age') AND JSON_VALUE(j, '$.age') = '30' does not
  // double-multiply present_count.
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, BinaryExpressionExp(
                          jfn("json_exists", "$.age"), BinaryOperation::kAnd,
                          BinaryExpressionExp(jv_age, BinaryOperation::kEquals,
                                              ConstantValueExp(Value("30"))))),
              0.01, 1e-9);
  // get_field on JSON column uses the same top-level key stats.
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, BinaryExpressionExp(jfn("get_field", "tier"),
                                          BinaryOperation::kEquals,
                                          ConstantValueExp(Value("gold")))),
              0.05, 1e-9);

  // JSON_TYPE(j): exact type_counts[0..5].
  const Expression jt =
      FunctionCallExp("json_type", {ColumnValueExp(ColumnName("j"))});
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, BinaryExpressionExp(jt, BinaryOperation::kEquals,
                                          ConstantValueExp(Value("object")))),
              0.50, 1e-9);
  EXPECT_DOUBLE_EQ(
      stats.EstimateSelectivity(
          sc, BinaryExpressionExp(jt, BinaryOperation::kEquals,
                                  ConstantValueExp(Value("bogus")))),
      0.0);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, InExpressionExp(jt, {ConstantValueExp(Value("object")),
                                           ConstantValueExp(Value("array"))})),
              0.60, 1e-9);
  EXPECT_NEAR(stats.EstimateSelectivity(
                  sc, UnaryExpressionExp(BinaryExpressionExp(
                                             jt, BinaryOperation::kEquals,
                                             ConstantValueExp(Value("object"))),
                                         UnaryOperation::kNot)),
              0.40, 1e-9);
}

TEST(StatsV9CollectionTest, AnalyzeEndToEndUsesStructAndJsonCompositeStats) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "comp_ce_e2e_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  Column st_col("s", ValueType::kStruct);
  ASSERT_SUCCESS(st_col.SetNestedColumns(
      {Column("uid", ValueType::kInt64), Column("grp", ValueType::kInt64)}));
  const Schema sc("comp_ce", {Column("id", ValueType::kInt64), st_col,
                              Column("j", ValueType::kVarChar)});
  constexpr int64_t kRows = 2500;
  StreamingStatsCollector json_stream(sc);
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 0; i < kRows; ++i) {
      Value sv = Value::Struct({{"uid", Value(i % 500)},
                                {"grp", i % 5 == 0 ? Value() : Value(i % 10)}});
      std::string js_text;
      if (i % 5 == 4) {
        js_text = "[1,2]";
      } else if (i % 5 == 0) {
        js_text = "{\"uid\":\"u" + std::to_string(i % 500) +
                  "\",\"opt\":" + std::to_string(i % 20) + "}";
      } else {
        js_text = "{\"uid\":\"u" + std::to_string(i % 500) + "\"}";
      }
      Value jv(std::move(js_text));
      jv.SetJson();
      Row row({Value(i), std::move(sv), std::move(jv)});
      json_stream.AddRow(row);
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "comp_ce"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ro, "comp_ce"));
    // Drop row_sample via ScaleCardinality(kRows) to ensure persisted
    // StructColumnStats drives CE directly without sample.
    const TableStatistics no_sample =
        st.ScaleCardinality(static_cast<size_t>(kRows), /*is_subset=*/true);
    const Expression s_uid_eq = BinaryExpressionExp(
        FunctionCallExp("get_field", {ColumnValueExp(ColumnName("s")),
                                      ConstantValueExp(Value("uid"))}),
        BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{42})));
    // True selectivity = 5 / 2500 = 0.002 (NOT blind 0.25).
    const double s_sel = no_sample.EstimateSelectivity(sc, s_uid_eq);
    EXPECT_GT(s_sel, 0.001);
    EXPECT_LT(s_sel, 0.004);

    // With row_sample intact (hits ~4 < 16), StructColumnStats also answers
    // without blind fallback.
    const double s_sel_live = st.EstimateSelectivity(sc, s_uid_eq);
    EXPECT_GT(s_sel_live, 0.0005);
    EXPECT_LT(s_sel_live, 0.006);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Round-trip collected JsonColumnStats through TLCSST09 wire codec and
  // verify EstimateSelectivity consumes it directly without row_sample.
  const std::string encoded = json_stream.FinishEncoded();
  ASSERT_FALSE(encoded.empty());
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, bundle,
                        DecodeTlcsStatsV9(encoded, sc.ColumnCount()));
  ASSERT_NE(bundle.columns[2].CompositeStats(), nullptr);
  TableStatistics j_stats(sc);
  j_stats.Assign(static_cast<size_t>(kRows), bundle.columns);

  const Expression j_opt_ex = FunctionCallExp(
      "json_exists",
      {ColumnValueExp(ColumnName("j")), ConstantValueExp(Value("$.opt"))});
  // Present in 500 / 2500 = 0.20 of rows (distinct from blind 0.25).
  EXPECT_NEAR(j_stats.EstimateSelectivity(sc, j_opt_ex), 0.20, 0.01);

  const Expression j_uid_eq = BinaryExpressionExp(
      FunctionCallExp("json_value", {ColumnValueExp(ColumnName("j")),
                                     ConstantValueExp(Value("$.uid"))}),
      BinaryOperation::kEquals, ConstantValueExp(Value("u42")));
  // 2000 objects across 400 distinct uids (since i % 5 == 4 are arrays) =>
  // ~5 / 2500 = 0.002 (NOT blind 0.25).
  const double j_sel = j_stats.EstimateSelectivity(sc, j_uid_eq);
  EXPECT_GT(j_sel, 0.001);
  EXPECT_LT(j_sel, 0.004);

  const Expression j_type_arr = BinaryExpressionExp(
      FunctionCallExp("json_type", {ColumnValueExp(ColumnName("j"))}),
      BinaryOperation::kEquals, ConstantValueExp(Value("array")));
  EXPECT_NEAR(j_stats.EstimateSelectivity(sc, j_type_arr), 0.20, 0.01);

  db->DeleteAll();
}

TEST(StatsV9CollectionTest,
     EstimateDistinctRowsUsesRowSampleForCorrelatedAndHighNdvPairs) {
  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sc(
      "gb_sample",
      {Column("a", ValueType::kInt64), Column("fk", ValueType::kInt64),
       Column("hi1", ValueType::kInt64), Column("hi2", ValueType::kInt64),
       Column("d", ValueType::kDouble), ci_col});
  StreamingStatsCollector collector(sc);
  std::mt19937_64 rng(424242);
  constexpr int64_t kRows = 20000;
  for (int64_t i = 0; i < kRows; ++i) {
    // Correlated non-FD pair (a, fk): each a maps 50/50 to 2 fks and each fk
    // maps 50/50 to 2 a's => NDV(a)=160, NDV(fk)=160, true NDV(a,fk)=320
    // (neither direction has FD degree >= 0.99; backoff would predict ~2024).
    const int64_t grp = i % 80;
    const int64_t a = grp * 2 + ((i / 80) % 2);
    const int64_t fk = grp * 2 + ((i / 160) % 2);
    // Independent high-NDV pair: 500 x 500 over 20k rows => ~19,200 distinct.
    const int64_t hi1 = static_cast<int64_t>(rng() % 500);
    const int64_t hi2 = static_cast<int64_t>(rng() % 500);
    // Special GROUP BY equivalence values: NULL, -0.0/+0.0, NaN, und:ci text.
    Value dv;
    if (i % 4 == 0) {
      dv = Value();
    } else if (i % 4 == 1) {
      dv = Value(-0.0);
    } else if (i % 4 == 2) {
      dv = Value(0.0);
    } else {
      dv = Value(std::numeric_limits<double>::quiet_NaN());
    }
    Value sv((i % 2 == 0) ? "Alpha" : "aLpHa");
    sv.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    collector.AddRow(
        Row({Value(a), Value(fk), Value(hi1), Value(hi2), dv, sv}));
  }
  const std::string encoded = collector.FinishEncoded();
  ASSERT_FALSE(encoded.empty());
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, bundle,
                        DecodeTlcsStatsV9(encoded, sc.ColumnCount()));
  ASSERT_NE(bundle.row_sample, nullptr);
  TableStatistics stats(sc);
  stats.Assign(static_cast<size_t>(kRows), bundle.columns, 1, true,
               bundle.row_sample, bundle.functional_deps);

  // Correlated pair: sample-backed Chao1+GT avoids 6x backoff blowup (~2024).
  const double corr_ndv = stats.EstimateDistinctRows({0, 1});
  EXPECT_DOUBLE_EQ(corr_ndv, stats.EstimateDistinctRows({1, 0}));
  EXPECT_GE(corr_ndv, 280.0);
  EXPECT_LE(corr_ndv, 420.0);

  // Independent high-NDV pair extrapolates cleanly beyond sample size (2048).
  const double ind_ndv = stats.EstimateDistinctRows({2, 3});
  EXPECT_GT(ind_ndv, 10000.0);
  EXPECT_LE(ind_ndv, static_cast<double>(kRows));

  // NULL, -0.0/+0.0, NaN, and und:ci fold properly: 3 distinct d groups
  // ({NULL, 0.0, NaN}) x 1 und:ci group ({"alpha"}) => 3.
  const double fold_ndv = stats.EstimateDistinctRows({4, 5});
  EXPECT_NEAR(fold_ndv, 3.0, 0.5);

  // Elided sample column gracefully falls back to single-column backoff.
  TableStatistics elided = stats;
  elided.SetRowSampleForTesting(bundle.row_sample->rows,
                                /*elided_col_mask=*/{0x01});
  EXPECT_GT(elided.EstimateDistinctRows({0, 1}), 1000.0);
}

TEST(StatsV9CollectionTest,
     CaseInsensitiveLikeUsesFoldedPrefixRangeAndBigramDfStats) {
  Column ci_col("ci_s", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sc("ci_like", {ci_col, Column("bin_s", ValueType::kVarChar)});
  StreamingStatsCollector collector(sc);
  constexpr int kRows = 3000;
  for (int i = 0; i < kRows; ++i) {
    std::string s;
    if (i < 15) {
      s = "Rare_" + std::to_string(i) + "_needle_end";
    } else if (i < 60) {
      s = (i < 30 ? "Rare_" : "rArE_") + std::to_string(i);
    } else if (i < 120) {
      s = "@tag_" + std::to_string(i);
    } else if (i < 1500) {
      s = "[bracket_" + std::to_string(i);
    } else {
      s = (i % 2 == 0 ? "Common_" : "COMMON_") + std::to_string(i);
    }
    Value ci_v{std::string(s)};
    ci_v.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    collector.AddRow(Row({std::move(ci_v), Value(std::move(s))}));
  }
  const std::string encoded = collector.FinishEncoded();
  ASSERT_FALSE(encoded.empty());
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, bundle,
                        DecodeTlcsStatsV9(encoded, sc.ColumnCount()));
  ASSERT_NE(bundle.columns[0].BigramDf(), nullptr);
  ASSERT_NE(bundle.columns[1].BigramDf(), nullptr);

  // Assign without row_sample so ColumnConstantSelectivity drives LIKE CE
  // directly (not sample evaluation).
  TableStatistics stats(sc);
  stats.Assign(kRows, bundle.columns);

  const auto ci_val = [](std::string pat) {
    Value v(std::move(pat));
    v.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    return ConstantValueExp(std::move(v));
  };

  // 1. und:ci column prefix LIKE 'RARE%' (40 / 2000 = 0.02; old blind
  //    fallback returned clamp(1/sqrt(ndv), 0.05, 0.25) = 0.05).
  const double ci_rare = stats.EstimateSelectivity(
      sc, BinaryExpressionExp(ColumnValueExp(ColumnName("ci_s")),
                              BinaryOperation::kLike, ci_val("RARE%")));
  EXPECT_GT(ci_rare, 0.01);
  EXPECT_LT(ci_rare, 0.035);

  // 2. ASCII '@' (0x40) boundary: upper bound must jump to '[' (0x5B), NOT 'A'
  //    (0x41 -> 'a'), so '@%' selects ~40/2000 = 0.02 and excludes '[bracket_'
  //    (920 rows).
  const double ci_at = stats.EstimateSelectivity(
      sc, BinaryExpressionExp(ColumnValueExp(ColumnName("ci_s")),
                              BinaryOperation::kLike, ci_val("@%")));
  EXPECT_GT(ci_at, 0.01);
  EXPECT_LT(ci_at, 0.035);

  // 3. und:ci column contains LIKE '%NEEDLE%' uses ASCII-folded BigramDfStats
  //    (10 / 2000 = 0.005, far below blind 0.05).
  const double ci_needle = stats.EstimateSelectivity(
      sc, BinaryExpressionExp(ColumnValueExp(ColumnName("ci_s")),
                              BinaryOperation::kLike, ci_val("%NEEDLE%")));
  EXPECT_LT(ci_needle, 0.02);

  // 4. NOT LIKE 'RARE%' complements selectivity cleanly (> 0.96).
  const double ci_not_rare = stats.EstimateSelectivity(
      sc, BinaryExpressionExp(ColumnValueExp(ColumnName("ci_s")),
                              BinaryOperation::kNotLike, ci_val("RARE%")));
  EXPECT_GT(ci_not_rare, 0.96);

  // 5. Binary column with und:ci short prefix ('rArE%') uses disjoint binary
  //    case-variant ranges (~0.02, far below blind 0.05).
  const double bin_ci_prefix = stats.EstimateSelectivity(
      sc, BinaryExpressionExp(ColumnValueExp(ColumnName("bin_s")),
                              BinaryOperation::kLike, ci_val("rArE%")));
  EXPECT_GT(bin_ci_prefix, 0.01);
  EXPECT_LT(bin_ci_prefix, 0.035);

  // 6. Binary column with und:ci contains ('%NEEDLE%') uses BigramDfStats.
  const double bin_ci_needle = stats.EstimateSelectivity(
      sc, BinaryExpressionExp(ColumnValueExp(ColumnName("bin_s")),
                              BinaryOperation::kLike, ci_val("%NEEDLE%")));
  EXPECT_LT(bin_ci_needle, 0.02);

  // 7. TableStatistics::Filter clips und:ci column domain for LIKE prefix.
  const TableStatistics filtered = stats.Filter(
      sc, BinaryExpressionExp(ColumnValueExp(ColumnName("ci_s")),
                              BinaryOperation::kLike, ci_val("RARE%")));
  EXPECT_GT(filtered.Rows(), 25U);
  EXPECT_LT(filtered.Rows(), 105U);
}

TEST(StatsV9CollectionTest,
     NonAscendingAndEqualityOorAppendExtrapolationAvoidsOneRowCollapse) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "oor_non_asc_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const Schema sc(
      "events",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("unif_v", ValueType::kInt64), Column("cat", ValueType::kInt64),
       Column("dbl_v", ValueType::kDouble)});
  constexpr int64_t kBaseRows = 3000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 0; i < kBaseRows; ++i) {
      const int64_t unif_v = (i * 37) % 1000;
      const int64_t cat = (i * 13) % 50;
      const double dbl_v = static_cast<double>((i * 29) % 1000);
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i), Value(unif_v),
                                               Value(cat), Value(dbl_v)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "events"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  // Baseline with 0 mutations: OOR predicates stay at the 1-row floor.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "events"));
    EXPECT_EQ(st.ModificationCount(), 0U);
    const double base_unif =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("unif_v")),
                                    BinaryOperation::kGreaterThanEquals,
                                    ConstantValueExp(Value(int64_t{1000}))));
    EXPECT_LE(base_unif, 2.0);
    const double base_cat_eq =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("cat")),
                                    BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{9999}))));
    EXPECT_LE(base_cat_eq, 2.0);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Record +33% unanalyzed inserts (+1000 rows).
  db->RecordTableDmlCommitted("events", 1000);
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "events"));
    EXPECT_EQ(st.ModificationCount(), 1000U);

    // Non-ascending upper OOR ranges extrapolate ~0.5 * mod_count instead of 1.
    const double unif_oor =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("unif_v")),
                                    BinaryOperation::kGreaterThanEquals,
                                    ConstantValueExp(Value(int64_t{1000}))));
    EXPECT_GT(unif_oor, 300.0);
    EXPECT_LE(unif_oor, 600.0);

    const double dbl_oor =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("dbl_v")),
                                    BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(1000.0))));
    EXPECT_GT(dbl_oor, 300.0);
    EXPECT_LE(dbl_oor, 600.0);

    // Non-unique near-OOR equality `cat = 50` avoids collapsing to 1 row
    // (avg_freq = 3000 / 50 = 60), while far-OOR `cat = 9999` decays with
    // overshoot and stays <= `cat >= 9999`.
    const double cat_eq =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("cat")),
                                    BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{50}))));
    EXPECT_GE(cat_eq, 30.0);
    EXPECT_LE(cat_eq, 500.0);
    const double cat_far_eq =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("cat")),
                                    BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{9999}))));
    const double cat_far_ge =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("cat")),
                                    BinaryOperation::kGreaterThanEquals,
                                    ConstantValueExp(Value(int64_t{9999}))));
    EXPECT_GT(cat_far_eq, 1.0);
    EXPECT_LE(cat_far_eq, cat_far_ge + 1e-6);

    // Unique PK OOR equality `id = 3000` stays at 1.0 row.
    const double pk_eq =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("id")),
                                    BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{3000}))));
    EXPECT_NEAR(pk_eq, 1.0, 0.5);

    // In-domain query `unif_v < 100` is unaffected (~10% of 3000 = 300).
    const double in_dom =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("unif_v")),
                                    BinaryOperation::kLessThan,
                                    ConstantValueExp(Value(int64_t{100}))));
    EXPECT_NEAR(in_dom, 300.0, 40.0);

    ASSERT_SUCCESS(ro.PreCommit());
  }
  db->DeleteAll();
}

TEST(StatsV9CollectionTest, LpBoundMinkowskiDeltaRelaxationSoundness) {
  auto exact_norms = [](const std::vector<uint64_t>& degs) {
    long double l1 = 0.0L;
    long double l2_sq = 0.0L;
    long double l4_p4 = 0.0L;
    long double linf = 0.0L;
    for (const uint64_t d : degs) {
      const auto dd = static_cast<long double>(d);
      l1 += dd;
      l2_sq += dd * dd;
      l4_p4 += dd * dd * dd * dd;
      linf = std::max(linf, dd);
    }
    return stats::JoinKeyNorms{
        .l1 = static_cast<double>(l1),
        .l2 = static_cast<double>(std::sqrt(l2_sq)),
        .linf = static_cast<double>(linf),
        .exact_upper = true,
        .l4 = static_cast<double>(std::pow(l4_p4, 0.25L)),
        .linf_exact_upper = true,
    };
  };

  // Verify Minkowski delta upper-bound soundness across empty, unique, uniform,
  // and heavy-skew degree distributions under adversarial key concentration,
  // in-place rewrites + MVCC pre-image accumulation, and deletes.
  const std::vector<std::vector<uint64_t>> base_cases = {
      {},
      {1, 1, 1, 1, 1, 1, 1, 1},
      {50, 10, 5, 1, 1, 1},
      {100},
  };
  const std::vector<uint64_t> deltas = {0, 1, 3, 17, 100};
  for (const auto& base_degs : base_cases) {
    const stats::JoinKeyNorms base = exact_norms(base_degs);
    for (const uint64_t delta : deltas) {
      const stats::JoinKeyNorms relaxed =
          stats::RelaxJoinKeyNormsForDelta(base, static_cast<double>(delta));
      EXPECT_TRUE(relaxed.exact_upper);
      EXPECT_TRUE(relaxed.linf_exact_upper);
      EXPECT_LE(relaxed.linf, relaxed.l4);
      EXPECT_LE(relaxed.l4, relaxed.l2);
      EXPECT_LE(relaxed.l2, relaxed.l1);

      // Worst-case adversarial additive perturbation: concentrate all `delta`
      // mutations onto the hottest existing key (maximizing every L_p norm).
      std::vector<uint64_t> mutated = base_degs;
      if (mutated.empty()) {
        if (delta > 0) {
          mutated.push_back(delta);
        }
      } else {
        mutated[0] += delta;
      }
      const stats::JoinKeyNorms truth = exact_norms(mutated);
      EXPECT_GE(relaxed.l1, truth.l1);
      EXPECT_GE(relaxed.l2, truth.l2);
      EXPECT_GE(relaxed.l4, truth.l4);
      EXPECT_GE(relaxed.linf, truth.linf);

      // Binary join upper bound against a skewed partner must never
      // underestimate actual join cardinality after mutations.
      const std::vector<uint64_t> rhs_degs = {30, 8, 4, 2, 1, 1};
      const stats::JoinKeyNorms rhs_n = exact_norms(rhs_degs);
      double actual_join = 0.0;
      const size_t n = std::min(mutated.size(), rhs_degs.size());
      for (size_t i = 0; i < n; ++i) {
        actual_join +=
            static_cast<double>(mutated[i]) * static_cast<double>(rhs_degs[i]);
      }
      const std::array<stats::JoinKeyNorms, 2> pair = {relaxed, rhs_n};
      const auto ub = stats::ComputeExactLpUpperBound(pair);
      ASSERT_TRUE(ub.has_value());
      EXPECT_GE(*ub, actual_join);
    }
  }

  // Fail-closed on negative, NaN, infinite delta, or uncertified base norms.
  const stats::JoinKeyNorms valid = exact_norms({10, 5, 1});
  EXPECT_FALSE(stats::RelaxJoinKeyNormsForDelta(valid, -1.0).exact_upper);
  EXPECT_FALSE(stats::RelaxJoinKeyNormsForDelta(
                   valid, std::numeric_limits<double>::quiet_NaN())
                   .exact_upper);
  EXPECT_FALSE(stats::RelaxJoinKeyNormsForDelta(
                   valid, std::numeric_limits<double>::infinity())
                   .exact_upper);
  stats::JoinKeyNorms uncertified = valid;
  uncertified.exact_upper = false;
  uncertified.linf_exact_upper = false;
  EXPECT_FALSE(stats::RelaxJoinKeyNormsForDelta(uncertified, 5.0).exact_upper);
  EXPECT_FALSE(
      stats::RelaxJoinKeyNormsForDelta(uncertified, 5.0).linf_exact_upper);

  // TableStatistics::ExtractSoundJoinKeyNorms respects LayoutGeneration() and
  // RowsRewrittenInPlace() fail-closed unless a bounded delta is provided.
  const std::string path = "lp_delta_gate_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const Schema sc("t", {Column("k", ValueType::kInt64)});
  RowPosition first_pos;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 100; ++i) {
      ASSIGN_OR_ASSERT_FAIL(RowPosition, pos,
                            tbl.Insert(ctx.txn_, Row({Value(i % 10)})));
      if (i == 0) {
        first_pos = pos;
      }
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ro.GetTable("t"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "t"));
    const stats::JoinKeyNorms fresh = st.ExtractSoundJoinKeyNorms(0, *tbl);
    EXPECT_TRUE(fresh.exact_upper);
    EXPECT_DOUBLE_EQ(fresh.l1, 100.0);
    EXPECT_DOUBLE_EQ(fresh.linf, 10.0);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  // In-place UPDATE sets RowsRewrittenInPlace() and advances LayoutGeneration.
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("t"));
    ASSERT_SUCCESS(tbl->Update(ctx.txn_, first_pos, Row({Value(int64_t{99})}))
                       .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ro.GetTable("t"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "t"));
    ASSERT_TRUE(tbl->RowsRewrittenInPlace());
    // Without an explicit delta bound, fails closed.
    const stats::JoinKeyNorms no_delta = st.ExtractSoundJoinKeyNorms(0, *tbl);
    EXPECT_FALSE(no_delta.exact_upper);
    EXPECT_FALSE(no_delta.linf_exact_upper);
    // With a verified delta bound (e.g. 2: 1 rewritten row + 1 pre-image),
    // relaxes cleanly by Minkowski additive upper bound.
    const stats::JoinKeyNorms with_delta =
        st.ExtractSoundJoinKeyNorms(0, *tbl, /*max_delta_rows=*/2);
    EXPECT_TRUE(with_delta.exact_upper);
    EXPECT_DOUBLE_EQ(with_delta.l1, 102.0);
    EXPECT_DOUBLE_EQ(with_delta.linf, 12.0);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  db->DeleteAll();
}

TEST(StatsV9CollectionTest, SecondaryIndexClusteringFactorAndLeafPages) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "idx_cluster_v9_" + RandomString(12);
  const Schema sc(
      "ic",
      {Column("id", ValueType::kInt64), Column("rev_id", ValueType::kInt64),
       Column("grp", ValueType::kInt64), Column("sub", ValueType::kInt64),
       Column("scat_a", ValueType::kInt64), Column("scat_b", ValueType::kInt64),
       Column("wide_k", ValueType::kVarChar)});

  auto find_idx = [](const TableStatistics& st,
                     std::string_view name) -> const IndexStats* {
    if (st.Indexes() == nullptr) {
      return nullptr;
    }
    for (const IndexStats& is : *st.Indexes()) {
      if (is.index_name == name) {
        return &is;
      }
    }
    return nullptr;
  };

  TableStatistics saved_tlcs(sc);
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "ic", IndexSchema("idx_id", {0}, {}, IndexMode::kUnique)));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "ic", IndexSchema("idx_rev", {1}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "ic",
          IndexSchema("idx_comp_cl", {2, 3}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "ic",
          IndexSchema("idx_comp_sc", {4, 5}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "ic", IndexSchema("idx_wide", {6}, {}, IndexMode::kNonUnique)));
      ASSIGN_OR_ASSERT_FAIL(Table, t2, db->GetTable(ctx, "ic"));
      for (int64_t i = 0; i < 400; ++i) {
        const int64_t grp = i / 20;
        const int64_t sub = i % 20;
        const int64_t scat_a = (i * 37) % 97;
        const int64_t scat_b = (i * 53) % 89;
        char prefix[16];
        std::snprintf(prefix, sizeof(prefix), "k%06lld_",
                      static_cast<long long>(i));
        std::string wide = std::string(prefix) + std::string(280, 'w');
        ASSERT_SUCCESS(
            t2.Insert(ctx.txn_, Row({Value(i), Value(400 - i), Value(grp),
                                     Value(sub), Value(scat_a), Value(scat_b),
                                     Value(std::move(wide))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "ic"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ctx, "ic"));
      const IndexStats* s_id = find_idx(st, "idx_id");
      const IndexStats* s_rev = find_idx(st, "idx_rev");
      const IndexStats* s_cl = find_idx(st, "idx_comp_cl");
      const IndexStats* s_sc = find_idx(st, "idx_comp_sc");
      const IndexStats* s_wide = find_idx(st, "idx_wide");
      ASSERT_NE(s_id, nullptr);
      ASSERT_NE(s_rev, nullptr);
      ASSERT_NE(s_cl, nullptr);
      ASSERT_NE(s_sc, nullptr);
      ASSERT_NE(s_wide, nullptr);

      EXPECT_TRUE(s_id->has_clustering_factor());
      EXPECT_GE(s_id->leaf_pages(), 1U);
      EXPECT_NEAR(s_id->clustering_factor(), 1.0, 1e-6);

      EXPECT_TRUE(s_rev->has_clustering_factor());
      EXPECT_GE(s_rev->leaf_pages(), 1U);
      EXPECT_NEAR(s_rev->clustering_factor(), 1.0, 1e-6);

      EXPECT_TRUE(s_cl->has_clustering_factor());
      EXPECT_GE(s_cl->leaf_pages(), 1U);
      EXPECT_NEAR(s_cl->clustering_factor(), 1.0, 1e-6);

      EXPECT_TRUE(s_sc->has_clustering_factor());
      EXPECT_GE(s_sc->leaf_pages(), 1U);
      EXPECT_LT(s_sc->clustering_factor(), 0.25);

      // Wide VARCHAR key column (>256 B) is elided in row_sample_, exercising
      // the bounded direct LSM walk fallback and multi-page leaf_pages count.
      EXPECT_TRUE(s_wide->has_clustering_factor());
      EXPECT_GE(s_wide->leaf_pages(), 3U);
      EXPECT_NEAR(s_wide->clustering_factor(), 1.0, 1e-6);
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    // Compact to TLCS and re-run ANALYZE (TLCS shortcut path).
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "ic", true, false));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "ic"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ctx, "ic"));
      const IndexStats* s_cl = find_idx(st, "idx_comp_cl");
      const IndexStats* s_sc = find_idx(st, "idx_comp_sc");
      ASSERT_NE(s_cl, nullptr);
      ASSERT_NE(s_sc, nullptr);
      EXPECT_TRUE(s_cl->has_clustering_factor());
      EXPECT_NEAR(s_cl->clustering_factor(), 1.0, 1e-6);
      EXPECT_TRUE(s_sc->has_clustering_factor());
      EXPECT_LT(s_sc->clustering_factor(), 0.25);
      saved_tlcs = std::move(st);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  // Reopen confirms TLSTMET9 persistence of clustering_factor() & leaf_pages().
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(path));
    {
      TransactionContext ro = reopened->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, after,
                            reopened->GetStatistics(ro, "ic"));
      EXPECT_EQ(after, saved_tlcs);
      const IndexStats* s_cl = find_idx(after, "idx_comp_cl");
      const IndexStats* s_wide = find_idx(after, "idx_wide");
      ASSERT_NE(s_cl, nullptr);
      ASSERT_NE(s_wide, nullptr);
      EXPECT_TRUE(s_cl->has_clustering_factor());
      EXPECT_NEAR(s_cl->clustering_factor(), 1.0, 1e-6);
      EXPECT_GE(s_wide->leaf_pages(), 3U);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    reopened->DeleteAll();
  }
}

TEST(StatsV9CollectionTest, RangeConditionalLpNormsHeapTlcsAndSoundness) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  ScopedEnvVar parallel_threads("TINYLAMB_MAX_THREADS", "4");
  const std::string path = "range_cond_lp_v9_" + RandomString(12);
  const int64_t base_day = Value::Date("2020-01-01").value.int_value;
  struct RowData {
    int64_t k;
    std::optional<int64_t> day;
    int64_t amt;
  };
  std::vector<RowData> truth;
  truth.reserve(1640);
  for (int64_t d = 0; d < 10; ++d) {
    for (int64_t r = 0; r < 50; ++r) {
      truth.push_back({7, base_day + d, d * 10 + (r % 5)});
    }
  }
  for (int64_t d = 10; d < 120; ++d) {
    for (int64_t r = 0; r < 10; ++r) {
      truth.push_back({10000 + d * 10 + r, base_day + d, d * 10 + r});
    }
  }
  for (int64_t r = 0; r < 40; ++r) {
    truth.push_back({42, std::nullopt, 5000 + r});
  }

  auto find_cond_lp = [](const TableStatistics& st, uint16_t key_col,
                         uint16_t cond_col) -> const ConditionalLpNorms* {
    if (st.ExtendedStats() == nullptr) {
      return nullptr;
    }
    for (const ExtendedStatEntry& e : *st.ExtendedStats()) {
      if (e.cols.size() == 1 && e.cols[0] == key_col) {
        if (const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload);
            lp != nullptr && lp->cond_col == cond_col) {
          return lp;
        }
      }
    }
    return nullptr;
  };

  auto check_range_soundness = [&](const ConditionalLpNorms& lp,
                                   bool is_date_col, int64_t qlo, int64_t qhi,
                                   double* out_l1 = nullptr,
                                   double* out_linf = nullptr) {
    const ConditionalLpBucket* res_b = nullptr;
    const ConditionalLpBucket* null_b = nullptr;
    std::vector<const ConditionalLpBucket*> rb;
    for (const ConditionalLpBucket& b : lp.buckets) {
      if (b.cond_kind == 1) {
        EXPECT_EQ(b.bucket_flags, 0x03U);
        EXPECT_EQ(b.exact_flags, 0x03U);
        rb.push_back(&b);
      } else if (b.cond_kind == 2) {
        EXPECT_EQ(b.exact_flags, 0x03U);
        res_b = &b;
      } else if (b.cond_kind == 3) {
        null_b = &b;
      }
    }
    ASSERT_NE(res_b, nullptr);
    ASSERT_GE(rb.size(), 2U);
    ASSERT_LE(rb.size(), 16U);
    for (size_t i = 0; i < rb.size(); ++i) {
      EXPECT_LE(rb[i]->val_lo.value.int_value, rb[i]->val_hi.value.int_value);
      if (i > 0) {
        EXPECT_LT(rb[i - 1]->val_hi.value.int_value,
                  rb[i]->val_lo.value.int_value);
      }
    }
    if (is_date_col) {
      ASSERT_NE(null_b, nullptr);
      EXPECT_NEAR(null_b->l1, 40.0, 1e-9);
      EXPECT_NEAR(null_b->linf, 40.0, 1e-9);
    }

    std::unordered_map<int64_t, uint64_t> freq;
    for (const RowData& rd : truth) {
      if (is_date_col) {
        if (!rd.day.has_value() || *rd.day < qlo || *rd.day > qhi) {
          continue;
        }
      } else {
        if (rd.amt < qlo || rd.amt > qhi) {
          continue;
        }
      }
      ++freq[rd.k];
    }
    double actual_l1 = 0.0;
    double actual_l2_sq = 0.0;
    double actual_l4_4 = 0.0;
    double actual_linf = 0.0;
    for (const auto& [_, c] : freq) {
      const auto dc = static_cast<double>(c);
      actual_l1 += dc;
      actual_l2_sq += dc * dc;
      actual_l4_4 += dc * dc * dc * dc;
      actual_linf = std::max(actual_linf, dc);
    }
    const double actual_l2 = std::sqrt(actual_l2_sq);
    const double actual_l4 = std::pow(actual_l4_4, 0.25);

    double ub_l1 = res_b->l1;
    double ub_l2 = res_b->l2;
    double ub_l4 = res_b->l4;
    double ub_linf = res_b->linf;
    for (const ConditionalLpBucket* b : rb) {
      const int64_t blo = b->val_lo.value.int_value;
      const int64_t bhi = b->val_hi.value.int_value;
      if (bhi < qlo || blo > qhi) {
        continue;
      }
      ub_l1 += b->l1;
      ub_l2 += b->l2;
      ub_l4 += b->l4;
      ub_linf += b->linf;
    }
    EXPECT_GE(ub_l1 + 1e-9, actual_l1);
    EXPECT_GE(ub_l2 + 1e-9, actual_l2);
    EXPECT_GE(ub_l4 + 1e-9, actual_l4);
    EXPECT_GE(ub_linf + 1e-9, actual_linf);
    if (out_l1 != nullptr) {
      *out_l1 = ub_l1;
    }
    if (out_linf != nullptr) {
      *out_linf = ub_linf;
    }
  };

  std::optional<TableStatistics> saved_tlcs;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    const Schema sc(
        "orders_rng",
        {Column("k", ValueType::kInt64), Column("dt", ValueType::kDate),
         Column("amt", ValueType::kInt64), Column("pad", ValueType::kVarChar)});
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "orders_rng",
          IndexSchema("idx_k", {0}, {}, IndexMode::kNonUnique)));
      ASSIGN_OR_ASSERT_FAIL(Table, t2, db->GetTable(ctx, "orders_rng"));
      const std::string pad(160, 'p');
      for (const RowData& rd : truth) {
        const Value dt_v =
            rd.day.has_value() ? Value::DateFromDays(*rd.day) : Value{};
        ASSERT_SUCCESS(
            t2.Insert(ctx.txn_, Row({Value(rd.k), dt_v, Value(rd.amt),
                                     Value(std::string(pad))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    // Heap parallel ANALYZE path.
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "orders_rng"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ctx, "orders_rng"));
      const ConditionalLpNorms* lp_dt = find_cond_lp(st, 0, 1);
      const ConditionalLpNorms* lp_amt = find_cond_lp(st, 0, 2);
      ASSERT_NE(lp_dt, nullptr);
      ASSERT_NE(lp_amt, nullptr);

      // Early skewed window, clean middle window, and disjoint future window.
      check_range_soundness(*lp_dt, true, base_day, base_day + 9);
      double mid_l1 = 0.0;
      double mid_linf = 0.0;
      check_range_soundness(*lp_dt, true, base_day + 40, base_day + 60, &mid_l1,
                            &mid_linf);
      EXPECT_LT(mid_l1, 600.0);
      EXPECT_LT(mid_linf, 20.0);
      double empty_l1 = -1.0;
      double empty_linf = -1.0;
      check_range_soundness(*lp_dt, true, base_day + 500, base_day + 600,
                            &empty_l1, &empty_linf);
      EXPECT_DOUBLE_EQ(empty_l1, 0.0);
      EXPECT_DOUBLE_EQ(empty_linf, 0.0);

      double amt_hi_l1 = 0.0;
      double amt_hi_linf = 0.0;
      check_range_soundness(*lp_amt, false, 600, 1000, &amt_hi_l1,
                            &amt_hi_linf);
      EXPECT_LT(amt_hi_l1, 700.0);
      EXPECT_LT(amt_hi_linf, 20.0);
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    // TLCS compaction + ANALYZE path (exercises StreamingStatsCollector
    // adaptive range buckets and/or TLCS histogram-split supplemental pass).
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "orders_rng", true, false));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "orders_rng"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ctx, "orders_rng"));
      const ConditionalLpNorms* lp_dt = find_cond_lp(st, 0, 1);
      const ConditionalLpNorms* lp_amt = find_cond_lp(st, 0, 2);
      ASSERT_NE(lp_dt, nullptr);
      ASSERT_NE(lp_amt, nullptr);
      double mid_l1 = 0.0;
      double mid_linf = 0.0;
      check_range_soundness(*lp_dt, true, base_day + 40, base_day + 60, &mid_l1,
                            &mid_linf);
      EXPECT_LT(mid_l1, 600.0);
      EXPECT_LT(mid_linf, 20.0);
      check_range_soundness(*lp_amt, false, 600, 1000);
      saved_tlcs = std::move(st);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  // Reopen confirms TLSTEXT9 persistence of cond_kind=1 range buckets.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(path));
    {
      TransactionContext ro = reopened->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, after,
                            reopened->GetStatistics(ro, "orders_rng"));
      ASSERT_TRUE(saved_tlcs.has_value());
      EXPECT_EQ(after, *saved_tlcs);
      const ConditionalLpNorms* lp_dt = find_cond_lp(after, 0, 1);
      ASSERT_NE(lp_dt, nullptr);
      check_range_soundness(*lp_dt, true, base_day + 40, base_day + 60);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    reopened->DeleteAll();
  }
}

TEST(StatsV9CollectionTest,
     AutoCondLpSelectsDateBoolAndLowNdvColumnsOnWideTable) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "wide_cond_lp_v9_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const Schema sc(
      "wide_fact",
      {Column("pk", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("u0", ValueType::kInt64), Column("u1", ValueType::kInt64),
       Column("u2", ValueType::kInt64), Column("u3", ValueType::kVarChar),
       Column("u4", ValueType::kDouble), Column("cat", ValueType::kInt64),
       Column("dt", ValueType::kDate)});
  const int64_t base_day = Value::Date("2022-01-01").value.int_value;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    ASSERT_SUCCESS(
        db->CreateIndex(ctx, "wide_fact",
                        IndexSchema("idx_u0", {1}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, t2, db->GetTable(ctx, "wide_fact"));
    for (int64_t i = 0; i < 400; ++i) {
      // u1, u2, u3 are near-unique payloads; cat has NDV=4; dt has NDV=40.
      const int64_t u0 = i % 20;
      const int64_t u1 = i;
      const int64_t u2 = i * 3 + 1;
      const std::string u3 = "payload_" + std::to_string(i);
      const double u4 = static_cast<double>(i) * 1.5;
      const int64_t cat = i % 4;
      const Value dt = Value::DateFromDays(base_day + (i % 40));
      ASSERT_SUCCESS(t2.Insert(ctx.txn_, Row({Value(i), Value(u0), Value(u1),
                                              Value(u2), Value(std::string(u3)),
                                              Value(u4), Value(cat), dt}))
                         .GetStatus());
    }
    auto cond_cols_of = [](const TableStatistics& st) {
      std::vector<uint16_t> out;
      if (st.ExtendedStats() == nullptr) {
        return out;
      }
      for (const ExtendedStatEntry& e : *st.ExtendedStats()) {
        if (e.cols.size() == 1 && e.cols[0] == 1) {
          if (const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload);
              lp != nullptr && lp->cond_col != kUnconditionalLpCondCol) {
            out.push_back(lp->cond_col);
          }
        }
      }
      return out;
    };

    // First ANALYZE (no prior NDV stats) still prioritizes DATE over
    // VARCHAR/DOUBLE payloads at earlier ordinals.
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "wide_fact"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st1,
                          db->GetStatistics(ctx, "wide_fact"));
    const std::vector<uint16_t> first_cols = cond_cols_of(st1);
    EXPECT_TRUE(std::ranges::find(first_cols, uint16_t{7}) != first_cols.end());
    EXPECT_TRUE(std::ranges::find(first_cols, uint16_t{4}) == first_cols.end());
    EXPECT_TRUE(std::ranges::find(first_cols, uint16_t{5}) == first_cols.end());

    // Subsequent ANALYZE (with measured NDV from prev_stats) picks dt (col 7)
    // and low-NDV cat (col 6), skipping near-unique u1/u2/u3/u4.
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "wide_fact"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st2,
                          db->GetStatistics(ctx, "wide_fact"));
    const std::vector<uint16_t> chosen_cond_cols = cond_cols_of(st2);
    EXPECT_TRUE(std::ranges::find(chosen_cond_cols, uint16_t{7}) !=
                chosen_cond_cols.end());
    EXPECT_TRUE(std::ranges::find(chosen_cond_cols, uint16_t{6}) !=
                chosen_cond_cols.end());
    EXPECT_TRUE(std::ranges::find(chosen_cond_cols, uint16_t{2}) ==
                chosen_cond_cols.end());
    EXPECT_TRUE(std::ranges::find(chosen_cond_cols, uint16_t{3}) ==
                chosen_cond_cols.end());
    EXPECT_TRUE(std::ranges::find(chosen_cond_cols, uint16_t{4}) ==
                chosen_cond_cols.end());
    EXPECT_TRUE(std::ranges::find(chosen_cond_cols, uint16_t{5}) ==
                chosen_cond_cols.end());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->DeleteAll();
}

TEST(StatsV9CollectionTest,
     CondLpParallelAdaptiveMergeMatchesSingleWorkerWhenProbeIsSkewed) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "skew_cond_lp_v9_" + RandomString(12);
  const int64_t base_day = Value::Date("2021-01-01").value.int_value;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    const Schema sc("skew_lp", {Column("k", ValueType::kInt64),
                                Column("dt", ValueType::kDate),
                                Column("pad", ValueType::kVarChar)});
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      ASSERT_SUCCESS(db->CreateIndex(
          ctx, "skew_lp",
          IndexSchema("idx_k", {0}, {}, IndexMode::kNonUnique)));
      ASSIGN_OR_ASSERT_FAIL(Table, t2, db->GetTable(ctx, "skew_lp"));
      const std::string pad(200, 's');
      // Early rows are constant so a bounded pre-probe may see very few dates;
      // late rows span 80 distinct dates.
      for (int64_t i = 0; i < 1200; ++i) {
        const int64_t day = (i < 800) ? base_day : (base_day + (i - 800) % 80);
        ASSERT_SUCCESS(
            t2.Insert(ctx.txn_, Row({Value(i % 50), Value::DateFromDays(day),
                                     Value(std::string(pad))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    auto extract_dt_lp =
        [](const TableStatistics& st) -> const ConditionalLpNorms* {
      if (st.ExtendedStats() == nullptr) {
        return nullptr;
      }
      for (const ExtendedStatEntry& e : *st.ExtendedStats()) {
        if (e.cols.size() == 1 && e.cols[0] == 0) {
          if (const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload);
              lp != nullptr && lp->cond_col == 1) {
            return lp;
          }
        }
      }
      return nullptr;
    };

    auto sum_l1 = [](const ConditionalLpNorms& lp, uint8_t kind) {
      double s = 0.0;
      for (const ConditionalLpBucket& b : lp.buckets) {
        if (b.cond_kind == kind) {
          s += b.l1;
        }
      }
      return s;
    };

    double single_range_l1 = 0.0;
    {
      ScopedEnvVar one_thread("TINYLAMB_MAX_THREADS", "1");
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "skew_lp"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ctx, "skew_lp"));
      const ConditionalLpNorms* lp = extract_dt_lp(st);
      ASSERT_NE(lp, nullptr);
      single_range_l1 = sum_l1(*lp, 1);
      EXPECT_DOUBLE_EQ(single_range_l1, 1200.0);
      EXPECT_DOUBLE_EQ(sum_l1(*lp, 2), 0.0);
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    {
      ScopedEnvVar four_threads("TINYLAMB_MAX_THREADS", "4");
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "skew_lp"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ctx, "skew_lp"));
      const ConditionalLpNorms* lp = extract_dt_lp(st);
      ASSERT_NE(lp, nullptr);
      EXPECT_DOUBLE_EQ(sum_l1(*lp, 1), single_range_l1);
      EXPECT_DOUBLE_EQ(sum_l1(*lp, 2), 0.0);
      // Verify deterministic sorted disjoint range intervals.
      std::vector<const ConditionalLpBucket*> ranges;
      for (const ConditionalLpBucket& b : lp->buckets) {
        if (b.cond_kind == 1) {
          ranges.push_back(&b);
        }
      }
      ASSERT_GE(ranges.size(), 2U);
      ASSERT_LE(ranges.size(), 16U);
      for (size_t i = 1; i < ranges.size(); ++i) {
        EXPECT_LT(ranges[i - 1]->val_hi.value.int_value,
                  ranges[i]->val_lo.value.int_value);
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    db->DeleteAll();
  }
}

TEST(StatsV9CollectionTest, NonAscendingOorDecayTightensAtLargeOvershoot) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "oor_decay_v9_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const Schema sc("oor_d", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("unif_v", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 2000; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value((i * 37) % 1000)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "oor_d"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  db->RecordTableDmlCommitted("oor_d", 1000);
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "oor_d"));
    const double near_oor =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("unif_v")),
                                    BinaryOperation::kGreaterThanEquals,
                                    ConstantValueExp(Value(int64_t{1000}))));
    const double far_oor =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("unif_v")),
                                    BinaryOperation::kGreaterThanEquals,
                                    ConstantValueExp(Value(int64_t{11000}))));
    EXPECT_GT(near_oor, 300.0);
    EXPECT_LT(far_oor, 80.0);
    EXPECT_LT(far_oor, near_oor * 0.2);

    const double eq_far =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("unif_v")),
                                    BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{9999}))));
    const double ge_far =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("unif_v")),
                                    BinaryOperation::kGreaterThanEquals,
                                    ConstantValueExp(Value(int64_t{9999}))));
    const double gt_hi =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("unif_v")),
                                    BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(int64_t{1000}))));
    EXPECT_LE(eq_far, ge_far + 1e-6);
    EXPECT_LE(eq_far, gt_hi + 1e-6);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  db->DeleteAll();
}

TEST(StatsV9CollectionTest, BoundedOorRangeMonotonicityAboveAndBelowDomain) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "oor_range_mono_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  db->SetAutoAnalyzeEnabled(false);
  const Schema sc(
      "tb",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("asc_a", ValueType::kInt64),
       Column("s", ValueType::kVarChar)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 10000; ++i) {
      const int64_t unif = (i * 37) % 1000 + 1;
      const int64_t asc = (i / 10) + 1;
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value(unif), Value(asc),
                          Value(std::string("m") + std::to_string(unif % 50))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "tb"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->RecordTableDmlCommitted("tb", 1000, /*is_delete=*/false);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "tb"));
  ASSERT_SUCCESS(ro.PreCommit());
  auto col_e = [](const char* c) { return ColumnValueExp(ColumnName(c)); };
  auto est = [&](const Expression& e) {
    return st.Rows() * st.EstimateSelectivity(sc, e);
  };
  auto between = [&](const char* c, const Value& lo, const Value& hi) {
    return BinaryExpressionExp(
        BinaryExpressionExp(col_e(c), BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(lo)),
        BinaryOperation::kAnd,
        BinaryExpressionExp(col_e(c), BinaryOperation::kLessThanEquals,
                            ConstantValueExp(hi)));
  };

  // Non-ascending above-max exact repro: [1..1000], +1000 mutations.
  const double eq_1001 =
      est(BinaryExpressionExp(col_e("a"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{1001}))));
  const double pt_1001 =
      est(between("a", Value(int64_t{1001}), Value(int64_t{1001})));
  const double rng_1001_1002 =
      est(between("a", Value(int64_t{1001}), Value(int64_t{1002})));
  const double rng_1001_1500 =
      est(between("a", Value(int64_t{1001}), Value(int64_t{1500})));
  const double ge_1001 =
      est(BinaryExpressionExp(col_e("a"), BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(int64_t{1001}))));
  EXPECT_GT(eq_1001, 10.0);
  EXPECT_NEAR(pt_1001, eq_1001, 1e-6);
  EXPECT_LE(eq_1001, pt_1001 + 1e-6);
  EXPECT_LE(pt_1001, rng_1001_1002 + 1e-6);
  EXPECT_LE(rng_1001_1002, rng_1001_1500 + 1e-6);
  EXPECT_LE(rng_1001_1500, ge_1001 + 1e-6);

  // Non-ascending below-min mirror: v = 0, [-1, 0], <= 0.
  const double eq_0 =
      est(BinaryExpressionExp(col_e("a"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{0}))));
  const double pt_0 = est(between("a", Value(int64_t{0}), Value(int64_t{0})));
  const double rng_m1_0 =
      est(between("a", Value(int64_t{-1}), Value(int64_t{0})));
  const double le_0 =
      est(BinaryExpressionExp(col_e("a"), BinaryOperation::kLessThanEquals,
                              ConstantValueExp(Value(int64_t{0}))));
  EXPECT_GT(eq_0, 10.0);
  EXPECT_NEAR(pt_0, eq_0, 1e-6);
  EXPECT_LE(eq_0, pt_0 + 1e-6);
  EXPECT_LE(pt_0, rng_m1_0 + 1e-6);
  EXPECT_LE(rng_m1_0, le_0 + 1e-6);

  // Ascending / strongly correlated branch above-max.
  const double asc_eq =
      est(BinaryExpressionExp(col_e("asc_a"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{1001}))));
  const double asc_pt =
      est(between("asc_a", Value(int64_t{1001}), Value(int64_t{1001})));
  const double asc_rng =
      est(between("asc_a", Value(int64_t{1001}), Value(int64_t{1002})));
  const double asc_ge = est(
      BinaryExpressionExp(col_e("asc_a"), BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{1001}))));
  EXPECT_NEAR(asc_pt, asc_eq, 1e-6);
  EXPECT_LE(asc_eq, asc_rng + 1e-6);
  EXPECT_LE(asc_rng, asc_ge + 1e-6);

  // Unique / PK single-point OOR range stays capped at 1 row.
  const double pk_eq =
      est(BinaryExpressionExp(col_e("id"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{20000}))));
  const double pk_pt =
      est(between("id", Value(int64_t{20000}), Value(int64_t{20000})));
  EXPECT_NEAR(pk_eq, 1.0, 1e-6);
  EXPECT_NEAR(pk_pt, 1.0, 1e-6);

  // Non-gap-metric STRING column above-max and below-min.
  const double s_eq =
      est(BinaryExpressionExp(col_e("s"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(std::string("z1")))));
  const double s_rng =
      est(between("s", Value(std::string("z1")), Value(std::string("z2"))));
  const double s_ge =
      est(BinaryExpressionExp(col_e("s"), BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(std::string("z1")))));
  EXPECT_LE(s_eq, s_rng + 1e-6);
  EXPECT_LE(s_rng, s_ge + 1e-6);
  const double sb_eq =
      est(BinaryExpressionExp(col_e("s"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(std::string("a1")))));
  const double sb_rng =
      est(between("s", Value(std::string("a0")), Value(std::string("a1"))));
  const double sb_le =
      est(BinaryExpressionExp(col_e("s"), BinaryOperation::kLessThanEquals,
                              ConstantValueExp(Value(std::string("a1")))));
  EXPECT_LE(sb_eq, sb_rng + 1e-6);
  EXPECT_LE(sb_rng, sb_le + 1e-6);

  db->DeleteAll();
}

TEST(StatsV9CollectionTest, HalfOpenAndDomainCrossingOorRangeMonotonicity) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "oor_half_open_mono_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  db->SetAutoAnalyzeEnabled(false);
  const Schema sc(
      "td",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("asc_a", ValueType::kInt64),
       Column("d", ValueType::kDouble), Column("asc_d", ValueType::kDouble),
       Column("s", ValueType::kVarChar)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 10000; ++i) {
      const int64_t unif = (i * 37) % 1000 + 1;
      const int64_t asc = (i / 10) + 1;
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value(unif), Value(asc),
                          Value(static_cast<double>(unif)),
                          Value(static_cast<double>(asc)),
                          Value(std::string("m") + std::to_string(unif % 25))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "td"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->RecordTableDmlCommitted("td", 1000, /*is_delete=*/false);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "td"));
  ASSERT_SUCCESS(ro.PreCommit());
  auto col_e = [](const char* c) { return ColumnValueExp(ColumnName(c)); };
  auto est = [&](const Expression& e) {
    return st.Rows() * st.EstimateSelectivity(sc, e);
  };
  auto eq_e = [&](const char* c, const Value& v) {
    return est(BinaryExpressionExp(col_e(c), BinaryOperation::kEquals,
                                   ConstantValueExp(v)));
  };
  auto rng_e = [&](const char* c, const Value& lo, bool lo_inc, const Value& hi,
                   bool hi_inc) {
    return est(BinaryExpressionExp(
        BinaryExpressionExp(col_e(c),
                            lo_inc ? BinaryOperation::kGreaterThanEquals
                                   : BinaryOperation::kGreaterThan,
                            ConstantValueExp(lo)),
        BinaryOperation::kAnd,
        BinaryExpressionExp(col_e(c),
                            hi_inc ? BinaryOperation::kLessThanEquals
                                   : BinaryOperation::kLessThan,
                            ConstantValueExp(hi))));
  };

  const double d_eq_hi = eq_e("d", Value(1001.0));
  const double d_ho_hi = rng_e("d", Value(1000.0), false, Value(1001.0), true);
  const double d_cross_hi = rng_e("d", Value(500.0), true, Value(1001.0), true);
  const double d_open_hi =
      rng_e("d", Value(1000.0), false, Value(1001.0), false);
  const double d_eq_lo = eq_e("d", Value(0.0));
  const double d_ho_lo = rng_e("d", Value(0.0), true, Value(1.0), false);
  const double d_cross_lo = rng_e("d", Value(0.0), true, Value(500.0), true);
  const double d_empty_inv =
      rng_e("d", Value(1001.0), false, Value(1000.0), false);
  const double d_empty_pt =
      rng_e("d", Value(1001.0), false, Value(1001.0), true);
  const double d_empty_pt2 =
      rng_e("d", Value(1001.0), true, Value(1001.0), false);

  const double ad_eq_hi = eq_e("asc_d", Value(1001.0));
  const double ad_ho_hi =
      rng_e("asc_d", Value(1000.0), false, Value(1001.0), true);
  const double ad_cross_hi =
      rng_e("asc_d", Value(500.0), true, Value(1001.0), true);
  const double ad_both_hi =
      rng_e("asc_d", Value(1001.0), true, Value(1002.0), true);
  const double ad_eq_hi2 = eq_e("asc_d", Value(1002.0));
  const double ad_eq_lo = eq_e("asc_d", Value(0.0));
  const double ad_ho_lo = rng_e("asc_d", Value(0.0), true, Value(1.0), false);

  const double i_eq_hi = eq_e("a", Value(int64_t{1001}));
  const double i_ho_hi =
      rng_e("a", Value(int64_t{1000}), false, Value(int64_t{1001}), true);
  const double i_ho_hi2 =
      rng_e("a", Value(int64_t{1001}), true, Value(int64_t{1002}), false);
  const double i_cross_hi =
      rng_e("a", Value(int64_t{500}), true, Value(int64_t{1001}), true);
  const double i_eq_lo = eq_e("a", Value(int64_t{0}));
  const double i_ho_lo =
      rng_e("a", Value(int64_t{0}), true, Value(int64_t{1}), false);
  const double i_cross_lo =
      rng_e("a", Value(int64_t{0}), true, Value(int64_t{500}), true);
  const double i_empty =
      rng_e("a", Value(int64_t{1001}), false, Value(int64_t{1001}), true);

  const double ai_eq_hi = eq_e("asc_a", Value(int64_t{1001}));
  const double ai_ho_hi =
      rng_e("asc_a", Value(int64_t{1000}), false, Value(int64_t{1001}), true);

  const double s_eq_hi = eq_e("s", Value(std::string("z1")));
  const double s_ho_hi = rng_e("s", Value(std::string("m99")), false,
                               Value(std::string("z1")), true);
  const double s_cross_hi = rng_e("s", Value(std::string("m10")), true,
                                  Value(std::string("z1")), true);
  const double s_eq_lo = eq_e("s", Value(std::string("a1")));
  const double s_ho_lo = rng_e("s", Value(std::string("a1")), true,
                               Value(std::string("m0")), false);
  const double s_cross_lo = rng_e("s", Value(std::string("a1")), true,
                                  Value(std::string("m10")), true);
  const double s_empty = rng_e("s", Value(std::string("z1")), false,
                               Value(std::string("z1")), true);

  EXPECT_GT(d_eq_hi, 10.0);
  EXPECT_LE(d_eq_hi, d_ho_hi + 1e-6);
  EXPECT_LE(d_eq_hi, d_cross_hi + 1e-6);
  EXPECT_LT(d_open_hi, d_eq_hi);
  EXPECT_GT(d_eq_lo, 10.0);
  EXPECT_LE(d_eq_lo, d_ho_lo + 1e-6);
  EXPECT_LE(d_eq_lo, d_cross_lo + 1e-6);
  EXPECT_DOUBLE_EQ(d_empty_inv, 0.0);
  EXPECT_DOUBLE_EQ(d_empty_pt, 0.0);
  EXPECT_DOUBLE_EQ(d_empty_pt2, 0.0);

  EXPECT_GT(ad_eq_hi, 1.0);
  EXPECT_LE(ad_eq_hi, ad_ho_hi + 1e-6);
  EXPECT_LE(ad_eq_hi, ad_cross_hi + 1e-6);
  EXPECT_LE(ad_eq_hi, ad_both_hi + 1e-6);
  EXPECT_LE(ad_eq_hi2, ad_both_hi + 1e-6);
  EXPECT_NEAR(ad_eq_lo, 1.0, 1e-6);
  EXPECT_NEAR(ad_ho_lo, 1.0, 1e-6);

  EXPECT_GT(i_eq_hi, 10.0);
  EXPECT_LE(i_eq_hi, i_ho_hi + 1e-6);
  EXPECT_LE(i_eq_hi, i_ho_hi2 + 1e-6);
  EXPECT_LE(i_eq_hi, i_cross_hi + 1e-6);
  EXPECT_GT(i_eq_lo, 10.0);
  EXPECT_LE(i_eq_lo, i_ho_lo + 1e-6);
  EXPECT_LE(i_eq_lo, i_cross_lo + 1e-6);
  EXPECT_DOUBLE_EQ(i_empty, 0.0);

  EXPECT_GT(ai_eq_hi, 1.0);
  EXPECT_LE(ai_eq_hi, ai_ho_hi + 1e-6);

  EXPECT_GT(s_eq_hi, 250.0);
  EXPECT_LE(s_eq_hi, s_ho_hi + 1e-6);
  EXPECT_LE(s_eq_hi, s_cross_hi + 1e-6);
  EXPECT_GT(s_eq_lo, 125.0);
  EXPECT_LE(s_eq_lo, s_ho_lo + 1e-6);
  EXPECT_LE(s_eq_lo, s_cross_lo + 1e-6);
  EXPECT_DOUBLE_EQ(s_empty, 0.0);

  db->DeleteAll();
}

TEST(StatsV9CollectionTest, DeleteOnlyDmlDoesNotInflateOorExtrapolation) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "oor_del_only_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const Schema sc("oor_del", {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey)),
                              Column("v", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 1000; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 100)})).GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "oor_del"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  db->RecordTableDmlCommitted("oor_del", 500, /*is_delete=*/true);
  EXPECT_EQ(db->TablePendingMutationCounts("oor_del"),
            (CatalogReader::PendingMutationCounts{500U, 500U}));
  EXPECT_TRUE(db->TableNeedsAutoAnalyze("oor_del"));
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ro, "oor_del"));
    EXPECT_EQ(st.ModificationCount(), 500U);
    EXPECT_EQ(st.DeletedModificationCount(), 500U);
    EXPECT_EQ(st.OorModificationCount(), 0U);
    const double gt_hi =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("v")),
                                    BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(int64_t{1000}))));
    EXPECT_LE(gt_hi, 1.0 + 1e-6);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  db->RecordTableDmlCommitted("oor_del", 400, /*is_delete=*/false);
  EXPECT_EQ(db->TablePendingMutationCounts("oor_del"),
            (CatalogReader::PendingMutationCounts{900U, 500U}));
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                          db->GetStatistics(ro, "oor_del"));
    EXPECT_EQ(st.OorModificationCount(), 400U);
    const double gt_hi =
        st.Rows() *
        st.EstimateSelectivity(
            sc, BinaryExpressionExp(ColumnValueExp(ColumnName("v")),
                                    BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(int64_t{1000}))));
    EXPECT_GT(gt_hi, 10.0);
    ASSERT_SUCCESS(ro.PreCommit());
  }
  db->DeleteAll();
}

TEST(StatsV9CollectionTest, DeleteOnlyDmlPersistsAcrossReopenAndCrash) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "oor_del_persist_" + RandomString(12);
  const Schema sc("td", {Column("k", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey)),
                         Column("v", ValueType::kInt64)});
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      for (int64_t i = 0; i < 1000; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 100)})).GetStatus());
      }
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "td"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      db->RecordTableDmlOnCommit(ctx, "td", 300, /*is_delete=*/true);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    // Close without checkpoint (WAL-only recovery).
  }

  // Reopen without checkpoint: delete-only delta stays OOR == 0.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    EXPECT_EQ(db->TablePendingMutationCounts("td"),
              (CatalogReader::PendingMutationCounts{300U, 300U}));
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "td"));
      EXPECT_EQ(st.ModificationCount(), 300U);
      EXPECT_EQ(st.DeletedModificationCount(), 300U);
      EXPECT_EQ(st.OorModificationCount(), 0U);
      const double gt_hi =
          st.Rows() *
          st.EstimateSelectivity(
              sc, BinaryExpressionExp(ColumnValueExp(ColumnName("v")),
                                      BinaryOperation::kGreaterThan,
                                      ConstantValueExp(Value(int64_t{1000}))));
      EXPECT_LE(gt_hi, 1.0 + 1e-6);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    // Checkpoint (flushes TLSTMT10 + snapshot v8), then delete 100 more and
    // crash without another checkpoint.
    db->SetAutoAnalyzeEnabled(false);
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    {
      TransactionContext ctx = db->BeginContext();
      db->RecordTableDmlOnCommit(ctx, "td", 100, /*is_delete=*/true);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    db->EmulateCrash();
  }

  // Reopen after checkpoint + WAL delete + crash: 400 total, 400 deleted.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "td"));
      EXPECT_EQ(st.ModificationCount(), 400U);
      EXPECT_EQ(st.DeletedModificationCount(), 400U);
      EXPECT_EQ(st.OorModificationCount(), 0U);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    // Same-txn mixed DELETE (50) + INSERT (200) -> 650 total, 450 deleted.
    {
      TransactionContext ctx = db->BeginContext();
      db->RecordTableDmlOnCommit(ctx, "td", 50, /*is_delete=*/true);
      db->RecordTableDmlOnCommit(ctx, "td", 200, /*is_delete=*/false);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
  }

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "td"));
    EXPECT_EQ(st.ModificationCount(), 650U);
    EXPECT_EQ(st.DeletedModificationCount(), 450U);
    EXPECT_EQ(st.OorModificationCount(), 200U);
    ASSERT_SUCCESS(ro.PreCommit());
    db->DeleteAll();
  }
}

TEST(StatsV9CollectionTest,
     ExpressionStatsCodecKeyMatchingFilterAndGroupByNdv) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const Schema sc(
      "expr_t",
      {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("s", ValueType::kVarChar), Column("dt", ValueType::kDate)});

  // Canonical expression key matching: alias/qualifier, case, whitespace, and
  // commutative binary operands must map to the identical slot-addressed key.
  const Expression expr_lower =
      FunctionCallExp("LOWER", {ColumnValueExp(ColumnName("", "s"))});
  const Expression expr_lower_alias =
      FunctionCallExp("lower", {ColumnValueExp(ColumnName("t_alias", "S"))});
  const Expression expr_sum_ab = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ColumnValueExp("b"));
  const Expression expr_sum_ba = BinaryExpressionExp(
      ColumnValueExp("x.B"), BinaryOperation::kAdd, ColumnValueExp("x.a"));
  const Expression expr_year =
      FunctionCallExp("extract_year", {ColumnValueExp("dt")});
  const Expression expr_year_alias =
      FunctionCallExp("EXTRACT_YEAR", {ColumnValueExp("t_alias.dt")});

  const auto k_l1 = TableStatistics::CanonicalizeExpressionKey(sc, expr_lower);
  const auto k_l2 =
      TableStatistics::CanonicalizeExpressionKey(sc, expr_lower_alias);
  ASSERT_TRUE(k_l1.has_value());
  ASSERT_TRUE(k_l2.has_value());
  EXPECT_EQ(*k_l1, *k_l2);

  const auto k_s1 = TableStatistics::CanonicalizeExpressionKey(sc, expr_sum_ab);
  const auto k_s2 = TableStatistics::CanonicalizeExpressionKey(sc, expr_sum_ba);
  ASSERT_TRUE(k_s1.has_value());
  ASSERT_TRUE(k_s2.has_value());
  EXPECT_EQ(*k_s1, *k_s2);

  const auto k_y1 = TableStatistics::CanonicalizeExpressionKey(sc, expr_year);
  const auto k_y2 =
      TableStatistics::CanonicalizeExpressionKey(sc, expr_year_alias);
  ASSERT_TRUE(k_y1.has_value());
  ASSERT_TRUE(k_y2.has_value());
  EXPECT_EQ(*k_y1, *k_y2);

  // Volatile expression must fail canonicalization.
  const Expression expr_rand = FunctionCallExp("rand", {});
  EXPECT_FALSE(
      TableStatistics::CanonicalizeExpressionKey(sc, expr_rand).has_value());

  const std::string path = "expr_stats_v9_" + RandomString(12);
  const int64_t y2020 = Value::Date("2020-01-01").value.int_value;
  const int64_t y2021 = Value::Date("2021-01-01").value.int_value;
  const int64_t y2022 = Value::Date("2022-01-01").value.int_value;
  const int64_t y2023 = Value::Date("2023-01-01").value.int_value;
  const std::array<int64_t, 4> years = {y2020, y2021, y2022, y2023};

  TableStatistics saved_tlcs(sc);
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      // 3000 rows:
      // - s has 10 distinct case-folded categories ('cat_0'..'cat_9') with
      //   varying case so raw s has high NDV (~1200) while LOWER(s) has NDV=10,
      //   plus 300 NULL rows.
      // - a + b always sums to 100 for i < 1500, and 200 + (i % 200) for rest.
      // - dt spans 4 years (2020..2023), 750 rows/year across distinct days.
      for (int64_t i = 0; i < 3000; ++i) {
        const int64_t a = i < 1500 ? (i % 100) : (i % 200);
        const int64_t b = i < 1500 ? (100 - a) : 200;
        Value sv;
        if (i >= 300) {
          std::string s = "Cat_" + std::to_string(i % 10);
          if ((i / 10) % 2 == 1) {
            s[0] = 'c';
            s[1] = 'A';
          }
          if ((i / 20) % 2 == 1) {
            s[2] = 'T';
          }
          sv = Value(std::move(s));
        }
        const Value dtv =
            Value::DateFromDays(years[static_cast<size_t>(i % 4)] + (i % 300));
        ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(a), Value(b), sv, dtv}))
                           .GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    AnalyzeOptions opts;
    opts.ext_stats_defs.push_back(ExtendedStatDefinition{
        .stat_name = "st_exprs",
        .table_canonical = "expr_t",
        .kinds_mask = kExtStatKindAll,
        .col_names = {},
        .expr_defs = {
            ExpressionStatDef{.expr_sql = "LOWER(s)",
                              .canonical_key = *k_l1,
                              .ref_cols = {"s"},
                              .compiled_expr = expr_lower},
            ExpressionStatDef{.expr_sql = "a + b",
                              .canonical_key = *k_s1,
                              .ref_cols = {"a", "b"},
                              .compiled_expr = expr_sum_ab},
            ExpressionStatDef{.expr_sql = "EXTRACT(YEAR FROM dt)",
                              .canonical_key = *k_y1,
                              .ref_cols = {"dt"},
                              .compiled_expr = expr_year},
        }});

    auto verify_stats = [&](const TableStatistics& st) {
      const ColumnStats* cs_lower =
          st.FindExpressionStats(sc, expr_lower_alias);
      const ColumnStats* cs_sum = st.FindExpressionStats(sc, expr_sum_ba);
      const ColumnStats* cs_year = st.FindExpressionStats(sc, expr_year_alias);
      ASSERT_NE(cs_lower, nullptr);
      ASSERT_NE(cs_sum, nullptr);
      ASSERT_NE(cs_year, nullptr);

      EXPECT_EQ(cs_lower->NullCount(), 300U);
      EXPECT_EQ(cs_lower->NonNullCount(), 2700U);
      EXPECT_NEAR(static_cast<double>(cs_lower->Distinct()), 10.0, 1.0);
      EXPECT_NE(cs_lower->Hll(), nullptr);
      EXPECT_FALSE(cs_lower->MostCommonValues().empty());

      EXPECT_EQ(cs_sum->NullCount(), 0U);
      EXPECT_EQ(cs_sum->NonNullCount(), 3000U);
      EXPECT_NEAR(static_cast<double>(cs_sum->Distinct()), 201.0, 5.0);
      EXPECT_FALSE(cs_sum->Histogram().empty());
      EXPECT_FALSE(cs_sum->MostCommonValues().empty());

      EXPECT_NEAR(static_cast<double>(cs_year->Distinct()), 4.0, 0.5);

      // Filter selectivity: LOWER(alias.s) = 'cat_0' -> 270/3000 = 0.09.
      EXPECT_NEAR(st.EstimateSelectivity(
                      sc, BinaryExpressionExp(
                              expr_lower_alias, BinaryOperation::kEquals,
                              ConstantValueExp(Value("cat_0")))),
                  0.09, 0.015);
      // LOWER(s) IS NULL -> 300/3000 = 0.10.
      EXPECT_NEAR(st.EstimateSelectivity(
                      sc, UnaryExpressionExp(expr_lower_alias,
                                             UnaryOperation::kIsNull)),
                  0.10, 0.005);
      // Commutative b + a = 100 -> 1500/3000 = 0.50.
      EXPECT_NEAR(
          st.EstimateSelectivity(
              sc, BinaryExpressionExp(expr_sum_ba, BinaryOperation::kEquals,
                                      ConstantValueExp(Value(int64_t{100})))),
          0.50, 0.02);
      // Range BETWEEN: b + a >= 200 AND b + a <= 299 -> 750/3000 = 0.25.
      const Expression between_sum = BinaryExpressionExp(
          BinaryExpressionExp(expr_sum_ba, BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(int64_t{200}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(expr_sum_ba, BinaryOperation::kLessThanEquals,
                              ConstantValueExp(Value(int64_t{299}))));
      EXPECT_NEAR(st.EstimateSelectivity(sc, between_sum), 0.25, 0.04);
      // IN list: EXTRACT(YEAR FROM dt) IN (2021, 2022) -> 0.50.
      EXPECT_NEAR(
          st.EstimateSelectivity(
              sc, InExpressionExp(expr_year_alias,
                                  {ConstantValueExp(Value(int64_t{2021})),
                                   ConstantValueExp(Value(int64_t{2022}))})),
          0.50, 0.02);

      // GROUP BY expr NDV estimation: LOWER(s) has 10 non-null + 1 NULL = 11.
      const std::array<Expression, 1> grp_lower = {expr_lower_alias};
      EXPECT_NEAR(st.EstimateDistinctExprs(sc, grp_lower), 11.0, 1.5);
      const std::array<Expression, 1> grp_year = {expr_year_alias};
      EXPECT_NEAR(st.EstimateDistinctExprs(sc, grp_year), 4.0, 0.5);

      // Filter() preserves scaled ExpressionStats for downstream GROUP BY.
      const TableStatistics filtered = st.Filter(
          sc,
          BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(int64_t{50}))));
      EXPECT_NE(filtered.FindExpressionStats(sc, expr_year_alias), nullptr);
    };

    // Heap ANALYZE path.
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "expr_t", opts));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ctx, "expr_t"));
      verify_stats(st);

      // Verify TLSTEXT9 kind=4 codec round-trip and corrupt rejection.
      ASSERT_NE(st.ExtendedStats(), nullptr);
      std::vector<StatsColumnSpec> specs;
      for (size_t i = 0; i < sc.ColumnCount(); ++i) {
        specs.push_back(st.Column(i).ColumnSpec());
      }
      bool checked_codec = false;
      for (const ExtendedStatEntry& e : *st.ExtendedStats()) {
        if (e.Kind() == ExtendedStatKind::kExpressionStats) {
          ASSIGN_OR_ASSERT_FAIL(
              std::string, blob,
              EncodeExtendedStatV9(e, specs, st.Rows(), false));
          ASSIGN_OR_ASSERT_FAIL(
              ExtendedStatEntry, dec,
              DecodeExtendedStatV9(blob, specs, st.Rows(), false));
          EXPECT_EQ(dec, e);
          EXPECT_EQ(DecodeExtendedStatV9(blob + "x", specs, st.Rows(), false)
                        .GetStatus(),
                    Status::kCorrupt);
          checked_codec = true;
        }
      }
      EXPECT_TRUE(checked_codec);
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    // TLCS compaction + ANALYZE path.
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "expr_t", true, false));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "expr_t", opts));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ctx, "expr_t"));
      verify_stats(st);
      saved_tlcs = std::move(st);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  // Reopen verifies persisted TLSTEXT9 ExpressionStats survive restart.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(path));
    {
      TransactionContext ro = reopened->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, after,
                            reopened->GetStatistics(ro, "expr_t"));
      EXPECT_EQ(after, saved_tlcs);
      EXPECT_NE(after.FindExpressionStats(sc, expr_lower_alias), nullptr);
      EXPECT_NE(after.FindExpressionStats(sc, expr_sum_ba), nullptr);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    reopened->DeleteAll();
  }
}

TEST(StatsV9CollectionTest,
     TableIncarnationUnanalyzedDeltaTrackingAndSoundness) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "inc_delta_v9_" + RandomString(12);
  const Schema sc("d_t", {Column("k", ValueType::kInt64)});

  RowPosition pos0;
  RowPosition pos1;
  RowPosition pos2;
  uint64_t analyzed_gen = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    // Same-txn INSERT + ANALYZE + COMMIT: pre-bumped layout_gen must stay
    // anchored so post-ANALYZE mutations track an exact sound delta bound.
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
      for (int64_t i = 0; i < 100; ++i) {
        ASSIGN_OR_ASSERT_FAIL(RowPosition, p,
                              tbl.Insert(ctx.txn_, Row({Value(i % 10)})));
        if (i == 0) pos0 = p;
        if (i == 1) pos1 = p;
        if (i == 2) pos2 = p;
      }
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, "d_t"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ro.GetTable("d_t"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "d_t"));
      analyzed_gen = st.LayoutGeneration();
      ASSERT_NE(analyzed_gen, 0U);
      const auto delta = tbl->UnanalyzedMutationUpperBound(analyzed_gen);
      ASSERT_TRUE(delta.has_value());
      EXPECT_EQ(*delta, 0U);
      EXPECT_EQ(st.UnanalyzedDeltaUpper(), delta);
      ASSERT_SUCCESS(ro.PreCommit());
    }

    // Post-ANALYZE INSERT (3) + in-place UPDATE (2) + DELETE (1) => delta == 6.
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("d_t"));
      for (int i = 0; i < 3; ++i) {
        ASSERT_SUCCESS(
            tbl->Insert(ctx.txn_, Row({Value(int64_t{0})})).GetStatus());
      }
      ASSERT_SUCCESS(
          tbl->Update(ctx.txn_, pos0, Row({Value(int64_t{0})})).GetStatus());
      ASSERT_SUCCESS(
          tbl->Update(ctx.txn_, pos1, Row({Value(int64_t{0})})).GetStatus());
      ASSERT_SUCCESS(tbl->Delete(ctx.txn_, pos2));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ro.GetTable("d_t"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "d_t"));
      ASSERT_TRUE(tbl->RowsRewrittenInPlace());
      const auto delta = tbl->UnanalyzedMutationUpperBound(analyzed_gen);
      ASSERT_TRUE(delta.has_value());
      EXPECT_EQ(*delta, 6U);
      EXPECT_EQ(st.UnanalyzedDeltaUpper(), delta);

      const stats::JoinKeyNorms relaxed =
          st.ExtractSoundJoinKeyNorms(0, *tbl, delta);
      EXPECT_TRUE(relaxed.exact_upper);
      EXPECT_DOUBLE_EQ(relaxed.l1, 106.0);
      EXPECT_DOUBLE_EQ(relaxed.linf, 16.0);
      // Actual rows with k = 0 grew from 10 to 14 (<= relaxed.linf = 16).
      EXPECT_GE(relaxed.linf, 14.0);
      ASSERT_SUCCESS(ro.PreCommit());
    }

    // Concurrent uncommitted writer during ANALYZE must fail closed (no
    // anchor).
    {
      TransactionContext writer = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, wtbl,
                            writer.GetTable("d_t"));
      ASSERT_SUCCESS(
          wtbl->Insert(writer.txn_, Row({Value(int64_t{0})})).GetStatus());

      TransactionContext an = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(an, "d_t"));
      ASSERT_SUCCESS(an.PreCommit());

      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st_conc,
                            db->GetStatistics(writer, "d_t"));
      EXPECT_FALSE(
          wtbl->UnanalyzedMutationUpperBound(st_conc.LayoutGeneration())
              .has_value());
      ASSERT_SUCCESS(writer.PreCommit());

      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ro.GetTable("d_t"));
      EXPECT_FALSE(tbl->UnanalyzedMutationUpperBound(st_conc.LayoutGeneration())
                       .has_value());
      ASSERT_SUCCESS(ro.PreCommit());
    }

    // Fresh ANALYZE with no concurrent writers re-anchors cleanly; checkpoint
    // and reopen preserves anchor for clean generation, and fails closed if
    // unanalyzed DML preceded shutdown.
    {
      TransactionContext an = db->BeginContext();
      ASSERT_SUCCESS(db->RefreshStatistics(an, "d_t"));
      ASSERT_SUCCESS(an.PreCommit());
    }
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  // Reopen with stats matching initial_layout_gen: post-restart DML relaxes
  // cleanly from 0.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    uint64_t post_reopen_gen = 0;
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("d_t"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ctx, "d_t"));
      post_reopen_gen = st.LayoutGeneration();
      EXPECT_EQ(tbl->UnanalyzedMutationUpperBound(post_reopen_gen),
                std::optional<uint64_t>(0U));
      ASSERT_SUCCESS(
          tbl->Insert(ctx.txn_, Row({Value(int64_t{0})})).GetStatus());
      ASSERT_SUCCESS(
          tbl->Insert(ctx.txn_, Row({Value(int64_t{0})})).GetStatus());
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ro.GetTable("d_t"));
      EXPECT_EQ(tbl->UnanalyzedMutationUpperBound(post_reopen_gen),
                std::optional<uint64_t>(2U));
      ASSERT_SUCCESS(ro.PreCommit());
    }
    // Shut down WITH unanalyzed DML (layout_gen > post_reopen_gen).
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  // Reopen after unanalyzed pre-shutdown DML must fail closed (no anchor for
  // older stats_layout_gen).
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(path));
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ro.GetTable("d_t"));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "d_t"));
      EXPECT_FALSE(
          tbl->UnanalyzedMutationUpperBound(st.LayoutGeneration()).has_value());
      EXPECT_FALSE(st.UnanalyzedDeltaUpper().has_value());
      ASSERT_SUCCESS(ro.PreCommit());
    }
    db->DeleteAll();
  }
}

TEST(StatsV9CollectionTest,
     PreserveUncompiledExpressionStatsDropsMeasuredZeroRowStats) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "expr_zero_preserve_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const Schema sc(
      "ez_t",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Expression expr_ab = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ColumnValueExp("b"));
  const auto key_ab = TableStatistics::CanonicalizeExpressionKey(sc, expr_ab);
  ASSERT_TRUE(key_ab.has_value());
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    ExtendedStatDefinition def{
        .stat_name = "ez_ab",
        .table_canonical = "ez_t",
        .kinds_mask = kExtStatKindAll,
        .col_names = {},
        .expr_defs = {ExpressionStatDef{.expr_sql = "a + b",
                                        .canonical_key = *key_ab,
                                        .ref_cols = {"a", "b"},
                                        .compiled_expr = expr_ab}},
    };
    ASSERT_SUCCESS(db->CreateExtendedStatistics(ctx, def));
    AnalyzeOptions opts;
    opts.ext_stats_defs.push_back(def);
    TableStatistics empty_st(sc);
    ASSERT_SUCCESS(empty_st.Update(ctx.txn_, tbl, nullptr, opts));
    ASSERT_SUCCESS(db->UpdateStatistics(ctx, "ez_t", empty_st));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "ez_t"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i), Value(i % 10)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Re-analyze without an expression compiler (simulating background ANALYZE).
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "ez_t"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, prev,
                          db->GetStatistics(ctx, "ez_t"));
    ExtendedStatDefinition uncompiled_def{
        .stat_name = "ez_ab",
        .table_canonical = "ez_t",
        .kinds_mask = kExtStatKindAll,
        .col_names = {},
        .expr_defs = {ExpressionStatDef{.expr_sql = "a + b",
                                        .canonical_key = *key_ab,
                                        .ref_cols = {"a", "b"},
                                        .compiled_expr = nullptr}},
    };
    AnalyzeOptions opts;
    opts.ext_stats_defs.push_back(uncompiled_def);
    TableStatistics next(sc);
    ASSERT_SUCCESS(next.Update(ctx.txn_, tbl, nullptr, opts));
    next.PreserveUncompiledExpressionStats(prev, opts.ext_stats_defs);
    ASSERT_SUCCESS(ctx.PreCommit());

    const ColumnStats* preserved = next.FindExpressionStats(sc, expr_ab);
    EXPECT_TRUE(preserved == nullptr || preserved->Unmeasured());
    const double sel = next.EstimateSelectivity(
        sc, BinaryExpressionExp(expr_ab, BinaryOperation::kEquals,
                                ConstantValueExp(Value(int64_t{10}))));
    EXPECT_GT(sel, 0.0);
  }
  db->DeleteAll();
}

TEST(StatsV9CollectionTest, NestedUndCiLiteralPredicatesMatchStoredStats) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "nested_ci_stats_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));

  Column ci_str("c", ValueType::kVarChar);
  ci_str.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column st_col("v", ValueType::kStruct);
  ASSERT_SUCCESS(st_col.SetNestedColumns({ci_str}));
  Column ci_elem("", ValueType::kVarChar);
  ci_elem.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column arr_col("a", ValueType::kArray);
  ASSERT_SUCCESS(arr_col.SetNestedColumns({ci_elem}));
  const Schema sc("st_ci", {Column("id", ValueType::kInt64), st_col, arr_col});

  constexpr int64_t kHalf = 5000;
  constexpr int64_t kTotal = kHalf * 2;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 0; i < kTotal; ++i) {
      const char* s = (i < kHalf) ? "B" : "a";
      Value sv = Value::Struct({{"c", Value(s)}});
      Value av = Value::Array({Value(s)}, "STRING");
      ASSERT_SUCCESS(st_col.ValidateAndCoerceValue(&sv));
      ASSERT_SUCCESS(arr_col.ValidateAndCoerceValue(&av));
      Row row({Value(i), std::move(sv), std::move(av)});
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "st_ci"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, stats, db->GetStatistics(ro, "st_ci"));
  const auto lit_struct = [](const char* s) {
    return ConstantValueExp(Value::Struct({{"c", Value(s)}}));
  };
  const auto lit_array = [](const char* s) {
    return ConstantValueExp(Value::Array({Value(s)}, "STRING"));
  };
  const auto est_rows = [&](const Expression& pred) {
    return stats.EstimateSelectivity(sc, pred) * static_cast<double>(kTotal);
  };
  const Expression v_col = ColumnValueExp(ColumnName("st_ci", "v"));
  const Expression a_col = ColumnValueExp(ColumnName("st_ci", "a"));

  const double eq_B = est_rows(
      BinaryExpressionExp(v_col, BinaryOperation::kEquals, lit_struct("B")));
  const double eq_b = est_rows(
      BinaryExpressionExp(v_col, BinaryOperation::kEquals, lit_struct("b")));
  const double lt_B = est_rows(
      BinaryExpressionExp(v_col, BinaryOperation::kLessThan, lit_struct("B")));
  const double ge_B = est_rows(BinaryExpressionExp(
      v_col, BinaryOperation::kGreaterThanEquals, lit_struct("B")));
  const double between_B = est_rows(BinaryExpressionExp(
      BinaryExpressionExp(v_col, BinaryOperation::kGreaterThanEquals,
                          lit_struct("B")),
      BinaryOperation::kAnd,
      BinaryExpressionExp(v_col, BinaryOperation::kLessThanEquals,
                          lit_struct("b"))));
  const double in_Ba =
      est_rows(InExpressionExp(v_col, {lit_struct("b"), lit_struct("A")}));
  const double arr_eq_B = est_rows(
      BinaryExpressionExp(a_col, BinaryOperation::kEquals, lit_array("B")));
  const double arr_eq_b = est_rows(
      BinaryExpressionExp(a_col, BinaryOperation::kEquals, lit_array("b")));
  const double arr_lt_B = est_rows(
      BinaryExpressionExp(a_col, BinaryOperation::kLessThan, lit_array("B")));
  const double arr_ge_B = est_rows(BinaryExpressionExp(
      a_col, BinaryOperation::kGreaterThanEquals, lit_array("B")));
  const double arr_in_Ba =
      est_rows(InExpressionExp(a_col, {lit_array("b"), lit_array("A")}));
  const TableStatistics filtered_eq = stats.Filter(
      sc,
      BinaryExpressionExp(v_col, BinaryOperation::kEquals, lit_struct("B")));
  const double direct_eq_B =
      stats.Column(1).EstimateEqual(Value::Struct({{"c", Value("B")}}));
  const double direct_lt_B = stats.Column(1).EstimateRange(
      std::nullopt, false, Value::Struct({{"c", Value("B")}}), false);
  const double direct_ge_B = stats.Column(1).EstimateRange(
      Value::Struct({{"c", Value("B")}}), true, std::nullopt, false);
  const double direct_between_B =
      stats.Column(1).EstimateRange(Value::Struct({{"c", Value("B")}}), true,
                                    Value::Struct({{"c", Value("b")}}), true);
  const double direct_arr_eq_b =
      stats.Column(2).EstimateEqual(Value::Array({Value("b")}, "STRING"));

  constexpr double kTol = kHalf * 0.1;
  EXPECT_NEAR(eq_B, kHalf, kTol);
  EXPECT_NEAR(eq_b, kHalf, kTol);
  EXPECT_NEAR(lt_B, kHalf, kTol);
  EXPECT_NEAR(ge_B, kHalf, kTol);
  EXPECT_NEAR(between_B, kHalf, kTol);
  EXPECT_NEAR(in_Ba, kTotal, kTotal * 0.1);
  EXPECT_NEAR(arr_eq_B, kHalf, kTol);
  EXPECT_NEAR(arr_eq_b, kHalf, kTol);
  EXPECT_NEAR(arr_lt_B, kHalf, kTol);
  EXPECT_NEAR(arr_ge_B, kHalf, kTol);
  EXPECT_NEAR(arr_in_Ba, kTotal, kTotal * 0.1);
  EXPECT_NEAR(static_cast<double>(filtered_eq.Rows()), kHalf, kTol);
  EXPECT_NEAR(direct_eq_B, kHalf, kTol);
  EXPECT_NEAR(direct_lt_B, kHalf, kTol);
  EXPECT_NEAR(direct_ge_B, kHalf, kTol);
  EXPECT_NEAR(direct_between_B, kHalf, kTol);
  EXPECT_NEAR(direct_arr_eq_b, kHalf, kTol);

  db->DeleteAll();
}

TEST(StatsV9CollectionTest, ArrayLiteralExpressionPredicatesMatchStoredStats) {
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "arr_exp_stats_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));

  Column ci_elem("", ValueType::kVarChar);
  ci_elem.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column a_col_def("a", ValueType::kArray);
  ASSERT_SUCCESS(a_col_def.SetNestedColumns({ci_elem}));
  Column i_elem("", ValueType::kInt64);
  Column ai_col_def("ai", ValueType::kArray);
  ASSERT_SUCCESS(ai_col_def.SetNestedColumns({i_elem}));
  const Schema sc("t_arr_skew",
                  {Column("id", ValueType::kInt64), a_col_def, ai_col_def});

  constexpr int64_t kRare = 100;
  constexpr int64_t kTotal = 4000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 1; i <= kTotal; ++i) {
      Value av = Value::Array({Value(i <= kRare ? "B" : "a")}, "STRING");
      Value aiv =
          Value::Array({Value(i <= kRare ? int64_t{1} : int64_t{2})}, "INT64");
      ASSERT_SUCCESS(a_col_def.ValidateAndCoerceValue(&av));
      ASSERT_SUCCESS(ai_col_def.ValidateAndCoerceValue(&aiv));
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), std::move(av), std::move(aiv)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "t_arr_skew"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, stats,
                        db->GetStatistics(ro, "t_arr_skew"));
  const Expression a_col = ColumnValueExp(ColumnName("t_arr_skew", "a"));
  const Expression ai_col = ColumnValueExp(ColumnName("t_arr_skew", "ai"));
  const auto arr_s = [](const char* s) {
    return ArrayExpressionExp({ConstantValueExp(Value(s))}, "STRING");
  };
  const auto arr_i = [](int64_t v) {
    return ArrayExpressionExp({ConstantValueExp(Value(v))}, "INT64");
  };

  EXPECT_TRUE(arr_s("B")->IsSafeForSampleEval(16));
  EXPECT_TRUE(
      ArrayExpressionExp({arr_i(1)}, "ARRAY<INT64>")->IsSafeForSampleEval(16));
  EXPECT_FALSE(arr_s("B")->IsSafeForSampleEval(0));
  EXPECT_FALSE(
      ArrayExpressionExp(
          {FunctionCallExp("ERROR", {ConstantValueExp(Value("x"))})}, "STRING")
          ->IsSafeForSampleEval(16));
  EXPECT_FALSE(ArrayExpressionExp(std::vector<Expression>(
                                      65, ConstantValueExp(Value(int64_t{1}))),
                                  "INT64")
                   ->IsSafeForSampleEval(16));

  const auto est = [&](const Expression& pred) {
    return stats.EstimateSelectivity(sc, pred) * static_cast<double>(kTotal);
  };
  EXPECT_NEAR(
      est(BinaryExpressionExp(a_col, BinaryOperation::kEquals, arr_s("B"))),
      kRare, kRare * 0.1);
  EXPECT_NEAR(
      est(BinaryExpressionExp(a_col, BinaryOperation::kEquals, arr_s("a"))),
      kTotal - kRare, (kTotal - kRare) * 0.1);
  EXPECT_NEAR(
      est(BinaryExpressionExp(ai_col, BinaryOperation::kEquals, arr_i(1))),
      kRare, kRare * 0.1);
  EXPECT_NEAR(est(InExpressionExp(a_col, {arr_s("b"), arr_s("A")})), kTotal,
              kTotal * 0.1);
  EXPECT_NEAR(est(BinaryExpressionExp(
                  a_col, BinaryOperation::kIsNotDistinctFrom, arr_s("B"))),
              kRare, kRare * 0.1);

  // Untyped empty array stays conservative on stats (0.25 without a row
  // sample), typed empty ARRAY<STRING>[] extracts cleanly, and non-constant /
  // throwing array expressions stay conservative even with a row sample.
  const Expression untyped_empty_arr = ArrayExpressionExp({}, "");
  const Expression typed_empty_arr = ArrayExpressionExp({}, "STRING");
  const Expression nonconst_arr = ArrayExpressionExp({a_col}, "STRING");
  const Expression throwing_arr = ArrayExpressionExp(
      {BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                           BinaryOperation::kDivide,
                           ConstantValueExp(Value(int64_t{0})))},
      "INT64");
  TableStatistics no_sample(sc);
  no_sample.Assign(stats.Rows(),
                   {stats.Column(0), stats.Column(1), stats.Column(2)},
                   stats.LayoutGeneration(), stats.IsMeasured());
  EXPECT_DOUBLE_EQ(no_sample.EstimateSelectivity(
                       sc, BinaryExpressionExp(a_col, BinaryOperation::kEquals,
                                               untyped_empty_arr)),
                   0.25);
  EXPECT_LT(no_sample.EstimateSelectivity(
                sc, BinaryExpressionExp(a_col, BinaryOperation::kEquals,
                                        typed_empty_arr)),
            0.01);
  EXPECT_DOUBLE_EQ(stats.EstimateSelectivity(
                       sc, BinaryExpressionExp(a_col, BinaryOperation::kEquals,
                                               nonconst_arr)),
                   0.25);
  EXPECT_DOUBLE_EQ(stats.EstimateSelectivity(
                       sc, BinaryExpressionExp(ai_col, BinaryOperation::kEquals,
                                               throwing_arr)),
                   0.25);

  db->DeleteAll();
}

TEST(StatsV9CollectionTest,
     NestedCrossCollationBinaryMixedAndMultiColMcvFallback) {
  Column bin_c("c", ValueType::kVarChar);
  Column st_bin("v", ValueType::kStruct);
  ASSERT_SUCCESS(st_bin.SetNestedColumns({bin_c}));
  const Schema sc_bin("t_bin", {Column("id", ValueType::kInt64), st_bin,
                                Column("k", ValueType::kInt64)});

  const Value v_B = Value::Struct({{"c", Value("B")}});
  const Value v_A = Value::Struct({{"c", Value("A")}});
  const Value v_ci_B =
      Value::Struct({{"c", Value("B").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}});
  const Value v_exp_bin_B = Value::Struct(
      {{"c",
        Value("B").WithCollation(static_cast<uint8_t>(Collation::kBinary))}});

  const ColumnStats v_stats = ColumnStats::FromRawParts(
      ValueType::kStruct, 4000, 0, 2, {}, {{v_A, 2001}}, {{v_B, 1999}},
      {{v_A, 2001}, {v_B, 1999}}, 0.0);
  const ColumnStats id_stats = ColumnStats::FromRawParts(
      ValueType::kInt64, 4000, 0, 4000, {}, {{Value(int64_t{1}), 1}},
      {{Value(int64_t{4000}), 1}}, {}, 1.0);
  const ColumnStats k_stats = ColumnStats::FromRawParts(
      ValueType::kInt64, 4000, 0, 2, {}, {{Value(int64_t{1}), 10}},
      {{Value(int64_t{2}), 3990}},
      {{Value(int64_t{1}), 10}, {Value(int64_t{2}), 3990}}, 0.0);
  TableStatistics ts(sc_bin);
  ts.Assign(4000, {id_stats, v_stats, k_stats}, /*layout_generation=*/0,
            /*is_measured=*/true);

  const Expression v_col = ColumnValueExp(ColumnName("t_bin", "v"));
  const Expression k_col = ColumnValueExp(ColumnName("t_bin", "k"));
  EXPECT_NEAR(ts.EstimateSelectivity(
                  sc_bin, BinaryExpressionExp(v_col, BinaryOperation::kEquals,
                                              ConstantValueExp(v_ci_B))) *
                  4000.0,
              1999.0, 1.0);
  EXPECT_NEAR(ts.EstimateSelectivity(
                  sc_bin, BinaryExpressionExp(v_col, BinaryOperation::kLessThan,
                                              ConstantValueExp(v_ci_B))) *
                  4000.0,
              2001.0, 1.0);
  EXPECT_NEAR(ts.EstimateSelectivity(
                  sc_bin, BinaryExpressionExp(
                              v_col, BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(v_ci_B))) *
                  4000.0,
              1999.0, 1.0);

  // Filter under nested cross-collation leaves stats intact (not inverted).
  const TableStatistics filtered =
      ts.Filter(sc_bin, BinaryExpressionExp(v_col, BinaryOperation::kLessThan,
                                            ConstantValueExp(v_ci_B)));
  EXPECT_EQ(filtered.Column(1).MostCommonValues().size(), 2U);

  // MultiColStats MCV lookup handles nested und:ci literal on binary column.
  MultiColStats mc;
  mc.has_mcv = true;
  mc.mcv.push_back(MultiColMcvItem{.count = 10,
                                   .base_freq = 0.001,
                                   .values = {v_B, Value(int64_t{1})},
                                   .trunc_col_mask = 0});
  mc.mcv.push_back(MultiColMcvItem{.count = 1989,
                                   .base_freq = 0.5,
                                   .values = {v_B, Value(int64_t{2})},
                                   .trunc_col_mask = 0});
  mc.mcv.push_back(MultiColMcvItem{.count = 2001,
                                   .base_freq = 0.5,
                                   .values = {v_A, Value(int64_t{2})},
                                   .trunc_col_mask = 0});
  ts.SetExtendedStats({ExtendedStatEntry{.user_declared = true,
                                         .stat_name = "s_vk",
                                         .cols = {1, 2},
                                         .payload = std::move(mc)}});
  EXPECT_NEAR(
      ts.EstimateSelectivity(
          sc_bin,
          And(BinaryExpressionExp(v_col, BinaryOperation::kEquals,
                                  ConstantValueExp(v_ci_B)),
              BinaryExpressionExp(k_col, BinaryOperation::kEquals,
                                  ConstantValueExp(Value(int64_t{1}))))) *
          4000.0,
      10.0, 0.5);

  // Mixed STRUCT<ci, bin>: cross-collation on field 1 folds without disturbing
  // field 0's und:ci collation.
  const Value m_1 =
      Value::Struct({{"a", Value("X").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))},
                     {"b", Value("B")}});
  const Value m_2 =
      Value::Struct({{"a", Value("X").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))},
                     {"b", Value("b")}});
  const ColumnStats mix_stats =
      ColumnStats::FromRawParts(ValueType::kStruct, 100, 0, 2, {}, {{m_1, 40}},
                                {{m_2, 60}}, {{m_1, 40}, {m_2, 60}}, 0.0);
  const Value q_mix =
      Value::Struct({{"a", Value("x")},
                     {"b", Value("B").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}});
  EXPECT_NEAR(mix_stats.EstimateEqual(q_mix), 100.0, 1e-6);

  // Explicit binary tag conflict is never overwritten as und:ci.
  const ColumnStats exp_bin_stats = ColumnStats::FromRawParts(
      ValueType::kStruct, 100, 0, 1, {}, {{v_exp_bin_B, 100}},
      {{v_exp_bin_B, 100}}, {{v_exp_bin_B, 100}}, 0.0);
  EXPECT_DOUBLE_EQ(exp_bin_stats.EstimateEqual(v_ci_B), 0.0);

  // C5-P2-8: MinMax alone informs NormalizeNestedLiteralForStats.
  const Value v_ci_b =
      Value::Struct({{"c", Value("b").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}});
  ColumnStats minmax_only = ColumnStats::FromRawParts(
      ValueType::kStruct, 100, 0, 1, {}, {}, {}, {}, 0.0);
  minmax_only.SetMinMax(ColumnMinMax{.min_value = v_ci_B,
                                     .max_value = v_ci_b,
                                     .min_exact = true,
                                     .max_exact = true});
  EXPECT_EQ(minmax_only.EstimateRange(v_A, true, v_B, true), 25.0);
  EXPECT_GT(minmax_only.EstimateRange(
                std::nullopt, false, Value::Struct({{"c", Value("c")}}), false),
            0.0);

  // Non-singleton histogram spanning 'A'..'a' must not binary-order under- or
  // over-count vs und:ci 'b', while 'A'..'B' < 'c' is exact.
  const HistogramBucket b_span{.lower = Value::Struct({{"c", Value("A")}}),
                               .upper = Value::Struct({{"c", Value("a")}}),
                               .count = 100,
                               .distinct = 10};
  const HistogramBucket b_low{.lower = Value::Struct({{"c", Value("A")}}),
                              .upper = Value::Struct({{"c", Value("B")}}),
                              .count = 100,
                              .distinct = 2};
  const ColumnStats h_span = ColumnStats::FromRawParts(
      ValueType::kStruct, 100, 0, 10, {b_span}, {}, {}, {}, 0.0);
  const ColumnStats h_low = ColumnStats::FromRawParts(
      ValueType::kStruct, 100, 0, 2, {b_low}, {}, {}, {}, 0.0);
  const Value q_ci_b =
      Value::Struct({{"c", Value("b").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}});
  const Value q_ci_c =
      Value::Struct({{"c", Value("c").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}});
  EXPECT_NEAR(h_span.EstimateRange(std::nullopt, false, q_ci_b, false), 50.0,
              1e-6);
  EXPECT_NEAR(h_low.EstimateRange(std::nullopt, false, q_ci_c, false), 100.0,
              1e-6);
}

TEST(StatsV9CollectionTest,
     HeterogeneousNestedCollationColCompareAndJoinMatches) {
  Column ci_c("c", ValueType::kVarChar);
  ci_c.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column a_col_def("a", ValueType::kStruct);
  ASSERT_SUCCESS(a_col_def.SetNestedColumns({ci_c}));
  Column bin_c("c", ValueType::kVarChar);
  Column b_col_def("b", ValueType::kStruct);
  ASSERT_SUCCESS(b_col_def.SetNestedColumns({bin_c}));
  const Schema sc("t_two20",
                  {Column("id", ValueType::kInt64), a_col_def, b_col_def});

  const Value a_val =
      Value::Struct({{"c", Value("A").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}});
  const Value b_val = Value::Struct({{"c", Value("B")}});
  const ColumnStats id_s = ColumnStats::FromRawParts(
      ValueType::kInt64, 20, 0, 20, {}, {{Value(int64_t{1}), 1}},
      {{Value(int64_t{20}), 1}}, {}, 1.0);
  const ColumnStats a_s =
      ColumnStats::FromRawParts(ValueType::kStruct, 20, 0, 1, {}, {{a_val, 20}},
                                {{a_val, 20}}, {{a_val, 20}}, 0.0);
  const ColumnStats b_s =
      ColumnStats::FromRawParts(ValueType::kStruct, 20, 0, 1, {}, {{b_val, 20}},
                                {{b_val, 20}}, {{b_val, 20}}, 0.0);
  TableStatistics ts(sc);
  ts.Assign(20, {id_s, a_s, b_s}, /*layout_generation=*/0,
            /*is_measured=*/true);

  const Expression a_col = ColumnValueExp(ColumnName("t_two20", "a"));
  const Expression b_col = ColumnValueExp(ColumnName("t_two20", "b"));
  EXPECT_NEAR(
      ts.EstimateSelectivity(
          sc, BinaryExpressionExp(a_col, BinaryOperation::kLessThan, b_col)) *
          20.0,
      20.0, 1e-6);
  EXPECT_NEAR(ts.EstimateSelectivity(
                  sc, BinaryExpressionExp(a_col, BinaryOperation::kGreaterThan,
                                          b_col)) *
                  20.0,
              0.0, 1e-6);

  // Pure histogram join between und:ci and untagged binary nested structs must
  // not falsely declare the histograms disjoint and return 0 pairs.
  const Value ci_lo =
      Value::Struct({{"c", Value("a").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}});
  const Value ci_hi =
      Value::Struct({{"c", Value("z").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}});
  const Value bin_lo = Value::Struct({{"c", Value("A")}});
  const Value bin_hi = Value::Struct({{"c", Value("Z")}});
  const ColumnStats h_ci = ColumnStats::FromRawParts(
      ValueType::kStruct, 200, 0, 26,
      {HistogramBucket{
          .lower = ci_lo, .upper = ci_hi, .count = 200, .distinct = 26}},
      {{ci_lo, 1}}, {{ci_hi, 1}}, {}, 0.0);
  const ColumnStats h_bin = ColumnStats::FromRawParts(
      ValueType::kStruct, 200, 0, 26,
      {HistogramBucket{
          .lower = bin_lo, .upper = bin_hi, .count = 200, .distinct = 26}},
      {{bin_lo, 1}}, {{bin_hi, 1}}, {}, 0.0);
  EXPECT_GT(h_ci.EstimateJoinMatches(h_bin), 0.0);

  // MCV join across und:ci and untagged binary deduplicates case variants.
  const Value ci_B =
      Value::Struct({{"c", Value("B").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}});
  const Value raw_B = Value::Struct({{"c", Value("B")}});
  const Value raw_b = Value::Struct({{"c", Value("b")}});
  const ColumnStats m_ci =
      ColumnStats::FromRawParts(ValueType::kStruct, 50, 0, 1, {}, {{ci_B, 50}},
                                {{ci_B, 50}}, {{ci_B, 50}}, 0.0);
  const ColumnStats m_bin =
      ColumnStats::FromRawParts(ValueType::kStruct, 50, 0, 2, {}, {{raw_B, 20}},
                                {{raw_b, 30}}, {{raw_B, 20}, {raw_b, 30}}, 0.0);
  EXPECT_NEAR(m_ci.EstimateJoinMatches(m_bin), 2500.0, 1e-6);
}

TEST(StatsV9CollectionTest, NestedUndCiExpressionStatsRangeAndInDedup) {
  Column ci_c("c", ValueType::kVarChar);
  ci_c.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sc("t_expr", {Column("id", ValueType::kInt64), ci_c});

  const Value ci_B =
      Value::Struct({{"c", Value("B").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}});
  const Value ci_a =
      Value::Struct({{"c", Value("a").WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}});
  const ColumnStats expr_cs = ColumnStats::FromRawParts(
      ValueType::kStruct, 4000, 0, 2, {}, {{ci_a, 3000}}, {{ci_B, 1000}},
      {{ci_a, 3000}, {ci_B, 1000}}, 0.0);
  const Expression struct_c = FunctionCallExp(
      "__struct_json__",
      {ConstantValueExp(Value("f1")), ColumnValueExp(ColumnName("t_expr", "c")),
       ConstantValueExp(Value(int64_t{1}))});
  const std::optional<std::string> key =
      TableStatistics::CanonicalizeExpressionKey(sc, struct_c);
  ASSERT_TRUE(key.has_value());
  ExpressionStats estats;
  estats.items.push_back(ExpressionStatItem{
      .expr_sql = "STRUCT(c)", .canonical_key = *key, .stats = expr_cs});
  TableStatistics ts(sc);
  ts.Assign(4000,
            {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kVarChar)},
            /*layout_generation=*/0, /*is_measured=*/true);
  ts.SetExtendedStats({ExtendedStatEntry{.user_declared = true,
                                         .stat_name = "s_expr",
                                         .cols = {1},
                                         .payload = std::move(estats)}});

  const Expression lit_b = ConstantValueExp(Value::Struct({{"c", Value("b")}}));
  const Expression lit_B = ConstantValueExp(Value::Struct({{"c", Value("B")}}));
  EXPECT_NEAR(
      ts.EstimateSelectivity(
          sc, And(BinaryExpressionExp(
                      struct_c, BinaryOperation::kGreaterThanEquals, lit_b),
                  BinaryExpressionExp(
                      struct_c, BinaryOperation::kLessThanEquals, lit_B))) *
          4000.0,
      1000.0, 1.0);
  EXPECT_NEAR(
      ts.EstimateSelectivity(sc, InExpressionExp(struct_c, {lit_B, lit_b})) *
          4000.0,
      1000.0, 1.0);
}

TEST(StatsV9CollectionTest,
     NestedCrossCollationVariableLengthArrayBucketIsAmbiguous) {
  const Value lo = Value::Array({Value("a")}, "STRING");
  const Value hi = Value::Array({Value("a"), Value("z")}, "STRING");
  const ColumnStats cs = ColumnStats::FromRawParts(
      ValueType::kArray, 1000, 0, 100,
      {HistogramBucket{
          .lower = lo, .upper = hi, .count = 1000, .distinct = 100}},
      {{lo, 1}}, {{hi, 1}}, {}, 0.0);
  const auto ci = [](const char* s) {
    return Value(s).WithCollation(
        static_cast<uint8_t>(Collation::kCaseInsensitive));
  };
  const Value q = Value::Array({ci("a"), ci("m"), ci("x")}, "STRING");

  const double lt = cs.EstimateRange(std::nullopt, false, q, false);

  EXPECT_NEAR(lt, 500.0, 1.0);
}

TEST(StatsV9CollectionTest,
     CrossCollationNestedFilterRangeEqualityInAndOrBounds) {
  const auto ci = [](const char* s) {
    return Value::Struct({{"c", Value(s).WithCollation(static_cast<uint8_t>(
                                    Collation::kCaseInsensitive))}});
  };
  const auto bin = [](const char* s) {
    return Value::Struct({{"c", Value(s)}});
  };

  Column c_bin("c", ValueType::kVarChar);
  Column v_col("v", ValueType::kStruct);
  ASSERT_SUCCESS(v_col.SetNestedColumns({c_bin}));
  const Schema sc_flt("t_flt", {Column("id", ValueType::kInt64), v_col});
  const ColumnStats id_flt = ColumnStats::FromRawParts(
      ValueType::kInt64, 4000, 0, 4000, {}, {{Value(int64_t{1}), 1}},
      {{Value(int64_t{4000}), 1}}, {}, 1.0);
  const ColumnStats v_flt = ColumnStats::FromRawParts(
      ValueType::kStruct, 4000, 0, 4, {}, {{bin("A"), 1000}},
      {{bin("b"), 1000}},
      {{bin("A"), 1000}, {bin("B"), 1000}, {bin("C"), 1000}, {bin("b"), 1000}},
      0.0);
  TableStatistics ts_flt(sc_flt);
  ts_flt.Assign(4000, {id_flt, v_flt}, /*layout_generation=*/0,
                /*is_measured=*/true);

  const Expression ve = ColumnValueExp(ColumnName("t_flt", "v"));
  const Expression rng =
      And(BinaryExpressionExp(ve, BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(ci("A"))),
          BinaryExpressionExp(ve, BinaryOperation::kLessThanEquals,
                              ConstantValueExp(bin("B"))));
  EXPECT_EQ(ts_flt.Filter(sc_flt, rng).Rows(), 2000U);

  const Expression eq_pair =
      And(BinaryExpressionExp(ve, BinaryOperation::kEquals,
                              ConstantValueExp(bin("B"))),
          BinaryExpressionExp(ve, BinaryOperation::kEquals,
                              ConstantValueExp(ci("b"))));
  EXPECT_EQ(ts_flt.Filter(sc_flt, eq_pair).Rows(), 1000U);
  const Expression eq_pair_rev =
      And(BinaryExpressionExp(ve, BinaryOperation::kEquals,
                              ConstantValueExp(ci("b"))),
          BinaryExpressionExp(ve, BinaryOperation::kEquals,
                              ConstantValueExp(bin("B"))));
  EXPECT_EQ(ts_flt.Filter(sc_flt, eq_pair_rev).Rows(), 1000U);

  const Expression eq_contradict =
      And(BinaryExpressionExp(ve, BinaryOperation::kEquals,
                              ConstantValueExp(bin("A"))),
          BinaryExpressionExp(ve, BinaryOperation::kEquals,
                              ConstantValueExp(ci("b"))));
  EXPECT_EQ(ts_flt.Filter(sc_flt, eq_contradict).Rows(), 0U);

  const Expression in_cross = InExpressionExp(
      ve, {ConstantValueExp(bin("B")), ConstantValueExp(ci("b"))});
  EXPECT_NEAR(ts_flt.EstimateSelectivity(sc_flt, in_cross) * 4000.0, 2000.0,
              1.0);
  EXPECT_EQ(ts_flt.Filter(sc_flt, in_cross).Rows(), 2000U);

  const Expression in_intersect =
      And(InExpressionExp(ve, {ConstantValueExp(bin("B"))}),
          InExpressionExp(ve, {ConstantValueExp(ci("b"))}));
  EXPECT_EQ(ts_flt.Filter(sc_flt, in_intersect).Rows(), 1000U);

  const Expression or_rng =
      Or(rng, BinaryExpressionExp(ve, BinaryOperation::kEquals,
                                  ConstantValueExp(bin("C"))));
  EXPECT_GT(ts_flt.EstimateSelectivity(sc_flt, or_rng) * 4000.0, 2000.0);

  const Schema sc_2lo("t_2lo", {Column("id", ValueType::kInt64), v_col});
  const ColumnStats v_2lo = ColumnStats::FromRawParts(
      ValueType::kStruct, 4000, 0, 2, {}, {{bin("A"), 3900}}, {{bin("B"), 100}},
      {{bin("A"), 3900}, {bin("B"), 100}}, 0.0);
  TableStatistics ts_2lo(sc_2lo);
  ts_2lo.Assign(4000, {id_flt, v_2lo}, /*layout_generation=*/0,
                /*is_measured=*/true);

  const Expression ve2 = ColumnValueExp(ColumnName("t_2lo", "v"));
  const Expression two_lo =
      And(BinaryExpressionExp(ve2, BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(bin("B"))),
          BinaryExpressionExp(ve2, BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(ci("a"))));
  EXPECT_NEAR(ts_2lo.EstimateSelectivity(sc_2lo, two_lo) * 4000.0, 100.0, 1.0);
  EXPECT_EQ(ts_2lo.Filter(sc_2lo, two_lo).Rows(), 100U);
}

TEST(StatsV9CollectionTest,
     EstimateJoinMatchesUnionMaskOrderIndependentAndMixedFields) {
  const auto ci = [](const char* s) {
    return Value(s).WithCollation(
        static_cast<uint8_t>(Collation::kCaseInsensitive));
  };
  const auto bin_s = [](const char* s) {
    return Value::Struct({{"c", Value(s)}});
  };
  const auto ci_s = [&](const char* s) {
    return Value::Struct({{"c", ci(s)}});
  };

  const ColumnStats jm_bin = ColumnStats::FromRawParts(
      ValueType::kStruct, 2500, 0, 3, {}, {{bin_s("B"), 1000}},
      {{bin_s("c"), 500}},
      {{bin_s("B"), 1000}, {bin_s("b"), 1000}, {bin_s("c"), 500}}, 0.0);
  const ColumnStats jm_ci = ColumnStats::FromRawParts(
      ValueType::kStruct, 2500, 0, 2, {}, {{ci_s("B"), 100}},
      {{ci_s("c"), 2400}}, {{ci_s("B"), 100}, {ci_s("c"), 2400}}, 0.0);

  EXPECT_NEAR(jm_bin.EstimateJoinMatches(jm_ci), 1400000.0, 1e-3);
  EXPECT_NEAR(jm_ci.EstimateJoinMatches(jm_bin), 1400000.0, 1e-3);
  EXPECT_NEAR((2500.0 * 2500.0) - jm_bin.EstimateJoinMatches(jm_ci), 4850000.0,
              1e-3);
  EXPECT_NEAR((2500.0 * 2500.0) - jm_ci.EstimateJoinMatches(jm_bin), 4850000.0,
              1e-3);

  const auto mix_l = [&](const char* a, const char* b) {
    return Value::Struct({{"a", ci(a)}, {"b", Value(b)}});
  };
  const auto mix_r = [&](const char* a, const char* b) {
    return Value::Struct({{"a", Value(a)}, {"b", ci(b)}});
  };
  const ColumnStats m_left = ColumnStats::FromRawParts(
      ValueType::kStruct, 2500, 0, 3, {}, {{mix_l("B", "B"), 1000}},
      {{mix_l("c", "c"), 500}},
      {{mix_l("B", "B"), 1000},
       {mix_l("B", "b"), 1000},
       {mix_l("c", "c"), 500}},
      0.0);
  const ColumnStats m_right = ColumnStats::FromRawParts(
      ValueType::kStruct, 2500, 0, 3, {}, {{mix_r("B", "B"), 100}},
      {{mix_r("c", "c"), 2300}},
      {{mix_r("B", "B"), 100}, {mix_r("b", "B"), 100}, {mix_r("c", "c"), 2300}},
      0.0);

  // Both fields fold case-insensitively: (2000 * 200) + (500 * 2300) =
  // 1,550,000.
  EXPECT_NEAR(m_left.EstimateJoinMatches(m_right), 1550000.0, 1e-3);
  EXPECT_NEAR(m_right.EstimateJoinMatches(m_left), 1550000.0, 1e-3);
}

TEST(StatsV9CollectionTest, NonConstArrayExprStatsAndTypedEmptyArrayLiteral) {
  Column ci_c("c", ValueType::kVarChar);
  ci_c.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sc_expr("t_expr20", {Column("id", ValueType::kInt64), ci_c});
  const auto ci = [](const char* s) {
    return Value(s).WithCollation(
        static_cast<uint8_t>(Collation::kCaseInsensitive));
  };
  const Value arr_B = Value::Array({ci("B")}, "STRING");
  const Value arr_a = Value::Array({ci("a")}, "STRING");
  const ColumnStats arr_cs =
      ColumnStats::FromRawParts(ValueType::kArray, 20, 0, 2, {}, {{arr_a, 18}},
                                {{arr_B, 2}}, {{arr_a, 18}, {arr_B, 2}}, 0.0);
  const Expression c_col = ColumnValueExp(ColumnName("t_expr20", "c"));
  const Expression arr_lhs = ArrayExpressionExp({c_col}, "STRING");
  const std::optional<std::string> key =
      TableStatistics::CanonicalizeExpressionKey(sc_expr, arr_lhs);
  ASSERT_TRUE(key.has_value());
  ExpressionStats estats;
  estats.items.push_back(ExpressionStatItem{
      .expr_sql = "[c]", .canonical_key = *key, .stats = arr_cs});
  TableStatistics ts_expr(sc_expr);
  ts_expr.Assign(
      20, {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kVarChar)},
      /*layout_generation=*/0, /*is_measured=*/true);
  ts_expr.SetExtendedStats({ExtendedStatEntry{.user_declared = true,
                                              .stat_name = "s_arr20",
                                              .cols = {1},
                                              .payload = std::move(estats)}});
  const Expression arr_lit_a =
      ArrayExpressionExp({ConstantValueExp(Value("a"))}, "STRING");
  EXPECT_NEAR(ts_expr.EstimateSelectivity(
                  sc_expr, BinaryExpressionExp(
                               arr_lhs, BinaryOperation::kEquals, arr_lit_a)) *
                  20.0,
              18.0, 0.5);
  EXPECT_NEAR(ts_expr.EstimateSelectivity(
                  sc_expr, BinaryExpressionExp(
                               arr_lit_a, BinaryOperation::kEquals, arr_lhs)) *
                  20.0,
              18.0, 0.5);

  Column s_elem("", ValueType::kVarChar);
  Column a_col_def("a", ValueType::kArray);
  ASSERT_SUCCESS(a_col_def.SetNestedColumns({s_elem}));
  const Schema sc_ea("t_ea", {Column("id", ValueType::kInt64), a_col_def});
  const Value empty_s = Value::Array({}, "STRING");
  const Value x_s = Value::Array({Value("x")}, "STRING");
  const ColumnStats ea_cs = ColumnStats::FromRawParts(
      ValueType::kArray, 4000, 0, 2, {}, {{empty_s, 40}}, {{x_s, 3960}},
      {{empty_s, 40}, {x_s, 3960}}, 0.0);
  TableStatistics ts_ea(sc_ea);
  ts_ea.Assign(4000, {ColumnStats(ValueType::kInt64), ea_cs},
               /*layout_generation=*/0, /*is_measured=*/true);
  const Expression ea_col = ColumnValueExp(ColumnName("t_ea", "a"));
  EXPECT_NEAR(
      ts_ea.EstimateSelectivity(
          sc_ea, BinaryExpressionExp(ea_col, BinaryOperation::kEquals,
                                     ArrayExpressionExp({}, "STRING"))) *
          4000.0,
      40.0, 0.5);
}

TEST(StatsV9CollectionTest, NestedNaNEqualityEstimatesZero) {
  Column s_col("s", ValueType::kStruct);
  ASSERT_SUCCESS(s_col.SetNestedColumns(
      {Column("x", ValueType::kDouble), Column("y", ValueType::kInt64)}));
  const Schema sc("t_nan", {Column("id", ValueType::kInt64), s_col});
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const Value nan_s =
      Value::Struct({{"x", Value(nan)}, {"y", Value(int64_t{1})}});
  const Value one_s =
      Value::Struct({{"x", Value(1.0)}, {"y", Value(int64_t{1})}});
  const ColumnStats cs = ColumnStats::FromRawParts(
      ValueType::kStruct, 1000, 0, 2, {}, {{one_s, 500}}, {{nan_s, 500}},
      {{one_s, 500}, {nan_s, 500}}, 0.0);
  TableStatistics ts(sc);
  ts.Assign(1000, {ColumnStats(ValueType::kInt64), cs},
            /*layout_generation=*/0, /*is_measured=*/true);

  const Expression se = ColumnValueExp(ColumnName("t_nan", "s"));
  EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(
                       sc, BinaryExpressionExp(se, BinaryOperation::kEquals,
                                               ConstantValueExp(nan_s))),
                   0.0);
  EXPECT_EQ(ts.Filter(sc, BinaryExpressionExp(se, BinaryOperation::kEquals,
                                              ConstantValueExp(nan_s)))
                .Rows(),
            0U);
  EXPECT_NEAR(ts.EstimateSelectivity(
                  sc, InExpressionExp(se, {ConstantValueExp(nan_s),
                                           ConstantValueExp(one_s)})) *
                  1000.0,
              500.0, 0.5);
}

TEST(StatsV9CollectionTest,
     CrossCollationMixedOrderConjunctsDoNotFalseContradict) {
  const auto ci_str = [](const char* s) {
    return Value(s).WithCollation(
        static_cast<uint8_t>(Collation::kCaseInsensitive));
  };
  const auto struct1 = [](Value v) { return Value::Struct({{"c", v}}); };
  const auto struct2 = [](Value a, Value b) {
    return Value::Struct({{"c1", a}, {"c2", b}});
  };
  const auto arr1 = [](Value v) { return Value::Array({v}, "STRING"); };

  const ColumnStats id_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 4000, 0, 4000, {}, {{Value(int64_t{1}), 1}},
      {{Value(int64_t{4000}), 1}}, {}, 1.0);

  Column v_col("v", ValueType::kStruct);
  ASSERT_SUCCESS(v_col.SetNestedColumns({Column("c", ValueType::kVarChar)}));
  const Schema sc_struct("t_cx", {Column("id", ValueType::kInt64), v_col});
  const ColumnStats v_az = ColumnStats::FromRawParts(
      ValueType::kStruct, 4000, 0, 2, {}, {{struct1(Value("a")), 2000}},
      {{struct1(Value("z")), 2000}},
      {{struct1(Value("a")), 2000}, {struct1(Value("z")), 2000}}, 0.0);
  TableStatistics ts_az(sc_struct);
  ts_az.Assign(4000, {id_cs, v_az}, /*layout_generation=*/0,
               /*is_measured=*/true);
  const Expression ve = ColumnValueExp(ColumnName("t_cx", "v"));

  // CX1: byte lower + ci upper (inclusive).
  const Expression cx1 =
      And(BinaryExpressionExp(ve, BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(struct1(Value("B")))),
          BinaryExpressionExp(ve, BinaryOperation::kLessThanEquals,
                              ConstantValueExp(struct1(ci_str("a")))));
  EXPECT_NEAR(ts_az.EstimateSelectivity(sc_struct, cx1) * 4000.0, 2000.0, 1.0);

  // CX2: byte lower (strict) + ci upper (inclusive).
  const Expression cx2 =
      And(BinaryExpressionExp(ve, BinaryOperation::kGreaterThan,
                              ConstantValueExp(struct1(Value("B")))),
          BinaryExpressionExp(ve, BinaryOperation::kLessThanEquals,
                              ConstantValueExp(struct1(ci_str("a")))));
  EXPECT_NEAR(ts_az.EstimateSelectivity(sc_struct, cx2) * 4000.0, 2000.0, 1.0);

  // CX3 & CX4: ci lower + byte upper (inclusive and strict).
  const ColumnStats v_bz = ColumnStats::FromRawParts(
      ValueType::kStruct, 4000, 0, 2, {}, {{struct1(Value("B")), 2000}},
      {{struct1(Value("z")), 2000}},
      {{struct1(Value("B")), 2000}, {struct1(Value("z")), 2000}}, 0.0);
  TableStatistics ts_bz(sc_struct);
  ts_bz.Assign(4000, {id_cs, v_bz}, /*layout_generation=*/0,
               /*is_measured=*/true);
  const Expression cx3 =
      And(BinaryExpressionExp(ve, BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(struct1(ci_str("b")))),
          BinaryExpressionExp(ve, BinaryOperation::kLessThanEquals,
                              ConstantValueExp(struct1(Value("a")))));
  EXPECT_NEAR(ts_bz.EstimateSelectivity(sc_struct, cx3) * 4000.0, 2000.0, 1.0);
  const Expression cx4 =
      And(BinaryExpressionExp(ve, BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(struct1(ci_str("b")))),
          BinaryExpressionExp(ve, BinaryOperation::kLessThan,
                              ConstantValueExp(struct1(Value("a")))));
  EXPECT_NEAR(ts_bz.EstimateSelectivity(sc_struct, cx4) * 4000.0, 2000.0, 1.0);

  // CX_ARR: ARRAY version with byte lower + ci upper.
  Column a_col("a", ValueType::kArray);
  ASSERT_SUCCESS(a_col.SetNestedColumns({Column("", ValueType::kVarChar)}));
  const Schema sc_arr("t_cx_arr", {Column("id", ValueType::kInt64), a_col});
  const ColumnStats a_az = ColumnStats::FromRawParts(
      ValueType::kArray, 4000, 0, 2, {}, {{arr1(Value("a")), 2000}},
      {{arr1(Value("z")), 2000}},
      {{arr1(Value("a")), 2000}, {arr1(Value("z")), 2000}}, 0.0);
  TableStatistics ts_arr(sc_arr);
  ts_arr.Assign(4000, {id_cs, a_az}, /*layout_generation=*/0,
                /*is_measured=*/true);
  const Expression ae = ColumnValueExp(ColumnName("t_cx_arr", "a"));
  const Expression cx_arr =
      And(BinaryExpressionExp(ae, BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(arr1(Value("B")))),
          BinaryExpressionExp(ae, BinaryOperation::kLessThanEquals,
                              ConstantValueExp(arr1(ci_str("a")))));
  EXPECT_NEAR(ts_arr.EstimateSelectivity(sc_arr, cx_arr) * 4000.0, 2000.0, 1.0);

  // CX_2CROSS: two cross bounds with different per-position collation layouts.
  Column v2_col("v", ValueType::kStruct);
  ASSERT_SUCCESS(v2_col.SetNestedColumns(
      {Column("c1", ValueType::kVarChar), Column("c2", ValueType::kVarChar)}));
  const Schema sc_2x("t_cx_2x", {Column("id", ValueType::kInt64), v2_col});
  const ColumnStats v2_cs =
      ColumnStats::FromRawParts(ValueType::kStruct, 4000, 0, 2, {},
                                {{struct2(Value("B"), Value("B")), 2000}},
                                {{struct2(Value("z"), Value("z")), 2000}},
                                {{struct2(Value("B"), Value("B")), 2000},
                                 {struct2(Value("z"), Value("z")), 2000}},
                                0.0);
  TableStatistics ts_2x(sc_2x);
  ts_2x.Assign(4000, {id_cs, v2_cs}, /*layout_generation=*/0,
               /*is_measured=*/true);
  const Expression ve2 = ColumnValueExp(ColumnName("t_cx_2x", "v"));
  const Expression cx_2cross = And(
      BinaryExpressionExp(ve2, BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(struct2(ci_str("b"), Value("A")))),
      BinaryExpressionExp(ve2, BinaryOperation::kLessThanEquals,
                          ConstantValueExp(struct2(Value("a"), ci_str("z")))));
  EXPECT_NEAR(ts_2x.EstimateSelectivity(sc_2x, cx_2cross) * 4000.0, 2000.0,
              1.0);

  // True contradictions with identical nested collation layouts still return 0.
  const Expression true_contra_ci =
      And(BinaryExpressionExp(ve, BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(struct1(ci_str("z")))),
          BinaryExpressionExp(ve, BinaryOperation::kLessThanEquals,
                              ConstantValueExp(struct1(ci_str("a")))));
  EXPECT_DOUBLE_EQ(ts_az.EstimateSelectivity(sc_struct, true_contra_ci), 0.0);
  const Expression true_contra_strict =
      And(BinaryExpressionExp(ve, BinaryOperation::kGreaterThan,
                              ConstantValueExp(struct1(ci_str("a")))),
          BinaryExpressionExp(ve, BinaryOperation::kLessThanEquals,
                              ConstantValueExp(struct1(ci_str("a")))));
  EXPECT_DOUBLE_EQ(ts_az.EstimateSelectivity(sc_struct, true_contra_strict),
                   0.0);
  const Expression true_contra_2x = And(
      BinaryExpressionExp(ve2, BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(struct2(ci_str("z"), Value("A")))),
      BinaryExpressionExp(ve2, BinaryOperation::kLessThanEquals,
                          ConstantValueExp(struct2(ci_str("a"), Value("B")))));
  EXPECT_DOUBLE_EQ(ts_2x.EstimateSelectivity(sc_2x, true_contra_2x), 0.0);
}

TEST(StatsV9CollectionTest,
     NestedNaNStructAndArraySelectivityColumnAndExprStats) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const Value nan_s = Value::Struct({{"f", Value(nan)}, {"c", Value("B")}});
  const Value one_s = Value::Struct({{"f", Value(1.0)}, {"c", Value("B")}});
  const Value nan_a = Value::Array({Value(nan)}, "DOUBLE");
  const Value one_a = Value::Array({Value(1.0)}, "DOUBLE");

  auto check_all_ops = [&](const TableStatistics& ts, const Schema& sc,
                           const Expression& lhs, const Value& nan_val,
                           const Value& one_val) {
    EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(
                         sc, BinaryExpressionExp(lhs, BinaryOperation::kEquals,
                                                 ConstantValueExp(nan_val))),
                     0.0);
    EXPECT_NEAR(ts.EstimateSelectivity(
                    sc, BinaryExpressionExp(lhs, BinaryOperation::kNotEquals,
                                            ConstantValueExp(nan_val))) *
                    1000.0,
                900.0, 0.5);
    EXPECT_NEAR(
        ts.EstimateSelectivity(
            sc, BinaryExpressionExp(lhs, BinaryOperation::kIsNotDistinctFrom,
                                    ConstantValueExp(nan_val))) *
            1000.0,
        600.0, 0.5);
    EXPECT_NEAR(
        ts.EstimateSelectivity(
            sc, BinaryExpressionExp(ConstantValueExp(nan_val),
                                    BinaryOperation::kIsNotDistinctFrom, lhs)) *
            1000.0,
        600.0, 0.5);
    EXPECT_NEAR(
        ts.EstimateSelectivity(
            sc, BinaryExpressionExp(lhs, BinaryOperation::kIsDistinctFrom,
                                    ConstantValueExp(nan_val))) *
            1000.0,
        400.0, 0.5);
    EXPECT_NEAR(
        ts.EstimateSelectivity(
            sc, BinaryExpressionExp(ConstantValueExp(nan_val),
                                    BinaryOperation::kIsDistinctFrom, lhs)) *
            1000.0,
        400.0, 0.5);
    EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(
                         sc, InExpressionExp(lhs, {ConstantValueExp(nan_val)})),
                     0.0);
    EXPECT_NEAR(ts.EstimateSelectivity(
                    sc, InExpressionExp(lhs, {ConstantValueExp(nan_val),
                                              ConstantValueExp(one_val)})) *
                    1000.0,
                300.0, 0.5);
  };

  Column s_col("s", ValueType::kStruct);
  ASSERT_SUCCESS(s_col.SetNestedColumns(
      {Column("f", ValueType::kDouble), Column("c", ValueType::kVarChar)}));
  Column a_col("a", ValueType::kArray);
  ASSERT_SUCCESS(a_col.SetNestedColumns({Column("", ValueType::kDouble)}));
  const Schema sc_col("t_nan_col",
                      {Column("id", ValueType::kInt64), s_col, a_col});
  const ColumnStats s_cs = ColumnStats::FromRawParts(
      ValueType::kStruct, 900, 100, 2, {}, {{one_s, 300}}, {{nan_s, 600}},
      {{one_s, 300}, {nan_s, 600}}, 0.0);
  const ColumnStats a_cs = ColumnStats::FromRawParts(
      ValueType::kArray, 900, 100, 2, {}, {{one_a, 300}}, {{nan_a, 600}},
      {{one_a, 300}, {nan_a, 600}}, 0.0);
  TableStatistics ts_col(sc_col);
  ts_col.Assign(1000, {ColumnStats(ValueType::kInt64), s_cs, a_cs},
                /*layout_generation=*/0, /*is_measured=*/true);
  check_all_ops(ts_col, sc_col, ColumnValueExp(ColumnName("t_nan_col", "s")),
                nan_s, one_s);
  check_all_ops(ts_col, sc_col, ColumnValueExp(ColumnName("t_nan_col", "a")),
                nan_a, one_a);

  const Schema sc_expr("t_nan_expr", {Column("id", ValueType::kInt64),
                                      Column("f", ValueType::kDouble),
                                      Column("c", ValueType::kVarChar)});
  const Expression f_col = ColumnValueExp(ColumnName("t_nan_expr", "f"));
  const Expression c_col = ColumnValueExp(ColumnName("t_nan_expr", "c"));
  const Expression struct_expr =
      FunctionCallExp("__struct_json__", {ConstantValueExp(Value("f")), f_col,
                                          ConstantValueExp(Value(int64_t{1})),
                                          ConstantValueExp(Value("c")), c_col,
                                          ConstantValueExp(Value(int64_t{1}))});
  const Expression arr_expr = ArrayExpressionExp({f_col}, "DOUBLE");
  const auto struct_key =
      TableStatistics::CanonicalizeExpressionKey(sc_expr, struct_expr);
  const auto arr_key =
      TableStatistics::CanonicalizeExpressionKey(sc_expr, arr_expr);
  ASSERT_TRUE(struct_key.has_value());
  ASSERT_TRUE(arr_key.has_value());
  ExpressionStats s_estats;
  s_estats.items.push_back(ExpressionStatItem{
      .expr_sql = "STRUCT(f, c)", .canonical_key = *struct_key, .stats = s_cs});
  ExpressionStats a_estats;
  a_estats.items.push_back(ExpressionStatItem{
      .expr_sql = "[f]", .canonical_key = *arr_key, .stats = a_cs});
  TableStatistics ts_expr(sc_expr);
  ts_expr.Assign(
      1000,
      {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kDouble),
       ColumnStats(ValueType::kVarChar)},
      /*layout_generation=*/0, /*is_measured=*/true);
  ts_expr.SetExtendedStats({ExtendedStatEntry{.user_declared = true,
                                              .stat_name = "s_nan_struct",
                                              .cols = {1, 2},
                                              .payload = std::move(s_estats)},
                            ExtendedStatEntry{.user_declared = true,
                                              .stat_name = "s_nan_arr",
                                              .cols = {1},
                                              .payload = std::move(a_estats)}});
  check_all_ops(ts_expr, sc_expr, struct_expr, nan_s, one_s);
  check_all_ops(ts_expr, sc_expr, arr_expr, nan_a, one_a);
}

TEST(StatsV9CollectionTest,
     CrossCollationNeqBoundsUseIndependentScalingWhenLayoutsMismatch) {
  const auto ci_str = [](const char* s) {
    return Value(s).WithCollation(
        static_cast<uint8_t>(Collation::kCaseInsensitive));
  };
  const auto struct1 = [](Value v) { return Value::Struct({{"c", v}}); };
  const auto arr1 = [](Value v) { return Value::Array({v}, "STRING"); };

  auto check_scale = [&](size_t per_val) {
    const size_t total = per_val * 3;
    const ColumnStats id_cs = ColumnStats::FromRawParts(
        ValueType::kInt64, total, 0, total, {}, {{Value(int64_t{1}), 1}},
        {{Value(static_cast<int64_t>(total)), 1}}, {}, 1.0);

    Column s_col("v", ValueType::kStruct);
    ASSERT_SUCCESS(s_col.SetNestedColumns({Column("c", ValueType::kVarChar)}));
    const Schema sc_struct("t_neq_cx",
                           {Column("id", ValueType::kInt64), s_col});
    const ColumnStats s_cs = ColumnStats::FromRawParts(
        ValueType::kStruct, total, 0, 3, {}, {{struct1(Value("A")), per_val}},
        {{struct1(Value("a")), per_val}},
        {{struct1(Value("A")), per_val},
         {struct1(Value("B")), per_val},
         {struct1(Value("a")), per_val}},
        0.0);
    TableStatistics ts_struct(sc_struct);
    ts_struct.Assign(total, {id_cs, s_cs}, /*layout_generation=*/0,
                     /*is_measured=*/true);
    const Expression ve = ColumnValueExp(ColumnName("t_neq_cx", "v"));

    const Expression s_mismatch =
        And(BinaryExpressionExp(ve, BinaryOperation::kLessThanEquals,
                                ConstantValueExp(struct1(Value("B")))),
            BinaryExpressionExp(ve, BinaryOperation::kNotEquals,
                                ConstantValueExp(struct1(ci_str("a")))));
    const double s_est = ts_struct.EstimateSelectivity(sc_struct, s_mismatch) *
                         static_cast<double>(total);
    EXPECT_GE(s_est, static_cast<double>(per_val) * 0.5);
    EXPECT_LE(s_est, static_cast<double>(per_val) * 2.0);

    // Matching nested collation layouts keep exact direct subtraction.
    const Expression s_match =
        And(BinaryExpressionExp(ve, BinaryOperation::kLessThanEquals,
                                ConstantValueExp(struct1(Value("B")))),
            BinaryExpressionExp(ve, BinaryOperation::kNotEquals,
                                ConstantValueExp(struct1(Value("A")))));
    EXPECT_NEAR(ts_struct.EstimateSelectivity(sc_struct, s_match) *
                    static_cast<double>(total),
                static_cast<double>(per_val), 1.0);

    // Plain neq_vals against a cross-collation range bound also scales.
    const Expression s_cross_bound =
        And(BinaryExpressionExp(ve, BinaryOperation::kLessThanEquals,
                                ConstantValueExp(struct1(ci_str("b")))),
            BinaryExpressionExp(ve, BinaryOperation::kNotEquals,
                                ConstantValueExp(struct1(Value("A")))));
    const double s_cross_est =
        ts_struct.EstimateSelectivity(sc_struct, s_cross_bound) *
        static_cast<double>(total);
    EXPECT_GE(s_cross_est, static_cast<double>(per_val) * 0.5);
    EXPECT_LE(s_cross_est, static_cast<double>(per_val) * 2.5);

    Column a_col("a", ValueType::kArray);
    ASSERT_SUCCESS(a_col.SetNestedColumns({Column("", ValueType::kVarChar)}));
    const Schema sc_arr("t_neq_cx_arr",
                        {Column("id", ValueType::kInt64), a_col});
    const ColumnStats a_cs = ColumnStats::FromRawParts(
        ValueType::kArray, total, 0, 3, {}, {{arr1(Value("A")), per_val}},
        {{arr1(Value("a")), per_val}},
        {{arr1(Value("A")), per_val},
         {arr1(Value("B")), per_val},
         {arr1(Value("a")), per_val}},
        0.0);
    TableStatistics ts_arr(sc_arr);
    ts_arr.Assign(total, {id_cs, a_cs}, /*layout_generation=*/0,
                  /*is_measured=*/true);
    const Expression ae = ColumnValueExp(ColumnName("t_neq_cx_arr", "a"));

    const Expression a_mismatch =
        And(BinaryExpressionExp(ae, BinaryOperation::kLessThanEquals,
                                ConstantValueExp(arr1(Value("B")))),
            BinaryExpressionExp(ae, BinaryOperation::kNotEquals,
                                ConstantValueExp(arr1(ci_str("a")))));
    const double a_est = ts_arr.EstimateSelectivity(sc_arr, a_mismatch) *
                         static_cast<double>(total);
    EXPECT_GE(a_est, static_cast<double>(per_val) * 0.5);
    EXPECT_LE(a_est, static_cast<double>(per_val) * 2.0);

    const Expression a_match =
        And(BinaryExpressionExp(ae, BinaryOperation::kLessThanEquals,
                                ConstantValueExp(arr1(Value("B")))),
            BinaryExpressionExp(ae, BinaryOperation::kNotEquals,
                                ConstantValueExp(arr1(Value("A")))));
    EXPECT_NEAR(ts_arr.EstimateSelectivity(sc_arr, a_match) *
                    static_cast<double>(total),
                static_cast<double>(per_val), 1.0);
  };

  check_scale(1000);
  check_scale(10000);

  // Exact subtraction runs before independent mismatch scaling.
  const ColumnStats id4 = ColumnStats::FromRawParts(
      ValueType::kInt64, 4000, 0, 4000, {}, {{Value(int64_t{1}), 1}},
      {{Value(int64_t{4000}), 1}}, {}, 1.0);
  Column s_col("v", ValueType::kStruct);
  ASSERT_SUCCESS(s_col.SetNestedColumns({Column("c", ValueType::kVarChar)}));
  const Schema sc4("t_neq_mix", {Column("id", ValueType::kInt64), s_col});
  const ColumnStats s4 = ColumnStats::FromRawParts(
      ValueType::kStruct, 4000, 0, 4, {}, {{struct1(Value("A")), 1000}},
      {{struct1(Value("a")), 1000}},
      {{struct1(Value("A")), 1000},
       {struct1(Value("B")), 1000},
       {struct1(Value("C")), 1000},
       {struct1(Value("a")), 1000}},
      0.0);
  TableStatistics ts4(sc4);
  ts4.Assign(4000, {id4, s4}, /*layout_generation=*/0, /*is_measured=*/true);
  const Expression ve4 = ColumnValueExp(ColumnName("t_neq_mix", "v"));
  const Expression mixed =
      And(And(BinaryExpressionExp(ve4, BinaryOperation::kLessThanEquals,
                                  ConstantValueExp(struct1(Value("C")))),
              BinaryExpressionExp(ve4, BinaryOperation::kNotEquals,
                                  ConstantValueExp(struct1(Value("C"))))),
          BinaryExpressionExp(ve4, BinaryOperation::kNotEquals,
                              ConstantValueExp(struct1(ci_str("a")))));
  EXPECT_NEAR(ts4.EstimateSelectivity(sc4, mixed) * 4000.0, 1000.0, 1.0);
}

TEST(StatsV9CollectionTest,
     MultiNotEqualsNaNAndNestedNaNConjunctsExcludeNulls) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const Value nan_sb = Value::Struct({{"f", Value(nan)}, {"c", Value("B")}});
  const Value nan_sc = Value::Struct({{"f", Value(nan)}, {"c", Value("C")}});
  const Value one_sb = Value::Struct({{"f", Value(1.0)}, {"c", Value("B")}});
  const Value nan_a1 = Value::Array({Value(nan), Value(1.0)}, "DOUBLE");
  const Value nan_a2 = Value::Array({Value(nan), Value(2.0)}, "DOUBLE");
  const Value null_val;

  Column s_col("s", ValueType::kStruct);
  ASSERT_SUCCESS(s_col.SetNestedColumns(
      {Column("f", ValueType::kDouble), Column("c", ValueType::kVarChar)}));
  Column a_col("a", ValueType::kArray);
  ASSERT_SUCCESS(a_col.SetNestedColumns({Column("", ValueType::kDouble)}));
  const Schema sc("t_nan_conj", {Column("id", ValueType::kInt64), s_col, a_col,
                                 Column("f", ValueType::kDouble)});
  const Expression se = ColumnValueExp(ColumnName("t_nan_conj", "s"));
  const Expression ae = ColumnValueExp(ColumnName("t_nan_conj", "a"));
  const Expression fe = ColumnValueExp(ColumnName("t_nan_conj", "f"));

  for (const size_t nn : {size_t{10}, size_t{500}, size_t{0}, size_t{1000}}) {
    const size_t total = 1000;
    const size_t nulls = total - nn;
    const ColumnStats id_cs = ColumnStats::FromRawParts(
        ValueType::kInt64, total, 0, total, {}, {{Value(int64_t{1}), 1}},
        {{Value(static_cast<int64_t>(total)), 1}}, {}, 1.0);
    const ColumnStats s_cs =
        nn == 0 ? ColumnStats::FromRawParts(ValueType::kStruct, 0, nulls, 0, {},
                                            {}, {}, {}, 0.0)
                : ColumnStats::FromRawParts(ValueType::kStruct, nn, nulls, 1,
                                            {}, {{nan_sb, nn}}, {{nan_sb, nn}},
                                            {{nan_sb, nn}}, 0.0);
    const ColumnStats a_cs =
        nn == 0 ? ColumnStats::FromRawParts(ValueType::kArray, 0, nulls, 0, {},
                                            {}, {}, {}, 0.0)
                : ColumnStats::FromRawParts(ValueType::kArray, nn, nulls, 1, {},
                                            {{nan_a1, nn}}, {{nan_a1, nn}},
                                            {{nan_a1, nn}}, 0.0);
    const ColumnStats f_cs =
        nn == 0 ? ColumnStats::FromRawParts(ValueType::kDouble, 0, nulls, 0, {},
                                            {}, {}, {}, 0.0)
                : ColumnStats::FromRawParts(
                      ValueType::kDouble, nn, nulls, 1, {}, {{Value(nan), nn}},
                      {{Value(nan), nn}}, {{Value(nan), nn}}, 0.0);
    TableStatistics ts(sc);
    ts.Assign(total, {id_cs, s_cs, a_cs, f_cs}, /*layout_generation=*/0,
              /*is_measured=*/true);

    const Expression multi_s =
        And(BinaryExpressionExp(se, BinaryOperation::kNotEquals,
                                ConstantValueExp(nan_sb)),
            BinaryExpressionExp(se, BinaryOperation::kNotEquals,
                                ConstantValueExp(nan_sc)));
    EXPECT_NEAR(ts.EstimateSelectivity(sc, multi_s) * total,
                static_cast<double>(nn), 0.5);

    const Expression multi_a =
        And(BinaryExpressionExp(ae, BinaryOperation::kNotEquals,
                                ConstantValueExp(nan_a1)),
            BinaryExpressionExp(ae, BinaryOperation::kNotEquals,
                                ConstantValueExp(nan_a2)));
    EXPECT_NEAR(ts.EstimateSelectivity(sc, multi_a) * total,
                static_cast<double>(nn), 0.5);

    // Distinct stringified forms keep both scalar != NaN atoms in the conjunct.
    const Expression multi_f =
        And(BinaryExpressionExp(fe, BinaryOperation::kNotEquals,
                                ConstantValueExp(Value(nan))),
            BinaryExpressionExp(ConstantValueExp(Value(nan)),
                                BinaryOperation::kNotEquals, fe));
    EXPECT_NEAR(ts.EstimateSelectivity(sc, multi_f) * total,
                static_cast<double>(nn), 0.5);

    // != NULL inside a conjunct stays 0.0.
    const Expression with_null =
        And(BinaryExpressionExp(se, BinaryOperation::kNotEquals,
                                ConstantValueExp(nan_sb)),
            BinaryExpressionExp(se, BinaryOperation::kNotEquals,
                                ConstantValueExp(null_val)));
    EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(sc, with_null), 0.0);

    // NOT IN (nested NaN) excludes NULLs; IN (nested NaN) is 0.0.
    const Expression in_nan = InExpressionExp(se, {ConstantValueExp(nan_sb)});
    EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(sc, in_nan), 0.0);
    EXPECT_NEAR(ts.EstimateSelectivity(
                    sc, UnaryExpressionExp(in_nan, UnaryOperation::kNot)) *
                    total,
                static_cast<double>(nn), 0.5);

    // Mixed nested NaN + non-NaN literal IN/NOT IN.
    const Expression in_mix = InExpressionExp(
        se, {ConstantValueExp(nan_sb), ConstantValueExp(one_sb)});
    EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(sc, in_mix),
                     nn == 0 ? 0.0 : (1.0 / static_cast<double>(total)));
    EXPECT_DOUBLE_EQ(
        ts.EstimateSelectivity(
            sc, UnaryExpressionExp(
                    InExpressionExp(se, {ConstantValueExp(nan_sb),
                                         ConstantValueExp(null_val)}),
                    UnaryOperation::kNot)),
        0.0);
  }
}

TEST(StatsV9CollectionTest,
     CanonicalArrayElementTypeHashesMatchAcrossStructAndNestedTypes) {
  const Value s1 =
      Value::Struct({{"x", Value(int64_t{1})}, {"y", Value(int64_t{2})}});
  const Value s2 =
      Value::Struct({{"p", Value(int64_t{1})}, {"q", Value(int64_t{2})}});
  const Value a_xy = Value::Array({s1}, "STRUCT<x INT64, y INT64>");
  const Value a_pq = Value::Array({s2}, "STRUCT<p INT64, q INT64>");
  const Value a_bare = Value::Array({s1}, "STRUCT");
  const Value nested_xy =
      Value::Array({a_xy}, "ARRAY<STRUCT<x INT64, y INT64>>");
  const Value nested_pq =
      Value::Array({a_pq}, "ARRAY<STRUCT<p INT64, q INT64>>");

  EXPECT_EQ(a_xy.ArrayElementSqlType(), "STRUCT<x INT64, y INT64>");
  EXPECT_EQ(CanonicalArrayElementType(a_xy.ArrayElementSqlType()), "STRUCT");
  EXPECT_EQ(CanonicalArrayElementType(nested_xy.ArrayElementSqlType()),
            "ARRAY<STRUCT>");
  EXPECT_EQ(StatsHashValueV9(a_xy, 0, kMcvHashSeed),
            StatsHashValueV9(a_pq, 0, kMcvHashSeed));
  EXPECT_EQ(StatsHashValueV9(a_xy, 0, kMcvHashSeed),
            StatsHashValueV9(a_bare, 0, kMcvHashSeed));
  EXPECT_EQ(StatsHashValueV9(nested_xy, 0, kMcvHashSeed),
            StatsHashValueV9(nested_pq, 0, kMcvHashSeed));

  const Schema sc("t_arr_struct_case", {Column("k", ValueType::kInt64)});
  const Expression k_col = ColumnValueExp(ColumnName("t_arr_struct_case", "k"));
  const Expression when_cond = BinaryExpressionExp(
      k_col, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0})));
  const Expression case_expr = CaseExpressionExp(
      {{when_cond, ArrayExpressionExp({ConstantValueExp(s1)},
                                      "STRUCT<x INT64, y INT64>")}},
      ArrayExpressionExp({ConstantValueExp(s2)}, "STRUCT<p INT64, q INT64>"));
  const std::optional<std::string> expr_key =
      TableStatistics::CanonicalizeExpressionKey(sc, case_expr);
  ASSERT_TRUE(expr_key.has_value());

  const std::string path = "arr_struct_case_stats_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 0; i < 100; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i % 2)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  AnalyzeOptions opts;
  opts.ext_stats_defs.push_back(ExtendedStatDefinition{
      .stat_name = "st_case_arr_struct",
      .table_canonical = "t_arr_struct_case",
      .kinds_mask = kExtStatKindAll,
      .col_names = {},
      .expr_defs = {ExpressionStatDef{
          .expr_sql = "CASE WHEN k = 0 THEN ARRAY<STRUCT<x INT64, y "
                      "INT64>>[STRUCT(1, 2)] ELSE [STRUCT(1 AS p, 2 AS q)] END",
          .canonical_key = *expr_key,
          .ref_cols = {"k"},
          .compiled_expr = case_expr}}});

  TransactionContext ctx = db->BeginContext();
  ASSERT_SUCCESS(db->RefreshStatistics(ctx, "t_arr_struct_case", opts));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                        db->GetStatistics(ctx, "t_arr_struct_case"));
  const ColumnStats* es = st.FindExpressionStats(sc, case_expr);
  ASSERT_NE(es, nullptr);
  EXPECT_EQ(es->Distinct(), 1U);
  const std::array<Expression, 1> grp = {case_expr};
  EXPECT_NEAR(st.EstimateDistinctExprs(sc, grp), 1.0, 0.01);
}

TEST(StatsV9CollectionTest,
     EstimateDistinctRowsUsesOriginSamplesCardenasAndTransitiveFds) {
  const Schema sc_a(
      "a", {Column("a1", ValueType::kInt64), Column("a2", ValueType::kInt64),
            Column("a3", ValueType::kInt64)});
  const Schema sc_b(
      "b", {Column("b1", ValueType::kInt64), Column("b2", ValueType::kInt64)});
  const Schema sc_c("c", {Column("c1", ValueType::kInt64)});
  std::vector<Row> rows_a;
  rows_a.reserve(100);
  for (int64_t i = 0; i < 100; ++i) {
    rows_a.emplace_back(
        std::vector<Value>{Value(i % 10), Value(i % 20), Value(i / 5)});
  }
  std::vector<Row> rows_b;
  rows_b.reserve(12);
  for (int64_t i = 0; i < 12; ++i) {
    rows_b.emplace_back(std::vector<Value>{Value(int64_t{1}), Value(i)});
  }
  TableStatistics ta(sc_a);
  ta.Assign(100,
            {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 10, {}, {},
                                       {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 20, {}, {},
                                       {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 20, {}, {},
                                       {}, {}, 0.0)},
            1, true);
  ta.SetRowSampleForTesting(rows_a);
  TableStatistics tb(sc_b);
  // Stale per-column NDV=6 on b1 while the exact sample only holds 1 distinct
  // value (models a correlated filter like d_month_seq -> d_year).
  tb.Assign(12,
            {ColumnStats::FromRawParts(ValueType::kInt64, 12, 0, 6, {}, {}, {},
                                       {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 12, 0, 12, {}, {}, {},
                                       {}, 0.0)},
            1, true);
  tb.SetRowSampleForTesting(rows_b);
  TableStatistics tc(sc_c);
  tc.Assign(10,
            {ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {}, {}, {},
                                       {}, 0.0)},
            1, true);

  std::vector<ColumnStats> la{ta.Column(0), ta.Column(1), ta.Column(2)};
  std::vector<ColumnStats> rb{tb.Column(0), tb.Column(1)};
  TableStatistics::AssignDisjointOrigins(ta, &la, false, tb, &rb, false);
  std::vector<ColumnStats> ab_cols;
  ab_cols.reserve(5);
  ab_cols.insert(ab_cols.end(), la.begin(), la.end());
  ab_cols.insert(ab_cols.end(), rb.begin(), rb.end());
  TableStatistics tab(sc_a + sc_b);
  tab.Assign(10000, ab_cols, 0, true);
  std::vector<ColumnStats> rc{tc.Column(0)};
  TableStatistics::AssignDisjointOrigins(tab, &ab_cols, false, tc, &rc, false);
  std::vector<ColumnStats> abc_cols;
  abc_cols.reserve(6);
  abc_cols.insert(abc_cols.end(), ab_cols.begin(), ab_cols.end());
  abc_cols.insert(abc_cols.end(), rc.begin(), rc.end());
  TableStatistics tabc(sc_a + sc_b + sc_c);
  tabc.Assign(10000, abc_cols, 0, true);

  const double ndv_a = tabc.EstimateDistinctRows({0, 1, 2});
  const double ndv_ab1 = tabc.EstimateDistinctRows({0, 1, 2, 3});
  const double ndv_abc = tabc.EstimateDistinctRows({0, 1, 2, 3, 4, 5});

  EXPECT_NEAR(ndv_a, 100.0, 1.0);
  EXPECT_NEAR(ndv_ab1, 100.0, 1.0);
  // Domain = 100 * 12 * 10 = 12,000 over N = 10,000 => ~6,784 via Cardenas
  // (global 0.5^k exponential backoff would collapse this to ~680).
  EXPECT_GT(ndv_abc, 6000.0);
  EXPECT_LT(ndv_abc, 7500.0);

  // Post-join Filter touching origin `b` clears only `b`'s origin sample.
  const TableStatistics filtered =
      tabc.Filter(sc_a + sc_b + sc_c,
                  BinaryExpressionExp(ColumnValueExp(ColumnName("b", "b2")),
                                      BinaryOperation::kEquals,
                                      ConstantValueExp(Value(int64_t{3}))));
  EXPECT_NE(filtered.Column(0).OriginSample(), nullptr);
  EXPECT_EQ(filtered.Column(3).OriginSample(), nullptr);

  // UntransformedPrior clears lineage metadata.
  const ColumnStats prior = tabc.Column(0).UntransformedPrior();
  EXPECT_EQ(prior.OriginGroup(), 0U);
  EXPECT_EQ(prior.OriginSample(), nullptr);

  // Synthesized group-0 columns on an already-joined side stay in group 0.
  std::vector<ColumnStats> mixed_l{tabc.Column(0), prior};
  std::vector<ColumnStats> plain_r{tabc.Column(0).UntransformedPrior()};
  TableStatistics::AssignDisjointOrigins(tabc, &mixed_l, false, ta, &plain_r,
                                         false);
  EXPECT_NE(mixed_l[0].OriginGroup(), 0U);
  EXPECT_EQ(mixed_l[1].OriginGroup(), 0U);
  EXPECT_EQ(mixed_l[1].OriginSample(), nullptr);
  EXPECT_NE(plain_r[0].OriginGroup(), 0U);

  // Transitive FD closure: 0 -> 1 and 1 -> 2 collapses {0, 2} to {0}.
  TableStatistics tfd(sc_a);
  tfd.Assign(100000,
             {ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 50, {},
                                        {}, {}, {}, 0.0),
              ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 50, {},
                                        {}, {}, {}, 0.0),
              ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 50, {},
                                        {}, {}, {}, 0.0)},
             0, true);
  tfd.SetFunctionalDepsForTesting({{{0}, 1, 1.0}, {{1}, 2, 1.0}});
  EXPECT_NEAR(tfd.EstimateDistinctRows({0, 2}), 50.0, 1.0);
}

TEST(StatsV9CollectionTest, EstimateDistinctRowsUsesCompositeIndexPrefixNdv) {
  const Schema sc("pfx_ndv", {Column("a", ValueType::kInt64),
                              Column("b", ValueType::kInt64),
                              Column("c", ValueType::kInt64)});
  TableStatistics ts(sc);
  ts.Assign(10000,
            {ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 100, {}, {},
                                       {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 100, {}, {},
                                       {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 10, {}, {},
                                       {}, {}, 0.0)},
            1, true);
  IndexStats idx_ab{
      .index_name = "idx_ab",
      .kind = IndexStatKind::kLsm,
      .root_pid = 7,
      .prefix_ndv = {100, 150},
      .key_cols = {0, 1},
  };
  IndexStats idx_ab_no_cols = idx_ab;
  idx_ab_no_cols.key_cols.clear();
  EXPECT_EQ(idx_ab, idx_ab_no_cols);

  ts.SetIndexStats({idx_ab});

  EXPECT_DOUBLE_EQ(ts.EstimateDistinctRows({0, 1}), 150.0);
  EXPECT_DOUBLE_EQ(ts.EstimateDistinctRows({1, 0}), 150.0);
  EXPECT_NEAR(ts.EstimateDistinctRows({1, 2}), 100.0 * std::sqrt(10.0), 1e-6);
  EXPECT_NEAR(ts.EstimateDistinctRows({0, 1, 2}), 150.0 * std::sqrt(10.0),
              1e-6);

  // User-declared MultiColStats NDV takes priority over composite index prefix.
  TableStatistics with_ext = ts;
  with_ext.SetExtendedStats({ExtendedStatEntry{
      .user_declared = true,
      .stat_name = "es_ab",
      .cols = {0, 1},
      .payload = MultiColStats{
          .has_ndv = true,
          .ndv_subsets = {MultiColNdvSubset{.col_mask = 0x03U, .ndv = 123}},
      },
  }});
  EXPECT_DOUBLE_EQ(with_ext.EstimateDistinctRows({0, 1}), 123.0);

  // With FD 0 -> 1, a 2-col index (0, 1) does not override single-col {0},
  // while a 3-col index (0, 1, 2) still matches {0, 1, 2}.
  TableStatistics with_fd = ts;
  with_fd.SetFunctionalDepsForTesting({{{0}, 1, 1.0}});
  EXPECT_DOUBLE_EQ(with_fd.EstimateDistinctRows({0, 1}), 100.0);
  with_fd.SetIndexStats({IndexStats{
      .index_name = "idx_abc",
      .kind = IndexStatKind::kLsm,
      .root_pid = 8,
      .prefix_ndv = {100, 100, 300},
      .key_cols = {0, 1, 2},
  }});
  EXPECT_DOUBLE_EQ(with_fd.EstimateDistinctRows({0, 1, 2}), 300.0);

  // External-determinant FD: {0} -> 1 with idx_bcd on (1, 2, 3) must NOT
  // swallow FD-dropped column 1 into prefix_ndv and double-count it against 0.
  const Schema sc4(
      "pfx_fd_ext",
      {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  TableStatistics ext_fd(sc4);
  ext_fd.Assign(100000,
                {ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 1000,
                                           {}, {}, {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 1000,
                                           {}, {}, {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 1, {},
                                           {}, {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 1, {},
                                           {}, {}, {}, 0.0)},
                1, true);
  ext_fd.SetFunctionalDepsForTesting({{{0}, 1, 1.0}});
  ext_fd.SetIndexStats({IndexStats{
      .index_name = "idx_bcd",
      .kind = IndexStatKind::kLsm,
      .root_pid = 9,
      .prefix_ndv = {1000, 1000, 1000},
      .key_cols = {1, 2, 3},
  }});
  EXPECT_DOUBLE_EQ(ext_fd.EstimateDistinctRows({0, 1, 2, 3}), 1000.0);

  // Shorter valid prefix (2, 3) is still usable when longer prefix (2, 3, 1)
  // includes an externally determined FD-dropped column.
  ext_fd.SetIndexStats({IndexStats{
      .index_name = "idx_cdb",
      .kind = IndexStatKind::kLsm,
      .root_pid = 10,
      .prefix_ndv = {1, 5, 1000},
      .key_cols = {2, 3, 1},
  }});
  EXPECT_NEAR(ext_fd.EstimateDistinctRows({0, 1, 2, 3}),
              1000.0 * std::sqrt(5.0), 1e-6);

  // Compound FD {0, 3} -> 1 with idx_012 on (0, 1, 2) must be rejected because
  // determinant 3 is outside the index prefix.
  ext_fd.SetFunctionalDepsForTesting({{{0, 3}, 1, 1.0}});
  ext_fd.SetIndexStats({IndexStats{
      .index_name = "idx_012",
      .kind = IndexStatKind::kLsm,
      .root_pid = 11,
      .prefix_ndv = {1000, 1000, 9999},
      .key_cols = {0, 1, 2},
  }});
  EXPECT_DOUBLE_EQ(ext_fd.EstimateDistinctRows({0, 1, 2, 3}), 1000.0);

  // Truncated unique index key_cols (key_cols.size() < prefix_ndv.size()) must
  // not beat a truly full unique index on equal prefix length.
  TableStatistics tie_ts(sc);
  tie_ts.Assign(10000,
                {ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 100, {},
                                           {}, {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 100, {},
                                           {}, {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 10, {},
                                           {}, {}, {}, 0.0)},
                1, true);
  tie_ts.SetIndexStats({IndexStats{
                            .index_name = "a_trunc_uniq",
                            .kind = IndexStatKind::kLsm,
                            .is_unique = true,
                            .root_pid = 12,
                            .prefix_ndv = {100, 150, 10000},
                            .key_cols = {0, 1},
                        },
                        IndexStats{
                            .index_name = "b_full_uniq",
                            .kind = IndexStatKind::kLsm,
                            .is_unique = true,
                            .root_pid = 13,
                            .prefix_ndv = {100, 222},
                            .key_cols = {0, 1},
                        }});
  EXPECT_DOUBLE_EQ(tie_ts.EstimateDistinctRows({0, 1}), 222.0);

  // End-to-end TableStatistics::Update populates key_cols and
  // EstimateDistinctRows consumes the full-table HLL prefix_ndv.
  ScopedEnvVar disable_auto_tlcs("TINYLAMB_ANALYZE_AUTO_TLCS", "0");
  const std::string path = "pfx_ndv_e2e_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  db->SetAutoAnalyzeEnabled(false);
  const Schema e2e_sc(
      "t",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, e2e_sc));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "t", IndexSchema("idx_ab", {1, 2}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, t2, db->GetTable(ctx, "t"));
    for (int64_t i = 0; i < 3000; ++i) {
      const int64_t a = i % 100;
      const int64_t b = (a * 3 + ((i / 100) % 2)) % 100;
      ASSERT_SUCCESS(
          t2.Insert(ctx.txn_, Row({Value(i), Value(a), Value(b)})).GetStatus());
    }
    TableStatistics measured(e2e_sc);
    ASSERT_SUCCESS(measured.Update(ctx.txn_, t2));
    ASSERT_NE(measured.Indexes(), nullptr);
    bool found_idx = false;
    for (const IndexStats& is : *measured.Indexes()) {
      if (is.index_name == "idx_ab") {
        EXPECT_EQ(is.key_cols, (std::vector<uint16_t>{1U, 2U}));
        ASSERT_EQ(is.prefix_ndv.size(), 2U);
        EXPECT_NEAR(static_cast<double>(is.prefix_ndv[1]), 200.0, 20.0);
        EXPECT_DOUBLE_EQ(measured.EstimateDistinctRows({1, 2}),
                         static_cast<double>(is.prefix_ndv[1]));
        EXPECT_DOUBLE_EQ(measured.EstimateDistinctRows({2, 1}),
                         static_cast<double>(is.prefix_ndv[1]));
        found_idx = true;
      }
    }
    EXPECT_TRUE(found_idx);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->DeleteAll();
}

TEST(StatsV9CollectionTest,
     EstimateDistinctRowsSaturatedSampleEscapesChao1SampleCeiling) {
  const Schema sc("sat_ndv", {Column("a", ValueType::kInt64),
                              Column("b", ValueType::kInt64)});
  auto make_stats = [&](size_t rows, size_t ndv_a, size_t ndv_b,
                        int64_t singletons, int64_t doubletons) {
    TableStatistics ts(sc);
    ts.Assign(rows,
              {ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, ndv_a, {},
                                         {}, {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, ndv_b, {},
                                         {}, {}, {}, 0.0)},
              1, true);
    std::vector<Row> sample;
    sample.reserve(static_cast<size_t>(singletons + (2 * doubletons)));
    for (int64_t i = 0; i < singletons; ++i) {
      sample.emplace_back(std::vector<Value>{Value(i), Value(i)});
    }
    for (int64_t i = 0; i < doubletons; ++i) {
      const int64_t key = 1'000'000 + i;
      sample.emplace_back(std::vector<Value>{Value(key), Value(key)});
      sample.emplace_back(std::vector<Value>{Value(key), Value(key)});
    }
    ts.SetRowSampleForTesting(std::move(sample));
    return ts;
  };
  const double kPairs = 2048.0 * 2047.0 / 2.0;
  const double kStoreRows = 28'800'000.0;

  const double wide_key = make_stats(60'000'000, 15'000'000, 100'000, 2048, 0)
                              .EstimateDistinctRows({0, 1});
  const double store_f0 = make_stats(28'800'000, 102, 102'000, 2048, 0)
                              .EstimateDistinctRows({0, 1});
  const double store_f1 = make_stats(28'800'000, 102, 102'000, 2046, 1)
                              .EstimateDistinctRows({0, 1});
  const double store_f2 = make_stats(28'800'000, 102, 102'000, 2044, 2)
                              .EstimateDistinctRows({0, 1});
  const double unsaturated =
      make_stats(1'000'000, 1000, 1000, 1638, 205).EstimateDistinctRows({0, 1});
  const double no_singletons =
      make_stats(1'000'000, 10, 200, 0, 1024).EstimateDistinctRows({0, 1});
  const double pinned_bounds =
      make_stats(60'000'000, 1, 50'000, 2048, 0).EstimateDistinctRows({0, 1});
  const double tiny_population =
      make_stats(2100, 100, 100, 2048, 0).EstimateDistinctRows({0, 1});

  // No collisions in 2,048 rows cannot cap the tuple NDV at the ~2.1M Chao1
  // sample ceiling, which would collapse it onto NDV(a) = 15M.
  EXPECT_NEAR(wide_key, 60'000'000.0, 1.0);
  EXPECT_NEAR(store_f0, 102.0 * 102'000.0, 1.0);
  EXPECT_NEAR(store_f1, kStoreRows / (1.0 + ((kStoreRows - 1.0) / kPairs)),
              1.0);
  EXPECT_NEAR(store_f2,
              kStoreRows / (1.0 + (2.0 * (kStoreRows - 1.0) / kPairs)), 1.0);
  EXPECT_GT(store_f2, 2046.0 + (2044.0 * 2044.0 / 6.0));
  EXPECT_GT(store_f0, store_f1);
  EXPECT_GT(store_f1, store_f2);
  // 80% singletons keeps the bias-corrected Chao1 estimate.
  EXPECT_NEAR(unsaturated,
              1843.0 + ((1.0 - (2048.0 / 1e6)) * 1638.0 * 1638.0 / 412.0),
              1e-6);
  EXPECT_DOUBLE_EQ(no_singletons, 1024.0);
  EXPECT_DOUBLE_EQ(pinned_bounds, 50'000.0);
  EXPECT_NEAR(tiny_population, 2100.0, 1e-6);
}

namespace {

// A calendar-like dimension: `sk` spans 73000 days, `yr = sk / 365` is
// correlated with it, `dom = sk % 30` is not, and `wk` keeps half of its rows
// on one heavy value (0) outside the years the other half covers.
TableStatistics CalendarStats(const Schema& schema) {
  constexpr int64_t kDays = 73000;
  StreamingStatsCollector collector(schema);
  std::vector<Row> sample;
  for (int64_t sk = 0; sk < kDays; ++sk) {
    const Row row({Value(sk), Value(sk / 365), Value(sk % 30),
                   sk < kDays / 2 ? Value(int64_t{0}) : Value(sk / 7)});
    collector.AddRow(row);
    if (sk % 18 == 0) {
      sample.push_back(row);
    }
  }
  TableStatistics stats(schema);
  auto rsd = std::make_shared<RowSampleData>();
  rsd->rows = std::move(sample);
  stats.Assign(kDays, collector.FinishStats(), 0, true, std::move(rsd));
  return stats;
}

Expression ColumnEquals(std::string_view column, int64_t v) {
  return BinaryExpressionExp(ColumnValueExp(std::string(column)),
                             BinaryOperation::kEquals,
                             ConstantValueExp(Value(v)));
}

}  // namespace

TEST(TableStatisticsFilterTest, NarrowsColumnsCorrelatedWithThePredicate) {
  const Schema schema(
      "cal",
      {Column("sk", ValueType::kInt64), Column("yr", ValueType::kInt64),
       Column("dom", ValueType::kInt64), Column("wk", ValueType::kInt64)});
  const TableStatistics stats = CalendarStats(schema);

  const TableStatistics year =
      stats.Filter(schema, ColumnEquals("cal.yr", 150));

  // Year 150 is sk [54750, 55114]; the widened sample window stays near it.
  ASSERT_TRUE(year.Column(0).MinMax().has_value());
  const int64_t lo = year.Column(0).MinMax()->min_value.value.int_value;
  const int64_t hi = year.Column(0).MinMax()->max_value.value.int_value;
  EXPECT_LE(lo, 54750 + 40);
  EXPECT_GE(lo, 54750 - 120);
  EXPECT_GE(hi, 55114 - 40);
  EXPECT_LE(hi, 55114 + 120);
  EXPECT_NEAR(year.Column(0).EstimateRange(Value(int64_t{54750}), true,
                                           Value(int64_t{55114}), true),
              static_cast<double>(year.Rows()),
              0.2 * static_cast<double>(year.Rows()));
  // The heavy `wk = 0` value lives in the other half of the calendar.
  EXPECT_LT(year.Column(3).EstimateEqual(Value(int64_t{0})), 1.0);
  EXPECT_LE(year.Column(3).Distinct(), 80U);
  // `dom` is independent of the year: every residue survives.
  ASSERT_TRUE(year.Column(2).MinMax().has_value());
  EXPECT_EQ(year.Column(2).MinMax()->min_value, Value(int64_t{0}));
  EXPECT_EQ(year.Column(2).MinMax()->max_value, Value(int64_t{29}));
}

TEST(TableStatisticsFilterTest, KeepsColumnsIndependentOfThePredicate) {
  const Schema schema(
      "cal",
      {Column("sk", ValueType::kInt64), Column("yr", ValueType::kInt64),
       Column("dom", ValueType::kInt64), Column("wk", ValueType::kInt64)});
  const TableStatistics stats = CalendarStats(schema);

  const TableStatistics residue =
      stats.Filter(schema, ColumnEquals("cal.dom", 7));
  const TableStatistics one_day =
      stats.Filter(schema, ColumnEquals("cal.sk", 54800));

  ASSERT_TRUE(residue.Column(0).MinMax().has_value());
  EXPECT_LE(residue.Column(0).MinMax()->min_value.value.int_value, 100);
  EXPECT_GE(residue.Column(0).MinMax()->max_value.value.int_value, 72900);
  EXPECT_NEAR(residue.Column(3).EstimateEqual(Value(int64_t{0})),
              static_cast<double>(residue.Rows()) / 2.0,
              0.1 * static_cast<double>(residue.Rows()));
  // Too few surviving sample rows to prove anything: `yr` keeps its domain.
  ASSERT_TRUE(one_day.Column(1).MinMax().has_value());
  EXPECT_EQ(one_day.Column(1).MinMax()->min_value, Value(int64_t{0}));
  EXPECT_EQ(one_day.Column(1).MinMax()->max_value, Value(int64_t{199}));
}

TEST(TableStatisticsFilterTest,
     ClipToRangePreservesLowerRepeatAndPointClipMassAcrossInList) {
  const Schema schema("d", {Column("d_year", ValueType::kInt64)});
  const auto i64 = [](int64_t v) { return Value(v); };
  ColumnStats yr = ColumnStats::FromRawParts(
      ValueType::kInt64, 1354, 0, 4,
      {HistogramBucket{i64(1998), i64(1999), 695, 2, 330, 365},
       HistogramBucket{i64(2000), i64(2001), 659, 2, 365, 294}},
      {}, {}, {}, 0.0, 0.0, 0.0, 8.0, 0, false, true);
  TableStatistics stats(schema);
  stats.Assign(1354, {yr});

  const Expression in_pred = InExpressionExp(
      ColumnValueExp("d.d_year"),
      {ConstantValueExp(i64(1999)), ConstantValueExp(i64(2000))});
  const TableStatistics filtered = stats.Filter(schema, in_pred);
  const double sel_1999 =
      filtered.EstimateSelectivity(schema, ColumnEquals("d.d_year", 1999));
  const double sel_2000 =
      filtered.EstimateSelectivity(schema, ColumnEquals("d.d_year", 2000));

  EXPECT_EQ(filtered.Rows(), 624U);
  EXPECT_NEAR(sel_1999, 330.0 / 624.0, 1e-6);
  EXPECT_NEAR(sel_2000, 294.0 / 624.0, 1e-6);
  ASSERT_EQ(filtered.Column(0).Histogram().size(), 2U);
  EXPECT_EQ(filtered.Column(0).Histogram()[0].count, 330U);
  EXPECT_EQ(filtered.Column(0).Histogram()[0].lower_repeat, 330U);
  EXPECT_EQ(filtered.Column(0).Histogram()[0].repeat_count, 330U);
  EXPECT_EQ(filtered.Column(0).Histogram()[1].count, 294U);
  EXPECT_EQ(filtered.Column(0).Histogram()[1].lower_repeat, 294U);
  EXPECT_EQ(filtered.Column(0).Histogram()[1].repeat_count, 294U);

  ColumnStats no_lo_rep = ColumnStats::FromRawParts(
      ValueType::kInt64, 1354, 0, 4,
      {HistogramBucket{i64(1998), i64(1999), 695, 2, 330, 0},
       HistogramBucket{i64(2000), i64(2001), 659, 2, 365, 0}},
      {}, {}, {}, 0.0, 0.0, 0.0, 8.0, 0, false, true);
  TableStatistics no_lo_stats(schema);
  no_lo_stats.Assign(1354, {no_lo_rep});

  const TableStatistics no_lo_filtered = no_lo_stats.Filter(schema, in_pred);

  EXPECT_NEAR(no_lo_filtered.EstimateSelectivity(
                  schema, ColumnEquals("d.d_year", 1999)),
              330.0 / 624.0, 1e-6);
  EXPECT_NEAR(no_lo_filtered.EstimateSelectivity(
                  schema, ColumnEquals("d.d_year", 2000)),
              294.0 / 624.0, 1e-6);

  ColumnStats open_hi = ColumnStats::FromRawParts(
      ValueType::kInt64, 1354, 0, 4,
      {HistogramBucket{i64(1998), i64(1999), 365, 1, 0, 365, true, false},
       HistogramBucket{i64(2000), i64(2001), 659, 2, 365, 294}},
      {}, {}, {}, 0.0, 0.0, 0.0, 8.0, 0, false, true);
  open_hi.SetCounts(294, 0, 1);
  open_hi.ClipToRange(i64(1999), true, i64(2000), true);

  ASSERT_EQ(open_hi.Histogram().size(), 1U);
  EXPECT_EQ(open_hi.Histogram()[0].lower, i64(2000));
  EXPECT_EQ(open_hi.Histogram()[0].count, 294U);

  ColumnStats le_clip = yr;
  le_clip.SetCounts(989, 0, 3);
  le_clip.ClipToRange(std::nullopt, true, i64(2000), true);

  ASSERT_EQ(le_clip.Histogram().size(), 2U);
  EXPECT_EQ(le_clip.Histogram()[1].count, 294U);
  EXPECT_NEAR(le_clip.EstimateEqual(i64(2000)), 294.0, 1e-6);
}

}  // namespace tinylamb
