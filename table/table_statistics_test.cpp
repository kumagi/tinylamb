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

#include "table/table_statistics.hpp"

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/log_message.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/expression.hpp"
#include "gtest/gtest.h"
#include "page/page_manager.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "transaction/transaction_manager.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
class TableStatisticsTest : public ::testing::Test {
 public:
  void SetUp() override {
    prefix_ = "table_statistics_test-" + RandomString();
    Recover();
    TransactionContext ctx = db_->BeginContext();
    {
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          db_->CreateTable(ctx,
                           Schema("Sc1", {Column("c1", ValueType::kInt64),
                                          Column("c2", ValueType::kVarChar),
                                          Column("c3", ValueType::kDouble)})));
      for (int i = 0; i < 100; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_,
                       Row({Value(i), Value("c2-" + std::to_string(i)),
                            Value(i + 9.9)}))
                .GetStatus());
      }
    }
    {
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          db_->CreateTable(ctx,
                           Schema("Sc2", {Column("d1", ValueType::kInt64),
                                          Column("d2", ValueType::kDouble),
                                          Column("d3", ValueType::kVarChar),
                                          Column("d4", ValueType::kInt64)})));
      for (int i = 0; i < 20; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_,
                       Row({Value(i), Value(i + 0.2),
                            Value("d3-" + std::to_string(i)), Value(16)}))
                .GetStatus());
      }
    }
    {
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          db_->CreateTable(ctx,
                           Schema("Sc3", {Column("e1", ValueType::kInt64),
                                          Column("e2", ValueType::kDouble)})));
      for (int i = 10; 0 < i; --i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(i + 53.4)})).GetStatus());
      }
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
    {
      TransactionContext stat_tx = db_->BeginContext();
      ASSERT_SUCCESS(db_->RefreshStatistics(stat_tx, "Sc1"));
      ASSERT_SUCCESS(db_->RefreshStatistics(stat_tx, "Sc2"));
      ASSERT_SUCCESS(db_->RefreshStatistics(stat_tx, "Sc3"));
      ASSERT_SUCCESS(stat_tx.PreCommit());
    }
  }

  void Recover() {
    if (db_) {
      db_->EmulateCrash();
      db_.reset();
    }
    db_ = Database::Create(prefix_).MoveValue();
  }

  void TearDown() override { db_->DeleteAll(); }

  std::string prefix_;
  std::unique_ptr<Database> db_;
};

TEST_F(TableStatisticsTest, Construct_Default_Succeeds) {}

TEST_F(TableStatisticsTest, Update_FromTable_ComputesStatistics) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, tbl, db_->GetTable(ctx, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, ts, db_->GetStatistics(ctx, "Sc1"));

  ASSERT_SUCCESS(ts.Update(ctx.txn_, tbl));
  LOG(TRACE) << ts;
}

TEST_F(TableStatisticsTest, UpdateRejectsRowWithDifferentColumnCount) {
  auto ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ctx, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, stats, db_->GetStatistics(ctx, "Sc1"));
  const size_t previous_rows = stats.Rows();
  Table mismatched(Schema("Sc1", {Column("c1", ValueType::kInt64),
                                  Column("c2", ValueType::kVarChar),
                                  Column("c3", ValueType::kDouble),
                                  Column("extra", ValueType::kInt64)}),
                   table.FirstPageId());
  EXPECT_EQ(stats.Update(ctx.txn_, mismatched), Status::kCorrupt);
  EXPECT_EQ(stats.Rows(), previous_rows);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(TableStatisticsTest, UpdateStatistics_WhenCalled_StoresStatistics) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, tbl, db_->GetTable(ctx, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, ts, db_->GetStatistics(ctx, "Sc1"));

  ASSERT_SUCCESS(ts.Update(ctx.txn_, tbl));
  LOG(TRACE) << ts;
  EXPECT_EQ(db_->UpdateStatistics(ctx, "Sc2", ts), Status::kInvalidArgument);
  ASSERT_SUCCESS(db_->UpdateStatistics(ctx, "Sc1", ts));
  ASSERT_SUCCESS(ctx.PreCommit());

  auto reader = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, saved,
                        db_->GetStatistics(reader, "Sc1"));
  EXPECT_EQ(saved.Rows(), ts.Rows());
  EXPECT_EQ(saved.Column(0), ts.Column(0));
}

TEST_F(TableStatisticsTest,
       Update_WithSampleData_CollectsHistogramBoundariesAndCommonValues) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, statistics,
                        db_->GetStatistics(context, "Sc1"));

  ASSERT_SUCCESS(statistics.Update(context.txn_, table));

  EXPECT_EQ(statistics.Rows(), 100);
  const ColumnStats& integers = statistics.Column(0);
  EXPECT_EQ(integers.NonNullCount(), 100);
  EXPECT_EQ(integers.NullCount(), 0);
  EXPECT_EQ(integers.Distinct(), 100);
  EXPECT_FALSE(integers.Histogram().empty());
  EXPECT_LE(integers.Histogram().size(), kHistogramBucketCount);
  ASSERT_EQ(integers.LowestValues().size(), kBoundaryValueCount);
  ASSERT_EQ(integers.HighestValues().size(), kBoundaryValueCount);
  EXPECT_EQ(integers.LowestValues().front().value, Value(0));
  EXPECT_EQ(integers.LowestValues().back().value, Value(4));
  EXPECT_EQ(integers.HighestValues().front().value, Value(95));
  EXPECT_EQ(integers.HighestValues().back().value, Value(99));
  EXPECT_NEAR(statistics.EstimateCount(0, Value(10), Value(19)), 10, 1.5);
  EXPECT_NEAR(statistics.EstimateCount(0, Value(10), Value()), 90, 2.0);
  EXPECT_NEAR(statistics.EstimateCount(0, Value(), Value(9)), 10, 1.5);
  EXPECT_GT(statistics.TransformBy(0, Value(50), Value()).Rows(), 0U);
}

TEST_F(TableStatisticsTest,
       EstimateSelectivity_WithSkewAndNulls_ReturnsAccurateEstimates) {
  {
    TransactionContext context = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, table,
        db_->CreateTable(
            context,
            Schema("Distribution", {Column("skew", ValueType::kInt64),
                                    Column("nullable", ValueType::kVarChar)})));
    const auto skew_of = [](int i) {
      if (i < 60) {
        return 1;
      }
      if (i < 80) {
        return 2;
      }
      return i - 77;
    };
    for (int i = 0; i < 100; ++i) {
      const int skew = skew_of(i);
      const Value nullable =
          i % 10 == 0 ? Value() : Value("value-" + std::to_string(i));
      ASSERT_SUCCESS(
          table.Insert(context.txn_, Row({Value(skew), nullable})).GetStatus());
    }
    ASSERT_SUCCESS(context.PreCommit());
  }
  {
    TransactionContext context = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(context, "Distribution"));
    ASSERT_SUCCESS(context.PreCommit());
  }

  Recover();
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table,
                              db_->GetTable(context, "Distribution"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Distribution"));

  ASSERT_EQ(statistics.Rows(), 100);
  const ColumnStats& skew = statistics.Column(0);
  EXPECT_EQ(skew.Distinct(), 22);
  ASSERT_FALSE(skew.MostCommonValues().empty());
  EXPECT_EQ(skew.MostCommonValues().front().value, Value(1));
  EXPECT_EQ(skew.MostCommonValues().front().count, 60);
  EXPECT_DOUBLE_EQ(skew.EstimateEqual(Value(1)), 60);
  EXPECT_NEAR(statistics.EstimateCount(0, Value(3), Value(22)), 20, 1.0);

  EXPECT_EQ(statistics.Column(1).NullCount(), 10);
  Expression equals_one =
      BinaryExpressionExp(ColumnValueExp("Distribution.skew"),
                          BinaryOperation::kEquals, ConstantValueExp(Value(1)));
  EXPECT_NEAR(statistics.EstimateSelectivity(table.GetSchema(), equals_one),
              0.60, 0.001);
  EXPECT_EQ(statistics.Filter(table.GetSchema(), equals_one).Rows(), 60);
  Expression equals_two =
      BinaryExpressionExp(ColumnValueExp("Distribution.skew"),
                          BinaryOperation::kEquals, ConstantValueExp(Value(2)));
  Expression one_or_two =
      BinaryExpressionExp(equals_one, BinaryOperation::kOr, equals_two);
  EXPECT_NEAR(statistics.EstimateSelectivity(table.GetSchema(), one_or_two),
              0.80, 0.001);
  Expression one_and_two =
      BinaryExpressionExp(equals_one, BinaryOperation::kAnd, equals_two);
  EXPECT_DOUBLE_EQ(
      statistics.EstimateSelectivity(table.GetSchema(), one_and_two), 0);
  Expression is_null = UnaryExpressionExp(
      ColumnValueExp("Distribution.nullable"), UnaryOperation::kIsNull);
  EXPECT_NEAR(statistics.EstimateSelectivity(table.GetSchema(), is_null), 0.10,
              0.001);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(TableStatisticsTest,
       RefreshStatistics_WideTable_PersistsAsSeparateColumnEntries) {
  {
    TransactionContext context = db_->BeginContext();
    std::vector<Column> columns;
    columns.reserve(20);
    for (int i = 0; i < 20; ++i) {
      columns.emplace_back("c" + std::to_string(i), ValueType::kVarChar);
    }
    ASSIGN_OR_ASSERT_FAIL(
        Table, table,
        db_->CreateTable(context, Schema("WideStats", std::move(columns))));
    for (int row = 0; row < 40; ++row) {
      std::vector<Value> values;
      values.reserve(20);
      for (int column = 0; column < 20; ++column) {
        values.emplace_back(
            std::string(80, static_cast<char>('a' + ((row + column) % 26))));
      }
      ASSERT_SUCCESS(
          table.Insert(context.txn_, Row(std::move(values))).GetStatus());
    }
    ASSERT_SUCCESS(context.PreCommit());
  }
  {
    TransactionContext context = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(context, "WideStats"));
    ASSERT_SUCCESS(context.PreCommit());
  }

  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "WideStats"));
  EXPECT_EQ(statistics.Rows(), 40);
  EXPECT_EQ(statistics.Columns(), 20);
  EXPECT_EQ(statistics.Column(0).NonNullCount(), 40);
  EXPECT_EQ(statistics.Column(19).NonNullCount(), 40);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST(TableStatisticsSerializationTest,
     Deserialize_LegacyStatistics_ReconstructsStatistics) {
  std::stringstream stream;
  Encoder encoder(stream);
  encoder << uint64_t{1} << ValueType::kInt64 << int64_t{99} << int64_t{0}
          << uint64_t{100} << uint64_t{100};
  const std::string legacy = stream.str();

  // ADR-0011 / stats v9: pre-v9 payloads (including v8) fail closed.
  EXPECT_FALSE(Decode<ColumnStats>(legacy).HasValue());
  EXPECT_FALSE(DecodeTlcsStatsV9(legacy, 1).HasValue());

  std::stringstream v7_stream;
  Encoder v7_enc(v7_stream);
  v7_enc << uint64_t{0x544C535441545302ULL} << uint64_t{7} << uint64_t{0};
  EXPECT_FALSE(Decode<ColumnStats>(v7_stream.str()).HasValue());
  EXPECT_FALSE(DecodeTlcsStatsV9(v7_stream.str(), 1).HasValue());

  std::string v8_col;
  Encoder v8_col_enc(v8_col);
  v8_col_enc << uint64_t{0x544C5354434F4C38ULL} << ValueType::kInt64
             << uint8_t{0x01} << uint8_t{0} << uint64_t{10} << uint64_t{0}
             << uint64_t{5} << uint64_t{5} << uint32_t{0} << uint32_t{0}
             << uint32_t{0} << uint32_t{0} << 0.0 << 0.0 << 0.0 << 8.0;
  EXPECT_EQ(Decode<ColumnStats>(v8_col).GetStatus().GetCode(),
            StatusCode::kCorrupt);

  std::string v8_tlcs;
  Encoder v8_tlcs_enc(v8_tlcs);
  v8_tlcs_enc << uint64_t{0x544C435353543038ULL} << uint8_t{0x01}
              << uint32_t{1};
  v8_tlcs.append(v8_col);
  EXPECT_EQ(DecodeTlcsStatsV9(v8_tlcs, 1).GetStatus().GetCode(),
            StatusCode::kCorrupt);
}

TEST_F(TableStatisticsTest, Serialize_ColumnStats_FitsInOneLeafEntry) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  std::stringstream stream;
  Encoder encoder(stream);
  encoder << statistics.Column(1);
  // statistics_ is LSM-backed (no legacy fixed-page B+Tree kPageBodySize/6
  // cap); TLSTCOL9 adds per-bucket lower_repeat + flags, min/max, and L_p
  // norms, so keep a tight compactness guard for this 100-row VARCHAR column.
  EXPECT_LT(stream.str().size() + 8, kPageBodySize / 2);
  EXPECT_LE(stream.str().size(), kMaxStatsColBytes);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(TableStatisticsTest, Correlation_SortedAndReverseInput_ReportsExtremes) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, sc1,
                              db_->GetStatistics(context, "Sc1"));
  // Sc1.c1 is inserted 0..99 in order: fully clustered and non-decreasing.
  EXPECT_DOUBLE_EQ(sc1.Column(0).Correlation(), 1.0);
  EXPECT_DOUBLE_EQ(sc1.Column(0).ClusteringStrength(), 1.0);
  EXPECT_TRUE(sc1.Column(0).IsNonDecreasing());
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, sc3,
                              db_->GetStatistics(context, "Sc3"));
  // Sc3.e1 is inserted 10..1 in reverse: Pearson/Spearman rank correlation -1.
  EXPECT_DOUBLE_EQ(sc3.Column(0).Correlation(), -1.0);
  EXPECT_DOUBLE_EQ(sc3.Column(0).ClusteringStrength(), 1.0);
  EXPECT_FALSE(sc3.Column(0).IsNonDecreasing());
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(TableStatisticsTest, Correlation_RoundTrip_PreservesValue) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, sc3,
                              db_->GetStatistics(context, "Sc3"));
  const ColumnStats& column = sc3.Column(0);
  ASSERT_DOUBLE_EQ(column.Correlation(), -1.0);
  std::stringstream stream;
  Encoder encoder(stream);
  encoder << column;
  const std::string payload = stream.str();

  // TLSTCOL9 payloads round-trip the correlation and all v9 fields.
  ASSIGN_OR_ASSERT_FAIL(ColumnStats, decoded, Decode<ColumnStats>(payload));
  EXPECT_DOUBLE_EQ(decoded.Correlation(), -1.0);
  EXPECT_FALSE(decoded.IsNonDecreasing());
  EXPECT_EQ(decoded, column);

  // ADR-0011: truncated TLSTCOL9 payloads must fail closed with kCorrupt.
  constexpr size_t kPreCorrelationTrailerBytes =
      sizeof(double) + sizeof(bin_size_t) + (2 * sizeof(double)) +
      sizeof(double) + sizeof(uint8_t) + sizeof(bool);
  ASSERT_FALSE(column.VectorStats().has_value());
  ASSERT_GT(payload.size(), kPreCorrelationTrailerBytes);
  const auto truncated_trailer = Decode<ColumnStats>(
      payload.substr(0, payload.size() - kPreCorrelationTrailerBytes));
  EXPECT_FALSE(truncated_trailer.HasValue());
  EXPECT_EQ(truncated_trailer.GetStatus().GetCode(), StatusCode::kCorrupt);
  const auto truncated_one =
      Decode<ColumnStats>(payload.substr(0, payload.size() - 1));
  EXPECT_FALSE(truncated_one.HasValue());
  EXPECT_EQ(truncated_one.GetStatus().GetCode(), StatusCode::kCorrupt);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(TableStatisticsTest, Correlation_UsesCanonicalNaNOrder) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  TransactionContext ctx = db_->BeginContext();
  // ORDER BY's canonical order ranks NaN before every other value, so a
  // mid-chain NaN is a descent while a leading NaN is fully ascending.
  // IEEE operator< cannot see either and used to call both chains ordered.
  ASSIGN_OR_ASSERT_FAIL(
      Table, mid,
      db_->CreateTable(ctx,
                       Schema("NaNMid", {Column("v", ValueType::kDouble)})));
  for (double v : {1.0, nan, 2.0}) {
    ASSERT_SUCCESS(mid.Insert(ctx.txn_, Row({Value(v)})).GetStatus());
  }
  ASSIGN_OR_ASSERT_FAIL(
      Table, head,
      db_->CreateTable(ctx,
                       Schema("NaNHead", {Column("v", ValueType::kDouble)})));
  for (double v : {nan, 1.0, 2.0}) {
    ASSERT_SUCCESS(head.Insert(ctx.txn_, Row({Value(v)})).GetStatus());
  }
  ASSERT_SUCCESS(ctx.PreCommit());
  {
    TransactionContext stat_tx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(stat_tx, "NaNMid"));
    ASSERT_SUCCESS(db_->RefreshStatistics(stat_tx, "NaNHead"));
    ASSERT_SUCCESS(stat_tx.PreCommit());
  }
  TransactionContext stats_ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, mid_stats,
                              db_->GetStatistics(stats_ctx, "NaNMid"));
  EXPECT_LT(mid_stats.Column(0).Correlation(), 1.0);
  EXPECT_FALSE(mid_stats.Column(0).IsNonDecreasing());
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, head_stats,
                              db_->GetStatistics(stats_ctx, "NaNHead"));
  EXPECT_DOUBLE_EQ(head_stats.Column(0).Correlation(), 1.0);
  EXPECT_TRUE(head_stats.Column(0).IsNonDecreasing());
  ASSERT_SUCCESS(stats_ctx.PreCommit());
}

TEST_F(TableStatisticsTest, CompactionKeepsVarcharTagsOnLongValues) {
  TransactionContext ctx = db_->BeginContext();
  // Native INTERVAL boundary values are never compacted, while long collated
  // VARCHARs truncate but keep their collation tag.
  const IntervalValue long_iv{
      .months = 1200, .days = 29, .nanos = 86'399'999'999'999};
  const std::string long_ci = std::string(80, 'A') + "tail";
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      db_->CreateTable(
          ctx,
          Schema("TagCompact", {Column("iv", ValueType::kInterval), ci_col})));
  for (int i = 0; i < 4; ++i) {
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value::Interval(long_iv),
                                  Value(std::string(long_ci))
                                      .WithCollation(static_cast<uint8_t>(
                                          Collation::kCaseInsensitive))}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value::Interval(IntervalValue{.days = 3}),
                                  Value(std::string("short"))
                                      .WithCollation(static_cast<uint8_t>(
                                          Collation::kCaseInsensitive))}))
            .GetStatus());
  }
  ASSERT_SUCCESS(ctx.PreCommit());
  {
    TransactionContext stat_tx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(stat_tx, "TagCompact"));
    ASSERT_SUCCESS(stat_tx.PreCommit());
  }
  TransactionContext stats_ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, stats,
                              db_->GetStatistics(stats_ctx, "TagCompact"));
  bool saw_full_interval = false;
  for (const auto& entry : stats.Column(0).LowestValues()) {
    if (entry.value.IsInterval() && entry.value.AsInterval() == long_iv &&
        !entry.truncated) {
      saw_full_interval = true;
    }
  }
  EXPECT_TRUE(saw_full_interval);

  // Long (>64B) collated VARCHARs truncate to 64B, keep their collation tag,
  // and mark the entry as truncated.
  bool saw_compacted_ci = false;
  for (const auto& entry : stats.Column(1).LowestValues()) {
    if (entry.value.Collation() ==
            static_cast<uint8_t>(Collation::kCaseInsensitive) &&
        entry.value.value.varchar_value.size() == 64U && entry.truncated) {
      saw_compacted_ci = true;
    }
  }
  EXPECT_TRUE(saw_compacted_ci);
  EXPECT_TRUE(stats.Column(1).HasTruncatedValues());

  // Long (>64B) JSON-tagged VARCHARs also preserve their JSON tag on
  // compaction.
  const std::string long_json = "{\"k\":\"" + std::string(90, 'z') + "\"}";
  const ColumnStats json_cs = ColumnStats::FromRawParts(
      ValueType::kVarChar, 1, 0, 1, {},
      {{Value(std::string(long_json)).WithJson(), 1, false}}, {}, {}, 0.0);
  ASSERT_EQ(json_cs.LowestValues().size(), 1U);
  EXPECT_TRUE(json_cs.LowestValues()[0].value.IsJson());
  EXPECT_EQ(json_cs.LowestValues()[0].value.value.varchar_value.size(), 64U);
  EXPECT_TRUE(json_cs.LowestValues()[0].truncated);
  ASSERT_SUCCESS(stats_ctx.PreCommit());
}

TEST_F(TableStatisticsTest, BoundaryTrackersKeepCanonicalOrderWithNaN) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  TransactionContext ctx = db_->BeginContext();
  // NaN is canonical-min under ORDER BY's total order, so it belongs at the
  // head of `lowest` and the tail of `highest`; an IEEE-compare insert
  // position used to strand it mid-list and break monotonicity.
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      db_->CreateTable(ctx,
                       Schema("NaNBounds", {Column("v", ValueType::kDouble)})));
  for (double v : {5.0, nan, 1.0, nan, 3.0, nan, 2.0}) {
    ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(v)})).GetStatus());
  }
  ASSERT_SUCCESS(ctx.PreCommit());
  {
    TransactionContext stat_tx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(stat_tx, "NaNBounds"));
    ASSERT_SUCCESS(stat_tx.PreCommit());
  }
  TransactionContext stats_ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, stats,
                              db_->GetStatistics(stats_ctx, "NaNBounds"));
  const ColumnStats& column = stats.Column(0);

  // Stats v9 counts all three NaNs as one distinct value in NanCount() and
  // excludes NaN from min/max, lowest/highest, MCVs, and histogram buckets.
  EXPECT_EQ(column.Distinct(), 5U);
  EXPECT_EQ(column.NanCount(), 3U);
  ASSERT_TRUE(column.MinMax().has_value());
  EXPECT_EQ(column.MinMax()->min_value, Value(1.0));
  EXPECT_EQ(column.MinMax()->max_value, Value(5.0));
  EXPECT_TRUE(column.MinMax()->min_exact);
  EXPECT_TRUE(column.MinMax()->max_exact);

  const auto& lowest = column.LowestValues();
  ASSERT_EQ(lowest.size(), 4U);
  EXPECT_EQ(lowest[0].value, Value(1.0));
  EXPECT_EQ(lowest[1].value, Value(2.0));
  EXPECT_EQ(lowest[2].value, Value(3.0));
  EXPECT_EQ(lowest[3].value, Value(5.0));

  const auto& highest = column.HighestValues();
  ASSERT_EQ(highest.size(), 4U);
  EXPECT_EQ(highest[0].value, Value(1.0));
  EXPECT_EQ(highest[3].value, Value(5.0));

  for (const ValueFrequency& m : column.MostCommonValues()) {
    EXPECT_FALSE(std::isnan(m.value.value.double_value));
  }

  // Histogram bounds stay finite and monotonic.
  const auto& histogram = column.Histogram();
  ASSERT_FALSE(histogram.empty());
  for (const HistogramBucket& b : histogram) {
    EXPECT_FALSE(std::isnan(b.lower.value.double_value));
    EXPECT_FALSE(std::isnan(b.upper.value.double_value));
  }
  for (size_t i = 1; i < histogram.size(); ++i) {
    EXPECT_LE(CompareForOrderBy(histogram[i - 1].upper, histogram[i].lower), 0);
    EXPECT_LT(CompareForOrderBy(histogram[i - 1].upper, histogram[i].upper), 0);
  }
  ASSERT_SUCCESS(stats_ctx.PreCommit());
}

TEST_F(TableStatisticsTest, LayoutGeneration_TracksTheMeasuredChain) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, statistics,
                        db_->GetStatistics(context, "Sc1"));
  // RefreshStatistics ran in SetUp: the stored stamp is the table's current
  // row-layout generation, which is what a physical-order claim re-checks.
  EXPECT_NE(statistics.LayoutGeneration(), 0U);
  EXPECT_EQ(statistics.LayoutGeneration(), table.LayoutGeneration());

  // Any row mutation moves the chain, so the stamp stops matching.
  ASSERT_SUCCESS(table
                     .Insert(context.txn_, Row({Value(1000), Value("c2-late"),
                                                Value(2000.0)}))
                     .GetStatus());
  EXPECT_NE(statistics.LayoutGeneration(), table.LayoutGeneration());
  // Re-measuring re-establishes the stamp at the new generation.
  ASSERT_SUCCESS(statistics.Update(context.txn_, table));
  EXPECT_EQ(statistics.LayoutGeneration(), table.LayoutGeneration());
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(TableStatisticsTest, DerivedStatisticsDropTheLayoutGeneration) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  ASSERT_NE(statistics.LayoutGeneration(), 0U);
  const Schema& schema = table.GetSchema();
  // Every derived estimate describes a hypothetical row set, not this chain, so
  // none of them may carry the physical-layout stamp into a scan plan.
  EXPECT_EQ(statistics.Filter(schema, ConstantValueExp(Value(true)))
                .LayoutGeneration(),
            0U);
  EXPECT_EQ(statistics.TransformBy(0, Value(10), Value(20)).LayoutGeneration(),
            0U);
  EXPECT_EQ(statistics.ScaleToRows(10).LayoutGeneration(), 0U);
  EXPECT_EQ(statistics.ScaleCardinality(10).LayoutGeneration(), 0U);
  EXPECT_EQ(statistics.operator*(2).LayoutGeneration(), 0U);
  TableStatistics concatenated = statistics;
  concatenated.Concat(statistics);
  EXPECT_EQ(concatenated.LayoutGeneration(), 0U);
  // The measurement itself is untouched.
  EXPECT_NE(statistics.LayoutGeneration(), 0U);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(TableStatisticsTest, LayoutGeneration_SurvivesTheCatalogRoundTrip) {
  uint64_t before_restart = 0;
  {
    TransactionContext context = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, statistics,
                          db_->GetStatistics(context, "Sc1"));
    before_restart = statistics.LayoutGeneration();
    ASSERT_NE(before_restart, 0U);
    ASSERT_SUCCESS(context.PreCommit());
  }

  Recover();

  {
    TransactionContext context = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(context, "Sc1"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, statistics,
                          db_->GetStatistics(context, "Sc1"));
    EXPECT_EQ(statistics.LayoutGeneration(), before_restart);
    EXPECT_EQ(statistics.LayoutGeneration(), table.LayoutGeneration());
    ASSERT_SUCCESS(table
                       .Insert(context.txn_, Row({Value(int64_t{999999}),
                                                  Value("late"), Value(1.5)}))
                       .GetStatus());
    ASSERT_SUCCESS(context.PreCommit());
  }

  Recover();

  {
    TransactionContext context = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(context, "Sc1"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, statistics,
                          db_->GetStatistics(context, "Sc1"));
    EXPECT_EQ(statistics.LayoutGeneration(), before_restart);
    EXPECT_GT(table.LayoutGeneration(), before_restart);
    ASSERT_SUCCESS(db_->RefreshStatistics(context, "Sc1"));
    ASSERT_SUCCESS(context.PreCommit());
  }
  {
    TransactionContext context = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
    ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                                db_->GetStatistics(context, "Sc1"));
    EXPECT_NE(statistics.LayoutGeneration(), 0U);
    EXPECT_EQ(statistics.LayoutGeneration(), table.LayoutGeneration());
    ASSERT_SUCCESS(context.PreCommit());
  }
}

TEST_F(TableStatisticsTest, LayoutGeneration_PreProofPayloadsDecodeAsUnknown) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(context, "Sc1"));
  ASSERT_SUCCESS(db_->UpdateStatistics(context, "Sc1", statistics));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, reloaded,
                              db_->GetStatistics(context, "Sc1"));
  EXPECT_EQ(reloaded.LayoutGeneration(), statistics.LayoutGeneration());
  EXPECT_EQ(reloaded, statistics);

  TlcsStatsBundle bundle;
  bundle.is_measured = statistics.IsMeasured();
  for (size_t i = 0; i < statistics.Columns(); ++i) {
    bundle.columns.push_back(statistics.Column(i));
  }
  bundle.row_sample = statistics.RowSampleDataPtr();
  bundle.functional_deps = statistics.FunctionalDepsPtr();
  ASSIGN_OR_ASSERT_FAIL(std::string, encoded, EncodeTlcsStats(bundle));
  ASSIGN_OR_ASSERT_FAIL(
      TlcsStatsBundle, decoded,
      DecodeTlcsStatsV9(encoded, table.GetSchema().ColumnCount()));
  EXPECT_EQ(decoded.columns, bundle.columns);
  EXPECT_EQ(decoded.is_measured, bundle.is_measured);

  // ADR-0011 / stats v8: older TLSTATS payloads (v5, v7) fail closed.
  for (uint64_t ver : {uint64_t{5}, uint64_t{7}}) {
    std::stringstream stream;
    Encoder encoder(stream);
    const std::vector<ColumnStats> columns{statistics.Column(0)};
    encoder << uint64_t{0x544C535441545302ULL} << ver
            << static_cast<uint64_t>(statistics.Rows()) << columns;
    EXPECT_FALSE(DecodeTlcsStatsV9(stream.str(), 1).HasValue());
    EXPECT_FALSE(Decode<ColumnStats>(stream.str()).HasValue());
  }
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(TableStatisticsTest,
       ReductionFactor_AndTransformBy_ComputesExpectedFactorsAndRows) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  const Schema& schema = table.GetSchema();

  Expression equals =
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{5})));
  EXPECT_NEAR(statistics.ReductionFactor(schema, equals), 100.0, 20.0);

  // Out-of-range constants on a non-empty column receive a 1-row floor.
  Expression out_of_range =
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{-999})));
  EXPECT_DOUBLE_EQ(statistics.ReductionFactor(schema, out_of_range), 100.0);

  // Provable contradictions and NULL-equality stay at 0 selectivity (DBL_MAX).
  Expression contradiction = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{2}))));
  EXPECT_DOUBLE_EQ(statistics.ReductionFactor(schema, contradiction),
                   std::numeric_limits<double>::max());
  Expression eq_null =
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kEquals,
                          ConstantValueExp(Value()));
  EXPECT_DOUBLE_EQ(statistics.ReductionFactor(schema, eq_null),
                   std::numeric_limits<double>::max());

  TableStatistics transformed =
      statistics.TransformBy(0, Value(int64_t{10}), Value(int64_t{19}));
  EXPECT_NEAR(static_cast<double>(transformed.Rows()), 10, 2.0);
}

TEST_F(TableStatisticsTest,
       EstimateSelectivity_ConstantOnLeft_EvaluatesReverseComparison) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  const Schema& schema = table.GetSchema();

  Expression left_equals =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{5})),
                          BinaryOperation::kEquals, ColumnValueExp("Sc1.c1"));
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, left_equals), 0.01, 0.01);

  Expression left_greater = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{50})), BinaryOperation::kGreaterThan,
      ColumnValueExp("Sc1.c1"));
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, left_greater), 0.5, 0.05);
}

TEST_F(TableStatisticsTest,
       EstimateSelectivity_NotEqualsAndLike_ReturnsExpectedSelectivity) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  const Schema& schema = table.GetSchema();

  Expression not_equals =
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(int64_t{5})));
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, not_equals), 0.99, 0.01);

  Expression like =
      BinaryExpressionExp(ColumnValueExp("Sc1.c2"), BinaryOperation::kLike,
                          ConstantValueExp(Value(std::string("%"))));
  Expression not_like =
      BinaryExpressionExp(ColumnValueExp("Sc1.c2"), BinaryOperation::kNotLike,
                          ConstantValueExp(Value(std::string("%"))));
  EXPECT_DOUBLE_EQ(statistics.EstimateSelectivity(schema, like), 1.0);
  EXPECT_DOUBLE_EQ(statistics.EstimateSelectivity(schema, not_like), 0.0);
}

TEST_F(
    TableStatisticsTest,
    EstimateSelectivity_CorrelatedRangeOnSameColumn_ComputesCombinedSelectivity) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  const Schema& schema = table.GetSchema();

  Expression equals_one =
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  Expression greater_double = BinaryExpressionExp(ColumnValueExp("Sc1.c1"),
                                                  BinaryOperation::kGreaterThan,
                                                  ConstantValueExp(Value(2.5)));
  Expression impossible_and =
      BinaryExpressionExp(equals_one, BinaryOperation::kAnd, greater_double);
  EXPECT_DOUBLE_EQ(statistics.EstimateSelectivity(schema, impossible_and), 0);

  Expression greater_one = BinaryExpressionExp(
      ColumnValueExp("Sc1.c1"), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{1})));
  Expression less_three =
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{3})));
  Expression correlated_or =
      BinaryExpressionExp(greater_one, BinaryOperation::kOr, less_three);
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, correlated_or), 0.98,
              0.05);

  Expression correlated_and =
      BinaryExpressionExp(greater_one, BinaryOperation::kAnd, less_three);
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, correlated_and), 0.03,
              0.03);
}

TEST_F(TableStatisticsTest,
       EstimateSelectivity_InExpression_ComputesExpectedSelectivity) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  const Schema& schema = table.GetSchema();

  Expression in = InExpressionExp(ColumnValueExp("Sc1.c1"),
                                  {ConstantValueExp(Value(int64_t{1})),
                                   ConstantValueExp(Value(int64_t{2}))});
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, in), 0.02, 0.01);

  Expression in_compound = InExpressionExp(
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      {ConstantValueExp(Value(int64_t{2}))});
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, in_compound), 0.25, 0.001);

  Expression in_column =
      InExpressionExp(ColumnValueExp("Sc1.c1"), {ColumnValueExp("Sc1.c2")});
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, in_column), 0.25, 0.001);
}

TEST_F(TableStatisticsTest,
       EstimateSelectivity_ColumnToColumnEquality_ReturnsExpectedSelectivity) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  const Schema& schema = table.GetSchema();

  Expression self =
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kEquals,
                          ColumnValueExp("Sc1.c1"));
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, self), 1.0, 0.001);

  Expression cross =
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kEquals,
                          ColumnValueExp("Sc1.c2"));
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, cross), 0.01, 0.01);
}

TEST_F(
    TableStatisticsTest,
    EstimateSelectivity_ConstantAndUnknownPredicates_ReturnsExpectedSelectivity) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  const Schema& schema = table.GetSchema();

  Expression constant_true = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{3})), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{3})));
  Expression constant_false = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{3})), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{4})));
  EXPECT_DOUBLE_EQ(statistics.EstimateSelectivity(schema, constant_true), 1.0);
  EXPECT_DOUBLE_EQ(statistics.EstimateSelectivity(schema, constant_false), 0.0);

  EXPECT_NEAR(statistics.EstimateSelectivity(schema, ColumnValueExp("Sc1.c1")),
              0.25, 0.001);
}

TEST_F(TableStatisticsTest,
       ScaleToRows_AndOperations_ScalesAndModifiesStatistics) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));

  TableStatistics grown = statistics.ScaleToRows(200);
  EXPECT_EQ(grown.Rows(), 200);
  EXPECT_EQ(grown.Column(0).NonNullCount(), 200);

  TableStatistics doubled = statistics * 2;
  EXPECT_EQ(doubled.Rows(), 200);

  TableStatistics merged = statistics;
  merged.Concat(statistics);
  EXPECT_EQ(merged.Rows(), 100);
  EXPECT_EQ(merged.Columns(), 6);

  TableStatistics assigned(Schema("T", {Column("x", ValueType::kInt64)}));
  std::vector<ColumnStats> columns;
  columns.emplace_back(ValueType::kInt64);
  assigned.Assign(10, std::move(columns));
  EXPECT_EQ(assigned.Rows(), 10);
  EXPECT_EQ(assigned.Columns(), 1);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST(TableStatisticsSerializationTest,
     Serialize_NewFormatRoundTrip_PreservesAllFields) {
  for (bool measured : {false, true}) {
    TlcsStatsBundle original;
    original.is_measured = measured;
    original.columns.push_back(
        measured ? ColumnStats::FromRawParts(ValueType::kInt64, 5, 0, 5, {}, {},
                                             {}, {}, 1.0, 2.236, 1.0, 8.0, 0,
                                             true, true, true)
                 : ColumnStats(ValueType::kInt64));

    ASSIGN_OR_ASSERT_FAIL(std::string, encoded, EncodeTlcsStats(original));
    ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, decoded,
                          DecodeTlcsStatsV9(encoded, 1));

    EXPECT_EQ(decoded.is_measured, measured);
    ASSERT_EQ(decoded.columns.size(), 1U);
    EXPECT_EQ(decoded.columns[0], original.columns[0]);
    EXPECT_EQ(decoded.columns[0].Type(), ValueType::kInt64);
  }
}

TEST(TableStatisticsSerializationTest,
     Deserialize_LegacyDoubleDateVarchar_ReconstructsBucketsAndCounts) {
  for (ValueType vt :
       {ValueType::kDouble, ValueType::kDate, ValueType::kVarChar}) {
    std::stringstream stream;
    Encoder encoder(stream);
    encoder << uint64_t{1} << vt << uint64_t{7} << uint64_t{6};
    // ADR-0011 / stats v8: legacy unversioned payloads fail closed.
    EXPECT_FALSE(Decode<ColumnStats>(stream.str()).HasValue());
    EXPECT_FALSE(DecodeTlcsStatsV9(stream.str(), 1).HasValue());
  }
}

TEST(TableStatisticsSerializationTest,
     Deserialize_LegacyNullColumn_FailsDecoder) {
  std::stringstream stream;
  Encoder encoder(stream);
  encoder << uint64_t{1} << ValueType::kNull;

  EXPECT_FALSE(Decode<ColumnStats>(stream.str()).HasValue());
  EXPECT_FALSE(DecodeTlcsStatsV9(stream.str(), 1).HasValue());
}

TEST(TableStatisticsSerializationTest,
     Deserialize_UnsupportedVersion_FailsDecoder) {
  for (uint64_t ver : {uint64_t{7}, uint64_t{99}}) {
    std::stringstream stream;
    Encoder encoder(stream);
    encoder << uint64_t{0x544C535441545302ULL} << ver;

    EXPECT_FALSE(Decode<ColumnStats>(stream.str()).HasValue());
    EXPECT_FALSE(DecodeTlcsStatsV9(stream.str(), 1).HasValue());
  }
}

TEST(
    TableStatisticsSerializationTest,
    EstimateRange_LegacyVarcharWithoutHistogram_FallsBackToAverageSelectivity) {
  const ColumnStats original = ColumnStats::FromRawParts(
      ValueType::kVarChar, 7, 0, 6, {}, {}, {}, {}, 1.0, 0.0, 0.0, 12.0, 2);
  ASSIGN_OR_ASSERT_FAIL(std::string, encoded, TryEncode(original));
  ASSIGN_OR_ASSERT_FAIL(ColumnStats, decoded_col, Decode<ColumnStats>(encoded));

  TableStatistics decoded(Schema("T", {Column("v", ValueType::kVarChar)}));
  decoded.Assign(7, {decoded_col});
  decoded.SetAnalyzedAtMs(123456789);
  decoded.SetModificationCount(42);

  EXPECT_EQ(decoded_col, original);
  EXPECT_DOUBLE_EQ(decoded.Column(0).AvgWidthBytes(), 12.0);
  EXPECT_EQ(decoded.Column(0).CollationId(), 2U);
  EXPECT_EQ(decoded.AnalyzedAtMs(), 123456789);
  EXPECT_EQ(decoded.ModificationCount(), 42U);

  EXPECT_DOUBLE_EQ(decoded.Column(0).EstimateEqual(Value("xyz")), 7.0 / 6.0);
  EXPECT_NEAR(
      decoded.Column(0).EstimateRange(std::nullopt, false, Value("z"), false),
      7.0 * 0.5, 0.001);
}

TEST_F(TableStatisticsTest,
       EstimateRange_WithCoercionAndEdgeCases_ReturnsAccurateEstimates) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));

  // Sc1.c3 holds 9.9, 10.9, ..., 108.9 (100 singleton buckets under the
  // 128-bucket cap), so 10.0 is absent while 10.9 is an exact singleton.
  EXPECT_DOUBLE_EQ(statistics.Column(2).EstimateEqual(Value(int64_t{10})), 0.0);
  EXPECT_DOUBLE_EQ(statistics.Column(2).EstimateEqual(Value(10.9)), 1.0);
  const ColumnStats with_ten = ColumnStats::FromRawParts(
      ValueType::kDouble, 2, 0, 2,
      {{Value(10.0), Value(10.0), 1, 1, 1},
       {Value(10.0), Value(20.0), 1, 1, 1}},
      {{Value(10.0), 1, false}}, {{Value(20.0), 1, false}}, {}, 1.0);
  EXPECT_DOUBLE_EQ(with_ten.EstimateEqual(Value(int64_t{10})), 1.0);

  EXPECT_NEAR(statistics.EstimateCount(0, Value(5.0), Value(10.0)), 6, 2);

  EXPECT_GT(statistics.Column(2).EstimateRange(std::nullopt, false, Value(50.0),
                                               false),
            0.0);
  EXPECT_LE(statistics.Column(2).EstimateRange(std::nullopt, false, Value(50.0),
                                               false),
            100.0);

  EXPECT_NEAR(statistics.Column(1).EstimateRange(std::nullopt, false,
                                                 Value("c2-30"), false),
              31, 8);

  EXPECT_DOUBLE_EQ(statistics.Column(0).EstimateRange(Value(int64_t{10}), true,
                                                      Value(int64_t{5}), true),
                   0);

  EXPECT_DOUBLE_EQ(statistics.Column(0).EstimateRange(Value(int64_t{5}), true,
                                                      Value(int64_t{5}), false),
                   0);

  EXPECT_NEAR(statistics.Column(0).EstimateRange(Value(int64_t{5}), true,
                                                 Value(int64_t{5}), true),
              1.0, 0.1);

  EXPECT_DOUBLE_EQ(
      statistics.Column(0).EstimateRange(Value(std::string("abc")), true,
                                         Value(int64_t{10}), true),
      0);

  TableStatistics huge =
      statistics.ScaleToRows(std::numeric_limits<size_t>::max());
  EXPECT_EQ(huge.Rows(), std::numeric_limits<size_t>::max());
  EXPECT_EQ(huge.Column(0).NonNullCount(), std::numeric_limits<size_t>::max());

  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(
    TableStatisticsTest,
    EstimateSelectivity_ValueSatisfiesSameAndCrossType_ComputesExpectedSelectivity) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  const Schema& schema = table.GetSchema();

  const auto col = [](std::string_view name) { return ColumnValueExp(name); };
  const auto const_v = [](const Value& v) { return ConstantValueExp(v); };
  const auto bin = [](const Expression& l, BinaryOperation op,
                      const Expression& r) {
    return BinaryExpressionExp(l, op, r);
  };
  const auto eq = [&](int64_t v) {
    return bin(col("Sc1.c1"), BinaryOperation::kEquals, const_v(Value(v)));
  };

  EXPECT_DOUBLE_EQ(statistics.EstimateSelectivity(
                       schema, bin(eq(1), BinaryOperation::kAnd,
                                   bin(col("Sc1.c1"), BinaryOperation::kEquals,
                                       const_v(Value(2.5))))),
                   0);

  EXPECT_NEAR(statistics.EstimateSelectivity(
                  schema, bin(eq(1), BinaryOperation::kAnd,
                              bin(col("Sc1.c1"), BinaryOperation::kNotEquals,
                                  const_v(Value(2.5))))),
              0.01, 0.01);

  EXPECT_NEAR(statistics.EstimateSelectivity(
                  schema, bin(eq(1), BinaryOperation::kAnd,
                              bin(col("Sc1.c1"), BinaryOperation::kLessThan,
                                  const_v(Value(2.5))))),
              0.01, 0.01);

  EXPECT_NEAR(
      statistics.EstimateSelectivity(
          schema, bin(eq(1), BinaryOperation::kAnd,
                      bin(col("Sc1.c1"), BinaryOperation::kLessThanEquals,
                          const_v(Value(2.5))))),
      0.01, 0.01);

  EXPECT_NEAR(
      statistics.EstimateSelectivity(
          schema, bin(eq(1), BinaryOperation::kAnd,
                      bin(col("Sc1.c1"), BinaryOperation::kGreaterThanEquals,
                          const_v(Value(0.5))))),
      0.01, 0.01);

  EXPECT_DOUBLE_EQ(
      statistics.EstimateSelectivity(
          schema,
          bin(bin(col("Sc1.c1"), BinaryOperation::kEquals, const_v(Value(2.5))),
              BinaryOperation::kAnd,
              bin(col("Sc1.c1"), BinaryOperation::kLessThan,
                  const_v(Value(1))))),
      0);

  EXPECT_DOUBLE_EQ(
      statistics.EstimateSelectivity(
          schema, bin(eq(1), BinaryOperation::kAnd,
                      bin(col("Sc1.c1"), BinaryOperation::kNotEquals,
                          const_v(Value(int64_t{1}))))),
      0);
  EXPECT_DOUBLE_EQ(
      statistics.EstimateSelectivity(
          schema, bin(eq(1), BinaryOperation::kAnd,
                      bin(col("Sc1.c1"), BinaryOperation::kLessThan,
                          const_v(Value(int64_t{1}))))),
      0);
  EXPECT_NEAR(
      statistics.EstimateSelectivity(
          schema, bin(eq(1), BinaryOperation::kAnd,
                      bin(col("Sc1.c1"), BinaryOperation::kLessThanEquals,
                          const_v(Value(int64_t{1}))))),
      0.01, 0.01);
  EXPECT_DOUBLE_EQ(
      statistics.EstimateSelectivity(
          schema, bin(eq(1), BinaryOperation::kAnd,
                      bin(col("Sc1.c1"), BinaryOperation::kGreaterThan,
                          const_v(Value(int64_t{1}))))),
      0);
  EXPECT_NEAR(
      statistics.EstimateSelectivity(
          schema, bin(eq(1), BinaryOperation::kAnd,
                      bin(col("Sc1.c1"), BinaryOperation::kGreaterThanEquals,
                          const_v(Value(int64_t{1}))))),
      0.01, 0.01);

  Expression greater_one = bin(col("Sc1.c1"), BinaryOperation::kGreaterThan,
                               const_v(Value(int64_t{1})));
  EXPECT_DOUBLE_EQ(statistics.EstimateSelectivity(
                       schema, bin(greater_one, BinaryOperation::kAnd, eq(1))),
                   0);
  EXPECT_NEAR(statistics.EstimateSelectivity(
                  schema, bin(greater_one, BinaryOperation::kOr, eq(1))),
              0.99, 0.01);

  EXPECT_DOUBLE_EQ(
      statistics.EstimateSelectivity(
          schema, bin(eq(1), BinaryOperation::kAnd,
                      bin(const_v(Value(int64_t{5})),
                          BinaryOperation::kLessThan, col("Sc1.c1")))),
      0);
  EXPECT_DOUBLE_EQ(
      statistics.EstimateSelectivity(
          schema, bin(eq(1), BinaryOperation::kAnd,
                      bin(const_v(Value(int64_t{5})),
                          BinaryOperation::kLessThanEquals, col("Sc1.c1")))),
      0);
  EXPECT_NEAR(
      statistics.EstimateSelectivity(
          schema, bin(eq(1), BinaryOperation::kAnd,
                      bin(const_v(Value(int64_t{5})),
                          BinaryOperation::kGreaterThanEquals, col("Sc1.c1")))),
      0.01, 0.01);

  Expression same = bin(eq(1), BinaryOperation::kAnd, eq(1));
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, same), 0.01, 0.01);

  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(
    TableStatisticsTest,
    EstimateSelectivity_NotXorAndFallbackPredicates_ReturnsExpectedSelectivity) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  const Schema& schema = table.GetSchema();

  Expression equals_one =
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  Expression not_equals_one =
      UnaryExpressionExp(equals_one, UnaryOperation::kNot);
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, not_equals_one), 0.99,
              0.01);

  Expression greater_ten = BinaryExpressionExp(
      ColumnValueExp("Sc1.c1"), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{10})));
  Expression xor_pred =
      BinaryExpressionExp(equals_one, BinaryOperation::kXor, greater_ten);
  EXPECT_GT(statistics.EstimateSelectivity(schema, xor_pred), 0.0);
  EXPECT_LE(statistics.EstimateSelectivity(schema, xor_pred), 1.0);

  Expression equals_name =
      BinaryExpressionExp(ColumnValueExp("Sc1.c2"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(std::string("c2-0"))));
  Expression or_columns =
      BinaryExpressionExp(equals_one, BinaryOperation::kOr, equals_name);
  EXPECT_GT(statistics.EstimateSelectivity(schema, or_columns), 0.0);

  Expression or_column_child = BinaryExpressionExp(
      equals_one, BinaryOperation::kOr, ColumnValueExp("Sc1.c1"));
  EXPECT_GT(statistics.EstimateSelectivity(schema, or_column_child), 0.0);

  Expression column_compare =
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kLessThan,
                          ColumnValueExp("Sc1.c2"));
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, column_compare), 0.25,
              0.001);

  Expression arithmetic =
      BinaryExpressionExp(ColumnValueExp("Sc1.c1"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{5})));
  EXPECT_DOUBLE_EQ(statistics.EstimateSelectivity(schema, arithmetic), 1.0);

  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(TableStatisticsTest,
       EstimateSelectivity_IsNotNull_ReturnsExpectedSelectivity) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc2"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc2"));
  const Schema& schema = table.GetSchema();

  Expression is_not_null =
      UnaryExpressionExp(ColumnValueExp("Sc2.d4"), UnaryOperation::kIsNotNull);
  EXPECT_NEAR(statistics.EstimateSelectivity(schema, is_not_null), 1.0, 0.001);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(TableStatisticsTest, EstimateCount_InvalidColumnIndex_Aborts) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));

  // The engine runs background threads (WAL flush / checkpoint), so the
  // default "fast" death-test style forks a multi-threaded child and
  // intermittently loses the CHECK message (gtest: "died but not with
  // expected error"). The threadsafe style re-executes the binary in a
  // single-threaded child, making the message capture deterministic.
  testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_DEATH(std::ignore = statistics.EstimateCount(3, Value(0), Value(1)),
               "statistics column index");
  EXPECT_DEATH(std::ignore = statistics.EstimateCount(-1, Value(0), Value(1)),
               "statistics column index");
  testing::FLAGS_gtest_death_test_style = "fast";
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(TableStatisticsTest,
       Concat_IntoEmptyStatistics_AdoptsRowCountAndColumns) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));

  TableStatistics empty(Schema("E", {}));
  ASSERT_EQ(empty.Columns(), 0);
  empty.Concat(statistics);

  EXPECT_EQ(empty.Rows(), statistics.Rows());
  EXPECT_EQ(empty.Columns(), statistics.Columns());
  ASSERT_SUCCESS(context.PreCommit());
}

TEST(TableStatisticsResolveColumnTest,
     EstimateSelectivity_SchemaQualifiedFallback_ResolvesColumn) {
  Schema schema("Sc1", {Column(ColumnName("X", "c1"), ValueType::kInt64)});
  TableStatistics statistics(schema);
  std::vector<ColumnStats> columns;
  columns.emplace_back(ValueType::kInt64);
  statistics.Assign(10, std::move(columns));

  Expression equals =
      BinaryExpressionExp(ColumnValueExp("X.c1"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{5})));

  const double selectivity = statistics.EstimateSelectivity(schema, equals);
  EXPECT_GE(selectivity, 0.0);
  EXPECT_LE(selectivity, 1.0);
}

TEST_F(
    TableStatisticsTest,
    EstimateSelectivity_AndFallbackAndValueSatisfiesDefaults_ComputesExpectedSelectivity) {
  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "Sc1"));
  ASSIGN_OR_ASSERT_FAIL_CONST(TableStatistics, statistics,
                              db_->GetStatistics(context, "Sc1"));
  const Schema& schema = table.GetSchema();

  const auto col = [](std::string_view name) { return ColumnValueExp(name); };
  const auto const_v = [](const Value& v) { return ConstantValueExp(v); };
  const auto bin = [](const Expression& l, BinaryOperation op,
                      const Expression& r) {
    return BinaryExpressionExp(l, op, r);
  };
  const auto eq = [&](int64_t v) {
    return bin(col("Sc1.c1"), BinaryOperation::kEquals, const_v(Value(v)));
  };

  Expression equals_name = bin(col("Sc1.c2"), BinaryOperation::kEquals,
                               const_v(Value(std::string("c2-0"))));
  EXPECT_NEAR(statistics.EstimateSelectivity(
                  schema, bin(eq(1), BinaryOperation::kAnd, equals_name)),
              0.01 * 0.01, 0.01);

  Expression five_equals_five =
      bin(const_v(Value(int64_t{5})), BinaryOperation::kEquals,
          const_v(Value(int64_t{5})));
  EXPECT_NEAR(statistics.EstimateSelectivity(
                  schema, bin(eq(1), BinaryOperation::kAnd, five_equals_five)),
              0.01, 0.01);

  Expression like_double =
      bin(col("Sc1.c1"), BinaryOperation::kLike, const_v(Value(2.5)));
  EXPECT_DOUBLE_EQ(statistics.EstimateSelectivity(
                       schema, bin(eq(1), BinaryOperation::kAnd, like_double)),
                   0);
  Expression like_int =
      bin(col("Sc1.c1"), BinaryOperation::kLike, const_v(Value(int64_t{1})));
  EXPECT_DOUBLE_EQ(statistics.EstimateSelectivity(
                       schema, bin(eq(1), BinaryOperation::kAnd, like_int)),
                   0);

  ASSERT_SUCCESS(context.PreCommit());
}

TEST(
    TableStatisticsResolveColumnTest,
    EstimateSelectivity_UnknownSchemaQualifiedColumn_ReturnsFallbackSelectivity) {
  Schema schema("Sc1", {Column(ColumnName("X", "c1"), ValueType::kInt64)});
  TableStatistics statistics(schema);
  std::vector<ColumnStats> columns;
  columns.emplace_back(ValueType::kInt64);
  statistics.Assign(10, std::move(columns));

  Expression equals =
      BinaryExpressionExp(ColumnValueExp("X.missing"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{5})));

  EXPECT_NEAR(statistics.EstimateSelectivity(schema, equals), 0.25, 0.001);
}

TEST_F(TableStatisticsTest,
       Update_HighCardinalityColumn_StaysBoundedAndAccurate) {
  constexpr int kUniqueRows = 5000;
  constexpr int kHeavyRows = 1000;
  {
    TransactionContext context = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, table,
        db_->CreateTable(
            context, Schema("HighCard", {Column("v", ValueType::kInt64),
                                         Column("skew", ValueType::kInt64)})));
    for (int i = 0; i < kUniqueRows; ++i) {
      ASSERT_SUCCESS(table
                         .Insert(context.txn_,
                                 Row({Value(int64_t{i}), Value(int64_t{42})}))
                         .GetStatus());
    }
    for (int i = 0; i < kHeavyRows; ++i) {
      ASSERT_SUCCESS(table
                         .Insert(context.txn_, Row({Value(int64_t{999999}),
                                                    Value(int64_t{42})}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(context.PreCommit());
  }

  TransactionContext context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(context, "HighCard"));
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, statistics,
                        db_->GetStatistics(context, "HighCard"));
  ASSERT_SUCCESS(statistics.Update(context.txn_, table));

  EXPECT_EQ(statistics.Rows(), static_cast<size_t>(kUniqueRows + kHeavyRows));
  const ColumnStats& values = statistics.Column(0);
  EXPECT_EQ(values.NonNullCount(),
            static_cast<size_t>(kUniqueRows + kHeavyRows));
  EXPECT_EQ(values.NullCount(), 0U);

  EXPECT_GE(values.Distinct(), 2000U);
  EXPECT_LE(values.Distinct(), 6000U);

  ASSERT_FALSE(values.MostCommonValues().empty());
  EXPECT_EQ(values.MostCommonValues().front().value, Value(int64_t{999999}));
  EXPECT_GE(values.MostCommonValues().front().count, 500U);
  EXPECT_LE(values.MostCommonValues().front().count, 1500U);
  EXPECT_NEAR(values.EstimateEqual(Value(int64_t{999999})),
              static_cast<double>(kHeavyRows), 500.0);

  ASSERT_FALSE(values.LowestValues().empty());
  EXPECT_EQ(values.LowestValues().front().value, Value(int64_t{0}));
  ASSERT_EQ(values.HighestValues().size(), kBoundaryValueCount);
  EXPECT_EQ(values.HighestValues().front().value,
            Value(int64_t{kUniqueRows - kBoundaryValueCount + 1}));
  EXPECT_EQ(values.HighestValues().back().value, Value(int64_t{999999}));

  EXPECT_FALSE(values.Histogram().empty());
  EXPECT_LE(values.Histogram().size(), kHistogramBucketCount);

  const ColumnStats& skew = statistics.Column(1);
  EXPECT_EQ(skew.Distinct(), 1U);
  EXPECT_EQ(skew.MostCommonValues().front().value, Value(int64_t{42}));
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(TableStatisticsTest,
       Update_LongVarcharAndScaleOverflow_TruncatesAndClamps) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      db_->CreateTable(ctx, Schema("LongStrTable",
                                   {Column("long_col", ValueType::kVarChar)})));
  std::string long_str_1(100, 'a');
  std::string long_str_2(100, 'b');
  ASSERT_SUCCESS(
      tbl.Insert(ctx.txn_, Row({Value(std::move(long_str_1))})).GetStatus());
  ASSERT_SUCCESS(
      tbl.Insert(ctx.txn_, Row({Value(std::move(long_str_2))})).GetStatus());

  TableStatistics stats(tbl.GetSchema());
  ASSERT_SUCCESS(stats.Update(ctx.txn_, tbl));
  const ColumnStats& cs = stats.Column(0);
  EXPECT_EQ(cs.NonNullCount(), 2U);
  ASSERT_FALSE(cs.LowestValues().empty());
  EXPECT_LE(cs.LowestValues().front().value.value.varchar_value.size(), 64U);

  ColumnStats scaled = cs;
  scaled *= 1e30;
  EXPECT_EQ(scaled.NonNullCount(), std::numeric_limits<size_t>::max());
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableStatisticsTest, DistinctEstimateIsMonotoneAndDeduplicatesKeys) {
  auto ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, table,
      db_->CreateTable(ctx, Schema("joint", {Column("a", ValueType::kInt64),
                                             Column("b", ValueType::kInt64)})));
  for (int i = 0; i < 100; ++i) {
    ASSERT_SUCCESS(
        table.Insert(ctx.txn_, Row({Value(i % 10), Value(i % 5)})).GetStatus());
  }
  TableStatistics stats(table.GetSchema());
  ASSERT_SUCCESS(stats.Update(ctx.txn_, table));
  EXPECT_DOUBLE_EQ(stats.EstimateDistinctRows({}), 1.0);
  EXPECT_DOUBLE_EQ(stats.EstimateDistinctRows({0}), 10.0);
  EXPECT_DOUBLE_EQ(stats.EstimateDistinctRows({0, 0}), 10.0);
  EXPECT_GE(stats.EstimateDistinctRows({0, 1}), 10.0);
  EXPECT_LE(stats.EstimateDistinctRows({0, 1}), 50.0);
  EXPECT_DOUBLE_EQ(stats.EstimateDistinctRows({0, 1}),
                   stats.EstimateDistinctRows({1, 0}));
}

TEST_F(TableStatisticsTest, JoinEstimateUsesSkewNullsAndDisjointDomains) {
  auto ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, table,
      db_->CreateTable(ctx, Schema("skew", {Column("a", ValueType::kInt64),
                                            Column("b", ValueType::kInt64),
                                            Column("c", ValueType::kInt64)})));
  for (int i = 0; i < 10; ++i) {
    ASSERT_SUCCESS(
        table
            .Insert(ctx.txn_, Row({i < 8 ? Value(1) : Value(),
                                   i < 3 ? Value(1) : Value(), Value(2)}))
            .GetStatus());
  }
  TableStatistics stats(table.GetSchema());
  ASSERT_SUCCESS(stats.Update(ctx.txn_, table));
  EXPECT_DOUBLE_EQ(stats.Column(0).EstimateJoinMatches(stats.Column(1)), 24.0);
  EXPECT_DOUBLE_EQ(stats.Column(0).EstimateJoinMatches(stats.Column(1), true),
                   38.0);
  EXPECT_DOUBLE_EQ(stats.Column(1).EstimateJoinMatches(stats.Column(0)), 24.0);
  EXPECT_DOUBLE_EQ(stats.Column(0).EstimateJoinMatches(stats.Column(2)), 0.0);
  EXPECT_DOUBLE_EQ(
      stats.Column(0).EstimateJoinMatches(ColumnStats(ValueType::kInt64)), 0.0);
}

TEST_F(TableStatisticsTest, UnmeasuredColumnStaysNeutralNeverEmpty) {
  // A computed projection column (or a stats-less schema) arrives as a typed
  // ColumnStats with no measured mass. Estimates over it must stay neutral:
  // a zero here used to read as a proven-empty relation and collapse every
  // row estimate above the projection.
  const Schema schema("unmeasured", {Column("a", ValueType::kInt64),
                                     Column("b", ValueType::kVarChar),
                                     Column("c", ValueType::kInt64)});
  TableStatistics stats(schema);
  stats.Assign(
      1000, {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kVarChar),
             ColumnStats(ValueType::kInt64)});

  Expression equals = BinaryExpressionExp(ColumnValueExp("unmeasured.a"),
                                          BinaryOperation::kEquals,
                                          ConstantValueExp(Value(int64_t{7})));
  const double equal_sel = stats.EstimateSelectivity(schema, equals);
  EXPECT_GT(equal_sel, 0.0);
  EXPECT_LE(equal_sel, 0.25);

  Expression below = BinaryExpressionExp(ColumnValueExp("unmeasured.a"),
                                         BinaryOperation::kLessThan,
                                         ConstantValueExp(Value(int64_t{7})));
  EXPECT_NEAR(stats.EstimateSelectivity(schema, below), 1.0 / 3.0, 1e-9);

  Expression like = BinaryExpressionExp(ColumnValueExp("unmeasured.b"),
                                        BinaryOperation::kLike,
                                        ConstantValueExp(Value("prefix%")));
  EXPECT_GT(stats.EstimateSelectivity(schema, like), 0.0);

  Expression same_table = BinaryExpressionExp(ColumnValueExp("unmeasured.a"),
                                              BinaryOperation::kEquals,
                                              ColumnValueExp("unmeasured.c"));
  EXPECT_NEAR(stats.EstimateSelectivity(schema, same_table), 0.1, 1e-9);

  // The neutral estimate keeps derived row counts alive instead of zeroing
  // them: Filter over the unmeasured column must not report an empty table.
  EXPECT_GT(stats.Filter(schema, equals).Rows(), 0U);

  // A range count over an unmeasured column also stays away from zero (and
  // away from a free full-table claim).
  const double ranged =
      stats.EstimateCount(0, Value(int64_t{10}), Value(int64_t{20}));
  EXPECT_GT(ranged, 0.0);
  EXPECT_LT(ranged, 1000.0);
  EXPECT_DOUBLE_EQ(stats.EstimateCount(0, Value(), Value()), 1000.0);

  // A genuinely measured all-NULL column is NOT unmeasured: it keeps the
  // exact zero-match estimate for equality on a non-NULL constant.
  {
    auto ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, table,
        db_->CreateTable(ctx,
                         Schema("allnull", {Column("n", ValueType::kInt64)})));
    for (int i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(table.Insert(ctx.txn_, Row({Value()})).GetStatus());
    }
    TableStatistics measured(table.GetSchema());
    ASSERT_SUCCESS(measured.Update(ctx.txn_, table));
    EXPECT_FALSE(measured.Column(0).Unmeasured());
    Expression null_equals = BinaryExpressionExp(
        ColumnValueExp("allnull.n"), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{1})));
    EXPECT_DOUBLE_EQ(
        measured.EstimateSelectivity(table.GetSchema(), null_equals), 0.0);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(TableStatisticsTest, FilterPreservesNullSkewForNullPredicates) {
  auto ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, table,
      db_->CreateTable(ctx, Schema("skew", {Column("a", ValueType::kInt64)})));
  for (int i = 0; i < 80; ++i) {
    ASSERT_SUCCESS(table.Insert(ctx.txn_, Row({Value()})).GetStatus());
  }
  for (int i = 0; i < 20; ++i) {
    ASSERT_SUCCESS(
        table.Insert(ctx.txn_, Row({Value(int64_t{i})})).GetStatus());
  }
  TableStatistics stats(table.GetSchema());
  ASSERT_SUCCESS(stats.Update(ctx.txn_, table));
  const Schema& schema = table.GetSchema();
  const Expression is_null =
      UnaryExpressionExp(ColumnValueExp("skew.a"), UnaryOperation::kIsNull);
  const Expression is_not_null =
      UnaryExpressionExp(ColumnValueExp("skew.a"), UnaryOperation::kIsNotNull);
  const Expression both =
      BinaryExpressionExp(is_null, BinaryOperation::kAnd, is_not_null);

  const TableStatistics only_nulls = stats.Filter(schema, is_null);
  const TableStatistics only_non_nulls = stats.Filter(schema, is_not_null);
  const TableStatistics impossible = stats.Filter(schema, both);

  EXPECT_EQ(only_nulls.Rows(), 80U);
  EXPECT_EQ(only_nulls.Column(0).NullCount(), 80U);
  EXPECT_EQ(only_nulls.Column(0).NonNullCount(), 0U);
  EXPECT_DOUBLE_EQ(only_nulls.EstimateSelectivity(schema, is_null), 1.0);
  EXPECT_DOUBLE_EQ(only_nulls.EstimateSelectivity(schema, is_not_null), 0.0);

  EXPECT_EQ(only_non_nulls.Rows(), 20U);
  EXPECT_EQ(only_non_nulls.Column(0).NullCount(), 0U);
  EXPECT_EQ(only_non_nulls.Column(0).NonNullCount(), 20U);
  EXPECT_DOUBLE_EQ(only_non_nulls.EstimateSelectivity(schema, is_not_null),
                   1.0);
  EXPECT_DOUBLE_EQ(only_non_nulls.EstimateSelectivity(schema, is_null), 0.0);

  EXPECT_EQ(impossible.Rows(), 0U);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(TableStatisticsTest, OversizedBytesValuesCompactAndSerialize) {
  auto ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, table,
      db_->CreateTable(ctx,
                       Schema("big_bytes", {Column("k", ValueType::kInt64),
                                            Column("b", ValueType::kBytes)})));
  ASSERT_SUCCESS(
      table
          .Insert(ctx.txn_, Row({Value(int64_t{1}),
                                 Value::Bytes(std::string(80000, 'x'))}))
          .GetStatus());
  ASSERT_SUCCESS(
      table
          .Insert(ctx.txn_, Row({Value(int64_t{2}),
                                 Value::Bytes(std::string(70000, 'y'))}))
          .GetStatus());

  TableStatistics stats(table.GetSchema());
  ASSERT_SUCCESS(stats.Update(ctx.txn_, table));
  TlcsStatsBundle bundle;
  bundle.columns = {stats.Column(0), stats.Column(1)};
  bundle.row_sample = stats.RowSampleDataPtr();
  bundle.functional_deps = stats.FunctionalDepsPtr();
  bundle.is_measured = stats.IsMeasured();
  ASSIGN_OR_ASSERT_FAIL(std::string, encoded, EncodeTlcsStats(bundle));
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, decoded_bundle,
                        DecodeTlcsStatsV9(encoded, 2));
  TableStatistics decoded(table.GetSchema());
  decoded.Assign(stats.Rows(), decoded_bundle.columns, stats.LayoutGeneration(),
                 decoded_bundle.is_measured, decoded_bundle.row_sample,
                 decoded_bundle.functional_deps);

  EXPECT_EQ(decoded.Rows(), 2U);
  EXPECT_EQ(decoded.Column(1).NonNullCount(), 2U);
  EXPECT_EQ(decoded.Column(1).NullCount(), 0U);
  EXPECT_FALSE(decoded.Column(1).LowestValues().empty());
  EXPECT_LE(
      decoded.Column(1).LowestValues()[0].value.value.varchar_value.size(),
      64U);
  EXPECT_EQ(decoded.Column(1).LowestValues()[0].value.type, ValueType::kBytes);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(TableStatisticsTest,
       EstimateSelectivity_SingleColumnRangeAndUsesEstimateRange) {
  TransactionContext ctx = db_->BeginContext();
  Schema sc("range_tbl",
            {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->CreateTable(ctx, sc));
  for (int64_t i = 0; i < 1000; ++i) {
    ASSERT_SUCCESS(
        table.Insert(ctx.txn_, Row({Value(i), Value(i % 10)})).GetStatus());
  }
  TableStatistics stats(sc);
  ASSERT_SUCCESS(stats.Update(ctx.txn_, table));

  const auto bin = [](const Expression& l, BinaryOperation op,
                      const Expression& r) {
    return BinaryExpressionExp(l, op, r);
  };
  const Expression a_ge_100 =
      bin(ColumnValueExp("a"), BinaryOperation::kGreaterThanEquals,
          ConstantValueExp(Value(int64_t{100})));
  const Expression a_lt_200 =
      bin(ColumnValueExp("a"), BinaryOperation::kLessThan,
          ConstantValueExp(Value(int64_t{200})));
  const Expression b_eq_5 = bin(ColumnValueExp("b"), BinaryOperation::kEquals,
                                ConstantValueExp(Value(int64_t{5})));
  const Expression contradictory =
      bin(bin(ColumnValueExp("a"), BinaryOperation::kGreaterThanEquals,
              ConstantValueExp(Value(int64_t{500}))),
          BinaryOperation::kAnd,
          bin(ColumnValueExp("a"), BinaryOperation::kLessThanEquals,
              ConstantValueExp(Value(int64_t{100}))));

  const double between_sel = stats.EstimateSelectivity(
      sc, bin(a_ge_100, BinaryOperation::kAnd, a_lt_200));
  const double nested_and_sel = stats.EstimateSelectivity(
      sc, bin(bin(b_eq_5, BinaryOperation::kAnd, a_ge_100),
              BinaryOperation::kAnd, a_lt_200));
  const double contra_sel = stats.EstimateSelectivity(sc, contradictory);

  EXPECT_NEAR(between_sel, 0.10, 0.03);
  EXPECT_NEAR(nested_and_sel, 0.01, 0.005);
  EXPECT_DOUBLE_EQ(contra_sel, 0.0);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(TableStatisticsTest, FullStringHllNdvAndUtf8SafePrefixTruncation) {
  TransactionContext ctx = db_->BeginContext();
  Schema sc("url_utf8_tbl", {Column("url", ValueType::kVarChar),
                             Column("utf8_text", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->CreateTable(ctx, sc));
  const std::string kPrefix =
      "https://example.com/very/long/shared/prefix/exceeding/sixty/four/bytes/";
  // 62 ASCII bytes + 3-byte UTF-8 'あ' (E3 81 82) straddles byte 64.
  const std::string kUtf8Str =
      std::string(62, 'a') + "\xE3\x81\x82\xE3\x81\x84\xE3\x81\x86";
  constexpr int kRows = 5000;
  for (int i = 0; i < kRows; ++i) {
    ASSERT_SUCCESS(
        table
            .Insert(ctx.txn_, Row({Value(kPrefix + std::to_string(i)),
                                   Value(std::string(kUtf8Str))}))
            .GetStatus());
  }

  TableStatistics stats(sc);
  ASSERT_SUCCESS(stats.Update(ctx.txn_, table));

  EXPECT_EQ(stats.Rows(), static_cast<size_t>(kRows));
  EXPECT_GE(stats.Column(0).Distinct(), 4500U);
  EXPECT_LE(stats.Column(0).Distinct(), 5500U);
  EXPECT_EQ(stats.Column(1).Distinct(), 1U);
  ASSERT_FALSE(stats.Column(1).LowestValues().empty());
  const std::string_view stored =
      stats.Column(1).LowestValues().front().value.value.varchar_value;
  EXPECT_EQ(stored.size(), 62U);
  EXPECT_EQ(stored, std::string(62, 'a'));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(TableStatisticsTest,
       ParallelAnalyzePreservesExactCorrelationBoundsAndNdv) {
  TransactionContext ctx = db_->BeginContext();
  Schema sc("parallel_stats_tbl", {Column("asc_id", ValueType::kInt64),
                                   Column("desc_id", ValueType::kInt64),
                                   Column("long_cat", ValueType::kVarChar),
                                   Column("pad", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->CreateTable(ctx, sc));
  const std::string kLongPrefix =
      "shared-prefix-exceeding-sixty-four-bytes-boundary-for-v8-stats-test-";
  const std::string kPad(220, 'p');
  constexpr int64_t kRows = 6000;
  for (int64_t i = 0; i < kRows; ++i) {
    ASSERT_SUCCESS(
        table
            .Insert(ctx.txn_, Row({Value(i), Value(kRows - 1 - i),
                                   Value(kLongPrefix + std::to_string(i % 200)),
                                   Value(std::string(kPad))}))
            .GetStatus());
  }
  ASSERT_SUCCESS(ctx.PreCommit());

  TransactionContext ro = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, ro_table,
                              db_->GetTable(ro, "parallel_stats_tbl"));
  const auto morsels = ro_table.BuildScanMorsels(ro.txn_, 8);
  ASSERT_GE(morsels.size(), 2U);
  TableStatistics stats(sc);
  ASSERT_SUCCESS(stats.Update(ro.txn_, ro_table));

  EXPECT_EQ(stats.Rows(), static_cast<size_t>(kRows));
  EXPECT_DOUBLE_EQ(stats.Column(0).Correlation(), 1.0);
  EXPECT_TRUE(stats.Column(0).IsNonDecreasing());
  EXPECT_DOUBLE_EQ(stats.Column(1).Correlation(), -1.0);
  EXPECT_FALSE(stats.Column(1).IsNonDecreasing());
  ASSERT_FALSE(stats.Column(0).LowestValues().empty());
  EXPECT_EQ(stats.Column(0).LowestValues().front().value, Value(int64_t{0}));
  EXPECT_EQ(stats.Column(0).LowestValues().front().count, 1U);
  ASSERT_FALSE(stats.Column(0).HighestValues().empty());
  EXPECT_EQ(stats.Column(0).HighestValues().back().value,
            Value(int64_t{kRows - 1}));
  EXPECT_EQ(stats.Column(0).HighestValues().back().count, 1U);
  EXPECT_GE(stats.Column(0).Distinct(), 5400U);
  EXPECT_LE(stats.Column(0).Distinct(), static_cast<size_t>(kRows));
  EXPECT_EQ(stats.Column(2).Distinct(), 200U);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(StreamingStatsCollectorCollationTest,
     AddVarCharPreservesCollationAndFoldsCaseInsensitiveNdv) {
  Column ci_col("ci_name", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin_col("bin_name", ValueType::kVarChar);
  bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  const Schema schema("coll_tbl", {ci_col, bin_col});
  StreamingStatsCollector stream(schema);
  StreamingStatsCollector row_based(schema);

  const std::vector<std::pair<std::string, std::string>> rows = {
      {"Alice", "Alice"}, {"alice", "alice"}, {"ALICE", "ALICE"},
      {"Bob", "Bob"},     {"bob", "bob"},
  };
  for (const auto& [ci_val, bin_val] : rows) {
    stream.BeginRow();
    stream.AddVarChar(0, ci_val);
    stream.AddVarChar(1, bin_val);
    row_based.AddRow(Row(
        {Value(std::string(ci_val))
             .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive)),
         Value(std::string(bin_val))
             .WithCollation(static_cast<uint8_t>(Collation::kBinary))}));
  }

  const auto stream_stats = stream.FinishStats();
  const auto row_stats = row_based.FinishStats();

  ASSERT_EQ(stream_stats.size(), 2U);
  ASSERT_EQ(row_stats.size(), 2U);
  EXPECT_EQ(stream_stats[0].Distinct(), 2U);
  EXPECT_EQ(row_stats[0].Distinct(), 2U);
  ASSERT_EQ(stream_stats[0].MostCommonValues().size(), 2U);
  EXPECT_EQ(stream_stats[0].MostCommonValues()[0].count, 3U);
  EXPECT_EQ(stream_stats[0].MostCommonValues()[1].count, 2U);
  EXPECT_EQ(stream_stats[0].MostCommonValues()[0].value.Collation(),
            static_cast<uint8_t>(Collation::kCaseInsensitive));
  EXPECT_EQ(stream_stats[0].LowestValues().front().value.Collation(),
            static_cast<uint8_t>(Collation::kCaseInsensitive));
  EXPECT_EQ(stream_stats[1].Distinct(), 5U);
  EXPECT_EQ(row_stats[1].Distinct(), 5U);
  EXPECT_EQ(stream_stats[1].LowestValues().front().value.Collation(),
            static_cast<uint8_t>(Collation::kBinary));
}

TEST(StreamingStatsCollectorCollationTest,
     AddVarCharFoldsLongPrefixedStringsInHll) {
  Column ci_col("ci_long", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema("coll_long_tbl", {ci_col});
  StreamingStatsCollector collector(schema);
  const std::string lower_prefix =
      "shared-prefix-exceeding-sixty-four-bytes-boundary-for-hll-folding-";
  const std::string upper_prefix =
      "SHARED-PREFIX-EXCEEDING-SIXTY-FOUR-BYTES-BOUNDARY-FOR-HLL-FOLDING-";

  for (int i = 0; i < 500; ++i) {
    const std::string suffix = "item-" + std::to_string(i);
    const std::string upper_suffix = "ITEM-" + std::to_string(i);
    collector.BeginRow();
    collector.AddVarChar(0, lower_prefix + suffix);
    collector.BeginRow();
    collector.AddVarChar(0, upper_prefix + upper_suffix);
  }

  const auto stats = collector.FinishStats();

  ASSERT_EQ(stats.size(), 1U);
  EXPECT_GE(stats[0].Distinct(), 420U);
  EXPECT_LE(stats[0].Distinct(), 580U);
  ASSERT_FALSE(stats[0].LowestValues().empty());
  EXPECT_EQ(stats[0].LowestValues().front().value.Collation(),
            static_cast<uint8_t>(Collation::kCaseInsensitive));
}

TEST(LpBoundScalingTest,
     UnmeasuredL2ReturnsZeroAndScaleDownInvalidatesWithoutShrinking) {
  const auto unmeasured = ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0,
                                                    500, {}, {}, {}, {}, 0.0);
  const auto with_mcv_only = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 500, {}, {}, {}, {{Value(1), 500}}, 0.0);

  EXPECT_DOUBLE_EQ(unmeasured.DegreeL2Norm(), 0.0);
  EXPECT_DOUBLE_EQ(with_mcv_only.DegreeL2Norm(), 0.0);
  EXPECT_DOUBLE_EQ(with_mcv_only.DegreeLinfNorm(), 500.0);

  const Schema schema("skew_tbl", {Column("k", ValueType::kInt64)});
  StreamingStatsCollector collector(schema);
  for (int i = 0; i < 500; ++i) {
    collector.AddRow(Row({Value(int64_t{1})}));
  }
  for (int i = 2; i <= 1501; ++i) {
    collector.AddRow(Row({Value(int64_t{i})}));
  }
  TableStatistics base(schema);
  base.Assign(static_cast<size_t>(collector.RowCount()),
              collector.FinishStats());
  const double orig_l2 = base.Column(0).DegreeL2Norm();
  ASSERT_GT(orig_l2, 500.0);

  const TableStatistics card_down = base.ScaleCardinality(500);
  const TableStatistics subset_down =
      base.ScaleCardinality(500, /*is_subset=*/true);
  const TableStatistics subset_tiny =
      base.ScaleCardinality(10, /*is_subset=*/true);
  const TableStatistics subset_up =
      base.ScaleCardinality(4000, /*is_subset=*/true);
  const TableStatistics rows_down = base.ScaleToRows(500);
  const TableStatistics card_same = base.ScaleCardinality(2000);
  const TableStatistics rows_same = base.ScaleToRows(2000);
  const TableStatistics card_up = base.ScaleCardinality(4000);
  const TableStatistics rows_up = base.ScaleToRows(4000);
  const TableStatistics rows_zero = base.ScaleToRows(0);

  EXPECT_TRUE(base.Column(0).NormsExactUpper());
  EXPECT_FALSE(card_down.Column(0).NormsExactUpper());
  EXPECT_DOUBLE_EQ(card_down.Column(0).DegreeL2Norm(), 0.0);
  EXPECT_DOUBLE_EQ(card_down.Column(0).DegreeLinfNorm(), 500.0);
  EXPECT_TRUE(subset_down.Column(0).NormsExactUpper());
  EXPECT_DOUBLE_EQ(subset_down.Column(0).DegreeL2Norm(), orig_l2);
  EXPECT_DOUBLE_EQ(subset_down.Column(0).DegreeLinfNorm(), 500.0);
  EXPECT_TRUE(subset_tiny.Column(0).NormsExactUpper());
  EXPECT_DOUBLE_EQ(subset_tiny.Column(0).DegreeL2Norm(), orig_l2);
  EXPECT_DOUBLE_EQ(subset_tiny.Column(0).DegreeLinfNorm(), 500.0);
  EXPECT_FALSE(subset_up.Column(0).NormsExactUpper());
  EXPECT_DOUBLE_EQ(rows_down.Column(0).DegreeL2Norm(), 0.0);
  EXPECT_DOUBLE_EQ(rows_down.Column(0).DegreeLinfNorm(), 500.0);
  EXPECT_DOUBLE_EQ(card_same.Column(0).DegreeL2Norm(), orig_l2);
  EXPECT_DOUBLE_EQ(rows_same.Column(0).DegreeL2Norm(), orig_l2);
  EXPECT_DOUBLE_EQ(card_up.Column(0).DegreeL2Norm(), orig_l2 * 2.0);
  EXPECT_DOUBLE_EQ(card_up.Column(0).DegreeLinfNorm(), 1000.0);
  EXPECT_DOUBLE_EQ(rows_up.Column(0).DegreeL2Norm(), orig_l2 * 2.0);
  EXPECT_DOUBLE_EQ(rows_up.Column(0).DegreeLinfNorm(), 1000.0);
  EXPECT_DOUBLE_EQ(rows_zero.Column(0).DegreeL2Norm(), 0.0);
  EXPECT_DOUBLE_EQ(rows_zero.Column(0).DegreeLinfNorm(), 0.0);

  TableStatistics empty_base(schema);
  empty_base.Assign(
      0, {ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {}, {}, {},
                                    0.0, 0.0, 0.0, 8.0, 0,
                                    /*norms_exact_upper=*/true,
                                    /*is_measured=*/true)});
  EXPECT_TRUE(empty_base.ScaleCardinality(0, /*is_subset=*/true)
                  .Column(0)
                  .NormsExactUpper());
  EXPECT_FALSE(empty_base.ScaleCardinality(10, /*is_subset=*/true)
                   .Column(0)
                   .NormsExactUpper());
}

TEST_F(TableStatisticsTest, SampledUniqueColumnScalesBucketNdvAndFiltersMcv) {
  auto ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, table,
      db_->CreateTable(ctx,
                       Schema("uniq65k", {Column("k", ValueType::kInt64)})));
  for (int64_t i = 1; i <= 65536; ++i) {
    ASSERT_TRUE(table.Insert(ctx.txn_, Row({Value(i)})).HasValue());
  }
  TableStatistics stats(table.GetSchema());
  ASSERT_SUCCESS(stats.Update(ctx.txn_, table));
  ASSERT_SUCCESS(ctx.PreCommit());

  const ColumnStats& col = stats.Column(0);
  EXPECT_TRUE(col.MostCommonValues().empty());
  const double est = col.EstimateEqual(Value(int64_t{33445}));
  EXPECT_GE(est, 0.8);
  EXPECT_LE(est, 1.5);
}

TEST_F(TableStatisticsTest,
       ThreeValuedNotNotInIsDistinctFromAndSameColOrRanges) {
  auto ctx = db_->BeginContext();
  Schema schema("est_edge", {Column("k", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->CreateTable(ctx, schema));
  // 50 NULLs, 20 rows with k=1 (MCV), 30 distinct values k=11..40.
  for (int i = 0; i < 50; ++i) {
    ASSERT_TRUE(table.Insert(ctx.txn_, Row({Value()})).HasValue());
  }
  for (int i = 0; i < 20; ++i) {
    ASSERT_TRUE(table.Insert(ctx.txn_, Row({Value(int64_t{1})})).HasValue());
  }
  for (int64_t v = 11; v <= 40; ++v) {
    ASSERT_TRUE(table.Insert(ctx.txn_, Row({Value(v)})).HasValue());
  }
  TableStatistics stats(schema);
  ASSERT_SUCCESS(stats.Update(ctx.txn_, table));
  ASSERT_SUCCESS(ctx.PreCommit());

  const Expression col = ColumnValueExp(ColumnName("est_edge", "k"));
  // NOT (k = 1) must exclude the 50% NULL rows (UNKNOWN), giving ~0.30 not
  // 0.80.
  const Expression not_eq1 = UnaryExpressionExp(
      BinaryExpressionExp(col, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      UnaryOperation::kNot);
  EXPECT_NEAR(stats.EstimateSelectivity(schema, not_eq1), 0.30, 0.05);

  // NOT (k IN (1, NULL)) is always FALSE/UNKNOWN -> 0.0.
  const Expression not_in_null = UnaryExpressionExp(
      InExpressionExp(col, {ConstantValueExp(Value(int64_t{1})),
                            ConstantValueExp(Value())}),
      UnaryOperation::kNot);
  EXPECT_DOUBLE_EQ(stats.EstimateSelectivity(schema, not_in_null), 0.0);

  // k IS NOT DISTINCT FROM NULL matches the 50% NULLs; IS DISTINCT FROM 1
  // matches the 80% non-1 rows (including NULLs).
  const Expression is_not_dist_null = BinaryExpressionExp(
      col, BinaryOperation::kIsNotDistinctFrom, ConstantValueExp(Value()));
  EXPECT_NEAR(stats.EstimateSelectivity(schema, is_not_dist_null), 0.50, 0.02);
  const Expression is_dist_1 =
      BinaryExpressionExp(col, BinaryOperation::kIsDistinctFrom,
                          ConstantValueExp(Value(int64_t{1})));
  EXPECT_NEAR(stats.EstimateSelectivity(schema, is_dist_1), 0.80, 0.05);

  // Disjoint same-column OR: (k < 10) OR (k > 30) -> ~0.20 + ~0.10 = ~0.30.
  const Expression disj_or = BinaryExpressionExp(
      BinaryExpressionExp(col, BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{10}))),
      BinaryOperation::kOr,
      BinaryExpressionExp(col, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{30}))));
  EXPECT_NEAR(stats.EstimateSelectivity(schema, disj_or), 0.30, 0.06);

  // 3-branch same-column OR: (k = 1) OR (k = 15) OR (k = 25) -> ~0.22.
  const Expression three_or = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(col, BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{1}))),
          BinaryOperation::kOr,
          BinaryExpressionExp(col, BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{15})))),
      BinaryOperation::kOr,
      BinaryExpressionExp(col, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{25}))));
  EXPECT_NEAR(stats.EstimateSelectivity(schema, three_or), 0.22, 0.05);

  // Overlapping compound ranges: (k >= 11 AND k <= 25) OR (k >= 20 AND k <= 35)
  // merges to [11, 35] (~25/100 = 0.25), NOT double-counting [20, 25].
  const Expression range1 = BinaryExpressionExp(
      BinaryExpressionExp(col, BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{11}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(col, BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(int64_t{25}))));
  const Expression range2 = BinaryExpressionExp(
      BinaryExpressionExp(col, BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{20}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(col, BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(int64_t{35}))));
  const Expression merged_range_or =
      BinaryExpressionExp(range1, BinaryOperation::kOr, range2);
  EXPECT_NEAR(stats.EstimateSelectivity(schema, merged_range_or), 0.25, 0.06);
}

TEST_F(TableStatisticsTest, CollationAwareEstimateRangeAndJoinMatches) {
  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Schema ci_schema("ci_t", {ci_col});
  StreamingStatsCollector c1(ci_schema);
  StreamingStatsCollector c2(ci_schema);
  for (int i = 0; i < 10; ++i) {
    c1.AddRow(Row({Value(std::string("Alpha"))}));
    c2.AddRow(Row({Value(std::string("alpha"))}));
  }
  const auto s1 = c1.FinishStats();
  const auto s2 = c2.FinishStats();
  ASSERT_EQ(s1.size(), 1U);
  ASSERT_EQ(s2.size(), 1U);
  // Under und:ci, "Alpha" and "alpha" are equal, so range ["alpha", "ALPHA"]
  // and join matches must both recognize the match (10 and 100 respectively).
  EXPECT_NEAR(s1[0].EstimateRange(Value(std::string("alpha")), true,
                                  Value(std::string("ALPHA")), true),
              10.0, 0.5);
  EXPECT_NEAR(s1[0].EstimateJoinMatches(s2[0], false), 100.0, 1.0);
}

TEST_F(TableStatisticsTest, RowSampleHandlesCorrelatedAndAndContainsLike) {
  const Schema sc(
      "corr", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
               Column("note", ValueType::kVarChar)});
  StreamingStatsCollector collector(sc);
  std::vector<Row> sample;
  for (int i = 0; i < 200; ++i) {
    const int64_t g = i % 10;
    const std::string note = (i % 4 == 0) ? "xx_promo_yy" : "regular_item";
    Row r({Value(g), Value(g), Value(std::string(note))});
    collector.AddRow(r);
    sample.push_back(std::move(r));
  }
  TableStatistics stats(sc);
  stats.Assign(200, collector.FinishStats());
  stats.SetRowSampleForTesting(std::move(sample));

  // Perfectly correlated: a = 1 AND b = 1 holds on 20/200 = 0.10 (not 0.01).
  const Expression corr_and = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("corr", "a")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("corr", "b")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))));
  EXPECT_NEAR(stats.EstimateSelectivity(sc, corr_and), 0.10, 0.02);

  // Non-Sargable substring LIKE '%promo%' holds on 50/200 = 0.25.
  const Expression sub_like = BinaryExpressionExp(
      ColumnValueExp(ColumnName("corr", "note")), BinaryOperation::kLike,
      ConstantValueExp(Value(std::string("%promo%"))));
  EXPECT_NEAR(stats.EstimateSelectivity(sc, sub_like), 0.25, 0.02);
}

TEST_F(TableStatisticsTest,
       ExtendedStatsFunctionalDependencyPreventsDoubleCount) {
  const Schema sc("geo", {Column("zip", ValueType::kInt64),
                          Column("state", ValueType::kInt64)});
  StreamingStatsCollector collector(sc);
  for (int i = 0; i < 1000; ++i) {
    const int64_t zip = i % 100;
    const int64_t state = zip / 10;  // Exact FD: zip -> state (degree = 1.0)
    collector.AddRow(Row({Value(zip), Value(state)}));
  }
  TableStatistics stats(sc);
  stats.Assign(1000, collector.FinishStats());
  stats.SetFunctionalDepsForTesting({stats::FunctionalDependencyStat{
      .determinant_cols = {0}, .dependent_col = 1, .degree = 1.0}});

  // Without FD: 0.01 * 0.10 = 0.001. With FD zip -> state: 0.01.
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("geo", "zip")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{42}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("geo", "state")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{4}))));
  EXPECT_NEAR(stats.EstimateSelectivity(sc, pred), 0.01, 0.002);
}

TEST_F(TableStatisticsTest,
       LcpStrippedVarCharInterpolationHandlesSharedPrefix) {
  const std::vector<HistogramBucket> buckets{HistogramBucket{
      .lower = Value(std::string("2024-01-01 00:00:00")),
      .upper = Value(std::string("2024-01-31 00:00:00")),
      .count = 3100,
      .distinct = 31,
  }};
  const ColumnStats cs = ColumnStats::FromRawParts(
      ValueType::kVarChar, 3100, 0, 31, buckets, {}, {}, {}, 1.0);

  // Without LCP stripping, the first 8 bytes "2024-01-" are identical so
  // EstimateRange would fall back to 0.5 * 3100 = 1550.
  const double early = cs.EstimateRange(
      std::nullopt, false, Value(std::string("2024-01-04 00:00:00")), false);
  const double late = cs.EstimateRange(
      std::nullopt, false, Value(std::string("2024-01-28 00:00:00")), false);

  EXPECT_GT(early, 0.0);
  EXPECT_LT(early, 200.0);
  EXPECT_GT(late, 2000.0);
  EXPECT_LT(late, 3100.0);
  EXPECT_LT(early, late);
}

TEST(StreamingStatsCollectorCollationTest,
     AddVarCharHonorsCaseInsensitiveCollationForCorrelation) {
  Column ci_col("ci_name", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin_col("bin_name", ValueType::kVarChar);
  bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  const Schema schema("coll_corr", {ci_col, bin_col});
  StreamingStatsCollector stream(schema);
  StreamingStatsCollector row_based(schema);

  for (const std::string_view val : {"B", "a"}) {
    stream.BeginRow();
    stream.AddVarChar(0, val);
    stream.AddVarChar(1, val);
    row_based.AddRow(Row(
        {Value(std::string(val))
             .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive)),
         Value(std::string(val))
             .WithCollation(static_cast<uint8_t>(Collation::kBinary))}));
  }
  const auto stream_stats = stream.FinishStats();
  const auto row_stats = row_based.FinishStats();

  ASSERT_EQ(stream_stats.size(), 2U);
  ASSERT_EQ(row_stats.size(), 2U);
  EXPECT_DOUBLE_EQ(stream_stats[0].Correlation(), -1.0);
  EXPECT_FALSE(stream_stats[0].IsNonDecreasing());
  EXPECT_DOUBLE_EQ(stream_stats[0].Correlation(), row_stats[0].Correlation());
  EXPECT_DOUBLE_EQ(stream_stats[1].Correlation(), 1.0);
  EXPECT_TRUE(stream_stats[1].IsNonDecreasing());
  EXPECT_DOUBLE_EQ(stream_stats[1].Correlation(), row_stats[1].Correlation());
}

TEST_F(TableStatisticsTest,
       ResidentLSTableStoreOwnsSerializedColumnStatsAfterTlcsDrop) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "Sc1", true, false));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  std::shared_ptr<const LSTableStore> resident;
  std::string expected_stats;
  std::weak_ptr<const TlcsFile> weak_tlcs;
  {
    TransactionContext ctx = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "Sc1"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    weak_tlcs = tlcs;
    expected_stats = std::string(tlcs->SerializedColumnStats());
    ASSERT_FALSE(expected_stats.empty());
    resident = tlcs->ResidentStore();
    if (resident == nullptr) {
      resident = tlcs->BuildProjectedResidentStore(
          tbl.GetSchema(), nullptr, LSTableStore::kBuildByteLimit);
    }
    ASSERT_NE(resident, nullptr);
    ASSERT_NE(resident->owned_column_stats, nullptr);
    EXPECT_EQ(resident->serialized_column_stats.data(),
              resident->owned_column_stats->data());
    EXPECT_EQ(resident->serialized_column_stats.data(),
              tlcs->SerializedColumnStats().data());
    const auto layout =
        tlcs->BuildBlockLayout(tbl.GetSchema(), tlcs->LayoutGeneration());
    ASSERT_NE(layout, nullptr);
    EXPECT_EQ(layout->owned_column_stats, resident->owned_column_stats);
    EXPECT_EQ(layout->serialized_column_stats.data(),
              tlcs->SerializedColumnStats().data());
    tlcs.reset();
    tbl.SetBackingTLCSStore(nullptr);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  EXPECT_TRUE(weak_tlcs.expired());
  EXPECT_EQ(resident->serialized_column_stats, expected_stats);
  ASSIGN_OR_ASSERT_FAIL(
      TlcsStatsBundle, decoded,
      DecodeTlcsStatsV9(resident->serialized_column_stats, 3));
  EXPECT_EQ(decoded.columns.size(), 3U);
}

TEST(StatsHashV9Test, GoldenHexVectorsAndCanonicalValueFolding) {
  EXPECT_EQ(StatsHash64V9("", 0), 0x0000000000000000ULL);
  EXPECT_EQ(StatsHash64V9("", kMcvHashSeed), 0x83953C516F48D9DFULL);
  EXPECT_EQ(StatsHash64V9("abc", kMcvHashSeed), 0xDF6F7B8D20E3CB5AULL);
  EXPECT_EQ(StatsHash64V9("01234567", kMcvHashSeed), 0xD917E04AAF85EB53ULL);
  EXPECT_EQ(StatsHash64V9("tinylamb-v9!!", kMcvHashSeed),
            0x250059904A92FE49ULL);
  EXPECT_EQ(StatsHash64V9("ab", kBigramCmsSeed[0]), 0x8720200BADF0D4DCULL);
  EXPECT_EQ(StatsHash64V9("ab", kBigramCmsSeed[1]), 0xF04D81D342F74961ULL);
  EXPECT_EQ(StatsHash64V9("ab", kBigramCmsSeed[2]), 0xC9B682C405FB2E92ULL);
  EXPECT_EQ(StatsHash64V9("ab", kBigramCmsSeed[3]), 0xABDDC118F3572407ULL);

  constexpr uint64_t kSeed = kMultiColTupleHashSeed;
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double neg_nan = -qnan;
  const double payload_nan = std::bit_cast<double>(0x7FF8000000001234ULL);
  EXPECT_EQ(StatsHashValueV9(Value(-0.0), 0, kSeed),
            StatsHashValueV9(Value(0.0), 0, kSeed));
  EXPECT_EQ(StatsHashValueV9(Value(qnan), 0, kSeed),
            StatsHashValueV9(Value(neg_nan), 0, kSeed));
  EXPECT_EQ(StatsHashValueV9(Value(qnan), 0, kSeed),
            StatsHashValueV9(Value(payload_nan), 0, kSeed));

  ASSIGN_OR_ASSERT_FAIL(Numeric128, n1, Numeric128::Parse("1.5", 38, 1));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, n2, Numeric128::Parse("1.500", 38, 3));
  EXPECT_EQ(StatsHashValueV9(Value::Numeric(n1), 0, kSeed),
            StatsHashValueV9(Value::Numeric(n2), 0, kSeed));
  EXPECT_EQ(StatsHashValueV9(Value::Numeric(Numeric128::Zero(0)), 0, kSeed),
            StatsHashValueV9(Value::Numeric(Numeric128::Zero(9)), 0, kSeed));

  EXPECT_NE(StatsHashValueV9(Value(int64_t{7}), 0, kSeed),
            StatsHashValueV9(Value(int64_t{7}).WithUnsigned(), 0, kSeed));
  EXPECT_NE(StatsHashValueV9(Value("{\"a\":1}"), 0, kSeed),
            StatsHashValueV9(Value("{\"a\":1}").WithJson(), 0, kSeed));
  const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
  EXPECT_EQ(StatsHashValueV9(Value("AbC"), ci, kSeed),
            StatsHashValueV9(Value("abc"), ci, kSeed));
  EXPECT_NE(StatsHashValueV9(Value("AbC"), 0, kSeed),
            StatsHashValueV9(Value("abc"), 0, kSeed));
}

TEST(ColumnStatsBoundaryTest, EstimateLessThanBoundaryShortCircuits) {
  const ColumnStats cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 3, 0, 3,
      {{Value(int64_t{10}), Value(int64_t{10}), 1, 1, 1},
       {Value(int64_t{20}), Value(int64_t{20}), 1, 1, 1},
       {Value(int64_t{30}), Value(int64_t{30}), 1, 1, 1}},
      {{Value(int64_t{10}), 1, false}}, {{Value(int64_t{30}), 1, false}}, {},
      1.0);

  EXPECT_DOUBLE_EQ(
      cs.EstimateRange(std::nullopt, false, Value(int64_t{5}), false), 0.0);
  EXPECT_DOUBLE_EQ(
      cs.EstimateRange(std::nullopt, false, Value(int64_t{10}), false), 0.0);
  EXPECT_DOUBLE_EQ(
      cs.EstimateRange(std::nullopt, false, Value(int64_t{11}), false), 1.0);
  EXPECT_DOUBLE_EQ(
      cs.EstimateRange(std::nullopt, false, Value(int64_t{30}), false), 2.0);
  EXPECT_DOUBLE_EQ(
      cs.EstimateRange(std::nullopt, false, Value(int64_t{31}), false), 3.0);
}

TEST(TableStatisticsOorTest, MultiPredicateNotClampedByStaleZeroHitSample) {
  const std::string path = "oor_sample_clamp_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  db->SetAutoAnalyzeEnabled(false);
  const Schema sc("events", {Column("ts", ValueType::kInt64),
                             Column("status", ValueType::kVarChar)});
  constexpr int64_t kRows = 4000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 1; i <= kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value(i % 2 == 0 ? "open" : "closed")}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "events"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, base_st,
                        db->GetStatistics(ro, "events"));
  ASSERT_SUCCESS(ro.PreCommit());
  ASSERT_NE(base_st.RowSample(), nullptr);
  ASSERT_GE(base_st.RowSample()->size(), 32U);

  const Expression pred_oor_and = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("ts"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(kRows))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("status"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("open"))));
  const Expression pred_straddle = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("ts"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(kRows - 2))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("status"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("open"))));
  const Expression pred_oor_blind = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("ts"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(kRows))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(FunctionCallExp("LOWER", {ColumnValueExp("status")}),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value("open"))));
  const Expression pred_or = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("ts"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{10}))),
      BinaryOperation::kOr,
      BinaryExpressionExp(ColumnValueExp("ts"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(kRows))));

  TableStatistics appended = base_st;
  appended.SetModificationCount(1000);
  appended.SetDeletedModificationCount(0);
  const double est_oor_and =
      appended.Rows() * appended.EstimateSelectivity(sc, pred_oor_and);
  const double est_straddle =
      appended.Rows() * appended.EstimateSelectivity(sc, pred_straddle);
  const double est_oor_blind =
      appended.Rows() * appended.EstimateSelectivity(sc, pred_oor_blind);
  const double est_or =
      appended.Rows() * appended.EstimateSelectivity(sc, pred_or);

  TableStatistics delete_only = base_st;
  delete_only.SetModificationCount(1000);
  delete_only.SetDeletedModificationCount(1000);
  const double est_del_only =
      delete_only.Rows() * delete_only.EstimateSelectivity(sc, pred_oor_and);

  EXPECT_GT(est_oor_and, 300.0);
  EXPECT_LE(est_oor_and, 650.0);
  EXPECT_GT(est_straddle, 300.0);
  EXPECT_GT(est_oor_blind, 100.0);
  EXPECT_GT(est_or, 600.0);
  EXPECT_LE(est_del_only, 5.0);

  db->DeleteAll();
}

TEST(TableStatisticsOorTest, DescendingAndExpressionStatsOorExtrapolation) {
  const std::string path = "oor_desc_expr_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  db->SetAutoAnalyzeEnabled(false);
  const Schema sc("items", {Column("desc_ts", ValueType::kInt64),
                            Column("status", ValueType::kVarChar)});
  constexpr int64_t kRows = 4000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(kRows - i),
                                    Value(i % 2 == 0 ? "open" : "closed")}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "items"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "items"));
  ASSERT_SUCCESS(ro.PreCommit());

  const Expression shifted =
      BinaryExpressionExp(ColumnValueExp("desc_ts"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{10})));
  const auto key = TableStatistics::CanonicalizeExpressionKey(sc, shifted);
  ASSERT_TRUE(key.has_value());
  ColumnStats expr_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, kRows, 0, kRows,
      {{Value(int64_t{11}), Value(int64_t{2010}), 2000, 2000, 1},
       {Value(int64_t{2011}), Value(int64_t{4010}), 2000, 2000, 1}},
      {{Value(int64_t{11}), 1, false}}, {{Value(int64_t{4010}), 1, false}}, {},
      1.0);
  st.SetExtendedStats({ExtendedStatEntry{
      .user_declared = true,
      .stat_name = "es_shifted",
      .cols = {0},
      .payload = ExpressionStats{
          .items = {ExpressionStatItem{.expr_sql = "desc_ts + 10",
                                       .canonical_key = *key,
                                       .stats = std::move(expr_cs)}}}}});

  const Expression expr_oor =
      BinaryExpressionExp(shifted, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{4010})));
  const Expression expr_oor_and = BinaryExpressionExp(
      expr_oor, BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("status"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("open"))));
  const Expression desc_near =
      BinaryExpressionExp(ColumnValueExp("desc_ts"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{1})));
  const Expression desc_far = BinaryExpressionExp(
      ColumnValueExp("desc_ts"), BinaryOperation::kLessThanEquals,
      ConstantValueExp(Value(int64_t{-250})));
  const Expression desc_and = BinaryExpressionExp(
      desc_near, BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("status"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("open"))));

  const double base_expr = st.Rows() * st.EstimateSelectivity(sc, expr_oor);
  st.SetModificationCount(1000);
  const double mod_expr = st.Rows() * st.EstimateSelectivity(sc, expr_oor);
  const double mod_expr_and =
      st.Rows() * st.EstimateSelectivity(sc, expr_oor_and);
  const double est_desc_near =
      st.Rows() * st.EstimateSelectivity(sc, desc_near);
  const double est_desc_far = st.Rows() * st.EstimateSelectivity(sc, desc_far);
  const double est_desc_and = st.Rows() * st.EstimateSelectivity(sc, desc_and);

  EXPECT_LE(base_expr, 2.0);
  EXPECT_GT(mod_expr, 200.0);
  EXPECT_GT(mod_expr_and, 100.0);
  EXPECT_GT(est_desc_near, 350.0);
  EXPECT_LT(est_desc_far, est_desc_near);
  EXPECT_GT(est_desc_and, 100.0);

  db->DeleteAll();
}

TEST(TableStatisticsOorTest,
     NotRangeInversionPropagatesOorAndHandlesDoubleNaN) {
  const std::string path = "oor_not_range_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  db->SetAutoAnalyzeEnabled(false);
  const Schema sc("events_not", {Column("ts", ValueType::kInt64),
                                 Column("status", ValueType::kVarChar)});
  constexpr int64_t kRows = 4000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (int64_t i = 1; i <= kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value(i % 2 == 0 ? "open" : "closed")}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "events_not"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                        db->GetStatistics(ro, "events_not"));
  ASSERT_SUCCESS(ro.PreCommit());
  st.SetModificationCount(1000);
  const Expression status_open =
      BinaryExpressionExp(ColumnValueExp("status"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("open")));
  const Expression not_le_max =
      UnaryExpressionExp(BinaryExpressionExp(ColumnValueExp("ts"),
                                             BinaryOperation::kLessThanEquals,
                                             ConstantValueExp(Value(kRows))),
                         UnaryOperation::kNot);
  const Expression not_le_rev = UnaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(kRows)),
                          BinaryOperation::kGreaterThanEquals,
                          ColumnValueExp("ts")),
      UnaryOperation::kNot);
  const Expression not_between = UnaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("ts"),
                              BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(int64_t{1}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("ts"),
                              BinaryOperation::kLessThanEquals,
                              ConstantValueExp(Value(kRows)))),
      UnaryOperation::kNot);

  const double est_not_le = st.Rows() * st.EstimateSelectivity(sc, not_le_max);
  const double est_not_le_and =
      st.Rows() * st.EstimateSelectivity(
                      sc, BinaryExpressionExp(not_le_max, BinaryOperation::kAnd,
                                              status_open));
  const double est_not_rev = st.Rows() * st.EstimateSelectivity(sc, not_le_rev);
  const double est_not_between_and =
      st.Rows() * st.EstimateSelectivity(
                      sc, BinaryExpressionExp(
                              not_between, BinaryOperation::kAnd, status_open));

  EXPECT_GT(est_not_le, 300.0);
  EXPECT_GT(est_not_le_and, 150.0);
  EXPECT_NEAR(est_not_rev, est_not_le, 1e-6);
  EXPECT_GT(est_not_between_and, 150.0);

  // DOUBLE column with NaN and NULL: NOT (d <= 5.0) includes NaN, excludes
  // NULL; NOT (d <= NaN) matches all non-NULL rows (NaN comparisons are FALSE).
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const Schema dsc("dbl_not", {Column("d", ValueType::kDouble)});
  StreamingStatsCollector dc(dsc);
  for (int i = 0; i < 10; ++i) {
    if (i < 2) {
      dc.AddRow(Row({Value()}));
    } else if (i < 4) {
      dc.AddRow(Row({Value(nan)}));
    } else {
      dc.AddRow(Row({Value(static_cast<double>(i))}));
    }
  }
  TableStatistics dts(dsc);
  dts.Assign(10, dc.FinishStats(), 1, true);
  // Finite values are {4, 5, 6, 7, 8, 9} -> > 5 is 4 rows; + 2 NaN = 6 / 10.
  EXPECT_NEAR(dts.EstimateSelectivity(
                  dsc, UnaryExpressionExp(
                           BinaryExpressionExp(ColumnValueExp("d"),
                                               BinaryOperation::kLessThanEquals,
                                               ConstantValueExp(Value(5.0))),
                           UnaryOperation::kNot)),
              0.6, 1e-6);
  EXPECT_NEAR(dts.EstimateSelectivity(
                  dsc, UnaryExpressionExp(
                           BinaryExpressionExp(ColumnValueExp("d"),
                                               BinaryOperation::kLessThanEquals,
                                               ConstantValueExp(Value(nan))),
                           UnaryOperation::kNot)),
              0.8, 1e-6);

  db->DeleteAll();
}

TEST(TableStatisticsLiveRowsTest,
     TracksInsertDeleteUnderflowOverflowAndAnalyzeReset) {
  const std::string path = "live_rows_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  db->SetAutoAnalyzeEnabled(false);
  const Schema sc("orders", {Column("id", ValueType::kInt64,
                                    Constraint(Constraint::kPrimaryKey)),
                             Column("v", ValueType::kInt64)});
  constexpr size_t kBase = 1000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    for (size_t i = 0; i < kBase; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(static_cast<int64_t>(i)),
                                               Value(static_cast<int64_t>(i))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "orders"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TableStatistics unmeasured(sc);
  unmeasured.SetModificationCount(50);
  EXPECT_EQ(unmeasured.Rows(), 0U);
  EXPECT_EQ(unmeasured.LiveRows(), 0U);

  TableStatistics empty_measured(sc);
  empty_measured.Assign(
      0, {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kInt64)}, 0,
      true);
  EXPECT_EQ(empty_measured.LiveRows(), 0U);
  empty_measured.SetModificationCount(40);
  EXPECT_EQ(empty_measured.LiveRows(), 40U);
  empty_measured.SetModificationCount(40);
  empty_measured.SetDeletedModificationCount(40);
  EXPECT_EQ(empty_measured.LiveRows(), 0U);

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "orders"));
    ASSERT_SUCCESS(ro.PreCommit());
    EXPECT_EQ(st.Rows(), kBase);
    EXPECT_EQ(st.LiveRows(), kBase);

    TableStatistics ins = st;
    ins.SetModificationCount(190);
    EXPECT_EQ(ins.Rows(), kBase);
    EXPECT_EQ(ins.LiveRows(), 1190U);

    TableStatistics del99 = st;
    del99.SetModificationCount(990);
    del99.SetDeletedModificationCount(990);
    EXPECT_EQ(del99.Rows(), kBase);
    EXPECT_EQ(del99.LiveRows(), 10U);
    EXPECT_NE(del99, ins);

    TableStatistics del100 = st;
    del100.SetModificationCount(1000);
    del100.SetDeletedModificationCount(1000);
    EXPECT_EQ(del100.LiveRows(), 1U);

    TableStatistics underflow = st;
    underflow.SetModificationCount(5000);
    underflow.SetDeletedModificationCount(5000);
    EXPECT_EQ(underflow.LiveRows(), 1U);

    TableStatistics mixed = st;
    mixed.SetModificationCount(900);
    mixed.SetDeletedModificationCount(500);
    EXPECT_EQ(mixed.LiveRows(), 900U);

    TableStatistics overflow = st;
    overflow.SetModificationCount(std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(overflow.LiveRows(), std::numeric_limits<size_t>::max());

    TableStatistics filtered = del99.Filter(
        sc, BinaryExpressionExp(ColumnValueExp("v"),
                                BinaryOperation::kGreaterThanEquals,
                                ConstantValueExp(Value(int64_t{500}))));
    EXPECT_EQ(filtered.ModificationCount(), 0U);
    EXPECT_EQ(filtered.DeletedModificationCount(), 0U);
    EXPECT_EQ(filtered.LiveRows(), filtered.Rows());

    const TableStatistics shrunk =
        del99.ScaleCardinality(del99.LiveRows(), /*is_subset=*/true);
    EXPECT_EQ(shrunk.Rows(), 10U);
    EXPECT_TRUE(shrunk.Column(0).NormsExactUpper());

    const TableStatistics grown =
        ins.ScaleCardinality(ins.LiveRows(), /*is_subset=*/false);
    EXPECT_EQ(grown.Rows(), 1190U);
    EXPECT_FALSE(grown.Column(0).NormsExactUpper());
  }

  db->RecordTableDmlCommitted("orders", 190, /*is_delete=*/false);
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "orders"));
    ASSERT_SUCCESS(ro.PreCommit());
    EXPECT_EQ(st.Rows(), kBase);
    EXPECT_EQ(st.LiveRows(), 1190U);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "orders"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, st, db->GetStatistics(ro, "orders"));
    ASSERT_SUCCESS(ro.PreCommit());
    EXPECT_EQ(st.ModificationCount(), 0U);
    EXPECT_EQ(st.DeletedModificationCount(), 0U);
    EXPECT_EQ(st.LiveRows(), st.Rows());
  }

  db->DeleteAll();
}

TEST(TableStatisticsLiveRowsTest,
     EmptyMeasuredWithLiveRowsUsesUnmeasuredAndConcatClearsDmlCounters) {
  const Schema sc("items", {Column("a", ValueType::kInt64),
                            Column("b", ValueType::kInt64)});
  const Expression eq_a =
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{7})));
  const Expression gt_a =
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{7})));
  const Expression a_eq_b = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kEquals, ColumnValueExp("b"));
  const Expression a_is_null =
      UnaryExpressionExp(ColumnValueExp("a"), UnaryOperation::kIsNull);
  const TableStatistics unmeasured(sc);

  TableStatistics empty_measured(sc);
  empty_measured.Assign(
      0, {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kInt64)}, 1,
      true);
  EXPECT_DOUBLE_EQ(empty_measured.EstimateSelectivity(sc, eq_a), 0.0);

  // Delete-only mods on an empty measured table keep LiveRows() == 0 -> 0.0.
  empty_measured.SetModificationCount(25);
  empty_measured.SetDeletedModificationCount(25);
  EXPECT_EQ(empty_measured.LiveRows(), 0U);
  EXPECT_DOUBLE_EQ(empty_measured.EstimateSelectivity(sc, eq_a), 0.0);

  // Net inserts after ANALYZE on an empty table delegate to unmeasured CE while
  // preserving Rows() == 0 for TLSTMT10 / LpBound.
  empty_measured.SetModificationCount(50);
  empty_measured.SetDeletedModificationCount(0);
  EXPECT_EQ(empty_measured.Rows(), 0U);
  EXPECT_EQ(empty_measured.LiveRows(), 50U);
  EXPECT_DOUBLE_EQ(empty_measured.EstimateSelectivity(sc, eq_a),
                   unmeasured.EstimateSelectivity(sc, eq_a));
  EXPECT_DOUBLE_EQ(empty_measured.EstimateSelectivity(sc, gt_a),
                   unmeasured.EstimateSelectivity(sc, gt_a));
  EXPECT_DOUBLE_EQ(empty_measured.EstimateSelectivity(sc, a_eq_b),
                   unmeasured.EstimateSelectivity(sc, a_eq_b));
  EXPECT_DOUBLE_EQ(empty_measured.EstimateSelectivity(sc, a_is_null),
                   unmeasured.EstimateSelectivity(sc, a_is_null));

  // Concat clears DML counters and unanalyzed_delta_upper_ on both empty and
  // non-empty receivers.
  TableStatistics lhs(sc);
  lhs.Assign(100,
             {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kInt64)},
             1, true);
  lhs.SetModificationCount(30);
  lhs.SetDeletedModificationCount(10);
  lhs.SetUnanalyzedDeltaUpper(30);
  ASSERT_TRUE(lhs.UnanalyzedDeltaUpper().has_value());

  TableStatistics rhs(sc);
  rhs.Assign(100,
             {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kInt64)},
             2, true);
  rhs.SetModificationCount(15);
  rhs.SetDeletedModificationCount(5);
  rhs.SetUnanalyzedDeltaUpper(15);

  lhs.Concat(rhs);
  EXPECT_EQ(lhs.ModificationCount(), 0U);
  EXPECT_EQ(lhs.DeletedModificationCount(), 0U);
  EXPECT_EQ(lhs.LiveRows(), lhs.Rows());
  EXPECT_FALSE(lhs.UnanalyzedDeltaUpper().has_value());

  TableStatistics empty_recv(Schema("", {}));
  empty_recv.Concat(rhs);
  EXPECT_EQ(empty_recv.ModificationCount(), 0U);
  EXPECT_EQ(empty_recv.DeletedModificationCount(), 0U);
  EXPECT_FALSE(empty_recv.UnanalyzedDeltaUpper().has_value());
}

TEST(TableStatisticsLiveRowsTest,
     ScalingEmptyMeasuredUpResetsColumnsToUnmeasured) {
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  Column s_col("s", ValueType::kVarChar);
  s_col.SetCollation(1);
  const Schema sc("empty_t", {u_col, s_col});
  const Expression eq_u =
      BinaryExpressionExp(ColumnValueExp("u"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{7})));
  const TableStatistics unmeasured_50 = TableStatistics(sc).ScaleToRows(50);

  ColumnStats m_u = ColumnStats::FromRawParts(
      ValueType::kInt64, 0, 0, 0, {}, {}, {}, {}, 0.0, 0.0, 0.0, 8.0, 0,
      /*norms_exact_upper=*/true, /*is_measured=*/true);
  m_u.SetTypeFlags(/*is_unsigned=*/true, /*is_json=*/false, /*is_bool=*/false);
  ColumnStats m_s = ColumnStats::FromRawParts(
      ValueType::kVarChar, 0, 0, 0, {}, {}, {}, {}, 0.0, 0.0, 0.0, 0.0, 1,
      /*norms_exact_upper=*/true, /*is_measured=*/true);
  TableStatistics empty_measured(sc);
  empty_measured.Assign(0, {m_u, m_s}, 3, true);
  empty_measured.SetModificationCount(50);

  const TableStatistics still_empty_card =
      empty_measured.ScaleCardinality(0, /*is_subset=*/true);
  EXPECT_EQ(still_empty_card.Rows(), 0U);
  EXPECT_TRUE(still_empty_card.IsMeasured());
  EXPECT_FALSE(still_empty_card.Column(0).Unmeasured());
  EXPECT_DOUBLE_EQ(still_empty_card.EstimateSelectivity(sc, eq_u), 0.0);

  const TableStatistics still_empty_rows = empty_measured.ScaleToRows(0);
  EXPECT_EQ(still_empty_rows.Rows(), 0U);
  EXPECT_TRUE(still_empty_rows.IsMeasured());
  EXPECT_FALSE(still_empty_rows.Column(0).Unmeasured());

  for (const TableStatistics& grown :
       {empty_measured.ScaleCardinality(50, /*is_subset=*/false),
        empty_measured.ScaleCardinality(50, /*is_subset=*/true),
        empty_measured.ScaleToRows(50)}) {
    EXPECT_EQ(grown.Rows(), 50U);
    EXPECT_EQ(grown.LiveRows(), 50U);
    EXPECT_FALSE(grown.IsMeasured());
    EXPECT_EQ(grown.LayoutGeneration(), 0U);
    EXPECT_EQ(grown.ModificationCount(), 0U);
    EXPECT_EQ(grown.DeletedModificationCount(), 0U);
    ASSERT_EQ(grown.Columns(), 2U);
    EXPECT_TRUE(grown.Column(0).Unmeasured());
    EXPECT_TRUE(grown.Column(1).Unmeasured());
    EXPECT_TRUE(grown.Column(0).IsUnsigned());
    EXPECT_EQ(grown.Column(1).CollationId(), 1U);
    EXPECT_FALSE(grown.Column(0).NormsExactUpper());
    const double sel = grown.EstimateSelectivity(sc, eq_u);
    EXPECT_GT(sel, 0.0);
    EXPECT_DOUBLE_EQ(sel, unmeasured_50.EstimateSelectivity(sc, eq_u));
  }
}

TEST(TableStatisticsCeTest, ColLessThanColUsesHistogramAndMcvOverMinMax) {
  const Schema sc("pairs", {Column("a", ValueType::kInt64),
                            Column("b", ValueType::kInt64)});
  // Both columns span [0, 1000], so uniform MinMax would return 0.50.
  // `a` has 950 rows in [0, 10] and 50 in [990, 1000]; `b` is mirrored.
  ColumnStats a_skew = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 100,
      {{Value(int64_t{0}), Value(int64_t{10}), 950, 11, 1},
       {Value(int64_t{990}), Value(int64_t{1000}), 50, 11, 1}},
      {{Value(int64_t{0}), 1, false}}, {{Value(int64_t{1000}), 1, false}}, {},
      1.0);
  ColumnStats b_skew = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 100,
      {{Value(int64_t{0}), Value(int64_t{10}), 50, 11, 1},
       {Value(int64_t{990}), Value(int64_t{1000}), 950, 11, 1}},
      {{Value(int64_t{0}), 1, false}}, {{Value(int64_t{1000}), 1, false}}, {},
      1.0);
  TableStatistics ts(sc);
  ts.Assign(1000, {a_skew, b_skew}, 1, true);

  const double p_lt = ts.EstimateSelectivity(
      sc, BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kLessThan,
                              ColumnValueExp("b")));
  const double p_gt = ts.EstimateSelectivity(
      sc,
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                          ColumnValueExp("b")));
  const double p_le = ts.EstimateSelectivity(
      sc,
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kLessThanEquals,
                          ColumnValueExp("b")));

  EXPECT_GT(p_lt, 0.90);
  EXPECT_LT(p_gt, 0.10);
  EXPECT_GE(p_le, p_lt);
  EXPECT_LE(p_lt + p_gt, 1.0 + 1e-9);

  // Fallback to MinMax when neither side has a histogram (and no full MCV).
  ColumnStats a_nohist = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 1000, {}, {{Value(int64_t{0}), 1, false}},
      {{Value(int64_t{1000}), 1, false}}, {}, 1.0);
  ColumnStats b_nohist = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 1000, {}, {{Value(int64_t{0}), 1, false}},
      {{Value(int64_t{1000}), 1, false}}, {}, 1.0);
  TableStatistics ts_fb(sc);
  ts_fb.Assign(1000, {a_nohist, b_nohist}, 1, true);
  const double p_fb = ts_fb.EstimateSelectivity(
      sc, BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kLessThan,
                              ColumnValueExp("b")));
  EXPECT_NEAR(p_fb, 0.5, 0.01);
}

TEST(TableStatisticsCeTest, ColEqualsAndNotEqualsUseHistogramAndMcvOverlap) {
  const Schema sc("pairs", {Column("a", ValueType::kInt64),
                            Column("b", ValueType::kInt64)});
  const Expression a_eq_b = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kEquals, ColumnValueExp("b"));
  const Expression a_ne_b = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kNotEquals, ColumnValueExp("b"));

  // Disjoint domains with NULLs: a in [1,10] (80% nn), b in [100,110] (50% nn).
  ColumnStats a_disj = ColumnStats::FromRawParts(
      ValueType::kInt64, 800, 200, 10,
      {{Value(int64_t{1}), Value(int64_t{10}), 800, 10, 80}},
      {{Value(int64_t{1}), 80, false}}, {{Value(int64_t{10}), 80, false}}, {},
      1.0);
  ColumnStats b_disj = ColumnStats::FromRawParts(
      ValueType::kInt64, 500, 500, 10,
      {{Value(int64_t{100}), Value(int64_t{110}), 500, 10, 50}},
      {{Value(int64_t{100}), 50, false}}, {{Value(int64_t{110}), 50, false}},
      {}, 1.0);
  TableStatistics ts_disj(sc);
  ts_disj.Assign(1000, {a_disj, b_disj}, 1, true);
  EXPECT_DOUBLE_EQ(ts_disj.EstimateSelectivity(sc, a_eq_b), 0.0);
  EXPECT_NEAR(ts_disj.EstimateSelectivity(sc, a_ne_b), 0.4, 1e-9);

  // Heavy overlapping MCV: 90% value 1, 10% uniform in [2, 100] (NDV 100).
  ColumnStats skew = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 100,
      {{Value(int64_t{2}), Value(int64_t{100}), 100, 99, 1}},
      {{Value(int64_t{1}), 900, false}}, {{Value(int64_t{100}), 1, false}},
      {{Value(int64_t{1}), 900, false}}, 0.0);
  TableStatistics ts_skew(sc);
  ts_skew.Assign(1000, {skew, skew}, 1, true);
  EXPECT_GT(ts_skew.EstimateSelectivity(sc, a_eq_b), 0.80);
  EXPECT_LT(ts_skew.EstimateSelectivity(sc, a_ne_b), 0.20);
  EXPECT_NEAR(ts_skew.EstimateSelectivity(sc, a_eq_b) +
                  ts_skew.EstimateSelectivity(sc, a_ne_b),
              1.0, 1e-9);

  // All-NaN DOUBLE columns: NaN = NaN is FALSE, NaN != NaN is TRUE.
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const Schema dsc("dpairs", {Column("x", ValueType::kDouble),
                              Column("y", ValueType::kDouble)});
  StreamingStatsCollector dc(dsc);
  for (int i = 0; i < 100; ++i) {
    dc.AddRow(Row({Value(nan), i < 50 ? Value(nan) : Value()}));
  }
  TableStatistics ts_nan(dsc);
  ts_nan.Assign(100, dc.FinishStats(), 1, true);
  EXPECT_DOUBLE_EQ(ts_nan.EstimateSelectivity(
                       dsc, BinaryExpressionExp(ColumnValueExp("x"),
                                                BinaryOperation::kEquals,
                                                ColumnValueExp("y"))),
                   0.0);
  EXPECT_NEAR(ts_nan.EstimateSelectivity(
                  dsc, BinaryExpressionExp(ColumnValueExp("x"),
                                           BinaryOperation::kNotEquals,
                                           ColumnValueExp("y"))),
              0.5, 1e-9);

  // Empty measured table stays 0.0 for both = and !=.
  TableStatistics ts_empty(sc);
  ts_empty.Assign(
      0, {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kInt64)}, 1,
      true);
  EXPECT_DOUBLE_EQ(ts_empty.EstimateSelectivity(sc, a_eq_b), 0.0);
  EXPECT_DOUBLE_EQ(ts_empty.EstimateSelectivity(sc, a_ne_b), 0.0);

  // Mismatched collation falls back to 1 / max(ndv).
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema csc("cpairs", {Column("bin", ValueType::kVarChar), ci_col});
  StreamingStatsCollector cc(csc);
  for (int i = 0; i < 100; ++i) {
    cc.AddRow(Row({Value("a"), Value("Z").WithCollation(static_cast<uint8_t>(
                                   Collation::kCaseInsensitive))}));
  }
  TableStatistics ts_coll(csc);
  ts_coll.Assign(100, cc.FinishStats(), 1, true);
  EXPECT_DOUBLE_EQ(ts_coll.EstimateSelectivity(
                       csc, BinaryExpressionExp(ColumnValueExp("bin"),
                                                BinaryOperation::kEquals,
                                                ColumnValueExp("ci"))),
                   1.0);
}

TEST(TableStatisticsCeTest, ArrayLengthAndMembershipUseArrayColumnStats) {
  const Schema sc("docs", {Column("tags", ValueType::kArray)});
  ArrayColumnStats acs;
  acs.empty_count = 200;
  acs.min_len = 0;
  acs.max_len = 50;
  acs.avg_len = 3.2;  // 800 non-empty rows -> avg 4.0 elems/non-empty row.
  acs.elem_null_frac = 0.0;
  acs.elem_ndv = 500;
  acs.elem_mcv = {ValueFrequency{.value = Value("vip"), .count = 640}};

  ColumnStats cs = ColumnStats::FromRawParts(ValueType::kArray, 1000, 100, 800,
                                             {}, {}, {}, {}, 1.0);
  cs.SetCompositeStats(
      std::make_shared<CompositeColumnStats>(CompositeColumnStats{acs}));
  TableStatistics ts(sc);
  ts.Assign(1100, {std::move(cs)}, 1, true);

  const Expression len =
      FunctionCallExp("ARRAY_LENGTH", {ColumnValueExp("tags")});
  const double p_eq0 = ts.EstimateSelectivity(
      sc, BinaryExpressionExp(len, BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{0}))));
  const double p_gt0 = ts.EstimateSelectivity(
      sc, BinaryExpressionExp(len, BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{0}))));
  const double p_gt50 = ts.EstimateSelectivity(
      sc, BinaryExpressionExp(len, BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{50}))));
  const double p_lt0 = ts.EstimateSelectivity(
      sc, BinaryExpressionExp(len, BinaryOperation::kLessThan,
                              ConstantValueExp(Value(int64_t{0}))));
  const double p_le5 = ts.EstimateSelectivity(
      sc, BinaryExpressionExp(len, BinaryOperation::kLessThanEquals,
                              ConstantValueExp(Value(int64_t{5}))));
  const double p_le20 = ts.EstimateSelectivity(
      sc, BinaryExpressionExp(len, BinaryOperation::kLessThanEquals,
                              ConstantValueExp(Value(int64_t{20}))));
  const double p_not_gt0 = ts.EstimateSelectivity(
      sc, UnaryExpressionExp(
              BinaryExpressionExp(len, BinaryOperation::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{0}))),
              UnaryOperation::kNot));

  EXPECT_NEAR(p_eq0, 200.0 / 1100.0, 1e-6);
  EXPECT_NEAR(p_gt0, 800.0 / 1100.0, 1e-6);
  EXPECT_DOUBLE_EQ(p_gt50, 0.0);
  EXPECT_DOUBLE_EQ(p_lt0, 0.0);
  EXPECT_LT(p_eq0, p_le5);
  EXPECT_LT(p_le5, p_le20);
  EXPECT_NEAR(p_not_gt0, 200.0 / 1100.0, 1e-6);

  const Expression in_vip = FunctionCallExp(
      "__quantified__",
      {ConstantValueExp(Value("vip")), ColumnValueExp("tags"),
       ConstantValueExp(Value("=")), ConstantValueExp(Value("ANY"))});
  const Expression in_rare = FunctionCallExp(
      "__quantified__",
      {ConstantValueExp(Value("obscure")), ColumnValueExp("tags"),
       ConstantValueExp(Value("=")), ConstantValueExp(Value("ANY"))});
  const Expression in_null = FunctionCallExp(
      "__quantified__",
      {ConstantValueExp(Value()), ColumnValueExp("tags"),
       ConstantValueExp(Value("=")), ConstantValueExp(Value("ANY"))});
  const Expression inc_vip =
      FunctionCallExp("ARRAY_INCLUDES",
                      {ColumnValueExp("tags"), ConstantValueExp(Value("vip"))});

  const double p_vip = ts.EstimateSelectivity(sc, in_vip);
  const double p_rare = ts.EstimateSelectivity(sc, in_rare);
  const double p_inc_vip = ts.EstimateSelectivity(sc, inc_vip);

  EXPECT_GT(p_vip, 0.35);
  EXPECT_LT(p_rare, 0.02);
  EXPECT_GT(p_rare, 0.0);
  EXPECT_NEAR(p_inc_vip, p_vip, 1e-9);
  EXPECT_DOUBLE_EQ(ts.EstimateSelectivity(sc, in_null), 0.0);
}

TEST(TableStatisticsCeTest,
     NotInUnnestAccountsForNullElementsOnAllNullAndNaNEarlyReturns) {
  const Schema sc("docs", {Column("arr", ValueType::kArray)});
  auto make_stats = [&](size_t nn, size_t nulls, size_t empty_count,
                        double avg_len, double elem_null_frac) {
    ArrayColumnStats acs;
    acs.empty_count = empty_count;
    acs.min_len = empty_count > 0 ? 0 : 1;
    acs.max_len = avg_len > 0.0 ? 4 : 0;
    acs.avg_len = avg_len;
    acs.elem_null_frac = elem_null_frac;
    acs.elem_ndv = elem_null_frac < 1.0 ? 2 : 0;
    ColumnStats cs = ColumnStats::FromRawParts(
        ValueType::kArray, nn, nulls, nn > 0 ? 2 : 0, {}, {}, {}, {}, 1.0);
    cs.SetCompositeStats(
        std::make_shared<CompositeColumnStats>(CompositeColumnStats{acs}));
    TableStatistics ts(sc);
    ts.Assign(nn + nulls, {std::move(cs)}, 1, true);
    return ts;
  };
  auto not_in_unnest = [](const Value& v) {
    return UnaryExpressionExp(
        FunctionCallExp(
            "__quantified__",
            {ConstantValueExp(v), ColumnValueExp("arr"),
             ConstantValueExp(Value("=")), ConstantValueExp(Value("ANY"))}),
        UnaryOperation::kNot);
  };
  const Value nan_val(std::numeric_limits<double>::quiet_NaN());

  const TableStatistics all_null_elems = make_stats(800, 200, 200, 1.5, 1.0);
  const TableStatistics all_null_zero_len = make_stats(800, 200, 200, 0.0, 1.0);
  const TableStatistics half_null_elems = make_stats(1000, 0, 0, 2.0, 0.5);
  const TableStatistics no_null_elems = make_stats(1000, 0, 0, 2.0, 0.0);
  const TableStatistics all_null_arrays = make_stats(0, 1000, 0, 0.0, 1.0);

  // 600 non-empty all-NULL arrays are UNKNOWN; 200 empty + 200 NULL are TRUE.
  EXPECT_NEAR(
      all_null_elems.EstimateSelectivity(sc, not_in_unnest(Value(int64_t{1}))),
      0.4, 1e-9);
  EXPECT_NEAR(all_null_elems.EstimateSelectivity(sc, not_in_unnest(nan_val)),
              0.4, 1e-9);
  // avg_len == 0 guards against fabricating NULL-element UNKNOWN mass.
  EXPECT_DOUBLE_EQ(all_null_zero_len.EstimateSelectivity(
                       sc, not_in_unnest(Value(int64_t{1}))),
                   1.0);
  // NaN with partial NULL elements: P(has NULL) = 1 - (1 - 0.5)^2 = 0.75.
  EXPECT_NEAR(half_null_elems.EstimateSelectivity(sc, not_in_unnest(nan_val)),
              0.25, 1e-9);
  EXPECT_DOUBLE_EQ(
      no_null_elems.EstimateSelectivity(sc, not_in_unnest(nan_val)), 1.0);
  EXPECT_DOUBLE_EQ(
      all_null_arrays.EstimateSelectivity(sc, not_in_unnest(nan_val)), 1.0);
}

TEST(TableStatisticsCeTest, ContainsSubstrAndRegexpUseBigramDfStats) {
  const Schema sc("logs", {Column("msg", ValueType::kVarChar)});
  StreamingStatsCollector collector(sc);
  for (int i = 0; i < 1000; ++i) {
    if (i < 80) {
      collector.AddRow(
          Row({Value("alert_quantum_fault_" + std::to_string(i))}));
    } else if (i < 700) {
      collector.AddRow(
          Row({Value("normal_heartbeat_ok_" + std::to_string(i))}));
    } else {
      collector.AddRow(Row({Value()}));
    }
  }
  TableStatistics ts(sc);
  ts.Assign(1000, collector.FinishStats(), 1, true);
  ASSERT_NE(ts.Column(0).BigramDf(), nullptr);

  const double p_rare = ts.EstimateSelectivity(
      sc,
      FunctionCallExp("CONTAINS_SUBSTR", {ColumnValueExp("msg"),
                                          ConstantValueExp(Value("QUANTUM"))}));
  const double p_common = ts.EstimateSelectivity(
      sc, FunctionCallExp(
              "CONTAINS_SUBSTR",
              {ColumnValueExp("msg"), ConstantValueExp(Value("heartbeat"))}));
  const double p_absent = ts.EstimateSelectivity(
      sc,
      FunctionCallExp("CONTAINS_SUBSTR", {ColumnValueExp("msg"),
                                          ConstantValueExp(Value("zxqvbn"))}));
  const double p_empty = ts.EstimateSelectivity(
      sc, FunctionCallExp("CONTAINS_SUBSTR", {ColumnValueExp("msg"),
                                              ConstantValueExp(Value(""))}));
  const double p_re_rare = ts.EstimateSelectivity(
      sc, FunctionCallExp("REGEXP_CONTAINS",
                          {ColumnValueExp("msg"),
                           ConstantValueExp(Value("^alert.*quantum$"))}));
  const double p_re_alt = ts.EstimateSelectivity(
      sc, FunctionCallExp("REGEXP_CONTAINS",
                          {ColumnValueExp("msg"),
                           ConstantValueExp(Value("quantum|heartbeat"))}));
  const double p_not_common = ts.EstimateSelectivity(
      sc, UnaryExpressionExp(
              FunctionCallExp("CONTAINS_SUBSTR",
                              {ColumnValueExp("msg"),
                               ConstantValueExp(Value("heartbeat"))}),
              UnaryOperation::kNot));

  const auto raw_rare =
      ts.Column(0).EstimateBigramSelectivity("QUANTUM", /*is_sampled=*/false);
  ASSERT_TRUE(raw_rare.has_value());
  EXPECT_NEAR(p_rare, std::max(700.0 * (*raw_rare), 1.0) / 1000.0, 1e-9);
  EXPECT_GT(p_rare, 0.005);
  EXPECT_LT(p_rare, 0.05);
  EXPECT_GT(p_common, 0.50);
  EXPECT_LT(p_absent, p_rare);
  EXPECT_NEAR(p_empty, 0.70, 1e-6);
  EXPECT_LT(p_re_rare, 0.05);
  EXPECT_DOUBLE_EQ(p_re_alt, 0.25);
  EXPECT_NEAR(p_not_common, 1.0 - p_common - 0.30, 1e-6);
}

TEST(TableStatisticsCeTest,
     NotRegexpContainsSkipsBigramDfStatsForAsciiLetters) {
  const Schema sc("logs", {Column("msg", ValueType::kVarChar)});
  StreamingStatsCollector collector(sc);
  for (int i = 0; i < 1000; ++i) {
    if (i < 620) {
      collector.AddRow(
          Row({Value("normal heartbeat 202699 ok " + std::to_string(i))}));
    } else if (i < 700) {
      collector.AddRow(Row({Value("other event " + std::to_string(i))}));
    } else {
      collector.AddRow(Row({Value()}));
    }
  }
  TableStatistics ts(sc);
  ts.Assign(1000, collector.FinishStats(), 1, true);
  ASSERT_NE(ts.Column(0).BigramDf(), nullptr);

  auto re_call = [](const Value& pat) {
    return FunctionCallExp("REGEXP_CONTAINS",
                           {ColumnValueExp("msg"), ConstantValueExp(pat)});
  };
  const Expression cs_upper = FunctionCallExp(
      "CONTAINS_SUBSTR",
      {ColumnValueExp("msg"), ConstantValueExp(Value("HEARTBEAT"))});

  const double p_re_upper =
      ts.EstimateSelectivity(sc, re_call(Value("HEARTBEAT")));
  const double p_not_re_upper = ts.EstimateSelectivity(
      sc,
      UnaryExpressionExp(re_call(Value("HEARTBEAT")), UnaryOperation::kNot));
  const double p_not_re_lower = ts.EstimateSelectivity(
      sc,
      UnaryExpressionExp(re_call(Value("heartbeat")), UnaryOperation::kNot));
  const double p_re_digits =
      ts.EstimateSelectivity(sc, re_call(Value("202699")));
  const double p_not_re_digits = ts.EstimateSelectivity(
      sc, UnaryExpressionExp(re_call(Value("202699")), UnaryOperation::kNot));
  const double p_not_re_empty = ts.EstimateSelectivity(
      sc, UnaryExpressionExp(re_call(Value("")), UnaryOperation::kNot));
  const double p_not_re_null = ts.EstimateSelectivity(
      sc, UnaryExpressionExp(re_call(Value()), UnaryOperation::kNot));
  const double p_cs_upper = ts.EstimateSelectivity(sc, cs_upper);
  const double p_not_cs_upper = ts.EstimateSelectivity(
      sc, UnaryExpressionExp(cs_upper, UnaryOperation::kNot));

  // Positive side keeps BigramDfStats as a case-folded upper bound.
  EXPECT_GT(p_re_upper, 0.50);
  // Negated side skips BigramDfStats when ASCII letters are present, while
  // scaling the fallback by (1 - null_frac) to respect the 3VL upper bound.
  EXPECT_NEAR(p_not_re_upper, 0.75 * (1.0 - 0.30), 1e-12);
  EXPECT_NEAR(p_not_re_lower, 0.75 * (1.0 - 0.30), 1e-12);
  // Case-insensitive CONTAINS_SUBSTR and letter-free REGEXP_CONTAINS still use
  // it.
  EXPECT_GT(p_re_digits, 0.50);
  EXPECT_NEAR(p_not_re_digits, 1.0 - p_re_digits - 0.30, 1e-6);
  EXPECT_GT(p_cs_upper, 0.50);
  EXPECT_NEAR(p_not_cs_upper, 1.0 - p_cs_upper - 0.30, 1e-6);
  // Exact empty and NULL patterns remain 0.0 under NOT.
  EXPECT_NEAR(p_not_re_empty, 0.0, 1e-12);
  EXPECT_DOUBLE_EQ(p_not_re_null, 0.0);

  // With 90% NULLs, the negated ASCII-letter fallback must stay <= 0.10.
  StreamingStatsCollector sparse_collector(sc);
  for (int i = 0; i < 1000; ++i) {
    if (i < 100) {
      sparse_collector.AddRow(
          Row({Value("normal heartbeat " + std::to_string(i))}));
    } else {
      sparse_collector.AddRow(Row({Value()}));
    }
  }
  TableStatistics sparse_ts(sc);
  sparse_ts.Assign(1000, sparse_collector.FinishStats(), 1, true);
  ASSERT_NE(sparse_ts.Column(0).BigramDf(), nullptr);

  const double p_not_re_sparse = sparse_ts.EstimateSelectivity(
      sc,
      UnaryExpressionExp(re_call(Value("HEARTBEAT")), UnaryOperation::kNot));

  EXPECT_LE(p_not_re_sparse, 0.10 + 1e-12);
  EXPECT_NEAR(p_not_re_sparse, 0.75 * (1.0 - 0.90), 1e-12);
}

TEST(TableStatisticsCeTest, StreamingCollectorIncludesSchemaIndexAndFkForCs2) {
  const Schema sc(
      "fact",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("dim_id", ValueType::kInt64, Constraint(Constraint::kForeign)),
       Column("tag_id", ValueType::kInt64, Constraint(Constraint::kIndex)),
       Column("val", ValueType::kInt64)});
  StreamingStatsCollector collector(sc);
  for (int64_t i = 0; i < 64; ++i) {
    collector.AddRow(Row({Value(i), Value(i % 8), Value(i % 4), Value(i * 3)}));
  }
  const std::string encoded = collector.FinishEncoded();
  ASSERT_FALSE(encoded.empty());
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, bundle,
                        DecodeTlcsStatsV9(encoded, sc.ColumnCount()));
  ASSERT_NE(bundle.extended_stats, nullptr);
  bool saw_dim_cs2 = false;
  bool saw_tag_cs2 = false;
  for (const ExtendedStatEntry& e : *bundle.extended_stats) {
    if (e.Kind() == ExtendedStatKind::kCs2CorrelatedSample) {
      const auto& cs2 = std::get<Cs2CorrelatedSample>(e.payload);
      if (cs2.key_cols == std::vector<uint16_t>{1}) {
        saw_dim_cs2 = true;
      }
      if (cs2.key_cols == std::vector<uint16_t>{2}) {
        saw_tag_cs2 = true;
      }
    }
  }
  EXPECT_TRUE(saw_dim_cs2);
  EXPECT_TRUE(saw_tag_cs2);
}

TEST(StreamingStatsCollectorCollationTest,
     JsonVarCharBlockOnCaseInsensitiveColumnMatchesAddRowOrderTracking) {
  Column ci_col("doc", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema("json_ci_tbl", {ci_col});
  // Bytewise non-decreasing, but not under und:ci ("B" > "a"); the two long
  // values differ bytewise inside the truncated order-tracking prefix while
  // being equal case-insensitively.
  const std::vector<std::string> vals = {R"("A")",
                                         R"("B")",
                                         R"("a")",
                                         R"("b")",
                                         R"("c")",
                                         "\"c" + std::string(400, 'A') + "\"",
                                         "\"c" + std::string(400, 'a') + "\""};
  const auto make_row = [&](size_t r) {
    return Row({Value(std::string(vals[r])).WithJson()});
  };
  StreamingStatsCollector row_major(schema);
  StreamingStatsCollector col_major(schema);
  for (size_t r = 0; r < vals.size(); ++r) {
    row_major.AddRow(make_row(r));
  }
  const auto feed_block = [&](size_t begin, size_t end) {
    std::string buf;
    std::vector<uint32_t> ends;
    for (size_t r = begin; r < end; ++r) {
      buf.append(vals[r]);
      ends.push_back(static_cast<uint32_t>(buf.size()));
    }
    col_major.RefreshBudget();
    col_major.AddVarCharBlock(0, buf.data(), ends, nullptr, /*is_json=*/true);
    std::vector<StreamingStatsCollector::SamplePick> picks;
    col_major.AdvanceRowSample(end - begin, &picks);
    for (const auto& pick : picks) {
      col_major.StoreRowSample(pick.slot, pick.phys_ord,
                               make_row(begin + pick.row_offset));
    }
    col_major.RefreshBudget();
  };

  feed_block(0, 3);
  feed_block(3, 6);
  feed_block(6, vals.size());
  const auto row_stats = row_major.FinishStats();
  const auto col_stats = col_major.FinishStats();
  const std::string row_enc = row_major.FinishEncoded();
  const std::string col_enc = col_major.FinishEncoded();

  ASSERT_EQ(row_stats.size(), 1U);
  ASSERT_EQ(col_stats.size(), 1U);
  EXPECT_TRUE(row_stats[0].IsJson());
  EXPECT_TRUE(col_stats[0].IsJson());
  EXPECT_TRUE(row_stats[0].IsNonDecreasing());
  EXPECT_TRUE(col_stats[0].IsNonDecreasing());
  ASSERT_FALSE(row_enc.empty());
  EXPECT_EQ(col_enc, row_enc);
}

TEST(StreamingStatsCollectorCollationTest,
     JsonAddVarCharOnCaseInsensitiveColumnMatchesAddRowOrderTracking) {
  Column ci_col("doc", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema("json_ci_addvarchar_tbl", {ci_col});
  // Bytewise non-decreasing, but not under und:ci ("B" > "a"); the two long
  // values differ bytewise inside the truncated order-tracking prefix while
  // being equal case-insensitively.
  const std::vector<std::string> vals = {R"("A")",
                                         R"("B")",
                                         R"("a")",
                                         R"("b")",
                                         R"("c")",
                                         "\"c" + std::string(400, 'A') + "\"",
                                         "\"c" + std::string(400, 'a') + "\""};
  StreamingStatsCollector row_major(schema);
  StreamingStatsCollector varchar_major(schema);
  StreamingStatsCollector mixed(schema);

  for (size_t r = 0; r < vals.size(); ++r) {
    const Row row({Value(std::string(vals[r])).WithJson()});
    row_major.AddRow(row);
    varchar_major.BeginRow();
    varchar_major.AddVarChar(0, vals[r], /*is_json=*/true);
    varchar_major.EndRow();
    if (r < vals.size() - 1) {
      mixed.BeginRow();
      mixed.AddVarChar(0, vals[r], /*is_json=*/true);
      mixed.EndRow();
    } else {
      mixed.AddRow(row);
    }
  }
  const auto row_stats = row_major.FinishStats();
  const auto varchar_stats = varchar_major.FinishStats();
  const auto mixed_stats = mixed.FinishStats();
  const std::string row_enc = row_major.FinishEncoded();
  const std::string varchar_enc = varchar_major.FinishEncoded();
  const std::string mixed_enc = mixed.FinishEncoded();

  ASSERT_EQ(row_stats.size(), 1U);
  ASSERT_EQ(varchar_stats.size(), 1U);
  ASSERT_EQ(mixed_stats.size(), 1U);
  EXPECT_TRUE(row_stats[0].IsJson());
  EXPECT_TRUE(varchar_stats[0].IsJson());
  EXPECT_TRUE(mixed_stats[0].IsJson());
  EXPECT_TRUE(row_stats[0].IsNonDecreasing());
  EXPECT_TRUE(varchar_stats[0].IsNonDecreasing());
  EXPECT_TRUE(mixed_stats[0].IsNonDecreasing());
  ASSERT_FALSE(row_enc.empty());
  EXPECT_EQ(varchar_enc, row_enc);
  EXPECT_EQ(mixed_enc, row_enc);
}

}  // namespace tinylamb
