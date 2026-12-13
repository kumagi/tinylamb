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
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/platform/process.hpp"
#include "common/test_util.hpp"
#include "table/fuzz/fuzz_chunk_common.hpp"
#include "table/pax_chunk/codec_block_benchmark.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {
namespace {

using Scheme = PaxChunk::Scheme;

PaxChunk AuditSingleColumnChunk(Scheme scheme, uint16_t rows,
                                std::vector<char> data, uint32_t param = 0) {
  PaxChunk::Footer footer;
  footer.row_group_count = 1;
  footer.column_count = 1;
  footer.row_counts = {rows};
  footer.column_offsets = {0};
  footer.encodings = {static_cast<uint8_t>(scheme)};
  footer.params = {param};
  data.resize(data.size() + 4);  // trailing footer-size word
  return {std::move(data), std::move(footer)};
}

TEST(PaxChunkCodecsTest, RegionCompressionRoundTripsLiteralsAndMatches) {
  std::string original;
  for (int i = 0; i < 180; ++i) {
    original.push_back(static_cast<char>(i));
  }
  original.append(400, 'x');
  original += "tail";
  const std::vector<char> expected(original.begin(), original.end());
  const auto compressed = PaxChunk::CompressRegion(original);
  ASSERT_FALSE(compressed.empty());
  const std::string_view stream(compressed.data(), compressed.size());

  const auto exact = PaxChunk::DecompressRegionExact(stream, original.size());
  const auto whole = PaxChunk::DecompressRegion(stream, original.size());
  const auto prefix = PaxChunk::DecompressRegion(stream, 181);
  const auto empty = PaxChunk::DecompressRegionExact({}, 0);

  EXPECT_LT(compressed.size(), original.size());
  ASSERT_TRUE(exact.HasValue()) << exact.GetStatus();
  EXPECT_EQ(exact.Value(), expected);
  EXPECT_EQ(whole, expected);
  EXPECT_EQ(prefix,
            (std::vector<char>(expected.begin(), expected.begin() + 181)));
  ASSERT_TRUE(empty.HasValue()) << empty.GetStatus();
  EXPECT_TRUE(empty.Value().empty());
}

TEST(PaxChunkCodecsTest, ExactRegionDecompressionChecksInputAndOutputLengths) {
  constexpr size_t kOutputSize = 40;
  // A one-byte literal followed by a 39-byte match at distance one.
  const std::array<char, 5> compressed{
      0, 'x', static_cast<char>(0x80 | (39 - 3)), 1, 0};
  const std::string_view stream(compressed.data(), compressed.size());
  std::string with_trailing_byte(stream);
  with_trailing_byte.push_back(0);

  const auto short_literal =
      PaxChunk::DecompressRegionExact(stream.substr(0, 1), kOutputSize);
  const auto short_match =
      PaxChunk::DecompressRegionExact(stream.substr(0, 4), kOutputSize);
  const auto missing_history =
      PaxChunk::DecompressRegionExact(stream.substr(2), kOutputSize);
  const auto short_output =
      PaxChunk::DecompressRegionExact(stream, kOutputSize - 1);
  const auto long_output =
      PaxChunk::DecompressRegionExact(stream, kOutputSize + 1);
  const auto trailing =
      PaxChunk::DecompressRegionExact(with_trailing_byte, kOutputSize);
  const auto zero_output = PaxChunk::DecompressRegionExact(stream, 0);
  const auto excessive =
      PaxChunk::DecompressRegionExact({}, std::numeric_limits<size_t>::max());
  const auto partial =
      PaxChunk::DecompressRegion(stream.substr(0, 4), kOutputSize);
  const auto partial_missing_history =
      PaxChunk::DecompressRegion(stream.substr(2), kOutputSize);

  EXPECT_EQ(short_literal.GetStatus(), Status::kCorruption);
  EXPECT_EQ(short_match.GetStatus(), Status::kCorruption);
  EXPECT_EQ(missing_history.GetStatus(), Status::kCorruption);
  EXPECT_EQ(short_output.GetStatus(), Status::kCorruption);
  EXPECT_EQ(long_output.GetStatus(), Status::kCorruption);
  EXPECT_EQ(trailing.GetStatus(), Status::kCorruption);
  EXPECT_EQ(zero_output.GetStatus(), Status::kCorruption);
  EXPECT_EQ(excessive.GetStatus(), Status::kCorruption);
  EXPECT_EQ(partial, std::vector<char>{'x'});
  EXPECT_TRUE(partial_missing_history.empty());
}

TEST(PaxChunkCodecsTest, OrderedDictionaryRangeFoldKeepsMaskOffsetAndBounds) {
  const std::array<int64_t, 7> values{30, -4, 0, -4, 18, 30, 0};
  const auto block = codec_benchmark::EncodeInt64Block(Scheme::kOpDict, values);
  if (!block.has_value()) {
    FAIL() << "EncodeInt64Block returned nullopt";
    return;
  }
  std::array<uint64_t, 2> mask{1, 0};
  std::array<uint64_t, 1> too_short{};
  uint64_t selected = 0;
  uint64_t count_only = 0;
  uint64_t empty = 7;
  uint64_t unused = 0;

  const bool masked = codec_benchmark::OpDictRangeFold(block.value(), -4, 18,
                                                       62, mask, &selected);
  const bool counted = codec_benchmark::OpDictRangeFold(block.value(), -3, 31,
                                                        0, {}, &count_only);
  const bool inverted =
      codec_benchmark::OpDictRangeFold(block.value(), 18, 0, 62, mask, &empty);
  const bool short_mask = codec_benchmark::OpDictRangeFold(
      block.value(), -4, 18, 62, too_short, &unused);

  ASSERT_TRUE(masked);
  EXPECT_EQ(selected, 4U);
  EXPECT_EQ(mask, (std::array<uint64_t, 2>{(UINT64_C(1) << 63) | 1, 19}));
  ASSERT_TRUE(counted);
  EXPECT_EQ(count_only, 5U);
  ASSERT_TRUE(inverted);
  EXPECT_EQ(empty, 0U);
  EXPECT_FALSE(short_mask);
}

TEST(PaxChunkCodecsTest, DictionaryHistogramHandlesByteTailAndCrossByteCodes) {
  const std::vector<int64_t> packed_by_byte{8, -3, 8, 0, -3, 8, 0, -3, 8};
  const std::vector<int64_t> straddling_bytes{11, -7, 0, 11, 4, -2, -7, 4, 11};
  const auto packed = EncOpDictI64(packed_by_byte, kNoEncodeBudget, 0);
  const auto straddling = EncOpDictI64(straddling_bytes, kNoEncodeBudget, 0);
  const auto packed_rows = static_cast<uint32_t>(packed_by_byte.size());
  const auto straddling_rows = static_cast<uint32_t>(straddling_bytes.size());
  ASSERT_EQ(packed.param, 3U);
  ASSERT_EQ(straddling.param, 5U);
  std::vector<uint64_t> packed_counts, straddling_counts;
  int64_t packed_sum = 0;
  int64_t straddling_sum = 0;

  const bool packed_hist =
      DictCodeHistogram(packed.buf.data(), packed_rows, packed.param,
                        packed.buf.data() + packed.buf.size(), &packed_counts);
  const bool straddling_hist = DictCodeHistogram(
      straddling.buf.data(), straddling_rows, straddling.param,
      straddling.buf.data() + straddling.buf.size(), &straddling_counts);
  const bool summed_packed =
      DictColumnSum(packed.buf.data(), packed_rows, packed.param,
                    packed.buf.data() + packed.buf.size(), &packed_sum);
  const bool summed_straddling = DictColumnSum(
      straddling.buf.data(), straddling_rows, straddling.param,
      straddling.buf.data() + straddling.buf.size(), &straddling_sum);

  ASSERT_TRUE(packed_hist);
  EXPECT_EQ(packed_counts, (std::vector<uint64_t>{3, 2, 4, 0}));
  ASSERT_TRUE(straddling_hist);
  EXPECT_EQ(straddling_counts, (std::vector<uint64_t>{2, 1, 1, 2, 3, 0}));
  ASSERT_TRUE(summed_packed);
  EXPECT_EQ(packed_sum, 23);
  ASSERT_TRUE(summed_straddling);
  EXPECT_EQ(straddling_sum, 25);
}

TEST(PaxChunkCodecsTest, Simple8bCountAndSumFoldFullSkippedAndPartialWords) {
  using Compare = PaxChunk::CompareOp;
  std::vector<int64_t> values(480, -2);
  values.insert(values.end(), {-2, 0, 2, 4, 8});
  const auto encoded = EncSimple8bI64(values);
  ASSERT_FALSE(encoded.buf.empty());
  const char* region = encoded.buf.data();
  const char* end = region + encoded.buf.size();
  const auto rows = static_cast<uint32_t>(values.size());
  uint64_t full_count = 0;
  uint64_t base_count = 0;
  uint64_t positive_count = 0;
  int64_t full_sum = 0;
  int64_t positive_sum = 0;

  const bool full =
      Simple8bRegionCountSum(region, rows, encoded.param, end, Compare::kGe, -2,
                             &full_count, &full_sum);
  const bool base = Simple8bRegionCountSum(
      region, rows, encoded.param, end, Compare::kEq, -2, &base_count, nullptr);
  const bool positive =
      Simple8bRegionCountSum(region, rows, encoded.param, end, Compare::kGt, 0,
                             &positive_count, &positive_sum);

  ASSERT_TRUE(full);
  EXPECT_EQ(full_count, 485U);
  EXPECT_EQ(full_sum, -948);
  ASSERT_TRUE(base);
  EXPECT_EQ(base_count, 481U);
  ASSERT_TRUE(positive);
  EXPECT_EQ(positive_count, 3U);
  EXPECT_EQ(positive_sum, 14);
}

TEST(PaxChunkCodecsTest, Simple8bZeroWidthWordHonorsAllComparisonOps) {
  using Compare = PaxChunk::CompareOp;
  const std::vector<int64_t> values(240, 5);
  const auto encoded = EncSimple8bI64(values);
  ASSERT_FALSE(encoded.buf.empty());
  const char* region = encoded.buf.data();
  const char* end = region + encoded.buf.size();
  const auto rows = static_cast<uint32_t>(values.size());
  struct Case {
    Compare op;
    int64_t lit;
    uint64_t expected_count;
    int64_t expected_sum;
  };
  const std::vector<Case> cases = {
      {Compare::kEq, 5, 240U, 1200},  {Compare::kEq, 10, 0U, 0},
      {Compare::kLe, 10, 240U, 1200}, {Compare::kLe, 5, 240U, 1200},
      {Compare::kLe, 4, 0U, 0},       {Compare::kLt, 10, 240U, 1200},
      {Compare::kLt, 5, 0U, 0},       {Compare::kGe, 0, 240U, 1200},
      {Compare::kGe, 5, 240U, 1200},  {Compare::kGe, 6, 0U, 0},
      {Compare::kGt, 0, 240U, 1200},  {Compare::kGt, 5, 0U, 0},
  };

  for (const auto& tc : cases) {
    uint64_t count = 999;
    int64_t sum = 999;
    const bool ok = Simple8bRegionCountSum(region, rows, encoded.param, end,
                                           tc.op, tc.lit, &count, &sum);

    ASSERT_TRUE(ok);
    EXPECT_EQ(count, tc.expected_count);
    EXPECT_EQ(sum, tc.expected_sum);
  }
}

TEST(PaxChunkCodecsTest, LearnedLookupFindsFirstDuplicateAndChecksItsWindow) {
  const Schema schema("learned_lookup", {Column("k", ValueType::kInt64)});
  PaxChunk::Footer footer;
  footer.row_group_count = 1;
  footer.column_count = 1;
  footer.key_column_type = static_cast<uint8_t>(ValueType::kInt64);
  footer.row_counts = {100};
  footer.column_offsets = {0};
  footer.encodings = {static_cast<uint8_t>(Scheme::kPlain)};
  footer.params = {0};
  footer.pgm_present = true;
  footer.pgm_eps = 2;
  footer.pgm_segments = {{0, 0, 1}, {20, 25, 0.5}};
  std::vector<char> data;
  for (uint64_t i = 0; i < 100; ++i) {
    AppendBE64(data, i >= 20 && i < 30 ? 20 : i);
  }
  data.resize(data.size() + 4);
  const PaxChunk chunk(std::move(data), std::move(footer));
  size_t duplicate = 0, lower = 0, inside = 0, gap = 0, outside = 0;

  const auto point = chunk.PointLookup(20, schema, &duplicate);
  const auto duplicate_start = chunk.LowerBoundIndex(20, schema, &lower);
  const auto within_window = chunk.LowerBoundIndex(35, schema, &inside);
  const auto after_gap = chunk.LowerBoundIndex(21, schema, &gap);
  const auto beyond_end = chunk.PointLookup(100, schema, &outside);

  ASSERT_EQ(point, Status::kSuccess);
  EXPECT_EQ(duplicate, 20U);
  ASSERT_EQ(duplicate_start, Status::kSuccess);
  EXPECT_EQ(lower, 20U);
  ASSERT_EQ(within_window, Status::kSuccess);
  EXPECT_EQ(inside, 35U);
  ASSERT_EQ(after_gap, Status::kSuccess);
  EXPECT_EQ(gap, 30U);
  EXPECT_EQ(beyond_end, Status::kNotExists);
}

TEST(PaxChunkCodecsTest, ForByteRandomAccessHandlesTheLastOffset) {
  using namespace pax_detail;
  std::vector<char> region;
  AppendBE64(region, static_cast<uint64_t>(-20));
  for (size_t i = 0; i < 6; ++i) {
    region.push_back(static_cast<char>(0x80));
    region.push_back(static_cast<char>(0x01));
  }
  const char* end = region.data() + region.size();
  for (uint32_t i : {0U, 5U}) {
    EXPECT_EQ(Int64AtFast(region.data(), Scheme::kForBp, 2, 6, i, end, nullptr),
              364);
    EXPECT_EQ(Int64RegionAt(region.data(), Scheme::kForBp, 2, 6, i, end), 364);
  }
  EXPECT_EQ(Int64RegionAt(region.data(), Scheme::kForBp, 2, 6, 5, end - 1), 0);
}

TEST(PaxChunkCodecsTest, DeltaForBatchDecodesTheLastOffset) {
  using namespace pax_detail;
  std::vector<int64_t> expected(kDeltaCheckpointEvery + 13, -25);
  for (size_t i = 1; i < expected.size(); ++i) {
    expected[i] = expected[i - 1] + static_cast<int64_t>((i % 7) * 257);
  }
  const auto rows = static_cast<uint16_t>(expected.size());
  auto encoded = EncDeltaForI64(expected);
  ASSERT_EQ(encoded.scheme, Scheme::kDeltaFor);
  ASSERT_EQ(encoded.param, 2U);
  ASSERT_FALSE(encoded.buf.empty());
  auto truncated = encoded.buf;
  truncated.pop_back();
  auto valid =
      AuditSingleColumnChunk(encoded.scheme, rows, std::move(encoded.buf), 2);
  auto short_chunk =
      AuditSingleColumnChunk(encoded.scheme, rows, std::move(truncated), 2);
  std::vector<int64_t> result(rows, -1);
  valid.DecodeInt64ColumnRg(0, 0, result.data());
  EXPECT_EQ(result, expected);
  short_chunk.DecodeInt64ColumnRg(0, 0, result.data());
  EXPECT_EQ(result, std::vector<int64_t>(rows, 0));
}

TEST(PaxChunkCodecsTest, BulkCascadeZerosOutputOnTruncatedInnerRuns) {
  using namespace pax_detail;
  constexpr uint32_t kRows = 2;
  std::vector<char> region;
  AppendBE64(region, 37);
  region.push_back(static_cast<char>(Scheme::kRle));
  AppendBE32(region, 1);
  AppendBE16(region, 1);
  region.push_back(static_cast<char>(0x80));  // First row uses the top value.
  AppendBE32(region, 1);
  const char* end = region.data() + region.size();
  std::array<int64_t, kRows> result{4, 5};
  ASSERT_TRUE(DecodeCascadeI64All(region.data(), Scheme::kFreq, 0, kRows, end,
                                  result.data()));
  EXPECT_EQ(result, (std::array<int64_t, kRows>{0, 0}));

  AppendBE64(region, 41);
  AppendBE32(region, 1);
  ASSERT_TRUE(DecodeCascadeI64All(region.data(), Scheme::kFreq, 0, kRows,
                                  region.data() + region.size(),
                                  result.data()));
  EXPECT_EQ(result, (std::array<int64_t, kRows>{37, 41}));
}

TEST(PaxChunkCodecsTest, AuditBuilderRejectsCorruptRowsAndUnsortedKeys) {
  for (bool text_payload : {false, true}) {
    const Schema schema(
        "audit",
        {Column("k", ValueType::kInt64),
         Column("v", text_payload ? ValueType::kVarChar : ValueType::kInt64)});
    const std::vector<Row> rows{
        Row({Value(1), text_payload ? Value("one") : Value(10)}),
        Row({Value(2), text_payload ? Value("two") : Value(20)})};
    const auto run = fuzz::MakeRun(rows, schema);
    const std::vector<SortedRun::Entry> original{run.GetEntry(0),
                                                 run.GetEntry(1)};
    for (bool compressed : {false, true}) {
      ASSERT_TRUE(
          PaxChunk::BuildFromSortedRun(run, schema, compressed).HasValue());
      for (int corruption = 0; corruption < 5; ++corruption) {
        auto entries = original;
        auto blob = run.Blob();
        if (corruption == 0) {
          entries[1].row_offset_ = static_cast<uint32_t>(blob.size());
        }
        if (corruption == 1) {
          blob.resize(entries[1].row_offset_ + 1);
        }
        if (corruption == 2) {
          std::swap(entries[0], entries[1]);
        }
        if (corruption == 3) {
          entries[1].key_offset_ = UINT32_MAX;
        }
        if (corruption == 4) {
          std::fill_n(blob.data() + entries[1].key_offset_, 4, char(-1));
        }
#ifndef NDEBUG
        if (corruption == 2 || corruption == 3) {
          // SortedRun's ctor CHECK rejects an unsorted index before
          // BuildFromSortedRun can see it, so the kCorrupt arm is
          // unreachable through the public ctor; pin the earlier death.
          EXPECT_DEATH(
              { SortedRun bad(std::move(blob), std::move(entries), 0); },
              "not sorted");
          continue;
        }
#endif
        const SortedRun bad(std::move(blob), std::move(entries), 0);
        const auto built =
            PaxChunk::BuildFromSortedRun(bad, schema, compressed);
        EXPECT_EQ(built.GetStatus(), Status::kCorrupt) << corruption;
      }
    }
  }
}

TEST(PaxChunkCodecsTest, AuditNonIntegerZoneMapsCannotPruneIntegerRanges) {
  Schema schema("zone_audit", {Column("id", ValueType::kInt64),
                               Column("text", ValueType::kVarChar),
                               Column("real", ValueType::kDouble)});
  const std::vector<Row> rows{Row({Value(10), Value("42"), Value(42.5)}),
                              Row({Value(20), Value("99"), Value(99.5)})};
  for (bool compressed : {false, true}) {
    const auto chunk = PaxChunk::BuildFromSortedRun(fuzz::MakeRun(rows, schema),
                                                    schema, compressed)
                           .MoveValue();
    EXPECT_FALSE(chunk.RGOverlapsCol(0, 0, 40, 100));
    for (const slot_t column : {slot_t{1}, slot_t{2}}) {
      EXPECT_TRUE(chunk.RGOverlapsCol(0, column, 40, 100));
      EXPECT_TRUE(chunk.RGOverlapsCol(0, column, -100, -40));
    }
  }
}

TEST(PaxChunkCodecsTest, AuditProjectionSupportsWideSchemas) {
  PaxChunk::VarcharGroupCache cache;
  const std::array<slot_t, 4> selected{0, 1023, 1024, 65534};
  cache.SelectColumns(selected);
  for (slot_t col : selected) {
    EXPECT_TRUE(cache.IsColumnSelected(col));
  }
  EXPECT_FALSE(cache.IsColumnSelected(1));
  EXPECT_FALSE(cache.IsColumnSelected(65533));
  cache.SelectColumns(std::array<slot_t, 1>{3});
  EXPECT_TRUE(cache.IsColumnSelected(3));
  EXPECT_FALSE(cache.IsColumnSelected(1024));
}

TEST(PaxChunkCodecsTest, ScanAggregateChecksProductsAndPartialSums) {
  const Schema schema(
      "agg", {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> rows;
  constexpr size_t kRows = 2 * PaxChunk::kRowGroupSize;
  for (size_t i = 0; i < kRows; ++i) {
    const int64_t value = i % PaxChunk::kRowGroupSize == 0 ? INT64_MIN : 0;
    rows.emplace_back(Row({Value(static_cast<int64_t>(i)), Value(value)}));
  }
  auto chunk =
      PaxChunk::BuildFromSortedRun(fuzz::MakeRun(rows, schema), schema);
  ASSERT_TRUE(chunk.HasValue());
  ASSERT_EQ(chunk.Value().GetFooter().row_group_count, 2U);
  for (const bool parallel : {false, true}) {
    AggPlan plan;
    for (const auto& terms : std::vector<std::vector<AggTerm>>{
             {{1, {1, 1, 1}}}, {{1, {1, 1}}, {1, {1, 1}}}, {{1, {1, 1}}}}) {
      plan.terms = terms;
      EXPECT_EQ(
          PaxChunk::ScanAggregate(chunk.Value(), plan, parallel, 2, 1, &schema)
              .GetStatus(),
          Status::kIsInfinity);
    }

    plan.terms = {{2, {1}}};
    const auto valid =
        PaxChunk::ScanAggregate(chunk.Value(), plan, parallel, 2, 1, &schema);
    ASSERT_TRUE(valid.HasValue()) << valid.GetStatus();
    EXPECT_EQ(valid.Value().count, kRows);
    EXPECT_TRUE(valid.Value().sum ==
                static_cast<platform::Int128>(INT64_MIN) * 4);
  }
}

TEST(PaxChunkCodecsTest, AuditReduceRejectsScaledOverflowAcrossSchemes) {
  const std::vector<int64_t> values(1024, INT64_MAX);
  for (Scheme scheme :
       {Scheme::kPlain, Scheme::kConst, Scheme::kRle, Scheme::kBp128}) {
    auto encoded = codec_benchmark::EncodeInt64Block(scheme, values);
    if (!encoded.has_value()) {
      ADD_FAILURE() << "integer block encoding failed";
      return;
    }
    const auto& encoded_block = *encoded;
    auto chunk =
        AuditSingleColumnChunk(scheme, static_cast<slot_t>(values.size()),
                               encoded_block.bytes, encoded_block.param);
    ReducePlan plan;
    plan.op = AggOp::kSum;
    plan.col = 0;
    plan.coeff = INT64_MAX;
    EXPECT_FALSE(ReduceColumn(chunk, plan).valid);
    plan.coeff = 1;
    const auto result = ReduceColumn(chunk, plan);
    EXPECT_TRUE(result.valid);
    EXPECT_TRUE(result.sum ==
                static_cast<platform::Int128>(INT64_MAX) * values.size());
  }
}

// A hostile column offset makes DecodeInt64ColumnRg throw std::out_of_range.
// The non-Status pushdown kernels must fail closed (invalid/empty/false) just
// like they do for the other hand-built-footer guards; the exception must not
// escape the kernel boundary into the caller.
TEST(PaxChunkCodecsTest, AuditNonStatusKernelsFailClosedOnHostileOffset) {
  PaxChunk::Footer footer;
  footer.row_group_count = 1;
  footer.column_count = 1;
  footer.row_counts = {4};
  footer.column_offsets = {0xFFFFFFFF};  // impossible offset
  footer.encodings = {static_cast<uint8_t>(Scheme::kPlain)};
  footer.params = {0};
  const PaxChunk chunk(std::vector<char>(8, 0), std::move(footer));

  ReducePlan sum;
  sum.op = AggOp::kSum;
  sum.col = 0;
  EXPECT_FALSE(ReduceColumn(chunk, sum).valid);

  ReducePlan filtered;
  filtered.op = AggOp::kCount;
  filtered.col = 0;
  filtered.preds.push_back(Predicate{.col = 0, .op = ScanOp::kEq, .lit = 1});
  EXPECT_FALSE(ReduceColumn(chunk, filtered).valid);

  EXPECT_TRUE(TopKColumn(chunk, 0, 1, false).empty());

  uint64_t count = 0;
  double total = 0.0;
  EXPECT_FALSE(Chimp128ColumnCountSum(chunk, 0, PaxChunk::CompareOp::kLe, 1.0,
                                      &count, &total));
  EXPECT_FALSE(AlpRdTansColumnCountSum(chunk, 0, PaxChunk::CompareOp::kLe, 1.0,
                                       &count, &total));
  EXPECT_FALSE(PatasColumnCountSum(chunk, 0, PaxChunk::CompareOp::kLe, 1.0,
                                   &count, &total));
  const auto grouped = GroupBySumColumn(chunk, 0, 0);
  ASSERT_TRUE(grouped.HasValue());
  EXPECT_TRUE(grouped.Value().empty());
}

// With kLane, row l + nd*t belongs to lane l. A predicate whose window is
// empty for one real lane must not leave `all_full` set: otherwise the
// full-select shortcut admits that lane's rows too.
TEST(PaxChunkCodecsTest, AuditLanePredicateWithEmptyLaneKeepsOtherLaneOnly) {
  constexpr uint32_t kRows = 64;
  std::vector<int64_t> values(kRows);
  for (uint32_t i = 0; i < kRows; ++i) {
    values[i] = (i % 2 == 0) ? 1 : 50;  // lane 0: constant 1, lane 1: 50
  }
  auto encoded = codec_benchmark::EncodeInt64Block(Scheme::kLane, values);
  ASSERT_TRUE(encoded.has_value());
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  const auto& encoded_block = *encoded;
  ASSERT_EQ(encoded_block.scheme, Scheme::kLane);
  auto chunk = AuditSingleColumnChunk(Scheme::kLane, kRows, encoded_block.bytes,
                                      encoded_block.param);

  ReducePlan plan;
  plan.op = AggOp::kCount;
  plan.col = 0;
  plan.preds.push_back(Predicate{.col = 0, .op = ScanOp::kEq, .lit = 50});
  const auto result = ReduceColumn(chunk, plan);
  ASSERT_TRUE(result.valid);
  EXPECT_EQ(result.count, kRows / 2);
}

TEST(PaxChunkCodecsTest, AuditPartialZoneMapsCannotProveWholeColumnBounds) {
  PaxChunk::Footer footer;
  footer.row_group_count = 2;
  footer.column_count = 1;
  footer.row_counts = {1, 1};
  footer.all_zm_present = true;
  footer.all_zone_mins = {1};
  footer.all_zone_maxs = {2};
  PaxChunk chunk({}, std::move(footer));
  int64_t minimum = -77, maximum = -77;
  EXPECT_NE(chunk.ColumnMinMax(0, &minimum, &maximum), Status::kSuccess);
  EXPECT_EQ(minimum, -77);
  EXPECT_EQ(maximum, -77);
}

TEST(PaxChunkCodecsTest, AuditConstMinMaxIgnoresAllNullCells) {
  std::vector<char> bytes;
  AppendBE64(bytes, 42);
  auto chunk = AuditSingleColumnChunk(Scheme::kConst, 2, std::move(bytes));
  auto footer = chunk.GetFooter();
  footer.null_present = true;
  footer.null_bitmaps = {0xC0};
  PaxChunk all_null(chunk.Data(), std::move(footer));
  for (AggOp op : {AggOp::kMin, AggOp::kMax}) {
    ReducePlan plan;
    plan.op = op;
    plan.col = 0;
    EXPECT_FALSE(ReduceColumn(all_null, plan).valid);
  }
}

TEST(PaxChunkCodecsTest, AuditCodecBenchmarkRejectsOversizedBlock) {
  std::vector<int64_t> values(65536);
  for (size_t i = 0; i < values.size(); ++i) {
    values[i] = static_cast<int64_t>(i);
  }
  EXPECT_FALSE(codec_benchmark::EncodeInt64Block(Scheme::kDict, values));
  EXPECT_TRUE(codec_benchmark::EncodeInt64Block(Scheme::kPlain, values));
  EXPECT_TRUE(codec_benchmark::EncodeInt64Block(Scheme::kRle, values));
  const std::vector<uint64_t> bits(65536, 0);
  EXPECT_FALSE(codec_benchmark::EncodeDoubleBitsBlock(Scheme::kGorillaC, bits));
  EXPECT_TRUE(codec_benchmark::EncodeDoubleBitsBlock(Scheme::kPlain, bits));
  const std::vector<std::string> strings(65536, "a");
  EXPECT_FALSE(
      codec_benchmark::EncodeVarcharBlock(Scheme::kFrontCode, strings));
  EXPECT_TRUE(codec_benchmark::EncodeVarcharBlock(Scheme::kPlain, strings));
}

TEST(PaxChunkCodecsTest, SerialKernelsReportInvalidOffsets) {
  auto original =
      AuditSingleColumnChunk(Scheme::kPlain, 2, std::vector<char>(16));
  auto footer = original.GetFooter();
  footer.column_offsets[0] = UINT32_MAX;
  PaxChunk corrupt(original.Data(), std::move(footer));
  EXPECT_FALSE(VectorizedScanColumn(corrupt, 0, ScanOp::kEq, 1).HasValue());
  const std::vector<int64_t> values{1};
  EXPECT_FALSE(VectorizedScanColumnInList(corrupt, 0, values).HasValue());
  AggPlan plan;
  plan.terms.push_back(AggTerm{.coeff = 1, .cols = {0}});
  EXPECT_FALSE(PaxChunk::ScanAggregate(corrupt, plan).HasValue());
}

TEST(PaxChunkCodecsTest, AuditGroupSumReportsCorruptGroupAndOverflows) {
  std::vector<char> data;
  AppendBE64(data, static_cast<uint64_t>(INT64_MAX));
  auto chunk = AuditSingleColumnChunk(Scheme::kConst, 2, std::move(data));
  // INT64_MAX * 2 rows overflows int64: both group-by kernels surface the
  // ground-truth "integer overflow in SUM" error instead of a wrapped
  // subtotal.
  EXPECT_EQ(GroupBySumColumns(chunk, {0}, 0).GetStatus(), Status::kIsInfinity);
  EXPECT_EQ(GroupBySumColumn(chunk, 0, 0).GetStatus(), Status::kIsInfinity);
  auto footer = chunk.GetFooter();
  footer.column_offsets[0] = UINT32_MAX;
  PaxChunk corrupt(chunk.Data(), std::move(footer));
  EXPECT_EQ(GroupBySumColumns(corrupt, {0}, 0).GetStatus(),
            Status::kCorruption);
  EXPECT_EQ(GroupBySumColumns(chunk, {1}, 0).GetStatus(),
            Status::kInvalidArgument);
}

TEST(PaxChunkCodecsTest, AuditFooterSumsRefuseWrappedColumnStats) {
  const Schema sc("audit", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)});
  // A serial sum that leaves int64 inside one row group wraps the recorded
  // P.sum; the column must be marked invalid so metadata-only sums refuse.
  std::vector<Row> wrapped{Row({Value(1), Value(INT64_MAX)}),
                           Row({Value(2), Value(1)})};
  // Each row group's own sum stays inside int64 but their fold does not:
  // 1023 zeros of slack in group 0 keep its subtotal exactly INT64_MAX.
  std::vector<Row> fold_wrapped{Row({Value(1), Value(INT64_MAX)})};
  for (uint32_t i = 0; i < 1023; ++i) {
    fold_wrapped.push_back(Row({Value(static_cast<int64_t>(i + 2)), Value(0)}));
  }
  fold_wrapped.push_back(Row({Value(1025), Value(1)}));
  // Control: the same shape whose total stays inside int64 must still
  // answer from metadata.
  const std::vector<Row> exact{Row({Value(1), Value(INT64_MAX)}),
                               Row({Value(2), Value(-1)})};
  for (bool compressed : {false, true}) {
    for (const auto* rows : {&wrapped, &fold_wrapped}) {
      const auto built = PaxChunk::BuildFromSortedRun(fuzz::MakeRun(*rows, sc),
                                                      sc, compressed);
      ASSERT_TRUE(built.HasValue()) << compressed;
      const PaxChunk& chunk = built.Value();
      const PaxChunk::Footer& f = chunk.GetFooter();
      ASSERT_TRUE(f.col_stats_present);
      ASSERT_GT(f.col_sum_valid.size(), 1U);
      EXPECT_EQ(f.col_sum_valid[1], 0U) << compressed;
      int64_t sum = 7;
      uint64_t count = 7;
      EXPECT_FALSE(FastColumnSum(chunk, 1, &sum, &count)) << compressed;
      EXPECT_EQ(sum, 7);
      EXPECT_EQ(count, 7U);
    }
    const auto built =
        PaxChunk::BuildFromSortedRun(fuzz::MakeRun(exact, sc), sc, compressed);
    ASSERT_TRUE(built.HasValue()) << compressed;
    int64_t sum = 0;
    uint64_t count = 0;
    ASSERT_TRUE(FastColumnSum(built.Value(), 1, &sum, &count)) << compressed;
    EXPECT_EQ(sum, INT64_MAX - 1);
    EXPECT_EQ(count, 2U);
  }
}

TEST(PaxChunkCodecsTest, FastColumnSumExcludesNullsFromCount) {
  const Schema sc(
      "fast_sum_nulls",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("v", ValueType::kInt64)},
      0, 1);

  std::vector<Row> mixed;
  int64_t expected_sum = 0;
  uint64_t expected_count = 0;
  // 1037 rows: one full 1024-row group plus a 13-row tail (non-multiple of 8)
  // to exercise both full-byte popcount and MSB-first tail masking.
  for (int64_t i = 0; i < 1037; ++i) {
    if (i % 3 == 0) {
      mixed.push_back(Row({Value(i), Value()}));
    } else {
      const int64_t v = (i % 17) - 5;
      mixed.push_back(Row({Value(i), Value(v)}));
      expected_sum += v;
      ++expected_count;
    }
  }
  std::vector<Row> all_null;
  all_null.reserve(11);
  for (int64_t i = 0; i < 11; ++i) {
    all_null.push_back(Row({Value(i), Value()}));
  }

  for (bool compressed : {false, true}) {
    const auto mixed_chunk =
        PaxChunk::BuildFromSortedRun(fuzz::MakeRun(mixed, sc), sc, compressed);
    ASSERT_TRUE(mixed_chunk.HasValue()) << compressed;
    int64_t sum = 0;
    uint64_t count = 0;
    ASSERT_TRUE(FastColumnSum(mixed_chunk.Value(), 1, &sum, &count))
        << compressed;
    EXPECT_EQ(sum, expected_sum) << compressed;
    EXPECT_EQ(count, expected_count) << compressed;

    AggPlan no_pred;
    no_pred.terms.push_back(AggTerm{.coeff = 1, .cols = {1}});
    const auto fast_res = PaxChunk::ScanAggregate(mixed_chunk.Value(), no_pred);
    ASSERT_TRUE(fast_res.HasValue()) << compressed;
    AggPlan tautology = no_pred;
    tautology.preds.push_back(Predicate{.col = 0, .op = ScanOp::kGe, .lit = 0});
    const auto gen_res =
        PaxChunk::ScanAggregate(mixed_chunk.Value(), tautology);
    ASSERT_TRUE(gen_res.HasValue()) << compressed;
    EXPECT_EQ(fast_res.Value().sum, gen_res.Value().sum) << compressed;
    EXPECT_EQ(fast_res.Value().count, gen_res.Value().count) << compressed;

    const auto null_chunk = PaxChunk::BuildFromSortedRun(
        fuzz::MakeRun(all_null, sc), sc, compressed);
    ASSERT_TRUE(null_chunk.HasValue()) << compressed;
    ASSERT_TRUE(FastColumnSum(null_chunk.Value(), 1, &sum, &count))
        << compressed;
    EXPECT_EQ(sum, 0) << compressed;
    EXPECT_EQ(count, 0U) << compressed;
  }
}

TEST(PaxChunkCodecsTest, GroupBySumSkipsNullSummandsButKeepsTheirGroups) {
  // Storage schema: id(pk, int64), qty(int64, nullable), name(varchar,
  // not null), score(double), flag(int64). Group on flag, sum on qty.
  const Schema sc = fuzz::MakeStorageSchema();
  // flag 1: one non-null summand; flag 2: only NULL summands (the group
  // must still appear, with count == 0 == "SUM is NULL"); flag 3: mixed.
  const std::vector<Row> rows{
      Row({Value(0), Value(10), Value("a"), Value(0.5), Value(1)}),
      Row({Value(1), Value(), Value("b"), Value(0.5), Value(2)}),
      Row({Value(2), Value(), Value("c"), Value(0.5), Value(2)}),
      Row({Value(3), Value(), Value("d"), Value(0.5), Value(3)}),
      Row({Value(4), Value(20), Value("e"), Value(0.5), Value(3)})};
  for (bool compressed : {false, true}) {
    const auto built =
        PaxChunk::BuildFromSortedRun(fuzz::MakeRun(rows, sc), sc, compressed);
    ASSERT_TRUE(built.HasValue()) << compressed;
    const PaxChunk& chunk = built.Value();
    {
      const auto by_flag = GroupBySumColumn(chunk, 4, 1, &sc);
      ASSERT_TRUE(by_flag.HasValue()) << compressed;
      ASSERT_EQ(by_flag.Value().size(), 3U) << compressed;
      for (const GroupByEntry& e : by_flag.Value()) {
        switch (e.key) {
          case 1:
            EXPECT_EQ(e.sum, 10);
            EXPECT_EQ(e.count, 1U);
            break;
          case 2:
            EXPECT_EQ(e.sum, 0);
            EXPECT_EQ(e.count, 0U);  // all summands NULL => SUM is NULL
            break;
          case 3:
            EXPECT_EQ(e.sum, 20);
            EXPECT_EQ(e.count, 1U);  // the NULL row did not count
            break;
          default:
            FAIL() << "unexpected group key " << e.key;
        }
      }
    }
    {
      const auto by_flag = GroupBySumColumns(chunk, {4}, 1, &sc);
      ASSERT_TRUE(by_flag.HasValue()) << compressed;
      ASSERT_EQ(by_flag.Value().size(), 3U) << compressed;
      for (const GroupByEntryN& e : by_flag.Value()) {
        ASSERT_EQ(e.key.size(), 1U);
        switch (e.key[0]) {
          case 1:
            EXPECT_EQ(e.sum, 10);
            EXPECT_EQ(e.count, 1U);
            break;
          case 2:
            EXPECT_EQ(e.sum, 0);
            EXPECT_EQ(e.count, 0U);
            break;
          case 3:
            EXPECT_EQ(e.sum, 20);
            EXPECT_EQ(e.count, 1U);
            break;
          default:
            FAIL() << "unexpected group key " << e.key[0];
        }
      }
    }
  }
}

TEST(PaxChunkCodecsTest, AuditDoubleAggregatesRejectOversizedFallback) {
  auto chunk = AuditSingleColumnChunk(
      Scheme::kConst, PaxChunk::kRowGroupSize + 1, std::vector<char>(8));
  uint64_t count = 99;
  double sum = 99;
  EXPECT_FALSE(Chimp128ColumnCountSum(chunk, 0, PaxChunk::CompareOp::kEq, 0,
                                      &count, &sum));
  EXPECT_FALSE(AlpRdTansColumnCountSum(chunk, 0, PaxChunk::CompareOp::kEq, 0,
                                       &count, &sum));
  EXPECT_FALSE(
      PatasColumnCountSum(chunk, 0, PaxChunk::CompareOp::kEq, 0, &count, &sum));
  EXPECT_EQ(count, 99U);
  EXPECT_EQ(sum, 99);
}

TEST(PaxChunkCodecsTest, AuditOpDictClampComparesDecodedEmptyString) {
  const std::vector<std::string_view> values{"abc", "def", "ghi", "abc"};
  auto encoded = EncOpDictStr(values);
  ASSERT_FALSE(encoded.buf.empty());
  // Three dictionary entries use two bits/code; 3 is a corrupt high code,
  // decoded as the empty string, which is absent from this dictionary.
  encoded.buf[2] = static_cast<char>(0x1B);
  auto chunk =
      AuditSingleColumnChunk(Scheme::kOpDict, 4, encoded.buf, encoded.param);
  for (StrScanOp op :
       {StrScanOp::kEq, StrScanOp::kNe, StrScanOp::kLt, StrScanOp::kLe,
        StrScanOp::kGt, StrScanOp::kGe, StrScanOp::kPrefix}) {
    for (const std::string_view needle : {"", "abc", "a", "def", "zzz"}) {
      EXPECT_EQ(VarcharFilterCount(chunk, 0, op, needle),
                VarcharFilterSelection(chunk, 0, op, needle).count);
    }
  }
  EXPECT_EQ(VarcharFilterCount(chunk, 0, StrScanOp::kEq, ""), 1U);
  EXPECT_EQ(VarcharFilterCount(chunk, 0, StrScanOp::kEq, "abc"), 1U);
}

TEST(PaxChunkCodecsTest, AuditCodecRejectsTruncatedCheckpointCount) {
  const std::vector<int64_t> values(
      (static_cast<size_t>(UINT16_MAX) + 1) * kInterpBlockRows, 1);
  // INTERP stores checkpoint count in u16; this previously emitted 0 in the
  // header while returning an apparently successful encoded block.
  EXPECT_FALSE(codec_benchmark::EncodeInt64Block(Scheme::kInterp, values));
}

TEST(PaxChunkCodecsTest, AuditBp128FullWidthRoundTrip) {
  std::vector<int64_t> values(257);
  for (size_t i = 0; i < values.size(); ++i) {
    values[i] = i % 2 == 0 ? std::numeric_limits<int64_t>::min()
                           : std::numeric_limits<int64_t>::max();
  }
  const EncodedCol encoded = EncBp128I64(values);
  Bp128Region region{};
  ASSERT_TRUE(ParseBp128Region(
      encoded.buf.data(), static_cast<uint32_t>(values.size()), encoded.param,
      encoded.buf.data() + encoded.buf.size(), &region));
  std::vector<int64_t> decoded(values.size());
  DecodeBp128All(region, decoded.data());
  EXPECT_EQ(decoded, values);
}

TEST(PaxChunkCodecsTest, ScaledSumChecksProductAndAdditionBounds) {
  constexpr platform::Int128 kMin =
      std::numeric_limits<platform::Int128>::min();
  constexpr platform::Int128 kMax =
      std::numeric_limits<platform::Int128>::max();
  struct Case {
    int64_t coefficient;
    platform::Int128 subtotal;
    platform::Int128 initial;
    bool fits;
    platform::Int128 expected;
  };
  const auto cases = std::to_array<Case>({
      {.coefficient = 0,
       .subtotal = kMin,
       .initial = kMax,
       .fits = true,
       .expected = kMax},
      {.coefficient = 1,
       .subtotal = kMin,
       .initial = 0,
       .fits = true,
       .expected = kMin},
      {.coefficient = 1,
       .subtotal = kMax,
       .initial = 0,
       .fits = true,
       .expected = kMax},
      {.coefficient = -1,
       .subtotal = kMin,
       .initial = 0,
       .fits = false,
       .expected = 0},
      {.coefficient = -1,
       .subtotal = kMax,
       .initial = 0,
       .fits = true,
       .expected = -kMax},
      {.coefficient = 2,
       .subtotal = kMax / 2,
       .initial = 0,
       .fits = true,
       .expected = kMax - 1},
      {.coefficient = 2,
       .subtotal = (kMax / 2) + 1,
       .initial = 0,
       .fits = false,
       .expected = 0},
      {.coefficient = 2,
       .subtotal = kMin / 2,
       .initial = 0,
       .fits = true,
       .expected = kMin},
      {.coefficient = 2,
       .subtotal = (kMin / 2) - 1,
       .initial = 0,
       .fits = false,
       .expected = 0},
      {.coefficient = -2,
       .subtotal = (kMax / 2) + 1,
       .initial = 0,
       .fits = true,
       .expected = kMin},
      {.coefficient = -2,
       .subtotal = (kMax / 2) + 2,
       .initial = 0,
       .fits = false,
       .expected = 0},
      {.coefficient = -2,
       .subtotal = (kMin / 2) + 1,
       .initial = 0,
       .fits = true,
       .expected = kMax - 1},
      {.coefficient = -2,
       .subtotal = kMin / 2,
       .initial = 0,
       .fits = false,
       .expected = 0},
      {.coefficient = 3,
       .subtotal = kMin / 3,
       .initial = 0,
       .fits = true,
       .expected = (kMin / 3) * 3},
      {.coefficient = 3,
       .subtotal = (kMin / 3) - 1,
       .initial = 0,
       .fits = false,
       .expected = 0},
      {.coefficient = -3,
       .subtotal = kMax / 3,
       .initial = 0,
       .fits = true,
       .expected = -(kMax / 3) * 3},
      {.coefficient = -3,
       .subtotal = (kMax / 3) + 1,
       .initial = 0,
       .fits = false,
       .expected = 0},
      {.coefficient = INT64_MIN,
       .subtotal = static_cast<platform::Int128>(1) << 64,
       .initial = 0,
       .fits = true,
       .expected = kMin},
      {.coefficient = INT64_MIN,
       .subtotal = (static_cast<platform::Int128>(1) << 64) + 1,
       .initial = 0,
       .fits = false,
       .expected = 0},
      {.coefficient = 1,
       .subtotal = 1,
       .initial = kMax,
       .fits = false,
       .expected = kMax},
      {.coefficient = 1,
       .subtotal = -1,
       .initial = kMin,
       .fits = false,
       .expected = kMin},
      {.coefficient = 1,
       .subtotal = kMin,
       .initial = kMax,
       .fits = true,
       .expected = -1},
      {.coefficient = 1,
       .subtotal = kMax,
       .initial = kMin,
       .fits = true,
       .expected = -1},
      {.coefficient = 2,
       .subtotal = kMax,
       .initial = kMin,
       .fits = false,
       .expected = kMin},
  });
  for (size_t i = 0; i < cases.size(); ++i) {
    SCOPED_TRACE(i);
    const Case& test = cases[i];
    platform::Int128 total = test.initial;
    EXPECT_EQ(TryAccumulateScaledSum(test.coefficient, test.subtotal, &total),
              test.fits);
    EXPECT_EQ(total, test.expected);
  }
}

TEST(PaxChunkCodecsTest, BitWriterAndWordBitReaderRoundTrip) {
  BitWriter writer;
  for (int w = 1; w <= 64; ++w) {
    const uint64_t mask =
        (w == 64) ? ~uint64_t{0} : ((uint64_t{1} << w) - 1ULL);
    const uint64_t val =
        (0xA5A5F0F012345678ULL ^ static_cast<uint64_t>(w)) & mask;
    writer.put(val, w);
  }
  writer.finish();

  WordBitReader reader(writer.buf.data(),
                       writer.buf.data() + writer.buf.size());
  for (int w = 1; w <= 64; ++w) {
    const uint64_t mask =
        (w == 64) ? ~uint64_t{0} : ((uint64_t{1} << w) - 1ULL);
    const uint64_t expected =
        (0xA5A5F0F012345678ULL ^ static_cast<uint64_t>(w)) & mask;
    EXPECT_EQ(reader.get(w), expected) << "width=" << w;
  }
}

TEST(PaxChunkCodecsTest, ZigZagEncodingRoundTrip) {
  const std::vector<int64_t> inputs = {0,
                                       1,
                                       -1,
                                       2,
                                       -2,
                                       42,
                                       -42,
                                       1000000000LL,
                                       -1000000000LL,
                                       INT32_MIN,
                                       INT32_MAX,
                                       INT64_MIN,
                                       INT64_MAX};
  for (int64_t v : inputs) {
    const uint64_t zz = StreamVByteZigZag(v);
    EXPECT_EQ(StreamVByteUnZigZag(zz), v);
    const uint64_t zz64 = EncodeZigZag64(static_cast<uint64_t>(v));
    EXPECT_EQ(static_cast<int64_t>(DecodeZigZag64(zz64)), v);
  }
}

TEST(PaxChunkCodecsTest, ConstAndRleAndRleBpAndRleIdxRoundTrip) {
  // 1. kConst
  const EncodedCol c = EncConstI64(777);
  EXPECT_EQ(c.scheme, Scheme::kConst);
  EXPECT_EQ(Int64RegionAt(c.buf.data(), c.scheme, c.param, 100, 55,
                          c.buf.data() + c.buf.size()),
            777);

  // 2. Sorted runs for kRle / kRleBp / kRleIdx
  std::vector<int64_t> runs;
  runs.reserve(16);
  for (int r = 0; r < 16; ++r) {
    for (int k = 0; k < 20; ++k) {
      runs.push_back(100 + (r * 10));
    }
  }
  const auto n = static_cast<uint32_t>(runs.size());

  const EncodedCol rle = EncRleI64(runs);
  ASSERT_FALSE(rle.buf.empty());
  for (uint32_t i = 0; i < n; i += 17) {
    EXPECT_EQ(Int64RegionAt(rle.buf.data(), rle.scheme, rle.param, n, i,
                            rle.buf.data() + rle.buf.size()),
              runs[i]);
  }

  const EncodedCol rle_bp = EncRleBpI64(runs);
  ASSERT_FALSE(rle_bp.buf.empty());
  RleBpRegion parsed_bp{};
  ASSERT_TRUE(ParseRleBpRegion(rle_bp.buf.data(), n, rle_bp.param,
                               rle_bp.buf.data() + rle_bp.buf.size(),
                               &parsed_bp));
  EXPECT_EQ(RleBpValueAt(parsed_bp, 0), 100);
  EXPECT_EQ(RleBpLengthAt(parsed_bp, 0), 20U);

  const EncodedCol rle_idx = EncRleIdxI64(runs);
  ASSERT_FALSE(rle_idx.buf.empty());
  RleIdxRegion parsed_idx{};
  ASSERT_TRUE(ParseRleIdxRegion(rle_idx.buf.data(), n, rle_idx.param,
                                rle_idx.buf.data() + rle_idx.buf.size(),
                                &parsed_idx));
  EXPECT_EQ(RleIdxLowerBound(parsed_idx, 150), 5U);
  EXPECT_EQ(RleIdxUpperBound(parsed_idx, 150), 6U);
  EXPECT_EQ(RleIdxRowBefore(parsed_idx, 5U), 100U);
}

TEST(PaxChunkCodecsTest, StreamVByteAndRle8AndRleDeltaRoundTrip) {
  std::vector<int64_t> vals(256);
  for (size_t i = 0; i < vals.size(); ++i) {
    vals[i] = static_cast<int64_t>((i * 3) - 50);
  }
  const auto n = static_cast<uint32_t>(vals.size());

  // StreamVByte
  const EncodedCol svb = EncStreamVByteI64(vals);
  ASSERT_FALSE(svb.buf.empty());
  StreamVByteRegion svb_reg{};
  ASSERT_TRUE(ParseStreamVByteRegion(
      svb.buf.data(), n, svb.param, svb.buf.data() + svb.buf.size(), &svb_reg));
  std::vector<int64_t> decoded_svb(n);
  DecodeStreamVByteAll(svb_reg, decoded_svb.data());
  EXPECT_EQ(decoded_svb, vals);
  EXPECT_EQ(StreamVByteLowerBound(svb_reg, vals[100]), 100U);

  // Rle8
  const EncodedCol rle8 = EncRle8I64(vals);
  ASSERT_FALSE(rle8.buf.empty());
  std::vector<int64_t> decoded_rle8(n);
  ASSERT_TRUE(DecodeRle8All(rle8.buf.data(), n, rle8.param,
                            rle8.buf.data() + rle8.buf.size(),
                            decoded_rle8.data()));
  EXPECT_EQ(decoded_rle8, vals);
  EXPECT_EQ(Rle8ValueAtParsed(rle8.buf.data(), n, rle8.param,
                              rle8.buf.data() + rle8.buf.size(), 77),
            vals[77]);

  // RleDelta
  const EncodedCol rle_delta = EncRleDeltaI64(vals);
  ASSERT_FALSE(rle_delta.buf.empty());
  std::vector<int64_t> decoded_rd(n);
  ASSERT_TRUE(DecodeRleDeltaAll(rle_delta.buf.data(), n, rle_delta.param,
                                rle_delta.buf.data() + rle_delta.buf.size(),
                                decoded_rd.data()));
  EXPECT_EQ(decoded_rd, vals);
}

TEST(PaxChunkCodecsTest, Bp128AndFastPforAndDeltaPForAndSimdForRoundTrip) {
  std::vector<int64_t> vals(300);
  for (size_t i = 0; i < vals.size(); ++i) {
    vals[i] = 1000 + static_cast<int64_t>((i * 5) + (i % 7));
  }
  // Inject a couple of outliers for PFOR exception lanes
  vals[33] = 500000;
  vals[177] = 900000;
  const auto n = static_cast<uint32_t>(vals.size());

  // Bp128
  const EncodedCol bp128 = EncBp128I64(vals);
  ASSERT_FALSE(bp128.buf.empty());
  Bp128Region bp_reg{};
  ASSERT_TRUE(ParseBp128Region(bp128.buf.data(), n, bp128.param,
                               bp128.buf.data() + bp128.buf.size(), &bp_reg));
  std::vector<int64_t> dec_bp(n);
  DecodeBp128All(bp_reg, dec_bp.data());
  EXPECT_EQ(dec_bp, vals);
  uint64_t bp_cnt = 0;
  int64_t bp_sum = 0;
  ASSERT_TRUE(Bp128RegionCountSumParsed(bp_reg, PaxChunk::CompareOp::kGe, 0,
                                        &bp_cnt, &bp_sum));
  EXPECT_EQ(bp_cnt, n);

  // FastPfor
  const EncodedCol fpfor = EncFastPforI64(vals);
  ASSERT_FALSE(fpfor.buf.empty());
  FastPforRegion fp_reg{};
  ASSERT_TRUE(ParseFastPforRegion(fpfor.buf.data(), n, fpfor.param,
                                  fpfor.buf.data() + fpfor.buf.size(),
                                  &fp_reg));
  std::vector<int64_t> dec_fp(n);
  DecodeFastPforAll(fp_reg, dec_fp.data());
  EXPECT_EQ(dec_fp, vals);

  // DeltaFastPfor on stationary deltas
  std::vector<int64_t> delta_vals(300);
  int64_t cur = 1000;
  for (size_t i = 0; i < delta_vals.size(); ++i) {
    cur += static_cast<int64_t>(5 + (i % 4));
    if (i == 70) {
      cur += 50000;
    }
    delta_vals[i] = cur;
  }
  const EncodedCol dfpfor = EncDeltaFastPforI64(delta_vals);
  ASSERT_FALSE(dfpfor.buf.empty());
  DeltaFastPforRegion dfp_reg{};
  ASSERT_TRUE(ParseDeltaFastPforRegion(dfpfor.buf.data(), n, dfpfor.param,
                                       dfpfor.buf.data() + dfpfor.buf.size(),
                                       &dfp_reg));
  std::vector<int64_t> dec_dfp(n);
  DecodeDeltaFastPforAll(dfp_reg, dec_dfp.data());
  EXPECT_EQ(dec_dfp, delta_vals);

  // SimdFor
  const EncodedCol sfor = EncSimdForI64(vals);
  ASSERT_FALSE(sfor.buf.empty());
  SimdForRegion sf_reg{};
  ASSERT_TRUE(ParseSimdForRegion(sfor.buf.data(), n, sfor.param,
                                 sfor.buf.data() + sfor.buf.size(), &sf_reg));
  std::vector<int64_t> dec_sf(n);
  DecodeSimdForAll(sf_reg, dec_sf.data());
  EXPECT_EQ(dec_sf, vals);
}

TEST(PaxChunkCodecsTest, EliasFanoAndInterpAndPBitSRoundTrip) {
  std::vector<int64_t> mono(200);
  for (size_t i = 0; i < mono.size(); ++i) {
    mono[i] = static_cast<int64_t>((i * 11) + 50);
  }
  const auto n = static_cast<uint32_t>(mono.size());

  // EliasFano
  const EncodedCol ef = EncEliasFanoI64(mono);
  ASSERT_FALSE(ef.buf.empty());
  for (uint32_t i = 0; i < n; i += 19) {
    EXPECT_EQ(Int64AtEliasFano(ef.buf.data(), ef.param, n, i,
                               ef.buf.data() + ef.buf.size(), nullptr),
              mono[i]);
  }
  uint32_t lb_pos = 0;
  ASSERT_TRUE(RegionLowerBound(ef.buf.data(), ef.scheme, ef.param, n, mono[45],
                               &lb_pos, ef.buf.data() + ef.buf.size(),
                               nullptr));
  EXPECT_EQ(lb_pos, 45U);

  // Interp
  const EncodedCol interp = EncInterpI64(mono);
  ASSERT_FALSE(interp.buf.empty());
  InterpRegion interp_reg{};
  ASSERT_TRUE(ParseInterpRegion(interp.buf.data(), n, interp.param,
                                interp.buf.data() + interp.buf.size(),
                                &interp_reg));
  std::vector<int64_t> dec_interp(n);
  DecodeInterpAll(interp_reg, dec_interp.data());
  EXPECT_EQ(dec_interp, mono);

  // PBitS
  const EncodedCol pbits = EncPBitSI64(mono, kNoEncodeBudget, true);
  ASSERT_FALSE(pbits.buf.empty());
  PBitSRegion pbits_reg{};
  ASSERT_TRUE(ParsePBitSRegion(pbits.buf.data(), n, pbits.param,
                               pbits.buf.data() + pbits.buf.size(),
                               &pbits_reg));
  std::vector<int64_t> dec_pbits(n);
  DecodePBitSAll(pbits_reg, dec_pbits.data());
  EXPECT_EQ(dec_pbits, mono);
}

TEST(PaxChunkCodecsTest, Float64AndVarcharCodecsRoundTrip) {
  std::vector<uint64_t> fbits(128);
  for (size_t i = 0; i < fbits.size(); ++i) {
    const double d = 10.25 + (static_cast<double>(i) * 0.5);
    fbits[i] = Chimp128Bits(d);
  }
  const auto fn = static_cast<uint32_t>(fbits.size());

  const EncodedCol chimp128 = EncChimp128F64(fbits);
  ASSERT_FALSE(chimp128.buf.empty());
  Chimp128Region c128_reg{};
  ASSERT_TRUE(ParseChimp128Region(chimp128.buf.data(), fn, chimp128.param,
                                  chimp128.buf.data() + chimp128.buf.size(),
                                  &c128_reg));
  EXPECT_TRUE(Chimp128MetadataMatches(c128_reg));
  {
    std::vector<uint64_t> decoded(fbits.size());
    size_t offset = 0;
    for (uint32_t i = 0; i < c128_reg.block_count; ++i) {
      const auto& block = c128_reg.blocks[i];
      ASSERT_LE(offset + block.rows, decoded.size());
      ASSERT_TRUE(DecodeChimp128Block(block, decoded.data() + offset));
      offset += block.rows;
    }
    ASSERT_EQ(offset, fbits.size());
    EXPECT_EQ(decoded, fbits);
  }

  const EncodedCol patas = EncPatasF64(fbits);
  ASSERT_FALSE(patas.buf.empty());
  PatasRegion patas_reg{};
  ASSERT_TRUE(ParsePatasRegion(patas.buf.data(), fn, patas.param,
                               patas.buf.data() + patas.buf.size(),
                               &patas_reg));
  EXPECT_TRUE(PatasMetadataMatches(patas_reg));
  {
    std::vector<uint64_t> decoded(fbits.size());
    size_t offset = 0;
    for (uint32_t i = 0; i < patas_reg.block_count; ++i) {
      const auto& block = patas_reg.blocks[i];
      ASSERT_LE(offset + block.rows, decoded.size());
      ASSERT_TRUE(DecodePatasBlock(block, decoded.data() + offset));
      offset += block.rows;
    }
    ASSERT_EQ(offset, fbits.size());
    EXPECT_EQ(decoded, fbits);
  }

  // Varchar codecs: FrontCode, OpDict
  std::vector<std::string> strs;
  std::vector<std::string_view> svs;
  strs.reserve(64);
  svs.reserve(64);
  for (int i = 0; i < 64; ++i) {
    strs.push_back("Customer#" + std::to_string(1000 + (i % 8)));
  }
  for (const auto& s : strs) {
    svs.emplace_back(s);
  }
  const auto sn = static_cast<uint32_t>(svs.size());

  const EncodedCol op_dict = EncOpDictStr(svs);
  ASSERT_FALSE(op_dict.buf.empty());
  for (uint32_t i = 0; i < sn; i += 7) {
    const Value v =
        VarcharRegionAt(op_dict.buf.data(), op_dict.scheme, op_dict.param, sn,
                        i, op_dict.buf.data() + op_dict.buf.size());
    EXPECT_EQ(v.value.varchar_value, svs[i]);
  }

  const EncodedCol fc = EncFrontCodeStr(svs);
  ASSERT_FALSE(fc.buf.empty());
  for (uint32_t i = 0; i < sn; i += 9) {
    std::string out;
    ASSERT_TRUE(DecodeFrontCodeAtInto(fc.buf.data(), fc.param, sn, i,
                                      fc.buf.data() + fc.buf.size(), &out));
    EXPECT_EQ(out, svs[i]);
  }
}

TEST(PaxChunkCodecsTest, AuditHuffDictCheckpointBitPositionsArePinned) {
  // kHuffDict's ckpt[e] records the bit position at which row 64e starts.
  // HuffDictValueAt seeks to it verbatim while DecodeHuffDictAll walks from
  // bit 0, so ValidateWalk's semantic replay must pin every checkpoint
  // against the walk. The structural checks alone (ckpt[0]==0, monotone,
  // < slen*8) admit a checkpoint landing MID-SYMBOL -- a Kraft-complete
  // tree decodes every bit pattern -- which would make point reads return
  // different values than a scan of the same committed rows.
  const Schema schema("huffdict_ckpt", {Column("k", ValueType::kInt64)});
  // 200 sorted rows over 8 distinct values: one row group (ncp = 4), so
  // ckpt[1] (row 64's start) has a successor checkpoint to stay monotone
  // against and >= 64 stream bits separating it from ckpt[2].
  const std::vector<uint64_t> freq_of_distinct{100, 40, 25, 15, 10, 5, 3, 2};
  std::vector<Row> rows;
  rows.reserve(200);
  int64_t v = 0;
  for (const uint64_t f : freq_of_distinct) {
    for (uint64_t k = 0; k < f; ++k) {
      rows.emplace_back(Row({Value(v)}));
    }
    ++v;
  }
  ASSERT_EQ(rows.size(), 200U);

  struct ScopedForceScheme {
    ScopedForceScheme(const ScopedForceScheme&) = delete;
    ScopedForceScheme& operator=(const ScopedForceScheme&) = delete;
    ScopedForceScheme(ScopedForceScheme&&) = delete;
    ScopedForceScheme& operator=(ScopedForceScheme&&) = delete;
    ScopedForceScheme() {
      const char* value = ::tinylamb::platform::GetEnv("TINYLAMB_FORCE_SCHEME");
      had_value = value != nullptr;
      if (had_value) {
        saved_value = value;
      }
      ::tinylamb::platform::SetEnv("TINYLAMB_FORCE_SCHEME", "HUFFDICT", 1);
    }
    ~ScopedForceScheme() {
      if (had_value) {
        ::tinylamb::platform::SetEnv("TINYLAMB_FORCE_SCHEME",
                                     saved_value.c_str(), 1);
      } else {
        ::tinylamb::platform::UnsetEnv("TINYLAMB_FORCE_SCHEME");
      }
    }
    bool had_value{};
    std::string saved_value;
  } force_scheme;
  const auto built =
      PaxChunk::BuildFromSortedRun(fuzz::MakeRun(rows, schema), schema);
  ASSERT_TRUE(built.HasValue());
  const PaxChunk& chunk = built.Value();
  ASSERT_FALSE(chunk.GetFooter().encodings.empty());
  ASSERT_EQ(chunk.GetFooter().encodings[0],
            static_cast<uint8_t>(Scheme::kHuffDict));

  // Control: the pristine wire image must validate, or the rejections below
  // would prove nothing about the tamper.
  ASSERT_EQ(PaxChunk::ValidateChunkBytes(chunk.Data()), Status::kSuccess);

  std::vector<char> bytes = chunk.Data();
  const PaxChunk::Footer& f = chunk.GetFooter();
  ASSERT_FALSE(f.column_offsets.empty());
  const size_t reg = f.column_offsets[0];
  ASSERT_LT(reg, bytes.size());
  // Region: [d u16][dict 8d][lens (d+1)/2][freq 2d][ncp u16]
  //         [ckpt 4ncp][stream_len u32][stream]
  const uint64_t d = ReadBE16(bytes.data() + reg);
  const size_t ncp_off = reg + 2 + (8 * d) + ((d + 1) / 2) + (2 * d);
  const uint64_t ncp = ReadBE16(bytes.data() + ncp_off);
  const size_t ckpt_off = ncp_off + 2;
  ASSERT_GE(ncp, 3U);
  const uint32_t ckpt1 = ReadBE32(bytes.data() + ckpt_off + 4);
  const uint32_t ckpt2 = ReadBE32(bytes.data() + ckpt_off + 8);
  ASSERT_GT(ckpt2, ckpt1 + 1U);  // +1 stays strictly monotone vs ckpt[2]

  for (const uint32_t tampered : {ckpt1 + 1U, ckpt2}) {
    SCOPED_TRACE(tampered);
    std::vector<char> bad = bytes;
    // Both values keep ckpt[0]==0, monotonicity and the < slen*8 bound --
    // every structural gate passes -- but neither is the bit position the
    // replay actually reaches after 64 symbols. Re-sign the CRCs so the
    // integrity gate is not what rejects the image.
    fuzz::StoreBE32(bad, ckpt_off + 4, tampered);
    fuzz::ResignChunkCrc(bad);
    EXPECT_EQ(PaxChunk::ValidateChunkBytes(bad), Status::kCorruption);
    EXPECT_FALSE(PaxChunk::Deserialize(bad).HasValue());
  }
}

// A footer declaring a VARCHAR column whose region uses an int64-only
// scheme is structural corruption: legitimate NULLs come from the null
// bitmap, so VarcharRegionAt's null return means its default arm fired.
// ReadRowInto must surface kCorruption instead of emitting a silent NULL.
TEST(PaxChunkCodecsTest, ReadRowIntoRejectsVarcharColumnWithIntScheme) {
  const Schema schema("t", {Column("v", ValueType::kVarChar)});
  auto chunk =
      AuditSingleColumnChunk(Scheme::kDeltaFor, 1, std::vector<char>{'x'}, 0);
  Row row;
  EXPECT_EQ(chunk.ReadRowInto(0, schema, &row), Status::kCorruption);
}

struct IntegerScanCodec {
  const char* name;
  EncodedCol (*encode)(const std::vector<int64_t>&);
};

template <auto Encode>
IntegerScanCodec ScanCodec(const char* name) {
  return {name, [](const std::vector<int64_t>& values) {
            return Encode(values, kNoEncodeBudget);
          }};
}

template <auto Encode>
IntegerScanCodec DictionaryScanCodec(const char* name) {
  return {name, [](const std::vector<int64_t>& values) {
            return Encode(values, kNoEncodeBudget, 0);
          }};
}

class PaxIntegerScanTest : public ::testing::TestWithParam<IntegerScanCodec> {
 protected:
  void SetUp() override {
    for (int64_t row = 0; row < 257; ++row) {
      values_.push_back(((std::min(row, int64_t{200}) / 9) * 3) +
                        (row >= 144 ? 1024 : 0));
    }
    auto encoded = GetParam().encode(values_);
    ASSERT_FALSE(encoded.buf.empty());
    PaxChunk::Footer footer;
    footer.row_group_count = 1;
    footer.column_count = 1;
    footer.key_column_type = static_cast<uint8_t>(ValueType::kInt64);
    footer.row_counts = {static_cast<uint16_t>(values_.size())};
    footer.column_offsets = {0};
    footer.encodings = {static_cast<uint8_t>(encoded.scheme)};
    footer.params = {encoded.param};
    encoded.buf.resize(encoded.buf.size() + 4);
    chunk_ = PaxChunk(std::move(encoded.buf), std::move(footer));
  }

  const Schema schema_{"encoded_scan", {Column("value", ValueType::kInt64)}};
  std::vector<int64_t> values_;
  PaxChunk chunk_;
};

TEST_P(PaxIntegerScanTest, CachedReadsAndSeeksMatchSourceRows) {
  constexpr int64_t kSeek = 22;
  constexpr int64_t kDuplicate = 24;
  constexpr int64_t kBeyondEnd = 2000;
  PaxChunk::VarcharGroupCache cache;
  std::vector<Row> decoded;
  size_t lower_bound = 0;
  size_t first_duplicate = 0;
  size_t unused = 0;

  for (size_t i = 0; i < values_.size(); ++i) {
    Row row;
    ASSERT_EQ(chunk_.ReadRowIntoCached(i, schema_, &cache, &row),
              Status::kSuccess)
        << i;
    decoded.push_back(std::move(row));
  }
  const auto seek = chunk_.LowerBoundIndex(kSeek, schema_, &lower_bound);
  const auto point = chunk_.PointLookup(kDuplicate, schema_, &first_duplicate);
  const auto beyond = chunk_.LowerBoundIndex(kBeyondEnd, schema_, &unused);

  for (size_t i = 0; i < values_.size(); ++i) {
    EXPECT_EQ(decoded[i], Row({Value(values_[i])})) << i;
  }
  ASSERT_EQ(seek, Status::kSuccess);
  EXPECT_EQ(lower_bound, 72U);
  ASSERT_EQ(point, Status::kSuccess);
  EXPECT_EQ(first_duplicate, 72U);
  EXPECT_EQ(beyond, Status::kNotExists);
}

TEST_P(PaxIntegerScanTest, RangeScansReturnCountAndSumForAllComparisons) {
  constexpr int64_t kPivot = 24;
  const std::array ops{ScanOp::kEq, ScanOp::kLe, ScanOp::kLt, ScanOp::kGe,
                       ScanOp::kGt};
  std::array<ScanResult, ops.size()> expected{};
  for (int64_t v : values_) {
    const std::array matches{v == kPivot, v <= kPivot,
                             v<kPivot, v >= kPivot, v> kPivot};
    for (size_t i = 0; i < matches.size(); ++i) {
      if (matches[i]) {
        ++expected[i].hit_count;
        expected[i].hit_sum += v;
      }
    }
  }

  std::vector<StatusOr<ScanResult>> scans;
  scans.reserve(ops.size());
  for (auto op : ops) {
    scans.push_back(
        VectorizedScanColumn(chunk_, 0, op, kPivot, false, 0, 1, &schema_));
  }

  for (size_t i = 0; i < scans.size(); ++i) {
    ASSERT_TRUE(scans[i].HasValue()) << scans[i].GetStatus();
    EXPECT_EQ(scans[i].Value().hit_count, expected[i].hit_count) << i;
    EXPECT_EQ(scans[i].Value().hit_sum, expected[i].hit_sum) << i;
  }
}

TEST_P(PaxIntegerScanTest, InListDeduplicatesLiteralsAndIgnoresMissingValues) {
  constexpr std::array<int64_t, 5> kLiterals{1078, 6, 6, 0, 1023};
  ScanResult expected;
  for (int64_t v : values_) {
    if (std::ranges::find(kLiterals, v) != kLiterals.end()) {
      ++expected.hit_count;
      expected.hit_sum += v;
    }
  }

  const auto result =
      VectorizedScanColumnInList(chunk_, 0, kLiterals, false, 0, &schema_);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  EXPECT_EQ(result.Value().hit_count, expected.hit_count);
  EXPECT_EQ(result.Value().hit_sum, expected.hit_sum);
}

TEST_P(PaxIntegerScanTest, ReductionsApplyRangeAndSignedCoefficients) {
  const std::vector<Predicate> range{{0, ScanOp::kGt, 21},
                                     {0, ScanOp::kLe, 39}};
  const AggPlan plan{.preds = range, .terms = {{3, {0}}, {-1, {0, 0}}}};
  AggResult expected;
  for (int64_t value : values_) {
    if (value > 21 && value <= 39) {
      ++expected.count;
      expected.sum += (3 * value) - (value * value);
    }
  }

  const auto product =
      PaxChunk::ScanAggregate(chunk_, plan, false, 0, 1, &schema_);
  const auto minimum = ReduceColumn(
      chunk_, {.op = AggOp::kMin, .col = 0, .coeff = 1, .preds = range}, false,
      0, 1, &schema_);
  const auto maximum = ReduceColumn(
      chunk_, {.op = AggOp::kMax, .col = 0, .coeff = 1, .preds = range}, false,
      0, 1, &schema_);
  const auto distinct = ReduceColumn(
      chunk_,
      {.op = AggOp::kApproxDistinct, .col = 0, .coeff = 1, .preds = range},
      false, 0, 1, &schema_);

  ASSERT_TRUE(product.HasValue()) << product.GetStatus();
  EXPECT_EQ(product.Value().sum, expected.sum);
  EXPECT_EQ(product.Value().count, expected.count);
  ASSERT_TRUE(minimum.valid);
  EXPECT_EQ(minimum.min_val, 24);
  ASSERT_TRUE(maximum.valid);
  EXPECT_EQ(maximum.max_val, 39);
  ASSERT_TRUE(distinct.valid);
  EXPECT_EQ(distinct.approx_distinct, 6U);
}

TEST_P(PaxIntegerScanTest, FilteredSumAndGroupSumPreserveRowMultiplicity) {
  const std::vector<Predicate> equality{{0, ScanOp::kEq, 24}};
  std::vector<GroupByEntry> expected;
  for (const int64_t value : values_) {
    if (expected.empty() || expected.back().key != value) {
      expected.push_back({value, 0, 0});
    }
    expected.back().sum += value;
    ++expected.back().count;
  }

  const auto fused = PaxChunk::ScanAggregate(
      chunk_, {.preds = equality, .terms = {{-2, {0}}}}, false, 0, 1, &schema_);
  const auto reduced = ReduceColumn(
      chunk_, {.op = AggOp::kSum, .col = 0, .coeff = -2, .preds = equality},
      false, 0, 1, &schema_);
  const auto grouped = GroupBySumColumn(chunk_, 0, 0, &schema_);

  ASSERT_TRUE(fused.HasValue()) << fused.GetStatus();
  EXPECT_EQ(fused.Value().count, 9U);
  EXPECT_EQ(fused.Value().sum, -432);
  ASSERT_TRUE(reduced.valid);
  EXPECT_EQ(reduced.count, 9U);
  EXPECT_EQ(reduced.sum, -432);
  ASSERT_TRUE(grouped.HasValue()) << grouped.GetStatus();
  ASSERT_EQ(grouped.Value().size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(grouped.Value()[i].key, expected[i].key) << i;
    EXPECT_EQ(grouped.Value()[i].count, expected[i].count) << i;
    EXPECT_EQ(grouped.Value()[i].sum, expected[i].sum) << i;
  }
}

INSTANTIATE_TEST_SUITE_P(
    Encodings, PaxIntegerScanTest,
    ::testing::Values(
        ScanCodec<EncRleI64>("Rle"), DictionaryScanCodec<EncRleBpI64>("RleBp"),
        ScanCodec<EncRleIdxI64>("RleIdx"),
        ScanCodec<EncStreamVByteI64>("StreamVByte"),
        ScanCodec<EncRle8I64>("Rle8"), ScanCodec<EncRleDeltaI64>("RleDelta"),
        ScanCodec<EncForBA>("ForBA"), DictionaryScanCodec<EncDictI64>("Dict"),
        DictionaryScanCodec<EncOpDictI64>("OpDict"),
        DictionaryScanCodec<EncHuffDictI64>("HuffDict"),
        DictionaryScanCodec<EncRleDictI64>("RleDict"),
        DictionaryScanCodec<EncOpRleI64>("OpRle"),
        ScanCodec<EncByteSliceI64>("ByteSlice"), ScanCodec<EncFreqI64>("Freq"),
        ScanCodec<EncTopKI64>("TopK"), ScanCodec<EncTileDictI64>("TileDict"),
        DictionaryScanCodec<EncPostingsI64>("Postings"),
        ScanCodec<EncBitWeaveI64>("BitWeave"),
        ScanCodec<EncSimple8bI64>("Simple8b"), ScanCodec<EncBp128I64>("Bp128"),
        ScanCodec<EncFastPforI64>("FastPfor"),
        ScanCodec<EncDeltaPForI64>("DeltaPFor"),
        ScanCodec<EncEliasFanoI64>("EliasFano"),
        ScanCodec<EncSimdForI64>("SimdFor"), ScanCodec<EncD2PforI64>("D2Pfor"),
        ScanCodec<EncInterpI64>("Interp"),
        ScanCodec<EncDeltaVarintI64>("DeltaVarint"),
        IntegerScanCodec{"WaveletR", EncWaveletRI64},
        IntegerScanCodec{"PBitS",
                         [](const std::vector<int64_t>& values) {
                           return EncPBitSI64(values, kNoEncodeBudget, true);
                         }}),
    [](const ::testing::TestParamInfo<IntegerScanCodec>& info) {
      return info.param.name;
    });

struct DoubleScanCodec {
  const char* name;
  EncodedCol (*encode)(const std::vector<uint64_t>&);
  bool (*scan)(const PaxChunk&, slot_t, PaxChunk::CompareOp, double, uint64_t*,
               double*, const Schema*);
};

class PaxDoubleScanTest : public ::testing::TestWithParam<DoubleScanCodec> {};

TEST_P(PaxDoubleScanTest, ScansKeepSignedValuesAndCanonicalNanOrder) {
  constexpr auto kNan = std::numeric_limits<double>::quiet_NaN();
  const std::array values{-3.0, 0.0, 1.25, 1.25, 5.0, kNan};
  std::vector<uint64_t> bits;
  bits.reserve(257);
  for (size_t i = 0; i < 257; ++i) {
    bits.push_back(std::bit_cast<uint64_t>(values[i % values.size()]));
  }
  auto encoded = GetParam().encode(bits);
  ASSERT_FALSE(encoded.buf.empty());
  const PaxChunk chunk =
      AuditSingleColumnChunk(encoded.scheme, static_cast<uint16_t>(bits.size()),
                             std::move(encoded.buf), encoded.param);
  const Schema schema("encoded_float", {Column("d", ValueType::kDouble)});
  uint64_t nan_count = 0;
  uint64_t finite_count = 0;
  double nan_sum = 0.0;
  double finite_sum = 0.0;

  const bool equality = GetParam().scan(chunk, 0, PaxChunk::CompareOp::kEq,
                                        kNan, &nan_count, &nan_sum, &schema);
  const bool greater = GetParam().scan(chunk, 0, PaxChunk::CompareOp::kGt, kNan,
                                       &finite_count, &finite_sum, &schema);

  ASSERT_TRUE(equality);
  EXPECT_EQ(nan_count, 42U);
  EXPECT_TRUE(std::isnan(nan_sum));
  ASSERT_TRUE(greater);
  EXPECT_EQ(finite_count, 215U);
  EXPECT_DOUBLE_EQ(finite_sum, 193.5);
}

TEST_P(PaxDoubleScanTest, FiniteComparisonsMixFullSkippedAndPartialBlocks) {
  using Compare = PaxChunk::CompareOp;
  const std::array ops{Compare::kEq, Compare::kLt, Compare::kLe, Compare::kGt,
                       Compare::kGe};
  std::vector<uint64_t> bits;
  const auto append = [&](double value, size_t count) {
    bits.insert(bits.end(), count, std::bit_cast<uint64_t>(value));
  };
  append(-2.5, 128);
  for (int i = 0; i < 64; ++i) {
    append(-1.5, 1);
    append(1.5, 1);
  }
  append(2.5, 128);
  append(0.0, 3);
  auto encoded = GetParam().encode(bits);
  ASSERT_FALSE(encoded.buf.empty());
  const auto chunk =
      AuditSingleColumnChunk(encoded.scheme, static_cast<uint16_t>(bits.size()),
                             std::move(encoded.buf), encoded.param);
  const Schema schema("finite_blocks", {Column("d", ValueType::kDouble)});
  const std::array<uint64_t, ops.size()> expected_counts{3, 192, 195, 192, 195};
  const std::array<double, ops.size()> expected_sums{0, -416, -416, 416, 416};

  std::array<bool, ops.size()> scanned{};
  std::array<uint64_t, ops.size()> counts{};
  std::array<double, ops.size()> sums{};
  for (size_t i = 0; i < ops.size(); ++i) {
    scanned[i] =
        GetParam().scan(chunk, 0, ops[i], 0.0, &counts[i], &sums[i], &schema);
  }

  for (size_t i = 0; i < ops.size(); ++i) {
    ASSERT_TRUE(scanned[i]) << i;
    EXPECT_EQ(counts[i], expected_counts[i]) << i;
    EXPECT_DOUBLE_EQ(sums[i], expected_sums[i]) << i;
  }
}

INSTANTIATE_TEST_SUITE_P(
    Encodings, PaxDoubleScanTest,
    ::testing::Values(
        DoubleScanCodec{"Chimp128", EncChimp128F64, Chimp128ColumnCountSum},
        DoubleScanCodec{"AlpRdTans", EncAlpRdTansF64, AlpRdTansColumnCountSum},
        DoubleScanCodec{"Patas", EncPatasF64, PatasColumnCountSum}),
    [](const ::testing::TestParamInfo<DoubleScanCodec>& info) {
      return info.param.name;
    });

struct GeneratedScanCodec {
  IntegerScanCodec codec;
  int64_t (*value_at)(int64_t);
  int64_t boundary;
};

class PaxGeneratedScanTest
    : public ::testing::TestWithParam<GeneratedScanCodec> {
 protected:
  void SetUp() override {
    const auto& spec = GetParam();
    for (int64_t i = 0; i < 259; ++i) {
      values_.push_back(spec.value_at(i));
    }
    auto encoded = spec.codec.encode(values_);
    ASSERT_FALSE(encoded.buf.empty()) << spec.codec.name;
    chunk_ = AuditSingleColumnChunk(encoded.scheme,
                                    static_cast<uint16_t>(values_.size()),
                                    std::move(encoded.buf), encoded.param);
  }

  const Schema schema_{"generated_scan", {Column("v", ValueType::kInt64)}};
  std::vector<int64_t> values_;
  PaxChunk chunk_;
};

TEST_P(PaxGeneratedScanTest, FullReductionPreservesExceptionsAndTail) {
  AggResult expected;
  for (int64_t value : values_) {
    expected.sum += static_cast<__int128>(-3) * value;
    ++expected.count;
  }

  const auto reduced = ReduceColumn(
      chunk_, {.op = AggOp::kSum, .col = 0, .coeff = -3, .preds = {}}, false, 0,
      1, &schema_);

  ASSERT_TRUE(reduced.valid);
  EXPECT_EQ(reduced.sum, expected.sum);
  EXPECT_EQ(reduced.count, expected.count);
}

TEST_P(PaxGeneratedScanTest, ComparisonScansMatchTheGeneratedValues) {
  const int64_t pivot = GetParam().boundary;
  const std::array ops{ScanOp::kEq, ScanOp::kLt, ScanOp::kLe, ScanOp::kGt,
                       ScanOp::kGe};
  std::array<ScanResult, ops.size()> expected{};
  for (int64_t v : values_) {
    const std::array<bool, ops.size()> matches{
        v == pivot, (v < pivot), v <= pivot, (v > pivot), v >= pivot};
    for (size_t i = 0; i < ops.size(); ++i) {
      if (matches[i]) {
        ++expected[i].hit_count;
        expected[i].hit_sum += v;
      }
    }
  }

  std::vector<StatusOr<ScanResult>> scans;
  std::vector<ReduceResult> reductions;
  for (auto op : ops) {
    scans.push_back(
        VectorizedScanColumn(chunk_, 0, op, pivot, false, 0, 1, &schema_));
    reductions.push_back(ReduceColumn(
        chunk_,
        {.op = AggOp::kSum, .col = 0, .coeff = 1, .preds = {{0, op, pivot}}},
        false, 0, 1, &schema_));
  }

  for (size_t i = 0; i < ops.size(); ++i) {
    ASSERT_TRUE(scans[i].HasValue()) << scans[i].GetStatus();
    EXPECT_EQ(scans[i].Value().hit_sum, expected[i].hit_sum) << i;
    EXPECT_EQ(scans[i].Value().hit_count, expected[i].hit_count) << i;
    EXPECT_EQ(reductions[i].sum, expected[i].hit_sum) << i;
    EXPECT_EQ(reductions[i].count, expected[i].hit_count) << i;
  }
}

TEST_P(PaxGeneratedScanTest, FilteredProductsMatchTheGeneratedValues) {
  const int64_t pivot = GetParam().boundary;
  const AggPlan plan{.preds = {{0, ScanOp::kGe, pivot}},
                     .terms = {{-2, {0, 0}}}};
  AggResult expected;
  for (int64_t value : values_) {
    if (value >= pivot) {
      expected.sum += static_cast<__int128>(-2) * value * value;
      ++expected.count;
    }
  }

  const auto result =
      PaxChunk::ScanAggregate(chunk_, plan, false, 0, 1, &schema_);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  EXPECT_EQ(result.Value().sum, expected.sum);
  EXPECT_EQ(result.Value().count, expected.count);
}

INSTANTIATE_TEST_SUITE_P(
    Encodings, PaxGeneratedScanTest,
    ::testing::Values(
        GeneratedScanCodec{
            ScanCodec<EncArithI64>("Arith"),
            [](int64_t i) { return i == 17 ? int64_t{-35} : (5 * i) - 700; },
            -35},
        GeneratedScanCodec{ScanCodec<EncPlaI64>("Pla"),
                           [](int64_t i) {
                             return i == 199  ? int64_t{-7}
                                    : i < 120 ? (4 * i) - 600
                                              : (5 * i) - 700;
                           },
                           -7},
        GeneratedScanCodec{
            ScanCodec<EncModI64>("Mod"),
            [](int64_t i) { return i == 129 ? 75 : (3 + 5 * i) % 23; }, 8},
        GeneratedScanCodec{ScanCodec<EncLaneI64>("Lane"),
                           [](int64_t i) {
                             return i == 135     ? int64_t{-4}
                                    : i % 2 == 0 ? ((i / 2) * 3) - 120
                                                 : 240 - ((i / 2) * 4);
                           },
                           -4},
        GeneratedScanCodec{ScanCodec<EncQppI64>("Qpp"),
                           [](int64_t i) {
                             return i == 117 ? int64_t{50}
                                             : ((i - 120) * (i - 120)) - 900;
                           },
                           0},
        GeneratedScanCodec{ScanCodec<EncBitmap>("Bitmap"),
                           [](int64_t i) {
                             return i < 137 || i % 3 == 0 ? int64_t{-4}
                                                          : int64_t{9};
                           },
                           -4},
        GeneratedScanCodec{ScanCodec<EncWahI64>("Wah"),
                           [](int64_t i) {
                             return i < 137 || i % 3 == 0 ? int64_t{-4}
                                                          : int64_t{9};
                           },
                           -4},
        GeneratedScanCodec{ScanCodec<EncS4I64>("S4"),
                           [](int64_t i) { return (3 * i) + (i % 4) - 400; },
                           -13},
        GeneratedScanCodec{ScanCodec<EncDeltaFastPforI64>("DeltaFastPfor"),
                           [](int64_t i) { return (4 * i) + (i / 5) - 450; },
                           -30}),
    [](const ::testing::TestParamInfo<GeneratedScanCodec>& info) {
      return info.param.codec.name;
    });

TEST(PaxChunkCodecsTest, NullablePostingsAndByteSlicesKeepRealZeros) {
  using Compare = PaxChunk::CompareOp;
  const std::array comparisons{Compare::kEq, Compare::kLe, Compare::kLt,
                               Compare::kGe, Compare::kGt};
  std::vector<int64_t> raw;
  constexpr uint32_t kRows = 259;
  std::array<uint8_t, (kRows + 7) / 8> nulls{};
  std::array<uint32_t, comparisons.size()> expected{};
  for (uint32_t i = 0; i < kRows; ++i) {
    if (i % 7 == 0) {
      raw.push_back(0);
      nulls[i >> 3] |= static_cast<uint8_t>(0x80U >> (i & 7U));
      continue;
    }
    const int64_t value = static_cast<int64_t>(i % 5) - 2;
    raw.push_back(value);
    expected[0] += static_cast<uint32_t>(value == 0);
    expected[1] += static_cast<uint32_t>(value <= 0);
    expected[2] += static_cast<uint32_t>(value < 0);
    expected[3] += static_cast<uint32_t>(value >= 0);
    expected[4] += static_cast<uint32_t>(value > 0);
  }
  const std::array encodings{EncPostingsI64(raw), EncByteSliceI64(raw),
                             EncForBA(raw)};

  std::vector<std::vector<StatusOr<uint32_t>>> counts;
  for (const auto& encoded : encodings) {
    ASSERT_FALSE(encoded.buf.empty());
    auto& results = counts.emplace_back();
    for (auto op : comparisons) {
      results.push_back(PaxChunk::ByteSliceNullAwareCount(
          encoded.buf.data(), encoded.scheme, encoded.param, kRows,
          nulls.data(), op, 0));
    }
  }

  for (size_t e = 0; e < encodings.size(); ++e) {
    for (size_t p = 0; p < comparisons.size(); ++p) {
      ASSERT_TRUE(counts[e][p].HasValue()) << counts[e][p].GetStatus();
      EXPECT_EQ(counts[e][p].Value(), expected[p]) << e << ", " << p;
    }
  }
}

TEST(PaxChunkCodecsTest, ModularReductionKeepsTheLargestSupportedModulus) {
  constexpr uint64_t kModulus = UINT64_C(1) << 63;
  constexpr uint64_t kStep = (kModulus / 2) + 1;
  constexpr uint16_t kRows = 259;
  uint64_t phase = 3;
  std::vector<int64_t> values;
  platform::Int128 expected = 0;
  for (uint16_t i = 0; i < kRows; ++i) {
    values.push_back(static_cast<int64_t>(phase));
    expected += values.back();
    phase = (phase + kStep) % kModulus;
  }
  auto encoded = EncModI64(values);
  ASSERT_GE(encoded.buf.size(), 24U);
  ASSERT_EQ(ReadBE64(encoded.buf.data() + 16), kModulus);
  const auto chunk = AuditSingleColumnChunk(
      encoded.scheme, kRows, std::move(encoded.buf), encoded.param);
  const Schema schema("mod", {Column("v", ValueType::kInt64)});

  const auto result = ReduceColumn(
      chunk, {.op = AggOp::kSum, .col = 0, .coeff = 1, .preds = {}}, false, 0,
      1, &schema);

  ASSERT_TRUE(result.valid);
  EXPECT_EQ(result.count, kRows);
  EXPECT_EQ(result.sum, expected);
}

TEST(PaxChunkCodecsTest, PostingsSelectionKeepsSingleOccurrence) {
  std::vector<int64_t> values;
  constexpr uint16_t kRows = 257;
  values.reserve(kRows);
  for (uint16_t i = 0; i < kRows - 1; ++i) {
    values.push_back(i % 4);
  }
  values.push_back(9);
  auto encoded = EncPostingsI64(values);
  ASSERT_FALSE(encoded.buf.empty());
  const auto chunk = AuditSingleColumnChunk(
      encoded.scheme, kRows, std::move(encoded.buf), encoded.param);
  const Schema schema("postings", {Column("v", ValueType::kInt64)});
  const AggPlan plan{.preds = {{0, ScanOp::kEq, 9}}, .terms = {{1, {0, 0}}}};

  const auto result =
      PaxChunk::ScanAggregate(chunk, plan, false, 0, 1, &schema);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  EXPECT_EQ(result.Value().count, 1U);
  EXPECT_EQ(result.Value().sum, 81);
}

TEST(PaxChunkCodecsTest, ParallelScanMergesFullSkippedAndPartialGroups) {
  const Schema schema("parallel_scan", {Column("id", ValueType::kInt64),
                                        Column("amount", ValueType::kInt64)});
  constexpr auto kGroupRows = static_cast<int64_t>(PaxChunk::kRowGroupSize);
  constexpr std::array<int64_t, 4> kMembers{31, kGroupRows, kGroupRows,
                                            2 * kGroupRows};
  std::vector<Row> rows;
  int64_t expected_keys = 0;
  int64_t expected_signed = 0;
  for (int64_t id = 0; id < (2 * kGroupRows) + 7; ++id) {
    const int64_t amount = (id % 13) - 6;
    rows.emplace_back(std::vector<Value>{Value(id), Value(amount)});
    if (id >= kGroupRows) {
      expected_keys += id;
      expected_signed += id * amount;
    }
  }
  const auto built =
      PaxChunk::BuildFromSortedRun(fuzz::MakeRun(rows, schema), schema, true);
  ASSERT_TRUE(built.HasValue()) << built.GetStatus();
  const auto& chunk = built.Value();
  const AggPlan plan{.preds = {{0, ScanOp::kGe, kGroupRows}},
                     .terms = {{1, {0, 1}}}};

  const auto range = VectorizedScanColumn(chunk, 0, ScanOp::kGe, kGroupRows,
                                          true, 2, 1, &schema);
  const auto membership =
      VectorizedScanColumnInList(chunk, 0, kMembers, true, 2, &schema);
  const auto product =
      PaxChunk::ScanAggregate(chunk, plan, true, 2, 1, &schema);

  ASSERT_TRUE(range.HasValue()) << range.GetStatus();
  EXPECT_EQ(range.Value().hit_count, kGroupRows + 7);
  EXPECT_EQ(range.Value().hit_sum, expected_keys);
  ASSERT_TRUE(membership.HasValue()) << membership.GetStatus();
  EXPECT_EQ(membership.Value().hit_count, 3U);
  EXPECT_EQ(membership.Value().hit_sum, (3 * kGroupRows) + 31);
  ASSERT_TRUE(product.HasValue()) << product.GetStatus();
  EXPECT_EQ(product.Value().count, kGroupRows + 7);
  EXPECT_EQ(product.Value().sum, expected_signed);
}

TEST(PaxChunkCodecsTest, CountNonNullRequiresExtendedStatistics) {
  const Schema schema("stats", {Column("id", ValueType::kInt64)});
  std::vector<char> bytes;
  AppendBE64(bytes, 42);
  auto chunk = AuditSingleColumnChunk(Scheme::kConst, 2, std::move(bytes));
  auto footer = chunk.GetFooter();
  footer.col_stats_present = true;
  footer.col_counts = {2};
  footer.ext_stats_present = false;
  footer.col_nulls.clear();
  uint64_t count = 42;

  const PaxChunk legacy(chunk.Data(), footer);
  footer.ext_stats_present = true;
  const PaxChunk truncated(chunk.Data(), std::move(footer));

  EXPECT_EQ(legacy.CountNonNull(0, schema, &count), Status::kNotImplemented);
  EXPECT_EQ(truncated.CountNonNull(0, schema, &count), Status::kNotImplemented);
  EXPECT_EQ(count, 42U);
}

TEST(PaxChunkCodecsTest, FooterCountsHandleNullsAndHistogramBounds) {
  const Schema schema("stats", {Column("id", ValueType::kInt64),
                                Column("v", ValueType::kInt64)});
  const auto run =
      fuzz::MakeRun({Row({Value(0), Value(-3)}), Row({Value(1), Value(4)}),
                     Row({Value(2), Value()}), Row({Value(3), Value(4)}),
                     Row({Value(4), Value(10)}), Row({Value(5), Value()})},
                    schema);
  const auto built = PaxChunk::BuildFromSortedRun(run, schema, true);
  ASSERT_TRUE(built.HasValue()) << built.GetStatus();
  const auto& chunk = built.Value();
  PaxChunk::Footer::ColumnStats stats{};
  uint64_t nonnull = 0, mode = 0, below = 1, range = 0, outside = 1;
  bool mode_exact = false, below_exact = true;

  const auto got_stats = chunk.ColumnStats(1, schema, &stats);
  const auto got_nonnull = chunk.CountNonNull(1, schema, &nonnull);
  const auto got_mode =
      chunk.CountEqualFromStats(1, schema, 4, &mode, &mode_exact);
  const auto got_below =
      chunk.CountEqualFromStats(1, schema, -4, &below, &below_exact);
  const auto got_range =
      chunk.CountRangeFromStats(1, schema, -100, 100, &range);
  const auto got_outside =
      chunk.CountRangeFromStats(1, schema, 11, 100, &outside);

  EXPECT_EQ(got_stats, Status::kSuccess);
  EXPECT_EQ(got_nonnull, Status::kSuccess);
  EXPECT_EQ(got_mode, Status::kSuccess);
  EXPECT_EQ(got_below, Status::kSuccess);
  EXPECT_EQ(got_range, Status::kSuccess);
  EXPECT_EQ(got_outside, Status::kSuccess);
  EXPECT_EQ(stats.sum, 15);
  EXPECT_EQ(stats.min, -3);
  EXPECT_EQ(stats.max, 10);
  EXPECT_EQ(stats.null_count, 2U);
  EXPECT_EQ(nonnull, 4U);
  EXPECT_EQ(mode, 2U);
  EXPECT_TRUE(mode_exact);
  EXPECT_EQ(below, 0U);
  EXPECT_FALSE(below_exact);
  EXPECT_EQ(range, 4U);
  EXPECT_EQ(outside, 0U);
}

TEST(PaxChunkCodecsTest, RangeMetadataRequiresWholeDisjointVisibleChunks) {
  const Schema schema("ranges", {Column("k", ValueType::kInt64),
                                 Column("v", ValueType::kInt64)});
  const auto make_chunk = [&](int64_t key, int64_t value, uint64_t generation) {
    const auto run = fuzz::MakeRun(
        {Row({Value(key), Value(value)}), Row({Value(key + 1), Value(2)})},
        schema, generation);
    return PaxChunk::BuildFromSortedRun(run, schema, true);
  };
  const auto first = make_chunk(1, 30, 1);
  const auto second = make_chunk(3, -10, 1);
  const auto later = make_chunk(2, 400, 2);
  ASSERT_TRUE(first.HasValue()) << first.GetStatus();
  ASSERT_TRUE(second.HasValue()) << second.GetStatus();
  ASSERT_TRUE(later.HasValue()) << later.GetStatus();
  const std::vector<const PaxChunk*> chunks{&second.Value(), &later.Value(),
                                            nullptr, &first.Value()};
  int64_t sum = 0;
  uint64_t rows = 0;
  int64_t empty_sum = -1;
  uint64_t empty_rows = 10;

  const bool visible =
      MetadataRangeAggregate(chunks, schema, 1, 4, 1, &sum, &rows, 1);
  const bool overlap =
      MetadataRangeAggregate(chunks, schema, 1, 4, 1, &sum, &rows, 2);
  const bool partial =
      MetadataRangeAggregate(chunks, schema, 2, 4, 1, &sum, &rows, 1);
  const bool empty = MetadataRangeAggregate(chunks, schema, 5, 9, 1, &empty_sum,
                                            &empty_rows, 2);

  ASSERT_TRUE(visible);
  EXPECT_EQ(sum, 24);
  EXPECT_EQ(rows, 4U);
  EXPECT_FALSE(overlap);
  EXPECT_FALSE(partial);
  ASSERT_TRUE(empty);
  EXPECT_EQ(empty_sum, 0);
  EXPECT_EQ(empty_rows, 0U);
}

TEST(PaxChunkCodecsTest,
     TemplateAndDStreamNeCountMatchesSelectionWithExceptions) {
  std::vector<std::string> tpl_owned;
  tpl_owned.reserve(113);
  for (int i = 0; i < 110; ++i) {
    tpl_owned.push_back("ORD-" + std::to_string(1000 + i));
  }
  tpl_owned.emplace_back("EXC-ALPHA");
  tpl_owned.emplace_back("EXC-BETA");
  tpl_owned.emplace_back("EXC-ALPHA");
  std::vector<std::string_view> tpl_views(tpl_owned.begin(), tpl_owned.end());
  const EncodedCol tpl_enc = EncTemplateStr(tpl_views);
  ASSERT_FALSE(tpl_enc.buf.empty());
  ASSERT_EQ(tpl_enc.param, 3U);
  const PaxChunk tpl_chunk = AuditSingleColumnChunk(
      Scheme::kTemplate, static_cast<uint16_t>(tpl_views.size()), tpl_enc.buf,
      tpl_enc.param);

  for (const StrScanOp op : {StrScanOp::kEq, StrScanOp::kNe}) {
    for (const std::string_view needle :
         {"ORD-1005", "EXC-ALPHA", "EXC-BETA", "MISSING"}) {
      EXPECT_EQ(VarcharFilterCount(tpl_chunk, 0, op, needle),
                VarcharFilterSelection(tpl_chunk, 0, op, needle).count);
    }
  }

  std::vector<std::string> ds_owned;
  ds_owned.reserve(102);
  for (int i = 0; i < 100; ++i) {
    ds_owned.push_back("item-" + std::to_string(100 + i));
  }
  const std::string exc_a(2600, 'A');
  const std::string exc_b(2600, 'B');
  ds_owned.push_back(exc_a);
  ds_owned.push_back(exc_b);
  std::vector<std::string_view> ds_views(ds_owned.begin(), ds_owned.end());
  const EncodedCol ds_enc = EncDStreamStr(ds_views);
  ASSERT_FALSE(ds_enc.buf.empty());
  ASSERT_EQ(ds_enc.param, 2U);
  const PaxChunk ds_chunk = AuditSingleColumnChunk(
      Scheme::kDStream, static_cast<uint16_t>(ds_views.size()), ds_enc.buf,
      ds_enc.param);

  for (const StrScanOp op :
       {StrScanOp::kEq, StrScanOp::kNe, StrScanOp::kPrefix}) {
    for (const std::string_view needle :
         {std::string_view("item-142"), std::string_view("item-"),
          std::string_view(exc_a), std::string_view("AAA"),
          std::string_view("MISSING")}) {
      EXPECT_EQ(VarcharFilterCount(ds_chunk, 0, op, needle),
                VarcharFilterSelection(ds_chunk, 0, op, needle).count);
    }
  }
}

TEST(PaxChunkCodecsTest,
     MetadataRangeAggregateIgnoresTrailingRowCountsEntries) {
  const Schema schema("ranges", {Column("k", ValueType::kInt64),
                                 Column("v", ValueType::kInt64)});
  const auto run = fuzz::MakeRun(
      {Row({Value(1), Value(10)}), Row({Value(2), Value(20)})}, schema, 1);
  const auto built = PaxChunk::BuildFromSortedRun(run, schema, true);
  ASSERT_TRUE(built.HasValue()) << built.GetStatus();
  PaxChunk::Footer footer = built.Value().GetFooter();
  ASSERT_EQ(footer.row_group_count, 1U);
  footer.row_counts.push_back(99);
  const PaxChunk extra_rc(built.Value().Data(), std::move(footer));
  const std::vector<const PaxChunk*> chunks{&extra_rc};
  int64_t sum = 0;
  uint64_t rows = 0;

  const bool ok =
      MetadataRangeAggregate(chunks, schema, 1, 2, 1, &sum, &rows, 1);

  ASSERT_TRUE(ok);
  EXPECT_EQ(sum, 30);
  EXPECT_EQ(rows, 2U);
}

TEST(PaxChunkCodecsTest, OpDictValidatesVarcharDictTilingInt64Width) {
  const Schema schema("opdict_str", {Column("s", ValueType::kVarChar)});
  std::vector<Row> rows;
  rows.reserve(160);
  for (const char* text : {"aa", "abbbbb", "accc", "acdd"}) {
    for (int i = 0; i < 40; ++i) {
      rows.emplace_back(std::vector<Value>{Value(std::string(text))});
    }
  }
  const auto run = fuzz::MakeRun(rows, schema, 1);

  const auto built = PaxChunk::BuildFromSortedRun(run, schema, true);
  ASSERT_TRUE(built.HasValue()) << built.GetStatus();
  const auto roundtrip = PaxChunk::Deserialize(built.Value().Data());

  ASSERT_TRUE(roundtrip.HasValue()) << roundtrip.GetStatus();
  EXPECT_EQ(roundtrip.Value().TotalRowCount(), 160U);
}

TEST(PaxChunkCodecsTest, SelPopcountRangeAndExpForNegInfAndByteSliceBounds) {
  PaxSelectionVector sel;
  sel.bits.assign(4, 0ULL);
  for (uint32_t i = 1; i < 128; ++i) {
    sel.bits[i >> 6] |= UINT64_C(1) << (i & 63U);
  }
  EXPECT_EQ(pax_detail::SelPopcountRange(sel, 1, 128), 127U);
  EXPECT_EQ(pax_detail::SelPopcountRange(sel, 5, 70), 65U);

  std::vector<char> expfor_buf(17, 0);
  expfor_buf[1] = 1;
  expfor_buf[12] = 0;
  expfor_buf[13] = 2;
  pax_detail::ExpForRegion parsed{};
  EXPECT_FALSE(pax_detail::ParseExpForRegion(
      expfor_buf.data(), 2, 0, expfor_buf.data() + expfor_buf.size(), &parsed));

  const StatusOr<uint32_t> empty_err = PaxChunk::ByteSliceNullAwareCount(
      expfor_buf.data(), Scheme::kByteSlice, 1, 4, nullptr,
      PaxChunk::CompareOp::kEq, 0, expfor_buf.data());
  EXPECT_FALSE(empty_err.HasValue());
  EXPECT_EQ(empty_err.GetStatus().GetCode(), StatusCode::kCorrupt);

  const Schema one_char_schema("ch", {Column("s", ValueType::kVarChar)});
  std::vector<Row> one_char_rows;
  one_char_rows.reserve(32);
  for (int i = 0; i < 32; ++i) {
    one_char_rows.emplace_back(std::vector<Value>{Value(i < 16 ? "A" : "B")});
  }
  const auto run = fuzz::MakeRun(one_char_rows, one_char_schema, 1);
  ScopedEnvVar force_fsst("TINYLAMB_FORCE_SCHEME", "FSST");
  const auto chunk = PaxChunk::BuildFromSortedRun(run, one_char_schema, true);
  ASSERT_TRUE(chunk.HasValue()) << chunk.GetStatus();
  EXPECT_TRUE(PaxChunk::Deserialize(chunk.Value().Data()).HasValue());
}

TEST(PaxChunkCodecsTest, DecodeInt64AllRejectsRleUint32WrapAndTruncatedXor) {
  codec_benchmark::EncodedBlock rle_bad;
  rle_bad.scheme = Scheme::kRle;
  rle_bad.kind = codec_benchmark::ValueKind::kInt64;
  rle_bad.row_count = 8;
  rle_bad.param = 1;
  rle_bad.bytes.assign(16, 0);
  rle_bad.bytes[12] = '\xFF';
  rle_bad.bytes[13] = '\xFF';
  rle_bad.bytes[14] = '\xFF';
  rle_bad.bytes[15] = '\xFE';
  std::vector<int64_t> out(8, -1);
  codec_benchmark::DecodeInt64All(rle_bad, out);
  for (int64_t v : out) {
    EXPECT_EQ(v, 0);
  }

  codec_benchmark::EncodedBlock xor_trunc;
  xor_trunc.scheme = Scheme::kXorFor;
  xor_trunc.kind = codec_benchmark::ValueKind::kInt64;
  xor_trunc.row_count = 8;
  xor_trunc.param = 64;
  xor_trunc.bytes.assign(4, 1);
  codec_benchmark::DecodeInt64All(xor_trunc, out);
  for (int64_t v : out) {
    EXPECT_EQ(v, 0);
  }
}

TEST(PaxChunkCodecsTest, GatherPaxSubRegionNumericRejectsMalformedRegions) {
  std::array<uint32_t, 2> rows{0, 1};
  std::array<int64_t, 2> out{0, 0};
  const std::array<char, 4> short_buf{};

  EXPECT_FALSE(GatherPaxSubRegionNumeric(short_buf.data(), short_buf.size(),
                                         Scheme::kForBp, 9, 4, rows,
                                         out.data()));
  EXPECT_FALSE(GatherPaxSubRegionNumeric(short_buf.data(), short_buf.size(),
                                         Scheme::kDict, 4, 4, rows,
                                         out.data()));
  EXPECT_FALSE(GatherPaxSubRegionNumeric(short_buf.data(), short_buf.size(),
                                         Scheme::kBitWeave, 8, 4, rows,
                                         out.data()));
  EXPECT_FALSE(GatherPaxSubRegionNumeric(short_buf.data(), short_buf.size(),
                                         Scheme::kPfor, 8, 4, rows,
                                         out.data()));
}

TEST(PaxChunkCodecsTest, ForcePlainZeroIsPresenceConsistentAcrossEncode) {
  ScopedEnvVar force_plain("TINYLAMB_FORCE_PLAIN", "0");
  std::vector<int64_t> vals(64, 42);

  const PaxNativeBlock blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, {});

  ASSERT_EQ(blk.subs.size(), 1U);
  EXPECT_EQ(blk.subs[0].scheme, Scheme::kPlain);
}

TEST(PaxChunkCodecsTest, EncodeBlockCoversVarcharDictConstAndDoubleIntSchemes) {
  const std::vector<std::string> same(8, "hello");
  const std::vector<std::string> low_card{"a", "b", "a", "b",
                                          "a", "b", "a", "b"};
  const std::vector<uint64_t> const_bits(8, 0x3FF0000000000000ULL);

  const auto vc = codec_benchmark::EncodeVarcharBlock(Scheme::kConst, same);
  const auto vd = codec_benchmark::EncodeVarcharBlock(Scheme::kDict, low_card);
  const auto vo =
      codec_benchmark::EncodeVarcharBlock(Scheme::kOpDict, low_card);
  const auto dc =
      codec_benchmark::EncodeDoubleBitsBlock(Scheme::kConst, const_bits);

  if (!vc.has_value() || !vd.has_value() || !vo.has_value() ||
      !dc.has_value()) {
    FAIL() << "Encode*Block returned nullopt";
    return;
  }
  EXPECT_EQ(vc->scheme, Scheme::kConst);
  EXPECT_EQ(vd->scheme, Scheme::kDict);
  EXPECT_EQ(vo->scheme, Scheme::kOpDict);
  EXPECT_EQ(dc->scheme, Scheme::kConst);
  EXPECT_EQ(dc->kind, codec_benchmark::ValueKind::kDoubleBits);
}

TEST(PaxChunkCodecsTest, PaxNativeDecodeRejectsNumericVarcharTypeConfusion) {
  const std::vector<int64_t> nums{10, 20, 10, 20};
  const PaxNativeBlock num_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, nums, {});
  std::vector<uint8_t> num_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(num_blk, &num_raw));

  const std::vector<uint8_t> vbytes{'a', 'b', 'a', 'b'};
  const std::vector<uint32_t> vends{1, 2, 3, 4};
  const PaxNativeBlock str_blk =
      EncodePaxNativeVarcharBlock(vbytes, vends, {}, 4);
  std::vector<uint8_t> str_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(str_blk, &str_raw));

  std::vector<uint8_t> out_bytes;
  std::vector<uint32_t> out_ends;
  std::array<int64_t, 4> out_nums{};

  EXPECT_FALSE(
      DecodePaxNativeVarcharBlock(num_blk, nullptr, 4, &out_bytes, &out_ends));
  EXPECT_FALSE(
      DecodePaxNativeVarcharBytes(num_raw, nullptr, 4, &out_bytes, &out_ends));
  EXPECT_FALSE(DecodePaxNativeNumericBlock(str_blk, 4, out_nums.data()));
  EXPECT_FALSE(DecodePaxNativeNumericBytes(str_raw, 4, out_nums.data()));
}

TEST(PaxChunkCodecsTest, PaxNativeNumericRejectsTruncatedRleDeltaSubRegion) {
  // Craft a PaxNativeNumeric payload with 1 sub-region of scheme kRleDelta
  // (row_count=4) whose body is truncated to 2 bytes.
  std::vector<uint8_t> raw;
  raw.push_back(1U);                                       // version
  raw.push_back(static_cast<uint8_t>(ValueType::kInt64));  // value_type
  raw.push_back(1U);
  raw.push_back(0U);  // sub_count = 1
  raw.push_back(4U);
  raw.push_back(0U);
  raw.push_back(0U);
  raw.push_back(0U);  // total_rows = 4
  raw.push_back(static_cast<uint8_t>(PaxChunk::Scheme::kRleDelta));
  for (int i = 0; i < 4; ++i) {
    raw.push_back(0U);  // param = 0
  }
  raw.push_back(4U);
  raw.push_back(0U);
  raw.push_back(0U);
  raw.push_back(0U);  // row_count = 4
  raw.push_back(2U);
  raw.push_back(0U);
  raw.push_back(0U);
  raw.push_back(0U);  // byte_len = 2 (truncated)
  raw.push_back(0xAAU);
  raw.push_back(0xBBU);
  std::array<int64_t, 4> out{};

  const bool ok = DecodePaxNativeNumericBytes(raw, 4, out.data());

  EXPECT_FALSE(ok);
}

TEST(PaxChunkCodecsTest, UnsignedColumnsRejectedBySignedPushdownKernels) {
  Column ucol("u", ValueType::kInt64);
  ucol.SetUnsigned(true);
  const Schema schema("u64_tbl", {Column("k", ValueType::kInt64), ucol});
  const auto high_u64 = static_cast<int64_t>((uint64_t{1} << 63) + 5ULL);
  const auto run = fuzz::MakeRun(
      {Row({Value(1), Value(high_u64)}), Row({Value(2), Value(3)})}, schema);
  const auto built = PaxChunk::BuildFromSortedRun(run, schema, true);
  ASSERT_TRUE(built.HasValue());
  const PaxChunk& chunk = built.Value();
  bool topk_ok = true;

  const std::array<int64_t, 1> in_lits = {3};
  const auto scan =
      VectorizedScanColumn(chunk, 1, ScanOp::kGe, 0, false, 0, 1, &schema);
  const auto in_list =
      VectorizedScanColumnInList(chunk, 1, in_lits, false, 0, &schema);
  const auto topk = TopKColumn(chunk, 1, 1, false, &schema, nullptr, &topk_ok);

  ASSERT_TRUE(scan.HasValue());
  EXPECT_EQ(scan.Value().hit_count, 0U);
  ASSERT_TRUE(in_list.HasValue());
  EXPECT_EQ(in_list.Value().hit_count, 0U);
  EXPECT_FALSE(topk_ok);
  EXPECT_TRUE(topk.empty());
}

TEST(PaxChunkCodecsTest, ScanAggregateSkipsNullSummandTerms) {
  const Schema schema("agg_null", {Column("k", ValueType::kInt64),
                                   Column("ext", ValueType::kInt64),
                                   Column("disc", ValueType::kInt64)});
  const auto run = fuzz::MakeRun({Row({Value(1), Value(5), Value()}),
                                  Row({Value(2), Value(10), Value(2)})},
                                 schema);
  const auto built = PaxChunk::BuildFromSortedRun(run, schema, true);
  ASSERT_TRUE(built.HasValue());
  const AggPlan plan{.preds = {}, .terms = {{1, {1}}, {-1, {1, 2}}}};

  const auto res =
      PaxChunk::ScanAggregate(built.Value(), plan, false, 0, 1, &schema);

  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  EXPECT_EQ(res.Value().count, 1U);
  EXPECT_EQ(res.Value().sum, -10);
}

TEST(PaxChunkCodecsTest, ReduceColumnUnpredicatedMinMaxExcludesNullsFromCount) {
  const Schema schema("mm_null", {Column("k", ValueType::kInt64),
                                  Column("v", ValueType::kInt64)});
  const auto run =
      fuzz::MakeRun({Row({Value(1), Value(5)}), Row({Value(2), Value()}),
                     Row({Value(3), Value(10)})},
                    schema);
  const auto built = PaxChunk::BuildFromSortedRun(run, schema, true);
  ASSERT_TRUE(built.HasValue());
  const ReducePlan unpred{.op = AggOp::kMin, .col = 1, .preds = {}};
  const ReducePlan pred{
      .op = AggOp::kMin,
      .col = 1,
      .preds = {{1, ScanOp::kGe, std::numeric_limits<int64_t>::min()}}};

  const ReduceResult r_unpred =
      ReduceColumn(built.Value(), unpred, false, 0, 1, &schema);
  const ReduceResult r_pred =
      ReduceColumn(built.Value(), pred, false, 0, 1, &schema);

  EXPECT_TRUE(r_unpred.valid);
  EXPECT_EQ(r_unpred.min_val, 5);
  EXPECT_EQ(r_unpred.count, 2U);
  EXPECT_EQ(r_pred.count, 2U);
}

TEST(PaxChunkCodecsTest, ReadColumnValueRejectsUnsupportedSchemaType) {
  const Schema int_schema("rc_int", {Column("k", ValueType::kInt64),
                                     Column("v", ValueType::kInt64)});
  const Schema date_schema("rc_date", {Column("k", ValueType::kInt64),
                                       Column("v", ValueType::kDate)});
  const auto run = fuzz::MakeRun({Row({Value(1), Value(42)})}, int_schema);
  const auto built = PaxChunk::BuildFromSortedRun(run, int_schema, true);
  ASSERT_TRUE(built.HasValue());

  const auto row_res = built.Value().ReadRow(0, date_schema);
  const auto col_res = built.Value().ReadColumnValue(0, 1, date_schema);

  EXPECT_EQ(row_res.GetStatus().GetCode(), StatusCode::kCorruption);
  EXPECT_EQ(col_res.GetStatus().GetCode(), StatusCode::kCorruption);
}

TEST(PaxChunkCodecsTest, WaveletRReduceSumDoesNotWrapInt64) {
  const Schema schema("wr_ovf", {Column("k", ValueType::kInt64),
                                 Column("v", ValueType::kInt64)});
  const int64_t big = std::numeric_limits<int64_t>::max() - 1;
  const auto run = fuzz::MakeRun(
      {Row({Value(1), Value(big)}), Row({Value(2), Value(big + 1)})}, schema);
  ScopedEnvVar force_wr("TINYLAMB_FORCE_SCHEME", "WAVELETR");
  const auto built = PaxChunk::BuildFromSortedRun(run, schema, true);
  ASSERT_TRUE(built.HasValue());
  const ReducePlan sum_plan{.op = AggOp::kSum, .col = 1, .preds = {}};

  const ReduceResult res =
      ReduceColumn(built.Value(), sum_plan, false, 0, 1, &schema);

  EXPECT_TRUE(res.valid);
  EXPECT_EQ(res.sum, static_cast<platform::Int128>(big) +
                         static_cast<platform::Int128>(big + 1));
}

TEST(PaxChunkCodecsTest, UncompressedRegionSizeDoesNotWrapOnLargeFooterSize) {
  PaxChunk::Footer footer;
  footer.footer_size = std::numeric_limits<uint32_t>::max();
  const PaxChunk max_chunk(std::vector<char>(16, '\0'), footer);

  EXPECT_EQ(max_chunk.UncompressedRegionSize(), 0U);

  footer.footer_size = std::numeric_limits<uint32_t>::max() - 3U;
  const PaxChunk wrap_chunk(std::vector<char>(16, '\0'), footer);

  EXPECT_EQ(wrap_chunk.UncompressedRegionSize(), 0U);
}

TEST(PaxChunkCodecsTest, UnparsableRleBpAndHuffDictDoNotFallThroughToDict) {
  const Schema schema("bad_scheme", {Column("k", ValueType::kInt64)});
  auto make_be64 = [](uint64_t v, std::vector<char>* out) {
    for (int shift = 56; shift >= 0; shift -= 8) {
      out->push_back(static_cast<char>((v >> shift) & 0xFFU));
    }
  };

  for (const PaxChunk::Scheme scheme :
       {PaxChunk::Scheme::kRleBp, PaxChunk::Scheme::kHuffDict}) {
    // Bytes start with BE16(1) so a stray DICT arm sees ncodes=1, followed by
    // 1 byte of zero codes (for rc=4, cw=0) and BE64(777) as dict[0]. Both
    // ParseRleBpRegion (param=99 != runs) and ParseHuffDictRegion (d=1 with
    // invalid/truncated stream) reject these bytes, so canonical Int64RegionAt
    // decodes every row as 0.
    std::vector<char> region;
    region.push_back(0x00);
    region.push_back(0x01);  // BE16(1)
    make_be64(777ULL, &region);
    region.resize(32, '\0');

    PaxChunk::Footer f;
    f.row_group_count = 1;
    f.column_count = 1;
    f.row_counts = {4};
    f.column_offsets = {0};
    f.encodings = {static_cast<uint8_t>(scheme)};
    f.params = {99};
    f.footer_size = 0;

    std::vector<char> data = region;
    data.resize(data.size() + 4, '\0');
    const PaxChunk chunk(std::move(data), f);

    const ReducePlan sum_plan{.op = AggOp::kSum, .col = 0, .preds = {}};
    const ReducePlan max_plan{.op = AggOp::kMax, .col = 0, .preds = {}};
    const ReduceResult sum_res =
        ReduceColumn(chunk, sum_plan, false, 0, 1, &schema);
    const ReduceResult max_res =
        ReduceColumn(chunk, max_plan, false, 0, 1, &schema);

    ASSERT_TRUE(sum_res.valid);
    EXPECT_EQ(sum_res.sum, 0);
    ASSERT_TRUE(max_res.valid);
    EXPECT_EQ(max_res.max_val, 0);
  }
}

TEST(PaxChunkCodecsTest, ClosedFormSumValidatesExceptionBitmapPopcount) {
  const Schema schema("over_bmp", {Column("k", ValueType::kInt64)});
  auto push_be16 = [](uint16_t v, std::vector<char>* out) {
    out->push_back(static_cast<char>((v >> 8) & 0xFFU));
    out->push_back(static_cast<char>(v & 0xFFU));
  };
  auto push_be32 = [](uint32_t v, std::vector<char>* out) {
    for (int shift = 24; shift >= 0; shift -= 8) {
      out->push_back(static_cast<char>((v >> shift) & 0xFFU));
    }
  };
  auto push_be64 = [](uint64_t v, std::vector<char>* out) {
    for (int shift = 56; shift >= 0; shift -= 8) {
      out->push_back(static_cast<char>((v >> shift) & 0xFFU));
    }
  };
  auto check_sum_matches_row_decoder = [&](PaxChunk::Scheme scheme, uint16_t rc,
                                           uint32_t param,
                                           std::vector<char> region) {
    PaxChunk::Footer f;
    f.row_group_count = 1;
    f.column_count = 1;
    f.row_counts = {rc};
    f.column_offsets = {0};
    f.encodings = {static_cast<uint8_t>(scheme)};
    f.params = {param};
    f.footer_size = 0;

    std::vector<char> data = std::move(region);
    data.resize(data.size() + 4, '\0');
    const PaxChunk chunk(std::move(data), f);

    platform::Int128 expected = 0;
    for (uint32_t r = 0; r < rc; ++r) {
      expected += chunk.ReadColumnValue(r, 0, schema).Value().AsInt64();
    }
    const ReducePlan sum_plan{.op = AggOp::kSum, .col = 0, .preds = {}};
    const ReduceResult got =
        ReduceColumn(chunk, sum_plan, false, 0, 1, &schema);
    ASSERT_TRUE(got.valid);
    EXPECT_EQ(got.sum, expected);
  };

  // kArith: rc=4, a=10, d=1, nexc=0, but bitmap has 2 cleared bits
  // (0b11000000).
  {
    std::vector<char> reg;
    push_be64(10, &reg);
    push_be64(1, &reg);
    reg.push_back(0);  // ischeme
    push_be32(0, &reg);
    push_be16(0, &reg);  // nexc = 0
    reg.push_back(
        static_cast<char>(0xC0));  // rows 0,1 on-model; rows 2,3 clear
    check_sum_matches_row_decoder(PaxChunk::Scheme::kArith, 4, 0,
                                  std::move(reg));
  }

  // kPla: rc=4, 1 segment [0,4) first=10, d=1, nexc=0, bitmap 0b11000000.
  {
    std::vector<char> reg;
    push_be16(1, &reg);  // nseg = 1
    push_be64(10, &reg);
    push_be64(1, &reg);
    push_be32(4, &reg);  // seg_end = 4
    reg.push_back(0);    // ischeme
    push_be32(0, &reg);
    push_be16(0, &reg);  // nexc = 0
    reg.push_back(static_cast<char>(0xC0));
    check_sum_matches_row_decoder(PaxChunk::Scheme::kPla, 4, 1, std::move(reg));
  }

  // kMod: rc=4, a=1, b=2, m=10, nexc=0, bitmap 0b11000000.
  {
    std::vector<char> reg;
    push_be64(1, &reg);
    push_be64(2, &reg);
    push_be64(10, &reg);
    reg.push_back(0);  // ischeme
    push_be32(0, &reg);
    push_be16(0, &reg);  // nexc = 0
    reg.push_back(static_cast<char>(0xC0));
    check_sum_matches_row_decoder(PaxChunk::Scheme::kMod, 4, 0, std::move(reg));
  }

  // kLane: rc=4, nd=2, lane0=(10,1), lane1=(20,1), nexc=0, bitmap 0b11000000.
  {
    std::vector<char> reg;
    reg.push_back(2);  // nd = 2
    push_be64(10, &reg);
    push_be64(1, &reg);
    push_be64(20, &reg);
    push_be64(1, &reg);
    reg.push_back(0);  // ischeme
    push_be32(0, &reg);
    push_be16(0, &reg);  // nexc = 0
    reg.push_back(static_cast<char>(0xC0));
    check_sum_matches_row_decoder(PaxChunk::Scheme::kLane, 4, 0,
                                  std::move(reg));
  }
}

TEST(PaxChunkCodecsTest, BitWeaveZeroWidthIsRejectedWithoutShiftUb) {
  std::vector<char> reg(24, '\0');
  reg[7] = 42;
  reg[8] = 0;  // hostile w == 0

  const int64_t fast_val =
      Int64AtBitWeave(reg.data(), 0, 4, 0, reg.data() + reg.size(), nullptr);
  const int64_t region_val =
      Int64RegionAt(reg.data(), PaxChunk::Scheme::kBitWeave, 0, 4, 0,
                    reg.data() + reg.size());

  EXPECT_EQ(fast_val, 0);
  EXPECT_EQ(region_val, 0);
}

TEST(PaxChunkCodecsTest, PBitSPicksFullFrameWhenBestBytesWithinStrideOfFixed) {
  std::vector<int64_t> values(128, 0);
  values.back() = 2;

  const EncodedCol encoded = EncPBitSI64(values, kNoEncodeBudget, true);

  ASSERT_EQ(encoded.scheme, PaxChunk::Scheme::kPBitS);
  EXPECT_EQ(encoded.param, 2U);
  EXPECT_EQ(encoded.buf.size(), 11U + (2U * 16U));
  for (uint32_t i = 0; i < values.size(); ++i) {
    EXPECT_EQ(Int64RegionAt(encoded.buf.data(), encoded.scheme, encoded.param,
                            static_cast<uint32_t>(values.size()), i,
                            encoded.buf.data() + encoded.buf.size()),
              values[i])
        << "row " << i;
  }
}

TEST(PaxChunkCodecsTest, QppFirstLeHandlesIncreasingSegment) {
  const QppPage inc_page{.a = 1, .d1 = 1, .d2 = 0, .rows = 4};
  const QppSegment inc_seg{.begin = 0, .end = 4, .increasing = true};
  const QppPage dec_page{.a = 4, .d1 = -1, .d2 = 0, .rows = 4};
  const QppSegment dec_seg{.begin = 0, .end = 4, .increasing = false};

  const uint32_t inc_le_3 = QppFirstLe(inc_page, inc_seg, 3);
  const uint32_t inc_le_1 = QppFirstLe(inc_page, inc_seg, 1);
  const uint32_t inc_le_0 = QppFirstLe(inc_page, inc_seg, 0);
  const uint32_t dec_le_2 = QppFirstLe(dec_page, dec_seg, 2);

  EXPECT_EQ(inc_le_3, 0U);
  EXPECT_EQ(inc_le_1, 0U);
  EXPECT_EQ(inc_le_0, 4U);
  EXPECT_EQ(dec_le_2, 2U);
}

TEST(PaxChunkCodecsTest, BlockEncodersDeclineOverRowGroupSize) {
  std::vector<int64_t> mono(2000);
  for (size_t i = 0; i < mono.size(); ++i) {
    mono[i] = static_cast<int64_t>(i * 3);
  }
  std::vector<int64_t> skew(2000);
  for (size_t i = 0; i < skew.size(); ++i) {
    skew[i] = static_cast<int64_t>(i % 5);
  }
  EXPECT_FALSE(
      codec_benchmark::EncodeInt64Block(Scheme::kHuffDict, skew).has_value());
  EXPECT_FALSE(
      codec_benchmark::EncodeInt64Block(Scheme::kDeltaPfor, mono).has_value());
  EXPECT_FALSE(
      codec_benchmark::EncodeInt64Block(Scheme::kD2Pfor, mono).has_value());
  EXPECT_FALSE(
      codec_benchmark::EncodeInt64Block(Scheme::kWaveletR, skew).has_value());
  EXPECT_FALSE(
      codec_benchmark::EncodeInt64Block(Scheme::kInterp, mono).has_value());

  std::vector<std::string> owned_strs;
  owned_strs.reserve(2000);
  for (size_t i = 0; i < 2000; ++i) {
    owned_strs.push_back("REC-" + std::to_string(100000 + i) + "-END");
  }
  EXPECT_FALSE(
      codec_benchmark::EncodeVarcharBlock(Scheme::kTemplate, owned_strs)
          .has_value());
  EXPECT_FALSE(codec_benchmark::EncodeVarcharBlock(Scheme::kDStream, owned_strs)
                   .has_value());
}

TEST(PaxChunkCodecsTest, DeserializeRejectsCorruptedDeltaFpCheckpoint) {
  const Schema sc("dfp_ckpt", {Column("k", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(260);
  for (int i = 0; i < 260; ++i) {
    rows.emplace_back(std::vector<Value>{Value(static_cast<int64_t>(i * 7))});
  }
  const auto run = fuzz::MakeRun(rows, sc, 1);
  ScopedEnvVar force("TINYLAMB_FORCE_SCHEME", "DELTAFP");
  const auto built = PaxChunk::BuildFromSortedRun(run, sc, true);
  ASSERT_TRUE(built.HasValue()) << built.GetStatus();
  ASSERT_TRUE(PaxChunk::Deserialize(built.Value().Data()).HasValue());

  std::vector<char> mutated = built.Value().Data();
  const size_t off = built.Value().GetFooter().column_offsets[0];
  // Flip a byte in checkpoint[1] (offset + 8 + 8).
  ASSERT_LT(off + 16, mutated.size());
  mutated[off + 16] ^= 0x01;
  fuzz::ResignChunkCrc(mutated);

  EXPECT_FALSE(PaxChunk::Deserialize(mutated).HasValue());
}

TEST(PaxChunkCodecsTest, DeserializeRejectsCorruptedFooterMetadata) {
  const Schema sc("zm_pin", {Column("k", ValueType::kInt64),
                             Column("v", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(64);
  for (int i = 0; i < 64; ++i) {
    rows.emplace_back(std::vector<Value>{Value(static_cast<int64_t>(i * 10)),
                                         Value(static_cast<int64_t>(i + 1))});
  }
  const auto run = fuzz::MakeRun(rows, sc, 1);
  const auto built = PaxChunk::BuildFromSortedRun(run, sc, true);
  ASSERT_TRUE(built.HasValue()) << built.GetStatus();
  ASSERT_TRUE(built.Value().GetFooter().zone_map_present);

  std::vector<char> mutated = built.Value().Data();
  // Locate footer start via the trailing 4-byte footer_size.
  ASSERT_GE(mutated.size(), 12U);
  const uint32_t footer_size =
      (static_cast<uint32_t>(static_cast<uint8_t>(mutated[mutated.size() - 4]))
       << 24) |
      (static_cast<uint32_t>(static_cast<uint8_t>(mutated[mutated.size() - 3]))
       << 16) |
      (static_cast<uint32_t>(static_cast<uint8_t>(mutated[mutated.size() - 2]))
       << 8) |
      static_cast<uint32_t>(static_cast<uint8_t>(mutated[mutated.size() - 1]));
  const size_t footer_off = mutated.size() - 4 - footer_size;
  // group_min_keys[0] sits right after header(30) + row_counts(2) +
  // column_offsets(2*4).
  const size_t zm_off = footer_off + 30 + 2 + 8;
  ASSERT_LT(zm_off + 8, mutated.size());
  mutated[zm_off + 7] ^= 0x01;
  fuzz::ResignChunkCrc(mutated);

  EXPECT_FALSE(PaxChunk::Deserialize(mutated).HasValue());
}

TEST(PaxChunkCodecsTest, OptFsstCompressionAndRoundTrip) {
  const Schema sc("optfsst", {Column("id", ValueType::kInt64),
                              Column("path", ValueType::kVarChar),
                              Column("desc", ValueType::kVarChar)});
  constexpr size_t kRows = 4096;
  std::vector<Row> rows;
  rows.reserve(kRows);
  static constexpr std::array kPrefixes{
      "/catalog/electronics/department/", "/catalog/home-garden/department/",
      "/analytics/queries/tpcds/report/", "/assets/images/products/gallery/"};
  static constexpr std::array kAdjs{"enterprise-grade", "high-efficiency",
                                    "ultra-compact",    "water-resistant",
                                    "multi-channel",    "precision-built",
                                    "zero-latency",     "next-generation"};
  static constexpr std::array kNouns{
      "controller", "sensor-module", "workstation", "storage-array",
      "power-unit", "transceiver",   "processor",   "display-panel"};
  for (size_t i = 0; i < kRows; ++i) {
    std::string path = std::string(kPrefixes[i % 4]) + "item-" +
                       std::to_string(100000 + ((i * 37) % 90000)) +
                       "/campaign_" + std::to_string(i % 19) + "_en_US";
    std::string desc = std::string("SKU-") + std::to_string(i) + ": " +
                       kAdjs[(i * 3) % 8] + " " + kNouns[(i * 5) % 8] +
                       " with extended warranty and standard packaging #" +
                       std::to_string((i * 13) % 500);
    rows.emplace_back(std::vector<Value>{Value(static_cast<int64_t>(i)),
                                         Value(std::move(path)),
                                         Value(std::move(desc))});
  }
  const auto run = fuzz::MakeRun(rows, sc, 1);

  ScopedEnvVar force_fsst("TINYLAMB_FORCE_SCHEME", "FSST");

  size_t legacy_bytes = 0;
  double legacy_ms = 0.0;
  {
    ScopedEnvVar disable_opt("TINYLAMB_DISABLE_OPTFSST", "1");
    const auto t0 = std::chrono::steady_clock::now();
    const auto legacy_chunk = PaxChunk::BuildFromSortedRun(run, sc, true);
    const auto t1 = std::chrono::steady_clock::now();
    ASSERT_TRUE(legacy_chunk.HasValue()) << legacy_chunk.GetStatus();
    legacy_bytes = legacy_chunk.Value().Data().size();
    legacy_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
  }

  const auto t0 = std::chrono::steady_clock::now();
  const auto opt_chunk = PaxChunk::BuildFromSortedRun(run, sc, true);
  const auto t1 = std::chrono::steady_clock::now();
  ASSERT_TRUE(opt_chunk.HasValue()) << opt_chunk.GetStatus();
  const size_t opt_bytes = opt_chunk.Value().Data().size();
  const double opt_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();

  const auto parsed = PaxChunk::Deserialize(opt_chunk.Value().Data());
  ASSERT_TRUE(parsed.HasValue()) << parsed.GetStatus();
  for (size_t i = 0; i < kRows; i += 17) {
    const auto got = parsed.Value().ReadRow(i, sc);
    ASSERT_TRUE(got.HasValue());
    EXPECT_EQ(got.Value(), rows[i]);
  }

  std::cout << "OPTFSST_BENCH legacy_bytes=" << legacy_bytes
            << " opt_bytes=" << opt_bytes << " ratio="
            << (static_cast<double>(legacy_bytes) /
                static_cast<double>(opt_bytes))
            << "x legacy_ms=" << legacy_ms << " opt_ms=" << opt_ms
            << " speedup=" << (legacy_ms / std::max(opt_ms, 1e-6)) << "x\n";
  EXPECT_LT(opt_bytes, legacy_bytes);
}

TEST(PaxChunkCodecsTest, DeserializeRejectsWidenedAllColumnZoneMap) {
  const Schema sc("azm_pin", {Column("k", ValueType::kInt64),
                              Column("v", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(32);
  for (int i = 0; i < 32; ++i) {
    rows.emplace_back(
        std::vector<Value>{Value(static_cast<int64_t>(1000 + i)),
                           Value(static_cast<int64_t>(10 + (i % 11)))});
  }
  const auto run = fuzz::MakeRun(rows, sc, 1);
  const auto built = PaxChunk::BuildFromSortedRun(run, sc, true);
  ASSERT_TRUE(built.HasValue()) << built.GetStatus();
  ASSERT_TRUE(built.Value().GetFooter().all_zm_present);

  const std::vector<char>& orig = built.Value().Data();
  ASSERT_GE(orig.size(), 12U);
  const uint32_t footer_size =
      (static_cast<uint32_t>(static_cast<uint8_t>(orig[orig.size() - 4]))
       << 24) |
      (static_cast<uint32_t>(static_cast<uint8_t>(orig[orig.size() - 3]))
       << 16) |
      (static_cast<uint32_t>(static_cast<uint8_t>(orig[orig.size() - 2]))
       << 8) |
      static_cast<uint32_t>(static_cast<uint8_t>(orig[orig.size() - 1]));
  const size_t footer_off = orig.size() - 4 - footer_size;
  std::vector<char> needle;
  AppendBE64(needle, 1000);
  AppendBE64(needle, 1031);
  AppendBE64(needle, 10);
  AppendBE64(needle, 20);
  const auto found =
      std::search(orig.begin() + static_cast<ptrdiff_t>(footer_off), orig.end(),
                  needle.begin(), needle.end());
  ASSERT_NE(found, orig.end());
  const size_t v_azm_off =
      static_cast<size_t>(std::distance(orig.begin(), found)) + 16;

  auto write_be64 = [](std::vector<char>& buf, size_t off, uint64_t val) {
    for (int shift = 56; shift >= 0; shift -= 8) {
      buf[off++] = static_cast<char>((val >> shift) & 0xFFU);
    }
  };

  std::vector<char> widened = orig;
  write_be64(widened, v_azm_off, 0);
  write_be64(widened, v_azm_off + 8, 99);
  fuzz::ResignChunkCrc(widened);
  EXPECT_FALSE(PaxChunk::Deserialize(widened).HasValue());

  std::vector<char> sentinel = orig;
  write_be64(sentinel, v_azm_off, static_cast<uint64_t>(INT64_MIN));
  write_be64(sentinel, v_azm_off + 8, static_cast<uint64_t>(INT64_MAX));
  fuzz::ResignChunkCrc(sentinel);
  EXPECT_FALSE(PaxChunk::Deserialize(sentinel).HasValue());

  PaxChunk::Footer unvalidated_footer;
  unvalidated_footer.row_group_count = 1;
  unvalidated_footer.column_count = 1;
  unvalidated_footer.row_counts = {4};
  unvalidated_footer.all_zm_present = true;
  unvalidated_footer.all_zone_mins = {INT64_MIN};
  unvalidated_footer.all_zone_maxs = {INT64_MAX};
  PaxChunk unvalidated_chunk({}, std::move(unvalidated_footer));
  int64_t mn = 0;
  int64_t mx = 0;
  EXPECT_NE(unvalidated_chunk.ColumnMinMax(0, &mn, &mx), Status::kSuccess);
}

TEST(PaxChunkCodecsTest,
     DecodeCascadeI64AllChecksFooterParamForTopkArithSparse) {
  std::vector<char> topk;
  AppendBE16(topk, 1);  // d = 1
  AppendBE16(topk, 0);  // nexc = 0
  AppendBE64(topk, 77);
  for (int i = 1; i < 15; ++i) {
    AppendBE64(topk, 0);
  }
  for (int i = 0; i < 15; ++i) {
    AppendBE16(topk, 0);
  }
  topk.push_back(0);     // ischeme = kPlain
  AppendBE32(topk, 0);   // iparam
  topk.push_back(0x00);  // nibbles for 2 rows: codes 0, 0

  std::vector<int64_t> out(2, -1);
  ASSERT_TRUE(DecodeCascadeI64All(topk.data(), Scheme::kTopk, 0, 2,
                                  topk.data() + topk.size(), out.data()));
  EXPECT_EQ(out, (std::vector<int64_t>{77, 77}));
  ASSERT_TRUE(DecodeCascadeI64All(topk.data(), Scheme::kTopk, 1, 2,
                                  topk.data() + topk.size(), out.data()));
  EXPECT_EQ(out, (std::vector<int64_t>{0, 0}));
  EXPECT_EQ(Int64RegionAt(topk.data(), Scheme::kTopk, 1, 2, 0,
                          topk.data() + topk.size()),
            0);

  std::vector<char> arith;
  AppendBE64(arith, 100);  // a = 100
  AppendBE64(arith, 5);    // d = 5
  arith.push_back(0);      // ischeme = kPlain
  AppendBE32(arith, 0);    // iparam
  AppendBE16(arith, 0);    // nexc = 0
  arith.push_back(static_cast<char>(0xC0));

  ASSERT_TRUE(DecodeCascadeI64All(arith.data(), Scheme::kArith, 0, 2,
                                  arith.data() + arith.size(), out.data()));
  EXPECT_EQ(out, (std::vector<int64_t>{100, 105}));
  ASSERT_TRUE(DecodeCascadeI64All(arith.data(), Scheme::kArith, 1, 2,
                                  arith.data() + arith.size(), out.data()));
  EXPECT_EQ(out, (std::vector<int64_t>{0, 0}));
  EXPECT_EQ(Int64RegionAt(arith.data(), Scheme::kArith, 1, 2, 0,
                          arith.data() + arith.size()),
            0);

  std::vector<char> sparse;
  sparse.push_back(0);     // vs = kPlain
  AppendBE32(sparse, 0);   // vprm
  AppendBE32(sparse, 8);   // vlen
  sparse.push_back(1);     // pos_bpv = 1
  AppendBE32(sparse, 1);   // nnz = 1
  AppendBE64(sparse, 0);   // FOR-BA pos base = 0
  sparse.push_back(1);     // pos[0] = 1
  AppendBE64(sparse, 55);  // val[0] = 55

  ASSERT_TRUE(DecodeCascadeI64All(sparse.data(), Scheme::kSparse, 1, 2,
                                  sparse.data() + sparse.size(), out.data()));
  EXPECT_EQ(out, (std::vector<int64_t>{0, 55}));
  ASSERT_TRUE(DecodeCascadeI64All(sparse.data(), Scheme::kSparse, 2, 2,
                                  sparse.data() + sparse.size(), out.data()));
  EXPECT_EQ(out, (std::vector<int64_t>{0, 0}));
  EXPECT_EQ(Int64RegionAt(sparse.data(), Scheme::kSparse, 2, 2, 1,
                          sparse.data() + sparse.size()),
            0);
}

TEST(PaxChunkCodecsTest, TileDictFastPredicateMaskRespectsClampVerdict) {
  std::vector<char> tile;
  tile.push_back(3);  // d = 3 (w = 2 bits/row)
  AppendBE64(tile, 10);
  AppendBE64(tile, 20);
  AppendBE64(tile, 30);
  tile.push_back(0x1B);  // 4 rows with codes {0, 1, 2, 3}; code 3 clamps to 0
  const auto chunk =
      AuditSingleColumnChunk(Scheme::kTileDict, 4, std::move(tile), 0);

  ReducePlan plan;
  plan.op = AggOp::kMin;
  plan.col = 0;
  plan.preds.push_back(Predicate{.col = 0, .op = ScanOp::kGt, .lit = 5});
  plan.preds.push_back(Predicate{.col = 0, .op = ScanOp::kLt, .lit = 100});
  const auto result = ReduceColumn(chunk, plan);

  ASSERT_TRUE(result.valid);
  EXPECT_EQ(result.count, 3U);
  EXPECT_EQ(result.min_val, 10);
}

TEST(PaxChunkCodecsTest, DeserializeRejectsCorruptedDeltaCompositeCheckpoints) {
  const Schema sc("dc_ckpt", {Column("k", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(260);
  for (int i = 0; i < 260; ++i) {
    rows.emplace_back(std::vector<Value>{Value(static_cast<int64_t>(i * 7))});
  }
  const auto run = fuzz::MakeRun(rows, sc, 1);

  for (const char* scheme_name : {"DELTAFOR", "DELTABITWEAVE", "DELTASIMD"}) {
    ScopedEnvVar force("TINYLAMB_FORCE_SCHEME", scheme_name);
    const auto built = PaxChunk::BuildFromSortedRun(run, sc, true);
    ASSERT_TRUE(built.HasValue()) << scheme_name << ": " << built.GetStatus();
    ASSERT_TRUE(PaxChunk::Deserialize(built.Value().Data()).HasValue())
        << scheme_name;

    const size_t off = built.Value().GetFooter().column_offsets[0];
    std::vector<char> bad_mid = built.Value().Data();
    ASSERT_LT(off + 10, bad_mid.size());
    bad_mid[off + 10] ^= 0x01;  // flip a byte in checkpoint[1]
    fuzz::ResignChunkCrc(bad_mid);
    EXPECT_FALSE(PaxChunk::Deserialize(bad_mid).HasValue()) << scheme_name;

    std::vector<char> bad_tail = built.Value().Data();
    ASSERT_LT(off + 26, bad_tail.size());
    bad_tail[off + 26] ^= 0x01;  // flip a byte in trailing checkpoint[3]
    fuzz::ResignChunkCrc(bad_tail);
    EXPECT_FALSE(PaxChunk::Deserialize(bad_tail).HasValue()) << scheme_name;
  }
}

TEST(PaxChunkCodecsTest, ApproxCountDistinctClampsHugeHllEstimateWithoutUB) {
  PaxChunk::Footer footer;
  footer.row_group_count = 1;
  footer.column_count = 1;
  footer.row_counts = {1};
  footer.hll_present = true;
  footer.hll_sketches.assign(64, 63);
  const PaxChunk chunk({}, std::move(footer));

  const uint64_t est = ApproxCountDistinct(chunk, 0);

  EXPECT_EQ(est, std::numeric_limits<uint64_t>::max());
}

TEST(PaxChunkCodecsTest, DeserializeRejectsForgedExtStatsAndOverflowNulls) {
  const Schema sc("ext_validate", {Column("k", ValueType::kInt64),
                                   Column("v", ValueType::kInt64)});
  const int64_t big = (INT64_MAX / 2) + 100;
  const auto run = fuzz::MakeRun(
      {Row({Value(int64_t{1}), Value(big)}),
       Row({Value(int64_t{2}), Value(big)}), Row({Value(int64_t{3}), Value()})},
      sc, 1);
  const auto built = PaxChunk::BuildFromSortedRun(run, sc, true);
  ASSERT_TRUE(built.HasValue()) << built.GetStatus();
  const auto& f = built.Value().GetFooter();
  ASSERT_TRUE(f.col_stats_present);
  ASSERT_TRUE(f.ext_stats_present);
  ASSERT_EQ(f.col_sum_valid[1], 0U);
  ASSERT_EQ(f.col_nulls[1], 1U);
  ASSERT_EQ(f.col_modes[1], big);
  ASSERT_EQ(f.col_mode_counts[1], 2U);

  const std::vector<char>& orig = built.Value().Data();
  ASSERT_GE(orig.size(), 4U);
  const uint32_t footer_size = ReadBE32(orig.data() + orig.size() - 4);
  ASSERT_LE(static_cast<size_t>(footer_size) + 4U, orig.size());
  const size_t footer_off = orig.size() - 4U - static_cast<size_t>(footer_size);
  std::vector<char> needle;
  AppendBE64(needle, static_cast<uint64_t>(big));  // col_mins[1]
  AppendBE64(needle, static_cast<uint64_t>(big));  // col_maxs[1]
  AppendBE64(needle, 1U);                          // col_nulls[1]
  AppendBE64(needle, static_cast<uint64_t>(big));  // col_modes[1]
  AppendBE64(needle, 2U);                          // col_mode_counts[1]
  const auto found =
      std::search(orig.begin() + static_cast<ptrdiff_t>(footer_off), orig.end(),
                  needle.begin(), needle.end());
  ASSERT_NE(found, orig.end());
  const size_t ext_off =
      static_cast<size_t>(std::distance(orig.begin(), found));
  auto write_be64 = [](std::vector<char>& buf, size_t off, uint64_t val) {
    for (int shift = 56; shift >= 0; shift -= 8) {
      buf[off++] = static_cast<char>((val >> shift) & 0xFFU);
    }
  };

  std::vector<char> forged_nulls = orig;
  write_be64(forged_nulls, ext_off + 16, 0U);
  fuzz::ResignChunkCrc(forged_nulls);

  std::vector<char> forged_mode_count = orig;
  write_be64(forged_mode_count, ext_off + 32, 999U);
  fuzz::ResignChunkCrc(forged_mode_count);

  EXPECT_FALSE(PaxChunk::Deserialize(forged_nulls).HasValue());
  EXPECT_FALSE(PaxChunk::Deserialize(forged_mode_count).HasValue());
}

}  // namespace
}  // namespace tinylamb
