/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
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
#include "table/fuzz/chunk_common_fuzzer_util.hpp"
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
    EXPECT_EQ(Int64AtFast(region.data(), Scheme::kForBp, 2, 6, i, end), 364);
    EXPECT_EQ(Int64RegionAt(region.data(), Scheme::kForBp, 2, 6, i, end), 364);
  }
  EXPECT_EQ(Int64RegionAt(region.data(), Scheme::kForBp, 2, 6, 5, end - 1), 0);
}

TEST(PaxChunkCodecsTest, BulkCascadeZerosOutputOnTruncatedInnerRuns) {
  using namespace pax_detail;
  constexpr uint32_t kRows = 2;
  const std::vector<uint64_t> bits{Chimp128Bits(1.5), Chimp128Bits(2.5)};
  const EncodedCol encoded = EncChimp128F64(bits);
  ASSERT_GT(encoded.buf.size(), 1U);
  std::array<int64_t, kRows> result{4, 5};

  ASSERT_TRUE(DecodeCascadeI64All(
      encoded.buf.data(), Scheme::kChimp128, encoded.param, kRows,
      encoded.buf.data() + encoded.buf.size() - 1, result.data()));

  EXPECT_EQ(result, (std::array<int64_t, kRows>{0, 0}));

  ASSERT_TRUE(DecodeCascadeI64All(
      encoded.buf.data(), Scheme::kChimp128, encoded.param, kRows,
      encoded.buf.data() + encoded.buf.size(), result.data()));

  EXPECT_EQ(static_cast<uint64_t>(result[0]), bits[0]);
  EXPECT_EQ(static_cast<uint64_t>(result[1]), bits[1]);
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

TEST(PaxChunkCodecsTest, AuditCodecBenchmarkRejectsOversizedBlock) {
  std::vector<int64_t> values(65536);
  for (size_t i = 0; i < values.size(); ++i) {
    values[i] = static_cast<int64_t>(i);
  }
  EXPECT_FALSE(codec_benchmark::EncodeInt64Block(Scheme::kDict, values));
  EXPECT_TRUE(codec_benchmark::EncodeInt64Block(Scheme::kPlain, values));
  EXPECT_TRUE(codec_benchmark::EncodeInt64Block(Scheme::kRle, values));
  const std::vector<uint64_t> bits(65536, 0);
  EXPECT_TRUE(codec_benchmark::EncodeDoubleBitsBlock(Scheme::kPlain, bits));
  const std::vector<std::string> strings(65536, "a");
  EXPECT_TRUE(codec_benchmark::EncodeVarcharBlock(Scheme::kPlain, strings));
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
    }
    const auto built =
        PaxChunk::BuildFromSortedRun(fuzz::MakeRun(exact, sc), sc, compressed);
    ASSERT_TRUE(built.HasValue()) << compressed;
    const PaxChunk::Footer& f = built.Value().GetFooter();
    ASSERT_TRUE(f.col_stats_present);
    ASSERT_GT(f.col_sum_valid.size(), 1U);
    EXPECT_EQ(f.col_sum_valid[1], 1U) << compressed;
    EXPECT_EQ(f.col_sums[1], INT64_MAX - 1) << compressed;
    EXPECT_EQ(f.col_counts[1], 2U) << compressed;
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

TEST(PaxChunkCodecsTest, ConstAndRleRoundTrip) {
  // 1. kConst
  const EncodedCol c = EncConstI64(777);
  EXPECT_EQ(c.scheme, Scheme::kConst);
  EXPECT_EQ(Int64RegionAt(c.buf.data(), c.scheme, c.param, 100, 55,
                          c.buf.data() + c.buf.size()),
            777);

  // 2. Sorted runs for kRle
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

  // Varchar codec: OpDict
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
}

TEST(PaxChunkCodecsTest, ReadRowIntoRejectsVarcharColumnWithIntScheme) {
  const Schema schema("t", {Column("v", ValueType::kVarChar)});
  auto chunk =
      AuditSingleColumnChunk(Scheme::kRle, 1, std::vector<char>{'x'}, 0);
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

INSTANTIATE_TEST_SUITE_P(
    Encodings, PaxIntegerScanTest,
    ::testing::Values(ScanCodec<EncRleI64>("Rle"), ScanCodec<EncForBA>("ForBA"),
                      DictionaryScanCodec<EncDictI64>("Dict"),
                      DictionaryScanCodec<EncOpDictI64>("OpDict"),
                      ScanCodec<EncBitWeaveI64>("BitWeave")),
    [](const ::testing::TestParamInfo<IntegerScanCodec>& info) {
      return info.param.name;
    });

TEST(PaxChunkCodecsTest, NullableByteSliceNullAwareCountKeepsRealZeros) {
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
  const std::array encodings{EncForBA(raw), EncOpDictI64(raw)};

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

TEST(PaxChunkCodecsTest, NullAwareCountRejectsEmptyRegionAndFuzzesFsst) {
  std::vector<char> empty_buf(1, 0);
  const StatusOr<uint32_t> empty_err = PaxChunk::ByteSliceNullAwareCount(
      empty_buf.data(), Scheme::kForBp, 1, 4, nullptr, PaxChunk::CompareOp::kEq,
      0, empty_buf.data());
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

TEST(PaxChunkCodecsTest, DecodeInt64AllRejectsRleUint32Wrap) {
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

TEST(PaxChunkCodecsTest, PaxNativeNumericRejectsTruncatedForBpSubRegion) {
  std::vector<uint8_t> raw;
  raw.push_back(1U);                                       // version
  raw.push_back(static_cast<uint8_t>(ValueType::kInt64));  // value_type
  raw.push_back(1U);
  raw.push_back(0U);  // sub_count = 1
  raw.push_back(4U);
  raw.push_back(0U);
  raw.push_back(0U);
  raw.push_back(0U);  // total_rows = 4
  raw.push_back(static_cast<uint8_t>(PaxChunk::Scheme::kForBp));
  raw.push_back(1U);
  for (int i = 0; i < 3; ++i) {
    raw.push_back(0U);  // param = 1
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

TEST(PaxChunkCodecsTest, UncompressedRegionSizeDoesNotWrapOnLargeFooterSize) {
  PaxChunk::Footer footer;
  footer.footer_size = std::numeric_limits<uint32_t>::max();
  const PaxChunk max_chunk(std::vector<char>(16, '\0'), footer);

  EXPECT_EQ(max_chunk.UncompressedRegionSize(), 0U);

  footer.footer_size = std::numeric_limits<uint32_t>::max() - 3U;
  const PaxChunk wrap_chunk(std::vector<char>(16, '\0'), footer);

  EXPECT_EQ(wrap_chunk.UncompressedRegionSize(), 0U);
}

TEST(PaxChunkCodecsTest, BitWeaveZeroWidthIsRejectedWithoutShiftUb) {
  std::vector<char> reg(24, '\0');
  reg[7] = 42;
  reg[8] = 0;  // hostile w == 0

  const int64_t fast_val =
      Int64AtBitWeave(reg.data(), 0, 4, 0, reg.data() + reg.size());
  const int64_t region_val =
      Int64RegionAt(reg.data(), PaxChunk::Scheme::kBitWeave, 0, 4, 0,
                    reg.data() + reg.size());

  EXPECT_EQ(fast_val, 0);
  EXPECT_EQ(region_val, 0);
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

}  // namespace
}  // namespace tinylamb
