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
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "common/test_util.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {
namespace {

using Scheme = PaxChunk::Scheme;

TEST(PaxChunkCodecsTest, PackedViewBorrowsTheContainingNumericSubregion) {
  using namespace pax_detail;
  const auto bytes = EncForBp({-42, 0, 100000});
  const auto woven = EncBitWeaveI64({-7, -2, -5, 0, -6});
  const auto runs = EncRleI64({9, 9});
  std::vector<char> plain;
  AppendLE64(plain, UINT64_MAX);
  AppendLE64(plain, 13);
  const PaxNativeBlock block{
      .type = ValueType::kInt64,
      .total_rows = 14,
      .subs = {{Scheme::kConst, 0, 2, EncConstI64(-9).buf},
               {Scheme::kForBp, bytes.param, 3, bytes.buf},
               {Scheme::kRle, runs.param, 2, runs.buf},
               {Scheme::kBitWeave, woven.param, 5, woven.buf},
               {Scheme::kPlain, 0, 2, plain}}};
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));
  std::array<int64_t, 14> expected{};
  ASSERT_TRUE(
      DecodePaxNativeNumericBytes(raw, block.total_rows, expected.data()));

  for (uint32_t row = 0; row < block.total_rows; ++row) {
    SCOPED_TRACE(row);
    const auto view = FindPaxPackedView(raw, row);
    ASSERT_TRUE(view);
    if (row == 5 || row == 6) {
      EXPECT_EQ(view->start_row, 5U);
      EXPECT_EQ(view->row_count, 2U);
      EXPECT_EQ(view->bits, 0);
      EXPECT_FALSE(view->msb_first);
      EXPECT_TRUE(view->dictionary.empty());
      EXPECT_TRUE(view->deltas.empty());
      auto cursor = *view;
      int64_t value;
      uint32_t count;
      ASSERT_TRUE(cursor.NextRun(&value, &count));
      EXPECT_EQ(value, expected[row]);
      EXPECT_EQ(count, 2U);
      EXPECT_TRUE(cursor.runs.empty());
      continue;
    }
    EXPECT_TRUE(view->runs.empty());
    EXPECT_EQ(view->start_row, row < 2    ? 0U
                               : row < 5  ? 2U
                               : row < 12 ? 7U
                                          : 12U);
    EXPECT_EQ(view->row_count, row < 2    ? 2U
                               : row < 5  ? 3U
                               : row < 12 ? 5U
                                          : 2U);
    EXPECT_EQ(view->bits, row < 2 ? 0 : row < 5 ? 17 : row < 12 ? 3 : 64);
    EXPECT_FALSE(view->msb_first);
    EXPECT_FALSE(view->fastlanes);
    EXPECT_TRUE(view->dictionary.empty());
    ASSERT_GE(view->deltas.data(), raw.data());
    ASSERT_LE(view->deltas.data() + view->deltas.size(),
              raw.data() + raw.size());
    const auto index = row - view->start_row;
    const auto delta = fastlanes::UnpackOneLeBits(
        view->deltas.data(), view->deltas.size(), view->bits, index);
    EXPECT_EQ(static_cast<int64_t>(static_cast<uint64_t>(view->base) + delta),
              expected[row]);
  }
  EXPECT_FALSE(FindPaxPackedView(raw, block.total_rows));
  EXPECT_FALSE(FindPaxPackedView(raw, UINT32_MAX));
}

TEST(PaxChunkCodecsTest, PackedIndexMatchesFindPaxPackedViewAcrossOrders) {
  using namespace pax_detail;
  const auto bytes = EncForBp({-42, 0, 100000});
  const auto woven = EncBitWeaveI64({-7, -2, -5, 0, -6});
  const auto runs = EncRleI64({9, 9});
  const auto dict = EncDictI64({42, -5, 42, 7});
  const auto delta = EncDeltaFp({10, 20, 30, 40});
  std::vector<char> plain;
  AppendLE64(plain, UINT64_MAX);
  AppendLE64(plain, 13);
  const PaxNativeBlock block{
      .type = ValueType::kInt64,
      .total_rows = 22,
      .subs = {{Scheme::kDeltaFp, delta.param, 4, delta.buf},
               {Scheme::kConst, 0, 2, EncConstI64(-9).buf},
               {Scheme::kForBp, bytes.param, 3, bytes.buf},
               {Scheme::kDeltaFp, delta.param, 4, delta.buf},
               {Scheme::kRle, runs.param, 2, runs.buf},
               {Scheme::kBitWeave, woven.param, 5, woven.buf},
               {Scheme::kPlain, 0, 2, plain}}};
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));

  PaxPackedIndex index;
  bool oom = true;
  ASSERT_TRUE(BuildPaxPackedIndex(raw, &index, &oom));
  EXPECT_FALSE(oom);
  EXPECT_TRUE(index.valid);
  EXPECT_EQ(index.total_rows, block.total_rows);
  EXPECT_EQ(index.views.size(), 5U);

  auto check_same = [&](uint32_t row, size_t* cursor) {
    const auto got = index.Find(row, cursor);
    const auto ref = FindPaxPackedView(raw, row);
    ASSERT_EQ(got.has_value(), ref.has_value()) << "row=" << row;
    if (got.has_value()) {
      EXPECT_EQ(got->deltas.data(), ref->deltas.data());
      EXPECT_EQ(got->deltas.size(), ref->deltas.size());
      EXPECT_EQ(got->start_row, ref->start_row);
      EXPECT_EQ(got->row_count, ref->row_count);
      EXPECT_EQ(got->base, ref->base);
      EXPECT_EQ(got->bits, ref->bits);
      EXPECT_EQ(got->msb_first, ref->msb_first);
      EXPECT_EQ(got->fastlanes, ref->fastlanes);
      EXPECT_EQ(got->dictionary.data(), ref->dictionary.data());
      EXPECT_EQ(got->dictionary.size(), ref->dictionary.size());
      EXPECT_EQ(got->runs.data(), ref->runs.data());
      EXPECT_EQ(got->runs.size(), ref->runs.size());
    }
  };

  size_t seq_cursor = 0;
  for (uint32_t row = 0; row <= block.total_rows; ++row) {
    check_same(row, &seq_cursor);
    check_same(row, nullptr);
  }
  size_t rev_cursor = index.views.size() - 1U;
  for (uint32_t i = 0; i < block.total_rows; ++i) {
    check_same(block.total_rows - 1U - i, &rev_cursor);
  }
  check_same(UINT32_MAX, &seq_cursor);

  const PaxNativeBlock dict_block{
      .type = ValueType::kInt64,
      .total_rows = 4,
      .subs = {{Scheme::kDict, dict.param, 4, dict.buf}}};
  std::vector<uint8_t> dict_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(dict_block, &dict_raw));
  ASSERT_TRUE(BuildPaxPackedIndex(dict_raw, &index, &oom));
  EXPECT_FALSE(oom);
  const auto dv = index.Find(3);
  ASSERT_TRUE(dv.has_value());
  EXPECT_EQ(dv->dictionary.size(), dict_block.subs[0].bytes.size() - 2U - 1U);
}

TEST(PaxChunkCodecsTest, PackedIndexRejectsCorruptAndTruncatedBlocks) {
  using namespace pax_detail;
  const auto runs = EncRleI64({-1, -1, 5});
  const auto woven = EncBitWeaveI64({0, 7});
  PaxNativeBlock block{.type = ValueType::kInt64,
                       .total_rows = 5,
                       .subs = {{Scheme::kBitWeave, woven.param, 2, woven.buf},
                                {Scheme::kRle, runs.param, 3, runs.buf}}};
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));

  PaxPackedIndex index;
  bool oom = false;
  ASSERT_TRUE(BuildPaxPackedIndex(raw, &index, &oom));
  EXPECT_FALSE(oom);
  EXPECT_TRUE(index.valid);

  for (size_t n = 0; n < raw.size(); ++n) {
    EXPECT_FALSE(BuildPaxPackedIndex(std::span(raw).first(n), &index, &oom));
    EXPECT_FALSE(oom);
    EXPECT_FALSE(index.valid);
    EXPECT_TRUE(index.views.empty());
  }

  auto with_tail = raw;
  with_tail.push_back(0);
  EXPECT_FALSE(BuildPaxPackedIndex(with_tail, &index, &oom));
  EXPECT_FALSE(index.valid);

  auto bad_ver = raw;
  bad_ver[0] = kPaxNativeWireVersion + 1U;
  EXPECT_FALSE(BuildPaxPackedIndex(bad_ver, &index, &oom));
  EXPECT_FALSE(index.valid);

  auto bad_type = raw;
  bad_type[1] = static_cast<uint8_t>(ValueType::kDouble);
  EXPECT_FALSE(BuildPaxPackedIndex(bad_type, &index, &oom));
  EXPECT_FALSE(index.valid);

  auto bad_sub_count = raw;
  bad_sub_count[2] = 0xFFU;
  bad_sub_count[3] = 0xFFU;
  EXPECT_FALSE(BuildPaxPackedIndex(bad_sub_count, &index, &oom));
  EXPECT_FALSE(oom);
  EXPECT_FALSE(index.valid);
  EXPECT_TRUE(index.views.empty());

  PaxNativeBlock bad_rle = block;
  bad_rle.subs.back().bytes.back() = 99;
  ASSERT_TRUE(SerializePaxNativeBlock(bad_rle, &raw));
  EXPECT_FALSE(BuildPaxPackedIndex(raw, &index, &oom));
  EXPECT_FALSE(index.valid);
  EXPECT_TRUE(index.views.empty());
  EXPECT_FALSE(index.Find(0).has_value());

  PaxNativeBlock fsst_blk{.type = ValueType::kInt64,
                          .total_rows = 2,
                          .subs = {{Scheme::kFsst, 0, 2, {1, 2, 3, 4}}}};
  ASSERT_TRUE(SerializePaxNativeBlock(fsst_blk, &raw));
  EXPECT_FALSE(BuildPaxPackedIndex(raw, &index, &oom));
  EXPECT_FALSE(index.valid);
}

TEST(PaxChunkCodecsTest, PackedRunCursorBorrowsWholeSubregionFromAnyRow) {
  using namespace pax_detail;
  const auto runs =
      EncRleI64({INT64_MIN, INT64_MIN, 0, INT64_MAX, INT64_MAX, INT64_MAX});
  const PaxNativeBlock block{.type = ValueType::kInt64,
                             .total_rows = 6,
                             .subs = {{Scheme::kRle, runs.param, 6, runs.buf}}};
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));

  const auto view = FindPaxPackedView(raw, 5);

  ASSERT_TRUE(view);
  ASSERT_EQ(view->runs.size(), 36U);
  EXPECT_EQ(view->runs.data(), raw.data() + raw.size() - 36);
  auto cursor = *view;
  int64_t value;
  uint32_t count;
  EXPECT_FALSE(cursor.NextRun(nullptr, &count));
  EXPECT_FALSE(cursor.NextRun(&value, nullptr));
  ASSERT_TRUE(cursor.NextRun(&value, &count));
  EXPECT_EQ(value, INT64_MIN);
  EXPECT_EQ(count, 2U);
  ASSERT_TRUE(cursor.NextRun(&value, &count));
  EXPECT_EQ(value, 0);
  EXPECT_EQ(count, 1U);
  ASSERT_TRUE(cursor.NextRun(&value, &count));
  EXPECT_EQ(value, INT64_MAX);
  EXPECT_EQ(count, 3U);
  EXPECT_FALSE(cursor.NextRun(&value, &count));
  EXPECT_EQ(view->runs.size(), 36U);
  cursor.runs = view->runs.first(11);
  EXPECT_FALSE(cursor.NextRun(&value, &count));
  EXPECT_EQ(cursor.runs.size(), 11U);
  EXPECT_FALSE(FindPaxPackedView(raw, 6));
}

TEST(PaxChunkCodecsTest, PackedViewRejectsMalformedRunsEvenOutsideTarget) {
  using namespace pax_detail;
  const auto runs = EncRleI64({-1, -1, 5});
  PaxNativeBlock block{.type = ValueType::kInt64,
                       .total_rows = 4,
                       .subs = {{Scheme::kConst, 0, 1, EncConstI64(2).buf},
                                {Scheme::kRle, runs.param, 3, runs.buf}}};
  auto& sub = block.subs.back();
  std::vector<uint8_t> raw;
  auto rejects = [&] {
    ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));
    EXPECT_FALSE(FindPaxPackedView(raw, 0));
    EXPECT_FALSE(FindPaxPackedView(raw, 3));
    sub = {Scheme::kRle, runs.param, 3, runs.buf};
  };

  sub.param = UINT32_MAX;
  rejects();
  sub.param = 0;
  rejects();
  sub.bytes[3] = 1;
  rejects();
  sub.bytes.pop_back();
  rejects();
  sub.bytes.push_back(0);
  rejects();
  sub.bytes.resize(3);
  rejects();
  sub.bytes[15] = 0;
  sub.bytes.back() = 3;
  rejects();
  sub.bytes[15] = 1;
  rejects();
  sub.bytes.back() = 2;
  rejects();
  std::fill(sub.bytes.end() - 4, sub.bytes.end(), static_cast<char>(0xff));
  rejects();
}

TEST(PaxChunkCodecsTest, PackedViewSeparatesDictionaryCodesAndEntries) {
  using namespace pax_detail;
  const std::vector<int64_t> values{42, INT64_MIN, 1, -5, INT64_MAX, 1, 42};
  const auto dict = EncDictI64(values);
  const auto ordered = EncOpDictI64(values);
  const auto singleton = EncDictI64({-42, -42});
  const PaxNativeBlock block{
      .type = ValueType::kInt64,
      .total_rows = 16,
      .subs = {{Scheme::kDict, dict.param, 7, dict.buf},
               {Scheme::kOpDict, ordered.param, 7, ordered.buf},
               {Scheme::kDict, singleton.param, 2, singleton.buf}}};
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));

  for (uint32_t row = 0; row < block.total_rows; ++row) {
    SCOPED_TRACE(row);
    const auto view = FindPaxPackedView(raw, row);
    ASSERT_TRUE(view);
    const bool single = row >= 14;
    EXPECT_EQ(view->start_row, row / 7 * 7);
    EXPECT_EQ(view->row_count, single ? 2U : 7U);
    EXPECT_EQ(view->base, 0);
    EXPECT_FALSE(view->msb_first);
    EXPECT_FALSE(view->fastlanes);
    ASSERT_EQ(view->bits, single ? 0 : 3);
    ASSERT_EQ(view->deltas.size(), single ? 0U : 3U);
    ASSERT_EQ(view->dictionary.size(), single ? 8U : 40U);
    ASSERT_GE(view->deltas.data(), raw.data());
    ASSERT_EQ(view->deltas.data() + view->deltas.size(),
              view->dictionary.data());
    ASSERT_LE(view->dictionary.data() + view->dictionary.size(),
              raw.data() + raw.size());
    const auto code =
        fastlanes::UnpackOneLeBits(view->deltas.data(), view->deltas.size(),
                                   view->bits, row - view->start_row);
    ASSERT_LT(code, view->dictionary.size() / 8);
    const auto* entry =
        reinterpret_cast<const char*>(view->dictionary.data() + code * 8);
    EXPECT_EQ(static_cast<int64_t>(ReadLE64(entry)),
              single ? -42 : values[row % 7]);
  }
}

TEST(PaxChunkCodecsTest,
     PackedViewRejectsInvalidHeadersWidthsAndPayloadLengths) {
  using namespace pax_detail;
  const auto woven = EncBitWeaveI64({0, 7});
  PaxNativeBlock block{
      .type = ValueType::kInt64,
      .total_rows = 3,
      .subs = {{Scheme::kConst, 0, 1, EncConstI64(42).buf},
               {Scheme::kBitWeave, woven.param, 2, woven.buf}}};
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));
  ASSERT_TRUE(FindPaxPackedView(raw, 0));

  for (size_t n = 0; n < raw.size(); ++n)
    EXPECT_FALSE(FindPaxPackedView(std::span(raw).first(n), 0));
  raw.push_back(0);
  EXPECT_FALSE(FindPaxPackedView(raw, 0));
  auto rejects = [&] {
    ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));
    EXPECT_FALSE(FindPaxPackedView(raw, 0));
    EXPECT_FALSE(FindPaxPackedView(raw, 2));
  };
  block.type = ValueType::kDouble;
  rejects();
  block.type = ValueType::kInt64;
  ++block.total_rows;
  rejects();
  --block.total_rows;
  auto& sub = block.subs.back();
  sub.param = 2;
  rejects();
  sub.param = 65;
  sub.bytes[8] = 65;
  rejects();
  sub.param = 0;
  sub.bytes[8] = 0;
  rejects();
  sub = {Scheme::kForBp, 0, 2, std::vector<char>(8)};
  rejects();
  sub = {Scheme::kForBp, 65, 2, std::vector<char>(25)};
  rejects();
  sub = {Scheme::kForBp, 16, 2, std::vector<char>(11)};
  rejects();
  sub = {Scheme::kForBp, 16, 2, std::vector<char>(13)};
  rejects();
  sub = {Scheme::kPlain, 0, 2, std::vector<char>(15)};
  rejects();
  sub = {Scheme::kConst, 0, 2, std::vector<char>(7)};
  rejects();
  const auto dict = EncDictI64({3, -4});
  sub = {Scheme::kDict, 0, 2, dict.buf};
  rejects();
  sub.param = 3;
  rejects();
  sub.param = dict.param;
  sub.bytes.pop_back();
  rejects();
  sub = {Scheme::kOpDict, dict.param, 2, dict.buf};
  sub.bytes.push_back(0);
  rejects();
  sub.bytes.pop_back();
  sub.bytes[1] = 0;
  rejects();
}

TEST(PaxChunkCodecsTest, ForBpRandomAccessHandlesTheLastOffset) {
  using namespace pax_detail;
  std::vector<char> region;
  AppendLE64(region, static_cast<uint64_t>(-20));
  for (size_t i = 0; i < 6; ++i) {
    region.push_back(static_cast<char>(0x80));
    region.push_back(static_cast<char>(0x01));
  }
  const char* end = region.data() + region.size();
  for (uint32_t i : {0U, 5U}) {
    EXPECT_EQ(Int64RegionAt(region.data(), Scheme::kForBp, 16, 6, i, end), 364);
  }
  EXPECT_EQ(Int64RegionAt(region.data(), Scheme::kForBp, 16, 6, 5, end - 1), 0);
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

TEST(PaxChunkCodecsTest,
     NumericDictionaryRejectsUnusedCodeInFullAndPointReads) {
  using namespace pax_detail;
  const std::vector<int64_t> values{0, -1, 42, 0, 42, -1, 42, 0};
  const std::array<uint32_t, 1> point{7};
  for (const auto scheme : {Scheme::kDict, Scheme::kOpDict, Scheme::kAlp}) {
    SCOPED_TRACE(static_cast<unsigned>(scheme));
    const bool alp = scheme == Scheme::kAlp;
    const auto encoded =
        scheme == Scheme::kOpDict ? EncOpDictI64(values) : EncDictI64(values);
    ASSERT_EQ(encoded.param, 3U);
    std::vector<char> payload;
    if (alp) payload = {0, static_cast<char>(Scheme::kDict), 0, 0};
    const size_t header = payload.size();
    payload.insert(payload.end(), encoded.buf.begin(), encoded.buf.end());
    PaxNativeBlock block{
        .type = alp ? ValueType::kDouble : ValueType::kInt64,
        .total_rows = 8,
        .subs = {{scheme, alp ? 0U : encoded.param, 8, payload}}};
    auto& data = block.subs[0].bytes;
    std::array<int64_t, 8> out{};
    std::vector<uint8_t> raw;
    ASSERT_TRUE(DecodePaxNativeNumericBlock(block, 8, out.data()));
    ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));
    uint64_t points = 0;
    ASSERT_TRUE(
        GatherPaxNativeNumericBytes(raw, 8, point, out.data(), &points));
    ASSERT_EQ(points, 1U);
    EXPECT_EQ(out[0], 0);

    // In LSB-first LE, bits 6..7 of the second code byte are row 7. Three is
    // representable, but there are only three dictionary entries.
    data[header + 3] |= static_cast<char>(0xC0U);
    ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));

    EXPECT_FALSE(DecodePaxNativeNumericBlock(block, 8, out.data()));
    EXPECT_FALSE(DecodePaxNativeNumericBytes(raw, 8, out.data()));
    EXPECT_FALSE(GatherPaxNativeNumericBytes(raw, 8, point, out.data()));
  }
}

TEST(PaxChunkCodecsTest, VarcharDictionaryRejectsUnusedCodeEvenForNullPayload) {
  using namespace pax_detail;
  const auto encoded = EncOpDictStr({"", "b", "a", ""});
  ASSERT_EQ(encoded.param, 3U);
  const uint8_t nulls[] = {0, 0, 0, 1};
  const std::array<uint32_t, 1> point{3};
  PaxNativeBlock block{.type = ValueType::kVarChar,
                       .total_rows = 4,
                       .subs = {{Scheme::kOpDict, 3, 4, encoded.buf}}};
  std::vector<uint8_t> raw, bytes;
  std::vector<uint32_t> ends;
  ASSERT_TRUE(DecodePaxNativeVarcharBlock(block, nulls, 4, &bytes, &ends));

  // In LSB-first LE, bits 6..7 of the code byte are row 3 (the NULL row).
  block.subs[0].bytes[2] |= static_cast<char>(0xC0U);
  ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));

  EXPECT_FALSE(DecodePaxNativeVarcharBlock(block, nulls, 4, &bytes, &ends));
  EXPECT_FALSE(
      DecodePaxNativeVarcharBytes(raw, nulls, 4, &bytes, &ends, false, point));
}

TEST(PaxChunkCodecsTest, C3PredPushdownRleForBpDictAlpAndFsstEmpty) {
  using namespace pax_detail;

  // C3: kConst and kRle evaluate once per const/run.
  const auto c_enc = EncConstI64(42);
  std::vector<uint8_t> match;
  uint64_t units = 0;
  ASSERT_TRUE(EvalPaxSubRegionIntPred(c_enc.buf.data(), c_enc.buf.size(),
                                      Scheme::kConst, 0, 8, false,
                                      PaxPredOp::kEq, 42, &match, &units));
  EXPECT_EQ(units, 1U);
  EXPECT_EQ(match, (std::vector<uint8_t>(8, 1)));

  const auto r_enc = EncRleI64({10, 10, 10, 20, 20, 30, 30, 30});
  ASSERT_TRUE(EvalPaxSubRegionIntPred(r_enc.buf.data(), r_enc.buf.size(),
                                      Scheme::kRle, r_enc.param, 8, false,
                                      PaxPredOp::kGe, 20, &match, &units));
  EXPECT_EQ(units, 3U);
  EXPECT_EQ(match, (std::vector<uint8_t>{0, 0, 0, 1, 1, 1, 1, 1}));

  // C3: kForBp Int128 overflow-free short-circuit (wraps at INT64_MAX -> falls
  // back to exact modular per-row check; non-wrapping range short-circuits in 1
  // unit).
  const auto f_wrap = EncForBp(
      {INT64_MAX - 5, INT64_MAX - 3, INT64_MAX, INT64_MAX - 1, INT64_MAX - 2});
  ASSERT_EQ(f_wrap.scheme, Scheme::kForBp);
  ASSERT_TRUE(EvalPaxSubRegionIntPred(
      f_wrap.buf.data(), f_wrap.buf.size(), Scheme::kForBp, f_wrap.param, 5,
      false, PaxPredOp::kGe, INT64_MAX - 10, &match, &units));
  EXPECT_EQ(units, 5U);
  EXPECT_EQ(match, (std::vector<uint8_t>(5, 1)));
  ASSERT_TRUE(EvalPaxSubRegionIntPred(
      f_wrap.buf.data(), f_wrap.buf.size(), Scheme::kForBp, f_wrap.param, 5,
      false, PaxPredOp::kEq, INT64_MAX - 1, &match, &units));
  EXPECT_EQ(match, (std::vector<uint8_t>{0, 0, 0, 1, 0}));

  const auto f_enc = EncForBp({1000, 1002, 1005, 1001, 1004});
  ASSERT_EQ(f_enc.scheme, Scheme::kForBp);
  ASSERT_EQ(f_enc.param, 3U);
  ASSERT_TRUE(EvalPaxSubRegionIntPred(f_enc.buf.data(), f_enc.buf.size(),
                                      Scheme::kForBp, f_enc.param, 5, false,
                                      PaxPredOp::kGe, 500, &match, &units));
  EXPECT_EQ(units, 1U);
  EXPECT_EQ(match, (std::vector<uint8_t>(5, 1)));
  // Tight bit-exact upper bound: base=1000, bw=3 => hi=1007 < 1008.
  ASSERT_TRUE(EvalPaxSubRegionIntPred(f_enc.buf.data(), f_enc.buf.size(),
                                      Scheme::kForBp, f_enc.param, 5, false,
                                      PaxPredOp::kGe, 1008, &match, &units));
  EXPECT_EQ(units, 1U);
  EXPECT_EQ(match, (std::vector<uint8_t>(5, 0)));
  ASSERT_TRUE(EvalPaxSubRegionIntPred(f_enc.buf.data(), f_enc.buf.size(),
                                      Scheme::kForBp, f_enc.param, 5, false,
                                      PaxPredOp::kEq, 1001, &match, &units));
  EXPECT_EQ(match, (std::vector<uint8_t>{0, 0, 0, 1, 0}));

  // C3: kDict / kOpDict reject out-of-range codes.
  auto d_enc = EncDictI64({0, -1, 42, 0, 42, -1, 42, 0});
  ASSERT_TRUE(EvalPaxSubRegionIntPred(d_enc.buf.data(), d_enc.buf.size(),
                                      Scheme::kDict, d_enc.param, 8, false,
                                      PaxPredOp::kGt, 0, &match, &units));
  EXPECT_EQ(units, 3U);
  EXPECT_EQ(match, (std::vector<uint8_t>{0, 0, 1, 0, 1, 0, 1, 0}));
  d_enc.buf[3] |= 3;  // code 3 >= ncodes (3)
  EXPECT_FALSE(EvalPaxSubRegionIntPred(d_enc.buf.data(), d_enc.buf.size(),
                                       Scheme::kDict, d_enc.param, 8, false,
                                       PaxPredOp::kGt, 0, &match));

  // C3: kAlp binary64 predicate re-evaluates exception patches (incl. NaN).
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const std::vector<double> dvals{1.5, 2.5, nan, -0.0, 1.5, 999.25};
  std::vector<uint64_t> dbits(dvals.size());
  for (size_t i = 0; i < dvals.size(); ++i) {
    dbits[i] = std::bit_cast<uint64_t>(dvals[i]);
  }
  const auto a_enc = EncAlpF64(dbits);
  ASSERT_EQ(a_enc.scheme, Scheme::kAlp);
  uint32_t exc = 0;
  ASSERT_TRUE(EvalPaxSubRegionAlpDoublePred(a_enc.buf.data(), a_enc.buf.size(),
                                            static_cast<uint32_t>(dvals.size()),
                                            PaxPredOp::kEq, 0.0, &match, &exc));
  EXPECT_EQ(match, (std::vector<uint8_t>{0, 0, 0, 1, 0, 0}));
  ASSERT_TRUE(EvalPaxSubRegionAlpDoublePred(a_enc.buf.data(), a_enc.buf.size(),
                                            static_cast<uint32_t>(dvals.size()),
                                            PaxPredOp::kNe, 1.5, &match, &exc));
  EXPECT_EQ(match, (std::vector<uint8_t>{0, 1, 1, 1, 0, 1}));

  // C3: kFsst empty-only check rejects non-FSST schemes and finds empty rows.
  std::vector<uint8_t> empty_flags;
  EXPECT_FALSE(EvalPaxSubRegionEmptyVarchar(c_enc.buf.data(), c_enc.buf.size(),
                                            Scheme::kConst, 1, &empty_flags));
  const std::vector<std::string> strs{
      "", "alpha_beta_gamma_1", "", "alpha_beta_gamma_2", "alpha_beta_gamma_1"};
  std::vector<uint8_t> vbytes;
  std::vector<uint32_t> vends;
  std::vector<uint8_t> vnulls(strs.size(), 0);
  for (const auto& s : strs) {
    vbytes.insert(vbytes.end(), s.begin(), s.end());
    vends.push_back(static_cast<uint32_t>(vbytes.size()));
  }
  const auto vblk = EncodePaxNativeVarcharBlock(
      vbytes, vends, vnulls, static_cast<uint32_t>(strs.size()));
  for (const auto& sub : vblk.subs) {
    if (sub.scheme == Scheme::kFsst) {
      ASSERT_TRUE(EvalPaxSubRegionEmptyVarchar(sub.bytes.data(),
                                               sub.bytes.size(), sub.scheme,
                                               sub.row_count, &empty_flags));
      ASSERT_EQ(empty_flags.size(), sub.row_count);
      EXPECT_EQ(empty_flags[0], 1U);
      EXPECT_EQ(empty_flags[1], 0U);
      EXPECT_EQ(empty_flags[2], 1U);
    }
  }
}

TEST(PaxChunkCodecsTest, C4DictFunctor16C5AllVisibleAndC7Remap) {
  using namespace pax_detail;

  // C4: <= 16-entry dict LUT; unreferenced error entry never fires.
  // Build a 3-entry dict where entry 2 is unreferenced and flagged as error.
  std::vector<char> d3;
  AppendBE16(d3, 3);
  std::vector<uint64_t> codes(20, 0);
  codes[1] = 1;
  codes[17] = 1;
  AppendPackLeBits(d3, codes, 2);
  AppendLE64(d3, 10);
  AppendLE64(d3, 20);
  AppendLE64(d3, 30);
  const std::array<uint8_t, 3> ev{7, 9, 99};
  const std::array<uint8_t, 3> ee{0, 0, 1};
  std::array<uint8_t, 20> ov{};
  std::array<uint8_t, 20> oe{};
  ASSERT_TRUE(ApplyPaxDictFunctor16(d3.data(), d3.size(), 20, ev, ee, ov.data(),
                                    oe.data()));
  for (size_t i = 0; i < 20; ++i) {
    EXPECT_EQ(ov[i], (i == 1 || i == 17) ? 9U : 7U);
    EXPECT_EQ(oe[i], 0U);
  }
  // Out-of-range code 3 fails closed.
  d3[2] |= static_cast<char>(0xC0U);
  EXPECT_FALSE(ApplyPaxDictFunctor16(d3.data(), d3.size(), 20, ev, ee,
                                     ov.data(), oe.data()));

  // C5: AllVisible=false or pred_holds_all=false rejected; ALP has no int_sum.
  const auto r_enc = EncRleI64({5, 5, 5, 10, 10});
  EXPECT_FALSE(SummarizePaxSubRegionAllVisible(
      r_enc.buf.data(), r_enc.buf.size(), Scheme::kRle, r_enc.param, 5,
      ValueType::kInt64, false, false, true));
  EXPECT_FALSE(SummarizePaxSubRegionAllVisible(
      r_enc.buf.data(), r_enc.buf.size(), Scheme::kRle, r_enc.param, 5,
      ValueType::kInt64, false, true, false));
  const auto s_int = SummarizePaxSubRegionAllVisible(
      r_enc.buf.data(), r_enc.buf.size(), Scheme::kRle, r_enc.param, 5,
      ValueType::kInt64, false, true, true);
  ASSERT_TRUE(s_int.has_value());
  EXPECT_TRUE(s_int->has_exact_int_sum);
  EXPECT_EQ(s_int->int_sum, 35);
  EXPECT_EQ(s_int->int_min, 5);
  EXPECT_EQ(s_int->int_max, 10);

  const std::vector<uint64_t> dbl_bits{std::bit_cast<uint64_t>(0.1),
                                       std::bit_cast<uint64_t>(0.2),
                                       std::bit_cast<uint64_t>(0.3)};
  const auto a_enc = EncAlpF64(dbl_bits);
  const auto s_dbl = SummarizePaxSubRegionAllVisible(
      a_enc.buf.data(), a_enc.buf.size(), a_enc.scheme, a_enc.param, 3,
      ValueType::kDouble, false, true, true);
  ASSERT_TRUE(s_dbl.has_value());
  EXPECT_FALSE(s_dbl->has_exact_int_sum);
  EXPECT_TRUE(s_dbl->has_dbl_min_max);

  // C7: binary remap is injective; und:ci folding marks non-injective.
  std::vector<uint32_t> remap;
  bool injective = false;
  const std::string_view src[] = {"A", "a", "z"};
  const std::string_view dst[] = {"a", "b"};
  ASSERT_TRUE(BuildPaxDictCodeRemap(src, dst, false, &remap, &injective));
  EXPECT_TRUE(injective);
  EXPECT_EQ(remap,
            (std::vector<uint32_t>{kPaxDictCodeMiss, 0U, kPaxDictCodeMiss}));
  ASSERT_TRUE(BuildPaxDictCodeRemap(src, dst, true, &remap, &injective));
  EXPECT_FALSE(injective);
  EXPECT_EQ(remap, (std::vector<uint32_t>{0U, 0U, kPaxDictCodeMiss}));
  // Duplicate/folded colliding dst_entries must fail closed (return false).
  const std::string_view dup_dst[] = {"a", "A"};
  EXPECT_FALSE(BuildPaxDictCodeRemap(src, dup_dst, true, &remap, &injective));
  EXPECT_FALSE(injective);
}

TEST(PaxChunkCodecsTest, ForcePlainZeroIsPresenceConsistentAcrossEncode) {
  ScopedEnvVar force_plain("TINYLAMB_FORCE_PLAIN", "0");
  std::vector<int64_t> vals(64, 42);

  const PaxNativeBlock blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, {});

  ASSERT_EQ(blk.subs.size(), 1U);
  EXPECT_EQ(blk.subs[0].scheme, Scheme::kPlain);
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
  raw.push_back(kPaxNativeWireVersion);                    // version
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

TEST(PaxChunkCodecsTest, BitWeaveInvalidWidthIsRejectedWithoutShiftUb) {
  std::vector<char> reg(64, '\0');
  reg[0] = 42;
  reg[8] = 0;  // hostile w == 0
  std::array<int64_t, 4> out{};

  const int64_t fast_val =
      Int64AtBitWeave(reg.data(), 0, 4, 0, reg.data() + reg.size());
  const int64_t region_val =
      Int64RegionAt(reg.data(), PaxChunk::Scheme::kBitWeave, 0, 4, 0,
                    reg.data() + reg.size());
  const bool dec_zero =
      DecodeInt64RegionFast(reg.data(), reg.data() + reg.size(),
                            PaxChunk::Scheme::kBitWeave, 0, 4, out.data());
  reg[8] = 65;
  const bool dec_over =
      DecodeInt64RegionFast(reg.data(), reg.data() + reg.size(),
                            PaxChunk::Scheme::kBitWeave, 65, 4, out.data());
  reg[8] = 16;
  const bool dec_trunc =
      DecodeInt64RegionFast(reg.data(), reg.data() + 10,
                            PaxChunk::Scheme::kBitWeave, 16, 4, out.data());

  EXPECT_EQ(fast_val, 0);
  EXPECT_EQ(region_val, 0);
  EXPECT_FALSE(dec_zero);
  EXPECT_FALSE(dec_over);
  EXPECT_FALSE(dec_trunc);
}

TEST(PaxChunkCodecsTest, ForBpFastLanesAllWidthsAndLengthsRoundTrip) {
  using namespace pax_detail;
  auto rng = SeededTestRng<std::mt19937_64>(0xF02B905ULL);
  constexpr std::array<uint32_t, 10> kCounts = {
      1U, 2U, 7U, 31U, 32U, 33U, 1023U, 1024U, 1025U, 2048U};

  for (unsigned bw = 1U; bw <= 64U; ++bw) {
    const uint64_t mask =
        (bw == 64U) ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1ULL);
    const int64_t base = (bw == 64U) ? INT64_MIN : (INT64_MIN + 7);
    const auto base_u = static_cast<uint64_t>(base);
    for (const uint32_t n : kCounts) {
      if (n == 1U && bw > 1U) continue;
      std::vector<int64_t> vals(n);
      for (uint32_t i = 0; i < n; ++i) {
        const uint64_t d =
            (i == 0U) ? 0ULL : ((i + 1U == n) ? mask : (rng() & mask));
        vals[i] = static_cast<int64_t>(base_u + d);
      }

      const EncodedCol enc = EncForBp(vals);
      ASSERT_EQ(enc.scheme, Scheme::kForBp);
      ASSERT_EQ(enc.param, bw) << "n=" << n;
      ASSERT_EQ(enc.buf.size(), 8U + fastlanes::PackedByteSize(n, bw))
          << "bw=" << bw << " n=" << n;
      EXPECT_EQ(ReadLE64(enc.buf.data()), base_u);

      std::vector<int64_t> dec(n, 0);
      ASSERT_TRUE(
          DecodeInt64RegionFast(enc.buf.data(), enc.buf.data() + enc.buf.size(),
                                Scheme::kForBp, enc.param, n, dec.data()))
          << "bw=" << bw << " n=" << n;
      ASSERT_EQ(dec, vals) << "bw=" << bw << " n=" << n;
      EXPECT_FALSE(DecodeInt64RegionFast(
          enc.buf.data(), enc.buf.data() + enc.buf.size() - 1, Scheme::kForBp,
          enc.param, n, dec.data()));

      std::vector<uint32_t> probes = {0U, n / 2U, n - 1U};
      if (n > 1024U) {
        probes.push_back(1023U);
        probes.push_back(1024U);
      }
      std::vector<int64_t> gathered(probes.size(), 0);
      ASSERT_TRUE(GatherPaxSubRegionNumeric(enc.buf.data(), enc.buf.size(),
                                            Scheme::kForBp, enc.param, n,
                                            probes, gathered.data()));
      for (size_t k = 0; k < probes.size(); ++k) {
        ASSERT_EQ(gathered[k], vals[probes[k]])
            << "bw=" << bw << " n=" << n << " r=" << probes[k];
        ASSERT_EQ(Int64RegionAt(enc.buf.data(), Scheme::kForBp, enc.param, n,
                                probes[k], enc.buf.data() + enc.buf.size()),
                  vals[probes[k]]);
      }

      const PaxNativeBlock blk{
          .type = ValueType::kInt64,
          .total_rows = n,
          .subs = {{Scheme::kForBp, enc.param, n, enc.buf}}};
      std::vector<uint8_t> raw;
      ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw));
      EXPECT_EQ(raw[0], kPaxNativeWireVersion);
      const auto view = FindPaxPackedView(raw, n - 1U);
      if (n > PaxChunk::kRowGroupSize) {
        // Wire subregions are capped at kRowGroupSize (1024); in-memory
        // DecodePaxNativeNumericBlock still decodes multi-tile EncForBp.
        EXPECT_FALSE(view.has_value());
        EXPECT_FALSE(DecodePaxNativeNumericBytes(raw, n, dec.data()));
        std::fill(dec.begin(), dec.end(), 0);
        ASSERT_TRUE(DecodePaxNativeNumericBlock(blk, n, dec.data()));
        EXPECT_EQ(dec, vals);
      } else {
        ASSERT_TRUE(view.has_value());
        EXPECT_FALSE(view->msb_first);
        EXPECT_EQ(view->bits, bw);
        EXPECT_EQ(view->base, base);
        EXPECT_EQ(view->fastlanes, n == PaxChunk::kRowGroupSize);
        if (view->fastlanes) {
          ASSERT_EQ(view->deltas.size(), fastlanes::TileByteSize(bw));
          for (const uint32_t r : probes) {
            const uint64_t d =
                fastlanes::UnpackOneFromTile1024(view->deltas.data(), bw, r);
            EXPECT_EQ(static_cast<int64_t>(base_u + d), vals[r]);
          }
        }
      }

      if (n == 1024U || n == 1025U) {
        std::vector<uint8_t> match;
        uint64_t units = 0;
        const int64_t target = vals[n / 2U];
        ASSERT_TRUE(EvalPaxSubRegionIntPred(
            enc.buf.data(), enc.buf.size(), Scheme::kForBp, enc.param, n, false,
            PaxPredOp::kLe, target, &match, &units));
        for (uint32_t i = 0; i < n; ++i) {
          ASSERT_EQ(match[i], vals[i] <= target ? 1U : 0U)
              << "bw=" << bw << " n=" << n << " i=" << i;
        }
        ASSERT_TRUE(EvalPaxSubRegionIntPred(
            enc.buf.data(), enc.buf.size(), Scheme::kForBp, enc.param, n, true,
            PaxPredOp::kGt, target, &match, &units));
        for (uint32_t i = 0; i < n; ++i) {
          ASSERT_EQ(match[i], static_cast<uint64_t>(vals[i]) >
                                      static_cast<uint64_t>(target)
                                  ? 1U
                                  : 0U)
              << "u64 bw=" << bw << " n=" << n << " i=" << i;
        }
      }
    }
  }
}

TEST(PaxChunkCodecsTest,
     PaxNativeV2RejectsOtherWireVersionsAndUsesLeForPlainDictAndAdaptive) {
  using namespace pax_detail;
  ASSERT_EQ(kPaxNativeWireVersion, 2U);
  ASSERT_EQ(kPaxSchemeCount, 11U);

  std::vector<int64_t> vals(1024);
  for (size_t i = 0; i < vals.size(); ++i) {
    vals[i] = 5000 + static_cast<int64_t>((i * 2654435761U) & 8191U);
  }
  const PaxNativeBlock blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, {});
  ASSERT_EQ(blk.subs.size(), 1U);
  EXPECT_EQ(blk.subs[0].scheme, Scheme::kForBp);
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw));
  const auto view = FindPaxPackedView(raw, 0);
  ASSERT_TRUE(view.has_value());
  EXPECT_TRUE(view->fastlanes);
  EXPECT_FALSE(view->msb_first);

  const std::vector<uint8_t> vbytes{'x', 'y'};
  const std::vector<uint32_t> vends{1, 2};
  std::vector<uint8_t> sraw;
  ASSERT_TRUE(SerializePaxNativeBlock(
      EncodePaxNativeVarcharBlock(vbytes, vends, {}, 2), &sraw));

  PaxNativeBlock parsed;
  std::vector<int64_t> out(1024);
  const std::array<uint32_t, 1> probe{0};
  std::vector<uint8_t> sb;
  std::vector<uint32_t> se;
  for (const uint8_t bad_ver : {uint8_t{0}, uint8_t{1}, uint8_t{3}}) {
    std::vector<uint8_t> bad = raw;
    bad[0] = bad_ver;
    EXPECT_FALSE(DeserializePaxNativeBlockForTest(bad, &parsed));
    EXPECT_FALSE(DecodePaxNativeNumericBytes(bad, 1024, out.data()));
    EXPECT_FALSE(GatherPaxNativeNumericBytes(bad, 1024, probe, out.data()));
    EXPECT_FALSE(FindPaxPackedView(bad, 0).has_value());

    std::vector<uint8_t> sbad = sraw;
    sbad[0] = bad_ver;
    EXPECT_FALSE(DecodePaxNativeVarcharBytes(sbad, nullptr, 2, &sb, &se));
  }

  // Exact LE64 layout check for numeric kPlain.
  {
    ScopedEnvVar force_plain("TINYLAMB_FORCE_PLAIN", "1");
    const std::vector<int64_t> pvals{0x0102030405060708LL, INT64_MIN};
    const PaxNativeBlock pblk =
        EncodePaxNativeNumericBlock(ValueType::kInt64, false, pvals, {});
    ASSERT_EQ(pblk.subs.size(), 1U);
    ASSERT_EQ(pblk.subs[0].scheme, Scheme::kPlain);
    ASSERT_EQ(pblk.subs[0].bytes.size(), 16U);
    EXPECT_EQ(static_cast<uint8_t>(pblk.subs[0].bytes[0]), 0x08U);
    EXPECT_EQ(static_cast<uint8_t>(pblk.subs[0].bytes[7]), 0x01U);
    EXPECT_EQ(static_cast<uint8_t>(pblk.subs[0].bytes[15]), 0x80U);
  }

  // Exact LE64 entry + LSB-first LE code check for kDict (BE16 ncodes).
  const EncodedCol d = EncDictI64({0x1122334455667788LL, 1, 2, 1});
  ASSERT_EQ(d.param, 3U);
  ASSERT_EQ(d.buf.size(), 2U + 1U + 24U);
  EXPECT_EQ(static_cast<uint8_t>(d.buf[0]), 0x00U);
  EXPECT_EQ(static_cast<uint8_t>(d.buf[1]), 0x03U);
  // codes = [0, 1, 2, 1] at 2 bits LSB-first = 0 | (1<<2) | (2<<4) | (1<<6) =
  // 0x64.
  EXPECT_EQ(static_cast<uint8_t>(d.buf[2]), 0x64U);
  EXPECT_EQ(static_cast<uint8_t>(d.buf[3]), 0x88U);
  EXPECT_EQ(static_cast<uint8_t>(d.buf[10]), 0x11U);

  // kAlp with kBitWeave inner mantissas (many distinct decimal values).
  std::vector<uint64_t> abits(128);
  for (size_t i = 0; i < abits.size(); ++i) {
    abits[i] = std::bit_cast<uint64_t>(static_cast<double>(i + 100) * 0.01);
  }
  const EncodedCol alp = EncAlpF64(abits);
  ASSERT_EQ(alp.scheme, Scheme::kAlp);
  ParsedAlpHeader ah{};
  ASSERT_TRUE(ParseAlpHeader(alp.buf.data(), alp.buf.size(), 128, &ah));
  EXPECT_EQ(ah.backend, Scheme::kBitWeave);
  std::vector<int64_t> adec(128);
  ASSERT_TRUE(DecodeInt64RegionFast(alp.buf.data(),
                                    alp.buf.data() + alp.buf.size(),
                                    Scheme::kAlp, alp.param, 128, adec.data()));
  for (size_t i = 0; i < 128; ++i) {
    EXPECT_EQ(static_cast<uint64_t>(adec[i]), abits[i]);
  }
  std::vector<uint8_t> amatch;
  ASSERT_TRUE(EvalPaxSubRegionAlpDoublePred(alp.buf.data(), alp.buf.size(), 128,
                                            PaxPredOp::kGe, 1.50, &amatch));
  for (size_t i = 0; i < 128; ++i) {
    EXPECT_EQ(amatch[i], std::bit_cast<double>(abits[i]) >= 1.50 ? 1U : 0U);
  }
}

TEST(PaxChunkCodecsTest, OptFsstCompressionAndRoundTrip) {
  constexpr size_t kRows = 4096;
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
  std::vector<std::string> expected;
  std::vector<uint8_t> bytes;
  std::vector<uint32_t> ends;
  expected.reserve(kRows);
  ends.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    std::string desc = std::string("SKU-") + std::to_string(i) + ": " +
                       kPrefixes[i % 4] + kAdjs[(i * 3) % 8] + " " +
                       kNouns[(i * 5) % 8] +
                       " with extended warranty and standard packaging #" +
                       std::to_string((i * 13) % 500);
    bytes.insert(bytes.end(), desc.begin(), desc.end());
    ends.push_back(static_cast<uint32_t>(bytes.size()));
    expected.push_back(std::move(desc));
  }

  ScopedEnvVar force_fsst("TINYLAMB_FORCE_SCHEME", "FSST");

  size_t legacy_bytes = 0;
  {
    ScopedEnvVar disable_opt("TINYLAMB_DISABLE_OPTFSST", "1");
    const PaxNativeBlock legacy_blk =
        EncodePaxNativeVarcharBlock(bytes, ends, {}, kRows);
    ASSERT_FALSE(legacy_blk.subs.empty());
    legacy_bytes = legacy_blk.EncodedBytes();
  }

  const PaxNativeBlock opt_blk =
      EncodePaxNativeVarcharBlock(bytes, ends, {}, kRows);
  ASSERT_FALSE(opt_blk.subs.empty());
  const size_t opt_bytes = opt_blk.EncodedBytes();
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(opt_blk, &raw));
  std::vector<uint8_t> out_bytes;
  std::vector<uint32_t> out_ends;
  ASSERT_TRUE(
      DecodePaxNativeVarcharBytes(raw, nullptr, kRows, &out_bytes, &out_ends));
  ASSERT_EQ(out_ends.size(), kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const uint32_t b = i == 0 ? 0 : out_ends[i - 1];
    const uint32_t e = out_ends[i];
    const std::string_view got(
        reinterpret_cast<const char*>(out_bytes.data() + b), e - b);
    EXPECT_EQ(got, expected[i]);
  }
  EXPECT_LT(opt_bytes, legacy_bytes);
}

void ExpectBetweenMatchesTwoPreds(const char* region, size_t region_len,
                                  Scheme scheme, uint32_t param, uint32_t n,
                                  bool is_unsigned, int64_t lo, int64_t hi,
                                  uint64_t* eval_units_out = nullptr) {
  std::vector<uint8_t> ge_match;
  std::vector<uint8_t> le_match;
  std::vector<uint8_t> between_match;

  ASSERT_TRUE(EvalPaxSubRegionIntPred(region, region_len, scheme, param, n,
                                      is_unsigned, PaxPredOp::kGe, lo,
                                      &ge_match));
  ASSERT_TRUE(EvalPaxSubRegionIntPred(region, region_len, scheme, param, n,
                                      is_unsigned, PaxPredOp::kLe, hi,
                                      &le_match));
  ASSERT_TRUE(EvalPaxSubRegionIntBetween(region, region_len, scheme, param, n,
                                         is_unsigned, lo, hi, &between_match,
                                         eval_units_out));

  ASSERT_EQ(between_match.size(), n);
  for (uint32_t i = 0; i < n; ++i) {
    const uint8_t want = (ge_match[i] != 0U && le_match[i] != 0U) ? 1U : 0U;
    ASSERT_EQ(between_match[i], want)
        << "scheme=" << static_cast<unsigned>(scheme) << " n=" << n
        << " unsigned=" << is_unsigned << " lo=" << lo << " hi=" << hi
        << " i=" << i;
  }
}

TEST(PaxChunkCodecsTest, IntBetweenHandlesGuardsAndUnsupportedSchemes) {
  using namespace pax_detail;
  const auto c_enc = EncConstI64(10);
  std::vector<uint8_t> match(5, 1);
  uint64_t units = 99;

  EXPECT_FALSE(EvalPaxSubRegionIntBetween(c_enc.buf.data(), c_enc.buf.size(),
                                          Scheme::kConst, 0, 1, false, 0, 20,
                                          nullptr));
  EXPECT_FALSE(EvalPaxSubRegionIntBetween(nullptr, 0, Scheme::kConst, 0, 1,
                                          false, 0, 20, &match));
  ASSERT_TRUE(EvalPaxSubRegionIntBetween(nullptr, 0, Scheme::kConst, 0, 0,
                                         false, 20, 0, &match, &units));

  EXPECT_TRUE(match.empty());
  EXPECT_EQ(units, 0U);

  for (const Scheme unsupported :
       {Scheme::kPlain, Scheme::kBitWeave, Scheme::kDeltaFp, Scheme::kFsst,
        Scheme::kAlp, Scheme::kChimp128}) {
    const std::array<char, 64> buf{};
    EXPECT_FALSE(EvalPaxSubRegionIntBetween(buf.data(), buf.size(), unsupported,
                                            0, 4, false, 0, 10, &match));
    EXPECT_FALSE(EvalPaxSubRegionIntBetween(buf.data(), buf.size(), unsupported,
                                            0, 4, false, 10, 0, &match));
  }
}

TEST(PaxChunkCodecsTest, IntBetweenConstAndRleMatchTwoPredsAndEdgeBounds) {
  using namespace pax_detail;
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  uint64_t units = 0;

  const auto c_enc = EncConstI64(-42);
  for (const auto [lo, hi] :
       std::vector<std::pair<int64_t, int64_t>>{{-42, -42},
                                                {-50, -40},
                                                {-41, 0},
                                                {-100, -43},
                                                {10, -10},
                                                {kMin, kMax}}) {
    ExpectBetweenMatchesTwoPreds(c_enc.buf.data(), c_enc.buf.size(),
                                 Scheme::kConst, 0, 13, false, lo, hi, &units);
    EXPECT_EQ(units, 1U);
  }
  ExpectBetweenMatchesTwoPreds(c_enc.buf.data(), c_enc.buf.size(),
                               Scheme::kConst, 0, 13, true,
                               static_cast<int64_t>(UINT64_MAX - 100),
                               static_cast<int64_t>(UINT64_MAX), &units);
  EXPECT_EQ(units, 1U);
  std::vector<uint8_t> match;
  EXPECT_FALSE(EvalPaxSubRegionIntBetween(c_enc.buf.data(), 7, Scheme::kConst,
                                          0, 4, false, 10, 0, &match));

  const std::vector<int64_t> rle_vals{kMin, kMin, kMin, -5,   -5,   0, 0, 0,
                                      0,    12,   12,   kMax, kMax, 3, 3, 3};
  const auto r_enc = EncRleI64(rle_vals);
  for (const bool is_unsigned : {false, true}) {
    const std::vector<std::pair<int64_t, int64_t>> bounds =
        is_unsigned
            ? std::vector<std::pair<int64_t, int64_t>>{
                  {0, 12},
                  {0, -1},
                  {kMin, -1},
                  {kMax, kMax},
                  {10, 5},
                  {-1, 0},
              }
            : std::vector<std::pair<int64_t, int64_t>>{
                  {kMin, kMax},
                  {kMin, kMin},
                  {kMax, kMax},
                  {-5, 12},
                  {0, 0},
                  {12, -5},
                  {kMax, kMin},
              };
    for (const auto [lo, hi] : bounds) {
      ExpectBetweenMatchesTwoPreds(
          r_enc.buf.data(), r_enc.buf.size(), Scheme::kRle, r_enc.param,
          static_cast<uint32_t>(rle_vals.size()), is_unsigned, lo, hi, &units);
      const bool empty =
          is_unsigned ? static_cast<uint64_t>(lo) > static_cast<uint64_t>(hi)
                      : lo > hi;
      EXPECT_EQ(units, empty ? 1U : static_cast<uint64_t>(r_enc.param));
    }
  }

  auto bad_rle = r_enc.buf;
  bad_rle.back() = 0;
  EXPECT_FALSE(EvalPaxSubRegionIntBetween(
      bad_rle.data(), bad_rle.size(), Scheme::kRle, r_enc.param,
      static_cast<uint32_t>(rle_vals.size()), false, 10, 0, &match));
}

TEST(PaxChunkCodecsTest, IntBetweenForBpCoversWidthsNegBaseWrapAndBounds) {
  using namespace pax_detail;
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  auto rng = SeededTestRng<std::mt19937_64>(0xBE7EE401ULL);
  std::vector<uint8_t> match;
  uint64_t units = 0;

  const std::array<char, 16> zero_bp{};
  EXPECT_FALSE(EvalPaxSubRegionIntBetween(zero_bp.data(), zero_bp.size(),
                                          Scheme::kForBp, 0, 4, false, 0, 10,
                                          &match));
  EXPECT_FALSE(EvalPaxSubRegionIntBetween(zero_bp.data(), zero_bp.size(),
                                          Scheme::kForBp, 65, 4, false, 0, 10,
                                          &match));

  constexpr std::array<unsigned, 6> kWidths = {1U, 7U, 8U, 16U, 32U, 64U};
  constexpr std::array<uint32_t, 5> kCounts = {1U, 7U, 63U, 1024U, 1025U};
  for (const unsigned bw : kWidths) {
    const uint64_t mask =
        bw == 64U ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1ULL);
    const std::vector<int64_t> bases =
        bw == 64U ? std::vector<int64_t>{kMin, 0}
                  : std::vector<int64_t>{-500, 1000, kMax - 2};
    for (const int64_t base : bases) {
      const auto base_u = static_cast<uint64_t>(base);
      for (const uint32_t n : kCounts) {
        if (n == 1U && bw > 1U) continue;
        std::vector<int64_t> vals(n);
        std::vector<uint64_t> deltas(n);
        for (uint32_t i = 0; i < n; ++i) {
          const uint64_t d =
              i == 0U ? 0ULL : (i + 1U == n ? mask : (rng() & mask));
          deltas[i] = d;
          vals[i] = static_cast<int64_t>(base_u + d);
        }
        EncodedCol enc;
        if (base == kMax - 2 && bw < 64U) {
          enc.scheme = Scheme::kForBp;
          enc.param = bw;
          AppendLE64(enc.buf, base_u);
          const uint32_t ft = n / fastlanes::kTileSize;
          const size_t tb = fastlanes::TileByteSize(bw);
          const size_t payload = fastlanes::PackedByteSize(n, bw);
          auto* dst = reinterpret_cast<uint8_t*>(BufTail(enc.buf, payload));
          for (uint32_t t = 0; t < ft; ++t) {
            fastlanes::PackTile1024U64(
                deltas.data() + (t * fastlanes::kTileSize), bw,
                dst + (static_cast<size_t>(t) * tb));
          }
          const uint32_t tr = ft * fastlanes::kTileSize;
          if (n > tr) {
            fastlanes::PackLeBitsU64(deltas.data() + tr, n - tr, bw,
                                     dst + (static_cast<size_t>(ft) * tb));
          }
        } else {
          enc = EncForBp(vals);
        }
        ASSERT_EQ(enc.scheme, Scheme::kForBp);
        ASSERT_EQ(enc.param, bw);

        const int64_t v_mid = vals[n / 2U];
        const int64_t v_hi = vals[n - 1U];
        for (const bool is_unsigned : {false, true}) {
          const std::vector<std::pair<int64_t, int64_t>> bounds = {
              {kMin, kMax},
              {0, -1},
              {base, v_hi},
              {v_mid, v_mid},
              {v_hi, base},
              {static_cast<int64_t>(base_u - 10ULL),
               static_cast<int64_t>(base_u - 1ULL)},
              {base, static_cast<int64_t>(base_u + (mask >> 1U))},
          };
          for (const auto [lo, hi] : bounds) {
            ExpectBetweenMatchesTwoPreds(enc.buf.data(), enc.buf.size(),
                                         Scheme::kForBp, enc.param, n,
                                         is_unsigned, lo, hi, &units);
          }
        }

        if (base == -500 && bw == 7U && n == 63U) {
          ExpectBetweenMatchesTwoPreds(enc.buf.data(), enc.buf.size(),
                                       Scheme::kForBp, enc.param, n, false,
                                       -600, -501, &units);
          EXPECT_EQ(units, 1U);
          ExpectBetweenMatchesTwoPreds(enc.buf.data(), enc.buf.size(),
                                       Scheme::kForBp, enc.param, n, false,
                                       -372, -300, &units);
          EXPECT_EQ(units, 1U);
          ExpectBetweenMatchesTwoPreds(enc.buf.data(), enc.buf.size(),
                                       Scheme::kForBp, enc.param, n, false,
                                       -500, -373, &units);
          EXPECT_EQ(units, 1U);
          ExpectBetweenMatchesTwoPreds(enc.buf.data(), enc.buf.size(),
                                       Scheme::kForBp, enc.param, n, false,
                                       -400, -450, &units);
          EXPECT_EQ(units, 1U);
          ExpectBetweenMatchesTwoPreds(enc.buf.data(), enc.buf.size(),
                                       Scheme::kForBp, enc.param, n, false,
                                       kMin, kMax, &units);
          EXPECT_EQ(units, 1U);
          ExpectBetweenMatchesTwoPreds(enc.buf.data(), enc.buf.size(),
                                       Scheme::kForBp, enc.param, n, true, 0,
                                       -1, &units);
          EXPECT_EQ(units, 1U);
          EXPECT_FALSE(EvalPaxSubRegionIntBetween(
              enc.buf.data(), enc.buf.size() - 1, Scheme::kForBp, enc.param, n,
              false, 10, 0, &match));
        }
      }
    }
  }
}

TEST(PaxChunkCodecsTest, IntBetweenDictAndOpDictCoverSimdLargeAndCorrupt) {
  using namespace pax_detail;
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  uint64_t units = 0;

  const auto make_pattern = [](uint32_t n, int64_t distinct_count) {
    std::vector<int64_t> vals(n);
    for (uint32_t i = 0; i < n; ++i) {
      const int64_t k = static_cast<int64_t>(i % distinct_count);
      if (distinct_count >= 3 && k == 0) {
        vals[i] = kMin;
      } else if (distinct_count >= 3 && k == 1) {
        vals[i] = kMax;
      } else {
        vals[i] = (k * 10) - 40;
      }
    }
    return vals;
  };

  for (const auto scheme : {Scheme::kDict, Scheme::kOpDict}) {
    for (const auto [n, distinct] :
         std::vector<std::pair<uint32_t, int64_t>>{{15U, 1},
                                                   {16U, 3},
                                                   {17U, 12},
                                                   {65U, 16},
                                                   {65U, 25},
                                                   {1025U, 12},
                                                   {1025U, 25}}) {
      const std::vector<int64_t> vals = make_pattern(n, distinct);
      const EncodedCol enc =
          scheme == Scheme::kOpDict ? EncOpDictI64(vals) : EncDictI64(vals);
      ASSERT_EQ(enc.scheme, scheme);
      for (const bool is_unsigned : {false, true}) {
        const std::vector<std::pair<int64_t, int64_t>> bounds = {
            {kMin, kMax}, {0, -1}, {-1000, -500}, {500, 1000},
            {-20, 40},    {0, 0},  {40, -20},     {-1, 0},
        };
        for (const auto [lo, hi] : bounds) {
          ExpectBetweenMatchesTwoPreds(enc.buf.data(), enc.buf.size(), scheme,
                                       enc.param, n, is_unsigned, lo, hi,
                                       &units);
        }
      }
    }

    auto bad_small = EncDictI64({0, -1, 42, 0, 42, -1, 42, 0});
    bad_small.buf[3] |= 3;
    std::vector<uint8_t> match;
    EXPECT_FALSE(EvalPaxSubRegionIntBetween(
        bad_small.buf.data(), bad_small.buf.size(), scheme, bad_small.param, 8,
        false, 0, 10, &match));
    EXPECT_FALSE(EvalPaxSubRegionIntBetween(
        bad_small.buf.data(), bad_small.buf.size(), scheme, bad_small.param, 8,
        false, 10, 0, &match));

    // >16 entries (17 entries => 5-bit codes): code 17 is representable but
    // out of range and must fail closed on all-match, none-match, and lo > hi.
    std::vector<int64_t> vals17(32);
    for (size_t i = 0; i < vals17.size(); ++i) {
      vals17[i] = static_cast<int64_t>(i % 17U) * 10;
    }
    auto bad_large =
        scheme == Scheme::kOpDict ? EncOpDictI64(vals17) : EncDictI64(vals17);
    ASSERT_EQ(bad_large.param, 17U);
    bad_large.buf[2] = static_cast<char>(17U);
    EXPECT_FALSE(EvalPaxSubRegionIntBetween(
        bad_large.buf.data(), bad_large.buf.size(), scheme, bad_large.param, 32,
        false, kMin, kMax, &match));
    EXPECT_FALSE(EvalPaxSubRegionIntBetween(
        bad_large.buf.data(), bad_large.buf.size(), scheme, bad_large.param, 32,
        false, 999, 1000, &match));
    EXPECT_FALSE(EvalPaxSubRegionIntBetween(
        bad_large.buf.data(), bad_large.buf.size(), scheme, bad_large.param, 32,
        false, 10, 0, &match));
  }
}

TEST(PaxChunkCodecsTest, IntBetweenSubRegionSliceRespectsNullMask) {
  using namespace pax_detail;
  const std::vector<int64_t> vals{1, 5, 10, 15, 20, 25, 30, 35, 40};
  const auto enc = EncForBp(vals);
  constexpr uint32_t kOverlapBegin = 2;
  constexpr uint32_t kOverlapEnd = 8;
  constexpr uint32_t kTake = kOverlapEnd - kOverlapBegin;
  std::array<uint8_t, kTake> nulls{0, 1, 0, 1, 0, 0};
  std::vector<uint8_t> sub_match;
  std::array<uint8_t, kTake> out_mask{};

  ASSERT_TRUE(EvalPaxSubRegionIntBetween(
      enc.buf.data(), enc.buf.size(), enc.scheme, enc.param,
      static_cast<uint32_t>(vals.size()), false, 10, 30, &sub_match));
  for (uint32_t r = 0; r < kTake; ++r) {
    out_mask[r] =
        (nulls[r] == 0U && sub_match[kOverlapBegin + r] != 0U) ? 1U : 0U;
  }

  EXPECT_EQ(out_mask, (std::array<uint8_t, kTake>{1, 0, 1, 0, 1, 0}));
}

}  // namespace
}  // namespace tinylamb
