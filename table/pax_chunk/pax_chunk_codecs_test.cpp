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

#include "common/test_util.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {
namespace {

using Scheme = PaxChunk::Scheme;

TEST(PaxChunkCodecsTest, PackedViewBorrowsTheContainingNumericSubregion) {
  using namespace pax_detail;
  const auto bytes = EncForBA({-42, 0, 100000});
  const auto woven = EncBitWeaveI64({-7, -2, -5, 0, -6});
  const auto runs = EncRleI64({9, 9});
  std::vector<char> plain;
  AppendBE64(plain, UINT64_MAX);
  AppendBE64(plain, 13);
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
    EXPECT_EQ(view->bits, row < 2 ? 0 : row < 5 ? 24 : row < 12 ? 3 : 64);
    EXPECT_EQ(view->msb_first, row >= 7);
    EXPECT_TRUE(view->dictionary.empty());
    ASSERT_GE(view->deltas.data(), raw.data());
    ASSERT_LE(view->deltas.data() + view->deltas.size(),
              raw.data() + raw.size());
    const auto* data = reinterpret_cast<const char*>(view->deltas.data());
    const auto index = row - view->start_row;
    const auto delta = view->msb_first
                           ? UnpackBitAt(data, index * view->bits, view->bits)
                           : ReadForByteOffset(data + index * (view->bits / 8),
                                               view->bits / 8, false);
    EXPECT_EQ(static_cast<int64_t>(static_cast<uint64_t>(view->base) + delta),
              expected[row]);
  }
  EXPECT_FALSE(FindPaxPackedView(raw, block.total_rows));
  EXPECT_FALSE(FindPaxPackedView(raw, UINT32_MAX));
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
    EXPECT_TRUE(view->msb_first);
    ASSERT_EQ(view->bits, single ? 0 : 3);
    ASSERT_EQ(view->deltas.size(), single ? 0U : 3U);
    ASSERT_EQ(view->dictionary.size(), single ? 8U : 40U);
    ASSERT_GE(view->deltas.data(), raw.data());
    ASSERT_EQ(view->deltas.data() + view->deltas.size(),
              view->dictionary.data());
    ASSERT_LE(view->dictionary.data() + view->dictionary.size(),
              raw.data() + raw.size());
    const auto code =
        UnpackBitAt(reinterpret_cast<const char*>(view->deltas.data()),
                    (row - view->start_row) * view->bits, view->bits);
    ASSERT_LT(code, view->dictionary.size() / 8);
    const auto* entry =
        reinterpret_cast<const char*>(view->dictionary.data() + code * 8);
    EXPECT_EQ(static_cast<int64_t>(ReadBE64(entry)),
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
  sub = {Scheme::kForBp, 9, 2, std::vector<char>(26)};
  rejects();
  sub = {Scheme::kForBp, 2, 2, std::vector<char>(11)};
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

    // The last two bits in the second code byte are row 7. Three is
    // representable, but there are only three dictionary entries.
    data[header + 3] |= 3;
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

  block.subs[0].bytes[2] |= 3;
  ASSERT_TRUE(SerializePaxNativeBlock(block, &raw));

  EXPECT_FALSE(DecodePaxNativeVarcharBlock(block, nulls, 4, &bytes, &ends));
  EXPECT_FALSE(
      DecodePaxNativeVarcharBytes(raw, nulls, 4, &bytes, &ends, false, point));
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

}  // namespace
}  // namespace tinylamb
