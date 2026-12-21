/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/row_block_codec.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <numbers>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/spill/spill_store.hpp"

namespace tinylamb {
namespace {

Status CursorDecodeAll(std::string_view frame, std::vector<Row>* out,
                       RowDecodeLimits limits = {}) {
  RowBlockCursor cursor;
  RETURN_IF_FAIL(cursor.Open(frame));
  std::vector<Row> decoded;
  while (true) {
    Row row;
    ASSIGN_OR_RETURN(bool, has, cursor.Next(row, limits));
    if (!has) {
      for (Row& r : decoded) {
        out->push_back(std::move(r));
      }
      return Status::kSuccess;
    }
    decoded.push_back(std::move(row));
  }
}

TEST(RowBlockCodecTest, CursorReusesOutputAndChecksFrameBoundaries) {
  std::vector<Row> rows{Row{Value(4), Value("stored")},
                        Row{Value(), Value("other")}};
  std::string block;
  ASSERT_EQ(EncodeRowBlock(rows, &block), Status::kSuccess);
  Row out;
  RowBlockCursor cursor;

  ASSERT_EQ(cursor.Open(block), Status::kSuccess);
  ASSERT_TRUE(cursor.Next(out).Value());
  EXPECT_EQ(out, rows[0]);
  const auto* storage = out.values_.data();
  ASSERT_TRUE(cursor.Next(out).Value());
  EXPECT_EQ(out, rows[1]);
  EXPECT_EQ(storage, out.values_.data());
  EXPECT_FALSE(cursor.Next(out).Value());

  EXPECT_EQ(cursor.Open(std::string_view(block).substr(0, block.size() - 1)),
            Status::kCorrupt);
  ASSERT_EQ(cursor.Open(block), Status::kSuccess);
  EXPECT_EQ(cursor.Next(out, {.max_memory_bytes = 1}).GetStatus(),
            Status::kMemoryLimitExceeded);
  ASSERT_TRUE(cursor.Next(out).Value());
  EXPECT_EQ(out, rows[0]);

  // The length is valid but the header underreports the number of rows.
  uint32_t one = 1;
  std::memcpy(block.data(), &one, sizeof(one));
  ASSERT_EQ(cursor.Open(block), Status::kSuccess);
  EXPECT_EQ(cursor.Next(out).GetStatus(), Status::kCorrupt);
}

TEST(RowBlockCodecTest, RoundTripsAllValueVariantsIncludingLargeStrings) {
  const std::string huge(80000, 'Z');  // > 64 KiB (exceeds Encoder 16-bit max)
  std::vector<Row> rows;
  Value tagged_null;
  ASSERT_TRUE(tagged_null.SetCollation(2));
  rows.push_back(
      Row({tagged_null, Value(int64_t{-42}), Value(std::string(huge)),
           Value(std::numbers::pi), Value::DateFromDays(19724)}));
  rows.push_back(
      Row({Value(int64_t{7}).WithUnsigned(), Value("AbC").WithCollation(2),
           Value("1 day").WithInterval(),
           Value::Array({Value(int64_t{10}), Value(), Value(int64_t{20})},
                        "INT64")}));

  std::string encoded;
  ASSERT_EQ(EncodeRowBlock(rows, &encoded), Status::kSuccess);

  std::vector<Row> decoded;
  ASSERT_EQ(CursorDecodeAll(encoded, &decoded), Status::kSuccess);
  ASSERT_EQ(decoded.size(), rows.size());
  EXPECT_EQ(decoded[0], rows[0]);
  EXPECT_EQ(decoded[0][0].Collation(), 2);
  EXPECT_EQ(decoded[1], rows[1]);
  EXPECT_EQ(decoded[1][0].Collation(), rows[1][0].Collation());
  EXPECT_TRUE(decoded[1][0].IsUnsigned());
  EXPECT_EQ(decoded[1][1].Collation(), 2);
  EXPECT_TRUE(decoded[1][2].IsInterval());
  EXPECT_EQ(decoded[1][3].ArrayElements().size(), 3U);
  EXPECT_EQ(decoded[1][3].ArrayElementSqlType(), "INT64");
}

// CheckSerializable (row-page/persist path) and the spill codec must accept
// exactly the same maximum array nesting depth; otherwise a value that passes
// validation can still fail when it is spilled.
TEST(RowBlockCodecTest, ArrayNestingDepthBoundaryAgreesWithPersistenceLimit) {
  auto nested = [](int levels) {
    Value v(int64_t{7});
    for (int i = 0; i < levels; ++i) {
      v = Value::Array({v}, "INT64");
    }
    return v;
  };

  const int limit = static_cast<int>(Value::kMaxArrayNestingDepth);
  for (int levels : {limit - 1, limit}) {
    const Value v = nested(levels);
    ASSERT_EQ(v.CheckSerializable(), Status::kSuccess) << levels;
    std::string encoded;
    ASSERT_EQ(EncodeSpillValue(v, &encoded), Status::kSuccess) << levels;
    std::string_view sv(encoded);
    auto decoded = DecodeSpillValue(&sv);
    ASSERT_TRUE(decoded.HasValue()) << decoded.GetStatus() << " at " << levels;
    EXPECT_TRUE(sv.empty()) << levels;
    EXPECT_EQ(decoded.Value(), v) << levels;
  }

  const Value too_deep = nested(limit + 1);
  EXPECT_EQ(too_deep.CheckSerializable().GetCode(), StatusCode::kTooBigData);
  std::string encoded;
  EXPECT_EQ(EncodeSpillValue(too_deep, &encoded).GetCode(),
            StatusCode::kTooBigData);
}

TEST(RowBlockCodecTest, SpillStoreRoundTripsMultipleBlocksCleanly) {
  std::error_code ec;
  const std::filesystem::path dir = std::filesystem::temp_directory_path(ec) /
                                    ("row_codec_spill_" + RandomString());
  std::filesystem::create_directories(dir, ec);
  struct Guard {
    explicit Guard(std::filesystem::path dir_path) : d(std::move(dir_path)) {}
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;
    Guard(Guard&&) = delete;
    Guard& operator=(Guard&&) = delete;
    ~Guard() {
      std::error_code e;
      std::filesystem::remove_all(d, e);
      if (e) {
        ADD_FAILURE() << "Failed to remove spill dir " << d << ": "
                      << e.message();
      }
    }
    std::filesystem::path d;
  } g{dir};

  SpillStore store(SpillStoreOptions{.temp_dir = dir});
  SpillSegmentWriter writer(&store, 16384);

  std::vector<Row> b1;
  b1.reserve(100);
  for (int i = 0; i < 100; ++i) {
    b1.push_back(Row({Value(int64_t{i}), Value("row_" + std::to_string(i))}));
  }
  std::vector<Row> b2;
  b2.reserve(75);
  for (int i = 100; i < 175; ++i) {
    b2.push_back(
        Row({Value(int64_t{i}), Value("second_" + std::to_string(i))}));
  }

  ASSERT_EQ(WriteRowBlock(&writer, b1), Status::kSuccess);
  ASSERT_EQ(WriteRowBlock(&writer, b2), Status::kSuccess);
  auto id_or = writer.Finish();
  ASSERT_EQ(id_or.GetStatus().GetCode(), StatusCode::kSuccess);

  SpillSegmentReader reader(&store, id_or.Value(), 8192);
  std::vector<Row> all;
  while (true) {
    std::vector<Row> block;
    auto has_more = ReadRowBlock(&reader, &block);
    ASSERT_EQ(has_more.GetStatus().GetCode(), StatusCode::kSuccess);
    if (!has_more.Value()) {
      break;
    }
    all.insert(all.end(), block.begin(), block.end());
  }
  ASSERT_EQ(all.size(), b1.size() + b2.size());
  // Verify every row, including the block boundary: checking only the two
  // ends misses reordered, duplicated or corrupted middle rows.
  for (size_t i = 0; i < b1.size(); ++i) {
    EXPECT_EQ(all[i], b1[i]) << "first block row " << i;
  }
  for (size_t i = 0; i < b2.size(); ++i) {
    EXPECT_EQ(all[b1.size() + i], b2[i]) << "second block row " << i;
  }
}

TEST(RowBlockCodecTest, RejectsCorruptTruncatedStream) {
  Row r({Value(int64_t{1}), Value("abc")});
  std::string encoded;
  ASSERT_EQ(EncodeRowBlock(std::span<const Row>(&r, 1), &encoded),
            Status::kSuccess);
  const std::string full = encoded;
  for (size_t keep = 1; keep < full.size(); ++keep) {
    encoded = full.substr(0, keep);
    std::vector<Row> out;
    const Status st = CursorDecodeAll(encoded, &out);
    EXPECT_EQ(st.GetCode(), StatusCode::kCorrupt) << "truncated to " << keep;
    EXPECT_TRUE(out.empty()) << "truncated to " << keep;
  }
}

TEST(RowBlockCodecTest, RejectsTrailingPayloadWithoutAppendingRows) {
  const std::array<Row, 1> input{Row({Value(7)})};
  std::string encoded;
  ASSERT_EQ(EncodeRowBlock(input, &encoded), Status::kSuccess);
  encoded.push_back('x');
  const auto payload_size = static_cast<uint32_t>(encoded.size() - 8);
  std::memcpy(encoded.data() + sizeof(uint32_t), &payload_size,
              sizeof(payload_size));
  std::vector<Row> output{Row({Value(14)})};
  EXPECT_EQ(CursorDecodeAll(encoded, &output).GetCode(), StatusCode::kCorrupt);
  EXPECT_EQ(output, (std::vector<Row>{Row({Value(14)})}));
}

TEST(RowBlockCodecTest, RejectsHugeRowCountAndOversizedPayloadWithoutOom) {
  // 1) RowBlockCursor: row_count exceeds minimum possible rows for payload.
  {
    std::array<uint32_t, 3> raw = {0xffffffffU, 4U, 0U};
    std::string buf(reinterpret_cast<const char*>(raw.data()),
                    raw.size() * sizeof(uint32_t));
    std::vector<Row> out;
    const Status st = CursorDecodeAll(buf, &out);
    EXPECT_EQ(st.GetCode(), StatusCode::kCorrupt);
  }

  // 2) ReadRowBlock: payload_bytes exceeds reader->Remaining() in spill
  // segment.
  {
    std::error_code ec;
    const std::filesystem::path dir = std::filesystem::temp_directory_path(ec) /
                                      ("row_codec_corrupt_" + RandomString());
    std::filesystem::create_directories(dir, ec);
    struct Guard {
      explicit Guard(std::filesystem::path dir) : d(std::move(dir)) {}
      Guard(const Guard&) = delete;
      Guard& operator=(const Guard&) = delete;
      Guard(Guard&&) = delete;
      Guard& operator=(Guard&&) = delete;
      std::filesystem::path d;
      ~Guard() {
        std::error_code e;
        std::filesystem::remove_all(d, e);
        if (e) {
          ADD_FAILURE() << "Failed to remove spill dir " << d << ": "
                        << e.message();
        }
      }
    } g{dir};

    SpillStore store(SpillStoreOptions{.temp_dir = dir});
    SpillSegmentWriter writer(&store, 4096);
    std::array<uint32_t, 2> bogus_header = {1U, 0x7fffffffU};
    ASSERT_EQ(writer.Write(bogus_header.data(), sizeof(bogus_header)),
              Status::kSuccess);
    auto seg_or = writer.Finish();
    ASSERT_EQ(seg_or.GetStatus().GetCode(), StatusCode::kSuccess);

    SpillSegmentReader reader(&store, seg_or.Value(), 4096);
    std::vector<Row> out;
    auto res = ReadRowBlock(&reader, &out);
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kCorrupt);
  }
}

TEST(RowBlockCodecTest, MemoryEstimationAndSpillArgumentValidation) {
  std::vector<Value> reserved_elems;
  reserved_elems.reserve(8);
  reserved_elems.emplace_back(int64_t{1});
  reserved_elems.emplace_back("abc");
  Value arr = Value::Array(std::move(reserved_elems), "INT64");
  EXPECT_GT(EstimateValueMemoryBytes(arr), sizeof(Value));

  Value v("retained_long_payload");
  v = Value(int64_t{7});
  EXPECT_GT(EstimateValueMemoryBytes(v), sizeof(Value));
  EXPECT_GT(EstimateRowMemoryBytes(Row({v, arr, Value()})), sizeof(Row));

  std::string dst;
  EXPECT_EQ(EncodeSpillValue(v, nullptr).GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(DecodeSpillValue(nullptr).GetStatus().GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(EncodeSpillRow(Row(), nullptr).GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(DecodeSpillRow(nullptr).GetStatus().GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(EncodeRowBlock({}, nullptr).GetCode(),
            StatusCode::kInvalidArgument);
  std::vector<Row> rows;
  EXPECT_EQ(WriteRowBlock(nullptr, {}).GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(ReadRowBlock(nullptr, &rows).GetStatus().GetCode(),
            StatusCode::kInvalidArgument);

  EXPECT_EQ(EncodeSpillValue(arr, &dst), Status::kSuccess);
  std::string_view arr_sv(dst);
  EXPECT_EQ(DecodeSpillValue(&arr_sv, /*max_depth=*/0).GetStatus().GetCode(),
            StatusCode::kCorrupt);

  Value oob_date;
  oob_date.type = ValueType::kDate;
  oob_date.value.int_value = 999999999LL;
  std::string bad_date_buf;
  EXPECT_EQ(EncodeSpillValue(oob_date, &bad_date_buf), Status::kSuccess);
  std::string_view bad_date_sv(bad_date_buf);
  EXPECT_EQ(DecodeSpillValue(&bad_date_sv).GetStatus().GetCode(),
            StatusCode::kCorrupt);

  Row dummy;
  RowBlockStreamReader null_reader(nullptr);
  EXPECT_EQ(null_reader.NextRow(&dummy).GetStatus().GetCode(),
            StatusCode::kInvalidArgument);
}

TEST(RowBlockCodecTest, StreamReaderDecodesAcrossBlocksAndTinyBuffers) {
  std::error_code ec;
  const std::filesystem::path dir = std::filesystem::temp_directory_path(ec) /
                                    ("row_codec_stream_" + RandomString());
  std::filesystem::create_directories(dir, ec);
  struct Guard {
    explicit Guard(std::filesystem::path dir_path) : d(std::move(dir_path)) {}
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;
    Guard(Guard&&) = delete;
    Guard& operator=(Guard&&) = delete;
    ~Guard() {
      std::error_code e;
      std::filesystem::remove_all(d, e);
    }
    std::filesystem::path d;
  } g{dir};

  SpillStore store(SpillStoreOptions{.temp_dir = dir});
  SpillSegmentWriter writer(&store, 4096);

  const std::string big_str(120000, 'A');
  const std::string raw_bytes("\x00\xff\x80\x01binary", 10);
  std::vector<Row> expected;
  expected.push_back(Row({Value(int64_t{1}), Value(std::string(big_str)),
                          Value::Bytes(raw_bytes)}));
  expected.push_back(
      Row({Value(int64_t{2}), Value::Array({Value("x"), Value()}, "STRING")}));
  std::vector<Row> block2;
  block2.reserve(40);
  for (int i = 0; i < 40; ++i) {
    block2.push_back(
        Row({Value(int64_t{100 + i}), Value("item_" + std::to_string(i))}));
  }

  ASSERT_EQ(WriteRowBlock(&writer, expected), Status::kSuccess);
  // Empty block in the middle must be skipped transparently.
  ASSERT_EQ(WriteRowBlock(&writer, std::span<const Row>{}), Status::kSuccess);
  ASSERT_EQ(WriteRowBlock(&writer, block2), Status::kSuccess);
  auto seg_or = writer.Finish();
  ASSERT_TRUE(seg_or.HasValue()) << seg_or.GetStatus();

  expected.insert(expected.end(), block2.begin(), block2.end());

  // Use a tiny 256-byte read-ahead buffer to stress cross-buffer streaming.
  SpillSegmentReader reader(&store, seg_or.Value(), 256);
  RowBlockStreamReader stream(&reader);
  std::vector<Row> actual;
  Row row;
  while (true) {
    auto got = stream.NextRow(&row);
    ASSERT_TRUE(got.HasValue()) << got.GetStatus();
    if (!got.Value()) {
      break;
    }
    actual.push_back(std::move(row));
  }
  ASSERT_EQ(actual.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(actual[i], expected[i]) << "row " << i;
  }
}

TEST(RowBlockCodecTest, EnforcesMemoryBudgetAndDistinguishesCorruption) {
  // 1) Structurally valid large value exceeding budget -> kMemoryLimitExceeded.
  const Value big_val(std::string(8192, 'X'));
  std::string encoded_val;
  ASSERT_EQ(EncodeSpillValue(big_val, &encoded_val), Status::kSuccess);
  {
    std::string_view sv(encoded_val);
    auto res =
        DecodeSpillValue(&sv, static_cast<int>(Value::kMaxArrayNestingDepth),
                         RowDecodeLimits{.max_memory_bytes = 1024});
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }
  // Truncated stream with the same tight budget -> still kCorrupt.
  {
    std::string_view trunc(encoded_val.data(), encoded_val.size() - 10);
    auto res =
        DecodeSpillValue(&trunc, static_cast<int>(Value::kMaxArrayNestingDepth),
                         RowDecodeLimits{.max_memory_bytes = 1024});
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kCorrupt);
  }

  // 2) Block with > 4096 empty rows verifies incremental reserve past the
  //    upfront reserve cap, and respects budget when capped.
  std::vector<Row> many_empty(5000);
  std::string encoded_many;
  ASSERT_EQ(EncodeRowBlock(many_empty, &encoded_many), Status::kSuccess);
  {
    std::vector<Row> out;
    ASSERT_EQ(CursorDecodeAll(encoded_many, &out), Status::kSuccess);
    EXPECT_EQ(out.size(), many_empty.size());
  }

  // 3) ReadRowBlock and RowBlockStreamReader enforce budget per block / row
  //    and catch trailing garbage as kCorrupt.
  std::error_code ec;
  const std::filesystem::path dir = std::filesystem::temp_directory_path(ec) /
                                    ("row_codec_budget_" + RandomString());
  std::filesystem::create_directories(dir, ec);
  struct Guard {
    explicit Guard(std::filesystem::path dir_path) : d(std::move(dir_path)) {}
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;
    Guard(Guard&&) = delete;
    Guard& operator=(Guard&&) = delete;
    ~Guard() {
      std::error_code e;
      std::filesystem::remove_all(d, e);
    }
    std::filesystem::path d;
  } g{dir};

  SpillStore store(SpillStoreOptions{.temp_dir = dir});
  {
    SpillSegmentWriter writer(&store, 4096);
    std::vector<Row> rows{
        Row({Value(int64_t{1}), Value(std::string(4096, 'B'))}),
        Row({Value(int64_t{2}), Value(std::string(4096, 'C'))})};
    ASSERT_EQ(WriteRowBlock(&writer, rows), Status::kSuccess);
    auto seg_or = writer.Finish();
    ASSERT_TRUE(seg_or.HasValue());

    // ReadRowBlock budget too small for the whole block (2 * 4KiB) -> fails.
    SpillSegmentReader r1(&store, seg_or.Value(), 1024);
    std::vector<Row> out;
    auto block_res = ReadRowBlock(&r1, &out, nullptr,
                                  RowDecodeLimits{.max_memory_bytes = 6000});
    EXPECT_EQ(block_res.GetStatus().GetCode(),
              StatusCode::kMemoryLimitExceeded);
    EXPECT_TRUE(out.empty());

    // RowBlockStreamReader with the SAME 6000-byte budget SUCCEEDS because it
    // only materializes one ~4 KiB row at a time!
    SpillSegmentReader r2(&store, seg_or.Value(), 1024);
    RowBlockStreamReader stream(&r2, RowDecodeLimits{.max_memory_bytes = 6000});
    Row row;
    auto got1 = stream.NextRow(&row);
    ASSERT_TRUE(got1.HasValue() && got1.Value()) << got1.GetStatus();
    EXPECT_EQ(row, rows[0]);
    auto got2 = stream.NextRow(&row);
    ASSERT_TRUE(got2.HasValue() && got2.Value()) << got2.GetStatus();
    EXPECT_EQ(row, rows[1]);
    auto got3 = stream.NextRow(&row);
    ASSERT_TRUE(got3.HasValue() && !got3.Value());

    // RowBlockStreamReader with budget smaller than a single row -> fails.
    SpillSegmentReader r3(&store, seg_or.Value(), 1024);
    RowBlockStreamReader tiny_stream(&r3,
                                     RowDecodeLimits{.max_memory_bytes = 1024});
    Row sentinel({Value(int64_t{777})});
    auto too_big = tiny_stream.NextRow(&sentinel);
    EXPECT_EQ(too_big.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
    EXPECT_EQ(sentinel, Row({Value(int64_t{777})}));
  }

  // Trailing garbage in a spill block -> RowBlockStreamReader returns kCorrupt.
  {
    const std::array<Row, 1> one{Row({Value(int64_t{42})})};
    std::string raw_block;
    ASSERT_EQ(EncodeRowBlock(one, &raw_block), Status::kSuccess);
    raw_block.push_back('Z');
    const auto new_payload = static_cast<uint32_t>(raw_block.size() - 8);
    std::memcpy(raw_block.data() + sizeof(uint32_t), &new_payload,
                sizeof(new_payload));
    SpillSegmentWriter writer(&store, 4096);
    ASSERT_EQ(writer.Write(raw_block.data(), raw_block.size()),
              Status::kSuccess);
    auto seg_or = writer.Finish();
    ASSERT_TRUE(seg_or.HasValue());

    SpillSegmentReader reader(&store, seg_or.Value(), 256);
    RowBlockStreamReader stream(&reader);
    Row sentinel({Value(int64_t{555})});
    auto res = stream.NextRow(&sentinel);
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kCorrupt);
    EXPECT_EQ(sentinel, Row({Value(int64_t{555})}));
  }
}

TEST(RowBlockCodecTest, CorruptTagAndDepthPrecedesDecodeBudget) {
  // All 8 3-bit ValueType slots (0..7, kNull..kStruct) are valid; collation
  // tag 6 (0x30 = 6 << 3) is out of range (> 5) and must fail as kCorrupt
  // before charging the decode budget.
  const std::string invalid_vt(1, '\x30');
  const std::string array_tag(1, static_cast<char>(ValueType::kArray));
  std::string_view invalid_sv(invalid_vt);
  std::string_view array_sv(array_tag);

  auto bad_vt = DecodeSpillValue(&invalid_sv,
                                 static_cast<int>(Value::kMaxArrayNestingDepth),
                                 RowDecodeLimits{.max_memory_bytes = 1});
  auto bad_depth =
      DecodeSpillValue(&array_sv, 0, RowDecodeLimits{.max_memory_bytes = 1});

  EXPECT_EQ(bad_vt.GetStatus().GetCode(), StatusCode::kCorrupt);
  EXPECT_EQ(bad_depth.GetStatus().GetCode(), StatusCode::kCorrupt);
}

TEST(RowBlockCodecTest, LargeVarCharAndBytesMoveWithoutRetainedMutableRef) {
  std::error_code ec;
  const std::filesystem::path dir = std::filesystem::temp_directory_path(ec) /
                                    ("rbc_type04_" + RandomString());
  std::filesystem::create_directories(dir, ec);
  struct Guard {
    explicit Guard(std::filesystem::path dir_path) : d(std::move(dir_path)) {}
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;
    Guard(Guard&&) = delete;
    Guard& operator=(Guard&&) = delete;
    ~Guard() {
      std::error_code e;
      std::filesystem::remove_all(d, e);
    }
    std::filesystem::path d;
  } cleanup{dir};

  SpillStore store(SpillStoreOptions{.temp_dir = dir});
  const std::string big_text(131072, 'A');
  const std::string big_bytes(131072, '\x5A');
  const std::vector<Row> b1{
      Row({Value(std::string(big_text)), Value::Bytes(big_bytes)})};
  const std::vector<Row> b2{Row({Value("short-1"), Value::Bytes("b1")}),
                            Row({Value("short-2"), Value::Bytes("b2")})};

  SpillSegmentWriter writer(&store, 16384);
  ASSERT_EQ(WriteRowBlock(&writer, b1), Status::kSuccess);
  ASSERT_EQ(WriteRowBlock(&writer, b2), Status::kSuccess);
  auto id_or = writer.Finish();
  ASSERT_TRUE(id_or.HasValue()) << id_or.GetStatus();

  SpillSegmentReader reader(&store, id_or.Value(), 16384);
  std::vector<Row> out;
  auto m1 = ReadRowBlock(&reader, &out);
  ASSERT_TRUE(m1.HasValue() && m1.Value());
  auto m2 = ReadRowBlock(&reader, &out);
  ASSERT_TRUE(m2.HasValue() && m2.Value());
  auto m3 = ReadRowBlock(&reader, &out);
  ASSERT_TRUE(m3.HasValue() && !m3.Value());

  ASSERT_EQ(out.size(), 3U);
  EXPECT_EQ(out[0][0].AsStringView(), big_text);
  EXPECT_EQ(out[0][1].AsBytesView(), big_bytes);
  EXPECT_FALSE(out[0][0].owned_data.HasRetainedMutableReference());
  EXPECT_FALSE(out[0][1].owned_data.HasRetainedMutableReference());
  EXPECT_EQ(out[1], b2[0]);
  EXPECT_EQ(out[2], b2[1]);
}

TEST(RowBlockCodecTest, RoundTripsNativeTemporalValuesAndRejectsCorrupt) {
  constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
  constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();
  const Value iv = Value::Interval({kI64Min, kI64Max, -42});
  const std::vector<Row> rows{
      Row({Value::Timestamp({kTimestampMinSeconds, 0, 0}),
           Value::Datetime({-1, 999'999'999, 0}), Value::TimeFromNanos(0), iv,
           Value::Array({Value::TimeFromNanos(kTimeMaxNanos), Value()},
                        "TIME")}),
      Row({Value::Timestamp({kTimestampMaxSeconds, 999'999'999, 0}),
           Value::Datetime({253'402'300'799LL, 123'456'789, 0}),
           Value::TimeFromNanos(kTimeMaxNanos), Value::Interval({0, 0, 0}),
           Value::Struct({{"iv", iv}})}),
  };
  EXPECT_GE(EstimateValueMemoryBytes(iv),
            sizeof(Value) + sizeof(IntervalValue));

  std::string encoded;
  ASSERT_EQ(EncodeRowBlock(rows, &encoded), Status::kSuccess);

  std::vector<Row> decoded;
  ASSERT_EQ(CursorDecodeAll(encoded, &decoded), Status::kSuccess);
  ASSERT_EQ(decoded.size(), 2U);
  EXPECT_EQ(decoded[0], rows[0]);
  EXPECT_EQ(decoded[1], rows[1]);

  std::string iv_bytes;
  ASSERT_EQ(EncodeSpillValue(iv, &iv_bytes), Status::kSuccess);
  std::string_view iv_sv(iv_bytes);
  const auto oom =
      DecodeSpillValue(&iv_sv, static_cast<int>(Value::kMaxArrayNestingDepth),
                       RowDecodeLimits{.max_memory_bytes = sizeof(Value) + 8});
  EXPECT_EQ(oom.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);

  auto expect_corrupt = [](std::string bytes) {
    std::string_view sv(bytes);
    const auto r = DecodeSpillValue(&sv);
    EXPECT_EQ(r.GetStatus().GetCode(), StatusCode::kCorrupt);
  };
  for (const Value& v :
       {Value::Timestamp({0, 0, 0}), Value::Datetime({0, 0, 0}),
        Value::TimeFromNanos(0), iv}) {
    std::string b;
    ASSERT_EQ(EncodeSpillValue(v, &b), Status::kSuccess);
    expect_corrupt(b.substr(0, b.size() - 1));
    b[0] = static_cast<char>(EncodeValueTag(v.type, 1));
    expect_corrupt(b);
  }
  {
    std::string b;
    ASSERT_EQ(EncodeSpillValue(Value::Timestamp({0, 0, 0}), &b),
              Status::kSuccess);
    const int32_t bad_ns = kNanosPerSecond;
    std::memcpy(b.data() + 1 + sizeof(int64_t), &bad_ns, sizeof(bad_ns));
    expect_corrupt(b);
    const int32_t neg_ns = -1;
    std::memcpy(b.data() + 1 + sizeof(int64_t), &neg_ns, sizeof(neg_ns));
    expect_corrupt(b);
  }
  {
    std::string b;
    ASSERT_EQ(EncodeSpillValue(Value::TimeFromNanos(0), &b), Status::kSuccess);
    const int64_t bad_tm = kTimeMaxNanos + 1;
    std::memcpy(b.data() + 1, &bad_tm, sizeof(bad_tm));
    expect_corrupt(b);
  }
}

}  // namespace
}  // namespace tinylamb
