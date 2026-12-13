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

#include "type/row.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <locale>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>

#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "gtest/gtest.h"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb {

TEST(RowTest, AuditIntervalSchemaRetainsDomainAcrossRowDecoding) {
  Column interval("iv", ValueType::kVarChar);
  interval.SetInterval(true);
  const Schema schema("t", {interval, Column("text", ValueType::kVarChar),
                            Column("items", ValueType::kArray)});
  const Value typed = Value("2-0 0 0:0:0").WithInterval();
  const Row original(
      {typed, Value("2-0 0 0:0:0"), Value::Array({typed}, "INTERVAL")});
  std::vector<char> bytes(original.Size());
  original.Serialize(bytes.data());
  Row restored;
  restored.DeserializeBounded(bytes.data(), bytes.size(), schema);
  EXPECT_EQ(restored, original);
  EXPECT_TRUE(restored[0].IsInterval());
  EXPECT_FALSE(restored[1].IsInterval());
  EXPECT_TRUE(restored[2].ArrayElements()[0].IsInterval());
  ASSERT_TRUE(restored.TryDeserializeProjected(bytes.data(), schema, {0, 1})
                  .HasValue());
  EXPECT_TRUE(restored[0].IsInterval());
  EXPECT_FALSE(restored[1].IsInterval());
}

TEST(RowTest, DefaultConstructor_WhenCalled_CreatesEmptyRow) {
  Row r;

  EXPECT_TRUE(r.values_.empty());
}

TEST(RowTest, SerializeDeserialize_WithNullValues_PreservesNulls) {
  const Schema schema("nullable", {Column("integer", ValueType::kInt64),
                                   Column("text", ValueType::kVarChar),
                                   Column("number", ValueType::kDouble)});
  const Row original({Value(42), Value(), Value(3.5)});
  std::vector<char> buffer(original.Size());

  const size_t written = original.Serialize(buffer.data());
  Row restored;
  const size_t read = restored.Deserialize(buffer.data(), schema);

  EXPECT_EQ(written, original.Size());
  EXPECT_EQ(read, original.Size());
  ASSERT_EQ(restored.values_.size(), 3);
  EXPECT_EQ(restored[0], Value(42));
  EXPECT_TRUE(restored[1].IsNull());
  EXPECT_EQ(restored[2], Value(3.5));
}

TEST(RowTest, ReusedDecodeSlotsDoNotRetainPreviousUnsignedTags) {
  for (int mode = 0; mode < 3; ++mode) {
    for (bool variable : {false, true}) {
      for (bool nullable : {false, true}) {
        for (bool subset : {false, true}) {
          SCOPED_TRACE(::testing::Message() << mode << "," << variable << ","
                                            << nullable << "," << subset);
          const ValueType second_type =
              variable ? ValueType::kVarChar : ValueType::kInt64;
          const Schema schema(
              "t", {Column("a", ValueType::kInt64), Column("b", second_type)});
          const Row source({Value(-1), nullable   ? Value()
                                       : variable ? Value("plain")
                                                  : Value(2)});
          std::string image(source.Size(), '\0');
          source.Serialize(image.data());
          const std::vector<slot_t> columns =
              subset ? std::vector<slot_t>{0} : std::vector<slot_t>{0, 1};
          const size_t width = mode == 0 ? 2 : columns.size();
          Row restored(std::vector<Value>(width, Value(1).WithUnsigned()));
          RowDecodePlan plan;
          plan.stored_count = 2;
          plan.kept_count = width;
          plan.stored_types = {ValueType::kInt64, second_type};
          plan.stored_slot = {0, subset ? RowDecodePlan::kNoSlot : 1};
          plan.slot_unsigned.resize(width);
          plan.all_fixed = !variable;
          const auto decoded =
              mode == 0   ? restored.TryDeserialize(image.data(), schema)
              : mode == 1 ? restored.TryDeserializeProjected(image.data(),
                                                             schema, columns)
                          : restored.TryDeserializePlanned(image.data(), plan);
          ASSERT_TRUE(decoded.HasValue());
          EXPECT_EQ(decoded.Value(), image.size());
          ASSERT_EQ(restored.Count(), width);
          for (size_t i = 0; i < width; ++i) {
            EXPECT_EQ(restored[i].Collation(), 0);
            EXPECT_EQ(restored[i], source[i]);
          }
        }
      }
    }
  }
}

TEST(RowTest,
     DeserializeProjected_WithSubsetIndices_KeepsOnlyRequestedColumns) {
  const Schema schema("projected", {Column("id", ValueType::kInt64),
                                    Column("ignored", ValueType::kVarChar),
                                    Column("nullable", ValueType::kDouble),
                                    Column("name", ValueType::kVarChar)});
  const Row original({Value(7), Value("discard me"), Value(), Value("kept")});
  std::vector<char> buffer(original.Size());
  original.Serialize(buffer.data());

  Row projected;
  const size_t read_proj =
      projected.DeserializeProjected(buffer.data(), schema, {0, 2, 3});
  Row count_star;
  const size_t read_star =
      count_star.DeserializeProjected(buffer.data(), schema, {});

  EXPECT_EQ(read_proj, original.Size());
  ASSERT_EQ(projected.values_.size(), 3);
  EXPECT_EQ(projected[0], Value(7));
  EXPECT_TRUE(projected[1].IsNull());
  EXPECT_EQ(projected[2], Value("kept"));
  EXPECT_EQ(read_star, original.Size());
  EXPECT_TRUE(count_star.values_.empty());
}

TEST(RowTest, SerializeRoundTrip_WithDateAndBinaryData_PreservesAllFields) {
  const Schema schema(
      "mixed",
      {Column("id", ValueType::kInt64), Column("when", ValueType::kDate),
       Column("blob", ValueType::kVarChar), Column("score", ValueType::kDouble),
       Column("note", ValueType::kVarChar)});
  const std::string blob("\x00\x01\xff binary \x00 data", 17);
  const Row original({Value(7), Value::Date("2021-03-04"),
                      Value(std::string(blob)), Value(2.5), Value()});
  std::vector<char> buffer(original.Size());

  const size_t written = original.Serialize(buffer.data());
  Row restored;
  const size_t read = restored.Deserialize(buffer.data(), schema);

  EXPECT_EQ(written, original.Size());
  EXPECT_EQ(read, original.Size());
  ASSERT_EQ(restored.values_.size(), 5);
  EXPECT_EQ(restored[0], Value(7));
  EXPECT_EQ(restored[1], Value::Date("2021-03-04"));
  EXPECT_EQ(restored[2], Value(std::string(blob)));
  EXPECT_EQ(restored[3], Value(2.5));
  EXPECT_TRUE(restored[4].IsNull());
}

TEST(RowTest, Hash_WithSwappedValues_ProducesDifferentHashes) {
  std::hash<Row> hasher;
  const Row forward({Value(1), Value(2)});
  const Row swapped({Value(2), Value(1)});

  const size_t h_fwd = hasher(forward);
  const size_t h_swap = hasher(swapped);
  const size_t h_fwd2 = hasher(forward);

  EXPECT_NE(h_fwd, h_swap);
  EXPECT_EQ(h_fwd, h_fwd2);
}

TEST(RowTest, UnorderedMap_WithNullKeyRows_SupportsInsertionAndLookup) {
  std::unordered_map<Row, size_t> groups;

  ++groups[Row({Value(), Value("a")})];
  ++groups[Row({Value(), Value("a")})];
  ++groups[Row({Value(1), Value("a")})];

  ASSERT_EQ(groups.size(), 2U);
  EXPECT_EQ(groups[Row({Value(), Value("a")})], 2U);
}

TEST(RowTest, AuditIntegerPeekCorruptPrefixDoesNotThrow) {
  const Schema schema("s", {Column("array", ValueType::kArray),
                            Column("id", ValueType::kInt64)});
  const Row row({Value::Array({}, "INT64"), Value(42)});
  std::vector<char> bytes(row.Size());
  row.Serialize(bytes.data());
  // The ARRAY element count follows the row's two-byte column count.
  std::fill(bytes.begin() + 2, bytes.begin() + 6, static_cast<char>(0xff));
  EXPECT_NO_THROW(std::ignore = Row::TryPeekInteger(bytes.data(), schema, 1));
  EXPECT_EQ(Row::TryPeekInteger(bytes.data(), schema, 1).GetStatus(),
            Status::kCorrupt);
}

TEST(RowTest, TryPeekInteger_ForIntAndNonIntColumns_ReturnsValueOrNullopt) {
  const Schema schema("s", {Column("name", ValueType::kVarChar),
                            Column("id", ValueType::kInt64)});
  const Row row({Value("hello"), Value(int64_t{42})});
  std::vector<char> buf(row.Size());
  row.Serialize(buf.data());

  const auto peek_str = Row::TryPeekInteger(buf.data(), schema, 0);
  const auto peek_int = Row::TryPeekInteger(buf.data(), schema, 1);
  const auto peek_oob = Row::TryPeekInteger(buf.data(), schema, 5);

  ASSERT_TRUE(peek_str.HasValue());
  ASSERT_TRUE(peek_int.HasValue());
  EXPECT_EQ(peek_str.Value(), std::nullopt);
  EXPECT_EQ(peek_int.Value(), 42);
  EXPECT_EQ(peek_oob.GetStatus(), Status::kInvalidArgument);
}

TEST(RowTest, Extract_WithOutOfBoundsIndices_ReportsError) {
  const Row row({Value(1), Value(2)});
  EXPECT_EQ(row.TryExtract({5}).GetStatus(), Status::kInvalidArgument);
  EXPECT_THROW(std::ignore = row.Extract({5}), std::runtime_error);
  auto empty = row.TryExtract({});
  ASSERT_TRUE(empty.HasValue());
  EXPECT_TRUE(empty.Value().values_.empty());
  auto reordered = row.TryExtract({1, 0, 1});
  ASSERT_TRUE(reordered.HasValue());
  EXPECT_EQ(reordered.Value(), Row({Value(2), Value(1), Value(2)}));
}

TEST(RowTest, TryDeserializeProjected_RejectsInvalidSlots) {
  // The ascending fast path used to check only monotonicity, so a {100}
  // projection on a 2-column schema decoded to a resized all-NULL row while
  // TryExtract rejected the same index. Out-of-range is now an error on every
  // path, ascending or not.
  const Schema schema(
      "s", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Row source({Value(1), Value(2)});
  std::vector<char> image(source.Size());
  source.Serialize(image.data());
  for (const std::vector<slot_t>& projection :
       {std::vector<slot_t>{100}, std::vector<slot_t>{6, 5},
        std::vector<slot_t>{0, 2}, std::vector<slot_t>{1, 0},
        std::vector<slot_t>{1, 1}}) {
    std::string trace;
    for (slot_t slot : projection) {
      if (!trace.empty()) {
        trace += ',';
      }
      trace += std::to_string(slot);
    }
    SCOPED_TRACE(trace);
    Row restored;
    EXPECT_EQ(restored.TryDeserializeProjected(image.data(), schema, projection)
                  .GetStatus(),
              Status::kInvalidArgument);
  }
  // A valid ascending projection still decodes.
  Row restored;
  ASSERT_TRUE(
      restored.TryDeserializeProjected(image.data(), schema, {1}).HasValue());
  EXPECT_EQ(restored, Row({Value(2)}));
}

TEST(RowTest, Deserialize_WithMismatchedColumnCount_ThrowsInsteadOfOob) {
  // A forged count drove sc.GetColumn(i) out of bounds (Schema::GetColumn is
  // operator[] without range checks). Stored images always carry the full
  // schema width, so any mismatch is corruption.
  const Schema schema(
      "s", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Row row({Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{3})});
  std::vector<char> buf(row.Size());
  row.Serialize(buf.data());
  Row restored;
  EXPECT_THROW(std::ignore = restored.Deserialize(buf.data(), schema),
               std::runtime_error);
  Row projected;
  EXPECT_THROW(
      std::ignore = projected.DeserializeProjected(buf.data(), schema, {0}),
      std::runtime_error);
  // A schema mismatch must not turn a corrupt row into a NULL-filter rejection.
  EXPECT_EQ(Row::TryPeekInteger(buf.data(), schema, 0).GetStatus(),
            Status::kCorrupt);
}
TEST(RowTest, Serialize_WithTooManyColumns_ThrowsInsteadOfCorrupting) {
  // Fixed: slot_t (u16) wrapped for >= 32768 columns and the top bit
  // collided with the null-bitmap flag, silently corrupting the image.
  const Row big(std::vector<Value>(32768, Value(int64_t{1})));
  std::vector<char> buf(big.Size() + 16);
  EXPECT_EQ(big.CheckSerializable(), Status::kTooBigData);
  EXPECT_DEATH(std::ignore = big.Serialize(buf.data()),
               "too many columns to serialize a row");

  // 32767 columns must still round-trip.
  std::vector<Column> cols;
  cols.reserve(32767);
  for (int i = 0; i < 32767; ++i) {
    cols.emplace_back("c" + std::to_string(i), ValueType::kInt64);
  }
  const Schema schema("wide", cols);
  const Row ok(std::vector<Value>(32767, Value(int64_t{1})));
  std::vector<char> buf2(ok.Size() + 16);
  const size_t written = ok.Serialize(buf2.data());
  Row restored;
  const size_t read = restored.Deserialize(buf2.data(), schema);
  EXPECT_EQ(written, read);
  EXPECT_EQ(restored.values_.size(), 32767U);
  EXPECT_EQ(restored[0], Value(int64_t{1}));
}

TEST(RowTest, PeekSerializedSize_WithArrayAndTrailingColumns_Succeeds) {
  const Schema schema("with_array", {Column("id", ValueType::kInt64),
                                     Column("tags", ValueType::kArray),
                                     Column("score", ValueType::kInt64)});
  const Value nested_arr =
      Value::Array({Value("alpha"), Value("beta")}, "STRING");
  const Value outer_arr =
      Value::Array({Value(int64_t{10}), Value(), nested_arr}, "INT64");
  const Row row({Value(int64_t{42}), outer_arr, Value(int64_t{99})});
  std::vector<char> buf(row.Size());
  const size_t written = row.Serialize(buf.data());
  ASSERT_EQ(written, row.Size());

  const size_t peeked_size =
      Row::PeekSerializedSize(buf.data(), buf.size(), schema);
  EXPECT_EQ(peeked_size, written);

  Row projected;
  const size_t proj_read =
      projected.DeserializeProjected(buf.data(), schema, {0, 2});
  EXPECT_EQ(proj_read, written);
  ASSERT_EQ(projected.values_.size(), 2U);
  EXPECT_EQ(projected[0], Value(int64_t{42}));
  EXPECT_EQ(projected[1], Value(int64_t{99}));
}

TEST(RowTest,
     TryDecodeMemcomparableFormat_NestedCorruptArrayCount_RejectsWithoutOom) {
  // Regression for
  // row_codec_fuzzer-oom-9c305b17307e237863e3cd290ce6946f026ddb35: 16 nested
  // kArray headers each claiming 856,064 elements in a 160-byte buffer
  // previously reserved ~54 MB per frame before noticing truncation.
  std::string payload;
  for (int i = 0; i < 16; ++i) {
    payload.push_back(static_cast<char>(ValueType::kArray));
    payload.append("\x00\x0d\x10\x00", 4);  // count = 856064 (big-endian)
    payload.push_back('\0');                // empty sql_type + NUL
    payload.push_back('\x01');              // first element present
  }
  Value v;
  const StatusOr<size_t> decoded = v.TryDecodeMemcomparableFormat(payload);
  EXPECT_FALSE(decoded.HasValue());
}

TEST(RowTest, TryDeserializeSparse_ReusedRow_ClearsUnprojectedSlots) {
  const Schema schema(
      "s", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kVarChar)});
  const Row source({Value(int64_t{11}), Value(int64_t{22}), Value("thirty")});
  std::vector<char> buf(source.Size());
  source.Serialize(buf.data());

  const Row null_source({Value(), Value(int64_t{44}), Value("fifty")});
  std::vector<char> null_buf(null_source.Size());
  null_source.Serialize(null_buf.data());

  Row reused;

  ASSERT_TRUE(reused.TryDeserializeSparse(buf.data(), schema, {0}).HasValue());
  ASSERT_EQ(reused.values_.size(), 3U);
  EXPECT_EQ(reused[0], Value(int64_t{11}));
  EXPECT_TRUE(reused[1].IsNull());
  EXPECT_TRUE(reused[2].IsNull());

  ASSERT_TRUE(reused.TryDeserializeSparse(buf.data(), schema, {1}).HasValue());
  EXPECT_TRUE(reused[0].IsNull());
  EXPECT_EQ(reused[1], Value(int64_t{22}));
  EXPECT_TRUE(reused[2].IsNull());

  ASSERT_TRUE(reused.TryDeserializeSparse(buf.data(), schema, {2}).HasValue());
  EXPECT_TRUE(reused[0].IsNull());
  EXPECT_TRUE(reused[1].IsNull());
  EXPECT_EQ(reused[2], Value("thirty"));

  ASSERT_TRUE(reused.TryDeserializeSparse(buf.data(), schema, {}).HasValue());
  EXPECT_TRUE(reused[0].IsNull());
  EXPECT_TRUE(reused[1].IsNull());
  EXPECT_TRUE(reused[2].IsNull());

  ASSERT_TRUE(
      reused.TryDeserializeSparse(buf.data(), schema, {0, 1, 2}).HasValue());
  ASSERT_TRUE(
      reused.TryDeserializeSparse(null_buf.data(), schema, {1}).HasValue());
  EXPECT_TRUE(reused[0].IsNull());
  EXPECT_EQ(reused[1], Value(int64_t{44}));
  EXPECT_TRUE(reused[2].IsNull());
}

TEST(RowTest, TryDeserializeSparsePreservesSchemaCollation) {
  Column id_col("id", ValueType::kInt64);
  Column name_col("name", ValueType::kVarChar);
  name_col.SetCollation(2);
  Schema schema("t", {id_col, name_col});

  const Row source({Value(int64_t{7}), Value("Alpha")});
  std::vector<char> buf(source.Size());
  source.Serialize(buf.data());

  Row sparse;
  ASSERT_TRUE(sparse.TryDeserializeSparse(buf.data(), schema, {1}).HasValue());
  EXPECT_TRUE(sparse[0].IsNull());
  EXPECT_EQ(sparse[1].Collation(), 2);
  EXPECT_EQ(sparse[1].value.varchar_value, "Alpha");

  const Row null_source({Value(), Value("Beta")});
  std::vector<char> null_buf(null_source.Size());
  null_source.Serialize(null_buf.data());

  Row sparse_null;
  ASSERT_TRUE(sparse_null.TryDeserializeSparse(null_buf.data(), schema, {1})
                  .HasValue());
  EXPECT_TRUE(sparse_null[0].IsNull());
  EXPECT_EQ(sparse_null[1].Collation(), 2);
  EXPECT_EQ(sparse_null[1].value.varchar_value, "Beta");
}

TEST(RowTest, PlannedFixedWidthRejectsInvalidDates) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kDate),
            Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(RowDecodePlan, full,
                        RowDecodePlan::Build(schema, {0, 1, 2, 3}));
  ASSIGN_OR_ASSERT_FAIL(RowDecodePlan, projected,
                        RowDecodePlan::Build(schema, {1}));
  for (int64_t days : {kDateMinDays - 1, kDateMaxDays + 1}) {
    for (const Value& a : {Value(1), Value()}) {
      // An INT64 payload has the same wire layout as a DATE.
      const Row source({a, Value(days), Value(2), Value(3)});
      std::vector<char> image(source.Size());
      source.Serialize(image.data());
      Row decoded;

      const auto all = decoded.TryDeserializePlanned(image.data(), full);
      const auto one = decoded.TryDeserializePlanned(image.data(), projected);

      EXPECT_EQ(all.GetStatus(), Status::kCorrupt);
      EXPECT_EQ(one.GetStatus(), Status::kCorrupt);
    }
  }
}

TEST(RowTest, TryDeserializePlannedFixedWidthFourPlusColumnsRoundTrip) {
  Schema schema(
      "t", {Column("c0", ValueType::kInt64), Column("c1", ValueType::kDouble),
            Column("c2", ValueType::kDate), Column("c3", ValueType::kInt64),
            Column("c4", ValueType::kDouble)});
  const Row source({Value(int64_t{-1234567890123LL}), Value(3.25),
                    Value::DateFromDays(20000), Value(int64_t{42}),
                    Value(-0.125)});
  std::vector<char> buf(source.Size());
  source.Serialize(buf.data());

  RowDecodePlan plan;
  plan.stored_count = 5;
  plan.kept_count = 5;
  plan.stored_types = {ValueType::kInt64, ValueType::kDouble, ValueType::kDate,
                       ValueType::kInt64, ValueType::kDouble};
  plan.stored_slot = {0, 1, 2, 3, 4};
  plan.slot_unsigned.assign(5, 0);
  plan.slot_interval.assign(5, 0);
  plan.all_fixed = true;
  Row decoded;
  ASSERT_TRUE(decoded.TryDeserializePlanned(buf.data(), plan).HasValue());
  EXPECT_EQ(decoded, source);
}

TEST(RowTest, TryDeserializePlannedRestoresCollationAndRejectsMalformedPlan) {
  const Row source({Value("Alpha")});
  std::vector<char> buf(source.Size());
  source.Serialize(buf.data());

  RowDecodePlan plan;
  plan.stored_count = 1;
  plan.kept_count = 1;
  plan.stored_types = {ValueType::kVarChar};
  plan.stored_slot = {0};
  plan.slot_collation = {2};
  plan.has_collation = true;

  Row decoded;
  ASSERT_TRUE(decoded.TryDeserializePlanned(buf.data(), plan).HasValue());

  EXPECT_EQ(decoded[0].Collation(), 2);

  RowDecodePlan bad_slot = plan;
  bad_slot.stored_slot = {5};
  Row bad_out;
  auto bad_res = bad_out.TryDeserializePlanned(buf.data(), bad_slot);
  EXPECT_FALSE(bad_res.HasValue());
  EXPECT_EQ(bad_res.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(RowTest, TruncatedOutOfLineInlinePayloadReturnsCorrupt) {
  class StubResolver final : public OutOfLineResolver {
   public:
    explicit StubResolver(std::string payload) : payload_(std::move(payload)) {}
    [[nodiscard]] StatusOr<std::string> ReadFull(
        const OutOfLineValueId& /*id*/,
        uint64_t /*expected_length*/) const override {
      return payload_;
    }
    [[nodiscard]] StatusOr<std::string> ReadRange(
        const OutOfLineValueId& /*id*/, uint64_t /*expected_length*/,
        uint64_t offset, uint64_t count) const override {
      return payload_.substr(offset, count);
    }

   private:
    std::string payload_;
  };

  const Schema schema("t", {Column("ool", ValueType::kVarChar),
                            Column("inline_s", ValueType::kVarChar),
                            Column("tail_i", ValueType::kInt64)});
  const std::string ool_payload = "external_payload_data";
  const Row source({Value(std::string(ool_payload)),
                    Value("inline_varchar_payload"), Value(int64_t{99})});
  OutOfLineRef ref;
  ref.column = 0;
  ref.id.bytes[0] = 1;
  ref.logical_length = ool_payload.size();
  const std::vector<OutOfLineRef> refs{ref};
  std::vector<char> buf(source.SizeWithOutOfLine(refs));
  const size_t written = source.SerializeWithOutOfLine(refs, buf.data());
  ASSERT_EQ(written, buf.size());
  const StubResolver resolver(ool_payload);
  // Truncate inside the inline VARCHAR payload (header + ref table intact).
  const std::string_view truncated(buf.data(), buf.size() - 12);
  ASSIGN_OR_ASSERT_FAIL(RowDecodePlan, plan,
                        RowDecodePlan::Build(schema, {0, 1, 2}));
  ASSIGN_OR_ASSERT_FAIL(RowDecodePlan, skip_plan,
                        RowDecodePlan::Build(schema, {0, 2}));

  Row full_out;
  const auto full_res =
      full_out.TryDeserializeWithResolver(truncated, schema, &resolver);
  Row proj_out;
  const auto proj_res = proj_out.TryDeserializeProjectedWithResolver(
      truncated, schema, {0, 2}, &resolver);
  Row sparse_out;
  const auto sparse_res = sparse_out.TryDeserializeSparseWithResolver(
      truncated, schema, {0, 2}, &resolver);
  Row planned_out;
  const auto planned_res =
      planned_out.TryDeserializePlannedWithResolver(truncated, plan, &resolver);
  Row planned_skip_out;
  const auto planned_skip_res =
      planned_skip_out.TryDeserializePlannedWithResolver(truncated, skip_plan,
                                                         &resolver);

  EXPECT_EQ(full_res.GetStatus().GetCode(), StatusCode::kCorrupt);
  EXPECT_EQ(proj_res.GetStatus().GetCode(), StatusCode::kCorrupt);
  EXPECT_EQ(sparse_res.GetStatus().GetCode(), StatusCode::kCorrupt);
  EXPECT_EQ(planned_res.GetStatus().GetCode(), StatusCode::kCorrupt);
  EXPECT_EQ(planned_skip_res.GetStatus().GetCode(), StatusCode::kCorrupt);
}

TEST(RowTest, ResolverDecodersRejectTruncatedRowHeader) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const std::string_view truncated("\x01", 1);
  const std::vector<slot_t> columns{0};
  ASSIGN_OR_ASSERT_FAIL(RowDecodePlan, plan,
                        RowDecodePlan::Build(schema, columns));

  Row row;
  const auto full = row.TryDeserializeWithResolver(truncated, schema, nullptr);
  const auto projected = row.TryDeserializeProjectedWithResolver(
      truncated, schema, columns, nullptr);
  const auto sparse =
      row.TryDeserializeSparseWithResolver(truncated, schema, columns, nullptr);
  const auto planned =
      row.TryDeserializePlannedWithResolver(truncated, plan, nullptr);

  EXPECT_EQ(full.GetStatus().GetCode(), StatusCode::kCorrupt);
  EXPECT_EQ(projected.GetStatus().GetCode(), StatusCode::kCorrupt);
  EXPECT_EQ(sparse.GetStatus().GetCode(), StatusCode::kCorrupt);
  EXPECT_EQ(planned.GetStatus().GetCode(), StatusCode::kCorrupt);
}

TEST(RowTest, TypeTagBytesEncodeDecodeAndIsVariableLength) {
  EXPECT_TRUE(Type(TypeTag::kBytes).IsVariableLength());
  EXPECT_TRUE(Type(TypeTag::kVarChar).IsVariableLength());
  EXPECT_TRUE(Type(TypeTag::kArray).IsVariableLength());
  EXPECT_FALSE(Type(TypeTag::kBigInt).IsVariableLength());

  std::ostringstream oss;
  Encoder enc(oss);
  enc << Type(TypeTag::kBytes) << Type(TypeTag::kNumeric);

  std::istringstream iss(oss.str());
  Decoder dec(iss);
  Type decoded_bytes;
  Type decoded_numeric;
  dec >> decoded_bytes >> decoded_numeric;

  EXPECT_FALSE(dec.Failed());
  EXPECT_EQ(decoded_bytes.GetType(), TypeTag::kBytes);
  EXPECT_EQ(decoded_numeric.GetType(), TypeTag::kNumeric);

  std::string invalid_tag(1, static_cast<char>(255));
  std::istringstream bad_iss(invalid_tag);
  Decoder bad_dec(bad_iss);
  Type bad_type(TypeTag::kBytes);
  bad_dec >> bad_type;

  EXPECT_TRUE(bad_dec.Failed());
  EXPECT_EQ(bad_type.GetType(), TypeTag::kInvalid);
}

TEST(RowTest, VectorTextKeepsSignedHexAndTinyDecimalInputs) {
  std::string payload;

  ASSERT_EQ(ParseVectorText("[+0x1.8p1,-0X1.0p-1,1e-60]", 3, &payload),
            Status::kSuccess);
  const auto text = FormatVectorText(payload);

  ASSERT_TRUE(text.HasValue());
  EXPECT_EQ(text.Value(), "[3,-0.5,0]");
  EXPECT_EQ(ParseVectorText("[0x-1]", 1, &payload), Status::kInvalidArgument);
  EXPECT_EQ(ParseVectorText("[1e60]", 1, &payload), Status::kInvalidArgument);
  EXPECT_EQ(ParseVectorText("[0x1p200]", 1, &payload),
            Status::kInvalidArgument);
  EXPECT_EQ(ParseVectorText("[0x1p2000]", 1, &payload),
            Status::kInvalidArgument);

  ASSERT_EQ(ParseVectorText("[0x1p-150,0x1p-200,0x1p-2000]", 3, &payload),
            Status::kSuccess);
  const auto hex_underflow = FormatVectorText(payload);
  ASSERT_TRUE(hex_underflow.HasValue());
  EXPECT_EQ(hex_underflow.Value(), "[0,0,0]");
}

TEST(RowTest, VectorTextKeepsDecimalPointUnderCommaLocale) {
  struct Comma : std::numpunct<char> {
    char do_decimal_point() const override { return ','; }
  };
  const auto previous =
      std::locale::global(std::locale(std::locale::classic(), new Comma));
  const ScopeExit restore([&] { std::locale::global(previous); });
  std::string payload;

  ASSERT_EQ(ParseVectorText("[+1.5,-2.5e0]", 2, &payload), Status::kSuccess);
  const auto text = FormatVectorText(payload);

  ASSERT_TRUE(text.HasValue());
  EXPECT_EQ(text.Value(), "[1.5,-2.5]");
  EXPECT_EQ(ParseVectorText("[+-1]", 1, &payload), Status::kInvalidArgument);
}

TEST(RowTest, SplitVectorFileReaderRejectsCorruptRowCountBeforeResize) {
  const std::filesystem::path path = std::filesystem::temp_directory_path() /
                                     ("split_vec_corrupt_" + RandomString());
  const ScopeExit cleanup_path([&] {
    std::error_code ec;
    std::filesystem::remove(path, ec);
  });
  SplitVectorBlock block;
  block.dim = 16000;
  block.row_count = 0;
  ASSERT_EQ(block.WriteToFile(path.string(), {}, 1), Status::kSuccess);

  std::string raw;
  {
    std::ifstream in(path, std::ios::binary);
    ASSERT_TRUE(in.good());
    raw.assign(std::istreambuf_iterator<char>(in),
               std::istreambuf_iterator<char>());
  }
  ASSERT_EQ(raw.size(), 32U);

  const uint32_t huge_rows = 0xFFFFFFFFU;
  std::memcpy(raw.data() + 12, &huge_rows, sizeof(huge_rows));
  {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(out.good());
    out.write(raw.data(), static_cast<std::streamsize>(raw.size()));
  }

  const auto mismatch_or = SplitVectorFileReader::Open(path.string());

  EXPECT_FALSE(mismatch_or.HasValue());
  EXPECT_EQ(mismatch_or.GetStatus().GetCode(), StatusCode::kCorrupt);

  const uint64_t per_row_bytes =
      static_cast<uint64_t>(sizeof(uint64_t) + sizeof(uint32_t)) + 2 +
      (3 * sizeof(double)) + (uint64_t{16000} * sizeof(uint16_t));
  const uint64_t forged_lo_offset =
      32ULL + (static_cast<uint64_t>(huge_rows) * per_row_bytes);
  std::memcpy(raw.data() + 16, &forged_lo_offset, sizeof(forged_lo_offset));
  {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(out.good());
    out.write(raw.data(), static_cast<std::streamsize>(raw.size()));
  }

  const auto truncated_or = SplitVectorFileReader::Open(path.string());

  EXPECT_FALSE(truncated_or.HasValue());
  EXPECT_EQ(truncated_or.GetStatus().GetCode(), StatusCode::kCorrupt);
}

TEST(RowTest, SplitVectorFileReaderRejectsCorruptNormAndErrBounds) {
  const std::filesystem::path path = std::filesystem::temp_directory_path() /
                                     ("split_vec_bounds_" + RandomString());
  const ScopeExit cleanup_path([&] {
    std::error_code ec;
    std::filesystem::remove(path, ec);
  });
  const std::array<float, 2> vec = {1.0F, 0.1F};
  std::string payload;
  ASSERT_EQ(EncodeVectorPayload(vec, &payload), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(
      SplitVectorBlock, block,
      SplitVectorBlock::Build(2, {std::string_view(payload)}));
  ASSERT_EQ(block.WriteToFile(path.string(), {{1, 0}}, 1), Status::kSuccess);

  std::string valid_raw;
  {
    std::ifstream in(path, std::ios::binary);
    ASSERT_TRUE(in.good());
    valid_raw.assign(std::istreambuf_iterator<char>(in),
                     std::istreambuf_iterator<char>());
  }
  // Layout after 32-byte header for 1 row:
  // keys (12) + nulls (1) + is_zero (1) = 14 -> doubles start at offset 46.
  constexpr size_t kDoublesOff = 32 + 12 + 1 + 1;
  ASSERT_GE(valid_raw.size(), kDoublesOff + (3 * sizeof(double)));

  auto patch_and_open = [&](double n_lo, double n_hi, double eb) {
    std::string raw = valid_raw;
    std::memcpy(raw.data() + kDoublesOff, &n_lo, sizeof(double));
    std::memcpy(raw.data() + kDoublesOff + sizeof(double), &n_hi,
                sizeof(double));
    std::memcpy(raw.data() + kDoublesOff + (2 * sizeof(double)), &eb,
                sizeof(double));
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(raw.data(), static_cast<std::streamsize>(raw.size()));
    out.close();
    return SplitVectorFileReader::Open(path.string());
  };

  // Shrink norms below ||hi|| with err_bound=0 (would forge [0, 0] distance).
  const auto shrunk = patch_and_open(1e-12, 1e-12, 0.0);
  EXPECT_FALSE(shrunk.HasValue());
  EXPECT_EQ(shrunk.GetStatus().GetCode(), StatusCode::kCorrupt);

  // Inverted interval norm_lo > norm_hi.
  const auto inverted = patch_and_open(2.0, 1.0, 0.1);
  EXPECT_FALSE(inverted.HasValue());
  EXPECT_EQ(inverted.GetStatus().GetCode(), StatusCode::kCorrupt);

  // Negative / non-finite err_bound.
  const auto neg_err = patch_and_open(0.9, 1.1, -0.01);
  EXPECT_FALSE(neg_err.HasValue());
  EXPECT_EQ(neg_err.GetStatus().GetCode(), StatusCode::kCorrupt);

  const auto nan_err =
      patch_and_open(0.9, 1.1, std::numeric_limits<double>::quiet_NaN());
  EXPECT_FALSE(nan_err.HasValue());
  EXPECT_EQ(nan_err.GetStatus().GetCode(), StatusCode::kCorrupt);

  // Inflated norm_lo above ||hi|| + err_bound.
  const auto inflated = patch_and_open(100.0, 100.0, 0.0);
  EXPECT_FALSE(inflated.HasValue());
  EXPECT_EQ(inflated.GetStatus().GetCode(), StatusCode::kCorrupt);
}

TEST(RowTest, DeserializeBoundedRejectsDeeplyNestedStruct) {
  Schema sc("t", {Column("s", ValueType::kStruct)});
  // Construct a serialized row with 40 nested single-field structs
  // (exceeding Value::kMaxArrayNestingDepth == 32).
  // Format: [1-byte has_null_map=0] then 40 nested kStruct headers:
  //   u32(field_count=1) + u16(name_len=0) + u8(present=1) + u8(type=kStruct)
  // terminated by a leaf kInt64 (8 bytes).
  constexpr size_t kDepth = Value::kMaxArrayNestingDepth + 8;
  std::string raw;
  raw.push_back(0);  // no null bitmap
  const auto kStructTag = static_cast<uint8_t>(
      (static_cast<uint8_t>(ValueType::kStruct) & 0x07U) |
      ((static_cast<uint8_t>(ValueType::kStruct) & 0x08U) << 3U));
  const auto kInt64Tag = static_cast<uint8_t>(ValueType::kInt64);
  for (size_t i = 0; i < kDepth; ++i) {
    std::array<char, 4> fc{};
    SerializeU32(fc.data(), 1U);
    raw.append(fc.data(), 4);
    std::array<char, 2> nl{};
    SerializeSlot(nl.data(), 0U);
    raw.append(nl.data(), 2);
    raw.push_back(1);  // present
    raw.push_back(static_cast<char>(i + 1 < kDepth ? kStructTag : kInt64Tag));
  }
  std::array<char, 8> leaf{};
  raw.append(leaf.data(), 8);

  Row out;
  EXPECT_THROW((void)out.DeserializeBounded(raw.data(), raw.size(), sc),
               std::runtime_error);
}

TEST(RowTest, SplitVectorOpenRejectsSpoofedLoAllZeroAndTruncatedLoStream) {
  const std::filesystem::path path = std::filesystem::temp_directory_path() /
                                     ("split_vec_lo_size_" + RandomString());
  const ScopeExit cleanup_path([&] {
    std::error_code ec;
    std::filesystem::remove(path, ec);
  });
  const std::array<float, 2> vec = {1.0F, 0.1F};
  std::string payload;
  ASSERT_EQ(EncodeVectorPayload(vec, &payload), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(
      SplitVectorBlock, block,
      SplitVectorBlock::Build(2, {std::string_view(payload)}));
  ASSERT_FALSE(block.lo_all_zero);
  ASSERT_EQ(block.WriteToFile(path.string(), {{1, 0}}, 1), Status::kSuccess);

  std::string valid_raw;
  {
    std::ifstream in(path, std::ios::binary);
    ASSERT_TRUE(in.good());
    valid_raw.assign(std::istreambuf_iterator<char>(in),
                     std::istreambuf_iterator<char>());
  }

  // Spoofing lo_all_zero from 0 to 1 while leaving lo_stream bytes present.
  {
    std::string spoofed = valid_raw;
    // SplitFileHeader: magic(4)+version(4)+dim(2)+lo_all_zero(1) -> offset 10.
    ASSERT_EQ(static_cast<uint8_t>(spoofed[10]), 0U);
    spoofed[10] = 1;
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(spoofed.data(), static_cast<std::streamsize>(spoofed.size()));
    out.close();
    const auto opened = SplitVectorFileReader::Open(path.string());
    EXPECT_FALSE(opened.HasValue());
    EXPECT_EQ(opened.GetStatus().GetCode(), StatusCode::kCorrupt);
  }

  // Truncating inside lo_stream.
  {
    std::string truncated = valid_raw.substr(0, valid_raw.size() - 2);
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(truncated.data(), static_cast<std::streamsize>(truncated.size()));
    out.close();
    const auto opened = SplitVectorFileReader::Open(path.string());
    EXPECT_FALSE(opened.HasValue());
    EXPECT_EQ(opened.GetStatus().GetCode(), StatusCode::kCorrupt);
  }
}

TEST(RowTest, SplitVectorFileReaderMovedFromResetsBlockDimensions) {
  const std::filesystem::path path = std::filesystem::temp_directory_path() /
                                     ("split_vec_move_" + RandomString());
  const ScopeExit cleanup_path([&] {
    std::error_code ec;
    std::filesystem::remove(path, ec);
  });
  const std::array<float, 2> vec = {1.0F, 0.1F};
  std::string payload;
  ASSERT_EQ(EncodeVectorPayload(vec, &payload), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(
      SplitVectorBlock, block,
      SplitVectorBlock::Build(2, {std::string_view(payload)}));
  ASSERT_EQ(block.WriteToFile(path.string(), {{1, 0}}, 7), Status::kSuccess);

  ASSIGN_OR_ASSERT_FAIL(SplitVectorFileReader, reader,
                        SplitVectorFileReader::Open(path.string()));
  SplitVectorFileReader moved(std::move(reader));

  EXPECT_EQ(moved.Dimension(), 2U);
  EXPECT_EQ(moved.RowCount(), 1U);
  EXPECT_EQ(moved.CheckpointLSN(), 7U);
  // Moving a split-vector reader deliberately empties the source.
  // NOLINTBEGIN(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
  EXPECT_EQ(reader.Dimension(), 0U);
  EXPECT_EQ(reader.RowCount(), 0U);
  EXPECT_EQ(reader.CheckpointLSN(), 0U);
  // NOLINTEND(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
}

TEST(RowTest, DateRowDecodeRejectsOutOfRangeDays) {
  Schema sc("t", {Column("d", ValueType::kDate)});
  std::string raw;
  raw.push_back(0);  // no null bitmap
  std::array<char, 8> days_buf{};
  SerializeInteger(days_buf.data(), std::numeric_limits<int64_t>::max());
  raw.append(days_buf.data(), 8);

  Value v;
  EXPECT_EQ(
      v.TryDeserialize(days_buf.data(), ValueType::kDate).GetStatus().GetCode(),
      StatusCode::kCorrupt);

  Row row;
  EXPECT_EQ(row.TryDeserialize(raw.data(), sc).GetStatus().GetCode(),
            StatusCode::kCorrupt);

  EXPECT_EQ(Row::TryPeekInteger(raw.data(), sc, 0).GetStatus().GetCode(),
            StatusCode::kCorrupt);
}

TEST(RowTest, MixedArrayStructNestingSharesUnifiedDepthLimit) {
  // Build 17 alternating ARRAY<STRUCT<...>> layers (total depth 34 > 32).
  Value cur(int64_t{42});
  for (int i = 0; i < 17; ++i) {
    cur = Value::Struct({{"f", std::move(cur)}});
    cur = Value::Array({std::move(cur)}, "STRUCT");
  }

  EXPECT_EQ(cur.CheckSerializable().GetCode(), StatusCode::kTooBigData);

  // Manually encode the alternating ARRAY/STRUCT payload for row format and
  // verify TryDeserialize rejects it as kCorrupt.
  std::string raw;
  const auto kArrayTag = static_cast<uint8_t>(
      (static_cast<uint8_t>(ValueType::kArray) & 0x07U) |
      ((static_cast<uint8_t>(ValueType::kArray) & 0x08U) << 3U));
  const auto kStructTag = static_cast<uint8_t>(
      (static_cast<uint8_t>(ValueType::kStruct) & 0x07U) |
      ((static_cast<uint8_t>(ValueType::kStruct) & 0x08U) << 3U));
  const auto kInt64Tag = static_cast<uint8_t>(ValueType::kInt64);
  for (int i = 0; i < 17; ++i) {
    std::array<char, 4> c4{};
    SerializeU32(c4.data(), 1U);
    raw.append(c4.data(), 4);
    std::array<char, 2> sl{};
    SerializeSlot(sl.data(), 0U);
    raw.append(sl.data(), 2);
    raw.push_back(1);  // present
    raw.push_back(static_cast<char>(kStructTag));

    raw.append(c4.data(), 4);
    raw.append(sl.data(), 2);
    raw.push_back(1);  // present
    raw.push_back(static_cast<char>(i + 1 < 17 ? kArrayTag : kInt64Tag));
  }
  std::array<char, 8> leaf{};
  raw.append(leaf.data(), 8);

  Value decoded;
  EXPECT_EQ(decoded.TryDeserialize(raw.data(), ValueType::kArray)
                .GetStatus()
                .GetCode(),
            StatusCode::kCorrupt);
}

TEST(RowTest, StructMixedIntDoubleTryLessAndTryGreaterAreExact) {
  const uint64_t exact_plus_one = (uint64_t{1} << 53) + 1;
  Value u_val(static_cast<int64_t>(exact_plus_one));
  u_val.SetUnsigned();
  const Value s_uint = Value::Struct({{"x", std::move(u_val)}});
  const Value s_dbl =
      Value::Struct({{"x", Value(static_cast<double>(uint64_t{1} << 53))}});

  ASSIGN_OR_ASSERT_FAIL(bool, lt_ud, s_uint.TryLess(s_dbl));
  ASSIGN_OR_ASSERT_FAIL(bool, gt_ud, s_uint.TryGreater(s_dbl));
  ASSIGN_OR_ASSERT_FAIL(bool, lt_du, s_dbl.TryLess(s_uint));
  ASSIGN_OR_ASSERT_FAIL(bool, gt_du, s_dbl.TryGreater(s_uint));
  EXPECT_FALSE(lt_ud);
  EXPECT_TRUE(gt_ud);
  EXPECT_TRUE(lt_du);
  EXPECT_FALSE(gt_du);

  const Value s_nan =
      Value::Struct({{"x", Value(std::numeric_limits<double>::quiet_NaN())}});
  const Value s_int = Value::Struct({{"x", Value(int64_t{5})}});
  ASSIGN_OR_ASSERT_FAIL(bool, nan_lt, s_nan.TryLess(s_int));
  ASSIGN_OR_ASSERT_FAIL(bool, nan_gt, s_nan.TryGreater(s_int));
  ASSIGN_OR_ASSERT_FAIL(bool, int_lt, s_int.TryLess(s_nan));
  ASSIGN_OR_ASSERT_FAIL(bool, int_gt, s_int.TryGreater(s_nan));
  EXPECT_TRUE(nan_lt);
  EXPECT_FALSE(nan_gt);
  EXPECT_FALSE(int_lt);
  EXPECT_TRUE(int_gt);
}

TEST(RowTest, TryPeekIntegerRejectsCorruptOutOfLineRefs) {
  Schema sc("t",
            {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar),
             Column("c", ValueType::kVarChar), Column("d", ValueType::kInt64)});

  OutOfLineValueId id1;
  id1.bytes[0] = 1;
  OutOfLineValueId id2;
  id2.bytes[0] = 2;

  auto build_image = [&](slot_t ref_col0, slot_t ref_col1,
                         OutOfLineValueId ref_id0, uint64_t ref_len0) {
    std::string buf;
    auto append_slot = [&](slot_t v) {
      char tmp[sizeof(slot_t)];
      SerializeSlot(tmp, v);
      buf.append(tmp, sizeof(slot_t));
    };
    auto append_u64 = [&](uint64_t v) {
      char tmp[sizeof(uint64_t)];
      SerializeU64(tmp, v);
      buf.append(tmp, sizeof(uint64_t));
    };
    append_slot(kRowExtHeaderSentinel);
    buf.push_back(static_cast<char>(kRowOutOfLineFormatVersion));
    append_slot(4);  // col_count = 4, no null bitmap
    append_slot(2);  // ref_count = 2

    append_slot(ref_col0);
    buf.append(reinterpret_cast<const char*>(ref_id0.bytes.data()),
               OutOfLineValueId::kByteSize);
    append_u64(ref_len0);

    append_slot(ref_col1);
    buf.append(reinterpret_cast<const char*>(id2.bytes.data()),
               OutOfLineValueId::kByteSize);
    append_u64(100);

    char vbuf[16];
    size_t n0 = Value(int64_t{111}).Serialize(vbuf);
    buf.append(vbuf, n0);
    size_t n3 = Value(int64_t{222}).Serialize(vbuf);
    buf.append(vbuf, n3);
    return buf;
  };

  const std::string valid_img = build_image(1, 2, id1, 100);
  const auto valid_peek = Row::TryPeekInteger(valid_img.data(), sc, 3);
  ASSERT_TRUE(valid_peek.HasValue());
  EXPECT_EQ(valid_peek.Value(), std::optional<int64_t>{222});

  const std::string descending_img = build_image(2, 1, id1, 100);
  EXPECT_EQ(Row::TryPeekInteger(descending_img.data(), sc, 3).GetStatus(),
            Status::kCorrupt);

  const std::string non_eligible_img = build_image(0, 2, id1, 100);
  EXPECT_EQ(Row::TryPeekInteger(non_eligible_img.data(), sc, 3).GetStatus(),
            Status::kCorrupt);

  OutOfLineValueId zero_id;
  const std::string zero_id_img = build_image(1, 2, zero_id, 100);
  EXPECT_EQ(Row::TryPeekInteger(zero_id_img.data(), sc, 3).GetStatus(),
            Status::kCorrupt);

  const std::string zero_len_img = build_image(1, 2, id1, 0);
  EXPECT_EQ(Row::TryPeekInteger(zero_len_img.data(), sc, 3).GetStatus(),
            Status::kCorrupt);
}

}  // namespace tinylamb
