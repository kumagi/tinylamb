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

#include "type/value.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <numeric>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/log_message.hpp"
#include "common/value_type.hpp"
#include "gtest/gtest.h"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/function.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/vector.hpp"

namespace tinylamb {

TEST(ValueAuditTest, MoveStringLeavesNullAndKeepsExactBorrowedSlice) {
  for (size_t length : {size_t{3}, size_t{2048}}) {
    const std::string text(length, 'a');
    Value original{std::string(text)};
    Value shared = original;
    EXPECT_EQ(shared.MoveString(), text);
    EXPECT_TRUE(shared.IsNull());
    EXPECT_EQ(original.AsStringView(), text);
    auto moved = original.MoveString();
    EXPECT_EQ(moved, text);
    moved.clear();
    moved.shrink_to_fit();
    EXPECT_TRUE(original.IsNull());
    Value borrowed;
    borrowed.type = ValueType::kVarChar;
    borrowed.value.varchar_value = text;
    EXPECT_EQ(borrowed.MoveString(), text);
    EXPECT_TRUE(borrowed.IsNull());
    Value sliced{std::string(text)};
    sliced.value.varchar_value = sliced.AsStringView().substr(1);
    EXPECT_EQ(sliced.MoveString(), text.substr(1));
    EXPECT_TRUE(sliced.IsNull());
  }
}

TEST(ValueAuditTest, BufferKeyEncodingMatchesAllocatingEncoding) {
  for (const Value& value :
       {Value(), Value::Array({Value(), Value(7), Value("x")}, "STRING"),
        Value::Array({Value::Array({Value(1), Value()}, "INT64")},
                     "ARRAY<INT64>")}) {
    const auto encoded = value.TryEncodeMemcomparableFormat();
    ASSERT_TRUE(encoded.HasValue());
    std::string buffer(encoded.Value().size(), '\0');
    EXPECT_NO_THROW(EXPECT_EQ(value.EncodeMemcomparableFormatTo(buffer.data()),
                              buffer.size()));
    EXPECT_EQ(buffer, encoded.Value());
  }
}

TEST(ValueAuditTest, ExistingArrayDecoderBoundsRejectHugeCountsAndDepth) {
  std::array<char, 4> huge_count{
      static_cast<char>(0xff), static_cast<char>(0xff), static_cast<char>(0xff),
      static_cast<char>(0xff)};
  Value decoded;
  EXPECT_FALSE(
      decoded.TryDeserialize(huge_count.data(), ValueType::kArray).HasValue());
  EXPECT_FALSE(Value::TrySkipSerialized(huge_count.data(), ValueType::kArray)
                   .HasValue());
  Value nested = Value::Array({}, "INT64");
  for (int depth = 0; depth < 40; ++depth) {
    nested = Value::Array({nested}, "ARRAY");
  }
  std::string buffer(nested.Size(), '\0');
  nested.Serialize(buffer.data());
  EXPECT_FALSE(
      decoded.TryDeserialize(buffer.data(), ValueType::kArray).HasValue());
  EXPECT_FALSE(
      Value::TrySkipSerialized(buffer.data(), ValueType::kArray).HasValue());
  const Value shallow = Value::Array({Value(1)}, "INT64");
  buffer.resize(shallow.Size());
  shallow.Serialize(buffer.data());
  EXPECT_TRUE(
      decoded.TryDeserialize(buffer.data(), ValueType::kArray).HasValue());
  // Writing a too-deep array must be rejected up front so it can never be
  // persisted and then become permanently unreadable.
  EXPECT_EQ(nested.CheckSerializable().GetCode(), StatusCode::kTooBigData);
  EXPECT_EQ(shallow.CheckSerializable(), Status::kSuccess);
}

TEST(ValueTest, Constructor_Default_CreatesNullValue) {
  Value v;

  EXPECT_EQ(v.type, ValueType::kNull);
}

TEST(ValueTest, AddAndSubtract_WithIntegers_ComputesExpectedResults) {
  Value v1(1);
  Value v2(2);
  Value v3(3);
  Value v4(4);

  Value add_result = v2 + v3;
  Value sub_result = v3 - v4;

  EXPECT_EQ(v1, Value(1));
  EXPECT_EQ(add_result, Value(5));
  EXPECT_EQ(sub_result, Value(-1));
}

namespace {

void SerializeDeserializeTest(const Value& v) {
  std::string buff;
  const size_t estimated_footprint = v.Size();
  buff.resize(estimated_footprint);
  ASSERT_EQ(estimated_footprint, v.Serialize(buff.data()));

  Value another;
  ASSERT_NE(v, another);
  another.Deserialize(buff.data(), v.type);

  ASSERT_EQ(v, another);
}

TEST(ValueTest, SerializeDeserialize_DiverseTypes_PreservesValues) {
  Value v_int(1);
  Value v_int64(301L);
  Value v_str("hello");
  Value v_double(439.3);

  SerializeDeserializeTest(v_int);
  SerializeDeserializeTest(v_int64);
  SerializeDeserializeTest(v_str);
  SerializeDeserializeTest(v_double);
}

TEST(ValueTest,
     SerializeDeserialize_DateAndBinaryAndLongVarchar_PreservesValues) {
  Value v_date = Value::Date("2020-01-02");
  Value v_empty("");
  const std::string binary("\x00\x01\xff embedded \x00 nulls", 20);
  Value v_binary{std::string(binary)};
  const std::string long_text(1000, 'x');
  Value v_long{std::string(long_text)};

  SerializeDeserializeTest(v_date);
  SerializeDeserializeTest(v_empty);
  SerializeDeserializeTest(v_binary);
  SerializeDeserializeTest(v_long);
}

TEST(ValueTest, ArrayCopiesSurviveScalarOverwritesAndConcurrentOwners) {
  const Value array = Value::Array(
      {Value::Array({Value(7), Value("owned string payload")}, "INT64"),
       Value(9)},
      "ARRAY<INT64>");
  Value original = array;
  Value copied = original;
  original = Value(42);
  Value moved = std::move(copied);
  ASSERT_EQ(moved.ArrayElements().size(), 2U);
  EXPECT_EQ(moved.ArrayElements()[0].ArrayElements()[1],
            Value("owned string payload"));
  // Replacing a retained array payload with a string, then another array,
  // exercises all lifetime transitions independently of the current tag.
  original = Value("replacement string");
  original = moved;
  moved = Value();
  EXPECT_EQ(original.ArrayElements()[1], Value(9));
  std::vector<std::thread> workers;
  workers.reserve(4);
  for (int worker = 0; worker < 4; ++worker) {
    workers.emplace_back([array] {
      for (int i = 0; i < 1000; ++i) {
        Value copy = array;
        Value second = copy;
        copy = Value(i);
        copy = second;
        second = Value("scalar");
        EXPECT_EQ(copy.ArrayElements()[0].ArrayElements()[0], Value(7));
      }
    });
  }
  for (auto& worker : workers) {
    worker.join();
  }
}

TEST(ValueTest, Array_RoundTripSerializationAndMemcomparable_PreservesArray) {
  const Value array =
      Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64");

  const std::string encoded = array.EncodeMemcomparableFormat();
  Value decoded;
  size_t decoded_size = decoded.DecodeMemcomparableFormat(encoded);

  ASSERT_TRUE(array.IsArray());
  EXPECT_EQ(array.ArrayElementSqlType(), "INT64");
  ASSERT_EQ(array.ArrayElements().size(), 2);
  EXPECT_EQ(array.ArrayElements()[0], Value(int64_t{1}));
  EXPECT_EQ(array.ArrayElements()[1], Value(int64_t{2}));
  SerializeDeserializeTest(array);
  ASSERT_GT(decoded_size, 0U);
  EXPECT_EQ(decoded, array);
}

TEST(ValueTest, ArrayEquality_TreatsDocumentedTypeSynonymsAsEqual) {
  // DOUBLE/FLOAT64, BIGINT/INT64 and STRING(n)/STRING are spellings of the
  // same element type: `=` must be transitive across them. The raw-spelling
  // comparison used to make element-wise identical arrays compare unequal.
  const Value double_spelled =
      Value::Array({Value(1.5), Value(-2.0)}, "DOUBLE");
  const Value float64_spelled =
      Value::Array({Value(1.5), Value(-2.0)}, "FLOAT64");
  EXPECT_TRUE(double_spelled == float64_spelled);
  EXPECT_FALSE(double_spelled != float64_spelled);
  EXPECT_EQ(std::hash<Value>()(double_spelled),
            std::hash<Value>()(float64_spelled));
  // Ordering agrees with equality: neither side is less or greater.
  EXPECT_FALSE(double_spelled.TryLess(float64_spelled).Value());
  EXPECT_FALSE(double_spelled.TryGreater(float64_spelled).Value());

  const Value bigint_spelled = Value::Array({Value(int64_t{7})}, "BIGINT");
  const Value int64_spelled = Value::Array({Value(int64_t{7})}, "INT64");
  EXPECT_TRUE(bigint_spelled == int64_spelled);

  const Value string_n = Value::Array({Value("x")}, "STRING(10)");
  const Value string_plain = Value::Array({Value("x")}, "STRING");
  EXPECT_TRUE(string_n == string_plain);

  // BOOL and BYTES deliberately stay distinct from their storage cousins.
  const Value bool_tagged = Value::Array({Value(int64_t{1})}, "BOOL");
  EXPECT_FALSE(bool_tagged == int64_spelled);
  const Value bytes_tagged = Value::Array({Value("x")}, "BYTES");
  EXPECT_FALSE(bytes_tagged == string_plain);
}

TEST(ValueTest, ArrayElementTypeMismatchHasTotalOrder) {
  // Distinct canonical element types used to make both TryLess and
  // TryGreater return false, so all five comparisons were false and the
  // ordering was not strict weak. CompareForOrderBy already breaks the tie
  // by type name; the Try* paths must agree with it.
  const Value doubles = Value::Array({Value(1.5)}, "DOUBLE");
  const Value ints = Value::Array({Value(int64_t{1})}, "INT64");
  EXPECT_FALSE(doubles == ints);
  const bool doubles_less = doubles.TryLess(ints).Value();
  const bool doubles_greater = doubles.TryGreater(ints).Value();
  EXPECT_NE(doubles_less, doubles_greater);
  EXPECT_EQ(ints.TryLess(doubles).Value(), doubles_greater);
  EXPECT_EQ(ints.TryGreater(doubles).Value(), doubles_less);
  EXPECT_EQ(doubles_less, CompareForOrderBy(doubles, ints) < 0);
}

TEST(ValueTest, CollationSetterRejectsUnknownTags) {
  Value value("text");
  EXPECT_TRUE(value.SetCollation(2));
  EXPECT_FALSE(value.SetCollation(6));
  EXPECT_FALSE(value.SetCollation(255));
  EXPECT_EQ(value.Collation(), 2);
  EXPECT_EQ(value.WithCollation(255).Collation(), 2);
  // Tag 3 is the UINT64 marker and is rejected for non-INT64 values.
  EXPECT_FALSE(value.SetCollation(3));
  EXPECT_EQ(value.Collation(), 2);
  EXPECT_FALSE(value.IsUnsigned());
  // Tag 4 is the INT64 STRUCT-BOOL marker; the retired VARCHAR INTERVAL tag
  // is rejected.
  EXPECT_FALSE(value.SetCollation(4));
  EXPECT_EQ(value.Collation(), 2);
  EXPECT_FALSE(value.IsInterval());
  EXPECT_TRUE(value.SetCollation(5));
  EXPECT_EQ(value.Collation(), 5);
  EXPECT_FALSE(value.IsVector());
  EXPECT_TRUE(value.IsJson());
  EXPECT_FALSE(value.IsUnsigned());

  Value int_val(int64_t{7});
  EXPECT_FALSE(int_val.SetCollation(1));
  EXPECT_FALSE(int_val.SetCollation(2));
  EXPECT_FALSE(int_val.SetCollation(5));
  EXPECT_TRUE(int_val.SetCollation(3));
  EXPECT_TRUE(int_val.IsUnsigned());
  EXPECT_TRUE(int_val.SetCollation(4));
  EXPECT_TRUE(int_val.SetCollation(0));

  Value bytes_val = Value::Bytes("abc");
  EXPECT_FALSE(bytes_val.SetCollation(2));
  EXPECT_FALSE(bytes_val.SetCollation(3));
  EXPECT_FALSE(bytes_val.SetCollation(4));
  EXPECT_TRUE(bytes_val.SetCollation(5));
  EXPECT_TRUE(bytes_val.IsVector());

  Value dbl_val(1.5);
  EXPECT_FALSE(dbl_val.SetCollation(2));
  EXPECT_FALSE(dbl_val.SetCollation(3));

  Value num_val = Value::Numeric(Numeric128::FromInt64(1));
  EXPECT_FALSE(num_val.SetCollation(2));
  EXPECT_FALSE(num_val.SetCollation(3));

  // NULL preserves round-trip tags without activating non-NULL predicates.
  Value null_value;
  EXPECT_TRUE(null_value.WithCollation(3).IsNull());
  EXPECT_EQ(null_value.WithCollation(3).Collation(), 0);
  EXPECT_TRUE(null_value.SetCollation(3));
  EXPECT_FALSE(null_value.IsUnsigned());
}

TEST(ValueTest, ArrayEncoderDecoderRoundTripPreservesCollation) {
  // Encoder writes the collation tag for arrays too; the Decoder used to
  // overwrite it with the fresh Value::Array's tag (0) on move-assign.
  const Value original =
      Value::Array({Value(int64_t{1}), Value("x")}, "INT64").WithCollation(2);
  std::stringstream stream;
  Encoder encoder(stream);
  encoder << original;
  Value restored;
  Decoder decoder(stream);
  decoder >> restored;
  ASSERT_FALSE(decoder.Failed());
  EXPECT_EQ(restored.Collation(), original.Collation());
  EXPECT_EQ(restored, original);
}

TEST(ValueTest, LessThan_DiverseTypes_ReturnsTrueWhenSmaller) {
  Value int_small(1);
  Value int_large(2);
  Value dbl_small(-123.0);
  Value dbl_large(23.0);
  Value str_small("abc");
  Value str_large("d");

  EXPECT_TRUE(int_small < int_large);
  EXPECT_TRUE(dbl_small < dbl_large);
  EXPECT_TRUE(str_small < str_large);
}

TEST(ValueTest, CopyConstructor_WithVarchar_OwnsIndependentCopy) {
  std::string backing = "statistics-boundary";
  Value borrowed;
  borrowed.type = ValueType::kVarChar;
  borrowed.value.varchar_value = backing;

  Value copied = borrowed;
  backing.assign("overwritten");

  EXPECT_EQ(copied.value.varchar_value, "statistics-boundary");
}

TEST(ValueTest, Deserialize_VarcharFromBuffer_OwnsDecodedPayload) {
  const Value original(std::string("page-payload"));
  std::string buffer(original.Size(), '\0');
  size_t written = original.Serialize(buffer.data());

  Value restored;
  restored.Deserialize(buffer.data(), ValueType::kVarChar);
  buffer.assign(buffer.size(), '#');

  ASSERT_EQ(written, buffer.size());
  EXPECT_EQ(restored.value.varchar_value, "page-payload");
  EXPECT_EQ(restored.owned_data, "page-payload");
}

TEST(ValueTest, StringCopiesDetachBeforeMutationAndDecode) {
  for (const std::string& text :
       {std::string("small"), std::string(200, 'x')}) {
    const Value original{std::string(text)};
    const std::hash<Value> hash;
    // The engine owns its VARCHAR hash (value.cpp HashStringView); pin
    // consistency against an equal-bytes Value, not std::hash<string_view>.
    const size_t expected_hash = hash(Value(std::string(text)));
    EXPECT_EQ(hash(original), expected_hash);
    Value copied = original;
    copied.CopyFromStringView(copied.AsStringView().substr(1));
    EXPECT_EQ(copied.AsStringView(), std::string_view(text).substr(1));
    EXPECT_EQ(hash(copied),
              hash(Value(std::string(std::string_view(text).substr(1)))));
    EXPECT_EQ(hash(original), expected_hash);
    EXPECT_EQ(original.AsStringView(), text);

    Value decoded = original;
    const Value replacement(std::string("replacement"));
    std::string buffer(replacement.Size(), '\0');
    replacement.Serialize(buffer.data());
    ASSERT_TRUE(
        decoded.TryDeserialize(buffer.data(), ValueType::kVarChar).HasValue());
    EXPECT_EQ(decoded.AsStringView(), "replacement");
    EXPECT_EQ(hash(decoded), hash(replacement));
    EXPECT_EQ(original.AsStringView(), text);

    Value taken = original;
    EXPECT_EQ(taken.MoveString(), text);
    EXPECT_EQ(original.AsStringView(), text);
    taken.SetInt64(17);
    taken.SetString(std::string("reused"));
    EXPECT_EQ(taken.AsStringView(), "reused");
    EXPECT_EQ(original.AsStringView(), text);

    std::vector<std::thread> workers;
    workers.reserve(4);
    for (size_t worker = 0; worker < 4; ++worker) {
      workers.emplace_back([&original, &text, &hash, expected_hash] {
        for (size_t i = 0; i < 1000; ++i) {
          Value local = original;
          local.CopyFromStringView("thread-local");
          EXPECT_EQ(local.AsStringView(), "thread-local");
          EXPECT_EQ(original.AsStringView(), text);
          EXPECT_EQ(hash(original), expected_hash);
          EXPECT_EQ(hash(local), hash(Value("thread-local")));
        }
      });
    }
    for (auto& worker : workers) {
      worker.join();
    }
  }
}

TEST(ValueTest, StringHashChecksBorrowedSlicesAndRetainedMutableReferences) {
  const std::hash<Value> hash;
  Value owned("abcdef");
  const uint64_t original = hash(owned);
  Value slice = owned;
  slice.value.varchar_value = owned.AsStringView().substr(1, 3);
  EXPECT_EQ(hash(slice), hash(Value("bcd")));
  EXPECT_EQ(hash(owned), original);
  Value borrowed;
  borrowed.type = ValueType::kVarChar;
  borrowed.value.varchar_value = owned.AsStringView();
  EXPECT_EQ(hash(borrowed), original);
  Value mutable_value("alpha");
  std::string& text = mutable_value.owned_data.Mutable();
  mutable_value.value.varchar_value = text;
  EXPECT_EQ(hash(mutable_value), hash(Value("alpha")));
  text[0] = 'o';
  EXPECT_EQ(hash(mutable_value), hash(Value("olpha")));
  mutable_value.CopyFromStringView("gamma");
  EXPECT_EQ(hash(mutable_value), hash(Value("gamma")));
  text[0] = 'l';
  EXPECT_EQ(hash(mutable_value), hash(Value("lamma")));
  const auto taken = mutable_value.MoveString();
  EXPECT_EQ(taken, "lamma");
  mutable_value.CopyFromStringView("delta");
  EXPECT_EQ(hash(mutable_value), hash(Value("delta")));
  text[0] = 'f';
  EXPECT_EQ(hash(mutable_value), hash(Value("felta")));
  const Value interval = Value::Interval(IntervalValue::Parse("1-0 0 0:0:0"));
  const Value same_interval =
      Value::Interval(IntervalValue::Parse("01-00 0 00:00:00"));
  EXPECT_EQ(interval, same_interval);
  EXPECT_EQ(hash(interval), hash(same_interval));
}

TEST(ValueTest, SharedPayloadChangesBetweenStringsArraysAndScalars) {
  const Value original =
      Value::Array({Value("nested text"), Value()}, "STRING");
  Value shared = original;
  shared.SetInt64(17);
  // Reuse a scalar slot whose old owner is still an array. The string view
  // may refer into that old array, so capture its bytes before releasing it.
  shared.CopyFromStringView(original.ArrayElements()[0].AsStringView());
  EXPECT_EQ(shared.AsStringView(), "nested text");
  EXPECT_EQ(original.ArrayElements().size(), 2U);
  shared = original;
  Value moved = std::move(shared);
  EXPECT_EQ(moved, original);
  moved.SetString(std::string("different"));
  EXPECT_EQ(original.ArrayElements()[0], Value("nested text"));
  const Value text("old string");
  Value decoded = text;
  std::string buffer(original.Size(), '\0');
  original.Serialize(buffer.data());
  ASSERT_TRUE(
      decoded.TryDeserialize(buffer.data(), ValueType::kArray).HasValue());
  EXPECT_EQ(decoded, original);
  EXPECT_EQ(text, Value("old string"));
  decoded.CopyFromStringView(decoded.ArrayElements()[0].AsStringView());
  EXPECT_EQ(decoded.AsStringView(), "nested text");
  // The other array's ownership must survive releasing the decoded copy.
  EXPECT_EQ(original.ArrayElements()[0], Value("nested text"));
}

TEST(ValueTest, OutputOperator_VariousTypes_OutputsToLogWithoutError) {
  Value v_trace(12);
  Value v_debug(120214143342323);
  Value v_info("foo-bar");
  Value v_warn(1.23e3);
  Value v_error;
  Value v_alert("foo");

  LOG(TRACE) << v_trace;
  LOG(DEBUG) << v_debug;
  LOG(INFO) << v_info;
  LOG(WARN) << v_warn;
  LOG(ERROR) << v_error;
  LOG(ALERT) << v_alert;

  EXPECT_EQ(v_trace.type, ValueType::kInt64);
  EXPECT_EQ(v_error.type, ValueType::kNull);
}

void MemcomparableFormatEncodeTest(const std::vector<Value>& input) {
  std::vector<Value> values(input);
  std::ranges::sort(values);
  std::vector<std::string> encoded;
  encoded.reserve(values.size());
  for (const auto& v : values) {
    encoded.push_back(v.EncodeMemcomparableFormat());
  }
  for (size_t i = 0; i < encoded.size(); ++i) {
    for (size_t j = i + 1; j < encoded.size(); ++j) {
      EXPECT_LT(encoded[i], encoded[j]);
    }
  }
}

TEST(ValueTest, EncodeMemcomparableFormat_WithIntValues_PreservesTotalOrder) {
  std::vector<Value> ascending = {Value(1), Value(2), Value(3)};
  std::vector<Value> descending = {Value(-1), Value(-2), Value(-3)};
  std::vector<Value> extreme = {Value(std::numeric_limits<int64_t>::max()),
                                Value(std::numeric_limits<int64_t>::min()),
                                Value(1), Value(0), Value(-1)};

  MemcomparableFormatEncodeTest(ascending);
  MemcomparableFormatEncodeTest(descending);
  MemcomparableFormatEncodeTest(extreme);
}

TEST(ValueTest,
     EncodeMemcomparableFormat_WithUint64Values_PreservesTotalOrder) {
  std::vector<Value> values = {
      Value(int64_t{0}).WithUnsigned(),
      Value(int64_t{1}).WithUnsigned(),
      Value(int64_t{10}).WithUnsigned(),
      Value(std::numeric_limits<int64_t>::max()).WithUnsigned(),
      Value(static_cast<int64_t>(1ULL << 63)).WithUnsigned(),
      Value(static_cast<int64_t>(std::numeric_limits<uint64_t>::max()))
          .WithUnsigned()};
  MemcomparableFormatEncodeTest(values);
}

TEST(ValueTest,
     EncodeMemcomparableFormat_WithDoubleValues_PreservesOrderAndSignFlag) {
  // Fixed: the sign flag used to be written via `be |= 0x80`, which only
  // landed on the first image byte on little-endian hosts.  The flag byte is
  // now written positionally and must match the decoder's expectation on any
  // endianness.
  const Value pos(1.0);
  const Value neg(-1.0);
  const std::string enc_pos = pos.EncodeMemcomparableFormat();
  const std::string enc_neg = neg.EncodeMemcomparableFormat();
  // First image byte (after the 1-byte type prefix) carries the flipped sign.
  EXPECT_NE(enc_pos[1] & 0x80, 0);
  EXPECT_EQ(enc_neg[1] & 0x80, 0);

  std::vector<Value> edge = {Value(-std::numeric_limits<double>::infinity()),
                             Value(-1.0),
                             Value(0.0),
                             Value(1e-300),
                             Value(1.0),
                             Value(std::numeric_limits<double>::max()),
                             Value(std::numeric_limits<double>::infinity())};
  MemcomparableFormatEncodeTest(edge);

  // -0.0 and +0.0 encode to the same image (SQL treats them equal).
  EXPECT_EQ(Value(-0.0).EncodeMemcomparableFormat(),
            Value(0.0).EncodeMemcomparableFormat());

  for (const Value& v : edge) {
    const std::string encoded = v.EncodeMemcomparableFormat();
    Value decoded;
    const size_t consumed = decoded.DecodeMemcomparableFormat(encoded);
    EXPECT_EQ(consumed, encoded.size());
    EXPECT_EQ(decoded.type, ValueType::kDouble);
    EXPECT_EQ(decoded.value.double_value, v.value.double_value);
  }

  // NaN round-trips to some NaN.
  const Value nan(std::numeric_limits<double>::quiet_NaN());
  Value decoded_nan;
  decoded_nan.DecodeMemcomparableFormat(nan.EncodeMemcomparableFormat());
  EXPECT_TRUE(std::isnan(decoded_nan.value.double_value));
}

TEST(ValueTest,
     EncodeMemcomparableFormat_WithVariousVarchars_MatchesExpectedEncoding) {
  Value v_a("a");
  Value v_ab("ab");
  Value v_abc("abc");
  Value v_abcd("abcd");
  Value v_abcde("abcde");
  Value v_abcdef("abcdef");
  Value v_abcdefg("abcdefg");
  Value v_abcdefgh("abcdefgh");
  Value v_abcdefghi("abcdefghi");
  Value v_abcdefghij("abcdefghij");
  Value v_bin("\x60\x70\x10\x11\x12\x80\x90\x01");

  EXPECT_EQ(v_a.EncodeMemcomparableFormat(),
            std::string(
                {'\2', 'a', '\0', '\0', '\0', '\0', '\0', '\0', '\0', '\x01'}));
  EXPECT_EQ(v_ab.EncodeMemcomparableFormat(),
            std::string(
                {'\2', 'a', 'b', '\0', '\0', '\0', '\0', '\0', '\0', '\x02'}));
  EXPECT_EQ(
      v_abc.EncodeMemcomparableFormat(),
      std::string({'\2', 'a', 'b', 'c', '\0', '\0', '\0', '\0', '\0', '\x03'}));
  EXPECT_EQ(
      v_abcd.EncodeMemcomparableFormat(),
      std::string({'\2', 'a', 'b', 'c', 'd', '\0', '\0', '\0', '\0', '\x04'}));
  EXPECT_EQ(
      v_abcde.EncodeMemcomparableFormat(),
      std::string({'\2', 'a', 'b', 'c', 'd', 'e', '\0', '\0', '\0', '\x05'}));
  EXPECT_EQ(
      v_abcdef.EncodeMemcomparableFormat(),
      std::string({'\2', 'a', 'b', 'c', 'd', 'e', 'f', '\0', '\0', '\x06'}));
  EXPECT_EQ(
      v_abcdefg.EncodeMemcomparableFormat(),
      std::string({'\2', 'a', 'b', 'c', 'd', 'e', 'f', 'g', '\0', '\x07'}));
  EXPECT_EQ(
      v_abcdefgh.EncodeMemcomparableFormat(),
      std::string({'\2', 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', '\x08'}));
  EXPECT_EQ(v_abcdefghi.EncodeMemcomparableFormat(),
            std::string({'\2', 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', '\x09',
                         'i', '\0', '\0', '\0', '\0', '\0', '\0', '\0', '\1'}));
  EXPECT_EQ(
      v_abcdefghij.EncodeMemcomparableFormat(),
      std::string({'\2', 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', '\x09', 'i',
                   'j', '\0', '\0', '\0', '\0', '\0', '\0', '\x02'}));
  EXPECT_EQ(v_bin.EncodeMemcomparableFormat(),
            std::string("\x02\x60\x70\x10\x11\x12\x80\x90\x01\x08"));
}

TEST(ValueTest,
     EncodeMemcomparableFormat_WithVarcharValues_PreservesTotalOrder) {
  std::vector<Value> prefixes = {Value("a"), Value("aa"), Value("aaa")};
  std::vector<Value> alpha = {Value("a"), Value("b"), Value("c")};
  std::vector<Value> long_strs = {Value("blah,blah,blah"),
                                  Value("this is a pen"), Value("0123456789")};

  MemcomparableFormatEncodeTest(prefixes);
  MemcomparableFormatEncodeTest(alpha);
  MemcomparableFormatEncodeTest(long_strs);
}

TEST(ValueTest,
     EncodeMemcomparableFormat_WithDoubleValues_MatchesExpectedEncoding) {
  Value v_pos(1.0);
  Value v_zero(0.0);
  Value v_neg(-1.0);

  EXPECT_EQ(
      v_pos.EncodeMemcomparableFormat(),
      std::string({'\3', '\xbf', '\xf0', '\0', '\0', '\0', '\0', '\0', '\0'}));
  EXPECT_EQ(v_zero.EncodeMemcomparableFormat(),
            std::string(
                {'\3', '\x80', '\x00', '\0', '\0', '\0', '\0', '\0', '\x00'}));
  EXPECT_EQ(v_neg.EncodeMemcomparableFormat(),
            std::string({'\3', '\x40', '\x0F', '\xff', '\xff', '\xff', '\xff',
                         '\xff', '\xff'}));
}

TEST(ValueTest,
     EncodeMemcomparableFormat_WithDoubleValues_PreservesTotalOrder) {
  std::vector<Value> ascending = {Value(1.0), Value(2.0), Value(3.0)};
  std::vector<Value> descending = {Value(-1.0), Value(-2.0), Value(-3.0)};
  std::vector<Value> signed_vals = {Value(-1.0), Value(0.0), Value(1.0)};
  std::vector<Value> extreme = {Value(std::numeric_limits<double>::max()),
                                Value(std::numeric_limits<double>::min()),
                                Value(-1.0), Value(0.0), Value(1.0)};

  MemcomparableFormatEncodeTest(ascending);
  MemcomparableFormatEncodeTest(descending);
  MemcomparableFormatEncodeTest(signed_vals);
  MemcomparableFormatEncodeTest(extreme);
}

}  // namespace

namespace {

void EncodeDecodeTest(const Value& v) {
  std::string encoded = v.EncodeMemcomparableFormat();
  Value another;
  another.DecodeMemcomparableFormat(encoded);
  ASSERT_EQ(v, another);
}

TEST(ValueTest, MemcomparableFormat_WithInt64Values_RoundTripsAccurately) {
  Value v_max(std::numeric_limits<int64_t>::max());
  Value v_12(12);
  Value v_0(0);
  Value v_neg1(-1);
  Value v_min(std::numeric_limits<int64_t>::min());

  EncodeDecodeTest(v_max);
  EncodeDecodeTest(v_12);
  EncodeDecodeTest(v_0);
  EncodeDecodeTest(v_neg1);
  EncodeDecodeTest(v_min);
}

TEST(ValueTest, MemcomparableFormat_WithUint64Values_RoundTripsAccurately) {
  Value u_0 = Value(int64_t{0}).WithUnsigned();
  Value u_1 = Value(int64_t{1}).WithUnsigned();
  Value u_12 = Value(int64_t{12}).WithUnsigned();
  Value u_mid = Value(static_cast<int64_t>(1ULL << 63)).WithUnsigned();
  Value u_max =
      Value(static_cast<int64_t>(std::numeric_limits<uint64_t>::max()))
          .WithUnsigned();

  EncodeDecodeTest(u_0);
  EncodeDecodeTest(u_1);
  EncodeDecodeTest(u_12);
  EncodeDecodeTest(u_mid);
  EncodeDecodeTest(u_max);

  std::string enc = u_max.EncodeMemcomparableFormat();
  Value decoded;
  decoded.DecodeMemcomparableFormat(enc);
  EXPECT_TRUE(decoded.IsUnsigned());
  EXPECT_EQ(decoded, u_max);
}

TEST(ValueTest, MemcomparableFormat_WithVarcharValues_RoundTripsAccurately) {
  Value v_a("a");
  Value v_empty("");
  Value v_hello("hello");
  Value v_long("A bit long string");
  Value v_num("12345678");
  Value v_bin1("\x50\x60\x70\x10\x11\x12\x80\x02\x01");
  Value v_bin2("\x60\x70\x10\x11\x12\x80\x90\x08");
  Value v_bin3("\x60\x70\x10\x11\x12\x90\x80\x08");
  Value v_rand("49p2u3po32u423pori2pouropiu");

  EncodeDecodeTest(v_a);
  EncodeDecodeTest(v_empty);
  EncodeDecodeTest(v_hello);
  EncodeDecodeTest(v_long);
  EncodeDecodeTest(v_num);
  EncodeDecodeTest(v_bin1);
  EncodeDecodeTest(v_bin2);
  EncodeDecodeTest(v_bin3);
  EncodeDecodeTest(v_rand);
}

TEST(ValueTest, MemcomparableFormat_VarcharEmptyAndCorruptFlag) {
  // Empty string encodes as a single all-zero group (flag byte 0); the
  // hardened decoder must accept it as "" rather than reject flag==0.
  Value empty("");
  EncodeDecodeTest(empty);

  // A flag byte in [10,255] is not a valid group terminator: reject it
  // instead of reading a bogus length.
  std::string corrupt;
  corrupt.push_back(static_cast<char>(ValueType::kVarChar));
  corrupt.append(8, 'x');
  corrupt.push_back(static_cast<char>(12));  // invalid flag
  Value decoded;
  EXPECT_THROW(decoded.DecodeMemcomparableFormat(corrupt), std::runtime_error);
}

TEST(ValueTest, MemcomparableFormat_WithDoubleValues_RoundTripsAccurately) {
  Value v_max(std::numeric_limits<double>::max());
  Value v_12(12.0);
  Value v_0(0.0);
  Value v_neg1(-1.0);
  Value v_min(std::numeric_limits<double>::min());

  EncodeDecodeTest(v_max);
  EncodeDecodeTest(v_12);
  EncodeDecodeTest(v_0);
  EncodeDecodeTest(v_neg1);
  EncodeDecodeTest(v_min);
}

void MemcomparableFormatDecodeTest(const std::vector<std::string>& input) {
  std::vector<std::string> values(input);
  std::ranges::sort(values);
  std::vector<Value> decoded;
  decoded.reserve(values.size());
  for (const auto& value : values) {
    Value v;
    v.DecodeMemcomparableFormat(value);
    decoded.push_back(v);
  }
  for (size_t i = 0; i < decoded.size(); ++i) {
    for (size_t j = i + 1; j < decoded.size(); ++j) {
      ASSERT_LT(decoded[i], decoded[j]);
    }
  }
}

}  // namespace

TEST(ValueTest,
     DecodeMemcomparableFormat_WithPermutedIntBytes_DecodesInAscendingOrder) {
  std::string src = "\x60\x70\x80\x90\x10\x11\x12";
  ASSERT_EQ(src.size(), 7);
  std::vector<std::string> targets;
  do {
    targets.emplace_back("\x01" + src + "\x01");
  } while (std::ranges::next_permutation(src).found);

  MemcomparableFormatDecodeTest(targets);
}

TEST(
    ValueTest,
    DecodeMemcomparableFormat_WithPermutedVarcharBytes_DecodesInAscendingOrder) {
  std::string src = "\x60\x70\x80\x90\x10\x11\x12";
  ASSERT_EQ(src.size(), 7);
  std::vector<std::string> targets;
  do {
    std::string v = "\x02" + src;
    v.push_back(0);
    v.push_back(static_cast<char>(v.size() - 1));
    ASSERT_EQ(v.size(), 10);
    targets.push_back(v);
  } while (std::ranges::next_permutation(src).found);

  MemcomparableFormatDecodeTest(targets);
}

TEST(
    ValueTest,
    DecodeMemcomparableFormat_WithPermutedDoubleBytes_DecodesInAscendingOrder) {
  std::string src = "\x60\x70\x80\x90\x10\x11\x12";
  std::vector<std::string> targets;
  do {
    targets.emplace_back("\x03" + src + "\x01");
  } while (std::ranges::next_permutation(src).found);

  MemcomparableFormatDecodeTest(targets);
}

TEST(ValueTest, ToString_UnaryAndAggregationEnums_FormatsExpectedStrings) {
  std::ostringstream unary;
  std::ostringstream agg;
  // The out-of-range values must read as "UNKNOWN".
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  const auto invalid_unary = static_cast<UnaryOperation>(99);
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  const auto invalid_agg = static_cast<AggregationType>(99);

  unary << UnaryOperation::kIsNull << "|" << UnaryOperation::kIsNotNull << "|"
        << UnaryOperation::kNot << "|" << UnaryOperation::kMinus << "|"
        << UnaryOperation::kBitwiseNot << "|" << invalid_unary;
  agg << AggregationType::kCount << "|" << AggregationType::kSum << "|"
      << AggregationType::kAvg << "|" << AggregationType::kMin << "|"
      << AggregationType::kMax << "|" << AggregationType::kPercentileDisc << "|"
      << invalid_agg;

  EXPECT_EQ(unary.str(), "IS NULL|IS NOT NULL|NOT|-|~|UNKNOWN");
  EXPECT_EQ(agg.str(), "COUNT|SUM|AVG|MIN|MAX|PERCENTILE_DISC|UNKNOWN");
}

TEST(ValueTest, Serialize_NullValue_ProducesOneByteAndRejectsDeserialize) {
  Value v;
  std::array<char, 4> buffer{};

  size_t size = v.Size();
  size_t written = v.Serialize(buffer.data());
  Value restored;

  EXPECT_EQ(size, 1);
  EXPECT_EQ(written, 1);
  EXPECT_THROW(restored.Deserialize(buffer.data(), ValueType::kNull),
               std::runtime_error);
}

TEST(ValueTest, AsString_VariousValueTypes_ReturnsFormattedString) {
  Value v_null;
  Value v_int(42);
  Value v_str("x");
  Value v_double(1.5);
  Value v_stream(7);
  std::ostringstream oss;

  std::string s_null = v_null.AsString();
  std::string s_int = v_int.AsString();
  std::string s_str = v_str.AsString();
  std::string s_double = v_double.AsString();
  oss << v_stream;

  EXPECT_EQ(s_null, "NULL");
  EXPECT_EQ(s_int, "42");
  EXPECT_EQ(s_str, "\"x\"");
  EXPECT_EQ(s_double, "1.5");
  EXPECT_EQ(oss.str(), "7");
}

TEST(ValueTest,
     PlusOperator_WithVarcharsAndIncompatibleTypes_ConcatenatesOrThrows) {
  Value s1("foo");
  Value s2("bar");
  Value num(1);
  Value str("x");
  Value d1(Value::DateFromDays(1));
  Value d2(Value::DateFromDays(2));

  Value result = s1 + s2;

  EXPECT_EQ(result, Value("foobar"));
  EXPECT_THROW(std::ignore = num + str, std::runtime_error);
  EXPECT_THROW(std::ignore = d1 + d2, std::runtime_error);
}

TEST(ValueTest, Arithmetic_WithDoublesAndIntegers_CalculatesExpectedValues) {
  Value a(3.0);
  Value b(1.5);
  Value c(1.0);
  Value d(2.0);
  Value e(6.0);
  Value i1(7);
  Value i2(2);

  Value add_res = a + b;
  Value sub_res = a - c;
  Value mul_res = d * a;
  Value div_res = e / d;
  Value idiv_res = i1 / i2;

  EXPECT_EQ(add_res, Value(4.5));
  EXPECT_EQ(sub_res, Value(2.0));
  EXPECT_EQ(mul_res, Value(6.0));
  EXPECT_EQ(div_res, Value(3.0));
  EXPECT_EQ(idiv_res, Value(3));
}

TEST(ValueTest, EqualityOperator_UsesExactDoubleComparison) {
  // Fixed: equality is exact (plus NaN canonicalization).  The old 1e-9
  // epsilon made == non-transitive, contradicted operator<, and disagreed
  // with std::hash<Value>, breaking unordered containers on double keys.
  const Value one(1.0);
  const Value neighbor(std::nextafter(1.0, 2.0));
  const Value different(1.1);
  const Value nan(std::numeric_limits<double>::quiet_NaN());
  const Value neg_zero(-0.0);
  const Value pos_zero(0.0);

  EXPECT_FALSE(one == neighbor);
  EXPECT_TRUE(one != neighbor);
  EXPECT_TRUE(one < neighbor);
  EXPECT_FALSE(one == different);
  EXPECT_TRUE(nan == nan);
  EXPECT_TRUE(nan != one);
  EXPECT_TRUE(neg_zero == pos_zero);
}

TEST(ValueTest, Hash_WithCloseDoubleValues_DifferentiatesDistinctBitPatterns) {
  const double a = 1.0;
  const double b = std::nextafter(a, 2.0);
  std::hash<Value> hasher;
  std::unordered_set<Value> seen;

  seen.insert(Value(a));

  EXPECT_NE(hasher(Value(a)), hasher(Value(b)));
  EXPECT_EQ(seen.count(Value(b)), 0U);
}

TEST(ValueTest, Hash_IsConsistentWithEquality) {
  // (a == b) must imply hash(a) == hash(b) for unordered containers.
  std::hash<Value> hasher;
  const Value one(1.0);
  const Value one_again(1.0);
  const Value neg_zero(-0.0);
  const Value pos_zero(0.0);
  const Value nan(std::numeric_limits<double>::quiet_NaN());
  const Value nan_again(-std::numeric_limits<double>::quiet_NaN());

  EXPECT_TRUE(one == one_again);
  EXPECT_EQ(hasher(one), hasher(one_again));
  EXPECT_TRUE(neg_zero == pos_zero);
  EXPECT_EQ(hasher(neg_zero), hasher(pos_zero));
  EXPECT_TRUE(nan == nan_again);
  EXPECT_EQ(hasher(nan), hasher(nan_again));

  std::unordered_set<Value> seen;
  seen.insert(nan);
  seen.insert(neg_zero);
  EXPECT_EQ(seen.size(), 2U);
  EXPECT_EQ(seen.count(nan_again), 1U);
  EXPECT_EQ(seen.count(pos_zero), 1U);
}

TEST(ValueTest, OrderingOperators_AreConsistentForNaN) {
  // NaN must not satisfy <= / >= against numbers: the old `!>`/`!<` forms
  // made `NaN <= 1.0` true while `NaN < 1.0` and `NaN == 1.0` were false.
  const Value nan(std::numeric_limits<double>::quiet_NaN());
  const Value one(1.0);

  EXPECT_FALSE(nan <= one);
  EXPECT_FALSE(nan >= one);
  EXPECT_FALSE(nan < one);
  EXPECT_FALSE(nan > one);
  EXPECT_FALSE(one <= nan);
  EXPECT_FALSE(one >= nan);
  EXPECT_TRUE(one <= one);
  EXPECT_TRUE(one >= one);
}

TEST(ValueTest, BitwiseAndModulo_WithIntegersAndDoubles_ComputesOrThrows) {
  Value i7(7);
  Value i6(6);
  Value i4(4);
  Value i3(3);
  Value i1(1);
  Value d1(1.0);
  Value d2(2.0);

  Value mod_res = i7 % i3;
  Value and_res = i6 & i3;
  Value or_res = i4 | i1;
  Value xor_res = i6 ^ i3;

  EXPECT_EQ(mod_res, Value(1));
  EXPECT_EQ(and_res, Value(2));
  EXPECT_EQ(or_res, Value(5));
  EXPECT_EQ(xor_res, Value(5));
  EXPECT_THROW(std::ignore = d1 % d2, std::runtime_error);
  EXPECT_THROW(std::ignore = d1 & d2, std::runtime_error);
  EXPECT_THROW(std::ignore = d1 | d2, std::runtime_error);
  EXPECT_THROW(std::ignore = d1 ^ d2, std::runtime_error);
}

TEST(ValueTest, Date_MemcomparableEncoding_PreservesDateAndDays) {
  Value date = Value::Date("2020-01-02");

  std::string encoded = date.EncodeMemcomparableFormat();
  Value decoded;
  decoded.DecodeMemcomparableFormat(encoded);

  ASSERT_EQ(date.type, ValueType::kDate);
  EXPECT_EQ(decoded, date);
  EXPECT_EQ(decoded.DateDays(), date.DateDays());
  EXPECT_EQ(Value::DateFromDays(date.DateDays()), date);
}

TEST(ValueTest, Array_MemcomparableDecode_CanonicalizesLegacyElementType) {
  std::string raw(1, static_cast<char>(ValueType::kArray));
  const uint32_t zero_count = 0;
  raw.append(reinterpret_cast<const char*>(&zero_count), sizeof(zero_count));
  raw.append("INT");
  raw.push_back('\0');

  Value decoded;
  const StatusOr<size_t> st = decoded.TryDecodeMemcomparableFormat(raw);

  ASSERT_TRUE(st.HasValue());
  EXPECT_EQ(st.Value(), raw.size());
  EXPECT_EQ(decoded.type, ValueType::kArray);
  EXPECT_EQ(decoded.ArrayElementSqlType(), "INT64");
  EXPECT_TRUE(decoded.ArrayElements().empty());
}

TEST(ValueTest, Hash_DiverseValues_ProducesConsistentAndDistinctHashes) {
  std::hash<Value> hasher;
  Value v1(1);
  Value v2(2);
  Value va("a");
  Value vb("b");
  Value vd1(1.0);
  Value vd2(2.0);
  Value vd15(1.5);

  EXPECT_NE(hasher(v1), hasher(v2));
  EXPECT_NE(hasher(va), hasher(vb));
  EXPECT_NE(hasher(vd1), hasher(vd2));
  EXPECT_EQ(hasher(va), hasher(Value("a")));
  EXPECT_EQ(hasher(v1), hasher(Value(1)));
  EXPECT_EQ(hasher(vd15), hasher(Value(1.5)));
}

TEST(ValueTest, Truthy_VariousTypes_ReturnsExpectedBoolean) {
  Value int_zero(0);
  Value int_one(1);
  Value int_neg(-1);
  Value empty_str("");
  Value double_zero(0.0);

  EXPECT_FALSE(int_zero.Truthy());
  EXPECT_TRUE(int_one.Truthy());
  EXPECT_TRUE(int_neg.Truthy());
  EXPECT_TRUE(empty_str.Truthy());
  // Zero is false whatever its representation: DOUBLE 0.0 must agree with
  // INT64 0 (fuzz-found: `(0.0 OR x)` short-circuited to TRUE while
  // `(0 OR x)` was FALSE, and identity folds of the 0.0 made the AST and
  // the bytecode fast path diverge).
  EXPECT_FALSE(double_zero.Truthy());
  EXPECT_FALSE(Value(-0.0).Truthy());
  EXPECT_TRUE(Value(std::numeric_limits<double>::infinity()).Truthy());
}

TEST(ValueTest,
     ComparisonOperators_WithIntegers_ReturnsConsistentBooleanResults) {
  Value v1(1);
  Value v2(2);

  EXPECT_TRUE(v1 <= Value(1));
  EXPECT_TRUE(v1 >= Value(1));
  EXPECT_TRUE(v1 != v2);
  EXPECT_FALSE(v1 > Value(1));
  EXPECT_FALSE(v1 < Value(1));
  EXPECT_TRUE(v2 > v1);
  EXPECT_TRUE(v1 <= v2);
}

TEST(DateTest, TimeZoneOffsetRequiresDigitsAfterTheSign) {
  for (const std::string_view zone : {"UTC+", "UTC-", "GMT+", "GMT-"}) {
    EXPECT_EQ(
        TryTimeZoneOffsetAtLocalTime(zone, 2026, 1, 2, 0, 0, 0).GetStatus(),
        Status::kInvalidArgument)
        << zone;
  }
  EXPECT_EQ(
      TryTimeZoneOffsetAtLocalTime("UTC+05:30", 2026, 1, 2, 0, 0, 0).Value(),
      19800);
}

TEST(DateTest, ParseDateDays_WithMalformedStrings_ThrowsRuntimeError) {
  EXPECT_THROW(std::ignore = ParseDateDays("not-a-date"), std::runtime_error);
  EXPECT_THROW(std::ignore = ParseDateDays("2024-13-01"), std::runtime_error);
  EXPECT_THROW(std::ignore = ParseDateDays("2024-02-30"), std::runtime_error);
  EXPECT_THROW(std::ignore = ParseDateDays("2023-02-29"), std::runtime_error);
  EXPECT_EQ(ParseDateDays("2024-1-1"), ParseDateDays("2024-01-01"));
}

TEST(DateTest, ParseAndFormat_ValidDates_RoundTripsPreservingChronology) {
  const std::vector<std::string> dates = {"2020-02-29", "2024-12-31",
                                          "2000-01-01", "1999-07-04"};

  for (const std::string& date : dates) {
    const int64_t days = ParseDateDays(date);
    EXPECT_EQ(FormatDateDays(days), date);
  }
  EXPECT_LT(ParseDateDays("1999-01-01"), ParseDateDays("2000-01-01"));
  EXPECT_LT(ParseDateDays("2020-01-01"), ParseDateDays("2020-01-02"));
}

TEST(DateTest,
     AddDateIntervalDays_DayMonthYearIntervals_CalculatesCorrectDates) {
  int64_t d_jan31_2024 = ParseDateDays("2024-01-31");
  int64_t d_mar01_2024 = ParseDateDays("2024-03-01");
  int64_t d_jan31_2023 = ParseDateDays("2023-01-31");
  int64_t d_aug31_2024 = ParseDateDays("2024-08-31");
  int64_t d_feb29_2024 = ParseDateDays("2024-02-29");
  int64_t d_feb29_2020 = ParseDateDays("2020-02-29");
  int64_t d_jan15_2024 = ParseDateDays("2024-01-15");

  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(d_jan31_2024, 1, "day")),
            "2024-02-01");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(d_mar01_2024, -1, "day")),
            "2024-02-29");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(d_jan31_2024, 1, "month")),
            "2024-02-29");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(d_jan31_2023, 1, "month")),
            "2023-02-28");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(d_aug31_2024, 1, "month")),
            "2024-09-30");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(d_feb29_2024, 1, "year")),
            "2025-02-28");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(d_feb29_2020, 4, "year")),
            "2024-02-29");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(d_jan15_2024, 2, "months")),
            "2024-03-15");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(d_jan15_2024, 2, "years")),
            "2026-01-15");
}

TEST(DateTest, AddDateIntervalDays_WithUnknownUnits_ThrowsRuntimeError) {
  int64_t base_date = ParseDateDays("2024-01-01");

  EXPECT_THROW(std::ignore = AddDateIntervalDays(base_date, 1, "hour"),
               std::runtime_error);
  EXPECT_THROW(std::ignore = AddDateIntervalDays(base_date, 1, "minute"),
               std::runtime_error);
}

TEST(DateTest, AddDateIntervalDays_SupportsWeekAndQuarter) {
  const int64_t jan15 = ParseDateDays("2024-01-15");
  const int64_t jan31 = ParseDateDays("2024-01-31");

  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(jan15, 1, "week")),
            "2024-01-22");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(jan15, -2, "weeks")),
            "2024-01-01");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(jan15, 1, "quarter")),
            "2024-04-15");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(jan31, 1, "quarters")),
            "2024-04-30");
  EXPECT_EQ(FormatDateDays(AddDateIntervalDays(jan15, -1, "quarter")),
            "2023-10-15");
  EXPECT_FALSE(
      TryAddDateIntervalDays(jan15, std::numeric_limits<int64_t>::max(), "week")
          .HasValue());
  EXPECT_FALSE(TryAddDateIntervalDays(
                   jan15, std::numeric_limits<int64_t>::min(), "quarter")
                   .HasValue());
}

TEST(DateTest, ParseAndArithmeticRejectUnformattableDates) {
  EXPECT_FALSE(TryParseDateDays("32767-12-31").HasValue());
  for (const int64_t boundary : {kDateMinDays, kDateMaxDays}) {
    SCOPED_TRACE(boundary);
    // The low boundary lies in a negative year, which the strict parser
    // cannot read back, so formatting refuses it instead of emitting text.
    EXPECT_EQ(TryFormatDateDays(boundary).HasValue(), boundary > 0);
    EXPECT_EQ(TryAddDateIntervalDays(boundary, 0, "months").MoveValue(),
              boundary);
    EXPECT_FALSE(
        TryAddDateIntervalDays(boundary, boundary < 0 ? -1 : 1, "years")
            .HasValue());
    EXPECT_FALSE(
        TryAddDateIntervalDays(boundary, boundary < 0 ? -1 : 1, "months")
            .HasValue());
  }
}

TEST(DateTest, ExtremeMonthOffsetsFailWithoutOverflow) {
  const int64_t base = ParseDateDays("2024-01-31");
  EXPECT_FALSE(TryAddDateIntervalDays(base, INT64_MIN, "months").HasValue());
  EXPECT_FALSE(TryAddDateIntervalDays(base, INT64_MAX, "months").HasValue());
}

TEST(ValueAuditTest, IntervalShapedStringsKeepByteOrderingAndIdentity) {
  const Value two("2-0 0 0:0:0"), ten("10-0 0 0:0:0");
  EXPECT_FALSE(two < ten);
  EXPECT_GT(CompareForOrderBy(two, ten), 0);
  EXPECT_GT(two.EncodeMemcomparableFormat(), ten.EncodeMemcomparableFormat());
  EXPECT_NE(Value("1-0 0 0:0:0"), Value("01-00 0 00:00:00"));
  const Value native_two = Value::Interval({24, 0, 0});
  const Value native_ten = Value::Interval({120, 0, 0});
  EXPECT_LT(native_two, native_ten);
  EXPECT_LT(CompareForOrderBy(native_two, native_ten), 0);
  EXPECT_LT(native_two.EncodeMemcomparableFormat(),
            native_ten.EncodeMemcomparableFormat());
  EXPECT_NE(native_two, two);
  const std::vector<std::pair<Value, Value>> round_trips = {
      {native_two, native_two},
      {native_ten, native_ten},
      {Value::Array({native_two, native_ten}, "INTERVAL"),
       Value::Array({native_two, native_ten}, "INTERVAL")},
  };
  for (const auto& [original, expected_memcmp] : round_trips) {
    Value restored;
    const auto key = original.EncodeMemcomparableFormat();
    ASSERT_TRUE(restored.TryDecodeMemcomparableFormat(key).HasValue());
    EXPECT_EQ(restored, expected_memcmp);
    EXPECT_EQ(restored.IsInterval(), original.IsInterval());
    std::stringstream stream;
    Encoder encoder(stream);
    encoder << original;
    Decoder decoder(stream);
    decoder >> restored;
    ASSERT_FALSE(decoder.Failed());
    EXPECT_EQ(restored, original);
    EXPECT_EQ(restored.IsInterval(), original.IsInterval());
  }
}

TEST(ValueTest, DeserializeReusedValueClearsPreviousAttributes) {
  for (const Value& original :
       {Value(-1), Value("plain"), Value(2.5), Value::DateFromDays(0),
        Value::Array({Value(1)}, "INT64")}) {
    std::string image(original.Size(), '\0');
    original.Serialize(image.data());
    Value restored = Value(1).WithUnsigned();
    ASSERT_TRUE(
        restored.TryDeserialize(image.data(), original.type).HasValue());
    EXPECT_EQ(restored.Collation(), 0);
    EXPECT_EQ(restored, original);

    restored = Value(1).WithUnsigned();
    std::stringstream stream;
    Encoder encoder(stream);
    encoder << original;
    Decoder decoder(stream);
    decoder >> restored;
    ASSERT_FALSE(decoder.Failed());
    EXPECT_EQ(restored.Collation(), 0);
    EXPECT_EQ(restored, original);

    restored = Value("old").WithCollation(2);
    ASSERT_TRUE(
        restored
            .TryDecodeMemcomparableFormat(original.EncodeMemcomparableFormat())
            .HasValue());
    EXPECT_EQ(restored.Collation(), 0);
    EXPECT_EQ(restored, original);
  }
  Value restored = Value(1).WithUnsigned();
  ASSERT_TRUE(
      restored
          .TryDecodeMemcomparableFormat(Value(-1).EncodeMemcomparableFormat())
          .HasValue());
  EXPECT_FALSE(restored.IsUnsigned());
  EXPECT_EQ(restored, Value(-1));
}

TEST(DateTest, ValueDateFromDays_ValidDays_ConstructsExpectedValue) {
  const std::vector<int64_t> day_counts = {ParseDateDays("1970-01-01"),
                                           ParseDateDays("2020-02-29"),
                                           ParseDateDays("2038-01-19")};

  for (int64_t days : day_counts) {
    const Value value = Value::DateFromDays(days);
    EXPECT_EQ(value.DateDays(), days);
    EXPECT_EQ(value.type, ValueType::kDate);
  }
}

TEST(ValueTest, DateDays_OnNonDateTypes_Aborts) {
  Value v_int(1);
  Value v_str("x");
  Value v_double(1.5);
  Value v_null;

  EXPECT_DEATH(std::ignore = v_int.DateDays(), "DATE value required");
  EXPECT_DEATH(std::ignore = v_str.DateDays(), "DATE value required");
  EXPECT_DEATH(std::ignore = v_double.DateDays(), "DATE value required");
  EXPECT_DEATH(std::ignore = v_null.DateDays(), "DATE value required");
}

TEST(ValueTest, Comparison_BetweenDifferentTypes_ThrowsRuntimeError) {
  Value v_int(1);
  Value v_str("a");
  Value v_double(1.5);

  EXPECT_THROW(std::ignore = (v_int < v_str), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_int > v_str), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_double < v_int), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_str > v_double), std::runtime_error);
}

TEST(ValueTest, Comparison_WithNullValues_ThrowsForOrderingAndAllowsEquality) {
  Value null1;
  Value null2;

  EXPECT_THROW(std::ignore = (null1 < null2), std::runtime_error);
  EXPECT_THROW(std::ignore = (null1 > null2), std::runtime_error);
  EXPECT_TRUE(null1 == null2);
}

TEST(ValueTest, Arithmetic_WithIncompatibleMixedTypes_ThrowsRuntimeError) {
  Value v_int(1);
  Value v_str("a");
  Value v_double(1.5);

  EXPECT_THROW(std::ignore = (v_int + v_str), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_int - v_str), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_int * v_str), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_int / v_str), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_int % v_str), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_int & v_str), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_int | v_str), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_int ^ v_str), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_double - v_int), std::runtime_error);
  EXPECT_THROW(std::ignore = (v_str / v_double), std::runtime_error);
}

TEST(ValueTest, Arithmetic_OnNonNumericTypes_ThrowsRuntimeError) {
  Value va("a");
  Value vb("b");
  Value d1 = Value::DateFromDays(1);
  Value d2 = Value::DateFromDays(2);

  EXPECT_THROW(std::ignore = (va - vb), std::runtime_error);
  EXPECT_THROW(std::ignore = (va * vb), std::runtime_error);
  EXPECT_THROW(std::ignore = (va / vb), std::runtime_error);
  EXPECT_THROW(std::ignore = (va % vb), std::runtime_error);
  EXPECT_THROW(std::ignore = (va & vb), std::runtime_error);
  EXPECT_THROW(std::ignore = (va | vb), std::runtime_error);
  EXPECT_THROW(std::ignore = (va ^ vb), std::runtime_error);
  EXPECT_THROW(std::ignore = (d1 - d2), std::runtime_error);
}

TEST(ValueTest, Operations_OnInvalidValueType_AbortOrThrow) {
  Value broken;
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  const auto invalid_type = static_cast<ValueType>(99);
  broken.type = invalid_type;
  std::array<char, 16> buffer{};

  // The storage boundary rejects an unknown tag before serialization.
  EXPECT_EQ(broken.Size(), 0U);
  EXPECT_EQ(broken.CheckSerializable(), Status::kCorrupt);
  EXPECT_DEATH(std::ignore = broken.Serialize(buffer.data()),
               "cannot serialize an invalid value type tag");
  // Operations that require an already-valid in-memory value keep their
  // diagnostics for a broken tag.
  EXPECT_DEATH(std::ignore = broken.AsString(), "undefined type");
  EXPECT_DEATH(std::ignore = (broken == broken), "undefined type");
  EXPECT_DEATH(std::hash<Value>{}(broken), "undefined type");
  EXPECT_DEATH(std::ignore = broken.EncodeMemcomparableFormat(),
               "undefined type");
  EXPECT_THROW(std::ignore = (broken < broken), std::runtime_error);
  EXPECT_THROW(std::ignore = (broken > broken), std::runtime_error);
  // Typed stream decoding reports corruption and clears the destination.
  EXPECT_THROW(broken.Deserialize(buffer.data(), invalid_type),
               std::runtime_error);
}

TEST(ValueTest,
     DecodeMemcomparableFormat_WithInvalidPrefix_ThrowsRuntimeError) {
  Value v;

  EXPECT_THROW(v.DecodeMemcomparableFormat("\x00"), std::runtime_error);
  EXPECT_THROW(v.DecodeMemcomparableFormat("\x06"), std::runtime_error);
}

TEST(ValueTest, Hash_WithNullValue_ReturnsStableConstant) {
  std::hash<Value> hasher;
  Value null1;
  Value null2;

  size_t h1 = hasher(null1);
  size_t h2 = hasher(null2);

  EXPECT_EQ(h1, h2);
  EXPECT_EQ(h1, 0x9e3779b97f4a7c15ULL);
}

TEST(ValueTest, UnorderedContainers_WithNullKeys_HandlesLookupAndCounting) {
  std::unordered_set<Value> distinct;
  std::unordered_map<Value, int> groups;

  distinct.insert(Value());
  size_t count_null = distinct.count(Value());
  size_t size_one = distinct.size();
  distinct.insert(Value(1));
  size_t size_two = distinct.size();

  ++groups[Value()];
  ++groups[Value()];
  int group_count = groups[Value()];

  EXPECT_EQ(count_null, 1U);
  EXPECT_EQ(size_one, 1U);
  EXPECT_EQ(size_two, 2U);
  EXPECT_EQ(group_count, 2);
}

TEST(ValueTest,
     EncodeMemcomparableFormat_VarcharBoundaryShapes_PreservesRelativeOrder) {
  std::vector<Value> prefixes = {Value(""), Value("a"), Value("ab"),
                                 Value("abc")};
  std::vector<Value> nul_bytes = {
      Value(std::string("a\0b", 3)), Value(std::string("a", 1)),
      Value(std::string("a\0", 2)), Value(std::string("a!", 2))};
  std::vector<Value> high_bit = {
      Value(std::string("\x01", 1)), Value(std::string("\x7f", 1)),
      Value(std::string("\x80", 1)), Value(std::string("\xff", 1))};
  std::vector<Value> long_prefixes = {
      Value(std::string(64, 'x') + "a"),
      Value(std::string(64, 'x') + "b"),
      Value(std::string(63, 'x') + "za"),
      Value(std::string(65, 'x')),
  };

  MemcomparableFormatEncodeTest(prefixes);
  MemcomparableFormatEncodeTest(nul_bytes);
  MemcomparableFormatEncodeTest(high_bit);
  MemcomparableFormatEncodeTest(long_prefixes);
}

TEST(ValueTest,
     EncodeMemcomparableFormat_EmptyAndNonEmptyVarchar_SortsEmptyFirst) {
  Value empty_val("");
  Value one_val("a");

  const std::string empty = empty_val.EncodeMemcomparableFormat();
  const std::string one = one_val.EncodeMemcomparableFormat();

  EXPECT_LT(empty, one);
  EXPECT_NE(empty, one);
}

TEST(ValueTest, ToString_AllUnaryOperations_FormatsCorrectStrings) {
  std::ostringstream oss;

  oss << UnaryOperation::kIsTrue << "|" << UnaryOperation::kIsNotTrue << "|"
      << UnaryOperation::kIsFalse << "|" << UnaryOperation::kIsNotFalse;

  EXPECT_EQ(oss.str(), "IS TRUE|IS NOT TRUE|IS FALSE|IS NOT FALSE");
}

TEST(ValueTest, Deserialize_WithUndefinedValueType_ThrowsRuntimeError) {
  Value v;
  std::array<char, 16> buf{};
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  const auto invalid_type = static_cast<ValueType>(99);

  EXPECT_THROW(v.Deserialize(buf.data(), invalid_type), std::runtime_error);
}

TEST(ValueTest, SkipSerialized_WithNullOrUndefinedType_ThrowsRuntimeError) {
  std::array<char, 16> buf{};
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  const auto invalid_type = static_cast<ValueType>(99);

  EXPECT_THROW(std::ignore = Value::SkipSerialized(nullptr, ValueType::kNull),
               std::runtime_error);
  EXPECT_THROW(std::ignore = Value::SkipSerialized(buf.data(), invalid_type),
               std::runtime_error);
}

TEST(ValueTest, AsString_SpecialDoubles_FormatsInfAndNan) {
  Value inf_val(std::numeric_limits<double>::infinity());
  Value neg_inf_val(-std::numeric_limits<double>::infinity());
  Value nan_val(std::numeric_limits<double>::quiet_NaN());

  EXPECT_EQ(inf_val.AsString(), "inf");
  EXPECT_EQ(neg_inf_val.AsString(), "-inf");
  EXPECT_EQ(nan_val.AsString(), "nan");
}

TEST(ValueTest, AsString_OutOfRangeDate_DoesNotThrow) {
  // Fuzz-found (function_fuzzer): Value::AsString() on an out-of-range DATE
  // previously called throwing FormatDateDays(), letting std::runtime_error
  // escape TryEvaluate boundaries via raw_str/raw_view.
  const Value low = Value::DateFromDays(kDateMinDays - 1000);
  const Value high = Value::DateFromDays(kDateMaxDays + 1000);
  EXPECT_NO_THROW(std::ignore = low.AsString());
  EXPECT_NO_THROW(std::ignore = high.AsString());
}

TEST(ValueTest, EncodeMemcomparableFormat_OnNullValue_EncodesNullTag) {
  // NULL keys must be indexable: the memcomparable format encodes NULL as
  // the bare kNull tag (one byte), which sorts below every typed encoding
  // and round-trips back to NULL (index maintenance over nullable columns
  // used to throw "Cannot encode unknown type." and kill INSERTs).
  Value null_val;

  const std::string encoded = null_val.EncodeMemcomparableFormat();
  ASSERT_EQ(encoded.size(), 1U);
  Value decoded;
  ASSERT_EQ(decoded.DecodeMemcomparableFormat(encoded), 1U);
  EXPECT_TRUE(decoded.IsNull());

  // Ordering: NULL below a non-NULL integer encoding.
  const Value zero(int64_t{0});
  EXPECT_LT(encoded, zero.EncodeMemcomparableFormat());
}

TEST(ValueTest,
     EncodeMemcomparableFormat_ArrayWithNullElement_RoundTripsDecodedArray) {
  Value arr =
      Value::Array({Value(int64_t{1}), Value(), Value(int64_t{3})}, "INT64");

  std::string encoded = arr.EncodeMemcomparableFormat();
  Value decoded;
  decoded.DecodeMemcomparableFormat(encoded);

  EXPECT_EQ(decoded, arr);
}

TEST(ValueTest, GreaterThan_WithArrays_ComparesElementsCorrectly) {
  Value a = Value::Array({Value(int64_t{1})}, "INT64");
  Value b = Value::Array({Value(int64_t{2})}, "INT64");

  EXPECT_TRUE(b > a);
  EXPECT_FALSE(a > b);
}

// #11464: operator< must not use raw byte order for VARCHAR while TryLess
// uses the canonical (collation / ENUM rank) order -- std::sort and ORDER BY
// would then disagree on the exact same pair of values.
TEST(ValueTest, OperatorLessAgreesWithTryLessForVarchar) {
  constexpr std::array<std::pair<std::string_view, int>, 5> kTestEnums{{
      {"TESTENUMNEGATIVE", 0},
      {"TESTENUM0", 1},
      {"TESTENUM1", 2},
      {"TESTENUM2", 3},
      {"TESTENUM2147483647", 4},
  }};
  const ScopedComplianceEnumRanks enum_scope(kTestEnums);

  const Value negative("TESTENUMNEGATIVE");
  const Value zero("TESTENUM0");
  const Value ci_a = Value("a").WithCollation(2);  // und:ci
  const Value ci_B = Value("B").WithCollation(2);
  const Value plain_B("B");
  const std::array<std::pair<const Value*, const Value*>, 6> pairs = {
      {{&negative, &zero},
       {&zero, &negative},
       {&ci_a, &ci_B},
       {&ci_B, &ci_a},
       {&ci_B, &zero},
       {&zero, &plain_B}}};
  for (const auto& [lhs, rhs] : pairs) {
    const auto canonical = lhs->TryLess(*rhs);
    ASSERT_TRUE(canonical.HasValue());
    EXPECT_EQ(*lhs < *rhs, canonical.Value());
    EXPECT_EQ(*lhs > *rhs, *rhs < *lhs);
  }
}

TEST(ValueTest, TryLessSkipsTiedContainerPartsUnderCollation) {
  const auto ci = [](const char* s) { return Value(s).WithCollation(2); };
  const auto st = [](std::vector<Value> parts) {
    std::vector<std::pair<std::string, Value>> fields;
    for (Value& v : parts) {
      fields.emplace_back("f", std::move(v));
    }
    return Value::Struct(std::move(fields));
  };
  const auto arr = [](std::vector<Value> parts) {
    return Value::Array(std::move(parts), "STRING");
  };
  const double nan = std::numeric_limits<double>::quiet_NaN();
  // The first part ties without being byte-equal, so the second one decides.
  const std::vector<std::pair<Value, Value>> ordered = {
      {st({ci("A"), Value(1)}), st({ci("a"), Value(10)})},
      {st({ci("a"), Value(1)}), st({ci("A"), Value(10)})},
      {arr({ci("A"), ci("b")}), arr({ci("a"), ci("Z")})},
      {st({st({ci("a")}), Value(1)}), st({st({ci("A")}), Value(2)})},
      {st({arr({ci("a")}), Value(1)}), st({arr({ci("A")}), Value(2)})},
      {arr({ci("A")}), arr({ci("a"), ci("a")})},
      {st({Value(nan), Value(1)}), st({Value(nan), Value(2)})},
      {st({Value(-0.0), Value(1)}), st({Value(0.0), Value(2)})},
      {st({Value(1), Value(1)}), st({Value(1.0), Value(2)})},
      {st({Value(), Value(1)}), st({Value(), Value(2)})},
      {st({Value()}), st({ci("a")})}};
  const std::vector<std::pair<Value, Value>> tied = {
      {st({ci("A"), Value(1)}), st({ci("a"), Value(1)})},
      {arr({ci("A"), ci("b")}), arr({ci("a"), ci("B")})}};

  for (const auto& [low, high] : ordered) {
    SCOPED_TRACE(low.AsString() + " < " + high.AsString());
    const auto forward = low.TryLess(high);
    const auto backward = high.TryLess(low);

    ASSERT_TRUE(forward.HasValue()) << forward.GetStatus();
    ASSERT_TRUE(backward.HasValue()) << backward.GetStatus();
    EXPECT_TRUE(forward.Value());
    EXPECT_FALSE(backward.Value());
    EXPECT_TRUE(high.TryGreater(low).Value());
  }
  for (const auto& [left, right] : tied) {
    SCOPED_TRACE(left.AsString() + " ~ " + right.AsString());
    EXPECT_FALSE(left.TryLess(right).Value());
    EXPECT_FALSE(right.TryLess(left).Value());
  }
}

TEST(ValueTest, TryLessReportsNestedCollationConflicts) {
  const auto st = [](Value v, int n) {
    return Value::Struct({{"s", std::move(v)}, {"n", Value(n)}});
  };
  const Value ci = Value("a").WithCollation(2);
  const Value binary = Value("a").WithCollation(1);
  const std::vector<std::pair<Value, Value>> conflicts = {
      {st(ci, 1), st(binary, 2)},
      {Value::Array({ci}, "STRING"), Value::Array({binary}, "STRING")},
      {st(st(ci, 1), 1), st(st(binary, 1), 2)},
      // `a < b` folds both sides, ORDER BY rejects the pair and folding only
      // the tagged side would contradict the former, so there is no order.
      {st(ci, 1), st(Value("A"), 2)},
      {Value::Array({ci}, "STRING"), Value::Array({Value("B")}, "STRING")},
      {st(st(Value::Array({ci}, "STRING"), 1), 1),
       st(st(Value::Array({Value("A")}, "STRING"), 1), 2)}};

  for (const auto& [left, right] : conflicts) {
    SCOPED_TRACE(left.AsString() + " vs " + right.AsString());
    EXPECT_EQ(left.TryLess(right).GetStatus(), Status::kInvalidArgument);
    EXPECT_EQ(right.TryLess(left).GetStatus(), Status::kInvalidArgument);
  }
  // An earlier part that already differs decides before the conflict.
  const Value low = Value::Struct({{"n", Value(1)}, {"s", ci}});
  const Value high = Value::Struct({{"n", Value(2)}, {"s", binary}});
  EXPECT_TRUE(low.TryLess(high).Value());
}

// GREATEST, LEAST, MIN and MAX fold rows with TryLess, so the order they visit
// the rows in must decide neither the result nor whether there is one, and
// they must accept what ORDER BY accepts.
TEST(ValueTest, ContainerExtremesDoNotDependOnRowOrder) {
  const auto ci = [](const char* s) { return Value(s).WithCollation(2); };
  const auto bin = [](const char* s) { return Value(s).WithCollation(1); };
  const auto st = [](Value v, int n) {
    return Value::Struct({{"s", std::move(v)}, {"n", Value(n)}});
  };
  const auto deep = [&](Value v, int n) {
    return st(Value::Struct({{"a", Value::Array({std::move(v)}, "STRING")}}),
              n);
  };
  const auto json = [](const char* s) { return Value(s).WithJson(); };
  const double nan = std::numeric_limits<double>::quiet_NaN();
  struct Domain {
    std::vector<Value> rows;  // Ascending when `ordered`.
    bool ordered;
  };
  const std::vector<Domain> domains = {
      {{st(Value(), 9), st(ci("a"), 1), st(ci("A"), 2), st(ci("B"), 0)}, true},
      {{st(Value("A"), 2), st(Value("B"), 0), st(Value("a"), 1)}, true},
      {{st(Value("A"), 2), st(bin("B"), 0), st(Value("a"), 1)}, true},
      {{deep(ci("a"), 1), deep(ci("A"), 2), deep(ci("B"), 0)}, true},
      {{st(Value(nan), 1), st(Value(nan), 2), st(Value(-0.0), 3),
        st(Value(0.0), 4)},
       true},
      {{st(json(R"({"K":1})"), 1), st(json(R"({"k":1})"), 0)}, true},
      {{st(ci("a"), 1), st(Value("A"), 2), st(Value("B"), 0)}, false},
      {{st(ci("a"), 1), st(bin("A"), 2), st(bin("B"), 0)}, false},
      {{deep(ci("a"), 1), deep(Value("A"), 2), deep(Value("B"), 0)}, false}};

  for (const Domain& domain : domains) {
    SCOPED_TRACE(domain.rows.front().AsString() + " .. " +
                 domain.rows.back().AsString());
    std::vector<size_t> order(domain.rows.size());
    std::iota(order.begin(), order.end(), size_t{0});
    do {
      size_t least = order[0];
      size_t greatest = order[0];
      SortKeyOrder order_by{true};
      Status extremes = Status::kSuccess;
      Status observed = Status::kSuccess;
      for (const size_t i : order) {
        const Value& row = domain.rows[i];
        const auto below = row.TryLess(domain.rows[least]);
        const auto above = domain.rows[greatest].TryLess(row);
        if (!below.HasValue() || !above.HasValue()) {
          extremes = below.HasValue() ? above.GetStatus() : below.GetStatus();
          break;
        }
        least = below.Value() ? i : least;
        greatest = above.Value() ? i : greatest;
      }
      for (const size_t i : order) {
        if (observed == Status::kSuccess) {
          observed = order_by.Observe(domain.rows[i]);
        }
      }

      if (!domain.ordered) {
        EXPECT_EQ(extremes, Status::kInvalidArgument);
        EXPECT_EQ(observed, Status::kInvalidArgument);
        continue;
      }
      EXPECT_EQ(observed, Status::kSuccess);
      ASSERT_EQ(extremes, Status::kSuccess);
      EXPECT_EQ(least, 0U);
      EXPECT_EQ(greatest, domain.rows.size() - 1);
    } while (std::ranges::next_permutation(order).found);
  }
}

TEST(ValueTest, TryCompare_WithArrays_LexicographicAndPrefixOrdering) {
  Value a = Value::Array({Value(int64_t{1}), Value(int64_t{9})}, "INT64");
  Value b = Value::Array({Value(int64_t{2})}, "INT64");
  Value prefix = Value::Array({Value(int64_t{1})}, "INT64");

  auto lt_ab = a.TryLess(b);
  ASSERT_TRUE(lt_ab.HasValue());
  EXPECT_TRUE(lt_ab.Value());
  auto lt_prefix = prefix.TryLess(a);
  ASSERT_TRUE(lt_prefix.HasValue());
  EXPECT_TRUE(lt_prefix.Value());
  auto gt_nested =
      Value::Array({Value::Array({Value(int64_t{2})}, "INT64")}, "ARRAY<INT64>")
          .TryGreater(Value::Array({Value::Array({Value(int64_t{1})}, "INT64")},
                                   "ARRAY<INT64>"));
  ASSERT_TRUE(gt_nested.HasValue());
  EXPECT_TRUE(gt_nested.Value());
}

// Bug 67: TryLess/TryGreater used std::vector<Value>::operator<, which calls
// the throwing Value::operator< (ExcShimUnwrap).  Arrays containing NULL or
// type-mismatched elements let a C++ exception escape the StatusOr contract
// and crash callers of Expression::TryEvaluate (found by function_fuzzer).
TEST(ValueTest, TryCompare_WithArrays_IncomparableElementsReturnStatusError) {
  Value with_null = Value::Array({Value(), Value(int64_t{1})}, "INT64");
  Value plain = Value::Array({Value(int64_t{2}), Value(int64_t{3})}, "INT64");
  Value mixed = Value::Array({Value("text"), Value(int64_t{1})}, "INT64");

  EXPECT_NO_THROW({
    ASSERT_TRUE(with_null.TryLess(plain).HasValue());
    EXPECT_TRUE(with_null.TryLess(plain).Value());
    ASSERT_TRUE(with_null.TryGreater(plain).HasValue());
    EXPECT_FALSE(with_null.TryGreater(plain).Value());
    ASSERT_TRUE(plain.TryLess(with_null).HasValue());
    EXPECT_FALSE(plain.TryLess(with_null).Value());
    ASSERT_TRUE(plain.TryGreater(with_null).HasValue());
    EXPECT_TRUE(plain.TryGreater(with_null).Value());
    EXPECT_FALSE(mixed.TryLess(plain).HasValue());
    EXPECT_FALSE(mixed.TryGreater(plain).HasValue());
  });
}

TEST(ValueTest, Arithmetic_EdgeCasesAndOverflow_ThrowsRuntimeError) {
  Value min_int(std::numeric_limits<int64_t>::min());
  Value one(int64_t{1});
  Value zero(0);
  Value ten(10);
  Value neg_one(int64_t{-1});

  EXPECT_THROW(std::ignore = (min_int - one), std::runtime_error);
  EXPECT_THROW(std::ignore = (ten / zero), std::runtime_error);
  EXPECT_THROW(std::ignore = (min_int / neg_one), std::runtime_error);
}

TEST(ValueTest, Serialize_ArrayWithEncoderDecoder_RoundTripsSuccessfully) {
  Value arr = Value::Array({Value(int64_t{7}), Value(int64_t{8})}, "INT64");
  std::stringstream ss;
  Encoder enc(ss);

  enc << arr;
  Value restored;
  Decoder dec(ss);
  dec >> restored;

  EXPECT_EQ(restored, arr);
}

TEST(DateTest, FormatDateDays_OutOfRange_ThrowsRuntimeError) {
  int64_t underflow_days = -20000000LL;
  int64_t overflow_days = 20000000LL;

  EXPECT_THROW(std::ignore = FormatDateDays(underflow_days),
               std::runtime_error);
  EXPECT_THROW(std::ignore = FormatDateDays(overflow_days), std::runtime_error);
}

TEST(DateTest, AddDateIntervalDays_YearOverflow_ThrowsRuntimeError) {
  int64_t max_date = ParseDateDays("9999-12-31");
  int64_t min_date = ParseDateDays("0001-01-01");

  EXPECT_THROW(std::ignore = AddDateIntervalDays(max_date, 999999, "year"),
               std::runtime_error);
  EXPECT_THROW(std::ignore = AddDateIntervalDays(min_date, -999999, "year"),
               std::runtime_error);
}

TEST(DateTest, ParseDateDays_InvalidDateStrings_ThrowsRuntimeError) {
  int64_t valid_date = ParseDateDays("2024-01-01");

  EXPECT_THROW(std::ignore = ParseDateDays("999999999-01-01"),
               std::runtime_error);
  EXPECT_THROW(std::ignore = ParseDateDays("2024-01-01xyz"),
               std::runtime_error);
  EXPECT_THROW(std::ignore = ParseDateDays("2024-01-01 "), std::runtime_error);
  EXPECT_THROW(std::ignore = ParseDateDays("99999999-01-01"),
               std::runtime_error);
  EXPECT_THROW(std::ignore = ParseDateDays("-2024-01-01"), std::runtime_error);
  EXPECT_THROW(std::ignore = ParseDateDays("2024/01/01"), std::runtime_error);
  EXPECT_THROW(std::ignore = ParseDateDays("2024-02-30"), std::runtime_error);
  EXPECT_THROW(std::ignore = ParseDateDays(""), std::runtime_error);
  EXPECT_THROW(std::ignore = AddDateIntervalDays(
                   valid_date, std::numeric_limits<int64_t>::max(), "day"),
               std::runtime_error);
  EXPECT_THROW(std::ignore = AddDateIntervalDays(
                   valid_date, std::numeric_limits<int64_t>::min(), "day"),
               std::runtime_error);
}

TEST(DateTest, SetDefaultTimeZone_CustomAndEmpty_UpdatesOrResetsTimeZone) {
  SetDefaultTimeZone("UTC");
  std::string utc_tz = GetDefaultTimeZone();

  SetDefaultTimeZone("");
  std::string default_tz = GetDefaultTimeZone();

  EXPECT_EQ(utc_tz, "UTC");
  EXPECT_EQ(default_tz, "UTC");
}

TEST(ValueIntervalTest,
     ParseAndJustify_VariousIntervalFormats_ComputesExpectedValues) {
  IntervalValue iv = IntervalValue::Parse("  P1Y");
  SetSessionConstant("foo_cov", "bar_cov");

  IntervalValue neg_days{.months = 0, .days = -45, .nanos = 0};
  IntervalValue justified_days = neg_days.JustifyDays();

  IntervalValue neg_nanos{
      .months = 0, .days = 0, .nanos = -(35LL * 24LL * 3600LL * 1000000000LL)};
  IntervalValue justified_nanos = neg_nanos.JustifyInterval();

  IntervalValue iv_min = IntervalValue::Parse("5", "minute");
  IntervalValue iv_quarter = IntervalValue::Parse("2", "quarter");
  IntervalValue iv_quarters = IntervalValue::Parse("3", "quarters");
  IntervalValue iv_week = IntervalValue::Parse("2", "week");
  IntervalValue iv_weeks = IntervalValue::Parse("1", "weeks");
  IntervalValue iv_days = IntervalValue::Parse("5", "days");
  IntervalValue iv_ms = IntervalValue::Parse("100", "milliseconds");
  IntervalValue iv_us = IntervalValue::Parse("500", "microseconds");
  IntervalValue iv_ns = IntervalValue::Parse("42", "nanoseconds");
  IntervalValue iv_hours = IntervalValue::Parse("-2", "hours");
  IntervalValue iv_minutes = IntervalValue::Parse("+3", "minutes");

  IntervalValue iso_ymd = IntervalValue::Parse("P1Y2M3D");
  IntervalValue iso_hms = IntervalValue::Parse("PT1H2M3S");
  IntervalValue iso_complex = IntervalValue::Parse("P+1Y-2M+3DT-1H+2M-3.5S");
  IntervalValue iso_empty_p = IntervalValue::Parse("P");
  IntervalValue iso_empty_pt = IntervalValue::Parse("PT");

  IntervalValue iv_zero{};
  IntervalValue j_zero = iv_zero.JustifyInterval();
  IntervalValue j_days = iv_zero.JustifyDays();
  IntervalValue j_hours = iv_zero.JustifyHours();

  EXPECT_EQ(iv.months, 12);
  EXPECT_EQ(GetSessionConstant("foo_cov"), "bar_cov");
  EXPECT_TRUE(HasSessionConstant("foo_cov"));
  EXPECT_EQ(justified_days.months, -1);
  EXPECT_EQ(justified_days.days, -15);
  EXPECT_LT(justified_nanos.months, 0);

  EXPECT_THROW(std::ignore = IntervalValue::Parse("P1X"), std::runtime_error);
  EXPECT_THROW(std::ignore = IntervalValue::Parse("PT1X"), std::runtime_error);
  EXPECT_THROW(std::ignore = IntervalValue::Parse("P1"), std::runtime_error);
  EXPECT_THROW(std::ignore = IntervalValue::Parse("P-X"), std::runtime_error);

  EXPECT_EQ(iv_min.nanos, 5LL * 60LL * 1000000000LL);
  EXPECT_EQ(iv_quarter.months, 6);
  EXPECT_EQ(iv_quarters.months, 9);
  EXPECT_EQ(iv_week.days, 14);
  EXPECT_EQ(iv_weeks.days, 7);
  EXPECT_EQ(iv_days.days, 5);
  EXPECT_EQ(iv_ms.nanos, 100000000);
  EXPECT_EQ(iv_us.nanos, 500000);
  EXPECT_EQ(iv_ns.nanos, 42);
  EXPECT_EQ(iv_hours.nanos, -7200000000000LL);
  EXPECT_EQ(iv_minutes.nanos, 180000000000LL);

  EXPECT_EQ(iso_ymd.months, 14);
  EXPECT_EQ(iso_hms.nanos, (3600 + 120 + 3) * 1000000000LL);
  EXPECT_EQ(iso_complex.months, 10);
  EXPECT_EQ(iso_empty_p.months, 0);
  EXPECT_EQ(iso_empty_pt.nanos, 0);

  EXPECT_EQ(j_zero.months, 0);
  EXPECT_EQ(j_zero.days, 0);
  EXPECT_EQ(j_zero.nanos, 0);
  EXPECT_EQ(j_days.months, 0);
  EXPECT_EQ(j_hours.days, 0);
}

TEST(ValueIntervalTest, JustifyHours_WithHugeInterval_ThrowsInsteadOfWrapping) {
  // Fixed: days * kDayNanos overflowed silently for parseable intervals,
  // returning garbage (UB). It must now throw like the date layer does.
  const IntervalValue huge = IntervalValue::Parse("P4000000000D");
  EXPECT_THROW(std::ignore = huge.JustifyHours(), std::runtime_error);
  EXPECT_THROW(std::ignore = huge.JustifyInterval(), std::runtime_error);
}

TEST(ValueIntervalTest, Comparison_WithHugeIntervals_KeepsOrderAndEquality) {
  // Fixed: operator== / <=> used to fold via mod-2^64 arithmetic, making
  // distinct huge intervals "equal".
  const IntervalValue big = IntervalValue::Parse("P296Y");
  const IntervalValue small = IntervalValue::Parse("P295Y");
  EXPECT_FALSE(big == small);
  EXPECT_TRUE(small < big);
  EXPECT_TRUE(big == big);

  // Beyond ~3558 years the total nanoseconds no longer fit in int64_t.
  EXPECT_THROW(std::ignore = IntervalValue::Parse("P99999999Y").TotalNanos(),
               std::runtime_error);
}

TEST(ValueIntervalTest, Arithmetic_WithHugeOperands_ThrowsOnOverflow) {
  const IntervalValue huge = IntervalValue::Parse("P4000000000D");
  EXPECT_EQ((huge + huge).days, 8000000000LL);
  EXPECT_EQ((huge * 2).days, 8000000000LL);
  EXPECT_EQ((-huge).days, -4000000000LL);

  const IntervalValue max_days{.days = INT64_MAX};
  const IntervalValue min_days{.days = INT64_MIN};
  EXPECT_THROW(std::ignore = max_days + huge, std::runtime_error);
  EXPECT_THROW(std::ignore = max_days * 2, std::runtime_error);
  EXPECT_THROW(std::ignore = -min_days, std::runtime_error);

  const IntervalValue normal = IntervalValue::Parse("P1D");
  const IntervalValue sum = normal + normal;
  EXPECT_EQ(sum.days, 2);
  EXPECT_EQ(sum, IntervalValue(0, 2, 0));
}

TEST(ValueTypeTest, ValueTypeToString_AllEnumValues_ReturnsExpectedString) {
  EXPECT_EQ(ValueTypeToString(ValueType::kNull), "(null)");
  EXPECT_EQ(ValueTypeToString(ValueType::kInt64), "Integer");
  EXPECT_EQ(ValueTypeToString(ValueType::kVarChar), "Varchar");
  EXPECT_EQ(ValueTypeToString(ValueType::kDouble), "Double");
  EXPECT_EQ(ValueTypeToString(ValueType::kDate), "Date");
  EXPECT_EQ(ValueTypeToString(ValueType::kArray), "Array");
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  const auto invalid_type = static_cast<ValueType>(99);
  EXPECT_EQ(ValueTypeToString(invalid_type), "unknown value type");
}

TEST(FunctionTest, DecodedArityMustFitAndAgreeWithDeclaredArguments) {
  const auto valid = [](const std::vector<Type>& args, int64_t count) {
    std::stringstream stream;
    Encoder encoder(stream);
    encoder << std::string("f") << args << Type(TypeTag::kBigInt) << count;
    Decoder decoder(stream);
    Function function;
    decoder >> function;
    return !decoder.Failed();
  };
  EXPECT_TRUE(valid({}, 3));
  EXPECT_FALSE(valid({}, -1));
  EXPECT_FALSE(valid({}, int64_t{1} << 32));
  EXPECT_FALSE(valid({Type(TypeTag::kBigInt)}, 2));
}

TEST(FunctionTest, Serialize_CustomFunction_RoundTripsThroughDecoder) {
  Function f_def;
  Function f_named("my_func", 3);
  Function original("add", {Type(TypeTag::kBigInt), Type(TypeTag::kBigInt)},
                    Type(TypeTag::kBigInt));
  std::stringstream ss;
  Encoder enc(ss);

  enc << original;
  Function restored;
  Decoder dec(ss);
  dec >> restored;

  std::stringstream ss2;
  Encoder enc2(ss2);
  enc2 << restored;

  EXPECT_EQ(ss.str(), ss2.str());
}

TEST(TypeTest, Serialize_TypeTag_RoundTripsThroughDecoder) {
  Type t;
  Type original(TypeTag::kVarChar);
  std::stringstream ss;
  Encoder enc(ss);

  enc << original;
  Type restored;
  Decoder dec(ss);
  dec >> restored;

  EXPECT_EQ(t.GetType(), TypeTag::kInvalid);
  EXPECT_FALSE(t.IsValid());
  EXPECT_EQ(restored.GetType(), TypeTag::kVarChar);
  EXPECT_TRUE(restored.IsValid());
}

TEST(ValueTest,
     Comparison_IntervalShapedAndGenericStrings_OrdersLexicographically) {
  Value iv1("1-2 3 4:5:6");
  Value iv2("2-0 0 0:0:0");
  Value s1("foo-bar");
  Value s2("hello");

  EXPECT_TRUE(iv1 < iv2);
  EXPECT_FALSE(iv2 < iv1);
  EXPECT_TRUE(iv2 > iv1);
  EXPECT_FALSE(iv1 > iv2);
  EXPECT_TRUE(s1 < s2);
  EXPECT_FALSE(s2 < s1);
  EXPECT_TRUE(s2 > s1);
  EXPECT_FALSE(s1 > s2);
}

TEST(ValueTest, UnsignedInt64_ComparisonAndOrdering) {
  const Value u0 = Value(0ULL).WithUnsigned();
  const Value u10 = Value(10ULL).WithUnsigned();
  const Value umax = Value(std::numeric_limits<uint64_t>::max()).WithUnsigned();

  const Value s_neg = Value(-1);
  const Value s_0 = Value(0);
  const Value s_10 = Value(10);
  const Value s_max = Value(std::numeric_limits<int64_t>::max());

  // Unsigned vs Unsigned
  EXPECT_TRUE(u0 < u10);
  EXPECT_FALSE(u10 < u0);
  EXPECT_TRUE(u10 < umax);
  EXPECT_FALSE(umax < u10);
  EXPECT_TRUE(u0 < umax);
  EXPECT_FALSE(umax < u0);

  EXPECT_TRUE(umax > u10);
  EXPECT_TRUE(u10 > u0);
  EXPECT_FALSE(u0 > umax);

  EXPECT_TRUE(u10 <= u10);
  EXPECT_TRUE(u10 >= u10);
  EXPECT_TRUE(u10 == u10);
  EXPECT_TRUE(umax == umax);
  EXPECT_FALSE(u10 == umax);
  EXPECT_TRUE(u10 != umax);

  EXPECT_EQ(CompareForOrderBy(u0, umax), -1);
  EXPECT_EQ(CompareForOrderBy(umax, u0), 1);
  EXPECT_EQ(CompareForOrderBy(u10, umax), -1);
  EXPECT_EQ(CompareForOrderBy(umax, u10), 1);
  EXPECT_EQ(CompareForOrderBy(umax, umax), 0);
  EXPECT_EQ(CompareForOrderBy(u0, u0), 0);

  // Signed vs Unsigned (mixed signedness)
  EXPECT_TRUE(s_neg < u0);
  EXPECT_FALSE(u0 < s_neg);
  EXPECT_TRUE(s_neg < u10);
  EXPECT_FALSE(u10 < s_neg);
  EXPECT_TRUE(s_neg < umax);
  EXPECT_FALSE(umax < s_neg);

  EXPECT_FALSE(s_neg == umax);
  EXPECT_FALSE(umax == s_neg);
  EXPECT_TRUE(s_neg != umax);
  EXPECT_TRUE(s_10 == u10);
  EXPECT_TRUE(u10 == s_10);
  EXPECT_TRUE(s_0 == u0);

  EXPECT_TRUE(s_10 < umax);
  EXPECT_TRUE(umax > s_10);
  EXPECT_TRUE(s_max < umax);
  EXPECT_TRUE(umax > s_max);

  EXPECT_EQ(CompareForOrderBy(s_neg, u0), -1);
  EXPECT_EQ(CompareForOrderBy(u0, s_neg), 1);
  EXPECT_EQ(CompareForOrderBy(s_neg, umax), -1);
  EXPECT_EQ(CompareForOrderBy(umax, s_neg), 1);
  EXPECT_EQ(CompareForOrderBy(s_10, u10), 0);
  EXPECT_EQ(CompareForOrderBy(u10, s_10), 0);
  EXPECT_EQ(CompareForOrderBy(s_max, umax), -1);
  EXPECT_EQ(CompareForOrderBy(umax, s_max), 1);
}

TEST(ValueAuditTest, MixedUnsignedDivisionAndModuloKeepSignedOperands) {
  const Value unsigned_two = Value(2).WithUnsigned();
  const Value unsigned_max = Value(int64_t{-1}).WithUnsigned();
  for (const auto& [left, right, quotient, remainder] :
       std::vector<std::tuple<Value, Value, Value, Value>>{
           {Value(-5), unsigned_two, Value(-2), Value(-1)}}) {
    auto div = left.TryArithmetic(right, BinaryOperation::kDivide);
    auto mod = left.TryArithmetic(right, BinaryOperation::kModulo);
    ASSERT_TRUE(div.HasValue()) << div.GetStatus();
    ASSERT_TRUE(mod.HasValue()) << mod.GetStatus();
    EXPECT_EQ(div.Value(), quotient);
    EXPECT_EQ(div.Value().IsUnsigned(), quotient.IsUnsigned());
    EXPECT_EQ(mod.Value(), remainder);
    EXPECT_EQ(mod.Value().IsUnsigned(), remainder.IsUnsigned());
  }
  // A UINT64 dividend over a signed negative divisor is an error for both
  // division and modulo (project decision, 2026-11-20).
  for (const auto& [left, right] : std::vector<std::pair<Value, Value>>{
           {Value(5).WithUnsigned(), Value(-2)},
           {unsigned_max, Value(-2)},
           {Value(std::numeric_limits<int64_t>::min()).WithUnsigned(),
            Value(-1)}}) {
    EXPECT_FALSE(left.TryArithmetic(right, BinaryOperation::kDivide).HasValue())
        << left << " / " << right;
    EXPECT_FALSE(left.TryArithmetic(right, BinaryOperation::kModulo).HasValue())
        << left << " % " << right;
  }
  EXPECT_FALSE(unsigned_max.TryArithmetic(Value(-1), BinaryOperation::kDivide)
                   .HasValue());
  EXPECT_FALSE(unsigned_max.TryArithmetic(Value(0), BinaryOperation::kDivide)
                   .HasValue());
  EXPECT_FALSE(
      Value(-1)
          .TryArithmetic(Value(0).WithUnsigned(), BinaryOperation::kModulo)
          .HasValue());
}

TEST(ValueTest, UnsignedInt64_ArithmeticAndStringConversion) {
  const Value u0 = Value(int64_t{0}).WithUnsigned();
  const Value u10 = Value(int64_t{10}).WithUnsigned();
  const Value umax =
      Value(static_cast<int64_t>(std::numeric_limits<uint64_t>::max()))
          .WithUnsigned();
  const Value u_half = Value(static_cast<int64_t>(1ULL << 63)).WithUnsigned();

  // AsString
  EXPECT_EQ(umax.AsString(), "18446744073709551615");
  EXPECT_EQ(u0.AsString(), "0");
  EXPECT_EQ(u10.AsString(), "10");

  // Addition
  auto add_res = (umax - u10) + u10;
  ASSERT_TRUE(add_res.IsUnsigned());
  EXPECT_EQ(add_res, umax);

  auto add_overflow = umax.TryArithmetic(Value(int64_t{1}).WithUnsigned(),
                                         BinaryOperation::kAdd);
  EXPECT_FALSE(add_overflow.HasValue());

  // Subtraction
  auto sub_res = umax - u10;
  ASSERT_TRUE(sub_res.IsUnsigned());
  EXPECT_EQ(sub_res + u10, umax);

  auto sub_overflow = u0.TryArithmetic(Value(int64_t{1}).WithUnsigned(),
                                       BinaryOperation::kSubtract);
  EXPECT_FALSE(sub_overflow.HasValue());

  // Multiplication
  auto mul_res = u_half.TryArithmetic(Value(int64_t{1}).WithUnsigned(),
                                      BinaryOperation::kMultiply);
  ASSERT_TRUE(mul_res.HasValue());
  EXPECT_EQ(mul_res.Value(), u_half);

  auto mul_overflow = umax.TryArithmetic(Value(int64_t{2}).WithUnsigned(),
                                         BinaryOperation::kMultiply);
  EXPECT_FALSE(mul_overflow.HasValue());

  // Division
  auto div_res = umax / Value(int64_t{2}).WithUnsigned();
  ASSERT_TRUE(div_res.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(div_res.value.int_value),
            9223372036854775807ULL);

  auto div_zero = umax.TryArithmetic(u0, BinaryOperation::kDivide);
  EXPECT_FALSE(div_zero.HasValue());

  // Modulo
  auto mod_res = umax % u10;
  ASSERT_TRUE(mod_res.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(mod_res.value.int_value), 5ULL);

  auto mod_zero = umax.TryArithmetic(u0, BinaryOperation::kModulo);
  EXPECT_FALSE(mod_zero.HasValue());

  // Bitwise
  auto and_res = umax & u10;
  EXPECT_TRUE(and_res.IsUnsigned());
  EXPECT_EQ(and_res, u10);

  auto or_res = u0 | u10;
  EXPECT_TRUE(or_res.IsUnsigned());
  EXPECT_EQ(or_res, u10);

  auto xor_res = umax ^ u10;
  EXPECT_TRUE(xor_res.IsUnsigned());
  EXPECT_EQ(xor_res ^ u10, umax);
}

TEST(ValueTest, HyphenatedWordsAreNotIntervalKeys) {
  const Value left("4-th avenue");
  const Value right("4-rd avenue");
  EXPECT_NE(left, right);
  EXPECT_LT(right, left);
  const Value cyrillic_left("4-й расписок фронт");
  const Value cyrillic_right("4-я расписок фронт");
  EXPECT_NE(cyrillic_left, cyrillic_right);
  const std::unordered_set<Value> distinct{cyrillic_left, cyrillic_right};
  EXPECT_EQ(distinct.size(), 2);
  EXPECT_NE(Value("0-12 0 0:0:0"), Value("1-0 0 0:0:0"));
  EXPECT_EQ(Value::Interval(IntervalValue::Parse("0-12 0 0:0:0")),
            Value::Interval(IntervalValue::Parse("1-0 0 0:0:0")));
}

// T3269: operator> is the verbatim mirror of the forward operator< (inline
// homogeneous fast path + LessSlow total order), so the three-way relations
// stay trichotomous on every domain without operator> paying the StatusOr
// TryGreater round-trip (which re-parsed even plain VARCHARs as intervals).
TEST(ValueTest, GreaterIsMirrorOfLessAcrossDomains) {
  const std::vector<std::vector<Value>> groups = {
      {Value(int64_t{1}), Value(int64_t{40})},
      {Value("a"), Value("b"), Value(std::string(400, 'a')),
       Value(std::string(400, 'b'))},
      {Value(1.5), Value(-2.25), Value(0.0)},
      {Value::Interval(IntervalValue::Parse("1-0 0 0:0:0")),
       Value::Interval(IntervalValue::Parse("0 0 2:0:0")),
       Value::Interval(IntervalValue::Parse("0-12 0 0:0:0"))},
      {Value::Array({Value(int64_t{1})}, "INT64"),
       Value::Array({Value(int64_t{2})}, "INT64")}};
  for (const auto& group : groups) {
    for (const Value& x : group) {
      for (const Value& y : group) {
        EXPECT_EQ(x > y, y < x);
        EXPECT_EQ(x >= y, !(x < y));
        EXPECT_EQ(x <= y, !(y < x));
      }
    }
  }
  // Interval ordering stays semantic (1 year beats 2 hours) through the
  // mirrored path, and long plain VARCHARs compare byte-wise inline.
  EXPECT_TRUE(Value::Interval(IntervalValue::Parse("1-0 0 0:0:0")) >
              Value::Interval(IntervalValue::Parse("0 0 2:0:0")));
  EXPECT_TRUE(Value(std::string(400, 'b')) > Value(std::string(400, 'a')));
}

// T1320: AsInt64 is the INT64 domain only; the DATE day count has its own
// accessor, and the owning string setter says "copy" in its name.
TEST(ValueTest, AsInt64RejectsDateAndAsDateDaysReadsDayCount) {
  EXPECT_EQ(Value(int64_t{7}).AsInt64(), 7);
  const Value day = Value::DateFromDays(20000);
  EXPECT_THROW(std::ignore = day.AsInt64(), std::runtime_error);
  EXPECT_EQ(day.AsDateDays(), 20000);
  EXPECT_EQ(Value(int64_t{3}).AsDateDays(), 3);
  EXPECT_THROW(std::ignore = Value(1.5).AsDateDays(), std::runtime_error);
  // CopyFromStringView keeps the deep-copy semantics the old SetStringView
  // name hid (mutation of the source view must not alias through).
  std::string source = "hello";
  Value v;
  v.CopyFromStringView(source);
  source[0] = 'H';
  EXPECT_EQ(v.AsStringView(), "hello");
}

TEST(ValueTest, MoveStringReleasesOwnedPayloadWhenNoMutableReferenceTaken) {
  Value owned(std::string(256, 'x'));
  ASSERT_GT(owned.owned_data.RetainedHeapBytes(), 0U);

  const std::string moved = owned.MoveString();

  EXPECT_EQ(moved, std::string(256, 'x'));
  EXPECT_TRUE(owned.IsNull());
  EXPECT_EQ(owned.owned_data.RetainedHeapBytes(), 0U);
}

TEST(ValueTest, HashMatchesEqualityAcrossCollationTags) {
  const Value plain("abc");
  const Value ci = Value("abc").WithCollation(2);
  const std::hash<Value> hasher;

  const bool equal = (plain == ci);
  const size_t plain_hash = hasher(plain);
  const size_t ci_hash = hasher(ci);
  const std::unordered_set<Value> unique_values{plain, ci};

  EXPECT_TRUE(equal);
  EXPECT_EQ(plain_hash, ci_hash);
  EXPECT_EQ(unique_values.size(), 1U);
}

TEST(ValueTest, EncodeMemcomparableDoubleOrdersNullBeforeNaNBeforeNegInf) {
  const Value null_v;
  const Value nan_v(std::numeric_limits<double>::quiet_NaN());
  const Value neg_inf(-std::numeric_limits<double>::infinity());
  const Value finite(-1.5);
  const Value pos_inf(std::numeric_limits<double>::infinity());

  const std::string enc_null = null_v.EncodeMemcomparableFormat();
  const std::string enc_nan = nan_v.EncodeMemcomparableFormat();
  const std::string enc_neg_inf = neg_inf.EncodeMemcomparableFormat();
  const std::string enc_finite = finite.EncodeMemcomparableFormat();
  const std::string enc_pos_inf = pos_inf.EncodeMemcomparableFormat();
  Value decoded_nan;
  decoded_nan.DecodeMemcomparableFormat(enc_nan);

  EXPECT_LT(enc_null, enc_nan);
  EXPECT_LT(enc_nan, enc_neg_inf);
  EXPECT_LT(enc_neg_inf, enc_finite);
  EXPECT_LT(enc_finite, enc_pos_inf);
  EXPECT_TRUE(std::isnan(decoded_nan.value.double_value));
}

TEST(ValueTest, CopyAndMovePreserveOwnedVarcharSubslices) {
  std::string raw(64, 'a');
  raw.replace(5, 5, "slice");
  Value src(std::move(raw));
  const std::string_view full = src.owned_data;
  src.value.varchar_value = full.substr(5, 5);

  Value copied(src);
  Value assigned;
  assigned = src;
  Value moved(std::move(src));
  Value move_assigned;
  move_assigned = std::move(copied);

  EXPECT_EQ(assigned.AsStringView(), "slice");
  EXPECT_EQ(moved.AsStringView(), "slice");
  EXPECT_EQ(move_assigned.AsStringView(), "slice");
}

TEST(ValueTest, BytesTypeRoundTripOrderingAndMemcomparable) {
  const std::string raw_bin("\x00\x01\xff\x80\xfe", 5);
  const Value b1 = Value::Bytes(raw_bin);
  const Value b2 = Value::Bytes(std::string_view(raw_bin));
  const Value b3 = Value::Bytes("abc");
  const Value s3("abc");

  EXPECT_EQ(b1.type, ValueType::kBytes);
  EXPECT_TRUE(b1.IsBytes());
  EXPECT_EQ(b1.AsBytesView(), raw_bin);
  EXPECT_EQ(b1, b2);
  EXPECT_NE(b3, s3);
  EXPECT_FALSE(b3.TryLess(s3).HasValue());
  EXPECT_EQ(b3.AsString(), "b\"abc\"");
  EXPECT_EQ(Value::Bytes(std::string("\x00\xff", 2)).AsString(),
            "b\"\\x00\\xff\"");

  // Copy & move semantics preserve kBytes and arbitrary binary payload.
  Value copied(b1);
  Value moved(std::move(copied));
  EXPECT_EQ(moved.type, ValueType::kBytes);
  EXPECT_EQ(moved.AsBytesView(), raw_bin);

  // Encoder / Decoder round-trip.
  std::stringstream ss;
  Encoder enc(ss);
  enc << b1;
  Decoder dec(ss);
  Value decoded;
  dec >> decoded;
  EXPECT_EQ(decoded.type, ValueType::kBytes);
  EXPECT_EQ(decoded, b1);

  // Memcomparable round-trip and lexicographical ordering.
  const Value b_empty = Value::Bytes("");
  const Value b_a = Value::Bytes(std::string("\x00\x01", 2));
  const Value b_b = Value::Bytes(std::string("\x00\xff", 2));
  const Value b_c = Value::Bytes(std::string("\xff", 1));
  const std::string enc_empty = b_empty.EncodeMemcomparableFormat();
  const std::string enc_a = b_a.EncodeMemcomparableFormat();
  const std::string enc_b = b_b.EncodeMemcomparableFormat();
  const std::string enc_c = b_c.EncodeMemcomparableFormat();
  EXPECT_LT(enc_empty, enc_a);
  EXPECT_LT(enc_a, enc_b);
  EXPECT_LT(enc_b, enc_c);

  Value mem_decoded;
  mem_decoded.DecodeMemcomparableFormat(enc_b);
  EXPECT_EQ(mem_decoded.type, ValueType::kBytes);
  EXPECT_EQ(mem_decoded, b_b);

  // Tag must not collide with UINT64 (6) or INTERVAL (7).
  Value u64(int64_t{1});
  u64.SetUnsigned();
  const Value iv = Value::Interval({12, 0, 0});
  EXPECT_NE(enc_b[0], u64.EncodeMemcomparableFormat()[0]);
  EXPECT_NE(enc_b[0], iv.EncodeMemcomparableFormat()[0]);
}

TEST(ValueTest, TypedStructRoundTripAndOrdering) {
  const Value date_arr = Value::Array(
      {Value::DateFromDays(19723), Value::DateFromDays(19724)}, "DATE");
  const Value str_arr = Value::Array(
      {Value("2024-01-01"), Value("__tinylamb_date__:2024-03-15")}, "STRING");
  const Value empty_date_arr = Value::Array({}, "DATE");

  const Value s = Value::Struct({
      {"dates", date_arr},
      {"strs", str_arr},
      {"empty_dates", empty_date_arr},
      {"null_val", Value()},
      {"nested", Value::Struct({{"k", Value(int64_t{42})}})},
  });
  EXPECT_EQ(s.type, ValueType::kStruct);
  ASSERT_EQ(s.StructFields().size(), 5U);
  EXPECT_EQ(s.StructFields()[0].second.type, ValueType::kArray);
  EXPECT_EQ(s.StructFields()[0].second.ArrayElementSqlType(), "DATE");
  EXPECT_EQ(s.StructFields()[1].second.ArrayElementSqlType(), "STRING");
  EXPECT_EQ(s.StructFields()[1].second.ArrayElements()[1].type,
            ValueType::kVarChar);
  EXPECT_EQ(s.StructFields()[1].second.ArrayElements()[1].value.varchar_value,
            "__tinylamb_date__:2024-03-15");
  EXPECT_EQ(s.StructFields()[2].second.ArrayElementSqlType(), "DATE");
  EXPECT_TRUE(s.StructFields()[2].second.ArrayElements().empty());
  EXPECT_TRUE(s.StructFields()[3].second.IsNull());

  // Binary Serialize / Deserialize round-trip preserves field names and types.
  std::string buf(s.Size(), '\0');
  const size_t written = s.Serialize(buf.data());
  EXPECT_EQ(written, s.Size());
  Value deserialized;
  Status deser_st = Status::kSuccess;
  const size_t consumed =
      deserialized.DeserializeInto(buf.data(), ValueType::kStruct, &deser_st);
  EXPECT_EQ(deser_st, Status::kSuccess);
  EXPECT_EQ(consumed, written);
  EXPECT_EQ(deserialized.type, ValueType::kStruct);
  EXPECT_EQ(deserialized, s);
  EXPECT_EQ(deserialized.StructFields()[0].first, "dates");
  EXPECT_EQ(deserialized.StructFields()[0].second.ArrayElementSqlType(),
            "DATE");
  EXPECT_EQ(deserialized.StructFields()[1].second.ArrayElementSqlType(),
            "STRING");
  EXPECT_EQ(deserialized.StructFields()[2].second.ArrayElementSqlType(),
            "DATE");

  // Stream Encoder / Decoder round-trip.
  std::stringstream ss;
  Encoder enc(ss);
  enc << s;
  Decoder dec(ss);
  Value decoded;
  dec >> decoded;
  EXPECT_EQ(decoded.type, ValueType::kStruct);
  EXPECT_EQ(decoded, s);

  // Memcomparable ordering and round-trip.
  const Value s1 = Value::Struct({{"a", Value(int64_t{1})}, {"b", Value("x")}});
  const Value s2 = Value::Struct({{"a", Value(int64_t{1})}, {"b", Value("y")}});
  const Value s3 = Value::Struct({{"a", Value(int64_t{2})}, {"b", Value("a")}});
  EXPECT_LT(s1.EncodeMemcomparableFormat(), s2.EncodeMemcomparableFormat());
  EXPECT_LT(s2.EncodeMemcomparableFormat(), s3.EncodeMemcomparableFormat());
  EXPECT_EQ(std::hash<Value>{}(s), std::hash<Value>{}(deserialized));

  Value mem_decoded;
  mem_decoded.DecodeMemcomparableFormat(s1.EncodeMemcomparableFormat());
  EXPECT_EQ(mem_decoded.type, ValueType::kStruct);
  EXPECT_EQ(mem_decoded, s1);
}

TEST(ValueTest, PeekSerializedSizeAcceptsArrayOfVectorElements) {
  std::string payload;
  ASSERT_EQ(EncodeVectorPayload(std::vector<float>{1.0F, 2.0F}, &payload),
            Status::kSuccess);
  const Value vec = Value::VectorFromPayload(payload);
  ASSERT_TRUE(vec.IsVector());
  ASSERT_EQ(vec.Collation(), 5U);
  const Value arr = Value::Array({vec, Value()}, "VECTOR(2)");
  const Schema sc("t", {Column("vecs", ValueType::kArray)});
  const Row row({arr});
  std::string buf(row.Size(), '\0');
  const size_t written = row.Serialize(buf.data());
  ASSERT_EQ(written, buf.size());

  const size_t peeked = Row::PeekSerializedSize(buf.data(), buf.size(), sc);
  Row decoded;
  const size_t consumed =
      decoded.DeserializeBounded(buf.data(), buf.size(), sc);

  EXPECT_EQ(peeked, written);
  EXPECT_EQ(consumed, written);
  ASSERT_EQ(decoded.Size(), row.Size());
  ASSERT_EQ(decoded[0].type, ValueType::kArray);
  ASSERT_EQ(decoded[0].ArrayElements().size(), 2U);
  EXPECT_TRUE(decoded[0].ArrayElements()[0].IsVector());
  EXPECT_EQ(decoded[0].ArrayElements()[0], vec);
  EXPECT_TRUE(decoded[0].ArrayElements()[1].IsNull());
}

TEST(ValueTest, NumericRoundTripOrderingHashAndMemcomparable) {
  const auto n_neg = Numeric128::Parse("-12345678901234567890.5", 38, 9);
  const auto n_zero = Numeric128::Zero(4);
  const auto n_one_s1 = Numeric128::Parse("1.0", 38, 1);
  const auto n_one_s2 = Numeric128::Parse("1.00", 38, 2);
  const auto n_big_int = Numeric128::Parse("9007199254740993", 38, 0);
  const auto n_big_int_plus1 = Numeric128::Parse("9007199254740994", 38, 0);
  ASSERT_TRUE(n_neg.HasValue());
  ASSERT_TRUE(n_one_s1.HasValue());
  ASSERT_TRUE(n_one_s2.HasValue());
  ASSERT_TRUE(n_big_int.HasValue());
  ASSERT_TRUE(n_big_int_plus1.HasValue());

  const Value v_neg = Value::Numeric(n_neg.Value());
  const Value v_zero = Value::Numeric(n_zero);
  const Value v_one_s1 = Value::Numeric(n_one_s1.Value());
  const Value v_one_s2 = Value::Numeric(n_one_s2.Value());
  const Value v_big = Value::Numeric(n_big_int.Value());
  const Value v_big_p1 = Value::Numeric(n_big_int_plus1.Value());

  EXPECT_EQ(ValueTypeToString(ValueType::kNumeric), "Numeric");
  EXPECT_EQ(ElementSqlTypeName(ValueType::kNumeric), "NUMERIC");
  EXPECT_TRUE(v_neg.IsNumeric());
  EXPECT_EQ(v_neg.AsNumeric(), n_neg.Value());
  EXPECT_EQ(v_neg.AsString(), "-12345678901234567890.5");
  EXPECT_FALSE(v_zero.Truthy());
  EXPECT_TRUE(v_one_s1.Truthy());

  EXPECT_EQ(v_one_s1, v_one_s2);
  EXPECT_EQ(std::hash<Value>{}(v_one_s1), std::hash<Value>{}(v_one_s2));
  EXPECT_EQ(CompareForOrderBy(v_one_s1, v_one_s2), 0);
  EXPECT_LT(v_neg, v_zero);
  EXPECT_LT(v_zero, v_one_s1);
  EXPECT_LT(v_big, v_big_p1);

  const Value int_exact(int64_t{9007199254740993LL});
  const Value int_smaller(int64_t{9007199254740992LL});
  const Value dbl_9007199254740992(9007199254740992.0);
  EXPECT_EQ(v_big, int_exact);
  EXPECT_EQ(int_exact, v_big);
  EXPECT_GT(v_big, int_smaller);
  EXPECT_LT(int_smaller, v_big);
  EXPECT_NE(v_big, dbl_9007199254740992);
  EXPECT_GT(v_big, dbl_9007199254740992);
  EXPECT_LT(dbl_9007199254740992, v_big);
  EXPECT_EQ(v_one_s1, Value(1.0));
  EXPECT_EQ(Value(1.0), v_one_s2);

  std::string raw_buf(v_neg.Size(), '\0');
  const size_t raw_written = v_neg.Serialize(raw_buf.data());
  Value raw_decoded;
  Status raw_st = Status::kSuccess;
  const size_t raw_consumed =
      raw_decoded.DeserializeInto(raw_buf.data(), ValueType::kNumeric, &raw_st);
  const auto skipped =
      Value::TrySkipSerialized(raw_buf.data(), ValueType::kNumeric);

  EXPECT_EQ(raw_written, Numeric128::kSerializedSize);
  EXPECT_EQ(raw_st, Status::kSuccess);
  EXPECT_EQ(raw_consumed, raw_written);
  ASSERT_TRUE(skipped.HasValue());
  EXPECT_EQ(skipped.Value(), raw_written);
  EXPECT_EQ(raw_decoded, v_neg);

  const Value arr = Value::Array({v_neg, Value(), v_one_s1}, "NUMERIC");
  const Schema sc(
      "t", {Column("n", ValueType::kNumeric), Column("a", ValueType::kArray)});
  const Row row({v_big, arr});
  std::string row_buf(row.Size(), '\0');
  const size_t row_written = row.Serialize(row_buf.data());
  const size_t peeked =
      Row::PeekSerializedSize(row_buf.data(), row_buf.size(), sc);
  Row row_decoded;
  const size_t row_consumed =
      row_decoded.DeserializeBounded(row_buf.data(), row_buf.size(), sc);

  EXPECT_EQ(peeked, row_written);
  EXPECT_EQ(row_consumed, row_written);
  EXPECT_EQ(row_decoded[0], v_big);
  EXPECT_EQ(row_decoded[1], arr);

  std::stringstream ss;
  Encoder enc(ss);
  enc << v_neg;
  Decoder dec(ss);
  Value stream_decoded;
  dec >> stream_decoded;

  EXPECT_FALSE(dec.Failed());
  EXPECT_EQ(stream_decoded, v_neg);

  const std::string m_neg = v_neg.EncodeMemcomparableFormat();
  const std::string m_zero = v_zero.EncodeMemcomparableFormat();
  const std::string m_one_s1 = v_one_s1.EncodeMemcomparableFormat();
  const std::string m_one_s2 = v_one_s2.EncodeMemcomparableFormat();
  const std::string m_big = v_big.EncodeMemcomparableFormat();
  const std::string m_big_p1 = v_big_p1.EncodeMemcomparableFormat();

  EXPECT_EQ(m_one_s1, m_one_s2);
  EXPECT_LT(m_neg, m_zero);
  EXPECT_LT(m_zero, m_one_s1);
  EXPECT_LT(m_one_s1, m_big);
  EXPECT_LT(m_big, m_big_p1);

  Value mem_decoded;
  const auto mem_consumed = mem_decoded.TryDecodeMemcomparableFormat(m_neg);
  ASSERT_TRUE(mem_consumed.HasValue());
  EXPECT_EQ(mem_consumed.Value(), m_neg.size());
  EXPECT_EQ(mem_decoded, v_neg);
}

TEST(ValueTest, StructWithJsonAndBytesVectorRoundTripsAndFormats) {
  const Value json_field = Value("{\"a\":1}").WithJson();
  std::string vec_payload;
  ASSERT_EQ(EncodeVectorPayload(std::vector<float>{1.0F, 2.5F}, &vec_payload),
            Status::kSuccess);
  const Value vec_field = Value::VectorFromPayload(vec_payload);
  const Value bytes_field = Value::Bytes("raw");
  const Value s = Value::Struct({{"j", json_field},
                                 {"n", Value(int64_t{1})},
                                 {"b", bytes_field},
                                 {"v", vec_field}});
  const Value arr =
      Value::Array({s}, "STRUCT<j JSON, n INT64, b BYTES, v VECTOR(2)>");
  const Schema sc("t", {Column("a", ValueType::kArray)});
  const Row row({arr});

  std::string row_buf(row.Size(), '\0');
  const size_t written = row.Serialize(row_buf.data());
  const size_t peeked =
      Row::PeekSerializedSize(row_buf.data(), row_buf.size(), sc);
  Row decoded;
  const size_t consumed =
      decoded.DeserializeBounded(row_buf.data(), row_buf.size(), sc);
  std::string formatted;
  EXPECT_NO_THROW(formatted = s.AsString());

  EXPECT_EQ(peeked, written);
  EXPECT_EQ(consumed, written);
  ASSERT_EQ(decoded[0].type, ValueType::kArray);
  ASSERT_EQ(decoded[0].ArrayElements().size(), 1U);
  const Value& decoded_struct = decoded[0].ArrayElements()[0];
  EXPECT_EQ(decoded_struct, s);
  EXPECT_TRUE(decoded_struct.StructFields()[0].second.IsJson());
  EXPECT_TRUE(decoded_struct.StructFields()[3].second.IsVector());
  EXPECT_NE(formatted.find("\"b\":\"raw\""), std::string::npos);
  EXPECT_NE(formatted.find("\"v\":" + vec_field.AsString()), std::string::npos);
}

TEST(ValueTest, ArrayOfStructEqualityOrderingHashAreNameBlind) {
  const Value sx = Value::Struct({{"x", Value(int64_t{5})}});
  const Value sy = Value::Struct({{"y", Value(int64_t{5})}});
  const Value ax = Value::Array({sx}, "STRUCT<x INT64>");
  const Value ay = Value::Array({sy}, "STRUCT<y INT64>");
  const Value anon = Value::Array({sx}, "STRUCT<BIGINT>");

  EXPECT_EQ(ax, ay);
  EXPECT_EQ(ax, anon);
  EXPECT_EQ(std::hash<Value>{}(ax), std::hash<Value>{}(ay));
  EXPECT_EQ(std::hash<Value>{}(ax), std::hash<Value>{}(anon));
  EXPECT_EQ(CompareForOrderBy(ax, ay), 0);
  EXPECT_FALSE(ax < ay);
  EXPECT_FALSE(ay < ax);

  const Value nested_lhs = Value::Array(
      {Value::Struct(
          {{"s", Value::Struct({{"a", Value(int64_t{7})}})},
           {"arr", Value::Array({Value::Struct({{"k", Value("hi")}})},
                                "STRUCT<k TEXT>")}})},
      "STRUCT<s STRUCT<a BIGINT>, arr ARRAY<STRUCT<k TEXT>>>");
  const Value nested_rhs = Value::Array(
      {Value::Struct(
          {{"t", Value::Struct({{"b", Value(int64_t{7})}})},
           {"items", Value::Array({Value::Struct({{"v", Value("hi")}})},
                                  "STRUCT<v VARCHAR(10)>")}})},
      "STRUCT<t STRUCT<b INT64>, items ARRAY<STRUCT<v VARCHAR(10)>>>");

  EXPECT_EQ(nested_lhs, nested_rhs);
  EXPECT_EQ(std::hash<Value>{}(nested_lhs), std::hash<Value>{}(nested_rhs));
  EXPECT_EQ(CompareForOrderBy(nested_lhs, nested_rhs), 0);
}

TEST(ValueTest, NumericModuloTryArithmeticAvoidsRounding) {
  const Value lhs = Value::Numeric(Numeric128::Parse("2.999999999").Value());
  const Value rhs = Value::Numeric(Numeric128::Parse("3").Value());

  const auto res = lhs.TryArithmetic(rhs, BinaryOperation::kModulo);

  ASSERT_TRUE(res.HasValue());
  EXPECT_EQ(res.Value(), lhs);
}

TEST(ValueTest, CrossTypeNumericHashAndOrderByAgreeWithEquality) {
  const Value i5(int64_t{5});
  const Value u5 = Value(int64_t{5}).WithUnsigned();
  const Value d5(5.0);
  const Value n5 = Value::Numeric(Numeric128::Parse("5.00").Value());
  const Value d15(1.5);
  const Value n15 = Value::Numeric(Numeric128::Parse("1.500").Value());
  const Value d_neg0(-0.0);
  const Value i0(int64_t{0});
  const Value n0 = Value::Numeric(Numeric128::Zero(3));
  const Value i_min(std::numeric_limits<int64_t>::min());
  const Value n_min = Value::Numeric(
      Numeric128::FromInt64(std::numeric_limits<int64_t>::min(), 0));
  const Value u_max =
      Value(static_cast<int64_t>(std::numeric_limits<uint64_t>::max()))
          .WithUnsigned();
  const Value n_umax = Value::Numeric(
      Numeric128::FromUint64(std::numeric_limits<uint64_t>::max(), 0));
  const Value d_big(1e20);
  const Value n_big =
      Value::Numeric(Numeric128::Parse("100000000000000000000").Value());

  std::unordered_set<Value> set;
  set.insert(n5);
  set.insert(n15);
  set.insert(n0);
  set.insert(n_min);
  set.insert(n_umax);
  set.insert(n_big);

  EXPECT_EQ(i5, n5);
  EXPECT_EQ(std::hash<Value>{}(i5), std::hash<Value>{}(n5));
  EXPECT_EQ(std::hash<Value>{}(u5), std::hash<Value>{}(n5));
  EXPECT_EQ(std::hash<Value>{}(d5), std::hash<Value>{}(n5));
  EXPECT_EQ(std::hash<Value>{}(d15), std::hash<Value>{}(n15));
  EXPECT_EQ(std::hash<Value>{}(d_neg0), std::hash<Value>{}(n0));
  EXPECT_EQ(std::hash<Value>{}(i0), std::hash<Value>{}(n0));
  EXPECT_EQ(std::hash<Value>{}(i_min), std::hash<Value>{}(n_min));
  EXPECT_EQ(std::hash<Value>{}(u_max), std::hash<Value>{}(n_umax));
  EXPECT_EQ(std::hash<Value>{}(d_big), std::hash<Value>{}(n_big));
  EXPECT_TRUE(set.contains(i5));
  EXPECT_TRUE(set.contains(u5));
  EXPECT_TRUE(set.contains(d5));
  EXPECT_TRUE(set.contains(d15));
  EXPECT_TRUE(set.contains(i0));
  EXPECT_TRUE(set.contains(d_neg0));
  EXPECT_TRUE(set.contains(i_min));
  EXPECT_TRUE(set.contains(u_max));
  EXPECT_TRUE(set.contains(d_big));
  EXPECT_EQ(CompareForOrderBy(i5, n5), 0);
  EXPECT_EQ(CompareForOrderBy(n5, d5), 0);
  EXPECT_EQ(CompareForOrderBy(i5, d5), 0);
  EXPECT_EQ(CompareForOrderBy(d15, n15), 0);
  EXPECT_LT(
      CompareForOrderBy(Value(std::numeric_limits<double>::quiet_NaN()), n_min),
      0);
  EXPECT_LT(
      CompareForOrderBy(Value(-std::numeric_limits<double>::infinity()), n_min),
      0);
  EXPECT_GT(
      CompareForOrderBy(Value(std::numeric_limits<double>::infinity()), n_umax),
      0);
}

TEST(ValueTest, DoubleTryArithmeticChecksFiniteOverflow) {
  const Value big(1e308);
  const Value neg_big(-1e308);
  const Value ten(10.0);
  const Value tiny(1e-308);
  const Value inf(std::numeric_limits<double>::infinity());

  const auto add_ovf = big.TryArithmetic(big, BinaryOperation::kAdd);
  const auto sub_ovf = big.TryArithmetic(neg_big, BinaryOperation::kSubtract);
  const auto mul_ovf = big.TryArithmetic(ten, BinaryOperation::kMultiply);
  const auto div_ovf = big.TryArithmetic(tiny, BinaryOperation::kDivide);
  const auto inf_add = inf.TryArithmetic(ten, BinaryOperation::kAdd);
  const auto inf_mul = inf.TryArithmetic(ten, BinaryOperation::kMultiply);

  ASSERT_FALSE(add_ovf.HasValue());
  EXPECT_EQ(add_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  ASSERT_FALSE(sub_ovf.HasValue());
  EXPECT_EQ(sub_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  ASSERT_FALSE(mul_ovf.HasValue());
  EXPECT_EQ(mul_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  ASSERT_FALSE(div_ovf.HasValue());
  EXPECT_EQ(div_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  ASSERT_TRUE(inf_add.HasValue());
  EXPECT_TRUE(std::isinf(inf_add.Value().value.double_value));
  ASSERT_TRUE(inf_mul.HasValue());
  EXPECT_TRUE(std::isinf(inf_mul.Value().value.double_value));
}

TEST(ValueTest, NumericCrossTypeEqualityIsTransitiveAndHashConsistent) {
  const Value i5(int64_t{5});
  const Value u5 = Value(int64_t{5}).WithUnsigned();
  const Value n5 = Value::Numeric(Numeric128::FromInt64(5, 0));
  const Value d5(5.0);
  const std::array<Value, 4> group{i5, u5, n5, d5};
  const std::hash<Value> hasher;

  for (const Value& a : group) {
    for (const Value& b : group) {
      EXPECT_TRUE(a == b);
      EXPECT_FALSE(a != b);
      EXPECT_EQ(hasher(a), hasher(b));
      EXPECT_EQ(CompareForOrderBy(a, b), 0);
    }
  }

  // Insertion order into std::unordered_set must always collapse to 1 element.
  std::array<size_t, 4> perm{0, 1, 2, 3};
  do {
    std::unordered_set<Value> set;
    for (const size_t idx : perm) {
      set.insert(group[idx]);
    }
    EXPECT_EQ(set.size(), 1U);
    for (const Value& probe : group) {
      EXPECT_EQ(set.count(probe), 1U);
    }
  } while (std::next_permutation(perm.begin(), perm.end()));

  // Exact precision boundaries: non-representable 64-bit integer must NOT equal
  // its rounded double, while exact power-of-two boundaries must match.
  const int64_t exact_53 = int64_t{1} << 53;
  const Value i_inexact(exact_53 + 1);
  const Value d_rounded(static_cast<double>(exact_53));
  EXPECT_FALSE(i_inexact == d_rounded);
  EXPECT_FALSE(d_rounded == i_inexact);

  const Value i_min(std::numeric_limits<int64_t>::min());
  const Value d_min(-9223372036854775808.0);
  EXPECT_TRUE(i_min == d_min);
  EXPECT_EQ(hasher(i_min), hasher(d_min));

  const Value u_hi =
      Value(static_cast<int64_t>(uint64_t{1} << 63)).WithUnsigned();
  const Value d_hi(9223372036854775808.0);
  EXPECT_TRUE(u_hi == d_hi);
  EXPECT_EQ(hasher(u_hi), hasher(d_hi));

  EXPECT_TRUE(Value(int64_t{0}) == Value(-0.0));
  EXPECT_EQ(hasher(Value(int64_t{0})), hasher(Value(-0.0)));
  EXPECT_FALSE(Value(int64_t{0}) ==
               Value(std::numeric_limits<double>::quiet_NaN()));
  EXPECT_FALSE(Value(std::numeric_limits<double>::quiet_NaN()) ==
               Value(int64_t{0}));
  EXPECT_FALSE(Value(std::numeric_limits<int64_t>::max()) ==
               Value(std::numeric_limits<double>::infinity()));
}

TEST(ValueTest, RetiredVarCharIntervalTagFailsClosed) {
  Value text("1-0 0 0:0:0");
  Value struct_bool(int64_t{1});
  std::string text_bytes, bool_bytes;
  Encoder text_enc(text_bytes);
  text_enc << Value("x");
  ASSERT_TRUE(struct_bool.SetCollation(4));
  Encoder bool_enc(bool_bytes);
  bool_enc << struct_bool;
  ASSERT_FALSE(text_bytes.empty());
  ASSERT_EQ(static_cast<uint8_t>(text_bytes[0]),
            EncodeValueTag(ValueType::kVarChar, 0));
  text_bytes[0] = static_cast<char>(EncodeValueTag(ValueType::kVarChar, 4));

  const bool text_set = text.SetCollation(4);
  const auto text_decoded = Decode<Value>(text_bytes);
  const auto bool_decoded = Decode<Value>(bool_bytes);

  EXPECT_FALSE(text_set);
  EXPECT_EQ(text.Collation(), 0U);
  EXPECT_FALSE(text.IsInterval());
  EXPECT_FALSE(Value::IsValidTagForType(ValueType::kVarChar, 4));
  EXPECT_TRUE(Value::IsValidTagForType(ValueType::kInt64, 4));
  EXPECT_FALSE(text_decoded.HasValue());
  ASSERT_TRUE(bool_decoded.HasValue());
  EXPECT_EQ(bool_decoded.Value().Collation(), 4U);
  EXPECT_EQ(bool_decoded.Value(), struct_bool);
}

TEST(ValueTest, SizeIsCompact32BytesAndNumericStoragePreservesTags) {
  static_assert(sizeof(Value) <= 32, "TYPE-01: Value must stay <= 32 bytes");
  EXPECT_LE(sizeof(Value), 32U);

  const Numeric128 num = Numeric128::Parse("123456789012345.6789").MoveValue();
  Value v_num = Value::Numeric(num);
  Value v_u = Value(int64_t{42}).WithUnsigned();
  Value v_ci = Value("AbC").WithCollation(2);
  Value v_iv = Value::Interval({12, 0, 0});
  Value v_json = Value("{\"k\":1}").WithJson();

  Value copy_num(v_num);
  Value moved_num(std::move(copy_num));
  Value assigned_u;
  assigned_u = v_u;
  Value assigned_num = v_ci;
  assigned_num = v_num;
  Value overwritten_with_u = v_num;
  overwritten_with_u = v_u;
  Value overwritten_with_iv = v_num;
  overwritten_with_iv = v_iv;
  Value overwritten_with_json = v_num;
  overwritten_with_json = v_json;

  EXPECT_EQ(moved_num.type, ValueType::kNumeric);
  EXPECT_EQ(moved_num.Collation(), 0U);
  EXPECT_EQ(moved_num.AsNumeric(), num);
  EXPECT_EQ(moved_num.value.numeric_value.RawHi(), num.RawHi());
  EXPECT_EQ(moved_num.value.numeric_value.RawLo(), num.RawLo());
  EXPECT_EQ(moved_num.value.numeric_value.Scale(), num.Scale());
  EXPECT_EQ(moved_num.value.numeric_value.ToString(), num.ToString());
  EXPECT_EQ(assigned_num, v_num);
  EXPECT_TRUE(assigned_u.IsUnsigned());
  EXPECT_EQ(assigned_u.value.int_value, 42);
  EXPECT_TRUE(overwritten_with_u.IsUnsigned());
  EXPECT_EQ(overwritten_with_u.value.int_value, 42);
  EXPECT_TRUE(overwritten_with_iv.IsInterval());
  EXPECT_TRUE(overwritten_with_json.IsJson());
}

TEST(ValueTest, SetStringPreservesHashCacheAndClearsEmptyPayload) {
  Value v;
  v.SetString("phase1-hash-cache-string-payload");

  EXPECT_FALSE(v.owned_data.HasRetainedMutableReference());
  const uint64_t h1 = std::hash<Value>{}(v);
  EXPECT_EQ(std::hash<Value>{}(v), h1);

  Value shared_copy = v;
  shared_copy.SetString("replacement-detached-string");
  EXPECT_EQ(v.AsStringView(), "phase1-hash-cache-string-payload");
  EXPECT_EQ(shared_copy.AsStringView(), "replacement-detached-string");
  EXPECT_FALSE(shared_copy.owned_data.HasRetainedMutableReference());

  std::string moved = shared_copy.MoveString();
  EXPECT_EQ(moved, "replacement-detached-string");
  EXPECT_TRUE(shared_copy.IsNull());
  EXPECT_EQ(shared_copy.owned_data.RetainedHeapBytes(), 0U);

  v.SetString("");
  EXPECT_EQ(v.type, ValueType::kVarChar);
  EXPECT_EQ(v.AsStringView(), "");
  EXPECT_EQ(v.owned_data.RetainedHeapBytes(), 0U);
}

TEST(ValueTest, InlinePlainVarcharOperatorLessMatchesTryLess) {
  const std::array<std::string, 8> samples = {
      "",
      "apple",
      "banana",
      "TELEMETRY1",
      "TESTING12345",
      "TESTENUMNEGATIVE",
      "TESTENUM0",
      "TESTENUM2147483647",
  };

  // Production default: plain byte order without synthetic ENUM ranking.
  EXPECT_LT(Value("TESTENUM0"), Value("TESTENUMNEGATIVE"));
  for (const auto& a : samples) {
    for (const auto& b : samples) {
      const Value va(std::string{a});
      const Value vb(std::string{b});
      const auto expected = va.TryLess(vb);
      ASSERT_TRUE(expected.HasValue());
      EXPECT_EQ(va < vb, expected.Value()) << a << " vs " << b;
    }
  }

  constexpr std::array<std::pair<std::string_view, int>, 5> kTestEnums{{
      {"TESTENUMNEGATIVE", 0},
      {"TESTENUM0", 1},
      {"TESTENUM1", 2},
      {"TESTENUM2", 3},
      {"TESTENUM2147483647", 4},
  }};
  const ScopedComplianceEnumRanks enum_scope(kTestEnums);

  for (const auto& a : samples) {
    for (const auto& b : samples) {
      const Value va(std::string{a});
      const Value vb(std::string{b});
      const auto expected = va.TryLess(vb);
      ASSERT_TRUE(expected.HasValue());
      EXPECT_EQ(va < vb, expected.Value()) << a << " vs " << b;
    }
  }
}

TEST(ValueTest, ScalarSettersReleaseOwnedPayload) {
  const auto make_samples = []() -> std::vector<Value> {
    return {
        Value(std::string(256, 's')),
        Value::Bytes(std::string(256, 'b')),
        Value::Array({Value(std::string(64, 'a'))}, "STRING"),
        Value::Struct({{"k", Value(std::string(64, 't'))}}),
    };
  };
  const Numeric128 num = Numeric128::FromInt64(9);

  std::vector<Value> samples = make_samples();
  for (Value& v : samples) {
    ASSERT_GT(v.owned_data.RetainedHeapBytes(), 0U);
    v.SetNull();
    EXPECT_TRUE(v.IsNull());
    EXPECT_EQ(v.owned_data.RetainedHeapBytes(), 0U);
  }
  samples = make_samples();
  for (Value& v : samples) {
    ASSERT_GT(v.owned_data.RetainedHeapBytes(), 0U);
    v.SetInt64(42);
    EXPECT_EQ(v.type, ValueType::kInt64);
    EXPECT_EQ(v.AsInt64(), 42);
    EXPECT_EQ(v.owned_data.RetainedHeapBytes(), 0U);
  }
  samples = make_samples();
  for (Value& v : samples) {
    ASSERT_GT(v.owned_data.RetainedHeapBytes(), 0U);
    v.SetDouble(3.5);
    EXPECT_EQ(v.type, ValueType::kDouble);
    EXPECT_DOUBLE_EQ(v.AsDouble(), 3.5);
    EXPECT_EQ(v.owned_data.RetainedHeapBytes(), 0U);
  }
  samples = make_samples();
  for (Value& v : samples) {
    ASSERT_GT(v.owned_data.RetainedHeapBytes(), 0U);
    v.SetNumeric(num);
    EXPECT_EQ(v.type, ValueType::kNumeric);
    EXPECT_EQ(v.AsNumeric(), num);
    EXPECT_EQ(v.owned_data.RetainedHeapBytes(), 0U);
  }

  const Value original(std::string(256, 'z'));
  Value copy = original;
  copy.SetInt64(7);
  EXPECT_EQ(copy.owned_data.RetainedHeapBytes(), 0U);
  EXPECT_EQ(original.AsStringView(), std::string(256, 'z'));
}

TEST(ValueTest, NativeTemporalTypesMetadataAndTagEncoding) {
  static_assert(sizeof(Value) <= 32);
  static_assert(sizeof(TimestampValue) == 16);
  EXPECT_EQ(static_cast<uint8_t>(ValueType::kTimestamp), 9U);
  EXPECT_EQ(static_cast<uint8_t>(ValueType::kDatetime), 10U);
  EXPECT_EQ(static_cast<uint8_t>(ValueType::kTime), 11U);
  EXPECT_EQ(static_cast<uint8_t>(ValueType::kInterval), 12U);
  EXPECT_EQ(kMaxValueType, ValueType::kInterval);
  EXPECT_EQ(kValueTypeCount, 13U);

  EXPECT_EQ(ValueTypeToString(ValueType::kTimestamp), "Timestamp");
  EXPECT_EQ(ValueTypeToString(ValueType::kDatetime), "Datetime");
  EXPECT_EQ(ValueTypeToString(ValueType::kTime), "Time");
  EXPECT_EQ(ValueTypeToString(ValueType::kInterval), "Interval");
  EXPECT_EQ(ValueTypeToString(static_cast<ValueType>(13)),
            "unknown value type");
  EXPECT_EQ(ElementSqlTypeName(ValueType::kTimestamp), "TIMESTAMP");
  EXPECT_EQ(ElementSqlTypeName(ValueType::kDatetime), "DATETIME");
  EXPECT_EQ(ElementSqlTypeName(ValueType::kTime), "TIME");
  EXPECT_EQ(ElementSqlTypeName(ValueType::kInterval), "INTERVAL");
  EXPECT_EQ(ElementSqlTypeName(static_cast<ValueType>(13)), "");

  for (uint8_t raw = 0; raw < kValueTypeCount; ++raw) {
    const auto vt = static_cast<ValueType>(raw);
    for (uint8_t coll = 0; coll <= 5; ++coll) {
      const uint8_t enc = EncodeValueTag(vt, coll);
      ValueType out_vt = ValueType::kNull;
      uint8_t out_coll = 0xFF;
      // Tag 4 survives only as the INT64 STRUCT-BOOL marker; the retired
      // VARCHAR-as-INTERVAL tag fails closed.
      if (vt == ValueType::kVarChar && coll == 4) {
        EXPECT_FALSE(DecodeValueTag(enc, &out_vt, &out_coll));
        continue;
      }
      ASSERT_TRUE(DecodeValueTag(enc, &out_vt, &out_coll))
          << static_cast<int>(raw) << ":" << static_cast<int>(coll);
      EXPECT_EQ(out_vt, vt);
      EXPECT_EQ(out_coll, coll);
    }
    const std::string byte(1, static_cast<char>(raw));
    const auto dec = Decode<ValueType>(byte);
    ASSERT_TRUE(dec.HasValue()) << static_cast<int>(raw);
    EXPECT_EQ(dec.Value(), vt);
  }

  ValueType out_vt = ValueType::kNull;
  uint8_t out_coll = 0;
  for (uint8_t bad_raw : {uint8_t{13}, uint8_t{14}, uint8_t{15}}) {
    const uint8_t enc = EncodeValueTag(static_cast<ValueType>(bad_raw), 0);
    EXPECT_FALSE(DecodeValueTag(enc, &out_vt, &out_coll))
        << static_cast<int>(bad_raw);
    EXPECT_FALSE(Decode<ValueType>(std::string(1, static_cast<char>(bad_raw)))
                     .HasValue());
  }
  EXPECT_FALSE(Decode<ValueType>(std::string(1, '\xFF')).HasValue());
  EXPECT_FALSE(DecodeValueTag(0x80U, &out_vt, &out_coll));
  EXPECT_FALSE(
      DecodeValueTag(static_cast<uint8_t>(6U << 3U), &out_vt, &out_coll));

  for (const ValueType vt : {ValueType::kTimestamp, ValueType::kDatetime,
                             ValueType::kTime, ValueType::kInterval}) {
    EXPECT_TRUE(Value::IsValidTagForType(vt, 0));
    for (uint8_t coll = 1; coll <= 6; ++coll) {
      EXPECT_FALSE(Value::IsValidTagForType(vt, coll));
    }
  }
  Value ts = Value::Timestamp(TimestampValue{.seconds = 1, .nanos = 2});
  Value iv = Value::Interval(IntervalValue{.months = 1, .days = 2, .nanos = 3});
  EXPECT_FALSE(ts.SetCollation(1));
  EXPECT_FALSE(iv.SetCollation(4));
  EXPECT_EQ(ts.Collation(), 0U);
  EXPECT_EQ(iv.Collation(), 0U);

  EXPECT_EQ(Type(TypeTag::kTimestamp).Size(), kTimestampSerializedSize);
  EXPECT_EQ(Type(TypeTag::kDatetime).Size(), kTimestampSerializedSize);
  EXPECT_EQ(Type(TypeTag::kTime).Size(), sizeof(int64_t));
  EXPECT_EQ(Type(TypeTag::kInterval).Size(), kIntervalSerializedSize);
  EXPECT_EQ(Type(TypeTag::kTimestamp).ToString(), "TIMESTAMP");
  EXPECT_EQ(Type(TypeTag::kDatetime).ToString(), "DATETIME");
  EXPECT_EQ(Type(TypeTag::kTime).ToString(), "TIME");
  EXPECT_EQ(Type(TypeTag::kInterval).ToString(), "INTERVAL");
  for (const TypeTag tag : {TypeTag::kTimestamp, TypeTag::kDatetime,
                            TypeTag::kTime, TypeTag::kInterval}) {
    EXPECT_FALSE(Type(tag).IsVariableLength());
    std::string bytes;
    Encoder enc(bytes);
    enc << Type(tag);
    const auto dec = Decode<Type>(bytes);
    ASSERT_TRUE(dec.HasValue());
    EXPECT_EQ(dec.Value().GetType(), tag);
  }
}

TEST(ValueTest, NativeTemporalTypesSemanticsDisplayAndOwnership) {
  constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
  constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();

  const auto norm_pos = Value::TryTimestamp(10, 2'500'000'000LL);
  const auto norm_neg = Value::TryTimestamp(0, -1);
  const auto norm_neg2 = Value::TryDatetime(0, -1'500'000'000LL);
  const auto norm_min_ns = TryMakeTimestamp(0, kI64Min);
  ASSERT_TRUE(norm_pos.HasValue());
  ASSERT_TRUE(norm_neg.HasValue());
  ASSERT_TRUE(norm_neg2.HasValue());
  ASSERT_TRUE(norm_min_ns.HasValue());
  EXPECT_EQ(norm_pos.Value().AsTimestamp(),
            (TimestampValue{.seconds = 12, .nanos = 500'000'000}));
  EXPECT_EQ(norm_neg.Value().AsTimestamp(),
            (TimestampValue{.seconds = -1, .nanos = 999'999'999}));
  EXPECT_EQ(norm_neg2.Value().AsDatetime(),
            (TimestampValue{.seconds = -2, .nanos = 500'000'000}));
  EXPECT_TRUE(norm_min_ns.Value().IsValid());

  EXPECT_TRUE(Value::TryTimestamp(kTimestampMinSeconds, 0).HasValue());
  EXPECT_TRUE(
      Value::TryTimestamp(kTimestampMaxSeconds, 999'999'999).HasValue());
  EXPECT_FALSE(Value::TryTimestamp(kTimestampMinSeconds, -1).HasValue());
  EXPECT_FALSE(
      Value::TryTimestamp(kTimestampMaxSeconds, kNanosPerSecond).HasValue());
  EXPECT_FALSE(Value::TryTimestamp(kI64Max, kNanosPerSecond).HasValue());
  EXPECT_FALSE(Value::TryDatetime(kI64Min, -1).HasValue());
  EXPECT_TRUE(Value::TryTimeFromNanos(0).HasValue());
  EXPECT_TRUE(Value::TryTimeFromNanos(kTimeMaxNanos).HasValue());
  EXPECT_FALSE(Value::TryTimeFromNanos(-1).HasValue());
  EXPECT_FALSE(Value::TryTimeFromNanos(kTimeMaxNanos + 1).HasValue());
  EXPECT_FALSE(Value::TryTimeFromNanos(kI64Min).HasValue());
  EXPECT_FALSE(Value::TryTimeFromNanos(kI64Max).HasValue());

  const Value zero_pad = Value::Timestamp(
      TimestampValue{.seconds = 0, .nanos = 0, .reserved = 0xDEADBEEFU});
  EXPECT_EQ(zero_pad.AsTimestamp().reserved, 0U);
  EXPECT_TRUE(zero_pad.AsTimestamp().IsValid());

  EXPECT_EQ(zero_pad.AsString(), "1970-01-01 00:00:00+00");
  EXPECT_EQ(Value::Timestamp({-1, 500'000'000, 0}).AsString(),
            "1969-12-31 23:59:59.500+00");
  EXPECT_EQ(Value::Timestamp({-1, 123'456'000, 0}).AsString(),
            "1969-12-31 23:59:59.123456+00");
  EXPECT_EQ(Value::Timestamp({0, 1, 0}).AsString(),
            "1970-01-01 00:00:00.000000001+00");
  EXPECT_EQ(Value::Timestamp({-62'135'596'800LL, 0, 0}).AsString(),
            "0001-01-01 00:00:00+00");
  EXPECT_EQ(Value::Timestamp({253'402'300'799LL, 999'999'999, 0}).AsString(),
            "9999-12-31 23:59:59.999999999+00");
  EXPECT_EQ(Value::Datetime({0, 250'000'000, 0}).AsString(),
            "1970-01-01 00:00:00.250");
  EXPECT_EQ(Value::TimeFromNanos(0).AsString(), "00:00:00");
  EXPECT_EQ(Value::TimeFromNanos(((3LL * 3600 + 4 * 60 + 5) * kNanosPerSecond) +
                                 123'456)
                .AsString(),
            "03:04:05.000123456");
  EXPECT_EQ(Value::TimeFromNanos(kTimeMaxNanos).AsString(),
            "23:59:59.999999999");

  const IntervalValue iv_raw{.months = 14, .days = -3, .nanos = 500'000'000};
  const Value iv = Value::Interval(iv_raw);
  EXPECT_TRUE(iv.IsInterval());
  EXPECT_EQ(iv.type, ValueType::kInterval);
  EXPECT_EQ(iv.AsInterval(), iv_raw);
  EXPECT_EQ(iv.AsString(), iv_raw.ToString());
  EXPECT_GT(iv.owned_data.RetainedHeapBytes(), 0U);

  const Value st = Value::Struct({
      {"ts", Value::Timestamp({0, 0, 0})},
      {"dt", Value::Datetime({0, 0, 0})},
      {"tm", Value::TimeFromNanos(0)},
      {"iv", Value::Interval({0, 1, 0})},
  });
  const std::string one_day = IntervalValue{0, 1, 0}.ToString();
  EXPECT_EQ(st.AsString(),
            "{\"ts\":\"1970-01-01 00:00:00+00\","
            "\"dt\":\"1970-01-01 00:00:00\","
            "\"tm\":\"00:00:00\","
            "\"iv\":\"" +
                one_day + "\"}");

  // Copy/move ownership for kInterval (must not take scalar fast path).
  Value iv_copy(iv);
  Value iv_moved(std::move(iv_copy));
  EXPECT_TRUE(iv_copy.IsNull());  // NOLINT(bugprone-use-after-move)
  EXPECT_EQ(iv_moved.AsInterval(), iv_raw);
  Value iv_assigned;
  iv_assigned = iv;
  iv_assigned.SetIntervalValue({kI64Min, kI64Max, kI64Min});
  EXPECT_EQ(iv.AsInterval(), iv_raw);
  EXPECT_EQ(iv_assigned.AsInterval(),
            (IntervalValue{kI64Min, kI64Max, kI64Min}));
  Value iv_move_assigned;
  iv_move_assigned = std::move(iv_assigned);
  EXPECT_TRUE(iv_assigned.IsNull());  // NOLINT(bugprone-use-after-move)
  EXPECT_EQ(iv_move_assigned.AsInterval(),
            (IntervalValue{kI64Min, kI64Max, kI64Min}));
  iv_move_assigned.SetTimestamp({1, 2, 0});
  EXPECT_EQ(iv_move_assigned.owned_data.RetainedHeapBytes(), 0U);
  iv_moved.SetDatetime({3, 4, 0});
  EXPECT_EQ(iv_moved.owned_data.RetainedHeapBytes(), 0U);
  Value iv_clear = iv;
  iv_clear.SetTimeNanos(5);
  EXPECT_EQ(iv_clear.owned_data.RetainedHeapBytes(), 0U);
  EXPECT_EQ(iv.AsInterval(), iv_raw);

  EXPECT_THROW((void)zero_pad.AsDatetime(), std::runtime_error);
  EXPECT_THROW((void)Value::Datetime({0, 0, 0}).AsTimestamp(),
               std::runtime_error);
  EXPECT_THROW((void)zero_pad.AsTimeNanos(), std::runtime_error);
  EXPECT_THROW((void)zero_pad.AsInterval(), std::runtime_error);

  const std::vector<Value> ordered_ts = {
      Value::Timestamp({kTimestampMinSeconds, 0, 0}),
      Value::Timestamp({-2, 999'999'999, 0}),
      Value::Timestamp({-1, 0, 0}),
      Value::Timestamp({-1, 1, 0}),
      Value::Timestamp({0, 0, 0}),
      Value::Timestamp({0, 1, 0}),
      Value::Timestamp({kTimestampMaxSeconds, 999'999'999, 0}),
  };
  for (size_t i = 0; i < ordered_ts.size(); ++i) {
    EXPECT_EQ(ordered_ts[i], ordered_ts[i]);
    EXPECT_TRUE(ordered_ts[i].EqualsSlow(ordered_ts[i]));
    EXPECT_EQ(
        std::hash<Value>{}(ordered_ts[i]),
        std::hash<Value>{}(Value::Timestamp(ordered_ts[i].AsTimestamp())));
    for (size_t j = i + 1; j < ordered_ts.size(); ++j) {
      EXPECT_LT(ordered_ts[i], ordered_ts[j]);
      EXPECT_TRUE(ordered_ts[i].TryLess(ordered_ts[j]).Value());
      EXPECT_FALSE(ordered_ts[j].TryLess(ordered_ts[i]).Value());
      EXPECT_LT(CompareForOrderBy(ordered_ts[i], ordered_ts[j]), 0);
      EXPECT_GT(CompareForOrderBy(ordered_ts[j], ordered_ts[i]), 0);
    }
  }

  // Distinct cross-type ranks and no accidental cross-type equality.
  const std::vector<Value> cross = {
      Value::Struct({{"a", Value(int64_t{1})}}),
      Value::Timestamp({0, 0, 0}),
      Value::Datetime({0, 0, 0}),
      Value::TimeFromNanos(0),
      Value::Interval({0, 0, 0}),
  };
  for (size_t i = 0; i < cross.size(); ++i) {
    for (size_t j = i + 1; j < cross.size(); ++j) {
      EXPECT_NE(cross[i], cross[j]);
      EXPECT_FALSE(cross[i].TryLess(cross[j]).HasValue());
      EXPECT_LT(CompareForOrderBy(cross[i], cross[j]), 0);
      EXPECT_GT(CompareForOrderBy(cross[j], cross[i]), 0);
    }
  }
  EXPECT_NE(Value::Interval({0, 1, 0}), Value("0-0 1 0:0:0"));
}

TEST(ValueTest, NativeTemporalTypesSerdesRowAndMemcomparable) {
  constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
  constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();

  const std::vector<Value> samples = {
      Value::Timestamp({kTimestampMinSeconds, 0, 0}),
      Value::Timestamp({-1, 999'999'999, 0}),
      Value::Timestamp({kTimestampMaxSeconds, 999'999'999, 0}),
      Value::Datetime({-62'135'596'800LL, 123'456'789, 0}),
      Value::Datetime({253'402'300'799LL, 0, 0}),
      Value::TimeFromNanos(0),
      Value::TimeFromNanos(kTimeMaxNanos),
      Value::Interval({kI64Min, 0, kI64Max}),
      Value::Interval({kI64Max, kI64Min, kI64Min}),
      Value::Interval({0, 0, 0}),
  };
  for (const Value& v : samples) {
    ASSERT_EQ(v.CheckSerializable(), Status::kSuccess);
    const size_t want_sz = v.type == ValueType::kTime ? sizeof(int64_t)
                           : v.type == ValueType::kInterval
                               ? kIntervalSerializedSize
                               : kTimestampSerializedSize;
    ASSERT_EQ(v.Size(), want_sz);

    std::string buf(want_sz, '\0');
    EXPECT_EQ(v.Serialize(buf.data()), want_sz);
    Value dec;
    Status st = Status::kSuccess;
    EXPECT_EQ(dec.DeserializeInto(buf.data(), v.type, &st), want_sz);
    EXPECT_EQ(st, Status::kSuccess);
    EXPECT_EQ(dec, v);
    EXPECT_EQ(std::hash<Value>{}(dec), std::hash<Value>{}(v));
    const auto skipped = Value::TrySkipSerialized(buf.data(), v.type);
    ASSERT_TRUE(skipped.HasValue());
    EXPECT_EQ(skipped.Value(), want_sz);

    std::stringstream ss;
    Encoder enc(ss);
    enc << v;
    Decoder sdec(ss);
    Value out;
    sdec >> out;
    EXPECT_FALSE(sdec.Failed());
    EXPECT_EQ(out, v);

    // Non-zero collation tag must fail closed in Decoder.
    std::string bad_tag = ss.str();
    bad_tag[0] = static_cast<char>(EncodeValueTag(v.type, 1));
    EXPECT_FALSE(Decode<Value>(bad_tag).HasValue());
  }

  // Corrupt raw serialized payloads fail closed.
  auto expect_bad_raw = [](ValueType vt, const std::string& bytes) {
    Value out;
    const auto r = out.TryDeserialize(bytes.data(), vt);
    EXPECT_FALSE(r.HasValue());
    EXPECT_EQ(r.GetStatus().GetCode(), StatusCode::kCorrupt);
    EXPECT_TRUE(out.IsNull());
  };
  auto make_ts_bytes = [](int64_t sec, uint32_t ns) {
    std::string b(kTimestampSerializedSize, '\0');
    SerializeInteger(b.data(), sec);
    SerializeU32(b.data() + 8, ns);
    return b;
  };
  for (const ValueType vt : {ValueType::kTimestamp, ValueType::kDatetime}) {
    expect_bad_raw(vt,
                   make_ts_bytes(0, static_cast<uint32_t>(kNanosPerSecond)));
    expect_bad_raw(vt, make_ts_bytes(0, UINT32_MAX));
    expect_bad_raw(vt, make_ts_bytes(kTimestampMinSeconds - 1, 0));
    expect_bad_raw(vt, make_ts_bytes(kTimestampMaxSeconds + 1, 0));
  }
  for (const int64_t bad_tm : {int64_t{-1}, kTimeMaxNanos + 1}) {
    std::string b(sizeof(int64_t), '\0');
    SerializeInteger(b.data(), bad_tm);
    expect_bad_raw(ValueType::kTime, b);
  }
  expect_bad_raw(static_cast<ValueType>(13), std::string(8, '\0'));

  // Row round-trip, bounded peek, projection, sparse, planned, and
  // TryPeekInteger.
  const Schema sc(
      "t",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval),
       Column("arr", ValueType::kArray), Column("tail", ValueType::kInt64)});
  const Value arr =
      Value::Array({samples[1], Value(), samples[2]}, "TIMESTAMP");
  const Row row({samples[1], samples[3], samples[6], samples[7], arr,
                 Value(int64_t{99})});
  std::string rbuf(row.Size(), '\0');
  ASSERT_EQ(row.Serialize(rbuf.data()), rbuf.size());
  EXPECT_EQ(Row::PeekSerializedSize(rbuf.data(), rbuf.size(), sc), rbuf.size());
  EXPECT_THROW((void)Row::PeekSerializedSize(rbuf.data(), rbuf.size() - 1, sc),
               std::runtime_error);
  Row rdec;
  EXPECT_EQ(rdec.DeserializeBounded(rbuf.data(), rbuf.size(), sc), rbuf.size());
  EXPECT_EQ(rdec, row);
  Row rproj;
  ASSERT_TRUE(
      rproj.TryDeserializeProjected(rbuf.data(), sc, {1, 3, 5}).HasValue());
  EXPECT_EQ(rproj, Row({samples[3], samples[7], Value(int64_t{99})}));
  const auto plan = RowDecodePlan::Build(sc, {0, 2, 3, 5});
  ASSERT_TRUE(plan.HasValue());
  Row rplan;
  ASSERT_TRUE(
      rplan.TryDeserializePlanned(rbuf.data(), plan.Value()).HasValue());
  EXPECT_EQ(rplan,
            Row({samples[1], samples[6], samples[7], Value(int64_t{99})}));
  const auto peeked = Row::TryPeekInteger(rbuf.data(), sc, 5);
  ASSERT_TRUE(peeked.HasValue());
  EXPECT_EQ(peeked.Value(), std::optional<int64_t>(99));

  // 4-column all-fixed kTime row exercises DecodeFixedPlanned (incl. AVX2).
  const Schema tm_sc(
      "tm", {Column("t0", ValueType::kTime), Column("t1", ValueType::kTime),
             Column("t2", ValueType::kTime), Column("t3", ValueType::kTime)});
  EXPECT_TRUE(tm_sc.AllFixedWidthCells());
  const Row tm_row({Value::TimeFromNanos(0), Value::TimeFromNanos(1),
                    Value::TimeFromNanos(kNanosPerSecond),
                    Value::TimeFromNanos(kTimeMaxNanos)});
  std::string tm_buf(tm_row.Size(), '\0');
  ASSERT_EQ(tm_row.Serialize(tm_buf.data()), tm_buf.size());
  const auto tm_plan = RowDecodePlan::Build(tm_sc, {0, 1, 2, 3});
  ASSERT_TRUE(tm_plan.HasValue());
  EXPECT_TRUE(tm_plan.Value().all_fixed);
  Row tm_dec;
  ASSERT_TRUE(
      tm_dec.TryDeserializePlanned(tm_buf.data(), tm_plan.Value()).HasValue());
  EXPECT_EQ(tm_dec, tm_row);
  SerializeInteger(tm_buf.data() + sizeof(slot_t) + (2 * sizeof(int64_t)),
                   kTimeMaxNanos + 1);
  EXPECT_EQ(tm_dec.TryDeserializePlanned(tm_buf.data(), tm_plan.Value())
                .GetStatus()
                .GetCode(),
            StatusCode::kCorrupt);

  // Memcomparable tags, lengths, byte-order monotonicity, and round-trip.
  auto check_memcmp_series = [](const std::vector<Value>& ordered,
                                uint8_t want_tag, size_t want_len,
                                bool expect_native_decode) {
    std::vector<std::string> keys;
    for (const Value& v : ordered) {
      const auto enc = v.TryEncodeMemcomparableFormat();
      ASSERT_TRUE(enc.HasValue()) << enc.GetStatus();
      ASSERT_EQ(enc.Value().size(), want_len);
      EXPECT_EQ(static_cast<uint8_t>(enc.Value()[0]), want_tag);
      std::string direct(want_len, '\0');
      EXPECT_EQ(v.EncodeMemcomparableFormatTo(direct.data()), want_len);
      EXPECT_EQ(direct, enc.Value());
      if (expect_native_decode) {
        Value back;
        const auto n = back.TryDecodeMemcomparableFormat(enc.Value());
        ASSERT_TRUE(n.HasValue()) << n.GetStatus();
        EXPECT_EQ(n.Value(), want_len);
        EXPECT_EQ(back, v);
      }
      // Truncation fails closed.
      Value trunc;
      EXPECT_FALSE(
          trunc
              .TryDecodeMemcomparableFormat(
                  std::string_view(enc.Value()).substr(0, want_len - 1))
              .HasValue());
      keys.push_back(enc.Value());
    }
    for (size_t i = 1; i < keys.size(); ++i) {
      EXPECT_LT(keys[i - 1], keys[i]) << i;
    }
  };
  check_memcmp_series(
      {Value::Timestamp({kTimestampMinSeconds, 0, 0}),
       Value::Timestamp({-2, 999'999'999, 0}), Value::Timestamp({-1, 0, 0}),
       Value::Timestamp({-1, 999'999'999, 0}), Value::Timestamp({0, 0, 0}),
       Value::Timestamp({0, 1, 0}),
       Value::Timestamp({kTimestampMaxSeconds, 999'999'999, 0})},
      12U, 13U, true);
  check_memcmp_series(
      {Value::Datetime({-1, 0, 0}), Value::Datetime({-1, 500'000'000, 0}),
       Value::Datetime({0, 0, 0}), Value::Datetime({86400, 1, 0})},
      13U, 13U, true);
  check_memcmp_series({Value::TimeFromNanos(0), Value::TimeFromNanos(1),
                       Value::TimeFromNanos(kNanosPerSecond),
                       Value::TimeFromNanos(kTimeMaxNanos)},
                      14U, 9U, true);
  check_memcmp_series({Value::Interval({kI64Min, kI64Min, kI64Min}),
                       Value::Interval({-1, 100, 0}),
                       Value::Interval({0, -1, 0}), Value::Interval({0, 0, -1}),
                       Value::Interval({0, 0, 0}), Value::Interval({0, 0, 1}),
                       Value::Interval({kI64Max, kI64Max, kI64Max})},
                      7U, 25U, true);

  // Native kInterval memcomparable keys (tag 7) decode back to kInterval.
  const auto parsed_iv = IntervalValue::TryParse("1-2 3 4:5:6.000000007");
  ASSERT_TRUE(parsed_iv.HasValue());
  const std::string native_key =
      Value::Interval(parsed_iv.Value()).EncodeMemcomparableFormat();
  Value decoded_iv;
  ASSERT_TRUE(decoded_iv.TryDecodeMemcomparableFormat(native_key).HasValue());
  EXPECT_TRUE(decoded_iv.IsInterval());
  EXPECT_EQ(decoded_iv.type, ValueType::kInterval);
  EXPECT_EQ(decoded_iv.AsInterval(), parsed_iv.Value());

  // Out-of-range memcomparable payloads fail closed.
  for (uint8_t tag : {uint8_t{12}, uint8_t{13}}) {
    std::string bad(13, '\0');
    bad[0] = static_cast<char>(tag);
    bad[1] = static_cast<char>(0x80);  // seconds = 0
    const uint32_t bad_ns = htobe32(static_cast<uint32_t>(kNanosPerSecond));
    std::memcpy(bad.data() + 9, &bad_ns, sizeof(bad_ns));
    Value out;
    EXPECT_EQ(out.TryDecodeMemcomparableFormat(bad).GetStatus().GetCode(),
              StatusCode::kCorrupt);
    bad[1] = 0;  // seconds = INT64_MIN
    std::memset(bad.data() + 9, 0, 4);
    EXPECT_EQ(out.TryDecodeMemcomparableFormat(bad).GetStatus().GetCode(),
              StatusCode::kCorrupt);
  }
  {
    std::string bad(9, '\0');
    EncodeMemcomparableFormatIntegerTo(bad.data(), -1);
    bad[0] = static_cast<char>(14);
    Value out;
    EXPECT_EQ(out.TryDecodeMemcomparableFormat(bad).GetStatus().GetCode(),
              StatusCode::kCorrupt);
    EncodeMemcomparableFormatIntegerTo(bad.data(), kTimeMaxNanos + 1);
    bad[0] = static_cast<char>(14);
    EXPECT_EQ(out.TryDecodeMemcomparableFormat(bad).GetStatus().GetCode(),
              StatusCode::kCorrupt);
  }
}

}  // namespace tinylamb
