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

#include "type/column.hpp"

#include <cstddef>
#include <functional>
#include <optional>
#include <sstream>
#include <string>
#include <tuple>
#include <vector>

#include "column_name.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/log_message.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "constraint.hpp"
#include "gtest/gtest.h"

namespace tinylamb {
TEST(ColumnTest, Constructor_WithValidArguments_InitializesMembers) {
  Column c(ColumnName("test_column"), ValueType::kInt64);
  Column d(ColumnName("next_column"), ValueType::kVarChar,
           Constraint(Constraint::kUnique));

  EXPECT_EQ(c.Name().name, "test_column");
  EXPECT_EQ(c.Type(), ValueType::kInt64);
  EXPECT_EQ(d.Name().name, "next_column");
  EXPECT_EQ(d.Type(), ValueType::kVarChar);
}

TEST(ColumnTest, SerializeDeserialize_ForDiverseVariants_PreservesState) {
  SerializeDeserializeTest(
      Column(ColumnName("test_column"), ValueType::kInt64));
  SerializeDeserializeTest(Column(ColumnName("next_column"), ValueType::kDouble,
                                  Constraint(Constraint::kUnique)));
}

TEST(ColumnTest, AuditIntervalMetadataSurvivesSerialization) {
  SerializeDeserializeTest(Column("duration", ValueType::kInterval));
}

TEST(ColumnTest, RetiredVarCharTagBitsFailClosed) {
  const auto encode_raw = [](uint8_t raw_type, uint8_t flags, uint8_t attr) {
    std::string out;
    Encoder enc(out);
    enc << ColumnName("c") << raw_type << flags << uint8_t{64} << uint64_t{0}
        << uint8_t{0} << Column::kUnspecifiedNumericScale << Constraint()
        << attr;
    return out;
  };
  const auto vc = static_cast<uint8_t>(ValueType::kVarChar);
  const auto i64 = static_cast<uint8_t>(ValueType::kInt64);

  const auto plain = Decode<Column>(encode_raw(vc, 0, 0));
  const auto binary = Decode<Column>(encode_raw(vc, 0x10U, 0));
  const auto unsigned_int = Decode<Column>(encode_raw(i64, 0x01U, 0));

  ASSERT_TRUE(plain.HasValue());
  EXPECT_EQ(plain.Value().Type(), ValueType::kVarChar);
  ASSERT_TRUE(binary.HasValue());
  EXPECT_EQ(binary.Value().GetCollation(), 1U);
  ASSERT_TRUE(unsigned_int.HasValue());
  EXPECT_TRUE(unsigned_int.Value().IsUnsigned());
  // flags bits 1-3 and attr bits 4-5 held the retired VARCHAR interval,
  // text-domain and civil-kind tags.
  for (const uint8_t flags : {0x02U, 0x04U, 0x08U, 0x0CU, 0x0EU}) {
    SCOPED_TRACE(static_cast<int>(flags));
    EXPECT_FALSE(Decode<Column>(encode_raw(vc, flags, 0)).HasValue());
    EXPECT_FALSE(Decode<Column>(encode_raw(i64, flags, 0)).HasValue());
  }
  for (const uint8_t attr : {0x10U, 0x20U, 0x30U}) {
    SCOPED_TRACE(static_cast<int>(attr));
    EXPECT_FALSE(Decode<Column>(encode_raw(vc, 0, attr)).HasValue());
  }
}

TEST(ColumnTest, ChangingTypeClearsIncompatibleMetadata) {
  Column column("v", ValueType::kInt64);
  column.SetIntegerBits(16);
  column.SetUnsigned(true);
  column.SetType(ValueType::kVarChar);
  column.SetIntegerBits(32);
  column.SetUnsigned(true);
  column.SetCollation(2);
  column.SetMaxLength(10);
  EXPECT_FALSE(column.IsUnsigned());
  EXPECT_EQ(column.IntegerBits(), 64);
  EXPECT_EQ(column.GetCollation(), 2U);
  SerializeDeserializeTest(column);

  column.SetType(ValueType::kInt64);
  EXPECT_EQ(column.GetCollation(), 0U);
  EXPECT_EQ(column.MaxLength(), 0U);
  SerializeDeserializeTest(column);
}

TEST(ColumnTest, AuditIntegerWidthsSurviveSerializationAndEnforceBounds) {
  for (const uint8_t bits :
       {uint8_t{8}, uint8_t{16}, uint8_t{32}, uint8_t{64}}) {
    for (bool is_unsigned : {false, true}) {
      Column column("plain_name", ValueType::kInt64,
                    Constraint(Constraint::kNotNull));
      column.SetIntegerBits(bits);
      column.SetUnsigned(is_unsigned);
      SerializeDeserializeTest(column);
      EXPECT_TRUE(column.IntegerValueFits(Value(0)));
      EXPECT_EQ(column.IntegerValueFits(Value(-1)), !is_unsigned);
      if (bits < 64) {
        const int64_t boundary = int64_t{1} << (bits - (is_unsigned ? 0 : 1));
        EXPECT_TRUE(column.IntegerValueFits(Value(boundary - 1)));
        EXPECT_FALSE(column.IntegerValueFits(Value(boundary)));
        if (!is_unsigned) {
          EXPECT_TRUE(column.IntegerValueFits(Value(-boundary)));
          EXPECT_FALSE(column.IntegerValueFits(Value(-boundary - 1)));
        }
      }
    }
  }
  Column ordinary("joint8count", ValueType::kInt64);
  EXPECT_TRUE(ordinary.IntegerValueFits(Value(1000000)));
}

TEST(ColumnTest, Dump_ToLogStream_SucceedsWithoutCrash) {
  Column c1(ColumnName("test_column"), ValueType::kInt64);
  Column c2(ColumnName("next_column"), ValueType::kDouble,
            Constraint(Constraint::kUnique));

  LOG(INFO) << c1;
  LOG(ERROR) << c2;
}

TEST(ColumnTest,
     StreamOperator_WithVariousTypesAndConstraints_FormatsExpectedString) {
  Column c1(ColumnName("int_col"), ValueType::kInt64);
  Column c2(ColumnName("uniq_col"), ValueType::kDouble,
            Constraint(Constraint::kUnique));
  Column c3(ColumnName("bare_col"), ValueType::kNull);
  std::ostringstream oss;

  oss << c1 << "|" << c2 << "|" << c3;

  ASSERT_EQ(oss.str(), "int_col: Integer|uniq_col: Double(UNIQUE)|bare_col");
}

TEST(ColumnTest, Accessors_WhenConstructedFromStringView_ReturnMatchingValues) {
  Column c("named_col", ValueType::kVarChar, Constraint(Constraint::kDefault));

  const std::string name = c.Name().name;
  const ValueType type = c.Type();
  const Constraint::ConstraintType ctype = c.GetConstraint().ctype;

  ASSERT_EQ(name, "named_col");
  ASSERT_EQ(type, ValueType::kVarChar);
  ASSERT_EQ(ctype, Constraint::kDefault);
}

TEST(ColumnTest,
     Hash_WithDistinctAndIdenticalColumns_DifferentiatesAndMatches) {
  Column c1("a", ValueType::kInt64);
  Column c2("b", ValueType::kInt64);
  Column c3("a", ValueType::kDouble);
  Column c4("a", ValueType::kInt64, Constraint(Constraint::kUnique));
  Column c5("a", ValueType::kInt64);
  std::hash<Column> hasher;

  const size_t h1 = hasher(c1);
  const size_t h2 = hasher(c2);
  const size_t h3 = hasher(c3);
  const size_t h4 = hasher(c4);
  const size_t h5 = hasher(c5);

  ASSERT_NE(h1, h2);
  ASSERT_NE(h1, h3);
  ASSERT_NE(h1, h4);
  ASSERT_EQ(h1, h5);
  Column unsigned_column = c1;
  unsigned_column.SetUnsigned(true);
  Column plain_text = c1;
  plain_text.SetType(ValueType::kVarChar);
  Column interval_column = c1;
  interval_column.SetType(ValueType::kInterval);
  Column narrower_column = c1;
  narrower_column.SetIntegerBits(32);
  EXPECT_NE(hasher(unsigned_column), h1);
  EXPECT_NE(hasher(interval_column), hasher(plain_text));
  EXPECT_NE(hasher(narrower_column), h1);
  EXPECT_NE(hasher(unsigned_column), hasher(interval_column));
}

TEST(ColumnTest, CollationAndWithConstraintSurviveSerialization) {
  Column ci("col_ci", ValueType::kVarChar);
  ci.SetCollation(2);
  Column pk_ci = ci.WithConstraint(Constraint(Constraint::kPrimaryKey));

  EXPECT_EQ(pk_ci.GetCollation(), 2U);
  EXPECT_EQ(pk_ci.GetConstraint().ctype, Constraint::kPrimaryKey);
  SerializeDeserializeTest(pk_ci);

  Column bin("col_bin", ValueType::kVarChar);
  bin.SetCollation(1);
  EXPECT_EQ(bin.GetCollation(), 1U);
  SerializeDeserializeTest(bin);
  EXPECT_NE(std::hash<Column>{}(ci), std::hash<Column>{}(bin));

  bin.SetType(ValueType::kInterval);
  EXPECT_EQ(bin.GetCollation(), 0U);
  Column cleared = pk_ci;
  cleared.SetType(ValueType::kInt64);
  EXPECT_EQ(cleared.GetCollation(), 0U);
}

TEST(ColumnTest, TypeParametersAndFloat32SurviveSerializationAndValidate) {
  // FLOAT32 metadata, rounding, overflow, serialization, and hash.
  Column f32("f", ValueType::kDouble);
  f32.SetDeclaredNumericKind(DeclaredNumericKind::kFloat32);
  EXPECT_TRUE(f32.IsFloat32());
  EXPECT_TRUE(f32.NeedsWriteValidation());
  EXPECT_EQ(f32.CastTargetTypeName(), "FLOAT32");
  SerializeDeserializeTest(f32);

  Column f64("f", ValueType::kDouble);
  EXPECT_NE(f32, f64);
  EXPECT_NE(std::hash<Column>{}(f32), std::hash<Column>{}(f64));

  Value v_f32(1.234567890123456);
  EXPECT_EQ(f32.ValidateAndCoerceValue(&v_f32), Status::kSuccess);
  EXPECT_DOUBLE_EQ(v_f32.value.double_value,
                   static_cast<double>(static_cast<float>(1.234567890123456)));

  Value v_f32_ovf(1e40);
  EXPECT_EQ(f32.ValidateAndCoerceValue(&v_f32_ovf).GetCode(),
            StatusCode::kIsInfinity);

  // NUMERIC(5, 2) metadata, rounding, overflow, NaN/Inf rejection.
  Column num("n", ValueType::kDouble);
  num.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  num.SetNumericParameters(5, 2);
  EXPECT_TRUE(num.NeedsWriteValidation());
  EXPECT_EQ(num.CastTargetTypeName(), "NUMERIC(5,2)");
  SerializeDeserializeTest(num);

  Value v_num(12.346);
  EXPECT_EQ(num.ValidateAndCoerceValue(&v_num), Status::kSuccess);
  EXPECT_DOUBLE_EQ(v_num.value.double_value, 12.35);

  Value v_num_ovf(1000.0);
  EXPECT_EQ(num.ValidateAndCoerceValue(&v_num_ovf).GetCode(),
            StatusCode::kIsInfinity);

  Value v_num_nan(std::numeric_limits<double>::quiet_NaN());
  EXPECT_EQ(num.ValidateAndCoerceValue(&v_num_nan).GetCode(),
            StatusCode::kIsInfinity);

  // BIGNUMERIC(MAX, 3) metadata and scale rounding.
  Column bignum("bn", ValueType::kDouble);
  bignum.SetDeclaredNumericKind(DeclaredNumericKind::kBigNumeric);
  bignum.SetNumericParameters(0, 3);
  EXPECT_EQ(bignum.CastTargetTypeName(), "BIGNUMERIC(MAX,3)");
  SerializeDeserializeTest(bignum);

  Value v_bn(1.23456);
  EXPECT_EQ(bignum.ValidateAndCoerceValue(&v_bn), Status::kSuccess);
  EXPECT_DOUBLE_EQ(v_bn.value.double_value, 1.235);

  // STRING(3) enforces UTF-8 code-point count.
  Column str3("s", ValueType::kVarChar);
  str3.SetMaxLength(3);
  EXPECT_TRUE(str3.NeedsWriteValidation());
  EXPECT_EQ(str3.CastTargetTypeName(), "STRING(3)");
  SerializeDeserializeTest(str3);

  Value v_utf8_ok("あいう");
  EXPECT_EQ(str3.ValidateAndCoerceValue(&v_utf8_ok), Status::kSuccess);
  Value v_utf8_bad("あいうえ");
  EXPECT_EQ(str3.ValidateAndCoerceValue(&v_utf8_bad).GetCode(),
            StatusCode::kInvalidArgument);

  // BYTES(4) enforces raw byte length.
  Column bytes4("b", ValueType::kBytes);
  bytes4.SetMaxLength(4);
  EXPECT_TRUE(bytes4.NeedsWriteValidation());
  EXPECT_EQ(bytes4.CastTargetTypeName(), "BYTES(4)");
  SerializeDeserializeTest(bytes4);

  Value v_bytes_ok = Value::Bytes(std::string("\x00\x01\x02\x03", 4));
  EXPECT_EQ(bytes4.ValidateAndCoerceValue(&v_bytes_ok), Status::kSuccess);
  Value v_bytes_bad = Value::Bytes(std::string("12345", 5));
  EXPECT_EQ(bytes4.ValidateAndCoerceValue(&v_bytes_bad).GetCode(),
            StatusCode::kInvalidArgument);
}

TEST(ColumnTest, CorruptColumnDecoderRejectsInvalidMetadata) {
  std::stringstream ss;
  Encoder enc(ss);
  enc << ColumnName("", "bad") << static_cast<uint8_t>(ValueType::kDouble)
      << static_cast<uint8_t>(0x80U)
      << static_cast<uint8_t>(0)  // invalid integer_bits for kDouble
      << static_cast<uint64_t>(0) << static_cast<uint8_t>(0)
      << Column::kUnspecifiedNumericScale << Constraint()
      << static_cast<uint8_t>(0);
  Decoder dec(ss);
  Column out;
  dec >> out;
  EXPECT_TRUE(dec.Failed());
}

TEST(ColumnTest, IndependentNotNullAndDefaultSurviveSerializationAndCombine) {
  Column col("x", ValueType::kInt64);
  col.SetNotNull(true);
  col.SetDefaultValue(Value(int64_t{42}));
  col =
      col.WithConstraint(Constraint(Constraint::kForeign, Value("parent(id)")));
  EXPECT_TRUE(col.IsNotNull());
  EXPECT_TRUE(col.HasDefault());
  EXPECT_EQ(col.DefaultValue(), std::optional(Value(int64_t{42})));
  EXPECT_EQ(col.GetConstraint().ctype, Constraint::kForeign);
  SerializeDeserializeTest(col);

  Column nullable_same("x", ValueType::kInt64);
  nullable_same.SetDefaultValue(Value(int64_t{42}));
  nullable_same = nullable_same.WithConstraint(
      Constraint(Constraint::kForeign, Value("parent(id)")));
  EXPECT_NE(col, nullable_same);
  EXPECT_NE(std::hash<Column>{}(col), std::hash<Column>{}(nullable_same));

  // NULL default clears default_value_.
  Column cleared = col;
  cleared.SetDefaultValue(Value());
  EXPECT_FALSE(cleared.HasDefault());
  EXPECT_FALSE(cleared.DefaultValue().has_value());
  EXPECT_TRUE(cleared.IsNotNull());
  SerializeDeserializeTest(cleared);
}

TEST(ColumnTest, ValidateStringRejectsInvalidUtf8) {
  Column str_col("s", ValueType::kVarChar);
  Value valid_utf8("hello 世界");
  EXPECT_EQ(str_col.ValidateAndCoerceValue(&valid_utf8), Status::kSuccess);

  Value invalid_utf8(std::string("\xff\xfe", 2));
  EXPECT_EQ(str_col.ValidateAndCoerceValue(&invalid_utf8).GetCode(),
            StatusCode::kInvalidArgument);

  Column bytes_col("b", ValueType::kBytes);
  Value raw_bytes = Value::Bytes(std::string("\xff\xfe", 2));
  EXPECT_EQ(bytes_col.ValidateAndCoerceValue(&raw_bytes), Status::kSuccess);
}

TEST(ColumnTest, StructColumnSurvivesDecoding) {
  SerializeDeserializeTest(Column("payload", ValueType::kStruct));
}

TEST(ColumnTest, NumericColumnSurvivesDecoding) {
  Column numeric_col("amount", ValueType::kNumeric);
  numeric_col.SetNumericParameters(18, 4);
  SerializeDeserializeTest(numeric_col);
}

namespace {

Column NestedArrayColumn(std::string_view name, Column element) {
  Column c(name, ValueType::kArray);
  EXPECT_EQ(c.SetNestedColumns({std::move(element)}), Status::kSuccess);
  return c;
}

Column PointStructColumn() {
  Column x("x", ValueType::kInt64);
  Column y("y", ValueType::kVarChar);
  y.SetMaxLength(2);
  Column st("p", ValueType::kStruct);
  EXPECT_EQ(st.SetNestedColumns({x, y}), Status::kSuccess);
  return st;
}

}  // namespace

TEST(ColumnTest, UnversionedCompositeCannotBeReadAsCurrent) {
  std::stringstream bytes;
  Encoder enc(bytes);
  enc << Column("a", ValueType::kArray);
  auto raw = bytes.str();
  ASSERT_FALSE(raw.empty());
  ASSERT_EQ(static_cast<uint8_t>(raw.back()), 0x80U);
  raw.back() = 0;
  std::stringstream prior(raw);
  Decoder dec(prior);
  Column out;

  dec >> out;

  EXPECT_TRUE(dec.Failed());
}

TEST(ColumnTest, NestedTypesSurviveSerialization) {
  Column i32("", ValueType::kInt64);
  i32.SetIntegerBits(32);
  Column points("ps", ValueType::kArray);
  Column element = PointStructColumn();
  element.Name().name = "";

  ASSERT_EQ(points.SetNestedColumns({element}), Status::kSuccess);

  SerializeDeserializeTest(NestedArrayColumn("a", i32));
  SerializeDeserializeTest(points);
  SerializeDeserializeTest(PointStructColumn());
  EXPECT_EQ(points.RuntimeSqlTypeName(), "ARRAY<STRUCT<INT64, STRING>>");
  EXPECT_EQ(NestedArrayColumn("a", i32).RuntimeSqlTypeName(), "ARRAY<INT32>");
  EXPECT_NE(NestedArrayColumn("a", i32),
            NestedArrayColumn("a", Column("", ValueType::kInt64)));
  EXPECT_NE(NestedArrayColumn("a", i32), Column("a", ValueType::kArray));
}

TEST(ColumnTest, NestedTypesRejectShapesTheyCannotHave) {
  Column arr("a", ValueType::kArray);
  Column st("s", ValueType::kStruct);
  Column inner_array("", ValueType::kArray);
  Column named("e", ValueType::kInt64);
  Column plain("", ValueType::kInt64);

  EXPECT_NE(arr.SetNestedColumns({}), Status::kSuccess);
  EXPECT_NE(arr.SetNestedColumns({plain, plain}), Status::kSuccess);
  EXPECT_NE(arr.SetNestedColumns({inner_array}), Status::kSuccess);
  EXPECT_NE(arr.SetNestedColumns({named}), Status::kSuccess);
  EXPECT_NE(st.SetNestedColumns({}), Status::kSuccess);
  EXPECT_NE(plain.SetNestedColumns({plain}), Status::kSuccess);
  EXPECT_FALSE(arr.HasNestedType());
}

TEST(ColumnTest, NestedDecoderRejectsTooDeepAndWrongCounts) {
  Column deep("", ValueType::kInt64);
  for (size_t i = 0; i < Column::kMaxNestingDepth; ++i) {
    Column st(i + 1 == Column::kMaxNestingDepth ? "top" : "",
              ValueType::kStruct);
    Column field = deep;
    field.Name().name = "f";
    ASSERT_EQ(st.SetNestedColumns({field}), Status::kSuccess);
    deep = st;
  }
  std::stringstream deep_ss;
  Encoder deep_enc(deep_ss);
  deep_enc << deep;
  std::stringstream count_ss;
  Encoder count_enc(count_ss);
  count_enc << ColumnName("", "a") << static_cast<uint8_t>(ValueType::kArray)
            << static_cast<uint8_t>(0) << static_cast<uint8_t>(64)
            << static_cast<uint64_t>(0) << static_cast<uint8_t>(0)
            << Column::kUnspecifiedNumericScale << Constraint()
            << static_cast<uint8_t>(0xC0U) << static_cast<uint32_t>(2)
            << Column("", ValueType::kInt64) << Column("", ValueType::kInt64);

  Decoder deep_dec(deep_ss);
  Column deep_out;
  deep_dec >> deep_out;
  Decoder count_dec(count_ss);
  Column count_out;
  count_dec >> count_out;

  EXPECT_TRUE(deep_dec.Failed());
  EXPECT_TRUE(count_dec.Failed());
}

TEST(ColumnTest, NestedValuesAreCheckedAndCoercedToTheDeclaredParts) {
  Column dbl("", ValueType::kDouble);
  Column i8("", ValueType::kInt64);
  i8.SetIntegerBits(8);
  const Column doubles = NestedArrayColumn("d", dbl);
  const Column bytes8 = NestedArrayColumn("b", i8);
  const Column point = PointStructColumn();
  Value ints = Value::Array({Value(int64_t{1}), Value()}, "INT64");
  Value empty = Value::Array({}, "INT64");
  Value texts = Value::Array({Value("a")}, "STRING");
  Value too_big = Value::Array({Value(int64_t{300})}, "INT64");
  Value renamed = Value::Struct({{"q", Value(int64_t{5})}, {"r", Value("ab")}});
  Value long_text =
      Value::Struct({{"q", Value(int64_t{5})}, {"r", Value("abc")}});
  Value short_struct = Value::Struct({{"q", Value(int64_t{5})}});
  Value not_array(int64_t{1});

  ASSERT_EQ(doubles.ValidateAndCoerceValue(&ints), Status::kSuccess);
  ASSERT_EQ(doubles.ValidateAndCoerceValue(&empty), Status::kSuccess);
  ASSERT_EQ(point.ValidateAndCoerceValue(&renamed), Status::kSuccess);

  EXPECT_EQ(ints.ArrayElementSqlType(), "FLOAT64");
  EXPECT_EQ(ints.ArrayElements()[0], Value(1.0));
  EXPECT_TRUE(ints.ArrayElements()[1].IsNull());
  EXPECT_EQ(empty.ArrayElementSqlType(), "FLOAT64");
  EXPECT_EQ(renamed.StructFields()[0].first, "x");
  EXPECT_EQ(renamed.StructFields()[1].first, "y");
  EXPECT_NE(doubles.ValidateAndCoerceValue(&texts), Status::kSuccess);
  EXPECT_NE(bytes8.ValidateAndCoerceValue(&too_big), Status::kSuccess);
  EXPECT_NE(point.ValidateAndCoerceValue(&long_text), Status::kSuccess);
  EXPECT_NE(point.ValidateAndCoerceValue(&short_struct), Status::kSuccess);
  EXPECT_NE(doubles.ValidateAndCoerceValue(&not_array), Status::kSuccess);
}

TEST(ColumnTest, RuntimeTypeNamesReadBackToColumns) {
  const std::vector<std::string> names = {
      "INT64",
      "UINT32",
      "BOOL",
      "FLOAT32",
      "BIGNUMERIC",
      "TIMESTAMP",
      "INTERVAL",
      "TIME",
      "ARRAY<DATE>",
      "ARRAY<STRUCT<INT64, ARRAY<STRING>>>",
      "STRUCT<BYTES, DATETIME>",
  };

  for (const std::string& name : names) {
    const std::optional<Column> c = Column::OfRuntimeSqlTypeName(name);
    ASSERT_TRUE(c.has_value()) << name;
    EXPECT_EQ(c->RuntimeSqlTypeName(), name);
  }
  const auto named =
      Column::OfRuntimeSqlTypeName("STRUCT<A INT64, B STRING(3)>");
  ASSERT_TRUE(named.has_value());
  EXPECT_EQ(named->NestedColumns()[0].Name().name, "A");
  EXPECT_EQ(named->RuntimeSqlTypeName(), "STRUCT<INT64, STRING>");
  EXPECT_FALSE(Column::OfRuntimeSqlTypeName("JSON").has_value());
  EXPECT_FALSE(Column::OfRuntimeSqlTypeName("ARRAY<ARRAY<INT64>>").has_value());
  EXPECT_FALSE(Column::OfRuntimeSqlTypeName("ARRAY<INT64").has_value());
  EXPECT_FALSE(Column::OfRuntimeSqlTypeName("INT7").has_value());
}

TEST(ColumnTest, NativeTemporalColumnsRoundTripAndRejectInvalidMetadata) {
  const std::vector<std::tuple<ValueType, std::string, Value>> cases = {
      {ValueType::kTimestamp, "TIMESTAMP", Value::Timestamp({42, 123, 0})},
      {ValueType::kDatetime, "DATETIME", Value::Datetime({-1, 500'000'000, 0})},
      {ValueType::kTime, "TIME", Value::TimeFromNanos(3'600'000'000'000LL)},
      {ValueType::kInterval, "INTERVAL", Value::Interval({1, 2, 3})},
  };

  for (const auto& [vt, sql_name, def] : cases) {
    Column col("c", vt);
    col.SetDefaultValue(def);
    col.SetNotNull(true);
    EXPECT_EQ(col.RuntimeSqlTypeName(), sql_name);
    EXPECT_EQ(col.CastTargetTypeName(), sql_name);

    std::string bytes;
    Encoder enc(bytes);
    enc << col;
    const auto dec = Decode<Column>(bytes);
    ASSERT_TRUE(dec.HasValue()) << sql_name;
    EXPECT_EQ(dec.Value(), col);
    EXPECT_EQ(std::hash<Column>{}(dec.Value()), std::hash<Column>{}(col));
  }

  Column arr("a", ValueType::kArray);
  ASSERT_EQ(arr.SetNestedColumns({Column("", ValueType::kTimestamp)}),
            Status::kSuccess);
  EXPECT_EQ(arr.RuntimeSqlTypeName(), "ARRAY<TIMESTAMP>");
  std::string arr_bytes;
  Encoder arr_enc(arr_bytes);
  arr_enc << arr;
  const auto arr_dec = Decode<Column>(arr_bytes);
  ASSERT_TRUE(arr_dec.HasValue());
  EXPECT_EQ(arr_dec.Value(), arr);

  auto encode_raw = [](uint8_t raw_type, uint8_t flags, uint8_t attr) {
    std::string out;
    Encoder enc(out);
    enc << ColumnName("c") << raw_type << flags << uint8_t{64} << uint64_t{0}
        << uint8_t{0} << Column::kUnspecifiedNumericScale << Constraint()
        << attr;
    return out;
  };
  EXPECT_FALSE(Decode<Column>(encode_raw(13, 0, 0)).HasValue());
  const auto ts_raw = static_cast<uint8_t>(ValueType::kTimestamp);
  EXPECT_FALSE(Decode<Column>(encode_raw(ts_raw, 0x01U, 0)).HasValue());
  EXPECT_FALSE(Decode<Column>(encode_raw(ts_raw, 0x02U, 0)).HasValue());
  EXPECT_FALSE(Decode<Column>(encode_raw(ts_raw, 0x08U, 0)).HasValue());
  EXPECT_FALSE(Decode<Column>(encode_raw(ts_raw, 0x10U, 0)).HasValue());
  EXPECT_FALSE(Decode<Column>(encode_raw(ts_raw, 0, 0x10U)).HasValue());
  EXPECT_FALSE(Decode<Column>(encode_raw(ts_raw, 0, 0x80U)).HasValue());

  for (const auto& [vt, sql_name, unused_def] : cases) {
    (void)unused_def;
    const auto parsed = Column::OfRuntimeSqlTypeName(sql_name);
    ASSERT_TRUE(parsed.has_value()) << sql_name;
    EXPECT_EQ(parsed->Type(), vt) << sql_name;
    EXPECT_EQ(parsed->GetCollation(), 0U) << sql_name;
  }
  const auto parsed_arr = Column::OfRuntimeSqlTypeName("ARRAY<TIMESTAMP>");
  ASSERT_TRUE(parsed_arr.has_value());
  ASSERT_EQ(parsed_arr->NestedColumns().size(), 1U);
  EXPECT_EQ(parsed_arr->NestedColumns()[0].Type(), ValueType::kTimestamp);
  const auto parsed_st =
      Column::OfRuntimeSqlTypeName("STRUCT<BYTES, DATETIME>");
  ASSERT_TRUE(parsed_st.has_value());
  ASSERT_EQ(parsed_st->NestedColumns().size(), 2U);
  EXPECT_EQ(parsed_st->NestedColumns()[1].Type(), ValueType::kDatetime);
}

TEST(ColumnTest, DeclaredCollationReplacesTheOneTheValueCarries) {
  constexpr uint8_t kCi = 2;
  Column plain("p", ValueType::kVarChar);
  Column ci("c", ValueType::kVarChar);
  ci.SetCollation(kCi);
  Column strct("s", ValueType::kStruct);
  ASSERT_SUCCESS(strct.SetNestedColumns({plain, ci}));
  Column elem("", ValueType::kVarChar);
  const Column array = NestedArrayColumn("a", elem);
  const Value tagged = Value("Ab").WithCollation(kCi);
  Value to_plain = tagged;
  Value to_ci("Ab");
  Value to_struct = Value::Struct({{"p", tagged}, {"c", Value("Ab")}});
  Value to_array = Value::Array({tagged, Value()}, "STRING");
  Value json = Value("{}").WithJson();

  ASSERT_SUCCESS(plain.ValidateAndCoerceValue(&to_plain));
  ASSERT_SUCCESS(ci.ValidateAndCoerceValue(&to_ci));
  ASSERT_SUCCESS(strct.ValidateAndCoerceValue(&to_struct));
  ASSERT_SUCCESS(array.ValidateAndCoerceValue(&to_array));
  ASSERT_SUCCESS(ci.ValidateAndCoerceValue(&json));

  EXPECT_EQ(to_plain.Collation(), 0);
  EXPECT_EQ(to_ci.Collation(), kCi);
  EXPECT_EQ(to_struct.StructFields()[0].second.Collation(), 0);
  EXPECT_EQ(to_struct.StructFields()[1].second.Collation(), kCi);
  EXPECT_EQ(to_array.ArrayElements()[0].Collation(), 0);
  EXPECT_TRUE(to_array.ArrayElements()[1].IsNull());
  EXPECT_TRUE(json.IsJson());
}

TEST(ColumnTest, UndeclaredContainersDropNestedCollations) {
  const Column strct("s", ValueType::kStruct);
  const Column array("a", ValueType::kArray);
  const Value ci = Value("Ab").WithCollation(2);
  const Value json = Value("{}").WithJson();
  const auto nest = [](Value v, size_t levels) {
    for (size_t i = 0; i < levels; ++i) {
      v = Value::Struct({{"f", std::move(v)}});
    }
    return v;
  };
  Value fields = Value::Struct({{"c", ci},
                                {"n", Value()},
                                {"j", json},
                                {"a", Value::Array({Value(), ci}, "STRING")}});
  Value elements = Value::Array(
      {Value::Struct({{"c", Value("x").WithCollation(1)}, {"n", Value(1)}}),
       Value()},
      "STRUCT<STRING, INT64>");
  Value untagged = Value::Struct({{"u", Value(int64_t{1}).WithUnsigned()}});
  Value deepest = nest(ci, Value::kMaxArrayNestingDepth);
  Value too_deep = nest(ci, Value::kMaxArrayNestingDepth + 1);

  ASSERT_SUCCESS(strct.ValidateAndCoerceValue(&fields));
  ASSERT_SUCCESS(array.ValidateAndCoerceValue(&elements));
  ASSERT_SUCCESS(strct.ValidateAndCoerceValue(&untagged));
  ASSERT_SUCCESS(strct.ValidateAndCoerceValue(&deepest));
  const Status refused = strct.ValidateAndCoerceValue(&too_deep);

  const auto& parts = fields.StructFields();
  EXPECT_EQ(parts[0].first, "c");
  EXPECT_EQ(parts[0].second, Value("Ab"));
  EXPECT_EQ(parts[0].second.Collation(), 0);
  EXPECT_TRUE(parts[1].second.IsNull());
  EXPECT_TRUE(parts[2].second.IsJson());
  EXPECT_TRUE(parts[3].second.ArrayElements()[0].IsNull());
  EXPECT_EQ(parts[3].second.ArrayElements()[1].Collation(), 0);
  EXPECT_EQ(elements.ArrayElementSqlType(), "STRUCT<STRING, INT64>");
  EXPECT_EQ(elements.ArrayElements()[0].StructFields()[0].second.Collation(),
            0);
  EXPECT_TRUE(elements.ArrayElements()[1].IsNull());
  EXPECT_TRUE(untagged.StructFields()[0].second.IsUnsigned());
  const Value* leaf = &deepest;
  while (leaf->IsStruct()) {
    leaf = &leaf->StructFields()[0].second;
  }
  EXPECT_EQ(leaf->Collation(), 0);
  EXPECT_EQ(refused, Status::kTooBigData);
}

}  // namespace tinylamb
