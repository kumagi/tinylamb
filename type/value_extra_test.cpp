/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Extra Value coverage beyond value_test.cpp: NULL vs empty-string
// distinctions, signed/unsigned boundary ordering in the memcomparable
// encoding, and double ordering across the sign boundary.
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/value_type.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/function.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

void ExpectMemcomparableRoundTrip(const std::vector<Value>& values) {
  for (const Value& value : values) {
    const std::string encoded = value.EncodeMemcomparableFormat();
    Value decoded;
    const size_t consumed = decoded.DecodeMemcomparableFormat(encoded);
    ASSERT_EQ(consumed, encoded.size());
    EXPECT_EQ(decoded, value);
  }
}

void ExpectMemcomparableOrder(const std::vector<Value>& ascending) {
  for (size_t i = 0; i + 1 < ascending.size(); ++i) {
    const std::string low = ascending[i].EncodeMemcomparableFormat();
    const std::string high = ascending[i + 1].EncodeMemcomparableFormat();
    ASSERT_LT(low, high) << ascending[i] << " must order below "
                         << ascending[i + 1];
  }
}

}  // namespace

TEST(ValueExtraTest, NullAndEmptyVarcharStayDistinctEverywhere) {
  const Value null_value;
  const Value empty_string("");
  ASSERT_TRUE(null_value.IsNull());
  ASSERT_FALSE(empty_string.IsNull());
  EXPECT_NE(null_value, empty_string);
  std::hash<Value> hasher;
  EXPECT_NE(hasher(null_value), hasher(empty_string));

  // Both survive the storage encodings without collapsing into each other.
  const std::string null_encoded = null_value.EncodeMemcomparableFormat();
  const std::string empty_encoded = empty_string.EncodeMemcomparableFormat();
  EXPECT_NE(null_encoded, empty_encoded);
  ExpectMemcomparableRoundTrip({null_value, empty_string});
  Value decoded_null;
  decoded_null.DecodeMemcomparableFormat(null_encoded);
  EXPECT_TRUE(decoded_null.IsNull());
  Value decoded_empty;
  decoded_empty.DecodeMemcomparableFormat(empty_encoded);
  EXPECT_FALSE(decoded_empty.IsNull());
  EXPECT_EQ(decoded_empty, Value(""));
}

TEST(ValueExtraTest, Int64SignBoundariesOrderInMemcomparableEncoding) {
  const std::vector<Value> ascending = {
      Value(std::numeric_limits<int64_t>::min()), Value(-1), Value(0), Value(1),
      Value(std::numeric_limits<int64_t>::max())};
  ExpectMemcomparableOrder(ascending);
  ExpectMemcomparableRoundTrip(ascending);
}

TEST(ValueExtraTest, UnsignedBoundariesOrderAboveEverySignedValue) {
  const std::vector<Value> ascending = {
      Value(std::numeric_limits<int64_t>::min()),
      Value(int64_t{-1}),
      Value(int64_t{0}),
      Value(std::numeric_limits<int64_t>::max()),
      Value(int64_t{0}).WithUnsigned(),
      Value(static_cast<int64_t>(1ULL << 63)).WithUnsigned(),
      Value(static_cast<int64_t>(std::numeric_limits<uint64_t>::max()))
          .WithUnsigned()};
  ExpectMemcomparableOrder(ascending);
  ExpectMemcomparableRoundTrip(ascending);
}

TEST(ValueExtraTest, DoubleOrderingCrossesTheSignBoundary) {
  const std::vector<Value> ascending = {
      Value(-std::numeric_limits<double>::infinity()),
      Value(std::numeric_limits<double>::lowest()),
      Value(-1.5),
      Value(-0.5),
      Value(0.0),
      Value(0.5),
      Value(1.5),
      Value(std::numeric_limits<double>::max()),
      Value(std::numeric_limits<double>::infinity())};
  ExpectMemcomparableOrder(ascending);
  ExpectMemcomparableRoundTrip(ascending);
}

TEST(ValueExtraTest, NegativeZeroEqualsPositiveZeroAfterRoundTrip) {
  const Value negative_zero(-0.0);
  const Value positive_zero(0.0);
  EXPECT_EQ(negative_zero, positive_zero);
  Value decoded;
  decoded.DecodeMemcomparableFormat(negative_zero.EncodeMemcomparableFormat());
  EXPECT_EQ(decoded, positive_zero);
}

TEST(ValueExtraTest, VarcharLengthBoundariesRoundTrip) {
  std::vector<Value> sizes;
  sizes.emplace_back("");
  sizes.emplace_back(std::string(1, 'a'));
  sizes.emplace_back(std::string(255, 'b'));
  sizes.emplace_back(std::string(256, 'c'));
  sizes.emplace_back(std::string(65536, 'd'));
  ExpectMemcomparableRoundTrip(sizes);
  ExpectMemcomparableOrder(sizes);
}

TEST(ValueExtraTest, CorruptMemcomparableArrayPresenceAndPaddingRejected) {
  // Found by memcmp_fuzzer on oci-small: an array with presence byte 0x2f
  // followed by a kNull tag (0x00) used to decode as [NULL] and re-encode to a
  // shorter buffer.
  const std::string corrupt_array(
      "\x05\x00\x00\x00\x01\xff\xff\xff\xff\xe2\x05\x00\x2f\x00", 14);
  Value out;
  EXPECT_FALSE(out.TryDecodeMemcomparableFormat(corrupt_array).HasValue());

  // Non-zero padding in a short VARCHAR group must also be rejected.
  const std::string corrupt_varchar(
      "\x02"
      "a\x01\x00\x00\x00\x00\x00\x00\x01",
      10);
  EXPECT_FALSE(out.TryDecodeMemcomparableFormat(corrupt_varchar).HasValue());
}

TEST(ValueExtraTest, DateParseFormatIntervalsAndTimeZones) {
  auto parsed = TryParseDateDays("2024-01-31");
  ASSERT_TRUE(parsed.HasValue());
  auto formatted = TryFormatDateDays(parsed.Value());
  ASSERT_TRUE(formatted.HasValue());
  EXPECT_EQ(formatted.Value(), "2024-01-31");

  auto plus_month = TryAddDateIntervalDays(parsed.Value(), 1, "month");
  ASSERT_TRUE(plus_month.HasValue());
  EXPECT_EQ(FormatDateDays(plus_month.Value()), "2024-02-29");

  auto minus_month = TryAddDateIntervalDays(plus_month.Value(), -13, "months");
  ASSERT_TRUE(minus_month.HasValue());
  EXPECT_EQ(FormatDateDays(minus_month.Value()), "2023-01-29");

  auto plus_days = TryAddDateIntervalDays(parsed.Value(), 5, "days");
  ASSERT_TRUE(plus_days.HasValue());
  EXPECT_EQ(FormatDateDays(plus_days.Value()), "2024-02-05");

  auto plus_weeks = TryAddDateIntervalDays(parsed.Value(), 2, "weeks");
  ASSERT_TRUE(plus_weeks.HasValue());
  EXPECT_EQ(FormatDateDays(plus_weeks.Value()), "2024-02-14");

  auto plus_quarter = TryAddDateIntervalDays(parsed.Value(), 1, "quarter");
  ASSERT_TRUE(plus_quarter.HasValue());
  EXPECT_EQ(FormatDateDays(plus_quarter.Value()), "2024-04-30");

  auto plus_year = TryAddDateIntervalDays(plus_month.Value(), 1, "years");
  ASSERT_TRUE(plus_year.HasValue());
  EXPECT_EQ(FormatDateDays(plus_year.Value()), "2025-02-28");

  EXPECT_EQ(ParseDateDays("2024-1-1"), TryParseDateDays("2024-01-01").Value());
  EXPECT_EQ(AddDateIntervalDays(parsed.Value(), 1, "day"), parsed.Value() + 1);

  EXPECT_FALSE(TryParseDateDays("").HasValue());
  EXPECT_FALSE(TryParseDateDays("0000-01-01").HasValue());
  EXPECT_FALSE(TryParseDateDays("2024-13-01").HasValue());
  EXPECT_FALSE(TryParseDateDays("2024-02-30").HasValue());
  EXPECT_FALSE(TryParseDateDays("2024-01-01xyz").HasValue());
  EXPECT_FALSE(TryParseDateDays("123456-01-01").HasValue());
  EXPECT_FALSE(TryFormatDateDays(kDateMaxDays + 1).HasValue());
  EXPECT_FALSE(TryFormatDateDays(-719528).HasValue());  // year <= 0
  EXPECT_FALSE(TryAddDateIntervalDays(0, 1, "millennia").HasValue());
  EXPECT_FALSE(
      TryAddDateIntervalDays(0, std::numeric_limits<int64_t>::max(), "days")
          .HasValue());
  EXPECT_FALSE(
      TryAddDateIntervalDays(0, std::numeric_limits<int64_t>::max(), "weeks")
          .HasValue());
  EXPECT_FALSE(TryAddDateIntervalDays(0, 40000, "years").HasValue());

  auto tz_utc = TryTimeZoneOffsetAtLocalTime("UTC", 2024, 6, 1, 12, 0, 0);
  ASSERT_TRUE(tz_utc.HasValue());
  EXPECT_EQ(tz_utc.Value(), 0);
  auto tz_plus =
      TryTimeZoneOffsetAtLocalTime("UTC+09:00", 2024, 6, 1, 12, 0, 0);
  ASSERT_TRUE(tz_plus.HasValue());
  EXPECT_EQ(tz_plus.Value(), 9 * 3600);
  auto tz_compact =
      TryTimeZoneOffsetAtLocalTime("GMT-0530", 2024, 6, 1, 12, 0, 0);
  ASSERT_TRUE(tz_compact.HasValue());
  EXPECT_EQ(tz_compact.Value(), -((5 * 3600) + (30 * 60)));
  auto tz_lmt = TryTimeZoneOffsetAtLocalTime("+09:18:59", 1900, 1, 1, 0, 0, 0);
  ASSERT_TRUE(tz_lmt.HasValue());
  EXPECT_EQ(tz_lmt.Value(), (9 * 3600) + (18 * 60) + 59);
  auto tz_iana = TryTimeZoneOffsetAtLocalTime("NZ-CHAT", 2024, 6, 1, 12, 0, 0);
  ASSERT_TRUE(tz_iana.HasValue());
  EXPECT_FALSE(
      TryTimeZoneOffsetAtLocalTime("", 2024, 6, 1, 12, 0, 0).HasValue());
  EXPECT_FALSE(
      TryTimeZoneOffsetAtLocalTime("+14:01", 2024, 6, 1, 12, 0, 0).HasValue());
  EXPECT_FALSE(
      TryTimeZoneOffsetAtLocalTime("No/Such_Zone", 2024, 6, 1, 12, 0, 0)
          .HasValue());

  const std::string saved_tz = GetDefaultTimeZone();
  SetDefaultTimeZone("Asia/Tokyo");
  EXPECT_EQ(GetDefaultTimeZone(), "Asia/Tokyo");
  SetDefaultTimeZone("");
  EXPECT_EQ(GetDefaultTimeZone(), "UTC");
  SetDefaultTimeZone(saved_tz);
}

TEST(ValueExtraTest, TypeMetadataValueTypeLabelsAndFunctionCodec) {
  EXPECT_EQ(Type(TypeTag::kInteger).Size(), sizeof(int32_t));
  EXPECT_EQ(Type(TypeTag::kBigInt).Size(), sizeof(int64_t));
  EXPECT_EQ(Type(TypeTag::kDouble).Size(), sizeof(double));
  EXPECT_EQ(Type(TypeTag::kVarChar).Size(), 0U);
  EXPECT_EQ(Type(TypeTag::kDate).Size(), sizeof(int64_t));
  EXPECT_EQ(Type(TypeTag::kArray).Size(), 0U);
  EXPECT_EQ(Type(TypeTag::kInvalid).Size(), 0U);

  for (const TypeTag tag : {
           TypeTag::kInvalid,         TypeTag::kInteger,
           TypeTag::kBigInt,          TypeTag::kDouble,
           TypeTag::kVarChar,         TypeTag::kDate,
           TypeTag::kArray,           TypeTag::kBinaryExp,
           TypeTag::kColumnValue,     TypeTag::kConstantValue,
           TypeTag::kUnaryExp,        TypeTag::kAggregateExp,
           TypeTag::kCaseExp,         TypeTag::kInExp,
           TypeTag::kFunctionCallExp, TypeTag::kQueryExp,
           TypeTag::kIntervalExp,     TypeTag::kArrayExp,
           TypeTag::kCastExp,         TypeTag::kWindowFunctionExp,
           TypeTag::kLambdaExp,
       }) {
    EXPECT_FALSE(Type(tag).ToString().empty());
  }

  EXPECT_EQ(ValueTypeToString(ValueType::kNull), "(null)");
  EXPECT_EQ(ValueTypeToString(ValueType::kDate), "Date");
  EXPECT_EQ(ValueTypeToString(ValueType::kArray), "Array");
  EXPECT_EQ(ElementSqlTypeName(ValueType::kInt64), "INT64");
  EXPECT_EQ(ElementSqlTypeName(ValueType::kNull), "");
  std::hash<ValueType> vt_hasher;
  EXPECT_NE(vt_hasher(ValueType::kInt64), vt_hasher(ValueType::kDate));

  EXPECT_THROW(Function("bad", -1), std::invalid_argument);
  Function arity_only("f_arity", 2);
  Function typed("f_typed", {Type(TypeTag::kBigInt), Type(TypeTag::kVarChar)},
                 Type(TypeTag::kDouble));
  std::stringstream ss;
  Encoder enc(ss);
  enc << arity_only << typed;
  Decoder dec(ss);
  Function decoded_arity;
  Function decoded_typed;
  dec >> decoded_arity >> decoded_typed;
  EXPECT_FALSE(dec.Failed());

  std::stringstream bad_ss;
  Encoder bad_enc(bad_ss);
  bad_enc << std::string("neg") << std::vector<Type>{} << Type(TypeTag::kBigInt)
          << int64_t{-3};
  Decoder bad_dec(bad_ss);
  Function decoded_bad;
  bad_dec >> decoded_bad;
  EXPECT_TRUE(bad_dec.Failed());
}

TEST(ValueExtraTest, AggregationTypeClassificationAndResultKinds) {
  struct Expected {
    AggregationType agg{};
    bool is_stat{false};
    bool is_two_input_stat{false};
    bool is_sketch{false};
    std::optional<ValueType> canonical_result{};
    bool is_extended{false};
  };
  constexpr std::array<Expected, 47> kTable = {{
      {.agg = AggregationType::kCount,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kInt64,
       .is_extended = false},
      {.agg = AggregationType::kSum,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = std::nullopt,
       .is_extended = false},
      {.agg = AggregationType::kAvg,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = false},
      {.agg = AggregationType::kMin,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = std::nullopt,
       .is_extended = false},
      {.agg = AggregationType::kMax,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = std::nullopt,
       .is_extended = false},
      {.agg = AggregationType::kLogicalAnd,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = std::nullopt,
       .is_extended = false},
      {.agg = AggregationType::kLogicalOr,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = std::nullopt,
       .is_extended = false},
      {.agg = AggregationType::kArrayAgg,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kArray,
       .is_extended = false},
      {.agg = AggregationType::kStringAgg,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kVarChar,
       .is_extended = false},
      {.agg = AggregationType::kCountIf,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kInt64,
       .is_extended = false},
      {.agg = AggregationType::kAnyValue,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = std::nullopt,
       .is_extended = true},
      {.agg = AggregationType::kVarSamp,
       .is_stat = true,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kVarPop,
       .is_stat = true,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kStddevSamp,
       .is_stat = true,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kStddevPop,
       .is_stat = true,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kCovarSamp,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kCovarPop,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kCorr,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kApproxQuantiles,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = true,
       .canonical_result = ValueType::kArray,
       .is_extended = true},
      {.agg = AggregationType::kBitAnd,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = std::nullopt,
       .is_extended = true},
      {.agg = AggregationType::kBitOr,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = std::nullopt,
       .is_extended = true},
      {.agg = AggregationType::kBitXor,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = std::nullopt,
       .is_extended = true},
      {.agg = AggregationType::kArrayConcatAgg,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kArray,
       .is_extended = true},
      {.agg = AggregationType::kElementwiseSum,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kArray,
       .is_extended = true},
      {.agg = AggregationType::kElementwiseAvg,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kArray,
       .is_extended = true},
      {.agg = AggregationType::kApproxTopCount,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = true,
       .canonical_result = ValueType::kArray,
       .is_extended = true},
      {.agg = AggregationType::kApproxTopSum,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = true,
       .canonical_result = ValueType::kArray,
       .is_extended = true},
      {.agg = AggregationType::kHllInit,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = true,
       .canonical_result = ValueType::kVarChar,
       .is_extended = true},
      {.agg = AggregationType::kHllMerge,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = true,
       .canonical_result = ValueType::kInt64,
       .is_extended = true},
      {.agg = AggregationType::kHllMergePartial,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = true,
       .canonical_result = ValueType::kVarChar,
       .is_extended = true},
      {.agg = AggregationType::kKllInitInt64,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = true,
       .canonical_result = ValueType::kVarChar,
       .is_extended = true},
      {.agg = AggregationType::kKllInitUint64,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = true,
       .canonical_result = ValueType::kVarChar,
       .is_extended = true},
      {.agg = AggregationType::kKllInitDouble,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = true,
       .canonical_result = ValueType::kVarChar,
       .is_extended = true},
      {.agg = AggregationType::kKllMergePartial,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = true,
       .canonical_result = ValueType::kVarChar,
       .is_extended = true},
      {.agg = AggregationType::kPercentileCont,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kPercentileDisc,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = std::nullopt,
       .is_extended = true},
      {.agg = AggregationType::kApproxCountDistinct,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = ValueType::kInt64,
       .is_extended = true},
      {.agg = AggregationType::kMode,
       .is_stat = false,
       .is_two_input_stat = false,
       .is_sketch = false,
       .canonical_result = std::nullopt,
       .is_extended = true},
      {.agg = AggregationType::kRegrSlope,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kRegrIntercept,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kRegrCount,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kInt64,
       .is_extended = true},
      {.agg = AggregationType::kRegrR2,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kRegrAvgX,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kRegrAvgY,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kRegrSxx,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kRegrSyy,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
      {.agg = AggregationType::kRegrSxy,
       .is_stat = true,
       .is_two_input_stat = true,
       .is_sketch = false,
       .canonical_result = ValueType::kDouble,
       .is_extended = true},
  }};
  ASSERT_EQ(kTable.size(), static_cast<size_t>(AggregationType::kRegrSxy) + 1);
  for (size_t i = 0; i < kTable.size(); ++i) {
    const auto& row = kTable[i];
    EXPECT_EQ(static_cast<size_t>(row.agg), i);
    EXPECT_FALSE(ToString(row.agg).empty());
    EXPECT_NE(ToString(row.agg), "UNKNOWN");
    std::ostringstream oss;
    oss << row.agg;
    EXPECT_EQ(oss.str(), ToString(row.agg));
    EXPECT_EQ(IsStatisticalAggregate(row.agg), row.is_stat)
        << ToString(row.agg);
    EXPECT_EQ(IsTwoInputStatAggregate(row.agg), row.is_two_input_stat)
        << ToString(row.agg);
    EXPECT_EQ(IsSketchAggregate(row.agg), row.is_sketch) << ToString(row.agg);
    EXPECT_EQ(CanonicalAggregateResultKind(row.agg), row.canonical_result)
        << ToString(row.agg);
    EXPECT_EQ(IsExtendedAggregate(row.agg), row.is_extended)
        << ToString(row.agg);
  }
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  const auto unknown = static_cast<AggregationType>(250);
  EXPECT_EQ(ToString(unknown), "UNKNOWN");
  EXPECT_FALSE(IsStatisticalAggregate(unknown));
  EXPECT_FALSE(IsTwoInputStatAggregate(unknown));
  EXPECT_FALSE(IsSketchAggregate(unknown));
  EXPECT_FALSE(CanonicalAggregateResultKind(unknown).has_value());
}

TEST(ValueExtraTest, BcDateFormatsWithoutLeakingInternalFallback) {
  // 0001-01-01 is -719162; one day earlier is 0001-12-31 BC (-719163).
  const Value bc = Value::DateFromDays(-719163);
  EXPECT_EQ(bc.AsString(), "0001-12-31 BC");
  // TryFormatDateDays keeps its strict positive-year contract.
  EXPECT_FALSE(TryFormatDateDays(-719163).HasValue());
}

TEST(ValueExtraTest, DateMemcomparableAndStreamDecodeRejectOutOfRangeDays) {
  // Memcomparable kDate tag (ValueType::kDate == 4) followed by INT64_MAX
  // (0xFFFFFFFFFFFFFFFF after sign-bit flip).
  std::string bad_memcmp;
  bad_memcmp.push_back(static_cast<char>(ValueType::kDate));
  for (int i = 0; i < 8; ++i) {
    bad_memcmp.push_back(static_cast<char>(0xFF));
  }
  Value out;
  const auto status = out.TryDecodeMemcomparableFormat(bad_memcmp);
  EXPECT_FALSE(status.HasValue());
  EXPECT_EQ(status.GetStatus().GetCode(), StatusCode::kCorrupt);

  // Stream Decoder >> Value must reject out-of-range kDate day counts.
  std::stringstream ss;
  Encoder enc(ss);
  enc << static_cast<uint8_t>(ValueType::kDate) << (kDateMaxDays + 1);
  Decoder dec(ss);
  Value decoded;
  dec >> decoded;
  EXPECT_TRUE(dec.Failed());
}

TEST(ValueExtraTest, ArrayOfStructBareAndTypedElementTypesAreConsistent) {
  const auto make_pair = [](const char* f1, Value v1, const char* f2, Value v2,
                            std::string elem_type) {
    return Value::Array(
        {Value::Struct({{f1, std::move(v1)}, {f2, std::move(v2)}})},
        std::move(elem_type));
  };
  const Value col =
      make_pair("x", Value(), "y", Value(int64_t{2}), "STRUCT<INT64, INT64>");
  const Value named =
      make_pair("x", Value(), "y", Value(int64_t{2}), "STRUCT<x INT64, y INT>");
  const Value alias =
      make_pair("a", Value(), "b", Value(int64_t{2}), "STRUCT<BIGINT, INT64>");
  const Value bare = make_pair("x", Value(), "y", Value(int64_t{2}), "STRUCT");
  const Value bare_renamed =
      make_pair("f1", Value(), "f2", Value(int64_t{2}), "STRUCT");
  const std::vector<Value> equiv = {col, named, alias, bare, bare_renamed};
  const std::hash<Value> hasher;

  for (const Value& a : equiv) {
    for (const Value& b : equiv) {
      EXPECT_EQ(a, b);
      EXPECT_FALSE(a != b);
      EXPECT_EQ(hasher(a), hasher(b));
      EXPECT_EQ(CompareForOrderBy(a, b), 0);
      EXPECT_FALSE(a.TryLess(b).Value());
      EXPECT_FALSE(a.TryGreater(b).Value());
      EXPECT_EQ(CompareWithCollation(a, b), 0);
      EXPECT_TRUE(EqualUnderCollation(a, b));
      EXPECT_EQ(
          Value::Array({}, a.ArrayElementSqlType()).EncodeMemcomparableFormat(),
          Value::Array({}, b.ArrayElementSqlType())
              .EncodeMemcomparableFormat());
    }
  }
  EXPECT_EQ(col.EncodeMemcomparableFormat(), bare.EncodeMemcomparableFormat());
  EXPECT_EQ(named.ArrayElementSqlType(), "STRUCT<x INT64, y INT>");
  ExpectMemcomparableRoundTrip(equiv);

  std::string raw(named.Size(), '\0');
  named.Serialize(raw.data());
  Value roundtrip;
  ASSERT_EQ(roundtrip.TryDeserialize(raw.data(), ValueType::kArray).GetStatus(),
            Status::kSuccess);
  EXPECT_EQ(roundtrip.ArrayElementSqlType(), "STRUCT<x INT64, y INT>");

  const Value nested_typed = Value::Array({col}, "ARRAY<STRUCT<INT64, INT64>>");
  const Value nested_bare = Value::Array({bare}, "ARRAY<STRUCT>");
  EXPECT_EQ(nested_typed, nested_bare);
  EXPECT_EQ(hasher(nested_typed), hasher(nested_bare));
  EXPECT_EQ(CompareForOrderBy(nested_typed, nested_bare), 0);
  EXPECT_EQ(nested_typed.EncodeMemcomparableFormat(),
            nested_bare.EncodeMemcomparableFormat());

  const Value nan(std::numeric_limits<double>::quiet_NaN());
  const Value nan_typed =
      make_pair("f", nan, "x", Value(), "STRUCT<f FLOAT64, x INT64>");
  const Value nan_bare = make_pair("f", nan, "x", Value(), "STRUCT");
  EXPECT_EQ(nan_typed, nan_bare);
  EXPECT_EQ(hasher(nan_typed), hasher(nan_bare));
  EXPECT_EQ(CompareForOrderBy(nan_typed, nan_bare), 0);
  EXPECT_EQ(nan_typed.EncodeMemcomparableFormat(),
            nan_bare.EncodeMemcomparableFormat());

  const Value neg0_typed =
      make_pair("f", Value(-0.0), "x", Value(), "STRUCT<DOUBLE, INT64>");
  const Value pos0_bare = make_pair("f", Value(0.0), "x", Value(), "STRUCT");
  EXPECT_EQ(neg0_typed, pos0_bare);
  EXPECT_EQ(hasher(neg0_typed), hasher(pos0_bare));
  EXPECT_EQ(CompareForOrderBy(neg0_typed, pos0_bare), 0);
  EXPECT_TRUE(EqualUnderCollation(neg0_typed, pos0_bare));

  const Value arity1_null =
      Value::Array({Value::Struct({{"x", Value()}})}, "STRUCT<INT64>");
  const Value arity1_int = Value::Array(
      {Value::Struct({{"x", Value(int64_t{1})}})}, "STRUCT<INT64>");
  const Value arity1_str =
      Value::Array({Value::Struct({{"x", Value("a")}})}, "STRUCT<STRING>");
  EXPECT_NE(arity1_null, col);
  EXPECT_LT(CompareForOrderBy(arity1_null, col), 0);
  EXPECT_TRUE(arity1_null.TryLess(col).Value());
  EXPECT_NE(arity1_int, arity1_str);
  EXPECT_LT(CompareForOrderBy(arity1_int, arity1_str), 0);
  EXPECT_FALSE(arity1_int.TryLess(arity1_str).HasValue());

  const Value empty_s_int = Value::Array({}, "STRUCT<INT64>");
  const Value empty_s_str = Value::Array({}, "STRUCT<STRING>");
  const Value empty_s_pair = Value::Array({}, "STRUCT<INT64, INT64>");
  const Value empty_s_bare = Value::Array({}, "STRUCT");
  const Value empty_i64 = Value::Array({}, "INT64");
  const Value empty_arr_s = Value::Array({}, "ARRAY<STRUCT<INT64>>");
  EXPECT_EQ(empty_s_int, empty_s_bare);
  EXPECT_EQ(empty_s_int, empty_s_str);
  EXPECT_EQ(empty_s_int, empty_s_pair);
  EXPECT_EQ(hasher(empty_s_int), hasher(empty_s_str));
  EXPECT_EQ(empty_s_int.EncodeMemcomparableFormat(),
            empty_s_bare.EncodeMemcomparableFormat());
  EXPECT_NE(empty_s_int, empty_i64);
  EXPECT_NE(empty_s_int, empty_arr_s);
  EXPECT_NE(empty_i64, empty_arr_s);

  const Value ci_lo = Value("a").WithCollation(2);
  const Value ci_hi = Value("A").WithCollation(2);
  const Value bin_hi = Value("A").WithCollation(1);
  const Value ci_typed =
      make_pair("x", Value(), "c", ci_lo, "STRUCT<INT64, STRING>");
  const Value ci_bare = make_pair("x", Value(), "c", ci_hi, "STRUCT");
  const Value bin_bare = make_pair("x", Value(), "c", bin_hi, "STRUCT");
  EXPECT_TRUE(EqualUnderCollation(ci_typed, ci_bare));
  EXPECT_EQ(CompareWithCollation(ci_typed, ci_bare), 0);
  EXPECT_FALSE(EqualUnderCollation(ci_typed, bin_bare));
  EXPECT_EQ(ci_typed.TryLess(bin_bare).GetStatus().GetCode(),
            StatusCode::kInvalidArgument);
  SortKeyOrder order{true};
  EXPECT_EQ(order.Observe(ci_typed), Status::kSuccess);
  EXPECT_EQ(order.Observe(ci_bare), Status::kSuccess);
  EXPECT_EQ(order.Observe(bin_bare).GetCode(), StatusCode::kInvalidArgument);

  const std::vector<Value> domain = {
      empty_arr_s,  empty_i64,  empty_s_int, empty_s_bare, empty_s_str,
      arity1_null,  col,        bare,        bare_renamed, arity1_int,
      arity1_str,   nan_typed,  nan_bare,    neg0_typed,   pos0_bare,
      nested_typed, nested_bare};
  for (size_t i = 0; i < domain.size(); ++i) {
    EXPECT_EQ(CompareForOrderBy(domain[i], domain[i]), 0);
    for (size_t j = 0; j < domain.size(); ++j) {
      const int cij = CompareForOrderBy(domain[i], domain[j]);
      EXPECT_EQ(cij, -CompareForOrderBy(domain[j], domain[i]));
      EXPECT_EQ(cij == 0, domain[i] == domain[j]);
      for (size_t k = 0; k < domain.size(); ++k) {
        const int cjk = CompareForOrderBy(domain[j], domain[k]);
        const int cik = CompareForOrderBy(domain[i], domain[k]);
        if (cij <= 0 && cjk <= 0) {
          EXPECT_LE(cik, 0);
        }
        if (cij < 0 && cjk <= 0) {
          EXPECT_LT(cik, 0);
        }
        if (cij <= 0 && cjk < 0) {
          EXPECT_LT(cik, 0);
        }
      }
    }
  }
}

}  // namespace tinylamb
