/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Unit tests for the shared strict-JSON validator and renderer
// (expression/json_text.hpp). PARSE_JSON / TO_JSON route through the same
// code from both evaluators, so the acceptance boundary is pinned here at
// the byte level: whatever a test rejects here must never reach an
// evaluator-specific opinion.

#include "expression/json_text.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <limits>
#include <string>

#include "type/vector.hpp"

namespace tinylamb {

namespace {

bool Valid(std::string_view text) { return json_text::IsValid(text); }

}  // namespace

TEST(JsonTextValidator, AcceptsTheCoreGrammar) {
  EXPECT_TRUE(Valid("{}"));
  EXPECT_TRUE(Valid("[]"));
  EXPECT_TRUE(Valid("0"));
  EXPECT_TRUE(Valid("-0"));
  EXPECT_TRUE(Valid("42"));
  EXPECT_TRUE(Valid("-1.25e-3"));
  EXPECT_TRUE(Valid("1E+2"));
  EXPECT_TRUE(Valid("\"text\""));
  EXPECT_TRUE(Valid("true"));
  EXPECT_TRUE(Valid("false"));
  EXPECT_TRUE(Valid("null"));
  // Nesting, whitespace and every escape letter.
  EXPECT_TRUE(Valid(" { \"a\" : [ 1 , 2 , { \"b\" : null } ] } "));
  EXPECT_TRUE(Valid("\"\\\"\\\\\\/\\b\\f\\n\\r\\t\""));
  EXPECT_TRUE(Valid("\"\\u0041\\u00e9\\ufffd\""));
  EXPECT_TRUE(Valid("\"\\uD83D\\uDE00\""));  // Valid surrogate pair.
}

TEST(JsonTextValidator, RejectsMalformedNumbers) {
  EXPECT_FALSE(Valid("+1"));
  EXPECT_FALSE(Valid("01"));
  EXPECT_FALSE(Valid("-"));
  EXPECT_FALSE(Valid(".5"));
  EXPECT_FALSE(Valid("1."));
  EXPECT_FALSE(Valid("1e"));
  EXPECT_FALSE(Valid("1e+"));
  EXPECT_FALSE(Valid("1.2.3"));
  EXPECT_FALSE(Valid("0x10"));
  EXPECT_FALSE(Valid("Infinity"));
  EXPECT_FALSE(Valid("NaN"));
  EXPECT_FALSE(Valid("--1"));
}

TEST(JsonTextValidator, RejectsMalformedContainers) {
  EXPECT_FALSE(Valid("{"));
  EXPECT_FALSE(Valid("["));
  EXPECT_FALSE(Valid("{]"));
  EXPECT_FALSE(Valid("[}"));
  EXPECT_FALSE(Valid("{,}"));
  EXPECT_FALSE(Valid("[,]"));
  EXPECT_FALSE(Valid("{\"a\" 1}"));    // Missing colon.
  EXPECT_FALSE(Valid("{a: 1}"));       // Unquoted key.
  EXPECT_FALSE(Valid("{\"a\": 1,}"));  // Trailing comma.
  EXPECT_FALSE(Valid("[1, ]"));        // Trailing comma.
  EXPECT_FALSE(Valid("{\"a\": }"));    // Missing value.
  EXPECT_FALSE(Valid(""));             // Empty input.
  EXPECT_FALSE(Valid("   "));          // Whitespace only.
}

TEST(JsonTextValidator, RejectsTrailingGarbage) {
  EXPECT_FALSE(Valid("{} {}"));
  EXPECT_FALSE(Valid("1 2"));
  EXPECT_FALSE(Valid("true x"));
  EXPECT_FALSE(Valid("\"a\" \"b\""));
}

TEST(JsonTextValidator, RejectsMalformedStrings) {
  EXPECT_FALSE(Valid("\"unterminated"));
  EXPECT_FALSE(Valid("\"bad\\escape\""));
  EXPECT_FALSE(Valid("\"\\u12\""));           // Short escape.
  EXPECT_FALSE(Valid("\"\\uzzzz\""));         // Non-hex.
  EXPECT_FALSE(Valid("\"\\uD800\""));         // Lone high surrogate.
  EXPECT_FALSE(Valid("\"\\uDC00\""));         // Lone low surrogate.
  EXPECT_FALSE(Valid("\"\\uD800\\u0041\""));  // High not followed by low.
  EXPECT_FALSE(Valid("\"\\uD800\\uD800\""));  // High followed by high.
  EXPECT_FALSE(Valid("\"\\uDBFF\\uDBFF\""));  // High followed by high.
  EXPECT_FALSE(Valid("\"ab\ncd\""));          // Raw newline.
  EXPECT_FALSE(Valid("\"\\\""));              // Escaped quote, no close.
}

TEST(JsonTextValidator, AcceptsControlFreeHighBytes) {
  // UTF-8 text above 0x7F is passed through verbatim.
  EXPECT_TRUE(Valid("\"日本語\""));
  EXPECT_TRUE(Valid("\"\x7f\""));  // DEL is a legal raw code point.
}

TEST(JsonTextValidator, BoundsNestingDepth) {
  // The validator runs on untrusted PARSE_JSON arguments; an unbounded
  // descent would crash the process instead of reporting invalid input.
  // 255 levels stay valid, and the depth cap (256) is rejected.
  std::string deep_ok;
  deep_ok.reserve(255);
  for (int i = 0; i < 255; ++i) {
    deep_ok += "[";
  }
  std::string close_ok(255, ']');
  EXPECT_TRUE(Valid(deep_ok + "1" + close_ok));

  std::string deep_rejected;
  deep_rejected.reserve(257);
  for (int i = 0; i < 257; ++i) {
    deep_rejected += "[";
  }
  std::string close_rejected(257, ']');
  EXPECT_FALSE(Valid(deep_rejected + "1" + close_rejected));
}

TEST(JsonTextStringRenderer, EscapesControlAndQuotes) {
  EXPECT_EQ(json_text::EncodeJsonString("plain"), "\"plain\"");
  EXPECT_EQ(json_text::EncodeJsonString("a\"b"), "\"a\\\"b\"");
  EXPECT_EQ(json_text::EncodeJsonString("a\\b"), "\"a\\\\b\"");
  EXPECT_EQ(json_text::EncodeJsonString("a\nb"), "\"a\\nb\"");
  EXPECT_EQ(json_text::EncodeJsonString("a\tb"), "\"a\\tb\"");
  EXPECT_EQ(json_text::EncodeJsonString(std::string("\x01\x1f")),
            "\"\\u0001\\u001f\"");
  EXPECT_EQ(json_text::EncodeJsonString(std::string("\0\x0e\x10\x1e", 4)),
            "\"\\u0000\\u000e\\u0010\\u001e\"");
}

TEST(JsonTextRenderer, RendersValuesAndArrays) {
  EXPECT_EQ(json_text::ToJsonText(Value(int64_t{42})), "42");
  EXPECT_EQ(json_text::ToJsonText(Value(1.5)), "1.5");
  EXPECT_EQ(json_text::ToJsonText(Value(std::string("hi"))), "\"hi\"");
  const Value array =
      Value::Array({Value(int64_t{1}), Value(std::string("a"))}, "INT64");
  EXPECT_EQ(json_text::ToJsonText(array), "[1,\"a\"]");
  // Plain STRING values are always JSON-quoted, even when they look like JSON;
  // values tagged WithJson() pass through verbatim.
  EXPECT_EQ(json_text::ToJsonText(Value(std::string("{\"a\":1}"))),
            "\"{\\\"a\\\":1}\"");
  EXPECT_EQ(json_text::ToJsonText(Value(std::string("{\"a\":1}")).WithJson()),
            "{\"a\":1}");
}

TEST(JsonTextRenderer, RendersUnsignedMagnitudeWithoutWrapping) {
  const uint64_t above_int64 = uint64_t{1} << 63U;
  Value unsigned_value = Value(static_cast<int64_t>(above_int64));
  unsigned_value.SetUnsigned();
  EXPECT_EQ(json_text::ToJsonText(unsigned_value), "9223372036854775808");
}

TEST(JsonTextRenderer, StringifiesWideIntegersWhenRequested) {
  constexpr int64_t kMaxSafe = int64_t{1} << 53;
  constexpr int64_t kMinSafe = -kMaxSafe;
  Value unsigned_wide = Value(static_cast<int64_t>(uint64_t{1} << 63U));
  unsigned_wide.SetUnsigned();
  const Value wide_struct =
      Value::Struct({{"wide", Value(kMaxSafe + 1)}, {"safe", Value(kMaxSafe)}});
  const Value wide_array =
      Value::Array({Value(kMinSafe - 1), Value(kMinSafe)}, "INT64");

  const auto max_safe = json_text::TryToJsonText(Value(kMaxSafe), true);
  const auto min_safe = json_text::TryToJsonText(Value(kMinSafe), true);
  const auto above_safe = json_text::TryToJsonText(Value(kMaxSafe + 1), true);
  const auto below_safe = json_text::TryToJsonText(Value(kMinSafe - 1), true);
  const auto u_wide = json_text::TryToJsonText(unsigned_wide, true);
  const auto s_wide = json_text::TryToJsonText(wide_struct, true);
  const auto a_wide = json_text::TryToJsonText(wide_array, true);

  ASSERT_TRUE(max_safe.HasValue());
  ASSERT_TRUE(min_safe.HasValue());
  ASSERT_TRUE(above_safe.HasValue());
  ASSERT_TRUE(below_safe.HasValue());
  ASSERT_TRUE(u_wide.HasValue());
  ASSERT_TRUE(s_wide.HasValue());
  ASSERT_TRUE(a_wide.HasValue());
  EXPECT_EQ(max_safe.Value(), "9007199254740992");
  EXPECT_EQ(min_safe.Value(), "-9007199254740992");
  EXPECT_EQ(above_safe.Value(), "\"9007199254740993\"");
  EXPECT_EQ(below_safe.Value(), "\"-9007199254740993\"");
  EXPECT_EQ(u_wide.Value(), "\"9223372036854775808\"");
  EXPECT_EQ(s_wide.Value(),
            "{\"wide\":\"9007199254740993\",\"safe\":9007199254740992}");
  EXPECT_EQ(a_wide.Value(), "[\"-9007199254740993\",-9007199254740992]");
}

TEST(JsonTextRenderer, BytesRendersAsBase64AndInvalidUtf8StringErrors) {
  // GoogleSQL TO_JSON(BYTES) uses RFC 4648 Base64.
  auto google_res = json_text::TryToJsonText(Value::Bytes("Google"));
  ASSERT_TRUE(google_res.HasValue());
  EXPECT_EQ(google_res.Value(), "\"R29vZ2xl\"");

  auto ff_res = json_text::TryToJsonText(Value::Bytes(std::string("\xff", 1)));
  ASSERT_TRUE(ff_res.HasValue());
  EXPECT_EQ(ff_res.Value(), "\"/w==\"");

  // Fast path (no JSON escapes) and slow path (with quote/newline/NUL) must
  // both reject invalid UTF-8 in STRING values identically.
  const std::string bad_fast("\xff", 1);
  const std::string bad_slow("a\"b\n\x00\xff", 6);
  EXPECT_FALSE(json_text::TryEncodeJsonString(bad_fast).has_value());
  EXPECT_FALSE(json_text::TryEncodeJsonString(bad_slow).has_value());
  EXPECT_FALSE(
      json_text::TryToJsonText(Value(std::string(bad_fast))).HasValue());
  EXPECT_FALSE(
      json_text::TryToJsonText(Value(std::string(bad_slow))).HasValue());
  EXPECT_FALSE(json_text::IsValid("\"\xff\""));
  EXPECT_FALSE(json_text::DecodeJsonString("\"\xff\"").has_value());
}

TEST(JsonTextRenderer, RendersBoolArraysAndRejectsNonFiniteDoublesWhenStrict) {
  const Value bool_array =
      Value::Array({Value(int64_t{1}), Value(int64_t{0}), Value()}, "BOOL");
  const Value tagged_true = Value(int64_t{1}).WithCollation(4);
  const Value tagged_false = Value(int64_t{0}).WithCollation(4);
  const Value nan_val(std::numeric_limits<double>::quiet_NaN());
  const Value pos_inf(std::numeric_limits<double>::infinity());
  const Value neg_inf(-std::numeric_limits<double>::infinity());
  const Value arr_with_inf = Value::Array({Value(1.0), pos_inf}, "DOUBLE");

  auto arr_json = json_text::TryToJsonText(bool_array);
  auto true_json = json_text::TryToJsonText(tagged_true);
  auto false_json = json_text::TryToJsonText(tagged_false);
  auto strict_nan = json_text::TryToJsonText(nan_val, false, true);
  auto strict_pos_inf = json_text::TryToJsonText(pos_inf, false, true);
  auto strict_neg_inf = json_text::TryToJsonText(neg_inf, false, true);
  auto strict_arr_inf = json_text::TryToJsonText(arr_with_inf, false, true);
  auto neg_zero = json_text::TryToJsonText(Value(-0.0), false, true);

  ASSERT_TRUE(arr_json.HasValue());
  EXPECT_EQ(arr_json.Value(), "[true,false,null]");
  ASSERT_TRUE(true_json.HasValue());
  EXPECT_EQ(true_json.Value(), "true");
  ASSERT_TRUE(false_json.HasValue());
  EXPECT_EQ(false_json.Value(), "false");
  EXPECT_FALSE(strict_nan.HasValue());
  EXPECT_FALSE(strict_pos_inf.HasValue());
  EXPECT_FALSE(strict_neg_inf.HasValue());
  EXPECT_FALSE(strict_arr_inf.HasValue());
  ASSERT_TRUE(neg_zero.HasValue());
  EXPECT_EQ(neg_zero.Value(), "0");
}

TEST(JsonTextRenderer, FormatsVectorUsingFormatVectorText) {
  std::string payload;
  ASSERT_EQ(EncodeVectorPayload(std::array<float, 2>{1.5F, -2.0F}, &payload),
            Status::kSuccess);
  const Value vec = Value::VectorFromPayload(payload);

  auto rendered =
      json_text::TryToJsonText(vec, /*stringify_wide_numbers=*/true);

  ASSERT_TRUE(rendered.HasValue());
  EXPECT_EQ(rendered.Value(), "\"[1.5,-2]\"");
}

TEST(JsonTextRenderer, FormatsNativeTemporalTypesPerGoogleSql) {
  const Value ts = Value::Timestamp({.seconds = 1388534401, .nanos = 0});
  const Value ts_frac =
      Value::Timestamp({.seconds = 1584878429, .nanos = 123456780});
  const Value dt = Value::Datetime({.seconds = 1704164645, .nanos = 0});
  const Value dt_ms =
      Value::Datetime({.seconds = 1704164645, .nanos = 500000000});
  const Value tm = Value::TimeFromNanos(((3 * 3600LL) + (4 * 60LL) + 5) *
                                        int64_t{kNanosPerSecond});
  const Value iv_zero = Value::Interval(IntervalValue{});
  const Value iv_month = Value::Interval(IntervalValue{.months = 1});
  const Value iv_full = Value::Interval(IntervalValue{
      .months = 14,
      .days = 3,
      .nanos = (((4 * 3600LL) + (5 * 60LL) + 6) * int64_t{kNanosPerSecond}) +
               500000000LL});
  const Value iv_neg_sub =
      Value::Interval(IntervalValue{.nanos = -250000000LL});
  const Value iv_min = Value::Interval(
      IntervalValue{.months = std::numeric_limits<int64_t>::min(),
                    .days = std::numeric_limits<int64_t>::min(),
                    .nanos = std::numeric_limits<int64_t>::min()});

  const auto ts_j = json_text::TryToJsonText(ts);
  const auto ts_frac_j = json_text::TryToJsonText(ts_frac);
  const auto dt_j = json_text::TryToJsonText(dt);
  const auto dt_ms_j = json_text::TryToJsonText(dt_ms);
  const auto tm_j = json_text::TryToJsonText(tm);
  const auto iv_zero_j = json_text::TryToJsonText(iv_zero);
  const auto iv_month_j = json_text::TryToJsonText(iv_month);
  const auto iv_full_j = json_text::TryToJsonText(iv_full);
  const auto iv_neg_sub_j = json_text::TryToJsonText(iv_neg_sub);
  const auto iv_min_j = json_text::TryToJsonText(iv_min);

  ASSERT_TRUE(ts_j.HasValue());
  EXPECT_EQ(ts_j.Value(), "\"2014-01-01T00:00:01Z\"");
  ASSERT_TRUE(ts_frac_j.HasValue());
  EXPECT_EQ(ts_frac_j.Value(), "\"2020-03-22T12:00:29.123456780Z\"");
  ASSERT_TRUE(dt_j.HasValue());
  EXPECT_EQ(dt_j.Value(), "\"2024-01-02T03:04:05\"");
  ASSERT_TRUE(dt_ms_j.HasValue());
  EXPECT_EQ(dt_ms_j.Value(), "\"2024-01-02T03:04:05.500\"");
  ASSERT_TRUE(tm_j.HasValue());
  EXPECT_EQ(tm_j.Value(), "\"03:04:05\"");
  ASSERT_TRUE(iv_zero_j.HasValue());
  EXPECT_EQ(iv_zero_j.Value(), "\"PT0S\"");
  ASSERT_TRUE(iv_month_j.HasValue());
  EXPECT_EQ(iv_month_j.Value(), "\"P1M\"");
  ASSERT_TRUE(iv_full_j.HasValue());
  EXPECT_EQ(iv_full_j.Value(), "\"P1Y2M3DT4H5M6.5S\"");
  ASSERT_TRUE(iv_neg_sub_j.HasValue());
  EXPECT_EQ(iv_neg_sub_j.Value(), "\"PT-0.25S\"");
  ASSERT_TRUE(iv_min_j.HasValue());
  EXPECT_TRUE(json_text::IsValid(iv_min_j.Value()));
}

}  // namespace tinylamb
