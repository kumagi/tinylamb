/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Unit sweep over the proto TEXT-format parser (expression/proto_text.cpp):
// entry scanning, plausibility checks, canonical normalization, scalar
// formatting, field extraction (including has_xxx pseudo fields, repeated
// fields and extensions), presence tests, and dotted-path field mutation.

#include <gtest/gtest.h>

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "common/status_or.hpp"
#include "expression/proto_schema.hpp"
#include "expression/proto_text.hpp"
#include "type/date.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

// Fatal on a parse failure so a single parser regression does not also
// produce a confusing secondary "wrong entry count" failure at the caller.
// ASSERT_TRUE is only legal in a void function, hence the out-parameter.
void ParseOrDie(std::string_view body, std::vector<ProtoTextEntry>* entries) {
  ASSERT_TRUE(ParseProtoTextEntries(body, entries)) << "parse failed: " << body;
}

}  // namespace

TEST(ProtoTextParseTest, ScalarsMessagesAndSeparators) {
  std::vector<ProtoTextEntry> entries;
  ParseOrDie("a: 1 b: \"x\", c: 2.5; d: true", &entries);
  ASSERT_EQ(entries.size(), 4U);
  EXPECT_EQ(entries[0].name, "a");
  EXPECT_FALSE(entries[0].is_message);
  EXPECT_EQ(entries[0].text, "1");
  EXPECT_EQ(entries[1].name, "b");
  EXPECT_EQ(entries[1].text, "\"x\"");
  EXPECT_EQ(entries[2].text, "2.5");
  EXPECT_EQ(entries[3].text, "true");
}

TEST(ProtoTextParseTest, CommentsAndWhitespaceAreSkipped) {
  std::vector<ProtoTextEntry> entries;
  ParseOrDie("# leading comment\n  a: 1,  # trailing\n  b: 2", &entries);
  ASSERT_EQ(entries.size(), 2U);
  EXPECT_EQ(entries[0].name, "a");
  EXPECT_EQ(entries[1].name, "b");
}

TEST(ProtoTextParseTest, ExtensionEntriesKeepBracketedName) {
  std::vector<ProtoTextEntry> entries;
  ParseOrDie("[pkg.ext.field]: 7 a: 1", &entries);
  ASSERT_EQ(entries.size(), 2U);
  EXPECT_EQ(entries[0].name, "[pkg.ext.field]");
  EXPECT_EQ(entries[0].text, "7");
  EXPECT_EQ(entries[1].name, "a");
}

TEST(ProtoTextParseTest, MessageBodiesAcceptBracesAndAngleBrackets) {
  std::vector<ProtoTextEntry> braced;
  ParseOrDie("m { a: 1 b \"x\" } c: 2", &braced);
  ASSERT_EQ(braced.size(), 2U);
  EXPECT_TRUE(braced[0].is_message);
  EXPECT_EQ(braced[0].text, " a: 1 b \"x\" ");
  std::vector<ProtoTextEntry> angled;
  ParseOrDie("m < a: 1 > c: 2", &angled);
  ASSERT_EQ(angled.size(), 2U);
  EXPECT_TRUE(angled[0].is_message);
  EXPECT_EQ(angled[0].text, " a: 1 ");
}

TEST(ProtoTextParseTest, QuotedStringsMayContainBracesAndQuotes) {
  std::vector<ProtoTextEntry> entries;
  ParseOrDie(R"(s: "a } b" t: 'it\'s' u: "{ x: 1 }")", &entries);
  ASSERT_EQ(entries.size(), 3U);
  EXPECT_EQ(entries[0].text, "\"a } b\"");
  EXPECT_EQ(entries[2].text, "\"{ x: 1 }\"");
}

TEST(ProtoTextParseTest, NumericFieldNamesAreReserved) {
  std::vector<ProtoTextEntry> entries;
  ParseOrDie("2: 7 a: 1", &entries);
  ASSERT_EQ(entries.size(), 2U);
  EXPECT_EQ(entries[0].name, "2");
  EXPECT_EQ(entries[0].text, "7");
}

TEST(ProtoTextParseTest, MalformedBodiesAreRejected) {
  const std::vector<std::string> bad = {
      "a:",                 // missing value
      ": 1",                // missing name
      "a: \"unterminated",  // unterminated string
      "m { a: 1",           // unterminated message
      "[ext.field: 1",      // unterminated extension
      "a: 1 @: 2",          // invalid name start
  };
  for (const std::string& body : bad) {
    SCOPED_TRACE(body);
    std::vector<ProtoTextEntry> entries;
    EXPECT_FALSE(ParseProtoTextEntries(body, &entries)) << body;
  }
}

TEST(ProtoTextParseTest, EmptyBodyParsesToNoEntries) {
  for (std::string_view input : {"", "  \n\t "}) {
    SCOPED_TRACE(input);
    std::vector<ProtoTextEntry> entries;
    ASSERT_TRUE(ParseProtoTextEntries(input, &entries));
    EXPECT_TRUE(entries.empty());
  }
}

TEST(ProtoTextPlausibilityTest, LooksLikeProtoTextClassifiesBodies) {
  EXPECT_TRUE(LooksLikeProtoText(""));
  EXPECT_TRUE(LooksLikeProtoText("   "));
  EXPECT_TRUE(LooksLikeProtoText("{ a: 1 }"));
  EXPECT_TRUE(LooksLikeProtoText("a: 1"));
  // Braces around nothing still denote an (empty) message body.
  EXPECT_TRUE(LooksLikeProtoText("{ }"));
  EXPECT_FALSE(LooksLikeProtoText("plain string"));
  EXPECT_FALSE(LooksLikeProtoText("12345"));
}

TEST(ProtoTextNormalizeTest, CanonicalizesSpacingAndOrdersExtensions) {
  const auto normalized = NormalizeProtoText("b: 2 [x.y]: 1 a: 0");
  if (!normalized.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  assert(normalized.has_value());
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(*normalized, "b: 2 a: 0 [x.y]: 1");

  // Normalization preserves field order inside message bodies (only
  // extension entries move after plain fields); it re-nests recursively.
  const auto nested = NormalizeProtoText("m { b: 2 a: 1 }");
  if (!nested.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  assert(nested.has_value());
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(*nested, "m { b: 2 a: 1 }");

  const auto empty = NormalizeProtoText("   ");
  if (!empty.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_EQ(empty.value(), "");  // NOLINT(bugprone-unchecked-optional-access)

  EXPECT_FALSE(NormalizeProtoText("a:").has_value());
}

TEST(ProtoTextFormatTest, TimestampOffsetsAreAppliedBeforeEncodingFields) {
  constexpr int64_t k125Millis = 125'000'000;
  for (const char* text :
       {"1970-01-01T05:30:00.125+0530", "1970-01-01 05:30:00.125+05:30",
        "1970-01-01T05:30:11.125+05:30:11", "1969-12-31T21:00:00.125-03",
        "1970-01-01T00:00:00.125Z"}) {
    const auto nanos = ParseTimestampTextNanos(text);
    if (!nanos.has_value()) {
      ADD_FAILURE() << text;
      return;
    }
    EXPECT_TRUE(nanos.value() == k125Millis) << text;
  }

  const auto updated = TryProtoTextSetField(
      "seconds_default: 5", {"seconds_default"},
      Value("1970-01-01 05:30:00+0530"), "test.TimestampPB");
  ASSERT_TRUE(updated.HasValue()) << updated.GetStatus();
  EXPECT_EQ(updated.Value(), std::optional<std::string>("seconds_default: 0"));

  const auto constructed = TryConstructProtoText(
      "test.TimestampPB",
      {{"millis_default", Value("1970-01-01T02:00:00.125+02")}});
  ASSERT_TRUE(constructed.HasValue()) << constructed.GetStatus();
  EXPECT_NE(constructed.Value().find("millis_default: 125"), std::string::npos);

  for (const char* bad :
       {"1970-01-01T00:00:00+05:30:60", "1970-01-01T00:00:00+0560",
        "1970-01-01T00:00:00Zextra"}) {
    EXPECT_FALSE(ParseTimestampTextNanos(bad).has_value()) << bad;
    EXPECT_EQ(TryProtoTextSetField("seconds_default: 5", {"seconds_default"},
                                   Value(bad), "test.TimestampPB")
                  .GetStatus(),
              Status::kInvalidArgument);
    EXPECT_EQ(TryConstructProtoText("test.TimestampPB",
                                    {{"millis_default", Value(bad)}})
                  .GetStatus(),
              Status::kInvalidArgument);
  }
}

TEST(ProtoTextFormatTest, FormatScalarRendersCanonicalTokens) {
  EXPECT_EQ(FormatProtoTextScalar("true"), "true");
  EXPECT_EQ(FormatProtoTextScalar("false"), "false");
  EXPECT_EQ(FormatProtoTextScalar("  42  "), "42");
  EXPECT_EQ(FormatProtoTextScalar("'hi'"), "\"hi\"");
  EXPECT_EQ(FormatProtoTextScalar("\"a\\nb\""), "\"a\\nb\"");
  EXPECT_EQ(FormatProtoTextScalar(""), "\"\"");
}

TEST(ProtoTextExtractTest, ScalarsMessagesAndRepeatedReads) {
  Value out;
  ASSERT_TRUE(TryProtoTextExtractField("a: 1 b: \"x\"", "a", &out).MoveValue());
  EXPECT_EQ(out, (Value(int64_t{1})));

  ASSERT_TRUE(TryProtoTextExtractField("a: 1 b: \"x\"", "b", &out).MoveValue());
  EXPECT_EQ(out, (Value(std::string("x"))));

  // Repeated occurrences of one scalar field collapse into an array.
  ASSERT_TRUE(
      TryProtoTextExtractField("a: 1 a: 2 a: 3", "a", &out).MoveValue());
  ASSERT_TRUE(out.IsArray());
  EXPECT_EQ(out.ArrayElements().size(), 3U);

  // Message-valued entries project as text with braces; the inner body keeps
  // its original spacing.
  ASSERT_TRUE(
      TryProtoTextExtractField("m { a: 1 } c: 2", "m", &out).MoveValue());
  EXPECT_EQ(out, (Value(std::string("{  a: 1  }"))));

  // Case-insensitive key matching.
  ASSERT_TRUE(TryProtoTextExtractField("aB: 7", "ab", &out).MoveValue());
  EXPECT_EQ(out, (Value(int64_t{7})));
}

TEST(ProtoTextExtractTest, AbsentFieldsUseDefaultsOrNulls) {
  Value out;
  // Unset repeated fields read as empty arrays.
  ASSERT_TRUE(
      TryProtoTextExtractField("a: 1", "repeated_int64_val", &out).MoveValue());
  ASSERT_TRUE(out.IsArray());
  EXPECT_TRUE(out.ArrayElements().empty());

  // Unknown scalar fields without a known format annotation still count as
  // handled reads (true), and an unannotated absent scalar reads as the
  // INT64 zero default (GoogleSQL proto semantics: message-typed reads NULL,
  // scalar reads its type default). Pin the value too so a regression that
  // flips it to NULL cannot pass silently.
  auto absent = TryProtoTextExtractField("a: 1", "no_such_field", &out);
  ASSERT_TRUE(absent.HasValue());
  EXPECT_TRUE(absent.MoveValue());
  EXPECT_EQ(out, (Value(int64_t{0})));
}

TEST(ProtoTextExtractTest, HasPrefixReportsPresence) {
  Value out;
  ASSERT_TRUE(TryProtoTextExtractField("a: 1", "has_a", &out).MoveValue());
  EXPECT_EQ(out, (Value(int64_t{1})));
  ASSERT_TRUE(TryProtoTextExtractField("a: 1", "has_b", &out).MoveValue());
  EXPECT_EQ(out, (Value(int64_t{0})));
  // has_ on a repeated field name is rejected.
  EXPECT_FALSE(TryProtoTextExtractField("repeated_int64_val: 1",
                                        "has_repeated_int64_val", &out)
                   .HasValue());
  EXPECT_FALSE(
      TryProtoTextExtractField("str_value: \"x\"", "has_str_value", &out)
          .HasValue());
  EXPECT_FALSE(TryProtoTextExtractField("foo_array: 1", "has_foo_array", &out)
                   .HasValue());
  EXPECT_FALSE(TryProtoTextExtractField("array_foo: 1", "has_array_foo", &out)
                   .HasValue());
  EXPECT_FALSE(TryProtoTextExtractField("string_int32_map { key: \"a\" }",
                                        "has_string_int32_map", &out)
                   .HasValue());
}

TEST(ProtoTextExtractTest, ExtensionKeysResolveLeafNames) {
  Value out;
  ASSERT_TRUE(
      TryProtoTextExtractField("[p.e.f]: 9", "[p.e.f]", &out).MoveValue());
  EXPECT_EQ(out, (Value(int64_t{9})));
}

TEST(ProtoTextHasFieldTest, PresenceIsCaseInsensitive) {
  EXPECT_TRUE(ProtoTextHasField("alpha: 1", "alpha"));
  EXPECT_TRUE(ProtoTextHasField("ALPHA: 1", "alpha"));
  EXPECT_FALSE(ProtoTextHasField("alpha: 1", "beta"));
  EXPECT_TRUE(ProtoTextHasField("{ alpha: 1 }", "alpha"));
  EXPECT_FALSE(ProtoTextHasField("alpha: 1", ""));
}

TEST(ProtoTextSetFieldTest, UpdatesCreatesAndClears) {
  // Update an existing scalar in place.
  auto updated_or =
      TryProtoTextSetField("a: 1 b: 2", {"b"}, Value(int64_t{9}), "");
  ASSERT_TRUE(updated_or.HasValue()) << updated_or.GetStatus();
  auto updated = updated_or.MoveValue();
  if (!updated.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_EQ(*updated, "a: 1 b: 9");

  // Append a new field at the end.
  auto appended_or = TryProtoTextSetField("a: 1", {"c"}, Value(int64_t{3}), "");
  ASSERT_TRUE(appended_or.HasValue()) << appended_or.GetStatus();
  auto appended = appended_or.MoveValue();
  if (!appended.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_EQ(*appended, "a: 1 c: 3");

  // A NULL clears the field.
  auto cleared_or = TryProtoTextSetField("a: 1 b: 2", {"a"}, Value(), "");
  ASSERT_TRUE(cleared_or.HasValue()) << cleared_or.GetStatus();
  auto cleared = cleared_or.MoveValue();
  if (!cleared.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_EQ(*cleared, "b: 2");

  // Dotted paths reach into nested messages.
  auto nested_or = TryProtoTextSetField("m { inner: 1 }", {"m", "inner"},
                                        Value(int64_t{5}), "");
  ASSERT_TRUE(nested_or.HasValue()) << nested_or.GetStatus();
  auto nested = nested_or.MoveValue();
  if (!nested.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_NE(nested->find("inner: 5"), std::string::npos);
  Value out;
  auto extracted = TryProtoTextExtractField(*nested, "m", &out);
  ASSERT_TRUE(extracted.HasValue()) << extracted.GetStatus();
  EXPECT_TRUE(extracted.Value());
  EXPECT_NE(out.AsString().find("inner: 5"), std::string::npos);

  // Empty path is a no-op.
  auto noop_or = TryProtoTextSetField("a: 1", {}, Value(int64_t{2}), "");
  ASSERT_TRUE(noop_or.HasValue()) << noop_or.GetStatus();
  auto noop = noop_or.MoveValue();
  EXPECT_FALSE(noop.has_value());
}

TEST(ProtoTextSetFieldTest, SetsLeafInEveryRepeatedParent) {
  // The reader visits every parent with the same name, so a dotted SET must
  // rewrite all of them. Returning after the first match used to leave the
  // second `m { inner: ... }` stale.
  auto updated = TryProtoTextSetField("m { inner: 1 } m { inner: 2 }",
                                      {"m", "inner"}, Value(int64_t{9}), "");
  if (!updated.HasValue()) {
    ADD_FAILURE() << updated.GetStatus();
    return;
  }
  const auto& maybe_updated = updated.Value();
  if (!maybe_updated.has_value()) {
    ADD_FAILURE() << "updated proto text is empty";
    return;
  }
  const std::string& text = *maybe_updated;
  const size_t first = text.find("inner: 9");
  ASSERT_NE(first, std::string::npos) << text;
  EXPECT_NE(text.find("inner: 9", first + 1), std::string::npos) << text;
  EXPECT_EQ(text.find("inner: 1"), std::string::npos) << text;
  EXPECT_EQ(text.find("inner: 2"), std::string::npos) << text;
}

TEST(ProtoTextSetFieldTest, AuditMalformedPayloadNeverBecomesReplacement) {
  for (const std::string& text :
       {std::string("garbage$$$"), std::string("a: 1 garbage$$$"),
        std::string("m { garbage$$$ }")}) {
    for (const Value& replacement : {Value(9), Value()}) {
      auto result = TryProtoTextSetField(
          text,
          text.starts_with("m") ? std::vector<std::string>{"m", "a"}
                                : std::vector<std::string>{"a"},
          replacement, "");
      EXPECT_FALSE(result.HasValue()) << text;
      EXPECT_EQ(result.GetStatus(), Status::kInvalidArgument);
    }
  }
  auto empty = TryProtoTextSetField("", {"a"}, Value(9), "");
  ASSERT_TRUE(empty.HasValue());
  EXPECT_EQ(empty.Value(), std::optional<std::string>("a: 9"));
}

TEST(ProtoTextSetFieldTest, OuterBracesAreOptional) {
  auto updated = TryProtoTextSetField("{ a: 1 }", {"a"}, Value(int64_t{4}), "")
                     .MoveValue();
  if (!updated.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  assert(updated.has_value());
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(*updated, "a: 4");
}

TEST(ProtoTextWriteTest, VarCharValuesQuotedEnumMembersStayBare) {
  // The proto TEXT writer must not decide bare-vs-quoted from token spelling
  // alone: a VARCHAR source is a string value.  Bare "true" read back as
  // bool 1, "007" as the number 7, and unquoted non-token text corrupted
  // the payload so the next write failed with malformed proto
  // (tracker #761).
  const std::string base = "int64_key_1: 1 int64_key_2: 2";
  const std::string type = "googlesql_test.KitchenSinkPB";
  for (const std::string& text :
       {std::string("true"), std::string("false"), std::string("007"),
        std::string("5 apples"), std::string("GREEN"), std::string("1.5"),
        std::string("hello world")}) {
    auto updated = TryProtoTextSetField(base, {"string_val"},
                                        Value(std::string(text)), type)
                       .MoveValue();
    if (!updated.has_value()) {
      ADD_FAILURE() << "expected optional value";
      return;
    }
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    EXPECT_NE(updated->find("string_val: \""), std::string::npos) << *updated;
    Value out;
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    ASSERT_TRUE(
        TryProtoTextExtractField(*updated, "string_val", &out).MoveValue())
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access)  // test/fuzzer
        // assumes success
        << *updated;  // NOLINT(bugprone-unchecked-optional-access)
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access)  // test/fuzzer
    // assumes success
    EXPECT_EQ(out, Value(std::string(text)))
        << *updated;  // NOLINT(bugprone-unchecked-optional-access)
    // The rewritten payload stays writable.
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access)  // test/fuzzer
    // assumes success
    auto again = TryProtoTextSetField(
                     *updated, {"int64_key_1"}, Value(int64_t{7}),
                     type)  // NOLINT(bugprone-unchecked-optional-access)
                     .MoveValue();
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access)  // test/fuzzer
    // assumes success
    if (!again.has_value()) {
      ADD_FAILURE() << *updated;
      return;
    }  // NOLINT(bugprone-unchecked-optional-access)
  }

  // Known enum fields carry enum member names, which proto TEXT renders
  // bare.
  auto enum_set = TryProtoTextSetField(base, {"test_enum"},
                                       Value(std::string("TESTENUM1")), type)
                      .MoveValue();
  if (!enum_set.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_NE(enum_set->find("test_enum: TESTENUM1"), std::string::npos);
  Value enum_out;
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  ASSERT_TRUE(
      TryProtoTextExtractField(*enum_set, "test_enum", &enum_out).MoveValue());
  EXPECT_EQ(enum_out, (Value(std::string("TESTENUM1"))));

  // The NEW-constructor path follows the same rule: scalar strings and the
  // repeated str_value channel render quoted even when the spelling is
  // bool-, number- or identifier-shaped.
  auto constructed = TryConstructProtoText(
      "googlesql_test.TestExtraPB",
      {{"str_value",
        Value::Array({Value(std::string("true")), Value(std::string("GREEN")),
                      Value(std::string("007"))},
                     "STRING")}});
  ASSERT_TRUE(constructed.HasValue());
  EXPECT_EQ(constructed.Value(),
            "str_value: \"true\" str_value: \"GREEN\" str_value: \"007\"");
  auto scalar_constructed =
      TryConstructProtoText("googlesql_test.TestExtraPB",
                            {{"int32_val1", Value(std::string("true"))}});
  ASSERT_TRUE(scalar_constructed.HasValue());
  EXPECT_NE(scalar_constructed.Value().find("int32_val1: \"true\""),
            std::string::npos);
}

TEST(ProtoTextExtractFieldTest, DateDecimalConversionReturnsStatusNotThrow) {
  // Decimal-encoded (YYYYMMDD) dates with out-of-range month/day must
  // surface as an InvalidArgument Status across the Status boundary,
  // never as an exception escaping through the throwing ParseDateDays
  // wrapper (bugs2 P731 / tracker #762).
  for (const std::string& bad : {std::string("date_decimal: 20231301"),
                                 std::string("date_decimal: 20230230"),
                                 std::string("date_decimal: 20230099")}) {
    Value out;
    auto result = TryProtoTextExtractField(bad, "date_decimal", &out);
    EXPECT_FALSE(result.HasValue()) << bad;
    EXPECT_EQ(result.GetStatus(), Status::kInvalidArgument);
  }
  // Valid decimal dates still convert to DATE.
  Value out;
  ASSERT_TRUE(
      TryProtoTextExtractField("date_decimal: 20230228", "date_decimal", &out)
          .MoveValue());
  ASSERT_EQ(out.type, ValueType::kDate);
  EXPECT_EQ(out.DateDays(), TryParseDateDays("2023-02-28").MoveValue());
  // Decimal-encoded 0 keeps reading as NULL.
  Value null_out;
  ASSERT_TRUE(
      TryProtoTextExtractField("date_decimal: 0", "date_decimal", &null_out)
          .MoveValue());
  EXPECT_TRUE(null_out.IsNull());
}

TEST(ProtoTextExtractFieldTest, DateDecimalDecodesYearsBefore1000) {
  // A YYYYMMDD decimal is only five to seven digits for years 1..999; the
  // read conversion used to return the raw INT64 for those values, breaking
  // the DATE round-trip through a DATE_DECIMAL-annotated field.
  for (const char* text : {"0999-01-01", "0500-12-31", "0001-01-01"}) {
    const Value original =
        Value::DateFromDays(TryParseDateDays(text).MoveValue());
    const auto serialized =
        TryProtoTextSetField("date_decimal: 0", {"date_decimal"}, original, "");
    if (!serialized.HasValue()) {
      ADD_FAILURE() << serialized.GetStatus();
      return;
    }
    if (!serialized.Value().has_value()) {
      ADD_FAILURE() << "serialized proto text is empty";
      return;
    }
    const std::string& serialized_text = *serialized.Value();
    Value decoded;
    ASSERT_TRUE(
        TryProtoTextExtractField(serialized_text, "date_decimal", &decoded)
            .MoveValue())
        << text << " -> " << serialized_text;
    EXPECT_EQ(decoded.type, ValueType::kDate) << text;
    EXPECT_EQ(decoded, original) << text << " -> " << serialized_text;
  }
}

TEST(ProtoTextSetFieldTest, DateDecimalWritePreservesFiveDigitYears) {
  const Value original =
      Value::DateFromDays(TryParseDateDays("10000-03-15").MoveValue());
  const auto serialized =
      TryProtoTextSetField("date_decimal: 0", {"date_decimal"}, original, "");
  if (!serialized.HasValue()) {
    ADD_FAILURE() << serialized.GetStatus();
    return;
  }
  if (!serialized.Value().has_value()) {
    ADD_FAILURE() << "serialized proto text is empty";
    return;
  }
  const std::string& serialized_text = *serialized.Value();
  EXPECT_EQ(serialized_text, "date_decimal: 100000315");
  Value decoded;
  ASSERT_TRUE(
      TryProtoTextExtractField(serialized_text, "date_decimal", &decoded)
          .MoveValue());
  EXPECT_EQ(decoded, original);

  Value out_of_range(kDateMaxDays + 1);
  out_of_range.type = ValueType::kDate;
  const auto invalid = TryProtoTextSetField("date_decimal: 0", {"date_decimal"},
                                            out_of_range, "");
  EXPECT_EQ(invalid.GetStatus(), StatusCode::kInvalidArgument);
}

TEST(ProtoTextParseTest, WireDecoderRejectsAnIncompleteKnownSubmessage) {
  const std::string type = "googlesql_test.KitchenSinkPB";
  // The first two fields are valid. Field 22 carries a known nested message.
  const std::string complete = "\x08\x01\x10\x02\xb2\x01\x02\x08\x07";
  const auto decoded = DecodeProtoWireBytes(type, complete);
  if (!decoded.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_NE(decoded->find("nested_int64: 7"), std::string::npos);
  const std::string incomplete = "\x08\x01\x10\x02\xb2\x01\x01\x08";
  EXPECT_FALSE(DecodeProtoWireBytes(type, incomplete).has_value());
}

TEST(ProtoTextParseTest, WireDecoderKeepsNegativeAndLargeProto2EnumMembers) {
  const std::string type = "googlesql_test.KitchenSinkEnumPB";
  // Field 1 (required_test_enum), varint. -1 is encoded as the 10-byte
  // two's-complement varint; 2147483647 as FF FF FF FF 07.
  const std::string negative = "\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01";
  const std::string large = "\x08\xff\xff\xff\xff\x07";
  for (const auto& [wire, name] : {std::pair{negative, "TESTENUMNEGATIVE"},
                                   std::pair{large, "TESTENUM2147483647"}}) {
    auto decoded = DecodeProtoWireBytes(type, wire);
    if (!decoded.has_value()) {
      ADD_FAILURE() << "expected optional value";
      return;
    }
    EXPECT_NE(decoded->find(std::string("required_test_enum: ") + name),
              std::string::npos)
        << *decoded;
    EXPECT_EQ(decoded->find("1: "), std::string::npos) << *decoded;
  }
}

// T3665: nested reads must follow the WHOLE path the way the SetField side
// descends; passing only the leaf name looked for a top-level field and
// missed anything inside a message (nested DML could write msg.a.b but the
// matching read never found it).
TEST(ProtoTextParseTest, GetFieldPathDescendsNestedMessages) {
  Value out;
  ASSERT_TRUE(
      TryProtoTextGetFieldPath("outer { val: 7 }", {"outer", "val"}, &out)
          .MoveValue());
  EXPECT_FALSE(out.IsNull());
  EXPECT_EQ(out, Value(int64_t{7}));
  // Repeated leaves merge across every matching parent (a write replaces
  // the leaf in EACH parent, so the read has to see all of them).
  Value merged;
  ASSERT_TRUE(TryProtoTextGetFieldPath(
                  "outer { repeated_num: 1 } outer { repeated_num: 2 }",
                  {"outer", "repeated_num"}, &merged)
                  .MoveValue());
  ASSERT_TRUE(merged.IsArray());
  EXPECT_EQ(merged.ArrayElements().size(), 2U);
  // An absent parent reads like an unset field (empty repeated array).
  Value absent;
  ASSERT_TRUE(
      TryProtoTextGetFieldPath("other: 1", {"outer", "repeated_num"}, &absent)
          .MoveValue());
  ASSERT_TRUE(absent.IsArray());
  EXPECT_TRUE(absent.ArrayElements().empty());
  // Single-segment paths keep the flat reader semantics.
  Value flat;
  ASSERT_TRUE(
      TryProtoTextGetFieldPath("repeated_num: 3", {"repeated_num"}, &flat)
          .MoveValue());
  EXPECT_TRUE(flat.IsArray());
}

TEST(ProtoTextParseTest, CaseInsensitiveSchemaLookupAndRequiredValidation) {
  const std::vector<ProtoFieldSchema>* fields =
      FindProtoMessageFields("GOOGLESQL_TEST.KITCHENSINKPB");
  ASSERT_NE(fields, nullptr);
  EXPECT_FALSE(fields->empty());

  const auto missing_required = TryConstructProtoText(
      "googlesql_test.KitchenSinkPB", {{"string_val", Value("abc")}});
  EXPECT_FALSE(missing_required.HasValue());
  EXPECT_EQ(missing_required.GetStatus(), StatusCode::kInvalidArgument);

  EXPECT_TRUE(IsKnownEnum("testenum"));
  EXPECT_FALSE(EnumIsOpen("TESTENUM"));
  int64_t ordinal = -99;
  EXPECT_TRUE(EnumValueForMember("testenum", "TESTENUM1", &ordinal));
  EXPECT_EQ(ordinal, 1);
  EXPECT_EQ(EnumMemberForValue("testenum", 1),
            std::optional<std::string>("TESTENUM1"));
  EXPECT_EQ(OrdinalForEnumMemberName("TESTENUM1"), std::optional<int64_t>(1));
}

TEST(ProtoTextParseTest, EscapesAbsentTypedDefaultsAndExtensionsCoverBranches) {
  std::vector<ProtoTextEntry> entries;
  ParseOrDie(R"(s: "a\n\t\r\a\b\f\v\\\'\"\x41\xZZ")", &entries);
  ASSERT_EQ(entries.size(), 1U);
  const Value decoded_s = DecodeProtoTextScalarToken(entries[0].text);
  EXPECT_NE(decoded_s.AsStringView().find('A'), std::string::npos);
  EXPECT_NE(decoded_s.AsStringView().find("xZZ"), std::string::npos);

  for (const char* field :
       {"ts_seconds", "ts_millis", "ts_micros", "date_days", "date_decimal",
        "[googlesql_test.repeated_ext]", "[googlesql_test.nested_msg_ext]",
        "[googlesql_test.string_ext]", "[googlesql_test.bool_ext]",
        "[googlesql_test.double_ext]", "[googlesql_test.int32_ext]",
        "optional_string", "optional_bool", "optional_double",
        "optional_nested_message", "test_enum"}) {
    Value val;
    const auto hit = TryProtoTextExtractField("int64_key_1: 1", field, &val);
    EXPECT_TRUE(hit.HasValue()) << field;
  }
}

TEST(ProtoTextParseTest, RepeatedListSyntaxAndOctalUnicodeEscapes) {
  std::vector<ProtoTextEntry> entries;
  ParseOrDie("repeated_int32_val: [1, 2, 3]", &entries);

  ASSERT_EQ(entries.size(), 3U);
  EXPECT_EQ(entries[0].name, "repeated_int32_val");
  EXPECT_EQ(entries[0].text, "1");
  EXPECT_EQ(entries[1].text, "2");
  EXPECT_EQ(entries[2].text, "3");

  std::vector<ProtoTextEntry> empty_entries;
  ASSERT_TRUE(ParseProtoTextEntries("repeated_int32_val: []", &empty_entries));
  EXPECT_TRUE(empty_entries.empty());

  Value octal_val;
  ASSERT_TRUE(TryProtoTextExtractField(R"(int64_val: 1 string_val: "\101\102")",
                                       "string_val", &octal_val)
                  .HasValue());
  EXPECT_EQ(octal_val, Value("AB"));

  Value unicode_val;
  ASSERT_TRUE(
      TryProtoTextExtractField(R"(int64_val: 1 string_val: "\u20ac\U0001F600")",
                               "string_val", &unicode_val)
          .HasValue());
  EXPECT_EQ(unicode_val, Value("\xe2\x82\xac\xf0\x9f\x98\x80"));
}

TEST(ProtoTextParseTest, NativeTimestampReadWriteAndDefaultRoundTrip) {
  const Value pre_epoch =
      Value::Timestamp({.seconds = -1, .nanos = 500'000'000});
  const auto written_ms =
      TryProtoTextSetField("", {"ts_millis"}, pre_epoch, "");
  ASSERT_TRUE(written_ms.HasValue()) << written_ms.GetStatus();
  ASSERT_TRUE(written_ms.Value().has_value());

  Value read_ms;
  const auto hit_ms =
      TryProtoTextExtractField(*written_ms.Value(), "ts_millis", &read_ms);
  ASSERT_TRUE(hit_ms.HasValue()) << hit_ms.GetStatus();
  EXPECT_TRUE(hit_ms.Value());
  EXPECT_EQ(read_ms.type, ValueType::kTimestamp);
  EXPECT_EQ(read_ms, pre_epoch);

  Value read_sec;
  ASSERT_TRUE(
      TryProtoTextExtractField("ts_seconds: 42", "ts_seconds", &read_sec)
          .HasValue());
  EXPECT_EQ(read_sec, Value::Timestamp({.seconds = 42}));

  Value absent_sec;
  ASSERT_TRUE(
      TryProtoTextExtractField("int64_key_1: 1", "ts_seconds", &absent_sec)
          .HasValue());
  EXPECT_EQ(absent_sec, Value::Timestamp({.seconds = 0}));

  Value default_us;
  ASSERT_TRUE(
      TryProtoTextExtractField("int64_key_1: 1", "micros_default", &default_us)
          .HasValue());
  EXPECT_EQ(default_us.type, ValueType::kTimestamp);
  EXPECT_EQ(default_us.AsString(), "2015-03-12 17:49:47.555666+00");
}

}  // namespace tinylamb
