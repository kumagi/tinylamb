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

#include "schema.hpp"

#include <sys/types.h>

#include <cstdint>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_set>

#include "column_name.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/log_message.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "constraint.hpp"
#include "gtest/gtest.h"
#include "value.hpp"

namespace tinylamb {

TEST(SchemaAuditTest, RenamePreservesKeyVersionAndLayout) {
  const Schema original(
      "old", {Column("v", ValueType::kInt64), Column("key", ValueType::kInt64)},
      1, 19);
  const Schema renamed = original.WithName("new");
  EXPECT_EQ(renamed.KeyColumnIndex(), 1);
  EXPECT_EQ(renamed.SchemaVersion(), 19);
  EXPECT_EQ(renamed.AllFixedWidthCells(), original.AllFixedWidthCells());
  EXPECT_NE(renamed.LookupIdentity(), original.LookupIdentity());
  EXPECT_EQ(renamed.GetColumn(1).Name(), ColumnName("new", "key"));
  EXPECT_EQ(original.GetColumn(1).Name(), ColumnName("old", "key"));
}

TEST(SchemaTest, Constructor_WithValidColumns_InitializesCorrectly) {
  Schema s("sample", {Column(ColumnName("c1"), ValueType::kInt64,
                             Constraint(Constraint::kPrimaryKey)),
                      Column(ColumnName("c2"), ValueType::kDouble)});
  Schema t("next_schema", {Column(ColumnName("c1"), ValueType::kInt64,
                                  Constraint(Constraint::kPrimaryKey)),
                           Column(ColumnName("c2"), ValueType::kDouble),
                           Column(ColumnName("c3"), ValueType::kVarChar)});

  EXPECT_EQ(s.ColumnCount(), 2);
  EXPECT_EQ(s.Name(), "sample");
  EXPECT_EQ(t.ColumnCount(), 3);
  EXPECT_EQ(t.Name(), "next_schema");
}

TEST(SchemaTest, LookupIdentity_ChangesForIndependentSchemas) {
  Schema first("first", {Column("a", ValueType::kInt64)});
  Schema second("second", {Column("b", ValueType::kInt64)});
  Schema copy = first;

  EXPECT_NE(first.LookupIdentity(), second.LookupIdentity());
  EXPECT_NE(first.LookupIdentity(), copy.LookupIdentity());
  copy = second;
  EXPECT_NE(copy.LookupIdentity(), first.LookupIdentity());
}

TEST(SchemaTest, LookupIdentityChangesWhenDecodingIntoExistingSchema) {
  Schema schema("t", {Column("a", ValueType::kInt64)});
  const auto previous_identity = schema.LookupIdentity();
  const Schema replacement(
      "t", {Column("b", ValueType::kInt64), Column("a", ValueType::kInt64)});
  std::stringstream stream;
  Encoder encoder(stream);
  encoder << replacement;
  Decoder decoder(stream);
  decoder >> schema;
  ASSERT_FALSE(decoder.Failed());
  EXPECT_EQ(schema, replacement);
  EXPECT_EQ(schema.Offset(ColumnName("a")), 1);
  EXPECT_NE(schema.LookupIdentity(), previous_identity);
}

TEST(SchemaTest, DecodeRejectsUnrepresentableColumnCount) {
  std::stringstream stream;
  Encoder encoder(stream);
  encoder << std::string_view("wide")
          << (static_cast<uint64_t>(Schema::kMaxColumns) + 1);
  Decoder decoder(stream);
  Schema schema;
  decoder >> schema;

  EXPECT_TRUE(decoder.Failed());
  EXPECT_EQ(schema.ColumnCount(), 0U);
}

TEST(SchemaTest, WithName_RenamesSchemaAndQualifiesEveryColumn) {
  Schema s("old",
           {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar)});
  const Schema renamed = s.WithName("new");
  EXPECT_EQ(renamed.Name(), "new");
  ASSERT_EQ(renamed.ColumnCount(), 2U);
  EXPECT_EQ(renamed.GetColumn(0).Name().schema, "new");
  EXPECT_EQ(renamed.GetColumn(0).Name().name, "a");
  EXPECT_EQ(renamed.GetColumn(1).Name().schema, "new");
  // The source schema is untouched.
  EXPECT_EQ(s.Name(), "old");
  EXPECT_EQ(s.GetColumn(0).Name().schema, "old");
}

TEST(SchemaTest, WithRenamedColumn_RenamesOnlyTheTargetOffset) {
  Schema s("t",
           {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar),
            Column("c", ValueType::kDouble)});
  const Schema renamed = s.WithRenamedColumn(1, "renamed");
  ASSERT_EQ(renamed.ColumnCount(), 3U);
  EXPECT_EQ(renamed.GetColumn(1).Name().name, "renamed");
  EXPECT_EQ(renamed.GetColumn(1).Name().schema, "t");
  EXPECT_EQ(renamed.GetColumn(0).Name().name, "a");
  EXPECT_EQ(renamed.GetColumn(2).Name().name, "c");
  // The renamed column resolves, the old name no longer does, and the other
  // columns keep their offsets.
  EXPECT_EQ(renamed.Offset(ColumnName("", "renamed")), 1);
  EXPECT_EQ(renamed.Offset(ColumnName("", "b")), -1);
  EXPECT_EQ(renamed.Offset(ColumnName("", "a")), 0);
  EXPECT_EQ(renamed.Offset(ColumnName("", "c")), 2);
  // An out-of-range offset is a no-op, not a crash.
  const Schema untouched = s.WithRenamedColumn(99, "nope");
  EXPECT_EQ(untouched.GetColumn(0).Name().name, "a");
  EXPECT_EQ(untouched.Offset(ColumnName("", "nope")), -1);
}

TEST(SchemaTest, SerializeDeserialize_DiverseSchemas_PreservesStructure) {
  SerializeDeserializeTest(
      Schema("sample", {Column(ColumnName("c1"), ValueType::kInt64,
                               Constraint(Constraint::kPrimaryKey)),
                        Column(ColumnName("c2"), ValueType::kDouble)}));
  SerializeDeserializeTest(
      Schema("next_schema", {Column(ColumnName("c1"), ValueType::kInt64,
                                    Constraint(Constraint::kPrimaryKey)),
                             Column(ColumnName("c2"), ValueType::kDouble),
                             Column(ColumnName("c3"), ValueType::kVarChar)}));
}

TEST(SchemaTest, StreamOutputListsSchemaNameAndColumns) {
  Schema s("sample", {Column(ColumnName("c1"), ValueType::kInt64,
                             Constraint(Constraint::kPrimaryKey)),
                      Column(ColumnName("c2"), ValueType::kDouble)});
  Schema t("next_schema", {Column(ColumnName("c1"), ValueType::kInt64,
                                  Constraint(Constraint::kPrimaryKey)),
                           Column(ColumnName("c2"), ValueType::kDouble),
                           Column(ColumnName("c3"), ValueType::kVarChar)});

  std::ostringstream sample;
  sample << s;
  EXPECT_TRUE(sample.str().starts_with("sample [ "));
  EXPECT_NE(sample.str().find("c1"), std::string::npos);
  EXPECT_NE(sample.str().find(" | "), std::string::npos);
  EXPECT_NE(sample.str().find("c2"), std::string::npos);

  std::ostringstream next;
  next << t;
  EXPECT_TRUE(next.str().starts_with("next_schema [ "));
  EXPECT_NE(next.str().find("c3"), std::string::npos);
  EXPECT_TRUE(next.str().ends_with(" ]"));
}

TEST(SchemaTest,
     ColumnSet_FromMixedNamedAndUnnamedColumns_CollectsAllColumnNames) {
  Schema s("sample",
           {Column("c1", ValueType::kInt64), Column("c2", ValueType::kDouble),
            Column("", ValueType::kVarChar)});

  const std::unordered_set<ColumnName> set = s.ColumnSet();

  ASSERT_EQ(set.size(), 3);
  ASSERT_NE(set.find(ColumnName("sample", "c1")), set.end());
  ASSERT_NE(set.find(ColumnName("sample", "c2")), set.end());
  ASSERT_NE(set.find(ColumnName("sample", "")), set.end());
}

TEST(SchemaTest,
     Offset_WithQualifiedAndUnqualifiedNames_ReturnsIndexOrMinusOne) {
  Schema s("sample",
           {Column("c1", ValueType::kInt64), Column("c2", ValueType::kDouble),
            Column("c3", ValueType::kVarChar)});

  const ssize_t off_c1 = s.Offset(ColumnName("c1"));
  const ssize_t off_c2 = s.Offset(ColumnName("c2"));
  const ssize_t off_c3 = s.Offset(ColumnName("c3"));
  const ssize_t off_sample_c1 = s.Offset(ColumnName("sample", "c1"));
  const ssize_t off_other_c1 = s.Offset(ColumnName("other", "c1"));
  const ssize_t off_nope = s.Offset(ColumnName("nope"));

  ASSERT_EQ(off_c1, 0);
  ASSERT_EQ(off_c2, 1);
  ASSERT_EQ(off_c3, 2);
  ASSERT_EQ(off_sample_c1, 0);
  ASSERT_EQ(off_other_c1, -1);
  ASSERT_EQ(off_nope, -1);
}

TEST(SchemaTest,
     PlusOperator_ConcatenatingTwoSchemas_MergesColumnsAndClearsName) {
  Schema left("left", {Column("a", ValueType::kInt64)});
  Schema right("right", {Column("b", ValueType::kDouble),
                         Column("c", ValueType::kVarChar)});

  Schema merged = left + right;

  ASSERT_EQ(merged.ColumnCount(), 3);
  ASSERT_EQ(merged.GetColumn(0).Name().name, "a");
  ASSERT_EQ(merged.GetColumn(1).Name().name, "b");
  ASSERT_EQ(merged.GetColumn(2).Name().name, "c");
  ASSERT_EQ(merged.Name(), "");
}

TEST(SchemaTest, StreamOperator_ForPopulatedSchema_RendersNameAndColumns) {
  Schema s("sample",
           {Column("c1", ValueType::kInt64), Column("c2", ValueType::kDouble)});
  std::ostringstream oss;

  oss << s;

  ASSERT_NE(oss.str().find("sample"), std::string::npos);
  ASSERT_NE(oss.str().find("c1"), std::string::npos);
  ASSERT_NE(oss.str().find("c2"), std::string::npos);
}
TEST(SchemaTest, SetNumericParametersNormalizesInvalidPrecisionScale) {
  Column num("n", ValueType::kDouble);
  num.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  num.SetNumericParameters(76, 0);

  std::ostringstream oss;
  Encoder enc(oss);
  enc << num;
  std::istringstream iss(oss.str());
  Decoder dec(iss);
  Column decoded;
  EXPECT_NO_THROW(dec >> decoded);

  EXPECT_FALSE(iss.fail());
  EXPECT_EQ(decoded.NumericPrecision(), 0);
  EXPECT_FALSE(decoded.HasNumericScale());
}

TEST(SchemaTest, StringMaxLengthCountsStrayUtf8ContinuationBytes) {
  Column col("s", ValueType::kVarChar);
  col.SetMaxLength(1);
  Value stray("\x80\x80\x80");

  Status status = col.ValidateAndCoerceValue(&stray);

  EXPECT_NE(status, Status::kSuccess);
}
}  // namespace tinylamb
