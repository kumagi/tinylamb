/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/data_chunk.hpp"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/range_selection.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/selection.hpp"
#include "executor/selection_vector.hpp"
#include "executor/simd_comparison.hpp"
#include "executor/zone_map.hpp"
#include "expression/binary_expression.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/unary_expression.hpp"
#include "gtest/gtest.h"
#include "table/lstable_bridge.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

TEST(DataChunkTest, EmptyReboundColumnDoesNotAdvertiseCollation) {
  ColumnVector column(ValueType::kNull);
  column.RebindEmptyType(ValueType::kVarChar, false,
                         Collation::kCaseInsensitive);
  EXPECT_EQ(column.ColumnCollation(), Collation::kNone);

  column.Append(Value());
  EXPECT_EQ(column.ColumnCollation(), Collation::kCaseInsensitive);
}

TEST(DataChunkTest, AuditIntervalsRetainDomainAcrossBatchCopies) {
  ColumnVector column(ValueType::kVarChar);
  column.Append(Value("plain"));
  const Value typed = Value("2-0 0 0:0:0").WithInterval();
  column.Append(typed);
  column.Append(Value());
  ColumnVector copied(ValueType::kVarChar);
  copied.AppendRange(column);
  EXPECT_EQ(copied.ValueAt(0), Value("plain"));
  EXPECT_TRUE(copied.ValueAt(1).IsInterval());
  EXPECT_EQ(copied.ValueAt(1), typed);
  EXPECT_TRUE(copied.ValueAt(2).IsNull());
}

TEST(DataChunkTest, CollationSurvivesNullPrefixesAndNullOnlyTransfers) {
  const Value folded = Value("A").WithCollation(2);
  ColumnVector source(ValueType::kVarChar);
  source.Append(folded);
  ColumnVector nulls(ValueType::kVarChar);
  nulls.Append(Value());
  for (int path = 0; path < 4; ++path) {
    SCOPED_TRACE(path);
    ColumnVector column(ValueType::kVarChar);
    // Exercise both a fresh column and reuse after Reset().
    for (int run = 0; run < 2; ++run) {
      column.Append(Value());
      switch (path) {
        case 0:
          column.Append(folded);
          break;
        case 1:
          column.Append(Value("A").WithCollation(2));
          break;
        case 2:
          column.AppendFrom(source, 0);
          break;
        default:
          column.AppendRange(source);
          break;
      }
      column.AppendRange(nulls);
      column.Append(folded);
      EXPECT_EQ(column.ValueAt(1).Collation(), 2);
      EXPECT_EQ(column.ValueAt(3).Collation(), 2);
      EXPECT_TRUE(EqualUnderCollation(column.ValueAt(1), Value("a")));
      column.Reset();
    }
  }
}

TEST(DataChunkTest, TransfersKeepZoneMapsSoundForUnsignedAndCollatedValues) {
  Column key("key", ValueType::kInt64);
  key.SetUnsigned(true);
  const Schema schema("batch", {key, Column("name", ValueType::kVarChar)});
  DataChunk source(schema, 2);
  const Value high = Value(int64_t{-1}).WithUnsigned();
  source.Append(Row({high, Value("Z").WithCollation(2)}));
  source.Append(Row({Value(1).WithUnsigned(), Value("a").WithCollation(2)}));
  for (int path = 0; path < 3; ++path) {
    SCOPED_TRACE(path);
    DataChunk output(schema, 2);
    if (path == 0) {
      output.AppendFrom(source, 0);
      output.AppendFrom(source, 1);
    } else if (path == 1) {
      const std::array<uint32_t, 2> selected = {0, 1};
      output.AppendGather(source, selected.data(), selected.size());
    } else {
      output.AppendRowFromColumns({&source.ColumnAt(0), &source.ColumnAt(1)},
                                  0);
      output.AppendRowFromColumns({&source.ColumnAt(0), &source.ColumnAt(1)},
                                  1);
    }
    EXPECT_TRUE(output.ZoneMapAt(0).MayMatch(BinaryOperation::kEquals, high));
    EXPECT_TRUE(
        output.ZoneMapAt(1).MayMatch(BinaryOperation::kEquals, Value("z")));
  }
}

TEST(DataChunkTest, BinaryZoneCannotPruneACaseInsensitivePredicate) {
  ZoneMap zone;
  zone.Add(Value("Z"));
  zone.Add(Value("a"));
  EXPECT_TRUE(
      zone.MayMatch(BinaryOperation::kEquals, Value("z").WithCollation(2)));
}

TEST(DataChunkTest,
     Append_TypedColumnsAndNulls_StoresCorrectValuesAndPositions) {
  const Schema schema("batch", {Column("id", ValueType::kInt64),
                                Column("name", ValueType::kVarChar),
                                Column("score", ValueType::kDouble)});
  DataChunk chunk(schema, 4);
  chunk.Append(Row({Value(1), Value("one"), Value(1.5)}), RowPosition(7, 2));
  chunk.Append(Row({Value(2), Value(), Value(2.5)}), RowPosition(7, 3));

  ASSERT_EQ(chunk.Size(), 2);
  ASSERT_EQ(chunk.ColumnCount(), 3);
  EXPECT_EQ(chunk.ColumnAt(0).ValueAt(1), Value(2));
  EXPECT_TRUE(chunk.ColumnAt(1).IsNull(1));
  EXPECT_EQ(chunk.ColumnAt(1).NullBitmap()[0] & uint64_t{2}, uint64_t{2});
  EXPECT_EQ(chunk.RowAt(0), Row({Value(1), Value("one"), Value(1.5)}));
  EXPECT_EQ(chunk.PositionAt(1), RowPosition(7, 3));

  chunk.Reset();
  EXPECT_TRUE(chunk.Empty());
  EXPECT_EQ(chunk.ColumnCount(), 3);
}

TEST(DataChunkTest, Append_ZeroColumns_StoresRowCount) {
  DataChunk chunk(std::vector<ValueType>{}, 2);
  chunk.Append(Row(), RowPosition(1, 1));
  chunk.Append(Row(), RowPosition(1, 2));
  EXPECT_EQ(chunk.Size(), 2);
  EXPECT_EQ(chunk.ColumnCount(), 0);
  EXPECT_TRUE(chunk.RowAt(0).values_.empty());
}

TEST(DataChunkTest, Append_FromAnotherChunk_CopiesSelectedRows) {
  DataChunk input(
      std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar});
  input.Append(Row({Value(1), Value("drop")}));
  input.Append(Row({Value(2), Value("keep")}));
  DataChunk output;
  output.AppendFrom(input, 1);
  ASSERT_EQ(output.Size(), 1);
  EXPECT_EQ(output.RowAt(0), Row({Value(2), Value("keep")}));
}

TEST(DataChunkTest, ZoneMap_AfterAppendsAndReset_MaintainsStatistics) {
  DataChunk chunk(std::vector<ValueType>{ValueType::kInt64});
  chunk.Append(Row({Value(9)}));
  chunk.Append(Row({Value()}));
  chunk.Append(Row({Value(2)}));
  chunk.Append(Row({Value(7)}));
  const ZoneMap& zone = chunk.ZoneMapAt(0);
  if (!zone.Minimum() || !zone.Maximum()) {
    GTEST_FAIL() << "failed";
    return;
  }
  EXPECT_EQ(*zone.Minimum(), Value(2));
  EXPECT_EQ(*zone.Maximum(), Value(9));
  EXPECT_EQ(zone.NullCount(), 1U);
  EXPECT_FALSE(zone.MayMatch(BinaryOperation::kGreaterThan, Value(20)));
  EXPECT_TRUE(zone.MayMatch(BinaryOperation::kGreaterThanEquals, Value(9)));

  chunk.Reset();
  EXPECT_FALSE(chunk.ZoneMapAt(0).Minimum());
  EXPECT_EQ(chunk.ZoneMapAt(0).ValueCount(), 0U);
}

TEST(DataChunkTest, Append_MovedRowPreservesValuesAndZoneMaps) {
  DataChunk chunk(
      std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar});
  chunk.Append(Row({Value(7), Value("moved")}), RowPosition(3, 4));
  chunk.Append(Row({Value(3), Value("kept")}), RowPosition(3, 5));
  chunk.Append(Row({Value(), Value()}), RowPosition(3, 6));

  ASSERT_EQ(chunk.Size(), 3U);
  EXPECT_EQ(chunk.RowAt(0), Row({Value(7), Value("moved")}));
  EXPECT_EQ(chunk.PositionAt(2), RowPosition(3, 6));
  const ZoneMap& integers = chunk.ZoneMapAt(0);
  const ZoneMap& strings = chunk.ZoneMapAt(1);
  ASSERT_TRUE(integers.Minimum().has_value());
  ASSERT_TRUE(integers.Maximum().has_value());
  ASSERT_TRUE(integers.Maximum().has_value());
  ASSERT_TRUE(strings.Minimum().has_value());
  ASSERT_TRUE(strings.Maximum().has_value());
  // Plain asserts so the optional-access checker sees the guard too.
  assert(integers.Minimum().has_value());
  assert(integers.Maximum().has_value());
  assert(strings.Minimum().has_value());
  assert(strings.Maximum().has_value());
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(*integers.Minimum(), Value(3));
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(*integers.Maximum(), Value(7));
  EXPECT_EQ(integers.NullCount(), 1U);
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(*strings.Minimum(), Value("kept"));
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(*strings.Maximum(), Value("moved"));
  EXPECT_EQ(strings.NullCount(), 1U);
}

TEST(DataChunkTest, ZoneMap_ArrayValuesCountedOnColumnAppendPath) {
  // PRODUCTION BUG (fixed): UpdateZoneMapFrom (AppendFrom/AppendGather path)
  // skipped kArray entirely, so a batch of array rows had value_count_==0 and
  // MayMatch pruned the whole batch. The row Append path counted them.
  const Schema schema("t", {Column("a", ValueType::kArray)});
  DataChunk src(schema, 4);
  src.Append(Row({Value::Array({Value(1), Value(2)}, "INT64")}));
  src.Append(Row({Value::Array({Value(3)}, "INT64")}));

  DataChunk dst(schema, 4);
  const std::array<uint32_t, 2> sel = {0, 1};
  dst.AppendGather(src, sel.data(), 2);

  const ZoneMap& zone = dst.ZoneMapAt(0);
  EXPECT_EQ(zone.ValueCount(), 2U);
  EXPECT_TRUE(zone.Initialized());
  // With only arrays present, no scalar envelope exists: MayMatch must keep
  // the batch rather than prune it.
  EXPECT_TRUE(zone.MayMatch(BinaryOperation::kEquals, Value(1)));
}

TEST(DataChunkTest, ZoneMap_NaNWithSingleFiniteValueRetainsNotEquals) {
  // Fuzz-found (zone_map_scan_filter_fuzzer): when a zone contains {1.0, NaN},
  // minimum == maximum == 1.0, yet `NaN != 1.0` is TRUE under IEEE-754 /
  // GoogleSQL semantics. MayMatch(kNotEquals, 1.0) must not prune the block.
  ZoneMap zone;
  zone.AddDouble(1.0);
  zone.AddDouble(std::numeric_limits<double>::quiet_NaN());
  EXPECT_TRUE(zone.MayMatch(BinaryOperation::kNotEquals, Value(1.0)));
  EXPECT_TRUE(zone.MayMatch(BinaryOperation::kEquals, Value(1.0)));
  EXPECT_FALSE(zone.MayMatch(BinaryOperation::kGreaterThan, Value(1.0)));
  EXPECT_FALSE(zone.MayMatch(BinaryOperation::kLessThan, Value(1.0)));
}

TEST(DataChunkTest, ZoneMap_NaNDoesNotPoisonEnvelope) {
  // PRODUCTION BUG (fixed): a leading NaN made min/max (NaN, NaN), so
  // MayMatch pruned batches that actually contained matching rows.
  DataChunk chunk(std::vector<ValueType>{ValueType::kDouble});
  chunk.Append(Row({Value(std::numeric_limits<double>::quiet_NaN())}));
  chunk.Append(Row({Value(3.0)}));
  const ZoneMap& zone = chunk.ZoneMapAt(0);
  ASSERT_TRUE(zone.Minimum().has_value());
  // The envelope only covers real numbers; NaN keeps the zone eligible.
  EXPECT_EQ(
      *zone.Minimum(),  // NOLINT(bugprone-unchecked-optional-access) - guarded.
      Value(3.0));
  EXPECT_EQ(
      *zone.Maximum(),  // NOLINT(bugprone-unchecked-optional-access) - guarded.
      Value(3.0));
  EXPECT_TRUE(zone.MayMatch(BinaryOperation::kEquals, Value(3.0)));
  EXPECT_TRUE(zone.MayMatch(BinaryOperation::kLessThan, Value(5.0)));
}

TEST(DataChunkTest, Reset_WithSchema_OverridesInferredNullTypes) {
  DataChunk chunk;
  chunk.Append(Row({Value(), Value("a")}));
  const Schema schema("orders", {Column("carrier", ValueType::kInt64),
                                 Column("name", ValueType::kVarChar)});
  chunk.Reset(schema, 4);
  EXPECT_EQ(chunk.ColumnAt(0).Type(), ValueType::kInt64);
  chunk.Append(Row({Value(), Value("b")}));
  chunk.Append(Row({Value(int64_t{9}), Value("c")}));
  EXPECT_TRUE(chunk.ColumnAt(0).IsNull(0));
  EXPECT_EQ(chunk.ColumnAt(0).ValueAt(1), Value(int64_t{9}));
}

TEST(DataChunkTest, Append_NullThenNonNull_InfersAndPromotesType) {
  DataChunk chunk;
  chunk.Append(Row({Value(), Value("a")}));
  chunk.Append(Row({Value(int64_t{7}), Value("b")}));
  ASSERT_EQ(chunk.Size(), 2);
  EXPECT_TRUE(chunk.ColumnAt(0).IsNull(0));
  EXPECT_EQ(chunk.ColumnAt(0).ValueAt(1), Value(int64_t{7}));
  EXPECT_EQ(chunk.ColumnAt(0).Type(), ValueType::kInt64);
}

TEST(DataChunkTest, Append_TypeMismatch_Aborts) {
  DataChunk chunk(std::vector<ValueType>{ValueType::kInt64});
  // Appending a double into an int64 column aborts (CHECK; migration
  // Phase 6).  Only the aborting append is exercised: the process cannot
  // continue after a CHECK.
  EXPECT_DEATH(chunk.Append(Row({Value(1.5)})), "type mismatch");
}

TEST(DataChunkTest, Append_NullToDoubleColumn_PreservesType) {
  DataChunk chunk(std::vector<ValueType>{ValueType::kDouble});
  chunk.Append(Row({Value()}));
  chunk.Append(Row({Value(2.5)}));
  ASSERT_EQ(chunk.Size(), 2);
  EXPECT_EQ(chunk.ColumnAt(0).Type(), ValueType::kDouble);
  EXPECT_TRUE(chunk.ColumnAt(0).IsNull(0));
  EXPECT_EQ(chunk.ColumnAt(0).ValueAt(0), Value());
  EXPECT_EQ(chunk.ColumnAt(0).ValueAt(1), Value(2.5));
}

TEST(DataChunkTest, Append_NullThenDouble_InfersDoubleType) {
  DataChunk chunk;
  chunk.Append(Row({Value()}));
  chunk.Append(Row({Value(1.5)}));
  ASSERT_EQ(chunk.Size(), 2);
  EXPECT_EQ(chunk.ColumnAt(0).Type(), ValueType::kDouble);
  EXPECT_TRUE(chunk.ColumnAt(0).IsNull(0));
  EXPECT_EQ(chunk.ColumnAt(0).ValueAt(1), Value(1.5));
  EXPECT_EQ(chunk.RowAt(1), Row({Value(1.5)}));
}

TEST(DataChunkTest, HasLayout_DifferentSchemas_ReturnsExpectedBoolean) {
  const Schema schema("t", {Column("id", ValueType::kInt64),
                            Column("name", ValueType::kVarChar)});
  DataChunk chunk(schema);
  EXPECT_TRUE(chunk.HasLayout(schema));
  const Schema other("t2", {Column("id", ValueType::kDouble),
                            Column("name", ValueType::kVarChar)});
  EXPECT_FALSE(chunk.HasLayout(other));
  const Schema wide("t3", {Column("id", ValueType::kInt64)});
  EXPECT_FALSE(chunk.HasLayout(wide));
}

TEST(DataChunkTest, HasLayout_WithNullColumn_MatchesSchema) {
  DataChunk chunk;
  chunk.Append(Row({Value()}));
  const Schema schema("t", {Column("id", ValueType::kInt64)});
  EXPECT_TRUE(chunk.HasLayout(schema));
}

TEST(DataChunkTest, Append_ChunkWidthMismatch_Aborts) {
  DataChunk source(
      std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar});
  source.Append(Row({Value(1), Value("x")}));
  DataChunk target(std::vector<ValueType>{ValueType::kInt64});
  // T4838: pin the diagnosis, not just the death (site pattern matches the
  // "type mismatch" pins at :281/:496).
  EXPECT_DEATH(target.AppendFrom(source, 0), "data chunk width mismatch");
}

TEST(DataChunkTest, Append_LvalueRowWithPositions_StoresCorrectly) {
  DataChunk chunk(
      std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar});
  Row row({Value(10), Value("ten")});
  chunk.Append(row, RowPosition(3, 5));
  Row row2({Value(20), Value("twenty")});
  chunk.Append(row2, RowPosition(3, 6));
  ASSERT_EQ(chunk.Size(), 2);
  EXPECT_EQ(chunk.PositionAt(0), RowPosition(3, 5));
  EXPECT_EQ(chunk.PositionAt(1), RowPosition(3, 6));
  EXPECT_EQ(chunk.RowAt(1), Row({Value(20), Value("twenty")}));
}

TEST(DataChunkTest, Append_DateColumn_RoundTripsCorrectly) {
  DataChunk chunk(std::vector<ValueType>{ValueType::kDate});
  chunk.Append(Row({Value::DateFromDays(5)}));
  chunk.Append(Row({Value()}));
  chunk.Append(Row({Value::DateFromDays(3)}));
  ASSERT_EQ(chunk.Size(), 3);
  EXPECT_EQ(chunk.ColumnAt(0).ValueAt(0), Value::DateFromDays(5));
  EXPECT_TRUE(chunk.ColumnAt(0).IsNull(1));
  EXPECT_EQ(chunk.ColumnAt(0).ValueAt(1), Value());
  EXPECT_EQ(chunk.RowAt(2), Row({Value::DateFromDays(3)}));
}

TEST(DataChunkTest, Append_RowValueMutatedAfterAppend_KeepsOriginalValue) {
  DataChunk chunk(std::vector<ValueType>{ValueType::kVarChar});
  std::string text = "hello";
  Row row({Value(std::move(text))});
  chunk.Append(row);
  row.values_[0] = Value("mutated");
  EXPECT_EQ(chunk.RowAt(0), Row({Value("hello")}));
}

TEST(DataChunkTest, Reserve_ThenAppendBeyondCapacity_GrowsAndStoresData) {
  DataChunk chunk(
      std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar}, 2);
  chunk.Reserve(8);
  for (int i = 0; i < 20; ++i) {
    chunk.Append(Row({Value(int64_t{i}), Value("row")}),
                 RowPosition(1, static_cast<slot_t>(i)));
  }
  ASSERT_EQ(chunk.Size(), 20);
  for (int i = 0; i < 20; ++i) {
    EXPECT_EQ(chunk.RowAt(static_cast<size_t>(i)),
              Row({Value(int64_t{i}), Value("row")}));
    EXPECT_EQ(chunk.PositionAt(static_cast<size_t>(i)),
              RowPosition(1, static_cast<slot_t>(i)));
  }
}

TEST(DataChunkTest,
     AppendRowFromColumns_GivenColumnSources_BuildsRowsColumnWise) {
  DataChunk input(
      std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar});
  input.Append(Row({Value(1), Value("one")}), RowPosition(2, 0));
  input.Append(Row({Value(), Value()}), RowPosition(2, 1));
  input.Append(Row({Value(3), Value("three")}), RowPosition(2, 2));

  DataChunk projected;
  std::vector<const ColumnVector*> sources = {&input.ColumnAt(1),
                                              &input.ColumnAt(0)};
  projected.AppendRowFromColumns(sources, 0, input.PositionAt(0));
  projected.AppendRowFromColumns(sources, 2, input.PositionAt(2));

  ASSERT_EQ(projected.Size(), 2);
  ASSERT_EQ(projected.ColumnCount(), 2);
  EXPECT_EQ(projected.ColumnAt(0).Type(), ValueType::kVarChar);
  EXPECT_EQ(projected.ColumnAt(1).Type(), ValueType::kInt64);
  EXPECT_EQ(projected.RowAt(0), Row({Value("one"), Value(1)}));
  EXPECT_EQ(projected.RowAt(1), Row({Value("three"), Value(3)}));
  EXPECT_EQ(projected.PositionAt(1), RowPosition(2, 2));
  const ZoneMap& names = projected.ZoneMapAt(0);
  if (!names.Minimum() || !names.Maximum()) {
    GTEST_FAIL() << "failed";
    return;
  }
  EXPECT_EQ(*names.Minimum(), Value("one"));
  EXPECT_EQ(*names.Maximum(), Value("three"));
  EXPECT_EQ(projected.ZoneMapAt(1).NullCount(), 0U);
}

TEST(DataChunkTest, AppendRowFromColumns_WithNullValues_InfersNullOnlyColumns) {
  DataChunk input(std::vector<ValueType>{ValueType::kInt64});
  input.Append(Row({Value()}));
  input.Append(Row({Value(5)}));

  DataChunk projected;
  std::vector<const ColumnVector*> sources = {&input.ColumnAt(0)};
  projected.AppendRowFromColumns(sources, 0);
  projected.AppendRowFromColumns(sources, 1);
  ASSERT_EQ(projected.Size(), 2);
  EXPECT_TRUE(projected.ColumnAt(0).IsNull(0));
  EXPECT_FALSE(projected.ColumnAt(0).IsNull(1));
  EXPECT_EQ(projected.ColumnAt(0).ValueAt(1), Value(5));
  EXPECT_EQ(projected.ZoneMapAt(0).NullCount(), 1U);
  EXPECT_EQ(projected.ZoneMapAt(0).ValueCount(), 1U);
}

TEST(DataChunkTest, AppendRowFromColumns_WidthMismatch_Aborts) {
  DataChunk input(
      std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar});
  input.Append(Row({Value(1), Value("x")}));
  DataChunk target(std::vector<ValueType>{ValueType::kInt64});
  std::vector<const ColumnVector*> sources = {&input.ColumnAt(0),
                                              &input.ColumnAt(1)};
  // T4838: pin the diagnosis, not just the death.
  EXPECT_DEATH(target.AppendRowFromColumns(sources, 0),
               "data chunk row width mismatch");
}

TEST(DataChunkTest, Append_FromSourceChunk_PreservesNullsAndZoneMaps) {
  DataChunk input(std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar,
                                         ValueType::kDate});
  input.Append(Row({Value(4), Value("b"), Value::DateFromDays(9)}));
  input.Append(Row({Value(), Value("a"), Value()}));
  DataChunk output;
  output.AppendFrom(input, 1);
  output.AppendFrom(input, 0);
  ASSERT_EQ(output.Size(), 2);
  EXPECT_EQ(output.ColumnAt(0).Type(), ValueType::kInt64);
  EXPECT_TRUE(output.ColumnAt(0).IsNull(0));
  EXPECT_EQ(output.ColumnAt(0).ValueAt(1), Value(4));
  EXPECT_EQ(output.ColumnAt(1).ValueAt(0), Value("a"));
  EXPECT_EQ(output.ColumnAt(2).ValueAt(1), Value::DateFromDays(9));
  // Zone maps must survive the unboxed copy, including the date type.
  const std::optional<Value> date_minimum = output.ZoneMapAt(2).Minimum();
  if (!date_minimum) {
    GTEST_FAIL() << "failed";
    return;
  }
  EXPECT_EQ(*date_minimum, Value::DateFromDays(9));
  EXPECT_TRUE(output.ZoneMapAt(2).MayMatch(BinaryOperation::kEquals,
                                           Value::DateFromDays(9)));
  EXPECT_FALSE(output.ZoneMapAt(2).MayMatch(BinaryOperation::kEquals,
                                            Value::DateFromDays(10)));
  EXPECT_EQ(output.ZoneMapAt(0).NullCount(), 1U);
  EXPECT_EQ(output.ZoneMapAt(1).Minimum(), Value("a"));
}

TEST(DataChunkTest, AppendGather_IdentityPreservesColumnsAndZoneMaps) {
  const Schema schema("g", {Column("id", ValueType::kInt64),
                            Column("name", ValueType::kVarChar),
                            Column("score", ValueType::kDouble)});
  DataChunk source(schema, 4);
  source.Append(Row({Value(4), Value("b"), Value(2.5)}), RowPosition(7, 2));
  source.Append(Row({Value(), Value("a"), Value()}), RowPosition(7, 3));
  DataChunk output;
  const std::array<uint32_t, 2> selection = {0, 1};
  output.AppendGather(source, selection.data(), selection.size());

  ASSERT_EQ(output.Size(), 2U);
  EXPECT_EQ(output.RowAt(0), source.RowAt(0));
  EXPECT_EQ(output.RowAt(1), source.RowAt(1));
  EXPECT_EQ(output.PositionAt(1), RowPosition(7, 3));
  EXPECT_EQ(output.ZoneMapAt(0).NullCount(), 1U);
  EXPECT_EQ(output.ZoneMapAt(1).Minimum(), Value("a"));
  EXPECT_EQ(output.ZoneMapAt(2).Maximum(), Value(2.5));
}

TEST(DataChunkTest, Append_TypeMismatchFromSourceChunk_Aborts) {
  DataChunk source(std::vector<ValueType>{ValueType::kDouble});
  source.Append(Row({Value(1.5)}));
  DataChunk target(std::vector<ValueType>{ValueType::kInt64});
  EXPECT_DEATH(target.AppendFrom(source, 0), "type mismatch");
}

TEST(ValidityBitmapTest, BasicOperationsAndBitwiseOps) {
  ValidityBitmap bm(130, false);
  EXPECT_EQ(bm.Size(), 130);
  EXPECT_EQ(bm.CountValid(), 0);
  EXPECT_TRUE(bm.NoneValid());

  bm.SetBit(0);
  bm.SetBit(63);
  bm.SetBit(64);
  bm.SetBit(129);
  EXPECT_EQ(bm.CountValid(), 4);
  EXPECT_TRUE(bm.Get(0));
  EXPECT_TRUE(bm.Get(63));
  EXPECT_TRUE(bm.Get(64));
  EXPECT_TRUE(bm.Get(129));
  EXPECT_FALSE(bm.Get(1));

  bm.ClearBit(63);
  EXPECT_FALSE(bm.Get(63));
  EXPECT_EQ(bm.CountValid(), 3);

  ValidityBitmap bm2(130, false);
  bm2.SetBit(0);
  bm2.SetBit(1);

  ValidityBitmap and_res = bm.BitwiseAnd(bm2);
  EXPECT_EQ(and_res.CountValid(), 1);
  EXPECT_TRUE(and_res.Get(0));
  EXPECT_FALSE(and_res.Get(1));

  ValidityBitmap or_res = bm.BitwiseOr(bm2);
  EXPECT_EQ(or_res.CountValid(), 4);
  EXPECT_TRUE(or_res.Get(0));
  EXPECT_TRUE(or_res.Get(1));
  EXPECT_TRUE(or_res.Get(64));
  EXPECT_TRUE(or_res.Get(129));
}

TEST(SelectionVectorTest, InPlaceFiltersPreserveOrderAndDuplicates) {
  SelectionVector selection(std::vector<uint32_t>{7, 1, 2, 7, 99});
  ValidityBitmap bitmap(8, false);
  bitmap.SetBit(1);
  bitmap.SetBit(7);

  selection.Filter(bitmap, &selection);

  ASSERT_EQ(selection.Size(), 3U);
  EXPECT_EQ(selection[0], 7U);
  EXPECT_EQ(selection[1], 1U);
  EXPECT_EQ(selection[2], 7U);

  selection.Filter([](uint32_t i) { return i > 1; }, &selection);

  ASSERT_EQ(selection.Size(), 2U);
  EXPECT_EQ(selection[0], 7U);
  EXPECT_EQ(selection[1], 7U);
}

TEST(SelectionVectorTest, FilterAndToSelectionVector) {
  ValidityBitmap bm(10, false);
  bm.SetBit(1);
  bm.SetBit(3);
  bm.SetBit(7);

  SelectionVector sel;
  bm.ToSelectionVector(&sel);
  ASSERT_EQ(sel.Size(), 3);
  EXPECT_EQ(sel[0], 1);
  EXPECT_EQ(sel[1], 3);
  EXPECT_EQ(sel[2], 7);

  SelectionVector initial;
  initial.Initialize(10);
  EXPECT_EQ(initial.Size(), 10);

  SelectionVector filtered;
  initial.Filter(bm, &filtered);
  ASSERT_EQ(filtered.Size(), 3);
  EXPECT_EQ(filtered[0], 1);
  EXPECT_EQ(filtered[1], 3);
  EXPECT_EQ(filtered[2], 7);

  SelectionVector sliced = initial.Slice(2, 4);
  ASSERT_EQ(sliced.Size(), 4);
  EXPECT_EQ(sliced[0], 2);
  EXPECT_EQ(sliced[1], 3);
  EXPECT_EQ(sliced[2], 4);
  EXPECT_EQ(sliced[3], 5);
}

TEST(SimdComparisonKernelTest, IntegerDoubleStringComparison) {
  std::vector<int64_t> ints = {10, 20, 30, 40, 50};
  ValidityBitmap int_mask;
  SimdComparisonKernel::CompareInt64(
      ints.data(), ints.size(), BinaryOperation::kGreaterThan, 25, &int_mask);
  EXPECT_EQ(int_mask.CountValid(), 3);
  EXPECT_FALSE(int_mask.Get(0));
  EXPECT_FALSE(int_mask.Get(1));
  EXPECT_TRUE(int_mask.Get(2));
  EXPECT_TRUE(int_mask.Get(3));
  EXPECT_TRUE(int_mask.Get(4));

  std::vector<double> doubles = {1.5, 2.5, 3.5, 4.5};
  ValidityBitmap dbl_mask;
  SimdComparisonKernel::CompareDouble(doubles.data(), doubles.size(),
                                      BinaryOperation::kLessThanEquals, 2.5,
                                      &dbl_mask);
  EXPECT_EQ(dbl_mask.CountValid(), 2);
  EXPECT_TRUE(dbl_mask.Get(0));
  EXPECT_TRUE(dbl_mask.Get(1));
  EXPECT_FALSE(dbl_mask.Get(2));

  std::vector<std::string_view> strings = {"apple", "banana", "cherry", "date"};
  ValidityBitmap str_mask;
  SimdComparisonKernel::CompareString(strings.data(), strings.size(),
                                      BinaryOperation::kEquals, "banana",
                                      &str_mask);
  EXPECT_EQ(str_mask.CountValid(), 1);
  EXPECT_TRUE(str_mask.Get(1));
}

TEST(SimdComparisonKernelTest, AllIntegerOperationsCoverVectorTails) {
  std::vector<int64_t> lhs(131);
  std::vector<int64_t> rhs(131);
  for (size_t i = 0; i < lhs.size(); ++i) {
    lhs[i] = static_cast<int64_t>(i) - 65;
    rhs[i] = static_cast<int64_t>((i * 7) % 23) - 11;
  }
  const std::array<BinaryOperation, 6> operations = {
      BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
      BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals};
  const auto matches = [](int64_t left, int64_t right, BinaryOperation op) {
    switch (op) {
      case BinaryOperation::kEquals:
        return left == right;
      case BinaryOperation::kNotEquals:
        return left != right;
      case BinaryOperation::kLessThan:
        return left < right;
      case BinaryOperation::kLessThanEquals:
        return left <= right;
      case BinaryOperation::kGreaterThan:
        return left > right;
      case BinaryOperation::kGreaterThanEquals:
        return left >= right;
      default:
        return false;
    }
  };
  for (const BinaryOperation op : operations) {
    ValidityBitmap scalar_mask;
    SimdComparisonKernel::CompareInt64(lhs.data(), lhs.size(), op, 0,
                                       &scalar_mask);
    ValidityBitmap vector_mask;
    SimdComparisonKernel::CompareInt64Vectors(lhs.data(), rhs.data(),
                                              lhs.size(), op, &vector_mask);
    for (size_t i = 0; i < lhs.size(); ++i) {
      EXPECT_EQ(scalar_mask.Get(i), matches(lhs[i], 0, op));
      EXPECT_EQ(vector_mask.Get(i), matches(lhs[i], rhs[i], op));
    }
  }
}

TEST(DataChunkBitwiseAggregateTest, BitAndOrXorSkipNullsAndHonorSelection) {
  const Schema schema("bits", {Column("v", ValueType::kInt64)});
  DataChunk chunk(schema, 8);
  chunk.Append(Row({Value(int64_t{0b1111})}));
  chunk.Append(Row({Value(int64_t{0b0110})}));
  chunk.Append(Row({Value(int64_t{0b0011})}));
  chunk.Append(Row({Value()}));  // Null row should be ignored in aggregates

  // BIT_AND: 0b1111 & 0b0110 & 0b0011 = 0b0010 (2)
  EXPECT_EQ(chunk.AggregateBitAnd(0), Value(int64_t{0b0010}));

  // BIT_OR: 0b1111 | 0b0110 | 0b0011 = 0b1111 (15)
  EXPECT_EQ(chunk.AggregateBitOr(0), Value(int64_t{0b1111}));

  // BIT_XOR: 0b1111 ^ 0b0110 ^ 0b0011 = 0b1010 (10)
  EXPECT_EQ(chunk.AggregateBitXor(0), Value(int64_t{0b1010}));

  // With SelectionVector selecting row 0 and row 1:
  SelectionVector sel({0, 1});
  EXPECT_EQ(chunk.AggregateBitAnd(0, &sel), Value(int64_t{0b0110}));
  EXPECT_EQ(chunk.AggregateBitOr(0, &sel), Value(int64_t{0b1111}));
  EXPECT_EQ(chunk.AggregateBitXor(0, &sel), Value(int64_t{0b1001}));
}

TEST(VectorizedBooleanAndBitwiseAggregationTest, LogicalAndOrAggregates) {
  const Schema schema(
      "bools", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
                Column("c", ValueType::kInt64)});
  DataChunk chunk(schema, 4);
  chunk.Append(Row({Value(int64_t{1}), Value(int64_t{0}), Value()}));
  chunk.Append(Row({Value(int64_t{1}), Value(int64_t{0}), Value()}));
  chunk.Append(Row({Value(int64_t{1}), Value(int64_t{1}), Value()}));

  // Column "a" has all true: LOGICAL_AND = 1, LOGICAL_OR = 1
  EXPECT_EQ(chunk.AggregateLogicalAnd(0), Value(int64_t{1}));
  EXPECT_EQ(chunk.AggregateLogicalOr(0), Value(int64_t{1}));

  // Column "b" has mix of 0 and 1: LOGICAL_AND = 0, LOGICAL_OR = 1
  EXPECT_EQ(chunk.AggregateLogicalAnd(1), Value(int64_t{0}));
  EXPECT_EQ(chunk.AggregateLogicalOr(1), Value(int64_t{1}));

  // Column "c" has all NULL: LOGICAL_AND = NULL, LOGICAL_OR = NULL
  EXPECT_TRUE(chunk.AggregateLogicalAnd(2).IsNull());
  EXPECT_TRUE(chunk.AggregateLogicalOr(2).IsNull());
}

TEST(DataChunkTest, AuditAllNullColumnsRetainZoneNullCounts) {
  DataChunk input(std::vector<ValueType>{ValueType::kNull});
  input.Append(Row({Value()}));
  input.Append(Row({Value()}));
  DataChunk copied;
  copied.AppendFrom(input, 1);
  copied.AppendFrom(input, 0);
  EXPECT_EQ(copied.ZoneMapAt(0).NullCount(), 2U);
  DataChunk projected;
  const std::vector<const ColumnVector*> columns{&input.ColumnAt(0)};
  projected.AppendRowFromColumns(columns, 0);
  projected.AppendRowFromColumns(columns, 1);
  EXPECT_EQ(projected.ZoneMapAt(0).NullCount(), 2U);
}

// T4171: ZoneMap::AddString now reuses the stored extremum's string buffer
// on every improvement; min/max must stay correct across repeated new
// extremes (and the stored Values stay readable).
TEST(DataChunkTest, ZoneMapStringExtremesStayCorrectUnderBufferReuse) {
  ZoneMap map;
  const std::string long_hi(48, 'z');
  map.AddString("mm");
  map.AddString("aa");
  map.AddString("bb");
  map.AddString("zz");
  map.AddString(long_hi);
  map.AddString("cc");
  const auto minimum = map.Minimum();
  const auto maximum = map.Maximum();
  if (!minimum.has_value() || !maximum.has_value()) {
    ADD_FAILURE() << "string min/max were not computed";
    return;
  }
  EXPECT_EQ(minimum->value.varchar_value, "aa");
  EXPECT_EQ(maximum->value.varchar_value, long_hi);
  EXPECT_EQ(map.ValueCount(), 6U);
}

// T1938: the batch append APIs must not dereference a null value buffer.
// nulls == nullptr legitimately means "no nulls"; values == nullptr with
// count > 0 is a contract violation and becomes a defined no-op instead of
// memcpy/read UB.
TEST(DataChunkTest, BatchAppendsTreatNullValuesBufferAsNoOp) {
  ColumnVector ints(ValueType::kInt64);
  ints.AppendIntBatch(ValueType::kInt64, false, nullptr, nullptr, 3);
  EXPECT_EQ(ints.Size(), 0U);
  ColumnVector doubles(ValueType::kDouble);
  doubles.AppendDoubleBatch(nullptr, nullptr, 3);
  EXPECT_EQ(doubles.Size(), 0U);
  ColumnVector strings(ValueType::kVarChar);
  strings.AppendStringViewBatch(nullptr, nullptr, 3);
  EXPECT_EQ(strings.Size(), 0U);
  ColumnVector bools(ValueType::kInt64);
  bools.AppendBoolBatch(nullptr, 3);
  EXPECT_EQ(bools.Size(), 0U);
  // A real batch after the no-op still lands.
  const int64_t vals[2] = {7, 8};  // NOLINT(modernize-avoid-c-arrays)
  ints.AppendIntBatch(ValueType::kInt64, false, vals, nullptr, 2);
  EXPECT_EQ(ints.Size(), 2U);
}

// T1940: CommitBatchAppend advances size_ only up to the rows the columns
// actually hold, so a miscounted caller cannot leave size_ ahead of
// ColumnVector::Size() (which made RowAt/ValueAt read out-of-bounds cells).
TEST(DataChunkTest, CommitBatchAppendClampsToColumnStorage) {
  DataChunk chunk(std::vector<ValueType>{ValueType::kInt64});
  const int64_t vals[2] = {1, 2};  // NOLINT(modernize-avoid-c-arrays)
  chunk.ColumnAt(0).AppendIntBatch(ValueType::kInt64, false, vals, nullptr, 2);
  chunk.CommitBatchAppend(5);
  EXPECT_EQ(chunk.Size(), 2U);
  EXPECT_EQ(chunk.ColumnAt(0).Size(), 2U);
  const Row row = chunk.RowAt(1);
  EXPECT_EQ(row, Row({Value(int64_t{2})}));
  // Committing with no column growth advances nothing at all.
  chunk.CommitBatchAppend(3);
  EXPECT_EQ(chunk.Size(), 2U);
}

// T1935: AddIntRange / AddDateRange / AddStringRange used to store a
// reversed envelope (mn > mx) as-is, and MayMatch then pruned every
// constant -- silently dropping live rows.  A reversed interval must fall
// back to the unbounded (never-prune) envelope, like AddDoubleRange did.
TEST(ZoneMapTest, ReversedRangesNeverPrune) {
  ZoneMap ints;
  ints.AddIntRange(/*mn=*/100, /*mx=*/5, /*count=*/8);
  EXPECT_TRUE(ints.MayMatch(BinaryOperation::kEquals, Value(50)));
  EXPECT_TRUE(ints.MayMatch(BinaryOperation::kGreaterThan, Value(0)));
  EXPECT_FALSE(ints.Minimum().has_value()) << "envelope must not persist";

  ZoneMap dates;
  dates.AddDateRange(/*mn=*/9000, /*mx=*/1000, /*count=*/2);
  EXPECT_TRUE(dates.MayMatch(BinaryOperation::kLessThan, Value(0)));

  ZoneMap strings;
  strings.AddStringRange("zz", "aa", /*count=*/4);
  EXPECT_TRUE(strings.MayMatch(BinaryOperation::kEquals, Value("mm")));

  // Well-ordered ranges keep pruning (guard does not over-disable):
  ZoneMap ordered;
  ordered.AddIntRange(10, 20, /*count=*/4);
  EXPECT_FALSE(ordered.MayMatch(BinaryOperation::kEquals, Value(99)));
  EXPECT_TRUE(ordered.MayMatch(BinaryOperation::kEquals, Value(15)));
}

// T1621: one NaN row previously disabled zone-map pruning for the whole batch.
// Under the AST ground truth (IEEE unordered -- binary_expression.cpp),
// equality and ordered comparisons against NaN are FALSE, while `NaN != x`
// (`kNotEquals`) is TRUE (see
// ZoneMap_NaNWithSingleFiniteValueRetainsNotEquals). Therefore the finite
// envelope AddDouble maintains remains sound for equality and ordered MayMatch
// predicates, while a NaN-bearing zone stays eligible for kNotEquals.
TEST(ZoneMapTest, NanRowsNoLongerDisableFiniteEnvelope) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  ZoneMap z;
  z.AddDouble(1.0);
  z.AddDouble(nan);
  z.AddDouble(5.0);
  EXPECT_FALSE(z.MayMatch(BinaryOperation::kGreaterThan, Value(10.0)));
  EXPECT_FALSE(z.MayMatch(BinaryOperation::kLessThan, Value(-5.0)));
  EXPECT_TRUE(z.MayMatch(BinaryOperation::kGreaterThan, Value(3.0)));
  EXPECT_TRUE(z.MayMatch(BinaryOperation::kEquals, Value(5.0)));

  // A zone whose envelope holds nothing but NaN keeps every row.
  ZoneMap nan_only;
  nan_only.AddDouble(nan);
  EXPECT_TRUE(nan_only.MayMatch(BinaryOperation::kEquals, Value(1.0)));
  EXPECT_TRUE(nan_only.MayMatch(BinaryOperation::kGreaterThan, Value(1.0)));
}

TEST(ZoneMapTest, BlockKleenePrunesCompoundDisjunctionsNullsAndAllPass) {
  const Schema schema(
      "bk", {Column("x", ValueType::kInt64), Column("d", ValueType::kDouble)});

  LSTablePageBlock blk;
  blk.row_count = 100;
  blk.columns.resize(2);
  blk.columns[0].type = ValueType::kInt64;
  blk.columns[0].has_null = false;
  blk.columns[0].has_min_max = true;
  blk.columns[0].min_int = 10;
  blk.columns[0].max_int = 20;

  blk.columns[1].type = ValueType::kDouble;
  blk.columns[1].has_null = false;
  blk.columns[1].has_double_min_max = true;
  blk.columns[1].min_double = 1.0;
  blk.columns[1].max_double = 5.0;

  // `(x < 0 OR x > 100)` -> F or F = F -> CanSkip.
  Expression disj_skip = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(0))),
      BinaryOperation::kOr,
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(100))));
  KleeneMask m = EvaluateBlockKleene(disj_skip, schema, blk);
  EXPECT_EQ(m, kKleeneF);
  EXPECT_TRUE(BlockKleeneCanSkip(m));
  EXPECT_FALSE(BlockKleeneAllPass(m));

  // `NOT (x < 0 OR x > 100)` -> T -> AllPass.
  Expression not_disj = UnaryExpressionExp(disj_skip, UnaryOperation::kNot);
  m = EvaluateBlockKleene(not_disj, schema, blk);
  EXPECT_EQ(m, kKleeneT);
  EXPECT_FALSE(BlockKleeneCanSkip(m));
  EXPECT_TRUE(BlockKleeneAllPass(m));

  // `(x IN (5, 25))` -> F -> CanSkip; `(x IN (5, 15))` -> TF.
  Expression in_miss = InExpressionExp(
      ColumnValueExp("x"),
      {ConstantValueExp(Value(5)), ConstantValueExp(Value(25))});
  EXPECT_TRUE(BlockKleeneCanSkip(EvaluateBlockKleene(in_miss, schema, blk)));

  Expression in_hit = InExpressionExp(
      ColumnValueExp("x"),
      {ConstantValueExp(Value(5)), ConstantValueExp(Value(15))});
  EXPECT_EQ(EvaluateBlockKleene(in_hit, schema, blk), kKleeneTF);

  // `x IS NULL` on non-null block -> F -> CanSkip; `IS NOT NULL` -> T ->
  // AllPass.
  Expression x_is_null =
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kIsNull);
  Expression x_is_not_null =
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kIsNotNull);
  EXPECT_TRUE(BlockKleeneCanSkip(EvaluateBlockKleene(x_is_null, schema, blk)));
  EXPECT_TRUE(
      BlockKleeneAllPass(EvaluateBlockKleene(x_is_not_null, schema, blk)));

  // All-NULL INT64 and DOUBLE blocks: comparisons yield only U -> CanSkip.
  LSTablePageBlock all_null;
  all_null.row_count = 50;
  all_null.columns.resize(2);
  all_null.columns[0].type = ValueType::kInt64;
  all_null.columns[0].has_null = true;
  all_null.columns[0].has_min_max = false;
  all_null.columns[1].type = ValueType::kDouble;
  all_null.columns[1].has_null = true;
  all_null.columns[1].has_double_min_max = false;
  all_null.columns[1].has_nan = false;

  EXPECT_EQ(EvaluateBlockKleene(disj_skip, schema, all_null), kKleeneU);
  EXPECT_TRUE(
      BlockKleeneCanSkip(EvaluateBlockKleene(disj_skip, schema, all_null)));
  EXPECT_TRUE(
      BlockKleeneAllPass(EvaluateBlockKleene(x_is_null, schema, all_null)));
  EXPECT_TRUE(BlockKleeneCanSkip(EvaluateBlockKleene(
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(2.0))),
      schema, all_null)));

  // NaN-bearing DOUBLE block: conservatively refuses AllPass and keeps T/F/U/E.
  LSTablePageBlock nan_blk = blk;
  nan_blk.columns[1].has_nan = true;
  Expression d_eq_3 =
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(3.0)));
  EXPECT_FALSE(
      BlockKleeneCanSkip(EvaluateBlockKleene(d_eq_3, schema, nan_blk)));
  EXPECT_FALSE(
      BlockKleeneAllPass(EvaluateBlockKleene(d_eq_3, schema, nan_blk)));

  // Error-propagating disjunction: `(x = 5) OR (1 / 0 = 1)`:
  // Even though x in [10,20] makes `x = 5` F, the second arm has kKleeneE so
  // BlockKleeneCanSkip MUST be false!
  Expression boom_or = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(5))),
      BinaryOperation::kOr,
      BinaryExpressionExp(BinaryExpressionExp(ConstantValueExp(Value(1)),
                                              BinaryOperation::kDivide,
                                              ConstantValueExp(Value(0))),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(1))));
  m = EvaluateBlockKleene(boom_or, schema, blk);
  EXPECT_NE(m & kKleeneE, 0);
  EXPECT_FALSE(BlockKleeneCanSkip(m));
  EXPECT_FALSE(BlockKleeneAllPass(m));

  // Partial projected block missing column 1 must conservatively return
  // kKleeneAll without throwing out_of_range.
  LSTablePageBlock proj_blk;
  proj_blk.row_count = 10;
  std::vector<size_t> proj_offsets = {0, SIZE_MAX};
  proj_blk.columns.Project(proj_offsets, 1);
  proj_blk.columns[0] = blk.columns[0];
  EXPECT_EQ(EvaluateBlockKleene(d_eq_3, schema, proj_blk), kKleeneAll);
}

TEST(DataChunkTest, HasLayoutRejectsHeterogeneousColumns) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});

  DataChunk mixed_sign;
  mixed_sign.Append(Row({Value(int64_t{1})}));
  EXPECT_TRUE(mixed_sign.HasLayout(schema));
  mixed_sign.Append(Row({Value(uint64_t{2}).WithUnsigned()}));
  EXPECT_TRUE(mixed_sign.ColumnAt(0).IsHeterogeneous());
  EXPECT_FALSE(mixed_sign.HasLayout(schema));

  DataChunk mixed_type;
  mixed_type.Append(Row({Value(int64_t{1})}));
  mixed_type.Append(Row({Value("str")}));
  EXPECT_TRUE(mixed_type.ColumnAt(0).IsHeterogeneous());
  EXPECT_FALSE(mixed_type.HasLayout(schema));
}

TEST(DataChunkTest, AggregateBitOperatorsHandleAllNullAndHeterogeneous) {
  ColumnVector all_null;
  all_null.AppendNullBatch(3);

  EXPECT_TRUE(all_null.AggregateBitAnd().IsNull());
  EXPECT_TRUE(all_null.AggregateBitOr().IsNull());
  EXPECT_TRUE(all_null.AggregateBitXor().IsNull());

  ColumnVector hetero;
  hetero.Append(Value(int64_t{6}));
  hetero.Append(Value(3ULL).WithUnsigned());
  hetero.Append(Value());

  EXPECT_EQ(hetero.AggregateBitAnd().value.int_value, 2);
  EXPECT_EQ(hetero.AggregateBitOr().value.int_value, 7);
  EXPECT_EQ(hetero.AggregateBitXor().value.int_value, 5);
}

TEST(DataChunkTest, AppendStringViewBatchTracksCollation) {
  ColumnVector vec;
  const std::array<std::string_view, 2> raw = {"Alpha", "Beta"};
  const std::array<uint8_t, 2> nulls = {0, 0};

  vec.AppendStringViewBatch(raw.data(), nulls.data(), 2);
  vec.Append(Value("alpha").WithCollation(2));

  EXPECT_TRUE(vec.IsHeterogeneous());
  EXPECT_EQ(vec.ValueAt(0).Collation(), 0U);
  EXPECT_EQ(vec.ValueAt(1).Collation(), 0U);
  EXPECT_EQ(vec.ValueAt(2).Collation(), 2U);
}

TEST(DataChunkTest, NullableSimdSelectionMatchesScalarAcrossNullRatios) {
  Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  constexpr size_t kRows = 1024;
  constexpr int64_t kThreshold = 500;
  const std::array<BinaryOperation, 6> ops = {
      BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
      BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals};

  for (size_t null_pct :
       {size_t{0}, size_t{1}, size_t{10}, size_t{50}, size_t{100}}) {
    DataChunk input(schema, kRows);
    std::vector<std::optional<int64_t>> expected_k;
    expected_k.reserve(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      const bool is_null =
          (null_pct == 100) || (null_pct > 0 && (i % 100) < null_pct);
      const auto val = static_cast<int64_t>(i);
      if (is_null) {
        input.Append(Row({Value(), Value(val * 2)}));
        expected_k.emplace_back(std::nullopt);
      } else {
        input.Append(Row({Value(val), Value(val * 2)}));
        expected_k.emplace_back(val);
      }
    }

    for (BinaryOperation op : ops) {
      Expression pred = BinaryExpressionExp(
          ColumnValueExp("k"), op, ConstantValueExp(Value(kThreshold)));
      Selection sel(pred, schema, nullptr);
      DataChunk out(schema, kRows);
      sel.AppendSelected(input, &out);

      std::vector<int64_t> want_rows;
      for (size_t i = 0; i < kRows; ++i) {
        const auto& opt = expected_k[i];
        if (!opt.has_value()) {
          continue;
        }
        const int64_t v = *opt;
        bool match = false;
        switch (op) {
          case BinaryOperation::kEquals:
            match = (v == kThreshold);
            break;
          case BinaryOperation::kNotEquals:
            match = (v != kThreshold);
            break;
          case BinaryOperation::kLessThan:
            match = (v < kThreshold);
            break;
          case BinaryOperation::kLessThanEquals:
            match = (v <= kThreshold);
            break;
          case BinaryOperation::kGreaterThan:
            match = (v > kThreshold);
            break;
          case BinaryOperation::kGreaterThanEquals:
            match = (v >= kThreshold);
            break;
          default:
            break;
        }
        if (match) {
          want_rows.push_back(v);
        }
      }

      ASSERT_EQ(out.Size(), want_rows.size())
          << "null_pct=" << null_pct << " op=" << static_cast<int>(op);
      for (size_t i = 0; i < want_rows.size(); ++i) {
        EXPECT_FALSE(out.ColumnAt(0).IsNull(i));
        EXPECT_EQ(out.ColumnAt(0).ValueAt(i).AsInt64(), want_rows[i]);
      }
      if (null_pct < 100) {
        EXPECT_EQ(sel.SimdBatches(), 1U)
            << "Expected nullable SIMD path for null_pct=" << null_pct;
      }
    }
  }
}

TEST(DataChunkTest, FusedFilterProjectMatchesUnfusedOnWideInput) {
  std::vector<Column> cols;
  cols.emplace_back("k", ValueType::kInt64);
  for (int c = 1; c <= 14; ++c) {
    cols.emplace_back("pad_" + std::to_string(c), ValueType::kVarChar);
  }
  cols.emplace_back("out_v", ValueType::kInt64);
  Schema wide_schema("wide", std::move(cols));
  Schema narrow_schema("narrow", {Column("k", ValueType::kInt64),
                                  Column("out_v", ValueType::kInt64)});

  constexpr size_t kRows = 1024;
  DataChunk input(wide_schema, kRows);
  for (size_t i = 0; i < kRows; ++i) {
    std::vector<Value> row;
    row.reserve(16);
    if (i % 10 == 0) {
      row.emplace_back();  // 10% NULLs
    } else {
      row.emplace_back(static_cast<int64_t>(i % 100));
    }
    for (int c = 1; c <= 14; ++c) {
      row.emplace_back(std::string("wide_payload_column_") + std::to_string(c) +
                       "_row_" + std::to_string(i));
    }
    row.emplace_back(static_cast<int64_t>(i * 7));
    input.Append(Row(std::move(row)));
  }

  std::vector<NamedExpression> proj_exprs = {
      NamedExpression("k", ColumnValueExp("k")),
      NamedExpression("out_v", ColumnValueExp("out_v")),
  };
  const std::vector<size_t> proj_cols = {0, 15};

  for (int sel_pct : {1, 10, 50, 90}) {
    Expression pred = BinaryExpressionExp(
        ColumnValueExp("k"), BinaryOperation::kLessThan,
        ConstantValueExp(Value(static_cast<int64_t>(sel_pct))));

    FilterOp filter_op(pred, wide_schema);
    ProjectOp project_op(proj_exprs, wide_schema);
    FusedFilterProjectOp fused_op(pred, proj_exprs, proj_cols, wide_schema,
                                  narrow_schema);

    DataChunk mid;
    DataChunk unfused_out;
    DataChunk fused_out;
    bool exhausted = false;

    constexpr int kIters = 20;
    const auto t0 = std::chrono::steady_clock::now();
    for (int it = 0; it < kIters; ++it) {
      ASSERT_EQ(filter_op.Process(nullptr, input, &mid, &exhausted),
                Status::kSuccess);
      ASSERT_EQ(project_op.Process(nullptr, mid, &unfused_out, &exhausted),
                Status::kSuccess);
    }
    const auto t1 = std::chrono::steady_clock::now();
    for (int it = 0; it < kIters; ++it) {
      ASSERT_EQ(fused_op.Process(nullptr, input, &fused_out, &exhausted),
                Status::kSuccess);
    }
    const auto t2 = std::chrono::steady_clock::now();

    ASSERT_EQ(fused_out.Size(), unfused_out.Size()) << "sel_pct=" << sel_pct;
    ASSERT_EQ(fused_out.ColumnCount(), 2U);
    for (size_t r = 0; r < fused_out.Size(); ++r) {
      EXPECT_EQ(fused_out.RowAt(r), unfused_out.RowAt(r));
    }
    const double unfused_us =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / kIters;
    const double fused_us =
        std::chrono::duration<double, std::micro>(t2 - t1).count() / kIters;
    std::cerr << "[Step3 WideFilterProject 16->2 cols, 10% NULL, sel="
              << sel_pct << "%] unfused=" << unfused_us
              << " us, fused=" << fused_us
              << " us, speedup=" << (unfused_us / std::max(fused_us, 0.001))
              << "x\n";
  }
}

TEST(SimdComparisonKernelTest, CompareDoubleVectorsNaNAndSignedZero) {
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  std::vector<double> lhs = {-0.0, 0.0,  1.5,  2.5,  qnan, 3.0,  qnan, -inf,
                             inf,  -1.0, 42.0, -0.0, 10.0, 10.0, qnan};
  std::vector<double> rhs = {0.0, -0.0, 2.5,  1.5,  1.0,  qnan, qnan, -inf,
                             inf, 1.0,  42.0, -0.0, 10.0, 11.0, 0.0};
  while (lhs.size() < 71) {
    const size_t i = lhs.size();
    lhs.push_back(i % 7 == 0 ? qnan : static_cast<double>(i) * 0.5);
    rhs.push_back(i % 11 == 0 ? qnan : static_cast<double>(i % 13) * 0.5);
  }

  const std::array ops = {
      BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
      BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals,
  };
  for (BinaryOperation op : ops) {
    ValidityBitmap mask;
    SimdComparisonKernel::CompareDoubleVectors(lhs.data(), rhs.data(),
                                               lhs.size(), op, &mask);

    ASSERT_EQ(mask.Size(), lhs.size());
    for (size_t i = 0; i < lhs.size(); ++i) {
      const double a = lhs[i];
      const double b = rhs[i];
      bool expected = false;
      switch (op) {
        case BinaryOperation::kEquals:
          expected = (a == b);
          break;
        case BinaryOperation::kNotEquals:
          expected = (a != b || std::isnan(a) || std::isnan(b));
          break;
        case BinaryOperation::kLessThan:
          expected = (a < b);
          break;
        case BinaryOperation::kLessThanEquals:
          expected = (a <= b);
          break;
        case BinaryOperation::kGreaterThan:
          expected = (a > b);
          break;
        case BinaryOperation::kGreaterThanEquals:
          expected = (a >= b);
          break;
        default:
          break;
      }
      EXPECT_EQ(mask.Get(i), expected) << "i=" << i;
    }
  }
}

TEST(SimdComparisonKernelTest, CompareStringPrefixAndEmbeddedNul) {
  std::vector<std::string> storage = {
      "",
      "a",
      "abcdefgh",
      "abcdefgh1",
      "abcdefgh0",
      "abcdefgg",
      "abcdefgi",
      std::string("abc\0def", 7),
      std::string("abc\0deg", 7),
      std::string("abc", 3),
      "zzzzzzzzzz",
  };
  while (storage.size() < 70) {
    storage.push_back("abcdefgh" + std::to_string(storage.size()));
  }
  std::vector<std::string_view> views;
  views.reserve(storage.size());
  for (const std::string& s : storage) {
    views.emplace_back(s);
  }

  const std::array<std::string, 4> targets_storage = {
      "",
      "abcdefgh",
      "abcdefgh1",
      std::string("abc\0def", 7),
  };
  const std::array ops = {
      BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
      BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals,
  };
  for (const std::string& target_str : targets_storage) {
    const std::string_view target(target_str);
    for (BinaryOperation op : ops) {
      ValidityBitmap mask;
      SimdComparisonKernel::CompareString(views.data(), views.size(), op,
                                          target, &mask);

      ASSERT_EQ(mask.Size(), views.size());
      for (size_t i = 0; i < views.size(); ++i) {
        bool expected = false;
        switch (op) {
          case BinaryOperation::kEquals:
            expected = (views[i] == target);
            break;
          case BinaryOperation::kNotEquals:
            expected = (views[i] != target);
            break;
          case BinaryOperation::kLessThan:
            expected = (views[i] < target);
            break;
          case BinaryOperation::kLessThanEquals:
            expected = (views[i] <= target);
            break;
          case BinaryOperation::kGreaterThan:
            expected = (views[i] > target);
            break;
          case BinaryOperation::kGreaterThanEquals:
            expected = (views[i] >= target);
            break;
          default:
            break;
        }
        EXPECT_EQ(mask.Get(i), expected) << "i=" << i;
      }
    }
  }
}

TEST(ValidityBitmapTest, SimdBulkOpsSelectionAndRankScatter) {
  constexpr size_t kN = 300;
  ValidityBitmap a(kN, false);
  ValidityBitmap b(kN, false);
  std::vector<uint32_t> src(kN);
  for (size_t i = 0; i < kN; ++i) {
    src[i] = static_cast<uint32_t>((i * 3) + 7);
    if (i < 64 || (i % 3 == 0)) {
      a.SetBit(i);
    }
    if ((i >= 64 && i < 128) || (i % 5 == 0)) {
      b.SetBit(i);
    }
  }

  ValidityBitmap and_bm = a.BitwiseAnd(b);
  ValidityBitmap or_bm = a.BitwiseOr(b);
  ValidityBitmap not_a = a.BitwiseNot();
  ValidityBitmap a_and_eq = a;
  a_and_eq &= b;
  ValidityBitmap a_or_eq = a;
  a_or_eq |= b;

  for (size_t i = 0; i < kN; ++i) {
    EXPECT_EQ(and_bm.Get(i), a.Get(i) && b.Get(i));
    EXPECT_EQ(a_and_eq.Get(i), a.Get(i) && b.Get(i));
    EXPECT_EQ(or_bm.Get(i), a.Get(i) || b.Get(i));
    EXPECT_EQ(a_or_eq.Get(i), a.Get(i) || b.Get(i));
    EXPECT_EQ(not_a.Get(i), !a.Get(i));
  }

  SelectionVector sel;
  a.ToSelectionVector(&sel);
  ASSERT_EQ(sel.Size(), a.CountValid());
  size_t pos = 0;
  for (size_t i = 0; i < kN; ++i) {
    if (a.Get(i)) {
      EXPECT_EQ(sel[pos++], static_cast<uint32_t>(i));
    }
  }

  std::vector<uint32_t> dst(kN, 0);
  const size_t scattered = a.RankScatter(src.data(), dst.data());
  ASSERT_EQ(scattered, a.CountValid());
  for (size_t i = 0; i < scattered; ++i) {
    EXPECT_EQ(dst[i], src[sel[i]]);
  }
}

TEST(DataChunkTest, AppendGatherFastPathsPreserveValuesAndZoneMaps) {
  Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kDouble),
            Column("c", ValueType::kVarChar)});
  DataChunk src(schema, 128);
  for (int64_t i = 0; i < 100; ++i) {
    if (i % 10 == 0) {
      src.Append(Row({Value(), Value(), Value()}), RowPosition(1, i));
    } else {
      src.Append(Row({Value(i), Value(static_cast<double>(i) * 0.5),
                      Value("s" + std::to_string(i))}),
                 RowPosition(1, i));
    }
  }

  // Full contiguous, sub-slice, clustered runs, and sparse selection.
  std::vector<std::vector<uint32_t>> selections(4);
  for (uint32_t i = 0; i < 100; ++i) {
    selections[0].push_back(i);
  }
  for (uint32_t i = 15; i < 65; ++i) {
    selections[1].push_back(i);
  }
  for (uint32_t i = 0; i < 20; ++i) {
    selections[2].push_back(i);
  }
  for (uint32_t i = 50; i < 75; ++i) {
    selections[2].push_back(i);
  }
  selections[3] = {99, 2, 50, 10, 0, 77, 33, 11};

  const std::vector<size_t> proj = {2, 0};
  for (const auto& sel : selections) {
    DataChunk dst;
    dst.AppendGather(src, sel.data(), sel.size());

    ASSERT_EQ(dst.Size(), sel.size());
    for (size_t i = 0; i < sel.size(); ++i) {
      EXPECT_EQ(dst.RowAt(i), src.RowAt(sel[i]));
      EXPECT_EQ(dst.PositionAt(i), src.PositionAt(sel[i]));
    }
    EXPECT_TRUE(dst.ZoneMapAt(0).Initialized());

    DataChunk pdst;
    pdst.AppendGatherProjected(src, sel.data(), sel.size(), proj);

    ASSERT_EQ(pdst.Size(), sel.size());
    ASSERT_EQ(pdst.ColumnCount(), 2U);
    for (size_t i = 0; i < sel.size(); ++i) {
      const Row orig = src.RowAt(sel[i]);
      EXPECT_EQ(pdst.RowAt(i), Row({orig[2], orig[0]}));
      EXPECT_EQ(pdst.PositionAt(i), src.PositionAt(sel[i]));
    }
  }
}

TEST(PipelineOpsTest, RenameOpIsPassThrough) {
  RenameOp op("t", "t_alias");

  EXPECT_TRUE(op.IsPassThrough());
  EXPECT_TRUE(op.IsRowPreserving());
}

TEST(SimdComparisonKernelTest, IsaOverrideParityAcrossAllSupportedTiers) {
  EXPECT_EQ(SimdComparisonKernel::ParseIsaName("scalar"), SimdIsa::kScalar);
  EXPECT_EQ(SimdComparisonKernel::ParseIsaName("SSE2"), SimdIsa::kSse2);
  EXPECT_EQ(SimdComparisonKernel::ParseIsaName("Avx2"), SimdIsa::kAvx2);
  EXPECT_EQ(SimdComparisonKernel::ParseIsaName("avx512"), SimdIsa::kAvx512);
  EXPECT_EQ(SimdComparisonKernel::ParseIsaName("neon"), SimdIsa::kNeon);
  EXPECT_EQ(SimdComparisonKernel::ParseIsaName("auto"), SimdIsa::kAuto);
  EXPECT_EQ(SimdComparisonKernel::ParseIsaName("unknown"), SimdIsa::kAuto);

  const std::array<BinaryOperation, 6> ops = {
      BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
      BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals,
  };

  constexpr size_t kCount = 135;  // Covers full 8-lane/4-lane vectors + tail.
  std::vector<int64_t> int_lhs(kCount);
  std::vector<int64_t> int_rhs(kCount);
  const std::array<int64_t, 10> int_specials = {
      std::numeric_limits<int64_t>::min(),
      std::numeric_limits<int64_t>::min() + 1,
      -2,
      -1,
      0,
      1,
      int64_t{0x7FFFFFFF},
      int64_t{0x80000000},
      std::numeric_limits<int64_t>::max() - 1,
      std::numeric_limits<int64_t>::max(),
  };
  for (size_t i = 0; i < kCount; ++i) {
    int_lhs[i] = (i < int_specials.size())
                     ? int_specials[i]
                     : (static_cast<int64_t>(i) - 67) * 1000000003LL;
    int_rhs[i] =
        (i < int_specials.size())
            ? int_specials[(i + 3) % int_specials.size()]
            : (static_cast<int64_t>((i * 11) % 31) - 15) * 1000000003LL;
  }

  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const std::array<double, 10> dbl_specials = {-inf, -10.5, -0.0, 0.0, 1.5,
                                               2.5,  10.5,  inf,  nan, -nan};
  std::vector<double> dbl_lhs(kCount);
  std::vector<double> dbl_rhs(kCount);
  for (size_t i = 0; i < kCount; ++i) {
    dbl_lhs[i] = (i < dbl_specials.size()) ? dbl_specials[i]
                                           : (static_cast<double>(i) - 67.5);
    dbl_rhs[i] = (i < dbl_specials.size())
                     ? dbl_specials[(i * 3 + 1) % dbl_specials.size()]
                     : (static_cast<double>((i * 5) % 29) - 14.0);
  }

  std::vector<std::string> str_lhs_store;
  std::vector<std::string> str_rhs_store;
  str_lhs_store.reserve(kCount);
  str_rhs_store.reserve(kCount);
  const std::array<std::string, 8> str_specials = {
      "",
      "a",
      "abcdefgh",
      "abcdefgh0",
      "abcdefgh1",
      std::string("abc\0def", 7),
      std::string("abc\0deg", 7),
      "zzzzzzzzzz",
  };
  for (size_t i = 0; i < kCount; ++i) {
    str_lhs_store.push_back(i < str_specials.size()
                                ? str_specials[i]
                                : "abcdefgh" + std::to_string(i % 19));
    str_rhs_store.push_back(i < str_specials.size()
                                ? str_specials[(i + 2) % str_specials.size()]
                                : "abcdefgh" +
                                      std::to_string((i * 7 + 3) % 19));
  }
  std::vector<std::string_view> str_lhs(kCount);
  std::vector<std::string_view> str_rhs(kCount);
  for (size_t i = 0; i < kCount; ++i) {
    str_lhs[i] = str_lhs_store[i];
    str_rhs[i] = str_rhs_store[i];
  }

  const std::array<SimdIsa, 5> candidate_isas = {
      SimdIsa::kSse2, SimdIsa::kAvx2, SimdIsa::kAvx512,
      SimdIsa::kNeon, SimdIsa::kAuto,
  };
  const auto expect_equal_bitmaps = [](const ValidityBitmap& a,
                                       const ValidityBitmap& b) {
    ASSERT_EQ(a.Size(), b.Size());
    for (size_t i = 0; i < a.Size(); ++i) {
      EXPECT_EQ(a.Get(i), b.Get(i)) << "row=" << i;
    }
  };

  for (SimdIsa isa : candidate_isas) {
    if (isa != SimdIsa::kAuto && !SimdComparisonKernel::IsIsaSupported(isa)) {
      continue;
    }
    for (BinaryOperation op : ops) {
      ValidityBitmap scalar_i, simd_i;
      ValidityBitmap scalar_iv, simd_iv;
      ValidityBitmap scalar_d, simd_d;
      ValidityBitmap scalar_d_nan, simd_d_nan;
      ValidityBitmap scalar_dv, simd_dv;
      ValidityBitmap scalar_s, simd_s;
      ValidityBitmap scalar_sv, simd_sv;

      {
        ScopedSimdIsaOverride force_scalar(SimdIsa::kScalar);
        EXPECT_EQ(SimdComparisonKernel::ActiveIsa(), SimdIsa::kScalar);
        SimdComparisonKernel::CompareInt64(int_lhs.data(), kCount, op, 0,
                                           &scalar_i);
        SimdComparisonKernel::CompareInt64Vectors(
            int_lhs.data(), int_rhs.data(), kCount, op, &scalar_iv);
        SimdComparisonKernel::CompareDouble(dbl_lhs.data(), kCount, op, 1.5,
                                            &scalar_d);
        SimdComparisonKernel::CompareDouble(dbl_lhs.data(), kCount, op, nan,
                                            &scalar_d_nan);
        SimdComparisonKernel::CompareDoubleVectors(
            dbl_lhs.data(), dbl_rhs.data(), kCount, op, &scalar_dv);
        SimdComparisonKernel::CompareString(str_lhs.data(), kCount, op,
                                            "abcdefgh", &scalar_s);
        SimdComparisonKernel::CompareStringVectors(
            str_lhs.data(), str_rhs.data(), kCount, op, &scalar_sv);
      }

      {
        ScopedSimdIsaOverride force_isa(isa);
        if (isa != SimdIsa::kAuto) {
          EXPECT_EQ(SimdComparisonKernel::ActiveIsa(), isa);
        }
        SimdComparisonKernel::CompareInt64(int_lhs.data(), kCount, op, 0,
                                           &simd_i);
        SimdComparisonKernel::CompareInt64Vectors(
            int_lhs.data(), int_rhs.data(), kCount, op, &simd_iv);
        SimdComparisonKernel::CompareDouble(dbl_lhs.data(), kCount, op, 1.5,
                                            &simd_d);
        SimdComparisonKernel::CompareDouble(dbl_lhs.data(), kCount, op, nan,
                                            &simd_d_nan);
        SimdComparisonKernel::CompareDoubleVectors(
            dbl_lhs.data(), dbl_rhs.data(), kCount, op, &simd_dv);
        SimdComparisonKernel::CompareString(str_lhs.data(), kCount, op,
                                            "abcdefgh", &simd_s);
        SimdComparisonKernel::CompareStringVectors(
            str_lhs.data(), str_rhs.data(), kCount, op, &simd_sv);
      }

      expect_equal_bitmaps(scalar_i, simd_i);
      expect_equal_bitmaps(scalar_iv, simd_iv);
      expect_equal_bitmaps(scalar_d, simd_d);
      expect_equal_bitmaps(scalar_d_nan, simd_d_nan);
      expect_equal_bitmaps(scalar_dv, simd_dv);
      expect_equal_bitmaps(scalar_s, simd_s);
      expect_equal_bitmaps(scalar_sv, simd_sv);
    }
  }
}

TEST(DataChunkTest, SelectionSimdDispatchesDoubleVarcharAndColVsCol) {
  const Schema schema(
      "t",
      {Column("i1", ValueType::kInt64), Column("i2", ValueType::kInt64),
       Column("d1", ValueType::kDouble), Column("d2", ValueType::kDouble),
       Column("s1", ValueType::kVarChar), Column("s2", ValueType::kVarChar)});
  const double nan = std::numeric_limits<double>::quiet_NaN();
  DataChunk input(schema, 32);
  for (int64_t i = 0; i < 20; ++i) {
    Value i1 = (i % 5 == 0) ? Value() : Value(i);
    Value i2 = (i % 7 == 0) ? Value() : Value(10 - i);
    Value d1 = (i == 1)       ? Value(nan)
               : (i % 6 == 0) ? Value()
                              : Value(static_cast<double>(i) * 0.5);
    Value d2 = (i == 2) ? Value(nan) : (i % 4 == 0) ? Value() : Value(3.0);
    Value s1 = (i % 5 == 1) ? Value() : Value("k" + std::to_string(i % 4));
    Value s2 = (i % 6 == 2) ? Value() : Value("k2");
    input.Append(Row({i1, i2, d1, d2, s1, s2}));
  }

  auto check_pred = [&](const Expression& pred, size_t expected_simd_batches) {
    Selection sel(pred, schema, nullptr);
    DataChunk out(schema, 32);
    sel.AppendSelected(input, &out);

    EXPECT_EQ(sel.SimdBatches(), expected_simd_batches);
    std::vector<Row> expected;
    for (size_t r = 0; r < input.Size(); ++r) {
      const Row row = input.RowAt(r);
      const StatusOr<Value> v = pred->TryEvaluate(row, schema);
      ASSERT_TRUE(v.HasValue());
      if (!v.Value().IsNull() && v.Value().Truthy()) {
        expected.push_back(row);
      }
    }
    ASSERT_EQ(out.Size(), expected.size());
    for (size_t r = 0; r < expected.size(); ++r) {
      EXPECT_EQ(out.RowAt(r), expected[r]);
    }
  };

  check_pred(
      BinaryExpressionExp(ColumnValueExp("d1"), BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(3.0))),
      1U);
  check_pred(
      BinaryExpressionExp(ColumnValueExp("d1"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(3.0))),
      1U);
  check_pred(BinaryExpressionExp(ColumnValueExp("s1"), BinaryOperation::kEquals,
                                 ConstantValueExp(Value("k2"))),
             1U);
  check_pred(
      BinaryExpressionExp(ColumnValueExp("i1"), BinaryOperation::kGreaterThan,
                          ColumnValueExp("i2")),
      1U);
  check_pred(
      BinaryExpressionExp(ColumnValueExp("d1"), BinaryOperation::kNotEquals,
                          ColumnValueExp("d2")),
      1U);
  check_pred(BinaryExpressionExp(ColumnValueExp("s1"),
                                 BinaryOperation::kLessThanEquals,
                                 ColumnValueExp("s2")),
             1U);

  // Case-insensitive collation must bypass raw binary SIMD and match folded.
  check_pred(
      BinaryExpressionExp(ColumnValueExp("s1"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("K2").WithCollation(2))),
      0U);
}

TEST(DataChunkTest, CompactInt64ClosedRangePreservesOrderAndBoundaries) {
  std::vector<int64_t> values(140);
  for (size_t i = 0; i < values.size(); ++i) {
    values[i] = static_cast<int64_t>(i) - 70;
  }
  values[0] = std::numeric_limits<int64_t>::min();
  values[1] = std::numeric_limits<int64_t>::max();

  std::vector<uint32_t> positions;
  for (uint32_t i = 0; i < values.size(); i += 2) {
    positions.push_back(i);
  }
  positions.push_back(1);
  positions.push_back(3);

  const int64_t lower = -20;
  const int64_t upper = 25;
  std::vector<uint32_t> expected;
  for (uint32_t pos : positions) {
    if (values[pos] >= lower && values[pos] <= upper) {
      expected.push_back(pos);
    }
  }

  const uint32_t out = platform::CompactInt64ClosedRange(
      values.data(), positions.data(), static_cast<uint32_t>(positions.size()),
      lower, upper);
  positions.resize(out);

  EXPECT_EQ(positions, expected);
  EXPECT_EQ(platform::CompactInt64ClosedRange(values.data(), positions.data(),
                                              out, 10, -10),
            0U);
}

TEST(DataChunkTest, AppendFromNullWithMismatchedCollationPreservesTags) {
  ColumnVector ci_src(ValueType::kVarChar);
  ci_src.Append(Value("Alpha").WithCollation(
      static_cast<uint8_t>(Collation::kCaseInsensitive)));

  ColumnVector bin_null_src(ValueType::kVarChar);
  bin_null_src.Append(
      Value("Beta").WithCollation(static_cast<uint8_t>(Collation::kBinary)));
  bin_null_src.Append(Value());

  ColumnVector dst(ValueType::kVarChar);
  dst.AppendFrom(ci_src, 0);
  dst.AppendFrom(bin_null_src, 1);

  EXPECT_TRUE(dst.IsHeterogeneous());
  EXPECT_EQ(dst.ValueAt(0).Collation(),
            static_cast<uint8_t>(Collation::kCaseInsensitive));
  EXPECT_TRUE(dst.ValueAt(1).IsNull());
}

TEST(DataChunkTest, ResetAndRebindReusesColumnBuffersWhenTypesMatch) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar)});
  DataChunk dst(schema, 64);
  DataChunk src(schema, 32);
  for (int64_t i = 0; i < 32; ++i) {
    src.Append(Row({Value(i), Value("row_" + std::to_string(i))}),
               RowPosition());
  }
  dst.AppendChunk(src);
  const int64_t* initial_int_ptr = dst.ColumnAt(0).IntegerData().data();
  const size_t initial_int_cap = dst.ColumnAt(0).IntegerData().capacity();
  const size_t initial_str_cap = dst.ColumnAt(1).StringData().capacity();

  dst.Reset();
  dst.AppendChunk(src);
  const int64_t* after_append_ptr = dst.ColumnAt(0).IntegerData().data();
  const size_t after_append_int_cap = dst.ColumnAt(0).IntegerData().capacity();
  const size_t after_append_str_cap = dst.ColumnAt(1).StringData().capacity();

  dst.Reset(schema, 32);
  dst.AppendChunk(src);
  const int64_t* after_schema_reset_ptr = dst.ColumnAt(0).IntegerData().data();

  EXPECT_EQ(after_append_ptr, initial_int_ptr);
  EXPECT_EQ(after_append_int_cap, initial_int_cap);
  EXPECT_EQ(after_append_str_cap, initial_str_cap);
  EXPECT_EQ(after_schema_reset_ptr, initial_int_ptr);
  EXPECT_EQ(dst.Size(), 32U);
  EXPECT_EQ(dst.RowAt(15)[0], Value(int64_t{15}));
  EXPECT_EQ(dst.RowAt(15)[1], Value("row_15"));

  const Schema other_schema(
      "u", {Column("x", ValueType::kDouble), Column("y", ValueType::kInt64)});
  DataChunk other(other_schema, 4);
  other.Append(Row({Value(3.5), Value(int64_t{7})}), RowPosition());

  dst.Reset();
  dst.AppendChunk(other);

  ASSERT_EQ(dst.Size(), 1U);
  EXPECT_EQ(dst.ColumnAt(0).Type(), ValueType::kDouble);
  EXPECT_EQ(dst.ColumnAt(1).Type(), ValueType::kInt64);
  EXPECT_DOUBLE_EQ(dst.RowAt(0)[0].AsDouble(), 3.5);
  EXPECT_EQ(dst.RowAt(0)[1], Value(int64_t{7}));
}

TEST(DataChunkTest, AppendGatherRunsAccumulatesAcrossCalls) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  DataChunk src(schema, 64);
  for (int64_t i = 0; i < 64; ++i) {
    src.Append(Row({Value(i)}), RowPosition());
  }
  const std::vector<uint32_t> sel = {0,  1,  2,  3,  4,  5,  6,  7,
                                     16, 17, 18, 19, 20, 21, 22, 23};
  DataChunk dst(schema, 8);

  for (int round = 0; round < 20; ++round) {
    dst.AppendGather(src, sel.data(), sel.size());
  }

  ASSERT_EQ(dst.Size(), 20U * sel.size());
  EXPECT_EQ(dst.RowAt(0)[0], Value(int64_t{0}));
  EXPECT_EQ(dst.RowAt(8)[0], Value(int64_t{16}));
  EXPECT_EQ(dst.RowAt(dst.Size() - 1)[0], Value(int64_t{23}));
}

TEST(DataChunkTest, LazySelectionVectorComposeSliceAndMaterialize) {
  const Schema schema("t", {Column("id", ValueType::kInt64),
                            Column("tag", ValueType::kVarChar)});
  DataChunk chunk(schema, 32);
  for (int64_t i = 0; i < 32; ++i) {
    chunk.Append(Row({Value(i), Value("row_" + std::to_string(i))}),
                 RowPosition(1, static_cast<uint16_t>(i)));
  }

  std::vector<uint32_t> evens;
  for (uint32_t i = 0; i < 32; i += 2) {
    evens.push_back(i);
  }
  chunk.SetSelection(evens);
  ASSERT_TRUE(chunk.HasSelection());
  EXPECT_EQ(chunk.PhysicalSize(), 32U);
  EXPECT_EQ(chunk.Size(), 16U);
  EXPECT_EQ(chunk.RowAt(3)[0], Value(int64_t{6}));
  EXPECT_EQ(chunk.PositionAt(3).slot, 6U);

  const std::vector<uint32_t> subset = {2, 4, 6, 8, 10};
  chunk.ApplySelectionInPlace(subset);
  EXPECT_EQ(chunk.Size(), 5U);
  EXPECT_EQ(chunk.RowAt(0)[0], Value(int64_t{4}));
  EXPECT_EQ(chunk.RowAt(4)[0], Value(int64_t{20}));

  chunk.SliceInPlace(1, 3);
  EXPECT_TRUE(chunk.HasSelection());
  EXPECT_EQ(chunk.Size(), 3U);
  EXPECT_EQ(chunk.RowAt(0)[0], Value(int64_t{8}));
  EXPECT_EQ(chunk.RowAt(2)[0], Value(int64_t{16}));

  DataChunk copied;
  copied.AppendChunk(chunk);
  EXPECT_FALSE(copied.HasSelection());
  ASSERT_EQ(copied.Size(), 3U);
  EXPECT_EQ(copied.RowAt(0)[0], Value(int64_t{8}));
  EXPECT_EQ(copied.RowAt(1)[0], Value(int64_t{12}));
  EXPECT_EQ(copied.RowAt(2)[0], Value(int64_t{16}));

  DataChunk scratch;
  chunk.MaterializeSelection(&scratch);

  EXPECT_FALSE(chunk.HasSelection());
  EXPECT_EQ(chunk.Size(), 3U);
  EXPECT_EQ(chunk.PhysicalSize(), 3U);
  EXPECT_TRUE(chunk.HasNamedLayout(schema));
  EXPECT_EQ(chunk.ColumnAt(0).Size(), 3U);
  EXPECT_EQ(chunk.RowAt(0)[0], Value(int64_t{8}));
  EXPECT_EQ(chunk.RowAt(1)[1], Value("row_12"));
  EXPECT_EQ(chunk.PositionAt(2).slot, 16U);
}

TEST(DataChunkTest, ColumnVectorRecyclesBoundedHeapStringsAcrossReset) {
  ColumnVector col(ValueType::kVarChar, 32);
  for (int i = 0; i < 32; ++i) {
    col.Append(Value(std::string(96, static_cast<char>('a' + (i % 26)))));
  }
  col.Append(Value(std::string(2048, 'Z')));

  col.Reset();
  const size_t recycled_after_reset = col.RecycledStringCountForTest();
  for (int i = 0; i < 16; ++i) {
    col.Append(Value(std::string(80, static_cast<char>('A' + (i % 26)))));
  }
  const size_t recycled_after_reuse = col.RecycledStringCountForTest();

  EXPECT_EQ(recycled_after_reset, 32U);
  EXPECT_EQ(recycled_after_reuse, 16U);
  EXPECT_EQ(col.Size(), 16U);
  EXPECT_EQ(col.ValueAt(0), Value(std::string(80, 'A')));

  col.Reset();
  ASSERT_TRUE(col.RebindEmptyType(ValueType::kInt64, false));

  EXPECT_EQ(col.RecycledStringCountForTest(), 0U);
}

}  // namespace tinylamb
