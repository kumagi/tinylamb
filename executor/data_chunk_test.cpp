/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/data_chunk.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <limits>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/query_grant.hpp"
#include "common/value_type.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/selection.hpp"
#include "executor/simd_comparison.hpp"
#include "expression/binary_expression.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "expression/selection_vector.hpp"
#include "expression/unary_expression.hpp"
#include "expression/zone_map.hpp"
#include "gtest/gtest.h"
#include "table/lstable_bridge.hpp"
#include "type/column.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

TEST(DataChunkTest, StageArenaPreservesBorrowedSlicesAcrossSlabGrowth) {
  QueryMemoryCoordinator coordinator(nullptr);
  auto grant = coordinator.AcquireGrant(3 * StringArena::kDefaultSlabBytes);
  ASSERT_TRUE(grant.HasValue());
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics, &grant.Value());
  const std::string text(5000, 'a');

  {
    LambStageArena arena;
    const auto* empty = arena.Concat({}, {});
    const auto* small = arena.Concat("abcd", std::string_view("ef\0hijkl", 8));
    ASSERT_NE(small, nullptr);
    const auto* large = arena.Concat(small->View(), text);
    ASSERT_NE(large, nullptr);
    const auto* nested = arena.Concat("!", large->View().substr(0, 12));

    ASSERT_NE(empty, nullptr);
    EXPECT_TRUE(empty->View().empty());
    EXPECT_TRUE(small->IsInlined());
    EXPECT_EQ(small->View(), std::string_view("abcdef\0hijkl", 12));
    EXPECT_EQ(large->View(), std::string(small->View()) + text);
    ASSERT_NE(nested, nullptr);
    EXPECT_EQ(nested->View(), std::string_view("!abcdef\0hijkl", 13));
    EXPECT_EQ(reinterpret_cast<uintptr_t>(nested) % alignof(StringSlice), 0U);
    EXPECT_EQ(grant.Value().UsedBytes(), 3 * StringArena::kDefaultSlabBytes);
  }
  EXPECT_EQ(grant.Value().UsedBytes(), 0U);
}

TEST(DataChunkTest, StageArenaDenialIsStickyUntilReplay) {
  QueryMemoryCoordinator coordinator(nullptr);
  auto grant = coordinator.AcquireGrant(StringArena::kDefaultSlabBytes);
  ASSERT_TRUE(grant.HasValue());
  LambStageArena arena(&grant.Value());
  const auto* first = arena.Concat("before", " denial");
  ASSERT_NE(first, nullptr);

  const auto* denied =
      arena.Concat(std::string(StringArena::kDefaultSlabBytes, 'x'), {});

  EXPECT_EQ(denied, nullptr);
  EXPECT_EQ(arena.GetStatus(), Status::kMemoryLimitExceeded);
  EXPECT_EQ(first->View(), "before denial");
  EXPECT_EQ(arena.Concat("x", {}), nullptr);
  EXPECT_EQ(grant.Value().UsedBytes(), StringArena::kDefaultSlabBytes);
  arena.Reset();
  EXPECT_EQ(grant.Value().UsedBytes(), 0U);
  EXPECT_EQ(arena.GetStatus(), Status::kSuccess);
  EXPECT_NE(arena.Concat("after", " reset"), nullptr);
}

TEST(DataChunkTest, CompactionCountsOnlyWrittenSelections) {
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics);
  const Schema schema("t", {Column("id", ValueType::kInt64)});
  DataChunk chunk(schema, 4), scratch;
  auto fill = [&] {
    chunk.Reset();
    for (int64_t i = 0; i < 4; ++i)
      chunk.Append(Row({i == 2 ? Value() : Value(i)}),
                   RowPosition(1, static_cast<uint16_t>(i)));
  };
  fill();

  chunk.MaterializeSelection();
  chunk.SetSelection(std::array<uint32_t, 4>{0, 1, 2, 3});
  chunk.MaterializeSelection();
  chunk.SetSelection({});
  chunk.MaterializeSelection();
  EXPECT_EQ(metrics.Snapshot().selection_compactions, 0U);
  EXPECT_EQ(chunk.Size(), 0U);

  fill();
  chunk.SliceInPlace(1, 2);
  chunk.MaterializeSelection(&scratch);
  EXPECT_EQ(chunk.PositionAt(1).slot, 2U);
  EXPECT_EQ(metrics.Snapshot().compacted_bytes,
            2 * (sizeof(int64_t) + sizeof(RowPosition)) + sizeof(uint64_t));

  fill();
  chunk.SetSelection(std::array<uint32_t, 3>{3, 2, 3});
  chunk.MaterializeSelection(&scratch);
  chunk.MaterializeSelection(&scratch);
  EXPECT_EQ(chunk.PositionAt(2).slot, 3U);
  EXPECT_TRUE(chunk.RowAt(1)[0].IsNull());
  auto m = metrics.Snapshot();
  EXPECT_EQ(m.selection_compactions, 2U);
  EXPECT_EQ(m.compacted_rows, 5U);
  EXPECT_EQ(m.materialized_bytes, m.compacted_bytes);
  EXPECT_EQ(m.copied_bytes, m.materialized_bytes);
  EXPECT_EQ(m.compacted_bytes,
            5 * (sizeof(int64_t) + sizeof(RowPosition)) + 2 * sizeof(uint64_t));
}

TEST(DataChunkTest, WorkerCompactionsReachEachActiveScopeOnce) {
  OocQueryMetrics parent, child;
  {
    OocQueryScope outer(&parent), nested(&child), repeated(&parent);
    auto status = RunParallelTasks(12, [](size_t) {
      DataChunk chunk;
      chunk.Append(Row({Value(int64_t{0})}));
      chunk.Append(Row({Value(int64_t{1})}));
      chunk.SliceInPlace(1, 1);
      chunk.MaterializeSelection();
      (void)chunk.RowAt(0);
      OocQueryScope::RecordDecode(sizeof(int64_t));
    });
    ASSERT_EQ(status, Status::kSuccess);
  }

  OocQueryMetrics next;
  OocQueryScope scope(&next);
  EXPECT_EQ(parent.Snapshot().selection_compactions, 12U);
  EXPECT_EQ(child.Snapshot().compacted_rows, 12U);
  EXPECT_EQ(next.Snapshot().compacted_bytes, 0U);
  EXPECT_EQ(parent.Snapshot().row_conversions, 12U);
  EXPECT_EQ(child.Snapshot().row_conversions, 12U);
  EXPECT_EQ(parent.Snapshot().decoded_bytes, 12U * sizeof(int64_t));
  EXPECT_EQ(child.Snapshot().decoded_bytes, 12U * sizeof(int64_t));
  EXPECT_EQ(next.Snapshot().row_conversions, 0U);
  EXPECT_EQ(next.Snapshot().decoded_bytes, 0U);
}

TEST(DataChunkTest, GatherKeepsDictionaryAcrossRunsAndReleasesDroppedSlots) {
  auto dict = std::make_shared<const std::vector<std::string>>(
      std::vector<std::string>{"x", "a long dictionary entry"});
  std::weak_ptr<const std::vector<std::string>> weak = dict;
  const std::array<uint8_t, 4> codes{0, 1, 1, 0}, nulls{0, 0, 1, 0};
  ColumnVector src(ValueType::kVarChar), dst(ValueType::kVarChar);
  src.AppendDictCodeBatch(dict, codes.data(), nulls.data(), 4);
  const std::array<uint32_t, 3> selected{2, 1, 1};

  dst.AppendGatherFrom(src, selected.data(), 3);
  dst.AppendSlice(src, 0, 1);

  ASSERT_TRUE(src.HasDictCodes());
  ASSERT_TRUE(dst.HasDictCodes());
  EXPECT_TRUE(dst.IsNull(0));
  EXPECT_EQ(dst.StringViewAt(1), dict->at(1));
  EXPECT_EQ(dst.StringViewAt(2), dict->at(1));
  EXPECT_EQ(dst.StringViewAt(3), "x");
  DataChunk batch;
  ColumnVector ids(ValueType::kInt64);
  ids.SetConstant(Value(9), 4);
  batch.AdoptColumns({std::move(dst), std::move(ids)}, 4, nullptr, false);
  src.Reset();
  dict.reset();
  EXPECT_FALSE(weak.expired());
  batch.ProjectColumnsInPlace(std::array<size_t, 1>{1});
  EXPECT_TRUE(weak.expired());
  EXPECT_TRUE(batch.ColumnAt(0).IsConstant());
}

TEST(DataChunkTest, AppendingUnrelatedDictionariesPreservesValues) {
  ColumnVector dst(ValueType::kVarChar);
  for (const auto& str : {"one", "two"}) {
    auto dict = std::make_shared<const std::vector<std::string>>(
        std::vector<std::string>{str});
    ColumnVector src(ValueType::kVarChar);
    uint8_t code = 0;
    src.AppendDictCodeBatch(dict, &code, nullptr, 1);

    dst.AppendSlice(src, 0, 1);
  }

  EXPECT_EQ(dst.StringViewAt(0), "one");
  EXPECT_EQ(dst.StringViewAt(1), "two");
}

TEST(DataChunkTest, SuffixStatisticsCannotProveAdoptedPrefixNullFree) {
  ColumnVector col(ValueType::kInt64, 1);
  col.AppendNullBatch(1);
  DataChunk batch;
  batch.AdoptColumns({std::move(col)}, 1, nullptr, false);
  DataChunk tail;
  tail.Append(Row({Value(7)}));

  batch.AppendChunk(tail);

  EXPECT_TRUE(batch.ColumnAt(0).IsNull(0));
  const auto& zone = batch.ZoneMapAt(0);
  EXPECT_TRUE(!zone.Initialized() || zone.NullCount() == 1);
}

TEST(DataChunkTest, MatchesComposeLogicalSelectionsOnBothSides) {
  const Schema schema("t", {Column("v", ValueType::kInt64)});
  DataChunk left(schema, 3), right(schema, 3), out;
  for (int i = 0; i < 3; ++i) {
    left.Append(Row({Value(i)}));
    right.Append(Row({Value(10 + i)}), RowPosition(4, static_cast<slot_t>(i)));
  }
  left.SetSelection(std::array<uint32_t, 2>{2, 0});
  right.SetSelection(std::array<uint32_t, 2>{1, 2});
  const uint32_t li[] = {0, 1, 0}, ri[] = {1, 0, 0};

  out.AppendJoinedGather(left, right, JoinMatches{li, ri}, false);

  EXPECT_TRUE(left.HasSelection());
  EXPECT_TRUE(right.HasSelection());
  ASSERT_EQ(out.Size(), 3U);
  EXPECT_EQ(out.RowAt(0), Row({Value(2), Value(12)}));
  EXPECT_EQ(out.RowAt(1), Row({Value(0), Value(11)}));
  EXPECT_EQ(out.RowAt(2), Row({Value(2), Value(11)}));
  EXPECT_EQ(out.PositionAt(0), RowPosition(4, 2));
}

TEST(DataChunkTest, JoinedGatherMapsBothSidesAndKeepsPositions) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  DataChunk a(schema, 2), b(schema, 2), out;
  a.Append(Row({Value(1), Value("left")}), RowPosition(1, 2));
  b.Append(Row({Value(1), Value("right")}));
  b.Append(Row({Value(1), Value()}));
  const uint32_t left[] = {0, 0}, right[] = {1, 0};
  const size_t slots[] = {3, 1, 3};

  out.AppendJoinedGather(a, b, JoinMatches{left, right}, true, true, slots);

  EXPECT_EQ(out.RowAt(0), Row({Value(), Value("left"), Value()}));
  EXPECT_EQ(out.RowAt(1), Row({Value("right"), Value("left"), Value("right")}));
  EXPECT_EQ(out.PositionAt(1), RowPosition(1, 2));
}

TEST(DataChunkTest, JoinedGatherNullExtendsOuterRowsAndComposesOnce) {
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics);
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  DataChunk left(schema, 3), right(schema, 2), out;
  left.Append(Row({Value(1), Value("L0")}), RowPosition(2, 0));
  left.Append(Row({Value(2), Value("L1")}), RowPosition(2, 1));
  left.Append(Row({Value(3), Value("L2")}), RowPosition(2, 2));
  right.Append(Row({Value(1), Value("R0")}), RowPosition(5, 0));
  right.Append(Row({Value(3), Value("R1")}), RowPosition(5, 1));
  left.SetSelection(std::array<uint32_t, 2>{2, 0});
  const uint32_t li[] = {0, 1, kNullRowIndex};
  const uint32_t ri[] = {1, kNullRowIndex, 0};

  out.AppendJoinedGather(left, right, JoinMatches{li, ri}, true);

  ASSERT_EQ(out.Size(), 3U);
  EXPECT_EQ(out.RowAt(0), Row({Value(3), Value("L2"), Value(3), Value("R1")}));
  EXPECT_EQ(out.RowAt(1), Row({Value(1), Value("L0"), Value(), Value()}));
  EXPECT_EQ(out.RowAt(2), Row({Value(), Value(), Value(1), Value("R0")}));
  EXPECT_EQ(out.PositionAt(0), RowPosition(2, 2));
  EXPECT_EQ(out.PositionAt(1), RowPosition(2, 0));
  EXPECT_EQ(out.PositionAt(2), RowPosition());
  const auto snap = metrics.Snapshot();
  EXPECT_GT(snap.copied_bytes, 0U);
  EXPECT_EQ(snap.row_conversions, 3U);
}

TEST(DataChunkTest, UnifiedFormatTracksLifetimeAndComposeRowMapping) {
  ColumnVector col(ValueType::kInt64);
  col.Append(Value(int64_t{10}));
  col.Append(Value(int64_t{20}));
  col.Append(Value(int64_t{30}));
  const UnifiedVectorFormat uvf = col.ToUnifiedFormat();
  EXPECT_TRUE(uvf.IsValid());
  EXPECT_EQ(uvf.IntAt(1), 20);

  const uint32_t inner_idx[] = {2, 0, kNullRowIndex};
  const uint32_t outer_idx[] = {1, 0, 2, kNullRowIndex, 0};
  std::vector<uint32_t> composed;
  ComposeRowMapping(RowMapping{0, inner_idx}, outer_idx, &composed);
  ASSERT_EQ(composed.size(), 5U);
  EXPECT_EQ(composed[0], 0U);
  EXPECT_EQ(composed[1], 2U);
  EXPECT_EQ(composed[2], kNullRowIndex);
  EXPECT_EQ(composed[3], kNullRowIndex);
  EXPECT_EQ(composed[4], 2U);

  UnifiedVectorFormat null_ext = col.ToUnifiedFormat();
  null_ext.rows = RowMapping{0, composed.data()};
  EXPECT_FALSE(null_ext.IsNull(0));
  EXPECT_EQ(null_ext.IntAt(1), 30);
  EXPECT_TRUE(null_ext.IsNull(2));
  EXPECT_TRUE(null_ext.IsNull(3));

  col.Reset();
  EXPECT_FALSE(uvf.IsValid());
  EXPECT_FALSE(null_ext.IsValid());
}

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
  const Value typed = Value::Interval({.months = 24});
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
}

TEST(SelectionVectorTest, ToSelectionVector) {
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

TEST(DataChunkTest, IntegerBatchBoundsAccumulateAcrossNullGaps) {
  ColumnVector ints(ValueType::kInt64);
  ZoneMap stats;
  const std::array<int64_t, 4> values{13, -88, 27, 99};
  const std::array<uint8_t, 4> nulls{0, 1, 0, 1};
  const std::array<int64_t, 3> more{-4, 6, 22};

  ints.AppendIntBatch(ValueType::kInt64, false, values.data(), nulls.data(),
                      values.size(), &stats);
  ints.AppendIntBatch(ValueType::kInt64, false, more.data(), nullptr,
                      more.size(), &stats);

  EXPECT_EQ(stats.Minimum(), Value(-4));
  EXPECT_EQ(stats.Maximum(), Value(27));
  EXPECT_EQ(stats.ValueCount(), 5U);
  EXPECT_EQ(stats.NullCount(), 2U);
  EXPECT_TRUE(ints.IsNull(1));
  EXPECT_TRUE(ints.IsNull(3));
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
TEST(ZoneMapTest, StructValuesNeedNoCommonFieldOrdering) {
  ZoneMap map;
  const auto numeric = Value::Struct({{"field", Value(7)}});
  const auto text = Value::Struct({{"field", Value("abc")}});

  map.Add(numeric);
  map.Add(text);

  EXPECT_EQ(map.ValueCount(), 2U);
  EXPECT_FALSE(map.Minimum());
  EXPECT_FALSE(map.Maximum());
  EXPECT_TRUE(map.MayMatch(BinaryOperation::kEquals, numeric));
  EXPECT_TRUE(map.MayMatch(BinaryOperation::kEquals, text));
}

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

TEST(DataChunkTest, CompiledChainMatchesSeparateOperatorsOnWideInput) {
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
    std::vector<std::shared_ptr<PipelineOperator>> chain{
        std::make_shared<FilterOp>(pred, wide_schema),
        std::make_shared<ProjectOp>(proj_exprs, wide_schema)};
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView in_tile;
    ASSERT_EQ(TileViewFromDataChunk(input, arena, &in_tile), Status::kSuccess);
    TileView mid;
    TileView unfused_out;
    TileView fused_out;
    bool exhausted = false;

    constexpr int kIters = 20;
    const auto t0 = std::chrono::steady_clock::now();
    for (int it = 0; it < kIters; ++it) {
      arena.Reset();
      ASSERT_EQ(TileViewFromDataChunk(input, arena, &in_tile),
                Status::kSuccess);
      ASSERT_EQ(
          filter_op.ProcessTile(nullptr, in_tile, arena, &mid, &exhausted),
          Status::kSuccess);
      ASSERT_EQ(
          project_op.ProcessTile(nullptr, mid, arena, &unfused_out, &exhausted),
          Status::kSuccess);
    }
    const auto t1 = std::chrono::steady_clock::now();
    for (int it = 0; it < kIters; ++it) {
      fused_out = in_tile;
      ASSERT_EQ(ApplyOperatorChainTile(nullptr, chain, arena, &fused_out, &mid,
                                       &exhausted),
                Status::kSuccess);
    }
    const auto t2 = std::chrono::steady_clock::now();

    ASSERT_EQ(fused_out.Size(), unfused_out.Size()) << "sel_pct=" << sel_pct;
    if (!fused_out.Empty()) ASSERT_EQ(fused_out.ColumnCount(), 2U);
    for (uint32_t r = 0; r < fused_out.Size(); ++r) {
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

TEST(ValidityBitmapTest, ToSelectionVectorLargeBitmap) {
  constexpr size_t kN = 300;
  ValidityBitmap a(kN, false);
  for (size_t i = 0; i < kN; ++i) {
    if (i < 64 || (i % 3 == 0)) {
      a.SetBit(i);
    }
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

  chunk.SliceInPlace(1, 3);
  EXPECT_TRUE(chunk.HasSelection());
  EXPECT_EQ(chunk.Size(), 3U);
  EXPECT_EQ(chunk.RowAt(0)[0], Value(int64_t{2}));
  EXPECT_EQ(chunk.RowAt(2)[0], Value(int64_t{6}));

  DataChunk copied;
  copied.AppendChunk(chunk);
  EXPECT_FALSE(copied.HasSelection());
  ASSERT_EQ(copied.Size(), 3U);
  EXPECT_EQ(copied.RowAt(0)[0], Value(int64_t{2}));
  EXPECT_EQ(copied.RowAt(1)[0], Value(int64_t{4}));
  EXPECT_EQ(copied.RowAt(2)[0], Value(int64_t{6}));

  DataChunk scratch;
  chunk.MaterializeSelection(&scratch);

  EXPECT_FALSE(chunk.HasSelection());
  EXPECT_EQ(chunk.Size(), 3U);
  EXPECT_EQ(chunk.PhysicalSize(), 3U);
  EXPECT_TRUE(chunk.HasNamedLayout(schema));
  EXPECT_EQ(chunk.ColumnAt(0).Size(), 3U);
  EXPECT_EQ(chunk.RowAt(0)[0], Value(int64_t{2}));
  EXPECT_EQ(chunk.RowAt(1)[1], Value("row_4"));
  EXPECT_EQ(chunk.PositionAt(2).slot, 6U);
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

  EXPECT_GT(recycled_after_reset, 0U);
  EXPECT_EQ(recycled_after_reuse, recycled_after_reset);
  EXPECT_EQ(col.Size(), 16U);
  EXPECT_EQ(col.ValueAt(0), Value(std::string(80, 'A')));

  // Verify zero-copy slice survives source Reset() via shared arena retention.
  ColumnVector slice(ValueType::kVarChar, 8);
  slice.AppendSlice(col, 0, 8);
  col.Reset();
  col.Append(Value(std::string(80, 'x')));
  EXPECT_EQ(slice.StringViewAt(0), std::string(80, 'A'));
  EXPECT_EQ(col.StringViewAt(0), std::string(80, 'x'));

  col.Reset();
  ASSERT_TRUE(col.RebindEmptyType(ValueType::kInt64, false));

  EXPECT_EQ(col.RecycledStringCountForTest(), 0U);
}

TEST(DataChunkTest, StringSliceZeroPaddingAndEqualsAcrossLengths) {
  auto make_slice = [](std::string_view sv) {
    alignas(StringSlice) unsigned char dirty[sizeof(StringSlice)];
    std::memset(dirty, 0xA5, sizeof(dirty));
    StringSlice* placed = new (dirty)
        StringSlice(sv.size() <= StringSlice::kInlineLimit
                        ? StringSlice::MakeInline(sv)
                        : StringSlice::MakePointer(
                              sv.data(), static_cast<uint32_t>(sv.size())));
    StringSlice out;
    std::memcpy(&out, placed, sizeof(out));
    return out;
  };
  auto check_raw_padding = [](const StringSlice& s, size_t len) {
    std::array<unsigned char, sizeof(StringSlice)> raw{};
    std::memcpy(raw.data(), &s, raw.size());
    for (size_t i = 4U + len; i < raw.size(); ++i) {
      EXPECT_EQ(raw[i], 0U) << "len=" << len << " byte=" << i;
    }
  };

  alignas(StringSlice) unsigned char default_buf[sizeof(StringSlice)];
  std::memset(default_buf, 0xA5, sizeof(default_buf));
  const auto* def = new (default_buf) StringSlice();
  EXPECT_TRUE(def->IsInlined());
  EXPECT_TRUE(def->IsZeroPadded());
  EXPECT_TRUE(def->View().empty());
  check_raw_padding(*def, 0);
  EXPECT_TRUE(def->Equals(make_slice(std::string_view{})));

  ColumnVector varchar_col(ValueType::kVarChar, 36);
  ColumnVector bytes_col(ValueType::kBytes, 36);
  auto dict = std::make_shared<std::vector<std::string>>();
  for (size_t len = 0; len <= 16; ++len) {
    for (bool with_nuls : {false, true}) {
      SCOPED_TRACE(testing::Message()
                   << "len=" << len << " nuls=" << with_nuls);
      std::string text(len, '\0');
      for (size_t i = 0; i < len; ++i) {
        if (with_nuls && (i == 0 || i == len / 2 || i + 1 == len)) {
          text[i] = '\0';
        } else {
          text[i] = static_cast<char>(0x81U + ((i * 13U) & 0x3FU));
        }
      }
      const std::string copy(text.data(), text.size());
      const std::string plus_nul = text + '\0';

      const StringSlice a = make_slice(text);
      const StringSlice b = make_slice(copy);
      const StringSlice longer = make_slice(plus_nul);

      EXPECT_EQ(a.IsInlined(), len <= StringSlice::kInlineLimit);
      EXPECT_TRUE(a.IsZeroPadded());
      EXPECT_EQ(a.View(), std::string_view(text));
      EXPECT_TRUE(a.Equals(b));
      EXPECT_FALSE(a.Equals(longer));
      EXPECT_FALSE(longer.Equals(a));
      if (len <= StringSlice::kInlineLimit) {
        check_raw_padding(a, len);
        for (size_t pad = 4U + len; pad < sizeof(StringSlice); ++pad) {
          std::array<unsigned char, sizeof(StringSlice)> raw{};
          std::memcpy(raw.data(), &a, raw.size());
          raw[pad] = 0x01U;
          StringSlice corrupt;
          std::memcpy(&corrupt, raw.data(), raw.size());
          EXPECT_FALSE(corrupt.IsZeroPadded()) << "pad=" << pad;
        }
      } else {
        EXPECT_EQ(a.Data(), text.data());
        EXPECT_NE(a.Data(), b.Data());
      }
      for (size_t pos = 0; pos < len; ++pos) {
        std::string mutated = text;
        mutated[pos] = static_cast<char>(mutated[pos] ^ 0x01);
        const StringSlice m = make_slice(mutated);
        EXPECT_FALSE(a.Equals(m)) << "pos=" << pos;
        EXPECT_FALSE(m.Equals(a)) << "pos=" << pos;
      }

      varchar_col.Append(Value(std::string(text)));
      bytes_col.Append(Value::Bytes(text));
      dict->push_back(text);
    }
  }
  varchar_col.Append(Value{});
  bytes_col.Append(Value{});
  for (const StringSlice& s : varchar_col.StringSlices()) {
    EXPECT_TRUE(s.IsZeroPadded());
  }
  for (const StringSlice& s : bytes_col.StringSlices()) {
    EXPECT_TRUE(s.IsZeroPadded());
  }

  std::vector<uint8_t> codes(dict->size() + 1, 0);
  std::vector<uint8_t> nulls(dict->size() + 1, 0);
  for (size_t i = 0; i < dict->size(); ++i) {
    codes[i] = static_cast<uint8_t>(i);
  }
  nulls.back() = 1;
  ColumnVector dict_col(ValueType::kVarChar, codes.size());
  dict_col.AppendDictCodeBatch(dict, codes.data(), nulls.data(), codes.size());
  for (const StringSlice& s : dict_col.StringSlices()) {
    EXPECT_TRUE(s.IsZeroPadded());
  }
}

TEST(DataChunkTest, Decimal64And128PhysicalStorageAndBoundaries) {
  auto expect_exact = [](const Numeric128& actual, const Numeric128& expected) {
    EXPECT_EQ(actual.RawHi(), expected.RawHi());
    EXPECT_EQ(actual.RawLo(), expected.RawLo());
    EXPECT_EQ(actual.Scale(), expected.Scale());
  };

  EXPECT_TRUE(IsValidDecimal64Unscaled(0));
  EXPECT_TRUE(IsValidDecimal64Unscaled(kDecimal64MaxUnscaled));
  EXPECT_TRUE(IsValidDecimal64Unscaled(kDecimal64MinUnscaled));
  EXPECT_FALSE(IsValidDecimal64Unscaled(kDecimal64MaxUnscaled + 1));
  EXPECT_FALSE(IsValidDecimal64Unscaled(kDecimal64MinUnscaled - 1));
  EXPECT_FALSE(IsValidDecimal64Unscaled(std::numeric_limits<int64_t>::max()));
  EXPECT_FALSE(IsValidDecimal64Unscaled(std::numeric_limits<int64_t>::min()));

  constexpr uint64_t kPow38Hi = 0x4b3b4ca85a86c47aULL;
  constexpr uint64_t kPow38Lo = 0x098a224000000000ULL;
  const Decimal128Bits max_d128{kPow38Lo - 1ULL,
                                static_cast<int64_t>(kPow38Hi)};
  const Decimal128Bits min_d128{~(kPow38Lo - 1ULL) + 1ULL,
                                static_cast<int64_t>(~kPow38Hi)};
  const Decimal128Bits over_pos{kPow38Lo, static_cast<int64_t>(kPow38Hi)};
  const Decimal128Bits over_neg{~kPow38Lo + 1ULL,
                                static_cast<int64_t>(~kPow38Hi)};
  EXPECT_TRUE(IsValidDecimal128Bits({0, 0}));
  EXPECT_TRUE(IsValidDecimal128Bits(max_d128));
  EXPECT_TRUE(IsValidDecimal128Bits(min_d128));
  EXPECT_FALSE(IsValidDecimal128Bits(over_pos));
  EXPECT_FALSE(IsValidDecimal128Bits(over_neg));
  EXPECT_FALSE(IsValidDecimal128Bits({0, std::numeric_limits<int64_t>::min()}));
  EXPECT_FALSE(IsValidDecimal128Bits({std::numeric_limits<uint64_t>::max(),
                                      std::numeric_limits<int64_t>::max()}));

  const Numeric128 zero_s2 = Numeric128::Zero(2);
  const Numeric128 max64_s2 = Decimal64ToNumeric(kDecimal64MaxUnscaled, 2);
  const Numeric128 min64_s2 = Decimal64ToNumeric(kDecimal64MinUnscaled, 2);
  const Numeric128 over64_s2 = Numeric128::FromRaw(
      0, static_cast<uint64_t>(kDecimal64MaxUnscaled) + 1, 2);
  const Numeric128 under64_s2 = Numeric128::FromRaw(
      -1, static_cast<uint64_t>(kDecimal64MinUnscaled) - 1, 2);
  const Numeric128 max128_s2 = max_d128.ToNumeric(2);
  const Numeric128 min128_s2 = min_d128.ToNumeric(2);
  const Numeric128 mixed_s1 = Decimal64ToNumeric(15, 1);

  int64_t fitted = 0;
  EXPECT_TRUE(FitsDecimal64(max64_s2, &fitted));
  EXPECT_EQ(fitted, kDecimal64MaxUnscaled);
  EXPECT_TRUE(FitsDecimal64(min64_s2, &fitted));
  EXPECT_EQ(fitted, kDecimal64MinUnscaled);
  EXPECT_FALSE(FitsDecimal64(over64_s2));
  EXPECT_FALSE(FitsDecimal64(under64_s2));

  ColumnVector col(ValueType::kNumeric, 16);
  EXPECT_EQ(col.GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_EQ(col.DecimalScale(), kUnspecifiedDecimalScale);
  EXPECT_EQ(col.BufferBytes(), 0U);
  EXPECT_EQ(col.NestedData().capacity(), 0U);

  col.Append(Value{});
  col.AppendNullBatch(2);
  EXPECT_EQ(col.Size(), 3U);
  EXPECT_EQ(col.GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_TRUE(col.NestedData().empty());
  for (size_t i = 0; i < 3; ++i) {
    EXPECT_TRUE(col.IsNull(i));
    EXPECT_TRUE(col.ValueAt(i).IsNull());
  }

  col.Append(Value::Numeric(zero_s2));
  col.Append(Value::Numeric(max64_s2));
  col.Append(Value::Numeric(min64_s2));
  EXPECT_EQ(col.GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(col.DecimalScale(), 2U);
  EXPECT_TRUE(col.NestedData().empty());
  EXPECT_TRUE(col.Decimal128Data().empty());
  EXPECT_EQ(col.IntegerData().size(), 6U);
  EXPECT_EQ(col.BufferBytes(), 6U * sizeof(int64_t) + sizeof(uint64_t));
  {
    const UnifiedVectorFormat uvf = col.ToUnifiedFormat();
    EXPECT_EQ(uvf.decimal_layout, DecimalLayout::kDec64);
    EXPECT_EQ(uvf.decimal_scale, 2U);
    ASSERT_NE(uvf.ints, nullptr);
    EXPECT_TRUE(uvf.IsNull(0));
    expect_exact(uvf.NumericAt(3), zero_s2);
    expect_exact(uvf.NumericAt(4), max64_s2);
    expect_exact(uvf.NumericAt(5), min64_s2);
  }

  col.Append(Value::Numeric(over64_s2));
  EXPECT_EQ(col.GetDecimalLayout(), DecimalLayout::kDec128);
  EXPECT_EQ(col.DecimalScale(), 2U);
  EXPECT_EQ(col.IntegerData().capacity(), 0U);
  EXPECT_TRUE(col.NestedData().empty());
  EXPECT_EQ(col.Decimal128Data().size(), 7U);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(col.Decimal128Data().data()) % 16U, 0U);
  EXPECT_EQ(col.BufferBytes(), 7U * sizeof(Decimal128Bits) + sizeof(uint64_t));

  col.Append(Value::Numeric(under64_s2));
  col.Append(Value::Numeric(min128_s2));
  col.Append(Value::Numeric(max128_s2));
  EXPECT_EQ(col.GetDecimalLayout(), DecimalLayout::kDec128);
  {
    const UnifiedVectorFormat uvf = col.ToUnifiedFormat();
    EXPECT_EQ(uvf.decimal_layout, DecimalLayout::kDec128);
    EXPECT_EQ(uvf.decimal_scale, 2U);
    ASSERT_NE(uvf.decimals128, nullptr);
    expect_exact(uvf.NumericAt(4), max64_s2);
    expect_exact(uvf.NumericAt(5), min64_s2);
    expect_exact(uvf.NumericAt(6), over64_s2);
    expect_exact(uvf.NumericAt(7), under64_s2);
    expect_exact(uvf.NumericAt(8), min128_s2);
    expect_exact(uvf.NumericAt(9), max128_s2);
  }

  col.Append(Value::Numeric(mixed_s1));
  EXPECT_EQ(col.Type(), ValueType::kNumeric);
  EXPECT_FALSE(col.IsHeterogeneous());
  EXPECT_EQ(col.GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_EQ(col.DecimalScale(), kUnspecifiedDecimalScale);
  EXPECT_EQ(col.IntegerData().capacity(), 0U);
  EXPECT_EQ(col.Decimal128Data().capacity(), 0U);
  EXPECT_EQ(col.NestedData().size(), 11U);
  EXPECT_TRUE(col.IsNull(0));
  EXPECT_TRUE(col.IsNull(2));
  expect_exact(col.ValueAt(3).AsNumeric(), zero_s2);
  expect_exact(col.ValueAt(4).AsNumeric(), max64_s2);
  expect_exact(col.ValueAt(9).AsNumeric(), max128_s2);
  expect_exact(col.ValueAt(10).AsNumeric(), mixed_s1);

  ColumnVector big(ValueType::kNumeric, 4);
  big.Append(Value{});
  const Numeric128 s10 = Decimal64ToNumeric(123, 10);
  const Numeric128 s38 = Decimal64ToNumeric(-7, 38);
  big.Append(Value::Numeric(s10));
  big.Append(Value::Numeric(s38));
  EXPECT_EQ(big.Type(), ValueType::kNumeric);
  EXPECT_FALSE(big.IsHeterogeneous());
  EXPECT_EQ(big.GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_EQ(big.NestedData().size(), 3U);
  EXPECT_TRUE(big.IsNull(0));
  expect_exact(big.NumericAt(1), s10);
  expect_exact(big.NumericAt(2), s38);

  ColumnVector big_after_d64(ValueType::kNumeric, 4);
  big_after_d64.Append(Value::Numeric(max64_s2));
  EXPECT_EQ(big_after_d64.GetDecimalLayout(), DecimalLayout::kDec64);
  big_after_d64.Append(Value::Numeric(s10));
  EXPECT_EQ(big_after_d64.GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_FALSE(big_after_d64.IsHeterogeneous());
  expect_exact(big_after_d64.NumericAt(0), max64_s2);
  expect_exact(big_after_d64.NumericAt(1), s10);

  for (const Numeric128& seed : {max64_s2, max128_s2}) {
    ColumnVector het(ValueType::kNumeric, 4);
    het.SetAllowHeterogeneous(true);
    het.Append(Value::Numeric(seed));
    het.Append(Value(int64_t{42}));
    EXPECT_TRUE(het.IsHeterogeneous());
    EXPECT_EQ(het.GetDecimalLayout(), DecimalLayout::kNone);
    EXPECT_EQ(het.DecimalScale(), kUnspecifiedDecimalScale);
    expect_exact(het.ValueAt(0).AsNumeric(), seed);
    EXPECT_EQ(het.ValueAt(1), Value(int64_t{42}));
  }

  ColumnVector reset_col(ValueType::kNumeric, 4);
  reset_col.Append(Value::Numeric(max128_s2));
  EXPECT_EQ(reset_col.GetDecimalLayout(), DecimalLayout::kDec128);
  reset_col.Reset();
  EXPECT_EQ(reset_col.GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_EQ(reset_col.DecimalScale(), kUnspecifiedDecimalScale);
  EXPECT_EQ(reset_col.BufferBytes(), 0U);
  ASSERT_TRUE(reset_col.RebindEmptyType(ValueType::kInt64, false));
  EXPECT_EQ(reset_col.Decimal128Data().capacity(), 0U);
}

TEST(DataChunkTest, DecimalSchemaHintsConstantsSliceGatherAndBatchAppend) {
  auto make_num_col = [](const char* name, DeclaredNumericKind kind, uint8_t p,
                         uint8_t s) {
    Column c(name, ValueType::kNumeric);
    c.SetDeclaredNumericKind(kind);
    c.SetNumericParameters(p, s);
    return c;
  };
  const Schema schema(
      "t", {make_num_col("d15_2", DeclaredNumericKind::kNumeric, 15, 2),
            make_num_col("d18_9", DeclaredNumericKind::kNumeric, 18, 9),
            make_num_col("d19_4", DeclaredNumericKind::kNumeric, 19, 4),
            make_num_col("d38_9", DeclaredNumericKind::kNumeric, 38, 9),
            make_num_col("bn", DeclaredNumericKind::kBigNumeric, 38, 12),
            Column("plain", ValueType::kNumeric)});

  DataChunk hinted(schema, 32);
  EXPECT_EQ(hinted.ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(hinted.ColumnAt(0).DecimalScale(), 2U);
  EXPECT_GE(hinted.ColumnAt(0).IntegerData().capacity(), 32U);
  EXPECT_EQ(hinted.ColumnAt(0).NestedData().capacity(), 0U);
  EXPECT_EQ(hinted.ColumnAt(1).GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(hinted.ColumnAt(1).DecimalScale(), 9U);
  EXPECT_EQ(hinted.ColumnAt(2).GetDecimalLayout(), DecimalLayout::kDec128);
  EXPECT_EQ(hinted.ColumnAt(2).DecimalScale(), 4U);
  EXPECT_GE(hinted.ColumnAt(2).Decimal128Data().capacity(), 32U);
  EXPECT_EQ(hinted.ColumnAt(2).NestedData().capacity(), 0U);
  EXPECT_EQ(hinted.ColumnAt(3).GetDecimalLayout(), DecimalLayout::kDec128);
  EXPECT_EQ(hinted.ColumnAt(3).DecimalScale(), 9U);
  EXPECT_EQ(hinted.ColumnAt(4).GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_EQ(hinted.ColumnAt(5).GetDecimalLayout(), DecimalLayout::kNone);

  // Hinted column with allow_heterogeneous=false rebinds scale while all-NULL,
  // then safely demotes to nested_ on a later mixed scale.
  ColumnVector& c0 = hinted.ColumnAt(0);
  c0.Append(Value{});
  c0.Append(Value::Numeric(Decimal64ToNumeric(5, 0)));
  EXPECT_EQ(c0.GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(c0.DecimalScale(), 0U);
  c0.Append(Value::Numeric(Decimal64ToNumeric(125, 2)));
  EXPECT_EQ(c0.GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_FALSE(c0.IsHeterogeneous());
  EXPECT_TRUE(hinted.HasLayout(schema));
  EXPECT_EQ(c0.NumericAt(1).Scale(), 0U);
  EXPECT_EQ(c0.NumericAt(2).Scale(), 2U);

  ASSIGN_OR_ASSERT_FAIL(Numeric128, wide_s2,
                        Numeric128::Parse("12345678901234567890.25", 38, 2));
  const Numeric128 small_s2 = Decimal64ToNumeric(-425, 2);
  const Numeric128 big_s12 = Decimal64ToNumeric(99, 12);

  for (const auto& [val, want_layout, want_bytes] :
       std::array<std::tuple<Numeric128, DecimalLayout, size_t>, 3>{
           {{small_s2, DecimalLayout::kDec64, sizeof(int64_t)},
            {wide_s2, DecimalLayout::kDec128, sizeof(Decimal128Bits)},
            {big_s12, DecimalLayout::kNone, sizeof(Value)}}}) {
    ColumnVector cv(ValueType::kNumeric, 0);
    cv.SetConstant(Value::Numeric(val), 10);
    EXPECT_TRUE(cv.IsConstant());
    EXPECT_EQ(cv.GetDecimalLayout(), want_layout);
    EXPECT_EQ(cv.BufferBytes(), want_bytes);
    const UnifiedVectorFormat uvf = cv.ToUnifiedFormat();
    EXPECT_EQ(uvf.format, VectorFormat::kConstant);
    EXPECT_EQ(uvf.decimal_layout, want_layout);
    EXPECT_EQ(uvf.NumericAt(7), val);
    EXPECT_EQ(cv.NumericAt(9).Scale(), val.Scale());
    EXPECT_TRUE(cv.IsConstant());
    cv.MaterializeConstant();
    EXPECT_FALSE(cv.IsConstant());
    EXPECT_EQ(cv.BufferBytes(), 10U * want_bytes);
    EXPECT_EQ(cv.ValueAt(9).AsNumeric(), val);
    EXPECT_EQ(cv.ValueAt(9).AsNumeric().Scale(), val.Scale());
  }

  ColumnVector empty_const(ValueType::kNumeric, 0);
  empty_const.SetConstant(Value::Numeric(small_s2), 0);
  EXPECT_EQ(empty_const.Size(), 0U);
  EXPECT_EQ(empty_const.Type(), ValueType::kNumeric);
  EXPECT_EQ(empty_const.GetDecimalLayout(), DecimalLayout::kNone);

  ColumnVector src64(ValueType::kNumeric, 4);
  const int64_t raw64[] = {100, 0, -250, 999};
  const uint8_t nulls64[] = {0, 1, 0, 0};
  ZoneMap zm64;
  src64.AppendDecimal64Batch(2, raw64, nulls64, 4, &zm64);
  EXPECT_EQ(src64.GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(zm64.NullCount(), 1U);
  EXPECT_EQ(zm64.ValueCount(), 3U);

  ColumnVector inferred(ValueType::kNull, 0);
  inferred.AppendNullBatch(2);
  inferred.AppendSlice(src64, 1, 3);
  EXPECT_EQ(inferred.Type(), ValueType::kNumeric);
  EXPECT_EQ(inferred.GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(inferred.DecimalScale(), 2U);
  EXPECT_TRUE(inferred.IsNull(0));
  EXPECT_TRUE(inferred.IsNull(2));
  EXPECT_EQ(inferred.NumericAt(3), Decimal64ToNumeric(-250, 2));
  EXPECT_EQ(inferred.NumericAt(4), Decimal64ToNumeric(999, 2));

  ColumnVector all_null_num(ValueType::kNumeric, 0);
  all_null_num.AppendNullBatch(2);
  inferred.AppendRange(all_null_num);
  EXPECT_EQ(inferred.Size(), 7U);
  EXPECT_EQ(inferred.GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_TRUE(inferred.IsNull(5));
  EXPECT_TRUE(inferred.IsNull(6));

  const uint32_t sel[] = {3, kNullRowIndex, 0, 1};
  ColumnVector gathered(ValueType::kNumeric, 4);
  gathered.AppendGatherFrom(src64, sel, 4);
  EXPECT_EQ(gathered.GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(gathered.NumericAt(0), Decimal64ToNumeric(999, 2));
  EXPECT_TRUE(gathered.IsNull(1));
  EXPECT_EQ(gathered.NumericAt(2), Decimal64ToNumeric(100, 2));
  EXPECT_TRUE(gathered.IsNull(3));

  // Self-append and kDec64 -> kDec128 batch widening + mixed-scale demotion.
  gathered.AppendSlice(gathered, 0, 2);
  EXPECT_EQ(gathered.Size(), 6U);
  EXPECT_EQ(gathered.NumericAt(4), Decimal64ToNumeric(999, 2));
  EXPECT_TRUE(gathered.IsNull(5));

  const Decimal128Bits raw128[] = {Decimal128Bits::FromNumeric(wide_s2), {}};
  const uint8_t nulls128[] = {0, 1};
  ZoneMap zm128;
  gathered.AppendDecimal128Batch(2, raw128, nulls128, 2, &zm128);
  EXPECT_EQ(gathered.GetDecimalLayout(), DecimalLayout::kDec128);
  EXPECT_EQ(gathered.DecimalScale(), 2U);
  EXPECT_EQ(gathered.NumericAt(6), wide_s2);
  EXPECT_TRUE(gathered.IsNull(7));
  EXPECT_EQ(zm128.ValueCount(), 1U);
  EXPECT_EQ(zm128.NullCount(), 1U);

  ColumnVector src_s3(ValueType::kNumeric, 2);
  src_s3.Append(Value::Numeric(Decimal64ToNumeric(7, 3)));
  ColumnVector mixed(ValueType::kNumeric, 4);
  mixed.AppendSlice(src64, 0, 1);
  mixed.AppendRange(src_s3);
  EXPECT_EQ(mixed.GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_EQ(mixed.NumericAt(0).Scale(), 2U);
  EXPECT_EQ(mixed.NumericAt(1).Scale(), 3U);

  // Concurrent read-only access on const packed ColumnVector never mutates it.
  const ColumnVector& ro = gathered;
  std::atomic<size_t> mismatches{0};
  ASSERT_EQ(
      RunParallelTasks(8,
                       [&](size_t) {
                         const UnifiedVectorFormat uvf = ro.ToUnifiedFormat();
                         if (uvf.NumericAt(0) != Decimal64ToNumeric(999, 2) ||
                             ro.NumericAt(6) != wide_s2 || !ro.IsNull(1) ||
                             !ro.NestedData().empty()) {
                           mismatches.fetch_add(1, std::memory_order_relaxed);
                         }
                       }),
      Status::kSuccess);
  EXPECT_EQ(mismatches.load(), 0U);
  EXPECT_TRUE(ro.NestedData().empty());
}

TEST(DataChunkTest, JsonValuePromotesToHeterogeneousAndRejectsBindStageInputs) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const auto expr = BinaryExpressionExp(
      ColumnValueExp("t.s"), BinaryOperation::kEquals, ColumnValueExp("t.s"));
  const auto item = LambProjectionStage::Match(0, expr, schema);
  ASSERT_TRUE(item.has_value());

  const Value json_val = Value("{\"a\":1}").WithJson();
  ASSERT_TRUE(json_val.IsJson());

  for (int mode = 0; mode < 3; ++mode) {
    SCOPED_TRACE(mode);
    ColumnVector col(ValueType::kVarChar, 4);
    if (mode == 0) {
      col.Append(json_val);
    } else if (mode == 1) {
      col.Append(Value("plain"));
      col.Append(json_val);
    } else {
      col.SetConstant(json_val, 2);
    }
    EXPECT_TRUE(col.IsHeterogeneous());
    EXPECT_TRUE(col.ValueAt(mode == 1 ? 1 : 0).IsJson());
    EXPECT_EQ(col.ColumnCollation(), Collation::kNone);

    const size_t rows = col.Size();
    std::vector<ColumnVector> cols;
    cols.push_back(std::move(col));
    DataChunk chunk;
    chunk.AdoptColumns(std::move(cols), rows);
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    ASSERT_EQ(TileViewFromDataChunk(chunk, arena, &tile), Status::kSuccess);
    std::vector<LambScalar::Input> views;
    EXPECT_FALSE(BindStageInputs(tile, *item, views));
  }

  ColumnVector ci_col(ValueType::kVarChar, 2);
  ci_col.Append(Value("abc").WithCollation(
      static_cast<uint8_t>(Collation::kCaseInsensitive)));
  EXPECT_FALSE(ci_col.IsHeterogeneous());
  EXPECT_EQ(ci_col.ColumnCollation(), Collation::kCaseInsensitive);
  EXPECT_FALSE(ci_col.HasMixedCollation());
  ci_col.Append(Value("def"));
  EXPECT_TRUE(ci_col.IsHeterogeneous());
  EXPECT_TRUE(ci_col.HasMixedCollation());
}

TEST(DataChunkTest, BindStageInputsPackedDecimalDirectAndAllNull) {
  const Schema num_schema(
      "t",
      {Column("a", ValueType::kNumeric), Column("b", ValueType::kNumeric),
       Column("c", ValueType::kNumeric), Column("d", ValueType::kNumeric)});
  const auto a = ColumnValueExp("t.a");
  const auto b = ColumnValueExp("t.b");
  const auto c = ColumnValueExp("t.c");
  const auto d = ColumnValueExp("t.d");
  const auto add_aa = LambProjectionStage::Match(
      0, BinaryExpressionExp(a, BinaryOperation::kAdd, a), num_schema);
  const auto add_bc = LambProjectionStage::Match(
      0, BinaryExpressionExp(b, BinaryOperation::kAdd, c), num_schema);
  const auto add_cd = LambProjectionStage::Match(
      0, BinaryExpressionExp(c, BinaryOperation::kAdd, d), num_schema);
  ASSERT_TRUE(add_aa.has_value());
  ASSERT_TRUE(add_bc.has_value());
  ASSERT_TRUE(add_cd.has_value());

  ASSIGN_OR_ASSERT_FAIL(Numeric128, wide,
                        Numeric128::Parse("12345678901234567890.1234", 38, 4));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, hi_scale,
                        Numeric128::Parse("1.000000000005", 38, 12));
  DataChunk chunk(num_schema, 4);
  chunk.Append(Row({Value::Numeric(Decimal64ToNumeric(125, 2)),
                    Value::Numeric(wide), Value{}, Value::Numeric(hi_scale)}));
  chunk.Append(Row({Value{}, Value{}, Value{}, Value{}}));
  chunk.Append(Row({Value::Numeric(Decimal64ToNumeric(-50, 2)),
                    Value::Numeric(wide), Value{}, Value::Numeric(hi_scale)}));
  ASSERT_EQ(chunk.ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec64);
  ASSERT_EQ(chunk.ColumnAt(1).GetDecimalLayout(), DecimalLayout::kDec128);
  ASSERT_EQ(chunk.ColumnAt(2).GetDecimalLayout(), DecimalLayout::kNone);
  ASSERT_TRUE(chunk.ColumnAt(2).NestedData().empty());
  ASSERT_EQ(chunk.ColumnAt(3).GetDecimalLayout(), DecimalLayout::kNone);
  ASSERT_EQ(chunk.ColumnAt(3).NestedData().size(), 3U);

  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSERT_EQ(TileViewFromDataChunk(chunk, arena, &tile), Status::kSuccess);

  // Without a DecimalInput sink, packed kDec64/kDec128 columns are rejected so
  // callers running a default all-kNone kernel cannot misread packed buffers.
  std::vector<LambScalar::Input> no_dec_views;
  EXPECT_FALSE(BindStageInputs(tile, *add_aa, no_dec_views));
  EXPECT_TRUE(no_dec_views.empty());
  EXPECT_FALSE(BindStageInputs(tile, *add_bc, no_dec_views));
  EXPECT_TRUE(no_dec_views.empty());
  // All-NULL and boxed kNone columns stay valid without decimals.
  ASSERT_TRUE(tile.Col(2).IsAllNull());
  ASSERT_TRUE(BindStageInputs(tile, *add_cd, no_dec_views));
  ASSERT_EQ(no_dec_views.size(), 2U);
  EXPECT_EQ(no_dec_views[0].values, tile.Col(2).data);
  EXPECT_NE(no_dec_views[0].nulls, nullptr);
  EXPECT_EQ(no_dec_views[1].values, tile.Col(3).data);
  {
    ASSIGN_OR_ASSERT_FAIL(
        TileColumnView, null_col,
        TileColumnView::MakeConstNull(
            ValueType::kNumeric, PhysType{.kind = PhysTypeKind::kBoxedValue}, 3,
            arena));
    TileView const_null_tile;
    const_null_tile.SetColumns(
        3, {tile.Col(0), tile.Col(1), null_col, tile.Col(3)});
    std::vector<LambScalar::Input> cn_views;
    ASSERT_TRUE(BindStageInputs(const_null_tile, *add_cd, cn_views));
    EXPECT_EQ(cn_views[0].values, nullptr);
    EXPECT_NE(cn_views[0].nulls, nullptr);
  }

  // With a DecimalInput sink, packed columns bind directly without boxing.
  std::vector<LambScalar::Input> views;
  std::vector<LambScalar::DecimalInput> decimals;
  ASSERT_TRUE(BindStageInputs(tile, *add_aa, views, &decimals));
  const size_t first_views = views.size();
  ASSERT_GE(first_views, 1U);
  ASSERT_EQ(decimals.size(), first_views);
  for (size_t i = 0; i < first_views; ++i) {
    EXPECT_EQ(views[i].values, tile.Col(0).data);
    EXPECT_EQ(decimals[i],
              (LambScalar::DecimalInput{DecimalLayout::kDec64, 2}));
  }

  const size_t bc_base = views.size();
  ASSERT_TRUE(BindStageInputs(tile, *add_bc, views, &decimals));
  ASSERT_EQ(views.size(), bc_base + 2U);
  ASSERT_EQ(decimals.size(), bc_base + 2U);
  EXPECT_EQ(views[bc_base].values, tile.Col(1).data);
  EXPECT_EQ(decimals[bc_base],
            (LambScalar::DecimalInput{DecimalLayout::kDec128, 4}));
  EXPECT_EQ(views[bc_base + 1].values, tile.Col(2).data);
  EXPECT_NE(views[bc_base + 1].nulls, nullptr);
  EXPECT_EQ(decimals[bc_base + 1], LambScalar::DecimalInput{});

  const size_t cd_base = views.size();
  ASSERT_TRUE(BindStageInputs(tile, *add_cd, views, &decimals));
  ASSERT_EQ(views.size(), cd_base + 2U);
  EXPECT_EQ(views[cd_base].values, tile.Col(2).data);
  EXPECT_EQ(views[cd_base + 1].values, tile.Col(3).data);
  EXPECT_EQ(decimals[cd_base], LambScalar::DecimalInput{});
  EXPECT_EQ(decimals[cd_base + 1], LambScalar::DecimalInput{});

  // Rollback leaves prior entries intact when a later call fails.
  const size_t saved = views.size();
  EXPECT_FALSE(BindStageInputs(tile, *add_aa, views, nullptr));
  EXPECT_EQ(views.size(), saved);

  // Packed and uncommitted all-NULL columns never materialize NestedData().
  EXPECT_TRUE(chunk.ColumnAt(0).NestedData().empty());
  EXPECT_TRUE(chunk.ColumnAt(1).NestedData().empty());
  EXPECT_TRUE(chunk.ColumnAt(2).NestedData().empty());

  // 0-row declared packed column retains its (layout, scale) rather than kNone.
  Column dec_col("a", ValueType::kNumeric);
  dec_col.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  dec_col.SetNumericParameters(10, 3);
  const Schema hinted_schema("t", {dec_col, Column("b", ValueType::kNumeric),
                                   Column("c", ValueType::kNumeric),
                                   Column("d", ValueType::kNumeric)});
  DataChunk empty_chunk(hinted_schema, 0);
  ASSERT_EQ(empty_chunk.ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec64);
  ASSERT_EQ(empty_chunk.ColumnAt(0).DecimalScale(), 3U);
  TileView empty_tile;
  ASSERT_EQ(TileViewFromDataChunk(empty_chunk, arena, &empty_tile),
            Status::kSuccess);
  std::vector<LambScalar::Input> empty_views;
  std::vector<LambScalar::DecimalInput> empty_decimals;
  EXPECT_FALSE(BindStageInputs(empty_tile, *add_aa, empty_views));
  ASSERT_TRUE(
      BindStageInputs(empty_tile, *add_aa, empty_views, &empty_decimals));
  ASSERT_EQ(empty_decimals.size(), first_views);
  EXPECT_EQ(empty_decimals[0],
            (LambScalar::DecimalInput{DecimalLayout::kDec64, 3}));

  // Non-numeric inputs emit default kNone DecimalInput specs.
  const Schema int_schema("ti", {Column("x", ValueType::kInt64)});
  const auto add_xx = LambProjectionStage::Match(
      0,
      BinaryExpressionExp(ColumnValueExp("ti.x"), BinaryOperation::kAdd,
                          ColumnValueExp("ti.x")),
      int_schema);
  ASSERT_TRUE(add_xx.has_value());
  DataChunk int_chunk(int_schema, 2);
  int_chunk.Append(Row({Value(int64_t{7})}));
  TileView int_tile;
  ASSERT_EQ(TileViewFromDataChunk(int_chunk, arena, &int_tile),
            Status::kSuccess);
  std::vector<LambScalar::Input> int_views;
  std::vector<LambScalar::DecimalInput> int_decimals;
  ASSERT_TRUE(BindStageInputs(int_tile, *add_xx, int_views, &int_decimals));
  ASSERT_EQ(int_decimals.size(), int_views.size());
  EXPECT_FALSE(HasPackedDecimal(int_decimals));
  EXPECT_EQ(int_decimals[0], LambScalar::DecimalInput{});
}

TEST(DataChunkTest, NativeTemporalColumnVectorAndUnifiedFormatContract) {
  const Schema schema(
      "tmp",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval)});
  DataChunk chunk(schema, 8);
  const Value ts0 = Value::Timestamp({-1, 999'999'999, 0});
  const Value ts2 = Value::Timestamp({86400, 123'456'789, 0});
  const Value dt0 = Value::Datetime({0, 0, 0});
  const Value dt2 = Value::Datetime({-62'135'596'800LL, 1, 0});
  const Value tm0 = Value::TimeFromNanos(0);
  const Value tm2 = Value::TimeFromNanos(kTimeMaxNanos);
  const Value iv0 = Value::Interval({1, -2, 3});
  const Value iv2 = Value::Interval({std::numeric_limits<int64_t>::min(),
                                     std::numeric_limits<int64_t>::max(), 0});

  chunk.Append(Row({ts0, dt0, tm0, iv0}));
  chunk.Append(Row({Value(), Value(), Value(), Value()}));
  chunk.Append(Row({ts2, dt2, tm2, iv2}));

  ASSERT_EQ(chunk.Size(), 3U);
  EXPECT_TRUE(chunk.HasLayout(schema));
  for (size_t c = 0; c < 4; ++c) {
    EXPECT_FALSE(chunk.ColumnAt(c).IsHeterogeneous()) << c;
  }
  EXPECT_EQ(chunk.ColumnAt(0).TimestampData().size(), 3U);
  EXPECT_TRUE(chunk.ColumnAt(0).NestedData().empty());
  EXPECT_EQ(chunk.ColumnAt(1).TimestampData().size(), 3U);
  EXPECT_EQ(chunk.ColumnAt(2).IntegerData().size(), 3U);
  EXPECT_EQ(chunk.ColumnAt(3).NestedData().size(), 3U);
  EXPECT_GE(chunk.ColumnAt(0).BufferBytes(), 3U * sizeof(TimestampValue));
  EXPECT_EQ(chunk.ColumnAt(0).TimestampAt(0), ts0.AsTimestamp());
  EXPECT_EQ(chunk.ColumnAt(1).TimestampAt(2), dt2.AsDatetime());
  EXPECT_EQ(chunk.ZoneMapAt(0).Minimum(), std::optional<Value>(ts0));
  EXPECT_EQ(chunk.ZoneMapAt(0).Maximum(), std::optional<Value>(ts2));
  EXPECT_EQ(chunk.ZoneMapAt(2).Minimum(), std::optional<Value>(tm0));
  EXPECT_EQ(chunk.ZoneMapAt(2).Maximum(), std::optional<Value>(tm2));

  const std::array<uint32_t, 2> sel{2, 1};
  chunk.SetSelection(sel);
  const UnifiedVectorFormat ts_uvf = chunk.ColumnAt(0).ToUnifiedFormat(&chunk);
  const UnifiedVectorFormat tm_uvf = chunk.ColumnAt(2).ToUnifiedFormat(&chunk);
  EXPECT_EQ(ts_uvf.format, VectorFormat::kFlat);
  EXPECT_FALSE(ts_uvf.IsNull(0));
  EXPECT_TRUE(ts_uvf.IsNull(1));
  EXPECT_EQ(ts_uvf.TimestampAt(0), ts2.AsTimestamp());
  EXPECT_EQ(tm_uvf.IntAt(0), kTimeMaxNanos);

  DataChunk sliced;
  sliced.AppendSlice(chunk, 0, 2);
  ASSERT_EQ(sliced.Size(), 2U);
  EXPECT_EQ(sliced.RowAt(0), Row({ts2, dt2, tm2, iv2}));
  EXPECT_TRUE(sliced.RowAt(1)[0].IsNull());
  EXPECT_TRUE(sliced.RowAt(1)[3].IsNull());

  chunk.MaterializeSelection();
  ASSERT_EQ(chunk.Size(), 2U);
  EXPECT_EQ(chunk.RowAt(0), Row({ts2, dt2, tm2, iv2}));

  // Gather with kNullRowIndex sentinel + leading-NULL type inference.
  const std::array<uint32_t, 3> gsel{kNullRowIndex, 0, 1};
  ColumnVector ts_g(ValueType::kNull, 0);
  ts_g.Append(Value());
  ts_g.AppendGatherFrom(chunk.ColumnAt(0), gsel.data(), gsel.size());
  ASSERT_EQ(ts_g.Size(), 4U);
  EXPECT_EQ(ts_g.Type(), ValueType::kTimestamp);
  EXPECT_TRUE(ts_g.IsNull(0));
  EXPECT_TRUE(ts_g.IsNull(1));
  EXPECT_EQ(ts_g.ValueAt(2), ts2);
  EXPECT_TRUE(ts_g.IsNull(3));

  // AppendFrom and batch appends (kTime, kTimestamp, kDatetime).
  ColumnVector ts_b(ValueType::kTimestamp, 0);
  const std::array<TimestampValue, 3> ts_vals{
      ts0.AsTimestamp(), TimestampValue{}, ts2.AsTimestamp()};
  const std::array<uint8_t, 3> nulls{0, 1, 0};
  ZoneMap ts_zm;
  ts_b.AppendTimestampBatch(ValueType::kTimestamp, ts_vals.data(), nulls.data(),
                            3, &ts_zm);
  ts_b.AppendFrom(chunk.ColumnAt(0), 0);
  EXPECT_EQ(ts_b.Size(), 4U);
  EXPECT_EQ(ts_b.ValueAt(0), ts0);
  EXPECT_TRUE(ts_b.IsNull(1));
  EXPECT_EQ(ts_b.ValueAt(3), ts2);
  EXPECT_EQ(ts_zm.NullCount(), 1U);
  EXPECT_EQ(ts_zm.Minimum(), std::optional<Value>(ts0));
  EXPECT_EQ(ts_zm.Maximum(), std::optional<Value>(ts2));

  ColumnVector tm_b(ValueType::kTime, 0);
  const std::array<int64_t, 2> tm_vals{42, kTimeMaxNanos};
  ZoneMap tm_zm;
  tm_b.AppendIntBatch(ValueType::kTime, false, tm_vals.data(), nullptr, 2,
                      &tm_zm);
  EXPECT_EQ(tm_b.ValueAt(0), Value::TimeFromNanos(42));
  EXPECT_EQ(tm_b.ValueAt(1), tm2);
  EXPECT_EQ(tm_zm.Minimum(), std::optional<Value>(Value::TimeFromNanos(42)));

  // O(1) constant vectors (incl. native kInterval) and materialization.
  for (const Value& v : {ts0, dt2, tm2, iv2}) {
    ColumnVector cv;
    cv.SetConstant(v, 5);
    EXPECT_TRUE(cv.IsConstant());
    EXPECT_FALSE(cv.IsHeterogeneous());
    EXPECT_EQ(cv.Type(), v.type);
    const UnifiedVectorFormat uvf = cv.ToUnifiedFormat();
    EXPECT_EQ(uvf.format, VectorFormat::kConstant);
    EXPECT_FALSE(uvf.IsNull(4));
    if (v.IsTimestamp() || v.IsDatetime()) {
      EXPECT_EQ(uvf.TimestampAt(4), v.value.timestamp_value);
      EXPECT_EQ(cv.TimestampAt(4), v.value.timestamp_value);
      EXPECT_TRUE(cv.IsConstant());
    } else if (v.IsTime()) {
      EXPECT_EQ(uvf.IntAt(4), v.AsTimeNanos());
    }
    EXPECT_EQ(cv.ValueAt(4), v);
    cv.MaterializeConstant();
    EXPECT_FALSE(cv.IsConstant());
    EXPECT_EQ(cv.ValueAt(3), v);
    cv.Reset();
    EXPECT_EQ(cv.BufferBytes(), 0U);
    EXPECT_TRUE(cv.RebindEmptyType(ValueType::kInt64, false));
  }

  // PromoteToHeterogeneous clears flat timestamps_; a native INTERVAL cell
  // promotes a VARCHAR column to heterogeneous.
  ColumnVector mixed(ValueType::kTimestamp, 2);
  mixed.Append(ts0);
  mixed.Append(Value(int64_t{7}));
  EXPECT_TRUE(mixed.IsHeterogeneous());
  EXPECT_TRUE(mixed.TimestampData().empty());
  EXPECT_EQ(mixed.ValueAt(0), ts0);
  EXPECT_EQ(mixed.ValueAt(1), Value(int64_t{7}));

  ColumnVector text_iv(ValueType::kVarChar, 2);
  text_iv.Append(Value::Interval({.days = 1}));
  EXPECT_TRUE(text_iv.IsHeterogeneous());
}

TEST(DataChunkTest, DirectWriteFixedWidthTypesNullBitmapAndGeneration) {
  // Trailing unused null-bitmap bits and extra words must be cleared across
  // word boundaries; Size() remains 0 until CommitDirectWrite.
  for (const size_t actual : {size_t{0}, size_t{1}, size_t{63}, size_t{64},
                              size_t{65}, size_t{129}}) {
    ColumnVector col(ValueType::kInt64, 0);
    const UnifiedVectorFormat before = col.ToUnifiedFormat();
    const uint64_t g0 = col.Generation();

    const auto w = col.BeginDirectWrite(ValueType::kInt64, 192);
    EXPECT_TRUE(col.HasActiveDirectWrite());
    EXPECT_EQ(col.Size(), 0U);
    EXPECT_TRUE(col.Empty());
    EXPECT_FALSE(before.IsValid());
    EXPECT_GT(col.Generation(), g0);
    EXPECT_FALSE(col.RebindEmptyType(ValueType::kDouble, false));
    EXPECT_EQ(w.capacity, 192U);
    EXPECT_EQ(w.null_words, 3U);
    EXPECT_EQ(col.BufferBytes(),
              192U * sizeof(int64_t) + 3U * sizeof(uint64_t));

    auto* dst = static_cast<int64_t*>(w.data);
    for (size_t i = 0; i < actual; ++i) {
      dst[i] = static_cast<int64_t>(i) - 10;
    }
    // Clear all words, then mark only row 0 as NULL (plus dirty trailing bits
    // past `actual`).
    for (size_t wi = 0; wi < w.null_words; ++wi) {
      w.null_bitmap[wi] = 0;
    }
    if (actual > 0) {
      w.null_bitmap[0] |= uint64_t{1};
      const size_t rem = actual & 63U;
      const size_t last_w = (actual - 1) / 64;
      if (rem != 0) {
        w.null_bitmap[last_w] |= ~((uint64_t{1} << rem) - 1ULL);
      }
      if (last_w + 1 < w.null_words) {
        w.null_bitmap[last_w + 1] = ~uint64_t{0};
      }
    }

    const uint64_t g1 = col.Generation();
    ZoneMap zm;
    zm.AddInt(999999);  // stale entry must be reset on commit
    col.CommitDirectWrite(actual, /*has_nulls=*/true, &zm);

    EXPECT_FALSE(col.HasActiveDirectWrite());
    EXPECT_EQ(col.Size(), actual);
    EXPECT_GT(col.Generation(), g1);
    EXPECT_EQ(col.IntegerData().size(), actual);
    if (actual == 0) {
      EXPECT_TRUE(col.NullBitmap().empty());
      EXPECT_EQ(col.BufferBytes(), 0U);
      EXPECT_FALSE(zm.Initialized());
    } else {
      const size_t words = ((actual - 1) / 64) + 1;
      ASSERT_EQ(col.NullBitmap().size(), words);
      const size_t rem = actual & 63U;
      if (rem != 0) {
        EXPECT_EQ(col.NullBitmap().back() >> rem, 0ULL) << "actual=" << actual;
      }
      EXPECT_EQ(col.BufferBytes(),
                actual * sizeof(int64_t) + words * sizeof(uint64_t));
      EXPECT_TRUE(col.IsNull(0));
      for (size_t i = 1; i < actual; ++i) {
        EXPECT_FALSE(col.IsNull(i));
        EXPECT_EQ(col.ValueAt(i), Value(static_cast<int64_t>(i) - 10));
      }
      EXPECT_EQ(zm.NullCount(), 1U);
      EXPECT_EQ(zm.ValueCount(), actual - 1);
      if (actual > 1) {
        EXPECT_EQ(zm.Minimum(), std::optional<Value>(Value(int64_t{-9})));
        EXPECT_EQ(zm.Maximum(), std::optional<Value>(
                                    Value(static_cast<int64_t>(actual) - 11)));
      }
    }
  }

  // Conservative has_nulls=true with only trailing-bit garbage clears bitmap.
  {
    ColumnVector col(ValueType::kInt64, 0);
    const auto w = col.BeginDirectWrite(ValueType::kInt64, 64);
    auto* dst = static_cast<int64_t*>(w.data);
    dst[0] = 7;
    dst[1] = 8;
    w.null_bitmap[0] = ~uint64_t{0x3};
    col.CommitDirectWrite(2, /*has_nulls=*/true);
    EXPECT_TRUE(col.NullBitmap().empty());
    EXPECT_EQ(col.ToUnifiedFormat().null_bitmap, nullptr);
    EXPECT_EQ(col.BufferBytes(), 2U * sizeof(int64_t));
  }

  // max_rows == 0 allocates nothing and commits cleanly.
  {
    ColumnVector col(ValueType::kVarChar, 0);
    const auto w = col.BeginDirectWrite(ValueType::kVarChar, 0);
    EXPECT_EQ(w.data, nullptr);
    EXPECT_EQ(w.null_bitmap, nullptr);
    EXPECT_EQ(w.string_arena, nullptr);
    EXPECT_EQ(w.null_words, 0U);
    col.CommitDirectWrite(0, /*has_nulls=*/false);
    EXPECT_EQ(col.Size(), 0U);
    EXPECT_EQ(col.BufferBytes(), 0U);
  }

  // Unsigned INT64, DATE, TIME, DOUBLE (with NaN/-0.0), TIMESTAMP, DATETIME.
  {
    ColumnVector ucol;
    const auto w =
        ucol.BeginDirectWrite(ValueType::kInt64, 2, {.is_unsigned = true});
    auto* dst = static_cast<int64_t*>(w.data);
    dst[0] = 0;
    dst[1] = -1;  // UINT64_MAX
    ZoneMap zm;
    ucol.CommitDirectWrite(2, /*has_nulls=*/false, &zm);
    EXPECT_TRUE(ucol.IsUnsigned());
    EXPECT_TRUE(ucol.NullBitmap().empty());
    EXPECT_EQ(ucol.ValueAt(1), Value(int64_t{-1}).WithUnsigned());
    EXPECT_EQ(zm.ValueCount(), 2U);
    EXPECT_EQ(zm.Maximum(),
              std::optional<Value>(Value(int64_t{-1}).WithUnsigned()));
  }
  {
    ColumnVector dcol;
    const auto w = dcol.BeginDirectWrite(ValueType::kDate, 2);
    auto* dst = static_cast<int64_t*>(w.data);
    dst[0] = -100;
    dst[1] = 200;
    ZoneMap zm;
    dcol.CommitDirectWrite(2, false, &zm);
    EXPECT_EQ(dcol.ValueAt(0), Value::DateFromDays(-100));
    EXPECT_EQ(zm.Maximum(), std::optional<Value>(Value::DateFromDays(200)));
  }
  {
    ColumnVector tcol;
    const auto w = tcol.BeginDirectWrite(ValueType::kTime, 3);
    auto* dst = static_cast<int64_t*>(w.data);
    dst[0] = kTimeMinNanos;
    dst[2] = kTimeMaxNanos;
    w.null_bitmap[0] = uint64_t{1} << 1;
    ZoneMap zm;
    tcol.CommitDirectWrite(3, true, &zm);
    EXPECT_EQ(tcol.ValueAt(0), Value::TimeFromNanos(kTimeMinNanos));
    EXPECT_TRUE(tcol.IsNull(1));
    EXPECT_EQ(tcol.ValueAt(2), Value::TimeFromNanos(kTimeMaxNanos));
    EXPECT_EQ(zm.NullCount(), 1U);
    EXPECT_EQ(zm.ValueCount(), 2U);
  }
  {
    ColumnVector fcol;
    const auto w = fcol.BeginDirectWrite(ValueType::kDouble, 3);
    auto* dst = static_cast<double*>(w.data);
    dst[0] = -0.0;
    dst[1] = std::numeric_limits<double>::quiet_NaN();
    dst[2] = 4.5;
    ZoneMap zm;
    fcol.CommitDirectWrite(3, false, &zm);
    EXPECT_TRUE(std::signbit(fcol.DoubleData()[0]));
    EXPECT_TRUE(std::isnan(fcol.DoubleData()[1]));
    EXPECT_TRUE(zm.MayMatch(BinaryOperation::kNotEquals, Value(4.5)));
    EXPECT_EQ(fcol.BufferBytes(), 3U * sizeof(double));
  }
  for (const ValueType vt : {ValueType::kTimestamp, ValueType::kDatetime}) {
    ColumnVector tscol;
    const auto w = tscol.BeginDirectWrite(vt, 3);
    auto* dst = static_cast<TimestampValue*>(w.data);
    dst[0] = TimestampValue{.seconds = -1, .nanos = 999'999'999, .reserved = 0};
    dst[2] = TimestampValue{.seconds = 0, .nanos = 0, .reserved = 0};
    w.null_bitmap[0] = uint64_t{1} << 1;
    ZoneMap zm;
    tscol.CommitDirectWrite(3, true, &zm);
    EXPECT_EQ(tscol.TimestampAt(0), dst[0]);
    EXPECT_TRUE(tscol.IsNull(1));
    EXPECT_EQ(tscol.ToUnifiedFormat().TimestampAt(2), dst[2]);
    EXPECT_EQ(tscol.BufferBytes(),
              3U * sizeof(TimestampValue) + sizeof(uint64_t));
    EXPECT_EQ(zm.NullCount(), 1U);
    EXPECT_EQ(zm.ValueCount(), 2U);
  }
}

TEST(DataChunkTest, DirectWritePackedDecimalsAndAllNullScaleAdoption) {
  ColumnVector d64;
  const auto w64 = d64.BeginDirectWrite(
      ValueType::kNumeric, 3,
      {.decimal_layout = DecimalLayout::kDec64, .decimal_scale = 2});
  d64.SetDecimalHint(DecimalLayout::kDec128, 5);  // ignored while active
  EXPECT_EQ(d64.GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(d64.DecimalScale(), 2U);
  auto* p64 = static_cast<int64_t*>(w64.data);
  p64[0] = kDecimal64MinUnscaled;
  p64[2] = kDecimal64MaxUnscaled;
  w64.null_bitmap[0] = uint64_t{1} << 1;
  ZoneMap zm64;
  d64.CommitDirectWrite(3, true, &zm64);
  EXPECT_EQ(d64.NumericAt(0), Decimal64ToNumeric(kDecimal64MinUnscaled, 2));
  EXPECT_TRUE(d64.IsNull(1));
  EXPECT_EQ(d64.ToUnifiedFormat().NumericAt(2),
            Decimal64ToNumeric(kDecimal64MaxUnscaled, 2));
  EXPECT_EQ(d64.BufferBytes(), 3U * sizeof(int64_t) + sizeof(uint64_t));
  EXPECT_EQ(zm64.NullCount(), 1U);
  EXPECT_EQ(zm64.ValueCount(), 2U);
  // Appending a different scale after non-NULL commit demotes cleanly.
  d64.Append(Value::Numeric(Numeric128::FromInt64(5, 4)));
  EXPECT_EQ(d64.GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_EQ(d64.NumericAt(3).Scale(), 4U);

  // All-NULL kDec64 commit leaves decimal_has_value_ false so a later Append
  // with a different scale stays packed.
  ColumnVector all_null;
  const auto wn = all_null.BeginDirectWrite(
      ValueType::kNumeric, 2,
      {.decimal_layout = DecimalLayout::kDec64, .decimal_scale = 2});
  wn.null_bitmap[0] = 0x3ULL;
  all_null.CommitDirectWrite(2, true);
  all_null.Append(Value::Numeric(Numeric128::FromInt64(123, 4)));
  EXPECT_EQ(all_null.GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(all_null.DecimalScale(), 4U);
  EXPECT_TRUE(all_null.IsNull(0));
  EXPECT_EQ(all_null.NumericAt(2), Numeric128::FromInt64(123, 4));

  // kDec128 round-trip.
  ColumnVector d128;
  const auto w128 = d128.BeginDirectWrite(
      ValueType::kNumeric, 2,
      {.decimal_layout = DecimalLayout::kDec128, .decimal_scale = 9});
  auto* p128 = static_cast<Decimal128Bits*>(w128.data);
  p128[0] = Decimal128Bits{.lo = 0x098a223fffffffffULL,
                           .hi = 0x4b3b4ca85a86c47aLL};  // 10^38 - 1
  p128[1] = Decimal128Bits::FromInt64(-42);
  d128.CommitDirectWrite(2, false);
  EXPECT_EQ(d128.GetDecimalLayout(), DecimalLayout::kDec128);
  EXPECT_EQ(d128.BufferBytes(), 2U * sizeof(Decimal128Bits));
  EXPECT_EQ(d128.NumericAt(0), p128[0].ToNumeric(9));
  EXPECT_EQ(d128.NumericAt(1), Decimal64ToNumeric(-42, 9));
}

TEST(DataChunkTest, DirectWriteStringsBytesZeroPadNullScrubAndArenaRollback) {
  const std::string long_a(64, 'a');
  const std::string long_b(16384, 'b');
  const std::string bin_bytes("ab\0\xff", 4);

  // Abort with no prior arena drops the newly created arena completely.
  ColumnVector col(ValueType::kVarChar, 0);
  {
    const auto w = col.BeginDirectWrite(ValueType::kVarChar, 4);
    auto* slices = static_cast<StringSlice*>(w.data);
    slices[0] = w.StoreSlice(long_b);
    EXPECT_EQ(col.RecycledStringCountForTest(), 1U);
    const uint64_t g = col.Generation();
    col.AbortDirectWrite();
    EXPECT_GT(col.Generation(), g);
    EXPECT_FALSE(col.HasActiveDirectWrite());
    EXPECT_EQ(col.Size(), 0U);
    EXPECT_EQ(col.BufferBytes(), 0U);
    EXPECT_EQ(col.RecycledStringCountForTest(), 0U);
    // Idempotent when inactive.
    const uint64_t g_after = col.Generation();
    col.AbortDirectWrite();
    EXPECT_EQ(col.Generation(), g_after);
  }

  // Commit inline + out-of-line + NULL lane containing a bogus pointer slice.
  {
    const auto w = col.BeginDirectWrite(
        ValueType::kVarChar, 5, {.collation = Collation::kCaseInsensitive});
    auto* slices = static_cast<StringSlice*>(w.data);
    slices[0] = w.StoreSlice("");
    slices[1] = w.StoreSlice("0123456789ab");  // exact kInlineLimit (12)
    slices[2] = w.StoreSlice(long_a);
    // Poison NULL lane 3 with a non-dereferenceable pointer; commit must scrub.
    slices[3].length = 100;
    slices[3].tail.ptr = reinterpret_cast<const char*>(uintptr_t{0x1});
    w.null_bitmap[0] = uint64_t{1} << 3;
    ZoneMap zm;
    col.CommitDirectWrite(4, true, &zm);
    col.AbortDirectWrite();  // no-op after commit

    ASSERT_EQ(col.Size(), 4U);
    EXPECT_EQ(col.ColumnCollation(), Collation::kCaseInsensitive);
    for (size_t i = 0; i < 4; ++i) {
      EXPECT_TRUE(col.StringSlices()[i].IsZeroPadded());
    }
    EXPECT_EQ(col.StringViewAt(0), "");
    EXPECT_EQ(col.StringViewAt(1), "0123456789ab");
    EXPECT_EQ(col.StringViewAt(2), long_a);
    EXPECT_TRUE(col.IsNull(3));
    EXPECT_EQ(col.StringViewAt(3), "");
    // MaterializeStdStrings reads every lane (including NULL lane 3).
    ASSERT_EQ(col.StringData().size(), 4U);
    EXPECT_EQ(col.StringData()[2], long_a);
    EXPECT_EQ(col.StringData()[3], "");
    EXPECT_EQ(zm.NullCount(), 1U);
    EXPECT_EQ(zm.ValueCount(), 3U);
  }

  // Retain col's arena in a second column; Reset + BeginDirectWrite + Abort
  // must detach and never corrupt the retained string.
  ColumnVector retained(ValueType::kVarChar, 0);
  retained.AppendSlice(col, 2, 1);
  col.Reset();
  {
    const auto w = col.BeginDirectWrite(ValueType::kVarChar, 1);
    static_cast<StringSlice*>(w.data)[0] = w.StoreSlice(std::string(64, 'z'));
    col.AbortDirectWrite();
  }
  EXPECT_EQ(retained.StringViewAt(0), long_a);

  // Recycled arena watermark rollback: keep 1 small slab, drop aborted huge
  // slab (both via AbortDirectWrite, Reset, 0-row commit, and all-NULL commit).
  {
    const auto w = col.BeginDirectWrite(ValueType::kVarChar, 1);
    static_cast<StringSlice*>(w.data)[0] = w.StoreSlice(long_a);
    col.CommitDirectWrite(1, false);
  }
  col.Reset();
  ASSERT_EQ(col.RecycledStringCountForTest(), 1U);
  {
    const auto w = col.BeginDirectWrite(ValueType::kVarChar, 2);
    const StringArena::Watermark before = w.string_arena->Mark();
    static_cast<StringSlice*>(w.data)[0] = w.StoreSlice(long_a);
    static_cast<StringSlice*>(w.data)[1] = w.StoreSlice(long_b);
    EXPECT_EQ(col.RecycledStringCountForTest(), 2U);
    col.AbortDirectWrite();
    EXPECT_EQ(col.RecycledStringCountForTest(), 1U);

    const auto w2 = col.BeginDirectWrite(ValueType::kVarChar, 1);
    EXPECT_EQ(w2.string_arena->Mark(), before);
    static_cast<StringSlice*>(w2.data)[0] = w2.StoreSlice(long_b);
    EXPECT_EQ(col.RecycledStringCountForTest(), 2U);
    col.Reset();
    EXPECT_FALSE(col.HasActiveDirectWrite());
    EXPECT_EQ(col.RecycledStringCountForTest(), 1U);

    const auto w3 = col.BeginDirectWrite(ValueType::kVarChar, 1);
    static_cast<StringSlice*>(w3.data)[0] = w3.StoreSlice(long_b);
    col.CommitDirectWrite(0, false);
    EXPECT_EQ(col.RecycledStringCountForTest(), 1U);

    const auto w4 = col.BeginDirectWrite(ValueType::kVarChar, 1);
    static_cast<StringSlice*>(w4.data)[0] = w4.StoreSlice(long_b);
    w4.null_bitmap[0] = 1ULL;
    col.CommitDirectWrite(1, true);
    EXPECT_EQ(col.RecycledStringCountForTest(), 1U);
    EXPECT_TRUE(col.IsNull(0));
    EXPECT_EQ(col.StringViewAt(0), "");
  }

  // kBytes preserves embedded NUL and high bytes with zero-padded slices.
  ColumnVector bcol;
  const auto wb = bcol.BeginDirectWrite(ValueType::kBytes, 2);
  auto* bs = static_cast<StringSlice*>(wb.data);
  bs[0] = wb.StoreSlice(bin_bytes);
  bs[1] = wb.StoreSlice(long_a);
  bcol.CommitDirectWrite(2, false);
  EXPECT_EQ(bcol.ValueAt(0), Value::Bytes(bin_bytes));
  EXPECT_EQ(bcol.ValueAt(1), Value::Bytes(long_a));
  EXPECT_TRUE(bcol.StringSlices()[0].IsZeroPadded());
}

TEST(DataChunkTest, DirectWriteDataChunkPhysicalSizeReuseAndTypeSwitch) {
  const Schema schema("dps", {Column("i", ValueType::kInt64),
                              Column("s", ValueType::kVarChar)});
  DataChunk dps(schema, 0);
  const auto wi = dps.ColumnAt(0).BeginDirectWrite(ValueType::kInt64, 8);
  const auto ws = dps.ColumnAt(1).BeginDirectWrite(ValueType::kVarChar, 8);
  EXPECT_EQ(dps.PhysicalSize(), 0U);
  auto* idst = static_cast<int64_t*>(wi.data);
  auto* sdst = static_cast<StringSlice*>(ws.data);
  idst[0] = 10;
  idst[1] = 20;
  wi.null_bitmap[0] = uint64_t{1} << 2;
  sdst[0] = ws.StoreSlice("hi");
  sdst[1] = ws.StoreSlice("a-longer-string-payload");
  ws.null_bitmap[0] = uint64_t{1} << 2;
  dps.ColumnAt(0).CommitDirectWrite(3, true, dps.MutableZoneMapAt(0));
  dps.ColumnAt(1).CommitDirectWrite(3, true);  // ZoneMap omitted -> unknown
  dps.CommitBatchAppend(3);

  EXPECT_EQ(dps.PhysicalSize(), 3U);
  EXPECT_EQ(dps.Size(), 3U);
  EXPECT_EQ(dps.ColumnAt(0).Size(), dps.PhysicalSize());
  EXPECT_EQ(dps.ColumnAt(1).Size(), dps.PhysicalSize());
  EXPECT_TRUE(dps.ZoneMapAt(0).Initialized());
  EXPECT_EQ(dps.ZoneMapAt(0).Minimum(),
            std::optional<Value>(Value(int64_t{10})));
  EXPECT_FALSE(dps.ZoneMapAt(1).Initialized());

  DataChunk ref(schema, 0);
  ref.Append(Row({Value(int64_t{10}), Value("hi")}));
  ref.Append(Row({Value(int64_t{20}), Value("a-longer-string-payload")}));
  ref.Append(Row({Value(), Value()}));
  EXPECT_EQ(EstimateChunkMemoryBytes(dps), EstimateChunkMemoryBytes(ref));

  // Same-type reuse after Reset keeps backing allocation; switching type drops
  // stale other-type capacity.
  // Materialize strings before Reset so switching to a non-string type verifies
  // that strings_ and dict_codes_ release heap capacity as well.
  ASSERT_GT(dps.ColumnAt(1).StringData().capacity(), 0U);
  const void* first_ptr = wi.data;
  dps.Reset();
  const auto wi2 = dps.ColumnAt(0).BeginDirectWrite(ValueType::kInt64, 8);
  EXPECT_EQ(wi2.data, first_ptr);
  EXPECT_DEATH(dps.CommitBatchAppend(0), "uncommitted direct write");
  dps.ColumnAt(0).AbortDirectWrite();

  const auto dict = std::make_shared<std::vector<std::string>>(
      std::vector<std::string>{"alpha", "beta"});
  const std::array<uint8_t, 2> codes{0, 1};
  dps.ColumnAt(1).AppendDictCodeBatch(dict, codes.data(), nullptr, 2);
  EXPECT_TRUE(dps.ColumnAt(1).HasDictCodes());
  dps.ColumnAt(1).Reset();
  const auto ws_to_i = dps.ColumnAt(1).BeginDirectWrite(ValueType::kInt64, 4);
  EXPECT_NE(ws_to_i.data, nullptr);
  EXPECT_EQ(dps.ColumnAt(1).StringData().capacity(), 0U);
  EXPECT_EQ(dps.ColumnAt(1).StringSlices().capacity(), 0U);
  EXPECT_FALSE(dps.ColumnAt(1).HasDictCodes());
  EXPECT_EQ(dps.ColumnAt(1).DictCodes(), nullptr);
  dps.ColumnAt(1).AbortDirectWrite();

  const auto wd = dps.ColumnAt(0).BeginDirectWrite(ValueType::kDouble, 4);
  EXPECT_NE(wd.data, nullptr);
  EXPECT_EQ(dps.ColumnAt(0).IntegerData().capacity(), 0U);
  static_cast<double*>(wd.data)[0] = 3.5;
  dps.ColumnAt(0).CommitDirectWrite(1, false);

  DataChunk adopted;
  std::vector<ColumnVector> cols;
  cols.push_back(std::move(dps.ColumnAt(0)));
  adopted.AdoptColumns(std::move(cols), 1, nullptr,
                       /*populate_zone_maps=*/true);
  EXPECT_EQ(adopted.PhysicalSize(), 1U);
  EXPECT_EQ(adopted.ZoneMapAt(0).Minimum(), std::optional<Value>(Value(3.5)));
}

}  // namespace tinylamb
