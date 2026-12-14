/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "executor/detail/columnar_table.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <numeric>
#include <string>
#include <utility>
#include <vector>

#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "executor/detail/relation.hpp"
#include "executor/query_memory.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "gtest/gtest.h"
#include "table/lstable_bridge.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

using relational_detail::ChunkGatherIndex;
using relational_detail::ColumnarChunk;
using relational_detail::ColumnarColumn;
using relational_detail::ColumnarTable;
using relational_detail::CompiledColumnarProjection;

TEST(ColumnarTableTest, MixedFallbackRetainsLogicalAndPerCellTypes) {
  ColumnarColumn column;
  column.InitFallback(ValueType::kInt64, 3);
  EXPECT_EQ(column.type, ValueType::kInt64);
  EXPECT_FALSE(column.is_uniform);
  column.AppendValue(Value(7), nullptr, 0);
  column.AppendValue(Value(), nullptr, 1);
  column.AppendValue(Value("text"), nullptr, 2);
  EXPECT_EQ(column.ValueAt(0), Value(7));
  EXPECT_TRUE(column.ValueAt(1).IsNull());
  EXPECT_EQ(column.ValueAt(2), Value("text"));
}

TEST(ColumnarTableTest, DictionaryNullsStayNullThroughScalarAccessors) {
  const std::array<uint8_t, 2> codes{0, LSTableColumnDictionary::kNullCode};
  LSTableColumnDictionary dictionary;
  dictionary.double_entries = {1.25};
  ColumnarColumn column;
  column.SetBorrowedNarrowDict(&dictionary, nullptr, ValueType::kDouble, false,
                               false, true, codes.data(), nullptr,
                               codes.size());
  EXPECT_FALSE(column.IsNull(0));
  EXPECT_EQ(column.DoubleAt(0), 1.25);
  EXPECT_EQ(column.ValueAt(0), Value(1.25));
  EXPECT_TRUE(column.IsNull(1));
  EXPECT_EQ(column.DoubleAt(1), 0.0);
  EXPECT_TRUE(column.ValueAt(1).IsNull());
}

TEST(ColumnarTableTest, FallbackSubstringOwnsItsBytes) {
  ColumnarColumn source;
  source.Init(ValueType::kVarChar);
  source.AppendValue(Value("prefix" + std::string(120, 'x')).WithCollation(2),
                     nullptr, 0);
  source.AppendNull(1);
  ASSERT_FALSE(source.is_uniform);

  ColumnarColumn output;
  output.Init(ValueType::kVarChar);
  ASSERT_TRUE(
      output.AppendSubstringFrom(source, 0, nullptr, 2, 7, 100, true, 0));
  EXPECT_EQ(output.StringAt(0), std::string(100, 'x'));
  EXPECT_NE(output.StringAt(0).data(),
            source.fallback[0].AsStringView().data() + 6);
  EXPECT_TRUE(output.ValueAt(1).IsNull());
}

TEST(ColumnarTableTest, PartialSliceRetainsColumnLocalArenaAfterSourceDrop) {
  auto input = std::make_shared<ColumnarTable>();
  {
    ColumnarChunk chunk;
    chunk.columns.resize(1);
    chunk.columns[0].Init(ValueType::kVarChar);
    const std::string text(128, 'z');
    // Trigger kConstant -> MaterializeToFlat(nullptr) via AppendNull so the
    // string slab lives solely on the column's local arena, not
    // chunk.keepalives.
    chunk.columns[0].AppendConstant(Value(std::string(text)), 4, nullptr, 0);
    chunk.columns[0].AppendNull(4);
    chunk.rows = 5;
    input->AppendChunk(std::move(chunk));
  }

  std::shared_ptr<ColumnarTable> sliced =
      relational_detail::SliceColumnarTable(*input, 2, 3);
  input.reset();

  ASSERT_EQ(sliced->total_rows, 3U);
  Schema out_schema("s", {Column("c", ValueType::kVarChar)});
  std::vector<Row> rows;
  ASSERT_EQ(relational_detail::MaterializeColumnarTableToRows(
                *sliced, out_schema, &rows, nullptr),
            Status::kSuccess);
  ASSERT_EQ(rows.size(), 3U);
  const std::string expected(128, 'z');
  EXPECT_EQ(rows[0][0], Value(std::string(expected)));
  EXPECT_EQ(rows[1][0], Value(std::string(expected)));
  EXPECT_TRUE(rows[2][0].IsNull());
}

TEST(ColumnarTableTest, MultiOwnerAppendSliceFromRetainsAllSourceArenas) {
  ColumnarColumn dst;
  dst.Init(ValueType::kVarChar);
  {
    ColumnarColumn src1;
    src1.Init(ValueType::kVarChar);
    src1.AppendConstant(Value(std::string(96, 'a')), 2, nullptr, 0);
    src1.AppendNull(2);

    ColumnarColumn src2;
    src2.Init(ValueType::kVarChar);
    src2.AppendConstant(Value(std::string(96, 'b')), 2, nullptr, 0);
    src2.AppendNull(2);

    dst.AppendSliceFrom(src1, nullptr, 3, nullptr, 0);
    dst.AppendSliceFrom(src2, nullptr, 3, nullptr, 3);
  }
  EXPECT_EQ(dst.ValueAt(0), Value(std::string(96, 'a')));
  EXPECT_EQ(dst.ValueAt(1), Value(std::string(96, 'a')));
  EXPECT_TRUE(dst.ValueAt(2).IsNull());
  EXPECT_EQ(dst.ValueAt(3), Value(std::string(96, 'b')));
  EXPECT_EQ(dst.ValueAt(4), Value(std::string(96, 'b')));
  EXPECT_TRUE(dst.ValueAt(5).IsNull());
}

TEST(ColumnarTableTest,
     PassThroughProjectionRetainsColumnLocalArenaAfterInputDrop) {
  Schema schema("t", {Column(ColumnName("t", "c"), ValueType::kVarChar)});
  CompiledColumnarProjection plan = CompiledColumnarProjection::Compile(
      {ColumnValueExp(ColumnName("t", "c"))}, schema, schema);
  ASSERT_TRUE(plan.all_fast);

  auto input = std::make_shared<ColumnarTable>();
  {
    ColumnarChunk chunk;
    chunk.columns.resize(1);
    chunk.columns[0].Init(ValueType::kVarChar);
    chunk.columns[0].AppendConstant(Value(std::string(110, 'p')), 3, nullptr,
                                    0);
    chunk.columns[0].AppendNull(3);
    chunk.rows = 4;
    input->AppendChunk(std::move(chunk));
  }

  auto projected_or = relational_detail::TryProjectColumnarTable(plan, *input);
  ASSERT_TRUE(projected_or.HasValue()) << projected_or.GetStatus();
  ASSERT_TRUE(projected_or.Value().has_value());
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access) harness assumes success
  std::shared_ptr<ColumnarTable> projected = *projected_or.MoveValue();
  input.reset();

  ASSERT_EQ(projected->total_rows, 4U);
  std::vector<Row> rows;
  ASSERT_EQ(relational_detail::MaterializeColumnarTableToRows(
                *projected, schema, &rows, nullptr),
            Status::kSuccess);
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][0], Value(std::string(110, 'p')));
  EXPECT_EQ(rows[2][0], Value(std::string(110, 'p')));
  EXPECT_TRUE(rows[3][0].IsNull());
}

TEST(ColumnarTableTest, NullTypedSchemaColumnPreservesVarcharValues) {
  Schema null_schema("t", {Column("c", ValueType::kNull)});
  std::vector<Row> rows{Row({Value()}), Row({Value("hello_varchar")}),
                        Row({Value()}), Row({Value("world")})};
  auto tbl_or =
      relational_detail::BuildColumnarTableFromRows(null_schema, rows);
  ASSERT_TRUE(tbl_or.HasValue()) << tbl_or.GetStatus();
  std::shared_ptr<ColumnarTable> tbl = tbl_or.MoveValue();
  ASSERT_EQ(tbl->total_rows, 4U);
  std::vector<Row> out;
  Schema out_schema("t", {Column("c", ValueType::kVarChar)});
  ASSERT_EQ(relational_detail::MaterializeColumnarTableToRows(*tbl, out_schema,
                                                              &out, nullptr),
            Status::kSuccess);
  EXPECT_EQ(out, rows);

  // Direct AppendValue without an external arena must not drop strings either.
  ColumnarColumn direct;
  direct.Init(ValueType::kNull);
  direct.AppendValue(Value(), nullptr, 0);
  direct.AppendValue(Value("direct_non_empty"), nullptr, 1);
  EXPECT_TRUE(direct.ValueAt(0).IsNull());
  EXPECT_EQ(direct.ValueAt(1), Value("direct_non_empty"));
}

TEST(ColumnarTableTest, GatheredSliceFallsBackWhenChunksShorterThanRows) {
  auto base = std::make_shared<ColumnarTable>();
  Schema schema("t", {Column("id", ValueType::kInt64)});
  {
    ColumnarChunk ch;
    ch.InitFromSchema(schema);
    ch.AppendRow(Row({Value(int64_t{10})}));
    ch.AppendRow(Row({Value(int64_t{20})}));
    base->AppendChunk(std::move(ch));
  }
  auto malformed_gi = std::make_shared<ChunkGatherIndex>();
  malformed_gi->source_table = base;
  malformed_gi->src_rows = {0, 1};
  // A partial slice containing the second row cannot preserve the gathered
  // encoding because the matching source chunk index is missing.
  malformed_gi->src_chunks = {0};

  ColumnarTable tbl;
  ColumnarChunk ch;
  ch.rows = 2;
  ch.columns.resize(1);
  ch.columns[0].SetGathered(malformed_gi, 0, ValueType::kInt64, false, false,
                            true, false);
  tbl.AppendChunk(std::move(ch));

  std::shared_ptr<ColumnarTable> sliced =
      relational_detail::SliceColumnarTable(tbl, 1, 1);
  ASSERT_EQ(sliced->total_rows, 1U);
  ASSERT_EQ(sliced->chunks.size(), 1U);
  EXPECT_NE(sliced->chunks[0].columns[0].encoding,
            ColumnarColumn::Encoding::kGathered);
  std::vector<Row> out;
  ASSERT_EQ(relational_detail::MaterializeColumnarTableToRows(*sliced, schema,
                                                              &out, nullptr),
            Status::kSuccess);
  ASSERT_EQ(out.size(), 1U);
  EXPECT_TRUE(out[0][0].IsNull());
}

TEST(ColumnarTableTest, ParallelCoalescePreservesNullsAndGatheredValues) {
  constexpr size_t kRows = 20'000;
  const auto columns = [](ValueType type) {
    return Schema("t", {Column("a", type), Column("b", type)});
  };
  struct Domain {
    Value left;
    Value right;
  };
  const std::array domains{
      Domain{.left = Value(-3), .right = Value(4)},
      Domain{.left = Value::Date("2000-01-01"),
             .right = Value::Date("2000-01-02")},
      Domain{.left = Value(1.5), .right = Value(2.5)},
      Domain{.left = Value("left"), .right = Value("right")}};
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget parallelism(&active, 4);
  const auto coalesce =
      FunctionCallExp("coalesce", {ColumnValueExp("a"), ColumnValueExp("b")});

  for (const auto& [a, b] : domains) {
    SCOPED_TRACE(a);
    const Schema input_schema = columns(a.type);
    const Schema out_schema(
        "out", {Column("coalesced", a.type), Column("original", a.type)});
    const auto plan = CompiledColumnarProjection::Compile(
        {coalesce, ColumnValueExp("b")}, input_schema, out_schema);
    ASSERT_EQ(plan.items.size(), 2U);
    ASSERT_EQ(plan.items[0].kind,
              CompiledColumnarProjection::Kind::kNullCoalesce);
    auto flat = std::make_shared<ColumnarTable>();
    ColumnarChunk chunk;
    chunk.InitFromSchema(input_schema, kRows);
    for (size_t i = 0; i < kRows; ++i) {
      chunk.AppendRow(Row({i % 4 < 2 ? a : Value(), i % 2 == 0 ? b : Value()}));
    }
    flat->AppendChunk(std::move(chunk));
    auto indices = std::make_shared<ChunkGatherIndex>();
    indices->source_table = flat;
    indices->src_chunks.assign(kRows, 0);
    indices->src_rows.resize(kRows);
    std::iota(indices->src_rows.begin(), indices->src_rows.end(), uint32_t{0});
    ColumnarChunk gathered_chunk;
    gathered_chunk.rows = kRows;
    gathered_chunk.columns.resize(2);
    for (size_t col = 0; col < 2; ++col) {
      gathered_chunk.columns[col].SetGathered(indices, col, a.type, false,
                                              false, true, true);
    }
    ColumnarTable gathered;
    gathered.AppendChunk(std::move(gathered_chunk));

    for (const ColumnarTable* input :
         {static_cast<const ColumnarTable*>(flat.get()),
          static_cast<const ColumnarTable*>(&gathered)}) {
      ASSIGN_OR_ASSERT_FAIL(
          std::optional<std::shared_ptr<ColumnarTable>>, result,
          relational_detail::TryProjectColumnarTable(plan, *input));
      if (!result.has_value()) {
        FAIL() << "Expected columnar projection result";
      }
      std::vector<Row> actual;
      ASSERT_EQ(relational_detail::MaterializeColumnarTableToRows(
                    **result, out_schema, &actual, nullptr),
                Status::kSuccess);

      ASSERT_EQ(actual.size(), kRows);
      const std::array expected{Row({a, b}), Row({a, Value()}), Row({b, b}),
                                Row({Value(), Value()})};
      for (size_t i = 0; i < actual.size(); ++i) {
        ASSERT_EQ(actual[i], expected[i % expected.size()]) << i;
      }
    }
  }
}

TEST(ColumnarTableTest, EstimatedBytesDeduplicatesMoreThanFourGatherIndices) {
  auto base = std::make_shared<ColumnarTable>();
  Schema schema("t", {Column("id", ValueType::kInt64)});
  {
    ColumnarChunk ch;
    ch.InitFromSchema(schema);
    for (int64_t i = 0; i < 64; ++i) {
      ch.AppendRow(Row({Value(i)}));
    }
    base->AppendChunk(std::move(ch));
  }
  auto make_gi = [&]() {
    auto gi = std::make_shared<ChunkGatherIndex>();
    gi->source_table = base;
    gi->src_chunks.assign(64, 0);
    gi->src_rows.assign(64, 0);
    return gi;
  };
  ColumnarChunk single_gi_chunk;
  single_gi_chunk.rows = 64;
  single_gi_chunk.columns.resize(12);
  const auto shared_gi = make_gi();
  for (size_t c = 0; c < 12; ++c) {
    single_gi_chunk.columns[c].SetGathered(shared_gi, 0, ValueType::kInt64,
                                           false, false, true, false);
  }
  const size_t gi_bytes =
      (shared_gi->src_chunks.size() + shared_gi->src_rows.size()) *
      sizeof(uint32_t);

  // Two distinct chunks sharing 12 columns over >4 distinct gather indices:
  // duplicate pointers beyond index 4 must still be deduplicated.
  ColumnarChunk twelve_distinct_gi_chunk;
  twelve_distinct_gi_chunk.rows = 64;
  twelve_distinct_gi_chunk.columns.resize(12);
  std::vector<std::shared_ptr<ChunkGatherIndex>> gis;
  gis.reserve(6);
  for (size_t c = 0; c < 6; ++c) {
    gis.push_back(make_gi());
  }
  for (size_t c = 0; c < 12; ++c) {
    twelve_distinct_gi_chunk.columns[c].SetGathered(
        gis[c % 6], 0, ValueType::kInt64, false, false, true, false);
  }
  EXPECT_EQ(twelve_distinct_gi_chunk.EstimatedBytes() -
                single_gi_chunk.EstimatedBytes(),
            5 * gi_bytes);
}

TEST(ColumnarTableTest, EnsureRowsMaterializedStreamsWideGatheredTableToSpill) {
  struct RestoreBudget {
    size_t limit = QueryMemoryBudget::Global().Limit();
    RestoreBudget() = default;
    RestoreBudget(const RestoreBudget&) = delete;
    RestoreBudget& operator=(const RestoreBudget&) = delete;
    RestoreBudget(RestoreBudget&&) = delete;
    RestoreBudget& operator=(RestoreBudget&&) = delete;
    ~RestoreBudget() { QueryMemoryBudget::Global().ResetForTest(limit); }
  } restore_budget;
  QueryMemoryBudget::Global().ResetForTest(size_t{32} << 20);

  constexpr size_t kWideBytes = 16384;
  constexpr size_t kFanOutRows = 5000;
  Schema schema("t", {Column("pad", ValueType::kVarChar)});
  auto base = std::make_shared<ColumnarTable>();
  {
    ColumnarChunk ch;
    ch.InitFromSchema(schema);
    ch.AppendRow(Row({Value(std::string(kWideBytes, 'z'))}));
    base->AppendChunk(std::move(ch));
  }
  auto gi = std::make_shared<ChunkGatherIndex>();
  gi->source_table = base;
  gi->src_chunks.assign(kFanOutRows, 0);
  gi->src_rows.assign(kFanOutRows, 0);

  auto gathered = std::make_shared<ColumnarTable>();
  ColumnarChunk out_ch;
  out_ch.rows = kFanOutRows;
  out_ch.columns.resize(1);
  out_ch.columns[0].SetGathered(gi, 0, ValueType::kVarChar, false, false, true,
                                false);
  gathered->AppendChunk(std::move(out_ch));

  relational_detail::Relation rel;
  rel.schema = schema;
  rel.SetColumnarTable(std::move(gathered), true);

  ASSERT_EQ(rel.EnsureRowsMaterializedChecked(), Status::kSuccess);

  EXPECT_TRUE(rel.HasSpill());
  EXPECT_TRUE(rel.rows.empty());
  EXPECT_EQ(rel.spilled_rows_, kFanOutRows);
  size_t seen = 0;
  ASSERT_EQ(rel.ForEachRow([&](const Row& row) {
    if (seen == 0 || seen + 1 == kFanOutRows) {
      EXPECT_EQ(row[0].value.varchar_value.size(), kWideBytes);
    }
    ++seen;
  }),
            Status::kSuccess);
  EXPECT_EQ(seen, kFanOutRows);
}

TEST(ColumnarTableTest, TryAppendFailsWhenMemoryBudgetExhausted) {
  auto& budget = QueryMemoryBudget::Global();
  const size_t prev_limit = budget.Limit();
  struct BudgetGuard {
    QueryMemoryBudget& b;
    size_t restore_limit;
    ~BudgetGuard() {
      b.ResetForTest(restore_limit, /*isolate_from_process=*/false);
    }
  } guard{budget, prev_limit};
  budget.ResetForTest(/*limit_bytes=*/4096, /*isolate_from_process=*/true);

  Schema schema("t", {Column("a", ValueType::kInt64)});
  ColumnarChunk big_chunk;
  big_chunk.InitFromSchema(schema, 2048);
  for (int64_t i = 0; i < 2048; ++i) {
    big_chunk.AppendRow(Row({Value(i)}));
  }
  ColumnarTable dst;
  EXPECT_FALSE(dst.TryAppendChunk(ColumnarChunk(big_chunk)));
  EXPECT_EQ(dst.TryAppendChunkStatus(ColumnarChunk(big_chunk)).GetCode(),
            StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(dst.total_rows, 0U);

  ColumnarTable other;
  budget.ResetForTest(/*limit_bytes=*/64ULL << 20,
                      /*isolate_from_process=*/true);
  ASSERT_TRUE(other.TryAppendChunk(std::move(big_chunk)));
  other.memory_charge.reset();
  budget.ResetForTest(/*limit_bytes=*/4096, /*isolate_from_process=*/true);
  EXPECT_FALSE(dst.TryAppendTable(std::move(other)));
  EXPECT_EQ(dst.total_rows, 0U);
}

}  // namespace
}  // namespace tinylamb
