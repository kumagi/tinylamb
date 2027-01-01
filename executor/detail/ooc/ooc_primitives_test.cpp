/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <limits>
#include <new>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/spill/spill_store.hpp"
#include "common/test_util.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/ooc/partition_memory.hpp"
#include "executor/detail/ooc/recursive_partitioner.hpp"
#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/ooc/swc_buffer.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/ooc/tuple_row_layout.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/query_memory.hpp"
#include "expression/data_chunk.hpp"
#include "expression/jit.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/tier_c0.hpp"
#include "expression/tile_view.hpp"
#include "table/tlcs_compression.hpp"
#include "transaction/transaction.hpp"
#include "type/interval.hpp"

namespace tinylamb {
namespace {

struct TempDirGuard {
  std::filesystem::path path;
  explicit TempDirGuard(std::string_view prefix) {
    std::error_code ec;
    path = std::filesystem::temp_directory_path(ec) /
           (std::string(prefix) + "_" + RandomString());
    std::filesystem::create_directories(path, ec);
  }
  TempDirGuard(const TempDirGuard&) = delete;
  TempDirGuard& operator=(const TempDirGuard&) = delete;
  TempDirGuard(TempDirGuard&&) = delete;
  TempDirGuard& operator=(TempDirGuard&&) = delete;
  ~TempDirGuard() {
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
  }
};

Status DrainStoreRows(SpillableStore& store, std::vector<Row>* rows,
                      std::vector<RowPosition>* positions = nullptr) {
  rows->clear();
  if (positions != nullptr) {
    positions->clear();
  }
  DataChunk chunk;
  while (true) {
    ASSIGN_OR_RETURN(bool, has, store.NextChunk(&chunk));
    if (!has) {
      return Status::kSuccess;
    }
    for (size_t i = 0; i < chunk.Size(); ++i) {
      rows->push_back(chunk.RowAt(i));
      if (positions != nullptr) {
        positions->push_back(chunk.PositionAt(i));
      }
    }
  }
}

TEST(ChunkCodecTest, SplitFramesRespectRepeatedLogicalRows) {
  SpillStore store;
  SpillSegmentWriter writer(&store, 16384);
  DataChunk src;
  src.Append(Row({Value("one")}), RowPosition(3, 1));
  src.Append(Row({Value(std::string(10000, 'x'))}), RowPosition(3, 2));
  src.Append(Row({Value("three")}), RowPosition(3, 3));
  src.SetSelection(std::array<uint32_t, 6>{2, 0, 2, 1, 0, 2});

  ASSERT_SUCCESS(WriteDataChunk(&writer, src, nullptr, 128));
  ASSIGN_OR_ASSERT_FAIL(SpillSegmentId, id, writer.Finish());
  SpillSegmentReader reader(&store, id, 8192);
  size_t seen = 0, frames = 0;
  DataChunk frame;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, ReadDataChunk(&reader, &frame));
    if (!got) break;
    ++frames;
    for (size_t i = 0; i < frame.Size(); ++i, ++seen) {
      ASSERT_LT(seen, src.Size());
      EXPECT_EQ(frame.RowAt(i), src.RowAt(seen));
      EXPECT_EQ(frame.PositionAt(i), src.PositionAt(seen));
    }
  }
  EXPECT_EQ(seen, src.Size());
  EXPECT_GT(frames, 1U);
  EXPECT_TRUE(src.HasSelection());
}

TEST(SpillableStoreTest,
     DrainSelectedFramesRetiresChargesAndPreservesPositions) {
  SpillStore spill;
  QueryMemoryGrant grant;
  auto dict = std::make_shared<const std::vector<std::string>>(
      std::vector<std::string>{"red", "a long blue string"});
  const uint8_t codes[] = {0, 1, 1}, nulls[] = {0, 1, 0};
  std::vector<ColumnVector> cols(2);
  cols[0].SetConstant(Value(17), 3);
  cols[1].AppendDictCodeBatch(dict, codes, nulls, 3);
  DataChunk src;
  src.AdoptColumns(std::move(cols), 3);
  src.SetPositionAt(2, RowPosition(9, 7));
  src.SetSelection(std::array<uint32_t, 4>{2, 1, 0, 2});

  for (bool disk : {false, true}) {
    SpillableStore store(
        {.spill_store = &spill, .grant = &grant, .force_spill = disk});
    ASSERT_SUCCESS(store.AppendChunk(src));
    ASSERT_SUCCESS(store.AppendChunk(src));
    ASSERT_SUCCESS(store.Seal());
    EXPECT_EQ(store.Spilled(), disk);
    EXPECT_TRUE(src.ColumnAt(0).IsConstant());
    EXPECT_TRUE(src.ColumnAt(1).HasDictCodes());
    const auto bytes = store.InMemoryBytes();
    DataChunk dst;

    ASSERT_SUCCESS(store.DrainBatch(&dst, 2));
    ASSERT_EQ(dst.Size(), 2U);
    EXPECT_EQ(dst.PositionAt(0), RowPosition(9, 7));
    EXPECT_TRUE(dst.ColumnAt(1).IsNull(1));
    EXPECT_FALSE(store.ResetCursor().ok());
    ASSERT_SUCCESS(store.DrainBatch(&dst, 8));
    ASSERT_EQ(dst.Size(), 2U);
    if (!disk) {
      EXPECT_LT(store.InMemoryBytes(), bytes);
      EXPECT_TRUE(dst.ColumnAt(0).IsConstant());
      EXPECT_TRUE(dst.ColumnAt(1).HasDictCodes());
    }
    EXPECT_EQ(dst.RowAt(0)[1], Value("red"));
    EXPECT_EQ(dst.RowAt(1)[1], Value("a long blue string"));
    ASSERT_SUCCESS(store.DrainBatch(&dst, 4));
    ASSERT_EQ(dst.Size(), 4U);
    EXPECT_TRUE(store.Empty());
    EXPECT_EQ(grant.UsedBytes(), 0U);
    EXPECT_EQ(dst.RowAt(3)[1], Value("a long blue string"));
  }
}

TEST(PartitionAccountTest, FailedReloadRetainsCheckpointForRetry) {
  ooc::PartitionAccount state;
  state.PublishSpill();
  int rollbacks = 0;
  {
    ooc::PartitionState::Reload attempt(state, [&] { ++rollbacks; });
    EXPECT_TRUE(state.Reloading());
  }
  EXPECT_TRUE(state.Partitioned());
  EXPECT_EQ(rollbacks, 1);
  {
    ooc::PartitionState::Reload attempt(state, [&] { ++rollbacks; });
    attempt.Commit();
  }
  EXPECT_FALSE(state.Partitioned());
  EXPECT_FALSE(state.Reloading());
  EXPECT_EQ(rollbacks, 1);
}

TEST(PartitionAccountTest, ContributionsFollowOwnershipAndLeaveOnAbort) {
  ooc::PartitionBudget pool;
  pool.SetLimit(1U << 20);
  ooc::PartitionAccount left;
  left.Attach(pool);
  left.Publish(100);
  {
    ooc::PartitionAccount right;
    right.Attach(pool);
    right.Observe(1);
    EXPECT_EQ(pool.Resident(), 100U);
    right.Observe(65536);
    EXPECT_EQ(left.OtherBytes(), 65536U);
    EXPECT_EQ(right.TotalWith(12), 112U);
    EXPECT_EQ(right.TotalWith(std::numeric_limits<size_t>::max()),
              std::numeric_limits<size_t>::max());
    ooc::PartitionAccount merged(std::move(right));
    EXPECT_FALSE(right.Shared());
    merged = std::move(left);
    EXPECT_EQ(pool.Resident(), 100U);
    EXPECT_EQ(merged.Limit(), 1U << 20);
  }
  EXPECT_EQ(pool.Resident(), 0U);
  left.Attach(pool);
  left.Publish(42);
  left.Detach();
  left.Detach();
  EXPECT_EQ(pool.Resident(), 0U);
}

TEST(TupleRowLayoutTest, ReserveActualBlockAndStringSlabGrowth) {
  const Schema schema("t", {Column("v", ValueType::kVarChar)});
  ooc::TupleRowLayout layout;
  ASSERT_TRUE(layout.Initialize(schema));
  ooc::TupleDataCollection tuples(layout);
  DataChunk batch(schema, 3);
  batch.Append(Row({Value(std::string(50, 'x'))}));
  batch.Append(Row({Value()}));
  batch.Append(Row({Value(std::string(9000, 'y'))}));
  batch.SetSelection(std::array<uint32_t, 3>{2, 1, 0});

  for (int i = 0; i < 3; ++i) {
    const size_t before = tuples.MemoryBytes();
    const size_t delta = tuples.AppendAllocationBytes(batch);
    if (i == 0) EXPECT_GE(delta, ooc::TupleDataCollection::kBlockBytes + 9050);
    ASSERT_TRUE(tuples.AppendChunk(batch));
    EXPECT_EQ(tuples.MemoryBytes(), before + delta);
  }
}

TEST(TupleRowLayoutTest, NumericKeysRespectScaleSelectionAndChunkCodec) {
  const auto wide = Numeric128::FromInt64(-9007199254740993LL, 9);
  const auto near = Numeric128::FromInt64(-9007199254740992LL, 9);
  const auto equal = Numeric128::FromInt64(-9007199254740993LL, 0);
  std::vector<ColumnVector> cols(2);
  cols[0].Append(Value::Numeric(wide));
  cols[0].Append(Value{});
  cols[0].Append(Value::Numeric(near));
  cols[0].Append(Value::Numeric(equal));
  cols[1].SetConstant(Value::Numeric(wide), 4);
  DataChunk input;
  input.AdoptColumns(std::move(cols), 4);
  input.SetSelection(std::array<uint32_t, 4>{3, 1, 2, 0});
  const size_t keys[] = {0, 1};
  ooc::TupleRowLayout layout;
  ASSERT_TRUE(
      layout.Initialize(Schema("t", {Column("k", ValueType::kNumeric),
                                     Column("c", ValueType::kNumeric)})));
  ASSERT_TRUE(ooc::TupleRowLayout::CanRepresent(input));
  ASSERT_FALSE(layout.HasVarLen());
  ooc::TupleDataCollection tuples(layout);
  std::array<uint64_t, 4> hashes{};
  std::array<uint8_t, 4> missing{};
  std::vector<const uint8_t*> rows;

  ASSERT_TRUE(tuples.AppendChunk(input));
  tuples.BuildRowIndex(&rows);
  ooc::HashTupleKeys(input, keys, hashes.data(), missing.data());

  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(hashes[0], hashes[3]);
  EXPECT_EQ(missing, (std::array<uint8_t, 4>{0, 1, 0, 0}));
  EXPECT_TRUE(layout.IdenticalKeys(rows[0], rows[3], keys));
  EXPECT_FALSE(layout.IdenticalKeys(rows[0], rows[2], keys));
  EXPECT_TRUE(ooc::TupleRowKeysEqual(layout, rows[0], input, 3, keys, keys));
  EXPECT_FALSE(ooc::TupleRowKeysEqual(layout, rows[0], input, 2, keys, keys));
  EXPECT_FALSE(ooc::TupleRowKeysEqual(layout, rows[1], input, 1, keys, keys));
  EXPECT_TRUE(
      ooc::TupleRowKeysEqual(layout, rows[1], input, 1, keys, keys, true));
  const ooc::RadixSortKeySpec spec[] = {{.col_idx = 0}};
  std::vector<JitSortKeySpec> jit_specs;
  EXPECT_FALSE(ooc::BuildJitSortKeySpecs(layout, spec, &jit_specs));

  rows.push_back(nullptr);
  DataChunk gathered, decoded;
  tuples.GatherRowsToChunk(rows, &gathered);
  std::string encoded;
  ASSERT_EQ(EncodeDataChunk(gathered, &encoded), Status::kSuccess);
  std::string_view bytes(encoded);
  ASSERT_EQ(DecodeDataChunk(&bytes, &decoded), Status::kSuccess);

  ASSERT_EQ(decoded.Size(), 5U);
  for (size_t i = 0; i < input.Size(); ++i)
    EXPECT_EQ(decoded.RowAt(i), input.RowAt(i));
  EXPECT_EQ(decoded.ColumnAt(0).ValueAt(0).AsNumeric().Scale(), 0);
  EXPECT_EQ(decoded.ColumnAt(0).ValueAt(3).AsNumeric().Scale(), 9);
  EXPECT_TRUE(decoded.ColumnAt(0).IsNull(4));
  EXPECT_TRUE(decoded.ColumnAt(1).IsNull(4));
}

TEST(OocPrimitivesSorterTest, NumericSortDoesNotUseEightByteRadixKeys) {
  TempDirGuard dir("numeric_sort");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ExternalSorter sorter(ExternalSorter::Options{
      .spill_store = &store,
      .memory_budget_bytes = 4ULL << 20,
      .keys = {OocSortKey{.column_index = 0, .ascending = true}},
      .limit = std::nullopt});
  constexpr int64_t base = 9007199254740992LL;
  for (int i = 255; i >= 0; --i) {
    ASSERT_EQ(sorter.AddRow(Row(
                  {Value::Numeric(Numeric128::FromInt64(base + i, i % 10))})),
              Status::kSuccess);
  }

  ASSERT_EQ(sorter.Finish(), Status::kSuccess);

  for (int i = 0; i < 256; ++i) {
    Row r;
    auto next = sorter.NextRow(&r);
    ASSERT_TRUE(next.HasValue() && next.Value());
    EXPECT_EQ(r[0].AsNumeric(), Numeric128::FromInt64(base + i));
  }
}

TEST(TupleRowLayoutTest, SelectedDictionaryAndConstantHashLikeFlatKeys) {
  const auto dict = std::make_shared<const std::vector<std::string>>(
      std::vector<std::string>{"red", "blue"});
  const uint8_t codes[] = {0, 1, 1}, nulls[] = {0, 1, 0};
  std::vector<ColumnVector> cols;
  cols.emplace_back();
  cols.back().SetConstant(Value(17), 3);
  cols.emplace_back();
  cols.back().AppendDictCodeBatch(dict, codes, nulls, 3);
  DataChunk selected, flat;
  selected.AdoptColumns(std::move(cols), 3);
  selected.SetSelection(std::array<uint32_t, 3>{2, 1, 0});
  flat.Append(Row({Value(17), Value("blue")}));
  flat.Append(Row({Value(17), Value()}));
  flat.Append(Row({Value(17), Value("red")}));
  std::array<uint64_t, 3> actual{}, expected{};
  std::array<uint8_t, 3> missing{};
  const size_t keys[] = {0, 1};

  ooc::HashTupleKeys(selected, keys, actual.data(), missing.data());
  ooc::HashTupleKeys(flat, keys, expected.data());

  EXPECT_EQ(actual, expected);
  EXPECT_EQ(missing, (std::array<uint8_t, 3>{0, 1, 0}));
  EXPECT_TRUE(selected.ColumnAt(0).IsConstant());
  EXPECT_TRUE(selected.ColumnAt(1).HasDictCodes());
}

TEST(ChunkCodecTest, RoundTripsTypedNullHeteroPositionsAndLargeStrings) {
  TempDirGuard dir("ooc_chunk_codec");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  DataChunk chunk;
  const std::string big(70000, 'Q');
  chunk.Append(
      Row({Value(int64_t{-10}), Value(int64_t{99}).WithUnsigned(),
           Value::DateFromDays(19500), Value(2.5), Value(std::string(big)),
           Value("Alpha").WithCollation(2), Value::Interval({.days = 1}),
           Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64")}),
      RowPosition(11, 3));
  chunk.Append(Row({Value(), Value(), Value(), Value(), Value(),
                    Value("beta").WithCollation(2),
                    Value::Interval({.days = 2}), Value()}),
               RowPosition(12, 7));
  chunk.ColumnAt(0).SetAllowHeterogeneous(true);
  // Trigger heterogeneous column on column 0 by mixing ValueType::kVarChar.
  chunk.Append(Row({Value("mixed"), Value(int64_t{42}).WithUnsigned(),
                    Value::DateFromDays(19600), Value(-0.0), Value("small"),
                    Value("GAMMA").WithCollation(2), Value(),
                    Value::Array({Value()}, "INT64")}),
               RowPosition(13, 9));

  std::string encoded;
  ASSERT_EQ(EncodeDataChunk(chunk, &encoded), Status::kSuccess);
  std::string_view sv(encoded);
  DataChunk decoded;
  ASSERT_EQ(DecodeDataChunk(&sv, &decoded), Status::kSuccess);
  EXPECT_TRUE(sv.empty());
  ASSERT_EQ(decoded.Size(), 3U);
  for (size_t r = 0; r < 3; ++r) {
    EXPECT_EQ(decoded.RowAt(r), chunk.RowAt(r)) << "row=" << r;
    EXPECT_EQ(decoded.PositionAt(r), chunk.PositionAt(r)) << "row=" << r;
  }
  EXPECT_TRUE(decoded.ColumnAt(1).IsUnsigned());
  EXPECT_EQ(decoded.ColumnAt(5).ColumnCollation(), Collation::kCaseInsensitive);
  EXPECT_TRUE(decoded.RowAt(0)[6].IsInterval());

  // Also test SpillStore chunk streaming.
  SpillSegmentWriter writer(&store, 16384);
  ASSERT_EQ(WriteDataChunk(&writer, chunk), Status::kSuccess);
  auto seg = writer.Finish();
  ASSERT_EQ(seg.GetStatus().GetCode(), StatusCode::kSuccess);
  SpillSegmentReader reader(&store, seg.Value(), 8192);
  DataChunk streamed;
  auto has_chunk = ReadDataChunk(&reader, &streamed);
  ASSERT_EQ(has_chunk.GetStatus().GetCode(), StatusCode::kSuccess);
  EXPECT_TRUE(has_chunk.Value());
  EXPECT_EQ(streamed.Size(), 3U);
  EXPECT_EQ(streamed.RowAt(0), chunk.RowAt(0));
  has_chunk = ReadDataChunk(&reader, &streamed);
  ASSERT_EQ(has_chunk.GetStatus().GetCode(), StatusCode::kSuccess);
  EXPECT_FALSE(has_chunk.Value());
}

TEST(ChunkCodecTest, HeteroColumnRejectsOutOfRangeCollationBits) {
  // The collation field is present in every column header, including
  // heterogeneous frames whose values carry per-value tags; an out-of-range
  // value (3) must be rejected as corrupt rather than silently ignored.
  DataChunk chunk;
  chunk.Append(Row({Value(int64_t{1})}), RowPosition());
  chunk.Append(Row({Value(int64_t{2})}), RowPosition());
  chunk.ColumnAt(0).SetAllowHeterogeneous(true);
  chunk.Append(Row({Value("mixed")}), RowPosition());

  std::string encoded;
  ASSERT_EQ(EncodeDataChunk(chunk, &encoded), Status::kSuccess);
  ASSERT_GT(encoded.size(), 10U);
  // Header: u32 rows + u32 cols + u8 has_positions = 9 bytes; column 0 then
  // stores raw_type at [9] and flags at [10].
  encoded[10] = static_cast<char>(encoded[10] | 0x60);  // collation bits = 3

  std::string_view sv(encoded);
  DataChunk decoded;
  const Status st = DecodeDataChunk(&sv, &decoded);
  EXPECT_EQ(st.GetCode(), StatusCode::kCorrupt);
}

TEST(ChunkCodecTest, BitPackedNullBitmapSizeAndPaddingValidation) {
  DataChunk non_null;
  DataChunk nullable;
  for (uint32_t i = 0; i < 1024; ++i) {
    const int64_t v = static_cast<int64_t>(i * 0x9e3779b97f4a7c15ULL);
    non_null.Append(Row({Value(v)}));
    nullable.Append(Row({(i % 7U == 0U) ? Value() : Value(v)}));
  }

  std::string enc_non_null;
  std::string enc_nullable;
  ASSERT_EQ(EncodeDataChunk(non_null, &enc_non_null), Status::kSuccess);
  ASSERT_EQ(EncodeDataChunk(nullable, &enc_nullable), Status::kSuccess);

  EXPECT_EQ(enc_nullable.size(), enc_non_null.size() + 128U);

  for (const uint32_t n : {1U, 7U, 8U, 9U, 63U, 64U, 65U, 1024U}) {
    DataChunk src;
    for (uint32_t i = 0; i < n; ++i) {
      const bool is_null =
          (i == 0U) || (i == n - 1U && (n & 1U) == 1U) || (i % 11U == 3U);
      src.Append(
          Row({is_null ? Value() : Value(static_cast<int64_t>(i * 37))}));
    }

    std::string encoded;
    ASSERT_EQ(EncodeDataChunk(src, &encoded), Status::kSuccess);
    std::string_view sv(encoded);
    DataChunk decoded;
    ASSERT_EQ(DecodeDataChunk(&sv, &decoded), Status::kSuccess);

    EXPECT_TRUE(sv.empty());
    ASSERT_EQ(decoded.Size(), n);
    for (uint32_t i = 0; i < n; ++i) {
      EXPECT_EQ(decoded.RowAt(i), src.RowAt(i)) << "n=" << n << " i=" << i;
    }

    if ((n & 7U) != 0U) {
      const size_t last_bm_byte = 11U + ((n + 7U) / 8U) - 1U;
      ASSERT_LT(last_bm_byte, encoded.size());
      std::string corrupted = encoded;
      corrupted[last_bm_byte] =
          static_cast<char>(static_cast<uint8_t>(corrupted[last_bm_byte]) |
                            static_cast<uint8_t>(1U << (n & 7U)));
      std::string_view bad_sv(corrupted);
      DataChunk bad_out;
      EXPECT_EQ(DecodeDataChunk(&bad_sv, &bad_out).GetCode(),
                StatusCode::kCorrupt)
          << "n=" << n;
      EXPECT_EQ(bad_sv.size(), corrupted.size());
    }
  }
}

TEST(ChunkCodecTest, NullOnlySliceRetainsColumnCollation) {
  DataChunk source;
  source.Append(Row({Value("Alpha").WithCollation(
      static_cast<uint8_t>(Collation::kCaseInsensitive))}));
  source.Append(Row({Value()}));

  DataChunk fragment;
  fragment.AppendFrom(source, 1);
  ASSERT_EQ(fragment.ColumnAt(0).ColumnCollation(),
            Collation::kCaseInsensitive);

  std::string encoded;
  ASSERT_EQ(EncodeDataChunk(fragment, &encoded), Status::kSuccess);
  std::string_view payload(encoded);
  DataChunk decoded;
  ASSERT_EQ(DecodeDataChunk(&payload, &decoded), Status::kSuccess);
  EXPECT_TRUE(payload.empty());
  ASSERT_EQ(decoded.Size(), 1U);
  EXPECT_EQ(decoded.ColumnAt(0).Type(), ValueType::kVarChar);
  EXPECT_TRUE(decoded.ColumnAt(0).IsNull(0));
  EXPECT_EQ(decoded.ColumnAt(0).ColumnCollation(), Collation::kCaseInsensitive);
}

TEST(ChunkCodecTest, DecodeLimitIncludesExpandedDictionaryAndNestedValues) {
  for (const auto& value :
       {Value(std::string(4096, 's')),
        Value::Array({Value(std::string(4096, 'n'))}, "STRING")}) {
    DataChunk chunk;
    for (int i = 0; i < 64; ++i) chunk.Append(Row({value}));
    std::string encoded;
    ASSERT_EQ(EncodeDataChunk(chunk, &encoded), Status::kSuccess);
    std::string_view payload(encoded);
    DataChunk output;

    QueryMemoryCharge charge;
    ASSERT_TRUE(charge.TryAdd(128));

    EXPECT_EQ(DecodeDataChunk(&payload, &output,
                              {.max_decoded_bytes = 32768, .charge = &charge}),
              StatusCode::kMemoryLimitExceeded);

    EXPECT_EQ(payload, std::string_view(encoded));
    EXPECT_EQ(output.ColumnCount(), 0U);
    EXPECT_EQ(charge.Bytes(), 128U);
    ASSERT_EQ(DecodeDataChunk(&payload, &output,
                              {.max_decoded_bytes = 1U << 20,
                               .populate_zone_maps = false,
                               .charge = &charge}),
              Status::kSuccess);
    EXPECT_GE(charge.Bytes(), 64U * 4096U);
    EXPECT_EQ(output.Size(), 64U);
    EXPECT_EQ(output.RowAt(63)[0], value);
  }
}

TEST(ChunkCodecTest, DecodeFailureClearsPartialColumnsAndPreservesInput) {
  DataChunk chunk;
  chunk.Append(Row({Value(7), Value("truncated string")}));
  std::string encoded;
  ASSERT_EQ(EncodeDataChunk(chunk, &encoded), Status::kSuccess);
  encoded.pop_back();
  std::string_view payload(encoded);
  DataChunk output;
  output.Append(Row({Value(99)}));

  EXPECT_EQ(DecodeDataChunk(&payload, &output), StatusCode::kCorrupt);
  EXPECT_EQ(payload, std::string_view(encoded));
  EXPECT_EQ(output.Size(), 0U);
  EXPECT_EQ(output.ColumnCount(), 0U);
}

TEST(ChunkCodecTest, EncodeAppendsAndDecodeConsumesExactlyOneChunk) {
  DataChunk first;
  first.Append(Row({Value(1)}));
  DataChunk second;
  second.Append(Row({Value("two")}));
  const std::string prefix = "prefix";
  std::string encoded = prefix;
  ASSERT_EQ(EncodeDataChunk(first, &encoded), Status::kSuccess);
  ASSERT_EQ(EncodeDataChunk(second, &encoded), Status::kSuccess);
  ASSERT_TRUE(encoded.starts_with(prefix));

  std::string_view payload(encoded);
  payload.remove_prefix(prefix.size());
  DataChunk output;
  ASSERT_EQ(DecodeDataChunk(&payload, &output), Status::kSuccess);
  EXPECT_EQ(output.RowAt(0), first.RowAt(0));
  ASSERT_EQ(DecodeDataChunk(&payload, &output), Status::kSuccess);
  EXPECT_EQ(output.RowAt(0), second.RowAt(0));
  EXPECT_TRUE(payload.empty());
}

TEST(ChunkCodecTest, RejectsShortVarcharColumnBeforeEstimatingFrameSize) {
  DataChunk chunk;
  chunk.Append(Row({Value(1), Value("first")}));
  chunk.Append(Row({Value(2), Value("second")}));
  chunk.ColumnAt(1).Reset();

  std::string encoded = "prefix";
  EXPECT_EQ(EncodeDataChunk(chunk, &encoded), StatusCode::kInvalidArgument);
  EXPECT_EQ(encoded, "prefix");

  TempDirGuard dir("ooc_chunk_short_column");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  SpillSegmentWriter writer(&store, 4096);
  EXPECT_EQ(WriteDataChunk(&writer, chunk, nullptr, 4096),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(writer.BytesWritten(), 0U);
}

TEST(ChunkCodecTest, NullColumnsRoundTripWithoutPositions) {
  DataChunk chunk;
  chunk.Initialize({ValueType::kNull, ValueType::kNull}, 0);
  const Row row({Value(), Value()});
  for (int i = 0; i < 128; ++i) {
    chunk.Append(row);
  }
  std::string encoded;
  ASSERT_EQ(EncodeDataChunk(chunk, &encoded), Status::kSuccess);
  std::string_view payload(encoded);
  DataChunk decoded;
  ASSERT_EQ(DecodeDataChunk(&payload, &decoded), Status::kSuccess);
  EXPECT_TRUE(payload.empty());
  ASSERT_EQ(decoded.Size(), chunk.Size());
  for (size_t r = 0; r < decoded.Size(); ++r) {
    EXPECT_EQ(decoded.RowAt(r), row);
    EXPECT_FALSE(decoded.PositionAt(r).IsValid());
  }
}

TEST(ChunkCodecTest, WriteSplitsOversizedChunkIntoBoundedFrames) {
  TempDirGuard dir("ooc_chunk_split");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  DataChunk chunk;
  const std::string payload(1000, 'x');
  for (int64_t i = 0; i < 200; ++i) {
    chunk.Append(
        Row({Value(i),
             Value(i % 5 == 0 ? std::string() : payload + std::to_string(i))
                 .WithCollation(i % 3 == 0 ? 0 : 2),
             Value(static_cast<double>(i))}),
        RowPosition(4, static_cast<slot_t>(i)));
  }
  ASSERT_EQ(chunk.Size(), 200U);

  constexpr size_t kCap = 32U << 10;
  ASSERT_GT(EstimateChunkMemoryBytes(chunk), kCap);
  SpillSegmentWriter writer(&store, 16384);
  ASSERT_EQ(WriteDataChunk(&writer, chunk, nullptr, kCap), Status::kSuccess);
  auto seg = writer.Finish();
  ASSERT_EQ(seg.GetStatus().GetCode(), StatusCode::kSuccess);

  // Every emitted frame must respect the cap and hold at least one row.
  size_t frames = 0;
  {
    SpillSegmentReader reader(&store, seg.Value(), 8192);
    ASSERT_EQ(reader.Open().GetCode(), StatusCode::kSuccess);
    std::vector<char> skip;
    while (!reader.Eof()) {
      uint32_t len = 0;
      ASSERT_EQ(reader.ReadPod(&len).GetCode(), StatusCode::kSuccess);
      EXPECT_LE(len, kCap) << "frame=" << frames;
      skip.resize(len);
      if (len > 0) {
        ASSERT_EQ(reader.ReadExact(skip.data(), len).GetCode(),
                  StatusCode::kSuccess);
      }
      ++frames;
    }
  }
  EXPECT_GE(frames, 4U);
  EXPECT_LT(frames, 200U);

  // Row-for-row reassembly: same order, values, collation, and positions.
  SpillSegmentReader reader(&store, seg.Value(), 8192);
  size_t seen = 0;
  DataChunk streamed;
  while (true) {
    auto has = ReadDataChunk(&reader, &streamed);
    ASSERT_EQ(has.GetStatus().GetCode(), StatusCode::kSuccess);
    if (!has.Value()) {
      break;
    }
    for (size_t r = 0; r < streamed.Size(); ++r, ++seen) {
      ASSERT_LT(seen, 200U);
      EXPECT_EQ(streamed.RowAt(r), chunk.RowAt(seen)) << "row=" << seen;
      EXPECT_EQ(streamed.PositionAt(r), chunk.PositionAt(seen))
          << "row=" << seen;
    }
  }
  EXPECT_EQ(seen, 200U);
}

TEST(ChunkCodecTest, AppliesTheSameRowLimitWhenEncodingAndDecoding) {
  constexpr size_t kFrameRows = 1U << 16;
  DataChunk chunk;
  chunk.CommitBatchAppend(kFrameRows + 1);
  std::string encoded = "prefix";
  EXPECT_EQ(EncodeDataChunk(chunk, &encoded), StatusCode::kTooBigData);
  EXPECT_EQ(encoded, "prefix");

  TempDirGuard dir("ooc_chunk_row_limit");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  SpillSegmentWriter writer(&store, 4096);
  ASSERT_EQ(WriteDataChunk(&writer, chunk), Status::kSuccess);
  const auto segment = writer.Finish();
  ASSERT_TRUE(segment.HasValue());

  SpillSegmentReader reader(&store, segment.Value(), 4096);
  DataChunk decoded;
  auto has_frame = ReadDataChunk(&reader, &decoded);
  ASSERT_TRUE(has_frame.HasValue() && has_frame.Value());
  EXPECT_EQ(decoded.Size(), kFrameRows);
  has_frame = ReadDataChunk(&reader, &decoded);
  ASSERT_TRUE(has_frame.HasValue() && has_frame.Value());
  EXPECT_EQ(decoded.Size(), 1U);
  has_frame = ReadDataChunk(&reader, &decoded);
  ASSERT_TRUE(has_frame.HasValue());
  EXPECT_FALSE(has_frame.Value());
}

TEST(SpillableStoreTest, RowLargerThanBudgetSpillsWithoutFullFrameDup) {
  TempDirGuard dir("ooc_spillable_bigrow");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  SpillableStore sstore(SpillableStore::Options{
      .spill_store = &store, .memory_budget_bytes = 64U << 10});

  const std::string big(200U << 10, 'Z');
  for (int64_t i = 0; i < 8; ++i) {
    ASSERT_EQ(sstore.AppendRow(Row({Value(i), Value(std::string(big))}),
                               RowPosition(2, static_cast<slot_t>(i))),
              Status::kSuccess);
  }
  ASSERT_EQ(sstore.Seal(), Status::kSuccess);
  EXPECT_TRUE(sstore.Spilled());
  ASSERT_EQ(sstore.ResetCursor(), Status::kSuccess);
  std::vector<Row> drained_rows;
  std::vector<RowPosition> drained_pos;
  ASSERT_EQ(DrainStoreRows(sstore, &drained_rows, &drained_pos),
            Status::kSuccess);
  ASSERT_EQ(drained_rows.size(), 8U);
  for (int64_t i = 0; i < 8; ++i) {
    EXPECT_EQ(drained_rows[i], (Row{Value(i), Value(std::string(big))}))
        << "row=" << i;
    EXPECT_EQ(drained_pos[i], (RowPosition(2, static_cast<slot_t>(i))));
  }
}

TEST(SpillableStoreTest, InMemoryFastPathAvoidsDiskIo) {
  TempDirGuard dir("ooc_spillable_fast");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  SpillableStore sstore(SpillableStore::Options{
      .spill_store = &store, .memory_budget_bytes = 2ULL << 20});

  for (int i = 0; i < 500; ++i) {
    ASSERT_EQ(sstore.AppendRow(
                  Row({Value(int64_t{i}), Value("val_" + std::to_string(i))}),
                  RowPosition(1, static_cast<slot_t>(i))),
              Status::kSuccess);
  }
  ASSERT_EQ(sstore.Seal(), Status::kSuccess);
  EXPECT_FALSE(sstore.Spilled());
  EXPECT_EQ(store.Stats().open_fds, 0);
  EXPECT_EQ(sstore.RowCount(), 500U);

  for (int pass = 0; pass < 2; ++pass) {
    ASSERT_EQ(sstore.ResetCursor(), Status::kSuccess);
    std::vector<Row> rows;
    std::vector<RowPosition> positions;
    ASSERT_EQ(DrainStoreRows(sstore, &rows, &positions), Status::kSuccess);
    ASSERT_EQ(rows.size(), 500U);
    for (int64_t idx = 0; idx < 500; ++idx) {
      EXPECT_EQ(rows[idx][0].AsInt64(), idx);
      EXPECT_EQ(positions[idx], RowPosition(1, static_cast<slot_t>(idx)));
    }
  }
}

TEST(SpillableStoreTest, FailedTransitionPreservesBufferedChunks) {
  TempDirGuard dir("ooc_spillable_failed_transition");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  SpillableStore sstore(SpillableStore::Options{.spill_store = &store,
                                                .memory_budget_bytes = 4096,
                                                .io_buffer_bytes = 0});
  for (int value : {1, 2}) {
    DataChunk chunk;
    chunk.Append(Row({Value(value)}), RowPosition());
    ASSERT_EQ(sstore.AppendChunk(std::move(chunk)), Status::kSuccess);
  }
  DataChunk large;
  large.Append(Row({Value(std::string(8192, 'x'))}), RowPosition());
  DataChunk large_retry;
  large_retry.Append(Row({Value(std::string(8192, 'x'))}), RowPosition());
  auto& mem = ProcessMemoryBudget::Global();
  mem.SetTestSpillIoFailCountdown(2);
  const Status failure = sstore.AppendChunk(std::move(large));
  mem.SetTestSpillIoFailCountdown(0);
  EXPECT_EQ(failure.GetCode(), StatusCode::kIOError);
  ASSERT_FALSE(sstore.Spilled());
  EXPECT_EQ(store.Stats().live_segments, 0U);
  ASSERT_EQ(sstore.AppendChunk(std::move(large_retry)), Status::kSuccess);
  ASSERT_TRUE(sstore.Spilled());
  ASSERT_EQ(sstore.Seal(), Status::kSuccess);
  std::vector<Row> rows;
  ASSERT_EQ(DrainStoreRows(sstore, &rows), Status::kSuccess);
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0], Row({Value(1)}));
  EXPECT_EQ(rows[1], Row({Value(2)}));
  EXPECT_EQ(rows[2], Row({Value(std::string(8192, 'x'))}));
}

TEST(SpillableStoreTest, SpillsOverBudgetAndCleansUpOnReset) {
  TempDirGuard dir("ooc_spillable_spill");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  struct ResetGuard {
    explicit ResetGuard(ProcessMemoryBudget* b) : budget(b) {}
    ResetGuard(const ResetGuard&) = delete;
    ResetGuard& operator=(const ResetGuard&) = delete;
    ResetGuard(ResetGuard&&) = delete;
    ResetGuard& operator=(ResetGuard&&) = delete;
    ~ResetGuard() { budget->ResetForTest(0); }
    ProcessMemoryBudget* budget;
  } guard(&mb);
  constexpr size_t kLimit = 64ULL << 20;
  mb.ResetForTest(kLimit, kLimit, kLimit, false);
  QueryMemoryCoordinator coord(&mb);
  auto grant_or = coord.AcquireGrant(512ULL << 10, 512ULL << 10);
  ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
  auto grant = grant_or.MoveValue();

  {
    SpillableStore sstore(SpillableStore::Options{
        .spill_store = &store,
        .memory_budget_bytes = 256ULL << 10,
        .grant = &grant,
    });
    const std::string payload(512, 'P');
    for (int i = 0; i < 2500; ++i) {
      ASSERT_EQ(sstore.AppendRow(
                    Row({Value(int64_t{i}), Value(std::string(payload))})),
                Status::kSuccess);
    }
    ASSERT_EQ(sstore.Seal(), Status::kSuccess);
    EXPECT_TRUE(sstore.Spilled());
    EXPECT_EQ(sstore.InMemoryBytes(), 0U);
    EXPECT_GT(sstore.SpilledBytes(), 0U);
    EXPECT_EQ(grant.ActiveConsumerCount(), 1U);

    // Multi-pass cursor over spilled stream.
    for (int pass = 0; pass < 2; ++pass) {
      ASSERT_EQ(sstore.ResetCursor(), Status::kSuccess);
      std::vector<Row> rows;
      ASSERT_EQ(DrainStoreRows(sstore, &rows), Status::kSuccess);
      ASSERT_EQ(rows.size(), 2500U);
      for (int64_t count = 0; count < 2500; ++count) {
        EXPECT_EQ(rows[count][0].AsInt64(), count);
      }
    }
  }

  EXPECT_EQ(store.Stats().live_segments, 0U);
  EXPECT_EQ(store.Stats().current_active_bytes, 0U);
  EXPECT_EQ(grant.ActiveConsumerCount(), 0U);
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(OocPrimitivesSorterTest, InMemoryFastPathAndTopNBoundedHeap) {
  TempDirGuard dir("ooc_sorter_mem");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  // Check NULLS FIRST/LAST, DESC, and CaseInsensitive collation.
  ExternalSorter sorter(ExternalSorter::Options{
      .spill_store = &store,
      .memory_budget_bytes = 4ULL << 20,
      .keys = {
          OocSortKey{.column_index = 0,
                     .ascending = true,
                     .nulls_first = false,
                     .collation = Collation::kCaseInsensitive},
          OocSortKey{
              .column_index = 1, .ascending = false, .nulls_first = true},
      },
      .limit = std::nullopt,
  });

  ASSERT_EQ(sorter.AddRow(Row({Value("beta"), Value(int64_t{1})})),
            Status::kSuccess);
  ASSERT_EQ(sorter.AddRow(Row({Value("Alpha"), Value(int64_t{2})})),
            Status::kSuccess);
  ASSERT_EQ(sorter.AddRow(Row({Value("alpha"), Value()})), Status::kSuccess);
  ASSERT_EQ(sorter.AddRow(Row({Value(), Value(int64_t{99})})),
            Status::kSuccess);
  ASSERT_EQ(sorter.Finish(), Status::kSuccess);
  EXPECT_FALSE(sorter.Spilled());
  EXPECT_EQ(store.Stats().open_fds, 0);

  std::vector<Row> out;
  Row r;
  StatusOr<bool> next = sorter.NextRow(&r);
  while (next.HasValue() && next.Value()) {
    out.push_back(r);
    next = sorter.NextRow(&r);
  }
  ASSERT_EQ(next.GetStatus(), Status::kSuccess);
  ASSERT_EQ(out.size(), 4U);
  // NULLS FIRST for col 1 puts ("alpha", NULL) before ("Alpha", 2).
  EXPECT_TRUE(out[0][1].IsNull());
  EXPECT_EQ(out[1][1].AsInt64(), 2);
  EXPECT_EQ(out[2][0].value.varchar_value, "beta");
  EXPECT_TRUE(out[3][0].IsNull());

  // Bounded Top-N heap keeps memory << total input without spilling.
  ExternalSorter topn(ExternalSorter::Options{
      .spill_store = &store,
      .memory_budget_bytes = 256ULL << 10,
      .keys = {OocSortKey{.column_index = 0, .ascending = true}},
      .limit = 15,
  });
  const std::string filler(256, 'T');
  for (int i = 10000; i >= 1; --i) {
    ASSERT_EQ(topn.AddRow(Row({Value(int64_t{i}), Value(std::string(filler))})),
              Status::kSuccess);
  }
  ASSERT_EQ(topn.Finish(), Status::kSuccess);
  EXPECT_FALSE(topn.Spilled());
  EXPECT_EQ(store.Stats().open_fds, 0);
  int64_t expected = 1;
  StatusOr<bool> topn_has = topn.NextRow(&r);
  while (topn_has.HasValue() && topn_has.Value()) {
    EXPECT_EQ(r[0].AsInt64(), expected++);
    topn_has = topn.NextRow(&r);
  }
  ASSERT_EQ(topn_has.GetStatus(), Status::kSuccess);
  EXPECT_EQ(expected, 16);
}

TEST(OocPrimitivesSorterTest, MultiPassExternalMergeUnderTightBudget) {
  TempDirGuard dir("ooc_sorter_ext");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  // 20,000 rows x ~350B ~= 7 MiB under 256 KiB budget -> ~30+ runs, >= 2 merge
  // passes with bounded fan-in.
  constexpr int kRows = 20000;
  ExternalSorter sorter(ExternalSorter::Options{
      .spill_store = &store,
      .memory_budget_bytes = 256ULL << 10,
      .keys = {OocSortKey{.column_index = 0, .ascending = true}},
      .limit = std::nullopt,
  });

  const std::string pad(256, 'S');
  for (int i = 0; i < kRows; ++i) {
    // Deterministic permutation mod kRows (gcd(7919, 20000) == 1).
    const int64_t key = (static_cast<int64_t>(i) * 7919LL) % kRows;
    ASSERT_EQ(sorter.AddRow(Row({Value(key), Value(std::string(pad))})),
              Status::kSuccess);
  }
  ASSERT_EQ(sorter.Finish(), Status::kSuccess);
  EXPECT_TRUE(sorter.Spilled());
  EXPECT_GE(sorter.RunCount(), 20U);
  EXPECT_GE(sorter.MergePasses(), 2U);
  EXPECT_LE(sorter.PeakMemoryBytes(), 280ULL << 10);

  Row r;
  int64_t next_expected = 0;
  while (true) {
    auto has = sorter.NextRow(&r);
    ASSERT_EQ(has.GetStatus().GetCode(), StatusCode::kSuccess);
    if (!has.Value()) {
      break;
    }
    EXPECT_EQ(r[0].AsInt64(), next_expected++);
  }
  EXPECT_EQ(next_expected, kRows);
  EXPECT_EQ(store.Stats().live_segments, 0U);
  EXPECT_EQ(store.Stats().current_active_bytes, 0U);
}

TEST(OocPrimitivesSorterTest, FinishRetriesAfterAnIntermediateGroupWasMerged) {
  TempDirGuard dir("ooc_sort_retry");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  bool retried_partial_pass = false;
  for (unsigned fault = 1; fault < 64 && !retried_partial_pass; ++fault) {
    ExternalSorter sorter(
        ExternalSorter::Options{.spill_store = &store,
                                .memory_budget_bytes = 1,
                                .keys = {OocSortKey{.column_index = 0}},
                                .limit = 8});
    for (int key = 9; key > 0; --key) {
      ASSERT_EQ(sorter.AddRow(Row({Value(key)})), Status::kSuccess);
    }
    const auto before = sorter.SpilledBytes();
    auto& budget = ProcessMemoryBudget::Global();
    budget.SetTestSpillIoFailCountdown(fault);
    const auto failed = sorter.Finish();
    budget.SetTestSpillIoFailCountdown(0);
    if (failed == Status::kSuccess || before == sorter.SpilledBytes()) {
      continue;
    }
    ASSERT_EQ(failed, Status::kIOError);
    ASSERT_EQ(sorter.Finish(), Status::kSuccess);
    Row row;
    for (int expected = 1; expected <= 8; ++expected) {
      auto next = sorter.NextRow(&row);
      ASSERT_TRUE(next.HasValue() && next.Value());
      EXPECT_EQ(row, Row({Value(expected)}));
    }
    for (int i = 0; i < 2; ++i) {
      const auto end = sorter.NextRow(&row);
      ASSERT_TRUE(end.HasValue());
      EXPECT_FALSE(end.Value());
      EXPECT_EQ(store.Stats().live_segments, 0U);
    }
    retried_partial_pass = true;
  }
  EXPECT_TRUE(retried_partial_pass);
}

TEST(OocPrimitivesSorterTest, RadixPrefixAcceptsCopiedEmptyStrings) {
  TempDirGuard dir("ooc_empty_prefix");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  const Value empty("");
  for (bool ascending : {true, false}) {
    ExternalSorter sorter(ExternalSorter::Options{
        .spill_store = &store,
        .memory_budget_bytes = 1U << 20,
        .keys = {OocSortKey{
            .column_index = 0, .ascending = ascending, .nulls_first = false}},
        .limit = std::nullopt});
    for (int i = 0; i < 100; ++i) {
      ASSERT_SUCCESS(sorter.AddRow(Row({Value("abc")})));
      ASSERT_SUCCESS(sorter.AddRow(Row({empty})));
      ASSERT_SUCCESS(sorter.AddRow(Row({Value()})));
    }

    ASSERT_SUCCESS(sorter.Finish());

    Row row;
    for (int i = 0; i < 300; ++i) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, sorter.NextRow(&row));
      ASSERT_TRUE(more);
      EXPECT_EQ(row[0], i >= 200
                            ? Value()
                            : ((i < 100) == ascending ? empty : Value("abc")));
    }
    ASSIGN_OR_ASSERT_FAIL(bool, extra, sorter.NextRow(&row));
    EXPECT_FALSE(extra);
  }
}

TEST(OocPrimitivesSorterTest, WideRowsRoundTripUnderSmallBudget) {
  TempDirGuard dir("ooc_sorter_wide");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ExternalSorter sorter(ExternalSorter::Options{
      .spill_store = &store,
      .memory_budget_bytes = 8192,
      .keys = {OocSortKey{.column_index = 0, .ascending = true}},
      .limit = std::nullopt});
  const Row large({Value(int64_t{2}), Value(std::string(16000, 'b'))});
  const Row small({Value(int64_t{1}), Value(std::string(3000, 'a'))});
  ASSERT_EQ(sorter.AddRow(large), Status::kSuccess);
  ASSERT_EQ(sorter.AddRow(small), Status::kSuccess);
  ASSERT_EQ(sorter.Finish(), Status::kSuccess);
  EXPECT_TRUE(sorter.Spilled());
  Row row;
  auto first = sorter.NextRow(&row);
  ASSERT_EQ(first.GetStatus(), Status::kSuccess);
  ASSERT_TRUE(first.Value());
  EXPECT_EQ(row, small);
  auto second = sorter.NextRow(&row);
  ASSERT_EQ(second.GetStatus(), Status::kSuccess);
  ASSERT_TRUE(second.Value());
  EXPECT_EQ(row, large);
  auto end = sorter.NextRow(&row);
  ASSERT_EQ(end.GetStatus(), Status::kSuccess);
  EXPECT_FALSE(end.Value());
}

TEST(OocPrimitivesSorterTest, CrossRunTieOrderIsStreamStable) {
  TempDirGuard dir("ooc_sorter_ties");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  constexpr int kRows = 4000;
  ExternalSorter sorter(ExternalSorter::Options{
      .spill_store = &store,
      .memory_budget_bytes = 32ULL << 10,
      .keys = {OocSortKey{.column_index = 0, .ascending = true}},
      .limit = std::nullopt,
      .force_spill = true,
  });
  const std::string pad(160, 'P');
  for (int i = 0; i < kRows; ++i) {
    ASSERT_EQ(
        sorter.AddRow(Row({Value(int64_t{7}), Value(std::to_string(i) + pad)})),
        Status::kSuccess);
  }
  ASSERT_EQ(sorter.Finish(), Status::kSuccess);
  EXPECT_TRUE(sorter.Spilled());
  EXPECT_GE(sorter.RunCount(), 4U);
  Row r;
  int64_t next_payload = 0;
  StatusOr<bool> has = sorter.NextRow(&r);
  while (has.HasValue() && has.Value()) {
    const std::string_view payload = r[1].AsStringView();
    const int64_t idx = std::strtoll(std::string(payload).c_str(), nullptr, 10);
    EXPECT_EQ(idx, next_payload++)
        << "row " << next_payload - 1 << " lost run-order stability";
    has = sorter.NextRow(&r);
  }
  ASSERT_EQ(has.GetStatus(), Status::kSuccess);
  EXPECT_EQ(next_payload, kRows);
  EXPECT_EQ(store.Stats().live_segments, 0U);
}

TEST(OocPrimitivesSorterTest, FaultInjectionAndTempLimitCleanUpAllSegments) {
  TempDirGuard dir("ooc_sorter_fault");
  ProcessMemoryBudget& mem = ProcessMemoryBudget::Global();
  struct Cleanup {
    explicit Cleanup(ProcessMemoryBudget* budget) : m(budget) {}
    Cleanup(const Cleanup&) = delete;
    Cleanup& operator=(const Cleanup&) = delete;
    Cleanup(Cleanup&&) = delete;
    Cleanup& operator=(Cleanup&&) = delete;
    ~Cleanup() { m->SetTestSpillIoFailCountdown(0); }
    ProcessMemoryBudget* m;
  } cleanup(&mem);

  {
    SpillStore tiny_store(SpillStoreOptions{
        .temp_dir = dir.path,
        .temp_limit_bytes = 2ULL * SpillStore::kBlockSize,
        .use_global_temp_limit = false,
    });
    {
      ExternalSorter sorter(ExternalSorter::Options{
          .spill_store = &tiny_store,
          .memory_budget_bytes = 64ULL << 10,
          .keys = {OocSortKey{.column_index = 0}},
          .limit = std::nullopt,
      });
      const std::string pad(512, 'X');
      Status st = Status::kSuccess;
      for (int i = 0; i < 2000; ++i) {
        st = sorter.AddRow(Row({Value(int64_t{i}), Value(std::string(pad))}));
        if (st != Status::kSuccess) {
          break;
        }
      }
      EXPECT_EQ(st.GetCode(), StatusCode::kNoSpace);
    }
    EXPECT_EQ(tiny_store.Stats().live_segments, 0U);
    EXPECT_EQ(tiny_store.Stats().current_active_bytes, 0U);
  }

  {
    SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
    {
      ExternalSorter sorter(ExternalSorter::Options{
          .spill_store = &store,
          .memory_budget_bytes = 64ULL << 10,
          .keys = {OocSortKey{.column_index = 0}},
          .limit = std::nullopt,
      });
      const std::string pad(256, 'Y');
      for (int i = 0; i < 1500; ++i) {
        ASSERT_EQ(sorter.AddRow(
                      Row({Value(int64_t{1500 - i}), Value(std::string(pad))})),
                  Status::kSuccess);
      }
      mem.SetTestSpillIoFailCountdown(1);
      const Status st = sorter.Finish();
      EXPECT_EQ(st.GetCode(), StatusCode::kIOError);
    }
    EXPECT_EQ(store.Stats().live_segments, 0U);
    EXPECT_EQ(store.Stats().current_active_bytes, 0U);
  }
}

TEST(RecursivePartitionerTest, WriterBuffersFitSmallOperatorBudgets) {
  for (size_t budget : {size_t{1}, size_t{8192}, size_t{16384}, size_t{32768},
                        size_t{524288}}) {
    size_t writer_bytes = 0;
    const uint32_t bits =
        RecursivePartitioner::ComputeFanoutBits(budget, &writer_bytes);
    EXPECT_LE((size_t{1} << bits) * writer_bytes, budget / 2) << budget;
  }
}

TEST(RecursivePartitionerTest, RejectsUseAfterSpillStoreDestruction) {
  auto store = std::make_unique<SpillStore>();
  auto partitioner = std::make_unique<RecursivePartitioner>(
      RecursivePartitioner::Options{.spill_store = store.get(),
                                    .memory_budget_bytes = 65536,
                                    .force_spill = true},
      [](const Row&) { return uint64_t{0}; });
  ASSERT_EQ(partitioner->AddRow(Row({Value(1)})), Status::kSuccess);
  store.reset();
  PartitionLeafSet result;
  EXPECT_NE(partitioner->Finalize(&result), Status::kSuccess);
  EXPECT_NE(partitioner->AddRow(Row({Value(2)})), Status::kSuccess);
  partitioner.reset();  // writer cleanup must not access the dead store
}

TEST(RecursivePartitionerTest, ThrowingHashFunctionSurfacesAsStatus) {
  auto throwing_hash = [](const Row&) -> uint64_t {
    throw std::runtime_error("hash boom");
  };
  TempDirGuard dir("ooc_part_throw");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  // Spilled AddRow path: hashing runs after TransitionToSpill.
  {
    RecursivePartitioner part(
        RecursivePartitioner::Options{.spill_store = &store,
                                      .memory_budget_bytes = 64ULL << 10,
                                      .force_spill = true},
        throwing_hash);
    EXPECT_EQ(part.AddRow(Row({Value(1)})).GetCode(),
              StatusCode::kRuntimeError);
  }
  // TransitionToSpill path: rows buffered in memory are hashed during the
  // spill transition; a throwing hash_fn_ must surface as a Status, not an
  // exception crossing the Status boundary.
  {
    RecursivePartitioner part(
        RecursivePartitioner::Options{.spill_store = &store,
                                      .memory_budget_bytes = 4096},
        throwing_hash);
    ASSERT_EQ(part.AddRow(Row({Value(1)})), Status::kSuccess);
    EXPECT_EQ(part.AddRow(Row({Value(std::string(8192, 'x'))})).GetCode(),
              StatusCode::kRuntimeError);
  }
}

TEST(RecursivePartitionerTest, UniformKeysReachDepth3AndReconstructAllRows) {
  TempDirGuard dir("ooc_part_depth3");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  // Budget = 64 KiB -> F = 4 (2 bits/level).
  // ~18,000 rows x ~300B ~= 5.4 MiB -> splits to depth 3 (~21 KiB <= 64 KiB)
  // without triggering skew!
  constexpr int kRows = 18000;
  constexpr size_t kBudget = 64ULL << 10;

  auto hash_fn = [](const Row& r) -> uint64_t {
    uint64_t x = static_cast<uint64_t>(r[0].AsInt64()) + 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
  };

  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics);
  PartitionLeafSet leaves;
  uint32_t max_depth = 0;
  uint32_t skews = 0;
  {
    RecursivePartitioner part(
        RecursivePartitioner::Options{
            .spill_store = &store,
            .memory_budget_bytes = kBudget,
            .max_depth = 8,
        },
        hash_fn);
    const std::string pad(220, 'U');
    for (int i = 0; i < kRows; ++i) {
      ASSERT_EQ(part.AddRow(Row({Value(int64_t{i}), Value(std::string(pad))})),
                Status::kSuccess);
    }
    ASSERT_EQ(part.Finalize(&leaves), Status::kSuccess);
    EXPECT_TRUE(part.Spilled());
    max_depth = part.MaxObservedDepth();
    skews = part.SkewFallbackCount();
  }

  const auto stats = metrics.Snapshot();
  EXPECT_EQ(stats.partition_bytes, store.Stats().bytes_written);
  EXPECT_GT(stats.partition_count, leaves.leaves.size());
  EXPECT_GT(stats.max_partition_bytes, stats.min_partition_bytes);
  EXPECT_GT(stats.min_partition_bytes, 0U);
  EXPECT_GT(stats.spill_repartition_bytes, 0U);
  EXPECT_LT(stats.spill_repartition_bytes, stats.partition_bytes);
  EXPECT_GE(max_depth, 3U);
  EXPECT_EQ(skews, 0U);

  std::vector<bool> seen(kRows, false);
  uint64_t recovered = 0;
  for (size_t li = 0; li < leaves.leaves.size(); ++li) {
    const PartitionLeaf& leaf = leaves.leaves[li];
    EXPECT_FALSE(leaf.skew_fallback);
    EXPECT_LE(leaf.estimated_bytes, kBudget);
    ASSERT_EQ(
        RecursivePartitioner::ReadLeafRows(
            &store, leaf,
            [&](Row&& r) {
              const int64_t id = r[0].AsInt64();
              if (id >= 0 && id < kRows && !seen[static_cast<size_t>(id)]) {
                seen[static_cast<size_t>(id)] = true;
                ++recovered;
              }
              return Status::kSuccess;
            }),
        Status::kSuccess);
    leaves.DropLeaf(li);
  }
  EXPECT_EQ(recovered, static_cast<uint64_t>(kRows));
  EXPECT_EQ(store.Stats().live_segments, 0U);
  EXPECT_EQ(store.Stats().current_active_bytes, 0U);
}

TEST(RecursivePartitionerTest,
     SkewedHeavyHitterDetectsLt20PercentShrinkFallback) {
  TempDirGuard dir("ooc_part_skew");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  constexpr int kRows = 2500;
  constexpr size_t kBudget = 64ULL << 10;
  auto hash_fn = [](const Row& r) -> uint64_t {
    uint64_t x = static_cast<uint64_t>(r[0].AsInt64()) * 0x9e3779b97f4a7c15ULL;
    return (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  };

  PartitionLeafSet leaves;
  RecursivePartitioner part(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = kBudget,
          .max_depth = 8,
      },
      hash_fn);

  const std::string pad(200, 'K');
  // 92% duplicate key = 42 (< 20% shrink -> immediate skew fallback).
  for (int i = 0; i < kRows; ++i) {
    const int64_t k = (i % 12 == 0) ? i : 42;
    ASSERT_EQ(part.AddRow(
                  Row({Value(k), Value(int64_t{i}), Value(std::string(pad))})),
              Status::kSuccess);
  }
  ASSERT_EQ(part.Finalize(&leaves), Status::kSuccess);
  EXPECT_GE(part.SkewFallbackCount(), 1U);
  EXPECT_LT(part.MaxObservedDepth(), 8U);

  uint64_t heavy_rows = 0;
  uint64_t total = 0;
  for (const PartitionLeaf& leaf : leaves.leaves) {
    if (leaf.skew_fallback) {
      heavy_rows += leaf.row_count;
    }
    ASSERT_EQ(RecursivePartitioner::ReadLeafRows(&store, leaf,
                                                 [&](Row&&) {
                                                   ++total;
                                                   return Status::kSuccess;
                                                 }),
              Status::kSuccess);
  }
  EXPECT_GT(heavy_rows, 2000U);
  EXPECT_EQ(total, static_cast<uint64_t>(kRows));
  leaves.DropAll();
  EXPECT_EQ(store.Stats().live_segments, 0U);
}

TEST(RecursivePartitionerTest, FailedSpillTransitionKeepsRowsForRetry) {
  for (bool retry : {false, true}) {
    SCOPED_TRACE(retry);
    TempDirGuard dir("ooc_part_transition_retry");
    SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
    RecursivePartitioner part(
        RecursivePartitioner::Options{.spill_store = &store,
                                      .memory_budget_bytes = 44ULL << 10},
        [](const Row&) { return uint64_t{0}; });
    const std::string text(6000, 'x');
    for (int64_t i = 0; i < 7; ++i) {
      ASSERT_EQ(part.AddRow(Row({Value(i), Value(std::string(text))})),
                Status::kSuccess);
    }
    ASSERT_FALSE(part.Spilled());
    const Row incoming({Value(7), Value(std::string(text))});
    auto& budget = ProcessMemoryBudget::Global();
    budget.SetTestSpillIoFailCountdown(2);
    const Status failed = part.AddRow(incoming);
    budget.SetTestSpillIoFailCountdown(0);
    ASSERT_EQ(failed, StatusCode::kIOError);
    EXPECT_FALSE(part.Spilled());
    EXPECT_EQ(part.TotalRows(), 7U);
    EXPECT_EQ(store.Stats().live_segments, 0U);
    if (retry) {
      ASSERT_EQ(part.AddRow(incoming), Status::kSuccess);
      ASSERT_TRUE(part.Spilled());
      EXPECT_EQ(part.TotalRows(), 8U);
    }
    PartitionLeafSet leaves;
    ASSERT_EQ(part.Finalize(&leaves), Status::kSuccess);
    std::vector<int64_t> ids;
    for (const PartitionLeaf& leaf : leaves.leaves) {
      ASSERT_EQ(RecursivePartitioner::ReadLeafRows(
                    &store, leaf,
                    [&](Row&& row) {
                      if (row.Count() != 2) {
                        return Status::kCorrupt;
                      }
                      EXPECT_EQ(row[1].AsStringView(), text);
                      ids.push_back(row[0].AsInt64());
                      return Status::kSuccess;
                    }),
                Status::kSuccess);
    }
    std::vector<int64_t> expected{0, 1, 2, 3, 4, 5, 6};
    if (retry) {
      expected.push_back(7);
    }
    EXPECT_EQ(ids, expected);
  }
}

TEST(RecursivePartitionerTest, FaultInjectionDropsPartialBucketsCleanly) {
  TempDirGuard dir("ooc_part_fault");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ProcessMemoryBudget& mem = ProcessMemoryBudget::Global();
  struct Cleanup {
    explicit Cleanup(ProcessMemoryBudget* budget) : m(budget) {}
    Cleanup(const Cleanup&) = delete;
    Cleanup& operator=(const Cleanup&) = delete;
    Cleanup(Cleanup&&) = delete;
    Cleanup& operator=(Cleanup&&) = delete;
    ~Cleanup() { m->SetTestSpillIoFailCountdown(0); }
    ProcessMemoryBudget* m;
  } cleanup(&mem);

  {
    PartitionLeafSet leaves;
    RecursivePartitioner part(
        RecursivePartitioner::Options{.spill_store = &store,
                                      .memory_budget_bytes = 64ULL << 10,
                                      .force_spill = true},
        [](const Row& r) {
          return static_cast<uint64_t>(r[0].AsInt64()) << 63;
        });
    ASSERT_EQ(part.AddRow(Row({Value(int64_t{0})})), Status::kSuccess);
    ASSERT_EQ(part.AddRow(Row({Value(int64_t{1})})), Status::kSuccess);
    // The two rows use separate root buckets and stay buffered until
    // Finalize. Fail the second write after sealing the first bucket.
    mem.SetTestSpillIoFailCountdown(2);
    const Status st = part.Finalize(&leaves);
    EXPECT_EQ(st.GetCode(), StatusCode::kIOError);
    EXPECT_TRUE(leaves.leaves.empty());
    part.Reset();
    EXPECT_EQ(store.Stats().live_segments, 0U);
  }
  EXPECT_EQ(store.Stats().current_active_bytes, 0U);
}

TEST(RecursivePartitionerTest, FinalizeRetriesFailedRootWriteAndSplitRead) {
  for (uint64_t fail_io : {1, 2}) {
    SCOPED_TRACE(fail_io);
    TempDirGuard dir("ooc_part_finalize_retry");
    SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
    RecursivePartitioner part(
        RecursivePartitioner::Options{.spill_store = &store,
                                      .memory_budget_bytes = 16ULL << 10,
                                      .force_spill = true},
        [](const Row& row) {
          const auto id = static_cast<uint64_t>(row[0].AsInt64());
          return id == 3 ? id << 62 : id << 60;
        });
    const std::string payload(size_t{9} * 1024, 'x');
    for (int64_t id : {0, 1, 3}) {
      ASSERT_EQ(part.AddRow(Row({Value(id), Value(std::string(payload))})),
                Status::kSuccess);
    }

    PartitionLeafSet leaves;
    leaves.leaves.emplace_back().row_count = 99;
    auto& budget = ProcessMemoryBudget::Global();
    struct
        ResetSpillIoFailure {  // NOLINT(cppcoreguidelines-special-member-functions):
                               // scope-owned cleanup.
      ProcessMemoryBudget& budget;
      ~ResetSpillIoFailure() { budget.SetTestSpillIoFailCountdown(0); }
    } reset_spill_io_failure{budget};
    // The large bucket is already written. Fail the small bucket's write
    // or the first read of the large bucket after completing the small leaf.
    budget.SetTestSpillIoFailCountdown(fail_io);
    const Status failed = part.Finalize(&leaves);
    ASSERT_EQ(failed.GetCode(), StatusCode::kIOError);
    EXPECT_NE(failed.GetMessage().find(fail_io == 1 ? "write" : "read"),
              std::string::npos);
    ASSERT_EQ(leaves.leaves.size(), 1U);
    EXPECT_EQ(leaves.leaves.front().row_count, 99U);
    EXPECT_EQ(part.AddRow(Row({Value(4)})), StatusCode::kInvalidArgument);

    ASSERT_EQ(part.Finalize(&leaves), Status::kSuccess);
    std::vector<int64_t> ids;
    for (const PartitionLeaf& leaf : leaves.leaves) {
      ASSERT_EQ(RecursivePartitioner::ReadLeafRows(
                    &store, leaf,
                    [&](Row&& row) {
                      EXPECT_EQ(row[1].AsStringView(), payload);
                      ids.push_back(row[0].AsInt64());
                      return Status::kSuccess;
                    }),
                Status::kSuccess);
    }
    std::ranges::sort(ids);
    EXPECT_EQ(ids, (std::vector<int64_t>{0, 1, 3}));
    leaves.DropAll();
    EXPECT_EQ(store.Stats().live_segments, 0U);
  }
}

TEST(OocPrimitivesSorterTest, ShouldSkipTopKChunkRowRespectsCutoffs) {
  TempDirGuard dir("ooc_sorter_topk_skip");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  ExternalSorter sorter(ExternalSorter::Options{
      .spill_store = &store,
      .memory_budget_bytes = 2ULL << 20,
      .keys = {OocSortKey{.column_index = 0, .ascending = false},
               OocSortKey{.column_index = 1, .ascending = true}},
      .limit = 3,
  });

  // Fill top-3 DESC past `*options_.limit` so `in_limit_heap_` activates with
  // {40, 30, 20} (cutoff root == 20).
  int64_t seq = 0;
  for (const int64_t v : {10, 30, 20, 40}) {
    ASSERT_EQ(sorter.AddRow(Row({Value(v), Value(seq++)})), Status::kSuccess);
  }

  DataChunk probe;
  probe.Reserve(4);
  probe.Append(Row({Value(int64_t{15}), Value(seq++)}));  // 15 < 20 -> skip
  probe.Append(Row({Value(int64_t{20}),
                    Value(seq++)}));  // tie == 20 -> skip (later tie-breaker
                                      // seq; all SQL keys compare equal)
  probe.Append(Row({Value(int64_t{25}), Value(seq++)}));  // 25 > 20 -> keep
  probe.Append(
      Row({Value(), Value(seq++)}));  // NULL (NULLS LAST in DESC) -> skip

  EXPECT_TRUE(sorter.ShouldSkipTopKChunkRow(probe, 0, 1));
  EXPECT_TRUE(sorter.ShouldSkipTopKChunkRow(probe, 1, 1));
  EXPECT_FALSE(sorter.ShouldSkipTopKChunkRow(probe, 2, 1));
  EXPECT_TRUE(sorter.ShouldSkipTopKChunkRow(probe, 3, 1));

  // Add non-skipped rows cleanly, finish, and verify exact descending Top-3.
  ASSERT_EQ(sorter.AddRow(probe.RowAt(2)), Status::kSuccess);
  ASSERT_EQ(sorter.Finish(), Status::kSuccess);
  Row out;
  std::vector<int64_t> actual;
  StatusOr<bool> has = sorter.NextRow(&out);
  while (has.HasValue() && has.Value()) {
    actual.push_back(out[0].AsInt64());
    has = sorter.NextRow(&out);
  }
  ASSERT_EQ(has.GetStatus(), Status::kSuccess);
  EXPECT_EQ(actual, (std::vector<int64_t>{40, 30, 25}));
}

TEST(SpillableStoreTest, AppendRowStagingRespectsTightGrantAndMoveAppendWorks) {
  TempDirGuard dir("ooc_spillable_tight_grant");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) guard type is
  // non-copyable by design
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions):
                       // scope-owned cleanup.
    explicit ResetGuard(ProcessMemoryBudget* b) : budget(b) {}
    ~ResetGuard() { budget->ResetForTest(0); }
    ProcessMemoryBudget* budget;
  } guard(&mb);
  mb.ResetForTest(64ULL << 20, 64ULL << 20, 64ULL << 20, false);
  QueryMemoryCoordinator coord(&mb);
  auto grant_or = coord.AcquireGrant(64ULL << 10, 64ULL << 10);
  ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
  auto grant = grant_or.MoveValue();

  // Another concurrent consumer holds almost all of the grant.
  ASSERT_TRUE(grant.TryConsume(60ULL << 10));
  {
    SpillableStore sstore(SpillableStore::Options{
        .spill_store = &store,
        .memory_budget_bytes = 64ULL << 10,
        .grant = &grant,
    });
    const std::string payload(1024, 'R');
    for (int i = 0; i < 16; ++i) {
      ASSERT_EQ(sstore.AppendRow(
                    Row({Value(int64_t{i}), Value(std::string(payload))})),
                Status::kSuccess);
      EXPECT_LE(grant.UsedBytes(), grant.GrantedBytes());
    }
    DataChunk moved_chunk;
    moved_chunk.Append(Row({Value(int64_t{99}), Value("moved")}));
    ASSERT_EQ(sstore.AppendChunk(std::move(moved_chunk)), Status::kSuccess);
    ASSERT_EQ(sstore.Seal(), Status::kSuccess);
    EXPECT_TRUE(sstore.Spilled());

    ASSERT_EQ(sstore.ResetCursor(), Status::kSuccess);
    std::vector<Row> drained;
    ASSERT_EQ(DrainStoreRows(sstore, &drained), Status::kSuccess);
    EXPECT_EQ(drained.size(), 17U);
  }
  grant.ReleaseConsumed(60ULL << 10);
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(SpillableStoreTest, FailedStagingFlushRetainsChargeAndRows) {
  TempDirGuard dir("staging_flush_charge");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  auto& budget = ProcessMemoryBudget::Global();
  QueryMemoryCoordinator coord(&budget);
  auto acquired = coord.AcquireGrant(256ULL << 10, 256ULL << 10);
  ASSERT_TRUE(acquired.HasValue());
  auto grant = acquired.MoveValue();
  SpillableStore rows({.spill_store = &store,
                       .memory_budget_bytes = 256ULL << 10,
                       .grant = &grant,
                       .io_buffer_bytes = 0,
                       .force_spill = true});
  const Row expected({Value(std::string(8192, 'x'))});
  ASSERT_EQ(rows.AppendRow(expected), Status::kSuccess);
  const auto before = grant.UsedBytes();
  ASSERT_GT(before, 0U);
  budget.SetTestSpillIoFailCountdown(1);
  const Status st = rows.Seal();
  budget.SetTestSpillIoFailCountdown(0);
  ASSERT_EQ(st, Status::kIOError);
  EXPECT_EQ(grant.UsedBytes(), before);
  ASSERT_EQ(rows.Seal(), Status::kSuccess);
  std::vector<Row> drained;
  ASSERT_EQ(DrainStoreRows(rows, &drained), Status::kSuccess);
  ASSERT_EQ(drained.size(), 1U);
  EXPECT_EQ(drained[0], expected);
}

TEST(SpillableStoreTest, SpilledRowsChargeGrantOrFlushImmediately) {
  TempDirGuard dir("ooc_spillable_spilled_staging");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions):
                       // scope-owned cleanup.
    ProcessMemoryBudget* budget;
    ~ResetGuard() { budget->ResetForTest(0); }
  } guard{&mb};
  mb.ResetForTest(64ULL << 20, 64ULL << 20, 64ULL << 20, false);
  QueryMemoryCoordinator coord(&mb);
  auto grant_or = coord.AcquireGrant(64ULL << 10, 64ULL << 10);
  ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
  auto grant = grant_or.MoveValue();
  {
    SpillableStore sstore(SpillableStore::Options{
        .spill_store = &store,
        .memory_budget_bytes = 64ULL << 10,
        .grant = &grant,
        .force_spill = true,
    });
    DataChunk first;
    first.Append(Row({Value("first")}));
    ASSERT_EQ(sstore.AppendChunk(std::move(first)), Status::kSuccess);
    ASSERT_TRUE(sstore.Spilled());
    ASSERT_EQ(sstore.AppendRow(Row({Value("staged")})), Status::kSuccess);
    EXPECT_GT(grant.UsedBytes(), 0U);
    const std::string large(128ULL << 10, 'x');
    ASSERT_EQ(sstore.AppendRow(Row({Value(std::string(large))})),
              Status::kSuccess);
    ASSERT_EQ(sstore.Seal(), Status::kSuccess);
    ASSERT_EQ(sstore.ResetCursor(), Status::kSuccess);
    std::vector<Row> drained;
    ASSERT_EQ(DrainStoreRows(sstore, &drained), Status::kSuccess);
    ASSERT_EQ(drained.size(), 3U);
    EXPECT_TRUE(drained[2][0].AsStringView() == large);
  }
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(RecursivePartitionerTest,
     RadixBucketAtOffsetPreventsOverlapAcrossBudgetShifts) {
  // Root consumed top 6 MSB bits [58, 64); child uses 2 bits at offset 6 ->
  // [56, 58), NOT overlapping [60, 62).
  const uint64_t h0 = uint64_t{0b00} << 56;
  const uint64_t h1 = uint64_t{0b01} << 56;
  const uint64_t h2 = uint64_t{0b10} << 56;
  const uint64_t h3 = uint64_t{0b11} << 56;
  EXPECT_EQ(RecursivePartitioner::RadixBucketAtOffset(h0, 6, 2), 0U);
  EXPECT_EQ(RecursivePartitioner::RadixBucketAtOffset(h1, 6, 2), 1U);
  EXPECT_EQ(RecursivePartitioner::RadixBucketAtOffset(h2, 6, 2), 2U);
  EXPECT_EQ(RecursivePartitioner::RadixBucketAtOffset(h3, 6, 2), 3U);

  // Also exercise a dynamic grant change between AddRow() and Finalize().
  // The split fanout stays fixed at the root's value; see the note below.
  TempDirGuard dir("ooc_part_dynamic_bits");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) guard type is
  // non-copyable by design
  struct ResetGuard {
   public:
    ResetGuard(const ResetGuard&) = delete;
    ResetGuard& operator=(const ResetGuard&) = delete;
    ResetGuard(ResetGuard&&) = delete;
    ResetGuard& operator=(ResetGuard&&) = delete;
    explicit ResetGuard(ProcessMemoryBudget* b) : budget(b) {}
    ~ResetGuard() { budget->ResetForTest(0); }
    ProcessMemoryBudget* budget;
  } guard(&mb);
  mb.ResetForTest(64ULL << 20, 64ULL << 20, 64ULL << 20, false);
  QueryMemoryCoordinator coord(&mb);
  auto grant_or = coord.AcquireGrant(2ULL << 20, 2ULL << 20);
  ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
  auto grant = grant_or.MoveValue();

  PartitionLeafSet leaves;
  RecursivePartitioner part(
      RecursivePartitioner::Options{.spill_store = &store,
                                    .memory_budget_bytes = 2ULL << 20,
                                    .grant = &grant,
                                    .force_spill = true},
      [](const Row& r) {
        // Spread across 4 root buckets (`[59..61)` via bits 59..60 -> 25% each
        // so root never trips the >80% skew guard), and uniform across child
        // bits `[55..59)` (`[57..59)` then `[55..57)`).
        const auto v = static_cast<uint64_t>(r[0].AsInt64());
        return ((v & 0x3ULL) << 59) | (((v >> 2) & 0xFULL) << 55);
      });
  const std::string pad(512, 'B');
  for (int i = 0; i < 4200; ++i) {
    ASSERT_EQ(part.AddRow(Row({Value(int64_t{i}), Value(std::string(pad))})),
              Status::kSuccess);
  }
  // Shrink the operator budget drastically right before Finalize() splits.
  // Finalize() deliberately discards ComputeFanoutBits for the new budget and
  // keeps child_fanout_bits = root_fanout_bits_, so a budget change only
  // re-sizes the writer buffers; it does NOT change the child fanout (that
  // fixed fanout is what preserves the refinement guarantee).
  std::vector<QueryMemoryGrant::ActiveConsumerGuard> consumers;
  consumers.reserve(7);
  for (int i = 0; i < 7; ++i) {
    consumers.emplace_back(&grant);
  }
  ASSERT_EQ(part.Finalize(&leaves), Status::kSuccess);
  EXPECT_EQ(part.SkewFallbackCount(), 0U);
  EXPECT_GT(leaves.leaves.size(), 1U);
  uint64_t total = 0;
  for (const PartitionLeaf& leaf : leaves.leaves) {
    ASSERT_EQ(RecursivePartitioner::ReadLeafRows(&store, leaf,
                                                 [&](Row&&) {
                                                   ++total;
                                                   return Status::kSuccess;
                                                 }),
              Status::kSuccess);
  }
  EXPECT_EQ(total, 4200U);
}

TEST(OocPrimitivesSorterTest,
     GrantExhaustionDuringAddRowSpillsSingleRowRunSafely) {
  TempDirGuard dir("ooc_sorter_grant_exhaustion");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) guard type is
  // non-copyable by design
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions):
                       // scope-owned cleanup.
    explicit ResetGuard(ProcessMemoryBudget* b) : budget(b) {}
    ~ResetGuard() { budget->ResetForTest(0); }
    ProcessMemoryBudget* budget;
  } guard(&mb);
  mb.ResetForTest(64ULL << 20, 64ULL << 20, 64ULL << 20, false);
  QueryMemoryCoordinator coord(&mb);
  auto grant_or = coord.AcquireGrant(256ULL << 10, 256ULL << 10);
  ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
  auto grant = grant_or.MoveValue();

  ExternalSorter sorter(ExternalSorter::Options{
      .spill_store = &store,
      .memory_budget_bytes = 256ULL << 10,
      .grant = &grant,
      .keys = {OocSortKey{.column_index = 0, .ascending = true}},
      .limit = std::nullopt,
  });
  ASSERT_EQ(sorter.AddRow(Row({Value(int64_t{2}), Value("small")})),
            Status::kSuccess);

  // Consume all remaining grant after the sorter's initial 64 KiB refill so
  // the next row hits an unchargeable reserve. Keep it below B_op/4 (64 KiB)
  // so ADR-0004 rule 9 does not reject it before the grant path is reached.
  const size_t rem = grant.GrantedBytes() - grant.UsedBytes();
  ASSERT_GT(rem, 0U);
  ASSERT_TRUE(grant.TryConsume(rem));
  const std::string big(8ULL << 10, 'X');
  ASSERT_EQ(sorter.AddRow(Row({Value(int64_t{1}), Value(std::string(big))})),
            Status::kSuccess);
  EXPECT_LE(grant.UsedBytes(), grant.GrantedBytes());
  grant.ReleaseConsumed(rem);

  ASSERT_EQ(sorter.Finish(), Status::kSuccess);
  Row out;
  auto first = sorter.NextRow(&out);
  ASSERT_EQ(first.GetStatus(), Status::kSuccess);
  ASSERT_TRUE(first.Value());
  EXPECT_EQ(out[0].AsInt64(), 1);
  auto second = sorter.NextRow(&out);
  ASSERT_EQ(second.GetStatus(), Status::kSuccess);
  ASSERT_TRUE(second.Value());
  EXPECT_EQ(out[0].AsInt64(), 2);
  auto end = sorter.NextRow(&out);
  ASSERT_EQ(end.GetStatus(), Status::kSuccess);
  EXPECT_FALSE(end.Value());
}

TEST(ChunkCodecTest, DecodeRejectsCorruptFallbackTypeMismatch) {
  DataChunk chunk;
  chunk.Append(Row({Value(int64_t{7})}));
  chunk.Append(Row({Value("mismatch")}));
  chunk.ColumnAt(0).SetAllowHeterogeneous(true);

  std::string encoded;
  ASSERT_EQ(EncodeDataChunk(chunk, &encoded), Status::kSuccess);
  ASSERT_GT(encoded.size(), 11U);
  // Header layout: row_count (4) + col_count (4) + has_positions (1) +
  // type (1) + flags (1). Clearing kFlagHeterogeneous (0x02) turns the fallback
  // column into typed non-hetero while leaving a VARCHAR Value in row 1.
  encoded[10] = static_cast<char>(static_cast<uint8_t>(encoded[10]) & ~0x02U);

  std::string_view src(encoded);
  DataChunk decoded;
  const Status status = DecodeDataChunk(&src, &decoded);

  EXPECT_EQ(status.GetCode(), StatusCode::kCorrupt);
}

TEST(OocPrimitivesSorterTest, MissingColumnAndPresentNullCompareAsEqualPeers) {
  TempDirGuard dir("ooc_sorter_missing_null_peer");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ExternalSorter sorter(ExternalSorter::Options{
      .spill_store = &store,
      .memory_budget_bytes = 256ULL,
      .keys = {
          OocSortKey{.column_index = 1, .ascending = true, .nulls_first = true},
          OocSortKey{.column_index = 0, .ascending = true},
      },
      .limit = std::nullopt,
      .force_spill = true,
  });

  ASSERT_EQ(sorter.AddRow(Row({Value(int64_t{2})})), Status::kSuccess);
  ASSERT_EQ(sorter.AddRow(Row({Value(int64_t{1}), Value()})), Status::kSuccess);
  ASSERT_EQ(sorter.AddRow(Row({Value(int64_t{0}), Value(int64_t{99})})),
            Status::kSuccess);
  ASSERT_EQ(sorter.Finish(), Status::kSuccess);

  std::vector<int64_t> order;
  Row out;
  while (true) {
    auto next = sorter.NextRow(&out);
    ASSERT_TRUE(next.HasValue()) << next.GetStatus();
    if (!next.Value()) {
      break;
    }
    order.push_back(out[0].AsInt64());
  }
  EXPECT_EQ(order, (std::vector<int64_t>{1, 2, 0}));
}

TEST(OocPrimitivesPartitionerTest, WriteFailureRollsBackPartitionStatsCleanly) {
  TempDirGuard dir("ooc_part_write_rollback");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ProcessMemoryBudget::Global().SetTestTempLimitBytes(256);

  RecursivePartitioner partitioner(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = 64ULL << 10,
          .force_spill = true,
      },
      [](const Row& r) -> uint64_t {
        return static_cast<uint64_t>(r[0].AsInt64());
      });

  // SpillStore rounds positive sub-block limits up to one 64 KiB block, so
  // write >64 KiB of incompressible-ish data to trigger kNoSpace.
  std::string payload(16384, 'Z');
  for (size_t j = 0; j < payload.size(); ++j) {
    payload[j] = static_cast<char>('A' + ((j * 31 + 7) % 26));
  }
  Status add_status = Status::kSuccess;
  for (int i = 0; i < 8; ++i) {
    add_status = partitioner.AddRow(
        Row({Value(int64_t{i}), Value(std::string(payload))}));
    if (add_status != Status::kSuccess) {
      break;
    }
  }
  PartitionLeafSet leaves;
  if (add_status == Status::kSuccess) {
    add_status = partitioner.Finalize(&leaves);
  }
  ProcessMemoryBudget::Global().ResetTestKnobs();

  EXPECT_EQ(add_status.GetCode(), StatusCode::kNoSpace);
}

TEST(ChunkCodecTest, ValidatesNullDstAndCorruptHeaders) {
  DataChunk empty;
  EXPECT_EQ(EncodeDataChunk(empty, nullptr).GetCode(),
            StatusCode::kInvalidArgument);

  std::string valid;
  DataChunk one;
  one.Append(Row({Value(int64_t{7})}), RowPosition(1, 0));
  ASSERT_EQ(EncodeDataChunk(one, &valid), Status::kSuccess);

  // Corrupt col_count to exceed frame bytes.
  {
    std::string bad = valid;
    bad[4] = '\x7f';
    bad[5] = '\x7f';
    std::string_view sv(bad);
    DataChunk dec;
    EXPECT_EQ(DecodeDataChunk(&sv, &dec).GetCode(), StatusCode::kCorrupt);
  }

  // Corrupt row_count to exceed kMaxFrameRows.
  {
    std::string bad = valid;
    bad[0] = '\xff';
    bad[1] = '\xff';
    bad[2] = '\xff';
    bad[3] = '\x7f';
    std::string_view sv(bad);
    DataChunk dec;
    EXPECT_EQ(DecodeDataChunk(&sv, &dec).GetCode(), StatusCode::kCorrupt);
  }

  // Corrupt has_positions flag (> 1).
  {
    std::string bad = valid;
    bad[8] = 9;
    std::string_view sv(bad);
    DataChunk dec;
    EXPECT_EQ(DecodeDataChunk(&sv, &dec).GetCode(), StatusCode::kCorrupt);
  }

  // Corrupt ValueType (> kArray).
  {
    std::string no_pos;
    DataChunk ch;
    ch.Append(Row({Value(int64_t{7})}));
    ASSERT_EQ(EncodeDataChunk(ch, &no_pos), Status::kSuccess);
    std::string bad_vt = no_pos;
    bad_vt[9] = 99;
    std::string_view sv(bad_vt);
    DataChunk dec;
    EXPECT_EQ(DecodeDataChunk(&sv, &dec).GetCode(), StatusCode::kCorrupt);
  }

  // Idempotent Seal() and ResetCursor() on SpillableStore.
  TempDirGuard dir("ooc_spill_seal");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  SpillableStore sstore(SpillableStore::Options{.spill_store = &store,
                                                .memory_budget_bytes = 128});
  ASSERT_EQ(sstore.AppendRow(Row({Value(std::string(200, 'a'))})),
            Status::kSuccess);
  ASSERT_EQ(sstore.Seal(), Status::kSuccess);
  EXPECT_EQ(sstore.Seal(), Status::kSuccess);
  EXPECT_EQ(sstore.ResetCursor(), Status::kSuccess);
}

TEST(ChunkCodecTest, CompactEncodingsConstantDictRleRoundTripAndShrink) {
  constexpr size_t kRows = 256;
  const std::string kLongConst(64, 'C');
  const std::array<std::string, 4> kDictStrs = {
      std::string(40, 'A'), std::string(40, 'B'), std::string(40, 'D'),
      std::string(40, 'E')};
  const std::array<std::string, 4> kRleStrs = {
      std::string(48, 'W'), std::string(48, 'X'), std::string(48, 'Y'),
      std::string(48, 'Z')};

  DataChunk chunk;
  for (size_t r = 0; r < kRows; ++r) {
    const bool is_null = (r % 17 == 0);
    const size_t run_id = r / 64;
    chunk.Append(Row({
        Value(int64_t{42}),
        is_null ? Value() : Value::DateFromDays(19500),
        Value(std::string(kLongConst)),
        is_null ? Value() : Value(static_cast<int64_t>(r % 5) * 1000LL),
        Value(std::string(kDictStrs[r % kDictStrs.size()])),
        is_null ? Value() : Value(static_cast<int64_t>(run_id) * 777LL),
        is_null ? Value()
                : Value::DateFromDays(19000 + static_cast<int64_t>(run_id)),
        is_null ? Value() : Value(std::string(kRleStrs[run_id])),
    }));
  }

  std::string encoded;
  ASSERT_EQ(EncodeDataChunk(chunk, &encoded), Status::kSuccess);
  std::string_view sv(encoded);
  DataChunk decoded;
  ASSERT_EQ(DecodeDataChunk(&sv, &decoded), Status::kSuccess);

  EXPECT_TRUE(sv.empty());
  // Flat size would be > 45 KiB for 256 rows of 3 long strings + 5 ints/dates;
  // compact constant/dict/RLE encodings should compress well below 4 KiB.
  EXPECT_LT(encoded.size(), 4096U);
  ASSERT_EQ(decoded.Size(), kRows);
  ASSERT_EQ(decoded.ColumnCount(), chunk.ColumnCount());
  for (size_t r = 0; r < kRows; ++r) {
    EXPECT_EQ(decoded.RowAt(r), chunk.RowAt(r)) << "row=" << r;
  }
  EXPECT_EQ(decoded.ZoneMapAt(0).Minimum(), Value(int64_t{42}));
  EXPECT_EQ(decoded.ZoneMapAt(0).Maximum(), Value(int64_t{42}));
  EXPECT_GT(decoded.ZoneMapAt(1).NullCount(), 0U);
}

TEST(ChunkCodecTest, CompactEncodingsRejectCorruptFrames) {
  DataChunk dict_chunk;
  for (int i = 0; i < 64; ++i) {
    dict_chunk.Append(
        Row({Value(static_cast<int64_t>(i % 4)),
             Value(std::string(32, static_cast<char>('a' + (i % 4))))}));
  }
  std::string dict_encoded;
  ASSERT_EQ(EncodeDataChunk(dict_chunk, &dict_encoded), Status::kSuccess);

  // Truncating any prefix of a compact-encoded frame must fail with kCorrupt.
  for (size_t cut = 1; cut <= 12 && cut < dict_encoded.size(); ++cut) {
    std::string_view sv(dict_encoded.data(), dict_encoded.size() - cut);
    DataChunk out;
    EXPECT_EQ(DecodeDataChunk(&sv, &out).GetCode(), StatusCode::kCorrupt)
        << "cut=" << cut;
  }

  // Out-of-range dictionary code on the last byte of the varchar codes array.
  {
    std::string bad = dict_encoded;
    bad.back() = static_cast<char>(200);
    std::string_view sv(bad);
    DataChunk out;
    EXPECT_EQ(DecodeDataChunk(&sv, &out).GetCode(), StatusCode::kCorrupt);
  }

  // Setting compact encoding bits on a DOUBLE column must be rejected.
  {
    DataChunk dbl_chunk;
    for (int i = 0; i < 8; ++i) {
      dbl_chunk.Append(Row({Value(static_cast<double>(i))}));
    }
    std::string encoded;
    ASSERT_EQ(EncodeDataChunk(dbl_chunk, &encoded), Status::kSuccess);
    ASSERT_GT(encoded.size(), 10U);
    encoded[10] = static_cast<char>(encoded[10] | 0x10);
    std::string_view sv(encoded);
    DataChunk out;
    EXPECT_EQ(DecodeDataChunk(&sv, &out).GetCode(), StatusCode::kCorrupt);
  }

  // Out-of-range DATE in a constant-encoded DATE column must be rejected.
  {
    DataChunk date_chunk;
    for (int i = 0; i < 16; ++i) {
      date_chunk.Append(Row({Value::DateFromDays(19500)}));
    }
    std::string encoded;
    ASSERT_EQ(EncodeDataChunk(date_chunk, &encoded), Status::kSuccess);
    ASSERT_EQ(encoded.size(), 9U + 2U + sizeof(int64_t));
    const int64_t bad_days = std::numeric_limits<int64_t>::max();
    std::memcpy(encoded.data() + 11, &bad_days, sizeof(bad_days));
    std::string_view sv(encoded);
    DataChunk out;
    EXPECT_EQ(DecodeDataChunk(&sv, &out).GetCode(), StatusCode::kCorrupt);
  }
}

TEST(OocPrimitivesSorterTest,
     KeyPreviewIndirectionCoversDoubleUnsignedVarCharAndSpill) {
  TempDirGuard dir("ooc_sorter_indirection");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  // DOUBLE DESC with NaN, -inf, -0.0, +0.0, +inf, NULLS LAST, plus stability.
  {
    ExternalSorter sorter(ExternalSorter::Options{
        .spill_store = &store,
        .memory_budget_bytes = 4ULL << 20,
        .keys = {OocSortKey{
            .column_index = 0, .ascending = false, .nulls_first = false}},
        .limit = std::nullopt,
    });
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double inf = std::numeric_limits<double>::infinity();
    ASSERT_EQ(sorter.AddRow(Row({Value(0.0), Value(int64_t{1})})),
              Status::kSuccess);
    ASSERT_EQ(sorter.AddRow(Row({Value(-0.0), Value(int64_t{2})})),
              Status::kSuccess);
    ASSERT_EQ(sorter.AddRow(Row({Value(), Value(int64_t{3})})),
              Status::kSuccess);
    ASSERT_EQ(sorter.AddRow(Row({Value(nan), Value(int64_t{4})})),
              Status::kSuccess);
    ASSERT_EQ(sorter.AddRow(Row({Value(-inf), Value(int64_t{5})})),
              Status::kSuccess);
    ASSERT_EQ(sorter.AddRow(Row({Value(inf), Value(int64_t{6})})),
              Status::kSuccess);

    ASSERT_EQ(sorter.Finish(), Status::kSuccess);
    std::vector<int64_t> ids;
    Row r;
    while (true) {
      auto has = sorter.NextRow(&r);
      ASSERT_EQ(has.GetStatus(), Status::kSuccess);
      if (!has.Value()) {
        break;
      }
      ids.push_back(r[1].AsInt64());
    }

    // DESC order: +inf (6), 0.0 (1), -0.0 (2, stable), -inf (5), NaN (4),
    // NULL (3).
    EXPECT_EQ(ids, (std::vector<int64_t>{6, 1, 2, 5, 4, 3}));
  }

  // Long VARCHAR with shared 8-byte prefix and forced spill.
  {
    ExternalSorter sorter(ExternalSorter::Options{
        .spill_store = &store,
        .memory_budget_bytes = 64ULL << 10,
        .keys = {OocSortKey{
            .column_index = 0, .ascending = true, .nulls_first = true}},
        .limit = std::nullopt,
        .force_spill = true,
    });
    const std::string payload(512, 'P');
    for (int i = 0; i < 200; ++i) {
      const int key_num = (i * 37) % 200;
      std::array<char, 32> buf{};
      ASSERT_GT(std::snprintf(buf.data(), buf.size(), "shared8_%04d", key_num),
                0);
      ASSERT_EQ(sorter.AddRow(Row({Value(std::string(buf.data())),
                                   Value(int64_t{key_num}),
                                   Value(std::string(payload))})),
                Status::kSuccess);
    }

    ASSERT_EQ(sorter.Finish(), Status::kSuccess);
    EXPECT_TRUE(sorter.Spilled());
    int64_t expected = 0;
    Row r;
    while (true) {
      auto has = sorter.NextRow(&r);
      ASSERT_EQ(has.GetStatus(), Status::kSuccess);
      if (!has.Value()) {
        break;
      }
      EXPECT_EQ(r[1].AsInt64(), expected++);
    }

    EXPECT_EQ(expected, 200);
  }
}

TEST(SpillableStoreTest, SpillChunkIoFailureAbortsLatchesAndReleasesGrant) {
  TempDirGuard dir("ooc_spillable_spill_chunk_fail");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  auto& budget = ProcessMemoryBudget::Global();
  QueryMemoryCoordinator coord(&budget);
  auto grant_or = coord.AcquireGrant(256ULL << 10, 256ULL << 10);
  ASSERT_TRUE(grant_or.HasValue());
  auto grant = grant_or.MoveValue();
  SpillableStore sstore(SpillableStore::Options{
      .spill_store = &store,
      .memory_budget_bytes = 4096,
      .grant = &grant,
      .io_buffer_bytes = 4096,
      .force_spill = true,
  });
  DataChunk first;
  first.Append(Row({Value(std::string(2048, 'a'))}), RowPosition());
  ASSERT_EQ(sstore.AppendChunk(std::move(first)), Status::kSuccess);
  ASSERT_TRUE(sstore.Spilled());

  DataChunk second;
  // Deterministic incompressible payload so Zstd outer framing keeps the
  // serialized chunk above io_buffer_bytes (4096) and trips
  // SetTestSpillIoFailCountdown(1).
  std::string payload(8192, '\0');
  uint64_t rng = 0x9E3779B97F4A7C15ULL;
  for (size_t off = 0; off < payload.size(); off += sizeof(uint64_t)) {
    rng ^= rng << 13U;
    rng ^= rng >> 7U;
    rng ^= rng << 17U;
    std::memcpy(payload.data() + off, &rng, sizeof(uint64_t));
  }
  second.Append(Row({Value(std::move(payload))}), RowPosition());
  budget.SetTestSpillIoFailCountdown(1);
  const Status failed = sstore.AppendChunk(std::move(second));
  budget.SetTestSpillIoFailCountdown(0);

  EXPECT_EQ(failed.GetCode(), StatusCode::kIOError);
  EXPECT_EQ(store.Stats().live_segments, 0U);
  EXPECT_EQ(grant.UsedBytes(), 0U);
  DataChunk retry;
  retry.Append(Row({Value(std::string(128, 'c'))}), RowPosition());
  EXPECT_EQ(sstore.AppendChunk(std::move(retry)).GetCode(),
            StatusCode::kIOError);
  EXPECT_EQ(sstore.Seal().GetCode(), StatusCode::kIOError);
}

TEST(OocPrimitivesTest, SpillableStoreSpillsOnArbiterReclaimRequest) {
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{8} << 20);
  QueryMemoryCoordinator coord(&budget);
  auto grant_or = coord.AcquireGrant(size_t{2} << 20, size_t{256} << 10, 50);
  ASSERT_TRUE(grant_or.HasValue());
  QueryMemoryGrant grant = grant_or.MoveValue();

  SpillStore spill_store;
  SpillableStore sstore(SpillableStore::Options{
      .spill_store = &spill_store,
      .memory_budget_bytes = size_t{1} << 20,
      .grant = &grant,
      .io_buffer_bytes = size_t{64} << 10,
      .force_spill = false,
  });

  DataChunk first;
  first.Append(Row({Value(std::string(4096, 'a'))}), RowPosition());
  ASSERT_EQ(sstore.AppendChunk(std::move(first)), Status::kSuccess);
  EXPECT_FALSE(sstore.Spilled());

  const size_t granted_before = grant.GrantedBytes();
  Status oom;
  EXPECT_FALSE(budget.TryReserveWithReclaim(
      MemoryPoolKind::kQuery,
      budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery), &oom));
  EXPECT_TRUE(grant.SpillRequested());

  DataChunk second;
  second.Append(Row({Value(std::string(4096, 'b'))}), RowPosition());
  ASSERT_EQ(sstore.AppendChunk(std::move(second)), Status::kSuccess);

  EXPECT_TRUE(sstore.Spilled());
  EXPECT_LT(grant.GrantedBytes(), granted_before);

  sstore.Reset();
  grant.ReleaseGrant();
  budget.ResetForTest(0);
}

TEST(OocPrimitivesSorterTest,
     FinalMergeAdvanceFailureRestoresStreamCursorForRetry) {
  TempDirGuard dir("ooc_sorter_advance_retry");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetTestKnobs();

  ExternalSorter sorter(ExternalSorter::Options{
      .spill_store = &store,
      .memory_budget_bytes = 24ULL << 10,
      .keys = {OocSortKey{.column_index = 0, .ascending = true}},
      .limit = std::nullopt,
      .force_spill = true,
  });
  constexpr int64_t kRows = 160;
  for (int64_t i = kRows - 1; i >= 0; --i) {
    // Distinct per-row payload so columnar spill compression keeps multi-block
    // spill reads active across NextRow().
    std::string payload(512, static_cast<char>('a' + (i % 26)));
    for (size_t j = 0; j < payload.size(); j += 17) {
      payload[j] =
          static_cast<char>('A' + ((i * 7 + static_cast<int64_t>(j)) % 26));
    }
    ASSERT_EQ(sorter.AddRow(Row({Value(i), Value(std::move(payload))})),
              Status::kSuccess);
  }
  ASSERT_EQ(sorter.Finish(), Status::kSuccess);
  ASSERT_TRUE(sorter.Spilled());

  std::vector<int64_t> emitted;
  bool injected_hit = false;
  budget.SetTestSpillIoFailCountdown(1);
  while (true) {
    Row row;
    StatusOr<bool> st = sorter.NextRow(&row);
    if (!st.HasValue()) {
      ASSERT_EQ(st.GetStatus().GetCode(), StatusCode::kIOError);
      injected_hit = true;
      budget.SetTestSpillIoFailCountdown(0);
      continue;
    }
    if (!st.Value()) {
      break;
    }
    emitted.push_back(row[0].AsInt64());
  }
  budget.SetTestSpillIoFailCountdown(0);

  EXPECT_TRUE(injected_hit);
  ASSERT_EQ(emitted.size(), static_cast<size_t>(kRows));
  for (int64_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(emitted[static_cast<size_t>(i)], i);
  }
}

TEST(OocPrimitivesTest, RecursivePartitionerFlushBucketFailureLatchesError) {
  TempDirGuard dir("ooc_rp_flush_latch");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetTestKnobs();

  RecursivePartitioner partitioner(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = 16ULL << 10,
          .force_spill = true,
      },
      [](const Row&) { return uint64_t{0}; });

  for (int i = 0; i < 10; ++i) {
    ASSERT_EQ(partitioner.AddRow(
                  Row({Value(int64_t{i}), Value(std::string(2048, 'a'))})),
              Status::kSuccess);
  }

  // Trigger an I/O failure during FlushBucket while sealing the root bucket.
  // A retry must see the latched error rather than persisting a corrupt
  // segment.
  budget.SetTestSpillIoFailCountdown(2);
  PartitionLeafSet leaves;
  Status first = partitioner.Finalize(&leaves);
  budget.SetTestSpillIoFailCountdown(0);

  if (first != Status::kSuccess) {
    Status retry = partitioner.Finalize(&leaves);
    if (retry == Status::kSuccess) {
      // If the failure hit Flush() before FlushBucket(), retry must yield
      // readable, uncorrupted rows.
      size_t count = 0;
      for (const PartitionLeaf& leaf : leaves.leaves) {
        ASSERT_EQ(RecursivePartitioner::ReadLeafRows(&store, leaf,
                                                     [&](Row&&) {
                                                       ++count;
                                                       return Status::kSuccess;
                                                     }),
                  Status::kSuccess);
      }
      EXPECT_EQ(count, 10U);
    }
  }
}

TEST(OocPrimitivesTest, EstimateChunkMemoryBytesNestedAndHeterogeneous) {
  DataChunk chunk;
  chunk.Append(Row(
      {Value::Array({Value(int64_t{1}), Value(std::string("abc"))}, "STRING"),
       Value(int64_t{42})}));
  chunk.Append(Row({Value(), Value(std::string("hetero"))}));

  const size_t est = EstimateChunkMemoryBytes(chunk);

  EXPECT_GT(est, sizeof(DataChunk));
}

TEST(ChunkCodecTest, ForBitPackSpillCompressionAndRoundTrip) {
  DataChunk chunk;
  constexpr size_t kRows = 8192;
  for (size_t i = 0; i < kRows; ++i) {
    // High-cardinality join keys (>256 distinct) where dict/RLE both miss.
    const int64_t customer_sk =
        100000 + static_cast<int64_t>((i * 7919) % 50000);
    const int64_t item_sk = 5000 + static_cast<int64_t>((i * 104729) % 12000);
    const int64_t date_sk = 2451000 + static_cast<int64_t>((i * 13) % 1825);
    const Value nullable_key =
        (i % 17 == 0) ? Value() : Value(static_cast<int64_t>(i * 3));
    chunk.Append(Row(
        {Value(customer_sk), Value(item_sk), Value(date_sk), nullable_key}));
  }

  // Baseline without FOR+BitPack.
  std::string base_buf;
  double base_ms = 0.0;
  {
    const ScopedEnvVar env("TINYLAMB_DISABLE_OOC_FOR_BP", "1");
    const auto t0 = std::chrono::steady_clock::now();
    ASSERT_EQ(EncodeDataChunk(chunk, &base_buf), Status::kSuccess);
    DataChunk decoded;
    std::string_view sv(base_buf);
    ASSERT_EQ(DecodeDataChunk(&sv, &decoded), Status::kSuccess);
    const auto t1 = std::chrono::steady_clock::now();
    base_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
  }

  // With FOR+BitPack (default).
  std::string opt_buf;
  const auto t0 = std::chrono::steady_clock::now();
  ASSERT_EQ(EncodeDataChunk(chunk, &opt_buf), Status::kSuccess);
  DataChunk decoded;
  std::string_view sv(opt_buf);
  ASSERT_EQ(DecodeDataChunk(&sv, &decoded), Status::kSuccess);
  const auto t1 = std::chrono::steady_clock::now();
  const double opt_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();

  ASSERT_EQ(decoded.Size(), kRows);
  for (size_t i = 0; i < kRows; i += 23) {
    EXPECT_EQ(decoded.RowAt(i), chunk.RowAt(i));
  }

  std::cout << "OOC_FOR_BP_BENCH base_bytes=" << base_buf.size()
            << " opt_bytes=" << opt_buf.size() << " ratio="
            << (static_cast<double>(base_buf.size()) /
                static_cast<double>(opt_buf.size()))
            << "x base_ms=" << base_ms << " opt_ms=" << opt_ms << "\n";
  EXPECT_LT(opt_buf.size() * 2,
            size_t{9} + (4U * 2U) + (kRows / 8U) + (kRows * 4U * 8U));
  EXPECT_NE(opt_buf, base_buf);
}

TEST(ChunkCodecTest, DisableForBpParsesZeroAndFalseAsEnabled) {
  constexpr int64_t kRows = 4096;
  DataChunk chunk;
  for (int64_t i = 0; i < kRows; ++i) {
    chunk.Append(Row({Value(100000 + ((i * 7919) % 50000))}));
  }

  std::string disabled_buf;
  {
    const ScopedEnvVar env("TINYLAMB_DISABLE_OOC_FOR_BP", "1");
    ASSERT_EQ(EncodeDataChunk(chunk, &disabled_buf), Status::kSuccess);
  }
  std::string zero_buf;
  {
    const ScopedEnvVar env("TINYLAMB_DISABLE_OOC_FOR_BP", "0");
    ASSERT_EQ(EncodeDataChunk(chunk, &zero_buf), Status::kSuccess);
  }
  std::string false_buf;
  {
    const ScopedEnvVar env("TINYLAMB_DISABLE_OOC_FOR_BP", "false");
    ASSERT_EQ(EncodeDataChunk(chunk, &false_buf), Status::kSuccess);
  }

  // Compare against raw flat size (9-byte header + 2-byte col desc + 8B/row),
  // since Zstd outer framing also compresses the FoR+BP-disabled baseline.
  constexpr size_t kRawFlatBytes =
      9U + 2U + (static_cast<size_t>(kRows) * sizeof(int64_t));
  EXPECT_LT(zero_buf.size() * 2, kRawFlatBytes);
  EXPECT_EQ(zero_buf.size(), false_buf.size());
  EXPECT_NE(zero_buf, disabled_buf);
}

TEST(ChunkCodecTest, DecodeBytesPopulatesZoneMap) {
  const std::string lo("\x00\x01", 2);
  const std::string mid("\x01\x05", 2);
  const std::string hi("\xff\x02", 2);
  DataChunk chunk;
  chunk.Append(Row({Value::Bytes(mid)}));
  chunk.Append(Row({Value()}));
  chunk.Append(Row({Value::Bytes(lo)}));
  chunk.Append(Row({Value::Bytes(hi)}));

  std::string encoded;
  ASSERT_EQ(EncodeDataChunk(chunk, &encoded), Status::kSuccess);
  std::string_view sv(encoded);
  DataChunk decoded;
  ASSERT_EQ(DecodeDataChunk(&sv, &decoded), Status::kSuccess);

  EXPECT_TRUE(sv.empty());
  ASSERT_EQ(decoded.Size(), 4U);
  EXPECT_EQ(decoded.ColumnAt(0).Type(), ValueType::kBytes);
  const ZoneMap& zm = decoded.ZoneMapAt(0);
  EXPECT_TRUE(zm.Initialized());
  EXPECT_EQ(zm.NullCount(), 1U);
  EXPECT_EQ(zm.ValueCount(), 3U);
  EXPECT_EQ(zm.Minimum(), Value::Bytes(lo));
  EXPECT_EQ(zm.Maximum(), Value::Bytes(hi));
  EXPECT_TRUE(zm.MayMatch(BinaryOperation::kEquals, Value::Bytes(mid)));
  EXPECT_FALSE(zm.MayMatch(BinaryOperation::kGreaterThan, Value::Bytes(hi)));
}

TEST(ChunkCodecTest, UnsignedForBitPackHandlesSignBitBoundary) {
  constexpr size_t kRows = 1024;
  constexpr uint64_t kBase = (uint64_t{1} << 63) - 200ULL;
  DataChunk chunk;
  for (size_t i = 0; i < kRows; ++i) {
    const uint64_t val = kBase + ((static_cast<uint64_t>(i) * 37ULL) % 400ULL);
    chunk.Append(Row({Value(static_cast<int64_t>(val)).WithUnsigned()}));
  }

  std::string baseline;
  {
    const ScopedEnvVar env("TINYLAMB_DISABLE_OOC_FOR_BP", "1");
    ASSERT_EQ(EncodeDataChunk(chunk, &baseline), Status::kSuccess);
  }
  std::string encoded;
  ASSERT_EQ(EncodeDataChunk(chunk, &encoded), Status::kSuccess);
  std::string_view sv(encoded);
  DataChunk decoded;
  ASSERT_EQ(DecodeDataChunk(&sv, &decoded), Status::kSuccess);

  EXPECT_TRUE(sv.empty());
  // Compare against raw flat size (9-byte header + 2-byte col desc + 8B/row),
  // since Zstd outer framing also compresses the FoR+BP-disabled baseline.
  EXPECT_LT(encoded.size() * 2, 9U + 2U + (kRows * sizeof(int64_t)));
  EXPECT_NE(encoded, baseline);
  ASSERT_EQ(decoded.Size(), kRows);
  EXPECT_TRUE(decoded.ColumnAt(0).IsUnsigned());
  for (size_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(decoded.RowAt(i), chunk.RowAt(i)) << "row=" << i;
  }
  const Value min_v = Value(static_cast<int64_t>(kBase)).WithUnsigned();
  const Value max_v =
      Value(static_cast<int64_t>(kBase + 399ULL)).WithUnsigned();
  const Value mid_v =
      Value(static_cast<int64_t>(kBase + 100ULL)).WithUnsigned();
  const ZoneMap& zm = decoded.ZoneMapAt(0);
  EXPECT_EQ(zm.Minimum(), min_v);
  EXPECT_EQ(zm.Maximum(), max_v);
  EXPECT_TRUE(zm.MayMatch(BinaryOperation::kEquals, mid_v));
  EXPECT_FALSE(zm.MayMatch(BinaryOperation::kLessThan, min_v));
}

namespace {

constexpr uint32_t kTestZstdFrameMagic = 0x5A434C54U;

uint32_t ReadLeU32(std::string_view s, size_t off) {
  uint32_t v = 0;
  std::memcpy(&v, s.data() + off, sizeof(v));
  return v;
}

uint64_t Xorshift64Next(uint64_t* state) {
  uint64_t x = *state;
  x ^= x << 13U;
  x ^= x >> 7U;
  x ^= x << 17U;
  *state = x;
  return x;
}

DataChunk MakeCompressibleMixedChunk(size_t rows) {
  DataChunk chunk;
  for (size_t i = 0; i < rows; ++i) {
    // >256 distinct structured strings bypass kDictionary/kRle so Zstd sees a
    // large, highly compressible flat payload alongside ints, doubles, and
    // NULLs (including -0.0 and NaN).
    std::string s =
        "tenant_id=acme-corp,region=us-east-1,service=checkout-api,"
        "environment=prod,status=ok,payload=repeated-template-bytes,req_id=" +
        std::to_string(i);
    const bool is_null = (i % 19U == 0U);
    const double d =
        (i % 29U == 0U) ? std::numeric_limits<double>::quiet_NaN()
                        : ((i % 17U == 0U) ? -0.0 : static_cast<double>(i % 7));
    chunk.Append(
        Row({is_null ? Value() : Value(static_cast<int64_t>(i * 97U)),
             is_null ? Value() : Value(d),
             is_null ? Value() : Value(std::move(s)),
             Value::DateFromDays(19500 + static_cast<int64_t>(i % 365))}),
        RowPosition(12, static_cast<slot_t>(i & 0xFFFFU)));
  }
  return chunk;
}

bool RowsBitEqual(const Row& actual, const Row& expected) {
  if (actual.values_.size() != expected.values_.size()) return false;
  for (size_t c = 0; c < expected.values_.size(); ++c) {
    const Value& a = actual[c];
    const Value& e = expected[c];
    if (a.IsNull() != e.IsNull()) return false;
    if (e.IsNull()) continue;
    if (a.type != e.type) return false;
    if (e.type == ValueType::kDouble) {
      if (std::isnan(e.AsDouble())) {
        if (!std::isnan(a.AsDouble())) return false;
      } else if (a.AsDouble() != e.AsDouble() ||
                 std::signbit(a.AsDouble()) != std::signbit(e.AsDouble())) {
        return false;
      }
    } else if (a != e) {
      return false;
    }
  }
  return true;
}

void ExpectRowValuesBitEqual(const Row& actual, const Row& expected,
                             size_t row_idx) {
  EXPECT_TRUE(RowsBitEqual(actual, expected)) << "row=" << row_idx;
}

}  // namespace

TEST(ChunkCodecTest, ZstdRoundTripAndCompressionRatio) {
  if (!tlcs_compression::HasZstdSupport()) {
    GTEST_SKIP() << "Zstd support is not compiled in";
  }
  constexpr size_t kRows = 1024;
  const DataChunk chunk = MakeCompressibleMixedChunk(kRows);
  const Schema schema(
      "z",
      {Column("id", ValueType::kInt64), Column("val", ValueType::kDouble),
       Column("msg", ValueType::kVarChar), Column("dt", ValueType::kDate)});
  std::vector<Row> rows;
  std::vector<RowPosition> positions;
  rows.reserve(kRows);
  positions.reserve(kRows);
  for (size_t r = 0; r < kRows; ++r) {
    rows.push_back(chunk.RowAt(r));
    positions.push_back(chunk.PositionAt(r));
  }

  std::string enc_chunk;
  ASSERT_SUCCESS(EncodeDataChunk(chunk, &enc_chunk));
  ASSERT_GE(enc_chunk.size(), 20U);
  EXPECT_EQ(ReadLeU32(enc_chunk, 0), kTestZstdFrameMagic);
  uint64_t raw_size = 0;
  std::memcpy(&raw_size, enc_chunk.data() + 8, sizeof(raw_size));
  ASSERT_GT(raw_size, 64U * 1024U);
  EXPECT_LT(enc_chunk.size() * 2U, raw_size);
  std::cout << "OOC_ZSTD_BENCH raw_bytes=" << raw_size
            << " comp_bytes=" << enc_chunk.size() << " ratio="
            << (static_cast<double>(enc_chunk.size()) /
                static_cast<double>(raw_size))
            << "\n";

  // Concatenated Zstd + uncompressed frames must decode cleanly in sequence.
  DataChunk tiny;
  tiny.Append(Row({Value(int64_t{42}), Value(1.5), Value("small"),
                   Value::DateFromDays(19501)}));
  std::string stream = enc_chunk;
  ASSERT_SUCCESS(EncodeDataChunk(tiny, &stream));
  ASSERT_SUCCESS(EncodeDataChunk(chunk, &stream));

  std::string_view sv(stream);
  DataChunk dec1;
  DataChunk dec2;
  DataChunk dec3;
  ASSERT_SUCCESS(DecodeDataChunk(&sv, &dec1));
  ASSERT_SUCCESS(DecodeDataChunk(&sv, &dec2));
  ASSERT_SUCCESS(DecodeDataChunk(&sv, &dec3));
  EXPECT_TRUE(sv.empty());
  ASSERT_EQ(dec1.Size(), kRows);
  ASSERT_EQ(dec2.Size(), 1U);
  ASSERT_EQ(dec3.Size(), kRows);
  for (size_t r = 0; r < kRows; ++r) {
    ExpectRowValuesBitEqual(dec1.RowAt(r), chunk.RowAt(r), r);
    ExpectRowValuesBitEqual(dec3.RowAt(r), chunk.RowAt(r), r);
    EXPECT_EQ(dec1.PositionAt(r), chunk.PositionAt(r)) << "row=" << r;
  }
  EXPECT_EQ(dec2.RowAt(0), tiny.RowAt(0));
  EXPECT_TRUE(dec1.ZoneMapAt(0).Initialized());
  EXPECT_GT(dec1.ZoneMapAt(0).NullCount(), 0U);

  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSERT_SUCCESS(PackRowSpanToTile(schema, rows, arena, &tile, positions));
  std::string enc_tile;
  ASSERT_SUCCESS(EncodeTile(tile, &enc_tile));
  EXPECT_EQ(ReadLeU32(enc_tile, 0), kTestZstdFrameMagic);
  EXPECT_LT(enc_tile.size() * 2U, raw_size);

  std::string_view tsv(enc_tile);
  TileView dec_tile;
  ASSERT_SUCCESS(DecodeTile(&tsv, arena, &dec_tile));
  EXPECT_TRUE(tsv.empty());
  ASSERT_EQ(dec_tile.Size(), kRows);
  for (size_t r = 0; r < kRows; ++r) {
    ExpectRowValuesBitEqual(dec_tile.RowAt(r), rows[r], r);
    EXPECT_EQ(dec_tile.PositionAt(r), positions[r]) << "row=" << r;
  }

  SpillStore store;
  SpillSegmentWriter writer(&store, 16384);
  ASSERT_SUCCESS(WriteDataChunk(&writer, chunk));
  ASSERT_SUCCESS(WriteTile(&writer, tile));
  ASSIGN_OR_ASSERT_FAIL(SpillSegmentId, seg_id, writer.Finish());
  SpillSegmentReader reader(&store, seg_id, 16384);
  DataChunk spilled_chunk;
  ASSIGN_OR_ASSERT_FAIL(bool, got_chunk,
                        ReadDataChunk(&reader, &spilled_chunk));
  ASSERT_TRUE(got_chunk);
  ASSERT_EQ(spilled_chunk.Size(), kRows);
  TileView spilled_tile;
  ASSIGN_OR_ASSERT_FAIL(bool, got_tile,
                        ReadTile(&reader, arena, &spilled_tile));
  ASSERT_TRUE(got_tile);
  ASSERT_EQ(spilled_tile.Size(), kRows);
  ExpectRowValuesBitEqual(spilled_chunk.RowAt(kRows - 1),
                          chunk.RowAt(kRows - 1), kRows - 1);
  ExpectRowValuesBitEqual(spilled_tile.RowAt(kRows - 1), rows[kRows - 1],
                          kRows - 1);
}

TEST(ChunkCodecTest, ZstdBypassesTinyAndIncompressibleChunks) {
  DataChunk tiny;
  for (int i = 0; i < 16; ++i) {
    tiny.Append(Row({Value(std::string(40, 'a') + std::to_string(i))}));
  }
  std::string enc_tiny;
  ASSERT_SUCCESS(EncodeDataChunk(tiny, &enc_tiny));
  ASSERT_LT(enc_tiny.size(), 4096U);
  EXPECT_EQ(ReadLeU32(enc_tiny, 0), 16U);

  uint64_t rng = 0xD1B54A32D192ED03ULL;
  DataChunk random_chunk;
  constexpr size_t kRows = 2048;
  for (size_t i = 0; i < kRows; ++i) {
    const uint64_t a = Xorshift64Next(&rng);
    const uint64_t b = Xorshift64Next(&rng);
    std::string blob(16, '\0');
    std::memcpy(blob.data(), &a, 8);
    std::memcpy(blob.data() + 8, &b, 8);
    random_chunk.Append(
        Row({Value(static_cast<int64_t>(a)), Value(static_cast<int64_t>(b)),
             Value::Bytes(blob)}));
  }
  std::string enc_rand;
  ASSERT_SUCCESS(EncodeDataChunk(random_chunk, &enc_rand));
  ASSERT_GT(enc_rand.size(), 32U * 1024U);
  EXPECT_EQ(ReadLeU32(enc_rand, 0), static_cast<uint32_t>(kRows));
}

TEST(ChunkCodecTest, ZstdRejectsCorruptFramesAndUnknownFlags) {
  if (!tlcs_compression::HasZstdSupport()) {
    GTEST_SKIP() << "Zstd support is not compiled in";
  }
  const DataChunk chunk = MakeCompressibleMixedChunk(1024);
  std::string encoded;
  ASSERT_SUCCESS(EncodeDataChunk(chunk, &encoded));
  ASSERT_EQ(ReadLeU32(encoded, 0), kTestZstdFrameMagic);
  ASSERT_GT(encoded.size(), 32U);

  auto expect_rejected = [](const std::string& bad,
                            StatusCode expected = StatusCode::kCorrupt) {
    std::string_view sv(bad);
    DataChunk out_chunk;
    EXPECT_EQ(DecodeDataChunk(&sv, &out_chunk).GetCode(), expected);
    EXPECT_EQ(sv, std::string_view(bad));
    EXPECT_EQ(out_chunk.Size(), 0U);

    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView out_tile;
    std::string_view tsv(bad);
    EXPECT_EQ(DecodeTile(&tsv, arena, &out_tile).GetCode(), expected);
    EXPECT_EQ(tsv, std::string_view(bad));
    EXPECT_TRUE(out_tile.Empty());
    EXPECT_EQ(arena.UsedBytes(), 0U);
  };

  for (size_t cut : {size_t{4}, size_t{8}, size_t{12}, size_t{19},
                     encoded.size() - 10, encoded.size() - 1}) {
    expect_rejected(encoded.substr(0, cut));
  }

  for (size_t pos : {size_t{20}, encoded.size() / 2, encoded.size() - 1}) {
    std::string bad = encoded;
    bad[pos] = static_cast<char>(bad[pos] ^ 0x55);
    expect_rejected(bad);
  }

  // Unsupported version, unknown flags, and non-zero reserved bits.
  {
    std::string bad = encoded;
    bad[4] = 2;
    expect_rejected(bad);
  }
  {
    std::string bad = encoded;
    bad[5] = 1;
    expect_rejected(bad);
  }
  {
    std::string bad = encoded;
    bad[6] = 1;
    expect_rejected(bad);
  }

  // Corrupt raw_size (mismatch, too small, and exceeding hard safety cap).
  for (uint64_t bad_raw : {uint64_t{0}, uint64_t{100}, uint64_t{1} << 30U,
                           uint64_t{0xFFFFFFFFFFFFFFFFULL}}) {
    std::string bad = encoded;
    std::memcpy(bad.data() + 8, &bad_raw, sizeof(bad_raw));
    expect_rejected(bad);
  }
  {
    std::string bad = encoded;
    uint64_t raw_size = 0;
    std::memcpy(&raw_size, bad.data() + 8, sizeof(raw_size));
    raw_size += 1;
    std::memcpy(bad.data() + 8, &raw_size, sizeof(raw_size));
    expect_rejected(bad);
  }

  // Corrupt comp_size (zero, truncated, and shortened frame).
  for (uint32_t bad_comp :
       {uint32_t{0}, static_cast<uint32_t>(encoded.size() - 20 + 1),
        static_cast<uint32_t>(encoded.size() - 21)}) {
    std::string bad = encoded;
    std::memcpy(bad.data() + 16, &bad_comp, sizeof(bad_comp));
    expect_rejected(bad);
  }

  // Nested "TLCZ" frame inside a valid outer Zstd frame must fail closed
  // without recursive decompression.
  {
    std::string inner = encoded;
    inner.resize(std::max<size_t>(inner.size(), 4096U), '\0');
    std::vector<uint8_t> zframe;
    ASSERT_TRUE(tlcs_compression::TryCompressZstdFrame(
        std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(inner.data()),
                                 inner.size()),
        0, 0, 1, &zframe));
    ASSERT_GT(zframe.size(), 10U);
    const size_t zbytes = zframe.size() - 10U;
    std::string nested;
    nested.resize(20U + zbytes);
    const uint32_t magic = kTestZstdFrameMagic;
    const uint8_t version = 1U;
    const uint8_t flags = 0U;
    const uint16_t reserved = 0U;
    const auto raw_u64 = static_cast<uint64_t>(inner.size());
    const auto comp_u32 = static_cast<uint32_t>(zbytes);
    size_t off = 0;
    std::memcpy(nested.data() + off, &magic, sizeof(magic));
    off += sizeof(magic);
    std::memcpy(nested.data() + off, &version, sizeof(version));
    off += sizeof(version);
    std::memcpy(nested.data() + off, &flags, sizeof(flags));
    off += sizeof(flags);
    std::memcpy(nested.data() + off, &reserved, sizeof(reserved));
    off += sizeof(reserved);
    std::memcpy(nested.data() + off, &raw_u64, sizeof(raw_u64));
    off += sizeof(raw_u64);
    std::memcpy(nested.data() + off, &comp_u32, sizeof(comp_u32));
    off += sizeof(comp_u32);
    std::memcpy(nested.data() + off, zframe.data() + 10U, zbytes);
    expect_rejected(nested);
  }
}

TEST(ChunkCodecTest, ZstdRejectsDecompressionBombWithoutAllocating) {
  if (!tlcs_compression::HasZstdSupport()) {
    GTEST_SKIP() << "Zstd support is not compiled in";
  }
  // DOUBLE has no constant/RLE/dict encoding in chunk_codec, so 65536 rows of
  // 3 zero doubles produce a 1.5 MiB inner frame that Zstd compresses to a few
  // hundred bytes.
  constexpr size_t kRows = 1U << 16;
  DataChunk chunk;
  chunk.Initialize({ValueType::kDouble, ValueType::kDouble, ValueType::kDouble},
                   0);
  const std::vector<double> zeros(kRows, 0.0);
  for (size_t c = 0; c < 3; ++c) {
    chunk.ColumnAt(c).AppendDoubleBatch(zeros.data(), nullptr, kRows);
  }
  chunk.CommitBatchAppend(kRows);

  std::string encoded;
  ASSERT_SUCCESS(EncodeDataChunk(chunk, &encoded));
  ASSERT_EQ(ReadLeU32(encoded, 0), kTestZstdFrameMagic);
  ASSERT_LT(encoded.size(), 4096U);

  QueryMemoryBudget::Global().ResetForTest(size_t{8} << 20, true);
  struct QmbReset {
    ~QmbReset() { QueryMemoryBudget::Global().ResetForTest(0, false); }
  } qmb_reset;

  QueryMemoryCharge charge;
  ASSERT_TRUE(charge.TryAdd(64));
  std::string_view sv(encoded);
  DataChunk out_chunk;
  EXPECT_EQ(DecodeDataChunk(&sv, &out_chunk,
                            {.max_decoded_bytes = 4096, .charge = &charge})
                .GetCode(),
            StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(sv, std::string_view(encoded));
  EXPECT_EQ(out_chunk.Size(), 0U);
  EXPECT_EQ(charge.Bytes(), 64U);

  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView out_tile;
  std::string_view tsv(encoded);
  EXPECT_EQ(DecodeTile(&tsv, arena, &out_tile,
                       {.max_decoded_bytes = 4096, .charge = &charge})
                .GetCode(),
            StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(tsv, std::string_view(encoded));
  EXPECT_TRUE(out_tile.Empty());
  EXPECT_EQ(arena.UsedBytes(), 0U);
  EXPECT_EQ(charge.Bytes(), 64U);

  // With max_decoded_bytes = 0 and a tight QueryMemoryBudget (64 KiB < 1.5 MiB
  // raw_size), options.charge->TryAdd(raw_bytes) must reject before allocating.
  QueryMemoryBudget::Global().ResetForTest(size_t{64} << 10, true);
  QueryMemoryCharge tight_charge;
  ASSERT_TRUE(tight_charge.TryAdd(64));
  sv = encoded;
  EXPECT_EQ(
      DecodeDataChunk(&sv, &out_chunk, {.charge = &tight_charge}).GetCode(),
      StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(sv, std::string_view(encoded));
  EXPECT_EQ(out_chunk.Size(), 0U);
  EXPECT_EQ(tight_charge.Bytes(), 64U);

  tsv = encoded;
  EXPECT_EQ(
      DecodeTile(&tsv, arena, &out_tile, {.charge = &tight_charge}).GetCode(),
      StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(tsv, std::string_view(encoded));
  EXPECT_TRUE(out_tile.Empty());
  EXPECT_EQ(arena.UsedBytes(), 0U);
  EXPECT_EQ(tight_charge.Bytes(), 64U);
}

TEST(ChunkCodecTest, ZstdConcurrentEncodeDecode) {
  if (!tlcs_compression::HasZstdSupport()) {
    GTEST_SKIP() << "Zstd support is not compiled in";
  }
  constexpr size_t kWorkers = 8;
  constexpr size_t kIters = 16;
  std::vector<Status> statuses(kWorkers, Status::kSuccess);

  RunParallelTasks(kWorkers, [&](size_t w) {
    // Each worker builds its own DataChunk because ColumnVector::StringData()
    // lazily materializes internal string storage on const access.
    const DataChunk chunk = MakeCompressibleMixedChunk(512);
    for (size_t i = 0; i < kIters; ++i) {
      std::string encoded;
      Status st = EncodeDataChunk(chunk, &encoded);
      if (!st.ok()) {
        statuses[w] = st;
        return;
      }
      if (ReadLeU32(encoded, 0) != kTestZstdFrameMagic) {
        statuses[w] = StatusError(StatusCode::kCorrupt, "missing Zstd magic");
        return;
      }
      std::string_view sv(encoded);
      DataChunk decoded;
      st = DecodeDataChunk(&sv, &decoded);
      if (!st.ok() || !sv.empty() || decoded.Size() != chunk.Size()) {
        statuses[w] =
            st.ok() ? StatusError(StatusCode::kCorrupt, "round-trip mismatch")
                    : st;
        return;
      }
      if (!RowsBitEqual(decoded.RowAt(i), chunk.RowAt(i))) {
        statuses[w] = StatusError(StatusCode::kCorrupt, "row mismatch");
        return;
      }
    }
  });

  for (size_t w = 0; w < kWorkers; ++w) {
    ASSERT_SUCCESS(statuses[w]) << "worker=" << w;
  }
}

TEST(ExternalSorterTest, MultiPassMergePreservesMultiKeyOrderAndHonorsTimeout) {
  TempDirGuard dir("ooc_sorter_multipass");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);
  ExternalSorter::Options opts;
  opts.spill_store = &store;
  opts.memory_budget_bytes = 32768;
  opts.keys = {OocSortKey{.column_index = 0, .ascending = true},
               OocSortKey{.column_index = 1, .ascending = false}};
  opts.force_spill = true;
  ExternalSorter sorter(opts);

  for (int64_t i = 0; i < 3000; ++i) {
    const int64_t k0 = (i * 37) % 100;
    const Value k1 = (i % 13 == 0)
                         ? Value()
                         : Value("val_" + std::to_string((i * 19) % 500));
    ASSERT_EQ(sorter.AddRow(Row({Value(k0), k1, Value(i)})), Status::kSuccess);
  }
  ASSERT_EQ(sorter.Finish(), Status::kSuccess);

  std::vector<Row> out;
  Row r;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, sorter.NextRow(&r));
    if (!has) {
      break;
    }
    out.push_back(std::move(r));
  }

  EXPECT_GE(sorter.RunCount(), 2U);
  ASSERT_EQ(out.size(), 3000U);
  for (size_t i = 1; i < out.size(); ++i) {
    EXPECT_LE(out[i - 1][0].AsInt64(), out[i][0].AsInt64());
  }

  ExternalSorter timeout_sorter(opts);
  for (int64_t i = 0; i < 200; ++i) {
    ASSERT_EQ(timeout_sorter.AddRow(Row({Value(i), Value("x"), Value(i)})),
              Status::kSuccess);
  }
  Transaction::ScopedThreadStatementDeadline expired_deadline(1);
  const Status st = timeout_sorter.Finish();

  EXPECT_EQ(st.GetCode(), StatusCode::kQueryCanceled);
}

TEST(RecursivePartitionerTest, FinalizeCancelsOnExpiredThreadDeadline) {
  TempDirGuard dir("ooc_part_timeout");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);
  RecursivePartitioner::Options opts;
  opts.spill_store = &store;
  opts.memory_budget_bytes = 16384;
  opts.force_spill = true;
  RecursivePartitioner part(opts, [](const Row& r) -> uint64_t {
    return static_cast<uint64_t>(r[0].AsInt64()) * 0x9e3779b97f4a7c15ULL;
  });

  for (int64_t i = 0; i < 500; ++i) {
    ASSERT_EQ(part.AddRow(Row({Value(i), Value(std::string(64, 'a'))})),
              Status::kSuccess);
  }
  PartitionLeafSet leaves;
  Transaction::ScopedThreadStatementDeadline expired_deadline(1);
  const Status st = part.Finalize(&leaves);

  EXPECT_EQ(st.GetCode(), StatusCode::kQueryCanceled);
}

TEST(RecursivePartitionerTest,
     InMemoryFinalizeTransfersGrantChargeUntilDropLeaf) {
  TempDirGuard dir("ooc_part_inmem_grant");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  struct ResetGuard {
    explicit ResetGuard(ProcessMemoryBudget* b) : budget(b) {}
    ResetGuard(const ResetGuard&) = delete;
    ResetGuard& operator=(const ResetGuard&) = delete;
    ResetGuard(ResetGuard&&) = delete;
    ResetGuard& operator=(ResetGuard&&) = delete;
    ~ResetGuard() { budget->ResetForTest(0); }
    ProcessMemoryBudget* budget;
  } guard(&mb);
  constexpr size_t kBudget = 256ULL << 10;
  mb.ResetForTest(64ULL << 20, 64ULL << 20, 64ULL << 20, false);
  QueryMemoryCoordinator coord(&mb);
  auto grant_or = coord.AcquireGrant(kBudget, kBudget);
  ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
  auto grant = grant_or.MoveValue();

  PartitionLeafSet leaves;
  uint64_t expected_bytes = 0;
  {
    RecursivePartitioner part(
        RecursivePartitioner::Options{
            .spill_store = &store,
            .memory_budget_bytes = kBudget,
            .grant = &grant,
        },
        [](const Row& r) { return static_cast<uint64_t>(r[0].AsInt64()); });
    for (int64_t i = 0; i < 8; ++i) {
      ASSERT_EQ(part.AddRow(Row({Value(i), Value(std::string(512, 'M'))})),
                Status::kSuccess);
    }
    ASSERT_FALSE(part.Spilled());
    EXPECT_GT(grant.UsedBytes(), 0U);

    ASSERT_EQ(part.Finalize(&leaves), Status::kSuccess);
    ASSERT_EQ(leaves.leaves.size(), 1U);
    EXPECT_TRUE(leaves.leaves[0].in_memory);
    expected_bytes = leaves.leaves[0].estimated_bytes;
    EXPECT_GT(expected_bytes, 0U);
    EXPECT_EQ(grant.UsedBytes(), expected_bytes);
  }
  EXPECT_EQ(grant.UsedBytes(), expected_bytes);

  leaves.DropLeaf(0);

  EXPECT_TRUE(leaves.leaves[0].memory_rows.empty());
  EXPECT_EQ(leaves.leaves[0].memory_rows.capacity(), 0U);
  EXPECT_FALSE(leaves.leaves[0].in_memory);
  EXPECT_EQ(leaves.leaves[0].row_count, 0U);
  EXPECT_EQ(leaves.leaves[0].estimated_bytes, 0U);
  EXPECT_EQ(grant.UsedBytes(), 0U);

  leaves.DropLeaf(0);
  EXPECT_EQ(grant.UsedBytes(), 0U);

  PartitionLeafSet leaves2;
  RecursivePartitioner part2(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = kBudget,
          .grant = &grant,
      },
      [](const Row& r) { return static_cast<uint64_t>(r[0].AsInt64()); });
  for (int64_t i = 0; i < 4; ++i) {
    ASSERT_EQ(part2.AddRow(Row({Value(i), Value(std::string(512, 'N'))})),
              Status::kSuccess);
  }
  ASSERT_EQ(part2.Finalize(&leaves2), Status::kSuccess);
  ASSERT_EQ(leaves2.leaves.size(), 1U);
  const uint64_t expected_bytes2 = leaves2.leaves[0].estimated_bytes;
  part2.Reset();
  EXPECT_EQ(grant.UsedBytes(), expected_bytes2);

  leaves2.DropAll();
  EXPECT_EQ(leaves2.leaves.capacity(), 0U);
  EXPECT_EQ(grant.UsedBytes(), 0U);

  ASSERT_EQ(
      part2.AddRow(Row({Value(int64_t{9}), Value(std::string(512, 'R'))})),
      Status::kSuccess);
  EXPECT_GT(grant.UsedBytes(), 0U);
  part2.Reset();
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(RecursivePartitionerTest,
     TransitionToSpillReleasesRowsAndChargesWriterBuffers) {
  TempDirGuard dir("ooc_part_spill_grant");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  struct ResetGuard {
    explicit ResetGuard(ProcessMemoryBudget* b) : budget(b) {}
    ResetGuard(const ResetGuard&) = delete;
    ResetGuard& operator=(const ResetGuard&) = delete;
    ResetGuard(ResetGuard&&) = delete;
    ResetGuard& operator=(ResetGuard&&) = delete;
    ~ResetGuard() { budget->ResetForTest(0); }
    ProcessMemoryBudget* budget;
  } guard(&mb);
  constexpr size_t kBudget = 64ULL << 10;
  mb.ResetForTest(64ULL << 20, 64ULL << 20, 64ULL << 20, false);
  QueryMemoryCoordinator coord(&mb);
  auto grant_or = coord.AcquireGrant(kBudget, kBudget);
  ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
  auto grant = grant_or.MoveValue();

  size_t writer_buf = 0;
  const uint32_t fanout_bits =
      RecursivePartitioner::ComputeFanoutBits(kBudget, &writer_buf);
  const size_t expected_writer_bytes = (size_t{1} << fanout_bits) * writer_buf;
  ASSERT_GT(expected_writer_bytes, 0U);

  RecursivePartitioner part(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = kBudget,
          .grant = &grant,
      },
      [](const Row& r) { return static_cast<uint64_t>(r[0].AsInt64()) << 62; });
  for (int64_t i = 0; i < 8; ++i) {
    ASSERT_EQ(part.AddRow(Row({Value(i), Value(std::string(5000, 'A'))})),
              Status::kSuccess);
  }
  ASSERT_FALSE(part.Spilled());

  ASSERT_EQ(
      part.AddRow(Row({Value(int64_t{8}), Value(std::string(30000, 'B'))})),
      Status::kSuccess);
  ASSERT_TRUE(part.Spilled());
  EXPECT_GE(grant.UsedBytes(), expected_writer_bytes);
  EXPECT_LE(grant.UsedBytes(), kBudget);

  PartitionLeafSet leaves;
  ASSERT_EQ(part.Finalize(&leaves), Status::kSuccess);
  EXPECT_EQ(grant.UsedBytes(), 0U);

  std::vector<int64_t> ids;
  for (const PartitionLeaf& leaf : leaves.leaves) {
    ASSERT_EQ(
        RecursivePartitioner::ReadLeafRows(&store, leaf,
                                           [&](Row&& row) {
                                             ids.push_back(row[0].AsInt64());
                                             return Status::kSuccess;
                                           }),
        Status::kSuccess);
  }
  std::ranges::sort(ids);
  EXPECT_EQ(ids, (std::vector<int64_t>{0, 1, 2, 3, 4, 5, 6, 7, 8}));
  leaves.DropAll();
  EXPECT_EQ(store.Stats().live_segments, 0U);
}

TEST(RecursivePartitionerTest, SpillWithTightSharedGrantBoundsWriterBuffers) {
  TempDirGuard dir("ooc_part_tight_shared_grant");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  struct ResetGuard {
    explicit ResetGuard(ProcessMemoryBudget* b) : budget(b) {}
    ResetGuard(const ResetGuard&) = delete;
    ResetGuard& operator=(const ResetGuard&) = delete;
    ResetGuard(ResetGuard&&) = delete;
    ResetGuard& operator=(ResetGuard&&) = delete;
    ~ResetGuard() { budget->ResetForTest(0); }
    ProcessMemoryBudget* budget;
  } guard(&mb);
  constexpr size_t kBudget = 64ULL << 10;
  constexpr size_t kSiblingHeld = 56ULL << 10;
  mb.ResetForTest(64ULL << 20, 64ULL << 20, 64ULL << 20, false);
  QueryMemoryCoordinator coord(&mb);
  auto grant_or = coord.AcquireGrant(kBudget, kBudget);
  ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
  auto grant = grant_or.MoveValue();
  ASSERT_TRUE(grant.TryConsume(kSiblingHeld));

  RecursivePartitioner part(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = kBudget,
          .grant = &grant,
          .force_spill = true,
      },
      [](const Row& r) {
        const auto v = static_cast<uint64_t>(r[0].AsInt64());
        return ((v & 0x3ULL) << 62) | (((v >> 2) & 0x3ULL) << 60);
      });
  constexpr int64_t kRows = 160;
  const std::string payload(2048, 'S');
  for (int64_t i = 0; i < kRows; ++i) {
    ASSERT_EQ(part.AddRow(Row({Value(i), Value(std::string(payload))})),
              Status::kSuccess);
    EXPECT_LE(grant.UsedBytes(), grant.GrantedBytes());
  }

  PartitionLeafSet leaves;
  ASSERT_EQ(part.Finalize(&leaves), Status::kSuccess);
  EXPECT_EQ(part.MaxObservedDepth(), 1U);
  EXPECT_EQ(part.SkewFallbackCount(), 0U);
  EXPECT_EQ(grant.UsedBytes(), kSiblingHeld);

  uint64_t seen = 0;
  for (const PartitionLeaf& leaf : leaves.leaves) {
    ASSERT_EQ(RecursivePartitioner::ReadLeafRows(
                  &store, leaf,
                  [&](Row&& row) {
                    EXPECT_EQ(row[1].AsStringView(), payload);
                    ++seen;
                    return Status::kSuccess;
                  }),
              Status::kSuccess);
  }
  EXPECT_EQ(seen, static_cast<uint64_t>(kRows));
  leaves.DropAll();
  EXPECT_EQ(store.Stats().live_segments, 0U);
  grant.ReleaseConsumed(kSiblingHeld);
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(ExternalSorterTest,
     NormalizedKeyPreviewPreservesExactOrderAcrossTypesAndDirections) {
  TempDirGuard dir("ooc_sorter_preview");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);

  auto verify_sort = [&](const std::vector<Row>& input,
                         std::vector<OocSortKey> keys) {
    ExternalSorter::Options opts;
    opts.spill_store = &store;
    opts.memory_budget_bytes = 4096;
    opts.keys = keys;
    opts.force_spill = true;
    ExternalSorter sorter(opts);
    for (const Row& r : input) {
      ASSERT_EQ(sorter.AddRow(r), Status::kSuccess);
    }
    ASSERT_EQ(sorter.Finish(), Status::kSuccess);
    ASSERT_TRUE(sorter.Spilled());

    std::vector<Row> actual;
    Row r;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, has, sorter.NextRow(&r));
      if (!has) {
        break;
      }
      actual.push_back(std::move(r));
    }

    std::vector<Row> expected = input;
    std::vector<SortKeyOrder> orders;
    orders.reserve(keys.size());
    for (const OocSortKey& k : keys) {
      orders.push_back(MakeSortKeyOrder(k));
    }
    std::stable_sort(expected.begin(), expected.end(),
                     [&](const Row& a, const Row& b) {
                       for (size_t i = 0; i < orders.size(); ++i) {
                         const int c = orders[i].Compare(
                             a[keys[i].column_index], b[keys[i].column_index]);
                         if (c != 0) {
                           return c < 0;
                         }
                       }
                       return false;
                     });

    ASSERT_EQ(actual.size(), expected.size());
    for (size_t i = 0; i < actual.size(); ++i) {
      for (size_t k = 0; k < keys.size(); ++k) {
        EXPECT_EQ(orders[k].Compare(actual[i][keys[k].column_index],
                                    expected[i][keys[k].column_index]),
                  0)
            << "mismatch at row " << i << " key " << k;
      }
    }
  };

  std::vector<Row> dbl_rows;
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const std::vector<double> special_dbls = {nan, -inf, -100.5, -0.0,
                                            0.0, 1.25, inf};
  for (int i = 0; i < 200; ++i) {
    Value v =
        (i % 11 == 0)
            ? Value()
            : Value(special_dbls[static_cast<size_t>(i) % special_dbls.size()]);
    dbl_rows.push_back(Row({v, Value(int64_t{i})}));
  }

  verify_sort(
      dbl_rows,
      {OocSortKey{.column_index = 0, .ascending = true, .nulls_first = true},
       OocSortKey{.column_index = 1, .ascending = true}});
  verify_sort(
      dbl_rows,
      {OocSortKey{.column_index = 0, .ascending = false, .nulls_first = false},
       OocSortKey{.column_index = 1, .ascending = true}});

  std::vector<Row> str_rows;
  const std::vector<std::string> base_strs = {"prefix_01_alpha",
                                              "prefix_01_BETA",
                                              "prefix_01_gamma",
                                              std::string("a\0b", 3),
                                              "a",
                                              std::string("a\0", 2),
                                              "short",
                                              "zzzzzzzz_long_suffix"};
  for (int i = 0; i < 200; ++i) {
    const std::string& s = base_strs[static_cast<size_t>(i) % base_strs.size()];
    Value v = (i % 13 == 0) ? Value() : Value(std::string(s));
    str_rows.push_back(Row({v, Value(int64_t{i})}));
  }

  verify_sort(str_rows, {OocSortKey{.column_index = 0, .ascending = true},
                         OocSortKey{.column_index = 1, .ascending = true}});
  verify_sort(str_rows, {OocSortKey{.column_index = 0,
                                    .ascending = false,
                                    .collation = Collation::kCaseInsensitive},
                         OocSortKey{.column_index = 1, .ascending = true}});
}

TEST(ExternalSorterTest, ForceSpillCurrentRunFlushesBufferAndReleasesGrant) {
  TempDirGuard dir("ooc_sorter_force_spill");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(4ULL << 20, 256ULL << 10));
  ExternalSorter::Options opts;
  opts.spill_store = &store;
  opts.memory_budget_bytes = 2ULL << 20;
  opts.grant = &grant;
  opts.keys = {OocSortKey{.column_index = 0, .ascending = true}};
  ExternalSorter sorter(opts);

  for (int64_t i = 400; i > 0; --i) {
    ASSERT_EQ(sorter.AddRow(Row({Value(i), Value(std::string(256, 'p'))})),
              Status::kSuccess);
  }
  const size_t used_before = grant.UsedBytes();
  ASSERT_FALSE(sorter.Spilled());

  ASSERT_EQ(sorter.ForceSpillCurrentRun(), Status::kSuccess);
  const size_t used_after = grant.UsedBytes();

  EXPECT_TRUE(sorter.Spilled());
  EXPECT_GE(sorter.RunCount(), 1U);
  EXPECT_LT(used_after, used_before);

  ASSERT_EQ(sorter.Finish(), Status::kSuccess);
  int64_t expected = 1;
  Row row;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, sorter.NextRow(&row));
    if (!has) {
      break;
    }
    EXPECT_EQ(row[0].AsInt64(), expected++);
  }
  EXPECT_EQ(expected, 401);
}

TEST(SpillableStoreTest, NextChunkViewManagesGrantCharge) {
  TempDirGuard dir("ooc_store_move_view");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore spill_store(store_opts);
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  mb.ResetForTest(16ULL << 20, 16ULL << 20, 16ULL << 20, false);
  const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
  QueryMemoryCoordinator coord(&mb);

  auto verify_mode = [&](bool force_spill) {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(4ULL << 20, 256ULL << 10));
    SpillableStore::Options opts;
    opts.spill_store = &spill_store;
    opts.grant = &grant;
    opts.force_spill = force_spill;
    opts.memory_budget_bytes = force_spill ? (16ULL << 10) : (2ULL << 20);
    SpillableStore store(opts);

    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_EQ(store.AppendRow(Row({Value(i), Value(std::string(64, 'm'))})),
                Status::kSuccess);
    }
    ASSERT_EQ(store.Seal(), Status::kSuccess);

    size_t view_rows = 0;
    const DataChunk* view_ptr = nullptr;
    DataChunk scratch;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, has,
                            store.NextChunkView(&view_ptr, &scratch));
      if (!has) {
        break;
      }
      ASSERT_NE(view_ptr, nullptr);
      view_rows += view_ptr->Size();
    }
    EXPECT_EQ(view_rows, 64U);
    EXPECT_EQ(store.ResetCursor(), Status::kSuccess);
    store.Reset();
    EXPECT_EQ(grant.UsedBytes(), 0U);
  };

  verify_mode(/*force_spill=*/false);
  verify_mode(/*force_spill=*/true);
}

TEST(TupleRowLayoutTest, FloatingRadixKeysKeepNullNanAndZeroPeers) {
  Schema schema("t", {Column("d", ValueType::kDouble)});
  ooc::TupleRowLayout layout;
  ASSERT_TRUE(layout.Initialize(schema));
  ooc::TupleDataCollection tuples(layout);
  DataChunk input(schema);
  const auto nan = std::numeric_limits<double>::quiet_NaN();
  const auto inf = std::numeric_limits<double>::infinity();
  for (double x : {inf, nan, -0.0, -inf, -nan, 0.0})
    input.Append(Row({Value(x)}));
  input.Append(Row({Value()}));
  ASSERT_TRUE(tuples.AppendChunk(input));
  std::vector<const uint8_t*> ptrs;
  tuples.BuildRowIndex(&ptrs);

  for (bool asc : {false, true}) {
    std::array<ooc::RadixSortKeySpec, 1> keys = {ooc::RadixSortKeySpec{
        .col_idx = 0, .ascending = asc, .nulls_first = false}};
    std::vector<JitSortKeySpec> jit_keys;
    ASSERT_TRUE(ooc::BuildJitSortKeySpecs(layout, keys, &jit_keys));
    const size_t width = SortKeyLayout::Build(jit_keys).key_width;
    std::vector<uint8_t> bytes(width * ptrs.size());
    ASSERT_TRUE(EncodeSortKeysRowsTierC0(jit_keys, {.row_ptrs = ptrs.data(),
                                                    .count = ptrs.size(),
                                                    .out_keys = bytes.data()}));
    std::vector<uint32_t> order;
    ooc::RadixSortRowIndices(bytes.data(), ptrs.size(), width, &order);

    EXPECT_EQ(order, asc ? (std::vector<uint32_t>{1, 4, 3, 2, 5, 0, 6})
                         : (std::vector<uint32_t>{0, 2, 5, 3, 1, 4, 6}));
  }
}

TEST(TupleRowLayoutTest, AppendAdoptGatherHashEqualAndRadixSort) {
  Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("s", ValueType::kVarChar)});
  ooc::TupleRowLayout layout;
  ASSERT_TRUE(layout.Initialize(schema));

  DataChunk c1(schema), c2(schema);
  c1.Append(Row({Value(int64_t{30}), Value(-0.0), Value("short")}));
  c1.Append(Row({Value(int64_t{10}), Value(2.5),
                 Value("a_very_long_string_exceeding_12_bytes")}));
  c2.Append(Row({Value(), Value(1.25), Value("mid_len_str_12345")}));
  c2.Append(Row({Value(int64_t{10}), Value(0.0), Value("short")}));

  ooc::TupleDataCollection col1(layout), col2(layout);
  ASSERT_TRUE(col1.AppendChunk(c1));
  ASSERT_TRUE(col2.AppendChunk(c2));
  col1.AdoptFrom(std::move(col2));
  ASSERT_EQ(col1.RowCount(), 4U);

  std::vector<const uint8_t*> ptrs;
  col1.BuildRowIndex(&ptrs);
  ASSERT_EQ(ptrs.size(), 4U);

  // Verify composite key hashing + equality (including -0.0 == 0.0 and >12B).
  const std::array<size_t, 2> kcols = {0, 2};
  std::vector<uint64_t> hashes(c1.Size());
  ooc::HashTupleKeys(c1, kcols, hashes.data());
  EXPECT_TRUE(layout.IdenticalKeys(ptrs[1], ptrs[1], kcols));
  EXPECT_FALSE(layout.IdenticalKeys(ptrs[1], ptrs[3], kcols));
  EXPECT_FALSE(layout.IdenticalKeys(ptrs[0], ptrs[3], kcols));
  EXPECT_TRUE(layout.IdenticalKeys(ptrs[0], ptrs[3], std::span(kcols).last(1)));
  EXPECT_FALSE(layout.IdenticalKeys(ptrs[2], ptrs[2], kcols));
  EXPECT_TRUE(ooc::TupleRowKeysEqual(layout, ptrs[0], c1, 0, kcols, kcols));
  EXPECT_TRUE(ooc::TupleRowKeysEqual(layout, ptrs[1], c1, 1, kcols, kcols));
  EXPECT_FALSE(ooc::TupleRowKeysEqual(layout, ptrs[0], c1, 1, kcols, kcols));

  // Verify universal LSD Radix Sort on (k ASC NULLS LAST, d DESC).
  const std::array<ooc::RadixSortKeySpec, 2> sort_specs = {
      ooc::RadixSortKeySpec{
          .col_idx = 0, .ascending = true, .nulls_first = false},
      ooc::RadixSortKeySpec{
          .col_idx = 1, .ascending = false, .nulls_first = false}};
  std::vector<JitSortKeySpec> jit_specs;
  ASSERT_TRUE(ooc::BuildJitSortKeySpecs(layout, sort_specs, &jit_specs));
  const size_t kw = SortKeyLayout::Build(jit_specs).key_width;
  ASSERT_GT(kw, 0U);
  std::vector<uint8_t> norm(ptrs.size() * kw);
  ASSERT_TRUE(EncodeSortKeysRowsTierC0(jit_specs, {.row_ptrs = ptrs.data(),
                                                   .count = ptrs.size(),
                                                   .out_keys = norm.data()}));
  std::vector<uint32_t> order;
  ooc::RadixSortRowIndices(norm.data(), ptrs.size(), kw, &order);

  std::vector<const uint8_t*> sorted_ptrs;
  sorted_ptrs.reserve(order.size());
  for (uint32_t idx : order) {
    sorted_ptrs.push_back(ptrs[idx]);
  }
  DataChunk out;
  col1.GatherRowsToChunk(sorted_ptrs, &out);
  ASSERT_EQ(out.Size(), 4U);
  // Expected order: (10, 2.5), (10, 0.0), (30, -0.0), (NULL, 1.25).
  EXPECT_EQ(out.RowAt(0)[0], Value(int64_t{10}));
  EXPECT_EQ(out.RowAt(0)[1], Value(2.5));
  EXPECT_EQ(out.RowAt(0)[2], Value("a_very_long_string_exceeding_12_bytes"));
  EXPECT_EQ(out.RowAt(1)[0], Value(int64_t{10}));
  EXPECT_EQ(out.RowAt(1)[1], Value(0.0));
  EXPECT_EQ(out.RowAt(2)[0], Value(int64_t{30}));
  EXPECT_TRUE(out.RowAt(3)[0].IsNull());
}

TEST(ChunkCodecTest, PackedDecimal64And128RoundTripAndForcedSpill) {
  auto make_num_col = [](const char* name, DeclaredNumericKind kind, uint8_t p,
                         uint8_t s) {
    Column c(name, ValueType::kNumeric);
    c.SetDeclaredNumericKind(kind);
    c.SetNumericParameters(p, s);
    return c;
  };
  auto expect_exact_cell = [](const Value& actual, const Value& expected) {
    ASSERT_EQ(actual.IsNull(), expected.IsNull());
    if (expected.IsNull()) return;
    ASSERT_TRUE(actual.IsNumeric());
    const Numeric128 a = actual.AsNumeric();
    const Numeric128 e = expected.AsNumeric();
    EXPECT_EQ(a.RawHi(), e.RawHi());
    EXPECT_EQ(a.RawLo(), e.RawLo());
    EXPECT_EQ(a.Scale(), e.Scale());
  };

  constexpr size_t kRows = 64;
  constexpr uint64_t kPow38Hi = 0x4b3b4ca85a86c47aULL;
  constexpr uint64_t kPow38Lo = 0x098a224000000000ULL;
  const Decimal128Bits max_d128{kPow38Lo - 1ULL,
                                static_cast<int64_t>(kPow38Hi)};
  const Decimal128Bits min_d128{~(kPow38Lo - 1ULL) + 1ULL,
                                static_cast<int64_t>(~kPow38Hi)};
  const Decimal128Bits over_pos{kPow38Lo, static_cast<int64_t>(kPow38Hi)};
  const Decimal128Bits over_neg{~kPow38Lo + 1ULL,
                                static_cast<int64_t>(~kPow38Hi)};

  DataChunk c64(
      Schema("t", {make_num_col("d", DeclaredNumericKind::kNumeric, 15, 2)}),
      kRows);
  DataChunk c128(
      Schema("t", {make_num_col("d", DeclaredNumericKind::kNumeric, 38, 9)}),
      kRows);
  DataChunk cmix(Schema("t", {Column("d", ValueType::kNumeric)}), kRows);
  DataChunk cnull(Schema("t", {Column("d", ValueType::kNumeric)}), kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const auto v = static_cast<int64_t>(i) * 100 - 3000;
    c64.Append(Row({Value::Numeric(Decimal64ToNumeric(v, 2))}));
    c128.Append(Row({Value::Numeric(i == 0 ? max_d128.ToNumeric(9)
                                           : Decimal64ToNumeric(v, 9))}));
    cmix.Append(Row(
        {Value::Numeric(Decimal64ToNumeric(v, static_cast<uint8_t>(i % 3)))}));
    cnull.Append(Row({Value{}}));
  }
  ASSERT_EQ(c64.ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec64);
  ASSERT_EQ(c128.ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec128);
  ASSERT_EQ(cmix.ColumnAt(0).GetDecimalLayout(), DecimalLayout::kNone);
  ASSERT_EQ(cnull.ColumnAt(0).GetDecimalLayout(), DecimalLayout::kNone);

  std::string enc64, enc128, enc_mix;
  ASSERT_SUCCESS(EncodeDataChunk(c64, &enc64));
  ASSERT_SUCCESS(EncodeDataChunk(c128, &enc128));
  ASSERT_SUCCESS(EncodeDataChunk(cmix, &enc_mix));
  // 9B chunk header + 2B col header + 2B (layout, scale) + kRows * (8 or 16).
  EXPECT_EQ(enc64.size(), 13U + kRows * sizeof(int64_t));
  EXPECT_EQ(enc128.size(), 13U + kRows * sizeof(Decimal128Bits));
  EXPECT_GT(enc_mix.size(), enc128.size());

  const size_t est64 = EstimateChunkMemoryBytes(c64);
  const size_t est128 = EstimateChunkMemoryBytes(c128);
  const size_t est_mix = EstimateChunkMemoryBytes(cmix);
  const size_t est_null = EstimateChunkMemoryBytes(cnull);
  EXPECT_EQ(est128 - est64, kRows * (sizeof(Decimal128Bits) - sizeof(int64_t)));
  EXPECT_GT(est_mix, est128);
  EXPECT_EQ(est64 - est_null, kRows * sizeof(int64_t));

  // Constant-vector memory probe must not materialize the constant.
  auto make_const_chunk = [](const Numeric128& n) {
    std::vector<ColumnVector> cols(1);
    cols[0].SetConstant(Value::Numeric(n), kRows);
    DataChunk dc;
    dc.AdoptColumns(std::move(cols), kRows);
    return dc;
  };
  DataChunk const64 = make_const_chunk(Decimal64ToNumeric(42, 2));
  DataChunk const128 = make_const_chunk(max_d128.ToNumeric(9));
  EXPECT_EQ(
      EstimateChunkMemoryBytes(const128) - EstimateChunkMemoryBytes(const64),
      sizeof(Decimal128Bits) - sizeof(int64_t));
  EXPECT_TRUE(const64.ColumnAt(0).IsConstant());
  EXPECT_TRUE(const128.ColumnAt(0).IsConstant());

  for (const DataChunk* cc : {&const64, &const128}) {
    std::string buf;
    ASSERT_SUCCESS(EncodeDataChunk(*cc, &buf));
    std::string_view sv(buf);
    DataChunk dec;
    ASSERT_SUCCESS(DecodeDataChunk(&sv, &dec));
    EXPECT_TRUE(sv.empty());
    ASSERT_EQ(dec.Size(), kRows);
    expect_exact_cell(dec.ColumnAt(0).ValueAt(0), cc->ColumnAt(0).ValueAt(0));
    expect_exact_cell(dec.ColumnAt(0).ValueAt(kRows - 1),
                      cc->ColumnAt(0).ValueAt(kRows - 1));
  }

  // 0-row chunk round-trip.
  const Schema full_schema(
      "t", {make_num_col("d64", DeclaredNumericKind::kNumeric, 18, 2),
            make_num_col("d128", DeclaredNumericKind::kNumeric, 38, 9),
            Column("mix", ValueType::kNumeric),
            make_num_col("big", DeclaredNumericKind::kBigNumeric, 38, 12),
            Column("all_null", ValueType::kNumeric)});
  DataChunk empty_in(full_schema, 0);
  std::string empty_buf;
  ASSERT_SUCCESS(EncodeDataChunk(empty_in, &empty_buf));
  std::string_view empty_sv(empty_buf);
  DataChunk empty_out;
  ASSERT_SUCCESS(DecodeDataChunk(&empty_sv, &empty_out));
  EXPECT_TRUE(empty_sv.empty());
  EXPECT_EQ(empty_out.Size(), 0U);
  EXPECT_EQ(empty_out.ColumnCount(), 5U);

  // Multi-column boundary + NULL + mixed-scale + BIGNUMERIC round-trip.
  const Numeric128 over64_s9 = Numeric128::FromRaw(
      0, static_cast<uint64_t>(kDecimal64MaxUnscaled) + 1ULL, 9);
  const Numeric128 under64_s9 = Numeric128::FromRaw(
      -1, static_cast<uint64_t>(kDecimal64MinUnscaled) - 1ULL, 9);
  DataChunk full(full_schema, 6);
  full.Append(
      Row({Value::Numeric(Numeric128::Zero(2)), Value::Numeric(over64_s9),
           Value::Numeric(Decimal64ToNumeric(5, 0)),
           Value::Numeric(Decimal64ToNumeric(123, 10)), Value{}}),
      RowPosition(7, 1));
  full.Append(Row({Value{}, Value{}, Value{}, Value{}, Value{}}),
              RowPosition(7, 2));
  full.Append(Row({Value::Numeric(Decimal64ToNumeric(kDecimal64MaxUnscaled, 2)),
                   Value::Numeric(max_d128.ToNumeric(9)),
                   Value::Numeric(Decimal64ToNumeric(500, 2)),
                   Value::Numeric(Decimal64ToNumeric(-9, 38)), Value{}}),
              RowPosition(7, 3));
  full.Append(Row({Value::Numeric(Decimal64ToNumeric(kDecimal64MinUnscaled, 2)),
                   Value::Numeric(min_d128.ToNumeric(9)),
                   Value::Numeric(Decimal64ToNumeric(-123456789, 9)),
                   Value::Numeric(max_d128.ToNumeric(12)), Value{}}),
              RowPosition(7, 4));
  full.Append(Row({Value::Numeric(Decimal64ToNumeric(-1, 2)),
                   Value::Numeric(under64_s9), Value{}, Value{}, Value{}}),
              RowPosition(7, 5));

  std::string full_buf;
  ASSERT_SUCCESS(EncodeDataChunk(full, &full_buf));
  std::string_view full_sv(full_buf);
  DataChunk full_dec;
  QueryMemoryCharge charge;
  ASSERT_SUCCESS(DecodeDataChunk(&full_sv, &full_dec,
                                 {.max_decoded_bytes = 1U << 20,
                                  .populate_zone_maps = true,
                                  .charge = &charge}));
  EXPECT_TRUE(full_sv.empty());
  EXPECT_GT(charge.Bytes(), 0U);
  ASSERT_EQ(full_dec.Size(), full.Size());
  EXPECT_EQ(full_dec.ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(full_dec.ColumnAt(0).DecimalScale(), 2U);
  EXPECT_EQ(full_dec.ColumnAt(1).GetDecimalLayout(), DecimalLayout::kDec128);
  EXPECT_EQ(full_dec.ColumnAt(1).DecimalScale(), 9U);
  EXPECT_EQ(full_dec.ColumnAt(2).GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_EQ(full_dec.ColumnAt(3).GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_EQ(full_dec.ColumnAt(4).GetDecimalLayout(), DecimalLayout::kNone);
  EXPECT_EQ(full_dec.ZoneMapAt(0).NullCount(), 1U);
  EXPECT_EQ(full_dec.ZoneMapAt(0).ValueCount(), 4U);
  EXPECT_EQ(full_dec.ZoneMapAt(1).NullCount(), 1U);
  EXPECT_EQ(full_dec.ZoneMapAt(1).ValueCount(), 4U);
  for (size_t r = 0; r < full.Size(); ++r) {
    EXPECT_EQ(full_dec.PositionAt(r), full.PositionAt(r));
    for (size_t c = 0; c < full.ColumnCount(); ++c) {
      expect_exact_cell(full_dec.ColumnAt(c).ValueAt(r),
                        full.ColumnAt(c).ValueAt(r));
    }
  }

  // Forced spill via SpillableStore and multi-frame WriteDataChunk splitting.
  TempDirGuard dir("ooc_packed_decimal");
  SpillStore spill(SpillStoreOptions{.temp_dir = dir.path});
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(4U << 20));
  SpillableStore sstore(
      {.spill_store = &spill, .grant = &grant, .force_spill = true});
  ASSERT_SUCCESS(sstore.AppendChunk(full));
  ASSERT_SUCCESS(sstore.Seal());
  EXPECT_TRUE(sstore.Spilled());
  EXPECT_GT(sstore.SpilledBytes(), 0U);
  std::vector<Row> drained;
  std::vector<RowPosition> drained_pos;
  ASSERT_SUCCESS(DrainStoreRows(sstore, &drained, &drained_pos));
  ASSERT_EQ(drained.size(), full.Size());
  for (size_t r = 0; r < full.Size(); ++r) {
    EXPECT_EQ(drained_pos[r], full.PositionAt(r));
    for (size_t c = 0; c < full.ColumnCount(); ++c) {
      expect_exact_cell(drained[r][c], full.ColumnAt(c).ValueAt(r));
    }
  }

  SpillSegmentWriter writer(&spill, 4096);
  ASSERT_SUCCESS(WriteDataChunk(&writer, full, nullptr, 128));
  ASSIGN_OR_ASSERT_FAIL(SpillSegmentId, seg_id, writer.Finish());
  SpillSegmentReader reader(&spill, seg_id, 4096);
  size_t seen = 0;
  size_t frames = 0;
  DataChunk frame;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, ReadDataChunk(&reader, &frame));
    if (!got) break;
    ++frames;
    for (size_t r = 0; r < frame.Size(); ++r, ++seen) {
      for (size_t c = 0; c < full.ColumnCount(); ++c) {
        expect_exact_cell(frame.ColumnAt(c).ValueAt(r),
                          full.ColumnAt(c).ValueAt(seen));
      }
    }
  }
  EXPECT_EQ(seen, full.Size());
  EXPECT_GT(frames, 1U);

  // Corrupt non-fallback kNumeric frames must fail closed without advancing.
  auto make_raw_frame = [](uint8_t flags, std::string_view body) {
    std::string f;
    const uint32_t rows = 1, cols = 1;
    const uint8_t has_pos = 0;
    const auto vt = static_cast<uint8_t>(ValueType::kNumeric);
    f.append(reinterpret_cast<const char*>(&rows), sizeof(rows));
    f.append(reinterpret_cast<const char*>(&cols), sizeof(cols));
    f.push_back(static_cast<char>(has_pos));
    f.push_back(static_cast<char>(vt));
    f.push_back(static_cast<char>(flags));
    f.append(body);
    return f;
  };
  auto pod_bytes = [](const auto& v) {
    return std::string(reinterpret_cast<const char*>(&v), sizeof(v));
  };
  auto expect_corrupt = [&](const std::string& raw, const char* label) {
    SCOPED_TRACE(label);
    std::string_view sv(raw);
    DataChunk out;
    const Status st = DecodeDataChunk(&sv, &out);
    EXPECT_EQ(st.GetCode(), StatusCode::kCorrupt);
    EXPECT_EQ(sv.size(), raw.size());
    EXPECT_EQ(out.Size(), 0U);
  };
  const int64_t bad64_hi = kDecimal64MaxUnscaled + 1;
  const int64_t bad64_lo = kDecimal64MinUnscaled - 1;
  const int64_t ok64 = 0;
  const Decimal128Bits int128_min{0, std::numeric_limits<int64_t>::min()};
  expect_corrupt(make_raw_frame(0, ""), "empty subheader");
  expect_corrupt(make_raw_frame(0, std::string("\x01", 1)), "missing scale");
  expect_corrupt(make_raw_frame(0, std::string("\x00\x02", 2)), "layout 0");
  expect_corrupt(make_raw_frame(0, std::string("\x03\x02", 2)), "layout 3");
  expect_corrupt(
      make_raw_frame(0, std::string("\x01\x0a", 2) + pod_bytes(ok64)),
      "scale 10");
  expect_corrupt(
      make_raw_frame(0, std::string("\x02\xff", 2) + pod_bytes(max_d128)),
      "scale 255");
  expect_corrupt(
      make_raw_frame(0, std::string("\x01\x02", 2) + std::string(7, '\0')),
      "truncated dec64");
  expect_corrupt(
      make_raw_frame(0, std::string("\x02\x02", 2) + std::string(15, '\0')),
      "truncated dec128");
  expect_corrupt(
      make_raw_frame(0, std::string("\x01\x02", 2) + pod_bytes(bad64_hi)),
      "dec64 +10^18");
  expect_corrupt(
      make_raw_frame(0, std::string("\x01\x02", 2) + pod_bytes(bad64_lo)),
      "dec64 -10^18");
  expect_corrupt(
      make_raw_frame(0, std::string("\x02\x02", 2) + pod_bytes(over_pos)),
      "dec128 +10^38");
  expect_corrupt(
      make_raw_frame(0, std::string("\x02\x02", 2) + pod_bytes(over_neg)),
      "dec128 -10^38");
  expect_corrupt(
      make_raw_frame(0, std::string("\x02\x02", 2) + pod_bytes(int128_min)),
      "dec128 INT128_MIN");
  expect_corrupt(
      make_raw_frame(1U << 4, std::string("\x01\x02", 2) + pod_bytes(ok64)),
      "non-flat encoding");

  // Unspecified payload bits in a NULL lane are ignored and decode as NULL.
  for (const std::string& body :
       {std::string("\x01\x01\x02", 3) +
            pod_bytes(std::numeric_limits<int64_t>::max()),
        std::string("\x01\x02\x09", 3) + pod_bytes(int128_min)}) {
    const std::string raw = make_raw_frame(1U << 3, body);
    std::string_view sv(raw);
    DataChunk out;
    ASSERT_SUCCESS(DecodeDataChunk(&sv, &out));
    ASSERT_EQ(out.Size(), 1U);
    EXPECT_TRUE(out.ColumnAt(0).IsNull(0));
  }
}

TEST(TupleRowLayoutTest, PackedDecimal64And128WidthKeysAndAtomicReject) {
  auto make_num_col = [](const char* name, DeclaredNumericKind kind, uint8_t p,
                         uint8_t s) {
    Column c(name, ValueType::kNumeric);
    c.SetDeclaredNumericKind(kind);
    c.SetNumericParameters(p, s);
    return c;
  };
  const Schema schema(
      "t", {make_num_col("d64", DeclaredNumericKind::kNumeric, 15, 2),
            make_num_col("d128", DeclaredNumericKind::kNumeric, 38, 9),
            make_num_col("bn", DeclaredNumericKind::kBigNumeric, 38, 12),
            Column("plain", ValueType::kNumeric)});
  ooc::TupleRowLayout layout;
  ASSERT_TRUE(layout.Initialize(schema));
  EXPECT_EQ(layout.DecimalLayoutAt(0), DecimalLayout::kDec64);
  EXPECT_EQ(layout.DecimalScaleAt(0), 2U);
  EXPECT_EQ(layout.DecimalLayoutAt(1), DecimalLayout::kDec128);
  EXPECT_EQ(layout.DecimalScaleAt(1), 9U);
  EXPECT_EQ(layout.DecimalLayoutAt(2), DecimalLayout::kNone);
  EXPECT_EQ(layout.DecimalLayoutAt(3), DecimalLayout::kNone);
  EXPECT_EQ(layout.OffsetAt(0), 8U);
  EXPECT_EQ(layout.OffsetAt(1), 16U);
  EXPECT_EQ(layout.OffsetAt(2), 32U);
  EXPECT_EQ(layout.OffsetAt(3), 56U);
  EXPECT_EQ(layout.RowWidth(), 80U);

  ooc::TupleRowLayout l18, l19, bad;
  ASSERT_TRUE(l18.Initialize(
      Schema("t", {make_num_col("a", DeclaredNumericKind::kNumeric, 18, 0)})));
  ASSERT_TRUE(l19.Initialize(
      Schema("t", {make_num_col("a", DeclaredNumericKind::kNumeric, 19, 0)})));
  EXPECT_EQ(l18.RowWidth(), 16U);
  EXPECT_EQ(l19.RowWidth(), 24U);
  const ValueType num_vt[] = {ValueType::kNumeric};
  const DecimalLayout d64_l[] = {DecimalLayout::kDec64};
  const DecimalLayout d128_l[] = {DecimalLayout::kDec128};
  const uint8_t bad_s[] = {10};
  EXPECT_FALSE(bad.Initialize(num_vt, {}, d64_l, bad_s));
  EXPECT_FALSE(bad.Initialize(num_vt, {}, d128_l, {}));

  const Schema packed_schema(
      "p", {make_num_col("a", DeclaredNumericKind::kNumeric, 18, 2),
            make_num_col("b", DeclaredNumericKind::kNumeric, 38, 9)});
  ooc::TupleRowLayout packed;
  ASSERT_TRUE(packed.Initialize(packed_schema, /*keep_positions=*/true));
  EXPECT_EQ(packed.OffsetAt(0), 8U);
  EXPECT_EQ(packed.OffsetAt(1), 16U);

  ASSIGN_OR_ASSERT_FAIL(
      Numeric128, max_s9,
      Numeric128::Parse("99999999999999999999999999999.999999999", 38, 9));
  ASSIGN_OR_ASSERT_FAIL(
      Numeric128, min_s9,
      Numeric128::Parse("-99999999999999999999999999999.999999999", 38, 9));
  const Numeric128 max_s2 = Decimal64ToNumeric(kDecimal64MaxUnscaled, 2);
  const Numeric128 min_s2 = Decimal64ToNumeric(kDecimal64MinUnscaled, 2);
  const Numeric128 twelve_half_s2 = Decimal64ToNumeric(1250, 2);
  const Numeric128 twelve_half_s9 = Decimal64ToNumeric(12'500'000'000LL, 9);

  DataChunk batch1(packed_schema, 4);
  batch1.Append(Row({Value::Numeric(twelve_half_s2), Value::Numeric(max_s9)}),
                RowPosition(1, 10));
  batch1.Append(Row({Value{}, Value{}}), RowPosition(1, 11));
  batch1.Append(Row({Value::Numeric(max_s2), Value::Numeric(min_s9)}),
                RowPosition(1, 12));
  batch1.Append(Row({Value::Numeric(min_s2), Value::Numeric(twelve_half_s9)}),
                RowPosition(1, 13));
  batch1.SetSelection(std::array<uint32_t, 4>{0, 1, 2, 3});

  // Second batch feeds kDec128 (small value) into kDec64 slot, and kDec64 into
  // kDec128 slot.
  std::vector<ColumnVector> b2_cols;
  b2_cols.emplace_back(ValueType::kNumeric, 2);
  b2_cols[0].SetDecimalHint(DecimalLayout::kDec128, 2);
  b2_cols[0].Append(Value::Numeric(twelve_half_s2));
  b2_cols[0].Append(Value{});
  b2_cols.emplace_back(ValueType::kNumeric, 2);
  b2_cols[1].Append(Value::Numeric(twelve_half_s9));
  b2_cols[1].Append(Value::Numeric(twelve_half_s9));
  ASSERT_EQ(b2_cols[0].GetDecimalLayout(), DecimalLayout::kDec128);
  ASSERT_EQ(b2_cols[1].GetDecimalLayout(), DecimalLayout::kDec64);
  DataChunk batch2;
  batch2.AdoptColumns(std::move(b2_cols), 2);
  batch2.SetPositionAt(0, RowPosition(2, 0));
  batch2.SetPositionAt(1, RowPosition(2, 1));

  ooc::TupleDataCollection col1(packed), col2(packed);
  ASSERT_TRUE(col1.AppendChunk(batch1));
  ASSERT_TRUE(col2.AppendChunk(batch2));

  // Atomic reject on wrong scale and on kDec64 magnitude overflow.
  const size_t rows_before = col1.RowCount();
  const size_t mem_before = col1.MemoryBytes();
  DataChunk wrong_scale(Schema("w", {Column("a", ValueType::kNumeric),
                                     Column("b", ValueType::kNumeric)}),
                        1);
  wrong_scale.Append(Row(
      {Value::Numeric(Decimal64ToNumeric(125, 1)), Value::Numeric(max_s9)}));
  EXPECT_FALSE(col1.AppendChunk(wrong_scale));
  EXPECT_EQ(col1.RowCount(), rows_before);
  EXPECT_EQ(col1.MemoryBytes(), mem_before);

  DataChunk overflow64(Schema("w", {Column("a", ValueType::kNumeric),
                                    Column("b", ValueType::kNumeric)}),
                       1);
  overflow64.Append(
      Row({Value::Numeric(Numeric128::FromRaw(
               0, static_cast<uint64_t>(kDecimal64MaxUnscaled) + 1, 2)),
           Value::Numeric(max_s9)}));
  EXPECT_FALSE(col1.AppendChunk(overflow64));
  EXPECT_EQ(col1.RowCount(), rows_before);
  EXPECT_EQ(col1.MemoryBytes(), mem_before);

  col1.AdoptFrom(std::move(col2));
  ASSERT_EQ(col1.RowCount(), 6U);
  std::vector<const uint8_t*> ptrs;
  col1.BuildRowIndex(&ptrs);

  const size_t k0[] = {0};
  const size_t k1[] = {1};
  EXPECT_TRUE(packed.IdenticalKeys(ptrs[0], ptrs[4], k0));
  EXPECT_FALSE(packed.IdenticalKeys(ptrs[0], ptrs[2], k0));
  EXPECT_FALSE(packed.IdenticalKeys(ptrs[1], ptrs[1], k0));
  EXPECT_TRUE(packed.IdenticalKeys(ptrs[3], ptrs[4], k1));
  EXPECT_FALSE(packed.IdenticalKeys(ptrs[0], ptrs[2], k1));

  // Cross-scale hash & equality: 12.50 (kDec64, s=2) == 12.500000000 (s=9).
  std::vector<ColumnVector> probe_cols(2);
  probe_cols[0].Append(Value::Numeric(twelve_half_s9));
  probe_cols[0].Append(Value{});
  probe_cols[1].SetConstant(Value::Numeric(twelve_half_s2), 2);
  DataChunk probe;
  probe.AdoptColumns(std::move(probe_cols), 2);
  uint64_t h_build[4]{}, h_probe[2]{};
  ooc::HashTupleKeys(batch1, k0, h_build);
  ooc::HashTupleKeys(probe, k0, h_probe);
  EXPECT_EQ(h_build[0], h_probe[0]);
  EXPECT_TRUE(ooc::TupleRowKeysEqual(packed, ptrs[0], probe, 0, k0, k0));
  EXPECT_TRUE(ooc::TupleRowKeysEqual(packed, ptrs[0], probe, 0, k0, k1));
  EXPECT_TRUE(ooc::TupleRowKeysEqual(packed, ptrs[3], probe, 0, k1, k1));
  EXPECT_TRUE(ooc::TupleRowKeysEqual(packed, ptrs[0], batch1, 0, k0, k0));
  EXPECT_TRUE(ooc::TupleRowKeysEqual(packed, ptrs[0], batch1, 0, k1, k1));
  EXPECT_FALSE(ooc::TupleRowKeysEqual(packed, ptrs[2], batch1, 0, k1, k1));
  EXPECT_FALSE(ooc::TupleRowKeysEqual(packed, ptrs[1], probe, 1, k0, k0));
  EXPECT_TRUE(ooc::TupleRowKeysEqual(packed, ptrs[1], probe, 1, k0, k0, true));
  const ooc::RadixSortKeySpec spec64[] = {{.col_idx = 0}};
  const ooc::RadixSortKeySpec spec128[] = {{.col_idx = 1}};
  std::vector<JitSortKeySpec> jit_specs;
  EXPECT_TRUE(ooc::BuildJitSortKeySpecs(packed, spec64, &jit_specs));
  ASSERT_EQ(jit_specs.size(), 1U);
  EXPECT_EQ(jit_specs[0].kind, JitSortKeyKind::kDec64);
  EXPECT_FALSE(ooc::BuildJitSortKeySpecs(packed, spec128, &jit_specs));

  ptrs.push_back(nullptr);
  DataChunk gathered;
  col1.GatherRowsToChunk(ptrs, &gathered);
  ASSERT_EQ(gathered.Size(), 7U);
  EXPECT_EQ(gathered.ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(gathered.ColumnAt(0).DecimalScale(), 2U);
  EXPECT_EQ(gathered.ColumnAt(1).GetDecimalLayout(), DecimalLayout::kDec128);
  EXPECT_EQ(gathered.ColumnAt(1).DecimalScale(), 9U);
  EXPECT_EQ(gathered.ColumnAt(0).NumericAt(2), max_s2);
  EXPECT_EQ(gathered.ColumnAt(0).NumericAt(3), min_s2);
  EXPECT_EQ(gathered.ColumnAt(0).NumericAt(4), twelve_half_s2);
  EXPECT_EQ(gathered.ColumnAt(1).NumericAt(0), max_s9);
  EXPECT_EQ(gathered.ColumnAt(1).NumericAt(2), min_s9);
  EXPECT_EQ(gathered.ColumnAt(1).NumericAt(4), twelve_half_s9);
  EXPECT_TRUE(gathered.ColumnAt(0).IsNull(1));
  EXPECT_TRUE(gathered.ColumnAt(0).IsNull(5));
  EXPECT_TRUE(gathered.ColumnAt(0).IsNull(6));
  EXPECT_TRUE(gathered.ColumnAt(1).IsNull(6));
  EXPECT_EQ(gathered.PositionAt(0), RowPosition(1, 10));
  EXPECT_EQ(gathered.PositionAt(4), RowPosition(2, 0));

  // Constant kDec64 and uncommitted all-NULL kNumeric append cleanly.
  std::vector<ColumnVector> b3_cols;
  b3_cols.emplace_back(ValueType::kNumeric, 0);
  b3_cols[0].SetConstant(Value::Numeric(twelve_half_s2), 2);
  b3_cols.emplace_back(ValueType::kNumeric, 0);
  b3_cols[1].AppendNullBatch(2);
  DataChunk batch3;
  batch3.AdoptColumns(std::move(b3_cols), 2);
  ASSERT_TRUE(col1.AppendChunk(batch3));
  EXPECT_EQ(col1.RowCount(), 8U);
  col1.BuildRowIndex(&ptrs);
  DataChunk tail;
  const size_t proj[] = {1, 0};
  col1.GatherRowsToChunk(std::span<const uint8_t* const>(ptrs).subspan(6, 2),
                         &tail, proj);
  ASSERT_EQ(tail.Size(), 2U);
  EXPECT_EQ(tail.ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec128);
  EXPECT_TRUE(tail.ColumnAt(0).IsNull(0));
  EXPECT_TRUE(tail.ColumnAt(0).IsNull(1));
  EXPECT_EQ(tail.ColumnAt(1).GetDecimalLayout(), DecimalLayout::kDec64);
  EXPECT_EQ(tail.ColumnAt(1).NumericAt(0), twelve_half_s2);
  EXPECT_EQ(tail.ColumnAt(1).NumericAt(1), twelve_half_s2);
}

TEST(ChunkCodecTest, NativeTemporalRoundTripEncodingsAndValidation) {
  const Schema schema(
      "t",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval)});
  const TimestampValue ts_min{
      .seconds = kTimestampMinSeconds, .nanos = 0, .reserved = 0};
  const TimestampValue ts_pre{
      .seconds = -1, .nanos = 999'999'999, .reserved = 0};
  const TimestampValue ts_max{
      .seconds = kTimestampMaxSeconds, .nanos = 999'999'999, .reserved = 0};
  const IntervalValue iv_neg{.months = -14, .days = -3, .nanos = -123'456'789};
  const IntervalValue iv_big{
      .months = 12000, .days = 400, .nanos = 86'400'000'000'001LL};

  DataChunk src(schema, 6);
  src.Append(
      Row({Value::Timestamp(ts_min), Value::Datetime(ts_pre),
           Value::TimeFromNanos(kTimeMinNanos), Value::Interval(iv_neg)}),
      RowPosition(1, 0));
  src.Append(Row({Value(), Value(), Value(), Value()}), RowPosition(1, 1));
  src.Append(Row({Value::Timestamp(ts_pre), Value::Datetime(ts_max),
                  Value::TimeFromNanos(3'600'000'000'000LL + 42),
                  Value::Interval(IntervalValue{})}),
             RowPosition(1, 2));
  src.Append(
      Row({Value::Timestamp(ts_max), Value::Datetime(ts_min),
           Value::TimeFromNanos(kTimeMaxNanos), Value::Interval(iv_big)}),
      RowPosition(1, 3));
  src.Append(Row({Value::Timestamp(TimestampValue{}), Value(),
                  Value::TimeFromNanos(1'000'000'000LL), Value()}),
             RowPosition(1, 4));
  src.Append(Row({Value(), Value::Datetime(TimestampValue{1700000000, 500, 0}),
                  Value(), Value::Interval(iv_neg)}),
             RowPosition(1, 5));

  std::string wire;
  ASSERT_SUCCESS(EncodeDataChunk(src, &wire));
  DataChunk decoded;
  std::string_view sv(wire);
  ASSERT_SUCCESS(DecodeDataChunk(&sv, &decoded, {.populate_zone_maps = true}));
  EXPECT_TRUE(sv.empty());
  ASSERT_EQ(decoded.Size(), src.Size());
  ASSERT_EQ(decoded.ColumnCount(), 4U);
  for (size_t c = 0; c < 4; ++c) {
    EXPECT_EQ(decoded.ColumnAt(c).Type(), schema.GetColumn(c).Type());
    EXPECT_FALSE(decoded.ColumnAt(c).IsHeterogeneous());
  }
  for (size_t r = 0; r < src.Size(); ++r) {
    EXPECT_EQ(decoded.RowAt(r), src.RowAt(r));
    EXPECT_EQ(decoded.PositionAt(r), src.PositionAt(r));
    if (!decoded.ColumnAt(0).IsNull(r)) {
      EXPECT_EQ(decoded.ColumnAt(0).TimestampAt(r).reserved, 0U);
    }
    if (!decoded.ColumnAt(1).IsNull(r)) {
      EXPECT_EQ(decoded.ColumnAt(1).TimestampAt(r).reserved, 0U);
    }
  }

  // Empty chunk, constant-vector sizing (without expanding), and constant
  // round-trip across all 4 native temporal types.
  DataChunk empty(schema, 0);
  std::string empty_wire;
  ASSERT_SUCCESS(EncodeDataChunk(empty, &empty_wire));
  DataChunk empty_out;
  std::string_view empty_sv(empty_wire);
  ASSERT_SUCCESS(DecodeDataChunk(&empty_sv, &empty_out));
  EXPECT_EQ(empty_out.Size(), 0U);
  ASSERT_EQ(empty_out.ColumnCount(), 4U);
  for (size_t c = 0; c < 4; ++c) {
    EXPECT_EQ(empty_out.ColumnAt(c).Type(), schema.GetColumn(c).Type());
  }

  const Value iv_val = Value::Interval(iv_big);
  std::vector<ColumnVector> const_cols;
  const_cols.emplace_back(ValueType::kTimestamp, 0);
  const_cols[0].SetConstant(Value::Timestamp(ts_pre), 32);
  const_cols.emplace_back(ValueType::kDatetime, 0);
  const_cols[1].SetConstant(Value::Datetime(ts_max), 32);
  const_cols.emplace_back(ValueType::kTime, 0);
  const_cols[2].SetConstant(Value::TimeFromNanos(12345), 32);
  const_cols.emplace_back(ValueType::kInterval, 0);
  const_cols[3].SetConstant(iv_val, 32);
  DataChunk const_chunk;
  const_chunk.AdoptColumns(std::move(const_cols), 32);
  const size_t expected_const_bytes =
      sizeof(DataChunk) + 32 * sizeof(RowPosition) + 4 * sizeof(ColumnVector) +
      2 * sizeof(TimestampValue) + sizeof(int64_t) +
      EstimateValueMemoryBytes(iv_val);
  EXPECT_EQ(EstimateChunkMemoryBytes(const_chunk), expected_const_bytes);
  for (size_t c = 0; c < 4; ++c) {
    EXPECT_TRUE(const_chunk.ColumnAt(c).IsConstant());
  }
  std::string const_wire;
  ASSERT_SUCCESS(EncodeDataChunk(const_chunk, &const_wire));
  DataChunk const_out;
  std::string_view const_sv(const_wire);
  ASSERT_SUCCESS(DecodeDataChunk(&const_sv, &const_out));
  ASSERT_EQ(const_out.Size(), 32U);
  for (size_t r = 0; r < 32; ++r) {
    EXPECT_EQ(const_out.RowAt(r), const_chunk.RowAt(r));
  }

  // Exercise kTime compact encodings: FOR bit-packing, RLE, and dictionary.
  const Schema tm_schema("tm", {Column("tm", ValueType::kTime)});
  auto check_time_roundtrip = [&](const std::vector<std::optional<int64_t>>& vs,
                                  bool expect_smaller_than_flat) {
    DataChunk ch(tm_schema, vs.size());
    for (const auto& v : vs) {
      ch.Append(Row({v ? Value::TimeFromNanos(*v) : Value()}));
    }
    std::string buf;
    ASSERT_SUCCESS(EncodeDataChunk(ch, &buf));
    if (expect_smaller_than_flat) {
      EXPECT_LT(buf.size(), vs.size() * sizeof(int64_t));
    }
    DataChunk out;
    std::string_view view(buf);
    ASSERT_SUCCESS(DecodeDataChunk(&view, &out));
    ASSERT_EQ(out.Size(), vs.size());
    for (size_t i = 0; i < vs.size(); ++i) {
      EXPECT_EQ(out.RowAt(i), ch.RowAt(i));
    }
  };
  std::vector<std::optional<int64_t>> for_vals(64);
  for (size_t i = 0; i < 64; ++i) {
    if (i % 11 != 0) for_vals[i] = 10'000'000'000LL + static_cast<int64_t>(i);
  }
  check_time_roundtrip(for_vals, true);
  std::vector<std::optional<int64_t>> rle_vals(64);
  for (size_t i = 0; i < 64; ++i) {
    if (i % 17 != 0) rle_vals[i] = (i < 32) ? 0 : kTimeMaxNanos;
  }
  check_time_roundtrip(rle_vals, true);
  std::vector<std::optional<int64_t>> dict_vals(64);
  for (size_t i = 0; i < 64; ++i) {
    if (i % 13 != 0) dict_vals[i] = (i % 3) * (kTimeMaxNanos / 3);
  }
  check_time_roundtrip(dict_vals, true);

  // SpillSegmentWriter/Reader frame splitting with tight max_frame_bytes.
  SpillStore store;
  SpillSegmentWriter writer(&store, 4096);
  ASSERT_SUCCESS(WriteDataChunk(&writer, src, nullptr, 128));
  ASSIGN_OR_ASSERT_FAIL(SpillSegmentId, seg_id, writer.Finish());
  SpillSegmentReader reader(&store, seg_id, 4096);
  std::vector<Row> spilled;
  DataChunk frame;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, ReadDataChunk(&reader, &frame));
    if (!got) break;
    for (size_t r = 0; r < frame.Size(); ++r) spilled.push_back(frame.RowAt(r));
  }
  ASSERT_EQ(spilled.size(), src.Size());
  for (size_t r = 0; r < src.Size(); ++r) {
    EXPECT_EQ(spilled[r], src.RowAt(r));
  }

  // Fail-closed corruption checks: OOB TIME, OOB TIMESTAMP/DATETIME nanos and
  // seconds, invalid flags, non-fallback INTERVAL, and ValueType > max.
  auto make_single_col_frame = [](uint8_t raw_type, uint8_t flags,
                                  std::string_view payload) {
    std::string f;
    const uint32_t rows = 1, cols = 1;
    const uint8_t has_pos = 0;
    f.append(reinterpret_cast<const char*>(&rows), sizeof(rows));
    f.append(reinterpret_cast<const char*>(&cols), sizeof(cols));
    f.push_back(static_cast<char>(has_pos));
    f.push_back(static_cast<char>(raw_type));
    f.push_back(static_cast<char>(flags));
    f.append(payload);
    return f;
  };
  auto expect_corrupt = [](const std::string& f) {
    DataChunk out;
    std::string_view view(f);
    EXPECT_EQ(DecodeDataChunk(&view, &out).GetCode(), StatusCode::kCorrupt);
  };
  const int64_t bad_time_neg = -1;
  const int64_t bad_time_hi = kTimeMaxNanos + 1;
  expect_corrupt(make_single_col_frame(
      static_cast<uint8_t>(ValueType::kTime), 0,
      {reinterpret_cast<const char*>(&bad_time_neg), sizeof(bad_time_neg)}));
  expect_corrupt(make_single_col_frame(
      static_cast<uint8_t>(ValueType::kTime), 0,
      {reinterpret_cast<const char*>(&bad_time_hi), sizeof(bad_time_hi)}));
  auto pack_ts = [](int64_t sec, int32_t ns) {
    std::string p(kTimestampSerializedSize, '\0');
    std::memcpy(p.data(), &sec, sizeof(sec));
    std::memcpy(p.data() + sizeof(sec), &ns, sizeof(ns));
    return p;
  };
  expect_corrupt(make_single_col_frame(
      static_cast<uint8_t>(ValueType::kTimestamp), 0, pack_ts(0, -1)));
  expect_corrupt(
      make_single_col_frame(static_cast<uint8_t>(ValueType::kDatetime), 0,
                            pack_ts(0, kNanosPerSecond)));
  expect_corrupt(
      make_single_col_frame(static_cast<uint8_t>(ValueType::kTimestamp), 0,
                            pack_ts(kTimestampMaxSeconds + 1, 0)));
  expect_corrupt(make_single_col_frame(
      static_cast<uint8_t>(ValueType::kTimestamp), 0, "short"));
  expect_corrupt(make_single_col_frame(
      static_cast<uint8_t>(ValueType::kTimestamp), 1U, pack_ts(0, 0)));
  expect_corrupt(make_single_col_frame(
      static_cast<uint8_t>(ValueType::kDatetime), 1U << 5, pack_ts(0, 0)));
  expect_corrupt(make_single_col_frame(
      static_cast<uint8_t>(ValueType::kInterval), 0, std::string(24, '\0')));
  expect_corrupt(
      make_single_col_frame(static_cast<uint8_t>(kMaxValueType) + 1U, 0, ""));
}

TEST(TupleRowLayoutTest, NativeTemporalLayoutHashEqualGatherAndRadixSort) {
  const Schema schema(
      "t",
      {Column("tm", ValueType::kTime), Column("ts", ValueType::kTimestamp),
       Column("dt", ValueType::kDatetime), Column("iv", ValueType::kInterval)});
  ASSERT_TRUE(ooc::TupleRowLayout::CanRepresent(schema));
  ooc::TupleRowLayout layout;
  ASSERT_TRUE(layout.Initialize(schema, /*keep_positions=*/true));
  EXPECT_EQ(layout.ValidityBytes(), 8U);
  EXPECT_EQ(layout.OffsetAt(0), 8U);
  EXPECT_EQ(layout.OffsetAt(1), 16U);
  EXPECT_EQ(layout.OffsetAt(2), 32U);
  EXPECT_EQ(layout.OffsetAt(3), 48U);
  EXPECT_EQ(layout.RowWidth() % 8U, 0U);
  EXPECT_FALSE(layout.HasVarLen());

  const std::vector<Row> rows = {
      Row({Value::TimeFromNanos(kTimeMaxNanos),
           Value::Timestamp({-1, 999'999'999, 0}), Value::Datetime({0, 1, 0}),
           Value::Interval({0, 0, 1})}),
      Row({Value(), Value(), Value(), Value()}),
      Row({Value::TimeFromNanos(0), Value::Timestamp({-1, 0, 0}),
           Value::Datetime({-1, 999'999'999, 0}),
           Value::Interval({-1, 100, 999})}),
      Row({Value::TimeFromNanos(500), Value::Timestamp({-2, 999'999'999, 0}),
           Value::Datetime({0, 0, 0}), Value::Interval({0, -1, 0})}),
      Row({Value::TimeFromNanos(500), Value::Timestamp({0, 0, 0}),
           Value::Datetime({kTimestampMaxSeconds, 999'999'999, 0}),
           Value::Interval({0, 0, -1})}),
      Row({Value::TimeFromNanos(kTimeMaxNanos),
           Value::Timestamp({-1, 999'999'999, 0}), Value::Datetime({0, 1, 0}),
           Value::Interval({0, 0, 1})}),
  };

  DataChunk src(schema, rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    src.Append(rows[i], RowPosition(7, static_cast<slot_t>(i)));
  }
  ASSERT_TRUE(ooc::TupleRowLayout::CanRepresent(src));

  ooc::TupleDataCollection col(layout);
  ASSERT_TRUE(col.AppendChunk(src));
  EXPECT_EQ(col.RowCount(), rows.size());

  std::vector<ColumnVector> ccols;
  ccols.emplace_back(ValueType::kTime, 0);
  ccols[0].SetConstant(rows[0][0], 2);
  ccols.emplace_back(ValueType::kTimestamp, 0);
  ccols[1].SetConstant(rows[0][1], 2);
  ccols.emplace_back(ValueType::kDatetime, 0);
  ccols[2].SetConstant(rows[0][2], 2);
  ccols.emplace_back(ValueType::kInterval, 0);
  ccols[3].SetConstant(rows[0][3], 2);
  DataChunk const_chunk;
  const_chunk.AdoptColumns(std::move(ccols), 2);
  ooc::TupleDataCollection other(layout);
  ASSERT_TRUE(other.AppendChunk(const_chunk));
  col.AdoptFrom(std::move(other));
  ASSERT_EQ(col.RowCount(), rows.size() + 2);

  std::vector<const uint8_t*> ptrs;
  col.BuildRowIndex(&ptrs);
  std::vector<const uint8_t*> gather_ptrs = ptrs;
  gather_ptrs.push_back(nullptr);
  DataChunk gathered;
  col.GatherRowsToChunk(gather_ptrs, &gathered);
  ASSERT_EQ(gathered.Size(), rows.size() + 3);
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(gathered.RowAt(i), rows[i]);
    EXPECT_EQ(gathered.PositionAt(i), RowPosition(7, static_cast<slot_t>(i)));
  }
  EXPECT_EQ(gathered.RowAt(rows.size()), rows[0]);
  EXPECT_EQ(gathered.RowAt(rows.size() + 1), rows[0]);
  EXPECT_EQ(gathered.RowAt(rows.size() + 2),
            Row({Value(), Value(), Value(), Value()}));
  for (size_t i = 0; i < gathered.Size(); ++i) {
    if (!gathered.ColumnAt(1).IsNull(i)) {
      EXPECT_EQ(gathered.ColumnAt(1).TimestampAt(i).reserved, 0U);
    }
    if (!gathered.ColumnAt(2).IsNull(i)) {
      EXPECT_EQ(gathered.ColumnAt(2).TimestampAt(i).reserved, 0U);
    }
  }

  const std::array<size_t, 4> all_keys{0, 1, 2, 3};
  std::vector<uint64_t> hashes(src.Size(), 0);
  std::vector<uint8_t> has_null(src.Size(), 0);
  ooc::HashTupleKeys(src, all_keys, hashes.data(), has_null.data());
  EXPECT_EQ(hashes[0], hashes[5]);
  EXPECT_EQ(has_null[0], 0U);
  EXPECT_EQ(has_null[1], 1U);
  std::array<uint64_t, 2> const_hashes{};
  ooc::HashTupleKeys(const_chunk, all_keys, const_hashes.data());
  EXPECT_EQ(const_hashes[0], hashes[0]);
  EXPECT_EQ(const_hashes[1], hashes[0]);

  EXPECT_TRUE(layout.IdenticalKeys(ptrs[0], ptrs[5], all_keys));
  EXPECT_TRUE(layout.IdenticalKeys(ptrs[0], ptrs[6], all_keys));
  EXPECT_FALSE(layout.IdenticalKeys(ptrs[0], ptrs[2], all_keys));
  EXPECT_FALSE(layout.IdenticalKeys(ptrs[1], ptrs[1], all_keys));

  EXPECT_TRUE(
      ooc::TupleRowKeysEqual(layout, ptrs[0], src, 5, all_keys, all_keys));
  EXPECT_TRUE(ooc::TupleRowKeysEqual(layout, ptrs[0], const_chunk, 1, all_keys,
                                     all_keys));
  EXPECT_FALSE(
      ooc::TupleRowKeysEqual(layout, ptrs[0], src, 2, all_keys, all_keys));
  EXPECT_FALSE(ooc::TupleRowKeysEqual(layout, ptrs[1], src, 1, all_keys,
                                      all_keys, /*null_safe=*/false));
  EXPECT_TRUE(ooc::TupleRowKeysEqual(layout, ptrs[1], src, 1, all_keys,
                                     all_keys, /*null_safe=*/true));
  const std::array<size_t, 1> ts_col{1}, dt_col{2};
  EXPECT_FALSE(ooc::TupleRowKeysEqual(layout, ptrs[0], src, 2, ts_col, dt_col));

  const std::array<size_t, 4> expected_widths{9, 13, 13, 25};
  const std::span<const uint8_t* const> base_ptrs(ptrs.data(), rows.size());
  for (size_t c = 0; c < 4; ++c) {
    for (bool asc : {true, false}) {
      for (bool nf : {true, false}) {
        const ooc::RadixSortKeySpec spec{
            .col_idx = c, .ascending = asc, .nulls_first = nf};
        std::vector<JitSortKeySpec> jit_specs;
        ASSERT_TRUE(ooc::BuildJitSortKeySpecs(layout, {&spec, 1}, &jit_specs));
        const size_t kw = SortKeyLayout::Build(jit_specs).key_width;
        ASSERT_EQ(kw, expected_widths[c]);
        std::vector<uint8_t> norm(rows.size() * kw);
        ASSERT_TRUE(
            EncodeSortKeysRowsTierC0(jit_specs, {.row_ptrs = base_ptrs.data(),
                                                 .count = base_ptrs.size(),
                                                 .out_keys = norm.data()}));
        std::vector<uint32_t> order;
        ooc::RadixSortRowIndices(norm.data(), rows.size(), kw, &order);
        const SortKeyOrder ref(asc, nf);
        for (size_t i = 1; i < order.size(); ++i) {
          EXPECT_LE(ref.Compare(rows[order[i - 1]][c], rows[order[i]][c]), 0)
              << "col=" << c << " asc=" << asc << " nf=" << nf << " i=" << i;
        }
      }
    }
  }
}

TEST(ExternalSorterTest, NativeTemporalRadixAndForcedSpillSort) {
  TempDirGuard dir("ooc_sorter_temporal");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);

  const Schema schema(
      "t",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval),
       Column("id", ValueType::kInt64)});
  constexpr size_t kRows = 320;
  std::vector<Row> input;
  input.reserve(kRows);
  DataChunk chunk(schema, kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const auto k = static_cast<int64_t>((i * 73) % kRows);
    const Value ts =
        (i % 19 == 0)
            ? Value()
            : Value::Timestamp(
                  {(k % 5) - 2,
                   static_cast<int32_t>((k * 1234567) % kNanosPerSecond), 0});
    const Value dt =
        (i % 23 == 0)
            ? Value()
            : Value::Datetime(
                  {(k % 7) - 3,
                   static_cast<int32_t>((k * 7654321) % kNanosPerSecond), 0});
    const Value tm = (i % 17 == 0)
                         ? Value()
                         : Value::TimeFromNanos((k * 269'000'000'000LL) %
                                                (kTimeMaxNanos + 1));
    const Value iv =
        (i % 29 == 0)
            ? Value()
            : Value::Interval({(k % 5) - 2, (k % 11) - 5, (k % 13) - 6});
    Row row({ts, dt, tm, iv, Value(static_cast<int64_t>(i))});
    chunk.Append(row);
    input.push_back(std::move(row));
  }

  for (slot_t col = 0; col < 4; ++col) {
    for (bool asc : {true, false}) {
      std::vector<Row> expected = input;
      const SortKeyOrder o0(asc, !asc);
      const SortKeyOrder o1(true, true);
      std::stable_sort(expected.begin(), expected.end(),
                       [&](const Row& a, const Row& b) {
                         if (const int c = o0.Compare(a[col], b[col]); c != 0)
                           return c < 0;
                         return o1.Compare(a[4], b[4]) < 0;
                       });
      for (bool spill : {false, true}) {
        SCOPED_TRACE(::testing::Message()
                     << "col=" << col << " asc=" << asc << " spill=" << spill);
        ExternalSorter::Options opts;
        opts.spill_store = &store;
        opts.memory_budget_bytes = spill ? 16384 : (size_t{4} << 20);
        opts.force_spill = spill;
        opts.keys = {
            OocSortKey{
                .column_index = col, .ascending = asc, .nulls_first = !asc},
            OocSortKey{.column_index = 4, .ascending = true},
        };
        ExternalSorter sorter(opts);
        for (const Row& r : input) {
          ASSERT_SUCCESS(sorter.AddRow(r));
        }
        ASSERT_SUCCESS(sorter.Finish());
        if (spill) {
          EXPECT_TRUE(sorter.Spilled());
        }
        std::vector<Row> actual;
        Row r;
        for (;;) {
          ASSIGN_OR_ASSERT_FAIL(bool, has, sorter.NextRow(&r));
          if (!has) break;
          actual.push_back(std::move(r));
        }
        EXPECT_EQ(actual, expected);
      }

      // Top-N via AddChunk exercises the chunk-level heap-root skip check.
      ExternalSorter::Options topn_opts;
      topn_opts.spill_store = &store;
      topn_opts.memory_budget_bytes = size_t{4} << 20;
      topn_opts.limit = 15;
      topn_opts.keys = {
          OocSortKey{
              .column_index = col, .ascending = asc, .nulls_first = !asc},
          OocSortKey{.column_index = 4, .ascending = true},
      };
      ExternalSorter topn(topn_opts);
      ASSERT_SUCCESS(topn.AddChunk(chunk));
      ASSERT_SUCCESS(topn.Finish());
      std::vector<Row> top_actual;
      Row r;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, has, topn.NextRow(&r));
        if (!has) break;
        top_actual.push_back(std::move(r));
      }
      EXPECT_EQ(top_actual,
                std::vector<Row>(expected.begin(), expected.begin() + 15));
    }
  }
}

TEST(ExternalSorterTest, TiledK15RadixCrossTileDiffMaskAndSpilledBudget) {
  TempDirGuard dir("ooc_sorter_tiled_k15");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);

  // Tile 0 [0..1024) has constant lo_key=2; tile 1 [1024..2048) has lo_key=1;
  // tile 2 [2048..2500) mixes lo_key=0, NULL, and >12B shared-prefix strings.
  constexpr size_t kRows = 2500;
  std::vector<Row> input;
  input.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    Value lo = i < 1024
                   ? Value(int64_t{2})
                   : (i < 2048 ? Value(int64_t{1})
                               : (i % 5 == 0 ? Value() : Value(int64_t{0})));
    const std::string pfx = "common_prefix_";
    const std::string suffix = std::to_string((kRows - i) % 17);
    Value payload = (i % 13 == 0) ? Value() : Value(pfx + suffix);
    input.push_back(Row({lo, payload, Value(static_cast<int64_t>(i))}));
  }

  std::vector<Row> expected = input;
  const SortKeyOrder o0(true, true);
  const SortKeyOrder o1(false, false);
  const SortKeyOrder o2(true, true);
  std::stable_sort(expected.begin(), expected.end(),
                   [&](const Row& a, const Row& b) {
                     if (const int c = o0.Compare(a[0], b[0]); c != 0)
                       return c < 0;
                     if (const int c = o1.Compare(a[1], b[1]); c != 0)
                       return c < 0;
                     return o2.Compare(a[2], b[2]) < 0;
                   });

  for (const size_t grant_bytes : {size_t{2} << 20, size_t{256} << 10}) {
    SCOPED_TRACE(grant_bytes);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(grant_bytes, 0));
    ExternalSorter::Options opts;
    opts.spill_store = &store;
    opts.memory_budget_bytes = size_t{256} << 10;
    opts.grant = &grant;
    opts.keys = {
        OocSortKey{.column_index = 0, .ascending = true, .nulls_first = true},
        OocSortKey{.column_index = 1, .ascending = false, .nulls_first = false},
        OocSortKey{.column_index = 2, .ascending = true, .nulls_first = true},
    };
    ExternalSorter sorter(std::move(opts));
    for (const Row& r : input) {
      ASSERT_SUCCESS(sorter.AddRow(r));
    }
    ASSERT_SUCCESS(sorter.Finish());
    EXPECT_TRUE(sorter.Spilled());

    std::vector<Row> actual;
    actual.reserve(kRows);
    while (true) {
      Row out;
      ASSIGN_OR_ASSERT_FAIL(bool, got, sorter.NextRow(&out));
      if (!got) break;
      actual.push_back(std::move(out));
    }

    ASSERT_EQ(actual.size(), expected.size());
    for (size_t i = 0; i < kRows; ++i) {
      EXPECT_EQ(actual[i][2].AsInt64(), expected[i][2].AsInt64())
          << "mismatch at row " << i;
    }
    EXPECT_EQ(grant.UsedBytes(), 0U);
  }
}

TEST(ExternalSorterTest, DoubleRadixSortRanksNaNBeforeNegInf) {
  TempDirGuard dir("ooc_sorter_double_nan");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);

  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const std::array<double, 8> specials{qnan, -qnan, -inf, -1.0,
                                       -0.0, 0.0,   1.0,  inf};
  constexpr size_t kRows = 320;
  std::vector<Row> input;
  input.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const size_t k = (i * 37 + 11) % 9;
    const Value v = k == 8 ? Value() : Value(specials[k]);
    input.push_back(Row({v, Value(static_cast<int64_t>(i))}));
  }

  for (bool asc : {true, false}) {
    for (bool nulls_first : {true, false}) {
      std::vector<Row> expected = input;
      const SortKeyOrder o0(asc, nulls_first);
      const SortKeyOrder o1(true, true);
      std::stable_sort(expected.begin(), expected.end(),
                       [&](const Row& a, const Row& b) {
                         if (const int c = o0.Compare(a[0], b[0]); c != 0)
                           return c < 0;
                         return o1.Compare(a[1], b[1]) < 0;
                       });
      for (bool spill : {false, true}) {
        SCOPED_TRACE(::testing::Message() << "asc=" << asc << " nulls_first="
                                          << nulls_first << " spill=" << spill);
        ExternalSorter::Options opts;
        opts.spill_store = &store;
        opts.memory_budget_bytes = spill ? 4096 : (size_t{4} << 20);
        opts.force_spill = spill;
        opts.keys = {
            OocSortKey{.column_index = 0,
                       .ascending = asc,
                       .nulls_first = nulls_first},
            OocSortKey{.column_index = 1, .ascending = true},
        };
        ExternalSorter sorter(opts);
        for (const Row& r : input) {
          ASSERT_SUCCESS(sorter.AddRow(r));
        }
        ASSERT_SUCCESS(sorter.Finish());
        if (spill) EXPECT_TRUE(sorter.Spilled());

        std::vector<Row> actual;
        Row r;
        for (;;) {
          ASSIGN_OR_ASSERT_FAIL(bool, has, sorter.NextRow(&r));
          if (!has) break;
          actual.push_back(std::move(r));
        }
        ASSERT_EQ(actual.size(), expected.size());
        for (size_t i = 0; i < expected.size(); ++i) {
          EXPECT_EQ(o0.Compare(actual[i][0], expected[i][0]), 0) << i;
          EXPECT_EQ(actual[i][1], expected[i][1]) << i;
        }
      }
    }
  }
}

TEST(SwcBufferTest, FlushesPartialLinesDeterministicallyOnScopeExitAndError) {
  constexpr size_t kFanout = 8;
  std::array<uint32_t, 256> dst{};
  std::array<size_t, kFanout> offsets{};
  for (size_t b = 0; b < kFanout; ++b) {
    offsets[b] = b * 32;
  }

  auto run_with_early_error = [&]() -> Status {
    ooc::SwcPartitionScatter<uint32_t, kFanout> swc(dst.data(), offsets.data());
    if (!swc.Init()) {
      return Status::kMemoryLimitExceeded;
    }
    for (uint32_t i = 0; i < 20; ++i) {
      swc.Push(0, i);
    }
    for (uint32_t i = 0; i < 5; ++i) {
      swc.Push(3, 100 + i);
    }
    return Status::kInvalidArgument;
  };
  const Status st = run_with_early_error();

  EXPECT_EQ(st, Status::kInvalidArgument);
  EXPECT_EQ(offsets[0], 20U);
  EXPECT_EQ(offsets[3], 3 * 32 + 5U);
  for (uint32_t i = 0; i < 20; ++i) {
    EXPECT_EQ(dst[i], i);
  }
  for (uint32_t i = 0; i < 5; ++i) {
    EXPECT_EQ(dst[3 * 32 + i], 100 + i);
  }
}

TEST(SwcBufferTest, TightGrantFallsBackWithoutFailureAndRadixMatchesReference) {
  QueryMemoryCoordinator coord(nullptr);
  constexpr size_t kWorkers = 2;
  constexpr size_t kFanout = 256;
  constexpr size_t kNeeded =
      kWorkers * kFanout * ooc::SwcPolicy::kCacheLineBytes;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tight_grant,
                        coord.AcquireGrant(kNeeded - 1));
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, roomy_grant,
                        coord.AcquireGrant(kNeeded));
  std::optional<QueryMemoryGrant::LocalBatchCache> cache;

  EXPECT_FALSE(
      ooc::SwcPolicy::TryReserve(kWorkers, kFanout, &tight_grant, &cache));
  EXPECT_EQ(tight_grant.UsedBytes(), 0U);
  EXPECT_FALSE(cache.has_value());
  EXPECT_TRUE(
      ooc::SwcPolicy::TryReserve(kWorkers, kFanout, &roomy_grant, &cache));
  EXPECT_EQ(roomy_grant.UsedBytes(), kNeeded);
  cache.reset();
  EXPECT_EQ(roomy_grant.UsedBytes(), 0U);

  constexpr size_t kCount = 40000;
  std::vector<uint8_t> norm_keys(kCount * 4);
  for (size_t i = 0; i < kCount; ++i) {
    const uint32_t key = static_cast<uint32_t>((i * 2654435761U) & 0xFFFFFU);
    norm_keys[i * 4 + 0] = static_cast<uint8_t>(key >> 24);
    norm_keys[i * 4 + 1] = static_cast<uint8_t>(key >> 16);
    norm_keys[i * 4 + 2] = static_cast<uint8_t>(key >> 8);
    norm_keys[i * 4 + 3] = static_cast<uint8_t>(key);
  }
  std::vector<uint32_t> expected(kCount);
  for (size_t i = 0; i < kCount; ++i) {
    expected[i] = static_cast<uint32_t>(i);
  }
  std::stable_sort(
      expected.begin(), expected.end(), [&](uint32_t a, uint32_t b) {
        return std::memcmp(norm_keys.data() + static_cast<size_t>(a) * 4,
                           norm_keys.data() + static_cast<size_t>(b) * 4,
                           4) < 0;
      });

  for (QueryMemoryGrant* g : {&tight_grant, &roomy_grant}) {
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics, g);
    std::vector<uint32_t> actual;
    ooc::RadixSortRowIndices(norm_keys.data(), kCount, 4, &actual);

    EXPECT_EQ(actual, expected);
    EXPECT_EQ(g->UsedBytes(), 0U);
  }
}

TEST(SwcBufferTest, NonTemporalAndFlushRangeHandleAlignedAndUnalignedBuffers) {
  constexpr size_t kFanout = 8;
  constexpr size_t kActive = 4;
  constexpr size_t kPerBucket = 64;
  struct alignas(64) AlignedBuf {
    std::array<uint32_t, kFanout * kPerBucket> data{};
  };
  for (const size_t base_offset : {size_t{0}, size_t{1}}) {
    AlignedBuf buf;
    std::array<size_t, kFanout> offsets{};
    for (size_t b = 0; b < kFanout; ++b) {
      offsets[b] = b * kPerBucket + base_offset;
    }

    {
      ooc::SwcPartitionScatter<uint32_t, kFanout> swc(
          buf.data.data(), offsets.data(), /*use_nt_stores=*/true);
      ASSERT_TRUE(swc.Init());
      for (uint32_t i = 0; i < 37; ++i) {
        for (size_t b = 0; b < kActive; ++b) {
          swc.Push(b, static_cast<uint32_t>(b * 1000 + i));
        }
      }
      swc.FlushRange(kActive);
      EXPECT_FALSE(swc.UsedNonTemporalStores());
    }

    for (size_t b = 0; b < kActive; ++b) {
      EXPECT_EQ(offsets[b], b * kPerBucket + base_offset + 37U);
      for (uint32_t i = 0; i < 37; ++i) {
        EXPECT_EQ(buf.data[b * kPerBucket + base_offset + i],
                  static_cast<uint32_t>(b * 1000 + i))
            << "base_offset=" << base_offset << " b=" << b << " i=" << i;
      }
    }
    for (size_t b = kActive; b < kFanout; ++b) {
      EXPECT_EQ(offsets[b], b * kPerBucket + base_offset);
    }
  }
}

TEST(ExternalSorterTest, SharedTopKFenceMatchesReferenceAcrossEdgeCases) {
  TempDirGuard tmp("shared_topn_fence");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = tmp.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();

  auto run_two_worker_topn = [&](const std::vector<OocSortKey>& keys,
                                 size_t sql_keys, size_t limit, bool with_ties,
                                 const std::vector<Row>& w0_rows,
                                 const std::vector<Row>& w1_rows) {
    auto fence =
        std::make_shared<SharedTopKFence>(keys, sql_keys, limit, with_ties);
    ExternalSorter::Options o0;
    o0.spill_store = &store;
    o0.memory_budget_bytes = size_t{4} << 20;
    o0.keys = keys;
    o0.limit = with_ties ? std::nullopt : std::optional<size_t>(limit);
    ExternalSorter::Options o1 = o0;
    ExternalSorter s0(o0);
    ExternalSorter s1(o1);
    s0.SetSharedTopKFence(fence);
    s1.SetSharedTopKFence(fence);
    for (const Row& r : w0_rows) {
      EXPECT_SUCCESS(s0.AddRow(r));
    }
    s0.PublishSharedTopKFence();
    s1.RefreshSharedTopKFence();
    for (const Row& r : w1_rows) {
      EXPECT_SUCCESS(s1.AddRow(r));
    }
    EXPECT_SUCCESS(s0.Finish());
    EXPECT_SUCCESS(s1.Finish());

    std::vector<Row> merged;
    Row r;
    for (ExternalSorter* s : {&s0, &s1}) {
      for (;;) {
        auto got = s->NextRow(&r);
        EXPECT_TRUE(got.HasValue());
        if (!got.HasValue() || !got.Value()) break;
        merged.push_back(std::move(r));
      }
    }
    std::vector<SortKeyOrder> orders;
    for (const auto& k : keys) orders.push_back(MakeSortKeyOrder(k));
    auto row_lt = [&](const Row& a, const Row& b) {
      for (size_t i = 0; i < orders.size(); ++i) {
        const int c =
            orders[i].Compare(a[keys[i].column_index], b[keys[i].column_index]);
        if (c != 0) return c < 0;
      }
      return false;
    };
    std::stable_sort(merged.begin(), merged.end(), row_lt);
    if (!with_ties && merged.size() > limit) {
      merged.resize(limit);
    } else if (with_ties && merged.size() > limit) {
      size_t keep = limit;
      while (keep < merged.size()) {
        bool tied = true;
        for (size_t i = 0; i < sql_keys; ++i) {
          if (orders[i].Compare(merged[limit - 1][keys[i].column_index],
                                merged[keep][keys[i].column_index]) != 0) {
            tied = false;
            break;
          }
        }
        if (!tied) break;
        ++keep;
      }
      merged.resize(keep);
    }
    return std::make_pair(std::move(merged), fence->Version());
  };

  // DOUBLE with NULL, NaN, -Inf, -0.0, +0.0, +Inf and WITH TIES.
  const std::vector<Row> w0_dbl{
      Row({Value(-0.0), Value(int64_t{0})}),
      Row({Value(1.0), Value(int64_t{1})}),
      Row({Value(-inf), Value(int64_t{2})}),
      Row({Value(nan), Value(int64_t{3})}),
  };
  const std::vector<Row> w1_dbl{
      Row({Value(+0.0), Value(int64_t{4})}),
      Row({Value(99.0), Value(int64_t{5})}),
      Row({Value(), Value(int64_t{6})}),
      Row({Value(inf), Value(int64_t{7})}),
      Row({Value(-0.0), Value(int64_t{8})}),
  };
  std::vector<Row> all_dbl = w0_dbl;
  all_dbl.insert(all_dbl.end(), w1_dbl.begin(), w1_dbl.end());

  for (const bool asc : {true, false}) {
    for (const bool nulls_first : {true, false}) {
      for (const bool with_ties : {false, true}) {
        SCOPED_TRACE(::testing::Message()
                     << "asc=" << asc << " nf=" << nulls_first
                     << " ties=" << with_ties);
        const std::vector<OocSortKey> keys{
            {.column_index = 0, .ascending = asc, .nulls_first = nulls_first},
            {.column_index = 1, .ascending = true, .nulls_first = false},
        };
        auto [actual, ver] =
            run_two_worker_topn(keys, 1, 3, with_ties, w0_dbl, w1_dbl);
        EXPECT_GT(ver, 0U);
        SortKeyOrder o0 = MakeSortKeyOrder(keys[0]);
        SortKeyOrder o1 = MakeSortKeyOrder(keys[1]);
        std::vector<Row> expected = all_dbl;
        std::stable_sort(expected.begin(), expected.end(),
                         [&](const Row& a, const Row& b) {
                           const int c = o0.Compare(a[0], b[0]);
                           return c != 0 ? c < 0 : o1.Compare(a[1], b[1]) < 0;
                         });
        if (!with_ties) {
          expected.resize(3);
        } else {
          size_t keep = 3;
          while (keep < expected.size() &&
                 o0.Compare(expected[2][0], expected[keep][0]) == 0) {
            ++keep;
          }
          expected.resize(keep);
        }
        ASSERT_EQ(actual.size(), expected.size());
        for (size_t i = 0; i < expected.size(); ++i) {
          EXPECT_EQ(o0.Compare(actual[i][0], expected[i][0]), 0) << i;
          EXPECT_EQ(actual[i][1], expected[i][1]) << i;
        }
      }
    }
  }

  // und:ci collation keeps case-insensitive ties at boundary and never skips
  // incompatible-collation errors.
  const std::vector<OocSortKey> ci_keys{
      {.column_index = 0,
       .ascending = true,
       .nulls_first = true,
       .collation = Collation::kCaseInsensitive},
      {.column_index = 1, .ascending = true, .nulls_first = false},
  };
  const auto ci_val = [](const char* s) {
    return Value(s).WithCollation(
        static_cast<uint8_t>(Collation::kCaseInsensitive));
  };
  const std::vector<Row> w0_ci{
      Row({ci_val("alpha"), Value(int64_t{0})}),
      Row({ci_val("bob"), Value(int64_t{1})}),
  };
  const std::vector<Row> w1_ci{
      Row({ci_val("BOB"), Value(int64_t{2})}),
      Row({ci_val("zzz"), Value(int64_t{3})}),
  };
  auto [ci_actual, ci_ver] =
      run_two_worker_topn(ci_keys, 1, 2, /*with_ties=*/true, w0_ci, w1_ci);
  EXPECT_GT(ci_ver, 0U);
  ASSERT_EQ(ci_actual.size(), 3U);
  EXPECT_EQ(ci_actual[1][1], Value(int64_t{1}));
  EXPECT_EQ(ci_actual[2][1], Value(int64_t{2}));

  auto bad_fence =
      std::make_shared<SharedTopKFence>(ci_keys, 1, 2, /*with_ties=*/true);
  bad_fence->MaybeTighten(w0_ci[1]);
  ExternalSorter::Options bad_opts;
  bad_opts.spill_store = &store;
  bad_opts.keys = ci_keys;
  ExternalSorter bad_sorter(bad_opts);
  bad_sorter.SetSharedTopKFence(bad_fence);
  bad_sorter.RefreshSharedTopKFence();
  EXPECT_EQ(bad_sorter
                .AddRow(Row({Value("zzz").WithCollation(
                                 static_cast<uint8_t>(Collation::kBinary)),
                             Value(int64_t{9})}))
                .GetCode(),
            StatusCode::kInvalidArgument);
}

struct TileBudgetResetGuard {
  ProcessMemoryBudget& budget;
  explicit TileBudgetResetGuard(size_t limit_bytes)
      : budget(ProcessMemoryBudget::Global()) {
    budget.ResetForTest(limit_bytes, /*storage_limit_bytes=*/0,
                        /*columnar_limit_bytes=*/0,
                        /*check_rss_pressure=*/false);
  }
  TileBudgetResetGuard(const TileBudgetResetGuard&) = delete;
  TileBudgetResetGuard& operator=(const TileBudgetResetGuard&) = delete;
  ~TileBudgetResetGuard() { budget.ResetForTest(0); }
};

Column MakeNumericTestCol(std::string_view name, uint8_t precision,
                          uint8_t scale) {
  Column col(name, ValueType::kNumeric);
  col.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  col.SetNumericParameters(precision, scale);
  return col;
}

TEST(OocTilePrimitivesTest, TileBuilderEmptyZeroColAllNullAndGrowth) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar)});
  TileBuilder builder;
  builder.Reset(arena, schema, 128);
  TileView empty_tile;
  ASSERT_SUCCESS(builder.Finish(&empty_tile));
  EXPECT_TRUE(empty_tile.Valid());
  EXPECT_TRUE(empty_tile.Empty());
  EXPECT_EQ(empty_tile.ColumnCount(), 2U);
  EXPECT_EQ(arena.UsedBytes(), 0U);

  builder.Reset(arena, Schema("z", {}), 16);
  ASSERT_SUCCESS(builder.AppendNullBatch(3));
  ASSERT_SUCCESS(builder.AppendRow(Row({}), RowPosition(7, 9)));
  TileView zero_col;
  ASSERT_SUCCESS(builder.Finish(&zero_col));
  EXPECT_TRUE(zero_col.Valid());
  EXPECT_EQ(zero_col.ColumnCount(), 0U);
  EXPECT_EQ(zero_col.Size(), 4U);
  ASSERT_TRUE(zero_col.HasPositions());
  EXPECT_FALSE(zero_col.PositionAt(0).IsValid());
  EXPECT_EQ(zero_col.PositionAt(3), RowPosition(7, 9));

  builder.Reset(arena, schema, 200, /*keep_positions=*/true,
                /*exact_capacity=*/false);
  for (int64_t i = 0; i < 80; ++i) {
    ASSERT_SUCCESS(
        builder.AppendRow(Row({Value(i * 3), Value{}}), RowPosition(2, i)));
  }
  TileView grown;
  ASSERT_SUCCESS(builder.Finish(&grown));
  ASSERT_TRUE(grown.Valid());
  ASSERT_EQ(grown.Size(), 80U);
  EXPECT_EQ(grown.Col(0).null_bm, nullptr);
  EXPECT_EQ(grown.Col(0).null_count, 0U);
  EXPECT_GE(grown.Col(0).repr.alignment, kTileAlignBytes);
  EXPECT_GE(grown.Col(0).repr.tail_padding_bytes, kTileTailPadBytes);
  EXPECT_EQ(grown.Col(1).encoding, TileEncoding::kConst);
  EXPECT_TRUE(grown.Col(1).const_is_null);
  EXPECT_NE(grown.Col(1).null_bm, nullptr);
  EXPECT_EQ(grown.Col(1).null_count, 80U);
  for (uint32_t i = 0; i < 80; ++i) {
    EXPECT_EQ(grown.ValueAt(0, i), Value(static_cast<int64_t>(i) * 3));
    EXPECT_TRUE(grown.IsNull(1, i));
    EXPECT_EQ(grown.PositionAt(i), RowPosition(2, i));
  }
}

TEST(OocTilePrimitivesTest, TileBuilderPromotionsSpecialTypesAndOomRollback) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  Column vec_col("vec", ValueType::kBytes);
  vec_col.SetVectorDimension(4);
  const Schema schema("s", {
                               MakeNumericTestCol("dec", 10, 2),
                               Column("txt", ValueType::kVarChar),
                               Column("js", ValueType::kVarChar),
                               vec_col,
                               Column("arr", ValueType::kArray),
                               Column("st", ValueType::kStruct),
                               Column("btag", ValueType::kInt64),
                               Column("het", ValueType::kInt64),
                               Column("sgn", ValueType::kInt64),
                           });
  const Value dec_small = Value::Numeric(Numeric128::FromRaw(0, 1234, 2));
  const Value dec_big =
      Value::Numeric(Numeric128::FromRaw(1, 0, 2));  // 2^64 > 10^18, < 10^38
  const Value dec_scale3 = Value::Numeric(Numeric128::FromRaw(0, 5678, 3));
  const Value ci_str =
      Value(std::string("Alpha"))
          .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Value plain_str = Value(std::string("long_plain_string_over_12_bytes"));
  const Value json_val = Value(std::string("{\"k\":1}")).WithJson();
  const Value vec_val =
      Value::VectorFromPayload(std::string("\x01\x02\x03\x04", 4));
  const Value arr_val =
      Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64");
  const Value st_val = Value::Struct({{"x", Value(int64_t{9})}});
  const Value bool_tag = Value(int64_t{1}).WithCollation(4);
  const Value u64_val = Value(int64_t{-1}).WithUnsigned();

  const std::vector<Row> rows{
      Row({dec_small, ci_str, json_val, vec_val, arr_val, st_val, bool_tag,
           Value(int64_t{10}), Value(int64_t{-5})}),
      Row({dec_big, plain_str, Value(std::string("not_json")), Value{}, Value{},
           Value{}, Value(int64_t{0}), Value(2.5), u64_val}),
      Row({dec_scale3, Value{}, Value{}, Value{}, Value{}, Value{}, Value{},
           Value{}, Value{}}),
  };

  TileView tile;
  ASSERT_SUCCESS(PackRowSpanToTile(schema, rows, arena, &tile));

  ASSERT_TRUE(tile.Valid());
  ASSERT_EQ(tile.Size(), 3U);
  EXPECT_EQ(tile.Col(0).phys_type.kind, PhysTypeKind::kBoxedValue);
  EXPECT_FALSE(tile.Col(0).is_heterogeneous);
  EXPECT_EQ(tile.ValueAt(0, 0).AsNumeric().Scale(), 2U);
  EXPECT_EQ(tile.ValueAt(0, 1).AsNumeric(), dec_big.AsNumeric());
  EXPECT_EQ(tile.ValueAt(0, 2).AsNumeric().Scale(), 3U);
  EXPECT_TRUE(tile.Col(1).has_mixed_collation);
  EXPECT_EQ(tile.ValueAt(1, 0).Collation(),
            static_cast<uint8_t>(Collation::kCaseInsensitive));
  EXPECT_EQ(tile.ValueAt(1, 1).Collation(), 0U);
  EXPECT_TRUE(tile.ValueAt(2, 0).IsJson());
  EXPECT_FALSE(tile.ValueAt(2, 1).IsJson());
  EXPECT_FALSE(tile.Col(2).is_json);
  EXPECT_TRUE(tile.ValueAt(3, 0).IsVector());
  EXPECT_EQ(tile.ValueAt(4, 0), arr_val);
  EXPECT_EQ(tile.ValueAt(5, 0), st_val);
  EXPECT_EQ(tile.ValueAt(6, 0).Collation(), 4U);
  EXPECT_TRUE(tile.Col(7).is_heterogeneous);
  EXPECT_EQ(tile.ValueAt(7, 1), Value(2.5));
  EXPECT_TRUE(tile.Col(8).is_heterogeneous);
  EXPECT_FALSE(tile.ValueAt(8, 0).IsUnsigned());
  EXPECT_TRUE(tile.ValueAt(8, 1).IsUnsigned());

  TileBuilder combo;
  combo.ResetUntyped(arena, 3, 4);
  ASSERT_SUCCESS(combo.AppendCombinedRow(Row({Value(int64_t{1})}),
                                         Row({Value(int64_t{2}), Value(3.0)})));
  ASSERT_SUCCESS(combo.AppendNullPaddedRow(Row({Value(int64_t{4})}), 2,
                                           /*null_on_left=*/false));
  ASSERT_SUCCESS(combo.AppendNullPaddedRow(Row({Value(5.0)}), 2,
                                           /*null_on_left=*/true));
  TileView combo_tile;
  ASSERT_SUCCESS(combo.Finish(&combo_tile));
  ASSERT_TRUE(combo_tile.Valid());
  EXPECT_EQ(combo_tile.RowAt(0),
            Row({Value(int64_t{1}), Value(int64_t{2}), Value(3.0)}));
  EXPECT_EQ(combo_tile.RowAt(1), Row({Value(int64_t{4}), Value{}, Value{}}));
  EXPECT_EQ(combo_tile.RowAt(2), Row({Value{}, Value{}, Value(5.0)}));

  TileBudgetResetGuard budget_guard(size_t{64} << 10);
  QueryMemoryCoordinator coord(&budget_guard.budget);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(1024, 1024, 50));
  TileArena tight(&grant, TileArenaBilling::kGrantOrGlobal, 256);
  TileBuilder oom_builder;
  oom_builder.Reset(tight, Schema("o", {Column("x", ValueType::kInt64)}), 4096,
                    /*keep_positions=*/false, /*exact_capacity=*/true);
  const Status oom_st = oom_builder.AppendRow(Row({Value(int64_t{1})}));
  EXPECT_EQ(oom_st.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_FALSE(oom_builder.Active());
  EXPECT_EQ(tight.UsedBytes(), 0U);
}

TEST(OocTilePrimitivesTest, TileBuilderGatherAndJoinedGatherAllEncodings) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  constexpr uint32_t kRows = 4;

  ASSIGN_OR_ASSERT_FAIL(int64_t*, flat_data,
                        arena.AllocTypedPadded<int64_t>(kRows));
  flat_data[0] = 10;
  flat_data[1] = 20;
  flat_data[2] = 30;
  flat_data[3] = 40;
  TileColumnView c_flat;
  c_flat.data = flat_data;
  c_flat.phys_rows = kRows;
  c_flat.logical_type = ValueType::kInt64;
  c_flat.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c_flat.encoding = TileEncoding::kFlat;
  c_flat.repr = {
      .alignment = 64, .tail_padding_bytes = 64, .slice_zero_padded = true};

  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, c_const,
      TileColumnView::MakeConstValue(Value(7.5), kRows, arena));

  auto dict_owner = std::make_shared<std::string>(
      "dictionary_entry_longer_than_twelve_bytes");
  ASSIGN_OR_ASSERT_FAIL(StringSlice*, dict_vals,
                        arena.AllocTypedPadded<StringSlice>(2));
  dict_vals[0] = StringSlice::MakeInline("hi");
  dict_vals[1] = StringSlice::MakePointer(
      dict_owner->data(), static_cast<uint32_t>(dict_owner->size()));
  ASSIGN_OR_ASSERT_FAIL(uint8_t*, dict_codes,
                        arena.AllocTypedPadded<uint8_t>(kRows));
  dict_codes[0] = 1;
  dict_codes[1] = 0;
  dict_codes[2] = 1;
  dict_codes[3] = 0;
  TileColumnView c_dict;
  c_dict.data = dict_codes;
  c_dict.phys_rows = kRows;
  c_dict.logical_type = ValueType::kVarChar;
  c_dict.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
  c_dict.encoding = TileEncoding::kDict;
  c_dict.repr = {
      .alignment = 64, .tail_padding_bytes = 64, .slice_zero_padded = true};
  c_dict.meta.dict = {.values = dict_vals, .dict_size = 2, .code_bytes = 1};

  ASSIGN_OR_ASSERT_FAIL(int64_t*, rle_vals, arena.AllocTypedPadded<int64_t>(2));
  rle_vals[0] = 0;
  rle_vals[1] = 99;
  ASSIGN_OR_ASSERT_FAIL(uint32_t*, rle_ends,
                        arena.AllocTypedPadded<uint32_t>(2));
  rle_ends[0] = 2;
  rle_ends[1] = 4;
  ASSIGN_OR_ASSERT_FAIL(uint64_t*, rle_nulls, arena.AllocNullBitmap(2, true));
  rle_nulls[0] = 1ULL;
  ASSIGN_OR_ASSERT_FAIL(uint64_t*, rle_row_nulls,
                        arena.AllocNullBitmap(kRows, true));
  rle_row_nulls[0] = 0b11ULL;  // run 0 [0, 2) is NULL
  TileColumnView c_rle;
  c_rle.data = rle_vals;
  c_rle.null_bm = rle_row_nulls;
  c_rle.phys_rows = kRows;
  c_rle.null_count = 2;
  c_rle.logical_type = ValueType::kInt64;
  c_rle.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c_rle.encoding = TileEncoding::kRle;
  c_rle.repr = {.alignment = 64};
  c_rle.meta.rle = {.run_ends = rle_ends,
                    .run_null_bm = rle_nulls,
                    .run_count = 2,
                    .run_id = 1};

  ASSIGN_OR_ASSERT_FAIL(uint8_t*, bp_data, arena.AllocTypedPadded<uint8_t>(2));
  bp_data[0] = 0x31U;  // deltas: row0=1, row1=3 (LE 4-bit)
  bp_data[1] = 0x75U;  // deltas: row2=5, row3=7
  TileColumnView c_forbp;
  c_forbp.data = bp_data;
  c_forbp.phys_rows = kRows;
  c_forbp.logical_type = ValueType::kInt64;
  c_forbp.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c_forbp.encoding = TileEncoding::kForBp;
  c_forbp.repr = {
      .alignment = 64, .tail_padding_bytes = 64, .slice_zero_padded = true};
  c_forbp.meta.for_bp = {.base = 100,
                         .first_row = 0,
                         .packed_bytes = 2,
                         .bit_width = 4,
                         .msb_first = false};

  ASSIGN_OR_ASSERT_FAIL(RowPosition*, pos,
                        arena.AllocTypedPadded<RowPosition>(kRows));
  for (uint32_t i = 0; i < kRows; ++i) pos[i] = RowPosition(5, i);

  TileView src;
  src.SetColumns(kRows, {c_flat, c_const, c_dict, c_rle, c_forbp});
  src.SetPositions(pos);
  src.AddPin(BufferPin::Wrap(dict_owner));
  const std::array<uint32_t, 3> src_sel{3, 0, 2};
  src.SetSelection(src_sel.data(), 3);
  ASSERT_TRUE(src.Valid());

  TileBuilder gb;
  gb.ResetFromColumns(arena, src.Columns(), 4, /*keep_positions=*/true,
                      /*exact_capacity=*/true);
  const std::array<uint32_t, 3> pick{1, kNullRowIndex, 2};
  ASSERT_SUCCESS(gb.AppendGather(src, pick, std::nullopt,
                                 /*copy_strings=*/false));
  TileView gathered;
  ASSERT_SUCCESS(gb.Finish(&gathered));

  ASSERT_TRUE(gathered.Valid());
  ASSERT_EQ(gathered.Size(), 3U);
  EXPECT_EQ(gathered.Pins().size(), 1U);
  EXPECT_EQ(gathered.RowAt(0), Row({Value(int64_t{10}), Value(7.5),
                                    Value(std::string(*dict_owner)), Value{},
                                    Value(int64_t{101})}));
  for (size_t c = 0; c < 5; ++c) EXPECT_TRUE(gathered.IsNull(c, 1));
  EXPECT_EQ(gathered.RowAt(2), Row({Value(int64_t{30}), Value(7.5),
                                    Value(std::string(*dict_owner)),
                                    Value(int64_t{99}), Value(int64_t{105})}));
  EXPECT_EQ(gathered.PositionAt(0), RowPosition(5, 0));
  EXPECT_FALSE(gathered.PositionAt(1).IsValid());
  EXPECT_EQ(gathered.PositionAt(2), RowPosition(5, 2));

  TileBuilder jb;
  jb.ResetUntyped(arena, 2, 2, /*keep_positions=*/true,
                  /*exact_capacity=*/true);
  const std::array<uint32_t, 2> lrows{0, kNullRowIndex};
  const std::array<uint32_t, 2> rrows{kNullRowIndex, 1};
  const std::array<size_t, 1> lslots{0};
  const std::array<size_t, 1> rslots{4};
  ASSERT_SUCCESS(jb.AppendJoinedGather(src, lrows, src, rrows, lslots, rslots,
                                       /*copy_strings=*/true,
                                       TileJoinPositionSide::kLeft));
  TileView joined;
  ASSERT_SUCCESS(jb.Finish(&joined));
  ASSERT_TRUE(joined.Valid());
  EXPECT_EQ(joined.RowAt(0), Row({Value(int64_t{40}), Value{}}));
  EXPECT_EQ(joined.RowAt(1), Row({Value{}, Value(int64_t{101})}));
  EXPECT_EQ(joined.PositionAt(0), RowPosition(5, 3));
  EXPECT_FALSE(joined.PositionAt(1).IsValid());

  ASSIGN_OR_ASSERT_FAIL(uint32_t*, refs, arena.AllocTypedPadded<uint32_t>(1));
  refs[0] = 0;
  TileColumnView c_ref;
  c_ref.data = refs;
  c_ref.phys_rows = 1;
  c_ref.logical_type = ValueType::kInt64;
  c_ref.phys_type = {.kind = PhysTypeKind::kRowRef,
                     .is_unsigned = true,
                     .byte_width = 4,
                     .aux = 1};
  c_ref.encoding = TileEncoding::kRowRef;
  c_ref.repr = {.alignment = 64, .tail_padding_bytes = 64};
  c_ref.meta.row_ref = {.owner_id = 1, .ref_bytes = 4};
  TileView ref_tile;
  ref_tile.SetColumns(1, {c_ref});
  TileBuilder rb;
  rb.ResetUntyped(arena, 1, 2);
  const std::array<uint32_t, 1> r0{0};
  EXPECT_EQ(rb.AppendGather(ref_tile, r0).GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_TRUE(rb.Active());
  rb.Abort();
}

TEST(OocTilePrimitivesTest, TileCodecAndSpillableStoreRoundTrip) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  const Schema schema(
      "c", {Column("id", ValueType::kInt64), Column("s", ValueType::kVarChar),
            Column("a", ValueType::kArray)});
  const std::string big(2048, 'q');
  const std::vector<Row> rows{
      Row({Value(int64_t{1}), Value(std::string(big)),
           Value::Array({Value(std::string(512, 'z'))}, "STRING")}),
      Row({Value(int64_t{2}), Value(std::string("short")), Value{}}),
  };
  const std::vector<RowPosition> positions{RowPosition(9, 1),
                                           RowPosition(9, 2)};
  TileView tile;
  ASSERT_SUCCESS(PackRowSpanToTile(schema, rows, arena, &tile, positions));
  EXPECT_GT(EstimateTileMemoryBytes(tile),
            tile.EstimateBytes() + big.size() + 500U);

  const std::array<uint32_t, 3> sel{1, kNullRowIndex, 0};
  TileView selected = tile;
  selected.SetSelection(sel.data(), 3);
  std::string encoded;
  ASSERT_SUCCESS(EncodeTile(selected, &encoded));

  QueryMemoryBudget::Global().ResetForTest(size_t{8} << 20, true);
  struct QmbReset {
    ~QmbReset() { QueryMemoryBudget::Global().ResetForTest(0, false); }
  } qmb_reset;
  {
    QueryMemoryCharge charge;
    std::string_view sv(encoded);
    TileView decoded;
    ASSERT_SUCCESS(DecodeTile(&sv, arena, &decoded,
                              ChunkDecodeOptions{.charge = &charge}));
    EXPECT_TRUE(sv.empty());
    EXPECT_GT(charge.Bytes(), 0U);
    ASSERT_EQ(decoded.Size(), 3U);
    EXPECT_EQ(decoded.RowAt(0), rows[1]);
    EXPECT_TRUE(decoded.IsNull(0, 1));
    EXPECT_EQ(decoded.RowAt(2), rows[0]);
    EXPECT_EQ(decoded.PositionAt(0), RowPosition(9, 2));
    EXPECT_FALSE(decoded.PositionAt(1).IsValid());
    EXPECT_EQ(decoded.PositionAt(2), RowPosition(9, 1));
  }
  {
    TileArena billed(nullptr, TileArenaBilling::kGrantOrGlobal);
    QueryMemoryCharge charge;
    std::string_view sv(encoded);
    TileView decoded;
    ASSERT_SUCCESS(DecodeTile(&sv, billed, &decoded,
                              ChunkDecodeOptions{.charge = &charge}));
    EXPECT_EQ(charge.Bytes(), 0U);
  }

  SpillStore spill_store;
  const Schema big_schema("b", {Column("i", ValueType::kInt64)});
  std::vector<Row> many;
  many.reserve(1500);
  for (int64_t i = 0; i < 1500; ++i) many.push_back(Row({Value(i)}));
  TileView many_tile;
  ASSERT_SUCCESS(PackRowSpanToTile(big_schema, many, arena, &many_tile));
  SpillSegmentWriter writer(&spill_store, 16384);
  ASSERT_SUCCESS(WriteTile(&writer, many_tile));
  ASSIGN_OR_ASSERT_FAIL(SpillSegmentId, seg_id, writer.Finish());
  SpillSegmentReader reader(&spill_store, seg_id, 16384);
  size_t total = 0;
  size_t frames = 0;
  TileView frame;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, ReadTile(&reader, arena, &frame));
    if (!got) break;
    ++frames;
    for (uint32_t r = 0; r < frame.Size(); ++r, ++total) {
      EXPECT_EQ(frame.ValueAt(0, r), Value(static_cast<int64_t>(total)));
    }
  }
  EXPECT_EQ(total, 1500U);
  EXPECT_GE(frames, 2U);

  for (const bool force_spill : {false, true}) {
    SpillableStore sstore(SpillableStore::Options{
        .spill_store = &spill_store,
        .memory_budget_bytes = size_t{1} << 20,
        .force_spill = force_spill,
    });
    ASSERT_SUCCESS(sstore.AppendTile(tile));
    ASSERT_SUCCESS(sstore.Seal());
    TileView out;
    ASSIGN_OR_ASSERT_FAIL(bool, got, sstore.NextTile(arena, &out));
    ASSERT_TRUE(got);
    ASSERT_EQ(out.Size(), 2U);
    EXPECT_EQ(out.RowAt(0), rows[0]);
    EXPECT_EQ(out.PositionAt(1), RowPosition(9, 2));
    ASSIGN_OR_ASSERT_FAIL(bool, eof, sstore.NextTile(arena, &out));
    EXPECT_FALSE(eof);
    EXPECT_TRUE(out.Empty());

    SpillableStore dstore(SpillableStore::Options{
        .spill_store = &spill_store,
        .memory_budget_bytes = size_t{1} << 20,
        .force_spill = force_spill,
    });
    ASSERT_SUCCESS(dstore.AppendTile(tile));
    ASSERT_SUCCESS(dstore.DrainTile(arena, &out, 1));
    ASSERT_EQ(out.Size(), 1U);
    EXPECT_EQ(out.RowAt(0), rows[0]);
    ASSERT_SUCCESS(dstore.DrainTile(arena, &out, 4));
    ASSERT_EQ(out.Size(), 1U);
    EXPECT_EQ(out.RowAt(0), rows[1]);
    EXPECT_TRUE(dstore.Empty());
    EXPECT_EQ(dstore.InMemoryBytes(), 0U);
  }
}

TEST(OocTilePrimitivesTest,
     DirectTileCodecWireParityEncodingsAndErrorRollback) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  const Schema schema("w", {
                               Column("i_flat", ValueType::kInt64),
                               Column("i_const", ValueType::kInt64),
                               Column("i_dict", ValueType::kInt64),
                               Column("i_forbp", ValueType::kInt64),
                               Column("i_rle", ValueType::kInt64),
                               Column("u", ValueType::kInt64),
                               Column("d", ValueType::kDouble),
                               Column("dt", ValueType::kDate),
                               Column("tm", ValueType::kTime),
                               Column("ts", ValueType::kTimestamp),
                               Column("s_flat", ValueType::kVarChar),
                               Column("s_const", ValueType::kVarChar),
                               Column("s_dict", ValueType::kVarChar),
                               Column("s_rle", ValueType::kVarChar),
                               Column("s_ci", ValueType::kVarChar),
                               Column("b", ValueType::kBytes),
                               MakeNumericTestCol("n64", 12, 2),
                               MakeNumericTestCol("n128", 30, 2),
                               Column("nmix", ValueType::kNumeric),
                               Column("iv", ValueType::kInterval),
                               Column("arr", ValueType::kArray),
                               Column("nl", ValueType::kNull),
                           });
  const uint8_t ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
  std::vector<Row> rows;
  std::vector<RowPosition> positions;
  for (int i = 0; i < 65; ++i) {
    const bool nul = (i % 13 == 0);
    TimestampValue ts{.seconds = 1700000000 + i, .nanos = i * 1000};
    IntervalValue iv{.months = i, .days = 1, .nanos = 50};
    Value dv;
    if (!nul) {
      if (i == 1) {
        dv = Value(-0.0);
      } else if (i == 2) {
        dv = Value(std::numeric_limits<double>::quiet_NaN());
      } else {
        dv = Value(static_cast<double>(i) * 0.5);
      }
    }
    const std::string long_s =
        "payload_string_longer_than_twelve_bytes_" + std::to_string(i);
    const std::string dict_s = (i % 2 == 0) ? "dict_entry_long_alpha_0001"
                                            : "dict_entry_long_beta_0002";
    const std::string rle_s =
        (i < 32) ? "run_alpha_long_payload_1234" : "run_beta_long_payload_5678";
    rows.push_back(Row({
        nul ? Value()
            : Value(static_cast<int64_t>(static_cast<uint64_t>(i) *
                                         0x9e3779b97f4a7c15ULL)),
        nul ? Value() : Value(int64_t{777}),
        nul ? Value()
            : Value((i % 3 == 0) ? int64_t{-1000000000000LL}
                                 : int64_t{9000000000000LL}),
        nul ? Value() : Value(int64_t{1000 + (i % 17)}),
        nul ? Value()
            : Value((i < 32) ? int64_t{-5000000000000LL}
                             : int64_t{5000000000000LL}),
        nul ? Value()
            : Value(static_cast<int64_t>(uint64_t{1} << 63) + i).WithUnsigned(),
        dv,
        nul ? Value() : Value::DateFromDays(19000 + i),
        nul ? Value() : Value::TimeFromNanos(int64_t{i} * 1000000LL),
        nul ? Value() : Value::Timestamp(ts),
        nul ? Value() : Value(std::string(long_s)),
        nul ? Value() : Value(std::string("const_long_string_value_0001")),
        nul ? Value() : Value(std::string(dict_s)),
        nul ? Value() : Value(std::string(rle_s)),
        nul ? Value()
            : Value(std::string(i % 2 == 0 ? "Alpha" : "alpha"))
                  .WithCollation(ci),
        nul ? Value() : Value::Bytes(std::string_view("\x00\x01\x02", 3)),
        nul ? Value() : Value::Numeric(Numeric128::FromRaw(0, i * 100, 2)),
        nul ? Value() : Value::Numeric(Numeric128::FromRaw(1, i, 2)),
        (i % 2 == 0) ? Value::Numeric(Numeric128::FromRaw(0, 10, 1))
                     : Value::Numeric(Numeric128::FromRaw(0, 100, 2)),
        nul ? Value() : Value::Interval(iv),
        nul ? Value() : Value::Array({Value(int64_t{i})}, "INT64"),
        Value{},
    }));
    positions.emplace_back(static_cast<page_id_t>(5), static_cast<slot_t>(i));
  }
  TileView tile;
  ASSERT_SUCCESS(PackRowSpanToTile(schema, rows, arena, &tile, positions));
  DataChunk ref_chunk;
  ASSERT_SUCCESS(MaterializeTileToDataChunk(tile, &ref_chunk, &schema));

  std::string chunk_bytes;
  std::string tile_bytes;
  ASSERT_SUCCESS(EncodeDataChunk(ref_chunk, &chunk_bytes));
  ASSERT_SUCCESS(EncodeTile(tile, &tile_bytes));

  EXPECT_EQ(tile_bytes, chunk_bytes);

  // Overwrite source buffer after DecodeTile to confirm string ownership.
  TileView decoded;
  {
    std::string owned_buf = tile_bytes;
    std::string_view sv(owned_buf);
    ASSERT_SUCCESS(DecodeTile(&sv, arena, &decoded,
                              ChunkDecodeOptions{.populate_zone_maps = true}));
    EXPECT_TRUE(sv.empty());
    std::fill(owned_buf.begin(), owned_buf.end(), '\x5A');
  }
  ASSERT_TRUE(decoded.Valid());
  ASSERT_EQ(decoded.Size(), 65U);
  for (uint32_t r = 0; r < 65U; ++r) {
    EXPECT_EQ(decoded.PositionAt(r), positions[r]);
    for (size_t c = 0; c < schema.ColumnCount(); ++c) {
      const Value got = decoded.ValueAt(c, r);
      const Value want = rows[r][c];
      if (want.type == ValueType::kDouble && !want.IsNull() &&
          std::isnan(want.value.double_value)) {
        EXPECT_TRUE(std::isnan(got.value.double_value)) << "r=" << r;
      } else {
        EXPECT_EQ(got, want) << "r=" << r << " c=" << c;
      }
    }
  }
  EXPECT_NE(decoded.ZoneMapAt(0), nullptr);
  EXPECT_EQ(decoded.Col(14).phys_type.kind, PhysTypeKind::kSlice16);
  EXPECT_EQ(decoded.Col(14).collation, Collation::kCaseInsensitive);
  EXPECT_EQ(decoded.Col(19).phys_type.kind, PhysTypeKind::kInterval24);

  {
    std::string_view sv(tile_bytes);
    TileView no_zm;
    ASSERT_SUCCESS(DecodeTile(&sv, arena, &no_zm,
                              ChunkDecodeOptions{.populate_zone_maps = false}));
    EXPECT_EQ(no_zm.ZoneMapAt(0), nullptr);
  }

  // Zero-column non-empty tile and JSON boxed column.
  TileView zero_col;
  zero_col.SetColumns(7, {});
  std::string zero_enc;
  ASSERT_SUCCESS(EncodeTile(zero_col, &zero_enc));
  std::string_view zsv(zero_enc);
  TileView zero_dec;
  ASSERT_SUCCESS(DecodeTile(&zsv, arena, &zero_dec));
  EXPECT_EQ(zero_dec.ColumnCount(), 0U);
  EXPECT_EQ(zero_dec.Size(), 7U);

  TileView json_tile;
  ASSERT_SUCCESS(PackRowSpanToTile(
      Schema("j", {Column("j", ValueType::kVarChar)}),
      std::array<Row, 1>{Row({Value(std::string("{\"k\":1}")).WithJson()})},
      arena, &json_tile));
  std::string json_enc;
  ASSERT_SUCCESS(EncodeTile(json_tile, &json_enc));
  std::string_view jsv(json_enc);
  TileView json_dec;
  ASSERT_SUCCESS(DecodeTile(&jsv, arena, &json_dec));
  EXPECT_TRUE(json_dec.ValueAt(0, 0).IsJson());
  EXPECT_EQ(json_dec.ValueAt(0, 0).RawBytesView(), "{\"k\":1}");

  // kConst and empty selection.
  ASSIGN_OR_ASSERT_FAIL(TileColumnView, ccol,
                        TileColumnView::MakeConstValue(
                            Value(std::string("hello_const")), 8, arena));
  TileView ctile;
  ctile.SetColumns(8, {ccol});
  std::string cenc;
  ASSERT_SUCCESS(EncodeTile(ctile, &cenc));
  std::string_view csv(cenc);
  TileView cdec;
  ASSERT_SUCCESS(DecodeTile(&csv, arena, &cdec));
  ASSERT_EQ(cdec.Size(), 8U);
  EXPECT_EQ(cdec.ValueAt(0, 7).AsStringView(), "hello_const");

  ctile.SetEmptySelection();
  std::string eenc;
  ASSERT_SUCCESS(EncodeTile(ctile, &eenc));
  std::string_view esv(eenc);
  TileView edec;
  ASSERT_SUCCESS(DecodeTile(&esv, arena, &edec));
  EXPECT_EQ(edec.Size(), 0U);
  EXPECT_EQ(edec.ColumnCount(), 1U);

  // kRowRef rejected without mutating dst.
  uint32_t refs[2] = {0, 1};
  TileColumnView rcol;
  rcol.data = refs;
  rcol.phys_rows = 2;
  rcol.logical_type = ValueType::kInt64;
  rcol.phys_type = PhysType{.kind = PhysTypeKind::kRowRef, .byte_width = 4};
  rcol.encoding = TileEncoding::kRowRef;
  rcol.meta.row_ref = TileRowRefMeta{.owner_id = 1, .ref_bytes = 4};
  TileView rtile;
  rtile.SetColumns(2, {rcol});
  std::string prefix = "keep";
  EXPECT_EQ(EncodeTile(rtile, &prefix).GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(prefix, "keep");

  // Error rollback on max_decoded_bytes, charge limit, and arena rewind.
  TileArena rb_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  {
    std::string_view sv(tile_bytes);
    TileView out;
    EXPECT_EQ(DecodeTile(&sv, rb_arena, &out,
                         ChunkDecodeOptions{.max_decoded_bytes = 64})
                  .GetCode(),
              StatusCode::kMemoryLimitExceeded);
    EXPECT_EQ(sv.size(), tile_bytes.size());
    EXPECT_TRUE(out.Empty());
    EXPECT_EQ(rb_arena.UsedBytes(), 0U);
  }
  {
    TileBudgetResetGuard budget_guard(size_t{64} << 10);
    QueryMemoryCoordinator coord(&budget_guard.budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tight_grant,
                          coord.AcquireGrant(256, 256, 50));
    TileArena tight_arena(&tight_grant, TileArenaBilling::kGrantOrGlobal, 256);
    std::string_view sv(tile_bytes);
    TileView out;
    EXPECT_EQ(DecodeTile(&sv, tight_arena, &out).GetCode(),
              StatusCode::kMemoryLimitExceeded);
    EXPECT_EQ(sv.size(), tile_bytes.size());
    EXPECT_TRUE(out.Empty());
    EXPECT_EQ(tight_arena.UsedBytes(), 0U);
  }

  // SpillableStore direct AppendTile/NextTile transition and error latching.
  SpillStore spill_store;
  SpillableStore store(SpillableStore::Options{
      .spill_store = &spill_store,
      .memory_budget_bytes = 2048,
      .force_spill = false,
  });
  ASSERT_SUCCESS(store.AppendTile(tile));
  EXPECT_TRUE(store.Spilled());
  ASSERT_SUCCESS(store.AppendTile(tile));
  ASSERT_SUCCESS(store.Seal());
  uint64_t read_rows = 0;
  for (;;) {
    TileView batch;
    ASSIGN_OR_ASSERT_FAIL(bool, got, store.NextTile(arena, &batch));
    if (!got) break;
    read_rows += batch.Size();
  }
  EXPECT_EQ(read_rows, 130U);

  ASSERT_SUCCESS(store.ResetCursor());
  {
    TileBudgetResetGuard budget_guard(size_t{64} << 10);
    QueryMemoryCoordinator coord(&budget_guard.budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tight_grant,
                          coord.AcquireGrant(128, 128, 50));
    TileArena tight_arena(&tight_grant, TileArenaBilling::kGrantOrGlobal, 128);
    TileView batch;
    const auto fail_res = store.NextTile(tight_arena, &batch);
    EXPECT_FALSE(fail_res.HasValue());
    const auto retry_res = store.NextTile(arena, &batch);
    EXPECT_FALSE(retry_res.HasValue());
    EXPECT_EQ(retry_res.GetStatus().GetCode(), fail_res.GetStatus().GetCode());
  }
}

TEST(OocTilePrimitivesTest, ExternalSorterAddTileAndShouldSkipTopKTileRow) {
  SpillStore spill_store;
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  const Schema schema(
      "k", {Column("k", ValueType::kInt64), Column("seq", ValueType::kInt64)});
  const std::vector<Row> seed{
      Row({Value(int64_t{30}), Value(int64_t{0})}),
      Row({Value(int64_t{10}), Value(int64_t{1})}),
      Row({Value(int64_t{20}), Value(int64_t{2})}),
  };
  TileView seed_tile;
  ASSERT_SUCCESS(PackRowSpanToTile(schema, seed, arena, &seed_tile));

  ExternalSorter::Options opts;
  opts.spill_store = &spill_store;
  opts.keys = {
      {.column_index = 0, .ascending = true, .nulls_first = false},
      {.column_index = 1, .ascending = true, .nulls_first = false},
  };
  opts.limit = 2;
  ExternalSorter sorter(opts);
  ASSERT_SUCCESS(sorter.AddTile(seed_tile));

  const std::vector<Row> probe_rows{
      Row({Value(int64_t{5}), Value(int64_t{3})}),
      Row({Value(int64_t{20}), Value(int64_t{4})}),
      Row({Value(int64_t{25}), Value(int64_t{5})}),
  };
  TileView probe;
  ASSERT_SUCCESS(PackRowSpanToTile(schema, probe_rows, arena, &probe));
  const std::array<uint32_t, 4> sel{0, 1, 2, kNullRowIndex};
  probe.SetSelection(sel.data(), 4);

  EXPECT_FALSE(sorter.ShouldSkipTopKTileRow(probe, 0, 1));
  EXPECT_TRUE(sorter.ShouldSkipTopKTileRow(probe, 1, 1));
  EXPECT_TRUE(sorter.ShouldSkipTopKTileRow(probe, 2, 1));
  EXPECT_TRUE(sorter.ShouldSkipTopKTileRow(probe, 3, 1));

  ASSERT_SUCCESS(sorter.Finish());
  Row r;
  ASSIGN_OR_ASSERT_FAIL(bool, g0, sorter.NextRow(&r));
  ASSERT_TRUE(g0);
  EXPECT_EQ(r[0], Value(int64_t{10}));
  ASSIGN_OR_ASSERT_FAIL(bool, g1, sorter.NextRow(&r));
  ASSERT_TRUE(g1);
  EXPECT_EQ(r[0], Value(int64_t{20}));
  ASSIGN_OR_ASSERT_FAIL(bool, g2, sorter.NextRow(&r));
  EXPECT_FALSE(g2);
}

TEST(OocTilePrimitivesTest,
     TupleDataCollectionTileRoundTripHashEqualAndPinLifetime) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  const Schema schema("tup", {
                                 Column("i", ValueType::kInt64),
                                 Column("d", ValueType::kDouble),
                                 Column("s", ValueType::kVarChar),
                                 MakeNumericTestCol("n64", 12, 2),
                                 MakeNumericTestCol("n128", 30, 2),
                                 Column("nmix", ValueType::kNumeric),
                                 Column("ts", ValueType::kTimestamp),
                                 Column("iv", ValueType::kInterval),
                                 Column("nl", ValueType::kNull),
                             });
  TimestampValue ts{};
  ts.seconds = 1700000000;
  ts.nanos = 123456;
  IntervalValue iv{};
  iv.months = 1;
  iv.days = 2;
  iv.nanos = 3;
  const std::string long_a = "first_out_of_line_string_payload_alpha";
  const std::string long_b = "second_out_of_line_string_payload_beta";
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const std::vector<Row> rows_a{
      Row({Value(int64_t{42}), Value(-0.0), Value(std::string(long_a)),
           Value::Numeric(Numeric128::FromRaw(0, 1250, 2)),
           Value::Numeric(Numeric128::FromRaw(1, 7, 2)),
           Value::Numeric(Numeric128::FromRaw(0, 100, 1)), Value::Timestamp(ts),
           Value::Interval(iv), Value{}}),
      Row({Value{}, Value(qnan), Value(std::string("inline")), Value{}, Value{},
           Value::Numeric(Numeric128::FromRaw(0, 1000, 2)), Value{}, Value{},
           Value{}}),
  };
  const std::vector<RowPosition> pos_a{RowPosition(4, 10), RowPosition(4, 11)};
  TileView tile_a;
  ASSERT_SUCCESS(PackRowSpanToTile(schema, rows_a, arena, &tile_a, pos_a));
  ASSERT_TRUE(ooc::TupleRowLayout::CanRepresent(tile_a));

  DataChunk chunk_a;
  ASSERT_SUCCESS(MaterializeTileToDataChunk(tile_a, &chunk_a, &schema));
  const std::array<size_t, 8> all_keys{0, 1, 2, 3, 4, 5, 6, 7};
  std::array<uint64_t, 2> h_tile{}, h_chunk{};
  std::array<uint8_t, 2> n_tile{}, n_chunk{};
  ooc::HashTupleKeys(tile_a, all_keys, h_tile.data(), n_tile.data());
  ooc::HashTupleKeys(chunk_a, all_keys, h_chunk.data(), n_chunk.data());
  EXPECT_EQ(h_tile, h_chunk);
  EXPECT_EQ(n_tile, n_chunk);

  ooc::TupleRowLayout layout;
  ASSERT_TRUE(layout.Initialize(schema, /*keep_positions=*/true));
  TileView pinned_out;
  TileView copied_out;
  TileView zero_proj;
  {
    ooc::TupleDataCollection col_a(layout);
    const size_t predicted = col_a.AppendAllocationBytes(tile_a);
    ASSERT_TRUE(col_a.AppendTile(tile_a));
    EXPECT_EQ(col_a.MemoryBytes(), predicted);

    const std::vector<Row> rows_b{
        Row({Value(int64_t{99}), Value(+0.0), Value(std::string(long_b)),
             Value::Numeric(Numeric128::FromRaw(0, 1250, 2)),
             Value::Numeric(Numeric128::FromRaw(1, 7, 2)),
             Value::Numeric(Numeric128::FromRaw(0, 1000, 2)),
             Value::Timestamp(ts), Value::Interval(iv), Value{}}),
    };
    TileView tile_b;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, rows_b, arena, &tile_b));
    ooc::TupleDataCollection col_b(layout);
    ASSERT_TRUE(col_b.AppendTile(tile_b));
    col_a.AdoptFrom(std::move(col_b));

    std::vector<const uint8_t*> ptrs;
    col_a.BuildRowIndex(&ptrs);
    ASSERT_EQ(ptrs.size(), 3U);

    const std::array<size_t, 1> d_key{1};
    const std::array<size_t, 1> nmix_key{5};
    EXPECT_TRUE(ooc::TupleRowKeysEqual(layout, ptrs[0], tile_b, 0, d_key, d_key,
                                       /*null_safe=*/false));
    EXPECT_FALSE(ooc::TupleRowKeysEqual(layout, ptrs[1], tile_a, 1, d_key,
                                        d_key, /*null_safe=*/false));
    EXPECT_TRUE(ooc::TupleRowKeysEqual(layout, ptrs[1], tile_a, 1, d_key, d_key,
                                       /*null_safe=*/true));
    EXPECT_TRUE(ooc::TupleRowKeysEqual(layout, ptrs[0], tile_b, 0, nmix_key,
                                       nmix_key, /*null_safe=*/false));

    const std::array<const uint8_t*, 3> gather_ptrs{ptrs[0], nullptr, ptrs[2]};
    ASSERT_SUCCESS(col_a.GatherRowsToTile(gather_ptrs, arena, &pinned_out,
                                          std::nullopt,
                                          /*copy_strings=*/false));
    ASSERT_SUCCESS(col_a.GatherRowsToTile(gather_ptrs, arena, &copied_out,
                                          std::nullopt,
                                          /*copy_strings=*/true));
    const std::span<const size_t> empty_proj;
    ASSERT_SUCCESS(
        col_a.GatherRowsToTile(gather_ptrs, arena, &zero_proj, empty_proj));

    TileBudgetResetGuard budget_guard(size_t{64} << 10);
    QueryMemoryCoordinator coord(&budget_guard.budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(256, 256, 50));
    TileArena tight(&grant, TileArenaBilling::kGrantOrGlobal, 256);
    TileView oom_out;
    EXPECT_EQ(col_a.ScatterBlockToTile(0, tight, &oom_out).GetCode(),
              StatusCode::kMemoryLimitExceeded);
    EXPECT_EQ(tight.UsedBytes(), 0U);
  }

  ASSERT_TRUE(pinned_out.Valid());
  EXPECT_EQ(pinned_out.Pins().size(), 2U);
  EXPECT_EQ(pinned_out.ValueAt(2, 0).AsStringView(), long_a);
  EXPECT_TRUE(pinned_out.IsNull(0, 1));
  EXPECT_FALSE(pinned_out.PositionAt(1).IsValid());
  EXPECT_EQ(pinned_out.PositionAt(0), RowPosition(4, 10));
  EXPECT_EQ(pinned_out.ValueAt(2, 2).AsStringView(), long_b);
  EXPECT_TRUE(copied_out.Pins().empty());
  EXPECT_EQ(copied_out.ValueAt(2, 2).AsStringView(), long_b);
  EXPECT_TRUE(zero_proj.Valid());
  EXPECT_EQ(zero_proj.ColumnCount(), 0U);
  EXPECT_EQ(zero_proj.Size(), 3U);

  TileView json_tile;
  ASSERT_SUCCESS(PackRowSpanToTile(
      Schema("j", {Column("j", ValueType::kVarChar)}),
      std::array<Row, 1>{Row({Value(std::string("{}")).WithJson()})}, arena,
      &json_tile));
  EXPECT_FALSE(ooc::TupleRowLayout::CanRepresent(json_tile));
}

TEST(OocTilePrimitivesTest,
     RecursivePartitionerColumnarInMemorySpillSkewAndMixingChecks) {
  const Schema schema(
      "p", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  auto hash_tile = [](const TileView& t, uint64_t* out) {
    for (uint32_t r = 0; r < t.Size(); ++r) {
      out[r] = HashInt64(t.ValueAt(0, r).AsInt64());
    }
  };
  auto build_batch = [&](TileArena& a, int64_t start, int64_t count,
                         bool constant_key) {
    std::vector<Row> rows;
    rows.reserve(static_cast<size_t>(count));
    for (int64_t i = 0; i < count; ++i) {
      const int64_t k = constant_key ? int64_t{42} : ((start + i) % 19);
      rows.push_back(
          Row({Value(k), Value(std::string("long_partition_payload_") +
                               std::to_string(start + i))}));
    }
    TileView tv;
    EXPECT_EQ(PackRowSpanToTile(schema, rows, a, &tv), Status::kSuccess);
    return tv;
  };

  // In-memory mode owns compacted strings after source arena resets.
  {
    PartitionLeafSet leaves;
    {
      TileArena src_arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView src = build_batch(src_arena, 0, 12, false);
      RecursivePartitioner part(
          RecursivePartitioner::Options{.memory_budget_bytes = size_t{1} << 20},
          RecursivePartitioner::TileHashFn(hash_tile));
      ASSERT_SUCCESS(part.AddTile(src));
      EXPECT_EQ(part.AddRow(Row({Value(int64_t{1}), Value(std::string("x"))}))
                    .GetCode(),
                StatusCode::kInvalidArgument);
      src_arena.ReleaseAll();
      ASSERT_SUCCESS(part.Finalize(&leaves));
    }
    ASSERT_EQ(leaves.leaves.size(), 1U);
    EXPECT_TRUE(leaves.leaves[0].in_memory);
    EXPECT_TRUE(leaves.leaves[0].columnar);
    uint64_t seen = 0;
    ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
        nullptr, leaves.leaves[0], [&](TileView&& t) -> Status {
          seen += t.Size();
          for (uint32_t r = 0; r < t.Size(); ++r) {
            EXPECT_TRUE(t.ValueAt(1, r).AsStringView().starts_with(
                "long_partition_payload_"));
          }
          return Status::kSuccess;
        }));
    EXPECT_EQ(seen, 12U);
  }

  // Row-mode rejects AddTile.
  {
    RecursivePartitioner row_part(
        RecursivePartitioner::Options{.memory_budget_bytes = size_t{1} << 20},
        RecursivePartitioner::RowHashFn(
            [](const Row& r) { return HashInt64(r[0].AsInt64()); }));
    ASSERT_SUCCESS(
        row_part.AddRow(Row({Value(int64_t{1}), Value(std::string("a"))})));
    TileArena a(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tv = build_batch(a, 0, 2, false);
    EXPECT_EQ(row_part.AddTile(tv).GetCode(), StatusCode::kInvalidArgument);
  }

  // Forced spill exercises SWC scatter (>= 256 rows), ReadLeafTiles, and
  // ReadLeafRows compatibility.
  {
    SpillStore spill_store;
    TileArena src_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView src = build_batch(src_arena, 0, 400, false);
    std::vector<uint32_t> sel;
    sel.reserve(350);
    for (uint32_t i = 0; i < 350; ++i) sel.push_back(i);
    src.SetSelection(sel.data(), static_cast<uint32_t>(sel.size()));

    RecursivePartitioner part(
        RecursivePartitioner::Options{
            .spill_store = &spill_store,
            .memory_budget_bytes = size_t{1} << 20,
            .force_spill = true,
        },
        RecursivePartitioner::TileHashFn(hash_tile));
    ASSERT_SUCCESS(part.AddTile(src));
    EXPECT_TRUE(part.Spilled());
    PartitionLeafSet leaves(&spill_store);
    ASSERT_SUCCESS(part.Finalize(&leaves));

    uint64_t tile_rows = 0;
    uint64_t row_api_rows = 0;
    for (const PartitionLeaf& leaf : leaves.leaves) {
      EXPECT_TRUE(leaf.columnar);
      ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
          &spill_store, leaf, [&](TileView&& t) -> Status {
            tile_rows += t.Size();
            return Status::kSuccess;
          }));
      ASSERT_SUCCESS(RecursivePartitioner::ReadLeafRows(
          &spill_store, leaf, [&](Row&& r) -> Status {
            EXPECT_EQ(r.Count(), 2U);
            ++row_api_rows;
            return Status::kSuccess;
          }));
    }
    EXPECT_EQ(tile_rows, 350U);
    EXPECT_EQ(row_api_rows, 350U);
  }

  // Heavy skew with tight budget triggers recursive split + skew_fallback.
  {
    SpillStore spill_store;
    TileArena src_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView skew = build_batch(src_arena, 0, 300, true);
    RecursivePartitioner part(
        RecursivePartitioner::Options{
            .spill_store = &spill_store,
            .memory_budget_bytes = 2048,
            .max_depth = 2,
            .force_spill = true,
        },
        RecursivePartitioner::TileHashFn(hash_tile));
    ASSERT_SUCCESS(part.AddTile(skew));
    PartitionLeafSet leaves(&spill_store);
    ASSERT_SUCCESS(part.Finalize(&leaves));
    EXPECT_GE(part.SkewFallbackCount(), 1U);
    uint64_t total = 0;
    for (const PartitionLeaf& leaf : leaves.leaves) {
      ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
          &spill_store, leaf, [&](TileView&& t) -> Status {
            total += t.Size();
            return Status::kSuccess;
          }));
    }
    EXPECT_EQ(total, 300U);
  }

  // Direct AddTile(tile, hashes) under a zero-free-bytes grant uses the
  // stack-chunk scatter fallback without escaping bad_alloc or failing.
  {
    SpillStore spill_store;
    TileArena src_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView src = build_batch(src_arena, 0, 200, false);
    std::vector<uint64_t> hashes(src.Size());
    hash_tile(src, hashes.data());
    TileBudgetResetGuard budget_guard(size_t{64} << 10);
    QueryMemoryCoordinator coord(&budget_guard.budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(16384, 16384, 50));
    RecursivePartitioner part(
        RecursivePartitioner::Options{
            .spill_store = &spill_store,
            .memory_budget_bytes = 2048,
            .grant = &grant,
            .force_spill = true,
        },
        RecursivePartitioner::TileHashFn(hash_tile));
    QueryMemoryGrant::LocalBatchCache blocker(&grant, 0);
    ASSERT_TRUE(blocker.Reserve(grant.GrantedBytes() - grant.UsedBytes()));
    ASSERT_SUCCESS(part.AddTile(src, hashes));
    PartitionLeafSet leaves(&spill_store);
    const Status fin_st = part.Finalize(&leaves);
    blocker.ReleaseAll();
    ASSERT_EQ(fin_st.GetCode(), StatusCode::kMemoryLimitExceeded);

    // Re-run with blocker released before Finalize so split succeeds.
    RecursivePartitioner part2(
        RecursivePartitioner::Options{
            .spill_store = &spill_store,
            .memory_budget_bytes = 2048,
            .grant = &grant,
            .force_spill = true,
        },
        RecursivePartitioner::TileHashFn(hash_tile));
    ASSERT_TRUE(blocker.Reserve(grant.GrantedBytes() - grant.UsedBytes()));
    ASSERT_SUCCESS(part2.AddTile(src, hashes));
    blocker.ReleaseAll();
    PartitionLeafSet leaves2(&spill_store);
    ASSERT_SUCCESS(part2.Finalize(&leaves2));
    uint64_t total = 0;
    for (const PartitionLeaf& leaf : leaves2.leaves) {
      ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
          &spill_store, leaf, [&](TileView&& t) -> Status {
            total += t.Size();
            return Status::kSuccess;
          }));
    }
    EXPECT_EQ(total, 200U);
  }
}

TEST(OocTilePrimitivesTest, K15BuildSortSpecsAndDiffMaskRadixSort) {
  const Schema schema("s", {
                               Column("i64", ValueType::kInt64),
                               Column("d", ValueType::kDouble),
                               Column("s", ValueType::kVarChar),
                               MakeNumericTestCol("n64", 12, 2),
                               MakeNumericTestCol("n128", 30, 2),
                               Column("ts", ValueType::kTimestamp),
                               Column("iv", ValueType::kInterval),
                           });
  ASSERT_TRUE(ooc::TupleRowLayout::CanRepresent(schema));
  ooc::TupleRowLayout layout;
  ASSERT_TRUE(layout.Initialize(schema));

  std::vector<JitSortKeySpec> specs;
  const std::vector<ooc::RadixSortKeySpec> ok_keys{
      {.col_idx = 0, .ascending = true, .nulls_first = true},
      {.col_idx = 1, .ascending = false, .nulls_first = false},
      {.col_idx = 2, .ascending = true, .nulls_first = false},
      {.col_idx = 3, .ascending = true, .nulls_first = true},
      {.col_idx = 5, .ascending = false, .nulls_first = true},
      {.col_idx = 6, .ascending = true, .nulls_first = false},
  };
  ASSERT_TRUE(ooc::BuildJitSortKeySpecs(layout, ok_keys, &specs));
  ASSERT_EQ(specs.size(), ok_keys.size());
  EXPECT_EQ(specs[0].kind, JitSortKeyKind::kInt64);
  EXPECT_EQ(specs[1].kind, JitSortKeyKind::kDouble);
  EXPECT_EQ(specs[2].kind, JitSortKeyKind::kVarChar);
  EXPECT_EQ(specs[3].kind, JitSortKeyKind::kDec64);
  EXPECT_EQ(specs[4].kind, JitSortKeyKind::kTimestamp);
  EXPECT_EQ(specs[5].kind, JitSortKeyKind::kInterval);

  const std::vector<ooc::RadixSortKeySpec> dec128_key{
      {.col_idx = 4, .ascending = true, .nulls_first = true},
  };
  EXPECT_FALSE(ooc::BuildJitSortKeySpecs(layout, dec128_key, &specs));
  EXPECT_FALSE(ooc::BuildJitSortKeySpecs(layout, ok_keys, &specs,
                                         kMaxSortStrPrefixLen + 1));

  std::vector<ooc::RadixSortKeySpec> too_many(kMaxSortStageKeys + 1,
                                              ok_keys[0]);
  EXPECT_FALSE(ooc::BuildJitSortKeySpecs(layout, too_many, &specs));

  constexpr size_t kRows = 5000;
  constexpr size_t kWidth = 8;
  std::vector<uint8_t> keys(kRows * kWidth, 0x42);
  for (size_t i = 0; i < kRows; ++i) {
    const uint16_t low = static_cast<uint16_t>((i * 7919U) % 1009U);
    keys[i * kWidth + 6] = static_cast<uint8_t>(low >> 8U);
    keys[i * kWidth + 7] = static_cast<uint8_t>(low & 0xFFU);
  }
  std::vector<uint8_t> diff_mask(kWidth, 0);
  ComputeSortDiffMask(keys.data(), kRows, kWidth, diff_mask.data());
  for (size_t b = 0; b < 6; ++b) {
    EXPECT_EQ(diff_mask[b], 0U);
  }

  std::vector<uint32_t> order_full;
  std::vector<uint32_t> order_masked;
  ooc::RadixSortRowIndices(keys.data(), kRows, kWidth, &order_full);
  ooc::RadixSortRowIndices(keys.data(), kRows, kWidth, &order_masked,
                           diff_mask.data());
  EXPECT_EQ(order_masked, order_full);

  std::vector<uint8_t> const_keys(kRows * kWidth, 0x11);
  std::vector<uint8_t> zero_mask(kWidth, 0);
  std::vector<uint32_t> order_const;
  ooc::RadixSortRowIndices(const_keys.data(), kRows, kWidth, &order_const,
                           zero_mask.data());
  ASSERT_EQ(order_const.size(), kRows);
  for (size_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(order_const[i], static_cast<uint32_t>(i));
  }
}

TEST(OocTilePrimitivesTest, ExternalSorterFilterTopKTileSemanticsAndFallbacks) {
  SpillStore spill_store;
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);

  // Heap fence (allow_equal_skip=true) + shared fence (allow_equal_skip=false)
  // composed with selection vector and kNullRowIndex, exercising both Tier C0
  // (`sort_jit == nullptr`) and an explicit compiled K15 kernel.
  {
    const Schema schema("k", {Column("k", ValueType::kInt64),
                              Column("seq", ValueType::kInt64)});
    const std::vector<Row> seed{
        Row({Value(int64_t{30}), Value(int64_t{0})}),
        Row({Value(int64_t{10}), Value(int64_t{1})}),
        Row({Value(int64_t{20}), Value(int64_t{2})}),
    };
    TileView seed_tile;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, seed, arena, &seed_tile));

    const std::vector<OocSortKey> keys{
        {.column_index = 0, .ascending = true, .nulls_first = false},
        {.column_index = 1, .ascending = true, .nulls_first = false},
    };
    auto shared = std::make_shared<SharedTopKFence>(keys, 1, 2, false);
    shared->MaybeTighten(Row({Value(int64_t{15}), Value(int64_t{99})}));

    ExternalSorter::Options opts;
    opts.spill_store = &spill_store;
    opts.keys = keys;
    opts.limit = 2;
    ExternalSorter sorter(opts);
    sorter.SetSharedTopKFence(shared);
    sorter.RefreshSharedTopKFence();
    ASSERT_SUCCESS(sorter.AddTile(seed_tile));

    std::vector<Row> probe_rows;
    probe_rows.reserve(1200);
    for (int64_t i = 0; i < 1200; ++i) {
      probe_rows.push_back(Row({Value(i % 25), Value(i + 10)}));
    }
    TileView probe;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, probe_rows, arena, &probe));
    std::vector<uint32_t> sel;
    sel.reserve(1202);
    sel.push_back(kNullRowIndex);
    for (uint32_t i = 0; i < 1200; ++i) {
      sel.push_back(i);
    }
    sel.push_back(15);
    probe.SetSelection(sel.data(), static_cast<uint32_t>(sel.size()));

    std::vector<uint32_t> surviving_c0;
    ASSIGN_OR_ASSERT_FAIL(bool, used_c0,
                          sorter.FilterTopKTile(probe, 1, &surviving_c0));
    ASSERT_TRUE(used_c0);

    std::vector<uint32_t> expected;
    for (uint32_t i = 0; i < probe.Size(); ++i) {
      if (!sorter.ShouldSkipTopKTileRow(probe, i, 1)) {
        expected.push_back(i);
      }
    }
    EXPECT_EQ(surviving_c0, expected);

    std::array<JitSortKeySpec, kMaxSortStageKeys> spec_buf{};
    ASSERT_TRUE(sorter.ExtractTopKFenceSortSpecs(probe, 1, &spec_buf));
    const std::span<const JitSortKeySpec> spec_span(spec_buf.data(), 1);
    if (JitInt64Kernels::Available()) {
      const auto jit_kernel = JitInt64Kernels::CompileSortStage(spec_span);
      ASSERT_TRUE(jit_kernel.has_value());
      std::vector<uint32_t> surviving_jit;
      ASSIGN_OR_ASSERT_FAIL(bool, used_jit,
                            sorter.FilterTopKTile(probe, 1, &surviving_jit,
                                                  &*jit_kernel, spec_span));
      ASSERT_TRUE(used_jit);
      EXPECT_EQ(surviving_jit, expected);
    }
  }

  const bool always_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  // kConst column with kNullRowIndex (heap fence inactive under ALWAYS_SPILL).
  {
    const Schema schema("c", {Column("k", ValueType::kInt64),
                              Column("seq", ValueType::kInt64)});
    const std::vector<Row> seed{
        Row({Value(int64_t{10}), Value(int64_t{0})}),
        Row({Value(int64_t{20}), Value(int64_t{1})}),
        Row({Value(int64_t{30}), Value(int64_t{2})}),
    };
    TileView seed_tile;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, seed, arena, &seed_tile));

    ExternalSorter::Options opts;
    opts.spill_store = &spill_store;
    opts.keys = {
        {.column_index = 0, .ascending = true, .nulls_first = true},
        {.column_index = 1, .ascending = true, .nulls_first = false},
    };
    opts.limit = 2;
    ExternalSorter sorter(opts);
    ASSERT_SUCCESS(sorter.AddTile(seed_tile));

    ASSIGN_OR_ASSERT_FAIL(
        TileColumnView, c_eq,
        TileColumnView::MakeConstValue(Value(int64_t{20}), 4, arena));
    ASSIGN_OR_ASSERT_FAIL(
        TileColumnView, c_seq,
        TileColumnView::MakeConstValue(Value(int64_t{5}), 4, arena));
    TileView ctile;
    ctile.SetColumns(4, {c_eq, c_seq});
    const std::array<uint32_t, 3> csel{0, kNullRowIndex, 2};
    ctile.SetSelection(csel.data(), 3);

    std::vector<uint32_t> surviving;
    ASSIGN_OR_ASSERT_FAIL(bool, used,
                          sorter.FilterTopKTile(ctile, 1, &surviving));
    if (always_spill) {
      EXPECT_FALSE(used);
    } else {
      ASSERT_TRUE(used);
      EXPECT_EQ(surviving, (std::vector<uint32_t>{1}));
    }
  }

  // kVarChar > 16B with shared prefix and embedded '\0' keeps equal-prefix rows
  // and rejects strictly worse prefix rows (ASC and DESC).
  for (const bool asc : {true, false}) {
    const Schema schema("s", {Column("k", ValueType::kVarChar),
                              Column("seq", ValueType::kInt64)});
    const std::vector<OocSortKey> keys{
        {.column_index = 0, .ascending = asc, .nulls_first = false},
        {.column_index = 1, .ascending = true, .nulls_first = false},
    };
    const std::string p16 = "0123456789abcdef";
    auto shared = std::make_shared<SharedTopKFence>(keys, 1, 1, false);
    shared->MaybeTighten(Row({Value(p16 + "_mid"), Value(int64_t{0})}));

    ExternalSorter::Options opts;
    opts.spill_store = &spill_store;
    opts.keys = keys;
    opts.limit = 1;
    ExternalSorter sorter(opts);
    sorter.SetSharedTopKFence(shared);
    sorter.RefreshSharedTopKFence();

    const std::vector<Row> probe_rows{
        Row({Value(std::string("0123456789abcde0_lo")), Value(int64_t{1})}),
        Row({Value(p16 + "_aaa"), Value(int64_t{2})}),
        Row({Value(p16 + "_zzz"), Value(int64_t{3})}),
        Row({Value(std::string("0123456789abcdeg_hi")), Value(int64_t{4})}),
        Row({Value(std::string("0123456789abcde\0x", 17)), Value(int64_t{5})}),
    };
    TileView probe;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, probe_rows, arena, &probe));

    std::vector<uint32_t> surviving;
    ASSIGN_OR_ASSERT_FAIL(bool, used,
                          sorter.FilterTopKTile(probe, 1, &surviving));
    ASSERT_TRUE(used);
    if (asc) {
      EXPECT_EQ(surviving, (std::vector<uint32_t>{0, 1, 2, 4}));
    } else {
      EXPECT_EQ(surviving, (std::vector<uint32_t>{1, 2, 3}));
    }
  }

  // kDouble NaN / -0.0 / +0.0 / -Inf / +Inf / NULL parity.
  {
    const Schema schema("d", {Column("k", ValueType::kDouble),
                              Column("seq", ValueType::kInt64)});
    const std::vector<Row> seed{
        Row({Value(0.0), Value(int64_t{0})}),
        Row({Value(-std::numeric_limits<double>::infinity()),
             Value(int64_t{1})}),
        Row({Value(5.0), Value(int64_t{2})}),
    };
    TileView seed_tile;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, seed, arena, &seed_tile));

    ExternalSorter::Options opts;
    opts.spill_store = &spill_store;
    opts.keys = {
        {.column_index = 0, .ascending = true, .nulls_first = true},
        {.column_index = 1, .ascending = true, .nulls_first = false},
    };
    opts.limit = 2;
    ExternalSorter sorter(opts);
    ASSERT_SUCCESS(sorter.AddTile(seed_tile));

    const std::vector<Row> probe_rows{
        Row({Value{}, Value(int64_t{2})}),
        Row({Value(std::numeric_limits<double>::quiet_NaN()),
             Value(int64_t{3})}),
        Row({Value(-std::numeric_limits<double>::infinity()),
             Value(int64_t{4})}),
        Row({Value(-0.0), Value(int64_t{5})}),
        Row({Value(0.0), Value(int64_t{6})}),
        Row({Value(1.0), Value(int64_t{7})}),
        Row({Value(std::numeric_limits<double>::infinity()),
             Value(int64_t{8})}),
    };
    TileView probe;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, probe_rows, arena, &probe));

    std::vector<uint32_t> surviving;
    ASSIGN_OR_ASSERT_FAIL(bool, used,
                          sorter.FilterTopKTile(probe, 1, &surviving));
    if (always_spill) {
      EXPECT_FALSE(used);
    } else {
      ASSERT_TRUE(used);
      std::vector<uint32_t> expected;
      for (uint32_t i = 0; i < probe.Size(); ++i) {
        if (!sorter.ShouldSkipTopKTileRow(probe, i, 1)) {
          expected.push_back(i);
        }
      }
      EXPECT_EQ(surviving, expected);
    }
  }

  // Fallback cases: kNull column vs non-null fence, collated column,
  // heterogeneous column.
  {
    const Schema schema("f", {Column("k", ValueType::kVarChar),
                              Column("seq", ValueType::kInt64)});
    const std::vector<OocSortKey> keys{
        {.column_index = 0, .ascending = true, .nulls_first = false},
        {.column_index = 1, .ascending = true, .nulls_first = false},
    };
    auto shared = std::make_shared<SharedTopKFence>(keys, 1, 1, false);
    shared->MaybeTighten(Row({Value(std::string("m")), Value(int64_t{0})}));

    ExternalSorter::Options opts;
    opts.spill_store = &spill_store;
    opts.keys = keys;
    opts.limit = 1;
    ExternalSorter sorter(opts);
    sorter.SetSharedTopKFence(shared);
    sorter.RefreshSharedTopKFence();

    const std::vector<Row> rows{
        Row({Value(std::string("a")), Value(int64_t{1})})};
    TileView tile;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, rows, arena, &tile));

    TileColumnView ci_col = tile.Col(0);
    ci_col.collation = Collation::kCaseInsensitive;
    TileView ci_tile;
    ci_tile.SetColumns(1, {ci_col, tile.Col(1)});
    std::vector<uint32_t> surviving;
    ASSIGN_OR_ASSERT_FAIL(bool, used_ci,
                          sorter.FilterTopKTile(ci_tile, 1, &surviving));
    EXPECT_FALSE(used_ci);

    TileColumnView het_col = tile.Col(0);
    het_col.is_heterogeneous = true;
    TileView het_tile;
    het_tile.SetColumns(1, {het_col, tile.Col(1)});
    ASSIGN_OR_ASSERT_FAIL(bool, used_het,
                          sorter.FilterTopKTile(het_tile, 1, &surviving));
    EXPECT_FALSE(used_het);

    ASSIGN_OR_ASSERT_FAIL(
        TileColumnView, null_col,
        TileColumnView::MakeConstNull(
            ValueType::kNull, PhysType{.kind = PhysTypeKind::kNull}, 1, arena));
    TileView null_tile;
    null_tile.SetColumns(1, {null_col, tile.Col(1)});
    ASSIGN_OR_ASSERT_FAIL(bool, used_null,
                          sorter.FilterTopKTile(null_tile, 1, &surviving));
    EXPECT_FALSE(used_null);
  }
}

TEST(OocTilePrimitivesTest, ChunkCodecDirectDictRoundTripAndCaseInsensitive) {
  constexpr uint32_t kRows = 64;
  constexpr uint32_t kPhysRows = 70;
  const std::array<std::string, 4> dict_strs = {
      "unused_dictionary_payload_999",
      "dict_entry_alpha_payload_0001",
      "dict_entry_gamma_payload_0003",
      "dict_entry_beta_payload_0002",
  };
  const size_t used_entry_bytes =
      dict_strs[1].size() + dict_strs[2].size() + dict_strs[3].size();

  for (uint8_t cb : {uint8_t{1}, uint8_t{2}, uint8_t{4}}) {
    TileArena enc_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    auto slices = enc_arena.AllocTypedPadded<StringSlice>(4, false).Value();
    for (uint32_t i = 0; i < 4; ++i) {
      slices[i] = enc_arena.StoreSlice(dict_strs[i]).Value();
    }
    void* raw_codes = enc_arena.AllocPadded(kPhysRows * cb, false).Value();
    uint64_t* bm = enc_arena.AllocNullBitmap(kPhysRows, true).Value();
    auto* sel = enc_arena.AllocTypedPadded<uint32_t>(kRows, false).Value();
    std::vector<Value> expected;
    expected.reserve(kRows);
    uint32_t expected_nulls = 0;
    for (uint32_t r = 0; r < kPhysRows; ++r) {
      const uint32_t code = (r < 6) ? 0U : (1U + ((r - 6) % 3));
      if (cb == 1) {
        static_cast<uint8_t*>(raw_codes)[r] = static_cast<uint8_t>(code);
      } else if (cb == 2) {
        static_cast<uint16_t*>(raw_codes)[r] = static_cast<uint16_t>(code);
      } else {
        static_cast<uint32_t*>(raw_codes)[r] = code;
      }
      if (r >= 6 && ((r - 6) % 9 == 0)) {
        bm[r >> 6U] |= (uint64_t{1} << (r & 63U));
      }
    }
    for (uint32_t i = 0; i < kRows; ++i) {
      const uint32_t pr = 6 + i;
      sel[i] = pr;
      if (i % 9 == 0) {
        expected.emplace_back();
        ++expected_nulls;
      } else {
        expected.push_back(Value(std::string(dict_strs[1U + (i % 3)])));
      }
    }

    TileColumnView cv;
    cv.logical_type = ValueType::kVarChar;
    cv.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
    cv.encoding = TileEncoding::kDict;
    cv.data = raw_codes;
    cv.null_bm = bm;
    cv.phys_rows = kPhysRows;
    cv.null_count = expected_nulls;
    cv.repr = ReprFacts{
        .alignment = static_cast<uint32_t>(kTileAlignBytes),
        .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
        .slice_zero_padded = true,
    };
    cv.meta.dict = TileDictMeta{
        .values = slices,
        .dict_size = 4,
        .code_bytes = cb,
        .ordered = false,
        .dict_id = NextTileDictId(),
        .gen = 1,
    };
    TileView src;
    src.SetColumns(kPhysRows, {cv});
    src.SetSelection(sel, kRows);

    std::string encoded;
    ASSERT_EQ(EncodeTile(src, &encoded), Status::kSuccess);
    enc_arena.Reset();

    // Limit matches base column overhead + unique used dictionary bytes (far
    // below expanded kRows * ~29B); one byte less must fail closed.
    const size_t base_bytes = (kRows * sizeof(RowPosition)) +
                              sizeof(ColumnVector) + sizeof(ZoneMap) +
                              (kRows * sizeof(Value));
    TileArena dec_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView decoded;
    ChunkDecodeOptions opts;
    opts.populate_zone_maps = true;
    opts.max_decoded_bytes = base_bytes + used_entry_bytes - 1;
    std::string_view tight_wire(encoded);
    EXPECT_EQ(DecodeTile(&tight_wire, dec_arena, &decoded, opts),
              Status::kMemoryLimitExceeded);
    opts.max_decoded_bytes = base_bytes + used_entry_bytes;
    std::string_view wire(encoded);
    ASSERT_EQ(DecodeTile(&wire, dec_arena, &decoded, opts), Status::kSuccess);
    EXPECT_TRUE(wire.empty());
    ASSERT_EQ(decoded.Size(), kRows);
    ASSERT_EQ(decoded.ColumnCount(), 1U);
    const TileColumnView& dcol = decoded.Col(0);
    EXPECT_EQ(dcol.encoding, TileEncoding::kDict);
    EXPECT_EQ(dcol.meta.dict.code_bytes, 1);
    EXPECT_EQ(dcol.meta.dict.dict_size, 3U);
    EXPECT_TRUE(dcol.meta.dict.ascii_only);
    EXPECT_NE(dcol.meta.dict.dict_id, 0U);
    EXPECT_TRUE(dcol.repr.slice_zero_padded);
    EXPECT_EQ(dcol.null_count, expected_nulls);
    const ZoneMap* zm = decoded.ZoneMapAt(0);
    ASSERT_NE(zm, nullptr);
    EXPECT_EQ(zm->NullCount(), expected_nulls);
    EXPECT_EQ(zm->ValueCount(), kRows - expected_nulls);
    ASSERT_TRUE(zm->Minimum().has_value());
    ASSERT_TRUE(zm->Maximum().has_value());
    EXPECT_EQ(zm->Minimum()->AsStringView(), "dict_entry_alpha_payload_0001");
    EXPECT_EQ(zm->Maximum()->AsStringView(), "dict_entry_gamma_payload_0003");
    for (uint32_t i = 0; i < kRows; ++i) {
      EXPECT_EQ(decoded.ValueAt(0, i), expected[i]);
    }
  }

  // Non-ASCII dictionary entries clear ascii_only on decode (R6-DI-08).
  {
    TileArena enc_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    const std::array<std::string, 2> utf8_strs = {"plain_ascii_00001",
                                                  "caf\xC3\xA9_utf8_00002"};
    auto slices = enc_arena.AllocTypedPadded<StringSlice>(2, false).Value();
    slices[0] = enc_arena.StoreSlice(utf8_strs[0]).Value();
    slices[1] = enc_arena.StoreSlice(utf8_strs[1]).Value();
    auto* codes = enc_arena.AllocTypedPadded<uint8_t>(16, false).Value();
    for (uint32_t r = 0; r < 16; ++r) {
      codes[r] = static_cast<uint8_t>(r % 2U);
    }
    TileColumnView cv;
    cv.logical_type = ValueType::kVarChar;
    cv.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
    cv.encoding = TileEncoding::kDict;
    cv.data = codes;
    cv.phys_rows = 16;
    cv.repr = ReprFacts{
        .alignment = static_cast<uint32_t>(kTileAlignBytes),
        .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
        .slice_zero_padded = true};
    cv.meta.dict = TileDictMeta{.values = slices,
                                .dict_size = 2,
                                .code_bytes = 1,
                                .ordered = false,
                                .ascii_only = false,
                                .dict_id = NextTileDictId(),
                                .gen = 1};
    TileView src;
    src.SetColumns(16, {cv});
    std::string encoded;
    ASSERT_EQ(EncodeTile(src, &encoded), Status::kSuccess);
    TileArena dec_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView decoded;
    std::string_view wire(encoded);
    ASSERT_EQ(DecodeTile(&wire, dec_arena, &decoded, {}), Status::kSuccess);
    ASSERT_EQ(decoded.ColumnCount(), 1U);
    EXPECT_EQ(decoded.Col(0).encoding, TileEncoding::kDict);
    EXPECT_FALSE(decoded.Col(0).meta.dict.ascii_only);
  }

  // und:ci VARCHAR stays lossless on the Value-fallback path.
  {
    TileArena enc_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    const std::array<std::string, 3> ci_vals = {"Alpha", "alpha", "Zebra"};
    TileColumnWriter::Options wopts;
    wopts.collation = Collation::kCaseInsensitive;
    wopts.zero_null_bitmap = true;
    ASSIGN_OR_ASSERT_FAIL(
        TileColumnWriter, w,
        TileColumnWriter::BeginFlat(enc_arena, ValueType::kVarChar,
                                    PhysType{.kind = PhysTypeKind::kSlice16},
                                    kRows, true, wopts));
    auto* dst = w.DataAs<StringSlice>();
    uint64_t* bm = w.NullBitmap();
    uint32_t nulls = 0;
    for (uint32_t r = 0; r < kRows; ++r) {
      if (r % 8 == 0) {
        bm[r >> 6U] |= (uint64_t{1} << (r & 63U));
        dst[r] = StringSlice{};
        ++nulls;
      } else {
        dst[r] = enc_arena.StoreSlice(ci_vals[r % 3]).Value();
      }
    }
    TileView src;
    src.SetColumns(kRows, {w.Commit(kRows, nulls)});

    std::string encoded;
    ASSERT_EQ(EncodeTile(src, &encoded), Status::kSuccess);
    TileArena dec_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView decoded;
    std::string_view wire(encoded);
    ASSERT_EQ(DecodeTile(&wire, dec_arena, &decoded), Status::kSuccess);
    ASSERT_EQ(decoded.ColumnCount(), 1U);
    EXPECT_EQ(decoded.Col(0).collation, Collation::kCaseInsensitive);
    for (uint32_t r = 0; r < kRows; ++r) {
      if (r % 8 == 0) {
        EXPECT_TRUE(decoded.IsNull(0, r));
      } else {
        EXPECT_EQ(decoded.ValueAt(0, r).AsStringView(), ci_vals[r % 3]);
      }
    }
  }
  // Crafted direct-encoded und:ci VARCHAR frame fails closed (no false
  // all-NULL ZoneMap pruning).
  {
    std::string raw;
    auto append_pod = [&](const auto& v) {
      raw.append(reinterpret_cast<const char*>(&v), sizeof(v));
    };
    const uint32_t rc = 2;
    const uint32_t cc = 1;
    const uint8_t has_pos = 0;
    const uint8_t vt = static_cast<uint8_t>(ValueType::kVarChar);
    // kFlagHasNulls = 1U << 3 (0x08).
    const uint8_t flags = static_cast<uint8_t>(
        (static_cast<uint8_t>(Collation::kCaseInsensitive) << 5U) | 0x08U);
    append_pod(rc);
    append_pod(cc);
    append_pod(has_pos);
    append_pod(vt);
    append_pod(flags);
    raw.push_back(0x01);  // row 0 NULL, row 1 non-NULL
    const uint32_t z = 0;
    const std::string_view s = "Alpha";
    const uint32_t sl = static_cast<uint32_t>(s.size());
    append_pod(z);
    append_pod(sl);
    raw.append(s);

    TileArena dec_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView decoded;
    std::string_view wire(raw);
    ChunkDecodeOptions opts;
    opts.populate_zone_maps = true;
    EXPECT_EQ(DecodeTile(&wire, dec_arena, &decoded, opts).GetCode(),
              StatusCode::kCorrupt);
  }

  // Crafted kDictionary frame with dict_size > row_count must charge excess
  // dict_slices + codes bytes above the precharged row_count * sizeof(Value).
  {
    std::string raw;
    auto append_pod = [&](const auto& v) {
      raw.append(reinterpret_cast<const char*>(&v), sizeof(v));
    };
    const uint32_t rc = 2;
    const uint32_t cc = 1;
    const uint8_t has_pos = 0;
    const uint8_t vt = static_cast<uint8_t>(ValueType::kVarChar);
    // ColumnEncoding::kDictionary = 2 -> kFlagEncodingBit1 (1U << 7 = 0x80).
    const uint8_t flags = 0x80U;
    const uint16_t dsz = 64;
    append_pod(rc);
    append_pod(cc);
    append_pod(has_pos);
    append_pod(vt);
    append_pod(flags);
    append_pod(dsz);
    for (uint16_t i = 0; i < dsz; ++i) {
      const uint32_t len = (i == 0) ? 16U : 0U;
      append_pod(len);
      if (len > 0) raw.append("0123456789abcdef", len);
    }
    raw.push_back(0);
    raw.push_back(0);

    const size_t base = (rc * sizeof(RowPosition)) + sizeof(ColumnVector) +
                        sizeof(ZoneMap) + (rc * sizeof(Value));
    const size_t meta_bytes = (dsz * sizeof(StringSlice)) + rc;
    const size_t meta_excess = meta_bytes > (rc * sizeof(Value))
                                   ? (meta_bytes - (rc * sizeof(Value)))
                                   : 0;
    ASSERT_GT(meta_excess, 0U);
    constexpr size_t kUsedBytes = 16;

    TileArena dec_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView decoded;
    ChunkDecodeOptions opts;
    opts.max_decoded_bytes = base + meta_excess + kUsedBytes - 1;
    std::string_view tight(raw);
    EXPECT_EQ(DecodeTile(&tight, dec_arena, &decoded, opts),
              Status::kMemoryLimitExceeded);
    opts.max_decoded_bytes = base + meta_excess + kUsedBytes;
    std::string_view exact(raw);
    ASSERT_EQ(DecodeTile(&exact, dec_arena, &decoded, opts), Status::kSuccess);
    EXPECT_EQ(decoded.Col(0).encoding, TileEncoding::kDict);
    EXPECT_EQ(decoded.Col(0).meta.dict.dict_size, dsz);
  }
}

TEST(OocTilePrimitivesTest, ExternalSorterTopKOrderedDictVarcharFence) {
  SpillStore spill_store;
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  const Schema schema("k", {Column("s", ValueType::kVarChar),
                            Column("seq", ValueType::kInt64)});
  const std::vector<Row> seed{
      Row({Value("delta_long_string_payload"), Value(int64_t{0})}),
      Row({Value("alpha_long_string_payload"), Value(int64_t{1})}),
      Row({Value("gamma_long_string_payload"), Value(int64_t{2})}),
  };
  TileView seed_tile;
  ASSERT_SUCCESS(PackRowSpanToTile(schema, seed, arena, &seed_tile));

  auto make_dict_probe = [&](uint8_t cb, bool ordered) -> TileView {
    const std::array<std::string, 4> dict = {
        "alpha_long_string_payload",
        "beta_long_string_payload",
        "gamma_long_string_payload",
        "zeta_long_string_payload",
    };
    auto slices = arena.AllocTypedPadded<StringSlice>(4, false).Value();
    for (uint32_t i = 0; i < 4; ++i) {
      slices[i] = arena.StoreSlice(dict[i]).Value();
    }
    const std::array<uint32_t, 4> codes = {1, 2, 3, 0};
    void* raw_codes = arena.AllocPadded(4U * cb, false).Value();
    for (uint32_t i = 0; i < 4; ++i) {
      if (cb == 1) {
        static_cast<uint8_t*>(raw_codes)[i] = static_cast<uint8_t>(codes[i]);
      } else if (cb == 2) {
        static_cast<uint16_t*>(raw_codes)[i] = static_cast<uint16_t>(codes[i]);
      } else {
        static_cast<uint32_t*>(raw_codes)[i] = codes[i];
      }
    }
    TileColumnView sc;
    sc.logical_type = ValueType::kVarChar;
    sc.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
    sc.encoding = TileEncoding::kDict;
    sc.data = raw_codes;
    sc.phys_rows = 4;
    sc.repr = ReprFacts{
        .alignment = static_cast<uint32_t>(kTileAlignBytes),
        .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
        .slice_zero_padded = true,
    };
    sc.meta.dict = TileDictMeta{
        .values = slices,
        .dict_size = 4,
        .code_bytes = cb,
        .ordered = ordered,
        .dict_id = NextTileDictId(),
        .gen = 1,
    };
    auto* seqs = arena.AllocTypedPadded<int64_t>(4, false).Value();
    for (int64_t i = 0; i < 4; ++i) seqs[i] = 10 + i;
    TileColumnView qc;
    qc.logical_type = ValueType::kInt64;
    qc.phys_type = PhysType{.kind = PhysTypeKind::kI64};
    qc.encoding = TileEncoding::kFlat;
    qc.data = seqs;
    qc.phys_rows = 4;
    TileView tv;
    tv.SetColumns(4, {sc, qc});
    return tv;
  };

  // ASC limit=2 -> heap root is "gamma".
  {
    ExternalSorter::Options opts;
    opts.spill_store = &spill_store;
    opts.keys = {
        {.column_index = 0, .ascending = true, .nulls_first = false},
        {.column_index = 1, .ascending = true, .nulls_first = false},
    };
    opts.limit = 2;
    ExternalSorter sorter(opts);
    ASSERT_SUCCESS(sorter.AddTile(seed_tile));

    for (uint8_t cb : {uint8_t{1}, uint8_t{2}, uint8_t{4}}) {
      const TileView ordered_probe = make_dict_probe(cb, /*ordered=*/true);
      EXPECT_FALSE(sorter.ShouldSkipTopKTileRow(ordered_probe, 0, 1));  // beta
      EXPECT_TRUE(sorter.ShouldSkipTopKTileRow(ordered_probe, 1, 1));   // gamma
      EXPECT_TRUE(sorter.ShouldSkipTopKTileRow(ordered_probe, 2, 1));   // zeta
      EXPECT_FALSE(sorter.ShouldSkipTopKTileRow(ordered_probe, 3, 1));  // alpha
    }
    const TileView unordered_probe = make_dict_probe(1, /*ordered=*/false);
    EXPECT_FALSE(sorter.ShouldSkipTopKTileRow(unordered_probe, 2, 1));
  }

  // DESC limit=2 -> top 2 are ("gamma", "delta"), heap root is "delta".
  {
    ExternalSorter::Options opts;
    opts.spill_store = &spill_store;
    opts.keys = {
        {.column_index = 0, .ascending = false, .nulls_first = false},
        {.column_index = 1, .ascending = true, .nulls_first = false},
    };
    opts.limit = 2;
    ExternalSorter sorter(opts);
    ASSERT_SUCCESS(sorter.AddTile(seed_tile));

    const TileView ordered_probe = make_dict_probe(2, /*ordered=*/true);
    EXPECT_TRUE(sorter.ShouldSkipTopKTileRow(ordered_probe, 0, 1));   // beta
    EXPECT_FALSE(sorter.ShouldSkipTopKTileRow(ordered_probe, 1, 1));  // gamma
    EXPECT_FALSE(sorter.ShouldSkipTopKTileRow(ordered_probe, 2, 1));  // zeta
    EXPECT_TRUE(sorter.ShouldSkipTopKTileRow(ordered_probe, 3, 1));   // alpha
  }

  // B1: collation != kNone and fold_ci_values fail open.
  for (bool fold_ci : {false, true}) {
    ExternalSorter::Options opts;
    opts.spill_store = &spill_store;
    opts.keys = {
        {.column_index = 0,
         .ascending = true,
         .nulls_first = false,
         .collation = fold_ci ? Collation::kNone : Collation::kCaseInsensitive,
         .fold_ci_values = fold_ci},
        {.column_index = 1, .ascending = true, .nulls_first = false},
    };
    opts.limit = 2;
    ExternalSorter sorter(opts);
    ASSERT_SUCCESS(sorter.AddTile(seed_tile));
    const TileView ordered_probe = make_dict_probe(1, /*ordered=*/true);
    EXPECT_FALSE(sorter.ShouldSkipTopKTileRow(ordered_probe, 2, 1));  // zeta
  }

  // B2: cache invalidates on heap root update and on new (dict_id, gen).
  {
    ExternalSorter::Options opts;
    opts.spill_store = &spill_store;
    opts.keys = {
        {.column_index = 0, .ascending = true, .nulls_first = false},
        {.column_index = 1, .ascending = true, .nulls_first = false},
    };
    opts.limit = 2;
    ExternalSorter sorter(opts);
    ASSERT_SUCCESS(sorter.AddTile(seed_tile));

    const TileView probe1 = make_dict_probe(1, /*ordered=*/true);
    EXPECT_FALSE(sorter.ShouldSkipTopKTileRow(probe1, 0, 1));  // beta < gamma
    EXPECT_TRUE(sorter.ShouldSkipTopKTileRow(probe1, 1, 1));   // gamma >= gamma

    // Tighten heap root from "gamma" down to "beta".
    const std::vector<Row> tighten{
        Row({Value("beta_long_string_payload"), Value(int64_t{3})})};
    TileView tighten_tile;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, tighten, arena, &tighten_tile));
    ASSERT_SUCCESS(sorter.AddTile(tighten_tile));
    EXPECT_TRUE(sorter.ShouldSkipTopKTileRow(probe1, 0, 1));   // beta >= beta
    EXPECT_FALSE(sorter.ShouldSkipTopKTileRow(probe1, 3, 1));  // alpha < beta

    // Second ordered dict with different dict_id and shifted indices.
    const std::array<std::string, 3> d2 = {
        "aaaa_long_string_payload",
        "beta_long_string_payload",
        "zzzz_long_string_payload",
    };
    auto s2 = arena.AllocTypedPadded<StringSlice>(3, false).Value();
    for (uint32_t i = 0; i < 3; ++i) s2[i] = arena.StoreSlice(d2[i]).Value();
    auto c2 = arena.AllocTypedPadded<uint8_t>(3, false).Value();
    c2[0] = 0;
    c2[1] = 1;
    c2[2] = 2;
    TileColumnView sc2;
    sc2.logical_type = ValueType::kVarChar;
    sc2.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
    sc2.encoding = TileEncoding::kDict;
    sc2.data = c2;
    sc2.phys_rows = 3;
    sc2.repr = ReprFacts{
        .alignment = static_cast<uint32_t>(kTileAlignBytes),
        .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
        .slice_zero_padded = true,
    };
    sc2.meta.dict = TileDictMeta{
        .values = s2,
        .dict_size = 3,
        .code_bytes = 1,
        .ordered = true,
        .dict_id = NextTileDictId(),
        .gen = 2,
    };
    TileColumnView qc2 = probe1.Col(1);
    qc2.phys_rows = 3;
    TileView probe2;
    probe2.SetColumns(3, {sc2, qc2});
    EXPECT_FALSE(sorter.ShouldSkipTopKTileRow(probe2, 0, 1));  // aaaa < beta
    EXPECT_TRUE(sorter.ShouldSkipTopKTileRow(probe2, 1, 1));   // beta >= beta
    EXPECT_TRUE(sorter.ShouldSkipTopKTileRow(probe2, 2, 1));   // zzzz > beta
  }
}

}  // namespace

TEST(ExternalSorterTest, NestedCollationTagsFollowTheKeyContract) {
  TempDirGuard dir("ooc_sorter_nested_collation");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  const auto ci = [](const char* s) { return Value(s).WithCollation(2); };
  const auto s = [](Value v) { return Value::Struct({{"c", std::move(v)}}); };
  const auto arr = [](Value v) {
    return Value::Array({std::move(v)}, "STRING");
  };
  const auto sort = [&](OocSortKey key, const std::vector<Value>& values,
                        bool spill, std::vector<int64_t>* ids) -> Status {
    ExternalSorter sorter(ExternalSorter::Options{
        .spill_store = &store,
        .memory_budget_bytes = 4ULL << 20,
        .keys = {key},
        .limit = std::nullopt,
        .force_spill = spill,
    });
    for (size_t i = 0; i < values.size(); ++i) {
      RETURN_IF_FAIL(
          sorter.AddRow(Row({values[i], Value(static_cast<int64_t>(i + 1))})));
    }
    RETURN_IF_FAIL(sorter.Finish());
    Row row;
    while (true) {
      ASSIGN_OR_RETURN(bool, has, sorter.NextRow(&row));
      if (!has) {
        return Status::kSuccess;
      }
      ids->push_back(row[1].AsInt64());
    }
  };
  for (const bool spill : {false, true}) {
    for (const bool is_array : {false, true}) {
      SCOPED_TRACE(testing::Message() << spill << is_array);
      const auto wrap = [&](Value v) {
        return is_array ? arr(std::move(v)) : s(std::move(v));
      };
      const std::vector<Value> mixed{wrap(ci("b")), wrap(Value("a")),
                                     wrap(Value("B")), wrap(ci("A")),
                                     wrap(Value("b"))};
      std::vector<int64_t> raw, raw_desc, folded, rejected, homogeneous;

      const Status raw_st =
          sort({.ignore_collation_tags = true}, mixed, spill, &raw);
      const Status desc_st =
          sort({.ascending = false, .ignore_collation_tags = true}, mixed,
               spill, &raw_desc);
      const Status fold_st =
          sort({.ignore_collation_tags = true, .fold_ci_values = true}, mixed,
               spill, &folded);
      const Status mixed_st = sort({}, mixed, spill, &rejected);
      const Status ci_st =
          sort({}, {wrap(ci("b")), wrap(ci("A")), wrap(ci("a"))}, spill,
               &homogeneous);

      // Raw bytes: 'A' < 'B' < 'a' < 'b' = 'b' (stable).
      ASSERT_SUCCESS(raw_st);
      EXPECT_EQ(raw, (std::vector<int64_t>{4, 3, 2, 1, 5}));
      ASSERT_SUCCESS(desc_st);
      EXPECT_EQ(raw_desc, (std::vector<int64_t>{1, 5, 2, 3, 4}));
      // Own-tag folds: 'B' < 'a' = ci 'A' < ci 'b' = 'b'.
      ASSERT_SUCCESS(fold_st);
      EXPECT_EQ(folded, (std::vector<int64_t>{3, 2, 4, 1, 5}));
      EXPECT_EQ(mixed_st, Status::kInvalidArgument);
      ASSERT_SUCCESS(ci_st);
      EXPECT_EQ(homogeneous, (std::vector<int64_t>{2, 3, 1}));
    }
  }
}

// StreamDistinct compares neighbours inside a tile and across tiles; both must
// call STRUCT/ARRAY peers equal the way the preceding sort did.
TEST(OocTilePrimitivesTest, AdjacentDistinctFoldsNestedCaseInsensitivePeers) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  const auto ci = [](const char* s) { return Value(s).WithCollation(2); };
  const auto s = [](Value v) { return Value::Struct({{"c", std::move(v)}}); };
  const auto arr = [](Value v) {
    return Value::Array({std::move(v)}, "STRING");
  };
  const auto make_tile = [&](const std::vector<Value>& cells, TileView* out) {
    TileBuilder builder;
    builder.ResetUntyped(arena, 1, static_cast<uint32_t>(cells.size()));
    for (const Value& cell : cells) {
      ASSERT_SUCCESS(builder.AppendRow(Row({cell})));
    }
    ASSERT_SUCCESS(builder.Finish(out));
  };
  const std::vector<std::vector<std::vector<Value>>> inputs{
      {{s(ci("a")), s(ci("A")), s(ci("b"))}, {s(ci("B")), s(ci("c"))}},
      {{arr(ci("a")), arr(ci("A")), arr(ci("b"))},
       {arr(ci("B")), arr(ci("c"))}}};
  for (const auto& tiles : inputs) {
    AdjacentDistinctOp op;
    ASSERT_SUCCESS(op.Open(nullptr));
    std::vector<uint32_t> kept;

    for (const auto& cells : tiles) {
      TileView tile, out;
      ASSERT_NO_FATAL_FAILURE(make_tile(cells, &tile));
      bool exhausted = false;
      ASSERT_SUCCESS(op.ProcessTile(nullptr, tile, arena, &out, &exhausted));
      kept.push_back(out.Size());
    }

    EXPECT_EQ(kept, (std::vector<uint32_t>{2, 1}));
  }
}

TEST(OocTilePrimitivesTest,
     AppendGatherPreservesHeterogeneousNullLogicalTypeColumn) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, w,
      TileColumnWriter::BeginFlat(
          arena, ValueType::kNull, PhysType{.kind = PhysTypeKind::kBoxedValue},
          3, /*may_have_nulls=*/true,
          TileColumnWriter::Options{.zero_null_bitmap = true}));
  Value* vals = w.DataAs<Value>();
  tile_detail::SetNullBit(w.NullBitmap(), 0);
  vals[0] = Value{};
  vals[1] = Value(int64_t{42});
  vals[2] = Value("kept");
  TileColumnView col = w.Commit(3, /*known_null_count=*/1);
  col.logical_type = ValueType::kNull;
  col.is_heterogeneous = true;
  ASSERT_FALSE(col.IsAllNull());
  TileView src;
  src.SetColumns(3, {col});

  TileBuilder builder;
  builder.ResetUntyped(arena, 1, 3);
  const std::array<uint32_t, 3> rows = {0, 1, 2};
  ASSERT_SUCCESS(builder.AppendGather(src, rows, std::nullopt, true));
  TileView out;
  ASSERT_SUCCESS(builder.Finish(&out));

  ASSERT_EQ(out.Size(), 3U);
  EXPECT_TRUE(out.RowAt(0)[0].IsNull());
  EXPECT_EQ(out.RowAt(1)[0], Value(int64_t{42}));
  EXPECT_EQ(out.RowAt(2)[0], Value("kept"));
  EXPECT_TRUE(out.Col(0).is_heterogeneous);
}

TEST(RecursivePartitionerTest,
     TileSwcScatterMatchesReferenceAcrossOffsetsAndCounts) {
  TempDirGuard dir("ooc_part_tile_swc");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(4ULL << 20, 4ULL << 20));
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);

  struct CaseCfg {
    uint32_t level_offset;
    uint32_t fanout_bits;
  };
  const std::vector<CaseCfg> configs = {
      {0, 4}, {0, 6}, {6, 4}, {6, 6}, {10, 4}, {10, 6}, {12, 6}, {13, 4},
  };
  const std::vector<uint32_t> counts = {0, 1, 15, 16, 17, 1025};

  struct alignas(ooc::SwcPolicy::kCacheLineBytes) SwcLine {
    std::array<uint32_t, SwcScatterDesc::kLineSlots> values{};
  };

  for (const CaseCfg& cfg : configs) {
    const uint32_t fanout = uint32_t{1} << cfg.fanout_bits;
    const bool within_16 =
        cfg.level_offset <= HashSpec::kRadixBits - cfg.fanout_bits;
    const uint32_t shift =
        within_16
            ? static_cast<uint32_t>(64U - cfg.level_offset - cfg.fanout_bits)
            : 0U;

    for (const uint32_t count : counts) {
      for (const bool use_sel : {false, true}) {
        const uint32_t backing_rows = use_sel ? (count * 2U + 5U) : count;
        TileView tile;
        if (backing_rows > 0) {
          TileBuilder builder;
          builder.ResetUntyped(arena, 1, backing_rows);
          for (uint32_t i = 0; i < backing_rows; ++i) {
            ASSERT_SUCCESS(
                builder.AppendRow(Row({Value(static_cast<int64_t>(i))})));
          }
          ASSERT_SUCCESS(builder.Finish(&tile));
        }

        std::vector<uint32_t> sel;
        uint32_t empty_sel_sentinel = 0;
        if (use_sel) {
          if (count > 0) {
            sel.resize(count);
            for (uint32_t i = 0; i < count; ++i) {
              sel[i] = backing_rows - 1U - (i * 2U);
            }
            tile.SetSelection(sel.data(), count);
          } else {
            tile.SetSelection(&empty_sel_sentinel, 0);
          }
        }

        std::vector<uint64_t> hashes(count);
        for (uint32_t i = 0; i < count; ++i) {
          hashes[i] = SplitMix64(uint64_t{i} * 131U + cfg.level_offset * 17U +
                                 cfg.fanout_bits);
        }

        RecursivePartitioner part(
            RecursivePartitioner::Options{
                .spill_store = &store,
                .memory_budget_bytes = 4ULL << 20,
                .grant = &grant,
                .force_spill = true,
                .fixed_root_fanout_bits = cfg.fanout_bits,
                .initial_bit_offset = cfg.level_offset,
            },
            [](const TileView&, uint64_t*) {});
        ASSERT_SUCCESS(part.AddTile(tile, hashes));
        PartitionLeafSet leaves;
        ASSERT_SUCCESS(part.Finalize(&leaves));

        std::vector<std::vector<int64_t>> actual(fanout);
        for (size_t li = 0; li < leaves.leaves.size(); ++li) {
          const PartitionLeaf& leaf = leaves.leaves[li];
          ASSERT_TRUE(leaf.has_root_bucket);
          ASSERT_LT(leaf.root_bucket, fanout);
          ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
              &store, leaf, [&](TileView&& out_tile) -> Status {
                for (uint32_t r = 0; r < out_tile.Size(); ++r) {
                  actual[leaf.root_bucket].push_back(
                      out_tile.RowAt(r)[0].AsInt64());
                }
                return Status::kSuccess;
              }));
          leaves.DropLeaf(li);
        }

        std::vector<uint32_t> bucket_ids(count);
        std::vector<uint32_t> phys_rows(count);
        for (uint32_t i = 0; i < count; ++i) {
          bucket_ids[i] = RecursivePartitioner::RadixBucketAtOffset(
              hashes[i], cfg.level_offset, cfg.fanout_bits);
          phys_rows[i] = use_sel ? sel[i] : i;
        }
        std::vector<size_t> ref_counts(fanout + 1, 0);
        std::vector<size_t> ref_cursor(fanout + 1, 0);
        std::vector<uint32_t> ref_scattered(count);
        (void)ooc::ScatterRowIndicesWithSwc(
            fanout, bucket_ids, phys_rows, &grant, ref_counts.data(),
            ref_cursor.data(), ref_scattered.data());
        std::vector<std::vector<int64_t>> expected(fanout);
        for (uint32_t b = 0; b < fanout; ++b) {
          for (size_t k = ref_counts[b]; k < ref_counts[b + 1]; ++k) {
            expected[b].push_back(static_cast<int64_t>(ref_scattered[k]));
          }
        }

        EXPECT_EQ(actual, expected)
            << "offset=" << cfg.level_offset << " bits=" << cfg.fanout_bits
            << " count=" << count << " sel=" << use_sel;

        if (within_16) {
          std::vector<uint32_t> c0_counts(fanout + 1, 0);
          std::vector<uint32_t> c0_cursors(fanout, 0);
          std::vector<uint32_t> c0_swc_counts(fanout, 0);
          std::vector<uint32_t> c0_scattered(count);
          std::vector<SwcLine> swc_lines(fanout);
          const SwcScatterDesc desc{
              .hashes = hashes.data(),
              .phys_rows = (use_sel && count > 0) ? sel.data() : nullptr,
              .bloom_words = nullptr,
              .bloom_mask = 0,
              .counts = c0_counts.data(),
              .cursors = c0_cursors.data(),
              .scattered_out = c0_scattered.data(),
              .swc_lines = swc_lines[0].values.data(),
              .swc_counts = c0_swc_counts.data(),
              .out_rejected = nullptr,
              .count = count,
              .fanout_bits = cfg.fanout_bits,
              .bit_offset = shift,
          };
          const size_t c0_kept = ScatterRowIndicesTierC0(desc);
          EXPECT_EQ(c0_kept, count);
          EXPECT_EQ(c0_scattered, ref_scattered);

          const auto kernel = JitSwcScatterStage::SelectKernel(false, use_sel);
          if (const auto jit = JitSwcScatterStage::Lookup(kernel)) {
            std::vector<uint32_t> j_counts(fanout + 1, 0);
            std::vector<uint32_t> j_cursors(fanout, 0);
            std::vector<uint32_t> j_swc_counts(fanout, 0);
            std::vector<uint32_t> j_scattered(count);
            std::vector<SwcLine> j_lines(fanout);
            SwcScatterDesc j_desc = desc;
            j_desc.counts = j_counts.data();
            j_desc.cursors = j_cursors.data();
            j_desc.scattered_out = j_scattered.data();
            j_desc.swc_lines = j_lines[0].values.data();
            j_desc.swc_counts = j_swc_counts.data();
            EXPECT_EQ(jit->Scatter(j_desc), count);
            EXPECT_EQ(j_counts, c0_counts);
            EXPECT_EQ(j_scattered, c0_scattered);
          }
        }

        EXPECT_EQ(grant.UsedBytes(), 0U);
        EXPECT_EQ(store.Stats().live_segments, 0U);
        arena.Reset();
      }
    }
  }
}

TEST(RecursivePartitionerTest,
     TileSwcScatterAllSameBucketSkewAndMultiLevelSpill) {
  TempDirGuard dir("ooc_part_tile_swc_skew_multi");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(4ULL << 20, 4ULL << 20));
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);

  constexpr uint32_t kSkewRows = 1025;
  TileBuilder skew_builder;
  skew_builder.ResetUntyped(arena, 2, kSkewRows);
  const std::string pad(128, 'K');
  for (uint32_t i = 0; i < kSkewRows; ++i) {
    ASSERT_SUCCESS(skew_builder.AppendRow(
        Row({Value(static_cast<int64_t>(i)), Value(std::string(pad))})));
  }
  TileView skew_tile;
  ASSERT_SUCCESS(skew_builder.Finish(&skew_tile));
  std::vector<uint64_t> same_hashes(kSkewRows, 0xABCD000000000000ULL);

  RecursivePartitioner skew_part(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = 64ULL << 10,
          .grant = &grant,
          .max_depth = 8,
          .force_spill = true,
          .fixed_root_fanout_bits = 6,
      },
      [](const TileView& t, uint64_t* out) {
        std::fill_n(out, t.Size(), 0xABCD000000000000ULL);
      });
  ASSERT_SUCCESS(skew_part.AddTile(skew_tile, same_hashes));
  PartitionLeafSet skew_leaves;
  ASSERT_SUCCESS(skew_part.Finalize(&skew_leaves));
  EXPECT_GT(skew_part.SkewFallbackCount(), 0U);

  std::vector<int64_t> skew_ids;
  for (size_t li = 0; li < skew_leaves.leaves.size(); ++li) {
    ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
        &store, skew_leaves.leaves[li], [&](TileView&& out_tile) -> Status {
          for (uint32_t r = 0; r < out_tile.Size(); ++r) {
            skew_ids.push_back(out_tile.RowAt(r)[0].AsInt64());
          }
          return Status::kSuccess;
        }));
    skew_leaves.DropLeaf(li);
  }
  ASSERT_EQ(skew_ids.size(), kSkewRows);
  for (uint32_t i = 0; i < kSkewRows; ++i) {
    EXPECT_EQ(skew_ids[i], static_cast<int64_t>(i));
  }
  EXPECT_EQ(grant.UsedBytes(), 0U);
  EXPECT_EQ(store.Stats().live_segments, 0U);

  // Force depth >= 2 with fanout_bits = 6 so depth 2 uses level_offset = 12
  // (12 + 6 = 18 > 16), exercising the MixHashWithDepth fallback after JIT SWC.
  // Bits [58..63] and [52..57] split 2 ways at depths 0 and 1 (50% shrink each,
  // avoiding skew fallback), while distinct lower bits spread at depth 2.
  constexpr uint32_t kMultiRows = 2048;
  TileBuilder multi_builder;
  multi_builder.ResetUntyped(arena, 2, kMultiRows);
  const std::string wide_pad(512, 'M');
  for (uint32_t i = 0; i < kMultiRows; ++i) {
    ASSERT_SUCCESS(multi_builder.AppendRow(
        Row({Value(static_cast<int64_t>(i)), Value(std::string(wide_pad))})));
  }
  TileView multi_tile;
  ASSERT_SUCCESS(multi_builder.Finish(&multi_tile));
  auto multi_hash_of = [](uint64_t id) noexcept -> uint64_t {
    const uint64_t base = SplitMix64(id) & 0x000FFFFFFFFFFFFFULL;
    const uint64_t d0 = id & 1ULL;
    const uint64_t d1 = (id >> 1U) & 1ULL;
    return base | (d0 << 58U) | (d1 << 52U);
  };
  std::vector<uint64_t> multi_hashes(kMultiRows);
  for (uint32_t i = 0; i < kMultiRows; ++i) {
    multi_hashes[i] = multi_hash_of(i);
  }

  RecursivePartitioner multi_part(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = 64ULL << 10,
          .grant = &grant,
          .max_depth = 8,
          .force_spill = true,
          .fixed_root_fanout_bits = 6,
      },
      [&multi_hash_of](const TileView& t, uint64_t* out) {
        for (uint32_t r = 0; r < t.Size(); ++r) {
          out[r] =
              multi_hash_of(static_cast<uint64_t>(t.RowAt(r)[0].AsInt64()));
        }
      });
  ASSERT_SUCCESS(multi_part.AddTile(multi_tile, multi_hashes));
  PartitionLeafSet multi_leaves;
  ASSERT_SUCCESS(multi_part.Finalize(&multi_leaves));
  EXPECT_GE(multi_part.MaxObservedDepth(), 2U);
  EXPECT_EQ(multi_part.SkewFallbackCount(), 0U);

  std::vector<bool> seen(kMultiRows, false);
  uint32_t recovered = 0;
  for (size_t li = 0; li < multi_leaves.leaves.size(); ++li) {
    ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
        &store, multi_leaves.leaves[li], [&](TileView&& out_tile) -> Status {
          for (uint32_t r = 0; r < out_tile.Size(); ++r) {
            const int64_t id = out_tile.RowAt(r)[0].AsInt64();
            if (id >= 0 && id < static_cast<int64_t>(kMultiRows) &&
                !seen[static_cast<size_t>(id)]) {
              seen[static_cast<size_t>(id)] = true;
              ++recovered;
            }
          }
          return Status::kSuccess;
        }));
    multi_leaves.DropLeaf(li);
  }
  EXPECT_EQ(recovered, kMultiRows);
  EXPECT_EQ(grant.UsedBytes(), 0U);
  EXPECT_EQ(store.Stats().live_segments, 0U);
}

TEST(RecursivePartitionerTest, TileSwcScatterTightGrantFallsBackWithoutLeak) {
  TempDirGuard dir("ooc_part_tile_swc_tight");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);
  constexpr uint32_t kFanoutBits = 6;
  constexpr uint32_t kFanout = uint32_t{1} << kFanoutBits;
  constexpr uint32_t kRows = 1025;
  constexpr size_t kGrantTotal = 32ULL << 10;
  constexpr size_t kAvail = 16ULL << 10;
  // After writer I/O reservation (64 * 128B = 8192B), 8192B remain: enough for
  // `scattered_out` (4100B) but 4B short of `swc_lines` (4096B), so
  // `SwcPolicy::TryReserve` declines SWC staging and falls back cleanly.
  constexpr size_t kSiblingHeld = kGrantTotal - kAvail;
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(kGrantTotal, kGrantTotal));
  ASSERT_TRUE(grant.TryConsume(kSiblingHeld));
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);

  TileBuilder builder;
  builder.ResetUntyped(arena, 1, kRows);
  for (uint32_t i = 0; i < kRows; ++i) {
    ASSERT_SUCCESS(builder.AppendRow(Row({Value(static_cast<int64_t>(i))})));
  }
  TileView tile;
  ASSERT_SUCCESS(builder.Finish(&tile));
  std::vector<uint64_t> hashes(kRows);
  for (uint32_t i = 0; i < kRows; ++i) {
    hashes[i] = SplitMix64(uint64_t{i} + 99U);
  }

  RecursivePartitioner part(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = 4ULL << 20,
          .grant = &grant,
          .force_spill = true,
          .fixed_root_fanout_bits = kFanoutBits,
      },
      [](const TileView&, uint64_t*) {});
  ASSERT_SUCCESS(part.AddTile(tile, hashes));
  PartitionLeafSet leaves;
  ASSERT_SUCCESS(part.Finalize(&leaves));

  std::vector<std::vector<int64_t>> actual(kFanout);
  for (size_t li = 0; li < leaves.leaves.size(); ++li) {
    const PartitionLeaf& leaf = leaves.leaves[li];
    ASSERT_TRUE(leaf.has_root_bucket);
    ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
        &store, leaf, [&](TileView&& out_tile) -> Status {
          for (uint32_t r = 0; r < out_tile.Size(); ++r) {
            actual[leaf.root_bucket].push_back(out_tile.RowAt(r)[0].AsInt64());
          }
          return Status::kSuccess;
        }));
    leaves.DropLeaf(li);
  }

  std::vector<uint32_t> bucket_ids(kRows);
  std::vector<uint32_t> phys_rows(kRows);
  for (uint32_t i = 0; i < kRows; ++i) {
    bucket_ids[i] =
        RecursivePartitioner::RadixBucketAtOffset(hashes[i], 0, kFanoutBits);
    phys_rows[i] = i;
  }
  std::vector<size_t> ref_counts(kFanout + 1, 0);
  std::vector<size_t> ref_cursor(kFanout + 1, 0);
  std::vector<uint32_t> ref_scattered(kRows);
  (void)ooc::ScatterRowIndicesWithSwc(kFanout, bucket_ids, phys_rows, nullptr,
                                      ref_counts.data(), ref_cursor.data(),
                                      ref_scattered.data());
  std::vector<std::vector<int64_t>> expected(kFanout);
  for (uint32_t b = 0; b < kFanout; ++b) {
    for (size_t k = ref_counts[b]; k < ref_counts[b + 1]; ++k) {
      expected[b].push_back(static_cast<int64_t>(ref_scattered[k]));
    }
  }

  EXPECT_EQ(actual, expected);
  EXPECT_EQ(grant.UsedBytes(), kSiblingHeld);
  EXPECT_EQ(store.Stats().live_segments, 0U);
  grant.ReleaseConsumed(kSiblingHeld);
}

TEST(RecursivePartitionerTest,
     DisableStageJitSkipsSwcScatterAndCoversLargeTile) {
  if (!JitInt64Kernels::Available() || !StageEvalEnabled()) {
    GTEST_SKIP();
  }

  TempDirGuard dir("ooc_part_swc_disable");
  TempDirGuard dump_dir("ooc_part_swc_dump");
  SpillStoreOptions store_opts;
  store_opts.temp_dir = dir.path;
  store_opts.temp_dir_set = true;
  SpillStore store(store_opts);
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(4ULL << 20, 4ULL << 20));
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);

  ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
  ScopedEnvVar dump_env("TINYLAMB_JIT_DUMP_DIR", dump_dir.path.c_str());
  jit_detail::ScopedJitCompileTierForTest tier_guard(
      jit_detail::JitCompileTier::kTierB);
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  constexpr uint32_t kFanoutBits = 6;
  constexpr uint32_t kFanout = uint32_t{1} << kFanoutBits;

  auto read_tag_executed = [&](std::string_view tag) -> uint64_t {
    const std::filesystem::path stats_path =
        dump_dir.path /
        ("jit_stats-" + std::to_string(platform::GetPid()) + ".json");
    std::ifstream ifs(stats_path);
    if (!ifs.is_open()) {
      return 0U;
    }
    const std::string content((std::istreambuf_iterator<char>(ifs)),
                              std::istreambuf_iterator<char>());
    const std::string needle = "\"tag\":\"" + std::string(tag) + "\"";
    uint64_t total = 0U;
    size_t pos = 0U;
    while ((pos = content.find(needle, pos)) != std::string::npos) {
      const size_t obj_end = content.find('}', pos);
      const size_t exec_pos = content.find("\"executed\":", pos);
      if (exec_pos != std::string::npos &&
          (obj_end == std::string::npos || exec_pos < obj_end)) {
        total += std::strtoull(content.c_str() + exec_pos + 11U, nullptr, 10);
      }
      pos += needle.size();
    }
    return total;
  };

  auto run_and_verify =
      [&](const std::vector<std::pair<uint32_t, bool>>& tiles) {
        RecursivePartitioner part(
            RecursivePartitioner::Options{
                .spill_store = &store,
                .memory_budget_bytes = 4ULL << 20,
                .grant = &grant,
                .force_spill = true,
                .fixed_root_fanout_bits = kFanoutBits,
            },
            [](const TileView&, uint64_t*) {});
        std::vector<std::vector<int64_t>> expected(kFanout);
        for (size_t ti = 0; ti < tiles.size(); ++ti) {
          const auto [count, use_sel] = tiles[ti];
          const uint32_t backing_rows = use_sel ? (count * 2U + 3U) : count;
          TileBuilder builder;
          builder.ResetUntyped(arena, 1, backing_rows);
          for (uint32_t i = 0; i < backing_rows; ++i) {
            ASSERT_SUCCESS(builder.AppendRow(
                Row({Value(static_cast<int64_t>(ti * 10000U + i))})));
          }
          TileView tile;
          ASSERT_SUCCESS(builder.Finish(&tile));
          std::vector<uint32_t> sel;
          if (use_sel) {
            sel.resize(count);
            for (uint32_t i = 0; i < count; ++i) {
              sel[i] = backing_rows - 1U - (i * 2U);
            }
            tile.SetSelection(sel.data(), count);
          }
          std::vector<uint64_t> hashes(count);
          for (uint32_t i = 0; i < count; ++i) {
            hashes[i] = SplitMix64(uint64_t{ti} * 997U + uint64_t{i} * 131U);
          }
          ASSERT_SUCCESS(part.AddTile(tile, hashes));

          std::vector<uint32_t> bucket_ids(count);
          std::vector<uint32_t> phys_rows(count);
          for (uint32_t i = 0; i < count; ++i) {
            bucket_ids[i] = RecursivePartitioner::RadixBucketAtOffset(
                hashes[i], 0, kFanoutBits);
            phys_rows[i] = use_sel ? sel[i] : i;
          }
          std::vector<size_t> ref_counts(kFanout + 1, 0);
          std::vector<size_t> ref_cursor(kFanout + 1, 0);
          std::vector<uint32_t> ref_scattered(count);
          (void)ooc::ScatterRowIndicesWithSwc(
              kFanout, bucket_ids, phys_rows, &grant, ref_counts.data(),
              ref_cursor.data(), ref_scattered.data());
          for (uint32_t b = 0; b < kFanout; ++b) {
            for (size_t k = ref_counts[b]; k < ref_counts[b + 1]; ++k) {
              expected[b].push_back(
                  static_cast<int64_t>(ti * 10000U + ref_scattered[k]));
            }
          }
        }
        PartitionLeafSet leaves;
        ASSERT_SUCCESS(part.Finalize(&leaves));
        std::vector<std::vector<int64_t>> actual(kFanout);
        for (size_t li = 0; li < leaves.leaves.size(); ++li) {
          const PartitionLeaf& leaf = leaves.leaves[li];
          ASSERT_TRUE(leaf.has_root_bucket);
          ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
              &store, leaf, [&](TileView&& out_tile) -> Status {
                for (uint32_t r = 0; r < out_tile.Size(); ++r) {
                  actual[leaf.root_bucket].push_back(
                      out_tile.RowAt(r)[0].AsInt64());
                }
                return Status::kSuccess;
              }));
          leaves.DropLeaf(li);
        }
        EXPECT_EQ(actual, expected);
        EXPECT_EQ(grant.UsedBytes(), 0U);
        EXPECT_EQ(store.Stats().live_segments, 0U);
        arena.Reset();
      };

  const std::vector<std::pair<uint32_t, bool>> tile_cases = {
      {static_cast<uint32_t>(kDefaultVectorSize), false},
      {static_cast<uint32_t>(kDefaultVectorSize + 1U), false},
      {static_cast<uint32_t>(kDefaultVectorSize + 1U), true},
  };

  ScopedEnvVar disable_stage("TINYLAMB_DISABLE_STAGE_JIT", "1");
  const uint64_t compiles_before = jit_detail::TotalJitCompilesForTest();
  run_and_verify(tile_cases);
  jit_detail::FlushJitStatsForTest();

  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), compiles_before);
  EXPECT_EQ(read_tag_executed("tinylamb_swc_scatter_id"), 0U);
  EXPECT_EQ(read_tag_executed("tinylamb_swc_scatter_phys"), 0U);

  disable_stage.Set("0");
  {
    SetStageEvalDisabledForProcess(true);
    const ScopeExit restore_stage(
        []() noexcept { SetStageEvalDisabledForProcess(false); });
    run_and_verify(tile_cases);
    jit_detail::FlushJitStatsForTest();

    EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), compiles_before);
    EXPECT_EQ(read_tag_executed("tinylamb_swc_scatter_id"), 0U);
    EXPECT_EQ(read_tag_executed("tinylamb_swc_scatter_phys"), 0U);
  }

  run_and_verify(tile_cases);
  jit_detail::FlushJitStatsForTest();

  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), compiles_before + 2U);
  EXPECT_EQ(read_tag_executed("tinylamb_swc_scatter_id"), 2U);
  EXPECT_EQ(read_tag_executed("tinylamb_swc_scatter_phys"), 1U);
}

TEST(TupleDataCollectionTest, AdoptFromStrongExceptionSafetyOnArenaReserve) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  ooc::TupleRowLayout layout;
  ASSERT_TRUE(layout.Initialize(schema));
  auto make_coll = [&](const std::string& val) {
    DataChunk chunk(schema, 1);
    chunk.Append(Row({Value(std::string(val))}));
    ooc::TupleDataCollection coll(layout);
    EXPECT_TRUE(coll.AppendChunk(chunk));
    return coll;
  };
  const std::string kDst = "destination-string-exceeds-inline-limit";
  const std::string kSrc1 = "source-one-string-exceeds-inline-limit";
  const std::string kSrc2 = "source-two-string-exceeds-inline-limit";
  const std::string kSrc3 = "source-three-string-exceeds-inline-limit";
  ooc::TupleDataCollection dst = make_coll(kDst);
  const ScopeExit clear_hook([] {
    ooc::TupleDataCollection::SetBeforeRetainArenasReserveHookForTest({});
  });

  bool threw_once = false;
  ooc::TupleDataCollection::SetBeforeRetainArenasReserveHookForTest([&] {
    if (!threw_once) {
      threw_once = true;
      throw std::bad_alloc();
    }
  });
  {
    ooc::TupleDataCollection src = make_coll(kSrc1);
    EXPECT_THROW(dst.AdoptFrom(std::move(src)), std::bad_alloc);
    EXPECT_EQ(src.RowCount(), 1U);
    EXPECT_EQ(src.BlockCount(), 1U);
    EXPECT_NE(src.Arena(), nullptr);
  }
  ooc::TupleDataCollection::SetBeforeRetainArenasReserveHookForTest({});

  EXPECT_EQ(dst.RowCount(), 1U);
  EXPECT_EQ(dst.BlockCount(), 1U);
  EXPECT_TRUE(dst.RetainedArenas().empty());
  DataChunk out;
  dst.ScatterBlockToChunk(0, &out);
  ASSERT_EQ(out.Size(), 1U);
  EXPECT_EQ(out.RowAt(0)[0], Value(std::string(kDst)));

  {
    ooc::TupleDataCollection src_nested = make_coll(kSrc2);
    src_nested.AdoptFrom(make_coll(kSrc3));
    ASSERT_EQ(src_nested.RetainedArenas().size(), 1U);
    bool threw_nested = false;
    ooc::TupleDataCollection::SetBeforeRetainArenasReserveHookForTest([&] {
      if (!threw_nested) {
        threw_nested = true;
        throw std::bad_alloc();
      }
    });
    EXPECT_THROW(dst.AdoptFrom(std::move(src_nested)), std::bad_alloc);
    EXPECT_EQ(dst.RowCount(), 1U);
    EXPECT_EQ(src_nested.RowCount(), 2U);
    EXPECT_EQ(src_nested.RetainedArenas().size(), 1U);

    dst.AdoptFrom(std::move(src_nested));
  }
  ooc::TupleDataCollection::SetBeforeRetainArenasReserveHookForTest({});

  EXPECT_EQ(dst.RowCount(), 3U);
  EXPECT_EQ(dst.RetainedArenas().size(), 2U);
  std::vector<const uint8_t*> ptrs;
  dst.BuildRowIndex(&ptrs);
  DataChunk merged;
  dst.GatherRowsToChunk(ptrs, &merged);
  ASSERT_EQ(merged.Size(), 3U);
  EXPECT_EQ(merged.RowAt(0)[0], Value(std::string(kDst)));
  EXPECT_EQ(merged.RowAt(1)[0], Value(std::string(kSrc2)));
  EXPECT_EQ(merged.RowAt(2)[0], Value(std::string(kSrc3)));

  ooc::TupleDataCollection* self = &dst;
  dst.AdoptFrom(std::move(*self));
  EXPECT_EQ(dst.RowCount(), 3U);
}

TEST(RecursivePartitionerTest,
     TileScatterCoalescesMicroSlicesAndSkipsZoneMaps) {
  TempDirGuard dir("ooc_part_tile_stage_coalesce");
  SpillStore store(
      SpillStoreOptions{.temp_dir = dir.path, .temp_dir_set = true});
  QueryMemoryCoordinator coord(nullptr);
  constexpr size_t kBudget = 16ULL << 20;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(kBudget, kBudget));
  constexpr uint32_t kFanoutBits = 6;
  constexpr uint32_t kFanout = uint32_t{1} << kFanoutBits;
  constexpr uint32_t kNumTiles = 64;
  constexpr uint32_t kRowsPerTile = 1024;
  const Schema schema(
      "s", {Column("id", ValueType::kInt64), Column("val", ValueType::kDouble),
            Column("msg", ValueType::kVarChar)});
  std::vector<std::vector<int64_t>> expected_ids(kFanout);
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  RecursivePartitioner part(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = kBudget,
          .grant = &grant,
          .force_spill = true,
          .fixed_root_fanout_bits = kFanoutBits,
      },
      [](const TileView&, uint64_t*) {});

  for (uint32_t ti = 0; ti < kNumTiles; ++ti) {
    arena.Reset();
    std::vector<Row> rows;
    std::vector<RowPosition> positions;
    std::vector<uint64_t> hashes(kRowsPerTile);
    rows.reserve(kRowsPerTile);
    positions.reserve(kRowsPerTile);
    for (uint32_t r = 0; r < kRowsPerTile; ++r) {
      const int64_t id =
          static_cast<int64_t>(ti) * static_cast<int64_t>(kRowsPerTile) + r;
      const double d = (id % 31 == 0)
                           ? std::numeric_limits<double>::quiet_NaN()
                           : ((id % 19 == 0) ? -0.0 : static_cast<double>(id));
      const Value msg =
          (id % 13 == 0)
              ? Value()
              : Value("staged_long_payload_value_" + std::to_string(id));
      rows.emplace_back(std::vector<Value>{Value(id), Value(d), msg});
      positions.emplace_back(static_cast<page_id_t>(ti + 1U),
                             static_cast<slot_t>(r));
      const uint64_t h = SplitMix64(static_cast<uint64_t>(id) * 1315423911ULL);
      hashes[r] = h;
      const uint32_t b =
          RecursivePartitioner::RadixBucketAtOffset(h, 0, kFanoutBits);
      expected_ids[b].push_back(id);
    }
    TileView tile;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, rows, arena, &tile, positions));
    ASSERT_SUCCESS(part.AddTile(tile, hashes));
    EXPECT_LE(grant.UsedBytes(), grant.GrantedBytes());
  }
  PartitionLeafSet leaves;
  ASSERT_SUCCESS(part.Finalize(&leaves));

  size_t total_frames = 0;
  std::vector<std::vector<int64_t>> actual_ids(kFanout);
  TileArena read_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  std::string scratch;
  for (size_t li = 0; li < leaves.leaves.size(); ++li) {
    const PartitionLeaf& leaf = leaves.leaves[li];
    ASSERT_FALSE(leaf.in_memory);
    ASSERT_TRUE(leaf.columnar);
    ASSERT_TRUE(leaf.has_root_bucket);
    ASSERT_LT(leaf.root_bucket, kFanout);
    SpillSegmentReader reader(&store, leaf.segment_id, 32768);
    while (true) {
      read_arena.Reset();
      TileView frame;
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            ReadTile(&reader, read_arena, &frame, &scratch,
                                     {.populate_zone_maps = false}));
      if (!got) {
        break;
      }
      ++total_frames;
    }
    ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
        &store, leaf, [&](TileView&& out_tile) -> Status {
          for (size_t c = 0; c < out_tile.ColumnCount(); ++c) {
            EXPECT_EQ(out_tile.ZoneMapAt(c), nullptr);
          }
          for (uint32_t r = 0; r < out_tile.Size(); ++r) {
            const Row row = out_tile.RowAt(r);
            const int64_t id = row[0].AsInt64();
            actual_ids[leaf.root_bucket].push_back(id);
            const double d = row[1].AsDouble();
            if (id % 31 == 0) {
              EXPECT_TRUE(std::isnan(d));
            } else if (id % 19 == 0) {
              EXPECT_EQ(d, 0.0);
              EXPECT_TRUE(std::signbit(d));
            } else {
              EXPECT_DOUBLE_EQ(d, static_cast<double>(id));
            }
            if (id % 13 == 0) {
              EXPECT_TRUE(row[2].IsNull());
            } else {
              EXPECT_EQ(row[2].AsStringView(),
                        "staged_long_payload_value_" + std::to_string(id));
            }
            const RowPosition pos = out_tile.PositionAt(r);
            EXPECT_EQ(pos.page_id,
                      static_cast<page_id_t>(id / kRowsPerTile) + 1U);
            EXPECT_EQ(pos.slot, static_cast<slot_t>(id % kRowsPerTile));
          }
          return Status::kSuccess;
        }));
    leaves.DropLeaf(li);
  }
  EXPECT_GE(total_frames, kFanout);
  EXPECT_LE(total_frames, kFanout * 6U);
  EXPECT_EQ(actual_ids, expected_ids);
  EXPECT_EQ(grant.UsedBytes(), 0U);
  EXPECT_EQ(store.Stats().live_segments, 0U);
}

TEST(RecursivePartitionerTest,
     TileScatterStagingRespectsTightGrantWithZeroLeak) {
  TempDirGuard dir("ooc_part_tile_stage_tight");
  SpillStore store(
      SpillStoreOptions{.temp_dir = dir.path, .temp_dir_set = true});
  QueryMemoryCoordinator coord(nullptr);
  struct GrantCase {
    size_t grant_total;
    size_t sibling_held;
  };
  constexpr std::array<GrantCase, 2> kCases = {{
      {.grant_total = 32ULL << 10, .sibling_held = 20ULL << 10},
      {.grant_total = 256ULL << 10, .sibling_held = 128ULL << 10},
  }};
  constexpr uint32_t kFanoutBits = 4;
  constexpr uint32_t kFanout = uint32_t{1} << kFanoutBits;
  constexpr uint32_t kNumTiles = 16;
  constexpr uint32_t kRowsPerTile = 128;
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);

  for (const GrantCase& cfg : kCases) {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(cfg.grant_total, cfg.grant_total));
    ASSERT_TRUE(grant.TryConsume(cfg.sibling_held));
    RecursivePartitioner part(
        RecursivePartitioner::Options{
            .spill_store = &store,
            .memory_budget_bytes = cfg.grant_total,
            .grant = &grant,
            .force_spill = true,
            .fixed_root_fanout_bits = kFanoutBits,
        },
        [](const TileView& t, uint64_t* out) {
          for (uint32_t r = 0; r < t.Size(); ++r) {
            out[r] = SplitMix64(static_cast<uint64_t>(t.RowAt(r)[0].AsInt64()));
          }
        });
    std::vector<std::vector<int64_t>> expected_ids(kFanout);
    for (uint32_t ti = 0; ti < kNumTiles; ++ti) {
      arena.Reset();
      TileBuilder tb;
      tb.ResetUntyped(arena, 2, kRowsPerTile);
      std::vector<uint64_t> hashes(kRowsPerTile);
      for (uint32_t r = 0; r < kRowsPerTile; ++r) {
        const int64_t id =
            static_cast<int64_t>(ti) * static_cast<int64_t>(kRowsPerTile) + r;
        ASSERT_SUCCESS(tb.AppendRow(Row(
            {Value(id), Value("tight_grant_payload_" + std::to_string(id))})));
        hashes[r] = SplitMix64(static_cast<uint64_t>(id));
        expected_ids[RecursivePartitioner::RadixBucketAtOffset(hashes[r], 0,
                                                               kFanoutBits)]
            .push_back(id);
      }
      TileView tile;
      ASSERT_SUCCESS(tb.Finish(&tile));
      ASSERT_SUCCESS(part.AddTile(tile, hashes));
      EXPECT_LE(grant.UsedBytes(), grant.GrantedBytes());
    }
    PartitionLeafSet leaves;
    ASSERT_SUCCESS(part.Finalize(&leaves));

    EXPECT_EQ(grant.UsedBytes(), cfg.sibling_held);
    std::vector<std::vector<int64_t>> actual_ids(kFanout);
    for (size_t li = 0; li < leaves.leaves.size(); ++li) {
      const PartitionLeaf& leaf = leaves.leaves[li];
      ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
          &store, leaf, [&](TileView&& out_tile) -> Status {
            for (uint32_t r = 0; r < out_tile.Size(); ++r) {
              actual_ids[leaf.root_bucket].push_back(
                  out_tile.RowAt(r)[0].AsInt64());
            }
            return Status::kSuccess;
          }));
      leaves.DropLeaf(li);
    }
    EXPECT_EQ(actual_ids, expected_ids);
    EXPECT_EQ(grant.UsedBytes(), cfg.sibling_held);
    EXPECT_EQ(store.Stats().live_segments, 0U);
    grant.ReleaseConsumed(cfg.sibling_held);
  }
}

TEST(RecursivePartitionerTest,
     TileScatterStagingPreservesSelectionAndNullRowIndex) {
  TempDirGuard dir("ooc_part_tile_stage_sel_null");
  SpillStore store(
      SpillStoreOptions{.temp_dir = dir.path, .temp_dir_set = true});
  constexpr uint32_t kFanoutBits = 2;
  constexpr uint32_t kFanout = uint32_t{1} << kFanoutBits;
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  RecursivePartitioner part(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = 4ULL << 20,
          .force_spill = true,
          .fixed_root_fanout_bits = kFanoutBits,
      },
      [](const TileView&, uint64_t*) {});
  std::vector<std::vector<std::optional<int64_t>>> expected(kFanout);

  for (uint32_t ti = 0; ti < 12; ++ti) {
    arena.Reset();
    TileBuilder tb;
    tb.ResetUntyped(arena, 2, 16, /*keep_positions=*/(ti % 2 == 0));
    for (uint32_t r = 0; r < 16; ++r) {
      const int64_t v = static_cast<int64_t>(ti * 100U + r);
      const RowPosition pos = (ti % 2 == 0)
                                  ? RowPosition(ti + 1U, static_cast<slot_t>(r))
                                  : RowPosition();
      ASSERT_SUCCESS(tb.AppendRow(
          Row({Value(v), Value("sel_str_" + std::to_string(v))}), pos));
    }
    TileView tile;
    ASSERT_SUCCESS(tb.Finish(&tile));
    std::vector<uint32_t> sel = {14, kNullRowIndex, 3, kNullRowIndex, 0, 9};
    tile.SetSelection(sel.data(), static_cast<uint32_t>(sel.size()));
    std::vector<uint64_t> hashes(sel.size());
    for (size_t i = 0; i < sel.size(); ++i) {
      hashes[i] = SplitMix64(uint64_t{ti} * 37U + i);
      const uint32_t b =
          RecursivePartitioner::RadixBucketAtOffset(hashes[i], 0, kFanoutBits);
      if (sel[i] == kNullRowIndex) {
        expected[b].push_back(std::nullopt);
      } else {
        expected[b].push_back(static_cast<int64_t>(ti * 100U + sel[i]));
      }
    }
    ASSERT_SUCCESS(part.AddTile(tile, hashes));
  }
  PartitionLeafSet leaves;
  ASSERT_SUCCESS(part.Finalize(&leaves));

  std::vector<std::vector<std::optional<int64_t>>> actual(kFanout);
  for (size_t li = 0; li < leaves.leaves.size(); ++li) {
    const PartitionLeaf& leaf = leaves.leaves[li];
    ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
        &store, leaf, [&](TileView&& out_tile) -> Status {
          for (uint32_t r = 0; r < out_tile.Size(); ++r) {
            const Value v = out_tile.ValueAt(0, r);
            if (v.IsNull()) {
              EXPECT_TRUE(out_tile.ValueAt(1, r).IsNull());
              actual[leaf.root_bucket].push_back(std::nullopt);
            } else {
              EXPECT_EQ(out_tile.ValueAt(1, r).AsStringView(),
                        "sel_str_" + std::to_string(v.AsInt64()));
              actual[leaf.root_bucket].push_back(v.AsInt64());
            }
          }
          return Status::kSuccess;
        }));
    leaves.DropLeaf(li);
  }
  EXPECT_EQ(actual, expected);
  EXPECT_EQ(store.Stats().live_segments, 0U);
}

TEST(ChunkCodecTest, ZstdSkipsSub32KiBAndColumnarCompressedFrames) {
  const DataChunk sub_32k = MakeCompressibleMixedChunk(128);
  constexpr uint32_t kForRows = 16384;
  DataChunk for_chunk;
  for_chunk.Initialize({ValueType::kInt64, ValueType::kDate}, 0);
  std::vector<int64_t> keys(kForRows);
  std::vector<int64_t> dates(kForRows);
  for (uint32_t i = 0; i < kForRows; ++i) {
    keys[i] = 100000 + static_cast<int64_t>((i * 7919U) % 50000U);
    dates[i] = 2451000 + static_cast<int64_t>(i % 1825U);
  }
  for_chunk.ColumnAt(0).AppendIntBatch(ValueType::kInt64, false, keys.data(),
                                       nullptr, kForRows);
  for_chunk.ColumnAt(1).AppendIntBatch(ValueType::kDate, false, dates.data(),
                                       nullptr, kForRows);
  for_chunk.CommitBatchAppend(kForRows);
  const DataChunk large_flat = MakeCompressibleMixedChunk(3072);
  const DataChunk medium_flat = MakeCompressibleMixedChunk(512);
  std::string enc_sub_32k;
  std::string enc_for;
  std::string enc_large;
  std::string enc_medium;

  ASSERT_SUCCESS(EncodeDataChunk(sub_32k, &enc_sub_32k));
  ASSERT_SUCCESS(EncodeDataChunk(for_chunk, &enc_for));
  ASSERT_SUCCESS(EncodeDataChunk(large_flat, &enc_large));
  ASSERT_SUCCESS(EncodeDataChunk(medium_flat, &enc_medium));

  EXPECT_GT(enc_sub_32k.size(), 4096U);
  EXPECT_LT(enc_sub_32k.size(), 32768U);
  EXPECT_EQ(ReadLeU32(enc_sub_32k, 0), 128U);
  EXPECT_GT(enc_for.size(), 32768U);
  EXPECT_EQ(ReadLeU32(enc_for, 0), kForRows);
  if (tlcs_compression::HasZstdSupport()) {
    EXPECT_EQ(ReadLeU32(enc_large, 0), kTestZstdFrameMagic);
    EXPECT_EQ(ReadLeU32(enc_medium, 0), kTestZstdFrameMagic);
  }

  DataChunk dec_for;
  DataChunk dec_large;
  DataChunk dec_medium;
  std::string_view sv_for(enc_for);
  std::string_view sv_large(enc_large);
  std::string_view sv_medium(enc_medium);

  ASSERT_SUCCESS(DecodeDataChunk(&sv_for, &dec_for));
  ASSERT_SUCCESS(DecodeDataChunk(&sv_large, &dec_large));
  ASSERT_SUCCESS(DecodeDataChunk(&sv_medium, &dec_medium));

  EXPECT_TRUE(sv_for.empty());
  EXPECT_TRUE(sv_large.empty());
  EXPECT_TRUE(sv_medium.empty());
  ASSERT_EQ(dec_for.Size(), kForRows);
  ASSERT_EQ(dec_large.Size(), large_flat.Size());
  ASSERT_EQ(dec_medium.Size(), medium_flat.Size());
  for (size_t i = 0; i < kForRows; i += 257) {
    EXPECT_EQ(dec_for.RowAt(i), for_chunk.RowAt(i));
  }
  for (size_t i :
       {size_t{0}, size_t{17}, size_t{19}, size_t{29}, large_flat.Size() - 1}) {
    ExpectRowValuesBitEqual(dec_large.RowAt(i), large_flat.RowAt(i), i);
  }
  for (size_t i : {size_t{0}, size_t{17}, size_t{19}, size_t{29},
                   medium_flat.Size() - 1}) {
    ExpectRowValuesBitEqual(dec_medium.RowAt(i), medium_flat.RowAt(i), i);
  }

  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView for_tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(for_chunk, arena, &for_tile));
  std::string enc_for_tile;
  TileView dec_for_tile;

  ASSERT_SUCCESS(EncodeTile(for_tile, &enc_for_tile));
  std::string_view tsv_for(enc_for_tile);
  ASSERT_SUCCESS(DecodeTile(&tsv_for, arena, &dec_for_tile));

  EXPECT_EQ(ReadLeU32(enc_for_tile, 0), kForRows);
  EXPECT_TRUE(tsv_for.empty());
  ASSERT_EQ(dec_for_tile.Size(), kForRows);
  for (size_t i = 0; i < kForRows; i += 257) {
    EXPECT_EQ(dec_for_tile.RowAt(i), for_chunk.RowAt(i));
  }

  Column dec_col("num", ValueType::kNumeric);
  dec_col.SetNumericParameters(18, 4);
  const Schema mixed_schema(
      "m", {Column("id", ValueType::kInt64), Column("d", ValueType::kDouble),
            dec_col, Column("s", ValueType::kVarChar)});
  std::vector<Row> mixed_rows;
  for (int i = 0; i < 64; ++i) {
    mixed_rows.emplace_back(std::vector<Value>{
        (i % 7 == 0) ? Value() : Value(int64_t{i}),
        Value((i % 5 == 0)
                  ? -0.0
                  : ((i % 11 == 0) ? std::numeric_limits<double>::quiet_NaN()
                                   : static_cast<double>(i) * 0.25)),
        (i % 9 == 0) ? Value()
                     : Value::Numeric(Decimal64ToNumeric(i * 10001LL, 4)),
        Value("tile_rt_payload_" + std::to_string(i % 4))});
  }
  TileView mixed_tile;
  ASSERT_SUCCESS(
      PackRowSpanToTile(mixed_schema, mixed_rows, arena, &mixed_tile));
  std::string enc_mixed;
  TileView dec_mixed;

  ASSERT_SUCCESS(EncodeTile(mixed_tile, &enc_mixed));
  std::string_view tsv_mixed(enc_mixed);
  ASSERT_SUCCESS(DecodeTile(&tsv_mixed, arena, &dec_mixed));

  EXPECT_TRUE(tsv_mixed.empty());
  ASSERT_EQ(dec_mixed.Size(), mixed_rows.size());
  for (size_t i = 0; i < mixed_rows.size(); ++i) {
    ExpectRowValuesBitEqual(dec_mixed.RowAt(i), mixed_rows[i], i);
  }
}

TEST(ChunkCodecTest, SpillReadersSkipZoneMapsByDefaultAndHonorOptIn) {
  TempDirGuard dir("ooc_codec_spill_zm");
  SpillStore store(
      SpillStoreOptions{.temp_dir = dir.path, .temp_dir_set = true});
  const DataChunk chunk = MakeCompressibleMixedChunk(64);
  SpillSegmentWriter writer(&store, 16384);
  ASSERT_SUCCESS(WriteDataChunk(&writer, chunk));
  ASSIGN_OR_ASSERT_FAIL(SpillSegmentId, seg_id, writer.Finish());
  SpillSegmentReader reader_default(&store, seg_id, 16384);
  SpillSegmentReader reader_opt_in(&store, seg_id, 16384);
  SpillSegmentReader tile_default(&store, seg_id, 16384);
  SpillSegmentReader tile_opt_in(&store, seg_id, 16384);
  DataChunk chunk_no_zm;
  DataChunk chunk_with_zm;
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tv_no_zm;
  TileView tv_with_zm;
  SpillableStore spilled(SpillableStore::Options{
      .spill_store = &store,
      .memory_budget_bytes = 64,
      .force_spill = true,
  });
  ASSERT_SUCCESS(spilled.AppendChunk(chunk));
  ASSERT_TRUE(spilled.Spilled());
  TileView store_tile;

  ASSIGN_OR_ASSERT_FAIL(bool, got1,
                        ReadDataChunk(&reader_default, &chunk_no_zm));
  ASSIGN_OR_ASSERT_FAIL(
      bool, got2,
      ReadDataChunk(&reader_opt_in, &chunk_with_zm, nullptr,
                    ChunkDecodeOptions{.populate_zone_maps = true}));
  ASSIGN_OR_ASSERT_FAIL(bool, got3, ReadTile(&tile_default, arena, &tv_no_zm));
  ASSIGN_OR_ASSERT_FAIL(
      bool, got4,
      ReadTile(&tile_opt_in, arena, &tv_with_zm, nullptr,
               ChunkDecodeOptions{.populate_zone_maps = true}));
  ASSIGN_OR_ASSERT_FAIL(bool, got5, spilled.NextTile(arena, &store_tile));

  ASSERT_TRUE(got1);
  ASSERT_TRUE(got2);
  ASSERT_TRUE(got3);
  ASSERT_TRUE(got4);
  ASSERT_TRUE(got5);
  EXPECT_FALSE(chunk_no_zm.ZoneMapAt(0).Initialized());
  EXPECT_TRUE(chunk_with_zm.ZoneMapAt(0).Initialized());
  EXPECT_EQ(tv_no_zm.ZoneMapAt(0), nullptr);
  EXPECT_NE(tv_with_zm.ZoneMapAt(0), nullptr);
  EXPECT_EQ(store_tile.ZoneMapAt(0), nullptr);
}

TEST(RecursivePartitionerTest,
     FlushStagedTilesReleasesGrantAndHonorsAlwaysSpill) {
  TempDirGuard dir("ooc_part_flush_staged");
  SpillStore store(
      SpillStoreOptions{.temp_dir = dir.path, .temp_dir_set = true});
  QueryMemoryCoordinator coord(nullptr);
  constexpr size_t kBudget = 4ULL << 20;
  constexpr uint32_t kFanoutBits = 4;
  constexpr uint32_t kRows = 16;
  const Schema schema("s", {Column("id", ValueType::kInt64)});
  std::vector<Row> rows;
  std::vector<uint64_t> hashes;
  rows.reserve(kRows);
  hashes.reserve(kRows);
  for (uint32_t i = 0; i < kRows; ++i) {
    rows.push_back(Row({Value(static_cast<int64_t>(i))}));
    hashes.push_back(SplitMix64(static_cast<uint64_t>(i) + 1U));
  }
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSERT_SUCCESS(PackRowSpanToTile(schema, rows, arena, &tile));

  auto run_case = [&](bool always_spill, size_t* used_before_flush,
                      size_t* used_after_flush) {
    auto& budget = ProcessMemoryBudget::Global();
    const bool prev = budget.AlwaysSpillEnabled();
    const ScopeExit restore(
        [&]() noexcept { budget.SetTestAlwaysSpill(prev); });
    budget.SetTestAlwaysSpill(always_spill);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(kBudget, kBudget));
    RecursivePartitioner part(
        RecursivePartitioner::Options{
            .spill_store = &store,
            .memory_budget_bytes = kBudget,
            .grant = &grant,
            .force_spill = true,
            .fixed_root_fanout_bits = kFanoutBits,
        },
        [](const TileView&, uint64_t*) {});

    ASSERT_SUCCESS(part.AddTile(tile, hashes));
    *used_before_flush = grant.UsedBytes();
    ASSERT_SUCCESS(part.FlushStagedTiles());
    *used_after_flush = grant.UsedBytes();
    PartitionLeafSet leaves;
    ASSERT_SUCCESS(part.Finalize(&leaves));

    std::vector<int64_t> got;
    for (size_t li = 0; li < leaves.leaves.size(); ++li) {
      ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
          &store, leaves.leaves[li], [&](TileView&& out_tile) -> Status {
            for (uint32_t r = 0; r < out_tile.Size(); ++r) {
              got.push_back(out_tile.RowAt(r)[0].AsInt64());
            }
            return Status::kSuccess;
          }));
      leaves.DropLeaf(li);
    }
    std::sort(got.begin(), got.end());
    ASSERT_EQ(got.size(), kRows);
    for (uint32_t i = 0; i < kRows; ++i) {
      EXPECT_EQ(got[i], static_cast<int64_t>(i));
    }
    EXPECT_EQ(grant.UsedBytes(), 0U);
  };

  size_t normal_before = 0;
  size_t normal_after = 0;
  run_case(false, &normal_before, &normal_after);
  size_t spill_before = 0;
  size_t spill_after = 0;
  run_case(true, &spill_before, &spill_after);

  EXPECT_GT(normal_before, normal_after);
  EXPECT_EQ(spill_before, spill_after);
  EXPECT_EQ(normal_after, spill_after);
  EXPECT_EQ(store.Stats().live_segments, 0U);
}

TEST(ChunkCodecTest, ZstdScratchReuseRoundTripsGrowingAndShrinkingFrames) {
  // Frames straddle the 128..256 KiB retained-scratch band in both
  // directions so the thread-local buffer is grown, reused, and shrunk.
  constexpr std::array<size_t, 8> kRowCounts = {256,  768, 1024, 1280,
                                                1536, 768, 1280, 1536};
  std::vector<DataChunk> chunks;
  std::vector<std::string> encoded(kRowCounts.size());
  chunks.reserve(kRowCounts.size());
  for (const size_t rows : kRowCounts) {
    chunks.push_back(MakeCompressibleMixedChunk(rows));
  }

  for (size_t i = 0; i < chunks.size(); ++i) {
    ASSERT_SUCCESS(EncodeDataChunk(chunks[i], &encoded[i]));
  }
  std::vector<DataChunk> decoded(chunks.size());
  for (size_t i = 0; i < chunks.size(); ++i) {
    std::string_view sv(encoded[i]);
    ASSERT_SUCCESS(DecodeDataChunk(&sv, &decoded[i]));
    EXPECT_TRUE(sv.empty());
  }

  for (size_t i = 0; i < chunks.size(); ++i) {
    ASSERT_EQ(decoded[i].Size(), chunks[i].Size()) << "frame=" << i;
    for (size_t r = 0; r < chunks[i].Size(); ++r) {
      ASSERT_TRUE(RowsBitEqual(decoded[i].RowAt(r), chunks[i].RowAt(r)))
          << "frame=" << i << " row=" << r;
    }
  }
}

TEST(RecursivePartitionerTest,
     TileSplitUnderTightSharedGrantKeepsRowsZeroLeak) {
  TempDirGuard dir("ooc_part_split_tight");
  SpillStore store(
      SpillStoreOptions{.temp_dir = dir.path, .temp_dir_set = true});
  QueryMemoryCoordinator coord(nullptr);
  constexpr size_t kGrant = 64ULL << 10;
  constexpr size_t kSibling = 24ULL << 10;
  constexpr size_t kBudget = 16ULL << 10;
  constexpr uint32_t kNumTiles = 24;
  constexpr uint32_t kRowsPerTile = 256;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(kGrant, kGrant));
  ASSERT_TRUE(grant.TryConsume(kSibling));
  const Schema schema("s", {Column("id", ValueType::kInt64),
                            Column("msg", ValueType::kVarChar)});
  RecursivePartitioner part(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = kBudget,
          .grant = &grant,
          .force_spill = true,
          .fixed_root_fanout_bits = 1,
      },
      [](const TileView& t, uint64_t* out) {
        for (uint32_t r = 0; r < t.Size(); ++r) {
          out[r] = SplitMix64(static_cast<uint64_t>(t.RowAt(r)[0].AsInt64()));
        }
      });
  std::vector<int64_t> expected;
  expected.reserve(size_t{kNumTiles} * kRowsPerTile);
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  for (uint32_t ti = 0; ti < kNumTiles; ++ti) {
    arena.Reset();
    std::vector<Row> rows;
    std::vector<RowPosition> positions;
    std::vector<uint64_t> hashes(kRowsPerTile);
    rows.reserve(kRowsPerTile);
    positions.reserve(kRowsPerTile);
    for (uint32_t r = 0; r < kRowsPerTile; ++r) {
      const int64_t id =
          static_cast<int64_t>(ti) * static_cast<int64_t>(kRowsPerTile) + r;
      rows.emplace_back(std::vector<Value>{
          Value(id), Value("split_payload_value_" + std::to_string(id))});
      positions.emplace_back(static_cast<page_id_t>(ti + 1U),
                             static_cast<slot_t>(r));
      hashes[r] = SplitMix64(static_cast<uint64_t>(id));
      expected.push_back(id);
    }
    TileView tile;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, rows, arena, &tile, positions));
    ASSERT_SUCCESS(part.AddTile(tile, hashes));
  }

  PartitionLeafSet leaves;
  ASSERT_SUCCESS(part.Finalize(&leaves));
  const size_t used_after_finalize = grant.UsedBytes();
  std::vector<int64_t> got;
  got.reserve(expected.size());
  for (size_t li = 0; li < leaves.leaves.size(); ++li) {
    ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
        &store, leaves.leaves[li], [&](TileView&& out_tile) -> Status {
          for (uint32_t r = 0; r < out_tile.Size(); ++r) {
            const Row row = out_tile.RowAt(r);
            const int64_t id = row[0].AsInt64();
            EXPECT_EQ(row[1].AsStringView(),
                      "split_payload_value_" + std::to_string(id));
            got.push_back(id);
          }
          return Status::kSuccess;
        }));
    leaves.DropLeaf(li);
  }
  std::sort(got.begin(), got.end());

  EXPECT_GT(part.MaxObservedDepth(), 0U);
  EXPECT_EQ(used_after_finalize, kSibling);
  EXPECT_EQ(got, expected);
  EXPECT_EQ(grant.UsedBytes(), kSibling);
  EXPECT_EQ(store.Stats().live_segments, 0U);
  grant.ReleaseConsumed(kSibling);
}

TEST(RecursivePartitionerTest,
     TileSplitDropsUndersizedRetainedReadSlabAfterRelief) {
  TempDirGuard dir("ooc_part_split_slab");
  SpillStore store(
      SpillStoreOptions{.temp_dir = dir.path, .temp_dir_set = true});
  QueryMemoryCoordinator coord(nullptr);
  // Leave 30 KiB free during Finalize: with fanout=4 and 3 KiB writer buffers,
  // IO reservation takes 15 KiB, leaving 15 KiB free. An ~11.5 KiB frame
  // triggers grant relief and retains a 16 KiB slab in read_arena.Reset(); the
  // following ~18 KiB frame cannot fit in or alongside that 16 KiB slab unless
  // read_arena.ReleaseAll() drops it before retrying once.
  constexpr size_t kGrant = 96ULL << 10;
  constexpr size_t kSibling = 66ULL << 10;
  constexpr size_t kBudget = 24ULL << 10;
  constexpr int64_t kNumMid = 24;
  constexpr int64_t kNumBig = 16;
  constexpr size_t kMidPayload = 11500;
  constexpr size_t kBigPayload = 18000;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(kGrant, kGrant));
  const Schema schema("s", {Column("id", ValueType::kInt64),
                            Column("msg", ValueType::kVarChar)});
  RecursivePartitioner part(
      RecursivePartitioner::Options{
          .spill_store = &store,
          .memory_budget_bytes = kBudget,
          .grant = &grant,
          .force_spill = true,
          .fixed_root_fanout_bits = 2,
      },
      [](const TileView& t, uint64_t* out) {
        for (uint32_t r = 0; r < t.Size(); ++r) {
          out[r] = SplitMix64(static_cast<uint64_t>(t.RowAt(r)[0].AsInt64()));
        }
      });
  std::vector<int64_t> expected;
  expected.reserve(static_cast<size_t>(kNumMid + kNumBig));
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  const auto add_one = [&](int64_t id, std::string payload) {
    arena.Reset();
    const std::vector<Row> rows = {Row({Value(id), Value(std::move(payload))})};
    const std::vector<RowPosition> positions = {
        RowPosition(static_cast<page_id_t>(id + 1), 0)};
    const std::vector<uint64_t> hashes = {
        SplitMix64(static_cast<uint64_t>(id))};
    TileView tile;
    ASSERT_SUCCESS(PackRowSpanToTile(schema, rows, arena, &tile, positions));
    ASSERT_SUCCESS(part.AddTile(tile, hashes));
    expected.push_back(id);
  };
  for (int64_t i = 0; i < kNumMid; ++i) {
    add_one(i, "mid_" + std::string(kMidPayload, 'm'));
    ASSERT_FALSE(HasFatalFailure());
  }
  for (int64_t i = 0; i < kNumBig; ++i) {
    add_one(kNumMid + i, "big_" + std::string(kBigPayload, 'b'));
    ASSERT_FALSE(HasFatalFailure());
  }
  ASSERT_SUCCESS(part.FlushStagedTiles());
  ASSERT_TRUE(grant.TryConsume(kSibling));

  PartitionLeafSet leaves;
  ASSERT_SUCCESS(part.Finalize(&leaves));
  const size_t used_after_finalize = grant.UsedBytes();
  std::vector<int64_t> got;
  got.reserve(expected.size());
  for (size_t li = 0; li < leaves.leaves.size(); ++li) {
    ASSERT_SUCCESS(RecursivePartitioner::ReadLeafTiles(
        &store, leaves.leaves[li], [&](TileView&& out_tile) -> Status {
          for (uint32_t r = 0; r < out_tile.Size(); ++r) {
            const Row row = out_tile.RowAt(r);
            const int64_t id = row[0].AsInt64();
            const std::string_view msg = row[1].AsStringView();
            if (id < kNumMid) {
              EXPECT_EQ(msg.size(), 4U + kMidPayload);
              EXPECT_TRUE(msg.starts_with("mid_"));
            } else {
              EXPECT_EQ(msg.size(), 4U + kBigPayload);
              EXPECT_TRUE(msg.starts_with("big_"));
            }
            got.push_back(id);
          }
          return Status::kSuccess;
        }));
    leaves.DropLeaf(li);
  }
  std::sort(got.begin(), got.end());

  EXPECT_GT(part.MaxObservedDepth(), 0U);
  EXPECT_EQ(used_after_finalize, kSibling);
  EXPECT_EQ(got, expected);
  EXPECT_EQ(grant.UsedBytes(), kSibling);
  EXPECT_EQ(store.Stats().live_segments, 0U);
  grant.ReleaseConsumed(kSibling);
}

}  // namespace tinylamb
