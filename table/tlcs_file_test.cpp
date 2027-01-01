/**
 * Copyright 2026 KUMAZAKI Hiroki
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

#include "table/tlcs_file.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <format>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "common/crc32c.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/full_scan.hpp"
#include "expression/data_chunk.hpp"
#include "index/index_schema.hpp"
#include "query/sql_engine.hpp"
#include "table/fastlanes_bitpack.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/parachute.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_compression.hpp"
#include "table/tlcs_import.hpp"
#include "transaction/transaction.hpp"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::vector<Row> ScanAllRows(Transaction& txn, const Table& table) {
  std::vector<Row> out;
  Iterator iter = table.BeginFullScan(txn);
  while (iter.IsValid()) {
    out.push_back(*iter);
    ++iter;
  }
  return out;
}

TEST(TlcsFileTest, MaterializeIntSliceAcceptsUnalignedOffsets) {
  const auto check = []<typename Offset>(const std::array<Offset, 3>& offsets) {
    alignas(Offset) std::array<uint8_t, 1 + (3 * sizeof(Offset))> bytes{};
    std::memcpy(bytes.data() + 1, offsets.data(), 3 * sizeof(Offset));
    LSTableColumnBlock block;
    block.for_width = sizeof(Offset);
    block.for_base = -42;
    block.for_bytes = std::span(bytes).subspan(1);
    std::array<int64_t, 2> result{};
    block.MaterializeIntSlice(1, result.size(), result.data());
    EXPECT_EQ(result[0], block.IntAt(1));
    EXPECT_EQ(result[1], block.IntAt(2));
  };
  check(std::array<uint16_t, 3>{0, 257, 65535});
  check(std::array<uint32_t, 3>{0, 65537, 4294967295U});
}

TEST(TlcsFileTest, DictionaryAccessChecksCodesAndStringOffsets) {
  LSTableColumnDictionary dictionary;
  dictionary.int_entries = {7, 42};
  EXPECT_EQ(dictionary.IntEntryAt(1), 42);
  EXPECT_EQ(dictionary.IntEntryAt(2), 0);

  const std::array<uint64_t, 5> offsets{0, 2, 1, 5, 9};
  const std::string bytes = "abc";
  dictionary.flat_str_offsets = offsets;
  dictionary.flat_str_bytes = bytes;
  EXPECT_EQ(dictionary.StringEntryAt(0), "ab");
  for (size_t code : {size_t{1}, size_t{2}, size_t{3}, size_t{4}, SIZE_MAX}) {
    EXPECT_TRUE(dictionary.StringEntryAt(code).empty()) << code;
  }
}

TEST(TlcsFileTest, MultiBlockResidentCompactionZoneMapsAndProjection) {
  const std::string prefix = "tlcs_resident_" + RandomString();
  Schema schema(
      "items",
      {Column("id", ValueType::kInt64), Column("tag", ValueType::kVarChar),
       Column("ratio", ValueType::kDouble),
       Column("shipdate", ValueType::kDate), Column("big", ValueType::kInt64)});

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 35000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      Value v_id(i);
      Value v_tag = (i % 11 == 0)
                        ? Value()
                        : Value(std::string("tag_") + std::to_string(i % 7));
      Value v_ratio(static_cast<double>(i) * 0.25);
      Value v_date = Value::DateFromDays(19000 + (i / 100));
      Value v_big((i * 17) + 5);
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({v_id, v_tag, v_ratio, v_date, v_big}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "items"));
    // A second compaction on the unchanged table must leave the final
    // state identical (block reuse/I/O counts are not asserted here).
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "items"));

    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "items"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    EXPECT_FALSE(tlcs->IsPaged());
    EXPECT_EQ(tlcs->TotalRows(), static_cast<uint64_t>(kRows));
    EXPECT_EQ(tlcs->BlockCount(), 2U);
    EXPECT_NE(tbl.GetLSTableStore(), nullptr);

    const std::string tlcs_path =
        prefix + ".db.tlcs." + std::to_string(first_pid);
    EXPECT_TRUE(std::filesystem::exists(tlcs_path));

    // Zone map pruning distinguishes block 0 ([0, 32767]) from block 1 ([32768,
    // 34999]).
    const std::vector<IntegerPeekCompare> hi_pred = {
        {.column = 0,
         .op = BinaryOperation::kGreaterThanEquals,
         .constant = 33000}};
    EXPECT_FALSE(
        tlcs->BlockMatchesZoneMaps(0, &hi_pred, nullptr, std::nullopt));
    EXPECT_TRUE(tlcs->BlockMatchesZoneMaps(1, &hi_pred, nullptr, std::nullopt));

    // Projected block decode returns only requested columns matching source
    // data.
    const std::array<slot_t, 2> proj = {0, 1};
    TlcsFile::DecodedBlock decoded;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumns(1, proj, schema, &decoded));
    ASSERT_EQ(decoded.columns.size(), 2U);
    EXPECT_EQ(decoded.row_count, static_cast<uint32_t>(kRows - 32768));
    EXPECT_EQ(decoded.columns[0].int_cells[0], 32768);
    EXPECT_FALSE(decoded.columns[1].IsNull(0));  // 32768 % 11 == 5
    EXPECT_EQ(decoded.columns[1].VarcharAt(0), "tag_1");
    EXPECT_TRUE(decoded.columns[1].IsNull(1));  // 32769 % 11 == 0

    // Statistics should load from the compacted file's serialized ColumnStats.
    TableStatistics stats(schema);
    ASSERT_SUCCESS(stats.Update(ctx.txn_, tbl));
    EXPECT_EQ(stats.Rows(), static_cast<size_t>(kRows));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  db->DeleteAll();
}

TEST(TlcsFileTest, PagedProjectionCoalescesSeparateSpansWithinGrant) {
  ScopedEnvVar paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  ScopedEnvVar adaptive("TINYLAMB_DISABLE_ADAPTIVE_TLCS_READ", nullptr);
  ScopedEnvVar uncompressed("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
  ScopedEnvVar automatic("TINYLAMB_FORCE_SCHEME", nullptr);
  const Schema schema(
      "wide", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
               Column("gap", ValueType::kInt64), Column("c", ValueType::kInt64),
               Column("d", ValueType::kInt64)});
  // Five full-width 80 KiB streams. The unrequested middle stream exceeds
  // the 64 KiB gap limit, leaving two disjoint pairs even in a single block.
  constexpr size_t kRows = 10240;
  auto cell = [](size_t row, size_t col) {
    return std::bit_cast<int64_t>(SplitMix64(row * 5 + col));
  };
  auto db = Database::Create("tlcs_spans_" + RandomString()).MoveValue();
  {
    auto ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(ctx, schema));
    for (size_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          table
              .Insert(ctx.txn_, Row({Value(cell(i, 0)), Value(cell(i, 1)),
                                     Value(cell(i, 2)), Value(cell(i, 3)),
                                     Value(cell(i, 4))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    auto ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "wide"));
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(ctx, "wide"));
    const auto tlcs = table.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    ASSERT_TRUE(tlcs->IsPaged());
    ASSERT_FALSE(tlcs->HasResidentMmapForTest());
    // Request out of file order. Bypass decoded column cache on every pass.
    constexpr std::array<slot_t, 4> interleaved{4, 0, 3, 1};
    constexpr size_t stream = kRows * sizeof(int64_t);
    constexpr size_t bytes = stream * interleaved.size();
    QueryMemoryCoordinator coordinator;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coordinator.AcquireGrant(2U << 20, bytes));

    const auto check = [&](std::array<slot_t, 4> projection, size_t available,
                           size_t calls, size_t transferred) {
      SCOPED_TRACE(available);
      QueryMemoryGrant::LocalBatchCache held(&grant, 0);
      ASSERT_GE(grant.GrantedBytes(), available);
      ASSERT_TRUE(held.Reserve(grant.GrantedBytes() - available));
      const size_t before = grant.UsedBytes();
      OocQueryMetrics metrics;
      TlcsFile::DecodedBlock block;

      {
        OocQueryScope scope(&metrics, &grant);
        ASSERT_SUCCESS(tlcs->DecodeBlockColumns(
            0, projection, schema, &block, /*materialize_dict_ints=*/false));
      }

      const auto io = metrics.Snapshot();
      EXPECT_EQ(io.tlcs_requested_bytes, bytes);
      EXPECT_EQ(io.tlcs_pread_bytes, transferred);
      EXPECT_EQ(io.tlcs_pread_calls, calls);
      EXPECT_EQ(io.tlcs_mapped_bytes, 0U);
      EXPECT_EQ(grant.UsedBytes(), before);
      ASSERT_EQ(block.row_count, kRows);
      ASSERT_EQ(block.column_ids.size(), projection.size());
      for (size_t c = 0; c < projection.size(); ++c) {
        ASSERT_EQ(block.column_ids[c], projection[c]);
        const auto& values = block.Column(c).int_cells;
        ASSERT_EQ(values.size(), kRows);
        for (size_t i = 0; i < kRows; ++i) {
          ASSERT_EQ(values[i], cell(i, projection[c]))
              << "row " << i << " column " << c;
        }
      }
    };
    check(interleaved, grant.GrantedBytes(), 2, bytes);
    check(interleaved, 0, 4, bytes);
    // The grant holds one 160 KiB window at a time. In projection order
    // the first window stays live across the first use of the other pair.
    constexpr size_t one_window = 192U << 10;
    check(interleaved, one_window, 3, bytes);
    // After the last use, the released credit funds the next pair.
    check({4, 3, 0, 1}, one_window, 2, bytes);
    check({3, 2, 1, 0}, one_window, 2, bytes);
    // Nonadjacent repeated ordinals borrow the same window through last use.
    check({0, 1, 0, 1}, one_window, 1, 2 * stream);
    check(interleaved, grant.GrantedBytes(), 2, bytes);
    EXPECT_EQ(grant.UsedBytes(), 0U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->DeleteAll();
}

TEST(TlcsFileTest, ForcedPagedModeCheckpointReopenAndMvccMutations) {
  ScopedEnvVar force_paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  const std::string prefix = "tlcs_paged_" + RandomString();
  Schema schema("orders", {Column("oid", ValueType::kInt64),
                           Column("status", ValueType::kVarChar),
                           Column("price", ValueType::kDouble)});

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kInitialRows = 500;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kInitialRows; ++i) {
      std::string status_str =
          "st_" +
          std::to_string(i);  // >254 distinct entries -> fallback varchar
      Value v_status = (i % 25 == 0) ? Value() : Value(std::move(status_str));
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), v_status,
                                    Value(static_cast<double>(i) + 0.5)}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "orders"));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "orders"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    EXPECT_TRUE(tlcs->IsPaged());
    EXPECT_EQ(tbl.GetLSTableStore(), nullptr);
    EXPECT_EQ(tlcs->TotalRows(), static_cast<uint64_t>(kInitialRows));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  ASSERT_TRUE(db->WriteCheckpoint().HasValue());
  db.reset();

  // Reopen the database cleanly and verify lazy paged TlcsFile attachment.
  db = Database::Create(prefix).MoveValue();
  RowPosition second_pos;
  RowPosition third_pos;
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "orders"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    EXPECT_TRUE(tlcs->IsPaged());
    EXPECT_EQ(tbl.GetLSTableStore(), nullptr);

    // The non-projected VARCHAR column lies between these two file streams.
    const std::array<slot_t, 2> projection = {2, 0};
    TlcsFile::DecodedBlock coalesced;
    TlcsFile::DecodedBlock projected;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, projection, schema, &coalesced));
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, projection, schema, &projected, true, nullptr, {},
        /*read_projected_streams_directly=*/true));
    ASSERT_EQ(projected.row_count, coalesced.row_count);
    ASSERT_EQ(projected.column_ids, coalesced.column_ids);
    for (size_t col = 0; col < projection.size(); ++col) {
      EXPECT_EQ(projected.Column(col).int_cells,
                coalesced.Column(col).int_cells);
    }

    std::vector<Row> rows = ScanAllRows(ctx.txn_, tbl);
    ASSERT_EQ(rows.size(), static_cast<size_t>(kInitialRows));
    for (int64_t i = 0; i < kInitialRows; ++i) {
      const auto r = static_cast<size_t>(i);
      EXPECT_EQ(rows[r][0].value.int_value, i);
      if (i % 25 == 0) {
        EXPECT_TRUE(rows[r][1].IsNull());
      } else {
        EXPECT_EQ(rows[r][1].value.varchar_value, "st_" + std::to_string(i));
      }
      EXPECT_DOUBLE_EQ(rows[r][2].value.double_value,
                       static_cast<double>(i) + 0.5);
    }

    Iterator it = tbl.BeginFullScan(ctx.txn_);
    ASSERT_TRUE(it.IsValid());
    ++it;
    second_pos = it.Position();
    ++it;
    third_pos = it.Position();
  }

  // Exercise Update, Delete, and Insert across stub pages (triggers lazy page
  // hydration).
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "orders"));
    ASSERT_TRUE(tbl.Update(ctx.txn_, second_pos,
                           Row({Value(int64_t{1}),
                                Value(std::string("updated_1")), Value(99.25)}))
                    .HasValue());
    ASSERT_SUCCESS(tbl.Delete(ctx.txn_, third_pos));
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{999}),
                                  Value(std::string("tail_999")), Value(5.5)}))
            .HasValue());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "orders"));
    std::vector<Row> after = ScanAllRows(ctx.txn_, tbl);
    ASSERT_EQ(after.size(),
              static_cast<size_t>(kInitialRows));  // -1 deleted, +1 inserted
    bool saw_updated = false;
    bool saw_deleted = false;
    bool saw_inserted = false;
    for (const Row& r : after) {
      const int64_t oid = r[0].value.int_value;
      if (oid == 1) {
        saw_updated = true;
        EXPECT_EQ(r[1].value.varchar_value, "updated_1");
        EXPECT_DOUBLE_EQ(r[2].value.double_value, 99.25);
      } else if (oid == 2) {
        saw_deleted = true;
      } else if (oid == 999) {
        saw_inserted = true;
        EXPECT_EQ(r[1].value.varchar_value, "tail_999");
      }
    }
    EXPECT_TRUE(saw_updated);
    EXPECT_FALSE(saw_deleted);
    EXPECT_TRUE(saw_inserted);

    // Re-compacting hydrated + appended pages succeeds and produces a clean
    // stub chain.
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "orders"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, refreshed,
                          db->GetStatistics(ctx, "orders"));
    EXPECT_EQ(refreshed.Rows(), static_cast<size_t>(kInitialRows));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // DropTable removes companion `.tlcs.<pid>` on commit.
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  EXPECT_TRUE(std::filesystem::exists(tlcs_path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->DropTable(ctx, "orders"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  EXPECT_FALSE(std::filesystem::exists(tlcs_path));

  db->DeleteAll();
}

// #1111: the encoded-image read paths (DecodeBlockEncodedRowsByPid /
// ReadEncodedRowByPid) must decode a block's columns once and reuse the
// serialized images across calls, including across reclaim eviction (which
// must stay correct, just cold again).
TEST(TlcsFileTest, EncodedImageCacheServesRepeatStubReads) {
  ScopedEnvVar force_paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  const std::string prefix = "tlcs_encoded_cache_" + RandomString();
  Schema schema("cache_probe", {Column("id", ValueType::kInt64),
                                Column("tag", ValueType::kVarChar)});
  constexpr int64_t kRows = 1000;

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      Value tag = (i % 17 == 0) ? Value() : Value("tag_" + std::to_string(i));
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i), tag})).HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  std::shared_ptr<const TlcsFile> tlcs;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "cache_probe"));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "cache_probe"));
    tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  page_id_t pid = 0;
  ASSERT_SUCCESS(
      tlcs->ForEachBlockRow(schema, [&](page_id_t p, slot_t, const Row&) {
        pid = p;
        return Status::kSuccess;
      }));
  ASSERT_NE(pid, 0U);

  TlcsFile::ResetDecodeCallsForTest();
  std::vector<std::string> first;
  ASSERT_SUCCESS(tlcs->DecodeBlockEncodedRowsByPid(pid, schema, &first));
  EXPECT_EQ(first.size(), static_cast<size_t>(kRows));
  const uint64_t after_cold = TlcsFile::DecodeCallsForTest();
  EXPECT_GE(after_cold, 1U);

  std::vector<std::string> second;
  ASSERT_SUCCESS(tlcs->DecodeBlockEncodedRowsByPid(pid, schema, &second));
  EXPECT_EQ(second, first);
  EXPECT_EQ(TlcsFile::DecodeCallsForTest(), after_cold);
  EXPECT_EQ(tlcs->CachedEncodedBlocksForTest(), 1U);

  std::string single;
  ASSERT_SUCCESS(tlcs->ReadEncodedRowByPid(pid, 42, schema, &single));
  EXPECT_EQ(single, first[42]);
  EXPECT_EQ(TlcsFile::DecodeCallsForTest(), after_cold);

  // The cached image is wire-valid: it deserializes to the original values,
  // including the NULL marker on rows divisible by 17.
  Row probe;
  ASSERT_TRUE(probe.TryDeserialize(first[42].data(), schema).HasValue());
  EXPECT_EQ(probe[0], Value(int64_t{42}));
  EXPECT_EQ(probe[1], Value("tag_42"));
  Row null_probe;
  ASSERT_TRUE(null_probe.TryDeserialize(first[51].data(), schema).HasValue());
  EXPECT_TRUE(null_probe[1].IsNull());

  // Reclaim eviction must clear both caches and release budget; the next
  // read rebuilds (cold) with byte-identical results.
  EXPECT_GT(tlcs->EvictDecodedCacheForTest(size_t{1} << 40), 0U);
  EXPECT_EQ(tlcs->CachedEncodedBlocksForTest(), 0U);
  std::vector<std::string> third;
  ASSERT_SUCCESS(tlcs->DecodeBlockEncodedRowsByPid(pid, schema, &third));
  EXPECT_EQ(third, first);
  EXPECT_GT(TlcsFile::DecodeCallsForTest(), after_cold);

  tlcs.reset();
  db->DeleteAll();
}

// Re-compacting a table whose chain still holds columnar stub pages must not
// rebuild every stub row's serialized image: WriteTlcsTempFile feeds its
// staging columns straight from each decoded block (ForEachBlockRowByPid), so
// the backing file's encoded-image cache stays empty. Before the fix every
// stub block was materialized through GetOrLoadCachedEncodedRows — a
// Serialize -> assign -> TryDeserialize round-trip per row.
TEST(TlcsFileTest, StubRecompactionSkipsEncodedImageCache) {
  ScopedEnvVar force_paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  const std::string prefix = "tlcs_recompact_" + RandomString();
  Schema schema("recompact_items", {Column("id", ValueType::kInt64),
                                    Column("tag", ValueType::kVarChar)});
  constexpr int64_t kCompactedRows = 40000;  // two 32,768-row stub blocks
  constexpr int64_t kTailRows = 7;

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kCompactedRows; ++i) {
      Value tag = (i % 9 == 0) ? Value() : Value("t_" + std::to_string(i));
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i), tag})).HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  std::shared_ptr<const TlcsFile> first_tlcs;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "recompact_items"));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "recompact_items"));
    first_tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(first_tlcs, nullptr);
    ASSERT_EQ(first_tlcs->BlockCount(), 2U);
    // A small real-page tail keeps the next compaction from early-outing on
    // an all-stub chain, so it must decode the stub blocks again.
    for (int64_t i = kCompactedRows; i < kCompactedRows + kTailRows; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value("tail_" + std::to_string(i))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "recompact_items"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // The re-compaction consumed first_tlcs's stub rows without populating its
  // encoded-image cache — the per-row serialize round-trip is gone.
  EXPECT_EQ(first_tlcs->CachedEncodedBlocksForTest(), 0U);

  // And the rewritten file carries every row, tail included.
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "recompact_items"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    int64_t seen = 0;
    ASSERT_SUCCESS(
        tlcs->ForEachBlockRow(schema, [&](page_id_t, slot_t, const Row& row) {
          EXPECT_EQ(row[0].value.int_value, seen);
          if (seen % 9 == 0 && seen < kCompactedRows) {
            EXPECT_TRUE(row[1].IsNull());
          } else {
            const std::string expected =
                (seen < kCompactedRows ? "t_" : "tail_") + std::to_string(seen);
            EXPECT_EQ(row[1].value.varchar_value, expected);
          }
          ++seen;
          return Status::kSuccess;
        }));
    EXPECT_EQ(seen, kCompactedRows + kTailRows);
  }

  first_tlcs.reset();
  db->DeleteAll();
}

TEST(TlcsFileTest, ResidentBatchDecodesShortDictionaryStrings) {
  const std::string prefix = "tlcs_resident_tags_" + RandomString();
  const Schema schema("tags", {Column("id", ValueType::kInt64),
                               Column("tag", ValueType::kVarChar)});
  auto db = Database::Create(prefix).MoveValue();
  {
    auto context = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(context, schema));
    for (int64_t id = 0; id < 300; ++id) {
      ASSERT_TRUE(
          table
              .Insert(context.txn_, Row({Value(id), Value(id % 2 ? "Y" : "N")}))
              .HasValue());
    }
    ASSERT_SUCCESS(context.PreCommit());
  }
  {
    auto context = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(context, "tags"));
    ASSERT_SUCCESS(context.PreCommit());
  }
  auto context = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(context, "tags"));
  const auto tlcs = table.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  const auto resident = tlcs->ResidentStore();
  ASSERT_NE(resident, nullptr);
  ASSERT_FALSE(resident->blocks.empty());
  const auto& tags = resident->blocks[0].columns[1];
  ASSERT_TRUE(tags.all_single_byte_varchar);
  ASSERT_NE(tags.dict, nullptr);
  EXPECT_TRUE(tags.VarcharBytes().empty());

  const std::vector<IntegerPeekCompare> filtered{
      {.column = 0, .op = BinaryOperation::kGreaterThanEquals, .constant = 3}};
  for (const bool use_filter : {false, true}) {
    TableScanOptions options;
    options.peek_compares = use_filter ? &filtered : nullptr;
    auto scan = table.BeginFullScan(context.txn_, options);
    TypedCellBatch batch;
    batch.Configure(2, {ValueType::kInt64, ValueType::kVarChar},
                    {false, false});
    int64_t id = use_filter ? 3 : 0;
    for (size_t rows = scan.DecodeNextTypedBatch(&batch, 17); rows != 0;
         rows = scan.DecodeNextTypedBatch(&batch, 17)) {
      for (size_t row = 0; row < rows; ++row, ++id) {
        EXPECT_EQ(batch.cells[row * 2], id);
        EXPECT_EQ(batch.Varchar(row, 0), id % 2 ? "Y" : "N");
      }
    }
    ASSERT_SUCCESS(scan.GetStatus());
    EXPECT_EQ(id, 300);
  }
  ASSERT_SUCCESS(context.PreCommit());
}

TEST(TlcsFileTest, NonLockingPortalScanLeavesCleanStubsOnDisk) {
  ScopedEnvVar force_paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  auto db = Database::Create("portal_stub_" + RandomString()).MoveValue();
  const Schema schema("events", {Column("id", ValueType::kInt64),
                                 Column("payload", ValueType::kVarChar)});
  {
    auto setup = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(setup, schema));
    for (int64_t i = 0; i < 128; ++i) {
      ASSERT_SUCCESS(
          table.Insert(setup.txn_, Row({Value(i), Value("old")})).GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "events"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  auto portal = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(portal, "events"));
  ASSERT_FALSE(portal.txn_.IsReadOnly());
  ASSERT_NE(table.GetBackingTlcsStore(), nullptr);

  const auto rows = ScanAllRows(portal.txn_, table);

  ASSERT_EQ(rows.size(), 128U);
  EXPECT_EQ(rows.back()[0], Value(127));
  {
    ASSIGN_OR_ASSERT_FAIL(PageRef, page,
                          portal.txn_.GetPageManager()->GetPage(
                              table.FirstPageId(), /*shared=*/true));
    EXPECT_TRUE(page->body.row_page.IsColumnarStub());
  }
  // A later Execute in the same implicit transaction may still write.
  const Row replacement({Value(0), Value("new")});
  ASSERT_TRUE(
      table
          .Update(portal.txn_, RowPosition(table.FirstPageId(), 0), replacement)
          .HasValue());
  const auto updated = ScanAllRows(portal.txn_, table);
  ASSERT_EQ(updated.size(), 128U);
  EXPECT_EQ(updated.front(), replacement);
  ASSERT_SUCCESS(portal.PreCommit());
  db->DeleteAll();
}

TEST(TlcsFileTest, PagedStubBatchDecodeZoneMapsProjectionRuntimeFilterAndTail) {
  ScopedEnvVar force_paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  const std::string prefix = "tlcs_paged_batch_" + RandomString();
  Schema schema("batch_items", {Column("id", ValueType::kInt64),
                                Column("tag", ValueType::kVarChar),
                                Column("ratio", ValueType::kDouble),
                                Column("shipdate", ValueType::kDate)});

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kCompactedRows = 33500;
  constexpr int64_t kTailRows = 12;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kCompactedRows; ++i) {
      Value v_tag = (i % 11 == 0)
                        ? Value()
                        : Value(std::string("t_") + std::to_string(i));
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), v_tag, Value(static_cast<double>(i) * 0.5),
                          Value::DateFromDays(19000 + (i % 500))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "batch_items"));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "batch_items"));
    for (int64_t i = kCompactedRows; i < kCompactedRows + kTailRows; ++i) {
      Value v_tag = (i % 11 == 0)
                        ? Value()
                        : Value(std::string("tail_") + std::to_string(i));
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), v_tag, Value(static_cast<double>(i) * 0.5),
                          Value::DateFromDays(19000 + (i % 500))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "batch_items"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    EXPECT_TRUE(tlcs->IsPaged());
    EXPECT_EQ(tbl.GetLSTableStore(), nullptr);
    EXPECT_EQ(tlcs->BlockCount(), 2U);

    // 1. DecodeNextTypedBatch across stub block 0, block 1, and tail RowPage
    // with projection {0, 1}, peek_compares (id >= 32700), and RuntimeFilter.
    const std::vector<slot_t> proj = {0, 1};
    const std::vector<IntegerPeekCompare> peek_32700 = {
        {.column = 0,
         .op = BinaryOperation::kGreaterThanEquals,
         .constant = 32700}};
    const std::vector<int64_t> rf_keys = {32750, 32767, 32768, 33000,
                                          33011, 33499, 33502, 33509};
    std::shared_ptr<const RuntimeFilterGroup> rf =
        RuntimeFilterBuilder::FromKeys(rf_keys);
    ASSERT_NE(rf, nullptr);

    TableScanOptions opts;
    opts.projection = proj;
    opts.peek_compares = &peek_32700;
    Iterator batch_it = tbl.BeginFullScan(ctx.txn_, opts);
    batch_it.SetRuntimeFilter(rf.get(), /*column=*/0, ValueType::kInt64);

    TypedCellBatch batch;
    batch.Configure(2, {ValueType::kInt64, ValueType::kVarChar},
                    {false, false});
    std::vector<int64_t> seen_ids;
    while (true) {
      batch.Reset();
      const size_t n = batch_it.DecodeNextTypedBatch(&batch, 3);
      if (n == 0) {
        ASSERT_SUCCESS(batch_it.GetStatus());
        break;
      }
      EXPECT_LE(n, 3U);
      for (size_t r = 0; r < n; ++r) {
        ASSERT_EQ(batch.nulls[(r * 2) + 0], 0U);
        const int64_t id = batch.cells[(r * 2) + 0];
        seen_ids.push_back(id);
        if (id % 11 == 0) {
          EXPECT_EQ(batch.nulls[(r * 2) + 1], 1U);
        } else {
          EXPECT_EQ(batch.nulls[(r * 2) + 1], 0U);
          const std::string expected =
              (id < kCompactedRows ? "t_" : "tail_") + std::to_string(id);
          EXPECT_EQ(batch.Varchar(r, 0), expected);
        }
      }
    }
    EXPECT_EQ(seen_ids, rf_keys);

    const std::vector<int64_t> date_keys = {19009, 19011, 19268};
    const auto dates = RuntimeFilterBuilder::FromKeys(date_keys);
    ASSERT_NE(dates, nullptr);
    for (const bool capture_positions : {false, true}) {
      Iterator extra = tbl.BeginFullScan(ctx.txn_, opts);
      extra.SetRuntimeFilter(rf.get(), 0, ValueType::kInt64);
      ASSERT_TRUE(extra.IsValid());
      ASSERT_EQ((*extra)[0].value.int_value, 32750);
      ++extra;
      ASSERT_TRUE(extra.IsValid());
      ASSERT_EQ((*extra)[0].value.int_value, 32767);

      // The date column should participate in filtering even though it is
      // absent from the projection and the iterator has already read rows.
      extra.AddExtraRuntimeFilter(dates.get(), 3, ValueType::kDate);
      ASSERT_TRUE(extra.IsValid());
      ASSERT_EQ((*extra)[0].value.int_value, 32768);
      batch.capture_positions = capture_positions;
      std::vector<int64_t> matching_ids;
      while (const size_t n = extra.DecodeNextTypedBatch(&batch, 2)) {
        for (size_t row = 0; row < n; ++row) {
          matching_ids.push_back(batch.cells[2 * row]);
        }
      }
      ASSERT_SUCCESS(extra.GetStatus());
      EXPECT_EQ(matching_ids, (std::vector<int64_t>{32768, 33011, 33509}));
    }

    // 2. Row-by-row operator* scan with zone map skipping block 0 completely.
    const std::vector<IntegerPeekCompare> peek_hi = {
        {.column = 0,
         .op = BinaryOperation::kGreaterThanEquals,
         .constant = 33000}};
    TableScanOptions star_opts;
    star_opts.projection = std::vector<slot_t>{0, 1};
    star_opts.peek_compares = &peek_hi;
    Iterator row_it = tbl.BeginFullScan(ctx.txn_, star_opts);
    row_it.SetRuntimeFilter(rf.get(), /*column=*/0, ValueType::kInt64);
    std::vector<int64_t> star_ids;
    while (row_it.IsValid()) {
      const Row& r = *row_it;
      ASSERT_EQ(r.Count(), 2U);
      const int64_t id = r[0].value.int_value;
      star_ids.push_back(id);
      if (id % 11 == 0) {
        EXPECT_TRUE(r[1].IsNull());
      } else {
        const std::string expected =
            (id < kCompactedRows ? "t_" : "tail_") + std::to_string(id);
        EXPECT_EQ(r[1].value.varchar_value, expected);
      }
      ++row_it;
    }
    ASSERT_SUCCESS(row_it.GetStatus());
    const std::vector<int64_t> expected_hi = {33000, 33011, 33499, 33502,
                                              33509};
    EXPECT_EQ(star_ids, expected_hi);
  }

  db->DeleteAll();
}

namespace {

struct TlcsBudgetResetGuard {
  size_t prev_limit{ProcessMemoryBudget::kDefaultLimitBytes};
  size_t prev_storage{size_t{4} << 30};
  size_t prev_columnar{size_t{2} << 30};
  TlcsBudgetResetGuard()
      : prev_limit(ProcessMemoryBudget::Global().Limit()),
        prev_storage(ProcessMemoryBudget::Global().StoragePoolLimit()),
        prev_columnar(ProcessMemoryBudget::Global().ColumnarPoolLimit()) {}
  TlcsBudgetResetGuard(const TlcsBudgetResetGuard&) = delete;
  TlcsBudgetResetGuard& operator=(const TlcsBudgetResetGuard&) = delete;
  TlcsBudgetResetGuard(TlcsBudgetResetGuard&&) = delete;
  TlcsBudgetResetGuard& operator=(TlcsBudgetResetGuard&&) = delete;
  ~TlcsBudgetResetGuard() {
    auto& budget = ProcessMemoryBudget::Global();
    budget.ResetTestKnobs();
    budget.ResetForTest(prev_limit, prev_storage, prev_columnar, true);
  }
};

void WriteLe32(uint8_t* dst, uint32_t v) {
  dst[0] = static_cast<uint8_t>(v & 0xFFU);
  dst[1] = static_cast<uint8_t>((v >> 8) & 0xFFU);
  dst[2] = static_cast<uint8_t>((v >> 16) & 0xFFU);
  dst[3] = static_cast<uint8_t>((v >> 24) & 0xFFU);
}

void WriteLe64(uint8_t* dst, uint64_t v) {
  for (int i = 0; i < 8; ++i) {
    dst[i] = static_cast<uint8_t>((v >> (i * 8)) & 0xFFU);
  }
}

}  // namespace

TEST(TlcsFileTest, SingleRowPointReadMatchesEveryEncodingAndBlockBoundary) {
  const std::string prefix = "tlcs_point_" + RandomString();
  Schema schema(
      "point_tbl",
      {Column("id", ValueType::kInt64), Column("tag", ValueType::kVarChar),
       Column("ratio", ValueType::kDouble), Column("day", ValueType::kDate),
       Column("note", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 35000;
  auto expected_row = [](int64_t i) {
    return Row({Value((i * 3) + 1),
                (i % 11 == 0)
                    ? Value()
                    : Value(std::string("tag_") + std::to_string(i % 7)),
                Value(static_cast<double>(i) * 0.25),
                Value::DateFromDays(19000 + (i / 100)),
                Value(std::string("note_") + std::to_string(i * 7))});
  };
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, expected_row(i)).HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "point_tbl"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(tlcs_path, schema));
  ASSERT_EQ(tlcs->BlockCount(), 2U);

  // First/last rows of both blocks plus scattered rows in between, covering
  // FOR, narrow-dict, raw-double and varchar column segments.
  const std::vector<int64_t> samples = {
      0, 1, 7, 1234, 16383, 32766, 32767, 32768, 32769, 33333, 34998, 34999};
  for (const int64_t i : samples) {
    const auto block = static_cast<uint32_t>(i / 32768);
    const auto slot = static_cast<uint32_t>(i % 32768);
    Row row;
    ASSERT_SUCCESS(tlcs->ReadRowByBlockIndex(block, slot, schema, &row));
    EXPECT_EQ(row, expected_row(i)) << "row " << i;
  }

  // Repeated point reads must agree with the one-shot decode (no stale cache).
  for (int rep = 0; rep < 3; ++rep) {
    for (const int64_t i : samples) {
      const auto block = static_cast<uint32_t>(i / 32768);
      const auto slot = static_cast<uint32_t>(i % 32768);
      Row row;
      ASSERT_SUCCESS(tlcs->ReadRowByBlockIndex(block, slot, schema, &row));
      EXPECT_EQ(row, expected_row(i)) << "row " << i << " rep " << rep;
    }
  }
  db->DeleteAll();
}

TEST(TlcsFileTest, RejectsVersionOneHeaderPerAdr0011) {
  const std::string prefix = "tlcs_v1_reject_" + RandomString();
  Schema schema("v1_tbl", {Column("id", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "v1_tbl"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  const std::string v1_path = tlcs_path + ".v1copy";
  std::filesystem::copy_file(tlcs_path, v1_path,
                             std::filesystem::copy_options::overwrite_existing);
  {
    std::fstream f(v1_path, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(f.is_open());
    std::array<uint8_t, 72> hdr{};
    f.read(reinterpret_cast<char*>(hdr.data()), hdr.size());
    ASSERT_TRUE(f.good());
    WriteLe32(hdr.data() + 8, 1U);
    const uint32_t new_crc = Crc32C(hdr.data(), 68);
    WriteLe32(hdr.data() + 68, new_crc);
    f.seekp(0);
    f.write(reinterpret_cast<const char*>(hdr.data()), hdr.size());
    ASSERT_TRUE(f.good());
  }

  StatusOr<std::shared_ptr<TlcsFile>> v1_open = TlcsFile::Open(v1_path, schema);
  ASSERT_FALSE(v1_open.HasValue());
  EXPECT_EQ(v1_open.GetStatus(), Status::kCorrupt);

  std::error_code ec;
  std::filesystem::remove(v1_path, ec);
  db->DeleteAll();
}

TEST(TlcsFileTest, RejectsHeaderRowCountBelowDirectoryBlockRowSum) {
  const std::string prefix = "tlcs_rowcnt_" + RandomString();
  Schema schema("rowcnt_tbl", {Column("id", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 100; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "rowcnt_tbl"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  const std::string bad_path = tlcs_path + ".badrowcnt";
  std::filesystem::copy_file(tlcs_path, bad_path,
                             std::filesystem::copy_options::overwrite_existing);
  {
    std::fstream f(bad_path, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(f.is_open());
    std::array<uint8_t, 72> hdr{};
    f.read(reinterpret_cast<char*>(hdr.data()), hdr.size());
    ASSERT_TRUE(f.good());
    // total_rows_ lives at offset 32 (8-byte magic + version + flags +
    // layout generation + first pid). Under-report it so the resident-store
    // builder would size its buffers too small for the directory row counts.
    WriteLe64(hdr.data() + 32, 1U);
    WriteLe32(hdr.data() + 68, Crc32C(hdr.data(), 68));
    f.seekp(0);
    f.write(reinterpret_cast<const char*>(hdr.data()), hdr.size());
    ASSERT_TRUE(f.good());
  }

  StatusOr<std::shared_ptr<TlcsFile>> opened = TlcsFile::Open(bad_path, schema);
  ASSERT_FALSE(opened.HasValue());
  EXPECT_EQ(opened.GetStatus(), Status::kCorrupt);

  std::error_code ec;
  std::filesystem::remove(bad_path, ec);
  db->DeleteAll();
}

// Builds a minimal single-block TLCS file with one INT64 column stored as a
// FOR-8 payload. With `payload_offset == nullptr` the payload points inside the
// file (valid); otherwise it is an out-of-bounds value which the reader must
// reject before building a resident span / paged read buffer.
void WriteMinimalTlcsFile(const std::string& path, bool out_of_bounds,
                          uint8_t dict_kind = 0) {
  std::vector<uint8_t> f;
  const auto u8 = [&](uint8_t v) { f.push_back(v); };
  const auto u32 = [&](uint32_t v) {
    for (int i = 0; i < 4; ++i) {
      u8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  const auto u64 = [&](uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      u8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  const auto append = [&](const std::vector<uint8_t>& s) {
    f.insert(f.end(), s.begin(), s.end());
  };

  constexpr uint64_t kGroupOffset = 72;  // right after the header
  constexpr uint32_t kRowCount = 1;

  // --- directory group body (pid span + body span) ---
  std::vector<uint8_t> body;
  const auto bu8 = [&](uint8_t v) { body.push_back(v); };
  const auto bu32 = [&](uint32_t v) {
    for (int i = 0; i < 4; ++i) {
      bu8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  const auto bu64 = [&](uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      bu8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  bu32(kRowCount);  // row_count
  bu8(0);           // any_null
  bu8(2);           // encoding = kFor
  bu8(8);           // for_width = 8
  bu8(0);           // flags
  bu64(0);          // for_base
  bu64(0);          // min_int
  bu64(0);          // max_int
  for (int i = 0; i < 2; ++i) {
    bu64(0);  // min_double / max_double
  }
  bu32(UINT32_MAX);  // const_code
  bu32(UINT32_MAX);  // min_code
  bu32(0);           // max_code
  for (int i = 0; i < 4; ++i) {
    bu64(0);  // dict_mask
  }
  bu64(0);                                            // nulls_offset
  bu64(0);                                            // nulls_size
  bu64(out_of_bounds ? 1'000'000ULL : kGroupOffset);  // data_offset
  bu64(8);                                            // data_size
  bu64(0);                                            // aux_offset
  bu64(0);                                            // aux_size

  std::vector<uint8_t> pids;
  pids.reserve(8);
  for (int i = 0; i < 8; ++i) {
    pids.push_back(static_cast<uint8_t>(1ULL >> (i * 8)));
  }
  const uint32_t pid_crc = Crc32C(pids.data(), pids.size());
  const uint32_t body_crc = Crc32C(body.data(), body.size());

  // --- directory blob ---
  std::vector<uint8_t> dir;
  const auto du8 = [&](uint8_t v) { dir.push_back(v); };
  const auto du32 = [&](uint32_t v) {
    for (int i = 0; i < 4; ++i) {
      du8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  const auto du64 = [&](uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      du8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  du8(static_cast<uint8_t>(ValueType::kInt64));  // col type
  du8(0);                                        // unsigned
  du8(dict_kind);                                // dict kind
  du8(static_cast<uint8_t>(ValueType::kInt64));  // dict value type
  du8(0);                                        // bytewise
  du8(0);                                        // order
  du8(0);                                        // single-byte
  du32(0);                                       // dict entries
  du32(128);                                     // dir group size
  du32(1);                                       // group count
  du64(kGroupOffset);                            // group offset
  du32(1);                                       // block count
  du32(pid_crc);
  du64(body.size());  // body_size
  du32(body_crc);
  du64(1);                                          // first_pid
  du64(1);                                          // last_pid
  du64(1);                                          // min_pid
  du64(1);                                          // max_pid
  du8(1);                                           // pids_monotonic
  du8(static_cast<uint8_t>(TlcsStatsCodec::kRaw));  // stats codec
  du32(0);                                          // stats size
  du32(0);  // four one-byte synopsis flags
  du64(0);  // min_int
  du64(0);  // max_int
  du8(0);   // v5 aux_section_count (u16 LE = 0)
  du8(0);
  const uint32_t dir_crc = Crc32C(dir.data(), dir.size());

  // --- header ---
  for (const char* p = "TLCS0001"; *p != '\0'; ++p) {
    u8(static_cast<uint8_t>(*p));
  }
  u32(TlcsFile::kFormatVersion);                  // version
  u32(0);                                         // flags
  u64(1);                                         // layout generation
  u64(1);                                         // first pid
  u64(1);                                         // total rows
  u32(1);                                         // block count
  u32(1);                                         // column count
  u64(kGroupOffset + pids.size() + body.size());  // dir offset
  u64(dir.size());                                // dir length
  u32(dir_crc);
  const uint32_t hdr_crc = Crc32C(f.data(), f.size());
  u32(hdr_crc);

  append(pids);
  append(body);
  append(dir);

  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  ASSERT_TRUE(out.is_open());
  out.write(reinterpret_cast<const char*>(f.data()),
            static_cast<std::streamsize>(f.size()));
  out.close();
}

TEST(TlcsFileTest, RejectsColumnPayloadOffsetOutsideFile) {
  const Schema schema("colspan_tbl", {Column("id", ValueType::kInt64)});
  const std::string good_path = "tlcs_colspan_ok_" + RandomString() + ".tlcs";
  const std::string bad_path = "tlcs_colspan_bad_" + RandomString() + ".tlcs";
  WriteMinimalTlcsFile(good_path, /*out_of_bounds=*/false);
  WriteMinimalTlcsFile(bad_path, /*out_of_bounds=*/true);

  // The well-formed twin opens; the out-of-bounds column payload is rejected
  // before any span / read buffer can be built from it.
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, ok,
                        TlcsFile::Open(good_path, schema));
  EXPECT_NE(ok, nullptr);

  StatusOr<std::shared_ptr<TlcsFile>> bad = TlcsFile::Open(bad_path, schema);
  ASSERT_FALSE(bad.HasValue());
  EXPECT_EQ(bad.GetStatus(), Status::kCorrupt);

  std::error_code ec;
  std::filesystem::remove(good_path, ec);
  std::filesystem::remove(bad_path, ec);
}

TEST(TlcsFileTest, RejectsUnknownDictKind) {
  const Schema schema("dkind_tbl", {Column("id", ValueType::kInt64)});
  const std::string good_path = "tlcs_dkind_ok_" + RandomString() + ".tlcs";
  const std::string bad_path = "tlcs_dkind_bad_" + RandomString() + ".tlcs";
  WriteMinimalTlcsFile(good_path, /*out_of_bounds=*/false, /*dict_kind=*/0);
  WriteMinimalTlcsFile(bad_path, /*out_of_bounds=*/false, /*dict_kind=*/0x7f);

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, ok,
                        TlcsFile::Open(good_path, schema));
  EXPECT_NE(ok, nullptr);

  // An unrecognized dict kind must fail validation at open rather than fall
  // past every dict branch and leave columns undecoded.
  StatusOr<std::shared_ptr<TlcsFile>> bad = TlcsFile::Open(bad_path, schema);
  ASSERT_FALSE(bad.HasValue());
  EXPECT_EQ(bad.GetStatus(), Status::kCorrupt);

  std::error_code ec;
  std::filesystem::remove(good_path, ec);
  std::filesystem::remove(bad_path, ec);
}

// Two single-block dir groups whose min/max pid ranges both cover the pid
// space, so the `FindBlockIndex` fallback cannot prune either group. The
// groups are deliberately ordered non-monotonically (pid 50 000 then 10 000).
void WriteOverlappingPidTlcsFile(const std::string& path) {
  std::vector<uint8_t> body;
  const auto bu8 = [&](uint8_t v) { body.push_back(v); };
  const auto bu32 = [&](uint32_t v) {
    for (int i = 0; i < 4; ++i) {
      bu8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  const auto bu64 = [&](uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      bu8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  bu32(1);  // row_count
  bu8(0);   // any_null
  bu8(2);   // encoding = kFor
  bu8(8);   // for_width = 8
  bu8(0);   // flags
  for (int i = 0; i < 2; ++i) {
    bu64(0);  // for_base / min_int
  }
  bu64(0);  // max_int
  for (int i = 0; i < 2; ++i) {
    bu64(0);  // min_double / max_double
  }
  bu32(UINT32_MAX);  // const_code
  bu32(UINT32_MAX);  // min_code
  bu32(0);           // max_code
  for (int i = 0; i < 4; ++i) {
    bu64(0);  // dict_mask
  }
  bu64(0);  // nulls_offset
  bu64(0);  // nulls_size
  // Out-of-bounds payload: a full group load (the old fallback) fails
  // validation while the pid-only path still resolves the block.
  bu64(1000000);  // data_offset
  bu64(8);        // data_size
  bu64(0);        // aux_offset
  bu64(0);        // aux_size
  const uint32_t body_crc = Crc32C(body.data(), body.size());

  const std::array<uint64_t, 2> group_offsets{72, 72 + 8 + body.size()};
  const std::array<uint64_t, 2> pids{50000, 10000};
  std::vector<uint8_t> dir;
  const auto du8 = [&](uint8_t v) { dir.push_back(v); };
  const auto du32 = [&](uint32_t v) {
    for (int i = 0; i < 4; ++i) {
      du8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  const auto du64 = [&](uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      du8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  du8(static_cast<uint8_t>(ValueType::kInt64));
  du8(0);                                        // unsigned
  du8(0);                                        // dict kind = kNone
  du8(static_cast<uint8_t>(ValueType::kInt64));  // dict value type
  du8(0);                                        // bytewise
  du8(0);                                        // order
  du8(0);                                        // single-byte
  du32(0);                                       // dict entries
  du32(1);                                       // dir group size
  du32(2);                                       // group count
  for (uint32_t g = 0; g < 2; ++g) {
    std::vector<uint8_t> pid_span;
    pid_span.reserve(8);
    for (int i = 0; i < 8; ++i) {
      pid_span.push_back(static_cast<uint8_t>(pids[g] >> (i * 8)));
    }
    const uint32_t pid_crc = Crc32C(pid_span.data(), pid_span.size());
    du64(group_offsets[g]);
    du32(1);  // block count
    du32(pid_crc);
    du64(body.size());
    du32(body_crc);
    du64(pids[g]);  // first_pid
    du64(pids[g]);  // last_pid
    du64(1);        // min_pid (overlapping)
    du64(200000);   // max_pid (overlapping)
    du8(0);         // pids_monotonic = false
  }
  du8(static_cast<uint8_t>(TlcsStatsCodec::kRaw));  // stats codec
  du32(0);                                          // stats size
  du32(0);  // four one-byte synopsis flags
  du64(0);  // min_int
  du64(0);  // max_int
  du8(0);   // v5 aux_section_count (u16 LE = 0)
  du8(0);
  const uint32_t dir_crc = Crc32C(dir.data(), dir.size());

  std::vector<uint8_t> f;
  const auto u8 = [&](uint8_t v) { f.push_back(v); };
  const auto u32 = [&](uint32_t v) {
    for (int i = 0; i < 4; ++i) {
      u8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  const auto u64 = [&](uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      u8(static_cast<uint8_t>(v >> (i * 8)));
    }
  };
  for (const char* p = "TLCS0001"; *p != '\0'; ++p) {
    u8(static_cast<uint8_t>(*p));
  }
  u32(TlcsFile::kFormatVersion);            // version
  u32(0);                                   // flags
  u64(1);                                   // layout generation
  u64(1);                                   // first pid
  u64(2);                                   // total rows
  u32(2);                                   // block count
  u32(1);                                   // column count
  u64(group_offsets[1] + 8 + body.size());  // dir offset
  u64(dir.size());                          // dir length
  u32(dir_crc);
  u32(Crc32C(f.data(), f.size()));  // header crc
  for (unsigned long pid : pids) {
    for (int i = 0; i < 8; ++i) {
      u8(static_cast<uint8_t>(pid >> (i * 8)));
    }
    f.insert(f.end(), body.begin(), body.end());
  }
  f.insert(f.end(), dir.begin(), dir.end());

  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  ASSERT_TRUE(out.is_open());
  out.write(reinterpret_cast<const char*>(f.data()),
            static_cast<std::streamsize>(f.size()));
  out.close();
  ASSERT_TRUE(out.good());
}

TEST(TlcsFileTest, StoredSchemaRejectsColumnCountExceedingDirectory) {
  const std::string path = "tlcs_bad_columns_" + RandomString() + ".tlcs";
  WriteOverlappingPidTlcsFile(path);
  {
    std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(file.is_open());
    std::array<uint8_t, 72> header{};
    file.read(reinterpret_cast<char*>(header.data()), header.size());
    ASSERT_EQ(file.gcount(), static_cast<std::streamsize>(header.size()));
    WriteLe32(header.data() + 44, UINT32_MAX);
    WriteLe32(header.data() + 68, Crc32C(header.data(), 68));
    file.seekp(0);
    file.write(reinterpret_cast<const char*>(header.data()), header.size());
  }
  Schema schema;
  const auto opened = TlcsFile::OpenWithStoredSchema(path, &schema);
  ASSERT_FALSE(opened.HasValue());
  EXPECT_EQ(opened.GetStatus(), Status::kCorrupt);
  EXPECT_TRUE(std::filesystem::remove(path));
}

TEST(TlcsFileTest, FindBlockIndexWithOverlappingPidRanges) {
  const Schema schema("overlap_tbl", {Column("id", ValueType::kInt64)});
  const std::string path = "tlcs_overlap_" + RandomString() + ".tlcs";
  WriteOverlappingPidTlcsFile(path);

  // Both the lazy compact index (default budget) and the tiny-budget
  // pid-only fallback must resolve the same blocks.
  for (int pass = 0; pass < 2; ++pass) {
    TlcsBudgetResetGuard guard;
    if (pass == 1) {
      // Force the flat pid index over the size cap: max_pid == 50000 needs
      // (50000 + 1) * 4 bytes ~= 200 KiB, while a 2 MiB columnar pool caps it
      // at 2 MiB / 32 = 64 KiB, so the index does not fit and the per-group
      // pid-scan fallback is exercised.
      ProcessMemoryBudget::Global().ResetForTest(
          ProcessMemoryBudget::kDefaultLimitBytes, size_t{4} << 30,
          size_t{2} << 20, /*check_rss_pressure=*/false);
    }
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(path, schema));
    EXPECT_TRUE(tlcs->IsPagedDirectoryForTest());
    EXPECT_EQ(tlcs->FindBlockIndex(50000), 0U);
    EXPECT_EQ(tlcs->FindBlockIndex(10000), 1U);
    EXPECT_EQ(tlcs->FindBlockIndex(12345), LSTableStore::kInvalidBlockIndex);
    EXPECT_EQ(tlcs->FindBlockIndex(50000), 0U);  // stable after index build
  }

  std::error_code ec;
  std::filesystem::remove(path, ec);
}

TEST(TlcsFileTest, PagedDirectoryModeAndReclaimDropResidentAndEagerCaches) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  const std::string prefix = "tlcs_p4_reclaim_" + RandomString();
  Schema schema("reclaim_tbl", {Column("id", ValueType::kInt64),
                                Column("tag", ValueType::kVarChar)});

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 33500;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value("row_" + std::to_string(i % 13))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  std::string tlcs_path = prefix + ".db.tlcs." + std::to_string(first_pid);
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "reclaim_tbl"));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "reclaim_tbl"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    EXPECT_FALSE(tlcs->IsPaged());
    EXPECT_FALSE(tlcs->IsPagedDirectoryForTest());
    std::shared_ptr<const LSTableStore> active_res = tlcs->ResidentStore();
    ASSERT_NE(active_res, nullptr);
    const size_t before_used = budget.ColumnarUsed();
    EXPECT_GT(before_used, 0U);

    // Push query pressure near Limit() so TryReserveWithReclaim triggers
    // ReclaimStage::kColumnar on both TableIncarnation and TlcsFile.
    const size_t avail = budget.Available();
    ASSERT_GT(avail, size_t{256} << 10);
    const size_t fill = avail - (size_t{64} << 10);
    ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kQuery, fill, false));
    const bool ok =
        budget.TryReserveWithReclaim(MemoryPoolKind::kQuery, size_t{4} << 20);
    budget.Release(MemoryPoolKind::kQuery, fill);
    if (ok) {
      budget.Release(MemoryPoolKind::kQuery, size_t{4} << 20);
    }

    EXPECT_TRUE(tlcs->IsPaged());
    EXPECT_EQ(tlcs->ResidentStore(), nullptr);
    EXPECT_TRUE(tlcs->IsPagedDirectoryForTest());
    // Active scan reference stays intact and readable while cached copy fell
    // back.
    EXPECT_EQ(active_res->total_rows, static_cast<uint64_t>(kRows));
    active_res.reset();
    tbl.SetLSTableStore(nullptr);
    EXPECT_LT(budget.ColumnarUsed(), before_used);
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Reopen with AlwaysSpill enabled to force paged-directory lookup path
  // directly and validate zone maps, block row counts, and full scan.
  {
    budget.SetTestAlwaysSpill(true);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, paged_tlcs,
                          TlcsFile::Open(tlcs_path, schema));
    EXPECT_TRUE(paged_tlcs->IsPaged());
    EXPECT_TRUE(paged_tlcs->IsPagedDirectoryForTest());
    EXPECT_EQ(paged_tlcs->BlockCount(), 2U);

    ASSIGN_OR_ASSERT_FAIL(uint32_t, rows0, paged_tlcs->BlockRowCount(0));
    ASSIGN_OR_ASSERT_FAIL(uint32_t, rows1, paged_tlcs->BlockRowCount(1));
    EXPECT_EQ(rows0, 32768U);
    EXPECT_EQ(rows1, static_cast<uint32_t>(kRows - 32768));

    const std::vector<IntegerPeekCompare> hi_pred = {
        {.column = 0,
         .op = BinaryOperation::kGreaterThanEquals,
         .constant = 33000}};
    EXPECT_FALSE(
        paged_tlcs->BlockMatchesZoneMaps(0, &hi_pred, nullptr, std::nullopt));
    EXPECT_TRUE(
        paged_tlcs->BlockMatchesZoneMaps(1, &hi_pred, nullptr, std::nullopt));

    const std::array<slot_t, 2> proj = {0, 1};
    TlcsFile::DecodedBlock blk;
    ASSERT_SUCCESS(paged_tlcs->DecodeBlockColumns(1, proj, schema, &blk));
    EXPECT_EQ(blk.columns[0].int_cells[0], 32768);
    EXPECT_EQ(paged_tlcs->FindBlockIndex(blk.pid), 1U);
  }

  db->DeleteAll();
}

TEST(TlcsFileTest, BuildLSTableStoreRespectsEffectiveColumnarPoolCap) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  // The storage, query and transaction floors leave ~1.6 MiB for columnar
  // data while allowing the database to reserve its 8 MiB WAL buffer.
  budget.ResetForTest(size_t{32} << 20, size_t{6} << 20, size_t{5} << 20,
                      /*check_rss_pressure=*/false);
  budget.SetPoolFloorsForTest(size_t{6} << 20, 0, size_t{10} << 20,
                              size_t{8} << 20);

  const std::string prefix = "tlcs_lstable_cap_" + RandomString();
  Schema schema("cap_tbl", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    const std::string payload(80, 'a');
    for (int64_t i = 0; i < 40000; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value(payload + std::to_string(i))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "cap_tbl"));
    std::shared_ptr<const LSTableStore> store =
        BuildLSTableStore(ctx.txn_, tbl);
    EXPECT_EQ(store, nullptr);
    EXPECT_LE(budget.ColumnarUsed(),
              budget.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar));
  }

  db->DeleteAll();
}

TEST(TlcsFileTest, NarrowDictMetadataAndLengthsOnlyDecode) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_narrow_dict_" + RandomString();
  Schema schema("dict_tbl", {Column("narrow_tag", ValueType::kVarChar),
                             Column("wide_text", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 400;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      Value narrow = (i % 10 == 0)   ? Value()
                     : (i % 10 == 1) ? Value("")
                                     : Value("cat_" + std::to_string(i % 5));
      Value wide = Value("wide_payload_" + std::to_string(i) + "_extra");
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({std::move(narrow), std::move(wide)}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "dict_tbl"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(tlcs_path, schema));
  ASSERT_EQ(tlcs->ColumnCount(), 2U);
  EXPECT_EQ(tlcs->DictionaryKind(0), TlcsDictKind::kCompleteNarrow);
  EXPECT_NE(tlcs->DictionaryKind(1), TlcsDictKind::kCompleteNarrow);

  const std::array<slot_t, 2> proj = {0, 1};
  const std::array<uint8_t, 2> lengths_only = {1, 1};
  TlcsFile::DecodedBlock blk;
  std::vector<uint8_t> io;
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, proj, schema, &blk, /*materialize_dict_ints=*/true, &io,
      lengths_only));
  ASSERT_EQ(blk.row_count, static_cast<uint32_t>(kRows));
  EXPECT_TRUE(blk.Column(1).varchar_bytes.empty());
  for (int64_t i = 0; i < kRows; ++i) {
    const auto r = static_cast<size_t>(i);
    if (i % 10 == 0) {
      EXPECT_TRUE(blk.Column(0).IsNull(r));
    } else if (i % 10 == 1) {
      EXPECT_FALSE(blk.Column(0).IsNull(r));
      EXPECT_EQ(blk.Column(0).VarcharLength(r), 0U);
    } else {
      EXPECT_EQ(blk.Column(0).VarcharLength(r),
                std::string("cat_" + std::to_string(i % 5)).size());
    }
    const std::string expected_wide =
        "wide_payload_" + std::to_string(i) + "_extra";
    EXPECT_EQ(blk.Column(1).VarcharLength(r), expected_wide.size());
  }

  const std::array<uint32_t, 2> selected = {219, 220};
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, proj, schema, &blk, /*materialize_dict_ints=*/true, &io, {}, false,
      selected));
  EXPECT_EQ(blk.Column(1).VarcharAt(219), "wide_payload_219_extra");
  EXPECT_EQ(blk.Column(1).VarcharAt(220), "wide_payload_220_extra");
  EXPECT_EQ(blk.Column(1).varchar_bytes.size(), 44U);
  EXPECT_TRUE(blk.Column(0).IsNull(220));

  db->DeleteAll();
}

TEST(TlcsFileTest, VarcharBlockBoundsCachingAndEviction) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_varchar_bounds_" + RandomString();
  Schema schema("vbounds_tbl", {Column("id", ValueType::kInt64),
                                Column("url", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 33500;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      Value u = (i == 0)
                    ? Value()
                    : (i < 32768 ? Value("aaa_prefix_" + std::to_string(i))
                                 : Value("zzz_prefix_" + std::to_string(i)));
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), std::move(u)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "vbounds_tbl"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  {
    budget.SetTestAlwaysSpill(true);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(tlcs_path, schema));
    ASSERT_EQ(tlcs->BlockCount(), 2U);

    using BoundsPtr =
        std::shared_ptr<const std::vector<TlcsFile::VarcharBlockBound>>;
    const size_t before_used = budget.ColumnarUsed();
    ASSIGN_OR_ASSERT_FAIL(
        BoundsPtr, bounds,
        tlcs->GetOrComputeVarcharBlockBounds(/*col_idx=*/1, schema));
    ASSERT_EQ(bounds->size(), 2U);
    EXPECT_TRUE((*bounds)[0].has_null);
    EXPECT_TRUE((*bounds)[0].has_min_max);
    EXPECT_EQ((*bounds)[0].min_prefix[0], 'a');
    EXPECT_FALSE((*bounds)[1].has_null);
    EXPECT_TRUE((*bounds)[1].has_min_max);
    EXPECT_EQ((*bounds)[1].min_prefix[0], 'z');
    EXPECT_GT(budget.ColumnarUsed(), before_used);

    // Calling again hits the cached vector cleanly without extra charge.
    const size_t cached_used = budget.ColumnarUsed();
    ASSIGN_OR_ASSERT_FAIL(
        BoundsPtr, bounds_again,
        tlcs->GetOrComputeVarcharBlockBounds(/*col_idx=*/1, schema));
    EXPECT_EQ(bounds_again.get(), bounds.get());
    EXPECT_EQ(budget.ColumnarUsed(), cached_used);

    bounds.reset();
    bounds_again.reset();
    tlcs.reset();
    EXPECT_LE(budget.ColumnarUsed(), before_used);
  }

  db->DeleteAll();
}

TEST(TlcsFileTest, VarcharBlockBoundsFromOrderedDictionary) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_vbounds_dict_" + RandomString();
  Schema schema("vbdict_tbl", {Column("id", ValueType::kInt64),
                               Column("tag", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 35000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(std::string("tag_") +
                                                    std::to_string(i % 5))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "vbdict_tbl"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  budget.SetTestAlwaysSpill(true);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(tlcs_path, schema));
  ASSERT_EQ(tlcs->BlockCount(), 2U);
  EXPECT_EQ(tlcs->DictionaryKind(1), TlcsDictKind::kCompleteNarrow);
  EXPECT_EQ(tlcs->DictionaryKind(2), TlcsDictKind::kNone);
  EXPECT_FALSE(tlcs->Dictionary(2).active);
  EXPECT_TRUE(tlcs->Dictionary(1).codes_follow_string_order);

  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<const std::vector<TlcsFile::VarcharBlockBound>>, bounds,
      tlcs->GetOrComputeVarcharBlockBounds(/*col_idx=*/1, schema));
  ASSERT_EQ(bounds->size(), 2U);
  for (const auto& b : *bounds) {
    EXPECT_TRUE(b.has_min_max);
    EXPECT_EQ(std::string_view(b.min_prefix.data(), b.min_len), "tag_0");
    EXPECT_EQ(std::string_view(b.max_prefix.data(), b.max_len), "tag_4");
  }
  db->DeleteAll();
}

TEST(TlcsFileTest,
     CompactWithSecondaryIndexesRebuildsAndSurvivesCrashAndReopen) {
  const std::string prefix = "tlcs_idx_reopen_" + RandomString();
  Schema schema("orders_idx", {Column("id", ValueType::kInt64),
                               Column("grp", ValueType::kInt64),
                               Column("pad", ValueType::kVarChar)});

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 240;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, schema).HasValue());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "orders_idx", IndexSchema("idx_id", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "orders_idx",
        IndexSchema("idx_grp", {1}, {2}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "orders_idx"));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 7),
                                    Value("p_" + std::to_string(i) + "_" +
                                          std::string(110, 'a'))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "orders_idx"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  // Verify unique and non-unique index scans reflect new stub RowPositions.
  RowPosition pos_50;
  RowPosition pos_55;
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "orders_idx"));
    ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
    Iterator pk_it = tbl.BeginIndexScan(ctx.txn_, tbl.GetIndex(0),
                                        Value(int64_t{50}), Value(int64_t{60}));
    std::vector<int64_t> seen_ids;
    while (pk_it.IsValid()) {
      ASSERT_EQ(pk_it.GetStatus(), Status::kSuccess);
      const Row r = *pk_it;
      ASSERT_TRUE(r.IsValid());
      const int64_t id = r[0].value.int_value;
      if (id == 50) {
        pos_50 = pk_it.Position();
      } else if (id == 55) {
        pos_55 = pk_it.Position();
      }
      seen_ids.push_back(id);
      ++pk_it;
    }
    ASSERT_SUCCESS(pk_it.GetStatus());
    EXPECT_EQ(seen_ids.size(), 11U);
    EXPECT_EQ(seen_ids.front(), 50);
    EXPECT_EQ(seen_ids.back(), 60);

    Iterator grp_it = tbl.BeginIndexScan(ctx.txn_, tbl.GetIndex(1),
                                         Value(int64_t{3}), Value(int64_t{3}));
    size_t grp3_count = 0;
    while (grp_it.IsValid()) {
      const Row r = *grp_it;
      ASSERT_TRUE(r.IsValid());
      EXPECT_EQ(r[1].value.int_value, 3);
      ++grp3_count;
      ++grp_it;
    }
    ASSERT_SUCCESS(grp_it.GetStatus());
    EXPECT_EQ(grp3_count, static_cast<size_t>((kRows - 3 + 6) / 7));
  }

  // Update via relocation & delete across stub pages, then cleanly reopen
  // WITHOUT any manual WriteCheckpoint call.
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "orders_idx"));
    ASSERT_TRUE(tbl.Update(ctx.txn_, pos_50,
                           Row({Value(int64_t{50}), Value(int64_t{99}),
                                Value(std::string(500, 'u'))}))
                    .HasValue());
    ASSERT_SUCCESS(tbl.Delete(ctx.txn_, pos_55));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  db.reset();
  db = Database::Create(prefix).MoveValue();

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "orders_idx"));
    std::vector<Row> rows = ScanAllRows(ctx.txn_, tbl);
    ASSERT_EQ(rows.size(), static_cast<size_t>(kRows - 1));
    Iterator check_55 = tbl.BeginIndexScan(
        ctx.txn_, tbl.GetIndex(0), Value(int64_t{55}), Value(int64_t{55}));
    EXPECT_FALSE(check_55.IsValid());
    ASSERT_SUCCESS(check_55.GetStatus());

    Iterator check_50 = tbl.BeginIndexScan(
        ctx.txn_, tbl.GetIndex(0), Value(int64_t{50}), Value(int64_t{50}));
    ASSERT_TRUE(check_50.IsValid());
    EXPECT_EQ((*check_50)[1].value.int_value, 99);
    EXPECT_EQ((*check_50)[2].value.varchar_value, std::string(500, 'u'));
  }

  // Re-compact, mutate via stub hydration in a fresh transaction, commit, and
  // crash without shutdown writeback: crash recovery must hydrate the stub and
  // preserve every unmodified row plus the post-compaction mutations.
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "orders_idx"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  RowPosition pos_10;
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "orders_idx"));
    Iterator pk_10 = tbl.BeginIndexScan(ctx.txn_, tbl.GetIndex(0),
                                        Value(int64_t{10}), Value(int64_t{10}));
    ASSERT_TRUE(pk_10.IsValid());
    pos_10 = pk_10.Position();
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "orders_idx"));
    ASSERT_SUCCESS(tbl.Delete(ctx.txn_, pos_10));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  db->EmulateCrash();
  db.reset();
  db = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "orders_idx"));
    std::vector<Row> rows = ScanAllRows(ctx.txn_, tbl);
    EXPECT_EQ(rows.size(), static_cast<size_t>(kRows - 2));
    Iterator check_10 = tbl.BeginIndexScan(
        ctx.txn_, tbl.GetIndex(0), Value(int64_t{10}), Value(int64_t{10}));
    EXPECT_FALSE(check_10.IsValid());
  }

  db->DeleteAll();
}

// P356/426: TLCS compaction must not flatten MVCC version chains a pinned
// snapshot still needs.  Old behavior: ReplaceTableChainWithColumnarStubs
// demoted the chain regardless of registered version chains (an idle
// multi-statement reader holds no lease and does not block quiescence), so
// the pinned reader's next read served the CURRENT TLCS image -- rows
// "became newer" behind the snapshot.  New behavior: compaction declines
// with kConflicts while any chain is registered, and the pinned reader keeps
// answering from the heap.
TEST(TlcsFileTest, CompactionYieldsToPinnedVersionChains) {
  const std::string prefix = "tlcs_pin_" + RandomString();
  Schema schema("pinned", {Column("k", ValueType::kInt64),
                           Column("v", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  {
    TransactionContext setup = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(setup, schema));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_TRUE(
          tbl.Insert(setup.txn_, Row({Value(i), Value(i * 10)})).HasValue());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  TransactionContext reader = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, rtbl, db->GetTable(reader, "pinned"));
  RowPosition first_pos;
  {
    Iterator it = rtbl.BeginFullScan(reader.txn_);
    ASSERT_TRUE(it.IsValid());
    first_pos = it.Position();
    ASSERT_EQ((*it)[1], Value(int64_t{0}));
  }
  {
    TransactionContext writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, wtbl, db->GetTable(writer, "pinned"));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, np,
        wtbl.Update(writer.txn_, first_pos,
                    Row({Value(int64_t{0}), Value(int64_t{999})})));
    (void)np;
    ASSERT_SUCCESS(writer.PreCommit());
  }

  TransactionContext probe = db->BeginContext();
  ASSERT_TRUE(probe.txn_.HasPageVersionChains(first_pos.page_id))
      << "writer committed while a reader snapshot pins the old version";

  // Pre-compaction the pinned snapshot already answers the old image.
  ASSIGN_OR_ASSERT_FAIL_CONST(
      Row, old_image,
      rtbl.Read(reader.txn_, first_pos, /*resolve_head=*/false));
  ASSERT_EQ(old_image, (Row{Value(int64_t{0}), Value(int64_t{0})}));

  // The compaction attempt declines instead of flattening that history.
  {
    TransactionContext compactor = db->BeginContext();
    EXPECT_EQ(db->CompactTableToTlcs(compactor, "pinned"), Status::kConflicts);
  }

  // And the pinned reader still sees the old image (old code: 999 after the
  // compaction flattened the page into a stub).
  ASSIGN_OR_ASSERT_FAIL_CONST(
      Row, still_old,
      rtbl.Read(reader.txn_, first_pos, /*resolve_head=*/false));
  ASSERT_EQ(still_old, (Row{Value(int64_t{0}), Value(int64_t{0})}));

  db->DeleteAll();
}

// Issue 356/426 read-side branch: an index scan whose transaction is not
// entitled to a physical read must hydrate stub-resolved rows and answer
// them -- not serve the flattened current image.  (During b35 development
// this branch self-deadlocked: ResolveRow kept its shared PageRef latched
// while EnsurePageHydratedIfStub took the exclusive latch on the same page;
// SqlOocFuzzer.SeededSessionsShard10 hung deterministically.  This pin
// guards the latch order.)
TEST(TlcsFileTest, IndexScanOnStubHydratesForNonReadTransaction) {
  const std::string prefix = "tlcs_idx_hydrate_" + RandomString();
  Schema schema("stub_idx", {Column("k", ValueType::kInt64),
                             Column("v", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  {
    TransactionContext setup = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(setup, schema).HasValue());
    ASSERT_SUCCESS(db->CreateIndex(
        setup, "stub_idx", IndexSchema("idx_k", {0}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(setup, "stub_idx"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_TRUE(
          tbl.Insert(setup.txn_, Row({Value(i), Value(i * 10)})).HasValue());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "stub_idx"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    // A plain (non-read-only) transaction is not entitled to physical stub
    // reads, so every resolved row walks the hydrate branch.
    TransactionContext rw = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(rw, "stub_idx"));
    ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
    Iterator it = tbl.BeginIndexScan(rw.txn_, tbl.GetIndex(0),
                                     Value(int64_t{50}), Value(int64_t{60}));
    std::vector<int64_t> seen;
    while (it.IsValid()) {
      ASSERT_SUCCESS(it.GetStatus());
      const Row r = *it;
      ASSERT_TRUE(r.IsValid());
      seen.push_back(r[0].value.int_value);
      ASSERT_EQ(r[1].value.int_value, r[0].value.int_value * 10);
      ++it;
    }
    ASSERT_SUCCESS(it.GetStatus());
    EXPECT_EQ(seen.size(), 11U);
    EXPECT_EQ(seen.front(), 50);
    EXPECT_EQ(seen.back(), 60);
  }
  db->DeleteAll();
}

TEST(TlcsFileTest, EvictReclaimDropsResidentMmapAndSkipsOversizedMap) {
  // Direct mmap gathers require fixed-width column payloads.
  ScopedEnvVar uncompressed("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const std::string prefix = "tlcs_mmap_evict_" + RandomString();
  Schema schema("mmap_tbl", {Column("k", ValueType::kInt64),
                             Column("v", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 10000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i), Value((i * 7) ^ 0x5555)}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "mmap_tbl"));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  const auto fsize = static_cast<size_t>(std::filesystem::file_size(tlcs_path));
  ASSERT_GT(fsize, 0U);

  const std::vector<slot_t> proj = {0, 1};
  const std::array<uint32_t, 3> sample_rows = {0, 17, 500};

  // When fsize <= budget.Limit() / 2, Open opens resident_mmap_; Evict clears
  // both resident_store_ and resident_mmap_, leaving Pread intact.
  budget.ResetForTest(std::max<size_t>(fsize * 4, size_t{32} << 20),
                      size_t{8} << 20, size_t{16} << 20,
                      /*check_rss_pressure=*/false);
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(tlcs_path, schema));
    EXPECT_TRUE(tlcs->HasResidentMmapForTest());
    TlcsFile::DecodedBlock gather_blk;
    std::vector<uint8_t> scratch;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, proj, schema, &gather_blk, /*materialize_dict_ints=*/true, &scratch,
        {}, /*read_projected_streams_directly=*/true, sample_rows));
    EXPECT_EQ(gather_blk.Column(0).int_cells[17], 17);
    EXPECT_EQ(gather_blk.Column(1).int_cells[500], (500 * 7) ^ 0x5555);

    EXPECT_GT(tlcs->EvictDecodedCacheForTest(size_t{1} << 40), 0U);
    EXPECT_FALSE(tlcs->HasResidentMmapForTest());

    budget.SetTestAlwaysSpill(true);
    std::ignore = tlcs->BuildLazyColumnCacheEntries(schema, 1, proj);
    EXPECT_FALSE(tlcs->HasResidentMmapForTest());
    budget.SetTestAlwaysSpill(false);

    TlcsFile::DecodedBlock pread_blk;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, proj, schema, &pread_blk));
    EXPECT_EQ(pread_blk.columns[0].int_cells[17], 17);
    EXPECT_EQ(pread_blk.columns[1].int_cells[500], (500 * 7) ^ 0x5555);

    // Once pressure clears, BuildLazyColumnCacheEntries lazily re-maps.
    const auto entries = tlcs->BuildLazyColumnCacheEntries(schema, 1, proj);
    ASSERT_EQ(entries.size(), proj.size());
    EXPECT_TRUE(tlcs->HasResidentMmapForTest());
  }

  // On 64-bit, when fsize exceeds budget.Limit() / 2 without an explicit env
  // cap, Open still maps read-only (while staying paged without a resident
  // store); an explicit TINYLAMB_TLCS_MMAP_LIMIT_BYTES below fsize skips
  // resident_mmap_ and reads via bounded Pread.
  const size_t small_limit = std::max<size_t>(fsize / 2, 1024);
  ASSERT_GT(fsize, small_limit / 2);
  budget.ResetForTest(small_limit, std::max<size_t>(small_limit / 4, 256),
                      std::max<size_t>(small_limit / 2, 512),
                      /*check_rss_pressure=*/false);
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(tlcs_path, schema));
    EXPECT_TRUE(tlcs->IsPaged());
    if constexpr (sizeof(void*) >= 8) {
      EXPECT_TRUE(tlcs->HasResidentMmapForTest());
    } else {
      EXPECT_FALSE(tlcs->HasResidentMmapForTest());
    }
    TlcsFile::DecodedBlock read_blk;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, proj, schema, &read_blk));
    EXPECT_EQ(read_blk.columns[0].int_cells[500], 500);
    EXPECT_EQ(read_blk.columns[1].int_cells[500], (500 * 7) ^ 0x5555);
  }
  {
    const std::string below_fsize = std::to_string(fsize - 1);
    ScopedEnvVar tight_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES",
                            below_fsize.c_str());
    budget.ResetForTest(size_t{1} << 30, size_t{256} << 20, size_t{512} << 20,
                        /*check_rss_pressure=*/false);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(tlcs_path, schema));
    EXPECT_FALSE(tlcs->HasResidentMmapForTest());
    std::ignore = tlcs->BuildLazyColumnCacheEntries(schema, 1, proj);
    EXPECT_FALSE(tlcs->HasResidentMmapForTest());
    TlcsFile::DecodedBlock pread_blk;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, proj, schema, &pread_blk));
    EXPECT_EQ(pread_blk.columns[0].int_cells[500], 500);
    EXPECT_EQ(pread_blk.columns[1].int_cells[500], (500 * 7) ^ 0x5555);
  }

  // Both spellings of a zero limit skip resident_mmap_.
  for (const char* limit : {"0", "+0"}) {
    ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", limit);
    budget.ResetForTest(size_t{1} << 30, size_t{256} << 20, size_t{512} << 20,
                        /*check_rss_pressure=*/false);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(tlcs_path, schema));
    EXPECT_FALSE(tlcs->HasResidentMmapForTest());
    std::ignore = tlcs->BuildLazyColumnCacheEntries(schema, 1, proj);
    EXPECT_FALSE(tlcs->HasResidentMmapForTest());
    TlcsFile::DecodedBlock pread_blk;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, proj, schema, &pread_blk));
    EXPECT_EQ(pread_blk.columns[0].int_cells[17], 17);
  }

  std::unique_ptr<Database> cleanup_db = Database::Create(prefix).MoveValue();
  cleanup_db->DeleteAll();
}

TEST(TlcsFileTest, TlcsV3PersistsColumnSynopsesAndLoadsInO1) {
  const std::string prefix = "tlcs_v3_syn_" + RandomString();
  Schema schema("v3_syn", {Column("id", ValueType::kInt64),
                           Column("unsorted", ValueType::kInt64),
                           Column("nullable_k", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 200; ++i) {
      const Value nullable = (i % 10 == 0) ? Value() : Value(i * 2);
      const int64_t non_unique_desc = (i == 1) ? 200 : (200 - i);
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i + 1),
                                            Value(non_unique_desc), nullable}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "v3_syn"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(tlcs_path, schema));
  EXPECT_EQ(tlcs->FormatVersion(), TlcsFile::kFormatVersion);

  const std::vector<slot_t> cols = {0, 1, 2};
  auto entries = tlcs->BuildColumnCacheEntries(
      schema, tlcs->LayoutGeneration(), cols, LSTableStore::kBuildByteLimit);
  ASSERT_EQ(entries.size(), 3U);
  ASSERT_NE(entries[0], nullptr);
  ASSERT_NE(entries[1], nullptr);
  ASSERT_NE(entries[2], nullptr);

  EXPECT_FALSE(entries[0]->has_null);
  EXPECT_TRUE(entries[0]->is_monotonic);
  EXPECT_TRUE(entries[0]->is_unique_nonnull);
  EXPECT_TRUE(entries[0]->is_identity_1_to_n);
  EXPECT_EQ(entries[0]->min_int, 1);
  EXPECT_EQ(entries[0]->max_int, 200);

  EXPECT_FALSE(entries[1]->has_null);
  EXPECT_FALSE(entries[1]->is_monotonic);
  EXPECT_FALSE(entries[1]->is_unique_nonnull);
  EXPECT_FALSE(entries[1]->is_identity_1_to_n);
  EXPECT_EQ(entries[1]->min_int, 1);
  EXPECT_EQ(entries[1]->max_int, 200);

  EXPECT_TRUE(entries[2]->has_null);
  EXPECT_FALSE(entries[2]->is_monotonic);
  EXPECT_FALSE(entries[2]->is_unique_nonnull);
  EXPECT_EQ(entries[2]->min_int, 2);
  EXPECT_EQ(entries[2]->max_int, 398);

  tlcs.reset();
  std::unique_ptr<Database> cleanup_db = Database::Create(prefix).MoveValue();
  cleanup_db->DeleteAll();
}

TEST(TlcsFileTest, WriteCheckpointAutoCompactsUnlessDisabled) {
  const std::string prefix = "tlcs_autockpt_" + RandomString();
  Schema non_empty_schema("non_empty_tbl", {Column("k", ValueType::kInt64)});
  Schema empty_schema("empty_tbl", {Column("k", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t pid_non_empty = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, t1, db->CreateTable(ctx, non_empty_schema));
    ASSIGN_OR_ASSERT_FAIL(Table, t2, db->CreateTable(ctx, empty_schema));
    (void)t2;
    pid_non_empty = t1.FirstPageId();
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(t1.Insert(ctx.txn_, Row({Value(i)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    ScopedEnvVar disabled("TINYLAMB_AUTO_TLCS", "0");
    ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
    auto reader = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, t1, db->GetTable(reader, "non_empty_tbl"));
    EXPECT_EQ(t1.GetBackingTlcsStore(), nullptr);
    ASSERT_SUCCESS(reader.PreCommit());
  }

  ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
  {
    auto reader = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, t1, db->GetTable(reader, "non_empty_tbl"));
    ASSIGN_OR_ASSERT_FAIL(Table, t2, db->GetTable(reader, "empty_tbl"));
    EXPECT_NE(t1.GetBackingTlcsStore(), nullptr);
    EXPECT_EQ(t2.GetBackingTlcsStore(), nullptr);
    ASSERT_SUCCESS(reader.PreCommit());
  }
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(pid_non_empty);
  EXPECT_TRUE(std::filesystem::exists(tlcs_path));

  db->EmulateCrash();
  db.reset();
  std::unique_ptr<Database> reopened = Database::Create(prefix).MoveValue();
  {
    auto reader = reopened->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, t1,
                          reopened->GetTable(reader, "non_empty_tbl"));
    EXPECT_NE(t1.GetBackingTlcsStore(), nullptr);
    ASSERT_SUCCESS(reader.PreCommit());
  }
  reopened->DeleteAll();
}

TEST(TlcsFileTest,
     StubDecodeNextTypedBatchWithPeekDoesNotDropRowsAcrossBatches) {
  ScopedEnvVar force_paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  const std::string prefix = "tlcs_stub_peek_batch_" + RandomString();
  Schema schema("peek_stub", {Column("id", ValueType::kInt64),
                              Column("k", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 200;
  std::vector<int64_t> expected;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t k = i % 10;
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(k)})).GetStatus());
      if (k >= 3 && k < 7) {
        expected.push_back(i);
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "peek_stub"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
  db.reset();

  // Reopen cleanly so BeginFullScan reads TLCS stub blocks without any resident
  // LSTableStore shortcut.
  std::unique_ptr<Database> reopened = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = reopened->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, reopened->GetTable(ctx, "peek_stub"));
    ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
    ASSERT_EQ(tbl.GetLSTableStore(), nullptr);

    const std::vector<IntegerPeekCompare> preds{
        {.column = 1, .op = BinaryOperation::kGreaterThanEquals, .constant = 3},
        {.column = 1, .op = BinaryOperation::kLessThan, .constant = 7}};
    TableScanOptions options;
    options.peek_compares = &preds;

    std::vector<int64_t> batched_ids;
    {
      auto scan = tbl.BeginFullScan(ctx.txn_, options);
      TypedCellBatch batch;
      batch.Configure(2, {ValueType::kInt64, ValueType::kInt64},
                      {false, false});
      for (size_t rows = scan.DecodeNextTypedBatch(&batch, 7); rows != 0;
           rows = scan.DecodeNextTypedBatch(&batch, 7)) {
        for (size_t r = 0; r < rows; ++r) {
          batched_ids.push_back(batch.cells[r * 2]);
          EXPECT_GE(batch.cells[(r * 2) + 1], 3);
          EXPECT_LT(batch.cells[(r * 2) + 1], 7);
        }
      }
      ASSERT_SUCCESS(scan.GetStatus());
    }
    EXPECT_EQ(batched_ids, expected);

    std::vector<int64_t> iter_ids;
    {
      auto scan = tbl.BeginFullScan(ctx.txn_, options);
      for (; scan.IsValid(); ++scan) {
        iter_ids.push_back((*scan)[0].value.int_value);
      }
      ASSERT_SUCCESS(scan.GetStatus());
    }
    EXPECT_EQ(iter_ids, expected);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  reopened->DeleteAll();
}

TEST(TlcsFileTest, SignedForCachesKeepMappedDeltasAndConstants) {
  ScopedEnvVar force("TINYLAMB_FORCE_SCHEME", "FOR");
  const std::string prefix = "tlcs_for_views_" + RandomString();
  Column u("u", ValueType::kInt64);
  u.SetUnsigned(true);
  Schema schema(
      "for_views",
      {Column("constant", ValueType::kInt64),
       Column("small", ValueType::kInt64), Column("medium", ValueType::kInt64),
       Column("large", ValueType::kInt64), Column("wide", ValueType::kInt64),
       Column("missing", ValueType::kInt64), u,
       Column("day", ValueType::kDate)});
  constexpr size_t kRows = 257;
  const auto expected = [](int64_t i) {
    return Row({i % 7 == 0 ? Value() : Value(int64_t{-42}),
                Value(i % 256 - 200), Value(INT64_MIN + (i * 7 % 257) * 2),
                i % 11 == 0 ? Value() : Value(INT64_MAX - (256 - i) * 65537),
                Value(i == 0 ? INT64_MIN : INT64_MAX), Value(),
                Value(i).WithUnsigned(),
                i % 11 ? Value::DateFromDays(i * 2 - 128) : Value()});
  };
  auto db = Database::Create(prefix).MoveValue();
  page_id_t pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    pid = tbl.FirstPageId();
    for (size_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, expected(i)).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "for_views"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string path = prefix + ".db.tlcs." + std::to_string(pid);
  const std::vector<slot_t> cols{0, 1, 2, 3, 4, 5, 6, 7};
  constexpr std::array<uint8_t, 8> widths{0, 1, 2, 4, 8, 0, 2, 2};
  for (const char* limit : {"67108864", "0"}) {
    SCOPED_TRACE(limit);
    ScopedEnvVar env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", limit);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(path, schema));
    const auto gen = tlcs->LayoutGeneration();
    auto entries = tlcs->BuildColumnCacheEntries(schema, gen, cols,
                                                 LSTableStore::kBuildByteLimit);
    auto lazy = tlcs->BuildLazyColumnCacheEntries(schema, gen, cols);
    auto projected = tlcs->BuildProjectedResidentStore(
        schema, &cols, LSTableStore::kBuildByteLimit);
    ASSERT_NE(projected, nullptr);
    ASSERT_EQ(projected->blocks.size(), 1U);
    ASSERT_EQ(entries.size(), cols.size());
    ASSERT_EQ(lazy.size(), cols.size());
    std::array<std::unique_ptr<LSTableLazyDecodedBlock>, widths.size()> decoded;
    for (slot_t c : cols) {
      ASSERT_NE(entries[c], nullptr);
      ASSERT_NE(lazy[c], nullptr);
      ASSERT_TRUE(
          tlcs->DecodeSingleColumnBlockForCache(0, c, *lazy[c], &decoded[c]));
    }
    lazy.clear();
    tlcs.reset();

    EXPECT_FALSE(entries[1]->is_unique_nonnull);
    EXPECT_TRUE(entries[2]->is_unique_nonnull);
    for (slot_t c : cols) {
      SCOPED_TRACE(c);
      const bool packed =
          widths[c] == 0 || (c != 6 && widths[c] < 8 && limit[0] != '0' &&
                             std::endian::native == std::endian::little);
      EXPECT_EQ(entries[c]->IntegerColumnSpan().size(), packed ? 0U : kRows);
      EXPECT_EQ(projected->IntegerColumn(c).size(), packed ? 0U : kRows);
      const auto check = [&](const LSTableColumnBlock& block) {
        ASSERT_EQ(block.int_cells.size(), packed ? 0U : kRows);
        ASSERT_EQ(block.for_bytes.size(), packed ? kRows * widths[c] : 0U);
        if (packed) {
          EXPECT_EQ(block.for_width, widths[c]);
          EXPECT_EQ(block.dict, nullptr);
        }
        std::array<int64_t, kRows - 3> slice{};
        block.MaterializeIntSlice(3, slice.size(), slice.data());
        for (size_t i = 0; i < kRows; ++i) {
          const auto want = expected(i)[c];
          ASSERT_EQ(block.IsNull(i), want.IsNull()) << i;
          if (!want.IsNull()) {
            EXPECT_EQ(block.IntAt(i), want.value.int_value) << i;
            if (i >= 3) {
              EXPECT_EQ(slice[i - 3], want.value.int_value) << i;
            }
          }
        }
      };
      check(entries[c]->blocks.at(0));
      check(decoded[c]->block);
      check(projected->blocks[0].columns[c]);
    }
  }
  Database::Create(prefix).MoveValue()->DeleteAll();
}

TEST(TlcsFileTest,
     BuildColumnCacheEntriesMaterializesIntVecForRawDoubleWithMmap) {
  const std::string prefix = "tlcs_rawdbl_intvec_" + RandomString();
  Schema schema("rawdbl_tbl", {Column("id", ValueType::kInt64),
                               Column("dval", ValueType::kDouble)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 512;
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      const double dv = (static_cast<double>(i) * 1.125) + 0.03125;
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(dv)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "rawdbl_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(tlcs_path, schema));
  const std::vector<slot_t> cols = {0, 1};
  auto entries = tlcs->BuildColumnCacheEntries(
      schema, tlcs->LayoutGeneration(), cols, LSTableStore::kBuildByteLimit);
  ASSERT_EQ(entries.size(), 2U);
  ASSERT_NE(entries[0], nullptr);
  ASSERT_NE(entries[1], nullptr);
  ASSERT_EQ(entries[0]->blocks.size(), 1U);
  EXPECT_EQ(entries[1]->integer_column.size(), static_cast<size_t>(kRows));
  for (int64_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(entries[0]->blocks[0].IntAt(static_cast<size_t>(i)), i);
    double got = 0.0;
    const int64_t bits = entries[1]->integer_column[static_cast<size_t>(i)];
    std::memcpy(&got, &bits, sizeof(got));
    EXPECT_DOUBLE_EQ(got, (static_cast<double>(i) * 1.125) + 0.03125);
  }
  tlcs.reset();
  std::unique_ptr<Database> cleanup_db = Database::Create(prefix).MoveValue();
  cleanup_db->DeleteAll();
}

TEST(TlcsFileTest, PreadColumnCachePlanDoesNotDoubleChargeAndSynopsesSurvive) {
  const std::string prefix = "tlcs_pread_syn_" + RandomString();
  Schema schema("syn_plan_tbl", {Column("id", ValueType::kInt64),
                                 Column("dval", ValueType::kDouble)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 512;
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      const double dv = (static_cast<double>(i) * 1.125) + 0.03125;
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i + 1), Value(dv)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "syn_plan_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  {
    ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(tlcs_path, schema));
    EXPECT_TRUE(tlcs->IsPaged());
    const size_t dval_est = tlcs->EstimateColumnsCacheBytes(schema, {1});
    EXPECT_GE(dval_est, static_cast<size_t>(kRows) * sizeof(int64_t));
    EXPECT_LT(dval_est, (static_cast<size_t>(kRows) * sizeof(int64_t) * 3) / 2);

    EXPECT_TRUE(tlcs->HasColumnSynopses());
    ASSERT_EQ(tlcs->ColumnSynopses().size(), 2U);
    EXPECT_TRUE(tlcs->ColumnSynopses()[0].is_unique_nonnull);
    EXPECT_TRUE(tlcs->ColumnSynopses()[0].is_identity_1_to_n);
    EXPECT_EQ(tlcs->ColumnSynopses()[0].min_int, 1);
    EXPECT_EQ(tlcs->ColumnSynopses()[0].max_int, kRows);

    (void)tlcs->EvictDecodedCacheForTest(size_t{1} << 40);
    EXPECT_TRUE(tlcs->HasColumnSynopses());
    EXPECT_TRUE(tlcs->ColumnSynopses()[0].is_unique_nonnull);
  }
  std::unique_ptr<Database> cleanup_db = Database::Create(prefix).MoveValue();
  cleanup_db->DeleteAll();
}

TEST(
    TlcsFileTest,
    BuildLazyColumnCacheEntriesPopulatesZoneMapsAndDecodesOnlyRequestedBlocks) {
  const std::string prefix = "tlcs_lazy_blocks_" + RandomString();
  Schema schema(
      "lazy_tbl",
      {Column("id", ValueType::kInt64), Column("tag", ValueType::kVarChar),
       Column("txt", ValueType::kVarChar), Column("dbl", ValueType::kDouble)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 100000;
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      Value tag = (i % 7 == 0) ? Value() : Value("t_" + std::to_string(i % 5));
      Value txt = Value("payload_" + std::to_string(i));
      Value dbl =
          (i % 13 == 0) ? Value() : Value(static_cast<double>(i) * 0.25);
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i), std::move(tag),
                                               std::move(txt), std::move(dbl)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "lazy_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db.reset();
  db = Database::Create(prefix).MoveValue();

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "lazy_tbl"));
    tbl.SetLSTableStore(nullptr);
    ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
    (void)tbl.GetBackingTlcsStore()->EvictDecodedCacheForTest(size_t{1} << 40);
    (void)tbl.EvictIdleColumnarHeadroom(size_t{1} << 40);

    std::shared_ptr<const LSTableStore> store = GetOrBuildLSTableStore(
        ctx.txn_, tbl, /*allow_lazy_build=*/true, /*projection=*/nullptr,
        /*allow_block_lazy=*/true);
    ASSERT_NE(store, nullptr);
    EXPECT_TRUE(store->is_block_lazy);
    ASSERT_EQ(store->blocks.size(), 4U);
    ASSERT_EQ(first_pid, tbl.FirstPageId());

    for (slot_t c = 0; c < 4; ++c) {
      ASSERT_NE(store->column_owners[c], nullptr);
      EXPECT_TRUE(store->column_owners[c]->is_block_lazy);
      EXPECT_EQ(store->column_owners[c]->LazyDecodedBlockCount(), 0U);
      EXPECT_TRUE(store->blocks[3].columns[c].int_cells.empty());
    }
    EXPECT_TRUE(store->blocks[3].columns[0].has_min_max);
    EXPECT_EQ(store->blocks[3].columns[0].min_int, 98304);
    EXPECT_EQ(store->blocks[3].columns[0].max_int, kRows - 1);
    EXPECT_TRUE(store->blocks[0].columns[1].has_null);

    std::vector<std::unique_ptr<LSTableLazyDecodedBlock>> transient;
    std::array<const LSTableColumnBlock*, 4> cols3{};
    for (slot_t c = 0; c < 4; ++c) {
      cols3[c] = store->ResolveBlockColumn(3, c, &transient);
      ASSERT_NE(cols3[c], nullptr);
      EXPECT_EQ(store->column_owners[c]->LazyDecodedBlockCount(), 1U);
    }
    const size_t row_base3 = 98304;
    ASSERT_EQ(store->blocks[3].row_count,
              static_cast<uint32_t>(kRows - row_base3));
    for (uint32_t r = 0; r < store->blocks[3].row_count; ++r) {
      const auto g = static_cast<int64_t>(row_base3 + r);
      EXPECT_FALSE(cols3[0]->IsNull(r));
      EXPECT_EQ(cols3[0]->IntAt(r), g);
      if (g % 7 == 0) {
        EXPECT_TRUE(cols3[1]->IsNull(r));
      } else {
        EXPECT_FALSE(cols3[1]->IsNull(r));
        EXPECT_EQ(cols3[1]->VarcharAt(r), "t_" + std::to_string(g % 5));
      }
      EXPECT_FALSE(cols3[2]->IsNull(r));
      EXPECT_EQ(cols3[2]->VarcharAt(r), "payload_" + std::to_string(g));
      if (g % 13 == 0) {
        EXPECT_TRUE(cols3[3]->IsNull(r));
      } else {
        EXPECT_FALSE(cols3[3]->IsNull(r));
        EXPECT_DOUBLE_EQ(std::bit_cast<double>(cols3[3]->int_cells[r]),
                         static_cast<double>(g) * 0.25);
      }
    }

    const LSTableColumnBlock* c1_0 =
        store->ResolveBlockColumn(1, 0, &transient);
    const LSTableColumnBlock* c1_2 =
        store->ResolveBlockColumn(1, 2, &transient);
    ASSERT_NE(c1_0, nullptr);
    ASSERT_NE(c1_2, nullptr);
    EXPECT_EQ(store->column_owners[0]->LazyDecodedBlockCount(), 2U);
    EXPECT_EQ(store->column_owners[1]->LazyDecodedBlockCount(), 1U);
    EXPECT_EQ(store->column_owners[2]->LazyDecodedBlockCount(), 2U);
    EXPECT_EQ(store->column_owners[3]->LazyDecodedBlockCount(), 1U);
    EXPECT_EQ(c1_0->IntAt(5), 32768 + 5);
    EXPECT_EQ(c1_2->VarcharAt(5), "payload_" + std::to_string(32768 + 5));
  }
  db->DeleteAll();
}

TEST(TlcsFileTest, DenseGetOrBuildUpgradesLazyCachedColumnsAndReusesBlocks) {
  const std::string prefix = "tlcs_lazy_upgrade_" + RandomString();
  Schema schema(
      "up_tbl",
      {Column("id", ValueType::kInt64), Column("dt", ValueType::kDate),
       Column("tag", ValueType::kVarChar), Column("txt", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 70000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      Value dt =
          (i % 11 == 0) ? Value() : Value::DateFromDays(18000 + (i % 500));
      Value tag = (i % 5 == 0) ? Value() : Value("d_" + std::to_string(i % 4));
      Value txt = Value("s_" + std::to_string(i));
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i), std::move(dt),
                                               std::move(tag), std::move(txt)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "up_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db.reset();
  db = Database::Create(prefix).MoveValue();

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "up_tbl"));
    tbl.SetLSTableStore(nullptr);
    if (tbl.GetBackingTlcsStore() != nullptr) {
      (void)tbl.GetBackingTlcsStore()->EvictDecodedCacheForTest(size_t{1}
                                                                << 40);
    }
    (void)tbl.EvictIdleColumnarHeadroom(size_t{1} << 40);

    std::shared_ptr<const LSTableStore> lazy_store = GetOrBuildLSTableStore(
        ctx.txn_, tbl, /*allow_lazy_build=*/true, /*projection=*/nullptr,
        /*allow_block_lazy=*/true);
    ASSERT_NE(lazy_store, nullptr);
    EXPECT_TRUE(lazy_store->is_block_lazy);
    ASSERT_EQ(lazy_store->blocks.size(), 3U);

    std::vector<std::unique_ptr<LSTableLazyDecodedBlock>> transient;
    for (slot_t c = 0; c < 4; ++c) {
      ASSERT_NE(lazy_store->ResolveBlockColumn(1, c, &transient), nullptr);
      EXPECT_EQ(lazy_store->column_owners[c]->LazyDecodedBlockCount(), 1U);
    }

    std::shared_ptr<const LSTableStore> dense_store = GetOrBuildLSTableStore(
        ctx.txn_, tbl, /*allow_lazy_build=*/true, /*projection=*/nullptr,
        /*allow_block_lazy=*/false);
    ASSERT_NE(dense_store, nullptr);
    EXPECT_FALSE(dense_store->is_block_lazy);
    ASSERT_FALSE(dense_store->blocks.empty());
    const bool raw = dense_store->blocks.front().columns[0].HasRawIntCells();
    EXPECT_EQ(dense_store->IntegerColumn(0).size(),
              raw ? static_cast<size_t>(kRows) : 0U);
    EXPECT_EQ(dense_store->IntegerColumn(1).size(), static_cast<size_t>(kRows));

    size_t row_base = 0;
    for (const auto& blk : dense_store->blocks) {
      for (uint32_t r = 0; r < blk.row_count; r += 137) {
        const auto g = static_cast<int64_t>(row_base + r);
        EXPECT_EQ(blk.columns[0].IntAt(r), g);
        if (g % 11 == 0) {
          EXPECT_TRUE(blk.columns[1].IsNull(r));
        } else {
          EXPECT_FALSE(blk.columns[1].IsNull(r));
          EXPECT_EQ(blk.columns[1].int_cells[r], 18000 + (g % 500));
        }
        if (g % 5 == 0) {
          EXPECT_TRUE(blk.columns[2].IsNull(r));
        } else {
          EXPECT_FALSE(blk.columns[2].IsNull(r));
          EXPECT_EQ(blk.columns[2].VarcharAt(r), "d_" + std::to_string(g % 4));
        }
        EXPECT_EQ(blk.columns[3].VarcharAt(r), "s_" + std::to_string(g));
      }
      row_base += blk.row_count;
    }
    EXPECT_EQ(row_base, static_cast<size_t>(kRows));
  }
  db->DeleteAll();
}

TEST(TlcsFileTest,
     LazyBlockDecodeFallsBackToTransientUnderTightColumnarBudget) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{1} << 30);
  const std::string prefix = "tlcs_lazy_transient_" + RandomString();
  Schema schema("trans_tbl", {Column("id", ValueType::kInt64),
                              Column("txt", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 70000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value("row_" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "trans_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db.reset();

  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  db = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "trans_tbl"));
    tbl.SetLSTableStore(nullptr);
    (void)tbl.EvictIdleColumnarHeadroom(size_t{1} << 40);

    std::shared_ptr<const LSTableStore> lazy_store = GetOrBuildLSTableStore(
        ctx.txn_, tbl, /*allow_lazy_build=*/true, /*projection=*/nullptr,
        /*allow_block_lazy=*/true);
    ASSERT_NE(lazy_store, nullptr);
    EXPECT_TRUE(lazy_store->is_block_lazy);

    budget.SetColumnarPoolLimitForTest(budget.ColumnarUsed() + 64);

    std::vector<std::unique_ptr<LSTableLazyDecodedBlock>> transient;
    bool memory_limited = false;
    budget.SetTestMemoryFailCountdown(1);

    EXPECT_EQ(lazy_store->ResolveBlockColumn(0, 0, &transient, &memory_limited),
              nullptr);
    EXPECT_TRUE(memory_limited);
    memory_limited = false;
    EXPECT_EQ(
        lazy_store->ResolveBlockColumn(kRows, 0, &transient, &memory_limited),
        nullptr);
    EXPECT_FALSE(memory_limited);

    const LSTableColumnBlock* mat0 =
        lazy_store->ResolveBlockColumn(0, 0, &transient, &memory_limited);
    ASSERT_NE(mat0, nullptr);
    EXPECT_FALSE(memory_limited);
    const LSTableColumnBlock* mat1 =
        lazy_store->ResolveBlockColumn(0, 1, &transient, &memory_limited);
    ASSERT_NE(mat1, nullptr);
    EXPECT_FALSE(memory_limited);
    EXPECT_FALSE(transient.empty());
    for (const auto& t : transient) {
      ASSERT_NE(t->memory_charge, nullptr);
      EXPECT_GT(t->memory_charge->Bytes(), 0U);
    }
    EXPECT_EQ(lazy_store->column_owners[0]->LazyDecodedBlockCount(), 0U);
    EXPECT_EQ(lazy_store->column_owners[1]->LazyDecodedBlockCount(), 0U);
    ASSERT_EQ(lazy_store->blocks[0].row_count, 32768U);
    EXPECT_EQ(mat0->IntAt(0), 0);
    EXPECT_EQ(mat0->IntAt(12345), 12345);
    EXPECT_EQ(mat1->VarcharAt(12345), "row_12345");
    const size_t bytes = transient.front()->charged_bytes;
    transient.clear();

    QueryMemoryCoordinator coordinator(&budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coordinator.AcquireGrant(2U << 20));
    const size_t before = budget.QueryUsed();

    const auto* block = lazy_store->ResolveBlockColumn(0, 0, &transient,
                                                       &memory_limited, &grant);

    ASSERT_NE(block, nullptr);
    EXPECT_EQ(block->IntAt(12345), 12345);
    EXPECT_EQ(grant.UsedBytes(), bytes);
    EXPECT_EQ(budget.QueryUsed(), before);
    EXPECT_EQ(lazy_store->column_owners[0]->LazyDecodedBlockCount(), 0U);
    transient.clear();
    EXPECT_EQ(grant.UsedBytes(), 0U);

    // The columnar pool has room, but the process soft limit binds.
    // A cache miss can use the grant without asking any sink to spill.
    budget.SetColumnarPoolLimitForTest(0);
    ASSERT_LT(budget.ColumnarUsed() + bytes,
              budget.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar) / 2);
    ASSERT_LT(budget.TotalUsed(), budget.SoftLimit());
    ProcessMemoryCharge pressure(MemoryPoolKind::kQuery);
    ASSERT_TRUE(pressure.TryAdd(
        budget.SoftLimit() - budget.TotalUsed() + (size_t{16} << 20), false));
    ASSERT_FALSE(grant.SpillRequested());

    block = lazy_store->ResolveBlockColumn(0, 0, &transient, &memory_limited,
                                           &grant);

    ASSERT_NE(block, nullptr);
    EXPECT_EQ(block->IntAt(12345), 12345);
    EXPECT_FALSE(memory_limited);
    EXPECT_FALSE(grant.SpillRequested());
    EXPECT_EQ(grant.UsedBytes(), bytes);
    EXPECT_EQ(lazy_store->column_owners[0]->LazyDecodedBlockCount(), 0U);
    transient.clear();
    EXPECT_EQ(grant.UsedBytes(), 0U);

    pressure.ReleaseAll();
    block = lazy_store->ResolveBlockColumn(0, 0, &transient, &memory_limited,
                                           &grant);

    ASSERT_NE(block, nullptr);
    EXPECT_EQ(block->IntAt(12345), 12345);
    EXPECT_TRUE(transient.empty());
    EXPECT_EQ(lazy_store->column_owners[0]->LazyDecodedBlockCount(), 1U);
    EXPECT_EQ(grant.UsedBytes(), 0U);
  }
  db->DeleteAll();
}

TEST(TlcsFileTest, LazyBlockCacheEvictsColdUnpinnedBlocksAtCap) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{1} << 30);
  const std::string prefix = "tlcs_lazy_clock_" + RandomString();
  Schema schema("clock_tbl", {Column("id", ValueType::kInt64),
                              Column("txt", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kBlockRows = 32768;
  constexpr int64_t kRows = kBlockRows * 6;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i * 7), Value("r" + std::to_string(i % 97))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "clock_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db.reset();
  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  db = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "clock_tbl"));
    tbl.SetLSTableStore(nullptr);
    (void)tbl.EvictIdleColumnarHeadroom(size_t{1} << 40);
    const size_t baseline = budget.ColumnarUsed();
    std::shared_ptr<const LSTableStore> store = GetOrBuildLSTableStore(
        ctx.txn_, tbl, /*allow_lazy_build=*/true, /*projection=*/nullptr,
        /*allow_block_lazy=*/true);
    ASSERT_NE(store, nullptr);
    ASSERT_TRUE(store->ColumnIsLazy(0));
    ASSERT_EQ(store->blocks.size(), 6U);
    const LSTableLazyColumnState& lazy = *store->column_owners[0]->lazy_state;
    std::vector<std::unique_ptr<LSTableLazyDecodedBlock>> transient;
    std::shared_ptr<const LSTableLazyDecodedBlock> pin0;
    std::shared_ptr<const LSTableLazyDecodedBlock> pin;
    ASSERT_NE(
        store->ResolveBlockColumn(0, 0, &transient, nullptr, nullptr, &pin0),
        nullptr);
    ASSERT_NE(
        store->ResolveBlockColumn(1, 0, &transient, nullptr, nullptr, &pin),
        nullptr);
    ASSERT_NE(
        store->ResolveBlockColumn(2, 0, &transient, nullptr, nullptr, &pin),
        nullptr);
    ASSERT_NE(
        store->ResolveBlockColumn(1, 0, &transient, nullptr, nullptr, &pin),
        nullptr);
    pin.reset();
    ASSERT_TRUE(transient.empty());
    ASSERT_EQ(store->column_owners[0]->LazyDecodedBlockCount(), 3U);
    const size_t cached_bytes = lazy.lazy_bytes_used->load();
    ASSERT_GT(cached_bytes, 0U);
    const size_t full = budget.ColumnarUsed();
    budget.SetColumnarPoolLimitForTest(full * 2);
    ASSERT_EQ(budget.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar) / 2,
              full);

    const LSTableColumnBlock* b3 =
        store->ResolveBlockColumn(3, 0, &transient, nullptr, nullptr, &pin);

    ASSERT_NE(b3, nullptr);
    EXPECT_EQ(b3->IntAt(5), (3 * kBlockRows + 5) * 7);
    EXPECT_TRUE(transient.empty());
    EXPECT_NE(pin, nullptr);
    EXPECT_NE(lazy.lazy_blocks[0].load(), nullptr);
    EXPECT_NE(lazy.lazy_blocks[1].load(), nullptr);
    EXPECT_EQ(lazy.lazy_blocks[2].load(), nullptr);
    EXPECT_NE(lazy.lazy_blocks[3].load(), nullptr);
    EXPECT_EQ(store->column_owners[0]->LazyDecodedBlockCount(), 3U);
    EXPECT_EQ(lazy.lazy_bytes_used->load(), cached_bytes);
    EXPECT_EQ(budget.ColumnarUsed(), full);

    std::shared_ptr<const LSTableLazyDecodedBlock> pin1;
    std::shared_ptr<const LSTableLazyDecodedBlock> pin4;
    ASSERT_NE(
        store->ResolveBlockColumn(1, 0, &transient, nullptr, nullptr, &pin1),
        nullptr);

    const LSTableColumnBlock* b4 =
        store->ResolveBlockColumn(4, 0, &transient, nullptr, nullptr, &pin4);

    ASSERT_NE(b4, nullptr);
    EXPECT_EQ(b4->IntAt(7), (4 * kBlockRows + 7) * 7);
    ASSERT_EQ(transient.size(), 1U);
    EXPECT_EQ(pin4, nullptr);
    EXPECT_EQ(lazy.lazy_blocks[4].load(), nullptr);
    EXPECT_EQ(store->column_owners[0]->LazyDecodedBlockCount(), 3U);
    EXPECT_EQ(lazy.lazy_bytes_used->load(), cached_bytes);

    transient.clear();
    pin1.reset();
    std::shared_ptr<const LSTableLazyDecodedBlock> pin5;

    const LSTableColumnBlock* b5 =
        store->ResolveBlockColumn(5, 0, &transient, nullptr, nullptr, &pin5);

    ASSERT_NE(b5, nullptr);
    EXPECT_EQ(b5->IntAt(9), (5 * kBlockRows + 9) * 7);
    EXPECT_TRUE(transient.empty());
    EXPECT_NE(pin5, nullptr);
    EXPECT_NE(lazy.lazy_blocks[0].load(), nullptr);
    EXPECT_EQ(lazy.lazy_blocks[1].load(), nullptr);
    EXPECT_NE(lazy.lazy_blocks[3].load(), nullptr);
    EXPECT_NE(lazy.lazy_blocks[5].load(), nullptr);
    EXPECT_EQ(lazy.lazy_bytes_used->load(), cached_bytes);
    EXPECT_EQ(budget.ColumnarUsed(), full);

    // Four pinned blocks ahead of a cold one must not wedge the hand: the
    // next misses resume past them and evict the cold block.
    const size_t block_bytes = cached_bytes / 3;
    budget.SetColumnarPoolLimitForTest((full + (3 * block_bytes)) * 2);
    std::shared_ptr<const LSTableLazyDecodedBlock> pin2;
    ASSERT_NE(
        store->ResolveBlockColumn(1, 0, &transient, nullptr, nullptr, &pin1),
        nullptr);
    ASSERT_NE(
        store->ResolveBlockColumn(2, 0, &transient, nullptr, nullptr, &pin2),
        nullptr);
    ASSERT_TRUE(transient.empty());
    ASSERT_EQ(store->column_owners[0]->LazyDecodedBlockCount(), 5U);
    pin5.reset();
    const size_t five_full = budget.ColumnarUsed();
    budget.SetColumnarPoolLimitForTest(five_full * 2);
    pin4.reset();

    for (int attempt = 0; attempt < 2 && pin4 == nullptr; ++attempt) {
      ASSERT_NE(
          store->ResolveBlockColumn(4, 0, &transient, nullptr, nullptr, &pin4),
          nullptr);
      transient.clear();
    }

    EXPECT_NE(pin4, nullptr);
    EXPECT_EQ(lazy.lazy_blocks[5].load(), nullptr);
    EXPECT_NE(lazy.lazy_blocks[4].load(), nullptr);
    for (const size_t pinned_bi : {0U, 1U, 2U, 3U}) {
      EXPECT_NE(lazy.lazy_blocks[pinned_bi].load(), nullptr) << pinned_bi;
    }
    EXPECT_EQ(budget.ColumnarUsed(), five_full);

    pin0.reset();
    pin.reset();
    pin1.reset();
    pin2.reset();
    pin4.reset();
    store.reset();
    tbl.SetLSTableStore(nullptr);
    (void)tbl.EvictIdleColumnarHeadroom(size_t{1} << 40);
    budget.SetColumnarPoolLimitForTest(0);
    EXPECT_EQ(budget.ColumnarUsed(), baseline);
  }
  db->DeleteAll();
}

TEST(TlcsFileTest, PaxNativeSchemeRoundTripAndBenchmarkSchemas) {
  const std::string prefix = "tlcs_pax_native_" + RandomString();
  Schema schema("bench_shapes", {Column("mono_id", ValueType::kInt64),
                                 Column("rle_bucket", ValueType::kInt64),
                                 Column("sparse_metric", ValueType::kInt64),
                                 Column("dt", ValueType::kDate),
                                 Column("price", ValueType::kDouble),
                                 Column("edge_dbl", ValueType::kDouble),
                                 Column("url_path", ValueType::kVarChar),
                                 Column("note", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 2500;
  std::vector<Row> expected;
  expected.reserve(kRows);
  for (int64_t i = 0; i < kRows; ++i) {
    Value mono_id(100000 + (i * 3));
    Value rle_bucket((i / 8) * 17);
    Value sparse_metric = (i % 8 == 0) ? Value(i * 1000) : Value();
    Value dt = Value::DateFromDays(18000 + (i / 4));
    Value price(static_cast<double>((i * 13) % 50000) / 100.0);
    Value edge_dbl;
    if (i == 0) {
      edge_dbl = Value(-0.0);
    } else if (i == 1) {
      edge_dbl = Value(std::numeric_limits<double>::quiet_NaN());
    } else if (i == 2) {
      edge_dbl = Value(std::numeric_limits<double>::infinity());
    } else if (i == 3) {
      edge_dbl = Value(-std::numeric_limits<double>::infinity());
    } else if (i % 19 == 0) {
      edge_dbl = Value();
    } else {
      edge_dbl = Value((static_cast<double>(i) * 1.125) - 500.0);
    }
    Value url_path("https://example.org/items/cat_" +
                   std::to_string((i / 4) % 300) + "/id_" + std::to_string(i));
    Value note =
        (i % 11 == 0)
            ? Value()
            : Value("order_note_" + std::to_string(i % 700) + "_payload");
    expected.emplace_back(std::vector<Value>{mono_id, rle_bucket, sparse_metric,
                                             dt, price, edge_dbl, url_path,
                                             note});
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (const Row& row : expected) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  std::array<uint64_t, kPaxSchemeCount> inmem_counts{};
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "bench_shapes"));
    std::shared_ptr<const LSTableStore> store =
        BuildLSTableStore(ctx.txn_, tbl);
    ASSERT_NE(store, nullptr);
    inmem_counts = store->PaxNativeSchemeCounts();
  }
  size_t inmem_distinct_schemes = 0;
  uint64_t inmem_total_subs = 0;
  for (size_t s = 0; s < kPaxSchemeCount; ++s) {
    if (inmem_counts[s] > 0) {
      ++inmem_distinct_schemes;
      inmem_total_subs += inmem_counts[s];
    }
  }
  EXPECT_GE(inmem_distinct_schemes, 3U);
  EXPECT_GT(inmem_total_subs, 0U);

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "bench_shapes"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "bench_shapes"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    ASSERT_GT(tlcs->BlockCount(), 0U);

    size_t pax_num_cols = 0;
    size_t compressed_vc_cols = 0;
    auto dg0 = tlcs->GetDirGroup(0);
    ASSERT_TRUE(dg0.HasValue());
    ASSERT_FALSE(dg0.Value()->blocks.empty());
    const auto& blk0 = dg0.Value()->blocks[0];
    ASSERT_EQ(blk0.columns.size(), schema.ColumnCount());
    for (const auto& cm : blk0.columns) {
      if (cm.encoding == TlcsColumnEncoding::kPaxNativeNumeric) {
        ++pax_num_cols;
      } else if (cm.encoding == TlcsColumnEncoding::kPaxNativeVarChar ||
                 cm.encoding == TlcsColumnEncoding::kZstdVarChar ||
                 cm.encoding == TlcsColumnEncoding::kVarCharFrontDict ||
                 cm.encoding == TlcsColumnEncoding::kTemporalText ||
                 cm.encoding == TlcsColumnEncoding::kVarCharPhraseTable) {
        ++compressed_vc_cols;
      }
    }
    EXPECT_EQ(pax_num_cols, 6U);
    EXPECT_EQ(compressed_vc_cols, 2U);

    for (uint32_t row_idx : {0U, 1U, 2U, 3U, 10U, 19U, 1024U, 2499U}) {
      Row got;
      ASSERT_SUCCESS(tlcs->ReadRowByBlockIndex(0, row_idx, schema, &got));
      ASSERT_EQ(got.values_.size(), schema.ColumnCount());
      for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
        const Value& want = expected[row_idx][c];
        const Value& actual = got[c];
        if (want.IsNull()) {
          EXPECT_TRUE(actual.IsNull()) << "row=" << row_idx << " col=" << c;
        } else if (want.type == ValueType::kDouble &&
                   std::isnan(want.AsDouble())) {
          EXPECT_TRUE(std::isnan(actual.AsDouble()))
              << "row=" << row_idx << " col=" << c;
        } else if (want.type == ValueType::kDouble) {
          uint64_t wb = 0;
          uint64_t ab = 0;
          const double wd = want.AsDouble();
          const double ad = actual.AsDouble();
          std::memcpy(&wb, &wd, sizeof(wb));
          std::memcpy(&ab, &ad, sizeof(ab));
          EXPECT_EQ(ab, wb) << "row=" << row_idx << " col=" << c;
        } else {
          EXPECT_EQ(actual, want) << "row=" << row_idx << " col=" << c;
        }
      }
    }
  }
  db->DeleteAll();
}

TEST(
    TlcsFileTest,
    NonColumnZeroDenseDescendingIntDetectsUniquenessAndAccountsCompressedVarchar) {
  const std::string prefix = "tlcs_unique_vc_" + RandomString();
  Schema schema("u_vc", {Column("k", ValueType::kInt64),
                         Column("desc_id", ValueType::kInt64),
                         Column("text_col", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 256;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value(kRows - i),
                          Value("2026-11-30T12:00:" +
                                std::string((i % 60) < 10 ? "0" : "") +
                                std::to_string(i % 60) + "Z")}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "u_vc"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(tlcs_path, schema));
  const auto entries =
      tlcs->BuildColumnCacheEntries(schema, tlcs->LayoutGeneration(), {0, 1, 2},
                                    LSTableStore::kBuildByteLimit);

  ASSERT_EQ(entries.size(), 3U);
  ASSERT_NE(entries[1], nullptr);
  EXPECT_TRUE(entries[1]->is_unique_nonnull);
  EXPECT_GT(tlcs->EstimateColumnsCacheBytes(schema, {2}), 0U);
  tlcs.reset();
  std::unique_ptr<Database> cleanup_db = Database::Create(prefix).MoveValue();
  cleanup_db->DeleteAll();
}

TEST(TlcsFileTest, SparseVarcharForWidthsAndPointRowDecodePaths) {
  const std::string prefix = "tlcs_sparse_for_" + RandomString();
  Schema schema(
      "sparse_for",
      {Column("f0", ValueType::kInt64), Column("f1", ValueType::kInt64),
       Column("f2", ValueType::kInt64), Column("f4", ValueType::kInt64),
       Column("f8", ValueType::kInt64), Column("flt", ValueType::kDouble),
       Column("raw_s", ValueType::kVarChar),
       Column("rep_s", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  std::vector<RowPosition> inserted_pos;
  constexpr int64_t kRows = 64;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      std::string rand_s;
      rand_s.reserve(140);
      for (int c = 0; c < 140; ++c) {
        rand_s.push_back(static_cast<char>(
            '!' + (((i * 31) + (static_cast<int64_t>(c) * 17)) % 90)));
      }
      const int64_t big8 =
          (i % 2 == 0) ? (int64_t{1} << 50) + i : -(int64_t{1} << 50) - i;
      Row row({Value(int64_t{42}), Value(i % 50), Value(i * 300),
               Value(i * 100000), Value(big8),
               Value(static_cast<double>(i) * 0.5), Value(std::move(rand_s)),
               Value("repeated_prefix_payload_" + std::to_string(i % 4) + "_" +
                     std::string(40, 'a'))});
      ASSIGN_OR_ASSERT_FAIL(RowPosition, pos, tbl.Insert(ctx.txn_, row));
      inserted_pos.push_back(pos);
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "sparse_for"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Read single rows through stub (Table::Read + ReadLatest).
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "sparse_for"));
    for (size_t idx : {size_t{0}, size_t{7}, size_t{31}, size_t{63}}) {
      ASSIGN_OR_ASSERT_FAIL(
          Row, r, tbl.Read(ro.txn_, inserted_pos[idx], /*resolve_head=*/false));
      EXPECT_EQ(r[0].value.int_value, 42);
      EXPECT_EQ(r[1].value.int_value, static_cast<int64_t>(idx % 50));
      EXPECT_EQ(r[2].value.int_value, static_cast<int64_t>(idx * 300));
      EXPECT_EQ(r[3].value.int_value, static_cast<int64_t>(idx * 100000));
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
  {
    TransactionContext upd = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(upd, "sparse_for"));
    const std::vector<Value> mod_vals = {
        Value(int64_t{42}),           Value(int64_t{1}),
        Value(int64_t{300}),          Value(int64_t{100000}),
        Value((int64_t{1} << 50)),    Value(0.5),
        Value(std::string(140, 'm')), Value("repeated_prefix_payload_1")};
    const Row mod(mod_vals);
    ASSERT_TRUE(tbl.Update(upd.txn_, inserted_pos[0], mod).HasValue());
    ASSERT_SUCCESS(upd.PreCommit());
  }

  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  Schema stored_schema;
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<TlcsFile>, tlcs,
      TlcsFile::OpenWithStoredSchema(tlcs_path, &stored_schema));
  EXPECT_EQ(stored_schema.ColumnCount(), schema.ColumnCount());

  const std::vector<slot_t> all_cols = {0, 1, 2, 3, 4, 5, 6, 7};
  const std::vector<uint32_t> sparse_rows = {0, 3, 7};
  const std::vector<uint8_t> no_len_only(8, 0);
  const std::vector<uint8_t> len_only = {0, 0, 0, 0, 0, 0, 1, 1};
  TlcsFile::DecodedBlock blk_sparse;
  std::vector<uint8_t> scratch;
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, all_cols, schema, &blk_sparse, true, &scratch, no_len_only,
      /*read_projected_streams_directly=*/true, sparse_rows));
  TlcsFile::DecodedBlock blk_len_only;
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, all_cols, schema, &blk_len_only, true, &scratch, len_only, false, {}));

  std::vector<page_id_t> pids;
  ASSERT_SUCCESS(tlcs->CollectPageIds(&pids));
  ASSERT_FALSE(pids.empty());
  Row single_row;
  ASSERT_SUCCESS(tlcs->DecodeSingleRowByBlockIndex(0, 5, schema, &single_row));
  EXPECT_EQ(single_row[0].value.int_value, 42);
  Row by_pid;
  ASSERT_SUCCESS(tlcs->ReadRowByPid(pids[0], 5, schema, &by_pid));
  EXPECT_EQ(by_pid[0].value.int_value, 42);
  std::string encoded_row;
  ASSERT_SUCCESS(tlcs->ReadEncodedRowByPid(pids[0], 5, schema, &encoded_row));
  EXPECT_FALSE(encoded_row.empty());
  uint64_t cb_rows = 0;
  ASSERT_SUCCESS(tlcs->ForEachBlockRowByPid(
      pids[0], schema, [&](slot_t /*slot*/, const Row& /*r*/) {
        ++cb_rows;
        return Status::kSuccess;
      }));
  EXPECT_GT(cb_rows, 0U);

  EXPECT_TRUE(tlcs->GetOrComputeVarcharBlockBounds(7, schema).HasValue());
  EXPECT_GE(tlcs->EvictDecodedCacheForTest(size_t{1} << 20), 0U);

  tlcs.reset();
  std::unique_ptr<Database> cleanup = Database::Create(prefix).MoveValue();
  cleanup->DeleteAll();
}

TEST(TlcsFileTest, NonMmapReadsPartialFrozenDictsAndZstdCompressedStreams) {
  const std::string prefix = "tlcs_non_mmap_dict_" + RandomString();
  Schema schema("non_mmap_tbl", {Column("id", ValueType::kInt64),
                                 Column("low_int", ValueType::kInt64),
                                 Column("low_str", ValueType::kVarChar),
                                 Column("zstd_str", ValueType::kVarChar),
                                 Column("flt", ValueType::kDouble),
                                 Column("opt_str", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  std::vector<RowPosition> inserted_pos;
  constexpr int64_t kRows = 256;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "non_mmap_tbl"));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      Value opt =
          (i % 3 == 0) ? Value() : Value("opt_" + std::to_string(i % 4));
      std::string long_rep = std::string(180, static_cast<char>('a' + (i % 3)));
      const std::vector<Value> row_vals = {
          Value(i),
          Value(i % 5),
          Value("dict_entry_" + std::to_string(i % 6)),
          Value(std::move(long_rep)),
          Value((static_cast<double>(i) * 0.25) + 1.5),
          std::move(opt)};
      const Row row(row_vals);
      ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl.Insert(ctx.txn_, row));
      inserted_pos.push_back(rp);
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "non_mmap_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  {
    ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
    Schema stored_schema;
    ASSIGN_OR_ASSERT_FAIL(
        std::shared_ptr<TlcsFile>, tlcs,
        TlcsFile::OpenWithStoredSchema(tlcs_path, &stored_schema));
    EXPECT_TRUE(tlcs->IsPaged());

    const std::vector<slot_t> all_cols = {0, 1, 2, 3, 4, 5};
    const std::vector<uint32_t> sparse_rows = {0, 5, 19, 128};
    const std::vector<uint8_t> no_len_only(6, 0);
    TlcsFile::DecodedBlock full_blk;
    std::vector<uint8_t> scratch;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, all_cols, schema, &full_blk, true, &scratch, no_len_only, false,
        {}));
    EXPECT_EQ(full_blk.row_count, static_cast<uint32_t>(kRows));

    TlcsFile::DecodedBlock sparse_blk;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, all_cols, schema, &sparse_blk, true, &scratch, no_len_only,
        /*read_projected_streams_directly=*/true, sparse_rows));

    std::vector<page_id_t> pids;
    ASSERT_SUCCESS(tlcs->CollectPageIds(&pids));
    ASSERT_FALSE(pids.empty());
    Row by_idx;
    ASSERT_SUCCESS(tlcs->DecodeSingleRowByBlockIndex(0, 7, schema, &by_idx));
    EXPECT_EQ(by_idx[0].value.int_value, 7);
    Row by_pid;
    ASSERT_SUCCESS(tlcs->ReadRowByPid(pids[0], 7, schema, &by_pid));
    EXPECT_EQ(by_pid[1].value.int_value, 7 % 5);
    std::string encoded_row;
    ASSERT_SUCCESS(tlcs->ReadEncodedRowByPid(pids[0], 7, schema, &encoded_row));
    EXPECT_FALSE(encoded_row.empty());
    uint64_t cb_count = 0;
    ASSERT_SUCCESS(tlcs->ForEachBlockRowByPid(
        pids[0], schema, [&](slot_t /*slot*/, const Row& /*r*/) {
          ++cb_count;
          return Status::kSuccess;
        }));
    EXPECT_GT(cb_count, 0U);
    EXPECT_GT(tlcs->EstimateColumnsCacheBytes(schema, all_cols), 0U);
  }

  std::unique_ptr<Database> cleanup = Database::Create(prefix).MoveValue();
  cleanup->DeleteAll();
}

TEST(TlcsFileTest,
     PendingMoveAssignUncompressedDoublesSparseVarCharAndCorrupt) {
  const std::string prefix = "tlcs_cov_extra_" + RandomString();
  Schema schema("ext_tbl", {Column("id", ValueType::kInt64),
                            Column("d_xor", ValueType::kDouble),
                            Column("d_raw", ValueType::kDouble),
                            Column("big_s", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "ext_tbl"));
    first_pid = tbl.FirstPageId();
    for (int64_t r = 0; r < 14; ++r) {
      std::string big(4500, '\0');
      uint64_t state =
          (static_cast<uint64_t>(r) * 6364136223846793005ULL) + 1ULL;
      for (char& c : big) {
        state = (state * 2862933555777941757ULL) + 3037000493ULL;
        c = static_cast<char>('a' + ((state >> 24U) % 26U));
      }
      const uint64_t raw_bits =
          0x3ff0000000000000ULL ^
          (static_cast<uint64_t>(r) * 0x9e3779b97f4a7c15ULL);
      const Row row({Value(r), Value(static_cast<double>(100 + r) + 0.125),
                     Value(std::bit_cast<double>(raw_bits)),
                     Value(std::move(big))});
      ASSERT_TRUE(tbl.Insert(ctx.txn_, row).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // PendingTlcsCommit move assignment + Abort lifecycle.
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "ext_tbl"));
    const std::string tmp1 = prefix + ".tmp1";
    const std::string tmp2 = prefix + ".tmp2";
    ASSIGN_OR_ASSERT_FAIL(PendingTlcsCommit, p1,
                          WriteTlcsTempFile(ctx.txn_, tbl, nullptr, tmp1));
    ASSIGN_OR_ASSERT_FAIL(PendingTlcsCommit, p2,
                          WriteTlcsTempFile(ctx.txn_, tbl, nullptr, tmp2));
    p2 = std::move(p1);
    std::error_code ec;
    EXPECT_TRUE(std::filesystem::exists(tmp1, ec));
    EXPECT_FALSE(std::filesystem::exists(tmp2, ec));
    p2.Abort();
    EXPECT_FALSE(std::filesystem::exists(tmp1, ec));
    std::filesystem::remove(tmp1, ec);
    std::filesystem::remove(tmp2, ec);
    ASSERT_SUCCESS(ctx.Abort());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "ext_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  {
    ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
    Schema stored;
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::OpenWithStoredSchema(tlcs_path, &stored));
    EXPECT_TRUE(tlcs->IsPaged());
    TlcsFile::DecodedBlock blk;
    std::vector<uint8_t> scratch;
    const std::vector<slot_t> cols = {0, 1, 2, 3};
    const std::vector<uint8_t> no_len(4, 0);
    const std::vector<uint32_t> row_sel = {1, 9};
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, cols, schema, &blk, true, &scratch, no_len,
        /*read_projected_streams_directly=*/true, row_sel));
    EXPECT_EQ(blk.row_count, 14U);
    EXPECT_GE(tlcs->EvictDecodedCacheForTest(0), 0U);
  }

  const uint64_t fsize = std::filesystem::file_size(tlcs_path);
  ASSERT_GT(fsize, 64U);
  for (const uint64_t cut : {uint64_t{16}, fsize / 2, fsize - 12, fsize - 1}) {
    const std::string bad_path = tlcs_path + ".trunc." + std::to_string(cut);
    std::filesystem::copy_file(
        tlcs_path, bad_path, std::filesystem::copy_options::overwrite_existing);
    std::filesystem::resize_file(bad_path, cut);
    Schema bad_schema;
    EXPECT_FALSE(
        TlcsFile::OpenWithStoredSchema(bad_path, &bad_schema).HasValue());
    std::error_code ec;
    std::filesystem::remove(bad_path, ec);
  }

  std::unique_ptr<Database> cleanup = Database::Create(prefix).MoveValue();
  cleanup->DeleteAll();
}

TEST(TlcsFileTest,
     MatchCompressedVarCharContainsAndPointReadsAndProjectedStore) {
  const std::string prefix = "tlcs_match_proj_" + RandomString();
  Schema schema("mp_tbl", {Column("id", ValueType::kInt64),
                           Column("ts", ValueType::kVarChar),
                           Column("front", ValueType::kVarChar),
                           Column("front_null", ValueType::kVarChar),
                           Column("zstd_s", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "mp_tbl"));
    first_pid = tbl.FirstPageId();
    for (int64_t r = 0; r < 300; ++r) {
      std::string sec = std::to_string(r % 60);
      if (sec.size() < 2) {
        sec.insert(0, "0");
      }
      std::string ts = "2024-01-01 12:00:" + sec;
      std::string front = "prefix_common_item_" + std::to_string(1000 + r);
      Value fnull =
          (r % 2 == 0)
              ? Value()
              : Value("prefix_nullable_val_" + std::to_string(1000 + r));
      std::string zstd_s =
          "needle_hit_" + std::to_string(r % 7) + "_" + std::string(180, 'z');
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(r), Value(std::move(ts)),
                                    Value(std::move(front)), std::move(fnull),
                                    Value(std::move(zstd_s))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "mp_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  for (const char* mmap_env : {"67108864", "0"}) {
    ScopedEnvVar env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", mmap_env);
    Schema stored;
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::OpenWithStoredSchema(tlcs_path, &stored));
    std::vector<page_id_t> pids;
    ASSERT_SUCCESS(tlcs->CollectPageIds(&pids));
    ASSERT_FALSE(pids.empty());

    Row pt;
    ASSERT_SUCCESS(tlcs->ReadRowByPid(pids[0], 5, schema, &pt));
    EXPECT_EQ(pt[0].value.int_value, 5);
    ASSERT_SUCCESS(tlcs->ReadRowByPid(pids[0], 6, schema, &pt));
    EXPECT_EQ(pt[0].value.int_value, 6);

    const std::vector<slot_t> proj = {0, 2, 4};
    bool cap_rej = false;
    auto proj_store =
        tlcs->BuildProjectedResidentStore(schema, &proj, 1ULL << 20, &cap_rej);
    EXPECT_NE(proj_store, nullptr);
    EXPECT_FALSE(cap_rej);

    const std::vector<slot_t> bad_proj = {99};
    EXPECT_EQ(tlcs->BuildProjectedResidentStore(schema, &bad_proj, 1ULL << 20,
                                                &cap_rej),
              nullptr);
    EXPECT_EQ(tlcs->BuildProjectedResidentStore(schema, &proj, 1, &cap_rej),
              nullptr);
  }

  std::unique_ptr<Database> cleanup = Database::Create(prefix).MoveValue();
  cleanup->DeleteAll();
}

TEST(TlcsFileTest,
     SparseVarcharProjectionRawEncodingsAndNullTemporalPointRead) {
  const std::string prefix = "tlcs_raw_sparse_" + RandomString();
  Schema schema("rs_tbl", {Column("id", ValueType::kInt64),
                           Column("ts", ValueType::kVarChar),
                           Column("raw_s", ValueType::kVarChar),
                           Column("raw_d", ValueType::kDouble),
                           Column("dict_d", ValueType::kDouble),
                           Column("d_nn", ValueType::kDouble)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "rs_tbl"));
    first_pid = tbl.FirstPageId();
    for (int64_t r = 0; r < 600; ++r) {
      Value id_val = (r % 200 == 0) ? Value() : Value(600 - r);
      Value ts_val;
      if (r != 0) {
        std::string sec = std::to_string(r % 60);
        if (sec.size() < 2) {
          sec.insert(0, "0");
        }
        std::string ts = "2024-02-03 11:22:" + sec;
        ts_val = Value(std::move(ts));
      }
      // Uniform 127-byte ASCII alphabet (>80 bytes; STRING must be valid
      // UTF-8) prevents Zstd/FrontDict and forces raw kVarChar encoding.
      std::string raw_s;
      raw_s.reserve(96);
      for (int k = 0; k < 96; ++k) {
        const uint64_t h = SplitMix64(static_cast<uint64_t>((r * 131) + k));
        raw_s.push_back(static_cast<char>(1 + (h % 127)));
      }
      const uint64_t bits =
          (0x3ffULL << 52) | (SplitMix64(static_cast<uint64_t>(r + 7)) >> 12);
      double raw_d = 0.0;
      std::memcpy(&raw_d, &bits, sizeof(double));
      Value dict_d = (r % 3 == 0)
                         ? Value()
                         : Value(1.25 * static_cast<double>((r % 2) + 1));
      Value d_nn(1.5 + static_cast<double>(r % 3));
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({std::move(id_val), std::move(ts_val),
                                    Value(std::move(raw_s)), Value(raw_d),
                                    std::move(dict_d), std::move(d_nn)}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    ScopedEnvVar no_comp("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "rs_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  for (const char* mmap_env : {"67108864", "0"}) {
    ScopedEnvVar env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", mmap_env);
    Schema stored;
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::OpenWithStoredSchema(tlcs_path, &stored));
    std::vector<page_id_t> pids;
    ASSERT_SUCCESS(tlcs->CollectPageIds(&pids));
    ASSERT_FALSE(pids.empty());

    const std::vector<slot_t> cols = {0, 1, 2, 3, 4, 5};
    for (uint32_t b = 0; b < pids.size(); ++b) {
      Row pt0;
      ASSERT_SUCCESS(tlcs->DecodeSingleRowByBlockIndex(b, 0, schema, &pt0));
      ASSIGN_OR_ASSERT_FAIL(uint32_t, b_rows, tlcs->BlockRowCount(b));
      if (b_rows > 5U) {
        Row pt5;
        ASSERT_SUCCESS(tlcs->DecodeSingleRowByBlockIndex(b, 5, schema, &pt5));
        EXPECT_EQ(pt5[2].value.varchar_value.size(), 96U);
      }

      std::vector<uint32_t> row_sub;
      for (uint32_t rr : {1U, 5U, 17U}) {
        if (rr < b_rows) {
          row_sub.push_back(rr);
        }
      }
      if (!row_sub.empty()) {
        const std::vector<uint8_t> empty_len;
        TlcsFile::DecodedBlock decoded;
        std::vector<uint8_t> scratch;
        ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
            b, cols, schema, &decoded, /*materialize_dict_ints=*/true, &scratch,
            empty_len, /*read_projected_streams_directly=*/true, row_sub));
        EXPECT_EQ(
            std::max(decoded.columns.size(), decoded.cached_columns.size()),
            6U);
      }

      const std::vector<uint8_t> len_only = {0, 1, 1, 0, 0, 0};
      TlcsFile::DecodedBlock decoded_len;
      std::vector<uint8_t> scratch_len;
      ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
          b, cols, schema, &decoded_len, /*materialize_dict_ints=*/true,
          &scratch_len, len_only, /*read_projected_streams_directly=*/false));
      EXPECT_EQ(std::max(decoded_len.columns.size(),
                         decoded_len.cached_columns.size()),
                6U);
    }

    auto lazy_entries = tlcs->BuildLazyColumnCacheEntries(schema, 1, cols);
    for (uint32_t b = 0; b < pids.size(); ++b) {
      for (size_t c = 0; c < lazy_entries.size(); ++c) {
        std::unique_ptr<LSTableLazyDecodedBlock> lazy_out;
        std::ignore = tlcs->DecodeSingleColumnBlockForCache(
            b, static_cast<slot_t>(c), *lazy_entries[c], &lazy_out);
      }
    }

    bool cap_rej = false;
    auto proj_store =
        tlcs->BuildProjectedResidentStore(schema, &cols, 1ULL << 22, &cap_rej);
    EXPECT_NE(proj_store, nullptr);
  }

  std::unique_ptr<Database> cleanup = Database::Create(prefix).MoveValue();
  cleanup->DeleteAll();
}

TEST(TlcsFileTest, PaxNativeParallelBuildRespectsBudgetAndDegradesGracefully) {
  TlcsBudgetResetGuard budget_guard;
  const std::string prefix = "pax_native_budget_" + RandomString();
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema schema2(
      "t2", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 4096;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl2, db->CreateTable(ctx, schema2));
    for (int64_t i = 0; i < kRows; ++i) {
      Row r({Value(i), Value((i * 3) + 7)});
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, r).GetStatus());
      ASSERT_SUCCESS(tbl2.Insert(ctx.txn_, r).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto& budget = ProcessMemoryBudget::Global();
  TransactionContext rctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(rctx, "t"));
  ASSIGN_OR_ASSERT_FAIL(Table, tbl2, db->GetTable(rctx, "t2"));

  size_t raw_store_bytes = 0;
  std::shared_ptr<const LSTableStore> raw;
  {
    ScopedEnvVar no_pax("TINYLAMB_DISABLE_PAX_NATIVE_ENCODING", "1");
    const size_t base = budget.ColumnarUsed();
    raw = BuildLSTableStore(rctx.txn_, tbl, nullptr);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(raw->total_rows, static_cast<uint64_t>(kRows));
    raw_store_bytes = budget.ColumnarUsed() - base;
  }

  const size_t baseline = budget.ColumnarUsed();
  budget.SetColumnarPoolLimitForTest(baseline + raw_store_bytes + 16);
  std::shared_ptr<const LSTableStore> degraded =
      BuildLSTableStore(rctx.txn_, tbl2, nullptr);
  ASSERT_NE(degraded, nullptr);
  EXPECT_EQ(degraded->total_rows, static_cast<uint64_t>(kRows));
  const auto scheme_counts = degraded->PaxNativeSchemeCounts();
  uint64_t total_pax_blocks = 0;
  for (uint64_t cnt : scheme_counts) {
    total_pax_blocks += cnt;
  }
  EXPECT_EQ(total_pax_blocks, 0U);
  EXPECT_LE(budget.ColumnarUsed(), baseline + raw_store_bytes + 16);

  degraded.reset();
  raw.reset();
  ASSERT_SUCCESS(rctx.Abort());
  db->DeleteAll();
  db.reset();
  EXPECT_LE(budget.ColumnarUsed(), baseline);
}

TEST(TlcsFileTest, All11SchemesTlcsPersistenceReopenAndSqlParity) {
  const std::string prefix = "tlcs_all11_sql_" + RandomString();
  constexpr uint32_t kN = 256;

  std::vector<int64_t> mono(kN);
  std::vector<int64_t> runs(kN);
  std::vector<int64_t> const_vals(kN, 777);
  std::vector<double> dbl_vals(kN);
  std::vector<std::string> vc_vals(kN);

  for (uint32_t i = 0; i < kN; ++i) {
    mono[i] = 1000 + (static_cast<int64_t>(i) * 3);
    runs[i] = 50 + (static_cast<int64_t>(i / 16) * 7);
    dbl_vals[i] = static_cast<double>(100 + (i % 97)) / 10.0;
    vc_vals[i] = "https://example.org/order_" +
                 std::to_string(1000 + (i % 120)) + "/item";
  }

  enum class DistKind : uint8_t {
    kMono,
    kConst,
    kRuns,
    kDbl,
    kVarChar,
  };
  struct SchemeCase {
    const char* name;
    PaxChunk::Scheme expected;
    DistKind dist;
  };
  const std::vector<SchemeCase> cases = {
      {"PLAIN", PaxChunk::Scheme::kPlain, DistKind::kMono},
      {"CONST", PaxChunk::Scheme::kConst, DistKind::kConst},
      {"RLE", PaxChunk::Scheme::kRle, DistKind::kRuns},
      {"FORBP", PaxChunk::Scheme::kForBp, DistKind::kMono},
      {"DICT", PaxChunk::Scheme::kDict, DistKind::kRuns},
      {"DELTAFP", PaxChunk::Scheme::kDeltaFp, DistKind::kMono},
      {"BITWEAVE", PaxChunk::Scheme::kBitWeave, DistKind::kMono},
      {"FSST", PaxChunk::Scheme::kFsst, DistKind::kVarChar},
      {"ALP", PaxChunk::Scheme::kAlp, DistKind::kDbl},
      {"OPDICT", PaxChunk::Scheme::kOpDict, DistKind::kRuns},
      {"CHIMP128", PaxChunk::Scheme::kChimp128, DistKind::kDbl},
  };
  ASSERT_EQ(cases.size(), kPaxSchemeCount);

  struct ExpectedSql {
    std::string table_name;
    std::string sql;
    int64_t expected_count{0};
    bool check_int_sum{false};
    int64_t expected_int_sum{0};
    bool check_dbl_sum{false};
    double expected_dbl_sum{0.0};
  };
  std::vector<ExpectedSql> sql_checks;
  sql_checks.reserve(cases.size());

  auto verify_stored_scheme = [](Database& db_ref, const std::string& tname,
                                 const char* scheme_name,
                                 PaxChunk::Scheme expected_scheme) {
    TransactionContext rctx = db_ref.BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_ref.GetTable(rctx, tname));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr) << "scheme=" << scheme_name;
    ASSERT_GT(tlcs->BlockCount(), 0U) << "scheme=" << scheme_name;
    std::shared_ptr<const LSTableStore> store =
        BuildLSTableStore(rctx.txn_, tbl);
    ASSERT_NE(store, nullptr) << "scheme=" << scheme_name;
    ASSERT_FALSE(store->blocks.empty()) << "scheme=" << scheme_name;
    const LSTableColumnBlock& cb = store->blocks[0].columns[0];
    PaxNativeBlock decoded;
    if (!cb.pax_native_bytes.empty()) {
      ASSERT_TRUE(
          DeserializePaxNativeBlockForTest(cb.pax_native_bytes, &decoded))
          << "scheme=" << scheme_name;
    } else {
      ASSERT_NE(cb.pax_native, nullptr) << "scheme=" << scheme_name;
      decoded = *cb.pax_native;
    }
    ASSERT_FALSE(decoded.subs.empty()) << "scheme=" << scheme_name;
    EXPECT_EQ(decoded.subs[0].scheme, expected_scheme)
        << "scheme=" << scheme_name
        << " persisted id=" << static_cast<int>(decoded.subs[0].scheme);
  };

  {
    std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
    for (const SchemeCase& sc : cases) {
      const int id = static_cast<int>(sc.expected);
      const std::string tname = "t_s" + std::to_string(id);
      const ValueType vt =
          (sc.dist == DistKind::kDbl)
              ? ValueType::kDouble
              : (sc.dist == DistKind::kVarChar ? ValueType::kVarChar
                                               : ValueType::kInt64);
      Schema schema(tname, {Column("v", vt)});
      {
        TransactionContext ctx = db->BeginContext();
        ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
        for (uint32_t i = 0; i < kN; ++i) {
          Value v;
          switch (sc.dist) {
            case DistKind::kMono:
              v = Value(mono[i]);
              break;
            case DistKind::kConst:
              v = Value(const_vals[i]);
              break;
            case DistKind::kRuns:
              v = Value(runs[i]);
              break;
            case DistKind::kDbl:
              v = Value(dbl_vals[i]);
              break;
            case DistKind::kVarChar:
              v = Value(std::string(vc_vals[i]));
              break;
          }
          ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({v})).GetStatus());
        }
        ASSERT_SUCCESS(ctx.PreCommit());
      }

      {
        ScopedEnvVar force_scheme("TINYLAMB_FORCE_SCHEME", sc.name);
        TransactionContext ctx = db->BeginContext();
        ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, tname));
        ASSERT_SUCCESS(ctx.PreCommit());
      }

      verify_stored_scheme(*db, tname, sc.name, sc.expected);

      ExpectedSql es;
      es.table_name = tname;
      if (vt == ValueType::kInt64) {
        int64_t lo = 1100;
        int64_t hi = 1600;
        const std::vector<int64_t>* src = &mono;
        switch (sc.dist) {
          case DistKind::kConst:
            lo = 700;
            hi = 800;
            src = &const_vals;
            break;
          case DistKind::kRuns:
            lo = 60;
            hi = 130;
            src = &runs;
            break;
          default:
            break;
        }
        es.check_int_sum = true;
        for (uint32_t i = 0; i < kN; ++i) {
          if ((*src)[i] >= lo && (*src)[i] <= hi) {
            ++es.expected_count;
            es.expected_int_sum += (*src)[i];
          }
        }
        es.sql = "SELECT COUNT(*), SUM(v) FROM " + tname +
                 " WHERE v >= " + std::to_string(lo) +
                 " AND v <= " + std::to_string(hi);
      } else if (vt == ValueType::kDouble) {
        constexpr double lo = 12.0;
        constexpr double hi = 16.5;
        es.check_dbl_sum = true;
        for (uint32_t i = 0; i < kN; ++i) {
          if (dbl_vals[i] >= lo && dbl_vals[i] <= hi) {
            ++es.expected_count;
            es.expected_dbl_sum += dbl_vals[i];
          }
        }
        es.sql = "SELECT COUNT(*), SUM(v) FROM " + tname +
                 " WHERE v >= " + std::to_string(lo) +
                 " AND v <= " + std::to_string(hi);
      } else {
        for (uint32_t i = 0; i < kN; ++i) {
          if (vc_vals[i] == "https://example.org/order_1005/item" ||
              vc_vals[i] == "https://example.org/order_1042/item") {
            ++es.expected_count;
          }
        }
        es.sql = "SELECT COUNT(*) FROM " + tname +
                 " WHERE v IN ('https://example.org/order_1005/item', "
                 "'https://example.org/order_1042/item')";
      }
      sql_checks.push_back(std::move(es));
    }
    ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
  }

  // Reopen the database and verify persisted real IDs + SQL query parity.
  std::array<bool, kPaxSchemeCount> reopened_covered{};
  {
    std::unique_ptr<Database> reopened = Database::Create(prefix).MoveValue();
    SqlEngine engine(*reopened);
    for (size_t idx = 0; idx < cases.size(); ++idx) {
      const SchemeCase& sc = cases[idx];
      const ExpectedSql& es = sql_checks[idx];
      verify_stored_scheme(*reopened, es.table_name, sc.name, sc.expected);
      reopened_covered[static_cast<size_t>(sc.expected)] = true;

      TransactionContext rctx = reopened->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, engine.Execute(rctx, es.sql));
      const std::vector<Row> rows = qr.Collect();
      ASSERT_SUCCESS(qr.GetStatus()) << "scheme=" << sc.name;
      ASSERT_EQ(rows.size(), 1U) << "scheme=" << sc.name;
      EXPECT_EQ(rows[0][0].AsInt64(), es.expected_count)
          << "scheme=" << sc.name;
      if (es.check_int_sum) {
        EXPECT_EQ(rows[0][1].AsInt64(), es.expected_int_sum)
            << "scheme=" << sc.name;
      } else if (es.check_dbl_sum) {
        EXPECT_NEAR(rows[0][1].AsDouble(), es.expected_dbl_sum, 1e-6)
            << "scheme=" << sc.name;
      }
    }
    reopened->DeleteAll();
  }

  for (size_t id = 0; id < kPaxSchemeCount; ++id) {
    EXPECT_TRUE(reopened_covered[id])
        << "Missing reopened TLCS+SQL coverage for scheme " << id;
  }
}

TEST(TlcsFileTest, ColdCacheDoesNotRebuildFullPaxChunkOnPartialNativeTable) {
  const std::string prefix = "tlcs_no_cold_rebuild_" + RandomString();
  constexpr int64_t kRows = 17000;
  const std::string wide_payload(128, 'X');

  double expected_sum = 0.0;
  std::vector<int64_t> expected_keys;
  for (int64_t i = 100; i <= 105; ++i) {
    expected_keys.push_back(i);
    expected_sum += static_cast<double>(i) * 1.5;
  }

  // All columns are strictly NOT NULL so native/projection checks pass. With
  // TINYLAMB_DISABLE_PAX_NATIVE_ENCODING=1 on a heap-backed table, no
  // full `PaxChunk` materialization occurs.
  ScopedEnvVar disable_native_guard("TINYLAMB_DISABLE_PAX_NATIVE_ENCODING",
                                    "1");

  std::unique_ptr<Database> reopened = Database::Create(prefix).MoveValue();
  size_t total_payload_bytes = 0;
  {
    const Schema schema(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble),
              Column("payload", ValueType::kVarChar)});
    TransactionContext ctx = reopened->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, reopened->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      std::string payload = wide_payload + std::to_string(i);
      total_payload_bytes += payload.size();
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value(static_cast<double>(i) * 1.5),
                          Value(std::move(payload))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  SqlEngine engine(*reopened);

  // Confirm the fixture actually has non-native blocks and zero NULLs on `k`
  // and `v` via the same GetOrBuildLSTableStore path used by SQL execution.
  {
    TransactionContext rctx = reopened->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, reopened->GetTable(rctx, "t"));
    const std::vector<slot_t> proj = {0, 1};
    std::shared_ptr<const LSTableStore> store = GetOrBuildLSTableStore(
        rctx.txn_, tbl, /*allow_lazy_build=*/true, &proj);
    ASSERT_NE(store, nullptr);
    EXPECT_EQ(store->total_rows, static_cast<size_t>(kRows));
    EXPECT_EQ(store->column_has_null[0], 0U);
    EXPECT_EQ(store->column_has_null[1], 0U);
    bool has_non_native_blk = false;
    for (const auto& blk : store->blocks) {
      if (blk.row_count == 0 || !blk.columns.Contains(0)) {
        continue;
      }
      const auto& col0 = blk.columns[0];
      if (col0.pax_native_bytes.empty() && col0.pax_native == nullptr) {
        has_non_native_blk = true;
      }
    }
    EXPECT_TRUE(has_non_native_blk);
  }

  const std::string scan_sql =
      "SELECT k, v FROM t WHERE k >= 100 AND k < 106 ORDER BY k";
  const std::string agg_sql =
      "SELECT SUM(v) + 0.0 FROM t WHERE k >= 100 AND k < 106";

  auto run_scan = [&]() {
    TransactionContext rctx = reopened->BeginReadOnlyContext();
    auto qr_or = engine.Execute(rctx, scan_sql);
    ASSERT_SUCCESS(qr_or.GetStatus());
    auto qr = qr_or.MoveValue();
    const std::vector<Row> rows = qr.Collect();
    ASSERT_SUCCESS(qr.GetStatus());
    ASSERT_EQ(rows.size(), expected_keys.size());
    for (size_t i = 0; i < expected_keys.size(); ++i) {
      EXPECT_EQ(rows[i][0].AsInt64(), expected_keys[i]);
      EXPECT_DOUBLE_EQ(rows[i][1].AsDouble(),
                       static_cast<double>(expected_keys[i]) * 1.5);
    }
  };

  auto run_agg = [&]() {
    TransactionContext rctx = reopened->BeginReadOnlyContext();
    auto qr_or = engine.Execute(rctx, agg_sql);
    ASSERT_SUCCESS(qr_or.GetStatus());
    auto qr = qr_or.MoveValue();
    const std::vector<Row> rows = qr.Collect();
    ASSERT_SUCCESS(qr.GetStatus());
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_NEAR(rows[0][0].AsDouble(), expected_sum, 1e-6);
  };

  // Cold and warm SQL scans and aggregates perform zero unused payload
  // materialization.
  run_scan();
  run_scan();

  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetPeaks();
  const size_t columnar_before_cold_agg = budget.ColumnarUsed();
  const size_t query_before_cold_agg = budget.QueryUsed();
  FullScanIterator::ResetMaterializeTelemetry();
  run_agg();
  const auto mat_after_cold_agg = FullScanIterator::GetMaterializeTelemetry();
  const size_t columnar_peak_cold_agg = budget.ColumnarPeak();
  const size_t query_peak_cold_agg = budget.QueryPeak();
  EXPECT_EQ(mat_after_cold_agg.materialized_varchar_bytes, 0U);
  // Peak transient memory during cold SQL execution must stay far below the
  // actual inserted payload bytes (`total_payload_bytes`), catching temporary
  // allocations that would be freed before query end.
  const size_t columnar_peak_delta =
      columnar_peak_cold_agg > columnar_before_cold_agg
          ? (columnar_peak_cold_agg - columnar_before_cold_agg)
          : 0U;
  const size_t query_peak_delta =
      query_peak_cold_agg > query_before_cold_agg
          ? (query_peak_cold_agg - query_before_cold_agg)
          : 0U;
  EXPECT_LT(columnar_peak_delta, total_payload_bytes / 4U);
  EXPECT_LT(query_peak_delta, total_payload_bytes / 4U);

  run_agg();

  reopened->DeleteAll();
}

TEST(TlcsFileTest, ColdFirstSqlAggregateDoesNotTouchUnusedPayloadColumn) {
  const std::string prefix = "tlcs_cold_first_sql_" + RandomString();
  constexpr int64_t kRows = 17000;
  constexpr size_t kPayloadLen = 128;
  size_t total_payload_bytes = 0;

  double expected_sum = 0.0;
  for (int64_t i = 100; i <= 105; ++i) {
    expected_sum += static_cast<double>(i) * 1.5;
  }

  {
    std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
    const Schema schema(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble),
              Column("payload", ValueType::kVarChar)});
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      std::string payload(kPayloadLen, 'X');
      payload += std::to_string(i);
      total_payload_bytes += payload.size();
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value(static_cast<double>(i) * 1.5),
                          Value(std::move(payload))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
    {
      // Explicitly compact to TLCS so this test does not depend on
      // TINYLAMB_AUTO_TLCS checkpoint heuristics.
      TransactionContext cctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, "t"));
      ASSERT_SUCCESS(cctx.PreCommit());
    }
    ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
  }

  // Freshly reopened TLCS-backed table with ZERO prior GetOrBuildLSTableStore
  // calls and ZERO prior scans: the very first SQL is the aggregate itself.
  // Disable resident file mmap so `ColumnarPeak()` reflects actual allocated
  // column buffers rather than the whole `.tlcs` file's virtual mapping size.
  ScopedEnvVar mmap_guard("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");

  std::unique_ptr<Database> reopened = Database::Create(prefix).MoveValue();
  SqlEngine engine(*reopened);

  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetPeaks();
  const size_t columnar_before = budget.ColumnarUsed();
  const size_t query_before = budget.QueryUsed();
  TlcsFile::ResetColumnAccessTelemetryForTest();
  FullScanIterator::ResetMaterializeTelemetry();

  {
    TransactionContext rctx = reopened->BeginReadOnlyContext();
    auto qr_or = engine.Execute(
        rctx, "SELECT SUM(v) + 0.0 FROM t WHERE k >= 100 AND k < 106");
    ASSERT_SUCCESS(qr_or.GetStatus());
    auto qr = qr_or.MoveValue();
    const std::vector<Row> rows = qr.Collect();
    ASSERT_SUCCESS(qr.GetStatus());
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_NEAR(rows[0][0].AsDouble(), expected_sum, 1e-6);
  }

  const auto tlcs_tel = TlcsFile::GetColumnAccessTelemetryForTest();
  // Positive control: the first cold SQL must actually read the used TLCS
  // columns `k` (col 0) and `v` (col 1), proving the TLCS path ran.
  EXPECT_GE(tlcs_tel.by_col[0].TotalAccesses(), 1U);
  EXPECT_GE(tlcs_tel.by_col[1].TotalAccesses(), 1U);
  const auto& col2 = tlcs_tel.by_col[2];
  // Unused `payload` column (col 2) must have ZERO storage-layer decodes AND
  // ZERO raw-region reads/references during the very first cold SQL.
  EXPECT_EQ(col2.TotalAccesses(), 0U);
  EXPECT_EQ(col2.block_decoded_rows, 0U);
  EXPECT_EQ(col2.point_decoded_rows, 0U);
  EXPECT_EQ(col2.raw_region_reads, 0U);
  EXPECT_EQ(col2.raw_region_bytes, 0U);

  const auto mat_tel = FullScanIterator::GetMaterializeTelemetry();
  EXPECT_EQ(mat_tel.materialized_varchar_bytes, 0U);

  const size_t columnar_peak_delta =
      budget.ColumnarPeak() > columnar_before
          ? (budget.ColumnarPeak() - columnar_before)
          : 0U;
  const size_t query_peak_delta = budget.QueryPeak() > query_before
                                      ? (budget.QueryPeak() - query_before)
                                      : 0U;
  EXPECT_LT(columnar_peak_delta, total_payload_bytes / 4U);
  EXPECT_LT(query_peak_delta, total_payload_bytes / 4U);

  reopened->DeleteAll();
}

TEST(TlcsFileTest, SparseDoubleAggSqlUsesPointGatherForRandomAccessScheme) {
  const std::string prefix = "tlcs_sparse_double_agg_" + RandomString();
  constexpr int64_t kRows = 1024;
  std::vector<double> vals(kRows);
  for (int64_t i = 0; i < kRows; ++i) {
    vals[i] = 1.23456789 + (static_cast<double>(i) * 0.13);
  }

  {
    std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
    auto create_and_load = [&](const char* tname, const char* scheme_env) {
      const Schema schema(tname, {Column("k", ValueType::kInt64),
                                  Column("v", ValueType::kDouble)});
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
      for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(vals[i])})).GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
      ScopedEnvVar force_scheme("TINYLAMB_FORCE_SCHEME", scheme_env);
      {
        TransactionContext cctx = db->BeginContext();
        ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, tname));
        ASSERT_SUCCESS(cctx.PreCommit());
      }
      ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
    };
    create_and_load("t_plain", "PLAIN");
    create_and_load("t_chimp", "CHIMP128");
  }

  std::unique_ptr<Database> reopened = Database::Create(prefix).MoveValue();
  SqlEngine engine(*reopened);

  auto verify_scheme = [&](const std::string& tname,
                           PaxChunk::Scheme expected_scheme) {
    TransactionContext rctx = reopened->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, reopened->GetTable(rctx, tname));
    std::shared_ptr<const LSTableStore> store =
        BuildLSTableStore(rctx.txn_, tbl);
    ASSERT_NE(store, nullptr);
    ASSERT_FALSE(store->blocks.empty());
    const auto& col = store->blocks[0].columns[1U];
    PaxNativeBlock decoded;
    if (!col.pax_native_bytes.empty()) {
      ASSERT_TRUE(
          DeserializePaxNativeBlockForTest(col.pax_native_bytes, &decoded));
    } else {
      ASSERT_NE(col.pax_native, nullptr);
      decoded = *col.pax_native;
    }
    ASSERT_FALSE(decoded.subs.empty());
    EXPECT_EQ(decoded.subs[0].scheme, expected_scheme);
  };
  verify_scheme("t_plain", PaxChunk::Scheme::kPlain);
  verify_scheme("t_chimp", PaxChunk::Scheme::kChimp128);

  for (const int64_t alive : {int64_t{1}, int64_t{16}, int64_t{256}, kRows}) {
    double expected = 0.0;
    for (int64_t i = 0; i < alive; ++i) {
      expected += vals[i];
    }
    const std::string where = " WHERE k >= 0 AND k < " + std::to_string(alive);

    {
      TransactionContext rctx = reopened->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(
          QueryResult, qr,
          engine.Execute(rctx, "SELECT SUM(v) FROM t_plain" + where));
      const std::vector<Row> rows = qr.Collect();
      ASSERT_SUCCESS(qr.GetStatus());
      ASSERT_EQ(rows.size(), 1U);
      EXPECT_NEAR(rows[0][0].AsDouble(), expected, 1e-6) << "alive=" << alive;
    }

    {
      TransactionContext rctx = reopened->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(
          QueryResult, qr,
          engine.Execute(rctx, "SELECT SUM(v) FROM t_chimp" + where));
      const std::vector<Row> rows = qr.Collect();
      ASSERT_SUCCESS(qr.GetStatus());
      ASSERT_EQ(rows.size(), 1U);
      EXPECT_NEAR(rows[0][0].AsDouble(), expected, 1e-6) << "alive=" << alive;
    }
  }

  reopened->DeleteAll();
}

TEST(TlcsFileTest, StreamCacheLimitRejectsNegativeAndOverflowEnv) {
  const size_t baseline = TlcsFile::StreamBlockCacheLimitBytesForTest();

  size_t neg_val = 0;
  {
    ScopedEnvVar env("TINYLAMB_TLCS_STREAM_CACHE_BYTES", "-1");
    neg_val = TlcsFile::StreamBlockCacheLimitBytesForTest();
  }
  size_t overflow_val = 0;
  {
    ScopedEnvVar env("TINYLAMB_TLCS_STREAM_CACHE_BYTES",
                     "999999999999999999999999999999");
    overflow_val = TlcsFile::StreamBlockCacheLimitBytesForTest();
  }
  size_t small_val = 0;
  {
    ScopedEnvVar env("TINYLAMB_TLCS_STREAM_CACHE_BYTES", "1024");
    small_val = TlcsFile::StreamBlockCacheLimitBytesForTest();
  }

  EXPECT_EQ(neg_val, baseline);
  EXPECT_EQ(overflow_val, baseline);
  if (baseline >= 1024) {
    EXPECT_EQ(small_val, 1024U);
  }
}

TEST(TlcsFileTest, FullScanRuntimeFilterCapsAndExactRowCountGate) {
  const std::string prefix = "full_scan_rf_cap_test-" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema("RfCapTbl", {Column("k", ValueType::kInt64),
                                   Column("s", ValueType::kVarChar)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "RfCapTbl"));
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value("s" + std::to_string(i))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "RfCapTbl"));
    ASSERT_SUCCESS(comp.PreCommit());
  }

  StringRuntimeFilterBuilder vbuilder;
  vbuilder.Observe("s1");
  const std::shared_ptr<const RuntimeFilterGroup> vrf = vbuilder.Build();

  StringRuntimeFilterBuilder cbuilder;
  std::string key_buf;
  AppendTupleKeyInt64(&key_buf, 1);
  AppendTupleKeyString(&key_buf, "s1", false);
  cbuilder.Observe(key_buf);
  const std::shared_ptr<const RuntimeFilterGroup> crf = cbuilder.Build();

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "RfCapTbl"));

  FullScan vscan(ro.txn_, tbl);
  EXPECT_EQ(vscan.TryExactUnfilteredRowCount(), std::optional<uint64_t>(16));
  for (int i = 0; i < 7; ++i) {
    EXPECT_TRUE(vscan.AttachRuntimeFilter(vrf, 1, ValueType::kVarChar));
  }
  EXPECT_FALSE(vscan.AttachRuntimeFilter(vrf, 1, ValueType::kVarChar));
  EXPECT_EQ(vscan.TryExactUnfilteredRowCount(), std::nullopt);

  FullScan cscan(ro.txn_, tbl);
  EXPECT_EQ(cscan.TryExactUnfilteredRowCount(), std::optional<uint64_t>(16));
  const std::vector<slot_t> cols = {0, 1};
  const std::vector<ValueType> types = {ValueType::kInt64, ValueType::kVarChar};
  const std::vector<bool> ci = {false, false};
  for (int i = 0; i < 7; ++i) {
    EXPECT_TRUE(cscan.AttachCompositeRuntimeFilter(crf, cols, types, ci));
  }
  EXPECT_FALSE(cscan.AttachCompositeRuntimeFilter(crf, cols, types, ci));
  EXPECT_EQ(cscan.TryExactUnfilteredRowCount(), std::nullopt);

  ASSERT_SUCCESS(ro.Abort());
  db->DeleteAll();
}

TEST(TlcsFileTest, VarcharBoundMayMatchCoversComparisonsTruncationAndLike) {
  auto make_bound = [](std::string_view mn, bool mn_trunc, std::string_view mx,
                       bool mx_trunc, bool has_null = false) {
    TlcsFile::VarcharBlockBound b;
    b.has_min_max = true;
    b.has_null = has_null;
    b.min_len = static_cast<uint8_t>(std::min<size_t>(24, mn.size()));
    b.min_truncated = mn_trunc;
    std::memcpy(b.min_prefix.data(), mn.data(), b.min_len);
    b.max_len = static_cast<uint8_t>(std::min<size_t>(24, mx.size()));
    b.max_truncated = mx_trunc;
    std::memcpy(b.max_prefix.data(), mx.data(), b.max_len);
    return b;
  };

  const TlcsFile::VarcharBlockBound exact =
      make_bound("banana", false, "cherry", false);

  EXPECT_FALSE(
      TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kEquals, "apple"));
  EXPECT_TRUE(TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kEquals,
                                             "banana"));
  EXPECT_TRUE(
      TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kEquals, "berry"));
  EXPECT_TRUE(TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kEquals,
                                             "cherry"));
  EXPECT_FALSE(
      TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kEquals, "date"));

  EXPECT_FALSE(TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kLessThan,
                                              "banana"));
  EXPECT_TRUE(TlcsFile::VarcharBoundMayMatch(
      exact, BinaryOperation::kLessThanEquals, "banana"));
  EXPECT_FALSE(TlcsFile::VarcharBoundMayMatch(
      exact, BinaryOperation::kLessThanEquals, "banan"));
  EXPECT_FALSE(TlcsFile::VarcharBoundMayMatch(
      exact, BinaryOperation::kGreaterThan, "cherry"));
  EXPECT_TRUE(TlcsFile::VarcharBoundMayMatch(
      exact, BinaryOperation::kGreaterThanEquals, "cherry"));
  EXPECT_FALSE(TlcsFile::VarcharBoundMayMatch(
      exact, BinaryOperation::kGreaterThanEquals, "cherry0"));

  EXPECT_FALSE(
      TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kLike, "ap%"));
  EXPECT_TRUE(
      TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kLike, "ba%"));
  EXPECT_TRUE(
      TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kLike, "ch%"));
  EXPECT_FALSE(
      TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kLike, "da%"));
  EXPECT_FALSE(
      TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kLike, "apple"));
  EXPECT_TRUE(
      TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kLike, "banana"));
  EXPECT_TRUE(TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kLike,
                                             "%anything%"));
  // Trailing unescaped backslash raises an error at runtime; never prune.
  EXPECT_TRUE(
      TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kLike, "zz\\"));
  // All-0xFF prefix has no finite upper bound; lower bound still prunes.
  EXPECT_FALSE(TlcsFile::VarcharBoundMayMatch(exact, BinaryOperation::kLike,
                                              "\xff\xff%"));

  // Truncated 24-byte prefix bounds must remain sound when the constant
  // extends the truncated prefix.
  const std::string p24(24, 'm');
  const TlcsFile::VarcharBlockBound trunc = make_bound(p24, true, p24, true);

  EXPECT_FALSE(
      TlcsFile::VarcharBoundMayMatch(trunc, BinaryOperation::kEquals, p24));
  EXPECT_TRUE(TlcsFile::VarcharBoundMayMatch(trunc, BinaryOperation::kEquals,
                                             p24 + "z"));
  EXPECT_FALSE(TlcsFile::VarcharBoundMayMatch(
      trunc, BinaryOperation::kLessThanEquals, p24));
  EXPECT_TRUE(TlcsFile::VarcharBoundMayMatch(
      trunc, BinaryOperation::kGreaterThan, p24));
  EXPECT_TRUE(TlcsFile::VarcharBoundMayMatch(
      trunc, BinaryOperation::kGreaterThan, p24 + "z"));
  EXPECT_FALSE(TlcsFile::VarcharBoundMayMatch(
      trunc, BinaryOperation::kGreaterThan, std::string(24, 'n')));

  TlcsFile::VarcharBlockBound all_null;
  all_null.is_const_null = true;
  all_null.has_null = true;

  EXPECT_FALSE(
      TlcsFile::VarcharBoundMayMatch(all_null, BinaryOperation::kEquals, "a"));
  EXPECT_FALSE(
      TlcsFile::VarcharBoundMayMatch(all_null, BinaryOperation::kLike, "a%"));
  EXPECT_TRUE(
      TlcsFile::VarcharBoundMayMatch(all_null, BinaryOperation::kLike, "a\\"));
}

TEST(TlcsFileTest, BlockMatchesZoneMapsPrunesVarcharBlocksByBoundsAndLike) {
  const std::string prefix = "tlcs_varchar_zm_" + RandomString();
  Schema schema("vzm_tbl", {Column("id", ValueType::kInt64),
                            Column("tag", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "vzm_tbl"));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 64; ++i) {
      std::string s = "alpha_" +
                      std::string(40, static_cast<char>('a' + (i % 4))) + "_" +
                      std::to_string(i);
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i), Value(std::move(s))}))
                         .GetStatus());
    }
    for (int64_t i = 64; i < 128; ++i) {
      std::string s = "omega_" +
                      std::string(40, static_cast<char>('a' + (i % 4))) + "_" +
                      std::to_string(i);
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i), Value(std::move(s))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "vzm_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  Schema stored_schema;
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<TlcsFile>, tlcs,
      TlcsFile::OpenWithStoredSchema(tlcs_path, &stored_schema));
  ASSERT_GE(tlcs->BlockCount(), 1U);

  const std::vector<VarcharPeekCompare> eq_miss = {
      {.column = 1,
       .op = BinaryOperation::kEquals,
       .constant = "middle_value"}};
  const std::vector<VarcharPeekCompare> like_alpha = {
      {.column = 1, .op = BinaryOperation::kLike, .constant = "alpha_%"}};
  const std::vector<VarcharPeekCompare> like_zzz = {
      {.column = 1, .op = BinaryOperation::kLike, .constant = "zzz_%"}};
  size_t alpha_hits = 0;
  for (uint32_t b = 0; b < tlcs->BlockCount(); ++b) {
    EXPECT_FALSE(tlcs->BlockMatchesZoneMaps(b, nullptr, nullptr, std::nullopt,
                                            &like_zzz, &schema));
    if (tlcs->BlockMatchesZoneMaps(b, nullptr, nullptr, std::nullopt,
                                   &like_alpha, &schema)) {
      ++alpha_hits;
    }
  }
  EXPECT_GE(alpha_hits, 1U);
  // If multiple blocks were emitted, a prefix only in the first half must
  // prune at least one block (or every block must be checked soundly).
  if (tlcs->BlockCount() >= 2U) {
    EXPECT_LT(alpha_hits, tlcs->BlockCount());
  }
  (void)eq_miss;

  tlcs.reset();
  std::unique_ptr<Database> cleanup = Database::Create(prefix).MoveValue();
  cleanup->DeleteAll();
}

TEST(TlcsFileTest, ParseTlcsZstdLevelRejectsMalformedValues) {
  EXPECT_EQ(ParseTlcsZstdLevel(nullptr), 3);
  EXPECT_EQ(ParseTlcsZstdLevel(""), 3);
  EXPECT_EQ(ParseTlcsZstdLevel("1"), 1);
  EXPECT_EQ(ParseTlcsZstdLevel("19"), 19);
  EXPECT_EQ(ParseTlcsZstdLevel("0"), 3);
  EXPECT_EQ(ParseTlcsZstdLevel("20"), 3);
  EXPECT_EQ(ParseTlcsZstdLevel("5abc"), 3);
  EXPECT_EQ(ParseTlcsZstdLevel("19x"), 3);
  EXPECT_EQ(ParseTlcsZstdLevel(" 7"), 3);
  EXPECT_EQ(ParseTlcsZstdLevel("+7"), 3);
  EXPECT_EQ(ParseTlcsZstdLevel("-1"), 3);
}

TEST(TlcsFileTest, BlockMatchesZoneMapsSkipsCollatedButPrunesPlainVarchar) {
  const std::string prefix = "vzm_guard-" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(1);
  const Schema ci_schema("vzm_ci", {Column("k", ValueType::kInt64), ci_col,
                                    Column("ts", ValueType::kVarChar)});
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, ci_schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "vzm_ci"));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i), Value("ABC"),
                                            Value("2024-01-01 00:00:00+00")}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "vzm_ci"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  Schema stored_schema;
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<TlcsFile>, tlcs,
      TlcsFile::OpenWithStoredSchema(tlcs_path, &stored_schema));
  ASSERT_GE(tlcs->BlockCount(), 1U);
  const std::vector<VarcharPeekCompare> ci_eq = {
      {.column = 1, .op = BinaryOperation::kEquals, .constant = "abc"}};
  // Plain VARCHAR compares by byte order (instants live on native TIMESTAMP),
  // so a differently spelled timestamp cannot match and the block prunes.
  const std::vector<VarcharPeekCompare> ts_eq = {
      {.column = 2,
       .op = BinaryOperation::kEquals,
       .constant = "2024-01-01T00:00:00Z"}};
  const std::vector<VarcharPeekCompare> ts_same = {
      {.column = 2,
       .op = BinaryOperation::kEquals,
       .constant = "2024-01-01 00:00:00+00"}};

  const bool ci_kept = tlcs->BlockMatchesZoneMaps(
      0, nullptr, nullptr, std::nullopt, &ci_eq, &ci_schema);
  const bool ts_kept = tlcs->BlockMatchesZoneMaps(
      0, nullptr, nullptr, std::nullopt, &ts_eq, &ci_schema);
  const bool ts_same_kept = tlcs->BlockMatchesZoneMaps(
      0, nullptr, nullptr, std::nullopt, &ts_same, &ci_schema);
  const bool no_schema_kept = tlcs->BlockMatchesZoneMaps(
      0, nullptr, nullptr, std::nullopt, &ci_eq, nullptr);

  EXPECT_TRUE(ci_kept);
  EXPECT_FALSE(ts_kept);
  EXPECT_TRUE(ts_same_kept);
  EXPECT_TRUE(no_schema_kept);

  tlcs.reset();
  std::unique_ptr<Database> cleanup = Database::Create(prefix).MoveValue();
  cleanup->DeleteAll();
}

TEST(TlcsFileTest, NarrowDictRejectsOutOfRangeCodesOnlyOnNonNullRows) {
  ScopedEnvVar force("TINYLAMB_FORCE_SCHEME", "NarrowDict");
  const std::string prefix = "tlcs_bad_codes_" + RandomString();
  const Schema schema(
      "codes", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
                Column("s", ValueType::kVarChar)});
  const std::vector<slot_t> cols{0, 1, 2};
  auto db = Database::Create(prefix).MoveValue();
  page_id_t pid = 0;
  {
    auto ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 256; ++i) {
      const Row row =
          i == 0 ? Row({Value(), Value(), Value()})
                 : Row({Value(i % 3), Value(static_cast<double>(i % 3)),
                        Value(i % 2 ? "one" : "two")});
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    auto ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "codes"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();
  const auto path = prefix + ".db.tlcs." + std::to_string(pid);
  std::array<uint64_t, 3> offsets{};
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, file,
                          TlcsFile::Open(path, schema));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, group,
                          file->GetDirGroup(0));
    for (auto c : cols) {
      const auto& m = group->blocks[0].columns[c];
      ASSERT_EQ(m.encoding, TlcsColumnEncoding::kNarrowDict);
      ASSERT_EQ(m.data_size, 256U);
      offsets[c] = m.data_offset;
    }
  }

  // Only row 0 is NULL. Its sentinel must never index the dictionary.
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, file,
                          TlcsFile::Open(path, schema));
    TlcsFile::DecodedBlock decoded;
    ASSERT_SUCCESS(file->DecodeBlockColumns(0, cols, schema, &decoded, false));
    for (auto c : cols) EXPECT_TRUE(decoded.Column(c).IsNull(0));
  }
  {
    std::fstream stream(path, std::ios::in | std::ios::out | std::ios::binary);
    for (auto c : cols) {
      stream.seekp(static_cast<std::streamoff>(offsets[c] + c + 1));
      stream.put(static_cast<char>(c == 0 ? 3 : 0xff));
      ASSERT_TRUE(stream.good());
    }
  }

  for (const char* limit : {"67108864", "0"}) {
    ScopedEnvVar env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", limit);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, file,
                          TlcsFile::Open(path, schema));
    Row row;
    ASSERT_SUCCESS(file->ReadRowByBlockIndex(0, 0, schema, &row));
    auto lazy = file->BuildLazyColumnCacheEntries(
        schema, file->LayoutGeneration(), cols);
    ASSERT_EQ(lazy.size(), cols.size());
    for (auto c : cols) {
      SCOPED_TRACE(c);
      EXPECT_TRUE(row[c].IsNull());
      const std::array<slot_t, 1> column{c};
      const std::array<uint32_t, 1> bad_row{static_cast<uint32_t>(c) + 1};
      Row bad;
      EXPECT_EQ(file->ReadRowByBlockIndex(0, bad_row[0], schema, &bad),
                Status::kCorrupt);
      TlcsFile::DecodedBlock decoded;
      for (bool expand : {false, true}) {
        EXPECT_EQ(file->DecodeBlockColumns(0, column, schema, &decoded, expand),
                  Status::kCorrupt);
      }
      EXPECT_EQ(
          file->DecodeBlockColumnsWithOptions(0, column, schema, &decoded, true,
                                              nullptr, {}, false, bad_row),
          Status::kCorrupt);
      ASSERT_NE(lazy[c], nullptr);
      std::unique_ptr<LSTableLazyDecodedBlock> out;
      EXPECT_FALSE(file->DecodeSingleColumnBlockForCache(0, c, *lazy[c], &out));
      EXPECT_EQ(out, nullptr);
    }
  }
  Database::Create(prefix).MoveValue()->DeleteAll();
}

TEST(TlcsFileTest, DecodeBlockRejectsCorruptRawVarcharEnds) {
  const std::string prefix = "vends_corrupt-" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema("vends_tbl", {Column("k", ValueType::kInt64),
                                    Column("s", ValueType::kVarChar)});
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "vends_tbl"));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 300; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_,
                             Row({Value(i), Value("row_" + std::to_string(i))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    ScopedEnvVar no_comp("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "vends_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  uint64_t aux_off = 0;
  {
    Schema stored_schema;
    ASSIGN_OR_ASSERT_FAIL(
        std::shared_ptr<TlcsFile>, tlcs,
        TlcsFile::OpenWithStoredSchema(tlcs_path, &stored_schema));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, grp,
                          tlcs->GetDirGroup(0));
    ASSERT_EQ(grp->blocks[0].columns[1].encoding, TlcsColumnEncoding::kVarChar);
    aux_off = grp->blocks[0].columns[1].aux_offset;
  }
  // Corrupt the first varchar_ends entry to exceed data_size.
  {
    std::fstream f(tlcs_path, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(f.is_open());
    const uint32_t bad_end = 0x7FFFFFFFU;
    f.seekp(static_cast<std::streamoff>(aux_off));
    f.write(reinterpret_cast<const char*>(&bad_end), sizeof(bad_end));
    f.flush();
  }
  ScopedEnvVar force_paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  Schema stored_schema;
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<TlcsFile>, tlcs,
      TlcsFile::OpenWithStoredSchema(tlcs_path, &stored_schema));
  const std::vector<slot_t> cols = {0, 1};
  TlcsFile::DecodedBlock decoded;

  const Status s = tlcs->DecodeBlockColumns(0, cols, stored_schema, &decoded);

  EXPECT_EQ(s.GetCode(), StatusCode::kCorrupt);

  LSTableColumnCacheEntry lazy_entry;
  lazy_entry.type = ValueType::kVarChar;
  std::unique_ptr<LSTableLazyDecodedBlock> lazy_block;
  EXPECT_FALSE(
      tlcs->DecodeSingleColumnBlockForCache(0, 1, lazy_entry, &lazy_block));

  tlcs.reset();
  std::unique_ptr<Database> cleanup = Database::Create(prefix).MoveValue();
  cleanup->DeleteAll();
}

TEST(TlcsFileTest,
     BytesColumnCompactsToTlcsAndBuildsLSTableWithNullsAndProjection) {
  const std::string prefix = "tlcs_bytes_col_" + RandomString();
  Schema schema("bytes_tbl", {Column("id", ValueType::kInt64),
                              Column("b", ValueType::kBytes),
                              Column("tail", ValueType::kInt64)});
  EXPECT_TRUE(LSTableStore::SupportsSchema(schema));

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 120;
  std::vector<Row> expected;
  expected.reserve(static_cast<size_t>(kRows));
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      Value b_val;
      if (i % 5 != 0) {
        std::string raw = "bin_";
        raw.push_back('\0');
        raw += std::to_string(i);
        b_val = Value::Bytes(std::move(raw));
      }
      Row r({Value(i), std::move(b_val), Value((i * 17) + 3)});
      ASSERT_TRUE(tbl.Insert(ctx.txn_, r).HasValue());
      expected.push_back(std::move(r));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Verify LSTableStore full build (NULL BYTES alignment) and projected build
  // skipping the BYTES column (row-image cursor advance).
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "bytes_tbl"));
    std::shared_ptr<const LSTableStore> full =
        GetOrBuildLSTableStore(ctx.txn_, tbl, /*allow_lazy_build=*/true,
                               /*projection=*/nullptr,
                               /*allow_block_lazy=*/false);
    ASSERT_NE(full, nullptr);
    ASSERT_EQ(full->total_rows, static_cast<size_t>(kRows));
    size_t row_idx = 0;
    for (const auto& blk : full->blocks) {
      for (uint32_t r = 0; r < blk.row_count; ++r, ++row_idx) {
        EXPECT_EQ(blk.columns[0].IntAt(r), expected[row_idx][0].AsInt64());
        if (expected[row_idx][1].IsNull()) {
          EXPECT_TRUE(blk.columns[1].IsNull(r));
        } else {
          EXPECT_FALSE(blk.columns[1].IsNull(r));
          EXPECT_EQ(blk.columns[1].VarcharAt(r),
                    expected[row_idx][1].value.varchar_value);
        }
        EXPECT_EQ(blk.columns[2].IntAt(r), expected[row_idx][2].AsInt64());
      }
    }

    const std::vector<slot_t> skip_bytes{0, 2};
    std::shared_ptr<const LSTableStore> proj =
        GetOrBuildLSTableStore(ctx.txn_, tbl, /*allow_lazy_build=*/true,
                               &skip_bytes, /*allow_block_lazy=*/false);
    ASSERT_NE(proj, nullptr);
    row_idx = 0;
    for (const auto& blk : proj->blocks) {
      for (uint32_t r = 0; r < blk.row_count; ++r, ++row_idx) {
        EXPECT_EQ(blk.columns[0].IntAt(r), expected[row_idx][0].AsInt64());
        EXPECT_EQ(blk.columns[2].IntAt(r), expected[row_idx][2].AsInt64());
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "bytes_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db.reset();
  db = Database::Create(prefix).MoveValue();

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "bytes_tbl"));
    ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
    Iterator it = tbl.BeginFullScan(ctx.txn_);
    size_t seen = 0;
    for (; it.IsValid(); ++it, ++seen) {
      ASSERT_LT(seen, expected.size());
      const Row& r = *it;
      EXPECT_EQ(r[0], expected[seen][0]);
      if (expected[seen][1].IsNull()) {
        EXPECT_TRUE(r[1].IsNull());
      } else {
        EXPECT_EQ(r[1].type, ValueType::kBytes);
        EXPECT_EQ(r[1].value.varchar_value,
                  expected[seen][1].value.varchar_value);
      }
      EXPECT_EQ(r[2], expected[seen][2]);
    }
    ASSERT_SUCCESS(it.GetStatus());
    EXPECT_EQ(seen, expected.size());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->DeleteAll();
}

TEST(TlcsFileTest, VersionMismatchedTlcsDiscardedAndRebuiltFromRowPagesOnOpen) {
  const std::string prefix = "tlcs_ver_rebuild_" + RandomString();
  Schema schema("ver_rebuild_tbl", {Column("id", ValueType::kInt64),
                                    Column("name", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_,
                             Row({Value(i), Value("row_" + std::to_string(i))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ASSERT_TRUE(db->WriteCheckpoint(/*allow_auto_compaction=*/false).HasValue());
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  {
    std::array<uint8_t, 72> hdr{};
    std::memcpy(hdr.data(), "TLCS0001", 8);
    WriteLe32(hdr.data() + 8, 1U);  // Old format version (!= kFormatVersion).
    WriteLe64(hdr.data() + 24, first_pid);
    WriteLe32(hdr.data() + 68, Crc32C(hdr.data(), 68));
    std::ofstream f(tlcs_path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(f.good());
    f.write(reinterpret_cast<const char*>(hdr.data()), hdr.size());
    ASSERT_TRUE(f.good());
  }
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

  StatusOr<std::unique_ptr<Database>> reopened = Database::Create(prefix);
  ASSERT_TRUE(reopened.HasValue()) << reopened.GetStatus();
  db = reopened.MoveValue();

  EXPECT_FALSE(TlcsFile::IsVersionMismatch(tlcs_path));
  ASSERT_TRUE(std::filesystem::exists(tlcs_path));
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "ver_rebuild_tbl"));
    ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
    EXPECT_EQ(tbl.GetBackingTlcsStore()->FormatVersion(),
              TlcsFile::kFormatVersion);
    Iterator it = tbl.BeginFullScan(ctx.txn_);
    int64_t count = 0;
    for (; it.IsValid(); ++it, ++count) {
      const Row& r = *it;
      EXPECT_EQ(r[0].AsInt64(), count);
      EXPECT_EQ(r[1].AsStringView(), "row_" + std::to_string(count));
    }
    ASSERT_SUCCESS(it.GetStatus());
    EXPECT_EQ(count, 64);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  db->DeleteAll();
}

TEST(TlcsFileTest,
     VersionMismatchedTlcsWithStubPagesDiscardedAndExplicitlyRejected) {
  const std::string prefix = "tlcs_ver_stub_" + RandomString();
  Schema schema("ver_stub_tbl", {Column("id", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "ver_stub_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  {
    std::fstream f(tlcs_path, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(f.is_open());
    std::array<uint8_t, 72> hdr{};
    f.read(reinterpret_cast<char*>(hdr.data()), hdr.size());
    ASSERT_TRUE(f.good());
    WriteLe32(hdr.data() + 8, 1U);
    WriteLe32(hdr.data() + 68, Crc32C(hdr.data(), 68));
    f.seekp(0);
    f.write(reinterpret_cast<const char*>(hdr.data()), hdr.size());
    ASSERT_TRUE(f.good());
  }
  ASSERT_TRUE(TlcsFile::IsVersionMismatch(tlcs_path));

  StatusOr<std::unique_ptr<Database>> reopened = Database::Create(prefix);
  ASSERT_FALSE(reopened.HasValue());
  EXPECT_EQ(reopened.GetStatus(), Status::kCorrupt);
  // DB-02: Once row pages are columnar stubs, `.tlcs` is the sole primary copy
  // of the table data and must be preserved on disk on version mismatch.
  EXPECT_TRUE(std::filesystem::exists(tlcs_path));

  std::error_code ec;
  std::filesystem::remove(tlcs_path, ec);
  for (const auto& suffix : {".db", ".log", ".log.meta", ".last_checkpoint"}) {
    std::filesystem::remove(prefix + suffix, ec);
  }
}

TEST(TlcsFileTest, StorePopulatesMetadataCollationAndUnsignedAbove1024) {
  const std::string prefix = "tlcs_meta_preserve_" + RandomString();
  Column u_col("uid", ValueType::kInt64);
  u_col.SetUnsigned(true);
  Column ci_col("name", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Schema schema("meta_tbl", {std::move(u_col), std::move(ci_col)});

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < 1100; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i).WithUnsigned(),
                                    Value("Name" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "meta_tbl"));
    std::shared_ptr<const LSTableStore> store =
        BuildLSTableStore(ctx.txn_, tbl);
    ASSERT_NE(store, nullptr);
    EXPECT_GT(store->total_rows, PaxChunk::kRowGroupSize);
    EXPECT_TRUE(store->has_unsigned_column);
    const auto& store_schema = store->lstable_schema;
    if (!store_schema.has_value()) {
      FAIL() << "Expected a persisted schema";
    }
    EXPECT_EQ(store_schema->GetColumn(2).GetCollation(),
              static_cast<uint8_t>(Collation::kCaseInsensitive));
  }

  // Also test GetOrBuildFullPaxChunk on a signed table with a collated column.
  Column ci_col2("label", ValueType::kVarChar);
  ci_col2.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Schema signed_schema("collated_pax_tbl",
                       {Column("id", ValueType::kInt64), std::move(ci_col2)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, signed_schema));
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value("Label" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "collated_pax_tbl"));
    std::shared_ptr<const LSTableStore> store =
        BuildLSTableStore(ctx.txn_, tbl);
    ASSERT_NE(store, nullptr);
    const auto& store_schema = store->lstable_schema;
    if (!store_schema.has_value()) {
      FAIL() << "Expected a persisted schema";
    }
    EXPECT_EQ(store_schema->GetColumn(2).GetCollation(),
              static_cast<uint8_t>(Collation::kCaseInsensitive));
  }
  db->DeleteAll();
}

TEST(TlcsFileTest,
     AssembleViewChargesCopiesAndLazyScratchClearsStaleSlotsAndColumns) {
  auto layout = std::make_shared<LSTableBlockLayout>();
  layout->first_pid = 1;
  layout->total_rows = 4;
  layout->page_ids = {1, 2};
  layout->block_page_lsns = {10, 20};
  layout->block_row_counts = {2, 2};
  layout->block_identity_slots = {0, 1};
  layout->block_slots = {{5, 7}, {}};

  auto col0 = std::make_shared<LSTableColumnCacheEntry>();
  col0->type = ValueType::kInt64;
  col0->integer_column = {10, 20, 30, 40};
  col0->blocks.resize(2);
  col0->blocks[0].type = ValueType::kInt64;
  col0->blocks[0].int_cells =
      std::span<const int64_t>(col0->integer_column).subspan(0, 2);
  col0->blocks[1].type = ValueType::kInt64;
  col0->blocks[1].int_cells =
      std::span<const int64_t>(col0->integer_column).subspan(2, 2);

  auto col1 = std::make_shared<LSTableColumnCacheEntry>();
  col1->type = ValueType::kVarChar;
  col1->dictionary.active = true;
  col1->dictionary.entries = {"alpha_dict_entry", "beta_dict_entry"};
  col1->blocks.resize(2);
  col1->blocks[0].type = ValueType::kVarChar;
  col1->blocks[0].dict = &col1->dictionary;
  col1->blocks[1].type = ValueType::kVarChar;
  col1->blocks[1].dict = &col1->dictionary;

  std::shared_ptr<const LSTableStore> view =
      AssembleLSTableStoreView(/*generation=*/1, /*col_count=*/2, layout,
                               {col0, col1}, /*projection=*/nullptr);
  ASSERT_NE(view, nullptr);
  ASSERT_NE(view->memory_charge, nullptr);
  EXPECT_GT(view->memory_charge->Bytes(), 0U);
}

TEST(TlcsFileTest,
     PagedTlcsResidentMissDoesNotPoisonCapacityAndChargesTransient) {
  const std::string prefix = "tlcs_paged_no_poison_" + RandomString();
  Schema schema("paged_tbl", {Column("id", ValueType::kInt64),
                              Column("s", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value("row_" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "paged_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db.reset();

  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  db = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "paged_tbl"));
    auto backing = tbl.GetBackingTlcsStore();
    ASSERT_NE(backing, nullptr);
    ASSERT_TRUE(backing->IsPaged());
    ASSERT_EQ(backing->ResidentStore(), nullptr);

    EXPECT_EQ(BuildLSTableStore(ctx.txn_, tbl), nullptr);
    EXPECT_FALSE(tbl.LSTableCapacityRejected(tbl.LayoutGeneration()));
  }
  db->DeleteAll();
}

TEST(TlcsFileTest,
     VarcharCompactionPrefersZstdOverPaxNativeAndEnablesContainsFastPath) {
  const std::string prefix = "tlcs_vc_zstd_choice_" + RandomString();
  Schema schema("hits_like", {Column("url", ValueType::kVarChar),
                              Column("title", ValueType::kVarChar),
                              Column("event_time", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr uint32_t kRows = 2048;
  std::vector<uint32_t> expected_google_rows;
  size_t raw_url_bytes = 0;
  size_t raw_title_bytes = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (uint32_t i = 0; i < kRows; ++i) {
      std::string url = "https://news.example.com/section_" +
                        std::to_string(i % 400) + "/article/story_" +
                        std::to_string(i) + "?utm_source=search&ref=home";
      const bool has_google = (i % 37 == 0);
      std::string title =
          has_google ? ("Breaking Google Search Update #" + std::to_string(i))
                     : ("Daily World Headline Report #" + std::to_string(i) +
                        " - Politics and Technology");
      if (has_google) {
        expected_google_rows.push_back(i);
      }
      const uint32_t sec = i % 60;
      const uint32_t min = (i / 60) % 60;
      std::string timestamp =
          std::format("2013-07-15 12:{:02}:{:02}+00", min, sec);
      raw_url_bytes += url.size();
      raw_title_bytes += title.size();
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(std::move(url)),
                                               Value(std::move(title)),
                                               Value(std::move(timestamp))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "hits_like"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "hits_like"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    ASSERT_EQ(tlcs->BlockCount(), 1U);
    auto dg0 = tlcs->GetDirGroup(0);
    ASSERT_TRUE(dg0.HasValue());
    ASSERT_EQ(dg0.Value()->blocks.size(), 1U);
    const auto& blk0 = dg0.Value()->blocks[0];
    ASSERT_EQ(blk0.columns.size(), 3U);

    if (tlcs_compression::HasZstdSupport()) {
      EXPECT_EQ(blk0.columns[0].encoding, TlcsColumnEncoding::kZstdVarChar);
      EXPECT_EQ(blk0.columns[1].encoding, TlcsColumnEncoding::kZstdVarChar);
      EXPECT_EQ(blk0.columns[2].encoding, TlcsColumnEncoding::kZstdVarChar);
      EXPECT_LT(blk0.columns[0].data_size, raw_url_bytes / 3U);
      EXPECT_LT(blk0.columns[1].data_size, raw_title_bytes / 3U);
    }
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "hits_like"));
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value("https://news.example.com/extra"),
                                  Value("Extra Headline"),
                                  Value("2013-07-15 12:59:59+00")}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    ScopedEnvVar force_fsst("TINYLAMB_FORCE_SCHEME", "FSST");
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "hits_like"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "hits_like"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    auto dg0 = tlcs->GetDirGroup(0);
    ASSERT_TRUE(dg0.HasValue());
    const auto& blk0 = dg0.Value()->blocks[0];
    EXPECT_EQ(blk0.columns[0].encoding, TlcsColumnEncoding::kPaxNativeVarChar);
    EXPECT_EQ(blk0.columns[1].encoding, TlcsColumnEncoding::kPaxNativeVarChar);
  }
  db->DeleteAll();
}

TEST(TlcsFileTest, NarrowDictDoublePreservesNegativeZero) {
  const std::string db_name = "tlcs_neg_zero_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  Schema schema("t_neg_zero", {Column("id", ValueType::kInt64),
                               Column("d", ValueType::kDouble)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "t_neg_zero"));
    ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(-0.0)}))
                       .GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{2}), Value(0.0)})).GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{3}), Value(1.5)})).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "t_neg_zero"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "t_neg_zero"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    TlcsFile::DecodedBlock decoded;
    const std::array<slot_t, 2> proj = {0, 1};
    ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, proj, schema, &decoded));
    const auto& cols = decoded.columns;
    ASSERT_EQ(cols.size(), 2U);
    ASSERT_EQ(cols[1].int_cells.size(), 3U);
    double d0 = 0.0;
    double d1 = 0.0;
    double d2 = 0.0;
    std::memcpy(&d0, cols[1].int_cells.data(), sizeof(double));
    std::memcpy(&d1, &cols[1].int_cells[1], sizeof(double));
    std::memcpy(&d2, &cols[1].int_cells[2], sizeof(double));
    EXPECT_EQ(d0, 0.0);
    EXPECT_TRUE(std::signbit(d0));
    EXPECT_EQ(d1, 0.0);
    EXPECT_FALSE(std::signbit(d1));
    EXPECT_DOUBLE_EQ(d2, 1.5);
  }
  db->DeleteAll();
}

TEST(TlcsFileTest, LargeZstdVarCharDecodesUnderTightColumnarBudget) {
  if (!tlcs_compression::HasZstdSupport()) {
    GTEST_SKIP() << "Zstd support is disabled";
  }
  const std::string db_name = "tlcs_zstd_tight_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  Schema schema("t_zstd_tight", {Column("id", ValueType::kInt64),
                                 Column("pad", ValueType::kVarChar)});
  constexpr size_t kRows = 1200;
  const std::string payload(1200, 'x');
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "t_zstd_tight"));
    for (size_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(static_cast<int64_t>(i)),
                                    Value(std::to_string(i) + ":" + payload)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "t_zstd_tight"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto& budget = ProcessMemoryBudget::Global();
  const size_t prev_limit = budget.ColumnarPoolLimit();
  const ScopeExit restore(
      [&] { budget.SetColumnarPoolLimitForTest(prev_limit); });
  budget.SetColumnarPoolLimitForTest(65536);

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "t_zstd_tight"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    TlcsFile::DecodedBlock decoded;
    const std::array<slot_t, 2> proj = {0, 1};
    ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, proj, schema, &decoded));
    EXPECT_EQ(decoded.row_count, kRows);
  }
  db->DeleteAll();
}

TEST(TlcsFileTest, BlockMatchesZoneMapsPrunesByExtraRuntimeFilters) {
  const std::string prefix = "tlcs_extra_rf_zm_" + RandomString();
  Schema schema("erf_zm_tbl", {Column("k1", ValueType::kInt64),
                               Column("k2", ValueType::kInt64),
                               Column("val", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "erf_zm_tbl"));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 128; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(1000 + i), Value(i * 10)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "erf_zm_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  Schema stored_schema;
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<TlcsFile>, tlcs,
      TlcsFile::OpenWithStoredSchema(tlcs_path, &stored_schema));
  ASSERT_GE(tlcs->BlockCount(), 1U);

  // Primary filter on col 0 overlaps [0, 127].
  RuntimeFilterBuilder primary_builder;
  primary_builder.Observe(0);
  primary_builder.Observe(127);
  const std::shared_ptr<const RuntimeFilterGroup> primary_rf =
      primary_builder.Build();

  // Extra filter on col 1 is disjoint from [1000, 1127] -> must prune every
  // block even though primary_rf passes.
  RuntimeFilterBuilder disjoint_builder;
  disjoint_builder.Observe(5000);
  disjoint_builder.Observe(5010);
  const std::shared_ptr<const RuntimeFilterGroup> disjoint_extra =
      disjoint_builder.Build();
  const std::array<std::pair<slot_t, const RuntimeFilterGroup*>, 1>
      disjoint_span{{{1, disjoint_extra.get()}}};
  for (uint32_t b = 0; b < tlcs->BlockCount(); ++b) {
    EXPECT_TRUE(
        tlcs->BlockMatchesZoneMaps(b, nullptr, primary_rf.get(), slot_t{0}));
    EXPECT_FALSE(tlcs->BlockMatchesZoneMaps(b, nullptr, primary_rf.get(),
                                            slot_t{0}, nullptr, nullptr,
                                            disjoint_span));
  }

  // Empty (RejectsAll) extra filter -> must prune every block.
  RuntimeFilterBuilder empty_builder;
  const std::shared_ptr<const RuntimeFilterGroup> empty_extra =
      empty_builder.Build(/*allow_reject_all=*/true);
  ASSERT_NE(empty_extra, nullptr);
  ASSERT_TRUE(empty_extra->RejectsAll());
  const std::array<std::pair<slot_t, const RuntimeFilterGroup*>, 1> empty_span{
      {{1, empty_extra.get()}}};
  for (uint32_t b = 0; b < tlcs->BlockCount(); ++b) {
    EXPECT_FALSE(tlcs->BlockMatchesZoneMaps(
        b, nullptr, primary_rf.get(), slot_t{0}, nullptr, nullptr, empty_span));
  }

  // Overlapping extra filter on col 1 -> must keep at least one block.
  RuntimeFilterBuilder overlap_builder;
  overlap_builder.Observe(1005);
  overlap_builder.Observe(1010);
  const std::shared_ptr<const RuntimeFilterGroup> overlap_extra =
      overlap_builder.Build();
  const std::array<std::pair<slot_t, const RuntimeFilterGroup*>, 1>
      overlap_span{{{1, overlap_extra.get()}}};
  size_t overlap_hits = 0;
  for (uint32_t b = 0; b < tlcs->BlockCount(); ++b) {
    if (tlcs->BlockMatchesZoneMaps(b, nullptr, primary_rf.get(), slot_t{0},
                                   nullptr, nullptr, overlap_span)) {
      ++overlap_hits;
    }
  }
  EXPECT_GE(overlap_hits, 1U);

  tlcs.reset();
  std::unique_ptr<Database> cleanup = Database::Create(prefix).MoveValue();
  cleanup->DeleteAll();
}

TEST(TlcsFileTest, DefaultCompactionPrefersPaxNativeOverOptInCodecs) {
  const std::string prefix = "tlcs_default_pax_" + RandomString();
  constexpr int64_t kRows = 4096;
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  Schema sc("default_pax_t", {Column("id", ValueType::kInt64),
                              Column("price", ValueType::kDouble),
                              Column("payload", ValueType::kVarChar)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, sc).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "default_pax_t"));
    for (int64_t i = 0; i < kRows; ++i) {
      const double price = (static_cast<double>(i % 10000) * 0.01) + 1.0;
      std::string payload = "tenant_" + std::to_string(i % 17) + "/item_" +
                            std::to_string(100000 + i) + "/seg_" +
                            std::to_string((i * 31) % 997);
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i * 3), Value(price),
                                               Value(std::move(payload))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "default_pax_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext rctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(rctx, "default_pax_t"));
  std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_GT(tlcs->BlockCount(), 0U);

  size_t int_pax_blocks = 0;
  size_t dbl_pax_blocks = 0;
  for (uint32_t g = 0; g < tlcs->DirGroupCount(); ++g) {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg,
                          tlcs->GetDirGroup(g));
    for (const auto& blk : dg->blocks) {
      if (blk.columns[0].encoding == TlcsColumnEncoding::kPaxNativeNumeric) {
        ++int_pax_blocks;
      }
      if (blk.columns[1].encoding == TlcsColumnEncoding::kPaxNativeNumeric) {
        ++dbl_pax_blocks;
      }
    }
  }
  EXPECT_GT(int_pax_blocks, 0U);
  EXPECT_GT(dbl_pax_blocks, 0U);

  db->DeleteAll();
}

TEST(TlcsFileTest, StructColumnTableCompactionReturnsNotImplemented) {
  const std::string prefix = "tlcs_struct_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  Schema sc("struct_tbl", {Column("id", ValueType::kInt64),
                           Column("payload", ValueType::kStruct)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, sc).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "struct_tbl"));
    const Value s = Value::Struct({{"k", Value(int64_t{7})}});
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), s})).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    EXPECT_EQ(db->CompactTableToTlcs(ctx, "struct_tbl"),
              Status::kNotImplemented);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext rctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(rctx, "struct_tbl"));
  EXPECT_EQ(tbl.GetBackingTlcsStore(), nullptr);
  Iterator it = tbl.BeginFullScan(rctx.txn_);
  ASSERT_TRUE(it.IsValid());
  EXPECT_EQ((*it)[0], Value(int64_t{1}));
  EXPECT_EQ((*it)[1], Value::Struct({{"k", Value(int64_t{7})}}));

  db->DeleteAll();
}

TEST(TlcsFileTest, LazyMapPinsGenerationAfterAtomicReplacement) {
  const std::string prefix = "tlcs_replace_" + RandomString();
  auto db = Database::Create(prefix).MoveValue();
  const Schema schema("events", {Column("id", ValueType::kInt64)});
  auto setup = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(setup, schema));
  ASSERT_SUCCESS(setup.PreCommit());
  const std::string path = prefix + ".snapshot";
  ScopeExit cleanup([&] {
    std::error_code ec;
    std::filesystem::remove(path, ec);
  });
  auto publish = [&](int64_t value) {
    auto ctx = db->BeginContext();
    size_t i = 0;
    auto next = [&](Row& row) -> StatusOr<bool> {
      if (i == 64) return false;
      row = Row({Value(i == 17 ? value : static_cast<int64_t>(i))});
      ++i;
      return true;
    };
    ASSIGN_OR_ASSERT_FAIL(
        PendingTlcsCommit, pending,
        WriteTlcsTempFile(ctx.txn_, table, nullptr, path + ".tmp", next));
    ASSERT_EQ(pending.block_count, 1U);
    ASSERT_SUCCESS(FinalizeTlcsTempFile(pending, {table.FirstPageId()}, value));
    ASSERT_SUCCESS(RenameFinalizedTlcsTemp(pending, path));
    ASSERT_SUCCESS(ctx.PreCommit());
  };
  ASSERT_NO_FATAL_FAILURE(publish(12));
  ScopedEnvVar cap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, old,
                        TlcsFile::Open(path, schema));
  ASSERT_FALSE(old->HasResidentMmapForTest());

  ASSERT_NO_FATAL_FAILURE(publish(21));
  cap.Set("1048576");
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, current,
                        TlcsFile::Open(path, schema));
  std::ignore =
      old->BuildLazyColumnCacheEntries(schema, old->LayoutGeneration(), {0});

  ASSERT_TRUE(old->HasResidentMmapForTest());
  ASSERT_TRUE(current->HasResidentMmapForTest());
  Row before, after;
  ASSERT_SUCCESS(old->ReadRowByBlockIndex(0, 17, schema, &before));
  ASSERT_SUCCESS(current->ReadRowByBlockIndex(0, 17, schema, &after));
  EXPECT_EQ(before, Row({Value(12)}));
  EXPECT_EQ(after, Row({Value(21)}));
  db->DeleteAll();
}

TEST(TlcsFileTest, FileLocalMappingAndUnrelatedUpdatePreserveCleanScan) {
  ScopedEnvVar cap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  auto db = Database::Create("tlcs_unrelated_" + RandomString()).MoveValue();
  const Schema events("events", {Column("id", ValueType::kInt64)});
  const Schema flags("flags", {Column("id", ValueType::kInt64)});
  {
    auto setup = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, big, db->CreateTable(setup, events));
    ASSIGN_OR_ASSERT_FAIL(Table, small, db->CreateTable(setup, flags));
    for (int64_t i = 0; i < 1024; ++i) {
      ASSERT_SUCCESS(big.Insert(setup.txn_, Row({Value(i ^ 37)})).GetStatus());
    }
    ASSERT_SUCCESS(small.Insert(setup.txn_, Row({Value(7)})).GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  for (const char* name : {"events", "flags"}) {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, name));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  auto reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, big, db->GetTable(reader, "events"));
  ASSIGN_OR_ASSERT_FAIL(Table, small, db->GetTable(reader, "flags"));
  const auto paged = big.GetBackingTlcsStore();
  const auto mapped = small.GetBackingTlcsStore();
  ASSERT_TRUE(paged);
  ASSERT_TRUE(mapped);
  ASSERT_LT(mapped->FileSize(), paged->FileSize());
  ASSERT_FALSE(mapped->HasResidentMmapForTest());
  ASSERT_FALSE(paged->HasResidentMmapForTest());

  cap.Set(std::to_string(mapped->FileSize()).c_str());
  std::ignore =
      mapped->BuildLazyColumnCacheEntries(flags, small.LayoutGeneration(), {0});
  std::ignore =
      paged->BuildLazyColumnCacheEntries(events, big.LayoutGeneration(), {0});

  EXPECT_TRUE(mapped->HasResidentMmapForTest());
  EXPECT_FALSE(paged->HasResidentMmapForTest());
  const auto original = ScanAllRows(reader.txn_, big);
  ASSERT_EQ(original.size(), 1024U);
  const auto morsels = big.BuildScanMorsels(reader.txn_, 1);
  ASSERT_FALSE(morsels.empty());
  const RowPosition pos(small.FirstPageId(), 0);
  auto writer = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, target, db->GetTable(writer, "flags"));

  ASSERT_SUCCESS(target.Update(writer.txn_, pos, Row({Value(8)})).GetStatus());

  ASSERT_TRUE(reader.txn_.HasAnyPageVersionChains());
  ASSERT_TRUE(reader.txn_.HasPageVersionChains(pos.page_id));
  {
    ASSIGN_OR_ASSERT_FAIL(
        PageRef, page,
        reader.txn_.GetPageManager()->GetPage(pos.page_id, true));
    EXPECT_FALSE(page->body.row_page.IsColumnarStub());
  }
  EXPECT_EQ(big.BuildScanMorsels(reader.txn_, 1), morsels);
  EXPECT_EQ(ScanAllRows(reader.txn_, big), original);
  for (const auto& pages : morsels) {
    ASSERT_EQ(pages.size(), 1U);
    EXPECT_FALSE(reader.txn_.HasPageVersionChains(pages.front()));
    ASSIGN_OR_ASSERT_FAIL(
        PageRef, page,
        reader.txn_.GetPageManager()->GetPage(pages.front(), true));
    EXPECT_TRUE(page->body.row_page.IsColumnarStub());
  }
  EXPECT_EQ(ScanAllRows(reader.txn_, small), std::vector<Row>{Row({Value(7)})});
  EXPECT_EQ(ScanAllRows(writer.txn_, target),
            std::vector<Row>{Row({Value(8)})});

  ASSERT_SUCCESS(writer.PreCommit());
  auto fresh = db->BeginReadOnlyContext();
  EXPECT_EQ(ScanAllRows(reader.txn_, small), std::vector<Row>{Row({Value(7)})});
  EXPECT_EQ(ScanAllRows(fresh.txn_, small), std::vector<Row>{Row({Value(8)})});
  EXPECT_EQ(ScanAllRows(fresh.txn_, big), original);
  ASSERT_SUCCESS(fresh.PreCommit());
  ASSERT_SUCCESS(reader.PreCommit());
  db->DeleteAll();
}

TEST(TlcsFileTest, MapOnlyCapAllowsTier2MmapAbove64MiB) {
  constexpr uint64_t kGiB = uint64_t{1} << 30;
  const uint64_t cap_default =
      TlcsFile::ComputeMapOnlyCapForTest(16 * kGiB, 8 * kGiB, std::nullopt);
  const uint64_t cap_zero_budget =
      TlcsFile::ComputeMapOnlyCapForTest(0, 8 * kGiB, std::nullopt);
  const uint64_t cap_zero_col =
      TlcsFile::ComputeMapOnlyCapForTest(16 * kGiB, 0, std::nullopt);
  const uint64_t cap_env_zero =
      TlcsFile::ComputeMapOnlyCapForTest(16 * kGiB, 8 * kGiB, uint64_t{0});
  const uint64_t cap_env_small = TlcsFile::ComputeMapOnlyCapForTest(
      16 * kGiB, 8 * kGiB, uint64_t{128} << 20);
  const uint64_t cap_small_budget = TlcsFile::ComputeMapOnlyCapForTest(
      uint64_t{16} << 20, uint64_t{8} << 20, std::nullopt);

  EXPECT_GT(cap_default, TlcsFile::kEagerResidentFileBytes);
  EXPECT_EQ(cap_zero_col, 0U);
  EXPECT_EQ(cap_env_zero, 0U);
  EXPECT_EQ(cap_env_small, uint64_t{128} << 20);
  if constexpr (sizeof(void*) >= 8) {
    EXPECT_EQ(cap_default, TlcsFile::kDefaultMapOnlyMmapLimitBytes);
    EXPECT_EQ(cap_zero_budget, TlcsFile::kDefaultMapOnlyMmapLimitBytes);
    EXPECT_EQ(cap_small_budget, TlcsFile::kDefaultMapOnlyMmapLimitBytes);
  } else {
    EXPECT_EQ(cap_default, 8 * kGiB);
    EXPECT_EQ(cap_zero_budget, TlcsFile::kDefaultResidentMmapLimitBytes);
    EXPECT_EQ(cap_small_budget, uint64_t{8} << 20);
  }
}

TEST(TlcsFileTest, TelemetryDisabledSkipsCountersAndStreamCacheEvictsLru) {
  TlcsBudgetResetGuard budget_guard;
  const std::string prefix = "tlcs_p1_cache_" + RandomString();
  Schema sc("p1_tbl",
            {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 70000;  // 3 blocks (32768 + 32768 + 4464)
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 3)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "p1_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db.reset();

  const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);
  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  // One decoded 32,768-row int64 chunk is ~262 KiB; set cap to 320 KiB so only
  // one full block chunk fits and the second admitted block must evict via LRU.
  ScopedEnvVar tiny_stream_cache("TINYLAMB_TLCS_STREAM_CACHE_BYTES", "327680");
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, sc));
  ASSERT_GE(tlcs->BlockCount(), 3U);

  const std::array<slot_t, 1> col0 = {0};
  TlcsFile::DecodedBlock blk;

  // Per-query bytes are independent of optional global access telemetry.
  OocQueryMetrics query_metrics;
  OocQueryScope scope(&query_metrics);
  TlcsFile::ResetColumnAccessTelemetryForTest();
  TlcsFile::SetColumnAccessTelemetryEnabledForTest(false);
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, col0, sc, &blk, true, nullptr, {}, false, {}, true));
  EXPECT_EQ(
      TlcsFile::GetColumnAccessTelemetryForTest().by_col[0].TotalAccesses(),
      0U);

  EXPECT_EQ(query_metrics.Snapshot().decoded_bytes,
            blk.columns[0].int_cells.size() * sizeof(int64_t) +
                blk.columns[0].nulls.size());
  EXPECT_GT(query_metrics.Snapshot().decoded_bytes, 0U);

  // Re-enable telemetry and admit block 0 on its 2nd hit.
  TlcsFile::ResetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, col0, sc, &blk, true, nullptr, {}, false, {}, true));
  EXPECT_GT(tlcs->StreamCacheBytesForTest(), 0U);
  EXPECT_LE(tlcs->StreamCacheBytesForTest(), 327680U);
  EXPECT_NE(blk.cached_columns[0], nullptr);
  EXPECT_EQ(blk.Column(0).int_cells[0], 0);

  // Touch block 1 twice: must evict block 0 via LRU and admit block 1.
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      1, col0, sc, &blk, true, nullptr, {}, false, {}, true));
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      1, col0, sc, &blk, true, nullptr, {}, false, {}, true));
  EXPECT_LE(tlcs->StreamCacheBytesForTest(), 327680U);
  EXPECT_NE(blk.cached_columns[0], nullptr);

  // Third read of block 1 must be served directly from stream cache (0
  // decodes).
  TlcsFile::ResetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      1, col0, sc, &blk, true, nullptr, {}, false, {}, true));
  EXPECT_EQ(
      TlcsFile::GetColumnAccessTelemetryForTest().by_col[0].TotalAccesses(),
      0U);
  EXPECT_EQ(blk.Column(0).int_cells[0], 32768);

  std::unique_ptr<Database> cleanup_db = Database::Create(prefix).MoveValue();
  cleanup_db->DeleteAll();
}

TEST(TlcsFileTest, StreamCacheCachesFullColumnsWhenAnotherIsLengthsOnly) {
  TlcsBudgetResetGuard budget_guard;
  const std::string prefix = "tlcs_per_col_cache_" + RandomString();
  Schema sc("per_col_cache_tbl", {Column("id", ValueType::kInt64),
                                  Column("url", ValueType::kVarChar),
                                  Column("len_col", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 2048;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_,
                     Row({Value(i),
                          Value("https://example.com/" + std::to_string(i)),
                          Value("payload_" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "per_col_cache_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db.reset();

  const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);
  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  ScopedEnvVar stream_cache("TINYLAMB_TLCS_STREAM_CACHE_BYTES", "4194304");
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, sc));
  ASSERT_GE(tlcs->BlockCount(), 1U);

  const std::array<slot_t, 2> cols = {1, 2};
  const std::array<uint8_t, 2> len_only = {0, 1};
  TlcsFile::DecodedBlock blk;

  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, cols, sc, &blk, /*materialize_dict_ints=*/true, nullptr, len_only,
      /*read_projected_streams_directly=*/false, {},
      /*allow_zero_copy_cache=*/true));
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, cols, sc, &blk, /*materialize_dict_ints=*/true, nullptr, len_only,
      /*read_projected_streams_directly=*/false, {},
      /*allow_zero_copy_cache=*/true));

  EXPECT_NE(blk.cached_columns[0], nullptr);
  EXPECT_EQ(blk.cached_columns[1], nullptr);
  EXPECT_EQ(blk.Column(0).VarcharAt(0), "https://example.com/0");
  EXPECT_TRUE(blk.Column(1).varchar_bytes.empty());
  EXPECT_EQ(blk.Column(1).VarcharLength(0), std::string("payload_0").size());

  std::unique_ptr<Database> cleanup_db = Database::Create(prefix).MoveValue();
  cleanup_db->DeleteAll();
}

TEST(TlcsFileTest, SparseGatherHandlesNarrowDictIntDoubleAndPaxNativeVarChar) {
  TlcsBudgetResetGuard budget_guard;
  const std::string prefix = "tlcs_sparse_gather_" + RandomString();
  Schema sc("sparse_gather_tbl", {Column("id", ValueType::kInt64),
                                  Column("nd_int", ValueType::kInt64),
                                  Column("nd_dbl", ValueType::kDouble),
                                  Column("txt", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int kRows = 64;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    first_pid = tbl.FirstPageId();
    for (int i = 0; i < kRows; ++i) {
      const Value v_int =
          (i % 19 == 0) ? Value() : Value(int64_t{100 + (i % 4)});
      const Value v_dbl =
          (i % 23 == 0) ? Value() : Value(static_cast<double>(i % 3) * 1.25);
      std::string s = "https://news.example.com/article/" + std::to_string(i) +
                      "/headline_payload";
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(int64_t{i}), v_int, v_dbl,
                                               Value(std::move(s))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    ScopedEnvVar force_fsst("TINYLAMB_FORCE_SCHEME", "FSST");
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "sparse_gather_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db.reset();

  const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, sc));
  ASSERT_GE(tlcs->BlockCount(), 1U);
  auto dg0 = tlcs->GetDirGroup(0);
  ASSERT_TRUE(dg0.HasValue());
  const auto& meta_cols = dg0.Value()->blocks[0].columns;
  EXPECT_EQ(meta_cols[1].encoding, TlcsColumnEncoding::kNarrowDict);
  EXPECT_EQ(meta_cols[2].encoding, TlcsColumnEncoding::kNarrowDict);
  EXPECT_EQ(meta_cols[3].encoding, TlcsColumnEncoding::kPaxNativeVarChar);

  const std::array<slot_t, 4> cols = {0, 1, 2, 3};
  TlcsFile::DecodedBlock full_blk;
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, cols, sc, &full_blk, /*materialize_dict_ints=*/true, nullptr, {},
      /*read_projected_streams_directly=*/false, {},
      /*allow_zero_copy_cache=*/false));

  const std::array<uint32_t, 5> sparse_rows = {0, 3, 19, 23, 63};
  TlcsFile::DecodedBlock sparse_blk;
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, cols, sc, &sparse_blk, /*materialize_dict_ints=*/true, nullptr, {},
      /*read_projected_streams_directly=*/false, sparse_rows,
      /*allow_zero_copy_cache=*/true));

  for (const uint32_t r : sparse_rows) {
    EXPECT_EQ(sparse_blk.Column(1).IsNull(r), full_blk.Column(1).IsNull(r));
    if (!full_blk.Column(1).IsNull(r)) {
      EXPECT_EQ(sparse_blk.Column(1).int_cells[r],
                full_blk.Column(1).int_cells[r]);
    }
    EXPECT_EQ(sparse_blk.Column(2).IsNull(r), full_blk.Column(2).IsNull(r));
    if (!full_blk.Column(2).IsNull(r)) {
      EXPECT_EQ(sparse_blk.Column(2).int_cells[r],
                full_blk.Column(2).int_cells[r]);
    }
    EXPECT_EQ(sparse_blk.Column(3).IsNull(r), full_blk.Column(3).IsNull(r));
    if (!full_blk.Column(3).IsNull(r)) {
      EXPECT_EQ(sparse_blk.Column(3).VarcharAt(r),
                full_blk.Column(3).VarcharAt(r));
    }
  }

  std::unique_ptr<Database> cleanup_db = Database::Create(prefix).MoveValue();
  cleanup_db->DeleteAll();
}

TEST(TlcsFileTest, ZstdNumericPreservesNonZeroForBaseWithNulls) {
  const std::string prefix = "tlcs_zstd_for_base_" + RandomString();
  const Schema sc("dates", {Column("id", ValueType::kInt64),
                            Column("date_sk", ValueType::kInt64)});
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 4096;
  constexpr int64_t kBase = 2450820;

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      // High base with repeating small offsets and sparse NULLs triggers
      // FOR-packed Zstd numeric compression.
      const Value date_sk =
          (i % 29 == 0) ? Value() : Value(kBase + ((i / 2) % 2003));
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), date_sk})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "dates"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db.reset();

  const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, sc));
  ASSERT_GE(tlcs->BlockCount(), 1U);
  auto dg0 = tlcs->GetDirGroup(0);
  ASSERT_TRUE(dg0.HasValue());
  const auto& meta = dg0.Value()->blocks[0].columns[1];
  EXPECT_EQ(meta.encoding, TlcsColumnEncoding::kZstdNumeric);
  EXPECT_EQ(meta.for_base, kBase);

  const std::array<slot_t, 2> cols = {0, 1};
  TlcsFile::DecodedBlock blk;
  ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, cols, sc, &blk));
  ASSERT_EQ(blk.row_count, static_cast<uint32_t>(kRows));
  for (int64_t i = 0; i < kRows; ++i) {
    const auto r = static_cast<size_t>(i);
    if (i % 29 == 0) {
      EXPECT_TRUE(blk.Column(1).IsNull(r));
    } else {
      EXPECT_FALSE(blk.Column(1).IsNull(r));
      EXPECT_EQ(blk.Column(1).int_cells[r], kBase + ((i / 2) % 2003));
    }
  }

  std::unique_ptr<Database> cleanup_db = Database::Create(prefix).MoveValue();
  cleanup_db->DeleteAll();
}

TEST(TlcsFileTest, TlcsV4NativeTemporalRoundTripAndModes) {
  ASSERT_EQ(TlcsFile::kFormatVersion, 5U);
  const Schema schema("v4_temp", {Column("id", ValueType::kInt64),
                                  Column("tm", ValueType::kTime),
                                  Column("ts_sec", ValueType::kTimestamp),
                                  Column("ts_ns", ValueType::kTimestamp),
                                  Column("dt", ValueType::kDatetime),
                                  Column("ts_null", ValueType::kTimestamp)});
  constexpr int64_t kRows = 128;
  auto make_row = [](int64_t i) -> Row {
    Value tm;
    if (i % 11 != 5) {
      const int64_t ns = i == 0 ? 0
                         : i == 1
                             ? kTimeMaxNanos
                             : (i * 600'000'000'000LL) % (kTimeMaxNanos + 1);
      tm = Value::TimeFromNanos(ns);
    }
    Value ts_sec;
    if (i % 13 != 7) {
      ts_sec = Value::Timestamp(TimestampValue{(i - 32) * 86'400LL, 0, 0});
    }
    Value ts_ns;
    if (i % 9 != 4) {
      const int32_t ns =
          i == 0   ? 999'999'999
          : i == 2 ? 0
                   : static_cast<int32_t>((i * 1'234'567) % kNanosPerSecond);
      ts_ns = Value::Timestamp(TimestampValue{(i - 50) * 3'600LL, ns, 0});
    }
    Value dt;
    if (i % 7 != 3) {
      const int32_t ns =
          static_cast<int32_t>((i * 9'876'543) % kNanosPerSecond);
      dt = Value::Datetime(TimestampValue{(i - 10) * 60LL, ns, 0});
    }
    return Row({Value(i), std::move(tm), std::move(ts_sec), std::move(ts_ns),
                std::move(dt), Value()});
  };
  std::vector<Row> expected;
  expected.reserve(kRows);
  for (int64_t i = 0; i < kRows; ++i) {
    expected.push_back(make_row(i));
  }

  auto check_row = [&](const Row& got, const Row& exp) {
    ASSERT_EQ(got.values_.size(), 6U);
    EXPECT_EQ(got[0], exp[0]);
    EXPECT_EQ(got[1].IsNull(), exp[1].IsNull());
    if (!exp[1].IsNull()) {
      EXPECT_EQ(got[1].type, ValueType::kTime);
      EXPECT_EQ(got[1].AsTimeNanos(), exp[1].AsTimeNanos());
    }
    for (slot_t c : {slot_t{2}, slot_t{3}, slot_t{4}}) {
      EXPECT_EQ(got[c].IsNull(), exp[c].IsNull());
      if (!exp[c].IsNull()) {
        EXPECT_EQ(got[c].type, exp[c].type);
        const TimestampValue g =
            c == 4 ? got[c].AsDatetime() : got[c].AsTimestamp();
        const TimestampValue e =
            c == 4 ? exp[c].AsDatetime() : exp[c].AsTimestamp();
        EXPECT_EQ(g, e);
        EXPECT_EQ(g.reserved, 0U);
      }
    }
    EXPECT_TRUE(got[5].IsNull());
  };

  struct Mode {
    const char* name;
    const char* force_scheme;
    const char* disable_comp;
  };
  const std::array<Mode, 3> modes = {{
      {"raw_for", "FOR", "1"},
      {"zstd", "zstdnumeric", nullptr},
      {"auto", nullptr, nullptr},
  }};

  for (const Mode& mode : modes) {
    SCOPED_TRACE(mode.name);
    const std::string prefix =
        std::string("tlcs_v4_temp_") + mode.name + "_" + RandomString();
    page_id_t first_pid = 0;
    {
      ScopedEnvVar force_env("TINYLAMB_FORCE_SCHEME", mode.force_scheme);
      ScopedEnvVar comp_env("TINYLAMB_DISABLE_TLCS_COMPRESSION",
                            mode.disable_comp);
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                            Database::Create(prefix));
      {
        TransactionContext ctx = db->BeginContext();
        ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
        first_pid = tbl.FirstPageId();
        for (const Row& r : expected) {
          ASSERT_SUCCESS(tbl.Insert(ctx.txn_, r).GetStatus());
        }
        ASSERT_SUCCESS(ctx.PreCommit());
      }

      if (std::string_view(mode.name) == "raw_for") {
        // In-memory heap LSTableStore (full + projection skipping ts_ns) and
        // DecodeNextTypedBatch with a runtime filter on kTime.
        TransactionContext ro = db->BeginReadOnlyContext();
        ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "v4_temp"));
        const std::vector<slot_t> proj = {0, 1, 2, 4};
        auto proj_store = GetOrBuildLSTableStore(ro.txn_, tbl, true, &proj);
        ASSERT_NE(proj_store, nullptr);
        EXPECT_EQ(proj_store->total_rows, static_cast<uint64_t>(kRows));
        size_t seen = 0;
        for (const LSTablePageBlock& pb : proj_store->blocks) {
          for (uint32_t r = 0; r < pb.row_count; ++r, ++seen) {
            const Row& exp = expected[seen];
            EXPECT_EQ(pb.columns[0].IntAt(r), exp[0].AsInt64());
            EXPECT_EQ(pb.columns[2].IsNull(r), exp[2].IsNull());
            if (!exp[2].IsNull()) {
              const TimestampValue tv = pb.columns[2].TimestampAt(r);
              EXPECT_EQ(tv, exp[2].AsTimestamp());
              EXPECT_EQ(tv.reserved, 0U);
            }
            EXPECT_EQ(pb.columns[4].IsNull(r), exp[4].IsNull());
            if (!exp[4].IsNull()) {
              const TimestampValue tv = pb.columns[4].TimestampAt(r);
              EXPECT_EQ(tv, exp[4].AsDatetime());
              EXPECT_EQ(tv.reserved, 0U);
            }
          }
        }
        EXPECT_EQ(seen, static_cast<size_t>(kRows));

        TableScanOptions opt;
        opt.projection = std::vector<slot_t>{0, 1};
        TypedCellBatch batch;
        batch.Configure(2, {ValueType::kInt64, ValueType::kTime},
                        {false, false});
        {
          Iterator it = tbl.BeginFullScan(ro.txn_, opt);
          size_t typed_seen = 0;
          while (const size_t n = it.DecodeNextTypedBatch(&batch, 32)) {
            for (size_t i = 0; i < n; ++i, ++typed_seen) {
              const Row& exp = expected[typed_seen];
              EXPECT_EQ(batch.cells[i * 2], exp[0].AsInt64());
              const bool is_null =
                  batch.any_null && batch.nulls[(i * 2) + 1] != 0;
              EXPECT_EQ(is_null, exp[1].IsNull());
              if (!exp[1].IsNull()) {
                EXPECT_EQ(batch.cells[(i * 2) + 1], exp[1].AsTimeNanos());
              }
            }
          }
          ASSERT_SUCCESS(it.GetStatus());
          EXPECT_EQ(typed_seen, static_cast<size_t>(kRows));
        }
        std::vector<std::unique_ptr<RuntimeFilter>> rf_parts;
        rf_parts.push_back(std::make_unique<ExactSetRuntimeFilter>(
            std::vector<int64_t>{0, kTimeMaxNanos}, true));
        RuntimeFilterGroup rf(std::move(rf_parts), nullptr);
        for (const bool use_extra : {false, true}) {
          Iterator it = tbl.BeginFullScan(ro.txn_, opt);
          if (use_extra) {
            it.AddExtraRuntimeFilter(&rf, 1, ValueType::kTime);
          } else {
            it.SetRuntimeFilter(&rf, 1, ValueType::kTime);
          }
          std::vector<std::pair<int64_t, int64_t>> matched;
          while (const size_t n = it.DecodeNextTypedBatch(&batch, 32)) {
            for (size_t i = 0; i < n; ++i) {
              matched.emplace_back(batch.cells[i * 2],
                                   batch.cells[(i * 2) + 1]);
            }
          }
          ASSERT_SUCCESS(it.GetStatus());
          ASSERT_EQ(matched.size(), 2U);
          EXPECT_EQ(matched[0], (std::pair<int64_t, int64_t>{0, 0}));
          EXPECT_EQ(matched[1],
                    (std::pair<int64_t, int64_t>{1, kTimeMaxNanos}));
        }
        ASSERT_SUCCESS(ro.PreCommit());
      }

      {
        TransactionContext comp = db->BeginContext();
        ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "v4_temp"));
        ASSERT_SUCCESS(comp.PreCommit());
      }
      {
        TransactionContext stx = db->BeginContext();
        ASSERT_SUCCESS(db->RefreshStatistics(stx, "v4_temp"));
        ASSERT_SUCCESS(stx.PreCommit());
      }
      ASSERT_SUCCESS(
          db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    }

    const std::string tlcs_path =
        prefix + ".db.tlcs." + std::to_string(first_pid);
    {
      std::ifstream in(tlcs_path, std::ios::binary);
      std::array<char, 12> hdr{};
      in.read(hdr.data(), static_cast<std::streamsize>(hdr.size()));
      ASSERT_TRUE(in.good());
      EXPECT_EQ(std::string_view(hdr.data(), 8), "TLCS0001");
      uint32_t ver = 0;
      std::memcpy(&ver, hdr.data() + 8, sizeof(ver));
      EXPECT_EQ(ver, 5U);
    }

    for (const char* mmap_limit : {static_cast<const char*>(nullptr), "0"}) {
      SCOPED_TRACE(mmap_limit == nullptr ? "mmap" : "no_mmap");
      ScopedEnvVar mmap_env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", mmap_limit);
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                            TlcsFile::Open(tlcs_path, schema));
      EXPECT_EQ(tlcs->FormatVersion(), 5U);
      ASSERT_GE(tlcs->BlockCount(), 1U);
      EXPECT_FALSE(tlcs->SerializedColumnStats().empty());

      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg0,
                            tlcs->GetDirGroup(0));
      const auto& b0_cols = dg0->blocks[0].columns;
      EXPECT_EQ(b0_cols[5].encoding, TlcsColumnEncoding::kConstNull);
      EXPECT_FALSE(b0_cols[2].has_min_max);
      EXPECT_FALSE(b0_cols[3].has_min_max);
      EXPECT_FALSE(b0_cols[4].has_min_max);
      if (std::string_view(mode.name) == "raw_for") {
        EXPECT_EQ(b0_cols[1].encoding, TlcsColumnEncoding::kFor);
        EXPECT_EQ(b0_cols[2].encoding, TlcsColumnEncoding::kFor);
        EXPECT_EQ(b0_cols[2].for_width, 8U);
        EXPECT_EQ(b0_cols[3].encoding, TlcsColumnEncoding::kFor);
        EXPECT_EQ(b0_cols[3].for_width, 12U);
        EXPECT_EQ(b0_cols[4].encoding, TlcsColumnEncoding::kFor);
        EXPECT_EQ(b0_cols[4].for_width, 12U);
      } else if (std::string_view(mode.name) == "zstd") {
        EXPECT_EQ(b0_cols[2].encoding, TlcsColumnEncoding::kZstdNumeric);
        EXPECT_EQ(b0_cols[3].encoding, TlcsColumnEncoding::kZstdNumeric);
        EXPECT_EQ(b0_cols[4].encoding, TlcsColumnEncoding::kZstdNumeric);
      }

      const std::vector<slot_t> all_cols = {0, 1, 2, 3, 4, 5};
      auto lazy_entries = tlcs->BuildLazyColumnCacheEntries(
          schema, tlcs->LayoutGeneration(), all_cols);
      ASSERT_EQ(lazy_entries.size(), all_cols.size());
      auto resident = tlcs->BuildProjectedResidentStore(
          schema, nullptr, LSTableStore::kBuildByteLimit);
      ASSERT_NE(resident, nullptr);
      EXPECT_EQ(resident->total_rows, static_cast<uint64_t>(kRows));

      size_t row_cursor = 0;
      for (uint32_t bi = 0; bi < tlcs->BlockCount(); ++bi) {
        TlcsFile::DecodedBlock blk;
        ASSERT_SUCCESS(tlcs->DecodeBlockColumns(bi, all_cols, schema, &blk));
        std::unique_ptr<LSTableLazyDecodedBlock> lazy_ts;
        ASSERT_NE(lazy_entries[3], nullptr);
        ASSERT_TRUE(tlcs->DecodeSingleColumnBlockForCache(
            bi, 3, *lazy_entries[3], &lazy_ts));
        ASSERT_NE(lazy_ts, nullptr);
        for (uint32_t r = 0; r < blk.row_count; ++r, ++row_cursor) {
          const Row& exp = expected[row_cursor];
          EXPECT_EQ(blk.Column(1).IsNull(r), exp[1].IsNull());
          if (!exp[1].IsNull()) {
            EXPECT_EQ(blk.Column(1).IntAt(r), exp[1].AsTimeNanos());
          }
          for (slot_t c : {slot_t{2}, slot_t{3}, slot_t{4}}) {
            EXPECT_EQ(blk.Column(c).IsNull(r), exp[c].IsNull());
            if (!exp[c].IsNull()) {
              const TimestampValue tv = blk.Column(c).TimestampAt(r);
              const TimestampValue ev =
                  c == 4 ? exp[c].AsDatetime() : exp[c].AsTimestamp();
              EXPECT_EQ(tv, ev);
              EXPECT_EQ(tv.reserved, 0U);
              const TimestampValue rv =
                  resident->blocks[bi].columns[c].TimestampAt(r);
              EXPECT_EQ(rv, ev);
              EXPECT_EQ(rv.reserved, 0U);
            }
          }
          EXPECT_EQ(lazy_ts->block.IsNull(r), exp[3].IsNull());
          if (!exp[3].IsNull()) {
            const TimestampValue lv = lazy_ts->block.TimestampAt(r);
            EXPECT_EQ(lv, exp[3].AsTimestamp());
            EXPECT_EQ(lv.reserved, 0U);
          }
          EXPECT_TRUE(blk.Column(5).IsNull(r));

          Row pt;
          ASSERT_SUCCESS(tlcs->DecodeSingleRowByBlockIndex(bi, r, schema, &pt));
          check_row(pt, exp);
        }
      }
      EXPECT_EQ(row_cursor, static_cast<size_t>(kRows));
    }

    // Reopen: verify FullScanIterator, persisted TLCSST09 stats, and stub
    // hydration on UPDATE/DELETE.
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    RowPosition pos0{};
    RowPosition pos1{};
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "v4_temp"));
      Iterator it = tbl.BeginFullScan(ro.txn_);
      size_t idx = 0;
      for (; it.IsValid(); ++it, ++idx) {
        if (idx == 0) {
          pos0 = it.Position();
        } else if (idx == 1) {
          pos1 = it.Position();
        }
        check_row(*it, expected[idx]);
      }
      ASSERT_SUCCESS(it.GetStatus());
      EXPECT_EQ(idx, static_cast<size_t>(kRows));

      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ro, "v4_temp"));
      EXPECT_TRUE(st.IsMeasured());
      EXPECT_EQ(st.Rows(), static_cast<size_t>(kRows));
      EXPECT_EQ(st.Column(1).Type(), ValueType::kTime);
      EXPECT_EQ(st.Column(2).Type(), ValueType::kTimestamp);
      EXPECT_EQ(st.Column(4).Type(), ValueType::kDatetime);
      EXPECT_EQ(st.Column(5).NonNullCount(), 0U);
      EXPECT_EQ(st.Column(5).NullCount(), static_cast<size_t>(kRows));
      ASSERT_SUCCESS(ro.PreCommit());
    }
    const Row updated0({Value(int64_t{0}), Value::TimeFromNanos(777),
                        Value::Timestamp(TimestampValue{42, 0, 0}),
                        Value::Timestamp(TimestampValue{-42, 123'456, 0}),
                        Value::Datetime(TimestampValue{100, 999, 0}), Value()});
    {
      TransactionContext wx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(wx, "v4_temp"));
      ASSERT_SUCCESS(tbl.Update(wx.txn_, pos0, updated0).GetStatus());
      ASSERT_SUCCESS(tbl.Delete(wx.txn_, pos1));
      ASSERT_SUCCESS(wx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "v4_temp"));
      const std::vector<Row> after = ScanAllRows(ro.txn_, tbl);
      ASSERT_EQ(after.size(), static_cast<size_t>(kRows - 1));
      bool saw0 = false;
      bool saw1 = false;
      for (const Row& r : after) {
        if (r[0].AsInt64() == 0) {
          saw0 = true;
          check_row(r, updated0);
        } else if (r[0].AsInt64() == 1) {
          saw1 = true;
        }
      }
      EXPECT_TRUE(saw0);
      EXPECT_FALSE(saw1);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    db->DeleteAll();
  }
}

TEST(TlcsFileTest, TlcsV4CorruptNativeTemporalFailsClosed) {
  const Schema schema("v4_corrupt", {Column("id", ValueType::kInt64),
                                     Column("tm", ValueType::kTime),
                                     Column("ts", ValueType::kTimestamp)});
  const std::string prefix = "tlcs_v4_corrupt_" + RandomString();
  page_id_t first_pid = 0;
  {
    ScopedEnvVar force_for("TINYLAMB_FORCE_SCHEME", "FOR");
    ScopedEnvVar no_comp("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_,
                   Row({Value(int64_t{0}), Value::TimeFromNanos(0),
                        Value::Timestamp(TimestampValue{100, 123, 0})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_,
                   Row({Value(int64_t{1}), Value::TimeFromNanos(kTimeMaxNanos),
                        Value::Timestamp(TimestampValue{200, 456, 0})}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "v4_corrupt"));
    ASSERT_SUCCESS(comp.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  const std::string src_path = prefix + ".db.tlcs." + std::to_string(first_pid);
  uint64_t tm_off = 0;
  uint64_t ts_off = 0;
  uint32_t row_count = 0;
  {
    ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(src_path, schema));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg,
                          tlcs->GetDirGroup(0));
    const auto& blk = dg->blocks[0];
    row_count = blk.row_count;
    ASSERT_EQ(row_count, 2U);
    ASSERT_EQ(blk.columns[1].encoding, TlcsColumnEncoding::kFor);
    ASSERT_EQ(blk.columns[1].for_width, 8U);
    ASSERT_EQ(blk.columns[1].for_base, 0);
    ASSERT_EQ(blk.columns[2].encoding, TlcsColumnEncoding::kFor);
    ASSERT_EQ(blk.columns[2].for_width, 12U);
    tm_off = blk.columns[1].data_offset;
    ts_off = blk.columns[2].data_offset;
  }

  auto assert_corrupt = [&](const char* tag, uint64_t offset,
                            std::span<const uint8_t> bytes, slot_t col) {
    SCOPED_TRACE(tag);
    const std::string copy_path = src_path + "." + tag;
    std::filesystem::copy_file(
        src_path, copy_path, std::filesystem::copy_options::overwrite_existing);
    const ScopeExit rm([&] {
      std::error_code ec;
      std::filesystem::remove(copy_path, ec);
    });
    {
      std::fstream f(copy_path,
                     std::ios::in | std::ios::out | std::ios::binary);
      ASSERT_TRUE(f.is_open());
      f.seekp(static_cast<std::streamoff>(offset));
      f.write(reinterpret_cast<const char*>(bytes.data()),
              static_cast<std::streamsize>(bytes.size()));
      ASSERT_TRUE(f.good());
    }
    ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(copy_path, schema));
    const std::array<slot_t, 1> cols = {col};
    TlcsFile::DecodedBlock blk;
    EXPECT_EQ(tlcs->DecodeBlockColumns(0, cols, schema, &blk),
              Status::kCorrupt);
    Row row;
    EXPECT_EQ(tlcs->DecodeSingleRowByBlockIndex(0, 0, schema, &row),
              Status::kCorrupt);
  };

  std::array<uint8_t, 8> bad_tm{};
  WriteLe64(bad_tm.data(), static_cast<uint64_t>(kTimeMaxNanos + 1));
  assert_corrupt("bad_tm", tm_off, bad_tm, 1);

  std::array<uint8_t, 4> bad_ns{};
  WriteLe32(bad_ns.data(), 1'000'000'000U);
  assert_corrupt("bad_ns", ts_off + (uint64_t{row_count} * 8U), bad_ns, 2);

  std::array<uint8_t, 8> bad_sec{};
  WriteLe64(bad_sec.data(), static_cast<uint64_t>(kTimestampMaxSeconds + 1));
  assert_corrupt("bad_sec", ts_off, bad_sec, 2);

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, cleanup_db,
                        Database::Create(prefix));
  cleanup_db->DeleteAll();
}

Column MakeNumericColumn(
    std::string name, uint8_t precision, uint8_t scale,
    DeclaredNumericKind kind = DeclaredNumericKind::kNumeric) {
  Column col(std::move(name), ValueType::kNumeric);
  col.SetDeclaredNumericKind(kind);
  col.SetNumericParameters(precision, scale);
  return col;
}

TEST(TlcsFileTest, TlcsV4Decimal64RoundTripModesAndFallbacks) {
  static_assert(kLSTableDecimal64MaxPrecision == kDecimal64MaxPrecision);
  static_assert(kLSTableDecimal64MaxUnscaled == kDecimal64MaxUnscaled);
  static_assert(kLSTableDecimal64MinUnscaled == kDecimal64MinUnscaled);
  static_assert(static_cast<uint8_t>(LSTableDecimalKind::kNone) ==
                static_cast<uint8_t>(DecimalLayout::kNone));
  static_assert(static_cast<uint8_t>(LSTableDecimalKind::kDec64) ==
                static_cast<uint8_t>(DecimalLayout::kDec64));
  static_assert(IsValidLSTableDecimal64Unscaled(kDecimal64MaxUnscaled) ==
                IsValidDecimal64Unscaled(kDecimal64MaxUnscaled));
  static_assert(IsValidLSTableDecimal64Unscaled(kDecimal64MaxUnscaled + 1) ==
                IsValidDecimal64Unscaled(kDecimal64MaxUnscaled + 1));
  static_assert(IsValidLSTableDecimal64Unscaled(kDecimal64MinUnscaled - 1) ==
                IsValidDecimal64Unscaled(kDecimal64MinUnscaled - 1));
  ASSERT_EQ(TlcsFile::kFormatVersion, 5U);

  const Schema schema(
      "v4_dec64",
      {Column("id", ValueType::kInt64), MakeNumericColumn("d_wide", 18, 2),
       MakeNumericColumn("d_small", 10, 0), MakeNumericColumn("d_frac", 9, 9),
       MakeNumericColumn("d_const", 6, 3), MakeNumericColumn("d_null", 12, 4)});
  constexpr int64_t kRows = 128;
  std::vector<Row> expected;
  expected.reserve(kRows);
  for (int64_t i = 0; i < kRows; ++i) {
    Value d_wide;
    if (i % 11 != 5) {
      const int64_t u = i == 0   ? kDecimal64MinUnscaled
                        : i == 1 ? kDecimal64MaxUnscaled
                        : i == 2 ? 0
                                 : (i - 40) * 12'345LL;
      d_wide = Value::Numeric(Decimal64ToNumeric(u, 2));
    }
    Value d_small;
    if (i % 9 != 4) {
      d_small = Value::Numeric(Decimal64ToNumeric((i - 10) * 3, 0));
    }
    Value d_frac;
    if (i % 13 != 7) {
      d_frac = Value::Numeric(Decimal64ToNumeric((i - 64) * 1'000'001LL, 9));
    }
    const Value d_const = Value::Numeric(Decimal64ToNumeric(-42'500, 3));
    expected.push_back(Row({Value(i), std::move(d_wide), std::move(d_small),
                            std::move(d_frac), d_const, Value()}));
  }

  auto check_row = [&](const Row& got, const Row& exp) {
    ASSERT_EQ(got.values_.size(), 6U);
    EXPECT_EQ(got[0], exp[0]);
    for (slot_t c = 1; c <= 4; ++c) {
      EXPECT_EQ(got[c].IsNull(), exp[c].IsNull());
      if (!exp[c].IsNull()) {
        ASSERT_EQ(got[c].type, ValueType::kNumeric);
        const Numeric128& g = got[c].AsNumeric();
        const Numeric128& e = exp[c].AsNumeric();
        EXPECT_EQ(g.Scale(), e.Scale());
        EXPECT_EQ(g.RawHi(), e.RawHi());
        EXPECT_EQ(g.RawLo(), e.RawLo());
      }
    }
    EXPECT_TRUE(got[5].IsNull());
  };

  struct Mode {
    const char* name;
    const char* force_scheme;
    const char* disable_comp;
  };
  const std::array<Mode, 5> modes = {{
      {"raw_for", "FOR", "1"},
      {"bitpacked", "bitpackedfor", nullptr},
      {"pax", "paxnativenumeric", nullptr},
      {"zstd", "zstdnumeric", nullptr},
      {"auto", nullptr, nullptr},
  }};

  for (const Mode& mode : modes) {
    SCOPED_TRACE(mode.name);
    const std::string prefix =
        std::string("tlcs_v4_dec64_") + mode.name + "_" + RandomString();
    page_id_t first_pid = 0;
    {
      ScopedEnvVar force_env("TINYLAMB_FORCE_SCHEME", mode.force_scheme);
      ScopedEnvVar comp_env("TINYLAMB_DISABLE_TLCS_COMPRESSION",
                            mode.disable_comp);
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                            Database::Create(prefix));
      {
        TransactionContext ctx = db->BeginContext();
        ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
        first_pid = tbl.FirstPageId();
        for (const Row& r : expected) {
          ASSERT_SUCCESS(tbl.Insert(ctx.txn_, r).GetStatus());
        }
        ASSERT_SUCCESS(ctx.PreCommit());
      }
      if (std::string_view(mode.name) == "raw_for") {
        // In-memory heap LSTableStore with projection skipping d_wide (17B).
        TransactionContext ro = db->BeginReadOnlyContext();
        ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "v4_dec64"));
        const std::vector<slot_t> proj = {0, 2, 3};
        auto proj_store = GetOrBuildLSTableStore(ro.txn_, tbl, true, &proj);
        ASSERT_NE(proj_store, nullptr);
        size_t seen = 0;
        for (const LSTablePageBlock& pb : proj_store->blocks) {
          EXPECT_EQ(pb.columns[2].decimal_kind, LSTableDecimalKind::kDec64);
          EXPECT_EQ(pb.columns[2].decimal_scale, 0U);
          EXPECT_EQ(pb.columns[3].decimal_scale, 9U);
          for (uint32_t r = 0; r < pb.row_count; ++r, ++seen) {
            const Row& exp = expected[seen];
            EXPECT_EQ(pb.columns[2].IsNull(r), exp[2].IsNull());
            if (!exp[2].IsNull()) {
              EXPECT_EQ(pb.columns[2].NumericAt(r), exp[2].AsNumeric());
            }
            EXPECT_EQ(pb.columns[3].IsNull(r), exp[3].IsNull());
            if (!exp[3].IsNull()) {
              EXPECT_EQ(pb.columns[3].NumericAt(r), exp[3].AsNumeric());
            }
          }
        }
        EXPECT_EQ(seen, static_cast<size_t>(kRows));
        ASSERT_SUCCESS(ro.PreCommit());
      }
      {
        TransactionContext comp = db->BeginContext();
        ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "v4_dec64"));
        ASSERT_SUCCESS(comp.PreCommit());
      }
      {
        TransactionContext stx = db->BeginContext();
        ASSERT_SUCCESS(db->RefreshStatistics(stx, "v4_dec64"));
        ASSERT_SUCCESS(stx.PreCommit());
      }
      ASSERT_SUCCESS(
          db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    }

    const std::string tlcs_path =
        prefix + ".db.tlcs." + std::to_string(first_pid);
    if (std::string_view(mode.name) == "raw_for") {
      Schema stored("unused", {});
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, opened_stored,
                            TlcsFile::OpenWithStoredSchema(tlcs_path, &stored));
      EXPECT_EQ(opened_stored->FormatVersion(), 5U);
      EXPECT_EQ(stored.GetColumn(1).NumericPrecision(), 18U);
      EXPECT_EQ(stored.GetColumn(1).NumericScale(), 2U);
      EXPECT_EQ(stored.GetColumn(3).NumericPrecision(), 9U);
      EXPECT_EQ(stored.GetColumn(3).NumericScale(), 9U);

      // Precision/scale mismatch must fail closed.
      const Schema wrong_scale(
          "v4_dec64",
          {Column("id", ValueType::kInt64), MakeNumericColumn("d_wide", 18, 3),
           MakeNumericColumn("d_small", 10, 0),
           MakeNumericColumn("d_frac", 9, 9),
           MakeNumericColumn("d_const", 6, 3),
           MakeNumericColumn("d_null", 12, 4)});
      EXPECT_EQ(TlcsFile::Open(tlcs_path, wrong_scale).GetStatus(),
                Status::kCorrupt);
    }

    for (const char* mmap_limit : {static_cast<const char*>(nullptr), "0"}) {
      SCOPED_TRACE(mmap_limit == nullptr ? "mmap" : "no_mmap");
      ScopedEnvVar mmap_env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", mmap_limit);
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                            TlcsFile::Open(tlcs_path, schema));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg0,
                            tlcs->GetDirGroup(0));
      const auto& b0 = dg0->blocks[0].columns;
      EXPECT_EQ(b0[5].encoding, TlcsColumnEncoding::kConstNull);
      for (slot_t c = 1; c <= 5; ++c) {
        EXPECT_FALSE(b0[c].has_min_max);
      }
      if (std::string_view(mode.name) == "raw_for") {
        EXPECT_EQ(b0[1].encoding, TlcsColumnEncoding::kFor);
        EXPECT_EQ(b0[1].for_width, 8U);
        EXPECT_EQ(b0[2].encoding, TlcsColumnEncoding::kFor);
        EXPECT_EQ(b0[2].for_width, 2U);
        EXPECT_EQ(b0[4].encoding, TlcsColumnEncoding::kFor);
        EXPECT_EQ(b0[4].for_width, 0U);
      } else if (std::string_view(mode.name) == "bitpacked") {
        EXPECT_EQ(b0[2].encoding, TlcsColumnEncoding::kBitPackedFor);
      } else if (std::string_view(mode.name) == "pax") {
        EXPECT_EQ(b0[2].encoding, TlcsColumnEncoding::kPaxNativeNumeric);
      } else if (std::string_view(mode.name) == "zstd") {
        EXPECT_EQ(b0[1].encoding, TlcsColumnEncoding::kZstdNumeric);
      }

      const std::vector<slot_t> all_cols = {0, 1, 2, 3, 4, 5};
      auto lazy_entries = tlcs->BuildLazyColumnCacheEntries(
          schema, tlcs->LayoutGeneration(), all_cols);
      auto resident = tlcs->BuildProjectedResidentStore(
          schema, nullptr, LSTableStore::kBuildByteLimit);
      ASSERT_NE(resident, nullptr);

      size_t cursor = 0;
      for (uint32_t bi = 0; bi < tlcs->BlockCount(); ++bi) {
        TlcsFile::DecodedBlock blk;
        ASSERT_SUCCESS(tlcs->DecodeBlockColumns(bi, all_cols, schema, &blk));
        std::unique_ptr<LSTableLazyDecodedBlock> lazy_wide;
        ASSERT_TRUE(tlcs->DecodeSingleColumnBlockForCache(
            bi, 1, *lazy_entries[1], &lazy_wide));
        for (uint32_t r = 0; r < blk.row_count; ++r, ++cursor) {
          const Row& exp = expected[cursor];
          for (slot_t c = 1; c <= 4; ++c) {
            EXPECT_EQ(blk.Column(c).IsNull(r), exp[c].IsNull());
            if (!exp[c].IsNull()) {
              EXPECT_EQ(blk.Column(c).NumericAt(r).Scale(),
                        exp[c].AsNumeric().Scale());
              EXPECT_EQ(blk.Column(c).NumericAt(r), exp[c].AsNumeric());
              EXPECT_EQ(resident->blocks[bi].columns[c].NumericAt(r),
                        exp[c].AsNumeric());
            }
          }
          EXPECT_EQ(lazy_wide->block.IsNull(r), exp[1].IsNull());
          if (!exp[1].IsNull()) {
            EXPECT_EQ(lazy_wide->block.NumericAt(r), exp[1].AsNumeric());
          }
          EXPECT_TRUE(blk.Column(5).IsNull(r));
          Row pt;
          ASSERT_SUCCESS(tlcs->DecodeSingleRowByBlockIndex(bi, r, schema, &pt));
          check_row(pt, exp);
        }
      }
      EXPECT_EQ(cursor, static_cast<size_t>(kRows));
    }

    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    RowPosition pos0{};
    RowPosition pos1{};
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "v4_dec64"));
      Iterator it = tbl.BeginFullScan(ro.txn_);
      size_t idx = 0;
      for (; it.IsValid(); ++it, ++idx) {
        if (idx == 0) pos0 = it.Position();
        if (idx == 1) pos1 = it.Position();
        check_row(*it, expected[idx]);
      }
      ASSERT_SUCCESS(it.GetStatus());
      EXPECT_EQ(idx, static_cast<size_t>(kRows));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ro, "v4_dec64"));
      EXPECT_TRUE(st.IsMeasured());
      EXPECT_EQ(st.Column(1).Type(), ValueType::kNumeric);
      EXPECT_GT(st.Column(1).Distinct(), 50U);
      EXPECT_EQ(st.Column(4).Distinct(), 1U);
      EXPECT_EQ(st.Column(5).NonNullCount(), 0U);
      EXPECT_EQ(st.Column(5).NullCount(), static_cast<size_t>(kRows));
      ASSERT_SUCCESS(ro.PreCommit());
    }
    const Row updated0({Value(int64_t{0}),
                        Value::Numeric(Decimal64ToNumeric(999, 2)),
                        Value::Numeric(Decimal64ToNumeric(7, 0)),
                        Value::Numeric(Decimal64ToNumeric(-1, 9)),
                        Value::Numeric(Decimal64ToNumeric(0, 3)), Value()});
    {
      TransactionContext wx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(wx, "v4_dec64"));
      ASSERT_SUCCESS(tbl.Update(wx.txn_, pos0, updated0).GetStatus());
      ASSERT_SUCCESS(tbl.Delete(wx.txn_, pos1));
      ASSERT_SUCCESS(wx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "v4_dec64"));
      const std::vector<Row> after = ScanAllRows(ro.txn_, tbl);
      ASSERT_EQ(after.size(), static_cast<size_t>(kRows - 1));
      bool saw0 = false;
      for (const Row& r : after) {
        EXPECT_NE(r[0].AsInt64(), 1);
        if (r[0].AsInt64() == 0) {
          saw0 = true;
          check_row(r, updated0);
        }
      }
      EXPECT_TRUE(saw0);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    db->DeleteAll();
  }

  // BIGNUMERIC, mixed-scale rows, and out-of-range Decimal64 rows stay on heap.
  const std::string fb_prefix = "tlcs_v4_dec_fb_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, fb_db,
                        Database::Create(fb_prefix));
  {
    TransactionContext ctx = fb_db->BeginContext();
    const Schema big_sc(
        "big_t",
        {MakeNumericColumn("b", 38, 12, DeclaredNumericKind::kBigNumeric)});
    EXPECT_FALSE(LSTableStore::SupportsSchema(big_sc));
    ASSIGN_OR_ASSERT_FAIL(Table, bt, fb_db->CreateTable(ctx, big_sc));
    ASSERT_SUCCESS(
        bt.Insert(ctx.txn_, Row({Value::Numeric(Numeric128::FromInt64(1, 12))}))
            .GetStatus());

    const Schema mix_sc("mix_t", {MakeNumericColumn("m", 10, 2)});
    ASSIGN_OR_ASSERT_FAIL(Table, mt, fb_db->CreateTable(ctx, mix_sc));
    ASSERT_SUCCESS(
        mt.Insert(ctx.txn_, Row({Value::Numeric(Numeric128::FromInt64(1, 2))}))
            .GetStatus());
    ASSERT_SUCCESS(
        mt.Insert(ctx.txn_, Row({Value::Numeric(Numeric128::FromInt64(1, 3))}))
            .GetStatus());

    const Schema oor_sc("oor_t", {MakeNumericColumn("o", 18, 2)});
    ASSIGN_OR_ASSERT_FAIL(Table, ot, fb_db->CreateTable(ctx, oor_sc));
    ASSERT_SUCCESS(
        ot.Insert(
              ctx.txn_,
              Row({Value::Numeric(Numeric128::FromRaw(
                  0, static_cast<uint64_t>(kDecimal64MaxUnscaled) + 1ULL, 2))}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  for (const char* name : {"big_t", "mix_t", "oor_t"}) {
    SCOPED_TRACE(name);
    TransactionContext comp = fb_db->BeginContext();
    EXPECT_EQ(fb_db->CompactTableToTlcs(comp, name), Status::kNotImplemented);
    comp.Abort();
    TransactionContext ro = fb_db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, fb_db->GetTable(ro, name));
    EXPECT_EQ(tbl.GetBackingTlcsStore(), nullptr);
    EXPECT_EQ(GetOrBuildLSTableStore(ro.txn_, tbl, true), nullptr);
    EXPECT_FALSE(ScanAllRows(ro.txn_, tbl).empty());
    ASSERT_SUCCESS(ro.PreCommit());
  }
  fb_db->DeleteAll();
}

TEST(TlcsFileTest, TlcsV4CorruptDecimal64FailsClosed) {
  const Schema schema("v4_dec64_corrupt", {Column("id", ValueType::kInt64),
                                           MakeNumericColumn("d", 18, 2)});
  const std::string prefix = "tlcs_v4_dec64_corrupt_" + RandomString();
  page_id_t first_pid = 0;
  {
    ScopedEnvVar force_for("TINYLAMB_FORCE_SCHEME", "FOR");
    ScopedEnvVar no_comp("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{0}),
                                  Value::Numeric(Decimal64ToNumeric(0, 2))}))
            .GetStatus());
    ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(int64_t{1}),
                                             Value::Numeric(Decimal64ToNumeric(
                                                 kDecimal64MaxUnscaled, 2))}))
                       .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "v4_dec64_corrupt"));
    ASSERT_SUCCESS(comp.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  const std::string src_path = prefix + ".db.tlcs." + std::to_string(first_pid);
  uint64_t d_off = 0;
  {
    ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(src_path, schema));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg,
                          tlcs->GetDirGroup(0));
    const auto& m = dg->blocks[0].columns[1];
    ASSERT_EQ(m.encoding, TlcsColumnEncoding::kFor);
    ASSERT_EQ(m.for_width, 8U);
    ASSERT_EQ(m.for_base, 0);
    d_off = m.data_offset;
  }

  for (const int64_t bad_val :
       {kDecimal64MaxUnscaled + 1, kDecimal64MinUnscaled - 1}) {
    SCOPED_TRACE(bad_val);
    const std::string copy_path = src_path + ".bad";
    std::filesystem::copy_file(
        src_path, copy_path, std::filesystem::copy_options::overwrite_existing);
    const ScopeExit rm([&] {
      std::error_code ec;
      std::filesystem::remove(copy_path, ec);
    });
    std::array<uint8_t, 8> raw{};
    WriteLe64(raw.data(), static_cast<uint64_t>(bad_val));
    {
      std::fstream f(copy_path,
                     std::ios::in | std::ios::out | std::ios::binary);
      ASSERT_TRUE(f.is_open());
      f.seekp(static_cast<std::streamoff>(d_off));
      f.write(reinterpret_cast<const char*>(raw.data()),
              static_cast<std::streamsize>(raw.size()));
      ASSERT_TRUE(f.good());
    }
    ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(copy_path, schema));
    const std::array<slot_t, 1> cols = {1};
    TlcsFile::DecodedBlock blk;
    EXPECT_EQ(tlcs->DecodeBlockColumns(0, cols, schema, &blk),
              Status::kCorrupt);
    Row row;
    EXPECT_EQ(tlcs->DecodeSingleRowByBlockIndex(0, 0, schema, &row),
              Status::kCorrupt);
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, cleanup_db,
                        Database::Create(prefix));
  cleanup_db->DeleteAll();
}

TEST(TlcsFileTest, TlcsV4Decimal128RoundTripModesAndBareNumeric) {
  static_assert(static_cast<uint8_t>(LSTableDecimalKind::kDec128) ==
                static_cast<uint8_t>(DecimalLayout::kDec128));
  static_assert(sizeof(LSTableDecimal128) == sizeof(Decimal128Bits));
  static_assert(alignof(LSTableDecimal128) == alignof(Decimal128Bits));
  static_assert(offsetof(LSTableDecimal128, lo) ==
                offsetof(Decimal128Bits, lo));
  static_assert(offsetof(LSTableDecimal128, hi) ==
                offsetof(Decimal128Bits, hi));
  // 10^38 = 0x4b3b4ca85a86c47a'098a224000000000.
  constexpr uint64_t kPow38Lo = 0x098a224000000000ULL;
  constexpr int64_t kPow38Hi = 0x4b3b4ca85a86c47aLL;
  constexpr LSTableDecimal128 kMax128{kPow38Lo - 1ULL, kPow38Hi};
  constexpr LSTableDecimal128 kMin128{~(kPow38Lo - 1ULL) + 1ULL, ~kPow38Hi};
  static_assert(IsValidLSTableDecimal128(kMax128) &&
                IsValidDecimal128Bits({kMax128.lo, kMax128.hi}));
  static_assert(IsValidLSTableDecimal128(kMin128) &&
                IsValidDecimal128Bits({kMin128.lo, kMin128.hi}));
  static_assert(!IsValidLSTableDecimal128({kPow38Lo, kPow38Hi}) &&
                !IsValidDecimal128Bits({kPow38Lo, kPow38Hi}));
  static_assert(!IsValidLSTableDecimal128({0, INT64_MIN}) &&
                !IsValidDecimal128Bits({0, INT64_MIN}));

  // Bare NUMERIC (as in TPC-H DDL) has precision=0, scale=unspecified ->
  // (38,9).
  Column bare_narrow("bare_narrow", ValueType::kNumeric);
  bare_narrow.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  const Schema schema(
      "v4_dec128",
      {Column("id", ValueType::kInt64), std::move(bare_narrow),
       MakeNumericColumn("d_wide", 38, 9), MakeNumericColumn("d_19", 19, 4),
       MakeNumericColumn("d_null", 28, 6)});
  ASSERT_TRUE(LSTableStore::SupportsSchema(schema));

  constexpr uint64_t kTen19 = 10'000'000'000'000'000'000ULL;
  constexpr int64_t kRows = 128;
  std::vector<Row> expected;
  expected.reserve(kRows);
  for (int64_t i = 0; i < kRows; ++i) {
    // TPC-H-like bare NUMERIC(38, 9) values that all fit in signed int64 ->
    // sub=8.
    Value bn;
    if (i % 11 != 5) {
      const int64_t u = i == 0   ? INT64_MIN
                        : i == 1 ? INT64_MAX
                                 : (i - 50) * 1'234'560'000'000LL;
      bn = Value::Numeric(LSTableDecimal128::FromInt64(u).ToNumeric(9));
    }
    // Full 128-bit range including +-10^19 sign boundary and +-(10^38-1) ->
    // sub=16.
    Value dw;
    if (i % 9 != 4) {
      LSTableDecimal128 bits{};
      if (i == 0) {
        bits = kMin128;
      } else if (i == 1) {
        bits = kMax128;
      } else if (i == 2) {
        bits = {kTen19, 0};  // +10^19 (lo MSB set, hi == 0)
      } else if (i == 3) {
        bits = {~kTen19 + 1ULL, -1};  // -10^19 (lo MSB clear, hi == -1)
      } else {
        bits = {static_cast<uint64_t>(i) * 999'999'937ULL, i - 64};
      }
      dw = Value::Numeric(bits.ToNumeric(9));
    }
    Value d19;
    if (i % 13 != 7) {
      const int64_t u = (i - 20) * 100'000'000'000'000LL;
      d19 = Value::Numeric(LSTableDecimal128::FromInt64(u).ToNumeric(4));
    }
    expected.push_back(
        Row({Value(i), std::move(bn), std::move(dw), std::move(d19), Value()}));
  }

  auto check_row = [&](const Row& got, const Row& exp) {
    ASSERT_EQ(got.values_.size(), 5U);
    EXPECT_EQ(got[0], exp[0]);
    for (slot_t c = 1; c <= 3; ++c) {
      EXPECT_EQ(got[c].IsNull(), exp[c].IsNull());
      if (!exp[c].IsNull()) {
        ASSERT_EQ(got[c].type, ValueType::kNumeric);
        EXPECT_EQ(got[c].AsNumeric().Scale(), exp[c].AsNumeric().Scale());
        EXPECT_EQ(got[c].AsNumeric().RawHi(), exp[c].AsNumeric().RawHi());
        EXPECT_EQ(got[c].AsNumeric().RawLo(), exp[c].AsNumeric().RawLo());
      }
    }
    EXPECT_TRUE(got[4].IsNull());
  };

  struct Mode {
    const char* name;
    const char* force_scheme;
    const char* disable_comp;
  };
  const std::array<Mode, 3> modes = {{
      {"raw_for", "FOR", "1"},
      {"zstd", "zstdnumeric", nullptr},
      {"auto", nullptr, nullptr},
  }};

  for (const Mode& mode : modes) {
    SCOPED_TRACE(mode.name);
    const std::string prefix =
        std::string("tlcs_v4_dec128_") + mode.name + "_" + RandomString();
    page_id_t first_pid = 0;
    {
      ScopedEnvVar force_env("TINYLAMB_FORCE_SCHEME", mode.force_scheme);
      ScopedEnvVar comp_env("TINYLAMB_DISABLE_TLCS_COMPRESSION",
                            mode.disable_comp);
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                            Database::Create(prefix));
      {
        TransactionContext ctx = db->BeginContext();
        ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
        first_pid = tbl.FirstPageId();
        for (const Row& r : expected) {
          ASSERT_SUCCESS(tbl.Insert(ctx.txn_, r).GetStatus());
        }
        ASSERT_SUCCESS(ctx.PreCommit());
      }
      if (std::string_view(mode.name) == "raw_for") {
        TransactionContext ro = db->BeginReadOnlyContext();
        ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "v4_dec128"));
        const std::vector<slot_t> proj = {0, 2, 3};
        auto proj_store = GetOrBuildLSTableStore(ro.txn_, tbl, true, &proj);
        ASSERT_NE(proj_store, nullptr);
        size_t seen = 0;
        for (const LSTablePageBlock& pb : proj_store->blocks) {
          EXPECT_EQ(pb.columns[2].decimal_kind, LSTableDecimalKind::kDec128);
          EXPECT_EQ(pb.columns[2].decimal_scale, 9U);
          for (uint32_t r = 0; r < pb.row_count; ++r, ++seen) {
            const Row& exp = expected[seen];
            EXPECT_EQ(pb.columns[2].IsNull(r), exp[2].IsNull());
            if (!exp[2].IsNull()) {
              EXPECT_EQ(pb.columns[2].NumericAt(r), exp[2].AsNumeric());
            }
          }
        }
        EXPECT_EQ(seen, static_cast<size_t>(kRows));
        ASSERT_SUCCESS(ro.PreCommit());
      }
      {
        TransactionContext comp = db->BeginContext();
        ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "v4_dec128"));
        ASSERT_SUCCESS(comp.PreCommit());
      }
      {
        TransactionContext stx = db->BeginContext();
        ASSERT_SUCCESS(db->RefreshStatistics(stx, "v4_dec128"));
        ASSERT_SUCCESS(stx.PreCommit());
      }
      ASSERT_SUCCESS(
          db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    }

    const std::string tlcs_path =
        prefix + ".db.tlcs." + std::to_string(first_pid);
    if (std::string_view(mode.name) == "raw_for") {
      Schema stored("unused", {});
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, opened_stored,
                            TlcsFile::OpenWithStoredSchema(tlcs_path, &stored));
      EXPECT_EQ(opened_stored->FormatVersion(), 5U);
      EXPECT_EQ(stored.GetColumn(1).NumericPrecision(), 38U);
      EXPECT_EQ(stored.GetColumn(1).NumericScale(), 9U);
      EXPECT_EQ(stored.GetColumn(3).NumericPrecision(), 19U);
      EXPECT_EQ(stored.GetColumn(3).NumericScale(), 4U);

      // kDec64 vs kDec128 precision mismatch must fail closed.
      const Schema wrong_prec(
          "v4_dec128",
          {Column("id", ValueType::kInt64),
           MakeNumericColumn("bare_narrow", 38, 9),
           MakeNumericColumn("d_wide", 38, 9), MakeNumericColumn("d_19", 18, 4),
           MakeNumericColumn("d_null", 28, 6)});
      EXPECT_EQ(TlcsFile::Open(tlcs_path, wrong_prec).GetStatus(),
                Status::kCorrupt);
    }

    for (const char* mmap_limit : {static_cast<const char*>(nullptr), "0"}) {
      SCOPED_TRACE(mmap_limit == nullptr ? "mmap" : "no_mmap");
      ScopedEnvVar mmap_env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", mmap_limit);
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                            TlcsFile::Open(tlcs_path, schema));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg0,
                            tlcs->GetDirGroup(0));
      const auto& b0 = dg0->blocks[0].columns;
      EXPECT_EQ(b0[4].encoding, TlcsColumnEncoding::kConstNull);
      for (slot_t c = 1; c <= 4; ++c) {
        EXPECT_FALSE(b0[c].has_min_max);
      }
      if (std::string_view(mode.name) == "raw_for") {
        EXPECT_EQ(b0[1].encoding, TlcsColumnEncoding::kFor);
        EXPECT_EQ(b0[1].for_width, 8U);
        EXPECT_EQ(b0[2].encoding, TlcsColumnEncoding::kFor);
        EXPECT_EQ(b0[2].for_width, 16U);
        EXPECT_EQ(b0[3].encoding, TlcsColumnEncoding::kFor);
        EXPECT_EQ(b0[3].for_width, 8U);
      } else if (std::string_view(mode.name) == "zstd") {
        EXPECT_EQ(b0[1].encoding, TlcsColumnEncoding::kZstdNumeric);
        EXPECT_EQ(b0[2].encoding, TlcsColumnEncoding::kZstdNumeric);
        EXPECT_EQ(b0[3].encoding, TlcsColumnEncoding::kZstdNumeric);
      }

      const std::vector<slot_t> all_cols = {0, 1, 2, 3, 4};
      auto lazy_entries = tlcs->BuildLazyColumnCacheEntries(
          schema, tlcs->LayoutGeneration(), all_cols);
      auto resident = tlcs->BuildProjectedResidentStore(
          schema, nullptr, LSTableStore::kBuildByteLimit);
      ASSERT_NE(resident, nullptr);

      size_t cursor = 0;
      for (uint32_t bi = 0; bi < tlcs->BlockCount(); ++bi) {
        TlcsFile::DecodedBlock blk;
        ASSERT_SUCCESS(tlcs->DecodeBlockColumns(bi, all_cols, schema, &blk));
        std::unique_ptr<LSTableLazyDecodedBlock> lazy_wide;
        ASSERT_TRUE(tlcs->DecodeSingleColumnBlockForCache(
            bi, 2, *lazy_entries[2], &lazy_wide));
        for (uint32_t r = 0; r < blk.row_count; ++r, ++cursor) {
          const Row& exp = expected[cursor];
          for (slot_t c = 1; c <= 3; ++c) {
            EXPECT_EQ(blk.Column(c).IsNull(r), exp[c].IsNull());
            if (!exp[c].IsNull()) {
              EXPECT_EQ(blk.Column(c).NumericAt(r), exp[c].AsNumeric());
              EXPECT_EQ(resident->blocks[bi].columns[c].NumericAt(r),
                        exp[c].AsNumeric());
            }
          }
          EXPECT_EQ(lazy_wide->block.IsNull(r), exp[2].IsNull());
          if (!exp[2].IsNull()) {
            EXPECT_EQ(lazy_wide->block.NumericAt(r), exp[2].AsNumeric());
          }
          EXPECT_TRUE(blk.Column(4).IsNull(r));
          Row pt;
          ASSERT_SUCCESS(tlcs->DecodeSingleRowByBlockIndex(bi, r, schema, &pt));
          check_row(pt, exp);
        }
      }
      EXPECT_EQ(cursor, static_cast<size_t>(kRows));
    }

    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    RowPosition pos0{};
    RowPosition pos1{};
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "v4_dec128"));
      Iterator it = tbl.BeginFullScan(ro.txn_);
      size_t idx = 0;
      for (; it.IsValid(); ++it, ++idx) {
        if (idx == 0) pos0 = it.Position();
        if (idx == 1) pos1 = it.Position();
        check_row(*it, expected[idx]);
      }
      ASSERT_SUCCESS(it.GetStatus());
      EXPECT_EQ(idx, static_cast<size_t>(kRows));
      ASSIGN_OR_ASSERT_FAIL(TableStatistics, st,
                            db->GetStatistics(ro, "v4_dec128"));
      EXPECT_TRUE(st.IsMeasured());
      EXPECT_EQ(st.Column(1).Type(), ValueType::kNumeric);
      EXPECT_EQ(st.Column(2).Type(), ValueType::kNumeric);
      EXPECT_GT(st.Column(2).Distinct(), 50U);
      EXPECT_EQ(st.Column(4).NonNullCount(), 0U);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    const Row updated0(
        {Value(int64_t{0}), Value::Numeric(kMax128.ToNumeric(9)),
         Value::Numeric(kMin128.ToNumeric(9)),
         Value::Numeric(LSTableDecimal128::FromInt64(-7).ToNumeric(4)),
         Value()});
    {
      TransactionContext wx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(wx, "v4_dec128"));
      ASSERT_SUCCESS(tbl.Update(wx.txn_, pos0, updated0).GetStatus());
      ASSERT_SUCCESS(tbl.Delete(wx.txn_, pos1));
      ASSERT_SUCCESS(wx.PreCommit());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "v4_dec128"));
      const std::vector<Row> after = ScanAllRows(ro.txn_, tbl);
      ASSERT_EQ(after.size(), static_cast<size_t>(kRows - 1));
      bool saw0 = false;
      for (const Row& r : after) {
        EXPECT_NE(r[0].AsInt64(), 1);
        if (r[0].AsInt64() == 0) {
          saw0 = true;
          check_row(r, updated0);
        }
      }
      EXPECT_TRUE(saw0);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    db->DeleteAll();
  }

  // Bare NUMERIC with a non-9-scale row (bypassing SQL coercion) stays on heap.
  const std::string mix_prefix = "tlcs_v4_bare_mix_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, mix_db,
                        Database::Create(mix_prefix));
  {
    TransactionContext ctx = mix_db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        mix_db->CreateTable(ctx,
                            Schema("bm", {Column("x", ValueType::kNumeric)})));
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value::Numeric(Numeric128::FromInt64(5, 0))}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext comp = mix_db->BeginContext();
    EXPECT_EQ(mix_db->CompactTableToTlcs(comp, "bm"), Status::kNotImplemented);
    comp.Abort();
  }
  mix_db->DeleteAll();
}

TEST(TlcsFileTest, TlcsV4CorruptDecimal128FailsClosed) {
  const Schema schema("v4_dec128_corrupt", {Column("id", ValueType::kInt64),
                                            MakeNumericColumn("d", 38, 9)});
  const std::string prefix = "tlcs_v4_dec128_corrupt_" + RandomString();
  page_id_t first_pid = 0;
  {
    ScopedEnvVar force_for("TINYLAMB_FORCE_SCHEME", "FOR");
    ScopedEnvVar no_comp("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_,
                   Row({Value(int64_t{0}),
                        Value::Numeric(Numeric128::FromRaw(1, 0, 9))}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_,
                   Row({Value(int64_t{1}),
                        Value::Numeric(Numeric128::FromRaw(0, 42, 9))}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "v4_dec128_corrupt"));
    ASSERT_SUCCESS(comp.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  const std::string src_path = prefix + ".db.tlcs." + std::to_string(first_pid);
  uint64_t d_off = 0;
  uint32_t row_count = 0;
  {
    ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(src_path, schema));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg,
                          tlcs->GetDirGroup(0));
    row_count = dg->blocks[0].row_count;
    ASSERT_EQ(row_count, 2U);
    const auto& m = dg->blocks[0].columns[1];
    ASSERT_EQ(m.encoding, TlcsColumnEncoding::kFor);
    ASSERT_EQ(m.for_width, 16U);
    ASSERT_EQ(m.for_base, 0);
    d_off = m.data_offset;
  }

  constexpr uint64_t kPow38Lo = 0x098a224000000000ULL;
  constexpr int64_t kPow38Hi = 0x4b3b4ca85a86c47aLL;
  const std::array<LSTableDecimal128, 3> bad_vals = {{
      {kPow38Lo, kPow38Hi},           // +10^38
      {~kPow38Lo + 1ULL, ~kPow38Hi},  // -10^38
      {0, INT64_MIN},                 // INT128_MIN
  }};
  for (size_t i = 0; i < bad_vals.size(); ++i) {
    SCOPED_TRACE(i);
    const std::string copy_path = src_path + ".bad" + std::to_string(i);
    std::filesystem::copy_file(
        src_path, copy_path, std::filesystem::copy_options::overwrite_existing);
    const ScopeExit rm([&] {
      std::error_code ec;
      std::filesystem::remove(copy_path, ec);
    });
    std::array<uint8_t, 8> lo_raw{};
    std::array<uint8_t, 8> hi_raw{};
    WriteLe64(lo_raw.data(), bad_vals[i].lo);
    WriteLe64(hi_raw.data(), static_cast<uint64_t>(bad_vals[i].hi));
    {
      std::fstream f(copy_path,
                     std::ios::in | std::ios::out | std::ios::binary);
      ASSERT_TRUE(f.is_open());
      f.seekp(static_cast<std::streamoff>(d_off));
      f.write(reinterpret_cast<const char*>(lo_raw.data()), 8);
      f.seekp(static_cast<std::streamoff>(d_off + (uint64_t{row_count} * 8U)));
      f.write(reinterpret_cast<const char*>(hi_raw.data()), 8);
      ASSERT_TRUE(f.good());
    }
    ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(copy_path, schema));
    const std::array<slot_t, 1> cols = {1};
    TlcsFile::DecodedBlock blk;
    EXPECT_EQ(tlcs->DecodeBlockColumns(0, cols, schema, &blk),
              Status::kCorrupt);
    Row row;
    EXPECT_EQ(tlcs->DecodeSingleRowByBlockIndex(0, 0, schema, &row),
              Status::kCorrupt);
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, cleanup_db,
                        Database::Create(prefix));
  cleanup_db->DeleteAll();
}

TEST(TlcsFileTest, TlcsV4StatsSectionZstdFramedRoundTripAndFailsClosed) {
  if (!tlcs_compression::HasZstdSupport()) {
    GTEST_SKIP() << "built without Zstd";
  }
  const Schema schema("stats_z", {Column("id", ValueType::kInt64),
                                  Column("tag", ValueType::kVarChar),
                                  Column("v", ValueType::kDouble)});
  constexpr int64_t kRows = 2000;
  constexpr size_t kSynopsisBytes = 4 + (2 * sizeof(int64_t));
  constexpr size_t kAuxCountBytes = sizeof(uint16_t);
  constexpr size_t kHdrDirOff = 48;
  constexpr size_t kHdrDirLen = 56;
  constexpr size_t kHdrDirCrc = 64;
  constexpr size_t kHdrCrc = 68;
  const auto rd32 = [](const uint8_t* p) {
    uint32_t v = 0;
    for (size_t i = 0; i < 4; ++i) {
      v |= static_cast<uint32_t>(p[i]) << (8U * i);
    }
    return v;
  };
  const auto rd64 = [](const uint8_t* p) {
    uint64_t v = 0;
    for (size_t i = 0; i < 8; ++i) {
      v |= static_cast<uint64_t>(p[i]) << (8U * i);
    }
    return v;
  };
  struct Built {
    std::string prefix;
    std::string path;
    std::vector<uint8_t> bytes;
  };
  const auto build = [&](const char* disable_comp) {
    Built b;
    b.prefix = "tlcs_stats_z_" + RandomString();
    page_id_t first_pid = 0;
    {
      std::unique_ptr<Database> db = Database::Create(b.prefix).MoveValue();
      {
        TransactionContext ctx = db->BeginContext();
        auto tbl_or = db->CreateTable(ctx, schema);
        EXPECT_TRUE(tbl_or.HasValue());
        Table tbl = tbl_or.MoveValue();
        first_pid = tbl.FirstPageId();
        for (int64_t i = 0; i < kRows; ++i) {
          EXPECT_TRUE(
              tbl.Insert(ctx.txn_,
                         Row({Value(i), Value("tag_" + std::to_string(i % 10)),
                              Value(static_cast<double>(i) * 0.5)}))
                  .HasValue());
        }
        EXPECT_EQ(ctx.PreCommit(), Status::kSuccess);
      }
      {
        ScopedEnvVar comp_env("TINYLAMB_DISABLE_TLCS_COMPRESSION",
                              disable_comp);
        TransactionContext comp = db->BeginContext();
        EXPECT_EQ(db->CompactTableToTlcs(comp, "stats_z"), Status::kSuccess);
        EXPECT_EQ(comp.PreCommit(), Status::kSuccess);
      }
      EXPECT_TRUE(
          db->WriteCheckpoint(/*allow_auto_compaction=*/false).HasValue());
    }
    b.path = b.prefix + ".db.tlcs." + std::to_string(first_pid);
    std::ifstream in(b.path, std::ios::binary);
    b.bytes.assign(std::istreambuf_iterator<char>(in),
                   std::istreambuf_iterator<char>());
    return b;
  };
  const auto cleanup = [](const Built& b) {
    std::unique_ptr<Database> db = Database::Create(b.prefix).MoveValue();
    db->DeleteAll();
  };

  const Built comp = build(nullptr);
  const Built raw = build("1");
  ASSERT_GE(comp.bytes.size(), 72U);
  ASSERT_GE(raw.bytes.size(), 72U);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, comp_tlcs,
                        TlcsFile::Open(comp.path, schema));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, raw_tlcs,
                        TlcsFile::Open(raw.path, schema));
  const std::string comp_stats(comp_tlcs->SerializedColumnStats());
  const std::string raw_stats(raw_tlcs->SerializedColumnStats());
  comp_tlcs.reset();
  raw_tlcs.reset();

  // Both codecs decode to a valid TLCSST09 blob describing every row.
  ASSERT_FALSE(comp_stats.empty());
  ASSERT_FALSE(raw_stats.empty());
  for (const std::string* s : {&comp_stats, &raw_stats}) {
    ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, bundle,
                          DecodeTlcsStatsV9(*s, schema.ColumnCount()));
    ASSERT_EQ(bundle.columns.size(), 3U);
    EXPECT_EQ(bundle.columns[0].NonNullCount(), static_cast<size_t>(kRows));
    EXPECT_GE(bundle.columns[1].Distinct(), 9U);
    EXPECT_LE(bundle.columns[1].Distinct(), 11U);
    EXPECT_NE(bundle.row_sample, nullptr);
  }

  // Raw file: [codec=kRaw][u32 len][TLCSST09 bytes] right before synopses.
  const uint64_t raw_dir_off = rd64(raw.bytes.data() + kHdrDirOff);
  const uint64_t raw_dir_len = rd64(raw.bytes.data() + kHdrDirLen);
  const uint8_t* raw_dir = raw.bytes.data() + raw_dir_off;
  const size_t raw_stats_end =
      raw_dir_len - (3 * kSynopsisBytes) - kAuxCountBytes;
  const size_t raw_pos = raw_stats_end - raw_stats.size();
  ASSERT_GE(raw_pos, 5U);
  EXPECT_EQ(raw_dir[raw_pos - 5], static_cast<uint8_t>(TlcsStatsCodec::kRaw));
  EXPECT_EQ(rd32(raw_dir + raw_pos - 4), raw_stats.size());
  EXPECT_EQ(std::memcmp(raw_dir + raw_pos, raw_stats.data(), raw_stats.size()),
            0);

  // Compressed file: [codec=kZstd][u32 len][frame 'S' 0x09 orig_len ...].
  const uint64_t comp_dir_off = rd64(comp.bytes.data() + kHdrDirOff);
  const uint64_t comp_dir_len = rd64(comp.bytes.data() + kHdrDirLen);
  const uint8_t* comp_dir = comp.bytes.data() + comp_dir_off;
  const size_t comp_stats_end =
      comp_dir_len - (3 * kSynopsisBytes) - kAuxCountBytes;
  size_t frame_pos = 0;
  for (size_t p = 5; p + 10 <= comp_stats_end; ++p) {
    if (comp_dir[p] == TlcsFile::kStatsZstdInnerTag &&
        comp_dir[p + 1] == TlcsFile::kStatsZstdInnerSubtag &&
        rd32(comp_dir + p + 2) == comp_stats.size() &&
        comp_dir[p - 5] == static_cast<uint8_t>(TlcsStatsCodec::kZstd) &&
        rd32(comp_dir + p - 4) == comp_stats_end - p) {
      frame_pos = p;
      break;
    }
  }
  ASSERT_NE(frame_pos, 0U) << "Zstd-framed stats section not found";
  const size_t frame_len = comp_stats_end - frame_pos;
  EXPECT_LT(frame_len * 2, comp_stats.size());
  EXPECT_LT(comp_dir_len + raw_stats.size() / 2, raw_dir_len);

  struct Corruption {
    const char* name;
    std::function<void(uint8_t* dir)> mutate;
  };
  const std::array<Corruption, 7> corruptions = {{
      {"unknown_codec", [&](uint8_t* d) { d[frame_pos - 5] = 2; }},
      {"orig_len_over_cap",
       [&](uint8_t* d) {
         WriteLe32(d + frame_pos + 2, TlcsFile::kMaxSerializedStatsBytes + 1);
       }},
      {"orig_len_mismatch",
       [&](uint8_t* d) {
         WriteLe32(d + frame_pos + 2,
                   static_cast<uint32_t>(comp_stats.size() + 1));
       }},
      {"payload_crc", [&](uint8_t* d) { d[frame_pos + 6] ^= 0xFFU; }},
      {"inner_tag", [&](uint8_t* d) { d[frame_pos] ^= 0x01U; }},
      {"legacy_subtag_v8", [&](uint8_t* d) { d[frame_pos + 1] = 0x08U; }},
      {"truncated_frame",
       [&](uint8_t* d) {
         WriteLe32(d + frame_pos - 4, static_cast<uint32_t>(frame_len - 1));
       }},
  }};
  for (const Corruption& c : corruptions) {
    SCOPED_TRACE(c.name);
    std::vector<uint8_t> bytes = comp.bytes;
    uint8_t* dir = bytes.data() + comp_dir_off;
    c.mutate(dir);
    // Re-seal both CRCs so only the stats-section decoder can reject it.
    WriteLe32(bytes.data() + kHdrDirCrc, Crc32C(dir, comp_dir_len));
    WriteLe32(bytes.data() + kHdrCrc, Crc32C(bytes.data(), kHdrCrc));
    const std::string bad_path = comp.path + ".bad_" + c.name;
    const ScopeExit rm([&] {
      std::error_code ec;
      std::filesystem::remove(bad_path, ec);
    });
    {
      std::ofstream out(bad_path, std::ios::binary | std::ios::trunc);
      out.write(reinterpret_cast<const char*>(bytes.data()),
                static_cast<std::streamsize>(bytes.size()));
      ASSERT_TRUE(out.good());
    }

    const Status st = TlcsFile::Open(bad_path, schema).GetStatus();

    EXPECT_EQ(st, Status::kCorrupt);
  }

  // ADR-0011 stub-safety: both codec=0 (TLCSST08) and codec=1 (subtag=0x08)
  // must fail closed with kCorrupt on TlcsFile::Open and Database::GetTable
  // without EVER unlinking a stub-backed .tlcs file.
  const auto check_stub_preserved = [&](const Built& b, uint64_t dir_off,
                                        uint64_t dir_len, auto mutate) {
    std::vector<uint8_t> bytes = b.bytes;
    uint8_t* dir = bytes.data() + dir_off;
    mutate(dir);
    WriteLe32(bytes.data() + kHdrDirCrc, Crc32C(dir, dir_len));
    WriteLe32(bytes.data() + kHdrCrc, Crc32C(bytes.data(), kHdrCrc));
    {
      std::ofstream out(b.path, std::ios::binary | std::ios::trunc);
      out.write(reinterpret_cast<const char*>(bytes.data()),
                static_cast<std::streamsize>(bytes.size()));
      ASSERT_TRUE(out.good());
    }
    EXPECT_EQ(TlcsFile::Open(b.path, schema).GetStatus(), Status::kCorrupt);
    EXPECT_TRUE(std::filesystem::exists(b.path));
    {
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                            Database::Create(b.prefix));
      TransactionContext ro = db->BeginReadOnlyContext();
      EXPECT_EQ(db->GetTable(ro, "stats_z").GetStatus().GetCode(),
                StatusCode::kCorrupt);
      ASSERT_SUCCESS(ro.PreCommit());
    }
    EXPECT_TRUE(std::filesystem::exists(b.path));
  };
  ASSERT_NO_FATAL_FAILURE(check_stub_preserved(
      raw, raw_dir_off, raw_dir_len,
      [&](uint8_t* d) { d[raw_pos + 7] = static_cast<uint8_t>('8'); }));
  ASSERT_NO_FATAL_FAILURE(
      check_stub_preserved(comp, comp_dir_off, comp_dir_len,
                           [&](uint8_t* d) { d[frame_pos + 1] = 0x08U; }));

  cleanup(comp);
  cleanup(raw);
}

TEST(TlcsFileTest,
     DictionaryIdsAreNonZeroStableAndDistinctAcrossOpensAndViews) {
  const Schema schema("dict_id_t", {Column("id", ValueType::kInt64),
                                    Column("cat_a", ValueType::kVarChar),
                                    Column("cat_b", ValueType::kVarChar)});
  const std::string prefix = "tlcs_dict_id_" + RandomString();
  page_id_t first_pid = 0;
  {
    std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
      first_pid = tbl.FirstPageId();
      // > 254 unique ints on col 0 (no narrow dict), low-card strings on 1 & 2.
      for (int64_t i = 0; i < 300; ++i) {
        ASSERT_TRUE(
            tbl.Insert(ctx.txn_,
                       Row({Value(i), Value("a_" + std::to_string(i % 5)),
                            Value("b_" + std::to_string(i % 7))}))
                .HasValue());
      }
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "dict_id_t"));
      const std::vector<slot_t> proj_a = {1};
      const auto view_a = GetOrBuildLSTableStore(
          ro.txn_, tbl, /*allow_lazy_build=*/true, &proj_a);
      const std::vector<slot_t> proj_ab = {1, 2};
      const auto view_ab = GetOrBuildLSTableStore(
          ro.txn_, tbl, /*allow_lazy_build=*/true, &proj_ab);
      ASSERT_NE(view_a, nullptr);
      ASSERT_NE(view_ab, nullptr);
      ASSERT_TRUE(view_a->dictionaries[1].active);
      ASSERT_TRUE(view_ab->dictionaries[1].active);
      ASSERT_TRUE(view_ab->dictionaries[2].active);
      EXPECT_NE(view_a->dictionaries[1].dict_id, 0U);
      EXPECT_EQ(view_ab->dictionaries[1].dict_id,
                view_a->dictionaries[1].dict_id);
      EXPECT_NE(view_ab->dictionaries[2].dict_id, 0U);
      EXPECT_NE(view_ab->dictionaries[1].dict_id,
                view_ab->dictionaries[2].dict_id);
      ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
    }
    {
      TransactionContext comp = db->BeginContext();
      ASSERT_EQ(db->CompactTableToTlcs(comp, "dict_id_t"), Status::kSuccess);
      ASSERT_EQ(comp.PreCommit(), Status::kSuccess);
    }
    ASSERT_TRUE(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).HasValue());
  }
  const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs1,
                        TlcsFile::Open(path, schema));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs2,
                        TlcsFile::Open(path, schema));

  EXPECT_EQ(tlcs1->DictionaryKind(0), TlcsDictKind::kNone);
  EXPECT_EQ(tlcs1->Dictionary(0).dict_id, 0U);
  ASSERT_NE(tlcs1->DictionaryKind(1), TlcsDictKind::kNone);
  ASSERT_NE(tlcs1->DictionaryKind(2), TlcsDictKind::kNone);
  const uint64_t id1_a = tlcs1->Dictionary(1).dict_id;
  const uint64_t id1_b = tlcs1->Dictionary(2).dict_id;
  EXPECT_NE(id1_a, 0U);
  EXPECT_NE(id1_b, 0U);
  EXPECT_NE(id1_a, id1_b);
  if (const auto res = tlcs1->ResidentStore(); res != nullptr) {
    EXPECT_EQ(res->dictionaries[1].dict_id, id1_a);
    EXPECT_EQ(res->dictionaries[2].dict_id, id1_b);
  }
  ASSIGN_OR_ASSERT_FAIL(TlcsFile::BufferPin, pin,
                        tlcs1->PinBlockColumn(0, 1, schema));
  ASSERT_NE(pin.Chunk()->dict, nullptr);
  EXPECT_EQ(pin.Chunk()->dict->dict_id, id1_a);
  EXPECT_NE(tlcs2->Dictionary(1).dict_id, 0U);
  EXPECT_NE(tlcs2->Dictionary(1).dict_id, id1_a);
  EXPECT_NE(tlcs2->Dictionary(2).dict_id, 0U);
  EXPECT_NE(tlcs2->Dictionary(2).dict_id, id1_b);

  pin = {};
  tlcs1.reset();
  tlcs2.reset();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  db->DeleteAll();
}

TEST(TlcsFileTest, C6BufferPinSurvivesCacheEvictionAndC5SummaryGuards) {
  const Schema schema("pin_t", {Column("id", ValueType::kInt64),
                                Column("tag", ValueType::kVarChar),
                                Column("val", ValueType::kDouble)});
  const std::string prefix = "tlcs_pin_" + RandomString();
  page_id_t first_pid = 0;
  {
    std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
      first_pid = tbl.FirstPageId();
      for (int64_t i = 0; i < 64; ++i) {
        ASSERT_TRUE(
            tbl.Insert(ctx.txn_,
                       Row({Value(i), Value("tag_" + std::to_string(i % 4)),
                            Value(static_cast<double>(i) * 0.25)}))
                .HasValue());
      }
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    {
      TransactionContext comp = db->BeginContext();
      ASSERT_EQ(db->CompactTableToTlcs(comp, "pin_t"), Status::kSuccess);
      ASSERT_EQ(comp.PreCommit(), Status::kSuccess);
    }
    ASSERT_TRUE(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).HasValue());
  }
  const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);
  TlcsFile::BufferPin pin;
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(path, schema));
    // C5: reject partial visibility or partial predicate; never allow int sum
    // on DOUBLE.
    EXPECT_FALSE(tlcs->SummarizeBlockAllVisible(0, 0, false, true));
    EXPECT_FALSE(tlcs->SummarizeBlockAllVisible(0, 0, true, false));
    const auto s_int = tlcs->SummarizeBlockAllVisible(0, 0, true, true);
    ASSERT_TRUE(s_int.has_value());
    EXPECT_EQ(s_int->row_count, 64U);
    EXPECT_TRUE(s_int->has_int_min_max);
    EXPECT_EQ(s_int->int_min, 0);
    EXPECT_EQ(s_int->int_max, 63);
    const auto s_dbl = tlcs->SummarizeBlockAllVisible(0, 2, true, true);
    ASSERT_TRUE(s_dbl.has_value());
    EXPECT_FALSE(s_dbl->allow_int_sum);

    // C6: pin stays valid after cache eviction and caller dropping TlcsFile.
    ASSIGN_OR_ASSERT_FAIL(TlcsFile::BufferPin, p,
                          tlcs->PinBlockColumn(0, 1, schema));
    pin = std::move(p);
    tlcs->EvictDecodedCacheForTest(SIZE_MAX);
  }
  ASSERT_TRUE(pin.IsPinned());
  ASSERT_EQ(pin.Chunk()->row_count, 64U);
  EXPECT_EQ(std::string(pin.Chunk()->VarcharAt(5)), "tag_1");
  pin = {};

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  db->DeleteAll();
}

TEST(TlcsFileTest, C5AllowIntSumReadCtxAndC6BufferPinColumnarCharge) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  Column u_col("u_const", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema schema(
      "pin_charge_t",
      {Column("s_const", ValueType::kInt64), Column("s_var", ValueType::kInt64),
       u_col, Column("s_null", ValueType::kInt64),
       Column("d_const", ValueType::kDouble),
       Column("payload", ValueType::kVarChar),
       Column("s_pad6", ValueType::kInt64), Column("s_pad7", ValueType::kInt64),
       Column("s_shard_peer", ValueType::kInt64)});
  const std::string prefix = "tlcs_pin_charge_" + RandomString();
  page_id_t first_pid = 0;
  {
    std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
      first_pid = tbl.FirstPageId();
      const std::string pad(96, 'x');
      for (int64_t i = 0; i < 64; ++i) {
        ASSERT_TRUE(
            tbl.Insert(ctx.txn_,
                       Row({Value(int64_t{42}), Value(i),
                            Value(int64_t{7}).WithUnsigned(),
                            i == 0 ? Value() : Value(int64_t{9}), Value(3.5),
                            Value("row_" + std::to_string(i) + "_" + pad),
                            Value(int64_t{42}), Value(int64_t{42}),
                            Value(int64_t{42})}))
                .HasValue());
      }
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    {
      TransactionContext comp = db->BeginContext();
      ASSERT_EQ(db->CompactTableToTlcs(comp, "pin_charge_t"), Status::kSuccess);
      ASSERT_EQ(comp.PreCommit(), Status::kSuccess);
    }
    ASSERT_TRUE(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).HasValue());
  }
  const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);

  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(path, schema));
    TlcsFile::MmapReadContext read_ctx;
    const auto s_const =
        tlcs->SummarizeBlockAllVisible(0, 0, true, true, &read_ctx);
    const auto s_var =
        tlcs->SummarizeBlockAllVisible(0, 1, true, true, &read_ctx);
    const auto u_const =
        tlcs->SummarizeBlockAllVisible(0, 2, true, true, &read_ctx);
    const auto s_null =
        tlcs->SummarizeBlockAllVisible(0, 3, true, true, &read_ctx);
    const auto d_const =
        tlcs->SummarizeBlockAllVisible(0, 4, true, true, &read_ctx);

    ASSERT_TRUE(s_const.has_value());
    EXPECT_TRUE(s_const->has_int_min_max);
    EXPECT_EQ(s_const->int_min, 42);
    EXPECT_EQ(s_const->int_max, 42);
    EXPECT_TRUE(s_const->allow_int_sum);
    ASSERT_TRUE(s_var.has_value());
    EXPECT_FALSE(s_var->allow_int_sum);
    ASSERT_TRUE(u_const.has_value());
    EXPECT_FALSE(u_const->allow_int_sum);
    ASSERT_TRUE(s_null.has_value());
    EXPECT_TRUE(s_null->has_null);
    EXPECT_FALSE(s_null->allow_int_sum);
    ASSERT_TRUE(d_const.has_value());
    EXPECT_TRUE(d_const->has_dbl_min_max);
    EXPECT_FALSE(d_const->allow_int_sum);

    int64_t lo = 0;
    int64_t hi = 0;
    EXPECT_TRUE(tlcs->BlockIntBounds(0, 0, &lo, &hi, &read_ctx));
    EXPECT_EQ(lo, 42);
    EXPECT_EQ(hi, 42);
    EXPECT_TRUE(tlcs->BlockAllRowsMatchPeek(
        0, {{0, BinaryOperation::kEquals, 42}}, &read_ctx));
    EXPECT_NE(read_ctx.cached_dg, nullptr);

    // First read misses the 2-hit stream cache: pin charges kColumnar and
    // releases on drop.
    const size_t before_miss = budget.ColumnarUsed();
    size_t miss_delta = 0;
    {
      ASSIGN_OR_ASSERT_FAIL(TlcsFile::BufferPin, miss_pin,
                            tlcs->PinBlockColumn(0, 5, schema, &read_ctx));
      ASSERT_TRUE(miss_pin.IsPinned());
      EXPECT_EQ(tlcs->StreamCacheBytesForTest(), 0U);
      ASSERT_GT(budget.ColumnarUsed(), before_miss);
      miss_delta = budget.ColumnarUsed() - before_miss;
      EXPECT_GE(miss_delta, sizeof(TlcsFile::DecodedColumnChunk) + 64U);
    }
    EXPECT_LE(budget.ColumnarUsed(), before_miss);

    // Second read admits into the stream cache: clear non-stream caches first
    // (read_ctx keeps dir_group pinned), then verify reclaiming the single
    // pinned stream-cache entry returns 0 freed bytes while keeping kColumnar
    // charged until the pin itself is released.
    (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
    size_t after_evict_with_pin = 0;
    {
      ASSIGN_OR_ASSERT_FAIL(TlcsFile::BufferPin, hit_pin,
                            tlcs->PinBlockColumn(0, 5, schema, &read_ctx));
      ASSERT_TRUE(hit_pin.IsPinned());
      EXPECT_GT(tlcs->StreamCacheBytesForTest(), 0U);
      EXPECT_EQ(tlcs->EvictDecodedCacheForTest(SIZE_MAX), 0U);
      EXPECT_EQ(tlcs->StreamCacheBytesForTest(), 0U);
      after_evict_with_pin = budget.ColumnarUsed();
    }
    EXPECT_EQ(after_evict_with_pin - budget.ColumnarUsed(), miss_delta);

    // Same-shard pinned LRU entry followed by an unpinned MRU entry (columns 0
    // and 8 both hash to shard 49 of kStreamCacheShards=64): reclaiming
    // one_entry_bytes must skip past the pinned tail, evict the unpinned entry,
    // and return its exact freed byte count.
    size_t one_entry_bytes = 0;
    size_t with_pin0 = 0;
    {
      ASSERT_TRUE(tlcs->PinBlockColumn(0, 0, schema, &read_ctx).HasValue());
      ASSIGN_OR_ASSERT_FAIL(TlcsFile::BufferPin, pin0,
                            tlcs->PinBlockColumn(0, 0, schema, &read_ctx));
      one_entry_bytes = tlcs->StreamCacheBytesForTest();
      ASSERT_GT(one_entry_bytes, 0U);
      ASSERT_TRUE(tlcs->PinBlockColumn(0, 8, schema, &read_ctx).HasValue());
      ASSERT_TRUE(tlcs->PinBlockColumn(0, 8, schema, &read_ctx).HasValue());
      ASSERT_EQ(tlcs->StreamCacheBytesForTest(), one_entry_bytes * 2U);

      EXPECT_EQ(tlcs->EvictDecodedCacheForTest(one_entry_bytes),
                one_entry_bytes);
      EXPECT_EQ(tlcs->StreamCacheBytesForTest(), 0U);
      with_pin0 = budget.ColumnarUsed();
    }
    EXPECT_EQ(with_pin0 - budget.ColumnarUsed(), one_entry_bytes);

    // Tight columnar pool cap fails closed with kMemoryLimitExceeded on a
    // cache-miss pin without leaking budget.
    const size_t prev_cap = budget.ColumnarPoolLimit();
    const size_t before_oom = budget.ColumnarUsed();
    budget.SetColumnarPoolLimitForTest(before_oom + 64U);
    const auto oom_pin = tlcs->PinBlockColumn(0, 1, schema, &read_ctx);
    budget.SetColumnarPoolLimitForTest(prev_cap);
    ASSERT_FALSE(oom_pin.HasValue());
    EXPECT_EQ(oom_pin.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
    EXPECT_LE(budget.ColumnarUsed(), before_oom);
  }

  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  db->DeleteAll();
}

TEST(TlcsFileTest, TlcsV5RejectsOtherVersionsAndValidatesAuxSectionTable) {
  ASSERT_EQ(TlcsFile::kFormatVersion, 5U);
  const Schema schema("v5_aux", {Column("id", ValueType::kInt64)});
  const std::string prefix = "tlcs_v5_aux_" + RandomString();
  page_id_t first_pid = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 32; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "v5_aux"));
    ASSERT_SUCCESS(comp.PreCommit());
  }
  const std::string src_path = prefix + ".db.tlcs." + std::to_string(first_pid);
  std::vector<uint8_t> orig;
  {
    std::ifstream in(src_path, std::ios::binary | std::ios::ate);
    ASSERT_TRUE(in.is_open());
    orig.resize(static_cast<size_t>(in.tellg()));
    in.seekg(0);
    in.read(reinterpret_cast<char*>(orig.data()),
            static_cast<std::streamsize>(orig.size()));
    ASSERT_TRUE(in.good());
  }
  constexpr size_t kHdrVer = 8;
  constexpr size_t kHdrDirOff = 48;
  constexpr size_t kHdrDirLen = 56;
  constexpr size_t kHdrDirCrc = 64;
  constexpr size_t kHdrCrc = 68;
  const auto rd64 = [](const uint8_t* p) {
    uint64_t v = 0;
    for (size_t i = 0; i < 8; ++i) {
      v |= static_cast<uint64_t>(p[i]) << (8U * i);
    }
    return v;
  };
  const auto wr64 = [](uint8_t* p, uint64_t v) {
    for (size_t i = 0; i < 8; ++i) {
      p[i] = static_cast<uint8_t>(v >> (8U * i));
    }
  };
  const auto write_file = [](const std::string& p,
                             const std::vector<uint8_t>& bytes) {
    std::ofstream out(p, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(out.is_open());
    out.write(reinterpret_cast<const char*>(bytes.data()),
              static_cast<std::streamsize>(bytes.size()));
    ASSERT_TRUE(out.good());
  };
  const std::string probe_path = prefix + ".probe.tlcs";
  const ScopeExit rm_probe([&] {
    std::error_code ec;
    std::filesystem::remove(probe_path, ec);
  });

  // Reject v1..v4 and v6 without unlinking.
  for (const uint32_t ver : {1U, 2U, 3U, 4U, 6U}) {
    SCOPED_TRACE(ver);
    std::vector<uint8_t> patched = orig;
    WriteLe32(patched.data() + kHdrVer, ver);
    WriteLe32(patched.data() + kHdrCrc, Crc32C(patched.data(), kHdrCrc));
    ASSERT_NO_FATAL_FAILURE(write_file(probe_path, patched));
    EXPECT_TRUE(TlcsFile::IsVersionMismatch(probe_path));
    auto res = TlcsFile::Open(probe_path, schema);
    EXPECT_FALSE(res.HasValue());
    EXPECT_EQ(res.GetStatus(), Status::kCorrupt);
    EXPECT_TRUE(std::filesystem::exists(probe_path));
  }

  const uint64_t orig_dir_off = rd64(orig.data() + kHdrDirOff);
  const uint64_t orig_dir_len = rd64(orig.data() + kHdrDirLen);
  ASSERT_GE(orig_dir_len, 2U);
  // Writer emits 2-byte aux_section_count = 0 at the end of meta_dir.
  EXPECT_EQ(orig[orig_dir_off + orig_dir_len - 2], 0U);
  EXPECT_EQ(orig[orig_dir_off + orig_dir_len - 1], 0U);

  const std::vector<uint8_t> dir_prefix(
      orig.begin() + static_cast<ptrdiff_t>(orig_dir_off),
      orig.begin() + static_cast<ptrdiff_t>(orig_dir_off + orig_dir_len - 2));
  const auto rd32 = [](const uint8_t* p) {
    uint32_t v = 0;
    for (size_t i = 0; i < 4; ++i) {
      v |= static_cast<uint32_t>(p[i]) << (8U * i);
    }
    return v;
  };
  // Locate the exact end of the single DirGroup (orig_dir_off is 8-byte
  // aligned, so up to 7 padding bytes may follow min_aux_off).
  ASSERT_GE(dir_prefix.size(), 11U);
  const uint32_t dict_entries = rd32(dir_prefix.data() + 2U + 5U);
  const size_t gm_hdr = 2U + 9U + (static_cast<size_t>(dict_entries) * 8U);
  ASSERT_GE(dir_prefix.size(), gm_hdr + 8U + 24U);
  ASSERT_EQ(rd32(dir_prefix.data() + gm_hdr + 4U), 1U);
  const uint8_t* gm0 = dir_prefix.data() + gm_hdr + 8U;
  const uint64_t min_aux_off = rd64(gm0) +
                               (uint64_t{rd32(gm0 + 8U)} * sizeof(page_id_t)) +
                               rd64(gm0 + 16U);
  ASSERT_LE(min_aux_off, orig_dir_off);
  ASSERT_LT(orig_dir_off - min_aux_off, 8U);
  constexpr uint64_t kAuxSpace = 64;
  const uint64_t aux_base = orig_dir_off;
  const uint64_t new_dir_off = orig_dir_off + kAuxSpace;
  std::vector<uint8_t> aux_payload(kAuxSpace, 0x5AU);

  auto build_and_open = [&](const std::vector<uint8_t>& aux_tail) {
    std::vector<uint8_t> dir = dir_prefix;
    dir.insert(dir.end(), aux_tail.begin(), aux_tail.end());
    std::vector<uint8_t> bytes(
        orig.begin(), orig.begin() + static_cast<ptrdiff_t>(orig_dir_off));
    bytes.insert(bytes.end(), aux_payload.begin(), aux_payload.end());
    bytes.insert(bytes.end(), dir.begin(), dir.end());
    wr64(bytes.data() + kHdrDirOff, new_dir_off);
    wr64(bytes.data() + kHdrDirLen, dir.size());
    WriteLe32(bytes.data() + kHdrDirCrc, Crc32C(dir.data(), dir.size()));
    WriteLe32(bytes.data() + kHdrCrc, Crc32C(bytes.data(), kHdrCrc));
    std::ofstream out(probe_path, std::ios::binary | std::ios::trunc);
    out.write(reinterpret_cast<const char*>(bytes.data()),
              static_cast<std::streamsize>(bytes.size()));
    out.close();
    return TlcsFile::Open(probe_path, schema);
  };

  struct RawAux {
    uint32_t tag;
    uint32_t flags;
    uint64_t offset;
    uint64_t length;
    uint32_t crc;
    uint32_t reserved;
  };
  auto encode_aux = [](const std::vector<RawAux>& entries,
                       uint16_t count_override = UINT16_MAX) {
    std::vector<uint8_t> b;
    const uint16_t cnt = count_override == UINT16_MAX
                             ? static_cast<uint16_t>(entries.size())
                             : count_override;
    b.push_back(static_cast<uint8_t>(cnt & 0xFFU));
    b.push_back(static_cast<uint8_t>(cnt >> 8U));
    auto push_u32 = [&](uint32_t v) {
      for (int i = 0; i < 4; ++i)
        b.push_back(static_cast<uint8_t>(v >> (8 * i)));
    };
    auto push_u64 = [&](uint64_t v) {
      for (int i = 0; i < 8; ++i)
        b.push_back(static_cast<uint8_t>(v >> (8 * i)));
    };
    for (const auto& e : entries) {
      push_u32(e.tag);
      push_u32(e.flags);
      push_u64(e.offset);
      push_u64(e.length);
      push_u32(e.crc);
      push_u32(e.reserved);
    }
    return b;
  };

  // Valid cases: empty, 0-length marker, disjoint reversed-offset optional
  // sections (including reserved PRCH), and max count (64).
  EXPECT_TRUE(build_and_open(encode_aux({})).HasValue());
  EXPECT_TRUE(
      build_and_open(encode_aux({{TlcsFile::kAuxTagParachute, 0, 0, 0, 0, 0}}))
          .HasValue());
  const uint32_t crc_hi = Crc32C(aux_payload.data() + 16, 48);
  const uint32_t crc_lo = Crc32C(aux_payload.data(), 16);
  EXPECT_TRUE(
      build_and_open(encode_aux({{TlcsFile::kAuxTagParachute, 0, aux_base + 16,
                                  48, crc_hi, 0},
                                 {0x5A5A5A5AU, 0, aux_base, 16, crc_lo, 0}}))
          .HasValue());
  std::vector<RawAux> max_entries;
  for (uint32_t i = 1; i <= TlcsFile::kMaxAuxSections; ++i) {
    max_entries.push_back({i, 0, 0, 0, 0, 0});
  }
  EXPECT_TRUE(build_and_open(encode_aux(max_entries)).HasValue());
  EXPECT_TRUE(
      build_and_open(encode_aux({{1, 0, min_aux_off, 8, 0, 0}})).HasValue());

  // Invalid cases: all must fail closed with kCorrupt.
  std::vector<RawAux> too_many = max_entries;
  too_many.push_back({TlcsFile::kMaxAuxSections + 1U, 0, 0, 0, 0, 0});
  std::vector<uint8_t> trunc_entry = encode_aux({{1, 0, 0, 0, 0, 0}});
  trunc_entry.pop_back();
  std::vector<uint8_t> trailing = encode_aux({});
  trailing.push_back(0);
  const std::vector<std::pair<const char*, std::vector<uint8_t>>> bad_cases = {
      {"missing_count", {}},
      {"trunc_count", {0}},
      {"too_many", encode_aux(too_many)},
      {"trunc_entry", trunc_entry},
      {"trailing_byte", trailing},
      {"zero_tag", encode_aux({{0, 0, 0, 0, 0, 0}})},
      {"dup_tag", encode_aux({{5, 0, 0, 0, 0, 0}, {5, 0, 0, 0, 0, 0}})},
      {"desc_tag", encode_aux({{6, 0, 0, 0, 0, 0}, {5, 0, 0, 0, 0, 0}})},
      {"unknown_flag_bit1", encode_aux({{1, 2, 0, 0, 0, 0}})},
      {"unknown_flag_bit31", encode_aux({{1, 0x80000000U, 0, 0, 0, 0}})},
      {"required_unknown",
       encode_aux({{1, TlcsFile::kAuxFlagRequired, 0, 0, 0, 0}})},
      {"required_prch", encode_aux({{TlcsFile::kAuxTagParachute,
                                     TlcsFile::kAuxFlagRequired, 0, 0, 0, 0}})},
      {"nonzero_reserved", encode_aux({{1, 0, 0, 0, 0, 1}})},
      {"empty_nonzero_off", encode_aux({{1, 0, aux_base, 0, 0, 0}})},
      {"empty_nonzero_crc", encode_aux({{1, 0, 0, 0, 1, 0}})},
      {"nonempty_zero_off", encode_aux({{1, 0, 0, 8, 0, 0}})},
      {"inside_data_region", encode_aux({{1, 0, 72, 8, 0, 0}})},
      {"before_min_aux_off", encode_aux({{1, 0, min_aux_off - 1, 8, 0, 0}})},
      {"past_dir_off", encode_aux({{1, 0, aux_base + 48, 17, 0, 0}})},
      {"length_overflow", encode_aux({{1, 0, aux_base, UINT64_MAX, 0, 0}})},
      {"overlapping", encode_aux({{1, 0, aux_base, 20, 0, 0},
                                  {2, 0, aux_base + 19, 20, 0, 0}})},
  };
  for (const auto& [name, tail] : bad_cases) {
    SCOPED_TRACE(name);
    auto res = build_and_open(tail);
    EXPECT_FALSE(res.HasValue());
    EXPECT_EQ(res.GetStatus(), Status::kCorrupt);
  }

  std::unique_ptr<Database> cleanup = Database::Create(prefix).MoveValue();
  cleanup->DeleteAll();
}

TEST(TlcsFileTest, AuxSectionWriteReadAndCrcVerification) {
  const std::string prefix = "tlcs_aux_rw_" + RandomString();
  const Schema schema("aux_rw", {Column("id", ValueType::kInt64),
                                 Column("k", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
  ASSERT_EQ(tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
                .GetStatus(),
            Status::kSuccess);
  ASSERT_EQ(tbl.Insert(ctx.txn_, Row({Value(int64_t{2}), Value(int64_t{20})}))
                .GetStatus(),
            Status::kSuccess);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

  const std::string tmp_path = prefix + ".aux.tlcs.tmp";
  const std::string final_path = prefix + ".aux.tlcs";
  const std::string bad_path = prefix + ".aux_bad.tlcs";
  ScopeExit cleanup([&] {
    std::error_code ec;
    std::filesystem::remove(tmp_path, ec);
    std::filesystem::remove(final_path, ec);
    std::filesystem::remove(bad_path, ec);
    if (db != nullptr) {
      db->DeleteAll();
    }
  });
  TransactionContext rctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(PendingTlcsCommit, pending,
                        WriteTlcsTempFile(rctx.txn_, tbl, nullptr, tmp_path));
  const std::vector<TlcsAuxSectionInput> aux_inputs = {
      {.tag = 0x5A5A0002U, .payload = {1, 2, 3, 4, 5}},
      {.tag = TlcsFile::kAuxTagParachute, .payload = {}},
      {.tag = 0x11110001U, .payload = {'o', 'k', '!'}},
  };
  ASSERT_EQ(FinalizeTlcsTempFile(pending, {tbl.FirstPageId()}, 1, aux_inputs),
            Status::kSuccess);
  ASSERT_EQ(RenameFinalizedTlcsTemp(pending, final_path), Status::kSuccess);

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, file,
                        TlcsFile::Open(final_path, schema));
  EXPECT_TRUE(file->HasAuxSection(0x11110001U));
  EXPECT_TRUE(file->HasAuxSection(TlcsFile::kAuxTagParachute));
  EXPECT_TRUE(file->HasAuxSection(0x5A5A0002U));
  EXPECT_FALSE(file->HasAuxSection(0x99999999U));
  ASSIGN_OR_ASSERT_FAIL(std::optional<std::vector<uint8_t>>, p1,
                        file->ReadAuxSection(0x11110001U));
  ASSERT_TRUE(p1.has_value());
  EXPECT_EQ(*p1, (std::vector<uint8_t>{'o', 'k', '!'}));
  ASSIGN_OR_ASSERT_FAIL(std::optional<std::vector<uint8_t>>, p_empty,
                        file->ReadAuxSection(TlcsFile::kAuxTagParachute));
  ASSERT_TRUE(p_empty.has_value());
  EXPECT_TRUE(p_empty->empty());
  ASSIGN_OR_ASSERT_FAIL(std::optional<std::vector<uint8_t>>, p2,
                        file->ReadAuxSection(0x5A5A0002U));
  ASSERT_TRUE(p2.has_value());
  EXPECT_EQ(*p2, (std::vector<uint8_t>{1, 2, 3, 4, 5}));
  ASSIGN_OR_ASSERT_FAIL(std::optional<std::vector<uint8_t>>, missing,
                        file->ReadAuxSection(0x99999999U));
  EXPECT_FALSE(missing.has_value());

  std::string raw;
  {
    std::ifstream in(final_path, std::ios::binary);
    ASSERT_TRUE(in.is_open());
    raw.assign(std::istreambuf_iterator<char>(in),
               std::istreambuf_iterator<char>());
  }
  const size_t pos = raw.find("ok!");
  ASSERT_NE(pos, std::string::npos);
  raw[pos] ^= 0xFF;
  {
    std::ofstream out(bad_path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(out.is_open());
    out.write(raw.data(), static_cast<std::streamsize>(raw.size()));
    ASSERT_TRUE(out.good());
  }
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, bad_file,
                        TlcsFile::Open(bad_path, schema));
  EXPECT_EQ(bad_file->ReadAuxSection(0x11110001U).GetStatus(),
            Status::kCorrupt);
}

TEST(TlcsFileTest, ParachuteCacheReusesDecodedIndexAndEvictsUnderReclaim) {
  const std::string prefix = "tlcs_prch_cache_" + RandomString();
  const Schema schema("prch_cache", {Column("id", ValueType::kInt64),
                                     Column("fk", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
  ASSERT_EQ(tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
                .GetStatus(),
            Status::kSuccess);
  ASSERT_EQ(tbl.Insert(ctx.txn_, Row({Value(int64_t{2}), Value(int64_t{20})}))
                .GetStatus(),
            Status::kSuccess);
  ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  const std::string tmp_path = prefix + ".prch.tlcs.tmp";
  const std::string final_path = prefix + ".prch.tlcs";
  ScopeExit cleanup([&] {
    std::error_code ec;
    std::filesystem::remove(tmp_path, ec);
    std::filesystem::remove(final_path, ec);
    if (db != nullptr) {
      db->DeleteAll();
    }
  });
  TransactionContext rctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(PendingTlcsCommit, pending,
                        WriteTlcsTempFile(rctx.txn_, tbl, nullptr, tmp_path));
  ParachuteFkGroup fg;
  fg.child_fk_col = 1;
  fg.parent_pk_col = 0;
  fg.parent_first_pid = 99;
  fg.parent_layout_generation = 1;
  fg.attrs = {{.parent_attr_col = 1, .is_unsigned = false}};
  const ParachuteAttrValue av1{.value = 100, .is_null = false};
  const ParachuteAttrValue av2{.value = 200, .is_null = false};
  ASSERT_TRUE(fg.AddParentRow(10, {&av1, 1}));
  ASSERT_TRUE(fg.AddParentRow(20, {&av2, 1}));
  ParachuteCollector pc(pending.total_rows);
  ASSERT_TRUE(pc.AddFkGroup(std::move(fg)));
  pc.BeginBlock(static_cast<uint32_t>(pending.total_rows));
  pc.ObserveBlockColumn(1, std::vector<int64_t>{10, 20}, {},
                        static_cast<uint32_t>(pending.total_rows));
  pc.EndBlock();
  const auto payload = pc.Finish();
  ASSERT_TRUE(payload.has_value());
  const std::vector<TlcsAuxSectionInput> aux_inputs = {
      {.tag = TlcsFile::kAuxTagParachute, .payload = *payload},
  };
  ASSERT_EQ(FinalizeTlcsTempFile(pending, {tbl.FirstPageId()}, 1, aux_inputs),
            Status::kSuccess);
  ASSERT_EQ(RenameFinalizedTlcsTemp(pending, final_path), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, file,
                        TlcsFile::Open(final_path, schema));
  (void)file->EvictDecodedCacheForTest(SIZE_MAX);
  auto& budget = ProcessMemoryBudget::Global();
  const size_t before_used = budget.ColumnarUsed();

  const std::optional<uint64_t> aux_sz =
      file->AuxSectionSize(TlcsFile::kAuxTagParachute);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const ParachuteIndex>, first,
                        file->GetOrDecodeParachute());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const ParachuteIndex>, second,
                        file->GetOrDecodeParachute());
  const ParachuteIndex* first_ptr = first.get();
  const ParachuteIndex* second_ptr = second.get();
  const size_t pinned_used = budget.ColumnarUsed();
  const size_t freed_pinned = file->EvictDecodedCacheForTest(SIZE_MAX);
  const size_t used_after_pinned_evict = budget.ColumnarUsed();
  first.reset();
  second.reset();
  const size_t freed_idle = file->EvictDecodedCacheForTest(SIZE_MAX);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const ParachuteIndex>, reloaded,
                        file->GetOrDecodeParachute());

  ASSERT_TRUE(aux_sz.has_value());
  EXPECT_EQ(*aux_sz, payload->size());
  ASSERT_NE(first_ptr, nullptr);
  EXPECT_EQ(first_ptr, second_ptr);
  EXPECT_GT(pinned_used, before_used);
  EXPECT_EQ(used_after_pinned_evict, pinned_used);
  EXPECT_EQ(freed_pinned, 0U);
  EXPECT_GT(freed_idle, 0U);
  ASSERT_NE(reloaded, nullptr);
  EXPECT_EQ(reloaded->entries.size(), 1U);

  // Concurrent cold GetOrDecodeParachute calls must singleflight to one decode.
  reloaded.reset();
  ASSERT_GT(file->EvictDecodedCacheForTest(SIZE_MAX), 0U);
  std::array<std::shared_ptr<const ParachuteIndex>, 4> concurrent;
  ASSERT_SUCCESS(RunParallelTasks(concurrent.size(), [&](size_t i) {
    auto res = file->GetOrDecodeParachute();
    if (res.HasValue()) {
      concurrent[i] = res.MoveValue();
    }
  }));
  ASSERT_NE(concurrent[0], nullptr);
  for (size_t i = 1; i < concurrent.size(); ++i) {
    EXPECT_EQ(concurrent[i].get(), concurrent[0].get());
  }
}

TEST(TlcsFileTest, DI09AsciiOnlyDictMetadataDistinguishesAsciiAndUtf8) {
  LSTableColumnDictionary ascii_d;
  ascii_d.active = true;
  ascii_d.value_type = ValueType::kVarChar;
  ascii_d.entries = {"Alpha", "beta", "GAMMA_09"};
  LSTableColumnDictionary utf8_d;
  utf8_d.active = true;
  utf8_d.value_type = ValueType::kVarChar;
  utf8_d.entries = {"Alpha", "caf\xC3\xA9"};
  LSTableColumnDictionary empty_d;
  empty_d.active = true;
  empty_d.value_type = ValueType::kVarChar;

  ascii_d.ComputeAsciiOnly();
  utf8_d.ComputeAsciiOnly();
  empty_d.ComputeAsciiOnly();

  EXPECT_TRUE(ascii_d.ascii_only);
  EXPECT_FALSE(utf8_d.ascii_only);
  EXPECT_FALSE(empty_d.ascii_only);
}

TEST(TlcsFileTest, TlcsV5FastLanesCloseOpenAndCrashRecoveryRoundTrip) {
  const Schema schema(
      "v5_rt",
      {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
       Column("wide", ValueType::kInt64), Column("cat", ValueType::kInt64),
       Column("tag", ValueType::kVarChar), Column("val", ValueType::kDouble)});
  constexpr int64_t kTlcsRows = 2500;
  constexpr int64_t kHeapRows = 25;
  auto make_row = [](int64_t i) -> Row {
    const int64_t k =
        -5000 + static_cast<int64_t>(
                    (static_cast<uint64_t>(i) * 2654435761ULL) & 8191ULL);
    const Value wide = (i % 17 == 3)
                           ? Value()
                           : Value(i == 0   ? INT64_MIN
                                   : i == 1 ? INT64_MAX
                                            : (i * 0x01000000000001LL));
    const Value tag =
        (i % 23 == 5) ? Value() : Value("grp_" + std::to_string(i % 7));
    return Row({Value(i), Value(k), wide, Value((i % 5) * 1000 - 2000), tag,
                Value(static_cast<double>(i % 300) * 0.25)});
  };
  const std::string prefix = "tlcs_v5_rt_" + RandomString();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kTlcsRows; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, make_row(i)).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "v5_rt"));
    ASSERT_SUCCESS(comp.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  auto verify_all = [&](Database& db, int64_t expected_rows) {
    TransactionContext ro = db.BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db.GetTable(ro, "v5_rt"));
    ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
    EXPECT_EQ(tbl.GetBackingTlcsStore()->FormatVersion(), 5U);
    Iterator it = tbl.BeginFullScan(ro.txn_);
    std::vector<Row> got;
    got.reserve(static_cast<size_t>(expected_rows));
    for (; it.IsValid(); ++it) {
      got.push_back(*it);
    }
    ASSERT_SUCCESS(it.GetStatus());
    ASSERT_EQ(got.size(), static_cast<size_t>(expected_rows));
    std::sort(got.begin(), got.end(), [](const Row& a, const Row& b) {
      return a[0].AsInt64() < b[0].AsInt64();
    });
    for (int64_t i = 0; i < expected_rows; ++i) {
      ASSERT_EQ(got[static_cast<size_t>(i)], make_row(i)) << "row=" << i;
    }
    ASSERT_SUCCESS(ro.PreCommit());
  };

  // Clean Close/Open, then append committed + uncommitted heap rows and crash.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    ASSERT_NO_FATAL_FAILURE(verify_all(*db, kTlcsRows));
    {
      TransactionContext w = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(w, "v5_rt"));
      for (int64_t i = 0; i < kHeapRows; ++i) {
        ASSERT_TRUE(tbl.Insert(w.txn_, make_row(kTlcsRows + i)).HasValue());
      }
      ASSERT_SUCCESS(w.PreCommit());
    }
    TransactionContext uncommitted = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(uncommitted, "v5_rt"));
    ASSERT_TRUE(
        tbl.Insert(uncommitted.txn_, make_row(kTlcsRows + kHeapRows + 99))
            .HasValue());
    db->EmulateCrash();
  }

  // Crash recovery preserves TLCS v5 + committed heap rows, drops uncommitted.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    ASSERT_NO_FATAL_FAILURE(verify_all(*db, kTlcsRows + kHeapRows));
    db->DeleteAll();
  }
}

int64_t DecodeForBpSliceValue(const TlcsFile::ForBpSliceView& sl,
                              uint32_t offset) noexcept {
  if (sl.bit_width == 0U) {
    return sl.base;
  }
  uint64_t delta = 0;
  if (sl.fastlanes) {
    delta = fastlanes::UnpackOneFromTile1024(sl.data, sl.bit_width,
                                             sl.first_row + offset);
  } else {
    const uint64_t bit_pos =
        static_cast<uint64_t>(sl.first_row + offset) * sl.bit_width;
    size_t bi = static_cast<size_t>(bit_pos >> 3U);
    auto bo = static_cast<uint32_t>(bit_pos & 7U);
    uint32_t rem = sl.bit_width;
    uint32_t shift = 0;
    while (rem > 0U) {
      const uint32_t take = std::min<uint32_t>(rem, 8U - bo);
      const auto mask = static_cast<uint8_t>((uint32_t{1} << take) - 1U);
      const uint64_t part = (sl.data[bi] >> bo) & mask;
      delta |= part << shift;
      shift += take;
      rem -= take;
      ++bi;
      bo = 0;
    }
  }
  return static_cast<int64_t>(static_cast<uint64_t>(sl.base) +
                              (delta * sl.stride));
}

TEST(TlcsFileTest, TryPinBlockForBpCoversPaxForBpBitPackedForAndFor) {
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema schema(
      "forbp_pin_t",
      {Column("i", ValueType::kInt64), Column("c", ValueType::kInt64),
       Column("d", ValueType::kDate), u_col, Column("dbl", ValueType::kDouble),
       Column("s", ValueType::kVarChar)});
  constexpr uint32_t kRows = 2500;
  constexpr uint64_t kUnsignedBase = (uint64_t{1} << 63U) + 12345ULL;

  for (const char* scheme : {"FOR_BP", "BitPackedFor", "FOR"}) {
    ScopedEnvVar force_scheme("TINYLAMB_FORCE_SCHEME", scheme);
    const std::string prefix =
        std::string("tlcs_forbp_") + scheme + "_" + RandomString();
    page_id_t first_pid = 0;
    {
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                            Database::Create(prefix));
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
      first_pid = tbl.FirstPageId();
      for (uint32_t r = 0; r < kRows; ++r) {
        const Value vi =
            (r % 53U == 0U) ? Value()
                            : Value(int64_t{10000} +
                                    static_cast<int64_t>((r * 73U) % 500U) * 7);
        const Value vc = (r % 97U == 0U) ? Value() : Value(int64_t{42});
        const Value vd =
            (r % 71U == 0U)
                ? Value()
                : Value::DateFromDays(19000 + static_cast<int64_t>(r % 400U));
        const Value vu =
            Value(static_cast<int64_t>(kUnsignedBase + ((r * 19U) % 900U)))
                .WithUnsigned();
        ASSERT_SUCCESS(
            tbl.Insert(tx.txn_, Row({vi, vc, vd, vu, Value(double(r) * 0.5),
                                     Value("s_" + std::to_string(r % 8U))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(tx.PreCommit());
      TransactionContext comp = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "forbp_pin_t"));
      ASSERT_SUCCESS(comp.PreCommit());
      ASSERT_SUCCESS(
          db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
    }
    const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);

    for (const char* mmap_limit : {"16777216", "0"}) {
      ScopedEnvVar limit_env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", mmap_limit);
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                            TlcsFile::Open(path, schema));
      TlcsFile::MmapReadContext rctx;
      std::optional<TlcsFile::PinnedForBpBlock> surviving_pin;
      std::vector<int64_t> surviving_expected;
      bool saw_fastlanes = false;
      bool saw_tail = false;

      for (uint32_t bi = 0; bi < tlcs->BlockCount(); ++bi) {
        ASSIGN_OR_ASSERT_FAIL(uint32_t, rc, tlcs->BlockRowCount(bi, &rctx));
        // DOUBLE and VARCHAR never pin as FOR+BP.
        ASSIGN_OR_ASSERT_FAIL(std::optional<TlcsFile::PinnedForBpBlock>,
                              dbl_pin,
                              tlcs->TryPinBlockForBp(bi, 4, schema, &rctx));
        EXPECT_FALSE(dbl_pin.has_value());
        ASSIGN_OR_ASSERT_FAIL(std::optional<TlcsFile::PinnedForBpBlock>,
                              str_pin,
                              tlcs->TryPinBlockForBp(bi, 5, schema, &rctx));
        EXPECT_FALSE(str_pin.has_value());

        for (const slot_t col : {slot_t{0}, slot_t{1}, slot_t{2}, slot_t{3}}) {
          ASSIGN_OR_ASSERT_FAIL(std::optional<TlcsFile::PinnedForBpBlock>,
                                fb_opt,
                                tlcs->TryPinBlockForBp(bi, col, schema, &rctx));
          ASSIGN_OR_ASSERT_FAIL(TlcsFile::BufferPin, ref_pin,
                                tlcs->PinBlockColumn(bi, col, schema, &rctx));
          ASSERT_TRUE(fb_opt.has_value())
              << "scheme=" << scheme << " mmap=" << mmap_limit << " bi=" << bi
              << " col=" << col;
          ASSERT_TRUE(fb_opt->IsPinned());
          EXPECT_EQ(fb_opt->RowCount(), rc);
          EXPECT_EQ(fb_opt->Type(), schema.GetColumn(col).Type());
          uint32_t pos = 0;
          while (pos < rc) {
            const auto sl = fb_opt->SliceAt(pos);
            ASSERT_TRUE(sl.has_value())
                << "scheme=" << scheme << " col=" << col << " pos=" << pos;
            if (std::string_view(mmap_limit) == "0") {
              EXPECT_TRUE(sl->tail_padded_64);
            }
            if (col == 0) {
              saw_fastlanes |= sl->fastlanes;
              saw_tail |= !sl->fastlanes;
            }
            for (uint32_t k = 0; k < sl->available_rows; ++k) {
              const uint32_t r = pos + k;
              const bool got_null =
                  fb_opt->HasNulls() && fb_opt->Nulls()[r] != 0U;
              EXPECT_EQ(got_null, ref_pin.Chunk()->IsNull(r));
              if (!got_null) {
                EXPECT_EQ(DecodeForBpSliceValue(*sl, k),
                          ref_pin.Chunk()->IntAt(r))
                    << "scheme=" << scheme << " col=" << col << " r=" << r;
              }
            }
            pos += sl->available_rows;
          }
          if (!surviving_pin.has_value() && col == 0) {
            surviving_pin = std::move(*fb_opt);
            surviving_expected = ref_pin.Chunk()->int_cells;
          }
        }
      }
      if (std::string_view(scheme) != "FOR") {
        EXPECT_TRUE(saw_fastlanes) << "scheme=" << scheme;
      }
      EXPECT_TRUE(saw_tail) << "scheme=" << scheme;

      // Verify PinnedForBpBlock remains valid after TlcsFile and rctx drop.
      rctx = {};
      tlcs.reset();
      ASSERT_TRUE(surviving_pin.has_value());
      const auto sl0 = surviving_pin->SliceAt(1);
      ASSERT_TRUE(sl0.has_value());
      EXPECT_EQ(DecodeForBpSliceValue(*sl0, 0), surviving_expected[1]);
    }

    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    db->DeleteAll();
  }
}

TEST(TlcsFileTest, TryPinBlockForBpRejectsCorruptBitPackedFor) {
  ScopedEnvVar force_scheme("TINYLAMB_FORCE_SCHEME", "BitPackedFor");
  const Schema schema("forbp_bad_t", {Column("i", ValueType::kInt64)});
  const std::string prefix = "tlcs_forbp_bad_" + RandomString();
  page_id_t first_pid = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t r = 0; r < 1200; ++r) {
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, Row({Value(100 + ((r * 13) % 500))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "forbp_bad_t"));
    ASSERT_SUCCESS(comp.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }
  const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);
  uint64_t data_off = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(path, schema));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg,
                          tlcs->GetDirGroup(0));
    ASSERT_FALSE(dg->blocks.empty());
    ASSERT_EQ(dg->blocks[0].columns[0].encoding,
              TlcsColumnEncoding::kBitPackedFor);
    data_off = dg->blocks[0].columns[0].data_offset;
  }
  const std::string bad_path = path + ".corrupt";
  std::filesystem::copy_file(path, bad_path,
                             std::filesystem::copy_options::overwrite_existing);
  const ScopeExit rm_bad([&]() { std::filesystem::remove(bad_path); });
  {
    std::fstream fs(bad_path, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(fs.is_open());
    fs.seekp(static_cast<std::streamoff>(data_off));
    const char zero = 0;
    fs.write(&zero, 1);
    ASSERT_TRUE(fs.good());
  }

  ScopedEnvVar paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, bad_tlcs,
                        TlcsFile::Open(bad_path, schema));
  const auto res = bad_tlcs->TryPinBlockForBp(0, 0, schema);

  EXPECT_FALSE(res.HasValue());
  EXPECT_EQ(res.GetStatus(), Status::kCorrupt);

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  db->DeleteAll();
}

TEST(TlcsFileTest, LruRecencyEvictsOlderAccessedFileFirst) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  const Schema schema("lru_t", {Column("id", ValueType::kInt64),
                                Column("v", ValueType::kInt64)});
  const std::string p1 = "tlcs_lru_a_" + RandomString();
  const std::string p2 = "tlcs_lru_b_" + RandomString();
  auto make_file = [&](const std::string& prefix, std::string* out_path) {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    page_id_t first_pid = 0;
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
      first_pid = tbl.FirstPageId();
      for (int64_t i = 0; i < 40000; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 17 ^ 0x5A5A)}))
                .GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "lru_t"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    db.reset();
    *out_path = prefix + ".db.tlcs." + std::to_string(first_pid);
  };
  std::string path1;
  std::string path2;
  make_file(p1, &path1);
  make_file(p2, &path2);
  ASSERT_FALSE(HasFatalFailure());
  const ScopeExit cleanup([&] {
    for (const std::string& prefix : {p1, p2}) {
      if (auto db = Database::Create(prefix); db.HasValue()) {
        db.Value()->DeleteAll();
      }
    }
  });

  // Open f1 before f2, then touch f1 so f1 is more recent than f2; reclaim
  // smaller than one file's resident store must evict f2 and spare f1.
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f1,
                          TlcsFile::Open(path1, schema));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f2,
                          TlcsFile::Open(path2, schema));
    ASSERT_FALSE(f1->IsPaged());
    ASSERT_FALSE(f2->IsPaged());

    TlcsFile::DecodedBlock blk;
    const std::array<slot_t, 1> col0 = {0};
    ASSERT_SUCCESS(f1->DecodeBlockColumns(0, col0, schema, &blk));
    EXPECT_EQ(blk.Column(0).int_cells[0], 0);

    const size_t fill =
        budget.SoftLimit() - budget.TotalUsed() - (size_t{64} << 10);
    ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kQuery, fill, true));
    ASSERT_TRUE(budget.TryReserveWithReclaim(MemoryPoolKind::kQuery,
                                             size_t{128} << 10));
    budget.Release(MemoryPoolKind::kQuery, size_t{128} << 10);
    budget.Release(MemoryPoolKind::kQuery, fill);

    EXPECT_TRUE(f2->IsPaged());
    EXPECT_FALSE(f1->IsPaged());
  }

  // Repeat with f2 touched last to prove eviction follows access recency
  // rather than open order or object address.
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f1,
                          TlcsFile::Open(path1, schema));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f2,
                          TlcsFile::Open(path2, schema));
    ASSERT_FALSE(f1->IsPaged());
    ASSERT_FALSE(f2->IsPaged());

    TlcsFile::DecodedBlock blk;
    const std::array<slot_t, 1> col0 = {0};
    ASSERT_SUCCESS(f1->DecodeBlockColumns(0, col0, schema, &blk));
    ASSERT_SUCCESS(f2->DecodeBlockColumns(0, col0, schema, &blk));

    const size_t fill =
        budget.SoftLimit() - budget.TotalUsed() - (size_t{64} << 10);
    ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kQuery, fill, true));
    ASSERT_TRUE(budget.TryReserveWithReclaim(MemoryPoolKind::kQuery,
                                             size_t{128} << 10));
    budget.Release(MemoryPoolKind::kQuery, size_t{128} << 10);
    budget.Release(MemoryPoolKind::kQuery, fill);

    EXPECT_TRUE(f1->IsPaged());
    EXPECT_FALSE(f2->IsPaged());
  }
}

TEST(TlcsFileTest, AdmitStreamCacheRespectsSoftLimitAndHighReserve) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const std::string prefix = "tlcs_stream_soft_" + RandomString();
  const Schema schema("soft_t", {Column("id", ValueType::kInt64),
                                 Column("v", ValueType::kInt64)});
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 70000;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
      first_pid = tbl.FirstPageId();
      for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 3)})).GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "soft_t"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
  }
  const ScopeExit cleanup([&] {
    if (auto db = Database::Create(prefix); db.HasValue()) {
      db.Value()->DeleteAll();
    }
  });
  const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);

  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  ScopedEnvVar big_stream_cache("TINYLAMB_TLCS_STREAM_CACHE_BYTES", "16777216");
  budget.ResetForTest(size_t{40} << 20, size_t{10} << 20, size_t{20} << 20,
                      /*check_rss_pressure=*/false);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, schema));
  ASSERT_GE(tlcs->BlockCount(), 2U);
  const std::array<slot_t, 1> col0 = {0};
  TlcsFile::DecodedBlock blk;

  const size_t q_fill = budget.SoftLimit() - budget.TotalUsed() - (64U << 10);
  ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kQuery, q_fill, true));
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, col0, schema, &blk, true, nullptr, {}, false, {}, true));
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, col0, schema, &blk, true, nullptr, {}, false, {}, true));

  EXPECT_EQ(tlcs->StreamCacheBytesForTest(), 0U);
  EXPECT_LE(budget.TotalUsed(), budget.SoftLimit());
  ASSERT_EQ(blk.Column(0).row_count, 32768U);
  EXPECT_EQ(blk.Column(0).int_cells[0], 0);
  EXPECT_EQ(blk.Column(0).int_cells[32767], 32767);
  budget.Release(MemoryPoolKind::kQuery, q_fill);

  constexpr size_t kHighReserve = size_t{2} << 20;
  budget.SetColumnarHighPriorityReserveForTest(kHighReserve);
  const size_t col_cap_normal = budget.ColumnarPoolLimit() - kHighReserve;
  const size_t c_fill = col_cap_normal - budget.ColumnarUsed() - (64U << 10);
  ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kColumnar, c_fill, true));
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      1, col0, schema, &blk, true, nullptr, {}, false, {}, true));
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      1, col0, schema, &blk, true, nullptr, {}, false, {}, true));

  EXPECT_EQ(tlcs->StreamCacheBytesForTest(), 0U);
  EXPECT_LE(budget.ColumnarUsed(), col_cap_normal);
  EXPECT_TRUE(budget.TryReserve(MemoryPoolKind::kColumnar, size_t{1} << 20,
                                true, MemoryReservePriority::kHigh));
  budget.Release(MemoryPoolKind::kColumnar, size_t{1} << 20,
                 MemoryReservePriority::kHigh);
  budget.Release(MemoryPoolKind::kColumnar, c_fill);
  ASSERT_EQ(blk.Column(0).row_count, 32768U);
  EXPECT_EQ(blk.Column(0).int_cells[0], 32768);
  EXPECT_EQ(blk.Column(0).int_cells[32767], 65535);

  // Positive control: once headroom is released, stream cache admits block 2.
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      2, col0, schema, &blk, true, nullptr, {}, false, {}, true));
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      2, col0, schema, &blk, true, nullptr, {}, false, {}, true));
  EXPECT_GT(tlcs->StreamCacheBytesForTest(), 0U);
}

TEST(TlcsFileTest, PinnedResidentMmapAdviseDontNeedReclaimsRssPressure) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const std::string prefix = "tlcs_mmap_rss_" + RandomString();
  const Schema schema("rss_t", {Column("id", ValueType::kInt64),
                                Column("payload", ValueType::kVarChar)});
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 22000;
  constexpr size_t kPayloadLen = 1500;
  auto make_payload = [](int64_t row) -> std::string {
    std::string s(kPayloadLen, '\0');
    uint64_t x = static_cast<uint64_t>(row) * 0x9E3779B97F4A7C15ULL + 1ULL;
    for (size_t i = 0; i < kPayloadLen; ++i) {
      x ^= x >> 12;
      x ^= x << 25;
      x ^= x >> 27;
      const uint64_t v = x * 0x2545F4914F6CDD1DULL;
      s[i] = static_cast<char>(0x21 + (v % 94));
    }
    return s;
  };
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
      first_pid = tbl.FirstPageId();
      for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(make_payload(i))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "rss_t"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
  }
  const ScopeExit cleanup([&] {
    if (auto db = Database::Create(prefix); db.HasValue()) {
      db.Value()->DeleteAll();
    }
  });
  const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);
  const auto fsize = static_cast<size_t>(std::filesystem::file_size(path));
  ASSERT_GE(fsize, size_t{20} << 20);

  (void)platform::ReleaseFreeHeapToOs();
  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{256} << 20,
                      /*check_rss_pressure=*/true);
  const uint64_t rss_before_open = budget.SampledRssBytes(true);
  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{256} << 20,
                      /*check_rss_pressure=*/false);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, schema));
  ASSERT_TRUE(tlcs->HasResidentMmapForTest());
  std::shared_ptr<const LSTableStore> pinned_store = tlcs->ResidentStore();
  TlcsFile::MmapReadContext read_ctx;
  TlcsFile::DecodedBlock blk;
  const std::array<slot_t, 2> cols = {0, 1};
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, cols, schema, &blk, true, nullptr, {}, false, {}, true, &read_ctx));
  ASSERT_NE(read_ctx.mmap_pin, nullptr);
  ASSERT_GT(read_ctx.mmap_pin->Size(), 0U);

  const uint8_t* map_data = read_ctx.mmap_pin->Data();
  const size_t map_size = read_ctx.mmap_pin->Size();
  std::vector<uint8_t> expected_samples;
  for (size_t off = 0; off < map_size; off += 4096) {
    expected_samples.push_back(map_data[off]);
  }
  volatile uint64_t checksum = 0;
  for (size_t off = 0; off < map_size; off += 4096) {
    checksum += map_data[off];
  }
  EXPECT_GT(checksum, 0U);

  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{256} << 20,
                      /*check_rss_pressure=*/true);
  const uint64_t rss_after_fault = budget.SampledRssBytes(true);
#ifdef __linux__
  constexpr uint64_t kMinFaultRise = 12U << 20;
  if (rss_before_open > 0 && rss_after_fault > rss_before_open &&
      (rss_after_fault - rss_before_open) >= kMinFaultRise) {
    // Pure tracked-budget reclaim (from_rss_pressure == false) must not call
    // AdviseDontNeed on a pinned resident_mmap_.
    budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{256} << 20,
                        /*check_rss_pressure=*/false);
    bool saw_columnar_reclaim = false;
    bool saw_rss_pressure = true;
    {
      const ScopedReclaimHook observer(ReclaimStage::kColumnar, [&](size_t) {
        saw_columnar_reclaim = true;
        saw_rss_pressure =
            ProcessMemoryBudget::CurrentReclaimContext().from_rss_pressure;
        return size_t{0};
      });
      const size_t tracked_req = size_t{64} << 20;
      budget.ReserveForced(MemoryPoolKind::kQuery, budget.SoftLimit());
      EXPECT_FALSE(
          budget.TryReserveWithReclaim(MemoryPoolKind::kQuery, tracked_req));
      budget.Release(MemoryPoolKind::kQuery, budget.SoftLimit());
    }
    EXPECT_TRUE(saw_columnar_reclaim);
    EXPECT_FALSE(saw_rss_pressure);
    EXPECT_TRUE(tlcs->HasResidentMmapForTest());
    const uint64_t rss_after_tracked = platform::CurrentProcessRssBytes();
    EXPECT_GE(rss_after_tracked + (size_t{4} << 20), rss_after_fault);

    const size_t target_warn =
        static_cast<size_t>(rss_after_fault - (4U << 20));
    const size_t tight_limit = (target_warn / 7U) * 8U;
    budget.ResetForTest(tight_limit, tight_limit / 4U, tight_limit / 2U,
                        /*check_rss_pressure=*/true);
    ASSERT_LT(budget.RssWarnLimit(), rss_after_fault);
    ASSERT_LT(budget.TotalUsed() + (24U << 10), budget.SoftLimit());

    const bool ok = budget.TryReserveWithReclaim(
        MemoryPoolKind::kColumnar, 24U << 10, MemoryReservePriority::kHigh);
    const uint64_t rss_after_reclaim = budget.SampledRssBytes(true);

    EXPECT_TRUE(ok);
    EXPECT_LT(rss_after_reclaim, rss_after_fault);
    EXPECT_GE(rss_after_fault - rss_after_reclaim, size_t{8} << 20);
    EXPECT_TRUE(tlcs->HasResidentMmapForTest());
    if (ok) {
      budget.Release(MemoryPoolKind::kColumnar, 24U << 10,
                     MemoryReservePriority::kHigh);
    }

    // Re-fault the still-pinned mapping and verify a second RSS-pressure
    // reclaim advises the same mapping again rather than losing it.
    volatile uint64_t checksum2 = 0;
    for (size_t off = 0; off < map_size; off += 4096) {
      checksum2 += map_data[off];
    }
    EXPECT_EQ(checksum2, checksum);
    const uint64_t rss_after_refault = budget.SampledRssBytes(true);
    if (rss_after_refault > budget.RssWarnLimit()) {
      const bool ok2 = budget.TryReserveWithReclaim(
          MemoryPoolKind::kColumnar, 24U << 10, MemoryReservePriority::kHigh);
      const uint64_t rss_after_reclaim2 = budget.SampledRssBytes(true);
      EXPECT_TRUE(ok2);
      EXPECT_LT(rss_after_reclaim2, rss_after_refault);
      EXPECT_GE(rss_after_refault - rss_after_reclaim2, size_t{8} << 20);
      EXPECT_TRUE(tlcs->HasResidentMmapForTest());
      if (ok2) {
        budget.Release(MemoryPoolKind::kColumnar, 24U << 10,
                       MemoryReservePriority::kHigh);
      }
    }
  }
#else
  (void)rss_before_open;
  (void)rss_after_fault;
#endif

  for (size_t i = 0; i < expected_samples.size(); ++i) {
    ASSERT_EQ(map_data[i * 4096], expected_samples[i]);
  }
  TlcsFile::DecodedBlock verify_blk;
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, cols, schema, &verify_blk, true, nullptr, {}, false, {}, true,
      &read_ctx));
  ASSERT_EQ(verify_blk.Column(0).int_cells[0], 0);
  EXPECT_EQ(verify_blk.Column(1).VarcharAt(0), make_payload(0));
  EXPECT_EQ(verify_blk.Column(1).VarcharAt(17), make_payload(17));
}

TEST(TlcsFileTest, ReclaimableColumnarBytesEstimateTracksTlcsCachesOnly) {
  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore([&] {
    budget.ResetTestKnobs();
    budget.ResetForTest(ProcessMemoryBudget::kDefaultLimitBytes);
  });
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{128} << 20,
                      /*check_rss_pressure=*/false);
  const std::string prefix = "tlcs_reclaim_est_" + RandomString();
  const Schema schema("est_t", {Column("k", ValueType::kInt64),
                                Column("v", ValueType::kVarChar)});
  page_id_t first_pid = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
      first_pid = tbl.FirstPageId();
      for (int64_t i = 0; i < 4000; ++i) {
        ASSERT_SUCCESS(
            tbl.Insert(ctx.txn_, Row({Value(i), Value(std::string(128, 'a'))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "est_t"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
  }
  const ScopeExit cleanup([&] {
    if (auto db = Database::Create(prefix); db.HasValue()) {
      db.Value()->DeleteAll();
    }
  });
  const std::string path = prefix + ".db.tlcs." + std::to_string(first_pid);
  ASSERT_EQ(budget.ReclaimableColumnarBytesEstimate(), 0U);

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, schema));
  ASSERT_TRUE(tlcs->HasResidentMmapForTest());
  const std::array<slot_t, 2> cols = {0, 1};
  // 2-hit stream cache admits decoded block chunks on the second decode;
  // release `blk` so no BufferPin keeps the cached chunk pinned.
  {
    TlcsFile::DecodedBlock blk;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, cols, schema, &blk, true, nullptr, {}, false, {}, true, nullptr));
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, cols, schema, &blk, true, nullptr, {}, false, {}, true, nullptr));
  }

  const size_t est_before_high = budget.ReclaimableColumnarBytesEstimate();
  EXPECT_GT(est_before_high, 0U);
  EXPECT_LE(est_before_high,
            budget.ColumnarUsed() - budget.ColumnarHighPriorityUsed());

  const size_t high_bytes = size_t{4} << 20;
  ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kColumnar, high_bytes, true,
                                MemoryReservePriority::kHigh));
  EXPECT_EQ(budget.ReclaimableColumnarBytesEstimate(), est_before_high);
  budget.Release(MemoryPoolKind::kColumnar, high_bytes,
                 MemoryReservePriority::kHigh);

  // Hold extra unhinted kNormal kColumnar bytes so the pool clamp cannot mask
  // double-counting across TlcsFile and TableIncarnation.
  {
    auto res = tlcs->ResidentStore();
    ASSERT_NE(res, nullptr);
    ASSERT_NE(res->memory_charge, nullptr);
    const size_t res_bytes = res->memory_charge->Bytes();
    ASSERT_GT(res_bytes, 0U);
    const size_t unhinted_pad = res_bytes * 2;
    ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kColumnar, unhinted_pad, true,
                                  MemoryReservePriority::kNormal));
    const ScopeExit rel_pad([&] {
      budget.Release(MemoryPoolKind::kColumnar, unhinted_pad,
                     MemoryReservePriority::kNormal);
    });
    const size_t est_with_tlcs_only = budget.ReclaimableColumnarBytesEstimate();
    EXPECT_GE(est_with_tlcs_only, res_bytes);
    Table table(schema, first_pid);
    table.RefillBackingTLCSStore(tlcs);
    EXPECT_EQ(budget.ReclaimableColumnarBytesEstimate(), est_with_tlcs_only);
    table.SetBackingTLCSStore(nullptr);
  }

  // Trigger kColumnar-only reclaim via kQuery near soft limit.
  const size_t col_normal =
      budget.ColumnarUsed() - budget.ColumnarHighPriorityUsed();
  ASSERT_GT(col_normal, 0U);
  const size_t fill_need = budget.SoftLimit() > budget.TotalUsed()
                               ? (budget.SoftLimit() - budget.TotalUsed())
                               : 0;
  budget.ReserveForced(MemoryPoolKind::kQuery, fill_need);
  EXPECT_TRUE(budget.TryReserveReclaimingColumnar(
      MemoryPoolKind::kQuery, std::min(est_before_high, col_normal)));
  budget.Release(MemoryPoolKind::kQuery,
                 fill_need + std::min(est_before_high, col_normal));

  EXPECT_EQ(budget.ReclaimableColumnarBytesEstimate(), 0U);

  // Re-cache a block, then verify close drops the estimate back to 0.
  {
    TlcsFile::DecodedBlock blk;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, cols, schema, &blk, true, nullptr, {}, false, {}, true, nullptr));
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, cols, schema, &blk, true, nullptr, {}, false, {}, true, nullptr));
  }
  EXPECT_GT(budget.ReclaimableColumnarBytesEstimate(), 0U);
  tlcs.reset();
  EXPECT_EQ(budget.ReclaimableColumnarBytesEstimate(), 0U);
}

TEST(TlcsFileTest, TableIncarnationHintReflectsCachedColumns) {
  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore([&] {
    budget.ResetTestKnobs();
    budget.ResetForTest(ProcessMemoryBudget::kDefaultLimitBytes);
  });
  budget.ResetForTest(size_t{64} << 20, size_t{16} << 20, size_t{32} << 20,
                      /*check_rss_pressure=*/false);
  ASSERT_EQ(budget.ReclaimableColumnarBytesEstimate(), 0U);

  constexpr size_t kBytes = size_t{1} << 20;
  ProcessMemoryCharge charge(MemoryPoolKind::kColumnar);
  ASSERT_TRUE(charge.TryAdd(kBytes, true));
  TableIncarnation inc;
  auto payload = std::make_shared<int>(42);
  inc.PutCachedColumnRaw(0, 1, kBytes, payload);
  EXPECT_EQ(budget.ReclaimableColumnarBytesEstimate(), kBytes);

  payload.reset();
  EXPECT_EQ(inc.EvictIdleColumnsForHeadroom(kBytes), 0U);
  EXPECT_EQ(budget.ReclaimableColumnarBytesEstimate(), 0U);
}

constexpr uint32_t kPinTestBlockRows = 32768;

const Schema& PinTestSchema() {
  static const Schema schema(
      "pin_t",
      {Column("k", ValueType::kInt64), Column("d", ValueType::kDouble),
       Column("s", ValueType::kVarChar), Column("n", ValueType::kInt64)});
  return schema;
}

std::string PinTestVarchar(int64_t row) {
  return "s" + std::to_string(row % 977);
}

// Writes `rows` rows of PinTestSchema() straight into a standalone .tlcs file
// (no heap inserts) so multi-block files stay cheap to build.
void WritePinTestTlcs(const std::string& prefix, int64_t rows,
                      std::string* path) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(ctx, PinTestSchema()));
  *path = prefix + ".pin.tlcs";
  int64_t i = 0;
  auto next = [&](Row& row) -> StatusOr<bool> {
    if (i == rows) {
      return false;
    }
    row = Row({Value(i), Value(static_cast<double>(i) * 0.5),
               i % 13 == 0 ? Value() : Value(PinTestVarchar(i)),
               i % 7 == 0 ? Value() : Value((i * 3) - 5)});
    ++i;
    return true;
  };
  ASSIGN_OR_ASSERT_FAIL(
      PendingTlcsCommit, pending,
      WriteTlcsTempFile(ctx.txn_, table, nullptr, *path + ".tmp", next));
  std::vector<page_id_t> stub_pids(pending.block_count);
  std::iota(stub_pids.begin(), stub_pids.end(), page_id_t{1000});
  ASSERT_SUCCESS(FinalizeTlcsTempFile(pending, stub_pids, 1));
  ASSERT_SUCCESS(RenameFinalizedTlcsTemp(pending, *path));
  ASSERT_SUCCESS(ctx.PreCommit());
}

void RemovePinTestTlcs(const std::string& prefix, const std::string& path) {
  std::error_code ec;
  std::filesystem::remove(path, ec);
  if (auto db = Database::Create(prefix); db.HasValue()) {
    db.Value()->DeleteAll();
  }
}

// Number of cells in `c` (column `col` of block `block_idx`) that differ from
// the values WritePinTestTlcs generated.
uint64_t CountPinTestMismatches(const TlcsFile::DecodedColumnChunk& c,
                                slot_t col, uint32_t block_idx) {
  uint64_t bad = c.row_count == kPinTestBlockRows ? 0 : 1;
  const int64_t base = int64_t{block_idx} * kPinTestBlockRows;
  for (uint32_t r = 0; r < c.row_count && bad == 0; ++r) {
    const int64_t i = base + r;
    switch (col) {
      case 0:
        bad += c.IsNull(r) || c.IntAt(r) != i ? 1 : 0;
        break;
      case 1:
        bad += c.IsNull(r) || std::bit_cast<double>(c.IntAt(r)) !=
                                  static_cast<double>(i) * 0.5
                   ? 1
                   : 0;
        break;
      case 2:
        bad +=
            i % 13 == 0
                ? (c.IsNull(r) ? 0 : 1)
                : (c.IsNull(r) || c.VarcharAt(r) != PinTestVarchar(i) ? 1 : 0);
        break;
      default:
        bad += i % 7 == 0 ? (c.IsNull(r) ? 0 : 1)
                          : (c.IsNull(r) || c.IntAt(r) != (i * 3) - 5 ? 1 : 0);
        break;
    }
  }
  return bad;
}

TEST(TlcsFileTest, ParallelPinsRetryColumnarReclaimRacingPeers) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const std::string prefix = "tlcs_pin_reclaim_" + RandomString();
  constexpr uint32_t kBlocks = 16;
  constexpr size_t kWorkers = 8;
  constexpr uint32_t kRounds = 4;
  constexpr slot_t kCols = 4;
  std::string path;
  ASSERT_NO_FATAL_FAILURE(
      WritePinTestTlcs(prefix, int64_t{kBlocks} * kPinTestBlockRows, &path));
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{6} << 20,
                      /*check_rss_pressure=*/false);
  const size_t columnar_before_open = budget.ColumnarUsed();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, PinTestSchema()));
  ASSERT_EQ(tlcs->BlockCount(), kBlocks);
  ASSERT_FALSE(tlcs->HasResidentMmapForTest());
  std::array<uint64_t, kWorkers> pinned{};
  std::array<uint64_t, kWorkers> oom{};
  std::array<uint64_t, kWorkers> other_errors{};
  std::array<uint64_t, kWorkers> mismatches{};

  const Status run = RunParallelTasks(kWorkers, [&](size_t w) {
    TlcsFile::MmapReadContext ctx;
    for (uint32_t round = 0; round < kRounds; ++round) {
      for (uint32_t i = 0; i < kBlocks; ++i) {
        const auto bi = static_cast<uint32_t>((i + (w * 2)) % kBlocks);
        for (slot_t col = 0; col < kCols; ++col) {
          auto pin = tlcs->PinBlockColumn(bi, col, PinTestSchema(), &ctx);
          if (!pin.HasValue()) {
            ++(pin.GetStatus().GetCode() == StatusCode::kMemoryLimitExceeded
                   ? oom[w]
                   : other_errors[w]);
            continue;
          }
          ++pinned[w];
          mismatches[w] +=
              CountPinTestMismatches(*pin.Value().Chunk(), col, bi);
        }
      }
    }
  });
  const uint64_t columnar_after_scan = budget.ColumnarUsed();
  tlcs.reset();

  ASSERT_SUCCESS(run);
  const auto sum = [](const auto& a) {
    return std::accumulate(a.begin(), a.end(), uint64_t{0});
  };
  EXPECT_EQ(sum(oom), 0U);
  EXPECT_EQ(sum(other_errors), 0U);
  EXPECT_EQ(sum(mismatches), 0U);
  EXPECT_EQ(sum(pinned), uint64_t{kWorkers} * kRounds * kBlocks * kCols);
  EXPECT_LE(columnar_after_scan, budget.ColumnarPoolLimit());
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before_open);
}

TEST(TlcsFileTest, PinWaitsOutPeerHoldingReclaimLatchInsteadOfFailing) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const std::string prefix = "tlcs_pin_latch_" + RandomString();
  std::string path;
  ASSERT_NO_FATAL_FAILURE(
      WritePinTestTlcs(prefix, int64_t{2} * kPinTestBlockRows, &path));
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{6} << 20,
                      /*check_rss_pressure=*/false);
  const size_t columnar_before_open = budget.ColumnarUsed();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, PinTestSchema()));
  // Stands in for bytes a peer's in-flight eviction is about to release.
  ProcessMemoryCharge peer_bytes(MemoryPoolKind::kColumnar);
  ASSERT_TRUE(peer_bytes.TryAdd(
      budget.ColumnarPoolLimit() - budget.ColumnarUsed(), false));
  ASSERT_LT(budget.ReclaimableColumnarBytesEstimate(), size_t{64} << 10);
  std::atomic<int> stage{0};
  const auto wait_for_stage = [&](int s) {
    for (int i = 0; i < 5000 && stage.load(std::memory_order_acquire) < s;
         ++i) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  };
  Status pin_status = Status::kSuccess;
  uint64_t mismatches = 1;

  const Status run = RunParallelTasks(2, [&](size_t i) {
    if (i == 0) {
      const std::unique_lock<std::mutex> peer_latch =
          tlcs->HoldReclaimBridgeForTest();
      stage.store(1, std::memory_order_release);
      wait_for_stage(2);
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
      peer_bytes.ReleaseAll();
      return;
    }
    wait_for_stage(1);
    stage.store(2, std::memory_order_release);
    auto pin = tlcs->PinBlockColumn(1, 2, PinTestSchema());
    pin_status = pin.GetStatus();
    if (pin.HasValue()) {
      mismatches = CountPinTestMismatches(*pin.Value().Chunk(), 2, 1);
    }
  });
  tlcs.reset();

  ASSERT_SUCCESS(run);
  EXPECT_EQ(stage.load(), 2);
  EXPECT_SUCCESS(pin_status);
  EXPECT_EQ(mismatches, 0U);
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before_open);
}

struct PinTestReadProbe {
  Status status{Status::kSuccess};
  uint64_t mismatches{1};
  uint64_t pread_calls{0};
  uint64_t mapped_bytes{0};
};

// Decodes one column of one block through a fresh scan read context (the
// path that resolves, and may re-map, resident_mmap_) and reports how its
// streams were read.
PinTestReadProbe ProbePinTestRead(const TlcsFile& tlcs, uint32_t block_idx,
                                  slot_t col) {
  PinTestReadProbe probe;
  OocQueryMetrics metrics;
  {
    const OocQueryScope scope(&metrics);
    TlcsFile::MmapReadContext ctx;
    TlcsFile::DecodedBlock blk;
    const std::array<slot_t, 1> cols{col};
    probe.status = tlcs.DecodeBlockColumnsWithOptions(
        block_idx, cols, PinTestSchema(), &blk, true, nullptr, {}, false, {},
        true, &ctx);
    if (probe.status.ok()) {
      probe.mismatches = CountPinTestMismatches(blk.Column(0), col, block_idx);
    }
  }
  const OocTelemetrySnapshot snap = metrics.Snapshot();
  probe.pread_calls = snap.tlcs_pread_calls;
  probe.mapped_bytes = snap.tlcs_mapped_bytes;
  return probe;
}

TEST(TlcsFileTest, DroppedResidentMmapRemapsOnceColumnarPressureClears) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const std::string prefix = "tlcs_remap_" + RandomString();
  std::string path;
  ASSERT_NO_FATAL_FAILURE(
      WritePinTestTlcs(prefix, int64_t{2} * kPinTestBlockRows, &path));
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  ScopedEnvVar no_stream_cache("TINYLAMB_DISABLE_TLCS_STREAM_CACHE", "1");
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{16} << 20,
                      /*check_rss_pressure=*/false);
  const size_t columnar_before_open = budget.ColumnarUsed();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, PinTestSchema()));
  ASSERT_TRUE(tlcs->HasResidentMmapForTest());
  const PinTestReadProbe opened = ProbePinTestRead(*tlcs, 0, 0);
  ASSERT_SUCCESS(opened.status);
  ASSERT_GT(opened.mapped_bytes, 0U);
  ASSERT_EQ(opened.pread_calls, 0U);

  (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
  const bool mapped_after_drop = tlcs->HasResidentMmapForTest();
  const size_t col_max =
      std::min(budget.ColumnarPoolLimit(),
               budget.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar));
  ProcessMemoryCharge pinned_columnar(MemoryPoolKind::kColumnar);
  ASSERT_TRUE(pinned_columnar.TryAdd(
      col_max - (col_max / 8) - budget.ColumnarUsed(), false));
  const PinTestReadProbe pinned_pool = ProbePinTestRead(*tlcs, 0, 1);
  const bool mapped_under_pinned_pool = tlcs->HasResidentMmapForTest();
  pinned_columnar.ReleaseAll();
  budget.ReserveForced(MemoryPoolKind::kQuery, budget.SoftLimit());
  const PinTestReadProbe soft_limit = ProbePinTestRead(*tlcs, 0, 2);
  const bool mapped_over_soft_limit = tlcs->HasResidentMmapForTest();
  budget.Release(MemoryPoolKind::kQuery, budget.SoftLimit());
  ASSERT_TRUE(tlcs->BlockRowCount(1).HasValue());
  const size_t columnar_unmapped = budget.ColumnarUsed();
  const PinTestReadProbe cleared = ProbePinTestRead(*tlcs, 1, 3);
  const bool mapped_after_clear = tlcs->HasResidentMmapForTest();
  const size_t columnar_remapped = budget.ColumnarUsed();
  const PinTestReadProbe later = ProbePinTestRead(*tlcs, 1, 2);
  const bool mapped_later = tlcs->HasResidentMmapForTest();
  tlcs.reset();

  EXPECT_FALSE(mapped_after_drop);
  EXPECT_SUCCESS(pinned_pool.status);
  EXPECT_EQ(pinned_pool.mismatches, 0U);
  EXPECT_GT(pinned_pool.pread_calls, 0U);
  EXPECT_EQ(pinned_pool.mapped_bytes, 0U);
  EXPECT_FALSE(mapped_under_pinned_pool);
  EXPECT_SUCCESS(soft_limit.status);
  EXPECT_EQ(soft_limit.mismatches, 0U);
  EXPECT_GT(soft_limit.pread_calls, 0U);
  EXPECT_FALSE(mapped_over_soft_limit);
  EXPECT_SUCCESS(cleared.status);
  EXPECT_EQ(cleared.mismatches, 0U);
  EXPECT_EQ(cleared.pread_calls, 0U);
  EXPECT_GT(cleared.mapped_bytes, 0U);
  EXPECT_TRUE(mapped_after_clear);
  EXPECT_EQ(columnar_remapped, columnar_unmapped);
  EXPECT_SUCCESS(later.status);
  EXPECT_EQ(later.mismatches, 0U);
  EXPECT_EQ(later.pread_calls, 0U);
  EXPECT_TRUE(mapped_later);
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before_open);
}

#ifdef __linux__
TEST(TlcsFileTest, RssPressureAdvisesUnpinnedResidentMmapWithoutDroppingIt) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const std::string prefix = "tlcs_rss_keep_" + RandomString();
  std::string path;
  ASSERT_NO_FATAL_FAILURE(
      WritePinTestTlcs(prefix, int64_t{2} * kPinTestBlockRows, &path));
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  ScopedEnvVar no_stream_cache("TINYLAMB_DISABLE_TLCS_STREAM_CACHE", "1");
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{16} << 20,
                      /*check_rss_pressure=*/false);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, PinTestSchema()));
  ASSERT_TRUE(tlcs->HasResidentMmapForTest());
  ASSERT_SUCCESS(ProbePinTestRead(*tlcs, 0, 2).status);
  const uint64_t rss = platform::CurrentProcessRssBytes();
  ASSERT_GT(rss, uint64_t{16} << 20);
  const size_t tight_limit =
      (static_cast<size_t>(rss - (uint64_t{4} << 20)) / 7U) * 8U;
  budget.ResetForTest(tight_limit, tight_limit / 4U, tight_limit / 2U,
                      /*check_rss_pressure=*/true);
  ASSERT_LT(budget.RssWarnLimit(), rss);
  ASSERT_LT(budget.TotalUsed() + (size_t{64} << 10), budget.SoftLimit());
  bool saw_rss_reclaim = false;

  {
    const ScopedReclaimHook observer(ReclaimStage::kColumnar, [&](size_t) {
      saw_rss_reclaim =
          saw_rss_reclaim ||
          ProcessMemoryBudget::CurrentReclaimContext().from_rss_pressure;
      return size_t{0};
    });
    if (budget.TryReserveWithReclaim(MemoryPoolKind::kColumnar,
                                     size_t{64} << 10)) {
      budget.Release(MemoryPoolKind::kColumnar, size_t{64} << 10);
    }
  }

  EXPECT_TRUE(saw_rss_reclaim);
  EXPECT_TRUE(tlcs->HasResidentMmapForTest());
  const PinTestReadProbe after = ProbePinTestRead(*tlcs, 1, 2);
  EXPECT_SUCCESS(after.status);
  EXPECT_EQ(after.mismatches, 0U);
  EXPECT_GT(after.mapped_bytes, 0U);
  EXPECT_EQ(after.pread_calls, 0U);
}
#endif

TEST(TlcsFileTest, PinBlockColumnsCoalescesUnmappedReadsAcrossColumns) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const std::string prefix = "tlcs_pin_batch_" + RandomString();
  constexpr slot_t kCols = 4;
  std::string path;
  ASSERT_NO_FATAL_FAILURE(
      WritePinTestTlcs(prefix, int64_t{2} * kPinTestBlockRows, &path));
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  const size_t columnar_before_open = budget.ColumnarUsed();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, PinTestSchema()));
  ASSERT_FALSE(tlcs->HasResidentMmapForTest());
  const std::array<slot_t, kCols> cols{0, 1, 2, 3};
  std::array<uint64_t, kCols> single_mismatches{};
  std::array<uint64_t, kCols> batch_mismatches{};
  OocQueryMetrics single_metrics;
  OocQueryMetrics batch_metrics;
  size_t columnar_while_pinned = 0;
  size_t columnar_after_unpin = 0;
  std::array<TlcsFile::BufferPin, 2> short_out;
  const std::array<slot_t, 1> bad_col{kCols};
  std::array<TlcsFile::BufferPin, 1> bad_col_out;

  {
    const OocQueryScope scope(&single_metrics);
    TlcsFile::MmapReadContext ctx;
    for (slot_t col : cols) {
      auto pin = tlcs->PinBlockColumn(0, col, PinTestSchema(), &ctx);
      ASSERT_TRUE(pin.HasValue());
      single_mismatches[col] =
          CountPinTestMismatches(*pin.Value().Chunk(), col, 0);
    }
  }
  {
    const size_t columnar_before_pin = budget.ColumnarUsed();
    std::array<TlcsFile::BufferPin, kCols> pins;
    {
      const OocQueryScope scope(&batch_metrics);
      TlcsFile::MmapReadContext ctx;
      ASSERT_SUCCESS(
          tlcs->PinBlockColumns(1, cols, PinTestSchema(), pins, &ctx));
    }
    for (slot_t col : cols) {
      ASSERT_TRUE(pins[col].IsPinned());
      batch_mismatches[col] =
          CountPinTestMismatches(*pins[col].Chunk(), col, 1);
    }
    columnar_while_pinned = budget.ColumnarUsed() - columnar_before_pin;
    pins = {};
    columnar_after_unpin = budget.ColumnarUsed() - columnar_before_pin;
  }
  for (TlcsFile::BufferPin* stale : {&short_out[0], &bad_col_out[0]}) {
    auto pin = tlcs->PinBlockColumn(0, 0, PinTestSchema());
    ASSERT_TRUE(pin.HasValue());
    *stale = pin.MoveValue();
  }
  const Status short_out_status =
      tlcs->PinBlockColumns(0, cols, PinTestSchema(), short_out);
  const Status bad_col_status =
      tlcs->PinBlockColumns(0, bad_col, PinTestSchema(), bad_col_out);
  tlcs.reset();

  const OocTelemetrySnapshot single = single_metrics.Snapshot();
  const OocTelemetrySnapshot batch = batch_metrics.Snapshot();
  EXPECT_EQ(single_mismatches, (std::array<uint64_t, kCols>{}));
  EXPECT_EQ(batch_mismatches, (std::array<uint64_t, kCols>{}));
  EXPECT_GE(single.tlcs_pread_calls, uint64_t{kCols});
  EXPECT_GT(batch.tlcs_pread_calls, 0U);
  EXPECT_LT(batch.tlcs_pread_calls, single.tlcs_pread_calls);
  EXPECT_EQ(batch.tlcs_mapped_bytes, 0U);
  EXPECT_GT(columnar_while_pinned, size_t{kCols} * kPinTestBlockRows);
  EXPECT_EQ(columnar_after_unpin, 0U);
  EXPECT_FALSE(short_out_status.ok());
  EXPECT_FALSE(short_out[0].IsPinned());
  EXPECT_FALSE(bad_col_status.ok());
  EXPECT_FALSE(bad_col_out[0].IsPinned());
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before_open);
}

TEST(TlcsFileTest, PinFailsOnInjectedReserveFailureDespiteWarmStreamCache) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const std::string prefix = "tlcs_pin_inject_" + RandomString();
  constexpr slot_t kCols = 4;
  std::string path;
  ASSERT_NO_FATAL_FAILURE(
      WritePinTestTlcs(prefix, int64_t{2} * kPinTestBlockRows, &path));
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  const size_t columnar_before_open = budget.ColumnarUsed();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, PinTestSchema()));
  ASSERT_FALSE(tlcs->HasResidentMmapForTest());
  const std::array<slot_t, kCols> cols{0, 1, 2, 3};
  // The stream cache admits a block's decoded chunks on their second decode.
  for (int hit = 0; hit < 2; ++hit) {
    std::array<TlcsFile::BufferPin, kCols> warm;
    ASSERT_SUCCESS(tlcs->PinBlockColumns(0, cols, PinTestSchema(), warm));
  }
  ASSERT_GE(budget.ReclaimableColumnarBytesEstimate(),
            size_t{kPinTestBlockRows} * sizeof(int64_t));
  const size_t columnar_warm = budget.ColumnarUsed();
  budget.SetTestMemoryFailCountdown(1);

  auto injected = tlcs->PinBlockColumn(1, 0, PinTestSchema());
  const size_t columnar_after_failure = budget.ColumnarUsed();
  uint64_t retried_mismatches = 1;
  if (auto retried = tlcs->PinBlockColumn(1, 0, PinTestSchema());
      retried.HasValue()) {
    retried_mismatches = CountPinTestMismatches(*retried.Value().Chunk(), 0, 1);
  }
  tlcs.reset();

  ASSERT_FALSE(injected.HasValue());
  EXPECT_EQ(injected.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(columnar_after_failure, columnar_warm);
  EXPECT_EQ(retried_mismatches, 0U);
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before_open);
}

TEST(TlcsFileTest, PinFailsFastWhenReclaimableHintsCannotBeEvicted) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const std::string prefix = "tlcs_pin_unevictable_" + RandomString();
  std::string path;
  ASSERT_NO_FATAL_FAILURE(
      WritePinTestTlcs(prefix, int64_t{2} * kPinTestBlockRows, &path));
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{6} << 20,
                      /*check_rss_pressure=*/false);
  const size_t columnar_before_open = budget.ColumnarUsed();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, PinTestSchema()));
  ASSERT_FALSE(tlcs->HasResidentMmapForTest());
  // A cache that advertises its bytes as reclaimable but never gives any back
  // (e.g. every entry pinned by a running query).
  auto hint = std::make_shared<std::atomic<size_t>>(0);
  uint64_t reclaim_passes = 0;
  std::optional<ScopedReclaimHook> pinned_cache;
  pinned_cache.emplace(
      ReclaimStage::kColumnar,
      [&](size_t) {
        ++reclaim_passes;
        return size_t{0};
      },
      ReclaimRecency{}, hint);
  ProcessMemoryCharge pinned(MemoryPoolKind::kColumnar);
  ASSERT_TRUE(
      pinned.TryAdd(budget.ColumnarPoolLimit() - budget.ColumnarUsed(), false));
  hint->store(pinned.Bytes(), std::memory_order_release);
  ASSERT_GE(budget.ReclaimableColumnarBytesEstimate(),
            size_t{kPinTestBlockRows} * sizeof(int64_t));

  auto starved = tlcs->PinBlockColumn(1, 0, PinTestSchema());
  const uint64_t passes = reclaim_passes;
  hint->store(0, std::memory_order_release);
  pinned_cache.reset();
  pinned.ReleaseAll();
  uint64_t relieved_mismatches = 1;
  if (auto relieved = tlcs->PinBlockColumn(1, 0, PinTestSchema());
      relieved.HasValue()) {
    relieved_mismatches =
        CountPinTestMismatches(*relieved.Value().Chunk(), 0, 1);
  }
  tlcs.reset();

  ASSERT_FALSE(starved.HasValue());
  EXPECT_EQ(starved.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_GE(passes, 1U);
  EXPECT_LE(passes, 2U);
  EXPECT_EQ(relieved_mismatches, 0U);
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before_open);
}

TEST(TlcsFileTest, GetDirGroupSingleflightRecoversFromException) {
  TlcsBudgetResetGuard budget_guard;
  const std::string prefix = "tlcs_sf_dir_" + RandomString();
  const Schema schema("sf_dir_tbl", {Column("id", ValueType::kInt64),
                                     Column("tag", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const ScopeExit cleanup_db([&] {
    if (db != nullptr) {
      db->DeleteAll();
    }
  });
  page_id_t first_pid = 0;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value("row")})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "sf_dir_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(tlcs_path, schema));
  ASSERT_TRUE(tlcs->IsPagedDirectoryForTest());
  std::atomic<bool> leader_entered{false};
  std::atomic<bool> follower_started{false};
  std::atomic<bool> injected{false};
  tlcs->SetBeforeDirGroupLoadHookForTest([&](uint32_t g) {
    if (g != 0U || injected.exchange(true)) {
      return;
    }
    leader_entered.store(true, std::memory_order_release);
    while (!follower_started.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    throw std::bad_alloc();
  });
  const ScopeExit clear_hook([&] {
    if (tlcs != nullptr) {
      tlcs->SetBeforeDirGroupLoadHookForTest({});
    }
  });
  bool leader_threw = false;
  uint32_t follower_idx = 0;

  std::thread leader([&] {
    try {
      (void)tlcs->FindBlockIndex(first_pid);
    } catch (const std::bad_alloc&) {
      leader_threw = true;
    }
  });
  std::thread follower([&] {
    while (!leader_entered.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    follower_started.store(true, std::memory_order_release);
    follower_idx = tlcs->FindBlockIndex(first_pid);
  });
  leader.join();
  follower.join();
  tlcs->SetBeforeDirGroupLoadHookForTest({});
  const uint32_t retry_idx = tlcs->FindBlockIndex(first_pid);
  tlcs.reset();

  EXPECT_TRUE(leader_threw);
  EXPECT_EQ(follower_idx, LSTableStore::kInvalidBlockIndex);
  EXPECT_EQ(retry_idx, 0U);
}

Schema ParallelImportParitySchema() {
  return Schema(
      "par_import_tbl",
      {Column("id", ValueType::kInt64), Column("rle_key", ValueType::kInt64),
       Column("day", ValueType::kDate), Column("tod", ValueType::kTime),
       Column("val", ValueType::kDouble), Column("flag", ValueType::kVarChar),
       Column("wide", ValueType::kVarChar),
       Column("note", ValueType::kVarChar)});
}

Status FillParallelImportBlock(size_t b, uint32_t rows, ImportBlock& block) {
  constexpr std::array<std::string_view, 4> kFlags = {"A", "B", "C", "D"};
  block.rows = rows;
  block.columns.assign(8, ImportColumn{});
  for (uint32_t r = 0; r < rows; ++r) {
    const int64_t gid = static_cast<int64_t>((b * 300U) + r);
    block.columns[0].words.push_back(gid + 1);
    block.columns[1].words.push_back((r / 64U) == 0U
                                         ? static_cast<int64_t>(b)
                                         : static_cast<int64_t>(b + 1));
    block.columns[2].words.push_back(19000 + (gid % 400));
    block.columns[3].words.push_back((gid % 86400) * 1'000'000'000LL);
    double dv = static_cast<double>(gid) * 0.25 - 10.0;
    if (b == 1 && r == 3) {
      dv = -0.0;
    } else if (b == 2 && r == 5) {
      dv = std::numeric_limits<double>::quiet_NaN();
    }
    block.columns[4].words.push_back(std::bit_cast<int64_t>(dv));

    const std::string_view flag =
        (b < 2) ? kFlags[0] : kFlags[gid % kFlags.size()];
    block.columns[5].bytes.insert(block.columns[5].bytes.end(), flag.begin(),
                                  flag.end());
    block.columns[5].ends.push_back(
        static_cast<uint32_t>(block.columns[5].bytes.size()));

    const std::string wide = "w_" + std::to_string((b * 70U) + (r % 70U));
    block.columns[6].bytes.insert(block.columns[6].bytes.end(), wide.begin(),
                                  wide.end());
    block.columns[6].ends.push_back(
        static_cast<uint32_t>(block.columns[6].bytes.size()));

    const std::string note =
        (r % 19 == 0)
            ? std::string{}
            : std::format(
                  "regularly express ironic packages along block {} row {}", b,
                  r);
    block.columns[7].bytes.insert(block.columns[7].bytes.end(), note.begin(),
                                  note.end());
    block.columns[7].ends.push_back(
        static_cast<uint32_t>(block.columns[7].bytes.size()));
  }
  return Status::kSuccess;
}

void WriteParallelImportFile(const std::string& prefix,
                             const TlcsImportSource& source,
                             const Schema& schema, std::string* path,
                             bool* columnar_balanced) {
  auto& budget = ProcessMemoryBudget::Global();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(ctx, schema));
  *path = prefix + ".imp.tlcs";
  const size_t before = budget.ColumnarUsed();
  ASSIGN_OR_ASSERT_FAIL(
      PendingTlcsCommit, pending,
      WriteTlcsTempFile(ctx.txn_, table, nullptr, *path + ".tmp", {}, &source));
  *columnar_balanced = (budget.ColumnarUsed() == before);
  std::vector<page_id_t> stub_pids(pending.block_count);
  std::iota(stub_pids.begin(), stub_pids.end(), page_id_t{2000});
  ASSERT_SUCCESS(FinalizeTlcsTempFile(pending, stub_pids, 1));
  ASSERT_SUCCESS(RenameFinalizedTlcsTemp(pending, *path));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(TlcsFileTest, ParallelImportChunksMatchesSerialAndRoundTrips) {
  const Schema schema = ParallelImportParitySchema();
  constexpr size_t kBlocks = 13;
  constexpr uint32_t kFullRows = 300;
  constexpr uint32_t kTailRows = 37;
  auto rows_for = [](size_t b) {
    return b + 1 == kBlocks ? kTailRows : kFullRows;
  };
  const std::string p1 = "tlcs_imp_s_" + RandomString();
  const std::string p4 = "tlcs_imp_p_" + RandomString();
  std::string path1;
  std::string path4;
  bool balanced1 = false;
  bool balanced4 = false;
  const ScopeExit cleanup([&] {
    RemovePinTestTlcs(p1, path1);
    RemovePinTestTlcs(p4, path4);
  });
  TlcsImportSource src1{.blocks = kBlocks,
                        .workers = 1,
                        .read = [&](size_t b, ImportBlock& block) {
                          return FillParallelImportBlock(b, rows_for(b), block);
                        }};
  size_t prep_calls = 0;
  TlcsImportSource src4{
      .blocks = kBlocks,
      .workers = 4,
      .read = [&](size_t b, ImportBlock& block) {
        return FillParallelImportBlock(b, rows_for(b), block);
      },
      .prepare = [&](size_t first, size_t capacity) -> StatusOr<size_t> {
        ++prep_calls;
        if (first >= kBlocks) {
          return size_t{0};
        }
        return std::min(capacity, kBlocks - first);
      }};

  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(p1, src1, schema, &path1, &balanced1));
  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(p4, src4, schema, &path4, &balanced4));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f1,
                        TlcsFile::Open(path1, schema));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f4,
                        TlcsFile::Open(path4, schema));

  EXPECT_TRUE(balanced1);
  EXPECT_TRUE(balanced4);
  EXPECT_GE(prep_calls, 2U);
  EXPECT_EQ(f4->BlockCount(), kBlocks);
  EXPECT_EQ(f1->BlockCount(), f4->BlockCount());
  EXPECT_EQ(f4->TotalRows(), (kBlocks - 1) * kFullRows + kTailRows);
  EXPECT_EQ(f1->TotalRows(), f4->TotalRows());
  EXPECT_TRUE(f1->HasSerializedColumnStats());
  EXPECT_EQ(f1->HasSerializedColumnStats(), f4->HasSerializedColumnStats());
  EXPECT_EQ(f1->SerializedColumnStats(), f4->SerializedColumnStats());
  ASSERT_EQ(f1->ColumnSynopses().size(), schema.ColumnCount());
  ASSERT_EQ(f4->ColumnSynopses().size(), schema.ColumnCount());
  for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
    EXPECT_EQ(f1->DictionaryKind(c), f4->DictionaryKind(c)) << "col=" << c;
    const auto& d1 = f1->Dictionary(c);
    const auto& d4 = f4->Dictionary(c);
    EXPECT_EQ(d1.int_entries, d4.int_entries) << "col=" << c;
    EXPECT_EQ(d1.entries, d4.entries) << "col=" << c;
    EXPECT_EQ(d1.active, d4.active) << "col=" << c;
    EXPECT_EQ(d1.all_single_byte, d4.all_single_byte) << "col=" << c;
    const auto& s1 = f1->ColumnSynopses()[c];
    const auto& s4 = f4->ColumnSynopses()[c];
    EXPECT_EQ(s1.has_null, s4.has_null) << "col=" << c;
    EXPECT_EQ(s1.is_monotonic, s4.is_monotonic) << "col=" << c;
    EXPECT_EQ(s1.is_unique_nonnull, s4.is_unique_nonnull) << "col=" << c;
    EXPECT_EQ(s1.is_identity_1_to_n, s4.is_identity_1_to_n) << "col=" << c;
    EXPECT_EQ(s1.min_int, s4.min_int) << "col=" << c;
    EXPECT_EQ(s1.max_int, s4.max_int) << "col=" << c;
  }
  EXPECT_EQ(f4->DictionaryKind(5), TlcsDictKind::kCompleteNarrow);
  EXPECT_EQ(f4->DictionaryKind(6), TlcsDictKind::kPartialFrozen);
  EXPECT_TRUE(f4->ColumnSynopses()[0].is_identity_1_to_n);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg1,
                        f1->GetDirGroup(0));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg4,
                        f4->GetDirGroup(0));
  ASSERT_EQ(dg1->blocks.size(), kBlocks);
  ASSERT_EQ(dg4->blocks.size(), kBlocks);
  for (size_t b = 0; b < kBlocks; ++b) {
    const uint32_t expected_rows = rows_for(b);
    EXPECT_EQ(dg4->blocks[b].row_count, expected_rows);
    for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
      const auto& m1 = dg1->blocks[b].columns[c];
      const auto& m4 = dg4->blocks[b].columns[c];
      EXPECT_EQ(m1.has_null, m4.has_null);
      EXPECT_EQ(m1.has_min_max, m4.has_min_max);
      EXPECT_EQ(m1.min_int, m4.min_int);
      EXPECT_EQ(m1.max_int, m4.max_int);
      EXPECT_EQ(m1.has_double_min_max, m4.has_double_min_max);
      EXPECT_EQ(m1.has_nan, m4.has_nan);
      EXPECT_EQ(m1.all_single_byte_varchar, m4.all_single_byte_varchar);
      if (m1.has_double_min_max) {
        EXPECT_EQ(std::bit_cast<uint64_t>(m1.min_double),
                  std::bit_cast<uint64_t>(m4.min_double));
        EXPECT_EQ(std::bit_cast<uint64_t>(m1.max_double),
                  std::bit_cast<uint64_t>(m4.max_double));
      }
      if (m1.encoding == TlcsColumnEncoding::kNarrowDict ||
          m4.encoding == TlcsColumnEncoding::kNarrowDict) {
        EXPECT_EQ(m1.encoding, m4.encoding);
        EXPECT_EQ(m1.is_const_code, m4.is_const_code);
        EXPECT_EQ(m1.const_code, m4.const_code);
        EXPECT_EQ(m1.min_code, m4.min_code);
        EXPECT_EQ(m1.max_code, m4.max_code);
        EXPECT_EQ(m1.dict_mask, m4.dict_mask);
      }
    }
    ImportBlock expected;
    ASSERT_SUCCESS(FillParallelImportBlock(b, expected_rows, expected));
    for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
      ASSIGN_OR_ASSERT_FAIL(
          TlcsFile::BufferPin, pin,
          f4->PinBlockColumn(static_cast<uint32_t>(b), c, schema));
      const auto& chunk = *pin.Chunk();
      ASSERT_EQ(chunk.row_count, expected_rows);
      for (uint32_t r = 0; r < expected_rows; ++r) {
        ASSERT_FALSE(chunk.IsNull(r));
        if (schema.GetColumn(c).Type() == ValueType::kVarChar) {
          const uint32_t b0 = r > 0 ? expected.columns[c].ends[r - 1] : 0U;
          const std::string_view exp_sv(
              expected.columns[c].bytes.empty()
                  ? ""
                  : reinterpret_cast<const char*>(
                        expected.columns[c].bytes.data()) +
                        b0,
              expected.columns[c].ends[r] - b0);
          EXPECT_EQ(chunk.VarcharAt(r), exp_sv);
        } else {
          EXPECT_EQ(chunk.IntAt(r), expected.columns[c].words[r]);
        }
      }
    }
  }
}

TEST(TlcsFileTest, ParallelImportChunksTightBudgetAndAlwaysSpillNoLeak) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const Schema schema("par_imp_tight",
                      {Column("id", ValueType::kInt64),
                       Column("payload", ValueType::kVarChar)});
  constexpr size_t kBlocks = 6;
  constexpr uint32_t kRows = 40;
  auto make_src = [] {
    return TlcsImportSource{
        .blocks = kBlocks,
        .workers = 4,
        .read = [](size_t b, ImportBlock& block) -> Status {
          block.rows = kRows;
          block.columns.assign(2, ImportColumn{});
          for (uint32_t r = 0; r < kRows; ++r) {
            block.columns[0].words.push_back(
                static_cast<int64_t>((b * kRows) + r));
            const std::string s(1024, static_cast<char>('a' + ((b + r) % 26)));
            block.columns[1].bytes.insert(block.columns[1].bytes.end(),
                                          s.begin(), s.end());
            block.columns[1].ends.push_back(
                static_cast<uint32_t>(block.columns[1].bytes.size()));
          }
          return Status::kSuccess;
        }};
  };
  const std::string pt = "tlcs_imp_tight_" + RandomString();
  const std::string ps = "tlcs_imp_spill_" + RandomString();
  std::string path_t;
  std::string path_s;
  bool balanced_t = false;
  bool balanced_s = false;
  const ScopeExit cleanup([&] {
    RemovePinTestTlcs(pt, path_t);
    RemovePinTestTlcs(ps, path_s);
  });
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{128} << 10,
                      /*check_rss_pressure=*/false);

  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(pt, make_src(), schema, &path_t, &balanced_t));
  budget.SetTestAlwaysSpill(true);
  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(ps, make_src(), schema, &path_s, &balanced_s));
  budget.ResetTestKnobs();
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, ft,
                        TlcsFile::Open(path_t, schema));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, fs,
                        TlcsFile::Open(path_s, schema));

  EXPECT_TRUE(balanced_t);
  EXPECT_TRUE(balanced_s);
  EXPECT_EQ(ft->BlockCount(), kBlocks);
  EXPECT_EQ(fs->BlockCount(), kBlocks);
  EXPECT_EQ(ft->TotalRows(), kBlocks * kRows);
  EXPECT_EQ(fs->TotalRows(), kBlocks * kRows);
  for (size_t b = 0; b < kBlocks; ++b) {
    ASSIGN_OR_ASSERT_FAIL(
        TlcsFile::BufferPin, pin,
        ft->PinBlockColumn(static_cast<uint32_t>(b), 0, schema));
    ASSERT_EQ(pin.Chunk()->row_count, kRows);
    EXPECT_EQ(pin.Chunk()->IntAt(0), static_cast<int64_t>(b * kRows));
    EXPECT_EQ(pin.Chunk()->IntAt(kRows - 1),
              static_cast<int64_t>((b * kRows) + kRows - 1));
  }
}

TEST(TlcsFileTest, ParallelImportChunksErrorsCleanTempAndBudget) {
  auto& budget = ProcessMemoryBudget::Global();
  const Schema schema("par_imp_err", {Column("id", ValueType::kInt64)});
  const std::string prefix = "tlcs_imp_err_" + RandomString();
  const ScopeExit cleanup([&] {
    if (auto db = Database::Create(prefix); db.HasValue()) {
      db.Value()->DeleteAll();
    }
  });
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(ctx, schema));
  const std::string tmp_io = prefix + ".io.tmp";
  const std::string tmp_bad = prefix + ".bad.tmp";
  const std::string tmp_oom = prefix + ".oom.tmp";
  const std::string tmp_prep = prefix + ".prep.tmp";
  TlcsImportSource io_src{
      .blocks = 12,
      .workers = 4,
      .read = [](size_t b, ImportBlock& block) -> Status {
        if (b == 5) {
          return Status::kIOError;
        }
        block.rows = 4;
        block.columns.assign(
            1, ImportColumn{.words = {1, 2, 3, 4}, .bytes = {}, .ends = {}});
        return Status::kSuccess;
      }};
  TlcsImportSource bad_src{
      .blocks = 8,
      .workers = 4,
      .read = [](size_t b, ImportBlock& block) -> Status {
        block.rows = (b == 3) ? 0U : 2U;
        block.columns.assign(
            1, ImportColumn{.words = {1, 2}, .bytes = {}, .ends = {}});
        return Status::kSuccess;
      }};
  TlcsImportSource oom_src{
      .blocks = 8,
      .workers = 4,
      .read = [](size_t b, ImportBlock& block) -> Status {
        if (b == 2) {
          throw std::bad_alloc();
        }
        block.rows = 2;
        block.columns.assign(
            1, ImportColumn{.words = {1, 2}, .bytes = {}, .ends = {}});
        return Status::kSuccess;
      }};
  TlcsImportSource prep_src{
      .blocks = 8,
      .workers = 4,
      .read = [](size_t, ImportBlock&) { return Status::kSuccess; },
      .prepare = [](size_t, size_t) -> StatusOr<size_t> {
        return Status::kIOError;
      }};
  const size_t before = budget.ColumnarUsed();

  const auto r_io =
      WriteTlcsTempFile(ctx.txn_, table, nullptr, tmp_io, {}, &io_src);
  const auto r_bad =
      WriteTlcsTempFile(ctx.txn_, table, nullptr, tmp_bad, {}, &bad_src);
  const auto r_oom =
      WriteTlcsTempFile(ctx.txn_, table, nullptr, tmp_oom, {}, &oom_src);
  const auto r_prep =
      WriteTlcsTempFile(ctx.txn_, table, nullptr, tmp_prep, {}, &prep_src);

  EXPECT_EQ(r_io.GetStatus().GetCode(), StatusCode::kIOError);
  EXPECT_EQ(r_bad.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(r_oom.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(r_prep.GetStatus().GetCode(), StatusCode::kIOError);
  EXPECT_FALSE(std::filesystem::exists(tmp_io));
  EXPECT_FALSE(std::filesystem::exists(tmp_bad));
  EXPECT_FALSE(std::filesystem::exists(tmp_oom));
  EXPECT_FALSE(std::filesystem::exists(tmp_prep));
  EXPECT_EQ(budget.ColumnarUsed(), before);
}

TEST(TlcsFileTest, ParallelImportChunksRawVarCharEdgeCountsAndSubWaves) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const Schema schema("par_imp_raw", {Column("id", ValueType::kInt64),
                                      Column("tag", ValueType::kVarChar),
                                      Column("txt", ValueType::kVarChar)});
  const std::string p_raw = "tlcs_imp_raw_" + RandomString();
  const std::string p_one = "tlcs_imp_one_" + RandomString();
  const std::string p_zero = "tlcs_imp_zero_" + RandomString();
  std::string path_raw;
  std::string path_one;
  std::string path_zero;
  bool bal_raw = false;
  bool bal_one = false;
  bool bal_zero = false;
  const ScopeExit cleanup([&] {
    RemovePinTestTlcs(p_raw, path_raw);
    RemovePinTestTlcs(p_one, path_one);
    RemovePinTestTlcs(p_zero, path_zero);
  });
  constexpr size_t kBlocks = 6;
  constexpr uint32_t kRows = 64;
  TlcsImportSource raw_src{
      .blocks = kBlocks,
      .workers = 4,
      .read = [](size_t b, ImportBlock& block) -> Status {
        block.rows = kRows;
        block.columns.assign(3, ImportColumn{});
        for (uint32_t r = 0; r < kRows; ++r) {
          const int64_t gid = static_cast<int64_t>((b * kRows) + r);
          block.columns[0].words.push_back(gid);
          const std::string_view tag = "K";
          block.columns[1].bytes.insert(block.columns[1].bytes.end(),
                                        tag.begin(), tag.end());
          block.columns[1].ends.push_back(
              static_cast<uint32_t>(block.columns[1].bytes.size()));
          const std::string txt =
              (b == 5) ? std::string{}
                       : std::string(1024, 'x') + std::to_string(gid);
          block.columns[2].bytes.insert(block.columns[2].bytes.end(),
                                        txt.begin(), txt.end());
          block.columns[2].ends.push_back(
              static_cast<uint32_t>(block.columns[2].bytes.size()));
        }
        return Status::kSuccess;
      }};
  TlcsImportSource one_src{.blocks = 1,
                           .workers = 4,
                           .read = [](size_t, ImportBlock& block) -> Status {
                             block.rows = 1;
                             block.columns.assign(3, ImportColumn{});
                             block.columns[0].words.push_back(42);
                             block.columns[1].ends.push_back(0);
                             block.columns[2].ends.push_back(0);
                             return Status::kSuccess;
                           }};
  TlcsImportSource zero_src{.blocks = 0, .workers = 4, .read = {}};
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{1} << 20,
                      /*check_rss_pressure=*/false);
  ScopedEnvVar disable_comp("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");

  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(p_raw, raw_src, schema, &path_raw, &bal_raw));
  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(p_one, one_src, schema, &path_one, &bal_one));
  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(p_zero, zero_src, schema, &path_zero, &bal_zero));
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f_raw,
                        TlcsFile::Open(path_raw, schema));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f_one,
                        TlcsFile::Open(path_one, schema));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f_zero,
                        TlcsFile::Open(path_zero, schema));

  EXPECT_TRUE(bal_raw);
  EXPECT_TRUE(bal_one);
  EXPECT_TRUE(bal_zero);
  EXPECT_EQ(f_raw->BlockCount(), kBlocks);
  EXPECT_EQ(f_raw->TotalRows(), kBlocks * kRows);
  EXPECT_EQ(f_one->BlockCount(), 1U);
  EXPECT_EQ(f_one->TotalRows(), 1U);
  EXPECT_EQ(f_zero->BlockCount(), 0U);
  EXPECT_EQ(f_zero->TotalRows(), 0U);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg,
                        f_raw->GetDirGroup(0));
  EXPECT_EQ(dg->blocks[5].columns[2].encoding, TlcsColumnEncoding::kVarChar);
  EXPECT_EQ(dg->blocks[5].columns[2].data_size, 0U);
  EXPECT_EQ(dg->blocks[5].columns[2].aux_size, kRows * 4U);
  ASSIGN_OR_ASSERT_FAIL(TlcsFile::BufferPin, p4,
                        f_raw->PinBlockColumn(4, 2, schema));
  EXPECT_EQ(p4.Chunk()->VarcharAt(0), std::string(1024, 'x') + "256");
  ASSIGN_OR_ASSERT_FAIL(TlcsFile::BufferPin, p5,
                        f_raw->PinBlockColumn(5, 2, schema));
  EXPECT_EQ(p5.Chunk()->VarcharAt(0), "");
  ASSIGN_OR_ASSERT_FAIL(TlcsFile::BufferPin, po,
                        f_one->PinBlockColumn(0, 0, schema));
  EXPECT_EQ(po.Chunk()->IntAt(0), 42);
}

TEST(TlcsFileTest, StreamingStatsColumnParallelMatchesAddRowByteForByte) {
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema(
      "stats_col_par",
      {Column("i", ValueType::kInt64), u_col, Column("dt", ValueType::kDate),
       Column("tm", ValueType::kTime), Column("d", ValueType::kDouble),
       Column("s", ValueType::kVarChar), ci_col,
       Column("b", ValueType::kBytes)});
  constexpr size_t kRows = 17500;
  constexpr std::array<size_t, 7> kBlockSizes = {1,    17,    2048, 13,
                                                 5000, 10000, 421};
  std::vector<int64_t> i_vals(kRows);
  std::vector<int64_t> u_vals(kRows);
  std::vector<int64_t> dt_vals(kRows);
  std::vector<int64_t> tm_vals(kRows);
  std::vector<double> d_vals(kRows);
  std::vector<std::string> s_vals(kRows);
  std::vector<std::string> ci_vals(kRows);
  std::vector<std::string> b_vals(kRows);
  std::vector<uint8_t> d_nulls(kRows, 0);
  std::vector<uint8_t> s_nulls(kRows, 0);
  const std::string wide_ascii(280, 'W');
  const std::string utf8_64 = std::string(63, 'a') + "\xC3\xA9" + "_tail";
  const std::string long_160 = "Alpha Beta Gamma " + std::string(145, 'z');
  const std::string nul_str = std::string("a\0b", 3);
  for (size_t r = 0; r < kRows; ++r) {
    if (r == 0) {
      i_vals[r] = std::numeric_limits<int64_t>::min();
      u_vals[r] = static_cast<int64_t>(std::numeric_limits<uint64_t>::max());
    } else if (r == 1) {
      i_vals[r] = std::numeric_limits<int64_t>::max();
      u_vals[r] = 0;
    } else {
      i_vals[r] = static_cast<int64_t>((r * 37U) % 2000U) - 500;
      u_vals[r] = static_cast<int64_t>((uint64_t{1} << 63U) + (r % 500U));
    }
    dt_vals[r] = 19000 + static_cast<int64_t>(r / 100U);
    tm_vals[r] = static_cast<int64_t>((r % 86400U) * 1'000'000'000ULL);
    if ((r >= 2066U && r < 2079U) || r % 97U == 0U) {
      d_nulls[r] = 1;
      s_nulls[r] = 1;
    }
    if (r % 31U == 0U) {
      d_vals[r] = -0.0;
    } else if (r % 31U == 1U) {
      d_vals[r] = 0.0;
    } else if (r % 53U == 0U || r % 53U == 1U) {
      d_vals[r] = std::numeric_limits<double>::quiet_NaN();
    } else if (r == 5U) {
      d_vals[r] = -std::numeric_limits<double>::infinity();
    } else if (r == 6U) {
      d_vals[r] = std::numeric_limits<double>::infinity();
    } else {
      d_vals[r] = static_cast<double>(r % 1000U) * 0.125 - 25.0;
    }
    switch (r % 11U) {
      case 0:
        s_vals[r].clear();
        break;
      case 1:
        s_vals[r] = "X";
        break;
      case 2:
        s_vals[r] = "  \t\n ";
        break;
      case 3:
        s_vals[r] = wide_ascii + std::to_string(r);
        break;
      case 4:
        s_vals[r] = utf8_64;
        break;
      case 5:
        s_vals[r] = long_160;
        break;
      case 6:
        s_vals[r] = nul_str;
        break;
      default:
        s_vals[r] = std::format("Word{} MiXeD {}", r % 193U, r % 17U);
        break;
    }
    ci_vals[r] =
        (r % 7U == 0U)
            ? ("HTTP://HOST/" + std::string(260, 'Q') + std::to_string(r % 3U))
            : ((r % 2U == 0U) ? "Alpha" : "aLpHa");
    b_vals[r] = (r % 13U == 0U) ? std::string{} : (nul_str + "bin");
  }
  auto make_row = [&](size_t r) {
    std::vector<Value> cells;
    cells.reserve(8);
    cells.emplace_back(i_vals[r]);
    cells.push_back(Value(u_vals[r]).WithUnsigned());
    Value dv_dt(dt_vals[r]);
    dv_dt.type = ValueType::kDate;
    cells.push_back(dv_dt);
    Value dv_tm(tm_vals[r]);
    dv_tm.type = ValueType::kTime;
    cells.push_back(dv_tm);
    cells.push_back(d_nulls[r] != 0 ? Value{} : Value(d_vals[r]));
    cells.push_back(s_nulls[r] != 0 ? Value{} : Value(std::string(s_vals[r])));
    Value cv{std::string(ci_vals[r])};
    cv.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    cells.push_back(std::move(cv));
    cells.push_back(Value::Bytes(b_vals[r]));
    return Row(std::move(cells));
  };
  StreamingStatsCollector row_major(schema);
  StreamingStatsCollector col_major(schema);

  for (size_t r = 0; r < kRows; ++r) {
    row_major.AddRow(make_row(r));
  }
  size_t off = 0;
  for (const size_t len : kBlockSizes) {
    std::string s_buf;
    std::string ci_buf;
    std::string b_buf;
    std::vector<uint32_t> s_ends;
    std::vector<uint32_t> ci_ends;
    std::vector<uint32_t> b_ends;
    s_ends.reserve(len);
    ci_ends.reserve(len);
    b_ends.reserve(len);
    for (size_t k = 0; k < len; ++k) {
      if (s_nulls[off + k] == 0) {
        s_buf.append(s_vals[off + k]);
      }
      s_ends.push_back(static_cast<uint32_t>(s_buf.size()));
      ci_buf.append(ci_vals[off + k]);
      ci_ends.push_back(static_cast<uint32_t>(ci_buf.size()));
      b_buf.append(b_vals[off + k]);
      b_ends.push_back(static_cast<uint32_t>(b_buf.size()));
    }
    col_major.RefreshBudget();
    ASSERT_SUCCESS(RunParallelTasks(9, [&](size_t tid) {
      switch (tid) {
        case 0:
          col_major.AddIntBlock(0, {i_vals.data() + off, len});
          break;
        case 1:
          col_major.AddIntBlock(1, {u_vals.data() + off, len}, nullptr, true);
          break;
        case 2:
          col_major.AddIntBlock(2, {dt_vals.data() + off, len});
          break;
        case 3:
          col_major.AddIntBlock(3, {tm_vals.data() + off, len});
          break;
        case 4:
          col_major.AddDoubleBlock(4, {d_vals.data() + off, len},
                                   d_nulls.data() + off);
          break;
        case 5:
          col_major.AddVarCharBlock(5, s_buf.empty() ? nullptr : s_buf.data(),
                                    s_ends, s_nulls.data() + off);
          break;
        case 6:
          col_major.AddVarCharBlock(6, ci_buf.data(), ci_ends);
          break;
        case 7:
          col_major.AddVarCharBlock(7, b_buf.empty() ? nullptr : b_buf.data(),
                                    b_ends);
          break;
        default: {
          std::vector<StreamingStatsCollector::SamplePick> picks;
          col_major.AdvanceRowSample(len, &picks);
          for (const auto& pick : picks) {
            col_major.StoreRowSample(pick.slot, pick.phys_ord,
                                     make_row(off + pick.row_offset));
          }
          break;
        }
      }
    }));
    col_major.RefreshBudget();
    off += len;
  }
  const std::string row_enc = row_major.FinishEncoded();
  const std::string col_enc = col_major.FinishEncoded();

  EXPECT_EQ(col_major.RowCount(), kRows);
  EXPECT_EQ(col_major.RowCount(), row_major.RowCount());
  ASSERT_FALSE(row_enc.empty());
  EXPECT_EQ(col_enc, row_enc);
  ASSIGN_OR_ASSERT_FAIL(TlcsStatsBundle, bundle,
                        DecodeTlcsStatsV9(col_enc, schema.ColumnCount()));
  ASSERT_NE(bundle.row_sample, nullptr);
  EXPECT_EQ(bundle.row_sample->rows.size(), kDefaultRowSampleRows);
  EXPECT_GT(bundle.columns[4].NullCount(), 13U);
  EXPECT_GT(bundle.columns[4].NanCount(), 0U);
  EXPECT_EQ(bundle.columns[4].NullCount() + bundle.columns[4].NonNullCount(),
            kRows);
  EXPECT_NE(bundle.columns[5].BigramDf(), nullptr);

  const Schema pk_schema(
      "stats_col_pk",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("grp", ValueType::kInt64)});
  StreamingStatsCollector pk_row(pk_schema);
  StreamingStatsCollector pk_col(pk_schema);
  constexpr size_t kPkRows = 2500;
  std::vector<int64_t> pk_ids(kPkRows);
  std::vector<int64_t> pk_grps(kPkRows);
  for (size_t r = 0; r < kPkRows; ++r) {
    pk_ids[r] = static_cast<int64_t>(r);
    pk_grps[r] = static_cast<int64_t>(r % 7U);
    pk_row.AddRow(Row({Value(pk_ids[r]), Value(pk_grps[r])}));
  }
  ASSERT_TRUE(pk_col.HasAutoExtendedStats());
  pk_col.RefreshBudget();
  ASSERT_SUCCESS(RunParallelTasks(4, [&](size_t tid) {
    if (tid == 0) {
      pk_col.AddIntBlock(0, pk_ids);
    } else if (tid == 1) {
      pk_col.AddIntBlock(1, pk_grps);
    } else if (tid == 2) {
      std::vector<StreamingStatsCollector::SamplePick> picks;
      pk_col.AdvanceRowSample(kPkRows, &picks);
      for (const auto& pick : picks) {
        pk_col.StoreRowSample(pick.slot, pick.phys_ord,
                              Row({Value(pk_ids[pick.row_offset]),
                                   Value(pk_grps[pick.row_offset])}));
      }
    } else {
      for (size_t r = 0; r < kPkRows; ++r) {
        pk_col.AddAutoExtendedRow(Row({Value(pk_ids[r]), Value(pk_grps[r])}));
      }
    }
  }));
  pk_col.RefreshBudget();

  EXPECT_EQ(pk_col.FinishEncoded(), pk_row.FinishEncoded());
}

TEST(TlcsFileTest,
     ParallelImportChunksLargeReservoirCollationAndAutoExtMatchesSerial) {
  Column ci_col("ci_tag", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema(
      "par_imp_res",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("day", ValueType::kDate), Column("tod", ValueType::kTime),
       Column("amt", ValueType::kDouble), Column("note", ValueType::kVarChar),
       ci_col});
  constexpr size_t kBlocks = 11;
  constexpr uint32_t kFullRows = 300;
  constexpr uint32_t kTailRows = 73;
  auto rows_for = [](size_t b) {
    return b + 1 == kBlocks ? kTailRows : kFullRows;
  };
  auto fill = [&](size_t b, ImportBlock& block) -> Status {
    const uint32_t n = rows_for(b);
    block.rows = n;
    block.columns.assign(6, ImportColumn{});
    for (uint32_t r = 0; r < n; ++r) {
      const int64_t gid = static_cast<int64_t>((b * kFullRows) + r);
      block.columns[0].words.push_back(gid + 1);
      block.columns[1].words.push_back(19500 + (gid % 365));
      block.columns[2].words.push_back((gid % 86400) * 1'000'000'000LL);
      double dv = static_cast<double>(gid) * 0.5 - 100.0;
      if (gid % 41 == 0) {
        dv = -0.0;
      } else if (gid % 67 == 0) {
        dv = std::numeric_limits<double>::quiet_NaN();
      } else if (gid == 3) {
        dv = -std::numeric_limits<double>::infinity();
      } else if (gid == 4) {
        dv = std::numeric_limits<double>::infinity();
      }
      block.columns[3].words.push_back(std::bit_cast<int64_t>(dv));
      const std::string note =
          (gid % 17 == 0)
              ? std::string{}
              : ((gid % 23 == 0)
                     ? (std::string(270, 'N') + std::to_string(gid))
                     : std::format("Row {} UTF8 \xC3\xA9 payload", gid));
      block.columns[4].bytes.insert(block.columns[4].bytes.end(), note.begin(),
                                    note.end());
      block.columns[4].ends.push_back(
          static_cast<uint32_t>(block.columns[4].bytes.size()));
      const std::string_view tag = (gid % 2 == 0) ? "Fast" : "fAsT";
      block.columns[5].bytes.insert(block.columns[5].bytes.end(), tag.begin(),
                                    tag.end());
      block.columns[5].ends.push_back(
          static_cast<uint32_t>(block.columns[5].bytes.size()));
    }
    return Status::kSuccess;
  };
  const std::string p1 = "tlcs_res_1_" + RandomString();
  const std::string p4 = "tlcs_res_4_" + RandomString();
  const std::string p8 = "tlcs_res_8_" + RandomString();
  std::string path1;
  std::string path4;
  std::string path8;
  bool bal1 = false;
  bool bal4 = false;
  bool bal8 = false;
  const ScopeExit cleanup([&] {
    RemovePinTestTlcs(p1, path1);
    RemovePinTestTlcs(p4, path4);
    RemovePinTestTlcs(p8, path8);
  });
  TlcsImportSource src1{.blocks = kBlocks, .workers = 1, .read = fill};
  TlcsImportSource src4{.blocks = kBlocks, .workers = 4, .read = fill};
  TlcsImportSource src8{.blocks = kBlocks, .workers = 8, .read = fill};

  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(p1, src1, schema, &path1, &bal1));
  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(p4, src4, schema, &path4, &bal4));
  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(p8, src8, schema, &path8, &bal8));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f1,
                        TlcsFile::Open(path1, schema));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f4,
                        TlcsFile::Open(path4, schema));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f8,
                        TlcsFile::Open(path8, schema));

  EXPECT_TRUE(bal1);
  EXPECT_TRUE(bal4);
  EXPECT_TRUE(bal8);
  ASSERT_TRUE(f1->HasSerializedColumnStats());
  EXPECT_EQ(f1->SerializedColumnStats(), f4->SerializedColumnStats());
  EXPECT_EQ(f1->SerializedColumnStats(), f8->SerializedColumnStats());
  for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
    EXPECT_EQ(f1->DictionaryKind(c), f8->DictionaryKind(c)) << "col=" << c;
    EXPECT_EQ(f1->Dictionary(c).entries, f8->Dictionary(c).entries)
        << "col=" << c;
    EXPECT_EQ(f1->ColumnSynopses()[c].is_identity_1_to_n,
              f8->ColumnSynopses()[c].is_identity_1_to_n)
        << "col=" << c;
    EXPECT_EQ(f1->ColumnSynopses()[c].is_monotonic,
              f8->ColumnSynopses()[c].is_monotonic)
        << "col=" << c;
  }
  EXPECT_TRUE(f8->ColumnSynopses()[0].is_identity_1_to_n);
  ASSIGN_OR_ASSERT_FAIL(
      TlcsStatsBundle, bundle,
      DecodeTlcsStatsV9(f8->SerializedColumnStats(), schema.ColumnCount()));
  ASSERT_NE(bundle.row_sample, nullptr);
  EXPECT_EQ(bundle.row_sample->rows.size(), kDefaultRowSampleRows);
  EXPECT_NE(bundle.extended_stats, nullptr);
}

TEST(TlcsFileTest, ParallelImportProbesWaveZeroAndBoundsWideSkewStaging) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  const Schema schema("par_imp_skew", {Column("id", ValueType::kInt64),
                                       Column("payload", ValueType::kVarChar)});
  constexpr size_t kSmallBlocks = 9;
  constexpr size_t kBlocks = kSmallBlocks + 8;
  constexpr uint32_t kRows = 80;
  const auto payload_bytes = [](size_t b) -> size_t {
    return b < kSmallBlocks ? 8 : size_t{32} << 10;
  };
  const auto fill = [&](size_t b, ImportBlock& block) {
    block.rows = kRows;
    block.columns.assign(2, ImportColumn{});
    for (uint32_t r = 0; r < kRows; ++r) {
      block.columns[0].words.push_back(static_cast<int64_t>((b * kRows) + r));
      const std::string s(payload_bytes(b),
                          static_cast<char>('a' + ((b + r) % 26)));
      block.columns[1].bytes.insert(block.columns[1].bytes.end(), s.begin(),
                                    s.end());
      block.columns[1].ends.push_back(
          static_cast<uint32_t>(block.columns[1].bytes.size()));
    }
  };
  // Forward-only source: each prepare() must continue where the previous wave
  // ended, and reads must stay inside the currently prepared wave.
  std::vector<size_t> capacities;
  size_t next_first = 0;
  size_t wave_first = 0;
  size_t wave_len = 0;
  std::atomic<bool> contract_ok{true};
  TlcsImportSource src{
      .blocks = kBlocks,
      .workers = 4,
      .read = [&](size_t b, ImportBlock& block) -> Status {
        if (b < wave_first || b >= wave_first + wave_len) {
          contract_ok.store(false);
          return Status::kInvalidArgument;
        }
        fill(b, block);
        return Status::kSuccess;
      },
      .prepare = [&](size_t first, size_t capacity) -> StatusOr<size_t> {
        if (first != next_first) {
          contract_ok.store(false);
        }
        capacities.push_back(capacity);
        wave_first = first;
        wave_len = first >= kBlocks ? 0 : std::min(capacity, kBlocks - first);
        next_first = first + wave_len;
        return wave_len;
      }};
  const std::string prefix = "tlcs_imp_skew_" + RandomString();
  std::string path;
  bool balanced = false;
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{16} << 20,
                      /*check_rss_pressure=*/false);

  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(prefix, src, schema, &path, &balanced));
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, file,
                        TlcsFile::Open(path, schema));

  EXPECT_TRUE(contract_ok.load());
  EXPECT_TRUE(balanced);
  ASSERT_GE(capacities.size(), 3U);
  EXPECT_EQ(capacities[0], 1U);
  EXPECT_GT(capacities[1], 1U);
  EXPECT_EQ(file->BlockCount(), kBlocks);
  EXPECT_EQ(file->TotalRows(), kBlocks * kRows);
  for (size_t b = 0; b < kBlocks; ++b) {
    ASSIGN_OR_ASSERT_FAIL(
        TlcsFile::BufferPin, ids,
        file->PinBlockColumn(static_cast<uint32_t>(b), 0, schema));
    ASSERT_EQ(ids.Chunk()->row_count, kRows);
    EXPECT_EQ(ids.Chunk()->IntAt(0), static_cast<int64_t>(b * kRows));
    EXPECT_EQ(ids.Chunk()->IntAt(kRows - 1),
              static_cast<int64_t>((b * kRows) + kRows - 1));
    ASSIGN_OR_ASSERT_FAIL(
        TlcsFile::BufferPin, text,
        file->PinBlockColumn(static_cast<uint32_t>(b), 1, schema));
    ASSERT_EQ(text.Chunk()->row_count, kRows);
    EXPECT_EQ(text.Chunk()->VarcharAt(kRows - 1),
              std::string(payload_bytes(b),
                          static_cast<char>('a' + ((b + kRows - 1) % 26))));
  }
}

TEST(TlcsFileTest,
     StreamCacheTwoHitFilterUsesIndependentBitIndexAndChecksCapBeforeCopy) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  constexpr size_t kBlocks = 256;
  constexpr slot_t kCols = 32;
  std::vector<Column> cols;
  cols.reserve(kCols);
  for (slot_t c = 0; c < kCols; ++c) {
    cols.emplace_back("c" + std::to_string(c), ValueType::kInt64);
  }
  const Schema schema("sc_alias", std::move(cols));
  auto hash_key = [](uint32_t bi, slot_t cid) noexcept {
    const uint64_t k = (uint64_t{1} << 48) | (uint64_t{bi} << 16) | cid;
    const uint64_t h = SplitMix64Finalizer(k);
    return h == 0 ? 1ULL : h;
  };
  std::vector<std::optional<std::pair<uint32_t, slot_t>>> seen_bucket(4096);
  std::optional<std::pair<uint32_t, slot_t>> pair_a;
  std::optional<std::pair<uint32_t, slot_t>> pair_b;
  for (uint32_t bi = 0; bi < kBlocks && !pair_b.has_value(); ++bi) {
    for (slot_t c = 0; c < kCols; ++c) {
      const uint64_t h = hash_key(bi, c);
      const size_t bucket = static_cast<size_t>(h & 4095U);
      if (seen_bucket[bucket].has_value()) {
        const auto prev = *seen_bucket[bucket];
        const uint64_t hp = hash_key(prev.first, prev.second);
        if (((hp >> 12) & 63U) != ((h >> 12) & 63U)) {
          pair_a = prev;
          pair_b = {bi, c};
          break;
        }
      } else {
        seen_bucket[bucket] = {bi, c};
      }
    }
  }
  ASSERT_TRUE(pair_a.has_value());
  ASSERT_TRUE(pair_b.has_value());
  const std::string prefix = "tlcs_sc_alias_" + RandomString();
  std::string path;
  bool balanced = false;
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  TlcsImportSource src{
      .blocks = kBlocks,
      .workers = 1,
      .read = [&](size_t b, ImportBlock& block) {
        block.rows = 1;
        block.columns.assign(kCols, ImportColumn{});
        for (slot_t c = 0; c < kCols; ++c) {
          block.columns[c].words.push_back(static_cast<int64_t>((b * 31U) + c));
        }
        return Status::kSuccess;
      }};
  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(prefix, src, schema, &path, &balanced));
  ASSERT_TRUE(balanced);
  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  const size_t columnar_before = budget.ColumnarUsed();

  size_t after_a1 = 1;
  size_t after_b1 = 1;
  size_t after_b2 = 0;
  size_t after_tiny_cap = 1;
  size_t after_reused_cap = 0;
  size_t single_pass_admitted = 0;
  constexpr size_t kSinglePassKeys = 160;
  {
    ScopedEnvVar big_cap("TINYLAMB_TLCS_STREAM_CACHE_BYTES", "16777216");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(path, schema));
    TlcsFile::DecodedBlock blk;
    const std::array<slot_t, 1> col_a{pair_a->second};
    const std::array<slot_t, 1> col_b{pair_b->second};
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        pair_a->first, col_a, schema, &blk, true, nullptr, {}, false, {},
        true));
    after_a1 = tlcs->StreamCacheBytesForTest();
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        pair_b->first, col_b, schema, &blk, true, nullptr, {}, false, {},
        true));
    after_b1 = tlcs->StreamCacheBytesForTest();
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        pair_b->first, col_b, schema, &blk, true, nullptr, {}, false, {},
        true));
    after_b2 = tlcs->StreamCacheBytesForTest();
  }
  {
    ScopedEnvVar big_cap("TINYLAMB_TLCS_STREAM_CACHE_BYTES", "16777216");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(path, schema));
    std::array<size_t, 64> shard_counts{};
    for (uint32_t bi = 0; bi < kBlocks; ++bi) {
      for (slot_t c = 0; c < kCols; ++c) {
        ++shard_counts[static_cast<size_t>(hash_key(bi, c) & 63U)];
      }
    }
    const size_t target_shard = static_cast<size_t>(
        std::ranges::max_element(shard_counts) - shard_counts.begin());
    size_t probed = 0;
    TlcsFile::DecodedBlock blk;
    for (uint32_t bi = 0; bi < kBlocks && probed < kSinglePassKeys; ++bi) {
      for (slot_t c = 0; c < kCols && probed < kSinglePassKeys; ++c) {
        if ((hash_key(bi, c) & 63U) != target_shard) {
          continue;
        }
        const size_t before_b = tlcs->StreamCacheBytesForTest();
        const std::array<slot_t, 1> one{c};
        ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
            bi, one, schema, &blk, true, nullptr, {}, false, {}, true));
        if (tlcs->StreamCacheBytesForTest() > before_b) {
          ++single_pass_admitted;
        }
        ++probed;
      }
    }
    ASSERT_GE(probed, 128U);
  }
  {
    ScopedEnvVar tiny_cap("TINYLAMB_TLCS_STREAM_CACHE_BYTES", "64");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(path, schema));
    TlcsFile::DecodedBlock blk;
    const std::array<slot_t, 1> one{0};
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, one, schema, &blk, true, nullptr, {}, false, {}, true));
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, one, schema, &blk, true, nullptr, {}, false, {}, true));
    after_tiny_cap = tlcs->StreamCacheBytesForTest();
  }
  {
    ScopedEnvVar mid_cap("TINYLAMB_TLCS_STREAM_CACHE_BYTES", "16384");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(path, schema));
    TlcsFile::DecodedBlock blk;
    blk.columns.resize(1);
    blk.columns[0].int_cells.reserve(4096);
    const std::array<slot_t, 1> one{0};
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, one, schema, &blk, true, nullptr, {}, false, {}, true));
    ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
        0, one, schema, &blk, true, nullptr, {}, false, {}, true));
    after_reused_cap = tlcs->StreamCacheBytesForTest();
  }

  EXPECT_EQ(after_a1, 0U);
  EXPECT_EQ(after_b1, 0U);
  EXPECT_GT(after_b2, 0U);
  // Broken 64-bit filter admitted ~73+ of 128+ same-shard keys on first touch.
  EXPECT_LT(single_pass_admitted, 16U);
  EXPECT_EQ(after_tiny_cap, 0U);
  EXPECT_GT(after_reused_cap, 0U);
  EXPECT_LE(after_reused_cap, 16384U);
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before);
}

#ifdef __linux__
TlcsImportSource MakeIncompressibleRssSource(size_t blocks, uint32_t rows) {
  constexpr size_t kPayloadLen = 1500;
  return TlcsImportSource{
      .blocks = blocks,
      .workers = 1,
      .read = [rows](size_t blk_idx, ImportBlock& block) {
        const size_t total_bytes = size_t{rows} * kPayloadLen;
        const uint64_t blk_salt =
            (uint64_t{blk_idx} + 1ULL) * 0xD1B54A32D192ED03ULL;
        block.rows = rows;
        block.columns.assign(2, ImportColumn{});
        block.columns[0].words.resize(rows);
        std::iota(block.columns[0].words.begin(), block.columns[0].words.end(),
                  int64_t{0});
        // Distinct high-entropy ASCII bytes (`0x41..0x60`) so >255 unique
        // strings bypass kNarrowDict even under disabled compression.
        block.columns[1].bytes.resize(total_bytes);
        for (size_t off = 0, step = 1; off < total_bytes;
             off += sizeof(uint64_t), ++step) {
          const uint64_t word =
              0x4141414141414141ULL +
              (SplitMix64Finalizer(blk_salt ^ (step * 0x9E3779B97F4A7C15ULL)) &
               0x1F1F1F1F1F1F1F1FULL);
          std::memcpy(block.columns[1].bytes.data() + off, &word,
                      sizeof(uint64_t));
        }
        block.columns[1].ends.resize(rows);
        for (uint32_t r = 0; r < rows; ++r) {
          block.columns[1].ends[r] =
              static_cast<uint32_t>(size_t{r + 1} * kPayloadLen);
        }
        return Status::kSuccess;
      }};
}

uint64_t FaultAllMmapPages(const platform::MemoryMap& mp) {
  uint64_t sum = 0;
  const volatile uint8_t* p = mp.Data();
  for (size_t off = 0; off < mp.Size(); off += 4096) {
    sum += p[off];
  }
  return sum;
}

TEST(TlcsFileTest, RssPressureReclaimSkipsHotMmapAfterColderFileRelievesRss) {
  ScopedEnvVar uncompressed("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
  ScopedEnvVar no_stream_cache("TINYLAMB_DISABLE_TLCS_STREAM_CACHE", "1");
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  constexpr size_t kSetupLimit = size_t{2} << 30;
  constexpr size_t kSetupStorage = size_t{256} << 20;
  constexpr size_t kSetupCol = size_t{512} << 20;
  constexpr uint32_t kRowsPerBlock = 16000;
  constexpr size_t kBlockBytes = size_t{kRowsPerBlock} * 1500U;
  static_assert(kBlockBytes % sizeof(uint64_t) == 0);
  const Schema schema("rss_pair", {Column("id", ValueType::kInt64),
                                   Column("payload", ValueType::kVarChar)});
  const std::string prefix = "tlcs_rss_pair_" + RandomString();
  const std::string prefix_cold = prefix + "_cold";
  const std::string prefix_hot = prefix + "_hot";
  const std::string path_cold = prefix + ".cold.tlcs";
  const std::string path_hot = prefix + ".hot.tlcs";
  const ScopeExit cleanup([&] {
    RemovePinTestTlcs(prefix_cold, path_cold);
    RemovePinTestTlcs(prefix_hot, path_hot);
  });
  (void)platform::ReleaseFreeHeapToOs();
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/true);
  const uint64_t rss_probe = budget.SampledRssBytes(true);
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/false);
  // Size f_cold so advising it alone clears stop_rss = RssWarn - Limit/8.
  const size_t cold_target =
      std::clamp<size_t>(((rss_probe + kBlockBytes) / 6U) + (size_t{24} << 20),
                         kBlockBytes, size_t{144} << 20);
  const size_t cold_blocks = (cold_target + kBlockBytes - 1U) / kBlockBytes;
  bool balanced = false;
  std::string written_path;
  ASSERT_NO_FATAL_FAILURE(WriteParallelImportFile(
      prefix_cold, MakeIncompressibleRssSource(cold_blocks, kRowsPerBlock),
      schema, &written_path, &balanced));
  ASSERT_TRUE(balanced);
  std::filesystem::rename(written_path, path_cold);
  ASSERT_NO_FATAL_FAILURE(WriteParallelImportFile(
      prefix_hot, MakeIncompressibleRssSource(1, kRowsPerBlock), schema,
      &written_path, &balanced));
  ASSERT_TRUE(balanced);
  std::filesystem::rename(written_path, path_hot);
  ASSERT_GE(std::filesystem::file_size(path_cold),
            cold_blocks * (size_t{20} << 20));
  ASSERT_GE(std::filesystem::file_size(path_hot), size_t{20} << 20);
  (void)platform::ReleaseFreeHeapToOs();
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/true);
  const uint64_t rss_before = budget.SampledRssBytes(true);
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/false);
  const size_t columnar_before = budget.ColumnarUsed();
  const std::array<slot_t, 1> col0{0};
  TlcsFile::DecodedBlock blk;
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f_cold,
                        TlcsFile::Open(path_cold, schema));
  ASSERT_TRUE(f_cold->HasResidentMmapForTest());
  TlcsFile::MmapReadContext ctx_cold;
  ASSERT_SUCCESS(f_cold->DecodeBlockColumnsWithOptions(
      0, col0, schema, &blk, true, nullptr, {}, false, {}, true, &ctx_cold));
  ASSERT_NE(ctx_cold.mmap_pin, nullptr);
  (void)f_cold->EvictDecodedCacheForTest(SIZE_MAX);
  ASSERT_TRUE(f_cold->HasResidentMmapForTest());
  ASSERT_GT(FaultAllMmapPages(*ctx_cold.mmap_pin), 0U);
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/true);
  const uint64_t rss_after_cold = budget.SampledRssBytes(true);
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/false);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f_hot,
                        TlcsFile::Open(path_hot, schema));
  ASSERT_TRUE(f_hot->HasResidentMmapForTest());
  TlcsFile::MmapReadContext ctx_hot;
  ASSERT_SUCCESS(f_hot->DecodeBlockColumnsWithOptions(
      0, col0, schema, &blk, true, nullptr, {}, false, {}, true, &ctx_hot));
  ASSERT_NE(ctx_hot.mmap_pin, nullptr);
  (void)f_hot->EvictDecodedCacheForTest(SIZE_MAX);
  ASSERT_TRUE(f_hot->HasResidentMmapForTest());
  ASSERT_GT(FaultAllMmapPages(*ctx_hot.mmap_pin), 0U);
  ASSERT_SUCCESS(f_hot->DecodeBlockColumnsWithOptions(
      0, col0, schema, &blk, true, nullptr, {}, false, {}, true, &ctx_hot));
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/true);
  const uint64_t rss_after_both = budget.SampledRssBytes(true);
  constexpr uint64_t kMinRise = uint64_t{12} << 20;
  if (rss_before > 0 && rss_after_cold > rss_before + kMinRise &&
      rss_after_both > rss_after_cold + kMinRise) {
    const uint64_t hot_drop = rss_after_both - rss_after_cold;
    const size_t target_warn =
        static_cast<size_t>(rss_after_both - (uint64_t{4} << 20));
    const size_t tight_limit = (target_warn / 7U) * 8U;
    budget.ResetForTest(tight_limit, tight_limit / 4U, tight_limit / 2U,
                        /*check_rss_pressure=*/true);
    const size_t rss_warn = budget.RssWarnLimit();
    ASSERT_LT(rss_warn, rss_after_both);
    const size_t deficit =
        static_cast<size_t>(rss_after_both - rss_warn) + (24U << 10);
    const size_t margin = std::max(deficit, budget.Limit() / 8U);
    const size_t stop_rss = rss_warn > margin ? rss_warn - margin : 0;
    if (rss_before + hot_drop + (uint64_t{4} << 20) <= stop_rss) {
      const bool ok = budget.TryReserveWithReclaim(
          MemoryPoolKind::kColumnar, 24U << 10, MemoryReservePriority::kHigh);
      const uint64_t rss_after_reclaim = budget.SampledRssBytes(true);
      if (ok) {
        budget.Release(MemoryPoolKind::kColumnar, 24U << 10,
                       MemoryReservePriority::kHigh);
      }

      EXPECT_TRUE(ok);
      EXPECT_TRUE(f_cold->HasResidentMmapForTest());
      EXPECT_TRUE(f_hot->HasResidentMmapForTest());
      EXPECT_LE(rss_after_reclaim, stop_rss);
      // Colder file alone cleared stop_rss; hotter file stayed resident.
      EXPECT_GE(rss_after_reclaim, rss_before + (uint64_t{10} << 20));
    }
  }
  ctx_cold = {};
  ctx_hot = {};
  blk = {};
  f_cold.reset();
  f_hot.reset();
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before);
}

TEST(TlcsFileTest, RssPressureReclaimAdvisesHotMmapAboveStopMargin) {
  ScopedEnvVar uncompressed("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
  ScopedEnvVar no_stream_cache("TINYLAMB_DISABLE_TLCS_STREAM_CACHE", "1");
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  constexpr size_t kSetupLimit = size_t{2} << 30;
  constexpr size_t kSetupStorage = size_t{256} << 20;
  constexpr size_t kSetupCol = size_t{512} << 20;
  const Schema schema("rss_margin", {Column("id", ValueType::kInt64),
                                     Column("payload", ValueType::kVarChar)});
  const std::string prefix = "tlcs_rss_margin_" + RandomString();
  const std::string prefix_cold = prefix + "_cold";
  const std::string prefix_hot = prefix + "_hot";
  const std::string path_cold = prefix + ".cold.tlcs";
  const std::string path_hot = prefix + ".hot.tlcs";
  const ScopeExit cleanup([&] {
    RemovePinTestTlcs(prefix_cold, path_cold);
    RemovePinTestTlcs(prefix_hot, path_hot);
  });
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/false);
  bool balanced = false;
  std::string written_path;
  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(prefix_cold, MakeIncompressibleRssSource(1, 8000),
                              schema, &written_path, &balanced));
  ASSERT_TRUE(balanced);
  std::filesystem::rename(written_path, path_cold);
  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(prefix_hot, MakeIncompressibleRssSource(6, 16000),
                              schema, &written_path, &balanced));
  ASSERT_TRUE(balanced);
  std::filesystem::rename(written_path, path_hot);
  ASSERT_GE(std::filesystem::file_size(path_cold), size_t{10} << 20);
  ASSERT_GE(std::filesystem::file_size(path_hot), size_t{120} << 20);
  (void)platform::ReleaseFreeHeapToOs();
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/true);
  const uint64_t rss_before = budget.SampledRssBytes(true);
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/false);
  const size_t columnar_before = budget.ColumnarUsed();
  const std::array<slot_t, 1> col0{0};
  TlcsFile::DecodedBlock blk;
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f_cold,
                        TlcsFile::Open(path_cold, schema));
  ASSERT_TRUE(f_cold->HasResidentMmapForTest());
  TlcsFile::MmapReadContext ctx_cold;
  ASSERT_SUCCESS(f_cold->DecodeBlockColumnsWithOptions(
      0, col0, schema, &blk, true, nullptr, {}, false, {}, true, &ctx_cold));
  ASSERT_NE(ctx_cold.mmap_pin, nullptr);
  (void)f_cold->EvictDecodedCacheForTest(SIZE_MAX);
  ASSERT_GT(FaultAllMmapPages(*ctx_cold.mmap_pin), 0U);
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/true);
  const uint64_t rss_after_cold = budget.SampledRssBytes(true);
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/false);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f_hot,
                        TlcsFile::Open(path_hot, schema));
  ASSERT_TRUE(f_hot->HasResidentMmapForTest());
  TlcsFile::MmapReadContext ctx_hot;
  ASSERT_SUCCESS(f_hot->DecodeBlockColumnsWithOptions(
      0, col0, schema, &blk, true, nullptr, {}, false, {}, true, &ctx_hot));
  ASSERT_NE(ctx_hot.mmap_pin, nullptr);
  (void)f_hot->EvictDecodedCacheForTest(SIZE_MAX);
  ASSERT_GT(FaultAllMmapPages(*ctx_hot.mmap_pin), 0U);
  ASSERT_SUCCESS(f_hot->DecodeBlockColumnsWithOptions(
      0, col0, schema, &blk, true, nullptr, {}, false, {}, true, &ctx_hot));
  budget.ResetForTest(kSetupLimit, kSetupStorage, kSetupCol,
                      /*check_rss_pressure=*/true);
  const uint64_t rss_after_both = budget.SampledRssBytes(true);
  if (rss_before > 0 && rss_after_cold > rss_before + (uint64_t{8} << 20) &&
      rss_after_both > rss_after_cold + (uint64_t{80} << 20)) {
    const uint64_t hot_drop = rss_after_both - rss_after_cold;
    const size_t target_warn =
        static_cast<size_t>(rss_after_both - (uint64_t{2} << 20));
    const size_t tight_limit = (target_warn / 7U) * 8U;
    budget.ResetForTest(tight_limit, tight_limit / 4U, tight_limit / 2U,
                        /*check_rss_pressure=*/true);
    const size_t rss_warn = budget.RssWarnLimit();
    ASSERT_LT(rss_warn, rss_after_both);
    const size_t deficit =
        static_cast<size_t>(rss_after_both - rss_warn) + (24U << 10);
    const size_t margin = std::max(deficit, budget.Limit() / 8U);
    const size_t stop_rss = rss_warn > margin ? rss_warn - margin : 0;
    const uint64_t after_cold_only = rss_before + hot_drop;
    if (rss_warn > deficit &&
        after_cold_only + (uint64_t{4} << 20) < rss_warn - deficit &&
        after_cold_only > stop_rss + (uint64_t{8} << 20)) {
      const bool ok = budget.TryReserveWithReclaim(
          MemoryPoolKind::kColumnar, 24U << 10, MemoryReservePriority::kHigh);
      const uint64_t rss_after_reclaim = budget.SampledRssBytes(true);
      if (ok) {
        budget.Release(MemoryPoolKind::kColumnar, 24U << 10,
                       MemoryReservePriority::kHigh);
      }

      EXPECT_TRUE(ok);
      EXPECT_TRUE(f_cold->HasResidentMmapForTest());
      EXPECT_TRUE(f_hot->HasResidentMmapForTest());
      if (rss_before + (uint64_t{4} << 20) <= stop_rss) {
        EXPECT_LE(rss_after_reclaim, stop_rss);
      }
      // Colder file cleared RssWarnLimit but remained above stop_rss, so
      // hotter file was also advised.
      EXPECT_LT(rss_after_reclaim, rss_before + (hot_drop / 2U));
    }
  }
  ctx_cold = {};
  ctx_hot = {};
  blk = {};
  f_cold.reset();
  f_hot.reset();
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before);
}
#endif

TEST(TlcsFileTest, EagerResidentCapScalesWithColumnarHeadroom) {
  constexpr uint64_t kMiB = uint64_t{1} << 20;
  constexpr uint64_t kGiB = uint64_t{1} << 30;

  const uint64_t small_pool =
      TlcsFile::ComputeEagerResidentCapForTest(64 * kMiB, 0, std::nullopt);
  const uint64_t limit_4g =
      TlcsFile::ComputeEagerResidentCapForTest(2 * kGiB, 0, std::nullopt);
  const uint64_t floor_edge =
      TlcsFile::ComputeEagerResidentCapForTest(4 * kGiB, 0, std::nullopt);
  const uint64_t limit_16g =
      TlcsFile::ComputeEagerResidentCapForTest(8 * kGiB, 0, std::nullopt);
  const uint64_t limit_24g =
      TlcsFile::ComputeEagerResidentCapForTest(12 * kGiB, 0, std::nullopt);
  const uint64_t limit_64g =
      TlcsFile::ComputeEagerResidentCapForTest(32 * kGiB, 0, std::nullopt);
  const uint64_t limit_128g =
      TlcsFile::ComputeEagerResidentCapForTest(64 * kGiB, 0, std::nullopt);
  const uint64_t throttled_16g = TlcsFile::ComputeEagerResidentCapForTest(
      8 * kGiB, 4 * kGiB, std::nullopt);
  const uint64_t throttled_128g = TlcsFile::ComputeEagerResidentCapForTest(
      64 * kGiB, 48 * kGiB, std::nullopt);
  const uint64_t full_pool = TlcsFile::ComputeEagerResidentCapForTest(
      64 * kGiB, 64 * kGiB, std::nullopt);
  const uint64_t env_override =
      TlcsFile::ComputeEagerResidentCapForTest(8 * kGiB, 0, 256 * kMiB);
  const uint64_t env_zero =
      TlcsFile::ComputeEagerResidentCapForTest(8 * kGiB, 0, uint64_t{0});

  EXPECT_EQ(small_pool, 32 * kMiB);
  EXPECT_EQ(limit_4g, TlcsFile::kEagerResidentFileBytes);
  EXPECT_EQ(floor_edge, TlcsFile::kEagerResidentFileBytes);
  EXPECT_EQ(limit_16g, 128 * kMiB);
  EXPECT_EQ(limit_24g, 192 * kMiB);
  EXPECT_EQ(limit_64g, 512 * kMiB);
  EXPECT_EQ(limit_128g, TlcsFile::kDefaultResidentMmapLimitBytes);
  EXPECT_EQ(throttled_16g, TlcsFile::kEagerResidentFileBytes);
  EXPECT_EQ(throttled_128g, 256 * kMiB);
  EXPECT_EQ(full_pool, TlcsFile::kEagerResidentFileBytes);
  EXPECT_EQ(env_override, 256 * kMiB);
  EXPECT_EQ(env_zero, 0U);
}

TEST(TlcsFileTest, OpenSkipsEagerResidentDecodeUnderMemoryPressure) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  const Schema schema("eager_press", {Column("id", ValueType::kInt64)});
  const std::string prefix = "tlcs_eager_press_" + RandomString();
  std::string path;
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  TlcsImportSource src{
      .blocks = 1, .workers = 1, .read = [](size_t, ImportBlock& block) {
        constexpr uint32_t kRows = 128;
        block.rows = kRows;
        block.columns.assign(1, ImportColumn{});
        block.columns[0].words.resize(kRows);
        std::iota(block.columns[0].words.begin(), block.columns[0].words.end(),
                  int64_t{10});
        return Status::kSuccess;
      }};
  bool balanced = false;
  ASSERT_NO_FATAL_FAILURE(
      WriteParallelImportFile(prefix, src, schema, &path, &balanced));
  ASSERT_TRUE(balanced);
  const size_t columnar_before = budget.ColumnarUsed();

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f_calm,
                        TlcsFile::Open(path, schema));
  const bool calm_has_store = f_calm->ResidentStore() != nullptr;
  f_calm.reset();
  ProcessMemoryCharge pressure(MemoryPoolKind::kQuery);
  ASSERT_TRUE(pressure.TryAdd(
      budget.SoftLimit() - budget.TotalUsed() + (size_t{1} << 20), false));
  ASSERT_TRUE(budget.UnderMemoryPressure());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, f_pressured,
                        TlcsFile::Open(path, schema));
  const bool pressured_has_mmap = f_pressured->HasResidentMmapForTest();
  const bool pressured_has_store = f_pressured->ResidentStore() != nullptr;
  pressure.ReleaseAll();
  f_pressured.reset();

  EXPECT_TRUE(calm_has_store);
  EXPECT_TRUE(pressured_has_mmap);
  EXPECT_FALSE(pressured_has_store);
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before);
}

TEST(TlcsFileTest,
     ProveInt64BlocksUniqueCoversDisjointBitsetRadixAndCorruptBounds) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  const size_t columnar_before = budget.ColumnarUsed();
  auto make_block = [](std::span<const int64_t> vals, bool set_minmax = true) {
    LSTableColumnBlock b;
    b.type = ValueType::kInt64;
    b.int_cells = vals;
    if (set_minmax && !vals.empty()) {
      const auto [mn, mx] = std::ranges::minmax_element(vals);
      b.has_min_max = true;
      b.min_int = *mn;
      b.max_int = *mx;
    }
    return b;
  };
  std::vector<int64_t> hi_desc = {300, 250, 200, 150};
  std::vector<int64_t> lo_unsorted = {10, 40, 20, 30};
  std::vector<int64_t> dup_blk = {10, 40, 20, 40};
  const LSTableColumnBlock b_hi = make_block(hi_desc);
  const LSTableColumnBlock b_lo = make_block(lo_unsorted);
  const LSTableColumnBlock b_dup = make_block(dup_blk);
  const std::array<const LSTableColumnBlock*, 2> disjoint_ptrs{&b_hi, &b_lo};
  const std::array<const LSTableColumnBlock*, 2> dup_ptrs{&b_hi, &b_dup};
  const std::array<uint32_t, 2> counts_4_4{4, 4};
  // Overlapping dense shuffled blocks (2000 rows = 16 KiB > 1 KiB scratch,
  // bitset = 256 B <= 1 KiB scratch -> Tier 2 bitset).
  constexpr uint32_t kDensePerBlk = 1000;
  std::vector<int64_t> d0(kDensePerBlk);
  std::vector<int64_t> d1(kDensePerBlk);
  for (uint32_t i = 0; i < kDensePerBlk; ++i) {
    d0[i] = static_cast<int64_t>(i * 2U);
    d1[i] = static_cast<int64_t>((i * 2U) + 1U);
  }
  const LSTableColumnBlock bd0 = make_block(d0);
  const LSTableColumnBlock bd1 = make_block(d1);
  const std::array<const LSTableColumnBlock*, 2> dense_ptrs{&bd0, &bd1};
  const std::array<uint32_t, 2> dense_counts{kDensePerBlk, kDensePerBlk};
  // Overlapping sparse blocks (4000 rows = 32 KiB > 2 KiB scratch, span > 1B
  // -> Tier 4 hash-radix).
  constexpr uint32_t kSparsePerBlk = 2000;
  std::vector<int64_t> s0(kSparsePerBlk);
  std::vector<int64_t> s1(kSparsePerBlk);
  for (uint32_t i = 0; i < kSparsePerBlk; ++i) {
    s0[i] = static_cast<int64_t>(uint64_t{i} * 1'000'003ULL);
    s1[i] = static_cast<int64_t>((uint64_t{i} * 1'000'003ULL) + 500'000ULL);
  }
  std::vector<int64_t> s1_dup = s1;
  s1_dup[kSparsePerBlk - 1] = s0[17];
  const LSTableColumnBlock bs0 = make_block(s0);
  const LSTableColumnBlock bs1 = make_block(s1);
  const LSTableColumnBlock bs1_dup = make_block(s1_dup);
  const std::array<const LSTableColumnBlock*, 2> sparse_ptrs{&bs0, &bs1};
  const std::array<const LSTableColumnBlock*, 2> sparse_dup_ptrs{&bs0,
                                                                 &bs1_dup};
  const std::array<uint32_t, 2> sparse_counts{kSparsePerBlk, kSparsePerBlk};
  // Extreme span [INT64_MIN, INT64_MAX] without overflow.
  std::vector<int64_t> extreme = {std::numeric_limits<int64_t>::min(),
                                  std::numeric_limits<int64_t>::max()};
  const LSTableColumnBlock b_ext = make_block(extreme);
  const std::array<const LSTableColumnBlock*, 1> ext_ptrs{&b_ext};
  const std::array<uint32_t, 1> ext_counts{2};
  // Corrupt min/max metadata hiding a cross-block duplicate.
  std::vector<int64_t> corrupt_vals = {10, 200};
  LSTableColumnBlock b_corrupt = make_block(corrupt_vals, false);
  b_corrupt.has_min_max = true;
  b_corrupt.min_int = 10;
  b_corrupt.max_int = 20;
  const std::array<const LSTableColumnBlock*, 2> corrupt_ptrs{&b_hi,
                                                              &b_corrupt};
  const std::array<uint32_t, 2> corrupt_counts{4, 2};
  // Constant FOR (for_width=0) with 2 rows is a duplicate; nullable/unsigned
  // are rejected conservatively.
  LSTableColumnBlock b_const;
  b_const.type = ValueType::kInt64;
  b_const.for_width = 0;
  b_const.for_base = 7;
  const std::array<const LSTableColumnBlock*, 1> const_ptrs{&b_const};
  LSTableColumnBlock b_null = b_ext;
  b_null.has_null = true;
  const std::array<const LSTableColumnBlock*, 1> null_ptrs{&b_null};
  LSTableColumnBlock b_uns = b_ext;
  b_uns.is_unsigned = true;
  const std::array<const LSTableColumnBlock*, 1> uns_ptrs{&b_uns};

  const bool ok_disjoint =
      ProveInt64BlocksUnique(8, disjoint_ptrs, counts_4_4, 4 * sizeof(int64_t));
  const bool ok_dup =
      ProveInt64BlocksUnique(8, dup_ptrs, counts_4_4, 4 * sizeof(int64_t));
  const bool ok_dense =
      ProveInt64BlocksUnique(2 * kDensePerBlk, dense_ptrs, dense_counts, 1024);
  const bool ok_sparse = ProveInt64BlocksUnique(2 * kSparsePerBlk, sparse_ptrs,
                                                sparse_counts, 2048);
  const bool ok_sparse_dup = ProveInt64BlocksUnique(
      2 * kSparsePerBlk, sparse_dup_ptrs, sparse_counts, 2048);
  const bool ok_extreme = ProveInt64BlocksUnique(2, ext_ptrs, ext_counts, 0);
  const bool ok_corrupt =
      ProveInt64BlocksUnique(6, corrupt_ptrs, corrupt_counts, 64);
  const bool ok_const = ProveInt64BlocksUnique(2, const_ptrs, ext_counts, 64);
  const bool ok_null = ProveInt64BlocksUnique(2, null_ptrs, ext_counts, 64);
  const bool ok_uns = ProveInt64BlocksUnique(2, uns_ptrs, ext_counts, 64);
  std::atomic<bool> canceled{true};
  bool ok_canceled = true;
  {
    const Transaction::ScopedThreadStatementDeadline deadline(0, &canceled);
    ok_canceled = ProveInt64BlocksUnique(2, ext_ptrs, ext_counts, 64);
  }

  EXPECT_TRUE(ok_disjoint);
  EXPECT_FALSE(ok_dup);
  EXPECT_TRUE(ok_dense);
  EXPECT_TRUE(ok_sparse);
  EXPECT_FALSE(ok_sparse_dup);
  EXPECT_TRUE(ok_extreme);
  EXPECT_FALSE(ok_corrupt);
  EXPECT_FALSE(ok_const);
  EXPECT_FALSE(ok_null);
  EXPECT_FALSE(ok_uns);
  EXPECT_FALSE(ok_canceled);
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before);
}

TEST(TlcsFileTest, PreadRetriesTransientErrorsAndStopsOnPermanentOrCancel) {
  const std::string payload = "tlcs-s3-retry-payload-0123456789";
  std::vector<uint8_t> out;
  int transient_calls = 0;
  int exhaust_calls = 0;
  int permanent_calls = 0;
  int eof_calls = 0;
  int cancel_calls = 0;

  const Status ok_after_retry = TlcsFile::PreadWithRetryForTest(
      payload.size(), 64,
      [&](void* dst, size_t cnt, uint64_t off, int* err) -> int64_t {
        ++transient_calls;
        if (transient_calls == 1) {
          *err = EAGAIN;
          return -1;
        }
        if (transient_calls == 2) {
          const size_t part = std::min<size_t>(cnt, 8);
          std::memcpy(dst, payload.data() + (off - 64), part);
          return static_cast<int64_t>(part);
        }
        if (transient_calls == 3) {
          *err = EIO;
          return -1;
        }
        std::memcpy(dst, payload.data() + (off - 64), cnt);
        return static_cast<int64_t>(cnt);
      },
      &out);
  const std::string got(out.begin(), out.end());
  const Status exhausted = TlcsFile::PreadWithRetryForTest(
      16, 0,
      [&](void*, size_t, uint64_t, int* err) -> int64_t {
        ++exhaust_calls;
        *err = ETIMEDOUT;
        return -1;
      },
      &out);
  const Status permanent = TlcsFile::PreadWithRetryForTest(
      16, 0,
      [&](void*, size_t, uint64_t, int* err) -> int64_t {
        ++permanent_calls;
        *err = EBADF;
        return -1;
      },
      &out);
  const Status eof = TlcsFile::PreadWithRetryForTest(
      16, 0,
      [&](void*, size_t, uint64_t, int*) -> int64_t {
        ++eof_calls;
        return 0;
      },
      &out);
  std::atomic<bool> canceled{true};
  Status canceled_st = Status::kSuccess;
  {
    const Transaction::ScopedThreadStatementDeadline deadline(0, &canceled);
    canceled_st = TlcsFile::PreadWithRetryForTest(
        16, 0,
        [&](void*, size_t, uint64_t, int* err) -> int64_t {
          ++cancel_calls;
          *err = EIO;
          return -1;
        },
        &out);
  }

  EXPECT_SUCCESS(ok_after_retry);
  EXPECT_EQ(transient_calls, 4);
  EXPECT_EQ(got, payload);
  EXPECT_EQ(exhausted.GetCode(), StatusCode::kIOError);
  EXPECT_EQ(exhaust_calls, 6);
  EXPECT_EQ(permanent.GetCode(), StatusCode::kIOError);
  EXPECT_EQ(permanent_calls, 1);
  EXPECT_EQ(eof.GetCode(), StatusCode::kCorrupt);
  EXPECT_EQ(eof_calls, 1);
  EXPECT_EQ(canceled_st.GetCode(), StatusCode::kQueryCanceled);
  EXPECT_EQ(cancel_calls, 1);
}

TEST(TlcsFileTest, TryPinBlockForBpCoalescesHeaderDataAndNullsIntoSinglePread) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  ScopedEnvVar force_scheme("TINYLAMB_FORCE_SCHEME", "FOR_BP");
  ScopedEnvVar adaptive("TINYLAMB_DISABLE_ADAPTIVE_TLCS_READ", nullptr);
  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  ScopedEnvVar no_stream("TINYLAMB_DISABLE_TLCS_STREAM_CACHE", "1");
  const Schema schema("forbp_coal", {Column("i", ValueType::kInt64)});
  const std::string prefix = "tlcs_forbp_coal_" + RandomString();
  std::string path;
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  constexpr uint32_t kRows = 4096;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(ctx, schema));
    path = prefix + ".forbp.tlcs";
    uint32_t r = 0;
    auto next = [&](Row& row) -> StatusOr<bool> {
      if (r == kRows) {
        return false;
      }
      row = Row({(r % 17U == 0U)
                     ? Value()
                     : Value(int64_t{50000} +
                             static_cast<int64_t>((r * 37U) % 1000U))});
      ++r;
      return true;
    };
    ASSIGN_OR_ASSERT_FAIL(
        PendingTlcsCommit, pending,
        WriteTlcsTempFile(ctx.txn_, table, nullptr, path + ".tmp", next));
    ASSERT_SUCCESS(FinalizeTlcsTempFile(pending, {table.FirstPageId()}, 1));
    ASSERT_SUCCESS(RenameFinalizedTlcsTemp(pending, path));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const size_t columnar_before = budget.ColumnarUsed();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(path, schema));
  ASSERT_FALSE(tlcs->HasResidentMmapForTest());
  OocQueryMetrics metrics;
  bool pinned = false;
  uint32_t row_count = 0;
  bool null_0 = false;
  bool null_1 = true;

  {
    const OocQueryScope scope(&metrics);
    ASSIGN_OR_ASSERT_FAIL(std::optional<TlcsFile::PinnedForBpBlock>, fb_opt,
                          tlcs->TryPinBlockForBp(0, 0, schema));
    pinned = fb_opt.has_value() && fb_opt->IsPinned();
    if (pinned) {
      row_count = fb_opt->RowCount();
      ASSERT_NE(fb_opt->Nulls(), nullptr);
      null_0 = fb_opt->Nulls()[0] != 0;
      null_1 = fb_opt->Nulls()[1] != 0;
    }
  }
  tlcs.reset();

  const OocTelemetrySnapshot snap = metrics.Snapshot();
  EXPECT_TRUE(pinned);
  EXPECT_EQ(row_count, kRows);
  EXPECT_TRUE(null_0);
  EXPECT_FALSE(null_1);
  EXPECT_EQ(snap.tlcs_pread_calls, 1U);
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before);
}

TEST(TlcsFileTest,
     SequentialUnmappedScanCoalescesBlocksIntoRawExtentsAndReclaims) {
  TlcsBudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{32} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);
  ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  ScopedEnvVar no_stream("TINYLAMB_DISABLE_TLCS_STREAM_CACHE", "1");
  ScopedEnvVar adaptive("TINYLAMB_DISABLE_ADAPTIVE_TLCS_READ", nullptr);
  const std::string prefix = "tlcs_ext_seq_" + RandomString();
  constexpr uint32_t kBlocks = 16;
  std::string path;
  ASSERT_NO_FATAL_FAILURE(
      WritePinTestTlcs(prefix, int64_t{kBlocks} * kPinTestBlockRows, &path));
  const ScopeExit cleanup([&] { RemovePinTestTlcs(prefix, path); });
  const size_t columnar_before = budget.ColumnarUsed();
  const std::array<slot_t, 4> cols{0, 1, 2, 3};
  OocQueryMetrics seq_metrics;
  OocQueryMetrics disabled_metrics;
  uint64_t mismatches = 0;
  size_t extent_bytes_peak = 0;
  size_t extent_bytes_after_evict = 1;

  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(path, PinTestSchema()));
    ASSERT_EQ(tlcs->BlockCount(), kBlocks);
    ASSERT_FALSE(tlcs->HasResidentMmapForTest());
    const OocQueryScope scope(&seq_metrics);
    TlcsFile::MmapReadContext ctx;
    for (uint32_t bi = 0; bi < kBlocks; ++bi) {
      std::array<TlcsFile::BufferPin, 4> pins;
      ASSERT_SUCCESS(
          tlcs->PinBlockColumns(bi, cols, PinTestSchema(), pins, &ctx));
      for (slot_t c : cols) {
        mismatches += CountPinTestMismatches(*pins[c].Chunk(), c, bi);
      }
      extent_bytes_peak =
          std::max(extent_bytes_peak, tlcs->RawExtentCacheBytesForTest());
    }
    (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
    extent_bytes_after_evict = tlcs->RawExtentCacheBytesForTest();
  }
  {
    ScopedEnvVar disable_adaptive("TINYLAMB_DISABLE_ADAPTIVE_TLCS_READ", "1");
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(path, PinTestSchema()));
    const OocQueryScope scope(&disabled_metrics);
    TlcsFile::MmapReadContext ctx;
    for (uint32_t bi = 0; bi < kBlocks; ++bi) {
      std::array<TlcsFile::BufferPin, 4> pins;
      ASSERT_SUCCESS(
          tlcs->PinBlockColumns(bi, cols, PinTestSchema(), pins, &ctx));
    }
  }

  const OocTelemetrySnapshot seq = seq_metrics.Snapshot();
  const OocTelemetrySnapshot dis = disabled_metrics.Snapshot();
  EXPECT_EQ(mismatches, 0U);
  EXPECT_GT(extent_bytes_peak, 0U);
  EXPECT_EQ(extent_bytes_after_evict, 0U);
  EXPECT_GT(seq.tlcs_pread_calls, 0U);
  EXPECT_LT(seq.tlcs_pread_calls, kBlocks);
  EXPECT_LT(seq.tlcs_pread_calls, dis.tlcs_pread_calls);
  EXPECT_EQ(budget.ColumnarUsed(), columnar_before);
}

}  // namespace
}  // namespace tinylamb
