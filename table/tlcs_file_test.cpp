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
#include <bit>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <format>
#include <fstream>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "common/crc32c.hpp"
#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/full_scan.hpp"
#include "expression/pax_jit.hpp"
#include "index/index_schema.hpp"
#include "query/sql_engine.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_compression.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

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
      EXPECT_EQ(projected.columns[col].int_cells,
                coalesced.columns[col].int_cells);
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
  du64(1);  // first_pid
  du64(1);  // last_pid
  du64(1);  // min_pid
  du64(1);  // max_pid
  du8(1);   // pids_monotonic
  du32(0);  // stats size
  du32(0);  // four one-byte synopsis flags
  du64(0);  // min_int
  du64(0);  // max_int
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
  du32(0);  // stats size
  du32(0);  // four one-byte synopsis flags
  du64(0);  // min_int
  du64(0);  // max_int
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
    EXPECT_TRUE(tlcs->IsPagedDirectory());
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
    EXPECT_FALSE(tlcs->IsPagedDirectory());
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
    EXPECT_TRUE(tlcs->IsPagedDirectory());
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
    EXPECT_TRUE(paged_tlcs->IsPagedDirectory());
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
  ASSERT_EQ(tlcs->DictKinds().size(), 2U);
  EXPECT_EQ(tlcs->DictKinds()[0], TlcsDictKind::kCompleteNarrow);
  EXPECT_NE(tlcs->DictKinds()[1], TlcsDictKind::kCompleteNarrow);

  const std::array<slot_t, 2> proj = {0, 1};
  const std::array<uint8_t, 2> lengths_only = {1, 1};
  TlcsFile::DecodedBlock blk;
  std::vector<uint8_t> io;
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, proj, schema, &blk, /*materialize_dict_ints=*/true, &io,
      lengths_only));
  ASSERT_EQ(blk.row_count, static_cast<uint32_t>(kRows));
  EXPECT_TRUE(blk.columns[1].varchar_bytes.empty());
  for (int64_t i = 0; i < kRows; ++i) {
    const auto r = static_cast<size_t>(i);
    if (i % 10 == 0) {
      EXPECT_TRUE(blk.columns[0].IsNull(r));
    } else if (i % 10 == 1) {
      EXPECT_FALSE(blk.columns[0].IsNull(r));
      EXPECT_EQ(blk.columns[0].VarcharLength(r), 0U);
    } else {
      EXPECT_EQ(blk.columns[0].VarcharLength(r),
                std::string("cat_" + std::to_string(i % 5)).size());
    }
    const std::string expected_wide =
        "wide_payload_" + std::to_string(i) + "_extra";
    EXPECT_EQ(blk.columns[1].VarcharLength(r), expected_wide.size());
  }

  const std::array<uint32_t, 2> selected = {219, 220};
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, proj, schema, &blk, /*materialize_dict_ints=*/true, &io, {}, false,
      selected));
  EXPECT_EQ(blk.columns[1].VarcharAt(219), "wide_payload_219_extra");
  EXPECT_EQ(blk.columns[1].VarcharAt(220), "wide_payload_220_extra");
  EXPECT_EQ(blk.columns[1].varchar_bytes.size(), 44U);
  EXPECT_TRUE(blk.columns[0].IsNull(220));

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
  EXPECT_TRUE(tlcs->Dicts()[1].codes_follow_string_order);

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
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, old_image,
                              rtbl.Read(reader.txn_, first_pos));
  ASSERT_EQ(old_image, (Row{Value(int64_t{0}), Value(int64_t{0})}));

  // The compaction attempt declines instead of flattening that history.
  {
    TransactionContext compactor = db->BeginContext();
    EXPECT_EQ(db->CompactTableToTlcs(compactor, "pinned"), Status::kConflicts);
  }

  // And the pinned reader still sees the old image (old code: 999 after the
  // compaction flattened the page into a stub).
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, still_old,
                              rtbl.Read(reader.txn_, first_pos));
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

  const std::array<slot_t, 2> proj = {0, 1};
  const std::array<uint32_t, 3> sample_rows = {0, 17, 500};

  // When fsize <= budget.Limit() / 2, Open opens resident_mmap_; Evict clears
  // both resident_store_ and resident_mmap_, leaving Pread intact.
  budget.ResetForTest(std::max<size_t>(fsize * 4, size_t{32} << 20),
                      size_t{8} << 20, size_t{16} << 20,
                      /*check_rss_pressure=*/false);
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(tlcs_path, schema));
    TlcsFile::DecodedBlock gather_blk;
    ASSERT_TRUE(tlcs->TryGatherMmapFixedColumns(0, proj, sample_rows, schema,
                                                &gather_blk));
    EXPECT_EQ(gather_blk.columns[0].int_cells[1], 17);
    EXPECT_EQ(gather_blk.columns[1].int_cells[1], (17 * 7) ^ 0x5555);

    EXPECT_TRUE(tlcs->HasResidentMmapForTest());
    EXPECT_GT(tlcs->EvictDecodedCacheForTest(size_t{1} << 40), 0U);
    EXPECT_FALSE(tlcs->HasResidentMmapForTest());

    budget.SetTestAlwaysSpill(true);
    EXPECT_FALSE(tlcs->TryGatherMmapFixedColumns(0, proj, sample_rows, schema,
                                                 &gather_blk));
    EXPECT_FALSE(tlcs->HasResidentMmapForTest());
    budget.SetTestAlwaysSpill(false);

    TlcsFile::DecodedBlock pread_blk;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, proj, schema, &pread_blk));
    EXPECT_EQ(pread_blk.columns[0].int_cells[17], 17);
    EXPECT_EQ(pread_blk.columns[1].int_cells[500], (500 * 7) ^ 0x5555);

    // Once pressure clears, TryGatherMmapFixedColumns lazily re-maps.
    ASSERT_TRUE(tlcs->TryGatherMmapFixedColumns(0, proj, sample_rows, schema,
                                                &gather_blk));
    EXPECT_TRUE(tlcs->HasResidentMmapForTest());
  }

  // When fsize exceeds budget.Limit() / 2, Open skips resident_mmap_ and reads
  // via bounded Pread.
  const size_t small_limit = std::max<size_t>(fsize / 2, 1024);
  ASSERT_GT(fsize, small_limit / 2);
  budget.ResetForTest(small_limit, std::max<size_t>(small_limit / 4, 256),
                      std::max<size_t>(small_limit / 2, 512),
                      /*check_rss_pressure=*/false);
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                          TlcsFile::Open(tlcs_path, schema));
    TlcsFile::DecodedBlock gather_blk;
    EXPECT_FALSE(tlcs->TryGatherMmapFixedColumns(0, proj, sample_rows, schema,
                                                 &gather_blk));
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
    TlcsFile::DecodedBlock gather_blk;
    EXPECT_FALSE(tlcs->TryGatherMmapFixedColumns(0, proj, sample_rows, schema,
                                                 &gather_blk));
    TlcsFile::DecodedBlock pread_blk;
    ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, proj, schema, &pread_blk));
    EXPECT_EQ(pread_blk.columns[0].int_cells[17], 17);
  }

  std::unique_ptr<Database> cleanup_db = Database::Create(prefix).MoveValue();
  cleanup_db->DeleteAll();
}

TEST(TlcsFileTest, DenseIntKeyProofChecksEveryBlockAndRetriesAfterDenial) {
  TlcsBudgetResetGuard guard;
  ScopedEnvVar force_paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  auto db = Database::Create("tlcs_dense_key_" + RandomString()).MoveValue();
  Schema schema("keys_tbl", {Column("id", ValueType::kInt64),
                             Column("dup", ValueType::kInt64),
                             Column("nullable", ValueType::kInt64)});
  constexpr int64_t kRows = 40001;
  {
    auto ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t key = (kRows / 2) - i;
      // Same bounds and row count, but a duplicate across two blocks.
      const int64_t dup = i == kRows - 2 ? kRows / 2 : key;
      ASSERT_TRUE(table
                      .Insert(ctx.txn_, Row({Value(key), Value(dup),
                                             i == 10 ? Value() : Value(key)}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    auto ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "keys_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    auto ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(ctx, "keys_tbl"));
    const auto file = table.GetBackingTlcsStore();
    ASSERT_NE(file, nullptr);
    ASSERT_GT(file->BlockCount(), 1U);
    auto& budget = ProcessMemoryBudget::Global();
    const auto before = budget.QueryUsed();

    budget.SetTestMemoryFailCountdown(1);
    EXPECT_FALSE(file->VerifyDenseIntKey(0, schema, ctx.txn_));
    EXPECT_TRUE(file->VerifyDenseIntKey(0, schema, ctx.txn_));
    const auto decodes = TlcsFile::DecodeCallsForTest();
    EXPECT_TRUE(file->VerifyDenseIntKey(0, schema, ctx.txn_));
    EXPECT_EQ(TlcsFile::DecodeCallsForTest(), decodes);

    EXPECT_FALSE(file->VerifyDenseIntKey(1, schema, ctx.txn_));
    EXPECT_FALSE(file->VerifyDenseIntKey(2, schema, ctx.txn_));
    EXPECT_EQ(budget.QueryUsed(), before);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->DeleteAll();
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
  EXPECT_EQ(tlcs->FormatVersion(), 3U);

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
  EXPECT_EQ(entries[0]->integer_column.size(), static_cast<size_t>(kRows));
  EXPECT_EQ(entries[1]->integer_column.size(), static_cast<size_t>(kRows));
  for (int64_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(entries[0]->integer_column[static_cast<size_t>(i)], i);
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

    LSTableStore::LazyBlockScratch scratch;
    const LSTablePageBlock* mat3 = store->MaterializeBlockView(3, &scratch);
    ASSERT_NE(mat3, nullptr);
    for (slot_t c = 0; c < 4; ++c) {
      EXPECT_EQ(store->column_owners[c]->LazyDecodedBlockCount(), 1U);
    }
    const size_t row_base3 = 98304;
    ASSERT_EQ(mat3->row_count, static_cast<uint32_t>(kRows - row_base3));
    for (uint32_t r = 0; r < mat3->row_count; ++r) {
      const auto g = static_cast<int64_t>(row_base3 + r);
      EXPECT_FALSE(mat3->columns[0].IsNull(r));
      EXPECT_EQ(mat3->columns[0].IntAt(r), g);
      if (g % 7 == 0) {
        EXPECT_TRUE(mat3->columns[1].IsNull(r));
      } else {
        EXPECT_FALSE(mat3->columns[1].IsNull(r));
        EXPECT_EQ(mat3->columns[1].VarcharAt(r), "t_" + std::to_string(g % 5));
      }
      EXPECT_FALSE(mat3->columns[2].IsNull(r));
      EXPECT_EQ(mat3->columns[2].VarcharAt(r), "payload_" + std::to_string(g));
      if (g % 13 == 0) {
        EXPECT_TRUE(mat3->columns[3].IsNull(r));
      } else {
        EXPECT_FALSE(mat3->columns[3].IsNull(r));
        EXPECT_DOUBLE_EQ(std::bit_cast<double>(mat3->columns[3].int_cells[r]),
                         static_cast<double>(g) * 0.25);
      }
    }

    const std::array<slot_t, 2> only_02{0, 2};
    const LSTablePageBlock* mat1 =
        store->MaterializeBlockView(1, &scratch, only_02);
    ASSERT_NE(mat1, nullptr);
    EXPECT_EQ(store->column_owners[0]->LazyDecodedBlockCount(), 2U);
    EXPECT_EQ(store->column_owners[1]->LazyDecodedBlockCount(), 1U);
    EXPECT_EQ(store->column_owners[2]->LazyDecodedBlockCount(), 2U);
    EXPECT_EQ(store->column_owners[3]->LazyDecodedBlockCount(), 1U);
    EXPECT_EQ(mat1->columns[0].IntAt(5), 32768 + 5);
    EXPECT_EQ(mat1->columns[2].VarcharAt(5),
              "payload_" + std::to_string(32768 + 5));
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

    LSTableStore::LazyBlockScratch scratch;
    ASSERT_NE(lazy_store->MaterializeBlockView(1, &scratch), nullptr);
    for (slot_t c = 0; c < 4; ++c) {
      EXPECT_EQ(lazy_store->column_owners[c]->LazyDecodedBlockCount(), 1U);
    }

    std::shared_ptr<const LSTableStore> dense_store = GetOrBuildLSTableStore(
        ctx.txn_, tbl, /*allow_lazy_build=*/true, /*projection=*/nullptr,
        /*allow_block_lazy=*/false);
    ASSERT_NE(dense_store, nullptr);
    EXPECT_FALSE(dense_store->is_block_lazy);
    EXPECT_EQ(dense_store->IntegerColumn(0).size(), static_cast<size_t>(kRows));
    EXPECT_EQ(dense_store->IntegerColumn(1).size(), static_cast<size_t>(kRows));

    size_t row_base = 0;
    for (const auto& blk : dense_store->blocks) {
      for (uint32_t r = 0; r < blk.row_count; r += 137) {
        const auto g = static_cast<int64_t>(row_base + r);
        EXPECT_EQ(blk.columns[0].int_cells[r], g);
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

    auto& budget = ProcessMemoryBudget::Global();
    budget.SetColumnarPoolLimitForTest(budget.ColumnarUsed() + 64);

    LSTableStore::LazyBlockScratch scratch;
    budget.SetTestMemoryFailCountdown(1);

    EXPECT_EQ(lazy_store->MaterializeBlockView(0, &scratch), nullptr);
    EXPECT_TRUE(scratch.memory_limited);
    EXPECT_EQ(lazy_store->MaterializeBlockView(kRows, &scratch), nullptr);
    EXPECT_FALSE(scratch.memory_limited);

    const LSTablePageBlock* mat0 =
        lazy_store->MaterializeBlockView(0, &scratch);
    ASSERT_NE(mat0, nullptr);
    EXPECT_FALSE(scratch.memory_limited);
    EXPECT_FALSE(scratch.transient.empty());
    for (const auto& t : scratch.transient) {
      ASSERT_NE(t->memory_charge, nullptr);
      EXPECT_GT(t->memory_charge->Bytes(), 0U);
    }
    EXPECT_EQ(lazy_store->column_owners[0]->LazyDecodedBlockCount(), 0U);
    EXPECT_EQ(lazy_store->column_owners[1]->LazyDecodedBlockCount(), 0U);
    ASSERT_EQ(mat0->row_count, 32768U);
    EXPECT_EQ(mat0->columns[0].IntAt(0), 0);
    EXPECT_EQ(mat0->columns[0].IntAt(12345), 12345);
    EXPECT_EQ(mat0->columns[1].VarcharAt(12345), "row_12345");
    scratch.transient.clear();
  }
  db->DeleteAll();
}

TEST(TlcsFileTest, PaxNative67SchemeRoundTripAndBenchmarkSchemas) {
  const std::string prefix = "tlcs_pax_native_67_" + RandomString();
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
      ASSIGN_OR_ASSERT_FAIL(Row, r, tbl.Read(ro.txn_, inserted_pos[idx]));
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

  TlcsFile::DecodedBlock gathered;
  const std::vector<slot_t> fixed_cols = {0, 1, 2, 3, 4, 5};
  (void)tlcs->TryGatherMmapFixedColumns(0, fixed_cols, sparse_rows, schema,
                                        &gathered);
  uint32_t match_rc = 0;
  std::vector<uint32_t> match_rows;
  (void)tlcs->TryMatchCompressedVarCharContains(0, 7, "prefix_payload_2",
                                                &match_rc, &match_rows);
  EXPECT_TRUE(tlcs->GetOrComputeIntFrequencies(1, schema, true).HasValue());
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

  // PendingTlcsCommit move assignment + Abort / KeepTempFileOnDisk lifecycle.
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
    p2.KeepTempFileOnDisk();
    p2.Abort();
    std::error_code ec;
    EXPECT_TRUE(std::filesystem::exists(tmp1, ec));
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

    uint32_t rc = 0;
    std::vector<uint32_t> hits;
    for (slot_t col : {slot_t{1}, slot_t{2}, slot_t{3}, slot_t{4}}) {
      (void)tlcs->TryMatchCompressedVarCharContains(0, col, "prefix_", &rc,
                                                    &hits);
      (void)tlcs->TryMatchCompressedVarCharContains(0, col, "needle_hit_3", &rc,
                                                    &hits);
    }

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
  auto splitmix = [](uint64_t x) -> uint64_t {
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
  };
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
        const uint64_t h = splitmix(static_cast<uint64_t>((r * 131) + k));
        raw_s.push_back(static_cast<char>(1 + (h % 127)));
      }
      const uint64_t bits =
          (0x3ffULL << 52) | (splitmix(static_cast<uint64_t>(r + 7)) >> 12);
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
        EXPECT_EQ(decoded.columns.size(), 6U);

        const std::vector<slot_t> fixed_cols = {3, 5};
        TlcsFile::DecodedBlock gathered;
        std::ignore = tlcs->TryGatherMmapFixedColumns(b, fixed_cols, row_sub,
                                                      schema, &gathered);
      }

      const std::vector<uint8_t> len_only = {0, 1, 1, 0, 0, 0};
      TlcsFile::DecodedBlock decoded_len;
      std::vector<uint8_t> scratch_len;
      ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
          b, cols, schema, &decoded_len, /*materialize_dict_ints=*/true,
          &scratch_len, len_only, /*read_projected_streams_directly=*/false));
      EXPECT_EQ(decoded_len.columns.size(), 6U);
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

TEST(TlcsFileTest, FullPaxRebuildTelemetryTracksColdVsWarmReuse) {
  const std::string prefix = "tlcs_full_pax_tel_" + RandomString();
  Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble),
            Column("s", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 128;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(static_cast<double>(i)),
                                    Value("row_" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  LSTableStore::ResetFullPaxRebuildTelemetry();

  TransactionContext rctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(rctx, "t"));
  const std::vector<slot_t> proj = {0, 1};
  std::shared_ptr<const LSTableStore> store =
      BuildLSTableStore(rctx.txn_, tbl, &proj);
  ASSERT_NE(store, nullptr);

  auto cold = store->GetOrBuildFullPaxChunk(schema);
  ASSERT_NE(cold, nullptr);
  const auto after_cold = LSTableStore::GetFullPaxRebuildTelemetry();
  EXPECT_EQ(after_cold.rebuild_count, 1U);
  EXPECT_EQ(after_cold.cache_hit_count, 0U);
  EXPECT_EQ(after_cold.rebuilt_rows, static_cast<uint64_t>(kRows));
  EXPECT_GT(after_cold.rebuilt_bytes, 0U);

  auto warm = store->GetOrBuildFullPaxChunk(schema);
  ASSERT_EQ(warm.get(), cold.get());
  const auto after_warm = LSTableStore::GetFullPaxRebuildTelemetry();
  EXPECT_EQ(after_warm.rebuild_count, 1U);
  EXPECT_EQ(after_warm.cache_hit_count, 1U);

  db->DeleteAll();
}

TEST(TlcsFileTest, FullPaxChunkChargesColumnarBudgetAndRespectsLimit) {
  TlcsBudgetResetGuard budget_guard;
  const std::string prefix = "full_pax_budget_" + RandomString();
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("x", ValueType::kDouble),
            Column("s", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 128;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(static_cast<double>(i)),
                                    Value("row_" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto& budget = ProcessMemoryBudget::Global();
  TransactionContext rctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(rctx, "t"));
  const std::vector<slot_t> proj = {0, 1};
  std::shared_ptr<const LSTableStore> store =
      BuildLSTableStore(rctx.txn_, tbl, &proj);
  ASSERT_NE(store, nullptr);

  const size_t before_declined = budget.ColumnarUsed();
  budget.SetColumnarPoolLimitForTest(before_declined + 64);
  EXPECT_EQ(store->GetOrBuildFullPaxChunk(schema), nullptr);
  EXPECT_EQ(budget.ColumnarUsed(), before_declined);

  budget.SetColumnarPoolLimitForTest(size_t{256} << 20);
  const size_t before_build = budget.ColumnarUsed();
  auto built = store->GetOrBuildFullPaxChunk(schema);
  ASSERT_NE(built, nullptr);
  const size_t after_build = budget.ColumnarUsed();
  EXPECT_GE(after_build, before_build + built->Data().size());

  built.reset();
  store.reset();
  ASSERT_SUCCESS(rctx.Abort());
  db->DeleteAll();
  db.reset();
  EXPECT_LT(budget.ColumnarUsed(), after_build);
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

TEST(TlcsFileTest, All68SchemesTlcsPersistenceReopenAndSqlParity) {
  const std::string prefix = "tlcs_all68_sql_" + RandomString();
  constexpr uint32_t kN = 256;

  std::vector<int64_t> mono(kN);
  std::vector<int64_t> runs(kN);
  std::vector<int64_t> two_val(kN);
  std::vector<int64_t> skewed(kN);
  std::vector<int64_t> lanes(kN);
  std::vector<int64_t> pla_vals(kN);
  std::vector<int64_t> mod_vals(kN);
  std::vector<int64_t> sparse_vals(kN, 0);
  std::vector<uint8_t> sparse_nulls(kN, 1);
  std::vector<int64_t> const_vals(kN, 777);
  std::vector<double> dbl_vals(kN);
  std::vector<double> sfor_dbl_vals(kN);
  std::vector<std::string> vc_vals(kN);

  for (uint32_t i = 0; i < kN; ++i) {
    mono[i] = 1000 + (static_cast<int64_t>(i) * 3);
    runs[i] = 50 + (static_cast<int64_t>(i / 16) * 7);
    two_val[i] = (i % 5 == 0) ? 10 : 20;
    skewed[i] = (i % 17 == 0) ? (200 + static_cast<int64_t>(i % 7)) : 42;
    lanes[i] = (i % 2 == 0) ? (100 + (static_cast<int64_t>(i / 2) * 5))
                            : (5000 + (static_cast<int64_t>(i / 2) * 11));
    pla_vals[i] = (i < kN / 2)
                      ? (100 + (static_cast<int64_t>(i) * 3))
                      : (4000 + (static_cast<int64_t>(i - (kN / 2)) * 11));
    mod_vals[i] = (7 + (static_cast<int64_t>(i) * 11)) % 53;
    if (i % 12 == 0) {
      sparse_vals[i] = 100 + static_cast<int64_t>(i);
      sparse_nulls[i] = 0;
    }
    dbl_vals[i] = static_cast<double>(100 + (i % 97)) / 10.0;
    sfor_dbl_vals[i] = 1024.0 + static_cast<double>(i - (i % 64)) +
                       (static_cast<double>(i % 64) * 0.0001);
    vc_vals[i] = "https://example.org/order_" +
                 std::to_string(1000 + (i % 120)) + "/item";
  }

  enum class DistKind : uint8_t {
    kMono,
    kConst,
    kRuns,
    kTwoVal,
    kSkewed,
    kLanes,
    kPla,
    kMod,
    kSparse,
    kDbl,
    kSforDbl,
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
      {"BITMAP", PaxChunk::Scheme::kBitmap, DistKind::kTwoVal},
      {"XORFOR", PaxChunk::Scheme::kXorFor, DistKind::kDbl},
      {"BITWEAVE", PaxChunk::Scheme::kBitWeave, DistKind::kMono},
      {"ELIASFANO", PaxChunk::Scheme::kEliasFano, DistKind::kMono},
      {"WAVELET", PaxChunk::Scheme::kWavelet, DistKind::kMono},
      {"DELTAFOR", PaxChunk::Scheme::kDeltaFor, DistKind::kMono},
      {"DELTABITWEAVE", PaxChunk::Scheme::kDeltaBitweave, DistKind::kMono},
      {"BYTESLICE", PaxChunk::Scheme::kByteSlice, DistKind::kMono},
      {"GORILLA", PaxChunk::Scheme::kGorilla, DistKind::kDbl},
      {"FSST", PaxChunk::Scheme::kFsst, DistKind::kVarChar},
      {"PFOR", PaxChunk::Scheme::kPfor, DistKind::kMono},
      {"DDRICE", PaxChunk::Scheme::kDdRice, DistKind::kMono},
      {"CHIMP", PaxChunk::Scheme::kChimp, DistKind::kDbl},
      {"DELTAVARINT", PaxChunk::Scheme::kDeltaVarint, DistKind::kMono},
      {"ALP", PaxChunk::Scheme::kAlp, DistKind::kDbl},
      {"FRONTCODE", PaxChunk::Scheme::kFrontCode, DistKind::kVarChar},
      {"OPDICT", PaxChunk::Scheme::kOpDict, DistKind::kRuns},
      {"RLEDICT", PaxChunk::Scheme::kRleDict, DistKind::kRuns},
      {"FREQ", PaxChunk::Scheme::kFreq, DistKind::kSkewed},
      {"RLEX", PaxChunk::Scheme::kRleX, DistKind::kRuns},
      {"DICTX", PaxChunk::Scheme::kDictX, DistKind::kRuns},
      {"ARITH", PaxChunk::Scheme::kArith, DistKind::kMono},
      {"SPARSE", PaxChunk::Scheme::kSparse, DistKind::kSparse},
      {"ANSFOR", PaxChunk::Scheme::kAnsFor, DistKind::kMono},
      {"OPRLE", PaxChunk::Scheme::kOpRle, DistKind::kRuns},
      {"XORFORC", PaxChunk::Scheme::kXorForC, DistKind::kDbl},
      {"GORILLAC", PaxChunk::Scheme::kGorillaC, DistKind::kDbl},
      {"CHIMPC", PaxChunk::Scheme::kChimpC, DistKind::kDbl},
      {"PBITS", PaxChunk::Scheme::kPBitS, DistKind::kMono},
      {"INTERP", PaxChunk::Scheme::kInterp, DistKind::kMono},
      {"RLEBP", PaxChunk::Scheme::kRleBp, DistKind::kRuns},
      {"WAVELETR", PaxChunk::Scheme::kWaveletR, DistKind::kMono},
      {"DELTAPFOR", PaxChunk::Scheme::kDeltaPfor, DistKind::kMono},
      {"QPP", PaxChunk::Scheme::kQpp, DistKind::kMono},
      {"BP128", PaxChunk::Scheme::kBp128, DistKind::kMono},
      {"RLE8", PaxChunk::Scheme::kRle8, DistKind::kRuns},
      {"RLEDELTA", PaxChunk::Scheme::kRleDelta, DistKind::kMono},
      {"CHIMP128", PaxChunk::Scheme::kChimp128, DistKind::kDbl},
      {"ALPRDTANS", PaxChunk::Scheme::kAlpRdTans, DistKind::kDbl},
      {"PATAS", PaxChunk::Scheme::kPatas, DistKind::kDbl},
      {"WAH", PaxChunk::Scheme::kWah, DistKind::kTwoVal},
      {"PLA", PaxChunk::Scheme::kPla, DistKind::kPla},
      {"SIMPLE8B", PaxChunk::Scheme::kSimple8b, DistKind::kMono},
      {"RLEIDX", PaxChunk::Scheme::kRleIdx, DistKind::kRuns},
      {"STREAMVBYTE", PaxChunk::Scheme::kStreamVByte, DistKind::kMono},
      {"HUFFDICT", PaxChunk::Scheme::kHuffDict, DistKind::kRuns},
      {"D2PFOR", PaxChunk::Scheme::kD2Pfor, DistKind::kMono},
      {"SIMDFOR", PaxChunk::Scheme::kSimdFor, DistKind::kMono},
      {"DELTASIMD", PaxChunk::Scheme::kDeltaSimd, DistKind::kMono},
      {"TOPK", PaxChunk::Scheme::kTopk, DistKind::kSkewed},
      {"S4", PaxChunk::Scheme::kS4, DistKind::kMono},
      {"SFOR", PaxChunk::Scheme::kSfor, DistKind::kSforDbl},
      {"MOD", PaxChunk::Scheme::kMod, DistKind::kMod},
      {"TILEDICT", PaxChunk::Scheme::kTileDict, DistKind::kRuns},
      {"EXPFOR", PaxChunk::Scheme::kExpFor, DistKind::kDbl},
      {"SORTDICT", PaxChunk::Scheme::kSortDict, DistKind::kMono},
      {"LANES", PaxChunk::Scheme::kLane, DistKind::kLanes},
      {"POSTINGS", PaxChunk::Scheme::kPostings, DistKind::kSkewed},
      {"TEMPLATE", PaxChunk::Scheme::kTemplate, DistKind::kVarChar},
      {"DSTREAM", PaxChunk::Scheme::kDStream, DistKind::kVarChar},
      {"FASTPFOR", PaxChunk::Scheme::kFastPfor, DistKind::kMono},
      {"DELTAFASTPFOR", PaxChunk::Scheme::kDeltaFastPfor, DistKind::kMono},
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
      ASSERT_TRUE(DeserializePaxNativeBlock(cb.pax_native_bytes, &decoded))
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
          (sc.dist == DistKind::kDbl || sc.dist == DistKind::kSforDbl)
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
            case DistKind::kTwoVal:
              v = Value(two_val[i]);
              break;
            case DistKind::kSkewed:
              v = Value(skewed[i]);
              break;
            case DistKind::kLanes:
              v = Value(lanes[i]);
              break;
            case DistKind::kPla:
              v = Value(pla_vals[i]);
              break;
            case DistKind::kMod:
              v = Value(mod_vals[i]);
              break;
            case DistKind::kSparse:
              v = (sparse_nulls[i] != 0) ? Value() : Value(sparse_vals[i]);
              break;
            case DistKind::kDbl:
              v = Value(dbl_vals[i]);
              break;
            case DistKind::kSforDbl:
              v = Value(sfor_dbl_vals[i]);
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
        bool has_nulls = false;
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
          case DistKind::kTwoVal:
            lo = 10;
            hi = 15;
            src = &two_val;
            break;
          case DistKind::kSkewed:
            lo = 40;
            hi = 205;
            src = &skewed;
            break;
          case DistKind::kLanes:
            lo = 150;
            hi = 5500;
            src = &lanes;
            break;
          case DistKind::kPla:
            lo = 200;
            hi = 4500;
            src = &pla_vals;
            break;
          case DistKind::kMod:
            lo = 10;
            hi = 35;
            src = &mod_vals;
            break;
          case DistKind::kSparse:
            lo = 100;
            hi = 300;
            src = &sparse_vals;
            has_nulls = true;
            break;
          default:
            break;
        }
        es.check_int_sum = true;
        for (uint32_t i = 0; i < kN; ++i) {
          if (has_nulls && sparse_nulls[i] != 0) {
            continue;
          }
          if ((*src)[i] >= lo && (*src)[i] <= hi) {
            ++es.expected_count;
            es.expected_int_sum += (*src)[i];
          }
        }
        es.sql = "SELECT COUNT(*), SUM(v) FROM " + tname +
                 " WHERE v >= " + std::to_string(lo) +
                 " AND v <= " + std::to_string(hi);
      } else if (vt == ValueType::kDouble) {
        const bool is_sfor = (sc.dist == DistKind::kSforDbl);
        const double lo = is_sfor ? 1080.0 : 12.0;
        const double hi = is_sfor ? 1220.0 : 16.5;
        const auto& src = is_sfor ? sfor_dbl_vals : dbl_vals;
        es.check_dbl_sum = true;
        for (uint32_t i = 0; i < kN; ++i) {
          if (src[i] >= lo && src[i] <= hi) {
            ++es.expected_count;
            es.expected_dbl_sum += src[i];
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

TEST(TlcsFileTest, AdaptiveSchemeSelectionExcludesWaveletR) {
  constexpr uint32_t kN = 512;
  std::vector<int64_t> mono(kN);
  std::vector<int64_t> runs(kN);
  std::vector<int64_t> skewed(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    mono[i] = 1000 + (static_cast<int64_t>(i) * 3);
    runs[i] = 50 + (static_cast<int64_t>(i / 16) * 7);
    skewed[i] = (i % 17 == 0) ? (200 + static_cast<int64_t>(i % 7)) : 42;
  }

  ScopedEnvVar force_scheme("TINYLAMB_FORCE_SCHEME", nullptr);
  for (const auto* vals : {&mono, &runs, &skewed}) {
    const PaxNativeBlock blk =
        EncodePaxNativeNumericBlock(ValueType::kInt64, false, *vals, {});
    ASSERT_EQ(blk.subs.size(), 1U);
    EXPECT_NE(blk.subs[0].scheme, PaxChunk::Scheme::kWaveletR);
  }

  force_scheme.Set("WAVELETR");
  const PaxNativeBlock forced_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, mono, {});
  force_scheme.Set(nullptr);
  ASSERT_EQ(forced_blk.subs.size(), 1U);
  EXPECT_EQ(forced_blk.subs[0].scheme, PaxChunk::Scheme::kWaveletR);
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

  // All columns are strictly NOT NULL so `check_col_usable` passes in direct
  // aggregate and parallel scan. With TINYLAMB_DISABLE_PAX_NATIVE_ENCODING=1
  // on a heap-backed table, `all_native` fails and `TryGetCachedFullPaxChunk()`
  // is invoked directly by SQL execution.
  ScopedEnvVar min_rows_guard("TINYLAMB_PAX_JIT_MIN_ROWS", "64");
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
  // Post-aggregate `+ 0.0` routes the single-table scalar aggregate through the
  // relational `TryRunDirectLSTableScalarFast` path even below 65,536 rows,
  // where `all_native == false` (due to `TINYLAMB_DISABLE_PAX_NATIVE_ENCODING`)
  // enters the grid-miss -> `store.TryGetCachedFullPaxChunk()` branch.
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

  // Cold and warm runs: SQL aggregate must actually enter the grid-miss ->
  // TryGetCachedFullPaxChunk() cache-miss path AND perform zero full rebuilds.
  LSTableStore::ResetFullPaxRebuildTelemetry();
  run_scan();
  const auto after_cold_scan = LSTableStore::GetFullPaxRebuildTelemetry();
  EXPECT_EQ(after_cold_scan.rebuild_count, 0U);
  EXPECT_EQ(after_cold_scan.rebuilt_rows, 0U);
  EXPECT_EQ(after_cold_scan.rebuilt_bytes, 0U);

  run_scan();
  const auto after_warm_scan = LSTableStore::GetFullPaxRebuildTelemetry();
  EXPECT_EQ(after_warm_scan.rebuild_count, 0U);

  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetPeaks();
  const size_t columnar_before_cold_agg = budget.ColumnarUsed();
  const size_t query_before_cold_agg = budget.QueryUsed();
  FullScanIterator::ResetMaterializeTelemetry();
  PaxCompressedJit::ResetDecompressionTelemetry();
  LSTableStore::ResetFullPaxRebuildTelemetry();
  run_agg();
  const auto after_cold_agg = LSTableStore::GetFullPaxRebuildTelemetry();
  const auto decomp_after_cold_agg =
      PaxCompressedJit::GetDecompressionTelemetry();
  const auto mat_after_cold_agg = FullScanIterator::GetMaterializeTelemetry();
  const size_t columnar_peak_cold_agg = budget.ColumnarPeak();
  const size_t query_peak_cold_agg = budget.QueryPeak();
  EXPECT_GE(after_cold_agg.cache_miss_count, 1U);
  EXPECT_EQ(after_cold_agg.rebuild_count, 0U);
  EXPECT_EQ(after_cold_agg.rebuilt_rows, 0U);
  EXPECT_EQ(after_cold_agg.rebuilt_bytes, 0U);
  EXPECT_EQ(decomp_after_cold_agg.totals.decompressed_rows, 0U);
  EXPECT_EQ(decomp_after_cold_agg.totals.decompressed_bytes, 0U);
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
  const auto after_warm_agg = LSTableStore::GetFullPaxRebuildTelemetry();
  EXPECT_GE(after_warm_agg.cache_miss_count,
            after_cold_agg.cache_miss_count + 1U);
  EXPECT_EQ(after_warm_agg.rebuild_count, 0U);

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
  TlcsFile::ResetColumnAccessTelemetry();
  FullScanIterator::ResetMaterializeTelemetry();
  LSTableStore::ResetFullPaxRebuildTelemetry();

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

  const auto tlcs_tel = TlcsFile::GetColumnAccessTelemetry();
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

  const auto pax_tel = LSTableStore::GetFullPaxRebuildTelemetry();
  EXPECT_EQ(pax_tel.rebuild_count, 0U);
  EXPECT_EQ(pax_tel.rebuilt_rows, 0U);
  EXPECT_EQ(pax_tel.rebuilt_bytes, 0U);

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
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }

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
      ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
    };
    create_and_load("t_plain", "PLAIN");
    create_and_load("t_chimp", "CHIMP");
  }

  ScopedEnvVar env_guard("TINYLAMB_PAX_JIT_MIN_ROWS", "64");

  std::unique_ptr<Database> reopened = Database::Create(prefix).MoveValue();
  SqlEngine engine(*reopened);

  for (const int64_t alive : {int64_t{1}, int64_t{16}, int64_t{256}, kRows}) {
    double expected = 0.0;
    for (int64_t i = 0; i < alive; ++i) {
      expected += vals[i];
    }
    const std::string where = " WHERE k >= 0 AND k < " + std::to_string(alive);

    PaxCompressedJit::ResetDecompressionTelemetry();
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
    const auto plain_tel = PaxCompressedJit::GetDecompressionTelemetry();
    const auto& plain_agg_op =
        plain_tel
            .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kPlain)]
                         [static_cast<size_t>(PaxJitOpKind::kFusedDoubleAgg)];

    PaxCompressedJit::ResetDecompressionTelemetry();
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
    const auto chimp_tel = PaxCompressedJit::GetDecompressionTelemetry();
    const auto& chimp_agg_op =
        chimp_tel
            .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kChimp)]
                         [static_cast<size_t>(PaxJitOpKind::kFusedDoubleAgg)];

    if (alive * 4 < kRows) {
      EXPECT_EQ(plain_agg_op.decompressed_rows, static_cast<uint64_t>(alive))
          << "alive=" << alive;
      EXPECT_EQ(plain_agg_op.decompressed_bytes,
                static_cast<uint64_t>(alive) * sizeof(double))
          << "alive=" << alive;
    } else {
      EXPECT_EQ(plain_agg_op.decompressed_rows, static_cast<uint64_t>(kRows))
          << "alive=" << alive;
    }
    EXPECT_EQ(chimp_agg_op.decompressed_rows, static_cast<uint64_t>(kRows))
        << "alive=" << alive;
  }

  reopened->DeleteAll();
}

TEST(TlcsFileTest, StreamCacheLimitRejectsNegativeAndOverflowEnv) {
  const size_t baseline = TlcsFile::StreamBlockCacheLimitBytes();

  size_t neg_val = 0;
  {
    ScopedEnvVar env("TINYLAMB_TLCS_STREAM_CACHE_BYTES", "-1");
    neg_val = TlcsFile::StreamBlockCacheLimitBytes();
  }
  size_t overflow_val = 0;
  {
    ScopedEnvVar env("TINYLAMB_TLCS_STREAM_CACHE_BYTES",
                     "999999999999999999999999999999");
    overflow_val = TlcsFile::StreamBlockCacheLimitBytes();
  }
  size_t small_val = 0;
  {
    ScopedEnvVar env("TINYLAMB_TLCS_STREAM_CACHE_BYTES", "1024");
    small_val = TlcsFile::StreamBlockCacheLimitBytes();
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

TEST(TlcsFileTest, BlockMatchesZoneMapsSkipsCollatedAndTimestampVarchar) {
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
  const std::vector<VarcharPeekCompare> ts_eq = {
      {.column = 2,
       .op = BinaryOperation::kEquals,
       .constant = "2024-01-01T00:00:00Z"}};

  const bool ci_kept = tlcs->BlockMatchesZoneMaps(
      0, nullptr, nullptr, std::nullopt, &ci_eq, &ci_schema);
  const bool ts_kept = tlcs->BlockMatchesZoneMaps(
      0, nullptr, nullptr, std::nullopt, &ts_eq, &ci_schema);
  const bool no_schema_kept = tlcs->BlockMatchesZoneMaps(
      0, nullptr, nullptr, std::nullopt, &ci_eq, nullptr);

  EXPECT_TRUE(ci_kept);
  EXPECT_TRUE(ts_kept);
  EXPECT_TRUE(no_schema_kept);

  tlcs.reset();
  std::unique_ptr<Database> cleanup = Database::Create(prefix).MoveValue();
  cleanup->DeleteAll();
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

TEST(
    TlcsFileTest,
    GetOrBuildFullPaxChunkPreservesCollationAndStorePopulatesUnsignedAbove1024) {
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
    std::shared_ptr<const PaxChunk> chunk =
        store->GetOrBuildFullPaxChunk(tbl.GetSchema());
    ASSERT_NE(chunk, nullptr);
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

  // Verify MaterializeBlockView clears stale slots and unrequested columns on
  // scratch reuse.
  auto mutable_view = std::const_pointer_cast<LSTableStore>(view);
  mutable_view->is_block_lazy = true;
  LSTableStore::LazyBlockScratch scratch;
  const LSTablePageBlock* b0 = mutable_view->MaterializeBlockView(0, &scratch);
  ASSERT_NE(b0, nullptr);
  EXPECT_FALSE(b0->identity_slots);
  EXPECT_EQ(b0->slots, (std::vector<slot_t>{5, 7}));
  EXPECT_EQ(b0->columns[1].type, ValueType::kVarChar);

  const std::array<slot_t, 1> only_col0 = {0};
  const LSTablePageBlock* b1 =
      mutable_view->MaterializeBlockView(1, &scratch, only_col0);
  ASSERT_NE(b1, nullptr);
  EXPECT_TRUE(b1->identity_slots);
  EXPECT_TRUE(b1->slots.empty());
  EXPECT_EQ(b1->columns[0].IntAt(0), 30);
  EXPECT_EQ(b1->columns[1].type, ValueType::kNull);
  EXPECT_EQ(b1->columns[1].dict, nullptr);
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

      std::vector<uint32_t> matched;
      uint32_t block_rows = 0;
      auto match_or = tlcs->TryMatchCompressedVarCharContains(
          0, 1, "Google", &block_rows, &matched);
      ASSERT_TRUE(match_or.HasValue());
      EXPECT_TRUE(match_or.Value());
      EXPECT_EQ(block_rows, kRows);
      EXPECT_EQ(matched, expected_google_rows);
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

TEST(TlcsFileTest, AlpDoubleEncodingCompactsScansAndPointReadsBitExact) {
  ScopedEnvVar enable_alp("TINYLAMB_ENABLE_ALP_DOUBLE", "1");
  for (const bool disable_pax : {false, true}) {
    ScopedEnvVar pax_guard("TINYLAMB_DISABLE_PAX_NATIVE_ENCODING",
                           disable_pax ? "1" : "0");
    const std::string prefix = "tlcs_alp_e2e_" + RandomString();
    constexpr int64_t kRows = 4096;
    std::vector<std::optional<double>> expected(kRows);
    {
      std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
      Schema sc("alp_t", {Column("id", ValueType::kInt64),
                          Column("price", ValueType::kDouble)});
      {
        TransactionContext ctx = db->BeginContext();
        ASSERT_SUCCESS(db->CreateTable(ctx, sc).GetStatus());
        ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "alp_t"));
        for (int64_t i = 0; i < kRows; ++i) {
          if (i % 137 == 0) {
            expected[i] = std::nullopt;
            ASSERT_SUCCESS(
                tbl.Insert(ctx.txn_, Row({Value(i), Value()})).GetStatus());
          } else if (i == 17) {
            expected[i] = -0.0;
            ASSERT_SUCCESS(
                tbl.Insert(ctx.txn_, Row({Value(i), Value(-0.0)})).GetStatus());
          } else if (i == 19) {
            expected[i] = std::numeric_limits<double>::quiet_NaN();
            ASSERT_SUCCESS(
                tbl.Insert(
                       ctx.txn_,
                       Row({Value(i),
                            Value(std::numeric_limits<double>::quiet_NaN())}))
                    .GetStatus());
          } else {
            const uint64_t h =
                (static_cast<uint64_t>(i) * 0x9E3779B97F4A7C15ULL) ^
                (static_cast<uint64_t>(i) >> 3U);
            const double v =
                (static_cast<double>(h % 100000ULL) * 0.01) - 250.0;
            expected[i] = v;
            ASSERT_SUCCESS(
                tbl.Insert(ctx.txn_, Row({Value(i), Value(v)})).GetStatus());
          }
        }
        ASSERT_SUCCESS(ctx.PreCommit());
      }
      {
        TransactionContext ctx = db->BeginContext();
        ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "alp_t"));
        ASSERT_SUCCESS(ctx.PreCommit());
      }
    }

    std::unique_ptr<Database> reopened = Database::Create(prefix).MoveValue();
    TransactionContext rctx = reopened->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, reopened->GetTable(rctx, "alp_t"));
    std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    ASSERT_GT(tlcs->BlockCount(), 0U);

    size_t alp_blocks = 0;
    for (uint32_t g = 0; g < tlcs->DirGroupCount(); ++g) {
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg,
                            tlcs->GetDirGroup(g));
      for (const auto& blk : dg->blocks) {
        if (blk.columns[1].encoding == TlcsColumnEncoding::kAlpDouble) {
          ++alp_blocks;
        }
      }
    }
    if (disable_pax) {
      EXPECT_GT(alp_blocks, 0U);
    }

    // Full block decode + bit-exact IEEE-754 verification (including -0.0, NaN,
    // NULL).
    std::vector<uint8_t> seen(kRows, 0);
    const Schema& sc = tbl.GetSchema();
    const std::array<slot_t, 2> cols = {0, 1};
    TlcsFile::DecodedBlock dblk;
    for (uint32_t b = 0; b < tlcs->BlockCount(); ++b) {
      ASSERT_SUCCESS(tlcs->DecodeBlockColumns(b, cols, sc, &dblk));
      const auto& id_col = dblk.Column(0);
      const auto& price_col = dblk.Column(1);
      for (uint32_t r = 0; r < dblk.row_count; ++r) {
        const int64_t id = id_col.int_cells[r];
        ASSERT_GE(id, 0);
        ASSERT_LT(id, kRows);
        seen[id] = 1;
        if (!expected[id].has_value()) {
          EXPECT_TRUE(price_col.IsNull(r)) << "id=" << id;
        } else {
          ASSERT_FALSE(price_col.IsNull(r)) << "id=" << id;
          const auto got = std::bit_cast<double>(price_col.int_cells[r]);
          if (std::isnan(*expected[id])) {
            EXPECT_TRUE(std::isnan(got)) << "id=" << id;
          } else {
            EXPECT_EQ(std::bit_cast<uint64_t>(got),
                      std::bit_cast<uint64_t>(*expected[id]))
                << "id=" << id;
          }
        }
      }
      // Also exercise DecodeSingleRowByBlockIndex (point read path).
      Row point_row;
      ASSERT_SUCCESS(tlcs->DecodeSingleRowByBlockIndex(b, 0, sc, &point_row));
      const int64_t pid = point_row[0].value.int_value;
      if (!expected[pid].has_value()) {
        EXPECT_TRUE(point_row[1].IsNull());
      } else if (std::isnan(*expected[pid])) {
        EXPECT_TRUE(std::isnan(point_row[1].value.double_value));
      } else {
        EXPECT_EQ(std::bit_cast<uint64_t>(point_row[1].value.double_value),
                  std::bit_cast<uint64_t>(*expected[pid]));
      }
    }
    for (int64_t i = 0; i < kRows; ++i) {
      EXPECT_EQ(seen[i], 1U) << "missing row id=" << i;
    }

    reopened->DeleteAll();
  }
}

TEST(TlcsFileTest, OnPair16EncodingCompactsScansSelectedRowsAndPointReads) {
  const std::string prefix = "tlcs_onpair16_e2e_" + RandomString();
  constexpr int64_t kRows = 2048;
  std::vector<std::optional<std::string>> expected(kRows);
  {
    std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
    Schema sc("op16_t", {Column("id", ValueType::kInt64),
                         Column("payload", ValueType::kVarChar)});
    {
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CreateTable(ctx, sc).GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "op16_t"));
      for (int64_t i = 0; i < kRows; ++i) {
        if (i % 41 == 0) {
          expected[i] = std::nullopt;
          ASSERT_SUCCESS(
              tbl.Insert(ctx.txn_, Row({Value(i), Value()})).GetStatus());
        } else if (i % 53 == 0) {
          expected[i] = "";
          ASSERT_SUCCESS(
              tbl.Insert(ctx.txn_, Row({Value(i), Value("")})).GetStatus());
        } else {
          std::string s = "tenant_" + std::to_string(i % 9) + "/catalog/item_" +
                          std::to_string(100000 + i) + "/variant_" +
                          std::to_string(i % 13);
          expected[i] = s;
          ASSERT_SUCCESS(
              tbl.Insert(ctx.txn_, Row({Value(i), Value(std::move(s))}))
                  .GetStatus());
        }
      }
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      ScopedEnvVar force_op16("TINYLAMB_FORCE_SCHEME", "ONPAIR16");
      TransactionContext ctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "op16_t"));
      ASSERT_SUCCESS(ctx.PreCommit());
    }
  }

  std::unique_ptr<Database> reopened = Database::Create(prefix).MoveValue();
  TransactionContext rctx = reopened->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, reopened->GetTable(rctx, "op16_t"));
  std::shared_ptr<const TlcsFile> tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_GT(tlcs->BlockCount(), 0U);

  size_t op16_blocks = 0;
  for (uint32_t g = 0; g < tlcs->DirGroupCount(); ++g) {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg,
                          tlcs->GetDirGroup(g));
    for (const auto& blk : dg->blocks) {
      if (blk.columns[1].encoding == TlcsColumnEncoding::kOnPair16) {
        ++op16_blocks;
      }
    }
  }
  EXPECT_GT(op16_blocks, 0U);

  const Schema& sc = tbl.GetSchema();
  const std::array<slot_t, 2> cols = {0, 1};
  TlcsFile::DecodedBlock dblk;
  std::vector<uint8_t> seen(kRows, 0);
  for (uint32_t b = 0; b < tlcs->BlockCount(); ++b) {
    ASSERT_SUCCESS(tlcs->DecodeBlockColumns(b, cols, sc, &dblk));
    const auto& id_col = dblk.Column(0);
    const auto& str_col = dblk.Column(1);
    for (uint32_t r = 0; r < dblk.row_count; ++r) {
      const int64_t id = id_col.int_cells[r];
      ASSERT_GE(id, 0);
      ASSERT_LT(id, kRows);
      seen[id] = 1;
      const auto& label = expected[id];
      if (!label.has_value()) {
        EXPECT_TRUE(str_col.IsNull(r)) << "id=" << id;
      } else {
        ASSERT_FALSE(str_col.IsNull(r)) << "id=" << id;
        EXPECT_EQ(str_col.VarcharAt(r), *label) << "id=" << id;
      }
    }

    const std::array<uint32_t, 3> sel = {0U, 41U, 100U};
    if (dblk.row_count > 100U) {
      TlcsFile::DecodedBlock sblk;
      std::vector<uint8_t> scratch;
      ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
          b, cols, sc, &sblk, /*materialize_dict_ints=*/true, &scratch, {},
          /*read_projected_streams_directly=*/false, sel));
      for (const uint32_t r : sel) {
        const int64_t id = sblk.Column(0).int_cells[r];
        ASSERT_GE(id, 0);
        ASSERT_LT(id, kRows);
        const auto& label = expected[id];
        if (!label.has_value()) {
          EXPECT_TRUE(sblk.Column(1).IsNull(r));
        } else {
          EXPECT_EQ(sblk.Column(1).VarcharAt(r), *label);
        }
      }
    }

    Row pt;
    ASSERT_SUCCESS(tlcs->DecodeSingleRowByBlockIndex(b, 7, sc, &pt));
    const int64_t pid = pt[0].value.int_value;
    ASSERT_GE(pid, 0);
    ASSERT_LT(pid, kRows);
    const auto& label = expected[pid];
    if (!label.has_value()) {
      EXPECT_TRUE(pt[1].IsNull());
    } else {
      EXPECT_EQ(pt[1].value.varchar_value, *label);
    }
  }
  for (int64_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(seen[i], 1U) << "missing row id=" << i;
  }

  reopened->DeleteAll();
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
      EXPECT_NE(blk.columns[0].encoding, TlcsColumnEncoding::kFastLanesFor);
      EXPECT_NE(blk.columns[1].encoding, TlcsColumnEncoding::kAlpDouble);
      EXPECT_NE(blk.columns[2].encoding, TlcsColumnEncoding::kOnPair16);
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

TEST(TlcsFileTest, MapOnlyCapAllowsTier2MmapAbove64MiB) {
  constexpr uint64_t kGiB = uint64_t{1} << 30;
  const uint64_t cap_default =
      TlcsFile::ComputeMapOnlyCapForTest(16 * kGiB, 8 * kGiB, std::nullopt);
  const uint64_t cap_env_zero =
      TlcsFile::ComputeMapOnlyCapForTest(16 * kGiB, 8 * kGiB, uint64_t{0});
  const uint64_t cap_small_budget = TlcsFile::ComputeMapOnlyCapForTest(
      uint64_t{16} << 20, uint64_t{8} << 20, std::nullopt);

  EXPECT_GT(cap_default, TlcsFile::kEagerResidentFileBytes);
  EXPECT_EQ(cap_default, 8 * kGiB);
  EXPECT_EQ(cap_env_zero, 0U);
  EXPECT_EQ(cap_small_budget, uint64_t{8} << 20);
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

  // Verify disabled telemetry does not record counts.
  TlcsFile::ResetColumnAccessTelemetry();
  TlcsFile::SetColumnAccessTelemetryEnabled(false);
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      0, col0, sc, &blk, true, nullptr, {}, false, {}, true));
  EXPECT_EQ(TlcsFile::GetColumnAccessTelemetry().by_col[0].TotalAccesses(), 0U);

  // Re-enable telemetry and admit block 0 on its 2nd hit.
  TlcsFile::ResetColumnAccessTelemetry();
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
  TlcsFile::ResetColumnAccessTelemetry();
  ASSERT_SUCCESS(tlcs->DecodeBlockColumnsWithOptions(
      1, col0, sc, &blk, true, nullptr, {}, false, {}, true));
  EXPECT_EQ(TlcsFile::GetColumnAccessTelemetry().by_col[0].TotalAccesses(), 0U);
  EXPECT_EQ(blk.Column(0).int_cells[0], 32768);

  std::unique_ptr<Database> cleanup_db = Database::Create(prefix).MoveValue();
  cleanup_db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb
