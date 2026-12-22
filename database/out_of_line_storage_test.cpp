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

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/crc32c.hpp"
#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "database/database.hpp"
#include "gtest/gtest.h"
#include "page/out_of_line_store.hpp"
#include "query/sql_engine.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/table.hpp"
#include "type/out_of_line_ref.hpp"
#include "type/row.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

class CountingMapResolver final : public OutOfLineResolver {
 public:
  void Put(const OutOfLineValueId& id, std::string payload) {
    values_.emplace(id, std::move(payload));
  }

  StatusOr<std::string> ReadFull(const OutOfLineValueId& id,
                                 uint64_t expected_length) const override {
    ++read_full_calls_;
    const auto it = values_.find(id);
    if (it == values_.end() || it->second.size() != expected_length) {
      return StatusError(StatusCode::kCorrupt, "missing test blob");
    }
    return it->second;
  }

  StatusOr<std::string> ReadRange(const OutOfLineValueId& id,
                                  uint64_t expected_length, uint64_t offset,
                                  uint64_t count) const override {
    const auto it = values_.find(id);
    if (it == values_.end() || it->second.size() != expected_length ||
        offset > expected_length || count > expected_length - offset) {
      return StatusError(StatusCode::kCorrupt, "invalid range");
    }
    return it->second.substr(offset, count);
  }

  mutable size_t read_full_calls_{0};

 private:
  std::unordered_map<OutOfLineValueId, std::string, OutOfLineValueIdHash>
      values_;
};

OutOfLineValueId MakeTestId(uint8_t seed) {
  OutOfLineValueId id;
  for (size_t i = 0; i < OutOfLineValueId::kByteSize; ++i) {
    id.bytes[i] = static_cast<uint8_t>(seed + i + 1);
  }
  return id;
}

std::string MakePattern(size_t len, uint8_t base_byte, bool include_nul) {
  std::string s(len, '\0');
  for (size_t i = 0; i < len; ++i) {
    if (include_nul && (i % 97 == 0)) {
      s[i] = '\0';
    } else {
      s[i] = static_cast<char>(include_nul ? ((base_byte + i) & 0xFFU)
                                           : ('a' + ((base_byte + i) % 26U)));
    }
  }
  return s;
}

Value StrVal(const std::string& s) { return Value(std::string(s)); }

StatusOr<std::vector<Row>> ExecCollect(Database& db, TransactionContext& ctx,
                                       std::string_view sql) {
  SqlEngine engine(db);
  ASSIGN_OR_RETURN(QueryResult, qr, engine.Execute(ctx, sql));
  std::vector<Row> rows = qr.Collect();
  if (!qr.GetStatus().ok()) {
    return qr.GetStatus();
  }
  return rows;
}

TEST(OutOfLineRowFormatTest, RoundTripProjectionAndBoundedValidation) {
  const Schema schema(
      "ool_fmt",
      {Column("id", ValueType::kInt64), Column("txt", ValueType::kVarChar),
       Column("bin", ValueType::kBytes), Column("opt", ValueType::kVarChar)});
  const std::string big_txt = MakePattern(70000, 1, /*include_nul=*/false);
  const std::string big_bin = MakePattern(45000, 200, /*include_nul=*/true);
  const OutOfLineValueId id_txt = MakeTestId(10);
  const OutOfLineValueId id_bin = MakeTestId(20);
  CountingMapResolver resolver;
  resolver.Put(id_txt, big_txt);
  resolver.Put(id_bin, big_bin);

  const Row row(
      {Value(int64_t{42}), StrVal(big_txt), Value::Bytes(big_bin), Value{}});
  const std::vector<OutOfLineRef> refs{
      OutOfLineRef{.column = 1, .id = id_txt, .logical_length = big_txt.size()},
      OutOfLineRef{.column = 2, .id = id_bin, .logical_length = big_bin.size()},
  };

  std::string img(row.SizeWithOutOfLine(refs), '\0');
  const size_t written = row.SerializeWithOutOfLine(refs, img.data());

  ASSERT_EQ(written, img.size());
  EXPECT_TRUE(Row::HasOutOfLineRefs(img));
  EXPECT_EQ(Row::PeekSerializedSize(img.data(), img.size(), schema),
            img.size());

  // ExtractOutOfLineRefs matches written refs.
  const auto extracted = Row::ExtractOutOfLineRefs(img, schema);
  ASSERT_TRUE(extracted.HasValue()) << extracted.GetStatus();
  EXPECT_EQ(extracted.Value(), refs);

  // TryPeekInteger works on extended rows without resolving blobs.
  const auto peeked = Row::TryPeekInteger(img.data(), schema, 0);
  ASSERT_TRUE(peeked.HasValue());
  EXPECT_EQ(peeked.Value(), std::optional<int64_t>{42});

  // Projected decode omitting out-of-line columns performs 0 resolver reads.
  Row proj;
  const auto proj_res =
      proj.TryDeserializeProjectedWithResolver(img, schema, {0, 3}, &resolver);
  ASSERT_TRUE(proj_res.HasValue()) << proj_res.GetStatus();
  EXPECT_EQ(resolver.read_full_calls_, 0U);
  EXPECT_EQ(proj[0], Value(int64_t{42}));
  EXPECT_TRUE(proj[1].IsNull());

  // Full decode resolves both out-of-line columns accurately.
  Row full;
  const auto full_res = full.TryDeserializeWithResolver(img, schema, &resolver);
  ASSERT_TRUE(full_res.HasValue()) << full_res.GetStatus();
  EXPECT_EQ(resolver.read_full_calls_, 2U);
  EXPECT_EQ(full[0], Value(int64_t{42}));
  EXPECT_EQ(full[1], StrVal(big_txt));
  EXPECT_EQ(full[2], Value::Bytes(big_bin));
  EXPECT_TRUE(full[3].IsNull());

  // Corrupt extension version is rejected by bounded peek.
  std::string bad_ver = img;
  bad_ver[2] = 99;
  EXPECT_THROW(std::ignore = Row::PeekSerializedSize(bad_ver.data(),
                                                     bad_ver.size(), schema),
               std::runtime_error);

  // Truncated ref table is rejected.
  EXPECT_THROW(std::ignore = Row::PeekSerializedSize(img.data(), 10, schema),
               std::runtime_error);
}

TEST(OutOfLineRowFormatTest, SpillRowBlockCodecHandlesOver64KiBValues) {
  const std::string big_str = MakePattern(80000, 3, /*include_nul=*/false);
  const std::string big_bytes = MakePattern(70000, 150, /*include_nul=*/true);
  const Row orig({Value(int64_t{7}), StrVal(big_str), Value::Bytes(big_bytes)});

  std::string encoded;
  ASSERT_EQ(EncodeSpillRow(orig, &encoded), Status::kSuccess);

  std::string_view sv(encoded);
  auto decoded = DecodeSpillRow(&sv);
  ASSERT_TRUE(decoded.HasValue()) << decoded.GetStatus();
  EXPECT_TRUE(sv.empty());
  EXPECT_EQ(decoded.Value(), orig);
}

TEST(OutOfLineStorageTest, LargeBytesAndStringsInsertUpdateScanAndSql) {
  const std::string db_name = "ool_sql_" + RandomString();
  auto db_or = Database::Create(db_name);
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  std::unique_ptr<Database> db = db_or.MoveValue();

  const std::string v_32k = MakePattern(32768, 1, /*include_nul=*/false);
  const std::string v_65535 = MakePattern(65535, 2, /*include_nul=*/false);
  const std::string v_65536 = MakePattern(65536, 3, /*include_nul=*/false);
  const std::string b_40k = MakePattern(40960, 180, /*include_nul=*/true);

  {
    auto ctx = db->BeginContext();
    const Schema sc("docs", {Column("id", ValueType::kInt64),
                             Column("title", ValueType::kVarChar),
                             Column("body", ValueType::kVarChar),
                             Column("raw", ValueType::kBytes)});
    ASSERT_TRUE(db->CreateTable(ctx, sc).HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  // Insert rows spanning empty, NULL, 32 KiB, 65,535 B, 65,536 B, and binary
  // with NUL/0xFF bytes.
  std::vector<RowPosition> positions;
  {
    auto ctx = db->BeginContext();
    auto tbl_or = ctx.GetTable("docs");
    ASSERT_TRUE(tbl_or.HasValue());
    auto& tbl = *tbl_or.Value();

    auto p0 = tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value("t1"),
                                        StrVal(v_32k), Value::Bytes(b_40k)}));
    ASSERT_TRUE(p0.HasValue()) << p0.GetStatus();
    positions.push_back(p0.Value());

    auto p1 = tbl.Insert(ctx.txn_, Row({Value(int64_t{2}), Value("t2"),
                                        StrVal(v_65535), Value::Bytes("")}));
    ASSERT_TRUE(p1.HasValue()) << p1.GetStatus();
    positions.push_back(p1.Value());

    auto p2 = tbl.Insert(ctx.txn_, Row({Value(int64_t{3}), Value("t3"),
                                        StrVal(v_65536), Value{}}));
    ASSERT_TRUE(p2.HasValue()) << p2.GetStatus();
    positions.push_back(p2.Value());

    // Own uncommitted write is readable inside the same transaction.
    auto self_read = tbl.Read(ctx.txn_, p2.Value(), /*resolve_head=*/false);
    ASSERT_TRUE(self_read.HasValue()) << self_read.GetStatus();
    EXPECT_EQ(self_read.Value()[2], StrVal(v_65536));
    EXPECT_TRUE(self_read.Value()[3].IsNull());

    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  // Projected-out scan (id, title only) reads 0 blob chunks.
  OutOfLineStore* store = db->GetOutOfLineStore();
  ASSERT_NE(store, nullptr);
  store->ResetIoStats();
  {
    auto ctx = db->BeginReadOnlyContext();
    auto tbl_or = ctx.GetTable("docs");
    ASSERT_TRUE(tbl_or.HasValue());
    TableScanOptions opts;
    opts.projection = std::vector<slot_t>{0, 1};
    auto it = tbl_or.Value()->BeginFullScan(ctx.txn_, opts);
    size_t rows = 0;
    for (; it.IsValid(); ++it) {
      ++rows;
    }
    EXPECT_EQ(it.GetStatus(), Status::kSuccess);
    EXPECT_EQ(rows, 3U);
  }
  EXPECT_EQ(store->IoStats().chunks_read, 0U);

  // SQL query over out-of-line columns (LENGTH / OCTET_LENGTH / equality).
  {
    auto ctx = db->BeginReadOnlyContext();
    auto res = ExecCollect(
        *db, ctx,
        "SELECT id, CHAR_LENGTH(body), BYTE_LENGTH(raw) FROM docs ORDER BY id");
    ASSERT_TRUE(res.HasValue()) << res.GetStatus();
    ASSERT_EQ(res.Value().size(), 3U);
    EXPECT_EQ(res.Value()[0][1], Value(int64_t{32768}));
    EXPECT_EQ(res.Value()[0][2], Value(int64_t{40960}));
    EXPECT_EQ(res.Value()[1][1], Value(int64_t{65535}));
    EXPECT_EQ(res.Value()[1][2], Value(int64_t{0}));
    EXPECT_EQ(res.Value()[2][1], Value(int64_t{65536}));
    EXPECT_TRUE(res.Value()[2][2].IsNull());
  }

  // Unchanged-column UPDATE reuses OutOfLineValueId with 0 WAL payload bytes!
  store->ResetIoStats();
  {
    auto ctx = db->BeginContext();
    auto tbl_or = ctx.GetTable("docs");
    ASSERT_TRUE(tbl_or.HasValue());
    auto up =
        tbl_or.Value()->Update(ctx.txn_, positions[0],
                               Row({Value(int64_t{1}), Value("t1_renamed"),
                                    StrVal(v_32k), Value::Bytes(b_40k)}));
    ASSERT_TRUE(up.HasValue()) << up.GetStatus();
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  EXPECT_EQ(store->IoStats().wal_payload_bytes, 0U);

  // Verify updated title + preserved large body & raw bytes.
  {
    auto ctx = db->BeginReadOnlyContext();
    auto tbl_or = ctx.GetTable("docs");
    ASSERT_TRUE(tbl_or.HasValue());
    auto r =
        tbl_or.Value()->Read(ctx.txn_, positions[0], /*resolve_head=*/false);
    ASSERT_TRUE(r.HasValue()) << r.GetStatus();
    EXPECT_EQ(r.Value()[1], Value("t1_renamed"));
    EXPECT_EQ(r.Value()[2], StrVal(v_32k));
    EXPECT_EQ(r.Value()[3], Value::Bytes(b_40k));
  }

  db->DeleteAll();
}

TEST(OutOfLineStorageTest, MvccSnapshotIsolationAbortAndPartialRangeRead) {
  const std::string db_name = "ool_mvcc_" + RandomString();
  auto db_or = Database::Create(db_name);
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  std::unique_ptr<Database> db = db_or.MoveValue();

  const std::string val_x = MakePattern(40960, 10, /*include_nul=*/false);
  const std::string val_y = MakePattern(40960, 40, /*include_nul=*/false);
  const std::string val_aborted = MakePattern(40960, 70, /*include_nul=*/false);

  RowPosition pos;
  {
    auto ctx = db->BeginContext();
    ASSERT_TRUE(
        db->CreateTable(ctx, Schema("t", {Column("id", ValueType::kInt64),
                                          Column("body", ValueType::kVarChar)}))
            .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    auto ctx = db->BeginContext();
    auto tbl = ctx.GetTable("t").MoveValue();
    auto p = tbl->Insert(ctx.txn_, Row({Value(int64_t{1}), StrVal(val_x)}));
    ASSERT_TRUE(p.HasValue());
    pos = p.Value();
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  // Open a snapshot reader before updating X -> Y.
  auto snap_reader = db->BeginReadOnlyContext();
  {
    auto writer = db->BeginContext();
    auto tbl = writer.GetTable("t").MoveValue();
    auto up =
        tbl->Update(writer.txn_, pos, Row({Value(int64_t{1}), StrVal(val_y)}));
    ASSERT_TRUE(up.HasValue()) << up.GetStatus();
    ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  }

  // Aborted writer must not affect committed data or leak pending blobs.
  {
    auto aborter = db->BeginContext();
    auto tbl = aborter.GetTable("t").MoveValue();
    auto up = tbl->Update(aborter.txn_, pos,
                          Row({Value(int64_t{1}), StrVal(val_aborted)}));
    ASSERT_TRUE(up.HasValue());
    ASSERT_EQ(aborter.Abort(), Status::kSuccess);
  }

  // Snapshot reader still sees X; new reader sees Y.
  {
    auto tbl = snap_reader.GetTable("t").MoveValue();
    auto r = tbl->Read(snap_reader.txn_, pos, /*resolve_head=*/false);
    ASSERT_TRUE(r.HasValue()) << r.GetStatus();
    EXPECT_EQ(r.Value()[1], StrVal(val_x));
  }
  {
    auto fresh = db->BeginReadOnlyContext();
    auto tbl = fresh.GetTable("t").MoveValue();
    auto r = tbl->Read(fresh.txn_, pos, /*resolve_head=*/false);
    ASSERT_TRUE(r.HasValue()) << r.GetStatus();
    EXPECT_EQ(r.Value()[1], StrVal(val_y));
  }

  // Partial range read over a 40 KiB (3-chunk) value reads only 1 chunk.
  ASSERT_TRUE(db->WriteCheckpoint(false).HasValue());
  OutOfLineStore* store = db->GetOutOfLineStore();
  ASSERT_NE(store, nullptr);
  // Extract the live ID from committed row via direct range check.
  OutOfLineValueId live_id;
  {
    auto ctx = db->BeginReadOnlyContext();
    auto tbl = ctx.GetTable("t").MoveValue();
    auto ref = ctx.txn_.GetPageManager()->GetPage(pos.page_id, true);
    ASSERT_TRUE(ref.HasValue());
    auto refs = Row::ExtractOutOfLineRefs(
        ref.Value()->body.row_page.CommittedPacked().View(pos.slot),
        tbl->GetSchema());
    ASSERT_TRUE(refs.HasValue());
    ASSERT_EQ(refs.Value().size(), 1U);
    live_id = refs.Value()[0].id;
  }
  store->ResetIoStats();
  auto slice = store->ReadRange(0, live_id, 20000, 128);
  ASSERT_TRUE(slice.HasValue()) << slice.GetStatus();
  EXPECT_EQ(slice.Value(), val_y.substr(20000, 128));
  EXPECT_EQ(store->IoStats().chunks_read, 1U);

  db->DeleteAll();
}

TEST(OutOfLineStorageTest,
     WalOnlyRecoveryCheckpointAndCorruptSegmentRejection) {
  const std::string db_name = "ool_rec_" + RandomString();
  const std::string v1 = MakePattern(45000, 11, /*include_nul=*/false);
  const std::string v2 = MakePattern(70000, 22, /*include_nul=*/true);

  {
    auto db = Database::Create(db_name).MoveValue();
    auto ctx = db->BeginContext();
    ASSERT_TRUE(
        db->CreateTable(ctx, Schema("r", {Column("id", ValueType::kInt64),
                                          Column("s", ValueType::kVarChar),
                                          Column("b", ValueType::kBytes)}))
            .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);

    auto w = db->BeginContext();
    auto tbl = w.GetTable("r").MoveValue();
    ASSERT_TRUE(tbl->Insert(w.txn_, Row({Value(int64_t{1}), StrVal(v1),
                                         Value::Bytes(v2)}))
                    .HasValue());
    ASSERT_EQ(w.PreCommit(), Status::kSuccess);
    ASSERT_EQ(w.txn_.CommitWait(), Status::kSuccess);

    // Uncommitted writer whose chunks reach WAL must be ignored on recovery.
    auto loser = db->BeginContext();
    auto ltbl = loser.GetTable("r").MoveValue();
    ASSERT_TRUE(
        ltbl->Insert(loser.txn_, Row({Value(int64_t{2}), StrVal(v1), Value{}}))
            .HasValue());
    // Crash WITHOUT checkpoint!
    db->EmulateCrash();
  }

  // Reopen: WAL-only recovery must restore row 1 bit-for-bit and ignore row 2.
  std::string seg1_path;
  {
    auto db = Database::Create(db_name).MoveValue();
    auto ctx = db->BeginReadOnlyContext();
    auto rows = ExecCollect(*db, ctx, "SELECT id, s, b FROM r ORDER BY id");
    ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
    ASSERT_EQ(rows.Value().size(), 1U);
    EXPECT_EQ(rows.Value()[0][0], Value(int64_t{1}));
    EXPECT_EQ(rows.Value()[0][1], StrVal(v1));
    EXPECT_EQ(rows.Value()[0][2], Value::Bytes(v2));

    // Now checkpoint so chunks are packed into `<db>.blob.1`, then crash.
    ASSERT_TRUE(db->WriteCheckpoint(false).HasValue());
    EXPECT_EQ(db->GetOutOfLineStore()->VerifyAll(), Status::kSuccess);
    const auto segs = db->GetOutOfLineStore()->ActiveSegmentIds();
    ASSERT_FALSE(segs.empty());
    seg1_path = db->GetOutOfLineStore()->SegmentPath(segs[0]);
    db->EmulateCrash();
  }

  // Reopen from checkpoint v5 + `<db>.blob.1` and verify bit-for-bit.
  {
    auto db = Database::Create(db_name).MoveValue();
    auto ctx = db->BeginReadOnlyContext();
    auto rows = ExecCollect(*db, ctx, "SELECT id, s, b FROM r ORDER BY id");
    ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
    ASSERT_EQ(rows.Value().size(), 1U);
    EXPECT_EQ(rows.Value()[0][1], StrVal(v1));
    EXPECT_EQ(rows.Value()[0][2], Value::Bytes(v2));
    db->EmulateCrash();
  }

  // Corrupt a payload byte in `<db>.blob.1` -> VerifyAll / read returns
  // kCorrupt.
  {
    std::fstream f(seg1_path, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(f.is_open());
    f.seekp(OutOfLineStore::kFrameHeaderBytes + 5);
    char ch = 0;
    f.read(&ch, 1);
    f.seekp(OutOfLineStore::kFrameHeaderBytes + 5);
    ch ^= static_cast<char>(0x55);
    f.write(&ch, 1);
    f.flush();
  }
  {
    auto db = Database::Create(db_name).MoveValue();
    EXPECT_EQ(db->GetOutOfLineStore()->VerifyAll().GetCode(),
              StatusCode::kCorrupt);
    auto ctx = db->BeginReadOnlyContext();
    auto rows = ExecCollect(*db, ctx, "SELECT id, s, b FROM r ORDER BY id");
    ASSERT_FALSE(rows.HasValue());
    EXPECT_EQ(rows.GetStatus().GetCode(), StatusCode::kCorrupt);
    db->DeleteAll();
  }
}

TEST(OutOfLineStorageTest, SharedSegmentsSelectiveCompactionGcAndPinSafety) {
  const std::string db_name = "ool_gc_" + RandomString();
  auto db_or = Database::Create(db_name);
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  std::unique_ptr<Database> db = db_or.MoveValue();

  // Small 64 KiB segment capacity so multiple sealed segments are created.
  OutOfLineStore* store = db->GetOutOfLineStore();
  ASSERT_NE(store, nullptr);
  store->SetSegmentCapacity(size_t{64} * 1024);

  {
    auto ctx = db->BeginContext();
    ASSERT_TRUE(
        db->CreateTable(ctx, Schema("g", {Column("id", ValueType::kInt64),
                                          Column("body", ValueType::kVarChar)}))
            .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  // Insert 12 rows of 40 KiB each (~480 KiB total -> ~8 segments, far fewer
  // files than value count; each 40 KiB value exceeds empty RowPage budget so
  // it is placed out-of-line as 3 chunks).
  std::vector<RowPosition> positions;
  std::vector<std::string> payloads;
  for (int i = 0; i < 12; ++i) {
    payloads.push_back(MakePattern(40000, static_cast<uint8_t>(i), false));
    auto ctx = db->BeginContext();
    auto tbl = ctx.GetTable("g").MoveValue();
    auto p = tbl->Insert(ctx.txn_,
                         Row({Value(int64_t{i}), StrVal(payloads.back())}));
    ASSERT_TRUE(p.HasValue());
    positions.push_back(p.Value());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  ASSERT_TRUE(db->WriteCheckpoint(false).HasValue());
  const size_t segs_before = store->SegmentCount();
  EXPECT_GE(segs_before, 3U);
  EXPECT_LT(segs_before, 12U);
  EXPECT_EQ(store->IoStats().gc_relocated_bytes, 0U);

  // Pin generation before deleting rows 0..8 (leaving rows 9..11 alive).
  auto pin = store->AcquirePin();
  const auto pinned_seg_ids = store->ActiveSegmentIds();

  {
    auto ctx = db->BeginContext();
    auto tbl = ctx.GetTable("g").MoveValue();
    for (int i = 0; i < 9; ++i) {
      ASSERT_EQ(tbl->Delete(ctx.txn_, positions[i]), Status::kSuccess);
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  // While pin is held, GC must NOT erase directory entries or unlink any
  // pinned segments (#38860).
  {
    auto gc1 = db->CollectOutOfLineGarbage();
    ASSERT_TRUE(gc1.HasValue()) << gc1.GetStatus();
    EXPECT_EQ(gc1.Value().dead_values_removed, 0U);
    for (const uint64_t sid : pinned_seg_ids) {
      EXPECT_TRUE(std::filesystem::exists(store->SegmentPath(sid)));
    }
  }

  // Release pin and run GC again: dead entries & segments (L == 0) are dropped
  // and unlinked, surviving rows remain bit-exact across reopen.
  pin.reset();
  {
    auto gc2 = db->CollectOutOfLineGarbage();
    ASSERT_TRUE(gc2.HasValue()) << gc2.GetStatus();
    EXPECT_EQ(gc2.Value().live_values, 3U);
    EXPECT_EQ(gc2.Value().dead_values_removed, 9U);
    EXPECT_GT(
        gc2.Value().segments_dropped_empty + gc2.Value().segments_compacted,
        0U);
    EXPECT_LT(store->SegmentCount(), segs_before);
  }

  // Reopen after GC and verify surviving rows 9..11 match bit-for-bit.
  db->EmulateCrash();
  db.reset();
  {
    auto reopened = Database::Create(db_name).MoveValue();
    EXPECT_EQ(reopened->GetOutOfLineStore()->VerifyAll(), Status::kSuccess);
    auto ctx = reopened->BeginReadOnlyContext();
    auto rows =
        ExecCollect(*reopened, ctx, "SELECT id, body FROM g ORDER BY id");
    ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
    ASSERT_EQ(rows.Value().size(), 3U);
    for (int k = 0; k < 3; ++k) {
      EXPECT_EQ(rows.Value()[k][0], Value(int64_t{9 + k}));
      EXPECT_EQ(rows.Value()[k][1], StrVal(payloads[9 + k]));
    }
    reopened->DeleteAll();
  }
}

TEST(OutOfLineStorageTest, MvccVersionChainPreservedAcrossGc) {
  const std::string db_name = "ool_mvcc_gc_" + RandomString();
  auto db_or = Database::Create(db_name);
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = std::move(db_or.Value());

  const std::string old_val(80000, 'X');
  const std::string new_val(80000, 'Y');
  RowPosition row_pos{};

  {
    auto ctx = db->BeginContext();
    Schema sc("m", {Column("id", ValueType::kInt64),
                    Column("body", ValueType::kVarChar)});
    ASSERT_TRUE(db->CreateTable(ctx, sc).HasValue());
    auto tbl = ctx.GetTable("m").MoveValue();
    auto pos_or =
        tbl->Insert(ctx.txn_, Row({Value(int64_t{1}), StrVal(old_val)}));
    ASSERT_TRUE(pos_or.HasValue());
    row_pos = pos_or.Value();
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  ASSERT_TRUE(db->WriteCheckpoint().HasValue());

  auto old_snap = db->BeginReadOnlyContext();

  {
    auto ctx = db->BeginContext();
    auto tbl = ctx.GetTable("m").MoveValue();
    ASSERT_TRUE(tbl->Update(ctx.txn_, row_pos,
                            Row({Value(int64_t{1}), StrVal(new_val)}))
                    .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  auto gc = db->CollectOutOfLineGarbage();
  ASSERT_TRUE(gc.HasValue()) << gc.GetStatus();

  {
    auto rows = ExecCollect(*db, old_snap, "SELECT body FROM m WHERE id = 1");
    ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
    ASSERT_EQ(rows.Value().size(), 1U);
    EXPECT_EQ(rows.Value()[0][0], StrVal(old_val));
  }

  {
    auto fresh = db->BeginReadOnlyContext();
    auto rows = ExecCollect(*db, fresh, "SELECT body FROM m WHERE id = 1");
    ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
    ASSERT_EQ(rows.Value().size(), 1U);
    EXPECT_EQ(rows.Value()[0][0], StrVal(new_val));
  }

  db->DeleteAll();
}

TEST(OutOfLineStorageTest,
     ConcurrentUpdateBetweenVersionScanAndTableScanPreservesOldBlob) {
  const std::string db_name = "ool_toctou_gc_" + RandomString();
  auto db_or = Database::Create(db_name);
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = std::move(db_or.Value());
  OutOfLineStore* store = db->GetOutOfLineStore();
  ASSERT_NE(store, nullptr);
  store->SetSegmentCapacity(size_t{64} * 1024);

  const std::string old_val(80000, 'A');
  const std::string new_val(80000, 'B');
  RowPosition row_pos{};

  {
    auto ctx = db->BeginContext();
    Schema sc("m", {Column("id", ValueType::kInt64),
                    Column("body", ValueType::kVarChar)});
    ASSERT_TRUE(db->CreateTable(ctx, sc).HasValue());
    auto tbl = ctx.GetTable("m").MoveValue();
    auto pos_or =
        tbl->Insert(ctx.txn_, Row({Value(int64_t{1}), StrVal(old_val)}));
    ASSERT_TRUE(pos_or.HasValue());
    row_pos = pos_or.Value();
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  ASSERT_TRUE(db->WriteCheckpoint(false).HasValue());

  std::optional<TransactionContext> old_snap(db->BeginReadOnlyContext());

  // Deterministically reproduce the DB-01 TOCTOU interleaving:
  // After the initial VisitLiveVersionImages() pass and right before the
  // CommittedPacked() table scan, commit an UPDATE that overwrites `old_val`
  // with `new_val`, moving `old_val` out of CommittedPacked() into the MVCC
  // version chain. GC must still preserve `old_val` for `old_snap`.
  bool hook_fired = false;
  db->SetBeforeOolGcTableScanHookForTest([&] {
    hook_fired = true;
    auto wctx = db->BeginContext();
    auto tbl = wctx.GetTable("m").MoveValue();
    ASSERT_TRUE(tbl->Update(wctx.txn_, row_pos,
                            Row({Value(int64_t{1}), StrVal(new_val)}))
                    .HasValue());
    ASSERT_EQ(wctx.PreCommit(), Status::kSuccess);
  });

  auto gc1 = db->CollectOutOfLineGarbage();
  db->SetBeforeOolGcTableScanHookForTest({});

  ASSERT_TRUE(hook_fired);
  ASSERT_TRUE(gc1.HasValue()) << gc1.GetStatus();
  EXPECT_EQ(gc1.Value().dead_values_removed, 0U);
  {
    auto rows = ExecCollect(*db, *old_snap, "SELECT body FROM m WHERE id = 1");
    ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
    ASSERT_EQ(rows.Value().size(), 1U);
    EXPECT_EQ(rows.Value()[0][0], StrVal(old_val));
  }
  {
    auto fresh = db->BeginReadOnlyContext();
    auto rows = ExecCollect(*db, fresh, "SELECT body FROM m WHERE id = 1");
    ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
    ASSERT_EQ(rows.Value().size(), 1U);
    EXPECT_EQ(rows.Value()[0][0], StrVal(new_val));
  }

  // Once `old_snap` closes, a subsequent GC can reclaim `old_val`.
  old_snap.reset();
  auto gc2 = db->CollectOutOfLineGarbage();
  ASSERT_TRUE(gc2.HasValue()) << gc2.GetStatus();
  EXPECT_EQ(gc2.Value().dead_values_removed, 1U);
  EXPECT_EQ(gc2.Value().live_values, 1U);

  db->DeleteAll();
}

TEST(OutOfLineStorageTest, StartupTruncatesUnsealedTailAndUnlinksOrphanBlob) {
  const std::string db_name = "ool_orphan_" + RandomString();
  const std::string payload(80000, 'Z');
  std::string seg1_path;
  std::string orphan_path;
  uint64_t committed_size = 0;

  {
    auto db = Database::Create(db_name).MoveValue();
    {
      auto ctx = db->BeginContext();
      Schema sc("o", {Column("id", ValueType::kInt64),
                      Column("body", ValueType::kVarChar)});
      ASSERT_TRUE(db->CreateTable(ctx, sc).HasValue());
      auto tbl = ctx.GetTable("o").MoveValue();
      ASSERT_TRUE(
          tbl->Insert(ctx.txn_, Row({Value(int64_t{1}), StrVal(payload)}))
              .HasValue());
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    ASSERT_TRUE(db->WriteCheckpoint(/*allow_auto_compaction=*/true).HasValue());
    OutOfLineStore* store = db->GetOutOfLineStore();
    ASSERT_NE(store, nullptr);
    seg1_path = store->SegmentPath(1);
    orphan_path = store->SegmentPath(999);
    ASSERT_TRUE(std::filesystem::exists(seg1_path));
    committed_size = std::filesystem::file_size(seg1_path);
    db->EmulateCrash();
  }

  {
    std::ofstream append_tail(seg1_path, std::ios::binary | std::ios::app);
    append_tail << "UNSEALED_CRASH_TAIL_GARBAGE";
  }
  EXPECT_GT(std::filesystem::file_size(seg1_path), committed_size);

  {
    std::ofstream orphan(orphan_path, std::ios::binary | std::ios::trunc);
    orphan << "ORPHAN_SEGMENT";
  }
  ASSERT_TRUE(std::filesystem::exists(orphan_path));

  {
    auto reopened = Database::Create(db_name).MoveValue();
    EXPECT_EQ(std::filesystem::file_size(seg1_path), committed_size);
    EXPECT_FALSE(std::filesystem::exists(orphan_path));
    EXPECT_EQ(reopened->GetOutOfLineStore()->VerifyAll(), Status::kSuccess);
    auto ctx = reopened->BeginReadOnlyContext();
    auto rows = ExecCollect(*reopened, ctx, "SELECT body FROM o WHERE id = 1");
    ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
    ASSERT_EQ(rows.Value().size(), 1U);
    EXPECT_EQ(rows.Value()[0][0], StrVal(payload));
    reopened->DeleteAll();
  }
}

class ScopedMemoryBudgetGuard {
 public:
  ScopedMemoryBudgetGuard(size_t limit_bytes, size_t storage_limit_bytes = 0) {
    auto& budget = ProcessMemoryBudget::Global();
    budget.ResetTestKnobs();
    budget.ResetForTest(limit_bytes, storage_limit_bytes,
                        /*columnar_limit_bytes=*/0,
                        /*check_rss_pressure=*/false);
  }
  ScopedMemoryBudgetGuard(const ScopedMemoryBudgetGuard&) = delete;
  ScopedMemoryBudgetGuard& operator=(const ScopedMemoryBudgetGuard&) = delete;
  ScopedMemoryBudgetGuard(ScopedMemoryBudgetGuard&&) = delete;
  ScopedMemoryBudgetGuard& operator=(ScopedMemoryBudgetGuard&&) = delete;
  ~ScopedMemoryBudgetGuard() {
    auto& budget = ProcessMemoryBudget::Global();
    budget.ResetTestKnobs();
    budget.ResetForTest(ProcessMemoryBudget::kDefaultLimitBytes);
  }
};

TEST(OutOfLineStorageTest, TightTxBudgetSpillsPendingReadsAndReleasesOnAbort) {
  const std::string db_name = "ool_spill_abort_" + RandomString();
  const std::string payload =
      MakePattern(size_t{160} * 1024, 17, /*include_nul=*/true);
  ScopedMemoryBudgetGuard budget_guard(/*limit_bytes=*/size_t{12} * 1024 *
                                       1024);
  auto db_or = Database::Create(db_name);
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  std::unique_ptr<Database> db = db_or.MoveValue();
  {
    auto ctx = db->BeginContext();
    ASSERT_TRUE(
        db->CreateTable(ctx, Schema("p", {Column("id", ValueType::kInt64),
                                          Column("bin", ValueType::kBytes)}))
            .HasValue());
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  OutOfLineStore* store = db->GetOutOfLineStore();
  ASSERT_NE(store, nullptr);
  EXPECT_EQ(store->IoStats().pending_spill_bytes, 0U);
  ProcessMemoryCharge tx_pressure(MemoryPoolKind::kTx);
  while (tx_pressure.TryAdd(size_t{64} * 1024)) {
  }

  auto ctx = db->BeginContext();
  auto tbl = ctx.GetTable("p").MoveValue();
  auto pos_or =
      tbl->Insert(ctx.txn_, Row({Value(int64_t{1}), Value::Bytes(payload)}));
  ASSERT_TRUE(pos_or.HasValue()) << pos_or.GetStatus();
  const uint64_t spilled_during_txn = store->IoStats().pending_spill_bytes;
  auto full_read = tbl->Read(ctx.txn_, pos_or.Value(), /*resolve_head=*/false);
  ASSERT_TRUE(full_read.HasValue()) << full_read.GetStatus();
  OutOfLineValueId pending_id;
  {
    auto ref = ctx.txn_.GetPageManager()->GetPage(pos_or.Value().page_id, true);
    ASSERT_TRUE(ref.HasValue());
    auto refs = Row::ExtractOutOfLineRefs(
        ref.Value()->body.row_page.LivePacked().View(pos_or.Value().slot),
        tbl->GetSchema());
    ASSERT_TRUE(refs.HasValue());
    ASSERT_EQ(refs.Value().size(), 1U);
    pending_id = refs.Value()[0].id;
  }
  auto partial_read = store->ReadRange(ctx.txn_.ID(), pending_id,
                                       /*offset=*/50000, /*count=*/4096);
  ASSERT_TRUE(partial_read.HasValue()) << partial_read.GetStatus();
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);

  EXPECT_EQ(spilled_during_txn, payload.size());
  EXPECT_EQ(full_read.Value()[1], Value::Bytes(payload));
  EXPECT_EQ(partial_read.Value(), payload.substr(50000, 4096));
  EXPECT_EQ(store->IoStats().pending_spill_bytes, 0U);
  EXPECT_EQ(ProcessMemoryBudget::Global().TempBytesUsed(), 0U);
  tx_pressure.ReleaseAll();
  db->DeleteAll();
}

TEST(OutOfLineStorageTest,
     TightTxBudgetSpilledValuePersistsAcrossCheckpointAndReopen) {
  const std::string db_name = "ool_spill_ckpt_" + RandomString();
  const std::string payload =
      MakePattern(size_t{160} * 1024, 33, /*include_nul=*/false);
  ScopedMemoryBudgetGuard budget_guard(/*limit_bytes=*/size_t{12} * 1024 *
                                       1024);
  {
    auto db_or = Database::Create(db_name);
    ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
    std::unique_ptr<Database> db = db_or.MoveValue();
    {
      auto ctx = db->BeginContext();
      ASSERT_TRUE(db->CreateTable(
                        ctx, Schema("c", {Column("id", ValueType::kInt64),
                                          Column("body", ValueType::kVarChar)}))
                      .HasValue());
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    OutOfLineStore* store = db->GetOutOfLineStore();
    ASSERT_NE(store, nullptr);
    ProcessMemoryCharge tx_pressure(MemoryPoolKind::kTx);
    while (tx_pressure.TryAdd(size_t{64} * 1024)) {
    }

    {
      auto ctx = db->BeginContext();
      auto tbl = ctx.GetTable("c").MoveValue();
      auto pos =
          tbl->Insert(ctx.txn_, Row({Value(int64_t{1}), StrVal(payload)}));
      ASSERT_TRUE(pos.HasValue()) << pos.GetStatus();
      EXPECT_EQ(store->IoStats().pending_spill_bytes, payload.size());
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
      EXPECT_EQ(store->IoStats().pending_spill_bytes, payload.size());
    }
    ASSERT_TRUE(db->WriteCheckpoint(false).HasValue());

    EXPECT_EQ(store->IoStats().pending_spill_bytes, 0U);
    EXPECT_EQ(ProcessMemoryBudget::Global().TempBytesUsed(), 0U);
    EXPECT_EQ(store->VerifyAll(), Status::kSuccess);
    tx_pressure.ReleaseAll();
    db->EmulateCrash();
  }

  {
    auto reopened_or = Database::Create(db_name);
    ASSERT_TRUE(reopened_or.HasValue()) << reopened_or.GetStatus();
    std::unique_ptr<Database> reopened = reopened_or.MoveValue();
    auto ctx = reopened->BeginReadOnlyContext();
    auto rows = ExecCollect(*reopened, ctx, "SELECT id, body FROM c");

    ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
    ASSERT_EQ(rows.Value().size(), 1U);
    EXPECT_EQ(rows.Value()[0][0], Value(int64_t{1}));
    EXPECT_EQ(rows.Value()[0][1], StrVal(payload));
    EXPECT_EQ(reopened->GetOutOfLineStore()->IoStats().pending_spill_bytes, 0U);
    reopened->DeleteAll();
  }
}

TEST(OutOfLineStorageTest, WalOnlyRecoveryUnderTightTxBudgetSpillsAndRecovers) {
  const std::string db_name = "ool_spill_rec_" + RandomString();
  const std::string payload =
      MakePattern(size_t{160} * 1024, 51, /*include_nul=*/true);
  {
    auto db_or = Database::Create(db_name);
    ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
    std::unique_ptr<Database> db = db_or.MoveValue();
    {
      auto ctx = db->BeginContext();
      ASSERT_TRUE(
          db->CreateTable(ctx, Schema("w", {Column("id", ValueType::kInt64),
                                            Column("bin", ValueType::kBytes)}))
              .HasValue());
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
    }
    {
      auto ctx = db->BeginContext();
      auto tbl = ctx.GetTable("w").MoveValue();
      ASSERT_TRUE(
          tbl->Insert(ctx.txn_, Row({Value(int64_t{7}), Value::Bytes(payload)}))
              .HasValue());
      ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
      ASSERT_EQ(ctx.txn_.CommitWait(), Status::kSuccess);
    }
    db->EmulateCrash();
  }

  ScopedMemoryBudgetGuard budget_guard(/*limit_bytes=*/size_t{12} * 1024 *
                                       1024);
  ProcessMemoryCharge tx_pressure(MemoryPoolKind::kTx);
  ASSERT_TRUE(tx_pressure.TryAdd(size_t{1580} * 1024));
  const uint64_t spill_bytes_before =
      ProcessMemoryBudget::Global().TelemetrySnapshot().spill_bytes;
  auto reopened_or = Database::Create(db_name);
  ASSERT_TRUE(reopened_or.HasValue()) << reopened_or.GetStatus();
  std::unique_ptr<Database> reopened = reopened_or.MoveValue();
  OutOfLineStore* store = reopened->GetOutOfLineStore();
  ASSERT_NE(store, nullptr);
  const uint64_t spill_bytes_after =
      ProcessMemoryBudget::Global().TelemetrySnapshot().spill_bytes;
  tx_pressure.ReleaseAll();
  auto ctx = reopened->BeginReadOnlyContext();
  auto rows = ExecCollect(*reopened, ctx, "SELECT id, bin FROM w");

  EXPECT_GE(spill_bytes_after - spill_bytes_before, payload.size());
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
  ASSERT_EQ(rows.Value().size(), 1U);
  EXPECT_EQ(rows.Value()[0][0], Value(int64_t{7}));
  EXPECT_EQ(rows.Value()[0][1], Value::Bytes(payload));
  EXPECT_EQ(store->VerifyAll(), Status::kSuccess);
  EXPECT_EQ(store->IoStats().pending_spill_bytes, 0U);
  EXPECT_EQ(ProcessMemoryBudget::Global().TempBytesUsed(), 0U);
  reopened->DeleteAll();
}

}  // namespace
TEST(OutOfLineStorageTest, SharedPendingSpillFileAndConcurrentRecoveryStage) {
  const std::string db_name = "ool_shared_spill_" + RandomString(8);
  OutOfLineStore store(db_name);
  auto& budget = ProcessMemoryBudget::Global();
  const bool prev_spill = budget.AlwaysSpillEnabled();
  budget.SetTestAlwaysSpill(true);

  const std::string payload(8192, 'x');
  std::vector<OutOfLineValueId> ids;
  ids.reserve(32);
  for (int i = 0; i < 32; ++i) {
    uint32_t chunks = 0;
    uint32_t crc = 0;
    ASSIGN_OR_ASSERT_FAIL(
        OutOfLineValueId, id,
        store.StagePendingValue(101, payload, 4096, &chunks, &crc));
    ids.push_back(id);
  }
  for (const OutOfLineValueId& id : ids) {
    ASSIGN_OR_ASSERT_FAIL(std::string, got,
                          store.ReadFull(101, id, payload.size()));
    EXPECT_EQ(got, payload);
  }
  store.AbortTxn(101);

  // Concurrent StageRecoveryChunk for the same (owner, id) must share one
  // spill file and seal cleanly.
  OutOfLineValueId rec_id;
  rec_id.bytes[0] = 0xAB;
  const std::string c0(4096, 'a');
  const std::string c1(4096, 'b');
  const std::string whole = c0 + c1;
  Status s0 = Status::kSuccess;
  Status s1 = Status::kSuccess;
  std::thread t0([&] { s0 = store.StageRecoveryChunk(202, rec_id, 0, c0); });
  std::thread t1([&] { s1 = store.StageRecoveryChunk(202, rec_id, 1, c1); });
  t0.join();
  t1.join();
  ASSERT_EQ(s0, Status::kSuccess);
  ASSERT_EQ(s1, Status::kSuccess);
  const uint32_t whole_crc = Crc32cOf(whole.data(), whole.size());
  ASSERT_EQ(
      store.SealRecoveryValue(202, rec_id, whole.size(), 4096, 2, whole_crc),
      Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::string, recovered,
                        store.ReadFull(0, rec_id, whole.size()));
  EXPECT_EQ(recovered, whole);

  budget.SetTestAlwaysSpill(false);
  if (prev_spill) {
    budget.SetTestAlwaysSpill(true);
  }
}

}  // namespace tinylamb
