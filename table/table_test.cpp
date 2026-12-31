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

#include "table/table.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <future>
#include <iomanip>
#include <memory>
#include <new>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/incarnation.hpp"
#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "gtest/gtest.h"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
#include "index/index_schema.hpp"
#include "index/lsm_index.hpp"
#include "page/page_manager.hpp"
#include "recovery/recovery_manager.hpp"
#include "table/iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/search_index.hpp"
#include "table/tlcs_file.hpp"
#include "table/tlcs_import.hpp"
#include "transaction/transaction_manager.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
constexpr std::string_view kTableName = "SampleTable";
class TableTest : public ::testing::Test {
 public:
  void SetUp() override {
    prefix_ = "table_test-" + RandomString();
    Recover();
    TransactionContext ctx = rs_->BeginContext();
    Schema schema(kTableName, {Column("col1", ValueType::kInt64,
                                      Constraint(Constraint::kIndex)),
                               Column("col2", ValueType::kVarChar),
                               Column("col3", ValueType::kDouble)});
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    IndexSchema idx("idx1", {0, 1});
    ASSERT_SUCCESS(rs_->CreateIndex(ctx, schema.Name(), idx));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  void Recover() {
    if (rs_) {
      rs_->EmulateCrash();
      rs_.reset();
    }
    rs_ = Database::Create(prefix_).MoveValue();
  }

  void TearDown() override { rs_->DeleteAll(); }

  std::string prefix_;
  std::unique_ptr<Database> rs_;
};

TEST_F(TableTest, Construct_Default_Succeeds) {}

TEST_F(TableTest, GetIndexRejectsOutOfRangeOffsets) {
  const Table table;
  EXPECT_THROW(static_cast<void>(table.GetIndex(0)), std::out_of_range);
}

// sql_ooc_fuzzer finding: an open writer whose UPDATE relocated rows onto a
// new (unpublished) tail page made every concurrent snapshot reader wait the
// full 5 s tail timeout and then answer as if the table were EMPTY (the
// morsel planner swallowed the timeout).  The owner's uncommitted growth is
// invisible to other snapshots, so readers must end the chain there at once.
TEST_F(TableTest, SnapshotReaderSkipsAnOpenWritersUnpublishedTail) {
  const std::string name = "tail_reader";
  constexpr int64_t kRows = 40;
  {
    auto setup = rs_->BeginContext();
    ASSERT_SUCCESS(
        rs_->CreateTable(setup,
                         Schema(name, {Column("k", ValueType::kInt64),
                                       Column("v", ValueType::kVarChar)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, setup.GetTable(name));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_TRUE(table
                      ->Insert(setup.txn_,
                               Row({Value(i), Value(std::string(4000, 'a'))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  auto writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, wtable, writer.GetTable(name));
  std::vector<RowPosition> positions;
  for (auto it = wtable->BeginFullScan(writer.txn_); it.IsValid(); ++it) {
    positions.push_back(it.Position());
  }
  ASSERT_EQ(positions.size(), static_cast<size_t>(kRows));
  // Grow a handful of rows past what their pages can hold: they relocate to
  // a tail page only this writer may see until it commits.
  for (size_t i = 0; i < 4; ++i) {
    ASSERT_TRUE(wtable
                    ->Update(writer.txn_, positions[i],
                             Row({Value(static_cast<int64_t>(i)),
                                  Value(std::string(20000, 'b'))}))
                    .HasValue());
  }
  for (const bool read_only : {false, true}) {
    auto reader = read_only ? rs_->BeginReadOnlyContext() : rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rtable,
                          reader.GetTable(name));
    size_t rows = 0;
    Iterator it = rtable->BeginFullScan(reader.txn_);
    for (; it.IsValid(); ++it) {
      EXPECT_EQ((*it)[1].AsStringView().size(), 4000U);
      ++rows;
    }
    EXPECT_SUCCESS(it.GetStatus());
    EXPECT_EQ(rows, static_cast<size_t>(kRows));
    Status morsel_status = Status::kSuccess;
    const auto morsels =
        rtable->BuildScanMorsels(reader.txn_, 2, &morsel_status);
    EXPECT_SUCCESS(morsel_status);
    EXPECT_FALSE(morsels.empty());
    EXPECT_FALSE(reader.txn_.IsFailed());
    ASSERT_SUCCESS(reader.PreCommit());
  }
  ASSERT_SUCCESS(writer.PreCommit());
  auto after = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, atable, after.GetTable(name));
  size_t grown = 0;
  size_t rows = 0;
  for (auto it = atable->BeginFullScan(after.txn_); it.IsValid(); ++it) {
    ++rows;
    grown += (*it)[1].AsStringView().size() == 20000U ? 1 : 0;
  }
  EXPECT_EQ(rows, static_cast<size_t>(kRows));
  EXPECT_EQ(grown, 4U);
  ASSERT_SUCCESS(after.PreCommit());
}

TEST_F(TableTest, AuditMorselLeaseFailureMarksTransactionFailed) {
  auto pending_reader = rs_->BeginReadOnlyContext();
  auto retired_reader = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        pending_reader.GetTable(kTableName));
  auto dropper = rs_->BeginContext();
  ASSERT_SUCCESS(rs_->DropTable(dropper, kTableName));
  EXPECT_TRUE(table->BuildScanMorsels(pending_reader.txn_).empty());
  EXPECT_TRUE(pending_reader.txn_.IsFailed());
  ASSERT_SUCCESS(dropper.PreCommit());
  EXPECT_TRUE(table->BuildScanMorsels(retired_reader.txn_).empty());
  EXPECT_TRUE(retired_reader.txn_.IsFailed());
}

TEST_F(TableTest, Serialization_RoundTripsIncarnationAndReadsLegacyPayload) {
  Table table(Schema("serialized", {Column("value", ValueType::kInt64)}), 7,
              99);
  const std::string payload = Encode(table);
  ASSIGN_OR_ASSERT_FAIL(Table, decoded, Decode<Table>(payload));
  EXPECT_EQ(decoded.Incarnation(), 99U);

  std::stringstream legacy_stream;
  Encoder legacy_encoder(legacy_stream);
  const std::vector<Index> no_indexes;
  legacy_encoder << table.GetSchema() << table.FirstPageId()
                 << table.LastPageId() << no_indexes;
  ASSIGN_OR_ASSERT_FAIL(Table, legacy, Decode<Table>(legacy_stream.str()));
  EXPECT_EQ(legacy.Incarnation(), 0U);
}

TEST_F(TableTest, Insert_SingleRow_Succeeds) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  Row r({Value(1), Value("fuga"), Value(3.3)});

  ASSERT_SUCCESS(tbl->Insert(ctx.txn_, r).GetStatus());
}

TEST_F(TableTest, Read_AfterInsert_ReturnsInsertedRow) {
  TransactionContext ctx = rs_->BeginContext();
  Row r({Value(1), Value("string"), Value(3.3)});
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));

  ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl->Insert(ctx.txn_, r));
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, read,
                              tbl->Read(ctx.txn_, rp, /*resolve_head=*/false));

  ASSERT_EQ(read, r);
}

TEST_F(TableTest, Update_DuplicateKeyCompensation_DoesNotDeadlockOrLoseRow) {
  // PRODUCTION BUG (fixed): restore_physical_row() re-entered GetPage() on
  // the page whose exclusive latch the in-place update still held.  A failed
  // index insert (e.g. PK/UNIQUE violation) therefore threw
  // "Resource deadlock avoided" with the row already physically deleted.
  TransactionContext ctx = rs_->BeginContext();
  Schema schema("uniq_upd_tbl", {Column("id", ValueType::kInt64,
                                        Constraint(Constraint::kUnique)),
                                 Column("val", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(Table, created, rs_->CreateTable(ctx, schema));
  ASSERT_SUCCESS(ctx.txn_.PreCommit());

  TransactionContext ctx2 = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx2.GetTable("uniq_upd_tbl"));
  RowPosition first =
      tbl->Insert(ctx2.txn_, Row({Value(1), Value("a")})).Value();
  RowPosition second =
      tbl->Insert(ctx2.txn_, Row({Value(2), Value("b")})).Value();

  // Updating row 2 to id == 1 collides with row 1's unique key.
  const Status status =
      tbl->Update(ctx2.txn_, second, Row({Value(1), Value("b2")})).GetStatus();
  EXPECT_EQ(status, Status::kDuplicates);

  // Both rows must survive and read back their original values.
  ASSERT_SUCCESS_AND_EQ(tbl->Read(ctx2.txn_, first, /*resolve_head=*/false),
                        Row({Value(1), Value("a")}));
  ASSERT_SUCCESS_AND_EQ(tbl->Read(ctx2.txn_, second, /*resolve_head=*/false),
                        Row({Value(2), Value("b")}));

  size_t first_key_count = 0;
  for (Iterator it =
           tbl->BeginIndexScan(ctx2.txn_, tbl->GetIndex(0), Value(1), Value(1));
       it.IsValid(); ++it) {
    ++first_key_count;
  }
  size_t second_key_count = 0;
  for (Iterator it =
           tbl->BeginIndexScan(ctx2.txn_, tbl->GetIndex(0), Value(2), Value(2));
       it.IsValid(); ++it) {
    ++second_key_count;
  }
  EXPECT_EQ(first_key_count, 1U);
  EXPECT_EQ(second_key_count, 1U);
  ASSERT_SUCCESS(ctx2.txn_.PreCommit());

  TransactionContext verify = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, verified,
                              verify.GetTable("uniq_upd_tbl"));
  ASSERT_SUCCESS_AND_EQ(
      verified->Read(verify.txn_, first, /*resolve_head=*/false),
      Row({Value(1), Value("a")}));
  ASSERT_SUCCESS_AND_EQ(
      verified->Read(verify.txn_, second, /*resolve_head=*/false),
      Row({Value(2), Value("b")}));
  size_t verified_count = 0;
  for (Iterator it = verified->BeginIndexScan(
           verify.txn_, verified->GetIndex(0), Value(2), Value(2));
       it.IsValid(); ++it) {
    ++verified_count;
  }
  EXPECT_EQ(verified_count, 1U);
  ASSERT_SUCCESS(verify.txn_.PreCommit());
}

TEST_F(TableTest, Update_DuplicateKeyCompensation_AbortKeepsHeapAndIndex) {
  TransactionContext setup = rs_->BeginContext();
  Schema schema("uniq_upd_abort_tbl", {Column("id", ValueType::kInt64,
                                              Constraint(Constraint::kUnique)),
                                       Column("val", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(Table, created, rs_->CreateTable(setup, schema));
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  RowPosition first;
  RowPosition second;
  {
    TransactionContext seed = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                                seed.GetTable(schema.Name()));
    first = table->Insert(seed.txn_, Row({Value(1), Value("a")})).Value();
    second = table->Insert(seed.txn_, Row({Value(2), Value("b")})).Value();
    ASSERT_SUCCESS(seed.txn_.PreCommit());
  }

  TransactionContext update = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                              update.GetTable(schema.Name()));
  EXPECT_EQ(table->Update(update.txn_, second, Row({Value(1), Value("b2")}))
                .GetStatus(),
            Status::kDuplicates);
  EXPECT_FALSE(update.txn_.IsFailed());
  ASSERT_SUCCESS_AND_EQ(
      table->Read(update.txn_, second, /*resolve_head=*/false),
      Row({Value(2), Value("b")}));
  ASSERT_SUCCESS(update.txn_.Abort());

  TransactionContext verify = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, verified,
                              verify.GetTable(schema.Name()));
  ASSERT_SUCCESS_AND_EQ(
      verified->Read(verify.txn_, first, /*resolve_head=*/false),
      Row({Value(1), Value("a")}));
  ASSERT_SUCCESS_AND_EQ(
      verified->Read(verify.txn_, second, /*resolve_head=*/false),
      Row({Value(2), Value("b")}));
  size_t key_one = 0;
  size_t key_two = 0;
  for (Iterator it = verified->BeginIndexScan(
           verify.txn_, verified->GetIndex(0), Value(1), Value(1));
       it.IsValid(); ++it) {
    ++key_one;
  }
  for (Iterator it = verified->BeginIndexScan(
           verify.txn_, verified->GetIndex(0), Value(2), Value(2));
       it.IsValid(); ++it) {
    ++key_two;
  }
  EXPECT_EQ(key_one, 1U);
  EXPECT_EQ(key_two, 1U);
  ASSERT_SUCCESS(verify.txn_.PreCommit());
}

TEST_F(TableTest, Update_NoSpaceRecovery_PreservesRowWithoutIndex) {
  // PRODUCTION BUG (fixed): index-less tables never read the previous image,
  // so a failed relocation rewrote a 0-column (empty) image into the slot,
  // silently destroying the row.
  TransactionContext ctx = rs_->BeginContext();
  Schema schema("no_idx_tbl", {Column("c1", ValueType::kInt64),
                               Column("c2", ValueType::kArray)});
  ASSIGN_OR_ASSERT_FAIL(Table, created, rs_->CreateTable(ctx, schema));
  ASSERT_SUCCESS(ctx.txn_.PreCommit());

  TransactionContext ctx2 = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx2.GetTable("no_idx_tbl"));
  const Value orig_arr = Value::Array({Value(int64_t{1})}, "INT64");
  const RowPosition rp =
      tbl->Insert(ctx2.txn_, Row({Value(1), orig_arr})).Value();

  // An inline-only 5000-element ARRAY<INT64> (~50 KiB) exceeds any empty page
  // body and cannot be moved out-of-line; update must fail and the original
  // row must survive intact.
  std::vector<Value> huge_elems(5000, Value(int64_t{7}));
  const Status status =
      tbl->Update(ctx2.txn_, rp,
                  Row({Value(1), Value::Array(std::move(huge_elems), "INT64")}))
          .GetStatus();
  EXPECT_EQ(status.GetCode(), StatusCode::kTooBigData);
  ASSERT_SUCCESS_AND_EQ(tbl->Read(ctx2.txn_, rp, /*resolve_head=*/false),
                        Row({Value(1), orig_arr}));
}

TEST_F(TableTest,
       Update_RelocationReleasesSourceBeforeVersionedUniqueReinsert) {
  TransactionContext setup = rs_->BeginContext();
  Schema schema("relocate_versioned", {Column("k", ValueType::kInt64),
                                       Column("v", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(Table, created, rs_->CreateTable(setup, schema));
  ASSERT_SUCCESS(rs_->CreateIndex(setup, "relocate_versioned",
                                  IndexSchema("relocate_versioned_idx", {0}, {},
                                              IndexMode::kVersionedUnique)));
  ASSERT_SUCCESS(setup.PreCommit());

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                              ctx.GetTable("relocate_versioned"));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, position,
      table->Insert(ctx.txn_, Row({Value(1), Value("seed")})));
  ASSERT_SUCCESS(
      table->Insert(ctx.txn_, Row({Value(2), Value(std::string(500, 'y'))}))
          .GetStatus());
  const page_id_t initial_page = position.page_id;
  Row expected({Value(1), Value("seed")});
  for (size_t length = 250; length <= 32500; length += 250) {
    expected = Row({Value(1), Value(std::string(length, 'x'))});
    ASSIGN_OR_ASSERT_FAIL(RowPosition, moved,
                          table->Update(ctx.txn_, position, expected));
    position = moved;
  }
  EXPECT_NE(position.page_id, initial_page);
  ASSERT_SUCCESS_AND_EQ(table->Read(ctx.txn_, position, /*resolve_head=*/false),
                        expected);
}

TEST_F(TableTest, Update_CommittedRelocationSurvivesCrashReplay) {
  TransactionContext setup = rs_->BeginContext();
  Schema schema("relocation_crash", {Column("payload", ValueType::kVarChar)});
  ASSERT_SUCCESS(rs_->CreateTable(setup, schema).GetStatus());
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                              ctx.GetTable("relocation_crash"));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, position,
      table->Insert(ctx.txn_, Row({Value(std::string(256, 'a'))})));
  ASSERT_SUCCESS(table->Insert(ctx.txn_, Row({Value(std::string(16000, 'f'))}))
                     .GetStatus());
  const page_id_t initial_page = position.page_id;
  for (size_t length = 512; length <= 28000; length += 512) {
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, updated_position,
        table->Update(ctx.txn_, position,
                      Row({Value(std::string(length, 'b'))})));
    position = updated_position;
  }
  EXPECT_NE(position.page_id, initial_page);
  ASSERT_SUCCESS(ctx.txn_.PreCommit());

  Recover();
  TransactionContext read = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, reopened_table,
                              read.GetTable("relocation_crash"));
  Iterator iterator = reopened_table->BeginFullScan(read.txn_);
  size_t rows = 0;
  while (iterator.IsValid()) {
    ++rows;
    ++iterator;
  }
  EXPECT_EQ(rows, size_t{2});
  ASSERT_SUCCESS(read.txn_.PreCommit());
}

TEST_F(TableTest, UpdateRelocationHealsStaleTailHintAndKeepsOwnership) {
  for (bool commit : {false, true}) {
    const std::string name =
        commit ? "tail_update_commit" : "tail_update_abort";
    RowPosition original_position;
    const Row original({Value(16), Value(std::string(16000, 'a'))});
    const Row expanded({Value(16), Value(std::string(32000, 'b'))});
    {
      auto setup = rs_->BeginContext();
      ASSERT_SUCCESS(
          rs_->CreateTable(setup,
                           Schema(name, {Column("k", ValueType::kInt64),
                                         Column("v", ValueType::kVarChar)}))
              .GetStatus());
      // Persist the index/catalog before loading, leaving a conservative hint.
      ASSERT_SUCCESS(rs_->CreateIndex(
          setup, name,
          IndexSchema(name + "_pk", {0}, {}, IndexMode::kVersionedUnique)));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                            setup.GetTable(name));
      for (int64_t i = 0; i < 65; ++i) {
        ASSIGN_OR_ASSERT_FAIL(
            RowPosition, inserted,
            table->Insert(setup.txn_,
                          Row({Value(i), Value(std::string(16000, 'a'))})));
        if (i == 16) {
          original_position = inserted;
        }
      }
      ASSERT_SUCCESS(setup.PreCommit());
    }
    Recover();
    {
      auto reader = rs_->BeginContext();
      auto writer = rs_->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                            writer.GetTable(name));
      const page_id_t first = table->FirstPageId();
      ASSERT_NE(original_position.page_id, first);
      PageManager* pm = writer.txn_.GetPageManager();
      ASSERT_EQ(pm->GetTableTailFor(writer.txn_.ID(), first, first), first);
      ASSIGN_OR_ASSERT_FAIL(
          RowPosition, moved,
          table->Update(writer.txn_, original_position, expanded));
      ASSERT_NE(moved.page_id, original_position.page_id);
      EXPECT_EQ(pm->CheckTableTailPage(reader.txn_.ID(), first, moved.page_id),
                Status::kConflicts);
      ASSERT_SUCCESS_AND_EQ(
          table->Read(reader.txn_, original_position, /*resolve_head=*/false),
          original);
      ASSERT_SUCCESS_AND_EQ(
          table->Read(writer.txn_, moved, /*resolve_head=*/false), expanded);
      if (commit) {
        ASSERT_SUCCESS(writer.PreCommit());
        ASSERT_SUCCESS_AND_EQ(
            table->Read(reader.txn_, original_position, /*resolve_head=*/false),
            original);
      } else {
        ASSERT_SUCCESS(writer.txn_.Abort());
      }
      ASSERT_SUCCESS(reader.PreCommit());
    }
    Recover();
    auto fresh = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, fresh.GetTable(name));
    std::unordered_set<int64_t> keys;
    for (auto scan = table->BeginFullScan(fresh.txn_); scan.IsValid(); ++scan) {
      const Row& row = *scan;
      EXPECT_TRUE(keys.insert(row[0].value.int_value).second);
      EXPECT_EQ(row[1],
                row[0] == Value(16) && commit ? expanded[1] : original[1]);
    }
    EXPECT_EQ(keys.size(), 65);
    ASSERT_SUCCESS(fresh.PreCommit());
  }
}

TEST_F(TableTest, Update_SingleRow_UpdatesRowSuccessfully) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  Row new_row({Value(1), Value("hogefuga"), Value(99e8)});

  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp,
      tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(3.3)})));
  ASSERT_SUCCESS(tbl->Update(ctx.txn_, rp, new_row).GetStatus());
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, read,
                              tbl->Read(ctx.txn_, rp, /*resolve_head=*/false));

  ASSERT_EQ(read, new_row);
}

// P652/689: the before-image-taking Update overload must keep the heap and
// every index in exactly the same state as the auto-fetch overload does, and
// an empty hint must fall back to the internal read (the contract the
// executor's UPDATE pre-image cache relies on).
TEST_F(TableTest, UpdateWithSuppliedPreimageKeepsHeapAndIndexConsistent) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  const Row original({Value(7), Value("orig"), Value(1.5)});
  ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl->Insert(ctx.txn_, original));

  const Row moved({Value(8), Value("orig"), Value(1.5)});
  ASSIGN_OR_ASSERT_FAIL(RowPosition, rp2,
                        tbl->Update(ctx.txn_, rp, moved, original));
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, read,
                              tbl->Read(ctx.txn_, rp2, /*resolve_head=*/false));
  ASSERT_EQ(read, moved);

  // The col1 index must have followed the key change: stale 7 gone, 8 present.
  size_t stale_hits = 0;
  for (Iterator it =
           tbl->BeginIndexScan(ctx.txn_, tbl->GetIndex(0), Value(7), Value(7));
       it.IsValid(); ++it) {
    ++stale_hits;
  }
  EXPECT_EQ(stale_hits, 0U);
  size_t new_hits = 0;
  for (Iterator it =
           tbl->BeginIndexScan(ctx.txn_, tbl->GetIndex(0), Value(8), Value(8));
       it.IsValid(); ++it) {
    ++new_hits;
  }
  EXPECT_EQ(new_hits, 1U);

  // Empty hint behaves like the 3-arg overload (internal before-image read).
  const Row moved2({Value(9), Value("again"), Value(2.5)});
  ASSIGN_OR_ASSERT_FAIL(RowPosition, rp3,
                        tbl->Update(ctx.txn_, rp2, moved2, Row()));
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, read2,
                              tbl->Read(ctx.txn_, rp3, /*resolve_head=*/false));
  ASSERT_EQ(read2, moved2);
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, Update_MultipleRowsRepeatedly_UpdatesSuccessfully) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  std::vector<RowPosition> rps;

  for (int i = 0; i < 30; ++i) {
    Row new_row({Value(i), Value(RandomString(20)), Value(i * 99e8)});
    ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl->Insert(ctx.txn_, new_row));
    rps.push_back(rp);
  }
  for (int i = 0; i < 260; ++i) {
    Row new_row({Value(i), Value(RandomString(40)), Value(i * 99e8)});
    RowPosition pos = rps[static_cast<size_t>(i) % rps.size()];
    ASSIGN_OR_ASSERT_FAIL(RowPosition, new_pos,
                          tbl->Update(ctx.txn_, pos, new_row));
    rps[static_cast<size_t>(i) % rps.size()] = new_pos;
    ASSIGN_OR_ASSERT_FAIL_CONST(
        Row, read, tbl->Read(ctx.txn_, new_pos, /*resolve_head=*/false));
    EXPECT_EQ(read, new_row);
  }
}

TEST_F(TableTest, Delete_ExistingRow_MakesRowUnreadable) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));

  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp,
      tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(3.3)})));
  ASSERT_SUCCESS(tbl->Delete(ctx.txn_, rp));

  ASSERT_FAIL(tbl->Read(ctx.txn_, rp, /*resolve_head=*/false).GetStatus());
}

TEST_F(TableTest, Insert_MultipleRowsWithIndex_Succeeds) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));

  ASSERT_SUCCESS(
      tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(3.3)}))
          .GetStatus());
  ASSERT_SUCCESS(
      tbl->Insert(ctx.txn_, Row({Value(2), Value("hoge"), Value(4.8)}))
          .GetStatus());
  ASSERT_SUCCESS(
      tbl->Insert(ctx.txn_, Row({Value(3), Value("foo"), Value(1.5)}))
          .GetStatus());
}

TEST_F(TableTest, Update_RowWithIndex_PreservesRowPosition) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));

  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp0,
      tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(3.3)})));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp1,
      tbl->Insert(ctx.txn_, Row({Value(2), Value("hoge"), Value(4.8)})));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp2,
      tbl->Insert(ctx.txn_, Row({Value(3), Value("foo"), Value(1.5)})));
  ASSERT_NE(rp0, rp2);
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp3,
      tbl->Update(ctx.txn_, rp1, Row({Value(2), Value("baz"), Value(5.8)})));

  ASSERT_EQ(rp1, rp3);
}

TEST_F(TableTest, Delete_RowWithIndex_PreservesRemainingRowPositions) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));

  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp1,
      tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(3.3)})));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp2,
      tbl->Insert(ctx.txn_, Row({Value(2), Value("hoge"), Value(4.8)})));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp3,
      tbl->Insert(ctx.txn_, Row({Value(3), Value("foo"), Value(1.5)})));
  ASSERT_SUCCESS(tbl->Delete(ctx.txn_, rp1));

  ASSERT_NE(rp2, rp3);
  // Deleting rp1 must not disturb its neighbours: read both survivors back
  // and compare content, like index_test's delete coverage does.
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, read2,
                              tbl->Read(ctx.txn_, rp2, /*resolve_head=*/false));
  EXPECT_EQ(read2, Row({Value(2), Value("hoge"), Value(4.8)}));
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, read3,
                              tbl->Read(ctx.txn_, rp3, /*resolve_head=*/false));
  EXPECT_EQ(read3, Row({Value(3), Value("foo"), Value(1.5)}));
}

TEST_F(TableTest, Insert_DuplicateUniqueKey_ReturnsDuplicatesStatus) {
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(
      rs_->CreateIndex(ctx, kTableName, IndexSchema("col1_unique", {0})));
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSERT_SUCCESS(
      tbl->Insert(ctx.txn_, Row({Value(1), Value("first"), Value(3.3)}))
          .GetStatus());

  StatusOr<RowPosition> dup =
      tbl->Insert(ctx.txn_, Row({Value(1), Value("second"), Value(4.4)}));

  ASSERT_EQ(dup.GetStatus(), Status::kDuplicates);
}

TEST_F(TableTest, Insert_DuplicateUniqueKey_LeavesNoOrphanRow) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSERT_SUCCESS(
      tbl->Insert(ctx.txn_, Row({Value(1), Value("dup"), Value(3.3)}))
          .GetStatus());

  StatusOr<RowPosition> dup =
      tbl->Insert(ctx.txn_, Row({Value(1), Value("dup"), Value(5.5)}));
  ASSERT_EQ(dup.GetStatus(), Status::kDuplicates);

  size_t count = 0;
  Iterator it = tbl->BeginFullScan(ctx.txn_);
  while (it.IsValid()) {
    ++count;
    ++it;
  }
  ASSERT_EQ(count, 1U);
}

TEST_F(TableTest, Insert_NullUniqueKey_AllowsMultipleNullsAndDeletes) {
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(
      rs_->CreateIndex(ctx, kTableName, IndexSchema("col1_unique", {0})));
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  // SQL unique semantics: NULL != NULL, so any number of rows may carry a
  // NULL in a UNIQUE column; the second NULL key must not be rejected as a
  // duplicate of the first.
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp1,
      tbl->Insert(ctx.txn_, Row({Value(), Value("first"), Value(3.3)})));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp2,
      tbl->Insert(ctx.txn_, Row({Value(), Value("second"), Value(4.4)})));
  ASSERT_NE(rp1, rp2);

  size_t count = 0;
  Iterator it = tbl->BeginFullScan(ctx.txn_);
  while (it.IsValid()) {
    ++count;
    ++it;
  }
  ASSERT_EQ(count, 2U);

  // Deleting one NULL-keyed row must remove only that row's index entry;
  // the sibling NULL key must remain reachable.
  ASSERT_SUCCESS(tbl->Delete(ctx.txn_, rp1));
  count = 0;
  it = tbl->BeginFullScan(ctx.txn_);
  while (it.IsValid()) {
    ++count;
    ++it;
  }
  ASSERT_EQ(count, 1U);
}

TEST_F(TableTest, DmlRejectsNullPrimaryAndNotNullColumns) {
  TransactionContext setup = rs_->BeginContext();
  Schema schema(
      "non_null_constraints",
      {Column("pk", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("required", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("optional", ValueType::kInt64)});
  ASSERT_SUCCESS(rs_->CreateTable(setup, schema).GetStatus());
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                              ctx.GetTable(schema.Name()));
  EXPECT_EQ(
      table->Insert(ctx.txn_, Row({Value(), Value(1), Value(2)})).GetStatus(),
      Status::kInvalidArgument);
  EXPECT_EQ(
      table->Insert(ctx.txn_, Row({Value(1), Value(), Value(2)})).GetStatus(),
      Status::kInvalidArgument);

  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, position,
      table->Insert(ctx.txn_, Row({Value(1), Value(2), Value()})));
  EXPECT_EQ(
      table->Update(ctx.txn_, position, Row({Value(), Value(2), Value(3)}))
          .GetStatus(),
      Status::kInvalidArgument);
  EXPECT_EQ(
      table->Update(ctx.txn_, position, Row({Value(1), Value(), Value(3)}))
          .GetStatus(),
      Status::kInvalidArgument);
  ASSERT_SUCCESS_AND_EQ(table->Read(ctx.txn_, position, /*resolve_head=*/false),
                        Row({Value(1), Value(2), Value()}));
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

// A UNIQUE index stores NULL-bearing keys as multi-value lists (SQL says
// NULL != NULL) and every other key as a single value.  An ascending scan
// that reaches such a list after only single-value entries used to find the
// unpositioned offset sentinel, Clear() the iterator, and silently truncate
// the scan — which turned a DELETE-over-index-source into a partial delete.
TEST_F(TableTest, IndexScan_UniqueIndexNullKeyAfterSingleValueEntries) {
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(
      rs_->CreateIndex(ctx, kTableName, IndexSchema("col2_unique", {2})));
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSERT_SUCCESS(tbl->Insert(ctx.txn_, Row({Value(1), Value("a"), Value(3.3)}))
                     .GetStatus());
  ASSERT_SUCCESS(
      tbl->Insert(ctx.txn_, Row({Value(2), Value("b"), Value()})).GetStatus());
  ASSERT_SUCCESS(
      tbl->Insert(ctx.txn_, Row({Value(3), Value("c"), Value()})).GetStatus());
  const Index& idx = tbl->GetIndex(tbl->IndexCount() - 1);
  Iterator scan = tbl->BeginIndexScan(ctx.txn_, idx, Value(), Value());
  std::vector<int64_t> seen;
  while (scan.IsValid()) {
    if ((*scan).IsValid()) {
      seen.push_back((*scan)[0].value.int_value);
    }
    ++scan;
  }
  std::sort(seen.begin(), seen.end());
  ASSERT_EQ(seen.size(), 3U);
  EXPECT_EQ(seen[0], 1);
  EXPECT_EQ(seen[2], 3);
}

TEST_F(TableTest, IndexScan_VersionedUniqueIndex_ServesOldAndNewSnapshots) {
  {
    TransactionContext setup = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateIndex(
        setup, kTableName,
        IndexSchema("col3_versioned", {2}, {}, IndexMode::kVersionedUnique)));
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                                setup.GetTable(kTableName));
    ASSERT_SUCCESS(
        table->Insert(setup.txn_, Row({Value(1), Value("old"), Value(3.3)}))
            .GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }

  TransactionContext old_reader = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, old_table,
                              old_reader.GetTable(kTableName));
  const Index& versioned = old_table->GetIndex(old_table->IndexCount() - 1);

  {
    TransactionContext deleter = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                                deleter.GetTable(kTableName));
    Iterator rows = table->BeginFullScan(deleter.txn_);
    ASSERT_TRUE(rows.IsValid());
    ASSERT_SUCCESS(table->Delete(deleter.txn_, rows.Position()));
    ASSERT_SUCCESS(deleter.PreCommit());
  }

  EXPECT_FALSE(old_reader.txn_.IndexKeysMayBeStale(versioned.Root()));

  {
    TransactionContext inserter = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                                inserter.GetTable(kTableName));
    ASSERT_SUCCESS(
        table->Insert(inserter.txn_, Row({Value(2), Value("new"), Value(3.3)}))
            .GetStatus());
    ASSERT_SUCCESS(inserter.PreCommit());
  }

  auto visible_rows = [&](TransactionContext& context,
                          const std::shared_ptr<Table>& table) {
    const Index& idx = table->GetIndex(table->IndexCount() - 1);
    Iterator scan =
        table->BeginIndexScan(context.txn_, idx, Value(3.3), Value(3.3));
    std::vector<Row> rows;
    while (scan.IsValid()) {
      if ((*scan).IsValid()) {
        rows.push_back(*scan);
      }
      ++scan;
    }
    return rows;
  };

  const std::vector<Row> old_rows = visible_rows(old_reader, old_table);
  ASSERT_EQ(old_rows.size(), 1U);
  EXPECT_EQ(old_rows[0][1], Value("old"));

  TransactionContext current = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, current_table,
                              current.GetTable(kTableName));
  const std::vector<Row> current_rows = visible_rows(current, current_table);
  ASSERT_EQ(current_rows.size(), 1U);
  EXPECT_EQ(current_rows[0][1], Value("new"));
  EXPECT_EQ(current_table
                ->Insert(current.txn_,
                         Row({Value(3), Value("duplicate"), Value(3.3)}))
                .GetStatus(),
            Status::kDuplicates);
  ASSERT_SUCCESS(current.Abort());
  ASSERT_SUCCESS(old_reader.Abort());
}

TEST_F(TableTest, Insert_WhenSlotIsConflicted_SkipsHoleAndMaintainsIndexEntry) {
  TransactionContext setup = rs_->BeginContext();
  ASSERT_SUCCESS(
      rs_->CreateIndex(setup, kTableName, IndexSchema("probe_unique", {0})));
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl0,
                              setup.GetTable(kTableName));
  ASSERT_SUCCESS(
      tbl0->Insert(setup.txn_, Row({Value(10), Value("ctrl"), Value(9.9)}))
          .GetStatus());
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext t1 = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl1,
                              t1.GetTable(kTableName));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp1,
      tbl1->Insert(t1.txn_, Row({Value(1), Value("a"), Value(1.1)})));
  ASSERT_SUCCESS(tbl1->Delete(t1.txn_, rp1));

  TransactionContext t2 = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl2,
                              t2.GetTable(kTableName));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, inserted,
      tbl2->Insert(t2.txn_, Row({Value(2), Value("b"), Value(2.2)})));
  EXPECT_NE(inserted, rp1);

  size_t rows = 0;
  Iterator scan = tbl2->BeginFullScan(t2.txn_);
  while (scan.IsValid()) {
    ++rows;
    ++scan;
  }
  ASSERT_EQ(rows, 2U);

  size_t probe_entries = 0;
  for (size_t i = 0; i < tbl2->IndexCount(); ++i) {
    if (tbl2->GetIndex(i).sc_.name_ == "probe_unique") {
      Iterator key_scan = tbl2->BeginIndexScan(t2.txn_, tbl2->GetIndex(i),
                                               Value(2), Value(2), true);
      while (key_scan.IsValid()) {
        ++probe_entries;
        ++key_scan;
      }
    }
  }
  ASSERT_EQ(probe_entries, 1U);

  for (size_t i = 0; i < tbl2->IndexCount(); ++i) {
    if (tbl2->GetIndex(i).sc_.name_ == "probe_unique") {
      Iterator ctrl_scan = tbl2->BeginIndexScan(t2.txn_, tbl2->GetIndex(i),
                                                Value(10), Value(10), true);
      ASSERT_TRUE(ctrl_scan.IsValid());
    }
  }
  ASSERT_SUCCESS(t2.PreCommit());
  ASSERT_SUCCESS(t1.Abort());
}

TEST_F(TableTest, CreateIndex_WhenBackfillFails_CleansUpHalfBuiltIndex) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSERT_SUCCESS(tbl->Insert(ctx.txn_, Row({Value(7), Value("a"), Value(3.3)}))
                     .GetStatus());
  ASSERT_SUCCESS(tbl->Insert(ctx.txn_, Row({Value(7), Value("b"), Value(4.4)}))
                     .GetStatus());
  const size_t indexes_before = tbl->IndexCount();

  Status created =
      rs_->CreateIndex(ctx, kTableName, IndexSchema("dup_idx", {0}));
  ASSERT_EQ(created, Status::kDuplicates);

  ASSERT_EQ(tbl->IndexCount(), indexes_before);
  TransactionContext fresh_ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, reloaded,
                              fresh_ctx.GetTable(kTableName));
  ASSERT_EQ(reloaded->IndexCount(), indexes_before);

  ASSERT_SUCCESS(tbl->Insert(ctx.txn_, Row({Value(8), Value("c"), Value(5.5)}))
                     .GetStatus());

  ASSERT_SUCCESS(
      rs_->CreateIndex(fresh_ctx, kTableName, IndexSchema("col3_idx", {2})));
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, CreateIndexRejectsInvalidColumnsBeforeBuilding) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        ctx.GetTable(kTableName));
  const size_t indexes_before = table->IndexCount();
  const auto include_status = table->CreateIndex(
      ctx.txn_,
      IndexSchema("invalid_include", {0}, {3}, IndexMode::kNonUnique));
  EXPECT_EQ(include_status.GetCode(), StatusCode::kInvalidArgument);
  EXPECT_NE(include_status.GetMessage().find("INCLUDE"), std::string::npos);
  EXPECT_EQ(table->IndexCount(), indexes_before);

  const auto key_status =
      rs_->CreateIndex(ctx, kTableName, IndexSchema("invalid_key", {3}));
  EXPECT_EQ(key_status.GetCode(), StatusCode::kInvalidArgument);
  EXPECT_TRUE(ctx.txn_.WriteSetEmpty());
  ASSERT_SUCCESS(rs_->CreateIndex(ctx, kTableName,
                                  IndexSchema("valid_include", {0}, {2})));
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, Delete_WhenRowDeleted_RemovesOnlyItsOwnIndexEntries) {
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(
      rs_->CreateIndex(ctx, kTableName, IndexSchema("col1_idx", {0})));
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSERT_SUCCESS(
      tbl->Insert(ctx.txn_, Row({Value(1), Value("one"), Value(1.1)}))
          .GetStatus());
  ASSERT_SUCCESS(
      tbl->Insert(ctx.txn_, Row({Value(2), Value("two"), Value(2.2)}))
          .GetStatus());

  std::vector<RowPosition> victims;
  const Index& by_col1 = tbl->GetIndex(1);
  {
    Iterator it = tbl->BeginIndexScan(ctx.txn_, by_col1);
    while (it.IsValid()) {
      victims.push_back(it.Position());
      ++it;
    }
  }
  ASSERT_EQ(victims.size(), 2U);
  ASSERT_SUCCESS(tbl->Delete(ctx.txn_, victims.front()));

  size_t remaining = 0;
  Iterator it = tbl->BeginIndexScan(ctx.txn_, by_col1);
  while (it.IsValid()) {
    ++remaining;
    EXPECT_NE(it.Position(), victims.front());
    ++it;
  }
  ASSERT_EQ(remaining, 1U);
}

namespace {
std::string KeyPayload(int num, int width) {
  std::stringstream ss;
  ss << std::setw(width) << std::setfill('0') << num;
  return ss.str();
}
}  // namespace

TEST_F(TableTest, Insert_ManyRows_AllRowsAreReadable) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  std::unordered_set<Row> rows;
  rows.reserve(1000);
  std::unordered_set<RowPosition> rps;

  for (int i = 0; i < 1000; ++i) {
    std::string key = KeyPayload(i, 1000);
    Row new_row({Value(i), Value(std::move(key)), Value(i * 3.3)});
    ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl->Insert(ctx.txn_, new_row));
    rps.insert(rp);
    ASSIGN_OR_ASSERT_FAIL_CONST(
        Row, read, tbl->Read(ctx.txn_, rp, /*resolve_head=*/false));
    ASSERT_EQ(read, new_row);
    rows.insert(new_row);
  }

  for (const auto& row : rps) {
    ASSIGN_OR_ASSERT_FAIL_CONST(
        Row, read, tbl->Read(ctx.txn_, row, /*resolve_head=*/false));
    ASSERT_NE(rows.find(read), rows.end());
  }
}

TEST_F(TableTest, Update_ManyRowsUnderHeavyLoad_UpdatesSuccessfully) {
  constexpr int kCount = 50;
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  std::unordered_set<Row> rows;
  std::vector<RowPosition> rps;
  rps.reserve(kCount);

  for (int i = 0; i < kCount; ++i) {
    std::string key =
        RandomString(static_cast<size_t>(((19937 * i) % 120) + 10), false);
    Row new_row({Value(i), Value(std::move(key)), Value(i * 3.3)});
    ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl->Insert(ctx.txn_, new_row));
    rps.push_back(rp);
  }
  Row read;
  for (int i = 0; i < kCount * 4; ++i) {
    const size_t target = (static_cast<size_t>(i) * 63) % rps.size();
    RowPosition& pos = rps[target];
    std::string key =
        RandomString(static_cast<size_t>(((19937 * i) % 1000) + 800), false);
    Row new_row({Value(i), Value(std::move(key)), Value(i * 3.3)});
    ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl->Update(ctx.txn_, pos, new_row));
    rps[target] = rp;
  }
}

TEST_F(TableTest, Update_ReadOnlyTransaction_ReturnsConflicts) {
  RowPosition rp;
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ctx.GetTable(kTableName));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, inserted,
        tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(3.3)})));
    rp = inserted;
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  TransactionContext ctx = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSERT_EQ(tbl->Update(ctx.txn_, rp, Row({Value(1), Value("new"), Value(4.4)}))
                .GetStatus(),
            Status::kConflicts);
  ASSERT_EQ(tbl->Delete(ctx.txn_, rp), Status::kConflicts);
}

TEST_F(TableTest, Insert_WhenPageIsFull_AllocatesNewPage) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  std::vector<RowPosition> rps;
  rps.reserve(600);
  std::string payload(300, 'x');

  for (int i = 0; i < 600; ++i) {
    Row r({Value(i), Value(std::string(payload)), Value(i * 1.5)});
    ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl->Insert(ctx.txn_, r));
    rps.push_back(rp);
  }

  ASSERT_NE(rps.front().page_id, rps.back().page_id);
  for (int i = 0; i < 600; ++i) {
    ASSIGN_OR_ASSERT_FAIL_CONST(Row, read,
                                tbl->Read(ctx.txn_, rps[static_cast<size_t>(i)],
                                          /*resolve_head=*/false));
    ASSERT_EQ(read,
              Row({Value(i), Value(std::string(payload)), Value(i * 1.5)}));
  }
}

TEST_F(TableTest, NoWaitRejectsForeignTailBeforePublication) {
  rs_->SetDeadlockPolicy(Database::DeadlockPolicy::kNoWait);
  auto setup = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, table,
      rs_->CreateTable(
          setup, Schema("tail_nowait", {Column("v", ValueType::kVarChar)})));
  ASSERT_SUCCESS(setup.PreCommit());
  auto owner = rs_->BeginContext();
  auto waiter = rs_->BeginContext();
  PageManager* pm = owner.txn_.GetPageManager();
  const page_id_t head = table.FirstPageId();
  ASSERT_SUCCESS(pm->ReserveTableTail(owner.txn_, head, head));
  const Status reserved = pm->ReserveTableTail(waiter.txn_, head, head);
  EXPECT_EQ(reserved, Status::kConflicts);
  EXPECT_EQ(reserved.GetMessage(),
            "table tail reservation held by another transaction");
  ASSIGN_OR_ASSERT_FAIL(PageRef, successor,
                        pm->AllocateNewPage(owner.txn_, PageType::kRowPage));
  const page_id_t tail = successor->PageID();
  successor.PageUnlock();
  ASSERT_SUCCESS(pm->LinkReservedTableTail(owner.txn_.ID(), head, head, tail));
  const Status waited = pm->WaitForTableTailPage(waiter.txn_, head, tail);
  EXPECT_EQ(waited, Status::kConflicts);
  EXPECT_EQ(waited.GetMessage(), "table tail is unpublished");
  ASSERT_SUCCESS(owner.txn_.Abort());
  EXPECT_SUCCESS(pm->WaitForTableTailPage(waiter.txn_, head, tail));
}

TEST_F(TableTest, AbortedTailReservationDoesNotClobberWaiterRow) {
  TransactionContext setup = rs_->BeginContext();
  Schema schema("tail_reservation", {Column("value", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(Table, created, rs_->CreateTable(setup, schema));
  page_id_t first_page = created.FirstPageId();
  {
    PageRef page = setup.txn_.GetPageManager()->GetPage(first_page).MoveValue();
    ASSERT_FALSE(page.IsNull());
    const size_t payload_size = page->body.row_page.FreeSizeForTest() - 64;
    ASSERT_GT(payload_size, 1024U);
    Row row({Value(std::string(payload_size, 'a'))});
    std::string image(row.Size(), '\0');
    row.Serialize(image.data());
    ASSERT_SUCCESS(page->Insert(setup.txn_, image).GetStatus());
  }
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext owner = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, owner_table,
                              owner.GetTable("tail_reservation"));
  ASSERT_SUCCESS(
      owner_table->Insert(owner.txn_, Row({Value(std::string(32, 'o'))}))
          .GetStatus());
  {
    PageRef page = owner.txn_.GetPageManager()->GetPage(first_page).MoveValue();
    ASSERT_FALSE(page.IsNull());
    EXPECT_LT(page->body.row_page.FreeSizeForTest(), 2048U);
    EXPECT_NE(page->body.row_page.next_page_id_, 0U);
  }

  TransactionContext waiter = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, waiter_table,
                              waiter.GetTable("tail_reservation"));
  auto waiter_result = std::async(std::launch::async, [&] {
    return waiter_table->Insert(waiter.txn_,
                                Row({Value(std::string(32, 'w'))}));
  });
  ASSERT_EQ(waiter_result.wait_for(std::chrono::milliseconds(50)),
            std::future_status::timeout);

  ASSERT_SUCCESS(owner.txn_.Abort());
  ASSERT_EQ(waiter_result.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  const StatusOr<RowPosition> committed_position = waiter_result.get();
  ASSERT_SUCCESS(committed_position.GetStatus());
  ASSERT_SUCCESS(waiter.txn_.PreCommit());

  TransactionContext verify = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, verified,
                              verify.GetTable("tail_reservation"));
  ASSIGN_OR_ASSERT_FAIL_CONST(
      Row, committed_row,
      verified->Read(verify.txn_, committed_position.Value(),
                     /*resolve_head=*/false));
  EXPECT_EQ(committed_row[0].value.varchar_value, std::string(32, 'w'));
  size_t rows = 0;
  Iterator iterator = verified->BeginFullScan(verify.txn_);
  while (iterator.IsValid()) {
    ++rows;
    ++iterator;
  }
  EXPECT_EQ(iterator.GetStatus(), Status::kSuccess);
  EXPECT_EQ(rows, 2U);
  ASSERT_SUCCESS(verify.txn_.PreCommit());
}

TEST_F(TableTest, Update_NonIndexedColumn_PreservesRowPosition) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp,
      tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(3.3)})));

  Row updated({Value(1), Value("string"), Value(9.9)});
  ASSIGN_OR_ASSERT_FAIL(RowPosition, new_pos,
                        tbl->Update(ctx.txn_, rp, updated));

  ASSERT_EQ(new_pos, rp);
  ASSIGN_OR_ASSERT_FAIL_CONST(
      Row, read, tbl->Read(ctx.txn_, new_pos, /*resolve_head=*/false));
  ASSERT_EQ(read, updated);
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, Update_IncludeColumn_UpdatesRowSuccessfully) {
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(
      rs_->CreateIndex(ctx, kTableName, IndexSchema("idx_inc", {0}, {2})));
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp,
      tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(3.3)})));

  Row updated({Value(1), Value("string"), Value(7.7)});
  ASSIGN_OR_ASSERT_FAIL(RowPosition, new_pos,
                        tbl->Update(ctx.txn_, rp, updated));
  ASSERT_SUCCESS(ctx.txn_.PreCommit());

  TransactionContext read_ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl2,
                              read_ctx.GetTable(kTableName));
  ASSIGN_OR_ASSERT_FAIL_CONST(
      Row, read, tbl2->Read(read_ctx.txn_, new_pos, /*resolve_head=*/false));
  ASSERT_EQ(read, updated);
  ASSERT_SUCCESS(read_ctx.txn_.PreCommit());
}

TEST_F(TableTest, BeginMorselScan_WithMorsels_ScansAllRows) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  std::string payload(200, 'x');
  for (int i = 0; i < 400; ++i) {
    Row r({Value(i), Value(std::string(payload)), Value(i * 1.5)});
    ASSERT_SUCCESS(tbl->Insert(ctx.txn_, r).GetStatus());
  }

  std::vector<Table::ScanMorsel> morsels = tbl->BuildScanMorsels(ctx.txn_, 2);
  ASSERT_FALSE(morsels.empty());

  size_t count = 0;
  for (const auto& morsel : morsels) {
    Iterator it = tbl->BeginMorselScan(ctx.txn_, morsel);
    while (it.IsValid()) {
      ++count;
      ++it;
    }
  }
  ASSERT_EQ(count, 400U);
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, BeginIndexScan_FullRange_ScansAllRows) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  for (int i = 0; i < 20; ++i) {
    Row r({Value(i), Value("str" + std::to_string(i)), Value(1.0 * i)});
    ASSERT_SUCCESS(tbl->Insert(ctx.txn_, r).GetStatus());
  }
  const Index& index = tbl->GetIndex(0);

  Iterator asc = tbl->BeginIndexScan(ctx.txn_, index, Value(), Value(), true);
  int asc_count = 0;
  while (asc.IsValid()) {
    ++asc_count;
    ++asc;
  }
  Iterator desc = tbl->BeginIndexScan(ctx.txn_, index, Value(), Value(), false);
  int desc_count = 0;
  while (desc.IsValid()) {
    ++desc_count;
    ++desc;
  }
  Iterator vec = tbl->BeginIndexScan(ctx.txn_, index, std::vector<Value>{},
                                     std::vector<Value>{}, true);
  int vec_count = 0;
  while (vec.IsValid()) {
    ++vec_count;
    ++vec;
  }

  ASSERT_EQ(asc_count, 20);
  ASSERT_EQ(desc_count, 20);
  ASSERT_EQ(vec_count, 20);
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest,
       AvailableKeyIndex_WhenQueried_ReturnsSchemaSlotsAndOutputsStream) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));

  auto available = tbl->AvailableKeyIndex();
  ASSERT_EQ(available.size(), 1U);
  ASSERT_EQ(available.count(0), 1U);

  std::stringstream ss;
  ss << *tbl;
  EXPECT_NE(ss.str().find("Table(schema="), std::string::npos);
  // T2113: the dump must carry the persisted incarnation seed and the live
  // clustered-order proof inputs (layout generation + rewrite latch) that
  // ClusteredOrderColumn keys off; four fields hid them.
  EXPECT_NE(ss.str().find("incarnation="), std::string::npos) << ss.str();
  EXPECT_NE(ss.str().find("layout_generation="), std::string::npos) << ss.str();
  EXPECT_NE(ss.str().find("rows_rewritten_in_place="), std::string::npos)
      << ss.str();
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, Recover_AfterCrashWithIndex_RestoresCatalogAndIndex) {
  Recover();
  TransactionContext ctx = rs_->BeginContext();

  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  EXPECT_EQ(tbl->GetSchema().Name(), kTableName);
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, Recover_AfterCommitAndCrash_RestoresCommittedRow) {
  RowPosition rp;
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ctx.GetTable(kTableName));
    const Row r({Value(42), Value("survivor"), Value(3.5)});
    ASSIGN_OR_ASSERT_FAIL(RowPosition, inserted, tbl->Insert(ctx.txn_, r));
    rp = inserted;
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  Recover();

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, read,
                              tbl->Read(ctx.txn_, rp, /*resolve_head=*/false));
  EXPECT_EQ(read, (Row({Value(42), Value("survivor"), Value(3.5)})));
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, Recover_AcrossTwoCrashCycles_AccumulatesAllCommittedRows) {
  auto InsertRow = [this](int64_t id, const char* name) {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ctx.GetTable(kTableName));
    EXPECT_TRUE(tbl->Insert(ctx.txn_, Row({Value(id), Value(name), Value(1.0)}))
                    .HasValue());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  };
  InsertRow(1, "before-crash");
  Recover();
  InsertRow(2, "after-crash");
  Recover();

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  size_t seen = 0;
  for (Iterator iter = tbl->BeginFullScan(ctx.txn_); iter.IsValid(); ++iter) {
    ++seen;
    const Row& row = *iter;
    ASSERT_EQ(row.values_.size(), 3U);
    EXPECT_TRUE(row.values_[0].value.int_value == 1 ||
                row.values_[0].value.int_value == 2);
  }
  EXPECT_EQ(seen, 2U);
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, BeginFullScan_AcrossMultiplePages_ReturnsAllRows) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  for (int i = 0; i < 20; ++i) {
    std::string large_payload(4096, 'a');
    Row r({Value(i), Value(std::move(large_payload)), Value(i * 1.5)});
    ASSERT_SUCCESS(tbl->Insert(ctx.txn_, r).GetStatus());
  }

  size_t count = 0;
  for (Iterator iter = tbl->BeginFullScan(ctx.txn_); iter.IsValid(); ++iter) {
    ++count;
    EXPECT_EQ((*iter).values_.size(), 3U);
  }
  EXPECT_EQ(count, 20U);
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, Update_IndexedRow_ReadsBackUpdatedValues) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  Row initial_row({Value(100), Value("initial"), Value(1.0)});
  ASSIGN_OR_ASSERT_FAIL(RowPosition, pos, tbl->Insert(ctx.txn_, initial_row));

  Row updated_row({Value(200), Value("updated"), Value(2.0)});
  ASSERT_SUCCESS(tbl->Update(ctx.txn_, pos, updated_row).GetStatus());

  ASSIGN_OR_ASSERT_FAIL_CONST(Row, read_back,
                              tbl->Read(ctx.txn_, pos, /*resolve_head=*/false));
  EXPECT_EQ(read_back[0], Value(200));
  EXPECT_EQ(read_back[1], Value("updated"));
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, Serialize_TooLargeRow_Aborts) {
  std::string huge_payload(65536, 'x');
  Row huge_row({Value(1), Value(std::move(huge_payload)), Value(1.0)});
  std::vector<char> buf(huge_row.Size());
  // The fixture's Database runs background WAL/checkpoint threads; the
  // default "fast" death-test style forks that multi-threaded child and
  // intermittently loses the CHECK message. threadsafe re-executes in a
  // single-threaded child (same fix as table_statistics_test.cpp).
  testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_DEATH((void)huge_row.Serialize(buf.data()), "too long");
  testing::FLAGS_gtest_death_test_style = "fast";
}

TEST_F(TableTest,
       BeginFullScan_WithProjectionAndKeyFilter_ReturnsMatchingRows) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  for (int i = 0; i < 10; ++i) {
    Row r({Value(i), Value("row_" + std::to_string(i)),
           Value(static_cast<double>(i))});
    ASSERT_SUCCESS(tbl->Insert(ctx.txn_, r).GetStatus());
  }

  std::vector<slot_t> proj = {0, 2};
  std::unordered_set<int64_t> key_set = {2, 5, 8};
  Iterator iter = tbl->BeginFullScan(ctx.txn_, proj, &key_set, 0, nullptr);
  std::unordered_set<int64_t> seen;
  for (; iter.IsValid(); ++iter) {
    const Row& r = *iter;
    ASSERT_EQ(r.values_.size(), 2U);
    ASSERT_EQ(r[0].type, ValueType::kInt64);
    const int64_t key = r[0].value.int_value;
    EXPECT_TRUE(key_set.contains(key));
    EXPECT_EQ(r[1], Value(static_cast<double>(key)));
    seen.insert(key);
  }
  EXPECT_EQ(seen, key_set);

  {
    auto morsels = tbl->BuildScanMorsels(ctx.txn_, 2);
    EXPECT_FALSE(morsels.empty());
    Iterator m_iter = tbl->BeginMorselScan(ctx.txn_, morsels.front(), proj);
    EXPECT_TRUE(m_iter.IsValid());
  }

  ASSERT_SUCCESS(ctx.txn_.PreCommit());
}

TEST_F(TableTest, UnfinishedDropContextDestructorRestoresTable) {
  TransactionContext writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                              writer.GetTable(kTableName));
  ASSERT_SUCCESS(
      table->Insert(writer.txn_, Row({Value(1), Value("one"), Value(1.0)}))
          .GetStatus());
  ASSERT_SUCCESS(writer.txn_.PreCommit());

  {
    TransactionContext dropper = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->DropTable(dropper, kTableName));
  }

  TransactionContext reader = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, restored,
                              reader.GetTable(kTableName));
  ASSIGN_OR_ASSERT_FAIL_CONST(
      Row, row,
      restored->Read(reader.txn_, RowPosition(table->FirstPageId(), 0),
                     /*resolve_head=*/false));
  EXPECT_EQ(row[0], Value(1));
}

TEST_F(TableTest, UnfinishedDmlDestructorReleasesIndexMutation) {
  RowPosition position;
  {
    TransactionContext seed = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                                seed.GetTable(kTableName));
    position =
        table->Insert(seed.txn_, Row({Value(1), Value("old"), Value(1.0)}))
            .Value();
    ASSERT_SUCCESS(seed.txn_.PreCommit());
  }
  {
    TransactionContext writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                                writer.GetTable(kTableName));
    ASSERT_SUCCESS(table
                       ->Update(writer.txn_, position,
                                Row({Value(2), Value("new"), Value(2.0)}))
                       .GetStatus());
  }

  TransactionContext reader = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                              reader.GetTable(kTableName));
  const Index& index = table->GetIndex(0);
  EXPECT_FALSE(reader.txn_.IndexKeysMayBeStale(index.Root()));
  ASSERT_SUCCESS_AND_EQ(
      table->Read(reader.txn_, position, /*resolve_head=*/false),
      Row({Value(1), Value("old"), Value(1.0)}));
  size_t old_key_count = 0;
  size_t new_key_count = 0;
  for (Iterator it =
           table->BeginIndexScan(reader.txn_, index, Value(1), Value(1));
       it.IsValid(); ++it) {
    ++old_key_count;
  }
  for (Iterator it =
           table->BeginIndexScan(reader.txn_, index, Value(2), Value(2));
       it.IsValid(); ++it) {
    ++new_key_count;
  }
  EXPECT_EQ(old_key_count, 1U);
  EXPECT_EQ(new_key_count, 0U);
  ASSERT_SUCCESS(reader.txn_.PreCommit());
}

TEST_F(TableTest, DropTableWaitsForActiveFullScan) {
  TransactionContext writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, writer_table,
                              writer.GetTable(kTableName));
  ASSERT_SUCCESS(
      writer_table
          ->Insert(writer.txn_, Row({Value(1), Value("one"), Value(1.0)}))
          .GetStatus());
  ASSERT_SUCCESS(writer.txn_.PreCommit());

  TransactionContext reader = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, reader_table,
                              reader.GetTable(kTableName));
  std::future<Status> drop_future;
  {
    Iterator scan = reader_table->BeginFullScan(reader.txn_);
    ASSERT_TRUE(scan.IsValid());
    std::promise<void> started;
    std::future<void> started_future = started.get_future();
    drop_future = std::async(std::launch::async, [this, &started]() {
      started.set_value();
      TransactionContext drop_context = rs_->BeginContext();
      Status status = rs_->DropTable(drop_context, kTableName);
      if (status != Status::kSuccess) {
        return status;
      }
      return drop_context.txn_.PreCommit();
    });
    started_future.wait();
    EXPECT_EQ(drop_future.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
  }
  EXPECT_EQ(drop_future.wait_for(std::chrono::seconds(30)),
            std::future_status::ready);
  EXPECT_EQ(drop_future.get(), Status::kSuccess);
}

TEST_F(TableTest, DropAbortReopensFullScan) {
  TransactionContext writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, writer_table,
                              writer.GetTable(kTableName));
  ASSERT_SUCCESS(
      writer_table
          ->Insert(writer.txn_, Row({Value(1), Value("one"), Value(1.0)}))
          .GetStatus());
  ASSERT_SUCCESS(writer.txn_.PreCommit());

  TransactionContext reader = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, reader_table,
                              reader.GetTable(kTableName));
  std::future<Status> drop_future;
  {
    Iterator scan = reader_table->BeginFullScan(reader.txn_);
    ASSERT_TRUE(scan.IsValid());
    std::promise<void> started;
    std::future<void> started_future = started.get_future();
    drop_future = std::async(std::launch::async, [this, &started]() {
      started.set_value();
      TransactionContext drop_context = rs_->BeginContext();
      Status status = rs_->DropTable(drop_context, kTableName);
      if (status != Status::kSuccess) {
        return status;
      }
      return drop_context.txn_.Abort();
    });
    started_future.wait();
    EXPECT_EQ(drop_future.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
  }
  EXPECT_EQ(drop_future.wait_for(std::chrono::seconds(30)),
            std::future_status::ready);
  EXPECT_EQ(drop_future.get(), Status::kSuccess);

  TransactionContext restored = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, restored_table,
                              restored.GetTable(kTableName));
  size_t rows = 0;
  Iterator scan = restored_table->BeginFullScan(restored.txn_);
  for (; scan.IsValid(); ++scan) {
    ++rows;
  }
  EXPECT_EQ(rows, 1U);
  ASSERT_SUCCESS(restored.txn_.PreCommit());
}

TEST_F(TableTest, DropTableRejectsSelfLeaseAndAbortsTransaction) {
  TransactionContext context = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, table,
                              context.GetTable(kTableName));
  ASSERT_SUCCESS(
      table->Insert(context.txn_, Row({Value(1), Value("one"), Value(1.0)}))
          .GetStatus());
  {
    Iterator scan = table->BeginFullScan(context.txn_);
    ASSERT_TRUE(scan.IsValid());
    EXPECT_EQ(rs_->DropTable(context, kTableName), Status::kConflicts);
  }
  EXPECT_TRUE(context.txn_.IsFailed());
  EXPECT_NE(context.txn_.PreCommit(), Status::kSuccess);
  ASSERT_SUCCESS(context.txn_.Abort());

  TransactionContext check = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, restored,
                              check.GetTable(kTableName));
  size_t rows = 0;
  Iterator scan = restored->BeginFullScan(check.txn_);
  for (; scan.IsValid(); ++scan) {
    ++rows;
  }
  EXPECT_EQ(rows, 0U);
  ASSERT_SUCCESS(check.txn_.PreCommit());
}

TEST_F(TableTest, DropTableWaitsForActiveIndexScan) {
  TransactionContext writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, writer_table,
                              writer.GetTable(kTableName));
  ASSERT_SUCCESS(
      writer_table
          ->Insert(writer.txn_, Row({Value(1), Value("one"), Value(1.0)}))
          .GetStatus());
  ASSERT_SUCCESS(writer.txn_.PreCommit());

  TransactionContext reader = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, reader_table,
                              reader.GetTable(kTableName));
  std::future<Status> drop_future;
  {
    Iterator scan = reader_table->BeginIndexScan(
        reader.txn_, reader_table->GetIndex(0), Value(1), Value(1));
    ASSERT_TRUE(scan.IsValid());
    EXPECT_TRUE(scan.Position().IsValid());
    std::promise<void> started;
    std::future<void> started_future = started.get_future();
    drop_future = std::async(std::launch::async, [this, &started]() {
      started.set_value();
      TransactionContext drop_context = rs_->BeginContext();
      Status status = rs_->DropTable(drop_context, kTableName);
      if (status != Status::kSuccess) {
        return status;
      }
      return drop_context.txn_.PreCommit();
    });
    started_future.wait();
    EXPECT_EQ(drop_future.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
  }
  EXPECT_EQ(drop_future.wait_for(std::chrono::seconds(30)),
            std::future_status::ready);
  EXPECT_EQ(drop_future.get(), Status::kSuccess);
}

TEST_F(TableTest, UniqueIndexWaitsForAbortedWriterAndSucceeds) {
  for (const IndexMode mode :
       {IndexMode::kUnique, IndexMode::kVersionedUnique}) {
    const std::string tbl_name =
        mode == IndexMode::kUnique ? "uniq_single_wait" : "uniq_ver_wait";
    {
      TransactionContext setup = rs_->BeginContext();
      Schema sc(tbl_name, {Column("k", ValueType::kInt64),
                           Column("v", ValueType::kInt64)});
      ASSERT_SUCCESS(rs_->CreateTable(setup, sc).GetStatus());
      ASSERT_SUCCESS(rs_->CreateIndex(
          setup, tbl_name, IndexSchema("idx_" + tbl_name, {0}, {}, mode)));
      ASSERT_SUCCESS(setup.txn_.PreCommit());
    }

    std::promise<void> s1_inserted;
    std::future<void> s1_inserted_fut = s1_inserted.get_future();
    std::promise<void> release_s1;
    std::future<void> release_s1_fut = release_s1.get_future();

    auto s1_worker = std::async(std::launch::async, [&]() {
      TransactionContext s1 = rs_->BeginContext();
      auto tbl = s1.GetTable(tbl_name).Value();
      Status s = tbl->Insert(s1.txn_, Row({Value(42), Value(1)})).GetStatus();
      s1_inserted.set_value();
      release_s1_fut.wait();
      EXPECT_EQ(s, Status::kSuccess);
      EXPECT_EQ(s1.txn_.Abort(), Status::kSuccess);
    });

    s1_inserted_fut.wait();

    std::promise<void> s2_started_promise;
    auto s2_started = s2_started_promise.get_future();
    auto s2_worker = std::async(std::launch::async, [&]() -> Status {
      s2_started_promise.set_value();
      TransactionContext s2 = rs_->BeginContext();
      auto tbl = s2.GetTable(tbl_name).Value();
      Status ins = tbl->Insert(s2.txn_, Row({Value(42), Value(2)})).GetStatus();
      if (ins != Status::kSuccess) {
        const Status abort_status = s2.txn_.Abort();
        if (abort_status != Status::kSuccess) {
          LOG(WARN) << "rollback after failed insert also failed: "
                    << abort_status;
        }
        return ins;
      }
      return s2.txn_.PreCommit();
    });

    s2_started.wait();
    EXPECT_EQ(s2_worker.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    release_s1.set_value();
    s1_worker.get();
    EXPECT_EQ(s2_worker.get(), Status::kSuccess);

    TransactionContext check = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                check.GetTable(tbl_name));
    size_t count = 0;
    for (Iterator it = tbl->BeginFullScan(check.txn_); it.IsValid(); ++it) {
      EXPECT_EQ((*it)[0], Value(42));
      EXPECT_EQ((*it)[1], Value(2));
      ++count;
    }
    EXPECT_EQ(count, 1U);
  }
}

TEST_F(TableTest, VersionedUniqueIndexRejectsPostSnapshotCommittedDuplicate) {
  {
    TransactionContext setup = rs_->BeginContext();
    Schema sc("uniq_post_snap",
              {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    ASSERT_SUCCESS(rs_->CreateTable(setup, sc).GetStatus());
    ASSERT_SUCCESS(rs_->CreateIndex(setup, "uniq_post_snap",
                                    IndexSchema("idx_uniq_post_snap", {0}, {},
                                                IndexMode::kVersionedUnique)));
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }

  TransactionContext s1 = rs_->BeginContext();
  TransactionContext s2 = rs_->BeginContext();

  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, t1,
                              s1.GetTable("uniq_post_snap"));
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, t2,
                              s2.GetTable("uniq_post_snap"));

  ASSERT_SUCCESS(t1->Insert(s1.txn_, Row({Value(42), Value(1)})).GetStatus());
  ASSERT_SUCCESS(s1.txn_.PreCommit());

  EXPECT_EQ(t2->Insert(s2.txn_, Row({Value(42), Value(2)})).GetStatus(),
            Status::kDuplicates);
  ASSERT_SUCCESS(s2.txn_.Abort());
}

TEST_F(TableTest,
       LsmScanRangeFiltersForeignUncommittedEntriesAndDestroyConflicts) {
  TransactionContext s1 = rs_->BeginContext();
  TransactionContext s2 = rs_->BeginContext();
  PageManager* pm = s1.txn_.GetPageManager();
  const page_id_t tree_id = 99999;
  const auto count_range = [&](Transaction& txn) {
    auto cursor = pm->OpenLsmScanCursor(tree_id, "", "", &txn, true);
    EXPECT_NE(cursor, nullptr);
    size_t count = 0;
    if (cursor != nullptr) {
      std::pair<std::string, std::string> kv;
      while (cursor->Next(&kv)) {
        ++count;
      }
      EXPECT_SUCCESS(cursor->status());
    }
    return count;
  };

  ASSERT_SUCCESS(pm->LsmInsert(s1.txn_, tree_id, "k1", "v1"));
  EXPECT_EQ(count_range(s1.txn_), 1U);
  EXPECT_EQ(count_range(s2.txn_), 0U);
  ASSERT_SUCCESS(s1.txn_.PreCommit());

  EXPECT_EQ(count_range(s2.txn_), 1U);

  TransactionContext d1 = rs_->BeginContext();
  ASSERT_SUCCESS(pm->LsmDestroy(d1.txn_, tree_id));
  EXPECT_EQ(pm->LsmInsert(s2.txn_, tree_id, "k2", "v2"), Status::kConflicts);
  ASSERT_SUCCESS(d1.txn_.Abort());
  ASSERT_SUCCESS(s2.txn_.Abort());
}

TEST_F(TableTest,
       UpdateRelocationWithSecondaryUniqueConflictRestoresOldRowImage) {
  RowPosition target_pos;
  {
    TransactionContext setup = rs_->BeginContext();
    Schema sc("reloc_comp",
              {Column("pk", ValueType::kInt64), Column("u", ValueType::kInt64),
               Column("pad", ValueType::kVarChar)});
    ASSERT_SUCCESS(rs_->CreateTable(setup, sc).GetStatus());
    ASSERT_SUCCESS(
        rs_->CreateIndex(setup, "reloc_comp",
                         IndexSchema("idx_pk", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(
        rs_->CreateIndex(setup, "reloc_comp",
                         IndexSchema("idx_u", {1}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                setup.GetTable("reloc_comp"));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, pos1,
        tbl->Insert(setup.txn_, Row({Value(1), Value(10), Value("small")})));
    target_pos = pos1;
    // Fill the first page so any large update to row 1 must relocate to a new
    // page.
    for (int i = 0; i < 12; ++i) {
      ASSERT_SUCCESS(
          tbl->Insert(setup.txn_, Row({Value(100 + i), Value(1000 + i),
                                       Value(std::string(1200, 'f'))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(
        tbl->Insert(setup.txn_, Row({Value(2), Value(20), Value("other")}))
            .GetStatus());
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable("reloc_comp"));
  // Update row (pk=1, u=10) with a huge payload (forcing page relocation) and
  // u=20 (which conflicts on the second unique index idx_u AFTER idx_pk was
  // updated to point at the relocated position).
  StatusOr<RowPosition> upd =
      tbl->Update(ctx.txn_, target_pos,
                  Row({Value(1), Value(20), Value(std::string(3000, 'Z'))}));
  EXPECT_EQ(upd.GetStatus(), Status::kDuplicates);
  // Even if the caller commits after handling the statement-level duplicate
  // error, the table and both unique indexes must still expose the original row
  // (1, 10, "small").
  ASSERT_SUCCESS(ctx.txn_.PreCommit());

  TransactionContext verify = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, vtbl,
                              verify.GetTable("reloc_comp"));
  bool found_pk1 = false;
  Iterator it = vtbl->BeginFullScan(verify.txn_);
  while (it.IsValid()) {
    const Row& r = *it;
    if (r[0] == Value(1)) {
      found_pk1 = true;
      EXPECT_EQ(r[1], Value(10));
      EXPECT_EQ(r[2], Value("small"));
    }
    ++it;
  }
  EXPECT_EQ(it.GetStatus(), Status::kSuccess);
  EXPECT_TRUE(found_pk1);
  ASSERT_SUCCESS(verify.txn_.PreCommit());
}

TEST_F(TableTest, CleanPageDirectoryCachesMorselsAndInvalidatesOnInsert) {
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ctx.GetTable(kTableName));
    std::string payload(300, 'a');
    for (int i = 0; i < 40; ++i) {
      ASSERT_SUCCESS(
          tbl->Insert(ctx.txn_,
                      Row({Value(i), Value(std::string(payload)), Value(1.0)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  size_t pages_before = 0;
  {
    TransactionContext ro = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ro.GetTable(kTableName));
    auto m1 = tbl->BuildScanMorsels(ro.txn_, 1);
    ASSERT_FALSE(m1.empty());
    pages_before = m1.size();
    auto dir = tbl->GetCleanPageDirectory();
    ASSERT_NE(dir, nullptr);
    EXPECT_EQ(dir->page_ids.size(), pages_before);
    auto m2 = tbl->BuildScanMorsels(ro.txn_, 1);
    EXPECT_EQ(m2.size(), pages_before);
    ASSERT_SUCCESS(ro.txn_.PreCommit());
  }
  // Insert enough rows to allocate new pages; LayoutGeneration() must bump so
  // the cached TablePageDirectory is invalidated and the new pages are visible.
  {
    TransactionContext wr = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                wr.GetTable(kTableName));
    std::string payload(1000, 'b');
    for (int i = 40; i < 120; ++i) {
      ASSERT_SUCCESS(
          tbl->Insert(wr.txn_,
                      Row({Value(i), Value(std::string(payload)), Value(2.0)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(wr.txn_.PreCommit());
  }
  {
    TransactionContext ro2 = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ro2.GetTable(kTableName));
    auto m3 = tbl->BuildScanMorsels(ro2.txn_, 1);
    EXPECT_GT(m3.size(), pages_before);
    size_t count = 0;
    for (const auto& m : m3) {
      Iterator it = tbl->BeginMorselScan(ro2.txn_, m);
      while (it.IsValid()) {
        ++count;
        ++it;
      }
      ASSERT_EQ(it.GetStatus(), Status::kSuccess);
    }
    EXPECT_EQ(count, 120U);
    ASSERT_SUCCESS(ro2.txn_.PreCommit());
  }
}

TEST_F(TableTest, InsertAndUpdateCanonicalizeIntSignInIndexes) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tbl,
      rs_->CreateTable(ctx, Schema("IntSignIdx",
                                   {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("v", ValueType::kVarChar)})));
  ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(int64_t{10}), Value("ten")}))
                     .GetStatus());
  ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(int64_t{5}).WithUnsigned(),
                                           Value("five")}))
                     .GetStatus());
  ASSERT_SUCCESS(ctx.PreCommit());

  {
    TransactionContext ro = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, read_tbl,
                                ro.GetTable("IntSignIdx"));
    std::vector<int64_t> seen;
    {
      Iterator idx =
          read_tbl->BeginIndexScan(ro.txn_, read_tbl->GetIndex(0),
                                   std::vector<Value>{}, std::vector<Value>{});
      while (idx.IsValid()) {
        seen.push_back((*idx)[0].value.int_value);
        ++idx;
      }
      ASSERT_SUCCESS(idx.GetStatus());
    }

    EXPECT_EQ(seen, (std::vector<int64_t>{5, 10}));
    ASSERT_SUCCESS(ro.PreCommit());
  }

  {
    TransactionContext upd = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, mut_tbl,
                                upd.GetTable("IntSignIdx"));
    RowPosition ten_pos;
    {
      Iterator find_ten =
          mut_tbl->BeginIndexScan(upd.txn_, mut_tbl->GetIndex(0),
                                  Value(int64_t{10}), Value(int64_t{10}));
      ASSERT_TRUE(find_ten.IsValid());
      ten_pos = find_ten.Position();
    }
    ASSERT_SUCCESS(
        mut_tbl
            ->Update(upd.txn_, ten_pos,
                     Row({Value(int64_t{2}).WithUnsigned(), Value("two")}))
            .GetStatus());
    ASSERT_SUCCESS(upd.PreCommit());
  }

  {
    TransactionContext ro2 = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, check_tbl,
                                ro2.GetTable("IntSignIdx"));
    std::vector<int64_t> after;
    {
      Iterator idx2 =
          check_tbl->BeginIndexScan(ro2.txn_, check_tbl->GetIndex(0),
                                    std::vector<Value>{}, std::vector<Value>{});
      while (idx2.IsValid()) {
        after.push_back((*idx2)[0].value.int_value);
        ++idx2;
      }
      ASSERT_SUCCESS(idx2.GetStatus());
    }
    EXPECT_EQ(after, (std::vector<int64_t>{2, 5}));
    ASSERT_SUCCESS(ro2.PreCommit());
  }
}

TEST_F(TableTest, UpdateBeforeImageHintRelocationAndUniqueInsertRollback) {
  Schema schema("upd_reloc", {Column("id", ValueType::kInt64),
                              Column("uniq_a", ValueType::kInt64),
                              Column("pad", ValueType::kVarChar)});
  RowPosition target_pos;
  Row initial_row;
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "upd_reloc", IndexSchema("idx_id", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "upd_reloc", IndexSchema("idx_ua", {1}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, "upd_reloc"));

    // First insert succeeds; second violates uniq_a after idx_id succeeded,
    // exercising insert rollback across both index delete and heap delete.
    initial_row = Row{Value(int64_t{1}), Value(int64_t{100}), Value("tiny")};
    ASSIGN_OR_ASSERT_FAIL(RowPosition, p0, tbl.Insert(ctx.txn_, initial_row));
    target_pos = p0;
    const Row dup_ua{Value(int64_t{2}), Value(int64_t{100}), Value("dup")};
    EXPECT_EQ(tbl.Insert(ctx.txn_, dup_ua).GetStatus(), Status::kDuplicates);

    // Fill the first page until the table overflows onto a second page so
    // replacing target_pos with a larger payload forces relocation.
    for (int64_t i = 10; i < 200; ++i) {
      const Row pad_row{Value(i), Value(i + 1000),
                        Value(std::string(1024, 'x'))};
      ASSIGN_OR_ASSERT_FAIL(RowPosition, p_pad, tbl.Insert(ctx.txn_, pad_row));
      if (p_pad.page_id != target_pos.page_id) {
        break;
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, "upd_reloc"));
    // Matching caller before-image hint fast path.
    const Row hinted_next{Value(int64_t{1}), Value(int64_t{100}),
                          Value("small2")};
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, rp1,
        tbl.Update(ctx.txn_, target_pos, hinted_next, initial_row));
    EXPECT_EQ(rp1, target_pos);

    // Stale caller before-image hint falls back to decoding actual slot.
    const Row next2{Value(int64_t{1}), Value(int64_t{100}), Value("small3")};
    ASSIGN_OR_ASSERT_FAIL(RowPosition, rp2,
                          tbl.Update(ctx.txn_, target_pos, next2, initial_row));
    EXPECT_EQ(rp2, target_pos);

    // Relocate row onto another page when updated payload outgrows free space.
    const Row wide_row{Value(int64_t{1}), Value(int64_t{200}),
                       Value(std::string(2400, 'w'))};
    ASSIGN_OR_ASSERT_FAIL(RowPosition, rp3,
                          tbl.Update(ctx.txn_, target_pos, wide_row, next2));
    EXPECT_NE(rp3.page_id, target_pos.page_id);

    // Relocation that violates uniq_a after deleting old keys rolls back
    // cleanly. Grow payload from small to wide while occupying rp3's page so it
    // relocates again during the failing unique update.
    ASSERT_EQ(tbl.Update(ctx.txn_, rp3,
                         Row{Value(int64_t{1}), Value(int64_t{200}),
                             Value("small_on_p2")},
                         wide_row)
                  .Value(),
              rp3);
    for (int64_t j = 300; j < 400; ++j) {
      const Row fill_p2{Value(j), Value(j + 1000),
                        Value(std::string(1200, 'f'))};
      ASSIGN_OR_ASSERT_FAIL(RowPosition, fp, tbl.Insert(ctx.txn_, fill_p2));
      if (fp.page_id != rp3.page_id) {
        break;
      }
    }
    const Row conflict_wide{Value(int64_t{1}), Value(int64_t{1010}),
                            Value(std::string(2400, 'c'))};
    EXPECT_EQ(tbl.Update(ctx.txn_, rp3, conflict_wide).GetStatus(),
              Status::kDuplicates);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(TableTest, CreateIndexRejectsOutOfRangeIncludeColumn) {
  Schema schema("idx_inc_oob", {Column("id", ValueType::kInt64),
                                Column("v", ValueType::kInt64)});
  TransactionContext ctx = rs_->BeginContext();
  ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, "idx_inc_oob"));
  ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(1), Value(2)}).HasValue());

  const Status bad_inc = rs_->CreateIndex(
      ctx, "idx_inc_oob",
      IndexSchema("bad_inc", {0}, {99}, IndexMode::kNonUnique));

  EXPECT_EQ(bad_inc.GetCode(), StatusCode::kInvalidArgument);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(TableTest, OversizedIncludePayloadReturnsTooBigDataInsteadOfAborting) {
  const std::string max_ok(65535, 'A');
  const std::string too_big(65536, 'B');

  for (const IndexMode mode : {IndexMode::kNonUnique, IndexMode::kUnique}) {
    const std::string tbl_name =
        mode == IndexMode::kNonUnique ? "inc_big_nonuniq" : "inc_big_uniq";
    Schema schema(tbl_name, {Column("a", ValueType::kInt64),
                             Column("s", ValueType::kVarChar)});
    {
      TransactionContext ctx = rs_->BeginContext();
      ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
      ASSERT_SUCCESS(
          rs_->CreateIndex(ctx, tbl_name, IndexSchema("cov", {0}, {1}, mode)));
      ASSERT_SUCCESS(ctx.PreCommit());
    }

    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, tbl_name));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, ok_pos,
        tbl.Insert(ctx.txn_, Row{Value(1), Value(std::string(max_ok))}));

    const StatusOr<RowPosition> ins_big =
        tbl.Insert(ctx.txn_, Row{Value(2), Value(std::string(too_big))});
    const StatusOr<RowPosition> upd_big = tbl.Update(
        ctx.txn_, ok_pos, Row{Value(1), Value(std::string(too_big))});

    EXPECT_EQ(ins_big.GetStatus(), Status::kTooBigData);
    EXPECT_EQ(upd_big.GetStatus(), Status::kTooBigData);
    ASSERT_SUCCESS_AND_EQ(tbl.Read(ctx.txn_, ok_pos, /*resolve_head=*/false),
                          Row({Value(1), Value(std::string(max_ok))}));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const std::string backfill_name = "inc_big_backfill";
  {
    TransactionContext ctx = rs_->BeginContext();
    Schema schema(backfill_name, {Column("a", ValueType::kInt64),
                                  Column("s", ValueType::kVarChar)});
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, backfill_name));
    ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(1), Value(std::string(too_big))})
                    .HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ctx = rs_->BeginContext();
  const Status backfill_nonuniq =
      rs_->CreateIndex(ctx, backfill_name,
                       IndexSchema("cov_nu", {0}, {1}, IndexMode::kNonUnique));
  const Status backfill_uniq = rs_->CreateIndex(
      ctx, backfill_name, IndexSchema("cov_u", {0}, {1}, IndexMode::kUnique));

  EXPECT_EQ(backfill_nonuniq, Status::kTooBigData);
  EXPECT_EQ(backfill_uniq, Status::kTooBigData);
  ASSERT_SUCCESS(ctx.Abort());
}

struct TableTestPeer {
  static void RecordMultipleVectorDeltas(const Table& table, Transaction& txn,
                                         const std::vector<RowPosition>& pos) {
    Table::RowMutationScope scope(table, txn, /*rewrites_in_place=*/true);
    for (const RowPosition& p : pos) {
      scope.RecordVectorDelta(p);
    }
  }
  static std::shared_ptr<TableIncarnation> Incarnation(const Table& table) {
    return table.incarnation_state_;
  }
};

TEST_F(TableTest, RowMutationScopePreservesMoreThanTwoVectorDeltas) {
  Schema schema("vec_delta_overflow", {Column("id", ValueType::kInt64)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, "vec_delta_overflow"));
  std::shared_ptr<TableIncarnation> inc = TableTestPeer::Incarnation(tbl);
  ASSERT_NE(inc, nullptr);
  inc->EnableVectorDeltaTracking();
  const uint64_t since_gen = inc->LayoutGeneration() + 1;
  const std::vector<RowPosition> expected = {
      RowPosition(10, 1), RowPosition(10, 2), RowPosition(11, 3),
      RowPosition(12, 4)};

  TableTestPeer::RecordMultipleVectorDeltas(tbl, ctx.txn_, expected);

  std::vector<std::pair<page_id_t, slot_t>> deltas;
  ASSERT_TRUE(inc->CollectVectorDeltas(since_gen, &deltas, ctx.txn_.ID()));
  ASSERT_EQ(deltas.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(deltas[i].first, expected[i].page_id);
    EXPECT_EQ(deltas[i].second, expected[i].slot);
  }
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(TableTest, CreateIndexAndSearchIndexRejectStaleSnapshotAfterCommit) {
  Schema schema("stale_idx_tbl", {Column("id", ValueType::kInt64),
                                  Column("body", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, "stale_idx_tbl"));
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row{Value(1), Value("alpha beta")}).HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ddl_ctx = rs_->BeginContext();
  {
    TransactionContext writer_ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl,
                          rs_->GetTable(writer_ctx, "stale_idx_tbl"));
    ASSERT_TRUE(
        tbl.Insert(writer_ctx.txn_, Row{Value(2), Value("quantum flux")})
            .HasValue());
    ASSERT_SUCCESS(writer_ctx.PreCommit());
  }

  const Status idx_st =
      rs_->CreateIndex(ddl_ctx, "stale_idx_tbl",
                       IndexSchema("idx_id", {0}, {}, IndexMode::kUnique));
  EXPECT_EQ(idx_st, Status::kConflicts);
  ASSERT_SUCCESS(ddl_ctx.Abort());

  TransactionContext search_ddl_ctx = rs_->BeginContext();
  {
    TransactionContext writer_ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl,
                          rs_->GetTable(writer_ctx, "stale_idx_tbl"));
    ASSERT_TRUE(
        tbl.Insert(writer_ctx.txn_, Row{Value(3), Value("stellar wind")})
            .HasValue());
    ASSERT_SUCCESS(writer_ctx.PreCommit());
  }

  const Status search_st = rs_->CreateIndex(
      search_ddl_ctx, "stale_idx_tbl",
      IndexSchema("idx_body", {1}, {}, IndexMode::kSearchBigram));
  EXPECT_EQ(search_st, Status::kConflicts);
  ASSERT_SUCCESS(search_ddl_ctx.Abort());
}

TEST_F(TableTest, FailedRelocationUpdatePreservesVectorDeltaAndSearchPostings) {
  Column v_col("v", ValueType::kBytes);
  v_col.SetVectorDimension(4);
  Schema schema(
      "reloc_restore_tbl",
      {Column("id", ValueType::kInt64), Column("k1", ValueType::kInt64),
       Column("k2", ValueType::kInt64), Column("body", ValueType::kVarChar),
       v_col});
  auto make_vec = [](float a, float b, float c, float d) {
    const std::array vals{a, b, c, d};
    std::string payload(sizeof(uint16_t) + sizeof(vals), '\0');
    const uint16_t dim = 4;
    std::memcpy(payload.data(), &dim, sizeof(dim));
    std::memcpy(payload.data() + sizeof(dim), vals.data(), sizeof(vals));
    return Value::VectorFromPayload(payload);
  };
  const Value v_target = make_vec(1.0F, 0.0F, 0.0F, 0.0F);
  const Value v_other = make_vec(0.0F, 1.0F, 0.0F, 0.0F);
  RowPosition target_pos;
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "reloc_restore_tbl",
        IndexSchema("idx_k1", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(
        rs_->CreateIndex(ctx, "reloc_restore_tbl",
                         IndexSchema("idx_k2", {2}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "reloc_restore_tbl",
        IndexSchema("idx_body", {3}, {}, IndexMode::kSearchBigram)));
    ASSERT_SUCCESS(rs_->CreateVectorIndex(
        ctx, "reloc_restore_tbl",
        IndexSchema("idx_v", {4}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, "reloc_restore_tbl"));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, pos1,
        tbl.Insert(ctx.txn_, Row{Value(1), Value(10), Value(100),
                                 Value("zephyr beacon"), v_target}));
    target_pos = pos1;
    // Fill the rest of target_pos's page so growing row 1 forces relocation.
    const std::string pad(1500, 'p');
    for (int64_t i = 2; i <= 40; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(i), Value(i), Value(100 + i),
                                           Value(std::string(pad)), v_other})
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, "reloc_restore_tbl"));
    // Grow body to force relocation; k2=102 collides with row 2 on the 2nd
    // ordinary index (idx_k2) AFTER source slot target_pos has been deleted.
    Row grown({Value(1), Value(11), Value(102), Value(std::string(6000, 'g')),
               v_target});
    auto upd = tbl.Update(ctx.txn_, target_pos, grown);
    ASSERT_FALSE(upd.HasValue());
    EXPECT_EQ(upd.GetStatus(), Status::kDuplicates);
    EXPECT_FALSE(ctx.txn_.IsFailed());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, "reloc_restore_tbl"));
    // VectorSearch must still find row 1 via the recorded vector delta.
    auto hits_or = tbl.VectorSearch(ctx.txn_, "idx_v",
                                    v_target.value.varchar_value, 1, 32);
    ASSERT_TRUE(hits_or.HasValue()) << hits_or.GetStatus();
    ASSERT_EQ(hits_or.Value().size(), 1U);
    EXPECT_EQ(hits_or.Value()[0].first[0].value.int_value, 1);

    // Search index postings must contain row 1's relocated position.
    ASSERT_EQ(tbl.SearchIndexCount(), 1U);
    const Index& sidx = tbl.GetSearchIndex(0);
    auto cands_or = CollectSearchCandidates(ctx.txn_, sidx, "zephyr", 1024);
    ASSERT_TRUE(cands_or.HasValue()) << cands_or.GetStatus();
    bool found_row1 = false;
    for (const RowPosition& rp : cands_or.Value().positions) {
      auto r = tbl.Read(ctx.txn_, rp, /*resolve_head=*/false);
      if (r.HasValue() && r.Value()[0].value.int_value == 1) {
        found_row1 = true;
        EXPECT_NE(rp, target_pos);
      }
    }
    EXPECT_TRUE(found_row1);
  }
}

TEST_F(TableTest, SearchIndexTombstonesAndCompactionPreserveMvccSnapshots) {
  const Schema schema("search_gc_tbl", {Column("id", ValueType::kInt64),
                                        Column("body", ValueType::kVarChar)});
  RowPosition pos_delete;
  RowPosition pos_update;
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "search_gc_tbl",
        IndexSchema("idx_body", {1}, {}, IndexMode::kSearchBigram)));
    // Duplicate search index name must be rejected.
    EXPECT_EQ(rs_->CreateIndex(
                     ctx, "search_gc_tbl",
                     IndexSchema("IDX_BODY", {1}, {}, IndexMode::kSearchBigram))
                  .GetCode(),
              StatusCode::kAlreadyExists);
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, "search_gc_tbl"));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, p1,
        tbl.Insert(ctx.txn_, Row{Value(1), Value("quasar nebula alpha")}));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, p2,
        tbl.Insert(ctx.txn_, Row{Value(2), Value("pulsar comet beta")}));
    pos_delete = p1;
    pos_update = p2;
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Pin an older read-only snapshot BEFORE deleting row 1 and updating row 2.
  TransactionContext old_snap = rs_->BeginReadOnlyContext();
  {
    TransactionContext wr = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(wr, "search_gc_tbl"));
    ASSERT_SUCCESS(tbl.Delete(wr.txn_, pos_delete));
    ASSERT_TRUE(
        tbl.Update(wr.txn_, pos_update, Row{Value(2), Value("zenith gamma")})
            .HasValue());
    ASSERT_SUCCESS(wr.PreCommit());
  }

  // Compaction while old_snap is active must skip postings needed by old_snap.
  {
    TransactionContext gc = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(gc, "search_gc_tbl"));
    ASSIGN_OR_ASSERT_FAIL(
        SearchCompactionStats, stats,
        CompactSearchPostings(gc.txn_, tbl, tbl.GetSearchIndex(0)));
    EXPECT_GT(stats.skipped_active_mvcc, 0U);
    EXPECT_EQ(stats.postings_deleted, 0U);
    ASSERT_SUCCESS(gc.PreCommit());
  }

  // Older snapshot must still locate both pre-delete and pre-update rows.
  {
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(old_snap, "search_gc_tbl"));
    const Index& sidx = tbl.GetSearchIndex(0);
    ASSIGN_OR_ASSERT_FAIL(
        SearchCandidates, c1,
        CollectSearchCandidates(old_snap.txn_, sidx, "quasar", 1024));
    EXPECT_EQ(c1.positions.size(), 1U);
    ASSIGN_OR_ASSERT_FAIL(
        SearchCandidates, c2,
        CollectSearchCandidates(old_snap.txn_, sidx, "pulsar", 1024));
    EXPECT_EQ(c2.positions.size(), 1U);
    ASSERT_SUCCESS(old_snap.PreCommit());
  }

  // Once old_snap ends, compaction reclaims all stale postings and tombstones
  // while preserving the updated live postings ("zenith").
  {
    TransactionContext gc = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(gc, "search_gc_tbl"));
    ASSIGN_OR_ASSERT_FAIL(
        SearchCompactionStats, stats,
        CompactSearchPostings(gc.txn_, tbl, tbl.GetSearchIndex(0)));
    EXPECT_GT(stats.postings_deleted, 0U);
    EXPECT_GT(stats.tombstones_deleted, 0U);
    EXPECT_EQ(stats.skipped_active_mvcc, 0U);
    ASSERT_SUCCESS(gc.PreCommit());
  }

  {
    TransactionContext ro = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ro, "search_gc_tbl"));
    const Index& sidx = tbl.GetSearchIndex(0);
    ASSIGN_OR_ASSERT_FAIL(
        SearchCandidates, c_del,
        CollectSearchCandidates(ro.txn_, sidx, "quasar", 1024));
    EXPECT_TRUE(c_del.positions.empty());
    ASSIGN_OR_ASSERT_FAIL(
        SearchCandidates, c_old,
        CollectSearchCandidates(ro.txn_, sidx, "pulsar", 1024));
    EXPECT_TRUE(c_old.positions.empty());
    ASSIGN_OR_ASSERT_FAIL(
        SearchCandidates, c_live,
        CollectSearchCandidates(ro.txn_, sidx, "zenith", 1024));
    EXPECT_EQ(c_live.positions.size(), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

struct ScopedCompositeNonUniqueWrites {
  bool prev;
  explicit ScopedCompositeNonUniqueWrites(bool enabled)
      : prev(Table::CompositeNonUniqueIndexWritesEnabled()) {
    Table::SetCompositeNonUniqueIndexWritesForTest(enabled);
  }
  ScopedCompositeNonUniqueWrites(const ScopedCompositeNonUniqueWrites&) =
      delete;
  ScopedCompositeNonUniqueWrites& operator=(
      const ScopedCompositeNonUniqueWrites&) = delete;
  ScopedCompositeNonUniqueWrites(ScopedCompositeNonUniqueWrites&&) = delete;
  ScopedCompositeNonUniqueWrites& operator=(ScopedCompositeNonUniqueWrites&&) =
      delete;
  ~ScopedCompositeNonUniqueWrites() {
    Table::SetCompositeNonUniqueIndexWritesForTest(prev);
  }
};

TEST_F(TableTest, CompositeNonUniqueInsertUpdateDeleteAndRangeScan) {
  ScopedCompositeNonUniqueWrites guard(true);
  const std::string tbl_name = "comp_nu_crud_" + RandomString();
  const std::string too_big(65536, 'B');
  std::vector<RowPosition> k7_positions;
  RowPosition k9_first;
  {
    TransactionContext ctx = rs_->BeginContext();
    Schema sc(tbl_name,
              {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
               Column("tag", ValueType::kVarChar)});
    ASSERT_SUCCESS(rs_->CreateTable(ctx, sc).GetStatus());
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, tbl_name, IndexSchema("k_nu", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, tbl_name,
        IndexSchema("k_nu_inc", {1}, {2}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, tbl_name));
    for (int64_t i = 0; i < 4; ++i) {
      ASSIGN_OR_ASSERT_FAIL(
          RowPosition, pos,
          tbl.Insert(ctx.txn_, Row{Value(i), Value(int64_t{7}),
                                   Value("t" + std::to_string(i))}));
      k7_positions.push_back(pos);
    }
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, p4,
        tbl.Insert(ctx.txn_, Row{Value(int64_t{4}), Value(int64_t{9}),
                                 Value(std::string("t4"))}));
    k9_first = p4;
    ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(int64_t{5}), Value(int64_t{9}),
                                         Value(std::string("t5"))})
                    .HasValue());
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row{Value(int64_t{6}), Value(), Value("n6")})
            .HasValue());
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row{Value(int64_t{7}), Value(), Value("n7")})
            .HasValue());
    EXPECT_EQ(tbl.Insert(ctx.txn_, Row{Value(int64_t{8}), Value(int64_t{7}),
                                       Value(std::string(too_big))})
                  .GetStatus(),
              Status::kTooBigData);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext wr = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(wr, tbl_name));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, upd_inc,
        tbl.Update(wr.txn_, k7_positions[0],
                   Row{Value(int64_t{0}), Value(int64_t{7}), Value("t0_upd")}));
    EXPECT_TRUE(upd_inc.IsValid());
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, upd_key,
        tbl.Update(wr.txn_, k7_positions[1],
                   Row{Value(int64_t{1}), Value(int64_t{11}), Value("t1_11")}));
    EXPECT_TRUE(upd_key.IsValid());
    ASSERT_SUCCESS(tbl.Delete(wr.txn_, k7_positions[2]));
    EXPECT_TRUE(k9_first.IsValid());
    ASSERT_SUCCESS(wr.PreCommit());
  }

  {
    TransactionContext ro = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ro, tbl_name));
    const Index& no_inc_idx = tbl.GetIndex(0);
    const Index& inc_idx = tbl.GetIndex(1);

    LsmIndex raw_no_inc(no_inc_idx.Root());
    size_t raw_no_inc_count = 0;
    LsmIndexIterator raw_it = raw_no_inc.Begin(ro.txn_);
    raw_it.EnableStableLeafCache();
    for (; raw_it.IsValid(); ++raw_it) {
      Row decoded_key;
      std::string prefix;
      bool is_composite = false;
      RowPosition pos;
      ASSERT_SUCCESS(IndexScanIterator::DecodeIndexKeyOrComposite(
          raw_it.KeyView(), 1, &decoded_key, &prefix, &is_composite, &pos));
      EXPECT_TRUE(is_composite);
      EXPECT_TRUE(raw_it.Value().empty());
      ++raw_no_inc_count;
    }
    EXPECT_EQ(raw_it.GetStatus(), Status::kSuccess);
    EXPECT_EQ(raw_no_inc_count, 7U);

    LsmIndex raw_inc(inc_idx.Root());
    size_t raw_inc_count = 0;
    LsmIndexIterator raw_inc_it = raw_inc.Begin(ro.txn_);
    raw_inc_it.EnableStableLeafCache();
    for (; raw_inc_it.IsValid(); ++raw_inc_it) {
      Row decoded_key;
      std::string prefix;
      bool is_composite = false;
      RowPosition pos;
      ASSERT_SUCCESS(IndexScanIterator::DecodeIndexKeyOrComposite(
          raw_inc_it.KeyView(), 1, &decoded_key, &prefix, &is_composite, &pos));
      EXPECT_TRUE(is_composite);
      ASSIGN_OR_ASSERT_FAIL(Row, inc_row, Decode<Row>(raw_inc_it.Value()));
      EXPECT_EQ(inc_row.Count(), 1U);
      ++raw_inc_count;
    }
    EXPECT_EQ(raw_inc_it.GetStatus(), Status::kSuccess);
    EXPECT_EQ(raw_inc_count, 7U);

    std::unordered_set<int64_t> k7_ids;
    std::unordered_set<std::string> k7_tags;
    IndexScanIterator pt(tbl, inc_idx, ro.txn_, Value(int64_t{7}),
                         Value(int64_t{7}), /*ascending=*/true);
    for (; pt.IsValid(); ++pt) {
      EXPECT_EQ(pt.GetKey()[0], Value(int64_t{7}));
      k7_ids.insert((*pt)[0].AsInt64());
      k7_tags.insert(std::string(pt.Include()[0].AsStringView()));
    }
    EXPECT_EQ(pt.GetStatus(), Status::kSuccess);
    EXPECT_EQ(k7_ids, (std::unordered_set<int64_t>{0, 3}));
    EXPECT_EQ(k7_tags, (std::unordered_set<std::string>{"t0_upd", "t3"}));
    EXPECT_EQ(pt.ValueListsDecoded(), 1U);
    EXPECT_EQ(pt.ValueEntriesDecoded(), 2U);

    std::vector<int64_t> asc_keys;
    IndexScanIterator asc(tbl, inc_idx, ro.txn_, Value(int64_t{7}),
                          Value(int64_t{11}), /*ascending=*/true);
    for (; asc.IsValid(); ++asc) {
      asc_keys.push_back(asc.GetKey()[0].AsInt64());
    }
    EXPECT_EQ(asc.GetStatus(), Status::kSuccess);
    EXPECT_EQ(asc_keys, (std::vector<int64_t>{7, 7, 9, 9, 11}));

    std::vector<int64_t> desc_non_null_keys;
    size_t desc_null_count = 0;
    IndexScanIterator desc(tbl, inc_idx, ro.txn_, Value(), Value(),
                           /*ascending=*/false);
    for (; desc.IsValid(); ++desc) {
      if (desc.GetKey()[0].IsNull()) {
        ++desc_null_count;
      } else {
        desc_non_null_keys.push_back(desc.GetKey()[0].AsInt64());
      }
    }
    EXPECT_EQ(desc.GetStatus(), Status::kSuccess);
    EXPECT_EQ(desc_non_null_keys, (std::vector<int64_t>{11, 9, 9, 7, 7}));
    EXPECT_EQ(desc_null_count, 2U);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  {
    TransactionContext dml = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(dml, tbl_name));
    IndexScanIterator scan(tbl, tbl.GetIndex(1), dml.txn_, Value(int64_t{7}),
                           Value(int64_t{7}), /*ascending=*/true,
                           /*resolve_head=*/true);
    int deleted = 0;
    while (scan.IsValid()) {
      ASSERT_SUCCESS(tbl.Delete(dml.txn_, scan.Position()));
      ++deleted;
      ++scan;
    }
    EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
    EXPECT_EQ(deleted, 2);
    ASSERT_SUCCESS(dml.PreCommit());
  }

  {
    TransactionContext ro = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ro, tbl_name));
    IndexScanIterator check(tbl, tbl.GetIndex(1), ro.txn_, Value(int64_t{7}),
                            Value(int64_t{7}), /*ascending=*/true);
    EXPECT_FALSE(check.IsValid());
    EXPECT_EQ(check.GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST_F(TableTest, CompositeUniqueNullAllowsMultipleNullsAndRejectsDuplicates) {
  ScopedCompositeNonUniqueWrites guard(true);
  const std::string tbl_name = "comp_uniq_null_" + RandomString();
  std::vector<RowPosition> null_positions;
  {
    TransactionContext ctx = rs_->BeginContext();
    Schema sc(tbl_name,
              {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
               Column("tag", ValueType::kVarChar)});
    ASSERT_SUCCESS(rs_->CreateTable(ctx, sc).GetStatus());
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, tbl_name, IndexSchema("k_uniq", {1}, {2}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, tbl_name));
    for (int64_t i = 0; i < 3; ++i) {
      ASSIGN_OR_ASSERT_FAIL(
          RowPosition, pos,
          tbl.Insert(ctx.txn_,
                     Row{Value(i), Value(), Value("n" + std::to_string(i))}));
      null_positions.push_back(pos);
    }
    ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(int64_t{10}), Value(int64_t{10}),
                                         Value("ten")})
                    .HasValue());
    EXPECT_EQ(tbl.Insert(ctx.txn_, Row{Value(int64_t{11}), Value(int64_t{10}),
                                       Value("dup")})
                  .GetStatus(),
              Status::kDuplicates);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext wr = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(wr, tbl_name));
    ASSERT_TRUE(tbl.Update(wr.txn_, null_positions[0],
                           Row{Value(int64_t{0}), Value(), Value("n0_upd")})
                    .HasValue());
    ASSERT_SUCCESS(tbl.Delete(wr.txn_, null_positions[1]));
    ASSERT_TRUE(
        tbl.Update(wr.txn_, null_positions[2],
                   Row{Value(int64_t{2}), Value(int64_t{20}), Value("twenty")})
            .HasValue());
    ASSERT_SUCCESS(wr.PreCommit());
  }

  {
    TransactionContext ro = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ro, tbl_name));
    const Index& idx = tbl.GetIndex(0);

    LsmIndex raw(idx.Root());
    size_t composite_count = 0;
    size_t single_count = 0;
    LsmIndexIterator raw_it = raw.Begin(ro.txn_);
    raw_it.EnableStableLeafCache();
    for (; raw_it.IsValid(); ++raw_it) {
      Row decoded_key;
      std::string prefix;
      bool is_composite = false;
      RowPosition pos;
      ASSERT_SUCCESS(IndexScanIterator::DecodeIndexKeyOrComposite(
          raw_it.KeyView(), 1, &decoded_key, &prefix, &is_composite, &pos));
      if (decoded_key[0].IsNull()) {
        EXPECT_TRUE(is_composite);
        ++composite_count;
      } else {
        EXPECT_FALSE(is_composite);
        ++single_count;
      }
    }
    EXPECT_EQ(raw_it.GetStatus(), Status::kSuccess);
    EXPECT_EQ(composite_count, 1U);
    EXPECT_EQ(single_count, 2U);

    std::vector<std::string> asc_tags;
    IndexScanIterator asc(tbl, idx, ro.txn_, Value(), Value(),
                          /*ascending=*/true);
    for (; asc.IsValid(); ++asc) {
      asc_tags.emplace_back(asc.Include()[0].AsStringView());
    }
    EXPECT_EQ(asc.GetStatus(), Status::kSuccess);
    EXPECT_EQ(asc_tags, (std::vector<std::string>{"n0_upd", "ten", "twenty"}));

    std::vector<std::string> desc_tags;
    IndexScanIterator desc(tbl, idx, ro.txn_, Value(), Value(),
                           /*ascending=*/false);
    for (; desc.IsValid(); ++desc) {
      desc_tags.emplace_back(desc.Include()[0].AsStringView());
    }
    EXPECT_EQ(desc.GetStatus(), Status::kSuccess);
    EXPECT_EQ(desc_tags, (std::vector<std::string>{"twenty", "ten", "n0_upd"}));
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST_F(TableTest, CompositeNonUniqueAbortAndMixedLegacyDualFormat) {
  const std::string tbl_name = "comp_nu_mixed_" + RandomString();
  RowPosition leg1;
  RowPosition leg2;
  {
    ScopedCompositeNonUniqueWrites legacy_guard(false);
    TransactionContext ctx = rs_->BeginContext();
    Schema sc(tbl_name,
              {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
               Column("tag", ValueType::kVarChar)});
    ASSERT_SUCCESS(rs_->CreateTable(ctx, sc).GetStatus());
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, tbl_name,
        IndexSchema("k_nu_mix", {1}, {2}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, tbl_name));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, p1,
        tbl.Insert(ctx.txn_,
                   Row{Value(int64_t{1}), Value(int64_t{5}), Value("t1")}));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, p2,
        tbl.Insert(ctx.txn_,
                   Row{Value(int64_t{2}), Value(int64_t{5}), Value("t2")}));
    leg1 = p1;
    leg2 = p2;
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  ScopedCompositeNonUniqueWrites comp_guard(true);
  RowPosition comp3;
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, tbl_name));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, p3,
        tbl.Insert(ctx.txn_,
                   Row{Value(int64_t{3}), Value(int64_t{5}), Value("t3")}));
    ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(int64_t{4}), Value(int64_t{5}),
                                         Value("t4")})
                    .HasValue());
    comp3 = p3;
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext aborted = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(aborted, tbl_name));
    ASSERT_TRUE(tbl.Insert(aborted.txn_, Row{Value(int64_t{5}),
                                             Value(int64_t{5}), Value("t5")})
                    .HasValue());
    ASSERT_TRUE(
        tbl.Update(aborted.txn_, leg1,
                   Row{Value(int64_t{1}), Value(int64_t{99}), Value("aborted")})
            .HasValue());
    ASSERT_SUCCESS(tbl.Delete(aborted.txn_, comp3));
    ASSERT_SUCCESS(aborted.Abort());
  }

  {
    TransactionContext ro = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ro, tbl_name));
    std::unordered_set<int64_t> ids;
    IndexScanIterator scan(tbl, tbl.GetIndex(0), ro.txn_, Value(int64_t{5}),
                           Value(int64_t{5}), /*ascending=*/true);
    for (; scan.IsValid(); ++scan) {
      ids.insert((*scan)[0].AsInt64());
    }
    EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
    EXPECT_EQ(ids, (std::unordered_set<int64_t>{1, 2, 3, 4}));
    ASSERT_SUCCESS(ro.PreCommit());
  }

  {
    TransactionContext wr = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(wr, tbl_name));
    ASSERT_TRUE(
        tbl.Update(wr.txn_, leg1,
                   Row{Value(int64_t{1}), Value(int64_t{5}), Value("u1")})
            .HasValue());
    ASSERT_SUCCESS(tbl.Delete(wr.txn_, leg2));
    ASSERT_SUCCESS(tbl.Delete(wr.txn_, comp3));
    ASSERT_SUCCESS(wr.PreCommit());
  }

  {
    TransactionContext ro = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ro, tbl_name));
    const Index& idx = tbl.GetIndex(0);
    std::unordered_set<int64_t> ids;
    std::unordered_set<std::string> tags;
    IndexScanIterator scan(tbl, idx, ro.txn_, Value(int64_t{5}),
                           Value(int64_t{5}), /*ascending=*/true);
    for (; scan.IsValid(); ++scan) {
      ids.insert((*scan)[0].AsInt64());
      tags.insert(std::string(scan.Include()[0].AsStringView()));
    }
    EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
    EXPECT_EQ(ids, (std::unordered_set<int64_t>{1, 4}));
    EXPECT_EQ(tags, (std::unordered_set<std::string>{"u1", "t4"}));

    LsmIndex raw(idx.Root());
    size_t raw_entries = 0;
    LsmIndexIterator raw_it = raw.Begin(ro.txn_);
    raw_it.EnableStableLeafCache();
    for (; raw_it.IsValid(); ++raw_it) {
      Row decoded_key;
      std::string prefix;
      bool is_composite = false;
      RowPosition pos;
      ASSERT_SUCCESS(IndexScanIterator::DecodeIndexKeyOrComposite(
          raw_it.KeyView(), 1, &decoded_key, &prefix, &is_composite, &pos));
      EXPECT_TRUE(is_composite);
      ++raw_entries;
    }
    EXPECT_EQ(raw_it.GetStatus(), Status::kSuccess);
    EXPECT_EQ(raw_entries, 2U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST_F(TableTest, CompositeNonUniqueCreateIndexAndHighDuplicateCount) {
  ScopedCompositeNonUniqueWrites guard(true);
  const std::string tbl_name = "comp_nu_hot_" + RandomString();
  constexpr int64_t kBackfillDups = 1000;
  constexpr int64_t kInsertedDups = 200;
  constexpr int64_t kTotalDups = kBackfillDups + kInsertedDups;
  std::vector<RowPosition> hot_positions;
  hot_positions.reserve(static_cast<size_t>(kTotalDups));
  {
    TransactionContext ctx = rs_->BeginContext();
    Schema sc(tbl_name, {Column("id", ValueType::kInt64),
                         Column("k", ValueType::kInt64)});
    ASSERT_SUCCESS(rs_->CreateTable(ctx, sc).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, tbl_name));
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row{Value(int64_t{-1}), Value(int64_t{41})})
            .HasValue());
    for (int64_t i = 0; i < kBackfillDups; ++i) {
      ASSIGN_OR_ASSERT_FAIL(
          RowPosition, pos,
          tbl.Insert(ctx.txn_, Row{Value(i), Value(int64_t{42})}));
      hot_positions.push_back(pos);
    }
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row{Value(int64_t{-2}), Value(int64_t{43})})
            .HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ddl = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateIndex(
        ddl, tbl_name, IndexSchema("hot_nu", {1}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ddl, tbl_name));
    for (int64_t i = kBackfillDups; i < kTotalDups; ++i) {
      ASSIGN_OR_ASSERT_FAIL(
          RowPosition, pos,
          tbl.Insert(ddl.txn_, Row{Value(i), Value(int64_t{42})}));
      hot_positions.push_back(pos);
    }
    ASSERT_SUCCESS(ddl.PreCommit());
  }

  {
    TransactionContext ro = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ro, tbl_name));
    const Index& idx = tbl.GetIndex(0);

    LsmIndex raw(idx.Root());
    size_t raw_entries = 0;
    size_t hot_entries = 0;
    LsmIndexIterator raw_it = raw.Begin(ro.txn_);
    raw_it.EnableStableLeafCache();
    for (; raw_it.IsValid(); ++raw_it) {
      Row decoded_key;
      std::string prefix;
      bool is_composite = false;
      RowPosition pos;
      ASSERT_SUCCESS(IndexScanIterator::DecodeIndexKeyOrComposite(
          raw_it.KeyView(), 1, &decoded_key, &prefix, &is_composite, &pos));
      ASSERT_TRUE(is_composite);
      EXPECT_TRUE(raw_it.Value().empty());
      ++raw_entries;
      if (decoded_key[0] == Value(int64_t{42})) {
        ++hot_entries;
      }
    }
    EXPECT_EQ(raw_it.GetStatus(), Status::kSuccess);
    EXPECT_EQ(raw_entries, static_cast<size_t>(kTotalDups + 2));
    EXPECT_EQ(hot_entries, static_cast<size_t>(kTotalDups));

    for (const bool ascending : {true, false}) {
      std::unordered_set<int64_t> seen_ids;
      IndexScanIterator scan(tbl, idx, ro.txn_, Value(int64_t{42}),
                             Value(int64_t{42}), ascending);
      for (; scan.IsValid(); ++scan) {
        seen_ids.insert((*scan)[0].AsInt64());
      }
      EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
      EXPECT_EQ(seen_ids.size(), static_cast<size_t>(kTotalDups));
      EXPECT_EQ(scan.ValueListsDecoded(), 1U);
      EXPECT_EQ(scan.ValueEntriesDecoded(), static_cast<size_t>(kTotalDups));
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }

  {
    TransactionContext del = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(del, tbl_name));
    for (size_t i = 0; i < hot_positions.size(); i += 2) {
      ASSERT_SUCCESS(tbl.Delete(del.txn_, hot_positions[i]));
    }
    ASSERT_SUCCESS(del.PreCommit());
  }

  {
    TransactionContext ro = rs_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ro, tbl_name));
    size_t remaining = 0;
    IndexScanIterator scan(tbl, tbl.GetIndex(0), ro.txn_, Value(int64_t{42}),
                           Value(int64_t{42}), /*ascending=*/true);
    for (; scan.IsValid(); ++scan) {
      ++remaining;
    }
    EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
    EXPECT_EQ(remaining, static_cast<size_t>(kTotalDups / 2));
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

namespace {

class ScopedColumnarLimit {
 public:
  explicit ScopedColumnarLimit(size_t limit) noexcept {
    ProcessMemoryBudget::Global().SetColumnarPoolLimitForTest(limit);
  }
  ScopedColumnarLimit(const ScopedColumnarLimit&) = delete;
  ScopedColumnarLimit& operator=(const ScopedColumnarLimit&) = delete;
  ScopedColumnarLimit(ScopedColumnarLimit&&) = delete;
  ScopedColumnarLimit& operator=(ScopedColumnarLimit&&) = delete;
  ~ScopedColumnarLimit() {
    ProcessMemoryBudget::Global().SetColumnarPoolLimitForTest(0);
  }
};

}  // namespace

TEST_F(TableTest, ImportLowCardVarCharEmitsNarrowDict) {
  {
    auto setup = rs_->BeginContext();
    Schema schema(
        "import_narrow_tbl",
        {Column("id", ValueType::kInt64), Column("tag", ValueType::kVarChar),
         Column("wide_tag", ValueType::kVarChar)});
    ASSERT_SUCCESS(rs_->CreateTable(setup, schema).GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  constexpr size_t kBlocks = 6;
  constexpr size_t kRowsPerBlock = 60;
  constexpr std::array<std::string_view, 5> kPalette = {"alpha", "beta", "",
                                                        "gamma", "delta"};

  {
    auto ctx = rs_->BeginContext();
    TlcsImportSource source{
        .blocks = kBlocks,
        .workers = 2,
        .read = [&](size_t b, ImportBlock& block) -> Status {
          block.rows = kRowsPerBlock;
          block.columns.resize(3);
          for (size_t r = 0; r < kRowsPerBlock; ++r) {
            const size_t gid = (b * kRowsPerBlock) + r;
            block.columns[0].words.push_back(static_cast<int64_t>(gid));
            std::string_view tag = (b < 2) ? std::string_view("alpha")
                                           : kPalette[gid % kPalette.size()];
            block.columns[1].bytes.insert(block.columns[1].bytes.end(),
                                          tag.begin(), tag.end());
            block.columns[1].ends.push_back(
                static_cast<uint32_t>(block.columns[1].bytes.size()));
            const std::string wide = "wide_" + std::to_string(gid);
            block.columns[2].bytes.insert(block.columns[2].bytes.end(),
                                          wide.begin(), wide.end());
            block.columns[2].ends.push_back(
                static_cast<uint32_t>(block.columns[2].bytes.size()));
          }
          return Status::kSuccess;
        }};
    ASSERT_SUCCESS(rs_->ImportOfflineTable(ctx, "import_narrow_tbl", source));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto ro = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                        ro.GetTable("import_narrow_tbl"));
  std::shared_ptr<const TlcsFile> tlcs = tbl->GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  EXPECT_EQ(tlcs->BlockCount(), kBlocks);
  ASSERT_GE(tlcs->ColumnCount(), 3U);
  EXPECT_EQ(tlcs->DictionaryKind(1), TlcsDictKind::kCompleteNarrow);
  EXPECT_EQ(tlcs->DictionaryKind(2), TlcsDictKind::kPartialFrozen);

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<const TlcsFile::DirGroup>, dg,
                        tlcs->GetDirGroup(0));
  ASSERT_EQ(dg->blocks.size(), kBlocks);
  for (size_t b = 0; b < kBlocks; ++b) {
    EXPECT_EQ(dg->blocks[b].columns[1].encoding,
              TlcsColumnEncoding::kNarrowDict);
    if (b < 2) {
      EXPECT_TRUE(dg->blocks[b].columns[1].is_const_code);
    }
    if (b < 4) {
      EXPECT_EQ(dg->blocks[b].columns[2].encoding,
                TlcsColumnEncoding::kNarrowDict);
    } else {
      EXPECT_NE(dg->blocks[b].columns[2].encoding,
                TlcsColumnEncoding::kNarrowDict);
    }
  }

  size_t seen = 0;
  for (auto it = tbl->BeginFullScan(ro.txn_); it.IsValid(); ++it, ++seen) {
    const size_t b = seen / kRowsPerBlock;
    const std::string_view expected_tag =
        (b < 2) ? std::string_view("alpha") : kPalette[seen % kPalette.size()];
    EXPECT_EQ((*it)[0].AsInt64(), static_cast<int64_t>(seen));
    EXPECT_EQ((*it)[1].AsStringView(), expected_tag);
    EXPECT_EQ((*it)[2].AsStringView(), "wide_" + std::to_string(seen));
  }
  EXPECT_EQ(seen, kBlocks * kRowsPerBlock);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(TableTest, LstableBridgeTracksColumnarBudgetAndHandlesTightLimit) {
  {
    auto setup = rs_->BeginContext();
    Schema schema("bridge_budget_tbl", {Column("id", ValueType::kInt64),
                                        Column("tag", ValueType::kVarChar)});
    ASSERT_SUCCESS(rs_->CreateTable(setup, schema).GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  constexpr int64_t kRows = 1100;
  {
    auto w = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                          w.GetTable("bridge_budget_tbl"));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl->Insert(w.txn_, Row({Value(i * 3),
                                   Value("tag_val_" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto& budget = ProcessMemoryBudget::Global();
  const size_t baseline = budget.ColumnarUsed();
  auto ro = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                        ro.GetTable("bridge_budget_tbl"));

  {
    std::shared_ptr<const LSTableStore> store =
        BuildLSTableStore(ro.txn_, *tbl);
    ASSERT_NE(store, nullptr);
    EXPECT_GT(budget.ColumnarUsed(), baseline);

    store.reset();
    tbl->SetLSTableStore(nullptr);
    tbl->SetProjectedLSTableStore(nullptr);
    static_cast<void>(tbl->EvictIdleColumnarHeadroom(size_t{1} << 30));
  }
  EXPECT_EQ(budget.ColumnarUsed(), baseline);

  {
    ScopedColumnarLimit tight(baseline + 64);
    std::shared_ptr<const LSTableStore> tight_store =
        BuildLSTableStore(ro.txn_, *tbl);
    EXPECT_EQ(tight_store, nullptr);
    tbl->SetLSTableStore(nullptr);
    tbl->SetProjectedLSTableStore(nullptr);
    static_cast<void>(tbl->EvictIdleColumnarHeadroom(size_t{1} << 30));
  }
  std::shared_ptr<const LSTableStore> recovered_store =
      BuildLSTableStore(ro.txn_, *tbl);
  EXPECT_NE(recovered_store, nullptr);
  recovered_store.reset();
  tbl->SetLSTableStore(nullptr);
  tbl->SetProjectedLSTableStore(nullptr);
  static_cast<void>(tbl->EvictIdleColumnarHeadroom(size_t{1} << 30));
  EXPECT_EQ(budget.ColumnarUsed(), baseline);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(TableTest, PaxNativeEncodingChargesExactlyTheEncodedBytes) {
  {
    auto setup = rs_->BeginContext();
    Schema schema("pax_charge_tbl", {Column("id", ValueType::kInt64),
                                     Column("v", ValueType::kInt64),
                                     Column("tag", ValueType::kVarChar)});
    ASSERT_SUCCESS(rs_->CreateTable(setup, schema).GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  // Below 4096 rows the columns encode one after another.
  constexpr int64_t kRows = 3000;
  {
    auto w = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                          w.GetTable("pax_charge_tbl"));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl->Insert(w.txn_, Row({Value(i), Value((i * 7) % 1000),
                                   Value("tag_" + std::to_string(i % 50))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto& budget = ProcessMemoryBudget::Global();
  const size_t baseline = budget.ColumnarUsed();
  auto ro = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                        ro.GetTable("pax_charge_tbl"));
  struct Built {
    size_t charge = 0;
    size_t pax_bytes = 0;
    size_t pax_blocks = 0;
  };
  auto build = [&] {
    Built out;
    std::shared_ptr<const LSTableStore> store =
        BuildLSTableStore(ro.txn_, *tbl);
    EXPECT_NE(store, nullptr);
    if (store != nullptr) {
      out.charge = store->memory_charge->Bytes();
      EXPECT_EQ(budget.ColumnarUsed(), baseline + out.charge);
      for (const LSTablePageBlock& blk : store->blocks) {
        for (slot_t c = 0; c < 3; ++c) {
          if (blk.columns.Contains(c) && blk.columns[c].pax_native) {
            out.pax_bytes += blk.columns[c].pax_native->EncodedBytes();
            ++out.pax_blocks;
          }
        }
      }
    }
    store.reset();
    tbl->SetLSTableStore(nullptr);
    tbl->SetProjectedLSTableStore(nullptr);
    static_cast<void>(tbl->EvictIdleColumnarHeadroom(size_t{1} << 30));
    EXPECT_EQ(budget.ColumnarUsed(), baseline);
    return out;
  };
  Built plain;
  {
    ScopedEnvVar no_pax("TINYLAMB_DISABLE_PAX_NATIVE_ENCODING", "1");
    plain = build();
  }

  const Built pax = build();
  Built tight;
  {
    ScopedColumnarLimit limit(baseline + pax.charge + (size_t{16} << 10));
    tight = build();
  }

  EXPECT_EQ(plain.pax_blocks, 0U);
  EXPECT_GT(pax.pax_blocks, 0U);
  EXPECT_EQ(pax.charge, plain.charge + pax.pax_bytes);
  EXPECT_EQ(tight.pax_blocks, pax.pax_blocks);
  EXPECT_EQ(tight.charge, pax.charge);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(TableTest, PaxNativeEncodingClampsOversizedSlabCredit) {
  {
    auto setup = rs_->BeginContext();
    Schema schema("pax_clamp_tbl", {Column("payload", ValueType::kVarChar)});
    ASSERT_SUCCESS(rs_->CreateTable(setup, schema).GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  // Inline rows (> 254 distinct so StreamVarCharDict stays off) with a ~1 KiB
  // incompressible prefix and a ~2 KiB compressible tail: each 32 KiB RowPage
  // block encodes ~30 KiB down to ~10 KiB. After ~23 blocks the slab credit
  // dips below est_bytes, refills to kPaxEncodeChargeSlabBytes (256 KiB), and
  // adding est_bytes - actual_bytes (~20 KiB) pushes credit over 256 KiB so
  // the in-loop clamp releases the excess before the end-of-column release.
  constexpr int64_t kRows = 400;
  uint64_t rng = 0x9E3779B97F4A7C15ULL;
  auto next_byte = [&] {
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    return static_cast<char>(' ' + (rng % 95));
  };
  const std::string tail(2000, 'a');
  {
    auto w = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                          w.GetTable("pax_clamp_tbl"));
    for (int64_t i = 0; i < kRows; ++i) {
      std::string prefix(1000, '\0');
      for (char& ch : prefix) {
        ch = next_byte();
      }
      ASSERT_SUCCESS(
          tbl->Insert(w.txn_, Row({Value(prefix + tail)})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto& budget = ProcessMemoryBudget::Global();
  const size_t baseline = budget.ColumnarUsed();
  auto ro = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                        ro.GetTable("pax_clamp_tbl"));
  struct Built {
    size_t charge = 0;
    size_t pax_bytes = 0;
    size_t pax_blocks = 0;
    size_t inline_varchar_blocks = 0;
    uint64_t epoch_delta = 0;
  };
  auto build = [&] {
    Built out;
    const uint64_t epoch_before = budget.ColumnarReleaseEpoch();
    std::shared_ptr<const LSTableStore> store =
        BuildLSTableStore(ro.txn_, *tbl);
    out.epoch_delta = budget.ColumnarReleaseEpoch() - epoch_before;
    EXPECT_NE(store, nullptr);
    if (store != nullptr) {
      out.charge = store->memory_charge->Bytes();
      EXPECT_EQ(budget.ColumnarUsed(), baseline + out.charge);
      for (const LSTablePageBlock& blk : store->blocks) {
        if (blk.columns.Contains(0) && blk.columns[0].pax_native) {
          const LSTableColumnBlock& col = blk.columns[0];
          out.pax_bytes += col.pax_native->EncodedBytes();
          ++out.pax_blocks;
          if (col.VarcharEnds().size() == blk.row_count) {
            ++out.inline_varchar_blocks;
          }
        }
      }
    }
    store.reset();
    tbl->SetLSTableStore(nullptr);
    tbl->SetProjectedLSTableStore(nullptr);
    static_cast<void>(tbl->EvictIdleColumnarHeadroom(size_t{1} << 30));
    EXPECT_EQ(budget.ColumnarUsed(), baseline);
    return out;
  };
  Built plain;
  {
    ScopedEnvVar no_pax("TINYLAMB_DISABLE_PAX_NATIVE_ENCODING", "1");
    plain = build();
  }

  const Built pax = build();

  EXPECT_EQ(plain.pax_blocks, 0U);
  ASSERT_GE(pax.inline_varchar_blocks, 30U);
  ASSERT_EQ(pax.charge, plain.charge + pax.pax_bytes);
  // Without the in-loop clamp, encoding releases credit only once at the end
  // of the column (+1). With the clamp, refilling a depleted slab and adding
  // est_bytes - actual_bytes triggers at least one extra in-loop Release().
  EXPECT_GE(pax.epoch_delta, plain.epoch_delta + 2);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(TableTest, CollectSearchCandidatesRespectsTightStorageMemoryBudget) {
  const Schema schema(
      "search_budget_tbl",
      {Column("id", ValueType::kInt64), Column("body", ValueType::kVarChar)});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "search_budget_tbl",
        IndexSchema("idx_body", {1}, {}, IndexMode::kSearchBigram)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ctx, "search_budget_tbl"));
    for (int64_t i = 0; i < 128; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value("quasar_budget_token_" +
                                                    std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->GetTable(ro, "search_budget_tbl"));
  ASSERT_EQ(tbl.SearchIndexCount(), 1U);
  const Index& sidx = tbl.GetSearchIndex(0);

  ASSIGN_OR_ASSERT_FAIL(
      SearchCandidates, tight_posts,
      CollectSearchCandidates(ro.txn_, sidx, "quasar_budget_token", 10));
  EXPECT_TRUE(tight_posts.over_budget);

  {
    const size_t prev_limit = ProcessMemoryBudget::Global().StoragePoolLimit();
    struct ResetStorageLimit {
      size_t prev;
      explicit ResetStorageLimit(size_t p) : prev(p) {}
      ResetStorageLimit(const ResetStorageLimit&) = delete;
      ResetStorageLimit& operator=(const ResetStorageLimit&) = delete;
      ResetStorageLimit(ResetStorageLimit&&) = delete;
      ResetStorageLimit& operator=(ResetStorageLimit&&) = delete;
      ~ResetStorageLimit() {
        ProcessMemoryBudget::Global().SetStoragePoolLimitForTest(prev);
      }
    } guard{prev_limit};
    ProcessMemoryBudget::Global().SetStoragePoolLimitForTest(
        ProcessMemoryBudget::Global().StorageUsed());
    ASSIGN_OR_ASSERT_FAIL(
        SearchCandidates, over_mem,
        CollectSearchCandidates(ro.txn_, sidx, "quasar_budget_token", 10000));
    EXPECT_TRUE(over_mem.over_budget);
  }

  ASSIGN_OR_ASSERT_FAIL(
      SearchCandidates, full_cands,
      CollectSearchCandidates(ro.txn_, sidx, "quasar_budget_token", 10000));
  EXPECT_FALSE(full_cands.over_budget);
  EXPECT_EQ(full_cands.positions.size(), 128U);
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST_F(
    TableTest,
    GetOrBuildLSTableStoreSingleflightRecoversFromExceptionAndUsesUniqueIds) {
  auto inc_a = std::make_shared<TableIncarnation>();
  const uint64_t id_a = inc_a->Id();
  inc_a.reset();
  auto inc_b = std::make_shared<TableIncarnation>();
  const uint64_t id_b = inc_b->Id();
  EXPECT_GT(id_a, 0U);
  EXPECT_GT(id_b, id_a);

  const std::string tname = "sf_lstable_" + RandomString();
  const Schema sc(tname, {Column("k", ValueType::kInt64),
                          Column("v", ValueType::kVarChar)});
  {
    TransactionContext w = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(w, sc));
    for (int64_t i = 0; i < 8; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_, Row({Value(i), Value("val")})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  TransactionContext r_leader = rs_->BeginReadOnlyContext();
  TransactionContext r_follower = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl_leader, rs_->GetTable(r_leader, tname));
  ASSIGN_OR_ASSERT_FAIL(Table, tbl_follower, rs_->GetTable(r_follower, tname));
  ASSERT_NE(tbl_leader.IncarnationState(), nullptr);
  const uint64_t target_id = tbl_leader.IncarnationState()->Id();
  std::atomic<bool> leader_entered{false};
  std::atomic<bool> follower_started{false};
  std::atomic<bool> injected{false};
  SetBeforeFullBuildHookForTest([&](uint64_t inc_id) {
    if (inc_id != target_id || injected.exchange(true)) {
      return;
    }
    leader_entered.store(true, std::memory_order_release);
    while (!follower_started.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    throw std::bad_alloc();
  });
  const ScopeExit clear_hook([] { SetBeforeFullBuildHookForTest({}); });
  bool leader_threw = false;
  std::shared_ptr<const LSTableStore> follower_store;

  std::thread leader([&] {
    try {
      (void)GetOrBuildLSTableStore(r_leader.txn_, tbl_leader, true, nullptr,
                                   false);
    } catch (const std::bad_alloc&) {
      leader_threw = true;
    }
  });
  std::thread follower([&] {
    while (!leader_entered.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    follower_started.store(true, std::memory_order_release);
    follower_store = GetOrBuildLSTableStore(r_follower.txn_, tbl_follower, true,
                                            nullptr, false);
  });
  leader.join();
  follower.join();
  SetBeforeFullBuildHookForTest({});
  TransactionContext r_retry = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl_retry, rs_->GetTable(r_retry, tname));
  const auto retry_store =
      GetOrBuildLSTableStore(r_retry.txn_, tbl_retry, true, nullptr, false);

  EXPECT_TRUE(leader_threw);
  EXPECT_EQ(follower_store, nullptr);
  ASSERT_NE(retry_store, nullptr);
  EXPECT_EQ(retry_store->total_rows, 8U);
  ASSERT_SUCCESS(r_leader.Abort());
  ASSERT_SUCCESS(r_follower.Abort());
  ASSERT_SUCCESS(r_retry.Abort());
}

}  // namespace tinylamb
