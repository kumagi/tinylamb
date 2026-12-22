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

#include <cstddef>
#include <iomanip>
#include <memory>
#include <sstream>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "gtest/gtest.h"
#include "index/index_schema.hpp"
#include "page/page_manager.hpp"
#include "recovery/recovery_manager.hpp"
#include "table/table.hpp"
#include "transaction/transaction_manager.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {
const char* kTableName = "SampleTable";
}  // namespace

class IndexTest : public ::testing::Test {
 public:
  void SetUp() override {
    prefix_ = "index_test-" + RandomString();
    Recover();
    TransactionContext ctx = rs_->BeginContext();
    Schema schema(kTableName, {Column("col1", ValueType::kInt64,
                                      Constraint(Constraint::kIndex)),
                               Column("col2", ValueType::kVarChar),
                               Column("col3", ValueType::kInt64)});
    ASSERT_SUCCESS(rs_->CreateTable(ctx, schema).GetStatus());
    IndexSchema idx1("idx1", {0, 1}, {}, IndexMode::kNonUnique);
    ASSERT_SUCCESS(rs_->CreateIndex(ctx, schema.Name(), idx1));
    IndexSchema idx2("idx2", {2}, {}, IndexMode::kNonUnique);
    ASSERT_SUCCESS(rs_->CreateIndex(ctx, schema.Name(), idx2));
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

TEST_F(IndexTest, FixtureCreatesBothIndexes) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSERT_EQ(tbl->IndexCount(), 2U);
  EXPECT_EQ(tbl->GetIndex(0).sc_.key_, (std::vector<slot_t>{0, 1}));
  EXPECT_EQ(tbl->GetIndex(1).sc_.key_, (std::vector<slot_t>{2}));
}

TEST_F(IndexTest, Insert_DuplicateRowsOnNonUniqueIndex_Succeeds) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  Row r({Value(1), Value("fuga"), Value(3)});

  ASSERT_SUCCESS(tbl->Insert(ctx.txn_, r).GetStatus());
  ASSERT_SUCCESS(tbl->Insert(ctx.txn_, r).GetStatus());
  ASSERT_SUCCESS(tbl->Insert(ctx.txn_, r).GetStatus());
  ASSERT_SUCCESS(ctx.txn_.PreCommit());
  // The name promises that all three duplicate keys survive in the index;
  // assert it on both indexes from a fresh reader transaction (the writer's
  // transaction is finished by PreCommit).
  TransactionContext reader = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, rtbl,
                              reader.GetTable(kTableName));
  for (const auto& [index, key] : {std::pair{rtbl->GetIndex(0), Value(1)},
                                   std::pair{rtbl->GetIndex(1), Value(3)}}) {
    auto scan = rtbl->BeginIndexScan(reader.txn_, index, key, key);
    size_t found = 0;
    while (scan.IsValid()) {
      EXPECT_EQ(*scan, r);
      ++found;
      ++scan;
    }
    EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
    EXPECT_EQ(found, 3U);
  }
}

TEST_F(IndexTest, Read_AfterInsert_ReturnsInsertedRow) {
  TransactionContext ctx = rs_->BeginContext();
  Row r({Value(1), Value("string"), Value(43)});
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl->Insert(ctx.txn_, r));

  ASSIGN_OR_ASSERT_FAIL_CONST(Row, read,
                              tbl->Read(ctx.txn_, rp, /*resolve_head=*/false));

  ASSERT_EQ(read, r);
}

TEST_F(IndexTest, Update_SingleRow_UpdatesRowSuccessfully) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  Row new_row({Value(1), Value("hogefuga"), Value(99)});
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp,
      tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(39)})));

  ASSERT_SUCCESS(tbl->Update(ctx.txn_, rp, new_row).GetStatus());
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, read,
                              tbl->Read(ctx.txn_, rp, /*resolve_head=*/false));

  ASSERT_EQ(read, new_row);
}

TEST_F(IndexTest, Update_MultipleRowsRepeatedly_UpdatesSuccessfully) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  std::vector<RowPosition> rps;

  for (int i = 0; i < 30; ++i) {
    Row new_row({Value(i), Value(RandomString(20)), Value(i * 9)});
    ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl->Insert(ctx.txn_, new_row));
    rps.push_back(rp);
  }
  for (int i = 0; i < 260; ++i) {
    Row new_row({Value(i), Value(RandomString(40)), Value(i * 9)});
    RowPosition pos = rps[static_cast<size_t>(i) % rps.size()];
    ASSIGN_OR_ASSERT_FAIL(RowPosition, new_pos,
                          tbl->Update(ctx.txn_, pos, new_row));
    rps[static_cast<size_t>(i) % rps.size()] = new_pos;
    ASSIGN_OR_ASSERT_FAIL_CONST(
        Row, read, tbl->Read(ctx.txn_, new_pos, /*resolve_head=*/false));
    EXPECT_EQ(read, new_row);
  }
}

TEST_F(IndexTest, Delete_ExistingRow_MakesRowUnreadable) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp,
      tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(3)})));

  ASSERT_SUCCESS(tbl->Delete(ctx.txn_, rp));

  ASSERT_FAIL(tbl->Read(ctx.txn_, rp, /*resolve_head=*/false).GetStatus());
}

TEST_F(IndexTest, Insert_MultipleRowsWithIndex_Succeeds) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  const std::vector<Row> expected{Row({Value(1), Value("string"), Value(3)}),
                                  Row({Value(2), Value("hoge"), Value(8)}),
                                  Row({Value(3), Value("foo"), Value(5)})};
  for (const Row& row : expected) {
    ASSIGN_OR_ASSERT_FAIL_CONST(RowPosition, pos, tbl->Insert(ctx.txn_, row));
    ASSIGN_OR_ASSERT_FAIL_CONST(
        Row, restored, tbl->Read(ctx.txn_, pos, /*resolve_head=*/false));
    EXPECT_EQ(restored, row);
  }
  ASSERT_EQ(tbl->IndexCount(), 2U);
  for (const Row& row : expected) {
    auto first =
        tbl->BeginIndexScan(ctx.txn_, tbl->GetIndex(0), row[0], row[0]);
    ASSERT_TRUE(first.IsValid());
    EXPECT_EQ(*first, row);
    ++first;
    EXPECT_FALSE(first.IsValid());
    EXPECT_EQ(first.GetStatus(), Status::kSuccess);
    auto second =
        tbl->BeginIndexScan(ctx.txn_, tbl->GetIndex(1), row[2], row[2]);
    ASSERT_TRUE(second.IsValid());
    EXPECT_EQ(*second, row);
    ++second;
    EXPECT_FALSE(second.IsValid());
    EXPECT_EQ(second.GetStatus(), Status::kSuccess);
  }
}

TEST_F(IndexTest, Update_RowWithIndex_PreservesRowPosition) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));

  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp0,
      tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(3)})));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp1,
      tbl->Insert(ctx.txn_, Row({Value(2), Value("hoge"), Value(3)})));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp2,
      tbl->Insert(ctx.txn_, Row({Value(3), Value("foo"), Value(3)})));
  ASSERT_NE(rp0, rp2);
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp3,
      tbl->Update(ctx.txn_, rp1, Row({Value(2), Value("baz"), Value(8)})));

  ASSERT_EQ(rp1, rp3);
}

TEST_F(IndexTest, Delete_RowWithIndex_PreservesRemainingRowPositions) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));

  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp1,
      tbl->Insert(ctx.txn_, Row({Value(1), Value("string"), Value(3)})));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp2,
      tbl->Insert(ctx.txn_, Row({Value(2), Value("hoge"), Value(4)})));
  ASSIGN_OR_ASSERT_FAIL(
      RowPosition, rp3,
      tbl->Insert(ctx.txn_, Row({Value(3), Value("foo"), Value(5)})));
  ASSERT_SUCCESS(tbl->Delete(ctx.txn_, rp1));

  ASSERT_NE(rp2, rp3);
  ASSERT_FAIL(tbl->Read(ctx.txn_, rp1, /*resolve_head=*/false).GetStatus());
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, row2,
                              tbl->Read(ctx.txn_, rp2, /*resolve_head=*/false));
  ASSIGN_OR_ASSERT_FAIL_CONST(Row, row3,
                              tbl->Read(ctx.txn_, rp3, /*resolve_head=*/false));
  EXPECT_EQ(row2, Row({Value(2), Value("hoge"), Value(4)}));
  EXPECT_EQ(row3, Row({Value(3), Value("foo"), Value(5)}));
}

namespace {
std::string KeyPayload(int num, int width) {
  std::stringstream ss;
  ss << std::setw(width) << std::setfill('0') << num;
  return ss.str();
}
}  // namespace

TEST_F(IndexTest, Insert_ManyRows_AllRowsAreReadable) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  std::unordered_set<Row> rows;
  rows.reserve(1000);
  std::unordered_set<RowPosition> rps;

  for (int i = 0; i < 1000; ++i) {
    std::string key = KeyPayload(i, 1000);
    Row new_row({Value(i), Value(std::move(key)), Value(i * 3)});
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

TEST_F(IndexTest, Update_ManyRowsUnderHeavyLoad_UpdatesSuccessfully) {
  constexpr int kCount = 50;
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ctx.GetTable(kTableName));
  std::vector<Row> expected;
  expected.reserve(kCount);
  std::vector<RowPosition> rps;
  rps.reserve(kCount);

  for (int i = 0; i < kCount; ++i) {
    std::string key =
        RandomString(static_cast<size_t>(((19937 * i) % 120) + 10), false);
    Row new_row({Value(i), Value(std::move(key)), Value(i % 10)});
    ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl->Insert(ctx.txn_, new_row));
    rps.push_back(rp);
    expected.push_back(std::move(new_row));
  }
  for (int i = 0; i < kCount * 4; ++i) {
    const size_t index = (static_cast<size_t>(i) * 63) % rps.size();
    const RowPosition pos = rps[index];
    std::string key = RandomString(
        ((static_cast<size_t>(19937) * static_cast<size_t>(i)) % 3200) + 500,
        false);
    Row new_row({Value(i), Value(std::move(key)), Value(i % 20)});
    ASSIGN_OR_ASSERT_FAIL(RowPosition, rp, tbl->Update(ctx.txn_, pos, new_row));
    rps[index] = rp;
    expected[index] = std::move(new_row);
  }
  for (size_t i = 0; i < rps.size(); ++i) {
    ASSIGN_OR_ASSERT_FAIL_CONST(
        Row, read, tbl->Read(ctx.txn_, rps[i], /*resolve_head=*/false));
    EXPECT_EQ(read, expected[i]);
  }
}
}  // namespace tinylamb
