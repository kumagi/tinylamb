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

#include "full_scan_iterator.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <future>
#include <limits>
#include <memory>
#include <span>
#include <sstream>
#include <string>
#include <tuple>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/file_io.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/full_scan.hpp"
#include "gtest/gtest.h"
#include "iterator.hpp"
#include "page/page_manager.hpp"
#include "recovery/logger.hpp"
#include "recovery/recovery_manager.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction_manager.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

TEST(TypedCellBatchTest, VarcharOnlyReadsAvailableCells) {
  TypedCellBatch batch;
  batch.Configure(1, {ValueType::kVarChar}, {false});
  batch.varchar_bytes[0] = {'a'};
  batch.varchar_ends[0] = {1, 1};
  batch.rows = 2;

  EXPECT_EQ(batch.Varchar(0, 0), "a");
  EXPECT_TRUE(batch.Varchar(1, 0).empty());
  EXPECT_TRUE(batch.Varchar(2, 0).empty());
  EXPECT_TRUE(batch.Varchar(0, 1).empty());
  batch.Reset();
  EXPECT_TRUE(batch.Varchar(0, 0).empty());
}

TEST(TableIteratorTest, NullIteratorCanBeLogged) {
  const Iterator iterator(nullptr);
  std::ostringstream out;
  out << iterator;
  EXPECT_FALSE(iterator.IsValid());
  EXPECT_EQ(iterator.GetStatus(), Status::kInvalidArgument);
  EXPECT_FALSE(iterator.EnforcesVarcharRuntimeFilters());
  EXPECT_FALSE(iterator.EnforcesCompositeRuntimeFilters());
  EXPECT_EQ(out.str(), "Invalid iterator");
}
namespace {

void ForceScanWalFailure(Logger* logger) {
  const int full_fd = platform::OpenWriteFailingDescriptor();
  ASSERT_GE(full_fd, 0);
  ASSERT_EQ(platform::Dup2(full_fd, logger->Fd()), logger->Fd());
  ASSERT_EQ(platform::CloseFile(full_fd), 0);
  std::ignore = logger->AddLog("dead");
  ASSERT_NE(logger->WaitForDurable(logger->BufferedLSN()), Status::kSuccess);
  ASSERT_TRUE(logger->Failed());
}

}  // namespace

class FullScanIteratorTest : public ::testing::Test {
 public:
  void SetUp() override {
    prefix_ = "full_scan_iterator_test-" + RandomString();
    Recover();
    Schema sc("SampleTable", {Column("col1", ValueType::kInt64,
                                     Constraint(Constraint::kIndex)),
                              Column("col2", ValueType::kVarChar),
                              Column("col3", ValueType::kDouble)});
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(ctx, sc).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  void Recover() {
    if (db_) {
      db_->EmulateCrash();
      db_.reset();
    }
    db_ = Database::Create(prefix_).MoveValue();
  }

  void InsertSelectionRows() {
    auto writer = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(writer, "SampleTable"));
    for (int64_t i = 0; i < 8; ++i) {
      ASSERT_SUCCESS(
          table.Insert(writer.txn_, Row({Value(i), Value("v"), Value(1.0)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }

  void TearDown() override { db_->DeleteAll(); }

  std::string prefix_;
  std::unique_ptr<Database> db_;
};

TEST_F(FullScanIteratorTest, Construct_Default_Succeeds) {
  // T4521: the body was empty, so the contract behind the name had no
  // guard. FullScanIterator's ctors are private (Table is the friend), so
  // the default-options construction path is Table::BeginFullScan. Pin it:
  // a fresh scan over the fixture's empty SampleTable constructs, reports
  // no error, starts exhausted, and destroys clean.
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ctx, "SampleTable"));
  Iterator it = table.BeginFullScan(ctx.txn_);
  EXPECT_EQ(it.GetStatus(), Status::kSuccess);
  EXPECT_FALSE(it.IsValid());
}

// I11046: operator-- used to CHECK_MSG(false) and abort the process (even in
// release builds). It must instead surface a sticky kInvalidArgument through
// GetStatus and invalidate the cursor, so a generic caller can detect the
// unsupported operation and its loop terminates.
TEST_F(FullScanIteratorTest, DecrementReportsInvalidArgumentInsteadOfAborting) {
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ctx, "SampleTable"));
    ASSERT_SUCCESS(
        table.Insert(ctx.txn_, Row({Value(1), Value("foo"), Value(1.0)}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  TransactionContext reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "SampleTable"));
  Iterator it = table.BeginFullScan(reader.txn_);
  ASSERT_TRUE(it.IsValid());
  --it;
  EXPECT_EQ(it.GetStatus(), Status::kInvalidArgument);
  EXPECT_FALSE(it.IsValid());
}

TEST_F(FullScanIteratorTest,
       PinnedMorselKeepsSnapshotAndRejectsStaleSelfReads) {
  for (bool commit : {false, true}) {
    SCOPED_TRACE(commit);
    auto seed = db_->BeginContext();
    const Schema schema(commit ? "committed" : "aborted",
                        {Column("k", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->CreateTable(seed, schema));
    std::vector<RowPosition> positions;
    for (int i = 0; i < 12; ++i) {
      ASSIGN_OR_ASSERT_FAIL(RowPosition, p,
                            table.Insert(seed.txn_, Row({Value(i)})));
      positions.push_back(p);
    }
    ASSERT_SUCCESS(seed.PreCommit());
    auto old = db_->BeginReadOnlyContext();
    const auto store = BuildLSTableStore(old.txn_, table);
    ASSERT_TRUE(store);
    ASSERT_EQ(store->page_ids.size(), 1U);
    const std::vector<slot_t> projection{0};
    auto writer = db_->BeginContext();
    ASSERT_EQ(GetOrBuildLSTableStore(writer.txn_, table, false), store);
    auto pinned = table.BeginMorselScan(old.txn_, store->page_ids, projection);
    auto active =
        table.BeginMorselScan(writer.txn_, store->page_ids, projection);
    auto rows = table.BeginFullScan(writer.txn_, projection);
    ASSERT_TRUE(rows.IsValid());
    EXPECT_EQ((*rows)[0], Value(0));
    rows.DropPageLatch();
    TypedCellBatch batch;
    batch.capture_positions = true;
    for (auto* scan : {&pinned, &active}) {
      ASSERT_EQ(scan->DecodeNextTypedBatch(&batch, 3), 3U);
      EXPECT_EQ(batch.cells[2], 2);
    }
    auto verify = [&](size_t start, Iterator& scan, int updated) {
      size_t i = start;
      while (const auto count = scan.DecodeNextTypedBatch(&batch, 4)) {
        ASSERT_EQ(batch.positions.size(), count);
        for (size_t r = 0; r < count; ++r, ++i) {
          ASSERT_LT(i, positions.size());
          EXPECT_EQ(batch.positions[r], positions[i]);
          EXPECT_EQ(batch.cells[r], i == 5 ? updated : static_cast<int>(i));
        }
      }
      EXPECT_EQ(i, positions.size());
      ASSERT_SUCCESS(scan.GetStatus());
    };
    auto check_new_scan = [&](Transaction& txn, int expected) {
      auto scan = table.BeginMorselScan(txn, store->page_ids, projection);
      verify(0, scan, expected);
    };

    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, pos,
        table.Update(writer.txn_, positions[5], Row({Value(99)})));

    ASSERT_EQ(pos, positions[5]);
    ASSERT_NE(store->layout_generation, table.LayoutGeneration());
    EXPECT_EQ(active.DecodeNextTypedBatch(&batch, 4), 0U);
    EXPECT_EQ(active.GetStatus(), Status::kConflicts);
    EXPECT_EQ(active.DecodeNextTypedBatch(&batch, 4), 0U);
    EXPECT_EQ(active.GetStatus(), Status::kConflicts);
    ++rows;
    EXPECT_FALSE(rows.IsValid());
    EXPECT_EQ(rows.GetStatus(), Status::kConflicts);
    check_new_scan(writer.txn_, 99);
    auto during = db_->BeginReadOnlyContext();
    check_new_scan(during.txn_, 5);
    ASSERT_SUCCESS(commit ? writer.PreCommit() : writer.Abort());
    verify(3, pinned, 5);
    check_new_scan(old.txn_, 5);
    check_new_scan(during.txn_, 5);
    auto fresh = db_->BeginReadOnlyContext();
    check_new_scan(fresh.txn_, commit ? 99 : 5);
    ASSERT_SUCCESS(fresh.Abort());
    ASSERT_SUCCESS(during.Abort());
    ASSERT_SUCCESS(old.Abort());
  }
}

// A non-empty columnar store built before a committed row mutation is stale,
// not a reason to keep declining rebuilds: columnar acceleration must come
// back on the next read transaction.
TEST_F(FullScanIteratorTest, StaleNonEmptyLSTableStoreIsRebuilt) {
  {
    auto ctx = db_->BeginContext();
    auto tbl = db_->GetTable(ctx, "SampleTable").MoveValue();
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i), Value("x"),
                                               Value(static_cast<double>(i))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  std::shared_ptr<const LSTableStore> first;
  {
    auto reader = db_->BeginReadOnlyContext();
    auto tbl = db_->GetTable(reader, "SampleTable").MoveValue();
    first = GetOrBuildLSTableStore(reader.txn_, tbl, true);
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(first->total_rows, 10U);
    ASSERT_SUCCESS(reader.txn_.PreCommit());
  }
  {
    auto writer = db_->BeginContext();
    auto tbl = db_->GetTable(writer, "SampleTable").MoveValue();
    ASSERT_SUCCESS(
        tbl.Insert(writer.txn_, Row({Value(10), Value("y"), Value(2.0)}))
            .GetStatus());
    ASSERT_SUCCESS(writer.txn_.PreCommit());
  }
  auto fresh = db_->BeginReadOnlyContext();
  auto fresh_table = db_->GetTable(fresh, "SampleTable").MoveValue();
  // Install the stale non-empty image to exercise the exact gate that used to
  // permanently disable lazy rebuilds.
  fresh_table.SetLSTableStore(first);
  const auto rebuilt = GetOrBuildLSTableStore(fresh.txn_, fresh_table, true);
  ASSERT_NE(rebuilt, nullptr);
  EXPECT_EQ(rebuilt->total_rows, 11U);
  EXPECT_NE(rebuilt, first);
  ASSERT_SUCCESS(fresh.txn_.PreCommit());
}

TEST_F(FullScanIteratorTest,
       ProjectionRejectionIsSpecificToGenerationColumnsAndLimit) {
  auto writer = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(writer, "SampleTable"));
  ASSERT_SUCCESS(
      table.Insert(writer.txn_, Row({Value(1), Value("foo"), Value(1.0)}))
          .GetStatus());
  ASSERT_SUCCESS(writer.PreCommit());
  auto reader = db_->BeginReadOnlyContext();
  const std::vector<slot_t> projection{0};
  ASSERT_EQ(BuildLSTableStore(reader.txn_, table, &projection, 1), nullptr);
  const auto& state = table.IncarnationState();
  const auto gen = table.LayoutGeneration();
  EXPECT_TRUE(state->ProjectionRejected(gen, 1, {1, 0, 0}));
  EXPECT_FALSE(state->ProjectionRejected(gen, 1, {0, 1, 0}));
  EXPECT_FALSE(state->ProjectionRejected(gen + 1, 1, {1, 0, 0}));
  EXPECT_FALSE(state->ProjectionRejected(gen, 4096, {1, 0, 0}));
  EXPECT_NE(BuildLSTableStore(reader.txn_, table, &projection, 4096), nullptr);
}

TEST_F(FullScanIteratorTest,
       ProjectionReplacementReleasesIdleImageBeforeBuild) {
  auto load = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, table,
      db_->CreateTable(
          load, Schema("ReplaceProjection", {Column("a", ValueType::kInt64),
                                             Column("b", ValueType::kInt64)})));
  for (int64_t i = 0; i < 9000; ++i) {
    ASSERT_SUCCESS(
        table.Insert(load.txn_, Row({Value(i), Value(-i)})).GetStatus());
  }
  ASSERT_SUCCESS(load.PreCommit());
  auto reader = db_->BeginReadOnlyContext();
  table.RejectLSTableCapacity(table.LayoutGeneration());
  const std::vector<slot_t> first{0}, second{1};
  auto original = GetOrBuildLSTableStore(reader.txn_, table, true, &first);
  ASSERT_NE(original, nullptr);
  auto& budget = ProcessMemoryBudget::Global();
  // NOLINTNEXTLINE(bugprone-implicit-widening-of-multiplication-result)
  // operands bounded
  constexpr auto cap = static_cast<size_t>(
      2 * 1024 *
      1024);  // NOLINT(bugprone-implicit-widening-of-multiplication-result)
  ASSERT_LT(budget.ColumnarUsed(), cap - 65536);
  // Model a large old image without putting MiB of row payload in a unit test.
  ASSERT_TRUE(
      original->memory_charge->TryAdd(cap - 65536 - budget.ColumnarUsed()));
  std::weak_ptr<const LSTableStore> old_image = original;
  original.reset();
  // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) guard type is
  // non-copyable by design
  struct RestoreLimit {  // NOLINT(cppcoreguidelines-special-member-functions)
    size_t saved = ProcessMemoryBudget::Global().ColumnarPoolLimit();
    ~RestoreLimit() {
      ProcessMemoryBudget::Global().SetColumnarPoolLimitForTest(saved);
    }
  } restore;
  budget.SetColumnarPoolLimitForTest(cap);
  const auto before = budget.TelemetrySnapshot().reclaim_calls;
  const auto replacement =
      GetOrBuildLSTableStore(reader.txn_, table, true, &second);
  ASSERT_NE(replacement, nullptr);
  EXPECT_TRUE(old_image.expired());
  EXPECT_EQ(budget.TelemetrySnapshot().reclaim_calls, before);
  EXPECT_TRUE(replacement->HasColumn(1));
  EXPECT_FALSE(replacement->HasColumn(0));
  EXPECT_EQ(replacement->IntegerColumn(1).front(), 0);
  EXPECT_EQ(replacement->IntegerColumn(1).back(), -8999);
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(FullScanIteratorTest,
       ExactUniquenessSurvivesRejectedDictionaryEncoding) {
  auto context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, table,
      db_->CreateTable(context,
                       Schema("UniqueProof",
                              {Column("k", ValueType::kInt64),
                               Column("duplicate", ValueType::kInt64),
                               Column("nullable", ValueType::kInt64),
                               Column("unique_later", ValueType::kInt64),
                               Column("late_duplicate", ValueType::kInt64)})));
  for (int64_t i = 0; i < 8192; ++i) {
    // Exceed the separate first-column dense-domain uniqueness bitmap.
    const int64_t k = ((i * 4093) % 8192) * 100003;
    ASSERT_SUCCESS(
        table
            .Insert(context.txn_,
                    Row({Value(k), Value(i % 4096), i < 2 ? Value() : Value(k),
                         Value(k), Value(i == 8191 ? 0 : k)}))
            .GetStatus());
  }
  const auto store = BuildLSTableStore(context.txn_, table);
  ASSERT_NE(store, nullptr);
  EXPECT_EQ(store->column_is_monotonic[0], 0);
  EXPECT_EQ(store->dictionaries[0].wide_code_bytes, 0);
  EXPECT_EQ(store->column_is_unique_nonnull[0], 1);
  EXPECT_EQ(store->column_is_unique_nonnull[1], 0);
  EXPECT_EQ(store->column_is_unique_nonnull[2], 0);
  EXPECT_EQ(store->column_is_unique_nonnull[3], 1);
  EXPECT_EQ(store->column_is_unique_nonnull[4], 0);
  ASSERT_SUCCESS(table
                     .Insert(context.txn_, Row({Value(0), Value(0), Value(0),
                                                Value(0), Value(0)}))
                     .GetStatus());
  const auto changed = BuildLSTableStore(context.txn_, table);
  ASSERT_NE(changed, nullptr);
  EXPECT_EQ(changed->column_is_unique_nonnull[3], 0);
  EXPECT_EQ(store->column_is_unique_nonnull[3], 1);
  ASSERT_SUCCESS(context.PreCommit());
}

TEST_F(FullScanIteratorTest,
       AuditRejectedRuntimeFilterPreservesLegacyKeyFilter) {
  auto context = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(context, "SampleTable"));
  for (int64_t key : {1, 2, 3}) {
    ASSERT_SUCCESS(
        table.Insert(context.txn_, Row({Value(key), Value("s"), Value(1.0)}))
            .GetStatus());
  }
  std::unordered_set<int64_t> keys{1, 3};
  TableScanOptions options;
  options.key_filter = &keys;
  options.key_column = 0;
  RuntimeFilterBuilder builder;
  builder.Observe(3);
  const auto group = builder.Build();
  for (bool absent : {false, true}) {
    auto iterator = table.BeginFullScan(context.txn_, options);
    iterator.SetRuntimeFilter(absent ? nullptr : group.get(), 1,
                              ValueType::kInt64);
    std::vector<int64_t> actual;
    while (iterator.IsValid()) {
      actual.push_back((*iterator)[0].value.int_value);
      ++iterator;
    }
    EXPECT_EQ(actual, (std::vector<int64_t>{1, 3}));
    EXPECT_EQ(iterator.GetStatus(), Status::kSuccess);
  }
}

TEST_F(FullScanIteratorTest, AuditRuntimeFilterRebuildsPeekForNewColumn) {
  auto context = db_->BeginContext();
  const Schema schema("two_ints", {Column("a", ValueType::kInt64),
                                   Column("b", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->CreateTable(context, schema));
  for (int64_t key : {1, 2, 3}) {
    ASSERT_SUCCESS(table.Insert(context.txn_, Row({Value(key), Value(key + 1)}))
                       .GetStatus());
  }
  const std::unordered_set<int64_t> keys{1, 2, 3};
  TableScanOptions options;
  options.key_filter = &keys;
  options.key_column = 0;
  auto iterator = table.BeginFullScan(context.txn_, options);
  RuntimeFilterBuilder builder;
  builder.Observe(3);
  const auto group = builder.Build();
  iterator.SetRuntimeFilter(group.get(), 1, ValueType::kInt64);
  ASSERT_TRUE(iterator.IsValid());
  EXPECT_EQ((*iterator)[0], Value(2));
  ++iterator;
  EXPECT_FALSE(iterator.IsValid());
  EXPECT_EQ(iterator.GetStatus(), Status::kSuccess);
}

TEST_F(FullScanIteratorTest, NumericStreamsOwnPageSlicesAndPreserveBits) {
  constexpr int64_t kRows = 4097;
  const auto make_row = [](int64_t row) {
    constexpr std::array<uint64_t, 6> kDoubleBits{0,
                                                  0x8000000000000000ULL,
                                                  0x7ff0000000000000ULL,
                                                  0xfff0000000000000ULL,
                                                  0x7ff8000000000042ULL,
                                                  1};
    const int64_t integer = row == 1   ? std::numeric_limits<int64_t>::min()
                            : row == 2 ? std::numeric_limits<int64_t>::max()
                                       : -row;
    return Row({row % 11 == 0 ? Value() : Value(integer),
                row % 13 == 0 ? Value() : Value::DateFromDays(row - 2000),
                row % 17 == 0 ? Value()
                              : Value(std::bit_cast<double>(
                                    kDoubleBits[static_cast<size_t>(row) % 6])),
                Value(), Value(std::string(80, 'p'))});
  };
  {
    auto context = db_->BeginContext();
    const Schema schema(
        "NumericStreams",
        {Column("n", ValueType::kInt64), Column("d", ValueType::kDate),
         Column("f", ValueType::kDouble), Column("z", ValueType::kInt64),
         Column("s", ValueType::kVarChar)});
    ASSERT_SUCCESS(db_->CreateTable(context, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          db_->GetTable(context, "NumericStreams"));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(table.Insert(context.txn_, make_row(i)).GetStatus());
    }
    ASSERT_SUCCESS(context.PreCommit());
  }
  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "NumericStreams"));
  const auto store = BuildLSTableStore(reader.txn_, table);
  ASSERT_NE(store, nullptr);
  ASSERT_GT(store->blocks.size(), 1U);
  EXPECT_TRUE(store->IntegerColumn(4).empty());
  size_t base = 0;
  for (const auto& block : store->blocks) {
    EXPECT_TRUE(block.columns[4].int_cells.empty());
    for (size_t c = 0; c < 4; ++c) {
      const auto cells = store->IntegerColumn(c);
      const auto& column = block.columns[c];
      ASSERT_EQ(cells.size(), kRows);
      EXPECT_EQ(column.int_cells.data(), cells.data() + base);
      ASSERT_EQ(column.int_cells.size(), block.row_count);
      for (size_t r = 0; r < block.row_count; ++r) {
        const auto expected = make_row(static_cast<int64_t>(base + r));
        EXPECT_EQ(column.IsNull(r), expected[c].IsNull());
        const int64_t bits =
            expected[c].IsNull() ? 0
            : c == 2 ? std::bit_cast<int64_t>(expected[c].value.double_value)
                     : expected[c].value.int_value;
        EXPECT_EQ(column.int_cells[r], bits);
        EXPECT_EQ(cells[base + r], bits);
      }
    }
    base += block.row_count;
  }
  EXPECT_EQ(base, kRows);
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(FullScanIteratorTest, NarrowDictionaryStreamsOwnAllPageSlices) {
  constexpr int64_t kRows = 1200;
  const auto text = [](int64_t row) {
    if (row % 17 == 0) {
      return Value();
    }
    if (row % 19 == 0) {
      return Value("");
    }
    std::string value = "東京" + std::string(80, 'p');
    value.push_back('\0');
    value += std::to_string(row % 37);
    return Value(std::move(value));
  };
  {
    auto context = db_->BeginContext();
    const Schema schema(
        "NarrowStreams",
        {Column("n", ValueType::kInt64), Column("d", ValueType::kDouble),
         Column("b", ValueType::kVarChar), Column("s", ValueType::kVarChar)});
    ASSERT_SUCCESS(db_->CreateTable(context, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          db_->GetTable(context, "NarrowStreams"));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          table
              .Insert(
                  context.txn_,
                  Row({Value(i % 7), Value(static_cast<double>(i % 11) * 0.25),
                       Value(std::string(1, static_cast<char>('a' + (i % 7)))),
                       text(i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(context.PreCommit());
  }
  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "NarrowStreams"));
  const auto store = BuildLSTableStore(reader.txn_, table);
  ASSERT_NE(store, nullptr);
  ASSERT_GT(store->blocks.size(), 1U);
  for (size_t c = 0; c < 4; ++c) {
    const auto& dictionary = store->dictionaries[c];
    ASSERT_TRUE(dictionary.active);
    ASSERT_EQ(dictionary.narrow_codes.size(), kRows);
    EXPECT_TRUE(dictionary.wide_codes.empty());
    size_t base = 0;
    for (const auto& block : store->blocks) {
      const auto& column = block.columns[c];
      EXPECT_EQ(column.dict_codes.data(),
                dictionary.narrow_codes.data() + base);
      EXPECT_EQ(column.dict_codes.size(), block.row_count);
      EXPECT_EQ(column.DictionaryCodeAt(block.row_count), UINT32_MAX);
      for (size_t r = 0; r < block.row_count; ++r) {
        const size_t row = base + r;
        const uint32_t code = column.DictionaryCodeAt(r);
        EXPECT_EQ(code, dictionary.DictionaryCodeAt(row));
        if (c == 0) {
          ASSERT_LT(code, dictionary.int_entries.size());
          EXPECT_EQ(dictionary.int_entries[code], row % 7);
        } else if (c == 1) {
          ASSERT_LT(code, dictionary.double_entries.size());
          EXPECT_EQ(dictionary.double_entries[code],
                    static_cast<double>(row % 11) * 0.25);
        } else if (c == 2) {
          EXPECT_EQ(column.VarcharAt(r),
                    std::string(1, static_cast<char>('a' + (row % 7))));
        } else {
          const auto expected = text(static_cast<int64_t>(row));
          EXPECT_EQ(column.IsNull(r), expected.IsNull());
          if (expected.IsNull()) {
            EXPECT_EQ(code, LSTableColumnDictionary::kNullCode);
          } else {
            EXPECT_EQ(column.VarcharAt(r), expected.value.varchar_value);
          }
        }
      }
      base += block.row_count;
    }
    EXPECT_EQ(base, kRows);
    EXPECT_EQ(dictionary.DictionaryCodeAt(base), UINT32_MAX);
  }
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(FullScanIteratorTest, PackedIntegerDictionaryKeepsNullsAndBoundaries) {
  for (const int64_t cardinality : {int64_t{1}, int64_t{300}, int64_t{65536}}) {
    const std::string name = "PackedIntegers" + std::to_string(cardinality);
    const int64_t rows = std::max(int64_t{8193}, (cardinality * 3) + 1);
    const auto value_at = [cardinality](int64_t i) {
      if (i % 17 == 0) {
        return Value();
      }
      const int64_t code = i % cardinality;
      return Value(cardinality == 1 ? 42
                   : code == 0      ? INT64_MIN
                   : code == 1      ? INT64_MAX
                                    : code - 150);
    };
    {
      auto setup = db_->BeginContext();
      const Schema schema(
          name, {Column("n", ValueType::kInt64), Column("k", ValueType::kInt64),
                 Column("d", ValueType::kDate)});
      ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, name));
      for (int64_t i = 0; i < rows; ++i) {
        ASSERT_SUCCESS(
            table
                .Insert(
                    setup.txn_,
                    Row({Value(i), value_at(i),
                         i % 23 == 0 ? Value() : Value::DateFromDays(i % 31)}))
                .GetStatus());
      }
      ASSERT_SUCCESS(setup.PreCommit());
    }
    auto reader = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, name));
    const auto store = BuildLSTableStore(reader.txn_, table);
    ASSERT_NE(store, nullptr);
    for (const size_t c : {size_t{1}, size_t{2}}) {
      const auto& dictionary = store->dictionaries[c];
      ASSERT_FALSE(dictionary.active);
      ASSERT_EQ(dictionary.packed_code_bits,
                std::bit_width(dictionary.int_entries.size()));
      ASSERT_GE(dictionary.packed_code_bits, 1U);
      EXPECT_EQ(dictionary.DictionaryCodeCount(), static_cast<size_t>(rows));
      EXPECT_EQ(
          dictionary.wide_codes.size(),
          (((static_cast<size_t>(rows) * dictionary.packed_code_bits) + 7) /
           8) +
              7);
      EXPECT_LT(dictionary.wide_codes.size(),
                static_cast<size_t>(rows) * dictionary.wide_code_bytes);
      const size_t domain = dictionary.int_entries.size();
      if (domain <= 300) {
        ASSERT_EQ(dictionary.code_counts.size(), domain + 1);
      }
      std::vector<int64_t> expected_counts(domain + 1);
      std::vector<uint64_t> expected_first(domain + 1, UINT64_MAX);
      std::vector<uint32_t> expected_encounter;
      size_t base = 0;
      for (const auto& block : store->blocks) {
        const auto& column = block.columns[c];
        EXPECT_EQ(column.DictionaryCodeAt(block.row_count), UINT32_MAX);
        for (size_t row = 0; row < block.row_count; ++row) {
          const int64_t n = block.columns[0].int_cells[row];
          const auto expected = c == 1        ? value_at(n)
                                : n % 23 == 0 ? Value()
                                              : Value::DateFromDays(n % 31);
          const uint32_t code = dictionary.DictionaryCodeAt(base + row);
          EXPECT_EQ(code, column.DictionaryCodeAt(row));
          ASSERT_LE(code, domain);
          if (expected_counts[code]++ == 0) {
            expected_first[code] = base + row;
            expected_encounter.push_back(code);
          }
          if (expected.IsNull()) {
            EXPECT_EQ(code, dictionary.int_entries.size());
          } else {
            ASSERT_LT(code, dictionary.int_entries.size());
            EXPECT_EQ(dictionary.int_entries[code], expected.value.int_value);
          }
        }
        base += block.row_count;
      }
      EXPECT_EQ(base, dictionary.DictionaryCodeCount());
      EXPECT_EQ(dictionary.DictionaryCodeAt(base), UINT32_MAX);
      EXPECT_EQ(dictionary.DictionaryCodeAt(SIZE_MAX), UINT32_MAX);
      if (!dictionary.code_counts.empty()) {
        EXPECT_EQ(dictionary.code_counts, expected_counts);
        EXPECT_EQ(dictionary.code_first_row, expected_first);
        EXPECT_EQ(dictionary.encounter_codes, expected_encounter);
      }
    }
    ASSERT_SUCCESS(reader.PreCommit());
  }
}

TEST_F(FullScanIteratorTest, WideStringDictionaryKeepsBytesAndSnapshot) {
  for (const int64_t cardinality : {int64_t{300}, int64_t{65536}}) {
    const std::string name = "WideStrings" + std::to_string(cardinality);
    const int64_t rows = cardinality == 300 ? 3000 : cardinality * 3;
    const auto text = [cardinality](int64_t i) {
      // Some complete page blocks contain only one-byte values; their old
      // raw-byte fast path must be disabled after installing wider codes.
      if (cardinality == 300 && i < 1024) {
        return Value(std::string(1, static_cast<char>('a' + (i % 26))));
      }
      if (i % 17 == 0) {
        return Value();
      }
      if (i % 19 == 0) {
        return Value("");
      }
      std::string value = "é東京" + std::string(80, 'p');
      value.push_back('\0');
      value += std::to_string(i % cardinality);
      return Value(std::move(value));
    };
    {
      auto setup = db_->BeginContext();
      const Schema schema(name, {Column("k", ValueType::kInt64),
                                 Column("s", ValueType::kVarChar),
                                 Column("v", ValueType::kDouble)});
      ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, name));
      for (int64_t i = 0; i < rows; ++i) {
        ASSERT_SUCCESS(
            table.Insert(setup.txn_, Row({Value(i), text(i), Value(1.0)}))
                .GetStatus());
      }
      ASSERT_SUCCESS(setup.PreCommit());
    }
    auto reader = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, name));
    const auto store = BuildLSTableStore(reader.txn_, table);
    ASSERT_NE(store, nullptr);
    const size_t width = cardinality < 65535 ? 2 : 4;
    ASSERT_EQ(store->dictionaries[1].wide_code_bytes, width);
    ASSERT_FALSE(store->dictionaries[1].active);
    size_t row_offset = 0;
    const auto& dictionary = store->dictionaries[1];
    ASSERT_NE(dictionary.packed_code_bits, 0);
    EXPECT_EQ(
        dictionary.wide_codes.size(),
        ((static_cast<size_t>(rows) * dictionary.packed_code_bits + 7) / 8) +
            7);
    EXPECT_LT(dictionary.wide_codes.size(), static_cast<size_t>(rows) * width);
    for (const auto& block : store->blocks) {
      const auto& strings = block.columns[1];
      EXPECT_TRUE(strings.varchar_ends.empty());
      EXPECT_TRUE(strings.varchar_bytes.empty());
      EXPECT_EQ(strings.wide_code_begin, row_offset);
      EXPECT_EQ(strings.wide_code_count, block.row_count);
      EXPECT_EQ(strings.DictionaryCodeAt(block.row_count), UINT32_MAX);
      for (uint32_t r = 0; r < block.row_count; ++r) {
        EXPECT_TRUE(store->MayContainInteger(0, block.columns[0].int_cells[r]));
        const auto expected = text(block.columns[0].int_cells[r]);
        EXPECT_EQ(strings.DictionaryCodeAt(r),
                  dictionary.DictionaryCodeAt(row_offset + r));
        EXPECT_EQ(strings.IsNull(r), expected.IsNull());
        if (!expected.IsNull()) {
          EXPECT_EQ(strings.VarcharAt(r), expected.value.varchar_value);
        }
      }
      row_offset += block.row_count;
    }
    EXPECT_EQ(dictionary.DictionaryCodeAt(static_cast<size_t>(rows)),
              UINT32_MAX);
    const auto check_scan = [&] {
      auto scan = table.BeginFullScan(reader.txn_, {0, 1});
      TypedCellBatch batch;
      size_t count = 0;
      while (const size_t n = scan.DecodeNextTypedBatch(&batch, 137)) {
        for (size_t r = 0; r < n; ++r) {
          const auto expected = text(batch.cells[r * batch.stride]);
          EXPECT_EQ(batch.nulls[(r * batch.stride) + 1] != 0,
                    expected.IsNull());
          if (!expected.IsNull()) {
            EXPECT_EQ(batch.Varchar(r, 0), expected.value.varchar_value);
          }
        }
        count += n;
      }
      EXPECT_EQ(count, static_cast<size_t>(rows));
      EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
    };
    check_scan();
    {
      auto writer = db_->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, current, db_->GetTable(writer, name));
      auto scan = current.BeginFullScan(writer.txn_);
      const auto position = scan.Position();
      scan.DropPageLatch();
      ASSERT_SUCCESS(current
                         .Update(writer.txn_, position,
                                 Row({Value(0), Value("updated"), Value(1.0)}))
                         .GetStatus());
      ASSERT_SUCCESS(writer.PreCommit());
    }
    check_scan();
    ASSERT_SUCCESS(reader.PreCommit());
  }
}

TEST_F(FullScanIteratorTest, BeginFullScan_AllRows_ScansSuccessfully) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ctx, "SampleTable"));

  for (int i = 0; i < 130; ++i) {
    ASSERT_SUCCESS(
        table
            .Insert(ctx.txn_, Row({Value(i), Value("v" + std::to_string(i)),
                                   Value(0.1 + i)}))
            .GetStatus());
  }
  Iterator it = table.BeginFullScan(ctx.txn_);
  size_t scanned = 0;
  while (it.IsValid()) {
    const Row& row = *it;
    ASSERT_EQ(row.values_.size(), 3U);
    EXPECT_EQ(row[0], Value(static_cast<int64_t>(scanned)));
    EXPECT_EQ(row[1], Value("v" + std::to_string(scanned)));
    EXPECT_DOUBLE_EQ(row[2].value.double_value, 0.1 + scanned);
    ++scanned;
    ++it;
  }
  EXPECT_EQ(scanned, 130U);
  ASSERT_SUCCESS(it.GetStatus());
}

TEST_F(FullScanIteratorTest,
       BeginFullScan_WithProjection_ReturnsRequestedColumnsInOrder) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ctx, "SampleTable"));
  ASSERT_SUCCESS(
      table.Insert(ctx.txn_, Row({Value(42), Value("not copied"), Value(3.5)}))
          .GetStatus());

  Iterator projected = table.BeginFullScan(ctx.txn_, {0, 2});
  ASSERT_TRUE(projected.IsValid());
  ASSERT_EQ((*projected).values_.size(), 2);
  EXPECT_EQ((*projected)[0], Value(42));
  EXPECT_EQ((*projected)[1], Value(3.5));

  Iterator no_columns = table.BeginFullScan(ctx.txn_, std::vector<slot_t>{});
  ASSERT_TRUE(no_columns.IsValid());
  EXPECT_TRUE((*no_columns).values_.empty());
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanIteratorTest,
       BeginFullScan_AfterDeletingFirstSlot_ScansRemainingRows) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ctx, "SampleTable"));
  RowPosition first;
  for (int i = 0; i < 6; ++i) {
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, position,
        table.Insert(ctx.txn_, Row({Value(i), Value("v" + std::to_string(i)),
                                    Value(0.1 + i)})));
    if (i == 0) {
      first = position;
    }
  }
  ASSERT_SUCCESS(table.Delete(ctx.txn_, first));

  int count = 0;
  int64_t maximum = 0;
  for (Iterator it = table.BeginFullScan(ctx.txn_); it.IsValid(); ++it) {
    ++count;
    maximum = std::max(maximum, (*it)[0].value.int_value);
  }

  EXPECT_EQ(count, 5);
  EXPECT_EQ(maximum, 5);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanIteratorTest,
       BeginFullScan_OldSnapshotAfterDelete_ScansPhysicallyDeletedTailRow) {
  TransactionContext seed = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(seed, "SampleTable"));
  RowPosition tail;
  for (int i = 0; i < 2; ++i) {
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, inserted,
        table.Insert(seed.txn_, Row({Value(i), Value("v" + std::to_string(i)),
                                     Value(0.1 + i)})));
    tail = inserted;
  }
  ASSERT_SUCCESS(seed.PreCommit());

  TransactionContext old_reader = db_->BeginContext();
  TransactionContext writer = db_->BeginContext();
  ASSERT_SUCCESS(table.Delete(writer.txn_, tail));
  ASSERT_SUCCESS(writer.PreCommit());

  size_t old_count = 0;
  for (Iterator it = table.BeginFullScan(old_reader.txn_); it.IsValid(); ++it) {
    ++old_count;
  }
  EXPECT_EQ(old_count, 2);
  ASSERT_SUCCESS(old_reader.PreCommit());

  TransactionContext fresh_reader = db_->BeginContext();
  size_t fresh_count = 0;
  for (Iterator it = table.BeginFullScan(fresh_reader.txn_); it.IsValid();
       ++it) {
    ++fresh_count;
  }
  EXPECT_EQ(fresh_count, 1);
  ASSERT_SUCCESS(fresh_reader.PreCommit());
}

TEST_F(FullScanIteratorTest,
       BeginMorselScan_WithMorsels_IteratesOnlyRequestedPages) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ctx, "SampleTable"));
  for (int i = 0; i < 130; ++i) {
    ASSERT_SUCCESS(
        table
            .Insert(ctx.txn_, Row({Value(i), Value("v" + std::to_string(i)),
                                   Value(0.1 + i)}))
            .GetStatus());
  }
  const std::vector<Table::ScanMorsel> morsels =
      table.BuildScanMorsels(ctx.txn_, 2);
  ASSERT_FALSE(morsels.empty());

  int64_t seen = 0;
  for (const Table::ScanMorsel& morsel : morsels) {
    Iterator it = table.BeginMorselScan(ctx.txn_, morsel);
    while (it.IsValid()) {
      ASSERT_EQ((*it).values_.size(), 3U);
      ++seen;
      ++it;
    }
  }
  EXPECT_EQ(seen, 130);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanIteratorTest, BeginFullScan_EmptyTable_YieldsNoRows) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(Table, table, db_->GetTable(ctx, "SampleTable"));
  Iterator it = table.BeginFullScan(ctx.txn_);

  EXPECT_FALSE(it.IsValid());
  EXPECT_FALSE(it.Position().IsValid());
  ++it;
  EXPECT_FALSE(it.IsValid());
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanIteratorTest, OutputOperator_WhenCalled_PrintsScanName) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ctx, "SampleTable"));
  ASSERT_SUCCESS(
      table.Insert(ctx.txn_, Row({Value(7), Value("seven"), Value(0.7)}))
          .GetStatus());
  Iterator it = table.BeginFullScan(ctx.txn_);
  ASSERT_TRUE(it.IsValid());

  std::ostringstream output;
  output << it;

  EXPECT_NE(output.str().find("FullScan"), std::string::npos);
  EXPECT_NE(output.str().find("SampleTable"), std::string::npos);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanIteratorTest, ReadVersionFailureTerminatesScanSticky) {
  const std::string db_name = "full_scan_failure-" + RandomString() + ".db";
  const std::string log_name = "full_scan_failure-" + RandomString() + ".log";
  {
    auto page_manager = PageManager::Create(db_name, 10).MoveValue();
    auto logger = Logger::Create(log_name).MoveValue();
    RecoveryManager recovery(log_name, page_manager->GetPool());
    TransactionManager transactions(page_manager.get(), logger.get(),
                                    &recovery);

    Transaction pin = transactions.Begin(true);
    Transaction seed = transactions.Begin();
    PageRef allocated =
        page_manager->AllocateNewPage(seed, PageType::kRowPage).MoveValue();
    const page_id_t page_id = allocated->PageID();
    allocated.PageUnlock();
    Table table(Schema("failure_table", {Column("value", ValueType::kInt64)}),
                page_id);
    ASSERT_SUCCESS(table.Insert(seed, Row({Value(7)})).GetStatus());
    ASSERT_SUCCESS(table.Insert(seed, Row({Value(8)})).GetStatus());
    ASSERT_SUCCESS(seed.PreCommit());

    Transaction reader = transactions.Begin(true);
    {
      FullScan execution_scan(reader, table);
      Transaction broken = transactions.Begin();
      ASSERT_TRUE(broken.AddWriteSet(RowPosition(page_id + 1000, 0)));
      ForceScanWalFailure(logger.get());
      EXPECT_NE(broken.PreCommit(), Status::kSuccess);
      ASSERT_TRUE(transactions.FailStopped());

      DataChunk output;
      EXPECT_EQ(execution_scan.NextBatch(&output, 2), 0U);
      EXPECT_EQ(execution_scan.GetStatus(), Status::kIOError);
      EXPECT_EQ(output.Size(), 0U);
    }

    Iterator scan = table.BeginFullScan(reader);
    EXPECT_FALSE(scan.IsValid());
    EXPECT_EQ(scan.GetStatus(), Status::kIOError);
  }
  std::ignore = std::remove(db_name.c_str());
  tinylamb::RemoveLogAndSegments(log_name);
}

TEST_F(FullScanIteratorTest,
       ProjectedStoreBoundsPayloadAndKeepsSnapshotIdentity) {
  auto load = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, table,
      db_->CreateTable(
          load, Schema("Projected", {Column("k", ValueType::kInt64),
                                     Column("payload", ValueType::kVarChar),
                                     Column("d", ValueType::kDouble)})));
  for (int64_t i = 0; i < 9000; ++i) {
    ASSERT_SUCCESS(
        table
            .Insert(load.txn_, Row({i % 101 == 0 ? Value() : Value(i),
                                    i % 17 == 0 ? Value()
                                                : Value(std::to_string(i) +
                                                        std::string(512, 'x')),
                                    Value(static_cast<double>(i) / 2)}))
            .GetStatus());
  }
  ASSERT_SUCCESS(load.PreCommit());
  auto reader = db_->BeginReadOnlyContext();
  constexpr uint64_t budget = uint64_t{256} * 1024;
  EXPECT_EQ(BuildLSTableStore(reader.txn_, table, nullptr, budget), nullptr);
  EXPECT_FALSE(table.LSTableCapacityRejected(table.LayoutGeneration()));
  const std::vector<slot_t> numeric{2, 0};
  const auto projected =
      BuildLSTableStore(reader.txn_, table, &numeric, budget);
  ASSERT_NE(projected, nullptr);
  EXPECT_EQ(projected->total_rows, 9000U);
  EXPECT_TRUE(projected->HasColumn(0));
  EXPECT_FALSE(projected->HasColumn(1));
  EXPECT_TRUE(projected->HasColumn(2));
  EXPECT_EQ(table.GetLSTableStore(), nullptr);
  int64_t i = 0;
  for (const auto& block : projected->blocks) {
    EXPECT_EQ(block.columns.Stored().size(), 2U);
    EXPECT_EQ(block.columns.size(), 3U);
    for (uint32_t r = 0; r < block.row_count; ++r, ++i) {
      EXPECT_EQ(block.columns[0].IsNull(r), i % 101 == 0);
      if (i % 101 != 0) {
        EXPECT_EQ(block.columns[0].int_cells[r], i);
      }
      EXPECT_EQ(std::bit_cast<double>(block.columns[2].int_cells[r]),
                static_cast<double>(i) / 2);
    }
  }
  EXPECT_EQ(i, 9000);
  // Model the production capacity verdict without allocating four GiB in a
  // unit test. It is only a scheduling hint, never a visibility/row-count
  // proof.
  table.RejectLSTableCapacity(table.LayoutGeneration());
  EXPECT_EQ(GetOrBuildLSTableStore(reader.txn_, table, true), nullptr);
  EXPECT_EQ(GetOrBuildLSTableStore(reader.txn_, table, true, &numeric),
            projected);
  const std::vector<slot_t> text{1};
  const auto strings = GetOrBuildLSTableStore(reader.txn_, table, true, &text);
  ASSERT_NE(strings, nullptr);
  EXPECT_NE(strings, projected);
  EXPECT_EQ(table.GetProjectedLSTableStore(), strings);
  EXPECT_FALSE(strings->HasColumn(0));
  i = 0;
  for (const auto& block : strings->blocks) {
    for (uint32_t r = 0; r < block.row_count; ++r, ++i) {
      EXPECT_EQ(block.columns[1].IsNull(r), i % 17 == 0);
      if (i % 17 != 0) {
        EXPECT_EQ(block.columns[1].VarcharAt(r),
                  std::to_string(i) + std::string(512, 'x'));
      }
    }
  }
  const std::vector<slot_t> no_columns;
  const auto count = BuildLSTableStore(reader.txn_, table, &no_columns, 1);
  ASSERT_NE(count, nullptr);
  EXPECT_EQ(count->total_rows, 9000U);
  EXPECT_FALSE(count->HasColumn(0));
  EXPECT_FALSE(count->HasColumn(1));
  auto writer = db_->BeginContext();
  ASSERT_SUCCESS(
      table.Insert(writer.txn_, Row({Value(9000), Value("new"), Value(1.0)}))
          .GetStatus());
  ASSERT_SUCCESS(writer.PreCommit());
  EXPECT_FALSE(table.LSTableCapacityRejected(table.LayoutGeneration()));
  EXPECT_EQ(GetOrBuildLSTableStore(reader.txn_, table, true, &text), nullptr);
  size_t old_rows = 0;
  auto scan = table.BeginFullScan(reader.txn_);
  while (scan.IsValid()) {
    ++old_rows;
    ++scan;
  }
  EXPECT_EQ(old_rows, 9000U);
  ASSERT_SUCCESS(reader.PreCommit());
  auto fresh = db_->BeginReadOnlyContext();
  const auto full = GetOrBuildLSTableStore(fresh.txn_, table, true);
  ASSERT_NE(full, nullptr);
  EXPECT_EQ(full->total_rows, 9001U);
  EXPECT_TRUE(full->loaded_columns.empty());
  ASSERT_SUCCESS(fresh.PreCommit());
}

TEST_F(FullScanIteratorTest, LSTablePreservesTemporalTypesOnNullColumns) {
  const Schema schema("CivilCache", {Column("dt", ValueType::kDatetime),
                                     Column("tm", ValueType::kTime),
                                     Column("ts", ValueType::kTimestamp),
                                     Column("txt", ValueType::kVarChar)});
  {
    auto setup = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, "CivilCache"));
    ASSERT_SUCCESS(table
                       .Insert(setup.txn_, Row({Value(), Value(), Value(),
                                                Value("12:34:56")}))
                       .GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "CivilCache"));

  const auto store = BuildLSTableStore(reader.txn_, table);

  ASSERT_NE(store, nullptr);
  ASSERT_TRUE(store->lstable_schema);
  const auto& cached = *store->lstable_schema;
  ASSERT_EQ(cached.ColumnCount(), schema.ColumnCount() + 1);
  // TIME (like DATE) is stored in the 8-byte integer lane; TIMESTAMP,
  // DATETIME and STRING lanes keep their declared type even when all-NULL.
  const std::vector<ValueType> lanes = {ValueType::kDatetime, ValueType::kInt64,
                                        ValueType::kTimestamp,
                                        ValueType::kVarChar};
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    SCOPED_TRACE(i);
    const auto& column = cached.GetColumn(i + 1);
    EXPECT_EQ(column.Type(), lanes[i]);
    if (lanes[i] == schema.GetColumn(i).Type()) {
      EXPECT_EQ(column.RuntimeSqlTypeName(),
                schema.GetColumn(i).RuntimeSqlTypeName());
    }
  }
}

TEST_F(FullScanIteratorTest, StringDictionaryKeepsModestEstimatedSavings) {
  // Choose cardinality so encoded_bytes falls in (0.8 * source_bytes,
  // source_bytes) across STL string layouts (libc++ 24, libstdc++ 32, MSVC 48).
  constexpr auto cardinality =
      static_cast<int64_t>(48000 / (sizeof(std::string) + 16));
  constexpr int64_t rows = 3000;
  const auto text = [](int64_t i) {
    return std::string(12, 'x') + std::to_string(1000 + (i % cardinality));
  };
  {
    auto setup = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(setup, Schema("ModestStrings",
                                       {Column("s", ValueType::kVarChar)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, "ModestStrings"));
    for (int64_t i = 0; i < rows; ++i) {
      ASSERT_SUCCESS(
          table.Insert(setup.txn_, Row({Value(text(i))})).GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "ModestStrings"));
  const auto store = BuildLSTableStore(reader.txn_, table);
  ASSERT_NE(store, nullptr);
  const auto& dictionary = store->dictionaries[0];
  ASSERT_EQ(dictionary.StringEntryCount(), cardinality);
  const size_t encoded_bytes =
      dictionary.wide_codes.size() +
      (static_cast<size_t>(cardinality) * (sizeof(std::string) + 16));
  constexpr size_t source_bytes =
      static_cast<size_t>(rows) * (16 + sizeof(uint32_t));
  EXPECT_LT(encoded_bytes, source_bytes);
  EXPECT_GT(encoded_bytes, source_bytes - (source_bytes / 5));
  for (int64_t i = 0; i < rows; ++i) {
    const auto code = dictionary.DictionaryCodeAt(static_cast<size_t>(i));
    ASSERT_LT(code, dictionary.StringEntryCount());
    EXPECT_EQ(dictionary.StringEntryAt(code), text(i));
  }
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(FullScanIteratorTest, IntegerDictionaryCrossesFormerCardinalityLimit) {
  constexpr int64_t cardinality = (int64_t{1} << 20) + 17;
  constexpr int64_t rows = (cardinality * 9) / 4;
  constexpr int64_t kCommitBatch = 262144;
  {
    auto setup = db_->BeginContext();
    const Schema schema("LargeDictionary", {Column("k", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }
  Row insert_row({Value(int64_t{0})});
  for (int64_t base = 0; base < rows; base += kCommitBatch) {
    auto batch = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          db_->GetTable(batch, "LargeDictionary"));
    const int64_t end = std::min(rows, base + kCommitBatch);
    for (int64_t i = base; i < end; ++i) {
      insert_row[0].value.int_value = i % cardinality;
      ASSERT_SUCCESS(table.Insert(batch.txn_, insert_row).GetStatus());
    }
    if (end == rows) {
      ASSERT_SUCCESS(table.Insert(batch.txn_, Row({Value()})).GetStatus());
    }
    ASSERT_SUCCESS(batch.PreCommit());
  }
  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "LargeDictionary"));
  const auto store = BuildLSTableStore(reader.txn_, table);
  ASSERT_NE(store, nullptr);
  const auto& dictionary = store->dictionaries[0];
  ASSERT_EQ(dictionary.IntEntryCount(), static_cast<size_t>(cardinality));
  EXPECT_EQ(dictionary.packed_code_bits, 21);
  EXPECT_LT(dictionary.wide_codes.size() +
                (dictionary.int_entries.size() * sizeof(int64_t)),
            static_cast<size_t>(rows) * sizeof(int64_t) * 4 / 5);
  for (size_t row = 0; row < static_cast<size_t>(rows); row += 997) {
    const auto code = dictionary.DictionaryCodeAt(row);
    ASSERT_LT(code, dictionary.IntEntryCount());
    EXPECT_EQ(dictionary.IntEntryAt(code),
              static_cast<int64_t>(row) % cardinality);
  }
  EXPECT_EQ(dictionary.DictionaryCodeAt(static_cast<size_t>(rows)),
            cardinality);
  EXPECT_EQ(dictionary.DictionaryCodeAt(static_cast<size_t>(rows + 1)),
            UINT32_MAX);
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(FullScanIteratorTest,
       PerColumnCacheReusesSharedColumnsAcrossProjections) {
  constexpr int64_t kRows = 300;
  {
    auto setup = db_->BeginContext();
    Schema schema(
        "PerColReuse",
        {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
         Column("c", ValueType::kInt64), Column("d", ValueType::kVarChar)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(setup, "PerColReuse"));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(setup.txn_,
                     Row({Value(i + 1), Value((i * 3) + 7), Value(i ^ 0x55),
                          Value("s_" + std::to_string(i % 17))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "PerColReuse"));
  // Force the projected incremental builder path on this RowPage table.
  table.NoteLSTableCapacityRejected(table.LayoutGeneration());

  const std::vector<slot_t> p01 = {0, 1};
  const auto s01 = GetOrBuildLSTableStore(reader.txn_, table, true, &p01);
  ASSERT_NE(s01, nullptr);
  EXPECT_TRUE(s01->HasColumn(0));
  EXPECT_TRUE(s01->HasColumn(1));
  EXPECT_FALSE(s01->HasColumn(2));
  EXPECT_EQ(table.CachedColumnCountForTest(), 2U);
  ASSERT_EQ(s01->IntegerColumn(0).size(), static_cast<size_t>(kRows));
  EXPECT_EQ(s01->IntegerColumn(1)[42], (42 * 3) + 7);

  const std::vector<slot_t> p12 = {1, 2};
  const auto s12 = GetOrBuildLSTableStore(reader.txn_, table, true, &p12);
  ASSERT_NE(s12, nullptr);
  EXPECT_FALSE(s12->HasColumn(0));
  EXPECT_TRUE(s12->HasColumn(1));
  EXPECT_TRUE(s12->HasColumn(2));
  // Shared column 1 is reused from the cache; only column 2 was built.
  EXPECT_EQ(table.CachedColumnCountForTest(), 3U);
  EXPECT_EQ(s12->column_owners[1], s01->column_owners[1]);
  EXPECT_EQ(s12->IntegerColumn(2)[42], 42 ^ 0x55);

  const auto s01_again = GetOrBuildLSTableStore(reader.txn_, table, true, &p01);
  ASSERT_NE(s01_again, nullptr);
  EXPECT_EQ(s01_again, s01);
  EXPECT_EQ(table.CachedColumnCountForTest(), 3U);
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(FullScanIteratorTest,
       PerColumnCacheEvictsIdleLruColumnsAndSkipsPinnedColumns) {
  auto ctx = db_->BeginContext();
  ASSERT_SUCCESS(
      db_->CreateTable(ctx,
                       Schema("EvictTest", {Column("c0", ValueType::kInt64),
                                            Column("c1", ValueType::kInt64),
                                            Column("c2", ValueType::kInt64)}))
          .GetStatus());
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(ctx, "EvictTest"));
  const uint64_t gen = tbl.LayoutGeneration();

  auto make_entry = [&](slot_t col) {
    auto entry = std::make_shared<LSTableColumnCacheEntry>();
    entry->generation = gen;
    entry->col_index = col;
    entry->estimated_bytes = 1000;
    entry->type = ValueType::kInt64;
    entry->integer_column = {static_cast<int64_t>(col)};
    return entry;
  };
  auto e0 = make_entry(0);
  auto e1 = make_entry(1);
  auto e2 = make_entry(2);
  tbl.RefillCachedLSTableColumn(0, gen, 1000, e0);
  tbl.RefillCachedLSTableColumn(1, gen, 1000, e1);
  tbl.RefillCachedLSTableColumn(2, gen, 1000, e2);
  e0.reset();
  e1.reset();
  e2.reset();

  // Touch column 0 so LRU order from oldest to newest is: col 1, col 2, col 0.
  auto pinned_c1 = tbl.GetCachedLSTableColumn(1, gen);
  ASSERT_NE(pinned_c1, nullptr);
  // Make col 2 newer than col 1, and col 0 newest; col 1 stays pinned.
  EXPECT_NE(tbl.GetCachedLSTableColumn(2, gen), nullptr);
  EXPECT_NE(tbl.GetCachedLSTableColumn(0, gen), nullptr);
  // GetCachedLSTableColumn above returned temporary refs that were destroyed
  // immediately, while pinned_c1 keeps col 1 pinned. Reclaiming 1000 bytes
  // skips pinned col 1 and evicts the oldest idle column (col 2).
  (void)tbl.EvictIdleColumnarHeadroom(1000);
  EXPECT_EQ(tbl.CachedColumnCountForTest(), 2U);
  EXPECT_NE(tbl.GetCachedLSTableColumn(1, gen), nullptr);
  EXPECT_EQ(tbl.GetCachedLSTableColumn(2, gen), nullptr);
  EXPECT_NE(tbl.GetCachedLSTableColumn(0, gen), nullptr);

  // Unpin col 1; col 1 was touched above so col 0 is now older than col 1?
  // Touch col 0 again so col 1 is strictly oldest idle, then unpin col 1.
  EXPECT_NE(tbl.GetCachedLSTableColumn(0, gen), nullptr);
  pinned_c1.reset();
  (void)tbl.EvictIdleColumnarHeadroom(1000);
  EXPECT_EQ(tbl.CachedColumnCountForTest(), 1U);
  EXPECT_EQ(tbl.GetCachedLSTableColumn(1, gen), nullptr);
  EXPECT_NE(tbl.GetCachedLSTableColumn(0, gen), nullptr);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(
    FullScanIteratorTest,
    PerColumnCacheGlobalLruEvictsColdTableAndAllowsRebuildAndZeroDecodeHits) {
  auto make_schema = [](const std::string& name) {
    return Schema(
        name, {Column("c0", ValueType::kInt64), Column("c1", ValueType::kInt64),
               Column("c2", ValueType::kInt64)});
  };
  {
    auto setup = db_->BeginContext();
    for (const char* tname : {"ColdLruTbl", "HotLruTbl"}) {
      ASSERT_SUCCESS(db_->CreateTable(setup, make_schema(tname)).GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(setup, tname));
      for (int64_t i = 0; i < 200; ++i) {
        ASSERT_SUCCESS(tbl.Insert(setup.txn_, Row({Value(i + 1), Value(i * 2),
                                                   Value(i * 3)}))
                           .GetStatus());
      }
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  {
    auto ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "ColdLruTbl"));
    ASSERT_SUCCESS(db_->CompactTableToTlcs(ctx, "HotLruTbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, cold, db_->GetTable(reader, "ColdLruTbl"));
  ASSIGN_OR_ASSERT_FAIL(Table, hot, db_->GetTable(reader, "HotLruTbl"));
  const uint64_t cold_gen = cold.LayoutGeneration();
  const uint64_t hot_gen = hot.LayoutGeneration();

  // Evict resident stores (both on TableIncarnation and TlcsFile) so both
  // tables exercise the lazy per-column cache + valid_tlcs path.
  ASSERT_NE(cold.GetBackingTlcsStore(), nullptr);
  ASSERT_NE(hot.GetBackingTlcsStore(), nullptr);
  cold.SetLSTableStore(nullptr);
  hot.SetLSTableStore(nullptr);
  (void)cold.GetBackingTlcsStore()->EvictDecodedCacheForTest(size_t{1} << 40);
  (void)hot.GetBackingTlcsStore()->EvictDecodedCacheForTest(size_t{1} << 40);

  // Evicting ResidentStore must not make a small TLCS table get blacklisted
  // when requested with projection == nullptr.
  {
    const auto cold_full =
        GetOrBuildLSTableStore(reader.txn_, cold, true, nullptr);
    ASSERT_NE(cold_full, nullptr);
    EXPECT_FALSE(cold.LSTableCapacityRejected(cold_gen));
  }

  // Clear ColdLruTbl's full view & cached columns, then populate {0, 1} and {2}
  // in separate scopes so assembling {1, 2} hits cached columns under
  // allow_lazy_build=false with zero TLCS decodes.
  (void)cold.EvictIdleColumnarHeadroom(size_t{1} << 40);
  const std::vector<slot_t> p01 = {0, 1};
  const std::vector<slot_t> p2 = {2};
  const std::vector<slot_t> p12 = {1, 2};
  {
    auto s01 = GetOrBuildLSTableStore(reader.txn_, cold, true, &p01);
    ASSERT_NE(s01, nullptr);
  }
  {
    auto s2 = GetOrBuildLSTableStore(reader.txn_, cold, true, &p2);
    ASSERT_NE(s2, nullptr);
  }
  TlcsFile::ResetDecodeCallsForTest();
  {
    const auto s12 = GetOrBuildLSTableStore(reader.txn_, cold, false, &p12);
    ASSERT_NE(s12, nullptr);
    EXPECT_FALSE(s12->HasColumn(0));
    EXPECT_TRUE(s12->HasColumn(1));
    EXPECT_TRUE(s12->HasColumn(2));
    EXPECT_EQ(TlcsFile::DecodeCallsForTest(), 0U);
  }

  // Drop ColdLruTbl's cached columns, keep only column 0 per table, and
  // populate HotLruTbl after ColdLruTbl so HotLruTbl has newer global recency.
  // Keep charge additions inside inner scopes so no local shared_ptr keeps
  // memory_charge alive across reclaim.
  (void)cold.EvictIdleColumnarHeadroom(size_t{1} << 40);
  (void)hot.EvictIdleColumnarHeadroom(size_t{1} << 40);
  const std::vector<slot_t> p0 = {0};
  const size_t charge_bytes = size_t{2} << 20;
  {
    auto cold_s0 = GetOrBuildLSTableStore(reader.txn_, cold, true, &p0);
    ASSERT_NE(cold_s0, nullptr);
    ASSERT_FALSE(cold_s0->column_owners.empty());
    ASSERT_NE(cold_s0->column_owners[0], nullptr);
    ASSERT_NE(cold_s0->column_owners[0]->memory_charge, nullptr);
    ASSERT_TRUE(cold_s0->column_owners[0]->memory_charge->TryAdd(charge_bytes));
  }
  {
    auto hot_s0 = GetOrBuildLSTableStore(reader.txn_, hot, true, &p0);
    ASSERT_NE(hot_s0, nullptr);
    ASSERT_FALSE(hot_s0->column_owners.empty());
    ASSERT_NE(hot_s0->column_owners[0], nullptr);
    ASSERT_NE(hot_s0->column_owners[0]->memory_charge, nullptr);
    ASSERT_TRUE(hot_s0->column_owners[0]->memory_charge->TryAdd(charge_bytes));
  }

  // Touch HotLruTbl after ColdLruTbl so ColdLruTbl is strictly older globally.
  EXPECT_NE(cold.GetCachedLSTableColumn(0, cold_gen), nullptr);
  EXPECT_NE(hot.GetCachedLSTableColumn(0, hot_gen), nullptr);

  auto& budget = ProcessMemoryBudget::Global();
  struct
      RestoreColumnarLimit {  // NOLINT(cppcoreguidelines-special-member-functions):
                              // scope-owned cleanup.
    size_t saved = ProcessMemoryBudget::Global().ColumnarPoolLimit();
    ~RestoreColumnarLimit() {
      ProcessMemoryBudget::Global().SetColumnarPoolLimitForTest(saved);
    }
  } restore_limit;
  const size_t current_used = budget.ColumnarUsed();
  budget.SetColumnarPoolLimitForTest(current_used + (size_t{512} << 10));

  // Reserving 1 MiB must trigger global reclaim and evict ColdLruTbl first
  // while leaving HotLruTbl cached.
  ASSERT_TRUE(
      budget.TryReserveWithReclaim(MemoryPoolKind::kColumnar, size_t{1} << 20));
  budget.Release(MemoryPoolKind::kColumnar, size_t{1} << 20);
  EXPECT_EQ(cold.CachedColumnCountForTest(), 0U);
  EXPECT_EQ(hot.CachedColumnCountForTest(), 1U);
  EXPECT_EQ(cold.GetCachedLSTableColumn(0, cold_gen), nullptr);
  EXPECT_NE(hot.GetCachedLSTableColumn(0, hot_gen), nullptr);
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(FullScanIteratorTest,
       MultiPageFullScanReleasesPageLatchBeforeNextGetPage) {
  constexpr int64_t kRows = 100;
  const std::string payload(2048, 'x');
  {
    auto setup = db_->BeginContext();
    const Schema schema(
        "MultiPageLatchOrder",
        {Column("id", ValueType::kInt64), Column("pad", ValueType::kVarChar)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          db_->GetTable(setup, "MultiPageLatchOrder"));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          table.Insert(setup.txn_, Row({Value(i), Value(std::string(payload))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table,
                        db_->GetTable(reader, "MultiPageLatchOrder"));
  int64_t seen = 0;
  for (auto it = table.BeginFullScan(reader.txn_); it.IsValid(); ++it) {
    ++seen;
  }
  ASSERT_SUCCESS(reader.PreCommit());

  EXPECT_EQ(seen, kRows);
}

TEST_F(FullScanIteratorTest,
       ExtraRuntimeFiltersAndCompactedSingleByteVarcharBatchScan) {
  {
    auto setup = db_->BeginContext();
    const Schema schema(
        "ScanExtraRf",
        {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
         Column("k3", ValueType::kInt64), Column("tag", ValueType::kVarChar)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, "ScanExtraRf"));
    const std::array<const char*, 4> tags = {"a", "b", "c", "d"};
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_SUCCESS(table
                         .Insert(setup.txn_,
                                 Row({Value(i), Value(i % 8), Value(i * 10),
                                      Value(tags[static_cast<size_t>(i % 4)])}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  const std::vector<int64_t> dense_keys = {1, 3, 5, 7, 15, 25};
  std::vector<std::unique_ptr<RuntimeFilter>> dense_parts;
  dense_parts.push_back(
      std::make_unique<ExactSetRuntimeFilter>(dense_keys, true));
  RuntimeFilterGroup rf_dense(std::move(dense_parts), &dense_keys);

  const std::vector<int64_t> extra1_keys = {1, 5, 7};
  std::vector<std::unique_ptr<RuntimeFilter>> extra1_parts;
  extra1_parts.push_back(
      std::make_unique<ExactSetRuntimeFilter>(extra1_keys, true));
  RuntimeFilterGroup rf_extra1(std::move(extra1_parts), &extra1_keys);

  std::vector<std::unique_ptr<RuntimeFilter>> extra2_parts;
  extra2_parts.push_back(std::make_unique<ExactSetRuntimeFilter>(
      std::vector<int64_t>{10, 50}, true));
  RuntimeFilterGroup rf_extra2(std::move(extra2_parts), nullptr);

  // Exercise uncompacted RowPage batch path with primary + multiple extra RFs.
  {
    auto ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ro, "ScanExtraRf"));
    TableScanOptions opt;
    opt.projection = std::vector<slot_t>{0, 1, 2};
    Iterator it = table.BeginFullScan(ro.txn_, opt);
    it.SetRuntimeFilter(&rf_dense, 0, ValueType::kInt64);
    it.AddExtraRuntimeFilter(&rf_extra1, 1, ValueType::kInt64);
    it.AddExtraRuntimeFilter(&rf_extra2, 2, ValueType::kInt64);

    TypedCellBatch batch;
    batch.Configure(3,
                    {ValueType::kInt64, ValueType::kInt64, ValueType::kInt64},
                    {false, false, false});
    const size_t n = it.DecodeNextTypedBatch(&batch, 64);
    EXPECT_EQ(n, 2U);
    EXPECT_EQ(batch.cells[0], 1);
    EXPECT_EQ(batch.cells[3], 5);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Compact to TLCS and exercise single-byte varchar batch + capture_positions.
  {
    auto comp = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(comp, "ScanExtraRf"));
    ASSERT_SUCCESS(comp.PreCommit());
  }

  {
    auto ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ro, "ScanExtraRf"));
    TableScanOptions opt;
    opt.projection = std::vector<slot_t>{0, 3};
    Iterator it = table.BeginFullScan(ro.txn_, opt);
    it.SetRuntimeFilter(&rf_dense, 0, ValueType::kInt64);
    it.AddExtraRuntimeFilter(&rf_extra1, 1, ValueType::kInt64);

    TypedCellBatch batch;
    batch.Configure(2, {ValueType::kInt64, ValueType::kVarChar},
                    {false, false});
    size_t total = 0;
    while (const size_t got = it.DecodeNextTypedBatch(&batch, 16)) {
      total += got;
    }
    EXPECT_EQ(total, 5U);

    Iterator pos_it = table.BeginFullScan(ro.txn_, opt);
    TypedCellBatch pos_batch;
    pos_batch.Configure(2, {ValueType::kInt64, ValueType::kVarChar},
                        {false, false});
    pos_batch.capture_positions = true;
    EXPECT_EQ(pos_it.DecodeNextTypedBatch(&pos_batch, 8), 8U);
    EXPECT_EQ(pos_batch.positions.size(), 8U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(FullScanIteratorStandaloneTest,
     StatementTimeoutAndPeekWithVariableSkipAndNullFallback) {
  const std::string prefix = "fsi_timeout_peek_" + RandomString();
  Schema schema("peek_tbl", {Column("tag", ValueType::kVarChar),
                             Column("k", ValueType::kInt64),
                             Column("val", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "peek_tbl"));
    const Row null_prefix{Value(), Value(int64_t{5}), Value("first")};
    ASSERT_TRUE(tbl.Insert(ctx.txn_, null_prefix).HasValue());
    for (int64_t i = 1; i <= 320; ++i) {
      const Row row{Value("tag_" + std::to_string(i % 10)), Value(i),
                    Value("payload_" + std::to_string(i))};
      ASSERT_TRUE(tbl.Insert(ctx.txn_, row).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "peek_tbl"));
    const std::vector<int64_t> rf_keys = {5, 100, 250};
    std::vector<std::unique_ptr<RuntimeFilter>> parts;
    parts.push_back(std::make_unique<ExactSetRuntimeFilter>(rf_keys, true));
    RuntimeFilterGroup rf_group(std::move(parts), &rf_keys);

    size_t matched = 0;
    {
      Iterator it = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
      it.SetRuntimeFilter(&rf_group, 1, ValueType::kInt64);
      while (it.IsValid()) {
        ++matched;
        ++it;
      }
      ASSERT_SUCCESS(it.GetStatus());
    }
    EXPECT_EQ(matched, 4U);

    // Expired statement timeout cancels operator++ after 256 steps and also
    // stops DecodeNextTypedBatch cleanly.
    ro.txn_.SetStatementTimeout(std::chrono::milliseconds(1));
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    {
      Iterator it = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
      while (it.IsValid()) {
        ++it;
      }
      EXPECT_EQ(it.GetStatus().GetCode(), StatusCode::kQueryCanceled);
    }
    {
      Iterator it = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
      TypedCellBatch batch;
      batch.Configure(
          3, {ValueType::kVarChar, ValueType::kInt64, ValueType::kVarChar},
          {false, false, false});
      while (it.DecodeNextTypedBatch(&batch, 32) > 0) {
      }
      EXPECT_EQ(it.GetStatus().GetCode(), StatusCode::kQueryCanceled);
    }
    ASSERT_SUCCESS(ro.Abort());
  }

  db->DeleteAll();
}

TEST_F(FullScanIteratorTest,
       AllFixedNonNullRuntimeFiltersSingleByteVarcharAndMixedStubTail) {
  const std::string prefix = "fsi_extra_cov-" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();

  // 1) All-fixed NOT NULL RowPage scan with dense primary RF + dense/hash
  // extra RFs.
  Schema fixed_schema(
      "FixedRfTbl",
      {Column("k1", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("k2", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("k3", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, fixed_schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "FixedRfTbl"));
    for (int64_t i = 0; i < 40; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 10), Value(i % 5)}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();
  db = Database::Create(prefix).MoveValue();
  {
    const std::vector<int64_t> k1_keys = {0, 1, 5, 10, 15, 25, 35};
    std::vector<std::unique_ptr<RuntimeFilter>> p1;
    p1.push_back(std::make_unique<ExactSetRuntimeFilter>(k1_keys, true));
    RuntimeFilterGroup rf1(std::move(p1), &k1_keys);

    const std::vector<int64_t> k2_keys = {1, 5};
    std::vector<std::unique_ptr<RuntimeFilter>> p2;
    p2.push_back(std::make_unique<ExactSetRuntimeFilter>(k2_keys, true));
    RuntimeFilterGroup rf2(std::move(p2), &k2_keys);

    std::vector<std::unique_ptr<RuntimeFilter>> p3;
    p3.push_back(
        std::make_unique<ExactSetRuntimeFilter>(std::vector<int64_t>{0}, true));
    RuntimeFilterGroup rf3(std::move(p3), nullptr);

    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "FixedRfTbl"));
    Iterator it = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
    it.SetRuntimeFilter(&rf1, 0, ValueType::kInt64);
    it.AddExtraRuntimeFilter(&rf2, 1, ValueType::kInt64);
    it.AddExtraRuntimeFilter(&rf3, 2, ValueType::kInt64);

    TypedCellBatch batch;
    batch.Configure(3,
                    {ValueType::kInt64, ValueType::kInt64, ValueType::kInt64},
                    {false, false, false});
    EXPECT_EQ(it.DecodeNextTypedBatch(&batch, 32), 4U);
    ASSERT_SUCCESS(ro.Abort());
  }

  // 2) Distinct 1-byte VARCHAR strings compacted to TLCS without
  // compression (non-dict single-byte fast path) + trailing RowPage after
  // compaction. STRING values must be valid UTF-8, so the bytes stay ASCII.
  Schema sb_schema("SingleByteTbl", {Column("id", ValueType::kInt64),
                                     Column("ch", ValueType::kVarChar)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, sb_schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "SingleByteTbl"));
    for (int64_t i = 0; i < 270; ++i) {
      uint64_t h = static_cast<uint64_t>(i + 1) * 0x9e3779b97f4a7c15ULL;
      h ^= (h >> 30);
      std::string one(1, static_cast<char>(1 + (h % 127)));
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i), Value(std::move(one))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    ScopedEnvVar no_comp("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "SingleByteTbl"));
    ASSERT_SUCCESS(comp.PreCommit());
  }
  {
    TransactionContext tail = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(tail, "SingleByteTbl"));
    for (int64_t i = 270; i < 275; ++i) {
      ASSERT_TRUE(
          tbl.Insert(tail.txn_, Row({Value(i), Value("z")})).HasValue());
    }
    ASSERT_SUCCESS(tail.PreCommit());
  }
  {
    const std::vector<int64_t> sel = {1, 50, 260, 272};
    std::vector<std::unique_ptr<RuntimeFilter>> p_sel;
    p_sel.push_back(std::make_unique<ExactSetRuntimeFilter>(sel, true));
    RuntimeFilterGroup rf_sel(std::move(p_sel), &sel);

    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "SingleByteTbl"));
    Iterator it = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
    it.SetRuntimeFilter(&rf_sel, 0, ValueType::kInt64);
    TypedCellBatch batch;
    batch.Configure(2, {ValueType::kInt64, ValueType::kVarChar},
                    {false, false});
    size_t got_total = 0;
    while (const size_t n = it.DecodeNextTypedBatch(&batch, 16)) {
      got_total += n;
    }
    EXPECT_EQ(got_total, 4U);

    // Row-by-row scan over mixed stub + heap table with peek_compares and
    // primary + extra runtime filters to exercise StubRowMatches and
    // EnsureStubRowMaterialized.
    const std::vector<IntegerPeekCompare> peeks{
        {0, BinaryOperation::kGreaterThanEquals, 0}};
    TableScanOptions row_opts;
    row_opts.peek_compares = &peeks;
    Iterator row_it = tbl.BeginFullScan(ro.txn_, row_opts);
    row_it.SetRuntimeFilter(&rf_sel, 0, ValueType::kInt64);
    row_it.AddExtraRuntimeFilter(&rf_sel, 0, ValueType::kInt64);
    size_t row_count = 0;
    while (row_it.IsValid()) {
      const Row& r = *row_it;
      EXPECT_FALSE(r[0].IsNull());
      ++row_count;
      ++row_it;
    }
    EXPECT_EQ(row_count, 4U);

    // Also test FullScanIterator::operator-- on mixed stub + heap table.
    Iterator bwd = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
    ASSERT_TRUE(bwd.IsValid());
    ++bwd;
    ASSERT_TRUE(bwd.IsValid());
    --bwd;
    EXPECT_FALSE(bwd.IsValid());
    EXPECT_EQ(bwd.GetStatus().GetCode(), StatusCode::kInvalidArgument);
    ASSERT_SUCCESS(ro.Abort());
  }

  db->DeleteAll();
}

TEST(FullScanIteratorStubReseekTest,
     ReseekInvalidatesSparseVarcharAndTracksStubRejections) {
  const std::string prefix = "stub_reseek_test-" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema("StubReseekTbl",
                      {Column("id", ValueType::kInt64),
                       Column("payload", ValueType::kVarChar)});
  constexpr int64_t kRows = 64;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "StubReseekTbl"));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_,
                             Row({Value(i), Value("val_" + std::to_string(i))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    ScopedEnvVar no_comp("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "StubReseekTbl"));
    ASSERT_SUCCESS(comp.PreCommit());
  }

  ScopedEnvVar force_paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  const std::vector<int64_t> first_keys = {1};
  std::vector<std::unique_ptr<RuntimeFilter>> p1;
  p1.push_back(std::make_unique<ExactSetRuntimeFilter>(first_keys, true));
  RuntimeFilterGroup rf1(std::move(p1), &first_keys);

  const std::vector<int64_t> second_keys = {5};
  std::vector<std::unique_ptr<RuntimeFilter>> p2;
  p2.push_back(std::make_unique<ExactSetRuntimeFilter>(second_keys, true));
  RuntimeFilterGroup rf2(std::move(p2), &second_keys);

  StringRuntimeFilterBuilder vbuilder;
  vbuilder.Observe("val_50");
  const std::shared_ptr<const RuntimeFilterGroup> vrf = vbuilder.Build();

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "StubReseekTbl"));
  Iterator it = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
  it.SetRuntimeFilter(&rf1, 0, ValueType::kInt64);
  ASSERT_TRUE(it.IsValid());
  const std::string first_payload((*it)[1].value.varchar_value);
  it.SetRuntimeFilter(&rf2, 0, ValueType::kInt64);
  ASSERT_TRUE(it.IsValid());
  const int64_t second_id = (*it)[0].AsInt64();
  const std::string second_payload((*it)[1].value.varchar_value);
  while (it.IsValid()) {
    ++it;
  }

  // Drain a fresh scan with rf1 to verify every non-matching row is counted.
  Iterator drain_it = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
  const std::vector<int64_t> drain_keys = {1};
  std::vector<std::unique_ptr<RuntimeFilter>> pd;
  pd.push_back(std::make_unique<ExactSetRuntimeFilter>(drain_keys, true));
  RuntimeFilterGroup rf_drain(std::move(pd), &drain_keys);
  drain_it.SetRuntimeFilter(&rf_drain, 0, ValueType::kInt64);
  size_t drain_matches = 0;
  while (drain_it.IsValid()) {
    ++drain_matches;
    ++drain_it;
  }
  const uint64_t rf1_rejected = rf_drain.RejectedRows();

  Iterator mid_it = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
  for (int i = 0; i < 40 && mid_it.IsValid(); ++i) {
    ++mid_it;
  }
  ASSERT_TRUE(mid_it.IsValid());
  mid_it.AddVarcharRuntimeFilter(vrf.get(), 1);
  ASSERT_TRUE(mid_it.IsValid());
  const int64_t mid_id = (*mid_it)[0].AsInt64();
  const uint64_t mid_rejected = vrf->RejectedRows();
  ASSERT_SUCCESS(ro.Abort());

  EXPECT_EQ(drain_matches, 1U);
  EXPECT_EQ(first_payload, "val_1");
  EXPECT_EQ(rf1_rejected, static_cast<uint64_t>(kRows - 1));
  EXPECT_EQ(second_id, 5);
  EXPECT_EQ(second_payload, "val_5");
  EXPECT_EQ(mid_id, 50);
  EXPECT_LE(mid_rejected, static_cast<uint64_t>(kRows - 40 - 1));

  db->DeleteAll();
}

TEST(FullScanIteratorStubReseekTest,
     ClearingOrRejectingRuntimeFilterReseeksStubBlock) {
  const std::string prefix = "stub_clear_rf_test-" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema("StubClearRfTbl",
                      {Column("id", ValueType::kInt64),
                       Column("payload", ValueType::kVarChar)});
  constexpr int64_t kRows = 16;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "StubClearRfTbl"));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_,
                             Row({Value(i), Value("val_" + std::to_string(i))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    ScopedEnvVar no_comp("TINYLAMB_DISABLE_TLCS_COMPRESSION", "1");
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "StubClearRfTbl"));
    ASSERT_SUCCESS(comp.PreCommit());
  }

  const std::vector<int64_t> filter_keys = {2};
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(std::make_unique<ExactSetRuntimeFilter>(filter_keys, true));
  RuntimeFilterGroup rf(std::move(parts), &filter_keys);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "StubClearRfTbl"));

  std::vector<int64_t> after_clear_ids;
  {
    Iterator it = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
    it.SetRuntimeFilter(&rf, 0, ValueType::kInt64);
    ASSERT_TRUE(it.IsValid());
    ASSERT_EQ((*it)[0].AsInt64(), 2);
    it.SetRuntimeFilter(nullptr, 0, ValueType::kInt64);
    while (it.IsValid()) {
      after_clear_ids.push_back((*it)[0].AsInt64());
      ++it;
    }
  }

  std::vector<int64_t> after_reject_ids;
  {
    Iterator it = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
    it.SetRuntimeFilter(&rf, 0, ValueType::kInt64);
    ASSERT_TRUE(it.IsValid());
    ASSERT_EQ((*it)[0].AsInt64(), 2);
    it.SetRuntimeFilter(&rf, 0, ValueType::kDate);
    while (it.IsValid()) {
      after_reject_ids.push_back((*it)[0].AsInt64());
      ++it;
    }
  }
  ASSERT_SUCCESS(ro.Abort());

  std::vector<int64_t> expected;
  for (int64_t i = 2; i < kRows; ++i) {
    expected.push_back(i);
  }
  EXPECT_EQ(after_clear_ids, expected);
  EXPECT_EQ(after_reject_ids, expected);

  db->DeleteAll();
}

TEST(FullScanIteratorTypedBatchTest, DecodesBytesColumnAndClearsRejectedPlan) {
  const std::string prefix = "typed_bytes_test-" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema bytes_schema("BytesTbl", {Column("id", ValueType::kInt64),
                                         Column("raw", ValueType::kBytes)});
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(1);
  const Schema ci_schema("CiTbl", {Column("id", ValueType::kInt64), ci_col});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, bytes_schema).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(ctx, ci_schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, btbl, db->GetTable(ctx, "BytesTbl"));
    ASSERT_TRUE(
        btbl.Insert(ctx.txn_, Row({Value(1), Value::Bytes("abc")})).HasValue());
    ASSERT_TRUE(btbl.Insert(ctx.txn_, Row({Value(2), Value()})).HasValue());
    ASSERT_TRUE(
        btbl.Insert(
                ctx.txn_,
                Row({Value(3), Value::Bytes(std::string_view("\x00\xff", 2))}))
            .HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, ctbl, db->GetTable(ctx, "CiTbl"));
    ASSERT_TRUE(
        ctbl.Insert(ctx.txn_, Row({Value(1), Value("hello")})).HasValue());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, btbl, db->GetTable(ro, "BytesTbl"));
  Iterator bit = btbl.BeginFullScan(ro.txn_, TableScanOptions{});
  TypedCellBatch bbatch;
  const size_t got_bytes = bit.DecodeNextTypedBatch(&bbatch, 16);

  ASSIGN_OR_ASSERT_FAIL(Table, ctbl, db->GetTable(ro, "CiTbl"));
  Iterator cit = ctbl.BeginFullScan(ro.txn_, TableScanOptions{});
  TypedCellBatch cbatch;
  const size_t ci_first = cit.DecodeNextTypedBatch(&cbatch, 16);
  const size_t ci_second = cit.DecodeNextTypedBatch(&cbatch, 16);
  ASSERT_SUCCESS(ro.Abort());

  EXPECT_EQ(got_bytes, 3U);
  EXPECT_EQ(bbatch.Varchar(0, 0), "abc");
  EXPECT_EQ(bbatch.nulls[(1 * bbatch.stride) + 1], 1U);
  EXPECT_EQ(bbatch.Varchar(2, 0), std::string_view("\x00\xff", 2));
  EXPECT_EQ(ci_first, 0U);
  EXPECT_EQ(ci_second, 0U);

  db->DeleteAll();
}

TEST(FullScanIteratorTypedBatchTest,
     ReleasesPageLatchBeforeReturningForIndexReadGuardOrder) {
  const std::string prefix = "scan_index_lock_order-" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema("LockOrderTbl", {Column("id", ValueType::kInt64),
                                       Column("val", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "LockOrderTbl",
        IndexSchema("idx_val", {1}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "LockOrderTbl"));
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 10)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "LockOrderTbl"));
  ASSERT_EQ(tbl.IndexCount(), 1U);
  const page_id_t index_root = tbl.GetIndex(0).Root();
  Iterator scan = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
  ASSERT_TRUE(scan.IsValid());

  auto guard = ro.txn_.AcquireIndexReadGuard(index_root);
  ASSERT_TRUE(guard.HoldsLock());
  size_t rows = 1;
  while (true) {
    ++scan;
    if (!scan.IsValid()) {
      break;
    }
    ++rows;
  }
  guard = TransactionManager::IndexReadGuard{};

  Iterator typed = tbl.BeginFullScan(ro.txn_, TableScanOptions{});
  TypedCellBatch batch;
  ASSERT_EQ(typed.DecodeNextTypedBatch(&batch, 4), 4U);
  auto typed_guard = ro.txn_.AcquireIndexReadGuard(index_root);
  ASSERT_TRUE(typed_guard.HoldsLock());
  size_t typed_rows = 4;
  while (size_t n = typed.DecodeNextTypedBatch(&batch, 4)) {
    typed_rows += n;
  }
  typed_guard = TransactionManager::IndexReadGuard{};
  ASSERT_SUCCESS(ro.Abort());

  EXPECT_EQ(rows, 16U);
  EXPECT_EQ(typed_rows, 16U);

  db->DeleteAll();
}

TEST_F(FullScanIteratorTest, TypedSelectionKeepsIndependentPeeksOnDecline) {
  ASSERT_NO_FATAL_FAILURE(InsertSelectionRows());
  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "SampleTable"));
  const auto store = BuildLSTableStore(reader.txn_, table);
  ASSERT_NE(store, nullptr);
  const std::vector<IntegerPeekCompare> peeks{
      {0, BinaryOperation::kLessThan, 3}};
  const auto other = peeks;
  TableScanOptions opts;
  opts.projection = std::vector<slot_t>{0};
  opts.peek_compares = &peeks;
  for (const auto& [covered, available] :
       {std::pair{&other, 1U}, std::pair{&peeks, 0U}, std::pair{&peeks, 1U}}) {
    auto scan = table.BeginFullScan(reader.txn_, opts);
    std::vector<uint32_t> rows;
    const slot_t columns[] = {0};
    bool called = false;
    const LSTableColumnBlock* scratch[std::size(columns)];
    TypedColumnSelection selection{
        .columns = columns,
        .scratch = std::span(scratch).first(available),
        .rows = &rows,
        .select = [&](std::span<const LSTableColumnBlock* const>, uint32_t,
                      size_t&, std::vector<uint32_t>*) -> StatusOr<bool> {
          called = true;
          return false;
        },
        .covered_peeks = covered};
    TypedCellBatch batch;
    batch.selection = &selection;

    ASSERT_EQ(scan.DecodeNextTypedBatch(&batch, 8), 3U);
    EXPECT_EQ(called, covered == &peeks && available > 0);
    EXPECT_FALSE(selection.applied);
    for (size_t i = 0; i < 3; ++i)
      EXPECT_EQ(batch.cells[i * batch.stride], static_cast<int64_t>(i));
    EXPECT_FALSE(scan.IsValid());
    EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
  }
}

TEST_F(FullScanIteratorTest, TypedSelectionStopsBeforeUnfilteredRows) {
  ASSERT_NO_FATAL_FAILURE(InsertSelectionRows());
  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "SampleTable"));
  const auto store = BuildLSTableStore(reader.txn_, table);
  ASSERT_NE(store, nullptr);
  ASSERT_EQ(store->blocks.size(), 1U);
  const auto& block = store->blocks.front();
  auto scan = table.BeginFullScan(reader.txn_, std::vector<slot_t>{0, 2});
  std::vector<uint32_t> rows, starts;
  const slot_t columns[] = {2, 0};
  const LSTableColumnBlock* scratch[std::size(columns)];
  TypedColumnSelection selection{
      .columns = columns,
      .scratch = scratch,
      .rows = &rows,
      .select = [&](std::span<const LSTableColumnBlock* const> keys,
                    uint32_t start, size_t& take,
                    std::vector<uint32_t>* out) -> StatusOr<bool> {
        EXPECT_EQ(keys.size(), 2U);
        EXPECT_EQ(keys.front()->type, ValueType::kDouble);
        EXPECT_EQ(keys.back()->type, ValueType::kInt64);
        starts.push_back(start);
        take = 2;
        out->push_back(1);
        return start < 4;
      }};
  TypedCellBatch batch;
  batch.capture_positions = true;
  batch.selection = &selection;

  ASSERT_EQ(scan.DecodeNextTypedBatch(&batch, 6), 2U);
  EXPECT_TRUE(selection.applied);
  EXPECT_EQ(starts, (std::vector<uint32_t>{0, 2, 4}));
  ASSERT_EQ(batch.positions.size(), 2U);
  for (uint32_t i = 0; i < 2; ++i) {
    const uint32_t r = 2 * i + 1;
    EXPECT_EQ(batch.cells[i * batch.stride], r);
    EXPECT_EQ(batch.positions[i], RowPosition(block.page_id, block.SlotAt(r)));
  }

  ASSERT_EQ(scan.DecodeNextTypedBatch(&batch, 6), 4U);
  EXPECT_FALSE(selection.applied);
  EXPECT_EQ(starts, (std::vector<uint32_t>{0, 2, 4, 4}));
  for (uint32_t i = 0; i < 4; ++i)
    EXPECT_EQ(batch.cells[i * batch.stride], 4 + i);
  EXPECT_FALSE(scan.IsValid());
  EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
}

TEST_F(FullScanIteratorTest,
       TypedSelectionRejectsInvalidSlicesAndPropagatesStatus) {
  ASSERT_NO_FATAL_FAILURE(InsertSelectionRows());
  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "SampleTable"));
  const auto store = BuildLSTableStore(reader.txn_, table);
  ASSERT_NE(store, nullptr);

  auto check = [&](size_t consumed, std::vector<uint32_t> offsets,
                   Status status = Status::kSuccess) {
    auto scan = table.BeginFullScan(reader.txn_, std::vector<slot_t>{0});
    std::vector<uint32_t> rows;
    const slot_t columns[] = {0};
    const LSTableColumnBlock* scratch[std::size(columns)];
    TypedColumnSelection selection{
        .columns = columns,
        .scratch = scratch,
        .rows = &rows,
        .select = [&](std::span<const LSTableColumnBlock* const>, uint32_t,
                      size_t& take,
                      std::vector<uint32_t>* out) -> StatusOr<bool> {
          if (!status.ok()) return status;
          take = consumed;
          *out = offsets;
          return true;
        }};
    TypedCellBatch batch;
    batch.selection = &selection;

    EXPECT_EQ(scan.DecodeNextTypedBatch(&batch, 4), 0U);
    EXPECT_EQ(batch.rows, 0U);
    EXPECT_FALSE(scan.IsValid());
    EXPECT_EQ(scan.GetStatus(),
              status.ok() ? Status::kInvalidArgument : status);
    if (!status.ok()) {
      EXPECT_EQ(scan.GetStatus().GetMessage(), status.GetMessage());
    }
  };

  check(0, {});
  check(5, {});
  check(2, {2});
  check(3, {1, 1});
  check(3, {2, 0});
  check(4, {}, StatusError(StatusCode::kCorrupt, "selection failed"));
}

TEST_F(FullScanIteratorTest, LSTableTypedBatchPollsStatementTimeout) {
  {
    auto setup = db_->BeginContext();
    const Schema schema("TimeoutLSTable", {Column("v", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, "TimeoutLSTable"));
    for (int64_t i = 0; i < 600; ++i) {
      ASSERT_SUCCESS(table.Insert(setup.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "TimeoutLSTable"));
  ASSERT_NE(BuildLSTableStore(reader.txn_, table), nullptr);

  Iterator iter = table.BeginFullScan(reader.txn_, TableScanOptions{});
  const Transaction::ScopedThreadStatementDeadline expired(-1);
  TypedCellBatch batch;
  const size_t n = iter.DecodeNextTypedBatch(&batch, 128);

  EXPECT_EQ(n, 0U);
  EXPECT_EQ(iter.GetStatus(), StatusCode::kQueryCanceled);
  ASSERT_SUCCESS(reader.Abort());
}

TEST_F(FullScanIteratorTest,
       EqualityComparesVarcharAndCompositeRuntimeFilters) {
  {
    auto setup = db_->BeginContext();
    const Schema schema("EqFilterTbl", {Column("id", ValueType::kInt64),
                                        Column("s", ValueType::kVarChar)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, "EqFilterTbl"));
    ASSERT_SUCCESS(
        table.Insert(setup.txn_, Row({Value(1), Value("alpha")})).GetStatus());
    ASSERT_SUCCESS(setup.PreCommit());
  }

  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "EqFilterTbl"));

  StringRuntimeFilterBuilder vbuilder;
  vbuilder.Observe("alpha");
  const std::shared_ptr<const RuntimeFilterGroup> vrf = vbuilder.Build();

  FullScanIterator it1(&table, &reader.txn_);
  FullScanIterator it2(&table, &reader.txn_);
  EXPECT_EQ(it1, it2);

  it1.AddVarcharRuntimeFilter(vrf.get(), 1);
  EXPECT_NE(it1, it2);

  it2.AddVarcharRuntimeFilter(vrf.get(), 1);
  EXPECT_EQ(it1, it2);

  it1.AddCompositeRuntimeFilter(vrf.get(), {0, 1}, {0, 0});
  EXPECT_NE(it1, it2);

  it2.AddCompositeRuntimeFilter(vrf.get(), {0, 1}, {0, 0});
  EXPECT_EQ(it1, it2);

  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(FullScanIteratorTest,
       MidScanVarcharAndCompositeRuntimeFilterClearCachedMatches) {
  {
    auto setup = db_->BeginContext();
    const Schema schema("MidRfCacheTbl",
                        {Column("id", ValueType::kInt64),
                         Column("label", ValueType::kVarChar)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, "MidRfCacheTbl"));
    for (int64_t i = 0; i < 64; ++i) {
      const char* lbl = (i % 4 == 0) ? "keep" : "drop";
      ASSERT_SUCCESS(
          table.Insert(setup.txn_, Row({Value(i), Value(lbl)})).GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "MidRfCacheTbl"));
  ASSERT_NE(BuildLSTableStore(reader.txn_, table), nullptr);

  // Build an INT64 runtime filter so SeekLSTableRow populates the block match
  // cache before mid-scan VARCHAR / composite filters are attached.
  std::vector<int64_t> id_keys;
  for (int64_t i = 0; i < 64; i += 2) {
    id_keys.push_back(i);
  }
  std::vector<std::unique_ptr<RuntimeFilter>> id_preds;
  id_preds.push_back(std::make_unique<ExactSetRuntimeFilter>(id_keys, true));
  RuntimeFilterGroup id_rf(std::move(id_preds), &id_keys);

  StringRuntimeFilterBuilder vbuilder;
  vbuilder.Observe("keep");
  const std::shared_ptr<const RuntimeFilterGroup> vrf = vbuilder.Build();

  StringRuntimeFilterBuilder cbuilder(true);
  std::string keep_key;
  AppendTupleKeyInt64(&keep_key, 8);
  AppendTupleKeyString(&keep_key, "keep", false);
  cbuilder.Observe(keep_key);
  const std::shared_ptr<const RuntimeFilterGroup> crf = cbuilder.Build();

  TableScanOptions opts;
  opts.runtime_filter = &id_rf;
  opts.key_column = 0;
  opts.runtime_filter_type = ValueType::kInt64;

  Iterator vit = table.BeginFullScan(reader.txn_, opts);
  ASSERT_TRUE(vit.IsValid());
  ASSERT_EQ((*vit)[0].AsInt64(), 0);
  ++vit;
  ASSERT_TRUE(vit.IsValid());
  ASSERT_EQ((*vit)[0].AsInt64(), 2);
  vit.AddVarcharRuntimeFilter(vrf.get(), 1);
  std::vector<int64_t> v_ids;
  while (vit.IsValid()) {
    v_ids.push_back((*vit)[0].AsInt64());
    ++vit;
  }
  EXPECT_EQ(v_ids.size(), 15U);
  for (int64_t id : v_ids) {
    EXPECT_EQ(id % 4, 0);
    EXPECT_GE(id, 4);
  }

  Iterator cit = table.BeginFullScan(reader.txn_, opts);
  ASSERT_TRUE(cit.IsValid());
  ASSERT_EQ((*cit)[0].AsInt64(), 0);
  ++cit;
  ASSERT_TRUE(cit.IsValid());
  ASSERT_EQ((*cit)[0].AsInt64(), 2);
  cit.AddCompositeRuntimeFilter(crf.get(), {0, 1}, {0, 0});
  std::vector<int64_t> c_ids;
  while (cit.IsValid()) {
    c_ids.push_back((*cit)[0].AsInt64());
    ++cit;
  }
  ASSERT_EQ(c_ids.size(), 1U);
  EXPECT_EQ(c_ids[0], 8);

  ASSERT_SUCCESS(reader.Abort());
}

TEST_F(FullScanIteratorTest,
       ProjectedScanWithUnprojectedCollatedColumnUsesRowPlanAndMatches) {
  {
    auto setup = db_->BeginContext();
    Column ci_col("label", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema schema("CollatedProjTbl",
                        {Column("id", ValueType::kInt64), std::move(ci_col)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          db_->GetTable(setup, "CollatedProjTbl"));
    for (int64_t i = 0; i < 32; ++i) {
      ASSERT_SUCCESS(
          table
              .Insert(setup.txn_,
                      Row({Value(i), Value("Val" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "CollatedProjTbl"));
  ASSERT_NE(BuildLSTableStore(reader.txn_, table), nullptr);

  TableScanOptions opts;
  opts.projection = std::vector<slot_t>{0};
  Iterator iter = table.BeginFullScan(reader.txn_, opts);
  std::vector<int64_t> ids;
  while (iter.IsValid()) {
    ASSERT_EQ((*iter).Count(), 1U);
    ids.push_back((*iter)[0].AsInt64());
    ++iter;
  }

  EXPECT_EQ(iter.GetStatus(), Status::kSuccess);
  EXPECT_EQ(ids.size(), 32U);
  EXPECT_EQ(ids.front(), 0);
  EXPECT_EQ(ids.back(), 31);
  ASSERT_SUCCESS(reader.PreCommit());
}

TEST_F(FullScanIteratorTest,
       TypedBatchesOnlyScanDropsPageLatchBeforeCrossThreadRead) {
  page_id_t first_pid = 0;
  {
    auto setup = db_->BeginContext();
    const Schema schema(
        "CrossThreadLatchTbl",
        {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          db_->GetTable(setup, "CrossThreadLatchTbl"));
    first_pid = table.FirstPageId();
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_SUCCESS(
          table.Insert(setup.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  auto ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table,
                        db_->GetTable(ctx, "CrossThreadLatchTbl"));
  TableScanOptions opts;
  opts.typed_batches_only = true;
  Iterator iter = table.BeginFullScan(ctx.txn_, opts);

  TypedCellBatch batch;
  batch.Configure(2, {ValueType::kInt64, ValueType::kInt64}, {false, false});
  const size_t rows = std::async(std::launch::async, [&]() {
                        return iter.DecodeNextTypedBatch(&batch, 64);
                      }).get();

  EXPECT_EQ(rows, 16U);
  EXPECT_EQ(iter.GetStatus(), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(PageRef, excl,
                        ctx.txn_.GetPageManager()->GetPage(first_pid, false));
  EXPECT_TRUE(excl.IsValid());
  excl.PageUnlock();
  ASSERT_SUCCESS(ctx.PreCommit());
}

namespace {

std::shared_ptr<RuntimeFilterGroup> MakeExactRf(std::vector<int64_t> keys,
                                                bool with_dense = true) {
  std::sort(keys.begin(), keys.end());
  keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(std::make_unique<ExactSetRuntimeFilter>(keys, true));
  return std::make_shared<RuntimeFilterGroup>(std::move(parts),
                                              with_dense ? &keys : nullptr);
}

std::shared_ptr<RuntimeFilterGroup> MakeMinMaxRf(int64_t lo, int64_t hi) {
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(std::make_unique<MinMaxRuntimeFilter>(lo, hi, 1));
  return std::make_shared<RuntimeFilterGroup>(std::move(parts));
}

std::shared_ptr<RuntimeFilterGroup> MakeBlockedBloomRf(
    const std::vector<int64_t>& keys) {
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(BlockedBloomRuntimeFilter::BuildFromKeys(keys, keys.size()));
  return std::make_shared<RuntimeFilterGroup>(std::move(parts));
}

std::shared_ptr<RuntimeFilterGroup> MakeClassicBloomRf(
    const std::vector<int64_t>& keys) {
  const size_t bits =
      std::max<size_t>(64, BloomRuntimeFilter::BitsForKeys(keys.size()));
  std::vector<uint64_t> words((bits + 63) / 64, 0);
  const size_t mask = bits - 1;
  for (int64_t k : keys) {
    for (unsigned p = 0; p < BloomRuntimeFilter::kHashProbes; ++p) {
      const size_t b =
          static_cast<size_t>(BloomRuntimeFilter::Hash(k, p)) & mask;
      words[b >> 6U] |= (uint64_t{1} << (b & 63U));
    }
  }
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(std::make_unique<BloomRuntimeFilter>(std::move(words), bits,
                                                       keys.size()));
  return std::make_shared<RuntimeFilterGroup>(std::move(parts));
}

std::shared_ptr<RuntimeFilterGroup> MakeRejectAllRf() {
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(std::make_unique<RejectAllRuntimeFilter>());
  return std::make_shared<RuntimeFilterGroup>(std::move(parts));
}

std::vector<int64_t> DrainIntIds(
    Iterator* it, size_t max_rows, bool prefer_columnar = false,
    bool capture_positions = false,
    std::vector<RowPosition>* positions = nullptr) {
  std::vector<int64_t> out;
  TypedCellBatch batch;
  batch.prefer_columnar = prefer_columnar;
  batch.capture_positions = capture_positions;
  while (const size_t n = it->DecodeNextTypedBatch(&batch, max_rows)) {
    for (size_t i = 0; i < n; ++i) {
      if (batch.columnar_layout) {
        out.push_back(batch.col_cells[0][i]);
      } else {
        out.push_back(batch.cells[i * batch.stride]);
      }
    }
    if (capture_positions && positions != nullptr) {
      positions->insert(positions->end(), batch.positions.begin(),
                        batch.positions.end());
    }
  }
  return out;
}

}  // namespace

TEST_F(FullScanIteratorTest,
       LSTableBatchedSliceFilterMatchesPerRowOracleAndFallback) {
  constexpr int64_t kRows = 2600;
  {
    auto setup = db_->BeginContext();
    const Schema schema(
        "BatchOracleTbl",
        {Column("id", ValueType::kInt64), Column("k1", ValueType::kInt64),
         Column("k2", ValueType::kInt64), Column("tag", ValueType::kVarChar),
         Column("d", ValueType::kDate), Column("t", ValueType::kTime),
         Column("dbl", ValueType::kDouble)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, "BatchOracleTbl"));
    const std::array<const char*, 5> tags = {"Alpha", "alpha", "BETA", "",
                                             "gAmMa"};
    for (int64_t i = 0; i < kRows; ++i) {
      const Value k1 = (i % 7 == 0) ? Value() : Value(i % 500);
      const Value k2 = (i % 11 == 0) ? Value() : Value((i * 3) % 120);
      const Value tag =
          (i % 13 == 0) ? Value() : Value(tags[static_cast<size_t>(i % 5)]);
      const Value d =
          (i % 17 == 0) ? Value() : Value::DateFromDays(10000 + (i % 90));
      const Value t = Value::TimeFromNanos((i % 24) * 3'600'000'000'000LL);
      const double dv =
          (i % 3 == 0) ? -0.0
                       : (i % 3 == 1 ? std::numeric_limits<double>::quiet_NaN()
                                     : static_cast<double>(i));
      ASSERT_SUCCESS(
          table
              .Insert(setup.txn_, Row({Value(i), k1, k2, tag, d, t, Value(dv)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(reader, "BatchOracleTbl"));
  const auto store = BuildLSTableStore(reader.txn_, table);
  ASSERT_NE(store, nullptr);
  ASSERT_FALSE(store->blocks.empty());

  std::vector<int64_t> k1_keys;
  for (int64_t k = 0; k < 500; k += 2) {
    k1_keys.push_back(k);
  }
  std::vector<int64_t> k2_keys = {0, 6, 12, 18, 24, 30, 60, 90};
  const std::vector<IntegerPeekCompare> peeks = {
      {4, BinaryOperation::kGreaterThanEquals, 10020},
      {4, BinaryOperation::kLessThan, 10080},
      {5, BinaryOperation::kNotEquals, 0},
  };

  auto run_oracle = [&](FullScanIterator& oracle_it, uint32_t row_count) {
    std::vector<uint32_t> expected;
    for (uint32_t r = 0; r < row_count; ++r) {
      if (oracle_it.LSTableRowMatches(r)) {
        expected.push_back(r);
      }
    }
    return expected;
  };

  for (bool ci : {false, true}) {
    SCOPED_TRACE(ci);
    StringRuntimeFilterBuilder vb(ci);
    vb.Observe("ALPHA");
    vb.Observe("");
    const auto vrf_batch = vb.Build();
    const auto vrf_oracle = vb.Build();

    StringRuntimeFilterBuilder cb(true);
    for (int64_t k = 0; k < 500; k += 4) {
      std::string buf;
      AppendTupleKeyInt64(&buf, k);
      AppendTupleKeyString(&buf, "alpha", true);
      cb.Observe(buf);
    }
    const auto crf_batch = cb.Build();
    const auto crf_oracle = cb.Build();

    const auto rf1_b = MakeExactRf(k1_keys);
    const auto rf1_o = MakeExactRf(k1_keys);
    const auto rf2_b = MakeBlockedBloomRf(k2_keys);
    const auto rf2_o = MakeBlockedBloomRf(k2_keys);
    const auto rf3_b = MakeClassicBloomRf(k2_keys);
    const auto rf3_o = MakeClassicBloomRf(k2_keys);

    TableScanOptions opts_b;
    opts_b.key_column = 1;
    opts_b.peek_compares = &peeks;
    TableScanOptions opts_o = opts_b;

    FullScanIterator it_b(&table, &reader.txn_, opts_b.projection, nullptr,
                          opts_b.key_column, opts_b.peek_compares, false, true,
                          rf1_b.get(), ValueType::kInt64);
    FullScanIterator it_o(&table, &reader.txn_, opts_o.projection, nullptr,
                          opts_o.key_column, opts_o.peek_compares, false, true,
                          rf1_o.get(), ValueType::kInt64);
    it_b.AddExtraRuntimeFilter(rf2_b.get(), 2, ValueType::kInt64);
    it_o.AddExtraRuntimeFilter(rf2_o.get(), 2, ValueType::kInt64);
    it_b.AddExtraRuntimeFilter(rf3_b.get(), 2, ValueType::kInt64);
    it_o.AddExtraRuntimeFilter(rf3_o.get(), 2, ValueType::kInt64);
    it_b.AddVarcharRuntimeFilter(vrf_batch.get(), 3);
    it_o.AddVarcharRuntimeFilter(vrf_oracle.get(), 3);
    it_b.AddCompositeRuntimeFilter(crf_batch.get(), {1, 3}, {0, 1});
    it_o.AddCompositeRuntimeFilter(crf_oracle.get(), {1, 3}, {0, 1});

    it_b.FlushRuntimeFilterRejections();
    it_o.FlushRuntimeFilterRejections();
    const uint64_t b1_start = rf1_b->RejectedRows();
    const uint64_t o1_start = rf1_o->RejectedRows();
    const uint64_t b2_start = rf2_b->RejectedRows();
    const uint64_t o2_start = rf2_o->RejectedRows();
    const uint64_t bv_start = vrf_batch->RejectedRows();
    const uint64_t ov_start = vrf_oracle->RejectedRows();
    const uint64_t bc_start = crf_batch->RejectedRows();
    const uint64_t oc_start = crf_oracle->RejectedRows();

    std::vector<uint32_t> sel;
    for (size_t bi = 0; bi < store->blocks.size(); ++bi) {
      ASSERT_TRUE(it_b.ResolveLSTableFilterColumns(bi));
      ASSERT_TRUE(it_o.ResolveLSTableFilterColumns(bi));
      const uint32_t rc = store->blocks[bi].row_count;
      const std::vector<uint32_t> expected = run_oracle(it_o, rc);
      std::vector<uint32_t> actual;
      for (uint32_t r0 = 0; r0 < rc; r0 += 333) {
        const size_t len = std::min<size_t>(333, rc - r0);
        const auto res = it_b.FilterLSTableSlice(r0, len, &sel);
        ASSERT_EQ(res, FullScanIterator::LSTableSliceFilterResult::kSelection);
        for (uint32_t off : sel) {
          actual.push_back(r0 + off);
        }
      }
      EXPECT_EQ(actual, expected);
    }

    it_b.FlushRuntimeFilterRejections();
    it_o.FlushRuntimeFilterRejections();
    EXPECT_EQ(rf1_b->RejectedRows() - b1_start,
              rf1_o->RejectedRows() - o1_start);
    EXPECT_EQ(rf2_b->RejectedRows() - b2_start,
              rf2_o->RejectedRows() - o2_start);
    EXPECT_EQ(vrf_batch->RejectedRows() - bv_start,
              vrf_oracle->RejectedRows() - ov_start);
    EXPECT_EQ(crf_batch->RejectedRows() - bc_start,
              crf_oracle->RejectedRows() - oc_start);
  }

  const auto rf_fb = MakeExactRf(k1_keys);
  FullScanIterator it_fb(&table, &reader.txn_, std::nullopt, nullptr, 1,
                         nullptr, false, true, rf_fb.get(), ValueType::kInt64);
  ASSERT_TRUE(it_fb.ResolveLSTableFilterColumns(0));
  it_fb.FlushRuntimeFilterRejections();
  const uint64_t before_fb = rf_fb->RejectedRows();
  std::vector<uint32_t> fb_sel;

  EXPECT_EQ(it_fb.FilterLSTableSlice(
                0, FullScanIterator::kLSTableFilterChunk + 1, &fb_sel),
            FullScanIterator::LSTableSliceFilterResult::kFallbackPerRow);
  LSTableColumnBlock short_null_col = *it_fb.lstable_lazy_cols_[1];
  short_null_col.has_null = true;
  short_null_col.nulls.clear();
  short_null_col.nulls_view = {};
  it_fb.lstable_lazy_cols_[1] = &short_null_col;
  EXPECT_EQ(it_fb.FilterLSTableSlice(0, 4, &fb_sel),
            FullScanIterator::LSTableSliceFilterResult::kFallbackPerRow);
  it_fb.FlushRuntimeFilterRejections();
  EXPECT_EQ(rf_fb->RejectedRows(), before_fb);

  const auto rej_prim = MakeRejectAllRf();
  const auto rej_extra = MakeRejectAllRf();
  const auto pass_all = MakeMinMaxRf(0, 1000);
  FullScanIterator it_rp(&table, &reader.txn_, std::nullopt, nullptr, 1,
                         nullptr, false, true, rej_prim.get(),
                         ValueType::kInt64);
  FullScanIterator it_re(&table, &reader.txn_, std::nullopt, nullptr, 1,
                         nullptr, false, true, pass_all.get(),
                         ValueType::kInt64);
  it_re.AddExtraRuntimeFilter(rej_extra.get(), 2, ValueType::kInt64);
  // Restore valid block 0 column pointers via direct resolution on fresh iters.
  if (it_rp.lstable_store_ != nullptr && it_re.lstable_store_ != nullptr) {
    ASSERT_TRUE(it_rp.ResolveLSTableFilterColumns(0));
    ASSERT_TRUE(it_re.ResolveLSTableFilterColumns(0));
    const uint32_t rc0 = std::min<uint32_t>(store->blocks[0].row_count, 50);
    size_t k1_non_null = 0;
    for (uint32_t r = 0; r < rc0; ++r) {
      if (!it_rp.lstable_lazy_cols_[1]->IsNull(r)) {
        ++k1_non_null;
      }
    }
    EXPECT_EQ(it_rp.FilterLSTableSlice(0, rc0, &fb_sel),
              FullScanIterator::LSTableSliceFilterResult::kSelection);
    EXPECT_TRUE(fb_sel.empty());
    it_rp.FlushRuntimeFilterRejections();
    EXPECT_EQ(rej_prim->RejectedRows(), k1_non_null);

    EXPECT_EQ(it_re.FilterLSTableSlice(0, rc0, &fb_sel),
              FullScanIterator::LSTableSliceFilterResult::kSelection);
    EXPECT_TRUE(fb_sel.empty());
    it_re.FlushRuntimeFilterRejections();
    // Extra RejectAll counts every surviving row (including NULLs in k2).
    EXPECT_EQ(rej_extra->RejectedRows(), k1_non_null);
  }

  const auto bypass_null = MakeMinMaxRf(0, 1000);
  bypass_null->EnableDynamicBypass(/*sample_window=*/8,
                                   /*max_useful_pass_rate=*/0.80);
  FullScanIterator it_bn(&table, &reader.txn_, std::nullopt, nullptr, 1,
                         nullptr, false, true, bypass_null.get(),
                         ValueType::kInt64);
  ASSERT_TRUE(it_bn.ResolveLSTableFilterColumns(0));
  const uint32_t rc0 = std::min<uint32_t>(store->blocks[0].row_count, 60);
  size_t k1_nn = 0;
  for (uint32_t r = 0; r < rc0; ++r) {
    if (!it_bn.lstable_lazy_cols_[1]->IsNull(r)) {
      ++k1_nn;
    }
  }
  EXPECT_EQ(it_bn.FilterLSTableSlice(0, rc0, &fb_sel),
            FullScanIterator::LSTableSliceFilterResult::kSelection);
  EXPECT_EQ(fb_sel.size(), k1_nn);
  EXPECT_TRUE(bypass_null->IsDynamicallyBypassed());
  const uint64_t saved_before = bypass_null->DynamicBypassSavedProbes();
  EXPECT_EQ(it_bn.FilterLSTableSlice(0, rc0, &fb_sel),
            FullScanIterator::LSTableSliceFilterResult::kSelection);
  EXPECT_EQ(fb_sel.size(), k1_nn);
  EXPECT_EQ(bypass_null->DynamicBypassSavedProbes() - saved_before, k1_nn);
  it_bn.FlushRuntimeFilterRejections();
  EXPECT_EQ(bypass_null->RejectedRows(), 0U);

  const auto rf_double = MakeMinMaxRf(0, 20);
  TableScanOptions opts_d;
  opts_d.projection = std::vector<slot_t>{0, 6};
  opts_d.key_column = 0;
  opts_d.runtime_filter = rf_double.get();
  opts_d.runtime_filter_type = ValueType::kInt64;
  Iterator dit = table.BeginFullScan(reader.txn_, opts_d);
  TypedCellBatch dbatch;
  size_t neg_zero = 0;
  size_t nan_count = 0;
  while (const size_t n = dit.DecodeNextTypedBatch(&dbatch, 5)) {
    for (size_t i = 0; i < n; ++i) {
      const double dv =
          std::bit_cast<double>(dbatch.cells[(i * dbatch.stride) + 1]);
      neg_zero += static_cast<size_t>(dv == 0.0 && std::signbit(dv));
      nan_count += static_cast<size_t>(std::isnan(dv));
    }
  }
  EXPECT_EQ(neg_zero, 7U);
  EXPECT_EQ(nan_count, 7U);

  ASSERT_SUCCESS(reader.Abort());
}

TEST_F(FullScanIteratorTest,
       LSTableBatchedFilterUnsignedPeeksNullCountersAndRejectAll) {
  {
    auto setup = db_->BeginContext();
    Column ucol("u", ValueType::kInt64);
    ucol.SetUnsigned(true);
    const Schema schema("UnsignedBatchTbl",
                        {Column("id", ValueType::kInt64), std::move(ucol),
                         Column("s", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          db_->GetTable(setup, "UnsignedBatchTbl"));
    const std::array<int64_t, 5> uvals = {
        0, 5, 100, std::numeric_limits<int64_t>::max(),
        static_cast<int64_t>(std::numeric_limits<uint64_t>::max())};
    for (size_t i = 0; i < 40; ++i) {
      Value uv;
      if (i % 4 != 0) {
        uv = Value(uvals[i % uvals.size()]);
        uv.SetUnsigned();
      }
      const Value sv = (i % 5 == 0) ? Value() : Value(static_cast<int64_t>(i));
      ASSERT_SUCCESS(
          table
              .Insert(setup.txn_, Row({Value(static_cast<int64_t>(i)), uv, sv}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table,
                        db_->GetTable(reader, "UnsignedBatchTbl"));
  ASSERT_NE(BuildLSTableStore(reader.txn_, table), nullptr);

  const std::vector<IntegerPeekCompare> peek_gt_neg{
      {1, BinaryOperation::kGreaterThan, -1}};
  const std::vector<IntegerPeekCompare> peek_lt_neg{
      {1, BinaryOperation::kLessThan, -1}};
  const std::vector<IntegerPeekCompare> peek_gt_100{
      {1, BinaryOperation::kGreaterThan, 100}};

  for (const auto* peeks : {&peek_gt_neg, &peek_lt_neg, &peek_gt_100}) {
    TableScanOptions opts;
    opts.projection = std::vector<slot_t>{0};
    opts.peek_compares = peeks;
    Iterator it = table.BeginFullScan(reader.txn_, opts);
    const std::vector<int64_t> ids = DrainIntIds(&it, 7);
    if (peeks == &peek_gt_neg) {
      EXPECT_EQ(ids.size(), 30U);
    } else if (peeks == &peek_lt_neg) {
      EXPECT_TRUE(ids.empty());
    } else {
      EXPECT_EQ(ids.size(), 12U);
    }
  }

  const auto rf_prim_rej = MakeRejectAllRf();
  const auto rf_extra_rej = MakeRejectAllRf();
  const auto rf_prim_all = MakeMinMaxRf(0, 1000);
  {
    TableScanOptions opts;
    opts.projection = std::vector<slot_t>{0};
    opts.key_column = 2;
    opts.runtime_filter = rf_prim_rej.get();
    opts.runtime_filter_type = ValueType::kInt64;
    Iterator it = table.BeginFullScan(reader.txn_, opts);
    EXPECT_TRUE(DrainIntIds(&it, 16).empty());
    // Primary RF skips NULLs (8 of 40) and rejects 32 non-NULL rows (block
    // zone map may prune the block before row-level counting if RejectAll).
    EXPECT_TRUE(rf_prim_rej->RejectedRows() == 0U ||
                rf_prim_rej->RejectedRows() == 32U);
  }
  {
    TableScanOptions opts;
    opts.projection = std::vector<slot_t>{0};
    opts.key_column = 2;
    opts.runtime_filter = rf_prim_all.get();
    opts.runtime_filter_type = ValueType::kInt64;
    Iterator it = table.BeginFullScan(reader.txn_, opts);
    it.AddExtraRuntimeFilter(rf_extra_rej.get(), 1, ValueType::kInt64);
    EXPECT_TRUE(DrainIntIds(&it, 16).empty());
  }

  ASSERT_SUCCESS(reader.Abort());
}

TEST_F(FullScanIteratorTest,
       LSTableBatchedFilterEncodedTlcsConstForDynamicBypassAndReseek) {
  constexpr int64_t kRows = 2500;
  {
    auto setup = db_->BeginContext();
    Column ci_col("ci", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema schema(
        "EncodedTlcsBatchTbl",
        {Column("id", ValueType::kInt64), Column("const_c", ValueType::kInt64),
         Column("for_c", ValueType::kInt64),
         Column("const_s", ValueType::kVarChar), std::move(ci_col),
         Column("raw_s", ValueType::kVarChar)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          db_->GetTable(setup, "EncodedTlcsBatchTbl"));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          table
              .Insert(setup.txn_,
                      Row({Value(i), Value(int64_t{42}),
                           Value(int64_t{10000 + (i % 500)}), Value("SAME"),
                           Value((i % 2 == 0) ? "MiXeD" : "OTHER"),
                           Value("unique_row_payload_" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  {
    auto comp = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(comp, "EncodedTlcsBatchTbl"));
    ASSERT_SUCCESS(comp.PreCommit());
  }

  auto reader = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table,
                        db_->GetTable(reader, "EncodedTlcsBatchTbl"));
  ASSERT_NE(BuildLSTableStore(reader.txn_, table), nullptr);

  std::vector<int64_t> all_for_keys;
  for (int64_t k = 10000; k < 10500; ++k) {
    all_for_keys.push_back(k);
  }
  const auto bypass_rf = MakeExactRf(all_for_keys);
  bypass_rf->EnableDynamicBypass(/*sample_window=*/128,
                                 /*max_useful_pass_rate=*/0.80);

  StringRuntimeFilterBuilder ci_builder(/*case_insensitive=*/true);
  ci_builder.Observe("mixed");
  const auto ci_rf = ci_builder.Build();

  StringRuntimeFilterBuilder const_builder(/*case_insensitive=*/false);
  const_builder.Observe("SAME");
  const auto const_rf = const_builder.Build();

  const std::vector<IntegerPeekCompare> peeks{
      {1, BinaryOperation::kEquals, 42}};
  TableScanOptions opts;
  opts.projection = std::vector<slot_t>{0};
  opts.key_column = 2;
  opts.runtime_filter = bypass_rf.get();
  opts.runtime_filter_type = ValueType::kInt64;
  opts.peek_compares = &peeks;

  std::vector<RowPosition> ref_positions;
  Iterator ref_it = table.BeginFullScan(reader.txn_, opts);
  ref_it.AddVarcharRuntimeFilter(ci_rf.get(), 4);
  ref_it.AddVarcharRuntimeFilter(const_rf.get(), 3);
  const std::vector<int64_t> ref_ids =
      DrainIntIds(&ref_it, 4096, false, true, &ref_positions);
  EXPECT_EQ(ref_ids.size(), static_cast<size_t>(kRows / 2));
  EXPECT_TRUE(bypass_rf->IsDynamicallyBypassed());
  EXPECT_GT(bypass_rf->DynamicBypassSavedProbes(), 0U);
  EXPECT_EQ(bypass_rf->RejectedRows(), 0U);

  for (size_t batch_sz : {size_t{1}, size_t{7}, size_t{64}, size_t{1024}}) {
    for (bool col_layout : {false, true}) {
      for (bool cap_pos : {false, true}) {
        const auto rf = MakeExactRf(all_for_keys);
        TableScanOptions o = opts;
        o.runtime_filter = rf.get();
        Iterator it = table.BeginFullScan(reader.txn_, o);
        it.AddVarcharRuntimeFilter(ci_rf.get(), 4);
        it.AddVarcharRuntimeFilter(const_rf.get(), 3);
        std::vector<RowPosition> pos;
        const std::vector<int64_t> ids =
            DrainIntIds(&it, batch_sz, col_layout, cap_pos, &pos);
        EXPECT_EQ(ids, ref_ids);
        if (cap_pos) {
          EXPECT_EQ(pos, ref_positions);
        }
      }
    }
  }

  std::unordered_set<int64_t> kf = {10, 20, 30, 2047, 2048, 2499};
  TableScanOptions kf_opts;
  kf_opts.projection = std::vector<slot_t>{0};
  kf_opts.key_column = 0;
  kf_opts.key_filter = &kf;
  Iterator kf_it = table.BeginFullScan(reader.txn_, kf_opts);
  EXPECT_EQ(DrainIntIds(&kf_it, 2),
            (std::vector<int64_t>{10, 20, 30, 2047, 2048, 2499}));

  const auto rf_a = MakeExactRf({2, 4, 6, 8, 10, 12});
  const auto rf_b = MakeExactRf({8, 12, 14});
  TableScanOptions rs_opts;
  rs_opts.projection = std::vector<slot_t>{0};
  rs_opts.key_column = 0;
  rs_opts.runtime_filter = rf_a.get();
  rs_opts.runtime_filter_type = ValueType::kInt64;
  Iterator rs_it = table.BeginFullScan(reader.txn_, rs_opts);
  TypedCellBatch b;
  ASSERT_EQ(rs_it.DecodeNextTypedBatch(&b, 2), 2U);
  EXPECT_EQ(b.cells[0], 2);
  EXPECT_EQ(b.cells[1], 4);
  rs_it.SetRuntimeFilter(rf_b.get(), 0, ValueType::kInt64);
  ASSERT_TRUE(rs_it.IsValid());
  EXPECT_EQ((*rs_it)[0].AsInt64(), 8);
  ++rs_it;
  ASSERT_TRUE(rs_it.IsValid());
  EXPECT_EQ((*rs_it)[0].AsInt64(), 12);
  ++rs_it;
  EXPECT_EQ((*rs_it)[0].AsInt64(), 14);
  ++rs_it;
  EXPECT_FALSE(rs_it.IsValid());

  ASSERT_SUCCESS(reader.Abort());
}

TEST_F(FullScanIteratorTest,
       LSTableBatchedFilterRespectsMvccVisibilityForUncommittedAndDeletedRows) {
  {
    auto setup = db_->BeginContext();
    const Schema schema("MvccBatchTbl", {Column("id", ValueType::kInt64),
                                         Column("v", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, "MvccBatchTbl"));
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_SUCCESS(
          table.Insert(setup.txn_, Row({Value(i), Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  {
    auto warm = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(warm, "MvccBatchTbl"));
    ASSERT_NE(BuildLSTableStore(warm.txn_, table), nullptr);
    ASSERT_SUCCESS(warm.Abort());
  }

  auto writer = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, wtable, db_->GetTable(writer, "MvccBatchTbl"));
  ASSERT_TRUE(
      wtable.Insert(writer.txn_, Row({Value(int64_t{6}), Value(int64_t{6})}))
          .HasValue());
  Iterator find_it = wtable.BeginFullScan(writer.txn_);
  RowPosition del_pos;
  while (find_it.IsValid()) {
    if ((*find_it)[0].AsInt64() == 4) {
      del_pos = find_it.Position();
      break;
    }
    ++find_it;
  }
  ASSERT_TRUE(del_pos.IsValid());
  ASSERT_SUCCESS(wtable.Delete(writer.txn_, del_pos));

  const auto rf = MakeExactRf({2, 4, 6});
  TableScanOptions opts;
  opts.projection = std::vector<slot_t>{0};
  opts.key_column = 0;
  opts.runtime_filter = rf.get();
  opts.runtime_filter_type = ValueType::kInt64;

  auto ro = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, rtable, db_->GetTable(ro, "MvccBatchTbl"));
  Iterator rit = rtable.BeginFullScan(ro.txn_, opts);
  EXPECT_EQ(DrainIntIds(&rit, 16), (std::vector<int64_t>{2, 4, 6}));

  Iterator wit = wtable.BeginFullScan(writer.txn_, opts);
  EXPECT_EQ(DrainIntIds(&wit, 16), (std::vector<int64_t>{2, 6, 6}));

  ASSERT_SUCCESS(ro.Abort());
  ASSERT_SUCCESS(writer.Abort());
}

TEST_F(FullScanIteratorTest, RuntimeFilterSelectivityOrderAndBypass) {
  auto make_bypassed_int_rf = []() {
    auto rf = MakeMinMaxRf(0, 10000);
    rf->EnableDynamicBypass(/*sample_window=*/64,
                            /*max_useful_pass_rate=*/0.5);
    for (int i = 0; i < 128; ++i) {
      EXPECT_FALSE(rf->Reject(1));
    }
    EXPECT_TRUE(rf->IsDynamicallyBypassed());
    return rf;
  };
  auto make_observed_int_rf = [](const std::vector<int64_t>& keys,
                                 int pass_count, int reject_count) {
    auto rf = MakeExactRf(keys);
    rf->EnableDynamicBypass(/*sample_window=*/10000,
                            /*max_useful_pass_rate=*/0.99);
    const int64_t hit = keys.front();
    const int64_t miss = 999999;
    for (int i = 0; i < pass_count; ++i) {
      EXPECT_FALSE(rf->Reject(hit));
    }
    for (int i = 0; i < reject_count; ++i) {
      EXPECT_TRUE(rf->Reject(miss));
    }
    return rf;
  };
  auto make_non_dense_rf = [](int64_t lo, int64_t hi) {
    return MakeMinMaxRf(lo, hi);
  };
  auto make_bypassed_str_rf = [](const char* key) {
    StringRuntimeFilterBuilder b(/*case_insensitive=*/false);
    b.Observe(key);
    auto rf = b.Build();
    rf->EnableDynamicBypass(/*sample_window=*/64,
                            /*max_useful_pass_rate=*/0.5);
    for (int i = 0; i < 128; ++i) {
      EXPECT_FALSE(rf->Reject(0));
    }
    EXPECT_TRUE(rf->IsDynamicallyBypassed());
    return rf;
  };

  {
    auto setup = db_->BeginContext();
    const Schema schema(
        "R7aScanTbl",
        {Column("id", ValueType::kInt64), Column("c0", ValueType::kInt64),
         Column("c1", ValueType::kInt64), Column("c2", ValueType::kInt64),
         Column("c3", ValueType::kInt64), Column("c4", ValueType::kInt64),
         Column("c5", ValueType::kInt64), Column("all_null", ValueType::kInt64),
         Column("s_bin", ValueType::kVarChar)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, "R7aScanTbl"));
    for (int64_t i = 0; i < 160; ++i) {
      const Value c0 = (i % 10 == 0) ? Value() : Value(i % 8);
      const Value c1 = (i % 12 == 0) ? Value() : Value(i % 6);
      const Value s =
          (i % 7 == 0) ? Value() : Value((i % 3 == 0) ? "Alpha" : "beta");
      ASSERT_SUCCESS(
          table
              .Insert(setup.txn_,
                      Row({Value(i), c0, c1, Value(i % 4), Value(i % 5),
                           Value(i % 3), Value(i % 2), Value(), s}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  {
    auto ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ro, "R7aScanTbl"));
    auto rf_bypassed = make_bypassed_int_rf();
    auto rf_unobs_nondense = make_non_dense_rf(0, 1000);
    auto rf_unobs_dense_a = MakeExactRf({0, 2, 4});
    auto rf_unobs_dense_b = MakeExactRf({0, 1, 2});
    auto rf_obs_high = make_observed_int_rf({0, 1, 2, 3, 4}, 90, 10);
    auto rf_obs_low = make_observed_int_rf({0, 1, 2}, 10, 90);
    auto rf_rej_all = MakeRejectAllRf();
    ASSERT_TRUE(rf_unobs_dense_a->has_dense_bits());
    ASSERT_TRUE(rf_unobs_dense_b->has_dense_bits());
    ASSERT_FALSE(rf_unobs_nondense->has_dense_bits());

    // 0-RF and 1-RF fast paths leave order count at 0.
    FullScanIterator it_0(&table, &ro.txn_, std::nullopt, nullptr, 1);
    EXPECT_EQ(it_0.extra_rf_order_.count, 0U);
    EXPECT_EQ(it_0.varchar_rf_order_.count, 0U);
    EXPECT_EQ(it_0.composite_rf_order_.count, 0U);
    it_0.AddExtraRuntimeFilter(rf_obs_high.get(), 1, ValueType::kInt64);
    EXPECT_EQ(it_0.extra_rf_order_.count, 0U);
    EXPECT_EQ(it_0.varchar_rf_order_.count, 0U);
    EXPECT_EQ(it_0.composite_rf_order_.count, 0U);

    // Attach ordering: RejectsAll < obs low < obs high < unobs dense (orig idx)
    // < unobs non-dense < bypassed.
    FullScanIterator it_ord(&table, &ro.txn_, std::nullopt, nullptr, 0);
    it_ord.AddExtraRuntimeFilter(rf_bypassed.get(), 1, ValueType::kInt64);
    it_ord.AddExtraRuntimeFilter(rf_unobs_nondense.get(), 2, ValueType::kInt64);
    it_ord.AddExtraRuntimeFilter(rf_unobs_dense_a.get(), 3, ValueType::kInt64);
    it_ord.AddExtraRuntimeFilter(rf_unobs_dense_b.get(), 4, ValueType::kInt64);
    it_ord.AddExtraRuntimeFilter(rf_obs_high.get(), 5, ValueType::kInt64);
    it_ord.AddExtraRuntimeFilter(rf_obs_low.get(), 6, ValueType::kInt64);
    ASSERT_EQ(it_ord.extra_rf_order_.count, 6U);
    EXPECT_EQ((std::vector<uint8_t>(it_ord.extra_rf_order_.order.begin(),
                                    it_ord.extra_rf_order_.order.begin() + 6)),
              (std::vector<uint8_t>{5, 4, 2, 3, 1, 0}));

    it_ord.AddExtraRuntimeFilter(rf_rej_all.get(), 7, ValueType::kInt64);
    ASSERT_EQ(it_ord.extra_rf_order_.count, 7U);
    EXPECT_EQ((std::vector<uint8_t>(it_ord.extra_rf_order_.order.begin(),
                                    it_ord.extra_rf_order_.order.begin() + 7)),
              (std::vector<uint8_t>{6, 5, 4, 2, 3, 1, 0}));
    EXPECT_FALSE(it_ord.IsValid());

    // Equal quantized pass-rate (tier 1) breaks ties by dense bit then orig
    // idx.
    auto rf_q_nd = make_non_dense_rf(0, 100);
    rf_q_nd->EnableDynamicBypass(/*sample_window=*/10000,
                                 /*max_useful_pass_rate=*/0.99);
    for (int i = 0; i < 64; ++i) {
      EXPECT_FALSE(rf_q_nd->Reject(1));
    }
    auto rf_q_d0 = make_observed_int_rf({1}, 64, 0);
    auto rf_q_d1 = make_observed_int_rf({1}, 64, 0);
    FullScanIterator it_tie(&table, &ro.txn_, std::nullopt, nullptr, 0);
    it_tie.AddExtraRuntimeFilter(rf_q_nd.get(), 1, ValueType::kInt64);
    it_tie.AddExtraRuntimeFilter(rf_q_d0.get(), 2, ValueType::kInt64);
    it_tie.AddExtraRuntimeFilter(rf_q_d1.get(), 3, ValueType::kInt64);
    ASSERT_EQ(it_tie.extra_rf_order_.count, 3U);
    EXPECT_EQ((std::vector<uint8_t>(it_tie.extra_rf_order_.order.begin(),
                                    it_tie.extra_rf_order_.order.begin() + 3)),
              (std::vector<uint8_t>{1, 2, 0}));

    // All-NULL block skip preserves RecordSampleRejectedBatch.
    ASSERT_NE(BuildLSTableStore(ro.txn_, table), nullptr);
    auto rf_null_sample = make_non_dense_rf(0, 1000);
    rf_null_sample->EnableDynamicBypass(/*sample_window=*/64,
                                        /*max_useful_pass_rate=*/0.80);
    EXPECT_LT(rf_null_sample->ObservedPassRate(), 0.0);
    TableScanOptions null_opts;
    null_opts.projection = std::vector<slot_t>{0};
    null_opts.key_column = 7;
    null_opts.runtime_filter = rf_null_sample.get();
    null_opts.runtime_filter_type = ValueType::kInt64;
    Iterator null_it = table.BeginFullScan(ro.txn_, null_opts);
    EXPECT_TRUE(DrainIntIds(&null_it, 64).empty());
    EXPECT_DOUBLE_EQ(rf_null_sample->ObservedPassRate(), 0.0);
    EXPECT_FALSE(rf_null_sample->IsDynamicallyBypassed());

    // Periodic refresh every 16 FilterLSTableSlice calls reorders after
    // ObservedPassRate()/IsDynamicallyBypassed() changes.
    auto rf_flip_a = make_non_dense_rf(0, 1000);
    auto rf_flip_b = make_non_dense_rf(0, 1000);
    FullScanIterator it_ref(&table, &ro.txn_, std::nullopt, nullptr, 0);
    it_ref.AddExtraRuntimeFilter(rf_flip_a.get(), 2, ValueType::kInt64);
    it_ref.AddExtraRuntimeFilter(rf_flip_b.get(), 3, ValueType::kInt64);
    ASSERT_NE(it_ref.lstable_store_, nullptr);
    ASSERT_TRUE(it_ref.ResolveLSTableFilterColumns(0));
    ASSERT_EQ(it_ref.extra_rf_order_.count, 2U);
    EXPECT_EQ(it_ref.extra_rf_order_.order[0], 0U);
    EXPECT_EQ(it_ref.extra_rf_order_.order[1], 1U);

    // Flip rf_flip_a to bypassed (tier 3) and rf_flip_b to observed (tier 1).
    rf_flip_a->EnableDynamicBypass(/*sample_window=*/64,
                                   /*max_useful_pass_rate=*/0.5);
    for (int i = 0; i < 128; ++i) {
      EXPECT_FALSE(rf_flip_a->Reject(1));
    }
    ASSERT_TRUE(rf_flip_a->IsDynamicallyBypassed());
    rf_flip_b->EnableDynamicBypass(/*sample_window=*/10000,
                                   /*max_useful_pass_rate=*/0.99);
    for (int i = 0; i < 64; ++i) {
      EXPECT_FALSE(rf_flip_b->Reject(1));
    }
    std::vector<uint32_t> sel;
    it_ref.extra_rf_order_.batches = 0;
    for (int call = 0; call < 15; ++call) {
      it_ref.FilterLSTableSlice(0, 4, &sel);
      EXPECT_EQ(it_ref.extra_rf_order_.order[0], 0U);
    }
    it_ref.FilterLSTableSlice(0, 4, &sel);
    EXPECT_EQ(it_ref.extra_rf_order_.order[0], 1U);
    EXPECT_EQ(it_ref.extra_rf_order_.order[1], 0U);

    // All-NULL slice in FilterLSTableSlice also calls
    // RecordSampleRejectedBatch.
    auto rf_slice_null = make_non_dense_rf(0, 1000);
    FullScanIterator it_sn(&table, &ro.txn_, std::nullopt, nullptr, 1, nullptr,
                           false, true, rf_slice_null.get(), ValueType::kInt64);
    ASSERT_NE(it_sn.lstable_store_, nullptr);
    ASSERT_TRUE(it_sn.ResolveLSTableFilterColumns(0));
    rf_slice_null->EnableDynamicBypass(/*sample_window=*/64,
                                       /*max_useful_pass_rate=*/0.80);
    LSTableColumnBlock all_null_col = *it_sn.lstable_lazy_cols_[1];
    all_null_col.has_null = true;
    all_null_col.nulls.assign(80, 1U);
    all_null_col.nulls_view = all_null_col.nulls;
    it_sn.lstable_lazy_cols_[1] = &all_null_col;
    it_sn.FilterLSTableSlice(0, 80, &sel);
    EXPECT_TRUE(sel.empty());
    EXPECT_DOUBLE_EQ(rf_slice_null->ObservedPassRate(), 0.0);
    EXPECT_FALSE(rf_slice_null->IsDynamicallyBypassed());

    // Bypassed int/varchar/composite RFs keep exact NULL semantics and leave
    // ObservedPassRate() untouched.
    const double int_pass_before = rf_bypassed->ObservedPassRate();
    auto vf_bypassed = make_bypassed_str_rf("nomatch");
    const double vf_pass_before = vf_bypassed->ObservedPassRate();
    auto cf_bypassed = make_bypassed_str_rf("nomatch");
    const double cf_pass_before = cf_bypassed->ObservedPassRate();
    StringRuntimeFilterBuilder vf_sel_b(/*case_insensitive=*/false);
    vf_sel_b.Observe("Alpha");
    auto vf_sel = vf_sel_b.Build();
    auto rf_sel = MakeExactRf({1, 3});

    TableScanOptions bp_opts;
    bp_opts.projection = std::vector<slot_t>{0};
    bp_opts.key_column = 1;
    bp_opts.runtime_filter = rf_bypassed.get();
    bp_opts.runtime_filter_type = ValueType::kInt64;
    Iterator bp_it = table.BeginFullScan(ro.txn_, bp_opts);
    bp_it.AddExtraRuntimeFilter(rf_sel.get(), 2, ValueType::kInt64);
    bp_it.AddVarcharRuntimeFilter(vf_bypassed.get(), 8);
    bp_it.AddVarcharRuntimeFilter(vf_sel.get(), 8);
    bp_it.AddCompositeRuntimeFilter(cf_bypassed.get(), {1, 2}, {false, false});
    const std::vector<int64_t> got_ls = DrainIntIds(&bp_it, 32);

    std::vector<int64_t> want;
    for (int64_t i = 0; i < 160; ++i) {
      const bool c0_ok = (i % 10 != 0);
      const bool c1_ok = (i % 12 != 0) && ((i % 6 == 1) || (i % 6 == 3));
      const bool s_ok = (i % 7 != 0) && (i % 3 == 0);
      if (c0_ok && c1_ok && s_ok) {
        want.push_back(i);
      }
    }
    EXPECT_EQ(got_ls, want);
    EXPECT_DOUBLE_EQ(rf_bypassed->ObservedPassRate(), int_pass_before);
    EXPECT_DOUBLE_EQ(vf_bypassed->ObservedPassRate(), vf_pass_before);
    EXPECT_DOUBLE_EQ(cf_bypassed->ObservedPassRate(), cf_pass_before);

    ASSERT_SUCCESS(ro.Abort());
  }

  // Compact to TLCS stub and verify parity + bypassed RF preservation.
  {
    auto comp = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(comp, "R7aScanTbl"));
    ASSERT_SUCCESS(comp.PreCommit());
  }
  {
    auto ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ro, "R7aScanTbl"));
    auto rf_bypassed = make_bypassed_int_rf();
    const double int_pass_before = rf_bypassed->ObservedPassRate();
    auto vf_bypassed = make_bypassed_str_rf("nomatch");
    const double vf_pass_before = vf_bypassed->ObservedPassRate();
    auto cf_bypassed = make_bypassed_str_rf("nomatch");
    const double cf_pass_before = cf_bypassed->ObservedPassRate();
    StringRuntimeFilterBuilder vf_sel_b(/*case_insensitive=*/false);
    vf_sel_b.Observe("Alpha");
    auto vf_sel = vf_sel_b.Build();
    auto rf_sel = MakeExactRf({1, 3});

    TableScanOptions bp_opts;
    bp_opts.projection = std::vector<slot_t>{0};
    bp_opts.key_column = 1;
    bp_opts.runtime_filter = rf_bypassed.get();
    bp_opts.runtime_filter_type = ValueType::kInt64;
    Iterator bp_it = table.BeginFullScan(ro.txn_, bp_opts);
    bp_it.AddExtraRuntimeFilter(rf_sel.get(), 2, ValueType::kInt64);
    bp_it.AddVarcharRuntimeFilter(vf_bypassed.get(), 8);
    bp_it.AddVarcharRuntimeFilter(vf_sel.get(), 8);
    bp_it.AddCompositeRuntimeFilter(cf_bypassed.get(), {1, 2}, {false, false});
    const std::vector<int64_t> got_stub = DrainIntIds(&bp_it, 32);

    std::vector<int64_t> want;
    for (int64_t i = 0; i < 160; ++i) {
      const bool c0_ok = (i % 10 != 0);
      const bool c1_ok = (i % 12 != 0) && ((i % 6 == 1) || (i % 6 == 3));
      const bool s_ok = (i % 7 != 0) && (i % 3 == 0);
      if (c0_ok && c1_ok && s_ok) {
        want.push_back(i);
      }
    }
    EXPECT_EQ(got_stub, want);
    EXPECT_DOUBLE_EQ(rf_bypassed->ObservedPassRate(), int_pass_before);
    EXPECT_DOUBLE_EQ(vf_bypassed->ObservedPassRate(), vf_pass_before);
    EXPECT_DOUBLE_EQ(cf_bypassed->ObservedPassRate(), cf_pass_before);

    // RejectsAll fast-exit even alongside bypassed/selective RFs.
    auto rf_rej = MakeRejectAllRf();
    TableScanOptions rej_opts = bp_opts;
    rej_opts.runtime_filter = rf_rej.get();
    Iterator rej_it = table.BeginFullScan(ro.txn_, rej_opts);
    rej_it.AddExtraRuntimeFilter(rf_bypassed.get(), 2, ValueType::kInt64);
    EXPECT_TRUE(DrainIntIds(&rej_it, 32).empty());
    EXPECT_DOUBLE_EQ(rf_bypassed->ObservedPassRate(), int_pass_before);

    ASSERT_SUCCESS(ro.Abort());
  }

  // und:ci + NULL parity with bypassed RFs on LSTable (row-page scan does not
  // enforce varchar RFs).
  {
    auto setup = db_->BeginContext();
    Column ci_col("ci", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema schema(
        "R7aCiRowTbl",
        {Column("id", ValueType::kInt64), Column("k0", ValueType::kInt64),
         Column("k1", ValueType::kInt64), std::move(ci_col)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, "R7aCiRowTbl"));
    for (int64_t i = 0; i < 64; ++i) {
      const Value sv =
          (i % 8 == 0) ? Value() : Value((i % 2 == 0) ? "AlPhA" : "beta");
      ASSERT_SUCCESS(table
                         .Insert(setup.txn_, Row({Value(i), Value(i % 5),
                                                  Value(i % 3), sv}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  {
    auto ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ro, "R7aCiRowTbl"));
    auto rf_bypassed = make_bypassed_int_rf();
    const double int_pass_before = rf_bypassed->ObservedPassRate();
    auto rf_sel = MakeExactRf({1});
    StringRuntimeFilterBuilder ci_b(/*case_insensitive=*/true);
    ci_b.Observe("alpha");
    auto vf_ci = ci_b.Build();
    TableScanOptions opts;
    opts.projection = std::vector<slot_t>{0};
    opts.key_column = 1;
    opts.runtime_filter = rf_bypassed.get();
    opts.runtime_filter_type = ValueType::kInt64;
    Iterator row_it = table.BeginFullScan(ro.txn_, opts);
    row_it.AddExtraRuntimeFilter(rf_sel.get(), 2, ValueType::kInt64);
    const std::vector<int64_t> got_row = DrainIntIds(&row_it, 16);
    std::vector<int64_t> want_row;
    for (int64_t i = 0; i < 64; ++i) {
      if (i % 3 == 1) {
        want_row.push_back(i);
      }
    }
    EXPECT_EQ(got_row, want_row);
    EXPECT_DOUBLE_EQ(rf_bypassed->ObservedPassRate(), int_pass_before);

    ASSERT_NE(BuildLSTableStore(ro.txn_, table), nullptr);
    Iterator it = table.BeginFullScan(ro.txn_, opts);
    it.AddExtraRuntimeFilter(rf_sel.get(), 2, ValueType::kInt64);
    it.AddVarcharRuntimeFilter(vf_ci.get(), 3);
    const std::vector<int64_t> got = DrainIntIds(&it, 16);

    std::vector<int64_t> want;
    for (int64_t i = 0; i < 64; ++i) {
      if ((i % 3 == 1) && (i % 8 != 0) && (i % 2 == 0)) {
        want.push_back(i);
      }
    }
    EXPECT_EQ(got, want);
    EXPECT_DOUBLE_EQ(rf_bypassed->ObservedPassRate(), int_pass_before);

    ASSERT_SUCCESS(ro.Abort());
  }
  {
    auto setup = db_->BeginContext();
    const Schema schema("R7aFastIntTbl", {Column("id", ValueType::kInt64),
                                          Column("k0", ValueType::kInt64),
                                          Column("k1", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(setup, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(setup, "R7aFastIntTbl"));
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_SUCCESS(
          table.Insert(setup.txn_, Row({Value(i), Value(i % 7), Value(i % 4)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }
  {
    auto ro = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db_->GetTable(ro, "R7aFastIntTbl"));
    auto rf_bypassed = make_bypassed_int_rf();
    const double int_pass_before = rf_bypassed->ObservedPassRate();
    auto rf_sel = MakeExactRf({2});
    auto rf_rej = MakeRejectAllRf();
    TableScanOptions opts;
    opts.projection = std::vector<slot_t>{0};
    opts.key_column = 1;
    opts.runtime_filter = rf_bypassed.get();
    opts.runtime_filter_type = ValueType::kInt64;
    Iterator it = table.BeginFullScan(ro.txn_, opts);
    it.AddExtraRuntimeFilter(rf_sel.get(), 2, ValueType::kInt64);
    const std::vector<int64_t> got = DrainIntIds(&it, 16);

    std::vector<int64_t> want;
    for (int64_t i = 0; i < 64; ++i) {
      if (i % 4 == 2) {
        want.push_back(i);
      }
    }
    EXPECT_EQ(got, want);
    EXPECT_DOUBLE_EQ(rf_bypassed->ObservedPassRate(), int_pass_before);

    Iterator rej_it = table.BeginFullScan(ro.txn_, opts);
    rej_it.AddExtraRuntimeFilter(rf_rej.get(), 2, ValueType::kInt64);
    EXPECT_TRUE(DrainIntIds(&rej_it, 16).empty());
    EXPECT_DOUBLE_EQ(rf_bypassed->ObservedPassRate(), int_pass_before);
    ASSERT_SUCCESS(ro.Abort());
  }
}

}  // namespace tinylamb
