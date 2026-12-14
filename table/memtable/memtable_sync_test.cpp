/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0. */

// T4191: Put/Delete with sync=true drain through MemTable::Sync and fire
// durability_fn_, but the Sync run outputs (blob / key-run / row-run /
// generation) are deliberately discarded at those two sites. These tests
// pin the half of the contract callers actually rely on: sync means the
// durability hook ran with a non-empty run before Put/Delete returned;
// and because the run is DISCARDED there, the drained entry is no longer
// visible through the table afterwards. A future sync-to-SortedRun design
// must plumb the outputs through the signature -- it may NOT assume they
// survive here.

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "common/constants.hpp"
#include "common/test_util.hpp"
#include "common/version.hpp"
#include "table/memtable/memtable.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

struct Capture {
  std::vector<char> blob;
  int calls = 0;
};
void CaptureDurability(const char* data, size_t len, void* ctx) {
  auto& capture = *static_cast<Capture*>(ctx);
  capture.blob.assign(data, data + len);
  ++capture.calls;
}

Schema MakeSyncSchema() {
  std::vector<Column> cols;
  cols.emplace_back(ColumnName{"", "id"}, ValueType::kInt64,
                    Constraint{Constraint::kPrimaryKey});
  cols.emplace_back(ColumnName{"", "v"}, ValueType::kInt64);
  return Schema{"syncprobe", std::move(cols), 0, 1};
}

std::string KeyOf(const Schema& sc, int64_t id) {
  return Row{Value(id), Value(int64_t{0})}.EncodeKeyMemcomparableFormat(sc);
}

class MemTableSyncTest : public ::testing::Test {
 protected:
  Capture capture_;
};

TEST_F(MemTableSyncTest, MissingOutputsDoNotDrainOrChangeEntries) {
  const auto schema = MakeSyncSchema();
  MemTable table(schema);
  const Row original({Value(7), Value(42)});
  ASSERT_SUCCESS(table.Put(original));
  std::vector<char> blob;
  std::vector<uint32_t> keys, rows;
  size_t generation = 42;
  const auto key = KeyOf(schema, 7);

  EXPECT_EQ(table.Lookup(key, nullptr), Status::kInvalidArgument);
  EXPECT_EQ(table.Sync(nullptr, &keys, &rows, &generation),
            Status::kInvalidArgument);
  EXPECT_EQ(table.Sync(&blob, nullptr, &rows, &generation),
            Status::kInvalidArgument);
  EXPECT_EQ(table.Sync(&blob, &keys, nullptr, &generation),
            Status::kInvalidArgument);
  EXPECT_EQ(table.Sync(&blob, &keys, &rows, nullptr), Status::kInvalidArgument);

  EXPECT_EQ(generation, 42U);
  const auto value = table.Get(key);
  ASSERT_TRUE(value.HasValue()) << value.GetStatus();
  EXPECT_EQ(value.Value(), original);
  ASSERT_SUCCESS(table.Sync(&blob, &keys, &rows, &generation));
  EXPECT_EQ(keys.size(), 1U);
}

TEST_F(MemTableSyncTest, PutSyncFiresDurabilityHookAndDrainsEntryIntoRun) {
  Schema sc = MakeSyncSchema();
  MemTable mt(sc);
  mt.SetDurabilityCallback(&CaptureDurability, &capture_);
  ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{7}), Value(int64_t{42})},
                        /*sync=*/true));
  EXPECT_EQ(capture_.calls, 1);
  EXPECT_FALSE(capture_.blob.empty());
  // T4191's visible edge: the drain REMOVES the entry from the skiplists
  // and Put/Delete discard the run outputs, so post-sync Lookup sees the
  // entry only through the hook's copy of the blob -- never through the
  // table. Pin that (surprising but current) contract.
  Row out;
  EXPECT_EQ(mt.Lookup(KeyOf(sc, 7), &out), Status::kNotExists);
}

TEST_F(MemTableSyncTest, DeleteSyncFiresDurabilityHook) {
  Schema sc = MakeSyncSchema();
  MemTable mt(sc);
  ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{9}), Value(int64_t{1})}));
  mt.SetDurabilityCallback(&CaptureDurability, &capture_);
  ASSERT_SUCCESS(mt.Delete(KeyOf(sc, 9), /*sync=*/true));
  EXPECT_EQ(capture_.calls, 1);
  // Tombstone drained along with the run (Lookup can no longer observe it,
  // neither as row nor as kDeleted marker): persistence of the delete is
  // entirely the hook's job on this path.
  Row out;
  EXPECT_EQ(mt.Lookup(KeyOf(sc, 9), &out), Status::kNotExists);
}

TEST_F(MemTableSyncTest, SyncFailurePropagatesInsteadOfFalseSuccess) {
  // A durability hook that throws must surface as the Put error, not be
  // masked by the discarded run outputs (the historical shape of T4191).
  struct Thrower {
    static void Boom(const char* /*key*/, size_t /*size*/, void* /*context*/) {
      throw std::runtime_error("disk on fire");
    }
  };
  Schema sc = MakeSyncSchema();
  MemTable mt(sc);
  mt.SetDurabilityCallback(&Thrower::Boom, nullptr);
  const Status st = mt.Put(Row{Value(int64_t{3}), Value(int64_t{3})},
                           /*sync=*/true);
  EXPECT_NE(st, Status::kSuccess);
}

TEST_F(MemTableSyncTest, FailedDurabilityHookKeepsDataForRetry) {
  // If the durability hook throws, the sealed entry must survive so the next
  // Sync can hand it to the hook again. Releasing the arenas first made the
  // failed run unrecoverable (the bytes existed only in the discarded blob).
  struct Thrower {
    static void Boom(const char* /*unused*/, size_t /*unused*/,
                     void* /*unused*/) {
      throw std::runtime_error("disk on fire");
    }
  };
  Schema sc = MakeSyncSchema();
  MemTable mt(sc);
  ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{5}), Value(int64_t{55})}));

  mt.SetDurabilityCallback(&Thrower::Boom, nullptr);
  std::vector<char> blob;
  std::vector<uint32_t> key_run, row_run;
  size_t generation = 0;
  EXPECT_EQ(mt.Sync(&blob, &key_run, &row_run, &generation), Status::kIOError);

  mt.SetDurabilityCallback(&CaptureDurability, &capture_);
  blob.clear();
  key_run.clear();
  row_run.clear();
  ASSERT_SUCCESS(mt.Sync(&blob, &key_run, &row_run, &generation));
  EXPECT_EQ(capture_.calls, 1);
  EXPECT_FALSE(capture_.blob.empty());
  EXPECT_FALSE(blob.empty());
}

// Issue 2525: Snapshot(V) must resolve the version that was current at the
// pinned read version even when the key was rewritten several times within
// one pending generation.  Before the fix the second Put overwrote the first
// in place, so a reader pinned at the intermediate version reported the key
// missing.
TEST(MemTableVersionTest, SnapshotResolvesIntermediateVersions) {
  Schema sc = MakeSyncSchema();
  MemTable mt(sc);
  mt.SetGlobalVersionMode(true);
  // Reserve the current counter so the two Puts land on v1 and v2 exactly.
  const uint64_t v0 = NextGlobalVersion();
  const uint64_t v1 = v0 + 1;
  const uint64_t v2 = v0 + 2;
  ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{7}), Value(int64_t{100})}));
  ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{7}), Value(int64_t{200})}));

  const auto at_v2 = mt.Snapshot(v2);
  ASSERT_EQ(at_v2.size(), 1U);
  EXPECT_FALSE(at_v2[0].second.is_deleted);
  EXPECT_EQ(at_v2[0].second.row[1], Value(int64_t{200}));

  // The regression itself: pinned at v1 the intermediate write must be
  // served, not dropped behind the newer invisible one.
  const auto at_v1 = mt.Snapshot(v1);
  ASSERT_EQ(at_v1.size(), 1U);
  EXPECT_FALSE(at_v1[0].second.is_deleted);
  EXPECT_EQ(at_v1[0].second.row[1], Value(int64_t{100}));

  // Pinned before both writes: nothing visible.
  EXPECT_TRUE(mt.Snapshot(v0).empty());

  // A tombstone is a version too: pinned before the delete the row must
  // still come back, at the delete version the tombstone collapses.
  const uint64_t v3 = v2 + 1;
  ASSERT_SUCCESS(mt.Delete(KeyOf(sc, 7)));
  const auto before_delete = mt.Snapshot(v2);
  ASSERT_EQ(before_delete.size(), 1U);
  EXPECT_FALSE(before_delete[0].second.is_deleted);
  EXPECT_EQ(before_delete[0].second.row[1], Value(int64_t{200}));
  const auto at_delete = mt.Snapshot(v3);
  ASSERT_EQ(at_delete.size(), 1U);
  EXPECT_TRUE(at_delete[0].second.is_deleted);

  // Sync collapses history to the newest state (the chain is pending-only).
  std::vector<char> blob;
  std::vector<uint32_t> key_run;
  std::vector<uint32_t> row_run;
  size_t generation = 0;
  ASSERT_SUCCESS(mt.Sync(&blob, &key_run, &row_run, &generation));
  EXPECT_TRUE(mt.Snapshot().empty());
}

TEST(MemTableVersionTest, UnversionedModeStillReplacesInPlace) {
  Schema sc = MakeSyncSchema();
  MemTable mt(sc);  // global-version mode off: versions stay 0
  ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{7}), Value(int64_t{100})}));
  ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{7}), Value(int64_t{200})}));
  const auto snap = mt.Snapshot();
  ASSERT_EQ(snap.size(), 1U);
  EXPECT_EQ(snap[0].second.row[1], Value(int64_t{200}));
}

TEST(MemTableVersionTest, PendingHistoryIsCappedPerKey) {
  Schema sc = MakeSyncSchema();
  MemTable mt(sc);
  mt.SetGlobalVersionMode(true);
  const uint64_t v0 = NextGlobalVersion();
  constexpr int kPuts = 20;
  for (int i = 0; i < kPuts; ++i) {
    ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{7}), Value(int64_t{i})}));
  }
  // The newest write plus the 16 retained older versions = v20 down to v4.
  const auto oldest_kept = mt.Snapshot(v0 + 4);
  ASSERT_EQ(oldest_kept.size(), 1U);
  EXPECT_EQ(oldest_kept[0].second.row[1], Value(int64_t{3}));
  // v3 fell off the cap: pinned there, the key is no longer answerable.
  EXPECT_TRUE(mt.Snapshot(v0 + 3).empty());
}

TEST(MemTableValidationTest, PutRejectsNestedInvalidArrayElementTag) {
  Schema sc("arr_tbl",
            {Column("k", ValueType::kInt64), Column("a", ValueType::kArray)});
  MemTable mt(sc);
  Value bad_elem;
  // Intentional invalid enum tag to test validation rejects out-of-range tags.
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  bad_elem.type = static_cast<ValueType>(99);
  Row bad_row{Value(int64_t{7}), Value::Array({bad_elem}, "INT64")};

  EXPECT_NE(mt.Put(bad_row, /*sync=*/true), Status::kSuccess);
  EXPECT_NE(mt.Put(bad_row, /*sync=*/false), Status::kSuccess);
  EXPECT_EQ(mt.Size(), 0U);

  ASSERT_SUCCESS(mt.Put(
      Row{Value(int64_t{8}), Value::Array({Value(int64_t{42})}, "INT64")},
      /*sync=*/false));
  std::vector<char> blob;
  std::vector<uint32_t> key_run;
  std::vector<uint32_t> row_run;
  size_t generation = 0;

  ASSERT_SUCCESS(mt.Sync(&blob, &key_run, &row_run, &generation));
  EXPECT_EQ(key_run.size(), 1U);
}

TEST(MemTableValidationTest, PutAcceptsBytesCellsAndRejectsOversizedBytes) {
  Schema sc("bytes_tbl",
            {Column("k", ValueType::kInt64), Column("b", ValueType::kBytes)});
  MemTable mt(sc);
  const std::string raw_payload(
      "\x00\x01\xff"
      "abc",
      6);
  const std::string oversized(
      static_cast<size_t>(std::numeric_limits<bin_size_t>::max()) + 1, 'x');

  ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{1}), Value::Bytes(raw_payload)},
                        /*sync=*/false));
  ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{2}), Value()}, /*sync=*/false));
  EXPECT_EQ(mt.Put(Row{Value(int64_t{3}), Value::Bytes(oversized)},
                   /*sync=*/false),
            Status::kTooBigData);
  std::vector<char> blob;
  std::vector<uint32_t> key_run;
  std::vector<uint32_t> row_run;
  size_t generation = 0;

  ASSERT_SUCCESS(mt.Sync(&blob, &key_run, &row_run, &generation));
  EXPECT_EQ(key_run.size(), 2U);
  EXPECT_EQ(row_run.size(), 2U);
}

TEST_F(MemTableSyncTest, SkipListClearIsNoexceptAndReusesLazily) {
  static_assert(
      noexcept(std::declval<SkipList&>().Clear()),
      "SkipList::Clear must be noexcept so ~SkipList cannot terminate");

  SkipList list;
  EXPECT_TRUE(list.Empty());
  EXPECT_FALSE(list.Begin().Valid());
  EXPECT_EQ(list.Find("k1"), nullptr);

  list.Clear();
  EXPECT_TRUE(list.Empty());
  EXPECT_EQ(list.Find("k1"), nullptr);

  ASSERT_TRUE(list.Upsert("k1", RowEntry{Row{Value(int64_t{1})}, false, 0}));
  ASSERT_TRUE(list.Upsert("k2", RowEntry{Row{Value(int64_t{2})}, false, 0}));
  EXPECT_EQ(list.Size(), 2U);
  ASSERT_NE(list.Find("k2"), nullptr);

  list.Clear();
  EXPECT_TRUE(list.Empty());
  EXPECT_EQ(list.Size(), 0U);
  EXPECT_FALSE(list.Begin().Valid());
  EXPECT_EQ(list.Find("k1"), nullptr);

  ASSERT_TRUE(list.Upsert("k3", RowEntry{Row{Value(int64_t{3})}, false, 0}));
  EXPECT_EQ(list.Size(), 1U);
  ASSERT_NE(list.Find("k3"), nullptr);
  EXPECT_EQ(list.Find("k3")->row[0], Value(int64_t{3}));
}

TEST_F(MemTableSyncTest, PutAcceptsTopLevelStructAndNumericCells) {
  std::vector<Column> cols;
  cols.emplace_back(ColumnName{"", "id"}, ValueType::kInt64,
                    Constraint{Constraint::kPrimaryKey});
  cols.emplace_back(ColumnName{"", "st"}, ValueType::kStruct);
  cols.emplace_back(ColumnName{"", "num"}, ValueType::kNumeric);
  Schema sc("struct_num_tbl", std::move(cols), 0, 1);
  MemTable mt(sc);

  const Value st_val = Value::Struct({{"a", Value(int64_t{7})}});
  const Value num_val = Value::Numeric(Numeric128::FromInt64(123));

  ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{1}), st_val, num_val},
                        /*sync=*/false));
  std::vector<char> blob;
  std::vector<uint32_t> key_run;
  std::vector<uint32_t> row_run;
  size_t generation = 0;

  ASSERT_SUCCESS(mt.Sync(&blob, &key_run, &row_run, &generation));
  EXPECT_EQ(key_run.size(), 1U);
  EXPECT_EQ(row_run.size(), 1U);
}

TEST_F(MemTableSyncTest,
       DurabilityCallbackReconfiguresAndRejectsReentrantSyncWithoutDeadlock) {
  MemTable mt(MakeSyncSchema());
  struct ReentrantCtx {
    MemTable* mt{nullptr};
    Status nested_status{Status::kSuccess};
    int calls{0};
  } ctx{.mt = &mt};

  auto hook = [](const char*, size_t, void* raw) {
    auto* c = static_cast<ReentrantCtx*>(raw);
    ++c->calls;
    c->mt->SetDurabilityCallback(nullptr, nullptr);
    std::vector<char> b;
    std::vector<uint32_t> kr;
    std::vector<uint32_t> rr;
    size_t gen = 0;
    c->nested_status = c->mt->Sync(&b, &kr, &rr, &gen);
  };
  mt.SetDurabilityCallback(hook, &ctx);
  ASSERT_SUCCESS(mt.Put(Row{Value(int64_t{1}), Value("hello")},
                        /*sync=*/false));

  std::vector<char> blob;
  std::vector<uint32_t> key_run;
  std::vector<uint32_t> row_run;
  size_t generation = 0;
  ASSERT_SUCCESS(mt.Sync(&blob, &key_run, &row_run, &generation));

  EXPECT_EQ(ctx.calls, 1);
  EXPECT_EQ(ctx.nested_status.GetCode(), StatusCode::kConflicts);
}

TEST_F(MemTableSyncTest, ConcurrentPutAndSyncPreservesAllUniqueKeys) {
  constexpr int kThreads = 4;
  constexpr int kKeysPerThread = 64;
  MemTable mt(MakeSyncSchema());
  std::atomic<size_t> drained_keys{0};
  std::atomic<bool> writers_done{false};

  std::vector<std::thread> writers;
  writers.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    writers.emplace_back([&, t] {
      for (int i = 0; i < kKeysPerThread; ++i) {
        const int64_t id = static_cast<int64_t>(t * kKeysPerThread + i);
        ASSERT_SUCCESS(mt.Put(Row{Value(id), Value(id * 10)}));
      }
    });
  }
  std::thread syncer([&] {
    std::vector<char> blob;
    std::vector<uint32_t> key_run;
    std::vector<uint32_t> row_run;
    size_t gen = 0;
    while (!writers_done.load(std::memory_order_acquire)) {
      ASSERT_SUCCESS(mt.Sync(&blob, &key_run, &row_run, &gen));
      drained_keys.fetch_add(key_run.size(), std::memory_order_relaxed);
      if (key_run.empty()) {
        std::this_thread::yield();
      }
    }
  });
  for (std::thread& w : writers) {
    w.join();
  }
  writers_done.store(true, std::memory_order_release);
  syncer.join();
  std::vector<char> blob;
  std::vector<uint32_t> key_run;
  std::vector<uint32_t> row_run;
  size_t gen = 0;
  ASSERT_SUCCESS(mt.Sync(&blob, &key_run, &row_run, &gen));
  drained_keys.fetch_add(key_run.size(), std::memory_order_relaxed);

  EXPECT_EQ(drained_keys.load(),
            static_cast<size_t>(kThreads * kKeysPerThread));
}

}  // namespace
}  // namespace tinylamb
