/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// WorkTableIndex (executor/detail/work_table_index.hpp): the hash index the
// recursive CTE loop uses for UNION (DISTINCT) dedupe.  The contract under
// test: one Insert per new row, a repeat is reported as a duplicate and not
// stored twice, and the peer rule is the DISTINCT rule (NaN collapses, -0.0
// equals +0.0, NULL equals NULL, width matters) -- so a recursive UNION
// DISTINCT and a top-level DISTINCT agree on which rows are duplicates.
#include "executor/detail/work_table_index.hpp"

#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <mutex>
#include <string>
#include <vector>

#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

Row MakeRow(std::vector<Value> values) { return Row(std::move(values)); }

// WorkTableIndexStats() is a process singleton; tests taking before/after
// deltas must not overlap with any other test touching those counters.
std::mutex& WorkTableStatsMutex() {
  static std::mutex mutex;
  return mutex;
}

}  // namespace

TEST(WorkTableIndexTest, InsertReportsNewRowsOnce) {
  relational_detail::WorkTableIndex index;
  EXPECT_TRUE(index.Insert(MakeRow({Value(int64_t{1})})));
  EXPECT_FALSE(index.Insert(MakeRow({Value(int64_t{1})})));
  EXPECT_TRUE(index.Insert(MakeRow({Value(int64_t{2})})));
  EXPECT_EQ(index.size(), 2U);
  EXPECT_TRUE(index.Contains(MakeRow({Value(int64_t{2})})));
  EXPECT_FALSE(index.Contains(MakeRow({Value(int64_t{3})})));
}

TEST(WorkTableIndexTest, ZeroWidthRowsAreOnePeer) {
  // `SELECT` with no columns produces a zero-width row; every round yields the
  // same row, so UNION DISTINCT must see it once instead of looping.
  relational_detail::WorkTableIndex index;
  EXPECT_TRUE(index.Insert(Row{}));
  EXPECT_FALSE(index.Insert(Row{}));
  EXPECT_EQ(index.size(), 1U);
}

TEST(WorkTableIndexTest, WidthAndTypeSeparateRows) {
  relational_detail::WorkTableIndex index;
  EXPECT_TRUE(index.Insert(MakeRow({Value(int64_t{1})})));
  // Same bit pattern, different width.
  EXPECT_TRUE(index.Insert(MakeRow({Value(int64_t{1}), Value(int64_t{0})})));
  // Same underlying numeric value collapses across INT64/FLOAT64 (matching
  // CompareForOrderBy and std::hash<Value>).
  EXPECT_FALSE(index.Insert(MakeRow({Value(1.0)})));
  // Different type families remain separate peers.
  EXPECT_TRUE(index.Insert(MakeRow({Value("1")})));
  EXPECT_TRUE(index.Insert(MakeRow({Value::Date("1970-01-02")})));
  EXPECT_FALSE(index.Insert(MakeRow({Value(int64_t{1})})));
}

TEST(WorkTableIndexTest, NaNAndNegativeZeroCollapseLikeDistinct) {
  relational_detail::WorkTableIndex index;
  EXPECT_TRUE(index.Insert(MakeRow({Value(std::nan(""))})));
  EXPECT_FALSE(index.Insert(MakeRow({Value(std::nan(""))})));
  // -0.0 and +0.0 are peers for DISTINCT/GROUP BY.
  EXPECT_TRUE(index.Insert(MakeRow({Value(0.0)})));
  EXPECT_FALSE(index.Insert(MakeRow({Value(-0.0)})));
  EXPECT_TRUE(index.Insert(MakeRow({Value(1.0)})));
  EXPECT_EQ(index.size(), 3U);
}

TEST(WorkTableIndexTest, NullEqualsNull) {
  relational_detail::WorkTableIndex index;
  EXPECT_TRUE(index.Insert(MakeRow({Value(), Value(int64_t{1})})));
  EXPECT_FALSE(index.Insert(MakeRow({Value(), Value(int64_t{1})})));
  // NULL and 0 are different peers.
  EXPECT_TRUE(index.Insert(MakeRow({Value(), Value(int64_t{0})})));
  EXPECT_EQ(index.size(), 2U);
}

TEST(WorkTableIndexTest, CaseInsensitiveCollationFoldsLikeDistinct) {
  // A collated VARCHAR pair is one DISTINCT peer, so the hash has to fold the
  // same way: otherwise 'a' and 'A' land in different buckets and the index
  // never compares them.
  relational_detail::WorkTableIndex index;
  const Value lower = Value("a").WithCollation(
      static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Value upper = Value("A").WithCollation(
      static_cast<uint8_t>(Collation::kCaseInsensitive));
  EXPECT_TRUE(index.Insert(MakeRow({lower})));
  EXPECT_FALSE(index.Insert(MakeRow({upper})));
  EXPECT_EQ(index.size(), 1U);
  // Binary collation keeps them apart.
  relational_detail::WorkTableIndex binary;
  EXPECT_TRUE(binary.Insert(MakeRow({Value("a")})));
  EXPECT_TRUE(binary.Insert(MakeRow({Value("A")})));
}

TEST(WorkTableIndexTest, StreamingFoldedHashMatchesMaterializedFold) {
  // T3752: WorkTableRowHash folds byte-wise into the hash instead of
  // materializing FoldCaseForCollation per cell.  The streaming helper must
  // be a function of the folded bytes: hash(s) == hash(fold(s)) for every
  // sample, and distinct folded texts stay distinct.
  for (std::string_view s :
       {"", "abc", "ABC", "MiXeD-CaSe 42", "0123456789", "ünïcode Ä"}) {
    EXPECT_EQ(HashFoldedForCollation(s),
              HashFoldedForCollation(FoldCaseForCollation(s)))
        << "for " << s;
  }
  EXPECT_EQ(HashFoldedForCollation("AbC"), HashFoldedForCollation("aBC"));
  EXPECT_NE(HashFoldedForCollation("abc"), HashFoldedForCollation("abd"));
  relational_detail::WorkTableRowHash hash;
  EXPECT_EQ(hash(MakeRow({Value("AbC")})), hash(MakeRow({Value("aBC")})));
}

TEST(WorkTableIndexTest, CountersOnlyPublishWhenEnabled) {
  // Top-level DISTINCT shares the class but must not touch the counters (hot
  // path); only the recursive loop opts in.
  std::scoped_lock lock(WorkTableStatsMutex());
  relational_detail::WorkTableIndexCounters& counters =
      relational_detail::WorkTableIndexStats();
  const uint64_t inserts_before = counters.inserts.load();
  relational_detail::WorkTableIndex index;
  index.Insert(MakeRow({Value(int64_t{9})}));
  EXPECT_EQ(counters.inserts.load(), inserts_before);
}

TEST(WorkTableIndexTest, CountersTrackInsertsAndDuplicates) {
  std::scoped_lock lock(WorkTableStatsMutex());
  relational_detail::WorkTableIndexCounters& counters =
      relational_detail::WorkTableIndexStats();
  const uint64_t inserts_before = counters.inserts.load();
  const uint64_t duplicates_before = counters.duplicates.load();
  {
    relational_detail::WorkTableIndex index(/*count_stats=*/true);
    index.Insert(MakeRow({Value(int64_t{7})}));
    index.Insert(MakeRow({Value(int64_t{7})}));
    index.Insert(MakeRow({Value(int64_t{8})}));
    // Batched locally until FlushStats() or destruction.
    EXPECT_EQ(counters.inserts.load(), inserts_before);
    index.FlushStats();
    EXPECT_EQ(counters.inserts.load() - inserts_before, 3U);
    EXPECT_EQ(counters.duplicates.load() - duplicates_before, 1U);
    index.Insert(MakeRow({Value(int64_t{8})}));
  }
  EXPECT_EQ(counters.inserts.load() - inserts_before, 4U);
  EXPECT_EQ(counters.duplicates.load() - duplicates_before, 2U);
}

TEST(WorkTableIndexTest, DeduplicatesNativeTemporalTypes) {
  relational_detail::WorkTableIndex index;
  const std::vector<Value> distinct_values{
      Value(),
      Value::Timestamp({-1, 0, 0}),
      Value::Timestamp({-1, 999'999'999, 0}),
      Value::Timestamp({0, 0, 0}),
      Value::Datetime({-1, 0, 0}),
      Value::Datetime({-1, 999'999'999, 0}),
      Value::TimeFromNanos(kTimeMinNanos),
      Value::TimeFromNanos(kTimeMaxNanos),
      Value::Interval({-1, 2, -3}),
      Value::Interval({0, 1, 0}),
      Value("0-0 1 0:0:0").WithInterval(),
  };

  for (const Value& v : distinct_values) {
    EXPECT_TRUE(index.Insert(MakeRow({v}))) << v.AsString();
    EXPECT_FALSE(index.Insert(MakeRow({v}))) << v.AsString();
  }

  EXPECT_EQ(index.size(), distinct_values.size());
}

}  // namespace tinylamb
