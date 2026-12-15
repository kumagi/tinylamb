/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// FlatIntKeyMap (executor/detail/flat_int_key_map.hpp): the open-addressing
// int64 -> T table under the grouped-aggregate fast paths.  The contract under
// test: TryEmplace inserts once and finds forever after, Grow preserves every
// group (and invalidates outstanding value pointers, which callers must treat
// as per-call), and ForEach sees exactly the inserted set.
#include "executor/detail/flat_int_key_map.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <new>
#include <set>
#include <thread>
#include <vector>

namespace tinylamb {

TEST(FlatIntKeyMapTest, EmplaceInsertsOnceAndFindsAfterwards) {
  relational_detail::FlatIntKeyMap<int64_t> map;
  bool inserted = false;
  int64_t* first = map.TryEmplace(42, &inserted);
  ASSERT_NE(first, nullptr);
  EXPECT_TRUE(inserted);
  *first = 7;
  bool reinserted = true;
  int64_t* again = map.TryEmplace(42, &reinserted);
  EXPECT_FALSE(reinserted);
  EXPECT_EQ(*again, 7);
}

TEST(FlatIntKeyMapTest, GrowPreservesEveryGroup) {
  relational_detail::FlatIntKeyMap<size_t> map;
  const int kKeys = 5000;  // forces several x4 growths from the 16-slot start
  std::set<int64_t> keys;
  for (int i = 0; i < kKeys; ++i) {
    const int64_t key = (static_cast<int64_t>(i) * 7919) - 1000000;
    keys.insert(key);
    bool inserted = false;
    *map.TryEmplace(key, &inserted) = static_cast<size_t>(i);
    EXPECT_TRUE(inserted) << "key " << key << " reported already present";
  }
  size_t visited = 0;
  std::set<int64_t> seen;
  map.ForEach([&](int64_t key, size_t) {
    ++visited;
    seen.insert(key);
  });
  EXPECT_EQ(visited, keys.size());
  EXPECT_EQ(seen, keys);
  // After growth every lookup still resolves to the stored value.
  for (int i = 0; i < kKeys; ++i) {
    const int64_t key = (static_cast<int64_t>(i) * 7919) - 1000000;
    bool inserted = true;
    const size_t* found = map.TryEmplace(key, &inserted);
    ASSERT_FALSE(inserted);
    EXPECT_EQ(*found, static_cast<size_t>(i));
  }
}

TEST(FlatIntKeyMapTest, ExtremeKeysAndCollisionsStayDistinct) {
  relational_detail::FlatIntKeyMap<int64_t> map;
  const std::vector<int64_t> extremes = {
      std::numeric_limits<int64_t>::min(), -1, 0, 1,
      std::numeric_limits<int64_t>::max(),
  };
  for (const int64_t key : extremes) {
    bool inserted = false;
    *map.TryEmplace(key, &inserted) = key;
    EXPECT_TRUE(inserted);
  }
  // Sequential keys from one field share high hash bits; the splitmix final
  // must still separate them.
  for (int64_t key = 1000; key < 1100; ++key) {
    bool inserted = false;
    *map.TryEmplace(key, &inserted) = key * 3;
    EXPECT_TRUE(inserted);
  }
  size_t total = 0;
  map.ForEach([&](int64_t key, int64_t value) {
    const bool extreme = key == std::numeric_limits<int64_t>::min() ||
                         key == std::numeric_limits<int64_t>::max() ||
                         key == -1 || key == 0 || key == 1;
    EXPECT_EQ(value, extreme ? key : key * 3);
    ++total;
  });
  EXPECT_EQ(total, extremes.size() + 100U);
}

TEST(FlatIntKeyMapTest, PrefetchOnEmptyAndFreshMapsIsSafe) {
  // Prefetch forms an address inside the slot vector; on a never-grown map
  // that vector is still empty, and the prefetch must degrade to a no-op
  // instead of forming an out-of-range element.
  relational_detail::FlatIntKeyMap<uint64_t> fresh;
  fresh.Prefetch(42);
  bool inserted = false;
  *fresh.TryEmplace(42, &inserted) = 1;
  EXPECT_TRUE(inserted);
  // Prefetching after growth exercises the populated path too.
  fresh.Prefetch(43);
  inserted = false;
  *fresh.TryEmplace(43, &inserted) = 2;
  EXPECT_TRUE(inserted);
  EXPECT_EQ(*fresh.TryEmplace(42, &inserted), 1U);
  EXPECT_FALSE(inserted);
}

TEST(FlatIntKeyMapTest, ForEachOnEmptyMapVisitsNothing) {
  relational_detail::FlatIntKeyMap<int64_t> map;
  size_t visited = 0;
  map.ForEach([&](int64_t, int64_t) { ++visited; });
  EXPECT_EQ(visited, 0U);
}

TEST(FlatIntKeyMapTest, TryEmplaceExistingKeyAtLoadBoundaryDoesNotGrow) {
  relational_detail::FlatIntKeyMap<uint32_t> map;
  for (int64_t k = 0; k < 11; ++k) {
    bool inserted = false;
    *map.TryEmplace(k, &inserted) = static_cast<uint32_t>(k);
    ASSERT_TRUE(inserted);
  }
  const size_t bytes_before = map.AllocatedBytes();

  bool inserted = true;
  uint32_t* val = map.TryEmplace(5, &inserted);

  ASSERT_NE(val, nullptr);
  EXPECT_FALSE(inserted);
  EXPECT_EQ(*val, 5U);
  EXPECT_EQ(map.Size(), 11U);
  EXPECT_EQ(map.AllocatedBytes(), bytes_before);
}

namespace {
struct ThrowingValue {
  static inline bool armed = false;
  int64_t payload{0};
  ThrowingValue() {
    if (armed) {
      throw std::bad_alloc();
    }
  }
  explicit ThrowingValue(int64_t v) noexcept : payload(v) {}
  ThrowingValue(ThrowingValue&&) noexcept = default;
  ThrowingValue& operator=(ThrowingValue&&) noexcept = default;
  ThrowingValue(const ThrowingValue&) = default;
  ThrowingValue& operator=(const ThrowingValue&) = default;
  ~ThrowingValue() = default;
};
}  // namespace

TEST(FlatIntKeyMapTest, GrowToFailurePreservesExistingEntries) {
  ThrowingValue::armed = false;
  relational_detail::FlatIntKeyMap<ThrowingValue> map;
  for (int64_t k = 0; k < 11; ++k) {
    bool inserted = false;
    map.TryEmplace(k, &inserted)->payload = k * 10;
    ASSERT_TRUE(inserted);
  }

  ThrowingValue::armed = true;
  EXPECT_THROW((void)map.TryEmplace(11), std::bad_alloc);
  ThrowingValue::armed = false;

  EXPECT_EQ(map.Size(), 11U);
  size_t visited = 0;
  map.ForEach([&](int64_t k, const ThrowingValue& v) {
    EXPECT_EQ(v.payload, k * 10);
    ++visited;
  });
  EXPECT_EQ(visited, 11U);
  for (int64_t k = 0; k < 11; ++k) {
    const ThrowingValue* found = map.Find(k);
    ASSERT_NE(found, nullptr) << "key " << k;
    EXPECT_EQ(found->payload, k * 10);
  }
}

TEST(FlatIntSetTest, InsertWithoutReservationKeepsAllMembers) {
  relational_detail::FlatIntSet set;

  for (int64_t i = 0; i < 100; ++i) {
    set.Insert(2 * i);
    set.Insert(2 * i);
  }

  EXPECT_EQ(set.Size(), 100U);
  for (int64_t i = 0; i < 200; ++i) {
    EXPECT_EQ(set.Contains(i), i % 2 == 0);
  }
}

TEST(FlatIntSetTest, DenseBuildPublishesAfterFinalizeAtInt64Minimum) {
  constexpr auto lo = std::numeric_limits<int64_t>::min();
  relational_detail::FlatIntSet set;
  ASSERT_TRUE(set.TryReserveDense(lo, lo + 10));

  set.InsertDenseAtomic(lo);
  set.InsertDenseAtomic(lo + 5);
  set.InsertDenseAtomic(lo + 11);
  set.FinalizeDenseBounds();

  EXPECT_TRUE(set.DenseOverflowed());
  EXPECT_EQ(set.Size(), 2U);
  EXPECT_TRUE(set.Contains(lo));
  EXPECT_TRUE(set.Contains(lo + 5));
  EXPECT_FALSE(set.Contains(lo + 11));
}

TEST(FlatIntSetTest, ConcurrentInsertPublishesAtomicBounds) {
  // Insert used to update has_bounds_/min_key_/max_key_ with plain reads and
  // writes. Several workers could both take the "first insert" branch and
  // overwrite each other's extreme key, leaving Contains' range gate blind to
  // members that were actually inserted.
  constexpr int64_t kKeys = 4096;
  constexpr int kWorkers = 8;
  constexpr int kKeysPerWorker = static_cast<int>(kKeys / kWorkers);
  relational_detail::FlatIntSet set;
  ASSERT_TRUE(set.TryReserveDense(0, kKeys - 1));
  std::vector<std::jthread> workers;
  workers.reserve(kWorkers);
  for (int w = 0; w < kWorkers; ++w) {
    workers.emplace_back([&, w] {
      // Half the workers insert their slice ascending, half descending, so the
      // first-insert and min/max-merge branches race with each other.
      for (int i = 0; i < kKeysPerWorker; ++i) {
        const int64_t key = (w % 2 == 0)
                                ? w + (kWorkers * i)
                                : w + (kWorkers * (kKeysPerWorker - 1 - i));
        set.Insert(key);
      }
    });
  }
  workers.clear();  // join every writer before probing
  ASSERT_TRUE(set.HasBounds());
  EXPECT_EQ(set.MinKey(), int64_t{0});
  EXPECT_EQ(set.MaxKey(), kKeys - 1);
  EXPECT_EQ(set.Size(), static_cast<size_t>(kKeys));
  for (int64_t key = 0; key < kKeys; ++key) {
    EXPECT_TRUE(set.Contains(key)) << "key " << key;
  }
  EXPECT_FALSE(set.Contains(-1));
  EXPECT_FALSE(set.Contains(kKeys));
}

TEST(FlatIntSetTest, ConcurrentHashModeInsertPublishesAllMembers) {
  constexpr int64_t kKeys = 4096;
  constexpr int kWorkers = 8;
  constexpr int kKeysPerWorker = static_cast<int>(kKeys / kWorkers);
  relational_detail::FlatIntSet set;
  set.Reserve(static_cast<size_t>(kKeys));

  std::vector<std::jthread> workers;
  workers.reserve(kWorkers);
  for (int w = 0; w < kWorkers; ++w) {
    workers.emplace_back([&, w] {
      for (int i = 0; i < kKeysPerWorker; ++i) {
        const int64_t key =
            (static_cast<int64_t>(w) + (static_cast<int64_t>(kWorkers) * i)) *
            100003LL;
        set.Insert(key);
        set.Insert(key);
      }
    });
  }
  workers.clear();

  ASSERT_TRUE(set.HasBounds());
  EXPECT_EQ(set.Size(), static_cast<size_t>(kKeys));
  for (int64_t idx = 0; idx < kKeys; ++idx) {
    EXPECT_TRUE(set.Contains(idx * 100003LL)) << "idx " << idx;
  }
  EXPECT_FALSE(set.Contains(1));
}

}  // namespace tinylamb
