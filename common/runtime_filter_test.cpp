/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Unit tests for the sound runtime ("dynamic") join filters in
// common/runtime_filter.hpp.
//
// The whole feature rests on ONE property: `Reject(k) == true` implies no
// build row carries an equal non-NULL key `k`.  A Bloom false positive is
// allowed (the key then goes through the real join); a false negative is not.
// Every test below therefore checks membership against an independent oracle
// rather than against the filter's own bookkeeping.
#include "common/runtime_filter.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <ranges>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/query_parallelism.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"

namespace tinylamb {
namespace {

constexpr int64_t kMinI64 = std::numeric_limits<int64_t>::min();
constexpr int64_t kMaxI64 = std::numeric_limits<int64_t>::max();

// The build key set a probe key is tested against.
std::set<int64_t> Oracle(const RuntimeFilterGroup& group,
                         const std::vector<int64_t>& probe) {
  std::set<int64_t> out;
  for (const int64_t key : probe) {
    if (!group.Reject(key)) {
      out.insert(key);
    }
  }
  return out;
}

std::shared_ptr<const RuntimeFilterGroup> ExactOf(
    const std::vector<int64_t>& keys) {
  RuntimeFilterBuilder builder;
  for (const int64_t key : keys) {
    builder.Observe(key);
  }
  return builder.Build();
}

TEST(QueryParallelismBudgetTest, AdmissionSharesCpuAndRestoresNestedScopes) {
  EXPECT_EQ(QueryParallelWorkerLimit(8), 8U);
  std::atomic<size_t> active{4};
  {
    ScopedQueryParallelismBudget outer(&active, 8);
    EXPECT_EQ(QueryParallelWorkerLimit(8), 2U);
    active.store(16);
    EXPECT_EQ(QueryParallelWorkerLimit(8), 1U);
    {
      ScopedQueryParallelismBudget nested(nullptr, 1);
      EXPECT_EQ(QueryParallelWorkerLimit(8), 8U);
    }
    EXPECT_EQ(QueryParallelWorkerLimit(8), 1U);
    active.store(1);
    EXPECT_EQ(QueryParallelWorkerLimit(8), 8U);
    std::thread independent([] { EXPECT_EQ(QueryParallelWorkerLimit(8), 8U); });
    independent.join();
  }
  EXPECT_EQ(QueryParallelWorkerLimit(8), 8U);
}

TEST(QueryParallelismBudgetTest,
     MixedWorkUsesRequestParallelismBeforeAnalyticTeams) {
  std::atomic<size_t> pending{4}, reads{1};
  ScopedQueryParallelismBudget budget(&pending, 8, &reads);
  // 3 writers + 1 read across 8 slots -> (8 - 3) / 1 = 5.
  EXPECT_EQ(QueryParallelWorkerLimit(8), 5U);
  pending.store(16);
  EXPECT_EQ(QueryParallelWorkerLimit(8), 1U);
  pending.store(1);
  EXPECT_EQ(QueryParallelWorkerLimit(8), 8U);
  pending.store(2);
  // 1 writer + 1 read across 8 slots -> (8 - 1) / 1 = 7.
  EXPECT_EQ(QueryParallelWorkerLimit(8), 7U);
  reads.store(2);
  EXPECT_EQ(QueryParallelWorkerLimit(8), 4U);
  pending.store(4);
  // 2 writers + 2 reads across 8 slots -> (8 - 2) / 2 = 3.
  EXPECT_EQ(QueryParallelWorkerLimit(8), 3U);
  EXPECT_EQ(QueryParallelWorkerLimit(2), 2U);
}

TEST(RuntimeFilterTest, WideDenseDomainKeepsHolesNullsAndRangeBoundaries) {
  for (int64_t base : {int64_t{-60000000}, int64_t{0}}) {
    RuntimeFilterBuilder builder;
    std::vector<int64_t> keys;
    keys.reserve(60001);
    for (int64_t i = 0; i <= 60000; ++i) {
      keys.push_back(base + (i * 1000));
      builder.Observe(keys.back());
      builder.Observe(keys.back());
    }
    builder.ObserveNull();
    const auto group = builder.Build();
    ASSERT_NE(group, nullptr);
    ASSERT_TRUE(group->has_dense_bits());
    EXPECT_EQ(group->DistinctKeys(), keys.size());
    for (int64_t key : keys) {
      EXPECT_FALSE(group->Reject(key));
      EXPECT_TRUE(group->Reject(key + 1));
      EXPECT_FALSE(group->RejectRange(key - 1, key));
      EXPECT_TRUE(group->RejectRange(key + 1, key + 63));
    }
    EXPECT_TRUE(group->RejectRange(base - 1000, base - 1));
    EXPECT_TRUE(group->RejectRange(base + 60000001, base + 60000100));
  }
}

TEST(RuntimeFilterTest, ExactKeyEnclosureKeepsConjunctiveMembership) {
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(std::make_unique<ExactSetRuntimeFilter>(
      std::vector<int64_t>{1, 3, 5, 7}));
  parts.push_back(
      std::make_unique<ExactSetRuntimeFilter>(std::vector<int64_t>{3, 5, 9}));
  parts.push_back(std::make_unique<MinMaxRuntimeFilter>(4, 10, 3));
  const RuntimeFilterGroup group(std::move(parts));
  ASSERT_NE(group.ExactKeys(), nullptr);
  EXPECT_EQ(*group.ExactKeys(), std::vector<int64_t>({3, 5, 9}));
  for (int64_t key = 0; key < 12; ++key) {
    if (!group.Reject(key)) {
      EXPECT_TRUE(std::binary_search(group.ExactKeys()->begin(),
                                     group.ExactKeys()->end(), key));
    }
  }
  EXPECT_EQ(Oracle(group, *group.ExactKeys()), std::set<int64_t>({5}));
  const RuntimeFilterGroup empty;
  EXPECT_EQ(empty.ExactKeys(), nullptr);
}

TEST(RuntimeFilterTest, GroupIgnoresMissingParts) {
  std::vector<std::unique_ptr<RuntimeFilter>> missing;
  missing.emplace_back(nullptr);
  const RuntimeFilterGroup empty(std::move(missing));
  ASSERT_TRUE(empty.empty());
  EXPECT_FALSE(empty.Reject(4));
  EXPECT_EQ(empty.Describe(), "none");

  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.emplace_back(nullptr);
  parts.push_back(
      std::make_unique<ExactSetRuntimeFilter>(std::vector<int64_t>{3, 5, 9}));
  parts.emplace_back(nullptr);
  const RuntimeFilterGroup group(std::move(parts));
  ASSERT_TRUE(group.has_dense_bits());
  EXPECT_TRUE(group.Has(RuntimeFilterKind::kExactSet));
  EXPECT_FALSE(group.Reject(3));
  EXPECT_TRUE(group.Reject(4));
  EXPECT_EQ(group.DistinctKeys(), 3U);
  EXPECT_GT(group.MemoryBytes(), sizeof(RuntimeFilterGroup));
  EXPECT_NE(group.Describe().find("keys=3"), std::string::npos);
}

TEST(RuntimeFilterTest, IncompletePrebuiltBitmapKeepsExactKeys) {
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(nullptr);
  parts.push_back(
      std::make_unique<ExactSetRuntimeFilter>(std::vector<int64_t>{3, 99}));
  const RuntimeFilterGroup group(std::move(parts), {uint64_t{1} << 3}, 0, 100);
  EXPECT_FALSE(group.has_dense_bits());
  EXPECT_FALSE(group.Reject(3));
  EXPECT_FALSE(group.Reject(99));
  EXPECT_FALSE(group.RejectRange(98, 100));
  EXPECT_TRUE(group.Reject(50));
  EXPECT_GT(group.MemoryBytes(), sizeof(group));
}

TEST(RuntimeFilterTest, DenseBitsNeverClaimKeysThePartsReject) {
  // The dense bitmap replaces the parts scan in Reject()/RejectRange(), so a
  // candidate key a part rejects must keep a clear bit even when the caller's
  // sorted key list contains it. MinMax accepts [0,10]; the all-zero Bloom
  // rejects every key, so the conjunction accepts nothing.
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(std::make_unique<MinMaxRuntimeFilter>(0, 10, 3));
  parts.push_back(std::make_unique<BloomRuntimeFilter>(
      std::vector<uint64_t>(8, 0), 512, 3));
  const std::vector<int64_t> keys = {3, 5, 7};
  const RuntimeFilterGroup group(std::move(parts), &keys);
  ASSERT_TRUE(group.has_dense_bits());
  for (const int64_t key : keys) {
    EXPECT_TRUE(group.Reject(key)) << "key " << key;
  }
  EXPECT_TRUE(group.RejectRange(3, 7));
  EXPECT_TRUE(group.RejectRange(0, 10));

  // Control: a single MinMax part accepts every in-range candidate, so the
  // same key list still populates the bitmap.
  std::vector<std::unique_ptr<RuntimeFilter>> wide;
  wide.push_back(std::make_unique<MinMaxRuntimeFilter>(0, 10, 3));
  const RuntimeFilterGroup accepted(std::move(wide), &keys);
  ASSERT_TRUE(accepted.has_dense_bits());
  for (const int64_t key : keys) {
    EXPECT_FALSE(accepted.Reject(key)) << "key " << key;
  }
}

TEST(RuntimeFilterTest, EmptyBuildPublishesNothingUnlessRejectAllAllowed) {
  RuntimeFilterBuilder builder;
  EXPECT_TRUE(builder.empty());
  EXPECT_EQ(builder.Build(), nullptr);
  const auto reject_all = builder.Build(/*allow_reject_all=*/true);
  ASSERT_NE(reject_all, nullptr);
  EXPECT_TRUE(reject_all->Has(RuntimeFilterKind::kRejectAll));
  EXPECT_TRUE(reject_all->Reject(0));
  EXPECT_TRUE(reject_all->Reject(kMaxI64));
  EXPECT_NE(reject_all->Describe().find("reject_all"), std::string::npos);
}

TEST(RuntimeFilterTest, AllNullBuildIsRejectAllAndNeverMatches) {
  RuntimeFilterBuilder builder;
  builder.ObserveNull();
  builder.ObserveNull();
  EXPECT_EQ(builder.Build(), nullptr);
  const auto reject_all = builder.Build(true);
  ASSERT_NE(reject_all, nullptr);
  EXPECT_TRUE(reject_all->Has(RuntimeFilterKind::kRejectAll));
  EXPECT_TRUE(reject_all->Reject(0));
}

TEST(RuntimeFilterTest, NullObservationsDoNotWeakenTheKeySet) {
  RuntimeFilterBuilder mixed;
  mixed.Observe(7);
  mixed.ObserveNull();
  mixed.Observe(7);  // duplicate
  mixed.Observe(9);
  const auto group = mixed.Build();
  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kExactSet));
  EXPECT_FALSE(group->Reject(7));
  EXPECT_FALSE(group->Reject(9));
  EXPECT_TRUE(group->Reject(8));
  EXPECT_EQ(group->DistinctKeys(), 2U);
  EXPECT_EQ(mixed.Observations(), 4U);
  EXPECT_TRUE(mixed.saw_null());
}

TEST(RuntimeFilterTest, SmallDomainUsesTheExactSet) {
  const std::vector<int64_t> keys = {5, 1, 3};
  const auto group = ExactOf(keys);
  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kExactSet));
  EXPECT_FALSE(group->Has(RuntimeFilterKind::kBloom));
  EXPECT_FALSE(group->Has(RuntimeFilterKind::kMinMax));
  EXPECT_EQ(group->DistinctKeys(), 3U);
  EXPECT_EQ(group->PartCount(), 1U);
  EXPECT_EQ(Oracle(*group, {0, 1, 2, 3, 4, 5, 6}),
            (std::set<int64_t>{1, 3, 5}));
}

TEST(RuntimeFilterTest, ExactSetHandlesEveryInt64Boundary) {
  const std::vector<int64_t> boundaries = {kMinI64, -1, 0, 1, kMaxI64};
  const auto group = ExactOf(boundaries);
  ASSERT_NE(group, nullptr);
  for (const int64_t key : boundaries) {
    EXPECT_FALSE(group->Reject(key)) << "boundary " << key;
  }
  EXPECT_TRUE(group->Reject(-2));
  EXPECT_TRUE(group->Reject(2));
  // INT64_MAX - 1 and INT64_MIN + 1 are one step inside the domain.
  EXPECT_TRUE(group->Reject(kMaxI64 - 1));
  EXPECT_TRUE(group->Reject(kMinI64 + 1));
}

TEST(RuntimeFilterTest, ExactSetAccountsOnlyForAllocatedHashSlots) {
  const ExactSetRuntimeFilter hashed({1, 3, 5});
  const ExactSetRuntimeFilter sorted({1, 3, 5}, true, true);
  EXPECT_EQ(sorted.MemoryBytes(),
            sizeof(sorted) + (sorted.Keys().capacity() * sizeof(int64_t)));
  EXPECT_GT(hashed.MemoryBytes(), sorted.MemoryBytes());
  for (int64_t key = 0; key <= 6; ++key) {
    EXPECT_EQ(hashed.Reject(key), sorted.Reject(key));
  }
}

TEST(RuntimeFilterTest, MinMaxEnclosureRejectsStrictlyOutsideOnly) {
  MinMaxRuntimeFilter range(/*lo=*/10, /*hi=*/20, /*distinct_keys=*/11);
  EXPECT_FALSE(range.Reject(10));
  EXPECT_FALSE(range.Reject(15));
  EXPECT_FALSE(range.Reject(20));
  EXPECT_TRUE(range.Reject(9));
  EXPECT_TRUE(range.Reject(21));
  EXPECT_EQ(range.DistinctKeys(), 11U);
  EXPECT_EQ(range.MemoryBytes(), sizeof(MinMaxRuntimeFilter));
}

TEST(RuntimeFilterTest, MinMaxClampsAnInvertedEnclosureInsteadOfRejectingAll) {
  // Defensive: a caller that mixes up the bounds must not end up with a filter
  // that rejects even the build keys.
  MinMaxRuntimeFilter swapped(/*lo=*/20, /*hi=*/10, /*distinct_keys=*/1);
  EXPECT_FALSE(swapped.Reject(15));
  EXPECT_TRUE(swapped.Reject(21));
  EXPECT_TRUE(swapped.Reject(9));
  EXPECT_EQ(swapped.Lo(), 10);
  EXPECT_EQ(swapped.Hi(), 20);
}

TEST(RuntimeFilterTest, LargeDomainFallsBackToMinMaxAndBloom) {
  std::vector<int64_t> keys;
  keys.reserve(RuntimeFilterBuilder::kMaxExactKeys + 1);
  const auto kMaxExact =
      static_cast<int64_t>(RuntimeFilterBuilder::kMaxExactKeys);
  for (int64_t i = 0; i <= kMaxExact; ++i) {
    keys.push_back(i * 2);
  }
  const auto group = ExactOf(keys);
  ASSERT_NE(group, nullptr);
  EXPECT_FALSE(group->Has(RuntimeFilterKind::kExactSet));
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kMinMax));
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kBloom));
  EXPECT_EQ(group->PartCount(), 2U);
  EXPECT_EQ(group->DistinctKeys(), keys.size());
  const auto describe = group->Describe();
  EXPECT_NE(describe.find("min_max"), std::string::npos);
  EXPECT_NE(describe.find("bloom"), std::string::npos);
  EXPECT_NE(describe.find("keys="), std::string::npos);
  for (const int64_t key : keys) {
    EXPECT_FALSE(group->Reject(key)) << "build key " << key;
  }
  EXPECT_TRUE(group->Reject(-1));
  EXPECT_TRUE(group->Reject(kMaxI64));
}

TEST(RuntimeFilterTest, BloomNeverProducesAFalseNegative) {
  // 200k distinct odd keys: the domain is sparse, so min/max rejects almost
  // nothing and the Bloom part carries the pruning power. Membership is still
  // checked against the oracle: survivors must be a superset of the build keys.
  constexpr int64_t kCount = 200000;
  std::vector<int64_t> build;
  build.reserve(kCount);
  for (int64_t i = 0; i < kCount; ++i) {
    build.push_back((i * 2) + 1);
  }
  const auto group = ExactOf(build);
  ASSERT_NE(group, nullptr);
  ASSERT_TRUE(group->Has(RuntimeFilterKind::kBloom));
  for (const int64_t key : build) {
    ASSERT_FALSE(group->Reject(key)) << "build key " << key;
  }
  size_t survivors = 0;
  for (int64_t i = 0; i < kCount; ++i) {
    if (!group->Reject(i * 2)) {  // the even keys are all absent
      ++survivors;
    }
  }
  // A Bloom filter may pass some absent keys through, but at ~10 bits/key and
  // 2 probes the false-positive rate is a few percent -- never "most of them".
  EXPECT_LT(survivors, static_cast<size_t>(kCount / 10));
  // ~10 bits/key over the odd domain: the false-positive rate on absent keys
  // must stay far below the 50% that would make the filter pointless.
  size_t false_positives = 0;
  for (int64_t i = 0; i < 20000; ++i) {
    const int64_t absent = -((i * 2) + 3);
    if (!group->Reject(absent)) {
      ++false_positives;
    }
  }
  EXPECT_LT(false_positives, 2000U);
}

TEST(RuntimeFilterTest, SparseBloomDomainUsesBothProbes) {
  constexpr int64_t kCount = 20000;
  constexpr int64_t kStride = 104729;
  RuntimeFilterBuilder builder;
  for (int64_t i = 0; i < kCount; ++i) {
    builder.Observe(i * kStride);
  }
  const auto group = builder.Build(false, 0);
  ASSERT_NE(group, nullptr);
  ASSERT_TRUE(group->Has(RuntimeFilterKind::kBloom));
  ASSERT_FALSE(group->has_dense_bits());
  size_t false_positives = 0;
  for (int64_t i = 0; i < kCount; ++i) {
    ASSERT_FALSE(group->Reject(i * kStride));
    if (!group->Reject((i * kStride) + 1)) {
      ++false_positives;
    }
  }
  // A fixed offset between probes makes a collision at the first bit collide
  // at the second as well. This sparse domain cannot use an exact dense map
  // to hide the resulting elevated false-positive rate (kept below 4%).
  EXPECT_LT(false_positives, static_cast<size_t>(kCount / 25));
}

TEST(RuntimeFilterTest, BloomConformsToAnArbitraryBitCount) {
  // A non power-of-two / undersized bitset would index out of bounds. The
  // repair stops pruning instead of inventing bits: zeroing the bits would
  // reject every build key, which is unsound.
  std::vector<uint64_t> too_small(1, 0);
  BloomRuntimeFilter broken(std::move(too_small), /*bit_count=*/1000,
                            /*distinct_keys=*/1);
  EXPECT_TRUE(broken.disabled());
  EXPECT_EQ(broken.BitCount(), 0U);
  for (int64_t key = -100; key < 100; ++key) {
    EXPECT_FALSE(broken.Reject(key))
        << "disabled filter must not prune " << key;
  }
  std::vector<uint64_t> empty_bits;
  BloomRuntimeFilter zero(std::move(empty_bits), /*bit_count=*/0,
                          /*distinct_keys=*/0);
  EXPECT_TRUE(zero.disabled());
  EXPECT_FALSE(zero.Reject(0));
}

TEST(RuntimeFilterTest, BloomProbesAreIndependentPositions) {
  // Two probes that collapsed onto one position would halve the effective
  // bit count; the build below must set two distinct bits per key.
  for (int64_t key = 0; key < 1000; ++key) {
    const size_t a =
        static_cast<size_t>(BloomRuntimeFilter::Hash(key, 0)) & 511;
    const size_t b =
        static_cast<size_t>(BloomRuntimeFilter::Hash(key, 1)) & 511;
    EXPECT_NE(a, b) << "key " << key;
  }
}

TEST(RuntimeFilterTest, OverflowFallsBackToTheRangeEnclosureOnly) {
  // A truncated key set would prune rows that DO match, so an overflowing
  // builder keeps only the running [lo, hi] enclosure.
  RuntimeFilterBuilder builder;
  const auto count =
      static_cast<int64_t>(RuntimeFilterBuilder::kMaxTrackedKeys);
  for (int64_t i = 0; i <= count; ++i) {
    builder.Observe(i);
  }
  EXPECT_TRUE(builder.overflowed());
  const auto group = builder.Build();
  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kMinMax));
  EXPECT_FALSE(group->Has(RuntimeFilterKind::kExactSet));
  EXPECT_FALSE(group->Has(RuntimeFilterKind::kBloom));
  EXPECT_EQ(group->PartCount(), 1U);
  // Sound: every observed key lies inside the surviving enclosure.
  for (int64_t i = 0; i <= count; i += 4093) {
    EXPECT_FALSE(group->Reject(i)) << "observed key " << i;
  }
  EXPECT_TRUE(group->Reject(-1));
  EXPECT_TRUE(group->Reject(count + 1));
}

TEST(RuntimeFilterTest, ObservationsAfterOverflowKeepOnlyTheEnclosure) {
  // Once the cap was hit the key set must stay retired: re-filling it would
  // burn the 16 MiB cap twice for nothing (Build() ignores it anyway) and
  // report a bogus distinct-key count in EXPLAIN.
  RuntimeFilterBuilder builder;
  const auto count =
      static_cast<int64_t>(RuntimeFilterBuilder::kMaxTrackedKeys);
  for (int64_t i = 0; i < count; ++i) {
    builder.Observe(i);
  }
  EXPECT_FALSE(builder.overflowed());
  // Push past the cap, then keep observing: every post-overflow key must
  // still widen the enclosure (soundness) without re-populating the set.
  for (int64_t i = count; i < count + 4096; ++i) {
    builder.Observe(i * 3);
  }
  EXPECT_TRUE(builder.overflowed());
  EXPECT_EQ(builder.DistinctKeys(), 0U);
  const auto group = builder.Build();
  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kMinMax));
  EXPECT_EQ(group->PartCount(), 1U);
  EXPECT_EQ(group->DistinctKeys(), 0U);
  for (int64_t i = 0; i < count; i += 8192) {
    EXPECT_FALSE(group->Reject(i)) << "observed key " << i;
  }
  for (int64_t i = count; i < count + 4096; ++i) {
    EXPECT_FALSE(group->Reject(i * 3)) << "observed key " << i * 3;
  }
  EXPECT_TRUE(group->Reject(-1));
  EXPECT_TRUE(group->Reject(((count + 4095) * 3) + 1));
}

TEST(RuntimeFilterTest, ExactSetSortsItsInputDefensively) {
  // A caller that hands over an unsorted set would make binary_search reject
  // every row; the constructor repairs it.
  const ExactSetRuntimeFilter filter({9, 1, 5, 1, 9});
  EXPECT_FALSE(filter.Reject(1));
  EXPECT_FALSE(filter.Reject(5));
  EXPECT_FALSE(filter.Reject(9));
  EXPECT_TRUE(filter.Reject(4));
  EXPECT_EQ(filter.DistinctKeys(), 3U);
  EXPECT_EQ(filter.Min(), 1);
  EXPECT_EQ(filter.Max(), 9);
}

TEST(RuntimeFilterTest, EmptyGroupRejectsNothing) {
  const RuntimeFilterGroup empty;
  EXPECT_TRUE(empty.empty());
  EXPECT_EQ(empty.PartCount(), 0U);
  EXPECT_EQ(empty.DistinctKeys(), 0U);
  EXPECT_EQ(empty.MemoryBytes(), sizeof(RuntimeFilterGroup));
  EXPECT_EQ(empty.Describe(), "none");
  EXPECT_FALSE(empty.Reject(0));
  EXPECT_FALSE(empty.Reject(kMaxI64));
}

TEST(RuntimeFilterTest, GroupIsConjunctive) {
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(std::make_unique<MinMaxRuntimeFilter>(0, 100, 1));
  parts.push_back(std::make_unique<ExactSetRuntimeFilter>(
      std::vector<int64_t>{10, 20, 30}));
  const RuntimeFilterGroup group(std::move(parts));
  EXPECT_FALSE(group.Reject(10));
  EXPECT_FALSE(group.Reject(30));
  EXPECT_TRUE(group.Reject(11));   // inside the range, absent from the set
  EXPECT_TRUE(group.Reject(101));  // outside the range
  EXPECT_TRUE(group.Reject(-1));
  EXPECT_EQ(Oracle(group, {9, 10, 11, 30, 31, 100, 101}),
            (std::set<int64_t>{10, 30}));
}

TEST(RuntimeFilterTest, RandomizedMembershipMatchesTheOracle) {
  // A fixed seed keeps this oracle reproducible; that is the point.
  std::mt19937_64 rng(20260926);  // NOLINT(cert-msc32-c,cert-msc51-cpp)
  for (int round = 0; round < 32; ++round) {
    const size_t build_size = 1 + (rng() % 6000);
    std::vector<int64_t> build;
    build.reserve(build_size);
    for (size_t i = 0; i < build_size; ++i) {
      build.push_back(static_cast<int64_t>(rng()));
    }
    const auto group = ExactOf(build);
    ASSERT_NE(group, nullptr);
    std::set<int64_t> build_set(build.begin(), build.end());
    for (int probe = 0; probe < 200; ++probe) {
      const auto key = static_cast<int64_t>(rng());
      if (build_set.contains(key)) {
        ASSERT_FALSE(group->Reject(key)) << "round " << round << " key " << key;
      }
    }
    // NULL is never in the domain, and a NULL key is rejected by the consumer,
    // never by the group.
    EXPECT_FALSE(group->Reject(0) && build_set.contains(0));
  }
}

TEST(RuntimeFilterTest, ScanRuntimeFilterBindingIsTypeChecked) {
  RuntimeFilterBuilder builder;
  builder.Observe(10);
  builder.Observe(20);
  ScanRuntimeFilter int_filter;
  int_filter.group = builder.Build();
  int_filter.column = 3;
  int_filter.type = ValueType::kInt64;
  EXPECT_TRUE(int_filter.enabled());
  EXPECT_FALSE(int_filter.Reject(10));
  EXPECT_TRUE(int_filter.Reject(11));
  // A DATE probe column shares the int64 domain but not the comparison
  // domain: the binding must not prune it.
  EXPECT_FALSE(int_filter.Reject(static_cast<int8_t>(ValueType::kDate),
                                 /*is_null=*/false, 11));
  // NULL keys never match an equi-join, so they are always rejected.
  EXPECT_TRUE(int_filter.Reject(static_cast<int8_t>(ValueType::kInt64),
                                /*is_null=*/true, 10));
  // A disabled binding never rejects.
  ScanRuntimeFilter off;
  EXPECT_FALSE(off.enabled());
  EXPECT_FALSE(off.Reject(11));
  EXPECT_FALSE(off.Reject(static_cast<int8_t>(ValueType::kInt64), true, 0));
}

TEST(RuntimeFilterTest, FromKeysMatchesObserve) {
  const std::vector<int64_t> keys = {4, 4, 1, 9};
  const auto from_keys = RuntimeFilterBuilder::FromKeys(keys);
  RuntimeFilterBuilder builder;
  for (const int64_t key : keys) {
    builder.Observe(key);
  }
  const auto observed = builder.Build();
  ASSERT_NE(from_keys, nullptr);
  ASSERT_NE(observed, nullptr);
  EXPECT_EQ(from_keys->Describe(), observed->Describe());
  EXPECT_EQ(RuntimeFilterBuilder::FromKeys({}), nullptr);
}

TEST(RuntimeFilterTest, KindNamesAreStable) {
  EXPECT_STREQ(RuntimeFilterKindName(RuntimeFilterKind::kExactSet),
               "exact_set");
  EXPECT_STREQ(RuntimeFilterKindName(RuntimeFilterKind::kMinMax), "min_max");
  EXPECT_STREQ(RuntimeFilterKindName(RuntimeFilterKind::kBloom), "bloom");
  EXPECT_STREQ(RuntimeFilterKindName(RuntimeFilterKind::kRejectAll),
               "reject_all");
}

// The soundness contract lets one group be shared by every concurrent scan
// worker. Hammer it from several threads so TSAN flags any accidental mutable
// state, and check the exact-set result stays the no-false-positives answer.
TEST(RuntimeFilterTest, ConcurrentRejectsFromSharedWorkersAreRaceFree) {
  RuntimeFilterBuilder builder;
  for (int64_t i = 0; i < 4000; ++i) {
    builder.Observe(i * 3);
  }
  const auto group = builder.Build();
  ASSERT_NE(group, nullptr);
  ASSERT_TRUE(group->Has(RuntimeFilterKind::kExactSet));

  constexpr int64_t kProbeBegin = -1000;
  constexpr int64_t kProbeEnd = 21000;
  // Workers stride by 4 so their probe sequences partition, not overlap.
  std::atomic<int64_t> accepted{0};
  {
    std::vector<std::jthread> workers;
    workers.reserve(4);
    for (int64_t t = 0; t < 4; ++t) {
      workers.emplace_back([&group, &accepted, t] {
        int64_t local = 0;
        for (int64_t key = kProbeBegin + t; key < kProbeEnd; key += 4) {
          local += group->Reject(key) ? 0 : 1;
        }
        accepted.fetch_add(local, std::memory_order_relaxed);
      });
    }
  }
  // Every accepted key is a genuine build key: no false positives allowed.
  int64_t expected = 0;
  for (int64_t key = kProbeBegin; key < kProbeEnd; ++key) {
    expected += (key >= 0 && key <= int64_t{3999} * 3 && key % 3 == 0) ? 1 : 0;
  }
  EXPECT_EQ(accepted.load(), expected);
}

// A malformed bitset must disable pruning entirely (never reject), because a
// filter that rejects build keys would drop probe rows that do match.
TEST(RuntimeFilterTest, MalformedBitsetDisablesPruning) {
  BloomRuntimeFilter non_power_of_two(std::vector<uint64_t>(3, ~0ULL),
                                      /*bit_count=*/100, /*distinct_keys=*/5);
  EXPECT_TRUE(non_power_of_two.disabled());
  EXPECT_FALSE(non_power_of_two.Reject(12345));
  EXPECT_EQ(non_power_of_two.MemoryBytes(), sizeof(non_power_of_two));

  BloomRuntimeFilter short_words(std::vector<uint64_t>(1, ~0ULL),
                                 /*bit_count=*/512, /*distinct_keys=*/5);
  EXPECT_TRUE(short_words.disabled());
  EXPECT_FALSE(short_words.Reject(1));

  BloomRuntimeFilter zero_bits(std::vector<uint64_t>{}, /*bit_count=*/0,
                               /*distinct_keys=*/0);
  EXPECT_TRUE(zero_bits.disabled());
  EXPECT_FALSE(zero_bits.Reject(-7));
}

TEST(RuntimeFilterTest, BatchedObservationsPreserveMembershipAndOverflow) {
  const std::vector<int64_t> keys = {-17, -8, -8, 0, 41, kMinI64, kMaxI64};
  RuntimeFilterBuilder scalar, batch;
  batch.Observe(std::span<const int64_t>{});
  EXPECT_TRUE(batch.empty());
  scalar.ObserveNull();
  batch.ObserveNull();
  for (int64_t key : keys) {
    scalar.Observe(key);
  }
  batch.Observe(std::span<const int64_t>(keys).first(3));
  batch.Observe(keys[3]);
  batch.Observe(std::span<const int64_t>(keys).subspan(4));
  EXPECT_EQ(batch.Observations(), scalar.Observations());
  EXPECT_TRUE(batch.saw_null());
  const auto expected = scalar.Build();
  const auto actual = batch.Build();
  ASSERT_NE(actual, nullptr);
  EXPECT_EQ(actual->DistinctKeys(), expected->DistinctKeys());
  for (int64_t key : keys) {
    EXPECT_FALSE(actual->Reject(key));
  }
  for (int64_t key : {-18, -7, 1, 40, 42}) {
    EXPECT_EQ(actual->Reject(key), expected->Reject(key));
  }

  RuntimeFilterBuilder capped;
  std::vector<int64_t> repeated(RuntimeFilterBuilder::kMaxTrackedKeys, -9);
  capped.Observe(repeated);
  EXPECT_FALSE(capped.overflowed());
  capped.ObserveNull();
  capped.Observe(std::span<const int64_t>{});
  EXPECT_FALSE(capped.overflowed());
  capped.Observe(std::span<const int64_t>(keys));
  EXPECT_TRUE(capped.overflowed());
  EXPECT_EQ(capped.DistinctKeys(), 0U);
  EXPECT_EQ(capped.Observations(), repeated.size() + 1 + keys.size());
  const auto enclosure = capped.Build();
  ASSERT_NE(enclosure, nullptr);
  EXPECT_FALSE(enclosure->Reject(-9));
  for (int64_t key : keys) {
    EXPECT_FALSE(enclosure->Reject(key));
  }
}

TEST(RuntimeFilterTest, SparseWideSpanSkipsOversizedDenseBitmap) {
  RuntimeFilterBuilder builder;
  for (int64_t i = 0; i < 65; ++i) {
    builder.Observe(i);
  }
  builder.Observe(100'000'000);

  const auto group = builder.Build();

  ASSERT_NE(group, nullptr);
  EXPECT_FALSE(group->has_dense_bits());
  EXPECT_LT(group->MemoryBytes(), size_t{64} << 10);
  EXPECT_FALSE(group->Reject(0));
  EXPECT_FALSE(group->Reject(100'000'000));
  EXPECT_TRUE(group->Reject(50'000'000));
}

TEST(RuntimeFilterTest, StringFilterRespectsCollationNullAndBloom) {
  StringRuntimeFilterBuilder bin_builder(/*case_insensitive=*/false);
  bin_builder.Observe("Alpha");
  bin_builder.Observe("Beta");
  bin_builder.ObserveNull();
  const auto bin = bin_builder.Build(/*allow_reject_all=*/true);
  ASSERT_NE(bin, nullptr);
  EXPECT_TRUE(bin->HasStringFilter());
  EXPECT_FALSE(bin->RejectString("Alpha"));
  EXPECT_TRUE(bin->RejectString("alpha"));
  EXPECT_TRUE(bin->RejectString("Gamma"));

  StringRuntimeFilterBuilder ci_builder(/*case_insensitive=*/true);
  ci_builder.Observe("Alpha");
  ci_builder.Observe("Beta");
  const auto ci = ci_builder.Build(/*allow_reject_all=*/true);
  ASSERT_NE(ci, nullptr);
  EXPECT_TRUE(ci->StringCaseInsensitive());
  EXPECT_FALSE(ci->RejectString("alpha"));
  EXPECT_FALSE(ci->RejectString("ALPHA"));
  EXPECT_TRUE(ci->RejectString("Gamma"));

  StringRuntimeFilterBuilder empty_builder(/*case_insensitive=*/false);
  empty_builder.ObserveNull();
  const auto reject_all = empty_builder.Build(/*allow_reject_all=*/true);
  ASSERT_NE(reject_all, nullptr);
  EXPECT_TRUE(reject_all->RejectsAll());
  EXPECT_TRUE(reject_all->RejectString("anything"));

  // > kMaxExactStringKeys switches to Bloom with zero false negatives.
  StringRuntimeFilterBuilder bloom_builder(/*case_insensitive=*/false);
  for (size_t i = 0; i < StringRuntimeFilterBuilder::kMaxExactStringKeys + 100;
       ++i) {
    bloom_builder.Observe("key_" + std::to_string(i));
  }
  const auto bloom = bloom_builder.Build(/*allow_reject_all=*/true);
  ASSERT_NE(bloom, nullptr);
  EXPECT_TRUE(bloom->HasStringFilter());
  for (size_t i = 0; i < StringRuntimeFilterBuilder::kMaxExactStringKeys + 100;
       ++i) {
    EXPECT_FALSE(bloom->RejectString("key_" + std::to_string(i)));
  }
}

TEST(RuntimeFilterTest, BlockedBloomZeroFalseNegativesLowFprAndInlineFastPath) {
  // Build 10,000 sparse keys (span > kMaxDenseSpan so builder emits
  // MinMax + BlockedBloom rather than a dense bitmap).
  constexpr size_t kKeys = 10000;
  std::vector<int64_t> build_keys;
  build_keys.reserve(kKeys);
  RuntimeFilterBuilder builder;
  for (size_t i = 0; i < kKeys; ++i) {
    const int64_t k = (static_cast<int64_t>(i) * 100003LL) - 500'000'000LL;
    build_keys.push_back(k);
    builder.Observe(k);
  }
  const auto group = builder.Build(/*allow_reject_all=*/true,
                                   /*max_exact_keys=*/1024);
  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kBloom));
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kMinMax));
  EXPECT_TRUE(group->IsInlineBlockedBloom());
  EXPECT_NE(group->BlockedBloomWords(), nullptr);
  EXPECT_GT(group->BlockedBloomMask(), 0U);

  // Zero false negatives on all build keys.
  for (const int64_t k : build_keys) {
    EXPECT_FALSE(group->Reject(k));
  }

  // False-positive rate on 50,000 in-range non-member keys must stay < 3%.
  constexpr size_t kProbes = 50000;
  size_t fp = 0;
  for (size_t i = 0; i < kProbes; ++i) {
    const int64_t probe =
        (static_cast<int64_t>(i) * 100003LL) - 500'000'000LL + 7;
    if (!group->Reject(probe)) {
      ++fp;
    }
  }
  const double fpr = static_cast<double>(fp) / static_cast<double>(kProbes);
  EXPECT_LT(fpr, 0.03) << "BlockedBloom FPR too high: " << fpr;

  // Malformed non-power-of-two block counts must safely disable pruning.
  BlockedBloomRuntimeFilter bad_empty({}, 0);
  EXPECT_TRUE(bad_empty.disabled());
  EXPECT_FALSE(bad_empty.Reject(42));
  BlockedBloomRuntimeFilter bad_non_pow2(std::vector<uint64_t>(3, 0), 10);
  EXPECT_TRUE(bad_non_pow2.disabled());
  EXPECT_FALSE(bad_non_pow2.Reject(42));
}

TEST(RuntimeFilterTest, PushdownRegistryDoesNotRetainFilterGroups) {
  DisableRuntimeFilterPushdownTelemetry();
  {
    std::weak_ptr<const RuntimeFilterGroup> weak_group;
    {
      auto group = ExactOf({1, 2, 3, 4});
      ASSERT_NE(group, nullptr);
      weak_group = group;
      RecordRuntimeFilterPushdown("t_default", {0}, false, false, group);
    }
    EXPECT_TRUE(weak_group.expired());
    EXPECT_TRUE(GetRuntimeFilterPushdownTelemetry().empty());
  }

  ResetRuntimeFilterPushdownTelemetry();
  std::weak_ptr<const RuntimeFilterGroup> weak_group;
  {
    auto group = ExactOf({10, 20, 30});
    ASSERT_NE(group, nullptr);
    weak_group = group;
    RecordRuntimeFilterPushdown("t_enabled", {1}, false, false, group);
    group->RecordRejected(17);
    group->RecordRejected(25);
  }
  const auto telemetry = GetRuntimeFilterPushdownTelemetry();
  DisableRuntimeFilterPushdownTelemetry();

  EXPECT_TRUE(weak_group.expired());
  ASSERT_EQ(telemetry.size(), 1U);
  EXPECT_EQ(telemetry[0].table_name, "t_enabled");
  EXPECT_EQ(telemetry[0].distinct_keys, 3U);
  EXPECT_EQ(telemetry[0].rejected_rows, 42U);
}

TEST(RuntimeFilterTest, DynamicBypassTracksSavedProbesAcrossThreadsSoundly) {
  RuntimeFilterBuilder builder;
  for (int64_t k = 0; k < 950; ++k) {
    builder.Observe(k);
  }
  const auto group = builder.Build();
  ASSERT_NE(group, nullptr);
  group->EnableDynamicBypass(/*sample_window=*/2048,
                             /*max_useful_pass_rate=*/0.80);

  for (int64_t i = 0; i < 10000; ++i) {
    const int64_t key = i % 1000;
    const bool rej = group->Reject(key);
    if (key < 950) {
      ASSERT_FALSE(rej);
    }
  }

  EXPECT_TRUE(group->IsDynamicallyBypassed());
  EXPECT_GT(group->DynamicBypassSavedProbes(), 7000U);

  std::vector<std::thread> workers;
  workers.reserve(4);
  for (int t = 0; t < 4; ++t) {
    workers.emplace_back([&] {
      for (int64_t i = 0; i < 16384; ++i) {
        ASSERT_FALSE(group->Reject(i % 1000));
      }
    });
  }
  for (auto& w : workers) {
    w.join();
  }

  EXPECT_GE(group->DynamicBypassSavedProbes(), 7000U + (4U * 16384U));
}

TEST(RuntimeFilterTest,
     SamplingTransitionsAtExactSmallWindowAndTracksPartialRate) {
  RuntimeFilterBuilder builder;
  for (int64_t k = 0; k < 50; ++k) {
    builder.Observe(k);
  }
  const auto group = builder.Build();
  ASSERT_NE(group, nullptr);
  group->EnableDynamicBypass(/*sample_window=*/100,
                             /*max_useful_pass_rate=*/0.80);

  for (int i = 0; i < 63; ++i) {
    (void)group->Reject(i < 30 ? 0 : 1000 + i);
  }
  EXPECT_NEAR(group->ObservedPassRate(), 30.0 / 63.0, 1e-9);
  EXPECT_FALSE(group->IsDynamicallyBypassed());

  for (int i = 63; i < 100; ++i) {
    (void)group->Reject(0);
  }
  EXPECT_NEAR(group->ObservedPassRate(), 67.0 / 100.0, 1e-9);
  EXPECT_FALSE(group->IsDynamicallyBypassed());

  // Unselective second filter hits window=100 cleanly even when 100 % 64 != 0.
  const auto bypass_group = builder.Build();
  ASSERT_NE(bypass_group, nullptr);
  bypass_group->EnableDynamicBypass(/*sample_window=*/100,
                                    /*max_useful_pass_rate=*/0.50);
  for (int i = 0; i < 100; ++i) {
    (void)bypass_group->Reject(0);
  }
  EXPECT_TRUE(bypass_group->IsDynamicallyBypassed());
  EXPECT_NEAR(bypass_group->ObservedPassRate(), 1.0, 1e-9);
}

TEST(RuntimeFilterTest,
     RecordSampleRejectedBatchTransitionsActiveWithoutBypassOrDoubleCount) {
  RuntimeFilterBuilder builder;
  for (int64_t k = 0; k < 100; ++k) {
    builder.Observe(k);
  }
  const auto group = builder.Build();
  ASSERT_NE(group, nullptr);
  group->EnableDynamicBypass(/*sample_window=*/2048,
                             /*max_useful_pass_rate=*/0.80);

  // Small pre-FilterBatch rejections batch in TLS and flush cleanly without
  // mutating RejectedRows().
  group->RecordSampleRejectedBatch(0);
  group->RecordSampleRejectedBatch(32);
  EXPECT_NEAR(group->ObservedPassRate(), 0.0, 1e-9);
  EXPECT_EQ(group->RejectedRows(), 0U);
  EXPECT_FALSE(group->IsDynamicallyBypassed());

  // Large block-level rejection flushes prior TLS sample + batch and crosses
  // the 2,048-row window into kActive (0% pass rate).
  group->RecordRejected(2016);
  group->RecordSampleRejectedBatch(2016);
  EXPECT_EQ(group->RejectedRows(), 2016U);
  EXPECT_NEAR(group->ObservedPassRate(), 0.0, 1e-9);
  EXPECT_FALSE(group->IsDynamicallyBypassed());

  // A subsequent 2,048-row block where every row passes must not trip kBypassed
  // because sampling already finalized at kActive.
  std::vector<int64_t> keys(2048, 42);
  std::vector<uint32_t> sel;
  group->FilterBatch(keys.data(), nullptr, keys.size(), /*first=*/true, &sel);
  EXPECT_EQ(sel.size(), 2048U);
  EXPECT_FALSE(group->IsDynamicallyBypassed());
  EXPECT_NEAR(group->ObservedPassRate(), 0.0, 1e-9);
  EXPECT_EQ(group->DynamicBypassSavedProbes(), 0U);
  EXPECT_EQ(group->RejectedRows(), 2016U);
}

TEST(RuntimeFilterTest,
     RecordSampleRejectedBatchFlushesPriorPassedTlsWithoutDropping) {
  RuntimeFilterBuilder builder;
  for (int64_t k = 0; k < 100; ++k) {
    builder.Observe(k);
  }
  const auto group = builder.Build();
  ASSERT_NE(group, nullptr);
  group->EnableDynamicBypass(/*sample_window=*/100,
                             /*max_useful_pass_rate=*/0.50);

  // 60 passing rows sit unflushed in TLS (< 64 flush stride).
  std::vector<int64_t> keys(60, 42);
  std::vector<uint32_t> sel;
  group->FilterBatch(keys.data(), nullptr, keys.size(), /*first=*/true, &sel);
  EXPECT_EQ(sel.size(), 60U);
  EXPECT_FALSE(group->IsDynamicallyBypassed());

  // A 40-row rejected batch completes the 100-row window with 60/100 = 60% >
  // 50%, so the unflushed TLS passes must be preserved and trip kBypassed.
  group->RecordSampleRejectedBatch(40);
  EXPECT_TRUE(group->IsDynamicallyBypassed());
  EXPECT_NEAR(group->ObservedPassRate(), 0.60, 1e-9);
  EXPECT_EQ(group->RejectedRows(), 0U);
}

TEST(RuntimeFilterTest, BudgetedSplitBlockBloomMergeOrGrantAndSaturation) {
  QueryMemoryCoordinator coordinator(&ProcessMemoryBudget::Global());
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(size_t{4096}));

  // Budget below one 64-byte cache line or above remaining grant fails closed.
  EXPECT_EQ(BlockedBloomRuntimeFilter::CreateBudgeted(10, 32, &grant), nullptr);
  EXPECT_EQ(BlockedBloomRuntimeFilter::CreateBudgeted(100000, 8192, &grant),
            nullptr);
  EXPECT_EQ(grant.UsedBytes(), 0U);

  auto w1 = BlockedBloomRuntimeFilter::CreateBudgeted(1000, 2048, &grant, true);
  auto w2 = BlockedBloomRuntimeFilter::CreateBudgeted(1000, 2048, &grant, true);
  ASSERT_NE(w1, nullptr);
  ASSERT_NE(w2, nullptr);
  EXPECT_TRUE(w1->IsSplitBlock());
  EXPECT_EQ(w1->ChargedBytes(), 2048U);
  EXPECT_EQ(w2->ChargedBytes(), 2048U);
  EXPECT_EQ(grant.UsedBytes(), 4096U);

  // Third worker exceeds the 4096-byte grant and fails cleanly.
  EXPECT_EQ(BlockedBloomRuntimeFilter::CreateBudgeted(1000, 2048, &grant, true),
            nullptr);

  for (int64_t k = 0; k < 500; ++k) {
    w1->Insert(k);
  }
  for (int64_t k = 500; k < 1000; ++k) {
    w2->Insert(k);
  }
  ASSERT_TRUE(w1->MergeOr(*w2));
  w2.reset();
  EXPECT_EQ(grant.UsedBytes(), 2048U);
  EXPECT_TRUE(w1->FinalizeOrDisable(0.5));
  for (int64_t k = 0; k < 1000; ++k) {
    ASSERT_FALSE(w1->Reject(k)) << "false negative for key " << k;
  }

  // RuntimeFilterGroup must not mis-dispatch split-block Bloom to 1-word loop.
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(std::move(w1));
  RuntimeFilterGroup grp(std::move(parts));
  EXPECT_FALSE(grp.IsInlineBlockedBloom());
  for (int64_t k = 0; k < 1000; ++k) {
    ASSERT_FALSE(grp.Reject(k));
  }
  size_t rejected = 0;
  for (int64_t k = 100000; k < 110000; ++k) {
    if (grp.Reject(k)) ++rejected;
  }
  EXPECT_GT(rejected, 5000U);

  // Saturation (> 0.5 FPR) disables the filter and releases grant bytes.
  auto tiny = BlockedBloomRuntimeFilter::CreateBudgeted(10, 64, &grant, true);
  ASSERT_NE(tiny, nullptr);
  for (int64_t k = 0; k < 5000; ++k) {
    tiny->Insert(k);
  }
  EXPECT_GT(tiny->EstimatedFalsePositiveRate(), 0.5);
  EXPECT_FALSE(tiny->FinalizeOrDisable(0.5));
  EXPECT_TRUE(tiny->disabled());
  EXPECT_EQ(tiny->ChargedBytes(), 0U);
  EXPECT_FALSE(tiny->Reject(999999));

  // Merging a disabled or mismatched filter disables the target (zero FN).
  auto a = BlockedBloomRuntimeFilter::CreateBudgeted(10, 64, nullptr, true);
  auto b = BlockedBloomRuntimeFilter::CreateBudgeted(1000, 256, nullptr, true);
  auto c = BlockedBloomRuntimeFilter::CreateBudgeted(10, 64, nullptr, false);
  ASSERT_NE(a, nullptr);
  ASSERT_NE(b, nullptr);
  ASSERT_NE(c, nullptr);
  ASSERT_NE(a->Blocks().size(), b->Blocks().size());
  EXPECT_FALSE(a->MergeOr(*b));
  EXPECT_TRUE(a->disabled());
  auto d = BlockedBloomRuntimeFilter::CreateBudgeted(10, 128, nullptr, true);
  ASSERT_NE(d, nullptr);
  d->Insert(42);
  EXPECT_TRUE(d->MergeOr(*d));
  EXPECT_EQ(d->DistinctKeys(), 1U);
  EXPECT_FALSE(d->Reject(42));
  EXPECT_FALSE(d->MergeOr(*c));
  EXPECT_TRUE(d->disabled());
  auto e = BlockedBloomRuntimeFilter::CreateBudgeted(10, 128, nullptr, true);
  ASSERT_NE(e, nullptr);
  EXPECT_FALSE(e->MergeOr(*tiny));
  EXPECT_TRUE(e->disabled());
}

TEST(RuntimeFilterTest, CanonicalDoubleAndBytesHashes) {
  const auto hz_pos = BlockedBloomRuntimeFilter::HashDoubleKey(0.0);
  const auto hz_neg = BlockedBloomRuntimeFilter::HashDoubleKey(-0.0);
  ASSERT_TRUE(hz_pos.has_value());
  ASSERT_TRUE(hz_neg.has_value());
  EXPECT_EQ(*hz_pos, *hz_neg);

  EXPECT_FALSE(BlockedBloomRuntimeFilter::HashDoubleKey(
                   std::numeric_limits<double>::quiet_NaN())
                   .has_value());
  EXPECT_FALSE(BlockedBloomRuntimeFilter::HashDoubleKey(
                   -std::numeric_limits<double>::quiet_NaN())
                   .has_value());
  const auto hinf_pos = BlockedBloomRuntimeFilter::HashDoubleKey(
      std::numeric_limits<double>::infinity());
  const auto hinf_neg = BlockedBloomRuntimeFilter::HashDoubleKey(
      -std::numeric_limits<double>::infinity());
  ASSERT_TRUE(hinf_pos.has_value());
  ASSERT_TRUE(hinf_neg.has_value());
  EXPECT_NE(*hinf_pos, *hinf_neg);

  EXPECT_EQ(BlockedBloomRuntimeFilter::HashBytesKey("AbC_123", true),
            BlockedBloomRuntimeFilter::HashBytesKey("abc_123", true));
  EXPECT_NE(BlockedBloomRuntimeFilter::HashBytesKey("AbC_123", false),
            BlockedBloomRuntimeFilter::HashBytesKey("abc_123", false));
  const std::string with_nul_a("a\0b", 3);
  const std::string with_nul_b("a\0c", 3);
  EXPECT_NE(BlockedBloomRuntimeFilter::HashBytesKey(with_nul_a, false),
            BlockedBloomRuntimeFilter::HashBytesKey(with_nul_b, false));
}

TEST(RuntimeFilterTest, FromBlockedBloomStringZeroFalseNegativesAndCiFolding) {
  auto bb = BlockedBloomRuntimeFilter::CreateBudgeted(4096, 4096, nullptr,
                                                      /*split_block=*/true);
  ASSERT_NE(bb, nullptr);
  for (int i = 0; i < 200; ++i) {
    bb->InsertHash(BlockedBloomRuntimeFilter::HashBytesKey(
        "Key_" + std::to_string(i), /*case_insensitive=*/true));
  }
  ASSERT_TRUE(
      bb->FinalizeOrDisable(BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr));
  const auto grp = RuntimeFilterGroup::FromBlockedBloomString(
      std::move(bb), /*case_insensitive=*/true, 200);
  ASSERT_NE(grp, nullptr);

  EXPECT_NE(grp->Describe().find("string_blocked_bloom(ci)"),
            std::string::npos);
  EXPECT_GT(grp->MemoryBytes(), 4096U);
  for (int i = 0; i < 200; ++i) {
    EXPECT_FALSE(grp->RejectString("key_" + std::to_string(i)));
    EXPECT_FALSE(grp->RejectString("KEY_" + std::to_string(i)));
  }
  size_t rejected = 0;
  for (int i = 10000; i < 10500; ++i) {
    if (grp->RejectString("miss_" + std::to_string(i))) {
      ++rejected;
    }
  }
  EXPECT_GT(rejected, 450U);

  auto disabled = BlockedBloomRuntimeFilter::CreateBudgeted(
      64, 64, nullptr, /*split_block=*/true);
  ASSERT_NE(disabled, nullptr);
  for (int i = 0; i < 2000; ++i) {
    disabled->InsertHash(BlockedBloomRuntimeFilter::HashBytesKey(
        "sat_" + std::to_string(i), /*case_insensitive=*/false));
  }
  EXPECT_FALSE(disabled->FinalizeOrDisable(
      BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr));
  EXPECT_EQ(RuntimeFilterGroup::FromBlockedBloomString(
                std::move(disabled), /*case_insensitive=*/false, 2000),
            nullptr);
}

TEST(RuntimeFilterTest, FilterBatchMatchesScalarRejectAcrossAllModesAndBounds) {
  static_assert(noexcept(std::declval<const RuntimeFilterGroup&>().FilterBatch(
      nullptr, nullptr, 0, true, nullptr)));

  auto expect_parity =
      [](const RuntimeFilterGroup& grp, const std::vector<int64_t>& keys,
         const std::vector<uint8_t>* nulls,
         const std::vector<uint32_t>& init_sel, bool first, bool prereserve) {
        std::vector<uint32_t> expected;
        if (first) {
          for (size_t i = 0; i < keys.size(); ++i) {
            const bool non_null = (nulls == nullptr) || ((*nulls)[i] == 0U);
            if (non_null && !grp.Reject(keys[i])) {
              expected.push_back(static_cast<uint32_t>(i));
            }
          }
        } else {
          for (const uint32_t r : init_sel) {
            const bool non_null = (nulls == nullptr) || ((*nulls)[r] == 0U);
            if (non_null && !grp.Reject(keys[r])) {
              expected.push_back(r);
            }
          }
        }

        std::vector<uint32_t> actual = init_sel;
        if (prereserve && actual.capacity() < keys.size()) {
          actual.reserve(keys.size());
        }
        grp.FilterBatch(keys.data(), nulls == nullptr ? nullptr : nulls->data(),
                        keys.size(), first, &actual);

        EXPECT_EQ(actual, expected);
      };

  auto check_all_shapes = [&](const RuntimeFilterGroup& grp,
                              const std::vector<int64_t>& pool) {
    std::mt19937_64 rng(9001);  // NOLINT(cert-msc32-c,cert-msc51-cpp)
    for (const size_t n : {size_t{0}, size_t{1}, size_t{1000}, size_t{4096}}) {
      std::vector<int64_t> keys(n);
      std::vector<uint8_t> nulls(n, 0);
      for (size_t i = 0; i < n; ++i) {
        keys[i] = pool[i % pool.size()];
        nulls[i] = (i % 5 == 0) ? 1U : 0U;
      }
      if (n >= 4) {
        std::shuffle(keys.begin(), keys.end(), rng);
      }

      std::vector<uint32_t> dup_sel;
      if (n > 0) {
        for (size_t i = 0; i < n; i += 3) {
          dup_sel.push_back(static_cast<uint32_t>(i));
          dup_sel.push_back(static_cast<uint32_t>(i));
        }
        dup_sel.push_back(static_cast<uint32_t>(n - 1));
      }

      for (const bool prereserve : {false, true}) {
        expect_parity(grp, keys, nullptr, {}, true, prereserve);
        expect_parity(grp, keys, &nulls, {}, true, prereserve);
      }
      expect_parity(grp, keys, nullptr, dup_sel, false, false);
      expect_parity(grp, keys, &nulls, dup_sel, false, false);
      expect_parity(grp, keys, nullptr, {}, false, false);
      expect_parity(grp, keys, &nulls, {}, false, false);
    }
  };

  // Dense bitmap with interior holes and extreme signed boundaries.
  {
    RuntimeFilterBuilder builder;
    for (int64_t i = -50; i <= 500; i += 3) {
      builder.Observe(i);
    }
    const auto dense = builder.Build();
    ASSERT_NE(dense, nullptr);
    ASSERT_TRUE(dense->has_dense_bits());
    check_all_shapes(*dense, {kMinI64, kMinI64 + 1, -51, -50, -49, 0, 1, 2, 3,
                              499, 500, 501, kMaxI64 - 1, kMaxI64});
  }

  // Dense bitmap anchored at INT64_MIN and INT64_MAX.
  {
    RuntimeFilterBuilder low_b;
    for (int64_t i = 0; i < 128; i += 2) {
      low_b.Observe(kMinI64 + i);
    }
    const auto low_dense = low_b.Build();
    ASSERT_NE(low_dense, nullptr);
    ASSERT_TRUE(low_dense->has_dense_bits());
    check_all_shapes(*low_dense,
                     {kMinI64, kMinI64 + 1, kMinI64 + 2, kMinI64 + 126,
                      kMinI64 + 127, kMinI64 + 128, -1, 0, 1, kMaxI64});

    RuntimeFilterBuilder high_b;
    for (int64_t i = 0; i < 128; i += 2) {
      high_b.Observe(kMaxI64 - i);
    }
    const auto high_dense = high_b.Build();
    ASSERT_NE(high_dense, nullptr);
    ASSERT_TRUE(high_dense->has_dense_bits());
    check_all_shapes(*high_dense,
                     {kMinI64, -1, 0, 1, kMaxI64 - 128, kMaxI64 - 127,
                      kMaxI64 - 126, kMaxI64 - 2, kMaxI64 - 1, kMaxI64});
  }

  // Single-key dense bitmap (lo == hi).
  {
    std::vector<std::unique_ptr<RuntimeFilter>> parts;
    parts.push_back(std::make_unique<MinMaxRuntimeFilter>(42, 42, 1));
    const RuntimeFilterGroup single(std::move(parts),
                                    std::vector<uint64_t>{uint64_t{1}}, 42, 42);
    ASSERT_TRUE(single.has_dense_bits());
    check_all_shapes(single, {kMinI64, 41, 42, 43, kMaxI64});
  }

  // Bounded BlockedBloom spanning full [INT64_MIN, INT64_MAX] range.
  {
    std::vector<int64_t> keys = {kMinI64, -100, 0, 100, kMaxI64};
    std::vector<std::unique_ptr<RuntimeFilter>> parts;
    parts.push_back(std::make_unique<MinMaxRuntimeFilter>(kMinI64, kMaxI64, 5));
    parts.push_back(
        BlockedBloomRuntimeFilter::BuildFromKeys(keys, keys.size()));
    const RuntimeFilterGroup grp(std::move(parts));
    ASSERT_TRUE(grp.IsInlineBlockedBloom());
    ASSERT_TRUE(grp.has_bounds());
    check_all_shapes(grp, {kMinI64, kMinI64 + 1, -100, -101, 0, 1, 99, 100,
                           kMaxI64 - 1, kMaxI64});
  }

  // Bounded BlockedBloom with narrow lo == hi and with interior bounds.
  {
    std::vector<int64_t> keys = {77};
    std::vector<std::unique_ptr<RuntimeFilter>> parts;
    parts.push_back(std::make_unique<MinMaxRuntimeFilter>(77, 77, 1));
    parts.push_back(
        BlockedBloomRuntimeFilter::BuildFromKeys(keys, keys.size()));
    const RuntimeFilterGroup single_bb(std::move(parts));
    ASSERT_TRUE(single_bb.IsInlineBlockedBloom());
    check_all_shapes(single_bb, {kMinI64, 76, 77, 78, kMaxI64});

    std::vector<std::unique_ptr<RuntimeFilter>> unbounded_parts;
    const std::vector<int64_t> bb_keys = {10, 20, 30, 40, 50};
    unbounded_parts.push_back(
        BlockedBloomRuntimeFilter::BuildFromKeys(bb_keys, bb_keys.size()));
    const RuntimeFilterGroup unbounded_bb(std::move(unbounded_parts));
    ASSERT_TRUE(unbounded_bb.IsInlineBlockedBloom());
    ASSERT_FALSE(unbounded_bb.has_bounds());
    check_all_shapes(unbounded_bb,
                     {kMinI64, 9, 10, 15, 20, 30, 40, 50, 51, kMaxI64});
  }

  // RejectAll clears both first == true and first == false with/without nulls.
  {
    const auto reject_all = RuntimeFilterBuilder().Build(true);
    ASSERT_NE(reject_all, nullptr);
    ASSERT_TRUE(reject_all->RejectsAll());
    check_all_shapes(*reject_all, {kMinI64, 0, kMaxI64});
  }

  // Bypassed mode never dereferences keys and updates saved-probe counters.
  {
    RuntimeFilterBuilder builder;
    for (int64_t i = 0; i < 100; ++i) {
      builder.Observe(i);
    }
    const auto bypassed = builder.Build();
    ASSERT_NE(bypassed, nullptr);
    bypassed->EnableDynamicBypass(/*sample_window=*/64,
                                  /*max_useful_pass_rate=*/0.5);
    for (int i = 0; i < 64; ++i) {
      ASSERT_FALSE(bypassed->Reject(0));
    }
    ASSERT_TRUE(bypassed->IsDynamicallyBypassed());
    const uint64_t saved_before = bypassed->DynamicBypassSavedProbes();

    std::vector<uint32_t> sel;
    bypassed->FilterBatch(nullptr, nullptr, 12, true, &sel);
    ASSERT_EQ(sel.size(), 12U);
    for (uint32_t i = 0; i < 12U; ++i) {
      EXPECT_EQ(sel[i], i);
    }

    const std::vector<uint8_t> nulls = {0, 1, 0, 1, 1, 0, 0, 1};
    bypassed->FilterBatch(nullptr, nulls.data(), nulls.size(), true, &sel);
    EXPECT_EQ(sel, (std::vector<uint32_t>{0, 2, 5, 6}));

    sel = {0, 1, 2, 3, 5, 7};
    bypassed->FilterBatch(nullptr, nulls.data(), nulls.size(), false, &sel);
    EXPECT_EQ(sel, (std::vector<uint32_t>{0, 2, 5}));

    EXPECT_EQ(bypassed->DynamicBypassSavedProbes(), saved_before + 12 + 8 + 6);
  }

  // Sampling ignores NULL rows and matches scalar Reject transitions.
  {
    RuntimeFilterBuilder builder;
    for (int64_t i = 0; i < 50; ++i) {
      builder.Observe(i);
    }
    const auto sampling = builder.Build();
    ASSERT_NE(sampling, nullptr);
    sampling->EnableDynamicBypass(/*sample_window=*/100,
                                  /*max_useful_pass_rate=*/0.5);
    std::vector<int64_t> keys(200, 1000);
    std::vector<uint8_t> nulls(200, 1);
    for (size_t i = 0; i < 50; ++i) {
      keys[i] = 10;
      nulls[i] = 0;
    }
    std::vector<uint32_t> sel;
    sampling->FilterBatch(keys.data(), nulls.data(), keys.size(), true, &sel);
    EXPECT_EQ(sel.size(), 50U);
    EXPECT_FALSE(sampling->IsDynamicallyBypassed());
    EXPECT_NEAR(sampling->ObservedPassRate(), 1.0, 1e-9);
  }
}

TEST(RuntimeFilterTest, BlockedBloomStaticInsertFinalizeWithSetBitsAndDisable) {
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(size_t{1} << 20));
  for (const bool split_block : {false, true}) {
    auto seq = BlockedBloomRuntimeFilter::CreateBudgeted(4096, 8192, &grant,
                                                         split_block);
    auto ext = BlockedBloomRuntimeFilter::CreateBudgeted(4096, 8192, &grant,
                                                         split_block);
    ASSERT_NE(seq, nullptr);
    ASSERT_NE(ext, nullptr);
    const auto ext_blocks = ext->MutableBlocks();
    ASSERT_FALSE(ext_blocks.empty());

    for (int64_t k = 0; k < 4096; ++k) {
      const uint64_t h = BlockedBloomRuntimeFilter::MixKey(k * 7 - 13);
      seq->InsertHash(h);
      BlockedBloomRuntimeFilter::InsertHashIntoBlocks(
          ext_blocks.data(), ext->BlockMask(), split_block, h);
    }
    ext->AddDistinctKeys(4096);
    size_t set_bits = 0;
    for (const uint64_t w : ext->Blocks()) {
      set_bits += static_cast<size_t>(std::popcount(w));
    }
    const bool seq_ok = seq->FinalizeOrDisable(0.5);
    const bool ext_ok = ext->FinalizeWithSetBitsOrDisable(set_bits, 0.5);

    EXPECT_TRUE(seq_ok);
    EXPECT_EQ(ext_ok, seq_ok);
    EXPECT_EQ(ext->DistinctKeys(), seq->DistinctKeys());
    EXPECT_TRUE(std::ranges::equal(seq->Blocks(), ext->Blocks()));
    EXPECT_FALSE(ext->FinalizeWithSetBitsOrDisable(
        set_bits, std::numeric_limits<double>::quiet_NaN()));
    EXPECT_TRUE(ext->disabled());
    EXPECT_TRUE(ext->MutableBlocks().empty());
    EXPECT_EQ(ext->ChargedBytes(), 0U);
    seq->Disable();
    EXPECT_TRUE(seq->disabled());
    EXPECT_EQ(seq->ChargedBytes(), 0U);
  }

  size_t words = 0;
  EXPECT_TRUE(RuntimeFilterBuilder::CanUseDenseBitmap(0, 1000, 100, &words));
  EXPECT_EQ(words, 16U);
  EXPECT_FALSE(RuntimeFilterBuilder::CanUseDenseBitmap(10, 5, 100, &words));
  EXPECT_FALSE(RuntimeFilterBuilder::CanUseDenseBitmap(
      0, static_cast<int64_t>(RuntimeFilterGroup::kMaxDenseSpan) + 1, 1000000,
      &words));
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(RuntimeFilterTest, BudgetedIntBuilderDemotesToBloomAndZeroLeaks) {
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(size_t{4} << 20));
  constexpr size_t kCap = 2048;
  constexpr size_t kTotal = 80'000;
  constexpr int64_t kStride = 104'729;

  std::shared_ptr<const RuntimeFilterGroup> group;
  {
    RuntimeFilterBuilder builder(
        kCap, RuntimeFilterBudgetConfig{
                  .grant = &grant,
                  .bloom_max_bytes = RuntimeFilterBuilder::kMinJoinBloomBytes,
                  .expected_keys = kTotal,
                  .allow_auto_grow = false,
              });
    for (size_t i = 0; i < kTotal; ++i) {
      builder.Observe(static_cast<int64_t>(i) * kStride);
    }

    EXPECT_TRUE(builder.overflowed());
    EXPECT_TRUE(builder.HasBloom());
    EXPECT_GT(builder.ChargedBytes(), 0U);
    EXPECT_LE(builder.ChargedBytes(), RuntimeFilterBuilder::kMinJoinBloomBytes);
    group = builder.Build(/*allow_reject_all=*/true);
    EXPECT_EQ(builder.ChargedBytes(), 0U);
  }

  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kMinMax));
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kBloom));
  EXPECT_GT(grant.UsedBytes(), 0U);
  for (size_t i = 0; i < kTotal; ++i) {
    ASSERT_FALSE(group->Reject(static_cast<int64_t>(i) * kStride)) << "i=" << i;
  }
  size_t rejected = 0;
  for (size_t i = 0; i < 10'000; ++i) {
    if (group->Reject((static_cast<int64_t>(i) * kStride) + 1)) {
      ++rejected;
    }
  }
  EXPECT_GT(rejected, 8'000U);
  group.reset();
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(RuntimeFilterTest, BudgetedIntBuilderCompactsDuplicatesAndParallelSorts) {
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(size_t{2} << 20));
  constexpr size_t kRows = 120'000;
  constexpr size_t kDistinct = 300;
  std::vector<int64_t> skewed(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    skewed[i] = static_cast<int64_t>((i * 17) % kDistinct);
  }

  std::shared_ptr<const RuntimeFilterGroup> exact;
  {
    RuntimeFilterBuilder builder(
        2048, RuntimeFilterBudgetConfig{
                  .grant = &grant,
                  .bloom_max_bytes = RuntimeFilterBuilder::kMinJoinBloomBytes,
                  .expected_keys = kRows,
                  .allow_auto_grow = false,
              });
    builder.Observe(skewed);
    EXPECT_FALSE(builder.overflowed());
    exact = builder.Build(/*allow_reject_all=*/true);
  }

  ASSERT_NE(exact, nullptr);
  EXPECT_TRUE(exact->Has(RuntimeFilterKind::kExactSet));
  EXPECT_EQ(exact->DistinctKeys(), kDistinct);
  for (size_t i = 0; i < kDistinct; ++i) {
    EXPECT_FALSE(exact->Reject(static_cast<int64_t>(i)));
  }
  EXPECT_TRUE(exact->Reject(static_cast<int64_t>(kDistinct)));
  exact.reset();

  // Exercise parallel SortUniqueKeys + parallel BlockedBloom insert (>= 65K).
  std::vector<int64_t> sparse;
  sparse.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    sparse.push_back(static_cast<int64_t>(i % 70'000) * 1'000'003LL);
  }
  std::shared_ptr<const RuntimeFilterGroup> bloom;
  {
    RuntimeFilterBuilder builder(
        kRows, RuntimeFilterBudgetConfig{
                   .grant = &grant,
                   .bloom_max_bytes = RuntimeFilterBuilder::kMinJoinBloomBytes,
                   .expected_keys = kRows,
                   .allow_auto_grow = false,
               });
    builder.Observe(sparse);
    bloom = builder.Build(/*allow_reject_all=*/true);
  }

  ASSERT_NE(bloom, nullptr);
  EXPECT_TRUE(bloom->Has(RuntimeFilterKind::kBloom));
  EXPECT_EQ(bloom->DistinctKeys(), 70'000U);
  for (size_t i = 0; i < 70'000; i += 7) {
    EXPECT_FALSE(bloom->Reject(static_cast<int64_t>(i) * 1'000'003LL));
  }
  bloom.reset();
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(RuntimeFilterTest, BudgetedIntBuilderTightGrantFallsBackToMinMax) {
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(size_t{256}, size_t{256}));
  grant.EnableAutoGrow(true);

  std::shared_ptr<const RuntimeFilterGroup> group;
  {
    RuntimeFilterBuilder builder(
        4096, RuntimeFilterBudgetConfig{
                  .grant = &grant,
                  .bloom_max_bytes = RuntimeFilterBuilder::kMinJoinBloomBytes,
                  .expected_keys = 5000,
                  .allow_auto_grow = false,
              });
    for (int64_t i = 0; i < 5000; ++i) {
      builder.Observe(i * 100);
    }
    group = builder.Build(/*allow_reject_all=*/true);
  }

  EXPECT_EQ(grant.GrantedBytes(), size_t{256});
  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kMinMax));
  EXPECT_FALSE(group->Has(RuntimeFilterKind::kBloom));
  EXPECT_EQ(group->Lo(), 0);
  EXPECT_EQ(group->Hi(), 499'900);
  EXPECT_TRUE(group->Reject(-1));
  EXPECT_FALSE(group->Reject(250'000));
  group.reset();
  EXPECT_EQ(grant.UsedBytes(), 0U);

  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tiny_grant,
                        coordinator.AcquireGrant(size_t{4}, size_t{4}));
  RuntimeFilterBuilder tiny_builder(
      4096, RuntimeFilterBudgetConfig{
                .grant = &tiny_grant,
                .bloom_max_bytes = RuntimeFilterBuilder::kMinJoinBloomBytes,
                .expected_keys = 100,
                .allow_auto_grow = false,
            });
  tiny_builder.Observe(10);
  tiny_builder.Observe(50);

  const auto tiny_group = tiny_builder.Build(/*allow_reject_all=*/true);

  ASSERT_NE(tiny_group, nullptr);
  EXPECT_TRUE(tiny_group->Has(RuntimeFilterKind::kMinMax));
  EXPECT_FALSE(tiny_group->Has(RuntimeFilterKind::kBloom));
  EXPECT_TRUE(tiny_group->Reject(9));
  EXPECT_FALSE(tiny_group->Reject(10));
  EXPECT_EQ(tiny_grant.UsedBytes(), 0U);
}

TEST(RuntimeFilterTest, BudgetedStringBuilderDemotesPastExactAndZeroLeaks) {
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(size_t{4} << 20));
  constexpr size_t kKeys =
      StringRuntimeFilterBuilder::kMaxTrackedStringKeys + 5'000;

  std::shared_ptr<const RuntimeFilterGroup> group;
  {
    StringRuntimeFilterBuilder builder(
        /*case_insensitive=*/true,
        RuntimeFilterBudgetConfig{
            .grant = &grant,
            .bloom_max_bytes = RuntimeFilterBuilder::kMinJoinBloomBytes,
            .expected_keys = kKeys,
            .allow_auto_grow = false,
        });
    for (size_t i = 0; i < kKeys; ++i) {
      builder.Observe("Key_" + std::to_string(i));
    }

    EXPECT_TRUE(builder.overflowed());
    EXPECT_TRUE(builder.HasBloom());
    EXPECT_LE(builder.ChargedBytes(), RuntimeFilterBuilder::kMinJoinBloomBytes);
    group = builder.Build(/*allow_reject_all=*/true);
    EXPECT_EQ(builder.ChargedBytes(), 0U);
  }

  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(group->HasStringFilter());
  EXPECT_NE(group->Describe().find("string_blocked_bloom(ci)"),
            std::string::npos);
  for (size_t i = 0; i < kKeys; i += 13) {
    EXPECT_FALSE(group->RejectString("key_" + std::to_string(i)));
    EXPECT_FALSE(group->RejectString("KEY_" + std::to_string(i)));
  }
  size_t rejected = 0;
  for (size_t i = 0; i < 10'000; ++i) {
    if (group->RejectString("absent_" + std::to_string(i))) {
      ++rejected;
    }
  }
  EXPECT_GT(rejected, 8'000U);
  group.reset();
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(RuntimeFilterTest, NullGrantBuilderChargesGlobalBudgetAndReleases) {
  auto& mb = ProcessMemoryBudget::Global();
  const ScopeExit reset_mb([&] { mb.ResetForTest(0); });
  mb.ResetForTest(/*limit_bytes=*/size_t{4} << 20, 0, 0,
                  /*check_rss_pressure=*/false);
  const size_t before = mb.QueryUsed();
  std::shared_ptr<const RuntimeFilterGroup> group;
  {
    RuntimeFilterBuilder builder(
        1024, RuntimeFilterBudgetConfig{
                  .grant = nullptr,
                  .bloom_max_bytes = RuntimeFilterBuilder::kMinJoinBloomBytes,
                  .expected_keys = 10'000,
              });
    for (int64_t i = 0; i < 10'000; ++i) {
      builder.Observe(i * 100'003LL);
    }
    EXPECT_GT(mb.QueryUsed(), before);
    group = builder.Build(/*allow_reject_all=*/true);
  }

  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kBloom));
  EXPECT_FALSE(group->Reject(0));
  EXPECT_FALSE(group->Reject(9'999LL * 100'003LL));
  group.reset();
  EXPECT_EQ(mb.QueryUsed(), before);
}

TEST(RuntimeFilterTest, StringExactAndBloomStayChargedUntilGroupDestroyed) {
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(size_t{4} << 20));

  std::shared_ptr<const RuntimeFilterGroup> exact;
  {
    StringRuntimeFilterBuilder builder(
        /*case_insensitive=*/true,
        RuntimeFilterBudgetConfig{
            .grant = &grant,
            .bloom_max_bytes = RuntimeFilterBuilder::kMinJoinBloomBytes,
            .expected_keys = 100,
            .allow_auto_grow = false,
        });
    for (size_t i = 0; i < 100; ++i) {
      builder.Observe("item_" + std::to_string(i));
    }
    exact = builder.Build(/*allow_reject_all=*/true);
    EXPECT_EQ(builder.ChargedBytes(), 0U);
  }

  ASSERT_NE(exact, nullptr);
  EXPECT_GT(grant.UsedBytes(), 0U);
  EXPECT_FALSE(exact->RejectString("ITEM_42"));
  EXPECT_TRUE(exact->RejectString("missing"));
  exact.reset();
  EXPECT_EQ(grant.UsedBytes(), 0U);

  std::shared_ptr<const RuntimeFilterGroup> classic;
  {
    StringRuntimeFilterBuilder builder(
        /*case_insensitive=*/false, RuntimeFilterBudgetConfig{
                                        .grant = &grant,
                                        .bloom_max_bytes = 0,
                                        .expected_keys = 5000,
                                        .allow_auto_grow = false,
                                    });
    for (size_t i = 0; i < 5000; ++i) {
      builder.Observe("row_" + std::to_string(i));
    }
    classic = builder.Build(/*allow_reject_all=*/true);
    EXPECT_EQ(builder.ChargedBytes(), 0U);
  }

  ASSERT_NE(classic, nullptr);
  EXPECT_GT(grant.UsedBytes(), 0U);
  EXPECT_FALSE(classic->RejectString("row_1234"));
  classic.reset();
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(RuntimeFilterTest, LegacyBuildersRepeatBuildAndRespectGrantAnchors) {
  StringRuntimeFilterBuilder sb(/*case_insensitive=*/true);
  sb.Observe("ALPHA");
  sb.Observe("");
  const auto s1 = sb.Build();
  const auto s2 = sb.Build();

  ASSERT_NE(s1, nullptr);
  ASSERT_NE(s2, nullptr);
  EXPECT_EQ(s1->Describe(), s2->Describe());
  EXPECT_FALSE(s1->RejectString("alpha"));
  EXPECT_TRUE(s1->RejectString("beta"));
  s1->RecordRejected(3);
  EXPECT_EQ(s1->RejectedRows(), 3U);
  EXPECT_EQ(s2->RejectedRows(), 0U);

  RuntimeFilterBuilder ib;
  for (int64_t k : {10, 20, 30}) {
    ib.Observe(k);
  }
  const auto i1 = ib.Build();
  const auto i2 = ib.Build();

  ASSERT_NE(i1, nullptr);
  ASSERT_NE(i2, nullptr);
  EXPECT_EQ(i1->Describe(), i2->Describe());
  EXPECT_FALSE(i2->Reject(20));
  EXPECT_TRUE(i2->Reject(25));

  QueryMemoryCoordinator coordinator(nullptr);
  std::optional<QueryMemoryGrant> slot;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, first_grant,
                        coordinator.AcquireGrant(size_t{1} << 20));
  slot.emplace(std::move(first_grant));
  runtime_filter_detail::FilterMemoryCharge old_charge(
      &*slot, /*allow_auto_grow=*/false);
  ASSERT_TRUE(old_charge.Reserve(128));
  RuntimeFilterBuilder stale_ib(
      128, RuntimeFilterBudgetConfig{
               .grant = &*slot,
               .bloom_max_bytes = RuntimeFilterBuilder::kMinJoinBloomBytes,
               .allow_auto_grow = false,
           });
  stale_ib.Observe(7);

  // Replace the grant at the same address so a fresh LifetimeAnchor is minted.
  slot.reset();
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, second_grant,
                        coordinator.AcquireGrant(size_t{1} << 20));
  slot.emplace(std::move(second_grant));
  runtime_filter_detail::FilterMemoryCharge new_charge(
      &*slot, /*allow_auto_grow=*/false);
  EXPECT_EQ(old_charge.TransferTo(new_charge, 128), 0U);
  for (int64_t i = 0; i < 200; ++i) {
    stale_ib.Observe(i * 100);
  }
  const auto fallback = stale_ib.Build(/*allow_reject_all=*/true);

  ASSERT_NE(fallback, nullptr);
  EXPECT_FALSE(fallback->Reject(7));
  EXPECT_FALSE(fallback->Reject(19'900));
  old_charge.ReleaseAll();
  EXPECT_EQ(slot->UsedBytes(), 0U);
}

}  // namespace
}  // namespace tinylamb
