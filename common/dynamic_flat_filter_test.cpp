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

#include "common/dynamic_flat_filter.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <random>
#include <vector>

#include "common/hash.hpp"
#include "common/runtime_filter.hpp"
#include "common/test_util.hpp"

namespace tinylamb {
namespace {

// Classic Dynamic Chained Bloom Filter baseline: when the active Bloom slice
// fills up, appends a new sub-filter; negative queries must probe every slice.
class ChainedDynamicBloomFilter {
 public:
  explicit ChainedDynamicBloomFilter(size_t slice_capacity = 8192)
      : slice_cap_(slice_capacity) {
    AddSlice();
  }

  void Insert(uint64_t key) {
    if (active_count_ >= slice_cap_) {
      AddSlice();
    }
    auto& bits = slices_.back();
    const uint64_t h1 = Mix64(key);
    const uint64_t h2 = Mix64(h1 ^ 0x517cc1b727220a95ULL);
    const size_t mask = (bits.size() * 64) - 1;
    for (uint64_t k = 0; k < 4; ++k) {
      const auto bit = static_cast<size_t>((h1 + k * h2) & mask);
      bits[bit >> 6U] |= (uint64_t{1} << (bit & 63U));
    }
    ++active_count_;
  }

  [[nodiscard]] bool Contains(uint64_t key) const noexcept {
    const uint64_t h1 = Mix64(key);
    const uint64_t h2 = Mix64(h1 ^ 0x517cc1b727220a95ULL);
    for (const auto& bits : slices_) {
      const size_t mask = (bits.size() * 64) - 1;
      bool hit = true;
      for (uint64_t k = 0; k < 4; ++k) {
        const auto bit = static_cast<size_t>((h1 + k * h2) & mask);
        if ((bits[bit >> 6U] & (uint64_t{1} << (bit & 63U))) == 0) {
          hit = false;
          break;
        }
      }
      if (hit) {
        return true;
      }
    }
    return false;
  }

  [[nodiscard]] size_t SliceCount() const noexcept { return slices_.size(); }

 private:
  static uint64_t Mix64(uint64_t x) noexcept {
    return SplitMix64Finalizer(x ^ 0x9e3779b97f4a7c15ULL);
  }

  void AddSlice() {
    size_t n_bits = 1024;
    while (n_bits < slice_cap_ * 10) {
      n_bits <<= 1;
    }
    slices_.emplace_back(n_bits / 64, 0ULL);
    active_count_ = 0;
  }

  size_t slice_cap_{8192};
  size_t active_count_{0};
  std::vector<std::vector<uint64_t>> slices_;
};

TEST(DynamicFlatFilterTest, ZeroFalseNegativesDynamicGrowthAndDelete) {
  // Start tiny (2,048 expected keys) and dynamically grow 16x to 32,768 keys
  // with multiset deletion semantics enabled.
  DynamicFlatFilter dff(2048, DynamicFlatFilter::kDefaultMaxMemoryBytes,
                        /*deduplicate=*/false);
  std::vector<uint64_t> inserted;
  inserted.reserve(32768);
  for (uint64_t k = 1; k <= 32768; ++k) {
    const uint64_t key = k * 0x9e3779b97f4a7c15ULL;
    inserted.push_back(key);
    dff.Insert(key);
  }

  EXPECT_EQ(dff.Size(), 32768U);
  EXPECT_GE(dff.Doublings(), 3U);

  // 0% false negatives across all dynamically grown keys.
  for (const uint64_t key : inserted) {
    ASSERT_TRUE(dff.Contains(key));
  }

  // Verify low false positive rate on 50,000 disjoint keys.
  size_t fps = 0;
  for (uint64_t q = 100000; q < 150000; ++q) {
    if (dff.Contains(q * 0xbf58476d1ce4e5b9ULL)) {
      ++fps;
    }
  }
  const double fpr = static_cast<double>(fps) / 50000.0;
  EXPECT_LT(fpr, 0.05);

  // Verify Delete removes keys cleanly without breaking remaining keys.
  for (size_t i = 0; i < 1000; ++i) {
    EXPECT_TRUE(dff.Delete(inserted[i]));
  }
  EXPECT_EQ(dff.Size(), 31768U);
  for (size_t i = 1000; i < inserted.size(); ++i) {
    ASSERT_TRUE(dff.Contains(inserted[i]));
  }
}

TEST(DynamicFlatFilterTest, MicrobenchmarkFlatQueryThroughputVsChainedDynamic) {
  // Streaming unknown-cardinality build: start at 8,192 capacity, insert
  // 120,000 keys (15x growth), then run 2,000,000 negative-heavy probes.
  constexpr size_t kInitialCap = 8192;
  constexpr size_t kBuildKeys = 120000;
  constexpr size_t kProbes = 2000000;

  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(20260601ULL);
  std::vector<uint64_t> build_keys(kBuildKeys);
  for (size_t i = 0; i < kBuildKeys; ++i) {
    build_keys[i] = rng();
  }
  std::vector<uint64_t> probe_keys(kProbes);
  for (size_t i = 0; i < kProbes; ++i) {
    probe_keys[i] = (i % 10 == 0) ? build_keys[i % kBuildKeys] : rng();
  }

  ChainedDynamicBloomFilter chained(kInitialCap);
  auto t0 = std::chrono::steady_clock::now();
  for (const uint64_t k : build_keys) {
    chained.Insert(k);
  }
  auto t1 = std::chrono::steady_clock::now();
  uint64_t chained_hits = 0;
  for (const uint64_t q : probe_keys) {
    chained_hits += chained.Contains(q) ? 1U : 0U;
  }
  auto t2 = std::chrono::steady_clock::now();

  DynamicFlatFilter dff(kInitialCap);
  auto t3 = std::chrono::steady_clock::now();
  for (const uint64_t k : build_keys) {
    dff.Insert(k);
  }
  auto t4 = std::chrono::steady_clock::now();
  uint64_t dff_hits = 0;
  for (const uint64_t q : probe_keys) {
    dff_hits += dff.Contains(q) ? 1U : 0U;
  }
  auto t5 = std::chrono::steady_clock::now();

  EXPECT_GE(dff_hits, kProbes / 10);
  EXPECT_GE(chained_hits, kProbes / 10);

  const double ch_ins_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double ch_qry_ms =
      std::chrono::duration<double, std::milli>(t2 - t1).count();
  const double dff_ins_ms =
      std::chrono::duration<double, std::milli>(t4 - t3).count();
  const double dff_qry_ms =
      std::chrono::duration<double, std::milli>(t5 - t4).count();

  std::printf(
      "[DynamicFlatFilterBench] 15x dynamic growth (8k -> 120k keys, 2M "
      "probes):\n"
      "  Chained Dynamic Bloom (%zu slices): insert=%.2f ms, query=%.2f ms, "
      "hits=%llu\n"
      "  SIGMOD'26 DFF (doublings=%u, ov=%zu): insert=%.2f ms, query=%.2f ms, "
      "hits=%llu\n"
      "  Query speedup=%.2fx\n",
      chained.SliceCount(), ch_ins_ms, ch_qry_ms,
      static_cast<unsigned long long>(chained_hits),
      static_cast<unsigned>(dff.Doublings()), dff.OverflowCount(), dff_ins_ms,
      dff_qry_ms, static_cast<unsigned long long>(dff_hits),
      ch_qry_ms / dff_qry_ms);

  EXPECT_LE(dff.OverflowCount(), 64U);
  EXPECT_FALSE(dff.Saturated());
}

TEST(DynamicFlatFilterTest, DuplicateKeyOneMillionInsertsDoesNotDoubleOrOom) {
  DynamicFlatFilter dff(/*initial_expected_keys=*/256);
  constexpr uint64_t kHotKey = 0x123456789ABCDEF0ULL;

  for (size_t i = 0; i < 1'000'000; ++i) {
    dff.Insert(kHotKey);
  }

  EXPECT_EQ(dff.Doublings(), 0U);
  EXPECT_EQ(dff.OverflowCount(), 0U);
  EXPECT_FALSE(dff.Saturated());
  EXPECT_LE(dff.MemoryBytes(), 65536U);
  EXPECT_TRUE(dff.Contains(kHotKey));
  EXPECT_FALSE(dff.Contains(kHotKey + 1));
}

TEST(DynamicFlatFilterTest,
     RuntimeFilterBuilderDuplicateKeyOneMillionDoesNotOom) {
  const ScopedEnvVar enable_dff("TINYLAMB_ENABLE_DYNAMIC_FLAT_FILTER", "1");
  const ScopedEnvVar unset_disable("TINYLAMB_DISABLE_DYNAMIC_FLAT_FILTER",
                                   nullptr);
  RuntimeFilterBuilder builder(/*max_tracked_keys=*/256);
  builder.EnableDynamicFlatOnOverflow(true);
  constexpr int64_t kHotKey = 42;

  for (size_t i = 0; i < 1'000'000; ++i) {
    builder.Observe(kHotKey);
  }
  builder.Observe(100);
  const auto group = builder.Build(/*allow_reject_all=*/true);

  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(builder.overflowed());
  EXPECT_FALSE(group->Reject(kHotKey));
  EXPECT_FALSE(group->Reject(100));
  EXPECT_TRUE(group->Reject(50));
  EXPECT_LE(group->MemoryBytes(), size_t{1} * 1024 * 1024);
}

TEST(DynamicFlatFilterTest,
     MemoryCapAndOverflowSaturationStayBoundedAndZeroFalseNegatives) {
  constexpr size_t kTinyCapBytes = 4096;
  DynamicFlatFilter dff(/*initial_expected_keys=*/64, kTinyCapBytes,
                        /*deduplicate=*/true);
  constexpr size_t kKeys = 20000;

  for (size_t i = 0; i < kKeys; ++i) {
    dff.Insert(static_cast<uint64_t>(i) * 0x9e3779b97f4a7c15ULL);
  }

  EXPECT_TRUE(dff.Saturated());
  EXPECT_EQ(dff.OverflowCount(), 0U);
  EXPECT_LE(dff.MemoryBytes(), kTinyCapBytes + 1024);
  for (size_t i = 0; i < kKeys; ++i) {
    ASSERT_TRUE(dff.Contains(static_cast<uint64_t>(i) * 0x9e3779b97f4a7c15ULL));
  }
}

TEST(DynamicFlatFilterTest, RuntimeFilterBuilderStreamingOverflowIntegration) {
  // Verify that RuntimeFilterBuilder with EnableDynamicFlatOnOverflow(true)
  // preserves NEON membership pruning even when keys exceed max_tracked_keys
  // by 40x (instead of degrading to MinMax-only).
  const ScopedEnvVar enable_dff("TINYLAMB_ENABLE_DYNAMIC_FLAT_FILTER", "1");
  const ScopedEnvVar unset_disable("TINYLAMB_DISABLE_DYNAMIC_FLAT_FILTER",
                                   nullptr);
  RuntimeFilterBuilder builder(/*max_tracked_keys=*/256);
  builder.EnableDynamicFlatOnOverflow(true);
  std::vector<int64_t> build_keys;
  build_keys.reserve(10000);
  for (int64_t i = 0; i < 10000; ++i) {
    const int64_t k = (i * 97LL) - 500000LL;
    build_keys.push_back(k);
    builder.Observe(k);
  }
  EXPECT_TRUE(builder.overflowed());
  const auto group = builder.Build(/*allow_reject_all=*/true);
  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kMinMax));
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kDynamicFlat));
  EXPECT_NE(group->Describe().find("dynamic_flat"), std::string::npos);

  // 0% false negatives on all build keys.
  for (const int64_t k : build_keys) {
    ASSERT_FALSE(group->Reject(k));
  }

  // High rejection power (>98%) on in-range absent keys (where MinMax alone
  // would reject 0%).
  size_t rejected = 0;
  constexpr size_t kAbsent = 20000;
  for (size_t i = 0; i < kAbsent; ++i) {
    const int64_t absent = (static_cast<int64_t>(i) * 97LL) - 500000LL + 13;
    if (group->Reject(absent)) {
      ++rejected;
    }
  }
  const double rej_rate =
      static_cast<double>(rejected) / static_cast<double>(kAbsent);
  EXPECT_GT(rej_rate, 0.98);
}

TEST(DynamicFlatFilterTest, OptInEnvGateDefaultsOffAndHonorsDisable) {
  ScopedEnvVar enable("TINYLAMB_ENABLE_DYNAMIC_FLAT_FILTER", nullptr);
  ScopedEnvVar disable("TINYLAMB_DISABLE_DYNAMIC_FLAT_FILTER", nullptr);

  EXPECT_FALSE(IsDynamicFlatFilterEnabled());

  RuntimeFilterBuilder builder(/*max_tracked_keys=*/256);
  builder.EnableDynamicFlatOnOverflow(true);
  for (int64_t i = 0; i < 1000; ++i) {
    builder.Observe(i);
  }
  const auto group = builder.Build(/*allow_reject_all=*/true);

  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(builder.overflowed());
  EXPECT_FALSE(group->Has(RuntimeFilterKind::kDynamicFlat));

  for (const char* truthy : {"1", "true", "on"}) {
    enable.Set(truthy);
    EXPECT_TRUE(IsDynamicFlatFilterEnabled()) << truthy;
  }
  for (const char* falsy : {"", "0", "false", "FALSE", "off", "OFF"}) {
    enable.Set(falsy);
    EXPECT_FALSE(IsDynamicFlatFilterEnabled()) << falsy;
  }
  enable.Set("1");
  disable.Set("1");
  EXPECT_FALSE(IsDynamicFlatFilterEnabled());
  disable.Set("0");
  EXPECT_TRUE(IsDynamicFlatFilterEnabled());
  disable.Set("false");
  EXPECT_TRUE(IsDynamicFlatFilterEnabled());
  disable.Set("no");
  EXPECT_TRUE(IsDynamicFlatFilterEnabled());
}

TEST(DynamicFlatFilterTest,
     LargeExpectedKeysRespectMemoryCapAndOverflowBounds) {
  DynamicFlatFilter dff(/*initial_expected_keys=*/size_t{1} << 60,
                        /*max_memory_bytes=*/8192);

  for (uint64_t k = 1; k <= 5000; ++k) {
    dff.Insert(SplitMix64(k));
  }

  EXPECT_LE(dff.MemoryBytes(),
            8192U +
                (DynamicFlatFilter::kMaxOverflowTableSlots * sizeof(uint64_t)) +
                256U);
  for (uint64_t k = 1; k <= 5000; ++k) {
    ASSERT_TRUE(dff.Contains(SplitMix64(k)));
  }
}

}  // namespace
}  // namespace tinylamb
