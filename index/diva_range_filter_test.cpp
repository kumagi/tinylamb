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

#include "common/diva_range_filter.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "common/test_util.hpp"
#include "gtest/gtest.h"

namespace tinylamb {
namespace {

std::string MakeSharedPrefixKey(uint64_t tenant, uint64_t bucket,
                                uint64_t seq) {
  std::ostringstream os;
  os << "tenant_" << std::setw(4) << std::setfill('0') << tenant << "/service_"
     << std::setw(3) << std::setfill('0') << bucket << "/obj_" << std::setw(10)
     << std::setfill('0') << seq;
  return os.str();
}

TEST(DivaRangeFilterTest, ZeroFalseNegativesBulkAndDynamicInsertDelete) {
  auto rng = SeededTestRng<std::mt19937_64>(2025);
  std::set<std::string> ground_truth;
  std::vector<std::string> initial_keys;
  initial_keys.reserve(4000);
  for (size_t i = 0; i < 4000; ++i) {
    // Sparse seq values (multiples of 50) leave gaps for empty range queries.
    std::string k =
        MakeSharedPrefixKey(rng() % 20, rng() % 10, (rng() % 20000) * 50);
    if (ground_truth.insert(k).second) {
      initial_keys.push_back(std::move(k));
    }
  }
  // Add edge-case keys including empty string, prefixes, and embedded NULs.
  std::string nul_key = "bin";
  nul_key.push_back('\0');
  nul_key.push_back('a');
  const std::vector<std::string> edge_keys = {"", "a", "ab", "abc", nul_key};
  for (const auto& k : edge_keys) {
    if (ground_truth.insert(k).second) {
      initial_keys.push_back(k);
    }
  }
  std::sort(initial_keys.begin(), initial_keys.end());

  DivaRangeFilter diva;
  diva.BuildFromSorted(initial_keys);
  ASSERT_EQ(diva.KeyCount(), initial_keys.size());

  // Dynamic inserts (triggering block splits) + deletes.
  std::vector<std::string> inserted;
  for (size_t i = 0; i < 2000; ++i) {
    std::string k = MakeSharedPrefixKey(rng() % 20, rng() % 10,
                                        ((rng() % 20000) * 50) + 25);
    if (ground_truth.insert(k).second) {
      diva.Insert(k);
      inserted.push_back(std::move(k));
    }
  }
  for (size_t i = 0; i < inserted.size(); i += 3) {
    ground_truth.erase(inserted[i]);
    ASSERT_TRUE(diva.Delete(inserted[i]));
  }
  ASSERT_EQ(diva.KeyCount(), ground_truth.size());

  // 1. Every present key must return true (0% false negatives).
  for (const auto& k : ground_truth) {
    ASSERT_TRUE(diva.MayContain(k)) << "FN on point key=" << k;
    ASSERT_TRUE(diva.MayContainRange(k, k)) << "FN on singleton range=" << k;
  }

  // 2. Random range queries: 0% FN and low FPR on empty ranges.
  size_t empty_queries = 0;
  size_t false_positives = 0;
  for (size_t q = 0; q < 5000; ++q) {
    const uint64_t tenant = rng() % 20;
    const uint64_t bucket = rng() % 10;
    const uint64_t base = ((rng() % 20000) * 50) + 1;
    const std::string lo = MakeSharedPrefixKey(tenant, bucket, base);
    const std::string hi = MakeSharedPrefixKey(tenant, bucket, base + 20);
    const auto it = ground_truth.lower_bound(lo);
    const bool actual = (it != ground_truth.end() && *it <= hi);
    const bool pred = diva.MayContainRange(lo, hi);
    if (actual) {
      ASSERT_TRUE(pred) << "FN on range [" << lo << ", " << hi << "]";
    } else {
      ++empty_queries;
      if (pred) {
        ++false_positives;
      }
    }
  }
  const double fpr = empty_queries > 0 ? (static_cast<double>(false_positives) /
                                          static_cast<double>(empty_queries))
                                       : 0.0;
  EXPECT_LT(fpr, 0.10) << "FPR too high: " << fpr;
}

TEST(DivaRangeFilterTest, MicrobenchmarkEmptyRangePruningVsFullKeySearch) {
  constexpr size_t kNumKeys = 200000;
  constexpr size_t kNumQueries = 100000;

  // Build 200k sorted variable-length shared-prefix keys (like LSM SSTable
  // string keys with ~42 bytes average length).
  auto rng = SeededTestRng<std::mt19937_64>(999);
  std::vector<std::string> sorted_keys;
  sorted_keys.reserve(kNumKeys);
  size_t raw_key_bytes = 0;
  for (size_t i = 0; i < kNumKeys; ++i) {
    const uint64_t tenant = i / 2000;
    const uint64_t bucket = (i / 200) % 10;
    const uint64_t seq = (i % 200) * 1000;
    std::string k = MakeSharedPrefixKey(tenant, bucket, seq);
    raw_key_bytes += k.size();
    sorted_keys.push_back(std::move(k));
  }
  std::sort(sorted_keys.begin(), sorted_keys.end());

  DivaRangeFilter diva;
  diva.BuildFromSorted(sorted_keys);

  // Generate 100k narrow empty range queries falling between existing keys.
  std::vector<std::pair<std::string, std::string>> queries;
  queries.reserve(kNumQueries);
  for (size_t q = 0; q < kNumQueries; ++q) {
    const uint64_t tenant = rng() % 100;
    const uint64_t bucket = rng() % 10;
    const uint64_t gap_seq = ((rng() % 199) * 1000) + 100 + (rng() % 700);
    queries.emplace_back(MakeSharedPrefixKey(tenant, bucket, gap_seq),
                         MakeSharedPrefixKey(tenant, bucket, gap_seq + 15));
  }

  // Baseline: binary search directly over the full variable-length sorted_keys.
  auto run_baseline = [&]() -> uint64_t {
    uint64_t hits = 0;
    for (const auto& [lo, hi] : queries) {
      const auto it =
          std::lower_bound(sorted_keys.begin(), sorted_keys.end(), lo);
      if (it != sorted_keys.end() && *it <= hi) {
        ++hits;
      }
    }
    return hits;
  };

  // Diva-filtered: check DivaRangeFilter first; only probe sorted_keys on
  // positive filter hits.
  auto run_diva = [&](uint64_t* filter_positives) -> uint64_t {
    uint64_t hits = 0;
    uint64_t pos = 0;
    for (const auto& [lo, hi] : queries) {
      if (!diva.MayContainRange(lo, hi)) {
        continue;
      }
      ++pos;
      const auto it =
          std::lower_bound(sorted_keys.begin(), sorted_keys.end(), lo);
      if (it != sorted_keys.end() && *it <= hi) {
        ++hits;
      }
    }
    *filter_positives = pos;
    return hits;
  };

  uint64_t fp_count = 0;
  const uint64_t base_hits = run_baseline();
  const uint64_t diva_hits = run_diva(&fp_count);
  ASSERT_EQ(diva_hits, base_hits);
  ASSERT_EQ(base_hits, 0U);

  constexpr int kIters = 3;
  auto t0 = std::chrono::steady_clock::now();
  uint64_t sink1 = 0;
  for (int it = 0; it < kIters; ++it) {
    sink1 += run_baseline();
  }
  auto t1 = std::chrono::steady_clock::now();

  auto t2 = std::chrono::steady_clock::now();
  uint64_t sink2 = 0;
  for (int it = 0; it < kIters; ++it) {
    sink2 += run_diva(&fp_count);
  }
  auto t3 = std::chrono::steady_clock::now();
  ASSERT_EQ(sink1, sink2);

  const double base_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count() / kIters;
  const double diva_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count() / kIters;
  const double fpr =
      static_cast<double>(fp_count) / static_cast<double>(kNumQueries);
  const double bytes_per_key =
      static_cast<double>(diva.MemoryBytes()) / static_cast<double>(kNumKeys);
  std::cout << "[BENCH Diva] keys=" << kNumKeys << " queries=" << kNumQueries
            << " raw=" << (raw_key_bytes / 1024)
            << "KB diva=" << (diva.MemoryBytes() / 1024) << "KB ("
            << bytes_per_key << " B/key) fpr=" << (fpr * 100.0)
            << "% baseline=" << base_ms << "ms diva=" << diva_ms
            << "ms speedup=" << (base_ms / diva_ms) << "x\n";
  EXPECT_LT(fpr, 0.01);
}

TEST(DivaRangeFilterTest, MemoryBytesTracksCapacityAndHeapOnlyPivots) {
  const size_t sso_cap = std::string{}.capacity();
  const std::string long_prefix(sso_cap + 64, 'p');
  const size_t long_key_len = long_prefix.size() + 4;
  auto make_key = [](const std::string& prefix, size_t idx) {
    std::ostringstream os;
    os << prefix << std::setw(4) << std::setfill('0') << (idx * 100);
    return os.str();
  };
  constexpr size_t kNumKeys = 16;
  std::vector<std::string> short_keys;
  std::vector<std::string> long_keys;
  short_keys.reserve(kNumKeys);
  long_keys.reserve(kNumKeys);
  for (size_t i = 0; i < kNumKeys; ++i) {
    short_keys.push_back(make_key("", i));
    long_keys.push_back(make_key(long_prefix, i));
  }
  const DivaRangeFilter::Options opts{
      .target_block_size = 4,
      .max_block_size = 8,
  };
  DivaRangeFilter short_filter(opts);
  DivaRangeFilter long_filter(opts);

  short_filter.BuildFromSorted(short_keys);
  long_filter.BuildFromSorted(long_keys);

  ASSERT_EQ(short_filter.BlockCount(), 6U);
  ASSERT_EQ(long_filter.BlockCount(), 6U);
  const size_t short_build_bytes = short_filter.MemoryBytes();
  const size_t long_build_bytes = long_filter.MemoryBytes();
  // Five non-empty pivots exceed SSO capacity (keys[0], keys[4], keys[8],
  // keys[12], and trailing sentinel keys[15] + '\0').
  EXPECT_GE(long_build_bytes, short_build_bytes + (5 * (long_key_len + 1)));

  for (const char* suffix : {"0410", "0420", "0430", "0440"}) {
    long_filter.Insert(long_prefix + suffix);
  }

  ASSERT_EQ(long_filter.BlockCount(), 6U);
  const size_t after_fill_bytes = long_filter.MemoryBytes();
  EXPECT_GE(after_fill_bytes, long_build_bytes + (4 * sizeof(uint32_t)));

  long_filter.Insert(long_prefix + "0450");

  ASSERT_EQ(long_filter.BlockCount(), 7U);
  const size_t after_split_bytes = long_filter.MemoryBytes();
  EXPECT_GE(after_split_bytes, after_fill_bytes + long_key_len + 1);

  ASSERT_TRUE(long_filter.Delete(long_prefix + "0450"));

  EXPECT_EQ(long_filter.KeyCount(), 20U);
  EXPECT_EQ(long_filter.BlockCount(), 7U);
  EXPECT_EQ(long_filter.MemoryBytes(), after_split_bytes);
}

}  // namespace
}  // namespace tinylamb
