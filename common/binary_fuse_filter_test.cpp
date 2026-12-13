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

#include "common/binary_fuse_filter.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <vector>

#include "common/runtime_filter.hpp"

namespace tinylamb {
namespace {

TEST(BinaryFuseFilterTest, ZeroFalseNegativesAndTheoreticalFpr) {
  constexpr size_t kN = 50000;
  std::vector<int64_t> keys(kN);
  for (size_t i = 0; i < kN; ++i) {
    keys[i] = static_cast<int64_t>(i) * 10007LL + 13LL;
  }

  BinaryFuseFilter bf;
  ASSERT_TRUE(bf.Build(keys));
  EXPECT_EQ(bf.Size(), kN);

  // Zero false negatives.
  for (int64_t k : keys) {
    ASSERT_TRUE(bf.ContainsI64(k)) << "FN on key=" << k;
  }

  // Measure empirical FPR on 200,000 absent keys (theoretical = 1/256 = 0.39%).
  constexpr size_t kAbsent = 200000;
  size_t fps = 0;
  for (size_t i = 0; i < kAbsent; ++i) {
    const int64_t k = static_cast<int64_t>(i) * 10007LL + 5LL;
    if (bf.ContainsI64(k)) {
      ++fps;
    }
  }
  const double fpr = static_cast<double>(fps) / static_cast<double>(kAbsent);
  const double bits_per_key =
      static_cast<double>(bf.MemoryBytes() * 8) / static_cast<double>(kN);
  EXPECT_LT(fpr, 0.006);         // < 0.6% (vs 0.39% theoretical)
  EXPECT_LT(bits_per_key, 10.5);  // ~9.1 bits/key
}

TEST(BinaryFuseFilterTest, BenchmarkVsBlockedBloomRuntimeFilter) {
  constexpr size_t kN = 100000;
  std::vector<int64_t> keys(kN);
  for (size_t i = 0; i < kN; ++i) {
    keys[i] = static_cast<int64_t>(i) * 1000003LL;
  }

  auto bloom = BlockedBloomRuntimeFilter::BuildFromKeys(keys, keys.size());
  BinaryFuseFilter fuse;
  ASSERT_TRUE(fuse.Build(keys));

  constexpr size_t kProbes = 2000000;
  size_t bloom_fp = 0;
  const auto t0 = std::chrono::steady_clock::now();
  for (size_t i = 0; i < kProbes; ++i) {
    const int64_t k = static_cast<int64_t>(i) * 1000003LL + 7LL;
    if (!bloom->Reject(k)) {
      ++bloom_fp;
    }
  }
  const auto t1 = std::chrono::steady_clock::now();
  const double bloom_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();

  size_t fuse_fp = 0;
  const auto t2 = std::chrono::steady_clock::now();
  for (size_t i = 0; i < kProbes; ++i) {
    const int64_t k = static_cast<int64_t>(i) * 1000003LL + 7LL;
    if (fuse.ContainsI64(k)) {
      ++fuse_fp;
    }
  }
  const auto t3 = std::chrono::steady_clock::now();
  const double fuse_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count();

  const double bloom_fpr =
      100.0 * static_cast<double>(bloom_fp) / static_cast<double>(kProbes);
  const double fuse_fpr =
      100.0 * static_cast<double>(fuse_fp) / static_cast<double>(kProbes);

  std::fprintf(
      stderr,
      "[BinaryFuse-8 vs BlockedBloom (N=100k, 2M probes)] Size: Bloom=%zu B -> "
      "BinaryFuse=%zu B (%.2fx smaller) | FPR: Bloom=%.2f%% -> BinaryFuse="
      "%.2f%% (%.2fx lower) | Probe 2M: Bloom=%.2f ms, BinaryFuse=%.2f ms\n",
      bloom->MemoryBytes(), fuse.MemoryBytes(),
      static_cast<double>(bloom->MemoryBytes()) /
          static_cast<double>(fuse.MemoryBytes()),
      bloom_fpr, fuse_fpr, bloom_fpr / std::max(fuse_fpr, 1e-6), bloom_ms,
      fuse_ms);

  // Strictly smaller memory (>2x smaller) AND lower FPR (~0.39%).
  EXPECT_LT(fuse.MemoryBytes() * 2, bloom->MemoryBytes());
  EXPECT_LE(fuse_fpr, bloom_fpr);
  EXPECT_LT(fuse_fpr, 0.50);
}

TEST(BinaryFuseFilterTest, RuntimeFilterGroupEndToEndIntegration) {
  BinaryFuseFilter::ResetStats();
  // Build a wide sparse key set (>4096 distinct keys, span > kMaxDenseSpan)
  // so RuntimeFilterBuilder activates BinaryFuseRuntimeFilter.
  constexpr size_t kN = 10000;
  RuntimeFilterBuilder builder;
  std::vector<int64_t> build_keys;
  build_keys.reserve(kN);
  for (size_t i = 0; i < kN; ++i) {
    const int64_t k = static_cast<int64_t>(i) * 100000LL;
    build_keys.push_back(k);
    builder.Observe(k);
  }
  auto group = builder.Build();
  ASSERT_NE(group, nullptr);
  EXPECT_TRUE(group->Has(RuntimeFilterKind::kBloom));
  EXPECT_TRUE(group->HasBinaryFuse());
  EXPECT_GT(BinaryFuseFilter::FiltersBuilt(), 0U);

  // Zero false negatives through RuntimeFilterGroup::Reject().
  for (int64_t k : build_keys) {
    ASSERT_FALSE(group->Reject(k)) << "FN in RuntimeFilterGroup on key=" << k;
  }

  // High rejection rate on absent keys inside [lo, hi].
  size_t rejected = 0;
  constexpr size_t kProbes = 50000;
  for (size_t i = 0; i < kProbes; ++i) {
    const int64_t k = static_cast<int64_t>(i % kN) * 100000LL + 37LL;
    if (group->Reject(k)) {
      ++rejected;
    }
  }
  EXPECT_GT(rejected, kProbes * 99 / 100);  // > 99% rejection!

  // Verify opt-out flag falls back cleanly to BlockedBloomRuntimeFilter.
  ::setenv("TINYLAMB_DISABLE_BINARY_FUSE_FILTER", "1", 1);
  auto fallback = builder.Build();
  ::unsetenv("TINYLAMB_DISABLE_BINARY_FUSE_FILTER");
  ASSERT_NE(fallback, nullptr);
  EXPECT_TRUE(fallback->Has(RuntimeFilterKind::kBloom));
  EXPECT_FALSE(fallback->HasBinaryFuse());
  for (int64_t k : build_keys) {
    ASSERT_FALSE(fallback->Reject(k));
  }
}

}  // namespace
}  // namespace tinylamb
