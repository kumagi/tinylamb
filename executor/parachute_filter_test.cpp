/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/parachute_filter.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <random>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/test_util.hpp"
#include "gtest/gtest.h"

namespace tinylamb::relational_detail {
namespace {

TEST(ParachuteFilterTest, ZeroFalseNegativesOnRangeEqualsAndIn) {
  constexpr size_t kDimRows = 2000;
  constexpr size_t kFactRows = 20000;

  std::unordered_map<int64_t, int64_t> dim_attr;
  std::vector<int64_t> sample;
  sample.reserve(kDimRows);
  for (size_t k = 0; k < kDimRows; ++k) {
    const auto attr = static_cast<int64_t>((k * 7919U) % 10000U);
    dim_attr[static_cast<int64_t>(k)] = attr;
    sample.push_back(attr);
  }

  std::vector<int64_t> fk_keys(kFactRows);
  std::vector<uint8_t> fk_nulls(kFactRows, 0);
  for (size_t i = 0; i < kFactRows; ++i) {
    if (i % 97 == 0) {
      fk_nulls[i] = 1;
      fk_keys[i] = 0;
    } else {
      fk_keys[i] = static_cast<int64_t>((i * 104729U) % kDimRows);
    }
  }

  for (const auto width :
       {ParachuteBitWidth::kBits8, ParachuteBitWidth::kBits16}) {
    const ParachuteBinSpec spec = ParachuteBinSpec::EquiDepth(sample, width);
    ParachuteFingerprintColumn fp(spec);
    fp.BuildFromForeignKeys(fk_keys, fk_nulls, dim_attr);

    // 1. Range predicate [1200, 1500]
    const uint16_t range_mask = spec.TranslateRange(1200, 1500);
    std::vector<uint32_t> sel;
    fp.FilterRows(range_mask, &sel);
    std::unordered_set<uint32_t> sel_set(sel.begin(), sel.end());

    size_t exact_matches = 0;
    for (size_t i = 0; i < kFactRows; ++i) {
      if (fk_nulls[i] != 0) {
        EXPECT_FALSE(sel_set.contains(static_cast<uint32_t>(i)));
        continue;
      }
      const int64_t a = dim_attr.at(fk_keys[i]);
      if (a >= 1200 && a <= 1500) {
        ++exact_matches;
        EXPECT_TRUE(sel_set.contains(static_cast<uint32_t>(i)));
      }
    }
    EXPECT_GT(exact_matches, 0U);
    EXPECT_LT(sel.size(), kFactRows / 3);

    // 2. Equality predicate
    const uint16_t eq_mask = spec.TranslateEquals(4242);
    fp.FilterRows(eq_mask, &sel);
    sel_set.clear();
    sel_set.insert(sel.begin(), sel.end());
    for (size_t i = 0; i < kFactRows; ++i) {
      if (fk_nulls[i] == 0 && dim_attr.at(fk_keys[i]) == 4242) {
        EXPECT_TRUE(sel_set.contains(static_cast<uint32_t>(i)));
      }
    }

    // 3. IN predicate
    const std::vector<int64_t> in_vals = {100, 5000, 9999};
    const uint16_t in_mask = spec.TranslateIn(in_vals);
    fp.FilterRows(in_mask, &sel);
    sel_set.clear();
    sel_set.insert(sel.begin(), sel.end());
    for (size_t i = 0; i < kFactRows; ++i) {
      if (fk_nulls[i] == 0) {
        const int64_t a = dim_attr.at(fk_keys[i]);
        if (a == 100 || a == 5000 || a == 9999) {
          EXPECT_TRUE(sel_set.contains(static_cast<uint32_t>(i)));
        }
      }
    }

    // 4. Empty range (lo > hi)
    EXPECT_EQ(spec.TranslateRange(500, 400), 0U);
  }
}

TEST(ParachuteFilterTest, MicrobenchmarkStarJoinSinglePassVsBaseline) {
  constexpr size_t kDim1Rows = 16384;
  constexpr size_t kDim2Rows = 16384;
  constexpr size_t kFactRows = 1'000'000;

  std::unordered_map<int64_t, int64_t> dim1_attr;
  std::unordered_map<int64_t, int64_t> dim2_attr;
  dim1_attr.reserve(kDim1Rows);
  dim2_attr.reserve(kDim2Rows);
  for (size_t k = 0; k < kDim1Rows; ++k) {
    dim1_attr[static_cast<int64_t>(k)] = static_cast<int64_t>(k);
  }
  for (size_t k = 0; k < kDim2Rows; ++k) {
    dim2_attr[static_cast<int64_t>(k)] = static_cast<int64_t>(k);
  }

  auto rng = SeededTestRng<std::mt19937_64>(20250613ULL);
  std::vector<int64_t> fk1(kFactRows);
  std::vector<int64_t> fk2(kFactRows);
  std::vector<int64_t> payload(kFactRows);
  for (size_t i = 0; i < kFactRows; ++i) {
    fk1[i] = static_cast<int64_t>(rng() % kDim1Rows);
    fk2[i] = static_cast<int64_t>(rng() % kDim2Rows);
    payload[i] = static_cast<int64_t>(i & 1023U);
  }

  // Build Parachute 16-bit fingerprint columns (offline / load time).
  const auto spec1 = ParachuteBinSpec::EquiWidth(
      0, static_cast<int64_t>(kDim1Rows - 1), ParachuteBitWidth::kBits16);
  const auto spec2 = ParachuteBinSpec::EquiWidth(
      0, static_cast<int64_t>(kDim2Rows - 1), ParachuteBitWidth::kBits16);
  ParachuteFingerprintColumn fp1(spec1);
  ParachuteFingerprintColumn fp2(spec2);
  fp1.BuildFromForeignKeys(fk1, {}, dim1_attr);
  fp2.BuildFromForeignKeys(fk2, {}, dim2_attr);

  // Selective dimension predicates (~6.25% each -> ~0.39% combined).
  constexpr int64_t kLo1 = 2048;
  constexpr int64_t kHi1 = 3071;
  constexpr int64_t kLo2 = 8192;
  constexpr int64_t kHi2 = 9215;

  // Build filtered dimension hash sets (same for both baseline and Parachute).
  std::unordered_set<int64_t> dim1_ht;
  std::unordered_set<int64_t> dim2_ht;
  for (const auto& [k, a] : dim1_attr) {
    if (a >= kLo1 && a <= kHi1) {
      dim1_ht.insert(k);
    }
  }
  for (const auto& [k, a] : dim2_attr) {
    if (a >= kLo2 && a <= kHi2) {
      dim2_ht.insert(k);
    }
  }

  constexpr int kIters = 10;

  // Baseline: scan all 1M FK rows and probe Dim1 + Dim2 hash tables.
  int64_t baseline_sum = 0;
  const auto t0 = std::chrono::steady_clock::now();
  for (int it = 0; it < kIters; ++it) {
    int64_t acc = 0;
    for (size_t i = 0; i < kFactRows; ++i) {
      if (dim1_ht.contains(fk1[i]) && dim2_ht.contains(fk2[i])) {
        acc += payload[i];
      }
    }
    baseline_sum = acc;
  }
  const auto t1 = std::chrono::steady_clock::now();

  // Parachute: O(1) mask translation + single-pass bitmask filter + probe only
  // surviving candidates.
  int64_t parachute_sum = 0;
  std::vector<uint32_t> candidates;
  candidates.reserve(kFactRows / 64);
  const auto t2 = std::chrono::steady_clock::now();
  for (int it = 0; it < kIters; ++it) {
    const uint16_t m1 = spec1.TranslateRange(kLo1, kHi1);
    const uint16_t m2 = spec2.TranslateRange(kLo2, kHi2);
    ParachuteFilterPairSinglePass(fp1, m1, fp2, m2, &candidates);
    int64_t acc = 0;
    for (const uint32_t row : candidates) {
      if (dim1_ht.contains(fk1[row]) && dim2_ht.contains(fk2[row])) {
        acc += payload[row];
      }
    }
    parachute_sum = acc;
  }
  const auto t3 = std::chrono::steady_clock::now();

  EXPECT_EQ(baseline_sum, parachute_sum);
  const double baseline_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count() / kIters;
  const double parachute_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count() / kIters;
  std::cout << "[Parachute Microbench 1M rows x 2 dims] baseline="
            << baseline_ms << " ms, parachute=" << parachute_ms
            << " ms, speedup=" << (baseline_ms / parachute_ms)
            << "x, survivors=" << candidates.size() << "\n";
  EXPECT_LT(parachute_ms, baseline_ms);
}

TEST(ParachuteFilterTest, ExcessBoundariesFoldIntoTopBitWithoutFalseNegatives) {
  for (const ParachuteBitWidth width :
       {ParachuteBitWidth::kBits8, ParachuteBitWidth::kBits16}) {
    ParachuteBinSpec spec;
    spec.width = width;
    for (int64_t b = 10; b <= 200; b += 10) {
      spec.boundaries.push_back(b);
    }

    const size_t max_bits = static_cast<size_t>(width);
    EXPECT_EQ(spec.NumBins(), max_bits);

    const std::vector<int64_t> fk_keys = {1, 2, 3, 4};
    const std::unordered_map<int64_t, int64_t> pk_to_attr = {
        {1, 5}, {2, 100}, {3, 190}, {4, 500}};
    ParachuteFingerprintColumn fp(spec);
    fp.BuildFromForeignKeys(fk_keys, {}, pk_to_attr);

    for (const auto& [fk, attr] : pk_to_attr) {
      const uint16_t bit = spec.ValueToBit(attr);
      EXPECT_NE(bit, 0U) << "attr=" << attr;
      EXPECT_EQ(bit & ~static_cast<uint16_t>((uint32_t{1} << max_bits) - 1U),
                0U);
      const uint16_t range_mask = spec.TranslateRange(attr, attr);
      EXPECT_NE(bit & range_mask, 0U) << "attr=" << attr;
    }

    std::vector<uint32_t> survivors;
    fp.FilterRows(spec.TranslateRange(180, 600), &survivors);
    EXPECT_NE(std::ranges::find(survivors, 2U), survivors.end());
    EXPECT_NE(std::ranges::find(survivors, 3U), survivors.end());
  }
}

}  // namespace
}  // namespace tinylamb::relational_detail
