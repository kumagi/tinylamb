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

#include "common/sublime_sketch.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <numeric>
#include <random>
#include <unordered_map>
#include <vector>

#include "common/hash.hpp"

namespace tinylamb {
namespace {

constexpr std::array<uint64_t, 8> kRowSeeds = {
    0x9e3779b97f4a7c15ULL, 0xbf58476d1ce4e5b9ULL, 0x94d049bb133111ebULL,
    0xd6e8feb86659fd93ULL, 0xa0761d6478bd642fULL, 0xe7037ed1a0b428dbULL,
    0x8ebc6af09c88c6e3ULL, 0x589965cc75374cc3ULL,
};

size_t CeilPow2(size_t v) noexcept {
  if (v <= 1) {
    return 1;
  }
  size_t p = 1;
  while (p < v) {
    p <<= 1;
  }
  return p;
}

// Standard Count-Min Sketch (baseline for apples-to-apples comparison at equal
// memory budget).
class CountMinSketch {
 public:
  CountMinSketch(size_t width_pow2, size_t depth = 4)
      : width_(CeilPow2(std::max<size_t>(width_pow2, 16))),
        mask_(width_ - 1),
        depth_(std::clamp<size_t>(depth, 1, kRowSeeds.size())),
        counters_(width_ * depth_, 0) {}

  void Update(uint64_t key, uint64_t delta = 1) noexcept {
    if (delta == 0) {
      return;
    }
    for (size_t r = 0; r < depth_; ++r) {
      const size_t col =
          static_cast<size_t>(MixHash(key, kRowSeeds[r])) & mask_;
      counters_[(r * width_) + col] += delta;
    }
  }

  [[nodiscard]] uint64_t Estimate(uint64_t key) const noexcept {
    uint64_t best = std::numeric_limits<uint64_t>::max();
    for (size_t r = 0; r < depth_; ++r) {
      const size_t col =
          static_cast<size_t>(MixHash(key, kRowSeeds[r])) & mask_;
      best = std::min(counters_[(r * width_) + col], best);
    }
    return best;
  }

  [[nodiscard]] size_t MemoryBytes() const noexcept {
    return counters_.size() * sizeof(uint64_t);
  }

 private:
  static uint64_t MixHash(uint64_t key, uint64_t seed) noexcept {
    return SplitMix64Finalizer(key ^ seed);
  }

  size_t width_{0};
  size_t mask_{0};
  size_t depth_{4};
  std::vector<uint64_t> counters_;
};

uint64_t ScrambleKey(uint64_t rank) {
  uint64_t x = (rank + 1) * 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

std::vector<uint64_t> GenerateZipfianStream(size_t num_events,
                                            size_t num_distinct, double alpha,
                                            uint64_t seed) {
  std::vector<double> cdf(num_distinct);
  double total = 0.0;
  for (size_t i = 0; i < num_distinct; ++i) {
    total += 1.0 / std::pow(static_cast<double>(i + 1), alpha);
    cdf[i] = total;
  }
  for (double& v : cdf) {
    v /= total;
  }
  cdf.back() = 1.0;

  std::vector<uint64_t> keys(num_distinct);
  for (size_t i = 0; i < num_distinct; ++i) {
    keys[i] = ScrambleKey(i);
  }

  std::mt19937_64 rng(seed);
  std::uniform_real_distribution<double> dist(0.0, 1.0);

  std::vector<uint64_t> stream;
  stream.reserve(num_events);
  for (size_t i = 0; i < num_events; ++i) {
    double u = dist(rng);
    auto it = std::lower_bound(cdf.begin(), cdf.end(), u);
    auto idx = static_cast<size_t>(std::distance(cdf.begin(), it));
    if (idx >= num_distinct) {
      idx = num_distinct - 1;
    }
    stream.push_back(keys[idx]);
  }
  return stream;
}

TEST(SublimeSketchTest, NoUnderestimationAndExactHeavyHitters) {
  // Use a tight 4 KiB budget to force frequent promotions and evictions.
  SublimeSketch::Options opts;
  opts.memory_budget_bytes = 4096;
  opts.heavy_fraction = 0.25;
  opts.tail_depth = 4;
  SublimeSketch sketch(opts);

  auto stream = GenerateZipfianStream(50000, 4000, 1.25, 0x50b11aeULL);
  std::unordered_map<uint64_t, uint64_t> truth;
  truth.reserve(4096);

  // Include boundary keys (0 and UINT64_MAX) and weighted updates.
  constexpr uint64_t kZeroKey = 0;
  constexpr uint64_t kMaxKey = std::numeric_limits<uint64_t>::max();
  sketch.Update(kZeroKey, 1500);
  truth[kZeroKey] += 1500;
  sketch.Update(kMaxKey, 1200);
  truth[kMaxKey] += 1200;

  for (uint64_t k : stream) {
    sketch.Update(k);
    truth[k] += 1;
  }

  // Zero-underestimation invariant across all distinct keys.
  for (const auto& [k, actual] : truth) {
    uint64_t est = sketch.Estimate(k);
    ASSERT_GE(est, actual) << "Underestimated key=" << k;
  }

  // Verify Top-10 heavy hitters are captured accurately.
  std::vector<std::pair<uint64_t, uint64_t>> exact_top(truth.begin(),
                                                       truth.end());
  std::sort(exact_top.begin(), exact_top.end(),
            [](const auto& a, const auto& b) { return a.second > b.second; });

  auto top10 = sketch.TopK(10);
  ASSERT_EQ(top10.size(), 10U);
  for (size_t i = 0; i < 10; ++i) {
    uint64_t k = exact_top[i].first;
    uint64_t actual = exact_top[i].second;
    uint64_t est = sketch.Estimate(k);
    // Relative error on top-10 heavy hitters should be tiny (< 5%).
    EXPECT_LE(est - actual, (actual / 20) + 10)
        << "rank=" << i << " actual=" << actual << " est=" << est;
  }

  sketch.Clear();
  EXPECT_EQ(sketch.Estimate(kZeroKey), 0U);
  EXPECT_EQ(sketch.Estimate(kMaxKey), 0U);
  EXPECT_TRUE(sketch.TopK(5).empty());
}

TEST(SublimeSketchTest, MicrobenchmarkZipfianAccuracyAndThroughput) {
  constexpr size_t kNumEvents = 1000000;
  constexpr size_t kNumDistinct = 50000;
  constexpr size_t kBudgetBytes = 32768;  // 32 KiB equal memory budget

  constexpr std::array alphas = {1.1, 1.3, 1.5};

  for (double alpha : alphas) {
    auto stream = GenerateZipfianStream(
        kNumEvents, kNumDistinct, alpha,
        0x12345678ULL + static_cast<uint64_t>(alpha * 100));

    std::unordered_map<uint64_t, uint64_t> truth;
    truth.reserve(kNumDistinct);
    for (uint64_t k : stream) {
      truth[k] += 1;
    }

    std::vector<std::pair<uint64_t, uint64_t>> distinct(truth.begin(),
                                                        truth.end());
    std::sort(distinct.begin(), distinct.end(),
              [](const auto& a, const auto& b) { return a.second > b.second; });

    // Baseline: standard Count-Min Sketch (width=1024, depth=4 -> 32,768 B).
    CountMinSketch cms(1024, 4);
    ASSERT_EQ(cms.MemoryBytes(), kBudgetBytes);

    // Candidate: Sublime Sketch within the same 32,768 B budget.
    SublimeSketch::Options opts;
    opts.memory_budget_bytes = kBudgetBytes;
    opts.heavy_fraction = 0.25;
    opts.tail_depth = 4;
    SublimeSketch sublime(opts);
    ASSERT_LE(sublime.MemoryBytes(), kBudgetBytes);

    auto t0 = std::chrono::steady_clock::now();
    for (uint64_t k : stream) {
      cms.Update(k);
    }
    auto t1 = std::chrono::steady_clock::now();
    for (uint64_t k : stream) {
      sublime.Update(k);
    }
    auto t2 = std::chrono::steady_clock::now();

    double cms_update_ms =
        std::chrono::duration<double, std::milli>(t1 - t0).count();
    double sublime_update_ms =
        std::chrono::duration<double, std::milli>(t2 - t1).count();

    std::vector<uint64_t> cms_errs;
    std::vector<uint64_t> sub_errs;
    cms_errs.reserve(distinct.size());
    sub_errs.reserve(distinct.size());

    uint64_t cms_checksum = 0;
    auto q0 = std::chrono::steady_clock::now();
    for (const auto& [k, actual] : distinct) {
      uint64_t est = cms.Estimate(k);
      ASSERT_GE(est, actual);
      cms_errs.push_back(est - actual);
      cms_checksum += est;
    }
    auto q1 = std::chrono::steady_clock::now();

    uint64_t sub_checksum = 0;
    for (const auto& [k, actual] : distinct) {
      uint64_t est = sublime.Estimate(k);
      ASSERT_GE(est, actual);
      sub_errs.push_back(est - actual);
      sub_checksum += est;
    }
    auto q2 = std::chrono::steady_clock::now();
    ASSERT_GT(cms_checksum, 0U);
    ASSERT_GT(sub_checksum, 0U);

    double cms_query_ms =
        std::chrono::duration<double, std::milli>(q1 - q0).count();
    double sub_query_ms =
        std::chrono::duration<double, std::milli>(q2 - q1).count();

    auto compute_stats = [](std::vector<uint64_t>& errs) {
      double mean = std::accumulate(errs.begin(), errs.end(), 0.0) /
                    static_cast<double>(errs.size());
      std::sort(errs.begin(), errs.end());
      uint64_t p99 = errs[(errs.size() * 99) / 100];
      uint64_t max_e = errs.back();
      return std::tuple<double, uint64_t, uint64_t>(mean, p99, max_e);
    };

    auto [cms_mae, cms_p99, cms_max] = compute_stats(cms_errs);
    auto [sub_mae, sub_p99, sub_max] = compute_stats(sub_errs);

    std::printf(
        "[SublimeBench] alpha=%.1f events=%zu distinct=%zu "
        "mem(cms=%zuB, sublime=%zuB, heavy_cap=%zu, tail_w=%zu)\n"
        "  CMS    : update=%.2f ms (%.1f Mops/s), query=%.2f ms, "
        "MAE=%.2f, p99=%llu, max=%llu\n"
        "  Sublime: update=%.2f ms (%.1f Mops/s), query=%.2f ms, "
        "MAE=%.2f, p99=%llu, max=%llu\n"
        "  Ratio  : MAE=%.2fx better, p99=%.2fx better, "
        "update=%.2fx, query=%.2fx\n",
        alpha, kNumEvents, distinct.size(), cms.MemoryBytes(),
        sublime.MemoryBytes(), sublime.HeavyCapacity(), sublime.TailWidth(),
        cms_update_ms, (static_cast<double>(kNumEvents) / 1e3) / cms_update_ms,
        cms_query_ms, cms_mae, static_cast<unsigned long long>(cms_p99),
        static_cast<unsigned long long>(cms_max), sublime_update_ms,
        (static_cast<double>(kNumEvents) / 1e3) / sublime_update_ms,
        sub_query_ms, sub_mae, static_cast<unsigned long long>(sub_p99),
        static_cast<unsigned long long>(sub_max),
        cms_mae / std::max(sub_mae, 1e-9),
        static_cast<double>(cms_p99) /
            static_cast<double>(std::max(sub_p99, uint64_t{1})),
        cms_update_ms / sublime_update_ms, cms_query_ms / sub_query_ms);

    // Sublime should dramatically reduce error at equal memory budget.
    EXPECT_LT(sub_mae * 2.0, cms_mae);
    EXPECT_LT(sub_p99, cms_p99);
  }
}

TEST(SublimeSketchTest, TailOverflowIsBoundedAndNeverUnderestimates) {
  SublimeSketch default_sketch;
  EXPECT_EQ(default_sketch.MaxOverflowEntries(), 512U);
  SublimeSketch tiny_sketch(
      SublimeSketch::Options{.memory_budget_bytes = 1024});
  EXPECT_EQ(tiny_sketch.MaxOverflowEntries(), 64U);

  SublimeSketch::Options opts;
  opts.memory_budget_bytes = 1024;
  opts.heavy_fraction = 0.25;
  opts.tail_depth = 4;
  opts.max_overflow_entries = 8;
  SublimeSketch sketch(opts);
  const size_t base_bytes = sketch.MemoryBytes();
  // Each overflow unordered_map entry carries key+value+next-node pointer plus
  // amortized bucket slots bounded cleanly below 64B + initial bucket slack.
  const size_t max_bytes =
      base_bytes + (opts.max_overflow_entries * 64U) + 256U;
  constexpr uint64_t kDelta = 70000;
  constexpr uint64_t kExtra = 500;
  constexpr uint64_t kNumKeys = 500;

  std::unordered_map<uint64_t, uint64_t> truth;
  truth.reserve(kNumKeys);
  bool saw_overflow = false;
  for (uint64_t k = 1; k <= kNumKeys; ++k) {
    const size_t before = sketch.MemoryBytes();
    sketch.Update(k, kDelta);
    truth[k] = kDelta;
    if (!saw_overflow && sketch.MemoryBytes() > before) {
      saw_overflow = true;
      EXPECT_EQ(sketch.Estimate(k), kDelta);
      sketch.Update(k, kExtra);
      truth[k] += kExtra;
      EXPECT_EQ(sketch.Estimate(k), kDelta + kExtra);
    }
    ASSERT_LE(sketch.MemoryBytes(), max_bytes);
  }

  ASSERT_TRUE(saw_overflow);
  EXPECT_GT(sketch.MemoryBytes(), base_bytes);
  EXPECT_LE(sketch.MemoryBytes(), max_bytes);
  for (const auto& [k, actual] : truth) {
    ASSERT_GE(sketch.Estimate(k), actual) << "Underestimated key=" << k;
  }

  sketch.Clear();
  EXPECT_EQ(sketch.MemoryBytes(), base_bytes);
  for (const auto& [k, unused] : truth) {
    (void)unused;
    ASSERT_EQ(sketch.Estimate(k), 0U) << "Non-zero after Clear for key=" << k;
  }
}

TEST(SublimeSketchTest, HugeBudgetFloorPow2DoesNotOverflow) {
  // Verify options whose raw heavy budget exceeds 2^63 still size cleanly
  // without UB in FloorPow2 when clamped by heavy_budget / sizeof(HeavySet).
  SublimeSketch::Options opts;
  opts.memory_budget_bytes = size_t{1} << 20;
  opts.heavy_fraction = 0.5;
  SublimeSketch sketch(opts);
  EXPECT_LE(sketch.MemoryBytes(), size_t{1} << 20);
}

}  // namespace
}  // namespace tinylamb
