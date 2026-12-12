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

#include "executor/detail/linear_chained_hash_table.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <random>
#include <unordered_map>
#include <vector>

namespace tinylamb {
namespace {

// Classic chained hash table (bucket chains mix colliding distinct keys,
// requiring key equality check on every node, and flat probe emits every pair).
class FlatChainedHashTable {
 public:
  static constexpr uint32_t kInvalid = std::numeric_limits<uint32_t>::max();

  void Build(const uint64_t* keys, const int64_t* payloads, size_t n) {
    keys_.assign(keys, keys + n);
    payloads_.assign(payloads, payloads + n);
    next_.assign(n, kInvalid);
    size_t cap = 16;
    while (cap < n * 2) {
      cap <<= 1;
    }
    heads_.assign(cap, kInvalid);
    mask_ = cap - 1;
    for (size_t i = 0; i < n; ++i) {
      const size_t b = static_cast<size_t>(Mix64(keys[i])) & mask_;
      next_[i] = heads_[b];
      heads_[b] = static_cast<uint32_t>(i);
    }
  }

  template <typename Fn>
  void ForEachMatch(uint64_t key, Fn&& fn) const {
    const size_t b = static_cast<size_t>(Mix64(key)) & mask_;
    uint32_t cur = heads_[b];
    while (cur != kInvalid) {
      if (keys_[cur] == key) {
        fn(payloads_[cur]);
      }
      cur = next_[cur];
    }
  }

 private:
  static inline uint64_t Mix64(uint64_t x) noexcept {
    x ^= 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
  }

  size_t mask_{0};
  std::vector<uint32_t> heads_;
  std::vector<uint64_t> keys_;
  std::vector<int64_t> payloads_;
  std::vector<uint32_t> next_;
};

struct GroupAgg {
  uint64_t count{0};
  int64_t sum{0};
  int64_t min_val{std::numeric_limits<int64_t>::max()};
  int64_t max_val{std::numeric_limits<int64_t>::min()};
};

TEST(LinearChainedHashTableTest, ParityAndAdaptiveDecision) {
  std::mt19937_64 rng(42);
  constexpr size_t kBuild = 10000;
  constexpr size_t kDistinct = 200;
  constexpr size_t kProbe = 10000;

  std::vector<uint64_t> b_keys(kBuild);
  std::vector<int64_t> b_vals(kBuild);
  for (size_t i = 0; i < kBuild; ++i) {
    b_keys[i] = (rng() % kDistinct) * 17ULL;
    b_vals[i] = static_cast<int64_t>(rng() % 2001) - 1000;
  }

  std::vector<uint64_t> p_keys(kProbe);
  for (size_t i = 0; i < kProbe; ++i) {
    p_keys[i] = (rng() % (kDistinct + 20)) * 17ULL;
  }

  FlatChainedHashTable flat;
  flat.Build(b_keys.data(), b_vals.data(), kBuild);

  LinearChainedHashTable lcht;
  lcht.Build(b_keys.data(), b_vals.data(), kBuild);
  EXPECT_EQ(lcht.NumRows(), kBuild);
  EXPECT_TRUE(lcht.ShouldFactorize());

  std::unordered_map<uint64_t, GroupAgg> flat_res;
  for (uint64_t k : p_keys) {
    flat.ForEachMatch(k, [&](int64_t v) {
      auto& g = flat_res[k];
      g.count += 1;
      g.sum += v;
      g.min_val = std::min(g.min_val, v);
      g.max_val = std::max(g.max_val, v);
    });
  }

  std::unordered_map<uint64_t, GroupAgg> fact_res;
  for (uint64_t k : p_keys) {
    LinearChainedHashTable::ChainAggregate ca;
    if (lcht.ProbeFactorizedAgg(k, &ca)) {
      auto& g = fact_res[k];
      g.count += ca.count;
      g.sum += ca.sum;
      g.min_val = std::min(g.min_val, ca.min_val);
      g.max_val = std::max(g.max_val, ca.max_val);
    }
  }

  ASSERT_EQ(flat_res.size(), fact_res.size());
  for (const auto& [k, fg] : flat_res) {
    const auto it = fact_res.find(k);
    ASSERT_NE(it, fact_res.end());
    EXPECT_EQ(it->second.count, fg.count);
    EXPECT_EQ(it->second.sum, fg.sum);
    EXPECT_EQ(it->second.min_val, fg.min_val);
    EXPECT_EQ(it->second.max_val, fg.max_val);
  }
}

TEST(LinearChainedHashTableTest, MicrobenchmarkFactorizedJoinAggregation) {
  // Mirrors CIDR'25 DuckDB setup: 500k build rows, 10k distinct keys
  // (avg chain length = 50), 500k probe rows -> GROUP BY join key with
  // COUNT / SUM / MIN / MAX.
  constexpr size_t kBuild = 500000;
  constexpr size_t kDistinct = 10000;
  constexpr size_t kProbe = 500000;

  std::mt19937_64 rng(20250119ULL);
  std::vector<uint64_t> b_keys(kBuild);
  std::vector<int64_t> b_vals(kBuild);
  for (size_t i = 0; i < kBuild; ++i) {
    b_keys[i] = rng() % kDistinct;
    b_vals[i] = static_cast<int64_t>(rng() % 10000);
  }
  std::vector<uint64_t> p_keys(kProbe);
  for (size_t i = 0; i < kProbe; ++i) {
    p_keys[i] = rng() % kDistinct;
  }

  // Baseline: Flat chained hash join expanding all ~25M pairs into GROUP BY.
  auto t0 = std::chrono::steady_clock::now();
  FlatChainedHashTable flat;
  flat.Build(b_keys.data(), b_vals.data(), kBuild);
  std::vector<GroupAgg> flat_groups(kDistinct);
  for (uint64_t k : p_keys) {
    auto& g = flat_groups[k];
    flat.ForEachMatch(k, [&](int64_t v) {
      g.count += 1;
      g.sum += v;
      g.min_val = std::min(g.min_val, v);
      g.max_val = std::max(g.max_val, v);
    });
  }
  auto t1 = std::chrono::steady_clock::now();

  // Candidate: Linear-Chained Hash Table with adaptive cached factorization.
  LinearChainedHashTable lcht;
  lcht.Build(b_keys.data(), b_vals.data(), kBuild);
  ASSERT_TRUE(lcht.ShouldFactorize());
  std::vector<GroupAgg> fact_groups(kDistinct);
  for (uint64_t k : p_keys) {
    LinearChainedHashTable::ChainAggregate ca;
    if (lcht.ProbeFactorizedAgg(k, &ca)) {
      auto& g = fact_groups[k];
      g.count += ca.count;
      g.sum += ca.sum;
      g.min_val = std::min(g.min_val, ca.min_val);
      g.max_val = std::max(g.max_val, ca.max_val);
    }
  }
  auto t2 = std::chrono::steady_clock::now();

  for (size_t k = 0; k < kDistinct; ++k) {
    ASSERT_EQ(fact_groups[k].count, flat_groups[k].count);
    ASSERT_EQ(fact_groups[k].sum, flat_groups[k].sum);
    ASSERT_EQ(fact_groups[k].min_val, flat_groups[k].min_val);
    ASSERT_EQ(fact_groups[k].max_val, flat_groups[k].max_val);
  }

  const double flat_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double fact_ms =
      std::chrono::duration<double, std::milli>(t2 - t1).count();
  std::printf(
      "[LinearChainedBench] n:m join+agg (build=%zu, distinct=%zu, probe=%zu, "
      "avg_chain=%.1f): flat=%.2f ms -> factorized=%.2f ms (%.2fx)\n",
      kBuild, kDistinct, kProbe, lcht.AvgChainLength(), flat_ms, fact_ms,
      flat_ms / fact_ms);

  EXPECT_LT(fact_ms * 3.0, flat_ms);
}

TEST(LinearChainedHashTableTest, CyclicTriangleIntersectionParity) {
  // Sparse graph with 400 nodes, ~4,000 directed edges. Count triangles
  // (a->b, b->c, a->c) by intersecting chain(a) and chain(b) via LCHT.
  constexpr uint64_t kNodes = 400;
  std::mt19937_64 rng(777);
  std::vector<uint64_t> src;
  std::vector<int64_t> dst;
  for (uint64_t u = 0; u < kNodes; ++u) {
    for (int e = 0; e < 10; ++e) {
      src.push_back(u);
      dst.push_back(static_cast<int64_t>(rng() % kNodes));
    }
  }

  LinearChainedHashTable adj;
  adj.Build(src.data(), dst.data(), src.size());

  // Baseline: flat expansion of (a->b) then check (b->c) against (a->c).
  FlatChainedHashTable flat;
  flat.Build(src.data(), dst.data(), src.size());

  uint64_t flat_triangles = 0;
  for (size_t i = 0; i < src.size(); ++i) {
    const uint64_t a = src[i];
    const uint64_t b = static_cast<uint64_t>(dst[i]);
    flat.ForEachMatch(b, [&](int64_t c1) {
      flat.ForEachMatch(a, [&](int64_t c2) {
        if (c1 == c2) {
          ++flat_triangles;
        }
      });
    });
  }

  uint64_t lcht_triangles = 0;
  for (size_t i = 0; i < src.size(); ++i) {
    const uint64_t a = src[i];
    const uint64_t b = static_cast<uint64_t>(dst[i]);
    lcht_triangles += adj.CountChainIntersection(a, adj, b);
  }

  EXPECT_EQ(lcht_triangles, flat_triangles);
  EXPECT_GT(lcht_triangles, 0U);
}

}  // namespace
}  // namespace tinylamb
