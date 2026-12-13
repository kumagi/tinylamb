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

#include "common/sieve_cache.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <list>
#include <mutex>
#include <random>
#include <thread>
#include <unordered_map>
#include <vector>

#include "page/page_lsm_store.hpp"

namespace tinylamb {
namespace {

// Classic mutex + std::list::splice LRU baseline for head-to-head comparison.
class BaselineLruCache {
 public:
  explicit BaselineLruCache(size_t capacity) : capacity_(capacity) {}

  std::optional<uint64_t> Get(uint64_t key) {
    std::scoped_lock lk(mu_);
    auto it = map_.find(key);
    if (it == map_.end()) {
      ++misses_;
      return std::nullopt;
    }
    lru_.splice(lru_.begin(), lru_, it->second.second);
    ++hits_;
    return it->second.first;
  }

  void Put(uint64_t key, uint64_t val) {
    std::scoped_lock lk(mu_);
    if (auto it = map_.find(key); it != map_.end()) {
      it->second.first = val;
      lru_.splice(lru_.begin(), lru_, it->second.second);
      return;
    }
    while (map_.size() >= capacity_ && !lru_.empty()) {
      uint64_t victim = lru_.back();
      lru_.pop_back();
      map_.erase(victim);
    }
    lru_.push_front(key);
    map_.emplace(key, std::make_pair(val, lru_.begin()));
  }

  uint64_t Hits() const { return hits_; }
  uint64_t Misses() const { return misses_; }

 private:
  size_t capacity_;
  std::mutex mu_;
  std::list<uint64_t> lru_;
  std::unordered_map<uint64_t,
                     std::pair<uint64_t, std::list<uint64_t>::iterator>>
      map_;
  uint64_t hits_{0};
  uint64_t misses_{0};
};

TEST(SieveCacheTest, ExactEvictionOrderAndHandWraparound) {
  // Paper example (NSDI'24 Fig. 1): capacity 4.
  SieveCache<int, int> cache(4);
  ASSERT_TRUE(cache.Put(1, 10));
  ASSERT_TRUE(cache.Put(2, 20));
  ASSERT_TRUE(cache.Put(3, 30));
  ASSERT_TRUE(cache.Put(4, 40));

  // Touch oldest items 1 and 2 so they survive the first hand sweep.
  EXPECT_EQ(cache.Get(1), 10);
  EXPECT_EQ(cache.Get(2), 20);

  // Inserting 5 sweeps from tail: 1 (visited->0), 2 (visited->0), 3 (evicted!).
  ASSERT_TRUE(cache.Put(5, 50));
  EXPECT_EQ(cache.Get(3), std::nullopt);
  EXPECT_EQ(cache.Get(1), 10);
  EXPECT_EQ(cache.Get(2), 20);
  EXPECT_EQ(cache.Get(4), 40);
  EXPECT_EQ(cache.Get(5), 50);

  // Erase item at/near hand and verify no dangling iterator or corruption.
  EXPECT_TRUE(cache.Erase(4));
  EXPECT_EQ(cache.Size(), 3U);
  ASSERT_TRUE(cache.Put(6, 60));
  ASSERT_TRUE(cache.Put(7, 70));
  EXPECT_EQ(cache.Size(), 4U);
}

TEST(SieveCacheTest, QuickDemotionScanResistanceVsLru) {
  // OLAP mixed workload: hot Zipfian working set (256 blocks) + periodic
  // sequential table scans (1024 one-hit blocks) in a 512-entry cache.
  constexpr size_t kCacheCap = 512;
  constexpr size_t kHotKeys = 256;
  constexpr size_t kScanLen = 600;
  constexpr size_t kRounds = 20;

  SieveCache<uint64_t, uint64_t> sieve(kCacheCap);
  BaselineLruCache lru(kCacheCap);

  std::mt19937_64 rng(42);
  std::uniform_int_distribution<uint64_t> hot_dist(0, kHotKeys - 1);

  uint64_t scan_cursor = 10000;
  for (size_t r = 0; r < kRounds; ++r) {
    // 1. Hot point lookups
    for (size_t i = 0; i < 1500; ++i) {
      const uint64_t k = hot_dist(rng);
      if (!sieve.Get(k).has_value()) {
        sieve.Put(k, k);
      }
      if (!lru.Get(k).has_value()) {
        lru.Put(k, k);
      }
    }
    // 2. One-hit sequential scan that exceeds cache capacity (scan pollution)
    for (size_t i = 0; i < kScanLen; ++i) {
      const uint64_t k = scan_cursor++;
      if (!sieve.Get(k).has_value()) {
        sieve.Put(k, k);
      }
      if (!lru.Get(k).has_value()) {
        lru.Put(k, k);
      }
    }
  }

  const auto st = sieve.GetStats();
  const double sieve_hit_rate =
      static_cast<double>(st.hits) / static_cast<double>(st.hits + st.misses);
  const double lru_hit_rate =
      static_cast<double>(lru.Hits()) /
      static_cast<double>(lru.Hits() + lru.Misses());

  std::fprintf(stderr,
               "[SIEVE Scan-Resistance] SIEVE hit_rate=%.2f%% (%llu/%llu) vs "
               "LRU hit_rate=%.2f%% (%llu/%llu)\n",
               sieve_hit_rate * 100.0,
               static_cast<unsigned long long>(st.hits),
               static_cast<unsigned long long>(st.hits + st.misses),
               lru_hit_rate * 100.0,
               static_cast<unsigned long long>(lru.Hits()),
               static_cast<unsigned long long>(lru.Hits() + lru.Misses()));

  // SIEVE's quick demotion protects hot blocks from one-hit scan eviction!
  EXPECT_GT(sieve_hit_rate, lru_hit_rate + 0.05);
}

TEST(SieveCacheTest, HitThroughputBenchmarkVsLru) {
  constexpr size_t kKeys = 16384;
  constexpr size_t kLookups = 1000000;

  // 1. Single-threaded hit throughput: SIEVE (no list splice) vs LRU (splice).
  SieveCache<uint64_t, uint64_t> sieve(kKeys);
  BaselineLruCache lru(kKeys);
  for (uint64_t k = 0; k < kKeys; ++k) {
    ASSERT_TRUE(sieve.Put(k, k * 7));
    lru.Put(k, k * 7);
  }

  auto run_st = [&](auto&& fn) -> double {
    uint64_t sum = 0;
    uint64_t x = 0x9e3779b97f4a7c15ULL;
    const auto t0 = std::chrono::steady_clock::now();
    for (size_t i = 0; i < kLookups; ++i) {
      x ^= x >> 12;
      x ^= x << 25;
      x ^= x >> 27;
      const uint64_t key = (x * 0x2545F4914F6CDD1DULL) & (kKeys - 1);
      sum += fn(key);
    }
    const auto t1 = std::chrono::steady_clock::now();
    EXPECT_GT(sum, 0U);
    return std::chrono::duration<double, std::milli>(t1 - t0).count();
  };

  const double lru_st_ms =
      run_st([&](uint64_t k) { return lru.Get(k).value_or(0); });
  const double sieve_st_ms =
      run_st([&](uint64_t k) { return sieve.Get(k).value_or(0); });
  const double st_speedup = lru_st_ms / std::max(sieve_st_ms, 1e-6);

  // 2. 4-thread concurrent hit throughput: 16-shard SIEVE vs single-lock LRU.
  constexpr size_t kThreads = 4;
  constexpr size_t kLookupsPerThread = 250000;
  SieveCache<uint64_t, uint64_t, std::hash<uint64_t>, std::equal_to<uint64_t>,
             16>
      sharded_sieve(kKeys * 2);
  for (uint64_t k = 0; k < kKeys; ++k) {
    ASSERT_TRUE(sharded_sieve.Put(k, k * 7));
  }

  auto run_mt = [&](auto&& fn) -> double {
    std::atomic<uint64_t> sink{0};
    const auto t0 = std::chrono::steady_clock::now();
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (size_t t = 0; t < kThreads; ++t) {
      threads.emplace_back([&, t]() {
        uint64_t local_sum = 0;
        uint64_t x = 0x9e3779b97f4a7c15ULL + t * 1337ULL;
        for (size_t i = 0; i < kLookupsPerThread; ++i) {
          x ^= x >> 12;
          x ^= x << 25;
          x ^= x >> 27;
          const uint64_t key = (x * 0x2545F4914F6CDD1DULL) & (kKeys - 1);
          local_sum += fn(key);
        }
        sink.fetch_add(local_sum, std::memory_order_relaxed);
      });
    }
    for (auto& th : threads) {
      th.join();
    }
    const auto t1 = std::chrono::steady_clock::now();
    EXPECT_GT(sink.load(), 0U);
    return std::chrono::duration<double, std::milli>(t1 - t0).count();
  };

  const double lru_mt_ms =
      run_mt([&](uint64_t k) { return lru.Get(k).value_or(0); });
  const double sieve_mt_ms =
      run_mt([&](uint64_t k) { return sharded_sieve.Get(k).value_or(0); });
  const double mt_speedup = lru_mt_ms / std::max(sieve_mt_ms, 1e-6);

  std::fprintf(stderr,
               "[SIEVE ST Hit Bench] LRU=%.2f ms, SIEVE=%.2f ms, speedup=%.2fx\n"
               "[SIEVE 4T Concurrent Hit Bench] LRU=%.2f ms, "
               "Sharded-SIEVE(16)=%.2f ms, speedup=%.2fx\n",
               lru_st_ms, sieve_st_ms, st_speedup, lru_mt_ms, sieve_mt_ms,
               mt_speedup);

  EXPECT_GT(st_speedup, 1.05);
  EXPECT_GT(mt_speedup, 2.0);
}

TEST(SieveCacheTest, LsmBlockCacheSieveToggleAndActivation) {
  EXPECT_TRUE(LsmBlockCache::SieveEnabled());
  LsmBlockCache::ResetSieveStats();
  EXPECT_EQ(LsmBlockCache::SieveHits(), 0U);
  EXPECT_EQ(LsmBlockCache::SieveEvictions(), 0U);
}

}  // namespace
}  // namespace tinylamb
