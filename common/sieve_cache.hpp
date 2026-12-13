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

#ifndef TINYLAMB_COMMON_SIEVE_CACHE_HPP
#define TINYLAMB_COMMON_SIEVE_CACHE_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <utility>

namespace tinylamb {

// Turn-key SIEVE cache eviction queue and byte-bounded cache implementing
// Zhang et al., "SIEVE is Simpler than LRU: an Efficient Turn-Key Eviction
// Algorithm for Web Caches" (USENIX NSDI 2024).
//
// Design:
//   - Single FIFO queue per shard: front() is head (newest), back() is tail
//     (oldest). Value and `visited` bit are co-located in the queue node so
//     cache hits touch a single cache line with zero list splicing.
//   - Cache hit: only sets `visited = true` (skipped if already true).
//   - Cache eviction: `hand_` sweeps from tail toward head, clearing `visited`
//     on surviving hot items (lazy promotion — survivors keep their position)
//     and evicting the first unvisited item (quick demotion of one-hit scans).
//   - Optional power-of-two sharding (`kShards`) eliminates lock contention
//     under concurrent read/write workloads.
template <typename Key, typename Value, typename Hash = std::hash<Key>,
          typename KeyEqual = std::equal_to<Key>, size_t kShards = 1>
class SieveCache {
  static_assert(kShards >= 1 && (kShards & (kShards - 1)) == 0,
                "kShards must be a power of two");

 public:
  struct Stats {
    uint64_t hits{0};
    uint64_t misses{0};
    uint64_t evictions{0};
    size_t entries{0};
    size_t bytes{0};
  };

  explicit SieveCache(size_t capacity_bytes) noexcept {
    const size_t base = capacity_bytes / kShards;
    const size_t rem = capacity_bytes % kShards;
    for (size_t i = 0; i < kShards; ++i) {
      shards_[i].capacity_bytes = base + (i < rem ? 1 : 0);
      shards_[i].hand = shards_[i].queue.end();
    }
  }

  SieveCache(const SieveCache&) = delete;
  SieveCache& operator=(const SieveCache&) = delete;

  [[nodiscard]] std::optional<Value> Get(const Key& key) const {
    auto& s = ShardFor(key);
    std::scoped_lock lk(s.mu);
    auto it = s.map.find(key);
    if (it == s.map.end()) {
      ++s.misses;
      return std::nullopt;
    }
    Node& node = *it->second;
    if (!node.visited) {
      node.visited = true;
    }
    ++s.hits;
    return node.value;
  }

  // Inserts or updates `key` with weight `entry_bytes`. Evicts via SIEVE hand
  // sweep until `used_bytes + entry_bytes <= shard.capacity_bytes`.
  bool Put(const Key& key, Value value, size_t entry_bytes = 1) {
    auto& s = ShardFor(key);
    if (s.capacity_bytes == 0 || entry_bytes > s.capacity_bytes) {
      return false;
    }
    std::scoped_lock lk(s.mu);
    if (auto it = s.map.find(key); it != s.map.end()) {
      Node& node = *it->second;
      s.used_bytes -= node.bytes;
      node.value = std::move(value);
      node.bytes = entry_bytes;
      node.visited = true;
      s.used_bytes += entry_bytes;
      EvictUntilLocked(s, s.capacity_bytes);
      return true;
    }
    EvictUntilLocked(s, s.capacity_bytes - entry_bytes);
    s.queue.emplace_front(key, std::move(value), entry_bytes);
    auto qit = s.queue.begin();
    try {
      s.map.emplace(qit->key, qit);
    } catch (...) {
      s.queue.pop_front();
      throw;
    }
    s.used_bytes += entry_bytes;
    return true;
  }

  bool Erase(const Key& key) noexcept {
    auto& s = ShardFor(key);
    std::scoped_lock lk(s.mu);
    auto it = s.map.find(key);
    if (it == s.map.end()) {
      return false;
    }
    auto qit = it->second;
    if (s.hand == qit) {
      s.hand = (qit == s.queue.begin()) ? s.queue.end() : std::prev(qit);
    }
    s.used_bytes -= qit->bytes;
    s.map.erase(it);
    s.queue.erase(qit);
    return true;
  }

  void Clear() noexcept {
    for (auto& s : shards_) {
      std::scoped_lock lk(s.mu);
      s.map.clear();
      s.queue.clear();
      s.hand = s.queue.end();
      s.used_bytes = 0;
    }
  }

  [[nodiscard]] size_t Size() const noexcept {
    size_t total = 0;
    for (const auto& s : shards_) {
      std::scoped_lock lk(s.mu);
      total += s.map.size();
    }
    return total;
  }

  [[nodiscard]] size_t UsedBytes() const noexcept {
    size_t total = 0;
    for (const auto& s : shards_) {
      std::scoped_lock lk(s.mu);
      total += s.used_bytes;
    }
    return total;
  }

  [[nodiscard]] Stats GetStats() const noexcept {
    Stats out;
    for (const auto& s : shards_) {
      std::scoped_lock lk(s.mu);
      out.hits += s.hits;
      out.misses += s.misses;
      out.evictions += s.evictions;
      out.entries += s.map.size();
      out.bytes += s.used_bytes;
    }
    return out;
  }

 private:
  struct Node {
    Node(Key k, Value v, size_t b)
        : key(std::move(k)), value(std::move(v)), bytes(b) {}
    Key key;
    Value value;
    size_t bytes{0};
    bool visited{false};
  };

  struct alignas(64) Shard {
    size_t capacity_bytes{0};
    mutable std::mutex mu;
    std::list<Node> queue;
    typename std::list<Node>::iterator hand;
    std::unordered_map<Key, typename std::list<Node>::iterator, Hash, KeyEqual>
        map;
    size_t used_bytes{0};
    mutable uint64_t hits{0};
    mutable uint64_t misses{0};
    uint64_t evictions{0};
  };

  Shard& ShardFor(const Key& key) const noexcept {
    if constexpr (kShards == 1) {
      return shards_[0];
    } else {
      const size_t h = hasher_(key);
      const size_t mixed = (h ^ (h >> 16)) * 0x9E3779B97F4A7C15ULL;
      return shards_[(mixed >> 32) & (kShards - 1)];
    }
  }

  static void EvictUntilLocked(Shard& s, size_t target_bytes) noexcept {
    while (s.used_bytes > target_bytes && !s.queue.empty()) {
      auto o = (s.hand == s.queue.end()) ? std::prev(s.queue.end()) : s.hand;
      while (o->visited) {
        o->visited = false;
        o = (o == s.queue.begin()) ? std::prev(s.queue.end()) : std::prev(o);
      }
      s.hand = (o == s.queue.begin()) ? s.queue.end() : std::prev(o);
      s.used_bytes -= o->bytes;
      s.map.erase(o->key);
      s.queue.erase(o);
      ++s.evictions;
    }
  }

  Hash hasher_{};
  mutable std::array<Shard, kShards> shards_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_SIEVE_CACHE_HPP
