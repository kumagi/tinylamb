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

#ifndef TINYLAMB_EXECUTOR_DETAIL_LINEAR_CHAINED_HASH_TABLE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_LINEAR_CHAINED_HASH_TABLE_HPP

#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

namespace tinylamb {

// Adaptive Factorization Using Linear-Chained Hash Tables
// (Groß, ten Wolde, Boncz — CIDR 2025 / DuckDB・CWI).
//
// Combines linear probing for distinct-key hash collisions with collision-free
// linked chains strictly for duplicate keys:
// - Every chain contains tuples sharing the EXACT same join key, eliminating
//   per-tuple key comparisons during probe traversal.
// - Factorized aggregation computes per-chain aggregates (count, sum, min, max)
//   lazily on first probe and caches them inside the directory bucket, avoiding
//   O(n*m) intermediate join expansion on many-to-many joins.
// - Runtime build-side statistics (avg chain length = rows / distinct_keys)
//   decide adaptively whether to enable factorized execution without relying
//   on potentially stale optimizer cardinality estimates.
class LinearChainedHashTable {
 public:
  static constexpr uint32_t kInvalidIdx = std::numeric_limits<uint32_t>::max();

  struct ChainAggregate {
    uint64_t count{0};
    int64_t sum{0};
    int64_t min_val{std::numeric_limits<int64_t>::max()};
    int64_t max_val{std::numeric_limits<int64_t>::min()};
  };

  LinearChainedHashTable() = default;

  // Builds the Linear-Chained Hash Table from parallel key and payload arrays.
  void Build(const uint64_t* keys, const int64_t* payloads, size_t num_rows);

  // Runtime adaptive heuristic: returns true when duplicate multiplicity is
  // high enough for factorized aggregation to outperform flat expansion.
  [[nodiscard]] bool ShouldFactorize(double min_avg_chain = 2.0) const noexcept;

  [[nodiscard]] size_t NumRows() const noexcept { return payloads_.size(); }
  [[nodiscard]] size_t DistinctKeys() const noexcept { return distinct_keys_; }
  [[nodiscard]] double AvgChainLength() const noexcept {
    return distinct_keys_ == 0
               ? 0.0
               : static_cast<double>(payloads_.size()) /
                     static_cast<double>(distinct_keys_);
  }

  // Looks up the directory slot for `key`, or returns kInvalidIdx if absent.
  [[nodiscard]] uint32_t FindBucket(uint64_t key) const noexcept;

  // Returns the collision-free chain length for `key` (0 if absent).
  [[nodiscard]] uint32_t ChainLength(uint64_t key) const noexcept;

  // Flat probe: invokes `fn(int64_t payload)` for every build tuple matching
  // `key` without re-checking key equality per tuple.
  template <typename Fn>
  void ForEachMatch(uint64_t key, Fn&& fn) const {
    const uint32_t b = FindBucket(key);
    if (b == kInvalidIdx) {
      return;
    }
    uint32_t cur = buckets_[b].head;
    while (cur != kInvalidIdx) {
      fn(payloads_[cur]);
      cur = next_[cur];
    }
  }

  // Factorized aggregation probe with lazy per-chain caching:
  // On first probe of `key`, traverses its collision-free chain once to
  // compute (count, sum, min, max) and caches the result in the bucket.
  // Subsequent probes return the cached aggregate in O(1).
  // Returns true if `key` exists and populates `*out`.
  bool ProbeFactorizedAgg(uint64_t key, ChainAggregate* out) const noexcept;

  // Collects all payload values in `key`'s chain into `out` (appends).
  void CollectChainPayloads(uint64_t key, std::vector<int64_t>* out) const;

  // Worst-Case Optimal cyclic join primitive: counts the number of payload
  // values present in BOTH `this[key_a]` and `other[key_b]` by intersecting
  // their collision-free chains directly without flat intermediate expansion.
  [[nodiscard]] uint64_t CountChainIntersection(
      uint64_t key_a, const LinearChainedHashTable& other,
      uint64_t key_b) const;

 private:
  struct Bucket {
    uint64_t key{0};
    uint32_t head{kInvalidIdx};
    uint32_t chain_len{0};
    mutable bool agg_cached{false};
    mutable ChainAggregate cached_agg{};
  };

  static inline uint64_t Mix64(uint64_t x) noexcept {
    x ^= 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
  }

  size_t mask_{0};
  size_t distinct_keys_{0};
  std::vector<Bucket> buckets_;
  std::vector<int64_t> payloads_;
  std::vector<uint32_t> next_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_LINEAR_CHAINED_HASH_TABLE_HPP
