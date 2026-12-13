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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

#include "common/container_util.hpp"

namespace tinylamb {

namespace {

size_t NextPow2(size_t v) noexcept {
  size_t p = 16;
  while (p < v) {
    p <<= 1;
  }
  return p;
}

}  // namespace

void LinearChainedHashTable::Build(const uint64_t* keys,
                                   const int64_t* payloads, size_t num_rows) {
  distinct_keys_ = 0;
  payloads_.assign(payloads, payloads + num_rows);
  next_.assign(num_rows, kInvalidIdx);
  if (num_rows == 0) {
    buckets_.clear();
    mask_ = 0;
    return;
  }

  // Start with a directory sized for up to 50% load if all keys were unique,
  // capped initially if desired, or rehashed dynamically if needed.
  // Sizing to NextPow2(num_rows * 2) guarantees <= 50% load factor with zero
  // rehashing, keeping linear-probing displacement tiny.
  const size_t cap = NextPow2(num_rows * 2);
  buckets_.assign(cap, Bucket{});
  mask_ = cap - 1;

  for (size_t i = 0; i < num_rows; ++i) {
    const uint64_t k = keys[i];
    size_t slot = static_cast<size_t>(Mix64(k)) & mask_;
    while (true) {
      Bucket& b = buckets_[slot];
      if (b.head == kInvalidIdx) {
        b.key = k;
        b.head = static_cast<uint32_t>(i);
        b.chain_len = 1;
        ++distinct_keys_;
        break;
      }
      if (b.key == k) {
        next_[i] = b.head;
        b.head = static_cast<uint32_t>(i);
        ++b.chain_len;
        break;
      }
      slot = (slot + 1) & mask_;
    }
  }
}

bool LinearChainedHashTable::ShouldFactorize(
    double min_avg_chain) const noexcept {
  return AvgChainLength() >= min_avg_chain;
}

uint32_t LinearChainedHashTable::FindBucket(uint64_t key) const noexcept {
  if (buckets_.empty()) {
    return kInvalidIdx;
  }
  size_t slot = static_cast<size_t>(Mix64(key)) & mask_;
  while (true) {
    const Bucket& b = buckets_[slot];
    if (b.head == kInvalidIdx) {
      return kInvalidIdx;
    }
    if (b.key == key) {
      return static_cast<uint32_t>(slot);
    }
    slot = (slot + 1) & mask_;
  }
}

uint32_t LinearChainedHashTable::ChainLength(uint64_t key) const noexcept {
  const uint32_t b = FindBucket(key);
  return b == kInvalidIdx ? 0U : buckets_[b].chain_len;
}

bool LinearChainedHashTable::ProbeFactorizedAgg(
    uint64_t key, ChainAggregate* out) const noexcept {
  const uint32_t idx = FindBucket(key);
  if (idx == kInvalidIdx) {
    return false;
  }
  const Bucket& b = buckets_[idx];
  if (!b.agg_cached) {
    int64_t sum = 0;
    int64_t mn = std::numeric_limits<int64_t>::max();
    int64_t mx = std::numeric_limits<int64_t>::min();
    uint32_t cur = b.head;
    while (cur != kInvalidIdx) {
      const int64_t v = payloads_[cur];
      sum += v;
      mn = std::min(mn, v);
      mx = std::max(mx, v);
      cur = next_[cur];
    }
    b.cached_agg = ChainAggregate{
        .count = b.chain_len, .sum = sum, .min_val = mn, .max_val = mx};
    b.agg_cached = true;
  }
  *out = b.cached_agg;
  return true;
}

void LinearChainedHashTable::CollectChainPayloads(
    uint64_t key, std::vector<int64_t>* out) const {
  const uint32_t idx = FindBucket(key);
  if (idx == kInvalidIdx) {
    return;
  }
  const Bucket& b = buckets_[idx];
  ::tinylamb::ReserveGeometric(*out, b.chain_len);
  uint32_t cur = b.head;
  while (cur != kInvalidIdx) {
    out->push_back(payloads_[cur]);
    cur = next_[cur];
  }
}

uint64_t LinearChainedHashTable::CountChainIntersection(
    uint64_t key_a, const LinearChainedHashTable& other, uint64_t key_b) const {
  const uint32_t ba = FindBucket(key_a);
  if (ba == kInvalidIdx) {
    return 0;
  }
  const uint32_t bb = other.FindBucket(key_b);
  if (bb == kInvalidIdx) {
    return 0;
  }
  // Iterate the shorter chain as the probe side and sort-merge or small-set
  // intersect with the longer chain.
  std::vector<int64_t> a_vals;
  std::vector<int64_t> b_vals;
  CollectChainPayloads(key_a, &a_vals);
  other.CollectChainPayloads(key_b, &b_vals);
  std::sort(a_vals.begin(), a_vals.end());
  std::sort(b_vals.begin(), b_vals.end());

  uint64_t matches = 0;
  size_t i = 0;
  size_t j = 0;
  while (i < a_vals.size() && j < b_vals.size()) {
    if (a_vals[i] < b_vals[j]) {
      ++i;
    } else if (b_vals[j] < a_vals[i]) {
      ++j;
    } else {
      const int64_t val = a_vals[i];
      uint64_t ca = 0;
      while (i < a_vals.size() && a_vals[i] == val) {
        ++ca;
        ++i;
      }
      uint64_t cb = 0;
      while (j < b_vals.size() && b_vals[j] == val) {
        ++cb;
        ++j;
      }
      matches += ca * cb;
    }
  }
  return matches;
}

}  // namespace tinylamb
