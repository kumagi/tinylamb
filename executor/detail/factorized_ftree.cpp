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

#include "executor/detail/factorized_ftree.hpp"

#include <algorithm>
#include <new>

namespace tinylamb {

bool FactorizedBranchIndex::TryBuild(const uint64_t* keys, const int64_t* vals,
                                     size_t n) {
  slices_.Clear();
  packed_vals_.clear();
  charge_.ReleaseAll();
  if (n == 0) {
    return true;
  }
  const size_t val_bytes = n * sizeof(int64_t);
  if (!charge_.TryAdd(val_bytes)) {
    return false;
  }
  packed_vals_.resize(n);

  // Pass 1: count rows per distinct join key (charged in slices_).
  for (size_t i = 0; i < n; ++i) {
    bool inserted = false;
    FactorizedSliceSummary* s = slices_.TryEmplaceCharged(
        static_cast<int64_t>(keys[i]), charge_, &inserted);
    if (s == nullptr) {
      slices_.Clear();
      packed_vals_.clear();
      charge_.ReleaseAll();
      return false;
    }
    if (inserted) {
      *s = FactorizedSliceSummary{};
    }
    ++s->count;
  }

  // Pass 2: compute prefix-sum slice offsets.
  uint32_t cursor = 0;
  slices_.ForEach([&](int64_t, FactorizedSliceSummary& s) {
    s.offset = cursor;
    cursor += s.count;
    s.count = 0;  // reuse as write cursor
  });

  // Pass 3: scatter values into contiguous per-key slices and precompute
  // immutable (sum, min_val, max_val) summaries so concurrent reads are
  // race-free.
  for (size_t i = 0; i < n; ++i) {
    FactorizedSliceSummary* s =
        slices_.FindMutable(static_cast<int64_t>(keys[i]));
    const int64_t v = vals[i];
    packed_vals_[s->offset + s->count] = v;
    ++s->count;
    s->sum += v;
    s->min_val = std::min(v, s->min_val);
    s->max_val = std::max(v, s->max_val);
  }
  return true;
}

void FactorizedBranchIndex::Build(const uint64_t* keys, const int64_t* vals,
                                  size_t n) {
  if (!TryBuild(keys, vals, n)) {
    throw std::bad_alloc();
  }
}

const FactorizedSliceSummary* FactorizedBranchIndex::FindSlice(
    uint64_t key) const noexcept {
  return slices_.Find(static_cast<int64_t>(key));
}

bool FactorizedThreeWayTree::TryBuild(
    const uint64_t* a_keys, const int64_t* a_vals, size_t a_n,
    const uint64_t* b_k1, const uint64_t* b_k2, const int64_t* b_vals,
    size_t b_n, const uint64_t* c_keys, const int64_t* c_vals, size_t c_n) {
  product_nodes_.clear();
  product_charge_.ReleaseAll();
  if (!branch_a_.TryBuild(a_keys, a_vals, a_n) ||
      !branch_c_.TryBuild(c_keys, c_vals, c_n)) {
    return false;
  }
  if (b_n == 0) {
    return true;
  }
  const size_t node_bytes = b_n * sizeof(ProductNode);
  if (!product_charge_.TryAdd(node_bytes)) {
    branch_a_ = FactorizedBranchIndex{};
    branch_c_ = FactorizedBranchIndex{};
    return false;
  }
  product_nodes_.reserve(b_n);

  for (size_t i = 0; i < b_n; ++i) {
    const FactorizedSliceSummary* sa = branch_a_.FindSlice(b_k1[i]);
    if (sa == nullptr) {
      continue;
    }
    const FactorizedSliceSummary* sc = branch_c_.FindSlice(b_k2[i]);
    if (sc == nullptr) {
      continue;
    }
    product_nodes_.push_back(
        ProductNode{.b_val = b_vals[i], .a_slice = sa, .c_slice = sc});
  }
  return true;
}

void FactorizedThreeWayTree::Build(const uint64_t* a_keys,
                                   const int64_t* a_vals, size_t a_n,
                                   const uint64_t* b_k1, const uint64_t* b_k2,
                                   const int64_t* b_vals, size_t b_n,
                                   const uint64_t* c_keys,
                                   const int64_t* c_vals, size_t c_n) {
  if (!TryBuild(a_keys, a_vals, a_n, b_k1, b_k2, b_vals, b_n, c_keys, c_vals,
                c_n)) {
    throw std::bad_alloc();
  }
}

FactorizedThreeWayAggResult FactorizedThreeWayTree::Aggregate() const noexcept {
  FactorizedThreeWayAggResult res;
  for (const ProductNode& node : product_nodes_) {
    const uint64_t na = node.a_slice->count;
    const uint64_t nc = node.c_slice->count;
    const uint64_t pairs = na * nc;

    res.count += pairs;
    res.sum_a += node.a_slice->sum * static_cast<int64_t>(nc);
    res.sum_b += node.b_val * static_cast<int64_t>(pairs);
    res.sum_c += node.c_slice->sum * static_cast<int64_t>(na);
    // Distributivity over Cartesian product:
    //   sum_{(a, c) in A x C} (a * c) = (sum_a) * (sum_c)
    res.sum_a_mul_c += node.a_slice->sum * node.c_slice->sum;
    res.min_a_plus_c = std::min(res.min_a_plus_c,
                                node.a_slice->min_val + node.c_slice->min_val);
    res.max_a_plus_c = std::max(res.max_a_plus_c,
                                node.a_slice->max_val + node.c_slice->max_val);
  }
  return res;
}

uint64_t FactorizedThreeWayTree::RepresentedFlatTuples() const noexcept {
  uint64_t total = 0;
  for (const ProductNode& node : product_nodes_) {
    total += static_cast<uint64_t>(node.a_slice->count) *
             static_cast<uint64_t>(node.c_slice->count);
  }
  return total;
}

}  // namespace tinylamb
