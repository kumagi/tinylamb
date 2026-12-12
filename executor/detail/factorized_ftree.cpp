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

namespace tinylamb {

void FactorizedBranchIndex::Build(const uint64_t* keys, const int64_t* vals,
                                  size_t n) {
  slices_.clear();
  packed_vals_.resize(n);
  if (n == 0) {
    return;
  }

  // Pass 1: count rows per distinct join key.
  slices_.reserve((n / 4) + 16);
  for (size_t i = 0; i < n; ++i) {
    ++slices_[keys[i]].count;
  }

  // Pass 2: compute prefix-sum slice offsets.
  uint32_t cursor = 0;
  for (auto& [k, s] : slices_) {
    (void)k;
    s.offset = cursor;
    cursor += s.count;
    s.count = 0;  // reuse as write cursor
  }

  // Pass 3: scatter values into contiguous per-key slices.
  for (size_t i = 0; i < n; ++i) {
    auto& s = slices_[keys[i]];
    packed_vals_[s.offset + s.count] = vals[i];
    ++s.count;
  }
}

const FactorizedSliceSummary* FactorizedBranchIndex::FindSlice(
    uint64_t key) const noexcept {
  const auto it = slices_.find(key);
  if (it == slices_.end()) {
    return nullptr;
  }
  return &it->second;
}

void FactorizedBranchIndex::EnsureSummary(
    const FactorizedSliceSummary* slice) const noexcept {
  if (slice == nullptr || slice->summary_cached) {
    return;
  }
  const int64_t* data = packed_vals_.data() + slice->offset;
  const uint32_t cnt = slice->count;
  int64_t sum = 0;
  int64_t mn = std::numeric_limits<int64_t>::max();
  int64_t mx = std::numeric_limits<int64_t>::min();
  for (uint32_t i = 0; i < cnt; ++i) {
    const int64_t v = data[i];
    sum += v;
    mn = std::min(v, mn);
    mx = std::max(v, mx);
  }
  slice->sum = sum;
  slice->min_val = mn;
  slice->max_val = mx;
  slice->summary_cached = true;
}

void FactorizedThreeWayTree::Build(const uint64_t* a_keys,
                                   const int64_t* a_vals, size_t a_n,
                                   const uint64_t* b_k1, const uint64_t* b_k2,
                                   const int64_t* b_vals, size_t b_n,
                                   const uint64_t* c_keys,
                                   const int64_t* c_vals, size_t c_n) {
  branch_a_.Build(a_keys, a_vals, a_n);
  branch_c_.Build(c_keys, c_vals, c_n);
  product_nodes_.clear();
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
}

FactorizedThreeWayAggResult FactorizedThreeWayTree::Aggregate() const noexcept {
  FactorizedThreeWayAggResult res;
  for (const ProductNode& node : product_nodes_) {
    branch_a_.EnsureSummary(node.a_slice);
    branch_c_.EnsureSummary(node.c_slice);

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
    res.min_a_plus_c =
        std::min(res.min_a_plus_c, node.a_slice->min_val + node.c_slice->min_val);
    res.max_a_plus_c =
        std::max(res.max_a_plus_c, node.a_slice->max_val + node.c_slice->max_val);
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
