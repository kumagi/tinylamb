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

#ifndef TINYLAMB_EXECUTOR_DETAIL_FACTORIZED_FTREE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_FACTORIZED_FTREE_HPP

#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

#include "common/memory_budget.hpp"
#include "executor/detail/flat_int_key_map.hpp"

namespace tinylamb {

// The Data World Is Not Flat: Efficient Factorized Execution for Relational
// Systems (Stefan Lehner, Thomas Neumann — PVLDB 2026 / FactDB).
//
// Represents the output of a multi-way M:N:K join (e.g., A(k1, vA) ⋈ B(k1, k2,
// vB) ⋈ C(k2, vC)) as a compact factorized representation (f-tree) rather than
// expanding the flat Cartesian product:
// - Each branch relation (A, C) is partitioned into contiguous value slices
//   indexed by its join key (factorized union nodes).
// - Each center/bridge tuple b in B attaches O(1) slice references to its
//   matching A-slice and C-slice (factorized product node), achieving
//   O(|A| + |B| + |C|) space and build time instead of O(|B| * deg_A * deg_C).
// - Factorized aggregation evaluates COUNT(*), SUM(vA), SUM(vB), SUM(vC),
//   distributive cross-branch SUM(vA * vC), and MIN/MAX(vA + vC) directly on
//   the f-tree using precomputed immutable per-slice summaries without flat
//   materialization.

struct FactorizedSliceSummary {
  uint32_t offset{0};
  uint32_t count{0};
  int64_t sum{0};
  int64_t min_val{std::numeric_limits<int64_t>::max()};
  int64_t max_val{std::numeric_limits<int64_t>::min()};
};

class FactorizedBranchIndex {
 public:
  [[nodiscard]] bool TryBuild(const uint64_t* keys, const int64_t* vals,
                              size_t n);
  void Build(const uint64_t* keys, const int64_t* vals, size_t n);

  // Returns pointer to the contiguous slice descriptor for `key`, or nullptr.
  [[nodiscard]] const FactorizedSliceSummary* FindSlice(
      uint64_t key) const noexcept;

  [[nodiscard]] const int64_t* Values() const noexcept {
    return packed_vals_.data();
  }
  [[nodiscard]] size_t NumRows() const noexcept { return packed_vals_.size(); }
  [[nodiscard]] size_t DistinctKeys() const noexcept { return slices_.Size(); }

 private:
  ProcessMemoryCharge charge_{MemoryPoolKind::kQuery};
  std::vector<int64_t> packed_vals_;
  relational_detail::FlatIntKeyMap<FactorizedSliceSummary> slices_;
};

struct FactorizedThreeWayAggResult {
  uint64_t count{0};
  int64_t sum_a{0};
  int64_t sum_b{0};
  int64_t sum_c{0};
  int64_t sum_a_mul_c{0};
  int64_t min_a_plus_c{std::numeric_limits<int64_t>::max()};
  int64_t max_a_plus_c{std::numeric_limits<int64_t>::min()};
};

// Represents a 3-way factorized f-tree:
//   Union_{b in B} ( {b.vB} x A[b.k1] x C[b.k2] )
class FactorizedThreeWayTree {
 public:
  struct ProductNode {
    int64_t b_val{0};
    const FactorizedSliceSummary* a_slice{nullptr};
    const FactorizedSliceSummary* c_slice{nullptr};
  };

  // Builds the f-tree via top/bottom-insert without materializing flat pairs.
  [[nodiscard]] bool TryBuild(const uint64_t* a_keys, const int64_t* a_vals,
                              size_t a_n, const uint64_t* b_k1,
                              const uint64_t* b_k2, const int64_t* b_vals,
                              size_t b_n, const uint64_t* c_keys,
                              const int64_t* c_vals, size_t c_n);
  void Build(const uint64_t* a_keys, const int64_t* a_vals, size_t a_n,
             const uint64_t* b_k1, const uint64_t* b_k2, const int64_t* b_vals,
             size_t b_n, const uint64_t* c_keys, const int64_t* c_vals,
             size_t c_n);

  // Evaluates exact multi-branch aggregates directly over the f-tree.
  [[nodiscard]] FactorizedThreeWayAggResult Aggregate() const noexcept;

  [[nodiscard]] size_t ProductNodeCount() const noexcept {
    return product_nodes_.size();
  }

  // Exact number of flat tuples represented by this f-tree.
  [[nodiscard]] uint64_t RepresentedFlatTuples() const noexcept;

 private:
  ProcessMemoryCharge product_charge_{MemoryPoolKind::kQuery};
  FactorizedBranchIndex branch_a_;
  FactorizedBranchIndex branch_c_;
  std::vector<ProductNode> product_nodes_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_FACTORIZED_FTREE_HPP
