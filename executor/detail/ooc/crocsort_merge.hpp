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

#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_CROCSORT_MERGE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_CROCSORT_MERGE_HPP

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "type/value.hpp"

namespace tinylamb {

// CrocSort (PVLDB 19(11): 2978-2991, 2026 — Otaki et al.) merge primitives:
//   1. Optimal F-ary Huffman shortest-first greedy merge planner (§4):
//      Minimizes total intermediate merge I/O by aligning the first merge step
//      to `k_first = ((N - 1) % (F - 1)) + 1` (or `F` if 0) and always merging
//      the `k` shortest runs first instead of FIFO full-pass merging.
//   2. 64-bit order-preserving normalized key prefix (OVC fast-path):
//      Collapses primary-key comparisons in K-way loser-tree merges to a single
//      unsigned 64-bit integer comparison before falling back to full Value
//      comparison on prefix ties.

struct CrocSortRunEntry {
  size_t index{0};
  uint64_t bytes{0};
};

// Selects the optimal subset of run indices to merge in the next intermediate
// step under fan-in `fan_in` (>= 2), given `runs.size() > fan_in`.
// Returns the indices (into `runs`) of the shortest runs to merge, sorted in
// ascending run order for deterministic tie-breaking.
[[nodiscard]] std::vector<size_t> SelectHuffmanMergeGroup(
    std::span<const uint64_t> run_bytes, size_t fan_in);

// Analytical simulation helpers for comparing total intermediate merge bytes
// written under CrocSort's Huffman shortest-first schedule vs naive FIFO
// full-pass merging.
[[nodiscard]] uint64_t SimulateHuffmanIntermediateMergeBytes(
    std::span<const uint64_t> run_bytes, size_t fan_in);
[[nodiscard]] uint64_t SimulateFifoIntermediateMergeBytes(
    std::span<const uint64_t> run_bytes, size_t fan_in);

// Encoded 64-bit order-preserving primary-key prefix for fast K-way loser-tree
// comparison. Two prefixes with `valid == true` and identical `type_tag` can
// be ordered directly by `(null_rank, key)`; ties fall back to full key compare.
struct CrocSortKeyPrefix {
  uint64_t key{0};
  uint8_t null_rank{1};  // 0 = NULLS FIRST, 1 = non-NULL, 2 = NULLS LAST
  uint8_t type_tag{0};
  bool valid{false};
};

// Encodes `v` into a CrocSortKeyPrefix matching SQL sort direction
// (`ascending`, `nulls_first`). `allow_varchar_prefix` must be true only when
// binary byte comparison is valid for `v` (non-interval, non-CI, non-enum).
[[nodiscard]] CrocSortKeyPrefix EncodeCrocSortKeyPrefix(
    const Value& v, bool ascending, bool nulls_first,
    bool allow_varchar_prefix) noexcept;

// Opt-out control (`TINYLAMB_DISABLE_CROCSORT_MERGE=1`) and observability.
[[nodiscard]] bool CrocSortMergeEnabled() noexcept;
[[nodiscard]] uint64_t CrocSortHuffmanSteps() noexcept;
[[nodiscard]] uint64_t CrocSortPrefixDecisions() noexcept;
void RecordCrocSortHuffmanStep() noexcept;
void RecordCrocSortPrefixDecision() noexcept;
void ResetCrocSortStats() noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_CROCSORT_MERGE_HPP
