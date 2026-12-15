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

#ifndef TINYLAMB_INDEX_HNSW_INDEX_HPP
#define TINYLAMB_INDEX_HNSW_INDEX_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/flat_hash_map.hpp"
#include "common/memory_budget.hpp"
#include "common/status_or.hpp"
#include "page/row_position.hpp"

namespace tinylamb {

struct HnswParams {
  uint16_t m{16};
  uint16_t ef_construction{64};
  uint16_t ef_search{32};
  uint64_t seed{42};

  bool operator==(const HnswParams&) const = default;
};

struct HnswHit {
  RowPosition pos{};
  double distance{0.0};
};

struct HnswSearchStats {
  uint64_t nodes_visited{0};
  uint64_t distance_computations{0};
  uint64_t invisible_skipped{0};
  uint64_t delta_rows_scanned{0};
  bool used_full_scan_fallback{false};
};

// Immutable in-memory HNSW graph generation over exact FP32 cosine distance
// (docs/vector.md). NULL and zero-norm vectors are excluded from the graph.
// Invisible/deleted nodes remain traversable for graph connectivity during the
// generation's lifetime while being filtered out from returned results.
class HnswIndex {
 public:
  static constexpr uint32_t kFormatMagic = 0x57534E48U;  // "HNSW"
  static constexpr uint32_t kFormatVersion = 1;
  static constexpr uint16_t kMaxM = 1024;
  static constexpr uint32_t kMaxLevel = 64;

  HnswIndex() = default;
  HnswIndex(const HnswIndex&) = delete;
  HnswIndex& operator=(const HnswIndex&) = delete;
  HnswIndex(HnswIndex&&) = delete;
  HnswIndex& operator=(HnswIndex&&) = delete;
  ~HnswIndex() = default;

  [[nodiscard]] static StatusOr<std::shared_ptr<HnswIndex>> Build(
      uint16_t dim,
      const std::vector<std::pair<RowPosition, std::string>>& rows,
      const HnswParams& params = {});

  // Approximate top-k search using exact FP32 cosine distance.
  // `is_visible(pos)` filters candidates; invisible nodes are still traversed
  // to preserve graph reachability, and the search beam expands if needed.
  [[nodiscard]] Status Search(
      std::string_view query_payload, size_t k, size_t ef_search,
      const std::function<bool(RowPosition)>& is_visible,
      std::vector<HnswHit>* out_hits, HnswSearchStats* stats = nullptr) const;

  [[nodiscard]] Status Serialize(std::string* out) const;
  [[nodiscard]] static StatusOr<std::shared_ptr<HnswIndex>> Deserialize(
      std::string_view data);

  [[nodiscard]] uint16_t Dimension() const noexcept { return dim_; }
  [[nodiscard]] size_t NodeCount() const noexcept { return nodes_.size(); }
  [[nodiscard]] uint32_t MaxLevel() const noexcept { return max_level_; }
  [[nodiscard]] const HnswParams& Params() const noexcept { return params_; }
  [[nodiscard]] size_t TrackedMemoryBytes() const noexcept {
    return memory_charge_.Bytes();
  }
  [[nodiscard]] bool ContainsPosition(RowPosition pos) const noexcept {
    return indexed_positions_.contains(pos);
  }

 private:
  struct Node {
    RowPosition pos{};
    std::vector<float> vec;
    std::vector<std::vector<uint32_t>> neighbors;  // per layer 0..level
  };

  struct RowPositionHash {
    size_t operator()(const RowPosition& p) const noexcept {
      return (static_cast<size_t>(p.page_id) * 1315423911ULL) ^
             static_cast<size_t>(p.slot);
    }
  };

  struct VisitedTable {
    std::vector<uint32_t> stamps;
    uint32_t current_stamp{0};

    void ResetForSearch(size_t node_count) {
      if (stamps.size() < node_count) {
        stamps.resize(node_count, 0);
      }
      if (++current_stamp == 0) {
        std::ranges::fill(stamps, 0);
        current_stamp = 1;
      }
    }

    [[nodiscard]] bool IsVisited(uint32_t node_id) const noexcept {
      return stamps[node_id] == current_stamp;
    }

    void MarkVisited(uint32_t node_id) noexcept {
      stamps[node_id] = current_stamp;
    }
  };

  [[nodiscard]] double DistanceToNode(std::span<const float> query,
                                      uint32_t node_id,
                                      HnswSearchStats* stats) const;
  void GreedyDescend(std::span<const float> query, uint32_t from_level,
                     uint32_t to_level, uint32_t& curr, double& curr_dist,
                     HnswSearchStats* stats) const;
  [[nodiscard]] std::vector<std::pair<double, uint32_t>> SearchLayer(
      std::span<const float> query, uint32_t entry_id, size_t ef,
      uint32_t layer, VisitedTable* visited, HnswSearchStats* stats) const;
  [[nodiscard]] std::vector<uint32_t> SelectNeighborsHeuristic(
      std::vector<std::pair<double, uint32_t>> candidates,
      size_t max_links) const;
  [[nodiscard]] size_t ComputeGraphBytes() const noexcept;
  [[nodiscard]] Status PrepareGraphStorage(size_t count);
  [[nodiscard]] Status EnsureGraphBytes(size_t required_bytes);
  [[nodiscard]] Status ReconcileMemoryCharge();

  uint16_t dim_{0};
  HnswParams params_{};
  uint32_t entry_point_{0};
  uint32_t max_level_{0};
  // Declare before nodes_ and indexed_positions_ so graph heap allocations
  // are freed before releasing the storage budget charge on destruction.
  ProcessMemoryCharge memory_charge_{MemoryPoolKind::kStorage};
  std::vector<Node> nodes_;
  FlatHashMap<RowPosition, uint8_t, RowPositionHash> indexed_positions_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_INDEX_HNSW_INDEX_HPP
