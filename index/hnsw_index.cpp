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

#include "index/hnsw_index.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <queue>
#include <random>
#include <utility>

#include "type/vector.hpp"

namespace tinylamb {
namespace {

template <typename T>
void AppendPod(std::string* dst, T v) {
  const auto bytes = std::bit_cast<std::array<char, sizeof(T)>>(v);
  dst->append(bytes.data(), bytes.size());
}

template <typename T>
bool ReadPod(std::string_view* src, T* out) noexcept {
  if (src->size() < sizeof(T)) {
    return false;
  }
  const std::string_view bytes = src->substr(0, sizeof(T));
  std::memcpy(out, bytes.data(), bytes.size());
  src->remove_prefix(sizeof(T));
  return true;
}

bool IsZeroVector(std::span<const float> v) noexcept {
  float norm_sq = 0.0F;
  for (const float x : v) {
    norm_sq += x * x;
  }
  return norm_sq == 0.0F;
}

}  // namespace

double HnswIndex::DistanceToNode(std::span<const float> query, uint32_t node_id,
                                 HnswSearchStats* stats) const {
  if (stats != nullptr) {
    ++stats->distance_computations;
  }
  auto d = VectorCosineDistanceRaw(query, nodes_[node_id].vec);
  if (!d.HasValue() || std::isnan(d.Value())) {
    return 2.0;
  }
  return d.Value();
}

std::vector<std::pair<double, uint32_t>> HnswIndex::SearchLayer(
    std::span<const float> query, uint32_t entry_id, size_t ef, uint32_t layer,
    VisitedTable* visited, HnswSearchStats* stats) const {
  // Min-heap of candidates to explore (closest first).
  using Pair = std::pair<double, uint32_t>;
  std::priority_queue<Pair, std::vector<Pair>, std::greater<>> candidates;
  // Max-heap of current best results (farthest on top for O(1) eviction).
  std::priority_queue<Pair> results;

  visited->ResetForSearch(nodes_.size());
  visited->MarkVisited(entry_id);
  const double entry_dist = DistanceToNode(query, entry_id, stats);
  if (stats != nullptr) {
    ++stats->nodes_visited;
  }
  candidates.emplace(entry_dist, entry_id);
  results.emplace(entry_dist, entry_id);

  while (!candidates.empty()) {
    const auto [c_dist, c_id] = candidates.top();
    candidates.pop();
    if (results.size() >= ef && c_dist > results.top().first) {
      break;
    }
    const Node& node = nodes_[c_id];
    if (layer >= node.neighbors.size()) {
      continue;
    }
    for (const uint32_t nbr : node.neighbors[layer]) {
      if (visited->IsVisited(nbr)) {
        continue;
      }
      visited->MarkVisited(nbr);
      if (stats != nullptr) {
        ++stats->nodes_visited;
      }
      const double d = DistanceToNode(query, nbr, stats);
      if (results.size() < ef || d < results.top().first) {
        candidates.emplace(d, nbr);
        results.emplace(d, nbr);
        if (results.size() > ef) {
          results.pop();
        }
      }
    }
  }

  std::vector<Pair> out;
  out.reserve(results.size());
  while (!results.empty()) {
    out.push_back(results.top());
    results.pop();
  }
  std::ranges::sort(out, [&](const Pair& a, const Pair& b) {
    if (a.first != b.first) {
      return a.first < b.first;
    }
    const RowPosition& pa = nodes_[a.second].pos;
    const RowPosition& pb = nodes_[b.second].pos;
    if (pa.page_id != pb.page_id) {
      return pa.page_id < pb.page_id;
    }
    return pa.slot < pb.slot;
  });
  return out;
}

std::vector<uint32_t> HnswIndex::SelectNeighborsHeuristic(
    std::vector<std::pair<double, uint32_t>> candidates,
    size_t max_links) const {
  if (candidates.empty() || max_links == 0) {
    return {};
  }
  std::ranges::sort(candidates);
  if (candidates.size() <= max_links) {
    std::vector<uint32_t> out;
    out.reserve(candidates.size());
    for (const auto& [dist, id] : candidates) {
      out.push_back(id);
    }
    return out;
  }

  // Malkov & Yashunin Algorithm 4 (SELECT-NEIGHBORS-HEURISTIC) with
  // keepPrunedConnections backfill to preserve graph connectivity.
  std::vector<uint32_t> selected;
  selected.reserve(max_links);
  std::vector<uint32_t> discarded;
  discarded.reserve(candidates.size());

  for (const auto& [cand_dist, cand_id] : candidates) {
    if (selected.size() >= max_links) {
      break;
    }
    bool good = true;
    for (const uint32_t sel_id : selected) {
      if (DistanceToNode(nodes_[cand_id].vec, sel_id, nullptr) <= cand_dist) {
        good = false;
        break;
      }
    }
    if (good) {
      selected.push_back(cand_id);
    } else {
      discarded.push_back(cand_id);
    }
  }

  for (const uint32_t disc_id : discarded) {
    if (selected.size() >= max_links) {
      break;
    }
    selected.push_back(disc_id);
  }
  return selected;
}

StatusOr<std::shared_ptr<HnswIndex>> HnswIndex::Build(
    uint16_t dim, const std::vector<std::pair<RowPosition, std::string>>& rows,
    const HnswParams& params) {
  if (dim == 0 || dim > kMaxVectorDimension) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid HNSW vector dimension");
  }
  if (params.m < 2 || params.m > kMaxM) {
    return StatusError(StatusCode::kInvalidArgument,
                       "HNSW M parameter must be in [2, 1024]");
  }
  auto idx = std::make_shared<HnswIndex>();
  idx->dim_ = dim;
  idx->params_ = params;

  const auto m_max = static_cast<size_t>(params.m);
  const size_t m_max0 = static_cast<size_t>(params.m) * 2;
  const double level_mult = 1.0 / std::log(static_cast<double>(params.m));
  const size_t ef_c = std::max<size_t>(params.ef_construction, params.m);

  std::mt19937_64 rng(params.seed);
  std::uniform_real_distribution<double> uni(1e-9, 1.0);

  idx->nodes_.reserve(rows.size());
  VisitedTable visited;
  visited.stamps.resize(rows.size(), 0);
  for (const auto& [pos, payload] : rows) {
    uint16_t row_dim = 0;
    std::vector<float> vec;
    RETURN_IF_FAIL(DecodeVectorPayload(payload, &row_dim, &vec));
    if (row_dim != dim) {
      return StatusError(StatusCode::kInvalidArgument,
                         "vector dimension mismatch during HNSW build");
    }
    // Exclude zero-norm vectors from cosine index per docs/vector.md.
    if (IsZeroVector(vec)) {
      continue;
    }
    if (!idx->indexed_positions_.insert(pos).second) {
      return StatusError(StatusCode::kInvalidArgument,
                         "duplicate RowPosition in HNSW build");
    }
    const auto level =
        static_cast<uint32_t>(std::floor(-std::log(uni(rng)) * level_mult));
    const auto new_id = static_cast<uint32_t>(idx->nodes_.size());
    Node node;
    node.pos = pos;
    node.vec = std::move(vec);
    node.neighbors.resize(level + 1);
    idx->nodes_.push_back(std::move(node));

    if (new_id == 0) {
      idx->entry_point_ = 0;
      idx->max_level_ = level;
      continue;
    }

    uint32_t curr = idx->entry_point_;
    double curr_dist =
        idx->DistanceToNode(idx->nodes_[new_id].vec, curr, nullptr);

    // Greedy descent on upper layers above `level`.
    for (uint32_t l = idx->max_level_; l > level; --l) {
      bool improved = true;
      while (improved) {
        improved = false;
        if (l < idx->nodes_[curr].neighbors.size()) {
          for (const uint32_t nbr : idx->nodes_[curr].neighbors[l]) {
            const double d =
                idx->DistanceToNode(idx->nodes_[new_id].vec, nbr, nullptr);
            if (d < curr_dist) {
              curr_dist = d;
              curr = nbr;
              improved = true;
            }
          }
        }
      }
    }

    // Beam search + bidirectional link insertion on layers min(level,
    // max_level)..0.
    const uint32_t top_insert = std::min(level, idx->max_level_);
    for (int l = static_cast<int>(top_insert); l >= 0; --l) {
      const auto ul = static_cast<uint32_t>(l);
      auto found = idx->SearchLayer(idx->nodes_[new_id].vec, curr, ef_c, ul,
                                    &visited, nullptr);
      const size_t max_links = (ul == 0) ? m_max0 : m_max;
      std::vector<std::pair<double, uint32_t>> filtered;
      filtered.reserve(found.size());
      for (const auto& item : found) {
        if (item.second != new_id) {
          filtered.push_back(item);
        }
      }
      auto selected =
          idx->SelectNeighborsHeuristic(std::move(filtered), max_links);
      auto& new_nbrs = idx->nodes_[new_id].neighbors[ul];
      new_nbrs.reserve(selected.size());
      for (const uint32_t nbr : selected) {
        new_nbrs.push_back(nbr);
        auto& rev = idx->nodes_[nbr].neighbors[ul];
        rev.push_back(new_id);
        if (rev.size() > max_links) {
          std::vector<std::pair<double, uint32_t>> scored;
          scored.reserve(rev.size());
          for (const uint32_t cand : rev) {
            scored.emplace_back(
                idx->DistanceToNode(idx->nodes_[nbr].vec, cand, nullptr), cand);
          }
          rev = idx->SelectNeighborsHeuristic(std::move(scored), max_links);
        }
      }
      if (!found.empty()) {
        curr = found.front().second;
      }
    }

    if (level > idx->max_level_) {
      idx->max_level_ = level;
      idx->entry_point_ = new_id;
    }
  }
  return idx;
}

Status HnswIndex::Search(std::string_view query_payload, size_t k,
                         size_t ef_search,
                         const std::function<bool(RowPosition)>& is_visible,
                         std::vector<HnswHit>* out_hits,
                         HnswSearchStats* stats) const {
  if (out_hits == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "HNSW search requires an output vector");
  }
  out_hits->clear();
  uint16_t q_dim = 0;
  std::vector<float> query;
  RETURN_IF_FAIL(DecodeVectorPayload(query_payload, &q_dim, &query));
  if (q_dim != dim_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "query vector dimension mismatch in HnswIndex::Search");
  }
  if (k == 0 || nodes_.empty() || IsZeroVector(query)) {
    return Status::kSuccess;
  }

  uint32_t curr = entry_point_;
  double curr_dist = DistanceToNode(query, curr, stats);
  if (stats != nullptr) {
    ++stats->nodes_visited;
  }
  for (uint32_t l = max_level_; l > 0; --l) {
    bool improved = true;
    while (improved) {
      improved = false;
      if (l < nodes_[curr].neighbors.size()) {
        for (const uint32_t nbr : nodes_[curr].neighbors[l]) {
          if (stats != nullptr) {
            ++stats->nodes_visited;
          }
          const double d = DistanceToNode(query, nbr, stats);
          if (d < curr_dist) {
            curr_dist = d;
            curr = nbr;
            improved = true;
          }
        }
      }
    }
  }

  // Expand beam width up to 4x if visibility filtering discards too many nodes.
  auto ef = std::max<size_t>({k, ef_search, params_.ef_search});
  const size_t max_ef =
      std::min(nodes_.size(), std::max<size_t>(ef * 4, k * 4));
  std::vector<HnswHit> visible_hits;
  VisitedTable visited;
  visited.stamps.resize(nodes_.size(), 0);
  while (true) {
    auto candidates =
        SearchLayer(query, curr, ef, /*layer=*/0, &visited, stats);
    visible_hits.clear();
    for (const auto& [dist, nid] : candidates) {
      const RowPosition pos = nodes_[nid].pos;
      if (is_visible && !is_visible(pos)) {
        if (stats != nullptr) {
          ++stats->invisible_skipped;
        }
        continue;
      }
      visible_hits.push_back(HnswHit{.pos = pos, .distance = dist});
      if (visible_hits.size() >= k) {
        break;
      }
    }
    if (visible_hits.size() >= k || ef >= max_ef) {
      break;
    }
    ef = std::min(max_ef, ef * 2);
  }
  *out_hits = std::move(visible_hits);
  return Status::kSuccess;
}

Status HnswIndex::Serialize(std::string* out) const {
  out->clear();
  AppendPod(out, kFormatMagic);
  AppendPod(out, kFormatVersion);
  AppendPod(out, dim_);
  AppendPod(out, params_.m);
  AppendPod(out, params_.ef_construction);
  AppendPod(out, params_.ef_search);
  AppendPod(out, params_.seed);
  AppendPod(out, entry_point_);
  AppendPod(out, max_level_);
  AppendPod(out, static_cast<uint32_t>(nodes_.size()));
  for (const Node& n : nodes_) {
    AppendPod(out, n.pos.page_id);
    AppendPod(out, n.pos.slot);
    for (uint16_t j = 0; j < dim_; ++j) {
      AppendPod(out, std::bit_cast<uint32_t>(n.vec[j]));
    }
    AppendPod(out, static_cast<uint32_t>(n.neighbors.size()));
    for (const auto& layer : n.neighbors) {
      AppendPod(out, static_cast<uint32_t>(layer.size()));
      for (const uint32_t nbr : layer) {
        AppendPod(out, nbr);
      }
    }
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<HnswIndex>> HnswIndex::Deserialize(
    std::string_view data) {
  uint32_t magic = 0;
  uint32_t version = 0;
  uint16_t dim = 0;
  HnswParams params;
  uint32_t entry = 0;
  uint32_t max_lvl = 0;
  uint32_t count = 0;
  if (!ReadPod(&data, &magic) || magic != kFormatMagic ||
      !ReadPod(&data, &version) || version != kFormatVersion ||
      !ReadPod(&data, &dim) || dim == 0 || dim > kMaxVectorDimension ||
      !ReadPod(&data, &params.m) || params.m < 2 || params.m > kMaxM ||
      !ReadPod(&data, &params.ef_construction) ||
      !ReadPod(&data, &params.ef_search) || !ReadPod(&data, &params.seed) ||
      !ReadPod(&data, &entry) || !ReadPod(&data, &max_lvl) ||
      max_lvl > kMaxLevel || !ReadPod(&data, &count)) {
    return StatusError(StatusCode::kCorrupt, "corrupt HNSW header");
  }
  if (count > 0 && entry >= count) {
    return StatusError(StatusCode::kCorrupt, "HNSW entry_point out of range");
  }
  const size_t min_node_bytes = sizeof(page_id_t) + sizeof(slot_t) +
                                (static_cast<size_t>(dim) * sizeof(float)) +
                                (2 * sizeof(uint32_t));
  if (static_cast<size_t>(count) > data.size() / min_node_bytes) {
    return StatusError(StatusCode::kCorrupt,
                       "HNSW node count exceeds remaining bytes");
  }
  auto idx = std::make_shared<HnswIndex>();
  idx->dim_ = dim;
  idx->params_ = params;
  idx->entry_point_ = entry;
  idx->max_level_ = max_lvl;
  idx->nodes_.reserve(count);
  for (uint32_t i = 0; i < count; ++i) {
    Node n;
    if (!ReadPod(&data, &n.pos.page_id) || !ReadPod(&data, &n.pos.slot)) {
      return StatusError(StatusCode::kCorrupt, "truncated HNSW node header");
    }
    if (data.size() < static_cast<size_t>(dim) * sizeof(uint32_t)) {
      return StatusError(StatusCode::kCorrupt, "truncated HNSW vector");
    }
    n.vec.resize(dim);
    for (uint16_t j = 0; j < dim; ++j) {
      uint32_t bits = 0;
      if (!ReadPod(&data, &bits)) {
        return StatusError(StatusCode::kCorrupt, "truncated HNSW vector");
      }
      n.vec[j] = std::bit_cast<float>(bits);
      if (!std::isfinite(n.vec[j])) {
        return StatusError(StatusCode::kCorrupt, "non-finite HNSW vector");
      }
    }
    if (IsZeroVector(n.vec)) {
      return StatusError(StatusCode::kCorrupt, "zero-norm HNSW vector");
    }
    uint32_t nlayers = 0;
    if (!ReadPod(&data, &nlayers) || nlayers == 0 || nlayers > max_lvl + 1 ||
        static_cast<size_t>(nlayers) > data.size() / sizeof(uint32_t)) {
      return StatusError(StatusCode::kCorrupt, "invalid HNSW layer count");
    }
    n.neighbors.resize(nlayers);
    for (uint32_t l = 0; l < nlayers; ++l) {
      uint32_t deg = 0;
      if (!ReadPod(&data, &deg) || deg > count ||
          static_cast<size_t>(deg) > data.size() / sizeof(uint32_t)) {
        return StatusError(StatusCode::kCorrupt, "invalid HNSW degree");
      }
      n.neighbors[l].resize(deg);
      for (uint32_t d = 0; d < deg; ++d) {
        uint32_t nbr = 0;
        if (!ReadPod(&data, &nbr) || nbr >= count) {
          return StatusError(StatusCode::kCorrupt,
                             "HNSW neighbor id out of range");
        }
        n.neighbors[l][d] = nbr;
      }
    }
    if (!idx->indexed_positions_.insert(n.pos).second) {
      return StatusError(StatusCode::kCorrupt,
                         "duplicate RowPosition in HNSW index");
    }
    idx->nodes_.push_back(std::move(n));
  }
  if (!data.empty()) {
    return StatusError(StatusCode::kCorrupt, "trailing bytes in HNSW index");
  }
  return idx;
}

}  // namespace tinylamb
