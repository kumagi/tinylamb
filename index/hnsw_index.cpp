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
  char buf[sizeof(T)];
  std::memcpy(buf, &v, sizeof(T));
  dst->append(buf, sizeof(T));
}

template <typename T>
bool ReadPod(std::string_view* src, T* out) noexcept {
  if (src->size() < sizeof(T)) {
    return false;
  }
  std::memcpy(out, src->data(), sizeof(T));
  src->remove_prefix(sizeof(T));
  return true;
}

bool IsZeroVector(std::span<const float> v) noexcept {
  float norm_sq = 0.0f;
  for (const float x : v) {
    norm_sq += x * x;
  }
  return norm_sq == 0.0f;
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
    HnswSearchStats* stats) const {
  // Min-heap of candidates to explore (closest first).
  using Pair = std::pair<double, uint32_t>;
  std::priority_queue<Pair, std::vector<Pair>, std::greater<Pair>> candidates;
  // Max-heap of current best results (farthest on top for O(1) eviction).
  std::priority_queue<Pair> results;

  std::vector<uint8_t> visited(nodes_.size(), 0);
  visited[entry_id] = 1;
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
      if (visited[nbr] != 0) {
        continue;
      }
      visited[nbr] = 1;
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

StatusOr<std::shared_ptr<HnswIndex>> HnswIndex::Build(
    uint16_t dim, const std::vector<std::pair<RowPosition, std::string>>& rows,
    const HnswParams& params) {
  if (dim == 0 || dim > kMaxVectorDimension) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid HNSW vector dimension");
  }
  if (params.m < 2) {
    return StatusError(StatusCode::kInvalidArgument,
                       "HNSW M parameter must be >= 2");
  }
  auto idx = std::make_shared<HnswIndex>();
  idx->dim_ = dim;
  idx->params_ = params;

  const uint16_t m_max = params.m;
  const uint16_t m_max0 = static_cast<uint16_t>(params.m * 2);
  const double level_mult = 1.0 / std::log(static_cast<double>(params.m));
  const size_t ef_c = std::max<size_t>(params.ef_construction, params.m);

  std::mt19937_64 rng(params.seed);
  std::uniform_real_distribution<double> uni(1e-9, 1.0);

  idx->nodes_.reserve(rows.size());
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
    const auto level =
        static_cast<uint32_t>(std::floor(-std::log(uni(rng)) * level_mult));
    const auto new_id = static_cast<uint32_t>(idx->nodes_.size());
    Node node;
    node.pos = pos;
    node.vec = std::move(vec);
    node.neighbors.resize(level + 1);
    idx->nodes_.push_back(std::move(node));
    idx->indexed_positions_.insert(pos);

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
      auto found =
          idx->SearchLayer(idx->nodes_[new_id].vec, curr, ef_c, ul, nullptr);
      const size_t max_links = (ul == 0) ? m_max0 : m_max;
      const size_t take = std::min(found.size(), max_links);
      auto& new_nbrs = idx->nodes_[new_id].neighbors[ul];
      new_nbrs.reserve(take);
      for (size_t i = 0; i < take; ++i) {
        const uint32_t nbr = found[i].second;
        if (nbr == new_id) {
          continue;
        }
        new_nbrs.push_back(nbr);
        auto& rev = idx->nodes_[nbr].neighbors[ul];
        rev.push_back(new_id);
        if (rev.size() > max_links) {
          // Prune farthest neighbors of `nbr` to maintain degree bound.
          std::vector<std::pair<double, uint32_t>> scored;
          scored.reserve(rev.size());
          for (const uint32_t cand : rev) {
            scored.emplace_back(
                idx->DistanceToNode(idx->nodes_[nbr].vec, cand, nullptr), cand);
          }
          std::ranges::sort(scored);
          rev.clear();
          for (size_t j = 0; j < max_links; ++j) {
            rev.push_back(scored[j].second);
          }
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
  size_t ef = std::max<size_t>({k, ef_search, params_.ef_search});
  const size_t max_ef =
      std::min(nodes_.size(), std::max<size_t>(ef * 4, k * 4));
  std::vector<HnswHit> visible_hits;
  while (true) {
    auto candidates = SearchLayer(query, curr, ef, /*layer=*/0, stats);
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
      !ReadPod(&data, &params.m) || params.m < 2 ||
      !ReadPod(&data, &params.ef_construction) ||
      !ReadPod(&data, &params.ef_search) || !ReadPod(&data, &params.seed) ||
      !ReadPod(&data, &entry) || !ReadPod(&data, &max_lvl) ||
      !ReadPod(&data, &count)) {
    return StatusError(StatusCode::kCorrupt, "corrupt HNSW header");
  }
  if (count > 0 && entry >= count) {
    return StatusError(StatusCode::kCorrupt, "HNSW entry_point out of range");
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
    uint32_t nlayers = 0;
    if (!ReadPod(&data, &nlayers) || nlayers == 0 || nlayers > max_lvl + 1) {
      return StatusError(StatusCode::kCorrupt, "invalid HNSW layer count");
    }
    n.neighbors.resize(nlayers);
    for (uint32_t l = 0; l < nlayers; ++l) {
      uint32_t deg = 0;
      if (!ReadPod(&data, &deg) || deg > count) {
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
    idx->indexed_positions_.insert(n.pos);
    idx->nodes_.push_back(std::move(n));
  }
  if (!data.empty()) {
    return StatusError(StatusCode::kCorrupt, "trailing bytes in HNSW index");
  }
  return idx;
}

}  // namespace tinylamb
