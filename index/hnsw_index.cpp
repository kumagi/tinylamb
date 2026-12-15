/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "index/hnsw_index.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <new>
#include <queue>
#include <random>
#include <utility>

#include "common/parallel_work.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {

constexpr size_t kMaxSize = std::numeric_limits<size_t>::max();

Status CorruptHnsw(const char* msg) {
  return StatusError(StatusCode::kCorrupt, msg);
}
Status OomHnsw(const char* msg) {
  return StatusError(StatusCode::kMemoryLimitExceeded, msg);
}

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

size_t EstimateIndexedPosBytes(size_t count) noexcept {
  if (count == 0) {
    return 0;
  }
  size_t cap = 16;
  while (cap <= kMaxSize / 2 && (cap * 7) / 8 < count) {
    cap *= 2;
  }
  constexpr size_t kSlotAndCtrlBytes = sizeof(RowPosition) + 16;
  return cap > kMaxSize / kSlotAndCtrlBytes ? kMaxSize
                                            : cap * kSlotAndCtrlBytes;
}

Status AdjustScratchCharge(ProcessMemoryCharge& charge, size_t needed,
                           const char* msg) {
  const size_t cur = charge.Bytes();
  if (needed > cur) {
    if (!charge.TryAddWithReclaim(needed - cur)) {
      return OomHnsw(msg);
    }
  } else if (cur > needed) {
    charge.Release(cur - needed);
  }
  return Status::kSuccess;
}

struct DecodedHnswRow {
  Status status{Status::kSuccess};
  bool skip{false};
  std::vector<float> vec;
};

Status DecodeHnswRows(
    uint16_t dim, const std::vector<std::pair<RowPosition, std::string>>& rows,
    std::vector<DecodedHnswRow>& decoded) {
  auto decode_range = [&](size_t begin, size_t end) {
    for (size_t i = begin; i < end; ++i) {
      try {
        uint16_t row_dim = 0;
        std::vector<float> vec;
        if (Status s = DecodeVectorPayload(rows[i].second, &row_dim, &vec);
            s != Status::kSuccess) {
          decoded[i].status = std::move(s);
        } else if (row_dim != dim) {
          decoded[i].status =
              StatusError(StatusCode::kInvalidArgument,
                          "vector dimension mismatch during HNSW build");
        } else if (IsZeroVector(vec)) {
          decoded[i].skip = true;
        } else {
          decoded[i].vec = std::move(vec);
        }
      } catch (const std::bad_alloc&) {
        decoded[i].status = OomHnsw("out of memory decoding HNSW input vector");
      }
    }
  };
  constexpr size_t kParallelDecodeThreshold = 256;
  const size_t workers = rows.size() >= kParallelDecodeThreshold
                             ? ParallelWorkerCount(rows.size())
                             : 1;
  if (workers <= 1) {
    decode_range(0, rows.size());
    return Status::kSuccess;
  }
  const size_t chunk = (rows.size() + workers - 1) / workers;
  const size_t tasks = (rows.size() + chunk - 1) / chunk;
  return RunParallelTasks(tasks, [&](size_t task_idx) {
    const size_t begin = task_idx * chunk;
    decode_range(begin, std::min(rows.size(), begin + chunk));
  });
}

}  // namespace

Status HnswIndex::PrepareGraphStorage(size_t count) {
  const size_t map_est_bytes = EstimateIndexedPosBytes(count);
  if (count > kMaxSize / sizeof(Node) ||
      map_est_bytes > kMaxSize - (count * sizeof(Node)) - sizeof(HnswIndex)) {
    return OomHnsw("HNSW graph reservation overflow");
  }
  RETURN_IF_FAIL(EnsureGraphBytes(sizeof(HnswIndex) + (count * sizeof(Node)) +
                                  map_est_bytes));
  nodes_.reserve(count);
  indexed_positions_.reserve(count);
  return ReconcileMemoryCharge();
}

void HnswIndex::GreedyDescend(std::span<const float> query, uint32_t from_level,
                              uint32_t to_level, uint32_t& curr,
                              double& curr_dist, HnswSearchStats* stats) const {
  for (uint32_t l = from_level; l > to_level; --l) {
    for (bool improved = true; improved;) {
      improved = false;
      if (l >= nodes_[curr].neighbors.size()) {
        continue;
      }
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

size_t HnswIndex::ComputeGraphBytes() const noexcept {
  size_t total = sizeof(HnswIndex) + (nodes_.capacity() * sizeof(Node));
  for (const Node& node : nodes_) {
    total += node.vec.capacity() * sizeof(float);
    total += node.neighbors.capacity() * sizeof(std::vector<uint32_t>);
    for (const auto& layer : node.neighbors) {
      total += layer.capacity() * sizeof(uint32_t);
    }
  }
  return total + indexed_positions_.MemoryBytes();
}

Status HnswIndex::EnsureGraphBytes(size_t required_bytes) {
  const size_t current = memory_charge_.Bytes();
  if (required_bytes > current &&
      !memory_charge_.TryAddWithReclaim(required_bytes - current)) {
    return OomHnsw("storage memory budget exceeded by HNSW graph");
  }
  return Status::kSuccess;
}

Status HnswIndex::ReconcileMemoryCharge() {
  return AdjustScratchCharge(memory_charge_, ComputeGraphBytes(),
                             "storage memory budget exceeded by HNSW graph");
}

double HnswIndex::DistanceToNode(std::span<const float> query, uint32_t node_id,
                                 HnswSearchStats* stats) const {
  if (stats != nullptr) {
    ++stats->distance_computations;
  }
  auto d = VectorCosineDistanceRaw(query, nodes_[node_id].vec);
  return (!d.HasValue() || std::isnan(d.Value())) ? 2.0 : d.Value();
}

std::vector<std::pair<double, uint32_t>> HnswIndex::SearchLayer(
    std::span<const float> query, uint32_t entry_id, size_t ef, uint32_t layer,
    VisitedTable* visited, HnswSearchStats* stats) const {
  using Pair = std::pair<double, uint32_t>;
  std::priority_queue<Pair, std::vector<Pair>, std::greater<>> candidates;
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
    return std::tie(pa.page_id, pa.slot) < std::tie(pb.page_id, pb.slot);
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
  std::vector<uint32_t> selected;
  selected.reserve(max_links);
  std::vector<uint32_t> discarded;
  discarded.reserve(candidates.size());
  for (const auto& [cand_dist, cand_id] : candidates) {
    if (selected.size() >= max_links) {
      break;
    }
    const bool diverse = std::ranges::none_of(selected, [&](uint32_t sel_id) {
      return DistanceToNode(nodes_[cand_id].vec, sel_id, nullptr) <= cand_dist;
    });
    (diverse ? selected : discarded).push_back(cand_id);
  }
  for (size_t i = 0; i < discarded.size() && selected.size() < max_links; ++i) {
    selected.push_back(discarded[i]);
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
  try {
    auto idx = std::make_shared<HnswIndex>();
    idx->dim_ = dim;
    idx->params_ = params;
    if (rows.empty()) {
      RETURN_IF_FAIL(idx->ReconcileMemoryCharge());
      return idx;
    }
    const size_t vec_bytes = static_cast<size_t>(dim) * sizeof(float);
    const size_t per_row_bytes = sizeof(DecodedHnswRow) + vec_bytes;
    if (rows.size() > kMaxSize / per_row_bytes) {
      return OomHnsw("HNSW build input size overflow");
    }
    ProcessMemoryCharge scratch_charge(MemoryPoolKind::kStorage);
    if (!scratch_charge.TryAddWithReclaim(rows.size() * per_row_bytes)) {
      return OomHnsw(
          "storage memory budget exceeded decoding HNSW input vectors");
    }
    std::vector<DecodedHnswRow> decoded(rows.size());
    RETURN_IF_FAIL(DecodeHnswRows(dim, rows, decoded));

    size_t valid_count = 0;
    for (const auto& d : decoded) {
      RETURN_IF_FAIL(d.status);
      valid_count += static_cast<size_t>(!d.skip);
    }
    if (valid_count == 0) {
      decoded.clear();
      decoded.shrink_to_fit();
      scratch_charge.ReleaseAll();
      RETURN_IF_FAIL(idx->ReconcileMemoryCharge());
      return idx;
    }

    RETURN_IF_FAIL(AdjustScratchCharge(
        scratch_charge,
        (rows.size() * sizeof(DecodedHnswRow)) +
            (valid_count * (vec_bytes + sizeof(uint32_t))),
        "storage memory budget exceeded reserving HNSW scratch"));
    RETURN_IF_FAIL(idx->PrepareGraphStorage(valid_count));
    size_t graph_bytes_est = idx->memory_charge_.Bytes();

    const size_t m_max = params.m;
    const size_t m_max0 = static_cast<size_t>(params.m) * 2;
    const double level_mult = 1.0 / std::log(static_cast<double>(params.m));
    const size_t ef_c = std::max<size_t>(params.ef_construction, params.m);
    std::mt19937_64 rng(params.seed);
    std::uniform_real_distribution<double> uni(1e-9, 1.0);
    VisitedTable visited;
    visited.stamps.resize(valid_count, 0);

    for (size_t i = 0; i < rows.size(); ++i) {
      if (decoded[i].skip) {
        continue;
      }
      const RowPosition pos = rows[i].first;
      if (!idx->indexed_positions_.try_emplace(pos, 1).second) {
        return StatusError(StatusCode::kInvalidArgument,
                           "duplicate RowPosition in HNSW build");
      }
      const auto level = std::min<uint32_t>(
          kMaxLevel,
          static_cast<uint32_t>(std::floor(-std::log(uni(rng)) * level_mult)));
      const auto new_id = static_cast<uint32_t>(idx->nodes_.size());
      const size_t vec_cap_bytes = decoded[i].vec.capacity() * sizeof(float);
      const size_t xfer =
          scratch_charge.TransferTo(idx->memory_charge_, vec_cap_bytes);
      if (xfer < vec_cap_bytes &&
          !idx->memory_charge_.TryAddWithReclaim(vec_cap_bytes - xfer)) {
        return OomHnsw("storage memory budget exceeded by HNSW graph");
      }
      graph_bytes_est += vec_cap_bytes + (static_cast<size_t>(level + 1) *
                                          sizeof(std::vector<uint32_t>));
      RETURN_IF_FAIL(idx->EnsureGraphBytes(graph_bytes_est));

      Node node;
      node.pos = pos;
      node.vec = std::move(decoded[i].vec);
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
      idx->GreedyDescend(idx->nodes_[new_id].vec, idx->max_level_, level, curr,
                         curr_dist, nullptr);

      for (int l = static_cast<int>(std::min(level, idx->max_level_)); l >= 0;
           --l) {
        const auto ul = static_cast<uint32_t>(l);
        auto found = idx->SearchLayer(idx->nodes_[new_id].vec, curr, ef_c, ul,
                                      &visited, nullptr);
        const uint32_t next_curr = found.empty() ? curr : found.front().second;
        const size_t max_links = (ul == 0) ? m_max0 : m_max;
        std::erase_if(found, [new_id](const auto& item) {
          return item.second == new_id;
        });
        auto selected =
            idx->SelectNeighborsHeuristic(std::move(found), max_links);
        auto& new_nbrs = idx->nodes_[new_id].neighbors[ul];
        graph_bytes_est += selected.size() * sizeof(uint32_t);
        RETURN_IF_FAIL(idx->EnsureGraphBytes(graph_bytes_est));
        new_nbrs.reserve(selected.size());
        for (const uint32_t nbr : selected) {
          new_nbrs.push_back(nbr);
          auto& rev = idx->nodes_[nbr].neighbors[ul];
          if (rev.size() == rev.capacity()) {
            const size_t old_cap = rev.capacity();
            const size_t next_cap = old_cap == 0 ? 1 : old_cap * 2;
            graph_bytes_est += (next_cap - old_cap) * sizeof(uint32_t);
            RETURN_IF_FAIL(idx->EnsureGraphBytes(graph_bytes_est));
          }
          rev.push_back(new_id);
          if (rev.size() > max_links) {
            std::vector<std::pair<double, uint32_t>> scored;
            scored.reserve(rev.size());
            for (const uint32_t cand : rev) {
              scored.emplace_back(
                  idx->DistanceToNode(idx->nodes_[nbr].vec, cand, nullptr),
                  cand);
            }
            rev = idx->SelectNeighborsHeuristic(std::move(scored), max_links);
          }
        }
        curr = next_curr;
      }
      if (level > idx->max_level_) {
        idx->max_level_ = level;
        idx->entry_point_ = new_id;
      }
    }

    visited.stamps = {};
    decoded.clear();
    decoded.shrink_to_fit();
    scratch_charge.ReleaseAll();
    RETURN_IF_FAIL(idx->ReconcileMemoryCharge());
    return idx;
  } catch (const std::bad_alloc&) {
    return OomHnsw("out of memory while building HNSW index");
  }
}

Status HnswIndex::Search(std::string_view query_payload, size_t k,
                         size_t ef_search,
                         const std::function<bool(RowPosition)>& is_visible,
                         std::vector<HnswHit>* out_hits,
                         HnswSearchStats* stats) const {
  try {
    if (out_hits == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "HNSW search requires an output vector");
    }
    out_hits->clear();
    uint16_t q_dim = 0;
    std::vector<float> query;
    RETURN_IF_FAIL(DecodeVectorPayload(query_payload, &q_dim, &query));
    if (q_dim != dim_) {
      return StatusError(
          StatusCode::kInvalidArgument,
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
    GreedyDescend(query, max_level_, 0, curr, curr_dist, stats);

    auto ef = std::max({k, ef_search, static_cast<size_t>(params_.ef_search)});
    const size_t base_ef = std::max(ef, k);
    const size_t max_ef = base_ef > kMaxSize / 4
                              ? nodes_.size()
                              : std::min(nodes_.size(), base_ef * 4);
    std::vector<HnswHit> visible_hits;
    VisitedTable visited;
    visited.stamps.resize(nodes_.size(), 0);
    while (true) {
      const auto candidates =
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
  } catch (const std::bad_alloc&) {
    return OomHnsw("out of memory during HNSW search");
  }
}

Status HnswIndex::Serialize(std::string* out) const {
  if (out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "HNSW serialize requires an output string");
  }
  try {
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
  } catch (const std::bad_alloc&) {
    return OomHnsw("out of memory while serializing HNSW index");
  }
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
    return CorruptHnsw("corrupt HNSW header");
  }
  if (count > 0 && entry >= count) {
    return CorruptHnsw("HNSW entry_point out of range");
  }
  const size_t min_node_bytes = sizeof(page_id_t) + sizeof(slot_t) +
                                (static_cast<size_t>(dim) * sizeof(float)) +
                                (2 * sizeof(uint32_t));
  if (static_cast<size_t>(count) > data.size() / min_node_bytes) {
    return CorruptHnsw("HNSW node count exceeds remaining bytes");
  }
  try {
    auto idx = std::make_shared<HnswIndex>();
    idx->dim_ = dim;
    idx->params_ = params;
    idx->entry_point_ = entry;
    idx->max_level_ = max_lvl;
    RETURN_IF_FAIL(idx->PrepareGraphStorage(count));
    size_t tracked_bytes = idx->memory_charge_.Bytes();
    const auto charge_bytes = [&](size_t add) {
      tracked_bytes += add;
      return idx->EnsureGraphBytes(tracked_bytes);
    };

    for (uint32_t i = 0; i < count; ++i) {
      Node n;
      if (!ReadPod(&data, &n.pos.page_id) || !ReadPod(&data, &n.pos.slot)) {
        return CorruptHnsw("truncated HNSW node header");
      }
      if (data.size() < static_cast<size_t>(dim) * sizeof(uint32_t)) {
        return CorruptHnsw("truncated HNSW vector");
      }
      RETURN_IF_FAIL(charge_bytes(static_cast<size_t>(dim) * sizeof(float)));
      n.vec.resize(dim);
      for (uint16_t j = 0; j < dim; ++j) {
        uint32_t bits = 0;
        if (!ReadPod(&data, &bits)) {
          return CorruptHnsw("truncated HNSW vector");
        }
        n.vec[j] = std::bit_cast<float>(bits);
        if (!std::isfinite(n.vec[j])) {
          return CorruptHnsw("non-finite HNSW vector");
        }
      }
      if (IsZeroVector(n.vec)) {
        return CorruptHnsw("zero-norm HNSW vector");
      }
      uint32_t nlayers = 0;
      if (!ReadPod(&data, &nlayers) || nlayers == 0 || nlayers > max_lvl + 1 ||
          static_cast<size_t>(nlayers) > data.size() / sizeof(uint32_t)) {
        return CorruptHnsw("invalid HNSW layer count");
      }
      RETURN_IF_FAIL(charge_bytes(static_cast<size_t>(nlayers) *
                                  sizeof(std::vector<uint32_t>)));
      n.neighbors.resize(nlayers);
      for (uint32_t l = 0; l < nlayers; ++l) {
        uint32_t deg = 0;
        if (!ReadPod(&data, &deg) || deg > count ||
            static_cast<size_t>(deg) > data.size() / sizeof(uint32_t)) {
          return CorruptHnsw("invalid HNSW degree");
        }
        RETURN_IF_FAIL(
            charge_bytes(static_cast<size_t>(deg) * sizeof(uint32_t)));
        n.neighbors[l].resize(deg);
        for (uint32_t d = 0; d < deg; ++d) {
          uint32_t nbr = 0;
          if (!ReadPod(&data, &nbr) || nbr >= count) {
            return CorruptHnsw("HNSW neighbor id out of range");
          }
          n.neighbors[l][d] = nbr;
        }
      }
      if (!idx->indexed_positions_.try_emplace(n.pos, 1).second) {
        return CorruptHnsw("duplicate RowPosition in HNSW index");
      }
      idx->nodes_.push_back(std::move(n));
    }
    if (!data.empty()) {
      return CorruptHnsw("trailing bytes in HNSW index");
    }
    RETURN_IF_FAIL(idx->ReconcileMemoryCharge());
    return idx;
  } catch (const std::bad_alloc&) {
    return OomHnsw("out of memory while deserializing HNSW index");
  }
}

}  // namespace tinylamb
