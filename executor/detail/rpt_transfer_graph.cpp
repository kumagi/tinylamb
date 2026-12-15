/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/rpt_transfer_graph.hpp"

#include <algorithm>
#include <limits>
#include <optional>
#include <queue>
#include <ranges>
#include <utility>

#include "common/hash.hpp"

namespace tinylamb {

namespace {
RptSolvedEdge MakeSolvedEdge(size_t src, size_t dst, size_t ge_idx,
                             bool u_is_src, const RptGraphEdge& ge,
                             size_t src_rows, size_t dst_rows, uint32_t depth,
                             RptTransferDirection dir, bool piggyback) {
  return RptSolvedEdge{
      .src_node = src,
      .dst_node = dst,
      .graph_edge_idx = ge_idx,
      .u_is_src = u_is_src,
      .src_key_slots = u_is_src ? ge.u_slots : ge.v_slots,
      .dst_key_slots = u_is_src ? ge.v_slots : ge.u_slots,
      .key_types = ge.key_types,
      .piggyback = piggyback,
      .src_est_rows = src_rows,
      .dst_est_rows = dst_rows,
      .hop_depth = depth,
      .direction = dir,
  };
}
}  // namespace

RptGraphSolveResult SolveRptTransferGraph(
    const std::vector<RptGraphNode>& nodes,
    const std::vector<RptGraphEdge>& edges,
    const RptGraphSolveOptions& options) {
  RptGraphSolveResult out;
  const size_t n = nodes.size();
  if (n < 2 || edges.empty()) {
    return out;
  }
  size_t root = 0;
  for (size_t i = 1; i < n; ++i) {
    if (nodes[i].est_rows > nodes[root].est_rows) {
      root = i;
    }
  }
  out.root_node = root;

  struct AdjItem {
    size_t to;
    size_t edge_idx;
    bool forward_uv;
  };
  std::vector<std::vector<AdjItem>> adj(n);
  for (size_t ei = 0; ei < edges.size(); ++ei) {
    const RptGraphEdge& e = edges[ei];
    if (e.u < n && e.v < n && e.u != e.v && !e.key_types.empty()) {
      adj[e.u].push_back({e.v, ei, true});
      adj[e.v].push_back({e.u, ei, false});
    }
  }

  constexpr size_t kNoNode = std::numeric_limits<size_t>::max();
  std::vector<bool> visited(n, false);
  std::vector<size_t> parent(n, kNoNode), parent_edge(n, kNoNode),
      sole_fwd_child(n, kNoNode), fwd_pruning_children(n, 0);
  std::vector<bool> parent_edge_u_is_child(n, true), subtree_pruned(n, false);
  std::vector<std::vector<size_t>> children(n);
  std::vector<size_t> bfs_order;
  bfs_order.reserve(n);

  std::queue<size_t> q;
  visited[root] = true;
  q.push(root);
  while (!q.empty()) {
    const size_t cur = q.front();
    q.pop();
    bfs_order.push_back(cur);
    std::vector<AdjItem> neighbors = adj[cur];
    std::ranges::sort(neighbors, [&](const AdjItem& a, const AdjItem& b) {
      const auto &na = nodes[a.to], &nb = nodes[b.to];
      return std::tie(nb.has_selective_pred, na.est_rows, a.to) <
             std::tie(na.has_selective_pred, nb.est_rows, b.to);
    });
    for (const AdjItem& nb : neighbors) {
      if (visited[nb.to]) {
        continue;
      }
      visited[nb.to] = true;
      parent[nb.to] = cur;
      parent_edge[nb.to] = nb.edge_idx;
      parent_edge_u_is_child[nb.to] = !nb.forward_uv;
      children[cur].push_back(nb.to);
      q.push(nb.to);
    }
  }

  std::vector<uint32_t> subtree_depth(n, 0);
  for (size_t i = 0; i < n; ++i) {
    subtree_pruned[i] = nodes[i].has_selective_pred;
  }
  std::vector<std::optional<RptSolvedEdge>> fwd_edge_for_child(n),
      covered_fwd_candidate(n);

  size_t emitted_in_comp = 0;
  for (unsigned long u : std::ranges::reverse_view(bfs_order)) {
    if (u == root || parent[u] == kNoNode) {
      continue;
    }
    if (emitted_in_comp >= options.max_edges_per_component) {
      break;
    }
    const size_t p = parent[u];
    const auto& src_node = nodes[u];
    const auto& dst_node = nodes[p];
    if (!src_node.eligible_src || !dst_node.eligible_dst) {
      continue;
    }
    const size_t ge_idx = parent_edge[u];
    const RptGraphEdge& ge = edges[ge_idx];
    const bool u_is_src = parent_edge_u_is_child[u];
    const bool smaller =
        src_node.est_rows > 0 &&
        src_node.est_rows * options.min_reduction_ratio <= dst_node.est_rows;
    if (!subtree_pruned[u] && !smaller) {
      ++out.edges_pruned_unselective;
      continue;
    }
    const bool can_piggyback =
        u_is_src ? ge.can_piggyback_u_to_v : ge.can_piggyback_v_to_u;
    const bool covered_by_df = u_is_src ? ge.covered_by_existing_df_u_to_v
                                        : ge.covered_by_existing_df_v_to_u;
    RptSolvedEdge solved = MakeSolvedEdge(
        u, p, ge_idx, u_is_src, ge, src_node.est_rows, dst_node.est_rows,
        subtree_depth[u] + 1, RptTransferDirection::kForward, false);
    auto mark_pruning = [&](uint32_t depth) {
      subtree_pruned[p] = true;
      subtree_depth[p] = std::max(subtree_depth[p], depth);
      ++fwd_pruning_children[p];
      sole_fwd_child[p] = u;
    };
    if (covered_by_df && subtree_depth[u] == 0) {
      covered_fwd_candidate[u] = std::move(solved);
      mark_pruning(1);
      continue;
    }
    if (!can_piggyback && src_node.est_rows > options.max_standalone_src_rows) {
      continue;
    }
    solved.piggyback = can_piggyback;
    fwd_edge_for_child[u] = std::move(solved);
    ++emitted_in_comp;
    mark_pruning(subtree_depth[u] + 1);
  }

  std::vector<RptSolvedEdge> bwd_edges;
  std::vector<bool> bwd_pruned(n, false), needs_standalone_inputs(n, false);
  std::vector<uint32_t> bwd_depth(n, 0);
  if (options.enable_backward) {
    for (const size_t p : bfs_order) {
      if (emitted_in_comp >= options.max_edges_per_component) {
        break;
      }
      const auto& src_node = nodes[p];
      if (!src_node.eligible_src ||
          src_node.est_rows > options.max_backward_src_rows) {
        continue;
      }
      for (const size_t u : children[p]) {
        if (emitted_in_comp >= options.max_edges_per_component) {
          break;
        }
        const bool pruned_outside_u =
            src_node.has_selective_pred || bwd_pruned[p] ||
            fwd_pruning_children[p] >= 2 ||
            (fwd_pruning_children[p] == 1 && sole_fwd_child[p] != u);
        if (!pruned_outside_u) {
          continue;
        }
        const auto& dst_node = nodes[u];
        if (!dst_node.eligible_dst ||
            dst_node.est_rows < options.min_backward_dst_rows) {
          continue;
        }
        const size_t ge_idx = parent_edge[u];
        bwd_edges.push_back(MakeSolvedEdge(
            p, u, ge_idx, !parent_edge_u_is_child[u], edges[ge_idx],
            src_node.est_rows, dst_node.est_rows, bwd_depth[p] + 1,
            RptTransferDirection::kBackward, false));
        ++emitted_in_comp;
        bwd_pruned[u] = true;
        bwd_depth[u] = bwd_depth[p] + 1;
        needs_standalone_inputs[p] = true;
      }
    }
  }

  // 5. Standalone promotion for Forward inputs of any standalone Forward or
  // Backward source (e.g. region -> nation -> customer in TPC-H Q5).
  for (size_t u = 0; u < n; ++u) {
    if (fwd_edge_for_child[u].has_value() &&
        !fwd_edge_for_child[u]->piggyback) {
      needs_standalone_inputs[u] = true;
    }
  }
  for (const size_t p : bfs_order) {
    if (!needs_standalone_inputs[p]) {
      continue;
    }
    for (const size_t c : children[p]) {
      if (fwd_edge_for_child[c].has_value()) {
        if (fwd_edge_for_child[c]->piggyback) {
          if (nodes[c].est_rows <= options.max_standalone_src_rows) {
            fwd_edge_for_child[c]->piggyback = false;
            needs_standalone_inputs[c] = true;
          }
        } else {
          needs_standalone_inputs[c] = true;
        }
      } else if (covered_fwd_candidate[c].has_value() &&
                 nodes[c].est_rows <= options.max_standalone_src_rows &&
                 emitted_in_comp < options.max_edges_per_component) {
        fwd_edge_for_child[c] = std::move(covered_fwd_candidate[c]);
        fwd_edge_for_child[c]->piggyback = false;
        ++emitted_in_comp;
        needs_standalone_inputs[c] = true;
      }
    }
  }

  // 6. Emit Forward edges bottom-up, then Backward edges top-down.
  for (unsigned long u : std::ranges::reverse_view(bfs_order)) {
    if (fwd_edge_for_child[u].has_value()) {
      out.edges.push_back(std::move(*fwd_edge_for_child[u]));
      ++out.forward_edges;
    }
  }
  for (RptSolvedEdge& bwd : bwd_edges) {
    out.edges.push_back(std::move(bwd));
    ++out.backward_edges;
  }
  return out;
}

namespace {

inline uint64_t RptMix64(uint64_t x) noexcept {
  return SplitMix64Finalizer(x ^ 0x9e3779b97f4a7c15ULL);
}

class RptBlockedBloom {
 public:
  void Build(const std::vector<uint64_t>& keys,
             const std::vector<uint32_t>& active_rows) {
    if (active_rows.empty()) {
      words_.clear();
      mask_ = 0;
      return;
    }
    const size_t target_bits = std::max<size_t>(active_rows.size() * 10, 1024);
    size_t num_words = 16;
    while (num_words * 64 < target_bits) {
      num_words <<= 1;
    }
    words_.assign(num_words, 0ULL);
    mask_ = num_words - 1;
    for (uint32_t r : active_rows) {
      const uint64_t h = RptMix64(keys[r]);
      words_[static_cast<size_t>(h) & mask_] |= MaskBits(h);
    }
  }

  [[nodiscard]] bool MayContain(uint64_t key) const noexcept {
    if (words_.empty()) {
      return false;
    }
    const uint64_t h = RptMix64(key);
    const uint64_t bits = MaskBits(h);
    return (words_[static_cast<size_t>(h) & mask_] & bits) == bits;
  }

 private:
  static uint64_t MaskBits(uint64_t h) noexcept {
    return (uint64_t{1} << ((h >> 32) & 63U)) |
           (uint64_t{1} << ((h >> 38) & 63U)) |
           (uint64_t{1} << ((h >> 44) & 63U));
  }

  size_t mask_{0};
  std::vector<uint64_t> words_;
};

}  // namespace

RptDynamicResult ExecuteDynamicRpt(
    const std::vector<RptRelationColumnar>& relations,
    const RptGraphSolveResult& plan, const RptDynamicOptions& options) {
  RptDynamicResult res;
  const size_t n = relations.size();
  res.surviving_rows.resize(n);
  for (size_t i = 0; i < n; ++i) {
    if (!relations[i].active_rows.empty()) {
      res.surviving_rows[i] = relations[i].active_rows;
    } else {
      res.surviving_rows[i].resize(relations[i].num_rows);
      for (size_t r = 0; r < relations[i].num_rows; ++r) {
        res.surviving_rows[i][r] = static_cast<uint32_t>(r);
      }
    }
  }

  if (plan.edges.empty()) {
    return res;
  }

  struct PendingFilter {
    size_t dst_slot{0};
    RptBlockedBloom bloom;
    size_t src_rows{0};
    size_t sample_pass{0};
    bool active{true};
  };

  size_t ei = 0;
  while (ei < plan.edges.size()) {
    const size_t dst = plan.edges[ei].dst_node;
    const RptTransferDirection dir = plan.edges[ei].direction;
    size_t group_end = ei + 1;
    if (options.enable_dynamic_adaptation) {
      while (group_end < plan.edges.size() &&
             plan.edges[group_end].dst_node == dst &&
             plan.edges[group_end].direction == dir) {
        ++group_end;
      }
    }

    if (dst >= n || res.surviving_rows[dst].empty()) {
      res.filters_skipped_empty += (group_end - ei);
      ei = group_end;
      continue;
    }

    std::vector<PendingFilter> filters;
    filters.reserve(group_end - ei);
    bool any_src_empty = false;
    for (size_t k = ei; k < group_end; ++k) {
      const RptSolvedEdge& e = plan.edges[k];
      if (e.src_node >= n || e.src_key_slots.empty() ||
          e.dst_key_slots.empty()) {
        continue;
      }
      const auto& src_active = res.surviving_rows[e.src_node];
      if (src_active.empty()) {
        any_src_empty = true;
        ++res.filters_skipped_empty;
        if (options.enable_dynamic_adaptation) {
          break;
        }
        continue;
      }
      const size_t src_slot = e.src_key_slots[0];
      const size_t dst_slot = e.dst_key_slots[0];
      if (src_slot >= relations[e.src_node].key_columns.size() ||
          dst_slot >= relations[dst].key_columns.size()) {
        continue;
      }
      PendingFilter pf;
      pf.dst_slot = dst_slot;
      pf.src_rows = src_active.size();
      pf.bloom.Build(relations[e.src_node].key_columns[src_slot], src_active);
      ++res.filters_built;
      filters.push_back(std::move(pf));
    }

    if (any_src_empty) {
      res.surviving_rows[dst].clear();
      ei = group_end;
      continue;
    }
    if (filters.empty()) {
      ei = group_end;
      continue;
    }

    const auto& dst_rows = res.surviving_rows[dst];
    std::vector<uint32_t> next_rows;
    next_rows.reserve(dst_rows.size());
    size_t sample_n = 0;
    std::vector<size_t> active_order;
    if (!options.enable_dynamic_adaptation) {
      active_order.push_back(0);
    } else {
      sample_n = std::min(dst_rows.size(), options.probe_sample_rows);
      for (size_t i = 0; i < sample_n; ++i) {
        const uint32_t r = dst_rows[i];
        bool keep = true;
        for (PendingFilter& f : filters) {
          ++res.probe_checks_performed;
          if (f.bloom.MayContain(relations[dst].key_columns[f.dst_slot][r])) {
            ++f.sample_pass;
          } else {
            keep = false;
          }
        }
        if (keep) {
          next_rows.push_back(r);
        }
      }
      if (sample_n < dst_rows.size()) {
        active_order.reserve(filters.size());
        const size_t rem = dst_rows.size() - sample_n;
        for (size_t fi = 0; fi < filters.size(); ++fi) {
          const double rate = static_cast<double>(filters[fi].sample_pass) /
                              static_cast<double>(sample_n);
          if (rate > options.max_useful_pass_rate) {
            filters[fi].active = false;
            ++res.filters_aborted_unselective;
            res.probe_checks_saved += rem;
          } else {
            active_order.push_back(fi);
          }
        }
        std::sort(active_order.begin(), active_order.end(),
                  [&](size_t a, size_t b) {
                    return filters[a].sample_pass < filters[b].sample_pass;
                  });
      }
    }
    if (sample_n < dst_rows.size()) {
      if (active_order.empty()) {
        next_rows.insert(
            next_rows.end(),
            dst_rows.begin() + static_cast<std::ptrdiff_t>(sample_n),
            dst_rows.end());
      } else {
        const size_t n_act = active_order.size();
        for (size_t i = sample_n; i < dst_rows.size(); ++i) {
          const uint32_t r = dst_rows[i];
          bool keep = true;
          for (size_t ai = 0; ai < n_act; ++ai) {
            const PendingFilter& f = filters[active_order[ai]];
            ++res.probe_checks_performed;
            if (!f.bloom.MayContain(
                    relations[dst].key_columns[f.dst_slot][r])) {
              keep = false;
              res.probe_checks_saved += (n_act - 1 - ai);
              break;
            }
          }
          if (keep) {
            next_rows.push_back(r);
          }
        }
      }
    }
    res.surviving_rows[dst].swap(next_rows);
    ei = group_end;
  }

  return res;
}

}  // namespace tinylamb
