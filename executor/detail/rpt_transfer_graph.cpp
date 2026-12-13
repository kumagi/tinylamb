/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/rpt_transfer_graph.hpp"

#include <algorithm>
#include <limits>
#include <optional>
#include <queue>
#include <ranges>
#include <utility>

namespace tinylamb {

RptGraphSolveResult SolveRptTransferGraph(
    const std::vector<RptGraphNode>& nodes,
    const std::vector<RptGraphEdge>& edges,
    const RptGraphSolveOptions& options) {
  RptGraphSolveResult out;
  const size_t n = nodes.size();
  if (n < 2 || edges.empty()) {
    return out;
  }

  // 1. LargestRoot: pick the node with maximum estimated rows as single root.
  size_t root = 0;
  for (size_t i = 1; i < n; ++i) {
    if (nodes[i].est_rows > nodes[root].est_rows) {
      root = i;
    }
  }
  out.root_node = root;

  // Build adjacency list over component edges.
  struct AdjItem {
    size_t to;
    size_t edge_idx;
    bool forward_uv;  // true if edge.u -> edge.v
  };
  std::vector<std::vector<AdjItem>> adj(n);
  for (size_t ei = 0; ei < edges.size(); ++ei) {
    const RptGraphEdge& e = edges[ei];
    if (e.u >= n || e.v >= n || e.u == e.v || e.key_types.empty()) {
      continue;
    }
    adj[e.u].push_back(AdjItem{.to = e.v, .edge_idx = ei, .forward_uv = true});
    adj[e.v].push_back(AdjItem{.to = e.u, .edge_idx = ei, .forward_uv = false});
  }

  // 2. Spanning tree rooted at `root` (BFS ordering; breaks cycles safely).
  constexpr size_t kNoNode = std::numeric_limits<size_t>::max();
  std::vector<bool> visited(n, false);
  std::vector<size_t> parent(n, kNoNode);
  std::vector<size_t> parent_edge(n, kNoNode);
  std::vector<bool> parent_edge_u_is_child(n, true);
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

    // Prefer smaller / more selective neighbors first for deterministic trees.
    std::vector<AdjItem> neighbors = adj[cur];
    std::ranges::sort(neighbors, [&](const AdjItem& a, const AdjItem& b) {
      const RptGraphNode& na = nodes[a.to];
      const RptGraphNode& nb = nodes[b.to];
      if (na.has_selective_pred != nb.has_selective_pred) {
        return na.has_selective_pred > nb.has_selective_pred;
      }
      if (na.est_rows != nb.est_rows) {
        return na.est_rows < nb.est_rows;
      }
      return a.to < b.to;
    });
    for (const AdjItem& nb : neighbors) {
      if (visited[nb.to]) {
        continue;
      }
      visited[nb.to] = true;
      parent[nb.to] = cur;
      parent_edge[nb.to] = nb.edge_idx;
      // If `nb.forward_uv` is true, edge is (cur = u) -> (nb.to = v), so
      // child `nb.to` is `v` (`u_is_child == false`).
      parent_edge_u_is_child[nb.to] = !nb.forward_uv;
      children[cur].push_back(nb.to);
      q.push(nb.to);
    }
  }

  // 3. Bottom-up post-order (reverse BFS): compute Forward edges child ->
  // parent.
  std::vector<bool> subtree_pruned(n, false);
  std::vector<uint32_t> subtree_depth(n, 0);
  for (size_t i = 0; i < n; ++i) {
    subtree_pruned[i] = nodes[i].has_selective_pred;
  }

  std::vector<std::optional<RptSolvedEdge>> fwd_edge_for_child(n);
  std::vector<std::optional<RptSolvedEdge>> covered_fwd_candidate(n);
  std::vector<size_t> fwd_pruning_children_count(n, 0);
  std::vector<size_t> sole_fwd_pruning_child(n, kNoNode);

  size_t emitted_in_comp = 0;
  for (unsigned long u : std::ranges::reverse_view(bfs_order)) {
    if (u == root || parent[u] == kNoNode) {
      continue;
    }
    if (emitted_in_comp >= options.max_edges_per_component) {
      break;
    }
    const size_t p = parent[u];
    const RptGraphNode& src_node = nodes[u];
    const RptGraphNode& dst_node = nodes[p];
    if (!src_node.eligible_src || !dst_node.eligible_dst) {
      continue;
    }
    const size_t ge_idx = parent_edge[u];
    const RptGraphEdge& ge = edges[ge_idx];
    const bool u_is_src = parent_edge_u_is_child[u];

    const bool materially_smaller =
        src_node.est_rows > 0 &&
        src_node.est_rows * options.min_reduction_ratio <= dst_node.est_rows;
    if (!subtree_pruned[u] && !materially_smaller) {
      ++out.edges_pruned_unselective;
      continue;
    }

    const bool can_piggyback =
        u_is_src ? ge.can_piggyback_u_to_v : ge.can_piggyback_v_to_u;
    const bool covered_by_df = u_is_src ? ge.covered_by_existing_df_u_to_v
                                        : ge.covered_by_existing_df_v_to_u;

    RptSolvedEdge solved;
    solved.src_node = u;
    solved.dst_node = p;
    solved.graph_edge_idx = ge_idx;
    solved.u_is_src = u_is_src;
    solved.src_key_slots = u_is_src ? ge.u_slots : ge.v_slots;
    solved.dst_key_slots = u_is_src ? ge.v_slots : ge.u_slots;
    solved.key_types = ge.key_types;
    solved.src_est_rows = src_node.est_rows;
    solved.dst_est_rows = dst_node.est_rows;
    solved.hop_depth = subtree_depth[u] + 1;
    solved.direction = RptTransferDirection::kForward;

    if (covered_by_df && subtree_depth[u] == 0) {
      covered_fwd_candidate[u] = std::move(solved);
      subtree_pruned[p] = true;
      subtree_depth[p] = std::max(subtree_depth[p], uint32_t{1});
      ++fwd_pruning_children_count[p];
      sole_fwd_pruning_child[p] = u;
      continue;
    }

    if (!can_piggyback && src_node.est_rows > options.max_standalone_src_rows) {
      continue;
    }
    solved.piggyback = can_piggyback;

    fwd_edge_for_child[u] = std::move(solved);
    ++emitted_in_comp;
    subtree_pruned[p] = true;
    subtree_depth[p] = std::max(subtree_depth[p], subtree_depth[u] + 1);
    ++fwd_pruning_children_count[p];
    sole_fwd_pruning_child[p] = u;
  }

  // 4. Backward pass (top-down BFS from LargestRoot -> children) with No-Echo.
  std::vector<RptSolvedEdge> bwd_edges;
  std::vector<bool> bwd_pruned(n, false);
  std::vector<uint32_t> bwd_depth(n, 0);
  std::vector<bool> needs_standalone_inputs(n, false);
  if (options.enable_backward) {
    for (const size_t p : bfs_order) {
      if (emitted_in_comp >= options.max_edges_per_component) {
        break;
      }
      const RptGraphNode& src_node = nodes[p];
      if (!src_node.eligible_src ||
          src_node.est_rows > options.max_backward_src_rows) {
        continue;
      }
      for (const size_t u : children[p]) {
        if (emitted_in_comp >= options.max_edges_per_component) {
          break;
        }
        const bool pruned_outside_u = src_node.has_selective_pred ||
                                      bwd_pruned[p] ||
                                      fwd_pruning_children_count[p] >= 2 ||
                                      (fwd_pruning_children_count[p] == 1 &&
                                       sole_fwd_pruning_child[p] != u);
        if (!pruned_outside_u) {
          continue;
        }
        const RptGraphNode& dst_node = nodes[u];
        if (!dst_node.eligible_dst ||
            dst_node.est_rows < options.min_backward_dst_rows) {
          continue;
        }
        const size_t ge_idx = parent_edge[u];
        const RptGraphEdge& ge = edges[ge_idx];
        const bool u_is_src = !parent_edge_u_is_child[u];

        RptSolvedEdge bwd;
        bwd.src_node = p;
        bwd.dst_node = u;
        bwd.graph_edge_idx = ge_idx;
        bwd.u_is_src = u_is_src;
        bwd.src_key_slots = u_is_src ? ge.u_slots : ge.v_slots;
        bwd.dst_key_slots = u_is_src ? ge.v_slots : ge.u_slots;
        bwd.key_types = ge.key_types;
        bwd.piggyback = false;
        bwd.src_est_rows = src_node.est_rows;
        bwd.dst_est_rows = dst_node.est_rows;
        bwd.hop_depth = bwd_depth[p] + 1;
        bwd.direction = RptTransferDirection::kBackward;

        bwd_edges.push_back(std::move(bwd));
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
  x ^= 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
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
      const size_t w = static_cast<size_t>(h) & mask_;
      const uint64_t b1 = uint64_t{1} << ((h >> 32) & 63U);
      const uint64_t b2 = uint64_t{1} << ((h >> 38) & 63U);
      const uint64_t b3 = uint64_t{1} << ((h >> 44) & 63U);
      words_[w] |= (b1 | b2 | b3);
    }
  }

  [[nodiscard]] bool MayContain(uint64_t key) const noexcept {
    if (words_.empty()) {
      return false;
    }
    const uint64_t h = RptMix64(key);
    const uint64_t word = words_[static_cast<size_t>(h) & mask_];
    const uint64_t mask = (uint64_t{1} << ((h >> 32) & 63U)) |
                          (uint64_t{1} << ((h >> 38) & 63U)) |
                          (uint64_t{1} << ((h >> 44) & 63U));
    return (word & mask) == mask;
  }

 private:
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
    size_t block_tested{0};
    size_t block_pass{0};
    double last_pass_rate{0.0};
    size_t cooldown_remaining{0};
    bool active{true};
    bool resampling{false};
    bool ever_aborted{false};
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

    if (!options.enable_dynamic_adaptation) {
      const PendingFilter& f = filters[0];
      const auto& dst_col = relations[dst].key_columns[f.dst_slot];
      for (uint32_t r : dst_rows) {
        ++res.probe_checks_performed;
        if (f.bloom.MayContain(dst_col[r])) {
          next_rows.push_back(r);
        }
      }
      res.surviving_rows[dst].swap(next_rows);
      ei = group_end;
      continue;
    }

    const size_t block_size = std::max<size_t>(1U, options.probe_sample_rows);
    const size_t cooldown_blocks =
        std::max<size_t>(1U, options.cooldown_blocks);
    const double max_pass = std::clamp(options.max_useful_pass_rate, 0.01, 1.0);
    const double reengage_pass =
        options.reengage_pass_rate <= max_pass
            ? std::clamp(options.reengage_pass_rate, 0.0, max_pass)
            : std::max(0.0, max_pass - 0.05);

    std::vector<size_t> active_order(filters.size());
    for (size_t fi = 0; fi < filters.size(); ++fi) {
      active_order[fi] = fi;
    }
    std::vector<size_t> resample_indices;
    resample_indices.reserve(filters.size());

    for (size_t blk_begin = 0; blk_begin < dst_rows.size();) {
      const size_t blk_end = std::min(dst_rows.size(), blk_begin + block_size);
      const size_t blk_len = blk_end - blk_begin;

      resample_indices.clear();
      size_t pure_bypassed = 0;
      for (size_t fi = 0; fi < filters.size(); ++fi) {
        filters[fi].block_tested = 0;
        filters[fi].block_pass = 0;
        if (!filters[fi].active) {
          if (filters[fi].resampling) {
            resample_indices.push_back(fi);
          } else {
            ++pure_bypassed;
          }
        }
      }
      res.probe_checks_saved += blk_len * pure_bypassed;

      if (blk_begin == 0) {
        // Initial block: measure every filter cleanly across the first block.
        for (size_t i = blk_begin; i < blk_end; ++i) {
          const uint32_t r = dst_rows[i];
          bool keep = true;
          for (PendingFilter& f : filters) {
            ++res.probe_checks_performed;
            ++f.block_tested;
            if (f.bloom.MayContain(relations[dst].key_columns[f.dst_slot][r])) {
              ++f.block_pass;
            } else {
              keep = false;
            }
          }
          if (keep) {
            next_rows.push_back(r);
          }
        }
      } else if (active_order.empty() && resample_indices.empty()) {
        next_rows.insert(
            next_rows.end(),
            dst_rows.begin() + static_cast<std::ptrdiff_t>(blk_begin),
            dst_rows.begin() + static_cast<std::ptrdiff_t>(blk_end));
      } else if (active_order.size() == 1 && resample_indices.empty()) {
        PendingFilter& f0 = filters[active_order[0]];
        const auto& col0 = relations[dst].key_columns[f0.dst_slot];
        size_t passed = 0;
        for (size_t i = blk_begin; i < blk_end; ++i) {
          const uint32_t r = dst_rows[i];
          if (f0.bloom.MayContain(col0[r])) {
            ++passed;
            next_rows.push_back(r);
          }
        }
        res.probe_checks_performed += blk_len;
        f0.block_tested = blk_len;
        f0.block_pass = passed;
      } else {
        const size_t num_active = active_order.size();
        for (size_t i = blk_begin; i < blk_end; ++i) {
          const uint32_t r = dst_rows[i];
          bool keep = true;
          for (size_t ai = 0; ai < num_active; ++ai) {
            PendingFilter& f = filters[active_order[ai]];
            ++res.probe_checks_performed;
            ++f.block_tested;
            if (f.bloom.MayContain(relations[dst].key_columns[f.dst_slot][r])) {
              ++f.block_pass;
            } else {
              keep = false;
              res.probe_checks_saved +=
                  (num_active - 1 - ai) + resample_indices.size();
              break;
            }
          }
          if (keep && !resample_indices.empty()) {
            for (size_t ri = 0; ri < resample_indices.size(); ++ri) {
              PendingFilter& rf = filters[resample_indices[ri]];
              ++res.probe_checks_performed;
              ++rf.block_tested;
              if (rf.bloom.MayContain(
                      relations[dst].key_columns[rf.dst_slot][r])) {
                ++rf.block_pass;
              } else {
                keep = false;
                res.probe_checks_saved += (resample_indices.size() - 1 - ri);
                break;
              }
            }
          }
          if (keep) {
            next_rows.push_back(r);
          }
        }
      }

      if (blk_end < dst_rows.size()) {
        active_order.clear();
        for (size_t fi = 0; fi < filters.size(); ++fi) {
          PendingFilter& f = filters[fi];
          if (f.active) {
            if (f.block_tested >= 64 || blk_begin == 0) {
              f.last_pass_rate = static_cast<double>(f.block_pass) /
                                 static_cast<double>(f.block_tested);
              if (f.last_pass_rate > max_pass) {
                f.active = false;
                f.resampling = false;
                f.cooldown_remaining = cooldown_blocks;
                ++res.filter_state_transitions;
                if (!f.ever_aborted) {
                  f.ever_aborted = true;
                  ++res.filters_aborted_unselective;
                }
                continue;
              }
            }
            active_order.push_back(fi);
          } else if (f.resampling) {
            f.resampling = false;
            if (f.block_tested > 0) {
              f.last_pass_rate = static_cast<double>(f.block_pass) /
                                 static_cast<double>(f.block_tested);
              if (f.last_pass_rate <= reengage_pass) {
                f.active = true;
                ++res.filters_reengaged;
                ++res.filter_state_transitions;
                active_order.push_back(fi);
                continue;
              }
            }
            f.cooldown_remaining = cooldown_blocks;
          } else {
            if (f.cooldown_remaining > 1) {
              --f.cooldown_remaining;
            } else {
              f.cooldown_remaining = 0;
              f.resampling = true;
            }
          }
        }
        std::sort(
            active_order.begin(), active_order.end(), [&](size_t a, size_t b) {
              return filters[a].last_pass_rate < filters[b].last_pass_rate;
            });
      }

      blk_begin = blk_end;
    }

    res.surviving_rows[dst].swap(next_rows);
    ei = group_end;
  }

  return res;
}

}  // namespace tinylamb
