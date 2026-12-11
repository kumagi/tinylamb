/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/rpt_transfer_graph.hpp"

#include <algorithm>
#include <limits>
#include <optional>
#include <queue>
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
  for (auto it = bfs_order.rbegin(); it != bfs_order.rend(); ++it) {
    const size_t u = *it;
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
  for (auto it = bfs_order.rbegin(); it != bfs_order.rend(); ++it) {
    const size_t u = *it;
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

}  // namespace tinylamb
