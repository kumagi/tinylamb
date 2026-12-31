/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/rpt_transfer_graph.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <functional>
#include <limits>
#include <optional>
#include <queue>
#include <ranges>
#include <tuple>
#include <utility>

#include "executor/detail/cost_model.hpp"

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

bool MeetsRatio(size_t src_rows, size_t dst_rows, size_t ratio) noexcept {
  if (src_rows == 0 || ratio == 0) {
    return false;
  }
  return src_rows <= dst_rows / ratio;
}

double EstimatedSplitBlockBloomFpr(size_t distinct_keys,
                                   size_t budget_bytes) noexcept {
  constexpr size_t kBlockBytes = kMinRptBloomBytes;
  if (budget_bytes == 0 || distinct_keys == 0) {
    return 0.0;
  }
  const size_t blocks = budget_bytes / kBlockBytes;
  if (blocks == 0) {
    return 1.0;
  }
  const size_t usable_bytes = std::bit_floor(blocks) * kBlockBytes;
  const double total_bits = static_cast<double>(usable_bytes) * 8.0;
  const double fill =
      -std::expm1((-8.0 * static_cast<double>(distinct_keys)) / total_bits);
  const double f2 = fill * fill;
  const double f4 = f2 * f2;
  return f4 * f4;
}

size_t ResolveEdgeNdv(const RptGraphNode& node, size_t edge_ndv) noexcept {
  return edge_ndv > 0 ? edge_ndv : node.est_ndv;
}

struct TransferEval {
  bool allowed{false};
  bool has_ndv{false};
  double reduction{0.0};
};

// Approximate fraction of a full hash-table build row spent hashing and
// inserting one distinct key into a standalone split-block Bloom filter
// (1.5 / 6.0 == 0.25 sequential-row-scan units).
constexpr double kRfBuildCostPerKey =
    cost_model::kDefaultWeights.hash_build_row / 6.0;

// Applies an estimated fractional reduction to a node's live row estimate while
// keeping originally nonzero estimates >= 1 and zero (unknown) estimates at 0.
size_t ApplyRowReduction(size_t rows, double reduction) noexcept {
  if (rows == 0 || reduction <= 0.0) {
    return rows;
  }
  const double keep = std::clamp(1.0 - reduction, 0.0, 1.0);
  const double scaled = std::round(static_cast<double>(rows) * keep);
  if (!std::isfinite(scaled) || scaled < 1.0) {
    return 1;
  }
  if (scaled >= static_cast<double>(rows) ||
      scaled >= static_cast<double>(std::numeric_limits<size_t>::max())) {
    return rows;
  }
  return static_cast<size_t>(scaled);
}

// Estimates fractional destination reduction when both NDVs are known (0.0
// otherwise), clamping src_ndv to the source's current live row count.
double EstimateNdvReduction(size_t live_src_rows, size_t src_ndv,
                            size_t dst_ndv, size_t bloom_budget_bytes,
                            bool* has_ndv_out = nullptr) noexcept {
  const size_t eff_src_ndv = (src_ndv > 0 && live_src_rows > 0)
                                 ? std::min(src_ndv, live_src_rows)
                                 : src_ndv;
  if (eff_src_ndv == 0 || dst_ndv == 0) {
    if (has_ndv_out != nullptr) *has_ndv_out = false;
    return 0.0;
  }
  if (has_ndv_out != nullptr) *has_ndv_out = true;
  const double fpr =
      EstimatedSplitBlockBloomFpr(eff_src_ndv, bloom_budget_bytes);
  const double raw_pass = std::min(
      1.0, static_cast<double>(eff_src_ndv) / static_cast<double>(dst_ndv));
  const double eff_pass = raw_pass + ((1.0 - raw_pass) * fpr);
  return std::max(0.0, 1.0 - eff_pass);
}

// `scan_rows` is the base source scan size (a standalone pre-scan still reads
// the base table), while `live_src_rows` and `dst_rows` reflect sequential
// reductions from already-scheduled transfers (bounding distinct keys, Bloom
// FPR, filter build cost, and remaining downstream savings).
TransferEval EvaluateStandaloneTransfer(size_t scan_rows, size_t live_src_rows,
                                        size_t dst_rows, size_t src_ndv,
                                        size_t dst_ndv, size_t legacy_cap,
                                        const RptGraphSolveOptions& opt,
                                        bool is_cycle,
                                        size_t extra_scan_rows = 0,
                                        size_t downstream_rows = 0) noexcept {
  TransferEval ev;
  if (legacy_cap != 0 && scan_rows > legacy_cap) {
    return ev;
  }
  const size_t eff_src_ndv = (src_ndv > 0 && live_src_rows > 0)
                                 ? std::min(src_ndv, live_src_rows)
                                 : src_ndv;
  const size_t eff_keys = eff_src_ndv > 0 ? eff_src_ndv : live_src_rows;
  const double fpr =
      EstimatedSplitBlockBloomFpr(eff_keys, opt.bloom_budget_bytes);
  if (opt.bloom_budget_bytes > 0 && eff_keys > 0 && fpr > opt.max_bloom_fpr) {
    return ev;
  }
  if (eff_src_ndv > 0 && dst_ndv > 0) {
    ev.has_ndv = true;
    const double raw_pass = std::min(
        1.0, static_cast<double>(eff_src_ndv) / static_cast<double>(dst_ndv));
    const double eff_pass = raw_pass + ((1.0 - raw_pass) * fpr);
    ev.reduction = 1.0 - eff_pass;
    if (ev.reduction <= 0.0) {
      return ev;
    }
    if (is_cycle && ev.reduction < opt.min_cycle_reduction) {
      return ev;
    }
    // R7a ROI gate: scan(src) + build(rf) < (1 - sel) * downstream(dst).
    const size_t eff_dst = downstream_rows > 0 ? downstream_rows : dst_rows;
    if (scan_rows > 0 && eff_dst > 0) {
      const double saved = static_cast<double>(eff_dst) * ev.reduction *
                           cost_model::kDefaultWeights.hash_probe_row;
      const double scan_cost = (static_cast<double>(scan_rows) +
                                static_cast<double>(extra_scan_rows)) *
                               cost_model::kDefaultWeights.seq_row_scan *
                               opt.standalone_scan_cost_factor;
      const double build_cost =
          static_cast<double>(eff_keys) * kRfBuildCostPerKey;
      if (scan_cost + build_cost >= saved) {
        return ev;
      }
    }
  }
  ev.allowed = true;
  return ev;
}

bool HasPair(const std::vector<std::pair<size_t, size_t>>& pairs, size_t src,
             size_t dst) noexcept {
  for (const auto& [s, d] : pairs) {
    if (s == src && d == dst) {
      return true;
    }
  }
  return false;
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
  std::vector<size_t> comp_of(n, kNoNode);
  std::vector<size_t> parent(n, kNoNode);
  std::vector<size_t> parent_edge(n, kNoNode);
  std::vector<size_t> sole_fwd_child(n, kNoNode);
  std::vector<size_t> fwd_pruning_children(n, 0);
  std::vector<bool> parent_edge_u_is_child(n, true);
  std::vector<bool> subtree_pruned(n, false);
  std::vector<bool> bwd_pruned(n, false);
  std::vector<bool> needs_standalone_inputs(n, false);
  std::vector<bool> in_tree(edges.size(), false);
  std::vector<uint32_t> subtree_depth(n, 0);
  std::vector<uint32_t> bwd_depth(n, 0);
  std::vector<std::vector<size_t>> children(n);
  std::vector<std::optional<RptSolvedEdge>> fwd_edge_for_child(n);
  std::vector<std::optional<RptSolvedEdge>> covered_fwd_candidate(n);
  std::vector<size_t> cur_rows(n, 0);
  for (size_t i = 0; i < n; ++i) {
    subtree_pruned[i] = nodes[i].has_selective_pred;
    cur_rows[i] = nodes[i].est_rows;
  }

  size_t next_cid = 0;
  while (true) {
    // Pick the unvisited node with largest est_rows that participates in at
    // least one valid edge (tie-break by lowest index).
    size_t root = kNoNode;
    for (size_t i = 0; i < n; ++i) {
      if (comp_of[i] != kNoNode || adj[i].empty()) {
        continue;
      }
      if (root == kNoNode || nodes[i].est_rows > nodes[root].est_rows) {
        root = i;
      }
    }
    if (root == kNoNode) {
      break;
    }
    const size_t cid = next_cid++;

    // Build a weighted spanning tree rooted at `root` (Prim's algorithm),
    // preferring forward-permitted, low-pass-rate (most selective), and
    // zero-extra-scan (piggyback / existing DF) edges toward the root.
    struct PrimCand {
      uint8_t dir_penalty{0};
      double weight{1.0};
      bool not_free{true};
      bool not_selective{true};
      size_t child_rows{0};
      size_t to{0};
      size_t edge_idx{0};
      size_t from{0};
      bool u_is_child{true};
      bool operator>(const PrimCand& o) const noexcept {
        return std::tie(dir_penalty, weight, not_free, not_selective,
                        child_rows, to, edge_idx) >
               std::tie(o.dir_penalty, o.weight, o.not_free, o.not_selective,
                        o.child_rows, o.to, o.edge_idx);
      }
    };
    std::priority_queue<PrimCand, std::vector<PrimCand>, std::greater<>> pq;
    auto push_frontier = [&](size_t from) {
      for (const AdjItem& nb : adj[from]) {
        if (comp_of[nb.to] != kNoNode) {
          continue;
        }
        const RptGraphEdge& ge = edges[nb.edge_idx];
        const bool u_is_child = !nb.forward_uv;
        const bool fwd_ok = u_is_child ? ge.allow_u_to_v : ge.allow_v_to_u;
        const bool free_attach =
            u_is_child
                ? (ge.can_piggyback_u_to_v || ge.covered_by_existing_df_u_to_v)
                : (ge.can_piggyback_v_to_u || ge.covered_by_existing_df_v_to_u);
        const size_t s_ndv = ResolveEdgeNdv(
            nodes[nb.to], u_is_child ? ge.u_est_ndv : ge.v_est_ndv);
        const size_t d_ndv = ResolveEdgeNdv(
            nodes[from], u_is_child ? ge.v_est_ndv : ge.u_est_ndv);
        double pass_rate = 1.0;
        if (s_ndv > 0 && d_ndv > 0) {
          const size_t eff_s = nodes[nb.to].est_rows > 0
                                   ? std::min(s_ndv, nodes[nb.to].est_rows)
                                   : s_ndv;
          pass_rate = std::min(
              1.0, static_cast<double>(eff_s) / static_cast<double>(d_ndv));
        } else if (nodes[nb.to].est_rows > 0 && nodes[from].est_rows > 0) {
          pass_rate =
              std::min(1.0, static_cast<double>(nodes[nb.to].est_rows) /
                                static_cast<double>(nodes[from].est_rows));
        }
        const double weight =
            (pass_rate < 1.0 && free_attach) ? pass_rate * 0.5 : pass_rate;
        pq.push(PrimCand{
            .dir_penalty = static_cast<uint8_t>(fwd_ok ? 0U : 1U),
            .weight = weight,
            .not_free = !free_attach,
            .not_selective = !nodes[nb.to].has_selective_pred,
            .child_rows = nodes[nb.to].est_rows,
            .to = nb.to,
            .edge_idx = nb.edge_idx,
            .from = from,
            .u_is_child = u_is_child,
        });
      }
    };
    std::vector<size_t> bfs_order;
    comp_of[root] = cid;
    bfs_order.push_back(root);
    push_frontier(root);
    while (!pq.empty()) {
      const PrimCand best = pq.top();
      pq.pop();
      if (comp_of[best.to] != kNoNode) {
        continue;
      }
      comp_of[best.to] = cid;
      parent[best.to] = best.from;
      parent_edge[best.to] = best.edge_idx;
      parent_edge_u_is_child[best.to] = best.u_is_child;
      in_tree[best.edge_idx] = true;
      children[best.from].push_back(best.to);
      bfs_order.push_back(best.to);
      push_frontier(best.to);
    }

    // Post-order visiting each parent's children in ascending Prim-weight order
    // so the most selective sibling reduces `cur_rows[parent]` first.
    std::vector<size_t> fwd_order;
    fwd_order.reserve(bfs_order.size());
    {
      std::vector<std::pair<size_t, bool>> stack;
      stack.emplace_back(root, false);
      while (!stack.empty()) {
        const auto [node, expanded] = stack.back();
        stack.pop_back();
        if (expanded) {
          fwd_order.push_back(node);
          continue;
        }
        stack.emplace_back(node, true);
        for (size_t c : std::ranges::reverse_view(children[node])) {
          stack.emplace_back(c, false);
        }
      }
    }

    std::vector<std::pair<size_t, size_t>> emitted_pairs;
    size_t emitted_in_comp = 0;

    // 2b. Yannakakis+ exact 2-pass full reducer for acyclic multi-hop
    // components (>= 3 nodes, >= 2 internal nodes, bidirectional eligible
    // edges, known NDVs) when cost-selected over unreduced binary joins.
    bool use_full_reducer = false;
    if (options.enable_full_reducer && options.enable_backward &&
        bfs_order.size() >= 3 &&
        2 * (bfs_order.size() - 1) <= options.max_edges_per_component) {
      size_t comp_edge_count = 0;
      for (const RptGraphEdge& e : edges) {
        if (e.u < n && e.v < n && e.u != e.v && !e.key_types.empty() &&
            comp_of[e.u] == cid && comp_of[e.v] == cid) {
          ++comp_edge_count;
        }
      }
      size_t internal_nodes = 0;
      size_t fanout_nodes = 0;
      std::vector<size_t> max_inc_ndv(n, 0);
      bool shape_ok = comp_edge_count == bfs_order.size() - 1;
      for (const size_t v : bfs_order) {
        if (!shape_ok) break;
        if (!nodes[v].eligible_src || !nodes[v].eligible_dst ||
            nodes[v].est_rows == 0) {
          shape_ok = false;
          break;
        }
        if (!children[v].empty()) {
          ++internal_nodes;
        }
        if (v != root) {
          const RptGraphEdge& ge = edges[parent_edge[v]];
          const size_t u_ndv = ResolveEdgeNdv(nodes[ge.u], ge.u_est_ndv);
          const size_t v_ndv = ResolveEdgeNdv(nodes[ge.v], ge.v_est_ndv);
          if (!ge.allow_u_to_v || !ge.allow_v_to_u || u_ndv == 0 ||
              v_ndv == 0) {
            shape_ok = false;
            break;
          }
          max_inc_ndv[ge.u] = std::max(max_inc_ndv[ge.u], u_ndv);
          max_inc_ndv[ge.v] = std::max(max_inc_ndv[ge.v], v_ndv);
        }
      }
      if (shape_ok) {
        for (const size_t v : bfs_order) {
          if (max_inc_ndv[v] > 0 && nodes[v].est_rows > max_inc_ndv[v]) {
            ++fanout_nodes;
          }
        }
      }
      // Require multi-hop dangling fanout (>= 2 fanout relations) so 1-hop
      // star/piggyback/DF-covered trees stay on zero-extra-scan RPT+.
      if (shape_ok && internal_nodes >= 2 && fanout_nodes >= 2) {
        std::vector<size_t> sim_rows(n, 0);
        std::vector<double> sim_scale(n, 1.0);
        double base_sum = 0.0;
        for (const size_t v : bfs_order) {
          sim_rows[v] = nodes[v].est_rows;
          base_sum += static_cast<double>(nodes[v].est_rows);
        }
        bool sim_ok = true;
        double fr_scan_rows = 0.0;
        double fr_keys = 0.0;
        size_t fr_standalone_stages = 0;
        // Piggyback Yannakakis+ edges onto matching hash-join build stages when
        // available, tracking forward and backward standalone dependencies
        // separately to match the 2-pass DAG (forward c->p runs before backward
        // p->u; a backward edge p->u only feeds descendant backward edges).
        std::vector<uint8_t> pb_fwd(n, 0);
        std::vector<uint8_t> pb_bwd(n, 0);
        std::vector<uint8_t> fwd_standalone_src(n, 0);
        std::vector<uint8_t> bwd_standalone_src(n, 0);
        for (const size_t u : fwd_order) {
          if (u == root || parent[u] == kNoNode) continue;
          const RptGraphEdge& ge = edges[parent_edge[u]];
          const bool u_is_src = parent_edge_u_is_child[u];
          const bool pb =
              u_is_src ? ge.can_piggyback_u_to_v : ge.can_piggyback_v_to_u;
          pb_fwd[u] = pb ? 1U : 0U;
          if (!pb) fwd_standalone_src[u] = 1U;
        }
        for (const size_t p : bfs_order) {
          for (const size_t u : children[p]) {
            const RptGraphEdge& ge = edges[parent_edge[u]];
            const bool bwd_u_is_src = !parent_edge_u_is_child[u];
            const bool pb = bwd_u_is_src ? ge.can_piggyback_u_to_v
                                         : ge.can_piggyback_v_to_u;
            pb_bwd[u] = pb ? 1U : 0U;
            if (!pb) {
              bwd_standalone_src[p] = 1U;
              fwd_standalone_src[p] = 1U;
            }
          }
        }
        // Bottom-up: a standalone backward source at u requires its incoming
        // backward edge p->u (and p's incoming forward filters) to run first.
        for (const size_t u : fwd_order) {
          if (u == root || parent[u] == kNoNode || !bwd_standalone_src[u]) {
            continue;
          }
          if (pb_bwd[u] != 0U) {
            pb_bwd[u] = 0U;
            const size_t p = parent[u];
            bwd_standalone_src[p] = 1U;
            fwd_standalone_src[p] = 1U;
          }
        }
        // Top-down: a standalone forward/backward source at p requires its
        // incoming forward edges c->p to run standalone first.
        for (const size_t p : bfs_order) {
          if (!fwd_standalone_src[p]) continue;
          for (const size_t c : children[p]) {
            if (pb_fwd[c] != 0U) {
              pb_fwd[c] = 0U;
              fwd_standalone_src[c] = 1U;
            }
          }
        }
        const auto step_edge = [&](size_t src, size_t dst, size_t ge_idx,
                                   bool u_is_src, bool is_piggyback) {
          const RptGraphEdge& ge = edges[ge_idx];
          const size_t raw_s_ndv = ResolveEdgeNdv(
              nodes[src], u_is_src ? ge.u_est_ndv : ge.v_est_ndv);
          const size_t d_ndv = ResolveEdgeNdv(
              nodes[dst], u_is_src ? ge.v_est_ndv : ge.u_est_ndv);
          const size_t scaled_s_ndv = static_cast<size_t>(std::max(
              1.0,
              std::round(static_cast<double>(raw_s_ndv) * sim_scale[src])));
          const size_t eff_s_ndv =
              std::min({raw_s_ndv, scaled_s_ndv, sim_rows[src]});
          if (options.bloom_budget_bytes > 0 && eff_s_ndv > 0 &&
              EstimatedSplitBlockBloomFpr(eff_s_ndv,
                                          options.bloom_budget_bytes) >
                  options.max_bloom_fpr) {
            sim_ok = false;
            return;
          }
          const double red = EstimateNdvReduction(
              sim_rows[src], eff_s_ndv, d_ndv, options.bloom_budget_bytes);
          if (!is_piggyback) {
            fr_scan_rows += static_cast<double>(nodes[src].est_rows);
            fr_keys += static_cast<double>(eff_s_ndv);
            ++fr_standalone_stages;
          }
          sim_rows[dst] = ApplyRowReduction(sim_rows[dst], red);
          const double min_scale = 1.0 / static_cast<double>(std::max<size_t>(
                                             1, nodes[dst].est_rows));
          sim_scale[dst] =
              std::clamp(sim_scale[dst] * (1.0 - red), min_scale, 1.0);
        };
        for (const size_t u : fwd_order) {
          if (!sim_ok || u == root || parent[u] == kNoNode) continue;
          step_edge(u, parent[u], parent_edge[u], parent_edge_u_is_child[u],
                    pb_fwd[u] != 0U);
        }
        for (const size_t p : bfs_order) {
          if (!sim_ok) break;
          for (const size_t u : children[p]) {
            if (!sim_ok) break;
            step_edge(p, u, parent_edge[u], !parent_edge_u_is_child[u],
                      pb_bwd[u] != 0U);
          }
        }
        if (sim_ok) {
          double red_sum = 0.0;
          for (const size_t v : bfs_order) {
            red_sum += static_cast<double>(sim_rows[v]);
          }
          if (red_sum < base_sum * 0.85) {
            double unred_join_sum = 0.0;
            double red_join_sum = 0.0;
            for (const size_t u : fwd_order) {
              if (u == root || parent[u] == kNoNode) continue;
              const size_t p = parent[u];
              const RptGraphEdge& ge = edges[parent_edge[u]];
              const size_t u_ndv = ResolveEdgeNdv(nodes[ge.u], ge.u_est_ndv);
              const size_t v_ndv = ResolveEdgeNdv(nodes[ge.v], ge.v_est_ndv);
              const double denom = static_cast<double>(
                  std::max<size_t>(1, std::max(u_ndv, v_ndv)));
              unred_join_sum += (static_cast<double>(nodes[u].est_rows) *
                                 static_cast<double>(nodes[p].est_rows)) /
                                denom;
              red_join_sum += (static_cast<double>(sim_rows[u]) *
                               static_cast<double>(sim_rows[p])) /
                              denom;
            }
            const double saved_joins =
                std::max(0.0, unred_join_sum - red_join_sum);
            const double saved_cost =
                saved_joins * cost_model::kDefaultWeights.hash_probe_row;
            constexpr double kStandaloneStageScanEquiv = 128.0;
            const double fr_cost =
                ((fr_scan_rows * options.standalone_scan_cost_factor) +
                 (static_cast<double>(fr_standalone_stages) *
                  kStandaloneStageScanEquiv)) *
                    cost_model::kDefaultWeights.seq_row_scan +
                (fr_keys * kRfBuildCostPerKey);
            use_full_reducer = saved_cost > fr_cost;
          }
        }
        if (use_full_reducer) {
          ++out.full_reducer_components;
          for (const size_t u : fwd_order) {
            if (u == root || parent[u] == kNoNode) continue;
            const size_t p = parent[u];
            const size_t ge_idx = parent_edge[u];
            const bool u_is_src = parent_edge_u_is_child[u];
            RptSolvedEdge se = MakeSolvedEdge(
                u, p, ge_idx, u_is_src, edges[ge_idx], nodes[u].est_rows,
                nodes[p].est_rows, subtree_depth[u] + 1,
                RptTransferDirection::kForward, pb_fwd[u] != 0U);
            se.full_reducer = true;
            subtree_depth[p] = std::max(subtree_depth[p], subtree_depth[u] + 1);
            out.edges.push_back(std::move(se));
            ++out.forward_edges;
          }
          for (const size_t p : bfs_order) {
            for (const size_t u : children[p]) {
              const size_t ge_idx = parent_edge[u];
              const bool bwd_u_is_src = !parent_edge_u_is_child[u];
              RptSolvedEdge se = MakeSolvedEdge(
                  p, u, ge_idx, bwd_u_is_src, edges[ge_idx], nodes[p].est_rows,
                  nodes[u].est_rows, bwd_depth[p] + 1,
                  RptTransferDirection::kBackward, pb_bwd[u] != 0U);
              se.full_reducer = true;
              bwd_depth[u] = bwd_depth[p] + 1;
              out.edges.push_back(std::move(se));
              ++out.backward_edges;
            }
          }
          continue;
        }
      }
    }

    // 3. Forward pass (bottom-up toward component root).
    for (size_t u : fwd_order) {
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
      if (!(u_is_src ? ge.allow_u_to_v : ge.allow_v_to_u)) {
        continue;
      }
      const bool can_piggyback =
          u_is_src ? ge.can_piggyback_u_to_v : ge.can_piggyback_v_to_u;
      const size_t src_ndv =
          ResolveEdgeNdv(src_node, u_is_src ? ge.u_est_ndv : ge.v_est_ndv);
      const size_t dst_ndv =
          ResolveEdgeNdv(dst_node, u_is_src ? ge.v_est_ndv : ge.u_est_ndv);
      const size_t live_src_rows = cur_rows[u];
      const size_t live_dst_rows = cur_rows[p];
      const size_t eff_src_ndv = (src_ndv > 0 && live_src_rows > 0)
                                     ? std::min(src_ndv, live_src_rows)
                                     : src_ndv;
      const bool has_both_ndv = eff_src_ndv > 0 && dst_ndv > 0;
      const bool has_ndv_reduction = has_both_ndv && eff_src_ndv < dst_ndv;
      // An unfiltered source whose key domain already covers the destination
      // yields 0% expected reduction; do not emit or mark parent as pruned.
      if (!subtree_pruned[u] && has_both_ndv && !has_ndv_reduction) {
        ++out.edges_pruned_unselective;
        continue;
      }
      const bool smaller = MeetsRatio(live_src_rows, live_dst_rows,
                                      options.min_reduction_ratio) ||
                           has_ndv_reduction;
      // An unpruned large table with unknown NDV has full key domain coverage
      // against an FK fact table; allow standalone pre-scan when tiny (<= 4096)
      // or when explicit NDV proves genuine domain reduction.
      const bool allow_unfiltered_standalone =
          smaller && (src_node.est_rows <= 4096 || has_ndv_reduction);
      if (!subtree_pruned[u] && !can_piggyback &&
          !allow_unfiltered_standalone) {
        ++out.edges_pruned_unselective;
        continue;
      }
      if (!subtree_pruned[u] && !smaller) {
        ++out.edges_pruned_unselective;
        continue;
      }
      const bool covered_by_df = u_is_src ? ge.covered_by_existing_df_u_to_v
                                          : ge.covered_by_existing_df_v_to_u;
      RptSolvedEdge solved = MakeSolvedEdge(
          u, p, ge_idx, u_is_src, ge, live_src_rows, live_dst_rows,
          subtree_depth[u] + 1, RptTransferDirection::kForward, false);
      auto mark_pruning = [&](uint32_t depth, double reduction) {
        subtree_pruned[p] = true;
        subtree_depth[p] = std::max(subtree_depth[p], depth);
        ++fwd_pruning_children[p];
        sole_fwd_child[p] = u;
        cur_rows[p] = ApplyRowReduction(cur_rows[p], reduction);
      };
      const auto df_covers_subtree = [&]() {
        if (!covered_by_df) return false;
        if (subtree_depth[u] == 0) return true;
        if (ge.df_build_begin >= ge.df_build_end || u < ge.df_build_begin ||
            u >= ge.df_build_end) {
          return false;
        }
        std::vector<size_t> stack;
        for (const size_t c : children[u]) {
          if (fwd_edge_for_child[c].has_value() ||
              covered_fwd_candidate[c].has_value()) {
            stack.push_back(c);
          }
        }
        while (!stack.empty()) {
          const size_t d = stack.back();
          stack.pop_back();
          if (d < ge.df_build_begin || d >= ge.df_build_end) return false;
          for (const size_t gc : children[d]) {
            if (fwd_edge_for_child[gc].has_value() ||
                covered_fwd_candidate[gc].has_value()) {
              stack.push_back(gc);
            }
          }
        }
        return true;
      };
      if (df_covers_subtree()) {
        const double red = EstimateNdvReduction(live_src_rows, src_ndv, dst_ndv,
                                                options.bloom_budget_bytes);
        covered_fwd_candidate[u] = std::move(solved);
        mark_pruning(subtree_depth[u] + 1, red);
        continue;
      }
      double reduction = 0.0;
      if (!can_piggyback) {
        const TransferEval ev = EvaluateStandaloneTransfer(
            src_node.est_rows, live_src_rows, live_dst_rows, src_ndv, dst_ndv,
            options.max_standalone_src_rows, options, /*is_cycle=*/false);
        if (!ev.allowed) {
          ++out.edges_pruned_unselective;
          continue;
        }
        reduction = ev.reduction;
      } else {
        reduction = EstimateNdvReduction(live_src_rows, src_ndv, dst_ndv,
                                         options.bloom_budget_bytes);
      }
      solved.piggyback = can_piggyback;
      fwd_edge_for_child[u] = std::move(solved);
      emitted_pairs.emplace_back(u, p);
      ++emitted_in_comp;
      mark_pruning(subtree_depth[u] + 1, reduction);
    }

    // 4. Backward pass (top-down from component root to child nodes).
    std::vector<RptSolvedEdge> bwd_edges;
    if (options.enable_backward) {
      for (const size_t p : bfs_order) {
        if (emitted_in_comp >= options.max_edges_per_component) {
          break;
        }
        const auto& src_node = nodes[p];
        if (!src_node.eligible_src) {
          continue;
        }
        for (const size_t u : children[p]) {
          if (emitted_in_comp >= options.max_edges_per_component) {
            break;
          }
          const bool external_pruning =
              bwd_pruned[p] || fwd_pruning_children[p] >= 2 ||
              (fwd_pruning_children[p] == 1 && sole_fwd_child[p] != u);
          const bool pruned_outside_u =
              src_node.has_selective_pred || external_pruning;
          if (!pruned_outside_u) {
            continue;
          }
          const auto& dst_node = nodes[u];
          if (!dst_node.eligible_dst ||
              dst_node.est_rows < options.min_backward_dst_rows) {
            continue;
          }
          // Skip a standalone backward pre-scan from a larger (or equal) node
          // p into a leaf child u whose forward edge u -> p is already
          // attached to the join build (native dynamic filter or piggyback)
          // when p receives no pruning from outside (p, u). Emitting p -> u
          // would also promote u -> p to a standalone pre-scan in step 5,
          // scanning both tables twice only to filter a smaller leaf with a
          // larger key set.
          const bool u_fwd_build_attached =
              covered_fwd_candidate[u].has_value() ||
              (fwd_edge_for_child[u].has_value() &&
               fwd_edge_for_child[u]->piggyback);
          if (!external_pruning && children[u].empty() &&
              u_fwd_build_attached && src_node.est_rows >= dst_node.est_rows) {
            continue;
          }
          const size_t ge_idx = parent_edge[u];
          const bool bwd_u_is_src = !parent_edge_u_is_child[u];
          const RptGraphEdge& bwd_ge = edges[ge_idx];
          if (!(bwd_u_is_src ? bwd_ge.allow_u_to_v : bwd_ge.allow_v_to_u)) {
            continue;
          }
          const bool bwd_covered_by_df =
              bwd_u_is_src ? bwd_ge.covered_by_existing_df_u_to_v
                           : bwd_ge.covered_by_existing_df_v_to_u;
          if (bwd_covered_by_df) {
            continue;
          }
          const bool bwd_can_piggyback = bwd_u_is_src
                                             ? bwd_ge.can_piggyback_u_to_v
                                             : bwd_ge.can_piggyback_v_to_u;
          const size_t src_ndv = ResolveEdgeNdv(
              src_node, bwd_u_is_src ? bwd_ge.u_est_ndv : bwd_ge.v_est_ndv);
          const size_t dst_ndv = ResolveEdgeNdv(
              dst_node, bwd_u_is_src ? bwd_ge.v_est_ndv : bwd_ge.u_est_ndv);
          const size_t live_src_rows = cur_rows[p];
          const size_t live_dst_rows = cur_rows[u];
          double bwd_reduction = 0.0;
          if (bwd_can_piggyback) {
            bool has_ndv = false;
            bwd_reduction =
                EstimateNdvReduction(live_src_rows, src_ndv, dst_ndv,
                                     options.bloom_budget_bytes, &has_ndv);
            if (has_ndv && bwd_reduction <= 0.0) {
              ++out.edges_pruned_unselective;
              continue;
            }
          } else {
            // Emitting a standalone backward edge from p also promotes p's
            // currently build-attached forward inputs to standalone pre-scans
            // in step 5; include their scan cost in the R7a ROI check.
            size_t promo_rows = 0;
            if (!needs_standalone_inputs[p]) {
              for (const size_t c : children[p]) {
                const bool attached = covered_fwd_candidate[c].has_value() ||
                                      (fwd_edge_for_child[c].has_value() &&
                                       fwd_edge_for_child[c]->piggyback);
                if (attached) {
                  const size_t cr = nodes[c].est_rows;
                  promo_rows =
                      (cr > std::numeric_limits<size_t>::max() - promo_rows)
                          ? std::numeric_limits<size_t>::max()
                          : promo_rows + cr;
                }
              }
            }
            // Count u plus its tree descendants (live row estimates) as the
            // downstream work that a backward filter on u can shrink.
            size_t downstream_rows = live_dst_rows;
            if (!children[u].empty()) {
              std::vector<size_t> sub_stack = children[u];
              while (!sub_stack.empty()) {
                const size_t d = sub_stack.back();
                sub_stack.pop_back();
                const size_t dr = cur_rows[d];
                downstream_rows =
                    (dr > std::numeric_limits<size_t>::max() - downstream_rows)
                        ? std::numeric_limits<size_t>::max()
                        : downstream_rows + dr;
                for (const size_t gc : children[d]) {
                  sub_stack.push_back(gc);
                }
              }
            }
            const TransferEval ev = EvaluateStandaloneTransfer(
                src_node.est_rows, live_src_rows, live_dst_rows, src_ndv,
                dst_ndv, options.max_backward_src_rows, options,
                /*is_cycle=*/false, promo_rows, downstream_rows);
            if (!ev.allowed) {
              ++out.edges_pruned_unselective;
              continue;
            }
            bwd_reduction = ev.reduction;
          }
          bwd_edges.push_back(MakeSolvedEdge(
              p, u, ge_idx, bwd_u_is_src, bwd_ge, live_src_rows, live_dst_rows,
              bwd_depth[p] + 1, RptTransferDirection::kBackward,
              bwd_can_piggyback));
          emitted_pairs.emplace_back(p, u);
          ++emitted_in_comp;
          // Standalone transfer stages execute before the main pipeline and
          // attach only prior standalone sinks (step 5 promotes forward edges,
          // not backward edges). Do not credit a piggybacked backward edge to
          // bwd_pruned/bwd_depth/cur_rows so downstream standalone backward or
          // cycle edges (and step-5 promotion checks) cannot treat an unpruned
          // scan of u as already reduced.
          if (!bwd_can_piggyback) {
            bwd_pruned[u] = true;
            bwd_depth[u] = bwd_depth[p] + 1;
            cur_rows[u] = ApplyRowReduction(cur_rows[u], bwd_reduction);
            needs_standalone_inputs[p] = true;
          }
        }
      }
    }

    // 4b. Cycle-closing 2nd pass over unvisited non-tree edges in this
    // component whose expected reduction exceeds threshold.
    std::vector<RptSolvedEdge> cycle_edges;
    if (options.enable_cycle_pass &&
        emitted_in_comp < options.max_edges_per_component) {
      struct CycleCand {
        size_t src{0};
        size_t dst{0};
        size_t ge_idx{0};
        bool u_is_src{true};
        bool src_pruned{false};
        double reduction{0.0};
      };
      std::vector<CycleCand> cands;
      auto eval_dir = [&](size_t ei, size_t src, size_t dst,
                          bool u_is_src) -> std::optional<CycleCand> {
        const RptGraphEdge& ge = edges[ei];
        if (!(u_is_src ? ge.allow_u_to_v : ge.allow_v_to_u)) {
          return std::nullopt;
        }
        if (u_is_src ? ge.covered_by_existing_df_u_to_v
                     : ge.covered_by_existing_df_v_to_u) {
          return std::nullopt;
        }
        if (!nodes[src].eligible_src || !nodes[dst].eligible_dst) {
          return std::nullopt;
        }
        const size_t src_ndv =
            ResolveEdgeNdv(nodes[src], u_is_src ? ge.u_est_ndv : ge.v_est_ndv);
        const size_t dst_ndv =
            ResolveEdgeNdv(nodes[dst], u_is_src ? ge.v_est_ndv : ge.u_est_ndv);
        const TransferEval ev = EvaluateStandaloneTransfer(
            nodes[src].est_rows, cur_rows[src], cur_rows[dst], src_ndv, dst_ndv,
            options.max_standalone_src_rows, options, /*is_cycle=*/true);
        if (!ev.allowed) {
          return std::nullopt;
        }
        double reduction = ev.reduction;
        if (!ev.has_ndv) {
          if (!MeetsRatio(cur_rows[src], cur_rows[dst],
                          options.min_cycle_reduction_ratio)) {
            return std::nullopt;
          }
          reduction = 1.0 - (static_cast<double>(cur_rows[src]) /
                             static_cast<double>(cur_rows[dst]));
        }
        return CycleCand{
            .src = src,
            .dst = dst,
            .ge_idx = ei,
            .u_is_src = u_is_src,
            .src_pruned = subtree_pruned[src] || bwd_pruned[src],
            .reduction = reduction,
        };
      };
      for (size_t ei = 0; ei < edges.size(); ++ei) {
        if (in_tree[ei]) {
          continue;
        }
        const RptGraphEdge& ge = edges[ei];
        if (ge.u >= n || ge.v >= n || ge.u == ge.v || ge.key_types.empty() ||
            comp_of[ge.u] != cid || comp_of[ge.v] != cid) {
          continue;
        }
        const auto c_uv = eval_dir(ei, ge.u, ge.v, true);
        const auto c_vu = eval_dir(ei, ge.v, ge.u, false);
        if (c_uv && c_vu) {
          const bool pick_uv = std::tie(c_uv->src_pruned, c_uv->reduction,
                                        nodes[c_vu->src].est_rows, c_vu->src) >=
                               std::tie(c_vu->src_pruned, c_vu->reduction,
                                        nodes[c_uv->src].est_rows, c_uv->src);
          cands.push_back(pick_uv ? *c_uv : *c_vu);
        } else if (c_uv) {
          cands.push_back(*c_uv);
        } else if (c_vu) {
          cands.push_back(*c_vu);
        }
      }
      std::ranges::sort(cands, [&](const CycleCand& a, const CycleCand& b) {
        return std::tie(b.src_pruned, b.reduction, nodes[a.src].est_rows,
                        a.ge_idx) < std::tie(a.src_pruned, a.reduction,
                                             nodes[b.src].est_rows, b.ge_idx);
      });
      for (const CycleCand& cc : cands) {
        if (emitted_in_comp >= options.max_edges_per_component) {
          break;
        }
        if (HasPair(emitted_pairs, cc.src, cc.dst) ||
            HasPair(emitted_pairs, cc.dst, cc.src)) {
          continue;
        }
        if (parent[cc.src] == cc.dst &&
            covered_fwd_candidate[cc.src].has_value()) {
          continue;
        }
        const uint32_t depth =
            std::max(subtree_depth[cc.src], bwd_depth[cc.src]) + 1;
        cycle_edges.push_back(
            MakeSolvedEdge(cc.src, cc.dst, cc.ge_idx, cc.u_is_src,
                           edges[cc.ge_idx], cur_rows[cc.src], cur_rows[cc.dst],
                           depth, RptTransferDirection::kCycle, false));
        cur_rows[cc.dst] = ApplyRowReduction(cur_rows[cc.dst], cc.reduction);
        emitted_pairs.emplace_back(cc.src, cc.dst);
        ++emitted_in_comp;
        needs_standalone_inputs[cc.src] = true;
      }
    }

    // 5. Standalone promotion for Forward inputs of any standalone Forward,
    // Backward, or Cycle source (e.g. region -> nation -> customer in TPC-H
    // Q5).
    for (const size_t u : bfs_order) {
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
        auto can_promote = [&]() {
          const RptGraphEdge& ge = edges[parent_edge[c]];
          const bool u_is_src = parent_edge_u_is_child[c];
          return EvaluateStandaloneTransfer(
                     nodes[c].est_rows, cur_rows[c], nodes[p].est_rows,
                     ResolveEdgeNdv(nodes[c],
                                    u_is_src ? ge.u_est_ndv : ge.v_est_ndv),
                     ResolveEdgeNdv(nodes[p],
                                    u_is_src ? ge.v_est_ndv : ge.u_est_ndv),
                     options.max_standalone_src_rows, options,
                     /*is_cycle=*/false)
              .allowed;
        };
        if (fwd_edge_for_child[c].has_value()) {
          if (fwd_edge_for_child[c]->piggyback) {
            if (can_promote()) {
              fwd_edge_for_child[c]->piggyback = false;
              needs_standalone_inputs[c] = true;
            }
          } else {
            needs_standalone_inputs[c] = true;
          }
        } else if (covered_fwd_candidate[c].has_value() && can_promote() &&
                   emitted_in_comp < options.max_edges_per_component) {
          fwd_edge_for_child[c] = std::move(covered_fwd_candidate[c]);
          fwd_edge_for_child[c]->piggyback = false;
          ++emitted_in_comp;
          needs_standalone_inputs[c] = true;
        }
      }
    }

    // 6. Emit Forward bottom-up, Backward top-down, then Cycle-closing edges.
    for (size_t u : fwd_order) {
      if (fwd_edge_for_child[u].has_value()) {
        out.edges.push_back(std::move(*fwd_edge_for_child[u]));
        ++out.forward_edges;
      }
    }
    for (RptSolvedEdge& bwd : bwd_edges) {
      out.edges.push_back(std::move(bwd));
      ++out.backward_edges;
    }
    for (RptSolvedEdge& cyc : cycle_edges) {
      out.edges.push_back(std::move(cyc));
      ++out.cycle_edges;
    }
  }
  return out;
}

}  // namespace tinylamb
