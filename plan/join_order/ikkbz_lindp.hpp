/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_JOIN_ORDER_IKKBZ_LINDP_HPP
#define TINYLAMB_PLAN_JOIN_ORDER_IKKBZ_LINDP_HPP

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <memory>
#include <vector>

namespace tinylamb::join_order {

struct LargeJoinEdge {
  size_t left{0};
  size_t right{0};
  double selectivity{0.1};
};

// Bitmask-free join graph supporting arbitrary relation counts (N > 63).
struct LargeJoinGraph {
  size_t num_relations{0};
  std::vector<double> base_rows;
  std::vector<LargeJoinEdge> edges;
};

struct LinDpNode {
  int rel_idx{-1};  // >= 0 for leaf
  double rows{0.0};
  double cost{0.0};
  std::shared_ptr<LinDpNode> left;
  std::shared_ptr<LinDpNode> right;
};

// Greedy connected relation ordering (GOO/IKKBZ-style) for arbitrary N.
[[nodiscard]] inline std::vector<size_t> LinearizeGoo(
    const LargeJoinGraph& graph) {
  const size_t n = graph.num_relations;
  std::vector<size_t> order;
  if (n == 0 || graph.base_rows.size() != n) {
    return order;
  }
  order.reserve(n);
  std::vector<std::vector<std::pair<size_t, double>>> adj(n);
  for (const LargeJoinEdge& e : graph.edges) {
    if (e.left < n && e.right < n && e.left != e.right) {
      const double sel = std::clamp(e.selectivity, 1e-9, 1.0);
      adj[e.left].emplace_back(e.right, sel);
      adj[e.right].emplace_back(e.left, sel);
    }
  }
  std::vector<bool> chosen(n, false);
  // Start from the smallest base relation.
  size_t start = 0;
  for (size_t i = 1; i < n; ++i) {
    if (graph.base_rows[i] < graph.base_rows[start]) {
      start = i;
    }
  }
  chosen[start] = true;
  order.push_back(start);
  while (order.size() < n) {
    size_t best = n;
    double best_score = std::numeric_limits<double>::infinity();
    bool found_connected = false;
    for (size_t v = 0; v < n; ++v) {
      if (chosen[v]) continue;
      double sel = 1.0;
      bool connected = false;
      for (const auto& [u, esel] : adj[v]) {
        if (chosen[u]) {
          connected = true;
          sel *= esel;
        }
      }
      if (connected) {
        const double score = std::max(1.0, graph.base_rows[v]) * sel;
        if (!found_connected || score < best_score) {
          found_connected = true;
          best_score = score;
          best = v;
        }
      } else if (!found_connected) {
        const double score = std::max(1.0, graph.base_rows[v]);
        if (score < best_score) {
          best_score = score;
          best = v;
        }
      }
    }
    if (best == n) break;
    chosen[best] = true;
    order.push_back(best);
  }
  return order;
}

// Neumann-Radke (SIGMOD 2018) LinDP: O(N^3) optimal bushy parenthesization
// over a linearized relation order, supporting arbitrary N (including N > 63).
[[nodiscard]] inline std::shared_ptr<LinDpNode> SolveLinDp(
    const LargeJoinGraph& graph, const std::vector<size_t>& order) {
  const size_t n = order.size();
  if (n == 0 || graph.base_rows.size() != graph.num_relations) {
    return nullptr;
  }
  std::vector<size_t> pos_of(graph.num_relations, n);
  for (size_t i = 0; i < n; ++i) {
    if (order[i] >= graph.num_relations) {
      return nullptr;
    }
    pos_of[order[i]] = i;
  }
  // Precompute pairwise selectivities indexed by position in `order`.
  std::vector<std::vector<double>> pair_sel(n, std::vector<double>(n, 1.0));
  for (const LargeJoinEdge& e : graph.edges) {
    if (e.left < graph.num_relations && e.right < graph.num_relations &&
        e.left != e.right) {
      const size_t pi = pos_of[e.left];
      const size_t pj = pos_of[e.right];
      if (pi < n && pj < n) {
        const double sel = std::clamp(e.selectivity, 1e-9, 1.0);
        pair_sel[pi][pj] *= sel;
        pair_sel[pj][pi] *= sel;
      }
    }
  }
  // 2D prefix product of log-selectivities so cross-interval selectivity
  // between [i, k] and [k+1, j] is O(1).
  std::vector<std::vector<double>> log_pref(n + 1,
                                            std::vector<double>(n + 1, 0.0));
  for (size_t i = 0; i < n; ++i) {
    for (size_t j = 0; j < n; ++j) {
      const double ls = std::log(pair_sel[i][j]);
      log_pref[i + 1][j + 1] =
          ls + log_pref[i][j + 1] + log_pref[i + 1][j] - log_pref[i][j];
    }
  }
  auto cross_sel = [&](size_t i, size_t k, size_t j) -> double {
    // Sum of log(pair_sel[a][b]) for a in [i, k], b in [k+1, j].
    const double sum = log_pref[k + 1][j + 1] - log_pref[i][j + 1] -
                       log_pref[k + 1][k + 1] + log_pref[i][k + 1];
    return std::clamp(std::exp(sum), 1e-12, 1.0);
  };

  std::vector<std::vector<std::shared_ptr<LinDpNode>>> dp(
      n, std::vector<std::shared_ptr<LinDpNode>>(n));
  for (size_t i = 0; i < n; ++i) {
    auto leaf = std::make_shared<LinDpNode>();
    leaf->rel_idx = static_cast<int>(order[i]);
    leaf->rows = std::max(1.0, graph.base_rows[order[i]]);
    leaf->cost = 0.0;
    dp[i][i] = std::move(leaf);
  }
  for (size_t len = 2; len <= n; ++len) {
    for (size_t i = 0; i + len <= n; ++i) {
      const size_t j = i + len - 1;
      double best_cost = std::numeric_limits<double>::infinity();
      std::shared_ptr<LinDpNode> best_node;
      for (size_t k = i; k < j; ++k) {
        const auto& lhs = dp[i][k];
        const auto& rhs = dp[k + 1][j];
        const double sel = cross_sel(i, k, j);
        const double out_rows = std::max(1.0, lhs->rows * rhs->rows * sel);
        const double local_cost = std::min(lhs->rows, rhs->rows) * 1.5 +
                                  std::max(lhs->rows, rhs->rows);
        const double total = lhs->cost + rhs->cost + local_cost;
        if (total < best_cost) {
          best_cost = total;
          auto node = std::make_shared<LinDpNode>();
          node->rows = out_rows;
          node->cost = total;
          node->left = lhs;
          node->right = rhs;
          best_node = std::move(node);
        }
      }
      dp[i][j] = std::move(best_node);
    }
  }
  return dp[0][n - 1];
}

[[nodiscard]] inline std::shared_ptr<LinDpNode> SolveLargeJoinGraph(
    const LargeJoinGraph& graph) {
  return SolveLinDp(graph, LinearizeGoo(graph));
}

}  // namespace tinylamb::join_order

#endif  // TINYLAMB_PLAN_JOIN_ORDER_IKKBZ_LINDP_HPP
