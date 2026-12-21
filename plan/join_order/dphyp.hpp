/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_JOIN_ORDER_DPHYP_HPP
#define TINYLAMB_PLAN_JOIN_ORDER_DPHYP_HPP

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "plan/join_order/ikkbz_lindp.hpp"

namespace tinylamb::join_order {

// Moerkotte-Neumann (2008) CD-C conflict rule: if a candidate subset intersects
// `trigger`, it must contain all relations in `required`.
struct ConflictRule {
  uint64_t trigger{0};
  uint64_t required{0};
};

struct HyperEdge {
  uint64_t left{0};   // TES left side
  uint64_t right{0};  // TES right side
  JoinKind kind{JoinKind::kInner};
  std::vector<ConflictRule> rules{};
  double selectivity{0.1};
};

struct HyperGraph {
  size_t num_relations{0};
  std::vector<double> base_rows;
  std::vector<HyperEdge> edges;

  [[nodiscard]] bool EdgeApplicable(const HyperEdge& e, uint64_t s1,
                                    uint64_t s2) const noexcept {
    const uint64_t both = s1 | s2;
    const bool forward = (e.left & s1) == e.left && (e.right & s2) == e.right &&
                         (e.left & s2) == 0 && (e.right & s1) == 0;
    const bool backward =
        e.kind == JoinKind::kInner && (e.left & s2) == e.left &&
        (e.right & s1) == e.right && (e.left & s1) == 0 && (e.right & s2) == 0;
    if (!forward && !backward) {
      return false;
    }
    for (const ConflictRule& r : e.rules) {
      if ((both & r.trigger) != 0 && (both & r.required) != r.required) {
        return false;
      }
    }
    return true;
  }

  // Computes the neighborhood N(S, X) of subset S excluding forbidden set X.
  [[nodiscard]] uint64_t Neighborhood(uint64_t s, uint64_t x) const noexcept {
    uint64_t n = 0;
    const uint64_t forbid = s | x;
    for (const HyperEdge& e : edges) {
      if ((e.left & s) == e.left && (e.right & forbid) == 0) {
        // Pick lowest-index representative of hyperedge endpoint.
        n |= (e.right & (~e.right + 1));
      }
      if ((e.right & s) == e.right && (e.left & forbid) == 0) {
        n |= (e.left & (~e.left + 1));
      }
    }
    return n;
  }
};

struct DpJoinNode {
  uint64_t rels{0};
  int rel_idx{-1};  // >= 0 for leaf
  JoinKind kind{JoinKind::kInner};
  double rows{0.0};
  double cost{0.0};
  std::shared_ptr<DpJoinNode> left;
  std::shared_ptr<DpJoinNode> right;
};

struct DpHypResult {
  std::shared_ptr<DpJoinNode> root;
  size_t pairs_evaluated{0};
  bool truncated{false};
};

// Bottom-up Moerkotte-Neumann DPhyp with CD-C conflict checking for <= 63
// relations. Falls back to GOO greedy join ordering when num_relations > 14
// or when max_pairs is exceeded.
class DpHypSolver {
 public:
  static constexpr size_t kDefaultMaxPairs = 100000;

  explicit DpHypSolver(const HyperGraph& graph,
                       size_t max_pairs = kDefaultMaxPairs)
      : graph_(graph), max_pairs_(max_pairs) {}

  [[nodiscard]] DpHypResult Solve() {
    DpHypResult res;
    if (graph_.num_relations == 0 || graph_.num_relations > 63 ||
        graph_.base_rows.size() != graph_.num_relations) {
      return res;
    }
    for (size_t i = 0; i < graph_.num_relations; ++i) {
      auto leaf = std::make_shared<DpJoinNode>();
      leaf->rels = uint64_t{1} << i;
      leaf->rel_idx = static_cast<int>(i);
      leaf->rows = std::max(1.0, graph_.base_rows[i]);
      leaf->cost = 0.0;
      dp_[leaf->rels] = std::move(leaf);
    }
    if (graph_.num_relations == 1) {
      res.root = dp_[1ULL];
      return res;
    }
    if (graph_.num_relations > 14) {
      res.root = SolveGooGreedy();
      res.truncated = true;
      return res;
    }
    // Iterate nodes in reverse order (n-1 down to 0) per Moerkotte-Neumann.
    for (int i = static_cast<int>(graph_.num_relations) - 1; i >= 0; --i) {
      if (pairs_ >= max_pairs_) {
        truncated_ = true;
        break;
      }
      const uint64_t s = uint64_t{1} << static_cast<unsigned>(i);
      const uint64_t b = (uint64_t{1} << static_cast<unsigned>(i + 1)) - 1;
      EmitCsg(s);
      EnumerateCsgRec(s, b);
    }
    const uint64_t full =
        (uint64_t{1} << static_cast<unsigned>(graph_.num_relations)) - 1;
    res.pairs_evaluated = pairs_;
    res.truncated = truncated_;
    if (auto it = dp_.find(full); it != dp_.end()) {
      res.root = it->second;
    } else {
      res.root = SolveGooGreedy();
      res.truncated = true;
    }
    return res;
  }

  // Greedy Operator Ordering (GOO) fallback for large join graphs.
  [[nodiscard]] std::shared_ptr<DpJoinNode> SolveGooGreedy() const {
    std::vector<std::shared_ptr<DpJoinNode>> trees;
    trees.reserve(graph_.num_relations);
    for (size_t i = 0; i < graph_.num_relations; ++i) {
      auto leaf = std::make_shared<DpJoinNode>();
      leaf->rels = uint64_t{1} << i;
      leaf->rel_idx = static_cast<int>(i);
      leaf->rows = std::max(1.0, graph_.base_rows[i]);
      leaf->cost = 0.0;
      trees.push_back(std::move(leaf));
    }
    while (trees.size() > 1) {
      size_t best_i = 0, best_j = 1;
      double best_cost = std::numeric_limits<double>::infinity();
      std::shared_ptr<DpJoinNode> best_merged;
      for (size_t i = 0; i < trees.size(); ++i) {
        for (size_t j = 0; j < trees.size(); ++j) {
          if (i == j) continue;
          auto cand = TryJoin(trees[i], trees[j]);
          if (cand && cand->cost < best_cost) {
            best_cost = cand->cost;
            best_i = i;
            best_j = j;
            best_merged = std::move(cand);
          }
        }
      }
      if (!best_merged) {
        // Disconnected component: cross join smallest pair by output rows.
        double best_prod = std::numeric_limits<double>::infinity();
        best_i = 0;
        best_j = 1;
        for (size_t i = 0; i < trees.size(); ++i) {
          for (size_t j = i + 1; j < trees.size(); ++j) {
            const double prod = trees[i]->rows * trees[j]->rows;
            if (prod < best_prod) {
              best_prod = prod;
              best_i = i;
              best_j = j;
            }
          }
        }
        auto merged = std::make_shared<DpJoinNode>();
        merged->rels = trees[best_i]->rels | trees[best_j]->rels;
        merged->kind = JoinKind::kInner;
        merged->rows = trees[best_i]->rows * trees[best_j]->rows;
        merged->cost = trees[best_i]->cost + trees[best_j]->cost +
                       trees[best_i]->rows + trees[best_j]->rows;
        merged->left = trees[best_i];
        merged->right = trees[best_j];
        best_merged = std::move(merged);
      }
      const size_t hi = std::max(best_i, best_j);
      const size_t lo = std::min(best_i, best_j);
      trees.erase(trees.begin() + static_cast<std::ptrdiff_t>(hi));
      trees.erase(trees.begin() + static_cast<std::ptrdiff_t>(lo));
      trees.push_back(std::move(best_merged));
    }
    std::shared_ptr<DpJoinNode> goo_root =
        trees.empty() ? nullptr : trees.front();
    // For pure inner binary join graphs, also run Neumann-Radke LinDP bushy
    // parenthesization and pick the strictly cheaper tree.
    bool all_binary_inner = !graph_.edges.empty();
    for (const HyperEdge& e : graph_.edges) {
      if (e.kind != JoinKind::kInner || !e.rules.empty() ||
          std::popcount(e.left) != 1 || std::popcount(e.right) != 1) {
        all_binary_inner = false;
        break;
      }
    }
    if (all_binary_inner && goo_root != nullptr) {
      LargeJoinGraph lg;
      lg.num_relations = graph_.num_relations;
      lg.base_rows = graph_.base_rows;
      lg.edges.reserve(graph_.edges.size());
      for (const HyperEdge& e : graph_.edges) {
        lg.edges.push_back(
            {.left = static_cast<size_t>(std::countr_zero(e.left)),
             .right = static_cast<size_t>(std::countr_zero(e.right)),
             .selectivity = e.selectivity});
      }
      if (auto lindp_root = SolveLargeJoinGraph(lg);
          lindp_root != nullptr && lindp_root->cost < goo_root->cost) {
        std::function<std::shared_ptr<DpJoinNode>(
            const std::shared_ptr<LinDpNode>&)>
            convert = [&](const std::shared_ptr<LinDpNode>& n)
            -> std::shared_ptr<DpJoinNode> {
          auto out = std::make_shared<DpJoinNode>();
          out->rel_idx = n->rel_idx;
          out->kind = JoinKind::kInner;
          out->rows = n->rows;
          out->cost = n->cost;
          if (n->rel_idx >= 0) {
            out->rels = uint64_t{1} << static_cast<unsigned>(n->rel_idx);
          } else {
            out->left = convert(n->left);
            out->right = convert(n->right);
            out->rels = out->left->rels | out->right->rels;
          }
          return out;
        };
        return convert(lindp_root);
      }
    }
    return goo_root;
  }

 private:
  [[nodiscard]] std::shared_ptr<DpJoinNode> TryJoin(
      const std::shared_ptr<DpJoinNode>& lhs,
      const std::shared_ptr<DpJoinNode>& rhs) const {
    double combined_sel = 1.0;
    bool found_edge = false;
    JoinKind kind = JoinKind::kInner;
    for (const HyperEdge& e : graph_.edges) {
      if (graph_.EdgeApplicable(e, lhs->rels, rhs->rels)) {
        found_edge = true;
        combined_sel *= std::clamp(e.selectivity, 1e-9, 1.0);
        if (e.kind != JoinKind::kInner) {
          kind = e.kind;
        }
      }
    }
    if (!found_edge) {
      return nullptr;
    }
    double out_rows = std::max(1.0, lhs->rows * rhs->rows * combined_sel);
    if (kind == JoinKind::kLeftOuter) {
      out_rows = std::max(lhs->rows, out_rows);
    } else if (kind == JoinKind::kRightOuter) {
      out_rows = std::max(rhs->rows, out_rows);
    } else if (kind == JoinKind::kSemi || kind == JoinKind::kAnti) {
      out_rows = std::min(lhs->rows, out_rows);
    }
    const double local_cost =
        std::min(lhs->rows, rhs->rows) * 1.5 + std::max(lhs->rows, rhs->rows);
    auto node = std::make_shared<DpJoinNode>();
    node->rels = lhs->rels | rhs->rels;
    node->kind = kind;
    node->rows = out_rows;
    node->cost = lhs->cost + rhs->cost + local_cost;
    node->left = lhs;
    node->right = rhs;
    return node;
  }

  void EmitCsg(uint64_t s1) {
    if (pairs_ >= max_pairs_) {
      truncated_ = true;
      return;
    }
    const uint64_t min_v = s1 & (~s1 + 1);
    const uint64_t x = s1 | (min_v - 1);
    const uint64_t orig_n = graph_.Neighborhood(s1, x);
    uint64_t n = orig_n;
    while (n != 0) {
      if (pairs_ >= max_pairs_) {
        truncated_ = true;
        return;
      }
      // Highest bit first so subsets are visited cleanly.
      const unsigned hi_bit = 63U - static_cast<unsigned>(std::countl_zero(n));
      const uint64_t v = uint64_t{1} << hi_bit;
      n &= ~v;
      if (dp_.contains(v)) {
        EmitCsgCmp(s1, v);
      }
      // Moerkotte-Neumann: exclude B_v intersected with N(S1, X), not all
      // nodes below v (which would miss complements like ({0}, {1, 2}) in
      // chain 0-2-1).
      EnumerateCmpRec(s1, v, x | ((v - 1) & orig_n));
    }
  }

  void EnumerateCsgRec(uint64_t s1, uint64_t x) {
    if (pairs_ >= max_pairs_) {
      truncated_ = true;
      return;
    }
    const uint64_t n = graph_.Neighborhood(s1, x);
    if (n == 0) return;
    // Enumerate non-empty subsets of n in ascending (subset-first) order so
    // every proper subset of s1 | sub is populated before s1 | sub.
    for (uint64_t sub = (uint64_t{0} - n) & n; sub != 0; sub = (sub - n) & n) {
      if (pairs_ >= max_pairs_) {
        truncated_ = true;
        return;
      }
      if (dp_.contains(s1 | sub)) {
        EmitCsg(s1 | sub);
      }
    }
    for (uint64_t sub = (uint64_t{0} - n) & n; sub != 0; sub = (sub - n) & n) {
      if (pairs_ >= max_pairs_) {
        truncated_ = true;
        return;
      }
      EnumerateCsgRec(s1 | sub, x | n);
    }
  }

  void EnumerateCmpRec(uint64_t s1, uint64_t s2, uint64_t x) {
    if (pairs_ >= max_pairs_) {
      truncated_ = true;
      return;
    }
    const uint64_t n = graph_.Neighborhood(s2, x);
    if (n == 0) return;
    for (uint64_t sub = (uint64_t{0} - n) & n; sub != 0; sub = (sub - n) & n) {
      if (pairs_ >= max_pairs_) {
        truncated_ = true;
        return;
      }
      if (dp_.contains(s2 | sub)) {
        EmitCsgCmp(s1, s2 | sub);
      }
    }
    for (uint64_t sub = (uint64_t{0} - n) & n; sub != 0; sub = (sub - n) & n) {
      if (pairs_ >= max_pairs_) {
        truncated_ = true;
        return;
      }
      EnumerateCmpRec(s1, s2 | sub, x | n);
    }
  }

  void EmitCsgCmp(uint64_t s1, uint64_t s2) {
    ++pairs_;
    auto it1 = dp_.find(s1);
    auto it2 = dp_.find(s2);
    if (it1 == dp_.end() || it2 == dp_.end()) return;
    // Copy node handles before inserting into dp_, which may rehash and
    // invalidate it1/it2.
    const std::shared_ptr<DpJoinNode> n1 = it1->second;
    const std::shared_ptr<DpJoinNode> n2 = it2->second;
    const uint64_t merged = s1 | s2;
    auto consider = [&](const std::shared_ptr<DpJoinNode>& a,
                        const std::shared_ptr<DpJoinNode>& b) {
      auto cand = TryJoin(a, b);
      if (!cand) return;
      auto& slot = dp_[merged];
      if (!slot || cand->cost < slot->cost) {
        slot = std::move(cand);
      }
    };
    consider(n1, n2);
    consider(n2, n1);
  }

  const HyperGraph& graph_;
  size_t max_pairs_{kDefaultMaxPairs};
  size_t pairs_{0};
  bool truncated_{false};
  std::unordered_map<uint64_t, std::shared_ptr<DpJoinNode>> dp_;
};

}  // namespace tinylamb::join_order

#endif  // TINYLAMB_PLAN_JOIN_ORDER_DPHYP_HPP
