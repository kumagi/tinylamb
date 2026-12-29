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
#include <span>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "plan/ir/column_id.hpp"
#include "plan/join_order/cdc.hpp"
#include "plan/join_order/ikkbz_lindp.hpp"

namespace tinylamb::join_order {

namespace detail {

[[nodiscard]] inline uint64_t FullMask64(size_t n) noexcept {
  return n >= 64 ? ~uint64_t{0} : ((uint64_t{1} << n) - 1U);
}

[[nodiscard]] inline uint64_t PrefixMask64(size_t inclusive_idx) noexcept {
  return inclusive_idx >= 63 ? ~uint64_t{0}
                             : ((uint64_t{1} << (inclusive_idx + 1U)) - 1U);
}

[[nodiscard]] inline uint64_t RelBitSetToMask64(
    const plan_ir::RelBitSet& bs) noexcept {
  uint64_t mask = 0;
  bs.ForEachBit([&](size_t b) {
    if (b < 64) mask |= (uint64_t{1} << b);
  });
  return mask;
}

[[nodiscard]] inline bool IsCommutativeJoin(JoinKind kind) noexcept {
  return kind == JoinKind::kInner || kind == JoinKind::kFullOuter;
}

}  // namespace detail

struct RelHyperEdge {
  plan_ir::RelBitSet left;   // TES left side
  plan_ir::RelBitSet right;  // TES right side
  JoinKind kind{JoinKind::kInner};
  std::vector<RelConflictRule> rules{};
  double selectivity{0.1};
  int32_t equiv_class{-1};
  // Optional syntactic eligibility set (relations the predicate references).
  // When set, a pair whose two sides first unite all of `ses` must apply this
  // edge (TES endpoints satisfied); otherwise no later join could evaluate
  // the predicate and the pair is rejected. Empty = no such check.
  plan_ir::RelBitSet ses{};
  // CD-C residual edge: applied at the first cut covering its TES, so it is
  // exempt from the `ses` applicability check above.
  bool residual{false};
  // True for symmetric inner-join hyperedges with no conflict rules and
  // `residual == false` (covering `left U right`). Any cut `(s1, s2)` that
  // unites `left U right` with both sides intersecting it evaluates this edge
  // once, avoiding exponential edge duplication and selectivity
  // double-counting.
  bool symmetric{false};
};

struct RelHyperGraph {
  // Optional per-edge column-key pair `(lhs_col, rhs_col)` for inner
  // column-equality predicates (identical keys denote the same column). When
  // provided parallel to `cdc_edges`, `FromCdcEdges` computes DSU-based
  // `equiv_class` IDs matching `Memo::BuildRelHyperGraph` so transitive inner
  // equi-joins do not multiply selectivity redundantly.
  struct EquivColPair {
    uint64_t lhs_col{0};
    uint64_t rhs_col{0};
    bool valid{false};
  };

  size_t num_relations{0};
  std::vector<double> base_rows;
  std::vector<RelHyperEdge> edges;

  [[nodiscard]] static RelHyperGraph FromCdcEdges(
      size_t num_relations, std::vector<double> base_rows,
      const std::vector<CdcEdge>& cdc_edges,
      std::span<const EquivColPair> equiv_pairs = {}) {
    RelHyperGraph g;
    g.num_relations = num_relations;
    g.base_rows = std::move(base_rows);
    g.edges.reserve(cdc_edges.size());
    for (const CdcEdge& ce : cdc_edges) {
      g.edges.push_back(RelHyperEdge{
          .left = ce.left,
          .right = ce.right,
          .kind = ce.kind,
          .rules = ce.rules,
          .selectivity = ce.selectivity,
          .ses = ce.ses,
          .residual = ce.residual,
      });
    }
    if (equiv_pairs.size() == cdc_edges.size() && !cdc_edges.empty()) {
      std::unordered_map<uint64_t, size_t> col_idx;
      std::vector<size_t> dsu;
      const auto get_col = [&](uint64_t key) -> size_t {
        const auto [it, ins] = col_idx.emplace(key, dsu.size());
        if (ins) {
          dsu.push_back(it->second);
        }
        return it->second;
      };
      const auto dsu_find = [&](size_t x) {
        while (dsu[x] != x) {
          dsu[x] = dsu[dsu[x]];
          x = dsu[x];
        }
        return x;
      };
      constexpr size_t kNoEc = std::numeric_limits<size_t>::max();
      std::vector<size_t> edge_dsu_col(cdc_edges.size(), kNoEc);
      for (size_t i = 0; i < cdc_edges.size(); ++i) {
        if (cdc_edges[i].kind == JoinKind::kInner &&
            cdc_edges[i].rules.empty() && equiv_pairs[i].valid) {
          const size_t a = dsu_find(get_col(equiv_pairs[i].lhs_col));
          const size_t b = dsu_find(get_col(equiv_pairs[i].rhs_col));
          if (a != b) {
            dsu[b] = a;
          }
          edge_dsu_col[i] = a;
        }
      }
      std::unordered_map<size_t, int32_t> root_to_ec;
      int32_t next_ec = 0;
      for (size_t i = 0; i < g.edges.size(); ++i) {
        if (edge_dsu_col[i] == kNoEc) {
          continue;
        }
        const size_t r = dsu_find(edge_dsu_col[i]);
        const auto [it, ins] = root_to_ec.emplace(r, next_ec);
        if (ins) {
          ++next_ec;
        }
        g.edges[i].equiv_class = it->second;
      }
    }
    return g;
  }
};

struct RelDpJoinNode {
  plan_ir::RelBitSet rels;
  int rel_idx{-1};  // >= 0 for leaf
  JoinKind kind{JoinKind::kInner};
  double rows{0.0};
  double log_rows{0.0};
  double cost{0.0};
  double log_cost{-std::numeric_limits<double>::infinity()};
  bool is_cross{false};
  std::shared_ptr<RelDpJoinNode> left;
  std::shared_ptr<RelDpJoinNode> right;
};

struct JoinCardinalityInput {
  const plan_ir::RelBitSet& lhs_rels;
  const plan_ir::RelBitSet& rhs_rels;
  double lhs_rows{1.0};
  double rhs_rows{1.0};
  JoinKind kind{JoinKind::kInner};
  double combined_selectivity{1.0};
  std::span<const size_t> edge_indices{};
};

struct JoinCostInput {
  double lhs_rows{1.0};
  double rhs_rows{1.0};
  double out_rows{1.0};
  JoinKind kind{JoinKind::kInner};
  bool is_cross{false};
  const plan_ir::RelBitSet* lhs_rels{nullptr};
  const plan_ir::RelBitSet* rhs_rels{nullptr};
  std::span<const size_t> edge_indices{};
};

using JoinCardinalityFn = std::function<double(const JoinCardinalityInput&)>;
using JoinCostFn = std::function<double(const JoinCostInput&)>;
using EmitPairFn = std::function<void(const std::shared_ptr<RelDpJoinNode>&)>;
using DeadlineFn = LargeJoinDeadlineFn;

struct DpHypOptions {
  static constexpr size_t kDefaultMaxPairs = 10000;
  static constexpr size_t kDefaultMaxVisits = 8 * kDefaultMaxPairs;
  static constexpr size_t kDeadlineCheckInterval = 1024;

  size_t max_pairs{kDefaultMaxPairs};
  size_t max_visits{kDefaultMaxVisits};  // 0 => 8 * max_pairs
  JoinCardinalityFn cardinality_fn{};
  JoinCostFn cost_fn{};
  // Optional hook invoked for each valid, conflict-free (lhs, rhs) join node
  // produced during exact DPhyp (N <= 64), including per-component cuts and
  // cross-component merges on disconnected graphs.
  EmitPairFn emit_pair_fn{};
  DeadlineFn deadline_fn{};
};

enum class JoinOrderStage : uint8_t {
  kExactDphyp = 0,
  kIkkbzLinDp = 1,
  kCdcGoo = 2,
};

struct RelDpHypResult {
  std::shared_ptr<RelDpJoinNode> root;
  size_t pairs_evaluated{0};
  size_t visits{0};
  bool truncated{false};
  bool deadline_exceeded{false};
  JoinOrderStage stage{JoinOrderStage::kExactDphyp};
};

// Three-stage adaptive bottom-up Moerkotte-Neumann DPhyp with CD-C conflict
// checking over arbitrary relation counts:
// 1. N <= 64: single-word uint64_t exact DPhyp while `pairs < max_pairs`,
//    `visits < max_visits`, and `deadline_fn` (checked every 1024 visits) is
//    not expired. No hardcoded N > 14 cliff.
// 2. Fallback on truncation, disconnected graph, or N > 64: routes pure binary
//    inner graphs directly to `SolveLargeJoinGraph` (IKKBZ + GOO + LinDP).
// 3. Fallback for non-inner / hyperedge / conflict-rule graphs: CD-C GOO.
class RelDpHypSolver {
 public:
  [[nodiscard]] static size_t DefaultMaxVisits(size_t max_pairs) noexcept {
    constexpr size_t kMax = std::numeric_limits<size_t>::max();
    return max_pairs > kMax / 8 ? kMax : 8 * max_pairs;
  }

  explicit RelDpHypSolver(const RelHyperGraph& graph, DpHypOptions options = {})
      : graph_(graph),
        options_(std::move(options)),
        max_pairs_(options_.max_pairs),
        max_visits_(options_.max_visits == 0
                        ? DefaultMaxVisits(options_.max_pairs)
                        : options_.max_visits) {}

  [[nodiscard]] RelDpHypResult Solve() {
    RelDpHypResult res;
    const size_t n = graph_.num_relations;
    if (n == 0 || graph_.base_rows.size() != n) {
      return res;
    }
    if (n == 1) {
      res.root = MakeLeaf(0);
      res.stage = JoinOrderStage::kExactDphyp;
      return res;
    }
    if (options_.deadline_fn && options_.deadline_fn()) {
      res.root = SolveFallback(&res.stage, nullptr, /*fast_only=*/true);
      res.truncated = true;
      res.deadline_exceeded = true;
      return res;
    }

    // Decompose disconnected graphs into independent components first so
    // exact DPhyp results are preserved per component instead of discarding
    // dp_ and falling back on the entire graph. Unite conflict-rule endpoints
    // so CD-C constraints never straddle separate components.
    detail::Dsu dsu(n);
    for (const RelHyperEdge& e : graph_.edges) {
      if (e.left.Empty() || e.right.Empty() || e.left.Intersects(e.right) ||
          *e.left.MaxBit() >= n || *e.right.MaxBit() >= n) {
        continue;
      }
      const size_t anchor = *e.left.MinBit();
      e.left.ForEachBit([&](size_t b) { dsu.Unite(anchor, b); });
      e.right.ForEachBit([&](size_t b) { dsu.Unite(anchor, b); });
      if (!e.residual) {
        e.ses.ForEachBit([&](size_t b) {
          if (b < n) dsu.Unite(anchor, b);
        });
      }
      for (const RelConflictRule& r : e.rules) {
        r.trigger.ForEachBit([&](size_t b) {
          if (b < n) dsu.Unite(anchor, b);
        });
        r.required.ForEachBit([&](size_t b) {
          if (b < n) dsu.Unite(anchor, b);
        });
      }
    }
    std::unordered_map<size_t, std::vector<size_t>> comp_map;
    for (size_t i = 0; i < n; ++i) {
      comp_map[dsu.Find(i)].push_back(i);
    }
    if (comp_map.size() == 1) {
      return SolveConnected();
    }

    std::vector<std::vector<size_t>> comps;
    comps.reserve(comp_map.size());
    for (auto& [_, members] : comp_map) comps.push_back(std::move(members));
    std::sort(comps.begin(), comps.end(), [](const auto& a, const auto& b) {
      return a.front() < b.front();
    });

    std::vector<size_t> comp_of(n, 0);
    std::vector<size_t> local_id(n, 0);
    for (size_t ci = 0; ci < comps.size(); ++ci) {
      for (size_t li = 0; li < comps[ci].size(); ++li) {
        comp_of[comps[ci][li]] = ci;
        local_id[comps[ci][li]] = li;
      }
    }
    std::vector<std::vector<size_t>> comp_edges(comps.size());
    for (size_t ei = 0; ei < graph_.edges.size(); ++ei) {
      const RelHyperEdge& e = graph_.edges[ei];
      if (e.left.Empty() || e.right.Empty() || e.left.Intersects(e.right) ||
          *e.left.MaxBit() >= n || *e.right.MaxBit() >= n) {
        continue;
      }
      comp_edges[comp_of[*e.left.MinBit()]].push_back(ei);
    }

    std::vector<std::shared_ptr<RelDpJoinNode>> roots;
    roots.reserve(comps.size());
    for (size_t ci = 0; ci < comps.size(); ++ci) {
      const auto& members = comps[ci];
      const size_t m = members.size();
      if (m == 1) {
        roots.push_back(MakeLeaf(members[0]));
        continue;
      }
      RelHyperGraph sub;
      sub.num_relations = m;
      sub.base_rows.reserve(m);
      for (size_t r : members) sub.base_rows.push_back(graph_.base_rows[r]);
      const auto& orig_eids = comp_edges[ci];
      sub.edges.reserve(orig_eids.size());
      const auto remap_in = [&](const plan_ir::RelBitSet& bs,
                                bool keep_oor) -> plan_ir::RelBitSet {
        plan_ir::RelBitSet out;
        bs.ForEachBit([&](size_t b) {
          if (b < n) {
            out.Set(local_id[b]);
          } else if (keep_oor) {
            out.Set(m);
          }
        });
        return out;
      };
      for (size_t ei : orig_eids) {
        const RelHyperEdge& e = graph_.edges[ei];
        RelHyperEdge se;
        se.left = remap_in(e.left, false);
        se.right = remap_in(e.right, false);
        se.kind = e.kind;
        se.selectivity = e.selectivity;
        se.equiv_class = e.equiv_class;
        if (!e.residual) {
          se.ses = remap_in(e.ses, true);
        }
        se.residual = e.residual;
        se.symmetric = e.symmetric;
        se.rules.reserve(e.rules.size());
        for (const RelConflictRule& r : e.rules) {
          se.rules.push_back(RelConflictRule{
              .trigger = remap_in(r.trigger, false),
              .required = remap_in(r.required, true),
          });
        }
        sub.edges.push_back(std::move(se));
      }

      const auto remap_out =
          [&](const plan_ir::RelBitSet& bs) -> plan_ir::RelBitSet {
        plan_ir::RelBitSet out;
        bs.ForEachBit([&](size_t b) {
          if (b < m) out.Set(members[b]);
        });
        return out;
      };
      DpHypOptions sub_opts;
      const size_t rem_pairs = max_pairs_ > res.pairs_evaluated
                                   ? max_pairs_ - res.pairs_evaluated
                                   : 0;
      const size_t rem_visits =
          max_visits_ > res.visits ? max_visits_ - res.visits : 0;
      sub_opts.max_pairs = rem_pairs;
      sub_opts.max_visits = rem_visits == 0 ? 1 : rem_visits;
      sub_opts.deadline_fn = options_.deadline_fn;
      if (options_.cardinality_fn) {
        sub_opts.cardinality_fn = [&](const JoinCardinalityInput& in) {
          const plan_ir::RelBitSet gl = remap_out(in.lhs_rels);
          const plan_ir::RelBitSet gr = remap_out(in.rhs_rels);
          std::vector<size_t> ge;
          ge.reserve(in.edge_indices.size());
          for (size_t lei : in.edge_indices) {
            if (lei < orig_eids.size()) ge.push_back(orig_eids[lei]);
          }
          return options_.cardinality_fn(JoinCardinalityInput{
              .lhs_rels = gl,
              .rhs_rels = gr,
              .lhs_rows = in.lhs_rows,
              .rhs_rows = in.rhs_rows,
              .kind = in.kind,
              .combined_selectivity = in.combined_selectivity,
              .edge_indices = ge,
          });
        };
      }
      if (options_.cost_fn) {
        sub_opts.cost_fn = [&](const JoinCostInput& in) {
          const plan_ir::RelBitSet gl = in.lhs_rels != nullptr
                                            ? remap_out(*in.lhs_rels)
                                            : plan_ir::RelBitSet{};
          const plan_ir::RelBitSet gr = in.rhs_rels != nullptr
                                            ? remap_out(*in.rhs_rels)
                                            : plan_ir::RelBitSet{};
          std::vector<size_t> ge;
          ge.reserve(in.edge_indices.size());
          for (size_t lei : in.edge_indices) {
            if (lei < orig_eids.size()) ge.push_back(orig_eids[lei]);
          }
          return options_.cost_fn(JoinCostInput{
              .lhs_rows = in.lhs_rows,
              .rhs_rows = in.rhs_rows,
              .out_rows = in.out_rows,
              .kind = in.kind,
              .is_cross = in.is_cross,
              .lhs_rels = in.lhs_rels != nullptr ? &gl : nullptr,
              .rhs_rels = in.rhs_rels != nullptr ? &gr : nullptr,
              .edge_indices = ge,
          });
        };
      }
      // Key by shared_ptr so cached nodes stay alive for the component solve,
      // avoiding address-reuse ABA while keeping remapping O(1) amortized.
      std::unordered_map<std::shared_ptr<RelDpJoinNode>,
                         std::shared_ptr<RelDpJoinNode>>
          remap_cache;
      if (options_.emit_pair_fn) {
        sub_opts.emit_pair_fn =
            [&](const std::shared_ptr<RelDpJoinNode>& cand) {
              if (!cand) {
                return;
              }
              auto clone_remap =
                  [&](auto& self, const std::shared_ptr<RelDpJoinNode>& node,
                      bool cacheable) -> std::shared_ptr<RelDpJoinNode> {
                if (!node) {
                  return nullptr;
                }
                if (cacheable) {
                  if (const auto it = remap_cache.find(node);
                      it != remap_cache.end()) {
                    return it->second;
                  }
                }
                auto out = std::make_shared<RelDpJoinNode>(*node);
                if (node->rel_idx >= 0) {
                  const size_t orig =
                      members[static_cast<size_t>(node->rel_idx)];
                  out->rel_idx = static_cast<int>(orig);
                  out->rels = plan_ir::RelBitSet::Single(orig);
                } else {
                  out->left = self(self, node->left, /*cacheable=*/true);
                  out->right = self(self, node->right, /*cacheable=*/true);
                  out->rels = out->left && out->right
                                  ? out->left->rels.Union(out->right->rels)
                                  : remap_out(node->rels);
                }
                if (cacheable) {
                  remap_cache.emplace(node, out);
                }
                return out;
              };
              options_.emit_pair_fn(
                  clone_remap(clone_remap, cand, /*cacheable=*/false));
            };
      }

      RelDpHypResult sr;
      RelDpHypSolver sub_solver(sub, std::move(sub_opts));
      if (res.deadline_exceeded || rem_pairs == 0 || rem_visits == 0) {
        sr.root = sub_solver.SolveFallback(&sr.stage, &sr.deadline_exceeded,
                                           /*fast_only=*/res.deadline_exceeded);
        if (sr.root && m <= 64 &&
            (options_.cost_fn || options_.cardinality_fn) &&
            !res.deadline_exceeded && !sr.deadline_exceeded) {
          sub_solver.PrepareFastEdges(m);
          sub_solver.RescoreTree64(*sr.root);
        }
        sr.truncated = true;
      } else {
        sr = sub_solver.SolveConnected();
      }
      res.pairs_evaluated += sr.pairs_evaluated;
      res.visits += sr.visits;
      res.truncated = res.truncated || sr.truncated;
      res.deadline_exceeded = res.deadline_exceeded || sr.deadline_exceeded;
      if (static_cast<uint8_t>(sr.stage) > static_cast<uint8_t>(res.stage)) {
        res.stage = sr.stage;
      }
      if (!sr.root) {
        res.root = nullptr;
        return res;
      }
      RemapDpNode(sr.root, members);
      roots.push_back(std::move(sr.root));
    }
    res.root = CombineComponentRoots(std::move(roots));
    return res;
  }

  // Directly runs the Stage 2/3 fallback (`IKKBZ + LinDP` or `CD-C GOO`).
  // When `fast_only` is true (deadline already expired), skips O(N^3) work and
  // does not re-invoke `deadline_fn` (returns an O(N + E) left-deep tree for
  // pure binary inner graphs, or `nullptr` for non-inner/hyperedge graphs).
  [[nodiscard]] std::shared_ptr<RelDpJoinNode> SolveFallback(
      JoinOrderStage* stage_out = nullptr,
      bool* deadline_exceeded_out = nullptr, bool fast_only = false) const {
    const size_t n = graph_.num_relations;
    if (n == 0 || graph_.base_rows.size() != n) {
      return nullptr;
    }
    LargeJoinGraph lg;
    lg.num_relations = n;
    lg.base_rows = graph_.base_rows;
    lg.edges.reserve(graph_.edges.size());
    bool non_inner_or_hyper = false;
    for (const RelHyperEdge& e : graph_.edges) {
      if (e.left.Empty() || e.right.Empty() || e.left.Intersects(e.right)) {
        continue;
      }
      if (*e.left.MaxBit() >= n || *e.right.MaxBit() >= n) {
        continue;
      }
      const bool binary = e.left.PopCount() == 1 && e.right.PopCount() == 1;
      if (!binary || e.kind != JoinKind::kInner || !e.rules.empty()) {
        non_inner_or_hyper = true;
      }
      LargeJoinEdge le;
      le.selectivity = e.selectivity;
      le.equiv_class = e.equiv_class;
      le.kind = e.kind;
      le.rules = e.rules;
      le.symmetric = e.symmetric && e.kind == JoinKind::kInner &&
                     e.rules.empty() && !e.residual;
      if (!e.residual && !e.ses.Empty() && *e.ses.MaxBit() < n) {
        le.ses = e.ses;
        non_inner_or_hyper =
            non_inner_or_hyper || e.ses != e.left.Union(e.right);
      }
      if (binary) {
        le.left = *e.left.MinBit();
        le.right = *e.right.MinBit();
      } else {
        le.left_rels = e.left;
        le.right_rels = e.right;
      }
      lg.edges.push_back(std::move(le));
    }
    if (stage_out != nullptr) {
      *stage_out = non_inner_or_hyper ? JoinOrderStage::kCdcGoo
                                      : JoinOrderStage::kIkkbzLinDp;
    }
    auto lin_root =
        SolveLargeJoinGraph(lg, fast_only ? DeadlineFn{} : options_.deadline_fn,
                            deadline_exceeded_out, fast_only);
    if (!lin_root) {
      return nullptr;
    }
    return ConvertLinDpNode(lin_root);
  }

 private:
  struct FastRule {
    uint64_t trigger{0};
    uint64_t required{0};
    bool req_out_of_range{false};
  };

  struct FastEdge {
    uint64_t left{0};
    uint64_t right{0};
    uint64_t span{0};
    uint64_t ses{0};
    JoinKind kind{JoinKind::kInner};
    double log_sel{0.0};
    int32_t equiv_class{-1};
    size_t orig_idx{0};
    bool symmetric{false};
    std::vector<FastRule> rules;
  };

  [[nodiscard]] static bool MatchEdgeCut(const FastEdge& e, uint64_t s1,
                                         uint64_t s2, bool* fwd,
                                         bool* bwd) noexcept {
    if (e.symmetric) {
      *fwd = (e.span & s1) != 0 && (e.span & s2) != 0 &&
             (e.span & ~(s1 | s2)) == 0;
      *bwd = false;
      return *fwd;
    }
    *fwd = (e.left & s1) == e.left && (e.right & s2) == e.right;
    *bwd = (e.left & s2) == e.left && (e.right & s1) == e.right;
    return *fwd || *bwd;
  }

  [[nodiscard]] static bool IsCheaper(const RelDpJoinNode& a,
                                      const RelDpJoinNode& b) noexcept {
    if (std::isfinite(a.cost) && std::isfinite(b.cost) && a.cost < 1e300 &&
        b.cost < 1e300 && a.cost != b.cost) {
      return a.cost < b.cost;
    }
    return a.log_cost < b.log_cost;
  }

  [[nodiscard]] std::shared_ptr<RelDpJoinNode> MakeLeaf(size_t idx) const {
    auto leaf = std::make_shared<RelDpJoinNode>();
    leaf->rels = plan_ir::RelBitSet::Single(idx);
    leaf->rel_idx = static_cast<int>(idx);
    leaf->rows = detail::SanitizeRows(graph_.base_rows[idx]);
    leaf->log_rows = detail::SafeLog(leaf->rows);
    leaf->cost = 0.0;
    leaf->log_cost = -std::numeric_limits<double>::infinity();
    return leaf;
  }

  [[nodiscard]] static std::shared_ptr<RelDpJoinNode> ConvertLinDpNode(
      const std::shared_ptr<LinDpNode>& root) {
    struct Frame {
      const LinDpNode* src{nullptr};
      std::shared_ptr<RelDpJoinNode> dst;
      bool expanded{false};
    };
    auto out_root = std::make_shared<RelDpJoinNode>();
    std::vector<Frame> stack;
    stack.push_back(Frame{.src = root.get(), .dst = out_root});
    while (!stack.empty()) {
      Frame& f = stack.back();
      const LinDpNode* src = f.src;
      auto dst = f.dst;
      if (src->rel_idx >= 0) {
        dst->rel_idx = src->rel_idx;
        dst->kind = src->kind;
        dst->rows = src->rows;
        dst->log_rows = src->log_rows;
        dst->cost = src->cost;
        dst->log_cost = src->log_cost;
        dst->is_cross = src->is_cross;
        dst->rels =
            plan_ir::RelBitSet::Single(static_cast<size_t>(src->rel_idx));
        stack.pop_back();
        continue;
      }
      if (!f.expanded) {
        f.expanded = true;
        dst->kind = src->kind;
        dst->rows = src->rows;
        dst->log_rows = src->log_rows;
        dst->cost = src->cost;
        dst->log_cost = src->log_cost;
        dst->is_cross = src->is_cross;
        dst->left = std::make_shared<RelDpJoinNode>();
        dst->right = std::make_shared<RelDpJoinNode>();
        stack.push_back(Frame{.src = src->right.get(), .dst = dst->right});
        stack.push_back(Frame{.src = src->left.get(), .dst = dst->left});
        continue;
      }
      dst->rels = dst->left->rels.Union(dst->right->rels);
      stack.pop_back();
    }
    return out_root;
  }

  void PrepareFastEdges(size_t n) {
    fast_edges_.clear();
    fast_edges_.reserve(graph_.edges.size());
    for (size_t i = 0; i < graph_.edges.size(); ++i) {
      const RelHyperEdge& e = graph_.edges[i];
      if (e.left.Empty() || e.right.Empty() || e.left.Intersects(e.right)) {
        continue;
      }
      if (*e.left.MaxBit() >= n || *e.right.MaxBit() >= n) {
        continue;
      }
      FastEdge fe;
      fe.left = detail::RelBitSetToMask64(e.left);
      fe.right = detail::RelBitSetToMask64(e.right);
      fe.span = fe.left | fe.right;
      fe.symmetric = e.symmetric && e.kind == JoinKind::kInner &&
                     e.rules.empty() && !e.residual;
      if (!e.residual && !e.ses.Empty() && *e.ses.MaxBit() < n) {
        fe.ses = detail::RelBitSetToMask64(e.ses);
      }
      fe.kind = e.kind;
      fe.log_sel = std::log(detail::SanitizeSelectivity(e.selectivity));
      fe.equiv_class = e.equiv_class;
      fe.orig_idx = i;
      fe.rules.reserve(e.rules.size());
      for (const RelConflictRule& r : e.rules) {
        if (!r.trigger.Empty() && !r.required.Empty()) {
          const uint64_t trig =
              detail::RelBitSetToMask64(r.trigger) & detail::FullMask64(n);
          if (trig == 0) continue;
          const bool out_of_range = *r.required.MaxBit() >= n;
          fe.rules.push_back(FastRule{
              .trigger = trig,
              .required = detail::RelBitSetToMask64(r.required),
              .req_out_of_range = out_of_range,
          });
        }
      }
      fast_edges_.push_back(std::move(fe));
    }
  }

  [[nodiscard]] RelDpHypResult SolveConnected() {
    RelDpHypResult res;
    const size_t n = graph_.num_relations;
    if (n > 64) {
      res.root = SolveFallback(&res.stage, &res.deadline_exceeded,
                               /*fast_only=*/false);
      res.truncated = true;
      return res;
    }

    PrepareFastEdges(n);
    dp_.clear();
    pairs_ = 0;
    visits_ = 0;
    last_deadline_check_ = 0;
    truncated_ = false;
    deadline_exceeded_ = false;

    for (size_t i = 0; i < n; ++i) {
      dp_[uint64_t{1} << i] = MakeLeaf(i);
    }

    // Iterate nodes in reverse order (n - 1 down to 0) per Moerkotte-Neumann.
    for (size_t rev = n; rev > 0; --rev) {
      if (ShouldStop()) {
        break;
      }
      const size_t i = rev - 1;
      const uint64_t s = uint64_t{1} << i;
      const uint64_t b = detail::PrefixMask64(i);
      EmitCsg(s);
      EnumerateCsgRec(s, b);
    }

    const uint64_t full = detail::FullMask64(n);
    res.pairs_evaluated = pairs_;
    res.visits = visits_;
    res.deadline_exceeded = deadline_exceeded_;
    auto it = dp_.find(full);
    if (!truncated_ && it != dp_.end()) {
      res.root = it->second;
      res.truncated = false;
      res.stage = JoinOrderStage::kExactDphyp;
      return res;
    }

    JoinOrderStage fb_stage = JoinOrderStage::kIkkbzLinDp;
    auto fb_root = SolveFallback(&fb_stage, &res.deadline_exceeded,
                                 /*fast_only=*/deadline_exceeded_);
    if (fb_root && (options_.cost_fn || options_.cardinality_fn) &&
        (it != dp_.end() || !deadline_exceeded_)) {
      RescoreTree64(*fb_root);
    }
    res.truncated = true;
    if (it != dp_.end() && (!fb_root || !IsCheaper(*fb_root, *it->second))) {
      res.root = it->second;
      res.stage = JoinOrderStage::kExactDphyp;
    } else {
      res.root = std::move(fb_root);
      res.stage = fb_stage;
    }
    return res;
  }

  // Rescores a fallback tree (built under IKKBZ/LinDP/CD-C GOO's internal
  // log-cost model) bottom-up using `options_.cardinality_fn` and
  // `options_.cost_fn` so `IsCheaper(*it->second, *fb_root)` and returned
  // `root->cost` stay in consistent units.
  void RescoreTree64(RelDpJoinNode& root) {
    struct Frame {
      RelDpJoinNode* node{nullptr};
      bool expanded{false};
    };
    std::vector<Frame> stack{{&root, false}};
    while (!stack.empty()) {
      Frame& f = stack.back();
      RelDpJoinNode* cur = f.node;
      if (cur == nullptr) {
        stack.pop_back();
        continue;
      }
      if (cur->rel_idx >= 0 || !cur->left || !cur->right) {
        if (cur->rel_idx >= 0 &&
            static_cast<size_t>(cur->rel_idx) < graph_.base_rows.size()) {
          cur->rows = detail::SanitizeRows(
              graph_.base_rows[static_cast<size_t>(cur->rel_idx)]);
          cur->log_rows = detail::SafeLog(cur->rows);
        }
        cur->cost = 0.0;
        cur->log_cost = -std::numeric_limits<double>::infinity();
        stack.pop_back();
        continue;
      }
      if (!f.expanded) {
        f.expanded = true;
        stack.push_back({cur->right.get(), false});
        stack.push_back({cur->left.get(), false});
        continue;
      }
      stack.pop_back();
      const RelDpJoinNode& lhs = *cur->left;
      const RelDpJoinNode& rhs = *cur->right;
      const uint64_t s1 = detail::RelBitSetToMask64(lhs.rels);
      const uint64_t s2 = detail::RelBitSetToMask64(rhs.rels);
      matched_edges_.clear();
      seen_ecs_.clear();
      double log_sel = 0.0;
      for (const FastEdge& e : fast_edges_) {
        bool fwd = false;
        bool bwd = false;
        if (!MatchEdgeCut(e, s1, s2, &fwd, &bwd)) {
          continue;
        }
        if (bwd && !detail::IsCommutativeJoin(e.kind)) {
          continue;
        }
        if (e.equiv_class >= 0) {
          auto eit = std::find_if(
              seen_ecs_.begin(), seen_ecs_.end(),
              [&](const auto& kv) { return kv.first == e.equiv_class; });
          if (eit == seen_ecs_.end()) {
            seen_ecs_.emplace_back(e.equiv_class, e.log_sel);
          } else {
            eit->second = std::min(eit->second, e.log_sel);
          }
        } else {
          log_sel += e.log_sel;
        }
        matched_edges_.push_back(e.orig_idx);
      }
      for (const auto& kv : seen_ecs_) {
        log_sel += kv.second;
      }
      const bool is_cross = cur->is_cross || matched_edges_.empty();
      double log_out = 0.0;
      double out_rows = 1.0;
      if (options_.cardinality_fn) {
        const JoinCardinalityInput ci{
            .lhs_rels = lhs.rels,
            .rhs_rels = rhs.rels,
            .lhs_rows = lhs.rows,
            .rhs_rows = rhs.rows,
            .kind = cur->kind,
            .combined_selectivity =
                is_cross ? 1.0 : std::clamp(detail::SafeExp(log_sel), 0.0, 1.0),
            .edge_indices = matched_edges_,
        };
        out_rows = detail::SanitizeRows(options_.cardinality_fn(ci));
        log_out = detail::SafeLog(out_rows);
      } else if (is_cross) {
        log_out = std::max(0.0, lhs.log_rows + rhs.log_rows);
        out_rows = std::max(1.0, detail::SafeExp(log_out));
      } else {
        log_out = detail::EstimateJoinLogRows(lhs.log_rows, rhs.log_rows,
                                              log_sel, cur->kind);
        out_rows = std::max(1.0, detail::SafeExp(log_out));
      }
      double log_total = 0.0;
      double total_cost = 0.0;
      if (options_.cost_fn) {
        const JoinCostInput ki{
            .lhs_rows = lhs.rows,
            .rhs_rows = rhs.rows,
            .out_rows = out_rows,
            .kind = cur->kind,
            .is_cross = is_cross,
            .lhs_rels = &lhs.rels,
            .rhs_rels = &rhs.rels,
            .edge_indices = matched_edges_,
        };
        double local = options_.cost_fn(ki);
        if (std::isnan(local) || local < 0.0) local = 0.0;
        if (!std::isfinite(local)) local = std::numeric_limits<double>::max();
        log_total =
            detail::LogAddExp(detail::LogAddExp(lhs.log_cost, rhs.log_cost),
                              detail::SafeLog(local));
        const double sum = lhs.cost + rhs.cost + local;
        total_cost =
            std::isfinite(sum) ? sum : std::numeric_limits<double>::max();
      } else {
        const double log_local = detail::EstimateJoinLocalLogCost(
            lhs.log_rows, rhs.log_rows, log_out,
            /*apply_cross_penalty=*/is_cross);
        log_total = detail::LogAddExp(
            detail::LogAddExp(lhs.log_cost, rhs.log_cost), log_local);
        total_cost = detail::SafeExp(log_total);
      }
      cur->rows = out_rows;
      cur->log_rows = log_out;
      cur->cost = total_cost;
      cur->log_cost = log_total;
    }
  }

  static void RemapDpNode(const std::shared_ptr<RelDpJoinNode>& root,
                          const std::vector<size_t>& members) {
    if (!root) return;
    struct Frame {
      RelDpJoinNode* node;
      bool expanded;
    };
    std::vector<Frame> stack{{root.get(), false}};
    while (!stack.empty()) {
      Frame& f = stack.back();
      RelDpJoinNode* cur = f.node;
      if (cur->rel_idx >= 0) {
        const size_t orig = members[static_cast<size_t>(cur->rel_idx)];
        cur->rel_idx = static_cast<int>(orig);
        cur->rels = plan_ir::RelBitSet::Single(orig);
        stack.pop_back();
        continue;
      }
      if (!f.expanded) {
        f.expanded = true;
        if (cur->right) stack.push_back({cur->right.get(), false});
        if (cur->left) stack.push_back({cur->left.get(), false});
        continue;
      }
      cur->rels = cur->left->rels.Union(cur->right->rels);
      stack.pop_back();
    }
  }

  [[nodiscard]] std::shared_ptr<RelDpJoinNode> CombineComponentRoots(
      std::vector<std::shared_ptr<RelDpJoinNode>> comps) const {
    if (comps.empty()) return nullptr;
    while (comps.size() > 1) {
      size_t a = 0;
      size_t b = 1;
      auto less_rows = [&](size_t i, size_t j) {
        if (comps[i]->log_rows != comps[j]->log_rows) {
          return comps[i]->log_rows < comps[j]->log_rows;
        }
        return comps[i]->log_cost < comps[j]->log_cost;
      };
      if (less_rows(b, a)) std::swap(a, b);
      for (size_t i = 2; i < comps.size(); ++i) {
        if (less_rows(i, a)) {
          b = a;
          a = i;
        } else if (less_rows(i, b)) {
          b = i;
        }
      }
      const auto& lhs = comps[a];
      const auto& rhs = comps[b];
      double log_out = std::max(0.0, lhs->log_rows + rhs->log_rows);
      double out_rows = std::max(1.0, detail::SafeExp(log_out));
      if (options_.cardinality_fn) {
        const JoinCardinalityInput ci{
            .lhs_rels = lhs->rels,
            .rhs_rels = rhs->rels,
            .lhs_rows = lhs->rows,
            .rhs_rows = rhs->rows,
            .kind = JoinKind::kInner,
            .combined_selectivity = 1.0,
            .edge_indices = {},
        };
        out_rows = detail::SanitizeRows(options_.cardinality_fn(ci));
        log_out = detail::SafeLog(out_rows);
      }
      double log_total = 0.0;
      double total_cost = 0.0;
      if (options_.cost_fn) {
        const JoinCostInput ki{
            .lhs_rows = lhs->rows,
            .rhs_rows = rhs->rows,
            .out_rows = out_rows,
            .kind = JoinKind::kInner,
            .is_cross = true,
            .lhs_rels = &lhs->rels,
            .rhs_rels = &rhs->rels,
        };
        double local = options_.cost_fn(ki);
        if (std::isnan(local) || local < 0.0) local = 0.0;
        if (!std::isfinite(local)) local = std::numeric_limits<double>::max();
        log_total =
            detail::LogAddExp(detail::LogAddExp(lhs->log_cost, rhs->log_cost),
                              detail::SafeLog(local));
        const double sum = lhs->cost + rhs->cost + local;
        total_cost =
            std::isfinite(sum) ? sum : std::numeric_limits<double>::max();
      } else {
        const double log_local = detail::EstimateJoinLocalLogCost(
            lhs->log_rows, rhs->log_rows, log_out,
            /*apply_cross_penalty=*/false);
        log_total = detail::LogAddExp(
            detail::LogAddExp(lhs->log_cost, rhs->log_cost), log_local);
        total_cost = detail::SafeExp(log_total);
      }
      auto merged = std::make_shared<RelDpJoinNode>();
      merged->rels = lhs->rels.Union(rhs->rels);
      merged->kind = JoinKind::kInner;
      merged->rows = out_rows;
      merged->log_rows = log_out;
      merged->cost = total_cost;
      merged->log_cost = log_total;
      merged->is_cross = true;
      merged->left = lhs;
      merged->right = rhs;
      if (options_.emit_pair_fn) {
        options_.emit_pair_fn(merged);
      }
      const size_t hi = std::max(a, b);
      const size_t lo = std::min(a, b);
      comps.erase(comps.begin() + static_cast<std::ptrdiff_t>(hi));
      comps.erase(comps.begin() + static_cast<std::ptrdiff_t>(lo));
      comps.push_back(std::move(merged));
    }
    return comps.front();
  }

  [[nodiscard]] bool Connected64(uint64_t s1, uint64_t s2) const noexcept {
    for (const FastEdge& e : fast_edges_) {
      bool fwd = false;
      bool bwd = false;
      if (MatchEdgeCut(e, s1, s2, &fwd, &bwd)) {
        return true;
      }
    }
    return false;
  }

  [[nodiscard]] uint64_t Neighborhood64(uint64_t s, uint64_t x) const noexcept {
    uint64_t n = 0;
    const uint64_t forbid = s | x;
    for (const FastEdge& e : fast_edges_) {
      if (e.symmetric) {
        const uint64_t rem = e.span & ~s;
        if ((e.span & s) != 0 && rem != 0 && (rem & forbid) == 0) {
          n |= (rem & (uint64_t{0} - rem));
        }
        continue;
      }
      if ((e.left & s) == e.left && (e.right & forbid) == 0) {
        n |= (e.right & (uint64_t{0} - e.right));
      }
      if ((e.right & s) == e.right && (e.left & forbid) == 0) {
        n |= (e.left & (uint64_t{0} - e.left));
      }
    }
    return n;
  }

  [[nodiscard]] bool ShouldStop() {
    if (truncated_) return true;
    if (pairs_ >= max_pairs_ || visits_ >= max_visits_) {
      truncated_ = true;
      return true;
    }
    if (options_.deadline_fn && (visits_ - last_deadline_check_) >=
                                    DpHypOptions::kDeadlineCheckInterval) {
      last_deadline_check_ = visits_;
      if (options_.deadline_fn()) {
        truncated_ = true;
        deadline_exceeded_ = true;
        return true;
      }
    }
    return false;
  }

  [[nodiscard]] std::shared_ptr<RelDpJoinNode> TryJoin64(
      uint64_t s1, uint64_t s2, const std::shared_ptr<RelDpJoinNode>& lhs,
      const std::shared_ptr<RelDpJoinNode>& rhs) {
    const uint64_t both = s1 | s2;
    matched_edges_.clear();
    seen_ecs_.clear();
    bool has_inner = false;
    bool has_non_inner = false;
    JoinKind kind = JoinKind::kInner;
    double log_sel = 0.0;

    for (const FastEdge& e : fast_edges_) {
      bool fwd = false;
      bool bwd = false;
      if (!MatchEdgeCut(e, s1, s2, &fwd, &bwd)) {
        // This pair first unites every relation the predicate references, so
        // it is the only join that can still evaluate it; an unsatisfied TES
        // endpoint here would silently drop the predicate from the plan.
        if (e.ses != 0 && (e.ses & s1) != 0 && (e.ses & s2) != 0 &&
            (e.ses & ~both) == 0) {
          return nullptr;
        }
        continue;
      }
      if (bwd && !detail::IsCommutativeJoin(e.kind)) {
        return nullptr;
      }
      for (const FastRule& r : e.rules) {
        if ((both & r.trigger) != 0 &&
            (r.req_out_of_range || (both & r.required) != r.required)) {
          return nullptr;
        }
      }
      if (e.kind != JoinKind::kInner) {
        if (has_non_inner || has_inner) {
          return nullptr;
        }
        has_non_inner = true;
        kind = e.kind;
      } else {
        if (has_non_inner) {
          return nullptr;
        }
        has_inner = true;
      }
      if (e.equiv_class >= 0) {
        auto it = std::find_if(
            seen_ecs_.begin(), seen_ecs_.end(),
            [&](const auto& kv) { return kv.first == e.equiv_class; });
        if (it == seen_ecs_.end()) {
          seen_ecs_.emplace_back(e.equiv_class, e.log_sel);
        } else {
          it->second = std::min(it->second, e.log_sel);
        }
      } else {
        log_sel += e.log_sel;
      }
      matched_edges_.push_back(e.orig_idx);
    }
    if (matched_edges_.empty()) {
      return nullptr;
    }
    for (const auto& kv : seen_ecs_) {
      log_sel += kv.second;
    }

    double log_out = 0.0;
    double out_rows = 1.0;
    if (options_.cardinality_fn) {
      const JoinCardinalityInput ci{
          .lhs_rels = lhs->rels,
          .rhs_rels = rhs->rels,
          .lhs_rows = lhs->rows,
          .rhs_rows = rhs->rows,
          .kind = kind,
          .combined_selectivity =
              std::clamp(detail::SafeExp(log_sel), 0.0, 1.0),
          .edge_indices = matched_edges_,
      };
      out_rows = detail::SanitizeRows(options_.cardinality_fn(ci));
      log_out = detail::SafeLog(out_rows);
    } else {
      log_out = detail::EstimateJoinLogRows(lhs->log_rows, rhs->log_rows,
                                            log_sel, kind);
      out_rows = std::max(1.0, detail::SafeExp(log_out));
    }

    double log_total = 0.0;
    double total_cost = 0.0;
    if (options_.cost_fn) {
      const JoinCostInput ki{
          .lhs_rows = lhs->rows,
          .rhs_rows = rhs->rows,
          .out_rows = out_rows,
          .kind = kind,
          .is_cross = false,
          .lhs_rels = &lhs->rels,
          .rhs_rels = &rhs->rels,
          .edge_indices = matched_edges_,
      };
      double local = options_.cost_fn(ki);
      if (std::isnan(local) || local < 0.0) local = 0.0;
      if (!std::isfinite(local)) local = std::numeric_limits<double>::max();
      const double log_local = detail::SafeLog(local);
      log_total = detail::LogAddExp(
          detail::LogAddExp(lhs->log_cost, rhs->log_cost), log_local);
      const double sum = lhs->cost + rhs->cost + local;
      total_cost =
          std::isfinite(sum) ? sum : std::numeric_limits<double>::max();
    } else {
      const double log_local = detail::EstimateJoinLocalLogCost(
          lhs->log_rows, rhs->log_rows, log_out);
      log_total = detail::LogAddExp(
          detail::LogAddExp(lhs->log_cost, rhs->log_cost), log_local);
      total_cost = detail::SafeExp(log_total);
    }

    auto node = std::make_shared<RelDpJoinNode>();
    node->rels = lhs->rels.Union(rhs->rels);
    node->kind = kind;
    node->rows = out_rows;
    node->log_rows = log_out;
    node->cost = total_cost;
    node->log_cost = log_total;
    node->left = lhs;
    node->right = rhs;
    return node;
  }

  void EmitCsg(uint64_t s1) {
    ++visits_;
    if (ShouldStop()) return;
    const uint64_t min_v = s1 & (uint64_t{0} - s1);
    const uint64_t x = s1 | (min_v - 1U);
    const uint64_t orig_n = Neighborhood64(s1, x);
    uint64_t n = orig_n;
    while (n != 0) {
      ++visits_;
      if (ShouldStop()) return;
      const unsigned hi_bit = 63U - static_cast<unsigned>(std::countl_zero(n));
      const uint64_t v = uint64_t{1} << hi_bit;
      n &= ~v;
      if (dp_.contains(v) && Connected64(s1, v)) {
        EmitCsgCmp(s1, v);
      }
      // Moerkotte-Neumann: exclude B_v intersected with N(S1, X), not all
      // nodes below v (preserves complements like ({0}, {1, 2}) in 0-2-1).
      EnumerateCmpRec(s1, v, x | ((v - 1U) & orig_n));
    }
  }

  void EnumerateCsgRec(uint64_t s1, uint64_t x) {
    ++visits_;
    if (ShouldStop()) return;
    const uint64_t n = Neighborhood64(s1, x);
    if (n == 0) return;
    // Enumerate non-empty subsets of n in ascending (subset-first) order so
    // every proper subset of s1 | sub is populated before s1 | sub.
    for (uint64_t sub = (uint64_t{0} - n) & n; sub != 0; sub = (sub - n) & n) {
      ++visits_;
      if (ShouldStop()) return;
      if (dp_.contains(s1 | sub)) {
        EmitCsg(s1 | sub);
      }
    }
    for (uint64_t sub = (uint64_t{0} - n) & n; sub != 0; sub = (sub - n) & n) {
      ++visits_;
      if (ShouldStop()) return;
      EnumerateCsgRec(s1 | sub, x | n);
    }
  }

  void EnumerateCmpRec(uint64_t s1, uint64_t s2, uint64_t x) {
    ++visits_;
    if (ShouldStop()) return;
    const uint64_t n = Neighborhood64(s2, x);
    if (n == 0) return;
    for (uint64_t sub = (uint64_t{0} - n) & n; sub != 0; sub = (sub - n) & n) {
      ++visits_;
      if (ShouldStop()) return;
      if (dp_.contains(s2 | sub) && Connected64(s1, s2 | sub)) {
        EmitCsgCmp(s1, s2 | sub);
      }
    }
    for (uint64_t sub = (uint64_t{0} - n) & n; sub != 0; sub = (sub - n) & n) {
      ++visits_;
      if (ShouldStop()) return;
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
    const std::shared_ptr<RelDpJoinNode> n1 = it1->second;
    const std::shared_ptr<RelDpJoinNode> n2 = it2->second;
    const uint64_t merged = s1 | s2;
    auto consider = [&](uint64_t la, uint64_t lb,
                        const std::shared_ptr<RelDpJoinNode>& a,
                        const std::shared_ptr<RelDpJoinNode>& b) {
      auto cand = TryJoin64(la, lb, a, b);
      if (!cand) return;
      if (options_.emit_pair_fn) {
        options_.emit_pair_fn(cand);
      }
      auto& slot = dp_[merged];
      if (!slot || IsCheaper(*cand, *slot)) {
        slot = std::move(cand);
      }
    };
    consider(s1, s2, n1, n2);
    consider(s2, s1, n2, n1);
  }

  const RelHyperGraph& graph_;
  DpHypOptions options_;
  size_t max_pairs_{DpHypOptions::kDefaultMaxPairs};
  size_t max_visits_{DpHypOptions::kDefaultMaxVisits};
  size_t pairs_{0};
  size_t visits_{0};
  size_t last_deadline_check_{0};
  bool truncated_{false};
  bool deadline_exceeded_{false};
  std::vector<FastEdge> fast_edges_;
  std::vector<size_t> matched_edges_;
  std::vector<std::pair<int32_t, double>> seen_ecs_;
  std::unordered_map<uint64_t, std::shared_ptr<RelDpJoinNode>> dp_;
};

}  // namespace tinylamb::join_order

#endif  // TINYLAMB_PLAN_JOIN_ORDER_DPHYP_HPP
