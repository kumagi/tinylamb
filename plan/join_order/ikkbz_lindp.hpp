/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_JOIN_ORDER_IKKBZ_LINDP_HPP
#define TINYLAMB_PLAN_JOIN_ORDER_IKKBZ_LINDP_HPP

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "plan/ir/column_id.hpp"
#include "plan/join_order/cdc.hpp"

namespace tinylamb::join_order {

// Penalty factor applied to a disconnected split inside `SolveLinDp` when no
// connected split exists for a sub-interval (disconnected splits are also
// strictly dominated by any connected split via `cross_count`).
inline constexpr double kCrossJoinPenalty = 1e6;
// Upper bound on component size for O(N^3) LinDP parenthesization; larger
// components use IKKBZ/GOO linearization (up to kMaxDenseLargeJoinRelations)
// or an O(N + E) BFS left-deep fallback.
inline constexpr size_t kMaxLinDpRelations = 128;
inline constexpr size_t kMaxDenseLargeJoinRelations = 512;
inline constexpr size_t kMaxLinDpEcBytes = size_t{16} << 20;
inline constexpr size_t kLargeJoinDeadlineInterval = 1024;

using LargeJoinDeadlineFn = std::function<bool()>;

struct LargeJoinEdge {
  size_t left{0};
  size_t right{0};
  double selectivity{0.1};
  int32_t equiv_class{-1};  // >= 0: deduplicated per crossing EC component
  JoinKind kind{JoinKind::kInner};
  plan_ir::RelBitSet left_rels{};   // optional hyperedge left endpoint
  plan_ir::RelBitSet right_rels{};  // optional hyperedge right endpoint
  std::vector<RelConflictRule> rules{};
  // Optional syntactic eligibility set; a merge that first unites it must
  // satisfy the edge's endpoints (see RelHyperEdge::ses).
  plan_ir::RelBitSet ses{};
  // True for symmetric inner-join hyperedges with no conflict rules (see
  // RelHyperEdge::symmetric).
  bool symmetric{false};
};

// Bitmask-free join graph supporting arbitrary relation counts (N > 63).
struct LargeJoinGraph {
  size_t num_relations{0};
  std::vector<double> base_rows;
  std::vector<LargeJoinEdge> edges;
};

struct LinDpNode {
  int rel_idx{-1};  // >= 0 for leaf
  JoinKind kind{JoinKind::kInner};
  double rows{0.0};
  double log_rows{0.0};
  double cost{0.0};
  double log_cost{-std::numeric_limits<double>::infinity()};
  size_t cross_count{0};
  bool is_cross{false};
  std::shared_ptr<LinDpNode> left;
  std::shared_ptr<LinDpNode> right;
};

namespace detail {

[[nodiscard]] inline double SanitizeRows(double rows) noexcept {
  if (std::isnan(rows) || rows < 1.0) {
    return 1.0;
  }
  if (!std::isfinite(rows)) {
    return std::numeric_limits<double>::max();
  }
  return rows;
}

[[nodiscard]] inline double SanitizeSelectivity(double sel) noexcept {
  if (!std::isfinite(sel)) {
    return 1.0;
  }
  return std::clamp(sel, 1e-300, 1.0);
}

[[nodiscard]] inline double SafeExp(double log_val) noexcept {
  if (std::isnan(log_val) || log_val <= -745.0) {
    return 0.0;
  }
  if (log_val >= 709.0) {
    return std::numeric_limits<double>::max();
  }
  return std::exp(log_val);
}

[[nodiscard]] inline double SafeLog(double val) noexcept {
  if (std::isnan(val) || val <= 0.0) {
    return -std::numeric_limits<double>::infinity();
  }
  if (!std::isfinite(val)) {
    return std::log(std::numeric_limits<double>::max());
  }
  return std::log(val);
}

[[nodiscard]] inline double LogAddExp(double a, double b) noexcept {
  const double neg_inf = -std::numeric_limits<double>::infinity();
  if (a <= neg_inf) return b;
  if (b <= neg_inf) return a;
  if (a < b) std::swap(a, b);
  return a + std::log1p(std::exp(b - a));
}

[[nodiscard]] inline double EstimateJoinLogRows(double log_l, double log_r,
                                                double log_sel,
                                                JoinKind kind) noexcept {
  const double log_inner = std::max(0.0, log_l + log_r + log_sel);
  switch (kind) {
    case JoinKind::kInner:
      return log_inner;
    case JoinKind::kLeftOuter:
      return std::max(log_l, log_inner);
    case JoinKind::kRightOuter:
      return std::max(log_r, log_inner);
    case JoinKind::kFullOuter:
      return std::max({log_l, log_r, log_inner});
    case JoinKind::kSemi:
      return std::clamp(log_inner, 0.0, log_l);
    case JoinKind::kAnti:
    case JoinKind::kNullAwareAnti: {
      // Under independent per-row matching, P(no match in R) = (1 - sel)^|R|
      // ~= exp(-|R| * sel). Keep a 1% survival floor so duplicate-heavy RHS
      // inputs with |R| * sel >= 1 do not collapse every anti-join to 1 row.
      static const double kMinLogSurvive = std::log(0.01);
      const double log_match = log_r + log_sel;
      double log_survive = kMinLogSurvive;
      if (log_match < 2.0) {
        log_survive = std::max(kMinLogSurvive, -std::exp(log_match));
      }
      return std::max(0.0, log_l + log_survive);
    }
    case JoinKind::kMark:
    case JoinKind::kSingle:
      return log_l;
  }
  return log_inner;
}

// Local join cost in log space: min(L, R) * 1.5 + max(L, R) + out_rows
// (with `kCrossJoinPenalty` applied when forcing a disconnected LinDP split).
[[nodiscard]] inline double EstimateJoinLocalLogCost(
    double log_l, double log_r, double log_out,
    bool apply_cross_penalty = false) noexcept {
  static const double kLog15 = std::log(1.5);
  static const double kLogPenalty = std::log(kCrossJoinPenalty);
  const double log_min = std::min(log_l, log_r);
  const double log_max = std::max(log_l, log_r);
  double lc = LogAddExp(LogAddExp(log_min + kLog15, log_max), log_out);
  if (apply_cross_penalty) {
    lc += kLogPenalty;
  }
  return lc;
}

[[nodiscard]] inline bool PlanCostBetter(size_t cross_a, double log_cost_a,
                                         size_t cross_b,
                                         double log_cost_b) noexcept {
  if (cross_a != cross_b) {
    return cross_a < cross_b;
  }
  return log_cost_a < log_cost_b;
}

[[nodiscard]] inline bool NormalizeEdgeEndpoints(
    const LargeJoinEdge& e, size_t n, plan_ir::RelBitSet* left_out,
    plan_ir::RelBitSet* right_out) {
  if (e.left_rels.Empty() && e.right_rels.Empty()) {
    if (e.left >= n || e.right >= n || e.left == e.right) {
      return false;
    }
    *left_out = plan_ir::RelBitSet::Single(e.left);
    *right_out = plan_ir::RelBitSet::Single(e.right);
    return true;
  }
  if (e.left_rels.Empty() || e.right_rels.Empty()) {
    return false;
  }
  const auto lmax = e.left_rels.MaxBit();
  const auto rmax = e.right_rels.MaxBit();
  if (!lmax.has_value() || !rmax.has_value() || *lmax >= n || *rmax >= n ||
      e.left_rels.Intersects(e.right_rels)) {
    return false;
  }
  *left_out = e.left_rels;
  *right_out = e.right_rels;
  return true;
}

[[nodiscard]] inline bool ExtractBinaryEndpoints(const LargeJoinEdge& e,
                                                 size_t n, size_t* u_out,
                                                 size_t* v_out) noexcept {
  if (e.left_rels.Empty() && e.right_rels.Empty()) {
    if (e.left >= n || e.right >= n || e.left == e.right) {
      return false;
    }
    *u_out = e.left;
    *v_out = e.right;
    return true;
  }
  if (e.left_rels.PopCount() != 1 || e.right_rels.PopCount() != 1) {
    return false;
  }
  const size_t u = *e.left_rels.MinBit();
  const size_t v = *e.right_rels.MinBit();
  if (u >= n || v >= n || u == v) {
    return false;
  }
  *u_out = u;
  *v_out = v;
  return true;
}

[[nodiscard]] inline bool HasNonInnerOrHyperEdge(
    const LargeJoinGraph& graph) noexcept {
  const size_t n = graph.num_relations;
  for (const LargeJoinEdge& e : graph.edges) {
    size_t u = 0;
    size_t v = 0;
    const bool is_binary = ExtractBinaryEndpoints(e, n, &u, &v);
    if (!is_binary) {
      plan_ir::RelBitSet lr;
      plan_ir::RelBitSet rr;
      if (NormalizeEdgeEndpoints(e, n, &lr, &rr)) {
        return true;  // valid hyperedge
      }
      continue;  // ignore out-of-range / self-loop / malformed edge
    }
    if (e.kind != JoinKind::kInner || !e.rules.empty()) {
      return true;
    }
  }
  return false;
}

struct EcIndex {
  size_t num_ecs{0};
  size_t num_words{0};
  std::vector<double> ec_log_sel;
  // Dense edge index -> compressed EC component id (or -1 if not in an EC).
  std::vector<int32_t> edge_ec_id;
  // For each relation r in [0, n), bitset of EC component ids incident to r
  // (flattened as r * num_words + w).
  std::vector<uint64_t> rel_masks;
};

struct Dsu {
  std::vector<size_t> parent;
  explicit Dsu(size_t n) : parent(n) {
    for (size_t i = 0; i < n; ++i) parent[i] = i;
  }
  size_t Find(size_t x) noexcept {
    while (parent[x] != x) {
      parent[x] = parent[parent[x]];
      x = parent[x];
    }
    return x;
  }
  void Unite(size_t a, size_t b) noexcept {
    a = Find(a);
    b = Find(b);
    if (a != b) parent[b] = a;
  }
};

struct BinaryEdge {
  size_t u{0};
  size_t v{0};
  double log_sel{0.0};
  int32_t equiv_class{-1};
};

[[nodiscard]] inline std::vector<BinaryEdge> CollectBinaryEdges(
    const LargeJoinGraph& graph) {
  std::vector<BinaryEdge> out;
  out.reserve(graph.edges.size());
  for (const LargeJoinEdge& e : graph.edges) {
    size_t u = 0;
    size_t v = 0;
    if (ExtractBinaryEndpoints(e, graph.num_relations, &u, &v)) {
      out.push_back(BinaryEdge{
          .u = u,
          .v = v,
          .log_sel = std::log(SanitizeSelectivity(e.selectivity)),
          .equiv_class = e.equiv_class,
      });
    }
  }
  return out;
}

// Splits each equivalence class `equiv_class >= 0` into its connected
// components over explicit binary edges so a crossing between two disjoint
// relation subsets is guaranteed to correspond to at least one real edge and
// each EC component's sharpest selectivity is applied exactly once per cut.
[[nodiscard]] inline EcIndex BuildEcIndex(
    size_t n, const std::vector<BinaryEdge>& edges) {
  EcIndex idx;
  idx.edge_ec_id.assign(edges.size(), -1);
  std::unordered_map<int32_t, std::vector<size_t>> by_ec;
  for (size_t ei = 0; ei < edges.size(); ++ei) {
    if (edges[ei].equiv_class >= 0) {
      by_ec[edges[ei].equiv_class].push_back(ei);
    }
  }
  if (by_ec.empty()) {
    return idx;
  }
  std::vector<int32_t> ec_keys;
  ec_keys.reserve(by_ec.size());
  for (const auto& [k, _] : by_ec) ec_keys.push_back(k);
  std::sort(ec_keys.begin(), ec_keys.end());

  std::vector<size_t> parent(n);
  std::vector<uint32_t> seen_stamp(n, 0);
  uint32_t stamp = 0;
  auto ensure = [&](size_t x) {
    if (seen_stamp[x] != stamp) {
      seen_stamp[x] = stamp;
      parent[x] = x;
    }
  };
  auto find = [&](size_t x) {
    while (parent[x] != x) {
      parent[x] = parent[parent[x]];
      x = parent[x];
    }
    return x;
  };

  std::vector<std::vector<size_t>> comp_edges;
  for (int32_t key : ec_keys) {
    ++stamp;
    const auto& list = by_ec[key];
    for (size_t ei : list) {
      ensure(edges[ei].u);
      ensure(edges[ei].v);
      const size_t ru = find(edges[ei].u);
      const size_t rv = find(edges[ei].v);
      if (ru != rv) parent[rv] = ru;
    }
    std::unordered_map<size_t, int32_t> root_to_id;
    for (size_t ei : list) {
      const size_t r = find(edges[ei].u);
      auto [it, inserted] =
          root_to_id.emplace(r, static_cast<int32_t>(idx.num_ecs));
      if (inserted) {
        ++idx.num_ecs;
        idx.ec_log_sel.push_back(edges[ei].log_sel);
        comp_edges.emplace_back();
      } else {
        idx.ec_log_sel[static_cast<size_t>(it->second)] = std::min(
            idx.ec_log_sel[static_cast<size_t>(it->second)], edges[ei].log_sel);
      }
      idx.edge_ec_id[ei] = it->second;
      comp_edges[static_cast<size_t>(it->second)].push_back(ei);
    }
  }

  idx.num_words = (idx.num_ecs + 63) / 64;
  idx.rel_masks.assign(n * idx.num_words, 0ULL);
  for (size_t cid = 0; cid < idx.num_ecs; ++cid) {
    const size_t w = cid / 64;
    const uint64_t bit = uint64_t{1} << (cid % 64);
    for (size_t ei : comp_edges[cid]) {
      idx.rel_masks[edges[ei].u * idx.num_words + w] |= bit;
      idx.rel_masks[edges[ei].v * idx.num_words + w] |= bit;
    }
  }
  return idx;
}

[[nodiscard]] inline double SumEcMaskIntersection(const EcIndex& ec,
                                                  const uint64_t* a,
                                                  const uint64_t* b) noexcept {
  double sum = 0.0;
  for (size_t w = 0; w < ec.num_words; ++w) {
    uint64_t cross = a[w] & b[w];
    while (cross != 0) {
      const size_t bit = static_cast<size_t>(std::countr_zero(cross));
      cross &= (cross - 1);
      sum += ec.ec_log_sel[w * 64 + bit];
    }
  }
  return sum;
}

[[nodiscard]] inline std::shared_ptr<LinDpNode> MakeLeaf(size_t rel_idx,
                                                         double raw_rows) {
  auto leaf = std::make_shared<LinDpNode>();
  leaf->rel_idx = static_cast<int>(rel_idx);
  leaf->rows = SanitizeRows(raw_rows);
  leaf->log_rows = SafeLog(leaf->rows);
  leaf->cost = 0.0;
  leaf->log_cost = -std::numeric_limits<double>::infinity();
  return leaf;
}

[[nodiscard]] inline std::shared_ptr<LinDpNode> MakeJoinNode(
    std::shared_ptr<LinDpNode> lhs, std::shared_ptr<LinDpNode> rhs,
    JoinKind kind, double log_out, double log_local_cost, size_t cross_count,
    bool is_cross) {
  const double log_total =
      LogAddExp(LogAddExp(lhs->log_cost, rhs->log_cost), log_local_cost);
  auto node = std::make_shared<LinDpNode>();
  node->kind = kind;
  node->log_rows = log_out;
  node->rows = std::max(1.0, SafeExp(log_out));
  node->log_cost = log_total;
  node->cost = SafeExp(log_total);
  node->cross_count = cross_count;
  node->is_cross = is_cross;
  node->left = std::move(lhs);
  node->right = std::move(rhs);
  return node;
}

// Log-space representation of the IKKBZ rank `(T - 1) / C`, avoiding overflow
// and NaN for arbitrarily deep join trees.
struct IkkbzRank {
  int8_t sign{0};
  double log_mag{-std::numeric_limits<double>::infinity()};
};

[[nodiscard]] inline IkkbzRank ComputeIkkbzRank(double log_t,
                                                double log_c) noexcept {
  if (log_t < 0.0) {
    const double neg_expm1 = -std::expm1(log_t);
    if (neg_expm1 <= 0.0) {
      return IkkbzRank{.sign = 0,
                       .log_mag = -std::numeric_limits<double>::infinity()};
    }
    return IkkbzRank{.sign = -1, .log_mag = std::log(neg_expm1) - log_c};
  }
  if (log_t > 0.0) {
    const double log_num = log_t > 50.0 ? log_t : std::log(std::expm1(log_t));
    return IkkbzRank{.sign = 1, .log_mag = log_num - log_c};
  }
  return IkkbzRank{.sign = 0,
                   .log_mag = -std::numeric_limits<double>::infinity()};
}

[[nodiscard]] inline bool IkkbzRankLess(const IkkbzRank& a,
                                        const IkkbzRank& b) noexcept {
  if (a.sign != b.sign) {
    return a.sign < b.sign;
  }
  if (a.sign < 0) {
    return a.log_mag > b.log_mag;
  }
  if (a.sign > 0) {
    return a.log_mag < b.log_mag;
  }
  return false;
}

[[nodiscard]] inline std::vector<size_t> IkkbzOrderForRoot(
    size_t m, size_t root, const std::vector<double>& log_rows,
    const std::vector<std::vector<std::pair<size_t, double>>>& mst_adj) {
  std::vector<size_t> parent(m, m);
  std::vector<double> parent_log_sel(m, 0.0);
  std::vector<std::vector<size_t>> children(m);
  std::vector<size_t> bfs;
  bfs.reserve(m);
  bfs.push_back(root);
  parent[root] = root;
  for (size_t head = 0; head < bfs.size(); ++head) {
    const size_t u = bfs[head];
    for (const auto& [v, ls] : mst_adj[u]) {
      if (parent[v] == m) {
        parent[v] = u;
        parent_log_sel[v] = ls;
        children[u].push_back(v);
        bfs.push_back(v);
      }
    }
  }

  struct Chain {
    std::vector<size_t> nodes;
    double log_t{0.0};
    double log_c{0.0};
    std::vector<size_t> kids;
    bool alive{true};
  };
  std::vector<Chain> chains(m);
  for (size_t i = 0; i < m; ++i) {
    chains[i].nodes.push_back(i);
    if (i != root) {
      chains[i].log_t = log_rows[i] + parent_log_sel[i];
      chains[i].log_c = chains[i].log_t;
    }
    chains[i].kids = children[i];
  }

  // Bottom-up compound-node normalization (excluding root).
  for (size_t bi = bfs.size(); bi > 1; --bi) {
    const size_t u = bfs[bi - 1];
    while (!chains[u].kids.empty()) {
      size_t best_pos = 0;
      IkkbzRank best_rank = ComputeIkkbzRank(chains[chains[u].kids[0]].log_t,
                                             chains[chains[u].kids[0]].log_c);
      for (size_t k = 1; k < chains[u].kids.size(); ++k) {
        const size_t c = chains[u].kids[k];
        const IkkbzRank r = ComputeIkkbzRank(chains[c].log_t, chains[c].log_c);
        if (IkkbzRankLess(r, best_rank) ||
            (!IkkbzRankLess(best_rank, r) &&
             chains[c].nodes.front() <
                 chains[chains[u].kids[best_pos]].nodes.front())) {
          best_rank = r;
          best_pos = k;
        }
      }
      const IkkbzRank u_rank =
          ComputeIkkbzRank(chains[u].log_t, chains[u].log_c);
      if (IkkbzRankLess(u_rank, best_rank)) {
        break;
      }
      const size_t v = chains[u].kids[best_pos];
      chains[u].kids.erase(chains[u].kids.begin() +
                           static_cast<std::ptrdiff_t>(best_pos));
      chains[v].alive = false;
      chains[u].log_c =
          LogAddExp(chains[u].log_c, chains[u].log_t + chains[v].log_c);
      chains[u].log_t += chains[v].log_t;
      for (size_t node : chains[v].nodes) {
        chains[u].nodes.push_back(node);
      }
      for (size_t gk : chains[v].kids) {
        chains[u].kids.push_back(gk);
      }
    }
  }

  std::vector<size_t> alive_ids;
  alive_ids.reserve(m);
  for (size_t i = 0; i < m; ++i) {
    if (i != root && chains[i].alive) {
      alive_ids.push_back(i);
    }
  }
  std::sort(alive_ids.begin(), alive_ids.end(), [&](size_t a, size_t b) {
    const IkkbzRank ra = ComputeIkkbzRank(chains[a].log_t, chains[a].log_c);
    const IkkbzRank rb = ComputeIkkbzRank(chains[b].log_t, chains[b].log_c);
    if (IkkbzRankLess(ra, rb)) return true;
    if (IkkbzRankLess(rb, ra)) return false;
    return chains[a].nodes.front() < chains[b].nodes.front();
  });

  std::vector<size_t> order;
  order.reserve(m);
  order.push_back(root);
  for (size_t cid : alive_ids) {
    for (size_t node : chains[cid].nodes) {
      order.push_back(node);
    }
  }
  return order;
}

[[nodiscard]] inline double EvalLeftDeepLogCost(
    size_t m, const std::vector<size_t>& order,
    const std::vector<double>& log_rows,
    const std::vector<double>& pair_non_ec_log_sel, const EcIndex& ec) {
  if (order.empty()) return 0.0;
  double cur_log_rows = log_rows[order[0]];
  double cur_log_cost = -std::numeric_limits<double>::infinity();
  std::vector<uint64_t> prefix_ec(ec.num_words, 0ULL);
  if (ec.num_words > 0) {
    const uint64_t* rm = &ec.rel_masks[order[0] * ec.num_words];
    std::copy(rm, rm + ec.num_words, prefix_ec.begin());
  }
  for (size_t step = 1; step < order.size(); ++step) {
    const size_t v = order[step];
    double log_sel = 0.0;
    for (size_t prev = 0; prev < step; ++prev) {
      log_sel += pair_non_ec_log_sel[order[prev] * m + v];
    }
    if (ec.num_words > 0) {
      const uint64_t* vm = &ec.rel_masks[v * ec.num_words];
      log_sel += SumEcMaskIntersection(ec, prefix_ec.data(), vm);
      for (size_t w = 0; w < ec.num_words; ++w) {
        prefix_ec[w] |= vm[w];
      }
    }
    const double next_log_rows =
        std::max(0.0, cur_log_rows + log_rows[v] + log_sel);
    const double local =
        EstimateJoinLocalLogCost(cur_log_rows, log_rows[v], next_log_rows);
    cur_log_cost = LogAddExp(cur_log_cost, local);
    cur_log_rows = next_log_rows;
  }
  return cur_log_cost;
}

struct DeadlinePoller {
  const LargeJoinDeadlineFn* fn{nullptr};
  bool* exceeded_out{nullptr};
  size_t ticks{0};
  bool expired{false};

  [[nodiscard]] bool Tick() {
    if (expired) return true;
    if (fn == nullptr || !*fn) return false;
    if (++ticks >= kLargeJoinDeadlineInterval) {
      ticks = 0;
      return CheckNow();
    }
    return false;
  }

  [[nodiscard]] bool CheckNow() {
    if (expired) return true;
    if (fn != nullptr && *fn && (*fn)()) {
      expired = true;
      if (exceeded_out != nullptr) *exceeded_out = true;
      return true;
    }
    return false;
  }
};

[[nodiscard]] inline std::pair<std::vector<size_t>, double>
GooLinearizeComponent(size_t m, const std::vector<double>& log_rows,
                      const std::vector<BinaryEdge>& edges, const EcIndex& ec,
                      DeadlinePoller* poller = nullptr) {
  if (m == 0) return {{}, 0.0};
  if (m == 1) return {{0}, log_rows[0]};

  // Track pairwise non-EC log selectivity and edge presence between active
  // clusters (updated incrementally on each merge).
  std::vector<double> pair_ls(m * m, 0.0);
  std::vector<uint8_t> connected(m * m, 0);
  for (size_t ei = 0; ei < edges.size(); ++ei) {
    const size_t u = edges[ei].u;
    const size_t v = edges[ei].v;
    connected[u * m + v] = 1;
    connected[v * m + u] = 1;
    if (ec.edge_ec_id[ei] < 0) {
      pair_ls[u * m + v] += edges[ei].log_sel;
      pair_ls[v * m + u] += edges[ei].log_sel;
    }
  }

  struct MergeNode {
    int left{-1};
    int right{-1};
    int leaf{-1};
  };
  std::vector<MergeNode> tree;
  tree.reserve(2 * m - 1);
  std::vector<int> cluster_node(m);
  std::vector<double> cluster_log_rows = log_rows;
  std::vector<uint64_t> cluster_ec = ec.rel_masks;
  std::vector<size_t> active(m);
  for (size_t i = 0; i < m; ++i) {
    tree.push_back(MergeNode{.leaf = static_cast<int>(i)});
    cluster_node[i] = static_cast<int>(i);
    active[i] = i;
  }

  while (active.size() > 1) {
    size_t best_ai = 0;
    size_t best_aj = 1;
    bool found_conn = false;
    double best_log_out = std::numeric_limits<double>::infinity();
    for (size_t ai = 0; ai < active.size(); ++ai) {
      const size_t ci = active[ai];
      for (size_t aj = ai + 1; aj < active.size(); ++aj) {
        if (poller != nullptr && poller->Tick()) {
          return {{}, 0.0};
        }
        const size_t cj = active[aj];
        const bool is_conn = connected[ci * m + cj] != 0;
        if (found_conn && !is_conn) {
          continue;
        }
        double log_sel = is_conn ? pair_ls[ci * m + cj] : 0.0;
        if (is_conn && ec.num_words > 0) {
          log_sel += SumEcMaskIntersection(ec, &cluster_ec[ci * ec.num_words],
                                           &cluster_ec[cj * ec.num_words]);
        }
        const double log_out = std::max(
            0.0, cluster_log_rows[ci] + cluster_log_rows[cj] + log_sel);
        if ((is_conn && !found_conn) || log_out < best_log_out) {
          found_conn = is_conn;
          best_log_out = log_out;
          best_ai = ai;
          best_aj = aj;
        }
      }
    }
    const size_t ci = active[best_ai];
    const size_t cj = active[best_aj];
    const int merged_id = static_cast<int>(tree.size());
    tree.push_back(
        MergeNode{.left = cluster_node[ci], .right = cluster_node[cj]});
    cluster_node[ci] = merged_id;
    cluster_log_rows[ci] = best_log_out;
    for (size_t w = 0; w < ec.num_words; ++w) {
      cluster_ec[ci * ec.num_words + w] |= cluster_ec[cj * ec.num_words + w];
    }
    for (size_t ck : active) {
      if (ck == ci || ck == cj) continue;
      if (connected[cj * m + ck]) {
        connected[ci * m + ck] = 1;
        connected[ck * m + ci] = 1;
      }
      pair_ls[ci * m + ck] += pair_ls[cj * m + ck];
      pair_ls[ck * m + ci] += pair_ls[ck * m + cj];
    }
    active.erase(active.begin() + static_cast<std::ptrdiff_t>(best_aj));
  }

  // Iterative in-order traversal preserves every GOO subtree as a contiguous
  // interval so LinDP is guaranteed to consider at least the GOO plan itself.
  std::vector<size_t> order;
  order.reserve(m);
  std::vector<int> stack;
  stack.reserve(2 * m);
  stack.push_back(cluster_node[active.front()]);
  while (!stack.empty()) {
    const int nid = stack.back();
    stack.pop_back();
    const MergeNode& mn = tree[static_cast<size_t>(nid)];
    if (mn.leaf >= 0) {
      order.push_back(static_cast<size_t>(mn.leaf));
      continue;
    }
    stack.push_back(mn.right);
    stack.push_back(mn.left);
  }
  return {std::move(order), cluster_log_rows[active.front()]};
}

[[nodiscard]] inline std::vector<size_t> IkkbzLinearizeComponent(
    size_t m, const std::vector<double>& log_rows,
    const std::vector<BinaryEdge>& edges, const EcIndex& ec,
    DeadlinePoller* poller = nullptr) {
  if (m == 0) return {};
  if (m == 1) return {0};

  // Build minimum-selectivity (sharpest) spanning tree via Prim's algorithm.
  // Combine parallel (composite-key) edges between the same (u, v) pair while
  // deduplicating edges belonging to the same equivalence-class component.
  std::vector<uint8_t> has_edge(m * m, 0);
  std::vector<double> pair_non_ec_ls(m * m, 0.0);
  std::vector<std::tuple<size_t, size_t, int32_t>> pair_ecs;
  for (size_t ei = 0; ei < edges.size(); ++ei) {
    const size_t u = edges[ei].u;
    const size_t v = edges[ei].v;
    has_edge[u * m + v] = 1;
    has_edge[v * m + u] = 1;
    const int32_t cid = ec.edge_ec_id[ei];
    if (cid >= 0) {
      pair_ecs.emplace_back(std::min(u, v), std::max(u, v), cid);
    } else {
      pair_non_ec_ls[u * m + v] += edges[ei].log_sel;
      pair_non_ec_ls[v * m + u] += edges[ei].log_sel;
    }
  }
  std::vector<double> best_edge_ls = pair_non_ec_ls;
  if (!pair_ecs.empty()) {
    std::sort(pair_ecs.begin(), pair_ecs.end());
    pair_ecs.erase(std::unique(pair_ecs.begin(), pair_ecs.end()),
                   pair_ecs.end());
    for (const auto& [u, v, cid] : pair_ecs) {
      const double ls = ec.ec_log_sel[static_cast<size_t>(cid)];
      best_edge_ls[u * m + v] += ls;
      best_edge_ls[v * m + u] += ls;
    }
  }

  std::vector<uint8_t> in_mst(m, 0);
  std::vector<double> key(m, std::numeric_limits<double>::infinity());
  std::vector<size_t> parent(m, m);
  key[0] = -std::numeric_limits<double>::infinity();
  for (size_t iter = 0; iter < m; ++iter) {
    size_t u = m;
    for (size_t i = 0; i < m; ++i) {
      if (!in_mst[i] && (u == m || key[i] < key[u])) {
        u = i;
      }
    }
    if (u == m) break;
    in_mst[u] = 1;
    for (size_t v = 0; v < m; ++v) {
      if (!in_mst[v] && has_edge[u * m + v] != 0 &&
          best_edge_ls[u * m + v] < key[v]) {
        key[v] = best_edge_ls[u * m + v];
        parent[v] = u;
      }
    }
  }

  std::vector<std::vector<std::pair<size_t, double>>> mst_adj(m);
  std::vector<double> min_incident(m, 0.0);
  for (size_t v = 1; v < m; ++v) {
    if (parent[v] < m) {
      const size_t u = parent[v];
      const double ls = best_edge_ls[u * m + v];
      mst_adj[u].emplace_back(v, ls);
      mst_adj[v].emplace_back(u, ls);
      min_incident[u] = std::min(min_incident[u], ls);
      min_incident[v] = std::min(min_incident[v], ls);
    }
  }

  // Select candidate roots: all roots for m <= 32, otherwise up to 16 covering
  // smallest base relations, highest MST degree, and sharpest incident edges.
  std::vector<size_t> roots;
  if (m <= 32) {
    roots.reserve(m);
    for (size_t i = 0; i < m; ++i) roots.push_back(i);
  } else {
    std::vector<size_t> ids(m);
    for (size_t i = 0; i < m; ++i) ids[i] = i;
    std::vector<uint8_t> picked(m, 0);
    auto take = [&](size_t limit) {
      for (size_t i = 0; i < m && limit > 0; ++i) {
        if (!picked[ids[i]]) {
          picked[ids[i]] = 1;
          roots.push_back(ids[i]);
          --limit;
        }
      }
    };
    std::sort(ids.begin(), ids.end(),
              [&](size_t a, size_t b) { return log_rows[a] < log_rows[b]; });
    take(6);
    std::sort(ids.begin(), ids.end(), [&](size_t a, size_t b) {
      return mst_adj[a].size() > mst_adj[b].size();
    });
    take(5);
    std::sort(ids.begin(), ids.end(), [&](size_t a, size_t b) {
      return min_incident[a] < min_incident[b];
    });
    take(5);
  }

  std::vector<size_t> best_order;
  double best_cost = std::numeric_limits<double>::infinity();
  for (size_t r : roots) {
    if (poller != nullptr && poller->CheckNow()) {
      break;
    }
    std::vector<size_t> cand = IkkbzOrderForRoot(m, r, log_rows, mst_adj);
    const double cost =
        EvalLeftDeepLogCost(m, cand, log_rows, pair_non_ec_ls, ec);
    if (best_order.empty() || cost < best_cost) {
      best_cost = cost;
      best_order = std::move(cand);
    }
  }
  return best_order;
}

[[nodiscard]] inline std::vector<size_t> BfsConnectedOrder(
    size_t n, const std::vector<BinaryEdge>& edges) {
  std::vector<std::vector<size_t>> adj(n);
  for (const BinaryEdge& e : edges) {
    adj[e.u].push_back(e.v);
    adj[e.v].push_back(e.u);
  }
  std::vector<uint8_t> seen(n, 0);
  std::vector<size_t> order;
  order.reserve(n);
  for (size_t s = 0; s < n; ++s) {
    if (seen[s] != 0) continue;
    seen[s] = 1;
    const size_t start = order.size();
    order.push_back(s);
    for (size_t qi = start; qi < order.size(); ++qi) {
      for (size_t nb : adj[order[qi]]) {
        if (seen[nb] == 0) {
          seen[nb] = 1;
          order.push_back(nb);
        }
      }
    }
  }
  return order;
}

// O(N + E) left-deep tree builder used when N exceeds the LinDP/dense caps or
// when a cooperative deadline has already expired.
[[nodiscard]] inline std::shared_ptr<LinDpNode> BuildFastLeftDeepTree(
    const LargeJoinGraph& graph, const std::vector<BinaryEdge>& edges,
    const std::vector<size_t>& order) {
  const size_t n = graph.num_relations;
  if (n == 0 || order.size() != n) return nullptr;
  std::vector<std::vector<size_t>> inc(n);
  for (size_t ei = 0; ei < edges.size(); ++ei) {
    inc[edges[ei].u].push_back(ei);
    inc[edges[ei].v].push_back(ei);
  }
  std::vector<uint8_t> in_prefix(n, 0);
  auto cur = MakeLeaf(order[0], graph.base_rows[order[0]]);
  in_prefix[order[0]] = 1;
  std::vector<std::pair<int32_t, double>> seen_ecs;
  for (size_t step = 1; step < n; ++step) {
    const size_t v = order[step];
    auto rhs = MakeLeaf(v, graph.base_rows[v]);
    bool connected = false;
    double log_sel = 0.0;
    seen_ecs.clear();
    for (size_t ei : inc[v]) {
      const BinaryEdge& e = edges[ei];
      const size_t other = e.u == v ? e.v : e.u;
      if (in_prefix[other] == 0) continue;
      connected = true;
      if (e.equiv_class >= 0) {
        auto it = std::find_if(
            seen_ecs.begin(), seen_ecs.end(),
            [&](const auto& kv) { return kv.first == e.equiv_class; });
        if (it == seen_ecs.end()) {
          seen_ecs.emplace_back(e.equiv_class, e.log_sel);
        } else {
          it->second = std::min(it->second, e.log_sel);
        }
      } else {
        log_sel += e.log_sel;
      }
    }
    for (const auto& kv : seen_ecs) {
      log_sel += kv.second;
    }
    const bool is_cross = !connected;
    const double log_out =
        std::max(0.0, cur->log_rows + rhs->log_rows + log_sel);
    const double log_local =
        EstimateJoinLocalLogCost(cur->log_rows, rhs->log_rows, log_out,
                                 /*apply_cross_penalty=*/is_cross);
    const size_t cc = cur->cross_count + (is_cross ? 1U : 0U);
    cur = MakeJoinNode(std::move(cur), std::move(rhs), JoinKind::kInner,
                       log_out, log_local, cc, is_cross);
    in_prefix[v] = 1;
  }
  return cur;
}

inline void RemapLeaves(const std::shared_ptr<LinDpNode>& node,
                        const std::vector<size_t>& mapping) {
  std::vector<LinDpNode*> stack;
  if (node) stack.push_back(node.get());
  while (!stack.empty()) {
    LinDpNode* cur = stack.back();
    stack.pop_back();
    if (cur->rel_idx >= 0) {
      cur->rel_idx =
          static_cast<int>(mapping[static_cast<size_t>(cur->rel_idx)]);
    } else {
      if (cur->left) stack.push_back(cur->left.get());
      if (cur->right) stack.push_back(cur->right.get());
    }
  }
}

[[nodiscard]] inline std::shared_ptr<LinDpNode> CombineComponentsByRows(
    std::vector<std::shared_ptr<LinDpNode>> comps) {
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
    const double log_out =
        std::max(0.0, comps[a]->log_rows + comps[b]->log_rows);
    const double log_local = EstimateJoinLocalLogCost(
        comps[a]->log_rows, comps[b]->log_rows, log_out,
        /*apply_cross_penalty=*/false);
    const size_t cc = comps[a]->cross_count + comps[b]->cross_count + 1;
    auto merged = MakeJoinNode(comps[a], comps[b], JoinKind::kInner, log_out,
                               log_local, cc, /*is_cross=*/true);
    const size_t hi = std::max(a, b);
    const size_t lo = std::min(a, b);
    comps.erase(comps.begin() + static_cast<std::ptrdiff_t>(hi));
    comps.erase(comps.begin() + static_cast<std::ptrdiff_t>(lo));
    comps.push_back(std::move(merged));
  }
  return comps.front();
}

}  // namespace detail

// Neumann-Radke (SIGMOD 2018) LinDP: O(N^3) optimal bushy parenthesization
// over a pure binary inner join graph and a valid permutation `order` of
// `0..N-1`. Returns `nullptr` on invalid/out-of-range/duplicate `order`,
// `N > kMaxLinDpRelations`, EC-table memory cap, expired `deadline_fn`, or
// graphs containing non-inner joins, hyperedges, or conflict rules.
[[nodiscard]] inline std::shared_ptr<LinDpNode> SolveLinDp(
    const LargeJoinGraph& graph, const std::vector<size_t>& order,
    const LargeJoinDeadlineFn& deadline_fn = {},
    bool* deadline_exceeded = nullptr) {
  const size_t n = graph.num_relations;
  if (n == 0 || n > kMaxLinDpRelations || graph.base_rows.size() != n ||
      order.size() != n || detail::HasNonInnerOrHyperEdge(graph)) {
    return nullptr;
  }
  std::vector<size_t> pos_of(n, n);
  for (size_t i = 0; i < n; ++i) {
    if (order[i] >= n || pos_of[order[i]] != n) {
      return nullptr;
    }
    pos_of[order[i]] = i;
  }

  const auto edges = detail::CollectBinaryEdges(graph);
  const auto ec = detail::BuildEcIndex(n, edges);
  if (ec.num_words > 0 &&
      n * n > kMaxLinDpEcBytes / (ec.num_words * sizeof(uint64_t))) {
    return nullptr;
  }
  detail::DeadlinePoller poller{.fn = &deadline_fn,
                                .exceeded_out = deadline_exceeded};
  const size_t stride = n + 1;
  // Use extended precision plus an exact non-EC edge count so 2D prefix-sum
  // subtraction never leaks phantom selectivity (> 1.0) on empty or wildly
  // scaled rectangles (e.g. 1e-300 alongside 0.99).
  std::vector<long double> log_pref(stride * stride, 0.0L);
  std::vector<uint32_t> edge_pref(stride * stride, 0U);
  std::vector<uint32_t> non_ec_pref(stride * stride, 0U);
  for (size_t ei = 0; ei < edges.size(); ++ei) {
    const size_t pi = pos_of[edges[ei].u];
    const size_t pj = pos_of[edges[ei].v];
    edge_pref[(pi + 1) * stride + (pj + 1)] += 1U;
    edge_pref[(pj + 1) * stride + (pi + 1)] += 1U;
    if (ec.edge_ec_id[ei] < 0) {
      const auto ls = static_cast<long double>(edges[ei].log_sel);
      log_pref[(pi + 1) * stride + (pj + 1)] += ls;
      log_pref[(pj + 1) * stride + (pi + 1)] += ls;
      non_ec_pref[(pi + 1) * stride + (pj + 1)] += 1U;
      non_ec_pref[(pj + 1) * stride + (pi + 1)] += 1U;
    }
  }
  for (size_t i = 1; i <= n; ++i) {
    for (size_t j = 1; j <= n; ++j) {
      log_pref[i * stride + j] += log_pref[(i - 1) * stride + j] +
                                  log_pref[i * stride + (j - 1)] -
                                  log_pref[(i - 1) * stride + (j - 1)];
      edge_pref[i * stride + j] += edge_pref[(i - 1) * stride + j] +
                                   edge_pref[i * stride + (j - 1)] -
                                   edge_pref[(i - 1) * stride + (j - 1)];
      non_ec_pref[i * stride + j] += non_ec_pref[(i - 1) * stride + j] +
                                     non_ec_pref[i * stride + (j - 1)] -
                                     non_ec_pref[(i - 1) * stride + (j - 1)];
    }
  }

  // Interval EC bitmasks for O(ceil(C/64)) redundant-EC deduplication.
  std::vector<uint64_t> interval_ec;
  if (ec.num_words > 0) {
    interval_ec.assign(n * n * ec.num_words, 0ULL);
    for (size_t i = 0; i < n; ++i) {
      const uint64_t* rm = &ec.rel_masks[order[i] * ec.num_words];
      uint64_t* dst = &interval_ec[(i * n + i) * ec.num_words];
      std::copy(rm, rm + ec.num_words, dst);
      for (size_t j = i + 1; j < n; ++j) {
        const uint64_t* prev = &interval_ec[(i * n + j - 1) * ec.num_words];
        const uint64_t* add = &ec.rel_masks[order[j] * ec.num_words];
        uint64_t* cur = &interval_ec[(i * n + j) * ec.num_words];
        for (size_t w = 0; w < ec.num_words; ++w) {
          cur[w] = prev[w] | add[w];
        }
      }
    }
  }

  std::vector<std::shared_ptr<LinDpNode>> dp(n * n);
  for (size_t i = 0; i < n; ++i) {
    dp[i * n + i] = detail::MakeLeaf(order[i], graph.base_rows[order[i]]);
  }
  for (size_t len = 2; len <= n; ++len) {
    for (size_t i = 0; i + len <= n; ++i) {
      const size_t j = i + len - 1;
      size_t best_k = i;
      size_t best_cross = std::numeric_limits<size_t>::max();
      double best_log_total = std::numeric_limits<double>::infinity();
      double best_log_out = 0.0;
      double best_log_local = 0.0;
      bool best_is_cross = false;
      for (size_t k = i; k < j; ++k) {
        if (poller.Tick()) {
          return nullptr;
        }
        const auto& lhs = dp[i * n + k];
        const auto& rhs = dp[(k + 1) * n + j];
        const uint32_t ecnt = edge_pref[(k + 1) * stride + (j + 1)] -
                              edge_pref[i * stride + (j + 1)] -
                              edge_pref[(k + 1) * stride + (k + 1)] +
                              edge_pref[i * stride + (k + 1)];
        const bool is_cross = (ecnt == 0U);
        const size_t cc =
            lhs->cross_count + rhs->cross_count + (is_cross ? 1U : 0U);
        if (cc > best_cross) {
          continue;
        }
        double log_sel = 0.0;
        if (!is_cross) {
          const uint32_t non_ec_cnt = non_ec_pref[(k + 1) * stride + (j + 1)] -
                                      non_ec_pref[i * stride + (j + 1)] -
                                      non_ec_pref[(k + 1) * stride + (k + 1)] +
                                      non_ec_pref[i * stride + (k + 1)];
          if (non_ec_cnt > 0U) {
            const long double rect = log_pref[(k + 1) * stride + (j + 1)] -
                                     log_pref[i * stride + (j + 1)] -
                                     log_pref[(k + 1) * stride + (k + 1)] +
                                     log_pref[i * stride + (k + 1)];
            const double drect = static_cast<double>(rect);
            log_sel = std::isnan(drect) ? 0.0 : std::min(0.0, drect);
          }
          if (ec.num_words > 0) {
            log_sel += detail::SumEcMaskIntersection(
                ec, &interval_ec[(i * n + k) * ec.num_words],
                &interval_ec[((k + 1) * n + j) * ec.num_words]);
          }
        }
        const double log_out =
            std::max(0.0, lhs->log_rows + rhs->log_rows + log_sel);
        const double log_local = detail::EstimateJoinLocalLogCost(
            lhs->log_rows, rhs->log_rows, log_out, is_cross);
        const double log_total = detail::LogAddExp(
            detail::LogAddExp(lhs->log_cost, rhs->log_cost), log_local);
        if (detail::PlanCostBetter(cc, log_total, best_cross, best_log_total)) {
          best_k = k;
          best_cross = cc;
          best_log_total = log_total;
          best_log_out = log_out;
          best_log_local = log_local;
          best_is_cross = is_cross;
        }
      }
      dp[i * n + j] = detail::MakeJoinNode(
          dp[i * n + best_k], dp[(best_k + 1) * n + j], JoinKind::kInner,
          best_log_out, best_log_local, best_cross, best_is_cross);
    }
  }
  return dp[n - 1];
}

// CD-C-respecting GOO fallback for arbitrary-N graphs with non-inner joins,
// hyperedges, or conflict rules. Returns `nullptr` if unapplied edges remain
// that cannot be validly scheduled (fail-closed).
[[nodiscard]] inline std::shared_ptr<LinDpNode> SolveCdcGoo(
    const LargeJoinGraph& graph, const LargeJoinDeadlineFn& deadline_fn = {},
    bool* deadline_exceeded = nullptr) {
  const size_t n = graph.num_relations;
  if (n == 0 || graph.base_rows.size() != n) {
    return nullptr;
  }
  detail::DeadlinePoller poller{.fn = &deadline_fn,
                                .exceeded_out = deadline_exceeded};
  struct HyperItem {
    plan_ir::RelBitSet left;
    plan_ir::RelBitSet right;
    plan_ir::RelBitSet span;
    JoinKind kind{JoinKind::kInner};
    std::vector<RelConflictRule> rules;
    double log_sel{0.0};
    int32_t equiv_class{-1};
    plan_ir::RelBitSet ses;
    bool symmetric{false};
    bool applied{false};
  };
  std::vector<HyperItem> edges;
  edges.reserve(graph.edges.size());
  for (const LargeJoinEdge& e : graph.edges) {
    plan_ir::RelBitSet lr;
    plan_ir::RelBitSet rr;
    if (!detail::NormalizeEdgeEndpoints(e, n, &lr, &rr)) {
      continue;
    }
    const bool sym =
        e.symmetric && e.kind == JoinKind::kInner && e.rules.empty();
    plan_ir::RelBitSet span = lr.Union(rr);
    edges.push_back(HyperItem{
        .left = std::move(lr),
        .right = std::move(rr),
        .span = std::move(span),
        .kind = e.kind,
        .rules = e.rules,
        .log_sel = std::log(detail::SanitizeSelectivity(e.selectivity)),
        .equiv_class = e.equiv_class,
        .ses = e.ses,
        .symmetric = sym,
    });
  }

  struct Tree {
    std::shared_ptr<LinDpNode> node;
    plan_ir::RelBitSet rels;
    size_t min_rel{0};
    bool alive{true};
  };
  std::vector<Tree> trees(n);
  std::vector<size_t> owner(n);
  for (size_t i = 0; i < n; ++i) {
    trees[i].node = detail::MakeLeaf(i, graph.base_rows[i]);
    trees[i].rels = plan_ir::RelBitSet::Single(i);
    trees[i].min_rel = i;
    owner[i] = i;
  }
  size_t alive_count = n;

  auto single_owner = [&](const plan_ir::RelBitSet& bs) -> size_t {
    const size_t first = owner[*bs.MinBit()];
    bool same = true;
    bs.ForEachBit([&](size_t b) {
      if (owner[b] != first) same = false;
    });
    return same ? first : n;
  };

  struct PairEntry {
    uint64_t key{0};
    size_t ei{0};
    bool forward{true};
  };
  std::vector<PairEntry> entries;
  auto make_key = [n](size_t a, size_t b) {
    return static_cast<uint64_t>(a) * static_cast<uint64_t>(n) +
           static_cast<uint64_t>(b);
  };

  while (alive_count > 1) {
    entries.clear();
    bool any_spanning_unapplied = false;
    for (size_t ei = 0; ei < edges.size(); ++ei) {
      if (poller.Tick()) {
        return nullptr;
      }
      HyperItem& e = edges[ei];
      if (e.applied) continue;
      if (e.symmetric) {
        size_t t1 = n;
        size_t t2 = n;
        bool more_than_two = false;
        e.span.ForEachBit([&](size_t b) {
          const size_t ow = owner[b];
          if (t1 == n || ow == t1) {
            t1 = ow;
          } else if (t2 == n || ow == t2) {
            t2 = ow;
          } else {
            more_than_two = true;
          }
        });
        if (t2 == n && !more_than_two) {
          e.applied = true;
          continue;
        }
        any_spanning_unapplied = true;
        if (more_than_two) continue;
        entries.push_back(
            PairEntry{.key = make_key(t1, t2), .ei = ei, .forward = true});
        entries.push_back(
            PairEntry{.key = make_key(t2, t1), .ei = ei, .forward = false});
        continue;
      }
      const size_t tl = single_owner(e.left);
      const size_t tr = single_owner(e.right);
      if (tl != n && tl == tr) {
        if (e.kind != JoinKind::kInner ||
            !ConflictRulesSatisfied(trees[tl].rels, e.rules)) {
          return nullptr;
        }
        e.applied = true;
        continue;
      }
      any_spanning_unapplied = true;
      if (tl == n || tr == n) continue;
      entries.push_back(
          PairEntry{.key = make_key(tl, tr), .ei = ei, .forward = true});
      entries.push_back(
          PairEntry{.key = make_key(tr, tl), .ei = ei, .forward = false});
    }
    std::sort(
        entries.begin(), entries.end(),
        [](const PairEntry& a, const PairEntry& b) { return a.key < b.key; });

    bool found = false;
    size_t best_a = 0;
    size_t best_b = 0;
    JoinKind best_kind = JoinKind::kInner;
    double best_log_out = std::numeric_limits<double>::infinity();
    double best_log_local = std::numeric_limits<double>::infinity();
    double best_log_total = std::numeric_limits<double>::infinity();
    std::vector<size_t> best_edges;
    std::vector<std::pair<int32_t, double>> seen_ecs;

    for (size_t p = 0; p < entries.size();) {
      size_t q = p + 1;
      while (q < entries.size() && entries[q].key == entries[p].key) ++q;
      const size_t ta = static_cast<size_t>(entries[p].key / n);
      const size_t tb = static_cast<size_t>(entries[p].key % n);
      const plan_ir::RelBitSet both = trees[ta].rels.Union(trees[tb].rels);

      bool valid = true;
      bool has_inner = false;
      bool has_non_inner = false;
      JoinKind kind = JoinKind::kInner;
      double log_sel = 0.0;
      seen_ecs.clear();
      for (size_t r = p; r < q; ++r) {
        if (poller.Tick()) {
          return nullptr;
        }
        const HyperItem& e = edges[entries[r].ei];
        const bool comm =
            e.kind == JoinKind::kInner || e.kind == JoinKind::kFullOuter;
        if (!entries[r].forward && !comm) {
          valid = false;
          break;
        }
        if (!ConflictRulesSatisfied(both, e.rules)) {
          valid = false;
          break;
        }
        if (e.kind != JoinKind::kInner) {
          if (has_non_inner || has_inner) {
            valid = false;
            break;
          }
          has_non_inner = true;
          kind = e.kind;
        } else {
          if (has_non_inner) {
            valid = false;
            break;
          }
          has_inner = true;
        }
        if (e.equiv_class >= 0) {
          auto it = std::find_if(
              seen_ecs.begin(), seen_ecs.end(),
              [&](const auto& kv) { return kv.first == e.equiv_class; });
          if (it == seen_ecs.end()) {
            seen_ecs.emplace_back(e.equiv_class, e.log_sel);
          } else {
            it->second = std::min(it->second, e.log_sel);
          }
        } else {
          log_sel += e.log_sel;
        }
      }
      if (valid) {
        // A merge that first unites every relation an unapplied predicate
        // references must apply it; otherwise no later merge could.
        for (const HyperItem& e : edges) {
          if (e.applied || e.ses.Empty() || !e.ses.IsSubsetOf(both) ||
              !e.ses.Intersects(trees[ta].rels) ||
              !e.ses.Intersects(trees[tb].rels)) {
            continue;
          }
          const bool fwd = e.symmetric ? (e.span.IsSubsetOf(both) &&
                                          e.span.Intersects(trees[ta].rels) &&
                                          e.span.Intersects(trees[tb].rels))
                                       : (e.left.IsSubsetOf(trees[ta].rels) &&
                                          e.right.IsSubsetOf(trees[tb].rels));
          const bool bwd = !e.symmetric && e.left.IsSubsetOf(trees[tb].rels) &&
                           e.right.IsSubsetOf(trees[ta].rels);
          if (!fwd && !bwd) {
            valid = false;
            break;
          }
        }
      }
      if (valid) {
        for (const auto& kv : seen_ecs) {
          log_sel += kv.second;
        }
        const auto& ln = trees[ta].node;
        const auto& rn = trees[tb].node;
        const double log_out = detail::EstimateJoinLogRows(
            ln->log_rows, rn->log_rows, log_sel, kind);
        const double log_local = detail::EstimateJoinLocalLogCost(
            ln->log_rows, rn->log_rows, log_out);
        const double log_total = detail::LogAddExp(
            detail::LogAddExp(ln->log_cost, rn->log_cost), log_local);
        const bool better =
            !found || log_out < best_log_out ||
            (log_out == best_log_out && log_total < best_log_total) ||
            (log_out == best_log_out && log_total == best_log_total &&
             std::tie(trees[ta].min_rel, trees[tb].min_rel) <
                 std::tie(trees[best_a].min_rel, trees[best_b].min_rel));
        if (better) {
          found = true;
          best_a = ta;
          best_b = tb;
          best_kind = kind;
          best_log_out = log_out;
          best_log_local = log_local;
          best_log_total = log_total;
          best_edges.clear();
          for (size_t r = p; r < q; ++r) best_edges.push_back(entries[r].ei);
        }
      }
      p = q;
    }

    if (!found) {
      if (any_spanning_unapplied) {
        return nullptr;
      }
      // All remaining trees are genuinely disconnected components.
      std::vector<std::shared_ptr<LinDpNode>> rem;
      rem.reserve(alive_count);
      for (const Tree& t : trees) {
        if (t.alive) rem.push_back(t.node);
      }
      return detail::CombineComponentsByRows(std::move(rem));
    }

    const size_t cc =
        trees[best_a].node->cross_count + trees[best_b].node->cross_count;
    trees[best_a].node = detail::MakeJoinNode(
        trees[best_a].node, trees[best_b].node, best_kind, best_log_out,
        best_log_local, cc, /*is_cross=*/false);
    trees[best_a].rels = trees[best_a].rels.Union(trees[best_b].rels);
    trees[best_a].min_rel =
        std::min(trees[best_a].min_rel, trees[best_b].min_rel);
    trees[best_b].rels.ForEachBit([&](size_t b) { owner[b] = best_a; });
    trees[best_b].alive = false;
    for (size_t ei : best_edges) {
      edges[ei].applied = true;
    }
    --alive_count;
  }

  for (const Tree& t : trees) {
    if (!t.alive) continue;
    for (const HyperItem& e : edges) {
      if (e.applied) continue;
      if (e.kind != JoinKind::kInner ||
          !ConflictRulesSatisfied(t.rels, e.rules)) {
        return nullptr;
      }
    }
    return t.node;
  }
  return nullptr;
}

// Solves an arbitrary-N join graph (directly reachable for N > 63):
// - Non-inner / hyperedge / conflict-rule graphs route to `SolveCdcGoo`.
// - Pure binary inner graphs decompose into connected components, optimize each
//   with `SolveLinDp` over both `IKKBZ` and `GOO` orders (picking the cheaper),
//   and combine disconnected components by ascending estimated rows.
[[nodiscard]] inline std::shared_ptr<LinDpNode> SolveLargeJoinGraph(
    const LargeJoinGraph& graph, const LargeJoinDeadlineFn& deadline_fn = {},
    bool* deadline_exceeded = nullptr, bool fast_only = false) {
  const size_t n = graph.num_relations;
  if (n == 0 || graph.base_rows.size() != n) {
    return nullptr;
  }
  if (detail::HasNonInnerOrHyperEdge(graph)) {
    return fast_only ? nullptr
                     : SolveCdcGoo(graph, deadline_fn, deadline_exceeded);
  }
  const auto edges = detail::CollectBinaryEdges(graph);
  if (fast_only) {
    return detail::BuildFastLeftDeepTree(graph, edges,
                                         detail::BfsConnectedOrder(n, edges));
  }
  detail::DeadlinePoller poller{.fn = &deadline_fn,
                                .exceeded_out = deadline_exceeded};
  detail::Dsu dsu(n);
  for (const auto& e : edges) {
    dsu.Unite(e.u, e.v);
  }
  std::unordered_map<size_t, std::vector<size_t>> comp_map;
  for (size_t i = 0; i < n; ++i) {
    comp_map[dsu.Find(i)].push_back(i);
  }
  std::vector<std::vector<size_t>> comps;
  comps.reserve(comp_map.size());
  for (auto& [_, members] : comp_map) comps.push_back(std::move(members));
  std::sort(comps.begin(), comps.end(),
            [](const auto& a, const auto& b) { return a.front() < b.front(); });

  std::vector<size_t> local_id(n, 0);
  std::vector<size_t> comp_of(n, 0);
  std::vector<std::vector<LargeJoinEdge>> comp_edges(comps.size());
  for (size_t ci = 0; ci < comps.size(); ++ci) {
    for (size_t li = 0; li < comps[ci].size(); ++li) {
      local_id[comps[ci][li]] = li;
      comp_of[comps[ci][li]] = ci;
    }
  }
  for (const LargeJoinEdge& e : graph.edges) {
    size_t u = 0;
    size_t v = 0;
    if (!detail::ExtractBinaryEndpoints(e, n, &u, &v)) continue;
    const size_t ci = comp_of[u];
    comp_edges[ci].push_back(LargeJoinEdge{
        .left = local_id[u],
        .right = local_id[v],
        .selectivity = e.selectivity,
        .equiv_class = e.equiv_class,
    });
  }

  std::vector<std::shared_ptr<LinDpNode>> roots;
  roots.reserve(comps.size());
  for (size_t ci = 0; ci < comps.size(); ++ci) {
    const size_t m = comps[ci].size();
    if (m == 1) {
      roots.push_back(
          detail::MakeLeaf(comps[ci][0], graph.base_rows[comps[ci][0]]));
      continue;
    }
    LargeJoinGraph sub;
    sub.num_relations = m;
    sub.base_rows.reserve(m);
    for (size_t r : comps[ci]) sub.base_rows.push_back(graph.base_rows[r]);
    sub.edges = std::move(comp_edges[ci]);

    const auto sub_bin = detail::CollectBinaryEdges(sub);
    std::shared_ptr<LinDpNode> best;
    if (m <= kMaxDenseLargeJoinRelations && !poller.expired) {
      const auto ec = detail::BuildEcIndex(m, sub_bin);
      std::vector<double> lr(m);
      for (size_t i = 0; i < m; ++i) {
        lr[i] = detail::SafeLog(detail::SanitizeRows(sub.base_rows[i]));
      }
      const std::vector<size_t> ikkbz_ord =
          detail::IkkbzLinearizeComponent(m, lr, sub_bin, ec, &poller);
      const std::vector<size_t> goo_ord =
          poller.expired
              ? std::vector<size_t>{}
              : detail::GooLinearizeComponent(m, lr, sub_bin, ec, &poller)
                    .first;
      auto consider = [&](std::shared_ptr<LinDpNode> cand) {
        if (cand && (!best || detail::PlanCostBetter(
                                  cand->cross_count, cand->log_cost,
                                  best->cross_count, best->log_cost))) {
          best = std::move(cand);
        }
      };
      if (m <= kMaxLinDpRelations && !poller.expired) {
        bool sub_expired = false;
        if (!ikkbz_ord.empty()) {
          consider(SolveLinDp(sub, ikkbz_ord, deadline_fn, &sub_expired));
        }
        if (!sub_expired && !goo_ord.empty() && goo_ord != ikkbz_ord) {
          consider(SolveLinDp(sub, goo_ord, deadline_fn, &sub_expired));
        }
        if (sub_expired) {
          poller.expired = true;
          if (deadline_exceeded != nullptr) *deadline_exceeded = true;
        }
      }
      if (!best) {
        if (!ikkbz_ord.empty()) {
          consider(detail::BuildFastLeftDeepTree(sub, sub_bin, ikkbz_ord));
        }
        if (!goo_ord.empty() && goo_ord != ikkbz_ord) {
          consider(detail::BuildFastLeftDeepTree(sub, sub_bin, goo_ord));
        }
      }
    }
    if (!best) {
      best = detail::BuildFastLeftDeepTree(
          sub, sub_bin, detail::BfsConnectedOrder(m, sub_bin));
    }
    if (!best) return nullptr;
    detail::RemapLeaves(best, comps[ci]);
    roots.push_back(std::move(best));
  }
  return detail::CombineComponentsByRows(std::move(roots));
}

}  // namespace tinylamb::join_order

#endif  // TINYLAMB_PLAN_JOIN_ORDER_IKKBZ_LINDP_HPP
