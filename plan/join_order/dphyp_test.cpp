/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/join_order/dphyp.hpp"

#include <gtest/gtest.h>

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "plan/ir/column_id.hpp"
#include "plan/join_order/cdc.hpp"

namespace tinylamb::join_order {
namespace {

using plan_ir::RelBitSet;

RelBitSet Bits(std::initializer_list<size_t> idxs) {
  RelBitSet bs;
  for (size_t i : idxs) bs.Set(i);
  return bs;
}

RelBitSet AllBits(size_t n) {
  RelBitSet bs;
  for (size_t i = 0; i < n; ++i) bs.Set(i);
  return bs;
}

size_t CountLeaves(const std::shared_ptr<RelDpJoinNode>& root,
                   RelBitSet* seen) {
  size_t count = 0;
  std::vector<const RelDpJoinNode*> stack;
  if (root) stack.push_back(root.get());
  while (!stack.empty()) {
    const RelDpJoinNode* cur = stack.back();
    stack.pop_back();
    if (cur->rel_idx >= 0) {
      seen->Set(static_cast<size_t>(cur->rel_idx));
      ++count;
    } else {
      if (cur->left) stack.push_back(cur->left.get());
      if (cur->right) stack.push_back(cur->right.get());
    }
  }
  return count;
}

TEST(DpHypTest, SolvesTwentyFiveRelationChainExactly) {
  // C(25 + 1, 3) = 2600 csg-cmp pairs; no hardcoded N > 14 cliff.
  constexpr size_t kN = 25;
  RelHyperGraph g;
  g.num_relations = kN;
  g.base_rows.assign(kN, 100.0);
  g.base_rows[12] = 5.0;
  for (size_t i = 0; i + 1 < kN; ++i) {
    g.edges.push_back(RelHyperEdge{
        .left = RelBitSet::Single(i),
        .right = RelBitSet::Single(i + 1),
        .selectivity = 0.05,
    });
  }

  RelDpHypSolver solver(g);
  const RelDpHypResult res = solver.Solve();

  ASSERT_NE(res.root, nullptr);
  EXPECT_FALSE(res.truncated);
  EXPECT_FALSE(res.deadline_exceeded);
  EXPECT_EQ(res.stage, JoinOrderStage::kExactDphyp);
  EXPECT_EQ(res.pairs_evaluated, 2600U);
  EXPECT_EQ(res.root->rels, AllBits(kN));
}

TEST(DpHypTest, HandlesSixtyFourAndRoutesOverSixtyFourDirectlyToFallback) {
  // N = 64 boundary uses the single-word fast path without >= 64 shift UB.
  RelHyperGraph g64;
  g64.num_relations = 64;
  g64.base_rows.assign(64, 50.0);
  for (size_t i = 0; i + 1 < 64; ++i) {
    g64.edges.push_back(RelHyperEdge{
        .left = RelBitSet::Single(i),
        .right = RelBitSet::Single(i + 1),
        .selectivity = 0.05,
    });
  }
  DpHypOptions opts64;
  opts64.max_pairs = 500;
  const RelDpHypResult r64 = RelDpHypSolver(g64, opts64).Solve();

  ASSERT_NE(r64.root, nullptr);
  EXPECT_TRUE(r64.truncated);
  EXPECT_EQ(r64.root->rels, AllBits(64));
  EXPECT_GT(r64.pairs_evaluated, 0U);
  EXPECT_TRUE(r64.root->rels.Test(63));

  // N = 100 bypasses DPhyp and goes straight to SolveLargeJoinGraph.
  RelHyperGraph g100;
  g100.num_relations = 100;
  g100.base_rows.assign(100, 100.0);
  for (size_t i = 0; i + 1 < 100; ++i) {
    g100.edges.push_back(RelHyperEdge{
        .left = RelBitSet::Single(i),
        .right = RelBitSet::Single(i + 1),
        .selectivity = 0.02,
    });
  }
  const RelDpHypResult r100 = RelDpHypSolver(g100).Solve();

  ASSERT_NE(r100.root, nullptr);
  EXPECT_TRUE(r100.truncated);
  EXPECT_EQ(r100.stage, JoinOrderStage::kIkkbzLinDp);
  EXPECT_EQ(r100.pairs_evaluated, 0U);
  EXPECT_EQ(r100.visits, 0U);
  RelBitSet seen;
  EXPECT_EQ(CountLeaves(r100.root, &seen), 100U);
  EXPECT_EQ(seen, AllBits(100));
  EXPECT_TRUE(std::isfinite(r100.root->cost));
}

TEST(DpHypTest, EnforcesVisitBudgetAndDeadlineCallback) {
  RelHyperGraph clique;
  clique.num_relations = 12;
  clique.base_rows.assign(12, 50.0);
  for (size_t i = 0; i < 12; ++i) {
    for (size_t j = i + 1; j < 12; ++j) {
      clique.edges.push_back(RelHyperEdge{
          .left = RelBitSet::Single(i),
          .right = RelBitSet::Single(j),
          .selectivity = 0.05,
      });
    }
  }

  DpHypOptions visit_opts;
  visit_opts.max_pairs = 1000000;
  visit_opts.max_visits = 60;
  const RelDpHypResult vr = RelDpHypSolver(clique, visit_opts).Solve();

  ASSERT_NE(vr.root, nullptr);
  EXPECT_TRUE(vr.truncated);
  EXPECT_FALSE(vr.deadline_exceeded);
  EXPECT_LE(vr.visits, 64U);
  EXPECT_LT(vr.pairs_evaluated, 1000U);
  EXPECT_EQ(vr.root->rels, AllBits(12));

  size_t checks = 0;
  DpHypOptions dl_opts;
  dl_opts.max_pairs = 1000000;
  dl_opts.max_visits = 10000000;
  dl_opts.deadline_fn = [&checks]() {
    ++checks;
    return checks >= 2;  // 1st call at entry, 2nd call at ~1024 visits
  };
  const RelDpHypResult dr = RelDpHypSolver(clique, dl_opts).Solve();

  ASSERT_NE(dr.root, nullptr);
  EXPECT_TRUE(dr.truncated);
  EXPECT_TRUE(dr.deadline_exceeded);
  EXPECT_EQ(checks, 2U);
  EXPECT_GE(dr.visits, DpHypOptions::kDeadlineCheckInterval);
  EXPECT_LT(dr.visits, 2 * DpHypOptions::kDeadlineCheckInterval);
  EXPECT_EQ(dr.root->rels, AllBits(12));
}

TEST(DpHypTest, FullOuterIsCommutativeAndLeftOuterIsAsymmetric) {
  auto asymmetric_cost = [](const JoinCostInput& in) {
    return in.lhs_rows < in.rhs_rows ? 1.0 : 1000.0;
  };
  DpHypOptions opts;
  opts.cost_fn = asymmetric_cost;

  RelHyperGraph full_g;
  full_g.num_relations = 2;
  full_g.base_rows = {100.0, 10.0};
  full_g.edges.push_back(RelHyperEdge{
      .left = RelBitSet::Single(0),
      .right = RelBitSet::Single(1),
      .kind = JoinKind::kFullOuter,
  });
  const RelDpHypResult full_res = RelDpHypSolver(full_g, opts).Solve();

  ASSERT_NE(full_res.root, nullptr);
  EXPECT_EQ(full_res.root->kind, JoinKind::kFullOuter);
  EXPECT_EQ(full_res.root->left->rel_idx, 1);
  EXPECT_EQ(full_res.root->right->rel_idx, 0);
  EXPECT_DOUBLE_EQ(full_res.root->cost, 1.0);

  RelHyperGraph left_g = full_g;
  left_g.edges[0].kind = JoinKind::kLeftOuter;
  const RelDpHypResult left_res = RelDpHypSolver(left_g, opts).Solve();

  ASSERT_NE(left_res.root, nullptr);
  EXPECT_EQ(left_res.root->kind, JoinKind::kLeftOuter);
  EXPECT_EQ(left_res.root->left->rel_idx, 0);
  EXPECT_EQ(left_res.root->right->rel_idx, 1);
  EXPECT_DOUBLE_EQ(left_res.root->cost, 1000.0);
}

TEST(DpHypTest, InjectedCardinalityCallbackOverridesNaiveProduct) {
  // 3-table chain 0 -- 1 -- 2 with equal base rows and selectivities.
  // Inject cardinality oracle making (1, 2) yield 1 row and (0, 1) yield 1e6.
  RelHyperGraph g;
  g.num_relations = 3;
  g.base_rows = {1000.0, 1000.0, 1000.0};
  g.edges = {
      {.left = RelBitSet::Single(0),
       .right = RelBitSet::Single(1),
       .selectivity = 0.5},
      {.left = RelBitSet::Single(1),
       .right = RelBitSet::Single(2),
       .selectivity = 0.5},
  };
  size_t ce_calls = 0;
  DpHypOptions opts;
  opts.cardinality_fn = [&](const JoinCardinalityInput& in) {
    ++ce_calls;
    const RelBitSet u = in.lhs_rels.Union(in.rhs_rels);
    if (u == Bits({1, 2})) return 1.0;
    if (u == Bits({0, 1})) return 1e6;
    return 10.0;
  };

  const RelDpHypResult res = RelDpHypSolver(g, opts).Solve();

  ASSERT_NE(res.root, nullptr);
  EXPECT_GT(ce_calls, 0U);
  EXPECT_FALSE(res.truncated);
  EXPECT_TRUE((res.root->left->rels == Bits({1, 2}) &&
               res.root->right->rels == Bits({0})) ||
              (res.root->right->rels == Bits({1, 2}) &&
               res.root->left->rels == Bits({0})));
  EXPECT_DOUBLE_EQ(res.root->rows, 10.0);
}

TEST(DpHypTest, CdcBlocksInvalidOuterReorderingsInDphyp) {
  // R0 LEFT JOIN (R1 INNER JOIN R2): even if R0=1, R1=1, R2=1e6 would make
  // joining R0 and R1 first vastly cheaper, CD-C forbids it.
  auto make_leaf = [](int idx) {
    auto n = std::make_shared<CdcNode>();
    n->rel_idx = idx;
    return n;
  };
  auto make_join = [](JoinKind kind, size_t pid, RelBitSet ses,
                      std::shared_ptr<CdcNode> l, std::shared_ptr<CdcNode> r) {
    auto n = std::make_shared<CdcNode>();
    n->kind = kind;
    n->pred_id = pid;
    n->ses = std::move(ses);
    n->selectivity = 0.1;
    n->left = std::move(l);
    n->right = std::move(r);
    return n;
  };
  auto tree = make_join(
      JoinKind::kLeftOuter, 1, Bits({0, 1}), make_leaf(0),
      make_join(JoinKind::kInner, 0, Bits({1, 2}), make_leaf(1), make_leaf(2)));
  auto rejects = [](size_t, const RelBitSet&) { return true; };
  const auto cdc_edges = GenerateCdc(*tree, rejects);
  ASSERT_TRUE(cdc_edges.has_value());

  const RelHyperGraph g =
      RelHyperGraph::FromCdcEdges(3, {1.0, 1.0, 1e6}, *cdc_edges);
  const RelDpHypResult res = RelDpHypSolver(g).Solve();

  ASSERT_NE(res.root, nullptr);
  EXPECT_FALSE(res.truncated);
  EXPECT_EQ(res.root->kind, JoinKind::kLeftOuter);
  EXPECT_EQ(res.root->left->rels, Bits({0}));
  EXPECT_EQ(res.root->right->rels, Bits({1, 2}));
}

TEST(DpHypTest, PreservesAllThreeWaveAFixes) {
  // 1. Chain 0 - 2 - 1 exercises x | ((v - 1) & orig_n) to find ({0}, {1, 2}).
  RelHyperGraph chain;
  chain.num_relations = 3;
  chain.base_rows = {10000.0, 10.0, 10.0};
  chain.edges = {
      {.left = RelBitSet::Single(0),
       .right = RelBitSet::Single(2),
       .selectivity = 0.5},
      {.left = RelBitSet::Single(2),
       .right = RelBitSet::Single(1),
       .selectivity = 0.001},
  };
  const RelDpHypResult cr = RelDpHypSolver(chain).Solve();

  ASSERT_NE(cr.root, nullptr);
  EXPECT_FALSE(cr.truncated);
  EXPECT_TRUE((cr.root->left->rels == Bits({0}) &&
               cr.root->right->rels == Bits({1, 2})) ||
              (cr.root->left->rels == Bits({1, 2}) &&
               cr.root->right->rels == Bits({0})));

  // 2. 8-table clique forces repeated dp_ rehashes during EmitCsgCmp.
  RelHyperGraph clique;
  clique.num_relations = 8;
  clique.base_rows.assign(8, 50.0);
  for (size_t i = 0; i < 8; ++i) {
    for (size_t j = i + 1; j < 8; ++j) {
      clique.edges.push_back(RelHyperEdge{
          .left = RelBitSet::Single(i),
          .right = RelBitSet::Single(j),
          .selectivity = 0.05,
      });
    }
  }
  const RelDpHypResult qr = RelDpHypSolver(clique).Solve();

  ASSERT_NE(qr.root, nullptr);
  EXPECT_FALSE(qr.truncated);
  EXPECT_EQ(qr.pairs_evaluated, 3025U);
  EXPECT_EQ(qr.root->rels, AllBits(8));
}

TEST(DpHypTest,
     DecomposesDisconnectedComponentsChecksConnectedAndRejectsMixedCut) {
  // 1. Disconnected graph ({0,1,2} and {3,4}) solves each component with exact
  // DPhyp (truncated == false) and remaps cardinality_fn rels/edge_indices.
  {
    RelHyperGraph g;
    g.num_relations = 5;
    g.base_rows = {100.0, 10.0, 100.0, 20.0, 30.0};
    g.edges = {
        {.left = RelBitSet::Single(0),
         .right = RelBitSet::Single(1),
         .selectivity = 0.1},
        {.left = RelBitSet::Single(1),
         .right = RelBitSet::Single(2),
         .selectivity = 0.1},
        {.left = RelBitSet::Single(3),
         .right = RelBitSet::Single(4),
         .selectivity = 0.05},
    };
    bool saw_orig_edge2 = false;
    DpHypOptions opts;
    opts.cardinality_fn = [&](const JoinCardinalityInput& in) {
      if (in.lhs_rels.Union(in.rhs_rels) == Bits({3, 4})) {
        EXPECT_EQ(in.edge_indices.size(), 1U);
        if (!in.edge_indices.empty() && in.edge_indices[0] == 2U) {
          saw_orig_edge2 = true;
        }
      }
      return std::max(1.0, in.lhs_rows * in.rhs_rows * in.combined_selectivity);
    };
    const RelDpHypResult res = RelDpHypSolver(g, opts).Solve();
    ASSERT_NE(res.root, nullptr);
    EXPECT_FALSE(res.truncated);
    EXPECT_EQ(res.stage, JoinOrderStage::kExactDphyp);
    EXPECT_TRUE(res.root->is_cross);
    EXPECT_EQ(res.root->rels, AllBits(5));
    EXPECT_EQ(res.pairs_evaluated, 5U);  // C(4,3)=4 + C(3,3)=1
    EXPECT_TRUE(saw_orig_edge2);
  }

  // 2. Hyperedge {0} -- {1, 2} with binary (1, 2): ({0}, {1}) is NOT connected
  // and must not consume a pairs_evaluated slot.
  {
    RelHyperGraph g;
    g.num_relations = 3;
    g.base_rows = {10.0, 10.0, 10.0};
    g.edges = {
        {.left = RelBitSet::Single(1),
         .right = RelBitSet::Single(2),
         .selectivity = 0.1},
        {.left = RelBitSet::Single(0),
         .right = Bits({1, 2}),
         .selectivity = 0.1},
    };
    const RelDpHypResult res = RelDpHypSolver(g).Solve();
    ASSERT_NE(res.root, nullptr);
    EXPECT_FALSE(res.truncated);
    EXPECT_EQ(res.pairs_evaluated, 2U);  // ({1},{2}) and ({0},{1,2}) only
  }

  // 3. Mixing kInner and kLeftOuter on the same cut is rejected (fail-closed).
  {
    RelHyperGraph g;
    g.num_relations = 2;
    g.base_rows = {100.0, 100.0};
    g.edges = {
        {.left = RelBitSet::Single(0),
         .right = RelBitSet::Single(1),
         .kind = JoinKind::kInner,
         .selectivity = 0.1},
        {.left = RelBitSet::Single(0),
         .right = RelBitSet::Single(1),
         .kind = JoinKind::kLeftOuter,
         .selectivity = 0.1},
    };
    const RelDpHypResult res = RelDpHypSolver(g).Solve();
    EXPECT_EQ(res.root, nullptr);
  }

  // 4. Fallback on N > 64 honors deadline_fn and returns a valid fast tree.
  {
    RelHyperGraph g;
    g.num_relations = 80;
    g.base_rows.assign(80, 100.0);
    for (size_t i = 0; i + 1 < 80; ++i) {
      g.edges.push_back({.left = RelBitSet::Single(i),
                         .right = RelBitSet::Single(i + 1),
                         .selectivity = 0.05});
    }
    size_t checks = 0;
    DpHypOptions opts;
    opts.deadline_fn = [&checks] { return ++checks >= 2; };
    const RelDpHypResult res = RelDpHypSolver(g, opts).Solve();
    ASSERT_NE(res.root, nullptr);
    EXPECT_TRUE(res.truncated);
    EXPECT_TRUE(res.deadline_exceeded);
    EXPECT_EQ(res.root->rels, AllBits(80));
  }
}

TEST(DpHypTest, TruncatedFallbackRescoredWithCostFnAndCardinalityFn) {
  // 6-table chain where exact DPhyp populates dp_[full] before truncating on a
  // tight max_pairs; cost_fn scales costs by 1e6 (so an un-rescored fallback
  // would look ~1e6x cheaper than dp_[full] and wrongly win!).
  constexpr size_t kN = 6;
  RelHyperGraph g;
  g.num_relations = kN;
  g.base_rows = {10.0, 20.0, 30.0, 40.0, 50.0, 1000.0};
  for (size_t i = 0; i + 1 < kN; ++i) {
    g.edges.push_back({.left = RelBitSet::Single(i),
                       .right = RelBitSet::Single(i + 1),
                       .selectivity = 0.01});
  }
  const size_t full_pairs = RelDpHypSolver(g).Solve().pairs_evaluated;
  ASSERT_GT(full_pairs, 10U);

  // Give the right-deep tree (0, {1..5}) — which DPhyp visits early during
  // rev=0 — a strictly lower cost_fn than any other split (while IKKBZ+LinDP
  // prefers joining small {0..4} before 1000-row relation 5), scaled by 1e6.
  DpHypOptions opts;
  opts.max_pairs = full_pairs - 1;
  opts.cardinality_fn = [](const JoinCardinalityInput& in) {
    return std::max(1.0, in.lhs_rows * in.rhs_rows * in.combined_selectivity);
  };
  opts.cost_fn = [](const JoinCostInput& in) {
    const double base = (in.lhs_rows + in.rhs_rows + in.out_rows) * 1e6;
    const bool is_root =
        in.lhs_rels != nullptr && in.rhs_rels != nullptr &&
        (in.lhs_rels->PopCount() + in.rhs_rels->PopCount() == kN);
    const bool is_0_rest =
        is_root && (in.lhs_rels->PopCount() == 1 && in.lhs_rels->Test(0));
    return is_root && !is_0_rest ? base * 100.0 : base;
  };
  const RelDpHypResult res = RelDpHypSolver(g, opts).Solve();

  ASSERT_NE(res.root, nullptr);
  EXPECT_TRUE(res.truncated);
  EXPECT_GT(res.root->cost, 1e6);
  EXPECT_EQ(res.stage, JoinOrderStage::kExactDphyp);
  EXPECT_EQ(res.root->left->rels, Bits({0}));

  // Even when dp_[full] is NOT reached (max_pairs = 1), fallback root is
  // rescored into cost_fn units and picks a different split from (0, {1..5}).
  opts.max_pairs = 1;
  const RelDpHypResult fb_only = RelDpHypSolver(g, opts).Solve();
  ASSERT_NE(fb_only.root, nullptr);
  EXPECT_TRUE(fb_only.truncated);
  EXPECT_EQ(fb_only.stage, JoinOrderStage::kIkkbzLinDp);
  EXPECT_GT(fb_only.root->cost, 1e6);
  EXPECT_NE(fb_only.root->left->rels, Bits({0}));
}

TEST(DpHypTest, EmitPairFnCollectsOnlyValidConflictFreeCuts) {
  // (R0 ⟕ R1) ⋈ R2 on R0=R1 and R0=R2 (l-asscom allowed; R1 ⟕ R0 forbidden).
  auto mk_leaf = [](int i) {
    auto n = std::make_shared<CdcNode>();
    n->rel_idx = i;
    return n;
  };
  auto lo = std::make_shared<CdcNode>();
  lo->kind = JoinKind::kLeftOuter;
  lo->pred_id = 0;
  lo->ses = Bits({0, 1});
  lo->left = mk_leaf(0);
  lo->right = mk_leaf(1);
  auto top = std::make_shared<CdcNode>();
  top->kind = JoinKind::kInner;
  top->pred_id = 1;
  top->ses = Bits({0, 2});
  top->left = lo;
  top->right = mk_leaf(2);
  const auto edges = GenerateCdc(*top);
  ASSERT_TRUE(edges.has_value());
  const RelHyperGraph g =
      RelHyperGraph::FromCdcEdges(3, {100.0, 50.0, 10.0}, *edges);

  bool saw_lo_0_1 = false;
  bool saw_lo_02_1 = false;
  bool saw_in_0_2 = false;
  bool saw_in_2_0 = false;
  bool saw_reversed_lo = false;
  DpHypOptions opts;
  opts.emit_pair_fn = [&](const std::shared_ptr<RelDpJoinNode>& cand) {
    if (cand->kind == JoinKind::kLeftOuter) {
      if (cand->left->rels == Bits({0}) && cand->right->rels == Bits({1})) {
        saw_lo_0_1 = true;
      } else if (cand->left->rels == Bits({0, 2}) &&
                 cand->right->rels == Bits({1})) {
        saw_lo_02_1 = true;
      } else if (cand->left->rels.Test(1)) {
        saw_reversed_lo = true;
      }
    } else if (cand->kind == JoinKind::kInner) {
      if (cand->left->rels == Bits({0}) && cand->right->rels == Bits({2})) {
        saw_in_0_2 = true;
      } else if (cand->left->rels == Bits({2}) &&
                 cand->right->rels == Bits({0})) {
        saw_in_2_0 = true;
      }
    }
  };
  const RelDpHypResult res = RelDpHypSolver(g, opts).Solve();

  ASSERT_NE(res.root, nullptr);
  EXPECT_FALSE(res.truncated);
  EXPECT_TRUE(saw_lo_0_1);
  EXPECT_TRUE(saw_lo_02_1);
  EXPECT_TRUE(saw_in_0_2);
  EXPECT_TRUE(saw_in_2_0);
  EXPECT_FALSE(saw_reversed_lo);
}

TEST(DpHypTest, DisconnectedBudgetExhaustedFallbackRescoresWithFastEdges) {
  RelHyperGraph g;
  g.num_relations = 5;
  g.base_rows = {100.0, 200.0, 300.0, 40.0, 50.0};
  g.edges.push_back(
      RelHyperEdge{.left = Bits({0}), .right = Bits({1}), .selectivity = 0.1});
  g.edges.push_back(
      RelHyperEdge{.left = Bits({1}), .right = Bits({2}), .selectivity = 0.1});
  g.edges.push_back(
      RelHyperEdge{.left = Bits({3}), .right = Bits({4}), .selectivity = 0.05});

  bool saw_comp2_card = false;
  bool comp2_had_edge = false;
  bool saw_comp2_cost = false;
  bool comp2_was_cross = true;
  DpHypOptions opts;
  opts.max_pairs = 2;
  opts.cardinality_fn = [&](const JoinCardinalityInput& in) -> double {
    if ((in.lhs_rels == Bits({3}) && in.rhs_rels == Bits({4})) ||
        (in.lhs_rels == Bits({4}) && in.rhs_rels == Bits({3}))) {
      saw_comp2_card = true;
      comp2_had_edge = !in.edge_indices.empty();
    }
    return std::max(1.0, in.lhs_rows * in.rhs_rows * in.combined_selectivity);
  };
  opts.cost_fn = [&](const JoinCostInput& in) -> double {
    if (in.lhs_rels != nullptr && in.rhs_rels != nullptr &&
        ((*in.lhs_rels == Bits({3}) && *in.rhs_rels == Bits({4})) ||
         (*in.lhs_rels == Bits({4}) && *in.rhs_rels == Bits({3})))) {
      saw_comp2_cost = true;
      comp2_was_cross = in.is_cross;
    }
    return in.lhs_rows + in.rhs_rows + in.out_rows;
  };
  const RelDpHypResult res = RelDpHypSolver(g, opts).Solve();

  ASSERT_NE(res.root, nullptr);
  EXPECT_TRUE(res.truncated);
  EXPECT_TRUE(saw_comp2_card);
  EXPECT_TRUE(comp2_had_edge);
  EXPECT_TRUE(saw_comp2_cost);
  EXPECT_FALSE(comp2_was_cross);
}

TEST(DpHypTest, FromCdcEdgesComputesDsuEquivClassesAndPreservesNonInner) {
  const std::vector<CdcEdge> tri_edges = {
      {.pred_id = 0,
       .kind = JoinKind::kInner,
       .ses = Bits({0, 1}),
       .tes = Bits({0, 1}),
       .left = Bits({0}),
       .right = Bits({1}),
       .selectivity = 0.01},
      {.pred_id = 1,
       .kind = JoinKind::kInner,
       .ses = Bits({1, 2}),
       .tes = Bits({1, 2}),
       .left = Bits({1}),
       .right = Bits({2}),
       .selectivity = 0.01},
      {.pred_id = 2,
       .kind = JoinKind::kInner,
       .ses = Bits({0, 2}),
       .tes = Bits({0, 2}),
       .left = Bits({0}),
       .right = Bits({2}),
       .selectivity = 0.01},
  };
  const std::vector<RelHyperGraph::EquivColPair> trans_pairs = {
      {.lhs_col = 10, .rhs_col = 20, .valid = true},
      {.lhs_col = 20, .rhs_col = 30, .valid = true},
      {.lhs_col = 10, .rhs_col = 30, .valid = true},
  };
  const std::vector<RelHyperGraph::EquivColPair> indep_pairs = {
      {.lhs_col = 10, .rhs_col = 20, .valid = true},
      {.lhs_col = 21, .rhs_col = 31, .valid = true},
      {.lhs_col = 12, .rhs_col = 32, .valid = true},
  };

  const RelHyperGraph g_trans = RelHyperGraph::FromCdcEdges(
      3, {1000.0, 1000.0, 1000.0}, tri_edges, trans_pairs);
  const RelHyperGraph g_indep = RelHyperGraph::FromCdcEdges(
      3, {1000.0, 1000.0, 1000.0}, tri_edges, indep_pairs);
  const RelDpHypResult r_trans = RelDpHypSolver(g_trans).Solve();
  const RelDpHypResult r_indep = RelDpHypSolver(g_indep).Solve();

  ASSERT_EQ(g_trans.edges.size(), 3U);
  EXPECT_EQ(g_trans.edges[0].equiv_class, 0);
  EXPECT_EQ(g_trans.edges[1].equiv_class, 0);
  EXPECT_EQ(g_trans.edges[2].equiv_class, 0);
  EXPECT_EQ(g_indep.edges[0].equiv_class, 0);
  EXPECT_EQ(g_indep.edges[1].equiv_class, 1);
  EXPECT_EQ(g_indep.edges[2].equiv_class, 2);
  ASSERT_NE(r_trans.root, nullptr);
  ASSERT_NE(r_indep.root, nullptr);
  // Transitive triangle applies 0.01 twice (1e9 * 1e-4 = 1e5); independent
  // triangle applies 0.01 three times (1e9 * 1e-6 = 1e3).
  EXPECT_NEAR(r_trans.root->rows, 1e5, 1e2);
  EXPECT_NEAR(r_indep.root->rows, 1e3, 1.0);

  // Non-inner and rule-constrained inner edges remain equiv_class = -1.
  std::vector<CdcEdge> mixed_edges = tri_edges;
  mixed_edges[0].kind = JoinKind::kLeftOuter;
  mixed_edges[1].rules.push_back(
      RelConflictRule{.trigger = Bits({1}), .required = Bits({0})});
  const RelHyperGraph g_mixed = RelHyperGraph::FromCdcEdges(
      3, {1000.0, 1000.0, 1000.0}, mixed_edges, trans_pairs);
  EXPECT_EQ(g_mixed.edges[0].equiv_class, -1);
  EXPECT_EQ(g_mixed.edges[1].equiv_class, -1);
  EXPECT_EQ(g_mixed.edges[2].equiv_class, 0);
}

TEST(DpHypTest, DisconnectedComponentsForwardEmitPairFnWithGlobalIds) {
  RelHyperGraph g;
  g.num_relations = 5;
  g.base_rows = {100.0, 10.0, 100.0, 20.0, 30.0};
  g.edges = {
      {.left = Bits({0}), .right = Bits({1}), .selectivity = 0.1},
      {.left = Bits({1}), .right = Bits({2}), .selectivity = 0.1},
      {.left = Bits({3}), .right = Bits({4}), .selectivity = 0.05},
  };
  bool saw_01 = false;
  bool saw_12 = false;
  bool saw_34 = false;
  bool saw_root_cross = false;
  DpHypOptions opts;
  opts.emit_pair_fn = [&](const std::shared_ptr<RelDpJoinNode>& cand) {
    ASSERT_NE(cand, nullptr);
    ASSERT_NE(cand->left, nullptr);
    ASSERT_NE(cand->right, nullptr);
    const RelBitSet u = cand->left->rels.Union(cand->right->rels);
    EXPECT_EQ(u, cand->rels);
    if (u == Bits({0, 1})) saw_01 = true;
    if (u == Bits({1, 2})) saw_12 = true;
    if (u == Bits({3, 4})) {
      saw_34 = true;
      EXPECT_TRUE((cand->left->rel_idx == 3 && cand->right->rel_idx == 4) ||
                  (cand->left->rel_idx == 4 && cand->right->rel_idx == 3));
    }
    if (u == AllBits(5) && cand->is_cross) {
      saw_root_cross = true;
      EXPECT_TRUE((cand->left->rels == Bits({0, 1, 2}) &&
                   cand->right->rels == Bits({3, 4})) ||
                  (cand->left->rels == Bits({3, 4}) &&
                   cand->right->rels == Bits({0, 1, 2})));
    }
  };

  const RelDpHypResult res = RelDpHypSolver(g, opts).Solve();

  ASSERT_NE(res.root, nullptr);
  EXPECT_FALSE(res.truncated);
  EXPECT_TRUE(saw_01);
  EXPECT_TRUE(saw_12);
  EXPECT_TRUE(saw_34);
  EXPECT_TRUE(saw_root_cross);
}

TEST(DpHypTest, RejectsPairsThatWouldDropTesExtendedEdge) {
  // TPC-DS q72 core: cs(0) -[item]- inv(1) -[date]- d2(3) -[week]- d1(2), and
  // cs -[sold_date]- d1 whose TES was extended by CD-C to {cs, inv} | {d1}
  // (an unsafe cs/inv predicate below it). ((d1 x d2) x inv) x cs first unites
  // cs and d1 with inv on d1's side, where the edge's TES endpoints cannot
  // hold, so no later join could evaluate `cs.sold = d1.sk`: such a pair must
  // never be generated.
  RelHyperGraph g;
  g.num_relations = 4;
  g.base_rows = {25000.0, 59300.0, 365.0, 2191.0};
  g.edges.push_back(RelHyperEdge{.left = Bits({0}),
                                 .right = Bits({1}),
                                 .selectivity = 1.0 / 1200.0,
                                 .ses = Bits({0, 1})});
  g.edges.push_back(RelHyperEdge{.left = Bits({1}),
                                 .right = Bits({3}),
                                 .selectivity = 1.0 / 2191.0,
                                 .ses = Bits({1, 3})});
  g.edges.push_back(RelHyperEdge{.left = Bits({2}),
                                 .right = Bits({3}),
                                 .selectivity = 1.0 / 313.0,
                                 .ses = Bits({2, 3})});
  g.edges.push_back(RelHyperEdge{.left = Bits({0, 1}),
                                 .right = Bits({2}),
                                 .selectivity = 1.0 / 2191.0,
                                 .ses = Bits({0, 2})});
  const auto applicable_everywhere = [&](const RelBitSet& s1,
                                         const RelBitSet& s2) {
    const RelBitSet both = s1.Union(s2);
    for (const RelHyperEdge& e : g.edges) {
      const bool straddles = e.ses.Intersects(s1) && e.ses.Intersects(s2) &&
                             e.ses.IsSubsetOf(both);
      const bool fwd = e.left.IsSubsetOf(s1) && e.right.IsSubsetOf(s2);
      const bool bwd = e.left.IsSubsetOf(s2) && e.right.IsSubsetOf(s1);
      if (straddles && !fwd && !bwd) {
        return false;
      }
    }
    return true;
  };
  size_t emitted = 0;
  bool all_valid = true;
  DpHypOptions opts;
  opts.emit_pair_fn = [&](const std::shared_ptr<RelDpJoinNode>& cand) {
    if (cand && cand->left && cand->right) {
      ++emitted;
      all_valid = all_valid &&
                  applicable_everywhere(cand->left->rels, cand->right->rels);
    }
  };

  const RelDpHypResult res = RelDpHypSolver(g, opts).Solve();

  ASSERT_NE(res.root, nullptr);
  EXPECT_EQ(res.root->rels, AllBits(4));
  EXPECT_GT(emitted, 0U);
  EXPECT_TRUE(all_valid);
  std::vector<const RelDpJoinNode*> stack{res.root.get()};
  while (!stack.empty()) {
    const RelDpJoinNode* n = stack.back();
    stack.pop_back();
    if (n->rel_idx >= 0 || !n->left || !n->right) {
      continue;
    }
    EXPECT_TRUE(applicable_everywhere(n->left->rels, n->right->rels));
    stack.push_back(n->left.get());
    stack.push_back(n->right.get());
  }
}

}  // namespace
}  // namespace tinylamb::join_order
