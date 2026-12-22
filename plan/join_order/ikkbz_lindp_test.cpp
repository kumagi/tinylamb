/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/join_order/ikkbz_lindp.hpp"

#include <gtest/gtest.h>

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "common/join_kind.hpp"
#include "plan/ir/column_id.hpp"

namespace tinylamb::join_order {
namespace {

using plan_ir::RelBitSet;

RelBitSet CollectLeaves(const std::shared_ptr<LinDpNode>& root,
                        size_t* leaf_count) {
  RelBitSet seen;
  size_t count = 0;
  std::vector<const LinDpNode*> stack;
  if (root) stack.push_back(root.get());
  while (!stack.empty()) {
    const LinDpNode* cur = stack.back();
    stack.pop_back();
    if (cur->rel_idx >= 0) {
      seen.Set(static_cast<size_t>(cur->rel_idx));
      ++count;
    } else {
      if (cur->left) stack.push_back(cur->left.get());
      if (cur->right) stack.push_back(cur->right.get());
    }
  }
  *leaf_count = count;
  return seen;
}

TEST(IkkbzLinDpTest, RejectsInvalidOutOfRangeAndDuplicateOrders) {
  LargeJoinGraph g;
  g.num_relations = 3;
  g.base_rows = {10.0, 20.0, 30.0};
  g.edges = {{.left = 0, .right = 1}, {.left = 1, .right = 2}};

  EXPECT_EQ(SolveLinDp(g, {}), nullptr);
  EXPECT_EQ(SolveLinDp(g, {0, 1}), nullptr);
  EXPECT_EQ(SolveLinDp(g, {0, 1, 2, 0}), nullptr);
  EXPECT_EQ(SolveLinDp(g, {0, 1, 3}), nullptr);
  EXPECT_EQ(SolveLinDp(g, {0, 1, 1}), nullptr);
  EXPECT_NE(SolveLinDp(g, {0, 1, 2}), nullptr);
}

TEST(IkkbzLinDpTest, AvoidsDisconnectedSplitWhenConnectedSplitExists) {
  // Chain 0 -- 1 -- 2 given in scrambled order [0, 2, 1].
  // Split {0} | {2, 1} is connected (0 cross joins); {0, 2} | {1} is a cross
  // join and must be avoided even when 0 and 2 are tiny.
  LargeJoinGraph g;
  g.num_relations = 3;
  g.base_rows = {2.0, 1000.0, 2.0};
  g.edges = {
      {.left = 0, .right = 1, .selectivity = 0.01},
      {.left = 1, .right = 2, .selectivity = 0.01},
  };

  const auto root = SolveLinDp(g, {0, 2, 1});

  ASSERT_NE(root, nullptr);
  EXPECT_EQ(root->cross_count, 0U);
  EXPECT_FALSE(root->is_cross);
  EXPECT_EQ(root->left->rel_idx, 0);
  EXPECT_FALSE(root->right->is_cross);
}

TEST(IkkbzLinDpTest, DisconnectedComponentsDecomposedAndCostIncludesProduct) {
  LargeJoinGraph g;
  g.num_relations = 4;
  // Component A: {0, 1} -> est 10000 rows; Component B: {2} -> 3; C: {3} -> 5.
  g.base_rows = {100.0, 100.0, 3.0, 5.0};
  g.edges = {{.left = 0, .right = 1, .selectivity = 1.0}};

  const auto root = SolveLargeJoinGraph(g);

  ASSERT_NE(root, nullptr);
  size_t leaves = 0;
  EXPECT_EQ(CollectLeaves(root, &leaves).PopCount(), 4U);
  EXPECT_EQ(leaves, 4U);
  EXPECT_EQ(root->cross_count, 2U);
  EXPECT_TRUE(root->is_cross);
  // Smallest two components (3 and 5 -> 15) must join before 10000.
  const double prod = 15.0 * 10000.0;
  EXPECT_GE(root->cost, prod);
}

TEST(IkkbzLinDpTest, LogSpaceAvoidsOverflowAndClampBiasAndDedupsEc) {
  // High-fanout chain where double row counts would overflow (1e10^40 > 1e308).
  LargeJoinGraph huge;
  huge.num_relations = 40;
  huge.base_rows.assign(40, 1e10);
  for (size_t i = 0; i + 1 < 40; ++i) {
    huge.edges.push_back({.left = i, .right = i + 1, .selectivity = 1.0});
  }

  const auto huge_root = SolveLargeJoinGraph(huge);

  ASSERT_NE(huge_root, nullptr);
  EXPECT_TRUE(std::isfinite(huge_root->cost));
  EXPECT_TRUE(std::isfinite(huge_root->log_cost));
  EXPECT_GT(huge_root->log_rows, 709.0);

  // Equivalence class clique: 4 tables with 6 edges all in EC 0 (sel 0.01).
  // True selectivity is 0.01^3 = 1e-6 (not 0.01^6 = 1e-12).
  LargeJoinGraph ec_clique;
  ec_clique.num_relations = 4;
  ec_clique.base_rows.assign(4, 1000.0);
  for (size_t i = 0; i < 4; ++i) {
    for (size_t j = i + 1; j < 4; ++j) {
      ec_clique.edges.push_back(
          {.left = i, .right = j, .selectivity = 0.01, .equiv_class = 0});
    }
  }

  const auto ec_root = SolveLinDp(ec_clique, {0, 1, 2, 3});

  ASSERT_NE(ec_root, nullptr);
  // 1000^4 * 0.01^3 = 1e12 * 1e-6 = 1e6.
  EXPECT_NEAR(ec_root->log_rows, std::log(1e6), 1e-6);

  // Deep chain with selectivity well below the old 1e-12 clamp:
  // 20 tables of 1e6 rows with 19 edges of sel 1e-4 -> 1e120 * 1e-76 = 1e44.
  LargeJoinGraph tiny_sel;
  tiny_sel.num_relations = 20;
  tiny_sel.base_rows.assign(20, 1e6);
  for (size_t i = 0; i + 1 < 20; ++i) {
    tiny_sel.edges.push_back({.left = i, .right = i + 1, .selectivity = 1e-4});
  }

  const auto tiny_root = SolveLargeJoinGraph(tiny_sel);

  ASSERT_NE(tiny_root, nullptr);
  EXPECT_NEAR(tiny_root->log_rows, 44.0 * std::log(10.0), 1e-4);
}

TEST(IkkbzLinDpTest, IkkbzPrefersSelectiveChainBeforeExpandingBranch) {
  // Root 0 (1000) --[0.01]--> 1 (10, T=0.1) and 0 --[0.5]--> 2 (10, T=5.0).
  // Both IKKBZ and SolveLargeJoinGraph must join selective (0, 1) before 2.
  LargeJoinGraph g;
  g.num_relations = 3;
  g.base_rows = {1000.0, 10.0, 10.0};
  g.edges = {
      {.left = 0, .right = 1, .selectivity = 0.01},
      {.left = 0, .right = 2, .selectivity = 0.5},
  };

  const auto root = SolveLargeJoinGraph(g);

  ASSERT_NE(root, nullptr);
  ASSERT_NE(root->left, nullptr);
  ASSERT_NE(root->right, nullptr);
  EXPECT_TRUE(root->left->rel_idx == 2 || root->right->rel_idx == 2);
}

TEST(IkkbzLinDpTest, RoutesNonInnerAndHyperEdgesToCdcGoo) {
  // R0 LEFT JOIN (R1 INNER JOIN R2): conflict rule blocks R0-R1 before R2.
  LargeJoinGraph g;
  g.num_relations = 3;
  g.base_rows = {100.0, 100.0, 100.0};
  RelBitSet r0 = RelBitSet::Single(0);
  RelBitSet r1 = RelBitSet::Single(1);
  RelBitSet r2 = RelBitSet::Single(2);
  g.edges = {
      {.left = 1, .right = 2, .selectivity = 0.1},
      {.left = 0,
       .right = 1,
       .selectivity = 0.1,
       .kind = JoinKind::kLeftOuter,
       .left_rels = r0,
       .right_rels = r1,
       .rules = {{.trigger = r1, .required = r1.Union(r2)}}},
  };

  EXPECT_EQ(SolveLinDp(g, {0, 1, 2}), nullptr);
  const auto root = SolveLargeJoinGraph(g);

  ASSERT_NE(root, nullptr);
  EXPECT_EQ(root->kind, JoinKind::kLeftOuter);
  EXPECT_EQ(root->left->rel_idx, 0);
  size_t right_leaves = 0;
  EXPECT_EQ(CollectLeaves(root->right, &right_leaves), r1.Union(r2));

  // Contradictory conflict rules fail closed (nullptr).
  LargeJoinGraph bad;
  bad.num_relations = 3;
  bad.base_rows = {10.0, 10.0, 10.0};
  bad.edges = {
      {.left = 0,
       .right = 1,
       .kind = JoinKind::kLeftOuter,
       .rules = {{.trigger = r0, .required = r2}}},
      {.left = 1,
       .right = 2,
       .kind = JoinKind::kLeftOuter,
       .rules = {{.trigger = r2, .required = r0}}},
  };
  EXPECT_EQ(SolveLargeJoinGraph(bad), nullptr);

  // 3-way cyclic inner hyperedge ({0, 2} -> {1}) combined with binary edges
  // succeeds even when (0, 1) merges first.
  LargeJoinGraph cyclic_he;
  cyclic_he.num_relations = 3;
  cyclic_he.base_rows = {10.0, 10.0, 1000.0};
  cyclic_he.edges = {
      {.left = 0, .right = 1, .selectivity = 0.01},
      {.left = 1, .right = 2, .selectivity = 0.5},
      {.selectivity = 0.1, .left_rels = r0.Union(r2), .right_rels = r1},
  };
  const auto he_root = SolveLargeJoinGraph(cyclic_he);
  ASSERT_NE(he_root, nullptr);
  size_t he_leaves = 0;
  EXPECT_EQ(CollectLeaves(he_root, &he_leaves), r0.Union(r1).Union(r2));
  EXPECT_EQ(he_leaves, 3U);
}

TEST(IkkbzLinDpTest, SolvesHundredRelationTopologies) {
  auto verify_complete = [](const std::shared_ptr<LinDpNode>& root, size_t n,
                            size_t expected_cross) {
    ASSERT_NE(root, nullptr);
    size_t leaves = 0;
    const RelBitSet seen = CollectLeaves(root, &leaves);
    EXPECT_EQ(leaves, n);
    EXPECT_EQ(seen.PopCount(), n);
    EXPECT_EQ(root->cross_count, expected_cross);
    EXPECT_TRUE(std::isfinite(root->cost));
    EXPECT_TRUE(std::isfinite(root->log_cost));
  };

  // Chain (N = 100)
  {
    LargeJoinGraph g;
    g.num_relations = 100;
    g.base_rows.assign(100, 100.0);
    for (size_t i = 0; i + 1 < 100; ++i) {
      g.edges.push_back({.left = i, .right = i + 1, .selectivity = 0.02});
    }
    verify_complete(SolveLargeJoinGraph(g), 100, 0);
  }
  // Star (N = 100)
  {
    LargeJoinGraph g;
    g.num_relations = 100;
    g.base_rows.assign(100, 50.0);
    g.base_rows[0] = 100000.0;
    for (size_t i = 1; i < 100; ++i) {
      g.edges.push_back({.left = 0, .right = i, .selectivity = 0.01});
    }
    verify_complete(SolveLargeJoinGraph(g), 100, 0);
  }
  // Snowflake (N = 100): 1 fact + 9 dims + 10 sub-dims each
  {
    LargeJoinGraph g;
    g.num_relations = 100;
    g.base_rows.assign(100, 100.0);
    g.base_rows[0] = 1e6;
    for (size_t d = 1; d <= 9; ++d) {
      g.edges.push_back({.left = 0, .right = d, .selectivity = 0.01});
      for (size_t s = 0; s < 10; ++s) {
        const size_t sub = 10 + (d - 1) * 10 + s;
        g.edges.push_back({.left = d, .right = sub, .selectivity = 0.01});
      }
    }
    verify_complete(SolveLargeJoinGraph(g), 100, 0);
  }
  // Disconnected (N = 100): 5 chains of 20
  {
    LargeJoinGraph g;
    g.num_relations = 100;
    g.base_rows.assign(100, 100.0);
    for (size_t c = 0; c < 5; ++c) {
      for (size_t i = 0; i + 1 < 20; ++i) {
        g.edges.push_back(
            {.left = c * 20 + i, .right = c * 20 + i + 1, .selectivity = 0.02});
      }
    }
    verify_complete(SolveLargeJoinGraph(g), 100, 4);
  }
  // Clique (N = 100) with shared EC 0
  {
    LargeJoinGraph g;
    g.num_relations = 100;
    g.base_rows.assign(100, 1000.0);
    for (size_t i = 0; i < 100; ++i) {
      for (size_t j = i + 1; j < 100; ++j) {
        g.edges.push_back(
            {.left = i, .right = j, .selectivity = 0.001, .equiv_class = 0});
      }
    }
    verify_complete(SolveLargeJoinGraph(g), 100, 0);
  }
  // Non-inner (N = 100) left-outer chain via CD-C GOO
  {
    LargeJoinGraph g;
    g.num_relations = 100;
    g.base_rows.assign(100, 100.0);
    for (size_t i = 0; i + 1 < 100; ++i) {
      g.edges.push_back({.left = i,
                         .right = i + 1,
                         .selectivity = 0.02,
                         .kind = JoinKind::kLeftOuter});
    }
    verify_complete(SolveLargeJoinGraph(g), 100, 0);
  }
}

TEST(IkkbzLinDpTest,
     PrefixSumCancellationCapDeadlineCompositeKeysAndAntiJoinCe) {
  // 1. Extreme selectivity mix (1e-300 alongside 1.0) never yields sel > 1.0.
  {
    LargeJoinGraph g;
    g.num_relations = 4;
    g.base_rows = {100.0, 100.0, 100.0, 100.0};
    g.edges = {
        {.left = 0, .right = 1, .selectivity = 1e-300},
        {.left = 1, .right = 2, .selectivity = 1.0},
        {.left = 2, .right = 3, .selectivity = 1.0},
    };
    const auto root = SolveLinDp(g, {0, 1, 2, 3});
    ASSERT_NE(root, nullptr);
    EXPECT_LE(root->log_rows, std::log(1e4) + 1e-9);
  }

  // 2. SolveLinDp enforces kMaxLinDpRelations; SolveLargeJoinGraph still
  // succeeds cleanly above kMaxLinDpRelations.
  {
    constexpr size_t kN = kMaxLinDpRelations + 10;
    LargeJoinGraph g;
    g.num_relations = kN;
    g.base_rows.assign(kN, 50.0);
    std::vector<size_t> ord(kN);
    for (size_t i = 0; i < kN; ++i) {
      ord[i] = i;
      if (i + 1 < kN) {
        g.edges.push_back({.left = i, .right = i + 1, .selectivity = 0.02});
      }
    }
    EXPECT_EQ(SolveLinDp(g, ord), nullptr);
    const auto root = SolveLargeJoinGraph(g);
    ASSERT_NE(root, nullptr);
    size_t leaves = 0;
    EXPECT_EQ(CollectLeaves(root, &leaves).PopCount(), kN);
    EXPECT_EQ(root->cross_count, 0U);
  }

  // 3. Deadline stops SolveLinDp and falls back cleanly in SolveLargeJoinGraph.
  {
    constexpr size_t kN = 40;
    LargeJoinGraph g;
    g.num_relations = kN;
    g.base_rows.assign(kN, 100.0);
    std::vector<size_t> ord(kN);
    for (size_t i = 0; i < kN; ++i) {
      ord[i] = i;
      if (i + 1 < kN) {
        g.edges.push_back({.left = i, .right = i + 1, .selectivity = 0.05});
      }
    }
    bool expired = false;
    EXPECT_EQ(SolveLinDp(g, ord, [] { return true; }, &expired), nullptr);
    EXPECT_TRUE(expired);

    bool lg_expired = false;
    const auto fb = SolveLargeJoinGraph(g, [] { return true; }, &lg_expired);
    ASSERT_NE(fb, nullptr);
    EXPECT_TRUE(lg_expired);
    size_t leaves = 0;
    EXPECT_EQ(CollectLeaves(fb, &leaves).PopCount(), kN);
    EXPECT_EQ(fb->cross_count, 0U);
  }

  // 4. Composite-key parallel edges combine in IKKBZ MST (0.1 * 0.1 = 0.01
  // beats single edge 0.05), so with root 4 (cheapest anchor) node 1 joins
  // before nodes 2 and 3.
  {
    LargeJoinGraph g;
    g.num_relations = 5;
    g.base_rows = {100.0, 100.0, 100.0, 100.0, 10.0};
    g.edges = {
        {.left = 0, .right = 1, .selectivity = 0.1, .equiv_class = 0},
        {.left = 0, .right = 1, .selectivity = 0.1, .equiv_class = 1},
        {.left = 0, .right = 2, .selectivity = 0.05, .equiv_class = 2},
        {.left = 0, .right = 3, .selectivity = 0.05, .equiv_class = 3},
        {.left = 0, .right = 4, .selectivity = 0.001, .equiv_class = 4},
    };
    const auto bin = detail::CollectBinaryEdges(g);
    const auto ec = detail::BuildEcIndex(5, bin);
    std::vector<double> lr(5);
    for (size_t i = 0; i < 5; ++i) lr[i] = std::log(g.base_rows[i]);
    const auto ord = detail::IkkbzLinearizeComponent(5, lr, bin, ec);
    ASSERT_EQ(ord.size(), 5U);
    EXPECT_EQ(ord[2], 1U);
  }

  // 5. Anti-join with |R| * sel >= 1 does not collapse to 1 row.
  {
    const double log_l = std::log(1e6);
    const double log_r = std::log(1000.0);
    const double log_sel = std::log(1e-3);  // |R| * sel == 1.0
    const double out_eq1 =
        detail::EstimateJoinLogRows(log_l, log_r, log_sel, JoinKind::kAnti);
    EXPECT_NEAR(std::exp(out_eq1), 1e6 * std::exp(-1.0), 1.0);

    const double out_heavy = detail::EstimateJoinLogRows(
        log_l, std::log(1e5), log_sel, JoinKind::kAnti);
    EXPECT_NEAR(std::exp(out_heavy), 1e6 * 0.01, 1.0);
  }

  // 6. SolveCdcGoo refuses to merge kInner and non-inner edges on one cut.
  {
    LargeJoinGraph g;
    g.num_relations = 2;
    g.base_rows = {100.0, 100.0};
    g.edges = {
        {.left = 0, .right = 1, .selectivity = 0.1, .kind = JoinKind::kInner},
        {.left = 0,
         .right = 1,
         .selectivity = 0.1,
         .kind = JoinKind::kLeftOuter},
    };
    EXPECT_EQ(SolveCdcGoo(g), nullptr);
  }
}

}  // namespace
}  // namespace tinylamb::join_order
