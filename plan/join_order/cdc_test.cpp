/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/join_order/cdc.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "plan/ir/column_id.hpp"

namespace tinylamb::join_order {
namespace {

using plan_ir::RelBitSet;

RelBitSet Bits(std::initializer_list<size_t> idxs) {
  RelBitSet bs;
  for (size_t i : idxs) {
    bs.Set(i);
  }
  return bs;
}

std::shared_ptr<CdcNode> Leaf(int idx) {
  auto n = std::make_shared<CdcNode>();
  n->rel_idx = idx;
  return n;
}

std::shared_ptr<CdcNode> Join(JoinKind kind, size_t pred_id, RelBitSet ses,
                              std::shared_ptr<CdcNode> left,
                              std::shared_ptr<CdcNode> right) {
  auto n = std::make_shared<CdcNode>();
  n->kind = kind;
  n->pred_id = pred_id;
  n->ses = std::move(ses);
  n->left = std::move(left);
  n->right = std::move(right);
  return n;
}

const CdcEdge* FindEdge(const std::vector<CdcEdge>& edges, size_t pred_id) {
  for (const CdcEdge& e : edges) {
    if (e.pred_id == pred_id) {
      return &e;
    }
  }
  return nullptr;
}

// 3-valued predicate over a tiny 4-relation tuple with nullable int keys.
// A relation's columns are represented by a single optional<int>.
using BagRow = std::array<std::optional<int>, 4>;
using Bag = std::vector<BagRow>;

enum class Tri : uint8_t { kFalse = 0, kTrue = 1, kUnknown = 2 };

using PredEval = std::function<Tri(const BagRow&)>;

Bag MergeRows(const Bag& lhs, const Bag& rhs, const RelBitSet& lhs_rels,
              const RelBitSet& rhs_rels, JoinKind kind, const PredEval& pred,
              const RelBitSet& visible_cols) {
  Bag out;
  std::vector<bool> rhs_matched(rhs.size(), false);
  for (const BagRow& lr : lhs) {
    bool any_match = false;
    bool any_unknown = false;
    for (size_t j = 0; j < rhs.size(); ++j) {
      BagRow combined = lr;
      rhs_rels.ForEachBit([&](size_t b) { combined[b] = rhs[j][b]; });
      const Tri t = pred(combined);
      if (t == Tri::kTrue) {
        any_match = true;
        rhs_matched[j] = true;
        if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter ||
            kind == JoinKind::kFullOuter || kind == JoinKind::kRightOuter) {
          out.push_back(combined);
        }
      } else if (t == Tri::kUnknown) {
        any_unknown = true;
      }
    }
    if (kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter) {
      if (!any_match) {
        BagRow padded = lr;
        rhs_rels.ForEachBit([&](size_t b) { padded[b] = std::nullopt; });
        out.push_back(padded);
      }
    } else if (kind == JoinKind::kSemi) {
      if (any_match) {
        out.push_back(lr);
      }
    } else if (kind == JoinKind::kAnti) {
      if (!any_match) {
        out.push_back(lr);
      }
    } else if (kind == JoinKind::kNullAwareAnti) {
      if (!any_match && !any_unknown) {
        out.push_back(lr);
      }
    }
  }
  if (kind == JoinKind::kFullOuter || kind == JoinKind::kRightOuter) {
    for (size_t j = 0; j < rhs.size(); ++j) {
      if (!rhs_matched[j]) {
        BagRow padded = rhs[j];
        lhs_rels.ForEachBit([&](size_t b) { padded[b] = std::nullopt; });
        out.push_back(padded);
      }
    }
  }
  for (BagRow& r : out) {
    for (size_t b = 0; b < 4; ++b) {
      if (!visible_cols.Test(b)) {
        r[b] = std::nullopt;
      }
    }
  }
  std::sort(out.begin(), out.end());
  return out;
}

RelBitSet VisibleOf(const CdcNode& node) {
  if (node.rel_idx >= 0) {
    return RelBitSet::Single(static_cast<size_t>(node.rel_idx));
  }
  const RelBitSet lv = VisibleOf(*node.left);
  const RelBitSet rv = VisibleOf(*node.right);
  if (node.kind == JoinKind::kSemi || node.kind == JoinKind::kAnti ||
      node.kind == JoinKind::kNullAwareAnti) {
    return lv;
  }
  return lv.Union(rv);
}

Bag EvalTree(const CdcNode& node, const std::vector<Bag>& base,
             const std::vector<PredEval>& preds, const RelBitSet& visible) {
  if (node.rel_idx >= 0) {
    Bag b = base[static_cast<size_t>(node.rel_idx)];
    for (BagRow& r : b) {
      for (size_t i = 0; i < 4; ++i) {
        if (!visible.Test(i)) r[i] = std::nullopt;
      }
    }
    std::sort(b.begin(), b.end());
    return b;
  }
  RelBitSet lrels;
  RelBitSet rrels;
  std::function<void(const CdcNode&, RelBitSet*)> collect =
      [&](const CdcNode& n, RelBitSet* out) {
        if (n.rel_idx >= 0) {
          out->Set(static_cast<size_t>(n.rel_idx));
          return;
        }
        collect(*n.left, out);
        collect(*n.right, out);
      };
  collect(*node.left, &lrels);
  collect(*node.right, &rrels);
  const Bag lb = EvalTree(*node.left, base, preds, lrels);
  const Bag rb = EvalTree(*node.right, base, preds, rrels);
  return MergeRows(lb, rb, lrels, rrels, node.kind, preds[node.pred_id],
                   visible);
}

bool EdgeAllows(const CdcEdge& e, const RelBitSet& s1, const RelBitSet& s2) {
  const bool fwd = e.left.IsSubsetOf(s1) && e.right.IsSubsetOf(s2);
  const bool comm =
      e.kind == JoinKind::kInner || e.kind == JoinKind::kFullOuter;
  const bool bwd = comm && e.left.IsSubsetOf(s2) && e.right.IsSubsetOf(s1);
  if (!fwd && !bwd) {
    return false;
  }
  return ConflictRulesSatisfied(s1.Union(s2), e.rules);
}

TEST(CdcTest, IdentityTruthTablesMatchRelationalAlgebra) {
  EXPECT_TRUE(CanAssociate(JoinKind::kInner, JoinKind::kInner, false, false));
  EXPECT_TRUE(
      CanAssociate(JoinKind::kInner, JoinKind::kLeftOuter, false, false));
  EXPECT_FALSE(
      CanAssociate(JoinKind::kInner, JoinKind::kFullOuter, true, true));
  EXPECT_TRUE(CanAssociate(JoinKind::kInner, JoinKind::kSemi, false, false));
  EXPECT_TRUE(CanAssociate(JoinKind::kInner, JoinKind::kAnti, false, false));
  EXPECT_TRUE(
      CanAssociate(JoinKind::kInner, JoinKind::kNullAwareAnti, false, false));
  EXPECT_TRUE(CanAssociate(JoinKind::kInner, JoinKind::kMark, false, false));
  EXPECT_FALSE(CanAssociate(JoinKind::kInner, JoinKind::kSingle, true, true));

  EXPECT_FALSE(
      CanAssociate(JoinKind::kLeftOuter, JoinKind::kInner, true, true));
  EXPECT_FALSE(
      CanAssociate(JoinKind::kLeftOuter, JoinKind::kLeftOuter, true, false));
  EXPECT_TRUE(
      CanAssociate(JoinKind::kLeftOuter, JoinKind::kLeftOuter, false, true));
  EXPECT_FALSE(
      CanAssociate(JoinKind::kLeftOuter, JoinKind::kFullOuter, true, true));
  EXPECT_FALSE(CanAssociate(JoinKind::kLeftOuter, JoinKind::kSemi, true, true));
  EXPECT_FALSE(CanAssociate(JoinKind::kLeftOuter, JoinKind::kAnti, true, true));

  EXPECT_FALSE(
      CanAssociate(JoinKind::kFullOuter, JoinKind::kInner, true, true));
  EXPECT_FALSE(
      CanAssociate(JoinKind::kFullOuter, JoinKind::kLeftOuter, true, false));
  EXPECT_TRUE(
      CanAssociate(JoinKind::kFullOuter, JoinKind::kLeftOuter, false, true));
  EXPECT_FALSE(
      CanAssociate(JoinKind::kFullOuter, JoinKind::kFullOuter, true, false));
  EXPECT_FALSE(
      CanAssociate(JoinKind::kFullOuter, JoinKind::kFullOuter, false, true));
  EXPECT_TRUE(
      CanAssociate(JoinKind::kFullOuter, JoinKind::kFullOuter, true, true));

  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kLeftOuter, JoinKind::kInner, false, false));
  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kLeftOuter, JoinKind::kLeftOuter, false, false));
  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kLeftOuter, JoinKind::kSemi, false, false));
  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kLeftOuter, JoinKind::kAnti, false, false));
  EXPECT_FALSE(
      CanLeftAsscom(JoinKind::kLeftOuter, JoinKind::kFullOuter, false, true));
  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kLeftOuter, JoinKind::kFullOuter, true, false));
  EXPECT_FALSE(
      CanLeftAsscom(JoinKind::kFullOuter, JoinKind::kLeftOuter, true, false));
  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kFullOuter, JoinKind::kLeftOuter, false, true));
  EXPECT_FALSE(
      CanLeftAsscom(JoinKind::kFullOuter, JoinKind::kInner, true, true));
  EXPECT_FALSE(
      CanLeftAsscom(JoinKind::kFullOuter, JoinKind::kSemi, true, true));
  EXPECT_FALSE(
      CanLeftAsscom(JoinKind::kFullOuter, JoinKind::kAnti, true, true));
  EXPECT_FALSE(
      CanLeftAsscom(JoinKind::kFullOuter, JoinKind::kFullOuter, true, false));
  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kFullOuter, JoinKind::kFullOuter, true, true));
  EXPECT_FALSE(CanLeftAsscom(JoinKind::kSingle, JoinKind::kInner, true, true));
  EXPECT_FALSE(CanLeftAsscom(JoinKind::kInner, JoinKind::kSingle, true, true));
  EXPECT_FALSE(
      CanLeftAsscom(JoinKind::kRightOuter, JoinKind::kInner, true, true));

  EXPECT_TRUE(CanRightAsscom(JoinKind::kInner, JoinKind::kInner, false, false));
  EXPECT_FALSE(
      CanRightAsscom(JoinKind::kLeftOuter, JoinKind::kInner, true, true));
  EXPECT_FALSE(
      CanRightAsscom(JoinKind::kLeftOuter, JoinKind::kLeftOuter, true, true));
  EXPECT_FALSE(
      CanRightAsscom(JoinKind::kFullOuter, JoinKind::kLeftOuter, true, true));
  EXPECT_FALSE(
      CanRightAsscom(JoinKind::kFullOuter, JoinKind::kFullOuter, true, false));
  EXPECT_TRUE(
      CanRightAsscom(JoinKind::kFullOuter, JoinKind::kFullOuter, true, true));
}

TEST(CdcTest, EdgeLocalRulesBlockInvalidIntermediateSubsetsNonTautologically) {
  // ((R0 LEFT JOIN R1 ON R0=R1) INNER JOIN R2 ON R1=R2) LEFT JOIN R3 ON R2=R3
  // Predicate 2 (R2=R3) does not reject NULLs on R1, so it carries edge-local
  // rule {R1} -> {R0} (not absorbed into TES {R2, R3}).
  auto t =
      Join(JoinKind::kLeftOuter, 2, Bits({2, 3}),
           Join(JoinKind::kInner, 1, Bits({1, 2}),
                Join(JoinKind::kLeftOuter, 0, Bits({0, 1}), Leaf(0), Leaf(1)),
                Leaf(2)),
           Leaf(3));
  auto rejects = [](size_t pred_id, const RelBitSet& nulled) {
    if (pred_id == 0) return nulled.Test(0) || nulled.Test(1);
    if (pred_id == 1) return nulled.Test(1) || nulled.Test(2);
    return nulled.Test(2) || nulled.Test(3);
  };

  const auto edges = GenerateCdc(*t, rejects);

  ASSERT_TRUE(edges.has_value());
  ASSERT_EQ(edges->size(), 3U);

  const CdcEdge* e1 = FindEdge(*edges, 1);
  ASSERT_NE(e1, nullptr);
  EXPECT_EQ(e1->left, Bits({0, 1}));
  EXPECT_EQ(e1->right, Bits({2}));
  EXPECT_FALSE(EdgeAllows(*e1, Bits({1}), Bits({2})));
  EXPECT_TRUE(EdgeAllows(*e1, Bits({0, 1}), Bits({2})));

  const CdcEdge* e2 = FindEdge(*edges, 2);
  ASSERT_NE(e2, nullptr);
  EXPECT_EQ(e2->tes, Bits({2, 3}));
  ASSERT_FALSE(e2->rules.empty());
  EXPECT_TRUE(EdgeAllows(*e2, Bits({2}), Bits({3})));
  EXPECT_FALSE(EdgeAllows(*e2, Bits({1, 2}), Bits({3})));
  EXPECT_TRUE(EdgeAllows(*e2, Bits({0, 1, 2}), Bits({3})));
}

TEST(CdcTest, RightOuterCanonicalizesAndNullRejectionControlsReordering) {
  // R0 RIGHT OUTER JOIN (R1 INNER JOIN R2 ON R1=R2) ON R0=R1
  // canonicalizes to (R1 INNER JOIN R2) LEFT OUTER JOIN R0.
  auto right_tree =
      Join(JoinKind::kRightOuter, 1, Bits({0, 1}), Leaf(0),
           Join(JoinKind::kInner, 0, Bits({1, 2}), Leaf(1), Leaf(2)));

  const auto right_edges = GenerateCdc(*right_tree);

  ASSERT_TRUE(right_edges.has_value());
  const CdcEdge* re = FindEdge(*right_edges, 1);
  ASSERT_NE(re, nullptr);
  EXPECT_EQ(re->kind, JoinKind::kLeftOuter);
  EXPECT_EQ(re->left, Bits({1}));
  EXPECT_EQ(re->right, Bits({0}));
  EXPECT_TRUE(EdgeAllows(*re, Bits({1}), Bits({0})));
  EXPECT_FALSE(EdgeAllows(*re, Bits({0}), Bits({1})));

  // R0 LEFT JOIN (R1 LEFT JOIN R2 ON p1) ON p0:
  // Reordering to (R0 LEFT JOIN R1) LEFT JOIN R2 is allowed iff p1 rejects
  // NULLs on R1.
  auto nested_lo =
      Join(JoinKind::kLeftOuter, 0, Bits({0, 1}), Leaf(0),
           Join(JoinKind::kLeftOuter, 1, Bits({1, 2}), Leaf(1), Leaf(2)));
  auto rejects_all = [](size_t, const RelBitSet&) { return true; };

  const auto strong = GenerateCdc(*nested_lo, rejects_all);
  const auto weak = GenerateCdc(*nested_lo);

  ASSERT_TRUE(strong.has_value());
  ASSERT_TRUE(weak.has_value());
  EXPECT_TRUE(EdgeAllows(*FindEdge(*strong, 0), Bits({0}), Bits({1})));
  EXPECT_FALSE(EdgeAllows(*FindEdge(*weak, 0), Bits({0}), Bits({1})));
  EXPECT_TRUE(EdgeAllows(*FindEdge(*weak, 0), Bits({0}), Bits({1, 2})));
}

TEST(CdcTest, MalformedTreesFailClosed) {
  auto dup_leaf = Join(JoinKind::kInner, 0, Bits({0}), Leaf(0), Leaf(0));
  auto bad_ses = Join(JoinKind::kInner, 0, Bits({0, 5}), Leaf(0), Leaf(1));
  auto null_child = std::make_shared<CdcNode>();
  null_child->left = Leaf(0);
  auto leaf_with_child = Leaf(0);
  leaf_with_child->left = Leaf(1);

  EXPECT_FALSE(GenerateCdc(*dup_leaf).has_value());
  EXPECT_FALSE(GenerateCdc(*bad_ses).has_value());
  EXPECT_FALSE(GenerateCdc(*null_child).has_value());
  EXPECT_FALSE(GenerateCdc(*leaf_with_child).has_value());
}

TEST(CdcTest, DegeneratePredicateAnchorsBothSides) {
  auto cross =
      Join(JoinKind::kLeftOuter, 1, RelBitSet{},
           Join(JoinKind::kInner, 0, Bits({0, 1}), Leaf(0), Leaf(1)), Leaf(2));

  const auto edges = GenerateCdc(*cross);

  ASSERT_TRUE(edges.has_value());
  const CdcEdge* e1 = FindEdge(*edges, 1);
  ASSERT_NE(e1, nullptr);
  EXPECT_EQ(e1->left, Bits({0, 1}));
  EXPECT_EQ(e1->right, Bits({2}));
  EXPECT_FALSE(EdgeAllows(*e1, Bits({0}), Bits({2})));
  EXPECT_TRUE(EdgeAllows(*e1, Bits({0, 1}), Bits({2})));
}

TEST(CdcTest, ExhaustiveThreeTableBagEquivalence) {
  auto make_bag = [](size_t col, std::initializer_list<std::optional<int>> vs) {
    Bag b;
    for (const auto& v : vs) {
      BagRow r{};
      r[col] = v;
      b.push_back(r);
    }
    return b;
  };
  const std::vector<Bag> base = {
      make_bag(0, {1, 2, std::nullopt, 1}),
      make_bag(1, {1, 3, std::nullopt}),
      make_bag(2, {1, 2, 3, std::nullopt}),
  };
  auto eq_pred = [](size_t a, size_t b) -> PredEval {
    return [a, b](const BagRow& r) {
      if (!r[a].has_value() || !r[b].has_value()) return Tri::kUnknown;
      return *r[a] == *r[b] ? Tri::kTrue : Tri::kFalse;
    };
  };
  auto is_null_or_eq = [](size_t a, size_t b) -> PredEval {
    return [a, b](const BagRow& r) {
      if (!r[a].has_value()) return Tri::kTrue;
      if (!r[b].has_value()) return Tri::kUnknown;
      return *r[a] == *r[b] ? Tri::kTrue : Tri::kFalse;
    };
  };

  const std::vector<JoinKind> kinds = {
      JoinKind::kInner,         JoinKind::kLeftOuter, JoinKind::kRightOuter,
      JoinKind::kFullOuter,     JoinKind::kSemi,      JoinKind::kAnti,
      JoinKind::kNullAwareAnti,
  };
  for (JoinKind k0 : kinds) {
    for (JoinKind k1 : kinds) {
      for (int shape = 0; shape < 4; ++shape) {
        for (int pmode = 0; pmode < 2; ++pmode) {
          // shape 0: (R0 k0 R1) k1 R2 on (R0,R1) and (R1,R2) (assoc)
          // shape 1: R0 k1 (R1 k0 R2) on (R1,R2) and (R0,R1) (assoc)
          // shape 2: (R0 k0 R1) k1 R2 on (R0,R1) and (R0,R2) (l-asscom)
          // shape 3: R0 k1 (R1 k0 R2) on (R1,R2) and (R0,R2) (r-asscom)
          const bool k0_hides_right = k0 == JoinKind::kSemi ||
                                      k0 == JoinKind::kAnti ||
                                      k0 == JoinKind::kNullAwareAnti;
          if ((shape == 0 || shape == 3) && k0_hides_right) {
            continue;
          }
          const bool left_deep = (shape == 0 || shape == 2);
          const size_t p0_a = left_deep ? 0 : 1;
          const size_t p0_b = left_deep ? 1 : 2;
          const size_t p1_a = (shape == 0) ? 1 : 0;
          const size_t p1_b = (shape == 1) ? 1 : 2;
          const std::vector<PredEval> preds = {
              pmode == 0 ? eq_pred(p0_a, p0_b) : is_null_or_eq(p0_a, p0_b),
              pmode == 0 ? eq_pred(p1_a, p1_b) : is_null_or_eq(p1_a, p1_b),
          };
          auto rejects = [&](size_t pid, const RelBitSet& nulled) {
            const size_t a = pid == 0 ? p0_a : p1_a;
            const size_t b = pid == 0 ? p0_b : p1_b;
            if (pmode == 0) {
              return nulled.Test(a) || nulled.Test(b);
            }
            return !nulled.Test(a) && nulled.Test(b);
          };
          std::shared_ptr<CdcNode> root =
              left_deep
                  ? Join(k1, 1, Bits({p1_a, p1_b}),
                         Join(k0, 0, Bits({p0_a, p0_b}), Leaf(0), Leaf(1)),
                         Leaf(2))
                  : Join(k1, 1, Bits({p1_a, p1_b}), Leaf(0),
                         Join(k0, 0, Bits({p0_a, p0_b}), Leaf(1), Leaf(2)));
          const RelBitSet visible = VisibleOf(*root);
          const Bag expected = EvalTree(*root, base, preds, visible);

          const auto edges_opt = GenerateCdc(*root, rejects);
          ASSERT_TRUE(edges_opt.has_value());
          const auto& edges = *edges_opt;

          // Enumerate all 2-step join orders over {0, 1, 2} accepted by CD-C.
          std::vector<std::array<size_t, 3>> perms = {
              {0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0},
          };
          size_t accepted = 0;
          for (const auto& p : perms) {
            const RelBitSet sa = RelBitSet::Single(p[0]);
            const RelBitSet sb = RelBitSet::Single(p[1]);
            const RelBitSet sab = sa.Union(sb);
            const RelBitSet sc = RelBitSet::Single(p[2]);
            for (size_t first_e = 0; first_e < 2; ++first_e) {
              const size_t second_e = 1 - first_e;
              if (!EdgeAllows(edges[first_e], sa, sb)) continue;
              const Bag mid =
                  MergeRows(base[p[0]], base[p[1]], sa, sb, edges[first_e].kind,
                            preds[edges[first_e].pred_id], sab);
              if (EdgeAllows(edges[second_e], sab, sc)) {
                ++accepted;
                const Bag got =
                    MergeRows(mid, base[p[2]], sab, sc, edges[second_e].kind,
                              preds[edges[second_e].pred_id], visible);
                EXPECT_EQ(got, expected)
                    << "k0=" << static_cast<int>(k0)
                    << " k1=" << static_cast<int>(k1) << " shape=" << shape
                    << " pmode=" << pmode;
              }
              if (EdgeAllows(edges[second_e], sc, sab)) {
                ++accepted;
                const Bag got =
                    MergeRows(base[p[2]], mid, sc, sab, edges[second_e].kind,
                              preds[edges[second_e].pred_id], visible);
                EXPECT_EQ(got, expected)
                    << "k0=" << static_cast<int>(k0)
                    << " k1=" << static_cast<int>(k1) << " shape=" << shape
                    << " pmode=" << pmode;
              }
            }
          }
          EXPECT_GT(accepted, 0U)
              << "k0=" << static_cast<int>(k0) << " k1=" << static_cast<int>(k1)
              << " shape=" << shape << " pmode=" << pmode;
        }
      }
    }
  }
}

}  // namespace
}  // namespace tinylamb::join_order
