/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/join_order/cdc.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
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
  EXPECT_FALSE(CanLeftAsscom(JoinKind::kSingle, JoinKind::kSemi, true, true));
  EXPECT_FALSE(CanLeftAsscom(JoinKind::kSemi, JoinKind::kSingle, true, true));
  EXPECT_FALSE(CanLeftAsscom(JoinKind::kSingle, JoinKind::kAnti, true, true));
  EXPECT_FALSE(
      CanLeftAsscom(JoinKind::kSingle, JoinKind::kNullAwareAnti, true, true));
  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kSingle, JoinKind::kLeftOuter, false, false));
  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kLeftOuter, JoinKind::kSingle, false, false));
  EXPECT_TRUE(CanLeftAsscom(JoinKind::kSingle, JoinKind::kMark, false, false));
  EXPECT_TRUE(CanLeftAsscom(JoinKind::kMark, JoinKind::kSingle, false, false));
  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kSingle, JoinKind::kSingle, false, false));
  EXPECT_FALSE(
      CanLeftAsscom(JoinKind::kSingle, JoinKind::kFullOuter, false, true));
  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kSingle, JoinKind::kFullOuter, true, false));
  EXPECT_FALSE(
      CanLeftAsscom(JoinKind::kFullOuter, JoinKind::kSingle, true, false));
  EXPECT_TRUE(
      CanLeftAsscom(JoinKind::kFullOuter, JoinKind::kSingle, false, true));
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
  auto left_strict_or_null = [](size_t a, size_t b) -> PredEval {
    return [a, b](const BagRow& r) {
      if (!r[a].has_value()) return Tri::kFalse;
      if (!r[b].has_value()) return Tri::kTrue;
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
        for (int pmode = 0; pmode < 3; ++pmode) {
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
          const auto mk_pred = [&](size_t a, size_t b) {
            if (pmode == 0) return eq_pred(a, b);
            if (pmode == 1) return is_null_or_eq(a, b);
            return left_strict_or_null(a, b);
          };
          const std::vector<PredEval> preds = {
              mk_pred(p0_a, p0_b),
              mk_pred(p1_a, p1_b),
          };
          auto rejects = [&](size_t pid, const RelBitSet& nulled) {
            const size_t a = pid == 0 ? p0_a : p1_a;
            const size_t b = pid == 0 ? p0_b : p1_b;
            if (pmode == 0) {
              return nulled.Test(a) || nulled.Test(b);
            }
            if (pmode == 1) {
              // `a IS NULL OR a = b` returns TRUE when `a` is NULL even if `b`
              // is NULL, so it rejects NULLs on neither side.
              return false;
            }
            return nulled.Test(a);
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

TEST(CdcTest, TrueTesScopesRulesAndEnforcesUnsafeAndMarkGuards) {
  // ((R0 ⋈ R1) ⟕_{1=2} R2) ⋈_{2=3} R3: true CD-C emits {2} -> {0,1} ∩ {1,2} =
  // {1} (not {0,1}), so R0 may be joined last: R0 ⋈ ((R1 ⟕ R2) ⋈ R3).
  auto t = Join(
      JoinKind::kInner, 2, Bits({2, 3}),
      Join(JoinKind::kLeftOuter, 1, Bits({1, 2}),
           Join(JoinKind::kInner, 0, Bits({0, 1}), Leaf(0), Leaf(1)), Leaf(2)),
      Leaf(3));
  auto rejects_eq = [](size_t pid, const RelBitSet& nulled) {
    if (pid == 0) return nulled.Test(0) || nulled.Test(1);
    if (pid == 1) return nulled.Test(1) || nulled.Test(2);
    return false;
  };

  const auto edges = GenerateCdc(*t, rejects_eq);

  ASSERT_TRUE(edges.has_value());
  const CdcEdge* e2 = FindEdge(*edges, 2);
  ASSERT_NE(e2, nullptr);
  EXPECT_EQ(e2->tes, Bits({1, 2, 3}));
  EXPECT_EQ(e2->left, Bits({1, 2}));
  EXPECT_EQ(e2->right, Bits({3}));
  EXPECT_FALSE(EdgeAllows(*e2, Bits({2}), Bits({3})));
  EXPECT_TRUE(EdgeAllows(*e2, Bits({1, 2}), Bits({3})));

  // Transitive absorption: ((R0 ⟕ R1) ⟕ R2) ⋈ R3 (with 1=2 null-rejecting)
  // still pulls R0 into e2.tes via {2}->{1} then {1}->{0}.
  auto chain =
      Join(JoinKind::kInner, 2, Bits({2, 3}),
           Join(JoinKind::kLeftOuter, 1, Bits({1, 2}),
                Join(JoinKind::kLeftOuter, 0, Bits({0, 1}), Leaf(0), Leaf(1)),
                Leaf(2)),
           Leaf(3));
  const auto cedges = GenerateCdc(*chain, rejects_eq);
  ASSERT_TRUE(cedges.has_value());
  EXPECT_EQ(FindEdge(*cedges, 1)->tes, Bits({1, 2}));
  EXPECT_EQ(FindEdge(*cedges, 2)->tes, Bits({0, 1, 2, 3}));

  // unsafe_pred is a strict reordering barrier on both sides of the join.
  auto unsafe_top =
      Join(JoinKind::kInner, 1, Bits({1, 2}),
           Join(JoinKind::kInner, 0, Bits({0, 1}), Leaf(0), Leaf(1)), Leaf(2));
  unsafe_top->unsafe_pred = true;
  const auto uedges = GenerateCdc(*unsafe_top);
  ASSERT_TRUE(uedges.has_value());
  EXPECT_EQ(FindEdge(*uedges, 1)->tes, Bits({0, 1, 2}));
  EXPECT_FALSE(EdgeAllows(*FindEdge(*uedges, 1), Bits({1}), Bits({2})));

  auto unsafe_child = Join(JoinKind::kInner, 0, Bits({0, 1}), Leaf(0), Leaf(1));
  unsafe_child->unsafe_pred = true;
  auto above_unsafe =
      Join(JoinKind::kInner, 1, Bits({0, 2}), unsafe_child, Leaf(2));
  const auto aedges = GenerateCdc(*above_unsafe);
  ASSERT_TRUE(aedges.has_value());
  EXPECT_EQ(FindEdge(*aedges, 1)->tes, Bits({0, 1, 2}));
  EXPECT_FALSE(EdgeAllows(*FindEdge(*aedges, 1), Bits({0}), Bits({2})));

  // An unsafe predicate isolated in a subtree-wide residual no longer pins
  // inner-inner reordering (q72: `inv_qty < cs_qty * 20` under the date joins),
  // but still pins a non-inner ancestor.
  auto isolated_child =
      Join(JoinKind::kInner, 0, Bits({0, 1}), Leaf(0), Leaf(1));
  isolated_child->unsafe_pred = true;
  isolated_child->unsafe_isolated_in_residual = true;
  auto above_isolated =
      Join(JoinKind::kInner, 1, Bits({0, 2}), isolated_child, Leaf(2));
  auto outer_above_isolated =
      Join(JoinKind::kLeftOuter, 1, Bits({0, 2}), isolated_child, Leaf(2));
  auto isolated_top =
      Join(JoinKind::kInner, 1, Bits({1, 2}),
           Join(JoinKind::kInner, 0, Bits({0, 1}), Leaf(0), Leaf(1)), Leaf(2));
  isolated_top->unsafe_pred = true;
  isolated_top->unsafe_isolated_in_residual = true;

  const auto iedges = GenerateCdc(*above_isolated);
  const auto oedges = GenerateCdc(*outer_above_isolated);
  const auto tedges = GenerateCdc(*isolated_top);

  ASSERT_TRUE(iedges.has_value());
  EXPECT_EQ(FindEdge(*iedges, 1)->tes, Bits({0, 2}));
  EXPECT_TRUE(EdgeAllows(*FindEdge(*iedges, 1), Bits({0}), Bits({2})));
  ASSERT_TRUE(oedges.has_value());
  EXPECT_EQ(FindEdge(*oedges, 1)->tes, Bits({0, 1, 2}));
  ASSERT_TRUE(tedges.has_value());
  EXPECT_EQ(FindEdge(*tedges, 1)->tes, Bits({1, 2}));

  // required_pred_ids absorbs a descendant kMark producer's TES (and fails
  // closed when referencing a non-descendant pred_id).
  auto mark_node = Join(JoinKind::kMark, 0, Bits({0, 1}), Leaf(0), Leaf(1));
  auto mark_user = Join(JoinKind::kInner, 1, Bits({0, 2}), mark_node, Leaf(2));
  mark_user->required_pred_ids = {0};
  const auto medges = GenerateCdc(*mark_user);
  ASSERT_TRUE(medges.has_value());
  EXPECT_EQ(FindEdge(*medges, 1)->tes, Bits({0, 1, 2}));
  EXPECT_FALSE(EdgeAllows(*FindEdge(*medges, 1), Bits({0}), Bits({2})));

  auto bad_dep =
      Join(JoinKind::kInner, 1, Bits({0, 2}),
           Join(JoinKind::kMark, 0, Bits({0, 1}), Leaf(0), Leaf(1)), Leaf(2));
  bad_dep->required_pred_ids = {99};
  EXPECT_FALSE(GenerateCdc(*bad_dep).has_value());
}

// Tuple carrying 4 nullable relation keys + 3 nullable kMark columns (indexed
// by pred_id 0..2; -1=NULL, 0=false, 1=true).
struct MarkRow {
  std::array<int8_t, 4> rel{-1, -1, -1, -1};
  std::array<int8_t, 3> mark{-1, -1, -1};
  bool operator==(const MarkRow&) const noexcept = default;
  auto operator<=>(const MarkRow&) const noexcept = default;
};
using MarkBag = std::vector<MarkRow>;

bool HidesRight(JoinKind k) noexcept {
  return k == JoinKind::kSemi || k == JoinKind::kAnti ||
         k == JoinKind::kNullAwareAnti || k == JoinKind::kMark;
}

Tri EvalIntPred(int8_t a, int8_t b, int mode) noexcept {
  if (mode == 0) {
    if (a < 0 || b < 0) return Tri::kUnknown;
    return a == b ? Tri::kTrue : Tri::kFalse;
  }
  if (mode == 1) {
    // `a IS NULL OR a = b` (rejects NULL on neither side).
    if (a < 0) return Tri::kTrue;
    if (b < 0) return Tri::kUnknown;
    return a == b ? Tri::kTrue : Tri::kFalse;
  }
  // `a IS NOT NULL AND (b IS NULL OR a = b)` (rejects NULL on `a` only).
  if (a < 0) return Tri::kFalse;
  if (b < 0) return Tri::kTrue;
  return a == b ? Tri::kTrue : Tri::kFalse;
}

MarkBag MergeMarkBags(const MarkBag& lhs, const MarkBag& rhs, uint8_t r_rels,
                      uint8_t r_marks, JoinKind kind, size_t pid, size_t pa,
                      size_t pb, int pmode, bool mark_null_aware) {
  MarkBag out;
  std::vector<uint8_t> rhs_matched(rhs.size(), 0);
  for (const MarkRow& lr : lhs) {
    bool any_true = false;
    bool any_unk = false;
    for (size_t j = 0; j < rhs.size(); ++j) {
      MarkRow comb = lr;
      for (size_t b = 0; b < 4; ++b) {
        if ((r_rels >> b) & 1U) comb.rel[b] = rhs[j].rel[b];
      }
      for (size_t m = 0; m < 3; ++m) {
        if ((r_marks >> m) & 1U) comb.mark[m] = rhs[j].mark[m];
      }
      const Tri t = EvalIntPred(comb.rel[pa], comb.rel[pb], pmode);
      if (t == Tri::kTrue) {
        any_true = true;
        rhs_matched[j] = 1;
        if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter ||
            kind == JoinKind::kFullOuter) {
          out.push_back(comb);
        }
      } else if (t == Tri::kUnknown) {
        any_unk = true;
      }
    }
    if (kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter) {
      if (!any_true) {
        MarkRow pad = lr;
        for (size_t b = 0; b < 4; ++b) {
          if ((r_rels >> b) & 1U) pad.rel[b] = -1;
        }
        for (size_t m = 0; m < 3; ++m) {
          if ((r_marks >> m) & 1U) pad.mark[m] = -1;
        }
        out.push_back(pad);
      }
    } else if (kind == JoinKind::kSemi) {
      if (any_true) out.push_back(lr);
    } else if (kind == JoinKind::kAnti) {
      if (!any_true) out.push_back(lr);
    } else if (kind == JoinKind::kNullAwareAnti) {
      if (!any_true && !any_unk) out.push_back(lr);
    } else if (kind == JoinKind::kMark) {
      MarkRow mr = lr;
      mr.mark[pid] = any_true ? 1 : ((mark_null_aware && any_unk) ? -1 : 0);
      out.push_back(mr);
    }
  }
  if (kind == JoinKind::kFullOuter) {
    for (size_t j = 0; j < rhs.size(); ++j) {
      if (rhs_matched[j] == 0) {
        MarkRow pad;
        for (size_t b = 0; b < 4; ++b) {
          if ((r_rels >> b) & 1U) pad.rel[b] = rhs[j].rel[b];
        }
        for (size_t m = 0; m < 3; ++m) {
          if ((r_marks >> m) & 1U) pad.mark[m] = rhs[j].mark[m];
        }
        out.push_back(pad);
      }
    }
  }
  std::sort(out.begin(), out.end());
  return out;
}

TEST(CdcTest, ExhaustiveFourTableMixedJoinAndMarkBagEquivalence) {
  auto mk_bag = [](size_t col, std::initializer_list<int8_t> vs) {
    MarkBag b;
    for (int8_t v : vs) {
      MarkRow r;
      r.rel[col] = v;
      b.push_back(r);
    }
    std::sort(b.begin(), b.end());
    return b;
  };
  const std::vector<std::array<MarkBag, 4>> datasets = {
      {mk_bag(0, {1, 2, -1, 1}), mk_bag(1, {1, 3, -1}), mk_bag(2, {1, 2, -1}),
       mk_bag(3, {1, 3, -1})},
      {mk_bag(0, {1, -1}), mk_bag(1, {}), mk_bag(2, {1, -1}), mk_bag(3, {})},
  };
  const std::array<JoinKind, 7> kinds = {
      JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kFullOuter,
      JoinKind::kSemi,  JoinKind::kAnti,      JoinKind::kNullAwareAnti,
      JoinKind::kMark,
  };
  struct Topo {
    int shape;  // 0: left-deep ((0,1),2),3; 1: right-deep 0,(1,(2,3));
                // 2: bushy (0,1),(2,3)
    std::array<std::pair<size_t, size_t>, 3> p;
  };
  const std::array<Topo, 5> topos = {{
      {0, {{{0, 1}, {1, 2}, {2, 3}}}},  // left-deep chain (hits true-TES!)
      {0, {{{0, 1}, {0, 2}, {0, 3}}}},  // left-deep star (l-asscom)
      {0, {{{0, 1}, {0, 2}, {1, 3}}}},  // left-deep mixed
      {1, {{{2, 3}, {1, 2}, {0, 1}}}},  // right-deep chain
      {2, {{{0, 1}, {2, 3}, {1, 2}}}},  // bushy
  }};

  auto mask_to_bs = [](uint8_t m) {
    RelBitSet bs;
    for (size_t b = 0; b < 4; ++b) {
      if ((m >> b) & 1U) bs.Set(b);
    }
    return bs;
  };
  struct Vis {
    uint8_t rels{0};
    uint8_t marks{0};
  };
  auto join_vis = [](Vis lv, Vis rv, JoinKind k, size_t pid) -> Vis {
    if (k == JoinKind::kMark) {
      return Vis{lv.rels, static_cast<uint8_t>(lv.marks | (1U << pid))};
    }
    if (HidesRight(k)) {
      return lv;
    }
    return Vis{static_cast<uint8_t>(lv.rels | rv.rels),
               static_cast<uint8_t>(lv.marks | rv.marks)};
  };

  size_t total_cases = 0;
  size_t total_reordered_trees = 0;
  for (const Topo& topo : topos) {
    for (JoinKind k0 : kinds) {
      for (JoinKind k1 : kinds) {
        for (JoinKind k2 : kinds) {
          const std::array<JoinKind, 3> ks{k0, k1, k2};
          std::shared_ptr<CdcNode> root;
          if (topo.shape == 0) {
            auto n0 = Join(k0, 0, Bits({topo.p[0].first, topo.p[0].second}),
                           Leaf(0), Leaf(1));
            auto n1 = Join(k1, 1, Bits({topo.p[1].first, topo.p[1].second}), n0,
                           Leaf(2));
            root = Join(k2, 2, Bits({topo.p[2].first, topo.p[2].second}), n1,
                        Leaf(3));
          } else if (topo.shape == 1) {
            auto n0 = Join(k0, 0, Bits({topo.p[0].first, topo.p[0].second}),
                           Leaf(2), Leaf(3));
            auto n1 = Join(k1, 1, Bits({topo.p[1].first, topo.p[1].second}),
                           Leaf(1), n0);
            root = Join(k2, 2, Bits({topo.p[2].first, topo.p[2].second}),
                        Leaf(0), n1);
          } else {
            auto n0 = Join(k0, 0, Bits({topo.p[0].first, topo.p[0].second}),
                           Leaf(0), Leaf(1));
            auto n1 = Join(k1, 1, Bits({topo.p[1].first, topo.p[1].second}),
                           Leaf(2), Leaf(3));
            root =
                Join(k2, 2, Bits({topo.p[2].first, topo.p[2].second}), n0, n1);
          }
          // Skip syntactically invalid trees where a predicate reads a column
          // hidden by a descendant semi/anti/mark join.
          std::function<std::optional<Vis>(const CdcNode&)> check_vis =
              [&](const CdcNode& n) -> std::optional<Vis> {
            if (n.rel_idx >= 0) {
              return Vis{static_cast<uint8_t>(1U << n.rel_idx), 0};
            }
            const auto lv = check_vis(*n.left);
            const auto rv = check_vis(*n.right);
            if (!lv || !rv) return std::nullopt;
            const uint8_t avail = static_cast<uint8_t>(lv->rels | rv->rels);
            const auto [pa, pb] = topo.p[n.pred_id];
            if (((avail >> pa) & 1U) == 0 || ((avail >> pb) & 1U) == 0) {
              return std::nullopt;
            }
            return join_vis(*lv, *rv, n.kind, n.pred_id);
          };
          if (!check_vis(*root).has_value()) {
            continue;
          }
          for (int pmode = 0; pmode < 3; ++pmode) {
            auto rejects = [&](size_t pid, const RelBitSet& nulled) {
              const auto [pa, pb] = topo.p[pid];
              if (pmode == 0) return nulled.Test(pa) || nulled.Test(pb);
              if (pmode == 1) return false;
              return nulled.Test(pa);
            };
            const auto edges_opt = GenerateCdc(*root, rejects);
            ASSERT_TRUE(edges_opt.has_value());
            const auto& edges = *edges_opt;

            // Precompute all valid (s1, s2, edge_idx) cuts over subsets 1..15.
            struct Cut {
              uint8_t s1;
              uint8_t s2;
              size_t ei;
            };
            std::array<std::vector<Cut>, 16> cuts;
            for (uint8_t s = 1; s < 16; ++s) {
              if ((s & (s - 1U)) == 0) continue;
              for (uint8_t s1 = (s - 1U) & s; s1 != 0; s1 = (s1 - 1U) & s) {
                const uint8_t s2 = static_cast<uint8_t>(s ^ s1);
                const RelBitSet b1 = mask_to_bs(s1);
                const RelBitSet b2 = mask_to_bs(s2);
                size_t hit = edges.size();
                size_t hit_cnt = 0;
                for (size_t ei = 0; ei < edges.size(); ++ei) {
                  if (EdgeAllows(edges[ei], b1, b2)) {
                    hit = ei;
                    ++hit_cnt;
                  }
                }
                if (hit_cnt == 1) {
                  cuts[s].push_back(Cut{s1, s2, hit});
                }
              }
            }

            const bool has_mark = k0 == JoinKind::kMark ||
                                  k1 == JoinKind::kMark ||
                                  k2 == JoinKind::kMark;
            for (int na = 0; na < (has_mark ? 2 : 1); ++na) {
              const bool mark_na = (na == 1);
              for (size_t di = 0; di < datasets.size(); ++di) {
                const auto& base = datasets[di];
                std::function<std::pair<MarkBag, Vis>(const CdcNode&)> eval =
                    [&](const CdcNode& n) -> std::pair<MarkBag, Vis> {
                  if (n.rel_idx >= 0) {
                    return {base[static_cast<size_t>(n.rel_idx)],
                            Vis{static_cast<uint8_t>(1U << n.rel_idx), 0}};
                  }
                  const auto [lb, lv] = eval(*n.left);
                  const auto [rb, rv] = eval(*n.right);
                  const auto [pa, pb] = topo.p[n.pred_id];
                  return {MergeMarkBags(lb, rb, rv.rels, rv.marks, n.kind,
                                        n.pred_id, pa, pb, pmode, mark_na),
                          join_vis(lv, rv, n.kind, n.pred_id)};
                };
                const MarkBag expected = eval(*root).first;

                // Bottom-up DP keeping the distinct (bag, vis) results for
                // every reachable subset; assert every full-set tree matches!
                std::array<std::vector<std::pair<MarkBag, Vis>>, 16> dp;
                for (size_t b = 0; b < 4; ++b) {
                  dp[1U << b].push_back(
                      {base[b], Vis{static_cast<uint8_t>(1U << b), 0}});
                }
                for (int sz = 2; sz <= 4; ++sz) {
                  for (uint8_t s = 1; s < 16; ++s) {
                    if (std::popcount(s) != sz) continue;
                    for (const Cut& c : cuts[s]) {
                      if (dp[c.s1].empty() || dp[c.s2].empty()) continue;
                      const CdcEdge& e = edges[c.ei];
                      const auto [pa, pb] = topo.p[e.pred_id];
                      for (const auto& [lb, lv] : dp[c.s1]) {
                        for (const auto& [rb, rv] : dp[c.s2]) {
                          MarkBag got =
                              MergeMarkBags(lb, rb, rv.rels, rv.marks, e.kind,
                                            e.pred_id, pa, pb, pmode, mark_na);
                          if (s == 15) {
                            ++total_reordered_trees;
                            ASSERT_EQ(got, expected)
                                << "shape=" << topo.shape
                                << " ks=" << static_cast<int>(ks[0]) << ","
                                << static_cast<int>(ks[1]) << ","
                                << static_cast<int>(ks[2]) << " pmode=" << pmode
                                << " na=" << na << " di=" << di << " cut=("
                                << static_cast<int>(c.s1) << ","
                                << static_cast<int>(c.s2) << ")";
                          }
                          const Vis nv = join_vis(lv, rv, e.kind, e.pred_id);
                          const bool dup =
                              std::ranges::any_of(dp[s], [&](const auto& ex) {
                                return ex.second.rels == nv.rels &&
                                       ex.second.marks == nv.marks &&
                                       ex.first == got;
                              });
                          if (!dup) {
                            dp[s].push_back({std::move(got), nv});
                          }
                        }
                      }
                    }
                  }
                }
                ASSERT_FALSE(dp[15].empty())
                    << "shape=" << topo.shape
                    << " ks=" << static_cast<int>(ks[0]) << ","
                    << static_cast<int>(ks[1]) << "," << static_cast<int>(ks[2])
                    << " pmode=" << pmode;
                ++total_cases;
              }
            }
          }
        }
      }
    }
  }
  EXPECT_GT(total_cases, 1000U);
  EXPECT_GT(total_reordered_trees, total_cases);
}

TEST(CdcTest, SingleJoinSafeLeftAsscomAndExhaustiveErrorEquivalence) {
  // Two independent scalar subqueries ((R0 SINGLE R1) SINGLE R2) and
  // ((R0 LEFT R1) SINGLE R2) can safely left-asscom; filtering joins cannot.
  {
    auto two_singles = Join(
        JoinKind::kSingle, 1, Bits({0, 2}),
        Join(JoinKind::kSingle, 0, Bits({0, 1}), Leaf(0), Leaf(1)), Leaf(2));
    const auto edges = GenerateCdc(*two_singles);
    ASSERT_TRUE(edges.has_value());
    EXPECT_TRUE(EdgeAllows(*FindEdge(*edges, 1), Bits({0}), Bits({2})));
    EXPECT_TRUE(EdgeAllows(*FindEdge(*edges, 0), Bits({0, 2}), Bits({1})));
  }
  {
    auto lo_then_single = Join(
        JoinKind::kSingle, 1, Bits({0, 2}),
        Join(JoinKind::kLeftOuter, 0, Bits({0, 1}), Leaf(0), Leaf(1)), Leaf(2));
    const auto edges = GenerateCdc(*lo_then_single);
    ASSERT_TRUE(edges.has_value());
    EXPECT_TRUE(EdgeAllows(*FindEdge(*edges, 1), Bits({0}), Bits({2})));
  }
  {
    auto single_then_inner = Join(
        JoinKind::kInner, 1, Bits({0, 2}),
        Join(JoinKind::kSingle, 0, Bits({0, 1}), Leaf(0), Leaf(1)), Leaf(2));
    const auto edges = GenerateCdc(*single_then_inner);
    ASSERT_TRUE(edges.has_value());
    EXPECT_FALSE(EdgeAllows(*FindEdge(*edges, 1), Bits({0}), Bits({2})));
  }
  {
    auto inner_then_single = Join(
        JoinKind::kSingle, 1, Bits({0, 2}),
        Join(JoinKind::kInner, 0, Bits({0, 1}), Leaf(0), Leaf(1)), Leaf(2));
    const auto edges = GenerateCdc(*inner_then_single);
    ASSERT_TRUE(edges.has_value());
    EXPECT_FALSE(EdgeAllows(*FindEdge(*edges, 1), Bits({0}), Bits({2})));
  }

  // Exhaustive 3-table bag + cardinality-error equivalence oracle for kSingle.
  // std::nullopt represents a runtime scalar-subquery cardinality error (>1
  // RHS match for a single LHS row).
  auto merge_with_single = [](const MarkBag& lhs, const MarkBag& rhs,
                              uint8_t r_rels, uint8_t r_marks, JoinKind kind,
                              size_t pid, size_t pa, size_t pb,
                              int pmode) -> std::optional<MarkBag> {
    if (kind != JoinKind::kSingle) {
      return MergeMarkBags(lhs, rhs, r_rels, r_marks, kind, pid, pa, pb, pmode,
                           /*mark_null_aware=*/true);
    }
    MarkBag out;
    for (const MarkRow& lr : lhs) {
      size_t matches = 0;
      MarkRow matched = lr;
      for (const MarkRow& rr : rhs) {
        MarkRow comb = lr;
        for (size_t b = 0; b < 4; ++b) {
          if ((r_rels >> b) & 1U) comb.rel[b] = rr.rel[b];
        }
        for (size_t m = 0; m < 3; ++m) {
          if ((r_marks >> m) & 1U) comb.mark[m] = rr.mark[m];
        }
        if (EvalIntPred(comb.rel[pa], comb.rel[pb], pmode) == Tri::kTrue) {
          if (++matches > 1) {
            return std::nullopt;
          }
          matched = comb;
        }
      }
      if (matches == 0) {
        MarkRow pad = lr;
        for (size_t b = 0; b < 4; ++b) {
          if ((r_rels >> b) & 1U) pad.rel[b] = -1;
        }
        for (size_t m = 0; m < 3; ++m) {
          if ((r_marks >> m) & 1U) pad.mark[m] = -1;
        }
        out.push_back(pad);
      } else {
        out.push_back(matched);
      }
    }
    std::sort(out.begin(), out.end());
    return out;
  };

  auto mk_bag = [](size_t col, std::initializer_list<int8_t> vs) {
    MarkBag b;
    for (int8_t v : vs) {
      MarkRow r;
      r.rel[col] = v;
      b.push_back(r);
    }
    std::sort(b.begin(), b.end());
    return b;
  };
  const std::vector<std::array<MarkBag, 3>> datasets = {
      // Unique RHS keys + NULLs + unmatched rows (succeeds, tests exact bag).
      {mk_bag(0, {1, 2, -1, 1}), mk_bag(1, {1, 3, -1}), mk_bag(2, {2, 3, -1})},
      // Duplicate key 1 in R1 and R2 (triggers cardinality error if key 1
      // reaches kSingle).
      {mk_bag(0, {1, 2, -1}), mk_bag(1, {1, 1, 3}), mk_bag(2, {2, 2, -1})},
      // Empty R0 with non-empty duplicate R1/R2 (tests FULL OUTER NULL-pad +
      // kSingle error soundness).
      {mk_bag(0, {}), mk_bag(1, {1, 1}), mk_bag(2, {1, 1})},
  };
  const std::array<JoinKind, 8> kinds = {
      JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kFullOuter,
      JoinKind::kSemi,  JoinKind::kAnti,      JoinKind::kNullAwareAnti,
      JoinKind::kMark,  JoinKind::kSingle,
  };
  struct Vis {
    uint8_t rels{0};
    uint8_t marks{0};
  };
  auto join_vis = [](Vis lv, Vis rv, JoinKind k, size_t pid) -> Vis {
    if (k == JoinKind::kMark) {
      return Vis{lv.rels, static_cast<uint8_t>(lv.marks | (1U << pid))};
    }
    if (HidesRight(k)) {
      return lv;
    }
    return Vis{static_cast<uint8_t>(lv.rels | rv.rels),
               static_cast<uint8_t>(lv.marks | rv.marks)};
  };
  auto mask_to_bs = [](uint8_t m) {
    RelBitSet bs;
    for (size_t b = 0; b < 3; ++b) {
      if ((m >> b) & 1U) bs.Set(b);
    }
    return bs;
  };

  size_t single_reordered_count = 0;
  for (JoinKind k0 : kinds) {
    for (JoinKind k1 : kinds) {
      if (k0 != JoinKind::kSingle && k1 != JoinKind::kSingle) {
        continue;
      }
      for (int shape = 0; shape < 4; ++shape) {
        if ((shape == 0 || shape == 3) && HidesRight(k0)) {
          continue;
        }
        const bool left_deep = (shape == 0 || shape == 2);
        const std::array<std::pair<size_t, size_t>, 2> p = {{
            {left_deep ? 0U : 1U, left_deep ? 1U : 2U},
            {shape == 0 ? 1U : 0U, shape == 1 ? 1U : 2U},
        }};
        std::shared_ptr<CdcNode> root =
            left_deep ? Join(k1, 1, Bits({p[1].first, p[1].second}),
                             Join(k0, 0, Bits({p[0].first, p[0].second}),
                                  Leaf(0), Leaf(1)),
                             Leaf(2))
                      : Join(k1, 1, Bits({p[1].first, p[1].second}), Leaf(0),
                             Join(k0, 0, Bits({p[0].first, p[0].second}),
                                  Leaf(1), Leaf(2)));
        for (int pmode = 0; pmode < 3; ++pmode) {
          auto rejects = [&](size_t pid, const RelBitSet& nulled) {
            const auto [pa, pb] = p[pid];
            if (pmode == 0) return nulled.Test(pa) || nulled.Test(pb);
            if (pmode == 1) return false;
            return nulled.Test(pa);
          };
          const auto edges_opt = GenerateCdc(*root, rejects);
          ASSERT_TRUE(edges_opt.has_value());
          const auto& edges = *edges_opt;

          for (size_t di = 0; di < datasets.size(); ++di) {
            const auto& base = datasets[di];
            std::function<std::pair<std::optional<MarkBag>, Vis>(
                const CdcNode&)>
                eval = [&](const CdcNode& n)
                -> std::pair<std::optional<MarkBag>, Vis> {
              if (n.rel_idx >= 0) {
                return {base[static_cast<size_t>(n.rel_idx)],
                        Vis{static_cast<uint8_t>(1U << n.rel_idx), 0}};
              }
              const auto [lb, lv] = eval(*n.left);
              const auto [rb, rv] = eval(*n.right);
              const Vis ov = join_vis(lv, rv, n.kind, n.pred_id);
              if (!lb.has_value() || !rb.has_value()) {
                return {std::nullopt, ov};
              }
              const auto [pa, pb] = p[n.pred_id];
              return {merge_with_single(*lb, *rb, rv.rels, rv.marks, n.kind,
                                        n.pred_id, pa, pb, pmode),
                      ov};
            };
            const std::optional<MarkBag> expected = eval(*root).first;

            size_t accepted = 0;
            const std::array<std::array<size_t, 3>, 6> perms = {{
                {0, 1, 2},
                {0, 2, 1},
                {1, 0, 2},
                {1, 2, 0},
                {2, 0, 1},
                {2, 1, 0},
            }};
            for (const auto& pm : perms) {
              const uint8_t ma = static_cast<uint8_t>(1U << pm[0]);
              const uint8_t mb = static_cast<uint8_t>(1U << pm[1]);
              const uint8_t mc = static_cast<uint8_t>(1U << pm[2]);
              const RelBitSet sa = mask_to_bs(ma);
              const RelBitSet sb = mask_to_bs(mb);
              const RelBitSet sab = sa.Union(sb);
              const RelBitSet sc = mask_to_bs(mc);
              for (size_t e0 = 0; e0 < 2; ++e0) {
                const size_t e1 = 1 - e0;
                if (!EdgeAllows(edges[e0], sa, sb)) continue;
                const auto [pa0, pb0] = p[edges[e0].pred_id];
                const auto mid = merge_with_single(
                    base[pm[0]], base[pm[1]], mb, 0, edges[e0].kind,
                    edges[e0].pred_id, pa0, pb0, pmode);
                const Vis mv = join_vis(Vis{ma, 0}, Vis{mb, 0}, edges[e0].kind,
                                        edges[e0].pred_id);
                const auto [pa1, pb1] = p[edges[e1].pred_id];
                if (EdgeAllows(edges[e1], sab, sc)) {
                  ++accepted;
                  const std::optional<MarkBag> got =
                      mid.has_value()
                          ? merge_with_single(*mid, base[pm[2]], mc, 0,
                                              edges[e1].kind, edges[e1].pred_id,
                                              pa1, pb1, pmode)
                          : std::nullopt;
                  EXPECT_EQ(got, expected)
                      << "k0=" << static_cast<int>(k0)
                      << " k1=" << static_cast<int>(k1) << " shape=" << shape
                      << " pmode=" << pmode << " di=" << di;
                }
                if (EdgeAllows(edges[e1], sc, sab)) {
                  ++accepted;
                  const std::optional<MarkBag> got =
                      mid.has_value() ? merge_with_single(
                                            base[pm[2]], *mid, mv.rels,
                                            mv.marks, edges[e1].kind,
                                            edges[e1].pred_id, pa1, pb1, pmode)
                                      : std::nullopt;
                  EXPECT_EQ(got, expected)
                      << "k0=" << static_cast<int>(k0)
                      << " k1=" << static_cast<int>(k1) << " shape=" << shape
                      << " pmode=" << pmode << " di=" << di;
                }
              }
            }
            EXPECT_GT(accepted, 0U);
            if (accepted > 1) {
              ++single_reordered_count;
            }
          }
        }
      }
    }
  }
  EXPECT_GT(single_reordered_count, 0U);
}

}  // namespace
}  // namespace tinylamb::join_order
