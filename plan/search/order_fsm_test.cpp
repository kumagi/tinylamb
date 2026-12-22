/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/search/order_fsm.hpp"

#include <vector>

#include "gtest/gtest.h"

namespace tinylamb::cascades {
namespace {

TEST(OrderFsmTest, DirectionMatchesUsesDefaultNullsFirstAndNotNullRelaxation) {
  constexpr plan_ir::ColumnId kA{1};
  const ColumnOrderKeySpec asc_nulls_last{
      .column = kA, .ascending = true, .nulls_first = false};
  const ColumnOrderKeySpec asc_default{.column = kA, .ascending = true};
  const ColumnOrderKeySpec desc_nulls_first{
      .column = kA, .ascending = false, .nulls_first = true};
  const ColumnOrderKeySpec desc_default{.column = kA, .ascending = false};

  EXPECT_FALSE(asc_nulls_last.DirectionMatches(asc_default));
  EXPECT_TRUE(asc_nulls_last.DirectionMatches(asc_default, /*not_null=*/true));
  EXPECT_FALSE(desc_nulls_first.DirectionMatches(desc_default));
  EXPECT_TRUE(
      desc_nulls_first.DirectionMatches(desc_default, /*not_null=*/true));

  const ColumnOrderKeySpec asc_nulls_first{
      .column = kA, .ascending = true, .nulls_first = true};
  EXPECT_TRUE(asc_nulls_first.DirectionMatches(asc_default));

  ColumnOrderingEquivalenceSet fsm;
  EXPECT_FALSE(fsm.Satisfies({asc_nulls_last}, {asc_default}));
  EXPECT_TRUE(fsm.Satisfies({asc_nulls_last}, {asc_default},
                            plan_ir::IdBitSet::Single(kA.value)));

  // Binary order ("A" < "Z" < "a") must not satisfy und:ci order ("A" < "a" <
  // "Z").
  const ColumnOrderKeySpec asc_ci{.column = kA,
                                  .ascending = true,
                                  .collation = Collation::kCaseInsensitive};
  EXPECT_FALSE(asc_default.DirectionMatches(asc_ci));
  EXPECT_FALSE(asc_ci.DirectionMatches(asc_default));
}

TEST(OrderFsmTest, AddConstantCanonicalizesThroughFindBothOrders) {
  constexpr plan_ir::ColumnId kA{1};
  constexpr plan_ir::ColumnId kB{2};
  constexpr plan_ir::ColumnId kC{3};
  ColumnOrderingEquivalenceSet fsm1;
  fsm1.AddEquivalence(kA, kB);
  fsm1.AddConstant(kB);

  EXPECT_TRUE(fsm1.IsConstant(kA));
  EXPECT_TRUE(fsm1.IsConstant(kB));

  ColumnOrderingEquivalenceSet fsm2;
  fsm2.AddConstant(kB);
  fsm2.AddEquivalence(kA, kB);

  EXPECT_TRUE(fsm2.IsConstant(kA));
  EXPECT_TRUE(fsm2.IsConstant(kB));

  // Transitive union after AddConstant on non-root.
  fsm1.AddEquivalence(kC, kB);
  EXPECT_TRUE(fsm1.IsConstant(kC));
}

TEST(OrderFsmTest, CollationAwareDeterminationAndColumnIdKeying) {
  constexpr plan_ir::ColumnId kA{1};
  constexpr plan_ir::ColumnId kB{2};
  constexpr plan_ir::ColumnId kC{3};

  // und:ci constancy does NOT imply binary constancy.
  ColumnOrderingEquivalenceSet ci_const;
  ci_const.AddConstant(kA, Collation::kCaseInsensitive);
  EXPECT_TRUE(ci_const.IsConstant(kA, Collation::kCaseInsensitive));
  EXPECT_FALSE(ci_const.IsConstant(kA, Collation::kNone));
  EXPECT_FALSE(ci_const.IsConstant(kA, Collation::kBinary));
  EXPECT_TRUE(ci_const.Satisfies(
      {}, {{kA, false, std::nullopt, Collation::kCaseInsensitive}}));
  EXPECT_FALSE(
      ci_const.Satisfies({}, {{kA, true, std::nullopt, Collation::kNone}}));

  // Binary constancy DOES imply und:ci constancy.
  ColumnOrderingEquivalenceSet bin_const;
  bin_const.AddConstant(kA, Collation::kBinary);
  EXPECT_TRUE(bin_const.IsConstant(kA, Collation::kNone));
  EXPECT_TRUE(bin_const.IsConstant(kA, Collation::kBinary));
  EXPECT_TRUE(bin_const.IsConstant(kA, Collation::kCaseInsensitive));

  // Providing (a und:ci, b binary) must NOT skip a trailing (a binary) key.
  ColumnOrderingEquivalenceSet empty;
  EXPECT_FALSE(empty.Satisfies({{kA, true, true, Collation::kCaseInsensitive},
                                {kB, true, true, Collation::kNone}},
                               {{kA, true, true, Collation::kCaseInsensitive},
                                {kA, true, true, Collation::kNone}}));

  // Providing (a binary) DOES determine a trailing (a und:ci) tie-breaker.
  EXPECT_TRUE(
      empty.Satisfies({{kA, true, true, Collation::kNone}},
                      {{kA, true, true, Collation::kNone},
                       {kA, false, false, Collation::kCaseInsensitive}}));

  // und:ci equivalence does not allow substituting under binary ordering;
  // binary equivalence propagates to und:ci ordering.
  ColumnOrderingEquivalenceSet ci_eq;
  ci_eq.AddEquivalence(kA, kB, Collation::kCaseInsensitive);
  EXPECT_FALSE(ci_eq.Equivalent(kA, kB, Collation::kBinary));
  EXPECT_TRUE(ci_eq.Equivalent(kA, kB, Collation::kCaseInsensitive));
  EXPECT_FALSE(ci_eq.Satisfies({{kB, true, true, Collation::kNone}},
                               {{kA, true, true, Collation::kNone}}));
  EXPECT_TRUE(ci_eq.Satisfies({{kB, true, true, Collation::kCaseInsensitive}},
                              {{kA, true, true, Collation::kCaseInsensitive}}));

  ColumnOrderingEquivalenceSet bin_eq;
  bin_eq.AddEquivalence(kA, kB, Collation::kNone);
  bin_eq.AddFunctionalDep({{kA}, {kC}, Collation::kNone});
  EXPECT_TRUE(bin_eq.Satisfies(
      {{kB, true, true, Collation::kNone}},
      {{kA, true, true, Collation::kNone},
       {kC, false, std::nullopt, Collation::kCaseInsensitive}}));
  EXPECT_TRUE(
      bin_eq.Satisfies({{kB, true, true, Collation::kCaseInsensitive}},
                       {{kA, true, true, Collation::kCaseInsensitive}}));

  // Binary FD does not fire when LHS is only determined under und:ci.
  ColumnOrderingEquivalenceSet fd_only;
  fd_only.AddFunctionalDep({{kA}, {kC}, Collation::kNone});
  EXPECT_FALSE(
      fd_only.Satisfies({{kA, true, true, Collation::kCaseInsensitive}},
                        {{kA, true, true, Collation::kCaseInsensitive},
                         {kC, true, true, Collation::kNone}}));
}

TEST(OrderFsmTest, SatisfiesAcceptsIdBitSetNotNullIncludingHighIds) {
  const plan_ir::ColumnId kHi{130};
  const plan_ir::ColumnId kInv = plan_ir::ColumnId::Invalid();
  ColumnOrderingEquivalenceSet oeq;
  plan_ir::IdBitSet nn;
  nn.Set(kHi.value);

  const bool relaxed =
      oeq.Satisfies({{kHi, true, true, Collation::kBinary}},
                    {{kHi, true, false, Collation::kBinary}}, nn);
  const bool strict_missing = oeq.Satisfies(
      {{kHi, true, true, Collation::kBinary}},
      {{kHi, true, false, Collation::kBinary}}, plan_ir::IdBitSet{});
  const bool invalid_safe =
      oeq.Satisfies({{kInv, true, true, Collation::kBinary}},
                    {{kInv, true, false, Collation::kBinary}}, nn);

  EXPECT_TRUE(relaxed);
  EXPECT_FALSE(strict_missing);
  EXPECT_FALSE(invalid_safe);
}

}  // namespace
}  // namespace tinylamb::cascades
