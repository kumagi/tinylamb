/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/search/order_fsm.hpp"

#include <unordered_set>
#include <vector>

#include "gtest/gtest.h"

namespace tinylamb::cascades {
namespace {

TEST(OrderFsmTest, DirectionMatchesUsesDefaultNullsFirstAndNotNullRelaxation) {
  const OrderKeySpec asc_nulls_last{
      .column = "a", .ascending = true, .nulls_first = false};
  const OrderKeySpec asc_default{.column = "a", .ascending = true};
  const OrderKeySpec desc_nulls_first{
      .column = "a", .ascending = false, .nulls_first = true};
  const OrderKeySpec desc_default{.column = "a", .ascending = false};

  EXPECT_FALSE(asc_nulls_last.DirectionMatches(asc_default));
  EXPECT_TRUE(asc_nulls_last.DirectionMatches(asc_default, /*not_null=*/true));
  EXPECT_FALSE(desc_nulls_first.DirectionMatches(desc_default));
  EXPECT_TRUE(
      desc_nulls_first.DirectionMatches(desc_default, /*not_null=*/true));

  const OrderKeySpec asc_nulls_first{
      .column = "a", .ascending = true, .nulls_first = true};
  EXPECT_TRUE(asc_nulls_first.DirectionMatches(asc_default));

  OrderingEquivalenceSet fsm;
  EXPECT_FALSE(fsm.Satisfies({asc_nulls_last}, {asc_default}));
  EXPECT_TRUE(fsm.Satisfies({asc_nulls_last}, {asc_default},
                            std::unordered_set<std::string>{"a"}));

  // Binary order ("A" < "Z" < "a") must not satisfy und:ci order ("A" < "a" <
  // "Z").
  const OrderKeySpec asc_ci{.column = "a",
                            .ascending = true,
                            .collation = Collation::kCaseInsensitive};
  EXPECT_FALSE(asc_default.DirectionMatches(asc_ci));
  EXPECT_FALSE(asc_ci.DirectionMatches(asc_default));
}

TEST(OrderFsmTest, AddConstantCanonicalizesThroughFindBothOrders) {
  OrderingEquivalenceSet fsm1;
  fsm1.AddEquivalence("a", "b");
  fsm1.AddConstant("b");

  EXPECT_TRUE(fsm1.IsConstant("a"));
  EXPECT_TRUE(fsm1.IsConstant("b"));

  OrderingEquivalenceSet fsm2;
  fsm2.AddConstant("b");
  fsm2.AddEquivalence("a", "b");

  EXPECT_TRUE(fsm2.IsConstant("a"));
  EXPECT_TRUE(fsm2.IsConstant("b"));

  // Transitive union after AddConstant on non-root.
  fsm1.AddEquivalence("c", "b");
  EXPECT_TRUE(fsm1.IsConstant("c"));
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

}  // namespace
}  // namespace tinylamb::cascades
