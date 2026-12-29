/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/search/order_fsm.hpp"

#include <random>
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
  bin_eq.AddFunctionalDep({{kA}, {kC}, Collation::kNone, Collation::kNone});
  EXPECT_TRUE(bin_eq.Satisfies(
      {{kB, true, true, Collation::kNone}},
      {{kA, true, true, Collation::kNone},
       {kC, false, std::nullopt, Collation::kCaseInsensitive}}));
  EXPECT_TRUE(
      bin_eq.Satisfies({{kB, true, true, Collation::kCaseInsensitive}},
                       {{kA, true, true, Collation::kCaseInsensitive}}));

  // Binary FD does not fire when LHS is only determined under und:ci.
  ColumnOrderingEquivalenceSet fd_only;
  fd_only.AddFunctionalDep({{kA}, {kC}, Collation::kNone, Collation::kNone});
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

TEST(OrderFsmTest, OrderDfsaMatchesBasicOrderingEquivalenceSetRandomized) {
  std::mt19937_64 rng(0x5eed3c2df5aULL);
  auto rand_coll = [&]() -> Collation {
    return (rng() % 3 == 0) ? Collation::kCaseInsensitive : Collation::kBinary;
  };
  auto rand_col = [&]() -> plan_ir::ColumnId {
    return plan_ir::ColumnId{static_cast<uint32_t>(1 + (rng() % 5))};
  };

  for (int trial = 0; trial < 500; ++trial) {
    OrderDfsa dfsa;
    OrderDfsa::GroupContext ctx;
    const size_t n_consts = rng() % 3;
    for (size_t i = 0; i < n_consts; ++i) {
      ctx.AddConstant(rand_col(), rand_coll());
    }
    const size_t n_eqs = rng() % 4;
    for (size_t i = 0; i < n_eqs; ++i) {
      ctx.AddEquivalence(rand_col(), rand_col(), rand_coll());
    }
    const size_t n_fds = rng() % 3;
    for (size_t i = 0; i < n_fds; ++i) {
      ColumnFunctionalDep fd;
      const size_t lhs_n = 1 + (rng() % 2);
      for (size_t j = 0; j < lhs_n; ++j) {
        fd.determinant.push_back(rand_col());
      }
      fd.dependent.push_back(rand_col());
      fd.det_collation = rand_coll();
      fd.dep_collation = rand_coll();
      ctx.AddFunctionalDep(std::move(fd));
    }
    for (uint32_t c = 1; c <= 5; ++c) {
      if (rng() % 2 == 0) {
        ctx.not_null.Set(c);
      }
    }

    auto make_order = [&]() {
      const size_t len = rng() % 5;
      std::vector<OrderAtom> atoms;
      std::vector<ColumnOrderKeySpec> specs;
      atoms.reserve(len);
      specs.reserve(len);
      for (size_t i = 0; i < len; ++i) {
        const auto col = rand_col();
        const bool asc = (rng() % 2 == 0);
        const bool nf = (rng() % 2 == 0);
        const Collation coll = rand_coll();
        atoms.push_back(OrderAtom{col, asc, nf, coll});
        specs.push_back(ColumnOrderKeySpec{col, asc, nf, coll});
      }
      return std::pair{atoms, specs};
    };

    const auto [prov_atoms, prov_specs] = make_order();
    const auto [req_atoms, req_specs] = make_order();
    const uint32_t prov_id = dfsa.Intern(prov_atoms);
    const uint32_t req_id = dfsa.Intern(req_atoms);
    const uint32_t red_id = dfsa.ReduceRequired(ctx, req_id);

    const bool expected =
        ctx.oeq.Satisfies(prov_specs, req_specs, ctx.not_null);
    const bool actual = dfsa.Satisfies(ctx, prov_id, req_id);
    const bool reduced_actual = dfsa.Satisfies(ctx, prov_id, red_id);
    const bool cached_actual = dfsa.Satisfies(ctx, prov_id, req_id);

    EXPECT_EQ(actual, expected) << "trial=" << trial;
    EXPECT_EQ(reduced_actual, expected) << "trial=" << trial;
    EXPECT_EQ(cached_actual, expected) << "trial=" << trial;

    uint16_t expected_prefix = 0;
    for (size_t k = req_specs.size(); k > 0; --k) {
      std::vector<ColumnOrderKeySpec> prefix(req_specs.begin(),
                                             req_specs.begin() + k);
      if (ctx.oeq.Satisfies(prov_specs, prefix, ctx.not_null)) {
        expected_prefix = static_cast<uint16_t>(k);
        break;
      }
    }
    EXPECT_EQ(dfsa.LongestPrefix(ctx, prov_id, req_id), expected_prefix)
        << "trial=" << trial;
  }
}

TEST(OrderFsmTest, OrderDfsaInternNormalizesCollationAndBoundsOverflow) {
  OrderDfsa dfsa;
  const std::vector<OrderAtom> none_key = {
      OrderAtom{plan_ir::ColumnId{1}, true, true, Collation::kNone}};
  const std::vector<OrderAtom> bin_key = {
      OrderAtom{plan_ir::ColumnId{1}, true, true, Collation::kBinary}};
  const uint32_t id_none = dfsa.Intern(none_key);
  const uint32_t id_bin = dfsa.Intern(bin_key);
  const uint32_t id_empty = dfsa.Intern({});

  EXPECT_EQ(id_empty, OrderDfsa::kAnyOrder);
  EXPECT_EQ(id_none, id_bin);
  EXPECT_EQ(dfsa.Keys(id_none).size(), 1U);
  EXPECT_EQ(dfsa.Keys(id_none)[0].collation, Collation::kBinary);

  uint32_t last_valid = id_none;
  uint32_t overflow_id = 0;
  for (uint32_t c = 2; c <= OrderDfsa::kMaxStates + 5; ++c) {
    const std::vector<OrderAtom> key = {
        OrderAtom{plan_ir::ColumnId{c}, true, true, Collation::kBinary}};
    const uint32_t id = dfsa.Intern(key);
    if (id == OrderDfsa::kOverflowState) {
      overflow_id = id;
      break;
    }
    last_valid = id;
  }

  EXPECT_EQ(overflow_id, OrderDfsa::kOverflowState);
  EXPECT_EQ(dfsa.StateCountForTest(), OrderDfsa::kMaxStates);
  EXPECT_NE(last_valid, OrderDfsa::kOverflowState);

  OrderDfsa::GroupContext ctx;
  EXPECT_EQ(dfsa.ReduceRequired(ctx, OrderDfsa::kOverflowState),
            OrderDfsa::kOverflowState);
  EXPECT_FALSE(dfsa.Satisfies(ctx, last_valid, OrderDfsa::kOverflowState));
  EXPECT_EQ(dfsa.LongestPrefix(ctx, last_valid, OrderDfsa::kOverflowState), 0U);

  dfsa.Clear();
  EXPECT_EQ(dfsa.StateCountForTest(), 1U);
}

TEST(OrderFsmTest, ReduceRequiredCanonicalizesNotNullToDirectionDefault) {
  constexpr plan_ir::ColumnId kDist{7};
  OrderDfsa dfsa;
  OrderDfsa::GroupContext ctx;
  ctx.not_null.Set(kDist.value);

  const std::vector<OrderAtom> kAscNf{
      OrderAtom{kDist, true, true, Collation::kBinary}};
  const std::vector<OrderAtom> kAscNl{
      OrderAtom{kDist, true, false, Collation::kBinary}};
  const std::vector<OrderAtom> kDescNf{
      OrderAtom{kDist, false, true, Collation::kBinary}};
  const std::vector<OrderAtom> kDescNl{
      OrderAtom{kDist, false, false, Collation::kBinary}};
  const uint32_t asc_nf = dfsa.Intern(kAscNf);
  const uint32_t asc_nl = dfsa.Intern(kAscNl);
  const uint32_t desc_nf = dfsa.Intern(kDescNf);
  const uint32_t desc_nl = dfsa.Intern(kDescNl);

  EXPECT_EQ(dfsa.ReduceRequired(ctx, asc_nl), asc_nf);
  EXPECT_EQ(dfsa.ReduceRequired(ctx, desc_nf), desc_nl);
  EXPECT_TRUE(dfsa.Satisfies(ctx, asc_nf, asc_nl));
  EXPECT_TRUE(dfsa.Satisfies(ctx, asc_nl, asc_nf));
  EXPECT_TRUE(dfsa.Satisfies(ctx, desc_nl, desc_nf));
  EXPECT_FALSE(dfsa.Satisfies(ctx, asc_nf, desc_nl));
}

TEST(OrderFsmTest, AsymmetricFdDetAndDepCollations) {
  constexpr plan_ir::ColumnId kDet{1};
  constexpr plan_ir::ColumnId kDep{2};
  OrderDfsa dfsa;

  // Binary LHS -> und:ci RHS: coarse und:ci LHS order must NOT fire the FD,
  // while binary LHS determines RHS under und:ci (and not under binary).
  OrderDfsa::GroupContext bin_to_ci;
  bin_to_ci.AddFunctionalDep(
      ColumnFunctionalDep{.determinant = {kDet},
                          .dependent = {kDep},
                          .det_collation = Collation::kBinary,
                          .dep_collation = Collation::kCaseInsensitive});
  const uint32_t det_ci = dfsa.Intern(
      std::vector<OrderAtom>{{kDet, true, true, Collation::kCaseInsensitive}});
  const uint32_t det_ci_dep_ci = dfsa.Intern(std::vector<OrderAtom>{
      {kDet, true, true, Collation::kCaseInsensitive},
      {kDep, false, false, Collation::kCaseInsensitive}});
  const uint32_t det_bin = dfsa.Intern(
      std::vector<OrderAtom>{{kDet, true, true, Collation::kBinary}});
  const uint32_t det_bin_dep_ci = dfsa.Intern(std::vector<OrderAtom>{
      {kDet, true, true, Collation::kBinary},
      {kDep, false, false, Collation::kCaseInsensitive}});
  const uint32_t det_bin_dep_bin = dfsa.Intern(
      std::vector<OrderAtom>{{kDet, true, true, Collation::kBinary},
                             {kDep, false, false, Collation::kBinary}});

  EXPECT_FALSE(dfsa.Satisfies(bin_to_ci, det_ci, det_ci_dep_ci));
  EXPECT_EQ(dfsa.ReduceRequired(bin_to_ci, det_ci_dep_ci), det_ci_dep_ci);
  EXPECT_TRUE(dfsa.Satisfies(bin_to_ci, det_bin, det_bin_dep_ci));
  EXPECT_EQ(dfsa.ReduceRequired(bin_to_ci, det_bin_dep_ci), det_bin);
  EXPECT_FALSE(dfsa.Satisfies(bin_to_ci, det_bin, det_bin_dep_bin));
  EXPECT_EQ(dfsa.ReduceRequired(bin_to_ci, det_bin_dep_bin), det_bin_dep_bin);

  // und:ci LHS -> binary RHS: und:ci LHS fires FD and determines RHS under
  // both binary and und:ci.
  OrderDfsa::GroupContext ci_to_bin;
  ci_to_bin.AddFunctionalDep(
      ColumnFunctionalDep{.determinant = {kDet},
                          .dependent = {kDep},
                          .det_collation = Collation::kCaseInsensitive,
                          .dep_collation = Collation::kBinary});
  const uint32_t det_ci_dep_bin = dfsa.Intern(
      std::vector<OrderAtom>{{kDet, true, true, Collation::kCaseInsensitive},
                             {kDep, false, false, Collation::kBinary}});

  EXPECT_TRUE(dfsa.Satisfies(ci_to_bin, det_ci, det_ci_dep_bin));
  EXPECT_EQ(dfsa.ReduceRequired(ci_to_bin, det_ci_dep_bin), det_ci);
  EXPECT_TRUE(dfsa.Satisfies(ci_to_bin, det_ci, det_ci_dep_ci));
  EXPECT_EQ(dfsa.ReduceRequired(ci_to_bin, det_ci_dep_ci), det_ci);
}

}  // namespace
}  // namespace tinylamb::cascades
