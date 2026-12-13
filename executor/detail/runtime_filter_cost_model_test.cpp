/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/runtime_filter_cost_model.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>

#include "common/runtime_filter.hpp"

namespace tinylamb::relational_detail {
namespace {

TEST(RuntimeFilterCostModelTest,
     SeparatesLargeProfitableAndSmallUnprofitableWithoutMagicCliffs) {
  // Large driver (300k > old 250k hard cutoff) over a 4M-row 6-column table
  // with 8% domain overlap is strongly profitable.
  RuntimeFilterCostInput large_good;
  large_good.driver_rows = 300000;
  large_good.driver_distinct_keys = 80000;
  large_good.target_rows = 4000000;
  large_good.target_distinct_keys = 1000000;
  large_good.target_projected_cols = 6;
  large_good.domain_coverage = 0.08;
  large_good.driver_is_selective = true;

  // Small driver (4k << old 100k cutoff) covering 100% of a 4k-row PK table
  // wastes build + per-row probe work and must be declined.
  RuntimeFilterCostInput small_bad;
  small_bad.driver_rows = 4000;
  small_bad.driver_distinct_keys = 4000;
  small_bad.target_rows = 4000;
  small_bad.target_distinct_keys = 4000;
  small_bad.target_projected_cols = 2;
  small_bad.domain_coverage = 1.0;
  small_bad.driver_is_selective = false;
  small_bad.target_key_is_unique = true;

  const auto good_eval = EvaluateRuntimeFilterBenefit(large_good);
  const auto bad_eval = EvaluateRuntimeFilterBenefit(small_bad);

  EXPECT_TRUE(good_eval.profitable);
  EXPECT_GT(good_eval.net_benefit, 0.0);
  EXPECT_FALSE(bad_eval.profitable);
  EXPECT_LT(bad_eval.net_benefit, 0.0);
}

TEST(RuntimeFilterCostModelTest,
     PostDecodeReuseIncrementalAndEmptyDistinctionsHold) {
  RuntimeFilterCostInput pre_decode;
  pre_decode.driver_rows = 5000;
  pre_decode.target_rows = 100000;
  pre_decode.target_projected_cols = 8;
  pre_decode.domain_coverage = 0.20;
  pre_decode.check_before_decode = true;

  RuntimeFilterCostInput post_decode = pre_decode;
  post_decode.check_before_decode = false;

  RuntimeFilterCostInput reused = pre_decode;
  reused.filter_already_built = true;

  RuntimeFilterCostInput second_filter = pre_decode;
  second_filter.prior_pass_rate = 0.05;

  const auto pre = EvaluateRuntimeFilterBenefit(pre_decode);
  const auto post = EvaluateRuntimeFilterBenefit(post_decode);
  const auto re = EvaluateRuntimeFilterBenefit(reused);
  const auto second = EvaluateRuntimeFilterBenefit(second_filter);

  EXPECT_GT(pre.decode_saving, 0.0);
  EXPECT_DOUBLE_EQ(post.decode_saving, 0.0);
  EXPECT_GT(pre.net_benefit, post.net_benefit);

  EXPECT_DOUBLE_EQ(re.key_extract_cost, 0.0);
  EXPECT_DOUBLE_EQ(re.build_cost, 0.0);
  EXPECT_GT(re.net_benefit, pre.net_benefit);

  EXPECT_LT(second.saved_cost, pre.saved_cost);

  // Proven empty build has zero pass rate, whereas sample-only empty does not
  // claim provable zero pass rate.
  RuntimeFilterCostInput proven_empty = pre_decode;
  proven_empty.driver_rows = 0;
  proven_empty.domain_coverage = -1.0;
  proven_empty.proven_empty = true;
  proven_empty.sample_empty_only = false;

  RuntimeFilterCostInput sample_empty = proven_empty;
  sample_empty.driver_rows = 5000;
  sample_empty.sample_empty_only = true;

  const auto pe = EvaluateRuntimeFilterBenefit(proven_empty);
  const auto se = EvaluateRuntimeFilterBenefit(sample_empty);

  EXPECT_DOUBLE_EQ(pe.expected_pass_rate, 0.0);
  EXPECT_GT(se.expected_pass_rate, 0.0);
}

TEST(RuntimeFilterCostModelTest,
     NetBenefitIsMonotoneAndContinuousAcrossOldThresholdBoundaries) {
  // Sweep across old 100,000 and 250,000 boundaries and overlap [0, 1]:
  // 1. Increasing overlap must monotonically decrease (or keep equal) benefit.
  // 2. +/-1% row perturbation around 100k and 250k must change net_benefit
  //    smoothly with no step-function jump.
  double prev_benefit = 1e30;
  for (int pct = 0; pct <= 100; pct += 5) {
    RuntimeFilterCostInput in;
    in.driver_rows = 10000;
    in.target_rows = 200000;
    in.target_projected_cols = 4;
    in.domain_coverage = static_cast<double>(pct) / 100.0;
    in.uses_bloom = true;
    const auto res = EvaluateRuntimeFilterBenefit(in);
    EXPECT_LE(res.net_benefit, prev_benefit + 1e-9);
    prev_benefit = res.net_benefit;
  }

  for (size_t boundary : {size_t{100000}, size_t{250000}}) {
    RuntimeFilterCostInput below;
    below.driver_rows = boundary - 1000;
    below.target_rows = boundary * 5;
    below.target_projected_cols = 4;
    below.domain_coverage = 0.25;

    RuntimeFilterCostInput above = below;
    above.driver_rows = boundary + 1000;

    const auto b_below = EvaluateRuntimeFilterBenefit(below);
    const auto b_above = EvaluateRuntimeFilterBenefit(above);
    const double scale = std::max(
        {1.0, std::abs(b_below.added_cost), std::abs(b_below.saved_cost)});
    EXPECT_LT(std::abs(b_above.net_benefit - b_below.net_benefit) / scale, 0.05)
        << "Discontinuous cliff at old threshold " << boundary;
  }
}

}  // namespace
}  // namespace tinylamb::relational_detail
