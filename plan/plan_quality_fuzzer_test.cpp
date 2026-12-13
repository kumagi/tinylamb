/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/plan_quality_fuzzer.hpp"

#include <random>

#include "gtest/gtest.h"

namespace tinylamb::quality {
namespace {
TEST(PlanQualityFuzzerTest, IndependentAndDiagonalHaveDifferentGroundTruth) {
  const Input independent{2, 98};
  const Input diagonal{0x32, 98};

  const auto grid = Check(independent, true);
  const auto line = Check(diagonal);

  ASSERT_TRUE(grid.failure.empty()) << grid.failure;
  ASSERT_TRUE(line.failure.empty()) << line.failure;
  EXPECT_EQ(Hex(independent), "0262000000000000");
  EXPECT_EQ(grid.actual, 10000);
  EXPECT_EQ(line.actual, 1000000);
  EXPECT_GT(grid.candidates, 2U);
  EXPECT_NE(grid.trace.find("hash_join"), std::string::npos);
  EXPECT_NE(grid.trace.find("merge_join"), std::string::npos);
  EXPECT_GE(grid.q_error, 1);
}

TEST(PlanQualityFuzzerTest, ThreeWaySkewAndMixedKeys) {
  // Two x values. At x=0 there are 2*2, 2*3 and 2*4 rows, and
  // x=1 contributes 2*2*2 matches. A diagonal first input fixes y.
  const Input single{1, 0, 0, 0, 0, 1, 2, 3};
  const Input composite{0x13, 0, 0, 0, 0, 1, 2, 3};

  auto a = Check(single);
  auto b = Check(composite);

  ASSERT_TRUE(a.failure.empty()) << a.failure;
  ASSERT_TRUE(b.failure.empty()) << b.failure;
  EXPECT_EQ(a.actual, 200);
  EXPECT_EQ(b.actual, 50);
  EXPECT_EQ(a.best_intermediate, 28);
  EXPECT_EQ(b.best_intermediate, 14);
  EXPECT_GE(a.IntermediateRatio(), 1);
  EXPECT_GE(b.IntermediateRatio(), 1);
}

TEST(PlanQualityFuzzerTest, SeededCampaignIsReplayable) {
  std::mt19937_64 random(1234);

  for (int i = 0; i < 16; ++i) {
    Input input{};
    for (auto& b : input) b = static_cast<uint8_t>(random());
    const auto first = Check(input);
    const auto replay = Check(input, true);

    ASSERT_TRUE(first.failure.empty()) << Hex(input) << " " << first.failure;
    EXPECT_DOUBLE_EQ(first.drift, 1.0)
        << Hex(input) << " drifted on " << first.variant;
    EXPECT_EQ(first.score, replay.score);
    EXPECT_EQ(first.drift, replay.drift);
    EXPECT_EQ(first.q_error, replay.q_error);
    EXPECT_EQ(first.variant.empty(), first.drift == 1);
    EXPECT_EQ(replay.trace.find('\n') != std::string::npos, first.drift > 1);
  }
}

TEST(PlanQualityFuzzerTest,
     OrderedCompositeJoinIsInvariantToRenameAndPredicateOrder) {
  // overfit.md §2.2 baseline reproducer: 0662000000000000 requires r0.x /
  // renamed_0.alpha ascending over a composite equijoin on (x, y).
  const Input ordered_composite{6, 98, 0, 0, 0, 0, 0, 0};

  const auto report = Check(ordered_composite, true);

  ASSERT_EQ(Hex(ordered_composite), "0662000000000000");
  ASSERT_TRUE(report.failure.empty()) << report.failure;
  EXPECT_DOUBLE_EQ(report.drift, 1.0) << "drifted variant: " << report.variant;
  EXPECT_TRUE(report.variant.empty());
  EXPECT_NEAR(report.score, 305786.24759098899, 1e-3);
}
}  // namespace
}  // namespace tinylamb::quality
