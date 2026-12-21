/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/cost_model.hpp"

#include <cmath>
#include <limits>

#include "gtest/gtest.h"

namespace tinylamb::cost_model {
namespace {

TEST(CostModelTest, CombinePipelinedAndBlockingStartupSemantics) {
  const PlanCost scan{.startup = 2.0, .total = 100.0, .seq_io = 100.0};
  const PlanCost filter{.startup = 1.0, .total = 10.0, .cpu = 10.0};

  const PlanCost pipe = CombinePipelined(scan, filter);
  EXPECT_DOUBLE_EQ(pipe.startup, 3.0);
  EXPECT_DOUBLE_EQ(pipe.total, 110.0);
  EXPECT_DOUBLE_EQ(pipe.seq_io, 100.0);
  EXPECT_DOUBLE_EQ(pipe.cpu, 10.0);

  const PlanCost sort_local{.startup = 0.0, .total = 50.0, .cpu = 50.0};
  const PlanCost blocked = CombineBlocking(scan, sort_local);
  EXPECT_DOUBLE_EQ(blocked.startup, 150.0);
  EXPECT_DOUBLE_EQ(blocked.total, 150.0);
  EXPECT_DOUBLE_EQ(blocked.seq_io, 100.0);
  EXPECT_DOUBLE_EQ(blocked.cpu, 50.0);

  // Under tight LIMIT, pipelined beats blocking even if totals are similar.
  EXPECT_LT(pipe.ScoreForLimit(0.01), blocked.ScoreForLimit(0.01));

  // Binary blocking (HashJoin): full build + probe startup, streaming probe.
  const PlanCost build_child{.startup = 1.0, .total = 20.0, .seq_io = 20.0};
  const PlanCost build_local{.startup = 0.0, .total = 30.0, .cpu = 30.0};
  const PlanCost probe_child{.startup = 5.0, .total = 200.0, .seq_io = 200.0};
  const PlanCost probe_local{.startup = 2.0, .total = 40.0, .cpu = 40.0};

  const PlanCost hj =
      CombineBlocking(build_child, build_local, probe_child, probe_local);
  EXPECT_DOUBLE_EQ(hj.startup, 57.0);
  EXPECT_DOUBLE_EQ(hj.total, 290.0);
  EXPECT_DOUBLE_EQ(hj.seq_io, 220.0);
  EXPECT_DOUBLE_EQ(hj.cpu, 70.0);
  EXPECT_DOUBLE_EQ(hj.ScoreForLimit(0.0), 57.0);
  EXPECT_DOUBLE_EQ(hj.ScoreForLimit(1.0), 290.0);
  EXPECT_DOUBLE_EQ(hj.ScoreForLimit(0.5), 57.0 + 0.5 * (290.0 - 57.0));

  // 3-arg overload defaults probe_local to zero.
  const PlanCost hj3 = CombineBlocking(build_child, build_local, probe_child);
  EXPECT_DOUBLE_EQ(hj3.startup, 55.0);
  EXPECT_DOUBLE_EQ(hj3.total, 250.0);
}

TEST(CostModelTest, CombinePreservesNaNAndClampsDegenerateTotal) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const PlanCost bad{.startup = 1.0, .total = nan};
  const PlanCost ok{.startup = 1.0, .total = 5.0};

  EXPECT_FALSE(CombinePipelined(bad, ok).IsFinite());
  EXPECT_FALSE(CombineBlocking(ok, ok, bad).IsFinite());

  // Degenerate child with total < startup clamps total up to startup.
  const PlanCost degen{.startup = 10.0, .total = 4.0};
  const PlanCost pipe = CombinePipelined(degen, {.startup = 1.0, .total = 1.0});
  EXPECT_DOUBLE_EQ(pipe.startup, 11.0);
  EXPECT_DOUBLE_EQ(pipe.total, 11.0);
}

TEST(CostModelTest, WeightsSpeedupAndPredicateRank) {
  EXPECT_DOUBLE_EQ(kDefaultWeights.seq_row_scan, 1.0);
  EXPECT_GT(kDefaultWeights.random_heap_fetch, kDefaultWeights.seq_row_scan);
  EXPECT_DOUBLE_EQ(ParallelSpeedup(0), 1.0);
  EXPECT_DOUBLE_EQ(ParallelSpeedup(1), 1.0);
  EXPECT_GT(ParallelSpeedup(8), ParallelSpeedup(2));

  // More selective predicate of equal cost ranks lower (runs earlier).
  EXPECT_LT(PredicateRank(1.0, 0.1), PredicateRank(1.0, 0.9));
  // Selectivity 1.0 does not divide by zero.
  EXPECT_TRUE(std::isfinite(PredicateRank(1.0, 1.0)));
}

}  // namespace
}  // namespace tinylamb::cost_model
