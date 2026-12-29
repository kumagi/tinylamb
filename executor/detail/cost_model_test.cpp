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

TEST(CostModelTest, WidthScaleAndHybridHashJoinThreshold) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();

  EXPECT_DOUBLE_EQ(WidthScale(0.0), 1.0);
  EXPECT_DOUBLE_EQ(WidthScale(64.0), 1.0);
  EXPECT_DOUBLE_EQ(WidthScale(128.0), 1.0);
  EXPECT_DOUBLE_EQ(WidthScale(512.0), 2.0);
  EXPECT_DOUBLE_EQ(WidthScale(2048.0), 4.0);
  EXPECT_DOUBLE_EQ(WidthScale(nan), 1.0);
  EXPECT_DOUBLE_EQ(WidthScale(inf), 1.0);

  EXPECT_FALSE(ShouldUseHybridHashJoin(0.0, 1024.0, 1024.0, true));
  EXPECT_FALSE(ShouldUseHybridHashJoin(1000.0, 64.0, 0.0, false));
  EXPECT_TRUE(ShouldUseHybridHashJoin(1000.0, 64.0, 0.0, true));
  EXPECT_TRUE(ShouldUseHybridHashJoin(10.0, 64.0, 1048576.0, true));
  // Exact 1.0x threshold (no 3/4 factor) with 64-byte row floor.
  EXPECT_FALSE(ShouldUseHybridHashJoin(100.0, 64.0, 6400.0, false));
  EXPECT_TRUE(ShouldUseHybridHashJoin(101.0, 64.0, 6400.0, false));
  EXPECT_TRUE(ShouldUseHybridHashJoin(100.0, 16.0, 6000.0, false));
  EXPECT_FALSE(ShouldUseHybridHashJoin(100.0, nan, 6400.0, false));
  EXPECT_TRUE(ShouldUseHybridHashJoin(inf, 64.0, 6400.0, false));
}

TEST(CostModelTest, EstimateHashJoinCostMatchesCascadesAndSpillContinuity) {
  const auto& w = kDefaultWeights;

  const PlanCost in_mem =
      EstimateHashJoinCost(200.0, 400.0, 512.0, 64.0, 1048576.0, false, 1, w);
  const double expected_build = 200.0 * w.hash_build_row * 2.0;
  const double expected_probe = 400.0 * w.hash_probe_row * 1.0;
  EXPECT_DOUBLE_EQ(in_mem.spill_io, 0.0);
  EXPECT_DOUBLE_EQ(in_mem.startup, expected_build);
  EXPECT_DOUBLE_EQ(in_mem.total, expected_build + expected_probe);
  EXPECT_DOUBLE_EQ(in_mem.cpu + in_mem.mem_bw, in_mem.total);

  // Parallel speedup applies only once build + probe >= 1024 rows.
  const PlanCost small_p8 =
      EstimateHashJoinCost(200.0, 400.0, 512.0, 64.0, 1048576.0, false, 8, w);
  EXPECT_DOUBLE_EQ(small_p8.total, in_mem.total);
  const PlanCost big_p1 =
      EstimateHashJoinCost(1000.0, 2000.0, 128.0, 128.0, 10485760.0, false, 1);
  const PlanCost big_p8 =
      EstimateHashJoinCost(1000.0, 2000.0, 128.0, 128.0, 10485760.0, false, 8);
  EXPECT_NEAR(big_p8.total, big_p1.total / ParallelSpeedup(8, 0.88), 1e-9);

  // Spill matches EstimateHashJoinSpillCost + 0.05 * build_rows overhead.
  const double mem = 131072.0;
  const PlanCost spilled =
      EstimateHashJoinCost(4096.0, 1024.0, 64.0, 128.0, mem, false, 1, w);
  const double bb = 4096.0 * 64.0;
  const double fan = std::clamp(mem / 65536.0, 2.0, 32.0);
  const double passes = std::log(bb / mem) / std::log(fan);
  const double spill_bytes = bb - mem;
  const double spill_frac = spill_bytes / bb;
  const double expected_spill = (spill_bytes + (1024.0 * 128.0 * spill_frac)) *
                                (1.0 + passes) * w.spill_byte_factor;
  const double expected_cpu =
      4096.0 * w.hash_build_row + 1024.0 * w.hash_probe_row + 4096.0 * 0.05;
  EXPECT_NEAR(spilled.spill_io, expected_spill, 1e-9);
  EXPECT_NEAR(spilled.total, expected_cpu + expected_spill, 1e-9);

  // Always-spill is monotonic and continuous across build_bytes == mem_budget.
  const PlanCost below =
      EstimateHashJoinCost(2047.0, 500.0, 64.0, 64.0, mem, true, 1, w);
  const PlanCost exact =
      EstimateHashJoinCost(2048.0, 500.0, 64.0, 64.0, mem, true, 1, w);
  const PlanCost above =
      EstimateHashJoinCost(2049.0, 500.0, 64.0, 64.0, mem, true, 1, w);
  EXPECT_GT(below.spill_io, 0.0);
  EXPECT_LT(below.total, exact.total);
  EXPECT_LT(exact.total, above.total);
  EXPECT_LT(above.spill_io - exact.spill_io, 1000.0);

  // Flip preference accounts for WidthScale in memory and spill under tight
  // cap.
  const PlanCost wide_build = EstimateHashJoinCost(200.0, 2400.0, 8192.0, 64.0,
                                                   64.0 * 1048576.0, false);
  const PlanCost narrow_build = EstimateHashJoinCost(
      2400.0, 200.0, 64.0, 8192.0, 64.0 * 1048576.0, false);
  EXPECT_LT(wide_build.total, narrow_build.total);
  const PlanCost wide_build_tight =
      EstimateHashJoinCost(200.0, 2400.0, 8192.0, 64.0, 512.0 * 1024.0, false);
  const PlanCost narrow_build_tight =
      EstimateHashJoinCost(2400.0, 200.0, 64.0, 8192.0, 512.0 * 1024.0, false);
  EXPECT_GT(wide_build_tight.total, narrow_build_tight.total);

  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  EXPECT_DOUBLE_EQ(EstimateHashJoinCost(nan, 10.0, 64.0, 64.0, mem).total, 0.0);
  EXPECT_TRUE(EstimateHashJoinCost(inf, 10.0, 64.0, 64.0, mem).IsFinite());
}

TEST(CostModelTest, CapHashJoinMemoryBudgetBytesAndInputStructParity) {
  EXPECT_EQ(CapHashJoinMemoryBudgetBytes(0, 0), 0U);
  EXPECT_EQ(CapHashJoinMemoryBudgetBytes(1024, 0), 1024U);
  EXPECT_EQ(CapHashJoinMemoryBudgetBytes(0, 4096), 1024U);
  EXPECT_EQ(CapHashJoinMemoryBudgetBytes(2048, 4096), 1024U);
  EXPECT_EQ(CapHashJoinMemoryBudgetBytes(512, 4096), 512U);
  EXPECT_EQ(CapHashJoinMemoryBudgetBytes(2048, 4096, true), 2048U);

  const auto& w = kDefaultWeights;
  const double mem = 131072.0;
  const PlanCost pos =
      EstimateHashJoinCost(4096.0, 1024.0, 64.0, 128.0, mem, false, 4, w);
  const HashJoinCostInput in{
      .build_rows = 4096.0,
      .probe_rows = 1024.0,
      .build_row_bytes = 64.0,
      .probe_row_bytes = 128.0,
      .emit_rows = 0.0,
      .mem_budget_bytes = mem,
      .always_spill = false,
      .dop = 4,
      .io_spill_cost_multiplier = kDefaultIoSpillCostMultiplier,
      .weights = &w,
  };
  const PlanCost by_struct = EstimateHashJoinCost(in);
  EXPECT_DOUBLE_EQ(by_struct.startup, pos.startup);
  EXPECT_DOUBLE_EQ(by_struct.total, pos.total);
  EXPECT_DOUBLE_EQ(by_struct.cpu, pos.cpu);
  EXPECT_DOUBLE_EQ(by_struct.mem_bw, pos.mem_bw);
  EXPECT_DOUBLE_EQ(by_struct.spill_io, pos.spill_io);
  EXPECT_DOUBLE_EQ(EstimateHashJoinSpillCost(in), pos.spill_io);

  // emit_rows > build_rows + probe_rows charges excess at seq_row_scan * dfac.
  HashJoinCostInput fanout_in = in;
  fanout_in.emit_rows = 4096.0 + 1024.0 + 2000.0;
  const PlanCost fanout = EstimateHashJoinCost(fanout_in);
  const double dfac = 1.0 / ParallelSpeedup(4, 0.88);
  EXPECT_NEAR(fanout.cpu - by_struct.cpu, 2000.0 * w.seq_row_scan * dfac, 1e-9);
  EXPECT_DOUBLE_EQ(fanout.spill_io, by_struct.spill_io);

  HashJoinCostInput nan_emit = in;
  nan_emit.emit_rows = std::numeric_limits<double>::quiet_NaN();
  EXPECT_DOUBLE_EQ(EstimateHashJoinCost(nan_emit).total, by_struct.total);

  // io_spill_cost_multiplier scales spill linearly around 3.5.
  HashJoinCostInput scaled_spill = in;
  scaled_spill.io_spill_cost_multiplier = 7.0;
  EXPECT_NEAR(EstimateHashJoinSpillCost(scaled_spill), 2.0 * pos.spill_io,
              1e-9);
  scaled_spill.io_spill_cost_multiplier = 0.0;
  EXPECT_DOUBLE_EQ(EstimateHashJoinSpillCost(scaled_spill), 0.0);
  scaled_spill.io_spill_cost_multiplier =
      std::numeric_limits<double>::infinity();
  EXPECT_DOUBLE_EQ(EstimateHashJoinSpillCost(scaled_spill), 1e18);
}

}  // namespace
}  // namespace tinylamb::cost_model
