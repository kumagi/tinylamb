/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <sstream>

#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "plan/cascades_test.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"

namespace tinylamb::cascades {

TEST(CascadesTest, DistributedFragmentCostsAllOuterOwnersAndNestedWork) {
  DistributedInput in{"x", "k", Distribution::kPartitioned, 10000, 32, 128};
  ReductionSpec spec{.groups = 10, .state_bytes = 16};
  auto& block = spec.fragment.emplace();
  block.partial = true;
  block.input_rows = 11000;
  block.owners = {{0, 1000}, {1, 10000}};

  auto large =
      OptimizeDistributedReduction(in, 2, spec, {NamedExpression("k")});
  std::swap(block.owners[0].rows, block.owners[1].rows);
  auto other =
      OptimizeDistributedReduction(in, 2, spec, {NamedExpression("k")});
  block.nested_rows = 20000;
  auto nested =
      OptimizeDistributedReduction(in, 2, spec, {NamedExpression("k")});
  block.nested_rows = 0;
  spec.groups = 9000;
  auto many = OptimizeDistributedReduction(in, 2, spec, {NamedExpression("k")});

  block.projected_rows = 100;
  block.projected_bytes = 8;
  auto late = OptimizeDistributedReduction(in, 2, spec, {NamedExpression("k")});

  ASSERT_TRUE(late.HasValue());
  EXPECT_EQ(late.Value().rule, "partitioned-project");
  EXPECT_EQ(late.Value().reduction, Reduction::kFinal);
  ASSERT_TRUE(large.HasValue());
  ASSERT_TRUE(other.HasValue());
  ASSERT_TRUE(nested.HasValue());
  ASSERT_TRUE(many.HasValue());
  EXPECT_EQ(large.Value().owner, 1U);
  EXPECT_EQ(other.Value().owner, 0U);
  EXPECT_EQ(large.Value().network_bytes, 160);
  EXPECT_EQ(nested.Value().rule, "snapshot-local");
  EXPECT_EQ(many.Value().rule, "snapshot-local");
}

TEST(CascadesTest, DistributedGroupsAtLiveJoinBoundary) {
  DistributedStage job;
  job.ranks = 4;
  job.aggregates = 1;
  job.aggregate_operands.emplace();
  job.inputs = {{"a", "id", Distribution::kHash, 100000, 8, 136},
                {"b", "id", Distribution::kHash, 100000, 16, 144},
                {"c", "k", Distribution::kHash, 100000, 8, 136}};
  job.edges = {{0, 1, "id", "id", 100000, 100000}, {1, 2, "k", "k", 4, 100000}};
  PhysicalProperties raw, grouped, carried;
  grouped.bag = BagForm::kGrouped;
  carried.bag = BagForm::kCarried;

  auto early = OptimizeDistributedTree(job);
  job.aggregate_operands.reset();
  auto plain = OptimizeDistributedTree(job);
  job.aggregate_operands.emplace();
  job.aggregate_operands->push_back({ColumnName("a", "id"), 100000});
  auto retained = OptimizeDistributedTree(job);

  EXPECT_NE(raw.Key(), grouped.Key());
  EXPECT_NE(carried.Key(), grouped.Key());
  ASSERT_TRUE(early.HasValue());
  ASSERT_TRUE(plain.HasValue());
  ASSERT_TRUE(retained.HasValue());
  const auto& steps = early.Value().steps;
  ASSERT_EQ(steps.size(), 2U);
  EXPECT_EQ(steps.front().edge, 0U);
  EXPECT_EQ(steps.back().exchange.group_by[0],
            std::vector<ColumnName>({ColumnName("b", "k")}));
  EXPECT_LT(early.Value().cost, plain.Value().cost);
  for (const auto& step : retained.Value().steps)
    for (const auto& keys : step.exchange.group_by) EXPECT_TRUE(keys.empty());
}

TEST(CascadesTest, DistributedBothSidesCanCarryMultiplicities) {
  DistributedStage job;
  job.ranks = 3;
  job.aggregates = 1;
  job.aggregate_operands.emplace();
  job.inputs = {{"a", "k", Distribution::kPartitioned, 100000, 8, 136},
                {"b", "k", Distribution::kPartitioned, 100000, 8, 136}};
  job.edges = {{0, 1, "k", "k", 10, 10}};

  auto result = OptimizeDistributedTree(job);

  ASSERT_TRUE(result.HasValue());
  const auto& keys = result.Value().steps.front().exchange.group_by;
  EXPECT_EQ(keys[0], std::vector<ColumnName>({ColumnName("a", "k")}));
  EXPECT_EQ(keys[1], std::vector<ColumnName>({ColumnName("b", "k")}));
}

TEST(CascadesTest, DistributedAggregatePositionChangesWithJoinCardinality) {
  DistributedStage stage;
  stage.inputs = {{"a", "k", Distribution::kHash, 1, 8, 136},
                  {"b", "k", Distribution::kHash, 1, 8, 136}};
  stage.ranks = 4;
  stage.aggregates = 2;

  auto tiny = OptimizeDistributedJoin(stage);
  for (auto& input : stage.inputs) input.rows = 10000;
  auto large = OptimizeDistributedJoin(stage);

  ASSERT_TRUE(tiny.HasValue());
  ASSERT_TRUE(large.HasValue());
  EXPECT_EQ(tiny.Value().rule, "colocated");
  EXPECT_EQ(tiny.Value().reduction, Reduction::kFinal);
  EXPECT_EQ(large.Value().reduction, Reduction::kPartial);
}

TEST(CascadesTest, DistributedTransferIsCostedAcrossTheTree) {
  DistributedStage stage;
  stage.ranks = 4;
  stage.transfer = TransferMode::kAuto;
  stage.aggregates = 1;
  stage.broadcast_budget = 4096;
  stage.inputs = {{"a", "k", Distribution::kPartitioned, 1000000, 16, 144},
                  {"b", "k", Distribution::kPartitioned, 100, 8, 136}};
  stage.edges = {{0, 1, "k", "k", 1000000, 100}};

  auto forward = OptimizeDistributedTree(stage);
  stage.transfer = TransferMode::kOff;
  auto off = OptimizeDistributedTree(stage);
  stage.transfer = TransferMode::kAuto;
  std::swap(stage.inputs[0], stage.inputs[1]);
  stage.edges[0].left_ndv = 100;
  stage.edges[0].right_ndv = 1000000;
  auto both = OptimizeDistributedTree(stage);
  stage.edges[0].right_ndv = 100;
  auto redundant = OptimizeDistributedTree(stage);

  ASSERT_TRUE(forward.HasValue());
  ASSERT_TRUE(off.HasValue());
  ASSERT_TRUE(both.HasValue());
  ASSERT_TRUE(redundant.HasValue());
  EXPECT_EQ(forward.Value().steps.back().exchange.transfer,
            TransferMode::kForward);
  EXPECT_LT(forward.Value().cost, off.Value().cost);
  EXPECT_EQ(both.Value().steps.back().exchange.transfer, TransferMode::kBoth);
  EXPECT_EQ(redundant.Value().steps.back().exchange.transfer,
            TransferMode::kOff);
}

TEST(CascadesTest, DistributedReductionComparesStateAndWinnerTraffic) {
  DistributedInput input{"t", "k", Distribution::kPartitioned, 1000000, 8, 136};
  ReductionSpec spec{.groups = 10000, .state_bytes = 16, .partitionable = true};
  const std::vector<NamedExpression> targets{NamedExpression("k")};
  auto choose = [&]() {
    return OptimizeDistributedReduction(input, 4, spec, targets);
  };

  auto early = choose();
  spec.groups = input.rows;
  auto late = choose();
  spec.groups = 10000;
  spec.prefix = 1;
  spec.threshold = true;
  auto threshold = choose();
  input.placement = Distribution::kHash;
  auto colocated = choose();
  spec = {.ascending = {true},
          .groups = input.rows,
          .state_bytes = 8,
          .prefix = 5,
          .rows_only = true};
  auto local = choose();
  spec.prefix = 500000;
  auto global = choose();

  ASSERT_TRUE(early.HasValue());
  ASSERT_TRUE(late.HasValue());
  ASSERT_TRUE(threshold.HasValue());
  ASSERT_TRUE(colocated.HasValue());
  ASSERT_TRUE(local.HasValue());
  ASSERT_TRUE(global.HasValue());
  EXPECT_EQ(early.Value().reduction, Reduction::kPartial);
  EXPECT_EQ(late.Value().reduction, Reduction::kFinal);
  EXPECT_EQ(late.Value().motion.front(), Motion::kShuffle);
  EXPECT_EQ(threshold.Value().reduction, Reduction::kThreshold);
  EXPECT_EQ(colocated.Value().motion.front(), Motion::kLocal);
  EXPECT_EQ(local.Value().reduction, Reduction::kLocalTopK);
  EXPECT_EQ(global.Value().reduction, Reduction::kNone);
}

TEST(CascadesTest, DistributedSearchRetainsBothColocatedSubtrees) {
  DistributedStage job;
  job.inputs = {{"a", "k", Distribution::kHash, 10000, 8, 136},
                {"b", "k", Distribution::kHash, 10000, 16, 144},
                {"c", "k", Distribution::kHash, 10000, 16, 144},
                {"d", "k", Distribution::kHash, 10000, 8, 136}};
  job.edges = {{0, 1, "k", "k"}, {1, 2, "other", "other"}, {2, 3, "k", "k"}};
  job.ranks = 4;

  auto result = OptimizeDistributedTree(job);

  ASSERT_TRUE(result.HasValue());
  const auto& steps = result.Value().steps;
  ASSERT_EQ(steps.size(), 3U);
  EXPECT_EQ(steps[0].exchange.rule, "colocated");
  EXPECT_EQ(steps[1].exchange.rule, "colocated");
  EXPECT_EQ(steps[2].edge, 1U);
  EXPECT_EQ(steps[2].exchange.rule, "shuffle");
  EXPECT_DOUBLE_EQ(steps[2].exchange.network_bytes, 360000);
  EXPECT_DOUBLE_EQ(
      result.Value().cost,
      steps[0].exchange.cost + steps[1].exchange.cost + steps[2].exchange.cost);
}

TEST(CascadesTest, DistributedScanChoosesLayoutForLaterEquality) {
  DistributedStage job;
  job.inputs = {{"a", "k", Distribution::kReplicated, 50, 8, 136},
                {"b", "x", Distribution::kHash, 10000, 16, 144},
                {"c", "k", Distribution::kHash, 10000, 8, 136}};
  job.inputs[1].hash_keys = {"x", "y"};
  job.edges = {{0, 1, "k", "x"}, {1, 2, "y", "k"}};
  job.ranks = 3;

  auto result = OptimizeDistributedTree(job);

  ASSERT_TRUE(result.HasValue());
  EXPECT_EQ(result.Value().scan_keys[1], "y");
  for (const auto& step : result.Value().steps)
    EXPECT_DOUBLE_EQ(step.exchange.network_bytes, 0);
}

TEST(CascadesTest, DistributedSearchCostsFutureRepartition) {
  DistributedStage job;
  job.inputs = {{"a", "k", Distribution::kPartitioned, 10000, 8, 136},
                {"b", "k", Distribution::kPartitioned, 1000, 8, 136}};
  job.ranks = 4;
  job.broadcast_budget = 8000;
  auto isolated = OptimizeDistributedJoin(job);
  job.inputs.push_back({"c", "k", Distribution::kPartitioned, 10000, 8, 136});
  job.edges = {{0, 1, "k", "k"}, {1, 2, "k", "k"}};

  auto result = OptimizeDistributedTree(job);

  ASSERT_TRUE(isolated.HasValue());
  EXPECT_EQ(isolated.Value().rule, "broadcast");
  ASSERT_TRUE(result.HasValue());
  const auto& steps = result.Value().steps;
  ASSERT_EQ(steps.size(), 2U);
  EXPECT_EQ(steps.front().exchange.rule, "shuffle");
  EXPECT_DOUBLE_EQ(steps.back().exchange.network_bytes, 60000);
  job.edges[1].left = 2;
  EXPECT_FALSE(OptimizeDistributedTree(job).HasValue());
}

TEST(CascadesTest, DistributedCostsCompareTrafficFanoutAndPlacement) {
  DistributedStage job;
  job.inputs.resize(2);
  job.inputs[0] = {"orders", "cust_id", Distribution::kPartitioned,
                   10000,    24,        152};
  job.inputs[1] = {"customer", "id", Distribution::kPartitioned, 100, 16, 144};
  job.ranks = 4;
  job.broadcast_budget = 1600;

  auto broadcast = OptimizeDistributedJoin(job);
  job.broadcast_budget = 1599;
  auto shuffle = OptimizeDistributedJoin(job);
  job.inputs[0].placement = Distribution::kHash;
  auto one_side = OptimizeDistributedJoin(job);
  job.inputs[1].placement = Distribution::kHash;
  auto colocated = OptimizeDistributedJoin(job);

  ASSERT_TRUE(broadcast.HasValue());
  EXPECT_EQ(broadcast.Value().build, 1U);
  EXPECT_EQ(broadcast.Value().motion[1], Motion::kBroadcast);
  EXPECT_DOUBLE_EQ(broadcast.Value().network_bytes, 4800);
  ASSERT_TRUE(shuffle.HasValue());
  EXPECT_EQ(shuffle.Value().rule, "shuffle");
  EXPECT_DOUBLE_EQ(shuffle.Value().network_bytes, 181200);
  ASSERT_TRUE(one_side.HasValue());
  EXPECT_EQ(one_side.Value().motion[0], Motion::kLocal);
  EXPECT_EQ(one_side.Value().motion[1], Motion::kShuffle);
  EXPECT_DOUBLE_EQ(one_side.Value().network_bytes, 1200);
  ASSERT_TRUE(colocated.HasValue());
  EXPECT_EQ(colocated.Value().rule, "colocated");
  EXPECT_DOUBLE_EQ(colocated.Value().network_bytes, 0);
  EXPECT_LT(colocated.Value().cost, one_side.Value().cost);
}

TEST(CascadesTest, DistributedGatherAndReplicationAreDistinctMemoRequirements) {
  DistributedStage job;
  job.inputs.resize(2);
  job.inputs[0] = {"a", "k", Distribution::kPartitioned, 1000, 8, 136};
  job.inputs[1] = {"b", "k", Distribution::kPartitioned, 1000, 8, 136};
  job.ranks = 3;
  job.broadcast_budget = 1U << 20;
  PhysicalProperties hash, single;
  hash.distribution = Distribution::kHash;
  single.distribution = Distribution::kSingle;

  auto balanced = OptimizeDistributedJoin(job);
  job.stream_cost = 100000;
  auto gather = OptimizeDistributedJoin(job);
  job.inputs[0].placement = Distribution::kReplicated;
  auto local = OptimizeDistributedJoin(job);
  job.ranks = 0;

  EXPECT_NE(hash.Key(), single.Key());
  ASSERT_TRUE(balanced.HasValue());
  EXPECT_EQ(balanced.Value().rule, "shuffle");
  ASSERT_TRUE(gather.HasValue());
  EXPECT_EQ(gather.Value().rule, "gather");
  EXPECT_EQ(gather.Value().motion[0], Motion::kGather);
  EXPECT_EQ(gather.Value().motion[1], Motion::kGather);
  ASSERT_TRUE(local.HasValue());
  EXPECT_EQ(local.Value().rule, "colocated");
  EXPECT_EQ(local.Value().build, 0U);
  EXPECT_FALSE(OptimizeDistributedJoin(job).HasValue());
}

TEST(CascadesTest, DistributedSupportsCompositeCyclicNonInnerAndReplicated) {
  // 1. Composite keys + K14 HashSpec (permutation-invariant signature).
  DistributedStage comp;
  comp.ranks = 4;
  comp.inputs = {{"a", "k1", Distribution::kPartitioned, 10000, 16, 144},
                 {"b", "k1", Distribution::kPartitioned, 10000, 16, 144}};
  comp.edges = {{0, 1, "k1", "k1", 1000, 1000, 0, {"k2"}, {"k2"}}};
  auto comp_res = OptimizeDistributedTree(comp);
  ASSERT_TRUE(comp_res.HasValue());
  const auto& cs = comp_res.Value().steps.front().exchange;
  EXPECT_EQ(cs.rule, "shuffle");
  EXPECT_TRUE(cs.hash_spec.signature != 0);
  EXPECT_EQ(cs.hash_spec.radix_bits, HashSpec::kRadixBits);
  EXPECT_EQ(cs.hash_spec.PartitionForHash(0xABCD000000000000ULL),
            HashSpec::Radix(0xABCD000000000000ULL, HashSpec::kRadixBits) %
                comp.partition_count);

  DistributedStage comp_perm = comp;
  comp_perm.edges = {{0, 1, "k2", "k2", 1000, 1000, 0, {"k1"}, {"k1"}}};
  auto comp_perm_res = OptimizeDistributedTree(comp_perm);
  ASSERT_TRUE(comp_perm_res.HasValue());
  EXPECT_TRUE(cs.hash_spec.CompatibleWith(
      comp_perm_res.Value().steps.front().exchange.hash_spec));

  // 2. Cyclic triangle (3 tables, 3 edges) covers all 3 edges across 2 cuts.
  DistributedStage tri;
  tri.ranks = 4;
  tri.inputs = {{"a", "x", Distribution::kPartitioned, 10000, 8, 136},
                {"b", "x", Distribution::kPartitioned, 10000, 8, 136},
                {"c", "y", Distribution::kPartitioned, 10000, 8, 136}};
  tri.edges = {{0, 1, "x", "x", 1000, 1000},
               {1, 2, "y", "y", 1000, 1000},
               {0, 2, "z", "z", 1000, 1000}};
  auto tri_res = OptimizeDistributedTree(tri);
  ASSERT_TRUE(tri_res.HasValue());
  size_t tri_covered = 0;
  for (const auto& st : tri_res.Value().steps) {
    tri_covered += 1 + st.extra_edges.size();
  }
  EXPECT_EQ(tri_covered, 3U);

  // 3. Non-inner join placement restrictions.
  DistributedStage lo;
  lo.ranks = 4;
  lo.broadcast_budget = 1U << 20;
  lo.inputs = {{"small_l", "k", Distribution::kPartitioned, 100, 8, 136},
               {"big_r", "k", Distribution::kPartitioned, 100000, 8, 136}};
  lo.edges = {{0, 1, "k", "k", 100, 10000, 0, {}, {}, JoinKind::kLeftOuter}};
  auto lo_res = OptimizeDistributedJoin(lo);
  ASSERT_TRUE(lo_res.HasValue());
  EXPECT_NE(lo_res.Value().motion[0], Motion::kBroadcast);
  EXPECT_EQ(lo_res.Value().kind, JoinKind::kLeftOuter);

  DistributedStage ro = lo;
  std::swap(ro.inputs[0], ro.inputs[1]);
  ro.edges = {{0, 1, "k", "k", 10000, 100, 0, {}, {}, JoinKind::kRightOuter}};
  auto ro_res = OptimizeDistributedJoin(ro);
  ASSERT_TRUE(ro_res.HasValue());
  EXPECT_NE(ro_res.Value().motion[1], Motion::kBroadcast);

  DistributedStage fo = lo;
  fo.broadcast_budget = 10000;
  fo.inputs[1].rows = 1000;
  fo.edges = {{0, 1, "k", "k", 100, 1000, 0, {}, {}, JoinKind::kFullOuter}};
  auto fo_res = OptimizeDistributedJoin(fo);
  ASSERT_TRUE(fo_res.HasValue());
  EXPECT_FALSE((fo_res.Value().motion[0] == Motion::kBroadcast) ^
               (fo_res.Value().motion[1] == Motion::kBroadcast));

  DistributedStage semi = lo;
  semi.edges = {{0, 1, "k", "k", 100, 10000, 0, {}, {}, JoinKind::kSemi}};
  auto semi_res = OptimizeDistributedJoin(semi);
  ASSERT_TRUE(semi_res.HasValue());
  EXPECT_NE(semi_res.Value().motion[0], Motion::kBroadcast);

  DistributedStage xjoin;
  xjoin.ranks = 4;
  xjoin.broadcast_budget = 1U << 20;
  xjoin.inputs = {{"a", "k", Distribution::kPartitioned, 1000, 8, 136},
                  {"b", "k", Distribution::kPartitioned, 10, 8, 136}};
  xjoin.edges = {{0, 1, "", "", 0, 0, 0, {}, {}, JoinKind::kInner}};
  auto x_res = OptimizeDistributedJoin(xjoin);
  ASSERT_TRUE(x_res.HasValue());
  EXPECT_NE(x_res.Value().rule, "shuffle");

  // 4. Replicated x Replicated stays local with 0 network bytes.
  DistributedStage rr;
  rr.ranks = 4;
  rr.inputs = {{"r1", "k", Distribution::kReplicated, 500, 8, 136},
               {"r2", "k", Distribution::kReplicated, 500, 8, 136}};
  rr.edges = {{0, 1, "k", "k", 500, 500, 0, {}, {}, JoinKind::kFullOuter}};
  auto rr_res = OptimizeDistributedJoin(rr);
  ASSERT_TRUE(rr_res.HasValue());
  EXPECT_EQ(rr_res.Value().output, Distribution::kReplicated);
  EXPECT_DOUBLE_EQ(rr_res.Value().network_bytes, 0.0);
  EXPECT_EQ(rr_res.Value().motion[0], Motion::kLocal);
  EXPECT_EQ(rr_res.Value().motion[1], Motion::kLocal);
}

TEST(CascadesTest, DistributedNetworkByteFactorAndMainMemoAndOver64Tables) {
  // 1. network_byte_factor scales byte cost while keeping raw bytes unscaled.
  DistributedStage s;
  s.ranks = 4;
  s.inputs = {{"a", "k", Distribution::kPartitioned, 10000, 8, 136},
              {"b", "k", Distribution::kPartitioned, 10000, 8, 136}};
  auto f1 = OptimizeDistributedJoin(s);
  s.network_byte_factor = 4.0;
  auto f4 = OptimizeDistributedJoin(s);
  ASSERT_TRUE(f1.HasValue());
  ASSERT_TRUE(f4.HasValue());
  EXPECT_DOUBLE_EQ(f1.Value().network_bytes, f4.Value().network_bytes);
  EXPECT_GT(f4.Value().cost, f1.Value().cost);
  s.network_byte_factor = -1.0;
  EXPECT_FALSE(OptimizeDistributedJoin(s).HasValue());

  // 2. Main-Memo integration via OptimizeDistributedInMemo.
  Memo memo;
  auto eq = BinaryExpressionExp(ColumnValueExp(ColumnName("a", "k")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("b", "k")));
  ASSIGN_OR_ASSERT_FAIL(GroupId, root,
                        memo.TryBuild({"a", "b"}, {{eq, {"a", "b"}}}));
  DistributedStage in_memo;
  in_memo.ranks = 4;
  in_memo.inputs = {{"a", "k", Distribution::kHash, 5000, 8, 136},
                    {"b", "k", Distribution::kHash, 5000, 8, 136}};
  in_memo.edges = {{0, 1, "k", "k", 1000, 1000}};
  auto im_res = OptimizeDistributedInMemo(std::move(memo), root, in_memo, {});
  ASSERT_TRUE(im_res.HasValue());
  EXPECT_EQ(im_res.Value().steps.size(), 1U);
  EXPECT_EQ(im_res.Value().steps.front().exchange.rule, "colocated");

  // 3. >64 tables (no 64-table cap).
  constexpr size_t kTables = 70;
  DistributedStage large;
  large.ranks = 4;
  large.inputs.reserve(kTables);
  large.edges.reserve(kTables - 1);
  for (size_t i = 0; i < kTables; ++i) {
    large.inputs.push_back(
        {"t" + std::to_string(i), "k", Distribution::kHash, 1000, 8, 136});
    if (i > 0) {
      large.edges.push_back({i - 1, i, "k", "k", 100, 100});
    }
  }
  auto large_res = OptimizeDistributedTree(large);
  ASSERT_TRUE(large_res.HasValue());
  EXPECT_EQ(large_res.Value().steps.size(), kTables - 1);

  // 4. Empty extra keys rejected.
  DistributedStage bad_comp;
  bad_comp.ranks = 4;
  bad_comp.inputs = {{"a", "k1", Distribution::kPartitioned, 100, 8, 136},
                     {"b", "k1", Distribution::kPartitioned, 100, 8, 136}};
  bad_comp.edges = {{0, 1, "k1", "k1", 10, 10, 0, {""}, {"k2"}}};
  EXPECT_FALSE(OptimizeDistributedTree(bad_comp).HasValue());
  bad_comp.edges = {{0, 1, "", "", 0, 0, 0, {"k2"}, {"k2"}}};
  EXPECT_FALSE(OptimizeDistributedTree(bad_comp).HasValue());

  // 5. OptimizeDistributedInMemo handles canonical non-inner LogicalOperators
  //    (kOuterJoin, kSemiJoin, kCrossJoin) and commuted LEFT OUTER cuts.
  {
    Memo om;
    ASSERT_TRUE(om.RegisterBaseRelation("l"));
    ASSERT_TRUE(om.RegisterBaseRelation("r"));
    ASSIGN_OR_ASSERT_FAIL(GroupId, lg, om.TryEnsureGroup({"l"}));
    ASSIGN_OR_ASSERT_FAIL(GroupId, rg, om.TryEnsureGroup({"r"}));
    GroupId jg = om.EnsureDerivedGroup({"l", "r"}, "outer");
    auto pred = BinaryExpressionExp(ColumnValueExp(ColumnName("l", "k")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("r", "k")));
    ASSERT_TRUE(
        om.TryAddExpression(
              jg, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                    .children = {lg, rg},
                                    .predicate = pred,
                                    .join_type = 0})
            .Value());
    DistributedStage os;
    os.ranks = 4;
    os.inputs = {{"l", "k", Distribution::kPartitioned, 10000, 8, 136},
                 {"r", "k", Distribution::kPartitioned, 100, 8, 136}};
    os.edges = {{0, 1, "k", "k", 1000, 100, 0, {}, {}, JoinKind::kLeftOuter}};
    auto ores = OptimizeDistributedInMemo(std::move(om), jg, os, {});
    ASSERT_TRUE(ores.HasValue());
    EXPECT_EQ(ores.Value().steps.front().exchange.kind, JoinKind::kLeftOuter);
    EXPECT_NE(ores.Value().steps.front().exchange.motion[0],
              Motion::kBroadcast);
  }
  {
    // Commuted LEFT OUTER cut (children in Memo ordered (r, l), edge is l->r).
    Memo cm;
    ASSERT_TRUE(cm.RegisterBaseRelation("l"));
    ASSERT_TRUE(cm.RegisterBaseRelation("r"));
    ASSIGN_OR_ASSERT_FAIL(GroupId, lg, cm.TryEnsureGroup({"l"}));
    ASSIGN_OR_ASSERT_FAIL(GroupId, rg, cm.TryEnsureGroup({"r"}));
    GroupId jg = cm.EnsureDerivedGroup({"l", "r"}, "rev_outer");
    auto pred = BinaryExpressionExp(ColumnValueExp(ColumnName("l", "k")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("r", "k")));
    ASSERT_TRUE(
        cm.TryAddExpression(
              jg, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                    .children = {rg, lg},
                                    .predicate = pred,
                                    .join_type = 1})
            .Value());
    DistributedStage cs;
    cs.ranks = 4;
    cs.broadcast_budget = 1U << 20;
    cs.inputs = {{"l", "k", Distribution::kPartitioned, 10000, 8, 136},
                 {"r", "k", Distribution::kPartitioned, 100, 8, 136}};
    cs.edges = {{0, 1, "k", "k", 10000, 100, 0, {}, {}, JoinKind::kLeftOuter}};
    auto cres = OptimizeDistributedInMemo(std::move(cm), jg, cs, {});
    ASSERT_TRUE(cres.HasValue());
    EXPECT_EQ(cres.Value().steps.front().exchange.kind, JoinKind::kLeftOuter);
    EXPECT_EQ(cres.Value().steps.front().exchange.motion[1],
              Motion::kBroadcast);
    EXPECT_NE(cres.Value().steps.front().exchange.motion[0],
              Motion::kBroadcast);
  }
  {
    Memo sm;
    ASSERT_TRUE(sm.RegisterBaseRelation("l"));
    ASSERT_TRUE(sm.RegisterBaseRelation("r"));
    ASSIGN_OR_ASSERT_FAIL(GroupId, lg, sm.TryEnsureGroup({"l"}));
    ASSIGN_OR_ASSERT_FAIL(GroupId, rg, sm.TryEnsureGroup({"r"}));
    GroupId jg = sm.EnsureDerivedGroup({"l", "r"}, "semi");
    auto pred = BinaryExpressionExp(ColumnValueExp(ColumnName("l", "k")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("r", "k")));
    ASSERT_TRUE(
        sm.TryAddExpression(
              jg, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                    .children = {lg, rg},
                                    .predicate = pred})
            .Value());
    DistributedStage ss;
    ss.ranks = 4;
    ss.inputs = {{"l", "k", Distribution::kPartitioned, 1000, 8, 136},
                 {"r", "k", Distribution::kPartitioned, 1000, 8, 136}};
    ss.edges = {{0, 1, "k", "k", 100, 100, 0, {}, {}, JoinKind::kSemi}};
    auto sres = OptimizeDistributedInMemo(std::move(sm), jg, ss, {});
    ASSERT_TRUE(sres.HasValue());
    EXPECT_EQ(sres.Value().steps.front().exchange.kind, JoinKind::kSemi);
  }
  {
    Memo xm;
    ASSERT_TRUE(xm.RegisterBaseRelation("l"));
    ASSERT_TRUE(xm.RegisterBaseRelation("r"));
    ASSIGN_OR_ASSERT_FAIL(GroupId, lg, xm.TryEnsureGroup({"l"}));
    ASSIGN_OR_ASSERT_FAIL(GroupId, rg, xm.TryEnsureGroup({"r"}));
    GroupId jg = xm.EnsureDerivedGroup({"l", "r"}, "cross");
    ASSERT_TRUE(
        xm.TryAddExpression(
              jg, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                                    .children = {lg, rg}})
            .Value());
    DistributedStage xs;
    xs.ranks = 4;
    xs.broadcast_budget = 1U << 20;
    xs.inputs = {{"l", "k", Distribution::kPartitioned, 1000, 8, 136},
                 {"r", "k", Distribution::kPartitioned, 10, 8, 136}};
    xs.edges = {{0, 1, "", "", 0, 0, 0, {}, {}, JoinKind::kInner}};
    auto xres = OptimizeDistributedInMemo(std::move(xm), jg, xs, {});
    ASSERT_TRUE(xres.HasValue());
    EXPECT_NE(xres.Value().steps.front().exchange.rule, "shuffle");
  }

  // 6. Joint distribution + ordering search in the main Memo: required sort
  //    order composes with colocated and shuffled joins, network exchange
  //    breaks order (forcing sort enforcer cost), and EmitSteps unwraps
  //    SortPlan cleanly.
  {
    auto build_two_way = [&]() {
      Memo jm;
      auto pred = BinaryExpressionExp(ColumnValueExp(ColumnName("a", "k")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("b", "k")));
      GroupId r = jm.TryBuild({"a", "b"}, {{pred, {"a", "b"}}}).Value();
      return std::pair{std::move(jm), r};
    };
    DistributedStage coloc;
    coloc.ranks = 4;
    coloc.inputs = {{"a", "k", Distribution::kHash, 4000, 8, 136},
                    {"b", "k", Distribution::kHash, 4000, 8, 136}};
    coloc.edges = {{0, 1, "k", "k", 1000, 1000}};

    PhysicalProperties ord_req;
    ord_req.ordering = {ColumnName("a", "k")};
    ord_req.sort_ascending = {true};
    ord_req.sort_nulls_first = {true};
    ord_req.ordering_required = true;

    auto [m_unord, r_unord] = build_two_way();
    auto unord_res =
        OptimizeDistributedInMemo(std::move(m_unord), r_unord, coloc, {});
    ASSERT_TRUE(unord_res.HasValue()) << unord_res.GetStatus();
    auto [m_ord, r_ord] = build_two_way();
    auto ord_res =
        OptimizeDistributedInMemo(std::move(m_ord), r_ord, coloc, ord_req);
    ASSERT_TRUE(ord_res.HasValue()) << ord_res.GetStatus();
    EXPECT_EQ(ord_res.Value().steps.size(), 1U);
    EXPECT_EQ(ord_res.Value().steps.front().exchange.rule, "colocated");
    EXPECT_GT(ord_res.Value().cost, unord_res.Value().cost);

    // Shuffled join + required ordering: Exchange(shuffle) breaks order and
    // incurs post-exchange sort enforcement cost.
    DistributedStage shuf;
    shuf.ranks = 4;
    shuf.inputs = {{"a", "x", Distribution::kPartitioned, 5000, 8, 136},
                   {"b", "y", Distribution::kPartitioned, 5000, 8, 136}};
    shuf.edges = {{0, 1, "k", "k", 1000, 1000}};

    auto [ms_unord, rs_unord] = build_two_way();
    auto su_res =
        OptimizeDistributedInMemo(std::move(ms_unord), rs_unord, shuf, {});
    ASSERT_TRUE(su_res.HasValue()) << su_res.GetStatus();
    auto [ms_ord, rs_ord] = build_two_way();
    auto so_res =
        OptimizeDistributedInMemo(std::move(ms_ord), rs_ord, shuf, ord_req);
    ASSERT_TRUE(so_res.HasValue()) << so_res.GetStatus();
    EXPECT_EQ(so_res.Value().steps.size(), 1U);
    EXPECT_EQ(so_res.Value().steps.front().exchange.rule, "shuffle");
    EXPECT_GT(so_res.Value().cost, su_res.Value().cost);
  }
}

TEST(CascadesTest, ReconsidersParentAfterChildAlternativeAppears) {
  Memo memo;
  const auto leaf = memo.Build({"t"});
  const auto child = memo.EnsureDerivedGroup({"t"}, "child");
  memo.AddExpression(child,
                     {.operation = LogicalOperator::kScan, .table = "t"});
  const auto root = memo.EnsureDerivedGroup({"t"}, "root");
  memo.AddExpression(
      root, {.operation = LogicalOperator::kProjection,
             .children = {child},
             .target_list = {NamedExpression("x", ColumnValueExp("t.x"))}});
  RuleSet rules;
  rules.Add(Rule(
      "consume", dsl::Projection(dsl::Selection(dsl::Any())),
      [](const Bindings&, Memo& target, GroupId group,
         const LogicalExpression& expr) {
        target.AddExpression(group, {.operation = LogicalOperator::kLimit,
                                     .children = expr.children,
                                     .limit_count = 1});
      },
      LogicalOperator::kProjection));
  rules.Add(Rule(
      "produce", dsl::Projection(),
      [child, leaf](const Bindings&, Memo& target, GroupId,
                    const LogicalExpression&) {
        target.AddExpression(child,
                             {.operation = LogicalOperator::kSelection,
                              .children = {leaf},
                              .predicate = ConstantValueExp(Value(true))});
      },
      LogicalOperator::kProjection));
  SearchEngine search(std::move(memo), rules);
  search.ExploreForTest(root);
  EXPECT_TRUE(search.AppliedRuleNames().contains("consume"));
  EXPECT_EQ(search.GetMemo().ExpressionCount(root), 2U);
}

TEST(CascadesTest, LargeJoinSeedUsesFilteredRowsAndPreservesConnectivity) {
  Memo memo;
  std::vector<std::string> relations;
  relations.reserve(17);
  std::vector<ConjunctInfo> predicates;
  predicates.reserve(17);
  std::unordered_map<std::string, double> rows;
  for (int i = 0; i < 17; ++i) {
    const std::string name = "t" + std::to_string(i);
    relations.push_back(name);
    rows[name] = i == 16 ? 100000.0 : 10.0;
    if (i > 0) {
      const std::string previous = "t" + std::to_string(i - 1);
      predicates.push_back({BinaryExpressionExp(ColumnValueExp(previous + ".k"),
                                                BinaryOperation::kEquals,
                                                ColumnValueExp(name + ".k")),
                            {previous, name}});
    }
  }
  memo.SetRelationRows(std::move(rows));
  const auto root = memo.Build(relations, predicates);
  const auto& join = memo.Get(root).expressions.front();
  EXPECT_EQ(memo.Get(join.children[0]).relations,
            std::vector<std::string>{"t16"});
  EXPECT_TRUE(
      memo.InducedSubgraphConnected(memo.Get(join.children[1]).rel_bits));
}

TEST(CascadesTest, DefaultRulesEnumerateEquivalentJoinTreesInMemo) {
  Memo memo;
  const GroupId root = memo.Build({"a", "b", "c"});
  SearchEngine search(std::move(memo), RuleSet::Default());

  search.ExploreForTest(root);

  EXPECT_GE(search.GetMemo().ExpressionCount(root), 4);
  EXPECT_GE(search.GetMemo().GroupCount(), 6);
}

TEST(CascadesTest, JoinCommutativityPreservesInheritedPredicate) {
  Memo memo;
  (void)memo.Build({"a", "b"});
  const GroupId a = memo.EnsureGroup({"a"});
  const GroupId b = memo.EnsureGroup({"b"});
  const GroupId group =
      memo.EnsureDerivedGroup({"a", "b"}, "inherited_join_predicate");
  const Expression predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "id")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b", "id")));
  memo.AddExpression(group,
                     LogicalExpression{.operation = LogicalOperator::kJoin,
                                       .children = {a, b},
                                       .predicate = predicate});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(group);

  bool found_commuted = false;
  for (const LogicalExpression& expression :
       search.GetMemo().Get(group).expressions) {
    if (expression.operation != LogicalOperator::kJoin ||
        expression.children.size() != 2 || expression.children[0] != b ||
        expression.children[1] != a) {
      continue;
    }
    found_commuted = true;
    ASSERT_TRUE(expression.predicate.has_value());
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    EXPECT_EQ(expression.predicate.value()->ToString(), predicate->ToString());
  }
  EXPECT_TRUE(found_commuted);
}

TEST(CascadesTest, SubsetRebuildOnlyRefreshesItsOwnScanFilters) {
  const auto predicate = [](const char* relation) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(relation, "id")),
                               BinaryOperation::kEquals,
                               ConstantValueExp(Value(1)));
  };
  Memo memo;
  (void)memo.Build({"a", "b"},
                   {{.conjunct = predicate("a"), .relations = {"a"}},
                    {.conjunct = predicate("b"), .relations = {"b"}}});
  const auto a = memo.EnsureGroup({"a"});
  const auto b = memo.EnsureGroup({"b"});
  ASSERT_TRUE(memo.Get(a).filter);
  const auto original_b = memo.Get(b).filter;
  ASSERT_TRUE(original_b);
  ASSERT_TRUE(memo.TryBuild({"a"}).HasValue());
  EXPECT_FALSE(memo.Get(a).filter);
  EXPECT_EQ(memo.Get(b).filter, original_b);
}

TEST(CascadesTest, NonCanonicalJoinPredicateDoesNotReassociate) {
  const Expression ab_predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "id")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b", "id")));
  const Expression bc_predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("b", "id")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("c", "id")));
  Memo memo;
  (void)memo.Build({"a", "b", "c"},
                   {{.conjunct = ab_predicate, .relations = {"a", "b"}},
                    {.conjunct = bc_predicate, .relations = {"b", "c"}}});
  const GroupId a = memo.EnsureGroup({"a"});
  const GroupId b = memo.EnsureGroup({"b"});
  const GroupId c = memo.EnsureGroup({"c"});
  const GroupId ab = memo.EnsureGroup({"a", "b"});
  const GroupId all =
      memo.EnsureDerivedGroup({"a", "b", "c"}, "partial_join_predicate");
  memo.AddExpression(ab, LogicalExpression{.operation = LogicalOperator::kJoin,
                                           .children = {a, b},
                                           .predicate = ab_predicate});
  memo.AddExpression(all, LogicalExpression{.operation = LogicalOperator::kJoin,
                                            .children = {ab, c},
                                            .predicate = ab_predicate});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(all);

  const Memo& explored = search.GetMemo();
  for (const LogicalExpression& expression : explored.Get(all).expressions) {
    if (expression.operation != LogicalOperator::kJoin ||
        expression.children.size() != 2) {
      continue;
    }
    const std::vector<std::string> left =
        explored.Get(expression.children[0]).relations;
    const std::vector<std::string> right =
        explored.Get(expression.children[1]).relations;
    const bool unsafe_a_bc =
        (left.size() == 1 && left[0] == "a" && right.size() == 2) ||
        (right.size() == 1 && right[0] == "a" && left.size() == 2);
    const bool unsafe_b_ac =
        (left.size() == 1 && left[0] == "b" && right.size() == 2) ||
        (right.size() == 1 && right[0] == "b" && left.size() == 2);
    EXPECT_FALSE(unsafe_a_bc || unsafe_b_ac);
  }
}

TEST(CascadesTest, JoinEnumerationBoundsConnectedJoinClosure) {
  const std::vector<std::string> relations{"t0", "t1", "t2", "t3",
                                           "t4", "t5", "t6", "t7"};
  std::vector<ConjunctInfo> conjuncts;
  conjuncts.reserve(relations.size() - 1);
  for (size_t i = 1; i < relations.size(); ++i) {
    conjuncts.push_back(
        ConjunctInfo{.conjunct = BinaryExpressionExp(
                         ColumnValueExp(ColumnName(relations[i - 1], "id")),
                         BinaryOperation::kEquals,
                         ColumnValueExp(ColumnName(relations[i], "id"))),
                     .relations = {relations[i - 1], relations[i]}});
  }
  Memo memo;
  const GroupId root = memo.Build(relations, conjuncts);
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(root);

  EXPECT_TRUE(search.GetMemo().JoinEnumerationClaimed(root));
  EXPECT_LE(search.GetMemo().ExpressionCount(root), 32U);
}

TEST(CascadesTest, RuleCanBeRemovedWithoutOptimizerChanges) {
  Memo memo;
  const GroupId root = memo.Build({"a", "b", "c"});
  RuleSet rules = RuleSet::Default();
  ASSERT_TRUE(rules.Remove("join_enumeration"));
  EXPECT_TRUE(rules.Contains("join_commutativity"));
  SearchEngine search(std::move(memo), rules);

  search.ExploreForTest(root);

  // Only the original join and its commuted shape remain (no
  // join_to_cross_if_no_predicate in RuleSet::Default()).
  EXPECT_EQ(search.GetMemo().ExpressionCount(root), 2U);
}

TEST(CascadesTest, CustomCppDslRuleCapturesChildGroups) {
  using namespace dsl;
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  bool invoked = false;
  RuleSet rules;
  rules.Add(Rule(
      "observe_join", Join(Scan("left"), Scan("right")),
      [&](const Bindings& bindings, Memo&, GroupId, const LogicalExpression&) {
        invoked = bindings.contains("left") && bindings.contains("right");
      }));
  SearchEngine search(std::move(memo), rules);

  search.ExploreForTest(root);

  EXPECT_TRUE(invoked);
}

TEST(CascadesTest, OuterJoinIsAJoinNodeWithExplicitTypePayload) {
  using namespace dsl;
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  const Group& initial = memo.Get(root);
  ASSERT_EQ(initial.expressions.size(), 1U);
  const GroupId left = initial.expressions[0].children[0];
  const GroupId right = initial.expressions[0].children[1];

  LogicalExpression outer{.operation = LogicalOperator::kOuterJoin,
                          .children = {left, right},
                          .join_type = 2};
  ASSERT_TRUE(memo.AddExpression(root, outer));
  EXPECT_NE(std::ranges::find_if(memo.Get(root).expressions,
                                 [](const LogicalExpression& item) {
                                   return item.operation ==
                                              LogicalOperator::kOuterJoin &&
                                          item.join_type == 2;
                                 }),
            memo.Get(root).expressions.end());

  bool matched = false;
  RuleSet rules;
  rules.Add(Rule(
      "observe_outer", OuterJoin(Scan("left"), Scan("right")),
      [&](const Bindings& bindings, Memo&, GroupId,
          const LogicalExpression& expression) {
        matched = bindings.contains("left") && bindings.contains("right") &&
                  expression.join_type == 2;
      },
      LogicalOperator::kOuterJoin));
  SearchEngine search(std::move(memo), rules);
  search.ExploreForTest(root);
  EXPECT_TRUE(matched);
}

TEST(CascadesTest, ImplementationRulesAreIndependentlyRemovable) {
  using namespace dsl;
  ImplementationRuleSet rules;
  rules.Add(ImplementationRule(
      "full_scan", Scan(),
      [](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
         const std::vector<BestPlan>&, const PhysicalProperties&,
         const RuleContext&) { return std::vector<PlanAlternative>{}; }));

  EXPECT_TRUE(rules.Contains("full_scan"));
  EXPECT_TRUE(rules.Remove("full_scan"));
  EXPECT_FALSE(rules.Contains("full_scan"));
}

TEST(CascadesTest, MemoBuildRejectsDuplicateRelations) {
  // Arrange + Act + Assert: a join graph that repeats a relation cannot form a
  // valid memo group.
  Memo memo;
  EXPECT_FALSE(memo.TryBuild({"a", "a"}).HasValue());
}

TEST(CascadesTest, MemoAddExpressionRejectsScanWithChildren) {
  // Arrange: a single-relation group holds a scan expression.
  Memo memo;
  const GroupId root = memo.Build({"a"});

  // Act + Assert: a scan carrying child groups does not belong to the group.
  const LogicalExpression bad_scan{
      .operation = LogicalOperator::kScan, .children = {root}, .table = "a"};
  EXPECT_FALSE(memo.TryAddExpression(root, bad_scan).HasValue());
  EXPECT_FALSE(memo.AddExpression(root, bad_scan));
}

TEST(CascadesTest, MemoAddExpressionRejectsJoinWithWrongArity) {
  // Arrange: a single-relation group.
  Memo memo;
  const GroupId root = memo.Build({"a"});

  // Act + Assert: a join must have exactly two child groups.
  const LogicalExpression bad_join{.operation = LogicalOperator::kJoin,
                                   .children = {root, root, root}};
  EXPECT_FALSE(memo.TryAddExpression(root, bad_join).HasValue());
  EXPECT_FALSE(memo.AddExpression(root, bad_join));
}

TEST(CascadesTest, MemoAddExpressionRejectsNonEquivalentJoin) {
  // Arrange: build a two-way join so the child groups {a} and {b} are known.
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  const Group& join_group = memo.Get(root);
  ASSERT_EQ(join_group.expressions.size(), 1U);
  const GroupId a_group = join_group.expressions[0].children[0];
  const GroupId b_group = join_group.expressions[0].children[1];

  // Act + Assert: joining {b} with {a} inside the {a} group produces a union
  // that is not equivalent to the target group's relations.
  const LogicalExpression mismatched_join{.operation = LogicalOperator::kJoin,
                                          .children = {b_group, a_group}};
  EXPECT_FALSE(memo.TryAddExpression(a_group, mismatched_join).HasValue());
  EXPECT_FALSE(memo.AddExpression(a_group, mismatched_join));
}

TEST(CascadesTest, PatternChildMismatchFailsToMatch) {
  // Arrange: a rule that requires a SCAN on the join's left child. The
  // enumerated join trees have multi-relation left children whose groups only
  // hold join expressions, so those child patterns must fail to match.
  using namespace dsl;
  Memo memo;
  const GroupId root = memo.Build({"a", "b", "c"});
  RuleSet rules = RuleSet::Default();
  rules.Add(
      Rule("probe_scan_left", Join(Scan("left"), Any("right")),
           [](const Bindings&, Memo&, GroupId, const LogicalExpression&) {}));
  SearchEngine search(std::move(memo), rules);

  // Act: enumerate the join space with the probe rule active.
  search.ExploreForTest(root);

  // Assert: enumeration still produces the full set of equivalent join trees.
  EXPECT_GE(search.GetMemo().ExpressionCount(root), 4U);
}

TEST(CascadesTest, PatternArityMismatchFailsToMatch) {
  // Arrange: a pattern whose children count (1) differs from the arity of a
  // join expression (2) must never match.
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  bool invoked = false;
  RuleSet rules;
  rules.Add(Rule("arity_probe",
                 Pattern::Op(LogicalOperator::kJoin, {Pattern::Any()}),
                 [&](const Bindings&, Memo&, GroupId,
                     const LogicalExpression&) { invoked = true; }));
  SearchEngine search(std::move(memo), rules);

  // Act + Assert: the malformed pattern matches nothing.
  search.ExploreForTest(root);
  EXPECT_FALSE(invoked);
}

TEST(CascadesTest, RuleTargetListPrefiltersOtherOperators) {
  // Arrange: a rule whose body only acts on set-operation expressions, now
  // declaring those roots explicitly. The prefilter must keep it away from
  // scan/join expressions without changing what it does on its roots.
  using namespace dsl;
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  bool invoked_on_join = false;
  RuleSet rules;
  rules.Add(Rule("setop_probe", Pattern::Any(),
                 [&](const Bindings&, Memo&, GroupId,
                     const LogicalExpression&) { invoked_on_join = true; },
                 {LogicalOperator::kUnion, LogicalOperator::kUnionAll,
                  LogicalOperator::kIntersect, LogicalOperator::kExcept}));

  // Act: exploring the two-relation join must not invoke the rule (the memo
  // holds only scan and join expressions), while MayApply stays true for
  // every declared root and false for everything else.
  SearchEngine search(std::move(memo), rules);
  search.ExploreForTest(root);
  EXPECT_FALSE(invoked_on_join);
}

TEST(CascadesTest, OptimizeWithNoImplementationRulesReturnsNoPlan) {
  // Arrange: an empty implementation rule set can implement nothing.
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  SearchEngine search(std::move(memo), RuleSet::Default());
  ImplementationRuleSet implementation_rules;

  // Act: optimize the two-way join with no implementation rules.
  std::optional<BestPlan> plan =
      search.Optimize(root, PhysicalProperties{}, implementation_rules);

  // Assert: no physical plan exists because the child groups produce none.
  EXPECT_FALSE(plan.has_value());
}

TEST(CascadesTest, DummyScanAndValuesHavePhysicalImplementationRules) {
  Memo dummy_memo;
  const GroupId dummy = dummy_memo.EnsureDerivedGroup({}, "dummy");
  ASSERT_TRUE(dummy_memo.AddExpression(
      dummy, LogicalExpression{.operation = LogicalOperator::kDummyScan}));
  SearchEngine dummy_search(std::move(dummy_memo), RuleSet::Default());
  const auto dummy_plan = dummy_search.Optimize(
      dummy, PhysicalProperties{}, tinylamb::DefaultImplementationRules());
  ASSERT_TRUE(dummy_plan.has_value());
  if (!dummy_plan) {
    return;
  }
  EXPECT_NE(dummy_plan->plan->ToString().find("DummyScan"), std::string::npos);

  Memo values_memo;
  const GroupId values = values_memo.EnsureDerivedGroup({}, "values");
  LogicalExpression values_expression;
  values_expression.operation = LogicalOperator::kValues;
  values_expression.output_schema =
      Schema("", {Column("x", ValueType::kInt64)});
  values_expression.values = {Row({Value(1)}), Row({Value(2)})};
  ASSERT_TRUE(values_memo.AddExpression(values, values_expression));
  SearchEngine values_search(std::move(values_memo), RuleSet::Default());
  const auto values_plan = values_search.Optimize(
      values, PhysicalProperties{}, tinylamb::DefaultImplementationRules());
  ASSERT_TRUE(values_plan.has_value());
  if (!values_plan) {
    return;
  }
  EXPECT_NE(values_plan->plan->ToString().find("Values"), std::string::npos);
}

TEST(CascadesTest, OptimizeWithOrderingPropertyKeysOrderingColumns) {
  // Arrange: a physical-properties request carrying an ordering column must be
  // reflected in the per-group cache key.
  Memo memo;
  const GroupId root = memo.Build({"a"});
  SearchEngine search(std::move(memo), RuleSet::Default());
  ImplementationRuleSet implementation_rules;
  PhysicalProperties unordered{};
  unordered.require_row_position = false;
  PhysicalProperties properties{.require_row_position = false,
                                .ordering = {ColumnName("a")}};

  // Act + Assert: ordering columns are reflected in the per-group cache key,
  // and optimization with no implementation rules completes without crashing.
  EXPECT_NE(properties.Key(), unordered.Key());
  std::optional<BestPlan> plan =
      search.Optimize(root, properties, implementation_rules);
  EXPECT_FALSE(plan.has_value());
}

TEST(CascadesTest, AuditDefaultOrderDirectionIsAscendingInMemoKey) {
  PhysicalProperties implicit;
  implicit.ordering = {ColumnName("t.x")};
  PhysicalProperties ascending = implicit;
  ascending.sort_ascending = {true};
  PhysicalProperties descending = implicit;
  descending.sort_ascending = {false};
  EXPECT_EQ(implicit.Key(), ascending.Key());
  EXPECT_NE(implicit.Key(), descending.Key());
}

TEST(CascadesTest, PhysicalPropertiesKeyIncludesNullPlacement) {
  PhysicalProperties base;
  base.ordering = {ColumnName("a", "k")};
  base.sort_ascending = {true};
  base.sort_nulls_first = {std::nullopt};

  PhysicalProperties explicit_first = base;
  explicit_first.sort_nulls_first = {std::optional<bool>(true)};
  PhysicalProperties explicit_last = base;
  explicit_last.sort_nulls_first = {std::optional<bool>(false)};
  PhysicalProperties missing = base;
  missing.sort_nulls_first.clear();

  EXPECT_EQ(base.Key(), explicit_first.Key());
  EXPECT_EQ(base.Key(), missing.Key());
  EXPECT_NE(base.Key(), explicit_last.Key());

  PhysicalProperties desc_missing;
  desc_missing.ordering = {ColumnName("a", "k")};
  desc_missing.sort_ascending = {false};
  PhysicalProperties desc_last = desc_missing;
  desc_last.sort_nulls_first = {std::optional<bool>(false)};
  PhysicalProperties desc_first = desc_missing;
  desc_first.sort_nulls_first = {std::optional<bool>(true)};
  EXPECT_EQ(desc_missing.Key(), desc_last.Key());
  EXPECT_NE(desc_missing.Key(), desc_first.Key());
}

TEST(CascadesTest, PhysicalPropertiesKeysKeepColumnComponentsDistinct) {
  const ColumnName catalog_with_period("catalog.schema", "column");
  const ColumnName name_with_period("catalog", "schema.column");
  const ColumnName unqualified("", "catalog.schema.column");
  PhysicalProperties first;
  PhysicalProperties second;
  PhysicalProperties third;
  first.ordering = {catalog_with_period};
  second.ordering = {name_with_period};
  third.ordering = {unqualified};
  EXPECT_NE(first.Key(), second.Key());
  EXPECT_NE(first.Key(), third.Key());
  EXPECT_NE(second.Key(), third.Key());
}

TEST(CascadesTest, OrderingPenaltyUsesSelectiveJoinOutput) {
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  RuleSet rules;
  SearchEngine search(std::move(memo), rules);
  const ColumnName key("a", "k");
  PhysicalProperties required;
  required.ordering = {key};
  auto source = std::make_shared<ValuesPlan>(
      Schema("a", {Column("k", ValueType::kInt64)}), std::vector<Row>{});
  auto sorted = std::make_shared<SortPlan>(
      source, std::vector<SortKey>{{.expression = ColumnValueExp(key),
                                    .ascending = true,
                                    .nulls_first = std::nullopt,
                                    .collation = Collation::kNone}});
  const auto best = search.Optimize(
      root, required,
      [&](GroupId group, const Memo&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) {
        if (group != root) {
          return std::vector<PlanAlternative>{
              {.plan = source, .estimated_rows = 1000000}};
        }
        return std::vector<PlanAlternative>{
            {.plan = source, .local_cost = 1, .estimated_rows = 10},
            {.plan = sorted, .local_cost = 1000, .estimated_rows = 10}};
      },
      RuleContext{});
  if (!best.has_value()) {
    ADD_FAILURE() << "optimizer produced no best plan";
    return;
  }
  EXPECT_EQ(best.value().plan, source);
}

TEST(CascadesTest, ProvidedSortPropertiesRequireMatchingNullPlacement) {
  const ColumnName column("t", "k");
  auto source = std::make_shared<ValuesPlan>(
      Schema("t", {Column("k", ValueType::kInt64)}), std::vector<Row>{});
  PlanAlternative alternative{
      .plan = std::make_shared<SortPlan>(
          source, std::vector<SortKey>{{.expression = ColumnValueExp(column),
                                        .ascending = true,
                                        .nulls_first = false}})};
  PhysicalProperties required;
  required.ordering = {column};
  required.sort_nulls_first = {true};
  AttachPlanExplainInfo(alternative, required, RuleContext{});
  EXPECT_TRUE(alternative.provided_properties.ordering.empty());
  required.sort_nulls_first = {false};
  AttachPlanExplainInfo(alternative, required, RuleContext{});
  EXPECT_EQ(alternative.provided_properties.ordering, required.ordering);
}

TEST(CascadesTest, ExploreRequeuesGroupTouchedAfterItWasPopped) {
  using namespace dsl;
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId root = memo.EnsureDerivedGroup({"a"}, "requeue");
  const auto selection = [&](int64_t value) {
    return LogicalExpression{.operation = LogicalOperator::kSelection,
                             .children = {scan},
                             .predicate = ConstantValueExp(Value(value))};
  };
  ASSERT_TRUE(memo.AddExpression(root, selection(1)));

  bool observed = false;
  RuleSet rules;
  rules.Add(Rule("produce_late_selection",
                 Pattern::Op(LogicalOperator::kSelection, {Pattern::Any()}),
                 [&](const Bindings&, Memo& mutable_memo, GroupId group,
                     const LogicalExpression& expression) {
                   if (expression.predicate && *expression.predicate &&
                       (*expression.predicate)->Type() ==
                           TypeTag::kConstantValue &&
                       (*expression.predicate)
                               ->AsConstantValue()
                               .GetValue()
                               .value.int_value == 1) {
                     (void)mutable_memo.AddExpression(group, selection(2));
                   }
                 }));
  rules.Add(Rule("observe_late_selection",
                 Pattern::Op(LogicalOperator::kSelection, {Pattern::Any()}),
                 [&](const Bindings&, Memo&, GroupId,
                     const LogicalExpression& expression) {
                   if (expression.predicate && *expression.predicate &&
                       (*expression.predicate)->Type() ==
                           TypeTag::kConstantValue &&
                       (*expression.predicate)
                               ->AsConstantValue()
                               .GetValue()
                               .value.int_value == 2) {
                     observed = true;
                   }
                 }));

  SearchEngine search(std::move(memo), rules);
  search.ExploreForTest(root);

  EXPECT_TRUE(observed);
  EXPECT_GE(search.GetMemo().ExpressionCount(root), 2U);
}

TEST(CascadesTest, MemoBuildAttachesConjunctsToScansAndJoinConditions) {
  // Arrange: one single-relation conjunct and one spanning conjunct.
  Memo memo;
  const GroupId root = memo.Build(
      {"a", "b"},
      {{EqExp("a.x", Value(1)), {"a"}},
       {BinaryExpressionExp(ColumnValueExp("a.y"), BinaryOperation::kEquals,
                            ColumnValueExp("b.z")),
        {"a", "b"}}});

  // Act: locate the scan groups below the initial join.
  const Group& join_group = memo.Get(root);
  ASSERT_EQ(join_group.expressions.size(), 1U);
  const LogicalExpression& join = join_group.expressions.front();
  const Group& left = memo.Get(join.children[0]);
  const Group& right = memo.Get(join.children[1]);

  // Assert: the single-relation conjunct becomes the scan filter of its
  // relation and the spanning conjunct becomes the join condition payload.
  EXPECT_TRUE(left.relations == std::vector<std::string>{"a"});
  ASSERT_TRUE(left.filter);
  EXPECT_EQ(left.filter->TouchedColumns().size(), 1U);
  EXPECT_FALSE(right.filter);
  ASSERT_TRUE(join.predicate);
  if (join.predicate) {  // Re-check so static analysis sees the guard.
    EXPECT_EQ((*join.predicate)->TouchedColumns().size(), 2U);
  }
}

TEST(CascadesTest, PayloadAwareFingerprintKeepsDistinctSelections) {
  // Arrange: two Selections over the same child group differing only in the
  // predicate must not collapse into one memo expression (D1).
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId selection = memo.EnsureDerivedGroup({"a"}, "selection");
  LogicalExpression first;
  first.operation = LogicalOperator::kSelection;
  first.children = {scan};
  first.predicate = EqExp("a.x", Value(1));
  LogicalExpression second = first;
  second.predicate = EqExp("a.x", Value(2));

  // Act + Assert: both expressions coexist in the group.
  EXPECT_TRUE(memo.AddExpression(selection, first));
  EXPECT_TRUE(memo.AddExpression(selection, second));
  EXPECT_EQ(memo.ExpressionCount(selection), 2U);
}

TEST(CascadesTest, StructuralFingerprintSeparatesAggregateFilter) {
  const Expression plain =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("a.x"));
  auto filtered = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                        ColumnValueExp("a.x"));
  filtered->SetWhereFilter(
      BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))));
  LogicalExpression first;
  first.operation = LogicalOperator::kProjection;
  first.target_list = {NamedExpression("v", plain)};
  LogicalExpression second = first;
  second.target_list = {NamedExpression("v", filtered)};
  EXPECT_NE(first.Fingerprint(), second.Fingerprint());
}

TEST(CascadesTest, StructuralFingerprintSeparatesTypedConstants) {
  LogicalExpression integer;
  integer.operation = LogicalOperator::kSelection;
  integer.predicate =
      BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  LogicalExpression real = integer;
  real.predicate =
      BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1.0)));
  EXPECT_NE(integer.Fingerprint(), real.Fingerprint());
}

TEST(CascadesTest, StructuralFingerprintKeepsExactScalarEncoding) {
  const auto identity = [](const Value& value) {
    LogicalExpression expression;
    expression.operation = LogicalOperator::kProjection;
    expression.target_list = {NamedExpression("v", ConstantValueExp(value))};
    return expression.Fingerprint();
  };
  const auto minimum = identity(Value(std::numeric_limits<int64_t>::min()));
  EXPECT_NE(minimum.find("-9223372036854775808"), std::string::npos);
  EXPECT_NE(minimum.find("#t:1:v=e"), std::string::npos);
  const auto maximum = identity(Value(std::numeric_limits<int64_t>::max()));
  EXPECT_NE(maximum.find("9223372036854775807"), std::string::npos);
  EXPECT_NE(minimum, maximum);
  EXPECT_EQ(minimum, identity(Value(std::numeric_limits<int64_t>::min())));
  const std::string embedded("x:;\0y", 5);
  EXPECT_NE(identity(Value(std::string(embedded))).find(embedded),
            std::string::npos);
  EXPECT_NE(identity(Value(std::string(embedded))), identity(Value("x:;")));
  EXPECT_NE(identity(Value()), identity(Value("")));
  EXPECT_NE(identity(Value(0.0)), identity(Value(-0.0)));
  EXPECT_NE(identity(Value::Array({Value(1), Value()}, "INT64")),
            identity(Value::Array({Value(1), Value()}, "DOUBLE")));
}

TEST(CascadesTest, MemoAddExpressionValidatesSingleChildOperators) {
  // Arrange: a scan group, its derived group, and a two-relation group.
  Memo memo;
  const GroupId join_root = memo.Build({"a", "b"});
  const GroupId scan = memo.EnsureGroup({"a"});
  const GroupId derived = memo.EnsureDerivedGroup({"a"}, "selection");

  // Act + Assert: a Selection must carry a predicate...
  LogicalExpression no_predicate;
  no_predicate.operation = LogicalOperator::kSelection;
  no_predicate.children = {scan};
  EXPECT_FALSE(memo.TryAddExpression(derived, no_predicate).HasValue());
  EXPECT_FALSE(memo.AddExpression(derived, no_predicate));
  // ...and must preserve the group's relation set.
  LogicalExpression wrong_relations;
  wrong_relations.operation = LogicalOperator::kSelection;
  wrong_relations.children = {join_root};
  wrong_relations.predicate = EqExp("a.x", Value(1));
  EXPECT_FALSE(memo.TryAddExpression(derived, wrong_relations).HasValue());
  EXPECT_FALSE(memo.AddExpression(derived, wrong_relations));
  // Projections need a target list.
  LogicalExpression no_targets;
  no_targets.operation = LogicalOperator::kProjection;
  no_targets.children = {scan};
  EXPECT_FALSE(memo.TryAddExpression(derived, no_targets).HasValue());
  EXPECT_FALSE(memo.AddExpression(derived, no_targets));
}

TEST(CascadesTest, SelectionWithinPatternMatchesOnlyCoveredPredicates) {
  // Arrange: a Selection over a scan group whose predicate stays inside the
  // child relations, and one that does not.
  using namespace dsl;
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId derived = memo.EnsureDerivedGroup({"a"}, "selection");
  LogicalExpression inside;
  inside.operation = LogicalOperator::kSelection;
  inside.children = {scan};
  inside.predicate = EqExp("a.x", Value(1));
  ASSERT_TRUE(memo.AddExpression(derived, inside));
  LogicalExpression outside;
  outside.operation = LogicalOperator::kSelection;
  outside.children = {scan};
  outside.predicate = EqExp("b.z", Value(1));
  ASSERT_TRUE(memo.AddExpression(derived, outside));

  const Pattern pattern = SelectionWithin(0, Scan("scan"), "sel");
  Bindings bindings;

  // Act + Assert: only the covered predicate matches.
  EXPECT_TRUE(pattern.Match(memo, derived, inside, &bindings));
  EXPECT_FALSE(pattern.Match(memo, derived, outside, &bindings));
}

TEST(CascadesTest, PushSelectionIntoScanAnnotatesGroupFilter) {
  // Arrange: a Selection over a scan group; Stage 1b RBO pushes it into a
  // fresh derived scan group's filter without mutating the shared base scan.
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId selection = memo.EnsureDerivedGroup({"a"}, "selection");
  LogicalExpression expression;
  expression.operation = LogicalOperator::kSelection;
  expression.children = {scan};
  expression.predicate = EqExp("a.x", Value(1));
  ASSERT_TRUE(memo.AddExpression(selection, expression));

  // Act
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, selection);

  // Assert: the result owns its scan filter; the shared input stays unchanged.
  EXPECT_TRUE(RboPassFired(norm, "push_filter_to_scan"));
  EXPECT_FALSE(memo.Get(scan).filter);
  ASSERT_TRUE(memo.Get(norm.root).filter);
  EXPECT_EQ(memo.Get(norm.root).filter->ToString(),
            EqExp("a.x", Value(1))->ToString());
}

TEST(CascadesTest, MergeSelectionsCollapsesSelectionChain) {
  // Arrange: Selection(p2) over a group whose expression is Selection(p1).
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId inner = memo.EnsureDerivedGroup({"a"}, "selection");
  LogicalExpression first;
  first.operation = LogicalOperator::kSelection;
  first.children = {scan};
  first.predicate = EqExp("a.x", Value(1));
  ASSERT_TRUE(memo.AddExpression(inner, first));
  const GroupId outer = memo.EnsureDerivedGroup({"a"}, "selection2");
  LogicalExpression second;
  second.operation = LogicalOperator::kSelection;
  second.children = {inner};
  second.predicate = EqExp("a.y", Value(2));
  ASSERT_TRUE(memo.AddExpression(outer, second));
  normalize::RboOptions opts;
  opts.disabled_passes = {"push_filter_to_scan"};

  // Act
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer, opts);

  // Assert: the normalized root holds a single merged Selection over scan.
  EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));
  const Group& group = memo.Get(norm.root);
  ASSERT_EQ(group.expressions.size(), 1U);
  const LogicalExpression& merged = group.expressions.front();
  EXPECT_EQ(merged.operation, LogicalOperator::kSelection);
  EXPECT_TRUE(merged.children == std::vector<GroupId>{scan});
  ASSERT_TRUE(merged.predicate.has_value());
  EXPECT_EQ(SplitConjuncts(*merged.predicate).size(), 2U);
}

TEST(CascadesTest, ScanFilterOrdersCheapConjunctsBeforeLike) {
  // Arrange: one relation carries a LIKE (per-row pattern match) and a literal
  // comparison. Canonical order used to be plain ToString() order, which put
  // "a.x LIKE ..." (x < z) ahead of "a.z = 1" and paid the pattern match on
  // rows the comparison would have rejected.
  const Schema schema("a", {Column(ColumnName("a", "x"), ValueType::kVarChar),
                            Column(ColumnName("a", "z"), ValueType::kInt64),
                            Column(ColumnName("b", "y"), ValueType::kVarChar)});
  const ScopedActiveRewriteSchema schema_guard(&schema);
  Memo memo;
  const GroupId root = memo.Build(
      {"a", "b"},
      {{BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kLike,
                            ConstantValueExp(Value(std::string("abc%")))),
        {"a"}},
       {EqExp("a.z", Value(int64_t{1})), {"a"}},
       {BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kEquals,
                            ColumnValueExp("b.y")),
        {"a", "b"}}});

  // Act: memo construction merges the single-relation conjuncts into the scan.
  const Group& scan = memo.Get(memo.EnsureGroup({"a"}));

  // Assert: the cheap comparison is evaluated first, LIKE last; the spanning
  // conjunct still belongs to the join above.
  ASSERT_TRUE(scan.filter);
  const std::string text = scan.filter->ToString();
  EXPECT_NE(text.find("a.z = 1"), std::string::npos) << text;
  EXPECT_NE(text.find("a.x LIKE"), std::string::npos) << text;
  EXPECT_LT(text.find("a.z = 1"), text.find("a.x LIKE")) << text;
  EXPECT_FALSE(memo.Get(root).filter) << "spanning conjunct leaked into a scan";
}

TEST(CascadesTest, PushSelectionThroughJoinMovesSingleRelationConjuncts) {
  // Arrange: a hand-built memo (no build-time distribution) where a
  // Selection over the join root mixes a single-relation conjunct with a
  // spanning one.
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  memo.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64),
                                           Column("y", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("z", ValueType::kInt64)})}});
  const GroupId base_a = memo.EnsureGroup({"a"});
  const GroupId selection = memo.EnsureDerivedGroup({"a", "b"}, "selection");
  const Expression spanning = BinaryExpressionExp(
      ColumnValueExp("a.y"), BinaryOperation::kEquals, ColumnValueExp("b.z"));
  LogicalExpression expression;
  expression.operation = LogicalOperator::kSelection;
  expression.children = {root};
  expression.predicate = BinaryExpressionExp(EqExp("a.x", Value(1)),
                                             BinaryOperation::kAnd, spanning);
  ASSERT_TRUE(memo.AddExpression(selection, expression));

  // Act
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, selection);

  // Assert: the single-relation conjunct reached a fresh derived scan filter of
  // a without mutating the shared base scan; the spanning conjunct stays above
  // the scans as the sole remaining predicate.
  EXPECT_TRUE(RboPassFired(norm, "push_filter_to_scan"));
  EXPECT_FALSE(memo.Get(base_a).filter);
  bool found_filter = false;
  bool found_spanning = false;
  std::vector<GroupId> stack{norm.root};
  while (!stack.empty()) {
    const Group& candidate = memo.Get(stack.back());
    stack.pop_back();
    if (candidate.relations == std::vector<std::string>{"a"} &&
        candidate.filter) {
      EXPECT_EQ(candidate.filter->ToString(),
                EqExp("a.x", Value(1))->ToString());
      found_filter = true;
    }
    if (candidate.relations == std::vector<std::string>{"b"}) {
      EXPECT_FALSE(candidate.filter);
    }
    for (const LogicalExpression& expr : candidate.expressions) {
      if ((expr.operation == LogicalOperator::kSelection ||
           expr.operation == LogicalOperator::kJoin) &&
          expr.predicate && *expr.predicate &&
          (*expr.predicate)->ToString() == spanning->ToString()) {
        found_spanning = true;
      }
      for (GroupId child : expr.children) {
        stack.push_back(child);
      }
    }
  }
  EXPECT_TRUE(found_filter);
  EXPECT_TRUE(found_spanning);
}

TEST(CascadesTest, JoinEnumerationPrunesDisconnectedBipartitions) {
  // In the chain a-b-c, the proposed child {a,c} is disconnected.
  std::vector<ConjunctInfo> conjuncts{
      {BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kEquals,
                           ColumnValueExp("b.y")),
       {"a", "b"}},
      {BinaryExpressionExp(ColumnValueExp("b.y"), BinaryOperation::kEquals,
                           ColumnValueExp("c.z")),
       {"b", "c"}}};
  Memo pruned;
  const GroupId pruned_root = pruned.Build({"a", "b", "c"}, conjuncts);
  Memo exhaustive;
  const GroupId exhaustive_root = exhaustive.Build({"a", "b", "c"});
  RuleSet rules = RuleSet::Default();
  SearchEngine pruned_search(std::move(pruned), rules);
  SearchEngine exhaustive_search(std::move(exhaustive), rules);

  // Act
  pruned_search.ExploreForTest(pruned_root);
  exhaustive_search.ExploreForTest(exhaustive_root);

  auto has_disconnected_child = [](const Memo& memo, GroupId root) {
    for (const auto& expr : memo.Get(root).expressions) {
      for (const auto child : expr.children) {
        if (memo.Get(child).relations == std::vector<std::string>{"a", "c"}) {
          return true;
        }
      }
    }
    return false;
  };
  EXPECT_FALSE(has_disconnected_child(pruned_search.GetMemo(), pruned_root));
  EXPECT_TRUE(
      has_disconnected_child(exhaustive_search.GetMemo(), exhaustive_root));
  EXPECT_LT(
      pruned_search.GetMemo().Get(pruned_root).expressions.size(),
      exhaustive_search.GetMemo().Get(exhaustive_root).expressions.size());
}

TEST(CascadesTest, JoinEnumerationKeepsChainSplitsConnected) {
  // A chain a-b-c-d-e-f has only n-1 csg-cmp cuts. Enumeration emits those
  // once per group; commutativity mirrors them. Cross-product bipartitions
  // such as {a,c}|{b,d,e,f} stay out of the root.
  std::vector<ConjunctInfo> conjuncts;
  const std::vector<std::string> relations = {"a", "b", "c", "d", "e", "f"};
  for (size_t i = 0; i + 1 < relations.size(); ++i) {
    conjuncts.push_back(
        {BinaryExpressionExp(ColumnValueExp(relations[i] + ".x"),
                             BinaryOperation::kEquals,
                             ColumnValueExp(relations[i + 1] + ".x")),
         {relations[i], relations[i + 1]}});
  }
  Memo memo;
  const GroupId root = memo.Build(relations, conjuncts);
  RuleSet rules = RuleSet::Default();
  SearchEngine search(std::move(memo), rules);

  search.ExploreForTest(root);

  // 5 contiguous cuts, each in both orientations (10 raw joins), plus at most
  // one bloom-probe variant per oriented join (20 total).
  EXPECT_LE(search.GetMemo().ExpressionCount(root), 20U);
  EXPECT_GE(search.GetMemo().ExpressionCount(root), 10U);
  bool saw_disconnected = false;
  bool saw_a_on_left = false;
  bool saw_a_on_right = false;
  const plan_ir::RelBitSet a_bits = search.GetMemo().RelBits({"a"});
  for (const LogicalExpression& expression :
       search.GetMemo().Get(root).expressions) {
    if (expression.operation != LogicalOperator::kJoin ||
        expression.children.size() != 2) {
      continue;
    }
    const plan_ir::RelBitSet& left =
        search.GetMemo().Get(expression.children[0]).rel_bits;
    const plan_ir::RelBitSet& right =
        search.GetMemo().Get(expression.children[1]).rel_bits;
    if (left.Intersects(a_bits)) {
      saw_a_on_left = true;
    }
    if (right.Intersects(a_bits)) {
      saw_a_on_right = true;
    }
    if (!search.GetMemo().InducedSubgraphConnected(left) ||
        !search.GetMemo().InducedSubgraphConnected(right)) {
      saw_disconnected = true;
    }
  }
  EXPECT_FALSE(saw_disconnected);
  EXPECT_TRUE(saw_a_on_left);
  EXPECT_TRUE(saw_a_on_right);
}

TEST(CascadesTest, BushyBipartitionsAppearWithAndWithoutEnumeration) {
  // Arrange: a four-relation chain a-b-c-d. The {a,b}|{c,d} split crosses the
  // b-c conjunct and is connected on both sides, so a complete bushy search
  // must derive it; memo construction only produces a 1+3 split, so the shape
  // cannot come from the initial tree alone.
  std::vector<ConjunctInfo> conjuncts;
  const std::vector<std::string> relations = {"a", "b", "c", "d"};
  for (size_t i = 0; i + 1 < relations.size(); ++i) {
    conjuncts.push_back(
        {BinaryExpressionExp(ColumnValueExp(relations[i] + ".x"),
                             BinaryOperation::kEquals,
                             ColumnValueExp(relations[i + 1] + ".x")),
         {relations[i], relations[i + 1]}});
  }
  const auto saw_bushy_split = [](const Memo& memo, GroupId root) {
    return std::ranges::any_of(
        memo.Get(root).expressions, [&](const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kJoin ||
              expression.children.size() != 2) {
            return false;
          }
          return memo.Get(expression.children[0]).relations.size() >= 2 &&
                 memo.Get(expression.children[1]).relations.size() >= 2;
        });
  };

  // Act + Assert: the full rule set, where join_enumeration claims the group
  // and enumerates the csg-cmp bipartitions directly.
  Memo enumerated;
  const GroupId enumerated_root = enumerated.Build(relations, conjuncts);
  SearchEngine enumerated_search(std::move(enumerated), RuleSet::Default());
  enumerated_search.ExploreForTest(enumerated_root);
  EXPECT_TRUE(saw_bushy_split(enumerated_search.GetMemo(), enumerated_root));

  // With join_enumeration removed (and join_associativity_{left,right}
  // retired), only join_commutativity remains, so no bushy split is emitted.
  Memo rotated;
  const GroupId rotated_root = rotated.Build(relations, conjuncts);
  RuleSet rules = RuleSet::Default();
  ASSERT_TRUE(rules.Remove("join_enumeration"));
  SearchEngine rotated_search(std::move(rotated), rules);
  rotated_search.ExploreForTest(rotated_root);
  EXPECT_FALSE(saw_bushy_split(rotated_search.GetMemo(), rotated_root));
}

TEST(CascadesTest, ExploreConvergesOnWideJoinGraphsWithoutPassCap) {
  // Arrange: an eight-relation join graph exercises worklist-based exploration
  // (DrainTouchedGroups, with no pass cap), which must still converge.
  Memo memo;
  std::vector<std::string> relations;
  relations.reserve(8);
  for (char name = 'a'; name < 'i'; ++name) {
    relations.emplace_back(1, name);
  }
  const GroupId root = memo.Build(relations);
  SearchEngine search(std::move(memo), RuleSet::Default());

  // Act + Assert: exploration terminates and populates the root group.
  search.ExploreForTest(root);
  EXPECT_GT(search.GetMemo().ExpressionCount(root), 0U);
}

TEST(CascadesTest, ExpressionCapDegradesGracefully) {
  // Arrange: six relations enumerate more root expressions than a small
  // per-group cap allows (6 disconnected components emit up to 2^6 - 2 = 62
  // whole-component bipartitions in the root group, exceeding cap 32).
  Memo memo(32);
  std::vector<std::string> relations;
  relations.reserve(6);
  for (char name = 'a'; name < 'g'; ++name) {
    relations.emplace_back(1, name);
  }
  const GroupId root = memo.Build(relations);
  SearchEngine search(std::move(memo), RuleSet::Default());

  // Act + Assert: exploration completes without throwing and reports the
  // degradation instead of growing without bound.
  search.ExploreForTest(root);
  EXPECT_TRUE(search.GetMemo().Degraded());
}

TEST(CascadesTest, ExpressionCapLogsWarningOnce) {
  Memo memo(32);
  std::vector<std::string> relations;
  relations.reserve(6);
  for (char name = 'a'; name < 'g'; ++name) {
    relations.emplace_back(1, name);
  }
  const GroupId root = memo.Build(relations);
  SearchEngine search(std::move(memo), RuleSet::Default());

  testing::internal::CaptureStderr();
  search.ExploreForTest(root);
  const std::string stderr_output = testing::internal::GetCapturedStderr();

  EXPECT_TRUE(search.GetMemo().Degraded());
  const size_t first = stderr_output.find("reached expression cap (32)");
  ASSERT_NE(first, std::string::npos) << stderr_output;
  EXPECT_EQ(stderr_output.find("reached expression cap (32)", first + 1),
            std::string::npos)
      << stderr_output;
}

TEST(CascadesTest, RequiredChildPropertiesDropJoinAndAggregationRequirements) {
  // Arrange: a demanding parent requirement.
  PhysicalProperties required;
  required.require_row_position = true;
  required.ordering = {ColumnName("x")};
  required.limit_hint = 5;

  LogicalExpression join;
  join.operation = LogicalOperator::kJoin;
  LogicalExpression cross_join;
  cross_join.operation = LogicalOperator::kCrossJoin;
  LogicalExpression selection;
  selection.operation = LogicalOperator::kSelection;
  LogicalExpression aggregation;
  aggregation.operation = LogicalOperator::kAggregation;
  LogicalExpression scan;
  scan.operation = LogicalOperator::kScan;

  // Act
  const std::vector<PhysicalProperties> join_children =
      SearchEngine::RequiredChildProperties(join, required);
  const std::vector<PhysicalProperties> cross_join_children =
      SearchEngine::RequiredChildProperties(cross_join, required);
  const std::vector<PhysicalProperties> selection_children =
      SearchEngine::RequiredChildProperties(selection, required);
  const std::vector<PhysicalProperties> aggregation_children =
      SearchEngine::RequiredChildProperties(aggregation, required);
  const std::vector<PhysicalProperties> scan_children =
      SearchEngine::RequiredChildProperties(scan, required);

  // Assert: joins and aggregations drop row-position/ordering requirements;
  // Selection passes row-position and ordering through (with an attenuated
  // limit_hint when non-const predicate is present, or exact when predicate is
  // empty/true); scans have no children.
  EXPECT_EQ(join_children.size(), 2U);
  EXPECT_FALSE(join_children[0].require_row_position);
  EXPECT_TRUE(join_children[0].ordering.empty());
  EXPECT_EQ(join_children[0].limit_hint, 20U);
  EXPECT_EQ(join_children[1].limit_hint, std::numeric_limits<size_t>::max());
  EXPECT_EQ(cross_join_children.size(), 2U);
  EXPECT_FALSE(cross_join_children[0].require_row_position);
  EXPECT_EQ(cross_join_children[0].limit_hint, 5U);
  EXPECT_EQ(cross_join_children[1].limit_hint,
            std::numeric_limits<size_t>::max());
  EXPECT_EQ(selection_children.size(), 1U);
  EXPECT_TRUE(selection_children[0].require_row_position);
  EXPECT_EQ(selection_children[0].ordering.size(), 1U);
  EXPECT_EQ(selection_children[0].limit_hint, 5U);
  EXPECT_EQ(aggregation_children.size(), 1U);
  EXPECT_FALSE(aggregation_children[0].require_row_position);
  EXPECT_TRUE(scan_children.empty());
}

TEST(CascadesTest, TopNPropagatesItsKeysAndLimitToTheChild) {
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId topn = memo.EnsureDerivedGroup({"a"}, "topn");
  LogicalExpression expression;
  expression.operation = LogicalOperator::kTopN;
  expression.children = {scan};
  expression.target_list = {
      NamedExpression("", ColumnValueExp(ColumnName("a", "key")))};
  expression.sort_ascending = {false};
  expression.limit_count = 3;
  expression.limit_offset = 2;
  ASSERT_TRUE(memo.AddExpression(topn, expression));

  PhysicalProperties required;
  required.require_row_position = true;
  required.ordering = {ColumnName("a", "key")};
  required.limit_hint = 5;
  const std::vector<PhysicalProperties> child_requirements =
      SearchEngine::RequiredChildProperties(expression, required);

  ASSERT_EQ(child_requirements.size(), 1U);
  EXPECT_TRUE(child_requirements[0].require_row_position);
  // The TopN's own sort keys are offered to the child as an optional
  // ordering so a scan that delivers them natively wins on cost; the
  // implementation rule then elides the engine-side heap.
  EXPECT_EQ(child_requirements[0].ordering,
            (std::vector<ColumnName>{ColumnName("a", "key")}));
  EXPECT_EQ(child_requirements[0].limit_hint, 5U);
  EXPECT_NE(expression.Fingerprint().find("#l:2,3"), std::string::npos);
}

TEST(CascadesTest, SetOperationValidatesArityRelationsAndDropsProperties) {
  Memo memo;
  const GroupId set = memo.Build({"a", "b"});
  const Group& base = memo.Get(set);
  ASSERT_EQ(base.expressions.size(), 1U);
  const GroupId left = base.expressions.front().children[0];
  const GroupId right = base.expressions.front().children[1];
  LogicalExpression expression;
  expression.operation = LogicalOperator::kUnionAll;
  expression.children = {left, right};
  ASSERT_TRUE(memo.AddExpression(set, expression));

  PhysicalProperties required;
  required.require_row_position = true;
  required.ordering = {ColumnName("a", "key")};
  required.limit_hint = 5;
  const std::vector<PhysicalProperties> children =
      SearchEngine::RequiredChildProperties(expression, required);
  ASSERT_EQ(children.size(), 2U);
  EXPECT_FALSE(children[0].require_row_position);
  EXPECT_TRUE(children[0].ordering.empty());
  EXPECT_EQ(children[0].limit_hint, std::numeric_limits<size_t>::max());

  LogicalExpression invalid = expression;
  invalid.children = {left};
  EXPECT_FALSE(memo.TryAddExpression(set, invalid).HasValue());
  EXPECT_FALSE(memo.AddExpression(set, invalid));
}

TEST(CascadesTest, UnionDistinctRewriteAddsUnionAllAndDistinctAlternative) {
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  const Group& base = memo.Get(root);
  ASSERT_EQ(base.expressions.size(), 1U);
  LogicalExpression union_expression;
  union_expression.operation = LogicalOperator::kUnion;
  union_expression.children = base.expressions.front().children;
  ASSERT_TRUE(memo.AddExpression(root, union_expression));

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(root);

  const Group& explored = search.GetMemo().Get(root);
  EXPECT_TRUE(std::ranges::any_of(
      explored.expressions, [](const LogicalExpression& expression) {
        return expression.operation == LogicalOperator::kDistinct;
      }));
}

TEST(CascadesTest, UnionAllMergeFlattensNestedBranches) {
  Memo memo;
  (void)memo.Build({"a", "b", "c"});
  const GroupId a = memo.EnsureGroup({"a"});
  const GroupId b = memo.EnsureGroup({"b"});
  const GroupId c = memo.EnsureGroup({"c"});
  const GroupId nested = memo.EnsureDerivedGroup({"a", "b"}, "nested-union");
  ASSERT_TRUE(memo.AddExpression(
      nested, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                .children = {a, b}}));
  const GroupId root = memo.EnsureDerivedGroup({"a", "b", "c"}, "outer-union");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                              .children = {nested, c}}));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, root);

  EXPECT_TRUE(RboPassFired(norm, "simplify_setops_unnest_cte"));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(norm.root).expressions, [](const LogicalExpression& expression) {
        return expression.operation == LogicalOperator::kUnionAll &&
               expression.children.size() == 3U;
      }));
}

TEST(CascadesTest, IntersectWithEmptyBranchBecomesEmpty) {
  Memo memo;
  (void)memo.Build({"a", "b"});
  const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "intersect");
  const GroupId left = memo.EnsureGroup({"a"});
  const GroupId empty_branch = memo.EnsureDerivedGroup({"b"}, "empty");
  ASSERT_TRUE(memo.AddExpression(
      empty_branch, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                      .children = {memo.EnsureGroup({"b"})}}));
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kIntersect,
                              .children = {left, empty_branch}}));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, root);

  EXPECT_TRUE(RboPassFired(norm, "simplify_setops_unnest_cte"));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(norm.root).expressions, [](const LogicalExpression& expression) {
        return expression.operation == LogicalOperator::kEmpty &&
               expression.children.size() == 1U;
      }));
}

TEST(CascadesTest, EmptySetOperationBranchesUseIdentityAlternatives) {
  Memo memo;
  (void)memo.Build({"a"});
  const GroupId left = memo.EnsureGroup({"a"});
  const GroupId empty = memo.EnsureDerivedGroup({"a"}, "empty-identity");
  ASSERT_TRUE(memo.AddExpression(
      empty, LogicalExpression{.operation = LogicalOperator::kEmpty,
                               .children = {left}}));

  const GroupId union_all = memo.EnsureDerivedGroup({"a"}, "union-all-empty");
  ASSERT_TRUE(memo.AddExpression(
      union_all, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                   .children = {left, empty}}));
  const GroupId except_all = memo.EnsureDerivedGroup({"a"}, "except-all-empty");
  ASSERT_TRUE(memo.AddExpression(
      except_all, LogicalExpression{.operation = LogicalOperator::kExceptAll,
                                    .children = {left, empty}}));
  const GroupId union_distinct =
      memo.EnsureDerivedGroup({"a"}, "union-distinct-empty");
  ASSERT_TRUE(memo.AddExpression(
      union_distinct, LogicalExpression{.operation = LogicalOperator::kUnion,
                                        .children = {left, empty}}));
  const GroupId except_distinct =
      memo.EnsureDerivedGroup({"a"}, "except-distinct-empty");
  ASSERT_TRUE(memo.AddExpression(
      except_distinct, LogicalExpression{.operation = LogicalOperator::kExcept,
                                         .children = {left, empty}}));

  const normalize::NormalizedMemoRoot union_all_norm = RunRbo(memo, union_all);
  const normalize::NormalizedMemoRoot except_all_norm =
      RunRbo(memo, except_all);
  const normalize::NormalizedMemoRoot union_distinct_norm =
      RunRbo(memo, union_distinct);
  const normalize::NormalizedMemoRoot except_distinct_norm =
      RunRbo(memo, except_distinct);

  EXPECT_TRUE(RboPassFired(union_all_norm, "simplify_setops_unnest_cte"));
  EXPECT_TRUE(RboPassFired(except_all_norm, "simplify_setops_unnest_cte"));
  EXPECT_TRUE(RboPassFired(union_distinct_norm, "simplify_setops_unnest_cte"));
  EXPECT_TRUE(RboPassFired(except_distinct_norm, "simplify_setops_unnest_cte"));
  EXPECT_TRUE(std::ranges::any_of(memo.Get(union_all_norm.root).expressions,
                                  [](const LogicalExpression& candidate) {
                                    return candidate.operation ==
                                           LogicalOperator::kScan;
                                  }));
  EXPECT_TRUE(std::ranges::any_of(memo.Get(except_all_norm.root).expressions,
                                  [](const LogicalExpression& candidate) {
                                    return candidate.operation ==
                                           LogicalOperator::kScan;
                                  }));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(union_distinct_norm.root).expressions,
      [](const LogicalExpression& candidate) {
        return candidate.operation == LogicalOperator::kDistinct;
      }));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(except_distinct_norm.root).expressions,
      [](const LogicalExpression& candidate) {
        return candidate.operation == LogicalOperator::kDistinct;
      }));
}

TEST(CascadesTest, UnionAllCanChooseMergeAppendForRequiredOrdering) {
  Memo memo;
  (void)memo.Build({"left", "right"});
  const Schema schema("", {Column("v", ValueType::kInt64)});
  const GroupId left = memo.EnsureDerivedGroup({"left"}, "values-left");
  const GroupId right = memo.EnsureDerivedGroup({"right"}, "values-right");
  ASSERT_TRUE(memo.AddExpression(
      left, LogicalExpression{.operation = LogicalOperator::kValues,
                              .values = {Row({Value(1)}), Row({Value(3)})},
                              .output_schema = schema}));
  ASSERT_TRUE(memo.AddExpression(
      right, LogicalExpression{.operation = LogicalOperator::kValues,
                               .values = {Row({Value(2)}), Row({Value(4)})},
                               .output_schema = schema}));
  const GroupId root = memo.EnsureDerivedGroup({"left", "right"}, "union");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                              .children = {left, right}}));

  PhysicalProperties required;
  required.ordering = {ColumnName("v")};
  SearchEngine search(std::move(memo), RuleSet::Default());
  const std::optional<BestPlan> best =
      search.Optimize(root, required, tinylamb::DefaultImplementationRules());
  ASSERT_TRUE(best.has_value());
  if (!best) {
    return;
  }
  const auto merged = std::dynamic_pointer_cast<SetOperationPlan>(best->plan);
  ASSERT_TRUE(merged);
  EXPECT_EQ(merged->ToString(), "MergeAppend");
  EXPECT_TRUE(merged->IsOrderedBy({ColumnValueExp("v")}, {true}));
}

TEST(CascadesTest, SelectionIsPushedIntoEverySetOperationBranch) {
  Memo memo;
  (void)memo.Build({"a", "b"});
  // An unqualified predicate column must resolve in EVERY branch before the
  // push; publish the branch schemas proving `v` exists in both.
  memo.SetTableSchemas({{"a", Schema("a", {Column("v", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("v", ValueType::kInt64)})}});
  const GroupId left = memo.EnsureGroup({"a"});
  const GroupId right = memo.EnsureGroup({"b"});
  const GroupId setop = memo.EnsureDerivedGroup({"a", "b"}, "union");
  ASSERT_TRUE(memo.AddExpression(
      setop, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                               .children = {left, right}}));
  const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "filter");
  const Expression predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("v")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(10)));
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {setop},
                              .predicate = predicate}));

  normalize::RboOptions opts;
  opts.disabled_passes = {"push_filter_to_scan"};
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, root, opts);

  EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));
  const bool found = std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [&](const LogicalExpression& expression) {
        if (expression.operation != LogicalOperator::kUnionAll ||
            expression.children.size() != 2) {
          return false;
        }
        return std::ranges::all_of(expression.children, [&](GroupId child) {
          return std::ranges::any_of(
              memo.Get(child).expressions, [](const LogicalExpression& branch) {
                return branch.operation == LogicalOperator::kSelection &&
                       branch.predicate.has_value();
              });
        });
      });
  EXPECT_TRUE(found);
}

TEST(CascadesTest, ProjectionIsPushedThroughUnionBranches) {
  Memo memo;
  (void)memo.Build({"a", "b"});
  const GroupId left = memo.EnsureGroup({"a"});
  const GroupId right = memo.EnsureGroup({"b"});
  const GroupId setop = memo.EnsureDerivedGroup({"a", "b"}, "union_all");
  ASSERT_TRUE(memo.AddExpression(
      setop, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                               .children = {left, right}}));
  const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "project");
  const std::vector<NamedExpression> target_list = {
      NamedExpression("v", ColumnValueExp(ColumnName("v")))};
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kProjection,
                              .children = {setop},
                              .target_list = target_list}));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, root);

  EXPECT_TRUE(RboPassFired(norm, "simplify_projections"));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [&](const LogicalExpression& expression) {
        if (expression.operation != LogicalOperator::kUnionAll ||
            expression.children.size() != 2) {
          return false;
        }
        return std::ranges::all_of(expression.children, [&](GroupId child) {
          return std::ranges::any_of(
              memo.Get(child).expressions, [](const LogicalExpression& branch) {
                return branch.operation == LogicalOperator::kProjection;
              });
        });
      }));

  // UNION (distinct) must not push Projection down because projection can
  // collapse distinct input tuples before deduplication.
  Memo distinct_memo;
  (void)distinct_memo.Build({"a", "b"});
  const GroupId dl = distinct_memo.EnsureGroup({"a"});
  const GroupId dr = distinct_memo.EnsureGroup({"b"});
  const GroupId dsetop =
      distinct_memo.EnsureDerivedGroup({"a", "b"}, "union_distinct");
  ASSERT_TRUE(distinct_memo.AddExpression(
      dsetop, LogicalExpression{.operation = LogicalOperator::kUnion,
                                .children = {dl, dr}}));
  const GroupId droot = distinct_memo.EnsureDerivedGroup({"a", "b"}, "project");
  ASSERT_TRUE(distinct_memo.AddExpression(
      droot, LogicalExpression{.operation = LogicalOperator::kProjection,
                               .children = {dsetop},
                               .target_list = target_list}));
  const normalize::NormalizedMemoRoot dnorm = RunRbo(distinct_memo, droot);
  EXPECT_FALSE(RboPassFired(dnorm, "simplify_projections"));
  EXPECT_EQ(dnorm.total_rewrites, 0U);
  SearchEngine dsearch(std::move(distinct_memo), RuleSet::Default());
  dsearch.ExploreForTest(dnorm.root);
  EXPECT_FALSE(std::ranges::any_of(
      dsearch.GetMemo().Get(dnorm.root).expressions,
      [](const LogicalExpression& expression) {
        return expression.operation == LogicalOperator::kUnion ||
               expression.operation == LogicalOperator::kUnionAll;
      }));
}

TEST(CascadesTest, ProjectionIsPushedThroughInnerJoinWithRequiredColumns) {
  Memo memo;
  (void)memo.Build({"a", "b"});
  const GroupId left = memo.EnsureGroup({"a"});
  const GroupId right = memo.EnsureGroup({"b"});
  const GroupId join_group = memo.EnsureDerivedGroup({"a", "b"}, "join");
  const Expression join_predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "id")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b", "id")));
  ASSERT_TRUE(memo.AddExpression(
      join_group, LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {left, right},
                                    .predicate = join_predicate}));
  const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "project");
  const std::vector<NamedExpression> targets = {
      NamedExpression("value", ColumnValueExp(ColumnName("a", "value")))};
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kProjection,
                              .children = {join_group},
                              .target_list = targets}));

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(root);

  bool found = false;
  for (const LogicalExpression& projection :
       search.GetMemo().Get(root).expressions) {
    if (projection.operation != LogicalOperator::kProjection ||
        projection.children.size() != 1 ||
        projection.target_list.size() != targets.size()) {
      continue;
    }
    const Group& projected_join =
        search.GetMemo().Get(projection.children.front());
    for (const LogicalExpression& join : projected_join.expressions) {
      if (join.operation != LogicalOperator::kJoin ||
          join.children.size() != 2) {
        continue;
      }
      const auto has_projection = [&](GroupId child, size_t expected) {
        return std::ranges::any_of(search.GetMemo().Get(child).expressions,
                                   [expected](const LogicalExpression& item) {
                                     return item.operation ==
                                                LogicalOperator::kProjection &&
                                            item.target_list.size() == expected;
                                   });
      };
      if (has_projection(join.children[0], 2) &&
          has_projection(join.children[1], 1)) {
        found = true;
      }
    }
  }
  EXPECT_TRUE(found);
}

TEST(CascadesTest, ProjectionThroughOuterJoinIsConservativelySkipped) {
  // kLeftOuter is now handled; kRightOuter and kFullOuter remain skipped.
  for (uint8_t jt : {uint8_t{1}, uint8_t{2}}) {
    Memo memo;
    (void)memo.Build({"a", "b"});
    const GroupId left = memo.EnsureGroup({"a"});
    const GroupId right = memo.EnsureGroup({"b"});
    const GroupId join_group = memo.EnsureDerivedGroup({"a", "b"}, "outer");
    ASSERT_TRUE(memo.AddExpression(
        join_group,
        LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                          .children = {left, right},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("a.id"), BinaryOperation::kEquals,
                              ColumnValueExp("b.id")),
                          .join_type = jt}));
    const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "project");
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kProjection,
                                .children = {join_group},
                                .target_list = {NamedExpression(
                                    "value", ColumnValueExp("a.value"))}}));

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(root);
    EXPECT_TRUE(std::ranges::none_of(
        search.GetMemo().Get(root).expressions,
        [&](const LogicalExpression& item) {
          return item.operation == LogicalOperator::kProjection &&
                 item.children.size() == 1 &&
                 search.GetMemo()
                     .Get(item.children.front())
                     .tag.starts_with("join-project-join:");
        }));
  }
}

TEST(CascadesTest, ProjectionThroughLeftOuterJoinPrunesLeftSide) {
  Memo memo;
  (void)memo.Build({"a", "b"});
  const GroupId left = memo.EnsureGroup({"a"});
  const GroupId right = memo.EnsureGroup({"b"});
  const GroupId join_group = memo.EnsureDerivedGroup({"a", "b"}, "outer");
  ASSERT_TRUE(memo.AddExpression(
      join_group,
      LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                        .children = {left, right},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp("a.id"), BinaryOperation::kEquals,
                            ColumnValueExp("b.id")),
                        .join_type = 0}));
  const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "project");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kProjection,
                              .children = {join_group},
                              .target_list = {NamedExpression(
                                  "value", ColumnValueExp("a.value"))}}));

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(root);
  EXPECT_TRUE(std::ranges::any_of(
      search.GetMemo().Get(root).expressions,
      [&](const LogicalExpression& item) {
        return item.operation == LogicalOperator::kProjection &&
               item.children.size() == 1 &&
               search.GetMemo()
                   .Get(item.children.front())
                   .tag.starts_with("join-project-join:");
      }));
}

TEST(CascadesTest, ProjectionThroughStackedSingleJoinKeepsBareLhsColumn) {
  Memo memo;
  (void)memo.Build({"a", "b", "c"});
  const GroupId l = memo.EnsureGroup({"a"});
  const GroupId r1 = memo.EnsureGroup({"b"});
  const GroupId r2 = memo.EnsureGroup({"c"});
  memo.SetTableSchemas(
      {{"a", Schema("a", {Column("id", ValueType::kInt64),
                          Column("pad", ValueType::kVarChar)})},
       {"b", Schema("b", {Column("v1", ValueType::kInt64)})},
       {"c", Schema("c", {Column("v2", ValueType::kInt64)})}});
  const GroupId r1_proj = memo.EnsureDerivedGroup({"b"}, "r1p");
  ASSERT_TRUE(memo.AddExpression(
      r1_proj, LogicalExpression{.operation = LogicalOperator::kProjection,
                                 .children = {r1},
                                 .target_list = {NamedExpression(
                                     "__sq_0", ColumnValueExp("b.v1"))}}));
  const GroupId inner_single = memo.EnsureDerivedGroup({"a", "b"}, "s1");
  ASSERT_TRUE(memo.AddExpression(
      inner_single,
      LogicalExpression{.operation = LogicalOperator::kJoin,
                        .children = {l, r1_proj},
                        .join_type = static_cast<uint8_t>(JoinKind::kSingle)}));
  const GroupId r2_proj = memo.EnsureDerivedGroup({"c"}, "r2p");
  ASSERT_TRUE(memo.AddExpression(
      r2_proj, LogicalExpression{.operation = LogicalOperator::kProjection,
                                 .children = {r2},
                                 .target_list = {NamedExpression(
                                     "__sq_1", ColumnValueExp("c.v2"))}}));
  const GroupId outer_single = memo.EnsureDerivedGroup({"a", "b", "c"}, "s2");
  ASSERT_TRUE(memo.AddExpression(
      outer_single,
      LogicalExpression{.operation = LogicalOperator::kJoin,
                        .children = {inner_single, r2_proj},
                        .join_type = static_cast<uint8_t>(JoinKind::kSingle)}));
  const GroupId root = memo.EnsureDerivedGroup({"a", "b", "c"}, "top_proj");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{
                .operation = LogicalOperator::kProjection,
                .children = {outer_single},
                .target_list = {
                    NamedExpression("id", ColumnValueExp("a.id")),
                    NamedExpression("__sq_0", ColumnValueExp("__sq_0")),
                    NamedExpression("__sq_1", ColumnValueExp("__sq_1"))}}));

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(root);
  EXPECT_TRUE(std::ranges::none_of(
      search.GetMemo().Get(root).expressions,
      [&](const LogicalExpression& item) {
        return item.operation == LogicalOperator::kProjection &&
               item.children.size() == 1 &&
               search.GetMemo()
                   .Get(item.children.front())
                   .tag.starts_with("join-project-join:");
      }));
}

TEST(CascadesTest, FilterIsPushedBelowDistinct) {
  Memo memo;
  const GroupId scan = memo.Build({"items"});
  memo.SetTableSchemas(
      {{"items", Schema("items", {Column("value", ValueType::kInt64)})}});
  const GroupId distinct = memo.EnsureDerivedGroup({"items"}, "distinct");
  ASSERT_TRUE(memo.AddExpression(
      distinct, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                  .children = {scan}}));
  const GroupId root = memo.EnsureDerivedGroup({"items"}, "filter");
  const Expression predicate = BinaryExpressionExp(
      ColumnValueExp("items.value"), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(0)));
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {distinct},
                              .predicate = predicate}));

  normalize::RboOptions opts;
  opts.disabled_passes = {"push_filter_to_scan"};
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, root, opts);

  EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [&](const LogicalExpression& expression) {
        if (expression.operation != LogicalOperator::kDistinct ||
            expression.children.size() != 1) {
          return false;
        }
        return std::ranges::any_of(
            memo.Get(expression.children.front()).expressions,
            [](const LogicalExpression& child) {
              return child.operation == LogicalOperator::kSelection &&
                     child.predicate.has_value();
            });
      }));
}

TEST(CascadesTest, UnionAllLimitCapsEveryChildAndKeepsGlobalLimit) {
  Memo memo;
  (void)memo.Build({"a", "b"});
  const GroupId left = memo.EnsureGroup({"a"});
  const GroupId right = memo.EnsureGroup({"b"});
  const GroupId setop = memo.EnsureDerivedGroup({"a", "b"}, "union");
  ASSERT_TRUE(memo.AddExpression(
      setop, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                               .children = {left, right}}));
  const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "limit");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kLimit,
                              .children = {setop},
                              .limit_count = 3,
                              .limit_offset = 2}));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, root);

  EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_union_all"));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [&](const LogicalExpression& expression) {
        if (expression.operation != LogicalOperator::kLimit ||
            expression.limit_count != 3 || expression.limit_offset != 2) {
          return false;
        }
        const Group& capped = memo.Get(expression.children[0]);
        return std::ranges::any_of(
            capped.expressions, [&](const LogicalExpression& branch_setop) {
              if (branch_setop.operation != LogicalOperator::kUnionAll) {
                return false;
              }
              return std::ranges::all_of(
                  branch_setop.children, [&](GroupId child) {
                    return std::ranges::any_of(
                        memo.Get(child).expressions,
                        [](const LogicalExpression& child_limit) {
                          return child_limit.operation ==
                                     LogicalOperator::kLimit &&
                                 child_limit.limit_count == 5 &&
                                 child_limit.limit_offset == 0;
                        });
                  });
            });
      }));
}

TEST(CascadesTest, PropertyKeysIncludeAccessMethodLimitHintAndWriteIntent) {
  // Arrange: properties that differ only in the scheduling/hint fields.
  PhysicalProperties base;
  PhysicalProperties hinted = base;
  hinted.limit_hint = 10;
  PhysicalProperties indexed = base;
  indexed.access_method = AccessMethod::kPreferIndex;
  PhysicalProperties wait_intent = base;
  wait_intent.wait_for_write_intent = false;

  // Act + Assert: every distinguishing field participates in the cache key.
  EXPECT_NE(base.Key(), hinted.Key());
  EXPECT_NE(base.Key(), indexed.Key());
  EXPECT_NE(base.Key(), wait_intent.Key());
}

TEST(CascadesTest, MemoDumpsGroupsAndExpressions) {
  // Arrange: a small memo with a conjunct.
  Memo memo;
  const GroupId root = memo.Build(
      {"a", "b"},
      {{EqExp("a.x", Value(1)), {"a"}},
       {BinaryExpressionExp(ColumnValueExp("a.y"), BinaryOperation::kEquals,
                            ColumnValueExp("b.z")),
        {"a", "b"}}});

  // Act
  std::ostringstream dump;
  memo.Dump(dump);

  // Assert: groups, the scan filter and expressions are visible.
  const std::string text = dump.str();
  EXPECT_NE(text.find("group 0"), std::string::npos);
  EXPECT_NE(text.find("filter="), std::string::npos);
  EXPECT_NE(text.find("expressions=1"), std::string::npos);
  (void)root;
}

TEST(CascadesTest, MergeProjectionsComposesTargetLists) {
  using namespace dsl;
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId inner = memo.EnsureDerivedGroup({"a"}, "inner-proj");
  LogicalExpression inner_proj;
  inner_proj.operation = LogicalOperator::kProjection;
  inner_proj.children = {scan};
  inner_proj.target_list = {NamedExpression("x", ColumnValueExp("a.x"))};
  ASSERT_TRUE(memo.AddExpression(inner, inner_proj));
  const GroupId outer = memo.EnsureDerivedGroup({"a"}, "outer-proj");
  LogicalExpression outer_proj;
  outer_proj.operation = LogicalOperator::kProjection;
  outer_proj.children = {inner};
  outer_proj.target_list = {NamedExpression("y", ColumnValueExp("x"))};
  ASSERT_TRUE(memo.AddExpression(outer, outer_proj));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer);

  EXPECT_TRUE(RboPassFired(norm, "simplify_projections"));
  bool composed = false;
  for (const LogicalExpression& expression : memo.Get(norm.root).expressions) {
    if (expression.operation == LogicalOperator::kProjection &&
        expression.children == std::vector<GroupId>{scan} &&
        !expression.target_list.empty() &&
        expression.target_list[0].expression->ToString() ==
            ColumnValueExp("a.x")->ToString()) {
      composed = true;
    }
  }
  EXPECT_TRUE(composed);
}

TEST(CascadesTest, MergeLimitsComposesNestedLimits) {
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId inner = memo.EnsureDerivedGroup({"a"}, "inner-limit");
  LogicalExpression inner_limit;
  inner_limit.operation = LogicalOperator::kLimit;
  inner_limit.children = {scan};
  inner_limit.limit_count = 10;
  inner_limit.limit_offset = 0;
  ASSERT_TRUE(memo.AddExpression(inner, inner_limit));
  const GroupId outer = memo.EnsureDerivedGroup({"a"}, "outer-limit");
  LogicalExpression outer_limit;
  outer_limit.operation = LogicalOperator::kLimit;
  outer_limit.children = {inner};
  outer_limit.limit_count = 3;
  outer_limit.limit_offset = 1;
  ASSERT_TRUE(memo.AddExpression(outer, outer_limit));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer);

  EXPECT_TRUE(RboPassFired(norm, "simplify_sorts_and_limits"));
  bool merged = false;
  for (const LogicalExpression& expression : memo.Get(norm.root).expressions) {
    if (expression.operation == LogicalOperator::kLimit &&
        expression.children == std::vector<GroupId>{scan} &&
        expression.limit_count == 3 && expression.limit_offset == 1) {
      merged = true;
    }
  }
  EXPECT_TRUE(merged);
}

TEST(CascadesTest, MergeLimitsProducesEmptyWhenOffsetReachesInnerLimit) {
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId inner = memo.EnsureDerivedGroup({"a"}, "inner-limit-empty");
  ASSERT_TRUE(memo.AddExpression(
      inner, LogicalExpression{.operation = LogicalOperator::kLimit,
                               .children = {scan},
                               .limit_count = 2,
                               .limit_offset = 0}));
  const GroupId outer = memo.EnsureDerivedGroup({"a"}, "outer-limit-empty");
  ASSERT_TRUE(memo.AddExpression(
      outer, LogicalExpression{.operation = LogicalOperator::kLimit,
                               .children = {inner},
                               .limit_count = std::nullopt,
                               .limit_offset = 2}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer);

  EXPECT_TRUE(RboPassFired(norm, "simplify_sorts_and_limits"));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [scan](const LogicalExpression& expression) {
        return expression.operation == LogicalOperator::kEmpty &&
               expression.children == std::vector<GroupId>{scan};
      }));
}

TEST(CascadesTest, MergeLimitsKeepsTwoUnboundedLimitsUnbounded) {
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId inner = memo.EnsureDerivedGroup({"a"}, "inner-unbounded");
  ASSERT_TRUE(memo.AddExpression(
      inner, LogicalExpression{.operation = LogicalOperator::kLimit,
                               .children = {scan},
                               .limit_count = std::nullopt,
                               .limit_offset = 1}));
  const GroupId outer = memo.EnsureDerivedGroup({"a"}, "outer-unbounded");
  ASSERT_TRUE(memo.AddExpression(
      outer, LogicalExpression{.operation = LogicalOperator::kLimit,
                               .children = {inner},
                               .limit_count = std::nullopt,
                               .limit_offset = 2}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer);

  EXPECT_TRUE(RboPassFired(norm, "simplify_sorts_and_limits"));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [scan](const LogicalExpression& expression) {
        return expression.operation == LogicalOperator::kLimit &&
               expression.children == std::vector<GroupId>{scan} &&
               !expression.limit_count.has_value() &&
               expression.limit_offset == 3;
      }));
  EXPECT_FALSE(std::ranges::any_of(
      memo.Get(norm.root).expressions, [](const LogicalExpression& expression) {
        return expression.operation == LogicalOperator::kEmpty;
      }));
}

TEST(CascadesTest, MergeLimitsSkipsOffsetOverflow) {
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId inner = memo.EnsureDerivedGroup({"a"}, "inner-overflow");
  ASSERT_TRUE(memo.AddExpression(
      inner,
      LogicalExpression{.operation = LogicalOperator::kLimit,
                        .children = {scan},
                        .limit_count = 7,
                        .limit_offset = std::numeric_limits<size_t>::max()}));
  const GroupId outer = memo.EnsureDerivedGroup({"a"}, "outer-overflow");
  ASSERT_TRUE(memo.AddExpression(
      outer, LogicalExpression{.operation = LogicalOperator::kLimit,
                               .children = {inner},
                               .limit_count = 3,
                               .limit_offset = 1}));
  const normalize::NormalizedMemoRoot norm = RunRbo(memo, outer);

  EXPECT_FALSE(RboPassFired(norm, "simplify_sorts_and_limits"));
  EXPECT_EQ(norm.total_rewrites, 0U);
  EXPECT_EQ(norm.root, outer);
  EXPECT_FALSE(std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [scan](const LogicalExpression& expression) {
        return expression.operation == LogicalOperator::kLimit &&
               expression.children == std::vector<GroupId>{scan};
      }));
}

TEST(CascadesTest, EliminateTrueSelectionCopiesChildScan) {
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId selection = memo.EnsureDerivedGroup({"a"}, "true-sel");
  LogicalExpression tautology;
  tautology.operation = LogicalOperator::kSelection;
  tautology.children = {scan};
  tautology.predicate = ConstantValueExp(Value(1));
  ASSERT_TRUE(memo.AddExpression(selection, tautology));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, selection);

  EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));
  bool has_scan = false;
  for (const LogicalExpression& expression : memo.Get(norm.root).expressions) {
    if (expression.operation == LogicalOperator::kScan &&
        expression.table == "a") {
      has_scan = true;
    }
  }
  EXPECT_TRUE(has_scan);
}

TEST(CascadesTest, DefaultRulesIncludePredicateAndProjectionTransforms) {
  const RuleSet& rules = RuleSet::Default();
  const std::array<const char*, 19> expected_cbo = {
      "join_enumeration",
      "join_commutativity",
      "full_outer_join_decomposition",
      "unique_semi_to_inner",
      "in_list_to_semi_join",
      "or_to_union",
      "join_disjunction_to_union_all",
      "push_projection_through_join",
      "eager_distinct_below_join",
      "eager_distinct_agg_below_join",
      "split_multi_distinct_aggregate",
      "lazy_aggregation_over_unique_join",
      "eager_aggregation_over_join",
      "inner_join_to_semijoin_idempotent_aggs",
      "aggregate_union_transpose",
      "union_to_union_all_plus_distinct",
      "setop_to_existence_join",
      "self_join_agg_to_window",
      "cte_inline_consumer"};
  EXPECT_EQ(rules.Names().size(), expected_cbo.size());
  for (const char* cbo : expected_cbo) {
    EXPECT_TRUE(rules.Contains(cbo)) << cbo;
  }
  for (const char* moved_or_removed : {"join_associativity_left",
                                       "join_associativity_right",
                                       "outer_join_associativity",
                                       "right_to_left_outer_join",
                                       "semi_join_inner_join_reorder",
                                       "semi_join_commutativity",
                                       "distinct_and_group_by_interchange",
                                       "split_selection_over_join",
                                       "push_selection_through_join",
                                       "sort_merge_of_compatible_orders",
                                       "eliminate_double_sort",
                                       "merge_projections",
                                       "push_selection_through_projection",
                                       "push_limit_through_projection",
                                       "push_selection_through_aggregation",
                                       "infer_join_predicates",
                                       "merge_limits",
                                       "eliminate_true_selection",
                                       "join_to_cross_if_no_predicate",
                                       "eliminate_false_selection",
                                       "push_semi_join_through_inner_join",
                                       "push_limit_through_left_join",
                                       "merge_adjacent_windows",
                                       "push_not_through_expression"}) {
    EXPECT_FALSE(rules.Contains(moved_or_removed)) << moved_or_removed;
  }
  const auto& rbo_names = normalize::DefaultLogicalRboPassNames();
  EXPECT_EQ(rbo_names.size(), 17U);
  EXPECT_NE(std::ranges::find(rbo_names, "normalize_right_outer_join"),
            rbo_names.end());
}

TEST(CascadesTest, FalseSelectionAddsEmptyLogicalAlternative) {
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId selection = memo.EnsureDerivedGroup({"a"}, "selection");
  LogicalExpression expression;
  expression.operation = LogicalOperator::kSelection;
  expression.children = {scan};
  expression.predicate = ConstantValueExp(Value(0));
  ASSERT_TRUE(memo.AddExpression(selection, expression));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, selection);

  EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));
  const Group& group = memo.Get(norm.root);
  EXPECT_TRUE(std::ranges::any_of(
      group.expressions, [scan](const LogicalExpression& candidate) {
        return candidate.operation == LogicalOperator::kEmpty &&
               candidate.children == std::vector<GroupId>{scan};
      }));
}

TEST(CascadesTest, PushLimitThroughProjectionAddsLimitBelow) {
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId projection = memo.EnsureDerivedGroup({"a"}, "projection");
  LogicalExpression proj;
  proj.operation = LogicalOperator::kProjection;
  proj.children = {scan};
  proj.target_list = {NamedExpression("x", ColumnValueExp("a.x"))};
  ASSERT_TRUE(memo.AddExpression(projection, proj));
  const GroupId limit = memo.EnsureDerivedGroup({"a"}, "limit");
  LogicalExpression lim;
  lim.operation = LogicalOperator::kLimit;
  lim.children = {projection};
  lim.limit_count = 5;
  lim.limit_offset = 0;
  ASSERT_TRUE(memo.AddExpression(limit, lim));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, limit);

  EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_proj"));
  bool projected_limit = false;
  for (const LogicalExpression& expression : memo.Get(norm.root).expressions) {
    if (expression.operation != LogicalOperator::kProjection ||
        expression.children.size() != 1U) {
      continue;
    }
    const Group& child = memo.Get(expression.children[0]);
    if (std::ranges::any_of(
            child.expressions, [](const LogicalExpression& candidate) {
              return candidate.operation == LogicalOperator::kLimit &&
                     candidate.limit_count == 5;
            })) {
      projected_limit = true;
      break;
    }
  }
  EXPECT_TRUE(projected_limit);
}

TEST(CascadesTest, PushTopNThroughProjectionRewritesOrderingExpression) {
  Memo memo;
  const GroupId scan = memo.Build({"items"});
  const GroupId projection = memo.EnsureDerivedGroup({"items"}, "projection");
  ASSERT_TRUE(memo.AddExpression(
      projection,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {scan},
          .target_list = {
              NamedExpression("value", ColumnValueExp("items.v")),
              NamedExpression("label", ColumnValueExp("items.s"))}}));
  const GroupId root = memo.EnsureDerivedGroup({"items"}, "topn");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{
                .operation = LogicalOperator::kTopN,
                .children = {projection},
                .target_list = {NamedExpression("", ColumnValueExp("value"))},
                .sort_ascending = {false},
                .limit_count = 3}));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, root);

  EXPECT_TRUE(RboPassFired(norm, "push_limit_topn_through_proj"));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [&](const LogicalExpression& expression) {
        if (expression.operation != LogicalOperator::kProjection ||
            expression.children.size() != 1) {
          return false;
        }
        const Group& pushed = memo.Get(expression.children.front());
        return std::ranges::any_of(
            pushed.expressions, [](const LogicalExpression& child) {
              return child.operation == LogicalOperator::kTopN &&
                     child.target_list.size() == 1 &&
                     child.target_list.front().expression->ToString() ==
                         "items.v";
            });
      }));
}

TEST(CascadesTest, CompatibleNestedSortsCollapseToOneOrder) {
  Memo memo;
  const GroupId scan = memo.Build({"items"});
  const GroupId inner = memo.EnsureDerivedGroup({"items"}, "inner-sort");
  ASSERT_TRUE(memo.AddExpression(
      inner,
      LogicalExpression{
          .operation = LogicalOperator::kSort,
          .children = {scan},
          .target_list = {NamedExpression("", ColumnValueExp("items.a")),
                          NamedExpression("", ColumnValueExp("items.b"))},
          .sort_ascending = {true, true}}));
  const GroupId root = memo.EnsureDerivedGroup({"items"}, "outer-sort");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{
                .operation = LogicalOperator::kSort,
                .children = {inner},
                .target_list = {NamedExpression("", ColumnValueExp("items.a"))},
                .sort_ascending = {true}}));

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, root);

  EXPECT_TRUE(RboPassFired(norm, "simplify_sorts_and_limits"));
  EXPECT_TRUE(std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [&](const LogicalExpression& expression) {
        return expression.operation == LogicalOperator::kSort &&
               expression.children == std::vector<GroupId>{scan} &&
               expression.target_list.size() == 2;
      }));
}

TEST(CascadesTest, InferJoinPredicatesCopiesConstantsAcrossEquals) {
  Memo memo;
  const GroupId root = memo.Build(
      {"a", "b"},
      {{EqExp("a.x", Value(1)), {"a"}},
       {BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kEquals,
                            ColumnValueExp("b.y")),
        {"a", "b"}}});
  const GroupId b_group = memo.EnsureGroup({"b"});
  // Stage 1b tree_equivalence_propagate is fail-closed when schemas are absent.
  const normalize::NormalizedMemoRoot no_schema =
      RunRbo(memo, root, {}, /*allow_strengthen_base_scans=*/true);
  EXPECT_FALSE(RboPassFired(no_schema, "tree_equivalence_propagate"));
  EXPECT_FALSE(memo.Get(b_group).filter);

  memo.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("y", ValueType::kInt64)})}});
  const normalize::NormalizedMemoRoot norm =
      RunRbo(memo, root, {}, /*allow_strengthen_base_scans=*/true);

  EXPECT_TRUE(RboPassFired(norm, "tree_equivalence_propagate"));
  const Group& b = memo.Get(b_group);
  ASSERT_TRUE(b.filter);
  EXPECT_NE(b.filter->ToString().find("b.y"), std::string::npos);
  EXPECT_NE(b.filter->ToString().find('1'), std::string::npos);
}

TEST(CascadesTest, PhysicalPropertiesExtendedKeysIncludeCollationAndFlags) {
  PhysicalProperties props;
  props.ordering = {ColumnName("x")};
  props.sort_ascending = {true};
  props.collation = "en_US";
  props.require_row_position = true;
  props.wait_for_write_intent = true;

  const std::string key = props.Key();
  EXPECT_NE(key.find("col:en_US"), std::string::npos);
  EXPECT_NE(key.find("rowpos:1"), std::string::npos);
  EXPECT_NE(key.find("wait:1"), std::string::npos);
}

TEST(CascadesTest, EliminateSortUnderUnorderedAggregation) {
  using namespace dsl;
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId sort_group = memo.EnsureDerivedGroup({"t"}, "sort");
  memo.AddExpression(sort_group,
                     LogicalExpression{.operation = LogicalOperator::kSort,
                                       .children = {scan},
                                       .target_list = {NamedExpression(
                                           "x", ColumnValueExp("t.x"))},
                                       .sort_ascending = {true}});

  const GroupId agg_group = memo.EnsureDerivedGroup({"t"}, "agg");
  memo.AddExpression(
      agg_group,
      LogicalExpression{.operation = LogicalOperator::kAggregation,
                        .children = {sort_group},
                        .target_list = {NamedExpression(
                            "cnt", ConstantValueExp(Value(int64_t{1})))}});

  const normalize::NormalizedMemoRoot norm = RunRbo(memo, agg_group);

  // Aggregation should directly reference scan child without intermediate sort
  EXPECT_TRUE(RboPassFired(norm, "simplify_sorts_and_limits"));
  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_direct = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kAggregation &&
        expr.children.size() == 1 && expr.children[0] == scan) {
      found_direct = true;
      break;
    }
  }
  EXPECT_TRUE(found_direct);
}

TEST(CascadesTest,
     SharedCteDerivedPlanAcceptsFilterPushdownNonSharedStaysWrapped) {
  auto make_cte = [](const std::string& alias, bool shared) {
    Schema sc(alias, {Column(ColumnName(alias, "id"), ValueType::kInt64),
                      Column(ColumnName(alias, "yr"), ValueType::kInt64),
                      Column(ColumnName(alias, "cnt"), ValueType::kInt64)});
    auto values = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    auto dp = std::make_shared<RelationRenamePlan>(values, alias, alias);
    dp->SetSharedCte(shared);
    return std::pair{dp, sc};
  };

  // (1) Selection(Join(shared_a, shared_b)) pushes single-relation safe
  // predicates into both shared-CTE leaves while keeping a.cnt / b.cnt < 0.9
  // in the residual Selection above the join.
  {
    auto [da, sa] = make_cte("curr_yr", true);
    auto [db, sb] = make_cte("prev_yr", true);
    Memo memo;
    (void)memo.Build({"curr_yr", "prev_yr"});
    memo.SetTableSchemas({{"curr_yr", sa}, {"prev_yr", sb}});
    const GroupId ga = memo.EnsureGroup({"curr_yr"});
    const GroupId gb = memo.EnsureGroup({"prev_yr"});
    memo.AddExpression(
        ga, {.operation = LogicalOperator::kDerivedPlan, .derived_plan = da});
    memo.AddExpression(
        gb, {.operation = LogicalOperator::kDerivedPlan, .derived_plan = db});
    const GroupId jg = memo.EnsureDerivedGroup({"curr_yr", "prev_yr"}, "join");
    memo.AddExpression(jg, {.operation = LogicalOperator::kJoin,
                            .children = {ga, gb},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("curr_yr", "id")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("prev_yr", "id")))});
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(
            BinaryExpressionExp(ColumnValueExp(ColumnName("curr_yr", "yr")),
                                BinaryOperation::kEquals,
                                ConstantValueExp(Value(2000))),
            BinaryOperation::kAnd,
            BinaryExpressionExp(ColumnValueExp(ColumnName("prev_yr", "yr")),
                                BinaryOperation::kEquals,
                                ConstantValueExp(Value(1999)))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(
            BinaryExpressionExp(ColumnValueExp(ColumnName("curr_yr", "cnt")),
                                BinaryOperation::kDivide,
                                ColumnValueExp(ColumnName("prev_yr", "cnt"))),
            BinaryOperation::kLessThan, ConstantValueExp(Value(0.9))));
    const GroupId sel = memo.EnsureDerivedGroup({"curr_yr", "prev_yr"}, "sel");
    memo.AddExpression(sel, {.operation = LogicalOperator::kSelection,
                             .children = {jg},
                             .predicate = pred});

    const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel);
    EXPECT_TRUE(RboPassFired(norm, "push_filter_to_scan"));

    const Group& root_g = memo.Get(norm.root);
    ASSERT_EQ(root_g.expressions.size(), 1U);
    EXPECT_EQ(root_g.expressions[0].operation, LogicalOperator::kSelection);
    ASSERT_TRUE(root_g.expressions[0].predicate.has_value());
    const std::string res_s = (*root_g.expressions[0].predicate)->ToString();
    EXPECT_NE(res_s.find("/"), std::string::npos);
    EXPECT_EQ(res_s.find("2000"), std::string::npos);
    EXPECT_EQ(res_s.find("1999"), std::string::npos);

    const Group& out_j = memo.Get(root_g.expressions[0].children[0]);
    ASSERT_EQ(out_j.expressions.size(), 1U);
    const Group& out_a = memo.Get(out_j.expressions[0].children[0]);
    const Group& out_b = memo.Get(out_j.expressions[0].children[1]);
    ASSERT_TRUE(out_a.filter != nullptr);
    ASSERT_TRUE(out_b.filter != nullptr);
    EXPECT_NE(out_a.filter->ToString().find("2000"), std::string::npos);
    EXPECT_NE(out_b.filter->ToString().find("1999"), std::string::npos);
  }

  // (2) Direct Selection(shared_cte) pushes filter into Group::filter.
  {
    auto [da, sa] = make_cte("cte_s", true);
    Memo memo;
    (void)memo.Build({"cte_s"});
    memo.SetTableSchemas({{"cte_s", sa}});
    const GroupId ga = memo.EnsureGroup({"cte_s"});
    memo.AddExpression(
        ga, {.operation = LogicalOperator::kDerivedPlan, .derived_plan = da});
    const GroupId sel = memo.EnsureDerivedGroup({"cte_s"}, "sel");
    memo.AddExpression(
        sel, {.operation = LogicalOperator::kSelection,
              .children = {ga},
              .predicate = BinaryExpressionExp(
                  ColumnValueExp(ColumnName("cte_s", "yr")),
                  BinaryOperation::kEquals, ConstantValueExp(Value(2000)))});

    const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel);
    EXPECT_TRUE(RboPassFired(norm, "push_filter_to_scan"));
    ASSERT_TRUE(memo.Get(norm.root).filter != nullptr);
    EXPECT_NE(memo.Get(norm.root).filter->ToString().find("2000"),
              std::string::npos);
  }

  // (3) Non-shared kDerivedPlan ignores Group::filter in implementation_rules,
  // so Selection(non_shared) must stay wrapped.
  {
    auto [da, sa] = make_cte("cte_ns", false);
    Memo memo;
    (void)memo.Build({"cte_ns"});
    memo.SetTableSchemas({{"cte_ns", sa}});
    const GroupId ga = memo.EnsureGroup({"cte_ns"});
    memo.AddExpression(
        ga, {.operation = LogicalOperator::kDerivedPlan, .derived_plan = da});
    const GroupId sel = memo.EnsureDerivedGroup({"cte_ns"}, "sel");
    memo.AddExpression(
        sel, {.operation = LogicalOperator::kSelection,
              .children = {ga},
              .predicate = BinaryExpressionExp(
                  ColumnValueExp(ColumnName("cte_ns", "yr")),
                  BinaryOperation::kEquals, ConstantValueExp(Value(2000)))});

    const normalize::NormalizedMemoRoot norm = RunRbo(memo, sel);
    EXPECT_FALSE(RboPassFired(norm, "push_filter_to_scan"));
    EXPECT_EQ(memo.Get(norm.root).filter, nullptr);
    EXPECT_EQ(memo.Get(norm.root).expressions[0].operation,
              LogicalOperator::kSelection);
  }
}

TEST(CascadesTest, ImportLogicalTreeWrapsNonSharedDerivedPlanScanFilter) {
  auto run = [](const std::string& alias, bool shared) {
    Schema sc(alias, {Column(ColumnName(alias, "x"), ValueType::kInt64)});
    auto values = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    auto dp = std::make_shared<RelationRenamePlan>(values, alias, alias);
    dp->SetSharedCte(shared);
    const Expression pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName(alias, "x")), BinaryOperation::kEquals,
        ConstantValueExp(Value(7)));
    normalize::LogicalTree tree;
    tree.root = normalize::MakeLogicalNode(
        {.operation = LogicalOperator::kDerivedPlan, .derived_plan = dp}, {},
        {alias});
    tree.root->scan_filter = pred;

    Memo memo;
    (void)memo.Build({alias});
    memo.SetTableSchemas({{alias, sc}});
    auto imported = normalize::ImportLogicalTreeIntoMemo(tree, memo);
    return std::tuple{std::move(memo), imported, pred};
  };

  {
    auto [memo, imported, pred] = run("ns_cte", false);
    ASSERT_TRUE(imported.HasValue());
    const Group& root = memo.Get(imported.Value());
    EXPECT_EQ(root.filter, nullptr);
    ASSERT_EQ(root.expressions.size(), 1U);
    EXPECT_EQ(root.expressions[0].operation, LogicalOperator::kSelection);
    ASSERT_TRUE(root.expressions[0].predicate.has_value());
    EXPECT_EQ((*root.expressions[0].predicate)->ToString(), pred->ToString());
  }

  {
    auto [memo, imported, pred] = run("s_cte", true);
    ASSERT_TRUE(imported.HasValue());
    const Group& root = memo.Get(imported.Value());
    ASSERT_TRUE(root.filter != nullptr);
    EXPECT_EQ(root.filter->ToString(), pred->ToString());
    ASSERT_EQ(root.expressions.size(), 1U);
    EXPECT_EQ(root.expressions[0].operation, LogicalOperator::kDerivedPlan);
  }
}

TEST(CascadesTest,
     ImportLogicalTreeStrengthensSingleUseSharedCteAndEnumeratesJoins) {
  auto make_cte = [](const std::string& alias) {
    Schema sc(alias, {Column(ColumnName(alias, "k"), ValueType::kInt64),
                      Column(ColumnName(alias, "rn"), ValueType::kInt64)});
    auto values = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    auto dp = std::make_shared<RelationRenamePlan>(values, alias, alias);
    dp->SetSharedCte(true);
    return std::pair{dp, sc};
  };

  {
    auto [d1, s1] = make_cte("v1");
    auto [d2, s2] = make_cte("v2");
    auto [d3, s3] = make_cte("v3");
    Memo memo;
    memo.SetTableSchemas({{"v1", s1}, {"v2", s2}, {"v3", s3}});
    ASSIGN_OR_ASSERT_FAIL(
        GroupId, j123,
        memo.TryBuild({"v1", "v2", "v3"},
                      {ConjunctInfo{.conjunct = BinaryExpressionExp(
                                        ColumnValueExp(ColumnName("v1", "k")),
                                        BinaryOperation::kEquals,
                                        ColumnValueExp(ColumnName("v2", "k"))),
                                    .relations = {"v1", "v2"}},
                       ConjunctInfo{.conjunct = BinaryExpressionExp(
                                        ColumnValueExp(ColumnName("v2", "k")),
                                        BinaryOperation::kEquals,
                                        ColumnValueExp(ColumnName("v3", "k"))),
                                    .relations = {"v2", "v3"}}}));
    const GroupId g1 = memo.EnsureGroup({"v1"});
    const GroupId g2 = memo.EnsureGroup({"v2"});
    const GroupId g3 = memo.EnsureGroup({"v3"});
    memo.AddExpression(
        g1, {.operation = LogicalOperator::kDerivedPlan, .derived_plan = d1});
    memo.AddExpression(
        g2, {.operation = LogicalOperator::kDerivedPlan, .derived_plan = d2});
    memo.AddExpression(
        g3, {.operation = LogicalOperator::kDerivedPlan, .derived_plan = d3});
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(
            UnaryExpressionExp(ColumnValueExp(ColumnName("v1", "k")),
                               UnaryOperation::kIsNotNull),
            BinaryOperation::kAnd,
            UnaryExpressionExp(ColumnValueExp(ColumnName("v2", "k")),
                               UnaryOperation::kIsNotNull)),
        BinaryOperation::kAnd,
        UnaryExpressionExp(ColumnValueExp(ColumnName("v3", "k")),
                           UnaryOperation::kIsNotNull));
    const GroupId sel = memo.EnsureDerivedGroup({"v1", "v2", "v3"}, "sel");
    memo.AddExpression(sel, {.operation = LogicalOperator::kSelection,
                             .children = {j123},
                             .predicate = pred});

    ASSIGN_OR_ASSERT_FAIL(
        normalize::NormalizedMemoRoot, norm,
        normalize::NormalizeMemoRoot(memo, sel, {},
                                     /*allow_strengthen_base_scans=*/true));
    EXPECT_TRUE(RboPassFired(norm, "push_filter_to_scan"));
    EXPECT_TRUE(memo.Get(norm.root).tag.empty());
    EXPECT_TRUE(memo.Get(g1).filter != nullptr);
    EXPECT_TRUE(memo.Get(g2).filter != nullptr);
    EXPECT_TRUE(memo.Get(g3).filter != nullptr);

    SearchEngine search(std::move(memo), RuleSet::Default());
    (void)search.Optimize(norm.root, PhysicalProperties{},
                          DefaultImplementationRules());
    EXPECT_TRUE(search.AppliedRuleNames().contains("join_enumeration"));
  }

  {
    auto [d1, s1] = make_cte("dup");
    Memo memo;
    (void)memo.Build({"dup"});
    memo.SetTableSchemas({{"dup", s1}});
    const GroupId g = memo.EnsureGroup({"dup"});
    memo.AddExpression(
        g, {.operation = LogicalOperator::kDerivedPlan, .derived_plan = d1});
    const Expression pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("dup", "k")), BinaryOperation::kEquals,
        ConstantValueExp(Value(1)));
    normalize::LogicalTree tree;
    tree.allow_strengthen_base_scans = true;
    auto left = normalize::MakeLogicalNode(
        {.operation = LogicalOperator::kDerivedPlan, .derived_plan = d1}, {},
        {"dup"});
    left->scan_filter = pred;
    auto right = normalize::MakeLogicalNode(
        {.operation = LogicalOperator::kDerivedPlan, .derived_plan = d1}, {},
        {"dup"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(std::move(left));
    kids.push_back(std::move(right));
    tree.root = normalize::MakeLogicalNode(
        {.operation = LogicalOperator::kUnionAll}, std::move(kids), {"dup"});

    auto imported = normalize::ImportLogicalTreeIntoMemo(tree, memo);
    ASSERT_TRUE(imported.HasValue());
    EXPECT_EQ(memo.Get(g).filter, nullptr);
  }
}

TEST(CascadesTest, ImportLogicalTreeUnifiesPureInnerJoinIntoUntaggedBaseGroup) {
  auto eq_cols = [](const char* a, const char* b) {
    return BinaryExpressionExp(ColumnValueExp(a), BinaryOperation::kEquals,
                               ColumnValueExp(b));
  };
  auto make_scan = [](const std::string& rel) {
    auto n = normalize::MakeLogicalNode(
        {.operation = LogicalOperator::kScan, .table = rel}, {}, {rel});
    n->is_base_group = true;
    return n;
  };
  auto make_inner = [](std::unique_ptr<normalize::LogicalNode> l,
                       std::unique_ptr<normalize::LogicalNode> r,
                       Expression pred, std::vector<std::string> rels) {
    std::vector<std::unique_ptr<normalize::LogicalNode>> kids;
    kids.push_back(std::move(l));
    kids.push_back(std::move(r));
    return normalize::MakeLogicalNode(
        {.operation = LogicalOperator::kJoin, .predicate = std::move(pred)},
        std::move(kids), std::move(rels));
  };

  // 1. Single-use base scans + matching memo.conjuncts_ -> untagged base group
  //    (no `#rbo:` tag), so EnumerateJoinGroup takes the pure inner path.
  {
    Memo memo;
    ASSERT_TRUE(memo.RegisterBaseRelation("a"));
    ASSERT_TRUE(memo.RegisterBaseRelation("b"));
    ASSERT_TRUE(memo.RegisterBaseRelation("c"));
    const Expression eq_ab = eq_cols("a.k", "b.k");
    const Expression eq_bc = eq_cols("b.k", "c.k");
    ASSERT_TRUE(memo.TryBuild({"a"}, {{eq_ab, {"a", "b"}}, {eq_bc, {"b", "c"}}})
                    .HasValue());
    ASSERT_TRUE(memo.TryEnsureGroup({"b"}).HasValue());
    ASSERT_TRUE(memo.TryEnsureGroup({"c"}).HasValue());

    normalize::LogicalTree tree;
    tree.root = make_inner(
        make_inner(make_scan("a"), make_scan("b"), eq_ab, {"a", "b"}),
        make_scan("c"), eq_bc, {"a", "b", "c"});

    ASSIGN_OR_ASSERT_FAIL(GroupId, root,
                          normalize::ImportLogicalTreeIntoMemo(tree, memo));
    EXPECT_TRUE(memo.Get(root).tag.empty());
    EXPECT_TRUE(memo.Get(root).HasBaseCardinality());

    SearchEngine eng(std::move(memo), RuleSet::Default());
    eng.ExploreForTest(root);
    const Memo& em = eng.GetMemo();
    EXPECT_TRUE(em.JoinEnumerationClaimed(root));
    EXPECT_TRUE(em.Get(root).tag.empty());
    EXPECT_NE(em.FindGroup({"b", "c"}), kInvalidGroup);
  }

  // 2. Multi-use relations across UNION ALL branches stay tagged so distinct
  //    join predicates never collide in an untagged Memo group.
  {
    Memo memo;
    ASSERT_TRUE(memo.RegisterBaseRelation("a"));
    ASSERT_TRUE(memo.RegisterBaseRelation("b"));
    const Expression eq1 = eq_cols("a.k", "b.k");
    const Expression eq2 = eq_cols("a.v", "b.v");
    ASSERT_TRUE(memo.TryBuild({"a"}, {{eq1, {"a", "b"}}}).HasValue());
    ASSERT_TRUE(memo.TryEnsureGroup({"b"}).HasValue());

    std::vector<std::unique_ptr<normalize::LogicalNode>> branches;
    branches.push_back(
        make_inner(make_scan("a"), make_scan("b"), eq1, {"a", "b"}));
    branches.push_back(
        make_inner(make_scan("a"), make_scan("b"), eq2, {"a", "b"}));
    normalize::LogicalTree tree;
    tree.root =
        normalize::MakeLogicalNode({.operation = LogicalOperator::kUnionAll},
                                   std::move(branches), {"a", "b"});

    ASSIGN_OR_ASSERT_FAIL(GroupId, root,
                          normalize::ImportLogicalTreeIntoMemo(tree, memo));
    const Group& rg_ = memo.Get(root);
    ASSERT_EQ(rg_.expressions.size(), 1U);
    ASSERT_EQ(rg_.expressions[0].children.size(), 2U);
    EXPECT_FALSE(memo.Get(rg_.expressions[0].children[0]).tag.empty());
    EXPECT_FALSE(memo.Get(rg_.expressions[0].children[1]).tag.empty());
    EXPECT_NE(rg_.expressions[0].children[0], rg_.expressions[0].children[1]);
  }
}

namespace {

struct DisjunctionJoinMemo {
  Memo memo;
  GroupId left{kInvalidGroup};
  GroupId right{kInvalidGroup};
  GroupId join{kInvalidGroup};

  explicit DisjunctionJoinMemo(const Expression& predicate) {
    const Schema l_schema(
        "l",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64)});
    const Schema r_schema(
        "r",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64)});
    memo.SetTableSchemas({{"l", l_schema}, {"r", r_schema}});
    (void)memo.Build({"l", "r"});
    left = memo.EnsureGroup({"l"});
    memo.AddExpression(left,
                       LogicalExpression{.operation = LogicalOperator::kScan,
                                         .table = "l",
                                         .output_schema = l_schema});
    right = memo.EnsureGroup({"r"});
    memo.AddExpression(right,
                       LogicalExpression{.operation = LogicalOperator::kScan,
                                         .table = "r",
                                         .output_schema = r_schema});
    join = memo.EnsureDerivedGroup({"l", "r"}, "inner_join");
    memo.AddExpression(join,
                       LogicalExpression{.operation = LogicalOperator::kJoin,
                                         .children = {left, right},
                                         .predicate = predicate});
  }
};

Expression ColEq(std::string_view l, std::string_view r) {
  return BinaryExpressionExp(ColumnValueExp(ColumnName(l)),
                             BinaryOperation::kEquals,
                             ColumnValueExp(ColumnName(r)));
}

}  // namespace

TEST(CascadesTest, JoinDisjunctionToUnionAllBranchesOnFirstTrueDisjunct) {
  DisjunctionJoinMemo fx(BinaryExpressionExp(
      ColEq("l.k1", "r.k1"), BinaryOperation::kOr, ColEq("l.k2", "r.k2")));

  SearchEngine search(std::move(fx.memo), RuleSet::Default());
  search.ExploreForTest(fx.join);

  EXPECT_TRUE(
      search.AppliedRuleNames().contains("join_disjunction_to_union_all"));
  const Memo& memo = search.GetMemo();
  std::vector<std::string> branch_predicates;
  for (const LogicalExpression& u : memo.Get(fx.join).expressions) {
    if (u.operation != LogicalOperator::kUnionAll) {
      continue;
    }
    ASSERT_EQ(u.children.size(), 2U);
    for (const GroupId pin : u.children) {
      ASSERT_TRUE(memo.Get(pin).tag.starts_with("join_or_union_pin:"));
      const LogicalExpression& proj = memo.Get(pin).expressions.front();
      ASSERT_EQ(proj.operation, LogicalOperator::kProjection);
      // l.id, l.k1, l.k2, r.id, r.k1, r.k2 in a fixed positional order.
      ASSERT_EQ(proj.target_list.size(), 6U);
      EXPECT_EQ(proj.target_list[0].expression->ToString(), "l.id");
      EXPECT_EQ(proj.target_list[5].expression->ToString(), "r.k2");
      const LogicalExpression& branch =
          memo.Get(proj.children[0]).expressions.front();
      ASSERT_EQ(branch.operation, LogicalOperator::kJoin);
      branch_predicates.push_back((*branch.predicate)->ToString());
    }
  }
  ASSERT_EQ(branch_predicates.size(), 2U);
  EXPECT_EQ(branch_predicates[0].find("IS NOT TRUE"), std::string::npos)
      << branch_predicates[0];
  EXPECT_NE(branch_predicates[1].find("IS NOT TRUE"), std::string::npos)
      << branch_predicates[1];
  EXPECT_NE(branch_predicates[1].find("l.k1 = r.k1"), std::string::npos)
      << branch_predicates[1];
}

TEST(CascadesTest, JoinDisjunctionToUnionAllSkipsThrowingOrNonEquiDisjunct) {
  // l.k2 / r.k2 can raise division by zero where the OR short-circuits.
  const Expression throwing = BinaryExpressionExp(
      BinaryExpressionExp(
          ColEq("l.k1", "r.k1"), BinaryOperation::kAnd,
          BinaryExpressionExp(
              BinaryExpressionExp(ColumnValueExp(ColumnName("l.k2")),
                                  BinaryOperation::kDivide,
                                  ColumnValueExp(ColumnName("r.k2"))),
              BinaryOperation::kGreaterThan,
              ConstantValueExp(Value(int64_t{0})))),
      BinaryOperation::kOr, ColEq("l.k2", "r.k2"));
  const Expression non_equi = BinaryExpressionExp(
      ColEq("l.k1", "r.k1"), BinaryOperation::kOr,
      BinaryExpressionExp(ColumnValueExp(ColumnName("l.k2")),
                          BinaryOperation::kGreaterThan,
                          ColumnValueExp(ColumnName("r.k2"))));
  for (const Expression& predicate : {throwing, non_equi}) {
    DisjunctionJoinMemo fx(predicate);

    SearchEngine search(std::move(fx.memo), RuleSet::Default());
    search.ExploreForTest(fx.join);

    EXPECT_FALSE(
        search.AppliedRuleNames().contains("join_disjunction_to_union_all"))
        << predicate->ToString();
  }
}

}  // namespace tinylamb::cascades

// ---------------------------------------------------------------------------
// Rule-on / rule-off semantic parity through SqlEngine for the cost-based
// logical alternatives (each rule must keep the bag of result rows).
// ---------------------------------------------------------------------------
namespace tinylamb {
namespace {

std::vector<std::string> SortedRowStrings(const std::vector<Row>& rows) {
  std::vector<std::string> out;
  out.reserve(rows.size());
  for (const Row& row : rows) {
    std::ostringstream os;
    for (const Value& v : row.values_) {
      os << (v.IsNull() ? std::string("NULL") : v.AsString()) << '|';
    }
    out.push_back(os.str());
  }
  std::ranges::sort(out);
  return out;
}

class CascadesRuleParityTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "GoogleSql frontend unavailable";
    }
    database_ =
        Database::Create("cascades_rule_parity-" + RandomString()).MoveValue();
    on_ = std::make_unique<SqlEngine>(*database_);
    off_ = std::make_unique<SqlEngine>(*database_);
    on_->SetBypassPlanCache(true);
    on_->SetBypassTemplateCache(true);
    TransactionContext ctx = database_->BeginContext();
    for (const char* ddl :
         {"CREATE TABLE p (id INT64 PRIMARY KEY, k1 INT64, k2 INT64, v INT64, "
          "s STRING(MAX))",
          "CREATE TABLE q (id INT64 PRIMARY KEY, k1 INT64, k2 INT64, w INT64)",
          "CREATE TABLE dm (k INT64 PRIMARY KEY, cat STRING(MAX), "
          "region INT64)",
          "CREATE TABLE fx (id INT64 PRIMARY KEY, k INT64, v INT64, "
          "x FLOAT64, r INT64)"}) {
      Run(on_.get(), &ctx, ddl);
    }
    const auto nullable = [](int i, int mod, int null_every) {
      return i % null_every == 0 ? std::string("NULL")
                                 : std::to_string(i % mod);
    };
    std::string ins_p = "INSERT INTO p VALUES ";
    std::string ins_q = "INSERT INTO q VALUES ";
    std::string ins_f = "INSERT INTO fx VALUES ";
    for (int i = 1; i <= 120; ++i) {
      const std::string sep = i > 1 ? ", " : "";
      ins_p += sep + "(" + std::to_string(i) + ", " + nullable(i, 7, 9) + ", " +
               nullable(i, 5, 11) + ", " + nullable(i, 4, 13) + ", 's" +
               std::to_string(i % 3) + "')";
      ins_q += sep + "(" + std::to_string(i) + ", " + nullable(i * 3, 7, 10) +
               ", " + nullable(i * 2, 5, 8) + ", " + nullable(i, 6, 17) + ")";
      ins_f += sep + "(" + std::to_string(i) + ", " + nullable(i, 23, 19) +
               ", " + nullable(i * 7, 9, 14) + ", " +
               std::to_string((i % 5) * 0.5) + ", " + std::to_string(i % 3) +
               ")";
    }
    std::string ins_d = "INSERT INTO dm VALUES ";
    for (int k = 0; k < 20; ++k) {
      ins_d += (k > 0 ? ", " : "") + std::string("(") + std::to_string(k) +
               ", " +
               (k % 6 == 5 ? "NULL" : "'c" + std::to_string(k % 4) + "'") +
               ", " + std::to_string(k % 3) + ")";
    }
    for (const std::string& sql : {ins_p, ins_q, ins_f, ins_d}) {
      Run(on_.get(), &ctx, sql);
    }
    for (const char* t : {"p", "q", "dm", "fx"}) {
      Run(on_.get(), &ctx, std::string("ANALYZE TABLE ") + t);
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  static std::vector<Row> Run(SqlEngine* engine, TransactionContext* ctx,
                              const std::string& sql) {
    StatusOr<Executor> prepared = engine->Prepare(*ctx, sql);
    EXPECT_TRUE(prepared.HasValue()) << sql << "\n" << engine->LastError();
    std::vector<Row> rows;
    if (!prepared.HasValue()) {
      return rows;
    }
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      rows.push_back(row);
      row = Row();
    }
    EXPECT_EQ(prepared.Value()->GetStatus(), Status::kSuccess) << sql;
    return rows;
  }

  std::string Explain(const std::string& sql) {
    TransactionContext ctx = database_->BeginReadOnlyContext();
    std::string text;
    for (const Row& row : Run(on_.get(), &ctx, "EXPLAIN " + sql)) {
      text += row.values_.empty() ? std::string() : row[0].AsString();
      text += '\n';
    }
    EXPECT_SUCCESS(ctx.PreCommit());
    return text;
  }

  bool RuleApplied(const std::string& rule, const std::string& sql) {
    const std::string plan = Explain(sql);
    const size_t at = plan.find("Applied rules: ");
    return at != std::string::npos && plan.find(rule, at) < plan.find('\n', at);
  }

  // Runs `sql` with `rule` enabled and disabled and expects the same bag of
  // rows; returns whether the enabled plan reports `rule` as applied.
  bool ExpectParity(const std::string& rule, const std::string& sql) {
    off_->SetDisabledRelationalRulesForTest({rule});
    TransactionContext ctx = database_->BeginReadOnlyContext();
    const std::vector<Row> with = Run(on_.get(), &ctx, sql);
    const std::vector<Row> without = Run(off_.get(), &ctx, sql);
    EXPECT_SUCCESS(ctx.PreCommit());
    EXPECT_EQ(SortedRowStrings(with), SortedRowStrings(without)) << sql;
    return RuleApplied(rule, sql);
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<SqlEngine> on_;
  std::unique_ptr<SqlEngine> off_;
};

}  // namespace

TEST_F(CascadesRuleParityTest, JoinDisjunctionToUnionAllKeepsBagSemantics) {
  constexpr std::string_view kRule = "join_disjunction_to_union_all";
  const std::vector<std::string> fired = {
      "SELECT p.id, q.id FROM p JOIN q ON p.k1 = q.k1 OR p.k2 = q.k2",
      "SELECT p.v, q.w FROM p JOIN q ON p.k1 = q.k1 OR p.k2 = q.k2",
      "SELECT p.v, q.w, p.s FROM p JOIN q "
      "ON (p.k1 = q.k1 OR p.k2 = q.k2) AND p.v <= q.w",
      "SELECT p.id, q.id FROM p JOIN q "
      "ON p.k1 = q.k1 OR p.k2 = q.k2 OR p.v = q.w",
      "SELECT p.id, q.id FROM p JOIN q "
      "ON (p.k1 = q.k1 AND p.v > 1) OR (p.k2 = q.k2 AND q.w IS NULL)",
      "SELECT COUNT(*), SUM(p.v), COUNT(q.w) FROM p JOIN q "
      "ON p.k2 = q.k2 OR p.k1 = q.k1",
  };
  for (const std::string& sql : fired) {
    EXPECT_TRUE(ExpectParity(std::string(kRule), sql)) << sql;
  }
  EXPECT_NE(Explain(fired[0]).find("SetOperation"), std::string::npos);
  // A disjunct without a cross-side equality gives no equi-join branch.
  EXPECT_FALSE(ExpectParity(std::string(kRule),
                            "SELECT p.id, q.id FROM p JOIN q "
                            "ON p.k1 = q.k1 OR p.v > 2"));
  // SetOperationPlan preserves declared metadata, so BOOL, INT32, VARCHAR(N),
  // NUMERIC(10,2), and BYTES(8) columns stay eligible for UNION ALL splitting.
  {
    TransactionContext ctx = database_->BeginContext();
    Run(on_.get(), &ctx,
        "CREATE TABLE jt_l (id INT64 PRIMARY KEY, k1 INT64, k2 INT64, "
        "flag BOOL, n32 INT32, tag VARCHAR(12), amt NUMERIC(10, 2), "
        "raw BYTES(8))");
    Run(on_.get(), &ctx,
        "CREATE TABLE jt_r (id INT64 PRIMARY KEY, k1 INT64, k2 INT64, "
        "ok BOOL)");
    Run(on_.get(), &ctx,
        "INSERT INTO jt_l VALUES "
        "(1, 1, 10, TRUE, 7, 'alpha', NUMERIC '12.34', b'abcd'), "
        "(2, 2, 20, FALSE, -3, 'beta', NUMERIC '56.78', b'ef01'), "
        "(3, NULL, 10, NULL, NULL, NULL, NULL, NULL)");
    Run(on_.get(), &ctx,
        "INSERT INTO jt_r VALUES (1, 1, 99, TRUE), (2, 99, 10, FALSE), "
        "(3, 2, 20, NULL)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  EXPECT_TRUE(
      ExpectParity(std::string(kRule),
                   "SELECT l.id, l.flag, l.n32, l.tag, l.amt, l.raw, r.ok "
                   "FROM jt_l l JOIN jt_r r ON l.k1 = r.k1 OR l.k2 = r.k2"));
  // ResolvePinnedOutputColumns also traverses semi-joins and derived-table
  // CTE/projection wrappers (using pinned schemas for safety checks).
  EXPECT_TRUE(
      ExpectParity(std::string(kRule),
                   "SELECT p.id, q.id FROM p JOIN q "
                   "ON (p.k1 = q.k1 OR p.k2 = q.k2) "
                   "WHERE EXISTS (SELECT 1 FROM dm WHERE dm.k = p.k1)"));
  EXPECT_TRUE(ExpectParity(std::string(kRule),
                           "SELECT s.id, q.id FROM "
                           "(SELECT DISTINCT id, k1, k2 FROM p WHERE v > 0) s "
                           "JOIN q ON s.k1 = q.k1 OR s.k2 = q.k2"));
}

TEST_F(CascadesRuleParityTest, EagerDistinctAggBelowJoinKeepsResults) {
  const std::string rule = "eager_distinct_agg_below_join";
  for (const std::string& sql : {
           std::string("SELECT dm.cat, COUNT(DISTINCT fx.v) FROM fx JOIN dm "
                       "ON fx.k = dm.k GROUP BY dm.cat"),
           std::string("SELECT dm.region, MIN(fx.v), MAX(fx.r), "
                       "COUNT(DISTINCT fx.v) FROM fx JOIN dm ON fx.k = dm.k "
                       "GROUP BY dm.region"),
           std::string("SELECT COUNT(DISTINCT p.v), SUM(DISTINCT q.w) FROM p "
                       "JOIN q ON p.k1 = q.k1"),
           std::string("SELECT q.k2, AVG(DISTINCT p.v) FROM p JOIN q "
                       "ON p.k1 = q.k1 GROUP BY q.k2"),
           std::string("SELECT dm.cat, COUNT(DISTINCT p.s) FROM p JOIN q "
                       "ON p.k1 = q.k1 JOIN dm ON q.k2 = dm.k GROUP BY dm.cat"),
       }) {
    EXPECT_TRUE(ExpectParity(rule, sql)) << sql;
  }
  EXPECT_TRUE(ExpectParity(
      rule,
      "SELECT dm.cat, COUNT(DISTINCT fx.v), MIN(fx.v) FROM fx LEFT JOIN dm "
      "ON fx.k = dm.k GROUP BY dm.cat"));
  // COUNT(*) observes multiplicity; DOUBLE keys fold -0.0 / 0.0 and NaN.
  for (const std::string& sql : {
           std::string("SELECT dm.cat, COUNT(*), COUNT(DISTINCT fx.v) FROM fx "
                       "JOIN dm ON fx.k = dm.k GROUP BY dm.cat"),
           std::string("SELECT dm.cat, COUNT(DISTINCT fx.x) FROM fx JOIN dm "
                       "ON fx.k = dm.k GROUP BY dm.cat"),
       }) {
    EXPECT_FALSE(ExpectParity(rule, sql)) << sql;
  }
  // Volatile aggregate arguments change row-count / draw semantics if the leaf
  // is deduplicated before evaluation.
  EXPECT_FALSE(
      RuleApplied(rule,
                  "SELECT dm.cat, COUNT(DISTINCT fx.v + CAST(RAND() AS INT64)) "
                  "FROM fx JOIN dm ON fx.k = dm.k GROUP BY dm.cat"));
  EXPECT_FALSE(RuleApplied(rule,
                           "SELECT dm.cat, MIN(fx.v + RAND()) "
                           "FROM fx JOIN dm ON fx.k = dm.k GROUP BY dm.cat"));
}

TEST_F(CascadesRuleParityTest, SplitMultiDistinctAggregateKeepsResults) {
  const std::string rule = "split_multi_distinct_aggregate";
  for (const std::string& sql : {
           std::string("SELECT k1, COUNT(DISTINCT k2), COUNT(DISTINCT v), "
                       "SUM(v) FROM p GROUP BY k1"),
           std::string("SELECT COUNT(DISTINCT k2), COUNT(DISTINCT v) FROM p"),
           std::string("SELECT COUNT(DISTINCT k2), SUM(DISTINCT v), COUNT(*) "
                       "FROM p WHERE id < 0"),
           std::string("SELECT k1, COUNT(DISTINCT k2), COUNT(DISTINCT v) "
                       "FROM p WHERE id < 0 GROUP BY k1"),
           std::string("SELECT k2, COUNT(DISTINCT v), SUM(DISTINCT v), "
                       "AVG(DISTINCT k1), MAX(id), MIN(v) FROM p GROUP BY k2"),
           std::string("SELECT k, r, COUNT(DISTINCT v), AVG(DISTINCT x), "
                       "SUM(x) FROM fx GROUP BY k, r"),
           std::string("SELECT k1, COUNT(DISTINCT k2), COUNT(DISTINCT v), "
                       "MIN(s), MAX(s) FROM p GROUP BY k1"),
       }) {
    EXPECT_TRUE(ExpectParity(rule, sql)) << sql;
  }
  {
    TransactionContext ctx = database_->BeginContext();
    Run(on_.get(), &ctx,
        "CREATE TABLE sm_num (id INT64 PRIMARY KEY, g INT64, a INT64, "
        "b INT64, amt NUMERIC(10, 2), label STRING(MAX))");
    Run(on_.get(), &ctx,
        "INSERT INTO sm_num VALUES "
        "(1, 1, 10, 100, NUMERIC '1.25', 'z'), "
        "(2, 1, 10, 200, NUMERIC '2.50', 'a'), "
        "(3, 2, 30, NULL, NULL, NULL), "
        "(4, 2, 30, 300, NUMERIC '4.00', 'm')");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  EXPECT_TRUE(ExpectParity(
      rule,
      "SELECT g, COUNT(DISTINCT a), COUNT(DISTINCT b), SUM(amt), MAX(label) "
      "FROM sm_num GROUP BY g"));
  EXPECT_TRUE(
      ExpectParity(rule,
                   "SELECT p.k1, COUNT(DISTINCT p.k2), COUNT(DISTINCT q.w) "
                   "FROM p JOIN q ON p.k1 = q.k1 GROUP BY p.k1"));
  // One DISTINCT argument or a DOUBLE key do not split.
  for (const std::string& sql : {
           std::string("SELECT k1, COUNT(DISTINCT v), SUM(DISTINCT v) FROM p "
                       "GROUP BY k1"),
           std::string("SELECT x, COUNT(DISTINCT v), COUNT(DISTINCT k) FROM fx "
                       "GROUP BY x"),
       }) {
    EXPECT_FALSE(ExpectParity(rule, sql)) << sql;
  }
  // Volatile inputs (TABLESAMPLE / RAND) or volatile aggregate arguments must
  // not be duplicated across UNION ALL branches.
  EXPECT_FALSE(RuleApplied(
      rule,
      "SELECT k1, COUNT(DISTINCT k2), "
      "COUNT(DISTINCT v + CAST(RAND() AS INT64)) FROM p GROUP BY k1"));
  EXPECT_FALSE(RuleApplied(rule,
                           "SELECT k1, COUNT(DISTINCT k2), COUNT(DISTINCT v) "
                           "FROM p WHERE RAND() >= 0.5 GROUP BY k1"));
}

TEST_F(CascadesRuleParityTest, LazyAggregationOverUniqueJoinKeepsResults) {
  const std::string rule = "lazy_aggregation_over_unique_join";
  for (const std::string& sql : {
           std::string("SELECT dm.cat, x.s FROM (SELECT k, SUM(v) AS s FROM fx "
                       "GROUP BY k) x JOIN dm ON x.k = dm.k"),
           std::string("SELECT x.k, x.c, x.mx, dm.region FROM (SELECT k, "
                       "COUNT(*) AS c, MAX(x) AS mx, AVG(v) AS av FROM fx "
                       "WHERE r < 2 GROUP BY k) x JOIN dm ON dm.k = x.k"),
           std::string(
               "WITH x AS (SELECT k, r, COUNT(DISTINCT v) AS cd FROM fx "
               "GROUP BY k, r) SELECT dm.cat, x.r, x.cd FROM x JOIN dm "
               "ON x.k = dm.k"),
       }) {
    EXPECT_TRUE(ExpectParity(rule, sql)) << sql;
  }
  // The other side must be unique on the join key, and the join must read
  // only grouping keys.
  for (const std::string& sql : {
           std::string("SELECT q.w, x.s FROM (SELECT k1, SUM(v) AS s FROM p "
                       "GROUP BY k1) x JOIN q ON x.k1 = q.k1"),
           std::string("SELECT dm.cat FROM (SELECT k, COUNT(*) AS c FROM fx "
                       "GROUP BY k) x JOIN dm ON x.c = dm.k"),
       }) {
    EXPECT_FALSE(ExpectParity(rule, sql)) << sql;
  }
  // Dimension columns whose GROUP BY key canonicalization would alter
  // observable values (DOUBLE -0.0 -> +0.0, und:ci 'Alice' -> 'alice') are
  // carried through ANY_VALUE instead of GROUP BY keys, so the rule fires with
  // exact value parity. Volatile projections above the aggregate stay excluded.
  {
    TransactionContext ctx = database_->BeginContext();
    Run(on_.get(), &ctx,
        "CREATE TABLE dm_dbl (k INT64 PRIMARY KEY, x FLOAT64)");
    Run(on_.get(), &ctx, "INSERT INTO dm_dbl VALUES (1, -0.0), (2, 1.5)");
    Run(on_.get(), &ctx,
        "CREATE TABLE dm_ci (k INT64 PRIMARY KEY, "
        "label STRING(MAX) COLLATE 'und:ci')");
    Run(on_.get(), &ctx, "INSERT INTO dm_ci VALUES (1, 'Alice'), (2, 'Bob')");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  EXPECT_TRUE(ExpectParity(
      rule,
      "SELECT IEEE_DIVIDE(1.0, d.x), x.s FROM (SELECT k, SUM(v) AS s FROM fx "
      "GROUP BY k) x JOIN dm_dbl d ON x.k = d.k"));
  EXPECT_TRUE(
      ExpectParity(rule,
                   "SELECT d.label, x.s FROM (SELECT k, SUM(v) AS s FROM fx "
                   "GROUP BY k) x JOIN dm_ci d ON x.k = d.k"));
  EXPECT_TRUE(ExpectParity(
      rule,
      "SELECT dm.cat, x.s FROM "
      "(SELECT p.k1 AS k, SUM(q.w) AS s FROM p JOIN q ON p.id = q.id "
      " GROUP BY p.k1) x JOIN dm ON x.k = dm.k"));
  EXPECT_FALSE(RuleApplied(
      rule,
      "SELECT dm.cat, x.s, x.r FROM (SELECT k, SUM(v) AS s, RAND() AS r "
      "FROM fx GROUP BY k) x JOIN dm ON x.k = dm.k"));
}

TEST_F(CascadesRuleParityTest, SelfJoinAggToWindowOuterFilterMultiAggMultiKey) {
  const std::string rule = "self_join_agg_to_window";
  // Outer-table single-table residual filter applied above the window.
  EXPECT_TRUE(ExpectParity(
      rule,
      "SELECT a.id, a.v, b.s FROM "
      "(SELECT id, k1, v FROM p WHERE v >= 2) a "
      "JOIN (SELECT k1, SUM(v) AS s FROM p GROUP BY k1) b ON a.k1 = b.k1"));
  // Multiple aggregate functions sharing one window.
  EXPECT_TRUE(
      ExpectParity(rule,
                   "SELECT a.id, b.s, b.c, b.mx FROM p a "
                   "JOIN (SELECT k1, SUM(v) AS s, COUNT(*) AS c, MAX(v) AS mx "
                   "      FROM p GROUP BY k1) b ON a.k1 = b.k1"));
  // Multiple group keys (all matched) vs partial-key join (must not fire).
  EXPECT_TRUE(
      ExpectParity(rule,
                   "SELECT a.id, b.s FROM p a "
                   "JOIN (SELECT k1, k2, SUM(v) AS s FROM p GROUP BY k1, k2) b "
                   "ON a.k1 = b.k1 AND a.k2 = b.k2 WHERE a.v > 0"));
  EXPECT_FALSE(
      ExpectParity(rule,
                   "SELECT a.id, b.s FROM p a "
                   "JOIN (SELECT k1, k2, SUM(v) AS s FROM p GROUP BY k1, k2) b "
                   "ON a.k1 = b.k1"));
}

TEST(CascadesTest, ProjectionAliasShadowDoesNotPolluteColumnIdOrOmitSort) {
  // Memo-level: `5 AS a, a AS a_real` and `id AS a, a AS a_real` must not
  // pollute base column `t.a`'s ColumnId with constant/NOT NULL flags, and
  // `OrderDfsa` must not bypass `Sort` on a shadowed projection alias.
  {
    const Schema sc(
        "t",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    cascades::Memo memo;
    memo.SetTableSchemas({{"t", sc}});
    const cascades::GroupId scan_g = memo.Build({"t"});
    const cascades::GroupId proj_const =
        memo.EnsureDerivedGroup({"t"}, "proj_shadow_const");
    ASSERT_TRUE(memo.AddExpression(
        proj_const,
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .children = {scan_g},
            .target_list = {
                NamedExpression("id", ColumnValueExp(ColumnName("t", "id"))),
                NamedExpression("a", ConstantValueExp(Value(int64_t{5}))),
                NamedExpression("a_real",
                                ColumnValueExp(ColumnName("t", "a")))}}));
    const cascades::GroupId proj_nn =
        memo.EnsureDerivedGroup({"t"}, "proj_shadow_nn");
    ASSERT_TRUE(memo.AddExpression(
        proj_nn,
        cascades::LogicalExpression{
            .operation = cascades::LogicalOperator::kProjection,
            .children = {scan_g},
            .target_list = {
                NamedExpression("id", ColumnValueExp(ColumnName("t", "id"))),
                NamedExpression("a", ColumnValueExp(ColumnName("t", "id"))),
                NamedExpression("a_real",
                                ColumnValueExp(ColumnName("t", "a")))}}));

    memo.EnsureLogicalProperties(proj_const);
    memo.EnsureLogicalProperties(proj_nn);
    const auto a_cid = memo.ResolveColumnId(ColumnName("t", "a"));
    ASSERT_TRUE(a_cid.has_value());

    const auto& lpc = memo.Get(proj_const).logical_properties;
    EXPECT_FALSE(lpc.constant_column_ids.Test(a_cid->value));
    EXPECT_FALSE(lpc.not_null_column_ids.Test(a_cid->value));
    EXPECT_FALSE(lpc.IsConstant("t.a"));
    EXPECT_FALSE(lpc.IsNotNull("t.a"));
    const auto& lpn = memo.Get(proj_nn).logical_properties;
    EXPECT_FALSE(lpn.not_null_column_ids.Test(a_cid->value));
    EXPECT_FALSE(lpn.IsNotNull("t.a"));
  }

  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSql frontend unavailable";
  }

  auto db = Database::Create("proj_shadow_" + RandomString()).MoveValue();
  SqlEngine engine(*db);
  engine.SetBypassPlanCache(true);
  engine.SetBypassTemplateCache(true);
  auto run = [&](TransactionContext& ctx, const std::string& sql) {
    StatusOr<Executor> prep = engine.Prepare(ctx, sql);
    EXPECT_TRUE(prep.HasValue()) << sql << "\n" << engine.LastError();
    std::vector<Row> rows;
    if (!prep.HasValue()) {
      return rows;
    }
    Row row;
    while (prep.Value()->Next(&row, nullptr)) {
      rows.push_back(row);
    }
    return rows;
  };
  {
    TransactionContext ctx = db->BeginContext();
    (void)run(ctx, "CREATE TABLE t (id INT64 PRIMARY KEY, a INT64, b INT64)");
    (void)run(ctx,
              "INSERT INTO t VALUES (1, 30, 1), (2, 10, 1), (3, 20, 1), "
              "(4, NULL, 1)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ctx = db->BeginContext();
  const auto check_order = [&](const std::string& sql,
                               const std::vector<std::optional<int64_t>>& exp,
                               bool expect_sort) {
    const auto rows = run(ctx, sql);
    ASSERT_EQ(rows.size(), exp.size()) << sql;
    for (size_t i = 0; i < exp.size(); ++i) {
      if (!exp[i].has_value()) {
        EXPECT_TRUE(rows[i].values_[2].IsNull()) << sql << " row " << i;
      } else {
        ASSERT_FALSE(rows[i].values_[2].IsNull()) << sql << " row " << i;
        EXPECT_EQ(rows[i].values_[2].value.int_value, *exp[i])
            << sql << " row " << i;
      }
    }
    if (expect_sort) {
      std::string explain_text;
      for (const Row& r : run(ctx, "EXPLAIN " + sql)) {
        for (const Value& v : r.values_) {
          explain_text += v.AsString();
          explain_text.push_back('\n');
        }
      }
      EXPECT_NE(explain_text.find("Sort"), std::string::npos) << sql << "\n"
                                                              << explain_text;
    }
  };

  check_order(
      "SELECT id, a, a_real FROM (SELECT id, 5 AS a, a AS a_real FROM t) s "
      "ORDER BY a_real",
      {std::nullopt, 10, 20, 30}, /*expect_sort=*/true);
  check_order(
      "SELECT id, a, a_real FROM (SELECT id, 5 AS a, a AS a_real FROM t) s "
      "ORDER BY a_real NULLS LAST",
      {10, 20, 30, std::nullopt}, /*expect_sort=*/true);
  check_order(
      "SELECT id, a, a_real FROM (SELECT id, 5 AS a, a AS a_real FROM t) s "
      "ORDER BY a_real DESC",
      {30, 20, 10, std::nullopt}, /*expect_sort=*/true);
  check_order(
      "SELECT id, a, a_real FROM (SELECT id, id AS a, a AS a_real FROM t) s "
      "ORDER BY a_real NULLS LAST",
      {10, 20, 30, std::nullopt}, /*expect_sort=*/true);
  check_order(
      "SELECT id, a, a_real FROM (SELECT id, b AS a, a AS a_real FROM t) s "
      "WHERE s.a = 1 ORDER BY a_real",
      {std::nullopt, 10, 20, 30}, /*expect_sort=*/true);
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

}  // namespace tinylamb
