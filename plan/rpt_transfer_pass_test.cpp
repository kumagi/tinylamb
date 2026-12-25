/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/rpt_transfer_pass.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/executor_base.hpp"
#include "executor/high_ir.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/sort_plan.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

class ScopedDisableRpt {  // NOLINT(cppcoreguidelines-special-member-functions)
 public:
  ScopedDisableRpt() {
    const char* prev = ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_RPT");
    if (prev != nullptr) {
      had_prev_ = true;
      prev_ = prev;
    }
    ::tinylamb::platform::SetEnv("TINYLAMB_DISABLE_RPT", "1", 1);
  }
  ScopedDisableRpt(const ScopedDisableRpt&) = delete;
  ScopedDisableRpt& operator=(const ScopedDisableRpt&) = delete;
  ~ScopedDisableRpt() {
    if (had_prev_) {
      ::tinylamb::platform::SetEnv("TINYLAMB_DISABLE_RPT", prev_.c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_DISABLE_RPT");
    }
  }

 private:
  bool had_prev_{false};
  std::string prev_;
};

class
    ScopedDisableRptBackward {  // NOLINT(cppcoreguidelines-special-member-functions)
 public:
  ScopedDisableRptBackward() {
    const char* prev =
        ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_RPT_BACKWARD");
    if (prev != nullptr) {
      had_prev_ = true;
      prev_ = prev;
    }
    ::tinylamb::platform::SetEnv("TINYLAMB_DISABLE_RPT_BACKWARD", "1", 1);
  }
  ScopedDisableRptBackward(const ScopedDisableRptBackward&) = delete;
  ScopedDisableRptBackward& operator=(const ScopedDisableRptBackward&) = delete;
  ~ScopedDisableRptBackward() {
    if (had_prev_) {
      ::tinylamb::platform::SetEnv("TINYLAMB_DISABLE_RPT_BACKWARD",
                                   prev_.c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_DISABLE_RPT_BACKWARD");
    }
  }

 private:
  bool had_prev_{false};
  std::string prev_;
};

std::vector<Row> Drain(ExecutorBase* executor) {
  std::vector<Row> rows;
  Row row;
  RowPosition position;
  while (executor->Next(&row, &position)) {
    rows.push_back(std::move(row));
    row = Row();
  }
  return rows;
}

std::vector<std::string> Text(const std::vector<Row>& rows) {
  std::vector<std::string> out;
  out.reserve(rows.size());
  for (const Row& row : rows) {
    std::string text;
    for (size_t i = 0; i < row.values_.size(); ++i) {
      if (i != 0) {
        text.push_back('|');
      }
      std::ostringstream cell;
      cell << row[i];
      text.append(cell.str());
    }
    out.push_back(std::move(text));
  }
  return out;
}

std::vector<std::string> SortedText(const std::vector<Row>& rows) {
  std::vector<std::string> out = Text(rows);
  std::ranges::sort(out);
  return out;
}

TableStatistics MakeStats(const Schema& schema, size_t rows) {
  TableStatistics ts(schema);
  std::vector<ColumnStats> cols;
  cols.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    cols.emplace_back(schema.GetColumn(i).Type());
  }
  ts.Assign(rows, std::move(cols));
  return ts;
}

TableStatistics MakeMeasuredStats(const Schema& schema, size_t rows,
                                  const std::vector<size_t>& ndvs) {
  TableStatistics ts(schema);
  std::vector<ColumnStats> cols;
  cols.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ValueType vt = schema.GetColumn(i).Type();
    if (i < ndvs.size() && ndvs[i] > 0) {
      cols.push_back(
          ColumnStats::FromRawParts(vt, rows, 0, ndvs[i], {}, {}, {}, {}, 0.0));
    } else {
      cols.emplace_back(vt);
    }
  }
  ts.Assign(rows, std::move(cols), /*layout_generation=*/1,
            /*is_measured=*/true);
  return ts;
}

// ---------------------------------------------------------------------------
// Unit tests for ExtractRptForwardPlan and PipelineLowering stage emission.
// ---------------------------------------------------------------------------

class RptTransferPassTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prefix_ = "rpt_pass_test-" + RandomString();
    database_ = Database::Create(prefix_).MoveValue();
    TransactionContext setup = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, fact,
        database_->CreateTable(
            setup, Schema("fact", {Column("d1_k", ValueType::kInt64),
                                   Column("d2_k", ValueType::kInt64),
                                   Column("v", ValueType::kInt64)})));
    fact_ = std::make_unique<Table>(std::move(fact));

    ASSIGN_OR_ASSERT_FAIL(
        Table, d1,
        database_->CreateTable(
            setup, Schema("d1", {Column("k", ValueType::kInt64),
                                 Column("d2_k", ValueType::kInt64)})));
    d1_ = std::make_unique<Table>(std::move(d1));

    ASSIGN_OR_ASSERT_FAIL(
        Table, d2,
        database_->CreateTable(
            setup, Schema("d2", {Column("k", ValueType::kInt64),
                                 Column("flag", ValueType::kInt64)})));
    d2_ = std::make_unique<Table>(std::move(d2));
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }

  void TearDown() override {
    fact_.reset();
    d1_.reset();
    d2_.reset();
    database_->DeleteAll();
  }

  std::string prefix_;
  std::unique_ptr<Database> database_;
  std::unique_ptr<Table> fact_;
  std::unique_ptr<Table> d1_;
  std::unique_ptr<Table> d2_;
};

TEST_F(RptTransferPassTest, GroupKeyTransferCannotSuppressAggregateErrors) {
  const auto fact = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 10000));
  const auto dim =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 10));
  const auto transfer = [&](AggregationType kind, Expression input) {
    auto grouped = std::make_shared<HashAggregatePlan>(
        fact,
        AggregatePayload{
            .group_keys = {{"key", ColumnValueExp("fact.d1_k")}},
            .aggregates = {{"result", AggregateExpressionExp(kind, input)}},
            .estimated_groups = 1000});
    auto join = std::make_shared<ProductPlan>(
        grouped,
        std::vector<ColumnName>{grouped->GetSchema().GetColumn(0).Name()}, dim,
        std::vector<ColumnName>{ColumnName("d1.k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
    auto high = ImportHigh(join);
    EXPECT_TRUE(high.Valid()) << high.GetStatus();
    return ExtractRptForwardPlan(high).edges.size();
  };
  auto value = ColumnValueExp("fact.v");
  auto quotient = BinaryExpressionExp(value, BinaryOperation::kDivide,
                                      ColumnValueExp("fact.d2_k"));

  EXPECT_EQ(transfer(AggregationType::kMin, value), 1U);
  EXPECT_EQ(transfer(AggregationType::kMin, quotient), 0U);
  EXPECT_EQ(transfer(AggregationType::kSum, value), 0U);
}

TEST_F(RptTransferPassTest, SnowflakeThreeTableForwardOrder) {
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 10000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 200));
  Plan d2_scan =
      std::make_shared<FullScanPlan>(*d2_, MakeStats(d2_->GetSchema(), 10));

  // (fact JOIN d1 ON fact.d1_k = d1.k) JOIN d2 ON d1.d2_k = d2.k
  Plan join1 = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_scan,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  Plan join2 = std::make_shared<ProductPlan>(
      join1, std::vector<ColumnName>{ColumnName("d1", "d2_k")}, d2_scan,
      std::vector<ColumnName>{ColumnName("d2", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);

  const RptTransferPlan rpt = ExtractRptForwardPlan(ImportHigh(join2));
  EXPECT_EQ(rpt.components_analyzed, 1U);
  ASSERT_EQ(rpt.edges.size(), 2U);

  // Bottom-up Forward order: D2 -> D1 (hop 1) must precede D1 -> Fact (hop 2).
  EXPECT_EQ(rpt.edges[0].src_leaf, d2_scan->ResourceId());
  EXPECT_EQ(rpt.edges[0].dst_leaf, d1_scan->ResourceId());
  EXPECT_EQ(rpt.edges[0].hop_depth, 1U);
  EXPECT_EQ(rpt.edges[0].src_key_slots, (std::vector<slot_t>{0}));
  EXPECT_EQ(rpt.edges[0].dst_key_slots, (std::vector<slot_t>{1}));

  EXPECT_EQ(rpt.edges[1].src_leaf, d1_scan->ResourceId());
  EXPECT_EQ(rpt.edges[1].dst_leaf, fact_scan->ResourceId());
  EXPECT_EQ(rpt.edges[1].hop_depth, 2U);
  EXPECT_EQ(rpt.edges[1].src_key_slots, (std::vector<slot_t>{0}));
  EXPECT_EQ(rpt.edges[1].dst_key_slots, (std::vector<slot_t>{0}));
}

TEST_F(RptTransferPassTest, CyclicTriangleBreaksCycleViaSpanningTree) {
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 5000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 200));
  Plan d2_scan =
      std::make_shared<FullScanPlan>(*d2_, MakeStats(d2_->GetSchema(), 20));

  // Triangle: fact.d1_k = d1.k, fact.d2_k = d2.k, AND d1.d2_k = d2.k.
  Plan join1 = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_scan,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  Plan join2 = std::make_shared<ProductPlan>(
      join1,
      std::vector<ColumnName>{ColumnName("fact", "d2_k"),
                              ColumnName("d1", "d2_k")},
      d2_scan,
      std::vector<ColumnName>{ColumnName("d2", "k"), ColumnName("d2", "k")},
      HashJoinMode::kInMemory, JoinKind::kInner);

  const RptTransferPlan rpt = ExtractRptForwardPlan(ImportHigh(join2));
  EXPECT_EQ(rpt.components_analyzed, 1U);
  // MST yields at most 2 forward edges plus 1 cycle-closing 2nd-pass edge
  // (d2 -> d1), with no duplicate directed pairs and fact never a source.
  EXPECT_LE(rpt.forward_edges, 2U);
  EXPECT_EQ(rpt.cycle_edges, 1U);
  EXPECT_LE(rpt.edges.size(), 3U);
  std::set<std::pair<uint64_t, uint64_t>> seen;
  for (const RptTransferEdge& edge : rpt.edges) {
    EXPECT_NE(edge.src_leaf, fact_scan->ResourceId())
        << "LargestRoot (fact) must be a sink, never a forward source";
    EXPECT_TRUE(seen.emplace(edge.src_leaf, edge.dst_leaf).second);
  }

  RptTransferOptions no_cycle;
  no_cycle.enable_cycle_pass = false;
  const RptTransferPlan tree_only =
      ExtractRptForwardPlan(ImportHigh(join2), no_cycle);
  EXPECT_LE(tree_only.edges.size(), 2U);
  EXPECT_EQ(tree_only.cycle_edges, 0U);
}

TEST_F(RptTransferPassTest, LeftOuterJoinIsolatesPreservedSide) {
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 10000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 10));

  Plan left_join = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_scan,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kLeftOuter);

  const RptTransferPlan rpt = ExtractRptForwardPlan(ImportHigh(left_join));
  EXPECT_TRUE(rpt.empty());
}

TEST_F(RptTransferPassTest, UnselectiveSourcePrunedByRatio) {
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 600));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 500));

  Plan join = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_scan,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);

  const RptTransferPlan rpt = ExtractRptForwardPlan(ImportHigh(join));
  EXPECT_TRUE(rpt.empty());
  EXPECT_GE(rpt.edges_pruned_unselective, 1U);
}

TEST_F(RptTransferPassTest, SmallJoinKeepsFilterLocalUntilProbeGrows) {
  auto make_join = [&](size_t probe_rows) {
    Plan probe = std::make_shared<FullScanPlan>(
        *fact_, MakeStats(fact_->GetSchema(), probe_rows));
    Plan build =
        std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 4));
    return std::make_shared<ProductPlan>(
        probe, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, build,
        std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
  };

  const auto small = ExtractRptForwardPlan(ImportHigh(make_join(8)));
  const auto large = ExtractRptForwardPlan(ImportHigh(make_join(10000)));

  EXPECT_TRUE(small.empty());
  EXPECT_EQ(large.forward_edges, 1U);
}

TEST_F(RptTransferPassTest,
       UsesBoundKeysAfterPlanDestructionAndStopsAtSharedCte) {
  auto make_high = [&](bool shared) {
    auto probe = std::make_shared<FullScanPlan>(
        *fact_, MakeStats(fact_->GetSchema(), 10000));
    auto scan =
        std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 4));
    auto alias = std::make_shared<RelationRenamePlan>(scan, "dim", "d1");
    alias->SetSharedCte(shared);
    return ImportHigh(std::make_shared<ProductPlan>(
        probe, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, alias,
        std::vector<ColumnName>{ColumnName("dim", "k")},
        HashJoinMode::kInMemory, JoinKind::kInner));
  };
  auto local = make_high(false);
  auto shared = make_high(true);
  ASSERT_SUCCESS(local.GetStatus());
  ASSERT_SUCCESS(shared.GetStatus());

  const auto transfers = ExtractRptForwardPlan(local);
  const auto isolated = ExtractRptForwardPlan(shared);

  ASSERT_EQ(transfers.edges.size(), 1U);
  const auto& edge = transfers.edges.front();
  const auto code = local.Instructions();
  ASSERT_LT(edge.src_subtree, code.size());
  EXPECT_EQ(code[edge.src_subtree].op, HighOp::kAlias);
  const auto& join = code[local.Output().producer];
  EXPECT_EQ(edge.src_key_slots, join.inputs[1].keys);
  EXPECT_EQ(edge.dst_key_slots, join.inputs[0].keys);
  EXPECT_EQ(edge.dst_leaf, code[join.inputs[0].producer].resource_id);
  EXPECT_TRUE(isolated.empty());
}

TEST_F(RptTransferPassTest, SemiReductionDoesNotRescanProbeKeys) {
  Plan probe =
      std::make_shared<FullScanPlan>(*fact_, MakeStats(fact_->GetSchema(), 5));
  Plan build =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 200));
  auto join = std::make_shared<ProductPlan>(
      probe, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, build,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kSemi);

  const auto plain = ExtractRptForwardPlan(ImportHigh(join));
  join->PreferSemiReduction();
  const auto reduced = ExtractRptForwardPlan(ImportHigh(join));

  EXPECT_EQ(plain.forward_edges, 1U);
  EXPECT_TRUE(reduced.empty());
}

TEST_F(RptTransferPassTest, NullSafeEquiJoinIsExcluded) {
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 10000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 10));

  auto join = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_scan,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  join->SetJoinNotes({true}, Expression());

  const RptTransferPlan rpt = ExtractRptForwardPlan(ImportHigh(join));
  EXPECT_TRUE(rpt.empty());
}

TEST_F(RptTransferPassTest, LeftOuterTransfersPreservedLeftToRightOnly) {
  Plan small_left =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 10));
  Plan big_right = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 10000));
  auto small_to_big = std::make_shared<ProductPlan>(
      small_left, std::vector<ColumnName>{ColumnName("d1", "k")}, big_right,
      std::vector<ColumnName>{ColumnName("fact", "d1_k")},
      HashJoinMode::kInMemory, JoinKind::kLeftOuter);

  const RptTransferPlan forward_ok =
      ExtractRptForwardPlan(ImportHigh(small_to_big));
  ASSERT_EQ(forward_ok.edges.size(), 1U);
  EXPECT_EQ(forward_ok.edges.front().src_est_rows, 10U);
  EXPECT_EQ(forward_ok.edges.front().dst_est_rows, 10000U);

  // Reverse (big L LEFT JOIN small R) must NEVER filter preserved left side L.
  Plan big_left = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 10000));
  Plan small_right =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 10));
  auto big_to_small = std::make_shared<ProductPlan>(
      big_left, std::vector<ColumnName>{ColumnName("fact", "d1_k")},
      small_right, std::vector<ColumnName>{ColumnName("d1", "k")},
      HashJoinMode::kInMemory, JoinKind::kLeftOuter);

  const RptTransferPlan reverse_blocked =
      ExtractRptForwardPlan(ImportHigh(big_to_small));
  EXPECT_TRUE(reverse_blocked.empty());
}

TEST_F(RptTransferPassTest, AntiJoinTransfersPreservedLeftToRightOnly) {
  Plan small_left =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 10));
  Plan big_right = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 10000));
  auto small_to_big = std::make_shared<ProductPlan>(
      small_left, std::vector<ColumnName>{ColumnName("d1", "k")}, big_right,
      std::vector<ColumnName>{ColumnName("fact", "d1_k")},
      HashJoinMode::kInMemory, JoinKind::kAnti);

  const RptTransferPlan forward_ok =
      ExtractRptForwardPlan(ImportHigh(small_to_big));
  ASSERT_EQ(forward_ok.edges.size(), 1U);
  EXPECT_EQ(forward_ok.edges.front().src_est_rows, 10U);
  EXPECT_EQ(forward_ok.edges.front().dst_est_rows, 10000U);

  Plan big_left = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 10000));
  Plan small_right =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 10));
  auto big_to_small = std::make_shared<ProductPlan>(
      big_left, std::vector<ColumnName>{ColumnName("fact", "d1_k")},
      small_right, std::vector<ColumnName>{ColumnName("d1", "k")},
      HashJoinMode::kInMemory, JoinKind::kAnti);

  const RptTransferPlan reverse_blocked =
      ExtractRptForwardPlan(ImportHigh(big_to_small));
  EXPECT_TRUE(reverse_blocked.empty());
}

TEST_F(RptTransferPassTest,
       PipelineLoweringEmitsRptTransferBuildStageForSnowflake) {
  // Populate tables so we can also verify end-to-end pruning telemetry.
  {
    TransactionContext w = database_->BeginContext();
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(
          d2_->Insert(w.txn_, Row({Value(i), Value(int64_t{1})})).GetStatus());
    }
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          d1_->Insert(w.txn_, Row({Value(i), Value(i % 100)})).GetStatus());
    }
    for (int64_t i = 0; i < 2000; ++i) {
      ASSERT_SUCCESS(
          fact_->Insert(w.txn_, Row({Value(i % 200), Value(i % 100), Value(i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.txn_.PreCommit());
  }

  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 2000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 200));
  Plan d2_scan =
      std::make_shared<FullScanPlan>(*d2_, MakeStats(d2_->GetSchema(), 10));

  // Bushy/right-deep shape: (d2 JOIN d1) JOIN fact.
  // Here d1 is inside a 2-leaf build subtree, so d1 -> fact cannot piggyback
  // on a single-leaf HashBuild and must emit a standalone RptTransferBuild.
  Plan dim_join = std::make_shared<ProductPlan>(
      d2_scan, std::vector<ColumnName>{ColumnName("d2", "k")}, d1_scan,
      std::vector<ColumnName>{ColumnName("d1", "d2_k")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  Plan top_join = std::make_shared<ProductPlan>(
      dim_join, std::vector<ColumnName>{ColumnName("d1", "k")}, fact_scan,
      std::vector<ColumnName>{ColumnName("fact", "d1_k")},
      HashJoinMode::kInMemory, JoinKind::kInner);

  TransactionContext ctx = database_->BeginReadOnlyContext();
  {
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(top_join, ctx));
    size_t rpt_stage_count = 0;
    for (const PipelineStage& stage : graph.stages) {
      if (stage.name.starts_with("RptTransferBuild")) {
        ++rpt_stage_count;
      }
    }
    EXPECT_GE(rpt_stage_count, 1U);
    ASSERT_FALSE(graph.stages.empty());
    EXPECT_TRUE(graph.stages.front().name.starts_with("RptTransferBuild"))
        << "Standalone RPT stages must precede main-plan stages";
  }
  {
    ResetRuntimeFilterPushdownTelemetry();
    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(top_join, ctx));
    const std::vector<Row> with_rpt = Drain(exec.get());
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    const auto telemetry = GetRuntimeFilterPushdownTelemetry();
    uint64_t total_rejected = 0;
    for (const auto& rec : telemetry) {
      total_rejected += rec.rejected_rows;
    }
    EXPECT_GT(total_rejected, 0U)
        << "Expected RPT filter pushdown to reject non-matching rows";

    ScopedDisableRpt disable_rpt;
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph_off,
                          PipelineLowering::Lower(top_join, ctx));
    for (const PipelineStage& stage : graph_off.stages) {
      EXPECT_FALSE(stage.name.starts_with("RptTransferBuild")) << stage.name;
    }
    ASSIGN_OR_ASSERT_FAIL(Executor, exec_off,
                          PipelineLowering::LowerToExecutor(top_join, ctx));
    const std::vector<Row> without_rpt = Drain(exec_off.get());
    EXPECT_EQ(exec_off->GetStatus(), Status::kSuccess);
    EXPECT_EQ(SortedText(with_rpt), SortedText(without_rpt));
  }
  EXPECT_SUCCESS(ctx.Abort());
}

TEST_F(RptTransferPassTest,
       BackwardPassStarJoinPrunesLargeUnselectiveDimensionWithoutEcho) {
  // Star join: d2 (50 rows, selective) -> fact (50000 rows) <- d1 (5000 rows,
  // unselective). Expect Forward d2 -> fact (promoted to standalone) and
  // Backward fact -> d1, with NO echo back to d2.
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 50000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 5000));
  Plan d2_scan =
      std::make_shared<FullScanPlan>(*d2_, MakeStats(d2_->GetSchema(), 500));
  Expression flag_eq =
      BinaryExpressionExp(ColumnValueExp("flag"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  Plan d2_sel = std::make_shared<SelectionPlan>(
      d2_scan, flag_eq, MakeStats(d2_->GetSchema(), 50));

  auto join1 = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d2_k")}, d2_sel,
      std::vector<ColumnName>{ColumnName("d2", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  // Even when join1 already prefers native dynamic filter, Backward on fact
  // must promote d2 -> fact to standalone so fact's Backward scan sees it.
  join1->PreferDynamicFilter(/*build_left=*/false);
  Plan join2 = std::make_shared<ProductPlan>(
      join1, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_scan,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);

  const RptTransferPlan rpt = ExtractRptForwardPlan(ImportHigh(join2));
  EXPECT_EQ(rpt.components_analyzed, 1U);
  EXPECT_GE(rpt.forward_edges, 1U);
  EXPECT_EQ(rpt.backward_edges, 1U);
  ASSERT_EQ(rpt.edges.size(), rpt.forward_edges + rpt.backward_edges);

  bool saw_fwd_d2_to_fact = false;
  bool saw_bwd_fact_to_d1 = false;
  bool saw_bwd_echo_to_d2 = false;
  size_t last_fwd_idx = 0;
  size_t first_bwd_idx = rpt.edges.size();
  for (size_t i = 0; i < rpt.edges.size(); ++i) {
    const RptTransferEdge& e = rpt.edges[i];
    if (e.direction == RptTransferDirection::kForward) {
      last_fwd_idx = i;
      if (e.src_leaf == d2_scan->ResourceId() &&
          e.dst_leaf == fact_scan->ResourceId()) {
        saw_fwd_d2_to_fact = true;
        EXPECT_EQ(e.producer_join, 0U)
            << "Forward edge feeding a Backward source must be standalone";
      }
    } else {
      first_bwd_idx = std::min(first_bwd_idx, i);
      EXPECT_EQ(e.producer_join, 0U);
      if (e.src_leaf == fact_scan->ResourceId() &&
          e.dst_leaf == d1_scan->ResourceId()) {
        saw_bwd_fact_to_d1 = true;
        EXPECT_EQ(e.hop_depth, 1U);
        EXPECT_EQ(e.src_key_slots, (std::vector<slot_t>{0}));
        EXPECT_EQ(e.dst_key_slots, (std::vector<slot_t>{0}));
      }
      if (e.dst_leaf == d2_scan->ResourceId()) {
        saw_bwd_echo_to_d2 = true;
      }
    }
  }
  EXPECT_TRUE(saw_fwd_d2_to_fact);
  EXPECT_TRUE(saw_bwd_fact_to_d1);
  EXPECT_FALSE(saw_bwd_echo_to_d2);
  EXPECT_LT(last_fwd_idx, first_bwd_idx)
      << "Forward edges must precede Backward edges in topological order";

  RptTransferOptions no_bwd_opts;
  no_bwd_opts.enable_backward = false;
  const RptTransferPlan fwd_only =
      ExtractRptForwardPlan(ImportHigh(join2), no_bwd_opts);
  EXPECT_EQ(fwd_only.backward_edges, 0U);
}

TEST_F(RptTransferPassTest, BackwardPassSingleBranchDoesNotEcho) {
  // Single selective branch d1 (2000 rows) -> fact (50000 rows, no local pred).
  // No Backward edge should echo back to d1.
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 50000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 2000));
  Plan join = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_scan,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);

  const RptTransferPlan rpt = ExtractRptForwardPlan(ImportHigh(join));
  EXPECT_EQ(rpt.backward_edges, 0U);
}

TEST_F(RptTransferPassTest, BackwardPassTwoHopChainFromLargestRoot) {
  // Chain: fact (50000 rows, selective local pred) -> d1 (5000 rows) -> d2
  // (3000 rows). Expect 2-hop Backward chain: fact -> d1 (hop 1), d1 -> d2
  // (hop 2).
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 50000));
  Expression v_gt =
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{7})));
  Plan fact_sel = std::make_shared<SelectionPlan>(
      fact_scan, v_gt, MakeStats(fact_->GetSchema(), 50000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 5000));
  Plan d2_scan =
      std::make_shared<FullScanPlan>(*d2_, MakeStats(d2_->GetSchema(), 3000));
  ASSERT_GT(fact_sel->EmitRowCount(), d1_scan->EmitRowCount());

  Plan join1 = std::make_shared<ProductPlan>(
      fact_sel, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_scan,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  Plan join2 = std::make_shared<ProductPlan>(
      join1, std::vector<ColumnName>{ColumnName("d1", "d2_k")}, d2_scan,
      std::vector<ColumnName>{ColumnName("d2", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);

  const RptTransferPlan rpt = ExtractRptForwardPlan(ImportHigh(join2));
  EXPECT_EQ(rpt.backward_edges, 2U);
  std::vector<const RptTransferEdge*> bwd;
  for (const RptTransferEdge& e : rpt.edges) {
    if (e.direction == RptTransferDirection::kBackward) {
      bwd.push_back(&e);
    }
  }
  ASSERT_EQ(bwd.size(), 2U);
  EXPECT_EQ(bwd[0]->src_leaf, fact_scan->ResourceId());
  EXPECT_EQ(bwd[0]->dst_leaf, d1_scan->ResourceId());
  EXPECT_EQ(bwd[0]->hop_depth, 1U);
  EXPECT_EQ(bwd[1]->src_leaf, d1_scan->ResourceId());
  EXPECT_EQ(bwd[1]->dst_leaf, d2_scan->ResourceId());
  EXPECT_EQ(bwd[1]->hop_depth, 2U);
}

TEST_F(RptTransferPassTest,
       PipelineLoweringEmitsBackwardStageAndPrunesDimensionTable) {
  // Populate star join: d2 (20 rows, only k=3 matches flag=1), d1 (2000 rows,
  // unselective), fact (4000 rows where d2_k=3 only pairs with d1_k in [0, 9]).
  {
    TransactionContext w = database_->BeginContext();
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          d2_->Insert(w.txn_, Row({Value(i), Value(int64_t{i == 3 ? 1 : 0})}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 2000; ++i) {
      ASSERT_SUCCESS(
          d1_->Insert(w.txn_, Row({Value(i), Value(i % 20)})).GetStatus());
    }
    for (int64_t i = 0; i < 4000; ++i) {
      const int64_t d2_k = i % 20;
      const int64_t d1_k = (d2_k == 3) ? (i % 10) : (i % 2000);
      ASSERT_SUCCESS(
          fact_->Insert(w.txn_, Row({Value(d1_k), Value(d2_k), Value(i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.txn_.PreCommit());
  }

  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 4000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 2000));
  Plan d2_scan =
      std::make_shared<FullScanPlan>(*d2_, MakeStats(d2_->GetSchema(), 20));
  Expression flag_eq =
      BinaryExpressionExp(ColumnValueExp("flag"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  Plan d2_sel = std::make_shared<SelectionPlan>(d2_scan, flag_eq,
                                                MakeStats(d2_->GetSchema(), 1));

  Plan join1 = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d2_k")}, d2_sel,
      std::vector<ColumnName>{ColumnName("d2", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  Plan join2 = std::make_shared<ProductPlan>(
      join1, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_scan,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);

  TransactionContext ctx = database_->BeginReadOnlyContext();
  {
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(join2, ctx));
    size_t fwd_idx = graph.stages.size();
    size_t bwd_idx = graph.stages.size();
    for (size_t i = 0; i < graph.stages.size(); ++i) {
      const std::string& name = graph.stages[i].name;
      if (name.starts_with("RptTransferBuildBwd")) {
        bwd_idx = std::min(bwd_idx, i);
      } else if (name.starts_with("RptTransferBuild")) {
        fwd_idx = std::min(fwd_idx, i);
      }
    }
    EXPECT_LT(fwd_idx, graph.stages.size())
        << "Expected standalone Forward stage feeding Backward source";
    EXPECT_LT(bwd_idx, graph.stages.size())
        << "Expected standalone Backward stage RptTransferBuildBwd";
    EXPECT_LT(fwd_idx, bwd_idx) << "Forward stage must precede Backward stage";
  }
  {
    ResetRuntimeFilterPushdownTelemetry();
    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(join2, ctx));
    const std::vector<Row> with_bwd = Drain(exec.get());
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    EXPECT_EQ(with_bwd.size(), 200U);
    const auto telemetry = GetRuntimeFilterPushdownTelemetry();
    uint64_t total_rejected = 0;
    for (const auto& rec : telemetry) {
      total_rejected += rec.rejected_rows;
    }
    // Both fact (~3800 rejected) and d1 (~1990 rejected) should be pruned.
    EXPECT_GT(total_rejected, 5000U);

    std::vector<Row> without_bwd;
    {
      ScopedDisableRptBackward disable_bwd;
      ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph_no_bwd,
                            PipelineLowering::Lower(join2, ctx));
      for (const PipelineStage& stage : graph_no_bwd.stages) {
        EXPECT_FALSE(stage.name.starts_with("RptTransferBuildBwd"))
            << stage.name;
      }
      ASSIGN_OR_ASSERT_FAIL(Executor, exec_no_bwd,
                            PipelineLowering::LowerToExecutor(join2, ctx));
      without_bwd = Drain(exec_no_bwd.get());
      EXPECT_EQ(exec_no_bwd->GetStatus(), Status::kSuccess);
    }
    EXPECT_EQ(SortedText(with_bwd), SortedText(without_bwd));

    std::vector<Row> without_rpt;
    {
      ScopedDisableRpt disable_rpt;
      ASSIGN_OR_ASSERT_FAIL(Executor, exec_off,
                            PipelineLowering::LowerToExecutor(join2, ctx));
      without_rpt = Drain(exec_off.get());
      EXPECT_EQ(exec_off->GetStatus(), Status::kSuccess);
    }
    EXPECT_EQ(SortedText(with_bwd), SortedText(without_rpt));
  }
  EXPECT_SUCCESS(ctx.Abort());
}

// ---------------------------------------------------------------------------
// End-to-end SQL equivalence & pruning telemetry tests (RPT on vs off).
// ---------------------------------------------------------------------------

class RptEndToEndSqlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prefix_ = "rpt_e2e_test-" + RandomString();
    database_ = Database::Create(prefix_).MoveValue();
    TransactionContext setup = database_->BeginContext();

    // 3-table INT64 snowflake: d2 (100 rows, 3 match flag=1) -> d1 (1000 rows)
    // -> fact (12000 rows), with NULLs and duplicates on every level.
    ASSIGN_OR_ASSERT_FAIL(
        Table, d2,
        database_->CreateTable(
            setup, Schema("d2", {Column("id", ValueType::kInt64),
                                 Column("flag", ValueType::kInt64),
                                 Column("code", ValueType::kVarChar)})));
    for (int64_t i = 0; i < 100; ++i) {
      const int64_t flag = (i == 5 || i == 17 || i == 42) ? 1 : 0;
      ASSERT_SUCCESS(
          d2.Insert(setup.txn_, Row({Value(i), Value(flag),
                                     Value("c" + std::to_string(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(
        d2.Insert(setup.txn_, Row({Value(), Value(int64_t{1}), Value()}))
            .GetStatus());

    ASSIGN_OR_ASSERT_FAIL(
        Table, d1,
        database_->CreateTable(
            setup, Schema("d1", {Column("id", ValueType::kInt64),
                                 Column("d2_id", ValueType::kInt64),
                                 Column("code", ValueType::kVarChar)})));
    for (int64_t i = 0; i < 1000; ++i) {
      const Value d2_id = (i % 50 == 0) ? Value() : Value(i % 100);
      const Value code =
          (i % 50 == 0) ? Value() : Value("c" + std::to_string(i % 100));
      ASSERT_SUCCESS(
          d1.Insert(setup.txn_, Row({Value(i), d2_id, code})).GetStatus());
    }
    // Duplicate d1.id to verify multi-match semantics.
    ASSERT_SUCCESS(d1.Insert(setup.txn_, Row({Value(int64_t{5}),
                                              Value(int64_t{5}), Value("c5")}))
                       .GetStatus());

    ASSIGN_OR_ASSERT_FAIL(
        Table, fact,
        database_->CreateTable(
            setup, Schema("fact", {Column("d1_id", ValueType::kInt64),
                                   Column("code", ValueType::kVarChar),
                                   Column("v", ValueType::kInt64)})));
    for (int64_t i = 0; i < 12000; ++i) {
      const Value d1_id = (i % 97 == 0) ? Value() : Value(i % 1000);
      const Value code =
          (i % 97 == 0) ? Value() : Value("c" + std::to_string(i % 100));
      ASSERT_SUCCESS(fact.Insert(setup.txn_, Row({d1_id, code, Value(i % 17)}))
                         .GetStatus());
    }

    ASSERT_SUCCESS(setup.txn_.PreCommit());
    std::vector<Row> analyzed;
    ASSERT_SUCCESS(Run("ANALYZE", &analyzed));
  }

  void TearDown() override { database_->DeleteAll(); }

  Status Run(std::string_view sql, std::vector<Row>* rows) {
    TransactionContext context = database_->BeginContext();
    SqlEngine engine(*database_);
    StatusOr<Executor> prepared = engine.Prepare(context, sql);
    if (!prepared.HasValue()) {
      EXPECT_SUCCESS(context.Abort());
      return prepared.GetStatus();
    }
    *rows = Drain(prepared.Value().get());
    if (prepared.Value()->GetStatus() != Status::kSuccess) {
      const Status status = prepared.Value()->GetStatus();
      EXPECT_SUCCESS(context.Abort());
      return status;
    }
    return context.PreCommit();
  }

  std::vector<Row> RunAndAssertMatchesDisabledRpt(std::string_view sql) {
    std::vector<Row> with_rpt;
    EXPECT_SUCCESS(Run(sql, &with_rpt));
    std::vector<Row> without_bwd;
    {
      ScopedDisableRptBackward disable_bwd;
      EXPECT_SUCCESS(Run(sql, &without_bwd));
    }
    EXPECT_EQ(SortedText(with_rpt), SortedText(without_bwd))
        << "SQL (vs no-bwd): " << sql;
    std::vector<Row> without_rpt;
    {
      ScopedDisableRpt disable_rpt;
      EXPECT_SUCCESS(Run(sql, &without_rpt));
    }
    EXPECT_EQ(SortedText(with_rpt), SortedText(without_rpt)) << "SQL: " << sql;
    return with_rpt;
  }

  std::string prefix_;
  std::unique_ptr<Database> database_;
};

TEST_F(RptEndToEndSqlTest, SelectiveBuildFiltersBothUnionAllInputs) {
  const std::string sql =
      "SELECT COUNT(*) FROM "
      "(SELECT d1_id AS k FROM fact UNION ALL SELECT d2_id AS k FROM d1) u "
      "JOIN d2 ON u.k = d2.id WHERE d2.flag = 1";
  std::vector<Row> rows;
  ResetRuntimeFilterPushdownTelemetry();

  const auto status = Run(sql, &rows);
  const auto filters = GetRuntimeFilterPushdownTelemetry();
  DisableRuntimeFilterPushdownTelemetry();

  ASSERT_SUCCESS(status);
  int64_t expected = 31;  // Ten rows per selected d2_id plus duplicate id 5.
  for (int i = 0; i < 12000; ++i) {
    const int k = i % 1000;
    if (i % 97 && (k == 5 || k == 17 || k == 42)) ++expected;
  }
  EXPECT_EQ(rows, std::vector<Row>{Row({Value(expected)})});
  std::set<std::string> targets;
  for (const auto& filter : filters) targets.insert(filter.table_name);
  EXPECT_TRUE(targets.contains("fact"));
  EXPECT_TRUE(targets.contains("d1"));
}

TEST_F(RptEndToEndSqlTest, GroupKeyFilterRetainsErrorsInUnmatchedGroups) {
  const std::string sql =
      "SELECT g.k, g.m FROM "
      "(SELECT d1_id AS k, MIN(1.0 / (d1_id - 10)) AS m FROM fact "
      "GROUP BY d1_id) AS g JOIN d2 ON g.k = d2.id WHERE d2.flag = 1";
  std::vector<Row> rows;

  const auto status = Run(sql, &rows);

  EXPECT_EQ(status, Status::kIsInfinity);
}

TEST_F(RptEndToEndSqlTest, UnionFilterDoesNotHideRejectedRowErrors) {
  const std::string sql =
      "SELECT SUM(u.v) FROM "
      "(SELECT d1_id AS k, 1.0 / (d1_id - 10) AS v FROM fact "
      "UNION ALL SELECT d2_id AS k, 1.0 AS v FROM d1) u "
      "JOIN d2 ON u.k = d2.id WHERE d2.flag = 1";
  std::vector<Row> rows;

  const auto status = Run(sql, &rows);

  EXPECT_EQ(status, Status::kIsInfinity);
}

TEST_F(RptEndToEndSqlTest, SnowflakeTwoHopInt64MatchesAndPrunes) {
  const std::vector<Row> rows = RunAndAssertMatchesDisabledRpt(
      "SELECT COUNT(*), SUM(f.v) "
      "FROM fact f "
      "JOIN d1 ON f.d1_id = d1.id "
      "JOIN d2 ON d1.d2_id = d2.id "
      "WHERE d2.flag = 1");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_GT(rows[0][0].value.int_value, 0);

  RunAndAssertMatchesDisabledRpt(
      "SELECT f.d1_id, d2.id, f.v "
      "FROM fact f "
      "JOIN d1 ON f.d1_id = d1.id "
      "JOIN d2 ON d1.d2_id = d2.id "
      "WHERE d2.flag = 1 "
      "ORDER BY f.d1_id, f.v "
      "LIMIT 25");
}

TEST_F(RptEndToEndSqlTest, SnowflakeTwoHopVarcharAndCompositeKeys) {
  RunAndAssertMatchesDisabledRpt(
      "SELECT d2.code, COUNT(*), SUM(f.v) "
      "FROM fact f "
      "JOIN d1 ON f.d1_id = d1.id AND f.code = d1.code "
      "JOIN d2 ON d1.d2_id = d2.id AND d1.code = d2.code "
      "WHERE d2.flag = 1 "
      "GROUP BY d2.code "
      "ORDER BY d2.code");

  RunAndAssertMatchesDisabledRpt(
      "SELECT COUNT(*) "
      "FROM fact f "
      "JOIN d1 ON f.code = d1.code "
      "JOIN d2 ON d1.code = d2.code "
      "WHERE d2.flag = 1");
}

TEST_F(RptEndToEndSqlTest, OuterSemiAntiAndNullSafeInMultiTableQueries) {
  RunAndAssertMatchesDisabledRpt(
      "SELECT COUNT(*), SUM(f.v) "
      "FROM fact f "
      "LEFT JOIN d1 ON f.d1_id = d1.id "
      "LEFT JOIN d2 ON d1.d2_id = d2.id AND d2.flag = 1");

  RunAndAssertMatchesDisabledRpt(
      "SELECT COUNT(*) "
      "FROM fact f "
      "WHERE f.d1_id IN ("
      "  SELECT d1.id FROM d1 JOIN d2 ON d1.d2_id = d2.id WHERE d2.flag = 1"
      ")");

  RunAndAssertMatchesDisabledRpt(
      "SELECT COUNT(*) "
      "FROM fact f "
      "WHERE f.d1_id NOT IN ("
      "  SELECT d1.id FROM d1 JOIN d2 ON d1.d2_id = d2.id "
      "  WHERE d2.flag = 1 AND d1.id IS NOT NULL"
      ")");

  RunAndAssertMatchesDisabledRpt(
      "SELECT COUNT(*) "
      "FROM d1 "
      "JOIN d2 ON d1.d2_id IS NOT DISTINCT FROM d2.id "
      "WHERE d2.flag = 1");
}

TEST_F(RptEndToEndSqlTest,
       SelfJoinMixedCaseVarcharDisjunctionMatchesDisabledRpt) {
  {
    TransactionContext setup = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, cd,
        database_->CreateTable(
            setup, Schema("cd", {Column("sk", ValueType::kInt64),
                                 Column("marital", ValueType::kVarChar),
                                 Column("edu", ValueType::kVarChar)})));
    const char* maritals[] = {"M", "S", "W", "D", "U"};
    const char* edus[] = {"Advanced Degree", "College", "2 yr Degree",
                          "Primary", "Unknown"};
    for (int64_t i = 0; i < 500; ++i) {
      ASSERT_SUCCESS(
          cd.Insert(setup.txn_,
                    Row({Value(i), Value(maritals[i % 5]), Value(edus[i % 5])}))
              .GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(
        Table, wr,
        database_->CreateTable(
            setup, Schema("wr", {Column("ref_sk", ValueType::kInt64),
                                 Column("ret_sk", ValueType::kInt64)})));
    for (int64_t i = 0; i < 2000; ++i) {
      ASSERT_SUCCESS(
          wr.Insert(setup.txn_, Row({Value(i % 500), Value((i + 5) % 500)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
    std::vector<Row> analyzed;
    ASSERT_SUCCESS(Run("ANALYZE", &analyzed));
  }

  const std::vector<Row> rows = RunAndAssertMatchesDisabledRpt(
      "SELECT COUNT(*) "
      "FROM wr, cd AS cd1, cd AS cd2 "
      "WHERE cd1.sk = wr.ref_sk "
      "  AND cd2.sk = wr.ret_sk "
      "  AND ("
      "    (cd1.marital = 'M' AND cd1.marital = cd2.marital "
      "     AND cd1.edu = 'Advanced Degree' AND cd1.edu = cd2.edu) "
      "    OR (cd1.marital = 'S' AND cd1.marital = cd2.marital "
      "        AND cd1.edu = 'College' AND cd1.edu = cd2.edu) "
      "    OR (cd1.marital = 'W' AND cd1.marital = cd2.marital "
      "        AND cd1.edu = '2 yr Degree' AND cd1.edu = cd2.edu)"
      "  )");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_GT(rows[0][0].value.int_value, 0);
}

TEST_F(RptTransferPassTest,
       BoundaryMergeJoinRecursesAndSpecialTextKeysAreExcluded) {
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 50000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 5000));
  Plan d2_scan =
      std::make_shared<FullScanPlan>(*d2_, MakeStats(d2_->GetSchema(), 500));
  Plan d2_sel = std::make_shared<SelectionPlan>(
      d2_scan,
      BinaryExpressionExp(ColumnValueExp("flag"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      MakeStats(d2_->GetSchema(), 50));
  Plan inner_join = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d2_k")}, d2_sel,
      std::vector<ColumnName>{ColumnName("d2", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  Plan boundary = std::make_shared<MergeJoinPlan>(
      inner_join, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_scan,
      std::vector<ColumnName>{ColumnName("d1", "k")}, JoinKind::kInner);

  const RptTransferPlan nested = ExtractRptForwardPlan(ImportHigh(boundary));

  EXPECT_EQ(nested.components_analyzed, 1U);
  EXPECT_FALSE(nested.edges.empty());

  auto ctx = database_->BeginContext();
  const Column numeric_col("num", ValueType::kNumeric);
  Column uint_col("u", ValueType::kInt64);
  uint_col.SetUnsigned(true);
  ASSIGN_OR_ASSERT_FAIL(
      Table, lhs_tbl,
      database_->CreateTable(ctx, Schema("SpecialL", {numeric_col, uint_col})));
  ASSIGN_OR_ASSERT_FAIL(
      Table, rhs_tbl,
      database_->CreateTable(ctx, Schema("SpecialR", {numeric_col, uint_col})));
  ASSERT_SUCCESS(ctx.PreCommit());

  Plan lhs_plan = std::make_shared<FullScanPlan>(
      lhs_tbl, MakeStats(lhs_tbl.GetSchema(), 5000));
  Plan rhs_plan = std::make_shared<FullScanPlan>(
      rhs_tbl, MakeStats(rhs_tbl.GetSchema(), 50));
  Plan rhs_filtered =
      std::make_shared<SelectionPlan>(rhs_plan, ConstantValueExp(Value(true)),
                                      MakeStats(rhs_tbl.GetSchema(), 10));
  Plan special_join = std::make_shared<ProductPlan>(
      lhs_plan,
      std::vector<ColumnName>{ColumnName("SpecialL", "num"),
                              ColumnName("SpecialL", "u")},
      rhs_filtered,
      std::vector<ColumnName>{ColumnName("SpecialR", "num"),
                              ColumnName("SpecialR", "u")},
      HashJoinMode::kInMemory, JoinKind::kInner);

  const RptTransferPlan excluded =
      ExtractRptForwardPlan(ImportHigh(special_join));

  EXPECT_EQ(excluded.components_analyzed, 0U);
  EXPECT_TRUE(excluded.edges.empty());
}

TEST_F(RptTransferPassTest, ExcludesNativeTemporalKeys) {
  auto ctx = database_->BeginContext();
  const std::vector<Column> cols{
      Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
      Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval)};
  ASSIGN_OR_ASSERT_FAIL(Table, lhs_tbl,
                        database_->CreateTable(ctx, Schema("TempL", cols)));
  ASSIGN_OR_ASSERT_FAIL(Table, rhs_tbl,
                        database_->CreateTable(ctx, Schema("TempR", cols)));
  ASSERT_SUCCESS(ctx.PreCommit());
  Plan lhs_plan = std::make_shared<FullScanPlan>(
      lhs_tbl, MakeStats(lhs_tbl.GetSchema(), 5000));
  Plan rhs_plan = std::make_shared<FullScanPlan>(
      rhs_tbl, MakeStats(rhs_tbl.GetSchema(), 50));
  Plan rhs_filtered =
      std::make_shared<SelectionPlan>(rhs_plan, ConstantValueExp(Value(true)),
                                      MakeStats(rhs_tbl.GetSchema(), 10));
  Plan join = std::make_shared<ProductPlan>(
      lhs_plan,
      std::vector<ColumnName>{
          ColumnName("TempL", "ts"), ColumnName("TempL", "dt"),
          ColumnName("TempL", "tm"), ColumnName("TempL", "iv")},
      rhs_filtered,
      std::vector<ColumnName>{
          ColumnName("TempR", "ts"), ColumnName("TempR", "dt"),
          ColumnName("TempR", "tm"), ColumnName("TempR", "iv")},
      HashJoinMode::kInMemory, JoinKind::kInner);

  const RptTransferPlan default_plan = ExtractRptForwardPlan(ImportHigh(join));
  RptTransferOptions core_only_opts;
  core_only_opts.allow_extended_key_types = false;
  const RptTransferPlan core_only_plan =
      ExtractRptForwardPlan(ImportHigh(join), core_only_opts);

  EXPECT_EQ(default_plan.components_analyzed, 1U);
  ASSERT_EQ(default_plan.edges.size(), 1U);
  EXPECT_EQ(default_plan.edges.front().key_types,
            (std::vector<ValueType>{ValueType::kTimestamp, ValueType::kDatetime,
                                    ValueType::kTime, ValueType::kInterval}));
  EXPECT_EQ(core_only_plan.components_analyzed, 1U);
  ASSERT_EQ(core_only_plan.edges.size(), 1U);
  EXPECT_EQ(core_only_plan.edges.front().key_types,
            (std::vector<ValueType>{ValueType::kTime}));
}

TEST_F(RptTransferPassTest, ExtendedKeyTypesRecognizedAndGatedForSink) {
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const std::vector<Column> extended_cols{
      Column("d", ValueType::kDouble),
      Column("b", ValueType::kBytes),
      ci_col,
      Column("ts", ValueType::kTimestamp),
      Column("dt", ValueType::kDatetime),
      Column("iv", ValueType::kInterval),
  };
  for (const Column& col : extended_cols) {
    EXPECT_TRUE(IsTransferableKeyType(col)) << col.Name().ToString();
    EXPECT_FALSE(SupportsTransferKeyType(col)) << col.Name().ToString();
  }
  EXPECT_FALSE(IsTransferableKeyType(Column("num", ValueType::kNumeric)));
  EXPECT_FALSE(SupportsTransferKeyType(Column("num", ValueType::kNumeric)));
  Column uint_col("u", ValueType::kInt64);
  uint_col.SetUnsigned(true);
  EXPECT_FALSE(IsTransferableKeyType(uint_col));
  EXPECT_FALSE(SupportsTransferKeyType(uint_col));
  EXPECT_TRUE(SupportsTransferKeyType(Column("i", ValueType::kInt64)));
  EXPECT_TRUE(SupportsTransferKeyType(Column("dt", ValueType::kDate)));
  EXPECT_TRUE(SupportsTransferKeyType(Column("tm", ValueType::kTime)));
  EXPECT_TRUE(SupportsTransferKeyType(Column("s", ValueType::kVarChar)));

  auto ctx = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, lhs_tbl,
      database_->CreateTable(ctx, Schema("ExtL", extended_cols)));
  ASSIGN_OR_ASSERT_FAIL(
      Table, rhs_tbl,
      database_->CreateTable(ctx, Schema("ExtR", extended_cols)));
  ASSERT_SUCCESS(ctx.PreCommit());

  Plan lhs_plan = std::make_shared<FullScanPlan>(
      lhs_tbl, MakeStats(lhs_tbl.GetSchema(), 5000));
  Plan rhs_plan = std::make_shared<FullScanPlan>(
      rhs_tbl, MakeStats(rhs_tbl.GetSchema(), 50));
  Plan rhs_sel =
      std::make_shared<SelectionPlan>(rhs_plan, ConstantValueExp(Value(true)),
                                      MakeStats(rhs_tbl.GetSchema(), 10));
  std::vector<ColumnName> lkeys;
  std::vector<ColumnName> rkeys;
  for (const Column& col : extended_cols) {
    lkeys.emplace_back("ExtL", col.Name().name);
    rkeys.emplace_back("ExtR", col.Name().name);
  }
  Plan join =
      std::make_shared<ProductPlan>(lhs_plan, lkeys, rhs_sel, rkeys,
                                    HashJoinMode::kInMemory, JoinKind::kInner);

  // Extended key types are enabled by default in RptTransferOptions.
  const auto enabled = ExtractRptForwardPlan(ImportHigh(join));
  ASSERT_EQ(enabled.edges.size(), 1U);
  EXPECT_EQ(enabled.edges.front().key_types.size(), extended_cols.size());

  // Explicitly disabling extended key types still gates them off.
  RptTransferOptions core_only_opts;
  core_only_opts.allow_extended_key_types = false;
  const auto gated = ExtractRptForwardPlan(ImportHigh(join), core_only_opts);
  EXPECT_TRUE(gated.empty());

  // Mixed binary and und:ci VARCHAR columns must remain incompatible even when
  // extended key types are enabled.
  auto ctx2 = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, bin_tbl,
      database_->CreateTable(
          ctx2, Schema("BinT", {Column("s", ValueType::kVarChar)})));
  ASSIGN_OR_ASSERT_FAIL(Table, ci_tbl,
                        database_->CreateTable(ctx2, Schema("CiT", {ci_col})));
  ASSERT_SUCCESS(ctx2.PreCommit());
  Plan mixed_join = std::make_shared<ProductPlan>(
      std::make_shared<FullScanPlan>(bin_tbl,
                                     MakeStats(bin_tbl.GetSchema(), 5000)),
      std::vector<ColumnName>{ColumnName("BinT", "s")},
      std::make_shared<SelectionPlan>(
          std::make_shared<FullScanPlan>(ci_tbl,
                                         MakeStats(ci_tbl.GetSchema(), 50)),
          ConstantValueExp(Value(true)), MakeStats(ci_tbl.GetSchema(), 10)),
      std::vector<ColumnName>{ColumnName("CiT", "ci")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  EXPECT_TRUE(ExtractRptForwardPlan(ImportHigh(mixed_join)).empty());
}

TEST_F(RptTransferPassTest, MapPassthroughTracksSwappedSlotsAndFilterAboveMap) {
  // d1 (k@0, d2_k@1) -> Projection(d2_k@0, k@1) -> Filter(d2_k = 1) -> Join
  // on projected k@1 = fact.d1_k@0.
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 10000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 500));
  Plan d1_proj = std::make_shared<ProjectionPlan>(
      d1_scan, std::vector<NamedExpression>{
                   {"d2_k", ColumnValueExp("d1.d2_k")},
                   {"k", ColumnValueExp("d1.k")},
               });
  Expression pred =
      BinaryExpressionExp(ColumnValueExp("d2_k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  Plan d1_sel = std::make_shared<SelectionPlan>(
      d1_proj, pred, MakeStats(d1_proj->GetSchema(), 20));
  Plan join = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_sel,
      std::vector<ColumnName>{ColumnName("k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);

  const auto high = ImportHigh(join);
  ASSERT_TRUE(high.Valid()) << high.GetStatus();
  const auto rpt = ExtractRptForwardPlan(high);

  ASSERT_EQ(rpt.forward_edges, 1U);
  const auto& edge = rpt.edges.front();
  // src_key_slots indexes the projected/filtered subtree (k moved to slot 1),
  // while dst_key_slots indexes fact's scan schema (d1_k at slot 0).
  EXPECT_EQ(high.Instructions()[edge.src_subtree].op, HighOp::kFilter);
  EXPECT_EQ(edge.src_key_slots, (std::vector<slot_t>{1}));
  EXPECT_EQ(edge.dst_key_slots, (std::vector<slot_t>{0}));
}

TEST_F(RptTransferPassTest, IndexScanSelectivityRequiresReductionOrKeyRange) {
  auto ctx = database_->BeginContext();
  ASSERT_SUCCESS(
      database_->CreateIndex(ctx, "d1", IndexSchema("d1_k_idx", {0})));
  ASSIGN_OR_ASSERT_FAIL(Table, d1_idx_tbl, database_->GetTable(ctx, "d1"));
  ASSERT_SUCCESS(ctx.PreCommit());
  const Index& idx = d1_idx_tbl.GetIndex(0);

  // Unbounded index scan (5000 rows vs fact 6000 rows, ratio < 2) must NOT be
  // treated as unconditionally selective.
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 6000));
  Plan unbounded_idx = std::make_shared<IndexScanPlan>(
      d1_idx_tbl, idx, MakeStats(d1_idx_tbl.GetSchema(), 5000),
      std::vector<Value>{}, std::vector<Value>{}, /*ascending=*/true,
      Expression());
  Plan unbounded_join = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d1_k")},
      unbounded_idx, std::vector<ColumnName>{ColumnName("d1", "k")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  EXPECT_TRUE(ExtractRptForwardPlan(ImportHigh(unbounded_join)).empty());

  // Bounded index scan with unmeasured stats (0 rows) and a non-trivial key
  // range IS treated as selective.
  Plan bounded_idx = std::make_shared<IndexScanPlan>(
      d1_idx_tbl, idx, MakeStats(d1_idx_tbl.GetSchema(), 0),
      std::vector<Value>{Value(int64_t{1})},
      std::vector<Value>{Value(int64_t{10})}, /*ascending=*/true, Expression());
  Plan bounded_join = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d1_k")},
      bounded_idx, std::vector<ColumnName>{ColumnName("d1", "k")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  EXPECT_EQ(ExtractRptForwardPlan(ImportHigh(bounded_join)).forward_edges, 1U);
}

TEST_F(RptTransferPassTest, UnmeasuredFilterPreservesFallbackEstRows) {
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 6000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 50));
  Expression pred = BinaryExpressionExp(ColumnValueExp(ColumnName("d1", "k")),
                                        BinaryOperation::kEquals,
                                        ConstantValueExp(Value(int64_t{1})));
  Plan d1_sel = std::make_shared<SelectionPlan>(
      d1_scan, pred, MakeStats(d1_scan->GetSchema(), 0));
  Plan join = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_sel,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);

  const HighProgram high = ImportHigh(join);
  ASSERT_TRUE(high.Valid()) << high.GetStatus();
  const auto rpt = ExtractRptForwardPlan(high);

  ASSERT_EQ(rpt.forward_edges, 1U);
  const auto& edge = rpt.edges.front();
  ASSERT_EQ(high.Instructions()[edge.src_subtree].op, HighOp::kFilter);
  EXPECT_FALSE(high.Cardinality(edge.src_subtree).rows.has_value());
  EXPECT_EQ(edge.src_est_rows, 50U);
}

TEST_F(RptTransferPassTest, NdvGateSuppressesUnselectiveAndAllowsSelective) {
  const auto make_standalone_join = [](Plan left, Plan right) {
    // kSemi + PreferBuildLeft() forces build on `fact` so any d1 -> fact
    // transfer is standalone (producer_join == 0) and must pass the NDV/ROI
    // gate rather than piggybacking for free.
    auto join = std::make_shared<ProductPlan>(
        std::move(left), std::vector<ColumnName>{ColumnName("fact", "d1_k")},
        std::move(right), std::vector<ColumnName>{ColumnName("d1", "k")},
        HashJoinMode::kInMemory, JoinKind::kSemi);
    join->PreferBuildLeft();
    EXPECT_TRUE(join->BuildLeft());
    return Plan(std::move(join));
  };

  // Control: unmeasured stats (10k vs 1k, ratio 10 >= 2) emit a transfer.
  {
    Plan f = std::make_shared<FullScanPlan>(
        *fact_, MakeStats(fact_->GetSchema(), 10'000));
    Plan d = std::make_shared<FullScanPlan>(*d1_,
                                            MakeStats(d1_->GetSchema(), 1'000));

    const auto rpt =
        ExtractRptForwardPlan(ImportHigh(make_standalone_join(f, d)));

    ASSERT_EQ(rpt.forward_edges, 1U);
    EXPECT_EQ(rpt.edges.front().producer_join, 0U);
  }

  // Unselective: src_ndv (100) >= dst_ndv (100) suppresses the transfer.
  {
    Plan f = std::make_shared<FullScanPlan>(
        *fact_, MakeMeasuredStats(fact_->GetSchema(), 10'000, {100, 100, 100}));
    Plan d = std::make_shared<FullScanPlan>(
        *d1_, MakeMeasuredStats(d1_->GetSchema(), 1'000, {100, 100}));

    const auto rpt =
        ExtractRptForwardPlan(ImportHigh(make_standalone_join(f, d)));

    EXPECT_EQ(rpt.forward_edges, 0U);
    EXPECT_GE(rpt.edges_pruned_unselective, 1U);
  }

  // Selective: src_ndv (10) << dst_ndv (10k) allows the transfer, even when
  // dst/src row ratio (10k / 6k) is below min_reduction_ratio (2).
  {
    Plan f = std::make_shared<FullScanPlan>(
        *fact_,
        MakeMeasuredStats(fact_->GetSchema(), 10'000, {10'000, 100, 100}));
    Plan d = std::make_shared<FullScanPlan>(
        *d1_, MakeMeasuredStats(d1_->GetSchema(), 6'000, {10, 100}));

    const auto rpt =
        ExtractRptForwardPlan(ImportHigh(make_standalone_join(f, d)));

    ASSERT_EQ(rpt.forward_edges, 1U);
    EXPECT_EQ(rpt.edges.front().producer_join, 0U);
  }
}

TEST_F(RptTransferPassTest, NdvScalesThroughFilterAndTightensEqualityAndIn) {
  const auto make_standalone_join = [](Plan left, Plan right) {
    auto join = std::make_shared<ProductPlan>(
        std::move(left), std::vector<ColumnName>{ColumnName("fact", "d1_k")},
        std::move(right), std::vector<ColumnName>{ColumnName("d1", "k")},
        HashJoinMode::kInMemory, JoinKind::kSemi);
    join->PreferBuildLeft();
    EXPECT_TRUE(join->BuildLeft());
    return Plan(std::move(join));
  };

  // Unique key filtered 1000 -> 50 rows scales NDV 1000 -> 50 << 1000.
  {
    Plan f = std::make_shared<FullScanPlan>(
        *fact_,
        MakeMeasuredStats(fact_->GetSchema(), 10'000, {1'000, 100, 100}));
    Plan d = std::make_shared<FullScanPlan>(
        *d1_, MakeMeasuredStats(d1_->GetSchema(), 1'000, {1'000, 100}));
    const Expression pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("d1", "d2_k")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{7})));
    Plan d_sel = std::make_shared<SelectionPlan>(
        d, pred, MakeMeasuredStats(d1_->GetSchema(), 50, {50, 1}));

    const auto rpt =
        ExtractRptForwardPlan(ImportHigh(make_standalone_join(f, d_sel)));

    ASSERT_EQ(rpt.forward_edges, 1U);
    EXPECT_EQ(rpt.edges.front().producer_join, 0U);
  }

  // Low-NDV key (100 over 10k rows) filtered 10k -> 5k on another column keeps
  // NDV ~ 100 (== fact NDV 100), so standalone transfer is pruned; tightening
  // via `k = 42` or `k IN (1, 2, 3)` lowers NDV to 1 / 3 and enables it.
  {
    Plan f = std::make_shared<FullScanPlan>(
        *fact_, MakeMeasuredStats(fact_->GetSchema(), 20'000, {100, 100, 100}));
    Plan d = std::make_shared<FullScanPlan>(
        *d1_, MakeMeasuredStats(d1_->GetSchema(), 10'000, {100, 100}));
    const TableStatistics half_st =
        MakeMeasuredStats(d1_->GetSchema(), 5'000, {100, 50});

    const Expression other_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("d1", "d2_k")), BinaryOperation::kGreaterThan,
        ConstantValueExp(Value(int64_t{0})));
    const Expression eq_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("d1", "k")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{42})));
    const Expression in_pred =
        InExpressionExp(ColumnValueExp(ColumnName("d1", "k")),
                        {ConstantValueExp(Value(int64_t{1})),
                         ConstantValueExp(Value(int64_t{2})),
                         ConstantValueExp(Value(int64_t{3}))});

    const auto rpt_other =
        ExtractRptForwardPlan(ImportHigh(make_standalone_join(
            f, std::make_shared<SelectionPlan>(d, other_pred, half_st))));
    const auto rpt_eq = ExtractRptForwardPlan(ImportHigh(make_standalone_join(
        f, std::make_shared<SelectionPlan>(d, eq_pred, half_st))));
    const auto rpt_in = ExtractRptForwardPlan(ImportHigh(make_standalone_join(
        f, std::make_shared<SelectionPlan>(d, in_pred, half_st))));

    EXPECT_EQ(rpt_other.forward_edges, 0U);
    EXPECT_GE(rpt_other.edges_pruned_unselective, 1U);
    ASSERT_EQ(rpt_eq.forward_edges, 1U);
    EXPECT_EQ(rpt_eq.edges.front().producer_join, 0U);
    ASSERT_EQ(rpt_in.forward_edges, 1U);
    EXPECT_EQ(rpt_in.edges.front().producer_join, 0U);
  }
}

TEST_F(RptTransferPassTest,
       CompositeKeyWithUnknownSlotDoesNotFabricateSelectiveNdv) {
  Plan f = std::make_shared<FullScanPlan>(
      *fact_, MakeMeasuredStats(fact_->GetSchema(), 10'000, {100, 100, 100}));
  // d1.k has NDV=1, but d1.d2_k is unmeasured (0); row ratio 10k/6k < 2.
  Plan d = std::make_shared<FullScanPlan>(
      *d1_, MakeMeasuredStats(d1_->GetSchema(), 6'000, {1, 0}));
  const auto make_comp_join = [&](Plan d_plan) {
    auto join = std::make_shared<ProductPlan>(
        f,
        std::vector<ColumnName>{ColumnName("fact", "d1_k"),
                                ColumnName("fact", "d2_k")},
        std::move(d_plan),
        std::vector<ColumnName>{ColumnName("d1", "k"),
                                ColumnName("d1", "d2_k")},
        HashJoinMode::kInMemory, JoinKind::kSemi);
    join->PreferBuildLeft();
    EXPECT_TRUE(join->BuildLeft());
    return Plan(std::move(join));
  };
  Plan d_known = std::make_shared<FullScanPlan>(
      *d1_, MakeMeasuredStats(d1_->GetSchema(), 6'000, {1, 2}));

  const auto rpt_unknown = ExtractRptForwardPlan(ImportHigh(make_comp_join(d)));
  const auto rpt_known =
      ExtractRptForwardPlan(ImportHigh(make_comp_join(d_known)));

  EXPECT_EQ(rpt_unknown.forward_edges, 0U);
  ASSERT_EQ(rpt_known.forward_edges, 1U);
  EXPECT_EQ(rpt_known.edges.front().producer_join, 0U);
}

TEST_F(RptTransferPassTest,
       BushyBuildNativeDfSuppressesRedundantStandaloneTransfers) {
  Plan f = std::make_shared<FullScanPlan>(
      *fact_,
      MakeMeasuredStats(fact_->GetSchema(), 200'000, {2'000, 25, 200'000}));
  Plan d1 = std::make_shared<FullScanPlan>(
      *d1_, MakeMeasuredStats(d1_->GetSchema(), 2'000, {2'000, 25}));
  Plan d2_scan = std::make_shared<FullScanPlan>(
      *d2_, MakeMeasuredStats(d2_->GetSchema(), 25, {25, 25}));
  const Expression d2_pred = BinaryExpressionExp(
      ColumnValueExp("d2.flag"), BinaryOperation::kLessThanEquals,
      ConstantValueExp(Value(int64_t{2})));
  Plan d2 = std::make_shared<SelectionPlan>(
      d2_scan, d2_pred, MakeMeasuredStats(d2_->GetSchema(), 2, {2, 2}));

  auto make_bushy = [&](bool outer_df, Plan probe_side, ColumnName probe_key,
                        JoinKind outer_kind = JoinKind::kInner,
                        bool outer_semi_reduction = false) {
    auto dim_join = std::make_shared<ProductPlan>(
        d1, std::vector<ColumnName>{ColumnName("d1", "d2_k")}, d2,
        std::vector<ColumnName>{ColumnName("d2", "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
    dim_join->PreferDynamicFilter(/*build_left=*/false);
    auto outer = std::make_shared<ProductPlan>(
        std::move(probe_side), std::vector<ColumnName>{std::move(probe_key)},
        std::move(dim_join), std::vector<ColumnName>{ColumnName("d1", "k")},
        HashJoinMode::kInMemory, outer_kind);
    if (outer_df) outer->PreferDynamicFilter(/*build_left=*/false);
    if (outer_semi_reduction) outer->PreferSemiReduction();
    return Plan(std::move(outer));
  };

  std::unique_ptr<Table> s_tbl;
  {
    TransactionContext setup = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, st,
        database_->CreateTable(setup,
                               Schema("s", {Column("k", ValueType::kInt64)})));
    s_tbl = std::make_unique<Table>(std::move(st));
    ASSERT_SUCCESS(
        d2_->Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(
        d2_->Insert(setup.txn_, Row({Value(int64_t{9}), Value(int64_t{9})}))
            .GetStatus());
    ASSERT_SUCCESS(
        d1_->Insert(setup.txn_, Row({Value(int64_t{10}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(
        d1_->Insert(setup.txn_, Row({Value(int64_t{20}), Value(int64_t{9})}))
            .GetStatus());
    ASSERT_SUCCESS(
        fact_
            ->Insert(setup.txn_, Row({Value(int64_t{10}), Value(int64_t{1}),
                                      Value(int64_t{42})}))
            .GetStatus());
    ASSERT_SUCCESS(
        fact_
            ->Insert(setup.txn_, Row({Value(int64_t{20}), Value(int64_t{9}),
                                      Value(int64_t{99})}))
            .GetStatus());
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  Plan s = std::make_shared<FullScanPlan>(
      *s_tbl, MakeMeasuredStats(s_tbl->GetSchema(), 200'000, {200'000}));
  auto make_semi_probe = [&](bool semi_reduction) {
    auto sp = std::make_shared<ProductPlan>(
        f, std::vector<ColumnName>{ColumnName("fact", "v")}, s,
        std::vector<ColumnName>{ColumnName("s", "k")}, HashJoinMode::kInMemory,
        JoinKind::kSemi);
    sp->PreferDynamicFilter(/*build_left=*/false);
    if (semi_reduction) sp->PreferSemiReduction();
    return Plan(std::move(sp));
  };

  auto left_inner = std::make_shared<ProductPlan>(
      f, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  left_inner->PreferDynamicFilter(/*build_left=*/false);
  auto left_deep = std::make_shared<ProductPlan>(
      std::move(left_inner), std::vector<ColumnName>{ColumnName("d1", "d2_k")},
      d2, std::vector<ColumnName>{ColumnName("d2", "k")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  left_deep->PreferDynamicFilter(/*build_left=*/false);

  auto grouped_fact = std::make_shared<HashAggregatePlan>(
      f, AggregatePayload{.group_keys = {{"key", ColumnValueExp("fact.d1_k")}},
                          .aggregates = {{"m", AggregateExpressionExp(
                                                   AggregationType::kMin,
                                                   ColumnValueExp("fact.v"))}},
                          .estimated_groups = 2'000});
  const ColumnName grouped_key = grouped_fact->GetSchema().GetColumn(0).Name();

  const Plan bushy_df_plan = make_bushy(true, f, ColumnName("fact", "d1_k"));
  const auto rpt_bushy_df = ExtractRptForwardPlan(ImportHigh(bushy_df_plan));
  const auto rpt_bushy_no_df = ExtractRptForwardPlan(
      ImportHigh(make_bushy(false, f, ColumnName("fact", "d1_k"))));
  const auto rpt_left_deep = ExtractRptForwardPlan(ImportHigh(left_deep));
  const auto rpt_grouped_probe = ExtractRptForwardPlan(
      ImportHigh(make_bushy(true, grouped_fact, grouped_key)));
  const auto rpt_outer_semi_red = ExtractRptForwardPlan(ImportHigh(
      make_bushy(true, f, ColumnName("fact", "d1_k"), JoinKind::kSemi,
                 /*outer_semi_reduction=*/true)));
  const auto rpt_inner_semi_red = ExtractRptForwardPlan(
      ImportHigh(make_bushy(true, make_semi_probe(/*semi_reduction=*/true),
                            ColumnName("fact", "d1_k"))));
  const auto rpt_inner_semi_plain = ExtractRptForwardPlan(
      ImportHigh(make_bushy(true, make_semi_probe(/*semi_reduction=*/false),
                            ColumnName("fact", "d1_k"))));

  TransactionContext ro = database_->BeginReadOnlyContext();
  PipelineLoweringOptions opts;
  opts.requested_dop = 1;
  opts.capture_explain = true;
  ASSIGN_OR_ASSERT_FAIL(
      Executor, exec,
      PipelineLowering::LowerToExecutor(bushy_df_plan, ro, opts));
  const std::vector<Row> rows = Drain(exec.get());
  ASSERT_SUCCESS(exec->GetStatus());
  std::ostringstream dump;
  exec->Dump(dump, 0);
  const std::string profile = dump.str();
  EXPECT_SUCCESS(ro.Abort());

  EXPECT_EQ(rpt_bushy_df.forward_edges, 0U);
  EXPECT_GE(rpt_bushy_no_df.forward_edges, 1U);
  EXPECT_GE(rpt_left_deep.forward_edges, 1U);
  EXPECT_GE(rpt_grouped_probe.forward_edges, 1U);
  EXPECT_GE(rpt_outer_semi_red.forward_edges, 1U);
  EXPECT_GE(rpt_inner_semi_red.forward_edges, 1U);
  EXPECT_EQ(rpt_inner_semi_plain.forward_edges, 0U);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{10}));
  EXPECT_EQ(profile.find("RptTransferBuild"), std::string::npos) << profile;
  EXPECT_NE(profile.find("published=scan"), std::string::npos) << profile;
}

TEST_F(RptTransferPassTest, MergeJoinEmitsStandaloneTransferAndGuardsOrder) {
  {
    TransactionContext setup = database_->BeginContext();
    for (int64_t k = 1; k <= 5; ++k) {
      ASSERT_SUCCESS(
          d1_->Insert(setup.txn_, Row({Value(k * 10), Value(k)})).GetStatus());
    }
    ASSERT_SUCCESS(
        fact_
            ->Insert(setup.txn_, Row({Value(int64_t{10}), Value(int64_t{1}),
                                      Value(int64_t{100})}))
            .GetStatus());
    ASSERT_SUCCESS(
        fact_
            ->Insert(setup.txn_, Row({Value(int64_t{40}), Value(int64_t{4}),
                                      Value(int64_t{400})}))
            .GetStatus());
    ASSERT_SUCCESS(
        fact_
            ->Insert(setup.txn_, Row({Value(int64_t{99}), Value(int64_t{9}),
                                      Value(int64_t{900})}))
            .GetStatus());
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }
  Plan fact_scan = std::make_shared<FullScanPlan>(
      *fact_, MakeStats(fact_->GetSchema(), 10000));
  Plan d1_scan =
      std::make_shared<FullScanPlan>(*d1_, MakeStats(d1_->GetSchema(), 10));
  auto sort_by = [](Plan p, const Expression& key) -> Plan {
    return std::make_shared<SortPlan>(
        std::move(p),
        std::vector<SortKey>{SortKey{
            .expression = key, .ascending = true, .nulls_first = true}});
  };
  Plan sorted_fact =
      sort_by(fact_scan, ColumnValueExp(ColumnName("fact", "d1_k")));
  Plan sorted_d1 = sort_by(d1_scan, ColumnValueExp(ColumnName("d1", "k")));
  Plan inner_mj = std::make_shared<MergeJoinPlan>(
      sorted_fact, std::vector<ColumnName>{ColumnName("fact", "d1_k")},
      sorted_d1, std::vector<ColumnName>{ColumnName("d1", "k")},
      JoinKind::kInner);
  Plan left_mj = std::make_shared<MergeJoinPlan>(
      sorted_fact, std::vector<ColumnName>{ColumnName("fact", "d1_k")},
      sorted_d1, std::vector<ColumnName>{ColumnName("d1", "k")},
      JoinKind::kLeftOuter);

  // Positive: offset == 0 with pure sort key passes through for MergeJoin.
  const RptTransferPlan inner_rpt = ExtractRptForwardPlan(ImportHigh(inner_mj));
  const RptTransferPlan left_rpt = ExtractRptForwardPlan(ImportHigh(left_mj));
  EXPECT_EQ(inner_rpt.components_analyzed, 1U);
  ASSERT_EQ(inner_rpt.edges.size(), 1U);
  EXPECT_EQ(inner_rpt.edges[0].src_leaf, d1_scan->ResourceId());
  EXPECT_EQ(inner_rpt.edges[0].dst_leaf, fact_scan->ResourceId());
  EXPECT_EQ(inner_rpt.edges[0].producer_join, 0U);
  EXPECT_TRUE(left_rpt.empty());

  // Negative: throwing sort key blocks kOrder pass-through.
  Plan throwing_d1 = sort_by(
      d1_scan, BinaryExpressionExp(ColumnValueExp(ColumnName("d1", "k")),
                                   BinaryOperation::kDivide,
                                   ConstantValueExp(Value(int64_t{0}))));
  Plan throwing_mj = std::make_shared<MergeJoinPlan>(
      sorted_fact, std::vector<ColumnName>{ColumnName("fact", "d1_k")},
      throwing_d1, std::vector<ColumnName>{ColumnName("d1", "k")},
      JoinKind::kInner);
  EXPECT_TRUE(ExtractRptForwardPlan(ImportHigh(throwing_mj)).empty());

  // Negative: LimitPlan(max, 3) over SortPlan blocks RPT targeting dim's leaf
  // and preserves exact rows vs RPT-off.
  Plan d1_off3 = std::make_shared<LimitPlan>(
      sorted_d1, /*limit=*/std::numeric_limits<size_t>::max(), /*offset=*/3);
  Plan offset_join = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "d1_k")}, d1_off3,
      std::vector<ColumnName>{ColumnName("d1", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  const RptTransferPlan offset_rpt =
      ExtractRptForwardPlan(ImportHigh(offset_join));
  for (const auto& e : offset_rpt.edges) {
    EXPECT_NE(e.dst_leaf, d1_scan->ResourceId());
  }

  // Directly exercise the HighOp::kOrder{offset=3} guard (independent of
  // whether LimitPlan imports as kSlice over kOrder).
  {
    LambOp order_off3;
    order_off3.op = HighOp::kOrder;
    order_off3.schema = d1_scan->GetSchema();
    order_off3.attrs =
        LambOrdering{.keys = {HighOrderKey{
                         .expression = ColumnValueExp(ColumnName("d1", "k")),
                         .ascending = true,
                         .nulls_first = true,
                         .collation = Collation::kBinary}},
                     .offset = 3};
    Plan d1_bound_off3 = BindHighInput(d1_scan, {std::move(order_off3)});
    Plan direct_off_mj = std::make_shared<MergeJoinPlan>(
        sorted_fact, std::vector<ColumnName>{ColumnName("fact", "d1_k")},
        d1_bound_off3, std::vector<ColumnName>{ColumnName("d1", "k")},
        JoinKind::kInner);
    const HighProgram direct_off_high = ImportHigh(direct_off_mj);
    bool saw_order_off3 = false;
    for (const LambOp& op : direct_off_high.Instructions()) {
      if (op.op == HighOp::kOrder && op.Ordering() != nullptr &&
          op.Ordering()->offset == 3U) {
        saw_order_off3 = true;
      }
    }
    EXPECT_TRUE(saw_order_off3);
    EXPECT_TRUE(ExtractRptForwardPlan(direct_off_high).empty());
  }

  auto run_plan = [&](const Plan& plan, bool disable_rpt,
                      std::string* explain_out = nullptr) {
    const ScopedEnvVar off("TINYLAMB_DISABLE_RPT", disable_rpt ? "1" : "0");
    TransactionContext ro = database_->BeginReadOnlyContext();
    PipelineLoweringOptions opts;
    opts.requested_dop = 1;
    opts.capture_explain = explain_out != nullptr;
    auto exec_or = PipelineLowering::LowerToExecutor(plan, ro, opts);
    EXPECT_SUCCESS(exec_or.GetStatus());
    Executor exec = exec_or.MoveValue();
    std::vector<Row> out = Drain(exec.get());
    EXPECT_SUCCESS(exec->GetStatus());
    if (explain_out != nullptr) {
      std::ostringstream dump;
      exec->Dump(dump, 0);
      *explain_out = dump.str();
    }
    EXPECT_SUCCESS(ro.Abort());
    return out;
  };
  std::string profile;
  const std::vector<Row> mj_rows = run_plan(inner_mj, false, &profile);
  EXPECT_NE(profile.find("RptTransferBuild"), std::string::npos) << profile;
  EXPECT_EQ(mj_rows.size(), 2U);

  const std::vector<Row> off_on = run_plan(offset_join, false);
  const std::vector<Row> off_off = run_plan(offset_join, true);
  EXPECT_EQ(off_on.size(), 1U);
  EXPECT_EQ(off_on, off_off);
}

TEST_F(RptTransferPassTest,
       YannakakisFullReducerAvoidsDynamicBypassOnSortedKeys) {
  constexpr int64_t kKeys = 800;
  constexpr int64_t kFanout = 4;
  auto make_table = [&](const char* name, const char* c1, const char* c2) {
    Schema s(name,
             {Column(c1, ValueType::kInt64), Column(c2, ValueType::kInt64),
              Column("tag", ValueType::kInt64)});
    TransactionContext w = database_->BeginContext();
    auto tbl = database_->CreateTable(w, s);
    EXPECT_SUCCESS(tbl.GetStatus());
    EXPECT_SUCCESS(w.txn_.PreCommit());
    return std::make_shared<Table>(tbl.MoveValue());
  };
  std::shared_ptr<Table> y1 = make_table("yk1", "id", "k1");
  std::shared_ptr<Table> y2 = make_table("yk2", "k1", "k2");
  std::shared_ptr<Table> y3 = make_table("yk3", "k2", "k3");
  std::shared_ptr<Table> y4 = make_table("yk4", "k3", "k4");
  std::shared_ptr<Table> y5 = make_table("yk5", "k4", "id");
  {
    TransactionContext w = database_->BeginContext();
    for (int64_t i = 0; i < kKeys; ++i) {
      ASSERT_SUCCESS(y1->Insert(w.txn_, Row({Value(i), Value(i),
                                             Value(int64_t{i < 600 ? 1 : 0})}))
                         .GetStatus());
      ASSERT_SUCCESS(
          y5->Insert(w.txn_,
                     Row({Value(i), Value(i),
                          Value(int64_t{(i >= 590 && i < 790) ? 1 : 0})}))
              .GetStatus());
      for (int64_t r = 0; r < kFanout; ++r) {
        ASSERT_SUCCESS(y2->Insert(w.txn_, Row({Value(i), Value(i), Value(r)}))
                           .GetStatus());
        ASSERT_SUCCESS(y3->Insert(w.txn_, Row({Value(i), Value(i), Value(r)}))
                           .GetStatus());
        ASSERT_SUCCESS(y4->Insert(w.txn_, Row({Value(i), Value(i), Value(r)}))
                           .GetStatus());
      }
    }
    ASSERT_SUCCESS(w.txn_.PreCommit());
  }

  Plan s1 = std::make_shared<FullScanPlan>(
      *y1, MakeMeasuredStats(y1->GetSchema(), kKeys, {kKeys, kKeys, 2}));
  Plan s2 = std::make_shared<FullScanPlan>(
      *y2, MakeMeasuredStats(y2->GetSchema(), kKeys * kFanout,
                             {kKeys, kKeys, kFanout}));
  Plan s3 = std::make_shared<FullScanPlan>(
      *y3, MakeMeasuredStats(y3->GetSchema(), kKeys * kFanout,
                             {kKeys, kKeys, kFanout}));
  Plan s4 = std::make_shared<FullScanPlan>(
      *y4, MakeMeasuredStats(y4->GetSchema(), kKeys * kFanout,
                             {kKeys, kKeys, kFanout}));
  Plan s5 = std::make_shared<FullScanPlan>(
      *y5, MakeMeasuredStats(y5->GetSchema(), kKeys, {kKeys, kKeys, 2}));
  Expression tag1 =
      BinaryExpressionExp(ColumnValueExp("tag"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  Plan f1 = std::make_shared<SelectionPlan>(
      s1, tag1, MakeMeasuredStats(y1->GetSchema(), 600, {600, 600, 1}));
  Plan f5 = std::make_shared<SelectionPlan>(
      s5, tag1, MakeMeasuredStats(y5->GetSchema(), 200, {200, 200, 1}));
  Plan j45 = std::make_shared<ProductPlan>(
      s4, std::vector<ColumnName>{ColumnName("yk4", "k4")}, f5,
      std::vector<ColumnName>{ColumnName("yk5", "k4")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  Plan j345 = std::make_shared<ProductPlan>(
      s3, std::vector<ColumnName>{ColumnName("yk3", "k3")}, j45,
      std::vector<ColumnName>{ColumnName("yk4", "k3")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  Plan j21 = std::make_shared<ProductPlan>(
      s2, std::vector<ColumnName>{ColumnName("yk2", "k1")}, f1,
      std::vector<ColumnName>{ColumnName("yk1", "k1")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  Plan root = std::make_shared<ProductPlan>(
      j345, std::vector<ColumnName>{ColumnName("yk3", "k2")}, j21,
      std::vector<ColumnName>{ColumnName("yk2", "k2")}, HashJoinMode::kInMemory,
      JoinKind::kInner);

  TransactionContext ro = database_->BeginReadOnlyContext();
  PipelineLoweringOptions opts;
  opts.requested_dop = 1;
  opts.capture_explain = true;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(root, ro, opts));
  size_t fwd_stages = 0;
  size_t bwd_stages = 0;
  for (const PipelineStage& st : graph.stages) {
    if (st.name.starts_with("Yannakakis+ FullReducer (fwd)")) ++fwd_stages;
    if (st.name.starts_with("Yannakakis+ FullReducer (bwd)")) ++bwd_stages;
  }
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(root, ro, opts));
  const std::vector<Row> rows = Drain(exec.get());
  ASSERT_SUCCESS(exec->GetStatus());
  std::ostringstream dump;
  exec->Dump(dump, 0);
  const std::string explain = dump.str();
  ASSERT_SUCCESS(ro.Abort());

  EXPECT_EQ(fwd_stages, 4U);
  EXPECT_EQ(bwd_stages, 4U);
  EXPECT_EQ(rows.size(), 10U * 64U);
  // First 2400 (>2048) sorted rows of yk3 match yk2->yk3; full reducer must not
  // dynamically bypass it (which would leave yk4×yk5 unreduced at 200×800).
  EXPECT_NE(explain.find("actual_build_rows=10 actual_probe_rows=40"),
            std::string::npos)
      << explain;
  EXPECT_EQ(explain.find("actual_build_rows=200 actual_probe_rows=800"),
            std::string::npos)
      << explain;
}

}  // namespace
}  // namespace tinylamb
